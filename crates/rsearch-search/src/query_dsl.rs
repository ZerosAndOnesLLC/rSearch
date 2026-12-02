//! ES/OpenSearch query DSL subset → Tantivy queries.
//!
//! Field name resolution: `@timestamp`/`timestamp` map to the reserved
//! `_timestamp` fast field; mapped fields use their typed Tantivy field;
//! anything else becomes a JSON-path lookup in the `_dynamic` field.

use std::borrow::Cow;
use std::net::IpAddr;
use std::ops::Bound;

use serde_json::Value;
use tantivy::query::{
    AllQuery, BooleanQuery, EmptyQuery, ExistsQuery, FuzzyTermQuery, Occur, PhraseQuery, Query,
    QueryParser, RangeQuery, RegexQuery, TermQuery,
};
use tantivy::schema::{Field, IndexRecordOption, Term};
use tantivy::tokenizer::TextAnalyzer;

use rsearch_index::{FieldType, MappedSchema, Normalizer};

use crate::error::{SearchError, SearchResult};

const TIMESTAMP_ALIASES: [&str; 3] = ["@timestamp", "timestamp", "_timestamp"];

/// Where a queried field lands in the schema.
enum Resolved {
    Timestamp(Field),
    Typed(Field, FieldType),
    /// An unmapped name: a path into the tokenized `_dynamic` JSON field.
    Dynamic(Field, String),
    /// `<path>.keyword` on an unmapped name: the exact-value view in
    /// `_dynamic_raw` (issue #66). The field is None on splits written
    /// before schema version 2, where the clause can match nothing —
    /// the same way a `.keyword` sub-field that was never mapped behaves
    /// in OpenSearch.
    DynamicKeyword(Option<Field>, String),
}

fn resolve(schema: &MappedSchema, name: &str) -> Resolved {
    if TIMESTAMP_ALIASES.contains(&name) {
        return Resolved::Timestamp(schema.timestamp);
    }
    if let Some(mapped) = schema.fields.get(name) {
        return Resolved::Typed(mapped.field, mapped.ty);
    }
    // Reserved identity fields: keyword `_id`, numeric `_seq`. A legacy
    // split (no such fields) falls through to a `_dynamic` path that no
    // document has, so the clause simply matches nothing there.
    if name == rsearch_index::ID_FIELD
        && let Some(field) = schema.id
    {
        return Resolved::Typed(field, FieldType::Keyword);
    }
    if name == rsearch_index::SEQ_FIELD
        && let Some(field) = schema.seq
    {
        return Resolved::Typed(field, FieldType::Long);
    }
    // OpenSearch maps every dynamic string as `text` with a `keyword`
    // sub-field; only unmapped names have one here too. A mapped field's
    // `.keyword` falls through to a raw path no document holds, i.e. it
    // matches nothing — as an undeclared sub-field does in OpenSearch.
    if let Some(base) = name.strip_suffix(KEYWORD_PATH_SUFFIX)
        && !base.is_empty()
    {
        return Resolved::DynamicKeyword(schema.dynamic_raw, base.to_string());
    }
    Resolved::Dynamic(schema.dynamic, name.to_string())
}

/// The `normalizer` declared on a mapped keyword field, if any. Every
/// term-level query runs its input through it, the way OpenSearch applies
/// a normalizer to the query value as well as to the indexed one — a
/// `term` for `KIRSTEN` finds a value indexed through `lowercase`
/// (issue #85).
fn field_normalizer<'a>(schema: &'a MappedSchema, name: &str) -> Option<&'a Normalizer> {
    schema.fields.get(name).and_then(|m| m.normalizer.as_ref())
}

/// Apply `normalizer` to query input.
fn normalize<'a>(normalizer: Option<&Normalizer>, text: &'a str) -> Cow<'a, str> {
    match normalizer {
        Some(normalizer) => normalizer.apply(text),
        None => Cow::Borrowed(text),
    }
}

/// `.keyword`, the OpenSearch dynamic sub-field suffix.
const KEYWORD_PATH_SUFFIX: &str = ".keyword";

/// A query that matches no document: the `.keyword` view on a split
/// written before it existed.
fn empty_query() -> Box<dyn Query> {
    Box::new(EmptyQuery)
}

/// Exact-value term for `path` in the `_dynamic_raw` field. Non-string
/// JSON literals are matched by their text form, as a keyword field
/// coerces them in OpenSearch.
fn raw_term(field: Field, path: &str, value: &Value) -> Term {
    let mut term = Term::from_field_json_path(field, path, false);
    let s = value.as_str().map(str::to_string).unwrap_or_else(|| value.to_string());
    term.append_type_and_str(&s);
    term
}

/// Rewrite aggregation field names the same way queries resolve them, so
/// ES-shaped aggregation requests hit the right Tantivy columns. Also
/// sanitizes parameters ES tolerates but Tantivy rejects (display-only
/// `format`, `time_zone`) and maps the legacy `interval` to
/// `fixed_interval` — Grafana sends all three.
pub fn rewrite_agg_fields(schema: &MappedSchema, aggs: &Value) -> Value {
    match aggs {
        Value::Object(map) => {
            // Only strip display-only params inside an agg parameter block
            // (identified by a sibling "field" key) — never at the aggs
            // level, where "format" could be a user's aggregation name (L4).
            let is_param_block = map.contains_key("field");
            Value::Object(
            map.iter()
                .filter(|(k, _)| {
                    !(is_param_block && (k.as_str() == "format" || k.as_str() == "time_zone"))
                })
                .map(|(k, v)| {
                    if k == "field"
                        && let Some(name) = v.as_str()
                    {
                        // `.keyword` aggregates the raw field's fast column
                        // (exact values within ignore_above, as OpenSearch's
                        // keyword doc values). The bare path is accepted too
                        // — `_dynamic`'s fast values are whole strings — a
                        // superset of OpenSearch, which rejects text-field
                        // aggregations. On a legacy split the raw field is
                        // absent and the aggregation simply has no values.
                        let rewritten = match resolve(schema, name) {
                            Resolved::Timestamp(_) => "_timestamp".to_string(),
                            Resolved::Typed(..) => name.to_string(),
                            Resolved::Dynamic(_, path) => format!("_dynamic.{path}"),
                            Resolved::DynamicKeyword(_, path) => {
                                format!("{}.{path}", rsearch_index::DYNAMIC_RAW_FIELD)
                            }
                        };
                        (k.clone(), Value::String(rewritten))
                    } else if k == "interval" && v.is_string() {
                        ("fixed_interval".to_string(), v.clone())
                    } else if k == "composite" && v.get("after").is_some_and(Value::is_object) {
                        let mut composite = rewrite_agg_fields(schema, v);
                        encode_composite_after(schema, v, &mut composite);
                        (k.clone(), composite)

                    } else {
                        (k.clone(), rewrite_agg_fields(schema, v))
                    }
                })
                .collect(),
            )
        }
        Value::Array(items) => Value::Array(
            items.iter().map(|v| rewrite_agg_fields(schema, v)).collect(),
        ),
        other => other.clone(),
    }
}

/// Refuse an aggregation on a mapped `text` field the way OpenSearch does
/// (it has no doc values: a 400, not Tantivy's fast-field error). `filter`
/// and `filters` bodies are queries — `exists` on a text field is fine
/// there — so they are not inspected.
pub(crate) fn check_agg_fields(schema: &MappedSchema, aggs: &Value) -> SearchResult<()> {
    match aggs {
        Value::Object(map) => {
            for (key, value) in map {
                if matches!(key.as_str(), "filter" | "filters") {
                    continue;
                }
                if key == "field"
                    && let Some(name) = value.as_str()
                    && schema.fields.get(name).is_some_and(|f| f.ty == FieldType::Text)
                {
                    return Err(SearchError::BadRequest(format!(
                        "Text fields are not optimised for operations that require per-document \
                         field data like aggregations and sorting, so these operations are disabled \
                         by default. Please use a keyword field instead. Alternatively, set \
                         fielddata=true on [{name}] in order to load field data by uninverting the \
                         inverted index. Note that this can use significant memory."
                    )));
                }
                check_agg_fields(schema, value)?;
            }
            Ok(())
        }
        Value::Array(items) => items.iter().try_for_each(|v| check_agg_fields(schema, v)),
        _ => Ok(()),
    }
}

/// A composite `after` as the client sends it (OpenSearch's plain
/// values, from a previous `after_key`) in Tantivy's typed encoding,
/// keyed by each source's column type: `dt:` nanos for date sources,
/// `i64:`/`f64:` for numeric fields, `str:` for strings.
fn encode_composite_after(schema: &MappedSchema, original: &Value, rewritten: &mut Value) {
    let Some(after) = original.get("after").and_then(Value::as_object) else { return };
    let mut kinds: std::collections::HashMap<String, (&str, Option<&str>)> = Default::default();
    for source in original.get("sources").and_then(Value::as_array).into_iter().flatten() {
        for (name, def) in source.as_object().into_iter().flatten() {
            for kind in ["terms", "histogram", "date_histogram"] {
                if let Some(params) = def.get(kind) {
                    kinds.insert(name.clone(), (kind, params.get("field").and_then(Value::as_str)));
                }
            }
        }
    }
    let mut encoded = serde_json::Map::new();
    for (name, value) in after {
        let (kind, field) = kinds.get(name).copied().unwrap_or(("terms", None));
        let field_type = field.and_then(|f| match resolve(schema, f) {
            Resolved::Timestamp(_) => Some(FieldType::Date),
            Resolved::Typed(_, ty) => Some(ty),
            _ => None,
        });
        let text = match value {
            Value::Null => "null:".to_string(),
            Value::Bool(b) => format!("bool:{b}"),
            Value::String(s) if field_type == Some(FieldType::Ip) => format!("ip:{s}"),
            // A value already in Tantivy's form (an after_key from an older
            // rSearch) passes through; a date source given a date string is
            // read as one.
            Value::String(s) => match s.split_once(':') {
                Some(("str" | "i64" | "u64" | "f64" | "dt" | "bool" | "ip" | "null", _)) => s.clone(),
                _ if kind == "date_histogram" || field_type == Some(FieldType::Date) => {
                    match parse_time_millis(value) {
                        Some(millis) => format!("dt:{}", millis.saturating_mul(1_000_000)),
                        None => format!("str:{s}"),
                    }
                }
                _ => format!("str:{s}"),
            },
            Value::Number(n) => {
                if kind == "date_histogram" || field_type == Some(FieldType::Date) {
                    format!("dt:{}", n.as_f64().map_or(0, |m| m as i64).saturating_mul(1_000_000))
                } else if kind == "histogram" || field_type == Some(FieldType::Double) {
                    format!("f64:{}", n.as_f64().unwrap_or_default())
                } else if let Some(i) = n.as_i64() {
                    format!("i64:{i}")
                } else if let Some(u) = n.as_u64() {
                    format!("u64:{u}")
                } else {
                    format!("f64:{}", n.as_f64().unwrap_or_default())
                }
            }
            other => format!("str:{other}"),
        };
        encoded.insert(name.clone(), Value::String(text));
    }
    rewritten["after"] = Value::Object(encoded);
}

/// A Tantivy composite `after_key` value as OpenSearch prints it: dates
/// as epoch millis, numbers and strings plain.
fn decode_after_key(value: &Value) -> Value {
    let Some(s) = value.as_str() else { return value.clone() };
    let Some((kind, raw)) = s.split_once(':') else { return value.clone() };
    match kind {
        "str" | "ip" => Value::String(raw.to_string()),
        "bool" => raw.parse::<bool>().map_or(value.clone(), Value::Bool),
        "i64" => raw.parse::<i64>().map_or(value.clone(), Value::from),
        "u64" => raw.parse::<u64>().map_or(value.clone(), Value::from),
        "f64" => raw.parse::<f64>().map_or(value.clone(), Value::from),
        "dt" => raw.parse::<i64>().map_or(value.clone(), |nanos| Value::from(nanos / 1_000_000)),
        "null" => Value::Null,
        _ => value.clone(),
    }
}

/// Whether an aggregation `field` is a date: the timestamp aliases, or a
/// mapped `date` field.
fn is_date_field(schema: Option<&MappedSchema>, name: &str) -> bool {
    TIMESTAMP_ALIASES.contains(&name)
        || schema
            .and_then(|s| s.fields.get(name))
            .is_some_and(|f| f.ty == FieldType::Date)
}

/// A double the way Java's `Double.toString` prints it — how OpenSearch
/// writes `range` bucket keys (`100.0`, `100.5`, `2.0E7`).
fn java_double(value: f64) -> String {
    if value == 0.0 {
        return "0.0".to_string();
    }
    let abs = value.abs();
    if (1e-3..1e7).contains(&abs) {
        let s = format!("{value}");
        if s.contains('.') { s } else { format!("{s}.0") }
    } else {
        let s = format!("{value:E}");
        match s.split_once('E') {
            Some((mantissa, exp)) if !mantissa.contains('.') => format!("{mantissa}.0E{exp}"),
            _ => s,
        }
    }
}

/// Tantivy holds dates as nanoseconds: a date metric comes back in them.
/// OpenSearch reports epoch millis plus the formatted value.
fn date_metric(value: &mut Value, string_key: &str, parent: &mut serde_json::Map<String, Value>) {
    if let Some(nanos) = value.as_f64() {
        // A double, as OpenSearch reports metric values.
        let millis = nanos / 1e6;
        *value = serde_json::Number::from_f64(millis).map_or(Value::Null, Value::Number);
        parent.insert(
            string_key.to_string(),
            Value::String(crate::date_aggs::format_millis(millis.floor() as i64)),
        );
    }
}

/// Bring Tantivy's aggregation results to OpenSearch's shapes, walking
/// the response alongside the request. Tantivy serializes every histogram
/// bucket key as a JSON float, but OpenSearch returns integer epoch millis
/// for `date_histogram` — clients reading the key with `as_i64()` see every
/// bucket as missing otherwise (issue #32); plain `histogram` keys stay
/// doubles. Also, walking
/// the response alongside the request: integer `date_histogram` keys and
/// OpenSearch-formatted `key_as_string`; date metrics (`min`, `max`,
/// `avg`, `sum`, `stats`, `percentiles`) in epoch millis with their
/// `*_as_string`; integer `value_count`; `range` buckets echoing the
/// requested bounds with Java-formatted keys.
pub(crate) fn fix_agg_shapes(schema: Option<&MappedSchema>, aggs_request: &Value, response: &mut Value) {
    let Some(requests) = aggs_request.as_object() else {
        return;
    };
    for (name, spec) in requests {
        let (Some(spec), Some(result)) = (spec.as_object(), response.get_mut(name)) else {
            continue;
        };
        let field_of = |ty: &str| spec.get(ty).and_then(|p| p.get("field")).and_then(Value::as_str);
        let date_field = |ty: &str| field_of(ty).is_some_and(|f| is_date_field(schema, f));
        if let Some(obj) = result.as_object_mut() {
            for ty in ["min", "max", "avg", "sum"] {
                if spec.contains_key(ty) && date_field(ty) {
                    let mut value = obj.get("value").cloned().unwrap_or(Value::Null);
                    date_metric(&mut value, "value_as_string", obj);
                    obj.insert("value".into(), value);
                }
            }
            for ty in ["stats", "extended_stats"] {
                if spec.contains_key(ty) && date_field(ty) {
                    for stat in ["min", "max", "avg", "sum"] {
                        let mut value = obj.get(stat).cloned().unwrap_or(Value::Null);
                        date_metric(&mut value, &format!("{stat}_as_string"), obj);
                        obj.insert(stat.into(), value);
                    }
                }
            }
            if spec.contains_key("percentiles")
                && date_field("percentiles")
                && let Some(Value::Object(values)) = obj.get_mut("values")
            {
                let keys: Vec<String> = values.keys().cloned().collect();
                for key in keys {
                    let mut value = values[&key].clone();
                    date_metric(&mut value, &format!("{key}_as_string"), values);
                    values.insert(key, value);
                }
            }
            if spec.contains_key("composite")
                && let Some(Value::Object(after)) = obj.get_mut("after_key")
            {
                for value in after.values_mut() {
                    *value = decode_after_key(value);
                }
            }
            if spec.contains_key("value_count")
                && let Some(value) = obj.get_mut("value")
                && let Some(n) = float_as_exact_i64(value)
            {
                *value = Value::from(n);
            }
            if let Some(ranges) = spec
                .get("range")
                .and_then(|r| r.get("ranges"))
                .and_then(Value::as_array)
                && let Some(Value::Array(buckets)) = obj.get_mut("buckets")
                && buckets.len() == ranges.len()
            {
                for (bucket, range) in buckets.iter_mut().zip(ranges) {
                    let from = range.get("from").and_then(Value::as_f64);
                    let to = range.get("to").and_then(Value::as_f64);
                    if let Some(from) = from {
                        bucket["from"] = Value::from(from);
                    }
                    if let Some(to) = to {
                        bucket["to"] = Value::from(to);
                    }
                    if range.get("key").is_none() {
                        let side = |v: Option<f64>| v.map_or("*".to_string(), java_double);
                        bucket["key"] = Value::String(format!("{}-{}", side(from), side(to)));
                    }
                }
            }
        }
        let is_date_histogram = spec.contains_key("date_histogram");
        let sub_aggs = spec.get("aggs").or_else(|| spec.get("aggregations"));
        let buckets: Option<Vec<&mut Value>> = match result.get_mut("buckets") {
            Some(Value::Array(items)) => Some(items.iter_mut().collect()),
            // Keyed buckets (e.g. `filters`, keyed ranges) come back as an
            // object of name -> bucket.
            Some(Value::Object(map)) => Some(map.values_mut().collect()),
            _ => None,
        };
        match buckets {
            Some(buckets) => {
                for bucket in buckets {
                    if is_date_histogram
                        && let Some(key) = bucket.get_mut("key")
                    {
                        if let Some(millis) = float_as_exact_i64(key) {
                            *key = Value::from(millis);
                        }
                        if let Some(millis) = bucket.get("key").and_then(Value::as_i64)
                            && bucket.get("key_as_string").is_some()
                        {
                            bucket["key_as_string"] =
                                Value::String(crate::date_aggs::format_millis(millis));
                        }
                    }
                    if let Some(sub) = sub_aggs {
                        fix_agg_shapes(schema, sub, bucket);
                    }
                }
            }
            // Single-bucket aggs (e.g. `filter`) nest sub-agg results
            // directly on the result object.
            None => {
                if let Some(sub) = sub_aggs {
                    fix_agg_shapes(schema, sub, result);
                }
            }
        }
    }
}

/// A JSON float's value as i64, when it is whole and exactly
/// representable (within 2^53). Values already serialized as integers
/// return `None` — nothing to rewrite.
fn float_as_exact_i64(value: &Value) -> Option<i64> {
    if value.is_i64() || value.is_u64() {
        return None;
    }
    let f = value.as_f64()?;
    (f.fract() == 0.0 && f.abs() <= 9_007_199_254_740_992.0).then_some(f as i64)
}

/// Parse a timestamp literal (`strict_date_optional_time`, epoch
/// secs/millis, or "now").
pub(crate) fn parse_time_millis(value: &Value) -> Option<i64> {
    match value {
        Value::String(s) => {
            if s == "now" {
                return Some(
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .ok()?
                        .as_millis() as i64,
                );
            }
            // The full `strict_date_optional_time||epoch_millis` grammar,
            // so a bound written the way a document was indexed parses
            // (issue #86).
            rsearch_index::parse_date_string(s)
        }
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Some(rsearch_index::epoch_to_millis(i))
            } else {
                // A float epoch is fractional SECONDS — convert directly to
                // millis; do not re-run the unit heuristic (which would
                // double-scale small pre-1973 values). L3.
                n.as_f64()
                    .filter(|f| f.is_finite())
                    .map(|f| (f * 1000.0) as i64)
            }
        }
        _ => None,
    }
}

/// Scan a query tree for range bounds on the timestamp field, for split
/// pruning. Returns (start_millis, end_millis), either side open.
pub fn extract_time_bounds(query: &Value) -> (Option<i64>, Option<i64>) {
    let mut start = None;
    let mut end = None;
    scan_time_bounds(query, &mut start, &mut end);
    (start, end)
}

/// Only harvest bounds from conjunctive context: a `range` at the top
/// level or under `must`/`filter`. A timestamp range under `should` (OR)
/// or `must_not` (negation) must NOT prune splits — doing so drops
/// matching documents (H3/H4). Recursion into `should`/`must_not` stops
/// bound collection for that subtree.
fn scan_time_bounds(node: &Value, start: &mut Option<i64>, end: &mut Option<i64>) {
    match node {
        Value::Object(map) => {
            if let Some(range) = map.get("range").and_then(Value::as_object) {
                for (field, bounds) in range {
                    if TIMESTAMP_ALIASES.contains(&field.as_str())
                        && let Some(bounds) = bounds.as_object()
                    {
                        for (op, value) in bounds {
                            match (op.as_str(), parse_time_millis(value)) {
                                ("gte" | "gt", Some(ms)) => {
                                    *start = Some(start.map_or(ms, |s: i64| s.max(ms)));
                                }
                                ("lte" | "lt", Some(ms)) => {
                                    *end = Some(end.map_or(ms, |e: i64| e.min(ms)));
                                }
                                _ => {}
                            }
                        }
                    }
                }
            }
            if let Some(bool_body) = map.get("bool").and_then(Value::as_object) {
                // Recurse only into conjunctive clauses.
                for key in ["must", "filter"] {
                    if let Some(clause) = bool_body.get(key) {
                        scan_time_bounds(clause, start, end);
                    }
                }
                // should / must_not deliberately skipped.
                return;
            }
            for value in map.values() {
                scan_time_bounds(value, start, end);
            }
        }
        Value::Array(items) => {
            for item in items {
                scan_time_bounds(item, start, end);
            }
        }
        _ => {}
    }
}

/// Lazily lists the string-valued `_dynamic` paths of the split being
/// searched, so a bare `query_string` can fan out across unmapped fields
/// (issue #42). Only invoked when a query actually needs it; the split
/// reader caches the underlying term-dictionary scan.
pub type DynamicPathsFn<'a> = dyn Fn() -> SearchResult<Vec<String>> + 'a;

/// Translate an ES query object into a Tantivy query against `schema`.
/// `index` supplies tokenizers for match/query_string queries.
pub fn translate_query(
    index: &tantivy::Index,
    schema: &MappedSchema,
    query: &Value,
    dynamic_paths: &DynamicPathsFn,
) -> SearchResult<Box<dyn Query>> {
    let obj = query
        .as_object()
        .ok_or_else(|| SearchError::BadRequest("query must be an object".into()))?;
    let (kind, body) = obj
        .iter()
        .next()
        .ok_or_else(|| SearchError::BadRequest("empty query object".into()))?;
    if obj.len() > 1 {
        return Err(SearchError::BadRequest(format!(
            "query object must have exactly one key, found {}",
            obj.len()
        )));
    }

    match kind.as_str() {
        "match_all" => Ok(Box::new(AllQuery)),
        "bool" => translate_bool(index, schema, body, dynamic_paths),
        "term" => translate_term(schema, body),
        "terms" => translate_terms(schema, body),
        "ids" => translate_ids(schema, body),
        "range" => translate_range(schema, body),
        "prefix" => translate_prefix(schema, body),
        "wildcard" => translate_wildcard(schema, body),
        "regexp" => translate_regexp(schema, body),
        "exists" => translate_exists(schema, body),
        "match" => translate_match(index, schema, body, false),
        "match_phrase" => translate_match(index, schema, body, true),
        "query_string" => translate_query_string(index, schema, body, dynamic_paths),
        // Same engine: our query_string parse is already lenient (never a
        // 400 on a typo), which is the property simple_query_string exists
        // for; `flags` is accepted and ignored.
        "simple_query_string" => translate_query_string(index, schema, body, dynamic_paths),
        other => Err(SearchError::BadRequest(format!(
            "unsupported query type '{other}' (supported: match_all, bool, term, terms, \
             ids, range, prefix, wildcard, regexp, exists, match, match_phrase, \
             query_string, simple_query_string)"
        ))),
    }
}

fn translate_bool(
    index: &tantivy::Index,
    schema: &MappedSchema,
    body: &Value,
    dynamic_paths: &DynamicPathsFn,
) -> SearchResult<Box<dyn Query>> {
    let obj = body
        .as_object()
        .ok_or_else(|| SearchError::BadRequest("bool body must be an object".into()))?;
    let mut clauses: Vec<(Occur, Box<dyn Query>)> = Vec::new();
    for (section, occur) in [
        ("must", Occur::Must),
        ("filter", Occur::Must),
        ("should", Occur::Should),
        ("must_not", Occur::MustNot),
    ] {
        if let Some(value) = obj.get(section) {
            let items: Vec<&Value> = match value {
                Value::Array(items) => items.iter().collect(),
                single => vec![single],
            };
            for item in items {
                clauses.push((occur, translate_query(index, schema, item, dynamic_paths)?));
            }
        }
    }
    if clauses.is_empty() {
        return Ok(Box::new(AllQuery));
    }
    // A bool with only must_not needs a positive base to subtract from.
    if clauses.iter().all(|(occur, _)| *occur == Occur::MustNot) {
        clauses.push((Occur::Must, Box::new(AllQuery)));
    }
    Ok(Box::new(BooleanQuery::new(clauses)))
}

/// Build a typed term for a mapped field from a JSON literal, running a
/// keyword field's `normalizer` over the value first.
fn typed_term(
    field: Field,
    ty: FieldType,
    normalizer: Option<&Normalizer>,
    value: &Value,
) -> SearchResult<Term> {
    let term = match ty {
        FieldType::Keyword | FieldType::Text => {
            let s = value
                .as_str()
                .map(str::to_string)
                .unwrap_or_else(|| value.to_string());
            Term::from_field_text(field, normalize(normalizer, &s).as_ref())
        }
        FieldType::Long => {
            let i = value
                .as_i64()
                .or_else(|| value.as_str().and_then(|s| s.parse().ok()))
                .ok_or_else(|| SearchError::BadRequest("expected integer value".into()))?;
            Term::from_field_i64(field, i)
        }
        FieldType::Double => {
            let f = value
                .as_f64()
                .or_else(|| value.as_str().and_then(|s| s.parse().ok()))
                .ok_or_else(|| SearchError::BadRequest("expected numeric value".into()))?;
            Term::from_field_f64(field, f)
        }
        FieldType::Boolean => {
            let b = value
                .as_bool()
                .or_else(|| value.as_str().and_then(|s| s.parse().ok()))
                .ok_or_else(|| SearchError::BadRequest("expected boolean value".into()))?;
            Term::from_field_bool(field, b)
        }
        FieldType::Date => {
            let ms = parse_time_millis(value)
                .ok_or_else(|| SearchError::BadRequest("expected date value".into()))?;
            Term::from_field_date(field, tantivy::DateTime::from_timestamp_millis(ms))
        }
        FieldType::Ip => {
            let s = value
                .as_str()
                .ok_or_else(|| SearchError::BadRequest("expected IP string".into()))?;
            let ip: IpAddr = s
                .parse()
                .map_err(|_| SearchError::BadRequest(format!("invalid IP '{s}'")))?;
            let ipv6 = match ip {
                IpAddr::V4(v4) => v4.to_ipv6_mapped(),
                IpAddr::V6(v6) => v6,
            };
            Term::from_field_ip_addr(field, ipv6)
        }
    };
    Ok(term)
}

/// Term for an unmapped field: JSON path into `_dynamic`.
fn dynamic_term(field: Field, path: &str, value: &Value) -> Term {
    let mut term = Term::from_field_json_path(field, path, false);
    match value {
        Value::Number(n) if n.is_i64() => term.append_type_and_fast_value(n.as_i64().unwrap()),
        Value::Number(n) => term.append_type_and_fast_value(n.as_f64().unwrap_or(0.0)),
        Value::Bool(b) => term.append_type_and_fast_value(*b),
        other => {
            let s = other.as_str().map(str::to_string).unwrap_or_else(|| other.to_string());
            term.append_type_and_str(&s);
        }
    }
    term
}

fn term_query_for(schema: &MappedSchema, name: &str, value: &Value) -> SearchResult<Box<dyn Query>> {
    let term = match resolve(schema, name) {
        Resolved::Timestamp(field) => {
            let ms = parse_time_millis(value)
                .ok_or_else(|| SearchError::BadRequest("invalid timestamp value".into()))?;
            Term::from_field_date(field, tantivy::DateTime::from_timestamp_millis(ms))
        }
        Resolved::Typed(field, ty) => {
            typed_term(field, ty, field_normalizer(schema, name), value)?
        }
        Resolved::Dynamic(field, path) => dynamic_term(field, &path, value),
        Resolved::DynamicKeyword(Some(field), path) => raw_term(field, &path, value),
        Resolved::DynamicKeyword(None, _) => return Ok(empty_query()),
    };
    Ok(Box::new(TermQuery::new(term, IndexRecordOption::Basic)))
}

/// Read a term-level query's `case_insensitive` (ES 7.10+). A non-boolean
/// is a parse error, as in OpenSearch, rather than a silently ignored
/// parameter.
fn case_insensitive_flag(spec: &Value, kind: &str) -> SearchResult<bool> {
    match spec.get("case_insensitive") {
        None => Ok(false),
        Some(Value::Bool(flag)) => Ok(*flag),
        Some(_) => Err(SearchError::BadRequest(format!(
            "[{kind}] query does not support a non-boolean [case_insensitive]"
        ))),
    }
}

fn translate_term(schema: &MappedSchema, body: &Value) -> SearchResult<Box<dyn Query>> {
    let (name, spec) = single_field(body, "term")?;
    let value = spec.get("value").unwrap_or(spec);
    if case_insensitive_flag(spec, "term")? {
        return case_insensitive_term(schema, name, value);
    }
    term_query_for(schema, name, value)
}

/// `{"term": {"f": {"value": "v", "case_insensitive": true}}}` — the
/// parameter `prefix` and `wildcard` already honored (issue #85). Like
/// them it runs an anchored, case-folded regex against the term
/// dictionary; unlike them it anchors on the whole value.
fn case_insensitive_term(
    schema: &MappedSchema,
    name: &str,
    value: &Value,
) -> SearchResult<Box<dyn Query>> {
    let unsupported = |ty: &str| {
        SearchError::BadRequest(format!(
            "[{name}] field which is of type [{ty}], does not support case insensitive term \
             queries"
        ))
    };
    let mut pattern = String::from("(?s)");
    let field = match resolve(schema, name) {
        Resolved::Typed(field, FieldType::Keyword | FieldType::Text) => field,
        Resolved::Typed(_, ty) => return Err(unsupported(ty.as_str())),
        Resolved::Timestamp(_) => return Err(unsupported("date")),
        Resolved::Dynamic(field, path) | Resolved::DynamicKeyword(Some(field), path) => {
            push_dynamic_path_prefix(&mut pattern, field, &path)?;
            field
        }
        Resolved::DynamicKeyword(None, _) => return Ok(empty_query()),
    };
    let text = value
        .as_str()
        .map(str::to_string)
        .unwrap_or_else(|| value.to_string());
    pattern.push_str("(?i:");
    push_regex_literal_str(&mut pattern, normalize(field_normalizer(schema, name), &text).as_ref());
    pattern.push(')');
    let query = RegexQuery::from_pattern(&pattern, field)
        .map_err(|e| SearchError::BadRequest(format!("invalid term value: {e}")))?;
    Ok(Box::new(query))
}

/// Cap on `ids.values` (ES's default `max_terms_count` is 65536; a bulk
/// lookup chunks at 1000).
const MAX_IDS_VALUES: usize = 10_000;

/// `{"ids": {"values": ["a", "b"]}}` — documents whose `_id` is listed.
fn translate_ids(schema: &MappedSchema, body: &Value) -> SearchResult<Box<dyn Query>> {
    let values = body
        .get("values")
        .and_then(Value::as_array)
        .ok_or_else(|| SearchError::BadRequest("ids query needs a 'values' array".into()))?;
    if values.len() > MAX_IDS_VALUES {
        return Err(SearchError::BadRequest(format!(
            "ids query accepts at most {MAX_IDS_VALUES} values"
        )));
    }
    let clauses: Vec<(Occur, Box<dyn Query>)> = values
        .iter()
        .map(|v| {
            term_query_for(schema, rsearch_index::ID_FIELD, v).map(|q| (Occur::Should, q))
        })
        .collect::<SearchResult<_>>()?;
    Ok(Box::new(BooleanQuery::new(clauses)))
}

fn translate_terms(schema: &MappedSchema, body: &Value) -> SearchResult<Box<dyn Query>> {
    let obj = body
        .as_object()
        .ok_or_else(|| SearchError::BadRequest("terms body must be an object".into()))?;
    // OpenSearch has no `case_insensitive` on `terms`; refusing it beats
    // reading it as a field name.
    if obj.contains_key("case_insensitive") {
        return Err(SearchError::BadRequest(
            "[terms] query does not support [case_insensitive]".into(),
        ));
    }
    let (name, values) = obj
        .iter()
        .find(|(k, _)| *k != "boost")
        .ok_or_else(|| SearchError::BadRequest("terms query needs a field".into()))?;
    let values = values
        .as_array()
        .ok_or_else(|| SearchError::BadRequest("terms values must be an array".into()))?;
    let clauses: Vec<(Occur, Box<dyn Query>)> = values
        .iter()
        .map(|v| term_query_for(schema, name, v).map(|q| (Occur::Should, q)))
        .collect::<SearchResult<_>>()?;
    Ok(Box::new(BooleanQuery::new(clauses)))
}

fn translate_range(schema: &MappedSchema, body: &Value) -> SearchResult<Box<dyn Query>> {
    let obj = body
        .as_object()
        .ok_or_else(|| SearchError::BadRequest("range body must be an object".into()))?;
    let (name, bounds) = obj
        .iter()
        .next()
        .ok_or_else(|| SearchError::BadRequest("range query needs a field".into()))?;
    let bounds = bounds
        .as_object()
        .ok_or_else(|| SearchError::BadRequest("range bounds must be an object".into()))?;

    let make_term = |value: &Value| -> SearchResult<Term> {
        match resolve(schema, name) {
            Resolved::Timestamp(field) => {
                let ms = parse_time_millis(value)
                    .ok_or_else(|| SearchError::BadRequest("invalid timestamp bound".into()))?;
                Ok(Term::from_field_date(
                    field,
                    tantivy::DateTime::from_timestamp_millis(ms),
                ))
            }
            Resolved::Typed(field, ty) => {
                typed_term(field, ty, field_normalizer(schema, name), value)
            }
            Resolved::Dynamic(field, path) => Ok(dynamic_term(field, &path, value)),
            Resolved::DynamicKeyword(Some(field), path) => Ok(raw_term(field, &path, value)),
            Resolved::DynamicKeyword(None, _) => Err(SearchError::BadRequest(String::new())),
        }
    };
    if let Resolved::DynamicKeyword(None, _) = resolve(schema, name) {
        return Ok(empty_query());
    }

    let mut lower = Bound::Unbounded;
    let mut upper = Bound::Unbounded;
    for (op, value) in bounds {
        match op.as_str() {
            "gte" => lower = Bound::Included(make_term(value)?),
            "gt" => lower = Bound::Excluded(make_term(value)?),
            "lte" => upper = Bound::Included(make_term(value)?),
            "lt" => upper = Bound::Excluded(make_term(value)?),
            "boost" | "format" | "time_zone" => {}
            other => {
                return Err(SearchError::BadRequest(format!(
                    "unsupported range operator '{other}'"
                )));
            }
        }
    }
    Ok(Box::new(RangeQuery::new(lower, upper)))
}

/// The single `(field, spec)` pair of a term-level query body. A second
/// non-boost field is an error, matching ES ("[prefix] query doesn't
/// support multiple fields").
fn single_field<'a>(body: &'a Value, kind: &str) -> SearchResult<(&'a String, &'a Value)> {
    let obj = body
        .as_object()
        .ok_or_else(|| SearchError::BadRequest(format!("{kind} body must be an object")))?;
    let mut fields = obj.iter().filter(|(k, _)| *k != "boost");
    let first = fields
        .next()
        .ok_or_else(|| SearchError::BadRequest(format!("{kind} query needs a field")))?;
    if fields.next().is_some() {
        return Err(SearchError::BadRequest(format!(
            "[{kind}] query doesn't support multiple fields"
        )));
    }
    Ok(first)
}

/// Append `c` to a regex pattern as a literal, escaping regex metachars.
fn push_regex_literal(out: &mut String, c: char) {
    if matches!(
        c,
        '.' | '^' | '$' | '*' | '+' | '?' | '(' | ')' | '[' | ']' | '{' | '}' | '|' | '\\'
    ) {
        out.push('\\');
    }
    out.push(c);
}

/// Append a whole string to a regex pattern as literals.
fn push_regex_literal_str(out: &mut String, s: &str) {
    for c in s.chars() {
        push_regex_literal(out, c);
    }
}

/// Append the `_dynamic` term-dictionary key prefix for `path` (path
/// bytes, end-of-path marker, str type byte) to a regex pattern as
/// literals — anchoring the pattern to that path's string terms only,
/// the same key layout Tantivy's own fuzzy query matches against.
fn push_dynamic_path_prefix(out: &mut String, field: Field, path: &str) -> SearchResult<()> {
    let mut term = Term::from_field_json_path(field, path, false);
    term.append_type_and_str("");
    let prefix = std::str::from_utf8(term.serialized_value_bytes()).map_err(|_| {
        SearchError::BadRequest(format!("field path '{path}' is not valid UTF-8"))
    })?;
    push_regex_literal_str(out, prefix);
    Ok(())
}

/// `{"prefix": {"field": {"value": "ab"}}}` (or the `{"field": "ab"}`
/// shorthand) — documents with an indexed term starting with the value.
/// Runs a distance-0 prefix DFA against the term dictionary, so only the
/// dictionary range sharing the prefix is visited (issue #54). As in ES,
/// the value is not analyzed: on `text` fields (and `_dynamic` paths) it
/// must match the indexed tokens, which the default tokenizer lowercases.
/// `case_insensitive: true` (ES 7.10+) routes through an anchored regex
/// whose literal part folds case; the walk stays automaton-bounded.
fn translate_prefix(schema: &MappedSchema, body: &Value) -> SearchResult<Box<dyn Query>> {
    let (name, spec) = single_field(body, "prefix")?;
    let case_insensitive = case_insensitive_flag(spec, "prefix")?;
    // `value` is current ES; `prefix` is the pre-7.x spelling.
    let value = spec.get("value").or_else(|| spec.get("prefix")).unwrap_or(spec);
    let text = value
        .as_str()
        .ok_or_else(|| SearchError::BadRequest("prefix value must be a string".into()))?;
    // A keyword field's normalizer applies to the query input too.
    let normalized = normalize(field_normalizer(schema, name), text);
    let text = normalized.as_ref();

    let not_string_field = || {
        SearchError::BadRequest(format!("prefix query requires a string field, '{name}' is not"))
    };
    if case_insensitive {
        let mut pattern = String::from("(?s)");
        let field = match resolve(schema, name) {
            Resolved::Typed(field, FieldType::Keyword | FieldType::Text) => field,
            Resolved::Typed(..) | Resolved::Timestamp(_) => return Err(not_string_field()),
            Resolved::Dynamic(field, path) | Resolved::DynamicKeyword(Some(field), path) => {
                push_dynamic_path_prefix(&mut pattern, field, &path)?;
                field
            }
            Resolved::DynamicKeyword(None, _) => return Ok(empty_query()),
        };
        pattern.push_str("(?i:");
        push_regex_literal_str(&mut pattern, text);
        pattern.push_str(").*");
        let query = RegexQuery::from_pattern(&pattern, field)
            .map_err(|e| SearchError::BadRequest(format!("invalid prefix value: {e}")))?;
        return Ok(Box::new(query));
    }

    let term = match resolve(schema, name) {
        Resolved::Typed(field, FieldType::Keyword | FieldType::Text) => {
            Term::from_field_text(field, text)
        }
        Resolved::Typed(..) | Resolved::Timestamp(_) => return Err(not_string_field()),
        Resolved::Dynamic(field, path) | Resolved::DynamicKeyword(Some(field), path) => {
            let mut term = Term::from_field_json_path(field, &path, false);
            term.append_type_and_str(text);
            term
        }
        Resolved::DynamicKeyword(None, _) => return Ok(empty_query()),
    };
    Ok(Box::new(FuzzyTermQuery::new_prefix(term, 0, false)))
}

/// An ES wildcard value as an (anchored) regex body: `*` matches any run
/// of characters, `?` exactly one, everything else literally.
fn wildcard_regex_body(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 4);
    for c in value.chars() {
        match c {
            '*' => out.push_str(".*"),
            '?' => out.push('.'),
            c => push_regex_literal(&mut out, c),
        }
    }
    out
}

/// `{"wildcard": {"field": {"value": "*ab*"}}}` (or the `{"field": "*ab*"}`
/// shorthand) — documents with an indexed term matching the pattern:
/// `*` any run of characters, `?` exactly one (issue #53). Executed the
/// way Elasticsearch/OpenSearch executes it: a regex automaton
/// intersected with the term dictionary. A trailing-only wildcard prunes
/// its walk via the literal prefix; a leading wildcard (the iWorldreg
/// `contains` operators) has no prefix to anchor on, so its cost is a
/// walk of the field's term dictionary per split — the same cost profile
/// as ES. As with `prefix`, the value is not analyzed: on `text` fields
/// and `_dynamic` paths it must match the indexed (lowercased) tokens.
/// `case_insensitive: true` (ES 7.10+) folds case in the value while the
/// path/anchor bytes stay exact.
fn translate_wildcard(schema: &MappedSchema, body: &Value) -> SearchResult<Box<dyn Query>> {
    let (name, spec) = single_field(body, "wildcard")?;
    let case_insensitive = case_insensitive_flag(spec, "wildcard")?;
    // `value` is current ES; `wildcard` is the pre-7.x spelling. `boost`
    // and the execution hint `rewrite` are accepted and ignored, as with
    // the other term-level queries.
    let value = spec.get("value").or_else(|| spec.get("wildcard")).unwrap_or(spec);
    let text = value
        .as_str()
        .ok_or_else(|| SearchError::BadRequest("wildcard value must be a string".into()))?;
    // As with `prefix`, a normalizer applies to the pattern's literals.
    let normalized = normalize(field_normalizer(schema, name), text);
    let text = normalized.as_ref();

    // `(?s)` so `*`/`?` cross newlines inside keyword terms, as in ES;
    // the fst regex is anchored to the whole term dictionary key.
    let mut pattern = String::from("(?s)");
    let field = match resolve(schema, name) {
        Resolved::Typed(field, FieldType::Keyword | FieldType::Text) => field,
        Resolved::Typed(..) | Resolved::Timestamp(_) => {
            return Err(SearchError::BadRequest(format!(
                "wildcard query requires a string field, '{name}' is not"
            )));
        }
        // Unmapped fields: the pattern carries the `_dynamic` (or, for
        // `.keyword`, `_dynamic_raw`) path key prefix literally, so only
        // this path's string terms can match.
        Resolved::Dynamic(field, path) | Resolved::DynamicKeyword(Some(field), path) => {
            push_dynamic_path_prefix(&mut pattern, field, &path)?;
            field
        }
        Resolved::DynamicKeyword(None, _) => return Ok(empty_query()),
    };
    if case_insensitive {
        pattern.push_str("(?i:");
        pattern.push_str(&wildcard_regex_body(text));
        pattern.push(')');
    } else {
        pattern.push_str(&wildcard_regex_body(text));
    }
    let query = RegexQuery::from_pattern(&pattern, field)
        .map_err(|e| SearchError::BadRequest(format!("invalid wildcard pattern: {e}")))?;
    Ok(Box::new(query))
}

/// Lucene `RegExp` syntax flags (`flags` on a `regexp` query): which
/// optional operators are on. `ALL` is the default.
#[derive(Clone, Copy)]
struct RegexFlags {
    intersection: bool,
    empty: bool,
    anystring: bool,
    interval: bool,
}

impl RegexFlags {
    fn parse(raw: Option<&str>) -> SearchResult<Self> {
        let all = Self { intersection: true, empty: true, anystring: true, interval: true };
        let Some(raw) = raw else { return Ok(all) };
        let mut flags = Self { intersection: false, empty: false, anystring: false, interval: false };
        for name in raw.split('|').map(str::trim).filter(|n| !n.is_empty()) {
            match name.to_ascii_uppercase().as_str() {
                "ALL" => flags = all,
                "NONE" => {}
                "INTERSECTION" => flags.intersection = true,
                "EMPTY" => flags.empty = true,
                "ANYSTRING" => flags.anystring = true,
                "INTERVAL" => flags.interval = true,
                // No longer an operator in Lucene 10 (OpenSearch 3).
                "COMPLEMENT" => {}
                other => {
                    return Err(SearchError::BadRequest(format!("Unknown regexp flag [{other}]")));
                }
            }
        }
        Ok(flags)
    }
}

/// Translate a Lucene `RegExp` pattern (OpenSearch's `regexp` syntax) into
/// an equivalent Rust regex body. The two agree on `.`, `?`, `+`, `*`,
/// `{n,m}`, `|`, groups and `[...]` classes; they differ where Lucene has
/// operators Rust lacks (`@` any string, `#` the empty language, `"..."`
/// literal strings, `<n-m>` numeric intervals) and where Rust has classes
/// Lucene does not (`\d` is a literal `d` in Lucene).
fn lucene_regex(pattern: &str, flags: RegexFlags) -> SearchResult<String> {
    let chars: Vec<char> = pattern.chars().collect();
    let mut out = String::with_capacity(pattern.len() + 8);
    let mut i = 0;
    let mut in_class = false;
    while i < chars.len() {
        let c = chars[i];
        if c == '\\' {
            // An escaped character is always the literal character.
            match chars.get(i + 1) {
                Some(&next) => {
                    push_regex_literal(&mut out, next);
                    i += 2;
                }
                None => {
                    return Err(SearchError::BadRequest(
                        "invalid regexp: expected character after '\\'".into(),
                    ));
                }
            }
            continue;
        }
        if in_class {
            match c {
                ']' => {
                    in_class = false;
                    out.push(']');
                }
                '^' | '-' => out.push(c),
                // Inside a class every other character is literal.
                other => push_regex_literal(&mut out, other),
            }
            i += 1;
            continue;
        }
        match c {
            '[' => {
                in_class = true;
                out.push('[');
                if chars.get(i + 1) == Some(&'^') {
                    out.push('^');
                    i += 1;
                }
            }
            '.' | '?' | '+' | '*' | '|' | '(' | ')' => out.push(c),
            '{' => {
                // A repeat bound: digits and a comma only.
                let close = chars[i..].iter().position(|&x| x == '}').map(|p| i + p);
                match close {
                    Some(end) if chars[i + 1..end].iter().all(|x| x.is_ascii_digit() || *x == ',') => {
                        out.extend(&chars[i..=end]);
                        i = end;
                    }
                    _ => push_regex_literal(&mut out, c),
                }
            }
            '@' if flags.anystring => out.push_str("(?s:.*)"),
            '#' if flags.empty => out.push_str("(?:[^\\s\\S])"),
            '&' if flags.intersection => {
                return Err(SearchError::BadRequest(
                    "regexp intersection (&) is not supported".into(),
                ));
            }
            '"' => {
                let close = chars[i + 1..].iter().position(|&x| x == '"').map(|p| i + 1 + p);
                let Some(end) = close else {
                    return Err(SearchError::BadRequest(
                        "invalid regexp: unterminated string literal".into(),
                    ));
                };
                out.push_str("(?:");
                for &lit in &chars[i + 1..end] {
                    push_regex_literal(&mut out, lit);
                }
                out.push(')');
                i = end;
            }
            '<' if flags.interval => {
                let close = chars[i..].iter().position(|&x| x == '>').map(|p| i + p);
                let inner: Option<(u64, u64, usize)> = close.and_then(|end| {
                    let body: String = chars[i + 1..end].iter().collect();
                    let (lo, hi) = body.split_once('-')?;
                    Some((lo.parse().ok()?, hi.parse().ok()?, end))
                });
                let Some((lo, hi, end)) = inner else {
                    return Err(SearchError::BadRequest("invalid regexp: malformed <n-m> interval".into()));
                };
                let (lo, hi) = (lo.min(hi), lo.max(hi));
                if hi - lo > 10_000 {
                    return Err(SearchError::BadRequest(
                        "regexp numeric intervals wider than 10000 values are not supported".into(),
                    ));
                }
                let alternatives: Vec<String> = (lo..=hi).map(|n| n.to_string()).collect();
                out.push_str("(?:");
                out.push_str(&alternatives.join("|"));
                out.push(')');
                i = end;
            }
            other => push_regex_literal(&mut out, other),
        }
        i += 1;
    }
    if in_class {
        return Err(SearchError::BadRequest("invalid regexp: unterminated character class".into()));
    }
    Ok(out)
}

/// `{"regexp": {"field": {"value": "s.*"}}}` (or the `{"field": "s.*"}`
/// shorthand) — documents with an indexed term matching the Lucene regular
/// expression, anchored to the whole term. Like `wildcard`, it runs as an
/// automaton over the term dictionary, the value is not analyzed (on
/// `text` fields it matches the lowercased tokens), and
/// `case_insensitive` folds case. `flags` selects Lucene's optional
/// operators; `max_determinized_states` and `rewrite` are accepted.
fn translate_regexp(schema: &MappedSchema, body: &Value) -> SearchResult<Box<dyn Query>> {
    let (name, spec) = single_field(body, "regexp")?;
    let case_insensitive = case_insensitive_flag(spec, "regexp")?;
    let value = spec.get("value").unwrap_or(spec);
    let text = value
        .as_str()
        .ok_or_else(|| SearchError::BadRequest("regexp value must be a string".into()))?;
    let flags = RegexFlags::parse(spec.get("flags").and_then(Value::as_str))?;
    let body = lucene_regex(text, flags)?;

    let mut pattern = String::from("(?s)");
    let field = match resolve(schema, name) {
        Resolved::Typed(field, FieldType::Keyword | FieldType::Text) => field,
        Resolved::Typed(_, ty) => {
            return Err(SearchError::BadRequest(format!(
                "Can only use regexp queries on keyword and text fields - not on [{name}] which \
                 is of type [{}]",
                ty.as_str()
            )));
        }
        Resolved::Timestamp(_) => {
            return Err(SearchError::BadRequest(format!(
                "Can only use regexp queries on keyword and text fields - not on [{name}] which \
                 is of type [date]"
            )));
        }
        Resolved::Dynamic(field, path) | Resolved::DynamicKeyword(Some(field), path) => {
            push_dynamic_path_prefix(&mut pattern, field, &path)?;
            field
        }
        Resolved::DynamicKeyword(None, _) => return Ok(empty_query()),
    };
    if case_insensitive {
        pattern.push_str("(?i:");
        pattern.push_str(&body);
        pattern.push(')');
    } else {
        pattern.push_str("(?:");
        pattern.push_str(&body);
        pattern.push(')');
    }
    let query = RegexQuery::from_pattern(&pattern, field)
        .map_err(|e| SearchError::BadRequest(format!("invalid regexp: {e}")))?;
    Ok(Box::new(query))
}

fn translate_exists(schema: &MappedSchema, body: &Value) -> SearchResult<Box<dyn Query>> {
    let name = body
        .get("field")
        .and_then(Value::as_str)
        .ok_or_else(|| SearchError::BadRequest("exists query needs 'field'".into()))?;
    let field_name = match resolve(schema, name) {
        Resolved::Timestamp(_) => "_timestamp".to_string(),
        Resolved::Typed(..) => name.to_string(),
        Resolved::Dynamic(_, path) => format!("_dynamic.{path}"),
        // `.keyword` exists only for strings within `ignore_above`: the
        // raw field's fast column holds exactly those.
        Resolved::DynamicKeyword(Some(_), path) => {
            format!("{}.{path}", rsearch_index::DYNAMIC_RAW_FIELD)
        }
        Resolved::DynamicKeyword(None, _) => return Ok(empty_query()),
    };
    Ok(Box::new(ExistsQuery::new(field_name, true)))
}

fn tokenize(analyzer: &mut TextAnalyzer, text: &str) -> Vec<String> {
    let mut stream = analyzer.token_stream(text);
    let mut tokens = Vec::new();
    while let Some(token) = stream.next() {
        tokens.push(token.text.clone());
    }
    tokens
}

fn translate_match(
    index: &tantivy::Index,
    schema: &MappedSchema,
    body: &Value,
    phrase: bool,
) -> SearchResult<Box<dyn Query>> {
    let obj = body
        .as_object()
        .ok_or_else(|| SearchError::BadRequest("match body must be an object".into()))?;
    let (name, spec) = obj
        .iter()
        .next()
        .ok_or_else(|| SearchError::BadRequest("match query needs a field".into()))?;
    let text = spec
        .get("query")
        .unwrap_or(spec)
        .as_str()
        .map(str::to_string)
        .unwrap_or_else(|| spec.get("query").unwrap_or(spec).to_string());
    let operator_and = spec
        .get("operator")
        .and_then(Value::as_str)
        .map(|op| op.eq_ignore_ascii_case("and"))
        .unwrap_or(false);

    match resolve(schema, name) {
        Resolved::Typed(field, FieldType::Text) => {
            // Analyze with the tokenizer the split was written with.
            let mut analyzer = index
                .tokenizers()
                .get(schema.text_tokenizer())
                .ok_or_else(|| SearchError::Internal("missing tokenizer".into()))?;
            let tokens = tokenize(&mut analyzer, &text);
            if tokens.is_empty() {
                return Ok(Box::new(BooleanQuery::new(vec![])));
            }
            if phrase {
                if tokens.len() == 1 {
                    return Ok(Box::new(TermQuery::new(
                        Term::from_field_text(field, &tokens[0]),
                        IndexRecordOption::WithFreqsAndPositions,
                    )));
                }
                let terms: Vec<Term> = tokens
                    .iter()
                    .map(|t| Term::from_field_text(field, t))
                    .collect();
                Ok(Box::new(PhraseQuery::new(terms)))
            } else {
                let occur = if operator_and { Occur::Must } else { Occur::Should };
                let clauses: Vec<(Occur, Box<dyn Query>)> = tokens
                    .iter()
                    .map(|t| {
                        (
                            occur,
                            Box::new(TermQuery::new(
                                Term::from_field_text(field, t),
                                IndexRecordOption::Basic,
                            )) as Box<dyn Query>,
                        )
                    })
                    .collect();
                Ok(Box::new(BooleanQuery::new(clauses)))
            }
        }
        // Unmapped fields live in the _dynamic JSON field, which is
        // tokenized — so match must tokenize too.
        Resolved::Dynamic(field, path) => {
            let mut analyzer = index
                .tokenizers()
                .get(schema.text_tokenizer())
                .ok_or_else(|| SearchError::Internal("missing tokenizer".into()))?;
            let tokens = tokenize(&mut analyzer, &text);
            if tokens.is_empty() {
                return Ok(Box::new(BooleanQuery::new(vec![])));
            }
            let make_term = |token: &str| {
                let mut term = Term::from_field_json_path(field, &path, false);
                term.append_type_and_str(token);
                term
            };
            if phrase && tokens.len() > 1 {
                let terms: Vec<Term> = tokens.iter().map(|t| make_term(t)).collect();
                Ok(Box::new(PhraseQuery::new(terms)))
            } else {
                let occur = if operator_and || (phrase && tokens.len() == 1) {
                    Occur::Must
                } else {
                    Occur::Should
                };
                let clauses: Vec<(Occur, Box<dyn Query>)> = tokens
                    .iter()
                    .map(|t| {
                        (
                            occur,
                            Box::new(TermQuery::new(make_term(t), IndexRecordOption::Basic))
                                as Box<dyn Query>,
                        )
                    })
                    .collect();
                Ok(Box::new(BooleanQuery::new(clauses)))
            }
        }
        // `.keyword` analyzes with the keyword analyzer, i.e. the whole
        // text is one term; non-text mapped fields likewise degrade to an
        // exact term.
        _ => term_query_for(schema, name, spec.get("query").unwrap_or(spec)),
    }
}

/// Rewrite `name.keyword:` field prefixes in query-string syntax to
/// `_dynamic_raw.name:` when `name` is unmapped, so Tantivy's parser
/// targets the exact-value field (its `raw` tokenizer keeps the value
/// whole). Only a field position is touched: the token must start the
/// text or follow whitespace, `(`, `+`, `-` or `!`, and end in `:`.
fn rewrite_keyword_paths(schema: &MappedSchema, text: &str) -> String {
    let Some(_) = schema.dynamic_raw else {
        return text.to_string();
    };
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(pos) = rest.find(KEYWORD_PATH_SUFFIX) {
        let after = &rest[pos + KEYWORD_PATH_SUFFIX.len()..];
        // Field name: the run of non-space, non-syntax bytes before `.keyword`.
        let before = &rest[..pos];
        let start = before
            .rfind(|c: char| c.is_whitespace() || matches!(c, '(' | '+' | '-' | '!' | ':' | '"'))
            .map(|i| i + 1)
            .unwrap_or(0);
        let name = &before[start..];
        let is_field_position = after.starts_with(':')
            && !name.is_empty()
            && matches!(resolve(schema, name), Resolved::Dynamic(..));
        if is_field_position {
            out.push_str(&before[..start]);
            out.push_str(rsearch_index::DYNAMIC_RAW_FIELD);
            out.push('.');
            out.push_str(name);
            rest = after;
        } else {
            out.push_str(&rest[..pos + KEYWORD_PATH_SUFFIX.len()]);
            rest = after;
        }
    }
    out.push_str(rest);
    out
}

/// `query_string` / `simple_query_string`. Honors `fields` (with ES `^boost`
/// suffixes and a bare `*`) or `default_field`; without either, every
/// mapped text field plus every string-valued `_dynamic` path is
/// searched, so bare terms search everything tokenized — matching ES,
/// where `default_field` defaults to `*` (issue #42). `default_operator`
/// defaults to OR, as in Elasticsearch/OpenSearch; pass `"and"` to
/// require every term (what a log-search box usually wants — the bundled
/// console does).
fn translate_query_string(
    index: &tantivy::Index,
    schema: &MappedSchema,
    body: &Value,
    all_dynamic_paths: &DynamicPathsFn,
) -> SearchResult<Box<dyn Query>> {
    let query_text = body
        .get("query")
        .and_then(Value::as_str)
        .ok_or_else(|| SearchError::BadRequest("query_string needs 'query'".into()))?;
    // `path.keyword:value` inside the text must reach `_dynamic_raw`, which
    // the parser only does under that field's own name.
    let query_text = &rewrite_keyword_paths(schema, query_text);
    let conjunction = matches!(
        body.get("default_operator").and_then(Value::as_str),
        Some(op) if op.eq_ignore_ascii_case("and")
    );

    // Requested fields: `fields: [..]` wins, else `default_field`, else
    // everything. `*` (alone) means everything too.
    let requested: Vec<String> = match (body.get("fields"), body.get("default_field")) {
        (Some(Value::Array(items)), _) => items
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_string)
            .collect(),
        (_, Some(Value::String(name))) => vec![name.clone()],
        (Some(other), _) => {
            return Err(SearchError::BadRequest(format!(
                "query_string 'fields' must be an array of names, got {other}"
            )));
        }
        _ => Vec::new(),
    };
    let all = requested.is_empty() || requested.iter().any(|f| f.trim_end_matches('^') == "*");

    // Mapped fields go to the parser as default fields (with boosts);
    // unmapped names live under paths of the dynamic JSON field, which the
    // parser can only target through `_dynamic.path:(…)` syntax, so each
    // of those gets its own parse of the wrapped text.
    let mut default_fields: Vec<Field> = Vec::new();
    let mut boosts: Vec<(Field, f32)> = Vec::new();
    let mut dynamic_paths: Vec<(String, f32)> = Vec::new();
    let mut raw_paths: Vec<(String, f32)> = Vec::new();
    let mut legacy_keyword_only = false;
    if all {
        default_fields.extend(
            schema
                .fields
                .values()
                .filter(|mapped| mapped.ty == FieldType::Text)
                .map(|mapped| mapped.field),
        );
        // Kept as a parser default so explicit `path:term` syntax inside
        // the query text resolves into `_dynamic`. A bare term against a
        // JSON field only probes the empty path, though — the parser
        // cannot fan it across every path (issue #42), so each
        // string-valued path the split actually contains gets its own
        // clause below.
        default_fields.push(schema.dynamic);
        dynamic_paths.extend(all_dynamic_paths()?.into_iter().map(|path| (path, 1.0)));
    } else {
        for spec in &requested {
            let (name, boost) = match spec.rsplit_once('^') {
                Some((name, b)) => (name, b.parse::<f32>().unwrap_or(1.0)),
                None => (spec.as_str(), 1.0),
            };
            match resolve(schema, name) {
                Resolved::Typed(field, FieldType::Text | FieldType::Keyword) => {
                    default_fields.push(field);
                    if boost != 1.0 {
                        boosts.push((field, boost));
                    }
                }
                // Numeric/date/ip/timestamp fields can't take free text.
                Resolved::Typed(..) | Resolved::Timestamp(_) => {}
                Resolved::Dynamic(_, path) => dynamic_paths.push((path, boost)),
                Resolved::DynamicKeyword(Some(_), path) => raw_paths.push((path, boost)),
                // No raw field on this split: the clause matches nothing.
                Resolved::DynamicKeyword(None, _) => legacy_keyword_only = true,
            }
        }
        if default_fields.is_empty() && dynamic_paths.is_empty() && raw_paths.is_empty() {
            if legacy_keyword_only {
                return Ok(empty_query());
            }
            return Err(SearchError::BadRequest(
                "query_string 'fields' names no searchable field".into(),
            ));
        }
    }

    let parse = |fields: Vec<Field>, boosts: &[(Field, f32)], text: &str| {
        let mut parser = QueryParser::for_index(index, fields);
        if conjunction {
            parser.set_conjunction_by_default();
        }
        for (field, boost) in boosts {
            parser.set_field_boost(*field, *boost);
        }
        // Lenient parse: queries from UIs often contain minor syntax slips.
        let (query, _errors) = parser.parse_query_lenient(text);
        query
    };
    let mut clauses: Vec<(Occur, Box<dyn Query>)> = Vec::new();
    if !default_fields.is_empty() {
        clauses.push((Occur::Should, parse(default_fields, &boosts, query_text)));
    }
    for (path, boost) in dynamic_paths {
        let wrapped = format!("{}.{path}:({query_text})", rsearch_index::DYNAMIC_FIELD);
        let boosts = if boost != 1.0 { vec![(schema.dynamic, boost)] } else { Vec::new() };
        clauses.push((Occur::Should, parse(vec![schema.dynamic], &boosts, &wrapped)));
    }
    // `.keyword` fields parse against `_dynamic_raw`, whose `raw`
    // tokenizer makes the whole text one exact term.
    if let Some(raw) = schema.dynamic_raw {
        for (path, boost) in raw_paths {
            let wrapped = format!("{}.{path}:({query_text})", rsearch_index::DYNAMIC_RAW_FIELD);
            let boosts = if boost != 1.0 { vec![(raw, boost)] } else { Vec::new() };
            clauses.push((Occur::Should, parse(vec![raw], &boosts, &wrapped)));
        }
    }
    if clauses.is_empty() {
        return Ok(empty_query());
    }
    Ok(match clauses.len() {
        1 => clauses.pop().map(|(_, q)| q).expect("one clause"),
        _ => Box::new(BooleanQuery::new(clauses)),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rsearch_index::IndexMapping;

    fn schema() -> MappedSchema {
        MappedSchema::build(
            IndexMapping::from_json(&serde_json::json!({
                "properties": {
                    "service": {"type": "keyword"},
                    "message": {"type": "text"},
                    "status": {"type": "long"},
                }
            }))
            .unwrap(),
        )
    }

    fn index(schema: &MappedSchema) -> tantivy::Index {
        schema.create_in_ram()
    }

    /// Path provider for tests: scans the in-RAM index the way the real
    /// executor's split reader does (minus the per-split cache).
    fn paths_of<'a>(idx: &'a tantivy::Index, schema: &'a MappedSchema) -> impl Fn() -> SearchResult<Vec<String>> + 'a {
        move || {
            let searcher = idx.reader().map_err(SearchError::Tantivy)?.searcher();
            rsearch_index::dynamic_string_paths(&searcher, schema.dynamic)
                .map_err(SearchError::Tantivy)
        }
    }

    #[test]
    fn translates_supported_queries() {
        let s = schema();
        let idx = index(&s);
        for query in [
            serde_json::json!({"match_all": {}}),
            serde_json::json!({"term": {"service": {"value": "api"}}}),
            serde_json::json!({"term": {"service": "api"}}),
            serde_json::json!({"terms": {"status": [200, 500]}}),
            serde_json::json!({"range": {"status": {"gte": 400}}}),
            serde_json::json!({"range": {"@timestamp": {"gte": "2026-07-24T00:00:00Z", "lte": "now"}}}),
            serde_json::json!({"prefix": {"service": {"value": "ap"}}}),
            serde_json::json!({"prefix": {"service": "ap"}}),
            serde_json::json!({"wildcard": {"service": {"value": "*p*"}}}),
            serde_json::json!({"wildcard": {"service": "a?i"}}),
            serde_json::json!({"exists": {"field": "service"}}),
            serde_json::json!({"match": {"message": "user login"}}),
            serde_json::json!({"match": {"message": {"query": "user login", "operator": "and"}}}),
            serde_json::json!({"match_phrase": {"message": "user login"}}),
            serde_json::json!({"query_string": {"query": "service:api AND status:500"}}),
            serde_json::json!({"bool": {
                "must": [{"term": {"service": "api"}}],
                "must_not": [{"term": {"status": 200}}],
                "filter": {"range": {"@timestamp": {"gte": 0}}},
            }}),
            serde_json::json!({"term": {"unmapped_field": "value"}}),
        ] {
            translate_query(&idx, &s, &query, &paths_of(&idx, &s))
                .unwrap_or_else(|e| panic!("query {query} failed: {e}"));
        }
    }

    /// Index three docs and count hits for a query: exercises field
    /// targeting end to end (mapped text, keyword, and unmapped/dynamic).
    fn hits(query: &serde_json::Value) -> usize {
        use rsearch_index::DocumentConverter;
        use tantivy::collector::Count;
        let s = schema();
        let idx = index(&s);
        let converter = DocumentConverter::new(s.clone());
        let mut writer = idx.writer_with_num_threads(1, 20 << 20).unwrap();
        for doc in [
            serde_json::json!({"message": "ada lovelace wrote notes", "service": "api", "name": "Ada"}),
            serde_json::json!({"message": "charles babbage engine", "service": "worker", "name": "Lovelace"}),
            serde_json::json!({"message": "unrelated text", "service": "api", "name": "Nobody"}),
        ] {
            let (doc, _) = converter
                .convert(doc, tantivy::DateTime::from_timestamp_millis(0))
                .unwrap();
            writer.add_document(doc).unwrap();
        }
        writer.commit().unwrap();
        let searcher = idx.reader().unwrap().searcher();
        let q = translate_query(&idx, &s, query, &paths_of(&idx, &s))
            .unwrap_or_else(|e| panic!("{query}: {e}"));
        searcher.search(&q, &Count).unwrap()
    }

    /// Index `docs` under `schema_version` and count hits for `query`.
    fn count_in(schema_version: u32, docs: &[serde_json::Value], query: &serde_json::Value) -> usize {
        use rsearch_index::{DocumentConverter, IndexMapping};
        use tantivy::collector::Count;
        let s = MappedSchema::build_versioned(IndexMapping::default(), schema_version);
        let idx = index(&s);
        let converter = DocumentConverter::new(s.clone());
        let mut writer = idx.writer_with_num_threads(1, 20 << 20).unwrap();
        for doc in docs {
            let (doc, _) = converter
                .convert(doc.clone(), tantivy::DateTime::from_timestamp_millis(0))
                .unwrap();
            writer.add_document(doc).unwrap();
        }
        writer.commit().unwrap();
        let searcher = idx.reader().unwrap().searcher();
        let q = translate_query(&idx, &s, query, &paths_of(&idx, &s))
            .unwrap_or_else(|e| panic!("{query}: {e}"));
        searcher.search(&q, &Count).unwrap()
    }

    /// The issue #66 documents plus one whose value is past `ignore_above`.
    fn issue66_docs() -> Vec<serde_json::Value> {
        vec![
            serde_json::json!({"role": "tech_admin", "n": 1, "print_status": "printed", "tag": "Foo-Bar_baz"}),
            serde_json::json!({"role": "super_admin", "n": 2, "print_status": "not printed", "tag": "x"}),
            serde_json::json!({"role": "a".repeat(rsearch_index::KEYWORD_IGNORE_ABOVE + 1)}),
        ]
    }

    /// Every expectation here was taken from OpenSearch 3.6 running the
    /// same documents in a dynamically mapped index (issue #66).
    #[test]
    fn dynamic_fields_match_opensearch_semantics() {
        let docs = issue66_docs();
        let long = "a".repeat(rsearch_index::KEYWORD_IGNORE_ABOVE + 1);
        let cases: Vec<(serde_json::Value, usize)> = vec![
            // term is unanalyzed against standard-analyzer tokens: `_` joins.
            (serde_json::json!({"term": {"role": "tech_admin"}}), 1),
            (serde_json::json!({"term": {"role": "super_admin"}}), 1),
            (serde_json::json!({"term": {"role": "Tech_Admin"}}), 0),
            (serde_json::json!({"term": {"role": "admin"}}), 0),
            (serde_json::json!({"term": {"role": "tech"}}), 0),
            // A text-field term still matches a token inside a longer value.
            (serde_json::json!({"term": {"print_status": "printed"}}), 2),
            // `.keyword` is the exact value.
            (serde_json::json!({"term": {"print_status.keyword": "printed"}}), 1),
            (serde_json::json!({"term": {"role.keyword": "tech_admin"}}), 1),
            (serde_json::json!({"term": {"role.keyword": {"value": "tech_admin"}}}), 1),
            (serde_json::json!({"term": {"role.keyword": "Tech_Admin"}}), 0),
            (serde_json::json!({"terms": {"role.keyword": ["tech_admin", "x"]}}), 1),
            // match analyzes; on `.keyword` the whole text is one term.
            (serde_json::json!({"match": {"role": "Tech_Admin"}}), 1),
            (serde_json::json!({"match": {"role.keyword": "tech_admin"}}), 1),
            (serde_json::json!({"match": {"role.keyword": "Tech_Admin"}}), 0),
            (serde_json::json!({"match_phrase": {"print_status": "not printed"}}), 1),
            (serde_json::json!({"match_phrase": {"print_status.keyword": "not printed"}}), 1),
            // `-` splits, `_` joins, everything lowercases.
            (serde_json::json!({"term": {"tag": "foo"}}), 1),
            (serde_json::json!({"term": {"tag": "bar_baz"}}), 1),
            // prefix / wildcard on tokens vs the exact value.
            (serde_json::json!({"prefix": {"role": "tech"}}), 1),
            (serde_json::json!({"prefix": {"role.keyword": "tech"}}), 1),
            (serde_json::json!({"prefix": {"role.keyword": {"value": "TECH", "case_insensitive": true}}}), 1),
            (serde_json::json!({"wildcard": {"role": "*admin"}}), 2),
            (serde_json::json!({"wildcard": {"print_status": "*print*"}}), 2),
            (serde_json::json!({"wildcard": {"print_status.keyword": "*print*"}}), 2),
            (serde_json::json!({"wildcard": {"print_status.keyword": "not*"}}), 1),
            // exists on `.keyword` excludes values past ignore_above.
            (serde_json::json!({"exists": {"field": "role"}}), 3),
            (serde_json::json!({"exists": {"field": "role.keyword"}}), 2),
            (serde_json::json!({"range": {"role.keyword": {"gte": "s"}}}), 2),
            (serde_json::json!({"range": {"role.keyword": {"gte": "tech_admin", "lte": "tech_admin"}}}), 1),
            // ignore_above: no keyword value; the text field split the
            // over-long word at max_token_length, so the whole is no term.
            (serde_json::json!({"term": {"role.keyword": long}}), 0),
            (serde_json::json!({"term": {"role": long}}), 0),
            // Numbers have no `.keyword`; unknown fields match nothing.
            (serde_json::json!({"term": {"n": 1}}), 1),
            (serde_json::json!({"term": {"n.keyword": 1}}), 0),
            (serde_json::json!({"term": {"nope": 1}}), 0),
            // query_string: field syntax, bare terms, and `.keyword` paths.
            (serde_json::json!({"query_string": {"query": "role.keyword:tech_admin"}}), 1),
            (serde_json::json!({"query_string": {"query": "role.keyword:Tech_Admin"}}), 0),
            (serde_json::json!({"query_string": {"query": "role:admin"}}), 0),
            (serde_json::json!({"query_string": {"query": "admin"}}), 0),
            (serde_json::json!({"query_string": {"query": "tech_admin"}}), 1),
            (serde_json::json!({"query_string": {"query": "tech_admin", "fields": ["role.keyword"]}}), 1),
            (serde_json::json!({"query_string": {"query": "\"not printed\"", "fields": ["print_status.keyword"]}}), 1),
            (serde_json::json!({"bool": {"must_not": [{"term": {"role.keyword": "tech_admin"}}]}}), 2),
        ];
        for (query, expected) in cases {
            assert_eq!(count_in(2, &docs, &query), expected, "{query}");
        }
    }

    /// Splits written before schema version 2 have no `.keyword` view:
    /// those clauses match nothing there rather than failing the request.
    #[test]
    fn keyword_clauses_are_empty_on_legacy_splits() {
        let docs = issue66_docs();
        for query in [
            serde_json::json!({"term": {"role.keyword": "tech_admin"}}),
            serde_json::json!({"terms": {"role.keyword": ["tech_admin"]}}),
            serde_json::json!({"prefix": {"role.keyword": "tech"}}),
            serde_json::json!({"prefix": {"role.keyword": {"value": "tech", "case_insensitive": true}}}),
            serde_json::json!({"wildcard": {"role.keyword": "*admin"}}),
            serde_json::json!({"exists": {"field": "role.keyword"}}),
            serde_json::json!({"range": {"role.keyword": {"gte": "a"}}}),
            serde_json::json!({"match": {"role.keyword": "tech_admin"}}),
            serde_json::json!({"query_string": {"query": "tech_admin", "fields": ["role.keyword"]}}),
            serde_json::json!({"query_string": {"query": "role.keyword:tech_admin"}}),
        ] {
            assert_eq!(count_in(1, &docs, &query), 0, "{query}");
        }
        // The legacy tokenizer is still used to read legacy splits.
        assert_eq!(count_in(1, &docs, &serde_json::json!({"match": {"role": "admin"}})), 2);
    }

    #[test]
    fn keyword_paths_rewrite_only_in_field_position() {
        let s = schema();
        assert_eq!(
            rewrite_keyword_paths(&s, "role.keyword:x AND (city.keyword:y OR -zip.keyword:z)"),
            "_dynamic_raw.role:x AND (_dynamic_raw.city:y OR -_dynamic_raw.zip:z)"
        );
        // Not a field position, a mapped field, or a bare value: untouched.
        assert_eq!(rewrite_keyword_paths(&s, "find role.keyword here"), "find role.keyword here");
        assert_eq!(rewrite_keyword_paths(&s, "service.keyword:api"), "service.keyword:api");
        // Aggregations on `.keyword` read the raw field's fast column.
        let aggs = rewrite_agg_fields(&s, &serde_json::json!({"r": {"terms": {"field": "role.keyword"}}}));
        assert_eq!(aggs["r"]["terms"]["field"], "_dynamic_raw.role");
        let aggs = rewrite_agg_fields(&s, &serde_json::json!({"r": {"terms": {"field": "role"}}}));
        assert_eq!(aggs["r"]["terms"]["field"], "_dynamic.role");
    }

    #[test]
    fn query_string_honors_fields_and_default_field() {
        // Bare terms search mapped text fields AND every string-valued
        // dynamic path (issue #42): "lovelace" is in doc 1's message and
        // doc 2's unmapped name.
        assert_eq!(hits(&serde_json::json!({"query_string": {"query": "lovelace"}})), 2);
        assert_eq!(hits(&serde_json::json!({"query_string": {"query": "name:lovelace"}})), 1);
        // Only the mapped text field.
        assert_eq!(
            hits(&serde_json::json!({"query_string": {"query": "lovelace", "fields": ["message"]}})),
            1
        );
        // Only the unmapped (dynamic) field, with a boost suffix.
        assert_eq!(
            hits(&serde_json::json!({"query_string": {"query": "lovelace", "fields": ["name^2"]}})),
            1
        );
        assert_eq!(
            hits(&serde_json::json!({"query_string": {"query": "Lovelace", "default_field": "name"}})),
            1
        );
        // Keyword field is exact.
        assert_eq!(
            hits(&serde_json::json!({"query_string": {"query": "api", "fields": ["service"]}})),
            2
        );
        // `*` means everything; OR is the default operator (ES), AND opt-in.
        assert_eq!(
            hits(&serde_json::json!({"query_string": {"query": "ada engine", "fields": ["*"]}})),
            2
        );
        assert_eq!(
            hits(&serde_json::json!({"query_string": {"query": "ada", "fields": ["message", "name"]}})),
            1
        );
        assert_eq!(
            hits(&serde_json::json!({"query_string": {
                "query": "ada engine", "fields": ["message"], "default_operator": "and"}})),
            0
        );
        assert_eq!(
            hits(&serde_json::json!({"query_string": {
                "query": "ada lovelace", "fields": ["message"], "default_operator": "AND"}})),
            1
        );
        // simple_query_string is the same engine, and never a 400 on typos
        // (the broken clause is parsed leniently, not rejected).
        assert_eq!(
            hits(&serde_json::json!({"simple_query_string": {
                "query": "lovelace \"unbalanced AND", "fields": ["message", "name"],
                "flags": "ALL"}})),
            2
        );
        // A field list naming nothing searchable is an error, not silence.
        let s = schema();
        let idx = index(&s);
        assert!(
            translate_query(
                &idx,
                &s,
                &serde_json::json!({"query_string": {"query": "x", "fields": ["status"]}}),
                &paths_of(&idx, &s),
            )
            .is_err()
        );
    }

    /// Issue #42: an index whose mapping declares no text fields (the
    /// default for indices that documents are simply posted into) must
    /// still match bare `query_string` terms — everything lives in
    /// `_dynamic`, and each string-valued path gets fanned out.
    #[test]
    fn bare_query_string_searches_dynamic_paths() {
        use rsearch_index::DocumentConverter;
        use tantivy::collector::Count;
        let s = MappedSchema::build(rsearch_index::IndexMapping::default());
        let idx = index(&s);
        let converter = DocumentConverter::new(s.clone());
        let mut writer = idx.writer_with_num_threads(1, 20 << 20).unwrap();
        for doc in [
            serde_json::json!({"message": "23 jobs scheduled", "ctx": {"queue": "default"}}),
            serde_json::json!({"message": "idle worker", "log.level": "error", "code": 500}),
        ] {
            let (doc, _) = converter
                .convert(doc, tantivy::DateTime::from_timestamp_millis(0))
                .unwrap();
            writer.add_document(doc).unwrap();
        }
        writer.commit().unwrap();
        let searcher = idx.reader().unwrap().searcher();
        let count = |query: &serde_json::Value| {
            let q = translate_query(&idx, &s, query, &paths_of(&idx, &s))
                .unwrap_or_else(|e| panic!("{query}: {e}"));
            searcher.search(&q, &Count).unwrap()
        };
        // Bare term, top-level path.
        assert_eq!(count(&serde_json::json!({"query_string": {"query": "jobs"}})), 1);
        // Nested path and a dotted literal key both participate.
        assert_eq!(count(&serde_json::json!({"query_string": {"query": "queue"}})), 0);
        assert_eq!(count(&serde_json::json!({"query_string": {"query": "default"}})), 1);
        assert_eq!(count(&serde_json::json!({"query_string": {"query": "error"}})), 1);
        // `fields: ["*"]` is the same path (Grafana sends this shape).
        assert_eq!(
            count(&serde_json::json!({"query_string": {"query": "jobs", "fields": ["*"]}})),
            1
        );
        // OR across docs; AND narrows within a path.
        assert_eq!(
            count(&serde_json::json!({"query_string": {"query": "jobs idle"}})),
            2
        );
        assert_eq!(
            count(&serde_json::json!({"query_string": {
                "query": "jobs scheduled", "default_operator": "and"}})),
            1
        );
        // Known divergence from ES: each path is its own parse, so AND
        // does not span different unmapped fields ("idle" in message,
        // "error" in log.level — ES would match doc 2). Same pre-existing
        // limitation as an explicit multi-path `fields` list.
        assert_eq!(
            count(&serde_json::json!({"query_string": {
                "query": "idle error", "default_operator": "and"}})),
            0
        );
        // simple_query_string rides the same engine.
        assert_eq!(
            count(&serde_json::json!({"simple_query_string": {"query": "jobs"}})),
            1
        );
    }

    /// Issue #54: `prefix` maps the iWorldreg "starts with" operator onto
    /// the term dictionary — keyword, text, and unmapped (dynamic) fields.
    #[test]
    fn prefix_query_matches_term_starts() {
        // Keyword field ("api" ×2, "worker" ×1): raw terms, case kept.
        assert_eq!(hits(&serde_json::json!({"prefix": {"service": {"value": "ap"}}})), 2);
        assert_eq!(hits(&serde_json::json!({"prefix": {"service": "work"}})), 1);
        assert_eq!(hits(&serde_json::json!({"prefix": {"service": "api"}})), 2);
        assert_eq!(hits(&serde_json::json!({"prefix": {"service": "apix"}})), 0);
        // Pre-7.x spelling.
        assert_eq!(hits(&serde_json::json!({"prefix": {"service": {"prefix": "ap"}}})), 2);
        // Text field: matches against the indexed (lowercased) tokens.
        assert_eq!(hits(&serde_json::json!({"prefix": {"message": "babb"}})), 1);
        assert_eq!(hits(&serde_json::json!({"prefix": {"message": "lovel"}})), 1);
        // Unmapped field ("Ada"/"Lovelace"/"Nobody" in _dynamic, tokenized
        // lowercase by the default analyzer).
        assert_eq!(hits(&serde_json::json!({"prefix": {"name": "lovel"}})), 1);
        assert_eq!(hits(&serde_json::json!({"prefix": {"name": "nob"}})), 1);
        assert_eq!(hits(&serde_json::json!({"prefix": {"name": "zz"}})), 0);
        // Empty prefix: every doc with a term in the field (ES parity).
        assert_eq!(hits(&serde_json::json!({"prefix": {"service": ""}})), 3);
        // case_insensitive (ES 7.10+): folds case on keyword, text, and
        // dynamic fields; false (the default) stays exact.
        assert_eq!(
            hits(&serde_json::json!({"prefix": {"service": {"value": "AP", "case_insensitive": true}}})),
            2
        );
        assert_eq!(
            hits(&serde_json::json!({"prefix": {"message": {"value": "LOVEL", "case_insensitive": true}}})),
            1
        );
        assert_eq!(
            hits(&serde_json::json!({"prefix": {"name": {"value": "lOvEl", "case_insensitive": true}}})),
            1
        );
        assert_eq!(
            hits(&serde_json::json!({"prefix": {"name": {"value": "zz", "case_insensitive": true}}})),
            0
        );
        assert_eq!(
            hits(&serde_json::json!({"prefix": {"service": {"value": "AP", "case_insensitive": false}}})),
            0
        );
        // Inside a bool must_not (the iWorldreg "not_contain" shape).
        assert_eq!(
            hits(&serde_json::json!({"bool": {"must_not": [{"prefix": {"service": "ap"}}]}})),
            1
        );
    }

    /// Issue #53: `wildcard` implements the six iWorldreg "contains"
    /// operators — `*value*` shapes on keyword, text, and dynamic fields.
    #[test]
    fn wildcard_query_matches_terms() {
        // Keyword field: "api" ×2, "worker" ×1.
        assert_eq!(hits(&serde_json::json!({"wildcard": {"service": {"value": "*ork*"}}})), 1);
        assert_eq!(hits(&serde_json::json!({"wildcard": {"service": "a*i"}})), 2);
        assert_eq!(hits(&serde_json::json!({"wildcard": {"service": "?pi"}})), 2);
        assert_eq!(hits(&serde_json::json!({"wildcard": {"service": "w?rker"}})), 1);
        assert_eq!(hits(&serde_json::json!({"wildcard": {"service": "*"}})), 3);
        assert_eq!(hits(&serde_json::json!({"wildcard": {"service": "*xyz*"}})), 0);
        // A plain value with no wildcard is an exact term match.
        assert_eq!(hits(&serde_json::json!({"wildcard": {"service": "api"}})), 2);
        // Pre-7.x spelling; boost tolerated.
        assert_eq!(
            hits(&serde_json::json!({"wildcard": {"service": {"wildcard": "*ork*", "boost": 2.0}}})),
            1
        );
        // Text field: matches indexed (lowercased) tokens.
        assert_eq!(hits(&serde_json::json!({"wildcard": {"message": "*ovel*"}})), 1);
        assert_eq!(hits(&serde_json::json!({"wildcard": {"message": "*abbag*"}})), 1);
        // Unmapped (dynamic) field.
        assert_eq!(hits(&serde_json::json!({"wildcard": {"name": "*ovel*"}})), 1);
        assert_eq!(hits(&serde_json::json!({"wildcard": {"name": "*obod*"}})), 1);
        assert_eq!(hits(&serde_json::json!({"wildcard": {"name": "*zz*"}})), 0);
        // Regex metachars in the value are literal, not regex syntax.
        assert_eq!(hits(&serde_json::json!({"wildcard": {"service": "a.i"}})), 0);
        assert_eq!(hits(&serde_json::json!({"wildcard": {"service": "*(api)*"}})), 0);
        // case_insensitive (ES 7.10+) folds the value; the default stays
        // exact.
        assert_eq!(
            hits(&serde_json::json!({"wildcard": {"service": {"value": "*ORK*", "case_insensitive": true}}})),
            1
        );
        assert_eq!(
            hits(&serde_json::json!({"wildcard": {"name": {"value": "*OVEL*", "case_insensitive": true}}})),
            1
        );
        assert_eq!(
            hits(&serde_json::json!({"wildcard": {"service": {"value": "*ORK*", "case_insensitive": false}}})),
            0
        );
        // The must_not shape (the iWorldreg "not_contain" operator).
        assert_eq!(
            hits(&serde_json::json!({"bool": {"must_not": [{"wildcard": {"service": "*p*"}}]}})),
            1
        );
    }

    /// A wildcard on one `_dynamic` path must not leak matches from a
    /// sibling path sharing the same Tantivy field.
    #[test]
    fn wildcard_dynamic_path_is_isolated() {
        use rsearch_index::DocumentConverter;
        use tantivy::collector::Count;
        let s = MappedSchema::build(rsearch_index::IndexMapping::default());
        let idx = index(&s);
        let converter = DocumentConverter::new(s.clone());
        let mut writer = idx.writer_with_num_threads(1, 20 << 20).unwrap();
        for doc in [
            serde_json::json!({"tag": "alpha", "note": "gamma"}),
            serde_json::json!({"tag": "beta", "note": "alphabet"}),
        ] {
            let (doc, _) = converter
                .convert(doc, tantivy::DateTime::from_timestamp_millis(0))
                .unwrap();
            writer.add_document(doc).unwrap();
        }
        writer.commit().unwrap();
        let searcher = idx.reader().unwrap().searcher();
        let count = |query: &serde_json::Value| {
            let q = translate_query(&idx, &s, query, &paths_of(&idx, &s))
                .unwrap_or_else(|e| panic!("{query}: {e}"));
            searcher.search(&q, &Count).unwrap()
        };
        // "alph" appears under tag in doc 1 and under note in doc 2 —
        // each path only sees its own terms.
        assert_eq!(count(&serde_json::json!({"wildcard": {"tag": "*alph*"}})), 1);
        assert_eq!(count(&serde_json::json!({"wildcard": {"note": "*alph*"}})), 1);
        assert_eq!(count(&serde_json::json!({"wildcard": {"note": "*amm*"}})), 1);
        assert_eq!(count(&serde_json::json!({"wildcard": {"tag": "*amm*"}})), 0);
        // A path no document has matches nothing.
        assert_eq!(count(&serde_json::json!({"wildcard": {"missing": "*a*"}})), 0);
    }

    #[test]
    fn wildcard_query_rejects_bad_shapes() {
        let s = schema();
        let idx = index(&s);
        for query in [
            serde_json::json!({"wildcard": {"status": "*4*"}}),
            serde_json::json!({"wildcard": {"@timestamp": "*2026*"}}),
            serde_json::json!({"wildcard": {"service": 5}}),
            // Multiple fields: ES 400s rather than picking one.
            serde_json::json!({"wildcard": {"service": "*a*", "message": "*b*"}}),
        ] {
            let err = translate_query(&idx, &s, &query, &paths_of(&idx, &s)).unwrap_err();
            assert!(matches!(err, SearchError::BadRequest(_)), "query {query}: {err}");
        }
    }

    #[test]
    fn prefix_query_rejects_bad_shapes() {
        let s = schema();
        let idx = index(&s);
        for query in [
            // Numeric mapped field.
            serde_json::json!({"prefix": {"status": "4"}}),
            // ... also under case_insensitive's regex path.
            serde_json::json!({"prefix": {"status": {"value": "4", "case_insensitive": true}}}),
            // Timestamp.
            serde_json::json!({"prefix": {"@timestamp": "2026"}}),
            // Non-string value.
            serde_json::json!({"prefix": {"service": 5}}),
            // Multiple fields: ES 400s rather than picking one.
            serde_json::json!({"prefix": {"service": "a", "message": "b"}}),
        ] {
            let err = translate_query(&idx, &s, &query, &paths_of(&idx, &s)).unwrap_err();
            assert!(matches!(err, SearchError::BadRequest(_)), "query {query}: {err}");
        }
    }

    #[test]
    fn rejects_unsupported_query_types() {
        let s = schema();
        let idx = index(&s);
        let err = translate_query(
            &idx,
            &s,
            &serde_json::json!({"fuzzy": {"message": "opps"}}),
            &paths_of(&idx, &s),
        )
        .unwrap_err();
        assert!(matches!(err, SearchError::BadRequest(_)));
        assert!(err.to_string().contains("unsupported query type"));
    }

    #[test]
    fn extracts_time_bounds_from_nested_query() {
        let query = serde_json::json!({"bool": {"filter": [
            {"term": {"service": "api"}},
            {"range": {"@timestamp": {"gte": 1_753_300_000_000_i64, "lte": 1_753_300_060_000_i64}}},
        ]}});
        let (start, end) = extract_time_bounds(&query);
        assert_eq!(start, Some(1_753_300_000_000));
        assert_eq!(end, Some(1_753_300_060_000));
    }

    #[test]
    fn time_bounds_ignore_must_not_and_should() {
        // A timestamp range under must_not asks for docs OUTSIDE it — must
        // not prune (H4).
        let must_not = serde_json::json!({"bool": {"must_not": [
            {"range": {"@timestamp": {"gte": 1_753_300_000_000_i64}}}
        ]}});
        assert_eq!(extract_time_bounds(&must_not), (None, None));

        // OR of two ranges: intersecting them would drop hits (H4).
        let should = serde_json::json!({"bool": {"should": [
            {"range": {"@timestamp": {"gte": 100, "lte": 200}}},
            {"range": {"@timestamp": {"gte": 900, "lte": 1000}}},
        ]}});
        assert_eq!(extract_time_bounds(&should), (None, None));

        // But a must/filter range still prunes.
        let must = serde_json::json!({"bool": {"must": [
            {"range": {"@timestamp": {"gte": 1_753_300_000_000_i64}}}
        ]}});
        assert_eq!(extract_time_bounds(&must), (Some(1_753_300_000_000), None));
    }

    #[test]
    fn float_epoch_seconds_not_double_scaled() {
        // Pre-1973 fractional epoch seconds: must become millis once, not
        // twice (L3).
        let bounds = super::parse_time_millis(&serde_json::json!(1000.5));
        assert_eq!(bounds, Some(1_000_500));
    }

    #[test]
    fn agg_named_format_is_not_dropped() {
        // A user aggregation literally named "format" must survive; only a
        // "format" param inside a param block (with "field") is stripped (L4).
        let s = schema();
        let aggs = serde_json::json!({
            "format": {"terms": {"field": "service"}},
            "by_time": {"date_histogram": {
                "field": "@timestamp", "fixed_interval": "1m",
                "format": "epoch_millis", "time_zone": "UTC"
            }},
        });
        let out = rewrite_agg_fields(&s, &aggs);
        assert!(out.get("format").is_some(), "user agg 'format' was dropped");
        assert_eq!(out["by_time"]["date_histogram"]["field"], "_timestamp");
        assert!(out["by_time"]["date_histogram"].get("format").is_none());
        assert!(out["by_time"]["date_histogram"].get("time_zone").is_none());
    }

    #[test]
    fn rewrites_agg_fields() {
        let s = schema();
        let aggs = serde_json::json!({
            "by_time": {
                "date_histogram": {"field": "@timestamp", "fixed_interval": "1m"},
                "aggs": {"by_level": {"terms": {"field": "level"}}}
            },
            "by_service": {"terms": {"field": "service"}}
        });
        let rewritten = rewrite_agg_fields(&s, &aggs);
        assert_eq!(
            rewritten["by_time"]["date_histogram"]["field"],
            "_timestamp"
        );
        assert_eq!(
            rewritten["by_time"]["aggs"]["by_level"]["terms"]["field"],
            "_dynamic.level"
        );
        assert_eq!(rewritten["by_service"]["terms"]["field"], "service");
    }

    #[test]
    fn date_histogram_keys_become_integers() {
        // Tantivy emits float keys; ES clients read them as i64 (#32).
        let aggs = serde_json::json!({
            "hist": {
                "date_histogram": {"field": "_timestamp", "fixed_interval": "1h"},
                "aggs": {"levels": {"terms": {"field": "level", "size": 20}}}
            }
        });
        let mut response = serde_json::json!({
            "hist": {"buckets": [
                {"key": 1_786_669_200_000.0_f64, "key_as_string": "2026-08-14T01:00:00Z",
                 "doc_count": 2_190_507,
                 "levels": {"buckets": [{"key": "info", "doc_count": 5}]}},
                {"key": 1_786_672_800_000.0_f64, "doc_count": 3},
            ]}
        });
        fix_agg_shapes(None, &aggs, &mut response);
        let buckets = response["hist"]["buckets"].as_array().unwrap();
        assert_eq!(buckets[0]["key"].as_i64(), Some(1_786_669_200_000));
        assert_eq!(buckets[1]["key"].as_i64(), Some(1_786_672_800_000));
        // Sub-agg terms keys untouched.
        assert_eq!(buckets[0]["levels"]["buckets"][0]["key"], "info");
        assert_eq!(
            serde_json::to_string(&buckets[0]["key"]).unwrap(),
            "1786669200000"
        );
    }

    #[test]
    fn date_metrics_ranges_and_counts_match_opensearch() {
        let aggs = serde_json::json!({
            "mn": {"min": {"field": "@timestamp"}},
            "st": {"stats": {"field": "@timestamp"}},
            "pc": {"percentiles": {"field": "@timestamp"}},
            "vc": {"value_count": {"field": "@timestamp"}},
            "r": {"range": {"field": "n", "ranges": [{"to": 100}, {"from": 100.5, "to": 2e7}, {"from": 2e7, "key": "big"}]}},
        });
        let mut response = serde_json::json!({
            "mn": {"value": 1.672531201e18},
            "st": {"count": 2, "min": 1.672531201e18, "max": 1.672534798e18, "avg": 1.6725329995e18, "sum": 3.345065999e18},
            "pc": {"values": {"50.0": 1.672533048e18}},
            "vc": {"value": 1000.0},
            "r": {"buckets": [
                {"key": "*-100", "to": 100.0, "doc_count": 0},
                {"key": "101-20000000", "from": 101.0, "to": 2e7, "doc_count": 3},
                {"key": "big", "from": 2e7, "doc_count": 0},
            ]},
        });
        fix_agg_shapes(None, &aggs, &mut response);
        assert_eq!(response["mn"], serde_json::json!({"value": 1672531201000.0, "value_as_string": "2023-01-01T00:00:01.000Z"}));
        assert_eq!(response["st"]["max_as_string"], "2023-01-01T00:59:58.000Z");
        assert_eq!(response["st"]["count"], 2);
        assert_eq!(response["pc"]["values"]["50.0_as_string"], "2023-01-01T00:30:48.000Z");
        assert_eq!(serde_json::to_string(&response["vc"]["value"]).unwrap(), "1000");
        let keys: Vec<&str> = response["r"]["buckets"].as_array().unwrap().iter().map(|b| b["key"].as_str().unwrap()).collect();
        assert_eq!(keys, vec!["*-100.0", "100.5-2.0E7", "big"]);
        assert_eq!(response["r"]["buckets"][1]["from"], 100.5);
        assert_eq!(java_double(0.0005), "5.0E-4");
        assert_eq!(java_double(-3.25), "-3.25");
    }

    #[test]
    fn lucene_regex_translates_to_rust() {
        let all = RegexFlags::parse(None).unwrap();
        let none = RegexFlags::parse(Some("NONE")).unwrap();
        assert_eq!(lucene_regex("ker.*", all).unwrap(), "ker.*");
        assert_eq!(lucene_regex("k@", all).unwrap(), "k(?s:.*)");
        assert_eq!(lucene_regex("k@", none).unwrap(), "k@");
        assert_eq!(lucene_regex("\"a.b\"c", all).unwrap(), "(?:a\\.b)c");
        // `\d` is a literal d in Lucene, not a digit class.
        assert_eq!(lucene_regex("\\d", all).unwrap(), "d");
        assert_eq!(lucene_regex("v<1-3>", all).unwrap(), "v(?:1|2|3)");
        assert_eq!(lucene_regex("[a-k]+x{2,3}", all).unwrap(), "[a-k]+x{2,3}");
        // `~` is a plain character in OpenSearch 3 (Lucene 10).
        assert_eq!(lucene_regex("a~b", all).unwrap(), "a~b");
        assert!(lucene_regex("a&b", all).is_err());
        assert!(lucene_regex("[ab", all).is_err());
        assert!(RegexFlags::parse(Some("BOGUS")).is_err());
    }

    #[test]
    fn plain_histogram_keys_stay_floats() {
        // ES returns doubles for numeric `histogram`; only date_histogram
        // keys are converted.
        let aggs = serde_json::json!({
            "sizes": {"histogram": {"field": "bytes", "interval": 100}}
        });
        let mut response = serde_json::json!({
            "sizes": {"buckets": [{"key": 200.0_f64, "doc_count": 1}]}
        });
        fix_agg_shapes(None, &aggs, &mut response);
        assert!(response["sizes"]["buckets"][0]["key"].is_f64());
    }

    #[test]
    fn date_histogram_under_single_bucket_agg_is_fixed() {
        // A `filter` agg nests sub-agg results directly on its object —
        // the walk must still reach the date_histogram inside it.
        let aggs = serde_json::json!({
            "errors": {
                "filter": {"term": {"level": "error"}},
                "aggs": {"hist": {
                    "date_histogram": {"field": "_timestamp", "fixed_interval": "1h"}
                }}
            }
        });
        let mut response = serde_json::json!({
            "errors": {
                "doc_count": 7,
                "hist": {"buckets": [{"key": 1_786_669_200_000.0_f64, "doc_count": 7}]}
            }
        });
        fix_agg_shapes(None, &aggs, &mut response);
        assert_eq!(
            response["errors"]["hist"]["buckets"][0]["key"].as_i64(),
            Some(1_786_669_200_000)
        );
    }
}
