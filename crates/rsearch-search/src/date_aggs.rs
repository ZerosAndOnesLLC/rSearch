//! Date bucketing OpenSearch has and Tantivy lacks, layered around the
//! Tantivy aggregation run:
//!
//! - `calendar_interval` on `date_histogram`: second/minute/hour/day are
//!   exact as fixed UTC intervals; `week` is a fixed 7d grid shifted to
//!   Mondays; month/quarter/year run as daily buckets merged into
//!   calendar buckets afterwards.
//! - `composite` gets OpenSearch's default `size` (10), and its
//!   `date_histogram` sources the calendar units Tantivy's enum lacks.
//! - `auto_date_histogram`: a pre-pass finds each parent bucket's data
//!   range; the interval is then chosen the way OpenSearch reduces one
//!   (smallest rounding unit whose bucket count fits `buckets` times its
//!   largest multiple, then the smallest multiple that fits, buckets
//!   grouped consecutively from the first), run as a `date_histogram`,
//!   and reported with its `interval`.
//!
//! Time zones are not applied (rSearch buckets in UTC, as it always has).

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Map, Value, json};

use crate::error::{SearchError, SearchResult};

const SECOND: i64 = 1_000;
const MINUTE: i64 = 60 * SECOND;
const HOUR: i64 = 60 * MINUTE;
const DAY: i64 = 24 * HOUR;

/// Prefix of the helper `max` aggregation the pre-pass adds beside each
/// `auto_date_histogram`'s `min`.
const PREPASS_MAX: &str = "__rs_adh_max:";
/// Prefix of the per-choice `date_histogram` siblings used when parent
/// buckets of one `auto_date_histogram` choose different intervals.
const CHOICE_SIBLING: &str = "__rs_adh:";

/// OpenSearch's `auto_date_histogram` roundings: unit, its rough length,
/// and the multiples (inner intervals) it may group by.
const ROUNDINGS: &[(Unit, i64, &[i64])] = &[
    (Unit::Second, SECOND, &[1, 5, 10, 30]),
    (Unit::Minute, MINUTE, &[1, 5, 10, 30]),
    (Unit::Hour, HOUR, &[1, 3, 12]),
    (Unit::Day, DAY, &[1, 7]),
    (Unit::Month, 30 * DAY, &[1, 3]),
    (Unit::Year, 365 * DAY, &[1, 5, 10, 20, 50, 100]),
];

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Unit {
    Second,
    Minute,
    Hour,
    Day,
    Month,
    Year,
}

impl Unit {
    fn suffix(self) -> &'static str {
        match self {
            Unit::Second => "s",
            Unit::Minute => "m",
            Unit::Hour => "h",
            Unit::Day => "d",
            Unit::Month => "M",
            Unit::Year => "y",
        }
    }
}

/// How one `auto_date_histogram` (in one parent bucket) is bucketed.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Choice {
    /// No document in this parent bucket: no buckets, interval `1s`.
    Empty,
    /// A fixed grid: `interval_ms` wide, shifted by `offset_ms`.
    Fixed { interval_ms: i64, offset_ms: i64, label: String },
    /// Calendar months: groups of `months` starting at month index
    /// `first` (year * 12 + month0), run on daily buckets.
    Calendar { months: i64, first: i64, label: String },
}

impl Choice {
    fn label(&self) -> &str {
        match self {
            Choice::Empty => "1s",
            Choice::Fixed { label, .. } | Choice::Calendar { label, .. } => label,
        }
    }
}

// ---- civil calendar (proleptic Gregorian, UTC) ----

/// Days since the epoch of a civil date (Howard Hinnant's algorithm).
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// The civil date of a day count since the epoch.
fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// Month index (year * 12 + month0) of an epoch-millis instant.
fn month_index(millis: i64) -> i64 {
    let (y, m, _) = civil_from_days(millis.div_euclid(DAY));
    y * 12 + (m - 1)
}

/// Epoch millis of the first instant of a month index.
fn month_start(index: i64) -> i64 {
    days_from_civil(index.div_euclid(12), index.rem_euclid(12) + 1, 1) * DAY
}

/// `strict_date_optional_time` rendering of an epoch-millis instant, as
/// OpenSearch prints `key_as_string` / `value_as_string` (years past 9999
/// get a `+` sign, as Java's formatter writes them).
pub(crate) fn format_millis(millis: i64) -> String {
    let days = millis.div_euclid(DAY);
    let rem = millis.rem_euclid(DAY);
    let (y, m, d) = civil_from_days(days);
    let year = if y > 9999 { format!("+{y}") } else { format!("{y:04}") };
    format!(
        "{year}-{m:02}-{d:02}T{:02}:{:02}:{:02}.{:03}Z",
        rem / HOUR,
        rem % HOUR / MINUTE,
        rem % MINUTE / SECOND,
        rem % SECOND
    )
}

// ---- request normalization ----

/// The aggregation type key of one aggregation spec (the key that is not
/// `aggs`/`aggregations`/`meta`).
fn agg_type(spec: &Map<String, Value>) -> Option<(&str, &Value)> {
    spec.iter()
        .find(|(k, _)| !matches!(k.as_str(), "aggs" | "aggregations" | "meta"))
        .map(|(k, v)| (k.as_str(), v))
}

fn sub_aggs(spec: &Map<String, Value>) -> Option<&Value> {
    spec.get("aggs").or_else(|| spec.get("aggregations"))
}

fn bad(reason: String) -> SearchError {
    SearchError::BadRequest(reason)
}

/// A calendar unit a `date_histogram` accepts, as a fixed interval when
/// it is one (UTC), else as calendar months.
enum CalendarUnit {
    Fixed(&'static str),
    Week,
    Months(i64),
}

fn calendar_unit(raw: &str) -> Option<CalendarUnit> {
    Some(match raw {
        "second" | "1s" => CalendarUnit::Fixed("1s"),
        "minute" | "1m" => CalendarUnit::Fixed("1m"),
        "hour" | "1h" => CalendarUnit::Fixed("1h"),
        "day" | "1d" => CalendarUnit::Fixed("1d"),
        "week" | "1w" => CalendarUnit::Week,
        "month" | "1M" => CalendarUnit::Months(1),
        "quarter" | "1q" => CalendarUnit::Months(3),
        "year" | "1y" => CalendarUnit::Months(12),
        _ => return None,
    })
}

fn unparseable_calendar(raw: &str) -> SearchError {
    bad(format!(
        "The supplied interval [{raw}] could not be parsed as a calendar interval."
    ))
}

/// Rewrite what Tantivy cannot parse into what it can, recursively:
/// fixed-length `calendar_interval`s, composite defaults and calendar
/// units. Calendar months/quarters/years and `auto_date_histogram` are
/// left in place for [`main_aggs`] and [`finish`].
pub(crate) fn normalize(aggs: &Value) -> SearchResult<Value> {
    let Some(aggs) = aggs.as_object() else { return Ok(aggs.clone()) };
    let mut out = Map::new();
    for (name, spec) in aggs {
        let Some(spec_obj) = spec.as_object() else {
            out.insert(name.clone(), spec.clone());
            continue;
        };
        let mut spec_out = Map::new();
        for (key, value) in spec_obj {
            let rewritten = match key.as_str() {
                "aggs" | "aggregations" => normalize(value)?,
                "date_histogram" => normalize_date_histogram(value)?,
                "composite" => normalize_composite(value)?,
                _ => value.clone(),
            };
            spec_out.insert(key.clone(), rewritten);
        }
        out.insert(name.clone(), Value::Object(spec_out));
    }
    Ok(Value::Object(out))
}

fn normalize_date_histogram(params: &Value) -> SearchResult<Value> {
    let mut params = params.clone();
    let Some(obj) = params.as_object_mut() else { return Ok(params) };
    let Some(raw) = obj.get("calendar_interval").and_then(Value::as_str).map(str::to_string) else {
        return Ok(params);
    };
    match calendar_unit(&raw).ok_or_else(|| unparseable_calendar(&raw))? {
        CalendarUnit::Fixed(fixed) => {
            obj.remove("calendar_interval");
            obj.insert("fixed_interval".into(), json!(fixed));
        }
        CalendarUnit::Week => {
            if obj.contains_key("offset") {
                return Err(bad("[offset] is not supported with calendar_interval [week]".into()));
            }
            // 1970-01-01 was a Thursday: Monday-aligned weeks are the 7d
            // grid shifted by four days.
            obj.remove("calendar_interval");
            obj.insert("fixed_interval".into(), json!("7d"));
            obj.insert("offset".into(), json!("4d"));
        }
        // Left for main_aggs/finish.
        CalendarUnit::Months(_) => {}
    }
    Ok(params)
}

fn normalize_composite(params: &Value) -> SearchResult<Value> {
    let mut params = params.clone();
    let Some(obj) = params.as_object_mut() else { return Ok(params) };
    obj.entry("size").or_insert(json!(10));
    if let Some(Value::Array(sources)) = obj.get_mut("sources") {
        for source in sources.iter_mut() {
            let Some(source) = source.as_object_mut() else { continue };
            for (_, def) in source.iter_mut() {
                let Some(dh) = def.get_mut("date_histogram").and_then(Value::as_object_mut) else {
                    continue;
                };
                let Some(raw) = dh.get("calendar_interval").and_then(Value::as_str).map(str::to_string)
                else {
                    continue;
                };
                match calendar_unit(&raw).ok_or_else(|| unparseable_calendar(&raw))? {
                    CalendarUnit::Fixed(fixed) => {
                        dh.remove("calendar_interval");
                        dh.insert("fixed_interval".into(), json!(fixed));
                    }
                    CalendarUnit::Week => {
                        dh.insert("calendar_interval".into(), json!("week"));
                    }
                    CalendarUnit::Months(1) => {
                        dh.insert("calendar_interval".into(), json!("month"));
                    }
                    CalendarUnit::Months(12) => {
                        dh.insert("calendar_interval".into(), json!("year"));
                    }
                    CalendarUnit::Months(_) => {
                        return Err(bad(format!(
                            "calendar_interval [{raw}] is not supported in a composite date_histogram source"
                        )));
                    }
                }
            }
        }
    }
    Ok(params)
}

/// Whether an `auto_date_histogram` appears anywhere in `aggs`.
pub(crate) fn has_auto(aggs: &Value) -> bool {
    aggs.as_object().is_some_and(|aggs| {
        aggs.values().filter_map(Value::as_object).any(|spec| {
            spec.contains_key("auto_date_histogram") || sub_aggs(spec).is_some_and(has_auto)
        })
    })
}

// ---- auto_date_histogram: pre-pass and interval choice ----

/// The pre-pass request: each `auto_date_histogram` becomes a `min` of its
/// field plus a sibling `max`, inside the same parent buckets; branches
/// without one are dropped.
pub(crate) fn prepass(aggs: &Value) -> Value {
    let mut out = Map::new();
    let Some(aggs) = aggs.as_object() else { return Value::Object(out) };
    for (name, spec) in aggs {
        let Some(spec) = spec.as_object() else { continue };
        if let Some(params) = spec.get("auto_date_histogram") {
            let field = params.get("field").cloned().unwrap_or(Value::Null);
            out.insert(name.clone(), json!({"min": {"field": field}}));
            out.insert(format!("{PREPASS_MAX}{name}"), json!({"max": {"field": field}}));
            continue;
        }
        let Some(subs) = sub_aggs(spec).filter(|s| has_auto(s)) else { continue };
        let mut kept = Map::new();
        if let Some((ty, params)) = agg_type(spec) {
            kept.insert(ty.to_string(), params.clone());
        }
        kept.insert("aggs".into(), prepass(subs));
        out.insert(name.clone(), Value::Object(kept));
    }
    Value::Object(out)
}

/// OpenSearch's interval choice for data spanning `[min, max]` with a
/// `buckets` target.
fn choose(min: i64, max: i64, target: i64) -> Choice {
    let target = target.max(1);
    for (unit, rough, inners) in ROUNDINGS {
        let largest = *inners.last().expect("non-empty inner intervals");
        let (count, first) = match unit {
            Unit::Month | Unit::Year => {
                let per = if *unit == Unit::Year { 12 } else { 1 };
                let first = month_index(min).div_euclid(per);
                (month_index(max).div_euclid(per) - first + 1, first * per)
            }
            _ => {
                let first = min.div_euclid(*rough);
                (max.div_euclid(*rough) - first + 1, first * rough)
            }
        };
        let last_unit = *unit == Unit::Year;
        if count > target * largest && !last_unit {
            continue;
        }
        let inner = inners
            .iter()
            .copied()
            .find(|i| count <= target * i)
            .unwrap_or(largest);
        let label = format!("{inner}{}", unit.suffix());
        return match unit {
            Unit::Month | Unit::Year => {
                let per = if *unit == Unit::Year { 12 } else { 1 };
                Choice::Calendar { months: inner * per, first, label }
            }
            _ => {
                let interval_ms = inner * rough;
                Choice::Fixed { interval_ms, offset_ms: first.rem_euclid(interval_ms), label }
            }
        };
    }
    unreachable!("the year rounding always matches")
}

/// Interval choices for every `auto_date_histogram`, per parent bucket.
#[derive(Default, Debug)]
pub(crate) struct Choices {
    /// Bucket path (agg names and parent bucket keys) -> choice.
    per_bucket: BTreeMap<String, Choice>,
    /// Node path (agg names only) -> the distinct choices its parents made.
    per_node: BTreeMap<String, BTreeSet<Choice>>,
}

/// A parent bucket's key as a path segment.
fn bucket_key(bucket: &Value) -> String {
    match bucket.get("key") {
        Some(Value::String(s)) => s.clone(),
        Some(other) => other.to_string(),
        None => String::new(),
    }
}

/// The buckets of a bucket aggregation result, with their path keys
/// (keyed results use their map keys).
fn buckets_of(result: &Value) -> Option<Vec<(String, &Value)>> {
    match result.get("buckets") {
        Some(Value::Array(items)) => Some(items.iter().map(|b| (bucket_key(b), b)).collect()),
        Some(Value::Object(map)) => Some(map.iter().map(|(k, b)| (k.clone(), b)).collect()),
        _ => None,
    }
}

fn buckets_of_mut(result: &mut Value) -> Option<Vec<(String, &mut Value)>> {
    match result.get_mut("buckets") {
        Some(Value::Array(items)) => Some(
            items
                .iter_mut()
                .map(|b| {
                    let key = bucket_key(b);
                    (key, b)
                })
                .collect(),
        ),
        Some(Value::Object(map)) => Some(map.iter_mut().map(|(k, b)| (k.clone(), b)).collect()),
        _ => None,
    }
}

/// Read the pre-pass result into [`Choices`].
pub(crate) fn choices(aggs: &Value, prepass_result: Option<&Value>) -> Choices {
    let mut out = Choices::default();
    if let Some(result) = prepass_result {
        collect_choices(aggs, result, "", "", &mut out);
    }
    out
}

fn collect_choices(aggs: &Value, result: &Value, node: &str, bucket: &str, out: &mut Choices) {
    let Some(aggs) = aggs.as_object() else { return };
    for (name, spec) in aggs {
        let Some(spec) = spec.as_object() else { continue };
        let node_path = format!("{node}/{name}");
        let bucket_path = format!("{bucket}/{name}");
        if let Some(params) = spec.get("auto_date_histogram") {
            let target = params.get("buckets").and_then(Value::as_i64).unwrap_or(10);
            let min = result.pointer(&format!("/{}/value", escape(name))).and_then(Value::as_f64);
            let max = result
                .pointer(&format!("/{}/value", escape(&format!("{PREPASS_MAX}{name}"))))
                .and_then(Value::as_f64);
            let choice = match (min, max) {
                (Some(min), Some(max)) => choose(min as i64, max as i64, target),
                _ => Choice::Empty,
            };
            out.per_node.entry(node_path).or_default().insert(choice.clone());
            out.per_bucket.insert(bucket_path, choice);
            continue;
        }
        let (Some(subs), Some(res)) = (sub_aggs(spec).filter(|s| has_auto(s)), result.get(name)) else {
            continue;
        };
        match buckets_of(res) {
            Some(buckets) => {
                for (key, b) in buckets {
                    collect_choices(subs, b, &node_path, &format!("{bucket_path}/{key}"), out);
                }
            }
            None => collect_choices(subs, res, &node_path, &bucket_path, out),
        }
    }
}

/// JSON-pointer escaping of one key.
fn escape(key: &str) -> String {
    key.replace('~', "~0").replace('/', "~1")
}

/// The `date_histogram` parameters one choice runs as.
fn choice_histogram(field: &Value, choice: &Choice) -> Value {
    match choice {
        Choice::Empty => json!({"field": field, "fixed_interval": "1s", "min_doc_count": 0}),
        Choice::Fixed { interval_ms, offset_ms, .. } => json!({
            "field": field,
            "fixed_interval": format!("{interval_ms}ms"),
            "offset": format!("{offset_ms}ms"),
            "min_doc_count": 0,
        }),
        Choice::Calendar { .. } => json!({"field": field, "fixed_interval": "1d", "min_doc_count": 0}),
    }
}

/// The aggregations Tantivy runs: calendar months as daily histograms,
/// each `auto_date_histogram` as the `date_histogram` its parents chose
/// (one sibling per distinct choice when they differ).
pub(crate) fn main_aggs(aggs: &Value, choices: &Choices) -> SearchResult<Value> {
    main_aggs_at(aggs, choices, "")
}

fn main_aggs_at(aggs: &Value, choices: &Choices, node: &str) -> SearchResult<Value> {
    let Some(aggs) = aggs.as_object() else { return Ok(aggs.clone()) };
    let mut out = Map::new();
    for (name, spec) in aggs {
        let Some(spec_obj) = spec.as_object() else {
            out.insert(name.clone(), spec.clone());
            continue;
        };
        let node_path = format!("{node}/{name}");
        let subs = match sub_aggs(spec_obj) {
            Some(subs) => Some(main_aggs_at(subs, choices, &node_path)?),
            None => None,
        };
        let with_subs = |agg: Value| {
            let mut spec = Map::new();
            if let Some((ty, _)) = agg.as_object().and_then(|o| o.iter().next()) {
                spec.insert(ty.clone(), agg[ty].clone());
            }
            if let Some(subs) = &subs {
                spec.insert("aggs".into(), subs.clone());
            }
            Value::Object(spec)
        };
        if let Some(params) = spec_obj.get("auto_date_histogram") {
            let field = params.get("field").cloned().unwrap_or(Value::Null);
            let picked: Vec<Choice> = choices
                .per_node
                .get(&node_path)
                .map(|set| set.iter().filter(|c| **c != Choice::Empty).cloned().collect())
                .unwrap_or_default();
            if subs.is_some() && picked.iter().any(|c| matches!(c, Choice::Calendar { .. })) {
                return Err(bad(format!(
                    "[auto_date_histogram] [{name}] spans months or years; sub-aggregations are \
                     not supported at that interval"
                )));
            }
            match picked.as_slice() {
                [] => {
                    out.insert(name.clone(), with_subs(json!({"date_histogram": choice_histogram(&field, &Choice::Empty)})));
                }
                [only] => {
                    out.insert(name.clone(), with_subs(json!({"date_histogram": choice_histogram(&field, only)})));
                }
                many => {
                    for (i, choice) in many.iter().enumerate() {
                        out.insert(
                            format!("{CHOICE_SIBLING}{name}:{i}"),
                            with_subs(json!({"date_histogram": choice_histogram(&field, choice)})),
                        );
                    }
                }
            }
            continue;
        }
        let mut spec_out = Map::new();
        for (key, value) in spec_obj {
            match key.as_str() {
                "aggs" | "aggregations" => {
                    spec_out.insert("aggs".into(), subs.clone().unwrap_or_else(|| json!({})));
                }
                "date_histogram" => {
                    let months = value
                        .get("calendar_interval")
                        .and_then(Value::as_str)
                        .and_then(calendar_unit);
                    if let Some(CalendarUnit::Months(_)) = months {
                        if subs.is_some() {
                            return Err(bad(format!(
                                "[date_histogram] [{name}] calendar_interval [{}] does not support \
                                 sub-aggregations",
                                value["calendar_interval"].as_str().unwrap_or_default()
                            )));
                        }
                        let mut daily = value.clone();
                        let obj = daily.as_object_mut().expect("date_histogram params");
                        obj.remove("calendar_interval");
                        obj.remove("min_doc_count");
                        obj.insert("fixed_interval".into(), json!("1d"));
                        spec_out.insert(key.clone(), daily);
                    } else {
                        spec_out.insert(key.clone(), value.clone());
                    }
                }
                _ => {
                    spec_out.insert(key.clone(), value.clone());
                }
            }
        }
        out.insert(name.clone(), Value::Object(spec_out));
    }
    Ok(Value::Object(out))
}

// ---- response finishing ----

/// Shape the Tantivy result the way OpenSearch answers the original
/// request: calendar-month buckets merged from days, each
/// `auto_date_histogram` under its own name with its `interval`.
pub(crate) fn finish(aggs: &Value, choices: &Choices, result: &mut Value) {
    finish_at(aggs, choices, result, "", "");
}

fn finish_at(aggs: &Value, choices: &Choices, result: &mut Value, node: &str, bucket: &str) {
    let Some(aggs) = aggs.as_object() else { return };
    for (name, spec) in aggs {
        let Some(spec) = spec.as_object() else { continue };
        let node_path = format!("{node}/{name}");
        let bucket_path = format!("{bucket}/{name}");
        if spec.contains_key("auto_date_histogram") {
            let choice = choices.per_bucket.get(&bucket_path).cloned().unwrap_or(Choice::Empty);
            // Siblings exist when parents chose differently: sibling i is
            // the i-th distinct non-empty choice, as main_aggs laid out.
            let sibling = choices.per_node.get(&node_path).and_then(|set| {
                let distinct: Vec<&Choice> = set.iter().filter(|c| **c != Choice::Empty).collect();
                (distinct.len() > 1)
                    .then(|| distinct.iter().position(|c| **c == choice))
                    .flatten()
            });
            finish_auto(name, &choice, sibling, result);
            if let (Some(subs), Some(res)) = (sub_aggs(spec), result.get_mut(name)) {
                for (key, b) in buckets_of_mut(res).unwrap_or_default() {
                    finish_at(subs, choices, b, &node_path, &format!("{bucket_path}/{key}"));
                }
            }
            continue;
        }
        if let Some(months) = spec
            .get("date_histogram")
            .and_then(|p| p.get("calendar_interval"))
            .and_then(Value::as_str)
            .and_then(calendar_unit)
            .and_then(|u| match u {
                CalendarUnit::Months(m) => Some(m),
                _ => None,
            })
        {
            let min_doc_count = spec["date_histogram"]
                .get("min_doc_count")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            if let Some(res) = result.get_mut(name) {
                merge_months(res, months, None, min_doc_count);
            }
            continue;
        }
        let (Some(subs), Some(res)) = (sub_aggs(spec), result.get_mut(name)) else { continue };
        match buckets_of_mut(res) {
            Some(buckets) => {
                for (key, b) in buckets {
                    finish_at(subs, choices, b, &node_path, &format!("{bucket_path}/{key}"));
                }
            }
            None => finish_at(subs, choices, res, &node_path, &bucket_path),
        }
    }
}

/// Put this parent's chosen histogram under the agg's own name (taking
/// sibling `sibling` when parents chose differently), merge calendar
/// choices, and add `interval`.
fn finish_auto(name: &str, choice: &Choice, sibling: Option<usize>, result: &mut Value) {
    let Some(obj) = result.as_object_mut() else { return };
    let prefix = format!("{CHOICE_SIBLING}{name}:");
    let siblings: Vec<String> = obj.keys().filter(|k| k.starts_with(&prefix)).cloned().collect();
    if !siblings.is_empty() {
        let wanted = sibling.map(|i| format!("{prefix}{i}"));
        let mut picked = None;
        for key in siblings {
            let value = obj.remove(&key);
            if Some(&key) == wanted.as_ref() {
                picked = value;
            }
        }
        obj.insert(name.to_string(), picked.unwrap_or_else(|| json!({"buckets": []})));
    }
    let Some(res) = obj.get_mut(name) else { return };
    match choice {
        Choice::Empty => {
            res["buckets"] = json!([]);
        }
        Choice::Calendar { months, first, .. } => merge_months(res, *months, Some(*first), 0),
        Choice::Fixed { .. } => {}
    }
    if let Some(res) = res.as_object_mut() {
        res.insert("interval".into(), json!(choice.label()));
    }
}

/// Merge daily buckets into calendar groups of `months`, aligned to the
/// calendar (`anchor` None: Jan/Apr/Jul/Oct quarters, January years) or
/// counted from month index `anchor`. Gaps are filled with empty
/// buckets; groups under `min_doc_count` are dropped.
fn merge_months(result: &mut Value, months: i64, anchor: Option<i64>, min_doc_count: u64) {
    let Some(days) = result.get("buckets").and_then(Value::as_array) else { return };
    let mut groups: BTreeMap<i64, u64> = BTreeMap::new();
    for day in days {
        let (Some(key), Some(count)) = (
            day.get("key").and_then(Value::as_f64),
            day.get("doc_count").and_then(Value::as_u64),
        ) else {
            continue;
        };
        let index = month_index(key as i64);
        let group = (index - anchor.unwrap_or(0)).div_euclid(months);
        *groups.entry(group).or_default() += count;
    }
    let (Some(&lo), Some(&hi)) = (groups.keys().next(), groups.keys().next_back()) else {
        result["buckets"] = json!([]);
        return;
    };
    let mut buckets = Vec::new();
    for group in lo..=hi {
        let count = groups.get(&group).copied().unwrap_or(0);
        if count < min_doc_count {
            continue;
        }
        let start = month_start(group * months + anchor.unwrap_or(0));
        buckets.push(json!({"key_as_string": format_millis(start), "key": start, "doc_count": count}));
    }
    result["buckets"] = Value::Array(buckets);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ms(s: &str) -> i64 {
        rsearch_index::parse_date_string(s).unwrap()
    }

    #[test]
    fn civil_round_trip() {
        for days in [-800_000, -1, 0, 1, 19_358, 2_932_896] {
            let (y, m, d) = civil_from_days(days);
            assert_eq!(days_from_civil(y, m, d), days);
        }
        assert_eq!(format_millis(1_672_531_200_000), "2023-01-01T00:00:00.000Z");
        // OpenSearch's sum_as_string of the big5 sample's timestamps.
        assert_eq!(format_millis(1_672_532_998_445_000), "+54970-06-17T19:34:05.000Z");
        assert_eq!(month_start(month_index(ms("2024-02-29T13:00:00Z"))), ms("2024-02-01T00:00:00Z"));
    }

    #[test]
    fn auto_interval_matches_opensearch_choices() {
        // The big5 1k sample spans one hour: OpenSearch picks 10m for 10
        // buckets, 5m for 20, 30m for 3.
        let (lo, hi) = (ms("2023-01-01T00:00:01Z"), ms("2023-01-01T00:59:58Z"));
        assert_eq!(choose(lo, hi, 10).label(), "10m");
        assert_eq!(choose(lo, hi, 20).label(), "5m");
        assert_eq!(choose(lo, hi, 3).label(), "30m");
        assert_eq!(choose(lo, lo, 10).label(), "1s");
        let days = choose(ms("2023-01-01T00:00:00Z"), ms("2023-01-30T00:00:00Z"), 10);
        assert_eq!(days.label(), "7d");
        let months = choose(ms("2020-01-15T00:00:00Z"), ms("2023-01-01T00:00:00Z"), 10);
        assert_eq!(months.label(), "1y");
        let quarter = choose(ms("2022-01-15T00:00:00Z"), ms("2023-06-01T00:00:00Z"), 10);
        assert_eq!(quarter.label(), "3M");
    }

    #[test]
    fn calendar_intervals_normalize() {
        let n = normalize(&json!({
            "h": {"date_histogram": {"field": "t", "calendar_interval": "hour"}},
            "w": {"date_histogram": {"field": "t", "calendar_interval": "1w"}},
            "m": {"date_histogram": {"field": "t", "calendar_interval": "month"}},
            "c": {"composite": {"sources": [
                {"d": {"date_histogram": {"field": "t", "calendar_interval": "day"}}},
                {"y": {"date_histogram": {"field": "t", "calendar_interval": "1y"}}}
            ]}}
        }))
        .unwrap();
        assert_eq!(n["h"]["date_histogram"], json!({"field": "t", "fixed_interval": "1h"}));
        assert_eq!(n["w"]["date_histogram"], json!({"field": "t", "fixed_interval": "7d", "offset": "4d"}));
        assert_eq!(n["m"]["date_histogram"]["calendar_interval"], "month");
        assert_eq!(n["c"]["composite"]["size"], 10);
        assert_eq!(n["c"]["composite"]["sources"][0]["d"]["date_histogram"]["fixed_interval"], "1d");
        assert_eq!(n["c"]["composite"]["sources"][1]["y"]["date_histogram"]["calendar_interval"], "year");
        assert!(normalize(&json!({"x": {"date_histogram": {"field": "t", "calendar_interval": "2h"}}})).is_err());
    }

    #[test]
    fn months_merge_from_days() {
        let mut res = json!({"buckets": [
            {"key": ms("2023-01-30T00:00:00Z") as f64, "doc_count": 2},
            {"key": ms("2023-03-02T00:00:00Z") as f64, "doc_count": 3},
        ]});
        merge_months(&mut res, 1, None, 0);
        let keys: Vec<&str> = res["buckets"].as_array().unwrap().iter()
            .map(|b| b["key_as_string"].as_str().unwrap()).collect();
        assert_eq!(keys, vec!["2023-01-01T00:00:00.000Z", "2023-02-01T00:00:00.000Z", "2023-03-01T00:00:00.000Z"]);
        assert_eq!(res["buckets"][1]["doc_count"], 0);
        let mut quarters = json!({"buckets": [{"key": ms("2023-05-10T00:00:00Z") as f64, "doc_count": 1}]});
        merge_months(&mut quarters, 3, None, 0);
        assert_eq!(quarters["buckets"][0]["key_as_string"], "2023-04-01T00:00:00.000Z");
    }

    #[test]
    fn prepass_keeps_parents_only() {
        let aggs = json!({
            "r": {"range": {"field": "n", "ranges": [{"to": 5}]}, "aggs": {
                "d": {"auto_date_histogram": {"field": "@timestamp", "buckets": 5}}
            }},
            "other": {"terms": {"field": "k"}}
        });
        assert_eq!(
            prepass(&aggs),
            json!({"r": {"range": {"field": "n", "ranges": [{"to": 5}]}, "aggs": {
                "d": {"min": {"field": "@timestamp"}},
                "__rs_adh_max:d": {"max": {"field": "@timestamp"}}
            }}})
        );
    }
}
