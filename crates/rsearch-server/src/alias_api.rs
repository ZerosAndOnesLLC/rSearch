//! OpenSearch alias APIs: `_alias`/`_aliases` reads, writes and
//! `POST /_aliases` actions, and `_cat/aliases`. Every write is one
//! atomic metastore command.

use std::collections::{BTreeMap, HashMap};

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde_json::{Map, Value, json};

use rsearch_metastore::{AliasAction, AliasProps, MetastoreError, glob_matches};

use crate::aliases::AliasMap;
use crate::search_api::{es_error, es_error_with, index_not_found};
use crate::state::AppState;

/// A request-level failure, rendered OpenSearch-style.
pub(crate) fn alias_error(e: MetastoreError) -> Response {
    match e {
        MetastoreError::IndexNotFound(index) | MetastoreError::StreamNotFound(index) => {
            index_not_found(&index)
        }
        MetastoreError::AliasesMissing(alias) => es_error_with(
            StatusCode::NOT_FOUND,
            "aliases_not_found_exception",
            &format!("aliases [{alias}] missing"),
            json!({"resource.id": alias, "resource.type": "aliases"}),
        ),
        MetastoreError::InvalidAliasName(reason) => {
            es_error(StatusCode::BAD_REQUEST, "invalid_alias_name_exception", &reason)
        }
        e @ MetastoreError::MultipleWriteIndices { .. } => es_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "illegal_state_exception",
            &e.to_string(),
        ),
        MetastoreError::Invalid(reason) => {
            es_error(StatusCode::BAD_REQUEST, "illegal_argument_exception", &reason)
        }
        e => es_error(StatusCode::INTERNAL_SERVER_ERROR, "internal_error", &e.to_string()),
    }
}

fn parse_error(reason: &str) -> Response {
    es_error(StatusCode::BAD_REQUEST, "x_content_parse_exception", reason)
}

/// An error response carried through `?`: boxed, since a `Response` is
/// large next to the values these helpers return.
pub(crate) type Reject = Box<Response>;

fn reject(response: Response) -> Reject {
    Box::new(response)
}

fn parse_reject(reason: &str) -> Reject {
    reject(parse_error(reason))
}

fn es_reject(status: StatusCode, error_type: &str, reason: &str) -> Reject {
    reject(es_error(status, error_type, reason))
}

/// A bad entry in `POST /_aliases` `actions`: OpenSearch reports it as a
/// failure to parse `actions`, caused by the entry's own error.
fn action_error(error_type: &str, reason: &str) -> Response {
    let outer = "[aliases] failed to parse field [actions]";
    (
        StatusCode::BAD_REQUEST,
        Json(json!({
            "error": {
                "type": "x_content_parse_exception",
                "reason": outer,
                "root_cause": [{"type": "x_content_parse_exception", "reason": outer}],
                "caused_by": {"type": error_type, "reason": reason},
            },
            "status": 400,
        })),
    )
        .into_response()
}

fn split_list(s: &str) -> Vec<String> {
    s.split(',')
        .map(str::trim)
        .filter(|p| !p.is_empty())
        .map(str::to_string)
        .collect()
}

/// A string or array-of-strings field.
fn string_list(v: &Value, field: &str) -> Result<Vec<String>, Reject> {
    match v {
        Value::String(s) => Ok(split_list(s)),
        Value::Array(items) => items
            .iter()
            .map(|i| {
                i.as_str()
                    .map(str::to_string)
                    .ok_or_else(|| parse_reject(&format!("[{field}] must be a string or an array of strings")))
            })
            .collect(),
        _ => Err(parse_reject(&format!("[{field}] must be a string or an array of strings"))),
    }
}

fn opt_string(v: &Value, field: &str) -> Result<String, Reject> {
    match v {
        Value::String(s) => Ok(s.clone()),
        Value::Number(n) => Ok(n.to_string()),
        _ => Err(parse_reject(&format!("[{field}] must be a string"))),
    }
}

fn opt_bool(v: &Value, field: &str) -> Result<bool, Reject> {
    match v {
        Value::Bool(b) => Ok(*b),
        Value::String(s) if s == "true" || s == "false" => Ok(s == "true"),
        _ => Err(parse_reject(&format!("[{field}] must be a boolean"))),
    }
}

/// The parts of one alias definition (an `add` action body, or the body
/// of `PUT /{index}/_alias/{name}`).
#[derive(Default)]
struct Definition {
    indices: Vec<String>,
    aliases: Vec<String>,
    props: AliasProps,
    must_exist: Option<bool>,
}

/// Parse an alias definition object. `allow` names the fields beyond
/// the index/alias ones that this context accepts.
fn parse_definition(body: &Value, context: &str, allow: &[&str]) -> Result<Definition, Reject> {
    let Some(map) = body.as_object() else {
        return Err(parse_reject(&format!("[{context}] must be an object")));
    };
    let mut def = Definition::default();
    let mut routing: Option<String> = None;
    for (key, value) in map {
        if !matches!(key.as_str(), "index" | "indices" | "alias" | "aliases") && !allow.contains(&key.as_str()) {
            return Err(parse_reject(&format!("[{context}] unknown field [{key}]")));
        }
        match key.as_str() {
            "index" | "indices" => def.indices.extend(string_list(value, key)?),
            "alias" | "aliases" => def.aliases.extend(string_list(value, key)?),
            "filter" => {
                // OpenSearch parses the filter as a query here; the shape
                // check catches the usual mistakes, the query itself is
                // compiled per split at search time.
                let ok = value
                    .as_object()
                    .is_some_and(|o| o.len() == 1 && o.values().all(Value::is_object));
                if !ok {
                    let alias = def.aliases.first().cloned().unwrap_or_default();
                    return Err(es_reject(
                        StatusCode::BAD_REQUEST,
                        "illegal_argument_exception",
                        &format!("failed to parse filter for alias [{alias}]"),
                    ));
                }
                def.props.filter = Some(value.clone());
            }
            "routing" => routing = Some(opt_string(value, key)?),
            "index_routing" => def.props.index_routing = Some(opt_string(value, key)?),
            "search_routing" => def.props.search_routing = Some(opt_string(value, key)?),
            "is_write_index" => def.props.is_write_index = Some(opt_bool(value, key)?),
            "is_hidden" => def.props.is_hidden = Some(opt_bool(value, key)?),
            "must_exist" => def.must_exist = Some(opt_bool(value, key)?),
            _ => {}
        }
    }
    if let Some(routing) = routing {
        def.props.index_routing.get_or_insert_with(|| routing.clone());
        def.props.search_routing.get_or_insert(routing);
    }
    Ok(def)
}

const ADD_FIELDS: &[&str] = &[
    "filter",
    "routing",
    "index_routing",
    "search_routing",
    "is_write_index",
    "is_hidden",
];

/// The `aliases` section of `PUT /{index}` (`{name: {definition}}`) as
/// add actions on the new index.
pub(crate) fn create_index_alias_actions(index: &str, aliases: &Value) -> Result<Vec<AliasAction>, Reject> {
    let Some(map) = aliases.as_object() else {
        return Err(parse_reject("[aliases] must be an object"));
    };
    let mut actions = Vec::with_capacity(map.len());
    for (name, body) in map {
        let body = if body.is_null() { json!({}) } else { body.clone() };
        let def = parse_definition(&body, name, ADD_FIELDS)?;
        if !def.indices.is_empty() || !def.aliases.is_empty() {
            return Err(parse_reject(&format!("[{name}] unknown field [index]")));
        }
        actions.push(AliasAction::Add {
            indices: vec![index.to_string()],
            aliases: vec![name.clone()],
            props: def.props,
        });
    }
    Ok(actions)
}

/// Replace alias names in an index list with their indices (OpenSearch
/// resolves an alias given where an index is expected).
fn resolve_index_aliases(indices: Vec<String>, aliases: &AliasMap) -> Vec<String> {
    let mut out = Vec::with_capacity(indices.len());
    for index in indices {
        match aliases.get(&index) {
            Some(records) if !index.contains('*') => {
                out.extend(records.iter().map(|r| r.index.clone()));
            }
            _ => out.push(index),
        }
    }
    out
}

/// Run alias actions; on success forget any index a `remove_index`
/// deleted and acknowledge.
async fn run_actions(state: &AppState, actions: Vec<AliasAction>) -> Response {
    let aliases = match state.cached_aliases().await {
        Ok(a) => a,
        Err(e) => return alias_error(e),
    };
    let actions = actions
        .into_iter()
        .map(|action| match action {
            AliasAction::Add {
                indices,
                aliases: names,
                props,
            } => AliasAction::Add {
                indices: resolve_index_aliases(indices, &aliases),
                aliases: names,
                props,
            },
            AliasAction::Remove {
                indices,
                aliases: names,
                must_exist,
            } => AliasAction::Remove {
                indices: resolve_index_aliases(indices, &aliases),
                aliases: names,
                must_exist,
            },
            other => other,
        })
        .collect();
    match state.metastore.alias_actions(actions).await {
        Ok(retired) => {
            for index in &retired {
                crate::search_api::forget_deleted_index(state, index).await;
            }
            if !retired.is_empty() {
                *state.stream_names.lock().unwrap() = None;
            }
            Json(json!({"acknowledged": true})).into_response()
        }
        Err(e) => alias_error(e),
    }
}

fn body_json(body: &str) -> Result<Value, Reject> {
    if body.trim().is_empty() {
        return Ok(json!({}));
    }
    serde_json::from_str(body)
        .map_err(|e| es_reject(StatusCode::BAD_REQUEST, "parse_exception", &format!("invalid body: {e}")))
}

/// Build the `add` action for the single-alias write endpoints.
async fn put_alias_inner(state: AppState, index: Option<&str>, name: Option<&str>, body: &str) -> Response {
    let body = match body_json(body) {
        Ok(b) => b,
        Err(r) => return *r,
    };
    let mut def = match parse_definition(&body, "alias", ADD_FIELDS) {
        Ok(d) => d,
        Err(r) => return *r,
    };
    if let Some(index) = index {
        def.indices = split_list(index);
    }
    if let Some(name) = name {
        // One name: a comma here is an invalid alias name, as in OpenSearch.
        def.aliases = vec![name.to_string()];
    }
    if def.indices.is_empty() {
        return es_error(
            StatusCode::BAD_REQUEST,
            "action_request_validation_exception",
            "Validation Failed: 1: [index] is missing;",
        );
    }
    if def.aliases.is_empty() {
        return es_error(
            StatusCode::BAD_REQUEST,
            "action_request_validation_exception",
            "Validation Failed: 1: [name] is missing;",
        );
    }
    run_actions(
        &state,
        vec![AliasAction::Add {
            indices: def.indices,
            aliases: def.aliases,
            props: def.props,
        }],
    )
    .await
}

/// PUT/POST /{index}/_alias(es)/{name}
pub async fn put_index_alias(
    State(state): State<AppState>,
    Path((index, name)): Path<(String, String)>,
    body: String,
) -> Response {
    put_alias_inner(state, Some(&index), Some(&name), &body).await
}

/// PUT/POST /{index}/_alias(es) — the alias name in the body.
pub async fn put_index_alias_body(
    State(state): State<AppState>,
    Path(index): Path<String>,
    body: String,
) -> Response {
    put_alias_inner(state, Some(&index), None, &body).await
}

/// PUT/POST /_alias(es)/{name} — the index in the body.
pub async fn put_alias_named(State(state): State<AppState>, Path(name): Path<String>, body: String) -> Response {
    put_alias_inner(state, None, Some(&name), &body).await
}

/// PUT /_alias — index and alias in the body.
pub async fn put_alias_body(State(state): State<AppState>, body: String) -> Response {
    put_alias_inner(state, None, None, &body).await
}

/// DELETE /{index}/_alias(es)/{name}. `name` may be a list, globs or
/// `_all`.
pub async fn delete_index_alias(
    State(state): State<AppState>,
    Path((index, name)): Path<(String, String)>,
) -> Response {
    let aliases = split_list(&name)
        .into_iter()
        .map(|a| if a == "_all" { "*".to_string() } else { a })
        .collect();
    run_actions(
        &state,
        vec![AliasAction::Remove {
            indices: split_list(&index),
            aliases,
            must_exist: None,
        }],
    )
    .await
}

/// POST /_aliases — atomic list of `add`/`remove`/`remove_index` actions.
pub async fn post_aliases(State(state): State<AppState>, body: String) -> Response {
    let body = match body_json(&body) {
        Ok(b) => b,
        Err(r) => return *r,
    };
    let Some(map) = body.as_object() else {
        return parse_error("[aliases] must be an object");
    };
    if let Some(key) = map.keys().find(|k| *k != "actions") {
        return parse_error(&format!("[aliases] unknown field [{key}]"));
    }
    let list = match map.get("actions") {
        None => Vec::new(),
        Some(Value::Array(list)) => list.clone(),
        Some(_) => return parse_error("[aliases] failed to parse field [actions]"),
    };
    if list.is_empty() {
        return es_error(StatusCode::BAD_REQUEST, "illegal_argument_exception", "No action specified");
    }
    let mut actions = Vec::with_capacity(list.len());
    for item in &list {
        let Some((kind, body)) = item.as_object().filter(|o| o.len() == 1).and_then(|o| o.iter().next()) else {
            return parse_error("[alias_action] expected exactly one action");
        };
        let action = match kind.as_str() {
            "add" => {
                let def = match parse_definition(body, "add", ADD_FIELDS) {
                    Ok(d) => d,
                    Err(r) => return *r,
                };
                if let Some(r) = require_targets(&def, true) {
                    return r;
                }
                AliasAction::Add {
                    indices: def.indices,
                    aliases: def.aliases,
                    props: def.props,
                }
            }
            "remove" => {
                let def = match parse_definition(body, "remove", &["must_exist"]) {
                    Ok(d) => d,
                    Err(r) => return *r,
                };
                if let Some(r) = require_targets(&def, true) {
                    return r;
                }
                AliasAction::Remove {
                    indices: def.indices,
                    aliases: def.aliases,
                    must_exist: def.must_exist,
                }
            }
            "remove_index" => {
                let def = match parse_definition(body, "remove_index", &[]) {
                    Ok(d) => d,
                    Err(r) => return *r,
                };
                if let Some(r) = require_targets(&def, false) {
                    return r;
                }
                AliasAction::RemoveIndex { indices: def.indices }
            }
            other => {
                return action_error(
                    "x_content_parse_exception",
                    &format!("[alias_action] unknown field [{other}]"),
                );
            }
        };
        actions.push(action);
    }
    run_actions(&state, actions).await
}

/// OpenSearch's "one of" checks for an action's targets.
fn require_targets(def: &Definition, needs_alias: bool) -> Option<Response> {
    let missing = |reason: &str| action_error("illegal_argument_exception", reason);
    if needs_alias && def.aliases.is_empty() {
        return Some(missing("One of [alias] or [aliases] is required"));
    }
    if def.indices.is_empty() {
        return Some(missing("One of [index] or [indices] is required"));
    }
    None
}

// ---- reads ----

/// The alias metadata object for one (alias, index), OpenSearch-shaped.
fn alias_body(props: &AliasProps) -> Value {
    let mut out = Map::new();
    if let Some(filter) = &props.filter {
        out.insert("filter".into(), filter.clone());
    }
    if let Some(r) = &props.index_routing {
        out.insert("index_routing".into(), json!(r));
    }
    if let Some(r) = &props.search_routing {
        out.insert("search_routing".into(), json!(r));
    }
    if let Some(w) = props.is_write_index {
        out.insert("is_write_index".into(), json!(w));
    }
    if let Some(h) = props.is_hidden {
        out.insert("is_hidden".into(), json!(h));
    }
    Value::Object(out)
}

/// `{index: {"aliases": {...}}}` for GET /{index} (one index).
pub(crate) fn index_aliases_json(aliases: &AliasMap, index: &str) -> Value {
    let mut out = Map::new();
    for record in aliases.of_index(index) {
        out.insert(record.alias.clone(), alias_body(&record.props));
    }
    Value::Object(out)
}

/// The indices an index expression names for the read APIs: every index
/// for none/`_all`/`*`, else names (a missing one is the error), globs
/// and alias names (their indices).
async fn read_targets(state: &AppState, aliases: &AliasMap, expression: Option<&str>) -> Result<Vec<String>, Reject> {
    let all = state
        .cached_stream_names()
        .await
        .map_err(|e| reject(es_error(StatusCode::INTERNAL_SERVER_ERROR, "internal_error", &e.to_string())))?;
    let Some(expression) = expression.filter(|e| !matches!(e.trim(), "" | "_all" | "*")) else {
        return Ok(all.to_vec());
    };
    let mut out: Vec<String> = Vec::new();
    for part in split_list(expression) {
        if part.contains('*') {
            out.extend(all.iter().filter(|n| glob_matches(&part, n)).cloned());
            for record in aliases.records().filter(|r| glob_matches(&part, &r.alias)) {
                out.push(record.index.clone());
            }
        } else if let Some(records) = aliases.get(&part) {
            out.extend(records.iter().map(|r| r.index.clone()));
        } else if all.contains(&part) {
            out.push(part);
        } else {
            // The name list is cached for a few seconds; an index created
            // since is still found.
            match state.metastore.get_stream(&part).await {
                Ok(_) => out.push(part),
                Err(MetastoreError::StreamNotFound(_)) => return Err(reject(index_not_found(&part))),
                Err(e) => return Err(es_reject(StatusCode::INTERNAL_SERVER_ERROR, "internal_error", &e.to_string())),
            }
        }
    }
    out.sort();
    out.dedup();
    Ok(out)
}

/// GET/HEAD for every alias form. `names: None` lists every index with
/// its aliases (empty included); with names, only indices that carry a
/// matching alias appear, and a concrete name no index carries makes the
/// response a 404 (with whatever did match).
async fn get_aliases_inner(state: AppState, index: Option<&str>, names: Option<&str>) -> Response {
    let aliases = match state.cached_aliases().await {
        Ok(a) => a,
        Err(e) => return alias_error(e),
    };
    let targets = match read_targets(&state, &aliases, index).await {
        Ok(t) => t,
        Err(r) => return *r,
    };
    let patterns: Option<Vec<String>> = names.map(|n| {
        split_list(n)
            .into_iter()
            .map(|p| if p == "_all" { "*".to_string() } else { p })
            .collect()
    });
    let mut out: BTreeMap<String, Map<String, Value>> = BTreeMap::new();
    if patterns.is_none() {
        for index in &targets {
            out.insert(index.clone(), Map::new());
        }
    }
    let mut seen: HashMap<&str, bool> = HashMap::new();
    for record in aliases.records() {
        if !targets.contains(&record.index) {
            continue;
        }
        if let Some(patterns) = &patterns {
            let mut hit = false;
            for p in patterns {
                if glob_matches(p, &record.alias) {
                    seen.insert(p.as_str(), true);
                    hit = true;
                }
            }
            if !hit {
                continue;
            }
        }
        out.entry(record.index.clone())
            .or_default()
            .insert(record.alias.clone(), alias_body(&record.props));
    }
    let mut body = Map::new();
    let missing: Vec<&str> = patterns
        .iter()
        .flatten()
        .filter(|p| !p.contains('*') && !seen.contains_key(p.as_str()))
        .map(String::as_str)
        .collect();
    let status = if missing.is_empty() {
        StatusCode::OK
    } else {
        let what = if missing.len() == 1 { "alias" } else { "aliases" };
        body.insert("error".into(), json!(format!("{what} [{}] missing", missing.join(","))));
        body.insert("status".into(), json!(404));
        StatusCode::NOT_FOUND
    };
    for (index, aliases) in out {
        body.insert(index, json!({"aliases": aliases}));
    }
    (status, Json(Value::Object(body))).into_response()
}

/// GET /_alias, /_aliases
pub async fn get_all_aliases(State(state): State<AppState>) -> Response {
    get_aliases_inner(state, None, None).await
}

/// GET/HEAD /_alias/{name}
pub async fn get_alias_named(State(state): State<AppState>, Path(name): Path<String>) -> Response {
    get_aliases_inner(state, None, Some(&name)).await
}

/// GET/HEAD /{index}/_alias
pub async fn get_index_aliases(State(state): State<AppState>, Path(index): Path<String>) -> Response {
    get_aliases_inner(state, Some(&index), None).await
}

/// GET/HEAD /{index}/_alias/{name}
pub async fn get_index_alias(
    State(state): State<AppState>,
    Path((index, name)): Path<(String, String)>,
) -> Response {
    get_aliases_inner(state, Some(&index), Some(&name)).await
}

// ---- _cat/aliases ----

#[derive(serde::Deserialize, Default)]
pub struct CatParams {
    format: Option<String>,
    v: Option<String>,
    h: Option<String>,
}

const CAT_COLUMNS: &[&str] = &[
    "alias",
    "index",
    "filter",
    "routing.index",
    "routing.search",
    "is_write_index",
];

fn cat_flag(v: &Option<String>) -> bool {
    v.as_deref().is_some_and(|v| v.is_empty() || v == "true")
}

/// GET /_cat/aliases
pub async fn cat_aliases(state: State<AppState>, params: Query<CatParams>) -> Response {
    cat_aliases_inner(state.0, None, params.0).await
}

/// GET /_cat/aliases/{name}
pub async fn cat_aliases_named(
    State(state): State<AppState>,
    Path(name): Path<String>,
    Query(params): Query<CatParams>,
) -> Response {
    cat_aliases_inner(state, Some(&name), params).await
}

async fn cat_aliases_inner(state: AppState, names: Option<&str>, params: CatParams) -> Response {
    let aliases = match state.cached_aliases().await {
        Ok(a) => a,
        Err(e) => return alias_error(e),
    };
    let patterns: Option<Vec<String>> = names.map(split_list);
    let columns: Vec<&str> = match params.h.as_deref() {
        Some(h) if !h.is_empty() => {
            let wanted = split_list(h);
            CAT_COLUMNS
                .iter()
                .copied()
                .filter(|c| wanted.iter().any(|w| glob_matches(w, c)))
                .collect()
        }
        _ => CAT_COLUMNS.to_vec(),
    };
    let dash = |v: Option<String>| v.unwrap_or_else(|| "-".to_string());
    let mut records: Vec<_> = aliases.records().collect();
    records.sort_by(|a, b| (&a.index, &a.alias).cmp(&(&b.index, &b.alias)));
    let rows: Vec<Vec<String>> = records
        .into_iter()
        .filter(|r| {
            patterns
                .as_ref()
                .is_none_or(|ps| ps.iter().any(|p| glob_matches(p, &r.alias)))
        })
        .map(|r| {
            columns
                .iter()
                .map(|c| match *c {
                    "alias" => r.alias.clone(),
                    "index" => r.index.clone(),
                    "filter" => if r.props.filter.is_some() { "*".into() } else { "-".into() },
                    "routing.index" => dash(r.props.index_routing.clone()),
                    "routing.search" => dash(r.props.search_routing.clone()),
                    _ => dash(r.props.is_write_index.map(|w| w.to_string())),
                })
                .collect()
        })
        .collect();
    if params.format.as_deref() == Some("json") {
        let out: Vec<Value> = rows
            .iter()
            .map(|row| {
                let obj: Map<String, Value> = columns
                    .iter()
                    .zip(row)
                    .map(|(c, v)| (c.to_string(), json!(v)))
                    .collect();
                Value::Object(obj)
            })
            .collect();
        return Json(out).into_response();
    }
    let mut table: Vec<Vec<String>> = Vec::with_capacity(rows.len() + 1);
    if cat_flag(&params.v) {
        table.push(columns.iter().map(|c| c.to_string()).collect());
    }
    table.extend(rows);
    let widths: Vec<usize> = (0..columns.len())
        .map(|i| table.iter().map(|r| r[i].len()).max().unwrap_or(0))
        .collect();
    let mut text = String::new();
    for row in &table {
        let line: Vec<String> = row
            .iter()
            .zip(&widths)
            .map(|(v, w)| format!("{v:<w$}"))
            .collect();
        text.push_str(line.join(" ").trim_end());
        text.push('\n');
    }
    (
        [(axum::http::header::CONTENT_TYPE, "text/plain; charset=UTF-8")],
        text,
    )
        .into_response()
}
