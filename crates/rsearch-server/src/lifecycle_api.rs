//! Index settings and lifecycle (16.4): `GET/PUT _settings`,
//! `PUT /{index}/_block/{block}`, `_close`/`_open`, `_resolve/index`
//! and `POST /{alias}/_rollover`, with OpenSearch's response shapes.

use std::collections::{BTreeMap, HashMap};

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde_json::{Value, json};

use rsearch_metastore::{MetastoreError, StreamRecord};

use crate::index_settings::{self, RenderOptions};
use crate::index_state::{Block, Op};
use crate::search_api::{es_error, es_error_with, index_not_found};
use crate::state::AppState;

type Identity = Option<axum::Extension<crate::auth::Identity>>;
type Params = Query<HashMap<String, String>>;
type Reject = Box<Response>;

fn internal(e: impl std::fmt::Display) -> Response {
    es_error(StatusCode::INTERNAL_SERVER_ERROR, "internal_error", &e.to_string())
}

fn flag(params: &HashMap<String, String>, name: &str) -> bool {
    params
        .get(name)
        .is_some_and(|v| v.is_empty() || v.eq_ignore_ascii_case("true"))
}

/// Resolve an index expression (names, aliases, lists, globs, `_all`)
/// to live stream records, closed ones included, checked against the
/// caller's stream scope. A missing concrete name is a 404.
async fn targets(state: &AppState, expression: &str, identity: &Identity, verb: &str) -> Result<Vec<StreamRecord>, Reject> {
    let streams = state.metastore.list_streams().await.map_err(|e| Box::new(internal(e)))?;
    let aliases = state.cached_aliases().await.map_err(|e| Box::new(internal(e)))?;
    let targets: Vec<StreamRecord> = crate::refresh_api::resolve_targets(&streams, &aliases, expression, true)
        .map_err(|missing| Box::new(index_not_found(&missing)))?
        .into_iter()
        .cloned()
        .collect();
    if let Some(axum::Extension(identity)) = identity
        && !identity.is_admin
        && let Some(outside) = targets.iter().find(|t| !identity.allows_stream(&t.name))
    {
        return Err(Box::new(es_error(
            StatusCode::FORBIDDEN,
            "security_exception",
            &format!(
                "identity '{}' is not permitted to {verb} index [{}]",
                identity.name, outside.name
            ),
        )));
    }
    Ok(targets)
}

/// This node sees a state or settings change at once (peers within the
/// catalog TTL); a `refresh_interval` change reaches the local worker.
fn changed(state: &AppState, names: &[String]) {
    *state.stream_names.lock().unwrap() = None;
    if let Some(pipeline) = &state.pipeline {
        for name in names {
            pipeline.rebind_stream(name);
        }
    }
}

// ---- GET _settings ----

async fn get_settings_inner(
    state: AppState,
    expression: &str,
    names: Option<&str>,
    params: HashMap<String, String>,
    identity: Identity,
) -> Response {
    let targets = match targets(&state, expression, &identity, "read the settings of").await {
        Ok(t) => t,
        Err(r) => return *r,
    };
    let names_owned = targets.iter().map(|t| t.name.clone()).collect::<Vec<_>>();
    let catalog = match state.cached_catalog().await {
        Ok(c) => c,
        Err(e) => return internal(e),
    };
    if let Some(v) = catalog.check(&names_owned, Op::MetadataRead) {
        return v.response();
    }
    let opts = RenderOptions {
        flat: flag(&params, "flat_settings"),
        include_defaults: flag(&params, "include_defaults"),
        names,
        refresh_secs: state.default_refresh_secs,
    };
    let out: serde_json::Map<String, Value> = targets
        .iter()
        .filter_map(|t| index_settings::render(t, &opts).map(|v| (t.name.clone(), v)))
        .collect();
    Json(Value::Object(out)).into_response()
}

/// `GET /_settings`.
pub async fn get_all_settings(State(state): State<AppState>, Query(p): Params, identity: Identity) -> Response {
    get_settings_inner(state, "_all", None, p, identity).await
}

/// `GET /_settings/{name}`.
pub async fn get_all_settings_named(
    State(state): State<AppState>,
    Path(name): Path<String>,
    Query(p): Params,
    identity: Identity,
) -> Response {
    get_settings_inner(state, "_all", Some(&name), p, identity).await
}

/// `GET /{index}/_settings`.
pub async fn get_settings(
    State(state): State<AppState>,
    Path(index): Path<String>,
    Query(p): Params,
    identity: Identity,
) -> Response {
    get_settings_inner(state, &index, None, p, identity).await
}

/// `GET /{index}/_settings/{name}` and `/{index}/_setting/{name}`.
pub async fn get_settings_named(
    State(state): State<AppState>,
    Path((index, name)): Path<(String, String)>,
    Query(p): Params,
    identity: Identity,
) -> Response {
    get_settings_inner(state, &index, Some(&name), p, identity).await
}

// ---- PUT _settings ----

async fn put_settings_inner(state: AppState, expression: &str, body: String, identity: Identity) -> Response {
    let body: Value = if body.trim().is_empty() {
        json!({})
    } else {
        match serde_json::from_str(&body) {
            Ok(v) => v,
            Err(e) => return es_error(StatusCode::BAD_REQUEST, "parse_exception", &format!("invalid body: {e}")),
        }
    };
    let targets = match targets(&state, expression, &identity, "update the settings of").await {
        Ok(t) => t,
        Err(r) => return *r,
    };
    let refs: Vec<&StreamRecord> = targets.iter().collect();
    let set = match index_settings::parse_update(&body, &refs) {
        Ok(set) => set,
        Err(r) => return *r,
    };
    // Changing blocks is how a blocked index is unblocked, so a request
    // that only touches `index.blocks.*` passes the metadata blocks.
    let only_blocks = set.keys().all(|k| k.starts_with("index.blocks."));
    if !only_blocks {
        for t in &targets {
            if let Some(v) = crate::index_state::IndexState::of(t).check(&t.name, Op::MetadataWrite) {
                return v.response();
            }
        }
    }
    let names: Vec<String> = targets.iter().map(|t| t.name.clone()).collect();
    if names.is_empty() {
        return Json(json!({"acknowledged": true})).into_response();
    }
    match state.metastore.update_stream_settings(&names, set).await {
        Ok(()) => {}
        Err(MetastoreError::StreamNotFound(name)) => return index_not_found(&name),
        Err(e) => return internal(e),
    }
    changed(&state, &names);
    Json(json!({"acknowledged": true})).into_response()
}

/// `PUT /_settings`: every index.
pub async fn put_all_settings(State(state): State<AppState>, identity: Identity, body: String) -> Response {
    put_settings_inner(state, "_all", body, identity).await
}

/// `PUT /{index}/_settings`.
pub async fn put_settings(
    State(state): State<AppState>,
    Path(index): Path<String>,
    identity: Identity,
    body: String,
) -> Response {
    put_settings_inner(state, &index, body, identity).await
}

// ---- _block ----

/// `PUT /{index}/_block/{block}`: set `index.blocks.{block}`.
pub async fn put_block(
    State(state): State<AppState>,
    Path((index, block)): Path<(String, String)>,
    identity: Identity,
) -> Response {
    let Some(block) = Block::parse(&block) else {
        return es_error(
            StatusCode::BAD_REQUEST,
            "illegal_argument_exception",
            &format!("No block found with name {block}"),
        );
    };
    let targets = match targets(&state, &index, &identity, "block").await {
        Ok(t) => t,
        Err(r) => return *r,
    };
    let names: Vec<String> = targets.iter().map(|t| t.name.clone()).collect();
    if !names.is_empty() {
        let mut set = BTreeMap::new();
        set.insert(format!("index.blocks.{}", block.name()), Some(json!("true")));
        if let Err(e) = state.metastore.update_stream_settings(&names, set).await {
            return internal(e);
        }
        changed(&state, &names);
    }
    let indices: Vec<Value> = names.iter().map(|n| json!({"name": n, "blocked": true})).collect();
    Json(json!({"acknowledged": true, "shards_acknowledged": true, "indices": indices})).into_response()
}

// ---- _close / _open ----

/// `POST /{index}/_close`. Buffered writes still land; reads and writes
/// are refused until `_open`. Reports the indices this call closed.
pub async fn close_index(State(state): State<AppState>, Path(index): Path<String>, identity: Identity) -> Response {
    let targets = match targets(&state, &index, &identity, "close").await {
        Ok(t) => t,
        Err(r) => return *r,
    };
    let names: Vec<String> = targets.iter().map(|t| t.name.clone()).collect();
    let closed = if names.is_empty() {
        Vec::new()
    } else {
        match state.metastore.set_streams_closed(&names, true).await {
            Ok(closed) => closed,
            Err(e) => return internal(e),
        }
    };
    changed(&state, &names);
    let indices: serde_json::Map<String, Value> = closed
        .iter()
        .map(|n| (n.clone(), json!({"closed": true})))
        .collect();
    Json(json!({
        "acknowledged": true,
        "shards_acknowledged": !closed.is_empty(),
        "indices": indices,
    }))
    .into_response()
}

/// `POST /{index}/_open`. Synchronous: `wait_for_completion=false` gets
/// the same answer, since there is no task to wait on.
pub async fn open_index(State(state): State<AppState>, Path(index): Path<String>, identity: Identity) -> Response {
    let targets = match targets(&state, &index, &identity, "open").await {
        Ok(t) => t,
        Err(r) => return *r,
    };
    let names: Vec<String> = targets.iter().map(|t| t.name.clone()).collect();
    if !names.is_empty()
        && let Err(e) = state.metastore.set_streams_closed(&names, false).await
    {
        return internal(e);
    }
    changed(&state, &names);
    Json(json!({"acknowledged": true, "shards_acknowledged": true})).into_response()
}

/// `POST /_close` and `/_open` without an index.
pub async fn index_missing() -> Response {
    index_settings::index_missing()
}

// ---- _resolve/index ----

/// `GET /_resolve/index/{name}`: the indices, aliases (and data
/// streams, none yet) an expression names. Wildcards follow
/// `expand_wildcards` (`open` by default); a name that matches nothing
/// is simply absent.
pub async fn resolve_index(
    State(state): State<AppState>,
    Path(name): Path<String>,
    Query(params): Params,
) -> Response {
    let streams = match state.metastore.list_streams().await {
        Ok(s) => s,
        Err(e) => return internal(e),
    };
    let aliases = match state.cached_aliases().await {
        Ok(a) => a,
        Err(e) => return internal(e),
    };
    let expand = params.get("expand_wildcards").map(String::as_str).unwrap_or("open");
    let (open_ok, closed_ok) = if expand.split(',').any(|e| e == "all") {
        (true, true)
    } else {
        (
            expand.split(',').any(|e| e == "open"),
            expand.split(',').any(|e| e == "closed"),
        )
    };
    let mut indices: BTreeMap<String, &StreamRecord> = BTreeMap::new();
    let mut alias_names: std::collections::BTreeSet<String> = Default::default();
    for part in name.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        if part == "_all" || part.contains('*') {
            let pattern = if part == "_all" { "*" } else { part };
            for s in &streams {
                let wanted = if s.closed { closed_ok } else { open_ok };
                if wanted && rsearch_metastore::glob_matches(pattern, &s.name) {
                    indices.insert(s.name.clone(), s);
                }
            }
            for record in aliases.records() {
                if record.props.is_hidden != Some(true) && rsearch_metastore::glob_matches(pattern, &record.alias) {
                    alias_names.insert(record.alias.clone());
                }
            }
        } else if aliases.get(part).is_some() {
            alias_names.insert(part.to_string());
        } else if let Some(s) = streams.iter().find(|s| s.name == part) {
            indices.insert(s.name.clone(), s);
        }
    }
    let indices: Vec<Value> = indices
        .values()
        .map(|s| {
            let mut entry = json!({"name": s.name});
            let own: Vec<&str> = aliases.of_index(&s.name).map(|r| r.alias.as_str()).collect();
            if !own.is_empty() {
                entry["aliases"] = json!(own);
            }
            entry["attributes"] = json!([if s.closed { "closed" } else { "open" }]);
            entry
        })
        .collect();
    let aliases: Vec<Value> = alias_names
        .iter()
        .map(|a| {
            let members: Vec<&str> = aliases
                .get(a)
                .unwrap_or_default()
                .iter()
                .map(|r| r.index.as_str())
                .collect();
            json!({"name": a, "indices": members})
        })
        .collect();
    Json(json!({"indices": indices, "aliases": aliases, "data_streams": []})).into_response()
}

// ---- _rollover ----

/// A rollover condition and its configured value, as OpenSearch prints
/// it in the response key (`[max_docs: 5]`).
enum Condition {
    Age(String, std::time::Duration),
    Docs(u64),
    Size(String, u64),
}

impl Condition {
    fn key(&self) -> String {
        match self {
            Condition::Age(raw, _) => format!("[max_age: {raw}]"),
            Condition::Docs(n) => format!("[max_docs: {n}]"),
            Condition::Size(raw, _) => format!("[max_size: {raw}]"),
        }
    }
}

fn parse_error(reason: &str) -> Response {
    es_error_with(
        StatusCode::BAD_REQUEST,
        "x_content_parse_exception",
        reason,
        json!({}),
    )
}

/// Parse a byte-size value (`10gb`, `500mb`, `1024b`, `1024`).
fn parse_bytes(raw: &str) -> Option<u64> {
    let raw = raw.trim().to_ascii_lowercase();
    let split = raw.find(|c: char| !c.is_ascii_digit()).unwrap_or(raw.len());
    let (num, unit) = raw.split_at(split);
    let n: u64 = num.parse().ok()?;
    let mul: u64 = match unit {
        "" | "b" => 1,
        "kb" | "k" => 1 << 10,
        "mb" | "m" => 1 << 20,
        "gb" | "g" => 1 << 30,
        "tb" | "t" => 1 << 40,
        "pb" | "p" => 1 << 50,
        _ => return None,
    };
    n.checked_mul(mul)
}

fn parse_conditions(body: &Value) -> Result<Vec<Condition>, Reject> {
    let Some(conditions) = body.get("conditions") else {
        return Ok(Vec::new());
    };
    let Some(map) = conditions.as_object() else {
        return Err(Box::new(parse_error("[rollover] failed to parse field [conditions]")));
    };
    let mut out = Vec::new();
    for (key, value) in map {
        let raw = match value {
            Value::String(s) => s.clone(),
            other => other.to_string(),
        };
        let condition = match key.as_str() {
            "max_age" => match index_settings::parse_time_value(&raw) {
                Some(Some(d)) => Condition::Age(raw, d),
                _ => return Err(Box::new(parse_error(&format!("failed to parse [{raw}] for [max_age]")))),
            },
            "max_docs" => match raw.parse::<u64>() {
                Ok(n) => Condition::Docs(n),
                Err(_) => return Err(Box::new(parse_error(&format!("failed to parse [{raw}] for [max_docs]")))),
            },
            "max_size" => match parse_bytes(&raw) {
                Some(b) => Condition::Size(raw, b),
                None => return Err(Box::new(parse_error(&format!("failed to parse [{raw}] for [max_size]")))),
            },
            other => return Err(Box::new(parse_error(&format!("[conditions] unknown field [{other}]")))),
        };
        out.push(condition);
    }
    Ok(out)
}

/// The next rollover name: `logs-000001` → `logs-000002`.
fn next_index_name(old: &str) -> Result<String, Reject> {
    let refuse = || {
        Box::new(es_error(
            StatusCode::BAD_REQUEST,
            "illegal_argument_exception",
            &format!("index name [{old}] does not match pattern '^.*-\\d+$'"),
        ))
    };
    let (prefix, digits) = old.rsplit_once('-').ok_or_else(refuse)?;
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(refuse());
    }
    let n: u64 = digits.parse().map_err(|_| refuse())?;
    Ok(format!("{prefix}-{:06}", n + 1))
}

/// `POST /{alias}/_rollover`.
pub async fn rollover(
    state: State<AppState>,
    Path(alias): Path<String>,
    params: Params,
    body: String,
) -> Response {
    rollover_inner(state.0, alias, None, params.0, body).await
}

/// `POST /{alias}/_rollover/{new_index}`.
pub async fn rollover_named(
    state: State<AppState>,
    Path((alias, new_index)): Path<(String, String)>,
    params: Params,
    body: String,
) -> Response {
    rollover_inner(state.0, alias, Some(new_index), params.0, body).await
}

async fn rollover_inner(
    state: AppState,
    alias: String,
    new_index: Option<String>,
    params: HashMap<String, String>,
    body: String,
) -> Response {
    let body: Value = if body.trim().is_empty() {
        json!({})
    } else {
        match serde_json::from_str(&body) {
            Ok(v) => v,
            Err(e) => return es_error(StatusCode::BAD_REQUEST, "parse_exception", &format!("invalid body: {e}")),
        }
    };
    let aliases = match state.cached_aliases().await {
        Ok(a) => a,
        Err(e) => return internal(e),
    };
    let refuse = |reason: String| es_error(StatusCode::BAD_REQUEST, "illegal_argument_exception", &reason);
    let old_index = match aliases.write_index(&alias) {
        Some(Ok(index)) => index,
        Some(Err(_)) => return refuse(format!("rollover target [{alias}] does not point to a write index")),
        None => {
            return match state.metastore.get_stream(&alias).await {
                Ok(_) => refuse(
                    "rollover target is a [concrete index] but one of [alias,data_stream] was expected".into(),
                ),
                Err(MetastoreError::StreamNotFound(_)) => refuse(format!("rollover target [{alias}] does not exist")),
                Err(e) => internal(e),
            };
        }
    };
    let new_index = match new_index {
        Some(n) => n,
        None => match next_index_name(&old_index) {
            Ok(n) => n,
            Err(r) => return *r,
        },
    };
    let conditions = match parse_conditions(&body) {
        Ok(c) => c,
        Err(r) => return *r,
    };
    let dry_run = flag(&params, "dry_run");
    // Conditions are measured on the old index's published splits.
    let old = match state.metastore.get_stream(&old_index).await {
        Ok(s) => s,
        Err(e) => return internal(e),
    };
    let (docs, bytes) = if conditions
        .iter()
        .any(|c| matches!(c, Condition::Docs(_) | Condition::Size(..)))
    {
        match state.metastore.stream_stats().await {
            Ok(stats) => stats
                .into_iter()
                .find(|s| s.name == old_index)
                .map(|s| (s.doc_count.max(0) as u64, s.size_bytes.max(0) as u64))
                .unwrap_or_default(),
            Err(e) => return internal(e),
        }
    } else {
        (0, 0)
    };
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    let age = std::time::Duration::from_millis((now_ms - old.created_ms).max(0) as u64);
    let results: serde_json::Map<String, Value> = conditions
        .iter()
        .map(|c| {
            let met = match c {
                Condition::Age(_, d) => age >= *d,
                Condition::Docs(n) => docs >= *n,
                Condition::Size(_, b) => bytes >= *b,
            };
            (c.key(), Value::Bool(met))
        })
        .collect();
    let met = conditions.is_empty() || results.values().any(|v| v == &Value::Bool(true));
    let answer = |rolled: bool| {
        Json(json!({
            "acknowledged": rolled,
            "shards_acknowledged": rolled,
            "old_index": old_index,
            "new_index": new_index,
            "rolled_over": rolled,
            "dry_run": dry_run,
            "conditions": results,
        }))
        .into_response()
    };
    if dry_run || !met {
        return answer(false);
    }
    let mode = match body
        .get("settings")
        .and_then(|s| s.pointer("/index/mode").or_else(|| s.get("index.mode")).or_else(|| s.get("mode")))
    {
        Some(Value::String(m)) => match rsearch_metastore::StreamMode::parse(m) {
            Some(mode) => Some(mode),
            None => {
                return refuse(format!("unknown index mode \"{m}\" (expected 'log' or 'document')"));
            }
        },
        _ => None,
    };
    let plan = match crate::template_api::plan_create(&state, &new_index, &body, mode).await {
        Ok(plan) => plan,
        Err(r) => return *r,
    };
    match state
        .metastore
        .rollover_alias(
            &alias,
            &old_index,
            &new_index,
            plan.mode,
            plan.mapping,
            plan.aliases,
            plan.settings,
        )
        .await
    {
        Ok(_) => {
            *state.stream_names.lock().unwrap() = None;
            answer(true)
        }
        Err(MetastoreError::Rejected {
            status,
            error_type,
            reason,
        }) => es_error(
            StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_REQUEST),
            &error_type,
            &reason,
        ),
        Err(e @ (MetastoreError::InvalidAliasName(_) | MetastoreError::MultipleWriteIndices { .. })) => {
            crate::alias_api::alias_error(e)
        }
        Err(e) => internal(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rollover_names_and_sizes() {
        assert_eq!(next_index_name("r-000001").unwrap(), "r-000002");
        assert_eq!(next_index_name("r2-1").unwrap(), "r2-000002");
        assert_eq!(next_index_name("a-b-41").unwrap(), "a-b-000042");
        assert!(next_index_name("rx").is_err());
        assert!(next_index_name("r-x1").is_err());
        assert_eq!(parse_bytes("1gb"), Some(1 << 30));
        assert_eq!(parse_bytes("512"), Some(512));
        assert_eq!(parse_bytes("1zb"), None);
    }

    #[test]
    fn conditions_parse_like_opensearch() {
        let c = parse_conditions(&json!({"conditions": {"max_docs": 5, "max_age": "1d", "max_size": "1gb"}})).unwrap();
        let keys: Vec<String> = c.iter().map(Condition::key).collect();
        assert!(keys.contains(&"[max_docs: 5]".to_string()));
        assert!(keys.contains(&"[max_age: 1d]".to_string()));
        assert!(keys.contains(&"[max_size: 1gb]".to_string()));
        assert!(parse_conditions(&json!({"conditions": {"max_primary_shard_size": "1gb"}})).is_err());
    }
}
