
use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde_json::{Value, json};

use rsearch_metastore::{MetastoreError, StreamMode};
use rsearch_search::{SearchError, SearchRequest};

use crate::aliases::{Resolved, resolve_index_names};
use crate::state::AppState;

/// Key under which a scroll context's stored body keeps the alias
/// filters its first page resolved (later pages search exactly the same
/// thing; a scroll body cannot otherwise carry this key).
const SCROLL_FILTERS_KEY: &str = "_rsearch_stream_filters";

/// POST/GET /{index}/_search (`?scroll=<keep-alive>` opens a scroll). The
/// index is an expression: a name, comma list, globs, or `_all`.
pub async fn search(
    State(state): State<AppState>,
    Path(index): Path<String>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
    identity: Option<axum::Extension<crate::auth::Identity>>,
    body: String,
) -> Response {
    run_search(state, &index, params, identity, body).await
}

/// POST/GET /_search: every index.
pub async fn search_all(
    State(state): State<AppState>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
    identity: Option<axum::Extension<crate::auth::Identity>>,
    body: String,
) -> Response {
    run_search(state, "_all", params, identity, body).await
}

async fn run_search(
    state: AppState,
    index: &str,
    params: std::collections::HashMap<String, String>,
    identity: Option<axum::Extension<crate::auth::Identity>>,
    body: String,
) -> Response {
    let Some(service) = state.search.clone() else {
        return es_error(
            StatusCode::BAD_REQUEST,
            "illegal_argument_exception",
            "this node does not run the search role",
        );
    };
    let mut body_json: Value = if body.trim().is_empty() {
        json!({})
    } else {
        match serde_json::from_str(&body) {
            Ok(v) => v,
            Err(e) => {
                return es_error(
                    StatusCode::BAD_REQUEST,
                    "parse_exception",
                    &format!("invalid search body: {e}"),
                );
            }
        }
    };
    let keep_alive = match params.get("scroll").map(|s| parse_keep_alive(s)) {
        None => None,
        Some(Ok(secs)) => Some(secs),
        Some(Err(response)) => return response,
    };
    if keep_alive.is_some() {
        // OpenSearch's validations for a scroll context.
        if body_json.get("from").and_then(Value::as_u64).unwrap_or(0) != 0 {
            return es_error(
                StatusCode::BAD_REQUEST,
                "action_request_validation_exception",
                "Validation Failed: 1: using [from] is not allowed in a scroll context;",
            );
        }
        if body_json.get("search_after").is_some_and(|v| !v.is_null()) {
            return es_error(
                StatusCode::BAD_REQUEST,
                "search_exception",
                "`search_after` cannot be used in a scroll context.",
            );
        }
        // `_doc` order is the scroll idiom: our stable (timestamp, _seq)
        // sequence serves it; a `size` must survive into every page.
        if !body_json.is_object() {
            body_json = json!({});
        }
    }
    let ignore_unavailable = flag(&params, "ignore_unavailable");
    let mut resolved = match resolve_indices(&state, index, identity.as_ref()).await {
        Ok(resolved) => resolved,
        Err(response) => return response,
    };
    if let Err(v) = check_readable(&state, &mut resolved, ignore_unavailable).await {
        return v.response();
    }
    let Resolved { streams, filters } = resolved;
    let mut request = match SearchRequest::parse(index, &body_json) {
        Ok(request) => request,
        Err(e) => return map_search_error(e),
    };
    request.streams = streams.clone();
    request.stream_filters = filters.clone();
    request.ignore_unavailable = ignore_unavailable;
    let mut response = match service.search(request).await {
        Ok(response) => response,
        Err(e) => return map_search_error(e),
    };
    if let Some(keep_alive) = keep_alive {
        // Later pages re-run the search from the last hit's cursor;
        // aggregations belong to the first page only, as in OpenSearch.
        let mut stored = body_json.clone();
        if let Some(map) = stored.as_object_mut() {
            map.remove("aggs");
            map.remove("aggregations");
            if !filters.is_empty() {
                map.insert(SCROLL_FILTERS_KEY.to_string(), json!(filters));
            }
        }
        let cursor = last_hit_sort(&response);
        let total = response["hits"]["total"].clone();
        let id = uuid::Uuid::new_v4().simple().to_string();
        if let Err(e) = state
            .metastore
            // The resolved streams, comma-joined (index names cannot hold
            // a comma): later pages search exactly what this one did.
            .create_scroll(&id, &streams.join(","), &stored, cursor.as_ref(), &total, keep_alive)
            .await
        {
            return es_error(StatusCode::INTERNAL_SERVER_ERROR, "internal_error", &e.to_string());
        }
        response["_scroll_id"] = json!(id);
    }
    Json(response).into_response()
}

/// The `sort` values of a page's last hit — the next page's cursor.
fn last_hit_sort(response: &Value) -> Option<Value> {
    response["hits"]["hits"]
        .as_array()
        .and_then(|hits| hits.last())
        .and_then(|hit| hit.get("sort"))
        .filter(|sort| sort.is_array())
        .cloned()
}

/// Longest scroll keep-alive accepted (OpenSearch's
/// `search.max_keep_alive` default).
const MAX_KEEP_ALIVE_SECS: f64 = 24.0 * 3600.0;

/// Parse an ES time value (`1m`, `30s`, `2h`, `500ms`, `1d`) into
/// seconds; a 400 for anything else or beyond the ceiling.
fn parse_keep_alive(value: &str) -> Result<f64, Response> {
    let value = value.trim();
    let split = value
        .find(|c: char| !(c.is_ascii_digit() || c == '.'))
        .unwrap_or(value.len());
    let (number, unit) = value.split_at(split);
    let amount: f64 = match number.parse() {
        Ok(n) if number.is_empty() => n,
        Ok(n) => n,
        Err(_) => f64::NAN,
    };
    let secs = match unit {
        "ms" => amount / 1000.0,
        "s" => amount,
        "m" => amount * 60.0,
        "h" => amount * 3600.0,
        "d" => amount * 86_400.0,
        _ => f64::NAN,
    };
    if number.is_empty() || !secs.is_finite() || secs < 0.0 {
        return Err(es_error(
            StatusCode::BAD_REQUEST,
            "illegal_argument_exception",
            &format!(
                "failed to parse setting [scroll] with value [{value}] as a time value: \
                 unit is missing or unrecognized"
            ),
        ));
    }
    if secs > MAX_KEEP_ALIVE_SECS {
        return Err(es_error(
            StatusCode::BAD_REQUEST,
            "illegal_argument_exception",
            &format!(
                "Keep alive for scroll ({value}) is too large. It must be less than (1d). \
                 This limit can be set by changing the [search.max_keep_alive] cluster level setting."
            ),
        ));
    }
    Ok(secs)
}

/// Scroll ids are UUIDs in simple form: anything else cannot be ours.
fn valid_scroll_id(id: &str) -> bool {
    id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit())
}

fn scroll_id_unparseable() -> Response {
    es_error(
        StatusCode::BAD_REQUEST,
        "illegal_argument_exception",
        "Cannot parse scroll id",
    )
}

/// Body/query parameters of a scroll continuation or clear.
struct ScrollParams {
    ids: Vec<String>,
    keep_alive: Option<Result<f64, Response>>,
}

fn scroll_params(
    params: &std::collections::HashMap<String, String>,
    body: &str,
    path_id: Option<&str>,
) -> Result<ScrollParams, Response> {
    let body_json: Value = if body.trim().is_empty() {
        json!({})
    } else {
        match serde_json::from_str(body) {
            Ok(v) => v,
            Err(e) => {
                return Err(es_error(
                    StatusCode::BAD_REQUEST,
                    "parse_exception",
                    &format!("invalid scroll body: {e}"),
                ));
            }
        }
    };
    let mut ids: Vec<String> = Vec::new();
    if let Some(id) = path_id {
        ids.extend(id.split(',').map(|s| s.trim().to_string()).filter(|s| !s.is_empty()));
    }
    match body_json.get("scroll_id") {
        Some(Value::String(id)) => ids.push(id.clone()),
        Some(Value::Array(items)) => {
            ids.extend(items.iter().filter_map(Value::as_str).map(str::to_string));
        }
        _ => {}
    }
    if let Some(id) = params.get("scroll_id") {
        ids.extend(id.split(',').map(|s| s.trim().to_string()).filter(|s| !s.is_empty()));
    }
    let keep_alive = body_json
        .get("scroll")
        .and_then(Value::as_str)
        .map(str::to_string)
        .or_else(|| params.get("scroll").cloned())
        .map(|v| parse_keep_alive(&v));
    Ok(ScrollParams { ids, keep_alive })
}

/// POST/GET /_search/scroll — the next page of a scroll (issue #72).
pub async fn scroll_next(
    State(state): State<AppState>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
    identity: Option<axum::Extension<crate::auth::Identity>>,
    body: String,
) -> Response {
    scroll_page(state, params, identity, body, None).await
}

/// POST/GET /_search/scroll/{scroll_id}
pub async fn scroll_next_by_path(
    State(state): State<AppState>,
    Path(scroll_id): Path<String>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
    identity: Option<axum::Extension<crate::auth::Identity>>,
    body: String,
) -> Response {
    scroll_page(state, params, identity, body, Some(&scroll_id)).await
}

async fn scroll_page(
    state: AppState,
    params: std::collections::HashMap<String, String>,
    identity: Option<axum::Extension<crate::auth::Identity>>,
    body: String,
    path_id: Option<&str>,
) -> Response {
    let Some(service) = state.search.clone() else {
        return es_error(
            StatusCode::BAD_REQUEST,
            "illegal_argument_exception",
            "this node does not run the search role",
        );
    };
    let parsed = match scroll_params(&params, &body, path_id) {
        Ok(parsed) => parsed,
        Err(response) => return response,
    };
    let Some(id) = parsed.ids.first().cloned() else {
        return es_error(
            StatusCode::BAD_REQUEST,
            "illegal_argument_exception",
            "scroll_id is required",
        );
    };
    if !valid_scroll_id(&id) {
        return scroll_id_unparseable();
    }
    let keep_alive = match parsed.keep_alive {
        Some(Ok(secs)) => Some(secs),
        Some(Err(response)) => return response,
        None => None,
    };
    let context = match state.metastore.get_scroll(&id).await {
        Ok(Some(context)) => context,
        Ok(None) => return scroll_context_missing(&id),
        Err(e) => {
            return es_error(StatusCode::INTERNAL_SERVER_ERROR, "internal_error", &e.to_string());
        }
    };
    let streams: Vec<String> = context
        .stream
        .split(',')
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();
    if let Some(axum::Extension(identity)) = &identity
        && !identity.is_admin
        && let Some(outside) = streams.iter().find(|s| !identity.allows_stream(s))
    {
        return es_error(
            StatusCode::FORBIDDEN,
            "security_exception",
            &format!(
                "identity '{}' is not permitted to read index [{outside}]",
                identity.name
            ),
        );
    }
    let mut page_body = context.request.clone();
    let filters: std::collections::HashMap<String, Value> = page_body
        .as_object_mut()
        .and_then(|map| map.remove(SCROLL_FILTERS_KEY))
        .and_then(|v| serde_json::from_value(v).ok())
        .unwrap_or_default();
    let mut response = match &context.cursor {
        // The first page had no hits: nothing follows.
        None => empty_scroll_page(&context),
        Some(cursor) => {
            page_body["search_after"] = cursor.clone();
            // Totals come from the first page; skipping the recount also
            // lets splits wholly behind the cursor be skipped.
            page_body["track_total_hits"] = json!(false);
            let mut request = match SearchRequest::parse(&context.stream, &page_body) {
                Ok(request) => request,
                Err(e) => return map_search_error(e),
            };
            // A stream deleted mid-scroll drops out rather than failing.
            request.streams = streams;
            request.stream_filters = filters;
            request.ignore_unavailable = true;
            match service.search(request).await {
                Ok(response) => response,
                Err(e) => return map_search_error(e),
            }
        }
    };
    response["hits"]["total"] = context.total.clone();
    let cursor = last_hit_sort(&response);
    // A continuation without `scroll` keeps the context alive only for
    // the remainder of its current window, as in OpenSearch.
    let advanced = match keep_alive {
        Some(secs) => state.metastore.advance_scroll(&id, cursor.as_ref(), secs).await,
        None => state.metastore.advance_scroll_cursor(&id, cursor.as_ref()).await,
    };
    if let Err(e) = advanced {
        return es_error(StatusCode::INTERNAL_SERVER_ERROR, "internal_error", &e.to_string());
    }
    response["_scroll_id"] = json!(id);
    Json(response).into_response()
}

fn empty_scroll_page(context: &rsearch_metastore::ScrollRecord) -> Value {
    json!({
        "took": 0,
        "timed_out": false,
        "_shards": {"total": 0, "successful": 0, "skipped": 0, "failed": 0},
        "hits": {"total": context.total, "max_score": Value::Null, "hits": []},
    })
}

fn scroll_context_missing(id: &str) -> Response {
    let reason = format!("No search context found for id [{id}]");
    (
        StatusCode::NOT_FOUND,
        Json(json!({
            "error": {
                "type": "search_phase_execution_exception",
                "reason": "all shards failed",
                "phase": "query",
                "grouped": true,
                "root_cause": [{"type": "search_context_missing_exception", "reason": reason}],
                "caused_by": {"type": "search_context_missing_exception", "reason": reason},
            },
            "status": 404,
        })),
    )
        .into_response()
}

/// DELETE /_search/scroll — free scroll contexts (`scroll_id` in the
/// body, a string or an array).
pub async fn clear_scroll(
    State(state): State<AppState>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
    identity: Option<axum::Extension<crate::auth::Identity>>,
    body: String,
) -> Response {
    clear_scrolls(state, params, identity, body, None).await
}

/// DELETE /_search/scroll/{scroll_id} (`_all` frees every context).
pub async fn clear_scroll_by_path(
    State(state): State<AppState>,
    Path(scroll_id): Path<String>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
    identity: Option<axum::Extension<crate::auth::Identity>>,
    body: String,
) -> Response {
    clear_scrolls(state, params, identity, body, Some(&scroll_id)).await
}

/// A scoped identity frees only contexts on streams inside its scope:
/// `_all` clears its own, and a foreign id is a 403 (never a silent
/// no-op, so a tenant cannot probe for other tenants' ids).
async fn clear_scrolls(
    state: AppState,
    params: std::collections::HashMap<String, String>,
    identity: Option<axum::Extension<crate::auth::Identity>>,
    body: String,
    path_id: Option<&str>,
) -> Response {
    let parsed = match scroll_params(&params, &body, path_id) {
        Ok(parsed) => parsed,
        Err(response) => return response,
    };
    let scoped = identity
        .as_ref()
        .map(|axum::Extension(identity)| identity)
        .filter(|identity| !identity.is_admin && !identity.streams.iter().any(|s| s == "*"));
    let all = parsed.ids.iter().any(|id| id == "_all");
    if !all {
        if parsed.ids.is_empty() {
            return es_error(
                StatusCode::BAD_REQUEST,
                "illegal_argument_exception",
                "scroll_id is required",
            );
        }
        if parsed.ids.iter().any(|id| !valid_scroll_id(id)) {
            return scroll_id_unparseable();
        }
    }
    let freed = match (scoped, all) {
        (None, true) => state.metastore.delete_all_scrolls().await,
        (None, false) => state.metastore.delete_scrolls(&parsed.ids).await,
        (Some(identity), all) => match state.metastore.list_scrolls().await {
            Ok(live) => {
                let mine: Vec<String> = live
                    .iter()
                    .filter(|(id, stream)| {
                        identity.allows_stream(stream) && (all || parsed.ids.contains(id))
                    })
                    .map(|(id, _)| id.clone())
                    .collect();
                if !all
                    && let Some((_, stream)) = live
                        .iter()
                        .find(|(id, stream)| parsed.ids.contains(id) && !identity.allows_stream(stream))
                {
                    return es_error(
                        StatusCode::FORBIDDEN,
                        "security_exception",
                        &format!(
                            "identity '{}' is not permitted to read index [{stream}]",
                            identity.name
                        ),
                    );
                }
                state.metastore.delete_scrolls(&mine).await
            }
            Err(e) => Err(e),
        },
    };
    match freed {
        Ok(n) => Json(json!({"succeeded": true, "num_freed": n})).into_response(),
        Err(e) => es_error(StatusCode::INTERNAL_SERVER_ERROR, "internal_error", &e.to_string()),
    }
}

/// POST /_msearch — NDJSON header/body pairs (Grafana's transport).
/// POST|GET /_msearch.
pub async fn msearch(State(state): State<AppState>, body: String) -> Response {
    run_msearch(state, None, body).await
}

/// POST|GET /{index}/_msearch: header lines without an `index` search the
/// path index.
pub async fn msearch_index(
    State(state): State<AppState>,
    Path(index): Path<String>,
    body: String,
) -> Response {
    run_msearch(state, Some(index), body).await
}

async fn run_msearch(state: AppState, default_index: Option<String>, body: String) -> Response {
    if body.trim().is_empty() {
        return es_error(
            StatusCode::BAD_REQUEST,
            "parse_exception",
            "request body or source parameter is required",
        );
    }
    if state.search.is_none() {
        return es_error(
            StatusCode::BAD_REQUEST,
            "illegal_argument_exception",
            "this node does not run the search role",
        );
    }
    let service = state.search.clone().unwrap();

    let lines: Vec<&str> = body
        .split('\n')
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .collect();

    // Parse all header/body pairs first, then run them concurrently — a
    // Grafana dashboard sends one panel per pair, so serial execution made
    // dashboard load time the sum of panels instead of the max (M13).
    let mut pairs: Vec<(Value, Value)> = Vec::new();
    let mut i = 0;
    while i + 1 < lines.len() {
        let header: Value = match serde_json::from_str(lines[i]) {
            Ok(v) => v,
            Err(e) => {
                return es_error(
                    StatusCode::BAD_REQUEST,
                    "parse_exception",
                    &format!("invalid msearch header: {e}"),
                );
            }
        };
        let search_body: Value = match serde_json::from_str(lines[i + 1]) {
            Ok(v) => v,
            Err(e) => {
                return es_error(
                    StatusCode::BAD_REQUEST,
                    "parse_exception",
                    &format!("invalid msearch body: {e}"),
                );
            }
        };
        pairs.push((header, search_body));
        i += 2;
    }
    if i < lines.len() {
        return es_error(
            StatusCode::BAD_REQUEST,
            "parse_exception",
            "msearch body ends with a header line that has no body line",
        );
    }

    let futures = pairs.into_iter().map(|(header, search_body)| {
        let state = &state;
        let service = &service;
        let default_index = &default_index;
        async move {
            let index_pattern = header
                .get("index")
                .map(|v| match v {
                    Value::Array(items) => items
                        .iter()
                        .filter_map(Value::as_str)
                        .collect::<Vec<_>>()
                        .join(","),
                    Value::String(s) => s.clone(),
                    other => other.to_string(),
                })
                .or_else(|| default_index.clone())
                // A header without an index searches every index.
                .unwrap_or_else(|| "_all".to_string());
            let ignore_unavailable = header
                .get("ignore_unavailable")
                .is_some_and(|v| v.as_bool() == Some(true) || v.as_str() == Some("true"));
            let mut resolved = match resolve_index_names(state, &index_pattern).await {
                Ok(resolved) => resolved,
                Err(e) => return error_item(StatusCode::INTERNAL_SERVER_ERROR, "internal_error", &e),
            };
            if let Err(v) = check_readable(state, &mut resolved, ignore_unavailable).await {
                let mut item = json!({"error": v.error_body(), "status": v.status().as_u16()});
                item["error"]["root_cause"] = json!([v.error_body()]);
                return item;
            }
            let Resolved { streams, filters } = resolved;
            let result = match SearchRequest::parse(&index_pattern, &search_body) {
                Ok(mut request) => {
                    request.streams = streams;
                    request.stream_filters = filters;
                    request.ignore_unavailable = ignore_unavailable;
                    service.search(request).await
                }
                Err(e) => Err(e),
            };
            match result {
                Ok(mut response) => {
                    response["status"] = json!(200);
                    response
                }
                Err(e) => {
                    let (status, error_type, reason) = search_error_parts(&e);
                    error_item(status, error_type, &reason)
                }
            }
        }
    });
    // Bounded intra-request concurrency (ES: max_concurrent_searches).
    // join_all ran every pair at once — thousands of tiny pairs fit in
    // the body limit, and each search fans out into up to 16 blocking
    // split searches, so an unbounded request could saturate the blocking
    // pool it shares with bulk WAL appends.
    use futures::StreamExt;
    let max_concurrent = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(8);
    let responses: Vec<Value> = futures::stream::iter(futures)
        .buffered(max_concurrent)
        .collect()
        .await;
    Json(json!({"took": 0, "responses": responses})).into_response()
}

/// An `_msearch` item's error, OpenSearch-shaped.
fn error_item(status: StatusCode, error_type: &str, reason: &str) -> Value {
    json!({
        "error": {
            "type": error_type,
            "reason": reason,
            "root_cause": [{"type": error_type, "reason": reason}],
        },
        "status": status.as_u16(),
    })
}

/// A boolean query parameter (`?x`, `?x=true`).
fn flag(params: &std::collections::HashMap<String, String>, name: &str) -> bool {
    params
        .get(name)
        .is_some_and(|v| v.is_empty() || v.eq_ignore_ascii_case("true"))
}

/// [`crate::aliases::resolve_index_names`], plus the caller's scope: a scoped identity
/// may only search streams it is allowed (the middleware checked the raw
/// expression, not what it expands to).
async fn resolve_indices(
    state: &AppState,
    expression: &str,
    identity: Option<&axum::Extension<crate::auth::Identity>>,
) -> Result<Resolved, Response> {
    let resolved = resolve_index_names(state, expression)
        .await
        .map_err(|e| es_error(StatusCode::INTERNAL_SERVER_ERROR, "internal_error", &e))?;
    if let Some(axum::Extension(identity)) = identity
        && !identity.is_admin
        && let Some(outside) = resolved.streams.iter().find(|s| !identity.allows_stream(s))
    {
        return Err(es_error(
            StatusCode::FORBIDDEN,
            "security_exception",
            &format!(
                "identity '{}' is not permitted to read index [{outside}]",
                identity.name
            ),
        ));
    }
    Ok(resolved)
}

/// Refuse a read of closed or read-blocked indices the way OpenSearch
/// does (16.4). With `ignore_unavailable` a closed index is dropped
/// from the request instead; a read block always refuses.
pub(crate) async fn check_readable(
    state: &AppState,
    resolved: &mut Resolved,
    ignore_unavailable: bool,
) -> Result<(), crate::index_state::Violation> {
    let Ok(catalog) = state.cached_catalog().await else {
        // The search itself reports an unavailable metastore.
        return Ok(());
    };
    if ignore_unavailable {
        resolved.streams.retain(|s| !catalog.is_closed(s));
    }
    match catalog.check(&resolved.streams, crate::index_state::Op::Read) {
        Some(v) => Err(v),
        None => Ok(()),
    }
}

/// GET /{index}/_mapping — Grafana fetches this to discover fields. The
/// index may be a name, comma list, glob or `_all`, as on OpenSearch.
pub async fn get_mapping(State(state): State<AppState>, Path(index): Path<String>) -> Response {
    mappings_for(&state, &index).await
}

/// GET /_mapping — every index's mapping.
pub async fn get_all_mappings(State(state): State<AppState>) -> Response {
    mappings_for(&state, "_all").await
}

async fn mappings_for(state: &AppState, expression: &str) -> Response {
    let streams = match state.metastore.list_streams().await {
        Ok(streams) => streams,
        Err(e) => {
            return es_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal_error",
                &e.to_string(),
            );
        }
    };
    let aliases = match state.cached_aliases().await {
        Ok(aliases) => aliases,
        Err(e) => {
            return es_error(StatusCode::INTERNAL_SERVER_ERROR, "internal_error", &e.to_string());
        }
    };
    let targets = match crate::refresh_api::resolve_targets(&streams, &aliases, expression, false) {
        Ok(targets) => targets,
        Err(missing) => return index_not_found(&missing),
    };
    for stream in &targets {
        if let Some(v) = crate::index_state::IndexState::of(stream).check(&stream.name, crate::index_state::Op::MetadataRead) {
            return v.response();
        }
    }
    let mut out = serde_json::Map::new();
    for stream in targets {
        let mappings = mappings_json(state, stream).await;
        out.insert(stream.name.clone(), json!({ "mappings": mappings }));
    }
    Json(Value::Object(out)).into_response()
}

/// GET/POST /{index}/_count — the ES `count` helper. The body may carry a
/// `query` (nothing else: OpenSearch rejects `size`, `sort`, `aggs`, …
/// with a parsing_exception), or `?q=` runs a `query_string`.
pub async fn count(
    State(state): State<AppState>,
    Path(index): Path<String>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
    identity: Option<axum::Extension<crate::auth::Identity>>,
    body: String,
) -> Response {
    run_count(state, &index, params, identity, body).await
}

/// GET/POST /_count: every index.
pub async fn count_all(
    State(state): State<AppState>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
    identity: Option<axum::Extension<crate::auth::Identity>>,
    body: String,
) -> Response {
    run_count(state, "_all", params, identity, body).await
}

async fn run_count(
    state: AppState,
    index: &str,
    params: std::collections::HashMap<String, String>,
    identity: Option<axum::Extension<crate::auth::Identity>>,
    body: String,
) -> Response {
    let Some(service) = state.search.clone() else {
        return es_error(
            StatusCode::BAD_REQUEST,
            "illegal_argument_exception",
            "this node does not run the search role",
        );
    };
    let body_json: Value = if body.trim().is_empty() {
        json!({})
    } else {
        match serde_json::from_str(&body) {
            Ok(v) => v,
            Err(e) => {
                return es_error(
                    StatusCode::BAD_REQUEST,
                    "parse_exception",
                    &format!("invalid count body: {e}"),
                );
            }
        }
    };
    let Some(map) = body_json.as_object() else {
        return es_error(
            StatusCode::BAD_REQUEST,
            "parsing_exception",
            "count body must be an object",
        );
    };
    if let Some(key) = map.keys().find(|k| k.as_str() != "query") {
        return es_error(
            StatusCode::BAD_REQUEST,
            "parsing_exception",
            &format!("request does not support [{key}]"),
        );
    }
    let mut search_body = json!({"size": 0, "track_total_hits": true});
    if let Some(query) = map.get("query") {
        search_body["query"] = query.clone();
    } else if let Some(q) = params.get("q") {
        search_body["query"] = json!({"query_string": {"query": q}});
    }
    let mut resolved = match resolve_indices(&state, index, identity.as_ref()).await {
        Ok(resolved) => resolved,
        Err(response) => return response,
    };
    if let Err(v) = check_readable(&state, &mut resolved, flag(&params, "ignore_unavailable")).await {
        return v.response();
    }
    let Resolved { streams, filters } = resolved;
    let mut request = match SearchRequest::parse(index, &search_body) {
        Ok(request) => request,
        Err(e) => return map_search_error(e),
    };
    request.streams = streams;
    request.stream_filters = filters;
    request.ignore_unavailable = flag(&params, "ignore_unavailable");
    // Exact count, never the 10k lower bound a search reports.
    request.track_total_hits = None;
    match service.search(request).await {
        Ok(response) => {
            let count = response["hits"]["total"]["value"].clone();
            let shards = response["_shards"].clone();
            Json(json!({"count": count, "_shards": shards})).into_response()
        }
        Err(e) => map_search_error(e),
    }
}

/// PUT /{index}/_mapping — add fields to an existing index's mapping
/// (issue #73). OpenSearch semantics: new fields are added, a field that
/// already exists must keep its type (400 otherwise), and the index must
/// exist (404). The body is `{"properties": {...}}`.
pub async fn put_mapping(
    State(state): State<AppState>,
    Path(index): Path<String>,
    body: String,
) -> Response {
    let body_json: Value = match serde_json::from_str(&body) {
        Ok(v) => v,
        Err(e) => {
            return es_error(
                StatusCode::BAD_REQUEST,
                "parse_exception",
                &format!("invalid body: {e}"),
            );
        }
    };
    const MAPPING_CAS_ATTEMPTS: usize = 8;
    for attempt in 0..=MAPPING_CAS_ATTEMPTS {
        let stream = match if attempt == 0 {
            state.metastore.get_stream(&index).await
        } else {
            state.metastore.get_stream_fresh(&index).await
        } {
            Ok(stream) => stream,
            Err(MetastoreError::StreamNotFound(_)) => return index_not_found(&index),
            Err(e) => {
                return es_error(StatusCode::INTERNAL_SERVER_ERROR, "internal_error", &e.to_string());
            }
        };
        if let Some(v) = crate::index_state::IndexState::of(&stream).check(&stream.name, crate::index_state::Op::MetadataWrite) {
            return v.response();
        }
        let existing = rsearch_index::IndexMapping::from_json(&stream.mapping).unwrap_or_default();
        // New fields may use a normalizer the index was created with.
        let incoming = match rsearch_index::IndexMapping::from_mapping_update(&body_json, &existing) {
            Ok(mapping) => mapping,
            Err(e) => return mapping_error(&e),
        };
        // Merge: keep every existing field's declaration, add the new ones.
        // Types are compared normalized (`integer` and `long` are one type
        // here), so re-declaring a field the way it already is is a no-op.
        let mut merged = stream
            .mapping
            .get("properties")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        // A field cannot become an object or the reverse: OpenSearch names
        // the field side of the clash.
        let ancestors = |path: &str| -> Vec<String> {
            path.match_indices('.').map(|(i, _)| path[..i].to_string()).collect()
        };
        let mut new_paths: Vec<&String> = incoming.properties.keys().collect();
        new_paths.extend(incoming.objects.iter());
        for path in new_paths {
            let below = format!("{path}.");
            let clash = if incoming.properties.contains_key(path)
                && (existing.objects.contains(path)
                    || existing.properties.keys().any(|k| k.starts_with(&below)))
            {
                Some(path.clone())
            } else {
                ancestors(path).into_iter().find(|a| existing.properties.contains_key(a))
            };
            if let Some(field) = clash {
                return es_error(
                    StatusCode::BAD_REQUEST,
                    "illegal_argument_exception",
                    &format!("can't merge a non object mapping [{field}] with an object mapping"),
                );
            }
        }
        for (name, def) in &incoming.properties {
            match existing.properties.get(name) {
                Some(current) if current.ty != def.ty => {
                    return es_error(
                        StatusCode::BAD_REQUEST,
                        "illegal_argument_exception",
                        &format!(
                            "mapper [{name}] cannot be changed from type [{}] to [{}]",
                            current.ty.as_str(),
                            def.ty.as_str()
                        ),
                    );
                }
                Some(_) => {}
                None => {
                    // Store the parsed form under its full dotted path, so a
                    // declared multi-field or `ignore_above` added later is
                    // honored like one declared at creation (issue #85), and
                    // a field added inside an object lands beside its
                    // siblings.
                    merged.insert(name.clone(), def_to_json(def));
                }
            }
        }
        for object in &incoming.objects {
            let below = format!("{object}.");
            if !merged.contains_key(object) && !merged.keys().any(|k| k.starts_with(&below)) {
                merged.insert(object.clone(), json!({"type": "object"}));
            }
        }
        // An object declared empty that now has a field beneath it is just
        // an object with children.
        let keys: Vec<String> = merged.keys().cloned().collect();
        merged.retain(|k, v| {
            v.get("type").and_then(Value::as_str) != Some("object")
                || !keys.iter().any(|other| other.starts_with(&format!("{k}.")))
        });
        // A field may not turn into an object (or back) through an update.
        if let Err(e) = rsearch_index::IndexMapping::from_mapping_update(
            &json!({"properties": rsearch_index::nest_properties(&merged)}),
            &existing,
        ) {
            return mapping_error(&e);
        }
        let mut mapping = stream.mapping.clone();
        if !mapping.is_object() {
            mapping = json!({});
        }
        mapping["properties"] = Value::Object(merged);
        // Compare-and-set: a concurrent mapping update on another node makes
        // this one re-read and merge again instead of overwriting it.
        match state
            .metastore
            .update_stream_mapping_if(&index, &stream.mapping, &mapping)
            .await
        {
            Ok(true) => break,
            Ok(false) if attempt < MAPPING_CAS_ATTEMPTS => continue,
            Ok(false) => {
                return es_error(
                    StatusCode::CONFLICT,
                    "concurrent_modification_exception",
                    "the mapping kept changing concurrently; retry",
                );
            }
            Err(MetastoreError::StreamNotFound(_)) => return index_not_found(&index),
            Err(e) => {
                return es_error(StatusCode::INTERNAL_SERVER_ERROR, "internal_error", &e.to_string());
            }
        }
    }
    // This node's search cache sees the new mapping now; other nodes
    // within their 10s stream-cache TTL. Ingest workers re-read the
    // mapping before every flush.
    for service in [&state.search, &state.doc_lookup].into_iter().flatten() {
        service.invalidate_stream(&index);
    }
    Json(json!({"acknowledged": true})).into_response()
}

/// An `IndexMapping` rejection as the ES-shaped error OpenSearch returns
/// for it.
pub(crate) fn mapping_error(error: &rsearch_index::IndexError) -> Response {
    es_error(StatusCode::BAD_REQUEST, mapping_error_type(error), &error.to_string())
}

/// The OpenSearch error type of a rejected mapping.
pub(crate) fn mapping_error_type(error: &rsearch_index::IndexError) -> &'static str {
    match error {
        rsearch_index::IndexError::IllegalArgument(_) => "illegal_argument_exception",
        _ => "mapper_parsing_exception",
    }
}

/// One parsed field declaration rendered back into the ES mapping shape.
fn def_to_json(def: &rsearch_index::FieldDef) -> Value {
    let single = rsearch_index::IndexMapping {
        properties: [("f".to_string(), def.clone())].into_iter().collect(),
        ..Default::default()
    };
    single.to_json()["properties"]["f"].clone()
}

/// Read the stream mode out of a `PUT /{index}` body: ES-shaped
/// `settings.index.mode`, `settings.mode`, or a top-level `mode`.
fn mode_from_body(body: &Value) -> Result<Option<StreamMode>, String> {
    let raw = body
        .pointer("/settings/index/mode")
        .or_else(|| body.pointer("/settings/mode"))
        .or_else(|| body.get("mode"));
    match raw {
        None => Ok(None),
        Some(Value::String(s)) => StreamMode::parse(s)
            .map(Some)
            .ok_or_else(|| format!("unknown index mode '{s}' (expected 'log' or 'document')")),
        Some(other) => Err(format!("index mode must be a string, got {other}")),
    }
}

/// PUT /{index} — create a stream (optionally with `settings.index.mode`)
/// or update its mapping. The mode is fixed once the stream holds data.
pub async fn put_index(
    State(state): State<AppState>,
    Path(index): Path<String>,
    body: String,
) -> Response {
    let body_json: Value = if body.trim().is_empty() {
        json!({})
    } else {
        match serde_json::from_str(&body) {
            Ok(v) => v,
            Err(e) => {
                return es_error(
                    StatusCode::BAD_REQUEST,
                    "parse_exception",
                    &format!("invalid body: {e}"),
                );
            }
        }
    };
    let mode = match mode_from_body(&body_json) {
        Ok(mode) => mode,
        Err(reason) => {
            return es_error(StatusCode::BAD_REQUEST, "illegal_argument_exception", &reason);
        }
    };
    // A new index starts from the matching index templates with the body
    // laid over them, created with its mapping and aliases in one step.
    match state.metastore.get_stream(&index).await {
        Ok(_) => {}
        Err(MetastoreError::StreamNotFound(_)) => {
            let plan = match crate::template_api::plan_create(&state, &index, &body_json, mode).await {
                Ok(plan) => plan,
                Err(response) => return *response,
            };
            match state
                .metastore
                .create_index(&index, plan.mode, plan.mapping, plan.aliases, plan.settings)
                .await
            {
                Ok((_, true)) => {
                    // This node's glob expansion sees the new index at once.
                    *state.stream_names.lock().unwrap() = None;
                    return Json(json!({
                        "acknowledged": true,
                        "shards_acknowledged": true,
                        "index": index,
                    }))
                    .into_response();
                }
                // Created concurrently: update it as an existing index.
                Ok((_, false)) => {}
                Err(e) => return put_index_error(&index, e),
            }
        }
        Err(e) => return put_index_error(&index, e),
    }
    // An existing index: validate before storing, and store the canonical
    // form: the mapping with its `normalizer` chains resolved from
    // `settings.analysis`, so every split carries the analysis it was
    // written with (issue #85).
    let mapping = match body_json.get("mappings") {
        Some(mappings) => {
            match rsearch_index::IndexMapping::from_request(mappings, body_json.get("settings")) {
                Ok(parsed) => Some(parsed.to_json()),
                Err(e) => return mapping_error(&e),
            }
        }
        None => None,
    };
    let alias_actions: Vec<rsearch_metastore::AliasAction> = match body_json.get("aliases") {
        None => Vec::new(),
        Some(aliases) => match crate::alias_api::parse_alias_map(aliases) {
            Ok(map) => map
                .into_iter()
                .map(|(alias, props)| rsearch_metastore::AliasAction::Add {
                    indices: vec![index.clone()],
                    aliases: vec![alias],
                    props,
                })
                .collect(),
            Err(response) => return *response,
        },
    };
    let result = async {
        let record = match mode {
            Some(mode) => state.metastore.ensure_stream_with_mode(&index, mode).await?,
            None => state.metastore.ensure_stream(&index).await?,
        };
        if let Some(mode) = mode
            && record.mode() != mode
        {
            // Existing stream with a different mode: allowed only while it
            // is still empty (e.g. auto-created by a first _bulk).
            state.metastore.set_stream_mode(&index, mode).await?;
            // This node's caches see the change now; other nodes within
            // their 10s TTLs (a mode can only change while the stream is
            // empty, so nothing written in that window is affected yet).
            if let Some(pipeline) = &state.pipeline {
                pipeline.forget_stream(&index);
            }
            for service in [&state.search, &state.doc_lookup].into_iter().flatten() {
                service.invalidate_stream(&index);
            }
        }
        if let Some(mapping) = &mapping {
            state.metastore.update_stream_mapping(&index, mapping).await?;
        }
        if !alias_actions.is_empty() {
            state.metastore.alias_actions(alias_actions).await?;
        }
        // This node's glob expansion sees the new index at once.
        *state.stream_names.lock().unwrap() = None;
        Ok::<_, MetastoreError>(())
    }
    .await;
    match result {
        Ok(()) => Json(json!({
            "acknowledged": true,
            "shards_acknowledged": true,
            "index": index,
        }))
        .into_response(),
        Err(e) => put_index_error(&index, e),
    }
}

fn put_index_error(index: &str, e: MetastoreError) -> Response {
    match e {
        MetastoreError::StreamModeFixed(_) => es_error(
            StatusCode::CONFLICT,
            "illegal_argument_exception",
            &format!("index [{index}] already holds data; its mode cannot be changed"),
        ),
        e @ MetastoreError::IndexNameIsAlias(_) => es_error_with(
            StatusCode::BAD_REQUEST,
            "invalid_index_name_exception",
            &e.to_string(),
            json!({"index": index, "index_uuid": "_na_"}),
        ),
        e @ (MetastoreError::InvalidAliasName(_)
        | MetastoreError::MultipleWriteIndices { .. }
        | MetastoreError::Invalid(_)) => crate::alias_api::alias_error(e),
        e => es_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal_error",
            &e.to_string(),
        ),
    }
}

/// DELETE /{index} — delete one or more indices (issue #71). The path is
/// an index expression: a name, a comma-separated list, or globs. As in
/// OpenSearch a named index that does not exist is a 404 and a glob that
/// matches nothing is acknowledged; unlike OpenSearch's default, `_all`
/// and a bare `*` are refused (`action.destructive_requires_name`).
///
/// Deletion is immediate for readers and writers — the stream's splits
/// leave the published set and the name is free to re-create at once —
/// while storage is reclaimed by the control leader's GC after its grace
/// period. Documents still buffered on an ingest node when the index is
/// deleted are flushed into the re-created index (or re-create it), the
/// way a `_bulk` to a missing index always has.
pub async fn delete_index(
    State(state): State<AppState>,
    Path(index): Path<String>,
    identity: Option<axum::Extension<crate::auth::Identity>>,
) -> Response {
    let expression = index.trim();
    if expression.is_empty() || expression == "_all" || expression.split(',').any(|p| p.trim() == "*") {
        return es_error(
            StatusCode::BAD_REQUEST,
            "illegal_argument_exception",
            "Wildcard expressions or all indices are not allowed",
        );
    }
    let names = match state.metastore.list_streams().await {
        Ok(streams) => streams.into_iter().map(|s| s.name).collect::<Vec<_>>(),
        Err(e) => {
            return es_error(StatusCode::INTERNAL_SERVER_ERROR, "internal_error", &e.to_string());
        }
    };
    let aliases = match state.cached_aliases().await {
        Ok(aliases) => aliases,
        Err(e) => {
            return es_error(StatusCode::INTERNAL_SERVER_ERROR, "internal_error", &e.to_string());
        }
    };
    let mut targets: Vec<String> = Vec::new();
    for part in expression.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        if aliases.get(part).is_some() {
            return es_error(
                StatusCode::BAD_REQUEST,
                "illegal_argument_exception",
                &format!(
                    "The provided expression [{part}] matches an alias, specify the corresponding \
                     concrete indices instead."
                ),
            );
        }
        if part.contains('*') {
            targets.extend(
                names
                    .iter()
                    .filter(|n| crate::auth::stream_glob_matches(part, n))
                    .cloned(),
            );
        } else if names.iter().any(|n| n == part) {
            targets.push(part.to_string());
        } else {
            return index_not_found(part);
        }
    }
    targets.sort();
    targets.dedup();
    // A glob or list must stay inside the caller's stream scope: the
    // middleware matched the raw expression, not what it expands to.
    if let Some(axum::Extension(identity)) = &identity
        && !identity.is_admin
        && let Some(outside) = targets.iter().find(|t| !identity.allows_stream(t))
    {
        return es_error(
            StatusCode::FORBIDDEN,
            "security_exception",
            &format!(
                "identity '{}' is not permitted to delete index [{outside}]",
                identity.name
            ),
        );
    }
    match state.cached_catalog().await {
        Ok(catalog) => {
            if let Some(v) = catalog.check(&targets, crate::index_state::Op::DeleteIndex) {
                return v.response();
            }
        }
        Err(e) => return es_error(StatusCode::INTERNAL_SERVER_ERROR, "internal_error", &e.to_string()),
    }
    for target in &targets {
        match state.metastore.retire_stream(target).await {
            // Raced with another delete of the same name: already gone.
            Ok(_) | Err(MetastoreError::StreamNotFound(_)) => {}
            Err(e) => {
                return es_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "internal_error",
                    &e.to_string(),
                );
            }
        }
        forget_deleted_index(&state, target).await;
    }
    *state.stream_names.lock().unwrap() = None;
    Json(json!({"acknowledged": true})).into_response()
}

/// After an index was deleted (DELETE /{index}, or a `remove_index` alias
/// action): this node forgets the stream now; peers within their 10s
/// stream-cache TTLs (their queries see no published splits meanwhile,
/// and their ingest workers rebind at the next flush).
pub(crate) async fn forget_deleted_index(state: &AppState, index: &str) {
    if let Some(pipeline) = &state.pipeline {
        pipeline.forget_stream(index);
    }
    for service in [&state.search, &state.doc_lookup].into_iter().flatten() {
        service.invalidate_stream(index);
    }
    state.label_fields.lock().unwrap().remove(index);
    state.audit("delete_index", index, "").await;
}

/// The indices a single-target read names: an alias's indices, or the
/// name itself.
async fn concrete_indices(state: &AppState, name: &str) -> Result<Vec<String>, crate::alias_api::Reject> {
    let aliases = state
        .cached_aliases()
        .await
        .map_err(|e| Box::new(es_error(StatusCode::INTERNAL_SERVER_ERROR, "internal_error", &e.to_string())))?;
    Ok(match aliases.get(name) {
        Some(records) => records.iter().map(|r| r.index.clone()).collect(),
        None => vec![name.to_string()],
    })
}

/// ES-shaped mappings block for a stream: the declared properties, the
/// always-present `@timestamp`, and every unmapped field its published
/// splits hold, reported the way OpenSearch's dynamic mapping would
/// have typed it (issue #76): a string is `text` with a `keyword`
/// sub-field (`ignore_above` 256), an integer `long`, a fraction
/// `float`, a boolean `boolean`. Nested paths become nested
/// `properties`.
async fn mappings_json(state: &AppState, stream: &rsearch_metastore::StreamRecord) -> Value {
    // Declared properties are stored flat (dotted paths); OpenSearch
    // reports them as nested objects.
    let mut properties = match stream.mapping.get("properties").and_then(Value::as_object) {
        Some(flat) => Value::Object(rsearch_index::nest_properties(flat)),
        None => json!({}),
    };
    let dynamic = match state.metastore.stream_dynamic_fields(stream.id).await {
        Ok(fields) => fields,
        Err(e) => {
            tracing::warn!(stream = %stream.name, error = %e, "dynamic field inventory unavailable");
            Default::default()
        }
    };
    for (path, types) in dynamic {
        let spec = dynamic_field_spec(&types);
        insert_dynamic_property(&mut properties, &path, spec);
    }
    // The timestamp field is always present and always a date.
    properties["@timestamp"] = json!({"type": "date"});
    json!({"properties": properties})
}

/// The mapping entry OpenSearch reports for a dynamic field seen with
/// these value types. A path seen as both a string and a number reports
/// as text: OpenSearch keeps whichever it saw first, and text is the
/// only view that accepts every value.
fn dynamic_field_spec(types: &[String]) -> Value {
    let has = |t: &str| types.iter().any(|x| x == t);
    if has("string") {
        json!({
            "type": "text",
            "fields": {
                "keyword": {"type": "keyword", "ignore_above": rsearch_index::KEYWORD_IGNORE_ABOVE}
            }
        })
    } else if has("double") {
        json!({"type": "float"})
    } else if has("long") {
        json!({"type": "long"})
    } else if has("boolean") {
        json!({"type": "boolean"})
    } else {
        json!({"type": "date"})
    }
}

/// Place `spec` at `path` inside a `properties` object, creating object
/// levels for `a.b.c` paths. A `\.` in the path is a literal dot in one
/// key (rSearch does not expand dots), kept as part of the name. A
/// declared property is never overwritten: the mapped field wins, and a
/// dynamic path beneath a mapped scalar is dropped.
fn insert_dynamic_property(properties: &mut Value, path: &str, spec: Value) {
    let mut segments: Vec<String> = Vec::new();
    let mut current = String::new();
    let mut chars = path.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\\' if chars.peek() == Some(&'.') => {
                current.push('.');
                chars.next();
            }
            '.' => segments.push(std::mem::take(&mut current)),
            other => current.push(other),
        }
    }
    segments.push(current);
    let Some((last, parents)) = segments.split_last() else { return };
    let mut node = properties;
    for parent in parents {
        let Some(map) = node.as_object_mut() else { return };
        let entry = map
            .entry(parent.clone())
            .or_insert_with(|| json!({"properties": {}}));
        if !entry.is_object()
            || entry.get("type").is_some_and(|t| t.as_str() != Some("object"))
        {
            // A mapped scalar field sits where an object would go.
            return;
        }
        if let Some(obj) = entry.as_object_mut() {
            obj.remove("type");
        }
        if entry.get("properties").is_none() {
            entry["properties"] = json!({});
        }
        node = &mut entry["properties"];
    }
    if let Some(map) = node.as_object_mut()
        && !map.contains_key(last)
    {
        map.insert(last.clone(), spec);
    }
}

/// GET /{index} — aliases, settings and mappings (what stock clients call
/// to discover an index). An alias: each of its indices.
pub async fn get_index(State(state): State<AppState>, Path(index): Path<String>) -> Response {
    let names = match concrete_indices(&state, &index).await {
        Ok(names) => names,
        Err(response) => return *response,
    };
    let aliases = match state.cached_aliases().await {
        Ok(aliases) => aliases,
        Err(e) => return es_error(StatusCode::INTERNAL_SERVER_ERROR, "internal_error", &e.to_string()),
    };
    let mut out = serde_json::Map::new();
    for name in names {
        match state.metastore.get_stream(&name).await {
            Ok(stream) => {
                if let Some(v) = crate::index_state::IndexState::of(&stream).check(&name, crate::index_state::Op::MetadataRead) {
                    return v.response();
                }
                let mappings = mappings_json(&state, &stream).await;
                out.insert(
                    name.clone(),
                    json!({
                        "aliases": crate::alias_api::index_aliases_json(&aliases, &name),
                        "mappings": mappings,
                        "settings": crate::index_settings::render(
                            &stream,
                            &crate::index_settings::RenderOptions {
                                refresh_secs: state.default_refresh_secs,
                                ..Default::default()
                            },
                        )
                        .map(|v| v["settings"].clone())
                        .unwrap_or_default(),
                    }),
                );
            }
            Err(MetastoreError::StreamNotFound(_)) => return index_not_found(&index),
            Err(e) => return es_error(StatusCode::INTERNAL_SERVER_ERROR, "internal_error", &e.to_string()),
        }
    }
    Json(Value::Object(out)).into_response()
}

/// HEAD /{index} — 200 if the index (or an alias of that name) exists,
/// 404 otherwise.
pub async fn head_index(State(state): State<AppState>, Path(index): Path<String>) -> Response {
    match state.cached_aliases().await {
        Ok(aliases) if aliases.get(&index).is_some() => return StatusCode::OK.into_response(),
        Ok(_) => {}
        Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
    match state.metastore.get_stream(&index).await {
        Ok(_) => StatusCode::OK.into_response(),
        Err(MetastoreError::StreamNotFound(_)) => StatusCode::NOT_FOUND.into_response(),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

/// PUT /metrics: `/metrics` is routed for the Prometheus scrape, so the
/// index of that name needs its own entry points.
pub async fn put_metrics_index(state: State<AppState>, body: String) -> Response {
    put_index(state, Path("metrics".to_string()), body).await
}

/// HEAD /metrics (see [`put_metrics_index`]).
pub async fn head_metrics_index(state: State<AppState>) -> Response {
    head_index(state, Path("metrics".to_string())).await
}

/// DELETE /metrics (see [`put_metrics_index`]).
pub async fn delete_metrics_index(
    state: State<AppState>,
    identity: Option<axum::Extension<crate::auth::Identity>>,
) -> Response {
    delete_index(state, Path("metrics".to_string()), identity).await
}

pub(crate) fn index_not_found(index: &str) -> Response {
    es_error_with(
        StatusCode::NOT_FOUND,
        "index_not_found_exception",
        &format!("no such index [{index}]"),
        json!({
            "index": index,
            "index_uuid": "_na_",
            "resource.id": index,
            "resource.type": "index_or_alias",
        }),
    )
}

/// GET / — the version handshake clients and shippers probe.
pub async fn root(State(state): State<AppState>) -> Json<Value> {
    Json(json!({
        "name": state.node_id,
        "cluster_name": state.cluster_name,
        "cluster_uuid": "rsearch",
        "version": {
            // Report ES 7.17 so ES clients, Vector, Fluent Bit, and
            // Grafana (which requires >= 7.16) take their 7.x code paths.
            "number": "7.17.0",
            "build_flavor": "default",
            "build_type": "tar",
            // Present in every 7.x/OpenSearch answer; OpenSearch Benchmark
            // fails without `build_hash`. rSearch's own commit and date.
            "build_hash": env!("RSEARCH_BUILD_HASH"),
            "build_date": env!("RSEARCH_BUILD_DATE"),
            "build_snapshot": false,
            "rsearch_version": env!("CARGO_PKG_VERSION"),
            "lucene_version": "8.11.1",
            "minimum_wire_compatibility_version": "6.8.0",
            "minimum_index_compatibility_version": "6.0.0",
        },
        "tagline": "You Know, for Search",
    }))
}

fn map_search_error(err: SearchError) -> Response {
    let (status, error_type, reason) = search_error_parts(&err);
    es_error(status, error_type, &reason)
}

/// Status, OpenSearch error type and reason for a search failure.
fn search_error_parts(err: &SearchError) -> (StatusCode, &'static str, String) {
    match err {
        SearchError::BadRequest(reason) => {
            (StatusCode::BAD_REQUEST, "illegal_argument_exception", reason.clone())
        }
        SearchError::Metastore(MetastoreError::StreamNotFound(name)) => (
            StatusCode::NOT_FOUND,
            "index_not_found_exception",
            format!("no such index [{name}]"),
        ),
        other => (StatusCode::INTERNAL_SERVER_ERROR, "internal_error", other.to_string()),
    }
}

pub(crate) fn es_error(status: StatusCode, error_type: &str, reason: &str) -> Response {
    es_error_with(status, error_type, reason, json!({}))
}

/// [`es_error`] with OpenSearch's extra error metadata (`index`,
/// `resource.id`, ...) on both the error and its root cause.
pub(crate) fn es_error_with(status: StatusCode, error_type: &str, reason: &str, extra: Value) -> Response {
    let mut cause = json!({"type": error_type, "reason": reason});
    if let (Some(cause), Some(extra)) = (cause.as_object_mut(), extra.as_object()) {
        cause.extend(extra.clone());
    }
    let mut error = cause.clone();
    error["root_cause"] = json!([cause]);
    (status, Json(json!({"error": error, "status": status.as_u16()}))).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keep_alive_parses_es_time_values() {
        for (input, secs) in [("1m", 60.0), ("30s", 30.0), ("2h", 7200.0), ("500ms", 0.5), ("1d", 86_400.0)] {
            assert_eq!(parse_keep_alive(input).ok(), Some(secs), "{input}");
        }
        for bad in ["1x", "m", "", "abc", "2d"] {
            assert!(parse_keep_alive(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn scroll_ids_are_uuid_simple() {
        assert!(valid_scroll_id(&uuid::Uuid::new_v4().simple().to_string()));
        assert!(!valid_scroll_id("bogus"));
        assert!(!valid_scroll_id(""));
    }

    #[test]
    fn dynamic_fields_render_like_opensearch() {
        let s = |types: &[&str]| dynamic_field_spec(&types.iter().map(|t| t.to_string()).collect::<Vec<_>>());
        assert_eq!(
            s(&["string"]),
            json!({"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 256}}})
        );
        assert_eq!(s(&["long"]), json!({"type": "long"}));
        assert_eq!(s(&["double", "long"]), json!({"type": "float"}));
        assert_eq!(s(&["boolean"]), json!({"type": "boolean"}));
        // A path seen as string and number is text.
        assert_eq!(s(&["long", "string"])["type"], json!("text"));

        let mut props = json!({"age": {"type": "long"}, "meta": {"type": "keyword"}});
        insert_dynamic_property(&mut props, "role", json!({"type": "text"}));
        insert_dynamic_property(&mut props, "ctx.job", json!({"type": "text"}));
        insert_dynamic_property(&mut props, "ctx.tries", json!({"type": "long"}));
        insert_dynamic_property(&mut props, "log\\.level", json!({"type": "text"}));
        // Declared properties win; a path beneath a mapped scalar is dropped.
        insert_dynamic_property(&mut props, "age", json!({"type": "text"}));
        insert_dynamic_property(&mut props, "meta.x", json!({"type": "text"}));
        assert_eq!(
            props,
            json!({
                "age": {"type": "long"},
                "meta": {"type": "keyword"},
                "role": {"type": "text"},
                "ctx": {"properties": {"job": {"type": "text"}, "tries": {"type": "long"}}},
                "log.level": {"type": "text"},
            })
        );
    }
}
