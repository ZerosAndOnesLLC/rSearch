//! Cluster and index admin endpoints OpenSearch clients (and OpenSearch
//! Benchmark) call around a workload: `_cluster/health/{index}` with its
//! waits, `_nodes` info and stats, index `_stats`, and `_forcemerge`.
//!
//! rSearch has no shards: an index reports as one primary with no
//! replicas, so its health is the cluster's.

use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, Instant};

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::{Value, json};

use crate::search_api::{es_error, index_not_found};
use crate::state::AppState;

/// Nodes whose heartbeat is older than this are not reported (the same
/// liveness window `_cluster/health` counts with).
const LIVE_SECS: f64 = 30.0;

fn internal(e: impl std::fmt::Display) -> Response {
    es_error(StatusCode::INTERNAL_SERVER_ERROR, "internal_error", &e.to_string())
}

// ---- _cluster/health ----

/// `_cluster/health` query parameters rSearch honors.
#[derive(serde::Deserialize, Default)]
pub struct HealthParams {
    wait_for_status: Option<String>,
    wait_for_nodes: Option<String>,
    timeout: Option<String>,
}

fn status_rank(status: &str) -> u8 {
    match status {
        "green" => 2,
        "yellow" => 1,
        _ => 0,
    }
}

/// Whether `count` live nodes satisfy a `wait_for_nodes` expression
/// (`N`, `>=N`, `>N`, `<=N`, `<N`, `ge(N)` style forms included).
fn nodes_satisfied(expr: &str, count: i64) -> bool {
    let expr = expr.trim();
    let (op, num) = if let Some(n) = expr.strip_prefix(">=").or_else(|| {
        expr.strip_prefix("ge(").and_then(|r| r.strip_suffix(')'))
    }) {
        (">=", n)
    } else if let Some(n) = expr.strip_prefix("<=").or_else(|| {
        expr.strip_prefix("le(").and_then(|r| r.strip_suffix(')'))
    }) {
        ("<=", n)
    } else if let Some(n) = expr.strip_prefix('>').or_else(|| {
        expr.strip_prefix("gt(").and_then(|r| r.strip_suffix(')'))
    }) {
        (">", n)
    } else if let Some(n) = expr.strip_prefix('<').or_else(|| {
        expr.strip_prefix("lt(").and_then(|r| r.strip_suffix(')'))
    }) {
        ("<", n)
    } else {
        ("=", expr)
    };
    let Ok(n) = num.trim().parse::<i64>() else { return false };
    match op {
        ">=" => count >= n,
        "<=" => count <= n,
        ">" => count > n,
        "<" => count < n,
        _ => count == n,
    }
}

/// One health snapshot: the cluster status, live node count, and — for an
/// index-level request — how many target indices exist (None: missing).
async fn health_snapshot(state: &AppState, index: Option<&str>) -> Result<(Value, Option<usize>), Response> {
    let nodes = state
        .metastore
        .live_nodes(LIVE_SECS)
        .await
        .map(|n| n.len() as i64)
        .unwrap_or(1)
        .max(1);
    // red: no metastore quorum/leader or this replica can't serve reads;
    // yellow: restore safe mode, or a member far behind the leader.
    let m = state.metastore.metastore_metrics();
    let safe_mode = state.metastore.safe_mode().await.unwrap_or(false);
    let mut status = if !m.has_leader || !m.ready {
        "red"
    } else if safe_mode || m.max_follower_lag > 10_000 {
        "yellow"
    } else {
        "green"
    };
    let found = match index {
        None => None,
        Some(expression) => {
            let streams = state.metastore.list_streams().await.map_err(internal)?;
            let aliases = state.cached_aliases().await.map_err(internal)?;
            match crate::refresh_api::resolve_targets(&streams, &aliases, expression, true) {
                Ok(targets) => Some(targets.len()),
                // A missing index is red until it is created, as in OpenSearch.
                Err(_) => {
                    status = "red";
                    None
                }
            }
        }
    };
    let shards = match index {
        Some(_) => found.unwrap_or(0) as i64,
        None => 0,
    };
    Ok((
        json!({
            "cluster_name": state.cluster_name,
            "status": status,
            "timed_out": false,
            "number_of_nodes": nodes,
            "number_of_data_nodes": nodes,
            "discovered_master": m.has_leader,
            "discovered_cluster_manager": m.has_leader,
            "active_primary_shards": shards,
            "active_shards": shards,
            "relocating_shards": 0,
            "initializing_shards": 0,
            "unassigned_shards": 0,
            "delayed_unassigned_shards": 0,
            "number_of_pending_tasks": 0,
            "number_of_in_flight_fetch": 0,
            "task_max_waiting_in_queue_millis": 0,
            "active_shards_percent_as_number": 100.0,
        }),
        found,
    ))
}

/// Health, waiting (up to `timeout`, default 30s as in OpenSearch) for
/// the requested index to exist, `wait_for_status` and `wait_for_nodes`.
/// A wait that runs out answers 408 with `timed_out: true`.
async fn health(state: &AppState, index: Option<&str>, params: &HealthParams) -> Response {
    let wanted = match params.wait_for_status.as_deref() {
        None | Some("") => None,
        Some(s @ ("green" | "yellow" | "red")) => Some(status_rank(s)),
        Some(other) => {
            return es_error(
                StatusCode::BAD_REQUEST,
                "illegal_argument_exception",
                &format!("unknown cluster health status [{other}]"),
            );
        }
    };
    let timeout = match params.timeout.as_deref() {
        None | Some("") => Duration::from_secs(30),
        Some(raw) => match rsearch_common::time_value::parse_time_value(raw) {
            Some(Some(d)) => d,
            Some(None) => Duration::ZERO,
            None => {
                return es_error(
                    StatusCode::BAD_REQUEST,
                    "illegal_argument_exception",
                    &format!("failed to parse setting [timeout] with value [{raw}] as a time value"),
                );
            }
        },
    };
    let deadline = Instant::now() + timeout;
    loop {
        let (mut body, found) = match health_snapshot(state, index).await {
            Ok(snapshot) => snapshot,
            Err(response) => return response,
        };
        let status = body["status"].as_str().unwrap_or("red").to_string();
        let nodes = body["number_of_nodes"].as_i64().unwrap_or(0);
        let index_ok = index.is_none() || found.is_some();
        let status_ok = wanted.is_none_or(|w| status_rank(&status) >= w);
        let nodes_ok = params.wait_for_nodes.as_deref().is_none_or(|e| e.is_empty() || nodes_satisfied(e, nodes));
        if index_ok && status_ok && nodes_ok {
            return Json(body).into_response();
        }
        if Instant::now() >= deadline {
            body["timed_out"] = Value::Bool(true);
            return (StatusCode::REQUEST_TIMEOUT, Json(body)).into_response();
        }
        tokio::time::sleep(Duration::from_millis(250).min(deadline - Instant::now())).await;
    }
}

/// GET /_cluster/health
pub async fn cluster_health(State(state): State<AppState>, Query(params): Query<HealthParams>) -> Response {
    health(&state, None, &params).await
}

/// GET /_cluster/health/{index}
pub async fn index_health(
    State(state): State<AppState>,
    Path(index): Path<String>,
    Query(params): Query<HealthParams>,
) -> Response {
    health(&state, Some(&index), &params).await
}

// ---- _nodes ----

/// OpenSearch role names for rSearch's roles: the control role runs the
/// cluster manager, search nodes serve data, ingest nodes ingest.
fn opensearch_roles(roles: &[String]) -> Vec<&'static str> {
    let mut out: Vec<&'static str> = roles
        .iter()
        .filter_map(|r| match r.as_str() {
            "control" => Some("cluster_manager"),
            "search" => Some("data"),
            "ingest" => Some("ingest"),
            _ => None,
        })
        .collect();
    out.sort_unstable();
    out.dedup();
    out
}

/// `host:port` of an advertised URL (`http://10.0.0.5:9200/` -> `10.0.0.5:9200`).
fn host_port(address: Option<&str>) -> String {
    let raw = address.unwrap_or_default();
    let raw = raw.split_once("://").map_or(raw, |(_, rest)| rest);
    raw.split('/').next().unwrap_or_default().to_string()
}

/// The host part of `host:port` (IPv6 brackets stripped).
fn host_of(host_port: &str) -> String {
    let host = match host_port.rsplit_once(':') {
        Some((host, port)) if port.chars().all(|c| c.is_ascii_digit()) => host,
        _ => host_port,
    };
    host.trim_matches(['[', ']']).to_string()
}

/// Whether a node matches a `_nodes/{node_id}` selector.
fn node_selected(selector: &str, node_id: &str, local_id: &str) -> bool {
    selector.split(',').map(str::trim).any(|s| match s {
        "_all" | "*" | "" => true,
        "_local" => node_id == local_id,
        other => crate::auth::stream_glob_matches(other, node_id),
    })
}

/// Metric names `_nodes` info and stats accept in a path segment: a
/// segment made only of these selects metrics, not nodes.
const NODE_METRICS: &[&str] = &[
    "_all", "settings", "os", "process", "jvm", "thread_pool", "transport", "http", "plugins",
    "ingest", "aggregations", "indices", "search_pipelines", "fs", "breakers", "script",
    "discovery", "adaptive_selection", "indexing_pressure",
];

fn is_metric_list(segment: &str) -> bool {
    segment
        .split(',')
        .map(str::trim)
        .all(|m| NODE_METRICS.contains(&m))
}

/// Every `/_nodes...` form: `stats` anywhere selects stats, a leading
/// segment that is not a metric list selects nodes.
async fn nodes(state: AppState, segments: Vec<String>) -> Response {
    let stats = segments.iter().any(|s| s == "stats");
    let selector = segments
        .first()
        .filter(|s| s.as_str() != "stats" && !is_metric_list(s))
        .cloned()
        .unwrap_or_else(|| "_all".to_string());
    let records = match state.metastore.list_nodes().await {
        Ok(records) => records,
        Err(e) => return internal(e),
    };
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or_default();
    let mut nodes = serde_json::Map::new();
    for record in records.iter().filter(|r| r.heartbeat_age_secs < LIVE_SECS) {
        if !node_selected(&selector, &record.id, &state.node_id) {
            continue;
        }
        let address = host_port(record.address.as_deref());
        let host = host_of(&address);
        let mut node = json!({
            "name": record.id,
            "transport_address": address,
            "host": host,
            "ip": host,
            "roles": opensearch_roles(&record.roles),
            "attributes": {"rsearch_roles": record.roles.join(",")},
        });
        if stats {
            node["timestamp"] = json!(now_ms);
            // rSearch runs no JVM: no collectors, no pools. The block is
            // present because OpenSearch clients (OpenSearch Benchmark's
            // GC summary) index into it unconditionally.
            node["jvm"] = json!({"gc": {"collectors": {}}, "mem": {"pools": {}}});
        } else {
            node["version"] = json!("7.17.0");
            node["rsearch_version"] = json!(env!("CARGO_PKG_VERSION"));
            node["build_type"] = json!("tar");
            node["build_hash"] = json!(env!("RSEARCH_BUILD_HASH"));
            node["http"] = json!({"publish_address": address, "bound_address": [address]});
            node["plugins"] = json!([]);
            node["modules"] = json!([]);
        }
        nodes.insert(record.id.clone(), node);
    }
    let total = nodes.len();
    Json(json!({
        "_nodes": {"total": total, "successful": total, "failed": 0},
        "cluster_name": state.cluster_name,
        "nodes": nodes,
    }))
    .into_response()
}

/// GET /_nodes
pub async fn nodes_root(State(state): State<AppState>) -> Response {
    nodes(state, Vec::new()).await
}

/// GET /_nodes/{a}
pub async fn nodes_1(State(state): State<AppState>, Path(a): Path<String>) -> Response {
    nodes(state, vec![a]).await
}

/// GET /_nodes/{a}/{b}
pub async fn nodes_2(State(state): State<AppState>, Path((a, b)): Path<(String, String)>) -> Response {
    nodes(state, vec![a, b]).await
}

/// GET /_nodes/{a}/{b}/{c}
pub async fn nodes_3(
    State(state): State<AppState>,
    Path((a, b, c)): Path<(String, String, String)>,
) -> Response {
    nodes(state, vec![a, b, c]).await
}

// ---- _stats ----

/// The per-index stats block OpenSearch reports under `primaries` and
/// `total` (identical here: no replicas).
fn index_stats_block(docs: i64, bytes: i64, splits: i64, merging: u64) -> Value {
    json!({
        "docs": {"count": docs, "deleted": 0},
        "store": {"size_in_bytes": bytes, "reserved_in_bytes": 0},
        "segments": {"count": splits},
        "merges": {
            "current": merging,
            "current_docs": 0,
            "current_size_in_bytes": 0,
            "total": 0,
            "total_time_in_millis": 0,
            "total_docs": 0,
            "total_size_in_bytes": 0,
        },
    })
}

/// `_stats` query parameters rSearch honors.
#[derive(serde::Deserialize, Default)]
pub struct StatsParams {
    level: Option<String>,
}

/// `_stats` over the indices an expression names: per index and summed
/// under `_all`; `level=shards` adds each index's one primary "shard".
/// A missing concrete index is a 404.
async fn stats(state: AppState, expression: &str, params: StatsParams) -> Response {
    let streams = match state.metastore.list_streams().await {
        Ok(streams) => streams,
        Err(e) => return internal(e),
    };
    let aliases = match state.cached_aliases().await {
        Ok(aliases) => aliases,
        Err(e) => return internal(e),
    };
    let targets = match crate::refresh_api::resolve_targets(&streams, &aliases, expression, false) {
        Ok(targets) => targets,
        Err(missing) => return index_not_found(&missing),
    };
    let rollups: HashMap<String, rsearch_metastore::StreamStats> = match state.metastore.stream_stats().await {
        Ok(stats) => stats.into_iter().map(|s| (s.name.clone(), s)).collect(),
        Err(e) => return internal(e),
    };
    let merging: BTreeMap<String, u64> = state
        .control
        .as_ref()
        .map(|c| c.merges_running.lock().unwrap().clone())
        .unwrap_or_default();
    let (mut docs, mut bytes, mut splits, mut merges) = (0i64, 0i64, 0i64, 0u64);
    let mut indices = serde_json::Map::new();
    for target in &targets {
        let (d, b, s) = rollups
            .get(&target.name)
            .map_or((0, 0, 0), |r| (r.doc_count, r.size_bytes, r.split_count));
        let m = merging.get(&target.name).copied().unwrap_or(0);
        docs += d;
        bytes += b;
        splits += s;
        merges += m;
        let block = index_stats_block(d, b, s, m);
        let mut entry = json!({"uuid": target.id.to_string(), "primaries": block.clone(), "total": block.clone()});
        if params.level.as_deref() == Some("shards") {
            let mut shard = block;
            shard["routing"] = json!({"state": "STARTED", "primary": true, "node": state.node_id});
            entry["shards"] = json!({"0": [shard]});
        }
        indices.insert(target.name.clone(), entry);
    }
    let all = index_stats_block(docs, bytes, splits, merges);
    let shards = targets.len();
    Json(json!({
        "_shards": {"total": shards, "successful": shards, "failed": 0},
        "_all": {"primaries": all.clone(), "total": all},
        "indices": indices,
    }))
    .into_response()
}

/// GET /_stats
pub async fn stats_all(State(state): State<AppState>, Query(params): Query<StatsParams>) -> Response {
    stats(state, "_all", params).await
}

/// GET /_stats/{metric}
pub async fn stats_all_metric(
    State(state): State<AppState>,
    Path(_metric): Path<String>,
    Query(params): Query<StatsParams>,
) -> Response {
    stats(state, "_all", params).await
}

/// GET /{index}/_stats
pub async fn stats_index(
    State(state): State<AppState>,
    Path(index): Path<String>,
    Query(params): Query<StatsParams>,
) -> Response {
    stats(state, &index, params).await
}

/// GET /{index}/_stats/{metric}
pub async fn stats_index_metric(
    State(state): State<AppState>,
    Path((index, _metric)): Path<(String, String)>,
    Query(params): Query<StatsParams>,
) -> Response {
    stats(state, &index, params).await
}

// ---- _forcemerge ----

/// `_forcemerge`: rSearch merges small splits continuously by policy, so
/// a force merge asks the control loop for a merge pass now (when this
/// node runs it) and answers with OpenSearch's shard summary. A missing
/// concrete index is a 404.
async fn forcemerge(state: AppState, expression: &str) -> Response {
    let streams = match state.metastore.list_streams().await {
        Ok(streams) => streams,
        Err(e) => return internal(e),
    };
    let aliases = match state.cached_aliases().await {
        Ok(aliases) => aliases,
        Err(e) => return internal(e),
    };
    let targets = match crate::refresh_api::resolve_targets(&streams, &aliases, expression, false) {
        Ok(targets) => targets,
        Err(missing) => return index_not_found(&missing),
    };
    if let Some(control) = &state.control {
        control.wake.notify_one();
    }
    let shards = targets.len();
    Json(json!({"_shards": {"total": shards, "successful": shards, "failed": 0}})).into_response()
}

/// POST /_forcemerge
pub async fn forcemerge_all(State(state): State<AppState>) -> Response {
    forcemerge(state, "_all").await
}

/// POST /{index}/_forcemerge
pub async fn forcemerge_index(State(state): State<AppState>, Path(index): Path<String>) -> Response {
    forcemerge(state, &index).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wait_for_nodes_expressions() {
        assert!(nodes_satisfied(">=1", 1));
        assert!(!nodes_satisfied(">=2", 1));
        assert!(nodes_satisfied("ge(1)", 3));
        assert!(nodes_satisfied("3", 3));
        assert!(nodes_satisfied("<4", 3));
        assert!(!nodes_satisfied("lt(3)", 3));
        assert!(!nodes_satisfied("bogus", 3));
    }

    #[test]
    fn node_addresses_and_selectors() {
        assert_eq!(host_port(Some("http://10.0.0.5:9200/")), "10.0.0.5:9200");
        assert_eq!(host_of("10.0.0.5:9200"), "10.0.0.5");
        assert_eq!(host_of("[::1]:9200"), "::1");
        assert_eq!(host_port(None), "");
        assert!(node_selected("_all", "n1", "n2"));
        assert!(node_selected("_local", "n2", "n2"));
        assert!(!node_selected("_local", "n1", "n2"));
        assert!(node_selected("n*", "n1", "x"));
        assert!(is_metric_list("jvm,os"));
        assert!(!is_metric_list("node-1"));
        assert_eq!(
            opensearch_roles(&["ingest".into(), "search".into(), "control".into()]),
            vec!["cluster_manager", "data", "ingest"]
        );
    }
}
