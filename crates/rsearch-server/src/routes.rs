use std::sync::Arc;

use axum::extract::{DefaultBodyLimit, State};
use axum::http::HeaderValue;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{Value, json};

use crate::bulk_api;
use crate::search_api;
use crate::state::AppState;

/// Bulk bodies can be large; cap at 100 MB.
const BULK_BODY_LIMIT: usize = 100 << 20;

pub fn router(state: AppState) -> Router {
    let cors_origin = Arc::new(
        HeaderValue::from_str(&state.cors_allow_origin)
            .unwrap_or_else(|_| HeaderValue::from_static("*")),
    );
    let router = Router::new()
        .route("/", get(search_api::root))
        .route("/health", get(health))
        .route("/_cluster/health", get(cluster_health))
        .route("/_cat/nodes", get(cat_nodes))
        .route("/_rsearch/stats", get(node_stats))
        // GET is the Prometheus scrape; the other methods keep an index
        // named `metrics` usable, as it is on OpenSearch.
        .route(
            "/metrics",
            get(crate::metrics::metrics)
                .put(search_api::put_metrics_index)
                .head(search_api::head_metrics_index)
                .delete(search_api::delete_metrics_index),
        )
        .route(
            "/_bulk",
            post(bulk_api::bulk_root)
                .put(bulk_api::bulk_root)
                .layer(DefaultBodyLimit::max(BULK_BODY_LIMIT)),
        )
        .route(
            "/{index}/_bulk",
            post(bulk_api::bulk_index)
                .put(bulk_api::bulk_index)
                .layer(DefaultBodyLimit::max(BULK_BODY_LIMIT)),
        )
        .route(
            "/{index}/_search",
            post(search_api::search).get(search_api::search),
        )
        .route("/_search", post(search_api::search_all).get(search_api::search_all))
        .route("/_count", post(search_api::count_all).get(search_api::count_all))
        .route("/_msearch", post(search_api::msearch).get(search_api::msearch))
        .route(
            "/{index}/_msearch",
            post(search_api::msearch_index).get(search_api::msearch_index),
        )
        .route("/_mapping", get(search_api::get_all_mappings))
        // Scroll API (#72): continue with POST/GET, free with DELETE.
        .route(
            "/_search/scroll",
            post(search_api::scroll_next)
                .get(search_api::scroll_next)
                .delete(search_api::clear_scroll),
        )
        .route(
            "/_search/scroll/{scroll_id}",
            post(search_api::scroll_next_by_path)
                .get(search_api::scroll_next_by_path)
                .delete(search_api::clear_scroll_by_path),
        )
        // Loki-compatible query API subset (#11): lets Grafana's built-in
        // Loki datasource and Logs Drilldown run against rSearch.
        .route("/ready", get(crate::loki_api::ready))
        .route(
            "/loki/api/v1/query_range",
            get(crate::loki_api::query_range).post(crate::loki_api::query_range),
        )
        .route(
            "/loki/api/v1/query",
            get(crate::loki_api::query_instant).post(crate::loki_api::query_instant),
        )
        .route(
            "/loki/api/v1/labels",
            get(crate::loki_api::labels).post(crate::loki_api::labels),
        )
        .route(
            "/loki/api/v1/label/{name}/values",
            get(crate::loki_api::label_values),
        )
        .route(
            "/loki/api/v1/series",
            get(crate::loki_api::series).post(crate::loki_api::series),
        )
        .route(
            "/loki/api/v1/index/volume",
            get(crate::loki_api::volume).post(crate::loki_api::volume),
        )
        .route(
            "/loki/api/v1/index/volume_range",
            get(crate::loki_api::volume_range).post(crate::loki_api::volume_range),
        )
        .route("/loki/api/v1/tail", get(crate::loki_api::tail))
        // Document APIs (document-mode streams, #34): ES clients reach for
        // these before _bulk.
        .route(
            "/{index}/_doc",
            post(crate::doc_api::post_doc),
        )
        .route(
            "/{index}/_doc/{id}",
            axum::routing::put(crate::doc_api::put_doc)
                .post(crate::doc_api::put_doc)
                .get(crate::doc_api::get_doc)
                .head(crate::doc_api::head_doc)
                .delete(crate::doc_api::delete_doc),
        )
        .route(
            "/{index}/_create/{id}",
            axum::routing::put(crate::doc_api::create_doc).post(crate::doc_api::create_doc),
        )
        .route("/{index}/_update/{id}", post(crate::doc_api::update_doc))
        .route("/{index}/_source/{id}", get(crate::doc_api::get_source))
        .route("/{index}/_delete_by_query", post(crate::doc_api::delete_by_query))
        .route(
            "/{index}/_mapping",
            get(search_api::get_mapping).put(search_api::put_mapping),
        )
        .route(
            "/{index}/_count",
            get(search_api::count).post(search_api::count),
        )
        // _refresh (#80): make buffered writes searchable now.
        .route(
            "/_refresh",
            post(crate::refresh_api::refresh_all).get(crate::refresh_api::refresh_all),
        )
        .route(
            "/{index}/_refresh",
            post(crate::refresh_api::refresh_index).get(crate::refresh_api::refresh_index),
        )
        // Index settings and lifecycle (16.4).
        .route(
            "/_settings",
            get(crate::lifecycle_api::get_all_settings).put(crate::lifecycle_api::put_all_settings),
        )
        .route("/_settings/{name}", get(crate::lifecycle_api::get_all_settings_named))
        .route(
            "/{index}/_settings",
            get(crate::lifecycle_api::get_settings).put(crate::lifecycle_api::put_settings),
        )
        .route("/{index}/_settings/{name}", get(crate::lifecycle_api::get_settings_named))
        .route("/{index}/_setting/{name}", get(crate::lifecycle_api::get_settings_named))
        .route("/{index}/_block/{block}", axum::routing::put(crate::lifecycle_api::put_block))
        .route("/_close", post(crate::lifecycle_api::index_missing))
        .route("/_open", post(crate::lifecycle_api::index_missing))
        .route("/{index}/_close", post(crate::lifecycle_api::close_index))
        .route("/{index}/_open", post(crate::lifecycle_api::open_index))
        .route("/_resolve/index/{name}", get(crate::lifecycle_api::resolve_index))
        .route("/{alias}/_rollover", post(crate::lifecycle_api::rollover))
        .route("/{alias}/_rollover/{new_index}", post(crate::lifecycle_api::rollover_named))
        .route(
            "/{index}",
            axum::routing::put(search_api::put_index)
                .get(search_api::get_index)
                .head(search_api::head_index)
                .delete(search_api::delete_index),
        )
        .route("/_cat/indices", get(crate::admin_api::cat_indices))
        .route("/_cat/aliases", get(crate::alias_api::cat_aliases))
        .route("/_cat/aliases/{name}", get(crate::alias_api::cat_aliases_named))
        // Index templates (16.3). GET also answers HEAD.
        .route("/_cat/templates", get(crate::template_api::cat_templates))
        .route("/_cat/templates/{name}", get(crate::template_api::cat_templates_named))
        .route("/_index_template", get(crate::template_api::get_index_templates))
        .route(
            "/_index_template/{name}",
            get(crate::template_api::get_index_template)
                .put(crate::template_api::put_index_template)
                .post(crate::template_api::put_index_template)
                .delete(crate::template_api::delete_index_template),
        )
        .route("/_index_template/_simulate", post(crate::template_api::simulate_body))
        .route("/_index_template/_simulate/{name}", post(crate::template_api::simulate_named))
        .route(
            "/_index_template/_simulate_index/{name}",
            post(crate::template_api::simulate_index),
        )
        .route("/_component_template", get(crate::template_api::get_component_templates))
        .route(
            "/_component_template/{name}",
            get(crate::template_api::get_component_template)
                .put(crate::template_api::put_component_template)
                .post(crate::template_api::put_component_template)
                .delete(crate::template_api::delete_component_template),
        )
        .route("/_template", get(crate::template_api::get_legacy_templates))
        .route(
            "/_template/{name}",
            get(crate::template_api::get_legacy_template)
                .put(crate::template_api::put_legacy_template)
                .post(crate::template_api::put_legacy_template)
                .delete(crate::template_api::delete_legacy_template),
        )
        // Aliases (16.2). GET also answers HEAD.
        .route(
            "/_alias",
            get(crate::alias_api::get_all_aliases).put(crate::alias_api::put_alias_body),
        )
        .route(
            "/_aliases",
            get(crate::alias_api::get_all_aliases).post(crate::alias_api::post_aliases),
        )
        .route(
            "/_alias/{name}",
            get(crate::alias_api::get_alias_named)
                .put(crate::alias_api::put_alias_named)
                .post(crate::alias_api::put_alias_named),
        )
        .route(
            "/_aliases/{name}",
            axum::routing::put(crate::alias_api::put_alias_named).post(crate::alias_api::put_alias_named),
        )
        .route(
            "/{index}/_alias",
            get(crate::alias_api::get_index_aliases)
                .put(crate::alias_api::put_index_alias_body)
                .post(crate::alias_api::put_index_alias_body),
        )
        .route(
            "/{index}/_aliases",
            axum::routing::put(crate::alias_api::put_index_alias_body)
                .post(crate::alias_api::put_index_alias_body),
        )
        .route(
            "/{index}/_alias/{name}",
            get(crate::alias_api::get_index_alias)
                .put(crate::alias_api::put_index_alias)
                .post(crate::alias_api::put_index_alias)
                .delete(crate::alias_api::delete_index_alias),
        )
        .route(
            "/{index}/_aliases/{name}",
            axum::routing::put(crate::alias_api::put_index_alias)
                .post(crate::alias_api::put_index_alias)
                .delete(crate::alias_api::delete_index_alias),
        )
        .route("/_rsearch/routing_rules", get(crate::admin_api::list_rules))
        .route(
            "/_rsearch/routing_rules/{name}",
            axum::routing::put(crate::admin_api::put_rule)
                .delete(crate::admin_api::delete_rule),
        )
        .route(
            "/_rsearch/streams/{name}/retention",
            axum::routing::put(crate::admin_api::put_retention),
        )
        .route(
            "/_rsearch/nodes/{id}/drain",
            post(crate::admin_api::drain_node).delete(crate::admin_api::undrain_node),
        )
        .route("/_rsearch/cluster/metastore", get(crate::admin_api::metastore_status))
        .route(
            "/_rsearch/cluster/safe_mode",
            get(crate::admin_api::get_safe_mode)
                .post(crate::admin_api::set_safe_mode)
                .delete(crate::admin_api::set_safe_mode),
        )
        .route("/_rsearch/cluster/voters", axum::routing::put(crate::admin_api::put_voters))
        .route(
            "/_rsearch/cluster/voters/{id}",
            post(crate::admin_api::promote_voter).delete(crate::admin_api::demote_voter),
        )
        .route(
            "/_rsearch/cluster/members/{id}",
            axum::routing::delete(crate::admin_api::remove_member),
        )
        .route("/_rsearch/login", post(crate::auth_api::login))
        .route("/_rsearch/alerts", get(crate::alerts_api::list_alerts))
        .route(
            "/_rsearch/alerts/{name}",
            axum::routing::put(crate::alerts_api::put_alert).delete(crate::alerts_api::delete_alert),
        )
        .route(
            "/_rsearch/users",
            get(crate::auth_api::list_users),
        )
        .route(
            "/_rsearch/users/{name}",
            axum::routing::put(crate::auth_api::put_user).delete(crate::auth_api::delete_user),
        )
        .route(
            "/_rsearch/api_keys",
            post(crate::auth_api::create_api_key).get(crate::auth_api::list_api_keys),
        )
        .route(
            "/_rsearch/api_keys/{name}",
            axum::routing::delete(crate::auth_api::delete_api_key),
        )
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            crate::auth::require,
        ))
        // ES 8.x clients refuse to talk without the product header; CORS
        // lets the UI (separate origin) call the API with token auth.
        .layer(axum::middleware::from_fn_with_state(
            cors_origin,
            |axum::extract::State(origin): axum::extract::State<Arc<HeaderValue>>,
             request: axum::extract::Request,
             next: axum::middleware::Next| async move {
                if request.method() == axum::http::Method::OPTIONS {
                    return cors_headers(
                        axum::http::StatusCode::NO_CONTENT.into_response(),
                        &origin,
                    );
                }
                cors_headers(next.run(request).await, &origin)
            },
        ));
    // Peer endpoints authenticate with the cluster token, not user auth,
    // so they merge in outside the middleware stack above.
    let router = if state.internal.is_some() {
        router.merge(crate::internal_api::router())
    } else {
        router
    };
    // Same for the bulk handoff receiver (#19).
    let router = if state.bulk_forward.is_some() {
        router.route(
            "/_rsearch/internal/bulk",
            post(bulk_api::bulk_internal).layer(DefaultBodyLimit::max(BULK_BODY_LIMIT)),
        )
    } else {
        router
    };
    // And the refresh fan-out receiver (#80): only ingest nodes hold
    // buffers, so only they answer.
    let router = if state.refresh_peers.is_some() && state.pipeline.is_some() {
        router.route(
            "/_rsearch/internal/refresh",
            post(crate::refresh_api::refresh_internal),
        )
    } else {
        router
    };
    router
        .fallback(no_handler)
        .with_state(state)
}

/// OpenSearch's answer for a path no route serves.
async fn no_handler(method: axum::http::Method, uri: axum::http::Uri) -> axum::response::Response {
    (
        axum::http::StatusCode::BAD_REQUEST,
        Json(json!({
            "error": format!("no handler found for uri [{uri}] and method [{method}]")
        })),
    )
        .into_response()
}

/// axum answers a known path with the wrong method as a bare 405; give it
/// OpenSearch's body (the allowed methods come from axum's Allow header).
/// axum adds that header outside any route layer, so this wraps the whole
/// app (see `main`), not the router.
pub async fn method_not_allowed_body(
    method: axum::http::Method,
    uri: axum::http::Uri,
    response: axum::response::Response,
) -> axum::response::Response {
    if response.status() != axum::http::StatusCode::METHOD_NOT_ALLOWED || method == axum::http::Method::HEAD {
        return response;
    }
    let allowed = response
        .headers()
        .get(axum::http::header::ALLOW)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .split(',')
        .map(str::trim)
        .filter(|m| !m.is_empty())
        .collect::<Vec<_>>()
        .join(", ");
    let mut out = (
        axum::http::StatusCode::METHOD_NOT_ALLOWED,
        Json(json!({
            "error": format!(
                "Incorrect HTTP method for uri [{uri}] and method [{method}], allowed: [{allowed}]"
            ),
            "status": 405,
        })),
    )
        .into_response();
    if let Some(allow) = response.headers().get(axum::http::header::ALLOW) {
        out.headers_mut().insert(axum::http::header::ALLOW, allow.clone());
    }
    out
}

fn cors_headers(
    mut response: axum::response::Response,
    origin: &HeaderValue,
) -> axum::response::Response {
    let headers = response.headers_mut();
    headers.insert(
        "x-elastic-product",
        HeaderValue::from_static("Elasticsearch"),
    );
    headers.insert("access-control-allow-origin", origin.clone());
    headers.insert(
        "access-control-allow-methods",
        HeaderValue::from_static("GET, POST, PUT, DELETE, OPTIONS"),
    );
    headers.insert(
        "access-control-allow-headers",
        HeaderValue::from_static("authorization, content-type, x-api-key"),
    );
    response
}

async fn health(State(state): State<AppState>) -> Json<Value> {
    Json(json!({
        "status": "ok",
        "cluster_name": state.cluster_name,
        "node": state.node_id,
        "roles": state.roles.iter().map(ToString::to_string).collect::<Vec<_>>(),
        "version": env!("CARGO_PKG_VERSION"),
    }))
}

/// OpenSearch-compatible cluster health, backed by the node registry.
async fn cluster_health(State(state): State<AppState>) -> Json<Value> {
    let nodes = state
        .metastore
        .live_nodes(30.0)
        .await
        .map(|n| n.len() as i64)
        .unwrap_or(1)
        .max(1);
    // red: no metastore quorum/leader or this replica can't serve reads;
    // yellow: restore safe mode, or a member far behind the leader.
    let m = state.metastore.metastore_metrics();
    let safe_mode = state.metastore.safe_mode().await.unwrap_or(false);
    let status = if !m.has_leader || !m.ready {
        "red"
    } else if safe_mode || m.max_follower_lag > 10_000 {
        "yellow"
    } else {
        "green"
    };
    Json(json!({
        "cluster_name": state.cluster_name,
        "status": status,
        "timed_out": false,
        "number_of_nodes": nodes,
        "number_of_data_nodes": nodes,
        "discovered_master": m.has_leader,
        "active_primary_shards": 0,
        "active_shards": 0,
        "relocating_shards": 0,
        "initializing_shards": 0,
        "unassigned_shards": 0,
        "delayed_unassigned_shards": 0,
        "number_of_pending_tasks": 0,
        "number_of_in_flight_fetch": 0,
        "task_max_waiting_in_queue_millis": 0,
        "active_shards_percent_as_number": 100.0,
    }))
}

/// Node-local ingest counters (monotonic since process start).
async fn node_stats(State(state): State<AppState>) -> Json<Value> {
    use std::sync::atomic::Ordering;
    let ingest = state.pipeline.as_ref().map(|p| {
        let m = p.metrics();
        json!({
            "docs_enqueued": m.docs_enqueued.load(Ordering::Relaxed),
            "bytes_enqueued": m.bytes_enqueued.load(Ordering::Relaxed),
            "docs_indexed": m.docs_indexed.load(Ordering::Relaxed),
            "splits_published": m.splits_published.load(Ordering::Relaxed),
            "flush_failures": m.flush_failures.load(Ordering::Relaxed),
            "malformed_dropped": m.malformed_dropped.load(Ordering::Relaxed),
            "queue_depth": m.queue_depth.load(Ordering::Relaxed),
            "wal_outstanding": p.wal().outstanding(),
            "wal_segments": p.wal().segment_count(),
        })
    });
    let bulk_balance = state.bulk_forward.as_ref().map(|f| {
        json!({
            "forwarded": f.forwarded.load(Ordering::Relaxed),
            "forward_fallbacks": f.forward_fallbacks.load(Ordering::Relaxed),
            "received": f.received.load(Ordering::Relaxed),
        })
    });
    Json(json!({
        "node": state.node_id,
        "ingest": ingest,
        "bulk_balance": bulk_balance,
    }))
}

async fn cat_nodes(State(state): State<AppState>) -> Json<Value> {
    let nodes = state.metastore.list_nodes().await.unwrap_or_default();
    Json(Value::Array(
        nodes
            .into_iter()
            .map(|n| {
                json!({
                    "id": n.id,
                    "roles": n.roles,
                    "address": n.address,
                    "heartbeat_age_secs": n.heartbeat_age_secs,
                    "live": n.heartbeat_age_secs < 30.0,
                    "draining": n.draining,
                    "draining_since_secs": n.draining_since_secs,
                })
            })
            .collect(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::extract::Request;
    use axum::http::StatusCode;
    use tower::ServiceExt;

    /// The production shape: the routed app behind an outer router, with
    /// the 405 rewrite on the outside (where axum's Allow header is set).
    fn app() -> Router {
        let inner = Router::new()
            .route("/idx", get(|| async { "ok" }).put(|| async { "ok" }))
            .fallback(no_handler);
        Router::new()
            .fallback_service(inner)
            .layer(axum::middleware::map_response(method_not_allowed_body))
    }

    async fn call(method: &str, uri: &str) -> (StatusCode, Value) {
        let response = app()
            .oneshot(Request::builder().method(method).uri(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 16).await.unwrap();
        (status, serde_json::from_slice(&bytes).unwrap_or(Value::Null))
    }

    #[tokio::test]
    async fn unknown_path_is_opensearch_no_handler() {
        let (status, body) = call("GET", "/a/b").await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body, json!({"error": "no handler found for uri [/a/b] and method [GET]"}));
    }

    #[tokio::test]
    async fn wrong_method_lists_allowed_methods() {
        let (status, body) = call("PATCH", "/idx").await;
        assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
        assert_eq!(body["status"], 405);
        let error = body["error"].as_str().unwrap();
        assert!(error.starts_with("Incorrect HTTP method for uri [/idx] and method [PATCH], allowed: ["), "{error}");
        for m in ["GET", "PUT", "HEAD"] {
            assert!(error.contains(m), "{error}");
        }
        assert!(!error.contains("[]"), "{error}");
    }
}
