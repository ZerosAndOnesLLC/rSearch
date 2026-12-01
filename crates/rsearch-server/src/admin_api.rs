use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde_json::{Value, json};

use crate::state::AppState;

fn err(status: StatusCode, reason: &str) -> Response {
    (
        status,
        Json(json!({"error": {"type": "illegal_argument_exception", "reason": reason},
                    "status": status.as_u16()})),
    )
        .into_response()
}

/// GET /_cat/indices — streams with published doc/size stats.
pub async fn cat_indices(State(state): State<AppState>) -> Response {
    let catalog = match state.cached_catalog().await {
        Ok(catalog) => catalog,
        Err(e) => return err(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    };
    match state.metastore.stream_stats().await {
        Ok(stats) => Json(
            stats
                .into_iter()
                .map(|s| {
                    json!({
                        "index": s.name,
                        "health": "green",
                        "status": if catalog.is_closed(&s.name) { "close" } else { "open" },
                        "docs.count": s.doc_count.to_string(),
                        "store.size": format!("{}kb", s.size_bytes / 1024),
                        "splits": s.split_count,
                        "retention_hours": s.retention_hours,
                        "mode": s.mode,
                    })
                })
                .collect::<Vec<_>>(),
        )
        .into_response(),
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    }
}

/// GET /_rsearch/routing_rules
pub async fn list_rules(State(state): State<AppState>) -> Response {
    match state.metastore.list_routing_rules().await {
        Ok(rules) => Json(json!({"rules": rules})).into_response(),
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    }
}

/// PUT /_rsearch/routing_rules/{name}
/// Body: {"field": "...", "op": "eq|contains|exists", "value": "...",
///        "target_stream": "...", "copy": bool}
pub async fn put_rule(
    State(state): State<AppState>,
    Path(name): Path<String>,
    Json(body): Json<Value>,
) -> Response {
    let Some(field) = body.get("field").and_then(Value::as_str) else {
        return err(StatusCode::BAD_REQUEST, "'field' is required");
    };
    let Some(target) = body.get("target_stream").and_then(Value::as_str) else {
        return err(StatusCode::BAD_REQUEST, "'target_stream' is required");
    };
    let op = body.get("op").and_then(Value::as_str).unwrap_or("eq");
    let value = body.get("value").and_then(Value::as_str).unwrap_or("");
    let copy = body.get("copy").and_then(Value::as_bool).unwrap_or(false);
    match state
        .metastore
        .create_routing_rule(&name, field, op, value, target, copy)
        .await
    {
        Ok(rule) => Json(json!({"acknowledged": true, "rule": rule})).into_response(),
        Err(e) => err(StatusCode::BAD_REQUEST, &e.to_string()),
    }
}

/// DELETE /_rsearch/routing_rules/{name}
pub async fn delete_rule(State(state): State<AppState>, Path(name): Path<String>) -> Response {
    match state.metastore.delete_routing_rule(&name).await {
        Ok(true) => Json(json!({"acknowledged": true})).into_response(),
        Ok(false) => err(StatusCode::NOT_FOUND, &format!("no rule named '{name}'")),
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    }
}

/// POST /_rsearch/nodes/{id}/drain — begin graceful decommission: the
/// node stops receiving new object copies and bulk writes; the control
/// leader copies its objects off. Poll `GET /_cat/nodes` +
/// `object_locations` until empty, then shut the node down.
pub async fn drain_node(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    set_draining(state, id, true).await
}

/// DELETE /_rsearch/nodes/{id}/drain — cancel a drain.
pub async fn undrain_node(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    set_draining(state, id, false).await
}

async fn set_draining(state: AppState, id: String, draining: bool) -> Response {
    match state.metastore.set_node_draining(&id, draining).await {
        Ok(true) => {
            state
                .audit(
                    if draining { "node_drain" } else { "node_undrain" },
                    &id,
                    "operator request",
                )
                .await;
            Json(json!({"acknowledged": true, "node": id, "draining": draining}))
                .into_response()
        }
        Ok(false) => err(StatusCode::NOT_FOUND, &format!("no node named '{id}'")),
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    }
}

/// PUT /_rsearch/streams/{name}/retention — body {"hours": n | null}
pub async fn put_retention(
    State(state): State<AppState>,
    Path(name): Path<String>,
    Json(body): Json<Value>,
) -> Response {
    let hours = match body.get("hours") {
        Some(Value::Null) | None => None,
        Some(Value::Number(n)) => match n.as_i64() {
            Some(h) if h >= 0 && h <= i32::MAX as i64 => Some(h as i32),
            _ => return err(StatusCode::BAD_REQUEST, "'hours' out of range"),
        },
        _ => return err(StatusCode::BAD_REQUEST, "'hours' must be a number or null"),
    };
    match state.metastore.set_stream_retention(&name, hours).await {
        Ok(()) => Json(json!({"acknowledged": true, "stream": name, "retention_hours": hours}))
            .into_response(),
        Err(rsearch_metastore::MetastoreError::StreamNotFound(_)) => {
            err(StatusCode::NOT_FOUND, &format!("no stream named '{name}'"))
        }
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    }
}

/// GET /_rsearch/cluster/metastore — this node's view of the metastore's
/// Raft group: term, leader, voters, learners, commit/applied indexes.
pub async fn metastore_status(State(state): State<AppState>) -> Response {
    Json(state.metastore.cluster_status()).into_response()
}

/// POST /_rsearch/cluster/voters/{id} — promote a learner (a control-role
/// node that joined) to a voter. The resulting voter count must be odd.
pub async fn promote_voter(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    membership_change(state, id, "metastore_voter_promote", |ms, id| Box::pin(async move { ms.promote_voter(&id).await })).await
}

/// DELETE /_rsearch/cluster/voters/{id} — demote a voter to learner (the
/// remaining voter count must be odd).
pub async fn demote_voter(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    membership_change(state, id, "metastore_voter_demote", |ms, id| Box::pin(async move { ms.demote_voter(&id).await })).await
}

/// DELETE /_rsearch/cluster/members/{id} — remove a node from the
/// metastore group (replacing a dead node). Its id must never be reused.
pub async fn remove_member(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    membership_change(state, id, "metastore_member_remove", |ms, id| Box::pin(async move { ms.remove_member(&id).await })).await
}

/// PUT /_rsearch/cluster/voters — body {"voters": ["c1","c2","c3"]}:
/// replace the whole voter set in one membership change (odd count; every
/// id must already be a member). Use it to grow from one voter after a
/// recovery, or to swap a dead voter for a new one.
pub async fn put_voters(State(state): State<AppState>, Json(body): Json<Value>) -> Response {
    let Some(voters) = body.get("voters").and_then(Value::as_array) else {
        return err(StatusCode::BAD_REQUEST, "'voters' must be an array of node ids");
    };
    let voters: Vec<String> = voters.iter().filter_map(Value::as_str).map(str::to_string).collect();
    match state.metastore.set_voters(&voters).await {
        Ok(()) => {
            state.audit("metastore_voters_set", &voters.join(","), "operator request").await;
            Json(json!({"acknowledged": true, "metastore": state.metastore.cluster_status()})).into_response()
        }
        Err(rsearch_metastore::MetastoreError::Invalid(m) | rsearch_metastore::MetastoreError::Config(m)) => {
            err(StatusCode::BAD_REQUEST, &m)
        }
        Err(e) => err(StatusCode::SERVICE_UNAVAILABLE, &e.to_string()),
    }
}

type MembershipFuture = std::pin::Pin<Box<dyn std::future::Future<Output = rsearch_metastore::MetastoreResult<()>> + Send>>;

async fn membership_change(
    state: AppState,
    id: String,
    event: &str,
    op: impl FnOnce(rsearch_metastore::Metastore, String) -> MembershipFuture,
) -> Response {
    match op(state.metastore.clone(), id.clone()).await {
        Ok(()) => {
            state.audit(event, &id, "operator request").await;
            Json(json!({"acknowledged": true, "node": id, "metastore": state.metastore.cluster_status()}))
                .into_response()
        }
        Err(rsearch_metastore::MetastoreError::Invalid(m) | rsearch_metastore::MetastoreError::Config(m)) => {
            err(StatusCode::BAD_REQUEST, &m)
        }
        Err(e) => err(StatusCode::SERVICE_UNAVAILABLE, &e.to_string()),
    }
}

/// GET /_rsearch/cluster/safe_mode — whether restore safe mode is on.
pub async fn get_safe_mode(State(state): State<AppState>) -> Response {
    match state.metastore.safe_mode().await {
        Ok(on) => Json(json!({"safe_mode": on})).into_response(),
        Err(e) => err(StatusCode::SERVICE_UNAVAILABLE, &e.to_string()),
    }
}

/// POST (enter) / DELETE (leave) /_rsearch/cluster/safe_mode. Leaving
/// resumes GC, retention, merges and orphan sweeps; do it only once every
/// node has rejoined and reconciled after a restore.
pub async fn set_safe_mode(
    State(state): State<AppState>,
    method: axum::http::Method,
) -> Response {
    let on = method == axum::http::Method::POST;
    match state.metastore.set_safe_mode(on).await {
        Ok(()) => {
            state
                .audit(if on { "safe_mode_on" } else { "safe_mode_off" }, "metastore", "operator request")
                .await;
            Json(json!({"acknowledged": true, "safe_mode": on})).into_response()
        }
        Err(e) => err(StatusCode::SERVICE_UNAVAILABLE, &e.to_string()),
    }
}
