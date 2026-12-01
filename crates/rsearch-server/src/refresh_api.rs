//! `POST|GET /{index}/_refresh` and `/_refresh` (#80): cut the named
//! streams' buffered batches on every ingest node and
//! return once those splits are published, so a search issued after the
//! response sees every write acknowledged before the call. It is the
//! flush `?refresh=` performs on a write, reachable through a client's
//! index-management API (`indices.refresh`) when the caller does not own
//! the original write. Log streams are cut too (Phase 16.0, D1a), the
//! same as `?refresh=`: OpenSearch clients write then search, and the
//! small splits a refresh leaves behind are merged later.
//!
//! Buffers are node-local, so the handling node flushes its own pipeline
//! and asks every live ingest peer to do the same over the internal API
//! (cluster-token auth), then answers OpenSearch's `_shards` summary with
//! one shard per index.

use std::collections::HashSet;
use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use serde_json::json;

use rsearch_common::crypto;
use rsearch_metastore::{Metastore, StreamRecord};
use rsearch_storage::{INTERNAL_TOKEN_HEADER, PeerClient};
use tracing::warn;

use crate::bulk_api::REFRESH_WAIT_LIMIT;
use crate::search_api::{es_error, index_not_found};
use crate::state::AppState;

/// A peer is asked to flush only if it heartbeated this recently; an
/// older entry is a node that is gone, and waiting on it would only
/// delay the response.
const PEER_STALE_SECS: f64 = 30.0;

/// Ingest peers a refresh fans out to. Present on every node with a
/// cluster token, whatever its roles: a search-only node must still be
/// able to reach the buffers, which live on the ingest nodes.
pub struct RefreshPeers {
    metastore: Metastore,
    client: PeerClient,
    node_id: String,
    /// Digest of the cluster token; inbound flush requests are checked
    /// against it (digest-to-digest, as the bulk handoff receiver does).
    pub token_digest: String,
}

impl RefreshPeers {
    pub fn new(
        metastore: Metastore,
        client: PeerClient,
        node_id: String,
        token_digest: String,
    ) -> Self {
        Self {
            metastore,
            client,
            node_id,
            token_digest,
        }
    }

    /// Live ingest nodes other than this one, with an advertised address.
    /// Draining nodes are included: their buffers still hold documents.
    async fn ingest_peers(&self) -> Vec<(String, String)> {
        match self.metastore.list_nodes().await {
            Ok(nodes) => nodes
                .into_iter()
                .filter(|n| {
                    n.id != self.node_id
                        && n.heartbeat_age_secs < PEER_STALE_SECS
                        && n.roles.iter().any(|r| r == "ingest")
                })
                .filter_map(|n| n.address.map(|addr| (n.id, addr)))
                .collect(),
            Err(e) => {
                warn!(error = %e, "refresh: listing ingest nodes failed");
                Vec::new()
            }
        }
    }

    /// Ask one peer to flush `streams`; returns the names it could not
    /// flush (every name when the peer is unreachable or refuses).
    async fn flush_on(&self, id: &str, addr: &str, streams: &[String]) -> Vec<String> {
        let all = || streams.to_vec();
        let mut url = match url::Url::parse(addr) {
            Ok(url) => url,
            Err(e) => {
                warn!(peer = id, addr, error = %e, "refresh: bad peer address");
                return all();
            }
        };
        url.set_path("/_rsearch/internal/refresh");
        let body = json!({"streams": streams}).to_string();
        match self.client.post_raw(url.as_str(), body.into()).await {
            Ok((200, bytes)) => serde_json::from_slice::<InternalRefreshReply>(&bytes)
                .map(|r| r.failed)
                .unwrap_or_else(|_| all()),
            Ok((status, _)) => {
                warn!(peer = id, status, "refresh: peer refused flush");
                all()
            }
            Err(e) => {
                warn!(peer = id, error = %e, "refresh: peer flush failed");
                all()
            }
        }
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
struct InternalRefreshReply {
    failed: Vec<String>,
}

#[derive(serde::Deserialize)]
struct InternalRefreshBody {
    streams: Vec<String>,
}

/// `POST /_rsearch/internal/refresh` — flush the named streams' buffers
/// on this node. Cluster-token authenticated; registered on ingest nodes
/// only, since only they hold buffers.
pub async fn refresh_internal(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    let Some(peers) = state.refresh_peers.as_ref() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let presented = headers
        .get(INTERNAL_TOKEN_HEADER)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if presented.is_empty() || crypto::token_digest(presented) != peers.token_digest {
        return (StatusCode::UNAUTHORIZED, "invalid cluster token").into_response();
    }
    // Parsed by hand: the peer client sends no content-type, which the
    // `Json` extractor would reject with 415.
    let body: InternalRefreshBody = match serde_json::from_slice(&body) {
        Ok(body) => body,
        Err(e) => return (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    };
    let failed = match state.pipeline.as_ref() {
        Some(pipeline) => flush_local(pipeline, &body.streams).await,
        // Not an ingest node: nothing is buffered here.
        None => Vec::new(),
    };
    Json(InternalRefreshReply { failed }).into_response()
}

/// `POST|GET /_refresh`.
pub async fn refresh_all(
    State(state): State<AppState>,
    identity: Option<axum::Extension<crate::auth::Identity>>,
) -> Response {
    refresh(state, "_all", identity).await
}

/// `POST|GET /{index}/_refresh`.
pub async fn refresh_index(
    State(state): State<AppState>,
    Path(index): Path<String>,
    identity: Option<axum::Extension<crate::auth::Identity>>,
) -> Response {
    refresh(state, &index, identity).await
}

async fn refresh(
    state: AppState,
    expression: &str,
    identity: Option<axum::Extension<crate::auth::Identity>>,
) -> Response {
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
    let targets = match resolve_targets(&streams, &aliases, expression, false) {
        Ok(targets) => targets,
        Err(missing) => return index_not_found(&missing),
    };
    if let Some(closed) = targets.iter().find(|t| t.closed) {
        return crate::index_state::Violation::Closed(closed.name.clone()).response();
    }
    // A glob or list must stay inside the caller's stream scope: the
    // middleware matched the raw expression, not what it expands to.
    if let Some(axum::Extension(identity)) = &identity
        && !identity.is_admin
        && let Some(outside) = targets.iter().find(|t| !identity.allows_stream(&t.name))
    {
        return es_error(
            StatusCode::FORBIDDEN,
            "security_exception",
            &format!(
                "identity '{}' is not permitted to refresh index [{}]",
                identity.name, outside.name
            ),
        );
    }
    let to_flush: Vec<String> = targets.iter().map(|s| s.name.clone()).collect();
    let failed = if to_flush.is_empty() {
        0
    } else {
        match tokio::time::timeout(REFRESH_WAIT_LIMIT, flush_everywhere(&state, &to_flush)).await {
            Ok(failed) => failed.len(),
            Err(_) => {
                warn!(
                    streams = ?to_flush,
                    "refresh wait exceeded {}s; reporting the indices as failed",
                    REFRESH_WAIT_LIMIT.as_secs()
                );
                to_flush.len()
            }
        }
    };
    if !to_flush.is_empty() {
        sync_replicas(&state).await;
    }
    let total = targets.len();
    Json(json!({
        "_shards": {"total": total, "successful": total - failed, "failed": failed}
    }))
    .into_response()
}

/// Expand an index expression (name, alias, comma list, globs over index
/// and alias names, `_all`/`*`/empty for everything) against the live
/// streams. A named index that does not exist is the error (OpenSearch's
/// 404); a glob matching nothing is fine. Wildcards skip closed indices
/// unless `include_closed` (`expand_wildcards=all`); a closed index named
/// outright is always kept, for the caller to refuse or act on.
pub(crate) fn resolve_targets<'a>(
    streams: &'a [StreamRecord],
    aliases: &crate::aliases::AliasMap,
    expression: &str,
    include_closed: bool,
) -> Result<Vec<&'a StreamRecord>, String> {
    let by_name = |name: &str| streams.iter().find(|s| s.name == name);
    let wild = |s: &&StreamRecord| include_closed || !s.closed;
    let expression = expression.trim();
    let mut targets: Vec<&StreamRecord> = Vec::new();
    if expression.is_empty() || expression == "_all" || expression == "*" {
        targets.extend(streams.iter().filter(wild));
    } else {
        for part in expression
            .split(',')
            .map(str::trim)
            .filter(|p| !p.is_empty())
        {
            if part.contains('*') {
                targets.extend(
                    streams
                        .iter()
                        .filter(wild)
                        .filter(|s| crate::auth::stream_glob_matches(part, &s.name)),
                );
                for record in aliases
                    .records()
                    .filter(|r| crate::auth::stream_glob_matches(part, &r.alias))
                {
                    targets.extend(by_name(&record.index));
                }
            } else if let Some(records) = aliases.get(part) {
                targets.extend(records.iter().filter_map(|r| by_name(&r.index)));
            } else if let Some(stream) = by_name(part) {
                targets.push(stream);
            } else {
                return Err(part.to_string());
            }
        }
    }
    targets.sort_by(|a, b| a.name.cmp(&b.name));
    targets.dedup_by(|a, b| a.name == b.name);
    Ok(targets)
}

/// After a flush published splits: wait (bounded) until every live node's
/// metastore replica has applied them, so a search right after the
/// refresh — on whichever node serves it — sees the documents.
pub async fn sync_replicas(state: &AppState) {
    match state
        .metastore
        .sync_cluster(state.refresh_sync_timeout, PEER_STALE_SECS)
        .await
    {
        Ok(lagging) if lagging.is_empty() => {}
        Ok(lagging) => warn!(nodes = ?lagging, "refresh: metastore replicas still catching up"),
        Err(e) => warn!(error = %e, "refresh: could not sync metastore replicas"),
    }
}

/// Flush `streams` on this node and on every live ingest peer, in
/// parallel; returns the names that failed anywhere.
async fn flush_everywhere(state: &AppState, streams: &[String]) -> HashSet<String> {
    let local = async {
        match state.pipeline.as_ref() {
            Some(pipeline) => flush_local(pipeline, streams).await,
            None => Vec::new(),
        }
    };
    let remote = async {
        let Some(peers) = state.refresh_peers.as_ref() else {
            return Vec::new();
        };
        let targets = peers.ingest_peers().await;
        let peers: Arc<RefreshPeers> = peers.clone();
        let calls = targets
            .iter()
            .map(|(id, addr)| peers.flush_on(id, addr, streams));
        futures::future::join_all(calls)
            .await
            .into_iter()
            .flatten()
            .collect::<Vec<_>>()
    };
    let (local, remote) = tokio::join!(local, remote);
    local.into_iter().chain(remote).collect()
}

/// Flush each stream's buffer on this node; returns the names whose
/// flush errored (an unbuffered stream is a successful no-op).
async fn flush_local(pipeline: &rsearch_ingest::IngestPipeline, streams: &[String]) -> Vec<String> {
    let mut failed = Vec::new();
    for stream in streams {
        if let Err(e) = pipeline.flush_stream(stream).await {
            warn!(stream, error = %e, "refresh flush failed");
            failed.push(stream.clone());
        }
    }
    failed
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stream(name: &str) -> StreamRecord {
        StreamRecord {
            id: 0,
            name: name.to_string(),
            mapping: json!({}),
            retention_hours: None,
            mode: "document".to_string(),
            settings: Default::default(),
            closed: false,
            created_ms: 0,
        }
    }

    fn names(targets: Vec<&StreamRecord>) -> Vec<&str> {
        targets.into_iter().map(|s| s.name.as_str()).collect()
    }

    #[test]
    fn resolves_index_expressions() {
        let streams = vec![stream("app-a"), stream("app-b"), stream("keep")];
        let none = crate::aliases::AliasMap::default();
        assert_eq!(names(resolve_targets(&streams, &none, "keep", true).unwrap()), ["keep"]);
        assert_eq!(
            names(resolve_targets(&streams, &none, "app-*", true).unwrap()),
            ["app-a", "app-b"]
        );
        assert_eq!(
            names(resolve_targets(&streams, &none, "keep,app-a,keep", true).unwrap()),
            ["app-a", "keep"]
        );
        for all in ["_all", "*", "", " "] {
            assert_eq!(
                names(resolve_targets(&streams, &none, all, true).unwrap()),
                ["app-a", "app-b", "keep"],
                "{all:?}"
            );
        }
        assert!(resolve_targets(&streams, &none, "nomatch-*", true).unwrap().is_empty());
        assert_eq!(resolve_targets(&streams, &none, "nope", true).unwrap_err(), "nope");
        assert_eq!(resolve_targets(&streams, &none, "keep,nope", true).unwrap_err(), "nope");
        // Aliases resolve to their indices, by name or by glob.
        let aliases = crate::aliases::AliasMap::from_records(
            ["app-a", "app-b"]
                .iter()
                .map(|i| rsearch_metastore::AliasRecord {
                    alias: "apps".into(),
                    index: i.to_string(),
                    props: Default::default(),
                })
                .collect(),
        );
        assert_eq!(
            names(resolve_targets(&streams, &aliases, "apps", true).unwrap()),
            ["app-a", "app-b"]
        );
        assert_eq!(
            names(resolve_targets(&streams, &aliases, "ap*s,keep", true).unwrap()),
            ["app-a", "app-b", "keep"]
        );
    }
}
