//! Node-to-node metastore traffic: the [`PeerTransport`] the embedded Raft
//! metastore sends with, the `/_rsearch/internal/{raft,meta}/*` endpoints
//! that receive it, and the swappable top-level router that lets those
//! endpoints answer before the rest of the node has started (cluster
//! formation and catch-up need peers to reach each other first).

use std::path::PathBuf;
use std::sync::{Arc, OnceLock, RwLock};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::{Path, Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::extract::Query;
use axum::routing::{get, post};
use axum::body::Bytes;
use futures::StreamExt;
use tokio::io::AsyncWriteExt;
use tower::ServiceExt;

use rsearch_common::crypto;
use rsearch_metastore::{Metastore, PeerTransport, RpcFailure, TransportError};
use rsearch_storage::{INTERNAL_TOKEN_HEADER, PeerClient, StorageError};

/// Snapshot header size cap (the header is small JSON metadata).
const MAX_SNAPSHOT_HEADER: usize = 64 << 20;

/// Sends metastore RPCs with the authenticated peer client.
pub struct HttpPeerTransport {
    client: PeerClient,
}

impl HttpPeerTransport {
    pub fn new(client: PeerClient) -> Self {
        Self { client }
    }
}

fn url(addr: &str, path: &str) -> String {
    format!("{}{path}", addr.trim_end_matches('/'))
}

fn transport_error(e: StorageError) -> TransportError {
    TransportError::Unreachable(e.to_string())
}

fn check_status(status: u16, body: Bytes) -> Result<Vec<u8>, TransportError> {
    if (200..300).contains(&status) {
        Ok(body.to_vec())
    } else {
        Err(TransportError::Remote {
            status,
            body: String::from_utf8_lossy(&body[..body.len().min(512)]).into_owned(),
        })
    }
}

#[async_trait::async_trait]
impl PeerTransport for HttpPeerTransport {
    async fn post(
        &self,
        addr: &str,
        path: &str,
        body: Vec<u8>,
        timeout: Duration,
    ) -> Result<Vec<u8>, TransportError> {
        let (status, body) = self
            .client
            .post_timeout(&url(addr, path), Bytes::from(body), timeout)
            .await
            .map_err(transport_error)?;
        check_status(status, body)
    }

    async fn post_file(
        &self,
        addr: &str,
        path: &str,
        header: Vec<u8>,
        file: PathBuf,
        timeout: Duration,
    ) -> Result<Vec<u8>, TransportError> {
        let mut prefix = Vec::with_capacity(4 + header.len());
        prefix.extend_from_slice(&(header.len() as u32).to_be_bytes());
        prefix.extend_from_slice(&header);
        let (status, body) = self
            .client
            .post_prefixed_file(&url(addr, path), Bytes::from(prefix), &file, timeout)
            .await
            .map_err(transport_error)?;
        check_status(status, body)
    }
}

/// State of the metastore RPC endpoints.
#[derive(Clone)]
pub struct MetaRpcState {
    /// Set once the metastore is open (before that, peers get 503).
    pub metastore: Arc<OnceLock<Metastore>>,
    /// Digest of the cluster token; None = no peers allowed (single node).
    pub token_digest: Option<String>,
    /// Where pushed metastore backups are kept (`<data_dir>/meta-backup`).
    pub backup_dir: PathBuf,
    /// Backups kept.
    pub backup_keep: usize,
}

fn authorize(state: &MetaRpcState, headers: &HeaderMap) -> Result<(), Response> {
    let Some(expected) = &state.token_digest else {
        return Err((StatusCode::UNAUTHORIZED, "cluster.internal_token is not configured").into_response());
    };
    let presented = headers
        .get(INTERNAL_TOKEN_HEADER)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !presented.is_empty() && &crypto::token_digest(presented) == expected {
        Ok(())
    } else {
        Err((StatusCode::UNAUTHORIZED, "invalid cluster token").into_response())
    }
}

fn metastore(state: &MetaRpcState) -> Result<&Metastore, Response> {
    state
        .metastore
        .get()
        .ok_or_else(|| (StatusCode::SERVICE_UNAVAILABLE, "metastore starting").into_response())
}

fn reply(result: Result<Vec<u8>, RpcFailure>) -> Response {
    match result {
        Ok(body) => (StatusCode::OK, body).into_response(),
        Err(f) => (
            StatusCode::from_u16(f.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            f.message,
        )
            .into_response(),
    }
}

/// Buffered RPC bodies (Raft append batches, forwarded writes) are capped;
/// snapshot and backup uploads stream to disk instead.
const MAX_RPC_BODY: usize = 256 << 20;

/// The metastore RPC endpoints, usable before the node's other routes.
/// The cluster-token check runs as middleware, before any body is read.
pub fn router(state: MetaRpcState) -> Router {
    let buffered = Router::new()
        .route("/_rsearch/internal/raft/{kind}", post(raft_rpc))
        .route("/_rsearch/internal/meta/{kind}", post(meta_rpc))
        .route("/_rsearch/internal/debug/dump", get(debug_dump))
        .route("/_rsearch/internal/debug/get", get(debug_get))
        .layer(axum::extract::DefaultBodyLimit::max(MAX_RPC_BODY));
    let streamed = Router::new()
        .route("/_rsearch/internal/raft/snapshot", post(snapshot))
        .route("/_rsearch/internal/meta/backup", post(backup))
        .layer(axum::extract::DefaultBodyLimit::disable());
    buffered
        .merge(streamed)
        // route_layer, not layer: a plain layer also wraps the fallback, so
        // once this router is merged into the API router every unknown path
        // would answer 401 instead of the API's 404.
        .route_layer(axum::middleware::from_fn_with_state(state.clone(), require_token))
        .with_state(state)
}

async fn require_token(
    State(state): State<MetaRpcState>,
    request: Request,
    next: axum::middleware::Next,
) -> Response {
    match authorize(&state, request.headers()) {
        Ok(()) => next.run(request).await,
        Err(r) => r,
    }
}

async fn raft_rpc(
    State(state): State<MetaRpcState>,
    Path(kind): Path<String>,
    body: Bytes,
) -> Response {
    let ms = match metastore(&state) {
        Ok(ms) => ms,
        Err(r) => return r,
    };
    reply(
        ms.handle_internal_rpc(&format!("/_rsearch/internal/raft/{kind}"), &body)
            .await,
    )
}

async fn meta_rpc(
    State(state): State<MetaRpcState>,
    Path(kind): Path<String>,
    body: Bytes,
) -> Response {
    let ms = match metastore(&state) {
        Ok(ms) => ms,
        Err(r) => return r,
    };
    reply(
        ms.handle_internal_rpc(&format!("/_rsearch/internal/meta/{kind}"), &body)
            .await,
    )
}

/// Streamed snapshot upload: `u32 header length, header, data…`. The data
/// goes straight to a file in the metastore's inbox.
async fn snapshot(State(state): State<MetaRpcState>, request: Request) -> Response {
    let ms = match metastore(&state) {
        Ok(ms) => ms,
        Err(r) => return r,
    };
    let path = ms.snapshot_inbox();
    match receive_snapshot(request.into_body(), &path).await {
        Ok(header) => reply(ms.handle_snapshot_rpc(&header, path).await),
        Err(e) => {
            let _ = tokio::fs::remove_file(&path).await;
            (StatusCode::BAD_REQUEST, format!("snapshot upload: {e}")).into_response()
        }
    }
}

#[derive(serde::Deserialize)]
struct DebugQuery {
    table: Option<String>,
    key: Option<String>,
}

/// GET /_rsearch/internal/debug/dump[?table=T] — this node's replica as
/// JSON lines (cluster-token auth; for scripts and operators).
async fn debug_dump(State(state): State<MetaRpcState>, Query(q): Query<DebugQuery>) -> Response {
    let ms = match metastore(&state) {
        Ok(ms) => ms,
        Err(r) => return r,
    };
    match ms.dump(q.table).await {
        Ok(rows) => {
            let mut out = String::new();
            for row in rows {
                out.push_str(&serde_json::to_string(&row).unwrap_or_default());
                out.push('\n');
            }
            ([(axum::http::header::CONTENT_TYPE, "application/x-ndjson")], out).into_response()
        }
        Err(e) => (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    }
}

/// GET /_rsearch/internal/debug/get?table=T&key=K — one replica row.
async fn debug_get(State(state): State<MetaRpcState>, Query(q): Query<DebugQuery>) -> Response {
    let ms = match metastore(&state) {
        Ok(ms) => ms,
        Err(r) => return r,
    };
    let (Some(table), Some(key)) = (q.table, q.key) else {
        return (StatusCode::BAD_REQUEST, "table and key are required").into_response();
    };
    match ms.get_row(&table, &key).await {
        Ok(Some(v)) => axum::Json(v).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    }
}

/// Streamed backup push from the leader: same framing as snapshots.
async fn backup(State(state): State<MetaRpcState>, request: Request) -> Response {
    let ms = match metastore(&state) {
        Ok(ms) => ms,
        Err(r) => return r,
    };
    let path = ms.backup_inbox();
    match receive_snapshot(request.into_body(), &path).await {
        Ok(header) => reply(
            ms.accept_backup(&header, path, &state.backup_dir, state.backup_keep)
                .await,
        ),
        Err(e) => {
            let _ = tokio::fs::remove_file(&path).await;
            (StatusCode::BAD_REQUEST, format!("backup upload: {e}")).into_response()
        }
    }
}

async fn receive_snapshot(body: Body, path: &std::path::Path) -> std::io::Result<Vec<u8>> {
    let bad = |m: &str| std::io::Error::new(std::io::ErrorKind::InvalidData, m.to_string());
    let mut stream = body.into_data_stream();
    let mut file = tokio::fs::File::create(path).await?;
    let mut pending: Vec<u8> = Vec::new();
    let mut header: Option<Vec<u8>> = None;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| std::io::Error::other(e.to_string()))?;
        if header.is_some() {
            file.write_all(&chunk).await?;
            continue;
        }
        pending.extend_from_slice(&chunk);
        if pending.len() < 4 {
            continue;
        }
        let n = u32::from_be_bytes([pending[0], pending[1], pending[2], pending[3]]) as usize;
        if n > MAX_SNAPSHOT_HEADER {
            return Err(bad("snapshot header too large"));
        }
        if pending.len() < 4 + n {
            continue;
        }
        let rest = pending.split_off(4 + n);
        header = Some(pending[4..].to_vec());
        file.write_all(&rest).await?;
    }
    let header = header.ok_or_else(|| bad("truncated snapshot upload"))?;
    file.flush().await?;
    file.sync_all().await?;
    Ok(header)
}

/// The top-level service: forwards every request to whichever router is
/// currently installed. Starts with only the metastore RPC endpoints;
/// `install` swaps in the full router once the node has started.
#[derive(Clone)]
pub struct SwapRouter {
    current: Arc<RwLock<Router>>,
}

impl SwapRouter {
    pub fn new(initial: Router) -> Self {
        Self {
            current: Arc::new(RwLock::new(initial)),
        }
    }

    pub fn install(&self, router: Router) {
        *self.current.write().unwrap_or_else(|p| p.into_inner()) = router;
    }

    /// The axum app to serve.
    pub fn app(&self) -> Router {
        let slot = self.current.clone();
        Router::new().fallback(move |request: Request| {
            let router = slot.read().unwrap_or_else(|p| p.into_inner()).clone();
            async move {
                match router.oneshot(request).await {
                    Ok(response) => response,
                    Err(never) => match never {},
                }
            }
        })
    }
}

/// Answer everything but metastore RPCs with 503 while starting.
pub fn starting_router(rpc: Router) -> Router {
    rpc.fallback(|| async {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            axum::Json(serde_json::json!({
                "error": {"type": "node_starting", "reason": "rsearch is starting (metastore catching up)"},
                "status": 503
            })),
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn state(token: Option<&str>) -> MetaRpcState {
        MetaRpcState {
            metastore: Arc::new(OnceLock::new()),
            token_digest: token.map(crypto::token_digest),
            backup_dir: PathBuf::from("unused"),
            backup_keep: 1,
        }
    }

    async fn status(app: &Router, method: &str, uri: &str, token: Option<&str>) -> StatusCode {
        let mut req = Request::builder().method(method).uri(uri);
        if let Some(t) = token {
            req = req.header(INTERNAL_TOKEN_HEADER, t);
        }
        app.clone()
            .oneshot(req.body(Body::empty()).unwrap())
            .await
            .unwrap()
            .status()
    }

    #[tokio::test]
    async fn token_check_does_not_capture_unknown_paths() {
        for token in [None, Some("secret")] {
            let app = Router::new()
                .route("/known", get(|| async { "ok" }))
                .merge(router(state(token)));
            for uri in ["/a/b", "/idx/_alias/x", "/_scripts/s", "/_rsearch/nope"] {
                assert_eq!(status(&app, "PUT", uri, None).await, StatusCode::NOT_FOUND, "{uri}");
            }
            assert_eq!(status(&app, "GET", "/known", None).await, StatusCode::OK);
            assert_eq!(
                status(&app, "POST", "/_rsearch/internal/meta/x", None).await,
                StatusCode::UNAUTHORIZED
            );
        }
        // A valid token passes the check (the metastore is not open yet).
        let app = router(state(Some("secret")));
        assert_eq!(
            status(&app, "POST", "/_rsearch/internal/meta/x", Some("secret")).await,
            StatusCode::SERVICE_UNAVAILABLE
        );
    }
}
