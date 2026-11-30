//! Raft RPC over the server's internal HTTP API. The metastore owns the
//! wire format (an envelope naming the target node and cluster, carrying a
//! JSON openraft message); the server supplies the HTTP client
//! ([`PeerTransport`]) and routes `/_rsearch/internal/raft/*` back into
//! [`crate::Metastore::handle_raft_rpc`].

use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use openraft::error::{NetworkError, RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::RPCOption;
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, StreamAppendResult, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::{RaftNetworkFactory, RaftNetworkV2};
use serde::{Deserialize, Serialize};

use super::state_machine::SnapshotFile;
use super::types::{MetaNode, SnapshotMeta, TypeConfig, Vote};

/// Failure of one peer call.
#[derive(Debug, thiserror::Error)]
pub enum TransportError {
    /// The peer could not be reached (connect/DNS/refused/timeout). Raft
    /// backs off before retrying.
    #[error("peer unreachable: {0}")]
    Unreachable(String),
    /// The peer answered with an error status.
    #[error("peer error {status}: {body}")]
    Remote {
        /// HTTP status.
        status: u16,
        /// Response body (truncated by the transport).
        body: String,
    },
}

/// HTTP client for node-to-node metastore traffic, implemented by the
/// server with its authenticated internal client.
#[async_trait::async_trait]
pub trait PeerTransport: Send + Sync + 'static {
    /// POST `body` to `{addr}{path}` and return the 2xx response body.
    async fn post(
        &self,
        addr: &str,
        path: &str,
        body: Vec<u8>,
        timeout: Duration,
    ) -> Result<Vec<u8>, TransportError>;

    /// POST `header` (length-prefixed: u32 big-endian) followed by the
    /// file's bytes, streamed. Used for snapshots.
    async fn post_file(
        &self,
        addr: &str,
        path: &str,
        header: Vec<u8>,
        file: PathBuf,
        timeout: Duration,
    ) -> Result<Vec<u8>, TransportError>;
}

/// Path prefix of every Raft RPC.
pub const RAFT_RPC_PREFIX: &str = "/_rsearch/internal/raft/";

/// The RPC kinds (the path segment after [`RAFT_RPC_PREFIX`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RpcKind {
    Append,
    Vote,
    PreVote,
    TransferLeader,
}

impl RpcKind {
    pub(crate) fn path(self) -> &'static str {
        match self {
            RpcKind::Append => "append",
            RpcKind::Vote => "vote",
            RpcKind::PreVote => "pre_vote",
            RpcKind::TransferLeader => "transfer_leader",
        }
    }

    pub(crate) fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "append" => RpcKind::Append,
            "vote" => RpcKind::Vote,
            "pre_vote" => RpcKind::PreVote,
            "transfer_leader" => RpcKind::TransferLeader,
            _ => return None,
        })
    }
}

/// Every Raft RPC body: who it is for, which cluster it belongs to, and
/// the message. The receiver rejects a wrong target (an address now held
/// by another node) or a foreign cluster.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Envelope<T> {
    pub(crate) target: String,
    pub(crate) cluster: String,
    pub(crate) msg: T,
}

/// Snapshot upload header.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct SnapshotHeader {
    pub(crate) vote: Vote,
    pub(crate) meta: SnapshotMeta,
}

/// Shared identity used to stamp outgoing envelopes.
pub(crate) type ClusterId = Arc<std::sync::RwLock<String>>;

#[derive(Clone)]
pub(crate) struct NetworkFactory {
    pub(crate) transport: Arc<dyn PeerTransport>,
    pub(crate) cluster: ClusterId,
}

impl RaftNetworkFactory<TypeConfig> for NetworkFactory {
    type Network = PeerClient;

    async fn new_client(&mut self, target: String, node: &MetaNode) -> Self::Network {
        PeerClient {
            transport: self.transport.clone(),
            cluster: self.cluster.clone(),
            target,
            addr: node.addr.clone(),
        }
    }
}

pub(crate) struct PeerClient {
    transport: Arc<dyn PeerTransport>,
    cluster: ClusterId,
    target: String,
    addr: String,
}

fn unreachable(msg: impl std::fmt::Display) -> RPCError<TypeConfig> {
    RPCError::Unreachable(Unreachable::new(&std::io::Error::other(msg.to_string())))
}

fn network(msg: impl std::fmt::Display) -> RPCError<TypeConfig> {
    RPCError::Network(NetworkError::new(&std::io::Error::other(msg.to_string())))
}

impl PeerClient {
    fn envelope<T: Serialize>(&self, msg: T) -> Result<Vec<u8>, RPCError<TypeConfig>> {
        let cluster = self.cluster.read().unwrap_or_else(|p| p.into_inner()).clone();
        serde_json::to_vec(&Envelope {
            target: self.target.clone(),
            cluster,
            msg,
        })
        .map_err(network)
    }

    async fn call<Req: Serialize, Resp: for<'de> Deserialize<'de>>(
        &self,
        kind: RpcKind,
        req: Req,
        timeout: Duration,
    ) -> Result<Resp, RPCError<TypeConfig>> {
        let body = self.envelope(req)?;
        let path = format!("{RAFT_RPC_PREFIX}{}", kind.path());
        let resp = self
            .transport
            .post(&self.addr, &path, body, timeout)
            .await
            .map_err(|e| match e {
                TransportError::Unreachable(m) => unreachable(m),
                remote @ TransportError::Remote { .. } => network(remote),
            })?;
        serde_json::from_slice(&resp).map_err(network)
    }
}

impl RaftNetworkV2<TypeConfig> for PeerClient {
    type SnapshotData = SnapshotFile;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        let r: StreamAppendResult<TypeConfig> = self.call(RpcKind::Append, rpc, option.soft_ttl()).await?;
        Ok(r.map_err(Into::into))
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.call(RpcKind::Vote, rpc, option.soft_ttl()).await
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.call(RpcKind::PreVote, rpc, option.soft_ttl()).await
    }

    async fn transfer_leader(
        &mut self,
        req: TransferLeaderRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.call(RpcKind::TransferLeader, req, option.soft_ttl()).await
    }

    async fn full_snapshot(
        &mut self,
        vote: Vote,
        snapshot: openraft::alias::SnapshotOf<TypeConfig, SnapshotFile>,
        cancel: impl Future<Output = ReplicationClosed> + Send + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        let header = self
            .envelope(SnapshotHeader {
                vote,
                meta: snapshot.meta,
            })
            .map_err(|e| StreamingError::Unreachable(Unreachable::new(&e)))?;
        let path = format!("{RAFT_RPC_PREFIX}snapshot");
        // Snapshots can be large: allow far longer than a heartbeat RPC.
        let timeout = option.hard_ttl().max(Duration::from_secs(600));
        let send = self
            .transport
            .post_file(&self.addr, &path, header, snapshot.snapshot.path, timeout);
        let resp = tokio::select! {
            r = send => r,
            closed = cancel => return Err(StreamingError::Closed(closed)),
        };
        let bytes = resp.map_err(|e| {
            StreamingError::Unreachable(Unreachable::new(&std::io::Error::other(e.to_string())))
        })?;
        serde_json::from_slice(&bytes).map_err(|e| StreamingError::Unreachable(Unreachable::new(&e)))
    }
}
