//! Cluster membership, status, and the inbound internal RPC surface the
//! server routes to (`/_rsearch/internal/raft/*` and `/_rsearch/internal/meta/*`).

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::time::Duration;

use openraft::async_runtime::watch::WatchReceiver;
use serde::{Deserialize, Serialize};

use crate::error::{MetastoreError, MetastoreResult};
use crate::liveness::Heartbeat;
use crate::metastore::Metastore;
use crate::raft::node::{META_RPC_PREFIX, RpcFailure};

/// A snapshot of the local node's view of the metastore cluster.
#[derive(Debug, Clone, Serialize)]
pub struct ClusterStatus {
    /// This node's id.
    pub node_id: String,
    /// Cluster identity (empty until formed/joined).
    pub cluster_uuid: String,
    /// Current Raft term.
    pub term: u64,
    /// The leader this node knows of.
    pub leader: Option<String>,
    /// Whether this node is the leader.
    pub is_leader: bool,
    /// Voting members.
    pub voters: Vec<String>,
    /// Non-voting members.
    pub learners: Vec<String>,
    /// Highest committed log index known here.
    pub committed_index: u64,
    /// Highest log index applied to the local replica.
    pub applied_index: u64,
    /// Whether the local replica serves reads.
    pub ready: bool,
}

#[derive(Debug, Serialize, Deserialize)]
enum AdminOp {
    Promote(String),
    Demote(String),
    Remove(String),
}

impl Metastore {
    /// The local view of the cluster.
    pub fn cluster_status(&self) -> ClusterStatus {
        let m = self.inner.node.raft.metrics().borrow_watched().clone();
        let membership = m.membership_config.membership();
        let voters: BTreeSet<String> = membership.voter_ids().collect();
        let learners: Vec<String> = membership
            .nodes()
            .map(|(id, _)| id.clone())
            .filter(|id| !voters.contains(id))
            .collect();
        ClusterStatus {
            node_id: self.inner.node.node_id.clone(),
            cluster_uuid: self.inner.node.cluster_uuid(),
            term: m.current_term,
            leader: m.current_leader.clone(),
            is_leader: m.state == openraft::ServerState::Leader,
            voters: voters.into_iter().collect(),
            learners,
            committed_index: m.local_committed.as_ref().map_or(0, |l| l.index),
            applied_index: m.last_applied.as_ref().map_or(0, |l| l.index),
            ready: self.is_ready(),
        }
    }

    /// Wait (up to `timeout`) until every live node — this one and each
    /// peer seen within `live_secs` — has applied all metastore writes
    /// acknowledged before the call. `_refresh` uses it so a search right
    /// after it, on any node, sees what was just published. Returns the
    /// ids of nodes that did not catch up in time.
    pub async fn sync_cluster(&self, timeout: Duration, live_secs: f64) -> MetastoreResult<Vec<String>> {
        let deadline = std::time::Instant::now() + timeout;
        let index = self.inner.node.cluster_read_index(timeout).await?;
        let peers: Vec<(String, String)> = self
            .live_nodes(live_secs)
            .await?
            .into_iter()
            .filter(|n| n.id != self.inner.node.node_id)
            .filter_map(|n| n.address.map(|a| (n.id, a)))
            .collect();
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        let body = serde_json::to_vec(&(index, left.as_millis() as u64))
            .map_err(|e| MetastoreError::Storage(e.to_string()))?;
        let transport = self.inner.node.transport().clone();
        let calls = peers.into_iter().map(|(id, addr)| {
            let transport = transport.clone();
            let body = body.clone();
            async move {
                let applied = transport
                    .post(&addr, &format!("{META_RPC_PREFIX}wait_applied"), body, left + Duration::from_secs(1))
                    .await
                    .ok()
                    .and_then(|b| serde_json::from_slice::<u64>(&b).ok())
                    .unwrap_or(0);
                (id, applied)
            }
        });
        let local = self.inner.node.wait_applied(index, left);
        let (local, remote) = tokio::join!(local, futures::future::join_all(calls));
        let mut lagging: Vec<String> = remote
            .into_iter()
            .filter(|(_, applied)| *applied < index)
            .map(|(id, _)| id)
            .collect();
        if local.is_err() {
            lagging.push(self.inner.node.node_id.clone());
        }
        Ok(lagging)
    }

    /// Promote a learner to voter (the new voter count must be odd).
    pub async fn promote_voter(&self, node_id: &str) -> MetastoreResult<()> {
        self.admin(AdminOp::Promote(node_id.to_string())).await
    }

    /// Demote a voter to learner (the remaining voter count must be odd).
    pub async fn demote_voter(&self, node_id: &str) -> MetastoreResult<()> {
        self.admin(AdminOp::Demote(node_id.to_string())).await
    }

    /// Remove a node from the Raft membership entirely.
    pub async fn remove_member(&self, node_id: &str) -> MetastoreResult<()> {
        self.admin(AdminOp::Remove(node_id.to_string())).await
    }

    async fn admin(&self, op: AdminOp) -> MetastoreResult<()> {
        if self.is_leader() {
            return self.admin_local(op).await;
        }
        let leader = self
            .leader_addr()
            .ok_or_else(|| MetastoreError::Unavailable("no metastore leader".into()))?;
        let body = serde_json::to_vec(&op).map_err(|e| MetastoreError::Storage(e.to_string()))?;
        self.inner
            .node
            .transport()
            .post(&leader, &format!("{META_RPC_PREFIX}admin"), body, Duration::from_secs(60))
            .await
            .map_err(|e| MetastoreError::Unavailable(e.to_string()))?;
        Ok(())
    }

    async fn admin_local(&self, op: AdminOp) -> MetastoreResult<()> {
        let status = self.cluster_status();
        let mut voters: BTreeSet<String> = status.voters.iter().cloned().collect();
        match op {
            AdminOp::Promote(id) => {
                if !status.learners.contains(&id) && !voters.contains(&id) {
                    return Err(MetastoreError::Invalid(format!("node '{id}' is not a cluster member")));
                }
                voters.insert(id);
                self.inner.node.set_voters(voters).await
            }
            AdminOp::Demote(id) => {
                voters.remove(&id);
                self.inner.node.set_voters(voters).await
            }
            AdminOp::Remove(id) => {
                if voters.contains(&id) {
                    voters.remove(&id);
                    self.inner.node.set_voters(voters).await?;
                }
                self.inner.node.remove_node(&id).await
            }
        }
    }

    /// Handle an internal RPC. `path` is the request path; the server
    /// routes every `/_rsearch/internal/raft/*` and
    /// `/_rsearch/internal/meta/*` request here (after its token check).
    pub async fn handle_internal_rpc(&self, path: &str, body: &[u8]) -> Result<Vec<u8>, RpcFailure> {
        if let Some(kind) = path.strip_prefix(crate::raft::network::RAFT_RPC_PREFIX) {
            return self.inner.node.handle_raft_rpc(kind, body).await;
        }
        let Some(kind) = path.strip_prefix(META_RPC_PREFIX) else {
            return Err(RpcFailure {
                status: 404,
                message: "not a metastore rpc".into(),
            });
        };
        match kind {
            "heartbeat" => {
                if !self.is_leader() {
                    return Err(RpcFailure {
                        status: 503,
                        message: "not the metastore leader".into(),
                    });
                }
                let hb: Heartbeat = serde_json::from_slice(body).map_err(|e| RpcFailure {
                    status: 400,
                    message: e.to_string(),
                })?;
                let view = self.leader_heartbeat(hb).await.map_err(|e| RpcFailure {
                    status: 503,
                    message: e.to_string(),
                })?;
                serde_json::to_vec(&view).map_err(|e| RpcFailure {
                    status: 500,
                    message: e.to_string(),
                })
            }
            "admin" => {
                let op: AdminOp = serde_json::from_slice(body).map_err(|e| RpcFailure {
                    status: 400,
                    message: e.to_string(),
                })?;
                if !self.is_leader() {
                    return Err(RpcFailure {
                        status: 503,
                        message: "not the metastore leader".into(),
                    });
                }
                self.admin_local(op).await.map_err(|e| RpcFailure {
                    status: 409,
                    message: e.to_string(),
                })?;
                Ok(b"{}".to_vec())
            }
            other => self.inner.node.handle_meta_rpc(other, body).await,
        }
    }

    /// Path of the streamed snapshot RPC (handled by
    /// [`Metastore::handle_snapshot_rpc`], not `handle_internal_rpc`).
    pub fn snapshot_rpc_path() -> String {
        format!("{}snapshot", crate::raft::network::RAFT_RPC_PREFIX)
    }

    /// Where to write an inbound snapshot body before handing it over.
    pub fn snapshot_inbox(&self) -> PathBuf {
        self.inner.node.snapshot_inbox()
    }

    /// Install a snapshot a leader streamed to us: `header` is the
    /// length-prefixed envelope, `file` the data written to
    /// [`Metastore::snapshot_inbox`] (removed afterwards).
    pub async fn handle_snapshot_rpc(&self, header: &[u8], file: PathBuf) -> Result<Vec<u8>, RpcFailure> {
        self.inner.node.handle_snapshot(header, file).await
    }
}
