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

/// Numbers for `/metrics` and `_cluster/health`.
#[derive(Debug, Clone, Serialize)]
pub struct MetastoreMetrics {
    /// Current Raft term (increments with every election).
    pub term: u64,
    /// Whether this node is the leader.
    pub is_leader: bool,
    /// Whether this node knows a leader.
    pub has_leader: bool,
    /// Last log index in the local log.
    pub last_log_index: u64,
    /// Highest committed index known here.
    pub committed_index: u64,
    /// Highest index applied to the local replica.
    pub applied_index: u64,
    /// Index covered by the latest snapshot.
    pub snapshot_index: u64,
    /// Voting members.
    pub voters: u64,
    /// Non-voting members.
    pub learners: u64,
    /// Leader only: the largest number of entries any member is behind.
    pub max_follower_lag: u64,
    /// Leader only: ms since a quorum last acknowledged it.
    pub quorum_ack_age_ms: Option<u64>,
    /// Whether the local replica serves reads.
    pub ready: bool,
    /// Estimated (leader clock - local clock), ms, from heartbeats.
    pub clock_skew_ms: i64,
}

#[derive(Debug, Serialize, Deserialize)]
enum AdminOp {
    Promote(String),
    Demote(String),
    Remove(String),
    SetVoters(Vec<String>),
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

    /// Raft and replica numbers for metrics and health.
    pub fn metastore_metrics(&self) -> MetastoreMetrics {
        let m = self.inner.node.raft.metrics().borrow_watched().clone();
        let membership = m.membership_config.membership();
        let voters = membership.voter_ids().count() as u64;
        let members = membership.nodes().count() as u64;
        let last = m.last_log_index.unwrap_or(0);
        let max_follower_lag = m
            .replication
            .as_ref()
            .map(|r| {
                r.values()
                    .map(|matched| last.saturating_sub(matched.as_ref().map_or(0, |l| l.index)))
                    .max()
                    .unwrap_or(0)
            })
            .unwrap_or(0);
        MetastoreMetrics {
            term: m.current_term,
            is_leader: m.state == openraft::ServerState::Leader,
            has_leader: m.current_leader.is_some(),
            last_log_index: last,
            committed_index: m.local_committed.as_ref().map_or(0, |l| l.index),
            applied_index: m.last_applied.as_ref().map_or(0, |l| l.index),
            snapshot_index: m.snapshot.as_ref().map_or(0, |l| l.index),
            voters,
            learners: members.saturating_sub(voters),
            max_follower_lag,
            quorum_ack_age_ms: m
                .last_quorum_acked
                .as_ref()
                .map(|at| openraft::Instant::elapsed(&**at).as_millis() as u64),
            ready: self.is_ready(),
            clock_skew_ms: self.inner.liveness.clock_skew_ms(),
        }
    }

    /// Promote a learner to voter (the new voter count must be odd).
    pub async fn promote_voter(&self, node_id: &str) -> MetastoreResult<()> {
        self.admin(AdminOp::Promote(node_id.to_string())).await
    }

    /// Demote a voter to learner (the remaining voter count must be odd).
    pub async fn demote_voter(&self, node_id: &str) -> MetastoreResult<()> {
        self.admin(AdminOp::Demote(node_id.to_string())).await
    }

    /// Replace the whole voter set in one membership change (odd count
    /// required; every id must already be a member). The way to grow
    /// 1 -> 3 voters or replace a dead voter in one step.
    pub async fn set_voters(&self, voters: &[String]) -> MetastoreResult<()> {
        self.admin(AdminOp::SetVoters(voters.to_vec())).await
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
                self.inner.node.set_voters(voters, false).await
            }
            AdminOp::Demote(id) => {
                voters.remove(&id);
                self.inner.node.set_voters(voters, false).await
            }
            AdminOp::Remove(id) => {
                if voters.contains(&id) {
                    voters.remove(&id);
                    self.inner.node.set_voters(voters, false).await?;
                }
                self.inner.node.remove_node(&id).await
            }
            AdminOp::SetVoters(ids) => {
                for id in &ids {
                    if !status.learners.contains(id) && !voters.contains(id) {
                        return Err(MetastoreError::Invalid(format!("node '{id}' is not a cluster member")));
                    }
                }
                self.inner.node.set_voters(ids.into_iter().collect(), true).await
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

/// Name/metadata header of a pushed backup.
#[derive(Debug, Serialize, Deserialize)]
struct BackupHeader {
    name: String,
}

fn valid_backup_name(name: &str) -> bool {
    name.starts_with("meta-")
        && name.ends_with(".snap")
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '.')
}

impl Metastore {
    /// Whether the cluster is in restore safe mode.
    pub async fn safe_mode(&self) -> MetastoreResult<bool> {
        self.read(|t| crate::state::apply_cluster::safe_mode(t)).await
    }

    /// Enter or leave restore safe mode.
    pub async fn set_safe_mode(&self, on: bool) -> MetastoreResult<()> {
        self.propose(crate::state::command::Command::SetSafeMode { on }).await?;
        Ok(())
    }

    /// Dump the local replica (one table or all) as rows.
    pub async fn dump(&self, table: Option<String>) -> MetastoreResult<Vec<crate::offline::DumpRow>> {
        self.read(move |t| Ok(crate::offline::dump_rows(t, table.as_deref())))
            .await?
    }

    /// One row of the local replica (see `offline::get`).
    pub async fn get_row(&self, table: &str, key: &str) -> MetastoreResult<Option<serde_json::Value>> {
        let (table, key) = (table.to_string(), key.to_string());
        self.read(move |t| Ok(crate::offline::get_row(t, &table, &key)))
            .await?
    }

    /// Write a consistent backup of the replica into `dir`
    /// (`meta-<unix ms>-<applied index>.snap`) and keep the newest `keep`.
    /// Returns the file written.
    pub async fn export_backup(&self, dir: &std::path::Path, keep: usize) -> MetastoreResult<PathBuf> {
        let store = self.inner.node.store.clone();
        let dir = dir.to_path_buf();
        let applied = self.inner.node.applied_index();
        tokio::task::spawn_blocking(move || {
            std::fs::create_dir_all(&dir)?;
            let name = format!("meta-{}-{applied}.snap", Self::now_ms());
            let tmp = dir.join(format!("{name}.tmp"));
            store.export_with(&tmp, |_| Ok(()))?;
            let path = dir.join(&name);
            std::fs::rename(&tmp, &path)?;
            prune_backups(&dir, keep)?;
            Ok::<_, MetastoreError>(path)
        })
        .await
        .map_err(|e| MetastoreError::Storage(e.to_string()))?
    }

    /// Header for pushing `backup` to a peer with
    /// [`PeerTransport::post_file`] to [`Metastore::backup_rpc_path`].
    pub fn backup_header(backup: &std::path::Path) -> Vec<u8> {
        let name = backup
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        serde_json::to_vec(&BackupHeader { name }).unwrap_or_default()
    }

    /// Path of the streamed backup-push RPC.
    pub fn backup_rpc_path() -> String {
        format!("{META_RPC_PREFIX}backup")
    }

    /// Where an inbound backup body should be written first.
    pub fn backup_inbox(&self) -> PathBuf {
        self.inner
            .node
            .meta_dir()
            .join(format!("incoming-backup-{}.tmp", uuid::Uuid::new_v4()))
    }

    /// Accept a backup a leader pushed: move it into `dir` and prune.
    pub async fn accept_backup(
        &self,
        header: &[u8],
        file: PathBuf,
        dir: &std::path::Path,
        keep: usize,
    ) -> Result<Vec<u8>, RpcFailure> {
        let fail = |status: u16, e: &dyn std::fmt::Display| RpcFailure {
            status,
            message: e.to_string(),
        };
        let header: BackupHeader = serde_json::from_slice(header).map_err(|e| fail(400, &e))?;
        if !valid_backup_name(&header.name) {
            let _ = std::fs::remove_file(&file);
            return Err(fail(400, &"invalid backup name"));
        }
        std::fs::create_dir_all(dir).map_err(|e| fail(500, &e))?;
        std::fs::rename(&file, dir.join(&header.name)).map_err(|e| fail(500, &e))?;
        prune_backups(dir, keep).map_err(|e| fail(500, &e))?;
        Ok(b"{}".to_vec())
    }
}

impl Metastore {
    /// Push a backup file to every other voter (leader backup job).
    /// Returns the ids of voters the push failed for.
    pub async fn push_backup_to_voters(&self, backup: &std::path::Path) -> MetastoreResult<Vec<String>> {
        let status = self.cluster_status();
        let addrs: std::collections::HashMap<String, String> = self
            .list_nodes()
            .await?
            .into_iter()
            .filter_map(|n| n.address.map(|a| (n.id, a)))
            .collect();
        let header = Self::backup_header(backup);
        let mut failed = Vec::new();
        for voter in status.voters.iter().filter(|v| **v != status.node_id) {
            let Some(addr) = addrs.get(voter) else {
                failed.push(voter.clone());
                continue;
            };
            let pushed = self
                .inner
                .node
                .transport()
                .post_file(
                    addr,
                    &Self::backup_rpc_path(),
                    header.clone(),
                    backup.to_path_buf(),
                    Duration::from_secs(600),
                )
                .await;
            if let Err(e) = pushed {
                tracing::warn!(voter = %voter, error = %e, "metastore backup push failed");
                failed.push(voter.clone());
            }
        }
        Ok(failed)
    }
}

/// Keep the newest `keep` backups in `dir` (names sort by time).
fn prune_backups(dir: &std::path::Path, keep: usize) -> std::io::Result<()> {
    let mut names: Vec<String> = std::fs::read_dir(dir)?
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| valid_backup_name(n))
        .collect();
    // meta-<ms>-<index>.snap: sort by the numeric timestamp.
    names.sort_by_key(|n| {
        n.trim_start_matches("meta-")
            .split('-')
            .next()
            .and_then(|ms| ms.parse::<u64>().ok())
            .unwrap_or(0)
    });
    let excess = names.len().saturating_sub(keep.max(1));
    for n in names.into_iter().take(excess) {
        std::fs::remove_file(dir.join(n))?;
    }
    Ok(())
}
