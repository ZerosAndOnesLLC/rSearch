//! The embedded, Raft-replicated metastore handle: streams, splits,
//! nodes, placement, auth, routing rules, alerts and scroll contexts.
//!
//! Writes are replicated commands (proposed locally on the leader or
//! forwarded to it); reads are served from the local replica, with a
//! read-index barrier where a stale answer would be wrong. See
//! `docs/raft-metastore.md`.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use redb::ReadTransaction;
use tracing::{info, warn};

use crate::error::{MetastoreError, MetastoreResult};
use crate::liveness::Liveness;
use crate::raft::network::PeerTransport;
use crate::raft::node::{RaftNode, RaftOptions};
use crate::state::command::{Command, Reply, Request};
use crate::state::txn::StoreResult;

/// How a node joins or forms the metastore cluster, and where it keeps
/// its replica.
#[derive(Debug, Clone)]
pub struct MetastoreOptions {
    /// This node's id (stable; persisted and checked at startup).
    pub node_id: String,
    /// This node's advertised internal address.
    pub advertise_addr: String,
    /// Directory for the replica (`<data_dir>/meta`).
    pub meta_dir: PathBuf,
    /// Addresses of existing members to join through.
    pub seed_nodes: Vec<String>,
    /// Node ids forming a brand-new cluster (read once, on an empty node).
    pub initial_voters: Vec<String>,
    /// Form a one-node cluster on an empty node (dev / single node).
    pub bootstrap_single_node: bool,
    /// Raft heartbeat interval, ms.
    pub heartbeat_ms: u64,
    /// Raft election timeout lower bound, ms.
    pub election_timeout_ms: u64,
    /// Log entries between automatic snapshots.
    pub snapshot_every_logs: u64,
    /// Upper bound for one write (including forwarding and leader changes).
    pub write_timeout: Duration,
    /// Upper bound for one read-index barrier.
    pub read_index_timeout: Duration,
}

/// Proof (as of when it was taken) that this node led the cluster in
/// `term`. Control-plane writes carry it; the state machine rejects them
/// once a newer term has started, so work begun by a deposed leader can
/// never commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeadershipGuard {
    /// The Raft term this leadership belongs to.
    pub term: u64,
}

pub(crate) struct Inner {
    pub(crate) node: RaftNode,
    pub(crate) liveness: Liveness,
    pub(crate) ready: AtomicBool,
    pub(crate) write_timeout: Duration,
    pub(crate) read_index_timeout: Duration,
    /// When the leader last persisted coarse `last_seen` for live nodes.
    pub(crate) last_touch: std::sync::Mutex<Option<Instant>>,
}

/// Metadata store shared by every node role. Cloning is cheap.
#[derive(Clone)]
pub struct Metastore {
    pub(crate) inner: Arc<Inner>,
}

impl Metastore {
    /// Open the local replica and form, join or rejoin the cluster.
    /// Reads are refused (`Unavailable`) until this replica has caught up
    /// with the leader's commit index ([`Metastore::wait_ready`]).
    pub async fn open(opts: MetastoreOptions, transport: Arc<dyn PeerTransport>) -> MetastoreResult<Self> {
        let raft_opts = RaftOptions {
            node_id: opts.node_id,
            advertise_addr: opts.advertise_addr,
            meta_dir: opts.meta_dir,
            seed_nodes: opts.seed_nodes,
            initial_voters: opts.initial_voters,
            bootstrap_single_node: opts.bootstrap_single_node,
            heartbeat_ms: opts.heartbeat_ms,
            election_timeout_ms: opts.election_timeout_ms,
            snapshot_every_logs: opts.snapshot_every_logs,
        };
        let node = RaftNode::open(raft_opts.clone(), transport).await?;
        let ms = Self {
            inner: Arc::new(Inner {
                node,
                liveness: Liveness::default(),
                ready: AtomicBool::new(false),
                write_timeout: opts.write_timeout,
                read_index_timeout: opts.read_index_timeout,
                last_touch: std::sync::Mutex::new(None),
            }),
        };
        let weak = Arc::downgrade(&ms.inner);
        tokio::spawn(async move {
            // Form or join (retrying until it works), then wait until the
            // replica has applied through a leader-confirmed read index.
            loop {
                let Some(inner) = weak.upgrade() else { return };
                match inner.node.form_or_join(&raft_opts).await {
                    Ok(()) => break,
                    Err(e) => warn!(error = %e, "metastore cluster formation failed; retrying"),
                }
                drop(inner);
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
            loop {
                let Some(inner) = weak.upgrade() else { return };
                match inner.node.linearize(Duration::from_secs(5)).await {
                    Ok(()) => {
                        inner.ready.store(true, Ordering::Release);
                        info!("metastore replica caught up; serving reads");
                        return;
                    }
                    Err(e) => warn!(error = %e, "metastore replica not ready yet"),
                }
                drop(inner);
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
        Ok(ms)
    }

    /// Wait until the replica serves reads, up to `timeout`.
    pub async fn wait_ready(&self, timeout: Duration) -> MetastoreResult<()> {
        let deadline = Instant::now() + timeout;
        while !self.is_ready() {
            if Instant::now() >= deadline {
                return Err(MetastoreError::Unavailable(
                    "metastore replica has not caught up with the cluster".into(),
                ));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Ok(())
    }

    /// Whether the replica has caught up and serves reads.
    pub fn is_ready(&self) -> bool {
        self.inner.ready.load(Ordering::Acquire)
    }

    /// This node's id.
    pub fn node_id(&self) -> &str {
        &self.inner.node.node_id
    }

    /// Stop Raft (call before process exit).
    pub async fn shutdown(&self) {
        self.inner.node.shutdown().await;
    }

    pub(crate) fn now_ms() -> i64 {
        crate::raft::node::now_ms()
    }

    // ---- write helpers ----

    pub(crate) async fn propose(&self, cmd: Command) -> MetastoreResult<Reply> {
        let req = Request {
            now_ms: Self::now_ms(),
            fence_term: None,
            cmd,
            req_id: None,
        };
        let reply = self.inner.node.write(req, self.inner.write_timeout).await?;
        Ok(reply.into_result()?)
    }

    /// Propose a control-plane command under `guard`'s leadership term.
    pub(crate) async fn propose_fenced(&self, guard: &LeadershipGuard, cmd: Command) -> MetastoreResult<Reply> {
        let req = Request {
            now_ms: Self::now_ms(),
            fence_term: Some(guard.term),
            cmd,
            req_id: None,
        };
        let reply = self.inner.node.write(req, self.inner.write_timeout).await?;
        Ok(reply.into_result()?)
    }

    // ---- read helpers ----

    fn check_ready(&self) -> MetastoreResult<()> {
        if self.is_ready() {
            Ok(())
        } else {
            Err(MetastoreError::Unavailable(
                "metastore replica is still catching up".into(),
            ))
        }
    }

    /// Read the local replica (possibly slightly stale).
    pub(crate) async fn read<R, F>(&self, f: F) -> MetastoreResult<R>
    where
        R: Send + 'static,
        F: FnOnce(&ReadTransaction) -> StoreResult<R> + Send + 'static,
    {
        self.check_ready()?;
        let store = self.inner.node.store.clone();
        tokio::task::spawn_blocking(move || store.read(f))
            .await
            .map_err(|e| MetastoreError::Storage(e.to_string()))?
            .map_err(Into::into)
    }

    /// Linearizable read: wait for the leader-confirmed read index, then
    /// read locally.
    pub(crate) async fn read_linear<R, F>(&self, f: F) -> MetastoreResult<R>
    where
        R: Send + 'static,
        F: FnOnce(&ReadTransaction) -> StoreResult<R> + Send + 'static,
    {
        self.inner.node.linearize(self.inner.read_index_timeout).await?;
        let store = self.inner.node.store.clone();
        tokio::task::spawn_blocking(move || store.read(f))
            .await
            .map_err(|e| MetastoreError::Storage(e.to_string()))?
            .map_err(Into::into)
    }

    /// Local read; on a miss (`None`), retry once linearizably before
    /// concluding the row does not exist (e.g. a session created on
    /// another node a moment ago).
    pub(crate) async fn read_or_linear<R, F>(&self, f: F) -> MetastoreResult<Option<R>>
    where
        R: Send + 'static,
        F: Fn(&ReadTransaction) -> StoreResult<Option<R>> + Send + Sync + Clone + 'static,
    {
        if let Some(hit) = self.read(f.clone()).await? {
            return Ok(Some(hit));
        }
        self.read_linear(f).await
    }
}

/// Unexpected reply shape: a bug, surfaced as a storage error.
pub(crate) fn unexpected(reply: Reply) -> MetastoreError {
    MetastoreError::Storage(format!("unexpected metastore reply: {reply:?}"))
}
