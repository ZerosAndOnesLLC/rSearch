//! The local Raft node: startup (bootstrap / join / restart), the write
//! path (propose locally or forward to the leader), linearizable read
//! barriers, leadership, and the inbound RPC handlers.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use openraft::error::{ClientWriteError, RaftError};
use openraft::raft::{AppendEntriesRequest, StreamAppendResult, TransferLeaderRequest, VoteRequest};
use openraft::async_runtime::watch::WatchReceiver;
use openraft::{ReadPolicy, ServerState};
use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use super::log_store::LogStore;
use super::network::{
    ClusterId, Envelope, NetworkFactory, PeerTransport, RpcKind, SnapshotHeader,
    TransportError,
};
use super::state_machine::{SnapshotFile, StateMachine};
use super::types::{MetaNode, Raft, TypeConfig};
use crate::error::{MetastoreError, MetastoreResult};
use crate::state::command::{Reply, Request};
use crate::state::store::StateStore;

/// Path prefix of the metastore's own node-to-node calls.
pub const META_RPC_PREFIX: &str = "/_rsearch/internal/meta/";

/// How the local node joins or forms the cluster.
#[derive(Debug, Clone)]
pub struct RaftOptions {
    /// This node's id (stable; persisted and checked at startup).
    pub node_id: String,
    /// This node's advertised internal address (`http(s)://host:port`).
    pub advertise_addr: String,
    /// Directory holding `raft.redb`, `state.redb`, snapshots and ids.
    pub meta_dir: PathBuf,
    /// Addresses of existing members to join through.
    pub seed_nodes: Vec<String>,
    /// Node ids forming a brand-new cluster (read only on an empty node).
    pub initial_voters: Vec<String>,
    /// Form a one-node cluster on an empty node (dev / single node).
    pub bootstrap_single_node: bool,
    /// Raft heartbeat interval.
    pub heartbeat_ms: u64,
    /// Election timeout lower bound (upper = 2x).
    pub election_timeout_ms: u64,
    /// Log entries between automatic snapshots.
    pub snapshot_every_logs: u64,
}

/// A write accepted by the leader: the reply and the entry's log index.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct WriteOutcome {
    pub(crate) reply: Reply,
    pub(crate) log_index: u64,
}

/// Identity a node reports to seeds probing it.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct WhoAmI {
    pub(crate) node_id: String,
    /// Empty until the node belongs to a cluster.
    pub(crate) cluster_uuid: String,
}

/// Join request (learner admission).
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct JoinRequest {
    pub(crate) node_id: String,
    pub(crate) addr: String,
}

/// Errors an inbound RPC answers with (status + message).
#[derive(Debug)]
pub struct RpcFailure {
    /// HTTP status to answer with.
    pub status: u16,
    /// Message body.
    pub message: String,
}

impl RpcFailure {
    fn new(status: u16, message: impl std::fmt::Display) -> Self {
        Self {
            status,
            message: message.to_string(),
        }
    }
}

pub(crate) fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn unavailable(msg: impl std::fmt::Display) -> MetastoreError {
    MetastoreError::Unavailable(msg.to_string())
}

/// Owns the Raft instance and the runtime it runs on.
pub(crate) struct RaftNode {
    pub(crate) raft: Raft,
    pub(crate) store: StateStore,
    pub(crate) node_id: String,
    pub(crate) addr: String,
    transport: Arc<dyn PeerTransport>,
    cluster: ClusterId,
    meta_dir: PathBuf,
    /// An empty node may adopt the cluster id from inbound Raft traffic
    /// only while it is a non-initializing initial voter that found no
    /// formed cluster among its seeds (a genuine fresh formation). A wiped
    /// node of an existing cluster must rejoin through `join` instead.
    adopt_allowed: std::sync::atomic::AtomicBool,
    /// Raft's own runtime, so merge/search load cannot starve heartbeats.
    runtime: std::sync::Mutex<Option<tokio::runtime::Runtime>>,
}

impl Drop for RaftNode {
    fn drop(&mut self) {
        // Dropping a runtime inside async code panics; shutting it down in
        // the background is allowed anywhere.
        let rt = self.runtime.lock().unwrap_or_else(|p| p.into_inner()).take();
        if let Some(rt) = rt {
            rt.shutdown_background();
        }
    }
}

/// Reject formation settings that can never work, before going async.
fn validate_formation(opts: &RaftOptions) -> MetastoreResult<()> {
    if opts.bootstrap_single_node {
        if !opts.initial_voters.is_empty() || !opts.seed_nodes.is_empty() {
            return Err(MetastoreError::Config(
                "cluster.bootstrap_single_node excludes initial_voters and seed_nodes".into(),
            ));
        }
        return Ok(());
    }
    if opts.initial_voters.iter().any(|v| v == &opts.node_id) {
        match opts.initial_voters.len() {
            1 | 3 | 5 | 7 => {}
            n => {
                return Err(MetastoreError::Config(format!(
                    "cluster.initial_voters has {n} entries; use 1, 3, 5 or 7 (an even count \
                     adds no fault tolerance)"
                )));
            }
        }
        if opts.initial_voters.len() > 1 && opts.seed_nodes.is_empty() {
            return Err(MetastoreError::Config(
                "cluster.initial_voters needs cluster.seed_nodes to find the other voters".into(),
            ));
        }
        return Ok(());
    }
    if opts.seed_nodes.is_empty() {
        return Err(MetastoreError::Config(
            "this node has no metastore state: set cluster.seed_nodes to join a cluster, \
             cluster.initial_voters to form one, or cluster.bootstrap_single_node = true"
                .into(),
        ));
    }
    Ok(())
}

/// Remove partial files a crash or cancelled transfer left behind.
fn cleanup_leftovers(meta_dir: &Path) {
    let remove_matching = |dir: &Path, pred: &dyn Fn(&str) -> bool| {
        if let Ok(entries) = std::fs::read_dir(dir) {
            for e in entries.flatten() {
                let name = e.file_name().to_string_lossy().into_owned();
                if pred(&name) {
                    let _ = std::fs::remove_file(e.path());
                }
            }
        }
    };
    remove_matching(&meta_dir.join("snapshots"), &|n| {
        n.starts_with("incoming-") || n.starts_with("building") || n.ends_with(".tmp")
    });
    remove_matching(meta_dir, &|n| {
        n.starts_with("incoming-backup-") || n.ends_with(".redb.installing")
    });
}

fn read_id_file(path: &Path) -> std::io::Result<Option<String>> {
    match std::fs::read_to_string(path) {
        Ok(s) => Ok(Some(s.trim().to_string()).filter(|s| !s.is_empty())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

fn write_id_file(path: &Path, value: &str) -> std::io::Result<()> {
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, value)?;
    std::fs::File::open(&tmp)?.sync_all()?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}

impl RaftNode {
    pub(crate) async fn open(opts: RaftOptions, transport: Arc<dyn PeerTransport>) -> MetastoreResult<Self> {
        std::fs::create_dir_all(&opts.meta_dir)?;
        let id_path = opts.meta_dir.join("node_id");
        match read_id_file(&id_path)? {
            Some(stored) if stored != opts.node_id => {
                return Err(MetastoreError::Config(format!(
                    "data dir belongs to node '{stored}' but this node is configured as '{}'; \
                     a node id must never change (and never be reused)",
                    opts.node_id
                )));
            }
            Some(_) => {}
            None => write_id_file(&id_path, &opts.node_id)?,
        }
        let cluster: ClusterId = Arc::new(std::sync::RwLock::new(
            read_id_file(&opts.meta_dir.join("cluster_uuid"))?.unwrap_or_default(),
        ));

        cleanup_leftovers(&opts.meta_dir);
        let store = StateStore::open(&opts.meta_dir.join("state.redb"))?;
        let log_store = LogStore::open(&opts.meta_dir.join("raft.redb"))?;
        let sm = StateMachine::new(store.clone(), &opts.meta_dir.join("snapshots"))?;
        let config = openraft::Config {
            cluster_name: "rsearch-metastore".into(),
            heartbeat_interval: opts.heartbeat_ms,
            election_timeout_min: opts.election_timeout_ms,
            election_timeout_max: opts.election_timeout_ms * 2,
            enable_pre_vote: Some(true),
            snapshot_policy: openraft::SnapshotPolicy::LogsSinceLast(opts.snapshot_every_logs),
            max_in_snapshot_log_to_keep: 1_000,
            ..Default::default()
        }
        .validate()
        .map_err(|e| MetastoreError::Config(e.to_string()))?;
        let network = NetworkFactory {
            transport: transport.clone(),
            cluster: cluster.clone(),
        };
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("rsearch-raft")
            .enable_all()
            .build()?;
        let node_id = opts.node_id.clone();
        let raft = runtime
            .spawn(async move { Raft::new(node_id, Arc::new(config), network, log_store, sm).await })
            .await
            .map_err(|e| unavailable(e))?
            .map_err(|e| MetastoreError::Config(e.to_string()))?;

        let node = Self {
            raft,
            store,
            node_id: opts.node_id.clone(),
            addr: opts.advertise_addr.clone(),
            transport,
            cluster,
            meta_dir: opts.meta_dir.clone(),
            adopt_allowed: std::sync::atomic::AtomicBool::new(false),
            runtime: std::sync::Mutex::new(Some(runtime)),
        };
        if !node.raft.is_initialized().await.map_err(unavailable)? && !node.force_bootstrap() {
            validate_formation(&opts)?;
        }
        Ok(node)
    }

    fn set_cluster(&self, uuid: &str) -> std::io::Result<()> {
        let mut guard = self.cluster.write().unwrap_or_else(|p| p.into_inner());
        if guard.as_str() != uuid {
            write_id_file(&self.meta_dir.join("cluster_uuid"), uuid)?;
            *guard = uuid.to_string();
        }
        Ok(())
    }

    pub(crate) fn cluster_uuid(&self) -> String {
        self.cluster.read().unwrap_or_else(|p| p.into_inner()).clone()
    }

    /// Bootstrap, join, or (with existing state) simply resume. Runs in
    /// the background after `open` (peers must already be able to reach
    /// this node's RPC endpoints); retries until it succeeds.
    pub(crate) async fn form_or_join(&self, opts: &RaftOptions) -> MetastoreResult<()> {
        if self.raft.is_initialized().await.map_err(unavailable)? {
            return Ok(());
        }
        let forced = self.force_bootstrap();
        if opts.bootstrap_single_node || forced {
            let uuid = uuid::Uuid::new_v4().to_string();
            self.set_cluster(&uuid)?;
            let mut members = BTreeMap::new();
            members.insert(self.node_id.clone(), MetaNode { addr: self.addr.clone() });
            self.raft.initialize(members).await.map_err(unavailable)?;
            if forced {
                self.seal_recovered_state().await?;
                std::fs::remove_file(self.meta_dir.join(crate::offline::FORCE_BOOTSTRAP))?;
                warn!(
                    node = %self.node_id,
                    cluster = %uuid,
                    "formed a NEW single-voter metastore cluster from recovered state; \
                     wipe meta/ on every other node and rejoin it via cluster.seed_nodes"
                );
            } else {
                info!(node = %self.node_id, cluster = %uuid, "formed single-node metastore cluster");
            }
            return Ok(());
        }
        if opts.initial_voters.iter().any(|v| v == &self.node_id) {
            return self.bootstrap_voters(opts).await;
        }
        self.join_via_seeds(opts).await
    }

    /// Form a fresh multi-voter cluster: the lowest voter id resolves every
    /// voter's address through the seeds and initializes; the others wait
    /// to be contacted (adopting the cluster id from the first envelope).
    async fn bootstrap_voters(&self, opts: &RaftOptions) -> MetastoreResult<()> {
        // initial_voters only forms a brand-new cluster. An empty node whose
        // seeds already belong to one (its meta/ was wiped, or it was added
        // later) must join instead of forming a second, empty cluster.
        if self.formed_cluster_among_seeds(opts).await.is_some() {
            warn!(
                node = %self.node_id,
                "cluster.initial_voters lists this node but its seeds already form a cluster; \
                 joining as a learner instead"
            );
            return self.join_via_seeds(opts).await;
        }
        let lowest = opts.initial_voters.iter().min().cloned().unwrap_or_default();
        if lowest != self.node_id {
            self.adopt_allowed.store(true, std::sync::atomic::Ordering::Release);
            info!(node = %self.node_id, initializer = %lowest, "waiting for the initial voter to form the cluster");
            return Ok(());
        }
        let mut members: BTreeMap<String, MetaNode> = BTreeMap::new();
        members.insert(self.node_id.clone(), MetaNode { addr: self.addr.clone() });
        while members.len() < opts.initial_voters.len() {
            for seed in &opts.seed_nodes {
                if let Ok(who) = self.whoami(seed).await {
                    if !who.cluster_uuid.is_empty() {
                        warn!(seed = %seed, "a seed already belongs to a cluster; joining it instead");
                        return self.join_via_seeds(opts).await;
                    }
                    if opts.initial_voters.contains(&who.node_id) {
                        members
                            .entry(who.node_id)
                            .or_insert_with(|| MetaNode { addr: seed.clone() });
                    }
                }
            }
            if members.len() >= opts.initial_voters.len() {
                break;
            }
            warn!(
                have = ?members.keys().collect::<Vec<_>>(),
                want = ?opts.initial_voters,
                "waiting to reach every initial voter via cluster.seed_nodes"
            );
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        let uuid = uuid::Uuid::new_v4().to_string();
        self.set_cluster(&uuid)?;
        self.raft.initialize(members).await.map_err(unavailable)?;
        info!(node = %self.node_id, cluster = %uuid, "formed metastore cluster from initial_voters");
        Ok(())
    }

    async fn whoami(&self, addr: &str) -> Result<WhoAmI, TransportError> {
        let path = format!("{META_RPC_PREFIX}whoami");
        let body = self.transport.post(addr, &path, Vec::new(), Duration::from_secs(5)).await?;
        serde_json::from_slice(&body).map_err(|e| TransportError::Unreachable(e.to_string()))
    }

    /// The cluster id of the first reachable seed that already belongs to
    /// a cluster, if any.
    async fn formed_cluster_among_seeds(&self, opts: &RaftOptions) -> Option<String> {
        for seed in &opts.seed_nodes {
            if let Ok(who) = self.whoami(seed).await
                && who.node_id != self.node_id
                && !who.cluster_uuid.is_empty()
            {
                return Some(who.cluster_uuid);
            }
        }
        None
    }

    /// After a forced (recovery) bootstrap the recovered rows exist only in
    /// this node's state, in no log entry. Snapshot them and purge the log
    /// so every node that joins later must install the snapshot instead of
    /// replaying an incomplete log onto an empty replica.
    async fn seal_recovered_state(&self) -> MetastoreResult<()> {
        let last = self
            .raft
            .metrics()
            .borrow_watched()
            .last_log_index
            .unwrap_or(0);
        let timeout = Some(Duration::from_secs(120));
        self.raft
            .wait(timeout)
            .applied_index_at_least(Some(last), "recovered state applied")
            .await
            .map_err(unavailable)?;
        self.raft.trigger().snapshot().await.map_err(unavailable)?;
        self.raft
            .wait(timeout)
            .metrics(
                |m| m.snapshot.as_ref().is_some_and(|s| s.index >= last),
                "recovered state snapshotted",
            )
            .await
            .map_err(unavailable)?;
        self.raft.trigger().purge_log(last).await.map_err(unavailable)?;
        self.raft
            .wait(timeout)
            .metrics(
                |m| m.purged.as_ref().is_some_and(|p| p.index >= last),
                "log purged through the recovered state",
            )
            .await
            .map_err(unavailable)?;
        Ok(())
    }

    /// Ask the seeds (any member forwards to the leader) to add this node
    /// as a learner. Retries until admitted.
    async fn join_via_seeds(&self, opts: &RaftOptions) -> MetastoreResult<()> {
        let req = serde_json::to_vec(&JoinRequest {
            node_id: self.node_id.clone(),
            addr: self.addr.clone(),
        })
        .map_err(|e| unavailable(e))?;
        let path = format!("{META_RPC_PREFIX}join");
        loop {
            for seed in &opts.seed_nodes {
                match self.transport.post(seed, &path, req.clone(), Duration::from_secs(30)).await {
                    Ok(body) => {
                        let uuid = String::from_utf8_lossy(&body).trim().to_string();
                        self.set_cluster(&uuid)?;
                        info!(node = %self.node_id, via = %seed, cluster = %uuid, "joined metastore cluster as learner");
                        return Ok(());
                    }
                    Err(e) => warn!(seed = %seed, error = %e, "metastore join attempt failed"),
                }
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }

    // ---- leadership ----

    /// (is leader, current term, leader id).
    pub(crate) fn leadership(&self) -> (bool, u64, Option<String>) {
        let m = self.raft.metrics().borrow_watched().clone();
        let leader = m.state == ServerState::Leader;
        (leader, m.current_term, m.current_leader.clone())
    }

    pub(crate) fn leader_addr(&self) -> Option<(String, String)> {
        let m = self.raft.metrics().borrow_watched().clone();
        let leader = m.current_leader.clone()?;
        let node = m.membership_config.membership().get_node(&leader)?.clone();
        Some((leader, node.addr))
    }

    pub(crate) fn applied_index(&self) -> u64 {
        self.raft
            .metrics()
            .borrow_watched()
            .last_applied
            .as_ref()
            .map_or(0, |l| l.index)
    }

    /// Wait until the local state machine has applied `index`.
    pub(crate) async fn wait_applied(&self, index: u64, timeout: Duration) -> MetastoreResult<()> {
        if self.applied_index() >= index {
            return Ok(());
        }
        self.raft
            .wait(Some(timeout))
            .applied_index_at_least(Some(index), "metastore read-your-writes")
            .await
            .map(|_| ())
            .map_err(|e| unavailable(format!("metastore did not catch up: {e}")))
    }

    // ---- writes ----

    /// Propose `req`: locally when leader, else forwarded to the leader
    /// (never for fenced control-plane commands). Waits until the entry is
    /// applied locally, so the caller reads its own write.
    pub(crate) async fn write(&self, mut req: Request, timeout: Duration) -> MetastoreResult<Reply> {
        let deadline = Instant::now() + timeout;
        // One id for every attempt of this write (see Request::req_id).
        req.req_id.get_or_insert_with(|| uuid::Uuid::new_v4().simple().to_string());
        loop {
            req.now_ms = now_ms();
            match self.raft.client_write(req.clone()).await {
                Ok(resp) => return Ok(resp.data),
                Err(RaftError::APIError(ClientWriteError::ForwardToLeader(f))) => {
                    if req.fence_term.is_some() {
                        return Err(MetastoreError::NotLeader);
                    }
                    if let Some(addr) = f.leader_node.as_ref().map(|n| n.addr.clone())
                        && let Some(leader) = f.leader_id.clone()
                    {
                        match self.forward(&leader, &addr, &req, deadline).await {
                            Ok(outcome) => {
                                self.wait_applied(outcome.log_index, remaining(deadline)).await?;
                                return Ok(outcome.reply);
                            }
                            Err(e) if Instant::now() < deadline => {
                                warn!(leader = %leader, error = %e, "forwarded metastore write failed; retrying");
                            }
                            Err(e) => return Err(e),
                        }
                    }
                }
                Err(RaftError::APIError(ClientWriteError::LogEntryDiscarded(_))) => {
                    // Outcome unknown. Commands are idempotent or
                    // conditional, so a retry is safe.
                }
                Err(e) => return Err(unavailable(e)),
            }
            if Instant::now() >= deadline {
                return Err(unavailable("no metastore leader (quorum lost?)"));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn forward(
        &self,
        leader: &str,
        addr: &str,
        req: &Request,
        deadline: Instant,
    ) -> MetastoreResult<WriteOutcome> {
        let body = serde_json::to_vec(&Envelope {
            target: leader.to_string(),
            cluster: self.cluster_uuid(),
            msg: req,
        })
        .map_err(unavailable)?;
        let path = format!("{META_RPC_PREFIX}write");
        let resp = self
            .transport
            .post(addr, &path, body, remaining(deadline))
            .await
            .map_err(unavailable)?;
        serde_json::from_slice(&resp).map_err(unavailable)
    }

    // ---- reads ----

    /// The leader-confirmed read index (a quorum round-trip): every write
    /// acknowledged before this call is at or below it.
    pub(crate) async fn cluster_read_index(&self, timeout: Duration) -> MetastoreResult<u64> {
        let deadline = Instant::now() + timeout;
        loop {
            let (is_leader, _, _) = self.leadership();
            if is_leader {
                match self.read_index().await {
                    Ok(index) => return Ok(index),
                    Err(e) if Instant::now() >= deadline => return Err(e),
                    Err(_) => {}
                }
            } else if let Some((leader, addr)) = self.leader_addr() {
                let body = serde_json::to_vec(&Envelope {
                    target: leader,
                    cluster: self.cluster_uuid(),
                    msg: (),
                })
                .map_err(unavailable)?;
                let path = format!("{META_RPC_PREFIX}read_index");
                match self.transport.post(&addr, &path, body, remaining(deadline)).await {
                    Ok(resp) => return serde_json::from_slice(&resp).map_err(unavailable),
                    Err(e) if Instant::now() >= deadline => return Err(unavailable(e)),
                    Err(_) => {}
                }
            }
            if Instant::now() >= deadline {
                return Err(unavailable("no metastore leader for a read index"));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Make the next local read linearizable: confirm the read index with
    /// the leader and wait until it is applied here.
    pub(crate) async fn linearize(&self, timeout: Duration) -> MetastoreResult<()> {
        let deadline = Instant::now() + timeout;
        let index = self.cluster_read_index(timeout).await?;
        self.wait_applied(index, remaining(deadline)).await
    }

    /// The leader's confirmed read index (leader only).
    async fn read_index(&self) -> MetastoreResult<u64> {
        let state = self
            .raft
            .ensure_linearizable(ReadPolicy::ReadIndex)
            .await
            .map_err(unavailable)?;
        Ok(state.index())
    }

    // ---- membership ----

    pub(crate) async fn add_learner(&self, node_id: &str, addr: &str) -> MetastoreResult<()> {
        self.raft
            .add_learner(node_id.to_string(), MetaNode { addr: addr.to_string() }, false)
            .await
            .map_err(|e| match e.forward_to_leader() {
                Some(_) => MetastoreError::NotLeader,
                None => unavailable(e),
            })?;
        Ok(())
    }

    /// Replace the voter set (joint consensus makes a multi-node change
    /// safe in one call). `require_odd` refuses even targets; single-step
    /// changes pass false, since growing 1 -> 3 or replacing a voter must
    /// cross an even count.
    pub(crate) async fn set_voters(
        &self,
        voters: std::collections::BTreeSet<String>,
        require_odd: bool,
    ) -> MetastoreResult<()> {
        if voters.is_empty() {
            return Err(MetastoreError::Config("refusing an empty voter set".into()));
        }
        if voters.len() % 2 == 0 {
            if require_odd {
                return Err(MetastoreError::Config(format!(
                    "refusing {} voters: use an odd count (1, 3, 5, 7)",
                    voters.len()
                )));
            }
            warn!(
                voters = voters.len(),
                "metastore now has an even number of voters (no extra fault tolerance); \
                 finish the change to an odd count"
            );
        }
        self.raft
            .change_membership(voters, true)
            .await
            .map_err(|e| match e.forward_to_leader() {
                Some(_) => MetastoreError::NotLeader,
                None => unavailable(e),
            })?;
        Ok(())
    }

    /// Record a member's new advertised address (it changed its
    /// `node.advertise_addr`, e.g. after enabling TLS). Leader only.
    pub(crate) async fn update_node_addr(&self, node_id: &str, addr: &str) -> MetastoreResult<()> {
        use openraft::ChangeMembers;
        let m = self.raft.metrics().borrow_watched().clone();
        let current = m.membership_config.membership().get_node(&node_id.to_string()).cloned();
        match current {
            Some(node) if node.addr != addr => {}
            _ => return Ok(()),
        }
        let mut nodes = BTreeMap::new();
        nodes.insert(node_id.to_string(), MetaNode { addr: addr.to_string() });
        self.raft
            .change_membership(ChangeMembers::SetNodes(nodes), false)
            .await
            .map_err(|e| match e.forward_to_leader() {
                Some(_) => MetastoreError::NotLeader,
                None => unavailable(e),
            })?;
        info!(node = node_id, addr, "updated a metastore member's address");
        Ok(())
    }

    pub(crate) async fn remove_node(&self, node_id: &str) -> MetastoreResult<()> {
        use openraft::ChangeMembers;
        let mut ids = std::collections::BTreeSet::new();
        ids.insert(node_id.to_string());
        self.raft
            .change_membership(ChangeMembers::RemoveNodes(ids), false)
            .await
            .map_err(|e| match e.forward_to_leader() {
                Some(_) => MetastoreError::NotLeader,
                None => unavailable(e),
            })?;
        Ok(())
    }

    // ---- inbound RPCs ----

    fn check_envelope<T>(&self, env: &Envelope<T>) -> Result<(), RpcFailure> {
        if env.target != self.node_id {
            return Err(RpcFailure::new(
                409,
                format!("this is node '{}', not '{}'", self.node_id, env.target),
            ));
        }
        let local = self.cluster_uuid();
        if local.is_empty() {
            if !self.adopt_allowed.load(std::sync::atomic::Ordering::Acquire) {
                return Err(RpcFailure::new(
                    409,
                    format!(
                        "node '{}' has no metastore state; it must rejoin through \
                         cluster.seed_nodes (remove it first if it was a voter)",
                        self.node_id
                    ),
                ));
            }
            // A fresh initial voter adopts the forming cluster's id.
            if !env.cluster.is_empty() {
                self.set_cluster(&env.cluster)
                    .map_err(|e| RpcFailure::new(500, e))?;
            }
        } else if env.cluster != local {
            return Err(RpcFailure::new(
                409,
                format!("cluster mismatch: this node belongs to {local}, request is for {}", env.cluster),
            ));
        }
        Ok(())
    }

    /// Handle `/_rsearch/internal/raft/{kind}` (not snapshots).
    pub(crate) async fn handle_raft_rpc(&self, kind: &str, body: &[u8]) -> Result<Vec<u8>, RpcFailure> {
        let kind = RpcKind::parse(kind).ok_or_else(|| RpcFailure::new(404, "unknown raft rpc"))?;
        let bad = |e: serde_json::Error| RpcFailure::new(400, e);
        let fatal = |e: openraft::error::Fatal<TypeConfig>| RpcFailure::new(503, e);
        let out = match kind {
            RpcKind::Append => {
                let env: Envelope<AppendEntriesRequest<TypeConfig>> =
                    serde_json::from_slice(body).map_err(bad)?;
                self.check_envelope(&env)?;
                let r = self.raft.append_entries(env.msg).await.map_err(|e| RpcFailure::new(503, e))?;
                let r: StreamAppendResult<TypeConfig> = r.map_err(Into::into);
                serde_json::to_vec(&r)
            }
            RpcKind::Vote | RpcKind::PreVote => {
                let env: Envelope<VoteRequest<TypeConfig>> = serde_json::from_slice(body).map_err(bad)?;
                self.check_envelope(&env)?;
                let r = if kind == RpcKind::Vote {
                    self.raft.vote(env.msg).await
                } else {
                    self.raft.pre_vote(env.msg).await
                }
                .map_err(|e| RpcFailure::new(503, e))?;
                serde_json::to_vec(&r)
            }
            RpcKind::TransferLeader => {
                let env: Envelope<TransferLeaderRequest<TypeConfig>> =
                    serde_json::from_slice(body).map_err(bad)?;
                self.check_envelope(&env)?;
                let r = self.raft.handle_transfer_leader(env.msg).await.map_err(fatal)?;
                serde_json::to_vec(&r)
            }
        };
        out.map_err(|e| RpcFailure::new(500, e))
    }

    /// Where an inbound snapshot body should be written before
    /// [`Self::handle_snapshot`].
    pub(crate) fn snapshot_inbox(&self) -> PathBuf {
        self.meta_dir.join("snapshots").join(format!("incoming-{}.snap", uuid::Uuid::new_v4()))
    }

    pub(crate) async fn handle_snapshot(&self, header: &[u8], file: PathBuf) -> Result<Vec<u8>, RpcFailure> {
        let env: Envelope<SnapshotHeader> =
            serde_json::from_slice(header).map_err(|e| RpcFailure::new(400, e))?;
        self.check_envelope(&env)?;
        let snapshot = openraft::Snapshot {
            meta: env.msg.meta,
            snapshot: SnapshotFile { path: file.clone() },
        };
        let result = self.raft.install_full_snapshot(env.msg.vote, snapshot).await;
        let _ = std::fs::remove_file(&file);
        let r = result.map_err(|e| RpcFailure::new(503, e))?;
        serde_json::to_vec(&r).map_err(|e| RpcFailure::new(500, e))
    }

    /// Handle `/_rsearch/internal/meta/{kind}`.
    pub(crate) async fn handle_meta_rpc(&self, kind: &str, body: &[u8]) -> Result<Vec<u8>, RpcFailure> {
        match kind {
            "whoami" => serde_json::to_vec(&WhoAmI {
                node_id: self.node_id.clone(),
                cluster_uuid: self.cluster_uuid(),
            })
            .map_err(|e| RpcFailure::new(500, e)),
            "write" => {
                let env: Envelope<Request> =
                    serde_json::from_slice(body).map_err(|e| RpcFailure::new(400, e))?;
                self.check_envelope(&env)?;
                let mut req = env.msg;
                if req.fence_term.is_some() {
                    return Err(RpcFailure::new(409, "fenced commands are never forwarded"));
                }
                // The leader stamps time for every replicated command.
                req.now_ms = now_ms();
                match self.raft.client_write(req).await {
                    Ok(resp) => serde_json::to_vec(&WriteOutcome {
                        reply: resp.data,
                        log_index: resp.log_id.index,
                    })
                    .map_err(|e| RpcFailure::new(500, e)),
                    Err(e) => Err(RpcFailure::new(503, e)),
                }
            }
            "wait_applied" => {
                let (index, timeout_ms): (u64, u64) =
                    serde_json::from_slice(body).map_err(|e| RpcFailure::new(400, e))?;
                let _ = self
                    .wait_applied(index, Duration::from_millis(timeout_ms.min(60_000)))
                    .await;
                serde_json::to_vec(&self.applied_index()).map_err(|e| RpcFailure::new(500, e))
            }
            "read_index" => {
                let env: Envelope<()> = serde_json::from_slice(body).map_err(|e| RpcFailure::new(400, e))?;
                self.check_envelope(&env)?;
                let index = self.read_index().await.map_err(|e| RpcFailure::new(503, e))?;
                serde_json::to_vec(&index).map_err(|e| RpcFailure::new(500, e))
            }
            "join" => {
                let req: JoinRequest = serde_json::from_slice(body).map_err(|e| RpcFailure::new(400, e))?;
                let (is_leader, _, _) = self.leadership();
                if is_leader {
                    // A joining node has no state. If its id is still a
                    // voter, admitting it would put an amnesiac node in the
                    // quorum (it could vote away committed entries).
                    let m = self.raft.metrics().borrow_watched().clone();
                    if m.membership_config.membership().voter_ids().any(|v| v == req.node_id) {
                        return Err(RpcFailure::new(
                            409,
                            format!(
                                "node '{}' is a voter whose metastore state was lost; remove it \
                                 (DELETE /_rsearch/cluster/members/{}) and let it rejoin, then promote it",
                                req.node_id, req.node_id
                            ),
                        ));
                    }
                    self.add_learner(&req.node_id, &req.addr)
                        .await
                        .map_err(|e| RpcFailure::new(503, e))?;
                    return Ok(self.cluster_uuid().into_bytes());
                }
                // Relay to the leader.
                let (_, addr) = self
                    .leader_addr()
                    .ok_or_else(|| RpcFailure::new(503, "no metastore leader"))?;
                self.transport
                    .post(&addr, &format!("{META_RPC_PREFIX}join"), body.to_vec(), Duration::from_secs(30))
                    .await
                    .map_err(|e| RpcFailure::new(503, e))
            }
            _ => Err(RpcFailure::new(404, "unknown metastore rpc")),
        }
    }

    /// A recovery tool asked for a fresh one-voter bootstrap.
    fn force_bootstrap(&self) -> bool {
        self.meta_dir.join(crate::offline::FORCE_BOOTSTRAP).exists()
    }

    pub(crate) fn meta_dir(&self) -> &Path {
        &self.meta_dir
    }

    pub(crate) fn transport(&self) -> &Arc<dyn PeerTransport> {
        &self.transport
    }

    /// Stop Raft and wait (bounded) for its runtime to release storage.
    pub(crate) async fn shutdown(&self) {
        let raft = self.raft.clone();
        let rt = self.runtime.lock().unwrap_or_else(|p| p.into_inner()).take();
        if let Some(rt) = rt {
            let _ = rt.spawn(async move { raft.shutdown().await }).await;
            let _ = tokio::task::spawn_blocking(move || rt.shutdown_timeout(Duration::from_secs(10))).await;
        }
    }
}

fn remaining(deadline: Instant) -> Duration {
    deadline
        .saturating_duration_since(Instant::now())
        .max(Duration::from_millis(50))
}
