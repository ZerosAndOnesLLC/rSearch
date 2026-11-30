//! Multi-node metastore tests: real Raft nodes in one process, wired by an
//! in-memory transport that can partition nodes.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use rsearch_metastore::{
    LeadershipGuard, Metastore, MetastoreError, MetastoreOptions, NewSplit, PeerTransport, TransportError,
};

#[derive(Default)]
struct Hub {
    nodes: Mutex<HashMap<String, Arc<OnceLock<Metastore>>>>,
    isolated: Mutex<HashSet<String>>,
}

impl Hub {
    fn isolate(&self, addr: &str) {
        self.isolated.lock().unwrap().insert(addr.to_string());
    }
    fn heal(&self) {
        self.isolated.lock().unwrap().clear();
    }
    fn target(&self, from: &str, to: &str) -> Result<Metastore, TransportError> {
        let isolated = self.isolated.lock().unwrap();
        if isolated.contains(from) || isolated.contains(to) {
            return Err(TransportError::Unreachable(format!("{from} -/-> {to}")));
        }
        drop(isolated);
        self.nodes
            .lock()
            .unwrap()
            .get(to)
            .and_then(|cell| cell.get().cloned())
            .ok_or_else(|| TransportError::Unreachable(to.to_string()))
    }
}

struct MemNet {
    hub: Arc<Hub>,
    me: String,
}

fn failure(f: rsearch_metastore::RpcFailure) -> TransportError {
    TransportError::Remote {
        status: f.status,
        body: f.message,
    }
}

#[async_trait::async_trait]
impl PeerTransport for MemNet {
    async fn post(&self, addr: &str, path: &str, body: Vec<u8>, timeout: Duration) -> Result<Vec<u8>, TransportError> {
        let target = self.hub.target(&self.me, addr)?;
        match tokio::time::timeout(timeout, target.handle_internal_rpc(path, &body)).await {
            Ok(r) => r.map_err(failure),
            Err(_) => Err(TransportError::Unreachable("timeout".into())),
        }
    }

    async fn post_file(
        &self,
        addr: &str,
        _path: &str,
        header: Vec<u8>,
        file: PathBuf,
        _timeout: Duration,
    ) -> Result<Vec<u8>, TransportError> {
        let target = self.hub.target(&self.me, addr)?;
        let inbox = target.snapshot_inbox();
        std::fs::copy(&file, &inbox).map_err(|e| TransportError::Unreachable(e.to_string()))?;
        target.handle_snapshot_rpc(&header, inbox).await.map_err(failure)
    }
}

struct Cluster {
    hub: Arc<Hub>,
    dir: tempfile::TempDir,
    nodes: HashMap<String, Metastore>,
}

fn addr(id: &str) -> String {
    format!("mem://{id}")
}

impl Cluster {
    async fn start(voters: &[&str]) -> Self {
        let mut c = Cluster {
            hub: Arc::new(Hub::default()),
            dir: tempfile::tempdir().unwrap(),
            nodes: HashMap::new(),
        };
        let seeds: Vec<String> = voters.iter().map(|v| addr(v)).collect();
        for id in voters {
            c.add(id, voters.iter().map(|v| v.to_string()).collect(), seeds.clone()).await;
        }
        for ms in c.nodes.values() {
            ms.wait_ready(Duration::from_secs(20)).await.unwrap();
        }
        c
    }

    async fn add(&mut self, id: &str, initial_voters: Vec<String>, seeds: Vec<String>) -> Metastore {
        let cell = Arc::new(OnceLock::new());
        self.hub.nodes.lock().unwrap().insert(addr(id), cell.clone());
        let opts = MetastoreOptions {
            node_id: id.to_string(),
            advertise_addr: addr(id),
            meta_dir: self.dir.path().join(id),
            seed_nodes: seeds,
            initial_voters,
            bootstrap_single_node: false,
            heartbeat_ms: 50,
            election_timeout_ms: 300,
            snapshot_every_logs: 20,
            write_timeout: Duration::from_secs(10),
            read_index_timeout: Duration::from_secs(3),
        };
        let net = Arc::new(MemNet {
            hub: self.hub.clone(),
            me: addr(id),
        });
        let ms = Metastore::open(opts, net).await.unwrap();
        let _ = cell.set(ms.clone());
        self.nodes.insert(id.to_string(), ms.clone());
        ms
    }

    async fn stop(&mut self, id: &str) {
        if let Some(ms) = self.nodes.remove(id) {
            ms.shutdown().await;
        }
        self.hub.nodes.lock().unwrap().remove(&addr(id));
    }

    fn node(&self, id: &str) -> &Metastore {
        &self.nodes[id]
    }

    async fn leader(&self, among: &[&str]) -> String {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            for id in among {
                if self.nodes[*id].is_leader() {
                    return id.to_string();
                }
            }
            assert!(Instant::now() < deadline, "no leader elected among {among:?}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

fn split<'a>(stream_id: i64, id: &'a str) -> NewSplit<'a> {
    NewSplit {
        split_id: id,
        stream_id,
        storage_key: id,
        doc_count: 1,
        size_bytes: 1,
        time_start_millis: 0,
        time_end_millis: 0,
        footer_len: 0,
        created_by: None,
        seq_min: None,
        seq_max: None,
        tombstone_seq_applied: 0,
        schema_version: 0,
        dynamic_fields: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_voters_replicate_forward_and_admit_a_learner() {
    let mut c = Cluster::start(&["n1", "n2", "n3"]).await;
    let leader = c.leader(&["n1", "n2", "n3"]).await;
    let follower = ["n1", "n2", "n3"].into_iter().find(|n| *n != leader).unwrap();

    // A write through a follower is forwarded; the follower reads it back.
    let stream = c.node(follower).ensure_stream("logs").await.unwrap();
    c.node(follower).stage_and_publish_split(&split(stream.id, "s1")).await.unwrap();
    for id in ["n1", "n2", "n3"] {
        let s = c.node(id).get_stream("logs").await.unwrap();
        assert_eq!(s.id, stream.id);
    }
    // A linearizable read on another node sees it without waiting.
    let other = ["n1", "n2", "n3"].into_iter().find(|n| *n != leader && *n != follower).unwrap();
    let bounds = c.node(other).tombstone_bounds(&[(stream.id, "x".into())]).await.unwrap();
    assert!(bounds.is_empty());
    assert_eq!(c.node(other).count_users().await.unwrap(), 0);

    // Heartbeats reach the leader from every node; every node sees them.
    for id in ["n1", "n2", "n3"] {
        c.node(id).heartbeat(id, &["control".into()], Some(&addr(id))).await.unwrap();
    }
    // Followers learn liveness from a cached map the leader's heartbeats
    // feed, so it converges rather than updating in lockstep.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let live = loop {
        let live = c.node(follower).live_nodes(30.0).await.unwrap();
        if live.len() == 3 || tokio::time::Instant::now() >= deadline {
            break live;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(live.len(), 3, "{live:?}");
    // Refresh parity: after a write, every live replica has applied it.
    c.node(&leader).ensure_stream("fresh").await.unwrap();
    let lagging = c.node(other).sync_cluster(Duration::from_secs(5), 30.0).await.unwrap();
    assert!(lagging.is_empty(), "{lagging:?}");
    for id in ["n1", "n2", "n3"] {
        assert!(c.node(id).list_streams().await.unwrap().iter().any(|s| s.name == "fresh"));
    }

    // A fresh node joins as a learner through a seed and catches up.
    let n4 = c.add("n4", vec![], vec![addr(follower)]).await;
    n4.wait_ready(Duration::from_secs(20)).await.unwrap();
    assert_eq!(n4.get_stream("logs").await.unwrap().id, stream.id);
    let status = n4.cluster_status();
    assert_eq!(status.voters.len(), 3);
    assert!(status.learners.contains(&"n4".to_string()));
    // Learners write through the leader too.
    n4.ensure_stream("from-learner").await.unwrap();
    assert!(c.node(&leader).get_stream("from-learner").await.is_ok());

    // A whole-set change must land on an odd count; single steps may
    // cross an even one (growing or replacing voters needs to).
    let four: Vec<String> = ["n1", "n2", "n3", "n4"].iter().map(|s| s.to_string()).collect();
    assert!(n4.set_voters(&four).await.is_err(), "an even target set is refused");
    n4.promote_voter("n4").await.unwrap();
    assert_eq!(c.node(&leader).cluster_status().voters.len(), 4);
    n4.demote_voter("n4").await.unwrap();
    assert_eq!(c.node(&leader).cluster_status().voters.len(), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failover_fences_the_deposed_leader() {
    let c = Cluster::start(&["n1", "n2", "n3"]).await;
    let old = c.leader(&["n1", "n2", "n3"]).await;
    let stream = c.node(&old).ensure_stream("merge").await.unwrap();
    for id in ["a", "b"] {
        c.node(&old).stage_and_publish_split(&split(stream.id, id)).await.unwrap();
    }
    c.node(&old).stage_split(&split(stream.id, "ab")).await.unwrap();
    let guard: LeadershipGuard = c.node(&old).try_acquire_leadership().await.unwrap().unwrap();

    // Partition the leader away; the others elect a new one.
    c.hub.isolate(&addr(&old));
    let rest: Vec<&str> = ["n1", "n2", "n3"].into_iter().filter(|n| *n != old).collect();
    let new = c.leader(&rest).await;
    assert!(!c.node(&old).leadership_alive(&guard).await, "a partitioned leader cannot confirm");
    // The new leader works; the deposed leader's merge never commits.
    c.node(&new).stage_and_publish_split(&split(stream.id, "c")).await.unwrap();
    c.hub.heal();
    let r = c.node(&old).swap_splits(&guard, &["a".into(), "b".into()], "ab").await;
    assert!(
        matches!(r, Err(MetastoreError::NotLeader) | Err(MetastoreError::Fenced { .. }) | Err(MetastoreError::Unavailable(_))),
        "stale swap must fail, got {r:?}"
    );
    let live: Vec<String> = c
        .node(&new)
        .splits_for_query(stream.id, None, None, 10)
        .await
        .unwrap()
        .into_iter()
        .map(|s| s.split_id)
        .collect();
    assert_eq!(live.len(), 3, "a, b, c published; merged split never was: {live:?}");
    assert!(!live.contains(&"ab".to_string()));
    // The old leader rejoins as a follower and catches up.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let seen = c.node(&old).splits_for_query(stream.id, None, None, 10).await.map(|v| v.len()).unwrap_or(0);
        if seen == 3 {
            break;
        }
        assert!(Instant::now() < deadline, "old leader did not catch up");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lagging_node_catches_up_from_a_snapshot() {
    let c = Cluster::start(&["n1", "n2", "n3"]).await;
    let leader = c.leader(&["n1", "n2", "n3"]).await;
    let lagger = ["n1", "n2", "n3"].into_iter().find(|n| *n != leader).unwrap();
    c.hub.isolate(&addr(lagger));
    let stream = c.node(&leader).ensure_stream("bulk").await.unwrap();
    // Far past snapshot_every_logs, so the leader purges the log the
    // lagging node would need and must send a snapshot instead.
    for i in 0..150 {
        let id = format!("s{i}");
        c.node(&leader).stage_and_publish_split(&split(stream.id, &id)).await.unwrap();
    }
    c.hub.heal();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let n = c
            .node(lagger)
            .splits_for_query(stream.id, None, None, 1_000)
            .await
            .map(|v| v.len())
            .unwrap_or(0);
        if n == 150 {
            break;
        }
        assert!(Instant::now() < deadline, "lagging node has {n}/150 splits");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn minority_cannot_write_but_still_reads() {
    let c = Cluster::start(&["n1", "n2", "n3"]).await;
    let leader = c.leader(&["n1", "n2", "n3"]).await;
    c.node(&leader).ensure_stream("kept").await.unwrap();
    let survivor = ["n1", "n2", "n3"].into_iter().find(|n| *n != leader).unwrap();
    // Cut the survivor off from both others: it is a minority of one.
    c.hub.isolate(&addr(survivor));
    let w = tokio::time::timeout(Duration::from_secs(15), c.node(survivor).ensure_stream("lost")).await;
    assert!(matches!(w, Ok(Err(_))), "a minority must not accept writes: {w:?}");
    // Local reads still answer (stale but available).
    assert!(c.node(survivor).list_streams().await.unwrap().iter().any(|s| s.name == "kept"));
}


async fn wait_until(what: &str, mut f: impl AsyncFnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !f().await {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn force_new_cluster_then_wiped_nodes_rejoin_with_the_data() {
    let mut c = Cluster::start(&["n1", "n2", "n3"]).await;
    let leader = c.leader(&["n1", "n2", "n3"]).await;
    let stream = c.node(&leader).ensure_stream("kept").await.unwrap();
    for i in 0..30 {
        let id = format!("s{i}");
        c.node(&leader).stage_and_publish_split(&split(stream.id, &id)).await.unwrap();
    }
    c.node(&leader).sync_cluster(Duration::from_secs(5), 30.0).await.unwrap();
    for id in ["n1", "n2", "n3"] {
        c.stop(id).await;
    }
    // Quorum lost; n1 survives: recover it, wipe the others.
    rsearch_metastore::offline::force_new_cluster(&c.dir.path().join("n1")).unwrap();
    std::fs::remove_dir_all(c.dir.path().join("n2")).unwrap();
    std::fs::remove_dir_all(c.dir.path().join("n3")).unwrap();
    let n1 = c.add("n1", vec![], vec![]).await;
    n1.wait_ready(Duration::from_secs(20)).await.unwrap();
    assert!(n1.safe_mode().await.unwrap());
    // The wiped nodes rejoin through n1 and must receive the recovered
    // rows (a snapshot), not an empty replay of the new log.
    for id in ["n2", "n3"] {
        let ms = c.add(id, vec!["n1".into(), "n2".into(), "n3".into()], vec![addr("n1")]).await;
        ms.wait_ready(Duration::from_secs(20)).await.unwrap();
        let ms2 = ms.clone();
        wait_until("recovered splits on a rejoined node", async move || {
            ms2.splits_for_query(stream.id, None, None, 100).await.map(|v| v.len()).unwrap_or(0) == 30
        })
        .await;
    }
    let voters: Vec<String> = ["n1", "n2", "n3"].iter().map(|s| s.to_string()).collect();
    n1.set_voters(&voters).await.unwrap();
    assert_eq!(n1.cluster_status().voters, voters);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wiped_voter_cannot_rejoin_as_a_voter() {
    let mut c = Cluster::start(&["n1", "n2", "n3"]).await;
    let leader = c.leader(&["n1", "n2", "n3"]).await;
    let victim = ["n1", "n2", "n3"].into_iter().find(|n| *n != leader).unwrap().to_string();
    let stream = c.node(&leader).ensure_stream("data").await.unwrap();
    c.stop(&victim).await;
    std::fs::remove_dir_all(c.dir.path().join(&victim)).unwrap();
    // Same config: initial_voters must not form a second cluster, and the
    // leader must refuse it while its id is still a voter.
    let seeds: Vec<String> = ["n1", "n2", "n3"].iter().map(|n| addr(n)).collect();
    let wiped = c
        .add(&victim, vec!["n1".into(), "n2".into(), "n3".into()], seeds)
        .await;
    assert!(wiped.wait_ready(Duration::from_secs(3)).await.is_err(), "refused while still a voter");
    assert!(wiped.cluster_status().cluster_uuid.is_empty(), "never adopted or formed a cluster");
    // Remove it; it then joins as a learner and catches up.
    c.node(&leader).remove_member(&victim).await.unwrap();
    wiped.wait_ready(Duration::from_secs(30)).await.unwrap();
    assert_eq!(wiped.get_stream("data").await.unwrap().id, stream.id);
    assert!(c.node(&leader).cluster_status().learners.contains(&victim));
}
