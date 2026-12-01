//! Metastore API tests against a real single-node Raft metastore in a
//! temp dir (no external services).

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use rsearch_metastore::{
    Metastore, MetastoreError, MetastoreOptions, NewSplit, NewTombstone, PeerTransport, SplitState,
    StreamMode, TransportError,
};

/// Single-node clusters never call peers.
struct NoPeers;

#[async_trait::async_trait]
impl PeerTransport for NoPeers {
    async fn post(&self, addr: &str, _: &str, _: Vec<u8>, _: Duration) -> Result<Vec<u8>, TransportError> {
        Err(TransportError::Unreachable(addr.to_string()))
    }
    async fn post_file(
        &self,
        addr: &str,
        _: &str,
        _: Vec<u8>,
        _: PathBuf,
        _: Duration,
    ) -> Result<Vec<u8>, TransportError> {
        Err(TransportError::Unreachable(addr.to_string()))
    }
}

fn options(dir: &std::path::Path) -> MetastoreOptions {
    MetastoreOptions {
        node_id: "node-1".into(),
        advertise_addr: "http://node-1:9200".into(),
        meta_dir: dir.join("meta"),
        seed_nodes: vec![],
        initial_voters: vec![],
        bootstrap_single_node: true,
        heartbeat_ms: 50,
        election_timeout_ms: 150,
        snapshot_every_logs: 50,
        write_timeout: Duration::from_secs(10),
        read_index_timeout: Duration::from_secs(5),
    }
}

async fn open_at(dir: &std::path::Path) -> Metastore {
    let ms = Metastore::open(options(dir), Arc::new(NoPeers)).await.unwrap();
    ms.wait_ready(Duration::from_secs(10)).await.unwrap();
    ms
}

async fn metastore() -> (tempfile::TempDir, Metastore) {
    let dir = tempfile::tempdir().unwrap();
    let ms = open_at(dir.path()).await;
    (dir, ms)
}

fn split<'a>(stream_id: i64, id: &'a str, key: &'a str) -> NewSplit<'a> {
    NewSplit {
        split_id: id,
        stream_id,
        storage_key: key,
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

#[tokio::test]
async fn stream_crud_and_mapping() {
    let (_d, ms) = metastore().await;
    let stream = ms.ensure_stream("logs").await.unwrap();
    assert_eq!(stream.name, "logs");
    assert_eq!(ms.ensure_stream("logs").await.unwrap().id, stream.id);

    let mapping = serde_json::json!({"properties": {"service": {"type": "keyword"}}});
    ms.update_stream_mapping("logs", &mapping).await.unwrap();
    assert_eq!(ms.get_stream("logs").await.unwrap().mapping, mapping);
    // Compare-and-set: a stale expectation is refused.
    assert!(!ms
        .update_stream_mapping_if("logs", &serde_json::json!({}), &serde_json::json!({"x": 1}))
        .await
        .unwrap());
    assert!(ms
        .update_stream_mapping_if("logs", &mapping, &serde_json::json!({"x": 1}))
        .await
        .unwrap());

    ms.set_stream_retention("logs", Some(24)).await.unwrap();
    assert_eq!(ms.get_stream("logs").await.unwrap().retention_hours, Some(24));

    let retired = ms.retire_stream("logs").await.unwrap();
    assert_eq!(retired, stream.id);
    assert!(matches!(ms.get_stream("logs").await, Err(MetastoreError::StreamNotFound(_))));
    assert!(ms.get_stream_by_id(stream.id).await.unwrap().name.starts_with(".deleted-"));
    assert_eq!(ms.purge_deleted_streams().await.unwrap(), 1);
}

#[tokio::test]
async fn stream_mode_is_fixed_once_data_exists() {
    let (_d, ms) = metastore().await;
    let stream = ms.ensure_stream("docs").await.unwrap();
    assert_eq!(stream.mode(), StreamMode::Log);
    ms.set_stream_mode("docs", StreamMode::Document).await.unwrap();
    assert!(ms.get_stream("docs").await.unwrap().is_document_mode());
    let again = ms.ensure_stream_with_mode("docs", StreamMode::Log).await.unwrap();
    assert_eq!(again.mode(), StreamMode::Document);

    ms.stage_split(&split(stream.id, "s1", "k")).await.unwrap();
    assert!(matches!(
        ms.set_stream_mode("docs", StreamMode::Log).await,
        Err(MetastoreError::StreamModeFixed(_))
    ));
    assert!(matches!(
        ms.set_stream_mode("missing", StreamMode::Log).await,
        Err(MetastoreError::StreamNotFound(_))
    ));
}

#[tokio::test]
async fn first_id_write_promotion_keeps_data() {
    let (_d, ms) = metastore().await;
    let stream = ms.ensure_stream("logs").await.unwrap();
    ms.stage_split(&split(stream.id, "s1", "k")).await.unwrap();
    assert!(ms.promote_stream_to_document("logs").await.unwrap());
    let promoted = ms.get_stream("logs").await.unwrap();
    assert!(promoted.is_document_mode());
    assert_eq!(promoted.id, stream.id, "promotion keeps the stream row");
    assert!(!ms.promote_stream_to_document("logs").await.unwrap(), "idempotent");
    assert!(matches!(
        ms.promote_stream_to_document("missing").await,
        Err(MetastoreError::StreamNotFound(_))
    ));
}

#[tokio::test]
async fn split_state_machine() {
    let (_d, ms) = metastore().await;
    let guard = ms.try_acquire_leadership().await.unwrap().expect("single node leads");
    let stream = ms.ensure_stream("splits").await.unwrap();
    let mut s = split(stream.id, "split-1", "streams/splits/split-1.split");
    s.doc_count = 1000;
    s.time_start_millis = 1_753_300_000_000;
    s.time_end_millis = 1_753_300_060_000;
    ms.stage_split(&s).await.unwrap();
    assert!(ms.splits_for_query(stream.id, None, None, 10_000).await.unwrap().is_empty());

    ms.publish_split("split-1").await.unwrap();
    assert!(matches!(
        ms.publish_split("split-1").await,
        Err(MetastoreError::SplitStateConflict(_))
    ));
    let hits = ms
        .splits_for_query(stream.id, Some(1_753_300_030_000), None, 10_000)
        .await
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].state(), SplitState::Published);
    assert!(ms
        .splits_for_query(stream.id, Some(1_753_300_060_001), None, 10_000)
        .await
        .unwrap()
        .is_empty());
    assert!(ms
        .splits_for_query(stream.id, None, Some(1_753_299_999_999), 10_000)
        .await
        .unwrap()
        .is_empty());

    assert_eq!(ms.mark_splits_for_delete(&guard, &["split-1".into()]).await.unwrap(), 1);
    assert_eq!(ms.mark_splits_for_delete(&guard, &["split-1".into()]).await.unwrap(), 0);
    assert!(ms.splits_for_query(stream.id, None, None, 10_000).await.unwrap().is_empty());
    assert_eq!(ms.gc_candidates(0.0, 10).await.unwrap().len(), 1);
    assert_eq!(ms.delete_split_rows(&guard, &["split-1".into()]).await.unwrap(), 1);
    assert!(ms.gc_candidates(0.0, 10).await.unwrap().is_empty());
}

#[tokio::test]
async fn ingest_registers_and_publishes_in_one_step() {
    let (_d, ms) = metastore().await;
    let stream = ms.ensure_stream("ingest").await.unwrap();
    let s = split(stream.id, "s1", "streams/ingest/s1.split");
    ms.stage_and_publish_split(&s).await.unwrap();
    // A retried registration (outcome unknown after a leader change) is a no-op.
    ms.stage_and_publish_split(&s).await.unwrap();
    assert_eq!(ms.splits_for_query(stream.id, None, None, 10).await.unwrap().len(), 1);
    assert_eq!(ms.stream_stats().await.unwrap()[0].split_count, 1);
}

#[tokio::test]
async fn swap_is_fenced_and_compare_and_set() {
    let (_d, ms) = metastore().await;
    let guard = ms.try_acquire_leadership().await.unwrap().unwrap();
    let stream = ms.ensure_stream("merge").await.unwrap();
    for id in ["a", "b"] {
        ms.stage_and_publish_split(&split(stream.id, id, id)).await.unwrap();
    }
    ms.stage_split(&split(stream.id, "ab", "ab")).await.unwrap();

    // A guard from an older term is fenced: nothing changes.
    let stale = rsearch_metastore::LeadershipGuard { term: guard.term - 1 };
    assert!(matches!(
        ms.swap_splits(&stale, &["a".into(), "b".into()], "ab").await,
        Err(MetastoreError::Fenced { .. })
    ));
    // A source retired meanwhile makes the swap a no-op conflict.
    ms.mark_splits_for_delete(&guard, &["b".into()]).await.unwrap();
    assert!(matches!(
        ms.swap_splits(&guard, &["a".into(), "b".into()], "ab").await,
        Err(MetastoreError::SplitStateConflict(_))
    ));
    let live: Vec<String> = ms
        .splits_for_query(stream.id, None, None, 10)
        .await
        .unwrap()
        .into_iter()
        .map(|s| s.split_id)
        .collect();
    assert_eq!(live, ["a"]);
    ms.stage_split(&split(stream.id, "a2", "a2")).await.unwrap();
    ms.swap_splits(&guard, &["a".into()], "a2").await.unwrap();
    let live: Vec<String> = ms
        .splits_for_query(stream.id, None, None, 10)
        .await
        .unwrap()
        .into_iter()
        .map(|s| s.split_id)
        .collect();
    assert_eq!(live, ["a2"]);
}

#[tokio::test]
async fn small_published_splits_windows_per_stream() {
    let (_d, ms) = metastore().await;
    let busy = ms.ensure_stream("merge-busy").await.unwrap();
    let starved = ms.ensure_stream("merge-starved").await.unwrap();
    let mut created: std::collections::HashMap<i64, Vec<String>> = Default::default();
    let mut n = 0;
    for (stream, times) in [
        (&busy, vec![2_000_000i64, 2_001_000, 2_002_000, 2_003_000]),
        (&starved, vec![1_000_000, 1_000_000, 1_001_000]),
    ] {
        for start in times {
            n += 1;
            let id = format!("split-{n}");
            let mut s = split(stream.id, &id, &id);
            s.size_bytes = 4096;
            s.time_start_millis = start;
            s.time_end_millis = start + 999;
            ms.stage_and_publish_split(&s).await.unwrap();
            created.entry(stream.id).or_default().push(id);
        }
    }
    let rows = ms.small_published_splits(1 << 20, 2).await.unwrap();
    let ids = |stream: i64| -> Vec<String> {
        rows.iter()
            .filter(|s| s.stream_id == stream)
            .map(|s| s.split_id.clone())
            .collect()
    };
    assert_eq!(ids(busy.id), created[&busy.id][..2]);
    assert_eq!(ids(starved.id), created[&starved.id][..2], "time_start ties break by id");
}

#[tokio::test]
async fn node_heartbeats_and_expiry() {
    let (_d, ms) = metastore().await;
    let roles = vec!["ingest".to_string(), "search".to_string()];
    assert!(!ms.heartbeat("node-x", &roles, Some("http://10.0.0.1:9200")).await.unwrap());
    let live = ms.live_nodes(30.0).await.unwrap();
    let me = live.iter().find(|n| n.id == "node-x").unwrap();
    assert_eq!(me.roles, roles);
    assert!(me.heartbeat_age_secs < 5.0);

    tokio::time::sleep(Duration::from_millis(1_100)).await;
    assert!(!ms.live_nodes(1.0).await.unwrap().iter().any(|n| n.id == "node-x"));
    let guard = ms.try_acquire_leadership().await.unwrap().unwrap();
    assert!(ms.expire_dead_nodes(&guard, 1.0).await.unwrap() >= 1);
    assert!(!ms.list_nodes().await.unwrap().iter().any(|n| n.id == "node-x"));
}

#[tokio::test]
async fn draining_flag_tracks_start_time() {
    let (_d, ms) = metastore().await;
    ms.heartbeat("drain", &["data".to_string()], Some("http://10.0.0.2:9200"))
        .await
        .unwrap();
    let me = |nodes: Vec<rsearch_metastore::NodeRecord>| nodes.into_iter().find(|n| n.id == "drain").unwrap();
    assert_eq!(me(ms.list_nodes().await.unwrap()).draining_since_secs, None);
    assert!(ms.set_node_draining("drain", true).await.unwrap());
    assert!(ms.heartbeat("drain", &["data".to_string()], Some("http://10.0.0.2:9200")).await.unwrap());
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    // A repeated drain request keeps the original start.
    assert!(ms.set_node_draining("drain", true).await.unwrap());
    let age = me(ms.list_nodes().await.unwrap()).draining_since_secs.unwrap();
    assert!(age >= 1.0, "repeated drain reset draining_since (age {age})");
    assert!(ms.set_node_draining("drain", false).await.unwrap());
    let node = me(ms.list_nodes().await.unwrap());
    assert!(!node.draining);
    assert_eq!(node.draining_since_secs, None);
    assert!(!ms.set_node_draining("ghost", true).await.unwrap());
}

#[tokio::test]
async fn replication_targets_draining_last_resort() {
    let (_d, ms) = metastore().await;
    for id in ["rt-normal", "rt-draining"] {
        ms.heartbeat(id, &["data".to_string()], Some("http://10.0.0.3:9200")).await.unwrap();
    }
    ms.set_node_draining("rt-draining", true).await.unwrap();
    ms.record_object_location("k", "rt-normal", 100).await.unwrap();
    let ids = |nodes: Vec<rsearch_metastore::NodeRecord>| -> Vec<String> { nodes.into_iter().map(|n| n.id).collect() };
    let targets = ids(ms.replication_targets(30.0, &[], 100, false).await.unwrap());
    assert!(targets.contains(&"rt-normal".to_string()));
    assert!(!targets.contains(&"rt-draining".to_string()));
    let targets = ids(ms.replication_targets(30.0, &[], 100, true).await.unwrap());
    assert_eq!(targets.last().map(String::as_str), Some("rt-draining"), "draining ranks last");
    // Fewest held bytes first.
    ms.heartbeat("rt-empty", &["data".to_string()], None).await.unwrap();
    let targets = ids(ms.replication_targets(30.0, &[], 1, false).await.unwrap());
    assert_ne!(targets, ["rt-normal"]);
}

#[tokio::test]
async fn tombstones_upsert_page_and_purge() {
    let (_d, ms) = metastore().await;
    let guard = ms.try_acquire_leadership().await.unwrap().unwrap();
    let stream = ms.ensure_stream("tomb").await.unwrap();
    let t = |doc: &str, before: i64| NewTombstone {
        stream_id: stream.id,
        doc_id: doc.to_string(),
        before_seq: before,
    };
    ms.upsert_tombstones(&[t("a", 10), t("b", 20), t("a", 15)]).await.unwrap();
    let rows = ms.tombstones_since(stream.id, 0, 100).await.unwrap();
    assert_eq!(rows.len(), 2);
    let a = rows.iter().find(|r| r.doc_id == "a").unwrap().clone();
    assert_eq!(a.before_seq, 15);
    let last_seq = rows.iter().map(|r| r.seq).max().unwrap();
    assert!(ms.tombstones_since(stream.id, last_seq, 100).await.unwrap().is_empty());

    ms.upsert_tombstones(&[t("a", 30), t("b", 5)]).await.unwrap();
    let newer = ms.tombstones_since(stream.id, last_seq, 100).await.unwrap();
    assert_eq!(newer.len(), 1);
    assert_eq!((newer[0].doc_id.as_str(), newer[0].before_seq), ("a", 30));
    assert!(newer[0].seq > a.seq);
    let mut bounds = ms
        .tombstone_bounds(&[(stream.id, "a".into()), (stream.id, "zzz".into())])
        .await
        .unwrap();
    bounds.sort();
    assert_eq!(bounds, vec![(stream.id, "a".to_string(), 30)]);

    // Purge: a split that has applied through b's seq releases both.
    let all = ms.tombstones_since(stream.id, 0, 10).await.unwrap();
    let (seq_b, seq_a) = (all[0].seq, all[1].seq);
    let mut s = split(stream.id, "s1", "s1");
    s.seq_min = Some(1);
    s.seq_max = Some(2);
    s.tombstone_seq_applied = seq_b;
    ms.stage_and_publish_split(&s).await.unwrap();
    assert_eq!(ms.purge_tombstones(&guard, 3600.0, 1_000).await.unwrap(), 0, "grace");
    assert_eq!(ms.purge_tombstones(&guard, 0.0, 1_000).await.unwrap(), 1, "only b is under the floor");
    ms.mark_tombstones_applied(&guard, "s1", seq_a).await.unwrap();
    assert_eq!(ms.purge_tombstones(&guard, 0.0, 1_000).await.unwrap(), 1);
    assert!(ms.tombstones_since(stream.id, 0, 10).await.unwrap().is_empty());
    assert_eq!(ms.stream_max_seq(stream.id).await.unwrap(), Some(2));
}

#[tokio::test]
async fn stray_object_keys_finds_placements_without_split_rows() {
    let (_d, ms) = metastore().await;
    let stream = ms.ensure_stream("stray").await.unwrap();
    ms.stage_split(&split(stream.id, "split", "tracked")).await.unwrap();
    ms.record_object_location("tracked", "node-a", 10).await.unwrap();
    ms.record_object_location("stray", "node-a", 10).await.unwrap();
    ms.record_object_location("stray", "node-b", 10).await.unwrap();
    assert_eq!(ms.stray_object_keys(0.0, 10_000).await.unwrap(), ["stray"]);
    assert!(ms.stray_object_keys(3600.0, 10_000).await.unwrap().is_empty());
    assert!(ms.object_known("tracked").await.unwrap());
    assert_eq!(
        ms.record_object_location_if_known("unknown", "node-a", 1).await.unwrap(),
        None
    );
    assert_eq!(
        ms.record_object_location_if_known("stray", "node-c", 1).await.unwrap(),
        Some(true)
    );
    ms.remove_object_locations("stray").await.unwrap();
    assert!(!ms.object_known("stray").await.unwrap());
}

#[tokio::test]
async fn splits_below_schema_version_lists_stale_layouts_newest_first() {
    let (_d, ms) = metastore().await;
    let stream = ms.ensure_stream("schema-upgrade").await.unwrap();
    let mut ids = Vec::new();
    for (version, end) in [(0, 1_000_999i64), (2, 3_000_999), (1, 2_000_999)] {
        let id = format!("v{version}");
        let mut s = split(stream.id, &id, &id);
        s.time_start_millis = end - 999;
        s.time_end_millis = end;
        s.schema_version = version;
        ms.stage_and_publish_split(&s).await.unwrap();
        ids.push(id);
    }
    let stale: Vec<String> = ms
        .splits_below_schema_version(2, 10_000)
        .await
        .unwrap()
        .into_iter()
        .map(|s| s.split_id)
        .collect();
    assert_eq!(stale, ["v1", "v0"], "newest data first");
}

#[tokio::test]
async fn auth_first_admin_sessions_and_keys() {
    let (_d, ms) = metastore().await;
    assert_eq!(ms.count_users().await.unwrap(), 0);
    let (alice, first) = ms
        .upsert_user_bootstrapping("alice", "hash", "user", &["*".into()])
        .await
        .unwrap();
    assert!(first);
    assert_eq!(alice.role, "admin");
    let (bob, first) = ms.upsert_user_bootstrapping("bob", "hash", "user", &[]).await.unwrap();
    assert!(!first);
    assert_eq!(bob.role, "user");
    ms.create_session("tok", bob.id, 60.0).await.unwrap();
    assert_eq!(ms.session_user("tok").await.unwrap().unwrap().username, "bob");
    assert!(ms.delete_user("bob").await.unwrap());
    assert!(ms.session_user("tok").await.unwrap().is_none());

    let key = ms.create_api_key("shipper", "h1", &["ingest".into()], &["*".into()]).await.unwrap();
    assert_eq!(ms.api_key_by_hash("h1").await.unwrap().unwrap().id, key.id);
    assert!(matches!(
        ms.create_api_key("other", "h1", &[], &[]).await,
        Err(MetastoreError::Conflict(_))
    ));
    assert!(ms.delete_api_key("shipper").await.unwrap());
    assert!(ms.api_key_by_hash("h1").await.unwrap().is_none());
}

#[tokio::test]
async fn scrolls_alerts_and_rules() {
    let (_d, ms) = metastore().await;
    ms.create_scroll("sc", "logs", &serde_json::json!({}), None, &serde_json::json!(5), 60.0)
        .await
        .unwrap();
    ms.advance_scroll("sc", Some(&serde_json::json!([1])), 60.0).await.unwrap();
    assert_eq!(ms.get_scroll("sc").await.unwrap().unwrap().cursor, Some(serde_json::json!([1])));
    assert_eq!(ms.list_scrolls().await.unwrap(), [("sc".to_string(), "logs".to_string())]);
    assert_eq!(ms.delete_scrolls(&["sc".into(), "nope".into()]).await.unwrap(), 1);

    ms.upsert_alert("a", "logs", &serde_json::json!({}), "gt", 1, 60, 60, "http://x", true)
        .await
        .unwrap();
    assert_eq!(ms.due_alerts().await.unwrap().len(), 1);
    ms.record_alert_run("a", "ok", Some(3)).await.unwrap();
    assert!(ms.due_alerts().await.unwrap().is_empty());
    assert!(matches!(
        ms.upsert_alert("b", "logs", &serde_json::json!({}), "eq", 1, 60, 60, "http://x", true).await,
        Err(MetastoreError::Invalid(_))
    ));

    ms.create_routing_rule("r", "level", "eq", "error", "errors", false).await.unwrap();
    assert_eq!(ms.list_routing_rules().await.unwrap().len(), 1);
    assert!(ms.delete_routing_rule("r").await.unwrap());
}

#[tokio::test]
async fn state_survives_restart_and_snapshots() {
    let dir = tempfile::tempdir().unwrap();
    {
        let ms = open_at(dir.path()).await;
        let stream = ms.ensure_stream("durable").await.unwrap();
        // Enough writes to cross the snapshot threshold (and purge logs).
        for i in 0..120 {
            let id = format!("s{i}");
            ms.stage_and_publish_split(&split(stream.id, &id, &id)).await.unwrap();
        }
        ms.shutdown().await;
    }
    let ms = open_at(dir.path()).await;
    let stream = ms.get_stream("durable").await.unwrap();
    assert_eq!(ms.splits_for_query(stream.id, None, None, 1_000).await.unwrap().len(), 120);
    // Writes continue after the restart, with fresh ids.
    let next = ms.ensure_stream("after").await.unwrap();
    assert!(next.id > stream.id);
    ms.shutdown().await;

    // A different node id may never reuse this data dir.
    let mut opts = options(dir.path());
    opts.node_id = "node-2".into();
    assert!(matches!(
        Metastore::open(opts, Arc::new(NoPeers)).await,
        Err(MetastoreError::Config(_))
    ));
}

#[tokio::test]
async fn backup_restore_and_force_new_cluster() {
    let dir = tempfile::tempdir().unwrap();
    let backups = dir.path().join("meta-backup");
    let (uuid_before, backup) = {
        let ms = open_at(dir.path()).await;
        ms.ensure_stream("before-backup").await.unwrap();
        let first = ms.export_backup(&backups, 2).await.unwrap();
        // Keep a copy: later exports prune the oldest.
        let backup = dir.path().join("kept.snap");
        std::fs::copy(&first, &backup).unwrap();
        ms.ensure_stream("after-backup").await.unwrap();
        // Pruning keeps the newest `keep`.
        for _ in 0..3 {
            tokio::time::sleep(Duration::from_millis(2)).await;
            ms.export_backup(&backups, 2).await.unwrap();
        }
        assert_eq!(std::fs::read_dir(&backups).unwrap().count(), 2);
        let uuid = ms.cluster_status().cluster_uuid;
        ms.shutdown().await;
        (uuid, backup)
    };

    // Inspect a stopped node offline.
    let mut out = Vec::new();
    let n = rsearch_metastore::offline::dump(&dir.path().join("meta"), Some("streams_by_name"), &mut out).unwrap();
    assert_eq!(n, 2);
    assert!(String::from_utf8_lossy(&out).contains("after-backup"));
    assert!(rsearch_metastore::offline::get(&dir.path().join("meta"), "streams_by_name", "before-backup")
        .unwrap()
        .is_some());

    // Quorum lost, this voter survived: a new cluster keeps everything.
    rsearch_metastore::offline::force_new_cluster(&dir.path().join("meta")).unwrap();
    {
        let mut opts = options(dir.path());
        // The recovery marker overrides formation settings once.
        opts.bootstrap_single_node = false;
        opts.seed_nodes = vec!["http://unreachable:9200".into()];
        let ms = Metastore::open(opts, Arc::new(NoPeers)).await.unwrap();
        ms.wait_ready(Duration::from_secs(10)).await.unwrap();
        assert_ne!(ms.cluster_status().cluster_uuid, uuid_before, "a new cluster id");
        assert!(ms.get_stream("after-backup").await.is_ok());
        assert!(ms.safe_mode().await.unwrap(), "force-new-cluster starts in safe mode");
        ms.ensure_stream("post-recovery").await.unwrap();
        ms.shutdown().await;
    }

    // Every voter lost: restore the older backup into a fresh directory.
    let fresh = tempfile::tempdir().unwrap();
    rsearch_metastore::offline::restore(&fresh.path().join("meta"), &backup, false).unwrap();
    let ms = open_at(fresh.path()).await;
    assert!(ms.get_stream("before-backup").await.is_ok());
    assert!(ms.get_stream("after-backup").await.is_err(), "newer than the backup");
    assert!(ms.safe_mode().await.unwrap(), "restore starts in safe mode");
    ms.set_safe_mode(false).await.unwrap();
    assert!(!ms.safe_mode().await.unwrap());
}
