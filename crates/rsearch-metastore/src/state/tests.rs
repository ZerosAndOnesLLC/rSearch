//! State-machine tests: each command's effects, atomicity on logical
//! failure, index/rollup consistency, and snapshot round trips.

use std::collections::HashSet;

use super::apply::apply;
use super::command::{ApplyError, Command, LocationEntry, Reply, SplitSpec, TombstoneEntry};
use super::read;
use super::store::StateStore;
use crate::types::{SplitState, StreamMode};

struct Fixture {
    _dir: tempfile::TempDir,
    store: StateStore,
}

fn fixture() -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let store = StateStore::open(&dir.path().join("state.redb")).unwrap();
    Fixture { _dir: dir, store }
}

impl Fixture {
    fn run(&self, now: i64, cmd: Command) -> Reply {
        self.store.write(|t| apply(t, now, &cmd)).unwrap()
    }

    fn stream(&self, name: &str) -> i64 {
        match self.run(0, Command::EnsureStream { name: name.into(), mode: None }) {
            Reply::Stream(s) => s.id as i64,
            other => panic!("{other:?}"),
        }
    }

    fn split(&self, now: i64, stream: i64, id: &str, start: i64, end: i64, publish: bool) {
        let r = self.run(
            now,
            Command::StageSplit {
                split: spec(stream, id, start, end),
                publish,
            },
        );
        assert!(matches!(r, Reply::Unit), "{r:?}");
    }
}

fn spec(stream: i64, id: &str, start: i64, end: i64) -> SplitSpec {
    SplitSpec {
        split_id: id.into(),
        stream_id: stream,
        storage_key: format!("streams/s/{id}.split"),
        doc_count: 10,
        size_bytes: 100,
        time_start_millis: start,
        time_end_millis: end,
        footer_len: 1,
        created_by: Some("n1".into()),
        seq_min: Some(1),
        seq_max: Some(5),
        tombstone_seq_applied: 0,
        schema_version: 1,
        dynamic_fields: None,
    }
}

fn err(r: Reply) -> ApplyError {
    match r {
        Reply::Err(e) => e,
        other => panic!("expected error, got {other:?}"),
    }
}

#[test]
fn streams_ensure_list_mapping_cas() {
    let f = fixture();
    let a = f.stream("b-stream");
    let b = f.stream("a-stream");
    assert_eq!(f.stream("b-stream"), a, "ensure is idempotent");
    assert_ne!(a, b);
    let names: Vec<String> = f
        .store
        .read(|t| read::list_streams(t))
        .unwrap()
        .into_iter()
        .map(|s| s.name)
        .collect();
    assert_eq!(names, ["a-stream", "b-stream"]);

    let m1 = serde_json::json!({"properties": {"x": {"type": "keyword"}}});
    let ok = f.run(
        1,
        Command::UpdateStreamMapping {
            name: "a-stream".into(),
            expected: Some(serde_json::json!({})),
            mapping: m1.clone(),
        },
    );
    assert!(matches!(ok, Reply::Bool(true)));
    let stale = f.run(
        2,
        Command::UpdateStreamMapping {
            name: "a-stream".into(),
            expected: Some(serde_json::json!({})),
            mapping: serde_json::json!({"lost": true}),
        },
    );
    assert!(matches!(stale, Reply::Bool(false)), "CAS must reject a stale expectation");
    let got = f.store.read(|t| read::get_stream(t, "a-stream")).unwrap().unwrap();
    assert_eq!(got.mapping, m1);
    let missing = f.run(
        3,
        Command::UpdateStreamMapping {
            name: "nope".into(),
            expected: None,
            mapping: serde_json::json!({}),
        },
    );
    assert_eq!(err(missing), ApplyError::StreamNotFound("nope".into()));
}

#[test]
fn stream_mode_is_fixed_once_data_exists() {
    let f = fixture();
    let s = f.stream("docs");
    let r = f.run(1, Command::SetStreamMode { name: "docs".into(), mode: StreamMode::Document });
    assert!(matches!(r, Reply::Unit));
    f.split(2, s, "s1", 0, 10, true);
    let r = f.run(3, Command::SetStreamMode { name: "docs".into(), mode: StreamMode::Log });
    assert_eq!(err(r), ApplyError::StreamModeFixed("docs".into()));
}

#[test]
fn log_stream_promotes_to_document_with_data() {
    let f = fixture();
    let s = f.stream("logs");
    f.split(1, s, "s1", 0, 10, true);
    let r = f.run(2, Command::PromoteStreamToDocument { name: "logs".into() });
    assert!(matches!(r, Reply::Bool(true)), "a log stream with splits promotes");
    let got = f.store.read(|t| read::get_stream(t, "logs")).unwrap().unwrap();
    assert_eq!(got.mode, "document");
    let again = f.run(3, Command::PromoteStreamToDocument { name: "logs".into() });
    assert!(matches!(again, Reply::Bool(false)), "promotion is idempotent");
    let missing = f.run(4, Command::PromoteStreamToDocument { name: "nope".into() });
    assert_eq!(err(missing), ApplyError::StreamNotFound("nope".into()));
}

#[test]
fn split_lifecycle_and_query_pruning() {
    let f = fixture();
    let s = f.stream("logs");
    f.split(1, s, "a", 0, 100, true);
    f.split(1, s, "b", 50, 200, true);
    f.split(1, s, "c", 300, 400, true);
    f.split(1, s, "staged", 0, 1000, false);
    let ids = |start, end, limit| -> Vec<String> {
        f.store
            .read(|t| read::splits_for_query(t, s, start, end, limit))
            .unwrap()
            .into_iter()
            .map(|r| r.split_id)
            .collect()
    };
    assert_eq!(ids(Some(90), Some(120), 10), ["a", "b"]);
    assert_eq!(ids(Some(250), None, 10), ["c"]);
    assert_eq!(ids(None, None, 2), ["a", "b"], "limit applies in time_start order");
    assert_eq!(ids(Some(401), None, 10), Vec::<String>::new());

    let r = f.run(2, Command::PublishSplit { split_id: "a".into() });
    assert_eq!(err(r), ApplyError::SplitStateConflict("a".into()));
    let r = f.run(2, Command::PublishSplit { split_id: "staged".into() });
    assert!(matches!(r, Reply::Unit));
    let mut other = spec(s, "a", 0, 1);
    other.storage_key = "elsewhere".into();
    let r = f.run(3, Command::StageSplit { split: other, publish: false });
    assert!(matches!(err(r), ApplyError::Conflict(_)), "split_id is unique");
    let r = f.run(3, Command::StageSplit { split: spec(s, "a", 0, 100), publish: true });
    assert!(matches!(r, Reply::Unit), "a retried identical registration is a no-op");

    let stats = f.store.read(|t| read::stream_stats_rows(t)).unwrap();
    assert_eq!(stats[0].1, 4, "published split count");
    assert_eq!(stats[0].2, 40, "published docs");
}

#[test]
fn swap_is_compare_and_set_and_atomic() {
    let f = fixture();
    let s = f.stream("logs");
    f.split(1, s, "src1", 0, 10, true);
    f.split(1, s, "src2", 10, 20, true);
    f.split(1, s, "merged", 0, 20, false);
    // A source retired meanwhile (retention, another merge): reject.
    f.run(2, Command::MarkSplitsForDelete { split_ids: vec!["src2".into()] });
    let r = f.run(
        3,
        Command::SwapSplits {
            old_split_ids: vec!["src1".into(), "src2".into()],
            new_split_id: "merged".into(),
        },
    );
    assert!(matches!(err(r), ApplyError::SplitStateConflict(_)));
    let state_of = |id: &str| {
        f.store
            .read(|t| super::index::split_by_split_id(t, id))
            .unwrap()
            .unwrap()
            .state
    };
    assert_eq!(state_of("merged"), SplitState::Staged, "rejected swap changes nothing");
    assert_eq!(state_of("src1"), SplitState::Published);

    f.split(4, s, "merged2", 0, 10, false);
    let r = f.run(
        5,
        Command::SwapSplits {
            old_split_ids: vec!["src1".into()],
            new_split_id: "merged2".into(),
        },
    );
    assert!(matches!(r, Reply::Unit));
    assert_eq!(state_of("merged2"), SplitState::Published);
    assert_eq!(state_of("src1"), SplitState::MarkedForDelete);
}

#[test]
fn gc_and_stale_staged_respect_time() {
    let f = fixture();
    let s = f.stream("logs");
    f.split(1_000, s, "orphan", 0, 1, false);
    f.split(1_000, s, "old", 0, 1, true);
    f.run(2_000, Command::MarkSplitsForDelete { split_ids: vec!["old".into()] });
    let stale = |now, age| f.store.read(|t| read::stale_staged_splits(t, now, age, 10)).unwrap().len();
    assert_eq!(stale(1_500, 600), 0);
    assert_eq!(stale(1_601, 600), 1);
    let gc = |now, grace| f.store.read(|t| read::gc_candidates(t, now, grace, 10)).unwrap().len();
    assert_eq!(gc(2_500, 600), 0);
    assert_eq!(gc(2_601, 600), 1);
    let r = f.run(3_000, Command::DeleteSplits { split_ids: vec!["old".into(), "ghost".into()] });
    assert!(matches!(r, Reply::Count(1)));
    assert_eq!(gc(10_000, 0), 0);
}

#[test]
fn retire_frees_the_name_and_purge_drops_the_row() {
    let f = fixture();
    let s = f.stream("logs");
    f.split(1, s, "a", 0, 10, true);
    f.run(1, Command::UpsertTombstones {
        items: vec![TombstoneEntry { stream_id: s, doc_id: "d".into(), before_seq: 5 }],
    });
    let r = f.run(2, Command::RetireStream { name: "logs".into() });
    assert!(matches!(r, Reply::Id(id) if id == s));
    assert!(f.store.read(|t| read::get_stream(t, "logs")).unwrap().is_none());
    let retired = f.store.read(|t| read::get_stream_by_id(t, s)).unwrap().unwrap();
    assert_eq!(retired.name, format!(".deleted-{s}-logs"));
    assert_ne!(f.stream("logs"), s, "name is free for re-creation");
    // Not purged while a split row still references it.
    assert!(matches!(f.run(3, Command::PurgeDeletedStreams { limit: 100 }), Reply::Count(0)));
    f.run(4, Command::DeleteSplits { split_ids: vec!["a".into()] });
    assert!(matches!(f.run(5, Command::PurgeDeletedStreams { limit: 100 }), Reply::Count(1)));
    assert!(f.store.read(|t| read::get_stream_by_id(t, s)).unwrap().is_none());
}

#[test]
fn tombstones_raise_resequence_page_and_purge() {
    let f = fixture();
    let s = f.stream("docs");
    let up = |now, doc: &str, before| {
        f.run(now, Command::UpsertTombstones {
            items: vec![TombstoneEntry { stream_id: s, doc_id: doc.into(), before_seq: before }],
        })
    };
    up(1, "x", 10);
    up(1, "y", 10);
    assert!(matches!(up(2, "x", 5), Reply::Count(0)), "a lower bound is ignored");
    assert!(matches!(up(3, "x", 20), Reply::Count(1)));
    let page = f.store.read(|t| read::tombstones_since(t, s, 0, 10)).unwrap();
    assert_eq!(
        page.iter().map(|(_, d, b)| (d.as_str(), *b)).collect::<Vec<_>>(),
        [("y", 10), ("x", 20)],
        "a raised tombstone is re-sequenced after the others"
    );
    let after_first = f.store.read(|t| read::tombstones_since(t, s, page[0].0, 10)).unwrap();
    assert_eq!(after_first.len(), 1);
    let bounds = f
        .store
        .read(|t| read::tombstone_bounds(t, &[(s, "x".into()), (s, "zzz".into())]))
        .unwrap();
    assert_eq!(bounds, [(s, "x".to_string(), 20)]);

    // A split that has applied nothing pins every tombstone.
    f.split(4, s, "sp", 0, 1, true);
    let purge = |now| f.run(now, Command::PurgeTombstones { grace_ms: 10, limit: 100 });
    assert!(matches!(purge(1_000), Reply::Count(0)));
    let max_seq = page.iter().map(|(seq, _, _)| *seq).max().unwrap();
    f.run(5, Command::MarkTombstonesApplied { split_id: "sp".into(), through_seq: max_seq });
    assert!(matches!(purge(1_000), Reply::Count(2)));
    assert!(f.store.read(|t| read::tombstones_since(t, s, 0, 10)).unwrap().is_empty());
}

#[test]
fn placement_rows_summaries_and_under_replication() {
    let f = fixture();
    for n in ["n1", "n2", "n3"] {
        f.run(0, Command::RegisterNode { id: n.into(), roles: vec![], address: None });
    }
    let rec = |now, key: &str, node: &str, only| {
        f.run(now, Command::RecordLocations {
            entries: vec![LocationEntry { storage_key: key.into(), node_id: node.into(), size_bytes: 7 }],
            only_if_known: only,
        })
    };
    assert!(matches!(rec(1, "k1", "n1", true), Reply::Inserted(v) if v == [None]));
    assert!(matches!(rec(1, "k1", "n1", false), Reply::Inserted(v) if v == [Some(true)]));
    assert!(matches!(rec(2, "k1", "n1", true), Reply::Inserted(v) if v == [Some(false)]));
    rec(1, "k1", "n2", false);
    rec(1, "k2", "n3", false);
    let held = f.store.read(|t| read::node_held_bytes(t)).unwrap();
    assert_eq!(held.get("n1"), Some(&7));

    let live: HashSet<String> = ["n1", "n2"].iter().map(|s| s.to_string()).collect();
    let under = f
        .store
        .read(|t| read::under_replicated_keys(t, 2, &live, 100, 10, 10))
        .unwrap();
    assert_eq!(under, [("k2".to_string(), 0)], "k2's only holder is not live");

    assert_eq!(
        f.store.read(|t| read::stray_object_keys(t, 100, 10, 10)).unwrap(),
        ["k1", "k2"],
        "no split references either key"
    );
    assert_eq!(
        f.store.read(|t| read::object_keys_with_prefix(t, "k")).unwrap(),
        ["k1", "k2"]
    );

    // Expire n1 and n3: n1's k1 row goes (n2 still holds it), n3's k2 row
    // is k2's last copy and stays.
    let r = f.run(3, Command::ExpireNodes { ids: vec!["n1".into(), "n3".into()] });
    assert!(matches!(r, Reply::Count(2)));
    let holders = |k: &str| -> Vec<String> {
        f.store.read(|t| read::holders(t, k)).unwrap().into_iter().map(|(n, _)| n).collect()
    };
    assert_eq!(holders("k1"), ["n2"]);
    assert_eq!(holders("k2"), ["n3"]);

    f.run(4, Command::RemoveLocations { entries: vec![("k1".into(), None)] });
    assert!(holders("k1").is_empty());
    assert!(!f.store.read(|t| read::object_known(t, "k1")).unwrap());
}

#[test]
fn users_sessions_and_api_keys() {
    let f = fixture();
    let first = f.run(1, Command::UpsertUser {
        username: "alice".into(),
        password_hash: "h".into(),
        role: "user".into(),
        streams: vec!["*".into()],
        admin_if_first: true,
    });
    let Reply::User(alice, true) = first else { panic!("{first:?}") };
    assert_eq!(alice.role, "admin", "the first user is the bootstrap admin");
    let second = f.run(2, Command::UpsertUser {
        username: "bob".into(),
        password_hash: "h".into(),
        role: "user".into(),
        streams: vec![],
        admin_if_first: true,
    });
    let Reply::User(bob, false) = second else { panic!("{second:?}") };
    assert_eq!(bob.role, "user");

    f.run(3, Command::CreateSession { token_hash: "t1".into(), user_id: bob.id as i64, expires_ms: 100 });
    assert!(f.store.read(|t| read::session_user(t, "t1", 99)).unwrap().is_some());
    assert!(f.store.read(|t| read::session_user(t, "t1", 100)).unwrap().is_none());
    f.run(4, Command::DeleteUser { username: "bob".into() });
    assert!(f.store.read(|t| read::session_user(t, "t1", 0)).unwrap().is_none(), "sessions cascade");

    f.run(5, Command::CreateApiKey { name: "k".into(), key_hash: "h1".into(), actions: vec![], streams: vec![] });
    let r = f.run(6, Command::CreateApiKey { name: "other".into(), key_hash: "h1".into(), actions: vec![], streams: vec![] });
    assert!(matches!(err(r), ApplyError::Conflict(_)));
    f.run(7, Command::CreateApiKey { name: "k".into(), key_hash: "h2".into(), actions: vec![], streams: vec![] });
    assert!(f.store.read(|t| read::api_key_by_hash(t, "h1")).unwrap().is_none(), "rotated hash");
    assert!(f.store.read(|t| read::api_key_by_hash(t, "h2")).unwrap().is_some());
}

#[test]
fn alerts_schedule_and_scrolls_expire() {
    let f = fixture();
    let r = f.run(0, Command::UpsertAlert {
        name: "a".into(),
        stream: "s".into(),
        query: serde_json::json!({}),
        condition_op: "gt".into(),
        threshold: 1,
        window_secs: 60,
        interval_secs: 60,
        webhook_url: "http://x".into(),
        enabled: true,
    });
    assert!(matches!(r, Reply::Alert(_)));
    assert_eq!(f.store.read(|t| read::due_alerts(t, 0)).unwrap().len(), 1);
    f.run(1_000, Command::RecordAlertRun { name: "a".into(), status: "ok".into(), count: Some(3) });
    assert!(f.store.read(|t| read::due_alerts(t, 60_000)).unwrap().is_empty());
    assert_eq!(f.store.read(|t| read::due_alerts(t, 61_001)).unwrap().len(), 1);

    f.run(0, Command::CreateScroll {
        id: "sc".into(),
        stream: "s".into(),
        request: serde_json::json!({}),
        cursor: None,
        total: serde_json::json!(5),
        expires_ms: 100,
    });
    f.run(50, Command::AdvanceScroll { id: "sc".into(), cursor: Some(serde_json::json!([1])), expires_ms: Some(200) });
    let sc = f.store.read(|t| read::get_scroll(t, "sc", 150)).unwrap().unwrap();
    assert_eq!(sc.cursor, Some(serde_json::json!([1])));
    assert!(matches!(f.run(150, Command::PurgeExpired { limit: 10 }), Reply::Count(0)));
    assert!(matches!(f.run(200, Command::PurgeExpired { limit: 10 }), Reply::Count(1)));
}

#[test]
fn snapshot_round_trips_every_table() {
    let f = fixture();
    let s = f.stream("logs");
    f.split(1, s, "a", 0, 10, true);
    f.run(1, Command::RecordLocations {
        entries: vec![LocationEntry { storage_key: "k".into(), node_id: "n".into(), size_bytes: 1 }],
        only_if_known: false,
    });
    let snap = f._dir.path().join("snap.bin");
    f.store.export_with(&snap, |_| Ok(())).unwrap();

    let g = fixture();
    g.stream("junk");
    g.store.import(&snap).unwrap();
    assert!(g.store.read(|t| read::get_stream(t, "junk")).unwrap().is_none(), "import replaces state");
    assert_eq!(
        g.store.read(|t| read::splits_for_query(t, s, None, None, 10)).unwrap().len(),
        1
    );
    assert_eq!(g.store.read(|t| read::holders(t, "k")).unwrap().len(), 1);
    // Counters survive: the next stream id continues after the snapshot's.
    assert!(g.stream("next") > s);
}

#[test]
fn retried_request_returns_the_first_reply_without_reapplying() {
    use super::apply::apply_request;
    use super::command::Request;
    let f = fixture();
    let req = Request {
        now_ms: 1,
        fence_term: None,
        cmd: Command::UpsertUser {
            username: "root".into(),
            password_hash: "h".into(),
            role: "user".into(),
            streams: vec![],
            admin_if_first: true,
        },
        req_id: Some("req-1".into()),
    };
    let first = f.store.write(|t| apply_request(t, &req, 1)).unwrap();
    // The retry of the same logical write (the first's outcome was unknown)
    // must not demote the bootstrap admin it created.
    let retry = f.store.write(|t| apply_request(t, &req, 2)).unwrap();
    for r in [first, retry] {
        let Reply::User(user, true) = r else { panic!("{r:?}") };
        assert_eq!(user.role, "admin");
    }
    // Remembered replies expire with PurgeExpired after the dedup window.
    f.run(1 + super::apply::REQUEST_DEDUP_MS + 1, Command::PurgeExpired { limit: 10 });
    let again = f.store.write(|t| apply_request(t, &req, 3)).unwrap();
    assert!(matches!(again, Reply::User(_, false)));
}

mod aliases {
    use super::*;
    use crate::types::{AliasAction, AliasProps};

    fn add(indices: &[&str], alias: &str, props: AliasProps) -> AliasAction {
        AliasAction::Add {
            indices: indices.iter().map(|s| s.to_string()).collect(),
            aliases: vec![alias.to_string()],
            props,
        }
    }

    fn remove(index: &str, alias: &str, must_exist: Option<bool>) -> AliasAction {
        AliasAction::Remove {
            indices: vec![index.to_string()],
            aliases: vec![alias.to_string()],
            must_exist,
        }
    }

    fn act(f: &Fixture, actions: Vec<AliasAction>) -> Reply {
        f.run(0, Command::AliasActions { actions })
    }

    fn pairs(f: &Fixture) -> Vec<(String, String)> {
        f.store
            .read(super::super::apply_alias::all_aliases)
            .unwrap()
            .into_keys()
            .collect()
    }

    fn p(a: &str, i: &str) -> (String, String) {
        (a.to_string(), i.to_string())
    }

    #[test]
    fn add_remove_and_globs() {
        let f = fixture();
        f.stream("al-a");
        f.stream("al-b");
        assert!(matches!(act(&f, vec![add(&["al-*"], "x", AliasProps::default())]), Reply::Names(v) if v.is_empty()));
        assert_eq!(pairs(&f), [p("x", "al-a"), p("x", "al-b")]);
        // Remove by alias glob from one index.
        assert!(matches!(act(&f, vec![remove("al-a", "x*", None)]), Reply::Names(_)));
        assert_eq!(pairs(&f), [p("x", "al-b")]);
        // Missing alias: 404 unless must_exist=false.
        assert!(matches!(
            act(&f, vec![remove("al-a", "nope", None)]),
            Reply::Err(ApplyError::AliasesMissing(a)) if a == "nope"
        ));
        assert!(matches!(act(&f, vec![remove("al-a", "nope", Some(false))]), Reply::Names(_)));
        // Unknown index.
        assert!(matches!(
            act(&f, vec![add(&["zz"], "y", AliasProps::default())]),
            Reply::Err(ApplyError::IndexNotFound(i)) if i == "zz"
        ));
    }

    #[test]
    fn a_failed_request_changes_nothing() {
        let f = fixture();
        f.stream("al-a");
        f.stream("al-b");
        let w = AliasProps {
            is_write_index: Some(true),
            ..Default::default()
        };
        act(&f, vec![add(&["al-a"], "x", w.clone())]);
        // The first action would apply, the second breaks the
        // one-write-index rule: neither lands.
        let r = act(
            &f,
            vec![add(&["al-a"], "y", AliasProps::default()), add(&["al-b"], "x", w)],
        );
        assert!(
            matches!(&r, Reply::Err(ApplyError::MultipleWriteIndices { alias, indices })
                if alias == "x" && indices == &["al-a", "al-b"]),
            "{r:?}"
        );
        assert_eq!(pairs(&f), [p("x", "al-a")]);
    }

    #[test]
    fn names_are_validated_and_exclusive() {
        let f = fixture();
        f.stream("al-a");
        for bad in ["_x", "-x", "a*b", "a,b", "a b"] {
            assert!(matches!(
                act(&f, vec![add(&["al-a"], bad, AliasProps::default())]),
                Reply::Err(ApplyError::InvalidAliasName(_))
            ));
        }
        // An alias cannot take an index's name, nor an index an alias's.
        assert!(matches!(
            act(&f, vec![add(&["al-a"], "al-a", AliasProps::default())]),
            Reply::Err(ApplyError::InvalidAliasName(_))
        ));
        act(&f, vec![add(&["al-a"], "x", AliasProps::default())]);
        assert!(matches!(
            f.run(0, Command::EnsureStream { name: "x".into(), mode: None }),
            Reply::Err(ApplyError::IndexNameIsAlias(n)) if n == "x"
        ));
    }

    #[test]
    fn deleting_an_index_drops_its_aliases() {
        let f = fixture();
        f.stream("al-a");
        f.stream("al-b");
        act(&f, vec![add(&["al-a", "al-b"], "x", AliasProps::default())]);
        f.run(1, Command::RetireStream { name: "al-a".into() });
        assert_eq!(pairs(&f), [p("x", "al-b")]);
        // remove_index deletes the index itself, atomically with the rest.
        let r = act(
            &f,
            vec![
                add(&["al-b"], "y", AliasProps::default()),
                AliasAction::RemoveIndex {
                    indices: vec!["al-b".into()],
                },
            ],
        );
        assert!(matches!(&r, Reply::Names(v) if v == &["al-b"]), "{r:?}");
        assert!(pairs(&f).is_empty());
        assert!(f.store.read(|t| read::get_stream(t, "al-b")).unwrap().is_none());
    }
}

mod templates {
    use std::collections::BTreeMap;

    use super::*;
    use crate::state::apply_template::TemplateKind;
    use crate::templates::{ComponentTemplate, IndexTemplate, TemplateBody};
    use crate::types::AliasProps;
    use serde_json::json;

    fn body(mapping: serde_json::Value, aliases: &[(&str, bool)], mode: Option<&str>) -> TemplateBody {
        TemplateBody {
            settings: mode.map(|m| json!({"index": {"mode": m}})),
            mappings: Some(mapping.clone()),
            canonical_mappings: Some(mapping),
            aliases: Some(
                aliases
                    .iter()
                    .map(|(a, w)| {
                        (
                            a.to_string(),
                            AliasProps {
                                is_write_index: w.then_some(true),
                                ..Default::default()
                            },
                        )
                    })
                    .collect(),
            ),
        }
    }

    fn put(f: &Fixture, name: &str, t: IndexTemplate) -> Reply {
        f.run(0, Command::PutIndexTemplate { name: name.into(), template: t, create: false })
    }

    fn rejected(r: &Reply) -> Option<(u16, String)> {
        match r {
            Reply::Err(ApplyError::Rejected { status, reason, .. }) => Some((*status, reason.clone())),
            _ => None,
        }
    }

    #[test]
    fn auto_create_applies_the_matching_template() {
        let f = fixture();
        let r = f.run(
            0,
            Command::PutComponentTemplate {
                name: "c".into(),
                template: ComponentTemplate {
                    template: body(json!({"properties": {"a": {"type": "keyword"}}}), &[], None),
                    ..Default::default()
                },
                create: false,
            },
        );
        assert!(matches!(r, Reply::Unit), "{r:?}");
        let t = IndexTemplate {
            index_patterns: vec!["t-*".into()],
            composed_of: vec!["c".into()],
            template: Some(body(json!({"properties": {"b": {"type": "long"}}}), &[("ta", true)], Some("document"))),
            ..Default::default()
        };
        assert!(matches!(put(&f, "tp", t), Reply::Unit));
        let Reply::Stream(row) = f.run(0, Command::EnsureStream { name: "t-1".into(), mode: Some(StreamMode::Log) }) else {
            panic!()
        };
        assert_eq!(row.mode, "document");
        assert_eq!(row.mapping, json!({"properties": {"a": {"type": "keyword"}, "b": {"type": "long"}}}));
        let aliases = f.store.read(super::super::apply_alias::all_aliases).unwrap();
        assert!(aliases.contains_key(&("ta".to_string(), "t-1".to_string())));
        // A second match would give `ta` two write indices: the creation
        // fails as a whole, as in OpenSearch.
        let r = f.run(0, Command::EnsureStream { name: "t-2".into(), mode: None });
        assert!(matches!(r, Reply::Err(ApplyError::MultipleWriteIndices { .. })), "{r:?}");
        assert!(f.store.read(|t| read::get_stream(t, "t-2")).unwrap().is_none());
        // Non-matching names are untouched.
        let Reply::Stream(row) = f.run(0, Command::EnsureStream { name: "other".into(), mode: None }) else {
            panic!()
        };
        assert_eq!((row.mode.as_str(), row.mapping), ("log", json!({})));
    }

    #[test]
    fn template_rules() {
        let f = fixture();
        let missing = IndexTemplate {
            index_patterns: vec!["a*".into()],
            composed_of: vec!["nope".into()],
            ..Default::default()
        };
        assert_eq!(rejected(&put(&f, "m", missing)).unwrap().0, 400);
        let a = IndexTemplate {
            index_patterns: vec!["a*".into()],
            priority: Some(5),
            ..Default::default()
        };
        assert!(matches!(put(&f, "a", a.clone()), Reply::Unit));
        // Same priority, overlapping patterns: refused; replacing itself is fine.
        let b = IndexTemplate {
            index_patterns: vec!["ab*".into()],
            priority: Some(5),
            ..Default::default()
        };
        assert!(rejected(&put(&f, "b", b)).unwrap().1.contains("same priority [5]"));
        assert!(matches!(put(&f, "a", a.clone()), Reply::Unit));
        let r = f.run(0, Command::PutIndexTemplate { name: "a".into(), template: a, create: true });
        assert_eq!(rejected(&r).unwrap().1, "index template [a] already exists");
        // A component in use cannot be deleted.
        f.run(0, Command::PutComponentTemplate { name: "c".into(), template: Default::default(), create: false });
        put(
            &f,
            "u",
            IndexTemplate {
                index_patterns: vec!["u*".into()],
                composed_of: vec!["c".into()],
                ..Default::default()
            },
        );
        let r = f.run(0, Command::DeleteTemplates { kind: TemplateKind::Component, pattern: "c".into() });
        assert!(rejected(&r).unwrap().1.contains("still in use by index templates [u]"));
        let r = f.run(0, Command::DeleteTemplates { kind: TemplateKind::Index, pattern: "*".into() });
        assert!(matches!(&r, Reply::Names(n) if n.len() == 2), "{r:?}");
        let r = f.run(0, Command::DeleteTemplates { kind: TemplateKind::Index, pattern: "a".into() });
        assert_eq!(rejected(&r).unwrap(), (404, "index_template [a] missing".to_string()));
    }

    #[test]
    fn create_index_is_all_or_nothing() {
        let f = fixture();
        f.stream("taken");
        let mut aliases = BTreeMap::new();
        aliases.insert("taken".to_string(), AliasProps::default());
        let r = f.run(
            0,
            Command::CreateIndex { name: "n".into(), mode: StreamMode::Document, mapping: None, aliases, settings: BTreeMap::new() },
        );
        assert!(matches!(r, Reply::Err(ApplyError::InvalidAliasName(_))), "{r:?}");
        assert!(f.store.read(|t| read::get_stream(t, "n")).unwrap().is_none());
        let r = f.run(
            0,
            Command::CreateIndex { name: "taken".into(), mode: StreamMode::Document, mapping: None, aliases: BTreeMap::new(), settings: BTreeMap::new() },
        );
        assert!(matches!(r, Reply::StreamCreated(_, false)), "{r:?}");
    }
}

mod lifecycle {
    use std::collections::BTreeMap;

    use super::*;
    use crate::types::AliasProps;

    fn rollover(f: &Fixture, alias: &str, old: &str, new: &str) -> Reply {
        f.run(
            0,
            Command::RolloverAlias {
                alias: alias.into(),
                old_index: old.into(),
                new_index: new.into(),
                mode: StreamMode::Log,
                mapping: None,
                aliases: BTreeMap::new(),
                settings: BTreeMap::new(),
            },
        )
    }

    fn alias_rows(f: &Fixture, alias: &str) -> Vec<(String, Option<bool>)> {
        f.store
            .read(super::super::apply_alias::all_aliases)
            .unwrap()
            .into_iter()
            .filter(|((a, _), _)| a == alias)
            .map(|((_, i), row)| (i, row.is_write_index))
            .collect()
    }

    fn create_with_alias(f: &Fixture, index: &str, alias: &str, write: Option<bool>) {
        let mut aliases = BTreeMap::new();
        aliases.insert(alias.to_string(), AliasProps { is_write_index: write, ..Default::default() });
        let r = f.run(
            0,
            Command::CreateIndex {
                name: index.into(),
                mode: StreamMode::Log,
                mapping: None,
                aliases,
                settings: BTreeMap::new(),
            },
        );
        assert!(matches!(r, Reply::StreamCreated(_, true)), "{r:?}");
    }

    #[test]
    fn settings_update_all_or_nothing_and_reset() {
        let f = fixture();
        f.stream("a");
        f.stream("b");
        let mut set = BTreeMap::new();
        set.insert("index.blocks.write".to_string(), Some(serde_json::json!("true")));
        set.insert("index.retention_hours".to_string(), Some(serde_json::json!("48")));
        let r = f.run(1, Command::UpdateStreamSettings { names: vec!["a".into(), "nope".into()], set: set.clone() });
        assert_eq!(err(r), ApplyError::StreamNotFound("nope".into()));
        let a = f.store.read(|t| read::get_stream(t, "a")).unwrap().unwrap();
        assert!(a.settings.is_empty(), "a failed update changes nothing");
        let r = f.run(1, Command::UpdateStreamSettings { names: vec!["a".into(), "b".into()], set });
        assert!(matches!(r, Reply::Unit));
        for name in ["a", "b"] {
            let row = f.store.read(|t| read::get_stream(t, name)).unwrap().unwrap();
            assert_eq!(row.settings.get("index.blocks.write"), Some(&serde_json::json!("true")));
            assert_eq!(row.retention_hours, Some(48));
            assert!(!row.settings.contains_key("index.retention_hours"));
        }
        let mut reset = BTreeMap::new();
        reset.insert("index.blocks.write".to_string(), None);
        reset.insert("index.retention_hours".to_string(), None);
        f.run(2, Command::UpdateStreamSettings { names: vec!["a".into()], set: reset });
        let a = f.store.read(|t| read::get_stream(t, "a")).unwrap().unwrap();
        assert!(a.settings.is_empty() && a.retention_hours.is_none());
    }

    #[test]
    fn close_and_open_report_changes() {
        let f = fixture();
        f.stream("a");
        f.stream("b");
        let r = f.run(1, Command::SetStreamsClosed { names: vec!["a".into()], closed: true });
        assert!(matches!(&r, Reply::Names(n) if n == &["a".to_string()]), "{r:?}");
        let r = f.run(1, Command::SetStreamsClosed { names: vec!["a".into(), "b".into()], closed: true });
        assert!(matches!(&r, Reply::Names(n) if n == &["b".to_string()]), "already-closed a unchanged: {r:?}");
        let r = f.run(1, Command::SetStreamsClosed { names: vec!["a".into(), "x".into()], closed: false });
        assert_eq!(err(r), ApplyError::StreamNotFound("x".into()));
        assert!(f.store.read(|t| read::get_stream(t, "a")).unwrap().unwrap().closed, "all or nothing");
    }

    #[test]
    fn rollover_moves_the_write_role() {
        let f = fixture();
        create_with_alias(&f, "r-000001", "rw", Some(true));
        let r = rollover(&f, "rw", "r-000001", "r-000002");
        assert!(matches!(r, Reply::StreamCreated(_, true)), "{r:?}");
        assert_eq!(
            alias_rows(&f, "rw"),
            vec![("r-000001".to_string(), Some(false)), ("r-000002".to_string(), Some(true))]
        );
        // Stale old index: refused, nothing created.
        let r = rollover(&f, "rw", "r-000001", "r-000003");
        assert!(rejected_reason(&r).contains("does not point to a write index"), "{r:?}");
        assert!(f.store.read(|t| read::get_stream(t, "r-000003")).unwrap().is_none());
        let r = rollover(&f, "rw", "r-000002", "r-000001");
        assert!(rejected_reason(&r).contains("already exists"), "{r:?}");
        let r = rollover(&f, "nope", "r-000002", "r-000009");
        assert!(rejected_reason(&r).contains("does not exist"), "{r:?}");
    }

    #[test]
    fn rollover_of_an_implicit_write_index_moves_the_alias() {
        let f = fixture();
        create_with_alias(&f, "s-1", "s", None);
        let r = rollover(&f, "s", "s-1", "s-000002");
        assert!(matches!(r, Reply::StreamCreated(_, true)), "{r:?}");
        assert_eq!(alias_rows(&f, "s"), vec![("s-000002".to_string(), None)]);
    }

    fn rejected_reason(r: &Reply) -> String {
        match r {
            Reply::Err(ApplyError::Rejected { reason, .. }) => reason.clone(),
            other => format!("{other:?}"),
        }
    }
}
