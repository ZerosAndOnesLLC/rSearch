//! Stream-worker backpressure and background split builds, against a
//! real single-node Raft metastore and fs storage in a temp dir.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use rsearch_index::DocIdentity;
use rsearch_ingest::{IngestError, IngestPipeline, PipelineConfig, Wal, WalItem};
use rsearch_metastore::{Metastore, MetastoreOptions, PeerTransport, TransportError};
use rsearch_storage::FsStorage;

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

struct Node {
    _dir: tempfile::TempDir,
    pipeline: IngestPipeline,
    wal: Arc<Wal>,
    metastore: Metastore,
}

async fn node(queue_capacity: usize, max_batch_docs: usize, queue_wait: Duration) -> Node {
    let dir = tempfile::tempdir().unwrap();
    let metastore = Metastore::open(
        MetastoreOptions {
            node_id: "node-1".into(),
            advertise_addr: "http://node-1:9200".into(),
            meta_dir: dir.path().join("meta"),
            seed_nodes: vec![],
            initial_voters: vec![],
            bootstrap_single_node: true,
            heartbeat_ms: 50,
            election_timeout_ms: 150,
            snapshot_every_logs: 1000,
            write_timeout: Duration::from_secs(10),
            read_index_timeout: Duration::from_secs(5),
        },
        Arc::new(NoPeers),
    )
    .await
    .unwrap();
    metastore.wait_ready(Duration::from_secs(10)).await.unwrap();
    let (wal, _) = Wal::open(dir.path().join("wal"), 64 << 20).unwrap();
    let wal = Arc::new(wal);
    let pipeline = IngestPipeline::new(
        PipelineConfig {
            max_batch_docs,
            max_batch_secs: 300,
            document_max_batch_secs: 300,
            queue_capacity,
            queue_wait,
            work_dir: dir.path().join("staging"),
            memory_budget: 32 << 20,
            node_id: "node-1".into(),
        },
        Arc::new(FsStorage::new(dir.path().join("storage"))),
        metastore.clone(),
        wal.clone(),
    );
    Node {
        _dir: dir,
        pipeline,
        wal,
        metastore,
    }
}

/// WAL-append and enqueue `n` docs one after another, as a `_bulk`
/// request does. Returns (accepted, saturated).
async fn write(node: &Node, stream: &str, n: usize) -> (usize, usize) {
    let stream_id = node.pipeline.stream_info(stream).await.unwrap().id;
    let (mut accepted, mut saturated) = (0, 0);
    for i in 0..n {
        let seq = node.pipeline.next_seq();
        let id = format!("d{seq}");
        let doc: Arc<str> = Arc::from(format!(r#"{{"@timestamp":"2026-01-01T00:00:00Z","n":{i}}}"#));
        let pos = node
            .wal
            .append_batch(&[WalItem {
                stream: stream.into(),
                stream_id: Some(stream_id),
                id: id.clone(),
                seq,
                tombstone: false,
                doc: doc.clone(),
            }])
            .unwrap()[0];
        match node.pipeline.enqueue(stream, doc, DocIdentity::new(id, seq), pos).await {
            Ok(()) => accepted += 1,
            Err(IngestError::Saturated) => {
                node.wal.confirm(&[pos]);
                saturated += 1;
            }
            Err(e) => panic!("enqueue failed: {e}"),
        }
    }
    (accepted, saturated)
}

/// Published splits of `stream`, in publish order.
async fn splits(node: &Node, stream: &str) -> Vec<rsearch_metastore::SplitRecord> {
    let id = node.metastore.get_stream(stream).await.unwrap().id;
    let mut splits = node.metastore.splits_for_query(id, None, None, 10_000).await.unwrap();
    splits.sort_by_key(|s| s.id);
    splits
}

async fn published_docs(node: &Node, stream: &str) -> i64 {
    splits(node, stream).await.iter().map(|s| s.doc_count).sum()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_queue_waits_instead_of_rejecting() {
    // One-doc batches through a one-slot queue: the queue is full
    // whenever the worker waits on a build, which the zero-wait test
    // below shows happens under the same load.
    let node = node(1, 1, Duration::from_secs(30)).await;
    let (accepted, saturated) = write(&node, "logs", 60).await;
    assert_eq!((accepted, saturated), (60, 0));
    node.pipeline.flush_stream("logs").await.unwrap();
    assert_eq!(published_docs(&node, "logs").await, 60);
    assert_eq!(node.wal.outstanding(), 0, "every accepted doc confirmed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn zero_wait_rejects_when_full() {
    let node = node(1, 1, Duration::ZERO).await;
    let (accepted, saturated) = write(&node, "logs", 200).await;
    assert_eq!(accepted + saturated, 200);
    assert!(saturated > 0, "a one-slot queue behind a build must fill");
    node.pipeline.flush_stream("logs").await.unwrap();
    assert_eq!(published_docs(&node, "logs").await, accepted as i64);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn batches_publish_in_cut_order() {
    let node = node(1000, 10, Duration::from_secs(30)).await;
    assert_eq!(write(&node, "logs", 200).await, (200, 0));
    node.pipeline.flush_stream("logs").await.unwrap();
    let splits = splits(&node, "logs").await;
    assert_eq!(splits.len(), 20);
    assert!(splits.iter().all(|s| s.doc_count == 10));
    for pair in splits.windows(2) {
        assert!(
            pair[0].seq_max.unwrap() < pair[1].seq_min.unwrap(),
            "split published out of order: {:?} then {:?}",
            (pair[0].seq_min, pair[0].seq_max),
            (pair[1].seq_min, pair[1].seq_max)
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refresh_waits_for_the_batch_in_flight() {
    let node = node(1000, 5, Duration::from_secs(30)).await;
    // Exactly one full batch: it is cut and building when the refresh
    // arrives with nothing buffered behind it.
    assert_eq!(write(&node, "a", 5).await, (5, 0));
    node.pipeline.flush_stream("a").await.unwrap();
    assert_eq!(published_docs(&node, "a").await, 5);

    // A batch in flight plus a partial one buffered behind it.
    assert_eq!(write(&node, "b", 7).await, (7, 0));
    node.pipeline.flush_stream("b").await.unwrap();
    assert_eq!(published_docs(&node, "b").await, 7);
}
