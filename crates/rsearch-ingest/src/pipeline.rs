//! Per-stream indexer pipeline: bounded queues feed one worker per
//! stream; workers batch by count/age, build splits on blocking threads,
//! upload, publish in the metastore, then confirm the WAL.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::Value;
use tokio::sync::mpsc;
use tracing::{error, info, warn};

use rsearch_index::{DocIdentity, IndexMapping, MappedSchema, SplitBuilder};
use rsearch_metastore::{Metastore, StreamMode};
use rsearch_storage::Storage;

use crate::error::{IngestError, IngestResult};
use crate::wal::{Wal, WalItem, WalPos, WalReplay};

/// What the write path needs to know about a stream per request: its id
/// (tombstones are keyed by it) and its mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamInfo {
    /// The stream's metastore id.
    pub id: i64,
    /// Log or document mode.
    pub mode: StreamMode,
}

/// How long a resolved [`StreamInfo`] is reused before the metastore is
/// asked again. A mode can only change while a stream is empty, so
/// staleness is bounded and harmless; the node that changes it forgets
/// its own entry immediately.
const STREAM_INFO_TTL: Duration = Duration::from_secs(10);

/// Bits every stamp reserves for a per-node salt: `search_after` cursors
/// use `(timestamp, _seq)` as their paging position, so two nodes must
/// not be able to mint the same `_seq` in the same microsecond.
const SEQ_SALT_BITS: u32 = 10;
const SEQ_SALT_MASK: i64 = (1 << SEQ_SALT_BITS) - 1;

/// Write-sequence source: a hybrid logical clock. Stamps are micros
/// since epoch shifted left by [`SEQ_SALT_BITS`] with a node salt in the
/// low bits, forced strictly increasing across calls on one node, and
/// pushed past every sequence this node has *observed* from the cluster
/// (tombstone bounds of the ids being written, the stream's highest
/// published `_seq`) — so a replacement written on a node whose wall
/// clock lags the previous writer's still orders after it. Wall clocks
/// only set the pace; causality comes from the observations. The salt
/// (a hash of the node id) keeps stamps distinct across nodes even at
/// the same microsecond, and every stamp — including the increment
/// fallback — carries it, so cross-node collisions need a salt collision
/// too. Pre-salt stamps (plain micros) are ~1000× smaller, so all new
/// writes order after all old ones and `observe` folds them in as
/// before.
#[derive(Default)]
pub struct SeqClock {
    last: std::sync::atomic::AtomicI64,
    salt: i64,
}

impl SeqClock {
    /// A clock whose stamps carry a salt derived from `node_id` in their
    /// low bits. (Non-cryptographic hash: disambiguation, not security.)
    pub fn new(node_id: &str) -> Self {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        node_id.hash(&mut hasher);
        Self {
            last: std::sync::atomic::AtomicI64::new(0),
            salt: (hasher.finish() as i64) & SEQ_SALT_MASK,
        }
    }

    /// Fold a sequence seen elsewhere into the clock: later stamps exceed it.
    pub fn observe(&self, seen: i64) {
        self.last.fetch_max(seen, Ordering::AcqRel);
    }

    /// The lowest stamp carrying this clock's salt that is strictly
    /// greater than `last` (saturating at the top of the range).
    fn stamp_after(&self, last: i64) -> i64 {
        let slot = (last >> SEQ_SALT_BITS).saturating_add(1);
        if slot > (i64::MAX >> SEQ_SALT_BITS) {
            i64::MAX
        } else {
            (slot << SEQ_SALT_BITS) | self.salt
        }
    }

    /// Next sequence stamp.
    pub fn next(&self) -> i64 {
        let micros = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_micros() as i64)
            .unwrap_or(0);
        let now = (micros.clamp(0, i64::MAX >> SEQ_SALT_BITS) << SEQ_SALT_BITS) | self.salt;
        // try_update: `last = max(first salted stamp past last, now)`
        // atomically.
        self.last
            .try_update(Ordering::AcqRel, Ordering::Acquire, |last| {
                Some(now.max(self.stamp_after(last)))
            })
            .map(|prev| now.max(self.stamp_after(prev)))
            .unwrap_or(now)
    }
}

/// Tuning knobs for the ingest pipeline.
#[derive(Clone)]
pub struct PipelineConfig {
    /// Flush a batch into a split once it holds this many documents.
    pub max_batch_docs: usize,
    /// Flush a non-empty batch after this many seconds regardless of
    /// size (bounds time-to-searchable).
    pub max_batch_secs: u64,
    /// The same bound for document-mode streams.
    pub document_max_batch_secs: u64,
    /// Per-stream bounded queue depth in documents.
    pub queue_capacity: usize,
    /// How long [`IngestPipeline::enqueue`] waits for room in a full
    /// queue before failing with [`IngestError::Saturated`]. Zero rejects
    /// at once.
    pub queue_wait: Duration,
    /// Local scratch directory splits are built in before upload.
    pub work_dir: PathBuf,
    /// Indexer memory budget in bytes for each split build.
    pub memory_budget: usize,
    /// This node's id, recorded as each split's creator.
    pub node_id: String,
}

/// What a stream worker receives: documents to index, or a request to cut
/// the current batch now (`?refresh=wait_for`) and say when it's published.
enum WorkerMsg {
    Doc(WorkItem),
    Flush(tokio::sync::oneshot::Sender<()>),
    /// The stream was promoted to document mode: age the current batch
    /// (and later ones) by `document_max_batch_secs`.
    Promoted,
    /// The stream's settings changed on this node (`refresh_interval`):
    /// re-read them now rather than at the next flush.
    Rebind,
}

struct WorkItem {
    /// Original document bytes. The queue holds only these (not a parsed
    /// Value, which is several times larger in memory) — the indexer
    /// re-parses on the blocking thread. Keeps ingest RSS low, which is
    /// the whole point of the engine.
    source: Arc<str>,
    /// Document identity (`_id`, `_seq`).
    identity: DocIdentity,
    pos: WalPos,
    /// The stream row the write was accepted against. A worker that is
    /// rebound to a re-created stream (#71) drops items of the retired
    /// one instead of publishing them into the new index.
    stream_id: i64,
}

/// Ingest metrics counters (monotonic).
#[derive(Default)]
pub struct IngestMetrics {
    /// Documents accepted onto worker queues.
    pub docs_enqueued: AtomicU64,
    /// Source bytes accepted onto worker queues.
    pub bytes_enqueued: AtomicU64,
    /// Documents indexed into built splits.
    pub docs_indexed: AtomicU64,
    /// Splits published in the metastore.
    pub splits_published: AtomicU64,
    /// Failed split flushes (build/upload/publish errors).
    pub flush_failures: AtomicU64,
    /// Current documents queued across all streams (gauge).
    pub queue_depth: AtomicU64,
    /// Values dropped because a mapped field could not parse them
    /// (issue #86). Only log-mode indexes reach this: a document-mode
    /// write is refused before the WAL.
    pub malformed_dropped: AtomicU64,
}

struct PipelineInner {
    config: PipelineConfig,
    storage: Arc<dyn Storage>,
    metastore: Metastore,
    wal: Arc<Wal>,
    /// Stream → worker sender. Read-locked (sync, never across an await)
    /// on the per-document hot path; the write lock is only ever taken to
    /// insert a newly created worker.
    workers: std::sync::RwLock<HashMap<String, mpsc::Sender<WorkerMsg>>>,
    /// Single-flights first-time worker creation so the metastore resolve
    /// never runs under `workers` — enqueues to existing streams are not
    /// blocked while a new stream's row is being created.
    worker_create: tokio::sync::Mutex<()>,
    metrics: IngestMetrics,
    /// Routing rules, refreshed periodically from the metastore.
    rules: std::sync::RwLock<Arc<Vec<rsearch_metastore::RoutingRuleRecord>>>,
    /// Write-sequence source shared by every ingest entry point.
    seq: SeqClock,
    /// Stream name → (info, resolved at). Read-locked per request.
    stream_info: std::sync::RwLock<HashMap<String, (StreamInfo, std::time::Instant)>>,
    /// Stream name → (schema, resolved at): the mapping a document-mode
    /// write is validated against before the WAL (issue #86). Same TTL as
    /// `stream_info`; a mapping can only gain fields, so a stale entry
    /// validates nothing it should have rejected.
    stream_schema: std::sync::RwLock<HashMap<String, (Arc<MappedSchema>, std::time::Instant)>>,
}

/// Cloneable handle to the shared ingest pipeline: routes documents,
/// appends them to the WAL, and feeds per-stream indexer workers.
#[derive(Clone)]
pub struct IngestPipeline {
    inner: Arc<PipelineInner>,
}

fn now_datetime() -> rsearch_index::DateTime {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    rsearch_index::DateTime::from_timestamp_millis(millis)
}

impl IngestPipeline {
    /// Build the pipeline and spawn the periodic routing-rule refresh
    /// task. Workers are created lazily per stream on first enqueue.
    pub fn new(
        config: PipelineConfig,
        storage: Arc<dyn Storage>,
        metastore: Metastore,
        wal: Arc<Wal>,
    ) -> Self {
        let seq = SeqClock::new(&config.node_id);
        let pipeline = Self {
            inner: Arc::new(PipelineInner {
                config,
                storage,
                metastore,
                wal,
                workers: std::sync::RwLock::new(HashMap::new()),
                worker_create: tokio::sync::Mutex::new(()),
                metrics: IngestMetrics::default(),
                rules: std::sync::RwLock::new(Arc::new(Vec::new())),
                seq,
                stream_info: std::sync::RwLock::new(HashMap::new()),
                stream_schema: std::sync::RwLock::new(HashMap::new()),
            }),
        };
        // Keep the routing-rule cache warm.
        let inner = pipeline.inner.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(10));
            loop {
                interval.tick().await;
                match inner.metastore.list_routing_rules().await {
                    Ok(rules) => *inner.rules.write().unwrap() = Arc::new(rules),
                    Err(e) => warn!(error = %e, "routing rule refresh failed"),
                }
            }
        });
        pipeline
    }

    /// Load routing rules synchronously. Call before the ingest endpoints
    /// start serving so documents in the startup window are never routed
    /// with an empty rule set (M8).
    pub async fn warm_routing_rules(&self) -> IngestResult<()> {
        let rules = self.inner.metastore.list_routing_rules().await?;
        *self.inner.rules.write().unwrap() = Arc::new(rules);
        Ok(())
    }

    /// Resolve where a document should go: the default stream unless a
    /// `move` rule matches; `copy` rules add extra destinations.
    pub fn expand_routes(&self, default_stream: &str, doc: &Value) -> Vec<String> {
        let rules = self.inner.rules.read().unwrap().clone();
        let mut primary = default_stream.to_string();
        let mut extra: Vec<String> = Vec::new();
        for rule in rules.iter() {
            let matched = match (rule.op.as_str(), doc.get(&rule.field)) {
                (_, None) => false,
                ("exists", Some(_)) => true,
                ("eq", Some(v)) => {
                    v.as_str().map(|s| s == rule.value).unwrap_or_else(|| {
                        v.to_string() == rule.value
                    })
                }
                ("contains", Some(v)) => {
                    v.as_str().map(|s| s.contains(&rule.value)).unwrap_or(false)
                }
                _ => false,
            };
            if matched {
                if rule.copy {
                    extra.push(rule.target_stream.clone());
                } else {
                    primary = rule.target_stream.clone();
                }
            }
        }
        let mut routes = vec![primary];
        for stream in extra {
            if !routes.contains(&stream) {
                routes.push(stream);
            }
        }
        routes
    }

    /// Ingest documents from a non-HTTP input (syslog, GELF): apply
    /// routing, WAL-append the batch, enqueue. Saturated docs are dropped
    /// with a warning (datagram sources have no backpressure channel).
    /// Returns (accepted, dropped).
    pub async fn ingest_external(
        &self,
        default_stream: &str,
        docs: Vec<Value>,
    ) -> IngestResult<(usize, usize)> {
        // Programmatic inputs have no original line, so serialize once and
        // share the Arc across every route.
        let mut items: Vec<WalItem> = Vec::new();
        for doc in docs {
            let source: Arc<str> = Arc::from(doc.to_string());
            let id = uuid::Uuid::new_v4().simple().to_string();
            let seq = self.next_seq();
            for stream in self.expand_routes(default_stream, &doc) {
                // Resolved (creating the stream, as inputs always have)
                // before the append, so the record names the stream row
                // it belongs to (#102).
                let stream_id = Some(self.stream_info(&stream).await?.id);
                items.push(WalItem {
                    stream,
                    stream_id,
                    id: id.clone(),
                    seq,
                    tombstone: false,
                    doc: source.clone(),
                });
            }
        }
        if items.is_empty() {
            return Ok((0, 0));
        }
        // The items move into the blocking task and back so the WAL append
        // works on the existing strings — no per-document byte copies.
        let wal = self.inner.wal.clone();
        let (items, positions) = tokio::task::spawn_blocking(move || {
            let positions = wal.append_batch(&items);
            (items, positions)
        })
        .await
        .map_err(|e| IngestError::Wal(std::io::Error::other(e.to_string())))?;
        let positions = positions?;

        let mut accepted = 0;
        let mut dropped = 0;
        for (item, pos) in items.into_iter().zip(positions) {
            let identity = DocIdentity::new(item.id, item.seq);
            // No waiting: a datagram input has no way to slow its sender,
            // and a stalled receive loop only moves the drops to the kernel.
            match self
                .enqueue_within(&item.stream, item.doc, identity, pos, Duration::ZERO)
                .await
            {
                Ok(()) => accepted += 1,
                Err(_) => {
                    self.inner.wal.confirm(&[pos]);
                    dropped += 1;
                }
            }
        }
        if dropped > 0 {
            warn!(dropped, "input documents dropped (ingest saturated)");
        }
        Ok((accepted, dropped))
    }

    /// The pipeline's metrics counters.
    pub fn metrics(&self) -> &IngestMetrics {
        &self.inner.metrics
    }

    /// The shared WAL handle.
    pub fn wal(&self) -> &Arc<Wal> {
        &self.inner.wal
    }

    /// Resolve a stream's id and mode (creating the stream, log mode, if it
    /// does not exist — the same implicit creation `_bulk` has always
    /// done), through a short TTL cache.
    pub async fn stream_info(&self, name: &str) -> IngestResult<StreamInfo> {
        self.stream_info_creating(name, StreamMode::Log).await
    }

    /// Same, but a stream created here is created in `mode`. A write that
    /// carries an explicit `_id` asks for document semantics, so the index
    /// it implicitly creates is a document index rather than a log one it
    /// could never use (issue #87).
    pub async fn stream_info_creating(
        &self,
        name: &str,
        mode: StreamMode,
    ) -> IngestResult<StreamInfo> {
        if let Some((info, at)) = self.inner.stream_info.read().unwrap().get(name)
            && at.elapsed() < STREAM_INFO_TTL
        {
            return Ok(*info);
        }
        let record = match mode {
            StreamMode::Log => self.inner.metastore.ensure_stream(name).await?,
            mode => self.inner.metastore.ensure_stream_with_mode(name, mode).await?,
        };
        let info = StreamInfo {
            id: record.id,
            mode: record.mode(),
        };
        if info.mode == StreamMode::Document {
            // Order this node's next writes after everything already
            // published for the stream (cheap lower bound; the per-id
            // tombstone bounds the bulk handler observes are exact).
            if let Some(max) = self.inner.metastore.stream_max_seq(info.id).await? {
                self.inner.seq.observe(max);
            }
        }
        let mut cache = self.inner.stream_info.write().unwrap();
        // Bounded: stream names are client-controlled.
        if cache.len() > 10_000 {
            cache.clear();
        }
        cache.insert(name.to_string(), (info, std::time::Instant::now()));
        Ok(info)
    }

    /// Like [`IngestPipeline::stream_info`] but never creates the stream:
    /// `Ok(None)` when it does not exist.
    pub async fn stream_info_if_exists(&self, name: &str) -> IngestResult<Option<StreamInfo>> {
        if let Some((info, at)) = self.inner.stream_info.read().unwrap().get(name)
            && at.elapsed() < STREAM_INFO_TTL
        {
            return Ok(Some(*info));
        }
        match self.inner.metastore.get_stream(name).await {
            Ok(_) => self.stream_info(name).await.map(Some),
            Err(rsearch_metastore::MetastoreError::StreamNotFound(_)) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Promote a log-mode stream to document mode (the first `_id` write
    /// into it, Phase 16.0): one Raft command, then this node's cached
    /// info is dropped and its worker switches to the document batch
    /// age. Returns the stream's fresh info, whose read also pushes the
    /// sequence clock past the stream's published sequences. Peers pick
    /// the mode up within their stream-cache TTLs, and their workers at
    /// their next flush.
    pub async fn promote_stream(&self, name: &str) -> IngestResult<StreamInfo> {
        self.inner.metastore.promote_stream_to_document(name).await?;
        self.forget_stream(name);
        let tx = self.inner.workers.read().unwrap().get(name).cloned();
        if let Some(tx) = tx {
            // Best effort: a retired worker rebinds from the metastore.
            let _ = tx.send(WorkerMsg::Promoted).await;
        }
        // Read through the barrier: this node's replica may not have
        // applied the promotion yet, and caching the old mode would hide
        // it for a whole TTL.
        let record = self.inner.metastore.get_stream_fresh(name).await?;
        let info = StreamInfo {
            id: record.id,
            mode: record.mode(),
        };
        if let Some(max) = self.inner.metastore.stream_max_seq(info.id).await? {
            self.inner.seq.observe(max);
        }
        self.inner
            .stream_info
            .write()
            .unwrap()
            .insert(name.to_string(), (info, std::time::Instant::now()));
        Ok(info)
    }

    /// Tell this node's worker for `name` (if any) to re-read the
    /// stream's settings now (`PUT _settings` changed `refresh_interval`).
    pub fn rebind_stream(&self, name: &str) {
        let tx = self.inner.workers.read().unwrap().get(name).cloned();
        if let Some(tx) = tx {
            // Best effort: a full queue rebinds at the next flush anyway.
            let _ = tx.try_send(WorkerMsg::Rebind);
        }
    }

    /// Drop a cached [`StreamInfo`] (after this node changed the stream's
    /// mode) so the next write re-reads it.
    pub fn forget_stream(&self, name: &str) {
        self.inner.stream_info.write().unwrap().remove(name);
        self.inner.stream_schema.write().unwrap().remove(name);
    }

    /// The schema a stream's documents are indexed with, for the write
    /// path's mapping check (issue #86). A stream that does not exist has
    /// nothing declared, so every field is dynamic and nothing to check.
    pub async fn stream_schema(&self, stream: &str) -> IngestResult<Arc<MappedSchema>> {
        if let Some((schema, at)) = self.inner.stream_schema.read().unwrap().get(stream)
            && at.elapsed() < STREAM_INFO_TTL
        {
            return Ok(schema.clone());
        }
        let mapping = match self.inner.metastore.get_stream(stream).await {
            Ok(record) => IndexMapping::from_json(&record.mapping).unwrap_or_default(),
            Err(rsearch_metastore::MetastoreError::StreamNotFound(_)) => IndexMapping::default(),
            Err(e) => return Err(e.into()),
        };
        let schema = Arc::new(MappedSchema::build(mapping));
        self.inner
            .stream_schema
            .write()
            .unwrap()
            .insert(stream.to_string(), (schema.clone(), std::time::Instant::now()));
        Ok(schema)
    }

    /// Next write-sequence stamp (`_seq`) for a document accepted by this
    /// node. Take it before the WAL append so the stamp is what gets
    /// persisted and replayed.
    pub fn next_seq(&self) -> i64 {
        self.inner.seq.next()
    }

    /// Push the sequence clock past a sequence observed elsewhere (see
    /// [`SeqClock::observe`]).
    pub fn observe_seq(&self, seen: i64) {
        self.inner.seq.observe(seen);
    }

    /// Enqueue a WAL-durable document for indexing. `source` is the exact
    /// document bytes — stored as `_source` and re-parsed by the indexer.
    /// A full queue is waited on for up to the configured `queue_wait`;
    /// past that it fails with [`IngestError::Saturated`] — the caller
    /// reports a per-item 429 and confirms the WAL position.
    pub async fn enqueue(
        &self,
        stream: &str,
        source: Arc<str>,
        identity: DocIdentity,
        pos: WalPos,
    ) -> IngestResult<()> {
        let wait = self.inner.config.queue_wait;
        self.enqueue_within(stream, source, identity, pos, wait).await
    }

    async fn enqueue_within(
        &self,
        stream: &str,
        source: Arc<str>,
        identity: DocIdentity,
        pos: WalPos,
        wait: Duration,
    ) -> IngestResult<()> {
        let stream_id = self.stream_info(stream).await?.id;
        let size = source.len() as u64;
        let mut msg = WorkerMsg::Doc(WorkItem {
            source,
            identity,
            pos,
            stream_id,
        });
        // A closed queue means the worker idled out between the lookup and
        // the send; its map entry is already removed, so one retry
        // resolves a fresh worker.
        for _ in 0..2 {
            let tx = self.worker_for(stream).await?;
            msg = match tx.try_send(msg) {
                Ok(()) => {
                    self.note_enqueued(size);
                    return Ok(());
                }
                Err(mpsc::error::TrySendError::Full(msg)) => {
                    if wait.is_zero() {
                        return Err(IngestError::Saturated);
                    }
                    match tokio::time::timeout(wait, tx.send(msg)).await {
                        Ok(Ok(())) => {
                            self.note_enqueued(size);
                            return Ok(());
                        }
                        Ok(Err(mpsc::error::SendError(msg))) => msg,
                        Err(_) => return Err(IngestError::Saturated),
                    }
                }
                Err(mpsc::error::TrySendError::Closed(msg)) => msg,
            };
        }
        Err(IngestError::Saturated)
    }

    fn note_enqueued(&self, size: u64) {
        self.inner.metrics.docs_enqueued.fetch_add(1, Ordering::Relaxed);
        self.inner
            .metrics
            .bytes_enqueued
            .fetch_add(size, Ordering::Relaxed);
        self.inner.metrics.queue_depth.fetch_add(1, Ordering::Relaxed);
    }

    /// Feed WAL records recovered at startup back through the pipeline.
    /// Records are streamed from the segment files one at a time and the
    /// worker queues are bounded, so replaying a large backlog holds at
    /// most O(queue depth) in memory. Uses blocking sends — replay must
    /// not be dropped for backpressure.
    pub async fn replay(&self, records: WalReplay) -> IngestResult<usize> {
        let mut count = 0usize;
        // Records flagged as replacements re-issue their tombstone before
        // the document is re-indexed (upserts only raise, so doing it
        // twice is harmless; skipping it would resurrect the old version).
        let mut pending_tombstones: Vec<rsearch_metastore::NewTombstone> = Vec::new();
        // Records whose index is gone: deleted, or deleted and re-created
        // under the same name, since the write was accepted (#102). Replay
        // never creates an index — a deleted one takes its unpublished
        // writes with it, as a DELETE /{index} does on a live node.
        let mut dropped = 0usize;
        for record in records {
            let record = record.map_err(IngestError::Wal)?;
            count += 1;
            let info = match self.stream_info_if_exists(&record.stream).await? {
                Some(info) if record.stream_id.is_none_or(|id| id == info.id) => info,
                _ => {
                    self.inner.wal.confirm(&[record.pos]);
                    dropped += 1;
                    continue;
                }
            };
            if record.tombstone {
                pending_tombstones.push(rsearch_metastore::NewTombstone {
                    stream_id: info.id,
                    doc_id: record.id.clone(),
                    before_seq: record.seq,
                });
                self.inner.seq.observe(record.seq);
                if pending_tombstones.len() >= 1_000 {
                    self.inner
                        .metastore
                        .upsert_tombstones(&pending_tombstones)
                        .await?;
                    pending_tombstones.clear();
                }
            }
            // Validate the payload is parseable JSON; the WAL payload IS
            // the source bytes, so we don't keep the parsed value.
            if serde_json::from_slice::<serde::de::IgnoredAny>(&record.doc).is_err() {
                warn!(stream = %record.stream, "dropping corrupt WAL doc");
                self.inner.wal.confirm(&[record.pos]);
                continue;
            }
            // Valid JSON is valid UTF-8, so the common path builds the Arc
            // straight from the record bytes (one copy, no String detour).
            let source: Arc<str> = match std::str::from_utf8(&record.doc) {
                Ok(text) => Arc::from(text),
                Err(_) => Arc::from(String::from_utf8_lossy(&record.doc).into_owned()),
            };
            let stream_id = info.id;
            let tx = self.worker_for(&record.stream).await?;
            self.inner.metrics.queue_depth.fetch_add(1, Ordering::Relaxed);
            if tx
                .send(WorkerMsg::Doc(WorkItem {
                    source,
                    identity: DocIdentity::new(record.id, record.seq),
                    pos: record.pos,
                    stream_id,
                }))
                .await
                .is_err()
            {
                // The item was dropped, so undo the gauge and confirm the
                // position — otherwise the depth drifts and the segment
                // stays pinned forever.
                self.inner.metrics.queue_depth.fetch_sub(1, Ordering::Relaxed);
                self.inner.wal.confirm(&[record.pos]);
                warn!(stream = %record.stream, "worker gone during replay; record dropped");
            }
        }
        if !pending_tombstones.is_empty() {
            self.inner
                .metastore
                .upsert_tombstones(&pending_tombstones)
                .await?;
        }
        if dropped > 0 {
            warn!(dropped, "WAL records for deleted indices dropped during replay");
        }
        if count > 0 {
            info!(count, dropped, "replayed WAL records into pipeline");
        }
        Ok(count - dropped)
    }

    /// Graceful shutdown: cut and publish every stream's buffered batch on
    /// this node (bounded by `limit`), so a restart has nothing to replay.
    /// Writes accepted after this call starts are still WAL-durable and
    /// replay as usual.
    pub async fn shutdown(&self, limit: Duration) {
        let streams: Vec<String> = self.inner.workers.read().unwrap().keys().cloned().collect();
        let flush_all = async {
            for stream in &streams {
                if let Err(e) = self.flush_stream(stream).await {
                    warn!(stream, error = %e, "shutdown flush failed; its writes will replay");
                }
            }
        };
        match tokio::time::timeout(limit, flush_all).await {
            Ok(()) => info!(streams = streams.len(), outstanding = self.inner.wal.outstanding(), "ingest buffers flushed"),
            Err(_) => warn!(
                outstanding = self.inner.wal.outstanding(),
                "shutdown flush exceeded {}s; unflushed writes will replay",
                limit.as_secs()
            ),
        }
    }

    /// Cut the stream's current batch into a split now and resolve once it
    /// is published (or immediately when nothing is buffered on this
    /// node). Backs `?refresh=true|wait_for`. Only this node's buffer is
    /// flushed — with bulk handoff the flag travels to the node that
    /// indexed the batch, which is the one whose buffer matters.
    pub async fn flush_stream(&self, stream: &str) -> IngestResult<()> {
        let tx = match self.inner.workers.read().unwrap().get(stream) {
            Some(tx) => tx.clone(),
            // No worker: nothing buffered here.
            None => return Ok(()),
        };
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        if tx.send(WorkerMsg::Flush(done_tx)).await.is_err() {
            // Worker retired between the lookup and the send; its buffer
            // was flushed on the way out.
            return Ok(());
        }
        // A dropped sender means the worker exited after flushing.
        let _ = done_rx.await;
        Ok(())
    }

    async fn worker_for(&self, stream: &str) -> IngestResult<mpsc::Sender<WorkerMsg>> {
        if let Some(tx) = self.inner.workers.read().unwrap().get(stream) {
            return Ok(tx.clone());
        }
        // First document for this stream: resolve it in the metastore and
        // spin up its worker. Serialized behind `worker_create` (re-checking
        // after acquiring it) so concurrent first-docs create one worker.
        let _create = self.inner.worker_create.lock().await;
        if let Some(tx) = self.inner.workers.read().unwrap().get(stream) {
            return Ok(tx.clone());
        }
        let record = self.inner.metastore.ensure_stream(stream).await?;
        let mapping = IndexMapping::from_json(&record.mapping).unwrap_or_default();
        let schema = MappedSchema::build(mapping);
        let (tx, rx) = mpsc::channel(self.inner.config.queue_capacity);
        tokio::spawn(stream_worker(
            self.inner.clone(),
            stream.to_string(),
            record.id,
            record.is_document_mode(),
            Refresh::of(&record),
            schema,
            rx,
        ));
        self.inner
            .workers
            .write()
            .unwrap()
            .insert(stream.to_string(), tx.clone());
        Ok(tx)
    }
}

/// How long a stream worker sits idle (empty buffer, no incoming docs)
/// before retiring itself. Stream names are client-controlled (bulk
/// `_index` values), so without an exit path every name ever seen pins a
/// task + bounded queue + schema for the life of the process.
const WORKER_IDLE_EXIT_SECS: u64 = 600;

/// A stream's `index.refresh_interval`: how long a batch may wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Refresh {
    /// Unset: the node's `max_batch_secs` / `document_max_batch_secs`.
    Default,
    /// Cut every so often (never below one second: every cut is a split).
    Every(Duration),
    /// `-1`: no time-based cut; size and refresh requests still cut.
    Never,
}

/// The shortest batch age a `refresh_interval` gets.
const MIN_REFRESH: Duration = Duration::from_secs(1);

impl Refresh {
    fn of(record: &rsearch_metastore::StreamRecord) -> Self {
        match record
            .setting("index.refresh_interval")
            .and_then(rsearch_common::time_value::parse_time_value)
        {
            None => Refresh::Default,
            Some(None) => Refresh::Never,
            Some(Some(d)) => Refresh::Every(d.max(MIN_REFRESH)),
        }
    }
}

/// The stream a worker flushes into, re-resolved before every flush
/// attempt (see [`flush`]).
#[derive(Clone)]
struct WorkerStream {
    name: String,
    id: i64,
    document_mode: bool,
    refresh: Refresh,
    schema: MappedSchema,
    mapping_json: Value,
}

/// How far out a `refresh_interval: -1` batch's deadline sits; size and
/// refresh requests cut it long before.
const NEVER: Duration = Duration::from_secs(365 * 86_400);

/// A batch being built and published in the background while its worker
/// keeps receiving the next one.
struct InFlight {
    /// The flush task; hands back the stream binding as it last resolved.
    handle: tokio::task::JoinHandle<WorkerStream>,
    /// Refresh waiters answered once this batch is published.
    waiters: Vec<tokio::sync::oneshot::Sender<()>>,
}

/// What woke a stream worker.
enum Event {
    Msg(Option<WorkerMsg>),
    Deadline,
    Flushed(Result<WorkerStream, tokio::task::JoinError>),
}

#[allow(clippy::too_many_arguments)]
async fn stream_worker(
    inner: Arc<PipelineInner>,
    stream: String,
    stream_id: i64,
    document_mode: bool,
    refresh: Refresh,
    schema: MappedSchema,
    mut rx: mpsc::Receiver<WorkerMsg>,
) {
    let max_docs = inner.config.max_batch_docs.max(1);
    let idle_exit = Duration::from_secs(WORKER_IDLE_EXIT_SECS);
    let mut buffer: Vec<WorkItem> = Vec::new();
    // Refresh waiters for the buffered batch, answered once it is
    // published (which also covers any batch in flight before it).
    let mut waiters: Vec<tokio::sync::oneshot::Sender<()>> = Vec::new();
    // At most one batch builds in the background: the worker keeps
    // draining its queue meanwhile (a synchronous build left the queue
    // unread for seconds — bursts of 429s under OpenSearch Benchmark's
    // bulk load), and batches still publish in the order they were cut.
    let mut inflight: Option<InFlight> = None;
    // A Rebind arrived while a batch was in flight: its refresh setting
    // is newer than the binding the flush task will hand back.
    let mut rebound = false;
    let mut deadline = tokio::time::Instant::now() + idle_exit;
    let mapping_json = schema.mapping.to_json();
    let mut target = WorkerStream {
        name: stream.clone(),
        id: stream_id,
        document_mode,
        refresh,
        schema,
        mapping_json,
    };
    let batch_age = |target: &WorkerStream| match target.refresh {
        Refresh::Every(d) => d,
        Refresh::Never => NEVER,
        Refresh::Default => {
            let secs = if target.document_mode {
                inner.config.document_max_batch_secs
            } else {
                inner.config.max_batch_secs
            };
            Duration::from_secs(secs.max(1))
        }
    };
    // When the current batch's first document arrived.
    let mut batch_started = tokio::time::Instant::now();

    loop {
        let event = tokio::select! {
            msg = rx.recv() => Event::Msg(msg),
            _ = tokio::time::sleep_until(deadline) => Event::Deadline,
            done = async {
                match inflight.as_mut() {
                    Some(flight) => (&mut flight.handle).await,
                    None => std::future::pending().await,
                }
            } => Event::Flushed(done),
        };
        let flush_now = match event {
            Event::Flushed(done) => {
                let flight = inflight.take().expect("a flush completed, so one was in flight");
                adopt(&mut target, &mut rebound, done, flight.waiters);
                false
            }
            Event::Msg(Some(WorkerMsg::Doc(item))) => {
                if buffer.is_empty() {
                    batch_started = tokio::time::Instant::now();
                    deadline = batch_started + batch_age(&target);
                }
                buffer.push(item);
                buffer.len() >= max_docs
            }
            Event::Msg(Some(WorkerMsg::Promoted)) => {
                if !target.document_mode {
                    target.document_mode = true;
                    if !buffer.is_empty() {
                        deadline = batch_started + batch_age(&target);
                    }
                }
                false
            }
            Event::Msg(Some(WorkerMsg::Rebind)) => {
                // Through the read barrier: the change was just made
                // and this node's replica may not have applied it.
                if let Ok(record) = inner.metastore.get_stream_fresh(&target.name).await
                    && record.id == target.id
                {
                    target.refresh = Refresh::of(&record);
                    rebound = inflight.is_some();
                }
                if !buffer.is_empty() {
                    // May already be past: the batch is cut at once.
                    deadline = batch_started + batch_age(&target);
                }
                false
            }
            Event::Msg(Some(WorkerMsg::Flush(done))) => {
                if !buffer.is_empty() {
                    waiters.push(done);
                    true
                } else if let Some(flight) = inflight.as_mut() {
                    // Only the batch in flight is unpublished.
                    flight.waiters.push(done);
                    false
                } else {
                    // Nothing to cut: the waiter is satisfied now.
                    let _ = done.send(());
                    false
                }
            }
            Event::Msg(None) => {
                // Channel closed: final flush then exit.
                finish(&mut target, &mut rebound, &mut inflight).await;
                if !buffer.is_empty() {
                    start_flush(&inner, &mut target, &mut rebound, &mut buffer, &mut waiters, &mut inflight)
                        .await;
                    finish(&mut target, &mut rebound, &mut inflight).await;
                }
                return;
            }
            Event::Deadline => {
                if buffer.is_empty() {
                    // Idle: retire this worker so per-stream state doesn't
                    // accumulate forever for streams that stopped writing.
                    // Order matters — unpublish, close, drain — so no
                    // in-flight send can slip a doc into a dropped queue:
                    // after close() a racing try_send fails and the sender
                    // re-creates a fresh worker via worker_for.
                    inner.workers.write().unwrap().remove(&stream);
                    rx.close();
                    while let Ok(msg) = rx.try_recv() {
                        match msg {
                            WorkerMsg::Doc(item) => buffer.push(item),
                            WorkerMsg::Flush(done) => waiters.push(done),
                            WorkerMsg::Promoted | WorkerMsg::Rebind => {}
                        }
                    }
                    finish(&mut target, &mut rebound, &mut inflight).await;
                    if !buffer.is_empty() {
                        start_flush(&inner, &mut target, &mut rebound, &mut buffer, &mut waiters, &mut inflight)
                            .await;
                        finish(&mut target, &mut rebound, &mut inflight).await;
                    }
                    for done in waiters.drain(..) {
                        let _ = done.send(());
                    }
                    info!(stream, "idle stream worker retired");
                    return;
                }
                true
            }
        };
        if flush_now {
            start_flush(&inner, &mut target, &mut rebound, &mut buffer, &mut waiters, &mut inflight).await;
            deadline = tokio::time::Instant::now() + idle_exit;
        }
    }
}

/// Cut the buffered batch and build it in the background. Waits for the
/// batch already in flight first, so publish order is batch order; that
/// wait is where a worker that cannot keep up stops draining its queue.
async fn start_flush(
    inner: &Arc<PipelineInner>,
    target: &mut WorkerStream,
    rebound: &mut bool,
    buffer: &mut Vec<WorkItem>,
    waiters: &mut Vec<tokio::sync::oneshot::Sender<()>>,
    inflight: &mut Option<InFlight>,
) {
    finish(target, rebound, inflight).await;
    let batch = std::mem::take(buffer);
    let mut binding = target.clone();
    let task_inner = inner.clone();
    let handle = tokio::spawn(async move {
        flush(&task_inner, &mut binding, batch).await;
        binding
    });
    *inflight = Some(InFlight {
        handle,
        waiters: std::mem::take(waiters),
    });
}

/// Wait for the batch in flight, if any, and answer its waiters.
async fn finish(target: &mut WorkerStream, rebound: &mut bool, inflight: &mut Option<InFlight>) {
    if let Some(flight) = inflight.take() {
        let done = flight.handle.await;
        adopt(target, rebound, done, flight.waiters);
    }
}

/// Take over the binding a finished flush resolved (it re-reads the
/// stream before every attempt), keeping what the worker learned while
/// the flush ran, then answer the batch's waiters.
fn adopt(
    target: &mut WorkerStream,
    rebound: &mut bool,
    done: Result<WorkerStream, tokio::task::JoinError>,
    waiters: Vec<tokio::sync::oneshot::Sender<()>>,
) {
    match done {
        Ok(resolved) => {
            let refresh = target.refresh;
            let promoted = target.document_mode && resolved.id == target.id;
            *target = WorkerStream {
                document_mode: resolved.document_mode || promoted,
                ..resolved
            };
            if *rebound {
                target.refresh = refresh;
            }
        }
        // flush() catches build panics itself; anything else leaves the
        // batch unconfirmed in the WAL for replay. Keep the old binding.
        Err(e) => error!(stream = %target.name, error = %e, "split flush task failed; its docs replay from the WAL"),
    }
    *rebound = false;
    for done in waiters {
        let _ = done.send(());
    }
}

/// What re-resolving the worker's stream found.
enum Resolved {
    /// The stream exists (possibly re-created or re-mapped since).
    Live,
    /// No stream by that name: it was deleted.
    Deleted,
    /// The metastore could not be asked; keep the current binding.
    Unknown,
}

/// Re-resolve the stream by name before a flush attempt. Picks up
/// mapping changes (PUT /{index}, PUT /{index}/_mapping); a stream
/// deleted and re-created under the same name (#71) rebinds the worker
/// to the new row — its id, mode and mapping — so the split is never
/// published under the retired id, where the purge would sweep it away.
async fn resolve_target(inner: &Arc<PipelineInner>, target: &mut WorkerStream) -> Resolved {
    match inner.metastore.get_stream(&target.name).await {
        Ok(record) => {
            if record.id != target.id {
                info!(
                    stream = %target.name,
                    old_id = target.id,
                    new_id = record.id,
                    "stream re-created; worker rebound"
                );
                target.id = record.id;
                target.document_mode = record.is_document_mode();
                inner.stream_info.write().unwrap().remove(&target.name);
            } else if record.is_document_mode() != target.document_mode {
                // Promoted (first `_id` write) on another node.
                target.document_mode = record.is_document_mode();
                inner.stream_info.write().unwrap().remove(&target.name);
            }
            target.refresh = Refresh::of(&record);
            if record.mapping != target.mapping_json {
                let mapping = IndexMapping::from_json(&record.mapping).unwrap_or_default();
                target.schema = MappedSchema::build(mapping);
                target.mapping_json = record.mapping;
            }
            Resolved::Live
        }
        Err(rsearch_metastore::MetastoreError::StreamNotFound(_)) => Resolved::Deleted,
        Err(e) => {
            warn!(stream = %target.name, error = %e, "stream lookup failed before flush; keeping current binding");
            Resolved::Unknown
        }
    }
}

async fn flush(inner: &Arc<PipelineInner>, target: &mut WorkerStream, mut batch: Vec<WorkItem>) {
    let count = batch.len() as u64;
    inner.metrics.queue_depth.fetch_sub(count, Ordering::Relaxed);
    let positions: Vec<WalPos> = batch.iter().map(|item| item.pos).collect();
    let stream = target.name.clone();

    // Retry the flush with capped backoff on transient errors (S3/DB
    // blips). Data is already WAL-durable, so an in-process retry recovers
    // without a restart; the WAL still backstops a hard crash. Retries
    // never give up: abandoning the batch would strand its docs (invisible
    // to search) and pin its WAL segments until an operator restarts the
    // process. Backpressure is the bounded queue behind this worker.
    let mut backoff = Duration::from_millis(200);
    let mut attempt = 0u64;
    loop {
        attempt += 1;
        // Every attempt re-resolves the stream: a DELETE /{index} that
        // lands between stage and publish fails the publish (the staged
        // row was marked for delete) and must not be retried under the
        // retired id. A deleted index takes its buffered documents with
        // it, as in OpenSearch; their WAL entries are confirmed so replay
        // does not resurrect them.
        if let Resolved::Deleted = resolve_target(inner, target).await {
            inner.wal.confirm(&positions);
            inner.stream_info.write().unwrap().remove(&stream);
            warn!(stream, docs = count, "index deleted; buffered documents dropped");
            return;
        }
        // Items accepted against a since-retired row (the index was
        // deleted and re-created while they were buffered) die with it;
        // only writes accepted against the new row are published.
        let stale: Vec<WalPos> = batch
            .iter()
            .filter(|item| item.stream_id != target.id)
            .map(|item| item.pos)
            .collect();
        if !stale.is_empty() {
            batch.retain(|item| item.stream_id == target.id);
            inner.wal.confirm(&stale);
            warn!(
                stream,
                docs = stale.len(),
                "index re-created; documents buffered for the deleted one dropped"
            );
            if batch.is_empty() {
                return;
            }
        }
        let live: Vec<WalPos> = batch.iter().map(|item| item.pos).collect();
        match flush_inner(inner, &stream, target.id, &target.schema, batch).await {
            Ok(Some((split_id, indexed))) => {
                inner.wal.confirm(&live);
                inner.metrics.docs_indexed.fetch_add(indexed, Ordering::Relaxed);
                inner.metrics.splits_published.fetch_add(1, Ordering::Relaxed);
                let count = live.len() as u64;
                if indexed < count {
                    warn!(
                        stream,
                        skipped = count - indexed,
                        "batch published without its invalid docs"
                    );
                }
                info!(stream, split_id = %split_id, docs = indexed, "split published");
                return;
            }
            Ok(None) => {
                // Nothing in the batch was indexable. The docs are still
                // processed: confirm their WAL entries so replay doesn't
                // resurrect (and re-skip) them forever.
                inner.wal.confirm(&live);
                warn!(stream, docs = live.len(), "batch contained no indexable docs; dropped");
                return;
            }
            Err((e, returned)) => {
                batch = returned;
                inner.metrics.flush_failures.fetch_add(1, Ordering::Relaxed);
                // Escalate periodically so a long outage is loud without
                // logging every attempt at error level.
                if attempt % 8 == 0 {
                    error!(
                        stream, docs = count, attempt, error = %e,
                        "flush still failing; docs held in WAL and retried until the backend recovers"
                    );
                } else {
                    warn!(stream, attempt, error = %e, "flush failed; retrying");
                }
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(30));
            }
        }
    }
}

/// Render a caught panic payload as a log-friendly message.
fn panic_message(payload: &(dyn std::any::Any + Send)) -> &str {
    payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("non-string panic payload")
}

/// Build → upload → stage → publish a batch. On error, returns the batch
/// back alongside the error so the caller can retry (the split-building
/// step is deterministic, so re-running it is safe). `Ok(None)` means the
/// whole batch was skipped as invalid — nothing to publish, but the docs
/// are processed and their WAL positions may confirm.
async fn flush_inner(
    inner: &Arc<PipelineInner>,
    stream: &str,
    stream_id: i64,
    schema: &MappedSchema,
    batch: Vec<WorkItem>,
) -> Result<Option<(String, u64)>, (IngestError, Vec<WorkItem>)> {
    let schema = schema.clone();
    let stream_name = stream.to_string();
    let work_dir = inner.config.work_dir.clone();
    let budget = inner.config.memory_budget;

    // The blocking task always hands the batch back so a failed flush can
    // be retried without having lost the documents — including when the
    // build panics (#23: the old JoinError path returned an empty batch,
    // so the retry loop spun on "refusing to build an empty split"
    // forever while the docs sat unconfirmed in the WAL).
    let (result, batch) = tokio::task::spawn_blocking(move || {
        let build = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut builder = SplitBuilder::new(stream_name, schema, &work_dir, budget)?;
            let fallback = now_datetime();
            for item in &batch {
                // Parse the source here, on the indexer thread — the queue
                // only ever held the raw bytes.
                let doc = match serde_json::from_str::<Value>(&item.source) {
                    Ok(doc) => doc,
                    Err(e) => {
                        // Enqueued docs were validated, so this is unexpected;
                        // skip the bad doc rather than fail the whole batch.
                        tracing::warn!(error = %e, "skipping unparseable buffered doc");
                        continue;
                    }
                };
                // A poison doc must cost itself, not its stream (#23):
                // doc-shaped failures — invalid-document errors and
                // conversion panics — skip the doc; backend errors still
                // fail the batch for retry. AssertUnwindSafe: on the
                // batch-failure paths the builder is discarded and every
                // retry starts from a fresh one, so a builder corrupted
                // by an unwound panic can at worst fail this attempt.
                let added = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    builder.add_document(doc, Some(&item.source), &item.identity, fallback)
                }));
                match added {
                    Ok(Ok(())) => {}
                    Ok(Err(rsearch_index::IndexError::InvalidDocument(reason))) => {
                        tracing::warn!(reason, "skipping invalid buffered doc");
                    }
                    Ok(Err(e)) => return Err(e),
                    Err(panic) => {
                        tracing::warn!(
                            panic = panic_message(panic.as_ref()),
                            "skipping doc that panicked the indexer"
                        );
                    }
                }
            }
            if builder.doc_count() == 0 {
                // Every doc was skipped: nothing to publish, but the batch
                // is done — it must not retry (finish() on an empty
                // builder is an error) and its WAL entries must confirm.
                return Ok(None);
            }
            let indexed = builder.doc_count();
            // A mapped field that could not parse its value drops that
            // value (issue #86). Document-mode writes are refused before
            // the WAL, so anything counted here came in through a
            // log-mode index, where dropping is the documented behaviour
            // — but it is never silent again.
            let malformed = builder.malformed_dropped();
            if malformed > 0 {
                tracing::warn!(
                    values = malformed,
                    "dropped values a mapped field could not parse; \
                     map the field with ignore_malformed or fix the source"
                );
            }
            builder.finish().map(|packaged| Some((packaged, indexed, malformed)))
        }));
        let result = match build {
            Ok(result) => result,
            Err(panic) => Err(rsearch_index::IndexError::InvalidDocument(format!(
                "indexing task panicked: {}",
                panic_message(panic.as_ref())
            ))),
        };
        (result, batch)
    })
    .await
    .map_err(|e| {
        (
            IngestError::Index(rsearch_index::IndexError::InvalidDocument(format!(
                "indexing task aborted: {e}"
            ))),
            Vec::new(),
        )
    })?;

    let (packaged, indexed, malformed) = match result {
        Ok(Some((packaged, indexed, malformed))) => (packaged, indexed, malformed),
        Ok(None) => return Ok(None),
        Err(e) => return Err((IngestError::Index(e), batch)),
    };

    if malformed > 0 {
        inner.metrics.malformed_dropped.fetch_add(malformed, Ordering::Relaxed);
    }

    let key = format!("streams/{stream}/{}.split", packaged.meta.split_id);
    if let Err(e) = inner.storage.put_file(&key, &packaged.file_path).await {
        return Err((IngestError::Storage(e), batch));
    }
    // One replicated command registers the split and makes it searchable
    // (the object is already durable in storage).
    if let Err(e) = inner
        .metastore
        .stage_and_publish_split(&rsearch_metastore::NewSplit {
            split_id: &packaged.meta.split_id,
            stream_id,
            storage_key: &key,
            doc_count: packaged.meta.doc_count as i64,
            size_bytes: packaged.size_bytes as i64,
            time_start_millis: packaged.meta.time_start_millis,
            time_end_millis: packaged.meta.time_end_millis,
            footer_len: packaged.footer_len as i64,
            created_by: Some(&inner.config.node_id),
            seq_min: packaged.meta.seq_min,
            seq_max: packaged.meta.seq_max,
            tombstone_seq_applied: 0,
            schema_version: packaged.meta.schema_version as i32,
            dynamic_fields: packaged
                .meta
                .dynamic_fields
                .as_ref()
                .map(|f| serde_json::to_value(f).unwrap_or(serde_json::Value::Null)),
        })
        .await
    {
        return Err((IngestError::Metastore(e), batch));
    }
    Ok(Some((packaged.meta.split_id, indexed)))
}

#[cfg(test)]
mod tests {
    use super::SeqClock;

    #[test]
    fn seq_clock_is_monotonic_and_observes() {
        let clock = SeqClock::default();
        let a = clock.next();
        let b = clock.next();
        assert!(b > a);
        // Observing a sequence from the future (a peer whose clock is
        // ahead) pushes the next stamp past it.
        let far = a + 10_000_000_000;
        clock.observe(far);
        assert!(clock.next() > far);
        // Observing the past changes nothing.
        let c = clock.next();
        clock.observe(a);
        assert!(clock.next() > c);
    }

    /// Two nodes minting stamps at the same wall-clock instant must never
    /// collide: `search_after` cursors rely on `(timestamp, _seq)` being
    /// unique cluster-wide, and each node's salt rides in the low bits of
    /// every stamp — including increment-fallback stamps minted while a
    /// clock is pushed ahead of wall time by an observation.
    #[test]
    fn seq_clock_salts_keep_nodes_distinct() {
        let a = SeqClock::new("node-a");
        let b = SeqClock::new("node-b");
        let salt = |s: i64| s & super::SEQ_SALT_MASK;
        let first_a = a.next();
        let first_b = b.next();
        assert_ne!(salt(first_a), salt(first_b), "test node ids must hash apart");
        // Drive both clocks into the increment fallback from the same
        // observed stamp (a peer far in the future) — the classic
        // collision path for an unsalted hybrid clock.
        let far = first_a.max(first_b) + (10_000_000_000 << super::SEQ_SALT_BITS);
        a.observe(far);
        b.observe(far);
        let mut seen = std::collections::HashSet::new();
        let mut last_a = 0;
        let mut last_b = 0;
        for _ in 0..1000 {
            let sa = a.next();
            let sb = b.next();
            assert!(sa > last_a && sb > last_b, "stamps must stay monotonic");
            (last_a, last_b) = (sa, sb);
            assert_eq!(salt(sa), salt(first_a));
            assert_eq!(salt(sb), salt(first_b));
            assert!(seen.insert(sa) && seen.insert(sb), "cross-node stamp collision");
        }
    }
}
