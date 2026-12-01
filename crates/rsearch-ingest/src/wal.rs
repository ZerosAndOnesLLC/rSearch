//! Append-before-ack write-ahead log. Documents are fsynced to a local
//! segment file before the bulk request is acknowledged; segments are
//! deleted once every document they contain has been published in a split.
//!
//! Record layout: [len: u32 LE][crc32(payload): u32 LE][payload]
//! where payload (v2/v3) =
//!   [0x8000 | stream_len: u16 LE][stream][flags | id_len: u16 LE][id][seq: i64 LE]
//!   [stream_id: i64 LE, v3 only][doc JSON bytes]
//! `flags` are the top bits of the id length field: bit 15 is set when the
//! write must be accompanied by a tombstone hiding older versions of `id`
//! (document-mode replace) — replay re-issues it so a crash between the
//! WAL append and the tombstone write can't leave the old version
//! visible; bit 14 marks a v3 record carrying the id of the stream row the
//! write was accepted against, so replay drops records whose index was
//! deleted (or deleted and re-created) since (#102).
//! Legacy (v1) payloads — written before documents carried an identity —
//! are [stream_len: u16 LE][stream][doc JSON bytes] with the high bit of
//! `stream_len` clear; they replay with a generated id at sequence 0.
//!
//! Confirmations are durable too (#102): each record has an ordinal within
//! its segment, and confirming a record appends that ordinal to the
//! segment's `.ack` file (fsynced). Replay skips acked records, a segment
//! whose records are all acked is deleted, and the current segment is
//! sealed as soon as everything in it is confirmed — so a restart, clean
//! or not, re-indexes only what was never published.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use tracing::warn;

/// Position of a record: its segment and its ordinal within it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalPos {
    /// Sequence number of the segment file holding the record.
    pub segment: u64,
    /// The record's ordinal within the segment (what the `.ack` file
    /// stores once it is published).
    pub index: u32,
}

/// One record to append: a document plus its identity, bound for a stream.
#[derive(Debug, Clone)]
pub struct WalItem {
    /// Target stream.
    pub stream: String,
    /// Id of the stream row the write was accepted against, when known.
    /// Replay drops the record if the stream no longer has that id.
    pub stream_id: Option<i64>,
    /// Document id (`_id`).
    pub id: String,
    /// Write sequence stamp (`_seq`).
    pub seq: i64,
    /// The write replaces older versions of `id` (document-mode stream):
    /// a tombstone `before_seq = seq` accompanies it, and replay re-issues
    /// that tombstone.
    pub tombstone: bool,
    /// Raw document JSON (the client's original line).
    pub doc: std::sync::Arc<str>,
}

/// A replayed record.
#[derive(Debug, Clone)]
pub struct WalRecord {
    /// Target stream the document was accepted for.
    pub stream: String,
    /// Id of the stream row it was accepted against; None for records
    /// written before v3.
    pub stream_id: Option<i64>,
    /// Document id; a fresh UUID for legacy records that carried none.
    pub id: String,
    /// Write sequence stamp; 0 for legacy records.
    pub seq: i64,
    /// Whether a tombstone `before_seq = seq` must accompany the document.
    pub tombstone: bool,
    /// Raw document JSON bytes as originally appended.
    pub doc: Vec<u8>,
    /// Position to confirm once the document is published.
    pub pos: WalPos,
}

/// High bit of the `stream_len` field marks a v2+ payload (with identity).
const V2_FLAG: u16 = 0x8000;
/// High bit of the `id_len` field: the write carries a tombstone.
const TOMBSTONE_FLAG: u16 = 0x8000;
/// Bit 14 of the `id_len` field: a v3 record with a stream id.
const STREAM_ID_FLAG: u16 = 0x4000;
/// Longest document id a record can hold (the flags take the top bits).
const MAX_ID_LEN: usize = STREAM_ID_FLAG as usize - 1;

struct SegmentState {
    outstanding: u64,
    sealed: bool,
    /// Ordinal the next record appended to this segment gets.
    next_index: u32,
}

struct WalInner {
    current_seq: u64,
    current_len: u64,
    writer: BufWriter<std::fs::File>,
    segments: BTreeMap<u64, SegmentState>,
    /// Total records write(2)-flushed to the OS (not yet fsynced).
    written: u64,
}

/// Thread-safe WAL. Appends are called from blocking contexts (they do
/// file I/O); confirms append to a segment's `.ack` file and fsync it.
pub struct Wal {
    dir: PathBuf,
    max_segment_bytes: u64,
    inner: Mutex<WalInner>,
    /// Records durably fsynced. Group commit: whoever holds `sync_gate`
    /// runs one fsync that makes every write flushed before it durable, so
    /// concurrent appends don't each pay an independent fsync.
    synced: std::sync::atomic::AtomicU64,
    sync_gate: Mutex<()>,
    /// Open `.ack` files by segment. Held while an ack is written and
    /// fsynced, so concurrent confirms never interleave a file.
    acks: Mutex<HashMap<u64, std::fs::File>>,
}

fn segment_path(dir: &Path, seq: u64) -> PathBuf {
    dir.join(format!("wal-{seq:016}.log"))
}

fn ack_path(dir: &Path, seq: u64) -> PathBuf {
    dir.join(format!("wal-{seq:016}.ack"))
}

/// The ordinals a segment's `.ack` file lists. A torn tail (a partial
/// entry from a crash mid-write) is ignored: that record replays, which
/// is the safe side.
fn read_acks(dir: &Path, seq: u64) -> std::io::Result<HashSet<u32>> {
    match std::fs::read(ack_path(dir, seq)) {
        Ok(bytes) => Ok(bytes.as_chunks::<4>().0.iter().map(|c| u32::from_le_bytes(*c)).collect()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(HashSet::new()),
        Err(e) => Err(e),
    }
}

impl Wal {
    /// Open the WAL. Returns the WAL and a lazy [`WalReplay`] iterator over
    /// the outstanding records (unpublished documents from before a
    /// restart). Records are streamed from disk one at a time so replaying
    /// a large backlog never materializes it in memory — the caller's
    /// bounded queues provide end-to-end backpressure. Records a `.ack`
    /// file marks as published are skipped, and segments with nothing
    /// left to replay are deleted here.
    pub fn open(dir: impl Into<PathBuf>, max_segment_bytes: u64) -> std::io::Result<(Self, WalReplay)> {
        let dir = dir.into();
        std::fs::create_dir_all(&dir)?;

        let mut seqs: Vec<u64> = Vec::new();
        let mut ack_only: Vec<u64> = Vec::new();
        for entry in std::fs::read_dir(&dir)? {
            let name = entry?.file_name().to_string_lossy().to_string();
            if let Some(num) = name
                .strip_prefix("wal-")
                .and_then(|s| s.strip_suffix(".log"))
                && let Ok(seq) = num.parse::<u64>()
            {
                seqs.push(seq);
            } else if let Some(num) = name
                .strip_prefix("wal-")
                .and_then(|s| s.strip_suffix(".ack"))
                && let Ok(seq) = num.parse::<u64>()
            {
                ack_only.push(seq);
            }
        }
        seqs.sort_unstable();
        // An ack file whose segment is gone (crash between the two
        // unlinks) is stale.
        for seq in ack_only {
            if seqs.binary_search(&seq).is_err() {
                let _ = std::fs::remove_file(ack_path(&dir, seq));
            }
        }

        // Streaming counting pass: validates each sealed segment and sets
        // its outstanding count without keeping any records. The replay
        // iterator re-reads with the same cursor logic, so the records it
        // yields always balance the counts recorded here.
        let mut segments = BTreeMap::new();
        let mut replay_segments = Vec::new();
        for &seq in &seqs {
            let path = segment_path(&dir, seq);
            let acked = read_acks(&dir, seq)?;
            let mut cursor = SegmentCursor::open(&path, seq)?;
            let mut count = 0u64;
            while cursor.advance() {
                if !acked.contains(&cursor.index()) {
                    count += 1;
                }
            }
            if count == 0 {
                // Everything in it was published: nothing to replay.
                let _ = std::fs::remove_file(&path);
                let _ = std::fs::remove_file(ack_path(&dir, seq));
                continue;
            }
            segments.insert(
                seq,
                SegmentState {
                    outstanding: count,
                    sealed: true,
                    next_index: cursor.next_index,
                },
            );
            replay_segments.push((seq, path, acked));
        }
        let replay = WalReplay {
            segments: replay_segments.into_iter(),
            current: None,
        };

        // New writes go to a fresh segment after the highest existing one.
        let current_seq = seqs.last().map(|s| s + 1).unwrap_or(0);
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(segment_path(&dir, current_seq))?;
        segments.insert(
            current_seq,
            SegmentState {
                outstanding: 0,
                sealed: false,
                next_index: 0,
            },
        );

        Ok((
            Self {
                dir,
                max_segment_bytes,
                inner: Mutex::new(WalInner {
                    current_seq,
                    current_len: 0,
                    writer: BufWriter::new(file),
                    segments,
                    written: 0,
                }),
                synced: std::sync::atomic::AtomicU64::new(0),
                sync_gate: Mutex::new(()),
                acks: Mutex::new(HashMap::new()),
            },
            replay,
        ))
    }

    /// Append a batch of records durably. Returns the position of each
    /// record. Blocking — call via spawn_blocking.
    ///
    /// Two phases: records are written and OS-flushed under the writer lock
    /// (records serialized directly, CRC streamed — no per-record temp
    /// buffer), then the fsync runs under a separate gate so concurrent
    /// appends coalesce into one fsync (group commit) instead of each
    /// paying its own.
    pub fn append_batch(&self, items: &[WalItem]) -> std::io::Result<Vec<WalPos>> {
        use std::sync::atomic::Ordering;
        let mut positions = Vec::with_capacity(items.len());
        // Segments sealed by rotation during this batch are fsynced below,
        // outside the writer lock; fully-confirmed segments GC found are
        // unlinked outside it too — neither disk op stalls other appenders.
        let mut sealed: Vec<std::fs::File> = Vec::new();
        let mut victims: Vec<u64> = Vec::new();
        let (fd, my_gen) = {
            let mut inner = self.inner.lock().unwrap();
            for item in items {
                let doc = item.doc.as_bytes();
                if inner.current_len >= self.max_segment_bytes {
                    let (old_file, mut gc) = self.rotate(&mut inner)?;
                    sealed.push(old_file);
                    victims.append(&mut gc);
                }
                let stream_bytes = item.stream.as_bytes();
                let id_bytes = item.id.as_bytes();
                if stream_bytes.len() >= V2_FLAG as usize || id_bytes.len() > MAX_ID_LEN {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "stream name or document id too long for the WAL",
                    ));
                }
                let stream_id = item.stream_id.map(i64::to_le_bytes);
                let payload_len = 2
                    + stream_bytes.len()
                    + 2
                    + id_bytes.len()
                    + 8
                    + stream_id.map_or(0, |b| b.len())
                    + doc.len();
                let len_field = stream_bytes.len() as u16 | V2_FLAG;
                let id_len_field = id_bytes.len() as u16
                    | if item.tombstone { TOMBSTONE_FLAG } else { 0 }
                    | if stream_id.is_some() { STREAM_ID_FLAG } else { 0 };
                let seq_bytes = item.seq.to_le_bytes();
                // Stream the CRC over the payload slices; write them
                // directly to the buffered writer (no intermediate Vec).
                let mut hasher = crc32fast::Hasher::new();
                hasher.update(&len_field.to_le_bytes());
                hasher.update(stream_bytes);
                hasher.update(&id_len_field.to_le_bytes());
                hasher.update(id_bytes);
                hasher.update(&seq_bytes);
                if let Some(b) = &stream_id {
                    hasher.update(b);
                }
                hasher.update(doc);
                let crc = hasher.finalize();
                inner.writer.write_all(&(payload_len as u32).to_le_bytes())?;
                inner.writer.write_all(&crc.to_le_bytes())?;
                inner.writer.write_all(&len_field.to_le_bytes())?;
                inner.writer.write_all(stream_bytes)?;
                inner.writer.write_all(&id_len_field.to_le_bytes())?;
                inner.writer.write_all(id_bytes)?;
                inner.writer.write_all(&seq_bytes)?;
                if let Some(b) = &stream_id {
                    inner.writer.write_all(b)?;
                }
                inner.writer.write_all(doc)?;
                inner.current_len += 8 + payload_len as u64;
                let seq = inner.current_seq;
                let index = match inner.segments.get_mut(&seq) {
                    Some(state) => {
                        state.outstanding += 1;
                        let index = state.next_index;
                        state.next_index += 1;
                        index
                    }
                    // Invariant breach (current segment always tracked):
                    // fail the append instead of panicking the request.
                    None => {
                        return Err(std::io::Error::other(
                            "WAL invariant violated: current segment untracked",
                        ));
                    }
                };
                positions.push(WalPos { segment: seq, index });
            }
            // Push buffered bytes to the OS, then clone the fd so the fsync
            // can run outside this lock. `written` is bumped only after the
            // flush, so any observer of a given gen knows it was flushed.
            inner.writer.flush()?;
            let fd = inner.writer.get_ref().try_clone()?;
            inner.written += items.len() as u64;
            (fd, inner.written)
        };

        // Rotated-out segments may hold records from this batch, so they
        // must be durable before the positions are acked. The group-commit
        // fsync below only covers the current segment's fd.
        for old in &sealed {
            old.sync_data()?;
        }
        self.remove_segments(&victims);

        // Group commit: if someone already fsynced past our records, skip;
        // otherwise fsync once (covers everyone flushed so far).
        if self.synced.load(Ordering::Acquire) < my_gen {
            let _gate = self.sync_gate.lock().unwrap();
            if self.synced.load(Ordering::Acquire) < my_gen {
                // Snapshot the flushed high-water mark before the fsync so
                // we can advance `synced` to cover all coalesced writers.
                let covered = self.inner.lock().unwrap().written;
                fd.sync_data()?;
                self.synced.fetch_max(covered, Ordering::AcqRel);
            }
        }
        Ok(positions)
    }

    /// Seal the current segment and open a fresh one. Returns the sealed
    /// file — the caller fsyncs it outside the writer lock — plus any
    /// fully-confirmed segments for the caller to remove, also outside.
    fn rotate(&self, inner: &mut WalInner) -> std::io::Result<(std::fs::File, Vec<u64>)> {
        inner.writer.flush()?;
        let old_seq = inner.current_seq;
        if let Some(state) = inner.segments.get_mut(&old_seq) {
            state.sealed = true;
        }
        let new_seq = old_seq + 1;
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(segment_path(&self.dir, new_seq))?;
        let old = std::mem::replace(&mut inner.writer, BufWriter::new(file));
        let old_file = old
            .into_inner()
            .map_err(|e| std::io::Error::other(e.to_string()))?;
        inner.current_seq = new_seq;
        inner.current_len = 0;
        inner.segments.insert(
            new_seq,
            SegmentState {
                outstanding: 0,
                sealed: false,
                next_index: 0,
            },
        );
        // The old segment may already be fully confirmed.
        let victims = Self::collect_confirmed(inner);
        Ok((old_file, victims))
    }

    /// Confirm records as durably published. Their ordinals are appended
    /// to their segments' `.ack` files and fsynced first, so a restart
    /// never replays them; then exhausted segments are deleted, and the
    /// current segment is sealed (and deleted) once nothing in it is
    /// outstanding. A failed ack write is logged: those records would
    /// replay after a restart (duplicates), never be lost.
    pub fn confirm(&self, positions: &[WalPos]) {
        if positions.is_empty() {
            return;
        }
        let mut by_segment: BTreeMap<u64, Vec<u8>> = BTreeMap::new();
        for pos in positions {
            by_segment
                .entry(pos.segment)
                .or_default()
                .extend_from_slice(&pos.index.to_le_bytes());
        }
        {
            let mut acks = self.acks.lock().unwrap();
            for (seq, bytes) in &by_segment {
                let result = (|| -> std::io::Result<()> {
                    let file = match acks.entry(*seq) {
                        std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                        std::collections::hash_map::Entry::Vacant(e) => e.insert(
                            std::fs::OpenOptions::new()
                                .create(true)
                                .append(true)
                                .open(ack_path(&self.dir, *seq))?,
                        ),
                    };
                    file.write_all(bytes)?;
                    file.sync_data()
                })();
                if let Err(e) = result {
                    warn!(segment = seq, error = %e, "WAL ack write failed; these records may replay after a restart");
                }
            }
        }
        let victims = {
            let mut inner = self.inner.lock().unwrap();
            for pos in positions {
                if let Some(state) = inner.segments.get_mut(&pos.segment) {
                    state.outstanding = state.outstanding.saturating_sub(1);
                }
            }
            let mut victims = Self::collect_confirmed(&mut inner);
            // Seal an idle current segment so its file goes now instead of
            // sitting (and replaying) until it fills up.
            let current = inner.current_seq;
            if inner.current_len > 0
                && inner.segments.get(&current).is_some_and(|s| s.outstanding == 0)
            {
                match self.rotate(&mut inner) {
                    // Every record in it was fsynced before it could be
                    // confirmed, so the sealed file needs no sync.
                    Ok((_, mut gc)) => victims.append(&mut gc),
                    Err(e) => warn!(error = %e, "WAL rotation of an idle segment failed"),
                }
            }
            victims
        };
        self.remove_segments(&victims);
    }

    /// Drop fully-confirmed sealed segments from tracking and return their
    /// sequence numbers. The caller removes the files after releasing the
    /// writer lock so the syscalls never stall concurrent appends. Each
    /// victim is removed from the map here, so racing callers never unlink
    /// the same path.
    fn collect_confirmed(inner: &mut WalInner) -> Vec<u64> {
        let seqs: Vec<u64> = inner
            .segments
            .iter()
            .filter(|(_, s)| s.sealed && s.outstanding == 0)
            .map(|(&seq, _)| seq)
            .collect();
        for seq in &seqs {
            inner.segments.remove(seq);
        }
        seqs
    }

    /// Delete segments (data file first, then its acks: a crash between
    /// the two leaves a stale `.ack` that [`Wal::open`] removes).
    fn remove_segments(&self, seqs: &[u64]) {
        if seqs.is_empty() {
            return;
        }
        let mut acks = self.acks.lock().unwrap();
        for seq in seqs {
            acks.remove(seq);
            let _ = std::fs::remove_file(segment_path(&self.dir, *seq));
            let _ = std::fs::remove_file(ack_path(&self.dir, *seq));
        }
    }

    /// Number of live (non-deleted) segments — used by tests and metrics.
    pub fn segment_count(&self) -> usize {
        self.inner.lock().unwrap().segments.len()
    }

    /// Total unconfirmed records across all segments.
    pub fn outstanding(&self) -> u64 {
        self.inner
            .lock()
            .unwrap()
            .segments
            .values()
            .map(|s| s.outstanding)
            .sum()
    }
}

/// Streaming cursor over one segment file. Holds a single reusable
/// payload buffer, so memory stays O(largest record) regardless of
/// segment size. A corrupt or truncated tail (torn write from a crash)
/// ends the segment silently, as does a mid-segment read error.
struct SegmentCursor {
    seq: u64,
    reader: std::io::BufReader<std::fs::File>,
    buf: Vec<u8>,
    /// Parsed layout of the record in `buf`.
    layout: RecordLayout,
    /// Ordinal the next record read gets (so the current one's is this
    /// minus one).
    next_index: u32,
}

/// Byte offsets of a validated record's parts within the payload buffer.
#[derive(Default, Clone, Copy)]
struct RecordLayout {
    stream: (usize, usize),
    /// `None` for a legacy (v1) record without identity.
    id: Option<(usize, usize)>,
    seq: i64,
    stream_id: Option<i64>,
    tombstone: bool,
    doc_start: usize,
}

impl SegmentCursor {
    fn open(path: &Path, seq: u64) -> std::io::Result<Self> {
        Ok(Self {
            seq,
            reader: std::io::BufReader::new(std::fs::File::open(path)?),
            buf: Vec::new(),
            layout: RecordLayout::default(),
            next_index: 0,
        })
    }

    /// The current record's ordinal within the segment.
    fn index(&self) -> u32 {
        self.next_index.saturating_sub(1)
    }

    /// Read and validate the next record into the internal buffer.
    /// Returns false at the end of the segment (EOF, torn tail, or
    /// corruption).
    fn advance(&mut self) -> bool {
        let mut header = [0u8; 8];
        if self.reader.read_exact(&mut header).is_err() {
            return false;
        }
        let len = u32::from_le_bytes(header[0..4].try_into().unwrap()) as usize;
        let crc = u32::from_le_bytes(header[4..8].try_into().unwrap());
        if len < 2 {
            return false;
        }
        self.buf.clear();
        // take + read_to_end grows the buffer incrementally, so a corrupt
        // length field yields a short read instead of a huge allocation.
        match (&mut self.reader).take(len as u64).read_to_end(&mut self.buf) {
            Ok(n) if n == len => {}
            _ => return false, // torn tail
        }
        if crc32fast::hash(&self.buf) != crc {
            return false; // corruption — stop replaying this segment
        }
        let len_field = u16::from_le_bytes(self.buf[0..2].try_into().unwrap());
        let stream_len = (len_field & !V2_FLAG) as usize;
        if 2 + stream_len > self.buf.len() {
            return false;
        }
        let mut layout = RecordLayout {
            stream: (2, 2 + stream_len),
            ..RecordLayout::default()
        };
        if len_field & V2_FLAG == 0 {
            layout.doc_start = 2 + stream_len;
        } else {
            let mut at = 2 + stream_len;
            if at + 2 > self.buf.len() {
                return false;
            }
            let id_len_field = u16::from_le_bytes(self.buf[at..at + 2].try_into().unwrap());
            let id_len = (id_len_field & !(TOMBSTONE_FLAG | STREAM_ID_FLAG)) as usize;
            layout.tombstone = id_len_field & TOMBSTONE_FLAG != 0;
            let has_stream_id = id_len_field & STREAM_ID_FLAG != 0;
            at += 2;
            let fixed = 8 + if has_stream_id { 8 } else { 0 };
            if at + id_len + fixed > self.buf.len() {
                return false;
            }
            layout.id = Some((at, at + id_len));
            at += id_len;
            layout.seq = i64::from_le_bytes(self.buf[at..at + 8].try_into().unwrap());
            at += 8;
            if has_stream_id {
                layout.stream_id = Some(i64::from_le_bytes(self.buf[at..at + 8].try_into().unwrap()));
                at += 8;
            }
            layout.doc_start = at;
        }
        self.layout = layout;
        self.next_index += 1;
        true
    }

    fn record(&self) -> WalRecord {
        let (s0, s1) = self.layout.stream;
        let id = match self.layout.id {
            Some((i0, i1)) => String::from_utf8_lossy(&self.buf[i0..i1]).to_string(),
            None => uuid::Uuid::new_v4().simple().to_string(),
        };
        WalRecord {
            stream: String::from_utf8_lossy(&self.buf[s0..s1]).to_string(),
            stream_id: self.layout.stream_id,
            id,
            seq: self.layout.seq,
            tombstone: self.layout.tombstone,
            doc: self.buf[self.layout.doc_start..].to_vec(),
            pos: WalPos {
                segment: self.seq,
                index: self.index(),
            },
        }
    }
}

/// Lazy iterator over the outstanding records found at [`Wal::open`].
/// Segments are opened and read one record at a time; an error opening a
/// segment is yielded so the caller can abort replay rather than silently
/// lose records. Records the segment's `.ack` file lists are skipped.
pub struct WalReplay {
    segments: std::vec::IntoIter<(u64, PathBuf, HashSet<u32>)>,
    current: Option<(SegmentCursor, HashSet<u32>)>,
}

impl Iterator for WalReplay {
    type Item = std::io::Result<WalRecord>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if self.current.is_none() {
                let (seq, path, acked) = self.segments.next()?;
                match SegmentCursor::open(&path, seq) {
                    Ok(cursor) => self.current = Some((cursor, acked)),
                    Err(e) => return Some(Err(e)),
                }
            }
            let (cursor, acked) = self.current.as_mut().expect("cursor set above");
            if cursor.advance() {
                if acked.contains(&cursor.index()) {
                    continue;
                }
                return Some(Ok(cursor.record()));
            }
            self.current = None; // segment exhausted
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn items(n: usize, stream: &str) -> Vec<WalItem> {
        (0..n)
            .map(|i| WalItem {
                stream: stream.to_string(),
                stream_id: Some(7),
                id: format!("id-{i}"),
                seq: 1_000 + i as i64,
                tombstone: i % 2 == 1,
                doc: std::sync::Arc::from(format!("{{\"n\":{i}}}")),
            })
            .collect()
    }

    /// Hand-write a legacy (v1) record: [len][crc][stream_len][stream][doc].
    fn append_legacy(path: &Path, stream: &str, doc: &str) {
        let mut payload = Vec::new();
        payload.extend_from_slice(&(stream.len() as u16).to_le_bytes());
        payload.extend_from_slice(stream.as_bytes());
        payload.extend_from_slice(doc.as_bytes());
        let mut out = std::fs::OpenOptions::new().append(true).open(path).unwrap();
        out.write_all(&(payload.len() as u32).to_le_bytes()).unwrap();
        out.write_all(&crc32fast::hash(&payload).to_le_bytes()).unwrap();
        out.write_all(&payload).unwrap();
    }

    #[test]
    fn replays_identity_and_legacy_records() {
        let dir = tempfile::tempdir().unwrap();
        {
            let (wal, _) = Wal::open(dir.path(), 1 << 20).unwrap();
            wal.append_batch(&items(2, "app")).unwrap();
        }
        append_legacy(&segment_path(dir.path(), 0), "legacy", "{\"old\":true}");
        let (_, replayed) = Wal::open(dir.path(), 1 << 20).unwrap();
        let records: Vec<WalRecord> = replayed.collect::<std::io::Result<_>>().unwrap();
        assert_eq!(records.len(), 3);
        assert_eq!(records[0].id, "id-0");
        assert_eq!(records[0].seq, 1_000);
        assert!(!records[0].tombstone);
        assert_eq!(records[1].doc, b"{\"n\":1}");
        assert!(records[1].tombstone);
        assert_eq!(records[2].stream, "legacy");
        assert_eq!(records[2].seq, 0);
        assert!(!records[2].tombstone);
        assert_eq!(records[2].id.len(), 32, "legacy records get a generated id");
        assert_eq!(records[2].doc, b"{\"old\":true}");
    }

    #[test]
    fn append_confirm_deletes_sealed_segments() {
        let dir = tempfile::tempdir().unwrap();
        // Tiny segments force rotation quickly.
        let (wal, replayed) = Wal::open(dir.path(), 128).unwrap();
        assert_eq!(replayed.count(), 0);

        let positions = wal.append_batch(&items(20, "s")).unwrap();
        assert_eq!(wal.outstanding(), 20);
        assert!(wal.segment_count() > 1, "should have rotated");

        wal.confirm(&positions);
        assert_eq!(wal.outstanding(), 0);
        // Only the unsealed current segment remains.
        assert_eq!(wal.segment_count(), 1);
    }

    #[test]
    fn replay_after_restart_returns_unconfirmed() {
        let dir = tempfile::tempdir().unwrap();
        {
            let (wal, _) = Wal::open(dir.path(), 1 << 20).unwrap();
            wal.append_batch(&items(5, "app")).unwrap();
            // No confirm — simulating a crash before publish.
        }
        let (wal, replayed) = Wal::open(dir.path(), 1 << 20).unwrap();
        let replayed: Vec<WalRecord> = replayed.collect::<std::io::Result<_>>().unwrap();
        assert_eq!(replayed.len(), 5);
        assert_eq!(replayed[0].stream, "app");
        assert_eq!(wal.outstanding(), 5);
        // Confirming replayed positions releases the old segments.
        let positions: Vec<WalPos> = replayed.iter().map(|r| r.pos).collect();
        wal.confirm(&positions);
        assert_eq!(wal.outstanding(), 0);
    }

    #[test]
    fn concurrent_group_commit_loses_nothing() {
        use std::sync::Arc;
        let dir = tempfile::tempdir().unwrap();
        let (wal, _) = Wal::open(dir.path(), 1 << 20).unwrap();
        let wal = Arc::new(wal);
        // 8 threads each append 100 records concurrently; group commit must
        // not drop or mis-sync any of them.
        let handles: Vec<_> = (0..8)
            .map(|t| {
                let wal = wal.clone();
                std::thread::spawn(move || {
                    for _ in 0..100 {
                        wal.append_batch(&items(1, &format!("s{t}"))).unwrap();
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(wal.outstanding(), 800);
        drop(wal);
        // Everything must replay after a "restart".
        let (_, replayed) = Wal::open(dir.path(), 1 << 20).unwrap();
        assert_eq!(replayed.map(|r| r.unwrap()).count(), 800);
    }

    #[test]
    fn torn_tail_is_ignored() {
        let dir = tempfile::tempdir().unwrap();
        {
            let (wal, _) = Wal::open(dir.path(), 1 << 20).unwrap();
            wal.append_batch(&items(3, "s")).unwrap();
        }
        // Corrupt the tail of the only data segment.
        let seg = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.to_string_lossy().contains("wal-0000000000000000"))
            .unwrap();
        let mut data = std::fs::read(&seg).unwrap();
        let cut = data.len() - 3;
        data.truncate(cut);
        data.extend_from_slice(&[0xFF; 2]);
        std::fs::write(&seg, data).unwrap();

        let (wal, replayed) = Wal::open(dir.path(), 1 << 20).unwrap();
        // Last record is torn; first two survive.
        assert_eq!(replayed.map(|r| r.unwrap()).count(), 2);
        // The counting pass must agree with what the iterator yielded.
        assert_eq!(wal.outstanding(), 2);
    }

    #[test]
    fn replay_streams_in_order_across_segments() {
        let dir = tempfile::tempdir().unwrap();
        {
            // Tiny segments so 50 records span many files.
            let (wal, _) = Wal::open(dir.path(), 64).unwrap();
            wal.append_batch(&items(50, "s")).unwrap();
            assert!(wal.segment_count() > 1, "should have rotated");
            // No confirm — simulating a crash before publish.
        }
        let (wal, replayed) = Wal::open(dir.path(), 64).unwrap();
        let records: Vec<WalRecord> = replayed.collect::<std::io::Result<_>>().unwrap();
        assert_eq!(records.len(), 50);
        assert_eq!(wal.outstanding(), 50);
        // Records come back in append order with segment positions that
        // balance the outstanding counts when confirmed.
        for (i, record) in records.iter().enumerate() {
            assert_eq!(record.doc, format!("{{\"n\":{i}}}").into_bytes());
        }
        let positions: Vec<WalPos> = records.iter().map(|r| r.pos).collect();
        wal.confirm(&positions);
        assert_eq!(wal.outstanding(), 0);
        assert_eq!(wal.segment_count(), 1);
    }

    fn files(dir: &Path, ext: &str) -> usize {
        std::fs::read_dir(dir)
            .unwrap()
            .filter(|e| e.as_ref().unwrap().path().extension().is_some_and(|x| x == ext))
            .count()
    }

    #[test]
    fn confirmed_records_never_replay() {
        // #102: a quiet node never fills a segment, so confirmations must
        // survive the restart on their own.
        let dir = tempfile::tempdir().unwrap();
        {
            let (wal, _) = Wal::open(dir.path(), 1 << 20).unwrap();
            let positions = wal.append_batch(&items(5, "app")).unwrap();
            assert_eq!(positions.iter().map(|p| p.index).collect::<Vec<_>>(), [0, 1, 2, 3, 4]);
            wal.confirm(&positions[..3]);
            assert_eq!(wal.outstanding(), 2);
        }
        let (wal, replayed) = Wal::open(dir.path(), 1 << 20).unwrap();
        let records: Vec<WalRecord> = replayed.collect::<std::io::Result<_>>().unwrap();
        assert_eq!(records.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(), ["id-3", "id-4"]);
        assert_eq!(wal.outstanding(), 2);
        assert_eq!(records[0].pos.index, 3, "replayed positions keep their ordinals");
        wal.confirm(&records.iter().map(|r| r.pos).collect::<Vec<_>>());
        drop(wal);
        let (wal, replayed) = Wal::open(dir.path(), 1 << 20).unwrap();
        assert_eq!(replayed.count(), 0);
        assert_eq!(wal.segment_count(), 1, "only the fresh current segment");
    }

    #[test]
    fn idle_current_segment_is_sealed_and_deleted() {
        let dir = tempfile::tempdir().unwrap();
        let (wal, _) = Wal::open(dir.path(), 1 << 20).unwrap();
        let positions = wal.append_batch(&items(3, "s")).unwrap();
        wal.confirm(&positions);
        assert_eq!(wal.outstanding(), 0);
        assert_eq!(wal.segment_count(), 1);
        assert_eq!(files(dir.path(), "log"), 1, "the published segment is gone, a fresh one remains");
        assert_eq!(files(dir.path(), "ack"), 0, "its acks went with it");
        // A new write lands in the fresh segment at ordinal 0.
        let next = wal.append_batch(&items(1, "s")).unwrap();
        assert_eq!(next[0].index, 0);
        assert_ne!(next[0].segment, positions[0].segment);
    }

    #[test]
    fn torn_ack_tail_replays_that_record() {
        let dir = tempfile::tempdir().unwrap();
        let seg;
        {
            let (wal, _) = Wal::open(dir.path(), 1 << 20).unwrap();
            let positions = wal.append_batch(&items(3, "s")).unwrap();
            seg = positions[0].segment;
            wal.confirm(&positions[..1]);
        }
        // A crash mid-write left half of the next ack entry.
        let mut ack = std::fs::OpenOptions::new().append(true).open(ack_path(dir.path(), seg)).unwrap();
        ack.write_all(&1u32.to_le_bytes()[..2]).unwrap();
        drop(ack);
        let (wal, replayed) = Wal::open(dir.path(), 1 << 20).unwrap();
        let ids: Vec<String> = replayed.map(|r| r.unwrap().id).collect();
        assert_eq!(ids, ["id-1", "id-2"]);
        assert_eq!(wal.outstanding(), 2);
    }

    #[test]
    fn stream_id_round_trips_and_v2_records_have_none() {
        let dir = tempfile::tempdir().unwrap();
        {
            let (wal, _) = Wal::open(dir.path(), 1 << 20).unwrap();
            let mut batch = items(2, "s");
            batch[1].stream_id = None;
            wal.append_batch(&batch).unwrap();
        }
        let (_, replayed) = Wal::open(dir.path(), 1 << 20).unwrap();
        let records: Vec<WalRecord> = replayed.collect::<std::io::Result<_>>().unwrap();
        assert_eq!(records[0].stream_id, Some(7));
        assert_eq!(records[0].doc, b"{\"n\":0}");
        assert_eq!(records[1].stream_id, None);
        assert!(records[1].tombstone);
        assert_eq!(records[1].doc, b"{\"n\":1}");
    }

    #[test]
    fn stale_ack_files_are_removed() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(ack_path(dir.path(), 42), 0u32.to_le_bytes()).unwrap();
        let _ = Wal::open(dir.path(), 1 << 20).unwrap();
        assert!(!ack_path(dir.path(), 42).exists());
    }
}
