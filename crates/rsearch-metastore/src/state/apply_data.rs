//! Apply handlers for streams, splits and tombstones.

use std::collections::BTreeMap;

use super::apply::fail;
use super::command::{ApplyError, Reply, SplitSpec, TombstoneEntry};
use super::index::{
    k_id, k_str, k_tombstone, next_id, split_by_split_id, stream_stats, trailing_id, write_split,
    write_tombstone,
};
use super::keys::{KeyBuf, KeyReader};
use super::rows::{SplitRow, StreamRow, TombstoneRow, decode, state_code};
use super::tables::*;
use super::txn::{StoreResult, Txn, TxnMut};
use crate::types::{SplitState, StreamMode};

/// Most splits / tombstones one retire or purge command touches; the
/// caller loops on the remainder.
const RETIRE_BATCH: u64 = 10_000;

/// Upper bound on rows a purge examines in one command.
const PURGE_SCAN_CAP: u64 = 100_000;

/// META key: where the last tombstone purge stopped.
const PURGE_CURSOR: &[u8] = b"cursor/purge_tombstones";

pub(crate) fn live_stream<T: Txn>(txn: &T, name: &str) -> StoreResult<Option<StreamRow>> {
    let Some(raw) = txn.get_raw(STREAMS_BY_NAME, &k_str(name))? else {
        return Ok(None);
    };
    let id = KeyReader::new(&raw).u64()?;
    txn.get(STREAMS, &k_id(id))
}

pub(crate) fn put_stream<T: TxnMut>(txn: &T, row: &StreamRow) -> StoreResult<()> {
    txn.put(STREAMS, &k_id(row.id), row)
}

pub(crate) fn ensure_stream<T: TxnMut>(
    txn: &T,
    now: i64,
    name: &str,
    mode: Option<StreamMode>,
) -> StoreResult<Reply> {
    if let Some(mut row) = live_stream(txn, name)? {
        row.updated_ms = now;
        put_stream(txn, &row)?;
        return Ok(Reply::Stream(row));
    }
    // A new stream: matching index templates decide its mapping, aliases
    // and (via `index.mode`) its mode.
    super::apply_template::create_from_templates(txn, now, name, mode)
}

/// Insert a new live stream row. The caller checked the name is free.
pub(crate) fn create_stream_row<T: TxnMut>(
    txn: &T,
    now: i64,
    name: &str,
    mode: StreamMode,
    mapping: Option<serde_json::Value>,
) -> StoreResult<StreamRow> {
    let id = next_id(txn, "stream")?;
    let row = StreamRow {
        id,
        name: name.to_string(),
        mapping: mapping.unwrap_or_else(|| serde_json::json!({})),
        retention_hours: None,
        mode: mode.as_str().to_string(),
        created_ms: now,
        updated_ms: now,
        deleted_ms: None,
        settings: BTreeMap::new(),
        closed: false,
    };
    put_stream(txn, &row)?;
    txn.put_raw(STREAMS_BY_NAME, &k_str(name), &id.to_be_bytes())?;
    Ok(row)
}

pub(crate) fn update_stream_mapping<T: TxnMut>(
    txn: &T,
    now: i64,
    name: &str,
    expected: Option<&serde_json::Value>,
    mapping: &serde_json::Value,
) -> StoreResult<Reply> {
    let Some(mut row) = live_stream(txn, name)? else {
        return match expected {
            None => fail(ApplyError::StreamNotFound(name.to_string())),
            Some(_) => Ok(Reply::Bool(false)),
        };
    };
    if let Some(expected) = expected
        && &row.mapping != expected
    {
        return Ok(Reply::Bool(false));
    }
    row.mapping = mapping.clone();
    row.updated_ms = now;
    put_stream(txn, &row)?;
    Ok(Reply::Bool(true))
}

pub(crate) fn set_stream_mode<T: TxnMut>(
    txn: &T,
    now: i64,
    name: &str,
    mode: StreamMode,
) -> StoreResult<Reply> {
    let Some(mut row) = live_stream(txn, name)? else {
        return fail(ApplyError::StreamNotFound(name.to_string()));
    };
    if stream_stats(txn, row.id)?.total_splits > 0 {
        return fail(ApplyError::StreamModeFixed(name.to_string()));
    }
    row.mode = mode.as_str().to_string();
    row.updated_ms = now;
    put_stream(txn, &row)?;
    Ok(Reply::Unit)
}

/// Log → document whatever the stream holds: its log splits already
/// carry generated `_id`s and `_seq` stamps, so they read as documents
/// that were never replaced. One-way; a document stream is left as is.
pub(crate) fn promote_stream_to_document<T: TxnMut>(
    txn: &T,
    now: i64,
    name: &str,
) -> StoreResult<Reply> {
    let Some(mut row) = live_stream(txn, name)? else {
        return fail(ApplyError::StreamNotFound(name.to_string()));
    };
    if StreamMode::parse(&row.mode) == Some(StreamMode::Document) {
        return Ok(Reply::Bool(false));
    }
    row.mode = StreamMode::Document.as_str().to_string();
    row.updated_ms = now;
    put_stream(txn, &row)?;
    Ok(Reply::Bool(true))
}

/// Set (Some) or reset (None) settings on every named stream, all or
/// none. `index.retention_hours` is the retention column, not a setting.
pub(crate) fn update_stream_settings<T: TxnMut>(
    txn: &T,
    now: i64,
    names: &[String],
    set: &BTreeMap<String, Option<serde_json::Value>>,
) -> StoreResult<Reply> {
    let mut rows = Vec::with_capacity(names.len());
    for name in names {
        let Some(row) = live_stream(txn, name)? else {
            return fail(ApplyError::StreamNotFound(name.clone()));
        };
        rows.push(row);
    }
    for mut row in rows {
        for (key, value) in set {
            if key == RETENTION_KEY {
                row.retention_hours = value
                    .as_ref()
                    .and_then(|v| v.as_str().map(str::to_string).or_else(|| Some(v.to_string())))
                    .and_then(|v| v.parse::<i32>().ok());
                continue;
            }
            match value {
                Some(v) => row.settings.insert(key.clone(), v.clone()),
                None => row.settings.remove(key),
            };
        }
        row.updated_ms = now;
        put_stream(txn, &row)?;
    }
    Ok(Reply::Unit)
}

/// The retention column's settings key.
pub(crate) const RETENTION_KEY: &str = "index.retention_hours";

/// Close (or open) every named stream, all or none; replies the names
/// whose state changed.
pub(crate) fn set_streams_closed<T: TxnMut>(
    txn: &T,
    now: i64,
    names: &[String],
    closed: bool,
) -> StoreResult<Reply> {
    let mut rows = Vec::with_capacity(names.len());
    for name in names {
        let Some(row) = live_stream(txn, name)? else {
            return fail(ApplyError::StreamNotFound(name.clone()));
        };
        rows.push(row);
    }
    let mut changed = Vec::new();
    for mut row in rows {
        if row.closed == closed {
            continue;
        }
        row.closed = closed;
        row.updated_ms = now;
        put_stream(txn, &row)?;
        changed.push(row.name);
    }
    Ok(Reply::Names(changed))
}

pub(crate) fn set_stream_retention<T: TxnMut>(
    txn: &T,
    now: i64,
    name: &str,
    retention_hours: Option<i32>,
) -> StoreResult<Reply> {
    let Some(mut row) = live_stream(txn, name)? else {
        return fail(ApplyError::StreamNotFound(name.to_string()));
    };
    row.retention_hours = retention_hours;
    row.updated_ms = now;
    put_stream(txn, &row)?;
    Ok(Reply::Unit)
}

/// Mark up to `budget` not-yet-marked splits of `stream`; returns how many.
fn mark_stream_splits<T: TxnMut>(txn: &T, now: i64, stream: u64, budget: u64) -> StoreResult<u64> {
    let mut ids = Vec::new();
    for state in [SplitState::Staged, SplitState::Published] {
        let p = KeyBuf::new().u64(stream).u8(state_code(state)).into_vec();
        txn.scan_prefix(SPLITS_BY_STREAM_STATE_START, &p, &mut |k, _| {
            ids.push(trailing_id(k)?);
            Ok((ids.len() as u64) < budget)
        })?;
        if ids.len() as u64 >= budget {
            break;
        }
    }
    for id in &ids {
        if let Some(old) = txn.get::<SplitRow>(SPLITS, &k_id(*id))? {
            let mut new = old.clone();
            new.state = SplitState::MarkedForDelete;
            new.updated_ms = now;
            write_split(txn, Some(&old), Some(&new))?;
        }
    }
    Ok(ids.len() as u64)
}

/// Delete up to `budget` tombstones of `stream`; returns how many.
fn delete_stream_tombstones<T: TxnMut>(txn: &T, stream: u64, budget: u64) -> StoreResult<u64> {
    let mut docs = Vec::new();
    let p = KeyBuf::new().u64(stream).into_vec();
    txn.scan_prefix(TOMBSTONES, &p, &mut |k, _| {
        let mut r = KeyReader::new(k);
        r.u64()?;
        docs.push(r.str()?);
        Ok((docs.len() as u64) < budget)
    })?;
    for doc in &docs {
        write_tombstone(txn, stream, doc, None)?;
    }
    Ok(docs.len() as u64)
}

pub(crate) fn retire_stream<T: TxnMut>(txn: &T, now: i64, name: &str) -> StoreResult<Reply> {
    let Some(mut row) = live_stream(txn, name)? else {
        return fail(ApplyError::StreamNotFound(name.to_string()));
    };
    // The rename frees the name at once; leftovers beyond the batch are
    // finished by PurgeDeletedStreams.
    mark_stream_splits(txn, now, row.id, RETIRE_BATCH)?;
    delete_stream_tombstones(txn, row.id, RETIRE_BATCH)?;
    super::apply_alias::drop_index_aliases(txn, name)?;
    txn.del(STREAMS_BY_NAME, &k_str(name))?;
    row.name = format!(".deleted-{}-{}", row.id, row.name);
    row.deleted_ms = Some(now);
    row.updated_ms = now;
    put_stream(txn, &row)?;
    Ok(Reply::Id(row.id as i64))
}

pub(crate) fn purge_deleted_streams<T: TxnMut>(txn: &T, now: i64, limit: u64) -> StoreResult<Reply> {
    let mut retired = Vec::new();
    txn.scan(
        STREAMS,
        std::ops::Bound::Unbounded,
        std::ops::Bound::Unbounded,
        &mut |_, v| {
            let row: StreamRow = decode(v)?;
            if row.deleted_ms.is_some() {
                retired.push(row.id);
            }
            Ok(true)
        },
    )?;
    let mut budget = limit.max(1);
    let mut purged = 0u64;
    for id in retired {
        if budget == 0 {
            break;
        }
        let marked = mark_stream_splits(txn, now, id, budget)?;
        budget = budget.saturating_sub(marked);
        let dropped = delete_stream_tombstones(txn, id, budget)?;
        budget = budget.saturating_sub(dropped);
        let stats = stream_stats(txn, id)?;
        if stats.total_splits == 0 && stats.tombstones == 0 {
            txn.del(STREAMS, &k_id(id))?;
            txn.del(STREAM_STATS, &k_id(id))?;
            purged += 1;
        }
    }
    Ok(Reply::Count(purged))
}

// ---- splits ----

pub(crate) fn stage_split<T: TxnMut>(
    txn: &T,
    now: i64,
    s: &SplitSpec,
    publish: bool,
) -> StoreResult<Reply> {
    if s.stream_id < 0 || !txn.exists(STREAMS, &k_id(s.stream_id as u64))? {
        return fail(ApplyError::StreamNotFound(format!("id={}", s.stream_id)));
    }
    if let Some(existing) = split_by_split_id(txn, &s.split_id)? {
        // A retried proposal (the first may have committed before a leader
        // change hid its outcome) is a no-op, not a conflict.
        if existing.storage_key != s.storage_key || existing.stream_id != s.stream_id as u64 {
            return fail(ApplyError::Conflict(format!("split {} exists", s.split_id)));
        }
        if publish && existing.state == SplitState::Staged {
            return publish_split(txn, now, &s.split_id);
        }
        return Ok(Reply::Unit);
    }
    let row = SplitRow {
        id: next_id(txn, "split")?,
        split_id: s.split_id.clone(),
        stream_id: s.stream_id as u64,
        state: if publish {
            SplitState::Published
        } else {
            SplitState::Staged
        },
        storage_key: s.storage_key.clone(),
        doc_count: s.doc_count,
        size_bytes: s.size_bytes,
        time_start_millis: s.time_start_millis,
        time_end_millis: s.time_end_millis,
        footer_len: s.footer_len,
        created_by: s.created_by.clone(),
        seq_min: s.seq_min,
        seq_max: s.seq_max,
        tombstone_seq_applied: s.tombstone_seq_applied,
        schema_version: s.schema_version,
        dynamic_fields: s.dynamic_fields.clone(),
        created_ms: now,
        updated_ms: now,
    };
    write_split(txn, None, Some(&row))?;
    Ok(Reply::Unit)
}

pub(crate) fn publish_split<T: TxnMut>(txn: &T, now: i64, split_id: &str) -> StoreResult<Reply> {
    match split_by_split_id(txn, split_id)? {
        Some(old) if old.state == SplitState::Staged => {
            let mut new = old.clone();
            new.state = SplitState::Published;
            new.updated_ms = now;
            write_split(txn, Some(&old), Some(&new))?;
            Ok(Reply::Unit)
        }
        _ => fail(ApplyError::SplitStateConflict(split_id.to_string())),
    }
}

pub(crate) fn set_split_dynamic_fields<T: TxnMut>(
    txn: &T,
    split_id: &str,
    dynamic_fields: &serde_json::Value,
) -> StoreResult<Reply> {
    if let Some(old) = split_by_split_id(txn, split_id)? {
        let mut new = old.clone();
        new.dynamic_fields = Some(dynamic_fields.clone());
        write_split(txn, Some(&old), Some(&new))?;
    }
    Ok(Reply::Unit)
}

pub(crate) fn mark_splits_for_delete<T: TxnMut>(
    txn: &T,
    now: i64,
    split_ids: &[String],
) -> StoreResult<Reply> {
    let mut n = 0;
    for sid in split_ids {
        if let Some(old) = split_by_split_id(txn, sid)?
            && old.state != SplitState::MarkedForDelete
        {
            let mut new = old.clone();
            new.state = SplitState::MarkedForDelete;
            new.updated_ms = now;
            write_split(txn, Some(&old), Some(&new))?;
            n += 1;
        }
    }
    Ok(Reply::Count(n))
}

pub(crate) fn delete_splits<T: TxnMut>(txn: &T, split_ids: &[String]) -> StoreResult<Reply> {
    let mut n = 0;
    for sid in split_ids {
        if let Some(old) = split_by_split_id(txn, sid)? {
            write_split(txn, Some(&old), None)?;
            n += 1;
        }
    }
    Ok(Reply::Count(n))
}

pub(crate) fn swap_splits<T: TxnMut>(
    txn: &T,
    now: i64,
    old_split_ids: &[String],
    new_split_id: &str,
) -> StoreResult<Reply> {
    let Some(staged) = split_by_split_id(txn, new_split_id)? else {
        return fail(ApplyError::SplitStateConflict(new_split_id.to_string()));
    };
    if staged.state != SplitState::Staged {
        return fail(ApplyError::SplitStateConflict(new_split_id.to_string()));
    }
    let mut sources = Vec::with_capacity(old_split_ids.len());
    for sid in old_split_ids {
        match split_by_split_id(txn, sid)? {
            Some(s) if s.state == SplitState::Published => sources.push(s),
            _ => {
                return fail(ApplyError::SplitStateConflict(format!(
                    "{new_split_id}: source {sid} is no longer published"
                )));
            }
        }
    }
    let mut published = staged.clone();
    published.state = SplitState::Published;
    published.updated_ms = now;
    write_split(txn, Some(&staged), Some(&published))?;
    for old in sources {
        let mut new = old.clone();
        new.state = SplitState::MarkedForDelete;
        new.updated_ms = now;
        write_split(txn, Some(&old), Some(&new))?;
    }
    Ok(Reply::Unit)
}

pub(crate) fn mark_tombstones_applied<T: TxnMut>(
    txn: &T,
    now: i64,
    split_id: &str,
    through_seq: i64,
) -> StoreResult<Reply> {
    if let Some(old) = split_by_split_id(txn, split_id)? {
        let mut new = old.clone();
        new.tombstone_seq_applied = old.tombstone_seq_applied.max(through_seq);
        new.updated_ms = now;
        write_split(txn, Some(&old), Some(&new))?;
    }
    Ok(Reply::Unit)
}

// ---- tombstones ----

pub(crate) fn upsert_tombstones<T: TxnMut>(
    txn: &T,
    now: i64,
    items: &[TombstoneEntry],
) -> StoreResult<Reply> {
    // Collapse duplicates to their max bound; BTreeMap keeps seq order
    // deterministic across replicas.
    let mut wanted: BTreeMap<(i64, &str), i64> = BTreeMap::new();
    for t in items {
        let e = wanted.entry((t.stream_id, t.doc_id.as_str())).or_insert(t.before_seq);
        *e = (*e).max(t.before_seq);
    }
    for (stream, _) in wanted.keys() {
        if *stream < 0 || !txn.exists(STREAMS, &k_id(*stream as u64))? {
            return fail(ApplyError::StreamNotFound(format!("id={stream}")));
        }
    }
    let mut changed = 0;
    for ((stream, doc), before_seq) in wanted {
        let stream = stream as u64;
        let existing: Option<TombstoneRow> = txn.get(TOMBSTONES, &k_tombstone(stream, doc))?;
        if existing.as_ref().is_some_and(|e| before_seq <= e.before_seq) {
            continue;
        }
        let row = TombstoneRow {
            seq: next_id(txn, "tombstone_seq")? as i64,
            before_seq,
            created_ms: now,
        };
        write_tombstone(txn, stream, doc, Some(&row))?;
        changed += 1;
    }
    Ok(Reply::Count(changed))
}

/// The lowest `tombstone_seq_applied` over a stream's staged/published
/// id-carrying splits; None when it has none.
pub(crate) fn applied_floor<T: Txn>(txn: &T, stream: u64) -> StoreResult<Option<i64>> {
    let mut floor = None;
    let p = KeyBuf::new().u64(stream).into_vec();
    txn.scan_prefix(SPLITS_BY_STREAM_APPLIED, &p, &mut |k, _| {
        let mut r = KeyReader::new(k);
        r.u64()?;
        floor = Some(r.i64()?);
        Ok(false)
    })?;
    Ok(floor)
}

pub(crate) fn purge_tombstones<T: TxnMut>(
    txn: &T,
    now: i64,
    grace_ms: i64,
    limit: u64,
) -> StoreResult<Reply> {
    let cutoff = now.saturating_sub(grace_ms);
    let hi = KeyBuf::new().i64(cutoff).into_vec();
    // Resume where the last purge stopped, so rows that cannot be purged
    // yet (a split pins its stream's floor) don't hide everything behind
    // them from every later purge.
    let cursor = txn.get_raw(META, PURGE_CURSOR)?.filter(|c| c.as_slice() < hi.as_slice());
    let lo = match &cursor {
        Some(c) => std::ops::Bound::Excluded(c.as_slice()),
        None => std::ops::Bound::Unbounded,
    };
    let mut floors: BTreeMap<u64, Option<i64>> = BTreeMap::new();
    let mut victims: Vec<(u64, i64)> = Vec::new();
    let mut examined = 0u64;
    let mut last_key: Option<Vec<u8>> = None;
    let mut stopped_early = false;
    let mut err = None;
    txn.scan(
        TOMBSTONES_BY_CREATED,
        lo,
        std::ops::Bound::Excluded(hi.as_slice()),
        &mut |k, _| {
            examined += 1;
            last_key = Some(k.to_vec());
            let mut r = KeyReader::new(k);
            r.i64()?;
            let stream = r.u64()?;
            let seq = r.i64()?;
            let floor = match floors.get(&stream) {
                Some(f) => *f,
                None => match applied_floor(txn, stream) {
                    Ok(f) => {
                        floors.insert(stream, f);
                        f
                    }
                    Err(e) => {
                        err = Some(e);
                        return Ok(false);
                    }
                },
            };
            if floor.is_none_or(|f| seq <= f) {
                victims.push((stream, seq));
            }
            let more = (victims.len() as u64) < limit && examined < PURGE_SCAN_CAP;
            stopped_early = !more;
            Ok(more)
        },
    )?;
    if let Some(e) = err {
        return Err(e);
    }
    match (stopped_early, &last_key) {
        (true, Some(k)) => txn.put_raw(META, PURGE_CURSOR, k)?,
        // Reached the end of the purgeable range: start over next time.
        _ => {
            txn.del(META, PURGE_CURSOR)?;
        }
    }
    for (stream, seq) in &victims {
        let key = KeyBuf::new().u64(*stream).i64(*seq).into_vec();
        if let Some(doc) = txn.get_raw(TOMBSTONES_BY_SEQ, &key)? {
            let doc = String::from_utf8_lossy(&doc).into_owned();
            write_tombstone(txn, *stream, &doc, None)?;
        }
    }
    Ok(Reply::Count(victims.len() as u64))
}
