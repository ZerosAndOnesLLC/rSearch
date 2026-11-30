//! Row writes that keep every secondary index, counter and rollup in step
//! with the primary row. Apply code mutates splits, placement rows and
//! tombstones only through these functions.

use super::keys::{KeyBuf, KeyReader};
use super::rows::{
    KeySummaryRow, LocationRow, SplitRow, StreamStatsRow, TombstoneRow, state_code,
};
use super::tables::*;
use super::txn::{StoreResult, Txn, TxnMut};
use crate::types::SplitState;

// ---- key builders ----

pub(crate) fn k_id(id: u64) -> Vec<u8> {
    KeyBuf::new().u64(id).into_vec()
}

pub(crate) fn k_str(s: &str) -> Vec<u8> {
    KeyBuf::new().str(s).into_vec()
}

pub(crate) fn k_counter(name: &str) -> Vec<u8> {
    KeyBuf::new().str("ctr").str(name).into_vec()
}

pub(crate) fn k_location(key: &str, node: &str) -> Vec<u8> {
    KeyBuf::new().str(key).str(node).into_vec()
}

pub(crate) fn k_tombstone(stream: u64, doc: &str) -> Vec<u8> {
    KeyBuf::new().u64(stream).str(doc).into_vec()
}

/// The next value of a monotonically increasing id counter (starts at 1).
pub(crate) fn next_id<T: TxnMut>(txn: &T, name: &str) -> StoreResult<u64> {
    let k = k_counter(name);
    let next = txn.get_u64(META, &k)? + 1;
    txn.put_u64(META, &k, next)?;
    Ok(next)
}

pub(crate) fn stream_stats<T: Txn>(txn: &T, stream: u64) -> StoreResult<StreamStatsRow> {
    Ok(txn.get(STREAM_STATS, &k_id(stream))?.unwrap_or_default())
}

fn put_stream_stats<T: TxnMut>(txn: &T, stream: u64, s: &StreamStatsRow) -> StoreResult<()> {
    txn.put(STREAM_STATS, &k_id(stream), s)
}

// ---- splits ----

fn split_index_keys(r: &SplitRow) -> Vec<(Table, Vec<u8>)> {
    let st = state_code(r.state);
    let mut keys = vec![
        (SPLITS_BY_SPLIT_ID, k_str(&r.split_id)),
        (
            SPLITS_BY_STREAM_STATE_START,
            KeyBuf::new()
                .u64(r.stream_id)
                .u8(st)
                .i64(r.time_start_millis)
                .u64(r.id)
                .into_vec(),
        ),
        (
            SPLITS_BY_STATE_CREATED,
            KeyBuf::new().u8(st).i64(r.created_ms).u64(r.id).into_vec(),
        ),
        (
            SPLITS_BY_STATE_UPDATED,
            KeyBuf::new().u8(st).i64(r.updated_ms).u64(r.id).into_vec(),
        ),
        (
            SPLITS_BY_STORAGE_KEY,
            KeyBuf::new().str(&r.storage_key).u64(r.id).into_vec(),
        ),
    ];
    if r.state != SplitState::MarkedForDelete && r.seq_min.is_some() {
        keys.push((
            SPLITS_BY_STREAM_APPLIED,
            KeyBuf::new()
                .u64(r.stream_id)
                .i64(r.tombstone_seq_applied)
                .i64(r.time_start_millis)
                .u64(r.id)
                .into_vec(),
        ));
    }
    if r.state == SplitState::Published {
        keys.push((
            SPLITS_PUBLISHED_BY_SCHEMA,
            KeyBuf::new()
                .i64(r.schema_version as i64)
                .i64_desc(r.time_end_millis)
                .u64(r.id)
                .into_vec(),
        ));
        if r.dynamic_fields.is_none() {
            keys.push((
                SPLITS_MISSING_DYN,
                KeyBuf::new().i64_desc(r.time_end_millis).u64(r.id).into_vec(),
            ));
        }
    }
    keys
}

fn split_stats_delta(s: &mut StreamStatsRow, r: &SplitRow, sign: i64) {
    if sign > 0 {
        s.total_splits += 1;
    } else {
        s.total_splits = s.total_splits.saturating_sub(1);
    }
    if r.state == SplitState::Published {
        if sign > 0 {
            s.published_splits += 1;
        } else {
            s.published_splits = s.published_splits.saturating_sub(1);
        }
        s.published_docs += sign * r.doc_count;
        s.published_bytes += sign * r.size_bytes;
    }
    if sign > 0
        && r.state != SplitState::MarkedForDelete
        && let Some(max) = r.seq_max
    {
        s.max_seq = Some(s.max_seq.map_or(max, |m| m.max(max)));
    }
}

/// Replace split row `old` with `new` (either may be absent), keeping
/// every split index and the stream rollups consistent.
pub(crate) fn write_split<T: TxnMut>(
    txn: &T,
    old: Option<&SplitRow>,
    new: Option<&SplitRow>,
) -> StoreResult<()> {
    if let Some(o) = old {
        for (t, k) in split_index_keys(o) {
            txn.del(t, &k)?;
        }
        let mut s = stream_stats(txn, o.stream_id)?;
        split_stats_delta(&mut s, o, -1);
        put_stream_stats(txn, o.stream_id, &s)?;
    }
    match new {
        Some(n) => {
            txn.put(SPLITS, &k_id(n.id), n)?;
            for (t, k) in split_index_keys(n) {
                if redb::TableHandle::name(&t) == redb::TableHandle::name(&SPLITS_BY_SPLIT_ID) {
                    txn.put_raw(t, &k, &n.id.to_be_bytes())?;
                } else {
                    txn.mark(t, &k)?;
                }
            }
            let mut s = stream_stats(txn, n.stream_id)?;
            split_stats_delta(&mut s, n, 1);
            put_stream_stats(txn, n.stream_id, &s)?;
        }
        None => {
            if let Some(o) = old {
                txn.del(SPLITS, &k_id(o.id))?;
            }
        }
    }
    Ok(())
}

/// Resolve a split id to its row.
pub(crate) fn split_by_split_id<T: Txn>(txn: &T, split_id: &str) -> StoreResult<Option<SplitRow>> {
    let Some(raw) = txn.get_raw(SPLITS_BY_SPLIT_ID, &k_str(split_id))? else {
        return Ok(None);
    };
    let id = KeyReader::new(&raw).u64()?;
    txn.get(SPLITS, &k_id(id))
}

/// Trailing split id of an index key whose last part is the u64 id.
pub(crate) fn trailing_id(k: &[u8]) -> StoreResult<u64> {
    let tail = k.len().checked_sub(8).ok_or(super::keys::BadKey)?;
    Ok(KeyReader::new(&k[tail..]).u64()?)
}

// ---- placement ----

fn put_summary<T: TxnMut>(
    txn: &T,
    key: &str,
    old: Option<&KeySummaryRow>,
    new: Option<&KeySummaryRow>,
) -> StoreResult<()> {
    if let Some(o) = old {
        txn.del(KEYS_BY_HOLDERS, &KeyBuf::new().u64(o.holders).str(key).into_vec())?;
    }
    match new {
        Some(n) => {
            txn.put(KEY_SUMMARY, &k_str(key), n)?;
            txn.mark(KEYS_BY_HOLDERS, &KeyBuf::new().u64(n.holders).str(key).into_vec())?;
        }
        None => {
            txn.del(KEY_SUMMARY, &k_str(key))?;
        }
    }
    Ok(())
}

fn add_node_bytes<T: TxnMut>(txn: &T, node: &str, delta: i64) -> StoreResult<()> {
    let k = k_str(node);
    let cur = txn.get_u64(NODE_BYTES, &k)? as i64;
    let next = (cur + delta).max(0);
    if next == 0 {
        txn.del(NODE_BYTES, &k)?;
    } else {
        txn.put_u64(NODE_BYTES, &k, next as u64)?;
    }
    Ok(())
}

/// The newest creation time among a key's placement rows.
fn newest_row_ms<T: Txn>(txn: &T, key: &str) -> StoreResult<Option<i64>> {
    let mut newest: Option<i64> = None;
    let p = KeyBuf::new().str(key).into_vec();
    txn.scan_prefix(LOCATIONS, &p, &mut |_, v| {
        let row: LocationRow = super::rows::decode(v)?;
        newest = Some(newest.map_or(row.created_ms, |n| n.max(row.created_ms)));
        Ok(true)
    })?;
    Ok(newest)
}

/// Upsert (`Some`) or delete (`None`) one placement row.
pub(crate) fn write_location<T: TxnMut>(
    txn: &T,
    key: &str,
    node: &str,
    new: Option<&LocationRow>,
) -> StoreResult<()> {
    let lk = k_location(key, node);
    let old: Option<LocationRow> = txn.get(LOCATIONS, &lk)?;
    if old.is_none() && new.is_none() {
        return Ok(());
    }
    let summary: Option<KeySummaryRow> = txn.get(KEY_SUMMARY, &k_str(key))?;
    if let Some(o) = &old {
        txn.del(
            LOCATIONS_BY_NODE_CREATED,
            &KeyBuf::new().str(node).i64(o.created_ms).str(key).into_vec(),
        )?;
        add_node_bytes(txn, node, -o.size_bytes)?;
    }
    match new {
        Some(n) => {
            txn.put(LOCATIONS, &lk, n)?;
            txn.mark(LOCATIONS_BY_NODE, &KeyBuf::new().str(node).str(key).into_vec())?;
            txn.mark(
                LOCATIONS_BY_NODE_CREATED,
                &KeyBuf::new().str(node).i64(n.created_ms).str(key).into_vec(),
            )?;
            add_node_bytes(txn, node, n.size_bytes)?;
            let holders = summary.as_ref().map_or(0, |s| s.holders) + u64::from(old.is_none());
            let newest_ms = summary
                .as_ref()
                .map_or(n.created_ms, |s| s.newest_ms.max(n.created_ms));
            put_summary(
                txn,
                key,
                summary.as_ref(),
                Some(&KeySummaryRow { holders, newest_ms }),
            )?;
        }
        None => {
            txn.del(LOCATIONS, &lk)?;
            txn.del(LOCATIONS_BY_NODE, &KeyBuf::new().str(node).str(key).into_vec())?;
            let holders = summary.as_ref().map_or(1, |s| s.holders).saturating_sub(1);
            if holders == 0 {
                put_summary(txn, key, summary.as_ref(), None)?;
            } else {
                let newest_ms = newest_row_ms(txn, key)?.unwrap_or(0);
                put_summary(
                    txn,
                    key,
                    summary.as_ref(),
                    Some(&KeySummaryRow { holders, newest_ms }),
                )?;
            }
        }
    }
    Ok(())
}

/// Every node recorded as holding `key`.
pub(crate) fn holders_of<T: Txn>(txn: &T, key: &str) -> StoreResult<Vec<(String, LocationRow)>> {
    let mut out = Vec::new();
    let p = KeyBuf::new().str(key).into_vec();
    txn.scan_prefix(LOCATIONS, &p, &mut |k, v| {
        let mut r = KeyReader::new(k);
        r.str()?;
        out.push((r.str()?, super::rows::decode(v)?));
        Ok(true)
    })?;
    Ok(out)
}

// ---- tombstones ----

/// Upsert (`Some`) or delete (`None`) one tombstone row.
pub(crate) fn write_tombstone<T: TxnMut>(
    txn: &T,
    stream: u64,
    doc: &str,
    new: Option<&TombstoneRow>,
) -> StoreResult<()> {
    let tk = k_tombstone(stream, doc);
    let old: Option<TombstoneRow> = txn.get(TOMBSTONES, &tk)?;
    let mut stats = stream_stats(txn, stream)?;
    if let Some(o) = &old {
        txn.del(TOMBSTONES_BY_SEQ, &KeyBuf::new().u64(stream).i64(o.seq).into_vec())?;
        txn.del(
            TOMBSTONES_BY_CREATED,
            &KeyBuf::new().i64(o.created_ms).u64(stream).i64(o.seq).into_vec(),
        )?;
        txn.del(
            TOMBSTONES_BY_STREAM_CREATED,
            &KeyBuf::new().u64(stream).i64(o.created_ms).i64(o.seq).into_vec(),
        )?;
        stats.tombstones = stats.tombstones.saturating_sub(1);
    }
    match new {
        Some(n) => {
            txn.put(TOMBSTONES, &tk, n)?;
            txn.put_raw(
                TOMBSTONES_BY_SEQ,
                &KeyBuf::new().u64(stream).i64(n.seq).into_vec(),
                doc.as_bytes(),
            )?;
            txn.mark(
                TOMBSTONES_BY_CREATED,
                &KeyBuf::new().i64(n.created_ms).u64(stream).i64(n.seq).into_vec(),
            )?;
            txn.mark(
                TOMBSTONES_BY_STREAM_CREATED,
                &KeyBuf::new().u64(stream).i64(n.created_ms).i64(n.seq).into_vec(),
            )?;
            stats.tombstones += 1;
            stats.tombstone_max_seq = stats.tombstone_max_seq.max(n.seq);
        }
        None => {
            txn.del(TOMBSTONES, &tk)?;
        }
    }
    put_stream_stats(txn, stream, &stats)
}
