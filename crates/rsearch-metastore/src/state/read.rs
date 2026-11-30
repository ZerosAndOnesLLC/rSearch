//! The query layer: every read the metastore serves, over a redb read
//! transaction (or the write transaction during apply). Time-dependent
//! queries take the caller's `now_ms`.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ops::Bound;

use super::apply_cluster::user_by_name;
use super::apply_data::live_stream;
use super::index::{holders_of, k_id, k_str, k_tombstone, stream_stats, trailing_id};
use super::keys::{KeyBuf, KeyReader, prefix_end};
use super::rows::{
    AlertRow, ApiKeyRow, KeySummaryRow, LocationRow, NodeRow, RoutingRuleRow, ScrollRow,
    SessionRow, SplitRow, StreamRow, TombstoneRow, UserRow, decode, state_code,
};
use super::tables::*;
use super::txn::{StoreResult, Txn};
use crate::types::SplitState;

// ---- streams ----

pub(crate) fn get_stream<T: Txn>(txn: &T, name: &str) -> StoreResult<Option<StreamRow>> {
    live_stream(txn, name)
}

/// By id, including retired streams.
pub(crate) fn get_stream_by_id<T: Txn>(txn: &T, id: i64) -> StoreResult<Option<StreamRow>> {
    if id < 0 {
        return Ok(None);
    }
    txn.get(STREAMS, &k_id(id as u64))
}

/// Live streams ordered by name.
pub(crate) fn list_streams<T: Txn>(txn: &T) -> StoreResult<Vec<StreamRow>> {
    let mut ids = Vec::new();
    txn.scan(STREAMS_BY_NAME, Bound::Unbounded, Bound::Unbounded, &mut |_, v| {
        ids.push(KeyReader::new(v).u64()?);
        Ok(true)
    })?;
    let mut out = Vec::with_capacity(ids.len());
    for id in ids {
        if let Some(row) = txn.get(STREAMS, &k_id(id))? {
            out.push(row);
        }
    }
    Ok(out)
}

/// Every stream row, live or retired, ordered by id.
fn all_streams<T: Txn>(txn: &T) -> StoreResult<Vec<StreamRow>> {
    let mut out = Vec::new();
    txn.scan(STREAMS, Bound::Unbounded, Bound::Unbounded, &mut |_, v| {
        out.push(decode(v)?);
        Ok(true)
    })?;
    Ok(out)
}

/// (stream, published split count, docs, bytes) for live streams by name.
pub(crate) fn stream_stats_rows<T: Txn>(txn: &T) -> StoreResult<Vec<(StreamRow, u64, i64, i64)>> {
    let mut out = Vec::new();
    for row in list_streams(txn)? {
        let s = stream_stats(txn, row.id)?;
        out.push((row, s.published_splits, s.published_docs, s.published_bytes));
    }
    Ok(out)
}

pub(crate) fn stream_max_seq<T: Txn>(txn: &T, stream: i64) -> StoreResult<Option<i64>> {
    if stream < 0 {
        return Ok(None);
    }
    Ok(stream_stats(txn, stream as u64)?.max_seq)
}

// ---- splits ----

fn load_split<T: Txn>(txn: &T, id: u64) -> StoreResult<Option<SplitRow>> {
    txn.get(SPLITS, &k_id(id))
}

/// Published splits of a stream overlapping `[start, end]`, by time_start.
pub(crate) fn splits_for_query<T: Txn>(
    txn: &T,
    stream: i64,
    start: Option<i64>,
    end: Option<i64>,
    limit: usize,
) -> StoreResult<Vec<SplitRow>> {
    if stream < 0 || limit == 0 {
        return Ok(Vec::new());
    }
    let start = start.unwrap_or(i64::MIN);
    let end = end.unwrap_or(i64::MAX);
    let prefix = KeyBuf::new()
        .u64(stream as u64)
        .u8(state_code(SplitState::Published))
        .into_vec();
    // time_start <= end: an exclusive upper bound just past `end`.
    let hi = match end.checked_add(1) {
        Some(next) => Some(
            KeyBuf::new()
                .u64(stream as u64)
                .u8(state_code(SplitState::Published))
                .i64(next)
                .into_vec(),
        ),
        None => prefix_end(&prefix),
    };
    let hi_bound = match &hi {
        Some(h) => Bound::Excluded(h.as_slice()),
        None => Bound::Unbounded,
    };
    // The index has no time_end, so filter rows; stop once `limit` match.
    collect_splits(
        txn,
        SPLITS_BY_STREAM_STATE_START,
        Bound::Included(&prefix),
        hi_bound,
        limit,
        &mut |row| row.time_end_millis >= start,
    )
}

/// Collect split rows from index keys under `prefix`, decoding each, while
/// `keep` accepts and until `limit` are collected.
fn collect_splits<T: Txn>(
    txn: &T,
    table: Table,
    lo: Bound<&[u8]>,
    hi: Bound<&[u8]>,
    limit: usize,
    keep: &mut dyn FnMut(&SplitRow) -> bool,
) -> StoreResult<Vec<SplitRow>> {
    let mut out = Vec::new();
    if limit == 0 {
        return Ok(out);
    }
    let mut err = None;
    txn.scan(table, lo, hi, &mut |k, _| {
        let id = trailing_id(k)?;
        match load_split(txn, id) {
            Ok(Some(row)) => {
                if keep(&row) {
                    out.push(row);
                }
            }
            Ok(None) => {}
            Err(e) => {
                err = Some(e);
                return Ok(false);
            }
        }
        Ok(out.len() < limit)
    })?;
    match err {
        Some(e) => Err(e),
        None => Ok(out),
    }
}

fn prefix_bounds(p: &[u8]) -> (Bound<&[u8]>, Option<Vec<u8>>) {
    (Bound::Included(p), prefix_end(p))
}

fn hi_of(end: &Option<Vec<u8>>) -> Bound<&[u8]> {
    match end {
        Some(e) => Bound::Excluded(e.as_slice()),
        None => Bound::Unbounded,
    }
}

pub(crate) fn splits_without_dynamic_fields<T: Txn>(txn: &T, limit: usize) -> StoreResult<Vec<SplitRow>> {
    collect_splits(txn, SPLITS_MISSING_DYN, Bound::Unbounded, Bound::Unbounded, limit, &mut |_| true)
}

/// Union of published splits' unmapped fields: path -> sorted value types.
pub(crate) fn stream_dynamic_fields<T: Txn>(
    txn: &T,
    stream: i64,
) -> StoreResult<BTreeMap<String, Vec<String>>> {
    let mut acc: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    if stream >= 0 {
        let p = KeyBuf::new()
            .u64(stream as u64)
            .u8(state_code(SplitState::Published))
            .into_vec();
        let (lo, end) = prefix_bounds(&p);
        collect_splits(txn, SPLITS_BY_STREAM_STATE_START, lo, hi_of(&end), usize::MAX, &mut |row| {
            if let Some(serde_json::Value::Object(fields)) = &row.dynamic_fields {
                for (path, types) in fields {
                    if let serde_json::Value::Array(types) = types {
                        let set = acc.entry(path.clone()).or_default();
                        for t in types.iter().filter_map(|t| t.as_str()) {
                            set.insert(t.to_string());
                        }
                    }
                }
            }
            false
        })?;
    }
    Ok(acc
        .into_iter()
        .map(|(k, v)| (k, v.into_iter().collect()))
        .collect())
}

/// Published splits built under a layout older than `version`, newest
/// data (time_end) first.
pub(crate) fn splits_below_schema_version<T: Txn>(
    txn: &T,
    version: i32,
    limit: usize,
) -> StoreResult<Vec<SplitRow>> {
    let mut all: Vec<SplitRow> = Vec::new();
    let stop = KeyBuf::new().i64(version as i64).into_vec();
    let mut cursor: Option<Vec<u8>> = None;
    loop {
        // Find the next schema version present below `version`.
        let mut found: Option<i64> = None;
        let lo = match &cursor {
            Some(c) => Bound::Included(c.as_slice()),
            None => Bound::Unbounded,
        };
        txn.scan(SPLITS_PUBLISHED_BY_SCHEMA, lo, Bound::Excluded(&stop), &mut |k, _| {
            found = Some(KeyReader::new(k).i64()?);
            Ok(false)
        })?;
        let Some(v) = found else { break };
        let p = KeyBuf::new().i64(v).into_vec();
        let (lo, end) = prefix_bounds(&p);
        all.extend(collect_splits(txn, SPLITS_PUBLISHED_BY_SCHEMA, lo, hi_of(&end), limit, &mut |_| true)?);
        match end {
            Some(e) => cursor = Some(e),
            None => break,
        }
    }
    all.sort_by(|a, b| b.time_end_millis.cmp(&a.time_end_millis).then(a.id.cmp(&b.id)));
    all.truncate(limit);
    Ok(all)
}

/// Per-stream window of published splits under `max_size`, oldest first.
pub(crate) fn small_published_splits<T: Txn>(
    txn: &T,
    max_size: i64,
    per_stream_limit: usize,
) -> StoreResult<Vec<SplitRow>> {
    let mut out = Vec::new();
    for stream in all_streams(txn)? {
        let p = KeyBuf::new()
            .u64(stream.id)
            .u8(state_code(SplitState::Published))
            .into_vec();
        let (lo, end) = prefix_bounds(&p);
        out.extend(collect_splits(
            txn,
            SPLITS_BY_STREAM_STATE_START,
            lo,
            hi_of(&end),
            per_stream_limit,
            &mut |row| row.size_bytes < max_size,
        )?);
    }
    Ok(out)
}

/// Published splits past their stream's retention window.
pub(crate) fn expired_splits<T: Txn>(txn: &T, now: i64, limit: usize) -> StoreResult<Vec<String>> {
    let mut out = Vec::new();
    for stream in all_streams(txn)? {
        let Some(hours) = stream.retention_hours else { continue };
        if out.len() >= limit {
            break;
        }
        let cutoff = now.saturating_sub(i64::from(hours) * 3_600_000);
        let lo = KeyBuf::new()
            .u64(stream.id)
            .u8(state_code(SplitState::Published))
            .into_vec();
        // time_end < cutoff implies time_start < cutoff.
        let hi = KeyBuf::new()
            .u64(stream.id)
            .u8(state_code(SplitState::Published))
            .i64(cutoff)
            .into_vec();
        let rows = collect_splits(
            txn,
            SPLITS_BY_STREAM_STATE_START,
            Bound::Included(&lo),
            Bound::Excluded(&hi),
            limit - out.len(),
            &mut |row| row.time_end_millis < cutoff,
        )?;
        out.extend(rows.into_iter().map(|r| r.split_id));
    }
    Ok(out)
}

/// Splits in `state` whose `by` timestamp (created or updated) is before
/// `before`, oldest first.
fn splits_aged<T: Txn>(
    txn: &T,
    table: Table,
    state: SplitState,
    before: i64,
    limit: usize,
) -> StoreResult<Vec<SplitRow>> {
    let lo = KeyBuf::new().u8(state_code(state)).into_vec();
    let hi = KeyBuf::new().u8(state_code(state)).i64(before).into_vec();
    collect_splits(txn, table, Bound::Included(&lo), Bound::Excluded(&hi), limit, &mut |_| true)
}

pub(crate) fn stale_staged_splits<T: Txn>(
    txn: &T,
    now: i64,
    older_than_ms: i64,
    limit: usize,
) -> StoreResult<Vec<SplitRow>> {
    splits_aged(
        txn,
        SPLITS_BY_STATE_CREATED,
        SplitState::Staged,
        now.saturating_sub(older_than_ms),
        limit,
    )
}

pub(crate) fn gc_candidates<T: Txn>(
    txn: &T,
    now: i64,
    grace_ms: i64,
    limit: usize,
) -> StoreResult<Vec<SplitRow>> {
    splits_aged(
        txn,
        SPLITS_BY_STATE_UPDATED,
        SplitState::MarkedForDelete,
        now.saturating_sub(grace_ms),
        limit,
    )
}

/// Published id-carrying splits of a stream not yet compacted through
/// `through_seq`, by (applied, time_start).
pub(crate) fn splits_needing_compaction<T: Txn>(
    txn: &T,
    stream: i64,
    through_seq: i64,
    limit: usize,
) -> StoreResult<Vec<SplitRow>> {
    if stream < 0 {
        return Ok(Vec::new());
    }
    let lo = KeyBuf::new().u64(stream as u64).into_vec();
    let hi = KeyBuf::new().u64(stream as u64).i64(through_seq).into_vec();
    collect_splits(
        txn,
        SPLITS_BY_STREAM_APPLIED,
        Bound::Included(&lo),
        Bound::Excluded(&hi),
        limit,
        &mut |row| row.state == SplitState::Published,
    )
}

// ---- tombstones ----

pub(crate) fn tombstone_bounds<T: Txn>(
    txn: &T,
    pairs: &[(i64, String)],
) -> StoreResult<Vec<(i64, String, i64)>> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for (stream, doc) in pairs {
        if *stream < 0 || !seen.insert((*stream, doc.as_str())) {
            continue;
        }
        if let Some(row) = txn.get::<TombstoneRow>(TOMBSTONES, &k_tombstone(*stream as u64, doc))? {
            out.push((*stream, doc.clone(), row.before_seq));
        }
    }
    Ok(out)
}

/// (seq, doc_id, before_seq) with seq > after_seq, ascending.
pub(crate) fn tombstones_since<T: Txn>(
    txn: &T,
    stream: i64,
    after_seq: i64,
    limit: usize,
) -> StoreResult<Vec<(i64, String, i64)>> {
    if stream < 0 || limit == 0 {
        return Ok(Vec::new());
    }
    let p = KeyBuf::new().u64(stream as u64).into_vec();
    let end = prefix_end(&p);
    let lo = match after_seq.checked_add(1) {
        Some(next) => KeyBuf::new().u64(stream as u64).i64(next).into_vec(),
        None => return Ok(Vec::new()),
    };
    let mut hits = Vec::new();
    txn.scan(TOMBSTONES_BY_SEQ, Bound::Included(&lo), hi_of(&end), &mut |k, v| {
        let mut r = KeyReader::new(k);
        r.u64()?;
        hits.push((r.i64()?, String::from_utf8_lossy(v).into_owned()));
        Ok(hits.len() < limit)
    })?;
    let mut out = Vec::with_capacity(hits.len());
    for (seq, doc) in hits {
        if let Some(row) = txn.get::<TombstoneRow>(TOMBSTONES, &k_tombstone(stream as u64, &doc))? {
            out.push((seq, doc, row.before_seq));
        }
    }
    Ok(out)
}

/// (stream, count, oldest created ms, max seq) for document-mode streams
/// with tombstones, oldest first.
pub(crate) fn tombstone_stats<T: Txn>(txn: &T) -> StoreResult<Vec<(i64, u64, i64, i64)>> {
    let mut out = Vec::new();
    for stream in all_streams(txn)? {
        if stream.mode != "document" {
            continue;
        }
        let s = stream_stats(txn, stream.id)?;
        if s.tombstones == 0 {
            continue;
        }
        let mut oldest = None;
        let p = KeyBuf::new().u64(stream.id).into_vec();
        txn.scan_prefix(TOMBSTONES_BY_STREAM_CREATED, &p, &mut |k, _| {
            let mut r = KeyReader::new(k);
            r.u64()?;
            oldest = Some(r.i64()?);
            Ok(false)
        })?;
        out.push((stream.id as i64, s.tombstones, oldest.unwrap_or(0), s.tombstone_max_seq));
    }
    out.sort_by_key(|(_, _, oldest, _)| *oldest);
    Ok(out)
}

// ---- nodes & placement ----

/// The durable node registry, by id.
pub(crate) fn nodes<T: Txn>(txn: &T) -> StoreResult<Vec<NodeRow>> {
    let mut out = Vec::new();
    txn.scan(NODES, Bound::Unbounded, Bound::Unbounded, &mut |_, v| {
        out.push(decode(v)?);
        Ok(true)
    })?;
    Ok(out)
}

pub(crate) fn holders<T: Txn>(txn: &T, key: &str) -> StoreResult<Vec<(String, LocationRow)>> {
    holders_of(txn, key)
}

pub(crate) fn other_holders_exist<T: Txn>(txn: &T, key: &str, node: &str) -> StoreResult<bool> {
    Ok(holders_of(txn, key)?.iter().any(|(n, _)| n != node))
}

pub(crate) fn object_known<T: Txn>(txn: &T, key: &str) -> StoreResult<bool> {
    if txn.exists(KEY_SUMMARY, &k_str(key))? {
        return Ok(true);
    }
    split_references_key(txn, key)
}

fn split_references_key<T: Txn>(txn: &T, key: &str) -> StoreResult<bool> {
    txn.any_with_prefix(SPLITS_BY_STORAGE_KEY, &KeyBuf::new().str(key).into_vec())
}

/// Keys with placement rows but no split row, newest row older than
/// `now - min_age_ms`, by key.
pub(crate) fn stray_object_keys<T: Txn>(
    txn: &T,
    now: i64,
    min_age_ms: i64,
    limit: usize,
) -> StoreResult<Vec<String>> {
    let cutoff = now.saturating_sub(min_age_ms);
    let mut candidates = Vec::new();
    txn.scan(KEY_SUMMARY, Bound::Unbounded, Bound::Unbounded, &mut |k, v| {
        let s: KeySummaryRow = decode(v)?;
        if s.newest_ms < cutoff {
            candidates.push(KeyReader::new(k).str()?);
        }
        Ok(true)
    })?;
    let mut out = Vec::new();
    for key in candidates {
        if !split_references_key(txn, &key)? {
            out.push(key);
            if out.len() >= limit {
                break;
            }
        }
    }
    Ok(out)
}

/// Keys on `node`, oldest row first.
pub(crate) fn locations_on_node<T: Txn>(txn: &T, node: &str, limit: usize) -> StoreResult<Vec<String>> {
    let mut out = Vec::new();
    if limit == 0 {
        return Ok(out);
    }
    let p = KeyBuf::new().str(node).into_vec();
    txn.scan_prefix(LOCATIONS_BY_NODE_CREATED, &p, &mut |k, _| {
        let mut r = KeyReader::new(k);
        r.str()?;
        r.i64()?;
        out.push(r.str()?);
        Ok(out.len() < limit)
    })?;
    Ok(out)
}

/// Keys on `node` after `after_key` whose row is older than
/// `now - min_age_ms`, by key (keyset pagination).
pub(crate) fn stale_locations_on_node<T: Txn>(
    txn: &T,
    node: &str,
    now: i64,
    min_age_ms: i64,
    after_key: &str,
    limit: usize,
) -> StoreResult<Vec<String>> {
    let cutoff = now.saturating_sub(min_age_ms);
    let p = KeyBuf::new().str(node).into_vec();
    let end = prefix_end(&p);
    // Strictly after `after_key`: start just past its full encoding.
    let after = KeyBuf::new().str(node).str(after_key).into_vec();
    let lo = if after_key.is_empty() {
        Bound::Included(p.as_slice())
    } else {
        Bound::Excluded(after.as_slice())
    };
    let mut keys = Vec::new();
    let mut err = None;
    txn.scan(LOCATIONS_BY_NODE, lo, hi_of(&end), &mut |k, _| {
        let mut r = KeyReader::new(k);
        r.str()?;
        let key = r.str()?;
        match txn.get::<LocationRow>(LOCATIONS, &super::index::k_location(&key, node)) {
            Ok(Some(row)) if row.created_ms < cutoff => keys.push(key),
            Ok(_) => {}
            Err(e) => {
                err = Some(e);
                return Ok(false);
            }
        }
        Ok(keys.len() < limit)
    })?;
    match err {
        Some(e) => Err(e),
        None => Ok(keys),
    }
}

pub(crate) fn node_held_bytes<T: Txn>(txn: &T) -> StoreResult<HashMap<String, i64>> {
    let mut out = HashMap::new();
    txn.scan(NODE_BYTES, Bound::Unbounded, Bound::Unbounded, &mut |k, v| {
        let bytes = v.try_into().map(u64::from_be_bytes).unwrap_or(0);
        out.insert(KeyReader::new(k).str()?, bytes as i64);
        Ok(true)
    })?;
    Ok(out)
}

pub(crate) fn object_size<T: Txn>(txn: &T, key: &str) -> StoreResult<Option<i64>> {
    Ok(holders_of(txn, key)?.iter().map(|(_, r)| r.size_bytes).max())
}

/// Distinct placement keys starting with `prefix`, sorted.
pub(crate) fn object_keys_with_prefix<T: Txn>(txn: &T, prefix: &str) -> StoreResult<Vec<String>> {
    let p = KeyBuf::new().str_prefix(prefix).into_vec();
    let mut out = Vec::new();
    txn.scan_prefix(KEY_SUMMARY, &p, &mut |k, _| {
        out.push(KeyReader::new(k).str()?);
        Ok(true)
    })?;
    Ok(out)
}

/// Distinct node ids that hold any placement row.
fn nodes_with_locations<T: Txn>(txn: &T) -> StoreResult<Vec<String>> {
    let mut out = Vec::new();
    let mut lo: Option<Vec<u8>> = None;
    loop {
        let mut next = None;
        let lo_b = match &lo {
            Some(l) => Bound::Included(l.as_slice()),
            None => Bound::Unbounded,
        };
        txn.scan(LOCATIONS_BY_NODE, lo_b, Bound::Unbounded, &mut |k, _| {
            next = Some(KeyReader::new(k).str()?);
            Ok(false)
        })?;
        let Some(node) = next else { break };
        match prefix_end(&KeyBuf::new().str(&node).into_vec()) {
            Some(end) => lo = Some(end),
            None => {
                out.push(node);
                break;
            }
        }
        out.push(node);
    }
    Ok(out)
}

/// Keys with fewer than `rf` copies on `live` nodes, whose newest row is
/// older than `now - min_age_ms`; most endangered first, then by key.
pub(crate) fn under_replicated_keys<T: Txn>(
    txn: &T,
    rf: u64,
    live: &HashSet<String>,
    now: i64,
    min_age_ms: i64,
    limit: usize,
) -> StoreResult<Vec<(String, u64)>> {
    let cutoff = now.saturating_sub(min_age_ms);
    let mut candidates: BTreeSet<String> = BTreeSet::new();
    // Keys with too few holders of any liveness.
    let hi = KeyBuf::new().u64(rf).into_vec();
    txn.scan(KEYS_BY_HOLDERS, Bound::Unbounded, Bound::Excluded(&hi), &mut |k, _| {
        let mut r = KeyReader::new(k);
        r.u64()?;
        candidates.insert(r.str()?);
        Ok(true)
    })?;
    // Keys held by a node that is not live.
    for node in nodes_with_locations(txn)? {
        if live.contains(&node) {
            continue;
        }
        let p = KeyBuf::new().str(&node).into_vec();
        txn.scan_prefix(LOCATIONS_BY_NODE, &p, &mut |k, _| {
            let mut r = KeyReader::new(k);
            r.str()?;
            candidates.insert(r.str()?);
            Ok(true)
        })?;
    }
    let mut out = Vec::new();
    for key in candidates {
        let Some(summary) = txn.get::<KeySummaryRow>(KEY_SUMMARY, &k_str(&key))? else {
            continue;
        };
        if summary.newest_ms >= cutoff {
            continue;
        }
        let live_holders = holders_of(txn, &key)?
            .iter()
            .filter(|(n, _)| live.contains(n))
            .count() as u64;
        if live_holders < rf {
            out.push((key, live_holders));
        }
    }
    out.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
    out.truncate(limit);
    Ok(out)
}

// ---- auth ----

pub(crate) fn count_users<T: Txn>(txn: &T) -> StoreResult<u64> {
    let mut n = 0;
    txn.scan(USERS, Bound::Unbounded, Bound::Unbounded, &mut |_, _| {
        n += 1;
        Ok(true)
    })?;
    Ok(n)
}

pub(crate) fn get_user<T: Txn>(txn: &T, username: &str) -> StoreResult<Option<UserRow>> {
    user_by_name(txn, username)
}

fn by_name_index<T: Txn, R: serde::de::DeserializeOwned>(
    txn: &T,
    index: Table,
    rows: Table,
) -> StoreResult<Vec<R>> {
    let mut ids = Vec::new();
    txn.scan(index, Bound::Unbounded, Bound::Unbounded, &mut |_, v| {
        ids.push(KeyReader::new(v).u64()?);
        Ok(true)
    })?;
    let mut out = Vec::with_capacity(ids.len());
    for id in ids {
        if let Some(row) = txn.get(rows, &k_id(id))? {
            out.push(row);
        }
    }
    Ok(out)
}

pub(crate) fn list_users<T: Txn>(txn: &T) -> StoreResult<Vec<UserRow>> {
    by_name_index(txn, USERS_BY_NAME, USERS)
}

pub(crate) fn session_user<T: Txn>(txn: &T, token_hash: &str, now: i64) -> StoreResult<Option<UserRow>> {
    let Some(s) = txn.get::<SessionRow>(SESSIONS, &k_str(token_hash))? else {
        return Ok(None);
    };
    if s.expires_ms <= now {
        return Ok(None);
    }
    txn.get(USERS, &k_id(s.user_id))
}

pub(crate) fn api_key_by_hash<T: Txn>(txn: &T, key_hash: &str) -> StoreResult<Option<ApiKeyRow>> {
    let Some(raw) = txn.get_raw(API_KEYS_BY_HASH, &k_str(key_hash))? else {
        return Ok(None);
    };
    txn.get(API_KEYS, &k_id(KeyReader::new(&raw).u64()?))
}

pub(crate) fn list_api_keys<T: Txn>(txn: &T) -> StoreResult<Vec<ApiKeyRow>> {
    by_name_index(txn, API_KEYS_BY_NAME, API_KEYS)
}

// ---- alerts, rules, scrolls ----

pub(crate) fn list_alerts<T: Txn>(txn: &T) -> StoreResult<Vec<AlertRow>> {
    by_name_index(txn, ALERTS_BY_NAME, ALERTS)
}

pub(crate) fn due_alerts<T: Txn>(txn: &T, now: i64) -> StoreResult<Vec<AlertRow>> {
    Ok(list_alerts(txn)?
        .into_iter()
        .filter(|a| {
            a.enabled
                && a.last_run_ms
                    .is_none_or(|last| last.saturating_add(a.interval_secs.saturating_mul(1000)) < now)
        })
        .collect())
}

pub(crate) fn list_routing_rules<T: Txn>(txn: &T) -> StoreResult<Vec<RoutingRuleRow>> {
    let mut out = Vec::new();
    txn.scan(RULES, Bound::Unbounded, Bound::Unbounded, &mut |_, v| {
        out.push(decode(v)?);
        Ok(true)
    })?;
    Ok(out)
}

pub(crate) fn get_scroll<T: Txn>(txn: &T, id: &str, now: i64) -> StoreResult<Option<ScrollRow>> {
    Ok(txn
        .get::<ScrollRow>(SCROLLS, &k_str(id))?
        .filter(|s| s.expires_ms > now))
}

/// Live scroll contexts' (id, stream).
pub(crate) fn list_scrolls<T: Txn>(txn: &T, now: i64) -> StoreResult<Vec<(String, String)>> {
    let mut out = Vec::new();
    txn.scan(SCROLLS, Bound::Unbounded, Bound::Unbounded, &mut |k, v| {
        let row: ScrollRow = decode(v)?;
        if row.expires_ms > now {
            out.push((KeyReader::new(k).str()?, row.stream));
        }
        Ok(true)
    })?;
    Ok(out)
}
