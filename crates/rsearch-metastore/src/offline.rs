//! Offline operations on a stopped node's metastore directory
//! (`<data_dir>/meta`): inspection (`dump`, `get`) and disaster recovery
//! (`force_new_cluster`, `restore`).
//!
//! Both recovery paths leave a replica that, on the next start, forms a
//! brand-new single-voter cluster (new cluster id) holding the recovered
//! state. Every other node must then wipe its `meta/` directory and rejoin
//! through `cluster.seed_nodes`; the new cluster id makes a node that was
//! not wiped refuse to mix the two histories.

use std::io::Write;
use std::path::Path;

use crate::error::{MetastoreError, MetastoreResult};
use crate::state::keys::KeyBuf;
use crate::state::rows::{FORMAT_VERSION, decode};
use crate::state::store::StateStore;
use crate::state::tables::{ALL, META};
use crate::state::txn::{Txn, TxnMut};

/// Marker file: form a fresh single-voter cluster on the next start.
pub(crate) const FORCE_BOOTSTRAP: &str = "force_bootstrap";

fn state_path(meta_dir: &Path) -> std::path::PathBuf {
    meta_dir.join("state.redb")
}

fn render_key(k: &[u8]) -> String {
    let mut out = String::new();
    for &b in k {
        if (0x20..0x7f).contains(&b) && b != b'\\' {
            out.push(b as char);
        } else {
            out.push_str(&format!("\\x{b:02x}"));
        }
    }
    out
}

fn render_value(v: &[u8]) -> serde_json::Value {
    if v.is_empty() {
        return serde_json::Value::Null;
    }
    if v[0] == FORMAT_VERSION
        && let Ok(json) = decode::<serde_json::Value>(v)
    {
        return json;
    }
    if let Ok(json) = serde_json::from_slice::<serde_json::Value>(v) {
        return json;
    }
    if v.len() == 8 {
        return serde_json::json!(u64::from_be_bytes(v.try_into().unwrap_or([0; 8])));
    }
    serde_json::Value::String(render_key(v))
}

/// One row of a dump.
#[derive(Debug, Clone, serde::Serialize)]
pub struct DumpRow {
    /// Table name.
    pub table: String,
    /// Encoded key, rendered printable (`\xNN` for other bytes).
    pub key: String,
    /// Decoded value.
    pub value: serde_json::Value,
}

pub(crate) fn dump_rows<T: Txn>(txn: &T, table: Option<&str>) -> MetastoreResult<Vec<DumpRow>> {
    let mut rows = Vec::new();
    for t in ALL {
        let name = redb::TableHandle::name(t).to_string();
        if table.is_some_and(|want| want != name) {
            continue;
        }
        txn.scan(*t, std::ops::Bound::Unbounded, std::ops::Bound::Unbounded, &mut |k, v| {
            rows.push(DumpRow {
                table: name.clone(),
                key: render_key(k),
                value: render_value(v),
            });
            Ok(true)
        })?;
    }
    if let Some(want) = table
        && !ALL.iter().any(|t| redb::TableHandle::name(t) == want)
    {
        return Err(MetastoreError::Invalid(format!("no table named '{want}'")));
    }
    Ok(rows)
}

pub(crate) fn get_row<T: Txn>(txn: &T, table: &str, key: &str) -> MetastoreResult<Option<serde_json::Value>> {
    let t = ALL
        .iter()
        .find(|t| redb::TableHandle::name(*t) == table)
        .ok_or_else(|| MetastoreError::Invalid(format!("no table named '{table}'")))?;
    let encoded = encode_lookup_key(table, key)?;
    Ok(txn.get_raw(*t, &encoded)?.map(|v| render_value(&v)))
}

/// Tables keyed by a numeric id.
const ID_TABLES: &[&str] = &[
    "streams",
    "stream_stats",
    "splits",
    "users",
    "api_keys",
    "alerts",
    "routing_rules",
];

/// Encode a lookup key: `meta` keys are raw bytes, id-keyed tables take a
/// number, other tables a name. `str:` / `id:` / `raw:` prefixes override
/// (e.g. `str:2024` for a stream literally named 2024).
fn encode_lookup_key(table: &str, key: &str) -> MetastoreResult<Vec<u8>> {
    let as_id = |k: &str| {
        k.parse::<u64>()
            .map(|id| KeyBuf::new().u64(id).into_vec())
            .map_err(|_| MetastoreError::Invalid(format!("'{k}' is not a numeric id")))
    };
    if let Some(k) = key.strip_prefix("str:") {
        return Ok(KeyBuf::new().str(k).into_vec());
    }
    if let Some(k) = key.strip_prefix("id:") {
        return as_id(k);
    }
    if let Some(k) = key.strip_prefix("raw:") {
        return Ok(k.as_bytes().to_vec());
    }
    if table == "meta" {
        return Ok(key.as_bytes().to_vec());
    }
    if ID_TABLES.contains(&table) {
        return as_id(key);
    }
    Ok(KeyBuf::new().str(key).into_vec())
}

/// Write every row (or one table's) as JSON lines. Returns rows written.
pub fn dump(meta_dir: &Path, table: Option<&str>, out: &mut dyn Write) -> MetastoreResult<u64> {
    let store = StateStore::open(&state_path(meta_dir))?;
    let rows = store.read(|t| Ok(dump_rows(t, table)))??;
    for row in &rows {
        serde_json::to_writer(&mut *out, row).map_err(|e| MetastoreError::Storage(e.to_string()))?;
        out.write_all(b"\n")?;
    }
    Ok(rows.len() as u64)
}

/// One row by table and key (a number for id-keyed tables, else a name).
pub fn get(meta_dir: &Path, table: &str, key: &str) -> MetastoreResult<Option<serde_json::Value>> {
    let store = StateStore::open(&state_path(meta_dir))?;
    store.read(|t| Ok(get_row(t, table, key)))?
}

/// Strip Raft bookkeeping from the state and arrange a fresh one-voter
/// bootstrap on the next start.
fn reset_raft(meta_dir: &Path, store: &StateStore, safe_mode: bool) -> MetastoreResult<()> {
    store.write(|txn| {
        txn.del(META, b"raft/applied")?;
        txn.del(META, b"raft/membership")?;
        if safe_mode {
            txn.put_raw(META, crate::state::apply_cluster::KEY_SAFE_MODE, b"1")?;
        }
        Ok(())
    })?;
    for f in ["raft.redb", "cluster_uuid"] {
        match std::fs::remove_file(meta_dir.join(f)) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
    }
    match std::fs::remove_dir_all(meta_dir.join("snapshots")) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    std::fs::write(meta_dir.join(FORCE_BOOTSTRAP), b"1")?;
    Ok(())
}

/// Quorum lost but this voter survived: make it the only voter of a new
/// cluster on its next start. Every entry in its log beyond what it had
/// applied is applied first — entries the old leader may have committed
/// (and acknowledged) before this node learned so. That can include
/// entries that never committed; keeping them is the safe side, as etcd's
/// force-new-cluster does. The node starts in safe mode so nothing
/// referenced only by lost entries is swept before an operator checks.
/// Prefer this over [`restore`].
pub fn force_new_cluster(meta_dir: &Path) -> MetastoreResult<()> {
    if !state_path(meta_dir).exists() {
        return Err(MetastoreError::Config(format!(
            "{} has no metastore state",
            meta_dir.display()
        )));
    }
    // Opening takes redb's exclusive lock: this fails while the node runs.
    let store = StateStore::open(&state_path(meta_dir))?;
    let applied = store.read(|t| crate::raft::state_machine::applied_state(t))?.0;
    let log = meta_dir.join("raft.redb");
    if log.exists() {
        let entries =
            crate::raft::log_store::read_entries_after(&log, applied.as_ref().map(|a| a.index))?;
        if !entries.is_empty() {
            store.write(|txn| {
                for entry in &entries {
                    if let openraft::EntryPayload::Normal(req) = &entry.payload {
                        crate::state::apply::apply_request(txn, req, entry.log_id.leader_id.term)?;
                    }
                }
                Ok(())
            })?;
        }
    }
    reset_raft(meta_dir, &store, true)
}

/// Every voter's disk is lost: rebuild the state from a backup snapshot
/// (`meta-backup/*.snap`). The node starts a new cluster in **safe mode**:
/// GC, retention, merges and orphan sweeps stay off while the leader
/// re-registers split files newer than the backup, until an operator
/// clears safe mode.
///
/// The backup is fully loaded and checked in a scratch directory first; an
/// existing `meta_dir` is replaced only with `replace`, only after that
/// succeeds, and only if no running node holds it.
pub fn restore(meta_dir: &Path, snapshot: &Path, replace: bool) -> MetastoreResult<()> {
    let scratch = meta_dir.with_extension("restoring");
    match std::fs::remove_dir_all(&scratch) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    std::fs::create_dir_all(&scratch)?;
    let loaded = (|| -> MetastoreResult<()> {
        let store = StateStore::open(&state_path(&scratch))?;
        store.import(snapshot)?;
        Ok(())
    })();
    if let Err(e) = loaded {
        let _ = std::fs::remove_dir_all(&scratch);
        return Err(e);
    }
    if state_path(meta_dir).exists() {
        if !replace {
            let _ = std::fs::remove_dir_all(&scratch);
            return Err(MetastoreError::Config(format!(
                "{} already has metastore state; pass --yes to replace it",
                meta_dir.display()
            )));
        }
        // Fails while a node has the replica open.
        drop(StateStore::open(&state_path(meta_dir)).map_err(|e| {
            MetastoreError::Config(format!("{} is in use (stop the node first): {e}", meta_dir.display()))
        })?);
        std::fs::remove_dir_all(meta_dir)?;
    }
    if let Some(parent) = meta_dir.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::rename(&scratch, meta_dir)?;
    let store = StateStore::open(&state_path(meta_dir))?;
    reset_raft(meta_dir, &store, true)
}
