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
    // Ids are u64 keys; everything else is a string key.
    let encoded = match key.parse::<u64>() {
        Ok(id) => KeyBuf::new().u64(id).into_vec(),
        Err(_) => KeyBuf::new().str(key).into_vec(),
    };
    Ok(txn.get_raw(*t, &encoded)?.map(|v| render_value(&v)))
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

/// Quorum lost but this voter survived: keep every entry it applied and
/// make it the only voter of a new cluster on its next start. Prefer this
/// over [`restore`] — it loses nothing this node had applied.
pub fn force_new_cluster(meta_dir: &Path) -> MetastoreResult<()> {
    if !state_path(meta_dir).exists() {
        return Err(MetastoreError::Config(format!(
            "{} has no metastore state",
            meta_dir.display()
        )));
    }
    let store = StateStore::open(&state_path(meta_dir))?;
    reset_raft(meta_dir, &store, false)
}

/// Every voter's disk is lost: rebuild the state from a backup snapshot
/// (`meta-backup/*.snap`). The node starts a new cluster in **safe mode**:
/// GC, retention, merges and orphan sweeps stay off while the leader
/// re-registers split files newer than the backup, until it finishes or
/// an operator clears safe mode.
pub fn restore(meta_dir: &Path, snapshot: &Path) -> MetastoreResult<()> {
    std::fs::create_dir_all(meta_dir)?;
    let store = StateStore::open(&state_path(meta_dir))?;
    store.import(snapshot)?;
    reset_raft(meta_dir, &store, true)
}
