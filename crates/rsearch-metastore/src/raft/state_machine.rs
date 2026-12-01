//! openraft state-machine adapter over [`StateStore`]: applies committed
//! entries (fencing control-plane commands by term), and builds and
//! installs snapshot files.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use futures::{Stream, TryStreamExt};
use openraft::storage::{EntryResponder, RaftStateMachine};
use openraft::{EntryPayload, OptionalSend, RaftSnapshotBuilder};

use super::types::{LogId, SnapshotMeta, StoredMembership, TypeConfig};
use crate::state::apply::apply_request;
use crate::state::command::{Command, Reply};
use crate::state::store::StateStore;
use crate::state::tables::META;
use crate::state::txn::{StoreError, Txn, TxnMut};

const KEY_APPLIED: &[u8] = b"raft/applied";
const KEY_MEMBERSHIP: &[u8] = b"raft/membership";

/// A snapshot file on local disk (the openraft `SnapshotData`).
#[derive(Debug)]
pub(crate) struct SnapshotFile {
    pub(crate) path: PathBuf,
}

fn io_err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

fn json_err(e: serde_json::Error) -> StoreError {
    StoreError::Io(io_err(e))
}

/// Applied log id and membership, read from (and written with) the state.
pub(crate) fn applied_state<T: Txn>(txn: &T) -> Result<(Option<LogId>, StoredMembership), StoreError> {
    let applied = match txn.get_raw(META, KEY_APPLIED)? {
        Some(v) => serde_json::from_slice(&v).map_err(json_err)?,
        None => None,
    };
    let membership = match txn.get_raw(META, KEY_MEMBERSHIP)? {
        Some(v) => serde_json::from_slice(&v).map_err(json_err)?,
        None => StoredMembership::default(),
    };
    Ok((applied, membership))
}

#[derive(Clone)]
pub(crate) struct StateMachine {
    store: StateStore,
    snap_dir: PathBuf,
    /// Serializes snapshot builds and installs.
    snap_lock: Arc<Mutex<()>>,
}

impl StateMachine {
    pub(crate) fn new(store: StateStore, snap_dir: &Path) -> io::Result<Self> {
        std::fs::create_dir_all(snap_dir)?;
        Ok(Self {
            store,
            snap_dir: snap_dir.to_path_buf(),
            snap_lock: Arc::new(Mutex::new(())),
        })
    }

    fn pointer(&self) -> PathBuf {
        self.snap_dir.join("current")
    }

    fn paths_for(&self, id: &str) -> (PathBuf, PathBuf) {
        (
            self.snap_dir.join(format!("snap-{id}.snap")),
            self.snap_dir.join(format!("snap-{id}.meta.json")),
        )
    }

    /// Publish `meta` + the data file at `data` as the current snapshot.
    /// Snapshot files are immutable and named by their log id; the
    /// `current` pointer flips atomically, so a reader always gets a meta
    /// and data file of the same snapshot. The previous two snapshots are
    /// kept for transfers still reading them.
    fn set_current(&self, meta: &SnapshotMeta, data: &Path) -> io::Result<SnapshotFile> {
        let id = snapshot_id(meta);
        let (snap, meta_path) = self.paths_for(&id);
        if data != snap {
            let tmp = snap.with_extension("snap.tmp");
            std::fs::copy(data, &tmp)?;
            std::fs::File::open(&tmp)?.sync_all()?;
            std::fs::rename(&tmp, &snap)?;
        }
        write_synced(&meta_path, &serde_json::to_vec(meta).map_err(io_err)?)?;
        write_synced(&self.pointer(), id.as_bytes())?;
        std::fs::File::open(&self.snap_dir)?.sync_all()?;
        self.prune(&id)?;
        Ok(SnapshotFile { path: snap })
    }

    /// Delete snapshot files older than the two before `current`.
    fn prune(&self, current: &str) -> io::Result<()> {
        let mut ids: Vec<(u64, String)> = std::fs::read_dir(&self.snap_dir)?
            .filter_map(|e| e.ok())
            .filter_map(|e| {
                let name = e.file_name().to_string_lossy().into_owned();
                let id = name.strip_prefix("snap-")?.strip_suffix(".snap")?.to_string();
                let index = id.rsplit('-').next()?.parse().ok()?;
                Some((index, id))
            })
            .collect();
        ids.sort();
        let keep: Vec<String> = ids.iter().rev().take(3).map(|(_, id)| id.clone()).collect();
        for (_, id) in ids {
            if id != current && !keep.contains(&id) {
                let (snap, meta) = self.paths_for(&id);
                let _ = std::fs::remove_file(snap);
                let _ = std::fs::remove_file(meta);
            }
        }
        Ok(())
    }
}

fn snapshot_id(meta: &SnapshotMeta) -> String {
    match &meta.last_log_id {
        Some(l) => format!("{}-{}", l.leader_id.term, l.index),
        None => "0-0".to_string(),
    }
}

fn write_synced(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, bytes)?;
    std::fs::File::open(&tmp)?.sync_all()?;
    std::fs::rename(&tmp, path)
}

impl RaftSnapshotBuilder<TypeConfig> for StateMachine {
    type SnapshotData = SnapshotFile;

    async fn build_snapshot(
        &mut self,
    ) -> Result<openraft::alias::SnapshotOf<TypeConfig, SnapshotFile>, io::Error> {
        let this = self.clone();
        tokio::task::spawn_blocking(move || {
            let _guard = this.snap_lock.lock().unwrap_or_else(|p| p.into_inner());
            let tmp = this.snap_dir.join("building.snap");
            // One read view yields both the data and its applied position.
            let (applied, membership) = this.store.export_with(&tmp, |txn| applied_state(txn))?;
            let meta = SnapshotMeta {
                last_log_id: applied,
                last_membership: membership,
            };
            let file = this.set_current(&meta, &tmp)?;
            let _ = std::fs::remove_file(&tmp);
            Ok(openraft::Snapshot {
                meta,
                snapshot: file,
            })
        })
        .await
        .map_err(io_err)?
    }
}

impl RaftStateMachine<TypeConfig> for StateMachine {
    type SnapshotData = SnapshotFile;
    type SnapshotBuilder = Self;

    async fn applied_state(&mut self) -> Result<(Option<LogId>, StoredMembership), io::Error> {
        Ok(self.store.read(|txn| applied_state(txn))?)
    }

    async fn apply<Strm>(&mut self, entries: Strm) -> Result<(), io::Error>
    where
        Strm: Stream<Item = Result<EntryResponder<TypeConfig>, io::Error>> + Unpin + OptionalSend,
    {
        let batch: Vec<EntryResponder<TypeConfig>> = entries.try_collect().await?;
        if batch.is_empty() {
            return Ok(());
        }
        let store = self.store.clone();
        let touches = |pred: fn(&Command) -> bool| {
            batch.iter().any(|(entry, _)| matches!(&entry.payload, EntryPayload::Normal(req) if pred(&req.cmd)))
        };
        // Stream creation can add aliases (templates, PUT /{index} bodies).
        let touches_aliases = touches(|c| {
            matches!(
                c,
                Command::AliasActions { .. }
                    | Command::RetireStream { .. }
                    | Command::EnsureStream { .. }
                    | Command::CreateIndex { .. }
                    | Command::RolloverAlias { .. }
            )
        });
        let touches_templates = touches(|c| {
            matches!(
                c,
                Command::PutIndexTemplate { .. }
                    | Command::PutComponentTemplate { .. }
                    | Command::PutLegacyTemplate { .. }
                    | Command::DeleteTemplates { .. }
            )
        });
        let (batch, replies) = tokio::task::spawn_blocking(move || {
            let replies = store.write(|txn| {
                let (applied, _) = applied_state(txn)?;
                let mut replies = Vec::with_capacity(batch.len());
                for (entry, _) in &batch {
                    // Defensive: never re-apply an entry the state already holds.
                    if applied.as_ref().is_some_and(|a| entry.log_id.index <= a.index) {
                        replies.push(Reply::Unit);
                        continue;
                    }
                    let reply = match &entry.payload {
                        EntryPayload::Blank => Reply::Unit,
                        EntryPayload::Normal(req) => {
                            apply_request(txn, req, entry.log_id.leader_id.term)?
                        }
                        EntryPayload::Membership(m) => {
                            let stored = StoredMembership::new(Some(entry.log_id.clone()), m.clone());
                            txn.put_raw(
                                META,
                                KEY_MEMBERSHIP,
                                &serde_json::to_vec(&stored).map_err(json_err)?,
                            )?;
                            Reply::Unit
                        }
                    };
                    replies.push(reply);
                }
                if let Some((last, _)) = batch.last() {
                    txn.put_raw(
                        META,
                        KEY_APPLIED,
                        &serde_json::to_vec(&Some(last.log_id.clone())).map_err(json_err)?,
                    )?;
                }
                Ok(replies)
            })?;
            Ok::<_, io::Error>((batch, replies))
        })
        .await
        .map_err(io_err)??;
        // Committed: readers caching these re-read them.
        if touches_aliases {
            self.store.bump_alias_generation();
        }
        if touches_templates {
            self.store.bump_template_generation();
        }
        for ((_, responder), reply) in batch.into_iter().zip(replies) {
            if let Some(r) = responder {
                r.send(reply);
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn install_snapshot(&mut self, meta: &SnapshotMeta, snapshot: SnapshotFile) -> Result<(), io::Error> {
        let this = self.clone();
        let meta = meta.clone();
        tokio::task::spawn_blocking(move || {
            let _guard = this.snap_lock.lock().unwrap_or_else(|p| p.into_inner());
            // The data carries its own applied id: it must be the state the
            // meta describes, checked on the loaded copy BEFORE it replaces
            // the live state (a mismatch leaves the replica untouched).
            let expected = meta.last_log_id.clone();
            this.store.import_checked(&snapshot.path, |txn| {
                let (applied, _) = applied_state(txn)?;
                if applied != expected {
                    return Err(StoreError::Io(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("snapshot data is at {applied:?} but its meta says {expected:?}"),
                    )));
                }
                Ok(())
            })?;
            this.set_current(&meta, &snapshot.path)?;
            Ok(())
        })
        .await
        .map_err(io_err)?
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<openraft::alias::SnapshotOf<TypeConfig, SnapshotFile>>, io::Error> {
        let _guard = self.snap_lock.lock().unwrap_or_else(|p| p.into_inner());
        let id = match std::fs::read_to_string(self.pointer()) {
            Ok(id) => id.trim().to_string(),
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e),
        };
        let (snap, meta_path) = self.paths_for(&id);
        if !snap.exists() || !meta_path.exists() {
            return Ok(None);
        }
        let meta: SnapshotMeta = serde_json::from_slice(&std::fs::read(&meta_path)?).map_err(io_err)?;
        Ok(Some(openraft::Snapshot {
            meta,
            snapshot: SnapshotFile { path: snap },
        }))
    }
}
