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
use crate::state::apply::apply;
use crate::state::command::{ApplyError, Reply};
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

    fn current_paths(&self) -> (PathBuf, PathBuf) {
        (self.snap_dir.join("current.snap"), self.snap_dir.join("current.meta.json"))
    }

    /// Persist `meta` + the data file at `data` as the current snapshot.
    fn set_current(&self, meta: &SnapshotMeta, data: &Path) -> io::Result<SnapshotFile> {
        let (snap, meta_path) = self.current_paths();
        if data != snap {
            let tmp = snap.with_extension("snap.tmp");
            std::fs::copy(data, &tmp)?;
            std::fs::File::open(&tmp)?.sync_all()?;
            std::fs::rename(&tmp, &snap)?;
        }
        let tmp_meta = meta_path.with_extension("json.tmp");
        std::fs::write(&tmp_meta, serde_json::to_vec(meta).map_err(io_err)?)?;
        std::fs::File::open(&tmp_meta)?.sync_all()?;
        std::fs::rename(&tmp_meta, &meta_path)?;
        std::fs::File::open(&self.snap_dir)?.sync_all()?;
        Ok(SnapshotFile { path: snap })
    }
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
                            let appended = entry.log_id.leader_id.term;
                            match req.fence_term {
                                Some(proposed) if proposed != appended => {
                                    Reply::Err(ApplyError::Fenced { proposed, appended })
                                }
                                _ => apply(txn, req.now_ms, &req.cmd)?,
                            }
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
            this.store.import(&snapshot.path)?;
            // The imported state carries its own applied id/membership;
            // they must match what the leader says the snapshot holds.
            let (applied, _) = this.store.read(|txn| applied_state(txn))?;
            if applied != meta.last_log_id {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "snapshot data is at {applied:?} but its meta says {:?}",
                        meta.last_log_id
                    ),
                ));
            }
            this.set_current(&meta, &snapshot.path)?;
            Ok(())
        })
        .await
        .map_err(io_err)?
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<openraft::alias::SnapshotOf<TypeConfig, SnapshotFile>>, io::Error> {
        let (snap, meta_path) = self.current_paths();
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
