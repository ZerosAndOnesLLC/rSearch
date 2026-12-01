//! The state machine's redb database: open/create, read and write
//! transactions, and the snapshot file format (export/import).

use std::io::{BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use redb::{Database, Durability, ReadTransaction, ReadableDatabase, ReadableTable, WriteTransaction};

use super::tables::{ALL, Table};
use super::txn::{StoreError, StoreResult};

const SNAPSHOT_MAGIC: &[u8; 8] = b"RSMETA01";

/// Handle to the state database. Cloning is cheap; every clone sees a
/// snapshot install (the database is swapped atomically underneath).
#[derive(Clone)]
pub(crate) struct StateStore {
    path: PathBuf,
    db: Arc<RwLock<Arc<Database>>>,
    /// Bumped after every committed change to the alias table (and on
    /// snapshot install), so readers can cache the alias map and re-read
    /// it only when this moves. In memory only: it starts at 0 per
    /// process, which every reader cache treats as "not yet loaded".
    alias_generation: Arc<std::sync::atomic::AtomicU64>,
    /// The same, for the template tables.
    template_generation: Arc<std::sync::atomic::AtomicU64>,
}

fn create_tables(db: &Database) -> StoreResult<()> {
    let mut txn = db.begin_write()?;
    txn.set_durability(Durability::Immediate)
        .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
    for t in ALL {
        txn.open_table(*t)?;
    }
    txn.commit()?;
    Ok(())
}

impl StateStore {
    /// Open (or create) the database at `path`, creating every table.
    pub(crate) fn open(path: &Path) -> StoreResult<Self> {
        let db = Database::create(path)?;
        create_tables(&db)?;
        Ok(Self {
            path: path.to_path_buf(),
            db: Arc::new(RwLock::new(Arc::new(db))),
            alias_generation: Arc::new(std::sync::atomic::AtomicU64::new(1)),
            template_generation: Arc::new(std::sync::atomic::AtomicU64::new(1)),
        })
    }

    /// See the `alias_generation` field.
    pub(crate) fn alias_generation(&self) -> u64 {
        self.alias_generation.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Mark the alias table changed. Call after the change committed.
    pub(crate) fn bump_alias_generation(&self) {
        self.alias_generation
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
    }

    /// See the `template_generation` field.
    pub(crate) fn template_generation(&self) -> u64 {
        self.template_generation.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Mark the template tables changed. Call after the change committed.
    pub(crate) fn bump_template_generation(&self) {
        self.template_generation
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
    }

    fn current(&self) -> Arc<Database> {
        self.db.read().unwrap_or_else(|p| p.into_inner()).clone()
    }

    /// Run `f` in a read transaction (a consistent point-in-time view).
    pub(crate) fn read<R>(&self, f: impl FnOnce(&ReadTransaction) -> StoreResult<R>) -> StoreResult<R> {
        let db = self.current();
        let txn = db.begin_read()?;
        f(&txn)
    }

    /// Run `f` in one durable write transaction; commits only if `f`
    /// returns Ok.
    pub(crate) fn write<R>(&self, f: impl FnOnce(&WriteTransaction) -> StoreResult<R>) -> StoreResult<R> {
        let db = self.current();
        let mut txn = db.begin_write()?;
        txn.set_durability(Durability::Immediate)
            .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
        let out = f(&txn)?;
        txn.commit()?;
        Ok(out)
    }

    /// Write every table of one consistent read view to `out` in the
    /// snapshot format: magic, then `(table u16, klen u32, key, vlen u32,
    /// value)` records, then a `u16::MAX` terminator.
    /// Also runs `f` on the same read view, so the caller learns exactly
    /// which state the file holds.
    pub(crate) fn export_with<R>(
        &self,
        out: &Path,
        f: impl FnOnce(&ReadTransaction) -> StoreResult<R>,
    ) -> StoreResult<R> {
        let db = self.current();
        let txn = db.begin_read()?;
        let result = f(&txn)?;
        let file = std::fs::File::create(out)?;
        let mut w = BufWriter::new(file);
        w.write_all(SNAPSHOT_MAGIC)?;
        for (i, t) in ALL.iter().enumerate() {
            let table = txn.open_table(*t)?;
            for item in table.iter()? {
                let (k, v) = item?;
                let (k, v) = (k.value(), v.value());
                w.write_all(&(i as u16).to_be_bytes())?;
                w.write_all(&(k.len() as u32).to_be_bytes())?;
                w.write_all(k)?;
                w.write_all(&(v.len() as u32).to_be_bytes())?;
                w.write_all(v)?;
            }
        }
        w.write_all(&u16::MAX.to_be_bytes())?;
        let file = w.into_inner().map_err(|e| StoreError::Io(e.into_error()))?;
        file.sync_all()?;
        Ok(result)
    }

    /// Replace the whole state with the snapshot file at `src`. The new
    /// database is built beside the live one, fsynced, then renamed over
    /// it, so a crash leaves either the old or the new state, never a mix.
    pub(crate) fn import(&self, src: &Path) -> StoreResult<()> {
        self.import_checked(src, |_| Ok(()))
    }

    /// [`Self::import`], running `check` on the loaded copy before it
    /// replaces the live state: a failed check leaves the state untouched.
    pub(crate) fn import_checked(
        &self,
        src: &Path,
        check: impl FnOnce(&ReadTransaction) -> StoreResult<()>,
    ) -> StoreResult<()> {
        let tmp = self.path.with_extension("redb.installing");
        let _ = std::fs::remove_file(&tmp);
        let loaded = (|| {
            let db = Database::create(&tmp)?;
            create_tables(&db)?;
            load_snapshot(&db, src)?;
            let txn = db.begin_read()?;
            check(&txn)
        })();
        if let Err(e) = loaded {
            let _ = std::fs::remove_file(&tmp);
            return Err(e);
        }
        // Hold the write lock across rename + reopen so no reader opens
        // the half-swapped path.
        let mut guard = self.db.write().unwrap_or_else(|p| p.into_inner());
        std::fs::rename(&tmp, &self.path)?;
        if let Some(dir) = self.path.parent() {
            std::fs::File::open(dir)?.sync_all()?;
        }
        *guard = Arc::new(Database::create(&self.path)?);
        drop(guard);
        self.bump_alias_generation();
        self.bump_template_generation();
        Ok(())
    }
}

fn read_u32(r: &mut impl Read) -> StoreResult<u32> {
    let mut b = [0u8; 4];
    r.read_exact(&mut b)?;
    Ok(u32::from_be_bytes(b))
}

fn bad_snapshot(msg: &str) -> StoreError {
    StoreError::Io(std::io::Error::new(std::io::ErrorKind::InvalidData, msg.to_string()))
}

fn load_snapshot(db: &Database, src: &Path) -> StoreResult<()> {
    let mut r = BufReader::new(std::fs::File::open(src)?);
    let mut magic = [0u8; 8];
    r.read_exact(&mut magic)?;
    if &magic != SNAPSHOT_MAGIC {
        return Err(bad_snapshot("not a metastore snapshot"));
    }
    let mut txn = db.begin_write()?;
    txn.set_durability(Durability::Immediate)
        .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
    {
        let mut open: Option<(u16, redb::Table<'_, &'static [u8], &'static [u8]>)> = None;
        loop {
            let mut t = [0u8; 2];
            r.read_exact(&mut t)?;
            let idx = u16::from_be_bytes(t);
            if idx == u16::MAX {
                break;
            }
            let def: Table = *ALL
                .get(idx as usize)
                .ok_or_else(|| bad_snapshot("unknown table in snapshot"))?;
            let klen = read_u32(&mut r)? as usize;
            let mut k = vec![0u8; klen];
            r.read_exact(&mut k)?;
            let vlen = read_u32(&mut r)? as usize;
            let mut v = vec![0u8; vlen];
            r.read_exact(&mut v)?;
            if open.as_ref().is_none_or(|(i, _)| *i != idx) {
                // Close the previous table before opening the next.
                drop(open.take());
                open = Some((idx, txn.open_table(def)?));
            }
            if let Some((_, table)) = open.as_mut() {
                table.insert(k.as_slice(), v.as_slice())?;
            }
        }
    }
    txn.commit()?;
    Ok(())
}
