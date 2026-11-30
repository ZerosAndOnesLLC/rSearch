//! Thin typed access over redb read and write transactions, shared by
//! apply (write txn) and the query layer (read txn).

use std::ops::Bound;

use redb::{ReadTransaction, ReadableTable, WriteTransaction};
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::keys::BadKey;
use super::rows::{CodecError, decode, encode};
use super::tables::Table;

/// An internal storage failure (I/O, corruption, codec). Never a logical
/// error: those are `ApplyError`s.
#[derive(Debug, thiserror::Error)]
pub(crate) enum StoreError {
    #[error("metastore storage: {0}")]
    Redb(#[from] redb::Error),
    #[error(transparent)]
    Codec(#[from] CodecError),
    #[error(transparent)]
    Key(#[from] BadKey),
    #[error("metastore io: {0}")]
    Io(#[from] std::io::Error),
}

macro_rules! from_redb {
    ($($t:ty),*) => {$(
        impl From<$t> for StoreError {
            fn from(e: $t) -> Self {
                StoreError::Redb(e.into())
            }
        }
    )*};
}
from_redb!(
    redb::TableError,
    redb::StorageError,
    redb::TransactionError,
    redb::CommitError,
    redb::DatabaseError
);

impl From<StoreError> for std::io::Error {
    fn from(e: StoreError) -> Self {
        match e {
            StoreError::Io(io) => io,
            other => std::io::Error::other(other.to_string()),
        }
    }
}

pub(crate) type StoreResult<T> = Result<T, StoreError>;

/// Read access common to both transaction kinds.
pub(crate) trait Txn {
    fn get_raw(&self, t: Table, k: &[u8]) -> StoreResult<Option<Vec<u8>>>;

    /// Visit `(key, value)` pairs in `[lo, hi)`-style bounds until `f`
    /// returns `false`.
    fn scan(
        &self,
        t: Table,
        lo: Bound<&[u8]>,
        hi: Bound<&[u8]>,
        f: &mut dyn FnMut(&[u8], &[u8]) -> StoreResult<bool>,
    ) -> StoreResult<()>;

    fn get<T: DeserializeOwned>(&self, t: Table, k: &[u8]) -> StoreResult<Option<T>> {
        match self.get_raw(t, k)? {
            Some(v) => Ok(Some(decode(&v)?)),
            None => Ok(None),
        }
    }

    fn exists(&self, t: Table, k: &[u8]) -> StoreResult<bool> {
        Ok(self.get_raw(t, k)?.is_some())
    }

    /// Visit every key with byte prefix `p`.
    fn scan_prefix(
        &self,
        t: Table,
        p: &[u8],
        f: &mut dyn FnMut(&[u8], &[u8]) -> StoreResult<bool>,
    ) -> StoreResult<()> {
        let end = super::keys::prefix_end(p);
        let hi = match &end {
            Some(e) => Bound::Excluded(e.as_slice()),
            None => Bound::Unbounded,
        };
        self.scan(t, Bound::Included(p), hi, f)
    }

    /// Whether any key has byte prefix `p`.
    fn any_with_prefix(&self, t: Table, p: &[u8]) -> StoreResult<bool> {
        let mut found = false;
        self.scan_prefix(t, p, &mut |_, _| {
            found = true;
            Ok(false)
        })?;
        Ok(found)
    }

    /// Big-endian u64 value (counters, byte totals); 0 when absent.
    fn get_u64(&self, t: Table, k: &[u8]) -> StoreResult<u64> {
        Ok(match self.get_raw(t, k)? {
            Some(v) if v.len() == 8 => u64::from_be_bytes(v.try_into().unwrap_or([0; 8])),
            _ => 0,
        })
    }
}

fn scan_table<T: ReadableTable<&'static [u8], &'static [u8]>>(
    table: &T,
    lo: Bound<&[u8]>,
    hi: Bound<&[u8]>,
    f: &mut dyn FnMut(&[u8], &[u8]) -> StoreResult<bool>,
) -> StoreResult<()> {
    // redb takes std ranges; an excluded lower bound becomes an included
    // one whose exact key is skipped.
    let (lo_key, skip) = match lo {
        Bound::Included(k) => (Some(k), None),
        Bound::Excluded(k) => (Some(k), Some(k)),
        Bound::Unbounded => (None, None),
    };
    let range = match (lo_key, hi) {
        (Some(a), Bound::Excluded(b)) => {
            if a >= b {
                return Ok(());
            }
            table.range(a..b)?
        }
        (Some(a), Bound::Included(b)) => {
            if a > b {
                return Ok(());
            }
            table.range(a..=b)?
        }
        (Some(a), Bound::Unbounded) => table.range(a..)?,
        (None, Bound::Excluded(b)) => table.range(..b)?,
        (None, Bound::Included(b)) => table.range(..=b)?,
        (None, Bound::Unbounded) => table.range(..)?,
    };
    let mut visit = |k: &[u8], v: &[u8]| -> StoreResult<bool> {
        if skip == Some(k) {
            return Ok(true);
        }
        f(k, v)
    };
    for item in range {
        let (k, v) = item?;
        if !visit(k.value(), v.value())? {
            break;
        }
    }
    Ok(())
}

impl Txn for ReadTransaction {
    fn get_raw(&self, t: Table, k: &[u8]) -> StoreResult<Option<Vec<u8>>> {
        let table = self.open_table(t)?;
        Ok(table.get(k)?.map(|v| v.value().to_vec()))
    }

    fn scan(
        &self,
        t: Table,
        lo: Bound<&[u8]>,
        hi: Bound<&[u8]>,
        f: &mut dyn FnMut(&[u8], &[u8]) -> StoreResult<bool>,
    ) -> StoreResult<()> {
        let table = self.open_table(t)?;
        scan_table(&table, lo, hi, f)
    }
}

impl Txn for WriteTransaction {
    fn get_raw(&self, t: Table, k: &[u8]) -> StoreResult<Option<Vec<u8>>> {
        let table = self.open_table(t)?;
        Ok(table.get(k)?.map(|v| v.value().to_vec()))
    }

    fn scan(
        &self,
        t: Table,
        lo: Bound<&[u8]>,
        hi: Bound<&[u8]>,
        f: &mut dyn FnMut(&[u8], &[u8]) -> StoreResult<bool>,
    ) -> StoreResult<()> {
        let table = self.open_table(t)?;
        scan_table(&table, lo, hi, f)
    }
}

/// Mutations (write transaction only).
pub(crate) trait TxnMut: Txn {
    fn put_raw(&self, t: Table, k: &[u8], v: &[u8]) -> StoreResult<()>;
    fn del(&self, t: Table, k: &[u8]) -> StoreResult<bool>;

    fn put<T: Serialize>(&self, t: Table, k: &[u8], v: &T) -> StoreResult<()> {
        self.put_raw(t, k, &encode(v))
    }

    /// Insert an index key (empty value).
    fn mark(&self, t: Table, k: &[u8]) -> StoreResult<()> {
        self.put_raw(t, k, &[])
    }

    fn put_u64(&self, t: Table, k: &[u8], v: u64) -> StoreResult<()> {
        self.put_raw(t, k, &v.to_be_bytes())
    }
}

impl TxnMut for WriteTransaction {
    fn put_raw(&self, t: Table, k: &[u8], v: &[u8]) -> StoreResult<()> {
        let mut table = self.open_table(t)?;
        table.insert(k, v)?;
        Ok(())
    }

    fn del(&self, t: Table, k: &[u8]) -> StoreResult<bool> {
        let mut table = self.open_table(t)?;
        Ok(table.remove(k)?.is_some())
    }
}
