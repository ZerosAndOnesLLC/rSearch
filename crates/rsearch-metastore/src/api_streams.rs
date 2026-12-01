//! Stream operations.

use crate::error::{MetastoreError, MetastoreResult};
use crate::metastore::{Metastore, unexpected};
use crate::state::command::{Command, Reply};
use crate::state::read;
use crate::types::{StreamMode, StreamRecord, StreamStats};

/// Most rows one purge command handles; the caller-side loop continues.
const PURGE_BATCH: u64 = 10_000;

impl Metastore {
    /// Fetch-or-create a stream by name.
    pub async fn ensure_stream(&self, name: &str) -> MetastoreResult<StreamRecord> {
        self.ensure_stream_inner(name, None).await
    }

    /// Fetch-or-create a stream with an explicit mode. An existing stream
    /// keeps its mode; the caller compares and decides (mode is fixed once
    /// the stream holds data — see [`Metastore::set_stream_mode`]).
    pub async fn ensure_stream_with_mode(&self, name: &str, mode: StreamMode) -> MetastoreResult<StreamRecord> {
        self.ensure_stream_inner(name, Some(mode)).await
    }

    async fn ensure_stream_inner(&self, name: &str, mode: Option<StreamMode>) -> MetastoreResult<StreamRecord> {
        // Fast path: an existing stream needs no replicated write.
        let owned = name.to_string();
        if self.is_ready()
            && let Some(row) = self.read(move |t| read::get_stream(t, &owned)).await?
        {
            return Ok(row.into());
        }
        match self
            .propose(Command::EnsureStream {
                name: name.to_string(),
                mode,
            })
            .await?
        {
            Reply::Stream(row) => Ok(row.into()),
            other => Err(unexpected(other)),
        }
    }

    /// Look up a live stream by name; `StreamNotFound` if missing.
    pub async fn get_stream(&self, name: &str) -> MetastoreResult<StreamRecord> {
        let owned = name.to_string();
        self.read_or_linear(move |t| read::get_stream(t, &owned))
            .await?
            .map(Into::into)
            .ok_or_else(|| MetastoreError::StreamNotFound(name.to_string()))
    }

    /// Look up a stream by id (live or retired); `StreamNotFound` if missing.
    pub async fn get_stream_by_id(&self, id: i64) -> MetastoreResult<StreamRecord> {
        self.read(move |t| read::get_stream_by_id(t, id))
            .await?
            .map(Into::into)
            .ok_or_else(|| MetastoreError::StreamNotFound(format!("id={id}")))
    }

    /// All live streams, ordered by name.
    pub async fn list_streams(&self) -> MetastoreResult<Vec<StreamRecord>> {
        Ok(self
            .read(|t| read::list_streams(t))
            .await?
            .into_iter()
            .map(Into::into)
            .collect())
    }

    /// Per-stream stats over published splits (for `_cat/indices`).
    pub async fn stream_stats(&self) -> MetastoreResult<Vec<StreamStats>> {
        Ok(self
            .read(|t| read::stream_stats_rows(t))
            .await?
            .into_iter()
            .map(|(row, splits, docs, bytes)| StreamStats {
                name: row.name,
                retention_hours: row.retention_hours,
                mode: row.mode,
                split_count: splits as i64,
                doc_count: docs,
                size_bytes: bytes,
            })
            .collect())
    }

    /// Replace a stream's mapping JSON unconditionally; existing splits
    /// keep the schema they were built with.
    pub async fn update_stream_mapping(&self, name: &str, mapping: &serde_json::Value) -> MetastoreResult<()> {
        self.propose(Command::UpdateStreamMapping {
            name: name.to_string(),
            expected: None,
            mapping: mapping.clone(),
        })
        .await?;
        Ok(())
    }

    /// Replace a stream's mapping only if it still equals `expected`
    /// (compare-and-set, so concurrent mapping merges never overwrite each
    /// other's fields). `Ok(false)` = it changed underneath; re-read with
    /// [`Metastore::get_stream_fresh`] and merge again.
    pub async fn update_stream_mapping_if(
        &self,
        name: &str,
        expected: &serde_json::Value,
        mapping: &serde_json::Value,
    ) -> MetastoreResult<bool> {
        match self
            .propose(Command::UpdateStreamMapping {
                name: name.to_string(),
                expected: Some(expected.clone()),
                mapping: mapping.clone(),
            })
            .await?
        {
            Reply::Bool(b) => Ok(b),
            other => Err(unexpected(other)),
        }
    }

    /// [`Metastore::get_stream`] through a read-index barrier: never older
    /// than any write acknowledged before the call.
    pub async fn get_stream_fresh(&self, name: &str) -> MetastoreResult<StreamRecord> {
        let owned = name.to_string();
        self.read_linear(move |t| read::get_stream(t, &owned))
            .await?
            .map(Into::into)
            .ok_or_else(|| MetastoreError::StreamNotFound(name.to_string()))
    }

    /// Change a stream's mode. Only allowed while the stream holds no
    /// splits; otherwise `StreamModeFixed`.
    pub async fn set_stream_mode(&self, name: &str, mode: StreamMode) -> MetastoreResult<()> {
        self.propose(Command::SetStreamMode {
            name: name.to_string(),
            mode,
        })
        .await?;
        Ok(())
    }

    /// Promote a log-mode stream to document mode, data or not (the first
    /// `_id` write does this, Phase 16.0). `Ok(true)` when this call
    /// changed the mode; `Ok(false)` when it already was a document
    /// stream (no replicated write in that case).
    pub async fn promote_stream_to_document(&self, name: &str) -> MetastoreResult<bool> {
        let owned = name.to_string();
        if self.is_ready()
            && let Some(row) = self.read(move |t| read::get_stream(t, &owned)).await?
            && StreamMode::parse(&row.mode) == Some(StreamMode::Document)
        {
            return Ok(false);
        }
        match self
            .propose(Command::PromoteStreamToDocument {
                name: name.to_string(),
            })
            .await?
        {
            Reply::Bool(changed) => Ok(changed),
            other => Err(unexpected(other)),
        }
    }

    /// `PUT /{index}/_settings`: set (Some) or reset (None) flat
    /// `index.*` settings on every named stream, all or none
    /// (`StreamNotFound` names the first missing one).
    pub async fn update_stream_settings(
        &self,
        names: &[String],
        set: std::collections::BTreeMap<String, Option<serde_json::Value>>,
    ) -> MetastoreResult<()> {
        self.propose(Command::UpdateStreamSettings {
            names: names.to_vec(),
            set,
        })
        .await?;
        Ok(())
    }

    /// `_close` (`closed: true`) or `_open`: all or none; returns the
    /// names whose state changed.
    pub async fn set_streams_closed(&self, names: &[String], closed: bool) -> MetastoreResult<Vec<String>> {
        match self
            .propose(Command::SetStreamsClosed {
                names: names.to_vec(),
                closed,
            })
            .await?
        {
            Reply::Names(names) => Ok(names),
            other => Err(unexpected(other)),
        }
    }

    /// Set (or clear, with None) a stream's retention window in hours.
    pub async fn set_stream_retention(&self, name: &str, retention_hours: Option<i32>) -> MetastoreResult<()> {
        self.propose(Command::SetStreamRetention {
            name: name.to_string(),
            retention_hours,
        })
        .await?;
        Ok(())
    }

    /// Retire a stream (DELETE /{index}, issue #71): its splits are marked
    /// for delete (GC removes objects, then rows), its tombstones go, and
    /// the row is renamed to `.deleted-{id}-{name}` so the name is free at
    /// once. [`Metastore::purge_deleted_streams`] finishes the work.
    /// `StreamNotFound` if there is no live stream by that name.
    pub async fn retire_stream(&self, name: &str) -> MetastoreResult<i64> {
        match self
            .propose(Command::RetireStream {
                name: name.to_string(),
            })
            .await?
        {
            Reply::Id(id) => Ok(id),
            other => Err(unexpected(other)),
        }
    }

    /// Finish retired streams: mark any split that landed after the
    /// retirement, drop their tombstones, and delete retired stream rows
    /// nothing references any more. Returns the rows deleted.
    pub async fn purge_deleted_streams(&self) -> MetastoreResult<u64> {
        match self
            .propose(Command::PurgeDeletedStreams { limit: PURGE_BATCH })
            .await?
        {
            Reply::Count(n) => Ok(n),
            other => Err(unexpected(other)),
        }
    }
}
