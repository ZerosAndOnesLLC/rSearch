//! Split lifecycle, query pruning and control-plane candidate queries.

use std::collections::BTreeMap;

use crate::error::MetastoreResult;
use crate::metastore::{LeadershipGuard, Metastore, unexpected};
use crate::state::command::{Command, Reply};
use crate::state::read;
use crate::types::{NewSplit, SplitRecord};

fn records(rows: Vec<crate::state::rows::SplitRow>) -> Vec<SplitRecord> {
    rows.into_iter().map(Into::into).collect()
}

fn lim(limit: i64) -> usize {
    limit.max(0) as usize
}

impl Metastore {
    /// Register a freshly uploaded split in `staged` state (merge output;
    /// [`Metastore::swap_splits`] publishes it).
    pub async fn stage_split(&self, split: &NewSplit<'_>) -> MetastoreResult<()> {
        self.propose(Command::StageSplit {
            split: split.to_spec(),
            publish: false,
        })
        .await?;
        Ok(())
    }

    /// Register a split whose object is already durable and make it
    /// searchable, in one replicated command (ingest).
    pub async fn stage_and_publish_split(&self, split: &NewSplit<'_>) -> MetastoreResult<()> {
        self.propose(Command::StageSplit {
            split: split.to_spec(),
            publish: true,
        })
        .await?;
        Ok(())
    }

    /// staged → published. Fails if the split is missing or already moved.
    pub async fn publish_split(&self, split_id: &str) -> MetastoreResult<()> {
        self.propose(Command::PublishSplit {
            split_id: split_id.to_string(),
        })
        .await?;
        Ok(())
    }

    /// Record a split's unmapped-field inventory (backfill, #76).
    pub async fn set_split_dynamic_fields(&self, split_id: &str, dynamic_fields: &serde_json::Value) -> MetastoreResult<()> {
        self.propose(Command::SetSplitDynamicFields {
            split_id: split_id.to_string(),
            dynamic_fields: dynamic_fields.clone(),
        })
        .await?;
        Ok(())
    }

    /// Published splits whose unmapped-field inventory is unknown, newest
    /// data first, at most `limit` (the backfill job's work list).
    pub async fn splits_without_dynamic_fields(&self, limit: i64) -> MetastoreResult<Vec<SplitRecord>> {
        Ok(records(self.read(move |t| read::splits_without_dynamic_fields(t, lim(limit))).await?))
    }

    /// The union of a stream's unmapped fields across its published
    /// splits: path → the value types seen, sorted by path.
    pub async fn stream_dynamic_fields(&self, stream_id: i64) -> MetastoreResult<BTreeMap<String, Vec<String>>> {
        self.read(move |t| read::stream_dynamic_fields(t, stream_id)).await
    }

    /// Published splits built under a layout older than `version`, newest
    /// data first; at most `limit` (schema-upgrade job, #66).
    pub async fn splits_below_schema_version(&self, version: i32, limit: i64) -> MetastoreResult<Vec<SplitRecord>> {
        Ok(records(
            self.read(move |t| read::splits_below_schema_version(t, version, lim(limit)))
                .await?,
        ))
    }

    /// Any state → marked_for_delete (idempotent). Control plane: fenced.
    pub async fn mark_splits_for_delete(&self, guard: &LeadershipGuard, split_ids: &[String]) -> MetastoreResult<u64> {
        match self
            .propose_fenced(
                guard,
                Command::MarkSplitsForDelete {
                    split_ids: split_ids.to_vec(),
                },
            )
            .await?
        {
            Reply::Count(n) => Ok(n),
            other => Err(unexpected(other)),
        }
    }

    /// Remove split rows (after their objects are deleted). Fenced.
    pub async fn delete_split_rows(&self, guard: &LeadershipGuard, split_ids: &[String]) -> MetastoreResult<u64> {
        match self
            .propose_fenced(
                guard,
                Command::DeleteSplits {
                    split_ids: split_ids.to_vec(),
                },
            )
            .await?
        {
            Reply::Count(n) => Ok(n),
            other => Err(unexpected(other)),
        }
    }

    /// Published splits of a stream overlapping [start, end] millis
    /// (inclusive; None = unbounded side), by time_start, at most `limit`
    /// (callers request cap+1 to detect truncation).
    pub async fn splits_for_query(
        &self,
        stream_id: i64,
        time_start_millis: Option<i64>,
        time_end_millis: Option<i64>,
        limit: i64,
    ) -> MetastoreResult<Vec<SplitRecord>> {
        Ok(records(
            self.read(move |t| {
                read::splits_for_query(t, stream_id, time_start_millis, time_end_millis, lim(limit))
            })
            .await?,
        ))
    }

    /// Atomically publish a merged split and retire its sources — only if
    /// the new split is still `staged` and every source still `published`
    /// (`SplitStateConflict` otherwise; nothing changes). Fenced by the
    /// leadership term.
    pub async fn swap_splits(
        &self,
        guard: &LeadershipGuard,
        old_split_ids: &[String],
        new_split_id: &str,
    ) -> MetastoreResult<()> {
        self.propose_fenced(
            guard,
            Command::SwapSplits {
                old_split_ids: old_split_ids.to_vec(),
                new_split_id: new_split_id.to_string(),
            },
        )
        .await?;
        Ok(())
    }

    /// Published splits under `max_size_bytes`: per stream, the
    /// `per_stream_limit` oldest (by time_start, id) — merge candidates.
    pub async fn small_published_splits(&self, max_size_bytes: i64, per_stream_limit: i64) -> MetastoreResult<Vec<SplitRecord>> {
        Ok(records(
            self.read(move |t| read::small_published_splits(t, max_size_bytes, lim(per_stream_limit)))
                .await?,
        ))
    }

    /// Published splits past their stream's retention window (split ids),
    /// at most `limit`; the caller loops.
    pub async fn expired_splits(&self, now_millis: i64, limit: i64) -> MetastoreResult<Vec<String>> {
        self.read(move |t| read::expired_splits(t, now_millis, lim(limit))).await
    }

    /// Splits stuck in `staged` longer than `older_than_secs` (a crash
    /// between stage and publish/swap).
    pub async fn stale_staged_splits(&self, older_than_secs: f64, limit: i64) -> MetastoreResult<Vec<SplitRecord>> {
        let now = Self::now_ms();
        let age = (older_than_secs * 1000.0) as i64;
        Ok(records(
            self.read(move |t| read::stale_staged_splits(t, now, age, lim(limit)))
                .await?,
        ))
    }

    /// Splits marked for delete whose grace period has elapsed.
    pub async fn gc_candidates(&self, grace_secs: f64, limit: i64) -> MetastoreResult<Vec<SplitRecord>> {
        let now = Self::now_ms();
        let grace = (grace_secs * 1000.0) as i64;
        Ok(records(self.read(move |t| read::gc_candidates(t, now, grace, lim(limit))).await?))
    }
}
