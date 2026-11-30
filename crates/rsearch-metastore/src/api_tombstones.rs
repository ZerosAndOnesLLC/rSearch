//! Document-mode tombstones: per-(stream, `_id`) "hide versions older than
//! `before_seq`" markers, applied at query time and made physical by
//! compaction (phase 14).

use crate::error::MetastoreResult;
use crate::metastore::{LeadershipGuard, Metastore, unexpected};
use crate::state::command::{Command, Reply, TombstoneEntry};
use crate::state::read;
use crate::types::{NewTombstone, SplitRecord, StreamTombstoneStats, TombstoneRecord};

impl Metastore {
    /// Upsert a batch of tombstones. An existing row for the same
    /// (stream, doc) is raised to a greater `before_seq` and re-sequenced
    /// so readers paging by `seq` see the change; a lower or equal bound
    /// leaves it untouched. Commands apply serially, so a stream's
    /// tombstones always commit in `seq` order.
    pub async fn upsert_tombstones(&self, items: &[NewTombstone]) -> MetastoreResult<()> {
        if items.is_empty() {
            return Ok(());
        }
        self.propose(Command::UpsertTombstones {
            items: items
                .iter()
                .map(|t| TombstoneEntry {
                    stream_id: t.stream_id,
                    doc_id: t.doc_id.clone(),
                    before_seq: t.before_seq,
                })
                .collect(),
        })
        .await?;
        Ok(())
    }

    /// The highest tombstone bound recorded for each given (stream, doc) —
    /// what a new write to that id must exceed to take effect. Pairs
    /// without a tombstone are absent. Linearizable: a bound written on any
    /// node before this call is always seen, so a lagging replica can never
    /// let a node stamp a version that an existing tombstone hides.
    pub async fn tombstone_bounds(&self, pairs: &[(i64, String)]) -> MetastoreResult<Vec<(i64, String, i64)>> {
        if pairs.is_empty() {
            return Ok(Vec::new());
        }
        let pairs = pairs.to_vec();
        self.read_linear(move |t| read::tombstone_bounds(t, &pairs)).await
    }

    /// Tombstones of a stream with `seq > after_seq`, ascending, up to
    /// `limit` — the incremental page readers extend their cache with.
    pub async fn tombstones_since(&self, stream_id: i64, after_seq: i64, limit: i64) -> MetastoreResult<Vec<TombstoneRecord>> {
        let limit = limit.max(0) as usize;
        Ok(self
            .read(move |t| read::tombstones_since(t, stream_id, after_seq, limit))
            .await?
            .into_iter()
            .map(|(seq, doc_id, before_seq)| TombstoneRecord {
                seq,
                doc_id,
                before_seq,
            })
            .collect())
    }

    /// High-water mark of `_seq` over a stream's staged/published splits
    /// (None when no split carries ids) — a lower bound a node's sequence
    /// clock observes so its next write orders after every published one.
    /// Linearizable.
    pub async fn stream_max_seq(&self, stream_id: i64) -> MetastoreResult<Option<i64>> {
        self.read_linear(move |t| read::stream_max_seq(t, stream_id)).await
    }

    /// Tombstone rollups for every document-mode stream that has any,
    /// oldest first.
    pub async fn tombstone_stats(&self) -> MetastoreResult<Vec<StreamTombstoneStats>> {
        let now = Self::now_ms();
        Ok(self
            .read(|t| read::tombstone_stats(t))
            .await?
            .into_iter()
            .map(|(stream_id, count, oldest_ms, max_seq)| StreamTombstoneStats {
                stream_id,
                count: count as i64,
                oldest_age_secs: (now - oldest_ms).max(0) as f64 / 1000.0,
                max_seq,
            })
            .collect())
    }

    /// Published id-carrying splits of a stream not yet compacted through
    /// `through_seq`, oldest first.
    pub async fn splits_needing_compaction(
        &self,
        stream_id: i64,
        through_seq: i64,
        limit: i64,
    ) -> MetastoreResult<Vec<SplitRecord>> {
        let limit = limit.max(0) as usize;
        Ok(self
            .read(move |t| read::splits_needing_compaction(t, stream_id, through_seq, limit))
            .await?
            .into_iter()
            .map(Into::into)
            .collect())
    }

    /// Record that a split holds no version hidden by any tombstone up to
    /// `through_seq` (verified by compaction). Fenced.
    pub async fn mark_tombstones_applied(
        &self,
        guard: &LeadershipGuard,
        split_id: &str,
        through_seq: i64,
    ) -> MetastoreResult<()> {
        self.propose_fenced(
            guard,
            Command::MarkTombstonesApplied {
                split_id: split_id.to_string(),
                through_seq,
            },
        )
        .await?;
        Ok(())
    }

    /// Delete tombstones older than `grace_secs` that every staged/
    /// published id-carrying split of their stream has applied. Returns
    /// rows removed. Fenced.
    pub async fn purge_tombstones(&self, guard: &LeadershipGuard, grace_secs: f64, limit: i64) -> MetastoreResult<u64> {
        match self
            .propose_fenced(
                guard,
                Command::PurgeTombstones {
                    grace_ms: (grace_secs * 1000.0) as i64,
                    limit: limit.max(0) as u64,
                },
            )
            .await?
        {
            Reply::Count(n) => Ok(n),
            other => Err(unexpected(other)),
        }
    }
}
