//! Leadership, node registry, liveness and placement.

use std::collections::HashSet;
use std::time::{Duration, Instant};

use crate::error::{MetastoreError, MetastoreResult};
use crate::liveness::{Heartbeat, LivenessView};
use crate::metastore::{LeadershipGuard, Metastore, unexpected};
use crate::raft::node::META_RPC_PREFIX;
use crate::state::command::{Command, LocationEntry, Reply};
use crate::state::read;
use crate::state::rows::NodeRow;
use crate::types::{NodeRecord, ObjectLocation, UnderReplicatedKey};

/// How often the leader persists coarse `last_seen` for live nodes.
const TOUCH_EVERY: Duration = Duration::from_secs(300);
/// A node is "seen" for the coarse durable record within this window.
const TOUCH_LIVE_SECS: f64 = 60.0;

impl Metastore {
    // ---- leadership ----

    /// `Some(guard)` when this node is the Raft leader (and therefore the
    /// control leader). The guard's term fences every control-plane write.
    pub async fn try_acquire_leadership(&self) -> MetastoreResult<Option<LeadershipGuard>> {
        let (is_leader, term, _) = self.inner.node.leadership();
        if !is_leader {
            return Ok(None);
        }
        // Confirm with a quorum before acting as leader.
        self.inner.node.linearize(self.inner.read_index_timeout).await?;
        let (still, term_now, _) = self.inner.node.leadership();
        Ok((still && term_now == term).then_some(LeadershipGuard { term }))
    }

    /// Whether `guard`'s leadership still holds, confirmed with a quorum
    /// (read index). Call before every destructive external side effect.
    pub async fn leadership_alive(&self, guard: &LeadershipGuard) -> bool {
        let (is_leader, term, _) = self.inner.node.leadership();
        if !is_leader || term != guard.term {
            return false;
        }
        if self.inner.node.linearize(self.inner.read_index_timeout).await.is_err() {
            return false;
        }
        let (is_leader, term, _) = self.inner.node.leadership();
        is_leader && term == guard.term
    }

    /// Whether this node currently believes it is the leader (no quorum
    /// check; for metrics and routing only).
    pub fn is_leader(&self) -> bool {
        self.inner.node.leadership().0
    }

    // ---- registry & liveness ----

    fn node_record(&self, row: NodeRow, is_leader: bool) -> NodeRecord {
        let now = Self::now_ms();
        let age = self
            .inner
            .liveness
            .age_secs(&row.id, is_leader)
            // No live view of the node: fall back to the durable coarse stamp.
            .unwrap_or_else(|| (now - row.last_seen_ms).max(0) as f64 / 1000.0);
        NodeRecord {
            id: row.id,
            roles: row.roles,
            address: row.address,
            heartbeat_age_secs: age,
            draining: row.draining,
            draining_since_secs: row
                .draining_since_ms
                .map(|since| (now - since).max(0) as f64 / 1000.0),
        }
    }

    fn seed_if_leader(&self, rows: &[NodeRow]) -> bool {
        let (is_leader, term, _) = self.inner.node.leadership();
        if is_leader {
            self.inner.liveness.seed_term(
                term,
                rows.iter().map(|r| (r.id.clone(), r.last_seen_ms)),
                Self::now_ms(),
            );
        }
        is_leader
    }

    /// All registered nodes with liveness age; callers decide staleness.
    pub async fn list_nodes(&self) -> MetastoreResult<Vec<NodeRecord>> {
        let rows = self.read(|t| read::nodes(t)).await?;
        let is_leader = self.seed_if_leader(&rows);
        Ok(rows.into_iter().map(|r| self.node_record(r, is_leader)).collect())
    }

    /// Nodes seen within the last `stale_after_secs`.
    pub async fn live_nodes(&self, stale_after_secs: f64) -> MetastoreResult<Vec<NodeRecord>> {
        Ok(self
            .list_nodes()
            .await?
            .into_iter()
            .filter(|n| n.heartbeat_age_secs < stale_after_secs)
            .collect())
    }

    async fn live_set(&self, stale_after_secs: f64) -> MetastoreResult<HashSet<String>> {
        Ok(self
            .live_nodes(stale_after_secs)
            .await?
            .into_iter()
            .map(|n| n.id)
            .collect())
    }

    /// Announce this node's liveness (every few seconds). Registers or
    /// updates the durable registry row when roles/address change, and
    /// returns the node's draining flag.
    pub async fn heartbeat(&self, node_id: &str, roles: &[String], address: Option<&str>) -> MetastoreResult<bool> {
        let hb = Heartbeat {
            node_id: node_id.to_string(),
            roles: roles.to_vec(),
            address: address.map(str::to_string),
        };
        if self.inner.node.leadership().0 {
            let view = self.leader_heartbeat(hb).await?;
            return Ok(view.draining);
        }
        let leader = self
            .leader_addr()
            .ok_or_else(|| MetastoreError::Unavailable("no metastore leader".into()))?;
        let body = serde_json::to_vec(&hb).map_err(|e| MetastoreError::Storage(e.to_string()))?;
        let sent = Self::now_ms();
        let resp = self
            .inner
            .node
            .transport()
            .post(&leader, &format!("{META_RPC_PREFIX}heartbeat"), body, Duration::from_secs(5))
            .await
            .map_err(|e| MetastoreError::Unavailable(e.to_string()))?;
        let view: LivenessView =
            serde_json::from_slice(&resp).map_err(|e| MetastoreError::Unavailable(e.to_string()))?;
        self.inner.liveness.set_cached(view.ages_ms.clone());
        // Leader time at the midpoint of the round trip vs ours.
        let midpoint = sent + (Self::now_ms() - sent) / 2;
        if view.leader_now_ms > 0 {
            self.inner.liveness.set_skew(view.leader_now_ms - midpoint);
        }
        Ok(view.draining)
    }

    pub(crate) fn leader_addr(&self) -> Option<String> {
        self.inner.node.leader_addr().map(|(_, addr)| addr)
    }

    /// Leader side of a heartbeat.
    pub(crate) async fn leader_heartbeat(&self, hb: Heartbeat) -> MetastoreResult<LivenessView> {
        // The registry read must be current, so take it after this node's
        // own applies (leader state is never stale).
        let rows = self.inner.node.store.read(read::nodes)?;
        self.seed_if_leader(&rows);
        self.inner.liveness.leader_record(&hb.node_id);
        let existing = rows.iter().find(|r| r.id == hb.node_id);
        let draining = match existing {
            Some(r) if r.roles == hb.roles && r.address == hb.address => r.draining,
            _ => match self
                .propose(Command::RegisterNode {
                    id: hb.node_id.clone(),
                    roles: hb.roles.clone(),
                    address: hb.address.clone(),
                })
                .await?
            {
                Reply::Bool(d) => d,
                other => return Err(unexpected(other)),
            },
        };
        // A member that now advertises a different address (TLS enabled,
        // moved host) must be dialed there by Raft too.
        if let Some(addr) = &hb.address
            && let Err(e) = self.inner.node.update_node_addr(&hb.node_id, addr).await
        {
            tracing::warn!(node = %hb.node_id, error = %e, "updating a member's address failed");
        }
        self.maybe_touch().await;
        Ok(LivenessView {
            ages_ms: self.inner.liveness.leader_view(),
            draining,
            leader_now_ms: Self::now_ms(),
        })
    }

    /// Persist coarse `last_seen` for recently heard nodes, at most every
    /// [`TOUCH_EVERY`].
    async fn maybe_touch(&self) {
        {
            let mut last = self.inner.last_touch.lock().unwrap_or_else(|p| p.into_inner());
            if last.is_some_and(|at| at.elapsed() < TOUCH_EVERY) {
                return;
            }
            *last = Some(Instant::now());
        }
        let ids: Vec<String> = self
            .inner
            .liveness
            .leader_view()
            .into_iter()
            .filter(|(_, age)| (*age as f64) / 1000.0 < TOUCH_LIVE_SECS)
            .map(|(id, _)| id)
            .collect();
        if !ids.is_empty()
            && let Err(e) = self.propose(Command::TouchNodes { ids }).await
        {
            tracing::warn!(error = %e, "persisting node last_seen failed");
        }
    }

    /// Flip a node's draining flag; false if the node is unknown.
    pub async fn set_node_draining(&self, node_id: &str, draining: bool) -> MetastoreResult<bool> {
        match self
            .propose(Command::SetNodeDraining {
                id: node_id.to_string(),
                draining,
            })
            .await?
        {
            Reply::Bool(b) => Ok(b),
            other => Err(unexpected(other)),
        }
    }

    /// Remove nodes not seen for `expire_after_secs`, with their placement
    /// rows except a key's last copies (which keep the key visible as
    /// 0-live-holders until the node returns or repair replaces them).
    /// Control plane: fenced. One node per command bounds each apply.
    pub async fn expire_dead_nodes(&self, guard: &LeadershipGuard, expire_after_secs: f64) -> MetastoreResult<u64> {
        // Both views must agree: the live view (not heard this term) and the
        // durable coarse last_seen (not seen under earlier leaders either).
        let durable: std::collections::HashMap<String, i64> = self
            .read(|t| read::nodes(t))
            .await?
            .into_iter()
            .map(|r| (r.id, r.last_seen_ms))
            .collect();
        let now = Self::now_ms();
        let dead: Vec<String> = self
            .list_nodes()
            .await?
            .into_iter()
            .filter(|n| n.heartbeat_age_secs >= expire_after_secs)
            .filter(|n| {
                durable
                    .get(&n.id)
                    .is_none_or(|seen| (now - seen) as f64 / 1000.0 >= expire_after_secs)
            })
            .map(|n| n.id)
            .collect();
        let mut expired = 0;
        for id in dead {
            match self
                .propose_fenced(guard, Command::ExpireNodes { ids: vec![id] })
                .await?
            {
                Reply::Count(n) => expired += n,
                other => return Err(unexpected(other)),
            }
        }
        Ok(expired)
    }

    // ---- placement ----

    async fn record_locations(&self, entries: Vec<LocationEntry>, only_if_known: bool) -> MetastoreResult<Vec<Option<bool>>> {
        if entries.is_empty() {
            return Ok(Vec::new());
        }
        match self
            .propose(Command::RecordLocations {
                entries,
                only_if_known,
            })
            .await?
        {
            Reply::Inserted(v) => Ok(v),
            other => Err(unexpected(other)),
        }
    }

    /// Record that `node_id` holds a copy of `storage_key` (idempotent).
    pub async fn record_object_location(&self, storage_key: &str, node_id: &str, size_bytes: i64) -> MetastoreResult<()> {
        self.record_locations(
            vec![LocationEntry {
                storage_key: storage_key.to_string(),
                node_id: node_id.to_string(),
                size_bytes,
            }],
            false,
        )
        .await?;
        Ok(())
    }

    /// Record many copies in one replicated command.
    pub async fn record_object_locations(&self, locations: &[ObjectLocation]) -> MetastoreResult<()> {
        let entries = locations
            .iter()
            .map(|l| LocationEntry {
                storage_key: l.storage_key.clone(),
                node_id: l.node_id.clone(),
                size_bytes: l.size_bytes,
            })
            .collect();
        self.record_locations(entries, false).await?;
        Ok(())
    }

    /// Record a copy only if the object is still known to the placement
    /// table, so a late transfer can never resurrect a deleted object.
    /// `None` = unknown (nothing recorded), `Some(true)` = a missing row
    /// was inserted, `Some(false)` = an existing row was refreshed.
    pub async fn record_object_location_if_known(
        &self,
        storage_key: &str,
        node_id: &str,
        size_bytes: i64,
    ) -> MetastoreResult<Option<bool>> {
        let mut v = self
            .record_locations(
                vec![LocationEntry {
                    storage_key: storage_key.to_string(),
                    node_id: node_id.to_string(),
                    size_bytes,
                }],
                true,
            )
            .await?;
        Ok(v.pop().flatten())
    }

    /// Whether `node_id` has a copy record for `storage_key` (local read).
    pub async fn holds_object(&self, storage_key: &str, node_id: &str) -> MetastoreResult<bool> {
        let (k, n) = (storage_key.to_string(), node_id.to_string());
        Ok(self
            .read(move |t| read::holders(t, &k))
            .await?
            .iter()
            .any(|(holder, _)| *holder == n))
    }

    /// Whether any node other than `node_id` has a copy record.
    pub async fn other_holders_exist(&self, storage_key: &str, node_id: &str) -> MetastoreResult<bool> {
        let (k, n) = (storage_key.to_string(), node_id.to_string());
        self.read(move |t| read::other_holders_exist(t, &k, &n)).await
    }

    /// Whether the cluster still tracks `storage_key` (placement or split).
    pub async fn object_known(&self, storage_key: &str) -> MetastoreResult<bool> {
        let k = storage_key.to_string();
        self.read(move |t| read::object_known(t, &k)).await
    }

    /// Keys with placement rows but no split row of any state whose newest
    /// row is older than `min_age_secs` (#50), by key.
    pub async fn stray_object_keys(&self, min_age_secs: f64, limit: i64) -> MetastoreResult<Vec<String>> {
        let now = Self::now_ms();
        let age = (min_age_secs * 1000.0) as i64;
        let limit = limit.max(0) as usize;
        self.read(move |t| read::stray_object_keys(t, now, age, limit)).await
    }

    /// Remove one node's copy record for an object.
    pub async fn remove_object_location(&self, storage_key: &str, node_id: &str) -> MetastoreResult<()> {
        self.propose(Command::RemoveLocations {
            entries: vec![(storage_key.to_string(), Some(node_id.to_string()))],
        })
        .await?;
        Ok(())
    }

    /// Remove every copy record for an object (deleted cluster-wide).
    pub async fn remove_object_locations(&self, storage_key: &str) -> MetastoreResult<()> {
        self.propose(Command::RemoveLocations {
            entries: vec![(storage_key.to_string(), None)],
        })
        .await?;
        Ok(())
    }

    /// Live nodes holding a copy of `storage_key`, by id.
    pub async fn live_holders_of(&self, storage_key: &str, stale_after_secs: f64) -> MetastoreResult<Vec<NodeRecord>> {
        let k = storage_key.to_string();
        let holders: HashSet<String> = self
            .read(move |t| read::holders(t, &k))
            .await?
            .into_iter()
            .map(|(n, _)| n)
            .collect();
        Ok(self
            .live_nodes(stale_after_secs)
            .await?
            .into_iter()
            .filter(|n| holders.contains(&n.id))
            .collect())
    }

    /// Keys recorded on one node, oldest first (drain, dead-node purge).
    pub async fn locations_on_node(&self, node_id: &str, limit: i64) -> MetastoreResult<Vec<String>> {
        let n = node_id.to_string();
        let limit = limit.max(0) as usize;
        self.read(move |t| read::locations_on_node(t, &n, limit)).await
    }

    /// Keys recorded for `node_id` with rows older than `min_age_secs`,
    /// keyset-paginated after `after_key` (empty = from the start).
    pub async fn stale_locations_on_node(
        &self,
        node_id: &str,
        min_age_secs: f64,
        after_key: &str,
        limit: i64,
    ) -> MetastoreResult<Vec<String>> {
        let (n, after) = (node_id.to_string(), after_key.to_string());
        let now = Self::now_ms();
        let age = (min_age_secs * 1000.0) as i64;
        let limit = limit.max(0) as usize;
        self.read(move |t| read::stale_locations_on_node(t, &n, now, age, &after, limit))
            .await
    }

    /// Up to `limit` live nodes to receive new copies, excluding
    /// `exclude`, fewest held bytes first; with `include_draining`,
    /// draining nodes rank last instead of being skipped.
    pub async fn replication_targets(
        &self,
        stale_after_secs: f64,
        exclude: &[String],
        limit: i64,
        include_draining: bool,
    ) -> MetastoreResult<Vec<NodeRecord>> {
        let held = self.read(|t| read::node_held_bytes(t)).await?;
        let mut candidates: Vec<NodeRecord> = self
            .live_nodes(stale_after_secs)
            .await?
            .into_iter()
            .filter(|n| !exclude.contains(&n.id) && (include_draining || !n.draining))
            .collect();
        candidates.sort_by(|a, b| {
            let a_bytes = held.get(&a.id).copied().unwrap_or(0);
            let b_bytes = held.get(&b.id).copied().unwrap_or(0);
            a.draining
                .cmp(&b.draining)
                .then_with(|| a_bytes.cmp(&b_bytes))
                .then_with(|| a.id.cmp(&b.id))
        });
        candidates.truncate(limit.max(0) as usize);
        Ok(candidates)
    }

    /// Recorded size of an object, if any copy is registered.
    pub async fn object_size(&self, storage_key: &str) -> MetastoreResult<Option<i64>> {
        let k = storage_key.to_string();
        self.read(move |t| read::object_size(t, &k)).await
    }

    /// Distinct placement keys under a prefix, sorted.
    pub async fn object_keys_with_prefix(&self, prefix: &str) -> MetastoreResult<Vec<String>> {
        let p = prefix.to_string();
        self.read(move |t| read::object_keys_with_prefix(t, &p)).await
    }

    /// Keys with fewer than `replication_factor` copies on live nodes,
    /// most endangered first; keys whose newest row is younger than
    /// `min_age_secs` are skipped (a write may still be replicating).
    pub async fn under_replicated_keys(
        &self,
        replication_factor: i64,
        stale_after_secs: f64,
        min_age_secs: f64,
        limit: i64,
    ) -> MetastoreResult<Vec<UnderReplicatedKey>> {
        let live = self.live_set(stale_after_secs).await?;
        let now = Self::now_ms();
        let age = (min_age_secs * 1000.0) as i64;
        let rf = replication_factor.max(0) as u64;
        let limit = limit.max(0) as usize;
        Ok(self
            .read(move |t| read::under_replicated_keys(t, rf, &live, now, age, limit))
            .await?
            .into_iter()
            .map(|(storage_key, live_holders)| UnderReplicatedKey {
                storage_key,
                live_holders: live_holders as i64,
            })
            .collect())
    }
}
