//! Node liveness without replicated heartbeats.
//!
//! Nodes heartbeat the Raft leader every few seconds; the leader keeps
//! last-seen times in memory only and answers each heartbeat with its
//! whole view, which every node caches. Liveness queries are therefore
//! local everywhere and keep working (aging) while no leader is
//! reachable. The durable registry only stores a coarse `last_seen`, so
//! the hour-scale dead-node expiry survives a failover.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Instant;

use serde::{Deserialize, Serialize};

/// What the leader answers a heartbeat with.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct LivenessView {
    /// Milliseconds since the leader last heard from each node.
    pub(crate) ages_ms: HashMap<String, u64>,
    /// The heartbeating node's draining flag.
    pub(crate) draining: bool,
    /// The leader's wall clock when it answered (for skew estimates).
    #[serde(default)]
    pub(crate) leader_now_ms: i64,
}

/// A heartbeat sent to the leader.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Heartbeat {
    pub(crate) node_id: String,
    pub(crate) roles: Vec<String>,
    pub(crate) address: Option<String>,
}

/// A durable `last_seen` this recent means the node was live under the
/// previous leader: the leader refreshes it every 5 minutes for live nodes.
const RECENT_MS: u64 = 6 * 60 * 1000;

#[derive(Default)]
struct LeaderSide {
    /// Term whose view `seen` belongs to.
    term: Option<u64>,
    seen: HashMap<String, Instant>,
}

#[derive(Default)]
pub(crate) struct Liveness {
    leader: Mutex<LeaderSide>,
    /// The last view received from a leader, and when.
    cached: Mutex<Option<(Instant, HashMap<String, u64>)>>,
    /// Estimated leader clock minus local clock, ms.
    skew_ms: std::sync::atomic::AtomicI64,
}

impl Liveness {
    /// On a new leadership term, seed the view from the durable registry:
    /// a node whose coarse `last_seen` is recent (it was live under the
    /// previous leader) starts as seen now, so an election doesn't make the
    /// cluster look dead; a node not seen for longer keeps its real age, so
    /// an election neither revives a dead node nor restarts its expiry.
    pub(crate) fn seed_term(
        &self,
        term: u64,
        registered: impl Iterator<Item = (String, i64)>,
        now_ms: i64,
    ) {
        let mut side = self.leader.lock().unwrap_or_else(|p| p.into_inner());
        if side.term != Some(term) {
            let now = Instant::now();
            side.term = Some(term);
            side.seen = registered
                .map(|(id, last_seen_ms)| {
                    let age_ms = (now_ms - last_seen_ms).max(0) as u64;
                    let seen = if age_ms <= RECENT_MS {
                        now
                    } else {
                        now.checked_sub(std::time::Duration::from_millis(age_ms)).unwrap_or(now)
                    };
                    (id, seen)
                })
                .collect();
        }
    }

    pub(crate) fn leader_record(&self, node: &str) {
        let mut side = self.leader.lock().unwrap_or_else(|p| p.into_inner());
        side.seen.insert(node.to_string(), Instant::now());
    }

    /// The leader's current view (ages in ms).
    pub(crate) fn leader_view(&self) -> HashMap<String, u64> {
        let side = self.leader.lock().unwrap_or_else(|p| p.into_inner());
        side.seen
            .iter()
            .map(|(id, at)| (id.clone(), at.elapsed().as_millis() as u64))
            .collect()
    }

    pub(crate) fn set_skew(&self, skew_ms: i64) {
        self.skew_ms.store(skew_ms, std::sync::atomic::Ordering::Relaxed);
    }

    pub(crate) fn clock_skew_ms(&self) -> i64 {
        self.skew_ms.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub(crate) fn set_cached(&self, ages_ms: HashMap<String, u64>) {
        *self.cached.lock().unwrap_or_else(|p| p.into_inner()) = Some((Instant::now(), ages_ms));
    }

    /// Age (seconds) of `node` as this node currently believes it, or
    /// `None` when it has no view of the node at all.
    pub(crate) fn age_secs(&self, node: &str, is_leader: bool) -> Option<f64> {
        if is_leader {
            let side = self.leader.lock().unwrap_or_else(|p| p.into_inner());
            if side.term.is_some() {
                return side.seen.get(node).map(|at| at.elapsed().as_secs_f64());
            }
        }
        let cached = self.cached.lock().unwrap_or_else(|p| p.into_inner());
        let (received, ages) = cached.as_ref()?;
        let age_ms = *ages.get(node)?;
        Some(age_ms as f64 / 1000.0 + received.elapsed().as_secs_f64())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn new_term_seeds_registered_nodes_as_live() {
        let l = Liveness::default();
        let now = 10_000_000;
        l.seed_term(3, [("a".to_string(), now - 60_000), ("dead".to_string(), now - 3_600_000)].into_iter(), now);
        assert!(l.age_secs("a", true).unwrap() < 1.0);
        assert!(l.age_secs("dead", true).unwrap() > 3_000.0, "an election doesn't revive a dead node");
        assert!(l.age_secs("zzz", true).is_none());
        // Re-seeding within the same term keeps observations.
        l.leader_record("c");
        l.seed_term(3, std::iter::empty(), now);
        assert!(l.age_secs("c", true).is_some());
    }

    #[test]
    fn followers_age_the_cached_view() {
        let l = Liveness::default();
        assert!(l.age_secs("a", false).is_none());
        l.set_cached([("a".to_string(), 2_000)].into_iter().collect());
        let age = l.age_secs("a", false).unwrap();
        assert!((2.0..3.0).contains(&age));
    }
}
