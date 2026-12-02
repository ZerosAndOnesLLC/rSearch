//! Control plane: the metastore's Raft leader runs the background jobs —
//! split merging, retention enforcement, garbage collection, repair, and
//! dead-node expiry. Every control-plane write carries the leadership
//! term (`LeadershipGuard`), so a deposed leader's in-flight work can never
//! commit; kill the leader and the next elected one takes over.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rsearch_common::config::{ControlConfig, RsearchConfig};
use rsearch_index::{IndexMapping, MappedSchema, SplitBuilder, SplitCache, SplitReader};
use rsearch_metastore::{LeadershipGuard, Metastore, NodeRecord, SplitRecord, UnderReplicatedKey};
use rsearch_storage::Storage;
use tracing::{error, info, warn};

/// Peer transfers per repair/drain pass that run concurrently. Each key's
/// metastore lookups and replicate calls are independent; running them
/// serially made drain throughput a function of per-key latency.
const REPAIR_DRAIN_CONCURRENCY: usize = 8;
/// Ceiling on drain batches processed per node per tick — bounds how long
/// one tick can run while still draining far faster than one batch/tick.
const DRAIN_BATCHES_PER_TICK: usize = 10;
/// Dynamic-field backfill scans in flight at once (#82): each opens a
/// split, a remote fetch on an object-store backend, so a serial batch
/// was bound by round trips rather than CPU.
const BACKFILL_SCAN_CONCURRENCY: usize = 4;
/// How often the full under-replication scan must run even with no
/// membership change — catches writes that never reached the factor.
const REPAIR_FULL_SCAN_SECS: u64 = 300;
/// Liveness-sensitive jobs (merge, repair, drain) wait this long after
/// leadership is acquired. On a cluster-wide cold start the winner's first
/// tick otherwise races the peers' registration: their heartbeat rows are
/// still stale, so objects they hold look unavailable — merges fail with
/// "object not found" and repair logs false "no live holder" alarms that
/// read exactly like data loss (#17). Peers heartbeat every 5s, so a few
/// multiples of that settles the membership view.
const LEADERSHIP_GRACE_SECS: u64 = 15;

pub struct ControlPlane {
    metastore: Metastore,
    storage: Arc<dyn Storage>,
    config: ControlConfig,
    node_id: String,
    work_dir: std::path::PathBuf,
    memory_budget: usize,
    /// Alert queries execute locally on the control leader.
    search: rsearch_search::SearchService,
    webhook: crate::webhook::WebhookClient,
    /// Present when the replicated storage backend is active: the leader
    /// re-replicates under-held objects between peers.
    replication: Option<ReplicationCtl>,
    /// Shared with the /metrics handler.
    metrics: Arc<crate::metrics::ControlMetrics>,
    /// Gates the O(object_locations) under-replication aggregation so
    /// healthy steady-state ticks don't pay a full-table scan every 15s.
    repair_scan: std::sync::Mutex<RepairScanState>,
    compaction: std::sync::Mutex<CompactionState>,
    /// Splits whose schema-upgrade rewrite failed, with the time of the
    /// failure: skipped for a while so one bad split can't consume the
    /// per-tick budget forever.
    schema_upgrade_failed: std::sync::Mutex<HashMap<String, std::time::Instant>>,
    /// Round-robin cursor for the merge job (#60): the stream_id last
    /// selected for a merge, so the next tick starts past it. In-memory
    /// only — fairness only needs to hold across one leader's consecutive
    /// ticks; a new leader restarts the rotation from the lowest id.
    merge_cursor: std::sync::atomic::AtomicI64,
    /// The leadership this controller acts under (None while follower).
    /// Every control-plane write carries it, so a deposed leader's work
    /// can never commit.
    guard: std::sync::Mutex<Option<LeadershipGuard>>,
    /// Metastore backups (leader): where, how often, how many, and whether
    /// to also copy them to the object store.
    backup: BackupCtl,
    /// Restore safe-mode progress (see `recovery_job`).
    recovery: std::sync::Mutex<RecoveryState>,
}

struct BackupCtl {
    dir: std::path::PathBuf,
    interval: Option<Duration>,
    keep: usize,
    to_object_store: bool,
    last: std::sync::Mutex<Option<std::time::Instant>>,
}

#[derive(Default)]
struct RecoveryState {
    /// When the missing-object check last ran.
    missing_checked: Option<std::time::Instant>,
    /// When the "still in safe mode" reminder was last logged.
    reminded: Option<std::time::Instant>,
}

/// How often safe mode re-checks split rows for missing objects (nodes
/// rejoining later drop their phantom placement rows as they reconcile).
const MISSING_CHECK_EVERY: Duration = Duration::from_secs(600);
/// Keys re-registered per tick.
const RECOVERY_BATCH: i64 = 1_000;

#[derive(Default)]
struct RepairScanState {
    /// Live-node set at the last scan; a change (death/join) triggers one.
    last_live: std::collections::BTreeSet<String>,
    last_scan: Option<std::time::Instant>,
    /// The previous scan found under-replicated keys — keep scanning every
    /// tick until a scan comes back clean.
    last_found_work: bool,
}

/// How often the compaction job re-scans the tombstone table for streams
/// that are due (a full scan; between scans it drains the streams found).
const COMPACTION_SCAN_EVERY: Duration = Duration::from_secs(60);

#[derive(Default)]
struct CompactionState {
    last_scan: Option<std::time::Instant>,
    /// Streams found due by the last scan, not yet fully visited (popped
    /// oldest-first).
    due: Vec<rsearch_metastore::StreamTombstoneStats>,
}

struct ReplicationCtl {
    client: rsearch_storage::PeerClient,
    replication_factor: i64,
    repair_stale_secs: f64,
}

impl ControlPlane {
    pub fn new(
        config: &RsearchConfig,
        metastore: Metastore,
        storage: Arc<dyn Storage>,
        cache: Arc<SplitCache>,
        metrics: Arc<crate::metrics::ControlMetrics>,
    ) -> anyhow::Result<Self> {
        let data_dir = std::path::PathBuf::from(&config.node.data_dir);
        let search =
            rsearch_search::SearchService::new(metastore.clone(), storage.clone(), cache.clone());
        let replication = if config.storage.backend == "replicated" {
            let ca = (!config.cluster.peer_ca_file.is_empty())
                .then_some(config.cluster.peer_ca_file.as_str());
            Some(ReplicationCtl {
                client: rsearch_storage::PeerClient::new(&config.cluster.internal_token, ca)
                    .map_err(|e| anyhow::anyhow!("building repair peer client: {e}"))?,
                replication_factor: config.storage.replication_factor as i64,
                repair_stale_secs: config.control.repair_stale_secs,
            })
        } else {
            None
        };
        Ok(Self {
            metastore,
            storage,
            config: config.control.clone(),
            node_id: config.node_id(),
            work_dir: data_dir.join("merge"),
            memory_budget: config.ingest.memory_budget_mb << 20,
            search,
            webhook: crate::webhook::WebhookClient::new(config.control.allow_insecure_webhooks)?,
            replication,
            metrics,
            repair_scan: std::sync::Mutex::new(RepairScanState::default()),
            compaction: std::sync::Mutex::new(CompactionState::default()),
            schema_upgrade_failed: std::sync::Mutex::new(HashMap::new()),
            merge_cursor: std::sync::atomic::AtomicI64::new(0),
            guard: std::sync::Mutex::new(None),
            backup: BackupCtl {
                dir: data_dir.join("meta-backup"),
                interval: (config.metastore.backup_interval_secs > 0)
                    .then(|| Duration::from_secs(config.metastore.backup_interval_secs)),
                keep: config.metastore.backup_keep,
                to_object_store: config.storage.backend == "s3",
                last: std::sync::Mutex::new(None),
            },
            recovery: std::sync::Mutex::new(RecoveryState::default()),
        })
    }

    /// Run forever: act as control leader while this node leads the
    /// metastore's Raft group.
    pub async fn run(self) {
        loop {
            let guard = match self.metastore.try_acquire_leadership().await {
                Ok(Some(guard)) => guard,
                Ok(None) => {
                    tokio::time::sleep(Duration::from_secs(self.config.interval_secs)).await;
                    continue;
                }
                Err(e) => {
                    warn!(error = %e, "leadership check failed");
                    tokio::time::sleep(Duration::from_secs(self.config.interval_secs)).await;
                    continue;
                }
            };
            info!(node = %self.node_id, term = guard.term, "acquired control leadership");
            *self.guard.lock().unwrap() = Some(guard);
            self.metrics.leader.store(true, std::sync::atomic::Ordering::Relaxed);
            let leader_since = std::time::Instant::now();
            loop {
                self.tick(leader_since).await;
                // `_forcemerge` cuts the wait short.
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(self.config.interval_secs)) => {}
                    _ = self.metrics.wake.notified() => {}
                }
                if !self.metastore.leadership_alive(&guard).await {
                    warn!(term = guard.term, "metastore leadership lost; abdicating");
                    break;
                }
            }
            *self.guard.lock().unwrap() = None;
            self.metrics.leader.store(false, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// The leadership the current tick runs under.
    fn guard(&self) -> anyhow::Result<LeadershipGuard> {
        (*self.guard.lock().unwrap()).ok_or_else(|| anyhow::anyhow!("not the control leader"))
    }

    /// Re-confirm leadership with a quorum before a destructive side
    /// effect outside the metastore (deleting objects): a deposed leader
    /// that has not noticed yet must not delete what the new one tracks.
    async fn confirm_leader(&self) -> anyhow::Result<LeadershipGuard> {
        let guard = self.guard()?;
        if !self.metastore.leadership_alive(&guard).await {
            anyhow::bail!("control leadership lost (term {})", guard.term);
        }
        Ok(guard)
    }

    async fn tick(&self, leader_since: std::time::Instant) {
        // Jobs that read peer liveness wait out the registration race on
        // a fresh leadership (#17); time-based jobs (retention, GC,
        // orphan sweeps, alerts) don't depend on the membership view and
        // run from the first tick.
        if let Err(e) = self.backup_job().await {
            error!(error = %e, "metastore backup failed");
        }
        // Restore safe mode: no job that deletes or retires data runs until
        // the split files newer than the restored backup are re-registered.
        // An unreadable flag counts as "on" — the conservative side.
        let safe = match self.metastore.safe_mode().await {
            Ok(on) => on,
            Err(e) => {
                warn!(error = %e, "reading safe mode failed; pausing destructive jobs");
                true
            }
        };
        if safe {
            if let Err(e) = self.recovery_job().await {
                error!(error = %e, "safe-mode recovery pass failed");
            }
            if let Err(e) = self.alert_job().await {
                error!(error = %e, "alert job failed");
            }
            return;
        }
        *self.recovery.lock().unwrap() = RecoveryState::default();
        let settled = leader_since.elapsed().as_secs() >= LEADERSHIP_GRACE_SECS;
        if !settled {
            info!(
                grace_secs = LEADERSHIP_GRACE_SECS,
                "fresh leadership: deferring merge/repair/drain until peers heartbeat"
            );
        }
        if settled && let Err(e) = self.merge_job().await {
            error!(error = %e, "merge job failed");
        }
        if settled && let Err(e) = self.compaction_job().await {
            error!(error = %e, "compaction job failed");
        }
        if settled && let Err(e) = self.schema_upgrade_job().await {
            error!(error = %e, "schema upgrade job failed");
        }
        if let Err(e) = self.tombstone_purge_job().await {
            error!(error = %e, "tombstone purge failed");
        }
        if let Err(e) = self.retention_job().await {
            error!(error = %e, "retention job failed");
        }
        if let Err(e) = self.staged_orphan_job().await {
            error!(error = %e, "staged-orphan sweep failed");
        }
        // Needs the settled membership view: with peers' heartbeat rows
        // still stale, every remote copy would be skipped and needlessly
        // orphaned on its node.
        if settled && let Err(e) = self.stray_object_job().await {
            error!(error = %e, "stray-object sweep failed");
        }
        if let Err(e) = self.gc_job().await {
            error!(error = %e, "gc job failed");
        }
        if let Err(e) = self.stream_purge_job().await {
            error!(error = %e, "stream purge failed");
        }
        if let Err(e) = self.dynamic_fields_backfill_job().await {
            error!(error = %e, "dynamic-fields backfill failed");
        }
        if let Err(e) = self.metastore.purge_expired_scrolls().await {
            error!(error = %e, "scroll expiry sweep failed");
        }
        if let Err(e) = async { self.metastore.expire_dead_nodes(&self.guard()?, 3600.0).await.map_err(anyhow::Error::from) }.await {
            error!(error = %e, "node expiry failed");
        }
        if settled && let Err(e) = self.repair_job().await {
            error!(error = %e, "repair job failed");
        }
        if settled && let Err(e) = self.drain_job().await {
            error!(error = %e, "drain job failed");
        }
        if let Err(e) = self.alert_job().await {
            error!(error = %e, "alert job failed");
        }
    }

    /// Re-replicate objects held by fewer than replication_factor live
    /// nodes (replicated backend only). Most-endangered keys first; each
    /// copy is a leader-instructed pull on the target so the transfer
    /// streams peer-to-peer, never through the leader.
    async fn repair_job(&self) -> anyhow::Result<()> {
        use futures::stream::{self, StreamExt};
        let Some(ctl) = &self.replication else {
            return Ok(());
        };
        // The under-replication query aggregates the whole placement
        // table, so a healthy cluster shouldn't pay it every tick: scan
        // when the live-node set changed (a node died or joined), while
        // the previous scan still found work, and on a periodic deadline
        // (catches writes that never reached the factor with no
        // membership change at all).
        let nodes = self.metastore.list_nodes().await?;
        let live: std::collections::BTreeSet<String> = nodes
            .into_iter()
            .filter(|n| n.heartbeat_age_secs < ctl.repair_stale_secs)
            .map(|n| n.id)
            .collect();
        {
            let mut scan = self.repair_scan.lock().unwrap();
            let deadline_due = scan
                .last_scan
                .map(|at| at.elapsed().as_secs() >= REPAIR_FULL_SCAN_SECS)
                .unwrap_or(true);
            if live == scan.last_live && !scan.last_found_work && !deadline_due {
                return Ok(());
            }
            scan.last_live = live;
            scan.last_scan = Some(std::time::Instant::now());
        }
        // repair_stale_secs doubles as the fresh-write grace: a key whose
        // newest row is younger may still be mid-push (quorum acks detach
        // the remaining replica pushes).
        let under = self
            .metastore
            .under_replicated_keys(
                ctl.replication_factor,
                ctl.repair_stale_secs,
                ctl.repair_stale_secs,
                20,
            )
            .await?;
        self.metrics
            .repair_pending_keys
            .store(under.len() as u64, std::sync::atomic::Ordering::Relaxed);
        self.repair_scan.lock().unwrap().last_found_work = !under.is_empty();
        // Keys repair independently; bounded concurrency overlaps their
        // metastore lookups and peer transfers instead of running the
        // whole batch serially.
        let futs: Vec<_> = under
            .iter()
            .map(|entry| async move {
                if let Err(e) = self.repair_one(ctl, entry).await {
                    warn!(key = %entry.storage_key, error = %e, "repair: key failed");
                }
            })
            .collect();
        stream::iter(futs)
            .buffer_unordered(REPAIR_DRAIN_CONCURRENCY)
            .collect::<Vec<()>>()
            .await;
        Ok(())
    }

    async fn repair_one(
        &self,
        ctl: &ReplicationCtl,
        entry: &UnderReplicatedKey,
    ) -> anyhow::Result<()> {
        let key = &entry.storage_key;
        // Holders must be reachable *now* to serve as copy sources.
        let holders = self.metastore.live_holders_of(key, 30.0).await?;
        let Some(source) = holders.iter().find_map(|h| h.address.as_deref()) else {
            warn!(key, "repair: no live holder — object currently unavailable");
            return Ok(());
        };
        let missing = (ctl.replication_factor as usize).saturating_sub(holders.len());
        if missing == 0 {
            return Ok(());
        }
        let exclude: Vec<String> = holders.iter().map(|h| h.id.clone()).collect();
        let mut targets = self
            .metastore
            .replication_targets(30.0, &exclude, missing as i64, false)
            .await?;
        if targets.len() < missing {
            // Last resort: a draining node beats losing the last copy.
            // The drain job moves the copy off again once a real
            // target exists (#4).
            let mut exclude_more = exclude.clone();
            exclude_more.extend(targets.iter().map(|t| t.id.clone()));
            let fallback = self
                .metastore
                .replication_targets(
                    30.0,
                    &exclude_more,
                    (missing - targets.len()) as i64,
                    true,
                )
                .await?;
            for target in fallback {
                warn!(
                    key,
                    target = %target.id,
                    "repair: using draining node as last-resort copy target"
                );
                targets.push(target);
            }
        }
        if targets.is_empty() {
            // Even draining nodes were considered above, so this means
            // every live node already holds a copy — the cluster is
            // simply short of nodes for the factor.
            warn!(
                key,
                live_holders = holders.len(),
                missing,
                "repair: no eligible target nodes — every live node \
                 already holds a copy"
            );
            return Ok(());
        }
        for target in targets {
            let Some(target_addr) = target.address.as_deref() else { continue };
            match tokio::time::timeout(
                Duration::from_secs(600),
                ctl.client.replicate(target_addr, key, source),
            )
            .await
            {
                Ok(Ok(())) => {
                    self.metrics
                        .repair_copies_restored
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    info!(key, target = %target.id, "repair: copy restored");
                }
                Ok(Err(e)) => {
                    self.metrics
                        .repair_failures
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    warn!(key, target = %target.id, error = %e, "repair: replicate failed");
                }
                Err(_) => {
                    self.metrics
                        .repair_failures
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    warn!(key, target = %target.id, "repair: replicate timed out");
                }
            }
        }
        Ok(())
    }

    /// Run due alerts: count hits over the window, compare, fire webhook.
    async fn alert_job(&self) -> anyhow::Result<()> {
        let due = self.metastore.due_alerts().await?;
        for alert in due {
            let now_ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_millis() as i64)
                .unwrap_or(0);
            let window_start = now_ms - alert.window_secs * 1000;
            let mut filters = vec![serde_json::json!({
                "range": {"@timestamp": {"gte": window_start, "lte": now_ms}}
            })];
            if alert.query.as_object().map(|o| !o.is_empty()).unwrap_or(false) {
                filters.push(alert.query.clone());
            }
            let body = serde_json::json!({
                "query": {"bool": {"filter": filters}},
                "size": 0,
            });
            let count = match rsearch_search::SearchRequest::parse(&alert.stream, &body) {
                Ok(request) => match self.search.search(request).await {
                    Ok(result) => result["hits"]["total"]["value"].as_i64().unwrap_or(0),
                    Err(e) => {
                        self.metastore
                            .record_alert_run(&alert.name, &format!("error: {e}"), None)
                            .await?;
                        continue;
                    }
                },
                Err(e) => {
                    self.metastore
                        .record_alert_run(&alert.name, &format!("error: {e}"), None)
                        .await?;
                    continue;
                }
            };
            let triggered = match alert.condition_op.as_str() {
                "lt" => count < alert.threshold,
                _ => count > alert.threshold,
            };
            let status = if triggered {
                let payload = serde_json::json!({
                    "alert": alert.name,
                    "stream": alert.stream,
                    "count": count,
                    "condition": format!("count {} {}", alert.condition_op, alert.threshold),
                    "window_secs": alert.window_secs,
                    "timestamp_millis": now_ms,
                    "node": self.node_id,
                });
                match self.webhook.post_json(&alert.webhook_url, &payload).await {
                    Ok(status_code) => {
                        info!(alert = %alert.name, count, status_code, "alert fired");
                        "fired".to_string()
                    }
                    Err(e) => {
                        warn!(alert = %alert.name, error = %e, "webhook delivery failed");
                        format!("webhook_error: {e}")
                    }
                }
            } else {
                "ok".to_string()
            };
            self.metastore
                .record_alert_run(&alert.name, &status, Some(count))
                .await?;
        }
        Ok(())
    }

    /// Copy objects off draining nodes (replicated backend only). Each
    /// key gets `replication_factor` copies on non-draining live nodes,
    /// then the draining node's placement row is dropped; once a node has
    /// no rows left it can be shut down. The node keeps serving reads the
    /// whole time, so there is no availability dip.
    async fn drain_job(&self) -> anyhow::Result<()> {
        use futures::stream::{self, StreamExt};
        let nodes = self.metastore.list_nodes().await?;
        // A draining flag outliving the warn window is likely a forgotten
        // DELETE: the node looks healthy but silently takes no writes and
        // no new copies (#4). Warn every tick until cleared.
        for node in nodes.iter().filter(|n| n.draining) {
            if let Some(age) = node.draining_since_secs
                && age > self.config.drain_warn_secs
            {
                warn!(
                    node = %node.id,
                    draining_hours = format!("{:.1}", age / 3600.0),
                    "node has been draining for a long time — it takes no \
                     writes or repair copies; if unintended, clear with \
                     DELETE /_rsearch/nodes/{{id}}/drain"
                );
            }
        }
        let Some(ctl) = &self.replication else {
            return Ok(());
        };
        let factor = ctl.replication_factor as usize;
        for node in nodes.iter().filter(|n| n.draining) {
            // Multiple batches per tick with concurrent per-key transfers;
            // one serial 50-key batch per 15s tick made draining a large
            // node take days. A batch with any stuck key stops until the
            // next tick rather than re-fetching the same keys in a loop.
            for _ in 0..DRAIN_BATCHES_PER_TICK {
                let keys = self.metastore.locations_on_node(&node.id, 50).await?;
                if keys.is_empty() {
                    info!(node = %node.id, "drain complete: node holds no objects and can be shut down");
                    break;
                }
                let futs: Vec<_> = keys
                    .iter()
                    .map(|key| async move {
                        match self.drain_one(ctl, node, factor, key).await {
                            Ok(moved) => moved,
                            Err(e) => {
                                warn!(key = %key, error = %e, "drain: key failed");
                                false
                            }
                        }
                    })
                    .collect();
                let results: Vec<bool> = stream::iter(futs)
                    .buffer_unordered(REPAIR_DRAIN_CONCURRENCY)
                    .collect()
                    .await;
                if results.iter().any(|moved| !moved) {
                    break;
                }
            }
        }
        Ok(())
    }

    /// Drain a single key off `node`: ensure `factor` copies exist on
    /// non-draining nodes, then drop the draining node's copy. Returns
    /// whether the node's placement row for the key is gone.
    async fn drain_one(
        &self,
        ctl: &ReplicationCtl,
        node: &NodeRecord,
        factor: usize,
        key: &str,
    ) -> anyhow::Result<bool> {
        let holders = self.metastore.live_holders_of(key, 30.0).await?;
        let Some(source) = holders.iter().find_map(|h| h.address.as_deref()) else {
            warn!(key, "drain: no live holder to copy from; skipping");
            return Ok(false);
        };
        // Copies already safe on nodes that are staying.
        let mut safe = holders.iter().filter(|h| !h.draining).count();
        if safe < factor {
            let exclude: Vec<String> = holders.iter().map(|h| h.id.clone()).collect();
            let targets = self
                .metastore
                .replication_targets(30.0, &exclude, (factor - safe) as i64, false)
                .await?;
            for target in targets {
                let Some(addr) = target.address.as_deref() else { continue };
                match tokio::time::timeout(
                    Duration::from_secs(600),
                    ctl.client.replicate(addr, key, source),
                )
                .await
                {
                    Ok(Ok(())) => {
                        safe += 1;
                        self.metrics
                            .drain_copies_moved
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        info!(key, target = %target.id, "drain: copy moved");
                    }
                    Ok(Err(e)) => {
                        self.metrics
                            .drain_failures
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        warn!(key, target = %target.id, error = %e, "drain: replicate failed");
                    }
                    Err(_) => {
                        self.metrics
                            .drain_failures
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        warn!(key, target = %target.id, "drain: replicate timed out");
                    }
                }
            }
        }
        if safe >= factor {
            // Prefer a peer DELETE: the draining node drops the
            // file AND its own row, so the disk space returns and
            // an undrained node can't later serve cluster-deleted
            // objects from leftovers. Fall back to just the row if
            // the node is unreachable.
            self.confirm_leader().await?;
            let deleted = match node.address.as_deref() {
                Some(addr) => ctl.client.delete(addr, key).await.is_ok(),
                None => false,
            };
            if !deleted {
                self.metastore.remove_object_location(key, &node.id).await?;
            }
            Ok(true)
        } else {
            warn!(
                key,
                node = %node.id,
                safe,
                factor,
                "drain: not enough non-draining nodes to hold the factor"
            );
            Ok(false)
        }
    }

    /// Combine groups of >= 2 published splits below the merge target
    /// into single splits, up to `merges_per_tick` per tick (#61).
    /// Streams are serviced round-robin (#60): each merge goes to the
    /// first eligible stream past the last one selected, wrapping around,
    /// so every backlogged stream gets a turn regardless of its stream_id
    /// or how old its data is. Merges run serially — peak memory stays
    /// one writer budget — and candidates are re-fetched between merges,
    /// since each one changes the published set.
    async fn merge_job(&self) -> anyhow::Result<()> {
        use std::sync::atomic::Ordering;
        let target_bytes = self.merge_target_bytes();
        for _ in 0..self.config.merges_per_tick.max(1) {
            let small = self
                .metastore
                .small_published_splits(target_bytes, MERGE_WINDOW_PER_STREAM)
                .await?;
            let cursor = self.merge_cursor.load(Ordering::Relaxed);
            let Some((stream_id, group)) =
                select_merge_group(&small, target_bytes, self.config.merge_max_group, cursor)
            else {
                break;
            };
            // Advance before merging, so a stream whose merges keep
            // failing can't wedge the rotation on itself.
            self.merge_cursor.store(stream_id, Ordering::Relaxed);

            let stream = self.metastore.get_stream_by_id(stream_id).await?;
            let _running = RunningMerge::start(&self.metrics, &stream.name);
            info!(
                stream = %stream.name,
                splits = group.len(),
                docs = group.iter().map(|s| s.doc_count).sum::<i64>(),
                "merging small splits"
            );
            // A merge is also a compaction: document-mode streams drop
            // their tombstoned versions on the way through.
            let tombstones = self.stream_tombstones(&stream).await?;
            let group_refs: Vec<&SplitRecord> = group.to_vec();
            let rebuilt = self.rebuild_splits(&stream, &group_refs, &tombstones).await?;
            match rebuilt {
                Some(new_split_id) => info!(
                    merged_into = %new_split_id,
                    sources = group.len(),
                    "merge complete"
                ),
                None => info!(sources = group.len(), "merge: every document was tombstoned; sources dropped"),
            }
        }
        Ok(())
    }

    /// The full tombstone list of a stream (ascending by seq), empty for
    /// log streams. Paged out of the metastore; compaction keeps it small.
    async fn stream_tombstones(
        &self,
        stream: &rsearch_metastore::StreamRecord,
    ) -> anyhow::Result<Vec<rsearch_index::Tombstone>> {
        if !stream.is_document_mode() {
            return Ok(Vec::new());
        }
        const PAGE: i64 = 10_000;
        let mut out = Vec::new();
        let mut after = 0;
        loop {
            let page = self.metastore.tombstones_since(stream.id, after, PAGE).await?;
            let done = (page.len() as i64) < PAGE;
            if let Some(last) = page.last() {
                after = last.seq;
            }
            out.extend(page.into_iter().map(|t| rsearch_index::Tombstone {
                seq: t.seq,
                doc_id: t.doc_id,
                before_seq: t.before_seq,
            }));
            if done {
                return Ok(out);
            }
        }
    }

    /// Re-index `sources` into one new split with `tombstones` applied
    /// (hidden versions skipped), publish it and mark the sources for
    /// delete atomically. Returns the new split id, or None when nothing
    /// survived (the sources are then simply marked for delete).
    async fn rebuild_splits(
        &self,
        stream: &rsearch_metastore::StreamRecord,
        sources: &[&SplitRecord],
        tombstones: &[rsearch_index::Tombstone],
    ) -> anyhow::Result<Option<String>> {
        let stream_id = stream.id;
        let mapping = IndexMapping::from_json(&stream.mapping).unwrap_or_default();
        let schema = MappedSchema::build(mapping);
        let applied_through = tombstones.last().map(|t| t.seq).unwrap_or(0);

        // Stream every source split's docs straight into the new builder,
        // one split at a time on blocking threads. Peak memory is one doc
        // plus the Tantivy writer budget — the merge group's parsed corpus
        // (GBs at default config) is never materialized.
        let stream_name = stream.name.clone();
        let work_dir = self.work_dir.clone();
        let budget = self.memory_budget;
        let mut builder = tokio::task::spawn_blocking(move || {
            SplitBuilder::new(stream_name, schema, &work_dir, budget)
        })
        .await??;
        let mut skipped_total = 0u64;
        for split in sources {
            let reader = Arc::new(
                SplitReader::open_for_scan(self.storage.clone(), &split.storage_key).await?,
            );
            // Tombstones this split already applied (an earlier rebuild)
            // hide nothing in it; skip their lookups.
            reader.seed_applied_through(split.tombstone_seq_applied);
            let tombstones = tombstones.to_vec();
            let (next_builder, skipped) = tokio::task::spawn_blocking(move || {
                let exclusions = reader.apply_tombstones(&tombstones)?;
                let skipped = exclusions.len() as u64;
                reader.for_each_doc(
                    |segment_ord, doc_id| exclusions.contains(segment_ord, doc_id),
                    |doc| {
                        // Docs lacking their own timestamp keep the
                        // original one via the fallback. Identity is
                        // preserved; legacy docs (no id) get a fresh one at
                        // sequence 0.
                        let identity = match doc.id {
                            Some(id) => rsearch_index::DocIdentity::new(id, doc.seq),
                            None => rsearch_index::DocIdentity::generated(),
                        };
                        builder.add_document(
                            doc.json,
                            None,
                            &identity,
                            rsearch_index::DateTime::from_timestamp_millis(doc.timestamp_millis),
                        )
                    },
                )?;
                Ok::<_, rsearch_index::IndexError>((builder, skipped))
            })
            .await??;
            builder = next_builder;
            skipped_total += skipped;
        }
        let old_ids: Vec<String> = sources.iter().map(|s| s.split_id.clone()).collect();
        if builder.doc_count() == 0 {
            // Everything was tombstoned: no replacement split to publish.
            self.metastore.mark_splits_for_delete(&self.guard()?, &old_ids).await?;
            self.metrics
                .compacted_docs
                .fetch_add(skipped_total, std::sync::atomic::Ordering::Relaxed);
            return Ok(None);
        }
        let packaged = tokio::task::spawn_blocking(move || builder.finish()).await??;

        let key = format!("streams/{}/{}.split", stream.name, packaged.meta.split_id);
        self.storage.put_file(&key, &packaged.file_path).await?;
        self.metastore
            .stage_split(&rsearch_metastore::NewSplit {
                split_id: &packaged.meta.split_id,
                stream_id,
                storage_key: &key,
                doc_count: packaged.meta.doc_count as i64,
                size_bytes: packaged.size_bytes as i64,
                time_start_millis: packaged.meta.time_start_millis,
                time_end_millis: packaged.meta.time_end_millis,
                footer_len: packaged.footer_len as i64,
                created_by: Some(&self.node_id),
                seq_min: packaged.meta.seq_min,
                seq_max: packaged.meta.seq_max,
                tombstone_seq_applied: applied_through,
                schema_version: packaged.meta.schema_version as i32,
                dynamic_fields: packaged
                    .meta
                    .dynamic_fields
                    .as_ref()
                    .map(|f| serde_json::to_value(f).unwrap_or(serde_json::Value::Null)),
            })
            .await?;
        self.metastore
            .swap_splits(&self.guard()?, &old_ids, &packaged.meta.split_id)
            .await?;
        if skipped_total > 0 {
            self.metrics
                .compacted_docs
                .fetch_add(skipped_total, std::sync::atomic::Ordering::Relaxed);
        }
        Ok(Some(packaged.meta.split_id))
    }

    /// Document-mode compaction: once a stream has accumulated
    /// `compact_min_tombstones` (or its oldest tombstone is past
    /// `compact_max_age_secs`), visit its published splits that haven't
    /// applied the current tombstones. A split with nothing to hide is
    /// just marked up to date (no rewrite); one with hidden versions is
    /// rewritten without them. Bounded per tick so a big backlog drains
    /// over several ticks without starving the other jobs.
    async fn compaction_job(&self) -> anyhow::Result<()> {
        // The rollup is a full scan of the tombstone table; it only needs
        // to run every few ticks, and a tick that has nothing due after the
        // last scan skips it. Streams found due are drained over the
        // following ticks without re-scanning.
        // Scan cadence: no finer than the age trigger needs, at most
        // every COMPACTION_SCAN_EVERY.
        let scan_every = Duration::from_secs_f64(self.config.compact_max_age_secs.max(1.0))
            .min(COMPACTION_SCAN_EVERY);
        let need_scan = {
            let state = self.compaction.lock().unwrap();
            state.due.is_empty()
                && state
                    .last_scan
                    .is_none_or(|at| at.elapsed() >= scan_every)
        };
        if need_scan {
            let stats = self.metastore.tombstone_stats().await?;
            self.metrics.tombstones_pending.store(
                stats.iter().map(|s| s.count as u64).sum(),
                std::sync::atomic::Ordering::Relaxed,
            );
            let mut due: Vec<_> = stats
                .into_iter()
                .filter(|stat| {
                    stat.count >= self.config.compact_min_tombstones
                        || stat.oldest_age_secs >= self.config.compact_max_age_secs
                })
                .collect();
            due.reverse(); // pop() yields oldest first
            let mut state = self.compaction.lock().unwrap();
            state.last_scan = Some(std::time::Instant::now());
            state.due = due;
        }
        let mut stats = std::mem::take(&mut self.compaction.lock().unwrap().due);
        let mut budget = self.config.compact_splits_per_tick.max(1);
        while let Some(stat) = stats.pop() {
            if budget <= 0 {
                // Put it back for the next tick.
                stats.push(stat);
                break;
            }
            let stream = match self.metastore.get_stream_by_id(stat.stream_id).await {
                Ok(stream) => stream,
                Err(rsearch_metastore::MetastoreError::StreamNotFound(_)) => continue,
                Err(e) => return Err(e.into()),
            };
            if !stream.is_document_mode() {
                continue;
            }
            let candidates = self
                .metastore
                .splits_needing_compaction(stream.id, stat.max_seq, budget)
                .await?;
            if candidates.is_empty() {
                continue;
            }
            // More work may remain for this stream after the budget; it is
            // re-evaluated on the next scan.
            let tombstones = self.stream_tombstones(&stream).await?;
            let applied_through = tombstones.last().map(|t| t.seq).unwrap_or(0);
            for split in &candidates {
                budget -= 1;
                self.compact_split(&stream, split, &tombstones, applied_through).await;
            }
            if budget <= 0 {
                // Budget exhausted on this stream: it stays due so the next
                // tick continues where this one stopped.
                stats.push(stat);
                break;
            }
        }
        self.compaction.lock().unwrap().due = stats;
        Ok(())
    }

    /// One split's compaction step: mark up to date when nothing is hidden,
    /// otherwise rewrite without the hidden versions.
    async fn compact_split(
        &self,
        stream: &rsearch_metastore::StreamRecord,
        split: &SplitRecord,
        tombstones: &[rsearch_index::Tombstone],
        applied_through: i64,
    ) {
        let step = async {
            // Cheap check first: does this split hold anything hidden by
            // tombstones newer than the ones it already applied?
            let reader = Arc::new(
                SplitReader::open_for_scan(self.storage.clone(), &split.storage_key).await?,
            );
            reader.seed_applied_through(split.tombstone_seq_applied);
            let list = tombstones.to_vec();
            let hidden = tokio::task::spawn_blocking(move || {
                reader.apply_tombstones(&list).map(|set| set.len())
            })
            .await??;
            if hidden == 0 {
                self.metastore
                    .mark_tombstones_applied(&self.guard()?, &split.split_id, applied_through)
                    .await?;
                return Ok(());
            }
            info!(
                stream = %stream.name,
                split_id = %split.split_id,
                hidden,
                docs = split.doc_count,
                "compacting split"
            );
            self.rebuild_splits(stream, &[split], tombstones).await?;
            self.metrics
                .compactions
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok::<_, anyhow::Error>(())
        };
        // A failure is most likely the split being merged/deleted under us
        // (swap conflict); the next scan re-evaluates.
        if let Err(e) = step.await {
            warn!(split_id = %split.split_id, error = %e, "compaction step failed");
        }
    }

    /// Rewrite published splits built under a layout older than
    /// `CURRENT_SCHEMA_VERSION` (issue #66): after an upgrade the corpus
    /// converges on one analyzer and every split gains the `.keyword`
    /// view without operator action. Bounded per tick, newest data first.
    /// A split whose rewrite fails is skipped for a while so it cannot
    /// pin the whole budget every tick.
    async fn schema_upgrade_job(&self) -> anyhow::Result<()> {
        const RETRY_AFTER: Duration = Duration::from_secs(3600);
        let budget = self.config.schema_upgrade_splits_per_tick;
        if budget <= 0 {
            return Ok(());
        }
        let current = rsearch_index::CURRENT_SCHEMA_VERSION as i32;
        let skipped: Vec<String> = {
            let mut failed = self.schema_upgrade_failed.lock().unwrap();
            failed.retain(|_, at| at.elapsed() < RETRY_AFTER);
            failed.keys().cloned().collect()
        };
        let candidates = self
            .metastore
            .splits_below_schema_version(current, budget + skipped.len() as i64)
            .await?;
        let mut streams: HashMap<i64, Option<rsearch_metastore::StreamRecord>> = HashMap::new();
        let mut done = 0;
        for split in candidates.iter().filter(|s| !skipped.contains(&s.split_id)) {
            if done >= budget {
                break;
            }
            done += 1;
            let stream = match streams.entry(split.stream_id) {
                std::collections::hash_map::Entry::Occupied(e) => e.get().clone(),
                std::collections::hash_map::Entry::Vacant(e) => {
                    let fetched = match self.metastore.get_stream_by_id(split.stream_id).await {
                        Ok(stream) => Some(stream),
                        Err(rsearch_metastore::MetastoreError::StreamNotFound(_)) => None,
                        Err(e) => return Err(e.into()),
                    };
                    e.insert(fetched).clone()
                }
            };
            let Some(stream) = stream else { continue };
            let step = async {
                let tombstones = self.stream_tombstones(&stream).await?;
                info!(
                    stream = %stream.name,
                    split_id = %split.split_id,
                    from_version = split.schema_version,
                    to_version = current,
                    docs = split.doc_count,
                    "rewriting split to the current schema version"
                );
                self.rebuild_splits(&stream, &[split], &tombstones).await?;
                self.metrics
                    .schema_upgrades
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Ok::<_, anyhow::Error>(())
            };
            // Most likely the split was merged or deleted under us; a
            // persistent failure (unreadable split) is retried later.
            if let Err(e) = step.await {
                warn!(split_id = %split.split_id, error = %e, "schema upgrade step failed");
                self.schema_upgrade_failed
                    .lock()
                    .unwrap()
                    .insert(split.split_id.clone(), std::time::Instant::now());
            }
        }
        Ok(())
    }

    /// Purge tombstones no split can still need (see
    /// `Metastore::purge_tombstones`); bounded per tick.
    async fn tombstone_purge_job(&self) -> anyhow::Result<()> {
        const BATCH: i64 = 10_000;
        let purged = self
            .metastore
            .purge_tombstones(&self.guard()?, self.config.tombstone_purge_grace_secs, BATCH)
            .await?;
        if purged > 0 {
            self.metrics
                .tombstones_purged
                .fetch_add(purged, std::sync::atomic::Ordering::Relaxed);
            info!(purged, "tombstones purged");
        }
        Ok(())
    }

    /// Sweep splits stuck in `staged` (crash between stage and publish):
    /// mark them for deletion so the GC job removes the orphaned object
    /// and row (M5).
    async fn staged_orphan_job(&self) -> anyhow::Result<()> {
        let stale = self
            .metastore
            .stale_staged_splits(self.config.staged_orphan_secs, 100)
            .await?;
        if stale.is_empty() {
            return Ok(());
        }
        let ids: Vec<String> = stale.iter().map(|s| s.split_id.clone()).collect();
        let marked = self.metastore.mark_splits_for_delete(&self.guard()?, &ids).await?;
        info!(marked, "swept orphaned staged splits for deletion");
        Ok(())
    }

    async fn retention_job(&self) -> anyhow::Result<()> {
        const BATCH: i64 = 10_000;
        let now_millis = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        // Batched: enabling retention on a large old stream marks its
        // whole backlog without ever holding millions of ids in memory.
        loop {
            let expired = self.metastore.expired_splits(now_millis, BATCH).await?;
            if expired.is_empty() {
                break;
            }
            let finished = (expired.len() as i64) < BATCH;
            let marked = self.metastore.mark_splits_for_delete(&self.guard()?, &expired).await?;
            info!(marked, "retention: expired splits marked for delete");
            if finished {
                break;
            }
        }
        Ok(())
    }

    /// Merged splits aim for this size; splits at or above it are never
    /// merge candidates (#49). `merge_min_mb` is the deprecated older
    /// name for the ceiling — the max keeps configs that raised it
    /// behaving as before.
    fn merge_target_bytes(&self) -> i64 {
        self.config.merge_target_mb.max(self.config.merge_min_mb) << 20
    }

    /// Delete objects whose placement rows outlived their split row
    /// (#50). A crash between the storage put and the split-row insert —
    /// or a partial cluster delete — leaves `object_locations` rows and
    /// real files that nothing else collects: GC walks `splits`, and the
    /// node-local reconcile sweep skips any key that still has a
    /// placement row, so the row pins the file and the file pins the
    /// row. The storage delete drops peer copies, the local file, and
    /// every placement row; copies on currently-dead nodes become plain
    /// orphans their own reconcile sweep removes after its grace.
    /// Replicated backend only; `staged_orphan_secs` doubles as the age
    /// floor since it already bounds the same crashed-flush window.
    async fn stray_object_job(&self) -> anyhow::Result<()> {
        if self.replication.is_none() {
            return Ok(());
        }
        let strays = self
            .metastore
            .stray_object_keys(self.config.staged_orphan_secs, 50)
            .await?;
        for key in strays {
            self.confirm_leader().await?;
            match self.storage.delete(&key).await {
                Ok(()) => {
                    self.metrics
                        .stray_objects_deleted
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    info!(key, "stray sweep: deleted object whose placement rows had no split row");
                }
                Err(e) => warn!(key, error = %e, "stray sweep: delete failed"),
            }
        }
        Ok(())
    }

    /// Record the unmapped-field inventory of splits registered before
    /// it was tracked (#76): each is opened once and its `_dynamic` term
    /// dictionary skip-scanned, newest data first,
    /// `control.dynamic_fields_backfill_splits_per_tick` per tick (#82).
    /// The scans are remote fetches on an object-store backend, so a
    /// batch runs `BACKFILL_SCAN_CONCURRENCY` of them at a time. Until a
    /// split is reached, `_mapping` omits the dynamic fields only it
    /// holds.
    async fn dynamic_fields_backfill_job(&self) -> anyhow::Result<()> {
        use futures::stream::{self, StreamExt};
        let budget = self.config.dynamic_fields_backfill_splits_per_tick;
        if budget <= 0 {
            return Ok(());
        }
        let candidates = self.metastore.splits_without_dynamic_fields(budget).await?;
        let scans = stream::iter(candidates)
            .map(|split| async move {
                let scanned = async {
                    let reader =
                        SplitReader::open_for_scan(self.storage.clone(), &split.storage_key)
                            .await?;
                    tokio::task::spawn_blocking(move || reader.dynamic_field_types())
                        .await
                        .map_err(|e| rsearch_index::IndexError::InvalidDocument(e.to_string()))?
                }
                .await;
                (split, scanned)
            })
            .buffer_unordered(BACKFILL_SCAN_CONCURRENCY)
            .collect::<Vec<_>>()
            .await;
        for (split, scanned) in scans {
            let inventory = match scanned {
                Ok(fields) => serde_json::to_value(fields)?,
                // A malformed split will never scan: record an empty
                // inventory so it does not pin the budget every tick (a
                // rewrite — merge, compaction — records the real one).
                // Anything else (storage, I/O) is transient: leave the
                // row NULL and retry next tick.
                Err(rsearch_index::IndexError::InvalidDocument(reason)) => {
                    warn!(split_id = %split.split_id, reason, "split unreadable; recording an empty dynamic-field inventory");
                    serde_json::json!({})
                }
                Err(e) => {
                    warn!(split_id = %split.split_id, error = %e, "dynamic-fields scan failed; will retry");
                    continue;
                }
            };
            self.metastore
                .set_split_dynamic_fields(&split.split_id, &inventory)
                .await?;
            info!(split_id = %split.split_id, "dynamic fields recorded");
        }
        Ok(())
    }

    /// Drop retired stream rows (DELETE /{index}, #71) once GC has removed
    /// every split; a split flushed after the retirement is marked here.
    async fn stream_purge_job(&self) -> anyhow::Result<()> {
        let purged = self.metastore.purge_deleted_streams().await?;
        if purged > 0 {
            info!(purged, "stream purge: retired streams removed");
        }
        Ok(())
    }

    /// Leader: every `metastore.backup_interval_secs`, write a consistent
    /// metastore backup to `<data_dir>/meta-backup`, push it to every other
    /// voter, and (s3 backend) copy it under `_meta-backup/` in the bucket
    /// — a prefix nothing else lists or deletes. Backups live outside the
    /// placement-tracked object space on purpose: the stray and reconcile
    /// sweeps would otherwise delete them.
    async fn backup_job(&self) -> anyhow::Result<()> {
        let Some(interval) = self.backup.interval else {
            return Ok(());
        };
        {
            let mut last = self.backup.last.lock().unwrap();
            if last.is_some_and(|at| at.elapsed() < interval) {
                return Ok(());
            }
            *last = Some(std::time::Instant::now());
        }
        let path = self
            .metastore
            .export_backup(&self.backup.dir, self.backup.keep)
            .await?;
        let failed = self.metastore.push_backup_to_voters(&path).await?;
        if !failed.is_empty() {
            warn!(voters = ?failed, "metastore backup not stored on every voter");
        }
        if self.backup.to_object_store {
            let name = path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
            self.storage.put_file(&format!("_meta-backup/{name}"), &path).await?;
            // Keep the newest `keep` in the bucket too (names sort by time:
            // meta-<unix ms>-<index>.snap).
            let mut keys: Vec<(u64, String)> = self
                .storage
                .list("_meta-backup/")
                .await?
                .into_iter()
                .filter_map(|k| {
                    let ms = k.strip_prefix("_meta-backup/meta-")?.split('-').next()?.parse().ok()?;
                    Some((ms, k))
                })
                .collect();
            keys.sort();
            let excess = keys.len().saturating_sub(self.backup.keep.max(1));
            for (_, key) in keys.into_iter().take(excess) {
                if let Err(e) = self.storage.delete(&key).await {
                    warn!(key, error = %e, "pruning an old metastore backup failed");
                }
            }
        }
        info!(backup = %path.display(), "metastore backup written");
        Ok(())
    }

    /// Safe-mode recovery after `rsearch metastore restore` or
    /// `force-new-cluster`: register split files the recovered state does
    /// not know (written after the backup), and periodically retire split
    /// rows whose object is gone. Safe mode only ends by operator request
    /// (`DELETE /_rsearch/cluster/safe_mode`), once every node has rejoined
    /// and reconciled — the leader cannot know when that is.
    async fn recovery_job(&self) -> anyhow::Result<()> {
        let (check_missing, remind) = {
            let mut st = self.recovery.lock().unwrap();
            let due = |at: &mut Option<std::time::Instant>, every: Duration| {
                let due = at.is_none_or(|t| t.elapsed() >= every);
                if due {
                    *at = Some(std::time::Instant::now());
                }
                due
            };
            (
                due(&mut st.missing_checked, MISSING_CHECK_EVERY),
                due(&mut st.reminded, Duration::from_secs(300)),
            )
        };
        if remind {
            warn!(
                "metastore is in safe mode: GC, retention, merges and orphan sweeps are paused; \
                 once every node has rejoined, end it with DELETE /_rsearch/cluster/safe_mode"
            );
        }
        let mut changed = 0u64;
        if check_missing {
            changed += self.retire_missing_splits().await?;
        }
        let candidates: Vec<String> = if self.replication.is_some() {
            // Nodes' safe-mode reconcile records their unknown local files,
            // which then show up as placement rows without a split row.
            self.metastore.stray_object_keys(0.0, RECOVERY_BATCH).await?
        } else {
            let mut unknown = Vec::new();
            for key in self.storage.list("streams/").await? {
                if key.ends_with(".split") && !self.metastore.object_known(&key).await? {
                    unknown.push(key);
                }
            }
            unknown
        };
        let mut failed = 0u64;
        for key in candidates.iter().filter(|k| k.starts_with("streams/") && k.ends_with(".split")) {
            match self.reregister_split(key).await {
                Ok(()) => changed += 1,
                Err(e) => {
                    failed += 1;
                    warn!(key, error = %e, "recovery: re-registering split failed");
                }
            }
        }
        if changed > 0 || failed > 0 {
            info!(changed, failed, "recovery: metastore reconciled with stored splits");
        }
        Ok(())
    }

    /// Register one split file from its self-describing footer.
    async fn reregister_split(&self, key: &str) -> anyhow::Result<()> {
        let size = self.storage.size(key).await?;
        let tail_len = rsearch_index::FOOTER_TAIL_LEN;
        anyhow::ensure!(size >= tail_len, "object too small to be a split");
        let tail = self.storage.get_range(key, size - tail_len..size).await?;
        let meta_len = rsearch_index::parse_footer_tail(&tail)?;
        anyhow::ensure!(size >= tail_len + meta_len, "split footer longer than the object");
        let meta = self
            .storage
            .get_range(key, size - tail_len - meta_len..size - tail_len)
            .await?;
        let split = rsearch_index::parse_meta(&meta)?.split;
        let stream = self.metastore.ensure_stream(&split.stream).await?;
        // A stream the backup did not have yet gets the mapping its data
        // was built with.
        if stream.mapping == serde_json::json!({}) && split.mapping.is_object() {
            let _ = self
                .metastore
                .update_stream_mapping_if(&split.stream, &serde_json::json!({}), &split.mapping)
                .await;
        }
        self.metastore
            .stage_and_publish_split(&rsearch_metastore::NewSplit {
                split_id: &split.split_id,
                stream_id: stream.id,
                storage_key: key,
                doc_count: split.doc_count as i64,
                size_bytes: size as i64,
                time_start_millis: split.time_start_millis,
                time_end_millis: split.time_end_millis,
                footer_len: meta_len as i64,
                created_by: None,
                seq_min: split.seq_min,
                seq_max: split.seq_max,
                // Unknown: re-apply every tombstone.
                tombstone_seq_applied: 0,
                schema_version: split.schema_version as i32,
                dynamic_fields: split
                    .dynamic_fields
                    .as_ref()
                    .map(|f| serde_json::to_value(f).unwrap_or(serde_json::Value::Null)),
            })
            .await?;
        info!(key, split_id = %split.split_id, "recovery: split re-registered");
        Ok(())
    }

    /// Mark published splits whose object no longer exists for delete
    /// (once per safe-mode session).
    async fn retire_missing_splits(&self) -> anyhow::Result<u64> {
        let guard = self.guard()?;
        let mut retired = 0u64;
        for stream in self.metastore.list_streams().await? {
            let splits = self
                .metastore
                .splits_for_query(stream.id, None, None, i64::MAX)
                .await?;
            let mut missing = Vec::new();
            for split in splits {
                // On the replicated backend `exists` is answered from the
                // (restored) placement rows; ask the rows directly instead.
                // Each node's reconcile verify drops rows whose file it
                // lacks, so a split left with no holder has no copy.
                let gone = if self.replication.is_some() {
                    self.metastore.object_size(&split.storage_key).await?.is_none()
                } else {
                    !self.storage.exists(&split.storage_key).await?
                };
                if gone {
                    missing.push(split.split_id);
                }
            }
            if !missing.is_empty() {
                retired += self.metastore.mark_splits_for_delete(&guard, &missing).await?;
                warn!(stream = %stream.name, count = missing.len(), "recovery: retired splits whose objects are gone");
            }
        }
        Ok(retired)
    }

    async fn gc_job(&self) -> anyhow::Result<()> {
        let candidates = self
            .metastore
            .gc_candidates(self.config.gc_grace_secs, 50)
            .await?;
        for split in candidates {
            let guard = self.confirm_leader().await?;
            match self.storage.delete(&split.storage_key).await {
                Ok(()) => {
                    self.metastore
                        .delete_split_rows(&guard, std::slice::from_ref(&split.split_id))
                        .await?;
                    info!(split_id = %split.split_id, "gc: split deleted");
                }
                Err(e) => warn!(split_id = %split.split_id, error = %e, "gc: delete failed"),
            }
        }
        Ok(())
    }
}

/// A split whose size exceeds this many times the combined size of every
/// smaller merge candidate in its stream is left out of the merge group.
const MERGE_SKEW_FACTOR: i64 = 10;

/// Oldest under-target candidates fetched per stream each merge tick.
/// The window used to be 200 rows across all streams, which the busiest
/// stream could occupy entirely, starving the rest (#60); per stream it
/// only needs to cover `merge_max_group` with headroom for splits the
/// skew filter excludes.
const MERGE_WINDOW_PER_STREAM: i64 = 64;

/// Choose which stream to merge this tick: group the candidate window by
/// stream, run each group through the skew and take rules, and pick the
/// first eligible stream with id strictly greater than `after_stream`,
/// wrapping to the lowest when none is (#60). Round-robin keys fairness
/// on service order, not on the data's timestamps: a merged output that
/// stays under target re-enters with its sources' ancient time range, so
/// any data-age priority would hand a tiny-split backlog (or a
/// historical backfill) the merge slot every tick. Candidates must
/// arrive time-ordered within each stream, as `small_published_splits`
/// returns them.
/// Counts one merge of an index in [`ControlMetrics::merges_running`] for
/// as long as it lives, including when the merge fails part-way.
///
/// [`ControlMetrics::merges_running`]: crate::metrics::ControlMetrics::merges_running
struct RunningMerge<'a> {
    metrics: &'a crate::metrics::ControlMetrics,
    index: String,
}

impl<'a> RunningMerge<'a> {
    fn start(metrics: &'a crate::metrics::ControlMetrics, index: &str) -> Self {
        *metrics
            .merges_running
            .lock()
            .unwrap()
            .entry(index.to_string())
            .or_default() += 1;
        Self { metrics, index: index.to_string() }
    }
}

impl Drop for RunningMerge<'_> {
    fn drop(&mut self) {
        let mut running = self.metrics.merges_running.lock().unwrap();
        if let Some(count) = running.get_mut(&self.index) {
            *count -= 1;
            if *count == 0 {
                running.remove(&self.index);
            }
        }
    }
}

fn select_merge_group(
    small: &[SplitRecord],
    target_bytes: i64,
    max_group: usize,
    after_stream: i64,
) -> Option<(i64, Vec<&SplitRecord>)> {
    let mut by_stream: BTreeMap<i64, Vec<&SplitRecord>> = BTreeMap::new();
    for split in small {
        by_stream.entry(split.stream_id).or_default().push(split);
    }
    // Ascending by stream_id (BTreeMap order), so position() finds the
    // first eligible stream past the cursor and index 0 is the wrap.
    let mut eligible: Vec<(i64, Vec<&SplitRecord>)> = by_stream
        .into_iter()
        .filter_map(|(id, group)| {
            let group = merge_candidates(group);
            let take = merge_take(&group, target_bytes, max_group);
            (take >= 2).then(|| (id, group[..take].to_vec()))
        })
        .collect();
    let pick = eligible
        .iter()
        .position(|(id, _)| *id > after_stream)
        .unwrap_or(0);
    (!eligible.is_empty()).then(|| eligible.swap_remove(pick))
}

/// Drop dominant splits from a stream's merge group (#15). Merging is a
/// full rewrite of every source, so folding a trickle of tiny splits into
/// one dominant under-target split re-wrote its bytes every tick —
/// quadratic write amplification (plus re-replication, GC churn, and
/// cache pressure) until it finally crossed the merge target. Excluding a
/// split that is more than [`MERGE_SKEW_FACTOR`]× the sum of its smaller
/// peers lets the small splits merge among themselves; the dominant one
/// rejoins once they have accumulated to comparable size, so each byte is
/// rewritten O(log) times instead of every tick. Relative (time) order of
/// the survivors is preserved to keep merged time ranges tight.
fn merge_candidates(group: Vec<&SplitRecord>) -> Vec<&SplitRecord> {
    let mut by_size: Vec<i64> = group.iter().map(|s| s.size_bytes).collect();
    by_size.sort_unstable_by_key(|size| std::cmp::Reverse(*size));
    // Find the largest suffix of the size-ranked list where no split
    // dominates the rest; everything ranked above it is excluded. The
    // last-ranked split is never tested — any size "dominates" an empty
    // rest, and a lone survivor is already too small a group to merge.
    let mut cut = 0;
    for i in 0..by_size.len().saturating_sub(1) {
        let rest: i64 = by_size[i + 1..].iter().sum();
        if by_size[i] > MERGE_SKEW_FACTOR.saturating_mul(rest) {
            cut = i + 1;
        } else {
            break;
        }
    }
    if cut == 0 {
        return group;
    }
    let threshold = by_size[cut - 1];
    // Exclude by size threshold: `cut` splits are >= threshold in rank
    // order, and ties at the threshold can only make the group more
    // balanced, so a strict comparison keeps exactly the survivors.
    group
        .into_iter()
        .filter(|s| s.size_bytes < threshold)
        .collect()
}

/// How many leading (time-ordered) splits of a stream's merge group to
/// combine: enough for the output to reach `target_bytes` — the crossing
/// split is included, so the result lands at or above the target and is
/// immediately ineligible for further merging (#49) — capped at
/// `max_group`. A group that can't reach the target merges whole; the
/// skew filter above already keeps such prompt merges from re-writing a
/// dominant split every tick.
fn merge_take(group: &[&SplitRecord], target_bytes: i64, max_group: usize) -> usize {
    let mut sum = 0i64;
    for (i, split) in group.iter().take(max_group).enumerate() {
        sum = sum.saturating_add(split.size_bytes);
        if sum >= target_bytes {
            return i + 1;
        }
    }
    group.len().min(max_group)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn split(id: i64, size_bytes: i64) -> SplitRecord {
        SplitRecord {
            id,
            split_id: format!("split-{id}"),
            stream_id: 1,
            state: "published".to_string(),
            storage_key: format!("streams/test/{id}.split"),
            doc_count: size_bytes / 100,
            size_bytes,
            time_start_millis: id * 1_000,
            time_end_millis: id * 1_000 + 999,
            footer_len: 0,
            created_by: None,
            seq_min: None,
            seq_max: None,
            tombstone_seq_applied: 0,
            schema_version: 0,
        }
    }

    fn candidate_ids(splits: &[SplitRecord]) -> Vec<i64> {
        merge_candidates(splits.iter().collect())
            .into_iter()
            .map(|s| s.id)
            .collect()
    }

    #[test]
    fn dominant_split_is_left_out() {
        // The #15 pathology: a 52 MB split plus one trickle split must
        // not merge — the survivor group is too small to act on.
        let splits = [split(1, 52 << 20), split(2, 4 << 10)];
        assert_eq!(candidate_ids(&splits), vec![2]);
    }

    #[test]
    fn tiny_splits_merge_among_themselves() {
        let splits = [
            split(1, 52 << 20),
            split(2, 4 << 10),
            split(3, 6 << 10),
            split(4, 5 << 10),
        ];
        // The giant stays out; the trickle splits keep their time order.
        assert_eq!(candidate_ids(&splits), vec![2, 3, 4]);
    }

    #[test]
    fn comparable_splits_all_merge() {
        let splits = [split(1, 10 << 20), split(2, 8 << 20), split(3, 52 << 20)];
        assert_eq!(candidate_ids(&splits), vec![1, 2, 3]);
    }

    #[test]
    fn dominant_rejoins_once_peers_accumulate() {
        // 5 MB of accumulated smalls x 10 >= 50 MB giant: full merge.
        let splits = [split(1, 50 << 20), split(2, 3 << 20), split(3, 2 << 20)];
        assert_eq!(candidate_ids(&splits), vec![1, 2, 3]);
    }

    #[test]
    fn cascading_dominance_is_cut_at_the_right_rank() {
        // 100 MB dominates (1 MB + 1 KB); 1 MB dominates 1 KB alone —
        // both are excluded, leaving too few to merge.
        let splits = [split(1, 100 << 20), split(2, 1 << 20), split(3, 1 << 10)];
        assert_eq!(candidate_ids(&splits), vec![3]);
    }

    #[test]
    fn single_split_passes_through() {
        // A lone split survives the filter; the caller's >= 2 group-size
        // check is what keeps it from merging with itself.
        let splits = [split(1, 1 << 20)];
        assert_eq!(candidate_ids(&splits), vec![1]);
    }

    fn take_of(splits: &[SplitRecord], target_mb: i64, max_group: usize) -> usize {
        let group: Vec<&SplitRecord> = splits.iter().collect();
        merge_take(&group, target_mb << 20, max_group)
    }

    #[test]
    fn take_stops_at_the_split_that_crosses_the_target() {
        // The #49 shape: flushes born just under the target keep merging.
        // 60 + 60 + 60 crosses 150 at the third split; the fourth waits.
        let splits: Vec<SplitRecord> =
            (1..=4).map(|id| split(id, 60 << 20)).collect();
        assert_eq!(take_of(&splits, 150, 8), 3);
    }

    #[test]
    fn take_is_capped_at_max_group() {
        let splits: Vec<SplitRecord> =
            (1..=20).map(|id| split(id, 1 << 20)).collect();
        assert_eq!(take_of(&splits, 512, 8), 8);
    }

    #[test]
    fn group_below_target_merges_whole() {
        // Tiny trickle streams still merge promptly instead of waiting to
        // accumulate a full target's worth.
        let splits = [split(1, 2 << 20), split(2, 3 << 20)];
        assert_eq!(take_of(&splits, 512, 8), 2);
    }

    #[test]
    fn lone_crossing_split_is_not_a_group() {
        // A single split at the target is take=1; the caller's >= 2 check
        // leaves it alone.
        let splits = [split(1, 600 << 20)];
        assert_eq!(take_of(&splits, 512, 8), 1);
    }

    fn stream_split(stream_id: i64, id: i64, size_bytes: i64) -> SplitRecord {
        SplitRecord {
            stream_id,
            ..split(id, size_bytes)
        }
    }

    fn selected(
        splits: &[SplitRecord],
        target_mb: i64,
        after_stream: i64,
    ) -> Option<(i64, Vec<i64>)> {
        select_merge_group(splits, target_mb << 20, 8, after_stream)
            .map(|(id, group)| (id, group.iter().map(|s| s.id).collect()))
    }

    #[test]
    fn round_robin_advances_past_the_cursor_and_wraps() {
        let splits = [
            stream_split(2, 1, 1 << 20),
            stream_split(2, 2, 1 << 20),
            stream_split(3, 5, 1 << 20),
            stream_split(3, 6, 1 << 20),
            stream_split(4, 8, 1 << 20),
            stream_split(4, 9, 1 << 20),
        ];
        assert_eq!(selected(&splits, 512, 0), Some((2, vec![1, 2])));
        assert_eq!(selected(&splits, 512, 2), Some((3, vec![5, 6])));
        assert_eq!(selected(&splits, 512, 3), Some((4, vec![8, 9])));
        // Past the highest id: wrap to the lowest.
        assert_eq!(selected(&splits, 512, 4), Some((2, vec![1, 2])));
    }

    #[test]
    fn re_entrant_backlog_does_not_monopolize() {
        // The residual #60 hazard: stream 2's merged output re-enters
        // under target with its sources' ancient time range. Data age
        // must not matter — after servicing stream 2, stream 4 is next.
        let splits = [
            stream_split(2, 1, 3 << 20), // merged output, oldest data
            stream_split(2, 2, 1 << 10),
            stream_split(4, 10, 1 << 20),
            stream_split(4, 11, 1 << 20),
        ];
        assert_eq!(selected(&splits, 512, 2), Some((4, vec![10, 11])));
    }

    #[test]
    fn rotation_alternates_over_successive_ticks() {
        // Two perpetually backlogged streams split the merge slots evenly.
        let splits = [
            stream_split(2, 1, 1 << 20),
            stream_split(2, 2, 1 << 20),
            stream_split(4, 8, 1 << 20),
            stream_split(4, 9, 1 << 20),
        ];
        let mut cursor = 0;
        let mut serviced = Vec::new();
        for _ in 0..4 {
            let (stream_id, _) = selected(&splits, 512, cursor).unwrap();
            serviced.push(stream_id);
            cursor = stream_id;
        }
        assert_eq!(serviced, vec![2, 4, 2, 4]);
    }

    #[test]
    fn stream_with_one_candidate_is_skipped() {
        let splits = [
            stream_split(2, 1, 1 << 20),
            stream_split(3, 5, 1 << 20),
            stream_split(3, 6, 1 << 20),
        ];
        assert_eq!(selected(&splits, 512, 0), Some((3, vec![5, 6])));
    }

    #[test]
    fn skew_filtered_stream_yields_to_the_next() {
        // Stream 2's oldest group collapses to one survivor after the
        // dominant split is excluded, so stream 3 is serviced instead.
        let splits = [
            stream_split(2, 1, 52 << 20),
            stream_split(2, 2, 4 << 10),
            stream_split(3, 5, 1 << 20),
            stream_split(3, 6, 1 << 20),
        ];
        assert_eq!(selected(&splits, 512, 0), Some((3, vec![5, 6])));
    }

    #[test]
    fn group_is_capped_by_take() {
        // Only the leading splits up to the target-crossing one merge.
        let splits = [
            stream_split(2, 1, 300 << 20),
            stream_split(2, 2, 300 << 20),
            stream_split(2, 3, 300 << 20),
        ];
        assert_eq!(selected(&splits, 512, 0), Some((2, vec![1, 2])));
    }

    #[test]
    fn no_eligible_group_selects_nothing() {
        let splits = [
            stream_split(2, 1, 1 << 20),
            stream_split(3, 2, 1 << 20),
        ];
        assert_eq!(selected(&splits, 512, 0), None);
    }
}
