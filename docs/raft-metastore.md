# Embedded Raft metastore (issue #91)

rSearch keeps its cluster state inside the cluster, the way OpenSearch does. The external
Postgres metastore is removed. The state is replicated with **openraft** across the
control-role nodes and stored locally in **redb**.

This doc is the design reference for `working-plan.md` Phase 15.

## Decisions

| Topic | Decision |
|---|---|
| Postgres | Removed entirely. No backend switch, no sqlx. |
| Release | v1.0.0 (breaking). |
| Migration | None. v1.0 clusters start fresh; re-ingest, and wipe old storage. |
| Consensus | `openraft` 0.10.x, pinned with `=`. |
| Storage | `redb` 5.x. Pure Rust, no C toolchain, FIPS/UBI-neutral. |
| Voters | Control-role nodes. The Raft leader **is** the control leader. |
| Learners | Every non-control node. Each keeps a local replica for reads and forwards writes to the leader. |
| Delivery | One PR, `feat/raft-metastore-91`, one commit per Phase 15 sub-phase. |

## Topology

```
         voters (control role, 3 recommended)          learners (ingest/search)
   ┌──────────┐  ┌──────────┐  ┌──────────┐        ┌──────────┐  ┌──────────┐
   │ node-1 L │◄─┤ node-2 F │  │ node-3 F │  ...   │ node-4   │  │ node-5   │
   │ raft.redb│  │ raft.redb│  │ raft.redb│        │ raft.redb│  │ raft.redb│
   │state.redb│  │state.redb│  │state.redb│        │state.redb│  │state.redb│
   └────┬─────┘  └──────────┘  └──────────┘        └────┬─────┘  └──────────┘
        │  AppendEntries / snapshots over /_rsearch/internal/raft/*  │
        └─────────────────────────────────────────────────────────────┘
   Writes: any node → POST /_rsearch/internal/meta/write → leader → commit
   Reads:  local state.redb (after the readiness gate; see "Read consistency")
```

- One voter is a valid cluster (dev, single node), but it has no HA. Forming with, or setting
  the whole voter set to, 2 or 4 voters is refused, because they give no extra fault tolerance and add split-brain-shaped
  confusion.
- The transport is the existing internal HTTP API, authenticated with `cluster.internal_token`.
  The token and a dialable `node.advertise_addr` are required on **every** multi-node cluster,
  not only on `replicated` storage.

## On-disk layout

```
<data_dir>/meta/node_id        persisted node id; startup refuses a mismatch
<data_dir>/meta/cluster_uuid   written at bootstrap/join; checked on every internal RPC
<data_dir>/meta/raft.redb      log entries, vote, committed index, last purged log id
<data_dir>/meta/state.redb     state machine (tables below) + applied log id + membership
<data_dir>/meta-backup/        periodic snapshot copies (voters); never seen by Storage/sweeps
```

`last_applied` and the membership are written **in the same redb write transaction** as each
command's effects, so a crash can never re-apply a non-idempotent command.

## State machine tables

Every value is `serde` + a leading format-version byte. Upgrades run on open; this replaces
the sqlx migrations. Every key is ordered bytes (big-endian integers, then `\0`-separated
strings), so range scans give the ordering SQL used to provide.

| Table | Key | Value (from today's columns) |
|---|---|---|
| `streams` | id u64 | name, mapping, retention_hours, mode, created_at, updated_at, deleted_at |
| `streams_by_name` | name | id. Unique while live; a retired stream releases its name |
| `splits` | id u64 | split_id, stream_id, state, storage_key, doc_count, size_bytes, time_start/end, footer_len, created_by, created_at, updated_at, seq_min/max, tombstone_seq_applied, schema_version, dynamic_fields |
| `splits_by_split_id` | split_id | id (unique) |
| `splits_by_stream_state_start` | (stream, state, time_start, id) | — (`splits_for_query`, small-split window) |
| `splits_by_storage_key` | (storage_key, id) | — (`object_known`, stray anti-join) |
| `splits_by_state_updated` | (state, updated_at, id) | — (`gc_candidates`, `stale_staged_splits`, `expired_splits`) |
| `splits_by_stream_applied` | (stream, tombstone_seq_applied, id) | — (only staged/published splits with a seq range) |
| `splits_published_by_schema` | (schema_version, time_end desc, id) | — |
| `splits_published_missing_dyn` | (time_end desc, id) | — |
| `nodes` | node_id | roles, address, started_at, draining, draining_since, last_seen (coarse) |
| `object_locations` | (storage_key, node_id) | size_bytes, created_at |
| `object_locations_by_node` | (node_id, storage_key) | — |
| `doc_tombstones` | (stream_id, doc_id) | seq, before_seq, created_at |
| `tombstones_by_seq` | (stream_id, seq) | doc_id |
| `tombstones_by_created` | (created_at, stream_id, seq) | — |
| `users` / `users_by_name` | id / username | password_hash, role, streams, created_at |
| `sessions` / `sessions_by_user` | token_hash / (user_id, token_hash) | user_id, expires_at, created_at |
| `api_keys` / `api_keys_by_hash` / `api_keys_by_name` | id / key_hash / name | name, key_hash, actions, streams, created_at (no `last_used_at`) |
| `alerts` / `alerts_by_name` | id / name | the existing alert columns |
| `routing_rules` / `routing_rules_by_name` | id / name | the existing rule columns |
| `aliases` / `aliases_by_index` | (alias, index) / (index, alias) | filter, index_routing, search_routing, is_write_index, is_hidden |
| `index_templates` / `component_templates` / `legacy_templates` | name | the template (settings normalized, mappings as sent plus rSearch's canonical form, aliases) |
| `counters` | name | next ids (stream, split, user, api_key, alert, routing_rule, tombstone seq) |
| `stats_stream` | stream_id | split count/docs/bytes by state, tombstone count, max seq |
| `stats_node_bytes` | node_id | held bytes |
| `holders_per_key` | storage_key | live-holder count + size (for `under_replicated_keys`) |
| `meta` | key | applied log id, membership, cluster uuid, format version |

Scroll contexts live in `scrolls` (+ `scrolls_by_expiry`); see "Scrolls".

Cascades and constraints are enforced in apply:
- deleting a stream removes its splits, tombstones and aliases;
- creating a stream applies the matching index templates (mapping, aliases,
  `index.mode`) in the same command, so every creation path — `PUT /{index}`
  (`CreateIndex`, with the body already composed in) and implicit creation
  by writes (`EnsureStream`) — gets them atomically; a template change bumps
  an in-memory template generation nodes key their template cache by;
- an index and an alias cannot share a name; an alias has at most one
  write index; one `POST /_aliases` request is one command, applied
  atomically (an in-memory alias generation counter, bumped after every
  alias change, lets nodes cache the alias map);
- deleting a user removes that user's sessions;
- `split_id`, `key_hash` and the `name` columns are unique;
- the CHECK domains (state, role, mode, condition_op, op) are Rust enums.

## Commands

Every mutation is one `Command` variant, applied in **one redb write transaction**. Raft applies
commands serially, so the advisory locks, `FOR UPDATE` and multi-statement transactions all
disappear.

Rules that apply to every command:
- **Retry dedup:** every write carries a `req_id`, reused by all its retries (including after a
  leader change hid the first attempt's outcome). The state machine remembers each applied
  request's reply for 10 minutes and answers a retry with it instead of applying it again.
- **Time rule:** the proposer stamps `now_ms` into every command, and apply never reads a clock.
- **Bounded work:** commands that can touch many rows take a `limit` and return `more: bool`,
  and the caller loops. One apply never stalls the log.
- **Fencing:** control-plane commands carry `term`, the proposer's Raft term from its
  `LeadershipGuard`. Apply rejects them with `Fenced` when the term isn't current, and they are
  **never forwarded** to another node.

| Command | Replaces | Notes |
|---|---|---|
| `EnsureStream{name, mode, now}` | `ensure_stream`, `ensure_stream_with_mode` | Returns the record. |
| `UpdateStreamMapping{id, expected, mapping}` | `update_stream_mapping(_if)` | Always CAS; the caller retries on conflict (`search_api.rs:732,847`). |
| `SetStreamMode` / `SetStreamRetention` | same | |
| `RetireStream{name, now}` | `retire_stream`, `delete_stream` | |
| `PurgeDeletedStreams{now, limit}` | same | Cascades, bounded. |
| `StageSplit{split, now}` | `stage_split` | Merge output (control path, fenced). |
| `StageAndPublishSplit{split, now}` | `stage_split` + `publish_split` | Ingest cut (`pipeline.rs:1035,1059`). |
| `SwapSplits{term, new, sources, now}` | `swap_splits` | **Fenced + CAS:** every source must be `published`, else `Rejected` and the new split stays staged and is collected as an orphan. |
| `MarkSplitsForDelete{term, ids, now}` | same | Fenced. |
| `DeleteSplits{term, ids}` | `delete_split_row` (per row) | Fenced, batched. |
| `SetSplitDynamicFields{id, fields}` | same | |
| `MarkTombstonesApplied{term, split_ids, seq}` | same | Fenced. |
| `UpsertTombstones{items}` | `upsert_tombstones` | Raise-only per (stream, doc), re-sequenced on raise. The bound a new write must exceed is read **linearizably** (`tombstone_bounds`), so a lagging replica can never stamp a version an existing tombstone hides (C4). Apply cannot re-stamp: the version's `_seq` is already in the WAL'd document. |
| `PurgeTombstones{term, now, max_age, limit}` | same | |
| `RegisterNode{id, roles, address, now}` | the durable part of `heartbeat` | Only on change. |
| `TouchNodes{ids, now}` | — | Coarse `last_seen`, at most every 5 min. |
| `SetNodeDraining{id, draining, now}` | same | |
| `ExpireNodes{ids}` | `expire_dead_nodes` | Fenced. The leader picks the dead ids from its liveness view; one node per command. |
| `RecordLocations{entries, only_if_known, now}` | `record_object_location(_if_known)` | Batched. |
| `RemoveLocations{entries}` | `remove_object_location(s)` | Batched. |
| `CreateUser{.., admin_if_first}` | `upsert_user` + `count_users` race | First-admin decided in apply (C2). |
| `UpsertUser` / `DeleteUser` | same | Delete cascades sessions. |
| `CreateSession{token_hash, user_id, expires_at, now}` | same | Also purges that user's expired sessions. |
| `PurgeExpiredSessions{now, limit}` | — | |
| `CreateApiKey` / `DeleteApiKey` | same | |
| `UpsertAlert` / `DeleteAlert` | same | |
| `RecordAlertRuns{runs, now}` | `record_alert_run` | Batched. |
| `CreateRoutingRule` / `DeleteRoutingRule` | same | |

Removed:
- dead code with no callers: `splits_in_state`, `get_split`, `delete_stream`,
  `leadership_alive`, `release_leadership` (the guard replaces the last two);
- all scroll methods;
- the write inside `api_key_by_hash`.

## Read consistency

**Readiness gate.**
- A node serves metastore reads only once it is *ready*: its applied index is at or past the
  leader commit index it saw when it joined or restarted, or after a snapshot install.
- Before that, reads return `MetastoreError::NotReady`, which maps to HTTP 503 — never an empty
  result.
- A voter that loses contact with the quorum stays ready and serves stale reads. Its writes fail.

**Read classes.**
- **L, local:** read the local `state.redb` as it is now.
- **RI, read-index:** linearizable.
  - On the leader this is openraft `ensure_linearizable()`.
  - On a follower or learner, `POST /_rsearch/internal/meta/read_index` returns the leader's
    confirmed commit index, and the node waits until it has applied that far (bounded by
    `metastore.read_index_timeout_ms`).
- **RYW, read-your-writes:** every write returns its log index, and the writing request waits
  for local apply before it responds.

| Call site | Method | Class | Why |
|---|---|---|---|
| `auth.rs:118`, `auth_api.rs:70` | `count_users` | RI | A lagging replica must not open bootstrap mode (C2). |
| `auth.rs:288` | `session_user` | L, then RI on a miss before negative-caching | Login on A, then a request on B (I4). |
| `auth.rs:295` | `api_key_by_hash` | L, then RI on a miss | Same. |
| `auth.rs:337`, `auth_api.rs:30` | `get_user` | L, then RI on a miss | |
| `bulk_api.rs:498` | `tombstone_bounds` | RI, once per explicit-id batch | C4. |
| `pipeline.rs:404` | `stream_max_seq` | RI at startup and replay | |
| `executor.rs:614` | `splits_for_query` | L | Freshness comes from refresh-wait. |
| `executor.rs:426` | `tombstones_since` | L | Same. |
| `executor.rs:310`, `search_api.rs:996` | `stream_dynamic_fields` | L | |
| `state.rs`, `search_api.rs`, `pipeline.rs`, `executor.rs` | `get_stream`, `list_streams` | L | RYW covers create-then-use on the same node. |
| `search_api.rs:732,847` | mapping update | CAS write | A conflict retries with a fresh RI read. |
| `server/control.rs` (all candidate queries) | `small_published_splits`, `gc_candidates`, `stale_staged_splits`, `expired_splits`, `splits_needing_compaction`, `tombstone_stats`, `under_replicated_keys`, `stray_object_keys`, `locations_on_node`, … | L on the leader | The leader's state is current; the writes that act on them are fenced. |
| `server/control.rs` tick start + before `storage.delete` (`:584`, `:1076`, `:1162`) | `LeadershipGuard::confirm()` | RI | C1. |
| `placement.rs`, `replicated.rs`, `bulk_forward.rs`, `refresh_api.rs`, `routes.rs`, `metrics.rs` | liveness (`live_nodes`, `list_nodes`, `live_holders_of`, `replication_targets`) | L + cached liveness map | Works without a leader (I1). |
| `reconcile.rs` | `object_known`, `other_holders_exist`, `stale_locations_on_node` | L | Writes only for missing rows. |
| `admin_api.rs`, `alerts_api.rs`, `auth_api.rs` list endpoints | `list_*`, `stream_stats` | L | |

**Refresh parity.** OpenSearch parity is a hard rule.
- `_refresh` and `?refresh=true|wait_for` first take the commit index after their own writes.
- They then fan out to every live node and wait until each reports applied ≥ that index, bounded
  by `metastore.refresh_wait_timeout_ms`; on timeout they log the lagging nodes and still
  return success (the refresh itself happened).
- Searches themselves stay purely local.

## Scrolls

Scroll contexts stay in the replicated state (`scrolls` table, with an
expiry index) rather than moving to self-contained tokens: clear-scroll's
`_all` and `num_freed` responses need server-side contexts, and parity with
OpenSearch is a hard rule.
- `get_scroll` and `list_scrolls` are **linearizable** (read-index), so the
  next page can hit any node and see the cursor the previous page advanced.
- Each page is one small replicated write (`AdvanceScroll`), which is cheap
  next to the search it serves.
- `CreateScroll` is idempotent per id (ids are random), so a retry after an
  unknown outcome is safe.

## Leadership and liveness

- **`LeadershipGuard`** holds `(term, node_id)`.
  - `Metastore::leadership()` returns `Some(guard)` only when this node is the Raft leader.
  - `guard.confirm()` performs RI and fails once the term changes.
  - The control loop acquires the guard per tick and confirms it before each destructive side
    effect.
- **Heartbeats** go to the leader with `POST /_rsearch/internal/meta/heartbeat` every 5 s.
  - The leader keeps `node → last_seen` in memory only.
  - The heartbeat reply carries the full liveness map, the node's draining flag and the
    leader's clock (for the skew metric).
  - Every node caches the map; liveness reads use it, along with its age.
  - When no leader answers, the cached map keeps aging but stays usable for replica placement
    and holder lookup.
- **Durable registry.** `RegisterNode` runs on change (address, roles). `TouchNodes` persists a
  coarse `last_seen` every 5 min, so the 1 h dead-node expiry survives failover.
- **New leader.**
  - It seeds its view from the durable registry: a node whose coarse `last_seen` is recent
    (≤ 6 min) starts as seen at election; an older one keeps its real age, so an election
    neither revives a dead node nor restarts its expiry. Expiry also requires the durable
    `last_seen` to be past the window.
  - Merge, repair, stray sweep and drain wait out the existing 15 s heartbeat grace; with the
    recently-seen nodes seeded as live, this avoids a repair storm after every election.

## Bootstrap and membership

```toml
[cluster]
seed_nodes = ["https://node-1:9200", "https://node-2:9200", "https://node-3:9200"]
initial_voters = ["node-1", "node-2", "node-3"]   # read once, on an empty cluster
bootstrap_single_node = false                    # true = dev single node, no seeds
```

- **Starting with an empty `meta/`:**
  - With `bootstrap_single_node`, the node initializes itself as the only voter.
  - A node listed in `initial_voters` first asks its seeds (`whoami`) whether a cluster already
    exists. If one does (the node's `meta/` was wiped, or it was added later) it joins instead of
    forming a second, empty cluster. Otherwise the lowest id waits until it can reach every
    listed voter, then calls `initialize(all voters)` and writes `cluster_uuid`; the others may
    adopt that id from the first Raft message — the only case where an empty node adopts one.
  - Any other node calls `join` on a seed: the leader adds it as a learner (control-role nodes
    can later be promoted with an admin call), and the joiner stores `cluster_uuid`. The leader
    refuses a join from a node whose id is still a **voter** (its state was lost; admitting it
    would put an amnesiac node in the quorum): remove it first, then it rejoins and is promoted.
- **No implicit self-bootstrap.** A node that has lost its config never silently forms a second
  cluster.
- **Every internal RPC** body is an envelope naming the target node id and the cluster id; the
  receiver rejects a wrong target (another node now holds that address) or a foreign cluster.
- **Addresses:** a member's address is recorded at join; when its heartbeat advertises a new
  one, the leader updates the membership so Raft dials the new address.
- **Admin endpoints**, all admin-auth:
  - `PUT /_rsearch/cluster/voters` `{"voters": [...]}` replaces the whole voter set in one
    joint-consensus change (odd count required; ids must be members) — how to grow 1 → 3 voters
    or swap a dead voter for a new one.
  - `POST /_rsearch/cluster/voters/{id}` promotes one learner and `DELETE` on the same path
    demotes one voter; single steps may pass through an even count (logged as a warning).
  - `DELETE /_rsearch/cluster/members/{id}` removes a node (voter or learner) from the group.
- **Raft runtime:** Raft runs on a dedicated tokio runtime (2 worker threads), so merges cannot
  starve heartbeats and elections.

## Snapshots, backup and disaster recovery

- **Snapshots.**
  - A snapshot is a streamed export of every state table from one redb read transaction, as
    versioned, length-prefixed records. It is not a file copy.
  - Snapshot files are immutable and named by log id (`snap-<term>-<index>.snap` + `.meta.json`);
    a `current` pointer flips atomically, so data and meta always match. The two previous
    snapshots are kept for transfers still reading them.
  - Install loads the data into `state.redb.installing`, checks that its applied id is the one
    the meta names, and only then renames it into place and reopens; a mismatch leaves the
    replica untouched. Concurrent readers hold an `Arc` to the old database until they finish.
  - Partial files from a crash or cancelled transfer are removed at startup.
- **Backup.**
  - Every `metastore.backup_interval_secs` (default 900), the leader writes a snapshot to
    `<data_dir>/meta-backup/` and ships it to every voter, keeping `metastore.backup_keep`
    copies (default 4).
  - With `s3` storage it also writes `_meta-backup/` in the bucket (pruned to `backup_keep`).
    Nothing else lists or deletes that prefix.
  - Backups go **outside** the `Storage` trait, so placement never records them.
  - The recovery point is `backup_interval_secs`.
- **`rsearch metastore force-new-cluster --yes`** (node stopped; acts on `<node.data_dir>/meta`)
  is for losing quorum while a voter survives. It first applies every entry in the survivor's
  log beyond what it had applied — entries the old leader may have committed before this node
  learned so (possibly also some that never committed; keeping them is the safe side). The node
  then forms a **new** single-voter cluster, in **safe mode**. It is preferred over restore.
- **`rsearch metastore restore <snapshot> [--yes]`** is for losing every voter's disk. The backup
  is loaded and checked in a scratch directory first; an existing `meta/` is replaced only with
  `--yes`, only after that succeeds, and only if no running node holds it. The node starts a
  **new** cluster in **safe mode**:
  - GC, stray sweep, reconcile orphan sweep, retention, merges, compaction, schema upgrades and
    node expiry are all paused (an unreadable flag counts as "on");
  - reconcile on every node records unknown local split files instead of sweeping them, and the
    leader re-registers them as published splits from their self-describing footers
    (`tombstone_seq_applied = 0`, so every tombstone is re-applied);
  - every 10 minutes, split rows whose object is gone (GC'd after the backup) are retired — on
    the replicated backend, splits left with no placement row once nodes' reconcile dropped
    their phantom rows;
  - safe mode ends **only** by `DELETE /_rsearch/cluster/safe_mode`, once every node has rejoined
    and reconciled (the leader cannot know when that is); it logs a reminder every 5 minutes.
- **Sealing the recovered state:** after either recovery, the new cluster's first start
  snapshots the recovered state and purges the log through it, so every node that joins
  installs that snapshot instead of replaying a log that does not contain the recovered rows.
- **Known limitation:** a merge that finished after the backup, while its source files were still
  inside GC grace, comes back as the merged split *and* its sources, so those documents can be
  duplicated until the next merge of the stream. Keep `backup_interval_secs` well below how far
  back a restore may need to reach.
- After either recovery, **every other node must wipe `<data_dir>/meta` and rejoin** through
  `cluster.seed_nodes`; the new cluster id makes a node that was not wiped refuse to mix
  histories. Then set the voters with `PUT /_rsearch/cluster/voters` and end safe mode.

## Ops surface

- `rsearch metastore dump [--table T]` and `rsearch metastore get <table> <key>` read a stopped
  node's `state.redb` offline. These are the first CLI subcommands. Keys: a number for id-keyed
  tables (`streams`, `stream_stats`, `splits`, `users`, `api_keys`, `alerts`, `routing_rules`),
  raw bytes for `meta` (e.g. `safe_mode`), a name otherwise; `str:`/`id:`/`raw:` prefixes
  override (e.g. `str:2024` for a stream named 2024).
- `GET /_rsearch/internal/debug/dump[?table=T]` and `GET /_rsearch/internal/debug/get?table=&key=`
  serve the same reads online, behind the cluster token.
- `GET /_rsearch/cluster/metastore` (status), `GET|POST|DELETE /_rsearch/cluster/safe_mode`,
  `PUT /_rsearch/cluster/voters`, `POST|DELETE /_rsearch/cluster/voters/{id}`,
  `DELETE /_rsearch/cluster/members/{id}`.
- Internal endpoints (`/_rsearch/internal/{raft,meta,debug}/*`) check the cluster token before
  reading any body; buffered bodies are capped at 256 MiB, snapshot and backup uploads stream.
- The test, cluster and bench scripts use these instead of `psql`.
- Metrics:
  - `rsearch_raft_term` (increments per election), `rsearch_raft_is_leader`,
    `rsearch_raft_has_leader`, `rsearch_raft_last_log_index`, `rsearch_raft_commit_index`,
    `rsearch_raft_applied_index`, `rsearch_raft_snapshot_index`, `rsearch_raft_voters`,
    `rsearch_raft_learners`, `rsearch_raft_max_follower_lag`, `rsearch_raft_quorum_ack_age_ms`;
  - `rsearch_metastore_ready`, `rsearch_metastore_safe_mode`,
    `rsearch_metastore_backup_age_seconds`, `rsearch_clock_skew_ms`;
  - `rsearch_control_leader` now mirrors Raft leadership.
- `_cluster/health`:
  - `red` when there is no quorum or the node isn't ready;
  - `yellow` while in safe mode or while a member is more than 10,000 entries behind.

## Time

- Wall-clock time comes from the command proposer. NTP is **required**, and skew against the
  leader (from heartbeat timestamps) is exported as a metric.
- GC grace (600 s), session TTLs and alert schedules are all now evaluated against
  leader-stamped time.

## Verification (Phase 15.10)

See `working-plan.md` Phase 15.10. In summary:
- the ported metastore test suite, plus crash/re-apply tests;
- the HA compose suite with no Postgres, killing the leader during `_bulk` and during a merge;
- quorum-loss behaviour;
- auth on a fresh learner;
- concurrent `_id` updates;
- refresh-on-A then search-on-B parity;
- cross-node scrolls;
- the restore / force-new-cluster drills;
- `cargo deny`, the FIPS and UBI image builds, and bench comparisons on the `replicated` and
  `s3` backends.
