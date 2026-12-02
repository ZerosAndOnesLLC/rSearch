# rSearch Working Plan

FIPS-compliant, cluster-ready log search server in Rust. Single static binary,
OpenSearch-compatible wire subset, Tantivy index engine, embedded Raft metastore,
object-storage-backed splits. Graylog/OpenSearch replacement for regulated
environments.

## Locked decisions

- **Cluster model**: immutable splits in object storage + an embedded, Raft-replicated
  metastore/control plane (openraft + redb, voters = control-role nodes, leader =
  control leader) + stateless searchers. No external database. Postgres was the
  coordination layer until Phase 15 (issue #91), which superseded the original
  "no raft" decision. A single node is a cluster of one; scale-out is adding nodes
  behind a load balancer. Design: `docs/raft-metastore.md`.
- **Deployment targets**: our AWS (SaaS/internal), customer self-hosted, and
  air-gapped/GovCloud — all first-class. Storage backends S3 / S3-compatible
  (MinIO) / local FS are equal citizens. No external calls, no hard AWS dependency.
  No external database (from v1.0, Phase 15).
- **Ingest durability**: local WAL on ingest nodes + shipper retries (Vector /
  Fluent Bit / syslog senders retry on nack). Replicated WAL / Kafka source are
  deferred, behind the same interface.
- **API compat**: OpenSearch wire subset — `_bulk`, `_search`, `_cat`, health —
  compatible enough that Vector, Fluent Bit, Filebeat, and Grafana's ES datasource
  work unmodified.
- **FIPS**: rustls with aws-lc-rs FIPS provider for all TLS (HTTP API, syslog-TLS,
  DB connections where TLS is used). PBKDF2-HMAC-SHA256 for passwords. No `ring`,
  no `md-5`, no argon2/bcrypt — enforced by `cargo deny` in CI from phase 1.

## Workspace layout

Cargo workspace, one binary:

- `crates/rsearch-common` — config, errors, types, telemetry
- `crates/rsearch-storage` — storage trait; local FS, S3/S3-compatible backends
- `crates/rsearch-index` — Tantivy wrapper: mapping→schema, split build/read
- `crates/rsearch-metastore` — sqlx/Postgres: streams, splits, nodes, retention
- `crates/rsearch-ingest` — bulk parsing, WAL, indexer pipeline
- `crates/rsearch-search` — query DSL translation, split search, agg/response merge
- `crates/rsearch-server` — binary: axum routes, role wiring, control loop

Rules: no implementation code in `mod.rs`; async throughout; no `SELECT *`;
cargo check clean before every commit.

---

## Phase 1 — Foundation & FIPS baseline

- [x] 1.1 `git init`; workspace scaffold with the crates above; `rsearch-server`
      boots, loads config (file + env), logs startup; README stub
- [x] 1.2 TLS: axum behind rustls with the aws-lc-rs FIPS provider; serve
      `GET /` health over HTTPS; self-signed dev-cert generation documented
- [x] 1.3 Compliance gate: `cargo deny` config banning `ring`, `md-5`, `md5`,
      `argon2`, `bcrypt`; CI script (`cargo check` + `cargo deny check` + tests);
      document the aws-lc-rs CMVP certificate reference in README
- [x] 1.4 Node identity & roles: `--roles ingest,search,control` (default: all);
      config struct plumbed through; `GET /_cluster/health` returns single-node
      green stub

## Phase 2 — Storage & index core

- [x] 2.1 `Storage` trait (put, get, get_range, delete, list, exists) +
      local-FS implementation + tests
- [x] 2.2 S3 backend via aws-sdk-s3: custom endpoint support (MinIO), path-style
      addressing option, `use_fips` config, retry policy; integration test
      against MinIO container
- [x] 2.3 Mapping subset: ES-style mapping JSON → Tantivy schema (keyword, text,
      long, double, boolean, date, ip); dynamic defaults for unmapped fields;
      `_timestamp` fast field mandatory
- [x] 2.4 Split builder: batch of docs → Tantivy segments → single immutable
      split file (bundle + footer with hotcache metadata) → upload via `Storage`
- [x] 2.5 Split reader: lazy open from footer, byte-range reads through a local
      disk cache with LRU eviction; search a split without downloading it fully

## Phase 3 — Metastore (Postgres/sqlx)

- [x] 3.1 sqlx setup + initial migrations (`sqlx migrate`): `streams`,
      `splits` (stream_id, time_range, state, size, doc_count, footer offsets),
      `nodes`, `retention_policies`; indexes for the split-listing query
      (stream + time range + state)
- [x] 3.2 Metastore API: stage/publish/mark-for-delete split state machine;
      list-splits-for-query; all queries explicit columns, no `SELECT *`
- [x] 3.3 Node registry: heartbeat upsert loop; stale-node detection;
      `/_cat/nodes`

## Phase 4 — Ingest path

- [x] 4.1 `POST /_bulk` (and `POST /{index}/_bulk`): NDJSON parsing, per-action
      responses matching ES shape (incl. per-item errors), index-name → stream
      routing
- [x] 4.2 WAL: append-before-ack on local disk, segment rotation, replay on
      startup, truncate after split publish
- [x] 4.3 Indexer pipeline: per-stream batching by size/time, timestamp
      extraction (`@timestamp`/`timestamp` fallbacks), doc ID via
      non-cryptographic hash, commit → split build → upload → publish → WAL
      truncate
- [x] 4.4 Backpressure: bounded queues, 429 with `Retry-After` when saturated;
      ingest metrics (docs/s, bytes/s, queue depth)

## Phase 5 — Search path

- [x] 5.1 Query DSL subset parser: `bool`, `match`, `match_phrase`, `term`,
      `terms`, `range`, `exists`, `query_string` (via Tantivy query parser),
      `match_all`; unsupported query types → clear 400
- [x] 5.2 Execution: metastore split pruning by time range → per-split search →
      top-k merge; `from`/`size`, `sort` (timestamp default), `_source`
      filtering
- [x] 5.3 Aggregations: pass through Tantivy's ES-compatible aggregation module
      (terms, histogram, date_histogram, stats, min/max/avg/sum, percentiles,
      cardinality); merge across splits
- [x] 5.4 Compat surface: response envelopes (`took`, `hits.total`, `_shards`),
      product/version headers so ES clients and Grafana's datasource accept us;
      `GET /`, `GET /_cat/indices`, `_cluster/health` fleshed out
- [x] 5.5 End-to-end test: Vector and Fluent Bit ship logs in unmodified;
      Grafana ES datasource queries and renders them

## Phase 6 — Benchmark gate (go/no-go)

- [x] 6.1 Replay harness: tool that replays a captured day of real logs at
      controlled rates against any `_bulk` endpoint
- [x] 6.2 Side-by-side vs OpenSearch container: ingest CPU/RSS at 5k and 10k
      eps, query p50/p99 for needle, range-scan, and date_histogram queries,
      disk usage per GB ingested
- [x] 6.3 Record results in BENCHMARKS.md; validate the ~5–10× memory /
      ~2–3× CPU estimates; decide any architecture corrections before
      continuing

## Phase 7 — Cluster ops

- [x] 7.1 Role separation verified: ingest-only, search-only, control-only
      nodes run correctly from the same binary
- [x] 7.2 Control loop with Postgres advisory-lock leader election; only the
      leader runs background jobs; leadership failover test
- [x] 7.3 Merge policy: combine small published splits per stream/time-bucket
      into larger ones; old splits marked-for-delete after merge publish
- [x] 7.4 Retention & GC: enforce per-stream retention by marking expired
      splits; grace-period deletion of marked splits from storage + metastore
- [x] 7.5 Multi-node docker-compose (2 ingest, 2 search, 1 control, Postgres,
      MinIO): kill-a-node tests — searcher death (LB reroutes), ingest death
      (WAL replay on restart, shipper retry covers the gap), leader death
      (lock failover)

## Phase 8 — Inputs & streams

- [x] 8.1 Syslog input: RFC 5424 + RFC 3164 over TLS (FIPS provider) and UDP;
      parsed fields mapped to stream schema
- [x] 8.2 GELF TCP input (null-delimited, TLS)
- [x] 8.3 Stream routing rules: match conditions on fields → route/copy to
      streams; per-stream mapping overrides
- [x] 8.4 Per-stream retention configuration surfaced through the API
      (enforced by 7.4)

## Phase 9 — AuthN/Z

- [x] 9.1 Users with PBKDF2-HMAC-SHA256 password storage; session tokens for
      the UI; standalone auth (no tv-api dependency — this ships to customers)
- [x] 9.2 API keys for shippers/automation, scoped to streams + actions
      (ingest/search/admin)
- [x] 9.3 RBAC: roles with per-stream read/write grants; enforcement in ingest
      and search paths
- [x] 9.4 Audit log: auth events + admin mutations to a dedicated internal
      stream

## Phase 10 — Alerting & UI

- [x] 10.1 Scheduled query alerts: cron-style schedule, query + threshold
      condition, webhook notification (email later); runs on control leader
- [x] 10.2 UI (separate NextJS project, S3+CloudFront pattern): search screen
      (query, time picker, histogram, results), stream management, retention,
      users/keys, alerts

## Phase 11 — Review pass

Standard review agents only (no multi-agent workflow orchestration). Findings
are presented grouped by severity and wait for per-finding direction — never
auto-applied.

- [x] 11.1 Security review (`/security-review`): full pass over the codebase —
      auth paths, ingest parsing (untrusted NDJSON/syslog/GELF input), TLS
      config, FIPS algorithm usage, SQL injection surface
- [x] 11.2 Code review (`/code-review`): correctness pass over the core crates
      (index, metastore, ingest, search)
- [x] 11.3 Performance/quality review agent: hot paths (bulk parsing, split
      search/merge, WAL), allocation patterns, query efficiency vs the
      benchmark numbers from phase 6
- [x] 11.4 Action items: all review findings fixed (blanket approval); see git log. Critical + all High/Medium + most Low addressed; two design notes accepted as known v1 behavior (at-least-once on crash-between-publish-and-confirm; stop-at-first-corruption WAL replay).
      normal sub-phase commits

## Phase 12 — Native split replication (`replicated` storage backend)

HA on plain block storage with no external object store: each node keeps a
local fs object root, splits are replicated to `replication_factor` nodes at
upload time, reads fall back to a live holder over HTTP, and the control
leader repairs under-replication. Postgres remains the source of truth
(placement lives in the metastore); splits are immutable so replication is
whole-file copy, never sync.

Design decisions (locked):
- Placement is tracked per storage key in a new `object_locations` table —
  a storage-layer concern keyed by key, not split_id, so the `Storage` trait
  stays object-agnostic.
- Write path: `put_file` writes the local root first, then pushes to
  `replication_factor - 1` live storage-role peers. Publish requires
  `write_quorum` successful copies (default: min(2, replication_factor));
  under quorum the error propagates and the ingest pipeline's existing
  WAL-backed retry handles it. Repair closes the gap to full RF later.
- Read path: local root hit → serve; miss → look up holders in the
  metastore, ranged GET from a live holder. `SplitCache` above the storage
  layer keeps hot ranges local, so peer reads are cold-path only.
- Peer API is internal-only: bearer token (`cluster.internal_token`,
  constant-time compare) over the existing TLS listener; mounted only when
  `backend = "replicated"`.
- Ingest WAL stays node-local and unreplicated (accepted RPO: acked docs on
  a dead node are stranded until its volume returns — same as today, and
  WAL forwarding stays in Deferred).
- Heartbeats must advertise a dialable address: new `node.advertise_addr`
  (falls back to bind_addr) replaces the current `0.0.0.0` heartbeat value.

- [x] 12.1 Metastore + config groundwork: sqlx migration for
      `object_locations (storage_key, node_id, size_bytes, created_at,
      PK(storage_key, node_id))` + index on node_id; metastore methods
      (record/remove location, holders_of, locations_on_node,
      under_replicated_keys); `node.advertise_addr` config wired into the
      heartbeat; `storage.replication_factor`, `storage.write_quorum`,
      `cluster.internal_token` config fields + example toml
- [x] 12.2 Internal object API on the axum server (mounted only for the
      replicated backend, token-gated): ranged
      `GET /_rsearch/internal/objects/{key}` served from the local root;
      streamed `PUT /_rsearch/internal/objects/{key}` (atomic tmp+rename,
      fsync — reuse FsStorage write discipline);
      `POST /_rsearch/internal/replicate` (pull `key` from `source_addr`)
- [x] 12.3 `ReplicatedStorage` backend in rsearch-storage: wraps local
      FsStorage + peer HTTP client + metastore handle; put/put_file with
      peer push + quorum + location records; get/get_range with peer
      fallback; delete fans out to all holders and clears location rows
      (tolerates dead holders); list from `object_locations`; factory
      wiring. Write-target selection is bytes-aware: prefer live,
      non-draining storage nodes holding the fewest total bytes (aggregate
      over `object_locations`), so new nodes absorb writes first
- [x] 12.4 Repair + lifecycle on the control leader: re-replication job
      (scan under-replicated keys, instruct a healthy non-holder to pull
      from a live holder), prioritizing keys with the fewest live holders;
      under-replication counts holders against a short staleness threshold
      (`control.repair_stale_secs`, default 300) — NOT the 3600s dead-node
      expiry, which only governs row cleanup; purge location rows for
      expired nodes inside the dead-node expiry path; GC delete path
      verified against fan-out
- [x] 12.5 Cluster test + docs: extend `tests/cluster/run-cluster-test.sh`
      with a replicated-backend topology (3 nodes, rf=2, kill a holder,
      verify search still answers and repair restores rf); README + example
      config section on HA-on-block-storage
- [x] 12.6 Graceful drain/decommission: `draining` flag on the nodes table
      + admin endpoint (`POST /_rsearch/nodes/{id}/drain`, DELETE cancels);
      draining nodes are excluded from write-target selection; drain job on
      the control leader copies everything in the node's `object_locations`
      to healthy nodes while it still serves reads; node deletes cleanly
      once empty. Implementation note: bulk ingest returns 503 on the
      draining node (flag propagates via heartbeat) so the WAL empties as
      batches age out; syslog/GELF listeners keep running — operators
      repoint shippers (documented in README)

- [x] 12.7 Containerized HA topology + test: `docker-compose-replicated.yml`
      reference stack (3 all-role nodes, per-node volumes as block-device
      stand-ins, factor 2) and `tests/cluster/run-ha-compose-test.sh` —
      container-level checks the process suite can't do: hard-stop a data
      node (volume persists), repair on survivors proving leader failover,
      rejoin with the original volume (block-device reattach), rejoined
      node taking new replica writes. Dockerfile builds with clang (the
      aws-lc FIPS delocator rejects newer GCC asm) + .dockerignore so the
      build context excludes target/bench-data

## Phase 13 — Release prep (crates.io)

- [x] 13.1 Publish readiness: workspace `publish = true` with per-crate
      description/repository/readme/keywords/categories; internal path deps
      carry registry versions; migrations moved into `rsearch-metastore`
      (embedded in its package; `sqlx migrate run` now takes
      `--source crates/rsearch-metastore/migrations`); rsearch-bench stays
      unpublished; deny.toml GPL exceptions for the workspace's own crates
      (allowlist remains third-party-only); RELEASING.md with versioning
      policy + dependency-order publish; README install section + crate
      table. Verified: `cargo package --list` per crate, full
      `cargo publish --dry-run` on rsearch-common (dependents can only
      verify once deps are live — publish order in RELEASING.md), ci.sh
      green. All 8 crate names confirmed free on crates.io (2026-07-29).
- [x] 13.2 Review pass on phases 12–13 (single review agent, no workflow)
      + all 11 findings fixed with blanket approval:
      C1 dead-node expiry keeps a key's last placement rows + startup
      rejoin scan re-announces local files (if-known guard);
      H1 peer client connect/per-op timeouts + quorum acks detach
      straggler pushes (sourced from the durable root copy);
      H2 under_replicated_keys gains a fresh-write age grace
      (repair_stale_secs); H3 unique streamed temp names + temp cleanup
      on failure; M1 quorum rollback also deletes copies that landed on
      peers (and local-record failure deletes the local file);
      M2 late replicate completions use record-if-known and discard the
      file if the object was deleted; M3 replicated backend refuses
      wildcard advertise addresses at startup; L1 cluster.peer_ca_file
      for private-CA peer TLS; L2 replicate source_addr restricted to
      registered node addresses; L3 range-header checked math + fs-level
      range clamping; L4 drain deletes the file on the draining node via
      peer DELETE (row-only fallback if unreachable)

## Phase 14 — Document mode: index/update/delete by `_id` (issue #34)

Goal: let an application use rSearch as a search index for *records it
edits* — delete by `_id`, `index` on an existing `_id` replaces, stock ES
client `_doc` routes, and a bounded/forced visibility window — without
changing the log path's cost model. Design (Lucene live-docs in cache form,
tombstones in the metastore since splits are immutable shared objects):

- Every new split stores two reserved fields: `_id` (STRING|STORED, the
  client's id or a generated UUID) and `_seq` (i64 INDEXED|FAST, a
  node-local monotonic micros-since-epoch stamp taken when the write is
  accepted). `SplitMeta.schema_version = 1` marks such splits; `0`/absent
  = legacy (no ids — treated as never tombstoned).
- A stream has `mode` ∈ {`log` (default), `document`}. Only document-mode
  streams accept `delete`/`update`, write tombstones, and pay the
  exclusion filter at query time. Log streams are untouched.
- `doc_tombstones(seq BIGSERIAL, stream_id, doc_id, before_seq)`: "hide
  every doc with this `_id` whose `_seq < before_seq`". `delete` inserts
  (`before_seq = now`); `index`/`create`/`update` in document mode insert
  (`before_seq = the new doc's _seq`) then WAL-append the doc, so reads
  see exactly the newest version. Tombstone rows are written *before* the
  WAL so a crash can't leave a replayed doc without its tombstone.
- Search (every path funnels through `SearchService::search`): per
  document-mode stream, the tombstone list is loaded incrementally (by
  `seq`) into a short-TTL cache; per split the applicable tombstones are
  resolved to an excluded doc set (term lookup on `_id` + `_seq` fast
  column) and cached on the `SplitReader` (incremental by tombstone seq —
  splits are immutable so the set only grows). The main query is wrapped
  as `bool{must: q, must_not: ExcludeDocs}` so counts and aggregations
  are correct; the H3 doc_count/skip_count fast paths are disabled when a
  split has exclusions.
- Compaction makes erasure physical: the merge job applies tombstones when
  it re-indexes, records `tombstone_seq_applied` on the new split, and a
  document-mode split with pending tombstones is rewritten on its own once
  enough have accumulated or the oldest is past `compact_max_age_secs`
  (bounded erasure latency). Tombstones are purged once no published split
  can still contain a doc they hide.

- [x] 14.1 Persist `_id` + `_seq` end to end: reserved schema fields
      (appended after mapped fields so legacy split ordinals are
      unchanged), `SplitMeta.schema_version`, `SplitBuilder::add_document
      (doc, source, id, seq, fallback_ts)`, WAL payload v2 (flagged
      stream_len high bit; legacy records replay with a generated id and
      seq 0), `WorkItem{source,id,seq,pos}`, bulk/syslog/GELF/replay paths
      carry them, merge re-indexes preserving id/seq, search hits return
      the real `_id` (page fetch reads it from the doc store; legacy
      splits keep the synthetic `split:seg:doc` id), `term`/`terms` on
      `_id` and the `ids` query resolve `_id` by name against each split's
      own schema. Per-split query translation uses the split's own
      mapping (fixes ordinal drift after mapping changes).
- [x] 14.2 Stream `mode`: migration adds `streams.mode TEXT NOT NULL
      DEFAULT 'log' CHECK (mode IN ('log','document'))`; `StreamRecord.mode`
      + all column lists; `PUT /{index}` accepts `{"settings":{"index":
      {"mode":"document"}}}` (also top-level `"mode"`); mode is fixed at
      creation (409 on change); `GET /{index}/_settings`, `GET /{index}`
      (settings+mappings), `_cat/indices` show mode; `ingest.
      document_max_batch_secs` (default 5) bounds time-to-searchable for
      document-mode streams; `PUT /{index}` classifies as
      `Ingest(index)` (ingest keys already create streams via `_bulk`).
- [x] 14.3 Tombstones + deletion semantics: migration `doc_tombstones`
      (+ `splits.seq_min/seq_max/tombstone_seq_applied`); metastore
      upsert-batch / list-since-seq / stats; bulk `delete` accepted on
      document-mode streams (rejected with the existing message on log
      streams), `index`/`create` on document-mode streams tombstone older
      versions; `_version` in responses = `_seq`; search-side exclusion
      (ExcludeDocs query, per-reader excluded-doc cache, per-stream
      tombstone cache with TTL + local invalidation on write, fast paths
      disabled when exclusions apply). GET-by-id helper (term on `_id`,
      exclusions applied, newest `_seq` wins) used by 14.4.
- [x] 14.4 ES document routes: `PUT/POST /{index}/_doc/{id}`, `POST
      /{index}/_doc` (generated id), `GET/HEAD /{index}/_doc/{id}`,
      `DELETE /{index}/_doc/{id}`, `PUT/POST /{index}/_create/{id}`
      (409 if a live doc exists — checked against published splits, see
      visibility caveat), `POST /{index}/_update/{id}` (`doc` merge,
      `doc_as_upsert`; no scripts), bulk `update` (same semantics),
      `POST /{index}/_delete_by_query`; all on document-mode streams
      only (log streams 400 with a clear reason); `classify()` arms:
      `_doc`/`_create`/`_update`/`_delete_by_query` writes →
      `Ingest(index)`, reads → `Search(index)`.
- [x] 14.5 `?refresh=true|wait_for` on `_bulk` and the document routes
      (document-mode streams): pipeline `flush_stream(stream)` cuts the
      stream's current batch and resolves once it is published; bulk
      handoff forwards the flag. Document the default window
      (`ingest.max_batch_secs` / `document_max_batch_secs`).
- [x] 14.6 Compaction + purge: merge applies tombstones and stamps
      `tombstone_seq_applied`; new control job rewrites document-mode
      splits with pending tombstones (`compact_min_tombstones`,
      `compact_max_age_secs`); tombstone purge once no published split
      can hold a hidden doc; metrics for tombstones pending/purged.
- [x] 14.7 Tests + docs: unit tests (WAL v2 + legacy replay, bulk parse
      of delete/update, exclusion query, tombstone applicability), an
      ignored Postgres test for tombstone SQL, a `tests/cluster/
      run-document-mode-test.sh` end-to-end (index → replace → delete →
      refresh → compaction → GET 404); README document-mode section +
      auth doc leading with `Authorization: Bearer`; reply on #34.

## Phase 15 — Embedded Raft metastore, remove Postgres (issue #91, v1.0.0)

Design: `docs/raft-metastore.md`. One PR (`feat/raft-metastore-91`), one commit
per sub-phase. Breaking: no migration path — v1.0 clusters start fresh.

- [x] 15.0 Design doc (`docs/raft-metastore.md`) + this phase + locked-decision update
- [x] 15.1 State machine core in `rsearch-metastore`: pin `openraft`/`redb`; redb
      tables, key codecs, versioned values, counters, secondary indexes, stats;
      `Command` enum + `apply` (one write txn, leader-stamped `now`, bounded work,
      term fencing, CAS swap, tombstone re-stamp, first-admin, cascades); local
      read API. Unit tests per command (atomicity, constraints, ordering).
- [x] 15.2 openraft storage on redb: log store (raft.redb), state-machine adapter
      (applied id + membership in the apply txn), snapshot build (read-txn export)
      / install (tmp + atomic swap); single-voter `Metastore::open`; writes via
      `client_write`, reads local; `LeadershipGuard`; dedicated Raft runtime.
      Crash/re-apply tests.
- [x] 15.3 Port the metastore test suite (`tests/metastore_pg.rs` → Raft, no
      backdating through `pool()`; explicit `now` instead).
- [x] 15.4 Server/ingest/search integration on single node: new config
      (`cluster.seed_nodes`, `initial_voters`, `bootstrap_single_node`, metastore
      raft/backup settings; drop `database_url`/`max_connections`), persisted
      node id + cluster uuid, startup; callers moved to the new API (batched
      `StageAndPublish`/`RecordLocations`/`DeleteSplits`, guard-fenced control
      loop with `confirm()` before deletes, mapping CAS, `CreateUser{admin_if_first}`,
      reconcile writes only missing rows, `api_key_by_hash` read-only); scroll
      contexts stay replicated (linearizable get/list) for clear-scroll parity;
      HTTP binds first behind a swappable router so peers reach the metastore
      RPCs while the node starts; Postgres code, migrations and sqlx removed.
- [x] 15.5 Multi-node: openraft network over `/_rsearch/internal/raft/*`, write
      forwarding (`/_rsearch/internal/meta/write`, never for fenced commands),
      join/bootstrap, cluster-uuid header, voter/learner admin endpoints,
      2/4-voter refusal, token + advertise addr required on all multi-node
      clusters, readiness gate (503), read-index RPC for learners, RYW
      (write returns log index), refresh-wait fan-out (`sync_cluster` after
      `_refresh` / `?refresh`), admin endpoints `/_rsearch/cluster/metastore`,
      `/_rsearch/cluster/voters/{id}`, `/_rsearch/cluster/members/{id}`.
      In-process cluster tests (forwarding, learner join, failover fencing,
      snapshot catch-up, minority refusal) + a live 3-process run.
- [x] 15.6 Liveness: leader-held heartbeats, liveness map in heartbeat replies
      cached on every node, durable registry (`RegisterNode`/`TouchNodes`),
      new-leader hold for repair/expire/stray/drain.
- [x] 15.7 Backup & DR: `meta-backup/` on voters (+ `_meta-backup/` on s3,
      excluded from sweeps), `metastore force-new-cluster`, `metastore restore`
      with safe mode + footer re-registration pass.
- [x] 15.8 Ops: `metastore dump|get` CLI + internal debug endpoints
      (`/_rsearch/internal/debug/{dump,get}`), `rsearch_raft_*`
      and clock-skew metrics, `rsearch_control_leader` from Raft, `_cluster/health`
      reflects quorum/readiness/safe mode.
- [x] 15.9 Remove Postgres: sqlx + migrations + `metastore_pg.rs`, postgres compose
      services, `DATABASE_URL` everywhere; port psql-based scripts (`tests/cluster/*`,
      `tests/e2e/run-e2e.sh`, `scripts/bench.sh`) to the dump/get surface
      (`tests/cluster/lib-meta.sh`; `control.reconcile_verify_min_age_secs`
      replaces SQL backdating); S3 reference topology now 3 control voters;
      `deny.toml` (drop md-5 exception, add openraft/redb licences); README,
      ONBOARDING, RELEASING, `rsearch.example.toml`, HA compose + comments;
      1.0 upgrade notes (fresh start + wipe storage, 3 voters, NTP, token
      required, backup/restore).
- [x] 15.10 Verification (2026-11-30; HA compose suite and bench not run — see below): suite single + 3-voter via learner; kill -9 between
      append/apply; HA compose with no Postgres (leader kill mid-`_bulk` and
      mid-merge: no lost/dup docs, no double-published merge, no repair storm);
      1/3 and 2/3 voter loss; fresh-learner auth; concurrent `_id` updates via
      lagging learners; refresh-on-A/search-on-B parity vs reference OpenSearch;
      cross-node scroll; restore + force-new-cluster drills; `cargo deny`, FIPS +
      UBI images; bench (replicated + s3): `_bulk`, search p50/p99, raft
      commits/s, reconcile log volume, snapshot transfer at millions of rows.
      Done: unit + single-node + in-process cluster suites (forwarding,
      learner join, failover fencing, snapshot catch-up, minority refusal,
      backup/restore/force-new-cluster); run-document-mode / run-compat /
      run-mapping-compat / run-replicated / run-cluster scripts all pass on a
      release build; live 3-process kill-the-leader run. Not run: the HA
      compose suite (its `down -v` would wipe this host's live rsearch-ha
      volumes), the bench comparison, FIPS/UBI image builds.

## Deferred (explicitly out of v1)

- Document mode follow-ups (phase 14): a per-node recent-writes buffer so
  `update`/`create`/GET see documents before their split is cut (today:
  use `?refresh=wait_for`); glob patterns in API-key stream scopes
  (`app-*`); `_mget`; `_update` scripts; `_version`-based optimistic
  concurrency (`if_seq_no`)

- Distributed search fan-out across searchers (any searcher answers alone in v1)
- Replicated ingest WAL; Kafka/Kinesis sources
- Painless scripting, ingest pipelines/extractors beyond routing rules
- OpenSearch Dashboards compatibility (Grafana is the v1 dashboard story)
- kNN/vector search; SQL endpoint
- License-server integration (ls/api) for commercial self-hosted builds

## Execution rules

One sub-phase at a time; mark [x] when done. `cargo check` clean, then commit
after each sub-phase. Metastore format changes are versioned value upgrades
inside `rsearch-metastore` (no SQL migrations since Phase 15); cover each with
a test. Update README on significant changes. Commit progress if
context gets long.

## Phase 16 — OpenSearch API parity from the API-spec conformance run

Source: opensearch-api-specification test runner (f0821a9), 10 core areas
(`_core indices search cat cluster query nodes ingest list search_pipeline`),
rSearch vs a throwaway OpenSearch 3.8. OS passes 220/223 stories; rSearch 9
(after PR #96). Most rSearch failures are the first request of a story hitting
an API that does not exist. Ordered by client impact (pvitl/iWorldreg, OS
clients, Grafana/Dashboards); one PR per sub-phase. Plugin areas (ML,
query datasources, k-NN, security) are out of scope.

Approved 2026-11-30. Decisions (2026-11-30): **D1 = (a)**, **D2 = (b)**.
- D1. `refresh` on log-mode streams. Today `?refresh=` and `_refresh` cut only
  document-mode streams (#80 policy); log-mode docs wait up to
  `max_batch_secs` (30s). OS clients/tests write-then-search. Options: (a)
  cut log streams too (small splits, merged later), (b) keep the policy.
- D2. Default index mode. `PUT /{index}` without `mode` and auto-create give a
  log-mode index, so `PUT/POST /{index}/_doc/{id}` 400s. Options: (a) default
  to document mode, (b) promote log→document on the first `_id` write,
  (c) keep the policy.

- [x] 16.0 Implement D1(a) — `?refresh=`/`_refresh` cut log-mode streams too —
      and D2(b) — the first `_id` write (`_doc/{id}`, `_create`, bulk
      `index`/`create` with `_id`, `_update`, `delete`) promotes a log-mode
      stream to document mode (Raft command, worker rebinds; docs already in
      log splits stay id-less).
- [x] 16.1 Multi-index search: `GET/POST /_search` and `/_count` (all
      indices), `a,b/_search`, globs matching >1 stream, `_all`; per-stream
      fan-out merged with the existing split merge (sort/aggs/scroll/
      search_after across streams); auth re-check per expanded stream;
      `_index` on each hit. Prerequisite for aliases and templates.
- [x] 16.2 Aliases: `PUT/POST/DELETE /{index}/_alias(es)/{name}`,
      `POST /_aliases` (add/remove/remove_index actions, `is_write_index`,
      `filter`, `routing` accepted), `GET /_alias[/{name}]`,
      `HEAD /_alias/{name}`, `/{index}/_alias`; aliases resolve in search,
      count, msearch, bulk/doc writes (write index), `_cat/aliases`. Raft
      table `aliases`.
- [x] 16.3 Index templates: `_index_template` (composable, priority,
      `index_patterns`, `template.settings/mappings/aliases`, `composed_of`),
      `_component_template`, legacy `_template`; applied on create and
      auto-create; `_index_template/_simulate[_index]`; `_cat/templates`.
- [x] 16.4a Index settings + lifecycle: `PUT /{index}/_settings` (dynamic:
      `number_of_replicas` accepted, `index.blocks.*`, `refresh_interval`,
      retention), `_close`/`_open`, `PUT /{index}/_block/{block}`,
      `_rollover` (aliases), `_resolve/index`.
- [ ] 16.4b Data streams: `_data_stream` (create/get/delete, `_stats`,
      `_modify`), template `data_stream` + `timestamp_field` (needs a
      per-index timestamp field in the indexer), backing indices
      `.ds-{name}-000001`, create-only writes, `_rollover` of a data
      stream, data streams in `_resolve/index`.
- [ ] 16.5 Document APIs: `_mget` (both forms, `_source` filtering),
      `_explain/{id}`, `_update_by_query`, `_reindex` (same-cluster, query,
      `dest.op_type`, script-free subset), `_termvectors` (needs D2 + term
      vectors).
- [ ] 16.6 Search surface: point-in-time (`POST /{index}/_search/point_in_time`,
      `DELETE /_search/point_in_time[/_all]`, `pit` in search: a pinned split
      set, like scroll), `_validate/query`, `_field_caps`,
      `_mapping/field/{fields}`, `_search_shards`, `_rank_eval`, `filter_path`
      response filtering (every API), `filters`
      aggregation (many bodies → the filter-agg builder from PR #96).
- [ ] 16.7 Templates/scripts: stored scripts (`_scripts/{id}`,
      `_script_context`, `_script_language`), `_search/template`,
      `_msearch/template`, `_render/template` (mustache only; no painless
      execution).
- [ ] 16.8 `_analyze` (standard/simple/whitespace/keyword analyzers, a
      tokenizer + filter chain, field-based analysis).
- [ ] 16.9 Pipelines: ingest pipelines (`_ingest/pipeline`, `_simulate`,
      `?pipeline=` on writes; set/remove/rename/lowercase/date/grok/... subset,
      `_ingest/processor/grok`) and search pipelines (`_search/pipeline`;
      `filter_query`, `rename_field`, `normalization` processors subset).
- [ ] 16.10 Cluster/node info: `_cluster/settings` (GET/PUT persistent and
      transient, stored but mostly no-op), `_cluster/state`, `_cluster/stats`,
      `_cluster/health/{index}`, `_cluster/allocation/explain`, `_nodes`,
      `_nodes/{id}/info|stats|usage`, `_nodes/hot_threads` (text stub).
- [ ] 16.11 `_cat` family (text and `?format=json`, `?v`, `?h=`): `_cat`
      (help), `health`, `count`, `shards`, `segments`, `allocation`,
      `cluster_manager`, `aliases`, `templates`, `thread_pool`, `plugins`,
      `nodeattrs`, `recovery`, `repositories`, `tasks`, `fielddata`,
      `indices/{expr}`; `_list/indices`, `_list/shards`.
- [ ] 16.12 Index maintenance no-ops with OS shapes: `_flush`, `_forcemerge`
      (map to a merge request), `_cache/clear`, `_refresh` already done,
      `_stats`, `_segments`, `_recovery`, `_shard_stores`, `_upgrade`,
      `_dangling`.
- [ ] 16.13 Mapping types and params: `nested` (block-join or flattened
      with query rewrite — design note first), `unsigned_long`, `xy_point` /
      `geo_point` (+ `geo_*` queries), `term_vector` (store, enable 16.5's
      `_termvectors`), `knn_vector` only if we take on vector search (out of
      scope otherwise).
- [ ] 16.13b Custom date `format` on `date` fields (decided 2026-12-01:
      keep rejecting non-default formats until this lands; never accept
      a format rSearch cannot honor). Java/OpenSearch pattern subset
      (`yyyy-MM-dd HH:mm:ss`, `yyyy-MM-dd`, `||` alternatives, named
      formats like `strict_date_optional_time`, `epoch_millis`,
      `epoch_second`, `basic_date`), applied at ingest (parse to the
      stored millis), in range/term queries and date-math, and in
      `_source`-independent outputs (`docvalue_fields`, aggregation
      `key_as_string`). Unblocks the 3 template spec stories
      (`indices/index_template`, `indices/component_template`,
      `_core/template`) that only fail on this.
- [ ] 16.14 Rerun the spec runner, then OpenSearch Benchmark, then the YAML
      REST tests (conformance steps 2 and 3).

## Phase 17 — v1.0.0 benchmarks: OpenSearch Benchmark + bench.sh (2026-12-01)

Decisions (2026-12-01): OpenSearch 3.8 as the comparison target (2 GB heap,
port 9201, never the live `:9210`); implement only endpoints that block OSB
(pull forward from 16.10–16.12), exclude other failing ops via
`--exclude-tasks` and list them; workloads `http_logs` (full) + `big5`
(smallest corpus, disk permitting). OSB runs from its Docker image.

- [x] 17.1 (B1) OSB `--test-mode` dry run of `http_logs` and `big5` against
      both systems; gap list (blocks OSB / per-query failures) → checkpoint.
      Done 2026-12-01 with OSB 2.5.0 (Docker) vs OpenSearch 3.8.0.
      `http_logs` corpus is withdrawn upstream (license review) → `big5`
      (corpus_size 60) is the workload. OpenSearch: 0% errors. rSearch gaps:
      - Blocks OSB: `GET /` lacks `build_hash`/`build_date`/`build_snapshot`/
        `distribution`; no `GET /_nodes` (info); `type: object` + nested
        `properties` mappings rejected (create-index fails).
      - Silent wrong results: explicitly mapped dotted field (`process.name`)
        does not match nested JSON docs (`{"process":{"name":..}}`) → 0 hits
        (dynamic mapping works).
      - Admin (non-fatal): `_cluster/health/{index}`, `_forcemerge`,
        `_stats` (index + `_all`), `_nodes/stats`, `_cat/indices/{index}`.
      - Queries (10/39 ops fail): `search_after` with a date string for a
        date sort; composite `terms` source without `size`; `calendar_interval`
        hour/minute in `date_histogram` (500 from tantivy) and `day` in
        composite; `auto_date_histogram`.
      - Minor: sort values carry an extra internal tiebreaker
        (`[ts, id]` vs `[ts]`); time-pruned search (0 splits) omits
        `aggregations` and reports `_shards.total: 0`; `terms` on a `text`
        field → 500 internal_error (OS: 400 illegal_argument).
      Tooling (scratchpad, not committed): logging/stubbing proxy on :9202,
      query replay diff (11/35 unique queries match before fixes).
- [x] 17.2 (B2) Fix the 17.1 gaps — user chose "fix everything"
      (2026-12-01). One branch `fix/osb-parity`, one commit per area
      (stacked PRs avoided): object mappings + nested docs; cluster/admin
      endpoints (pulls `_forcemerge`, `_stats`, `_nodes`, index health,
      `_cat/indices/{index}` forward from 16.10–16.12); aggregations
      (calendar intervals, auto_date_histogram, composite, date-metric
      units, shapes); search_after date strings, `regexp`,
      `match_only_text`. Parity test `tests/cluster/run-osb-parity-test.sh`.
      Result: OSB big5 test mode on workloads branch 3 (pass
      `--workload-revision=origin/3`: rSearch reports ES 7.17, which
      selects the ES-7 branch) runs 49/49 ops with 0% errors; all 46
      unique queries match OS 3.8 on status, totals and aggregations.
      Open: #10 (`sort` carries the `_seq` tiebreak — needs a decision,
      deliberate since #52); remaining order differences are by design
      (newest-first for unsorted/scored queries, timestamp tie-break).
- [x] 17.3 (B3) `bench.sh`: pin OS image, results to
      `bench-results/<date>-<sha>/`, `_refresh` instead of fixed sleep,
      3 runs → median, concurrent query mode, RSS/CPU sampler usable during
      OSB runs. Done 2026-12-01: OS pinned to `3.8.0`; `rsearch-bench
      query --runs N --concurrency C` (medians + per-run values + qps);
      `scripts/bench-sample.sh` (`--pid`/`--container`, CSV, SIGTERM
      stop) used by bench.sh and standalone during OSB; summary.md/json
      + meta.json per run; no more `pkill -x rsearch` (fails on a busy
      port instead). Smoke-tested both systems (identical hit counts).
- [ ] 17.4 (B4) Full runs: OSB `http_logs`, `big5`, `compare`; bench.sh
      5k/10k eps; RSS/CPU during OSB ingest
- [ ] 17.5 (B5) BENCHMARKS.md "v1.0.0" section (July numbers kept as
      history), README note
