# rSearch

[![Discord](https://img.shields.io/badge/chat-Discord-5865F2?logo=discord&logoColor=white)](https://discord.gg/VXCQvUSk4Q)

FIPS-compliant, cluster-ready log search server written in Rust. A lightweight
replacement for the Graylog/OpenSearch stack: single static binary, no JVM,
no garbage collector.

## Highlights

- **OpenSearch-compatible wire subset** — `_bulk`, `_search`, `_cat`, and
  cluster health endpoints; works unmodified with Vector, Fluent Bit,
  Filebeat, and Grafana's Elasticsearch datasource
- **FIPS from the ground up** — all TLS via rustls with the aws-lc-rs FIPS
  provider (CMVP-validated), approved algorithms only, enforced by a
  `cargo deny` gate in CI
- **Cluster-ready by design** — immutable index splits in object storage
  (S3, MinIO, or local disk), an embedded Raft-replicated metastore (no
  external database), stateless searchers; a single node is just a
  cluster of one
- **HA on plain block storage** — the `replicated` backend keeps split
  copies on N nodes' local disks with quorum writes, peer reads, and
  automatic re-replication; no external object store required
- **Tantivy index engine** — Lucene-class full-text search and
  ES-compatible aggregations with predictable, GC-free latency
- **Document mode for application data** — per-index `mode: document`
  turns on index-replaces / delete-by-`_id` / `_doc` routes /
  `?refresh=wait_for`, with tombstones applied at query time and made
  physical by compaction; log indices stay append-only and cost nothing
  extra until their first `_id` write promotes them (see
  [Document mode](#document-mode-application-indices))

## FIPS compliance

All cryptography flows through **aws-lc-rs in FIPS mode** (the AWS-LC
Cryptographic Module, CMVP-validated under FIPS 140-3), pulled in via
rustls's `fips` feature. The exact CMVP certificate is determined by the
pinned `aws-lc-fips-sys` version in `Cargo.lock`; see the
[aws-lc-rs FIPS documentation](https://aws.github.io/aws-lc-rs/fips.html)
for the certificate covering each module release. The server refuses to
start TLS unless `ServerConfig::fips()` reports true.

Enforcement is structural, not procedural:

- `deny.toml` bans `ring`, `openssl`, `md5`/`md-5`, `argon2`, `bcrypt`,
  `scrypt`, and unvalidated RustCrypto implementations from the entire
  dependency graph
- `scripts/ci.sh` runs `cargo deny check bans licenses` on every build;
  a banned crate anywhere in the tree fails CI
- Building the FIPS module from source requires CMake and Go on the
  build host (validated-module build procedure)

Passwords (phase 9) use PBKDF2-HMAC-SHA256. Non-security hashing
(document IDs, cache keys) uses clearly non-cryptographic hashes so
intent stays auditable.

Documented `deny.toml` exception (wire-protocol legacy, not a security
function): S3 Content-MD5 integrity headers (aws-smithy-checksums).

## Status

v1 core complete. See `working-plan.md` for the phase breakdown and
`BENCHMARKS.md` for the rSearch-vs-OpenSearch gate results (~9× less
memory, ~5× less CPU at 5k events/s, query-latency parity). Re-run them
with `scripts/bench.sh`; results land in `bench-results/<date>-<sha>/`.

## Architecture (short version)

Ingest nodes accept logs (`_bulk`, syslog-TLS, GELF), write a local WAL,
build immutable Tantivy splits, and publish them to object storage. The
embedded metastore tracks splits, streams, nodes, placement, auth and
retention: it is replicated with Raft (openraft) across the control-role
nodes and kept in redb on every node's disk, so there is no database to
run (design: `docs/raft-metastore.md`). Stateless
search nodes prune splits by time range via the metastore and execute
queries directly against storage through a local cache. Splits are read
in 256 KiB blocks, so a query downloads only the byte ranges it touches —
an aggregation reads the fast-field columns it aggregates, not the
document store. Blocks are cached in memory (`search.memory_cache_mb`) in
front of local disk (`search.cache_max_mb`). Merges and compaction read
through private buffers and never evict what searches have cached. One
binary runs any combination of roles: `rsearch --roles ingest,search,control`.

## Install

From crates.io (builds the FIPS module from source — needs CMake, Go,
and clang on the build host):

```bash
CC=clang CXX=clang++ cargo install rsearch-server   # installs the `rsearch` binary
```

Or build from a checkout with `CC=clang CXX=clang++ cargo build
--release` (clang is required: the aws-lc FIPS delocator rejects newer
GCC assembly). Container images build from the included `Dockerfile`.

## Quick start

```bash
# 1. build (see Install above for toolchain requirements)
CC=clang CXX=clang++ cargo build --release

# 2. run a single-node cluster (all roles; local-disk storage by default,
#    or point [storage] at S3/MinIO). No database is needed.
RSEARCH_CLUSTER__BOOTSTRAP_SINGLE_NODE=true ./target/release/rsearch --roles ingest,search,control
```

On first boot, auth is in
**bootstrap mode** (a startup warning is logged); create the first admin
to arm enforcement cluster-wide:

```bash
curl -XPUT localhost:9200/_rsearch/users/admin \
  -d '{"password":"choose-a-strong-one"}'
```

A reference multi-node topology (3 control + 2 ingest + 2 search over
MinIO) is in `docker-compose.yml`; the kill-a-node test
suite that exercises it is `tests/cluster/run-cluster-test.sh`, and
`tests/cluster/run-document-mode-test.sh` walks the document-mode API
end to end on a single node.

## HA on block storage (no object store)

The `replicated` storage backend turns each node's local disk (any block
device — EBS, iSCSI, plain SATA) into cluster storage with no external
object store and no database: only rSearch runs. Every split is written to
`storage.replication_factor` nodes (quorum-acknowledged before the
ingest WAL lets go of the data), reads fall back to a live holder over
the internal peer API, and the control leader re-replicates the copies
of a node that goes silent for `control.repair_stale_secs` (default
5 minutes). New or empty nodes absorb new writes first, so capacity
rebalances as data churns through retention.

```toml
[node]
advertise_addr = "node1.internal:9200"   # peers must be able to dial this

[storage]
backend = "replicated"
root = "/var/lib/rsearch/objects"        # this node's local object root
replication_factor = 2

[cluster]
internal_token = "<openssl rand -hex 32, same on every node>"
seed_nodes = ["http://node1.internal:9200", "http://node2.internal:9200", "http://node3.internal:9200"]
initial_voters = ["node1", "node2", "node3"]   # only read when the cluster is first formed
```

Operational notes:

- Scale in gracefully with `POST /_rsearch/nodes/{id}/drain`: the node
  keeps serving reads while the leader copies its objects to the other
  nodes, and it refuses new `_bulk` traffic (503) so its WAL empties out
  (repoint syslog/GELF shippers yourself). When the leader logs "drain
  complete" (its `object_locations` rows are gone) the node can be shut
  down. `DELETE` on the same path cancels a drain. A draining node takes
  no writes or repair copies, so don't leave the flag set on a node you
  mean to keep: `GET /_cat/nodes` reports `draining_since_secs`, and the
  leader warns every tick once a drain outlives
  `control.drain_warn_secs` (default 1h). If under-replicated data has
  nowhere else to go, repair will fall back to a draining node rather
  than leave a key one failure from loss (the drain job moves the copy
  off again later).
- The metastore (placement and all metadata) is replicated across the
  control-role nodes: run 3 (or 5) of them so one (or two) can fail. A
  minority keeps serving reads but refuses writes. See "Cluster
  metastore" below.
- With factor 2, the window between a node dying and repair completing
  is one further failure away from data loss; size
  `repair_stale_secs` and node count accordingly.
- An hourly reconcile sweep (plus one pass at startup) keeps each node's
  disk and the placement table honest in both directions: local files
  the table still knows are re-announced, orphaned files whose splits
  were deleted while the node was unreachable are removed, and placement
  rows whose file is gone from local disk — a node restarted onto a
  replaced or wiped data volume — are dropped so repair sees the real
  copy count and restores the factor
  (`rsearch_reconcile_phantom_placements_removed_total` counts these).
  Alert on `rsearch_reconcile_last_copy_placements_removed_total`: it
  counts phantom rows that were an object's *last* recorded copy, i.e.
  data that is likely lost — once the row is gone the repair job has
  nothing left to warn about, so this counter (and a per-key error log)
  is the durable signal. One deliberate exception: a sole-copy row on a
  node whose object root is *empty* is kept, not deleted — an unmounted
  volume looks identical to a replaced one, and that row may be the last
  true record (dead-node expiry preserves it for the same reason); it is
  error-logged every sweep until the volume returns or an operator
  intervenes.
- The ingest WAL stays node-local: docs acked but not yet published when
  a node dies are recovered by WAL replay when that node (or its volume)
  returns — same recovery story as the fs backend.

**Restarts and the WAL (#102).** Every write is fsynced to the WAL before
it is acknowledged, and once its split is published the record is marked
done in a per-segment `.ack` file (fsynced). A restart replays only what
was never published, so a crash neither loses acknowledged writes nor
duplicates published ones. A segment whose records are all published is
deleted at once. Replay never creates an index: writes to an index that
was deleted (or deleted and re-created) after they were accepted are
dropped, as a live node drops them. On SIGTERM or Ctrl-C a node stops
taking requests, publishes every buffered batch (up to 30s; anything left
replays on the next start) and leaves the metastore cleanly, so a graceful
restart has nothing to replay — this also makes `docker stop`, `pct stop`
and Kubernetes terminations clean, where rSearch runs as PID 1.
`tests/cluster/run-wal-replay-test.sh` restarts a node both ways and
checks the counts.
- TLS between peers uses the FIPS provider; set `cluster.peer_ca_file`
  to a PEM bundle when node certificates are signed by an internal CA
  (otherwise the public webpki roots apply). Peer endpoints share the
  API listener — keep the port on a trusted network segment.
- The server refuses to start the replicated backend with a wildcard
  (`0.0.0.0`/`[::]`) advertise address — peers must be able to dial
  `node.advertise_addr`.

A containerized reference topology (3 nodes, per-node volumes standing
in for block devices) is in `docker-compose-replicated.yml`. Two test
suites exercise the backend: `tests/cluster/run-replicated-test.sh`
(process-level: kill-a-holder, repair, drain, fan-out GC) and
`tests/cluster/run-ha-compose-test.sh` (container-level: data-node
death, leader failover, volume-reattach rejoin).

## Cluster metastore

rSearch keeps its cluster state (streams, splits, placement, nodes,
users, API keys, alerts, routing rules, scroll contexts) in an embedded
metastore, the way OpenSearch keeps cluster state: replicated with Raft
across the **control-role nodes** (the voters; the Raft leader is the
control leader) and stored in redb under `<data_dir>/meta` on every node.
Non-control nodes hold a replica as learners, so their reads are local;
writes go to the leader. Design and guarantees: `docs/raft-metastore.md`.

**Forming a cluster.** A node with no metastore state starts in one of
three ways (all in `[cluster]`):

- `bootstrap_single_node = true` — a one-node cluster (dev / single box).
- `initial_voters = ["c1", "c2", "c3"]` + `seed_nodes` — a new HA cluster;
  the listed control nodes find each other through the seeds and form it.
  Use 1, 3 or 5 voters (even counts are refused).
- `seed_nodes` only — join an existing cluster as a learner.

Every multi-node cluster needs `cluster.internal_token` and a
peer-dialable `node.advertise_addr`. A node's id is persisted in
`<data_dir>/meta/node_id` and must never change or be reused; give every
node a persistent data volume.

**Membership.** `GET /_rsearch/cluster/metastore` shows term, leader,
voters, learners and indexes. `PUT /_rsearch/cluster/voters` with
`{"voters": ["c1","c2","c3"]}` sets the whole voter set in one change (odd
count) — e.g. to grow back to 3 voters or swap a dead voter for a new one.
`POST`/`DELETE /_rsearch/cluster/voters/{id}` promote or demote one node,
and `DELETE /_rsearch/cluster/members/{id}` removes a dead node. A node
whose `meta/` was lost cannot rejoin while its id is still a voter:
remove it, let it rejoin as a learner, then promote it.

**Consistency.** Reads come from the local replica. Paths where a stale
answer would be wrong — auth bootstrap, session/API-key misses, document
tombstone bounds, scroll contexts — read through the leader's read index.
`_refresh` and `?refresh` wait until every live replica has applied what
the flush published, so a search on any node sees it.

**Backups and disaster recovery.** The leader writes a backup every
`metastore.backup_interval_secs` (default 15 min) to
`<data_dir>/meta-backup` on every voter (and `_meta-backup/` in the bucket
on S3). If quorum is lost but a voter survives, stop it and run
`rsearch metastore force-new-cluster --yes`: it applies the rest of its
log and becomes the only voter of a new cluster. If every voter's disk is
lost, `rsearch metastore restore <backup.snap>` rebuilds from a backup
while split files newer than the backup are re-registered from their
footers. Both start the new cluster in **safe mode** (no GC, retention,
merges or orphan sweeps). After either, wipe `<data_dir>/meta` on every
other node and restart them to rejoin, set the voters, and only then end
safe mode with `DELETE /_rsearch/cluster/safe_mode` (it never ends on its
own; `GET` shows it). `rsearch metastore dump|get` inspects a stopped node's replica.

**Monitoring.** `/metrics` exports `rsearch_raft_*` (term, leadership,
commit/applied indexes, follower lag, quorum-ack age),
`rsearch_metastore_ready`, `rsearch_metastore_safe_mode`,
`rsearch_metastore_backup_age_seconds` and `rsearch_clock_skew_ms` (NTP
is required: leader-stamped times drive GC grace, session TTLs and
alerts). `_cluster/health` is red without a leader, yellow in safe mode.

**Upgrading from 0.x (Postgres).** 1.0 has no migration path: start a
fresh cluster (empty `data_dir`, empty storage root/bucket prefix) and
re-ingest. `DATABASE_URL` and `metastore.database_url` are gone (an old
config key is rejected at startup).

## Configuration

Config loads from an optional TOML file (`--config`) with `RSEARCH_`
environment overrides (nested keys use `__`, e.g.
`RSEARCH_HTTP__TLS__ENABLED=true`). See `rsearch.example.toml` for the
full annotated set. Storage backends — S3, S3-compatible (MinIO), and
local filesystem — are equal citizens; self-hosted/air-gapped
deployments use static credentials in config so the AWS credential chain
and IMDS are never touched.

## API surface (OpenSearch-compatible subset)

| Area | Endpoints |
|------|-----------|
| Ingest | `POST/PUT /_bulk`, `POST/PUT /{index}/_bulk` (`index`, `create`, `update`, `delete` — an `_id` write promotes a log index to document mode; `?refresh=true\|wait_for` on every index) |
| Documents | `PUT/POST/GET/HEAD/DELETE /{index}/_doc/{id}`, `POST /{index}/_doc`, `PUT/POST /{index}/_create/{id}`, `POST /{index}/_update/{id}`, `GET /{index}/_source/{id}`, `POST /{index}/_delete_by_query` (document-mode indices) |
| Search | `POST/GET /_search` and `/{index}/_search` — the index is a name, comma list, globs, `_all`, or `-pattern` exclusions, searched as one (merged sort, totals and aggregations; a missing named index is a 404 unless `ignore_unavailable=true`, an index the sort field is unmapped in is reported as a shard failure) — (`?scroll=` opens a scroll), `POST/GET /_search/scroll[/{id}]`, `DELETE /_search/scroll[/{id}\|/_all]`, `GET/POST /_count` and `/{index}/_count` (same index expressions; `?q=` or a `query` body), `POST/GET /_msearch`, `POST/GET /{index}/_msearch` (default index for header lines without one) |
| Index admin | `PUT /{index}` (settings + mapping), `PUT /{index}/_mapping` (add fields), `GET /_mapping` and `GET /{index}/_mapping` (declared + dynamic fields; name, list, glob, or `_all`), `DELETE /{index}` (name, list, or glob; `_all` and `*` refused), `GET/HEAD /{index}`, `POST/GET /{index}/_refresh` and `/_refresh` (name, list, glob, or `_all`), `GET /_cat/indices[/{index}]` (`?format`, `?v`, `?h=`; JSON when neither `format` nor `v` is given), `GET /_stats[/{metric}]` and `/{index}/_stats[/{metric}]` (docs, store, splits as segments, `merges.current`; `level=shards`), `POST /_forcemerge` and `/{index}/_forcemerge` (asks the control loop for a merge pass now — rSearch merges continuously by policy, so this does not force a segment count) |
| Index settings & lifecycle | `GET /_settings[/{name}]`, `GET /{index}/_settings[/{name}]` and `/_setting/{name}` (`flat_settings`, `include_defaults`, name globs), `PUT /_settings` and `PUT /{index}/_settings`, `PUT /{index}/_block/{block}`, `POST /{index}/_close` and `/_open`, `GET /_resolve/index/{name}` (`expand_wildcards`), `POST /{alias}/_rollover[/{new_index}]` (`conditions`: `max_age`, `max_docs`, `max_size`; `dry_run`; body `settings`/`mappings`/`aliases`). Dynamic settings: `number_of_replicas` and `auto_expand_replicas` (stored and reported; rSearch has no shard replicas), `refresh_interval` (the index's batch age: a duration, never below 1s, or `-1` for no time-based cut), `blocks.{read,write,read_only,read_only_allow_delete,metadata}` (enforced with OpenSearch's `cluster_block_exception`s), `retention_hours`. Static settings (`number_of_shards`, `mode`, `analysis`) are refused with OpenSearch's non-dynamic error and any other setting as unsupported, rather than stored and ignored. A closed index refuses reads and writes with `index_closed_exception` (`ignore_unavailable` skips it), wildcards skip it, and its metadata stays readable. Rollover moves the alias's write role atomically (an explicit write index keeps the alias as `is_write_index: false`; an alias's only index loses it); conditions are measured on published splits. Other nodes see a settings, block or close change within their 5-second index cache. |
| Aliases | `PUT/POST /{index}/_alias(es)/{name}` and `/{index}/_alias(es)` (name in body), `PUT/POST /_alias(es)/{name}` and `PUT /_alias` (index in body), `DELETE /{index}/_alias(es)/{name}` (list, globs, `_all`), `POST /_aliases` (`add`/`remove`/`remove_index`, applied atomically), `GET/HEAD /_alias[/{name}]`, `GET /_aliases`, `GET/HEAD /{index}/_alias[/{name}]`, `aliases` in `PUT /{index}`, `GET /_cat/aliases[/{name}]` (text, `?v`, `?h=`, `?format=json`). An alias resolves wherever an index name does: search, count, msearch and scroll search its indices (each alias `filter` narrows its own index; an index also named directly is unfiltered), writes (`_bulk` items, `_doc`, `_create`, `_update`, deletes) land in its write index (`is_write_index`, or its only index), single-document reads need a one-index alias, and `GET/HEAD /{index}`, `_settings`, `_mapping` and `_refresh` expand it. `routing` is stored and reported but has no effect (no shards). An alias cannot share an index's name, deleting an index removes its aliases, and `DELETE /{alias}` is refused. |
| Templates | `PUT/POST/GET/HEAD/DELETE /_index_template[/{name}]` (composable: `index_patterns`, `template.settings/mappings/aliases`, `composed_of`, `priority`, `version`, `_meta`, `data_stream`; `?create=true`), `/_component_template[/{name}]`, legacy `/_template[/{name}]` (`order`), `POST /_index_template/_simulate[/{name}]` and `/_simulate_index/{index}`, `GET /_cat/templates[/{name}]`. Every index creation — `PUT /{index}` and the implicit creation by a write to a missing index (`_bulk`, `_doc`, routing targets, inputs) — starts from the matching templates: the highest-priority composable template (its components in order, then its own block), else every matching legacy template by ascending `order`; a `PUT /{index}` body is laid over that. Mappings merge field by field and are validated with rSearch's mapping rules when a template is stored; template aliases are added atomically with the index (a second write index fails the creation, as in OpenSearch); `settings.index.mode` picks the rSearch index mode, and the dynamic settings above (`refresh_interval`, blocks, replica counts) are stored with the index. Other template settings are normalized and reported (`_simulate`) but not applied. Names and patterns follow OpenSearch's rules; same-priority composable templates with overlapping patterns, missing components and deleting a component in use are refused. |
| Cluster | `GET /` (ES 7.17 identity plus `build_hash`/`build_date` of the rSearch commit), `GET /_cluster/health` and `/_cluster/health/{index}` (`wait_for_status`, `wait_for_nodes`, `timeout`: waits for the index to exist and the status, 408 with `timed_out` on expiry), `GET /_nodes[/{node_id\|metric}[/stats[/{metric}]]]` (live nodes, OpenSearch role names; stats carry timestamps and an empty `jvm` block), `GET /_cat/nodes` |
| Streams | `PUT /_rsearch/streams/{name}/retention`, routing rules under `/_rsearch/routing_rules` |
| Alerts | `PUT/GET/DELETE /_rsearch/alerts[/{name}]` (scheduled query → webhook) |
| Auth | `POST /_rsearch/login`, users/api_keys under `/_rsearch/` |
| Observability | `GET /metrics` (Prometheus; `PUT/HEAD/DELETE /metrics` still manage an index named `metrics`), `GET /_rsearch/stats` (JSON) |

Query DSL subset: `match_all`, `bool`, `term`, `terms`, `ids`, `range`,
`prefix`, `wildcard`, `regexp` (Lucene syntax: `@`, `#`, `"…"`, `<n-m>`, `flags`, `case_insensitive`), `exists`, `match`, `match_phrase`, `query_string`, `simple_query_string`
(the same lenient parser — a typo never 400s; `fields` with `^boost`,
`default_field`, and `default_operator` are honored — OR by default as in
Elasticsearch/OpenSearch, `"and"` to require every term; `flags` is
accepted and ignored; bare terms search the mapped text fields, unmapped
fields by `name:term` or via `fields`). Aggregations pass
through Tantivy's ES-compatible module (terms, date_histogram, stats,
percentiles, cardinality, composite, multi_terms, …) with OpenSearch's
shapes on top: `date_histogram` takes `calendar_interval` (second to day
exact in UTC, `week` Monday-aligned, month/quarter/year merged from days
— the latter without sub-aggregations), `auto_date_histogram` chooses its
interval the way OpenSearch does (a min/max pre-pass per parent bucket;
month/year intervals without sub-aggregations), `composite` defaults
`size` to 10 and pages with plain `after_key` values, date metrics report
epoch millis with `*_as_string`, and a search pruned to no splits still
answers every aggregation. Time zones are not applied (UTC). An
aggregation on a mapped `text` field is OpenSearch's 400. A `filter`
aggregation takes any query of the DSL subset above. An unknown endpoint answers OpenSearch's 400 (`no
handler found for uri`), and a wrong method its 405 with the allowed
methods.

Field semantics follow OpenSearch's dynamic mapping. An unmapped
string is a `text` field analyzed by the **standard analyzer** (Unicode
word breaks: `tech_admin` is one token, `Foo-Bar` is two, everything
lowercased, no stop words) with a **`.keyword` sub-field** holding the
exact value for strings of at most 256 characters (`ignore_above`).
`term`/`terms` are not analyzed, so `term role=tech_admin` matches the
whole token and `term role=admin` matches nothing, while
`term print_status=printed` still matches "not printed" — on the text
field, as in OpenSearch; use `print_status.keyword` for exact matching.
`match`/`match_phrase` analyze their input; on `.keyword` the whole text
is one term. `prefix`, `wildcard`, `range` and `exists` work on both
views, and aggregations on `<path>.keyword` use the exact values (the
bare path is accepted too, a superset of OpenSearch). Explicitly mapped
`text` fields use the same analyzer; mapped `keyword` fields are exact.
Splits written before v0.5 (schema version 2) keep their old tokens and
have no `.keyword` view until the control node rewrites them (see
`control.schema_upgrade_splits_per_tick` below).

Declared mappings honor the per-field parameters that change what is
indexed: **multi-fields** (`"fields": {"keyword": {"type": "keyword"}}`,
nested as deep as you like, on any parent type), **`normalizer`** on a
`keyword` (defined in `settings.analysis.normalizer`, filters
`lowercase`, `uppercase`, `asciifolding` and `trim`, applied to the
indexed value *and* to the input of every term-level query),
**`ignore_above`**, and **`ignore_malformed`**. **Object mappings**
(`"type": "object"` and nested `properties`) declare dotted leaf fields,
reached by nested JSON documents and by dotted keys alike, and
`_mapping` reports them nested, as in OpenSearch (`dynamic` and
`enabled` only at their defaults; `nested` is not supported).
`match_only_text` is indexed as `text`. A sub-field declared
later through `PUT /{index}/_mapping` is indexed in the splits written
after it, the way a field added to an OpenSearch index applies to new
documents.

A parameter rSearch does not implement is **refused rather than
ignored**: an unknown one with OpenSearch's own wording (`unknown
parameter [x] on mapper [f] of type [keyword]`), and a known one at any
value but the default that makes it a no-op — so a mapping using stock
defaults (`index: true`, `doc_values: true`, `analyzer: "standard"`,
`format: "strict_date_optional_time||epoch_millis"`, …) is accepted
unchanged, while `index: false` or a custom `format` is a 400 instead of
a silent surprise. `term` honors `case_insensitive` like `prefix` and
`wildcard` do; `terms` refuses it, as in OpenSearch.

`date` fields accept the whole default format,
`strict_date_optional_time||epoch_millis`: `2026`, `2026-09`,
`2026-09-16`, `…T00:00`, `…T00:00:00`, a fraction of up to nanosecond
precision, and an offset of `Z`, `±HH:MM`, `±HHMM` or `±HH` (no offset
means UTC) — on the write side and in query bounds alike. A bare number
keeps rSearch's unit heuristic (a shipper's epoch seconds, millis,
micros or nanos), which is a superset of OpenSearch's epoch-millis-only
reading.

`GET /{index}/_mapping` (and `GET /{index}`) reports the declared
properties plus every unmapped field the index's splits hold, typed the
way OpenSearch's dynamic mapping would have typed it: strings as `text`
with the `keyword` sub-field, integers `long`, fractions `float`,
booleans `boolean`, nested objects as nested `properties`. Each split
records its unmapped fields when it is built; splits from before this
existed are inventoried once by the control leader
(`control.dynamic_fields_backfill_splits_per_tick`, default 20, newest
first, scanned a few at a time in parallel, 0 disables) and report
nothing until then. `PUT /{index}/_mapping` adds fields
to an existing index; a field that already exists must keep its type
(400, as in OpenSearch), and `PUT /{index}` on an existing index is still
accepted as an update rather than a 400. `GET /{index}/_settings` echoes
the `analysis` normalizers the index was created with.

Sorting works on any field OpenSearch can sort on: mapped `keyword`,
`long`, `double`, `boolean`, `date` and `ip` fields, the timestamp
(`@timestamp`/`timestamp`/`_timestamp`, the default order, newest
first), dynamic `<path>.keyword` sub-fields and dynamic numeric or
boolean paths, with several clauses in order. A sort on a `text` field
(mapped, or a bare dynamic string) is a 400 with OpenSearch's fielddata
message, and a field no document holds is a 400 (`No mapping found for
[f] in order to sort on`) unless `unmapped_type` is given. Missing values
sort last in either direction unless `missing: "_first"`, or a concrete
`missing` value substitutes; `mode` accepts `min`/`max` (the default:
multi-valued fields sort by their smallest value ascending and largest
descending). Hits report OpenSearch's sort values, including its
sentinels for a missing value (`null` for keywords, the extreme long,
`"Infinity"`/`"-Infinity"` for doubles). `_score` and `_doc` are
accepted as no-ops. Write one field per sort entry: a single object
naming several fields is refused with 400, because JSON object order
does not survive parsing and the clauses could not be applied in the
order written. Dynamic fields become sortable as their splits' field
inventories are recorded — immediately for splits written by 0.6, and
for older splits once the control leader's backfill has reached them
(20 splits per tick).

Deep pagination uses `search_after`: every hit's `sort` values end with
`[timestamp_millis, _seq]` — an implicit unique tiebreak appended to
whatever was sorted on, the way Elasticsearch's point-in-time search
appends `_shard_doc` — and passing the last hit's values back as
`search_after` (with `from` = 0) pages strictly past it. Under a field
sort the cursor may also be the field values alone, as an OpenSearch
client would build it; a page of equal keys is then skipped at the
boundary, exactly as there. Each page costs only `size` per split, so it
pages past `max_result_window`, which caps plain `from`/`size` at 10k.
Totals and aggregations reflect the full query on every page, as in
Elasticsearch; send `track_total_hits: false` on follow-up pages to
skip recounting, which also lets splits wholly behind a timestamp cursor
be skipped entirely. Always pass every sort value back: a one-element
`[timestamp]` cursor pages strictly by timestamp and skips
equal-timestamp documents at the page boundary (the classic ES footgun
with a non-unique sort). Hits from legacy (pre-`_seq`) splits report
`-1` as the tiebreak and page by timestamp only there; merging them to
the current split format restores exact paging.

The scroll API is the same paging under the ES clients' `scroll`
helpers: `POST /{index}/_search?scroll=1m` returns a `_scroll_id`,
`POST /_search/scroll` with `{"scroll": "1m", "scroll_id": …}` returns
the next page (the id stays the same; `hits.total` is the first page's
count; aggregations come with the first page only), and `DELETE
/_search/scroll` with `{"scroll_id": …}` (or `/_all`) frees it. A scroll
context is a row in the metastore — the original search plus the last
page's cursor — so it continues on any search node and expires after its
keep-alive (up to `1d`). It is a replay from the cursor, not a snapshot:
documents written or updated while a scroll is open can appear on a later
page, whereas OpenSearch's scroll pins the index as it was opened.
A stream-scoped key can only continue or free scrolls on its own streams
(`/_all` frees just those). `from` and `search_after` are refused in a
scroll context, an expired or freed id is a 404
(`search_context_missing_exception`), and `sort: ["_doc"]` is served by
the stable (timestamp, `_seq`) sequence.

`DELETE /{index}` retires an index immediately: its splits leave the
published set, its name is free to re-create at once (the drop half of a
drop-and-rebuild reindex), and the control leader reclaims storage after
`control.gc_grace_secs` and then drops the row. The path is an index
expression — a name (404 if missing), a comma-separated list, or globs
(a glob matching nothing is acknowledged); `_all` and a bare `*` are
refused. A stream-scoped key may delete only indices inside its scope,
whatever the expression expands to. Documents still buffered on an
ingest node when the index is deleted die with it, as in OpenSearch (the
node logs how many it dropped); a batch that races the deletion is never
published under the retired index, and an index re-created under the
same name keeps the mode and mapping it was re-created with. Other
nodes forget the old index within their 10-second stream caches.

Inputs beyond HTTP: syslog (RFC 5424 + 3164, UDP/TCP, optional TLS) and
GELF (TCP), each routable to a stream and subject to routing rules.

### Document mode (application indices)

rSearch is a log engine first: an index is append-only, every write is a
new document, and the only deletion is retention by time. Applications
that index *records people edit* need more, so an index can be created
in **document mode**:

```bash
curl -XPUT localhost:9200/items -H 'Content-Type: application/json' -d '{
  "settings": {"index": {"mode": "document"}},
  "mappings": {"properties": {"title": {"type": "keyword"}}}
}'
```

(`mode` defaults to `log`; `PUT /{index}` can set it while the index is
empty.) A write that carries an explicit `_id` into an index that **does
not exist yet** creates it in document mode — the `_id` says which
semantics the client wants. The first `_id` write into an index that
already exists in log mode — `index`/`create` with an `_id`, `update`,
or `delete`, through `_bulk` or any document route — **promotes it to
document mode**, the way an OpenSearch client expects an index to
behave (Phase 16.0). Promotion is one-way and keeps the data: documents
written while the index was a log index keep the ids rSearch generated
for them (returned in hits), so they can be fetched, updated and deleted
like any other. From then on the rules below apply to the whole index,
including strict mapping checks on id-less writes; a shipper that must
never be promoted should not send `_id`s. Other nodes pick the new mode
up within their 10-second stream caches. `ingest.auto_create_index` (OpenSearch's
`action.auto_create_index`: `"true"`, `"false"`, or a first-match-wins
pattern list such as `"-audit-*,+*"`) turns implicit creation off, so a
write to a missing index fails and the client's own
"create it with my mappings" path runs instead.

On a document-mode index:

- `_id` is honored and persisted; `index` on an existing `_id` **replaces**
  it (reads see exactly the newest version), `delete` hides every version,
  `create` fails with 409 if a live version exists, `update` merges a
  partial `doc` (`doc_as_upsert` / `upsert` supported, no scripts).
- The stock ES document routes work unmodified — `PUT/GET/DELETE
  /{index}/_doc/{id}`, `_create`, `_update`, `_source`,
  `_delete_by_query` — and are one-item `_bulk` requests underneath, so
  they share routing, peer handoff and WAL durability.
- A value a mapped field cannot parse **fails the document** with
  OpenSearch's `mapper_parsing_exception` (per item in `_bulk`), rather
  than being dropped from a write that reports success; map the field
  `ignore_malformed: true` to keep the drop. Log-mode indices keep
  dropping — one bad field must not stop a shipper — and count it in
  `rsearch_ingest_malformed_dropped_total`, with a warning per flush
  naming the stream (issue #86).
- **Visibility**: a write becomes searchable when its split is cut —
  within `ingest.document_max_batch_secs` (default 5s; log indices use
  `ingest.max_batch_secs`, default 30s). `?refresh=true` or
  `?refresh=wait_for` on `_bulk` or any document route cuts the split now
  and returns once it is published, so a save-then-search flow sees its
  own write. `POST /{index}/_refresh` (the `indices.refresh` client
  helper) does the same for an index's buffered writes on every ingest
  node, for callers that did not make the write. Both work on log
  indices too (Phase 16.0): the cut is a small split the merger folds in
  later, so a shipper that sets `?refresh` on every request costs one
  split per request. Deletes are visible immediately on the node that took them
  and within ~1s elsewhere. `update`/`create`/GET read published splits
  only, so a read-modify-write chain should set `refresh=wait_for` on
  each step.
- Under the hood: deleting or replacing writes a **tombstone** (one row per
  index + `_id` in the metastore: "hide versions older than this write").
  Searches apply tombstones inside the query so hits, counts and
  aggregations agree; the excluded-document set is cached per split and
  extended incrementally. Tombstones become **physical** when compaction
  rewrites the split without the hidden versions: merges always do, and
  a dedicated job rewrites document-mode splits once an index has
  `control.compact_min_tombstones` (default 1000) or its oldest tombstone
  is past `control.compact_max_age_secs` (default 1h). A deleted document
  is therefore physically gone after that age plus the sweep
  (`control.compact_splits_per_tick`, default 8 per control tick, so a
  stream with many splits takes several ticks) plus `control.gc_grace_secs`
  for the old split object — lower those if an erasure SLA requires.
  A separate pass rewrites splits whose on-disk layout predates the
  running version (`control.schema_upgrade_splits_per_tick`, default 2,
  newest data first, 0 disables; `rsearch_schema_upgrades_total` counts
  them), so after an upgrade the corpus converges on one analyzer and
  every split gains its `.keyword` view without operator action — while
  it runs, a query can see old tokens from not-yet-rewritten splits.
  Upgrade order matters for v0.5: new splits record the `standard`
  tokenizer, which an older binary cannot resolve for `match` and
  `query_string`, so upgrade search nodes before ingest and control
  nodes (or stop all, then start all) and treat the release as
  forward-only.
  Tombstone rows are purged once every split of the stream has applied
  them and they are older than `control.tombstone_purge_grace_secs`
  (default 1h); that grace also covers documents still buffered on an
  ingest node, so **drain an ingest node's WAL before taking it down for
  longer than `compact_max_age_secs + tombstone_purge_grace_secs`** (a
  replayed document whose tombstone was purged would reappear).
- Ordering across nodes: each write gets a sequence from a hybrid logical
  clock — wall-clock micros pushed past every sequence the node has
  observed for the ids it writes (their existing tombstone bounds and the
  stream's highest published sequence) — so a replacement taken by a node
  whose clock lags still orders after the version it replaces. Keep node
  clocks NTP-synced anyway; skew only shows up as slightly non-monotonic
  `_version` values.
- Log indices that never see an `_id` are untouched: no tombstones, no
  query-time filtering, no per-write lookups.

Hits from document-mode (and new log) indices return the real `_id` and
`_version` (the write sequence); splits written before this feature keep
their synthetic `split:segment:doc` ids.

### Authentication for applications

API keys are accepted as `Authorization: Bearer <key>` (preferred —
`Authorization` is what HTTP clients, tracing middleware and proxies
already redact) or `X-Api-Key: <key>`. A key carries an action set and a
stream list, so an application can hold a least-privilege key: with
`{"actions": ["ingest", "search"], "streams": ["items"]}` it can create
its index (`PUT /items`), write and read documents, and nothing else.
Stream entries are exact names or globs (`*` matches any run of
characters): `"streams": ["acme-*"]` scopes a multi-tenant application to
the indices it derives from its tenant names without `*` or an up-front
list; `*` alone still means every stream (required for `/_bulk` without
an index in the URL, `/_msearch`, and the Loki API).
`PUT /{index}`, the document writes and `_delete_by_query` classify as
stream-scoped `ingest`; document reads, `GET /{index}`, `_settings` and
`GET /{index}/_alias` as stream-scoped `search` (`GET /_alias` and the
template reads need `*`). Creating or removing aliases and templates
(and `_simulate`) is admin, as is everything under `/_rsearch/`. A scoped identity needs the alias name in its scope, and
search, count and single-document requests through an alias are also
checked against the indices it resolves to.

### Loki-compatible API (Grafana Logs Drilldown)

rSearch also speaks a subset of Loki's HTTP query API, so Grafana's
built-in **Loki datasource** — and with it **Logs Drilldown** — works
with no plugins: point a Loki datasource at the rSearch URL (Basic auth
or an API key as a bearer credential) and browse.

| Endpoint | Notes |
|----------|-------|
| `GET/POST /loki/api/v1/query_range` | log selectors → `streams`, metric queries → `matrix` |
| `GET/POST /loki/api/v1/query` | instant queries |
| `GET /loki/api/v1/labels`, `/label/{name}/values` | label discovery |
| `GET/POST /loki/api/v1/series` | series matching |
| `GET/POST /loki/api/v1/index/volume`, `/index/volume_range` | Drilldown's volume breakdowns |
| `GET /loki/api/v1/tail` | WebSocket live tail (poll-backed) |
| `GET /ready` | Loki readiness probe (open, like `/health`) |

Model mapping: the `service_name` label is the stream name (every stream
appears as a browsable service); other labels are the stream's
keyword-mapped fields, with values served from terms aggregations
(capped at 1000). A log line is the doc's `message` field, or the raw
`_source` JSON when there is none.

LogQL coverage is the subset Grafana sends: selectors with
`=`, `!=`, `=~`, `!~`; line filters `|=`, `!=`, `|~`, `!~`;
`count_over_time` and `rate` (correct sliding-window math for any
step/range combination), optionally wrapped in `sum` / `sum by (label)`
— one grouping label. Like `/_msearch`, the Loki surface requires
search-level auth with global stream access, and selectors must contain
at least one matcher that doesn't match the empty string.

Line filters are true substring/regex tests against the rendered line —
never a tokenized index match that could miss "error" when searching
"err". The trade-off: a filtered query (or filtered metric) examines up
to 5000 selector-matching docs per stream, newest first, and sets a
response warning when that scan window saturates. Per-stream failures in
multi-stream queries degrade to `warnings` with partial results instead
of failing the whole query. Tails are capped at 16 concurrent sessions
and 1 hour per session, with WebSocket pings reaping dead peers.

`GET /metrics` serves Prometheus text format: ingest throughput and
queue depth, WAL backlog (`rsearch_wal_outstanding_records` — watch this
for restart-replay memory pressure), cluster node liveness/draining
gauges, split-cache activity (`rsearch_split_cache_*`: memory/disk hits,
blocks and bytes fetched from storage, evictions, bytes held — a steady
climb in `rsearch_split_cache_fetched_bytes_total` on repeated queries
means the working set outgrew `search.cache_max_mb`), heap gauges
(`rsearch_heap_allocated_bytes` / `_resident_bytes` — the binary uses
jemalloc, which returns freed memory to the OS; resident far above
allocated for long stretches is worth a look), and on control
nodes leadership plus repair/drain activity. It
requires search-level auth like `/_rsearch/stats`; point a scrape job at
it with an API key:

```yaml
scrape_configs:
  - job_name: rsearch
    metrics_path: /metrics
    authorization:
      type: Bearer
      credentials: <api key from POST /_rsearch/api_keys>
    static_configs:
      - targets: ["node-a:9200", "node-b:9200", "node-c:9200"]
```

## Workspace crates

| Crate | What it is |
|-------|------------|
| `rsearch-server` | The `rsearch` binary: HTTP API, roles, control plane |
| `rsearch-common` | Config, roles, FIPS TLS, crypto helpers |
| `rsearch-storage` | Storage backends: local fs, S3/MinIO, node-replicated |
| `rsearch-index` | ES-style mappings on Tantivy; immutable split files |
| `rsearch-metastore` | Embedded Raft (openraft + redb) metastore: streams, splits, placement, auth, leadership |
| `rsearch-ingest` | `_bulk`/syslog/GELF parsing, WAL, indexer pipeline |
| `rsearch-search` | Query-DSL subset executed over published splits |
| `rsearch-bench` | Benchmark load generator (`_bulk` ingest at a rate, query latency/throughput); driven by `scripts/bench.sh` |

Release procedure (versioning, publish order) is in `RELEASING.md`.

## Web console

`ui/` is a Next.js app (search, streams/retention, alerts, users & API
keys). `cd ui && npm install && npm run build`. The API base is resolved
at runtime: replace the served `/env.js` (bind-mount, S3 object
overwrite, or a container entrypoint writing it) with

```js
window.__RSEARCH_API__ = "https://rsearch.example.com:9200"; // "" = same origin
```

to point an already-built console at any cluster — no rebuild. When
`/env.js` sets nothing, the `NEXT_PUBLIC_RSEARCH_API` build-time value
applies (default `http://localhost:9200`).

## Community

Questions, ideas, or want to show what you're running rSearch on? Join the
[Zeros and Ones Discord](https://discord.gg/VXCQvUSk4Q). Ask in the #help forum, or chat in #general.
Bugs and feature requests go in [GitHub issues](https://github.com/ZerosAndOnesLLC/rSearch/issues).

## License

rSearch is free software, licensed under the [GNU General Public
License v3.0 or later](LICENSE).
