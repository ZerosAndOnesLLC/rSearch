#!/usr/bin/env bash
# Replicated-backend cluster test: 3 all-role nodes, no external object
# store — each node keeps a local object root and splits replicate to
# factor 2 over the internal peer API. Proves: quorum writes + placement,
# cross-node reads (peer fetch), holder death with search continuity,
# leader-driven repair back to factor, and fan-out delete via retention+GC.
set -euo pipefail
cd "$(dirname "$0")/../.."

BIN=./target/release/rsearch
LOGDIR=/tmp/rsearch-replicated
TOKEN=replicated-cluster-test-token
META_TOKEN=$TOKEN
. "$(dirname "$0")/lib-meta.sh"
say() { echo "==> $*"; }
pause() { perl -e "select(undef,undef,undef,$1)"; }
fail() { echo "FAIL: $*"; exit 1; }

declare -A PIDS
cleanup() {
  for pid in "${PIDS[@]}"; do kill -9 "$pid" 2>/dev/null || true; done
}
trap cleanup EXIT

start_node() { # name port
  local name=$1 port=$2
  env \
    RSEARCH_NODE__ID="$name" \
    RSEARCH_NODE__DATA_DIR="$LOGDIR/$name" \
    RSEARCH_NODE__ADVERTISE_ADDR="http://127.0.0.1:$port" \
    RSEARCH_HTTP__BIND_ADDR="127.0.0.1:$port" \
    RSEARCH_STORAGE__BACKEND=replicated \
    RSEARCH_STORAGE__ROOT="$LOGDIR/$name/objects" \
    RSEARCH_STORAGE__REPLICATION_FACTOR=2 \
    RSEARCH_CLUSTER__INTERNAL_TOKEN="$TOKEN" \
    RSEARCH_CLUSTER__SEED_NODES="http://127.0.0.1:9311,http://127.0.0.1:9312,http://127.0.0.1:9313" \
    RSEARCH_CLUSTER__INITIAL_VOTERS="node-1,node-2,node-3" \
    RSEARCH_CONTROL__RECONCILE_VERIFY_MIN_AGE_SECS=1 \
    RSEARCH_INGEST__MAX_BATCH_SECS=1 \
    RSEARCH_CONTROL__MERGE_MIN_MB=0 \
    RSEARCH_CONTROL__INTERVAL_SECS=3 \
    RSEARCH_CONTROL__GC_GRACE_SECS=5 \
    RSEARCH_CONTROL__REPAIR_STALE_SECS=10 \
    "$BIN" --roles ingest,search,control >"$LOGDIR/$name.log" 2>&1 &
  PIDS[$name]=$!
}

wait_health() { # port
  for i in $(seq 1 60); do
    curl -sf "http://127.0.0.1:$1/health" >/dev/null && return 0
    pause 0.25
  done
  return 1
}

bulk() { # port index count offset
  local port=$1 index=$2 count=$3 offset=$4
  { for i in $(seq 1 "$count"); do
      printf '{"index":{"_index":"%s"}}\n{"@timestamp":%d,"service":"svc-%d","message":"replicated doc %d","n":%d}\n' \
        "$index" "$(( $(date +%s%3N) ))" $((i % 5)) $((offset + i)) $((offset + i))
    done
  } | curl -s -XPOST "http://127.0.0.1:$port/_bulk" \
        -H 'Content-Type: application/x-ndjson' --data-binary @- | jq -r '.errors'
}

count_docs() { # port index
  curl -s -XPOST "http://127.0.0.1:$1/$2/_search" \
    -H 'Content-Type: application/json' -d '{"size":0}' | jq -r '.hits.total.value // 0'
}

# Published splits with fewer than $2 copies among nodes $3.. (read from
# a live node's metastore replica).
under_held() { # _index_ignored factor node...
  local factor=$2; shift 2
  local base
  for port in 9311 9312 9313 9314; do
    curl -sf "http://127.0.0.1:$port/health" >/dev/null && { base="http://127.0.0.1:$port"; break; }
  done
  meta_under_held "$base" "$factor" "$@"
}

any_node() { # first live node's base URL
  for port in 9311 9312 9313 9314; do
    curl -sf "http://127.0.0.1:$port/health" >/dev/null && { echo "http://127.0.0.1:$port"; return; }
  done
}

# ---------- setup ----------
# A fresh $LOGDIR is a fresh cluster: each node's metastore replica lives
# in its data dir.
rm -rf "$LOGDIR"; mkdir -p "$LOGDIR"
pkill -x rsearch 2>/dev/null || true; pause 0.5

say "starting 3 replicated all-role nodes"
start_node node-1 9311
start_node node-2 9312
start_node node-3 9313
for port in 9311 9312 9313; do
  wait_health $port || fail "node on :$port did not become healthy"
done
say "all nodes healthy"

# ---------- quorum writes + cross-node reads ----------
say "TEST: docs ingested on two nodes visible from every node (peer reads)"
[ "$(bulk 9311 rlogs 100 0)" = "false" ] || fail "bulk to node-1 errored"
[ "$(bulk 9312 rlogs 100 100)" = "false" ] || fail "bulk to node-2 errored"
pause 6
for port in 9311 9312 9313; do
  C=$(count_docs $port rlogs)
  [ "$C" = "200" ] || fail "search on :$port sees $C/200"
done
say "PASS: all three nodes see all 200 docs"

# ---------- placement at factor ----------
say "TEST: every published split has 2 recorded copies"
UNDER=$(under_held rlogs 2 node-1 node-2 node-3)
[ "$UNDER" = "0" ] || fail "$UNDER published splits below replication factor"
say "PASS: placement at factor 2"

# ---------- _refresh fans out to every ingest node's buffer (#80) ----------
say "TEST: _refresh on one node cuts document buffers held on the others"
curl -s -XPUT "http://127.0.0.1:9311/rdocs" -H 'Content-Type: application/json' \
  -d '{"settings":{"index":{"mode":"document"}}}' | jq -e '.acknowledged' >/dev/null || fail "create rdocs"
# Document buffers cut on their own only after document_max_batch_secs
# (default 5s); the write goes to node-1 and node-2, the refresh to node-3.
for port in 9311 9312; do
  printf '{"index":{"_id":"d%s"}}\n{"v":%s}\n' "$port" "$port" \
    | curl -s -XPOST "http://127.0.0.1:$port/rdocs/_bulk" -H 'Content-Type: application/x-ndjson' --data-binary @- \
    | jq -e '.errors == false' >/dev/null || fail "bulk rdocs to :$port"
done
R=$(curl -s -XPOST "http://127.0.0.1:9313/rdocs/_refresh")
[ "$(echo "$R" | jq -cS .)" = '{"_shards":{"failed":0,"successful":1,"total":1}}' ] || fail "_refresh via node-3: $R"
C=$(count_docs 9313 rdocs)
[ "$C" = "2" ] || fail "node-3 sees $C/2 rdocs right after _refresh"
say "PASS: _refresh reached both ingest buffers"

# ---------- first _id write promotes a log index cluster-wide (16.0) ----------
say "TEST: a log index promoted on one node serves document semantics on all"
J='Content-Type: application/json'
printf '{"index":{}}\n{"v":1}\n{"index":{}}\n{"v":2}\n' \
  | curl -s -XPOST "http://127.0.0.1:9311/rpromo/_bulk?refresh=wait_for" -H 'Content-Type: application/x-ndjson' --data-binary @- \
  | jq -e '.errors == false' >/dev/null || fail "log bulk into rpromo"
# node-3 caches the stream as a log index before the promotion.
C=$(count_docs 9313 rpromo)
[ "$C" = "2" ] || fail "node-3 sees $C/2 rpromo log docs"
curl -s -o /dev/null -w '%{http_code}' -XPUT "http://127.0.0.1:9312/rpromo/_doc/k?refresh=wait_for" -H "$J" -d '{"v":3}' \
  | grep -q 200 || fail "PUT _doc/k via node-2"
[ "$(curl -s "http://127.0.0.1:9313/rpromo/_settings" | jq -r '.rpromo.settings.index.mode')" = document ] \
  || fail "node-3 reports the promoted mode"
LID=$(curl -s "http://127.0.0.1:9313/rpromo/_search" -H "$J" -d '{"query":{"term":{"v":1}}}' | jq -r '.hits.hits[0]._id')
curl -s -o /dev/null -w '%{http_code}' -XDELETE "http://127.0.0.1:9311/rpromo/_doc/$LID?refresh=wait_for" \
  | grep -q 200 || fail "delete a pre-promotion log doc via node-1"
# node-3 applies the tombstone once its 10s stream cache sees the mode.
for _ in $(seq 1 30); do [ "$(count_docs 9313 rpromo)" = 2 ] && break; pause 0.5; done
C=$(count_docs 9313 rpromo)
[ "$C" = "2" ] || fail "node-3 sees $C/2 rpromo docs after the delete"
say "PASS: promotion and delete visible cluster-wide"

# ---------- holder death ----------
say "TEST: killing node-1; survivors keep answering"
kill -9 "${PIDS[node-1]}"; unset 'PIDS[node-1]'
pause 1
for port in 9312 9313; do
  C=$(count_docs $port rlogs)
  [ "$C" = "200" ] || fail "search on :$port sees $C/200 after holder death"
done
say "PASS: search unaffected by holder death"

# ---------- repair ----------
say "TEST: repair restores factor 2 on the survivors"
# repair_stale_secs=10: node-1 goes stale, then the leader re-replicates.
for i in $(seq 1 45); do
  UNDER=$(under_held rlogs 2 node-2 node-3)
  [ "$UNDER" = "0" ] && break; pause 1
done
[ "$UNDER" = "0" ] || fail "repair left $UNDER splits under-held on survivors"
grep -qh "repair: copy restored" "$LOGDIR"/node-*.log || fail "no repair logged"
[ "$(count_docs 9313 rlogs)" = "200" ] || fail "docs lost after repair"
say "PASS: all splits back at factor 2 on live nodes"

# ---------- phantom placement rows (#44) ----------
say "TEST: placement row for a file lost from a node's volume is removed and repaired"
PHANTOM_KEY=$(meta_locations "$(any_node)" | awk -F'\t' '$1=="node-3" {print $2; exit}')
[ -n "$PHANTOM_KEY" ] || fail "no placement row on node-3 to test with"
# Simulate a replaced data volume: delete the file behind the cluster's
# back and restart the node — the startup reconcile verify must drop the
# now-phantom row (the nodes run with a 1s verify age floor).
kill -9 "${PIDS[node-3]}"
rm "$LOGDIR/node-3/objects/$PHANTOM_KEY" || fail "could not delete $PHANTOM_KEY from node-3"
start_node node-3 9313
wait_health 9313 || fail "node-3 did not come back"
for i in $(seq 1 60); do
  ROWS=$(meta_locations "$(any_node)" | awk -F'\t' -v k="$PHANTOM_KEY" '$1=="node-3" && $2==k' | wc -l | tr -d ' ')
  [ "$ROWS" = "0" ] && break; pause 1
done
[ "$ROWS" = "0" ] || fail "phantom placement row for $PHANTOM_KEY survived reconcile"
say "phantom row removed; bouncing node-3 so the leader rescans membership"
# The repair scan triggers on live-set changes (or a slow deadline); a
# bounce past the 10s staleness window forces one promptly. The leader
# only notices on a 3s control tick, so stay down long enough that a
# tick is guaranteed to sample node-3 as stale (10s window + one tick
# interval + margin), or the scan waits for the 300s deadline.
kill -9 "${PIDS[node-3]}"
pause 16
start_node node-3 9313
wait_health 9313 || fail "node-3 did not come back from bounce"
# Poll the placement row, not the file: the replicate handler records
# the row only after the file rename, so a file-based break could race
# the under_held check below. Row implies file (file lands first).
for i in $(seq 1 60); do
  ROWS=$(meta_locations "$(any_node)" | awk -F'\t' -v k="$PHANTOM_KEY" '$1=="node-3" && $2==k' | wc -l | tr -d ' ')
  [ "$ROWS" = "1" ] && break; pause 1
done
[ "$ROWS" = "1" ] || fail "repair did not restore the lost copy to node-3"
[ -f "$LOGDIR/node-3/objects/$PHANTOM_KEY" ] || fail "placement row restored but file missing on node-3"
UNDER=$(under_held rlogs 2 node-2 node-3)
[ "$UNDER" = "0" ] || fail "$UNDER splits under-held after phantom repair"
[ "$(count_docs 9313 rlogs)" = "200" ] || fail "docs lost after phantom repair"
say "PASS: phantom placement row dropped and real copy restored"

# ---------- graceful drain ----------
say "TEST: drain node-2 — copies move off, reads keep working, bulk refused"
# A fresh node joins as the drain target (3 live, rf=2). Deliberately NOT
# a restart of node-1: its WAL would replay the acked-but-unconfirmed
# batch (at-least-once) and duplicate rlogs docs, which is a separate
# accepted behavior, not what this test measures.
start_node node-4 9314
wait_health 9314 || fail "node-4 unhealthy"
[ "$(bulk 9313 drain-logs 40 0)" = "false" ] || fail "bulk drain-logs errored"
pause 4
[ "$(count_docs 9314 drain-logs)" = "40" ] || fail "drain-logs not ingested"
curl -s -XPOST http://127.0.0.1:9313/_rsearch/nodes/node-2/drain | jq -e '.acknowledged' >/dev/null \
  || fail "drain request not acknowledged"
for i in $(seq 1 45); do
  LEFT=$(meta_locations "$(any_node)" | awk -F'\t' '$1=="node-2"' | wc -l | tr -d ' ')
  [ "$LEFT" = "0" ] && break; pause 1
done
[ "$LEFT" = "0" ] || fail "drain left $LEFT placement rows on node-2"
UNDER=$(under_held all 2 node-3 node-4)
[ "$UNDER" = "0" ] || fail "$UNDER splits under-held on remaining nodes after drain"
[ "$(count_docs 9314 rlogs)" = "200" ] || fail "rlogs lost after drain"
[ "$(count_docs 9313 drain-logs)" = "40" ] || fail "drain-logs lost after drain"
# The flag reaches the node on its next 5s heartbeat; wait for it.
for i in $(seq 1 15); do
  CODE=$(printf '{"index":{"_index":"rlogs"}}\n{"@timestamp":1,"n":1}\n' | \
    curl -s -o /dev/null -w '%{http_code}' -XPOST http://127.0.0.1:9312/_bulk \
      -H 'Content-Type: application/x-ndjson' --data-binary @-)
  [ "$CODE" = "503" ] && break; pause 1
done
[ "$CODE" = "503" ] || fail "draining node accepted bulk (got $CODE)"
# "drain complete" logs on the first tick after the last row clears —
# wait for a tick rather than racing it.
for i in $(seq 1 20); do
  grep -qh "drain complete" "$LOGDIR"/node-*.log && break; pause 1
done
grep -qh "drain complete" "$LOGDIR"/node-*.log || fail "no drain completion logged"
say "PASS: node-2 drained cleanly and refuses new ingest"

# ---------- retention + fan-out delete ----------
say "TEST: retention expiry fans the delete out and clears placement"
[ "$(bulk 9313 rep-ret 40 0)" = "false" ] || fail "bulk rep-ret errored"
pause 4
[ "$(count_docs 9313 rep-ret)" = "40" ] || fail "rep-ret not ingested"
curl -s -XPUT http://127.0.0.1:9313/_rsearch/streams/rep-ret/retention \
  -H 'Content-Type: application/json' -d '{"hours":0}' | jq -e '.acknowledged' >/dev/null \
  || fail "setting rep-ret retention"
for i in $(seq 1 30); do
  LEFT=$(meta_locations "$(any_node)" | awk -F'\t' 'index($2, "streams/rep-ret/") == 1' | wc -l | tr -d ' ')
  [ "$LEFT" = "0" ] && [ "$(count_docs 9313 rep-ret)" = "0" ] && break
  pause 1
done
[ "$LEFT" = "0" ] || fail "placement rows not cleared by GC delete"
[ "$(count_docs 9313 rep-ret)" = "0" ] || fail "retention did not expire docs"
say "PASS: GC delete removed copies and placement cluster-wide"

echo
echo "REPLICATED CLUSTER TEST OK"
