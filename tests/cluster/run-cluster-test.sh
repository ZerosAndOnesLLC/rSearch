#!/usr/bin/env bash
# Multi-node cluster test: 2 ingest + 2 search + 3 control nodes (one
# binary, role flags) over MinIO object storage. The control nodes are the
# embedded metastore's Raft voters; the rest join as learners. Proves:
# cross-node visibility, searcher death, ingest death + WAL replay,
# control-leader failover, merge, retention, GC.
set -euo pipefail
cd "$(dirname "$0")/../.."

BIN=./target/release/rsearch
LOGDIR=/tmp/rsearch-cluster
say() { echo "==> $*"; }
pause() { perl -e "select(undef,undef,undef,$1)"; }
fail() { echo "FAIL: $*"; exit 1; }
TOKEN=cluster-test-token
META_TOKEN=$TOKEN
. "$(dirname "$0")/lib-meta.sh"
CLUSTER_ENV=(
  RSEARCH_CLUSTER__INTERNAL_TOKEN="$TOKEN"
  RSEARCH_CLUSTER__SEED_NODES="http://127.0.0.1:9231,http://127.0.0.1:9232,http://127.0.0.1:9233"
  RSEARCH_CLUSTER__INITIAL_VOTERS="control-1,control-2,control-3"
)

declare -A PIDS
cleanup() {
  for pid in "${PIDS[@]}"; do kill -9 "$pid" 2>/dev/null || true; done
}
trap cleanup EXIT

start_node() { # name port roles [extra env...]
  local name=$1 port=$2 roles=$3; shift 3
  env "$@" "${CLUSTER_ENV[@]}" \
    RSEARCH_NODE__ID="$name" \
    RSEARCH_NODE__ADVERTISE_ADDR="http://127.0.0.1:$port" \
    RSEARCH_NODE__DATA_DIR="$LOGDIR/$name" \
    RSEARCH_HTTP__BIND_ADDR="127.0.0.1:$port" \
    RSEARCH_STORAGE__BACKEND=s3 \
    RSEARCH_STORAGE__BUCKET=rsearch-cluster \
    RSEARCH_STORAGE__ENDPOINT=http://127.0.0.1:9000 \
    RSEARCH_STORAGE__FORCE_PATH_STYLE=true \
    RSEARCH_STORAGE__ACCESS_KEY_ID=minioadmin \
    RSEARCH_STORAGE__SECRET_ACCESS_KEY=minioadmin \
    RSEARCH_INGEST__MAX_BATCH_SECS=1 \
    RSEARCH_CONTROL__INTERVAL_SECS=3 \
    RSEARCH_CONTROL__GC_GRACE_SECS=5 \
    "$BIN" --roles "$roles" >"$LOGDIR/$name.log" 2>&1 &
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
      printf '{"index":{"_index":"%s"}}\n{"@timestamp":%d,"service":"svc-%d","message":"cluster doc %d","n":%d}\n' \
        "$index" "$(( $(date +%s%3N) ))" $((i % 5)) $((offset + i)) $((offset + i))
    done
  } | curl -s -XPOST "http://127.0.0.1:$port/_bulk" \
        -H 'Content-Type: application/x-ndjson' --data-binary @- | jq -r '.errors'
}

count_docs() { # port index
  curl -s -XPOST "http://127.0.0.1:$1/$2/_search" \
    -H 'Content-Type: application/json' -d '{"size":0}' | jq -r '.hits.total.value // 0'
}

published_splits() { # index
  local sid; sid=$(meta_stream_id http://127.0.0.1:9222 "$1")
  [ -n "$sid" ] || { echo 0; return; }
  meta_count http://127.0.0.1:9222 splits ".value.stream_id == $sid and .value.state == \"published\""
}

# ---------- setup ----------
# A fresh $LOGDIR is a fresh cluster (each node's metastore replica lives
# in its data dir); the bucket is recreated below.
rm -rf "$LOGDIR"; mkdir -p "$LOGDIR"
pkill -x rsearch 2>/dev/null || true; pause 0.5
docker run --rm --network host --entrypoint sh minio/mc:latest -c \
  "mc alias set m http://127.0.0.1:9000 minioadmin minioadmin >/dev/null && mc rb --force m/rsearch-cluster >/dev/null 2>&1; mc mb -p m/rsearch-cluster >/dev/null" \
  || fail "minio bucket setup"

say "starting 7 nodes"
start_node ingest-1 9211 ingest
start_node ingest-2 9212 ingest
start_node search-1 9221 search
start_node search-2 9222 search
start_node control-1 9231 control
start_node control-2 9232 control
start_node control-3 9233 control
for port in 9211 9212 9221 9222 9231 9232 9233; do
  wait_health $port || fail "node on :$port did not become healthy"
done
say "all nodes healthy"

# ---------- cross-node visibility ----------
say "TEST: docs ingested on both ingest nodes visible from both search nodes"
[ "$(bulk 9211 clogs 100 0)" = "false" ] || fail "bulk to ingest-1 errored"
[ "$(bulk 9212 clogs 100 100)" = "false" ] || fail "bulk to ingest-2 errored"
pause 6
C1=$(count_docs 9221 clogs); C2=$(count_docs 9222 clogs)
[ "$C1" = "200" ] || fail "search-1 sees $C1/200"
[ "$C2" = "200" ] || fail "search-2 sees $C2/200"
say "PASS: both searchers see all 200 docs"

# ---------- searcher death ----------
say "TEST: searcher death"
kill -9 "${PIDS[search-1]}"; unset 'PIDS[search-1]'
pause 1
[ "$(count_docs 9222 clogs)" = "200" ] || fail "search-2 broken after search-1 death"
say "PASS: surviving searcher unaffected"

# ---------- ingest death + WAL replay ----------
say "TEST: ingest node killed with unflushed docs; WAL replays on restart"
# Long batch window so docs sit in memory + WAL when we kill.
# Balancing off: with the cluster token, _bulk batches would otherwise be
# handed to another ingest node and nothing would be left to replay.
env RSEARCH_INGEST__MAX_BATCH_SECS=60 RSEARCH_INGEST__BALANCE_BULK=false "${CLUSTER_ENV[@]}" \
  RSEARCH_NODE__ID=ingest-3 RSEARCH_NODE__DATA_DIR="$LOGDIR/ingest-3" \
  RSEARCH_NODE__ADVERTISE_ADDR=http://127.0.0.1:9213 \
  RSEARCH_HTTP__BIND_ADDR=127.0.0.1:9213 \
  RSEARCH_STORAGE__BACKEND=s3 RSEARCH_STORAGE__BUCKET=rsearch-cluster \
  RSEARCH_STORAGE__ENDPOINT=http://127.0.0.1:9000 \
  RSEARCH_STORAGE__FORCE_PATH_STYLE=true \
  RSEARCH_STORAGE__ACCESS_KEY_ID=minioadmin \
  RSEARCH_STORAGE__SECRET_ACCESS_KEY=minioadmin \
  "$BIN" --roles ingest >"$LOGDIR/ingest-3.log" 2>&1 &
PIDS[ingest-3]=$!
wait_health 9213 || fail "ingest-3 unhealthy"
[ "$(bulk 9213 clogs 50 200)" = "false" ] || fail "bulk to ingest-3 errored"
kill -9 "${PIDS[ingest-3]}"; unset 'PIDS[ingest-3]'   # acked but unflushed
pause 1
[ "$(count_docs 9222 clogs)" = "200" ] || fail "docs flushed before kill — test invalid"
# Restart with a short window: WAL replay must recover the 50 docs.
start_node ingest-3 9213 ingest RSEARCH_INGEST__BALANCE_BULK=false
wait_health 9213 || fail "ingest-3 restart unhealthy"
for i in $(seq 1 30); do
  [ "$(count_docs 9222 clogs)" = "250" ] && break; pause 1
done
[ "$(count_docs 9222 clogs)" = "250" ] || fail "WAL replay did not recover docs ($(count_docs 9222 clogs)/250)"
grep -q "replayed WAL records" "$LOGDIR/ingest-3.log" || fail "no WAL replay logged"
say "PASS: 50 acked-but-unflushed docs recovered via WAL replay"

# ---------- leader failover ----------
say "TEST: control leader failover"
pause 2
LEADER=$(curl -s http://127.0.0.1:9222/_rsearch/cluster/metastore | jq -r '.leader // empty')
[ -n "$LEADER" ] || fail "no metastore/control leader elected"
say "leader is $LEADER; killing it"
kill -9 "${PIDS[$LEADER]}"; unset "PIDS[$LEADER]"
NEW=""
for i in $(seq 1 30); do
  NEW=$(curl -s http://127.0.0.1:9222/_rsearch/cluster/metastore | jq -r '.leader // empty')
  [ -n "$NEW" ] && [ "$NEW" != "$LEADER" ] && grep -q "acquired control leadership" "$LOGDIR/$NEW.log" && break
  pause 1
done
[ -n "$NEW" ] && [ "$NEW" != "$LEADER" ] || fail "no new leader after killing $LEADER"
grep -q "acquired control leadership" "$LOGDIR/$NEW.log" || fail "$NEW leads the metastore but not the control plane"
say "PASS: $NEW took over leadership"

# ---------- merge + GC ----------
say "TEST: merge combines small splits; GC removes the old ones"
# Fresh stream, several separate 1s-window batches => several small splits.
for batch in 0 1 2 3; do
  [ "$(bulk 9211 mlogs 25 $((batch * 25)))" = "false" ] || fail "bulk mlogs errored"
  pause 1.6
done
# Merges run every 3s, so splits may collapse before we can observe the
# intermediate count — assert on convergence + the leader's merge log.
for i in $(seq 1 45); do
  AFTER=$(published_splits mlogs)
  [ "$AFTER" = "1" ] && [ "$(count_docs 9222 mlogs)" = "100" ] && break
  pause 1
done
AFTER=$(published_splits mlogs)
[ "$AFTER" = "1" ] || fail "splits did not converge to 1 (got $AFTER)"
[ "$(count_docs 9222 mlogs)" = "100" ] || fail "doc count wrong after merge ($(count_docs 9222 mlogs)/100)"
grep -h "merge complete" "$LOGDIR"/control-*.log | head -3
grep -qh "merge complete" "$LOGDIR"/control-*.log || fail "no merge logged by any controller"
say "PASS: 4 small splits merged to 1 with all 100 docs intact"
for i in $(seq 1 30); do
  MARKED=$(meta_count http://127.0.0.1:9222 splits '.value.state == "marked_for_delete"')
  [ "$MARKED" = "0" ] && break; pause 1
done
[ "$MARKED" = "0" ] || fail "GC did not clean marked splits"
say "PASS: GC removed merged-away splits"

# ---------- retention ----------
say "TEST: retention expires an entire stream"
[ "$(bulk 9211 ret-logs 40 0)" = "false" ] || fail "bulk ret-logs errored"
pause 4
[ "$(count_docs 9222 ret-logs)" = "40" ] || fail "ret-logs not ingested"
curl -s -XPUT http://127.0.0.1:9222/_rsearch/streams/ret-logs/retention \
  -H 'Content-Type: application/json' -d '{"hours":0}' | jq -e '.acknowledged' >/dev/null \
  || fail "setting ret-logs retention"
for i in $(seq 1 30); do
  [ "$(count_docs 9222 ret-logs)" = "0" ] && break; pause 1
done
[ "$(count_docs 9222 ret-logs)" = "0" ] || fail "retention did not expire docs"
say "PASS: retention_hours=0 emptied the stream"

# ---------- cluster health ----------
NODES=$(curl -s http://127.0.0.1:9222/_cat/nodes | jq 'length')
say "registered nodes: $NODES"

echo
echo "CLUSTER TEST OK"
