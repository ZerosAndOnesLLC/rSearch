#!/usr/bin/env bash
# WAL replay end-to-end test (#102): restarting a node — gracefully or by
# a crash — must never re-index writes that were already published, and
# must never re-create an index deleted after its writes were accepted.
# Unpublished writes still survive a crash. One all-roles node on the fs
# backend, stopped with SIGTERM and with SIGKILL.
set -euo pipefail
cd "$(dirname "$0")/../.."

BIN=./target/release/rsearch
LOGDIR=/tmp/rsearch-wal-replay
PORT=9273
U="http://127.0.0.1:$PORT"
say() { echo "==> $*"; }
pause() { perl -e "select(undef,undef,undef,$1)"; }
fail() { echo "FAIL: $*"; exit 1; }

PID=""
cleanup() { [ -n "$PID" ] && kill -9 "$PID" 2>/dev/null || true; }
trap cleanup EXIT

rm -rf "$LOGDIR"; mkdir -p "$LOGDIR"

start() {
  env RSEARCH_CLUSTER__BOOTSTRAP_SINGLE_NODE=true \
    RSEARCH_NODE__ID=wal-1 \
    RSEARCH_NODE__DATA_DIR="$LOGDIR/node" \
    RSEARCH_HTTP__BIND_ADDR="127.0.0.1:$PORT" \
    RSEARCH_STORAGE__BACKEND=fs \
    RSEARCH_STORAGE__ROOT="$LOGDIR/store" \
    RSEARCH_INGEST__MAX_BATCH_SECS=30 \
    RSEARCH_INGEST__DOCUMENT_MAX_BATCH_SECS=30 \
    RSEARCH_INGEST__BALANCE_BULK=false \
    RSEARCH_CONTROL__INTERVAL_SECS=2 \
    "$BIN" --roles ingest,search,control >>"$LOGDIR/node.log" 2>&1 &
  PID=$!
  for _ in $(seq 1 80); do curl -sf "$U/health" >/dev/null && return 0; pause 0.25; done
  fail "node did not come up"
}

J='Content-Type: application/json'
code() { curl -s -o /dev/null -w '%{http_code}' "$@"; }
count() { curl -s "$U/$1/_count" | jq -r '.count // ("ERR:" + .error.type)'; }
wal_records() { # unconfirmed WAL files left on disk
  find "$LOGDIR/node/wal" -name 'wal-*.log' -size +0c | wc -l
}

say "starting node"
start
curl -s -XPUT "$U/docs" -H "$J" -d '{"settings":{"index":{"mode":"document"}}}' >/dev/null
[ "$(code -XPUT "$U/docs/_doc/1?refresh=true" -H "$J" -d '{"v":1}')" = 200 ] || fail "doc write"
[ "$(code -XPOST "$U/logs/_doc?refresh=true" -H "$J" -d '{"v":1}')" = 201 ] || fail "log write"
[ "$(code -XPOST "$U/gone/_doc?refresh=true" -H "$J" -d '{"v":1}')" = 201 ] || fail "gone write"
[ "$(code -XDELETE "$U/gone")" = 200 ] || fail "delete gone"
# Buffered, never refreshed: only a graceful stop or replay publishes it.
curl -s -XPUT "$U/lazy" -H "$J" -d '{"settings":{"refresh_interval":"-1"}}' >/dev/null
[ "$(code -XPOST "$U/lazy/_doc" -H "$J" -d '{"v":1}')" = 201 ] || fail "lazy write"
[ "$(count lazy)" = 0 ] || fail "lazy write is buffered"

say "graceful stop (SIGTERM) publishes buffers and leaves nothing to replay"
kill -TERM "$PID"
for _ in $(seq 1 120); do kill -0 "$PID" 2>/dev/null || break; pause 0.25; done
kill -0 "$PID" 2>/dev/null && fail "node did not exit on SIGTERM"
wait "$PID" || true
PID=""
grep -q "shutting down" "$LOGDIR/node.log" || fail "no shutdown log line"
grep -q "ingest buffers flushed" "$LOGDIR/node.log" || fail "buffers were not flushed"
[ "$(wal_records)" = 0 ] || fail "WAL still holds records after a graceful stop: $(ls -la "$LOGDIR/node/wal")"
start
[ "$(count docs)" = 1 ] || fail "docs after graceful restart: $(count docs)"
[ "$(count logs)" = 1 ] || fail "logs after graceful restart: $(count logs)"
[ "$(count lazy)" = 1 ] || fail "the buffered write was published at shutdown: $(count lazy)"
[ "$(code "$U/gone")" = 404 ] || fail "a deleted index came back after a graceful restart"
grep -q "replayed WAL records" "$LOGDIR/node.log" && fail "a graceful restart replayed records"

say "crash (SIGKILL) replays only what was never published"
[ "$(code -XPUT "$U/docs/_doc/2?refresh=true" -H "$J" -d '{"v":2}')" = 200 ] || fail "doc write 2"
[ "$(code -XPOST "$U/logs/_doc?refresh=true" -H "$J" -d '{"v":2}')" = 201 ] || fail "log write 2"
[ "$(code -XPOST "$U/lazy/_doc" -H "$J" -d '{"v":2}')" = 201 ] || fail "lazy write 2"
[ "$(code -XPOST "$U/gone2/_doc?refresh=true" -H "$J" -d '{"v":1}')" = 201 ] || fail "gone2 write"
[ "$(code -XDELETE "$U/gone2")" = 200 ] || fail "delete gone2"
# Buffered in an index that is then deleted and re-created: the write
# belongs to the old index and must not land in the new one.
curl -s -XPUT "$U/redo" -H "$J" -d '{"settings":{"refresh_interval":"-1"}}' >/dev/null
[ "$(code -XPOST "$U/redo/_doc" -H "$J" -d '{"old":true}')" = 201 ] || fail "redo write"
[ "$(code -XDELETE "$U/redo")" = 200 ] || fail "delete redo"
curl -s -XPUT "$U/redo" >/dev/null
kill -9 "$PID"; wait "$PID" 2>/dev/null || true; PID=""
start
curl -s -XPOST "$U/_refresh" >/dev/null
[ "$(count docs)" = 2 ] || fail "docs after crash: $(count docs) (published writes replayed?)"
[ "$(curl -s "$U/docs/_search" -H "$J" -d '{"query":{"ids":{"values":["1"]}}}' | jq -r .hits.total.value)" = 1 ] \
  || fail "_id 1 is duplicated"
[ "$(count logs)" = 2 ] || fail "logs after crash: $(count logs)"
[ "$(count lazy)" = 2 ] || fail "the unpublished write survives a crash: $(count lazy)"
[ "$(code "$U/gone2")" = 404 ] || fail "a deleted index came back after a crash"
[ "$(count redo)" = 0 ] || fail "a write for the deleted index landed in the re-created one: $(count redo)"
grep -q "WAL records for deleted indices dropped during replay" "$LOGDIR/node.log" \
  || fail "dropped records were not reported"

say "a second crash replays nothing new"
kill -9 "$PID"; wait "$PID" 2>/dev/null || true; PID=""
start
curl -s -XPOST "$U/_refresh" >/dev/null
[ "$(count docs)" = 2 ] && [ "$(count logs)" = 2 ] && [ "$(count lazy)" = 2 ] \
  || fail "counts changed on a second restart: docs=$(count docs) logs=$(count logs) lazy=$(count lazy)"

say "PASS: WAL replay (#102)"
