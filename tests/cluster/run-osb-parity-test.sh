#!/usr/bin/env bash
# OpenSearch-compatibility end-to-end test for the gaps OpenSearch
# Benchmark's `big5` workload found (working-plan Phase 17.1): object
# mappings and nested documents, the cluster/admin endpoints OSB calls,
# the aggregations and sorts its queries use. One all-roles node on the
# fs backend. Every expected shape below was taken from a real
# OpenSearch 3.8.
set -euo pipefail
cd "$(dirname "$0")/../.."

BIN=./target/release/rsearch
LOGDIR=/tmp/rsearch-osb-parity
PORT=9272
U="http://127.0.0.1:$PORT"
say() { echo "==> $*"; }
pause() { perl -e "select(undef,undef,undef,$1)"; }
fail() { echo "FAIL: $*"; exit 1; }

PID=""
cleanup() { [ -n "$PID" ] && kill -9 "$PID" 2>/dev/null || true; }
trap cleanup EXIT

rm -rf "$LOGDIR"; mkdir -p "$LOGDIR"

say "starting node"
env RSEARCH_CLUSTER__BOOTSTRAP_SINGLE_NODE=true \
  RSEARCH_NODE__ID=osb-1 \
  RSEARCH_NODE__DATA_DIR="$LOGDIR/node" \
  RSEARCH_HTTP__BIND_ADDR="127.0.0.1:$PORT" \
  RSEARCH_STORAGE__BACKEND=fs \
  RSEARCH_STORAGE__ROOT="$LOGDIR/store" \
  RSEARCH_INGEST__MAX_BATCH_SECS=1 \
  "$BIN" --roles ingest,search,control >"$LOGDIR/node.log" 2>&1 &
PID=$!
for i in $(seq 1 60); do curl -sf "$U/health" >/dev/null && break; pause 0.25; done
curl -sf "$U/health" >/dev/null || fail "node did not come up"

J='Content-Type: application/json'
ND='Content-Type: application/x-ndjson'
count() { curl -s "$U/$1/_count" -H "$J" -d "{\"query\":$2}" | jq -r '.count // ("ERR:" + .error.type)'; }
rc() { echo "$1" | jq -c '.error.root_cause[0] // .error // .'; }
eq() { [ "$2" = "$3" ] || fail "$1: expected [$3] got [$2]"; }

##########################################################################
say "A. object mappings flatten to dotted fields; nested docs reach them"
R=$(curl -s -XPUT "$U/objmap" -H "$J" -d '{"mappings":{"properties":{
  "@timestamp":{"type":"date"},
  "agent":{"type":"object","properties":{"id":{"type":"keyword"}}},
  "process":{"properties":{"name":{"type":"keyword"}}},
  "metrics.size":{"type":"long"},
  "host":{"type":"object"}}}}')
eq "create with object mappings" "$(echo "$R" | jq -r .acknowledged)" "true"
curl -s -XPOST "$U/objmap/_doc?refresh=true" -H "$J" -d '{"@timestamp":"2023-01-01T00:00:00Z",
  "agent":{"id":"a1"},"process":{"name":"kernel","pid":7},"metrics":{"size":42},"host":{"name":"h1"}}' >/dev/null
curl -s -XPOST "$U/objmap/_refresh" >/dev/null
eq "term on nested mapped keyword" "$(count objmap '{"term":{"process.name":"kernel"}}')" "1"
eq "term on object-declared keyword" "$(count objmap '{"term":{"agent.id":"a1"}}')" "1"
eq "range on dotted-declared long" "$(count objmap '{"range":{"metrics.size":{"gte":40}}}')" "1"
eq "unmapped sibling stays dynamic" "$(count objmap '{"term":{"process.pid":7}}')" "1"
eq "_mapping renders objects nested" \
  "$(curl -s "$U/objmap/_mapping" | jq -cS '.objmap.mappings.properties | {agent, metrics, process: .process.properties.name}')" \
  '{"agent":{"properties":{"id":{"type":"keyword"}}},"metrics":{"properties":{"size":{"type":"long"}}},"process":{"type":"keyword"}}'

say "  _mapping update adds a field inside an object"
curl -s -XPUT "$U/objmap/_mapping" -H "$J" -d '{"properties":{"agent":{"properties":{"name":{"type":"keyword"}}}}}' >/dev/null
eq "object gains a field" "$(curl -s "$U/objmap/_mapping" | jq -cS '.objmap.mappings.properties.agent')" \
  '{"properties":{"id":{"type":"keyword"},"name":{"type":"keyword"}}}'

say "  a field cannot become an object or the reverse"
eq "object -> field on update" "$(rc "$(curl -s -XPUT "$U/objmap/_mapping" -H "$J" -d '{"properties":{"metrics":{"type":"keyword"}}}')")" \
  '{"reason":"can'"'"'t merge a non object mapping [metrics] with an object mapping","type":"illegal_argument_exception"}'
eq "field -> object on update" "$(rc "$(curl -s -XPUT "$U/objmap/_mapping" -H "$J" -d '{"properties":{"process.name.x":{"type":"keyword"}}}')")" \
  '{"reason":"can'"'"'t merge a non object mapping [process.name] with an object mapping","type":"illegal_argument_exception"}'
eq "field and object on create" "$(rc "$(curl -s -XPUT "$U/bad1" -H "$J" -d '{"mappings":{"properties":{"a":{"type":"keyword"},"a.b":{"type":"keyword"}}}}')")" \
  '{"reason":"Failed to parse mapping [_doc]: mapper [a] cannot be changed from type [keyword] to [ObjectMapper]","type":"mapper_parsing_exception"}'

say "  an index template's object mappings apply to auto-created indices"
curl -s -XPUT "$U/_index_template/tpl-obj" -H "$J" -d '{"index_patterns":["tobj-*"],"template":{"mappings":{"properties":{
  "svc":{"properties":{"name":{"type":"keyword"},"port":{"type":"long"}}}}}}}' >/dev/null
printf '{"index":{"_index":"tobj-1"}}\n{"@timestamp":"2023-01-01T00:00:00Z","svc":{"name":"API","port":"8080"}}\n' \
  | curl -s -XPOST "$U/_bulk?refresh=true" -H "$ND" --data-binary @- >/dev/null
curl -s -XPOST "$U/tobj-1/_refresh" >/dev/null
eq "template keyword in nested doc" "$(count tobj-1 '{"term":{"svc.name":"API"}}')" "1"
eq "template long coerced in nested doc" "$(count tobj-1 '{"range":{"svc.port":{"gt":8000}}}')" "1"

#@@NEXT@@

say "PASS: OpenSearch Benchmark parity (Phase 17)"
