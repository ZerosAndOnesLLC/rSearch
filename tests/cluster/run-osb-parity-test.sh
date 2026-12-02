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

##########################################################################
say "B. cluster/admin endpoints OpenSearch Benchmark calls"
eq "GET / carries build fields" \
  "$(curl -s "$U/" | jq -c '.version | [(.build_hash | length > 0), (.build_date | length > 0), .build_snapshot, .number]')" \
  '[true,true,false,"7.17.0"]'
eq "_nodes info" "$(curl -s "$U/_nodes/_all" | jq -c '[._nodes.total, (.nodes | to_entries[0].value | .name, .roles)]')" \
  '[1,"osb-1",["cluster_manager","data","ingest"]]'
eq "_nodes stats" "$(curl -s "$U/_nodes/stats/_all" | jq -c '[._nodes.successful, (.nodes | to_entries[0].value.timestamp | type)]')" \
  '[1,"number"]'
eq "_nodes/_local" "$(curl -s "$U/_nodes/_local" | jq -c '.nodes | keys')" '["osb-1"]'
eq "_nodes/nope" "$(curl -s "$U/_nodes/nope/stats" | jq -c '._nodes.total')" '0'

say "  index-level health waits for the index and the status"
eq "health/index green" \
  "$(curl -s "$U/_cluster/health/objmap?wait_for_status=green&wait_for_no_relocating_shards=true&timeout=5s" | jq -c '[.status, .timed_out, .active_primary_shards]')" \
  '["green",false,1]'
eq "health/missing times out with 408" \
  "$(curl -s -o /dev/null -w '%{http_code}' "$U/_cluster/health/missing?timeout=500ms")" "408"
eq "health/missing body" "$(curl -s "$U/_cluster/health/missing?timeout=500ms" | jq -c '[.status, .timed_out]')" '["red",true]'
( pause 1; curl -s -XPUT "$U/late" >/dev/null ) &
LATE=$!
eq "health waits for an index created meanwhile" \
  "$(curl -s "$U/_cluster/health/late?timeout=10s" | jq -c '[.status, .timed_out]')" '["green",false]'
wait "$LATE"
eq "wait_for_nodes" "$(curl -s "$U/_cluster/health?wait_for_nodes=%3E%3D1&timeout=2s" | jq -r .timed_out)" "false"
eq "bad wait_for_status" "$(curl -s "$U/_cluster/health?wait_for_status=blue" | jq -r .error.type)" "illegal_argument_exception"

say "  _stats, _forcemerge and _cat/indices"
eq "index _stats" "$(curl -s "$U/objmap/_stats" | jq -c '[._shards.successful, (.indices | keys), .indices.objmap.primaries.docs]')" \
  '[1,["objmap"],{"count":1,"deleted":0}]'
eq "_all/_stats/_all merges.current" "$(curl -s "$U/_all/_stats/_all" | jq -c '._all.total.merges.current')" '0'
eq "_stats on a missing index" "$(curl -s "$U/missing/_stats" | jq -c '[.status, .error.type]')" '[404,"index_not_found_exception"]'
eq "_forcemerge" "$(curl -s -XPOST "$U/objmap/_forcemerge" | jq -c ._shards)" '{"failed":0,"successful":1,"total":1}'
eq "_forcemerge on a missing index" "$(curl -s -XPOST "$U/missing/_forcemerge" | jq -c .status)" '404'
eq "_cat/indices/{index} json with h" "$(curl -s "$U/_cat/indices/objmap?format=json&h=index%2Cdocs.count" | jq -cS .)" \
  '[{"docs.count":"1","index":"objmap"}]'
eq "_cat/indices/{index} text with v" "$(curl -s "$U/_cat/indices/objmap?v&h=index,docs.count" | tr -s ' ' | tr '\n' '|')" \
  'index docs.count|objmap 1|'
eq "_cat/indices missing index" "$(curl -s "$U/_cat/indices/missing?format=json" | jq -c .status)" '404'
eq "_cat/indices glob matching nothing" "$(curl -s "$U/_cat/indices/nomatch-*?format=json")" '[]'
eq "_cat/indices bare keeps JSON" "$(curl -s "$U/_cat/indices" | jq -r '.[] | select(.index=="objmap") | .mode')" 'log'

#@@NEXT@@

say "PASS: OpenSearch Benchmark parity (Phase 17)"
