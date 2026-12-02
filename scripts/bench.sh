#!/usr/bin/env bash
# Side-by-side benchmark: rSearch (release build) vs OpenSearch (pinned
# Docker image). Measures idle and ingest RSS/CPU at target rates, query
# latency (sequential and concurrent, median of N runs) and disk usage.
#
# Usage: scripts/bench.sh [rate ...]            (default rates: 5000 10000)
#
# Environment knobs (defaults in brackets):
#   SYSTEMS            systems to run [rsearch opensearch]
#   DURATION           seconds of ingest per rate [60]
#   RUNS               query-set repetitions; medians reported [3]
#   QUERY_ITERS        requests per query case per run [100]
#   QUERY_CONCURRENCY  client counts to measure, space-separated [1 8]
#   OS_IMAGE           OpenSearch image [opensearchproject/opensearch:3.8.0]
#   OS_HEAP            OpenSearch JVM heap [2g]
#   RS_PORT / OS_PORT  HTTP ports [9200 / 9201]
#   OUT                results directory [bench-results/<date>-<sha>]
#
# Everything lands in $OUT: meta.json, summary.json, summary.md, the raw
# rsearch-bench output per step, sampler time series (*.csv) and the
# rSearch log. RSS/CPU sampling uses scripts/bench-sample.sh, which also
# works standalone during OpenSearch Benchmark runs.
set -euo pipefail
cd "$(dirname "$0")/.."

if [ $# -gt 0 ]; then RATES=("$@"); else RATES=(5000 10000); fi
read -r -a SYSTEMS <<< "${SYSTEMS:-rsearch opensearch}"
DURATION=${DURATION:-60}
RUNS=${RUNS:-3}
QUERY_ITERS=${QUERY_ITERS:-100}
read -r -a QUERY_CONCURRENCY <<< "${QUERY_CONCURRENCY:-1 8}"
OS_IMAGE=${OS_IMAGE:-opensearchproject/opensearch:3.8.0}
OS_HEAP=${OS_HEAP:-2g}
RS_PORT=${RS_PORT:-9200}
OS_PORT=${OS_PORT:-9201}
OS_CONTAINER=bench-os
INDEX=bench-logs

SHA=$(git rev-parse --short HEAD)
git diff --quiet HEAD -- crates Cargo.toml Cargo.lock || SHA="$SHA-dirty"
OUT=${OUT:-bench-results/$(date +%F)-$SHA}
mkdir -p "$OUT"

BENCH=./target/release/rsearch-bench
RSEARCH=./target/release/rsearch
SAMPLE=scripts/bench-sample.sh

say() { echo "==> $*" >&2; }
pause() { perl -e "select(undef,undef,undef,$1)"; }
port_free() { ! (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; }
# "k=v k=v" (sampler summary) -> JSON object of numbers.
kv_json() { tr ' ' '\n' <<< "$1" | jq -R 'split("=") | {(.[0]): (.[1] | tonumber)}' | jq -s add; }

say "building release binaries"
cargo build --release -p rsearch-server -p rsearch-bench >&2

for sys in "${SYSTEMS[@]}"; do
  case "$sys" in
    rsearch) port_free "$RS_PORT" || { echo "port $RS_PORT is in use (RS_PORT)" >&2; exit 1; } ;;
    opensearch) port_free "$OS_PORT" || { echo "port $OS_PORT is in use (OS_PORT)" >&2; exit 1; } ;;
    *) echo "unknown system: $sys" >&2; exit 2 ;;
  esac
done

jq -n --arg sha "$SHA" --arg date "$(date -Iseconds)" --arg os_image "$OS_IMAGE" \
  --arg os_heap "$OS_HEAP" --arg kernel "$(uname -r)" \
  --arg cpu "$(awk -F': ' '/model name/{print $2; exit}' /proc/cpuinfo)" \
  --argjson cores "$(nproc)" \
  --argjson mem_mb "$(awk '/MemTotal/{print int($2/1024)}' /proc/meminfo)" \
  --argjson rates "$(printf '%s\n' "${RATES[@]}" | jq -s .)" \
  --argjson concurrency "$(printf '%s\n' "${QUERY_CONCURRENCY[@]}" | jq -s .)" \
  --argjson duration "$DURATION" --argjson runs "$RUNS" --argjson iters "$QUERY_ITERS" \
  '{sha: $sha, date: $date, host: {cpu: $cpu, cores: $cores, mem_mb: $mem_mb, kernel: $kernel},
    opensearch: {image: $os_image, heap: $os_heap},
    ingest: {rates: $rates, duration_secs: $duration},
    query: {runs: $runs, iterations: $iters, concurrency: $concurrency}}' > "$OUT/meta.json"

MAPPING='{"mappings":{"properties":{"@timestamp":{"type":"date"},"service":{"type":"keyword"},"host":{"type":"keyword"},"level":{"type":"keyword"},"status":{"type":"long"},"latency_ms":{"type":"double"},"path":{"type":"keyword"},"trace_id":{"type":"keyword"},"seq":{"type":"long"},"message":{"type":"text"},"region":{"type":"keyword"}}}}'

RS_PID=""
cleanup() {
  [ -n "$RS_PID" ] && kill "$RS_PID" 2>/dev/null || true
  docker rm -f "$OS_CONTAINER" >/dev/null 2>&1 || true
}
trap cleanup EXIT

# run_system <name> <endpoint> <sampler target args...>
# Writes $OUT/<name>.json.
run_system() {
  local name=$1 endpoint=$2; shift 2
  local target=("$@")

  say "$name idle baseline (10s)"
  local idle; idle=$("$SAMPLE" "${target[@]}" --duration 10 --csv "$OUT/$name-idle.csv")

  curl -sf -XPUT "$endpoint/$INDEX" -H 'Content-Type: application/json' -d "$MAPPING" >/dev/null

  local ingest_json="[]"
  for rate in "${RATES[@]}"; do
    say "$name ingest @${rate}/s for ${DURATION}s"
    "$SAMPLE" "${target[@]}" --csv "$OUT/$name-ingest-$rate.csv" > "$OUT/$name-ingest-$rate.sample" &
    local sampler=$!
    "$BENCH" ingest --endpoint "$endpoint" --index "$INDEX" --rate "$rate" \
      --duration-secs "$DURATION" > "$OUT/$name-ingest-$rate.json"
    kill "$sampler"; wait "$sampler" || true
    ingest_json=$(jq -c --argjson s "$(kv_json "$(cat "$OUT/$name-ingest-$rate.sample")")" \
      --slurpfile r "$OUT/$name-ingest-$rate.json" \
      '. + [$r[0] + {resources: $s}]' <<< "$ingest_json")
  done

  # Make everything ingested searchable before measuring queries: rSearch
  # cuts its in-flight batches into splits, OpenSearch refreshes shards.
  say "$name _refresh"
  curl -sf -XPOST "$endpoint/$INDEX/_refresh" >/dev/null

  local query_json="{}"
  for c in "${QUERY_CONCURRENCY[@]}"; do
    say "$name queries: $RUNS runs x $QUERY_ITERS requests, concurrency $c"
    "$BENCH" query --endpoint "$endpoint" --index "$INDEX" --iterations "$QUERY_ITERS" \
      --runs "$RUNS" --concurrency "$c" > "$OUT/$name-query-c$c.json"
    query_json=$(jq -c --arg c "c$c" --slurpfile q "$OUT/$name-query-c$c.json" \
      '. + {($c): $q[0].results}' <<< "$query_json")
  done

  local disk_mb
  if [ "$name" = rsearch ]; then
    disk_mb=$(du -sm "$OUT/rsearch-data/storage" | cut -f1)
  else
    disk_mb=$(curl -sf "$endpoint/$INDEX/_stats/store" | jq '._all.total.store.size_in_bytes / 1048576 | floor')
  fi

  jq -n --argjson idle "$(kv_json "$idle")" --argjson ingest "$ingest_json" \
    --argjson query "$query_json" --argjson disk "$disk_mb" \
    '{idle: $idle, ingest: $ingest, query: $query, disk_mb: $disk}' > "$OUT/$name.json"
}

for sys in "${SYSTEMS[@]}"; do
  if [ "$sys" = rsearch ]; then
    say "===== rSearch ====="
    rm -rf "$OUT/rsearch-data"
    RSEARCH_CLUSTER__BOOTSTRAP_SINGLE_NODE=true \
    RSEARCH_NODE__DATA_DIR="$OUT/rsearch-data/node" \
    RSEARCH_HTTP__BIND_ADDR="127.0.0.1:$RS_PORT" \
    RSEARCH_STORAGE__BACKEND=fs \
    RSEARCH_STORAGE__ROOT="$OUT/rsearch-data/storage" \
      "$RSEARCH" > "$OUT/rsearch.log" 2>&1 &
    RS_PID=$!
    for _ in $(seq 1 120); do curl -sf "http://127.0.0.1:$RS_PORT/health" >/dev/null && break; pause 0.25; done
    curl -sf "http://127.0.0.1:$RS_PORT/health" >/dev/null || { echo "rSearch failed to start; see $OUT/rsearch.log" >&2; exit 1; }
    run_system rsearch "http://127.0.0.1:$RS_PORT" --pid "$RS_PID"
    kill "$RS_PID"; wait "$RS_PID" 2>/dev/null || true; RS_PID=""
    rm -rf "$OUT/rsearch-data"
  else
    say "===== OpenSearch ($OS_IMAGE) ====="
    docker rm -f "$OS_CONTAINER" >/dev/null 2>&1 || true
    docker run -d --name "$OS_CONTAINER" -p "127.0.0.1:$OS_PORT:9200" \
      -e discovery.type=single-node \
      -e DISABLE_SECURITY_PLUGIN=true \
      -e DISABLE_INSTALL_DEMO_CONFIG=true \
      -e "OPENSEARCH_JAVA_OPTS=-Xms$OS_HEAP -Xmx$OS_HEAP" \
      "$OS_IMAGE" >/dev/null
    say "waiting for OpenSearch"
    for _ in $(seq 1 240); do
      curl -sf "http://127.0.0.1:$OS_PORT/_cluster/health?wait_for_status=yellow&timeout=1s" >/dev/null && break
      pause 1
    done
    curl -sf "http://127.0.0.1:$OS_PORT/" >/dev/null || { echo "OpenSearch failed to start" >&2; exit 1; }
    run_system opensearch "http://127.0.0.1:$OS_PORT" --container "$OS_CONTAINER"
    docker rm -f "$OS_CONTAINER" >/dev/null
  fi
done

# summary.json: meta + one object per system.
jq -n --slurpfile meta "$OUT/meta.json" \
  '$meta[0] + {systems: {}}' > "$OUT/summary.json"
for sys in "${SYSTEMS[@]}"; do
  jq --arg s "$sys" --slurpfile r "$OUT/$sys.json" '.systems[$s] = $r[0]' \
    "$OUT/summary.json" > "$OUT/summary.json.tmp" && mv "$OUT/summary.json.tmp" "$OUT/summary.json"
done

# summary.md: one table row per metric, one column per system.
jq -r '
  . as $root | ($root.systems | keys_unsorted) as $sys |
  def row($label; f): "| \($label) | " + ([$sys[] | (first(try ($root.systems[.] | f) catch empty) // "—") | tostring] | join(" | ")) + " |";
  "# rSearch benchmark \(.sha) (\(.date))",
  "",
  "Host: \(.host.cpu), \(.host.cores) cores, \(.host.mem_mb) MB. OpenSearch: `\(.opensearch.image)`, heap \(.opensearch.heap).",
  "Ingest: \(.ingest.duration_secs) s per rate. Queries: median of \(.query.runs) runs x \(.query.iterations) requests.",
  "",
  "| Metric | " + ($sys | join(" | ")) + " |",
  "|---|" + ($sys | map("---") | join("|")) + "|",
  row("Idle RSS MB"; .idle.peak_rss_mb),
  row("Idle CPU %"; .idle.avg_cpu_pct),
  ($root.ingest.rates[] as $r |
    row("Ingest @\($r): achieved eps"; .ingest[] | select(.target_rate == $r) | .achieved_rate),
    row("Ingest @\($r): errors (item/request)"; .ingest[] | select(.target_rate == $r) | "\(.item_errors)/\(.request_errors)"),
    row("Ingest @\($r): peak RSS MB"; .ingest[] | select(.target_rate == $r) | .resources.peak_rss_mb),
    row("Ingest @\($r): avg CPU %"; .ingest[] | select(.target_rate == $r) | .resources.avg_cpu_pct)),
  ($root.query.concurrency[] as $c | ["needle", "range_scan", "date_histogram"][] as $q |
    row("\($q) c=\($c) p50/p95/p99 ms"; .query["c\($c)"][$q] | "\(.p50_ms) / \(.p95_ms) / \(.p99_ms)"),
    row("\($q) c=\($c) qps"; .query["c\($c)"][$q].qps)),
  row("Disk MB"; .disk_mb)
' "$OUT/summary.json" > "$OUT/summary.md"

echo
cat "$OUT/summary.md"
echo
say "results in $OUT"
