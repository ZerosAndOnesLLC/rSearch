#!/usr/bin/env bash
# Run an OpenSearch Benchmark (OSB) workload against a fresh rSearch or
# OpenSearch, sampling the target's RSS/CPU for the whole run.
#
# Usage: scripts/bench-osb.sh <rsearch|opensearch> [extra OSB args ...]
#
# Environment knobs (defaults in brackets):
#   WORKLOAD        OSB workload [big5]
#   WORKLOAD_REV    workloads-repo revision [origin/3]. rSearch reports
#                   ES 7.17, which would otherwise select the ES-7 branch;
#                   pinning keeps both systems on the same workload.
#   WORKLOAD_PARAMS --workload-params [corpus_size:60,number_of_replicas:0]
#   OSB_HOME        OSB state dir: corpus cache, workloads, test runs.
#                   The big5 60 GiB corpus needs ~70 GB here.
#                   [$HOME/osb-bench]
#   OSB_IMAGE       [opensearchproject/opensearch-benchmark:latest]
#   OS_IMAGE        [opensearchproject/opensearch:3.8.0]   OS_HEAP [2g]
#   RS_PORT/OS_PORT [9200 / 9201]
#   OUT             results directory [bench-results/<date>-<sha>]
#
# Writes $OUT/osb-<system>-<workload>.{md,out,csv,sample,id}: OSB's
# result table, its console log, the RSS/CPU time series and summary,
# and the test-run id (for `opensearch-benchmark compare`).
# Compare two runs with:
#   scripts/bench-osb.sh compare <baseline-id> <contender-id>
set -euo pipefail
cd "$(dirname "$0")/.."

SYSTEM=${1:?usage: bench-osb.sh <rsearch|opensearch|compare> [args...]}
shift
WORKLOAD=${WORKLOAD:-big5}
WORKLOAD_REV=${WORKLOAD_REV:-origin/3}
WORKLOAD_PARAMS=${WORKLOAD_PARAMS:-corpus_size:60,number_of_replicas:0}
OSB_HOME=${OSB_HOME:-$HOME/osb-bench}
OSB_IMAGE=${OSB_IMAGE:-opensearchproject/opensearch-benchmark:latest}
OS_IMAGE=${OS_IMAGE:-opensearchproject/opensearch:3.8.0}
OS_HEAP=${OS_HEAP:-2g}
RS_PORT=${RS_PORT:-9200}
OS_PORT=${OS_PORT:-9201}
OS_CONTAINER=bench-os

say() { echo "==> $*" >&2; }
pause() { perl -e "select(undef,undef,undef,$1)"; }
port_free() { ! (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; }
mkdir -p "$OSB_HOME"
osb() {
  docker run --rm --network host -v "$OSB_HOME:/opensearch-benchmark/.benchmark" \
    "$OSB_IMAGE" "$@"
}

if [ "$SYSTEM" = compare ]; then
  osb compare --baseline="${1:?baseline id}" --contender="${2:?contender id}"
  exit
fi

SHA=$(git rev-parse --short HEAD)
git diff --quiet HEAD -- crates Cargo.toml Cargo.lock || SHA="$SHA-dirty"
OUT=${OUT:-bench-results/$(date +%F)-$SHA}
mkdir -p "$OUT"
PREFIX="$OUT/osb-$SYSTEM-$WORKLOAD"

RS_PID=""
cleanup() {
  [ -n "$RS_PID" ] && kill "$RS_PID" 2>/dev/null || true
  docker rm -f "$OS_CONTAINER" >/dev/null 2>&1 || true
}
trap cleanup EXIT

case "$SYSTEM" in
  rsearch)
    port_free "$RS_PORT" || { echo "port $RS_PORT is in use (RS_PORT)" >&2; exit 1; }
    cargo build --release -p rsearch-server >&2
    rm -rf "$OUT/osb-rsearch-data"
    RSEARCH_CLUSTER__BOOTSTRAP_SINGLE_NODE=true \
    RSEARCH_NODE__DATA_DIR="$OUT/osb-rsearch-data/node" \
    RSEARCH_HTTP__BIND_ADDR="127.0.0.1:$RS_PORT" \
    RSEARCH_STORAGE__BACKEND=fs \
    RSEARCH_STORAGE__ROOT="$OUT/osb-rsearch-data/storage" \
      ./target/release/rsearch > "$PREFIX.rsearch.log" 2>&1 &
    RS_PID=$!
    for _ in $(seq 1 120); do curl -sf "http://127.0.0.1:$RS_PORT/health" >/dev/null && break; pause 0.25; done
    curl -sf "http://127.0.0.1:$RS_PORT/health" >/dev/null || { echo "rSearch failed to start" >&2; exit 1; }
    TARGET="127.0.0.1:$RS_PORT"
    SAMPLER_ARGS=(--pid "$RS_PID")
    ;;
  opensearch)
    port_free "$OS_PORT" || { echo "port $OS_PORT is in use (OS_PORT)" >&2; exit 1; }
    docker rm -f "$OS_CONTAINER" >/dev/null 2>&1 || true
    docker run -d --name "$OS_CONTAINER" -p "127.0.0.1:$OS_PORT:9200" \
      -e discovery.type=single-node \
      -e DISABLE_SECURITY_PLUGIN=true \
      -e DISABLE_INSTALL_DEMO_CONFIG=true \
      -e "OPENSEARCH_JAVA_OPTS=-Xms$OS_HEAP -Xmx$OS_HEAP" \
      "$OS_IMAGE" >/dev/null
    for _ in $(seq 1 240); do
      curl -sf "http://127.0.0.1:$OS_PORT/_cluster/health?wait_for_status=yellow&timeout=1s" >/dev/null && break
      pause 1
    done
    curl -sf "http://127.0.0.1:$OS_PORT/" >/dev/null || { echo "OpenSearch failed to start" >&2; exit 1; }
    TARGET="127.0.0.1:$OS_PORT"
    SAMPLER_ARGS=(--container "$OS_CONTAINER")
    ;;
  *) echo "unknown system: $SYSTEM" >&2; exit 2 ;;
esac

say "$SYSTEM: OSB $WORKLOAD ($WORKLOAD_PARAMS) against $TARGET"
scripts/bench-sample.sh "${SAMPLER_ARGS[@]}" --interval 5 --csv "$PREFIX.csv" > "$PREFIX.sample" &
SAMPLER=$!
# OSB appends to an existing results file; start clean.
rm -f "$OSB_HOME/last-results.md"
set +e
osb run --pipeline=benchmark-only --target-hosts="$TARGET" \
  --workload="$WORKLOAD" --workload-revision="$WORKLOAD_REV" \
  --workload-params="$WORKLOAD_PARAMS" --on-error=continue \
  --user-tag="system:$SYSTEM,sha:$SHA" \
  --results-file="/opensearch-benchmark/.benchmark/last-results.md" "$@" 2>&1 | tee "$PREFIX.out"
STATUS=${PIPESTATUS[0]}
set -e
kill "$SAMPLER"; wait "$SAMPLER" || true
cp "$OSB_HOME/last-results.md" "$PREFIX.md" 2>/dev/null || true
# OSB 2.x logs "[Test Run ID]: <uuid>" (older: "Test Execution ID").
grep -E 'Test (Run|Execution) ID' "$PREFIX.out" | grep -oE '[0-9a-f-]{36}' | tail -1 > "$PREFIX.id" || true

if [ "$SYSTEM" = rsearch ]; then
  du -sm "$OUT/osb-rsearch-data/storage" | cut -f1 > "$PREFIX.disk_mb"
else
  curl -sf "http://$TARGET/$WORKLOAD/_stats/store" | jq '._all.total.store.size_in_bytes / 1048576 | floor' > "$PREFIX.disk_mb"
fi
say "OSB exit $STATUS; resources: $(cat "$PREFIX.sample"); disk_mb=$(cat "$PREFIX.disk_mb"); test execution $(cat "$PREFIX.id")"
exit "$STATUS"
