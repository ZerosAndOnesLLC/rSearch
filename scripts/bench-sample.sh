#!/usr/bin/env bash
# RSS/CPU sampler for one process or one Docker container. Used by
# scripts/bench.sh, and standalone while OpenSearch Benchmark (OSB) or any
# other external load runs:
#
#   scripts/bench-sample.sh --pid "$(pgrep -x rsearch)" --csv rs.csv > rs.summary &
#   SAMPLER=$!
#   ... run OSB ...
#   kill $SAMPLER; wait $SAMPLER; cat rs.summary
#
# Stop it with SIGTERM (plain `kill`): background jobs of a
# non-interactive shell ignore SIGINT, so `kill -INT` would not reach it.
#
# Options:
#   --pid PID          sample a local process (RSS from /proc, CPU from
#                      utime+stime across all threads)
#   --container NAME   sample a container via `docker stats` (the only
#                      option under Docker Desktop, where container cgroups
#                      are not visible to the host)
#   --duration SECS    stop after SECS (default: run until SIGTERM/SIGINT
#                      or until the process/container goes away)
#   --interval SECS    --pid sample period (default 1). Container samples
#                      come as fast as `docker stats` answers (~1-2 s).
#   --csv FILE         also write a time series: epoch_s,rss_mb,cpu_pct
#
# On exit prints one line to stdout:
#   peak_rss_mb=<n> avg_rss_mb=<n> avg_cpu_pct=<n> samples=<n> secs=<n>
# CPU is percent of one core (200 = two cores busy), like top/docker stats.
set -uo pipefail

PID="" CONTAINER="" DURATION=0 INTERVAL=1 CSV=""
while [ $# -gt 0 ]; do
  case "$1" in
    --pid) PID=$2; shift 2 ;;
    --container) CONTAINER=$2; shift 2 ;;
    --duration) DURATION=$2; shift 2 ;;
    --interval) INTERVAL=$2; shift 2 ;;
    --csv) CSV=$2; shift 2 ;;
    -h|--help) sed -n '2,30p' "$0"; exit 0 ;;
    *) echo "unknown option: $1" >&2; exit 2 ;;
  esac
done
if { [ -z "$PID" ] && [ -z "$CONTAINER" ]; } || { [ -n "$PID" ] && [ -n "$CONTAINER" ]; }; then
  echo "exactly one of --pid or --container is required" >&2; exit 2
fi
if [ -n "$PID" ] && [ ! -r "/proc/$PID/stat" ]; then
  echo "no such process: $PID" >&2; exit 2
fi

now() { date +%s.%N; }
pause() { perl -e "select(undef,undef,undef,$1)"; }
[ -n "$CSV" ] && echo "epoch_s,rss_mb,cpu_pct" > "$CSV"

HZ=$(getconf CLK_TCK)
STOP=0
trap 'STOP=1' INT TERM

samples=0 peak=0 rss_sum=0 cpu_sum=0
T0=$(now)
proc_jiffies() { awk '{print $14+$15}' "/proc/$PID/stat" 2>/dev/null; }
C0=""; [ -n "$PID" ] && C0=$(proc_jiffies)
prev_c=$C0 prev_t=$T0 last_c=$C0 last_t=$T0

record() { # rss_mb cpu_pct
  samples=$((samples + 1))
  rss_sum=$(awk -v a="$rss_sum" -v b="$1" 'BEGIN{print a+b}')
  cpu_sum=$(awk -v a="$cpu_sum" -v b="$2" 'BEGIN{print a+b}')
  peak=$(awk -v a="$peak" -v b="$1" 'BEGIN{print (b>a)?b:a}')
  [ -n "$CSV" ] && printf '%s,%s,%s\n' "$(date +%s)" "$1" "$2" >> "$CSV"
}

while [ "$STOP" -eq 0 ]; do
  if [ "$DURATION" != 0 ] && awk -v t0="$T0" -v t="$(now)" -v d="$DURATION" 'BEGIN{exit !(t-t0>=d)}'; then
    break
  fi
  if [ -n "$PID" ]; then
    rss_kb=$(awk '/^VmRSS/{print $2}' "/proc/$PID/status" 2>/dev/null) || break
    [ -z "$rss_kb" ] && break
    c=$(proc_jiffies); t=$(now)
    [ -z "$c" ] && break
    cpu=$(awk -v c0="$prev_c" -v c1="$c" -v t0="$prev_t" -v t1="$t" -v hz="$HZ" \
      'BEGIN{d=t1-t0; printf "%.1f", (d>0)?(c1-c0)*100/hz/d:0}')
    prev_c=$c prev_t=$t last_c=$c last_t=$t
    record "$((rss_kb / 1024))" "$cpu"
    pause "$INTERVAL"
  else
    line=$(docker stats --no-stream --format '{{.CPUPerc}} {{.MemUsage}}' "$CONTAINER" 2>/dev/null) || break
    [ -z "$line" ] && break
    # "12.34% 2.5GiB / 31GiB" -> cpu=12.34 mem_mb=2560
    read -r cpu mem_mb < <(echo "$line" | awk '{
      gsub("%","",$1); v=$2; m=1/1048576
      if (v ~ /GiB$/) m=1024; else if (v ~ /MiB$/) m=1; else if (v ~ /KiB$/) m=1/1024;
      else if (v ~ /GB$/) m=1000*1000*1000/1048576; else if (v ~ /MB$/) m=1000*1000/1048576;
      else if (v ~ /kB$/) m=1000/1048576;
      gsub(/[A-Za-z]+$/,"",v); printf "%s %d\n", $1, v*m }')
    record "$mem_mb" "$cpu"
    # No extra pause: each `docker stats` call already blocks ~1-2 s.
  fi
done

T1=$(now)
if [ -n "$PID" ] && [ -n "$C0" ]; then
  # Exact average from total CPU time over the window, not the mean of
  # per-sample rates.
  avg_cpu=$(awk -v c0="$C0" -v c1="$last_c" -v t0="$T0" -v t1="$last_t" -v hz="$HZ" \
    'BEGIN{d=t1-t0; printf "%.1f", (d>0)?(c1-c0)*100/hz/d:0}')
else
  avg_cpu=$(awk -v s="$cpu_sum" -v n="$samples" 'BEGIN{printf "%.1f", (n>0)?s/n:0}')
fi
avg_rss=$(awk -v s="$rss_sum" -v n="$samples" 'BEGIN{printf "%d", (n>0)?s/n:0}')
secs=$(awk -v t0="$T0" -v t1="$T1" 'BEGIN{printf "%.0f", t1-t0}')
echo "peak_rss_mb=$peak avg_rss_mb=$avg_rss avg_cpu_pct=$avg_cpu samples=$samples secs=$secs"
