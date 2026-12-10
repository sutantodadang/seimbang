#!/usr/bin/env bash
# Measure proxy memory across a geometric HTTP/1.1 keep-alive concurrency sweep.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
compose_file="$root/scripts/bench/compose.yaml"
output="$root/zig-out/release/bench-memory-sweep-$(date -u +%Y%m%dT%H%M%SZ)"
duration="${BENCH_DURATION:-10}"
repetitions="${BENCH_REPETITIONS:-2}"
rate="${BENCH_RATE:-320}"
clients="${BENCH_CLIENT_COUNTS:-1 2 4 5 8 10 16 20 32 40 64}"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --output) output="$2"; shift 2 ;;
    --duration) duration="$2"; shift 2 ;;
    --rate) rate="$2"; shift 2 ;;
    --repetitions) repetitions="$2"; shift 2 ;;
    --clients) clients="$2"; shift 2 ;;
    --help)
      cat <<'EOF'
Run matched HTTP/1.1 memory measurements for Seimbang, HAProxy, and Traefik.

Options:
  --output DIR       Artifact directory (default: zig-out/release/...)
  --duration SEC     Seconds per measurement (default: 10)
  --rate RPS         Aggregate offered rate (default: 320)
  --repetitions N    Runs per target and concurrency (default: 2)
  --clients "LIST"   Space-separated client counts (default: 1 2 4 5 8 10 16 20 32 40 64)

Environment variables BENCH_DURATION, BENCH_RATE, BENCH_REPETITIONS, and
BENCH_CLIENT_COUNTS provide the same defaults.
EOF
      exit 0
      ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done

[[ "$duration" =~ ^[1-9][0-9]*$ && "$rate" =~ ^[1-9][0-9]*$ && "$repetitions" =~ ^[1-9][0-9]*$ ]] || {
  echo "duration, rate, and repetitions must be positive integers" >&2
  exit 2
}
read -r -a client_counts <<<"$clients"
(( ${#client_counts[@]} > 0 )) || { echo "at least one client count is required" >&2; exit 2; }
for count in "${client_counts[@]}"; do
  [[ "$count" =~ ^[1-9][0-9]*$ ]] || { echo "invalid client count: $count" >&2; exit 2; }
  (( rate % count == 0 )) || { echo "rate $rate must be divisible by client count $count" >&2; exit 2; }
done
command -v docker >/dev/null || { echo "docker is required" >&2; exit 1; }

mkdir -p "$output"
output="$(cd "$output" && pwd)"
if command -v cygpath >/dev/null; then
  export BENCH_OUTPUT="$(cygpath -am "$output")"
else
  export BENCH_OUTPUT="$output"
fi

project="seimbang-memory-sweep-${RANDOM}-${$}"
compose=(docker compose --project-name "$project" --file "$compose_file")
stats_pid=""
cleanup() {
  if [[ -n "$stats_pid" ]]; then
    kill "$stats_pid" 2>/dev/null || true
    wait "$stats_pid" 2>/dev/null || true
  fi
  "${compose[@]}" down --volumes --remove-orphans >/dev/null 2>&1 || true
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

printf 'time_utc,container,cpu,memory\n' >"$output/docker-stats.csv"
windows="$output/windows.csv"
printf 'target,clients,run,start_utc,end_utc\n' >"$windows"

"${compose[@]}" build bench-client
"${compose[@]}" up --detach --build

sample_stats() {
  while true; do
    timestamp="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    docker stats --no-stream --format '{{.Name}},{{.CPUPerc}},{{.MemUsage}}' 2>/dev/null |
      awk -F, -v ts="$timestamp" -v prefix="$project-" 'index($1, prefix) == 1 { print ts "," $0 }' >>"$output/docker-stats.csv"
    sleep 1
  done
}
sample_stats &
stats_pid=$!

target_url="http://localhost:8080/"
for service in seimbang haproxy traefik; do
  case "$service" in
    seimbang) version="Seimbang source ReleaseSafe" ;;
    haproxy) version="HAProxy 3.5.0" ;;
    traefik) version="Traefik 3.8.1" ;;
  esac
  target_key="$(tr '[:lower:]-' '[:upper:]_' <<<"$service")_URL"
  MSYS2_ARG_CONV_EXCL='/workspace;/results' "${compose[@]}" run --rm --no-deps \
    --env "$target_key=$target_url" --env "TARGET_VERSION=$version" \
    --env BENCH_HOST_HEADER=none --env "BENCH_CONNECT_TO=$service:8080" \
    --env BENCH_CPU_LIMIT=2 --env BENCH_MEMORY_LIMIT=512Mi \
    --env BENCH_CLIENT_CPU_LIMIT=1 --env BENCH_CLIENT_MEMORY_LIMIT=512Mi \
    --env BENCH_ZIG_VERSION=0.17.1 --env BENCH_DURATION=5 \
    --env "BENCH_RATE=$rate" --env "BENCH_CLIENTS=${client_counts[0]}" bench-client \
    /workspace/scripts/bench/run.sh --target "$service" --scenario http1-keepalive \
    --output "/results/$service/warmup"
  for count in "${client_counts[@]}"; do
    for ((run = 1; run <= repetitions; run++)); do
      directory="$output/$service/clients-$count/run-$run"
      start="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
      MSYS2_ARG_CONV_EXCL='/workspace;/results' "${compose[@]}" run --rm --no-deps \
        --env "$target_key=$target_url" --env "TARGET_VERSION=$version" \
        --env BENCH_HOST_HEADER=none --env "BENCH_CONNECT_TO=$service:8080" \
        --env BENCH_CPU_LIMIT=2 --env BENCH_MEMORY_LIMIT=512Mi \
        --env BENCH_CLIENT_CPU_LIMIT=1 --env BENCH_CLIENT_MEMORY_LIMIT=512Mi \
        --env BENCH_ZIG_VERSION=0.17.1 --env "BENCH_DURATION=$duration" \
        --env "BENCH_RATE=$rate" --env "BENCH_CLIENTS=$count" bench-client \
        /workspace/scripts/bench/run.sh --target "$service" --scenario http1-keepalive \
        --output "/results/$service/clients-$count/run-$run"
      end="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
      printf '%s,%s,%s,%s,%s\n' "$service" "$count" "$run" "$start" "$end" >>"$windows"
      printf 'DONE target=%s clients=%s run=%s/%s\n' "$service" "$count" "$run" "$repetitions"
    done
  done
done

printf 'memory sweep artifacts: %s\n' "$output"
