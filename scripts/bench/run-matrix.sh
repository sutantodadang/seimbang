#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
compose_file="$root/scripts/bench/compose.yaml"
output="$root/bench-out/periodic-$(date -u +%Y%m%dT%H%M%SZ)"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --output) output="$2"; shift 2 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done
duration="${BENCH_DURATION:-30}"
repetitions="${BENCH_REPETITIONS:-3}"
[[ "$duration" =~ ^[1-9][0-9]*$ && "$repetitions" =~ ^[1-9][0-9]*$ ]] || {
  echo "BENCH_DURATION and BENCH_REPETITIONS must be positive integers" >&2
  exit 2
}
command -v docker >/dev/null || { echo "docker is required" >&2; exit 1; }

project="seimbang-bench-${RANDOM}-${$}"
compose=(docker compose --project-name "$project" --file "$compose_file")
cleanup() { "${compose[@]}" down --volumes --remove-orphans; }
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
mkdir -p "$output"
output="$(cd "$output" && pwd)"
if command -v cygpath >/dev/null; then
  export BENCH_OUTPUT="$(cygpath -am "$output")"
else
  export BENCH_OUTPUT="$output"
fi
"${compose[@]}" build bench-client
"${compose[@]}" up --detach --build

target_url() {
  printf 'http://localhost:8080/'
}

for service in seimbang haproxy traefik; do
  url="$(target_url "$service")"
  case "$service" in
    seimbang) version="Seimbang local ReleaseSafe" ;;
    haproxy) version="HAProxy 3.5.0" ;;
    traefik) version="Traefik 3.8.1" ;;
  esac
  target_key="$(tr '[:lower:]-' '[:upper:]_' <<<"$service")_URL"
  MSYS2_ARG_CONV_EXCL='/workspace;/results' "${compose[@]}" run --rm --no-deps \
    --env "BENCH_CONNECT_TO=$service:8080" bench-client \
    -lc 'for attempt in {1..50}; do curl --fail --silent --show-error --max-time 2 --connect-to "localhost:8080:$1" "$2" -o /dev/null; done' \
    bash "$service:8080" "$url"
  for ((run = 1; run <= repetitions; run++)); do
    MSYS2_ARG_CONV_EXCL='/workspace;/results' "${compose[@]}" run --rm --no-deps \
      --env "$target_key=$url" --env "TARGET_VERSION=$version" \
      --env BENCH_HOST_HEADER=none --env "BENCH_CONNECT_TO=$service:8080" \
      --env TARGET_CPU_LIMIT=2 --env TARGET_MEMORY_LIMIT=512Mi \
      --env BENCH_CPU_LIMIT=2 --env BENCH_MEMORY_LIMIT=512Mi \
      --env BENCH_CLIENT_CPU_LIMIT=1 --env BENCH_CLIENT_MEMORY_LIMIT=512Mi \
      --env BENCH_ZIG_VERSION=0.17.1 --env "BENCH_DURATION=$duration" \
      --env BENCH_RATE=100 --env BENCH_CLIENTS=10 bench-client \
      /workspace/scripts/bench/run.sh --target "$service" --scenario http1-keepalive \
      --output "/results/$service/http1-keepalive/run-$run"
  done
done
python3 "$root/scripts/bench/report.py" --artifacts "$output" --output "$output/report"
printf 'benchmark artifacts: %s\n' "$output"
