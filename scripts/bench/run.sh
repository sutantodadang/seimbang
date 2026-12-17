#!/usr/bin/env bash
# Run one fixed-rate benchmark scenario against an already-running target.
set -euo pipefail

target=""
scenario=""
output=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --target) target="$2"; shift 2 ;;
    --scenario) scenario="$2"; shift 2 ;;
    --output) output="$2"; shift 2 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done
[[ -n "$target" && -n "$scenario" && -n "$output" ]] || {
  echo "usage: $0 --target NAME --scenario NAME --output DIR" >&2
  exit 2
}
script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

duration="${BENCH_DURATION:-30}"
rate="${BENCH_RATE:-100}"
clients="${BENCH_CLIENTS:-10}"
tls_handshakes="${BENCH_TLS_HANDSHAKES:-25}"
tls_arrival="${BENCH_TLS_ARRIVAL:-burst}"
host_header="${BENCH_HOST_HEADER:-localhost}"
connect_target="${BENCH_CONNECT_TO:-}"
[[ "$duration" =~ ^[1-9][0-9]*$ && "$rate" =~ ^[1-9][0-9]*$ && "$clients" =~ ^[1-9][0-9]*$ && "$tls_handshakes" =~ ^[1-9][0-9]*$ ]] || {
  echo "duration and rates must be positive integers" >&2
  exit 2
}
case "$tls_arrival" in burst|smooth) ;; *) echo "BENCH_TLS_ARRIVAL must be burst or smooth" >&2; exit 2 ;; esac
target_key="$(tr '[:lower:]-' '[:upper:]_' <<<"$target")_URL"
url="${!target_key:-}"
[[ -n "$url" ]] || { echo "$target_key must name running target URL" >&2; exit 2; }
(( rate % clients == 0 )) || { echo "BENCH_RATE must be divisible by BENCH_CLIENTS" >&2; exit 2; }
rps_per_client=$((rate / clients))
mkdir -p "$output"
zig_version="$(zig version 2>/dev/null || echo "${BENCH_ZIG_VERSION:-unavailable}")"
h2load_version="$(h2load --version 2>/dev/null | head -n1 || echo unavailable)"
grpcio_version="$(python3 -c 'import grpc; print(grpc.__version__)' 2>/dev/null || echo unavailable)"
{
  echo "target=$target"
  echo "target_version=${TARGET_VERSION:-unknown}"
  echo "scenario=$scenario"
  echo "url=$url"
  echo "connect_to=${connect_target:-url-authority}"
  echo "date=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "kernel=$(uname -a)"
  echo "zig=$zig_version"
  echo "h2load=$h2load_version"
  echo "grpcio=$grpcio_version"
  echo "cpu=$(grep -m1 'model name' /proc/cpuinfo 2>/dev/null | cut -d: -f2- | xargs || echo unknown)"
  echo "cpu_limit=${BENCH_CPU_LIMIT:-unknown}"
  echo "memory_limit=${BENCH_MEMORY_LIMIT:-unknown}"
  echo "client_cpu_limit=${BENCH_CLIENT_CPU_LIMIT:-unknown}"
  echo "client_memory_limit=${BENCH_CLIENT_MEMORY_LIMIT:-unknown}"
  echo "profile=${BENCH_PROFILE:-default}"
  echo "duration_s=$duration"
  echo "offered_rate=$rate"
  echo "clients=$clients"
  echo "tls_handshakes_per_s=$tls_handshakes"
  echo "tls_cert_profile=${BENCH_CERT_PROFILE:-unspecified}"
  echo "tls_arrival=$tls_arrival"
  echo "timeouts=h2load_inactivity_10s;grpc_unary_3s;grpc_stream_duration_plus_10s"
} > "$output/metadata.txt"

summarize_h2load() {
  local expected="$1"
  local arrival="$2"
  local protocol_args=()
  if [[ -n "${BENCH_EXPECT_TLS_PROTOCOL:-}" ]]; then
    protocol_args=(--expected-tls-protocol "$BENCH_EXPECT_TLS_PROTOCOL")
  fi
  python3 "$script_dir/summarize_h2load.py" \
    --log "$output/requests.tsv" --generator "$output/generator.txt" \
    --scenario "$scenario" --expected-requests "$expected" --duration "$duration" \
    --arrival "$arrival" "${protocol_args[@]}" | tee "$output/summary.json"
}

gcd() {
  local a="$1" b="$2" t
  while (( b != 0 )); do t=$((a % b)); a=$b; b=$t; done
  echo "$a"
}

host_args=()
if [[ "$host_header" != none ]]; then
  host_args=(-H "Host: $host_header")
fi
connect_args=()
if [[ -n "$connect_target" ]]; then
  connect_args=(--connect-to "$connect_target")
fi

case "$scenario" in
  http1-keepalive)
    command -v h2load >/dev/null || { echo "h2load is required" >&2; exit 1; }
    : > "$output/requests.tsv"
    h2load --h1 -D "${duration}s" -N 10 -c "$clients" -m 1 --rps "$rps_per_client" \
      --log-file "$output/requests.tsv" "${connect_args[@]}" "${host_args[@]}" "$url" | tee "$output/generator.txt"
    summarize_h2load "$((rate * duration))" unknown
    ;;
  tls-new-connections)
    command -v h2load >/dev/null || { echo "h2load is required" >&2; exit 1; }
    connections=$((tls_handshakes * duration))
    : > "$output/requests.tsv"
    if [[ "$tls_arrival" == smooth ]]; then
      divisor="$(gcd 1000 "$tls_handshakes")"
      batch=$((tls_handshakes / divisor))
      period_ms=$((1000 / divisor))
      rate_args=(-r "$batch" --rate-period "${period_ms}ms")
    else
      rate_args=(-r "$tls_handshakes" --rate-period 1s)
    fi
    h2load --h1 -N 10 -n "$connections" -c "$connections" "${rate_args[@]}" \
      --log-file "$output/requests.tsv" "${connect_args[@]}" "${host_args[@]}" "$url" | tee "$output/generator.txt"
    summarize_h2load "$connections" "$tls_arrival"
    ;;
  http2-shared)
    command -v h2load >/dev/null || { echo "h2load is required" >&2; exit 1; }
    : > "$output/requests.tsv"
    h2load -D "${duration}s" -N 10 -c "$clients" -m 100 --rps "$rps_per_client" \
      --log-file "$output/requests.tsv" "${connect_args[@]}" "${host_args[@]}" "$url" | tee "$output/generator.txt"
    summarize_h2load "$((rate * duration))" unknown
    ;;
  grpc-unary|grpc-streaming)
    [[ -n "${GRPC_TARGET:-}" ]] || { echo "GRPC_TARGET must name running gRPC listener" >&2; exit 2; }
    args=(--target "$GRPC_TARGET" --mode "${scenario#grpc-}" --duration "$duration" --concurrency 32 --rate "$rate")
    [[ "${GRPC_TLS:-false}" != true && -z "${GRPC_CA_FILE:-}" ]] || args+=(--tls)
    [[ -z "${GRPC_CA_FILE:-}" ]] || args+=(--ca-file "$GRPC_CA_FILE")
    python3 "$script_dir/grpc_load.py" "${args[@]}" | tee "$output/generator.json"
    python3 - "$output/generator.json" "$rate" "$duration" <<'PY'
import json, sys
result = json.load(open(sys.argv[1]))
rate, duration = float(sys.argv[2]), float(sys.argv[3])
if result["errors"]:
    raise SystemExit(f"gRPC benchmark had {result['errors']} errors")
if result["completed"] < rate * duration * 0.95:
    raise SystemExit(f"gRPC benchmark completed only {result['completed']} of {rate * duration:g} offered operations")
PY
    ;;
  *) echo "unsupported scenario $scenario" >&2; exit 2 ;;
esac
