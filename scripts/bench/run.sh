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

duration="${BENCH_DURATION:-30}"
rate="${BENCH_RATE:-100}"
clients="${BENCH_CLIENTS:-10}"
tls_handshakes="${BENCH_TLS_HANDSHAKES:-25}"
host_header="${BENCH_HOST_HEADER:-localhost}"
connect_target="${BENCH_CONNECT_TO:-}"
[[ "$duration" =~ ^[1-9][0-9]*$ && "$rate" =~ ^[1-9][0-9]*$ && "$clients" =~ ^[1-9][0-9]*$ && "$tls_handshakes" =~ ^[1-9][0-9]*$ ]] || {
  echo "duration and rates must be positive integers" >&2
  exit 2
}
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
  echo "cpu=$(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2- | xargs)"
  echo "cpu_limit=${BENCH_CPU_LIMIT:-unknown}"
  echo "memory_limit=${BENCH_MEMORY_LIMIT:-unknown}"
  echo "client_cpu_limit=${BENCH_CLIENT_CPU_LIMIT:-unknown}"
  echo "client_memory_limit=${BENCH_CLIENT_MEMORY_LIMIT:-unknown}"
  echo "duration_s=$duration"
  echo "offered_rate=$rate"
  echo "clients=$clients"
  echo "tls_handshakes_per_s=$tls_handshakes"
  echo "tls_cert_profile=${BENCH_CERT_PROFILE:-unspecified}"
  echo "timeouts=h2load_inactivity_10s;grpc_unary_3s;grpc_stream_duration_plus_10s"
} > "$output/metadata.txt"

summarize_h2load() {
  python3 - "$output/requests.tsv" <<'PY'
import json, math, sys
rows = [line.rstrip().split("\t") for line in open(sys.argv[1]) if line.strip()]
latencies = sorted(int(row[2]) / 1000 for row in rows if len(row) >= 3 and row[1].isdigit() and 200 <= int(row[1]) < 400)
def percentile(fraction):
    return round(latencies[min(len(latencies) - 1, math.ceil(len(latencies) * fraction) - 1)], 3) if latencies else None
print(json.dumps({"successful": len(latencies), "failed": len(rows) - len(latencies), "p50_ms": percentile(.50), "p99_ms": percentile(.99)}))
if len(latencies) != len(rows):
    sys.exit(1)
PY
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
    summarize_h2load | tee "$output/summary.json"
    ;;
  tls-new-connections)
    command -v h2load >/dev/null || { echo "h2load is required" >&2; exit 1; }
    connections=$((tls_handshakes * duration))
    : > "$output/requests.tsv"
    h2load --h1 -N 10 -n "$connections" -c "$connections" -r "$tls_handshakes" --rate-period 1s \
      --log-file "$output/requests.tsv" "${connect_args[@]}" "${host_args[@]}" "$url" | tee "$output/generator.txt"
    summarize_h2load | tee "$output/summary.json"
    ;;
  http2-shared)
    command -v h2load >/dev/null || { echo "h2load is required" >&2; exit 1; }
    : > "$output/requests.tsv"
    h2load -D "${duration}s" -N 10 -c "$clients" -m 100 --rps "$rps_per_client" \
      --log-file "$output/requests.tsv" "${connect_args[@]}" "${host_args[@]}" "$url" | tee "$output/generator.txt"
    summarize_h2load | tee "$output/summary.json"
    ;;
  grpc-unary|grpc-streaming)
    [[ -n "${GRPC_TARGET:-}" ]] || { echo "GRPC_TARGET must name running gRPC listener" >&2; exit 2; }
    args=(--target "$GRPC_TARGET" --mode "${scenario#grpc-}" --duration "$duration" --concurrency 32 --rate "$rate")
    [[ "${GRPC_TLS:-false}" != true && -z "${GRPC_CA_FILE:-}" ]] || args+=(--tls)
    [[ -z "${GRPC_CA_FILE:-}" ]] || args+=(--ca-file "$GRPC_CA_FILE")
    python3 scripts/bench/grpc_load.py "${args[@]}" | tee "$output/generator.json"
    python3 - "$output/generator.json" <<'PY'
import json, sys
result = json.load(open(sys.argv[1]))
if result["errors"]:
    raise SystemExit(f"gRPC benchmark had {result['errors']} errors")
PY
    ;;
  *) echo "unsupported scenario $scenario" >&2; exit 2 ;;
esac
