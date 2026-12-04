#!/usr/bin/env bash
# Reproducible load runs against a target. Requires a separate load generator.
#   scripts/bench/run.sh --target thebalancer --scenario http1-keepalive --output bench-out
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
mkdir -p "$output"
{
  echo "target=$target"
  echo "scenario=$scenario"
  echo "date=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "kernel=$(uname -a)"
  echo "zig=$(zig version)"
} > "$output/metadata.txt"

case "$scenario" in
  http1-keepalive)
    command -v wrk >/dev/null || { echo "wrk is required" >&2; exit 1; }
    wrk -t4 -c128 -d30s -H 'Host: localhost' --latency "http://127.0.0.1:8080/" \
      | tee "$output/generator.txt"
    ;;
  *)
    echo "scenario $scenario is not implemented by this v1 script" >&2
    exit 1
    ;;
esac
