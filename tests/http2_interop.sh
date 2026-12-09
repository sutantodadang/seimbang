#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
proxy="$root/zig-out/bin/seimbang"
if [[ $# -eq 2 && $1 == --proxy ]]; then
  proxy="$2"
elif [[ $# -eq 1 ]]; then
  proxy="$1"
elif [[ $# -ne 0 ]]; then
  echo "usage: http2_interop.sh [--proxy] PROXY_BINARY" >&2
  exit 2
fi

exec python3 "$root/tests/http2_interop.py" --proxy "$proxy"
