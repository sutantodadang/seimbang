#!/usr/bin/env bash
# Release smoke: check, serve, proxy one request, admin readiness, reload, stop.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
proxy="${1:-$root/zig-out/bin/seimbang}"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

cat > "$tmp/origin.py" <<'PY'
import http.server, socketserver
class H(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        body = b"origin-a"
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def log_message(self, *a): pass
socketserver.TCPServer.allow_reuse_address = True
socketserver.TCPServer(("127.0.0.1", 18081), H).serve_forever()
PY
python3 "$tmp/origin.py" & origin_pid=$!
trap 'kill $origin_pid 2>/dev/null || true; rm -rf "$tmp"' EXIT

cat > "$tmp/config.json" <<'JSON'
{"schema_version":1,
 "listeners":[{"name":"web","address":"127.0.0.1:18080"}],
 "routes":[{"listener":"web","host":"localhost","path_prefix":"/","backends":[{"group":"origin"}]}],
 "backend_groups":[{"name":"origin","endpoints":["127.0.0.1:18081"]}],
 "admin":{"address":"127.0.0.1:18090"},
 "control":{"socket":"127.0.0.1:18091"}}
JSON

"$proxy" check --config "$tmp/config.json"
"$proxy" serve --config "$tmp/config.json" & proxy_pid=$!
trap 'kill $proxy_pid $origin_pid 2>/dev/null || true; rm -rf "$tmp"' EXIT
sleep 1

curl -fsS -H 'Host: localhost' http://127.0.0.1:18080/ | grep -q origin-a
curl -fsS http://127.0.0.1:18090/readyz | grep -q ready
metrics="$(curl -fsS http://127.0.0.1:18090/metrics)"
printf '%s\n' "$metrics" | grep -q seimbang_requests_total
if command -v promtool >/dev/null; then
  printf '%s\n' "$metrics" | promtool check metrics
else
  echo "promtool unavailable; metrics syntax check skipped" >&2
fi
"$proxy" status --socket 127.0.0.1:18091 | grep -q '"ok":true'
"$proxy" reload --socket 127.0.0.1:18091 | grep -q '"ok":true'
"$proxy" shutdown --socket 127.0.0.1:18091 >/dev/null
wait "$proxy_pid"
echo "release smoke passed: $proxy"
