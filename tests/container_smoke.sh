#!/usr/bin/env bash
set -euo pipefail

image="${1:-seimbang:ci}"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

cat > "$tmp/config.json" <<'JSON'
{"schema_version":1,"listeners":[{"name":"web","address":"127.0.0.1:8080"}],"routes":[{"listener":"web","host":"localhost","path_prefix":"/","backends":[{"group":"origin"}]}],"backend_groups":[{"name":"origin","protocol":"https","endpoints":["example.com:443"]}]}
JSON

user="$(docker image inspect --format '{{.Config.User}}' "$image")"
[[ "$user" == "65534:65534" ]]
docker run --rm --volume "$tmp:/etc/seimbang:ro" "$image" check --config /etc/seimbang/config.json
