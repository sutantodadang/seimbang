#!/usr/bin/env bash
set -euo pipefail

image="${1:-seimbang-controller:ci}"
user="$(docker image inspect --format '{{.Config.User}}' "$image")"
[[ "$user" == "65534:65534" ]]
docker run --rm "$image" --help 2>&1 | grep -q '^seimbang-controller '
echo "controller container smoke passed: $image"
