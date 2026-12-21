#!/usr/bin/env bash
set -euo pipefail

tag="${1:?expected a release tag such as v1.2.3}"
destination="${2:?expected an output directory}"
if [[ ! "$tag" =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ || ${#tag} -gt 128 ]]; then
  echo "Invalid release tag: $tag" >&2
  exit 1
fi
version="${tag#v}"
chart="$(dirname "$0")/../charts/seimbang"
stage="$(mktemp -d)"
trap 'rm -rf "$stage"' EXIT
cp -R "$chart" "$stage/seimbang"

# Helm overrides chart metadata, but image tags are separate values.
awk -v tag="$tag" '
  /^[^[:space:]]/ { section = $1 }
  (section == "image:" || section == "controllerImage:") && /^  tag:/ {
    printf "  tag: \"%s\"\n", tag
    next
  }
  { print }
' "$chart/values.yaml" > "$stage/seimbang/values.yaml"

helm package "$stage/seimbang" --version "$version" --app-version "$version" --destination "$stage"
archive="$stage/seimbang-$version.tgz"
metadata="$(helm show chart "$archive")"
rendered="$(helm template seimbang "$archive")"
for field in version appVersion; do
  grep -Fxq "$field: $version" <<<"$metadata" || { echo "Unexpected $field in $archive" >&2; exit 1; }
done
for image in seimbang seimbang-controller; do
  grep -Fq "image: \"ghcr.io/sutantodadang/$image:$tag\"" <<<"$rendered" || {
    echo "Expected $image:$tag in rendered release chart" >&2
    exit 1
  }
done
mkdir -p "$destination"
mv "$archive" "$destination/"
