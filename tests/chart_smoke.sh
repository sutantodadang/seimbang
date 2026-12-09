#!/usr/bin/env bash
set -euo pipefail

chart="$(dirname "$0")/../charts/seimbang"
helm lint "$chart"
default="$(helm template seimbang "$chart" --namespace seimbang-system)"
grep -q 'kind: GatewayClass' <<<"$default"
grep -q 'replicas: 1' <<<"$default"
grep -q 'kind: Gateway' <<<"$default"
grep -q 'checksum/config:' <<<"$default"
grep -q '"name":"public-http"' <<<"$default"
grep -Fq -- '- --gateway-addresses' <<<"$default"
grep -Fq -- '- "[]"' <<<"$default"
grep -q 'name: grpcroutes.gateway.networking.k8s.io' "$(dirname "$0")/../charts/seimbang/crds/standard-install.yaml"
grep -q 'automountServiceAccountToken: false' <<<"$default"
[[ "$(grep -c 'mountPath: /var/run/secrets/kubernetes.io/serviceaccount' <<<"$default")" -eq 1 ]]
! grep -q 'containerPort: 8443' <<<"$default"
grep -q '"admin": {"address":"127.0.0.1:9000"}' <<<"$default"
grep -q '"probe": {"address":"0.0.0.0:9001"}' <<<"$default"
grep -q 'httpGet: { path: /readyz, port: probe }' <<<"$default"

addressed="$(helm template seimbang "$chart" --namespace seimbang-system \
  --set-json 'gateway.addresses=[{"type":"IPAddress","value":"127.0.0.1"}]')"
grep -q 'value: 127.0.0.1' <<<"$addressed"

https="$(helm template seimbang "$chart" --namespace seimbang-system \
  --set gateway.https.enabled=true \
  --set gateway.https.certificateRef.name=web-cert \
  --set-json 'controller.secretNamespaces=["seimbang-system","apps"]')"
grep -q 'containerPort: 8443' <<<"$https"
grep -q '"name":"public-https"' <<<"$https"
grep -q 'port: 443, targetPort: https' <<<"$https"
grep -q 'namespace: "apps"' <<<"$https"

digested="$(helm template seimbang "$chart" --namespace seimbang-system \
  --set image.repository=registry.example/seimbang \
  --set image.digest=sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa \
  --set controllerImage.repository=registry.example/seimbang-controller \
  --set controllerImage.digest=sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb)"
grep -q 'image: "registry.example/seimbang@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"' <<<"$digested"
grep -q 'image: "registry.example/seimbang-controller@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"' <<<"$digested"
echo "Helm chart default, HTTPS, and digest-pinned renders passed"
