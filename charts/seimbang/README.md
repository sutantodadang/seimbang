# Seimbang Helm chart

Chart deploys non-root `seimbang` and `seimbang-controller` containers in each Gateway Pod. It installs the Gateway API v1.6.0 Standard CRDs, GatewayClass, an HTTP Gateway, Service, probes, resource limits, disruption budget, ingress NetworkPolicy, and RBAC. GRPCRoute belongs to the Standard bundle in v1.6.0. Default one replica keeps status and snapshot reconciliation single-writer; do not scale until coordinated controller leadership and proxy snapshot fan-out are implemented.

```sh
helm install seimbang ./charts/seimbang --namespace seimbang-system --create-namespace
```

Service exposes HTTP on 80. Enable HTTPS only after creating a `kubernetes.io/tls` Secret:

```sh
helm upgrade seimbang ./charts/seimbang --namespace seimbang-system \
  --set gateway.https.enabled=true \
  --set gateway.https.certificateRef.name=public-cert
```

By default, controller may read TLS Secrets only in release namespace. Add every namespace that contains a referenced Secret to `controller.secretNamespaces`; create those namespaces before installing/upgrading the chart. Controller otherwise has no Secret list or watch permissions. Gateway API resources and Services are cluster-watched so routes can attach from other namespaces.

The chart owns the vendored v1.6.0 Gateway API CRDs on first install. Helm does not upgrade or delete CRDs. Before upgrading the Gateway API version, apply the new Standard bundle with server-side apply, then upgrade the chart. Uninstall leaves CRDs in place to avoid deleting cluster-wide APIs and user resources.

Admin port 9000 binds to loopback, has no Service, and NetworkPolicy permits it only from Seimbang Pods. Probe port 9001 serves only `/livez` and `/readyz` for kubelet checks. Public Service exposes only data-plane ports. Ensure cluster CNI enforces NetworkPolicy. `service.type=LoadBalancer` uses K3s ServiceLB on a fresh cluster; existing port 80/443 owners must be resolved before install.

## Build images

Build proxy and controller separately for amd64 and arm64:

```sh
docker buildx build --platform linux/amd64,linux/arm64 -f packaging/Containerfile -t ghcr.io/sutantodadang/seimbang:0.1.0 .
docker buildx build --platform linux/amd64,linux/arm64 -f packaging/Containerfile.controller -t ghcr.io/sutantodadang/seimbang-controller:0.1.0 .
```

Chart defaults are example image tags. Override both repositories and tags with release digests before production use.
