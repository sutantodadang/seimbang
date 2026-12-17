# Performance roadmap verification record

Verification of the performance work on branch `perf/proxy-scaling-roadmap` (PR #12). This record separates checks run on the available Windows/Docker Desktop host from checks that require native multi-host, ARM64, or long-duration infrastructure.

## Environment

- Source revision: branch `perf/proxy-scaling-roadmap` at the PR head commit.
- Zig: `0.17.1`.
- Host: Windows PowerShell/Docker Desktop Linux container; 12 logical CPUs exposed to Docker; no native ARM64 or second Linux host available.
- Linux test container: `debian:bookworm-slim` with Python 3.11 and `tests/interop-requirements.txt`.
- Kubernetes conformance environment: local kind cluster (`kindest/node:v1.32.2`), Gateway API Standard CRDs from the pinned `v1.6.0` checkout in `zig-out/release/gateway-api`, Helm chart `charts/seimbang` deployed with locally built current-branch images.

## Checks run

| Check | Command | Result |
| --- | --- | --- |
| Unit tests | `zig build test` | Pass |
| Windows compile/black-box wiring | `zig build test-proxy` | Pass (runtime networking cases skipped on Windows as documented) |
| Linux static builds | `zig build -Dtarget=x86_64-linux-musl -Doptimize=ReleaseSafe` | Pass |
| ARM64 static build | `zig build -Dtarget=aarch64-linux-musl -Doptimize=ReleaseSafe` | Pass (compile evidence, not native execution) |
| io_uring Linux build | `zig build -Dlinux-reactor=io_uring -Dtarget=x86_64-linux-musl -Doptimize=ReleaseSafe` | Pass |
| Empty/truncated/wrong status/payload/missed/saturated/protocol fixtures | `python3 tests/bench_reports.py` | 11/11 pass |
| gRPC pacing vs delayed reply metrics | `python3 tests/bench_grpc_load.py` | Pass |
| TLS 1.2/1.3, SNI, invalid render/reload, in-flight rotation, deadline | `bash tests/tls_interop.sh zig-out/bin/seimbang` | Pass |
| HTTP/2 interop and GOAWAY client drain | `python3 tests/http2_interop.py zig-out/bin/seimbang` | Pass |
| gRPC TLS/h2c all RPC shapes, cancellation, deadlines, health | `python3 tests/grpc_interop.py zig-out/bin/seimbang` | Pass |
| Shared HTTP/2 origin reuse, GOAWAY, disconnect recovery | `python3 tests/h2_reuse.py zig-out/bin/seimbang` | Pass |
| Mixed-interval concurrent health probes and generation isolation | `python3 tests/health_probe.py zig-out/bin/seimbang` | Pass |
| Managed apply, stale/duplicate generation, TLS activation | `python3 tests/managed_apply.py zig-out/bin/seimbang` | Pass |
| Controller Kubernetes integration | `python3 tests/kube_controller_integration.py zig-out/bin/seimbang zig-out/bin/seimbang-controller` | Pass |
| Short mixed-protocol soak (20s, 1 churn cycle) | `python3 tests/soak_release.py --proxy zig-out/bin/seimbang --duration 20 --churn-interval 10 --sample-interval 5` | Pass: 80 HTTPS, 80 gRPC h2c, 80 gRPC TLS, 80 bidi, 40 primary HTTP, 40 churn HTTP; 1 reload; peak RSS 6,776 KiB; FDs 18 peak / 14 recovered; 2 threads; clean shutdown |
| Gateway API v1.6.0 conformance (current branch) | `go test -count=1 -timeout=20m . -run TestConformance -args '-conformance-options-file=.../seimbang-conformance-options-perf.yaml'` in `zig-out/release/gateway-api/conformance` | Pass in 133.9s: GATEWAY-HTTP 37/37, GATEWAY-GRPC 15/15, 0 failed/skipped |
| Container smoke / chart render | Historical CI checks; targeted chart/container jobs run in PR CI | PR CI status recorded on GitHub |

## Gateway API conformance

Current-branch report path:

`zig-out/release/seimbang-conformance-v1.6.0-perf-check.yaml`

Result: **success** (`gatewayAPIVersion: v1.6.0`, `mode: default`):

- `GATEWAY-HTTP`: 37 passed, 0 failed, 0 skipped.
- `GATEWAY-GRPC`: 15 passed, 0 failed, 0 skipped.

Setup details: kind cluster `perf-check` with one control-plane and one worker node using local current-branch images (`seimbang:perf-check`, `seimbang-controller:perf-check`), chart installed with HTTP and HTTPS listeners, loopback `127.0.0.1`–`127.0.0.6` port-forwarded on ports 80 and 443 to the Gateway Service. The controller applied generations through 72 during the run and the proxy and controller pods remained running with zero restarts. This supersedes the historical conformance evidence for the current branch; the cluster was deleted after recording the report.

## Not completed on this host (external prerequisites)

The following completion-checklist items require infrastructure not available in this workspace and are not claimed as met:

- **Native multi-host competitive benchmarks (AMD64 and ARM64):** requires separate native Linux hosts for generator, proxy, and origin, pinned HAProxy/NGINX/Traefik/Caddy/Envoy builds, and repeated paired runs. Docker Desktop shares the host and lacks native ARM64 hardware.
- **Per-metric scorecard targets on both architectures:** depends on the native benchmarks above; this workspace has compile evidence for ARM64 only.
- **24-hour and 72-hour mixed-protocol endurance soaks:** the short 20-second preflight passes, but the required multi-day runs were not executed here.
- **Multi-node Kubernetes fault recovery with current images:** current-branch integration covers controller/watch/Secret/route transitions on local kind; multi-node pod replacement and node-loss runs require a disposable multi-node cluster and current image digests.
- **Competitive Gateway API comparison across implementations:** requires separate cluster installations of Traefik, Envoy Gateway, and NGINX Gateway Fabric with matched resource accounting.

## Reproducible Linux suite

The Linux checks above were run from the repository root inside the Debian container with the pinned Python requirements:

```sh
python3 tests/bench_reports.py
python3 tests/bench_grpc_load.py
bash tests/tls_interop.sh zig-out/bin/seimbang
python3 tests/http2_interop.py zig-out/bin/seimbang
python3 tests/grpc_interop.py zig-out/bin/seimbang
python3 tests/h2_reuse.py zig-out/bin/seimbang
python3 tests/health_probe.py zig-out/bin/seimbang
python3 tests/managed_apply.py zig-out/bin/seimbang
python3 tests/kube_controller_integration.py zig-out/bin/seimbang zig-out/bin/seimbang-controller
python3 tests/soak_release.py --proxy zig-out/bin/seimbang --duration 20 --churn-interval 10 --sample-interval 5
```

The host also has `tests/tls_interop.sh` as a Bash script; line endings checked out on Windows may need `sed 's/\r$//' tests/tls_interop.sh | bash -s -- zig-out/bin/seimbang` or a Linux checkout with LF endings.
