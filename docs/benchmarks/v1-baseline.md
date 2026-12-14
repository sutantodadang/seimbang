# Linux loopback soak

The proxy, Python fixture origin, and load generator shared the same WSL2 host. The kernel was `6.6.87.2-microsoft-standard-WSL2` with 12 visible logical CPUs. The proxy used Zig 0.17.1 `ReleaseSafe` and the fixture ran on Python 3.14.4. Each run opened 16 HTTP/1.1 keep-alive client connections for 60 seconds and validated every 200 response and its 17-byte body.

| Proxy build | Requests | Requests/s | p99 upper bound | Errors | Idle RSS | Peak sampled RSS | Peak sampled FDs | Peak sampled threads | Proxy CPU time |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Before header batching and `TCP_NODELAY` | 10,756 | 179.3 | 96.3 ms | 0 | 3,968 KiB | 11,760 KiB | 34 | 19 | 2.20 s |
| With header batching and `TCP_NODELAY` | 141,726 | 2,362.1 | 18.1 ms | 0 | 3,840 KiB | 11,956 KiB | 36 | 19 | 19.56 s |
| Current Seimbang v1 ReleaseSafe preflight (2026-12-07, one run) | 160,383 | 2,673.1 | 13.1 ms | 0 | 1,920 KiB | 6,124 KiB | 39 | 1 | 16.08 s |
| Keep-alive idle-timeout fix, Docker Desktop container preflight (2026-12-07, one run) | 139,586 | 2,326.4 | 15.8 ms | 0 | 2,304 KiB | 6,632 KiB | 38 | 1 | 17.39 s |

All three runs exited through the control socket. The harness samples `/proc` about every five seconds and rounds latency buckets up to 0.1 ms.

```sh
zig build -Doptimize=ReleaseSafe
mkdir -p bench-out
bash tests/soak.sh --proxy zig-out/bin/seimbang --duration 60 | tee bench-out/loopback.jsonl
```

These are single-run, closed-loop HTTP/1.1 measurements on a shared host. Repeated fixed-offered-load comparison now covers selected HTTP/1.1, TLS, HTTP/2, and gRPC workloads. Expanded per-connection memory sweep now covers 1–64 clients; native multi-host benchmarking remains open because this host is a single Docker Desktop/WSL2 machine. Two-hour controlled soak is the local release gate.

## Matched fixed-rate proxy comparison

Three 30-second repetitions per workload after a five-second warmup. Targets shared one Docker network and identical nginx HTTP and gRPC origins. Each proxy had a 2 CPU / 512 MiB cap. The test client and gRPC origin shared a separate 2 CPU / 1 GiB container; nginx origin had 0.25 CPU / 128 MiB. Generator used h2load 1.64.0 and grpcio 1.81.0. Host: Docker Desktop/WSL2, kernel `6.6.87.2-microsoft-standard-WSL2`, AMD Ryzen 5 7500F, 12 visible logical CPUs. TLS used a self-signed RSA-2048 certificate; TLS 1.3 negotiated. Targets: Seimbang `rc-20261209-upgrade` (`sha256:0ae5be7461e35ed647c073e1aa7a249eb17d3ba32a1658299ac79ed24bccbf4e`), HAProxy 3.5.0-cf7df90, Traefik 3.8.1.

| Workload | Seimbang p50 / p99 ms | HAProxy p50 / p99 ms | Traefik p50 / p99 ms | Offered / completed rate | Errors |
| --- | ---: | ---: | ---: | ---: | ---: |
| HTTP/1.1 keep-alive | 1.653 / 3.774 | 1.438 / 3.114 | 1.685 / 3.765 | 100 req/s | 0 |
| TLS new connections, RSA-2048 | 81.095 / 171.731 | 7.700 / 11.261 | 6.645 / 15.717 | 25 handshakes/s | 0 |
| HTTP/2 shared connections | 0.893 / 1.702 | 0.865 / 1.882 | 0.635 / 1.885 | 100 req/s | 0 |
| gRPC unary over TLS | 1.694 / 2.756 | 1.081 / 1.897 | 1.293 / 2.223 | 100 offered; 98.94 ops/s | 0 |
| gRPC bidirectional over TLS | 319.996 / 320.566 | 319.996 / 320.520 | 319.996 / 320.538 | 100 offered; 98.91 messages/s | 0 |

Bidirectional gRPC latency is response interval, not RPC round-trip latency. All 45 measured runs passed without protocol errors. Coarse `docker stats` sampling every three seconds observed peak container memory / CPU of Seimbang 29.9 MiB / 22.6%, HAProxy 32.6 MiB / 8.8%, and Traefik 50.8 MiB / 10.2%. These figures include container and sampling noise, not isolated process RSS.

### Repeatable HTTP/1.1 matrix

The local/weekly matrix uses one shared Nginx 1.27.5 origin and containerized h2load 1.52.0. All clients send the same `localhost` authority; Docker Compose redirects the connection to each target. Host: WSL2 kernel `6.6.87.2-microsoft-standard-WSL2`, AMD Ryzen 5 7500F. Each proxy had 2 CPUs / 512 MiB; origin had 0.25 CPU / 128 MiB; generator had 1 CPU / 512 MiB. HTTP/1.1 keep-alive used 10 clients at 100 requests/s for three 30-second repetitions per target. Every run completed 3,000/3,000 requests with zero errors.

| Target | Median p50 across runs | Median p99 across runs | p99 range | Completed requests |
| --- | ---: | ---: | ---: | ---: |
| Seimbang ReleaseSafe | 1.860 ms | 4.955 ms | 4.777–6.131 ms | 9,000 |
| HAProxy 3.5.0 | 1.520 ms | 6.125 ms | 4.349–6.516 ms | 9,000 |
| Traefik 3.8.1 | 1.753 ms | 6.542 ms | 6.246–6.963 ms | 9,000 |

This one-host HTTP/1.1 run does not establish a general performance winner. It excludes TLS, HTTP/2, gRPC, and per-run CPU/RSS sampling; see the matched protocol runs and memory sweep above for those dimensions. Raw request logs, summaries, metadata, and generator output: `zig-out/release/bench-matrix-20261209-final/`. Reproduce with `bash scripts/bench/run-matrix.sh`; the weekly `benchmark` workflow uploads the same matrix as a 30-day artifact.

RSA TLS handshakes were Seimbang's outlier. One matched ECDSA P-256 TLS 1.3 run per target reduced Seimbang p99 to 20.773 ms; HAProxy measured 10.978 ms and Traefik 13.142 ms. ECDSA check outputs are in `zig-out/release/bench-ecdsa/`; RSA repeated outputs and raw timings are in `zig-out/release/bench-runs-20261209/`.

| TLS key profile | Seimbang p50 / p99 ms | HAProxy p50 / p99 ms | Traefik p50 / p99 ms | Rate / errors |
| --- | ---: | ---: | ---: | ---: |
| ECDSA P-256, one run | 13.010 / 20.773 | 8.428 / 10.978 | 6.860 / 13.142 | 25 handshakes/s; 0 each |

Memory sweep used HTTP/1.1 keep-alive at fixed aggregate 100 req/s and 10, 20, 25, or 50 client connections. Container memory is approximate and sampled every three seconds; CPU is Docker's sampled container percentage.

| Target | Clients | Peak container memory | Peak CPU | p99 ms | Errors |
| --- | ---: | ---: | ---: | ---: | ---: |
| Seimbang | 10 | 10.3 MiB | 2.6% | 4.860 | 0 |
| Seimbang | 20 | 10.7 MiB | 3.2% | 8.067 | 0 |
| Seimbang | 25 | 10.9 MiB | 3.2% | 8.242 | 0 |
| Seimbang | 50 | 18.0 MiB | 4.2% | 49.754 | 0 |
| HAProxy | 10 | 29.4 MiB | 1.9% | 5.439 | 0 |
| HAProxy | 20 | 29.4 MiB | 2.7% | 4.768 | 0 |
| HAProxy | 25 | 29.5 MiB | 1.9% | 6.511 | 0 |
| HAProxy | 50 | 29.7 MiB | 1.5% | 11.171 | 0 |
| Traefik | 10 | 25.1 MiB | 2.8% | 3.646 | 0 |
| Traefik | 20 | 28.8 MiB | 2.0% | 5.620 | 0 |
| Traefik | 25 | 31.3 MiB | 2.6% | 7.052 | 0 |
| Traefik | 50 | 32.7 MiB | 1.8% | 17.456 | 0 |

Raw sweep artifacts: `zig-out/release/bench-memory-sweep-20261209/`.

### Expanded per-connection sweep (2026-12-10)

The repeatable `scripts/bench/run-memory-sweep.sh` runner warmed each target
for five seconds, then ran two 10-second HTTP/1.1 keep-alive repetitions at a
requested aggregate 320 requests/s for 1, 2, 4, 5, 8, 10, 16, 20, 32, 40, and
64 clients. Seimbang was built from this checkout as Linux musl ReleaseSafe;
HAProxy 3.5.0 and Traefik 3.8.1 used the same Nginx origin. Each target had a
2 CPU / 512 MiB cap; the origin had 0.25 CPU / 128 MiB and the generator 1 CPU
/ 512 MiB. Docker stats were sampled about once per second. Peak memory below is
container memory, not process RSS. Completed rate is measured from successful
requests; a few runs fell short of the requested rate while still reporting no
failed responses. p50/p99 are medians across the two runs.

| Target | Clients | Peak container MiB | Peak CPU | Completed req/s | p50 ms | p99 ms | Errors |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Seimbang | 1 | 1.6 | 14.4% | 317.1 | 0.420 | 7.500 | 0 |
| Seimbang | 2 | 1.7 | 15.3% | 319.9 | 0.845 | 17.502 | 0 |
| Seimbang | 4 | 2.3 | 10.7% | 320.0 | 1.619 | 21.276 | 0 |
| Seimbang | 5 | 2.6 | 9.7% | 320.2 | 1.999 | 30.421 | 0 |
| Seimbang | 8 | 3.4 | 5.5% | 320.0 | 2.200 | 19.593 | 0 |
| Seimbang | 10 | 4.3 | 10.1% | 320.1 | 3.174 | 32.950 | 0 |
| Seimbang | 16 | 6.6 | 14.8% | 320.0 | 5.064 | 28.062 | 0 |
| Seimbang | 20 | 8.7 | 26.1% | 320.0 | 7.510 | 62.498 | 0 |
| Seimbang | 32 | 13.9 | 19.6% | 320.0 | 13.185 | 121.910 | 0 |
| Seimbang | 40 | 21.2 | 17.1% | 320.0 | 15.721 | 201.368 | 0 |
| Seimbang | 64 | 23.8 | 23.8% | 320.0 | 30.398 | 255.701 | 0 |
| HAProxy | 1 | 25.4 | 11.7% | 319.9 | 0.404 | 4.179 | 0 |
| HAProxy | 2 | 26.2 | 9.8% | 320.1 | 0.744 | 11.255 | 0 |
| HAProxy | 4 | 25.7 | 16.6% | 320.0 | 1.704 | 28.275 | 0 |
| HAProxy | 5 | 27.0 | 13.3% | 320.2 | 1.948 | 33.755 | 0 |
| HAProxy | 8 | 25.8 | 11.0% | 320.0 | 2.291 | 26.164 | 0 |
| HAProxy | 10 | 26.1 | 8.4% | 308.1 | 2.591 | 51.519 | 0 |
| HAProxy | 16 | 26.3 | 10.1% | 320.8 | 3.877 | 61.697 | 0 |
| HAProxy | 20 | 26.3 | 13.6% | 321.0 | 5.799 | 140.931 | 0 |
| HAProxy | 32 | 26.9 | 16.3% | 323.2 | 10.856 | 317.447 | 0 |
| HAProxy | 40 | 26.2 | 28.4% | 320.0 | 12.407 | 333.630 | 0 |
| HAProxy | 64 | 26.4 | 13.4% | 323.2 | 19.416 | 373.676 | 0 |
| Traefik | 1 | 30.7 | 27.4% | 319.9 | 0.589 | 4.607 | 0 |
| Traefik | 2 | 31.1 | 18.4% | 300.6 | 0.938 | 22.520 | 0 |
| Traefik | 4 | 32.1 | 14.8% | 320.0 | 1.603 | 24.773 | 0 |
| Traefik | 5 | 32.4 | 14.8% | 320.0 | 2.194 | 40.935 | 0 |
| Traefik | 8 | 33.5 | 13.2% | 320.4 | 2.542 | 71.026 | 0 |
| Traefik | 10 | 34.0 | 17.5% | 320.5 | 3.499 | 99.374 | 0 |
| Traefik | 16 | 36.6 | 13.6% | 320.0 | 5.643 | 113.929 | 0 |
| Traefik | 20 | 37.7 | 9.7% | 321.0 | 6.965 | 137.647 | 0 |
| Traefik | 32 | 42.1 | 7.7% | 320.0 | 7.611 | 68.356 | 0 |
| Traefik | 40 | 44.4 | 10.1% | 320.0 | 7.612 | 51.521 | 0 |
| Traefik | 64 | 88.2 | 8.6% | 320.0 | 14.152 | 116.636 | 0 |

Reproduce with `bash scripts/bench/run-memory-sweep.sh`; summarize with
`python3 scripts/bench/summarize-memory-sweep.py --artifacts <output-dir>`.
Raw request logs, run metadata, generator output, windows, and sampled stats:
`zig-out/release/bench-memory-sweep-20261210-full/`; generated table:
`summary.csv`. This is a single-host Docker Desktop result, not a general
performance ranking. Other required dimensions remain covered by the repeated
protocol matrix above.

A 100-client HTTP/1.1 probe synchronized first requests and exceeded Seimbang's default 64-open-upstream-per-group limit. Fixed-rate baseline uses 10 HTTP clients at same aggregate 100 req/s to avoid that artificial burst. Keep limit probe separate from steady-state comparison.

## Initial v1 regression budgets

These are provisional local regression limits, tied to the measured WSL2/Docker Desktop profile above and the chart's 2 CPU / 512 MiB proxy limit. They are not production SLOs or cross-host performance claims. Compare runs on the same host, tool versions, protocol settings, and offered load; investigate any threshold breach before publishing a performance claim.

| Profile | Acceptance budget | Measured baseline |
| --- | --- | --- |
| HTTP/1.1 keep-alive, 10 clients, 100 req/s, 3 x 30s | Zero errors; each run p99 <= 8 ms | 3,000/3,000 requests each run; max p99 6.131 ms |
| HTTP/2 shared connections, 100 req/s, 3 x 30s | Zero errors; median p99 <= 3 ms | 100 req/s; median p99 1.702 ms |
| TLS 1.3 new connections, RSA-2048, 25 handshakes/s, 3 x 30s | Zero errors; median p99 <= 250 ms | 25/s; median p99 171.731 ms |
| gRPC unary over TLS, 100 offered ops/s, 3 x 30s | Zero RPC errors; >= 95 completed ops/s; median p99 <= 4 ms | 98.94 completed ops/s; median p99 2.756 ms |
| gRPC bidi stream, 100 offered messages/s, 3 x 30s | Zero RPC errors; >= 95 completed messages/s; response-interval p99 <= 350 ms | 98.91 messages/s; response interval p99 320.566 ms (not RPC round-trip latency) |
| HTTP/1.1 stress, 64 clients, 320 req/s, 2 x 10s | Zero errors; >= 300 completed req/s; p99 <= 300 ms; peak container memory <= 32 MiB | 320 req/s; p99 255.701 ms; peak 23.8 MiB |
| Two-hour mixed-protocol soak, 4 requests/s per worker | Zero errors; clean shutdown; RSS <= 16 MiB; FDs <= 24; threads <= 4 | Zero errors; clean shutdown; RSS 9,404 KiB; 17 FDs; 2 threads |

These thresholds establish a repeatable first release gate with margin over observed results. Keep measurement settings pinned and review budget after repeated runs on a dedicated Linux host; do not generalize WSL2 measurements to other hardware.

## Kubernetes Gateway API conformance and footprint

The Linux/amd64 release candidate passed upstream Gateway API Standard v1.6.0 conformance on Kubernetes v1.32.5 in kind, with `kindest/node:v1.32.5`: `GATEWAY-HTTP` 37 passed / 0 failed / 0 skipped and `GATEWAY-GRPC` 15 passed / 0 failed / 0 skipped. Both updated candidates (`rc-memfix` and `rc-watchmemfix`) passed both profiles with the same counts. The [final ConformanceReport](https://github.com/sutantodadang/seimbang/releases/download/v0.1.0/seimbang-conformance-v1.6.0-rc-watchmemfix-20261209.yaml) is from pre-publication candidate `0.1.0-rc-watchmemfix`; the v0.1.0 image digests below identify the later published rebuild. The Windows host runner required port-forwarding loopback addresses 127.0.0.1 through 127.0.0.6 to the Gateway Service.

| K4 input | Version or digest |
| --- | --- |
| Gateway API Standard CRD bundle | v1.6.0 · SHA-256 `a557172e8348f758479e9ee4000bbbb4b4aa48302a6b73461823ea5349bad56d` |
| kind node image | `kindest/node:v1.32.5` · `sha256:e3b2327e3a5ab8c76f5ece68936e4cafaa82edf58486b769727ab0b3b97a5b0d` |
| Luncur installer K3s image | `rancher/k3s:v1.32.5-k3s1` · `sha256:b75eac801bbc91b4584769c840f346683c7740d72f83e630088370f8e1eb2c8a` |

K4 resilience checks ran against that candidate and retained Gateway API profile:

| Check | Result |
| --- | --- |
| Rolling Deployment update, in-cluster Service probe | 375/375 HTTP requests succeeded |
| Isolated controller-container restart | Proxy stayed available; controller restart count 1, proxy restart count 0 |
| Config churn, 12 backend switches plus in-cluster request load | 300/300 HTTP requests succeeded; final route `Accepted`, `ResolvedRefs`, and `Programmed` True |
| CRI working-set sample during churn | Proxy 1.18 MB; controller 47.38 MB |
| `rc-watchmemfix` after no-skip conformance cleanup | Proxy 12.38 MB; controller 4.56 MB |

The sample above is a point-in-time CRI working set, not a peak. Chart requests are proxy 100m CPU / 128 MiB and controller 50m CPU / 64 MiB; limits are 2 / 1 CPU and 512 / 256 MiB. Later K4 controller samples reached 58.18 MB. The long-lived K3s controller reached 163,028,992 bytes RSS and was OOM-killed once (exit 137); before replacement, its restarted process was at 123 MiB. Code audit found all eight Kubernetes `get`/`patch` response slices were allocated by `Client.allocator` but released through the per-reconcile arena. Callers now release through the owning allocator. Built `seimbang-controller:memfix` from ReleaseSafe Linux/amd64; K3s rollout is healthy and sampled at 14 MiB after about 30 minutes. A sustained plateau is not yet proven; retain the 256 MiB limit and keep the memory gate open until long-running samples confirm stability.

The first allocator-ownership fix reduced K3s controller use well below its prior 163 MB peak, but `kubectl top` still reported memory rising from 16 to 33 MiB over 66 minutes. Audit found Kubernetes watch chunk and trailer lines also leaked through the long-lived allocator. That fix is deployed as `seimbang-controller:watchmemfix`; a two-hour K3s observation recorded 25 `kubectl top` samples over 120 minutes. Controller usage stayed within 0–2 MiB and proxy usage at 1 MiB; the `2/2` pod had zero restarts at completion. `kubectl top` rounds to whole MiB, so this confirms no visible growth at that resolution, not exact process RSS or a byte-level plateau. Keep the 256 MiB limit. At an earlier sample, Docker reported 909.6 MiB for the K4 control-plane node and 657.6 MiB for its worker. Those numbers include Kubernetes node components and conformance workloads; they are not Seimbang process RSS. This sample did not cover native ARM64 or multi-node Gateway failover; the separate multi-node pod-replacement test below covers one node loss.

### Multi-node Gateway pod replacement (2026-12-10)

A disposable k3d cluster ran K3s `v1.32.5+k3s1` with one server and one agent,
each memory-capped. A manual Helm install used the published chart digest and
proxy/controller image digests above, plus the two-replica and required pod
anti-affinity values generated by Luncur. Both `2/2` gateway Pods became Ready
on distinct nodes. GatewayClass was Accepted, Gateway Programmed, and the test
HTTPRoute was Accepted, ResolvedRefs, and Programmed. Deleting one gateway Pod
replaced it on the vacated node; an in-cluster probe sent 100 requests through
the Gateway Service and got 100 successful responses. This verifies chart
scheduling and one-pod recovery on two K3s nodes. It does not exercise full
`luncur up` on a multi-node host, external ServiceLB reachability, or node loss.

Seimbang v0.1.0 was republished on 2026-12-10 from main commit `bd910e6dd5bf3c6dd85d43e1284a471dee76d373`. Release workflow [48461768482](https://github.com/sutantodadang/seimbang/actions/runs/48461768482) completed `verify`, native ARM64 verification, and `publish`. Published immutable references:

| Artifact | Public digest |
| --- | --- |
| Proxy OCI index | `ghcr.io/sutantodadang/seimbang@sha256:8a8204bbe04bd3dfa9ad32eacdc600aea45f80758677721ecb99c59bfc967e3f` |
| Controller OCI index | `ghcr.io/sutantodadang/seimbang-controller@sha256:61d68bedc10d88d9a8753502ebae6f914fc7652c9c7545eae1ec0194505550ec` |
| Helm chart | `oci://ghcr.io/sutantodadang/charts/seimbang@sha256:2a16365da0ba48d80f65d1f1129e5c1745bfb724ec5f332cb1bc2e1c3a539711` |

The [GitHub Release](https://github.com/sutantodadang/seimbang/releases/tag/v0.1.0) contains Linux amd64/arm64 proxy and controller binaries, chart archive, checksums, and `image-digests.txt`. Public GHCR manifest pulls returned HTTP 200 with matching proxy and controller digests; Helm pulled the chart by digest. Luncur Seimbang integration merged in PR #122 at `8e40420`; the fresh-install default is proposed separately in draft PR #123 and remains gated on live ACME and DNS-01/wildcard verification.

## Reactor and mixed-protocol soak

The reactor regression runs 32 keep-alive clients and caps the observed proxy OS thread count at eight. The mixed-protocol preflight runs HTTPS, unary gRPC over TLS and h2c, and a bidirectional RPC. It alternates origin groups and served certificates, rejects invalid reloads, verifies a new handshake selects the rotated certificate, and exercises incomplete handshakes and disconnects. It samples RSS, descriptors, threads, and request counts and requires a clean shutdown.

```sh
python -m pip install -r tests/interop-requirements.txt
bash tests/soak.sh --proxy zig-out/bin/seimbang --clients 32 --duration 6 --max-threads 8
python tests/soak_release.py --proxy zig-out/bin/seimbang --duration 7200
```

The two-hour run defaults to four requests per second per unary or HTTP worker, messages every quarter-second on the bidirectional stream, and endpoint/certificate churn every five minutes. Its JSON lines include a `passed` event only after the full duration, resource checks, descriptor recovery, and clean shutdown. Longer 24-hour endurance runs remain optional for a dedicated runner.

Earlier 24-hour candidate runs stopped after 8,328 and 17,847 seconds; the latter ended on an unexpected HTTP 408. Neither is a pass. A 90-second mixed-protocol preflight passed with actual HTTP backend changes, TLS certificate rotation, rejected reloads, slow headers, HTTPS, gRPC TLS/h2c, bidi streaming, and clean shutdown. The next 24-hour run used the HTTP Upgrade fix build and exceeded the new two-hour threshold, but was stopped by operator SIGINT after the duration change and has no `passed` event; its 10,888-second log is retained as preflight evidence only. The first two-hour attempt was also stopped at 13 minutes when the goal was paused. The final `rc-20261209-memfix` soak passed 7,200 seconds on 2026-12-09. It completed 28,690 HTTPS, 28,429 h2c gRPC, 28,428 TLS gRPC, 28,736 bidi messages, and 23 churn/reload cycles with no errors; peak proxy RSS was 9,404 KiB, peak FDs 17, thread count 2, and shutdown clean. Full JSONL: `zig-out/release/soak-2h-rc-20261209-memfix.jsonl`.

On x86-64 musl `ReleaseSafe` in WSL2, the six-second reactor check observed one OS thread at 32 clients and completed 13,243 HTTP requests without errors. The 30-second mixed-protocol preflight completed 478 exchanges, three certificate and origin rotations, and three rejected reloads. Peak sampled RSS was 8,224 KiB and descriptor counts dropped from a peak of 16 to 11 after traffic stopped.
