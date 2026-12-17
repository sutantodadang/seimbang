# Matched protocol benchmarks

`run.sh` drives one already-running target. Point each implementation at the
same workload with environment variables named `<TARGET>_URL`, for example
`SEIMBANG_URL=http://127.0.0.1:8080/`. The target must be configured against an
equivalent origin and route. Run each target and scenario into its own output
directory; metadata and raw generator output stay together.

```sh
SEIMBANG_URL=http://127.0.0.1:8080/ \
  scripts/bench/run.sh --target seimbang --scenario http1-keepalive --output bench-out/seimbang/http1
HAPROXY_URL=http://127.0.0.1:8080/ \
  scripts/bench/run.sh --target haproxy --scenario http1-keepalive --output bench-out/haproxy/http1
TRAEFIK_URL=http://127.0.0.1:8080/ \
  scripts/bench/run.sh --target traefik --scenario http1-keepalive --output bench-out/traefik/http1
```

Supported scenarios:

| Scenario | Generator | Requirements |
| --- | --- | --- |
| `http1-keepalive` | h2load, fixed-rate HTTP/1.1, 10 clients | `h2load`; route Host must accept `localhost` |
| `tls-new-connections` | h2load, fixed TLS connection rate | HTTPS URL and `h2load` |
| `http2-shared` | h2load, fixed-rate HTTP/2, up to 100 streams/connection | HTTPS URL and `h2load` |
| `grpc-unary` | grpcio generic client, 32 workers, fixed offered RPC rate | `GRPC_TARGET=host:port`; service `e2e.Echo/Unary` |
| `grpc-streaming` | grpcio bidi client, 32 streams, fixed offered message rate | `GRPC_TARGET=host:port`; service `e2e.Echo/Duplex` |

Defaults: 100 requests/RPC messages per second for 30 seconds over 10 clients; 25 new TLS
connections per second. Set `BENCH_RATE`, `BENCH_DURATION`, and `BENCH_CLIENTS`
for HTTP and gRPC scenarios; `BENCH_RATE` must divide evenly by
`BENCH_CLIENTS`. Set `BENCH_TLS_HANDSHAKES` to change new-connection load.
h2load scenarios write per-request `requests.tsv`, raw output, and
`summary.json` with success/failure counts and p50/p99. Metadata includes tool
versions, kernel, CPU model, target version, and supplied target/client CPU and
memory limits (`TARGET_VERSION`, `BENCH_CPU_LIMIT`, `BENCH_MEMORY_LIMIT`,
`BENCH_CLIENT_CPU_LIMIT`, `BENCH_CLIENT_MEMORY_LIMIT`). Set
`BENCH_CERT_PROFILE` to record TLS certificate key type and size.

Set `BENCH_CONNECT_TO=service:port` when connection target differs from URI
authority; this preserves identical Host/authority values across targets.

Set `GRPC_TLS=true` for TLS using system roots or `GRPC_CA_FILE=/path/to/ca.pem`
for a private CA. Install pinned Python requirements from
`tests/interop-requirements.txt`. `grpc_load.py` reports completed operations,
errors, operations per second, mean, p50, and p99 latency. Streaming latency
measures response intervals; unary latency measures each RPC round trip.
`round_trip_ms_*` reports the send-to-response time so delayed origins are
distinguished from deliberate pacing.

`summarize_h2load.py` validates raw h2load logs and generator output before
writing `summary.json`. It rejects empty or truncated logs, non-2xx/3xx statuses,
wrong response payload sizes, missed arrivals, missing or wrong application
protocols, and saturated generators. Set `BENCH_TLS_ARRIVAL=smooth` to distribute
new TLS connections across fractional periods instead of whole-second bursts;
the metadata records the selected arrival mode. Set `BENCH_PROFILE` to label
default and tuned configurations separately.

`report.py --artifacts DIR --output DIR` collects run artifacts into versioned
`report.json`, `report.csv`, and `report.md` files grouped by target, scenario,
profile, and resource limits. `tests/bench_reports.py` exercises valid and
invalid fixture cases without a running proxy or origin.

Keep load generator and origin resources separate from proxy resources for
release comparisons. Record CPU affinity, memory limit, kernel, proxy versions,
and offered load with every repeated run. This helper runs one scenario; it does
not start or configure HAProxy, Traefik, Kubernetes, or the origin for you.

## Per-connection memory sweep

`run-memory-sweep.sh` starts an isolated Compose project and measures
HTTP/1.1 keep-alive concurrency from 1 through 64 clients for Seimbang,
HAProxy, and Traefik. It warms each target, runs two 10-second repetitions at
320 offered requests/s, and samples target CPU and container memory once per
second. Each run keeps its generator output, raw request log, metadata, and
summary JSON. The default client counts divide 320 evenly; custom rate and
client lists must also divide evenly.

```sh
bash scripts/bench/run-memory-sweep.sh \
  --output zig-out/release/bench-memory-sweep-$(date -u +%Y%m%dT%H%M%SZ)
python3 scripts/bench/summarize-memory-sweep.py \
  --artifacts zig-out/release/bench-memory-sweep-<timestamp> \
  --output zig-out/release/bench-memory-sweep-<timestamp>/summary.csv
```

The summary reports sampled peak container memory and CPU, median completed
requests/s, p50/p99, and errors across repetitions. At high concurrency the
client may complete fewer requests than offered; compare completed rate with
the requested rate and report both. These local Docker Desktop results describe
one host and do not establish multi-host performance.

The weekly `benchmark` workflow runs three warmed, 30-second HTTP/1.1 repetitions
against Seimbang, HAProxy 3.5.0, and Traefik 3.8.1 with one shared Nginx origin.
Each proxy gets 2 CPUs and 512 MiB; origin gets 0.25 CPU and 128 MiB; the
containerized load generator gets 1 CPU and 512 MiB. Raw generator output and
metadata are uploaded as a 30-day artifact. Run locally with
`bash scripts/bench/run-matrix.sh`; Docker Compose builds the target and client
images. Override `BENCH_DURATION` and `BENCH_REPETITIONS` for shorter validation.
