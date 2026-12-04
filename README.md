# TheBalancer

A small, resource-bounded reverse proxy written in Zig 0.17.1. It serves HTTP/1.1
traffic, matches routes by host and path, balances weighted backend groups, and
publishes configuration generations atomically.

## Status

Implemented in this revision:

- HTTP/1.1 forwarding with streaming uploads, chunked bodies, SSE, and WebSocket
  upgrade passthrough.
- Exact and wildcard host matching, path-segment prefixes, and deterministic
  weighted group selection with round robin over eligible endpoints.
- Passive endpoint failure handling with cooldown recovery.
- Bounded client connections and per-endpoint upstream pools with idle reuse.
- Atomic reloads: duplicate, stale, conflicting, and invalid generations are
  rejected while the active generation keeps serving.
- Read-only admin listener with `/livez`, `/readyz`, `/metrics`,
  `/api/v1/status`, and a dashboard.
- Local operator control socket for `reload`, `status`, and `shutdown`.
- TLS 1.2 and 1.3 on Linux, including SNI certificates, rotation, and verified
  HTTPS to upstreams. ALPN negotiates `h2` or `http/1.1`.
- HTTP/2 multiplexing over TLS or an explicit h2c listener. HTTP/2 requests
  can route to HTTP/1.1 or HTTP/2 origins.
- Native gRPC over h2c or verified TLS, including all four RPC shapes,
  metadata, status trailers, deadlines, cancellation, and health checks.
- DNS endpoint names resolved through the OS resolver when a new connection is dialed.

The Kubernetes Gateway API controller remains open.
Encoded separators stay literal, so `%2F` never widens a prefix match.

## License

TheBalancer is licensed under the [GNU Affero General Public License v3.0](LICENSE)
(`AGPL-3.0-only`). Third-party dependencies retain their own licenses. See the
[protocol dependency notes](docs/protocol-dependencies.md).

## Build and test

```sh
zig build                      # debug binary at zig-out/bin/thebalancer
zig build test                 # unit tests
zig build test-proxy           # black-box tests against the built binary
zig build -Doptimize=ReleaseSafe
zig build -Doptimize=ReleaseSafe -Dlinux-reactor=io_uring
```

`test-proxy` runs the loopback networking cases on Linux. On Windows the
runtime cases are skipped because `std.Io.Threaded` does not implement timed
network operations there; Windows builds are compile evidence only.

Run `zig build test -Dtest-filter=route` to narrow a run.

To try the HTTP example, start an origin in one terminal and the proxy in another.

```sh
python3 -m http.server 8081 --bind 127.0.0.1
```

```sh
zig build run -- serve --config examples/http.json
```

Request `http://localhost:8080/` with `curl`. The admin dashboard for this
example is at `http://127.0.0.1:9090/`.

See [the loopback measurements](docs/benchmarks/v1-baseline.md) for the Linux smoke soak.

Run independent HTTP/2 and gRPC fixtures on Linux after installing their pinned
Python dependencies in a virtual environment.

```sh
python -m pip install -r tests/interop-requirements.txt
python tests/http2_interop.py zig-out/bin/thebalancer
python tests/grpc_interop.py zig-out/bin/thebalancer
python tests/soak_release.py --proxy zig-out/bin/thebalancer --duration 86400
```

## Configuration

```json
{
  "schema_version": 1,
  "workers": 1,
  "listeners": [{ "name": "web", "address": "127.0.0.1:8080" }],
  "routes": [{
    "listener": "web",
    "host": "localhost",
    "path_prefix": "/",
    "backends": [{ "group": "origin", "weight": 1 }]
  }],
  "backend_groups": [{
    "name": "origin",
    "protocol": "http1",
    "endpoints": ["127.0.0.1:8081"],
    "health": { "path": "/healthz", "interval_ms": 5000 }
  }],
  "limits": {
    "max_connections": 1024,
    "max_upstream_per_group": 64,
    "max_idle_per_endpoint": 8,
    "header_timeout_ms": 10000,
    "connect_timeout_ms": 5000,
    "idle_timeout_ms": 30000,
    "stream_idle_timeout_ms": 60000
  },
  "admin": { "address": "127.0.0.1:9000" },
  "control": { "socket": "127.0.0.1:9001" }
}
```

- `host` supports an exact name or `*.example.com`; omit it to match any host.
- `path_prefix` must start with `/` and must not end with one (except `/`).
- Group weights of zero receive no traffic. A selected group with no eligible
  endpoint returns `503` instead of falling through to a healthy group.
- `health.interval_ms` enables an active HTTP probe at `health.path`. Endpoints
  in a probed group start unready until the first successful probe; the cooldown
  for passive connection failures still applies.
- `control.socket` is `host:port` or a filesystem path for a unix socket on
  POSIX. TCP binds must be loopback; reload and shutdown are unauthenticated.
- `admin.address` must also be loopback, because the status and metrics
  listeners have no authentication.

See `examples/http.json`.

For HTTPS, add a `certificates` array to a listener. The first object supplies
the default `cert_file` and `key_file`. Subsequent objects also require an exact
`host` for SNI selection. Keep paths relative to the proxy working directory or
use absolute paths. Replace the files and call `reload` to rotate them.

Set a backend group's `protocol` to `https` for verified upstream TLS. Trust
comes from the system store or the group's `ca_file`. The proxy validates the
certificate against the endpoint hostname or `server_name` if supplied.

See [the HTTPS example](examples/https.json) and [protocol dependency notes](docs/protocol-dependencies.md).

For cleartext prior-knowledge HTTP/2, set `h2c: true` on a dedicated listener.
TLS listeners accept both HTTP versions on one port through ALPN. A gRPC route
can match `grpc_service` and optionally `grpc_method`. Set its upstream
protocol to `h2c` or `h2_tls`. For the latter, `server_name` and optional
`ca_file` control upstream certificate verification. A gRPC backend group with
`health.interval_ms` uses the standard `Health/Check` RPC. Set
`health.grpc_service` to check a particular service.

See [the gRPC example](examples/grpc.json).

## CLI

```sh
thebalancer check --config examples/http.json
thebalancer serve --config examples/http.json
thebalancer reload --socket 127.0.0.1:9001
thebalancer status --socket 127.0.0.1:9001
thebalancer shutdown --socket 127.0.0.1:9001
```

Reload re-reads the configured file and applies it as the next generation.
Listener addresses, ports, TLS enablement, and the worker count require a
restart. A rejected candidate leaves the active generation untouched. The
control commands print JSON on stdout and exit nonzero on rejection.

## Limits and known gaps

- Linux uses ZIO with epoll by default and an opt-in `io_uring` build.
  `workers` sets the runtime executor count and `max_connections` bounds
  admission. Shutdown stops acceptance, sends HTTP/2 GOAWAY, drains active
  sessions for up to three seconds, and cancels remaining work.
- Linux TCP dials use nonblocking sockets with a shared deadline across DNS
  results. The OS resolver controls DNS timeout separately. Existing pooled
  connections continue using their current address until expired or closed.
- TLS and HTTP/2 require Linux. Clients that omit ALPN use HTTP/1.1 on TLS
  listeners. Cleartext HTTP/2 listeners require prior knowledge.
- Each HTTP/2 upstream exchange uses a dedicated bounded origin connection.
  Multiple client streams can share a single connection to the proxy.
- The Windows `std.Io.Threaded` backend does not implement timed reads/writes,
  so header and streaming deadline enforcement runs on Linux. Windows is compile
  evidence only; the loopback suite runs on Linux.
- `Connection`-listed hop-by-hop headers are dropped, forwarded metadata is
  generated from the connected peer, and one upstream attempt is made per
  exchange (no retry). Idle upstream sockets are swept globally and per-group
  admission is enforced by group name.
