# Linux loopback soak

The proxy, Python fixture origin, and load generator shared the same WSL2 host. The kernel was `6.6.87.2-microsoft-standard-WSL2` with 12 visible logical CPUs. The proxy used Zig 0.17.1 `ReleaseSafe` and the fixture ran on Python 3.14.4. Each run opened 16 HTTP/1.1 keep-alive client connections for 60 seconds and validated every 200 response and its 17-byte body.

| Proxy build | Requests | Requests/s | p99 upper bound | Errors | Idle RSS | Peak sampled RSS | Peak sampled FDs | Peak sampled threads | Proxy CPU time |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Before header batching and `TCP_NODELAY` | 10,756 | 179.3 | 96.3 ms | 0 | 3,968 KiB | 11,760 KiB | 34 | 19 | 2.20 s |
| With header batching and `TCP_NODELAY` | 141,726 | 2,362.1 | 18.1 ms | 0 | 3,840 KiB | 11,956 KiB | 36 | 19 | 19.56 s |

Both runs exited through the control socket. The harness samples `/proc` about every five seconds and rounds latency buckets up to 0.1 ms.

```sh
zig build -Doptimize=ReleaseSafe
mkdir -p bench-out
bash tests/soak.sh --proxy zig-out/bin/thebalancer --duration 60 | tee bench-out/loopback.jsonl
```

These are single-run, closed-loop HTTP/1.1 measurements on a shared host. Repeated equal-offered-load comparisons, separate origin and load hosts, TLS and multiplexed workloads, and the 24-hour production soak remain open.

## Reactor and mixed-protocol soak

The reactor regression runs 32 keep-alive clients and caps the observed proxy OS thread count at eight. The mixed-protocol preflight runs HTTPS, unary gRPC over TLS and h2c, and a bidirectional RPC. It alternates origin groups and served certificates, rejects invalid reloads, verifies a new handshake selects the rotated certificate, and exercises incomplete handshakes and disconnects. It samples RSS, descriptors, threads, and request counts and requires a clean shutdown.

```sh
python -m pip install -r tests/interop-requirements.txt
bash tests/soak.sh --proxy zig-out/bin/thebalancer --clients 32 --duration 6 --max-threads 8
python tests/soak_release.py --proxy zig-out/bin/thebalancer --duration 86400
```

The 24-hour run defaults to four requests per second per unary or HTTP worker, messages every quarter-second on the bidirectional stream, and churn every five minutes. Its JSON lines include a `passed` event only after the full duration and successful shutdown.

On x86-64 musl `ReleaseSafe` in WSL2, the six-second reactor check observed one OS thread at 32 clients and completed 13,243 HTTP requests without errors. The 30-second mixed-protocol preflight completed 478 exchanges, three certificate and origin rotations, and three rejected reloads. Peak sampled RSS was 8,224 KiB and descriptor counts dropped from a peak of 16 to 11 after traffic stopped.
