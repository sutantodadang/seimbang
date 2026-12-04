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
