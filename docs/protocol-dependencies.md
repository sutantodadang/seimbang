# Protocol dependencies

Compatibility was checked with Zig 0.17.1 on x86-64 Linux under WSL2.

## TLS

The Linux build pins `zig-utils/zig-tls` at `b13b9316b1f9e2d5cd5e50b353df530fbed58e3f` (MIT). The provider's test suite passed 125 cases with one skip. It supplies the TLS handshake and record layer, with optional architecture-specific assembly. PEM material is prepared before each snapshot is installed. [Pinned provider source](https://github.com/zig-utils/zig-tls/tree/b13b9316b1f9e2d5cd5e50b353df530fbed58e3f)

Run `bash tests/tls_interop.sh` after `zig build`. The independent Python/OpenSSL fixture covers TLS 1.2 and 1.3, default and explicit SNI, hostname and CA verification failures for the origin, valid and invalid certificate rotation, and the deadline for an incomplete handshake.

The build applies a checked source overlay to the pinned package. It uses the provider's ALPN encoder in both server versions and parses the corresponding selected-protocol list in the client. A P-256-only TLS 1.3 test exposed a preference retry that requested an unoffered group. The listener uses a compatible offered key share and disables that optional retry. The independent fixtures cover OpenSSL and grpcio's TLS stack. The provider has POSIX assumptions, so Windows builds support HTTP/1.1 without TLS. [Pinned handshake source](https://github.com/zig-utils/zig-tls/blob/b13b9316b1f9e2d5cd5e50b353df530fbed58e3f/src/handshake_server.zig)

`ianic/tls.zig`, at `bd22bcb73f423389441a1de80bf031ef1b623cce`, advertises TLS 1.3 server support. The public listener requires both TLS versions. [Pinned provider README](https://github.com/ianic/tls.zig/blob/bd22bcb73f423389441a1de80bf031ef1b623cce/readme.md)

## HTTP/2 and native gRPC

`muhammad-fiaz/httpx.zig` at `fefbe6309aef7dd2666927167b387fe3dcc46054` (MIT) passed 1,227 upstream tests with two skips before integration. The proxy uses its client and server session roles, frame parsing, HPACK, and stream state. A build overlay allows the proxy to release stream receive credit after forwarding DATA. Connection credit still advances as frames are processed, and each stream has a bounded receive window and queue. The hyper-h2 fixture stalls one stream while another completes. [Pinned HTTP/2 session](https://github.com/muhammad-fiaz/httpx.zig/blob/fefbe6309aef7dd2666927167b387fe3dcc46054/src/protocols/http2/connection.zig)

`allain/httpz.zig` at `54a18d3f3b047e36fe997665b864d1dbe504065c` links OpenSSL. The Zig 0.17.1 test build stopped on missing `libssl` and `libcrypto` development libraries. The native protocol implementation requires a compatible Zig TLS provider. [Pinned build source](https://github.com/allain/httpz.zig/blob/54a18d3f3b047e36fe997665b864d1dbe504065c/build.zig)

## Linux I/O

Linux uses `lalinsky/zio` at `0284ea5e4bd276ef86e5bee1155a5278b0ee9830` (MIT) through `std.Io`. It supplies the epoll and io_uring implementations, hostname lookup, deadline-aware TCP connects, and cancellable coroutine groups. The upstream runner reported 869 passing tests, 11 skips, and one allocation leak in its blocking-syscall cancellation test. The project fixtures exercise proxy shutdown and cancellation. Windows retains `std.Io.Threaded`. [Pinned ZIO source](https://github.com/lalinsky/zio/tree/0284ea5e4bd276ef86e5bee1155a5278b0ee9830)
