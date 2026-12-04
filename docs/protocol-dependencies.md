# Protocol dependencies

Compatibility was checked with Zig 0.17.1 on x86-64 Linux under WSL2.

## TLS

The Linux build pins `zig-utils/zig-tls` at `b13b9316b1f9e2d5cd5e50b353df530fbed58e3f` (MIT). The provider's test suite passed 125 cases with one skip. It supplies the TLS handshake and record layer, with optional architecture-specific assembly. PEM material is prepared before each snapshot is installed. [Pinned provider source](https://github.com/zig-utils/zig-tls/tree/b13b9316b1f9e2d5cd5e50b353df530fbed58e3f)

Run `bash tests/tls_interop.sh` after `zig build`. The independent Python/OpenSSL fixture covers TLS 1.2 and 1.3, default and explicit SNI, hostname and CA verification failures for the origin, valid and invalid certificate rotation, and the deadline for an incomplete handshake.

Public TLS uses HTTP/1.1 fallback. The provider omits ALPN from its TLS 1.2 ServerHello and encodes the TLS 1.3 protocol name without the ALPN list length. The OpenSSL ALPN assertion exposed the issue during interoperability testing. Server-side ALPN requires a corrected provider. The provider has POSIX assumptions, so Windows builds support HTTP/1.1 without TLS. [Pinned handshake source](https://github.com/zig-utils/zig-tls/blob/b13b9316b1f9e2d5cd5e50b353df530fbed58e3f/src/handshake_server.zig)

`ianic/tls.zig`, at `bd22bcb73f423389441a1de80bf031ef1b623cce`, advertises TLS 1.3 server support. The public listener requires both TLS versions. [Pinned provider README](https://github.com/ianic/tls.zig/blob/bd22bcb73f423389441a1de80bf031ef1b623cce/readme.md)

## HTTP/2 and native gRPC

`muhammad-fiaz/httpx.zig` at `fefbe6309aef7dd2666927167b387fe3dcc46054` passed 1,227 upstream tests with two skips. It supplies client and server roles with frame and stream events. Its session replenishes receive credits during frame processing. The proxy needs those credits to follow downstream consumption so a stalled RPC can coexist with other streams within bounded memory. [Pinned HTTP/2 session](https://github.com/muhammad-fiaz/httpx.zig/blob/fefbe6309aef7dd2666927167b387fe3dcc46054/src/protocols/http2/connection.zig)

`allain/httpz.zig` at `54a18d3f3b047e36fe997665b864d1dbe504065c` links OpenSSL. The Zig 0.17.1 test build stopped on missing `libssl` and `libcrypto` development libraries. The native protocol implementation requires a compatible Zig TLS provider. [Pinned build source](https://github.com/allain/httpz.zig/blob/54a18d3f3b047e36fe997665b864d1dbe504065c/build.zig)

## Linux I/O

Zig 0.17.1's bundled `std.Io.Uring` has unavailable implementations for TCP listen, accept, and hostname lookup. The proxy uses `std.Io.Threaded` and `Io.Group` for worker ownership and shutdown. `mitchellh/libxev` at `451a2bc03644c2b70fb28a808313d12989bfa8e3` passed 142 upstream tests with four skips. A reactor integration still needs HTTP parsing, streaming, timers, DNS, and TLS backpressure under cancellation. [Pinned libxev source](https://github.com/mitchellh/libxev/tree/451a2bc03644c2b70fb28a808313d12989bfa8e3)
