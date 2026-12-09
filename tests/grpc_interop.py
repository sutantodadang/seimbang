"""Exercise native RPCs with independent grpcio clients and origins."""

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import socketserver
import sys
import tempfile
import threading
import time

import grpc

from http2_interop import certificate, port, serve


SERVICE = "e2e.Echo"


class ClosedOrigin(socketserver.BaseRequestHandler):
    def handle(self):
        self.request.settimeout(3)
        self.request.recv(1024)


class Origin:
    def __init__(self, name, certificate_files=None):
        self.name = name.encode()
        self.files = certificate_files
        self.started = threading.Event()
        self.cancelled = threading.Event()
        self.serving = True
        self.pool = ThreadPoolExecutor(max_workers=8)
        self.server = grpc.server(self.pool)
        self.server.add_generic_rpc_handlers((grpc.method_handlers_generic_handler(SERVICE, {
            "Unary": grpc.unary_unary_rpc_method_handler(self.unary),
            "Header": grpc.unary_unary_rpc_method_handler(self.unary),
            "Alternate": grpc.unary_unary_rpc_method_handler(self.unary),
            "List": grpc.unary_stream_rpc_method_handler(self.list),
            "Upload": grpc.stream_unary_rpc_method_handler(self.upload),
            "Duplex": grpc.stream_stream_rpc_method_handler(self.duplex),
            "Blocking": grpc.unary_unary_rpc_method_handler(self.blocking),
        }), grpc.method_handlers_generic_handler("grpc.health.v1.Health", {
            "Check": grpc.unary_unary_rpc_method_handler(self.health),
        })))
        if certificate_files:
            key = Path(certificate_files["key_file"]).read_bytes()
            cert = Path(certificate_files["cert_file"]).read_bytes()
            self.port = self.server.add_secure_port("127.0.0.1:0", grpc.ssl_server_credentials(((key, cert),)))
        else:
            self.port = self.server.add_insecure_port("127.0.0.1:0")

    def __enter__(self):
        assert self.port != 0
        self.server.start()
        return self

    def __exit__(self, *_):
        self.server.stop(0).wait(3)
        self.pool.shutdown(wait=True)

    def unary(self, request, context):
        context.send_initial_metadata((("origin", self.name.decode()),))
        context.set_trailing_metadata((("opaque-bin", b"\x00\xff"),))
        if request == b"metadata":
            assert dict(context.invocation_metadata())["opaque-bin"] == b"\x10\x80"
        if request == b"deadline":
            assert 0 < context.time_remaining() <= 3.1
        return self.name + b":" + request

    def list(self, request, _context):
        for suffix in (b"a", b"b", b"c"):
            yield self.name + request + suffix

    def upload(self, requests, _context):
        return str(sum(len(request) for request in requests)).encode()

    def duplex(self, requests, _context):
        for request in requests:
            yield self.name + request

    def blocking(self, _, context):
        context.add_callback(self.cancelled.set)
        self.started.set()
        self.cancelled.wait(6)
        return b""

    def health(self, request, _context):
        assert request in (b"", b"\x0a\x08e2e.Echo")
        return b"\x08\x01" if self.serving else b"\x08\x02"


def wait_for_health(channel, healthy):
    unary = channel.unary_unary(f"/{SERVICE}/Unary")
    deadline = time.monotonic() + 5
    while True:
        try:
            unary(b"health", timeout=1)
            available = True
        except grpc.RpcError as error:
            assert error.code() == grpc.StatusCode.UNAVAILABLE, error
            available = False
        if available == healthy:
            return
        assert time.monotonic() < deadline, "backend health did not converge"
        time.sleep(0.05)


def verify(channel, origin):
    unary = channel.unary_unary(f"/{SERVICE}/Unary")
    reply, call = unary.with_call(b"metadata", timeout=5, metadata=(("opaque-bin", b"\x10\x80"),))
    assert reply == origin.name + b":metadata"
    assert dict(call.initial_metadata())["origin"] == origin.name.decode()
    assert dict(call.trailing_metadata())["opaque-bin"] == b"\x00\xff"
    assert unary(b"deadline", timeout=3) == origin.name + b":deadline"
    assert channel.unary_unary(f"/{SERVICE}/Header")(b"matched", timeout=3, metadata=(("x-route", "match"),)) == origin.name + b":matched"
    try:
        channel.unary_unary(f"/{SERVICE}/Header")(b"unmatched", timeout=3)
    except grpc.RpcError as error:
        assert error.code() == grpc.StatusCode.UNIMPLEMENTED, error
    else:
        raise AssertionError("gRPC header match routed request without required metadata")
    assert list(channel.unary_stream(f"/{SERVICE}/List")(b"-", timeout=5)) == [origin.name + b"-" + x for x in (b"a", b"b", b"c")]
    payload = b"a" * 131072
    assert channel.stream_unary(f"/{SERVICE}/Upload")((payload for _ in range(4)), timeout=5) == b"524288"

    gate = threading.Event()

    def requests():
        yield b"-first"
        assert gate.wait(4), "first response must arrive before client half-close"
        yield b"-second"

    bidi = channel.stream_stream(f"/{SERVICE}/Duplex")(requests(), timeout=6)
    try:
        assert next(bidi) == origin.name + b"-first"
    finally:
        gate.set()
    assert list(bidi) == [origin.name + b"-second"]

    stalled = channel.unary_unary(f"/{SERVICE}/Blocking").future(b"", timeout=6)
    assert origin.started.wait(3)
    try:
        assert unary(b"parallel", timeout=2) == origin.name + b":parallel"
    finally:
        stalled.cancel()
    assert origin.cancelled.wait(3), "upstream did not observe cancellation"
    origin.started.clear()
    origin.cancelled.clear()
    try:
        channel.unary_unary(f"/{SERVICE}/Blocking")(b"", timeout=0.4)
    except grpc.RpcError as error:
        assert error.code() == grpc.StatusCode.DEADLINE_EXCEEDED, error
    else:
        raise AssertionError("deadline was ignored")
    assert origin.started.is_set() and origin.cancelled.wait(3)

    for path in (f"/{SERVICE}/Missing", "/e2e.Unknown/Unary"):
        try:
            channel.unary_unary(path)(b"", timeout=3)
        except grpc.RpcError as error:
            assert error.code() == grpc.StatusCode.UNIMPLEMENTED, error
        else:
            raise AssertionError(path)


def main(binary):
    with tempfile.TemporaryDirectory() as folder:
        directory = Path(folder)
        files = certificate(directory)
        with Origin("clear") as clear, Origin("secure", files) as secure, socketserver.ThreadingTCPServer(("127.0.0.1", 0), ClosedOrigin) as closed:
            threading.Thread(target=closed.serve_forever, daemon=True).start()
            tls_port, h2c_port, control = port(), port(), port()
            assert len({tls_port, h2c_port, control}) == 3
            config = {
                "schema_version": 1,
                "listeners": [
                    {"name": "tls", "address": f"127.0.0.1:{tls_port}", "certificates": [files]},
                    {"name": "h2c", "address": f"127.0.0.1:{h2c_port}", "h2c": True},
                ],
                "routes": [
                    *({"listener": "tls", "grpc_service": SERVICE, "grpc_method": method, "backends": [{"group": "secure"}]} for method in ("Unary", "List", "Upload", "Duplex", "Blocking")),
                    {"listener": "tls", "grpc_service": SERVICE, "grpc_method": "Alternate", "backends": [{"group": "clear"}]},
                    {"listener": "tls", "grpc_service": SERVICE, "grpc_method": "Header", "header_matches": [{"name": "x-route", "value": "match"}], "backends": [{"group": "secure"}]},
                    {"listener": "tls", "grpc_service": SERVICE, "grpc_method": "Unavailable", "backends": [{"group": "closed"}]},
                    *({"listener": "h2c", "grpc_service": SERVICE, "grpc_method": method, "backends": [{"group": "clear"}]} for method in ("Unary", "List", "Upload", "Duplex", "Blocking")),
                    {"listener": "h2c", "grpc_service": SERVICE, "grpc_method": "Header", "header_matches": [{"name": "x-route", "value": "match"}], "backends": [{"group": "clear"}]},
                ],
                "backend_groups": [
                    {"name": "secure", "protocol": "h2_tls", "endpoints": [f"127.0.0.1:{secure.port}"], "health": {"interval_ms": 200, "grpc_service": SERVICE},
                     "server_name": "localhost", "ca_file": files["cert_file"]},
                    {"name": "clear", "protocol": "h2c", "endpoints": [f"127.0.0.1:{clear.port}"], "health": {"interval_ms": 200, "grpc_service": SERVICE}},
                    {"name": "closed", "protocol": "h2c", "endpoints": [f"127.0.0.1:{closed.server_address[1]}"]},
                ],
                "control": {"socket": f"127.0.0.1:{control}"},
            }
            with serve(binary, config, directory):
                trust = grpc.ssl_channel_credentials(Path(files["cert_file"]).read_bytes())
                with grpc.secure_channel(f"localhost:{tls_port}", trust) as client:
                    wait_for_health(client, True)
                    verify(client, secure)
                    assert client.unary_unary(f"/{SERVICE}/Alternate")(b"method", timeout=3) == b"clear:method"
                    try:
                        client.unary_unary(f"/{SERVICE}/Unavailable")(b"", timeout=3)
                    except grpc.RpcError as error:
                        assert error.code() == grpc.StatusCode.UNAVAILABLE, error
                    else:
                        raise AssertionError("closed origin returned a response")
                    secure.serving = False
                    wait_for_health(client, False)
                    secure.serving = True
                    wait_for_health(client, True)
                with grpc.insecure_channel(f"127.0.0.1:{h2c_port}") as client:
                    wait_for_health(client, True)
                    verify(client, clear)
            closed.shutdown()
    print("gRPC TLS and h2c, four RPC shapes, metadata, deadlines, concurrent progress, cancellation, and health passed")


if __name__ == "__main__":
    args = sys.argv[1:]
    if args[:1] == ["--proxy"]:
        args = args[1:]
    if len(args) != 1:
        raise SystemExit("usage: grpc_interop.py [--proxy] PROXY_BINARY")
    main(Path(args[0]).resolve())
