"""Verify HTTP/2 origin session multiplexing, disconnect recovery, and bounded pool cleanup."""

from concurrent.futures import ThreadPoolExecutor
import socket
import socketserver
import sys
import tempfile
import threading
import time
from pathlib import Path

import grpc
import h2.config
import h2.connection
import h2.events

from grpc_interop import Origin, SERVICE
from http2_interop import port, serve


class Forwarder(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, target_port):
        super().__init__(("127.0.0.1", 0), Handler)
        self.target_port = target_port
        self.lock = threading.Lock()
        self.connections = 0
        self.active = []

    def cut(self):
        with self.lock:
            active = list(self.active)
        for stream in active:
            try:
                stream.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass


class Handler(socketserver.BaseRequestHandler):
    def handle(self):
        server = self.server
        with server.lock:
            server.connections += 1
        try:
            upstream = socket.create_connection(("127.0.0.1", server.target_port), timeout=5)
        except OSError:
            return
        with server.lock:
            server.active.append(upstream)
        thread = None
        try:
            upstream.settimeout(None)
            self.request.settimeout(None)

            def pump(src, dst):
                try:
                    while True:
                        data = src.recv(65536)
                        if not data:
                            break
                        dst.sendall(data)
                except OSError:
                    pass
                finally:
                    for sock in (src, dst):
                        try:
                            sock.shutdown(socket.SHUT_RDWR)
                        except OSError:
                            pass

            thread = threading.Thread(target=pump, args=(upstream, self.request), daemon=True)
            thread.start()
            pump(self.request, upstream)
            thread.join(2)
        finally:
            with server.lock:
                if upstream in server.active:
                    server.active.remove(upstream)
            upstream.close()
            if thread is not None:
                thread.join(1)


class RawH2Origin:
    """Minimal gRPC-style HTTP/2 origin that can send GOAWAY after one stream."""

    def __init__(self, goaway_after=1):
        self.goaway_after = goaway_after
        self.listener = socket.socket()
        self.listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen(8)
        self.listener.settimeout(0.2)
        self.port = self.listener.getsockname()[1]
        self.running = True
        self.lock = threading.Lock()
        self.connections = 0
        self.active = []
        self.thread = threading.Thread(target=self.accept_loop, daemon=True)
        self.thread.start()

    def accept_loop(self):
        while self.running:
            try:
                conn, _ = self.listener.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            with self.lock:
                self.connections += 1
                self.active.append(conn)
            threading.Thread(target=self.handle, args=(conn,), daemon=True).start()

    def handle(self, conn):
        h2conn = h2.connection.H2Connection(config=h2.config.H2Configuration(client_side=False))
        h2conn.local_settings.enable_push = 0
        h2conn.initiate_connection()
        served = 0
        goaway_sent = False
        try:
            conn.sendall(strip_server_enable_push(h2conn.data_to_send()))
            while self.running:
                try:
                    data = conn.recv(65536)
                except OSError:
                    break
                if not data:
                    break
                if not goaway_sent:
                    events = h2conn.receive_data(data)
                    for event in events:
                        if not isinstance(event, h2.events.StreamEnded):
                            continue
                        sid = event.stream_id
                        h2conn.send_headers(sid, [(":status", "200"), ("content-type", "application/grpc")])
                        h2conn.send_data(sid, b"\x00\x00\x00\x00\x04pong", end_stream=False)
                        h2conn.send_headers(sid, [("grpc-status", "0")], end_stream=True)
                        served += 1
                        if self.goaway_after is not None and served >= self.goaway_after:
                            h2conn.close_connection(error_code=0, last_stream_id=sid)
                            goaway_sent = True
                    pending = h2conn.data_to_send()
                    if pending:
                        conn.sendall(pending)
        finally:
            with self.lock:
                if conn in self.active:
                    self.active.remove(conn)
            try:
                conn.close()
            except OSError:
                pass

    def close(self):
        self.running = False
        try:
            self.listener.close()
        except OSError:
            pass
        with self.lock:
            active = list(self.active)
        for conn in active:
            try:
                conn.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        self.thread.join(2)


def strip_server_enable_push(data):
    """RFC 9113: servers must not send ENABLE_PUSH; hyper-h2 still emits it."""
    if len(data) < 9 or data[3] != 4 or data[4] != 0:
        return data
    length = int.from_bytes(data[0:3], "big")
    if 9 + length > len(data):
        return data
    payload = data[9 : 9 + length]
    kept = bytearray()
    index = 0
    while index + 6 <= len(payload):
        if int.from_bytes(payload[index : index + 2], "big") != 2:
            kept.extend(payload[index : index + 6])
        index += 6
    return len(kept).to_bytes(3, "big") + data[3:9] + bytes(kept) + data[9 + length :]


def main(binary):
    with tempfile.TemporaryDirectory() as folder:
        directory = Path(folder)
        with Origin("reuse") as origin:
            forwarder = Forwarder(origin.port)
            server_thread = threading.Thread(target=forwarder.serve_forever, daemon=True)
            server_thread.start()
            try:
                public, control = port(), port()
                config = {
                    "schema_version": 1,
                    "listeners": [{"name": "h2c", "address": f"127.0.0.1:{public}", "h2c": True}],
                    "routes": [
                        {
                            "listener": "h2c",
                            "grpc_service": SERVICE,
                            "backends": [{"group": "origin"}],
                        },
                    ],
                    "backend_groups": [
                        {
                            "name": "origin",
                            "protocol": "h2c",
                            "endpoints": [f"127.0.0.1:{forwarder.server_address[1]}"],
                        },
                    ],
                    "control": {"socket": f"127.0.0.1:{control}"},
                    "limits": {"stream_idle_timeout_ms": 3000, "max_connections": 32},
                }
                with serve(binary, config, directory):
                    with grpc.insecure_channel(f"127.0.0.1:{public}") as channel:
                        unary = channel.unary_unary(f"/{SERVICE}/Unary")
                        for index in range(8):
                            assert unary(f"reuse-{index}".encode(), timeout=5) == origin.name + f":reuse-{index}".encode()

                        def call(index):
                            return unary(f"parallel-{index}".encode(), timeout=5)

                        with ThreadPoolExecutor(max_workers=16) as pool:
                            replies = list(pool.map(call, range(24)))
                        assert replies == [origin.name + f":parallel-{index}".encode() for index in range(24)]
                        assert forwarder.connections == 1, f"expected one shared origin connection, saw {forwarder.connections}"

                        # Cutting the shared socket must retire it; the next RPC replaces it.
                        forwarder.cut()
                        deadline = time.monotonic() + 3
                        while True:
                            try:
                                reply = unary(b"after-cut", timeout=3)
                                assert reply == origin.name + b":after-cut"
                                break
                            except grpc.RpcError:
                                if time.monotonic() >= deadline:
                                    raise
                                time.sleep(0.05)
                        assert forwarder.connections == 2, f"expected replacement connection, saw {forwarder.connections}"
            finally:
                forwarder.shutdown()
                forwarder.server_close()

        origin = RawH2Origin(goaway_after=1)
        try:
            public, control = port(), port()
            config = {
                "schema_version": 1,
                "listeners": [{"name": "h2c", "address": f"127.0.0.1:{public}", "h2c": True}],
                "routes": [
                    {"listener": "h2c", "grpc_service": SERVICE, "backends": [{"group": "origin"}]},
                ],
                "backend_groups": [
                    {"name": "origin", "protocol": "h2c", "endpoints": [f"127.0.0.1:{origin.port}"]},
                ],
                "control": {"socket": f"127.0.0.1:{control}"},
                "limits": {"stream_idle_timeout_ms": 3000, "max_connections": 16},
            }
            with serve(binary, config, directory):
                with grpc.insecure_channel(f"127.0.0.1:{public}") as channel:
                    unary = channel.unary_unary(f"/{SERVICE}/Unary")
                    assert unary(b"first", timeout=5) == b"pong"
                    assert origin.connections == 1
                    assert unary(b"second", timeout=5) == b"pong"
                    assert origin.connections == 2, f"GOAWAY session was not retired: {origin.connections}"
        finally:
            origin.close()
    print("HTTP/2 origin session multiplexing, pool reuse, GOAWAY drain, and disconnect recovery passed")


if __name__ == "__main__":
    args = sys.argv[1:]
    if args[:1] == ["--proxy"]:
        args = args[1:]
    if len(args) != 1:
        raise SystemExit("usage: h2_reuse.py [--proxy] PROXY_BINARY")
    main(Path(args[0]).resolve())
