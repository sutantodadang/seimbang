"""Multiplex requests from hyper-h2 over TLS and h2c into an HTTP/1.1 origin."""

import contextlib
import http.client
import http.server
import json
from pathlib import Path
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time

import h2.connection
import h2.events
import h2.settings
import hyperframe.frame


class Origin(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        if self.path == "/cancel":
            self.server.cancel_started.set()
            self.connection.settimeout(3)
            if self.connection.recv(1) == b"":
                self.server.cancel_seen.set()
            return
        if self.path == "/modified":
            body = f"set={self.headers.get('X-Set')};add={self.headers.get('X-Add')};removed={'yes' if self.headers.get('X-Remove') is None else 'no'}".encode()
        elif self.path == "/drain":
            self.server.drain_started.set()
            assert self.server.drain_release.wait(5)
            body = b"drained"
        else:
            body = self.path.encode() + b"\n" + b"x" * 98304
        self.send_response(200)
        self.send_header("X-Origin", "original")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_args):
        pass

    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        reply = str(len(body)).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(reply)))
        self.end_headers()
        self.wfile.write(reply)


def port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def certificate(directory):
    cert, key = directory / "localhost.pem", directory / "localhost.key"
    subprocess.run([
        "openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256",
        "-nodes", "-days", "2", "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost",
        "-keyout", key, "-out", cert,
    ], check=True, capture_output=True)
    return {"cert_file": str(cert), "key_file": str(key)}


@contextlib.contextmanager
def serve(binary, config, directory):
    config_file = directory / "proxy.json"
    config_file.write_text(json.dumps(config))
    control = config["control"]["socket"]
    process = subprocess.Popen([binary, "serve", "--config", config_file])
    try:
        end = time.monotonic() + 5
        while True:
            status = subprocess.run([binary, "status", "--socket", control], capture_output=True, timeout=2)
            if status.returncode == 0:
                break
            assert process.poll() is None and time.monotonic() < end, status.stderr
            time.sleep(0.05)
        yield process
        if process.poll() is None:
            subprocess.run([binary, "shutdown", "--socket", control], check=True, capture_output=True, timeout=5)
        assert process.wait(timeout=6) == 0
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=5)


def exchange(sock, scheme):
    connection = h2.connection.H2Connection()
    connection.initiate_connection()
    connection.update_settings({h2.settings.SettingCodes.INITIAL_WINDOW_SIZE: 16384})
    paths = {1: b"/alpha", 3: b"/beta"}
    bodies = {sid: bytearray() for sid in paths}
    completed = set()
    withheld = 0
    for sid, path in paths.items():
        connection.send_headers(sid, [
            (b":method", b"GET"), (b":scheme", scheme), (b":authority", b"localhost"), (b":path", path),
        ], end_stream=True)
    sock.sendall(connection.data_to_send())
    while len(completed) < len(paths):
        chunk = sock.recv(16384)
        assert chunk, f"connection closed with completed streams {completed}"
        for event in connection.receive_data(chunk):
            if isinstance(event, h2.events.ResponseReceived):
                assert (b":status", b"200") in event.headers, event.headers
            elif isinstance(event, h2.events.DataReceived):
                bodies[event.stream_id].extend(event.data)
                if not event.flow_controlled_length:
                    continue
                connection.increment_flow_control_window(event.flow_controlled_length)
                if event.stream_id == 1 and 3 not in completed:
                    withheld += event.flow_controlled_length
                elif not connection.streams[event.stream_id].closed:
                    connection.increment_flow_control_window(event.flow_controlled_length, event.stream_id)
            elif isinstance(event, h2.events.StreamEnded):
                if event.stream_id == 3:
                    assert 1 not in completed, "blocked stream should not consume new stream credit"
                    if withheld:
                        connection.increment_flow_control_window(withheld, 1)
                completed.add(event.stream_id)
            elif isinstance(event, h2.events.StreamReset):
                raise AssertionError(event)
        outgoing = connection.data_to_send()
        if outgoing:
            sock.sendall(outgoing)
    for sid, path in paths.items():
        assert bodies[sid] == path + b"\n" + b"x" * 98304, (sid, len(bodies[sid]))


def verify_drain(binary, origin, public, control):
    with socket.create_connection(("127.0.0.1", public), timeout=5) as tcp, tcp.makefile("rb") as reader:
        client = h2.connection.H2Connection()
        client.initiate_connection()
        client.send_headers(1, [(":method", "GET"), (":scheme", "http"), (":authority", "localhost"), (":path", "/drain")], end_stream=True)
        tcp.sendall(client.data_to_send())
        assert origin.drain_started.wait(3), "proxy should forward the request before draining"
        subprocess.run([binary, "shutdown", "--socket", control], check=True, capture_output=True, timeout=3)
        body = bytearray()
        saw_goaway = False
        while True:
            header = reader.read(9)
            assert len(header) == 9, "proxy closed before finishing the accepted stream"
            frame, size = hyperframe.frame.Frame.parse_frame_header(memoryview(header))
            frame.parse_body(memoryview(reader.read(size)))
            if isinstance(frame, hyperframe.frame.GoAwayFrame):
                saw_goaway = True
                assert frame.last_stream_id >= 1 and frame.error_code == 0
                origin.drain_release.set()
            if frame.stream_id == 1 and isinstance(frame, hyperframe.frame.DataFrame):
                body.extend(frame.data)
                if "END_STREAM" in frame.flags:
                    break
        assert saw_goaway and body == b"drained"


def verify_cancel(origin, public):
    with socket.create_connection(("127.0.0.1", public), timeout=5) as tcp:
        client = h2.connection.H2Connection()
        client.initiate_connection()
        client.send_headers(1, [(":method", "GET"), (":scheme", "http"), (":authority", "localhost"), (":path", "/cancel")], end_stream=True)
        tcp.sendall(client.data_to_send())
        assert origin.cancel_started.wait(3)
        client.reset_stream(1, error_code=8)
        tcp.sendall(client.data_to_send())
        assert origin.cancel_seen.wait(2), "client reset did not close the HTTP/1.1 origin request"


def verify_initial_window(public):
    with socket.create_connection(("127.0.0.1", public), timeout=5) as tcp:
        client = h2.connection.H2Connection()
        client.initiate_connection()
        client.send_headers(1, [(":method", "POST"), (":scheme", "http"), (":authority", "localhost"), (":path", "/"), ("content-length", "49152")])
        for index in range(3):
            client.send_data(1, b"x" * 16384, end_stream=index == 2)
        tcp.sendall(client.data_to_send())
        body = bytearray()
        while True:
            data = tcp.recv(16384)
            assert data, "peer closed during upload within the default initial window"
            for event in client.receive_data(data):
                if isinstance(event, h2.events.DataReceived):
                    body.extend(event.data)
                elif isinstance(event, h2.events.StreamReset):
                    raise AssertionError(event)
                elif isinstance(event, h2.events.StreamEnded):
                    assert body == b"49152", body
                    return
            tcp.sendall(client.data_to_send())


def verify_header_modifiers(public):
    with socket.create_connection(("127.0.0.1", public), timeout=5) as tcp:
        tcp.settimeout(5)
        client = h2.connection.H2Connection()
        client.initiate_connection()
        client.send_headers(1, [
            (":method", "GET"), (":scheme", "http"), (":authority", "localhost"), (":path", "/modified"),
            ("x-tier", "gold"), ("x-set", "old"), ("x-add", "original"), ("x-remove", "drop"),
        ], end_stream=True)
        tcp.sendall(client.data_to_send())
        status, headers, body, seen = None, {}, bytearray(), []
        while True:
            data = tcp.recv(16384)
            assert data, "peer closed before modified HTTP/2 response completed"
            for event in client.receive_data(data):
                seen.append(repr(event))
                if isinstance(event, h2.events.ResponseReceived):
                    headers = {name.decode(): value.decode() for name, value in event.headers}
                    status = headers.get(":status")
                elif isinstance(event, h2.events.DataReceived):
                    body.extend(event.data)
                    client.acknowledge_received_data(event.flow_controlled_length, event.stream_id)
                elif isinstance(event, h2.events.StreamEnded):
                    assert status == "200", (status, seen)
                    assert headers.get("x-origin") == "gateway", headers
                    assert body == b"set=fixed;add=original,extra;removed=yes", body
                    tcp.sendall(client.data_to_send())
                    return
            tcp.sendall(client.data_to_send())


def main(binary):
    with tempfile.TemporaryDirectory() as folder, http.server.ThreadingHTTPServer(("127.0.0.1", 0), Origin) as origin:
        origin.drain_started = threading.Event()
        origin.drain_release = threading.Event()
        origin.cancel_started = threading.Event()
        origin.cancel_seen = threading.Event()
        thread = threading.Thread(target=origin.serve_forever, daemon=True)
        thread.start()
        try:
            directory = Path(folder)
            files = certificate(directory)
            public_tls, public_plain, control = port(), port(), port()
            assert len({public_tls, public_plain, control}) == 3
            config = {
                "schema_version": 1,
                "listeners": [
                    {"name": "tls", "address": f"127.0.0.1:{public_tls}", "certificates": [files]},
                    {"name": "clear", "address": f"127.0.0.1:{public_plain}", "h2c": True},
                ],
                "routes": [{"listener": name, "backends": [{"group": "origin"}]} for name in ("tls", "clear")] + [{
                    "listener": "clear", "host": "localhost", "path_prefix": "/modified",
                    "header_matches": [{"name": "X-Tier", "value": "gold"}],
                    "request_header_modifier": {
                        "set": [{"name": "X-Set", "value": "fixed"}],
                        "add": [{"name": "X-Add", "value": "extra"}],
                        "remove": ["X-Remove"],
                    },
                    "response_header_modifier": {"set": [{"name": "X-Origin", "value": "gateway"}]},
                    "backends": [{"group": "origin"}],
                }],
                "backend_groups": [{"name": "origin", "endpoints": [f"127.0.0.1:{origin.server_port}"]}],
                "control": {"socket": f"127.0.0.1:{control}"},
            }
            with serve(binary, config, directory) as process:
                http1 = http.client.HTTPConnection("127.0.0.1", public_plain, timeout=5)
                http1.request("GET", "/ordinary-http1")
                response = http1.getresponse()
                assert response.status == 200
                assert response.read() == b"/ordinary-http1\n" + b"x" * 98304
                http1.close()
                verify_header_modifiers(public_plain)
                # Client cancels after receiving the server's first TLS 1.2 flight.
                # Subsequent connections must still work on the same process.
                context = ssl.create_default_context(cafile=files["cert_file"])
                context.minimum_version = context.maximum_version = ssl.TLSVersion.TLSv1_2
                outgoing = ssl.MemoryBIO()
                client = context.wrap_bio(ssl.MemoryBIO(), outgoing, server_hostname="localhost")
                with contextlib.suppress(ssl.SSLWantReadError):
                    client.do_handshake()
                with socket.create_connection(("127.0.0.1", public_tls), timeout=5) as tcp:
                    tcp.sendall(outgoing.read())
                    assert tcp.recv(4096), "expected TLS server response"
                    tcp.shutdown(socket.SHUT_WR)
                    while tcp.recv(4096):
                        pass
                assert process.poll() is None, "client cancellation stopped the proxy"
                for version in (ssl.TLSVersion.TLSv1_2, ssl.TLSVersion.TLSv1_3):
                    tls = ssl.create_default_context(cafile=files["cert_file"])
                    tls.minimum_version = tls.maximum_version = version
                    tls.set_alpn_protocols(["h2", "http/1.1"])
                    if version == ssl.TLSVersion.TLSv1_3:
                        tls.set_ecdh_curve("prime256v1")
                    with socket.create_connection(("127.0.0.1", public_tls), timeout=5) as tcp:
                        with tls.wrap_socket(tcp, server_hostname="localhost") as secure:
                            assert secure.selected_alpn_protocol() == "h2", version.name
                            exchange(secure, b"https")
                with socket.create_connection(("127.0.0.1", public_plain), timeout=5) as tcp:
                    exchange(tcp, b"http")
                verify_initial_window(public_plain)
                verify_cancel(origin, public_plain)
                verify_drain(binary, origin, public_plain, config["control"]["socket"])
                assert process.wait(timeout=6) == 0
        finally:
            origin.shutdown()
            thread.join()
    print("HTTP/1.1 and h2c autodetection, HTTP/2 ALPN on TLS 1.2 and TLS 1.3, HTTP/2 header modifiers, multiplexing, HTTP/1.1 upstream, and GOAWAY drain passed")


if __name__ == "__main__":
    args = sys.argv[1:]
    if args[:1] == ["--proxy"]:
        args = args[1:]
    if len(args) != 1:
        raise SystemExit("usage: http2_interop.py [--proxy] PROXY_BINARY")
    main(Path(args[0]).resolve())
