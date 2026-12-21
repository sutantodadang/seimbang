#!/usr/bin/env bash
set -euo pipefail

python3 - "${1:-zig-out/bin/seimbang}" <<'PY'
import contextlib
import hashlib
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


class Origin(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        body = self.headers.get("X-Forwarded-Proto", "missing").encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_args):
        pass


def port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def certificate(directory, name, index, key_options):
    cert, key = directory / f"{index}.pem", directory / f"{index}.key"
    subprocess.run([
        "openssl", "req", "-x509", "-newkey", *key_options, "-nodes", "-days", "2",
        "-subj", f"/CN={name}", "-addext", f"subjectAltName=DNS:{name}",
        "-keyout", key, "-out", cert,
    ], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    return {"cert_file": str(cert), "key_file": str(key)}


def peer_fingerprint(path):
    der = ssl.PEM_cert_to_DER_cert(Path(path).read_text())
    return hashlib.sha256(der).hexdigest()


def exchange(port, name, version, cafile, path="/"):
    ctx = ssl.create_default_context(cafile=cafile)
    ctx.minimum_version = ctx.maximum_version = version
    ctx.set_alpn_protocols(["http/1.1"])
    with socket.create_connection(("127.0.0.1", port), timeout=5) as raw:
        with ctx.wrap_socket(raw, server_hostname=name) as conn:
            assert conn.selected_alpn_protocol() == "http/1.1", version.name
            fingerprint = hashlib.sha256(conn.getpeercert(binary_form=True)).hexdigest()
            conn.sendall(f"GET {path} HTTP/1.1\r\nHost: {name}\r\nConnection: close\r\n\r\n".encode())
            parts = []
            while data := conn.recv(8192):
                parts.append(data)
            return fingerprint, b"".join(parts)


binary = Path(sys.argv[1]).resolve()
with tempfile.TemporaryDirectory() as temp, contextlib.ExitStack() as stack:
    directory = Path(temp)
    ec = ["ec", "-pkeyopt", "ec_paramgen_curve:P-256"]
    rsa = ["rsa:2048"]
    first = certificate(directory, "localhost", 1, ec)
    replacement = certificate(directory, "localhost", 2, ec)
    named = {"host": "other.test", **certificate(directory, "other.test", 3, ec)}
    wildcard = {"host": "*.wildcard.test", **certificate(directory, "*.wildcard.test", 6, ec)}
    upstream = certificate(directory, "upstream.test", 4, rsa)
    rsa_listener = {"host": "rsa.test", **certificate(directory, "rsa.test", 5, rsa)}
    traditional_key = directory / "rsa-traditional.key"
    subprocess.run(["openssl", "rsa", "-in", rsa_listener["key_file"], "-traditional", "-out", traditional_key], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    rsa_listener["key_file"] = str(traditional_key)

    origin = stack.enter_context(http.server.ThreadingHTTPServer(("127.0.0.1", 0), Origin))
    origin_tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    origin_tls.load_cert_chain(upstream["cert_file"], upstream["key_file"])
    origin.socket = origin_tls.wrap_socket(origin.socket, server_side=True)
    threading.Thread(target=origin.serve_forever, daemon=True).start()
    stack.callback(origin.shutdown)

    public, control = port(), port()
    while control == public:
        control = port()
    endpoint = f"localhost:{origin.server_port}"
    config = {
        "schema_version": 1,
        "listeners": [{"name": "web", "address": f"127.0.0.1:{public}", "certificates": [first, named, wildcard, rsa_listener]}],
        "routes": [
            {"listener": "web", "backends": [{"group": "verified"}]},
            {"listener": "web", "path_prefix": "/wrong-name", "backends": [{"group": "wrong-name"}]},
            {"listener": "web", "path_prefix": "/wrong-ca", "backends": [{"group": "wrong-ca"}]},
        ],
        "backend_groups": [
            {"name": "verified", "protocol": "https", "endpoints": [endpoint], "server_name": "upstream.test", "ca_file": upstream["cert_file"]},
            {"name": "wrong-name", "protocol": "https", "endpoints": [endpoint], "server_name": "different.test", "ca_file": upstream["cert_file"]},
            {"name": "wrong-ca", "protocol": "https", "endpoints": [endpoint], "server_name": "upstream.test", "ca_file": first["cert_file"]},
        ],
        "control": {"socket": f"127.0.0.1:{control}"},
        "limits": {"header_timeout_ms": 1000},
    }
    path = directory / "config.json"
    path.write_text(json.dumps(config))
    subprocess.run([binary, "check", "--config", path], check=True)
    proc = subprocess.Popen([binary, "serve", "--config", path])

    def command(name):
        return subprocess.run([binary, name, "--socket", f"127.0.0.1:{control}"], capture_output=True, timeout=5)

    try:
        deadline = time.monotonic() + 6
        while command("status").returncode:
            assert proc.poll() is None and time.monotonic() < deadline
            time.sleep(0.03)
        for version in (ssl.TLSVersion.TLSv1_2, ssl.TLSVersion.TLSv1_3):
            fingerprint, response = exchange(public, "localhost", version, first["cert_file"])
            assert fingerprint == peer_fingerprint(first["cert_file"])
            assert b" 200 " in response and response.endswith(b"https"), response
        assert exchange(public, "other.test", ssl.TLSVersion.TLSv1_3, named["cert_file"])[0] == peer_fingerprint(named["cert_file"])
        assert exchange(public, "api.wildcard.test", ssl.TLSVersion.TLSv1_3, wildcard["cert_file"])[0] == peer_fingerprint(wildcard["cert_file"])
        assert exchange(public, "rsa.test", ssl.TLSVersion.TLSv1_3, rsa_listener["cert_file"])[0] == peer_fingerprint(rsa_listener["cert_file"])

        for path_error in ("/wrong-name", "/wrong-ca"):
            response = exchange(public, "localhost", ssl.TLSVersion.TLSv1_3, first["cert_file"], path_error)[1]
            assert b" 502 " in response, response

        config["listeners"][0]["certificates"][0] = {**first, "key_file": replacement["key_file"]}
        path.write_text(json.dumps(config))
        rejected = command("reload")
        assert rejected.returncode != 0 and "CertificateKeyMismatch" in json.loads(rejected.stdout)["error"], rejected
        assert exchange(public, "localhost", ssl.TLSVersion.TLSv1_3, first["cert_file"])[0] == peer_fingerprint(first["cert_file"])

        config["listeners"][0]["certificates"][0] = replacement
        path.write_text(json.dumps(config))
        rotated = command("reload")
        assert rotated.returncode == 0 and json.loads(rotated.stdout)["generation"] == 2, rotated
        assert exchange(public, "localhost", ssl.TLSVersion.TLSv1_3, replacement["cert_file"])[0] == peer_fingerprint(replacement["cert_file"])

        # Pin the generation with an incomplete ClientHello, rotate, then finish the old handshake.
        old_context = ssl.create_default_context(cafile=replacement["cert_file"])
        old_context.set_alpn_protocols(["http/1.1"])
        incoming, outgoing = ssl.MemoryBIO(), ssl.MemoryBIO()
        old_ssl = old_context.wrap_bio(incoming, outgoing, server_hostname="localhost")
        try:
            old_ssl.do_handshake()
            raise AssertionError("ClientHello should wait for ServerHello")
        except ssl.SSLWantReadError:
            pass
        hello = outgoing.read()
        old_der_fp = peer_fingerprint(replacement["cert_file"])
        with socket.create_connection(("127.0.0.1", public), timeout=3) as pinned:
            pinned.sendall(hello[:7])
            time.sleep(0.1)
            config["listeners"][0]["certificates"][0] = first
            path.write_text(json.dumps(config))
            rotated_again = command("reload")
            assert rotated_again.returncode == 0 and json.loads(rotated_again.stdout)["generation"] == 3, rotated_again
            pinned.sendall(hello[7:])
            pinned.settimeout(3)
            while True:
                try:
                    old_ssl.do_handshake()
                    break
                except ssl.SSLWantReadError:
                    while True:
                        pending = outgoing.read()
                        if not pending:
                            break
                        pinned.sendall(pending)
                    data = pinned.recv(4096)
                    assert data, "in-flight handshake closed after rotation"
                    incoming.write(data)
            pending = outgoing.read()
            if pending:
                pinned.sendall(pending)
            assert hashlib.sha256(old_ssl.getpeercert(binary_form=True)).hexdigest() == old_der_fp
            old_ssl.write(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            pinned.sendall(outgoing.read())
            response = b""
            while True:
                # Drain buffered plaintext before asking the socket for more records.
                try:
                    chunk = old_ssl.read(32)  # Exercise multiple reads per TLS record.
                except ssl.SSLWantReadError:
                    pending = outgoing.read()
                    if pending:
                        pinned.sendall(pending)
                    data = pinned.recv(4096)
                    if not data:
                        break
                    incoming.write(data)
                    continue
                except ssl.SSLZeroReturnError:
                    break
                if not chunk:
                    break
                response += chunk
            assert b" 200 " in response and response.endswith(b"https"), response
        assert exchange(public, "localhost", ssl.TLSVersion.TLSv1_3, first["cert_file"])[0] == peer_fingerprint(first["cert_file"])

        config["listeners"][0]["certificates"][0] = {**first, "key_file": replacement["key_file"]}
        path.write_text(json.dumps(config))
        rejected_again = command("reload")
        assert rejected_again.returncode != 0 and "CertificateKeyMismatch" in json.loads(rejected_again.stdout)["error"], rejected_again
        assert exchange(public, "localhost", ssl.TLSVersion.TLSv1_3, first["cert_file"])[0] == peer_fingerprint(first["cert_file"])

        with socket.create_connection(("127.0.0.1", public), timeout=3) as slow:
            started = time.monotonic()
            alert = slow.recv(64)
            if alert:
                assert alert[0] == 21 and slow.recv(64) == b"", alert
            assert 0.5 <= time.monotonic() - started < 3, "handshake must close near its configured one-second deadline"
        print("TLS 1.2/1.3, SNI, HTTP/1.1, verified upstream, rejected reload, rotation, and handshake deadline passed")
    finally:
        try:
            if proc.poll() is None:
                command("shutdown")
            proc.wait(timeout=6)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=3)
PY
