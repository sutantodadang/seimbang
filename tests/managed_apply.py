"""Exercise managed cold start and private Unix-socket generation delivery."""

import http.server
import http.client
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
        body = self.server.body
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_args):
        pass


def free_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def request(port, path, secure=False):
    connection_type = http.client.HTTPSConnection if secure else http.client.HTTPConnection
    kwargs = {"context": ssl._create_unverified_context()} if secure else {}
    connection = connection_type("127.0.0.1", port, timeout=2, **kwargs)
    try:
        connection.request("GET", path, headers={"Host": "localhost"})
        response = connection.getresponse()
        return response.status, response.read()
    finally:
        connection.close()


def request_fails(port, secure=False):
    try:
        status, _ = request(port, "/", secure=secure)
    except (OSError, ssl.SSLError, http.client.HTTPException):
        return
    raise AssertionError(f"TLS listener accepted traffic without certificate: HTTP {status}")


def send_snapshot(socket_path, generation, snapshot):
    payload = json.dumps(snapshot).encode()
    with socket.socket(socket.AF_UNIX) as stream:
        stream.settimeout(5)
        stream.connect(socket_path)
        stream.sendall(f"apply {generation} {len(payload)}\n".encode() + payload)
        reply = bytearray()
        while not reply.endswith(b"\n"):
            chunk = stream.recv(4096)
            assert chunk, "managed apply closed before acknowledgement"
            reply.extend(chunk)
    return json.loads(reply)


def certificate(directory):
    cert = directory / "managed.pem"
    key = directory / "managed.key"
    subprocess.run(
        [
            "openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256",
            "-nodes", "-days", "2", "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost",
            "-keyout", key, "-out", cert,
        ],
        check=True,
        capture_output=True,
    )
    return cert.read_text(), key.read_text()


def apply(binary, socket_path, generation, config_path, expected_ok):
    result = subprocess.run(
        [binary, "apply", "--socket", socket_path, "--generation", str(generation), "--config", str(config_path)],
        capture_output=True,
        text=True,
        timeout=5,
    )
    assert (result.returncode == 0) == expected_ok, (result.returncode, result.stdout, result.stderr)
    return json.loads(result.stdout)


def status(binary, socket_path):
    result = subprocess.run(
        [binary, "status", "--socket", socket_path], capture_output=True, text=True, timeout=5
    )
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)


def config(public, admin, probe, control, upstream):
    return {
        "schema_version": 1,
        "listeners": [{"name": "web", "address": f"127.0.0.1:{public}"}],
        "routes": [{"listener": "web", "host": "localhost", "backends": [{"group": "origin"}]}],
        "backend_groups": [{"name": "origin", "endpoints": [upstream]}],
        "admin": {"address": f"127.0.0.1:{admin}"},
        "probe": {"address": f"127.0.0.1:{probe}"},
        "control": {"socket": control},
    }


def main(binary):
    binary = str(Path(binary).resolve())
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        origins = []
        threads = []
        for label in (b"origin-a", b"origin-b"):
            origin = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Origin)
            origin.body = label
            thread = threading.Thread(target=origin.serve_forever, daemon=True)
            thread.start()
            origins.append(origin)
            threads.append(thread)

        public, admin, probe = free_port(), free_port(), free_port()
        control = str(root / "control.sock")
        config_path = root / "config.json"
        current = config(public, admin, probe, control, f"127.0.0.1:{origins[0].server_port}")
        config_path.write_text(json.dumps(current))
        proxy = subprocess.Popen([binary, "serve", "--config", str(config_path), "--managed"])
        try:
            deadline = time.monotonic() + 5
            while not Path(control).exists() and time.monotonic() < deadline and proxy.poll() is None:
                time.sleep(0.05)
            assert Path(control).exists() and proxy.poll() is None, "managed proxy did not start"

            conflict_path = root / "conflict.json"
            conflict_path.write_text(json.dumps(config(free_port(), free_port(), free_port(), control, f"127.0.0.1:{origins[0].server_port}")))
            conflict = subprocess.run([binary, "serve", "--config", str(conflict_path)], capture_output=True, text=True, timeout=5)
            assert conflict.returncode != 0, "second proxy replaced active control socket"
            assert status(binary, control)["generation"] == 1, "active proxy control socket stopped responding"

            assert request(admin, "/readyz")[0] == 503
            assert request(probe, "/livez") == (200, b"ok\n")
            assert request(probe, "/readyz")[0] == 503
            assert request(probe, "/api/v1/status")[0] == 404
            assert request(public, "/")[0] == 503

            secret = "managed-config-secret-must-not-leak"
            config_path.write_text(json.dumps({"schema_version": 999, "private": secret}))
            rejected = apply(binary, control, 2, config_path, expected_ok=False)
            assert secret not in json.dumps(rejected)
            assert request(admin, "/readyz")[0] == 503
            rejected_status = status(binary, control)
            assert rejected_status["generation"] == 1 and rejected_status["rejected"]
            assert secret not in json.dumps(rejected_status)

            current["backend_groups"][0]["endpoints"] = [f"127.0.0.1:{origins[1].server_port}"]
            config_path.write_text(json.dumps(current))
            applied = apply(binary, control, 2, config_path, expected_ok=True)
            assert applied["generation"] == 2
            assert request(admin, "/readyz")[0] == 200
            assert request(probe, "/readyz") == (200, b"ready\n")
            switched = request(public, "/")
            assert switched == (200, b"origin-b"), switched

            duplicate = apply(binary, control, 2, config_path, expected_ok=True)
            assert duplicate["duplicate"] is True
            assert apply(binary, control, 1, config_path, expected_ok=False)["error"] == "stale generation"

            cert_pem, key_pem = certificate(root)
            current["listeners"][0]["tls"] = True
            current["listeners"][0]["certificates"] = [{"cert_pem": cert_pem, "key_pem": key_pem}]
            activated_tls = send_snapshot(control, 3, current)
            assert activated_tls["generation"] == 3
            assert request(public, "/", secure=True) == (200, b"origin-b")
            assert key_pem not in config_path.read_text(), "managed TLS key reached config file"
            operator_status = request(admin, "/api/v1/status")[1]
            assert key_pem.encode() not in operator_status

            current["backend_groups"][0]["endpoints"] = [f"127.0.0.1:{origins[0].server_port}"]
            rollback = send_snapshot(control, 4, current)
            assert rollback["generation"] == 4
            assert request(public, "/", secure=True) == (200, b"origin-a")

            removed_tls = {**current, "listeners": [{**current["listeners"][0], "certificates": []}]}
            removed = send_snapshot(control, 5, removed_tls)
            assert removed["generation"] == 5
            request_fails(public, secure=True)
            request_fails(public)
            restored = send_snapshot(control, 6, current)
            assert restored["generation"] == 6
            assert request(public, "/", secure=True) == (200, b"origin-a")

            withdrawn = dict(current)
            withdrawn["routes"] = []
            withdrawn["backend_groups"] = []
            removed = send_snapshot(control, 7, withdrawn)
            assert removed["generation"] == 7
            assert request(public, "/", secure=True)[0] == 404
        finally:
            if proxy.poll() is None:
                subprocess.run([binary, "shutdown", "--socket", control], capture_output=True, timeout=5)
                proxy.wait(timeout=5)
            for origin in origins:
                origin.shutdown()
            for thread in threads:
                thread.join(timeout=2)
        print("managed cold start, active and stale control sockets, bounded apply, PEM TLS activation, duplicate, stale generation, rollback, and withdrawal passed")


if __name__ == "__main__":
    main(sys.argv[1])
