"""Exercise Gateway API header modifiers through the real Linux proxy."""

import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import socket
import subprocess
import tempfile
import threading
import time
import urllib.request


def free_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


class Origin(BaseHTTPRequestHandler):
    def do_GET(self):
        body = f"set={self.headers.get('X-Set')};add={self.headers.get('X-Add')};removed={'yes' if self.headers.get('X-Remove') is None else 'no'}".encode()
        self.send_response(200)
        self.send_header("X-Origin", "original")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_args):
        pass


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--proxy", type=Path, required=True)
    binary = parser.parse_args().proxy.resolve()
    origin = ThreadingHTTPServer(("127.0.0.1", 0), Origin)
    threading.Thread(target=origin.serve_forever, daemon=True).start()
    listen = free_port()
    with tempfile.TemporaryDirectory() as temp:
        config = Path(temp) / "config.json"
        control = str(Path(temp) / "control.sock")
        config.write_text(json.dumps({
            "schema_version": 1,
            "listeners": [{"name": "web", "address": f"127.0.0.1:{listen}"}],
            "routes": [{
                "listener": "web", "host": "localhost", "path_prefix": "/",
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
            "control": {"socket": control},
        }))
        process = subprocess.Popen([str(binary), "serve", "--config", str(config)], stdout=subprocess.DEVNULL)
        try:
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                status = subprocess.run([str(binary), "status", "--socket", control], capture_output=True)
                if status.returncode == 0:
                    break
                time.sleep(0.05)
            else:
                raise AssertionError("proxy failed to start")
            request = urllib.request.Request(
                f"http://127.0.0.1:{listen}/",
                headers={"Host": "localhost", "X-Tier": "gold", "X-Set": "old", "X-Add": "original", "X-Remove": "drop"},
            )
            with urllib.request.urlopen(request, timeout=5) as response:
                assert response.headers["X-Origin"] == "gateway", response.headers
                assert response.read() == b"set=fixed;add=original,extra;removed=yes"
        finally:
            subprocess.run([str(binary), "shutdown", "--socket", control], capture_output=True, timeout=5)
            process.wait(timeout=5)
            origin.shutdown()
            origin.server_close()
    print("HTTPRoute header match and request/response header modifiers passed")


if __name__ == "__main__":
    main()
