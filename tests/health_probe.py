"""Verify independent active health scheduling and generation-pinned late results."""

import http.client
import http.server
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time

from http2_interop import port, serve


class FastOrigin(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, *_args):
        pass


class SlowOrigin(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        time.sleep(1.5)
        self.send_response(503)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, *_args):
        pass


def start(handler):
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def request(port):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
    try:
        connection.request("GET", "/", headers={"Host": "localhost"})
        response = connection.getresponse()
        response.read()
        return response.status
    finally:
        connection.close()


def make_config(public, control, endpoints, interval_ms):
    return {
        "schema_version": 1,
        "listeners": [{"name": "web", "address": f"127.0.0.1:{public}"}],
        "routes": [{"listener": "web", "host": "localhost", "path_prefix": "/", "backends": [{"group": "origin"}]}],
        "backend_groups": [{
            "name": "origin",
            "endpoints": endpoints,
            "health": {"path": "/", "interval_ms": interval_ms},
        }],
        "control": {"socket": f"127.0.0.1:{control}"},
        "limits": {"connect_timeout_ms": 500, "header_timeout_ms": 1000},
    }


def main(binary):
    with tempfile.TemporaryDirectory() as folder:
        directory = Path(folder)
        fast, slow = start(FastOrigin), start(SlowOrigin)
        try:
            public, control = port(), port()
            config = make_config(public, control, [f"127.0.0.1:{slow.server_port}"], 1500)
            with serve(binary, config, directory):
                time.sleep(0.2)
                config = make_config(
                    public,
                    control,
                    [f"127.0.0.1:{slow.server_port}", f"127.0.0.1:{fast.server_port}"],
                    1000,
                )
                (directory / "proxy.json").write_text(json.dumps(config), encoding="utf-8")
                reloaded = subprocess.run(
                    [binary, "reload", "--socket", f"127.0.0.1:{control}"],
                    capture_output=True,
                    text=True,
                    timeout=5,
                )
                assert reloaded.returncode == 0, reloaded.stdout + reloaded.stderr
                deadline = time.monotonic() + 1.0
                while time.monotonic() < deadline:
                    try:
                        if request(public) == 200:
                            break
                    except OSError:
                        pass
                    time.sleep(0.05)
                else:
                    raise AssertionError("healthy endpoint was blocked by stalled sibling probe")
                time.sleep(1.2)
                assert request(public) == 200
        finally:
            for server in (slow, fast):
                server.shutdown()
                server.server_close()
    print("Active health probes run concurrently with per-endpoint due times and generation isolation")


if __name__ == "__main__":
    args = sys.argv[1:]
    if args[:1] == ["--proxy"]:
        args = args[1:]
    if len(args) != 1:
        raise SystemExit("usage: health_probe.py [--proxy] PROXY_BINARY")
    main(str(Path(args[0]).resolve()))
