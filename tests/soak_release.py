"""Soak HTTP/1.1, gRPC, reloads, endpoint churn, and TLS rotation for two hours."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import hashlib
import http.client
import http.server
import json
from pathlib import Path
from queue import Queue
import socket
import ssl
import subprocess
import tempfile
import threading
import time

import grpc

from grpc_interop import Origin as GrpcOrigin, SERVICE
from http2_interop import certificate, port, serve
from soak import BODY, Origin as HttpOrigin, sample

CHURN_BODY = b"seimbang alternate origin\n"


class ChurnOrigin(HttpOrigin):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Length", str(len(CHURN_BODY)))
        self.end_headers()
        self.wfile.write(CHURN_BODY)


def report(**fields):
    print(json.dumps(fields), flush=True)


def run(args, directory, http_origin, churn_origin, clear, secure):
    first = certificate(directory)
    rotated = directory / "rotated"
    rotated.mkdir()
    second = certificate(rotated)
    certs = (first, second)
    fingerprints = tuple(hashlib.sha256(ssl.PEM_cert_to_DER_cert(Path(files["cert_file"]).read_text())).digest() for files in certs)
    trust = "\n".join(Path(item["cert_file"]).read_text() for item in certs)
    https, h2c, control = port(), port(), port()
    assert len({https, h2c, control}) == 3
    control_socket = f"127.0.0.1:{control}"
    config = {
        "schema_version": 1,
        "listeners": [
            {"name": "tls", "address": f"127.0.0.1:{https}", "certificates": [first]},
            {"name": "h2c", "address": f"127.0.0.1:{h2c}", "h2c": True},
        ],
        "routes": [
            {"listener": "tls", "backends": [{"group": "http"}]},
            {"listener": "tls", "grpc_service": SERVICE, "backends": [{"group": "grpc"}]},
            {"listener": "h2c", "grpc_service": SERVICE, "backends": [{"group": "grpc"}]},
        ],
        "backend_groups": [
            {"name": "http", "endpoints": [f"127.0.0.1:{http_origin.server_port}"]},
            {"name": "grpc", "protocol": "h2c", "endpoints": [f"127.0.0.1:{clear.port}"]},
            {"name": "grpc_tls", "protocol": "h2_tls", "endpoints": [f"127.0.0.1:{secure.port}"],
             "server_name": "localhost", "ca_file": secure.files["cert_file"]},
        ],
        "control": {"socket": control_socket},
        "limits": {"header_timeout_ms": 1200, "idle_timeout_ms": 3000},
    }
    counts = Counter()
    lock = threading.Lock()
    stop = threading.Event()
    failures = Queue()
    pace = 1 / args.rate
    credentials = grpc.ssl_channel_credentials(trust.encode())

    def record(kind):
        with lock:
            counts[kind] += 1

    def traffic(fn):
        try:
            fn()
        except Exception as error:
            failures.put(error)
            stop.set()

    def http_requests():
        connection = http.client.HTTPSConnection("localhost", https, context=ssl.create_default_context(cadata=trust), timeout=5)
        try:
            while not stop.is_set():
                connection.request("GET", "/")
                response = connection.getresponse()
                body = response.read()
                if response.status != 200 or body not in (BODY, CHURN_BODY):
                    raise RuntimeError(f"unexpected HTTP response {response.status}")
                record("https")
                record("http_primary" if body == BODY else "http_churn")
                stop.wait(pace)
        finally:
            connection.close()

    def rpc_requests(tls):
        channel = grpc.secure_channel(f"localhost:{https}", credentials) if tls else grpc.insecure_channel(f"127.0.0.1:{h2c}")
        with channel:
            unary = channel.unary_unary(f"/{SERVICE}/Unary")
            while not stop.is_set():
                response = unary(b"pulse", timeout=5)
                if response not in (b"clear:pulse", b"secure:pulse"):
                    raise RuntimeError(f"unexpected RPC response {response!r}")
                record("grpc_tls" if tls else "grpc_h2c")
                stop.wait(pace)

    def streaming():
        with grpc.secure_channel(f"localhost:{https}", credentials) as channel:
            def messages():
                while not stop.is_set():
                    yield b"-stream"
                    stop.wait(0.25)

            replies = channel.stream_stream(f"/{SERVICE}/Duplex")(messages(), timeout=args.duration + 30)
            for response in replies:
                if response not in (b"clear-stream", b"secure-stream"):
                    raise RuntimeError(f"unexpected stream response {response!r}")
                record("grpc_bidi")
            if not stop.is_set():
                raise RuntimeError("bidirectional RPC ended during the soak")

    def ctl(command, success=True):
        result = subprocess.run([args.proxy, command, "--socket", control_socket], capture_output=True, timeout=5)
        if (result.returncode == 0) != success:
            raise RuntimeError(f"{command} returned {result.returncode}: {result.stdout!r} {result.stderr!r}")
        return json.loads(result.stdout)

    def change(index, expected_generation):
        config_file = directory / "proxy.json"
        temp = directory / "proxy.next"
        config["listeners"][0]["certificates"] = [certs[index]]
        config["backend_groups"][0]["endpoints"] = [
            f"127.0.0.1:{http_origin.server_port if index == 0 else churn_origin.server_port}"
        ]
        for route in config["routes"][1:]:
            route["backends"][0]["group"] = "grpc_tls" if index else "grpc"
        invalid = dict(config, schema_version=999)
        temp.write_text(json.dumps(invalid))
        temp.replace(config_file)
        ctl("reload", success=False)
        assert ctl("status")["generation"] == expected_generation
        temp.write_text(json.dumps(config))
        temp.replace(config_file)
        assert ctl("reload")["generation"] == expected_generation + 1
        ssl_context = ssl.create_default_context(cadata=trust)
        ssl_context.set_alpn_protocols(["h2"])
        with socket.create_connection(("127.0.0.1", https), timeout=4) as raw:
            with ssl_context.wrap_socket(raw, server_hostname="localhost") as tls:
                assert tls.selected_alpn_protocol() == "h2"
                assert hashlib.sha256(tls.getpeercert(binary_form=True)).digest() == fingerprints[index]
        # Exercise both a premature disconnect and the handshake deadline.
        with socket.create_connection(("127.0.0.1", https), timeout=4):
            pass
        with socket.create_connection(("127.0.0.1", https), timeout=4) as raw:
            received = raw.recv(64)
            if received:
                assert received[0] == 21
                while raw.recv(64):
                    pass
        slow_context = ssl.create_default_context(cadata=trust)
        with socket.create_connection(("127.0.0.1", https), timeout=4) as raw:
            with slow_context.wrap_socket(raw, server_hostname="localhost") as tls:
                tls.settimeout(4)
                tls.sendall(b"GET / HTTP/1.1\r\nHost: localhost\r\nX-Slow:")
                response = tls.recv(256)
                assert not response or b" 408 " in response
        report(event="churn", generation=expected_generation + 1, certificate=index,
               http_endpoint="primary" if index == 0 else "alternate", slow_header="bounded")

    with serve(args.proxy, config, directory) as proxy:
        start = time.monotonic()
        deadline = start + args.duration
        generation = 1
        index = 0
        idle = sample(proxy.pid, start)
        peak_rss = idle["rss_kib"]
        peak_fds = idle["fds"]
        report(event="start", duration_s=args.duration, rate_per_worker=args.rate, **idle)
        next_churn = start + args.churn_interval
        with ThreadPoolExecutor(max_workers=4) as executor:
            for fn in (http_requests, lambda: rpc_requests(True), lambda: rpc_requests(False), streaming):
                executor.submit(traffic, fn)
            try:
                while not stop.is_set() and time.monotonic() < deadline:
                    target = min(deadline, next_churn, time.monotonic() + args.sample_interval)
                    if stop.wait(target - time.monotonic()):
                        break
                    if time.monotonic() >= next_churn and time.monotonic() < deadline:
                        index ^= 1
                        change(index, generation)
                        generation += 1
                        next_churn = time.monotonic() + args.churn_interval
                    stats = sample(proxy.pid, start)
                    peak_rss = max(peak_rss, stats["rss_kib"])
                    peak_fds = max(peak_fds, stats["fds"])
                    with lock:
                        report(event="sample", requests=dict(counts), **stats)
                    if stats["rss_kib"] > args.max_rss_kib or stats["fds"] > args.max_fds:
                        raise RuntimeError(f"resource limit exceeded: {stats}")
            finally:
                stop.set()
        if not failures.empty():
            raise failures.get_nowait()
        expected = {"https", "http_primary", "http_churn", "grpc_tls", "grpc_h2c", "grpc_bidi"}
        if set(counts) != expected or generation == 1:
            raise RuntimeError("soak did not exercise every protocol, both HTTP endpoints, and a reload")
        time.sleep(0.25)
        recovered = sample(proxy.pid, start)
        if recovered["fds"] > idle["fds"] + 8:
            raise RuntimeError(f"file descriptors did not recover: {idle['fds']} -> {recovered['fds']}")
    report(event="passed", duration_s=args.duration, requests=dict(counts), reloads=generation - 1,
           peak_rss_kib=peak_rss, peak_fds=peak_fds, recovered_fds=recovered["fds"], shutdown="ok")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--proxy", required=True, type=lambda value: Path(value).resolve())
    parser.add_argument("--duration", type=int, default=7200)
    parser.add_argument("--churn-interval", type=int, default=300)
    parser.add_argument("--sample-interval", type=int, default=15)
    parser.add_argument("--rate", type=int, default=4)
    parser.add_argument("--max-rss-kib", type=int, default=131072)
    parser.add_argument("--max-fds", type=int, default=256)
    args = parser.parse_args()
    if min(args.rate, args.sample_interval, args.churn_interval, args.max_rss_kib, args.max_fds) <= 0 or args.duration <= args.churn_interval + 2:
        parser.error("limits must be positive and duration must allow at least one complete churn cycle")
    with tempfile.TemporaryDirectory() as temp, \
            http.server.ThreadingHTTPServer(("127.0.0.1", 0), HttpOrigin) as http_origin, \
            http.server.ThreadingHTTPServer(("127.0.0.1", 0), ChurnOrigin) as churn_origin:
        directory = Path(temp)
        backend = directory / "backend"
        backend.mkdir()
        files = certificate(backend)
        thread = threading.Thread(target=http_origin.serve_forever, daemon=True)
        churn_thread = threading.Thread(target=churn_origin.serve_forever, daemon=True)
        thread.start()
        churn_thread.start()
        try:
            with GrpcOrigin("clear") as clear, GrpcOrigin("secure", files) as secure:
                run(args, directory, http_origin, churn_origin, clear, secure)
        finally:
            http_origin.shutdown()
            churn_origin.shutdown()
            thread.join()
            churn_thread.join()


if __name__ == "__main__":
    main()
