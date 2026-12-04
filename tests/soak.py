"""Run a Linux HTTP/1.1 loopback soak with an isolated origin and proxy."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import http.client
import http.server
import json
import math
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import threading
import time


BODY = b"thebalancer soak\n"


class Origin(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def setup(self):
        self.request.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        super().setup()

    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Length", str(len(BODY)))
        self.end_headers()
        self.wfile.write(BODY)

    def log_message(self, *_args):
        pass


def unused_ports():
    with socket.socket() as public, socket.socket() as control:
        public.bind(("127.0.0.1", 0))
        control.bind(("127.0.0.1", 0))
        return public.getsockname()[1], control.getsockname()[1]


def sample(pid, started):
    proc = Path(f"/proc/{pid}")
    status = dict(line.split(":", 1) for line in (proc / "status").read_text().splitlines())
    stat = (proc / "stat").read_text().rsplit(")", 1)[1].split()
    return {
        "elapsed_s": round(time.monotonic() - started, 3),
        "rss_kib": int(status["VmRSS"].split()[0]),
        "fds": len(list((proc / "fd").iterdir())),
        "threads": int(status["Threads"]),
        "cpu_s": (int(stat[11]) + int(stat[12])) / os.sysconf("SC_CLK_TCK"),
    }


def load(port, deadline, stop):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
    latencies = Counter()
    try:
        while time.monotonic() < deadline and not stop.is_set():
            started = time.perf_counter_ns()
            connection.request("GET", "/")
            response = connection.getresponse()
            if response.status != 200 or response.read() != BODY:
                raise RuntimeError(f"unexpected upstream response HTTP {response.status}")
            latencies[math.ceil((time.perf_counter_ns() - started) / 100_000)] += 1
        return latencies
    except Exception:
        stop.set()
        raise
    finally:
        connection.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--proxy", type=Path, required=True)
    parser.add_argument("--duration", type=int, default=60)
    parser.add_argument("--clients", type=int, default=16)
    parser.add_argument("--max-threads", type=int, help="fail if observed proxy OS threads exceed this budget")
    args = parser.parse_args()
    if min(args.duration, args.clients) < 1:
        parser.error("duration and clients must be positive")

    binary = args.proxy.resolve()
    with tempfile.TemporaryDirectory() as directory, http.server.ThreadingHTTPServer(("127.0.0.1", 0), Origin) as origin:
        origin_thread = threading.Thread(target=origin.serve_forever, daemon=True)
        origin_thread.start()
        public, control = unused_ports()
        control_address = f"127.0.0.1:{control}"
        config = Path(directory) / "proxy.json"
        config.write_text(json.dumps({
            "schema_version": 1,
            "listeners": [{"name": "web", "address": f"127.0.0.1:{public}"}],
            "routes": [{"listener": "web", "backends": [{"group": "origin"}]}],
            "backend_groups": [{"name": "origin", "endpoints": [f"127.0.0.1:{origin.server_port}"]}],
            "control": {"socket": control_address},
        }))
        proxy = subprocess.Popen([binary, "serve", "--config", config])
        stop = threading.Event()
        try:
            startup_deadline = time.monotonic() + 5
            while True:
                result = subprocess.run([binary, "status", "--socket", control_address], capture_output=True, timeout=5)
                if result.returncode == 0:
                    break
                if proxy.poll() is not None or time.monotonic() >= startup_deadline:
                    raise RuntimeError(f"proxy startup failed: {result.stderr.decode()}")
                time.sleep(0.05)
            started = time.monotonic()
            idle = sample(proxy.pid, started)
            samples = [idle]
            print(json.dumps(idle), flush=True)
            deadline = started + args.duration
            with ThreadPoolExecutor(max_workers=args.clients) as executor:
                requests = [executor.submit(load, public, deadline, stop) for _ in range(args.clients)]
                while stop.wait(min(5, max(0, deadline - time.monotonic()))) is False:
                    current = sample(proxy.pid, started)
                    samples.append(current)
                    print(json.dumps(current), flush=True)
                    if time.monotonic() >= deadline:
                        break
                histogram = Counter()
                for request in requests:
                    histogram.update(request.result())
            count = histogram.total()
            if count == 0:
                raise RuntimeError("no requests completed")
            p99_rank = math.ceil(count * 0.99)
            covered = 0
            for bucket, hits in sorted(histogram.items()):
                covered += hits
                if covered >= p99_rank:
                    break
            subprocess.run([binary, "shutdown", "--socket", control_address], check=True, capture_output=True, timeout=5)
            if proxy.wait(timeout=5) != 0:
                raise RuntimeError("proxy did not shut down cleanly")
            peak_threads = max(item["threads"] for item in samples)
            print(json.dumps({
                "duration_s": args.duration, "clients": args.clients, "requests": count,
                "requests_per_s": round(count / args.duration, 1), "p99_ms_upper_bound": bucket / 10,
                "errors": 0, "idle_rss_kib": idle["rss_kib"],
                "peak_sampled_rss_kib": max(item["rss_kib"] for item in samples),
                "peak_sampled_fds": max(item["fds"] for item in samples),
                "peak_sampled_threads": peak_threads,
                "cpu_s": round(samples[-1]["cpu_s"] - idle["cpu_s"], 2), "shutdown": "ok",
            }))
            if args.max_threads is not None and peak_threads > args.max_threads:
                raise RuntimeError(f"observed {peak_threads} proxy threads, budget {args.max_threads}")
        finally:
            if proxy.poll() is None:
                proxy.kill()
                proxy.wait(timeout=5)
            origin.shutdown()
            origin_thread.join()


if __name__ == "__main__":
    main()
