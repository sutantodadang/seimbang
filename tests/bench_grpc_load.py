"""Smoke the unary and bidi gRPC benchmark generators against independent origins."""

from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import subprocess
import sys
import threading
import time

import grpc

sys.path.insert(0, str(Path(__file__).resolve().parent))
from grpc_interop import Origin

GENERATOR = Path(__file__).resolve().parents[1] / "scripts" / "bench" / "grpc_load.py"


def run_generator(target, mode, rate):
    result = subprocess.run(
        [
            sys.executable,
            str(GENERATOR),
            "--target",
            target,
            "--mode",
            mode,
            "--duration",
            "2",
            "--concurrency",
            "2",
            "--rate",
            str(rate),
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=15,
    )
    return json.loads(result.stdout)


class DelayedDuplex:
    def __init__(self, delay_s):
        self.delay_s = delay_s
        self.pool = ThreadPoolExecutor(max_workers=4)
        self.server = grpc.server(self.pool)
        self.server.add_generic_rpc_handlers(
            (
                grpc.method_handlers_generic_handler(
                    "e2e.Echo",
                    {
                        "Duplex": grpc.stream_stream_rpc_method_handler(self.duplex),
                        "Unary": grpc.unary_unary_rpc_method_handler(self.unary),
                    },
                ),
            )
        )
        self.port = self.server.add_insecure_port("127.0.0.1:0")
        self.server.start()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.server.stop(0).wait(3)
        self.pool.shutdown(wait=True)

    def duplex(self, requests, _context):
        for request in requests:
            time.sleep(self.delay_s)
            yield request

    def unary(self, request, _context):
        time.sleep(self.delay_s)
        return request


def main():
    with Origin("bench-origin") as origin:
        for mode in ("unary", "streaming"):
            metrics = run_generator(f"127.0.0.1:{origin.port}", mode, 10)
            assert metrics["completed"] > 0, metrics
            assert metrics["errors"] == 0, metrics
            assert metrics["offered_rate"] == 10, metrics
            assert 15 <= metrics["completed"] <= 25, metrics
            assert metrics["round_trip_ms_p50"] is not None, metrics

    # Deliberate request pacing must show large response intervals with quick round trips.
    with Origin("paced-origin") as origin:
        metrics = run_generator(f"127.0.0.1:{origin.port}", "streaming", 20)
        assert metrics["errors"] == 0, metrics
        assert metrics["latency_ms_p50"] >= 60, metrics
        assert metrics["round_trip_ms_p50"] < 30, metrics

    # Delayed replies must show large round trips, not just paced intervals.
    with DelayedDuplex(0.06) as origin:
        metrics = run_generator(f"127.0.0.1:{origin.port}", "unary", 10)
        assert metrics["errors"] == 0, metrics
        assert metrics["round_trip_ms_p50"] >= 40, metrics
        metrics = run_generator(f"127.0.0.1:{origin.port}", "streaming", 20)
        assert metrics["errors"] == 0, metrics
        assert metrics["latency_ms_p50"] >= 40, metrics
        assert metrics["round_trip_ms_p50"] >= 40, metrics
    print("gRPC paced and delayed benchmark generators passed")


if __name__ == "__main__":
    main()
