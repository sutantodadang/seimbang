#!/usr/bin/env python3
"""Small grpcio load generator for Seimbang benchmark scenarios."""
import argparse
from collections import deque
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import statistics
import threading
import time

import grpc


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--target", required=True)
    parser.add_argument("--mode", choices=("unary", "streaming"), required=True)
    parser.add_argument("--duration", type=float, default=30)
    parser.add_argument("--concurrency", type=int, default=32)
    parser.add_argument("--rate", type=float, help="target unary RPCs or stream messages per second")
    parser.add_argument("--tls", action="store_true")
    parser.add_argument("--ca-file")
    args = parser.parse_args()
    if args.duration <= 0 or args.concurrency <= 0 or (args.rate is not None and args.rate <= 0):
        parser.error("duration, concurrency, and rate must be positive")

    credentials = None
    if args.tls or args.ca_file:
        roots = Path(args.ca_file).read_bytes() if args.ca_file else None
        credentials = grpc.ssl_channel_credentials(root_certificates=roots)
        channel = grpc.secure_channel(args.target, credentials)
    else:
        channel = grpc.insecure_channel(args.target)
    latencies = []
    round_trips = []
    errors = 0
    completed = 0
    lock = threading.Lock()
    stop_at = time.monotonic() + args.duration

    def worker(index):
        nonlocal errors, completed
        interval = args.concurrency / args.rate if args.rate is not None else 0
        next_at = time.monotonic() + (index / args.rate if args.rate is not None else 0)

        def pace():
            nonlocal next_at
            if not interval:
                return
            delay = next_at - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            next_at += interval
            if next_at < time.monotonic():
                next_at = time.monotonic() + interval

        if args.mode == "unary":
            rpc = channel.unary_unary("/e2e.Echo/Unary", request_serializer=lambda value: value, response_deserializer=lambda value: value)
            while time.monotonic() < stop_at:
                pace()
                if time.monotonic() >= stop_at:
                    break
                started = time.perf_counter()
                try:
                    rpc(b"bench", timeout=3)
                except grpc.RpcError:
                    with lock:
                        errors += 1
                    continue
                with lock:
                    completed += 1
                    elapsed_ms = (time.perf_counter() - started) * 1000
                    latencies.append(elapsed_ms)
                    round_trips.append(elapsed_ms)
            return

        rpc = channel.stream_stream("/e2e.Echo/Duplex", request_serializer=lambda value: value, response_deserializer=lambda value: value)
        sent: deque[float] = deque()

        def requests():
            while time.monotonic() < stop_at:
                pace()
                if time.monotonic() >= stop_at:
                    break
                sent.append(time.perf_counter())
                yield b"bench"
                if not interval:
                    time.sleep(0.1)

        last = time.perf_counter()
        try:
            for _response in rpc(requests(), timeout=args.duration + 10):
                now = time.perf_counter()
                with lock:
                    completed += 1
                    latencies.append((now - last) * 1000)
                    sent_at = sent.popleft() if sent else now
                    round_trips.append((now - sent_at) * 1000)
                last = now
        except grpc.RpcError:
            with lock:
                errors += 1

    started = time.monotonic()
    with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        futures = [pool.submit(worker, index) for index in range(args.concurrency)]
        for future in futures:
            future.result()
    elapsed = time.monotonic() - started
    channel.close()
    samples = sorted(latencies)
    round_trip_samples = sorted(round_trips)

    def percentile(values, value):
        if not values:
            return None
        return round(values[min(len(values) - 1, int((len(values) - 1) * value))], 3)

    print(json.dumps({
        "mode": args.mode,
        "target": args.target,
        "duration_s": round(elapsed, 3),
        "concurrency": args.concurrency,
        "offered_rate": args.rate,
        "completed": completed,
        "operations_per_s": round(completed / elapsed, 3),
        "errors": errors,
        "latency_ms_mean": round(statistics.fmean(samples), 3) if samples else None,
        "latency_ms_p50": percentile(samples, 0.50),
        "latency_ms_p99": percentile(samples, 0.99),
        "round_trip_ms_mean": round(statistics.fmean(round_trip_samples), 3) if round_trip_samples else None,
        "round_trip_ms_p50": percentile(round_trip_samples, 0.50),
        "round_trip_ms_p99": percentile(round_trip_samples, 0.99),
    }, sort_keys=True))


if __name__ == "__main__":
    main()
