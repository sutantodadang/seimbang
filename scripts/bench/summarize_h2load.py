#!/usr/bin/env python3
"""Validate and summarize h2load request logs and generator output."""

import argparse
import json
import math
from pathlib import Path
import re
import sys

SCHEMA_VERSION = 1


def percentile(samples: list[float], fraction: float) -> float | None:
    if not samples:
        return None
    index = min(len(samples) - 1, math.ceil(len(samples) * fraction) - 1)
    return round(samples[index], 3)


def parse_request_log(path: Path, reasons: list[str]) -> dict:
    latencies: list[float] = []
    starts: list[int] = []
    rows = 0
    failed = 0
    status_counts: dict[str, int] = {}
    text = path.read_text(encoding="utf-8") if path.exists() else ""
    if not text.strip():
        reasons.append("request log is empty")
        return {"rows": 0, "failed": 0, "latencies": [], "starts": [], "statuses": status_counts}
    for line_number, raw in enumerate(text.splitlines(), 1):
        if not raw.strip():
            reasons.append(f"request log line {line_number} is blank")
            continue
        columns = raw.split("\t")
        rows += 1
        if len(columns) < 3:
            reasons.append(f"request log line {line_number} is truncated ({len(columns)} columns)")
            continue
        try:
            start_us = int(columns[0])
            status = int(columns[1])
            duration_us = int(columns[2])
        except ValueError:
            reasons.append(f"request log line {line_number} has non-integer timing or status")
            continue
        if start_us < 0 or duration_us < 0:
            reasons.append(f"request log line {line_number} has negative timing")
            continue
        status_counts[str(status)] = status_counts.get(str(status), 0) + 1
        if not 200 <= status < 400:
            failed += 1
            continue
        starts.append(start_us)
        latencies.append(duration_us / 1000.0)
    latencies.sort()
    starts.sort()
    return {"rows": rows, "failed": failed, "latencies": latencies, "starts": starts, "statuses": status_counts}


def parse_generator(path: Path | None, scenario: str, expected: int, duration: float, reasons: list[str]) -> dict:
    result = {
        "protocol": None,
        "tls_protocol": None,
        "cipher": None,
        "total": None,
        "started": None,
        "done": None,
        "succeeded": None,
        "failed": None,
        "errored": None,
        "timeout": None,
        "elapsed_s": None,
        "data_bytes": None,
    }
    if path is None:
        return result
    if not path.exists():
        reasons.append("generator output is missing")
        return result
    text = path.read_text(encoding="utf-8")
    if not text.strip():
        reasons.append("generator output is empty")
        return result
    protocols = set()
    tls_protocols = set()
    for line in text.splitlines():
        if line.startswith("Application protocol:"):
            protocols.add(line.split(":", 1)[1].strip())
        elif line.startswith("TLS Protocol:"):
            tls_protocols.add(line.split(":", 1)[1].strip())
        elif line.startswith("Cipher:"):
            result["cipher"] = line.split(":", 1)[1].strip()
        elif match := re.match(r"^finished in ([0-9.]+)s", line):
            result["elapsed_s"] = float(match.group(1))
        elif match := re.search(r"([0-9.]+) data$", line):
            result["data_bytes"] = int(float(match.group(1)))
        elif match := re.search(r"\((\d+)\) data$", line):
            result["data_bytes"] = int(match.group(1))
        elif match := re.match(
            r"^requests: (\d+) total, (\d+) started, (\d+) done, (\d+) succeeded, (\d+) failed, (\d+) errored, (\d+) timeout",
            line,
        ):
            (
                result["total"],
                result["started"],
                result["done"],
                result["succeeded"],
                result["failed"],
                result["errored"],
                result["timeout"],
            ) = (int(value) for value in match.groups())
    if len(protocols) > 1:
        reasons.append(f"generator negotiated multiple application protocols: {sorted(protocols)}")
    result["protocol"] = next(iter(protocols), None)
    if len(tls_protocols) > 1:
        reasons.append(f"generator negotiated multiple TLS protocols: {sorted(tls_protocols)}")
    result["tls_protocol"] = next(iter(tls_protocols), None)

    expected_protocol = {"http1-keepalive": "http/1.1", "tls-new-connections": "http/1.1", "http2-shared": "h2"}.get(scenario)
    if expected_protocol is not None:
        if result["protocol"] is None:
            reasons.append(f"{scenario} generator did not report an application protocol (expected {expected_protocol})")
        elif result["protocol"] != expected_protocol:
            reasons.append(f"{scenario} negotiated {result['protocol']}, expected {expected_protocol}")
    if scenario in ("tls-new-connections", "http2-shared") and result["tls_protocol"] is None:
        reasons.append(f"{scenario} generator did not report a TLS protocol")
    if result["succeeded"] is not None:
        if result["succeeded"] != expected:
            reasons.append(f"generator succeeded {result['succeeded']} of {expected} expected requests")
        if result["failed"] or result["errored"] or result["timeout"]:
            reasons.append(
                f"generator reported failed={result['failed']} errored={result['errored']} timeout={result['timeout']}"
            )
        if result["done"] != result["succeeded"]:
            reasons.append(f"generator done={result['done']} differs from succeeded={result['succeeded']}")
        if result["started"] < expected:
            reasons.append(f"generator started only {result['started']} of {expected} requests")
        if result["data_bytes"] is not None and (
            result["data_bytes"] == 0 or result["data_bytes"] % result["succeeded"] != 0
        ):
            reasons.append(f"generator reported {result['data_bytes']} response data bytes (wrong payload)")
    else:
        reasons.append("generator requests summary line is missing or truncated")
    if result["elapsed_s"] is None:
        reasons.append("generator finished duration line is missing")
    elif result["elapsed_s"] > duration + 2.0:
        reasons.append(f"generator ran for {result['elapsed_s']}s against {duration:g}s target (saturated or stalled)")
    return result


def summarize(args: argparse.Namespace) -> tuple[dict, list[str]]:
    reasons: list[str] = []
    log = parse_request_log(Path(args.log), reasons)
    generator = parse_generator(
        Path(args.generator) if args.generator else None,
        args.scenario,
        args.expected_requests,
        args.duration,
        reasons,
    )
    latencies = log["latencies"]
    starts = log["starts"]
    if log["rows"] != args.expected_requests:
        reasons.append(f"request log has {log['rows']} rows, expected {args.expected_requests}")
    if log["failed"]:
        reasons.append(f"request log contains {log['failed']} non-2xx/3xx responses")
    if len(latencies) != log["rows"]:
        reasons.append(f"only {len(latencies)} of {log['rows']} logged requests succeeded")
    if not latencies:
        reasons.append("no successful requests in log")
    if args.expected_tls_protocol and generator["tls_protocol"]:
        if generator["tls_protocol"] != args.expected_tls_protocol:
            reasons.append(f"negotiated {generator['tls_protocol']}, expected {args.expected_tls_protocol}")
    gaps_ms: list[float] = []
    if len(starts) >= 2:
        gaps_ms = [(b - a) / 1000.0 for a, b in zip(starts, starts[1:])]
    if args.scenario == "tls-new-connections" and args.arrival in ("burst", "smooth") and gaps_ms:
        # Smooth arrivals use a fractional-period batch; a whole-second stall is a scheduling miss.
        if args.arrival == "smooth" and max(gaps_ms) > 500.0:
            reasons.append(f"smooth TLS arrivals contain a {max(gaps_ms):.1f} ms gap")
    summary = {
        "schema_version": SCHEMA_VERSION,
        "scenario": args.scenario,
        "successful": len(latencies),
        "failed": args.expected_requests - len(latencies) if args.expected_requests >= len(latencies) else log["failed"],
        "p50_ms": percentile(latencies, 0.50),
        "p99_ms": percentile(latencies, 0.99),
        "log_rows": log["rows"],
        "expected_requests": args.expected_requests,
        "status_counts": log["statuses"],
        "application_protocol": generator["protocol"],
        "tls_protocol": generator["tls_protocol"],
        "cipher": generator["cipher"],
        "generator_elapsed_s": generator["elapsed_s"],
        "arrival": args.arrival if args.scenario == "tls-new-connections" else None,
        "arrival_max_gap_ms": round(max(gaps_ms), 3) if gaps_ms else None,
        "arrival_min_gap_ms": round(min(gaps_ms), 3) if gaps_ms else None,
        "valid": not reasons,
        "invalid_reasons": reasons,
    }
    return summary, reasons


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--log", required=True)
    parser.add_argument("--generator")
    parser.add_argument("--scenario", required=True)
    parser.add_argument("--expected-requests", type=int, required=True)
    parser.add_argument("--duration", type=float, required=True)
    parser.add_argument("--arrival", choices=("burst", "smooth", "unknown"), default="unknown")
    parser.add_argument("--expected-tls-protocol")
    args = parser.parse_args(argv)
    if args.expected_requests <= 0 or args.duration <= 0:
        parser.error("expected requests and duration must be positive")
    summary, reasons = summarize(args)
    print(json.dumps(summary, sort_keys=True))
    return 1 if reasons else 0


if __name__ == "__main__":
    raise SystemExit(main())
