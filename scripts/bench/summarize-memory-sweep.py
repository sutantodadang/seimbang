#!/usr/bin/env python3
"""Summarize artifacts emitted by run-memory-sweep.sh."""

import argparse
import csv
from datetime import datetime
import json
from pathlib import Path
import re
import statistics
import sys


def memory_mib(value: str) -> float:
    match = re.match(r"\s*([0-9.]+)\s*(B|kB|KB|MB|GB|KiB|MiB|GiB)\b", value)
    if not match:
        raise ValueError(f"unsupported Docker memory value: {value!r}")
    number = float(match.group(1))
    multiplier = {
        "B": 1 / 1_048_576,
        "kB": 1_000 / 1_048_576,
        "KB": 1_000 / 1_048_576,
        "MB": 1_000_000 / 1_048_576,
        "GB": 1_000_000_000 / 1_048_576,
        "KiB": 1 / 1024,
        "MiB": 1,
        "GiB": 1024,
    }[match.group(2)]
    return number * multiplier


def parse_timestamp(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifacts", type=Path, required=True)
    parser.add_argument("--output", type=Path, help="write summary CSV to this path instead of stdout")
    args = parser.parse_args()
    root = args.artifacts

    with (root / "docker-stats.csv").open(newline="", encoding="utf-8") as stream:
        stats = list(csv.DictReader(stream))
    with (root / "windows.csv").open(newline="", encoding="utf-8") as stream:
        windows = list(csv.DictReader(stream))

    grouped: dict[tuple[str, int], list[dict]] = {}
    for window in windows:
        target = window["target"]
        clients = int(window["clients"])
        start = parse_timestamp(window["start_utc"])
        end = parse_timestamp(window["end_utc"])
        container_suffix = f"-{target}-1"
        samples = [
            row for row in stats
            if row["container"].endswith(container_suffix)
            and start <= parse_timestamp(row["time_utc"]) <= end
        ]
        if not samples:
            raise ValueError(f"no Docker stats samples for {target}, clients={clients}, run={window['run']}")

        directory = root / target / f"clients-{clients}" / f"run-{window['run']}"
        result = json.loads((directory / "summary.json").read_text(encoding="utf-8"))
        metadata = dict(
            line.split("=", 1)
            for line in (directory / "metadata.txt").read_text(encoding="utf-8").splitlines()
            if "=" in line
        )
        duration = int(metadata["duration_s"])
        values = {
            "peak_memory_mib": max(memory_mib(row["memory"].split(" / ", 1)[0]) for row in samples),
            "peak_cpu_pct": max(float(row["cpu"].rstrip("%")) for row in samples),
            "completed_rps": result["successful"] / duration,
            "p50_ms": result["p50_ms"],
            "p99_ms": result["p99_ms"],
            "errors": result["failed"],
            "stats_samples": len(samples),
        }
        grouped.setdefault((target, clients), []).append(values)

    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        stream = args.output.open("w", newline="", encoding="utf-8")
    else:
        stream = sys.stdout
    writer = csv.writer(stream, lineterminator="\n")
    writer.writerow(("target", "clients", "runs", "stats_samples", "peak_memory_mib", "peak_cpu_pct", "median_completed_rps", "median_p50_ms", "median_p99_ms", "errors"))
    for (target, clients), runs in sorted(grouped.items(), key=lambda item: (item[0][0], item[0][1])):
        writer.writerow((
            target,
            clients,
            len(runs),
            sum(run["stats_samples"] for run in runs),
            f"{max(run['peak_memory_mib'] for run in runs):.1f}",
            f"{max(run['peak_cpu_pct'] for run in runs):.1f}",
            f"{statistics.median(run['completed_rps'] for run in runs):.1f}",
            f"{statistics.median(run['p50_ms'] for run in runs):.3f}",
            f"{statistics.median(run['p99_ms'] for run in runs):.3f}",
            sum(run["errors"] for run in runs),
        ))
    if args.output:
        stream.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
