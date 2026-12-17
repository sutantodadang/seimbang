#!/usr/bin/env python3
"""Produce versioned JSON, CSV, and Markdown benchmark reports from run artifacts."""

import argparse
import csv
from datetime import datetime, timezone
import json
from pathlib import Path
import statistics

SCHEMA_VERSION = 1


def metadata(path: Path) -> dict[str, str]:
    values = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        if "=" in line:
            key, value = line.split("=", 1)
            values[key.strip()] = value.strip()
    return values


def collect(root: Path) -> list[dict]:
    runs = []
    directories = {path.parent for path in root.rglob("summary.json")}
    directories.update(path.parent for path in root.rglob("generator.json"))
    for directory in sorted(directories):
        meta_path = directory / "metadata.txt"
        meta = metadata(meta_path) if meta_path.exists() else {}
        if (directory / "summary.json").exists():
            summary = json.loads((directory / "summary.json").read_text(encoding="utf-8"))
        else:
            generated = json.loads((directory / "generator.json").read_text(encoding="utf-8"))
            summary = {
                "successful": generated.get("completed"),
                "failed": generated.get("errors"),
                "p50_ms": generated.get("latency_ms_p50"),
                "p99_ms": generated.get("latency_ms_p99"),
                "valid": generated.get("errors") == 0,
                "invalid_reasons": [] if generated.get("errors") == 0 else [f"{generated.get('errors')} gRPC errors"],
            }
        if "run" not in meta:
            run_name = directory.name
            meta["run"] = run_name.split("-")[-1] if run_name.startswith("run-") else run_name
        runs.append(
            {
                "target": meta.get("target", directory.parent.parent.name),
                "scenario": meta.get("scenario", directory.parent.name),
                "run": meta["run"],
                "profile": meta.get("profile", "default"),
                "target_version": meta.get("target_version", "unknown"),
                "url": meta.get("url", ""),
                "cpu_limit": meta.get("cpu_limit", "unknown"),
                "memory_limit": meta.get("memory_limit", "unknown"),
                "offered_rate": _number(meta.get("offered_rate")),
                "clients": _number(meta.get("clients")),
                "duration_s": _number(meta.get("duration_s")),
                "successful": summary.get("successful"),
                "failed": summary.get("failed"),
                "p50_ms": summary.get("p50_ms"),
                "p99_ms": summary.get("p99_ms"),
                "valid": summary.get("valid", True),
                "application_protocol": summary.get("application_protocol"),
                "tls_protocol": summary.get("tls_protocol"),
                "invalid_reasons": summary.get("invalid_reasons", []),
                "artifact": str(directory),
            }
        )
    return runs


def _number(value: str | None):
    if value is None:
        return None
    try:
        number = float(value)
        return int(number) if number.is_integer() else number
    except ValueError:
        return value


def aggregate(runs: list[dict]) -> list[dict]:
    grouped: dict[tuple, list[dict]] = {}
    for run in runs:
        key = (run["target"], run["scenario"], run["profile"], run["cpu_limit"], run["memory_limit"])
        grouped.setdefault(key, []).append(run)
    rows = []
    for key, items in sorted(grouped.items(), key=lambda entry: entry[0]):
        p50 = [item["p50_ms"] for item in items if isinstance(item["p50_ms"], (int, float))]
        p99 = [item["p99_ms"] for item in items if isinstance(item["p99_ms"], (int, float))]
        rows.append(
            {
                "target": key[0],
                "scenario": key[1],
                "profile": key[2],
                "cpu_limit": key[3],
                "memory_limit": key[4],
                "runs": len(items),
                "valid_runs": sum(1 for item in items if item["valid"]),
                "successful": sum(item["successful"] or 0 for item in items),
                "failed": sum(item["failed"] or 0 for item in items),
                "median_p50_ms": round(statistics.median(p50), 3) if p50 else None,
                "median_p99_ms": round(statistics.median(p99), 3) if p99 else None,
                "p99_min_ms": round(min(p99), 3) if p99 else None,
                "p99_max_ms": round(max(p99), 3) if p99 else None,
            }
        )
    return rows


def write_outputs(runs: list[dict], output_dir: Path) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    report = {
        "schema_version": SCHEMA_VERSION,
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "runs": runs,
        "summaries": aggregate(runs),
    }
    (output_dir / "report.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    fields = [
        "target", "scenario", "profile", "cpu_limit", "memory_limit", "runs", "valid_runs",
        "successful", "failed", "median_p50_ms", "median_p99_ms", "p99_min_ms", "p99_max_ms",
    ]
    with (output_dir / "report.csv").open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields, lineterminator="\n")
        writer.writeheader()
        writer.writerows(report["summaries"])
    lines = [
        "# Seimbang benchmark report",
        "",
        f"Schema version: {SCHEMA_VERSION}. Generated: {report['generated_at']}.",
        "",
        "| Target | Scenario | Profile | CPU / memory | Runs | Valid | Completed | Errors | p50 median ms | p99 median ms | p99 range ms |",
        "| --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |",
    ]
    for row in report["summaries"]:
        p99_range = (
            f"{row['p99_min_ms']}–{row['p99_max_ms']}" if row["p99_min_ms"] is not None else "n/a"
        )
        lines.append(
            f"| {row['target']} | {row['scenario']} | {row['profile']} | {row['cpu_limit']} / {row['memory_limit']} "
            f"| {row['runs']} | {row['valid_runs']} | {row['successful']} | {row['failed']} "
            f"| {row['median_p50_ms']} | {row['median_p99_ms']} | {p99_range} |"
        )
    invalid = [item for item in runs if not item["valid"]]
    if invalid:
        lines.extend(["", "## Invalid runs", ""])
        for item in invalid:
            lines.append(f"- {item['target']} {item['scenario']} run {item['run']}: {'; '.join(item['invalid_reasons'])}")
    (output_dir / "report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifacts", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    runs = collect(args.artifacts)
    write_outputs(runs, args.output)
    print(f"wrote {len(runs)} run(s) to {args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
