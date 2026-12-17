"""Regression fixtures for benchmark validation and versioned reports."""

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
SUMMARIZE = ROOT / "scripts" / "bench" / "summarize_h2load.py"
REPORT = ROOT / "scripts" / "bench" / "report.py"


def generator_text(*, protocol="http/1.1", succeeded=3, started=3, data=615, elapsed="1.00"):
    return (
        "starting benchmark...\n"
        f"TLS Protocol: TLSv1.3\nCipher: TLS_AES_128_GCM_SHA256\nServer Temp Key: X25519 253 bits\n"
        f"Application protocol: {protocol}\n"
        f"finished in {elapsed}s, 100.00 req/s, 1.00KB/s\n"
        f"requests: {succeeded} total, {started} started, {succeeded} done, {succeeded} succeeded, 0 failed, 0 errored, 0 timeout\n"
        f"status codes: {succeeded} 2xx, 0 3xx, 0 4xx, 0 5xx\n"
        f"traffic: 1.00KB (1000) total, 1.00KB (1000) headers (space savings 0.00%), 1.00KB ({data}) data\n"
    )


def log_text(rows):
    return "".join(f"{1000000 + index * 10000}\t{status}\t{duration}\n" for index, (status, duration) in enumerate(rows))


class SummarizerFixtures(unittest.TestCase):
    def run_summary(self, log, generator, *, scenario="http1-keepalive", expected=3, duration=1, arrival="unknown"):
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            log_path = directory / "requests.tsv"
            generator_path = directory / "generator.txt"
            log_path.write_text(log, encoding="utf-8")
            generator_path.write_text(generator, encoding="utf-8")
            completed = subprocess.run(
                [
                    sys.executable,
                    str(SUMMARIZE),
                    "--log",
                    str(log_path),
                    "--generator",
                    str(generator_path),
                    "--scenario",
                    scenario,
                    "--expected-requests",
                    str(expected),
                    "--duration",
                    str(duration),
                    "--arrival",
                    arrival,
                ],
                capture_output=True,
                text=True,
                timeout=10,
            )
            return completed, json.loads(completed.stdout)

    def test_valid_run(self):
        completed, summary = self.run_summary(log_text([(200, 1000), (200, 2000), (204, 3000)]), generator_text())
        self.assertEqual(completed.returncode, 0, summary["invalid_reasons"])
        self.assertTrue(summary["valid"])
        self.assertEqual(summary["successful"], 3)
        self.assertEqual(summary["p50_ms"], 2.0)
        self.assertEqual(summary["p99_ms"], 3.0)

    def test_empty_log_fails(self):
        completed, summary = self.run_summary("", generator_text())
        self.assertNotEqual(completed.returncode, 0)
        self.assertIn("request log is empty", summary["invalid_reasons"])

    def test_truncated_log_fails(self):
        completed, summary = self.run_summary("123\t200\n1000\t200\t1000\n1100\t200\t1000\n", generator_text())
        self.assertNotEqual(completed.returncode, 0)
        self.assertTrue(any("truncated" in reason for reason in summary["invalid_reasons"]))

    def test_wrong_status_fails(self):
        completed, summary = self.run_summary(log_text([(200, 1000), (500, 2000), (200, 3000)]), generator_text())
        self.assertNotEqual(completed.returncode, 0)
        self.assertTrue(any("non-2xx/3xx" in reason for reason in summary["invalid_reasons"]))

    def test_wrong_payload_fails(self):
        completed, summary = self.run_summary(log_text([(200, 1000)] * 3), generator_text(data=0))
        self.assertNotEqual(completed.returncode, 0)
        self.assertTrue(any("wrong payload" in reason for reason in summary["invalid_reasons"]))

    def test_missed_arrivals_fail(self):
        completed, summary = self.run_summary(log_text([(200, 1000), (200, 2000)]), generator_text(succeeded=2, started=2))
        self.assertNotEqual(completed.returncode, 0)
        self.assertTrue(any("rows" in reason for reason in summary["invalid_reasons"]))

    def test_generator_saturation_fails(self):
        completed, summary = self.run_summary(log_text([(200, 1000)] * 3), generator_text(started=2))
        self.assertNotEqual(completed.returncode, 0)
        self.assertTrue(any("started only" in reason for reason in summary["invalid_reasons"]))

    def test_wrong_protocol_fails(self):
        completed, summary = self.run_summary(log_text([(200, 1000)] * 3), generator_text(protocol="h2"))
        self.assertNotEqual(completed.returncode, 0)
        self.assertTrue(any("negotiated h2" in reason for reason in summary["invalid_reasons"]))

    def test_truncated_generator_fails(self):
        completed, summary = self.run_summary(log_text([(200, 1000)] * 3), "starting benchmark...\nfinished in 1.00s\n")
        self.assertNotEqual(completed.returncode, 0)
        self.assertTrue(any("requests summary" in reason for reason in summary["invalid_reasons"]))

    def test_tls_arrival_modes_are_scored_separately(self):
        burst_log = "1000000\t200\t1000\n2000000\t200\t1000\n3000000\t200\t1000\n"
        completed, summary = self.run_summary(
            burst_log, generator_text(), scenario="tls-new-connections", arrival="burst"
        )
        self.assertEqual(completed.returncode, 0, summary["invalid_reasons"])
        completed, summary = self.run_summary(
            burst_log, generator_text(), scenario="tls-new-connections", arrival="smooth"
        )
        self.assertNotEqual(completed.returncode, 0)
        self.assertTrue(any("smooth TLS arrivals" in reason for reason in summary["invalid_reasons"]))


class ReportFixtures(unittest.TestCase):
    def test_versioned_reports_group_runs(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / "artifacts"
            for run, p99 in ((1, 4.0), (2, 6.0)):
                directory = root / "seimbang" / "http1-keepalive" / f"run-{run}"
                directory.mkdir(parents=True)
                (directory / "metadata.txt").write_text(
                    "\n".join(
                        [
                            "target=seimbang",
                            "target_version=test-build",
                            "scenario=http1-keepalive",
                            "cpu_limit=2",
                            "memory_limit=512Mi",
                            "offered_rate=100",
                            "clients=10",
                            "duration_s=30",
                            "profile=default",
                        ]
                    )
                    + "\n",
                    encoding="utf-8",
                )
                (directory / "summary.json").write_text(
                    json.dumps(
                        {
                            "schema_version": 1,
                            "successful": 3000,
                            "failed": 0,
                            "p50_ms": 1.0,
                            "p99_ms": p99,
                            "valid": True,
                            "invalid_reasons": [],
                        }
                    ),
                    encoding="utf-8",
                )
            output = Path(temp) / "report"
            completed = subprocess.run(
                [sys.executable, str(REPORT), "--artifacts", str(root), "--output", str(output)],
                capture_output=True,
                text=True,
                timeout=10,
            )
            self.assertEqual(completed.returncode, 0, completed.stderr)
            report = json.loads((output / "report.json").read_text(encoding="utf-8"))
            self.assertEqual(report["schema_version"], 1)
            self.assertEqual(len(report["runs"]), 2)
            self.assertEqual(report["summaries"][0]["median_p99_ms"], 5.0)
            self.assertTrue((output / "report.csv").exists())
            self.assertIn("| seimbang | http1-keepalive |", (output / "report.md").read_text(encoding="utf-8"))


if __name__ == "__main__":
    unittest.main()
