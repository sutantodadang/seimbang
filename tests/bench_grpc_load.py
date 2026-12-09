"""Smoke the unary and bidi gRPC benchmark generators against an independent origin."""
import json
from pathlib import Path
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from grpc_interop import Origin


def main():
    generator = Path(__file__).resolve().parents[1] / "scripts" / "bench" / "grpc_load.py"
    with Origin("bench-origin") as origin:
        for mode in ("unary", "streaming"):
            result = subprocess.run(
                [sys.executable, str(generator), "--target", f"127.0.0.1:{origin.port}", "--mode", mode, "--duration", "2", "--concurrency", "2", "--rate", "10"],
                check=True,
                capture_output=True,
                text=True,
                timeout=10,
            )
            metrics = json.loads(result.stdout)
            assert metrics["completed"] > 0, metrics
            assert metrics["errors"] == 0, metrics
            assert metrics["offered_rate"] == 10, metrics
            assert 15 <= metrics["completed"] <= 25, metrics
    print("gRPC unary and streaming benchmark generators passed")


if __name__ == "__main__":
    main()
