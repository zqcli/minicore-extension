#!/usr/bin/env python3
"""Deterministic Super-agent acceptance. No real model/API keys, Git writes or CI."""
import argparse
import json
from pathlib import Path
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]


def run(output, host, tui):
    def check(*args):
        print("+", *args, flush=True)
        subprocess.run([sys.executable, *map(str, args)], cwd=ROOT, check=True)

    check("-m", "unittest", "discover", "-v")
    check("tests/acceptance/storage_load.py", "--count", 10000, "--threads", 12)
    check("tests/recall/regress.py", "--output", output)
    check("tests/recall/ledger_long.py")
    check("tests/recall/ledger_wire.py")
    for days in (30, 90, 180):
        check("tests/recall/wire_recall.py", days, "--output", output,
              *(["--edge"] if days == 30 else []))
    check("tests/recall/adaptive.py", 30, "tests/recall/fresh_followup_30.json",
          "--output", output)
    # Keep the frozen source-recall thresholds, not live-model accuracy claims.
    for filename, expected, minimum in (
        ("adaptive_retrieval_30.json", 42, 41),
        ("retrieval_90.json", 72, 72),
        ("retrieval_180.json", 72, 72),
    ):
        result = json.loads((output / filename).read_text())
        assert (result["positives"] == expected and
                result["top10_all_sources"] >= minimum), (filename, result)
    check("example/check_board.py")
    if host:
        check("tests/integration_host.py", "--host", host)
        check("tests/recall/host_regression.py", "scenario", "--host", host,
              "--output", output / "host_scenario.result.json")
        for test in ("host_partial", "host_mem_result"):
            check(f"tests/recall/{test}.py", "--host", host,
                  "--output", output / f"{test}.result.json")
    else:
        print("Real Host tests: not requested; pass --host to run them.")
    if tui:
        check("example/check_board_tui.py", tui)
    else:
        print("Real TUI launch: not requested; pass --tui to run it.")
    print("All requested deterministic acceptance checks passed.", flush=True)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--host", type=Path, help="absolute path to the compatible native Host")
    p.add_argument("--tui", type=Path, help="absolute path to the compatible native Linux TUI")
    p.add_argument("--output", type=Path, help="new output directory; default: temporary files")
    a = p.parse_args()
    host = a.host.resolve(strict=True) if a.host else None
    tui = a.tui.resolve(strict=True) if a.tui else None
    if a.output:
        a.output.mkdir(parents=True, exist_ok=False)
        run(a.output.resolve(), host, tui)
    else:
        with tempfile.TemporaryDirectory(prefix="superagent-check-") as tmp:
            run(Path(tmp), host, tui)
