"""Check stable quickstart output from either the source CLI or a built wheel."""

from __future__ import annotations

import csv
import io
import json
import subprocess
import sys
from pathlib import Path

EXAMPLES = Path(__file__).resolve().parents[1] / "examples"
ATTRIBUTION = "Synthetic quickstart series (Example Synthetic Data, CC0-1.0)"


def check_quickstart(command: list[str]) -> None:
    """Run the documented offline commands and check their data and attribution."""

    def run(action: str, *arguments: str) -> str:
        return subprocess.run(
            [*command, action, "--store", str(EXAMPLES / "quickstart-store"), *arguments],
            capture_output=True,
            text=True,
            check=True,
            timeout=15,
        ).stdout

    assert run("verify").strip() == "manifest ok"
    assert ATTRIBUTION in run("check", "--config", str(EXAMPLES / "quickstart.toml"))

    def asof(*arguments: str) -> str:
        return run("asof", "--series", "demo.index", *arguments)

    before = json.loads(asof("--at", "2026-11-05T13:00:00Z"))
    assert before["value_norm"] == 42
    assert before["revises"] is None
    after = json.loads(asof("--at", "2026-11-06T13:00:00Z"))
    assert after["value_norm"] == 45
    assert after["revises"] == {"value": "42", "first_observed_time": "2026-11-05T12:00:00.250000Z"}

    history = json.loads(asof("--at", "2026-11-06T13:00:00Z", "--history"))
    assert [row["value_norm"] for row in history] == [38, 45]
    assumed = json.loads(asof("--at", "2026-11-04T13:00:00Z", "--basis", "assumed"))
    assert assumed["value_norm"] == 38
    assert assumed["is_estimate"] is True
    assert all(row["attribution"] == ATTRIBUTION for row in (before, after, *history, assumed))

    for basis, expected in (("observed", ["", "42.0", "45.0"]), ("assumed", ["38.0", "42.0", "45.0"])):
        daily = asof("--start", "2026-11-04", "--end", "2026-11-06", "--daily-at", "13:00", "--basis", basis)
        attribution, body = daily.split("\n", 1)
        assert attribution == f"# attribution: {ATTRIBUTION}"
        assert [row["value_norm"] for row in csv.DictReader(io.StringIO(body))] == expected


def test_quickstart_cli() -> None:
    """Exercise the source checkout's CLI on the bundled synthetic store."""
    check_quickstart([sys.executable, "-m", "vintagelog"])


if __name__ == "__main__":
    check_quickstart(sys.argv[1:] or [sys.executable, "-m", "vintagelog"])
    print("quickstart outputs match")
