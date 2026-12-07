"""Tests for the vintagelog CLI subcommands: collect, check, asof, and verify."""

from __future__ import annotations

import contextlib
import io
import json
import tempfile
import unittest
from datetime import UTC, datetime
from pathlib import Path
from unittest import mock

from tests.fixtures import Clock, FakeFetcher, fng_body, make_test_registry, snapshot_metrics_body
from vintagelog import cli, collect

REPO = Path(__file__).resolve().parents[1]
T0 = datetime(2026, 11, 6, 0, 30, 0, tzinfo=UTC)


class CliTest(unittest.TestCase):
    """End-to-end tests for vintagelog CLI commands without network access."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.store = Path(self.tmp.name) / "store"
        self.clock = Clock(T0)
        self.registry = make_test_registry()
        collect.run(
            self.store,
            self.registry,
            sources=["altme_fng", "demo_metrics"],
            backfill=False,
            trigger="manual",
            collector_commit="abc",
            fetcher=FakeFetcher(
                self.clock,
                {
                    self.registry["altme_fng"].url: (200, fng_body(T0, [40, 38, 35])),
                    self.registry["demo_metrics"].url: (
                        200,
                        snapshot_metrics_body("2026-11-06T00:25:00Z"),
                    ),
                },
            ),
            now=self.clock,
        )

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _run_cli(self, argv: list[str]) -> tuple[int, str]:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = cli.main(argv)
        return rc, buf.getvalue()

    def test_verify_command_passes_and_detects_tampering(self) -> None:
        rc, out = self._run_cli(["verify", "--store", str(self.store)])
        self.assertEqual(rc, 0)
        self.assertIn("manifest ok", out)

        (self.store / "obs/altme_fng/unlisted.jsonl").write_text("{}\n", encoding="utf-8")
        rc, out = self._run_cli(["verify", "--store", str(self.store)])
        self.assertEqual(rc, 1)
        self.assertIn("unlisted obs/altme_fng/unlisted.jsonl", out)

    def test_check_command_outputs_markdown_and_json(self) -> None:
        rc, md = self._run_cli(["check", "--store", str(self.store)])
        self.assertEqual(rc, 0)
        self.assertIn("# vintagelog quality report", md)

        rc, raw_json = self._run_cli(["check", "--store", str(self.store), "--format", "json"])
        self.assertEqual(rc, 0)
        doc = json.loads(raw_json)
        self.assertIn("altme.fng", doc["series"])

    def test_asof_command_single_timestamp_history_and_daily(self) -> None:
        rc, out = self._run_cli(
            [
                "asof",
                "--store",
                str(self.store),
                "--series",
                "altme.fng",
                "--at",
                "2026-11-06T01:00:00Z",
            ]
        )
        self.assertEqual(rc, 0)
        row = json.loads(out)
        self.assertEqual(row["value_norm"], 40.0)

        rc, out = self._run_cli(
            [
                "asof",
                "--store",
                str(self.store),
                "--series",
                "altme.fng",
                "--at",
                "2026-11-06T01:00:00Z",
                "--history",
            ]
        )
        self.assertEqual(rc, 0)
        history = json.loads(out)
        self.assertEqual(len(history), 3)

        rc, csv_out = self._run_cli(
            [
                "asof",
                "--store",
                str(self.store),
                "--series",
                "altme.fng",
                "--start",
                "2026-11-04",
                "--end",
                "2026-11-06",
                "--daily-at",
                "01:00",
                "--basis",
                "assumed",
            ]
        )
        self.assertEqual(rc, 0)
        self.assertIn("decision_time,value_norm,event_time,reference_period,known_from", csv_out)
        self.assertIn("35.0", csv_out)

    def test_asof_rejects_naive_at_and_missing_daily_at(self) -> None:
        with self.assertRaises(SystemExit):
            self._run_cli(
                [
                    "asof",
                    "--store",
                    str(self.store),
                    "--series",
                    "altme.fng",
                    "--at",
                    "2026-11-06T01:00:00",
                ]
            )
        with self.assertRaises(SystemExit):
            self._run_cli(
                [
                    "asof",
                    "--store",
                    str(self.store),
                    "--series",
                    "altme.fng",
                    "--start",
                    "2026-11-04",
                    "--end",
                    "2026-11-06",
                ]
            )

    def test_collect_command_invokes_process_with_config(self) -> None:
        target_store = Path(self.tmp.name) / "cli-collect-store"
        with mock.patch.object(
            collect,
            "process",
            return_value={"worker_runs": [], "direct": None},
        ) as m_proc:
            rc, out = self._run_cli(
                [
                    "collect",
                    "--config",
                    str(REPO / "examples/vintagelog.toml"),
                    "--store",
                    str(target_store),
                ]
            )
        self.assertEqual(rc, 0)
        self.assertIn("no direct fetch", out)
        m_proc.assert_called_once()


if __name__ == "__main__":
    unittest.main()
