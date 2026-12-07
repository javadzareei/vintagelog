"""Core tests for vintagelog: ported reference tests plus regression tests for all review fixes."""

from __future__ import annotations

import gzip
import http.client
import importlib.metadata
import json
import tempfile
import unittest
import urllib.error
from datetime import UTC, date, datetime, time, timedelta
from email.message import Message
from pathlib import Path
from typing import Any
from unittest import mock

from tests.fixtures import (
    Clock,
    FakeFetcher,
    fng_body,
    make_test_registry,
    make_treasury_source,
    snapshot_metrics_body,
    treasury_body,
)
from vintagelog import collect, load, quality
from vintagelog.http import FetchResult, fetch
from vintagelog.sources import Registry, Series, Source, load_config
from vintagelog.store import Store, sha256_bytes

REPO = Path(__file__).resolve().parents[1]
T0 = datetime(2026, 11, 6, 0, 15, 0, tzinfo=UTC)


def _headers(d: dict[str, str]) -> Message:
    m = Message()
    for k, v in d.items():
        m[k] = v
    return m


class CollectAndPointInTimeTest(unittest.TestCase):
    """Ported reference tests for collection, validation, manifest, and point-in-time queries."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.clock = Clock(T0)
        self.registry = make_test_registry()
        self.fng = self.registry["altme_fng"]
        self.metrics = self.registry["demo_metrics"]

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def answers(
        self,
        fng: bytes,
        metrics: bytes,
        metrics_status: int = 200,
    ) -> dict[str, tuple[int, bytes | None]]:
        return {self.fng.url: (200, fng), self.metrics.url: (metrics_status, metrics)}

    def _run(
        self,
        answers: dict[str, tuple[int, bytes | None]],
        *,
        backfill: bool = False,
        environ: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        return collect.run(
            self.root,
            self.registry,
            sources=["altme_fng", "demo_metrics"],
            backfill=backfill,
            trigger="schedule",
            collector_commit="abc",
            fetcher=FakeFetcher(self.clock, answers),
            now=self.clock,
            environ=environ if environ is not None else {},
            schedule_minutes=(0, 720),
        )

    # --- Ported reference tests (1-9 of 22) --------------------------------------------------

    def test_first_run_keeps_raw_and_marks_older_rows_as_backfill(self) -> None:
        body = fng_body(T0, [40, 38, 35])
        rec = self._run(self.answers(body, snapshot_metrics_body("2026-11-06T00:10:00.000Z")))
        e = {x["source"]: x for x in rec["sources"]}
        self.assertEqual(e["altme_fng"]["n_new"], 3)
        self.assertEqual(e["demo_metrics"]["n_new"], 2)
        raw = self.root / e["altme_fng"]["raw"]["path"]
        self.assertEqual(gzip.decompress(raw.read_bytes()), body)
        self.assertEqual(e["altme_fng"]["raw"]["sha256"], sha256_bytes(body))

        rows = {r["event_time"]: r for r in Store(self.root).observations("altme_fng")}
        newest = rows["2026-11-06T00:00:00Z"]
        self.assertFalse(newest["backfill"])
        self.assertEqual(newest["available_time"], "2026-11-06T00:15:00.000000Z")
        self.assertEqual(newest["assumed_available_time"], newest["available_time"])
        self.assertEqual(newest["extra"]["next_update_time"], "2026-11-06T01:15:00.000000Z")
        self.assertEqual(newest["reference_period"], "2026-11-06")

        older = rows["2026-11-04T00:00:00Z"]
        self.assertTrue(older["backfill"])
        self.assertEqual(older["available_time"], "2026-11-06T00:15:00.000000Z")
        self.assertEqual(older["assumed_available_time"], "2026-11-04T02:00:00.000000Z")
        self.assertEqual(older["validation"], "ok")

    def test_unchanged_values_are_not_stored_again_and_revisions_are_kept(self) -> None:
        self._run(self.answers(fng_body(T0, [40, 38]), snapshot_metrics_body("2026-11-06T00:10:00Z")))
        self.clock.t = T0 + timedelta(hours=12)
        rec = self._run(
            self.answers(fng_body(T0, [40, 39]), snapshot_metrics_body("2026-11-06T12:10:00Z"))
        )
        e = {x["source"]: x for x in rec["sources"]}
        self.assertEqual(
            (e["altme_fng"]["n_same"], e["altme_fng"]["n_revised"], e["altme_fng"]["n_new"]),
            (1, 1, 0),
        )
        self.assertEqual(e["demo_metrics"]["n_new"], 2)
        revs = (self.root / "revisions/altme_fng.jsonl").read_text().splitlines()
        self.assertEqual(len(revs), 1)
        self.assertEqual(json.loads(revs[0])["old_value"], "38")

        rows = load.rows(Store(self.root), "altme.fng")
        y = [r for r in rows if r["event_time"] == "2026-11-05T00:00:00Z"]
        self.assertEqual([r["value"] for r in y], ["38", "39"])
        before = load.as_of(y, T0 + timedelta(hours=1))
        after = load.as_of(y, T0 + timedelta(hours=13))
        assert before is not None and after is not None
        self.assertEqual((before["value"], after["value"]), ("38", "39"))

    def test_failure_is_logged_and_does_not_stop_other_sources(self) -> None:
        rec = self._run(self.answers(fng_body(T0, [40]), b"", metrics_status=451))
        e = {x["source"]: x for x in rec["sources"]}
        self.assertEqual(e["demo_metrics"]["error"], "HTTP 451")
        self.assertEqual(e["altme_fng"]["n_new"], 1)
        st = Store(self.root).status()["sources"]
        self.assertEqual(st["demo_metrics"]["consecutive_failures"], 1)
        self.assertEqual(st["altme_fng"]["consecutive_failures"], 0)
        self.assertIn("attribution", st["altme_fng"])
        self.assertIn("terms_url", st["altme_fng"])
        q = json.loads((self.root / "quality/latest.json").read_text())
        self.assertEqual(q["stale_sources"], ["demo_metrics"])

    def test_out_of_range_and_bad_json(self) -> None:
        rec = self._run(self.answers(fng_body(T0, [140]), b"not json"))
        e = {x["source"]: x for x in rec["sources"]}
        self.assertTrue(e["demo_metrics"]["error"].startswith("parse:"))
        self.assertTrue((self.root / e["demo_metrics"]["raw"]["path"]).exists())
        r = next(Store(self.root).observations("altme_fng"))
        self.assertEqual(r["validation"], "fail")
        self.assertIsNone(r["value_norm"])
        self.assertEqual(load.rows(Store(self.root), "altme.fng"), [])

    def test_stale_and_future_events(self) -> None:
        old = snapshot_metrics_body("2026-11-05T20:00:00Z")
        self._run(self.answers(fng_body(T0 - timedelta(days=3), [40]), old))
        fng = next(Store(self.root).observations("altme_fng"))
        self.assertIn("stale", fng["issues"])
        metrics = list(Store(self.root).observations("demo_metrics"))
        self.assertTrue(all("stale" in r["issues"] for r in metrics))

        self.clock.t = T0 + timedelta(hours=1)
        self._run(self.answers(fng_body(T0, [40]), snapshot_metrics_body("2026-11-06T03:00:00Z")))
        fut = [
            r
            for r in Store(self.root).observations("demo_metrics")
            if r["event_time"] == "2026-11-06T03:00:00Z"
        ]
        self.assertTrue(all(r["validation"] == "fail" and "event_in_future" in r["issues"] for r in fut))

    def test_units_are_normalized(self) -> None:
        self._run(
            self.answers(
                fng_body(T0, [40]),
                snapshot_metrics_body("2026-11-06T00:10:00Z", rate_pct=58.2, ref_period="2026-11"),
            )
        )
        rows = {r["series"]: r for r in Store(self.root).observations("demo_metrics")}
        self.assertAlmostEqual(rows["demo.share"]["value_norm"], 0.582)
        self.assertEqual(rows["demo.share"]["unit_norm"], "fraction")
        self.assertEqual(rows["demo.share"]["reference_period"], "2026-11")
        self.assertAlmostEqual(rows["demo.total_value"]["value_norm"], 3.1e12)

    def test_backfill_uses_the_history_endpoint_once(self) -> None:
        assert self.fng.backfill_url is not None
        f = FakeFetcher(
            self.clock,
            {
                self.fng.backfill_url: (200, fng_body(T0, list(range(50, 20, -1)))),
                self.metrics.url: (200, snapshot_metrics_body("2026-11-06T00:10:00Z")),
            },
        )
        rec = collect.run(
            self.root,
            self.registry,
            sources=["altme_fng", "demo_metrics"],
            backfill=True,
            trigger="workflow_dispatch",
            collector_commit=None,
            fetcher=f,
            now=self.clock,
        )
        self.assertEqual(f.calls, [self.fng.backfill_url, self.metrics.url])
        e = {x["source"]: x for x in rec["sources"]}
        self.assertTrue(e["altme_fng"]["backfill"])
        self.assertFalse(e["demo_metrics"]["backfill"])
        self.assertTrue(all(r["backfill"] for r in Store(self.root).observations("altme_fng")))
        self.assertTrue(e["altme_fng"]["raw"]["path"].endswith("-backfill.json.gz"))

    def test_manifest_detects_a_changed_file(self) -> None:
        self._run(self.answers(fng_body(T0, [40]), snapshot_metrics_body("2026-11-06T00:10:00Z")))
        s = Store(self.root)
        self.assertEqual(s.verify_manifest(), [])
        p = next(iter(s.obs_files("altme_fng")))
        p.write_text(p.read_text().replace('"40"', '"41"'))
        self.assertEqual(s.verify_manifest(), [f"changed {p.relative_to(self.root).as_posix()}"])

    def test_daily_point_in_time_never_looks_ahead(self) -> None:
        self._run(
            self.answers(fng_body(T0, [40, 38, 35]), snapshot_metrics_body("2026-11-06T00:10:00Z"))
        )
        rs = load.rows(Store(self.root), "altme.fng")
        obs = load.daily(rs, date(2026, 11, 4), date(2026, 11, 6), decision_time=time(1, 0), basis="observed")
        self.assertEqual([o["value_norm"] for o in obs], [None, None, 40.0])
        ass = load.daily(rs, date(2026, 11, 4), date(2026, 11, 6), decision_time=time(1, 0), basis="assumed")
        # 11-04 01:00: 11-04's value is assumed known only from 02:00, so None; 11-05 01:00 sees 11-04 (35.0)
        self.assertEqual([o["value_norm"] for o in ass], [None, 35.0, 40.0])
        for o in ass:
            if o["known_from"] is not None:
                self.assertLessEqual(o["known_from"], o["decision_time"])

    # --- Regression tests for all review fixes & new spec features ---------------------------

    def test_daily_assumed_basis_reports_revision_first_observed_time_as_known_from(self) -> None:
        """Regression test: revised observation under basis='assumed' reports first_observed_time."""
        jan1 = datetime(2026, 1, 1, 0, 30, 0, tzinfo=UTC)
        self.clock.t = jan1
        self._run(self.answers(fng_body(jan1, [40]), snapshot_metrics_body("2026-01-01T00:10:00Z")))

        jan15 = datetime(2026, 1, 15, 0, 30, 0, tzinfo=UTC)
        self.clock.t = jan15
        # Revise Jan 1's value on Jan 15 (value 40 -> 55)
        revised_body = fng_body(jan1, [55])
        self._run(self.answers(revised_body, snapshot_metrics_body("2026-01-15T00:10:00Z")))

        rs = load.rows(Store(self.root), "altme.fng")
        table = load.daily(
            rs,
            date(2026, 1, 14),
            date(2026, 1, 15),
            decision_time=time(1, 0),
            basis="assumed",
        )
        # On Jan 14 the revision did not exist yet
        self.assertEqual(table[0]["value_norm"], 40.0)
        self.assertEqual(table[0]["known_from"], "2026-01-01T00:30:00.000000Z")
        # On Jan 15 after 00:30Z the revision is known, and known_from must be Jan 15 (never Jan 1!)
        self.assertEqual(table[1]["value_norm"], 55.0)
        self.assertEqual(table[1]["event_time"], "2026-01-01T00:00:00Z")
        self.assertEqual(table[1]["known_from"], "2026-01-15T00:30:00.000000Z")
        self.assertLessEqual(table[1]["known_from"], table[1]["decision_time"])

    def test_as_of_rejects_naive_datetime(self) -> None:
        """Regression test: naive datetimes must be rejected instead of interpreted in local TZ."""
        self._run(self.answers(fng_body(T0, [40]), snapshot_metrics_body("2026-11-06T00:10:00Z")))
        rs = load.rows(Store(self.root), "altme.fng")
        with self.assertRaises(ValueError):
            load.as_of(rs, datetime(2026, 11, 6, 1, 0))
        with self.assertRaises(ValueError):
            load.vintage_as_of(rs, datetime(2026, 11, 6, 1, 0))

    def test_daily_requires_decision_time(self) -> None:
        """Spec requirement: daily() has no hidden default decision_time."""
        with self.assertRaises(TypeError):
            load.daily([], date(2026, 11, 4), date(2026, 11, 6))  # type: ignore[call-arg]

    def test_delayed_live_observation_not_backdated_as_backfill(self) -> None:
        """Regression test: stale live newest observation keeps backfill=False and received_at."""
        nov1 = datetime(2026, 11, 1, 0, 0, 0, tzinfo=UTC)
        self.clock.t = datetime(2026, 11, 2, 16, 0, 0, tzinfo=UTC)  # 40h old > 36h stale_after
        self._run(self.answers(fng_body(nov1, [40]), snapshot_metrics_body("2026-11-02T15:55:00Z")))
        row = next(Store(self.root).observations("altme_fng"))
        self.assertIn("stale", row["issues"])
        self.assertFalse(row["backfill"])
        self.assertEqual(row["first_observed_time"], "2026-11-02T16:00:00.000000Z")
        self.assertEqual(row["assumed_available_time"], "2026-11-02T16:00:00.000000Z")

    def test_out_of_order_worker_success_preserves_consecutive_failures(self) -> None:
        """Regression test: late older Worker success must not clear ongoing failure streak."""
        store = Store(self.root)
        # Case A: success on Nov 5, failure on Nov 6, then late Nov 4 Worker success arrives
        collect.update_status(
            store,
            self.registry,
            [
                {
                    "source": "altme_fng",
                    "error": None,
                    "received_at": "2026-11-05T12:00:00Z",
                    "http_status": 200,
                }
            ],
            datetime(2026, 11, 5, 12, 0, tzinfo=UTC),
            run_id="20261105T120000Z",
            fetched_by="github-actions",
        )
        collect.update_status(
            store,
            self.registry,
            [{"source": "altme_fng", "error": "HTTP 503", "received_at": None, "http_status": 503}],
            datetime(2026, 11, 6, 0, 0, tzinfo=UTC),
            run_id="20261106T000000Z",
            fetched_by="github-actions",
            run_at="2026-11-06T00:00:00Z",
        )
        collect.update_status(
            store,
            self.registry,
            [
                {
                    "source": "altme_fng",
                    "error": None,
                    "received_at": "2026-11-04T12:00:00Z",
                    "http_status": 200,
                }
            ],
            datetime(2026, 11, 6, 1, 0, tzinfo=UTC),
            run_id="20261104T120000Z",
            fetched_by="worker",
            run_at="2026-11-04T12:00:00Z",
        )
        st = store.status()["sources"]["altme_fng"]
        self.assertEqual(st["last_ok"], "2026-11-05T12:00:00Z")
        self.assertEqual(st["consecutive_failures"], 1)

        # Case B: failure on Nov 6 with NO prior last_ok, then late Nov 4 Worker success arrives
        collect.update_status(
            store,
            self.registry,
            [{"source": "demo_metrics", "error": "HTTP 503", "received_at": None, "http_status": 503}],
            datetime(2026, 11, 6, 0, 0, tzinfo=UTC),
            run_id="20261106T000000Z",
            fetched_by="github-actions",
            run_at="2026-11-06T00:00:00Z",
        )
        collect.update_status(
            store,
            self.registry,
            [
                {
                    "source": "demo_metrics",
                    "error": None,
                    "received_at": "2026-11-04T12:00:00Z",
                    "http_status": 200,
                }
            ],
            datetime(2026, 11, 6, 1, 0, tzinfo=UTC),
            run_id="20261104T120000Z",
            fetched_by="worker",
            run_at="2026-11-04T12:00:00Z",
        )
        st2 = store.status()["sources"]["demo_metrics"]
        self.assertEqual(st2["last_ok"], "2026-11-04T12:00:00Z")
        self.assertEqual(st2["consecutive_failures"], 1)

    def test_manifest_detects_unlisted_file_row_count_and_unsafe_paths(self) -> None:
        """Regression test: verify_manifest catches unlisted files, JSONL row mismatch, and traversal."""
        self._run(self.answers(fng_body(T0, [40]), snapshot_metrics_body("2026-11-06T00:10:00Z")))
        s = Store(self.root)
        self.assertEqual(s.verify_manifest(), [])

        # 1. Unlisted file dropped into obs/
        unlisted = self.root / "obs/altme_fng/2026-12.jsonl"
        unlisted.write_text('{"series":"altme.fng","event_time":"2026-12-01T00:00:00Z"}\n', encoding="utf-8")
        self.assertIn("unlisted obs/altme_fng/2026-12.jsonl", s.verify_manifest())
        unlisted.unlink()
        self.assertEqual(s.verify_manifest(), [])

        # 2. Tampered JSONL row count in manifest.json
        manifest_path = self.root / "manifest.json"
        original_manifest = manifest_path.read_text(encoding="utf-8")
        doc = json.loads(original_manifest)
        obs_rel = next(k for k in doc["files"] if k.startswith("obs/altme_fng/"))
        doc["files"][obs_rel]["rows"] = 999
        manifest_path.write_text(json.dumps(doc), encoding="utf-8")
        self.assertIn(f"row count mismatch {obs_rel}", s.verify_manifest())

        # 3. Path traversal and absolute paths rejected
        doc = json.loads(original_manifest)
        doc["files"]["../escape.txt"] = {"bytes": 1, "sha256": "0" * 64}
        doc["files"]["/etc/hosts"] = {"bytes": 1, "sha256": "0" * 64}
        manifest_path.write_text(json.dumps(doc), encoding="utf-8")
        bad = s.verify_manifest()
        self.assertIn("invalid path ../escape.txt", bad)
        self.assertIn("invalid path /etc/hosts", bad)

    def test_fetched_by_from_environment(self) -> None:
        """Regression test: fetched_by reflects environment (github-actions / worker / local)."""
        self.assertEqual(collect.detect_fetched_by({}), "local")
        self.assertEqual(collect.detect_fetched_by({"GITHUB_ACTIONS": "true"}), "github-actions")
        self.assertEqual(collect.detect_fetched_by({"VINTAGELOG_FETCHED_BY": "worker"}), "worker")

        self._run(self.answers(fng_body(T0, [40]), snapshot_metrics_body("2026-11-06T00:10:00Z")), environ={})
        self.assertEqual(Store(self.root).status()["sources"]["altme_fng"]["last_ok_by"], "local")

        self.clock.t = T0 + timedelta(hours=1)
        self._run(
            self.answers(fng_body(T0, [40]), snapshot_metrics_body("2026-11-06T01:10:00Z")),
            environ={"GITHUB_ACTIONS": "true"},
        )
        self.assertEqual(Store(self.root).status()["sources"]["altme_fng"]["last_ok_by"], "github-actions")

    def test_reference_period_and_treasury_example_source(self) -> None:
        """Macro series store reference_period and normalize percent to fraction."""
        reg = Registry([make_treasury_source()])
        body = treasury_body("2026-10-31", bills="4.250", notes="3.610")
        fetcher = FakeFetcher(self.clock, {reg["treasury_avg_rates"].url: (200, body)})
        collect.run(
            self.root,
            reg,
            sources=["treasury_avg_rates"],
            backfill=False,
            trigger="manual",
            collector_commit=None,
            fetcher=fetcher,
            now=self.clock,
        )
        rows = load.rows(Store(self.root), "ust.avg_rate.bills")
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["reference_period"], "2026-10")
        self.assertAlmostEqual(rows[0]["value_norm"], 0.0425)
        self.assertEqual(rows[0]["unit_norm"], "fraction")
        vintage = load.vintage_as_of(rows, T0 + timedelta(minutes=1))
        self.assertEqual(len(vintage), 1)
        self.assertEqual(vintage[0]["reference_period"], "2026-10")

    def test_load_config_and_entry_points(self) -> None:
        """TOML config loader and Python entry-point discovery work cleanly."""
        cfg = load_config(REPO / "examples/vintagelog.toml")
        self.assertEqual(cfg.dataset, "vintagelog-example")
        self.assertEqual(cfg.registry.ids(), ["treasury_avg_rates"])
        for src in cfg.registry.values():
            self.assertTrue(src.terms_url.startswith("https://"))
            self.assertTrue(src.attribution)

        custom_source = Source(
            id="ep_source",
            provider="Entry Point Provider",
            url="https://ep.example.test/data",
            terms_url="https://ep.example.test/terms",
            attribution="Entry Point Provider (https://ep.example.test/terms)",
            cadence="daily",
            series=(Series("ep.val", "EP", "unit", "unit", 1.0, 0.0, 100.0),),
            parse=lambda b, t: [],
        )
        fake_ep = mock.Mock()
        fake_ep.name = "ep_source"
        fake_ep.load.return_value = lambda: custom_source
        with mock.patch.object(importlib.metadata, "entry_points", return_value=[fake_ep]):
            reg = Registry.load_entry_points()
        self.assertIn("ep_source", reg)

    def test_quality_uses_config_cadence_and_staleness_without_special_cases(self) -> None:
        """Quality report uses per-source cadence and source_stale_after from Registry."""
        self._run(self.answers(fng_body(T0, [40, 38]), snapshot_metrics_body("2026-11-06T00:10:00Z")))
        rep = quality.report(
            Store(self.root),
            T0 + timedelta(hours=1),
            registry=self.registry,
            schedule_minutes=(0, 720),
        )
        self.assertEqual(rep["series"]["altme.fng"]["cadence"], "daily")
        self.assertIn("daily_missing", rep["series"]["altme.fng"])
        self.assertEqual(rep["series"]["demo.share"]["cadence"], "snapshot")
        self.assertIn("snapshot_max_gap_h", rep["series"]["demo.share"])
        self.assertEqual(rep["stale_sources"], [])
        md = quality.to_markdown(rep)
        self.assertIn("vintagelog quality report", md)


class HttpTest(unittest.TestCase):
    """Ported reference HTTP tests (10-13 of 22) plus HTTPException and 403 regression tests."""

    class Resp:
        def __init__(self, status: int, body: bytes, headers: dict[str, str]) -> None:
            self.status, self.body, self.headers = status, body, headers

        def __enter__(self) -> HttpTest.Resp:
            return self

        def __exit__(self, *args: object) -> None:
            return None

        def read(self, n: int) -> bytes:
            return self.body[:n]

    def test_retries_429_then_succeeds_with_backoff(self) -> None:
        calls: list[int] = []
        sleeps: list[float] = []

        def opener(req: Any, timeout: float) -> Any:
            del timeout
            calls.append(1)
            if len(calls) < 3:
                raise urllib.error.HTTPError(
                    req.full_url, 429, "Too Many", _headers({"Retry-After": "3"}), None
                )
            return self.Resp(200, b"{}", {"Date": "Fri, 06 Nov 2026 00:30:00 GMT"})

        r = fetch("https://example.invalid/x", opener=opener, sleep=sleeps.append)
        self.assertTrue(r.ok)
        self.assertEqual(sleeps, [3.0, 3.0])
        self.assertEqual([a.status for a in r.attempts], [429, 429, 200])
        self.assertEqual(r.server_date, datetime(2026, 11, 6, 0, 30, 0, tzinfo=UTC))

    def test_geo_block_is_not_retried(self) -> None:
        def opener(req: Any, timeout: float) -> Any:
            del timeout
            raise urllib.error.HTTPError(
                req.full_url, 451, "Unavailable For Legal Reasons", _headers({}), None
            )

        sleeps: list[float] = []
        r = fetch("https://example.invalid/x", opener=opener, sleep=sleeps.append)
        self.assertFalse(r.ok)
        self.assertEqual((r.status, r.error, len(r.attempts), sleeps), (451, "HTTP 451", 1, []))

    def test_403_is_not_retried(self) -> None:
        def opener(req: Any, timeout: float) -> Any:
            del timeout
            raise urllib.error.HTTPError(req.full_url, 403, "Forbidden", _headers({}), None)

        sleeps: list[float] = []
        r = fetch("https://example.invalid/x", opener=opener, sleep=sleeps.append)
        self.assertFalse(r.ok)
        self.assertEqual((r.status, r.error, len(r.attempts), sleeps), (403, "HTTP 403", 1, []))

    def test_network_errors_give_up_after_the_attempts(self) -> None:
        def opener(req: Any, timeout: float) -> Any:
            del req, timeout
            raise urllib.error.URLError("down")

        sleeps: list[float] = []
        r = fetch("https://example.invalid/x", opener=opener, sleep=sleeps.append, attempts=3, base_delay=1.0)
        self.assertFalse(r.ok)
        self.assertEqual(len(r.attempts), 3)
        self.assertEqual(len(sleeps), 2)
        self.assertTrue(1.0 <= sleeps[0] < 2.0 and 2.0 <= sleeps[1] < 3.0)

    def test_only_https(self) -> None:
        with self.assertRaises(ValueError):
            fetch("http://example.invalid/x")

    def test_http_exception_is_retried_and_does_not_abort_run(self) -> None:
        """Regression test: http.client.HTTPException (e.g. IncompleteRead) becomes a per-source failure."""
        sleeps: list[float] = []

        def broken_opener(req: Any, timeout: float) -> Any:
            del req, timeout
            raise http.client.IncompleteRead(b"partial")

        r = fetch(
            "https://example.invalid/x",
            opener=broken_opener,
            sleep=sleeps.append,
            attempts=3,
            base_delay=0.1,
        )
        self.assertFalse(r.ok)
        self.assertIsNone(r.status)
        self.assertEqual(len(r.attempts), 3)
        self.assertEqual(len(sleeps), 2)
        assert r.error is not None
        self.assertIn("IncompleteRead", r.error)

        # Inside a multi-source run, an IncompleteRead on source 1 must NOT abort source 2
        with tempfile.TemporaryDirectory() as tmp:
            clock = Clock(T0)
            reg = make_test_registry()
            good_metrics = snapshot_metrics_body("2026-11-06T00:10:00Z")

            def mixed_fetcher(url: str, **kwargs: Any) -> FetchResult:
                del kwargs
                if url == reg["altme_fng"].url:
                    return fetch(url, opener=broken_opener, sleep=lambda _: None, attempts=2, now=clock)
                return FetchResult(
                    url=url, status=200, body=good_metrics, received_at=clock(), server_date=clock()
                )

            rec = collect.run(
                Path(tmp),
                reg,
                sources=["altme_fng", "demo_metrics"],
                backfill=False,
                trigger="schedule",
                collector_commit="abc",
                fetcher=mixed_fetcher,
                now=clock,
            )
            by_src = {e["source"]: e for e in rec["sources"]}
            self.assertIn("IncompleteRead", by_src["altme_fng"]["error"])
            self.assertIsNone(by_src["demo_metrics"]["error"])
            self.assertEqual(by_src["demo_metrics"]["n_new"], 2)


if __name__ == "__main__":
    unittest.main()
