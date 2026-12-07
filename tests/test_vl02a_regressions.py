"""Regression tests for all VL-02A findings (TRIAGE-1 part A: CX-VL-1 findings 1-6, 12, 14-16)."""

from __future__ import annotations

import contextlib
import gzip
import io
import json
import tempfile
import unittest
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from unittest import mock
from zoneinfo import ZoneInfo

from tests.fixtures import (
    Clock,
    FakeFetcher,
    fng_body,
    make_test_registry,
    snapshot_metrics_body,
)
from tests.test_landing import FakeWorker, answers, worker_run
from vintagelog import cli, collect, load
from vintagelog.sources import (
    Registry,
    Series,
    Source,
    load_config,
    make_json_records_parser,
)
from vintagelog.store import Store, StoreIntegrityError

T0 = datetime(2026, 1, 2, 12, 0, 0, tzinfo=UTC)


class VL02ARegressionTest(unittest.TestCase):
    """Regression suite covering every VL-02A point-in-time and store-integrity finding."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name) / "store"
        self.registry = make_test_registry()

    def tearDown(self) -> None:
        self.tmp.cleanup()

    # --- Finding 1: Subsecond truncation & offset/precision rules ----------------------------

    def test_f1_subsecond_receipt_not_visible_before_receipt_in_as_of_and_daily(self) -> None:
        """Finding 1: value received at 12:00:00.900000Z must not appear at 12:00:00.100000Z."""
        t_rx = datetime(2026, 1, 2, 12, 0, 0, 900000, tzinfo=UTC)
        clock = Clock(t_rx)
        fng = fng_body(t_rx, [55])
        collect.run(
            self.root,
            self.registry,
            sources=["altme_fng"],
            backfill=False,
            trigger="manual",
            collector_commit="abc",
            fetcher=FakeFetcher(clock, {self.registry["altme_fng"].url: (200, fng)}),
            now=clock,
        )
        rows = load.rows(Store(self.root), "altme.fng")
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["available_time"], "2026-01-02T12:00:00.900000Z")

        t_before = datetime(2026, 1, 2, 12, 0, 0, 100000, tzinfo=UTC)
        self.assertIsNone(load.as_of(rows, t_before, basis="observed"))
        self.assertEqual(load.vintage_as_of(rows, t_before, basis="observed"), [])

        daily_before = load.daily(
            rows,
            date(2026, 1, 2),
            date(2026, 1, 2),
            decision_time=time(12, 0, 0, 100000),
            basis="observed",
        )
        self.assertIsNone(daily_before[0]["value_norm"])
        self.assertEqual(daily_before[0]["decision_time"], "2026-01-02T12:00:00.100000Z")

        got_at = load.as_of(rows, t_rx, basis="observed")
        assert got_at is not None
        self.assertEqual(got_at["value_norm"], 55.0)

        daily_at = load.daily(
            rows,
            date(2026, 1, 2),
            date(2026, 1, 2),
            decision_time=time(12, 0, 0, 900000),
            basis="observed",
        )
        self.assertEqual(daily_at[0]["value_norm"], 55.0)
        self.assertEqual(daily_at[0]["known_from"], "2026-01-02T12:00:00.900000Z")

    def test_f1_offset_iso_and_legacy_second_only_strict_next_second(self) -> None:
        """Finding 1: offset ISO timestamps convert to UTC; second-only rows wait for next whole second."""
        offset_second_row = {
            "schema": 1,
            "series": "altme.fng",
            "event_time": "2026-01-02T00:00:00Z",
            "first_observed_time": "2026-01-02T11:00:00-01:00",  # denotes 12:00:00 UTC (second-only)
            "available_time": "2026-01-02T11:00:00-01:00",
            "assumed_available_time": "2026-01-02T11:00:00-01:00",
            "backfill": False,
            "value": "55",
            "value_norm": 55.0,
            "validation": "ok",
            "revises": None,
            "run_id": "20260102T120000Z",
        }
        # 11:30 UTC is 30 minutes BEFORE 11:00-01:00 (12:00 UTC)
        self.assertIsNone(load.as_of([offset_second_row], datetime(2026, 1, 2, 11, 30, tzinfo=UTC)))
        # Second-only precision in strict mode is NOT eligible at 12:00:00.000000Z or 12:00:00.999999Z
        self.assertIsNone(load.as_of([offset_second_row], datetime(2026, 1, 2, 12, 0, 0, tzinfo=UTC)))
        self.assertIsNone(load.as_of([offset_second_row], datetime(2026, 1, 2, 12, 0, 0, 999999, tzinfo=UTC)))
        # Becomes eligible at the next whole second: 12:00:01.000000Z
        got = load.as_of([offset_second_row], datetime(2026, 1, 2, 12, 0, 1, tzinfo=UTC))
        assert got is not None
        self.assertEqual(got["value_norm"], 55.0)

        # Offset ISO WITH microsecond precision is eligible at exact 12:00:00.000000Z (not 11:30Z)
        offset_us_row = dict(
            offset_second_row,
            first_observed_time="2026-01-02T11:00:00.000000-01:00",
            available_time="2026-01-02T11:00:00.000000-01:00",
        )
        self.assertIsNone(load.as_of([offset_us_row], datetime(2026, 1, 2, 11, 30, tzinfo=UTC)))
        self.assertIsNone(load.as_of([offset_us_row], datetime(2026, 1, 2, 11, 59, 59, 999999, tzinfo=UTC)))
        got_us = load.as_of([offset_us_row], datetime(2026, 1, 2, 12, 0, 0, tzinfo=UTC))
        assert got_us is not None
        self.assertEqual(got_us["value_norm"], 55.0)

    # --- Finding 2: Late receipts rewrite revisions ------------------------------------------

    def test_f2_late_earlier_receipt_preserves_receipt_order_and_hides_future_revises(self) -> None:
        """Finding 2: ingesting Jan 3 noon (Jan2=80, Jan3=70) then Jan 2 09:00 (Jan2=20)."""
        jan2 = datetime(2026, 1, 2, 0, 0, tzinfo=UTC)
        jan3 = datetime(2026, 1, 3, 0, 0, tzinfo=UTC)
        jan3_noon = datetime(2026, 1, 3, 12, 0, tzinfo=UTC)
        jan2_0900 = datetime(2026, 1, 2, 9, 0, tzinfo=UTC)

        # Step 1: ingest Jan 3 noon batch first (Jan 3 = 70, Jan 2 = 80)
        clock = Clock(jan3_noon)
        collect.run(
            self.root,
            self.registry,
            sources=["altme_fng"],
            backfill=False,
            trigger="schedule",
            collector_commit="abc",
            fetcher=FakeFetcher(clock, {self.registry["altme_fng"].url: (200, fng_body(jan3, [70, 80]))}),
            now=clock,
        )

        # Step 2: ingest late-arriving Jan 2 09:00 Worker receipt (Jan 2 = 20)
        store = Store(self.root)
        late_rec = worker_run(
            self.registry,
            jan2_0900 - timedelta(seconds=1),  # received_at = jan2_0900
            {"altme_fng": (200, fng_body(jan2, [20]))},
        )
        collect.ingest_worker_run(store, self.registry, late_rec, collector_commit="abc", now=jan3_noon)
        collect.finalize(store, self.registry, jan3_noon, "abc")
        self.assertEqual(store.verify_manifest(), [])

        rows = load.rows(store, "altme.fng")
        jan2_noon = datetime(2026, 1, 2, 12, 0, tzinfo=UTC)

        # Strict observed at Jan 2 noon: value 20, revises MUST be None (must NOT leak value 80)
        obs_jan2 = load.as_of(rows, jan2_noon, basis="observed")
        assert obs_jan2 is not None
        self.assertEqual(obs_jan2["value"], "20")
        self.assertIsNone(obs_jan2["revises"])

        # Assumed at Jan 2 noon (as_of and daily): value 20 (NOT 80! 80 is a revision received Jan 3)
        ass_jan2 = load.as_of(rows, jan2_noon, basis="assumed")
        assert ass_jan2 is not None
        self.assertEqual(ass_jan2["value"], "20")
        self.assertIsNone(ass_jan2["revises"])

        daily_ass = load.daily(
            rows,
            date(2026, 1, 2),
            date(2026, 1, 2),
            decision_time=time(12, 0),
            basis="assumed",
        )
        self.assertEqual(daily_ass[0]["value_norm"], 20.0)

        # At Jan 3 13:00, vintage has Jan 2 revised to 80 with revises pointing to 20 (Jan 2 09:00)
        vintage_jan3 = load.vintage_as_of(rows, datetime(2026, 1, 3, 13, 0, tzinfo=UTC), basis="observed")
        by_ev = {r["event_time"]: r for r in vintage_jan3}
        self.assertEqual(by_ev["2026-01-02T00:00:00Z"]["value"], "80")
        self.assertEqual(
            by_ev["2026-01-02T00:00:00Z"]["revises"],
            {"value": "20", "first_observed_time": "2026-01-02T09:00:00.000000Z"},
        )

        # Derived revisions/ file records 20 -> 80 in receipt order
        rev_lines = [
            json.loads(line)
            for line in (self.root / "revisions/altme_fng.jsonl").read_text(encoding="utf-8").splitlines()
        ]
        self.assertEqual(len(rev_lines), 1)
        self.assertEqual((rev_lines[0]["old_value"], rev_lines[0]["new_value"]), ("20", "80"))

    def test_f2_late_identical_value_receipt_not_dropped_as_duplicate(self) -> None:
        """Finding 2: ingesting value 60 at noon then 09:00 must keep 09:00 so 10:00 query sees 60."""
        jan2 = datetime(2026, 1, 2, 0, 0, tzinfo=UTC)
        noon = datetime(2026, 1, 2, 12, 0, tzinfo=UTC)
        nine_am = datetime(2026, 1, 2, 9, 0, tzinfo=UTC)

        clock = Clock(noon)
        collect.run(
            self.root,
            self.registry,
            sources=["altme_fng"],
            backfill=False,
            trigger="schedule",
            collector_commit="abc",
            fetcher=FakeFetcher(clock, {self.registry["altme_fng"].url: (200, fng_body(jan2, [60]))}),
            now=clock,
        )
        store = Store(self.root)
        earlier = worker_run(
            self.registry,
            nine_am - timedelta(seconds=1),
            {"altme_fng": (200, fng_body(jan2, [60]))},
        )
        collect.ingest_worker_run(store, self.registry, earlier, collector_commit="abc", now=noon)
        collect.finalize(store, self.registry, noon, "abc")
        self.assertEqual(store.verify_manifest(), [])

        rows = load.rows(store, "altme.fng")
        at_10 = load.as_of(rows, datetime(2026, 1, 2, 10, 0, tzinfo=UTC), basis="observed")
        assert at_10 is not None
        self.assertEqual(at_10["value"], "60")
        self.assertEqual(at_10["first_observed_time"], "2026-01-02T09:00:00.000000Z")
        self.assertIsNone(at_10["revises"])

        at_13 = load.as_of(rows, datetime(2026, 1, 2, 13, 0, tzinfo=UTC), basis="observed")
        assert at_13 is not None
        self.assertEqual(at_13["value"], "60")
        self.assertIsNone(at_13["revises"])
        self.assertFalse((self.root / "revisions/altme_fng.jsonl").exists())

    def test_f2_tie_breaking_by_run_id_and_source_order(self) -> None:
        """Finding 2: equal receipt timestamps break ties deterministically by run_id then source_order."""
        base = {
            "schema": 2,
            "series": "s",
            "event_time": "2026-01-02T00:00:00Z",
            "first_observed_time": "2026-01-02T12:00:00.000000Z",
            "available_time": "2026-01-02T12:00:00.000000Z",
            "assumed_available_time": "2026-01-02T12:00:00.000000Z",
            "backfill": False,
            "validation": "ok",
            "revises": None,
        }
        r_b = dict(
            base, value="20", value_norm=20.0, run_id="20260102T120000Z-000000-00000002", source_order=0
        )
        r_a = dict(
            base, value="10", value_norm=10.0, run_id="20260102T120000Z-000000-00000001", source_order=0
        )
        r_b2 = dict(
            base, value="30", value_norm=30.0, run_id="20260102T120000Z-000000-00000002", source_order=1
        )

        got = load.as_of([r_b2, r_a, r_b], datetime(2026, 1, 2, 12, 0, 0, tzinfo=UTC))
        assert got is not None
        self.assertEqual(got["value"], "30")
        self.assertEqual(
            got["revises"],
            {"value": "20", "first_observed_time": "2026-01-02T12:00:00.000000Z"},
        )

    def test_f2_schema1_corrupted_future_revises_not_exposed(self) -> None:
        """Finding 2: legacy schema-1 row with write-time revises pointing to the future is sanitized."""
        bad_row = {
            "schema": 1,
            "series": "altme.fng",
            "event_time": "2026-01-02T00:00:00Z",
            "first_observed_time": "2026-01-02T09:00:00.000000Z",
            "available_time": "2026-01-02T09:00:00.000000Z",
            "assumed_available_time": "2026-01-02T09:00:00.000000Z",
            "backfill": False,
            "value": "20",
            "value_norm": 20.0,
            "validation": "ok",
            "revises": {"value": "80", "first_observed_time": "2026-01-03T12:00:00Z"},
            "run_id": "20260102T090000Z",
        }
        got = load.as_of([bad_row], datetime(2026, 1, 2, 12, 0, tzinfo=UTC))
        assert got is not None
        self.assertEqual(got["value"], "20")
        self.assertIsNone(got["revises"])

    # --- Finding 3: Assumed lag before publication & valid-only live/backfill ----------------

    def test_f3_negative_assumed_lag_rejected_in_source_and_toml(self) -> None:
        """Finding 3: negative assumed_lag is rejected by Source and TOML config loader."""
        with self.assertRaises(ValueError):
            Source(
                id="bad_lag",
                provider="Test",
                url="https://example.test/data",
                terms_url="https://example.test/terms",
                attribution="Test",
                assumed_lag=timedelta(hours=-2),
                series=(Series("bad.x", "X", "u", "u"),),
                parse=lambda b, t: [],
            )

        toml_path = Path(self.tmp.name) / "neg_lag.toml"
        toml_path.write_text(
            """
dataset = "test"
[[sources]]
id = "bad_lag"
provider = "Test"
url = "https://example.test/data"
terms_url = "https://example.test/terms"
attribution = "Test"
parser = "altme_fng"
assumed_lag_hours = -2.0
[[sources.series]]
id = "altme.fng"
asset = "market:crypto"
unit = "index_0_100"
""",
            encoding="utf-8",
        )
        with self.assertRaises(ValueError):
            load_config(toml_path)

    def test_f3_explicit_published_time_bounds_assumed_availability_and_flags_contradictions(self) -> None:
        """Finding 3: published_time is a lower bound for assumed_available_time; contradictions flagged."""
        series = (Series("pub.val", "PUB", "index", "index", 1.0, 0.0, 100.0, field="val"),)
        src = Source(
            id="pub_src",
            provider="PubTest",
            url="https://pub.example.test/v1",
            terms_url="https://pub.example.test/terms",
            attribution="PubTest",
            cadence="daily",
            assumed_lag=timedelta(hours=2),
            series=series,
            parse=make_json_records_parser(
                series,
                {
                    "data_path": "data",
                    "event_time_field": "event_at",
                    "published_time_field": "published_at",
                },
            ),
        )
        reg = Registry([src])
        jan3_noon = datetime(2026, 1, 3, 12, 0, tzinfo=UTC)
        body = json.dumps(
            {
                "data": [
                    {
                        "event_at": "2026-01-03T00:00:00Z",
                        "published_at": "2026-01-03T11:00:00Z",
                        "val": 61,
                    },
                    {
                        "event_at": "2026-01-02T00:00:00Z",
                        "published_at": "2026-01-02T11:00:00Z",
                        "val": 57,
                    },
                ]
            }
        ).encode()
        clock = Clock(jan3_noon)
        collect.run(
            self.root,
            reg,
            sources=["pub_src"],
            backfill=False,
            trigger="manual",
            collector_commit="abc",
            fetcher=FakeFetcher(clock, {src.url: (200, body)}),
            now=clock,
        )
        rows = load.rows(Store(self.root), "pub.val")
        by_ev = {r["event_time"]: r for r in rows}
        self.assertEqual(
            by_ev["2026-01-02T00:00:00Z"]["assumed_available_time"],
            "2026-01-02T11:00:00.000000Z",
        )

        # At Jan 2 06:00, both assumed as_of and daily must return None (NOT 57!)
        self.assertIsNone(load.as_of(rows, datetime(2026, 1, 2, 6, 0, tzinfo=UTC), basis="assumed"))
        d_ass = load.daily(
            rows,
            date(2026, 1, 2),
            date(2026, 1, 2),
            decision_time=time(6, 0),
            basis="assumed",
        )
        self.assertIsNone(d_ass[0]["value_norm"])
        self.assertEqual(d_ass[0]["basis"], "assumed")
        self.assertTrue(d_ass[0]["is_estimate"])

        # At Jan 2 11:00, assumed returns 57; observed still returns None
        got_ass = load.as_of(rows, datetime(2026, 1, 2, 11, 0, tzinfo=UTC), basis="assumed")
        assert got_ass is not None
        self.assertEqual(got_ass["value_norm"], 57.0)
        self.assertIsNone(load.as_of(rows, datetime(2026, 1, 2, 11, 0, tzinfo=UTC), basis="observed"))

        # Contradictory publication clocks are flagged in issues
        contra_root = Path(self.tmp.name) / "contra"
        contra_body = json.dumps(
            {
                "data": [
                    {
                        "event_at": "2026-01-02T05:00:00Z",
                        "published_at": "2026-01-02T04:00:00Z",  # published before event
                        "val": 42,
                    },
                    {
                        "event_at": "2026-01-03T00:00:00Z",
                        "published_at": "2026-01-03T15:00:00Z",  # published after received (noon)
                        "val": 43,
                    },
                ]
            }
        ).encode()
        collect.run(
            contra_root,
            reg,
            sources=["pub_src"],
            backfill=False,
            trigger="manual",
            collector_commit="abc",
            fetcher=FakeFetcher(clock, {src.url: (200, contra_body)}),
            now=clock,
        )
        c_rows = {r["event_time"]: r for r in Store(contra_root).observations("pub_src")}
        self.assertIn("published_before_event", c_rows["2026-01-02T05:00:00Z"]["issues"])
        self.assertIn("published_after_received", c_rows["2026-01-03T00:00:00Z"]["issues"])

    def test_f3_invalid_future_row_does_not_reclassify_valid_live_row_and_per_series_max(self) -> None:
        """Finding 3: one invalid future row must not turn a valid live row into backfill."""
        jan2_noon = datetime(2026, 1, 2, 12, 0, tzinfo=UTC)
        # Response received on Jan 2 noon contains an invalid Jan 3 future row + valid Jan 2 row
        jan3 = datetime(2026, 1, 3, 0, 0, tzinfo=UTC)
        body = fng_body(jan3, [99, 50])  # Jan 3 = 99 (future -> fail), Jan 2 = 50 (valid live)
        clock = Clock(jan2_noon)
        collect.run(
            self.root,
            self.registry,
            sources=["altme_fng"],
            backfill=False,
            trigger="manual",
            collector_commit="abc",
            fetcher=FakeFetcher(clock, {self.registry["altme_fng"].url: (200, body)}),
            now=clock,
        )
        by_ev = {r["event_time"]: r for r in Store(self.root).observations("altme_fng")}
        self.assertEqual(by_ev["2026-01-03T00:00:00Z"]["validation"], "fail")
        self.assertIn("event_in_future", by_ev["2026-01-03T00:00:00Z"]["issues"])
        valid_jan2 = by_ev["2026-01-02T00:00:00Z"]
        self.assertFalse(valid_jan2["backfill"])
        self.assertEqual(valid_jan2["assumed_available_time"], "2026-01-02T12:00:00.000000Z")

        # Must NOT be eligible at 04:00 (eight hours before receipt) on either basis
        rows = load.rows(Store(self.root), "altme.fng")
        self.assertIsNone(load.as_of(rows, datetime(2026, 1, 2, 4, 0, tzinfo=UTC), basis="assumed"))
        self.assertIsNone(load.as_of(rows, datetime(2026, 1, 2, 4, 0, tzinfo=UTC), basis="observed"))

        # Multi-series source: newest valid row is determined per series
        multi_root = Path(self.tmp.name) / "multi"
        s_a = Series("multi.a", "A", "u", "u", 1.0, 0.0, 100.0)
        s_b = Series("multi.b", "B", "u", "u", 1.0, 0.0, 100.0)
        multi_src = Source(
            id="multi_src",
            provider="Multi",
            url="https://multi.example.test/v1",
            terms_url="https://multi.example.test/terms",
            attribution="Multi",
            assumed_lag=timedelta(hours=2),
            series=(s_a, s_b),
            parse=lambda _b, _t: [
                {"series": "multi.a", "asset": "A", "event_time": "2026-01-03T00:00:00Z", "value": 10},
                {"series": "multi.b", "asset": "B", "event_time": "2026-01-02T00:00:00Z", "value": 20},
            ],
        )
        jan3_noon = datetime(2026, 1, 3, 12, 0, tzinfo=UTC)
        c3 = Clock(jan3_noon)
        collect.run(
            multi_root,
            Registry([multi_src]),
            sources=["multi_src"],
            backfill=False,
            trigger="manual",
            collector_commit="abc",
            fetcher=FakeFetcher(c3, {multi_src.url: (200, b"{}")}),
            now=c3,
        )
        m_rows = {r["series"]: r for r in Store(multi_root).observations("multi_src")}
        self.assertFalse(m_rows["multi.a"]["backfill"])
        self.assertFalse(m_rows["multi.b"]["backfill"])
        self.assertEqual(m_rows["multi.b"]["assumed_available_time"], "2026-01-03T12:00:00.000000Z")

    # --- Finding 4: Daily cutoff with time zones (DST gaps and folds) ------------------------

    def test_f4_daily_europe_paris_july_and_both_dst_change_days(self) -> None:
        """Finding 4: Europe/Paris in July (CEST=UTC+2), spring DST gap, and autumn DST fold."""
        paris = ZoneInfo("Europe/Paris")

        # 1. July 2: value 56 collected at 11:00 UTC. Noon Paris = 10:00 UTC -> must NOT see 56!
        jul2_11 = datetime(2026, 7, 2, 11, 0, tzinfo=UTC)
        clock = Clock(jul2_11)
        collect.run(
            self.root,
            self.registry,
            sources=["altme_fng"],
            backfill=False,
            trigger="manual",
            collector_commit="abc",
            fetcher=FakeFetcher(clock, {self.registry["altme_fng"].url: (200, fng_body(jul2_11, [56]))}),
            now=clock,
        )
        rows = load.rows(Store(self.root), "altme.fng")
        res_jul = load.daily(
            rows,
            date(2026, 7, 2),
            date(2026, 7, 2),
            decision_time=time(12, 0, tzinfo=paris),
            basis="observed",
        )
        self.assertEqual(res_jul[0]["decision_time"], "2026-07-02T10:00:00.000000Z")
        self.assertIsNone(res_jul[0]["value_norm"])

        # CLI --daily-at 12:00 --tz Europe/Paris matches
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = cli.main(
                [
                    "asof",
                    "--store",
                    str(self.root),
                    "--series",
                    "altme.fng",
                    "--start",
                    "2026-07-02",
                    "--end",
                    "2026-07-02",
                    "--daily-at",
                    "12:00",
                    "--tz",
                    "Europe/Paris",
                ]
            )
        self.assertEqual(rc, 0)
        self.assertIn("2026-07-02T10:00:00.000000Z,,", buf.getvalue())

        # 2. Spring-forward DST gap: 2026-03-29 02:30 Europe/Paris (02:00 CET -> 03:00 CEST = 01:00 UTC)
        gap_root = Path(self.tmp.name) / "dst_gap"
        gap_rx = datetime(2026, 3, 29, 1, 15, tzinfo=UTC)  # 03:15 CEST, after transition
        gap_clock = Clock(gap_rx)
        collect.run(
            gap_root,
            self.registry,
            sources=["altme_fng"],
            backfill=False,
            trigger="manual",
            collector_commit="abc",
            fetcher=FakeFetcher(gap_clock, {self.registry["altme_fng"].url: (200, fng_body(gap_rx, [71]))}),
            now=gap_clock,
        )
        gap_rows = load.rows(Store(gap_root), "altme.fng")
        fwd = load.daily(
            gap_rows,
            date(2026, 3, 29),
            date(2026, 3, 29),
            decision_time=time(2, 30, tzinfo=paris),
            basis="observed",
            nonexistent="shift_forward",
        )
        self.assertEqual(fwd[0]["decision_time"], "2026-03-29T01:00:00.000000Z")
        self.assertIsNone(fwd[0]["value_norm"])

        bwd = load.daily(
            gap_rows,
            date(2026, 3, 29),
            date(2026, 3, 29),
            decision_time=time(2, 30, tzinfo=paris),
            basis="observed",
            nonexistent="shift_backward",
        )
        self.assertEqual(bwd[0]["decision_time"], "2026-03-29T00:59:59.999999Z")
        self.assertIsNone(bwd[0]["value_norm"])

        with self.assertRaises(ValueError):
            load.daily(
                gap_rows,
                date(2026, 3, 29),
                date(2026, 3, 29),
                decision_time=time(2, 30, tzinfo=paris),
                basis="observed",
                nonexistent="raise",
            )

        # 3. Fall-back DST fold: 2026-10-25 02:30 Europe/Paris occurs twice:
        #    fold=0 -> 00:30 UTC (CEST, UTC+2), fold=1 -> 01:30 UTC (CET, UTC+1)
        fold_root = Path(self.tmp.name) / "dst_fold"
        fold_rx = datetime(2026, 10, 25, 1, 0, tzinfo=UTC)  # between fold=0 and fold=1
        fold_clock = Clock(fold_rx)
        collect.run(
            fold_root,
            self.registry,
            sources=["altme_fng"],
            backfill=False,
            trigger="manual",
            collector_commit="abc",
            fetcher=FakeFetcher(fold_clock, {self.registry["altme_fng"].url: (200, fng_body(fold_rx, [82]))}),
            now=fold_clock,
        )
        fold_rows = load.rows(Store(fold_root), "altme.fng")
        f0 = load.daily(
            fold_rows,
            date(2026, 10, 25),
            date(2026, 10, 25),
            decision_time=time(2, 30, tzinfo=paris, fold=0),
            basis="observed",
        )
        self.assertEqual(f0[0]["decision_time"], "2026-10-25T00:30:00.000000Z")
        self.assertIsNone(f0[0]["value_norm"])

        f1 = load.daily(
            fold_rows,
            date(2026, 10, 25),
            date(2026, 10, 25),
            decision_time=time(2, 30, tzinfo=paris, fold=1),
            basis="observed",
        )
        self.assertEqual(f1[0]["decision_time"], "2026-10-25T01:30:00.000000Z")
        self.assertEqual(f1[0]["value_norm"], 82.0)

    # --- Finding 5: Raw archives overwritten -------------------------------------------------

    def test_f5_same_second_runs_and_repeated_sources_preserve_raw_and_verify_body_digests(self) -> None:
        """Finding 5: same-second runs keep raw bodies; repeated sources dedupe; verify checks digests."""
        clock = Clock(T0)
        body40 = fng_body(T0, [40])
        body41 = fng_body(T0, [41])

        rec1 = collect.run(
            self.root,
            self.registry,
            sources=["altme_fng", "altme_fng"],  # repeated source id deduplicated
            backfill=False,
            trigger="manual",
            collector_commit="abc",
            fetcher=FakeFetcher(clock, {self.registry["altme_fng"].url: (200, body40)}),
            now=clock,
        )
        self.assertEqual(len(rec1["sources"]), 1)

        # CLI --source deduplication check
        with mock.patch.object(collect, "process", return_value={"worker_runs": [], "direct": None}) as m:
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                rc = cli.main(
                    [
                        "collect",
                        "--config",
                        str(Path(__file__).resolve().parents[1] / "examples/alternative-private.toml"),
                        "--store",
                        str(self.root),
                        "--source",
                        "altme_fng",
                        "--source",
                        "altme_fng",
                    ]
                )
        self.assertEqual(rc, 0)
        self.assertEqual(m.call_args.kwargs["sources"], ["altme_fng"])

        # Second run at the EXACT same instant (frozen clock) with value 41
        rec2 = collect.run(
            self.root,
            self.registry,
            sources=["altme_fng"],
            backfill=False,
            trigger="manual",
            collector_commit="abc",
            fetcher=FakeFetcher(clock, {self.registry["altme_fng"].url: (200, body41)}),
            now=clock,
        )
        self.assertNotEqual(rec1["run_id"], rec2["run_id"])
        raw1 = rec1["sources"][0]["raw"]
        raw2 = rec2["sources"][0]["raw"]
        self.assertNotEqual(raw1["path"], raw2["path"])
        self.assertEqual(gzip.decompress((self.root / raw1["path"]).read_bytes()), body40)
        self.assertEqual(gzip.decompress((self.root / raw2["path"]).read_bytes()), body41)

        store = Store(self.root)
        self.assertEqual(store.verify_manifest(), [])

        # Even if someone overwrites a raw archive AND rewrites manifest.json with the new file hash,
        # verify_manifest() MUST catch the mismatch against the observation/run recorded body digest!
        (self.root / raw1["path"]).write_bytes(gzip.compress(body41, mtime=0))
        store.write_manifest("2026-01-02T12:00:05.000000Z", "abc")
        problems = store.verify_manifest()
        self.assertTrue(any("raw digest mismatch" in p for p in problems), problems)

    # --- Finding 6: Collection blesses a damaged store ---------------------------------------

    def test_f6_collection_refuses_to_bless_damaged_store_and_cli_exits_nonzero(self) -> None:
        """Finding 6: deleting a referenced raw gzip stops process()/run()/CLI from blessing the store."""
        clock = Clock(T0)
        rec = collect.run(
            self.root,
            self.registry,
            sources=["altme_fng"],
            backfill=False,
            trigger="manual",
            collector_commit="abc",
            fetcher=FakeFetcher(clock, {self.registry["altme_fng"].url: (200, fng_body(T0, [40]))}),
            now=clock,
        )
        raw_file = self.root / rec["sources"][0]["raw"]["path"]
        raw_file.unlink()

        store = Store(self.root)
        self.assertTrue(store.verify_manifest())

        # process() with NO sources must refuse to overwrite manifest.json
        with self.assertRaises(StoreIntegrityError):
            collect.process(
                self.root,
                self.registry,
                sources=[],
                backfill=False,
                trigger="manual",
                collector_commit="abc",
                now=clock,
            )
        # Store must STILL fail verification
        self.assertTrue(store.verify_manifest())

        # finalize() directly must also refuse over missing raw archive
        with self.assertRaises(StoreIntegrityError):
            collect.finalize(store, self.registry, T0, "abc")
        self.assertTrue(store.verify_manifest())

        # CLI collect returns clear error and exit code 2
        cfg_path = Path(self.tmp.name) / "cfg.toml"
        cfg_path.write_text(
            """
dataset = "vintagelog"
[[sources]]
id = "altme_fng"
provider = "Alternative.me"
url = "https://api.alternative.me/fng/?limit=10&format=json"
terms_url = "https://alternative.me/crypto/fear-and-greed-index/"
attribution = "Alternative.me"
parser = "altme_fng"
[[sources.series]]
id = "altme.fng"
asset = "market:crypto"
unit = "index_0_100"
""",
            encoding="utf-8",
        )
        err_buf = io.StringIO()
        with contextlib.redirect_stderr(err_buf):
            rc = cli.main(["collect", "--config", str(cfg_path), "--store", str(self.root)])
        self.assertEqual(rc, 2)
        self.assertIn("damaged store", err_buf.getvalue())
        self.assertTrue(store.verify_manifest())

    # --- Finding 12: Interrupted write leaves a revision gap ---------------------------------

    def test_f12_interrupted_revision_write_rolls_back_and_retry_is_idempotent(self) -> None:
        """Finding 12: OSError during revision commit rolls back obs and retry produces full revision log."""
        clock = Clock(T0)
        collect.run(
            self.root,
            self.registry,
            sources=["altme_fng"],
            backfill=False,
            trigger="manual",
            collector_commit="abc",
            fetcher=FakeFetcher(clock, {self.registry["altme_fng"].url: (200, fng_body(T0, [40]))}),
            now=clock,
        )

        # Inject OSError during write_revisions on the 40 -> 41 revision run
        clock.t = T0 + timedelta(hours=1)
        with (
            mock.patch.object(Store, "write_revisions", side_effect=OSError("disk full")),
            self.assertRaises(OSError),
        ):
            collect.run(
                self.root,
                self.registry,
                sources=["altme_fng"],
                backfill=False,
                trigger="manual",
                collector_commit="abc",
                fetcher=FakeFetcher(clock, {self.registry["altme_fng"].url: (200, fng_body(T0, [41]))}),
                now=clock,
            )

        # Pre-run store obs and raw were rolled back so manifest remains intact for idempotent retry
        store = Store(self.root)
        obs_after_crash = list(store.observations("altme_fng"))
        self.assertEqual([r["value"] for r in obs_after_crash], ["40"])
        self.assertEqual(store.verify_manifest(), [])

        rec_retry = collect.run(
            self.root,
            self.registry,
            sources=["altme_fng"],
            backfill=False,
            trigger="manual",
            collector_commit="abc",
            fetcher=FakeFetcher(clock, {self.registry["altme_fng"].url: (200, fng_body(T0, [41]))}),
            now=clock,
        )
        self.assertEqual(rec_retry["sources"][0]["n_revised"], 1)
        obs_after_retry = list(store.observations("altme_fng"))
        self.assertEqual([r["value"] for r in obs_after_retry], ["40", "41"])
        revs = [
            json.loads(line)
            for line in (self.root / "revisions/altme_fng.jsonl").read_text(encoding="utf-8").splitlines()
        ]
        self.assertEqual(len(revs), 1)
        self.assertEqual((revs[0]["old_value"], revs[0]["new_value"]), ("40", "41"))
        self.assertEqual(store.verify_manifest(), [])

    def test_f12_missing_revision_log_detected_by_verify_and_repaired_from_obs(self) -> None:
        """Finding 12: revision log is derivable from obs; missing log fails verify and retry repairs it."""
        clock = Clock(T0)
        collect.run(
            self.root,
            self.registry,
            sources=["altme_fng"],
            backfill=False,
            trigger="manual",
            collector_commit="abc",
            fetcher=FakeFetcher(clock, {self.registry["altme_fng"].url: (200, fng_body(T0, [40]))}),
            now=clock,
        )
        clock.t = T0 + timedelta(hours=1)
        collect.run(
            self.root,
            self.registry,
            sources=["altme_fng"],
            backfill=False,
            trigger="manual",
            collector_commit="abc",
            fetcher=FakeFetcher(clock, {self.registry["altme_fng"].url: (200, fng_body(T0, [41]))}),
            now=clock,
        )
        # Simulate a revision log gap (obs has 40 and 41, revisions file vanished)
        rev_path = self.root / "revisions/altme_fng.jsonl"
        rev_path.unlink()
        store = Store(self.root)
        problems = store.verify_manifest()
        self.assertTrue(any("revisions/altme_fng.jsonl" in p for p in problems), problems)

        # Even when value 41 is unchanged (n_same=1), collect_source repairs revisions/ from obs/
        clock.t = T0 + timedelta(hours=2)
        entry = collect.collect_source(
            store,
            self.registry["altme_fng"],
            run_id="20260102T140000Z-000000-deadbeef",
            backfill=False,
            fetcher=FakeFetcher(clock, {self.registry["altme_fng"].url: (200, fng_body(T0, [41]))}),
            collector_commit="abc",
        )
        self.assertEqual(entry["n_same"], 1)
        self.assertTrue(rev_path.is_file())
        revs = [json.loads(line) for line in rev_path.read_text(encoding="utf-8").splitlines()]
        self.assertEqual(len(revs), 1)
        self.assertEqual((revs[0]["old_value"], revs[0]["new_value"]), ("40", "41"))

    # --- Finding 14: Validation state and deduplication / usable-data fallback ---------------

    def test_f14_validation_state_change_recorded_as_evidence_and_queryable(self) -> None:
        """Finding 14: future-dated 80 (fail) then unchanged 80 after event (ok) must store the ok row."""
        jan2_noon = datetime(2026, 1, 2, 12, 0, tzinfo=UTC)
        jan3 = datetime(2026, 1, 3, 0, 0, tzinfo=UTC)
        jan3_noon = datetime(2026, 1, 3, 12, 0, tzinfo=UTC)

        # Run 1: Jan 2 noon sees future-dated Jan 3 value 80 -> fails validation
        clock = Clock(jan2_noon)
        collect.run(
            self.root,
            self.registry,
            sources=["altme_fng"],
            backfill=False,
            trigger="manual",
            collector_commit="abc",
            fetcher=FakeFetcher(clock, {self.registry["altme_fng"].url: (200, fng_body(jan3, [80]))}),
            now=clock,
        )
        self.assertEqual(load.rows(Store(self.root), "altme.fng"), [])

        # Run 2: Jan 3 noon sees unchanged value 80 for Jan 3 -> now passes validation!
        clock.t = jan3_noon
        rec2 = collect.run(
            self.root,
            self.registry,
            sources=["altme_fng"],
            backfill=False,
            trigger="manual",
            collector_commit="abc",
            fetcher=FakeFetcher(clock, {self.registry["altme_fng"].url: (200, fng_body(jan3, [80]))}),
            now=clock,
        )
        self.assertEqual(rec2["sources"][0]["n_validation_changed"], 1)
        self.assertEqual(rec2["sources"][0]["n_same"], 0)
        self.assertTrue(rec2["sources"][0]["usable_ok"])

        rows = load.rows(Store(self.root), "altme.fng")
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["validation"], "ok")
        self.assertEqual(rows[0]["validation_change"]["previous_validation"], "fail")

        # Strict query before Run 2 is None; at Run 2 is 80.0
        self.assertIsNone(load.as_of(rows, datetime(2026, 1, 3, 11, 0, tzinfo=UTC), basis="observed"))
        got = load.as_of(rows, jan3_noon, basis="observed")
        assert got is not None
        self.assertEqual(got["value_norm"], 80.0)

    def test_f14_all_invalid_worker_response_does_not_update_last_ok_or_suppress_fallback(self) -> None:
        """Finding 14: all-invalid Worker response updates last_transport_ok only and triggers fallback."""
        invalid_fng = fng_body(T0, [101])  # > 100 -> out_of_range fail
        valid_fng = fng_body(T0, [40])
        valid_metrics = snapshot_metrics_body("2026-01-02T11:55:00Z")

        rec = worker_run(self.registry, T0, answers((200, invalid_fng), (200, valid_metrics)))
        clock = Clock(T0 + timedelta(minutes=10))
        direct_fetcher = FakeFetcher(
            clock,
            {
                self.registry["altme_fng"].url: (200, valid_fng),
                self.registry["demo_metrics"].url: (200, valid_metrics),
            },
        )
        out = collect.process(
            self.root,
            self.registry,
            sources=["altme_fng", "demo_metrics"],
            backfill=False,
            trigger="schedule",
            collector_commit="abc",
            worker_url="https://vintagelog-worker.example.workers.dev",
            worker_allowed_origins=["https://vintagelog-worker.example.workers.dev"],
            direct_if_older=timedelta(hours=3),
            fetcher=direct_fetcher,
            worker_get=FakeWorker([rec]),
            oidc_token=lambda: "h.p.s",
            now=clock,
            environ={"GITHUB_ACTIONS": "true"},
        )
        # Worker run recorded transport_ok=True, usable_ok=False for altme_fng
        w_fng = next(e for e in out["worker_runs"][0]["sources"] if e["source"] == "altme_fng")
        self.assertTrue(w_fng["transport_ok"])
        self.assertFalse(w_fng["usable_ok"])
        # Direct fallback MUST have fetched altme_fng (and NOT demo_metrics which was valid!)
        self.assertEqual(direct_fetcher.calls, [self.registry["altme_fng"].url])
        st = Store(self.root).status()["sources"]["altme_fng"]
        self.assertEqual(st["last_ok_by"], "github-actions")
        self.assertEqual(st["consecutive_failures"], 0)
        self.assertIn("last_transport_ok", st)
        self.assertIn("last_usable_ok", st)

    # --- Finding 15: Manifest schema validation ----------------------------------------------

    def test_f15_manifest_schema_validation_and_malformed_manifests_never_raise(self) -> None:
        """Finding 15: missing JSONL rows, wrong total_bytes, list root, bad JSON all return clear errors."""
        clock = Clock(T0)
        collect.run(
            self.root,
            self.registry,
            sources=["altme_fng"],
            backfill=False,
            trigger="manual",
            collector_commit="abc",
            fetcher=FakeFetcher(clock, {self.registry["altme_fng"].url: (200, fng_body(T0, [40]))}),
            now=clock,
        )
        store = Store(self.root)
        manifest_path = self.root / "manifest.json"
        original = manifest_path.read_text(encoding="utf-8")

        # 1. Removing "rows" from a JSONL entry AND setting total_bytes to 0
        doc = json.loads(original)
        obs_rel = next(k for k in doc["files"] if k.startswith("obs/"))
        del doc["files"][obs_rel]["rows"]
        doc["total_bytes"] = 0
        manifest_path.write_text(json.dumps(doc), encoding="utf-8")
        problems = store.verify_manifest()
        self.assertTrue(any("row count" in p and obs_rel in p for p in problems), problems)
        self.assertTrue(any("total_bytes mismatch" in p for p in problems), problems)

        # 2. Replacing manifest.json with a JSON list [] -> clear error, no AttributeError!
        manifest_path.write_text("[]\n", encoding="utf-8")
        problems_list = store.verify_manifest()
        self.assertEqual(problems_list, ["manifest.json root must be a JSON object"])
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = cli.main(["verify", "--store", str(self.root)])
        self.assertEqual(rc, 1)
        self.assertIn("manifest.json root must be a JSON object", buf.getvalue())

        # 3. Invalid JSON -> clear error, no JSONDecodeError!
        manifest_path.write_text("{not valid json", encoding="utf-8")
        problems_bad_json = store.verify_manifest()
        self.assertTrue(any("invalid JSON" in p for p in problems_bad_json), problems_bad_json)

        # 4. Wrong field types (bool bytes, bogus schema_version) -> clear errors
        doc2 = json.loads(original)
        doc2["schema_version"] = 99
        doc2["files"][obs_rel]["bytes"] = True
        manifest_path.write_text(json.dumps(doc2), encoding="utf-8")
        problems_types = store.verify_manifest()
        self.assertTrue(any("schema_version" in p for p in problems_types), problems_types)
        self.assertTrue(any("invalid bytes" in p for p in problems_types), problems_types)

        # 5. Schema 1 manifest remains accepted as valid
        doc1 = json.loads(original)
        doc1["schema_version"] = 1
        manifest_path.write_text(json.dumps(doc1), encoding="utf-8")
        self.assertEqual(store.verify_manifest(), [])

    # --- Finding 16: Chronological failure streaks -------------------------------------------

    def test_f16_late_success_between_failures_produces_chronological_streak(self) -> None:
        """Finding 16: failures at 12:00 and 14:00 + late 13:00 success gives streak 1, not 2."""
        store = Store(self.root)
        t12 = datetime(2026, 1, 2, 12, 0, tzinfo=UTC)
        t13 = datetime(2026, 1, 2, 13, 0, tzinfo=UTC)
        t14 = datetime(2026, 1, 2, 14, 0, tzinfo=UTC)

        # Failure at 12:00
        collect.update_status(
            store,
            self.registry,
            [{"source": "altme_fng", "error": "HTTP 503", "received_at": None, "http_status": 503}],
            t12,
            run_id="20260102T120000Z-000000-00000001",
            fetched_by="github-actions",
            run_at="2026-01-02T12:00:00.000000Z",
        )
        # Failure at 14:00
        collect.update_status(
            store,
            self.registry,
            [{"source": "altme_fng", "error": "HTTP 503", "received_at": None, "http_status": 503}],
            t14,
            run_id="20260102T140000Z-000000-00000003",
            fetched_by="github-actions",
            run_at="2026-01-02T14:00:00.000000Z",
        )
        self.assertEqual(store.status()["sources"]["altme_fng"]["consecutive_failures"], 2)

        # Late success from 13:00 arrives at 14:05
        collect.update_status(
            store,
            self.registry,
            [
                {
                    "source": "altme_fng",
                    "error": None,
                    "received_at": "2026-01-02T13:00:00.000000Z",
                    "http_status": 200,
                    "usable_ok": True,
                }
            ],
            t14 + timedelta(minutes=5),
            run_id="20260102T130000Z-000000-00000002",
            fetched_by="worker",
            run_at="2026-01-02T13:00:00.000000Z",
        )
        st = store.status()["sources"]["altme_fng"]
        self.assertEqual(st["consecutive_failures"], 1)
        self.assertEqual(st["last_ok"], "2026-01-02T13:00:00.000000Z")
        self.assertEqual(st["last_error"]["at"], "2026-01-02T14:00:00.000000Z")

        # Same-timestamp tie-breaking by run_id: fail(id=a) then ok(id=b) -> streak 0
        collect.update_status(
            store,
            self.registry,
            [{"source": "demo_metrics", "error": "HTTP 503", "received_at": None, "http_status": 503}],
            t13,
            run_id="20260102T130000Z-000000-0000000a",
            fetched_by="worker",
            run_at="2026-01-02T13:00:00.000000Z",
        )
        collect.update_status(
            store,
            self.registry,
            [
                {
                    "source": "demo_metrics",
                    "error": None,
                    "received_at": "2026-01-02T13:00:00.000000Z",
                    "http_status": 200,
                    "usable_ok": True,
                }
            ],
            t13,
            run_id="20260102T130000Z-000000-0000000b",
            fetched_by="github-actions",
            run_at="2026-01-02T13:00:00.000000Z",
        )
        self.assertEqual(store.status()["sources"]["demo_metrics"]["consecutive_failures"], 0)


if __name__ == "__main__":
    unittest.main()
