"""Regression tests for VL-03 (CX-VL-2 findings N1, N2, N3, and partly fixed rows 2, 12, 17)."""

from __future__ import annotations

import contextlib
import io
import itertools
import json
import os
import tempfile
import unittest
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from typing import Any
from unittest import mock

from tests.fixtures import Clock, FakeFetcher, fng_body, make_test_registry, snapshot_metrics_body
from tests.test_landing import FakeWorker, worker_run
from vintagelog import SCHEMA_VERSION, cli, collect, load
from vintagelog.sources import load_config
from vintagelog.store import Store, StoreIntegrityError

REPO = Path(__file__).resolve().parents[1]
T0 = datetime(2026, 1, 2, 12, 0, 0, tzinfo=UTC)
WORKER = "https://vintagelog-worker.example.workers.dev"


class _SimulatedCrash(BaseException):
    """Test-only BaseException representing an abrupt process kill between store writes."""


def _run_cli(argv: list[str]) -> tuple[int, str, str]:
    out_buf, err_buf = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out_buf), contextlib.redirect_stderr(err_buf):
        rc = cli.main(argv)
    return rc, out_buf.getvalue(), err_buf.getvalue()


class VL03RegressionTest(unittest.TestCase):
    """Regression suite for CX-VL-2 N1, N2, N3, and associated documentation/config checks."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name) / "store"
        self.registry = make_test_registry()

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _fng_cfg(self) -> Path:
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
        return cfg_path

    def _seed_value_40(self) -> None:
        clock = Clock(T0)
        collect.run(
            self.root,
            self.registry,
            sources=["altme_fng"],
            backfill=False,
            trigger="manual",
            collector_commit="abc",
            fetcher=FakeFetcher(
                clock, {self.registry["altme_fng"].url: (200, fng_body(T0, [40]))}
            ),
            now=clock,
        )

    def _ingest_receipt_by_kind(
        self,
        store_root: Path,
        kind: str,
        rx_time: datetime,
        value: int,
        *,
        event_day: datetime,
        run_id_override: str | None = None,
    ) -> None:
        fng_url = self.registry["altme_fng"].url
        body = fng_body(event_day, [value])
        rid = run_id_override or f"{rx_time.strftime('%Y%m%dT%H%M%SZ')}-000000-00000001"
        if kind == "direct":
            clock = Clock(rx_time)
            with mock.patch("vintagelog.collect.make_run_id", return_value=rid):
                collect.process(
                    store_root,
                    self.registry,
                    sources=["altme_fng"],
                    backfill=False,
                    trigger="manual",
                    collector_commit="abc",
                    fetcher=FakeFetcher(clock, {fng_url: (200, body)}),
                    now=clock,
                )
            return

        rec = worker_run(
            self.registry, rx_time - timedelta(seconds=1), {"altme_fng": (200, body)}
        )
        rec["run_id"] = (
            run_id_override or f"{rx_time.strftime('%Y%m%dT%H%M%SZ')}-000000-00000002"
        )
        clock = Clock(rx_time + timedelta(hours=4))
        collect.process(
            store_root,
            self.registry,
            sources=["altme_fng"],
            backfill=False,
            trigger="schedule",
            collector_commit="abc",
            worker_url=WORKER,
            worker_allowed_origins=[WORKER],
            cursor_overlap=timedelta(hours=24),
            direct_if_older=timedelta(hours=24),
            fetcher=FakeFetcher(clock, {}),
            worker_get=FakeWorker([rec]),
            oidc_token=lambda: "h.p.s",
            now=clock,
        )

    # --- N1: Discarded repeat receipt changes the strict vintage ----------------------------

    def test_n1_cx_vl2_repro_discarded_repeat_preserves_strict_vintage(self) -> None:
        """N1 repro: 09:00=40, 12:00=40, then late 10:00=41 -> strict as-of 13:00 returns 40."""
        jan2 = datetime(2026, 1, 2, 0, 0, tzinfo=UTC)
        t09 = datetime(2026, 1, 2, 9, 0, tzinfo=UTC)
        t10 = datetime(2026, 1, 2, 10, 0, tzinfo=UTC)
        t12 = datetime(2026, 1, 2, 12, 0, tzinfo=UTC)

        self._ingest_receipt_by_kind(
            self.root,
            "direct",
            t09,
            40,
            event_day=jan2,
            run_id_override="20260102T090000Z-000000-00000001",
        )
        self._ingest_receipt_by_kind(
            self.root,
            "direct",
            t12,
            40,
            event_day=jan2,
            run_id_override="20260102T120000Z-000000-00000003",
        )
        self._ingest_receipt_by_kind(
            self.root,
            "worker",
            t10,
            41,
            event_day=jan2,
            run_id_override="20260102T100000Z-000000-00000002",
        )

        store = Store(self.root)
        self.assertEqual(store.verify_manifest(), [])
        self.assertEqual(len(store.receipt_files("altme_fng")), 1)

        rows = load.rows(store, "altme.fng")
        at_0930 = load.as_of(rows, datetime(2026, 1, 2, 9, 30, tzinfo=UTC), basis="observed")
        at_1100 = load.as_of(rows, datetime(2026, 1, 2, 11, 0, tzinfo=UTC), basis="observed")
        at_1300 = load.as_of(rows, datetime(2026, 1, 2, 13, 0, tzinfo=UTC), basis="observed")
        assert at_0930 is not None and at_1100 is not None and at_1300 is not None

        self.assertEqual(at_0930["value"], "40")
        self.assertIsNone(at_0930["revises"])

        self.assertEqual(at_1100["value"], "41")
        self.assertEqual(
            at_1100["revises"],
            {"value": "40", "first_observed_time": "2026-01-02T09:00:00.000000Z"},
        )

        self.assertEqual(at_1300["value"], "40")
        self.assertEqual(at_1300["first_observed_time"], "2026-01-02T12:00:00.000000Z")
        self.assertEqual(
            at_1300["revises"],
            {"value": "41", "first_observed_time": "2026-01-02T10:00:00.000000Z"},
        )

        ass_1100 = load.as_of(rows, datetime(2026, 1, 2, 11, 0, tzinfo=UTC), basis="assumed")
        ass_1300 = load.as_of(rows, datetime(2026, 1, 2, 13, 0, tzinfo=UTC), basis="assumed")
        assert ass_1100 is not None and ass_1300 is not None
        self.assertEqual(ass_1100["value"], "41")
        self.assertEqual(ass_1300["value"], "40")

        rev_lines = (self.root / "revisions/altme_fng.jsonl").read_text(encoding="utf-8")
        revs = [json.loads(line) for line in rev_lines.splitlines()]
        self.assertEqual(
            [(r["old_value"], r["new_value"], r["new_first_observed_time"]) for r in revs],
            [
                ("40", "41", "2026-01-02T10:00:00.000000Z"),
                ("41", "40", "2026-01-02T12:00:00.000000Z"),
            ],
        )

    def test_n1_all_six_three_receipt_permutations_agree(self) -> None:
        """N1 matrix: all 6 ingestion permutations of (09:00=40, 10:00=41, 12:00=40) agree."""
        jan2 = datetime(2026, 1, 2, 0, 0, tzinfo=UTC)
        receipts = [
            (datetime(2026, 1, 2, 9, 0, tzinfo=UTC), 40, "20260102T090000Z-000000-00000001"),
            (datetime(2026, 1, 2, 10, 0, tzinfo=UTC), 41, "20260102T100000Z-000000-00000002"),
            (datetime(2026, 1, 2, 12, 0, tzinfo=UTC), 40, "20260102T120000Z-000000-00000003"),
        ]
        for idx, perm in enumerate(itertools.permutations(receipts)):
            p_root = Path(self.tmp.name) / f"perm_{idx}"
            for step, (rx_time, val, rid) in enumerate(perm):
                kind = "direct" if step == 0 else "worker"
                self._ingest_receipt_by_kind(
                    p_root, kind, rx_time, val, event_day=jan2, run_id_override=rid
                )
            store = Store(p_root)
            self.assertEqual(store.verify_manifest(), [], f"perm {idx} failed manifest verify")

            rows = load.rows(store, "altme.fng")
            q09 = load.as_of(rows, datetime(2026, 1, 2, 9, 30, tzinfo=UTC), basis="observed")
            q10 = load.as_of(rows, datetime(2026, 1, 2, 10, 30, tzinfo=UTC), basis="observed")
            q13 = load.as_of(rows, datetime(2026, 1, 2, 13, 0, tzinfo=UTC), basis="observed")
            assert q09 is not None and q10 is not None and q13 is not None
            self.assertEqual(q09["value"], "40", f"perm {idx} at 09:30")
            self.assertIsNone(q09["revises"])
            self.assertEqual(q10["value"], "41", f"perm {idx} at 10:30")
            self.assertEqual(
                q10["revises"],
                {"value": "40", "first_observed_time": "2026-01-02T09:00:00.000000Z"},
            )
            self.assertEqual(q13["value"], "40", f"perm {idx} at 13:00")
            self.assertEqual(
                q13["revises"],
                {"value": "41", "first_observed_time": "2026-01-02T10:00:00.000000Z"},
            )

            rev_lines = (p_root / "revisions/altme_fng.jsonl").read_text(encoding="utf-8")
            revs = [json.loads(line) for line in rev_lines.splitlines()]
            self.assertEqual(
                [(r["old_value"], r["new_value"]) for r in revs],
                [("40", "41"), ("41", "40")],
                f"perm {idx} revisions",
            )

    def test_n1_four_receipt_chain_tie_break_cross_month_and_receipt_integrity(self) -> None:
        """N1 extras: 4-receipt chain, tie-breaking, cross-month receipt, and tamper detection."""
        jan2 = datetime(2026, 1, 2, 0, 0, tzinfo=UTC)
        t09 = datetime(2026, 1, 2, 9, 0, tzinfo=UTC)
        t10 = datetime(2026, 1, 2, 10, 0, tzinfo=UTC)
        t11 = datetime(2026, 1, 2, 11, 0, tzinfo=UTC)
        t12 = datetime(2026, 1, 2, 12, 0, tzinfo=UTC)

        self._ingest_receipt_by_kind(
            self.root,
            "direct",
            t09,
            40,
            event_day=jan2,
            run_id_override="20260102T090000Z-000000-00000001",
        )
        self._ingest_receipt_by_kind(
            self.root,
            "direct",
            t11,
            40,
            event_day=jan2,
            run_id_override="20260102T110000Z-000000-00000003",
        )
        self._ingest_receipt_by_kind(
            self.root,
            "direct",
            t12,
            40,
            event_day=jan2,
            run_id_override="20260102T120000Z-000000-00000004",
        )
        self._ingest_receipt_by_kind(
            self.root,
            "worker",
            t10,
            41,
            event_day=jan2,
            run_id_override="20260102T100000Z-000000-00000002",
        )

        store = Store(self.root)
        self.assertEqual(store.verify_manifest(), [])
        rows = load.rows(store, "altme.fng")
        at_1130 = load.as_of(rows, datetime(2026, 1, 2, 11, 30, tzinfo=UTC), basis="observed")
        at_1300 = load.as_of(rows, datetime(2026, 1, 2, 13, 0, tzinfo=UTC), basis="observed")
        assert at_1130 is not None and at_1300 is not None
        self.assertEqual(at_1130["value"], "40")
        self.assertEqual(at_1130["first_observed_time"], "2026-01-02T11:00:00.000000Z")
        self.assertEqual(at_1300["first_observed_time"], "2026-01-02T11:00:00.000000Z")

        rec_file = store.receipt_files("altme_fng")[0]
        raw_rec = json.loads(rec_file.read_text(encoding="utf-8").splitlines()[0])
        self.assertEqual(raw_rec["schema"], SCHEMA_VERSION)
        for omitted in (
            "dataset",
            "source",
            "provider",
            "asset",
            "unit",
            "unit_norm",
            "value",
            "validation",
        ):
            self.assertNotIn(omitted, raw_rec)

        feb1 = datetime(2026, 2, 1, 12, 0, tzinfo=UTC)
        self._ingest_receipt_by_kind(
            self.root,
            "direct",
            feb1,
            40,
            event_day=jan2,
            run_id_override="20260201T120000Z-000000-00000005",
        )
        self.assertEqual(store.verify_manifest(), [])

        tie_root = Path(self.tmp.name) / "tie"
        self._ingest_receipt_by_kind(
            tie_root,
            "direct",
            t12,
            40,
            event_day=jan2,
            run_id_override="20260102T120000Z-000000-00000001",
        )
        self._ingest_receipt_by_kind(
            tie_root,
            "direct",
            t12,
            40,
            event_day=jan2,
            run_id_override="20260102T120000Z-000000-00000003",
        )
        self._ingest_receipt_by_kind(
            tie_root,
            "worker",
            t12,
            41,
            event_day=jan2,
            run_id_override="20260102T120000Z-000000-00000002",
        )
        tie_rows = load.rows(Store(tie_root), "altme.fng")
        tie_got = load.as_of(tie_rows, datetime(2026, 1, 2, 13, 0, tzinfo=UTC), basis="observed")
        assert tie_got is not None
        self.assertEqual(tie_got["value"], "40")
        self.assertEqual(tie_got["run_id"], "20260102T120000Z-000000-00000003")

        bad_doc = dict(raw_rec, base_run_id="20260102T090000Z-000000-deadbeef")
        lines = rec_file.read_text(encoding="utf-8").splitlines()
        lines[0] = json.dumps(bad_doc, sort_keys=True)
        rec_file.write_text("\n".join(lines) + "\n", encoding="utf-8")
        store.write_manifest("2026-02-01T12:00:05.000000Z", "abc")
        problems = store.verify_manifest()
        self.assertTrue(any("dangling receipt base reference" in p for p in problems), problems)

    # --- N2: Interrupted writes and transaction recovery ------------------------------------

    def test_n2_cx_vl2_keyboard_interrupt_in_write_revisions_rolls_back_and_retries(self) -> None:
        """N2 repro: KeyboardInterrupt during write_revisions while inserting 41 rolls back."""
        self._seed_value_40()
        clock = Clock(T0 + timedelta(hours=1))
        url = self.registry["altme_fng"].url

        with (
            mock.patch.object(Store, "write_revisions", side_effect=KeyboardInterrupt),
            self.assertRaises(KeyboardInterrupt),
        ):
            collect.run(
                self.root,
                self.registry,
                sources=["altme_fng"],
                backfill=False,
                trigger="manual",
                collector_commit="abc",
                fetcher=FakeFetcher(clock, {url: (200, fng_body(T0, [41]))}),
                now=clock,
            )

        store = Store(self.root)
        self.assertFalse((self.root / ".vintagelog-txn").exists())
        self.assertEqual([r["value"] for r in store.observations("altme_fng")], ["40"])
        self.assertEqual(store.verify_manifest(), [])

        rec_retry = collect.run(
            self.root,
            self.registry,
            sources=["altme_fng"],
            backfill=False,
            trigger="manual",
            collector_commit="abc",
            fetcher=FakeFetcher(clock, {url: (200, fng_body(T0, [41]))}),
            now=clock,
        )
        self.assertEqual(rec_retry["sources"][0]["n_revised"], 1)
        self.assertEqual([r["value"] for r in store.observations("altme_fng")], ["40", "41"])
        self.assertEqual(store.verify_manifest(), [])

    def _run_keyboard_interrupt_stage(self, stage: str) -> None:
        s_root = Path(self.tmp.name) / f"ki_{stage}"
        clock = Clock(T0)
        fng_url = self.registry["altme_fng"].url
        met_url = self.registry["demo_metrics"].url
        collect.run(
            s_root,
            self.registry,
            sources=["altme_fng", "demo_metrics"],
            backfill=False,
            trigger="manual",
            collector_commit="abc",
            fetcher=FakeFetcher(
                clock,
                {
                    fng_url: (200, fng_body(T0, [40])),
                    met_url: (200, snapshot_metrics_body("2026-11-06T00:10:00Z")),
                },
            ),
            now=clock,
        )

        clock.t = T0 + timedelta(hours=1)
        body2 = {
            fng_url: (200, fng_body(T0, [41])),
            met_url: (200, snapshot_metrics_body("2026-11-06T01:10:00Z")),
        }

        orig_write_json = Store.write_json
        orig_write_text = Store.write_text

        def _json_bomb(self_store: Store, rel: str, obj: Any) -> None:
            if (stage == "status_json" and rel == "status.json") or (
                stage == "quality_json" and rel == "quality/latest.json"
            ):
                raise KeyboardInterrupt
            orig_write_json(self_store, rel, obj)

        def _text_bomb(self_store: Store, rel: str, text: str) -> None:
            if (stage == "readme" and rel == "README.md") or (
                stage == "quality_md" and rel == "quality/latest.md"
            ):
                raise KeyboardInterrupt
            orig_write_text(self_store, rel, text)

        if stage in (
            "write_raw",
            "commit_source_obs",
            "write_revisions",
            "append_run",
            "write_manifest",
        ):
            patch_cm = mock.patch.object(Store, stage, side_effect=KeyboardInterrupt)
        elif stage in ("status_json", "quality_json"):
            patch_cm = mock.patch.object(
                Store, "write_json", autospec=True, side_effect=_json_bomb
            )
        else:
            patch_cm = mock.patch.object(
                Store, "write_text", autospec=True, side_effect=_text_bomb
            )

        with patch_cm, self.assertRaises(KeyboardInterrupt, msg=f"stage {stage}"):
            collect.run(
                s_root,
                self.registry,
                sources=["altme_fng", "demo_metrics"],
                backfill=False,
                trigger="manual",
                collector_commit="abc",
                fetcher=FakeFetcher(clock, body2),
                now=clock,
            )

        st_store = Store(s_root)
        self.assertFalse((s_root / ".vintagelog-txn").exists(), f"stage {stage} left txn dir")
        self.assertEqual(st_store.verify_manifest(), [], f"stage {stage} rollback verify")

        collect.run(
            s_root,
            self.registry,
            sources=["altme_fng", "demo_metrics"],
            backfill=False,
            trigger="manual",
            collector_commit="abc",
            fetcher=FakeFetcher(clock, body2),
            now=clock,
        )
        self.assertEqual(st_store.verify_manifest(), [], f"stage {stage} retry verify")
        self.assertEqual([r["value"] for r in st_store.observations("altme_fng")], ["40", "41"])

    def test_n2_keyboard_interrupt_at_every_write_stage(self) -> None:
        """N2: KeyboardInterrupt at every store write stage rolls back cleanly and retries."""
        for stage in (
            "write_raw",
            "commit_source_obs",
            "write_revisions",
            "append_run",
            "status_json",
            "readme",
            "quality_json",
            "quality_md",
            "write_manifest",
        ):
            self._run_keyboard_interrupt_stage(stage)

    def _run_hard_crash_point(self, point: str) -> None:
        fng_url = self.registry["altme_fng"].url
        met_url = self.registry["demo_metrics"].url
        c_root = Path(self.tmp.name) / f"crash_{point}"
        clock = Clock(T0)

        collect.run(
            c_root,
            self.registry,
            sources=["altme_fng", "demo_metrics"],
            backfill=False,
            trigger="manual",
            collector_commit="abc",
            fetcher=FakeFetcher(
                clock,
                {
                    fng_url: (200, fng_body(T0, [40, 38])),
                    met_url: (200, snapshot_metrics_body("2026-11-06T00:10:00Z")),
                },
            ),
            now=clock,
        )

        clock.t = T0 + timedelta(hours=1)
        run2_answers = {
            fng_url: (200, fng_body(T0, [41, 38])),
            met_url: (200, snapshot_metrics_body("2026-11-06T01:10:00Z")),
        }

        orig_write_raw = Store.write_raw
        orig_write_bytes_atomic = Store._write_bytes_atomic
        orig_commit_source_obs = Store.commit_source_obs
        orig_append_run = Store.append_run
        orig_write_json = Store.write_json
        orig_write_text = Store.write_text
        orig_commit_active_txn = Store._commit_active_txn
        commit_calls = 0

        def _crash_now() -> None:
            raise _SimulatedCrash(point)

        def _patched_write_raw(
            self_s: Store, source: str, run_id: str, body: bytes, *, backfill: bool
        ) -> tuple[str, str]:
            res = orig_write_raw(self_s, source, run_id, body, backfill=backfill)
            if point == "after_write_raw":
                _crash_now()
            return res

        def _patched_write_bytes_atomic(self_s: Store, path: Path, data: bytes) -> None:
            orig_write_bytes_atomic(self_s, path, data)
            rel = path.relative_to(self_s.root).as_posix()
            if point == "after_obs_before_receipts" and rel.startswith("obs/"):
                _crash_now()
            if point == "after_obs_before_revisions" and rel.startswith("receipts/"):
                _crash_now()

        def _patched_write_revisions(self_s: Store, source: str, rows: Any) -> None:
            if point == "after_obs_before_revisions":
                _crash_now()
            self_s.root.joinpath(f"revisions/{source}.jsonl")
            if rows:
                rel = f"revisions/{source}.jsonl"
                self_s._record_for_txn(rel)
                content = "".join(
                    json.dumps(r, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
                    + "\n"
                    for r in rows
                ).encode("utf-8")
                orig_write_bytes_atomic(self_s, self_s.root / rel, content)

        def _patched_commit_source_obs(
            self_s: Store,
            source: str,
            month: str,
            new_rows: list[dict[str, Any]],
            derived_revs: Any,
            *,
            receipt_rows: Any = (),
        ) -> None:
            nonlocal commit_calls
            if point in ("after_obs_before_receipts", "after_obs_before_revisions"):
                # Simulate abrupt kill mid-commit_source_obs before its local rollback can run
                obs_rel = f"obs/{source}/{month}.jsonl"
                rec_rel = f"receipts/{source}/{month}.jsonl"
                if new_rows:
                    self_s._record_for_txn(obs_rel)
                    p_obs = self_s.root / obs_rel
                    orig = p_obs.read_bytes() if p_obs.exists() else b""
                    added = "".join(
                        json.dumps(r, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
                        + "\n"
                        for r in new_rows
                    ).encode("utf-8")
                    _patched_write_bytes_atomic(self_s, p_obs, orig + added)
                if receipt_rows:
                    self_s._record_for_txn(rec_rel)
                    p_rec = self_s.root / rec_rel
                    orig_r = p_rec.read_bytes() if p_rec.exists() else b""
                    added_r = "".join(
                        json.dumps(r, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
                        + "\n"
                        for r in receipt_rows
                    ).encode("utf-8")
                    _patched_write_bytes_atomic(self_s, p_rec, orig_r + added_r)
                _patched_write_revisions(self_s, source, derived_revs)
                return

            orig_commit_source_obs(
                self_s, source, month, new_rows, derived_revs, receipt_rows=receipt_rows
            )
            commit_calls += 1
            if point == "after_source1_before_source2" and commit_calls == 1:
                _crash_now()
            if point == "after_commit_before_append_run" and commit_calls == 2:
                _crash_now()

        def _patched_append_run(self_s: Store, month: str, run_rec: dict[str, Any]) -> None:
            orig_append_run(self_s, month, run_rec)
            if point == "after_append_run_before_status":
                _crash_now()

        def _patched_write_json(self_s: Store, rel: str, obj: Any) -> None:
            orig_write_json(self_s, rel, obj)
            if point == "after_status_before_readme" and rel == "status.json":
                _crash_now()
            if point == "after_quality_json_before_quality_md" and rel == "quality/latest.json":
                _crash_now()

        def _patched_write_text(self_s: Store, rel: str, text: str) -> None:
            orig_write_text(self_s, rel, text)
            if point == "after_readme_before_quality_json" and rel == "README.md":
                _crash_now()
            if point == "after_quality_md_before_manifest" and rel == "quality/latest.md":
                _crash_now()

        def _patched_commit_active_txn(self_s: Store) -> None:
            if point == "after_manifest_before_txn_cleanup":
                _crash_now()
            orig_commit_active_txn(self_s)

        with (
            mock.patch.object(Store, "write_raw", autospec=True, side_effect=_patched_write_raw),
            mock.patch.object(
                Store,
                "commit_source_obs",
                autospec=True,
                side_effect=_patched_commit_source_obs,
            ),
            mock.patch.object(Store, "append_run", autospec=True, side_effect=_patched_append_run),
            mock.patch.object(Store, "write_json", autospec=True, side_effect=_patched_write_json),
            mock.patch.object(Store, "write_text", autospec=True, side_effect=_patched_write_text),
            mock.patch.object(
                Store, "_commit_active_txn", autospec=True, side_effect=_patched_commit_active_txn
            ),
            mock.patch.object(Store, "_rollback_active_txn", lambda _s: None),
            self.assertRaises(_SimulatedCrash, msg=point),
        ):
            collect.run(
                c_root,
                self.registry,
                sources=["altme_fng", "demo_metrics"],
                backfill=False,
                trigger="manual",
                collector_commit="abc",
                fetcher=FakeFetcher(clock, run2_answers),
                now=clock,
            )

        crashed_store = Store(c_root)
        self.assertTrue((c_root / ".vintagelog-txn").exists(), f"{point}: txn marker missing")
        problems = crashed_store.verify_manifest()
        self.assertTrue(
            any("incomplete transaction" in p for p in problems),
            f"{point}: verify_manifest must reject incomplete txn: {problems}",
        )

        if point == "after_obs_before_revisions":
            self.assertEqual(
                [
                    r["value"]
                    for r in crashed_store.observations("altme_fng", include_receipts=False)
                ],
                ["40", "38", "41"],
            )
            self.assertFalse((c_root / "revisions/altme_fng.jsonl").exists())

        clock.t = T0 + timedelta(hours=2)
        collect.run(
            c_root,
            self.registry,
            sources=["altme_fng", "demo_metrics"],
            backfill=False,
            trigger="manual",
            collector_commit="abc",
            fetcher=FakeFetcher(clock, run2_answers),
            now=clock,
        )
        self.assertFalse((c_root / ".vintagelog-txn").exists(), f"{point}: txn dir left")
        self.assertEqual(crashed_store.verify_manifest(), [], f"{point}: verify failed")
        obs_vals = sorted(
            r["value"] for r in crashed_store.observations("altme_fng", include_receipts=False)
        )
        self.assertEqual(obs_vals, ["38", "40", "41"], f"{point}: obs values after retry")
        rev_lines = (c_root / "revisions/altme_fng.jsonl").read_text(encoding="utf-8")
        revs = [json.loads(line) for line in rev_lines.splitlines()]
        self.assertEqual([(r["old_value"], r["new_value"]) for r in revs], [("40", "41")])

    def test_n2_simulated_hard_crash_between_every_pair_of_writes_recovers_on_retry(self) -> None:
        """N2: Simulated abrupt kill leaving .vintagelog-txn between every pair of writes recovers."""
        for point in (
            "after_write_raw",
            "after_obs_before_receipts",
            "after_obs_before_revisions",
            "after_source1_before_source2",
            "after_commit_before_append_run",
            "after_append_run_before_status",
            "after_status_before_readme",
            "after_readme_before_quality_json",
            "after_quality_json_before_quality_md",
            "after_quality_md_before_manifest",
            "after_manifest_before_txn_cleanup",
        ):
            self._run_hard_crash_point(point)

    def test_n2_run1_and_process_worker_crash_recovery(self) -> None:
        """N2: Interrupted Run 1 and interrupted collect.process() Worker pull recover cleanly."""
        r1_root = Path(self.tmp.name) / "crash_run1"
        clock = Clock(T0)
        fng_url = self.registry["altme_fng"].url

        with (
            mock.patch.object(Store, "append_run", side_effect=_SimulatedCrash("run1")),
            mock.patch.object(Store, "_rollback_active_txn", lambda _s: None),
            self.assertRaises(_SimulatedCrash),
        ):
            collect.run(
                r1_root,
                self.registry,
                sources=["altme_fng"],
                backfill=False,
                trigger="manual",
                collector_commit="abc",
                fetcher=FakeFetcher(clock, {fng_url: (200, fng_body(T0, [40]))}),
                now=clock,
            )

        s1 = Store(r1_root)
        self.assertTrue((r1_root / ".vintagelog-txn").exists())
        self.assertTrue(s1.verify_manifest())

        collect.run(
            r1_root,
            self.registry,
            sources=["altme_fng"],
            backfill=False,
            trigger="manual",
            collector_commit="abc",
            fetcher=FakeFetcher(clock, {fng_url: (200, fng_body(T0, [40]))}),
            now=clock,
        )
        self.assertEqual(s1.verify_manifest(), [])
        self.assertEqual([r["value"] for r in s1.observations("altme_fng")], ["40"])

        # Interrupted collect.process() after pull_worker() wrote runs/ and status.json
        p_root = Path(self.tmp.name) / "crash_process"
        rec_w = worker_run(
            self.registry,
            T0,
            {"altme_fng": (200, fng_body(T0, [40])), "demo_metrics": (503, None)},
        )
        met_url = self.registry["demo_metrics"].url
        met_body = snapshot_metrics_body("2026-11-06T00:10:00Z")
        with (
            mock.patch.object(collect, "direct_run", side_effect=_SimulatedCrash("after_worker")),
            mock.patch.object(Store, "_rollback_active_txn", lambda _s: None),
            self.assertRaises(_SimulatedCrash),
        ):
            collect.process(
                p_root,
                self.registry,
                sources=["altme_fng", "demo_metrics"],
                backfill=False,
                trigger="schedule",
                collector_commit="abc",
                worker_url=WORKER,
                worker_allowed_origins=[WORKER],
                direct_if_older=timedelta(hours=3),
                fetcher=FakeFetcher(clock, {met_url: (200, met_body)}),
                worker_get=FakeWorker([rec_w]),
                oidc_token=lambda: "h.p.s",
                now=clock,
            )

        sp = Store(p_root)
        self.assertTrue((p_root / ".vintagelog-txn").exists())
        self.assertTrue(sp.verify_manifest())

        collect.process(
            p_root,
            self.registry,
            sources=["altme_fng", "demo_metrics"],
            backfill=False,
            trigger="schedule",
            collector_commit="abc",
            worker_url=WORKER,
            worker_allowed_origins=[WORKER],
            direct_if_older=timedelta(hours=3),
            fetcher=FakeFetcher(clock, {met_url: (200, met_body)}),
            worker_get=FakeWorker([rec_w]),
            oidc_token=lambda: "h.p.s",
            now=clock,
        )
        self.assertEqual(sp.verify_manifest(), [])
        self.assertEqual([r["value"] for r in sp.observations("altme_fng")], ["40"])

    def test_n2_preserves_fail_closed_behavior_for_unrelated_corruption(self) -> None:
        """N2: Unrelated store corruption and corrupt txn journals still raise StoreIntegrityError."""
        self._seed_value_40()
        cfg = self._fng_cfg()
        clock = Clock(T0 + timedelta(hours=1))
        fng_url = self.registry["altme_fng"].url

        obs_file = next(iter(Store(self.root).obs_files("altme_fng")))
        obs_file.write_text(
            obs_file.read_text(encoding="utf-8").replace('"40"', '"99"'), encoding="utf-8"
        )
        fetcher = FakeFetcher(clock, {fng_url: (200, fng_body(T0, [41]))})
        with mock.patch.object(collect, "fetch", side_effect=fetcher):
            rc, _out, err = _run_cli(["collect", "--config", str(cfg), "--store", str(self.root)])
        self.assertEqual(rc, 2)
        self.assertIn("damaged store", err)

        # Unrelated raw archive deleted alongside a valid txn marker -> rolls back, then fails closed
        c_root = Path(self.tmp.name) / "corrupt_plus_txn"
        collect.run(
            c_root,
            self.registry,
            sources=["altme_fng"],
            backfill=False,
            trigger="manual",
            collector_commit="abc",
            fetcher=FakeFetcher(clock, {fng_url: (200, fng_body(T0, [40]))}),
            now=clock,
        )
        with (
            mock.patch.object(Store, "write_revisions", side_effect=_SimulatedCrash("mid")),
            mock.patch.object(Store, "_rollback_active_txn", lambda _s: None),
            self.assertRaises(_SimulatedCrash),
        ):
            collect.run(
                c_root,
                self.registry,
                sources=["altme_fng"],
                backfill=False,
                trigger="manual",
                collector_commit="abc",
                fetcher=FakeFetcher(clock, {fng_url: (200, fng_body(T0, [41]))}),
                now=clock,
            )
        raw_files = sorted((c_root / "raw/altme_fng").rglob("*.json.gz"))
        raw_files[0].unlink()
        with self.assertRaises(StoreIntegrityError):
            collect.run(
                c_root,
                self.registry,
                sources=["altme_fng"],
                backfill=False,
                trigger="manual",
                collector_commit="abc",
                fetcher=FakeFetcher(clock, {fng_url: (200, fng_body(T0, [41]))}),
                now=clock,
            )

        txn_dir = self.root / ".vintagelog-txn"
        txn_dir.mkdir(parents=True, exist_ok=True)
        (txn_dir / "journal.json").write_text("{bad json", encoding="utf-8")
        with self.assertRaises(StoreIntegrityError):
            Store(self.root).recover_if_needed()

    # --- N3: Assumed JSON exports carry basis and is_estimate ------------------------------

    def test_n3_cx_vl2_repro_assumed_json_single_and_history_before_first_receipt(self) -> None:
        """N3 repro: assumed single & history JSON carry basis='assumed' and is_estimate=True."""
        qs_store = REPO / "examples/quickstart-store"

        rc_s, out_s, _ = _run_cli(
            [
                "asof",
                "--store",
                str(qs_store),
                "--series",
                "demo.index",
                "--at",
                "2026-11-04T13:00:00Z",
                "--basis",
                "assumed",
            ]
        )
        self.assertEqual(rc_s, 0)
        single = json.loads(out_s)
        self.assertEqual(single["value"], "38")
        self.assertEqual(single["basis"], "assumed")
        self.assertIs(single["is_estimate"], True)
        self.assertIn("Synthetic quickstart series", single["attribution"])

        rc_h, out_h, _ = _run_cli(
            [
                "asof",
                "--store",
                str(qs_store),
                "--series",
                "demo.index",
                "--at",
                "2026-11-04T13:00:00Z",
                "--basis",
                "assumed",
                "--history",
            ]
        )
        self.assertEqual(rc_h, 0)
        hist = json.loads(out_h)
        self.assertEqual(len(hist), 1)
        self.assertEqual(hist[0]["value"], "38")
        self.assertEqual(hist[0]["basis"], "assumed")
        self.assertIs(hist[0]["is_estimate"], True)
        self.assertIn("Synthetic quickstart series", hist[0]["attribution"])

        rc_os, out_os, _ = _run_cli(
            [
                "asof",
                "--store",
                str(qs_store),
                "--series",
                "demo.index",
                "--at",
                "2026-11-04T13:00:00Z",
                "--basis",
                "observed",
            ]
        )
        self.assertEqual(rc_os, 0)
        self.assertIsNone(json.loads(out_os))

        rc_oh, out_oh, _ = _run_cli(
            [
                "asof",
                "--store",
                str(qs_store),
                "--series",
                "demo.index",
                "--at",
                "2026-11-04T13:00:00Z",
                "--basis",
                "observed",
                "--history",
            ]
        )
        self.assertEqual(rc_oh, 0)
        self.assertEqual(json.loads(out_oh), [])

        rc_obs_after, out_obs_after, _ = _run_cli(
            [
                "asof",
                "--store",
                str(qs_store),
                "--series",
                "demo.index",
                "--at",
                "2026-11-06T13:00:00Z",
                "--history",
            ]
        )
        self.assertEqual(rc_obs_after, 0)
        obs_hist = json.loads(out_obs_after)
        self.assertEqual(len(obs_hist), 2)
        self.assertTrue(
            all(r["basis"] == "observed" and r["is_estimate"] is False for r in obs_hist)
        )

        clock = Clock(datetime(2026, 11, 6, 12, 0, tzinfo=UTC))
        collect.run(
            self.root,
            self.registry,
            sources=["altme_fng"],
            backfill=False,
            trigger="manual",
            collector_commit="abc",
            fetcher=FakeFetcher(
                clock, {self.registry["altme_fng"].url: (200, fng_body(clock(), [40, 35]))}
            ),
            now=clock,
        )
        rows = load.rows(Store(self.root), "altme.fng")
        cutoff_before_rx = datetime(2026, 11, 5, 10, 0, tzinfo=UTC)
        self.assertIsNone(load.as_of(rows, cutoff_before_rx, basis="observed"))
        py_single = load.as_of(rows, cutoff_before_rx, basis="assumed")
        py_hist = load.vintage_as_of(rows, cutoff_before_rx, basis="assumed")
        assert py_single is not None
        self.assertEqual(py_single["value"], "35")
        self.assertEqual(py_single["basis"], "assumed")
        self.assertIs(py_single["is_estimate"], True)
        self.assertEqual(len(py_hist), 1)
        self.assertEqual(py_hist[0]["basis"], "assumed")
        self.assertIs(py_hist[0]["is_estimate"], True)

        py_daily = load.daily(
            rows,
            date(2026, 11, 5),
            date(2026, 11, 5),
            decision_time=time(10, 0),
            basis="assumed",
        )
        self.assertEqual(py_daily[0]["basis"], "assumed")
        self.assertIs(py_daily[0]["is_estimate"], True)
        self.assertTrue(os.fspath(qs_store))

    # --- Row 17 & docs parity ---------------------------------------------------------------

    def test_row17_treasury_example_bounded_window_and_readme_json_parity(self) -> None:
        """Row 17 & README: Treasury bounded window documented; README JSON matches CLI."""
        toml_text = (REPO / "examples/vintagelog.toml").read_text(encoding="utf-8")
        self.assertIn("Bounded live window", toml_text)
        self.assertIn("coverage_truncated", toml_text)
        cfg = load_config(REPO / "examples/vintagelog.toml")
        ust = cfg.registry["treasury_avg_rates"]
        self.assertIn("page[size]=100", ust.url)
        self.assertEqual(ust.max_pages, 1)
        self.assertEqual(ust.backfill_max_pages, 20)

        readme = (REPO / "README.md").read_text(encoding="utf-8")
        qs_store = REPO / "examples/quickstart-store"
        for ts in ("2026-11-05T13:00:00Z", "2026-11-06T13:00:00Z"):
            rc, out, _ = _run_cli(
                ["asof", "--store", str(qs_store), "--series", "demo.index", "--at", ts]
            )
            self.assertEqual(rc, 0)
            self.assertIn(out.strip(), readme)


if __name__ == "__main__":
    unittest.main()
