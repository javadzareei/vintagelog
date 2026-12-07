"""Regression tests for all VL-02B findings (TRIAGE-1 part B: CX-VL-1 findings 7-11, 13, 17 & security)."""

from __future__ import annotations

import base64
import contextlib
import http.client as http_client
import io
import json
import re
import tempfile
import unittest
import urllib.request
from datetime import UTC, datetime, timedelta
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
from tests.test_landing import FakeWorker, answers, worker_run
from vintagelog import cli, collect, http, landing, quality
from vintagelog.http import FetchResult, fetch
from vintagelog.sources import Registry, RequestSpec, Series, Source, load_config
from vintagelog.store import Store

REPO = Path(__file__).resolve().parents[1]
T0 = datetime(2026, 11, 6, 12, 0, 0, tzinfo=UTC)
WORKER = "https://vintagelog-worker.example.workers.dev"


def _iso(t: datetime) -> str:
    return t.isoformat(timespec="microseconds").replace("+00:00", "Z")


class VL02BRegressionTest(unittest.TestCase):
    """Regression suite covering every VL-02B collector, pagination, and security finding."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name) / "store"
        self.registry = make_test_registry()

    def tearDown(self) -> None:
        self.tmp.cleanup()

    # --- Finding 7: Malformed records abort the run ------------------------------------------

    def test_f7_malformed_timestamp_overflow_and_plugin_errors_isolate_to_source(self) -> None:
        """Finding 7: OverflowError / malformed records / plugin bugs fail only that source and write runs."""
        clock = Clock(T0)
        overflow_fng = json.dumps(
            {
                "name": "Fear and Greed Index",
                "data": [{"value": "40", "timestamp": "1000000000000000000000000000000"}],
            }
        ).encode()
        good_metrics = snapshot_metrics_body("2026-11-06T11:55:00Z")

        rec = collect.run(
            self.root,
            self.registry,
            sources=["altme_fng", "demo_metrics"],
            backfill=False,
            trigger="schedule",
            collector_commit="abc",
            fetcher=FakeFetcher(
                clock,
                {
                    self.registry["altme_fng"].url: (200, overflow_fng),
                    self.registry["demo_metrics"].url: (200, good_metrics),
                },
            ),
            now=clock,
        )
        by_src = {e["source"]: e for e in rec["sources"]}
        self.assertTrue((by_src["altme_fng"]["error"] or "").startswith("parse:"), by_src["altme_fng"])
        self.assertIn("raw", by_src["altme_fng"])
        self.assertIsNone(by_src["demo_metrics"]["error"])
        self.assertEqual(by_src["demo_metrics"]["n_new"], 2)
        store = Store(self.root)
        self.assertEqual(len(list(store.runs())), 1)
        self.assertEqual(store.verify_manifest(), [])

        # Overflowing time_until_update and plugin exceptions/bad record shapes also isolate per source
        tuu_overflow = json.dumps(
            {
                "data": [
                    {
                        "value": "40",
                        "timestamp": str(int(T0.timestamp())),
                        "time_until_update": "1e20",
                    }
                ]
            }
        ).encode()
        bad_plugin = Source(
            id="bad_plugin",
            provider="Plugin",
            url="https://plugin.example.test/data",
            terms_url="https://plugin.example.test/terms",
            attribution="Plugin",
            series=(Series("plug.val", "PLUG", "u", "u"),),
            parse=lambda _b, _t: [
                {"series": "plug.val", "asset": "PLUG", "event_time": "not-iso", "value": 1}
            ],
        )
        crashing_builder = Source(
            id="bad_builder",
            provider="Plugin",
            url="https://builder.example.test/data",
            terms_url="https://builder.example.test/terms",
            attribution="Plugin",
            series=(Series("bld.val", "BLD", "u", "u"),),
            parse=lambda _b, _t: [],
            request_builder=lambda _bf: RequestSpec(url="http://insecure.example.test/"),
        )
        reg2 = Registry(
            [self.registry["altme_fng"], bad_plugin, crashing_builder, self.registry["demo_metrics"]]
        )
        root2 = Path(self.tmp.name) / "store2"
        rec2 = collect.run(
            root2,
            reg2,
            sources=["altme_fng", "bad_plugin", "bad_builder", "demo_metrics"],
            backfill=False,
            trigger="manual",
            collector_commit="abc",
            fetcher=FakeFetcher(
                clock,
                {
                    reg2["altme_fng"].url: (200, tuu_overflow),
                    bad_plugin.url: (200, b"{}"),
                    reg2["demo_metrics"].url: (200, good_metrics),
                },
            ),
            now=clock,
        )
        by_src2 = {e["source"]: e for e in rec2["sources"]}
        self.assertTrue((by_src2["altme_fng"]["error"] or "").startswith("parse:"))
        self.assertTrue((by_src2["bad_plugin"]["error"] or "").startswith("parse:"))
        self.assertTrue((by_src2["bad_builder"]["error"] or "").startswith("plugin:"))
        self.assertIsNone(by_src2["demo_metrics"]["error"])
        self.assertEqual(by_src2["demo_metrics"]["n_new"], 2)
        self.assertEqual(Store(root2).verify_manifest(), [])

    def test_f7_malformed_worker_records_do_not_abort_fallback_or_pull_status(self) -> None:
        """Finding 7: received_at='unavailable' or bad envelope keeps status and runs fallback."""
        fng = fng_body(T0, [40])
        metrics = snapshot_metrics_body("2026-11-06T11:55:00Z")
        rec = worker_run(self.registry, T0, answers((200, fng), (200, metrics)))
        rec["sources"][0]["received_at"] = "unavailable"

        clock = Clock(T0 + timedelta(minutes=10))
        fetcher = FakeFetcher(
            clock,
            {
                self.registry["altme_fng"].url: (200, fng),
                self.registry["demo_metrics"].url: (200, metrics),
            },
        )
        out = collect.process(
            self.root,
            self.registry,
            sources=["altme_fng", "demo_metrics"],
            backfill=False,
            trigger="schedule",
            collector_commit="abc",
            worker_url=WORKER,
            worker_allowed_origins=[WORKER],
            direct_if_older=timedelta(hours=3),
            fetcher=fetcher,
            worker_get=FakeWorker([rec]),
            oidc_token=lambda: "h.p.s",
            now=clock,
        )
        w_entries = {e["source"]: e for e in out["worker_runs"][0]["sources"]}
        self.assertIn("invalid received_at", w_entries["altme_fng"]["error"] or "")
        self.assertIsNone(w_entries["demo_metrics"]["error"])
        self.assertEqual(fetcher.calls, [self.registry["altme_fng"].url])
        self.assertEqual([e["source"] for e in out["direct"]["sources"]], ["altme_fng"])
        st = Store(self.root).status()
        self.assertTrue(st["worker"]["last_pull_ok"])
        self.assertEqual(Store(self.root).verify_manifest(), [])

        # Malformed Worker run envelope (finished < started) sets worker pull error and falls back for all
        bad_env_root = Path(self.tmp.name) / "bad_env"
        bad_rec = worker_run(self.registry, T0, answers((200, fng), (200, metrics)))
        bad_rec["finished"] = _iso(T0 - timedelta(minutes=5))
        fetcher2 = FakeFetcher(
            clock,
            {
                self.registry["altme_fng"].url: (200, fng),
                self.registry["demo_metrics"].url: (200, metrics),
            },
        )
        out2 = collect.process(
            bad_env_root,
            self.registry,
            sources=["altme_fng", "demo_metrics"],
            backfill=False,
            trigger="schedule",
            collector_commit="abc",
            worker_url=WORKER,
            worker_allowed_origins=[WORKER],
            direct_if_older=timedelta(hours=3),
            fetcher=fetcher2,
            worker_get=FakeWorker([bad_rec]),
            oidc_token=lambda: "h.p.s",
            now=clock,
        )
        st2 = Store(bad_env_root).status()
        self.assertFalse(st2["worker"]["last_pull_ok"])
        self.assertIn("finished before started", st2["worker"]["last_pull_error"] or "")
        self.assertEqual(len(fetcher2.calls), 2)
        self.assertIsNotNone(out2["direct"])
        self.assertEqual(Store(bad_env_root).verify_manifest(), [])

    def test_f7_storage_error_still_stops_finalization(self) -> None:
        """Finding 7: storage OSError aborts before finalize() writes manifest.json."""
        clock = Clock(T0)
        fng = fng_body(T0, [40])
        with (
            mock.patch.object(Store, "commit_source_obs", side_effect=OSError("disk full")),
            self.assertRaises(OSError),
        ):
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
        self.assertFalse((self.root / "manifest.json").exists())

    # --- Finding 8: Refetch after a provider refusal -----------------------------------------

    def test_f8_worker_403_and_451_refusals_are_terminal_no_direct_fallback(self) -> None:
        """Finding 8: Worker 403/451 refusals never fall back to direct fetch; 5xx/transport do."""
        rec = worker_run(self.registry, T0, answers((403, None), (451, None)))
        clock = Clock(T0 + timedelta(minutes=10))
        fetcher = FakeFetcher(
            clock,
            {
                self.registry["altme_fng"].url: (200, fng_body(T0, [40])),
                self.registry["demo_metrics"].url: (200, snapshot_metrics_body("2026-11-06T11:55:00Z")),
            },
        )
        out = collect.process(
            self.root,
            self.registry,
            sources=["altme_fng", "demo_metrics"],
            backfill=True,  # even with backfill=True, 403/451 in this run is terminal
            trigger="schedule",
            collector_commit="abc",
            worker_url=WORKER,
            worker_allowed_origins=[WORKER],
            direct_if_older=timedelta(hours=3),
            fetcher=fetcher,
            worker_get=FakeWorker([rec]),
            oidc_token=lambda: "h.p.s",
            now=clock,
        )
        self.assertEqual(fetcher.calls, [])
        self.assertIsNone(out["direct"])
        st = Store(self.root).status()["sources"]
        self.assertEqual(st["altme_fng"]["last_error"]["http_status"], 403)
        self.assertEqual(st["altme_fng"]["consecutive_failures"], 1)
        self.assertEqual(st["demo_metrics"]["last_error"]["http_status"], 451)
        self.assertEqual(st["demo_metrics"]["consecutive_failures"], 1)
        self.assertNotIn("last_ok", st["altme_fng"])
        self.assertNotIn("last_ok", st["demo_metrics"])

        # Transport error (http_status=None) from Worker DOES fall back to direct fetch
        tr_root = Path(self.tmp.name) / "transport"
        rec_tr = worker_run(self.registry, T0, answers((200, fng_body(T0, [40])), (503, None)))
        rec_tr["sources"][1]["http_status"] = None
        rec_tr["sources"][1]["error"] = "TypeError: network down"
        fetcher_tr = FakeFetcher(
            clock,
            {self.registry["demo_metrics"].url: (200, snapshot_metrics_body("2026-11-06T11:55:00Z"))},
        )
        out_tr = collect.process(
            tr_root,
            self.registry,
            sources=["altme_fng", "demo_metrics"],
            backfill=False,
            trigger="schedule",
            collector_commit="abc",
            worker_url=WORKER,
            worker_allowed_origins=[WORKER],
            direct_if_older=timedelta(hours=3),
            fetcher=fetcher_tr,
            worker_get=FakeWorker([rec_tr]),
            oidc_token=lambda: "h.p.s",
            now=clock,
        )
        self.assertEqual(fetcher_tr.calls, [self.registry["demo_metrics"].url])
        self.assertEqual([e["source"] for e in out_tr["direct"]["sources"]], ["demo_metrics"])

    # --- Finding 9: Worker reply too large ---------------------------------------------------

    def test_f9_shared_wire_budget_and_unsupported_run_recording(self) -> None:
        """Finding 9: Shared 8 MiB wire budget and unsupported oversized run recording."""
        self.assertEqual(landing.WIRE_BUDGET_BYTES, http.MAX_BYTES)
        self.assertEqual(landing.WIRE_BUDGET_BYTES, 8 * 1024 * 1024)

        r1_id = "20261106T000000Z-000000-00000001"
        r2 = worker_run(
            self.registry,
            T0 + timedelta(hours=1),
            answers((200, fng_body(T0, [40])), (200, snapshot_metrics_body("2026-11-06T12:55:00Z"))),
        )

        def paged_get(url: str, *, headers: dict[str, str] | None = None, attempts: int = 3) -> FetchResult:
            del headers, attempts
            if f"after={r1_id}" in url:
                payload = {
                    "worker": "vintagelog-worker-0.1.0",
                    "runs": [r2],
                    "unsupported": [],
                    "unreadable_runs": [],
                    "next_cursor": r2["run_id"],
                    "more": False,
                }
            else:
                payload = {
                    "worker": "vintagelog-worker-0.1.0",
                    "runs": [],
                    "unsupported": [
                        {
                            "run_id": r1_id,
                            "started": "2026-11-06T00:00:00.000000Z",
                            "finished": "2026-11-06T00:00:05.000000Z",
                            "reason": "exceeds_wire_budget",
                            "bytes": 8389281,
                            "limit_bytes": landing.WIRE_BUDGET_BYTES,
                            "sources": ["altme_fng"],
                        }
                    ],
                    "unreadable_runs": [],
                    "next_cursor": r1_id,
                    "more": True,
                }
            return FetchResult(url=url, status=200, body=json.dumps(payload).encode())

        clock = Clock(T0 + timedelta(hours=1, minutes=5))
        collect.process(
            self.root,
            self.registry,
            sources=["altme_fng", "demo_metrics"],
            backfill=False,
            trigger="schedule",
            collector_commit="abc",
            worker_url=WORKER,
            worker_allowed_origins=[WORKER],
            direct_if_older=timedelta(hours=3),
            fetcher=FakeFetcher(clock, {}),
            worker_get=paged_get,
            oidc_token=lambda: "h.p.s",
            now=clock,
        )
        store = Store(self.root)
        runs = list(store.runs())
        self.assertEqual([r["run_id"] for r in runs], [r1_id, r2["run_id"]])
        self.assertTrue(runs[0]["unsupported"])
        st = store.status()["worker"]
        self.assertFalse(st["last_pull_ok"])
        self.assertIn(r1_id, st["last_pull_error"])
        self.assertEqual([u["run_id"] for u in st["unsupported_runs"]], [r1_id])
        self.assertEqual(store.verify_manifest(), [])

        # Oversized reply beyond WIRE_BUDGET_BYTES is refused on client boundary
        def too_big_get(url: str, *, headers: dict[str, str] | None = None, attempts: int = 3) -> FetchResult:
            del headers, attempts
            return FetchResult(url=url, status=200, body=b"{" + b" " * landing.WIRE_BUDGET_BYTES + b"}")

        with self.assertRaises(landing.LandingError):
            landing.pull(WORKER, "h.p.s", None, get=too_big_get, allowed_origins=[WORKER])

    # --- Finding 10: Cursor skips late-visible runs ------------------------------------------

    def test_f10_overlap_cursor_recovers_late_visible_and_unreadable_runs(self) -> None:
        """Finding 10: Overlap cursor + durable seen IDs recover late-visible and unreadable KV runs."""
        t_late = datetime(2026, 11, 6, 12, 0, 0, tzinfo=UTC)
        t_first = datetime(2026, 11, 6, 12, 0, 5, tzinfo=UTC)
        r_late = worker_run(
            self.registry,
            t_late,
            answers((200, fng_body(t_late, [20])), (200, snapshot_metrics_body("2026-11-06T12:00:00Z"))),
        )
        r_first = worker_run(
            self.registry,
            t_first,
            answers((200, fng_body(t_first, [80])), (200, snapshot_metrics_body("2026-11-06T12:00:05Z"))),
        )

        clock = Clock(t_first + timedelta(minutes=2))
        # Pull 1: KV listing only exposes 12:00:05Z
        collect.process(
            self.root,
            self.registry,
            sources=["altme_fng", "demo_metrics"],
            backfill=False,
            trigger="schedule",
            collector_commit="abc",
            worker_url=WORKER,
            worker_allowed_origins=[WORKER],
            direct_if_older=timedelta(hours=3),
            fetcher=FakeFetcher(clock, {}),
            worker_get=FakeWorker([r_first]),
            oidc_token=lambda: "h.p.s",
            now=clock,
        )

        # Pull 2: 12:00:00Z becomes visible in KV; overlap cursor pulls it without duplicating 12:00:05Z
        clock.t = t_first + timedelta(minutes=5)
        w2 = FakeWorker([r_late, r_first])
        out2 = collect.process(
            self.root,
            self.registry,
            sources=["altme_fng", "demo_metrics"],
            backfill=False,
            trigger="schedule",
            collector_commit="abc",
            worker_url=WORKER,
            worker_allowed_origins=[WORKER],
            direct_if_older=timedelta(hours=3),
            fetcher=FakeFetcher(clock, {}),
            worker_get=w2,
            oidc_token=lambda: "h.p.s",
            now=clock,
        )
        self.assertEqual([r["run_id"] for r in out2["worker_runs"]], [r_late["run_id"]])
        store = Store(self.root)
        self.assertEqual([r["run_id"] for r in store.runs()], [r_first["run_id"], r_late["run_id"]])
        self.assertEqual(store.status()["worker"]["late_runs_recovered"], 1)

        # Unreadable KV key reported by Worker (older than overlap window) is tracked and reconciled
        r_unread = worker_run(
            self.registry,
            t_first - timedelta(hours=3),
            answers(
                (200, fng_body(t_first - timedelta(hours=3), [15])),
                (200, snapshot_metrics_body("2026-11-06T09:00:00Z")),
            ),
        )
        seen_cursors: list[str] = []

        def unreadable_then_ready(
            url: str, *, headers: dict[str, str] | None = None, attempts: int = 3
        ) -> FetchResult:
            del headers, attempts
            m = re.search(r"after=([^&]+)", url)
            seen_cursors.append(m.group(1) if m else "")
            if len(seen_cursors) == 1:
                doc = {
                    "worker": "vintagelog-worker-0.1.0",
                    "runs": [],
                    "unsupported": [],
                    "unreadable_runs": [r_unread["run_id"]],
                    "more": False,
                }
            else:
                doc = {
                    "worker": "vintagelog-worker-0.1.0",
                    "runs": [r_unread],
                    "unsupported": [],
                    "unreadable_runs": [],
                    "more": False,
                }
            return FetchResult(url=url, status=200, body=json.dumps(doc).encode())

        clock.t = t_first + timedelta(minutes=10)
        collect.process(
            self.root,
            self.registry,
            sources=["altme_fng", "demo_metrics"],
            backfill=False,
            trigger="schedule",
            collector_commit="abc",
            worker_url=WORKER,
            worker_allowed_origins=[WORKER],
            direct_if_older=timedelta(hours=3),
            fetcher=FakeFetcher(clock, {}),
            worker_get=unreadable_then_ready,
            oidc_token=lambda: "h.p.s",
            now=clock,
        )
        pending_ids = [p["run_id"] for p in store.status()["worker"]["pending_runs"]]
        self.assertEqual(pending_ids, [r_unread["run_id"]])

        clock.t = t_first + timedelta(minutes=15)
        collect.process(
            self.root,
            self.registry,
            sources=["altme_fng", "demo_metrics"],
            backfill=False,
            trigger="schedule",
            collector_commit="abc",
            worker_url=WORKER,
            worker_allowed_origins=[WORKER],
            direct_if_older=timedelta(hours=3),
            fetcher=FakeFetcher(clock, {}),
            worker_get=unreadable_then_ready,
            oidc_token=lambda: "h.p.s",
            now=clock,
        )
        self.assertLess(seen_cursors[1], r_unread["run_id"])
        self.assertEqual(store.status()["worker"]["pending_runs"], [])
        self.assertIn(r_unread["run_id"], {r["run_id"] for r in store.runs()})

        # Unreadable key staying unreadable beyond pending_horizon moves to unreconciled_gaps
        stuck_id = "20261106T080000Z-000000-deadbeef"
        stuck_body = json.dumps(
            {"worker": "v", "runs": [], "unreadable_runs": [stuck_id], "more": False}
        ).encode()
        collect.pull_worker(
            store,
            self.registry,
            WORKER,
            worker_allowed_origins=[WORKER],
            collector_commit="abc",
            get=lambda url, **kw: FetchResult(url=url, status=200, body=stuck_body),
            token=lambda: "h.p.s",
            now=clock,
        )
        clock.t = clock.t + timedelta(hours=25)
        collect.pull_worker(
            store,
            self.registry,
            WORKER,
            worker_allowed_origins=[WORKER],
            collector_commit="abc",
            get=lambda url, **kw: FetchResult(
                url=url,
                status=200,
                body=json.dumps({"worker": "v", "runs": [], "unreadable_runs": [], "more": False}).encode(),
            ),
            token=lambda: "h.p.s",
            now=clock,
        )
        gaps = store.status()["worker"]["unreconciled_gaps"]
        self.assertEqual([g["run_id"] for g in gaps], [stuck_id])

    # --- Finding 11: Failures look green in CLI and CI ----------------------------------------

    def test_f11_collect_exits_nonzero_on_failures_and_allow_partial_behavior(self) -> None:
        """Finding 11: collect exits 1 when requested sources fail; --allow-partial handles partial."""
        cfg_path = Path(self.tmp.name) / "cfg.toml"
        cfg_path.write_text(
            """
dataset = "vl-test"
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

[[sources]]
id = "treasury_avg_rates"
provider = "Treasury"
url = "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v2/accounting/od/avg_interest_rates?sort=-record_date&page[size]=100"
terms_url = "https://fiscaldata.treasury.gov/api-documentation/"
attribution = "Treasury"
parser = "treasury_avg_rates"
[[sources.series]]
id = "ust.avg_rate.bills"
asset = "UST:Bills"
unit = "percent"
""",
            encoding="utf-8",
        )
        clock = Clock(T0)
        fng_url = "https://api.alternative.me/fng/?limit=10&format=json"
        ust_url = (
            "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v2/accounting/od/"
            "avg_interest_rates?sort=-record_date&page[size]=100"
        )

        # Both sources return 503 -> exit 1 even with --allow-partial, and audit is persisted + valid
        all_503 = FakeFetcher(clock, {fng_url: (503, None), ust_url: (503, None)})
        with mock.patch.object(collect, "fetch", side_effect=all_503):
            out_buf, err_buf = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(out_buf), contextlib.redirect_stderr(err_buf):
                rc = cli.main(["collect", "--config", str(cfg_path), "--store", str(self.root)])
            self.assertEqual(rc, 1)
            with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                rc_partial_all_fail = cli.main(
                    ["collect", "--config", str(cfg_path), "--store", str(self.root), "--allow-partial"]
                )
            self.assertEqual(rc_partial_all_fail, 1)
        self.assertEqual(len(all_503.calls), 4)
        self.assertEqual(Store(self.root).verify_manifest(), [])

        # One succeeds, one 503 -> exit 1 by default, exit 0 with --allow-partial
        partial_fetcher = FakeFetcher(clock, {fng_url: (200, fng_body(T0, [40])), ust_url: (503, None)})
        with mock.patch.object(collect, "fetch", side_effect=partial_fetcher):
            with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                rc_fail = cli.main(["collect", "--config", str(cfg_path), "--store", str(self.root)])
            self.assertEqual(rc_fail, 1)
            with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                rc_ok = cli.main(
                    ["collect", "--config", str(cfg_path), "--store", str(self.root), "--allow-partial"]
                )
            self.assertEqual(rc_ok, 0)
        self.assertEqual(len(partial_fetcher.calls), 4)

    def test_f11_check_fail_on_stale_and_example_workflow(self) -> None:
        """Finding 11: check --fail-on-stale catches never-collected sources; collect.yml commits audit."""
        empty_store = Path(self.tmp.name) / "empty_store"
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = cli.main(
                [
                    "check",
                    "--config",
                    str(REPO / "examples/vintagelog.toml"),
                    "--store",
                    str(empty_store),
                    "--format",
                    "json",
                    "--fail-on-stale",
                ]
            )
        self.assertEqual(rc, 1)
        rep = json.loads(buf.getvalue())
        self.assertEqual(rep["stale_sources"], ["treasury_avg_rates"])
        self.assertEqual(rep["never_collected_sources"], ["treasury_avg_rates"])
        self.assertEqual(rep["never_succeeded_sources"], ["treasury_avg_rates"])

        # One source succeeded, second never succeeded (only 503) -> distinguished in report
        clock = Clock(T0)
        collect.run(
            self.root,
            self.registry,
            sources=["altme_fng", "demo_metrics"],
            backfill=False,
            trigger="manual",
            collector_commit="abc",
            fetcher=FakeFetcher(
                clock,
                {
                    self.registry["altme_fng"].url: (200, fng_body(T0, [40])),
                    self.registry["demo_metrics"].url: (503, None),
                },
            ),
            now=clock,
        )
        rep2 = quality.report(Store(self.root), T0 + timedelta(minutes=5), registry=self.registry)
        self.assertEqual(rep2["never_collected_sources"], [])
        self.assertEqual(rep2["never_succeeded_sources"], ["demo_metrics"])
        self.assertEqual(rep2["stale_sources"], ["demo_metrics"])

        # Example workflow commits failure audit before failing job, and scopes permissions to job
        wf = (REPO / "examples/collect.yml").read_text(encoding="utf-8")
        self.assertIn("permissions: {}", wf)
        self.assertIn("collect_rc=$?", wf)
        self.assertIn('if [ "$collect_rc" -eq 2 ]', wf)
        self.assertIn("steps.collect.outputs.collect_rc != '0'", wf)
        self.assertLess(wf.index("Commit and push data branch"), wf.index("Fail if any requested source"))

    # --- Finding 13: Body transport failure after HTTP 200 -----------------------------------

    def test_f13_body_read_failure_after_200_is_retried_preserving_status(self) -> None:
        """Finding 13: IncompleteRead after 200 retries and preserves status=200; 403/451 stay terminal."""

        class Flaky200Resp:
            def __init__(self, fail: bool) -> None:
                self.status = 200
                self.headers = {"Date": "Fri, 06 Nov 2026 12:00:00 GMT"}
                self._fail = fail

            def __enter__(self) -> Flaky200Resp:
                return self

            def __exit__(self, *args: object) -> None:
                return None

            def read(self, n: int) -> bytes:
                del n
                if self._fail:
                    raise http_client.IncompleteRead(b"part")
                return b'{"ok":true}'

        calls: list[int] = []
        sleeps: list[float] = []

        def opener_recover(req: Any, timeout: float) -> Any:
            del req, timeout
            calls.append(1)
            return Flaky200Resp(fail=len(calls) == 1)

        res = fetch(
            "https://example.invalid/x",
            opener=opener_recover,
            sleep=sleeps.append,
            attempts=3,
            base_delay=0.1,
        )
        self.assertTrue(res.ok)
        self.assertEqual(res.status, 200)
        self.assertEqual(len(res.attempts), 2)
        self.assertEqual(res.attempts[0].status, 200)
        self.assertIn("IncompleteRead", res.attempts[0].error or "")
        self.assertEqual(res.attempts[1].status, 200)
        self.assertIsNone(res.attempts[1].error)
        self.assertEqual(len(sleeps), 1)

        # Exhausting all attempts still preserves HTTP 200 in diagnostics
        sleeps2: list[float] = []
        res_fail = fetch(
            "https://example.invalid/x",
            opener=lambda _r, _t: Flaky200Resp(fail=True),
            sleep=sleeps2.append,
            attempts=3,
            base_delay=0.1,
        )
        self.assertFalse(res_fail.ok)
        self.assertEqual(res_fail.status, 200)
        self.assertEqual(len(res_fail.attempts), 3)
        self.assertTrue(all(a.status == 200 for a in res_fail.attempts))
        self.assertEqual(len(sleeps2), 2)

    # --- Finding 17: Treasury bounded pagination & provenance --------------------------------

    def test_f17_treasury_bounded_pagination_raw_provenance_and_warning(self) -> None:
        """Finding 17: Treasury pagination archives every page and warns when page cap truncates."""
        src = make_treasury_source(max_pages=2, backfill_max_pages=5, backfill_url=make_treasury_source().url)
        reg = Registry([src])
        p1_url = src.url
        p2_url = f"{p1_url}&page[number]=2"
        p3_url = f"{p1_url}&page[number]=3"

        def page_doc(record_date: str, bills: str, next_link: str | None) -> bytes:
            base_doc = json.loads(treasury_body(record_date, bills=bills))
            base_doc["meta"] = {"count": 5, "total-count": 15, "total-pages": 3}
            base_doc["links"] = {"next": next_link}
            return json.dumps(base_doc).encode()

        p1_body = page_doc("2026-10-31", "4.250", "&page[number]=2&page[size]=20")
        p2_body = page_doc("2026-09-30", "4.100", "&page[number]=3&page[size]=20")
        p3_body = page_doc("2026-08-31", "3.950", None)

        clock = Clock(T0)
        fetcher = FakeFetcher(
            clock,
            {p1_url: (200, p1_body), p2_url: (200, p2_body), p3_url: (200, p3_body)},
        )

        # Backfill with cap=5 fetches all 3 pages and tags each obs with its exact page raw archive
        bf_root = Path(self.tmp.name) / "bf"
        rec_full = collect.run(
            bf_root,
            reg,
            sources=["treasury_avg_rates"],
            backfill=True,
            trigger="manual",
            collector_commit="abc",
            fetcher=fetcher,
            now=clock,
        )
        e_full = rec_full["sources"][0]
        self.assertEqual(len(e_full["raw_pages"]), 3)
        self.assertFalse(e_full["coverage"]["truncated"])
        self.assertNotIn("warnings", e_full)
        obs_by_period = {
            r["reference_period"]: r
            for r in Store(bf_root).observations("treasury_avg_rates")
            if r["series"] == "ust.avg_rate.bills"
        }
        self.assertEqual(set(obs_by_period), {"2026-10", "2026-09", "2026-08"})
        self.assertEqual(obs_by_period["2026-10"]["raw"], e_full["raw_pages"][0]["raw"])
        self.assertEqual(obs_by_period["2026-09"]["raw"], e_full["raw_pages"][1]["raw"])
        self.assertEqual(obs_by_period["2026-08"]["raw"], e_full["raw_pages"][2]["raw"])
        self.assertEqual(Store(bf_root).verify_manifest(), [])

        # Live with cap=2 stops early and emits coverage truncation warning
        cap_root = Path(self.tmp.name) / "capped"
        rec_cap = collect.run(
            cap_root,
            reg,
            sources=["treasury_avg_rates"],
            backfill=False,
            trigger="schedule",
            collector_commit="abc",
            fetcher=FakeFetcher(clock, {p1_url: (200, p1_body), p2_url: (200, p2_body)}),
            now=clock,
        )
        e_cap = rec_cap["sources"][0]
        self.assertEqual(len(e_cap["raw_pages"]), 2)
        self.assertTrue(e_cap["coverage"]["truncated"])
        self.assertTrue(any("coverage_truncated" in w for w in e_cap.get("warnings") or ()))
        self.assertTrue(Store(cap_root).status()["sources"]["treasury_avg_rates"]["last_warnings"])
        self.assertEqual(Store(cap_root).verify_manifest(), [])

        # Example config uses complete-period page[size]=100 and bounded pagination
        cfg = load_config(REPO / "examples/vintagelog.toml")
        ust_cfg = cfg.registry["treasury_avg_rates"]
        self.assertIn("page[size]=100", ust_cfg.url)
        self.assertEqual(ust_cfg.max_pages, 1)
        self.assertEqual(ust_cfg.backfill_max_pages, 20)

    # --- Security rows 1 & 5 (Python side) ---------------------------------------------------

    def test_sec1_worker_url_validated_before_minting_jwt_and_no_redirects(self) -> None:
        """Sec 1: Worker URL validated before JWT mint; redirects disabled; GITHUB_REPOSITORY required."""
        mint_calls = 0

        def mint_jwt() -> str:
            nonlocal mint_calls
            mint_calls += 1
            return "h.p.s"

        clock = Clock(T0)
        # Disallowed origin -> 0 JWTs minted
        collect.process(
            self.root,
            self.registry,
            sources=["altme_fng"],
            backfill=False,
            trigger="manual",
            collector_commit="abc",
            worker_url="https://attacker.example.workers.dev",
            worker_allowed_origins=[WORKER],
            direct_if_older=timedelta(hours=3),
            fetcher=FakeFetcher(clock, {self.registry["altme_fng"].url: (200, fng_body(T0, [40]))}),
            oidc_token=mint_jwt,
            now=clock,
        )
        self.assertEqual(mint_calls, 0)
        st = Store(self.root).status()["worker"]
        self.assertFalse(st["last_pull_ok"])
        self.assertIn("allowed_origins", st["last_pull_error"] or "")

        # Configured repository requires GITHUB_REPOSITORY in environ
        env_no_repo = {
            "ACTIONS_ID_TOKEN_REQUEST_URL": "https://token.actions.githubusercontent.com/t?api-version=2.0",
            "ACTIONS_ID_TOKEN_REQUEST_TOKEN": "req",
        }
        with self.assertRaises(landing.LandingError):
            landing.github_oidc_token(
                repository="example-org/example-repo",
                environ=env_no_repo,
                get=lambda u, **kw: FetchResult(url=u, status=200, body=b'{"value":"a.b.c"}'),
            )

        # Credentialed calls refuse HTTP redirects and never forward Authorization
        req = urllib.request.Request(
            "https://worker.example/runs",
            headers={"Authorization": "Bearer secret"},
        )
        no_redir = http._NoRedirectHandler()
        self.assertIsNone(no_redir.redirect_request(req, None, 302, "Found", Message(), "https://evil.example/"))

        https_redir = http._HttpsOnlyRedirectHandler()
        self.assertIsNone(https_redir.redirect_request(req, None, 302, "Found", Message(), "http://downgrade.example/"))
        cross_origin_req = https_redir.redirect_request(
            req, None, 302, "Found", Message(), "https://other.example/path"
        )
        assert cross_origin_req is not None
        self.assertFalse(cross_origin_req.has_header("Authorization"))

        with mock.patch.object(http, "_no_redirect_open", return_value=mock.MagicMock()) as m_no_redir:
            m_no_redir.return_value.__enter__.return_value.status = 302
            m_no_redir.return_value.__enter__.return_value.headers = {}
            res = fetch("https://worker.example/runs", headers={"Authorization": "Bearer tok"}, attempts=2)
            self.assertFalse(res.ok)
            self.assertEqual(res.status, 302)
            self.assertEqual(len(res.attempts), 1)
            m_no_redir.assert_called_once()

    def test_sec5_client_rejects_unexpected_cursors_and_url_credentials(self) -> None:
        """Sec 5: Client rejects unexpected cursors and Source rejects credentials in URLs."""
        for bad_cursor in ("yesterday", "20261106T000000Z&evil=1", "../run"):
            with self.assertRaises(landing.LandingError):
                landing.pull(WORKER, "h.p.s", bad_cursor, get=FakeWorker([]), allowed_origins=[WORKER])

        def bad_next_cursor_worker(
            url: str, *, headers: dict[str, str] | None = None, attempts: int = 3
        ) -> FetchResult:
            del headers, attempts
            body = json.dumps(
                {
                    "worker": "v",
                    "runs": [],
                    "unsupported": [],
                    "next_cursor": "20261106T000000Z&injected=1",
                    "more": True,
                }
            ).encode()
            return FetchResult(url=url, status=200, body=body)

        with self.assertRaises(landing.LandingError):
            landing.pull(WORKER, "h.p.s", None, get=bad_next_cursor_worker, allowed_origins=[WORKER])

        with self.assertRaises(ValueError):
            Source(
                id="cred_src",
                provider="P",
                url="https://user:pass@example.test/data",
                terms_url="https://example.test/terms",
                attribution="P",
                series=(Series("s.x", "X", "u", "u"),),
                parse=lambda _b, _t: [],
            )

        # Base64 decoding rejects non-string body_b64 cleanly in replay()
        bad_b64 = landing.replay(
            {
                "url": "https://api.alternative.me/fng/?limit=10&format=json",
                "http_status": 200,
                "received_at": _iso(T0),
                "body_b64": 12345,
                "body_sha256": "0" * 64,
            }
        )
        self.assertFalse(bad_b64.ok)
        self.assertIn("body missing", bad_b64.error or "")

        # Keep base64 import utilized for valid replay check too
        payload = fng_body(T0, [40])
        _, payload_sha = Store(self.root).raw_rel_path(
            "altme_fng", "20261106T120000Z", payload, backfill=False
        )
        ok_replay = landing.replay(
            {
                "url": "https://api.alternative.me/fng/?limit=10&format=json",
                "http_status": 200,
                "received_at": _iso(T0),
                "body_b64": base64.b64encode(payload).decode(),
                "body_sha256": payload_sha,
            }
        )
        self.assertTrue(ok_replay.ok)


if __name__ == "__main__":
    unittest.main()
