"""Cover collection recovery, input validation and consistent CLI reports."""

from __future__ import annotations

import base64
import contextlib
import gzip
import io
import json
import math
import os
import random
import shutil
import subprocess
import sys
import tempfile
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest import mock

from tests.fixtures import Clock, FakeFetcher
from vintagelog import cli, collect, http, landing, load, quality, sources
from vintagelog._time import has_subsecond_precision, strict_eligible_at
from vintagelog.store import Store, StoreIntegrityError, dumps, sha256_bytes

REPO = Path(__file__).resolve().parents[1]
T0 = datetime(2026, 11, 5, 12, 0, 0, tzinfo=UTC)


def _dummy_series(
    series: str = "demo.s",
    *,
    scale: float = 1.0,
    lo: float | None = None,
    hi: float | None = None,
    cadence: str | None = None,
    field: str | None = None,
) -> sources.Series:
    return sources.Series(
        series=series,
        asset="DEMO",
        unit="u",
        unit_norm="u",
        scale=scale,
        lo=lo,
        hi=hi,
        cadence=cadence,
        field=field,
    )


def _dummy_source(
    source_id: str = "demo_src",
    *,
    url: str = "https://example.test/data",
    series: tuple[sources.Series, ...] | None = None,
    parse: sources.Parser | None = None,
    cadence: str = "daily",
    max_pages: int = 1,
    next_page: sources.NextPage | None = None,
    request_builder: sources.RequestBuilder | None = None,
) -> sources.Source:
    def _default_parse(_body: bytes, _rx: datetime) -> list[dict[str, object]]:
        return [
            {
                "series": "demo.s",
                "asset": "DEMO",
                "event_time": "2026-11-05T00:00:00Z",
                "value": "10",
            }
        ]

    return sources.Source(
        id=source_id,
        provider="Example",
        url=url,
        terms_url="https://example.test/terms",
        attribution="Example Data (CC0-1.0)",
        series=series or (_dummy_series(),),
        parse=parse or _default_parse,
        cadence=cadence,
        max_pages=max_pages,
        next_page=next_page,
        request_builder=request_builder,
    )


def _run_cli_capture(argv: list[str]) -> tuple[int, str, str]:
    out_buf = io.StringIO()
    err_buf = io.StringIO()
    with contextlib.redirect_stdout(out_buf), contextlib.redirect_stderr(err_buf):
        try:
            rc = cli.main(argv)
        except SystemExit as exc:
            code = exc.code
            rc = code if isinstance(code, int) else 1
    return rc, out_buf.getvalue(), err_buf.getvalue()


class VL04RegressionsTest(unittest.TestCase):
    """Regression suite covering store safety, pagination, Worker replay, and CLI edge cases."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name) / "store"

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_collector_rejects_unordered_parser_output(self) -> None:
        """A set result must be reported as an unordered parser result."""
        for result in (set(), frozenset()):
            with self.subTest(result=result):
                parser = mock.Mock(return_value=result)
                spec = _dummy_source(parse=parser)
                entry = collect.collect_source(
                    Store(self.root),
                    spec,
                    run_id="20261105T120000Z-000000-11111111",
                    backfill=False,
                    fetcher=FakeFetcher(Clock(T0), {spec.url: (200, b"{}")}),
                    collector_commit=None,
                )
                self.assertEqual(
                    entry["error"], "parse: parser must return observations in order, not a set"
                )
                self.assertFalse(entry["usable_ok"])


    # --- Safe source IDs -------------------------------------------------------------------------

    def test_rejects_unsafe_source_ids_in_source_and_store(self) -> None:
        """Source.id and Store reject path traversal, multi-segment, and dot IDs."""
        for bad_id in ("../../escaped_src", "a/b", r"a\b", ".", "..", "bad id", "", " lead"):
            with self.assertRaises(ValueError, msg=f"expected ValueError for {bad_id!r}"):
                _dummy_source(source_id=bad_id)

        store = Store(self.root)
        for bad_id in ("../../escaped_src", "a/b", ".", ".."):
            with self.assertRaises(ValueError):
                store.write_raw(bad_id, "20261105T120000Z-000000-11111111", b"{}", backfill=False)
            with self.assertRaises(ValueError):
                store.append_obs(bad_id, "2026-11", [{"series": "s"}])
            with self.assertRaises(ValueError):
                store.obs_files(bad_id)

        # Safe single-segment IDs with letters, digits, _, ., - remain allowed
        ok_src = _dummy_source(source_id="src_1.demo-ok")
        self.assertEqual(ok_src.id, "src_1.demo-ok")
        self.assertFalse((Path(self.tmp.name) / "escaped_src").exists())

    # --- Worker replay pagination cap ------------------------------------------------------------

    def test_worker_replay_caps_paginated_source_to_one_page(self) -> None:
        """ingest_worker_run caps paginated sources to 1 page without looping or duplicating."""
        url = "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v2/accounting/od/avg_interest_rates?sort=-record_date&page[size]=100"
        body = json.dumps(
            {
                "data": [
                    {
                        "record_date": "2026-10-31",
                        "security_desc": "Treasury Bills",
                        "security_type_desc": "Marketable",
                        "avg_interest_rate_amt": "4.25",
                    }
                ],
                "meta": {"total-pages": 3, "total-count": 300, "count": 1},
                "links": {"next": "&page[number]=2&page[size]=100"},
            }
        ).encode("utf-8")

        for max_pages in (2, 3):
            store_dir = Path(self.tmp.name) / f"worker_pag_{max_pages}"
            store = Store(store_dir)
            spec = sources.Source(
                id="treasury_avg_rates",
                provider="U.S. Treasury",
                url=url,
                terms_url="https://fiscaldata.treasury.gov/api-documentation/",
                attribution="U.S. Treasury Fiscal Data",
                series=(_dummy_series("ust.avg_rate.bills"),),
                parse=sources.parse_treasury_avg_rates,
                cadence="monthly",
                max_pages=max_pages,
                next_page=sources.treasury_next_page,
            )
            reg = sources.Registry([spec])
            worker_rec = {
                "schema": 2,
                "worker": "vintagelog-worker-0.1.0",
                "run_id": "20261105T120000Z-250000-12345678",
                "started": "2026-11-05T12:00:00.250000Z",
                "finished": "2026-11-05T12:00:01.250000Z",
                "sources": [
                    {
                        "source": "treasury_avg_rates",
                        "url": url,
                        "http_status": 200,
                        "error": None,
                        "attempts": [
                            {
                                "at": "2026-11-05T12:00:00.250000Z",
                                "status": 200,
                                "error": None,
                                "waited_s": 0,
                            }
                        ],
                        "received_at": "2026-11-05T12:00:00.500000Z",
                        "server_date": "2026-11-05T12:00:00Z",
                        "content_type": "application/json",
                        "bytes": len(body),
                        "body_sha256": sha256_bytes(body),
                        "body_b64": base64.b64encode(body).decode("ascii"),
                    }
                ],
            }
            run_rec = collect.ingest_worker_run(store, reg, worker_rec, collector_commit="abc", now=T0)
            entry = run_rec["sources"][0]
            self.assertIsNone(entry["error"])
            self.assertTrue(entry["usable_ok"])
            self.assertEqual(entry["n_new"], 1)
            self.assertEqual(entry["n_same"], 0)
            self.assertNotIn("raw_pages", entry)
            self.assertEqual(entry["coverage"]["pages_fetched"], 1)
            self.assertEqual(entry["coverage"]["page_cap"], 1)
            self.assertTrue(entry["coverage"]["truncated"])
            self.assertTrue(any("coverage_truncated" in w for w in entry.get("warnings", [])))

    # --- Exclusive advisory file lock ------------------------------------------------------------

    def test_concurrent_writers_fail_cleanly_without_losing_data(self) -> None:
        """Holding Store.lock() blocks concurrent collect.run() with StoreIntegrityError."""
        qs_copy = Path(self.tmp.name) / "locked-store"
        shutil.copytree(REPO / "examples/quickstart-store", qs_copy)
        cfg = sources.load_config(REPO / "examples/quickstart.toml")

        def _fetcher_for(val: str, ev_date: str) -> collect.Fetcher:
            payload = json.dumps(
                {
                    "data": [
                        {
                            "event_time": f"{ev_date}T00:00:00Z",
                            "reference_period": ev_date,
                            "published_time": None,
                            "value": val,
                        }
                    ]
                }
            ).encode("utf-8")
            return lambda u, **_k: http.FetchResult(
                url=u, status=200, body=payload, received_at=datetime(2026, 11, 7, 12, 0, tzinfo=UTC)
            )

        # Hold the lock from a separate child process so POSIX flock contention is truly cross-process
        ready_file = Path(self.tmp.name) / "lock_ready"
        release_file = Path(self.tmp.name) / "lock_release"
        holder_code = (
            "import sys, time; from pathlib import Path; "
            "from vintagelog.store import Store; "
            "s = Store(Path(sys.argv[1])); "
            "ready = Path(sys.argv[2]); rel = Path(sys.argv[3]);\n"
            "with s.lock():\n"
            "    ready.write_text('ok')\n"
            "    while not rel.exists():\n"
            "        time.sleep(0.02)\n"
        )
        proc = subprocess.Popen(
            [sys.executable, "-c", holder_code, str(qs_copy), str(ready_file), str(release_file)],
            cwd=str(REPO),
        )
        try:
            deadline = datetime.now(UTC) + timedelta(seconds=5)
            while not ready_file.exists():
                self.assertLess(datetime.now(UTC), deadline, "lock holder did not start in time")
                self.assertIsNone(proc.poll(), "lock holder exited prematurely")

            # While held, collect.run() must refuse cleanly with StoreIntegrityError (no silent overwrite)
            with self.assertRaises(StoreIntegrityError) as ctx:
                collect.run(
                    qs_copy,
                    cfg.registry,
                    sources=["demo_index"],
                    backfill=False,
                    trigger="manual",
                    collector_commit="t",
                    fetcher=_fetcher_for("50", "2026-11-07"),
                    now=lambda: datetime(2026, 11, 7, 12, 0, tzinfo=UTC),
                    dataset=cfg.dataset,
                )
            self.assertIn("locked by another writer", str(ctx.exception))

            # CLI also exits cleanly with code 2 when locked
            rc, _out, err = _run_cli_capture(
                [
                    "collect",
                    "--config",
                    str(REPO / "examples/quickstart.toml"),
                    "--store",
                    str(qs_copy),
                ]
            )
            self.assertEqual(rc, 2)
            self.assertIn("locked by another writer", err)
        finally:
            release_file.write_text("go", encoding="utf-8")
            proc.wait(timeout=5)

        # Once released, lock file is cleaned up and subsequent collect succeeds cleanly
        self.assertFalse((qs_copy / ".vintagelog.lock").exists())
        collect.run(
            qs_copy,
            cfg.registry,
            sources=["demo_index"],
            backfill=False,
            trigger="manual",
            collector_commit="t",
            fetcher=_fetcher_for("50", "2026-11-07"),
            now=lambda: datetime(2026, 11, 7, 12, 0, tzinfo=UTC),
            dataset=cfg.dataset,
        )
        self.assertEqual(Store(qs_copy).verify_manifest(), [])
        vals = [r["value"] for r in Store(qs_copy).observations("demo_index")]
        self.assertIn("50", vals)

    # --- Python integration with corrupt_json unsupported run ------------------------------------

    def test_shared_status_history_matches_per_run_updates(self) -> None:
        spec = _dummy_source()
        registry = sources.Registry([spec])
        reference = Store(self.root / "reference")
        cached = Store(self.root / "cached")
        history = {}
        order = list(range(24))
        random.Random(54).shuffle(order)
        with mock.patch.object(collect, "_MAX_STORED_OUTCOMES", 7):
            for n in order:
                at = collect.iso(T0 + timedelta(minutes=n // 2))
                rid = f"run-{n:02d}"
                error = (None, "timeout", "unsupported")[n % 3]
                entries = [{"source": spec.id, "received_at": at, "error": error}]
                record = {"run_id": rid, "trigger": landing.TRIGGER, "finished": at, "sources": entries}
                for store, index in ((reference, None), (cached, history)):
                    store.append_run("2026-11", record)
                    collect.update_status(
                        store, registry, entries, T0, run_id=rid, fetched_by="worker", history=index
                    )
                self.assertEqual(reference.status(), cached.status())

    def test_python_pull_worker_records_corrupt_json_unsupported_run(self) -> None:
        """pull_worker ingests healthy runs even when an earlier KV entry was corrupt_json."""
        spec = _dummy_source()
        reg = sources.Registry([spec])
        store = Store(self.root)
        body = b"{}"
        good_run = {
            "schema": 2,
            "worker": "vintagelog-worker-0.1.0",
            "run_id": "20261106T120000Z-000000-22222222",
            "started": "2026-11-06T12:00:00.000000Z",
            "finished": "2026-11-06T12:00:01.000000Z",
            "sources": [
                {
                    "source": spec.id,
                    "url": spec.url,
                    "http_status": 200,
                    "error": None,
                    "attempts": [],
                    "received_at": "2026-11-06T12:00:00.500000Z",
                    "server_date": None,
                    "content_type": "application/json",
                    "bytes": len(body),
                    "body_sha256": sha256_bytes(body),
                    "body_b64": base64.b64encode(body).decode("ascii"),
                }
            ],
        }
        payload = json.dumps(
            {
                "worker": "vintagelog-worker-0.1.0",
                "now": "2026-11-06T12:01:00.000000Z",
                "runs": [good_run],
                "unsupported": [
                    {
                        "run_id": "20261106T110000Z-000000-11111111",
                        "started": None,
                        "finished": None,
                        "reason": "corrupt_json",
                        "bytes": 10,
                        "limit_bytes": 8388608,
                        "sources": [],
                    }
                ],
                "unreadable_runs": [],
                "next_cursor": "20261106T120000Z-000000-22222222",
                "more": False,
            }
        ).encode("utf-8")

        with mock.patch.object(Store, "runs", wraps=store.runs) as runs:
            done = collect.pull_worker(
                store,
                reg,
                "https://worker.example",
                worker_allowed_origins=["https://worker.example"],
                collector_commit="abc",
                get=lambda u, **_k: http.FetchResult(url=u, status=200, body=payload, received_at=T0),
                token=lambda: "a.b.c",
                now=lambda: T0,
            )
        runs.assert_called_once()
        self.assertEqual(len(done), 2)
        w = store.status()["worker"]
        self.assertFalse(w["last_pull_ok"])
        self.assertIn("corrupt_json", w["last_pull_error"])
        self.assertEqual(len(list(store.observations(spec.id))), 1)

    # --- Non-finite scale/lo/hi, overflow, strict JSON -------------------------------------------

    def test_rejects_non_finite_series_bounds_overflow_and_nan_json(self) -> None:
        """Rejects nan/inf/lo>hi in Series, flags v*scale overflow, rejects NaN in dumps."""
        for kwargs in (
            {"scale": math.nan},
            {"scale": math.inf},
            {"lo": math.nan},
            {"hi": -math.inf},
            {"lo": 10.0, "hi": 5.0},
        ):
            with self.assertRaises(ValueError):
                _dummy_series(**kwargs)

        # v * scale overflow fails validation cleanly instead of emitting Infinity JSON
        s_big = _dummy_series(scale=1e308)
        spec = _dummy_source(
            series=(s_big,),
            parse=lambda _b, _r: [
                {"series": "demo.s", "asset": "DEMO", "event_time": "2026-11-05T00:00:00Z", "value": 10}
            ],
        )
        norm, fails, _warns = sources.validate(
            spec,
            s_big,
            {"event_time": "2026-11-05T00:00:00Z", "value": 10},
            T0,
            None,
            check_stale=False,
        )
        self.assertIsNone(norm)
        self.assertIn("non_finite_normalized_value", fails)

        # Full collect produces strict JSON without Infinity
        collect.run(
            self.root,
            sources.Registry([spec]),
            sources=[spec.id],
            backfill=False,
            trigger="manual",
            collector_commit="abc",
            fetcher=lambda u, **_k: http.FetchResult(url=u, status=200, body=b"{}", received_at=T0),
            now=lambda: T0,
        )
        obs_file = next((self.root / "obs" / spec.id).glob("*.jsonl"))
        obs_text = obs_file.read_text(encoding="utf-8")
        self.assertNotIn("Infinity", obs_text)
        row = json.loads(obs_text.strip())
        self.assertIsNone(row["value_norm"])
        self.assertEqual(row["validation"], "fail")

        # store.dumps and write_json reject NaN / Infinity directly
        with self.assertRaises(ValueError):
            dumps({"x": float("inf")})
        with self.assertRaises(ValueError):
            Store(self.root).write_json("bad.json", {"x": float("nan")})

    # --- Non-canonical manifest keys -------------------------------------------------------------

    def test_rejects_non_canonical_manifest_keys(self) -> None:
        """verify_manifest rejects './status.json' and 'obs//...' duplicate keys."""
        for bad_key in ("./status.json", "obs//demo_index/2026-11.jsonl", "obs/./demo_index/2026-11.jsonl"):
            qs_copy = Path(self.tmp.name) / f"dup_{abs(hash(bad_key))}"
            shutil.copytree(REPO / "examples/quickstart-store", qs_copy)
            m_path = qs_copy / "manifest.json"
            doc = json.loads(m_path.read_text(encoding="utf-8"))
            ref_key = "status.json" if "status" in bad_key else "obs/demo_index/2026-11.jsonl"
            doc["files"][bad_key] = dict(doc["files"][ref_key])
            doc["total_bytes"] += doc["files"][ref_key]["bytes"]
            m_path.write_text(json.dumps(doc, indent=1) + "\n", encoding="utf-8")
            bad = Store(qs_copy).verify_manifest()
            self.assertTrue(
                any(f"invalid path {bad_key}" in p for p in bad),
                f"expected rejection for {bad_key}, got {bad}",
            )

    # --- Malformed obs field types in verify_manifest --------------------------------------------

    def test_verify_manifest_returns_problems_instead_of_typeerror(self) -> None:
        """Malformed series/source_order types return problem strings instead of TypeError."""
        for field, bad_val in (("series", ["bad"]), ("source_order", None), ("source_order", True)):
            qs_copy = Path(self.tmp.name) / f"malformed_{field}_{type(bad_val).__name__}"
            shutil.copytree(REPO / "examples/quickstart-store", qs_copy)
            obs_path = qs_copy / "obs/demo_index/2026-11.jsonl"
            rows = [
                json.loads(line)
                for line in obs_path.read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
            rows[0][field] = bad_val
            obs_path.write_text("".join(dumps(r) + "\n" for r in rows), encoding="utf-8")
            Store(qs_copy).write_manifest("2026-11-06T12:00:00.000000Z", "abc")
            problems = Store(qs_copy).verify_manifest()
            self.assertTrue(problems, f"expected problems for {field}={bad_val!r}")

    # --- Symlinks and leftover .tmp files --------------------------------------------------------

    def test_rejects_symlinks_and_untracked_tmp_files(self) -> None:
        """write_manifest refuses symlinks; verify_manifest rejects symlinks and .tmp files."""
        qs_copy = Path(self.tmp.name) / "tmp_check"
        shutil.copytree(REPO / "examples/quickstart-store", qs_copy)
        (qs_copy / "untracked_payload.tmp").write_text("junk", encoding="utf-8")
        problems = Store(qs_copy).verify_manifest()
        self.assertTrue(any("untracked_payload.tmp" in p for p in problems), problems)

        # Symlink pointing outside store must be rejected by both write_manifest and verify_manifest
        qs_sym = Path(self.tmp.name) / "sym_check"
        shutil.copytree(REPO / "examples/quickstart-store", qs_sym)
        outside = Path(self.tmp.name) / "outside_secret.txt"
        outside.write_text("secret-data", encoding="utf-8")
        (qs_sym / "leak.txt").symlink_to(outside)

        with self.assertRaises(StoreIntegrityError) as ctx:
            Store(qs_sym).write_manifest("2026-11-06T12:00:00.000000Z", "abc")
        self.assertIn("symlink", str(ctx.exception))

        verify_problems = Store(qs_sym).verify_manifest()
        self.assertTrue(any("symlink not allowed leak.txt" in p for p in verify_problems), verify_problems)

    # --- Missing trailing newline on existing JSONL ----------------------------------------------

    def test_appending_to_jsonl_without_trailing_newline_preserves_validity(self) -> None:
        """Appending to an existing .jsonl lacking a trailing newline does not corrupt JSONL."""
        qs_copy = Path(self.tmp.name) / "no_newline"
        shutil.copytree(REPO / "examples/quickstart-store", qs_copy)
        obs_path = qs_copy / "obs/demo_index/2026-11.jsonl"
        obs_path.write_bytes(obs_path.read_bytes().rstrip(b"\n"))
        Store(qs_copy).write_manifest("2026-11-06T12:00:00.000000Z", "quickstart")
        self.assertEqual(Store(qs_copy).verify_manifest(), [])

        cfg = sources.load_config(REPO / "examples/quickstart.toml")
        payload = json.dumps(
            {
                "data": [
                    {
                        "event_time": "2026-11-07T00:00:00Z",
                        "reference_period": "2026-11-07",
                        "published_time": None,
                        "value": "51",
                    }
                ]
            }
        ).encode("utf-8")
        collect.run(
            qs_copy,
            cfg.registry,
            sources=["demo_index"],
            backfill=False,
            trigger="manual",
            collector_commit="abc",
            fetcher=lambda u, **_k: http.FetchResult(
                url=u, status=200, body=payload, received_at=datetime(2026, 11, 7, 12, 0, tzinfo=UTC)
            ),
            now=lambda: datetime(2026, 11, 7, 12, 0, tzinfo=UTC),
            dataset=cfg.dataset,
        )
        self.assertEqual(Store(qs_copy).verify_manifest(), [])
        vals = [r["value"] for r in Store(qs_copy).observations("demo_index")]
        self.assertIn("51", vals)

    # --- Assumed-basis gating for same-value validation transitions ------------------------------

    def test_assumed_basis_gates_same_value_validation_change_by_receipt_time(self) -> None:
        """Later warn/ok receipt with same value does not leak backward under basis='assumed'."""
        row1 = {
            "series": "demo.s",
            "event_time": "2026-11-04T00:00:00Z",
            "first_observed_time": "2026-11-05T12:00:00.000000Z",
            "available_time": "2026-11-05T12:00:00.000000Z",
            "assumed_available_time": "2026-11-05T12:00:00.000000Z",
            "published_time": None,
            "value": "42",
            "value_norm": 42.0,
            "validation": "ok",
            "backfill": False,
            "run_id": "20261105T120000Z-000000-11111111",
            "source_order": 0,
        }
        row2 = {
            "series": "demo.s",
            "event_time": "2026-11-04T00:00:00Z",
            "first_observed_time": "2026-11-06T12:00:00.000000Z",
            "available_time": "2026-11-06T12:00:00.000000Z",
            "assumed_available_time": "2026-11-04T02:00:00.000000Z",
            "published_time": None,
            "value": "42",
            "value_norm": 42.0,
            "validation": "warn",
            "backfill": True,
            "run_id": "20261106T120000Z-000000-22222222",
            "source_order": 0,
        }
        # Before row1's assumed_available_time, row2 must NOT leak backward to Nov 4 13:00
        self.assertIsNone(load.as_of([row1, row2], datetime(2026, 11, 4, 13, 0, tzinfo=UTC), basis="assumed"))
        # At Nov 5 13:00, row1 is eligible
        at_nov5 = load.as_of([row1, row2], datetime(2026, 11, 5, 13, 0, tzinfo=UTC), basis="assumed")
        self.assertIsNotNone(at_nov5)
        assert at_nov5 is not None
        self.assertEqual(at_nov5["run_id"], row1["run_id"])
        # At Nov 6 13:00, row2 becomes eligible with revises=None
        at_nov6 = load.as_of([row1, row2], datetime(2026, 11, 6, 13, 0, tzinfo=UTC), basis="assumed")
        self.assertIsNotNone(at_nov6)
        assert at_nov6 is not None
        self.assertEqual(at_nov6["run_id"], row2["run_id"])
        self.assertIsNone(at_nov6["revises"])

    # --- pull_worker cursor with cursor_overlap=0 and newer active_pending -----------------------

    def test_pull_worker_cursor_does_not_jump_past_high_water(self) -> None:
        """With cursor_overlap=0, a newer pending run never advances cursor past prev_high_water."""
        store = Store(self.root)
        reg = sources.Registry([_dummy_source()])
        hw_id = "20261106T080000Z-000000-11111111"
        store.append_run(
            "2026-11",
            {
                "run_id": hw_id,
                "trigger": landing.TRIGGER,
                "started": "2026-11-06T08:00:00.000000Z",
                "finished": "2026-11-06T08:00:01.000000Z",
                "sources": [],
            },
        )
        store.write_json(
            "status.json",
            {
                "dataset": store.dataset,
                "sources": {},
                "worker": {
                    "pending_runs": [
                        {
                            "run_id": "20261106T090000Z-000000-22222222",
                            "first_seen_at": "2026-11-06T09:05:00.000000Z",
                        }
                    ]
                },
            },
        )
        pulled_urls: list[str] = []
        empty_reply = json.dumps(
            {
                "worker": "vintagelog-worker-0.1.0",
                "now": "2026-11-06T10:00:00.000000Z",
                "runs": [],
                "unsupported": [],
                "unreadable_runs": [],
                "next_cursor": None,
                "more": False,
            }
        ).encode("utf-8")

        def _fake_get(url: str, **_k: object) -> http.FetchResult:
            pulled_urls.append(url)
            return http.FetchResult(
                url=url,
                status=200,
                body=empty_reply,
                received_at=datetime(2026, 11, 6, 10, 0, tzinfo=UTC),
            )

        with self.assertWarnsRegex(UserWarning, "cursor_overlap=0"):
            collect.pull_worker(
                store,
                reg,
                "https://worker.example",
                worker_allowed_origins=["https://worker.example"],
                collector_commit="abc",
                get=_fake_get,
                token=lambda: "a.b.c",
                now=lambda: datetime(2026, 11, 6, 10, 0, tzinfo=UTC),
                cursor_overlap=timedelta(0),
            )
        self.assertEqual(pulled_urls, [f"https://worker.example/runs?after={hw_id}"])

        older = "20261105T100000Z-000000-abcdef12"
        for requested, expected in ((older, older), ("20261106T100000Z", hw_id)):
            collect.pull_worker(
                store,
                reg,
                "https://worker.example",
                worker_allowed_origins=["https://worker.example"],
                collector_commit="abc",
                get=_fake_get,
                token=lambda: "a.b.c",
                now=lambda: datetime(2026, 11, 6, 10, 0, tzinfo=UTC),
                cursor_overlap=timedelta(0),
                worker_after=requested,
            )
            self.assertEqual(pulled_urls[-1], f"https://worker.example/runs?after={expected}")
            self.assertEqual(store.status()["worker"]["last_run_id"], hw_id)

    def test_worker_after_rejects_disabled_worker_and_invalid_dates(self) -> None:
        args = ["collect", "--config", str(REPO / "examples/quickstart.toml"), "--store", str(self.root)]
        for url, cursor in (("", "20261106T080000Z"), ("https://worker.example", "20260230T080000Z")):
            rc, _, err = _run_cli_capture([*args, "--worker", url, "--worker-after", cursor])
            self.assertNotEqual(rc, 0)
            self.assertIn("--worker-after", err)

    # --- CLI collect exits non-zero when Worker pull fails without direct recovery ---------------

    def test_cli_collect_exits_nonzero_on_unrecovered_worker_pull_failure(self) -> None:
        """collect exits 1 when Worker pull fails and --direct-if-older-h skips direct fetch."""
        qs_copy = Path(self.tmp.name) / "worker_fail_store"
        shutil.copytree(REPO / "examples/quickstart-store", qs_copy)
        with mock.patch.dict(os.environ, {
            "VINTAGELOG_WORKER_ALLOWED_ORIGINS": "https://worker.example",
            "VINTAGELOG_OIDC_REQUEST_ORIGINS": "https://runtime.example",
        }):
            rc, _out, err = _run_cli_capture(
                [
                    "collect",
                    "--config",
                    str(REPO / "examples/quickstart.toml"),
                    "--store",
                    str(qs_copy),
                    "--worker",
                    "http://not-https.example",
                    "--direct-if-older-h",
                    "100000",
                ]
            )
        self.assertEqual(rc, 1)
        self.assertIn("worker pull failed", err)
        st = Store(qs_copy).status()
        self.assertFalse(st["worker"]["last_pull_ok"])
        self.assertEqual(Store(qs_copy).verify_manifest(), [])

    # --- Mid-run OSError rollback + non-ISO extra.next_update_time -------------------------------

    def test_oserror_rolls_back_and_non_iso_next_update_time_does_not_crash(self) -> None:
        """A multi-source write error rolls back, and a malformed next-update time is ignored."""
        # Part 1: verify transaction rollback handles a multi-source OSError
        qs_copy = Path(self.tmp.name) / "midrun_oserror"
        shutil.copytree(REPO / "examples/quickstart-store", qs_copy)
        s1 = sources.load_config(REPO / "examples/quickstart.toml").registry["demo_index"]
        s2 = _dummy_source(source_id="src2", url="https://example.test/s2")
        reg = sources.Registry([s1, s2])
        # Block obs/src2 with a regular file so source 2 raises FileExistsError during commit
        (qs_copy / "obs/src2").write_text("blocker", encoding="utf-8")
        # Rebuild manifest with the blocker so pre-check passes, simulating an OS failure on src2
        Store(qs_copy).write_manifest("2026-11-06T12:00:00.000000Z", "quickstart")

        p1 = json.dumps(
            {
                "data": [
                    {
                        "event_time": "2026-11-07T00:00:00Z",
                        "reference_period": "2026-11-07",
                        "published_time": None,
                        "value": "99",
                    }
                ]
            }
        ).encode("utf-8")
        with self.assertRaises(OSError):
            collect.run(
                qs_copy,
                reg,
                sources=["demo_index", "src2"],
                backfill=False,
                trigger="manual",
                collector_commit="abc",
                fetcher=lambda u, **_k: http.FetchResult(
                    url=u,
                    status=200,
                    body=p1 if u == s1.url else b"{}",
                    received_at=datetime(2026, 11, 7, 12, 0, tzinfo=UTC),
                ),
                now=lambda: datetime(2026, 11, 7, 12, 0, tzinfo=UTC),
            )
        # Transaction rollback restored source 1 raw+obs cleanly; manifest verifies with 0 problems
        self.assertEqual(Store(qs_copy).verify_manifest(), [])
        self.assertNotIn("99", [r["value"] for r in Store(qs_copy).observations("demo_index")])

        # Part 2: daily source with non-ISO extra["next_update_time"] must not crash finalize/quality
        bad_extra_src = _dummy_source(
            source_id="daily_extra",
            cadence="daily",
            parse=lambda _b, _r: [
                {
                    "series": "demo.s",
                    "asset": "DEMO",
                    "event_time": "2026-11-05T00:00:00Z",
                    "value": "10",
                    "extra": {"next_update_time": "tomorrow"},
                }
            ],
        )
        extra_dir = Path(self.tmp.name) / "bad_next_update"
        collect.run(
            extra_dir,
            sources.Registry([bad_extra_src]),
            sources=["daily_extra"],
            backfill=False,
            trigger="manual",
            collector_commit="abc",
            fetcher=lambda u, **_k: http.FetchResult(url=u, status=200, body=b"{}", received_at=T0),
            now=lambda: T0,
        )
        self.assertEqual(Store(extra_dir).verify_manifest(), [])
        rep = quality.report(Store(extra_dir), T0, registry=sources.Registry([bad_extra_src]))
        self.assertNotIn("provider_next_update_time_of_day", rep["series"]["demo.s"])

    # --- Bounded streaming gzip verification -----------------------------------------------------

    def test_verify_manifest_rejects_gzip_bomb_with_bounded_streaming(self) -> None:
        """Gzip archive exceeding MAX_RAW_DECOMPRESSED_BYTES is rejected via streaming cap."""
        qs_copy = Path(self.tmp.name) / "gzip_bomb"
        shutil.copytree(REPO / "examples/quickstart-store", qs_copy)
        raw_file = next((qs_copy / "raw/demo_index/2026-11").glob("*.json.gz"))
        # 12 MiB of zeros compresses to ~12 KiB, exceeding the 8 MiB decompressed cap
        bomb = gzip.compress(b"\x00" * (12 * 1024 * 1024), mtime=0)
        raw_file.write_bytes(bomb)
        Store(qs_copy).write_manifest("2026-11-06T12:00:00.000000Z", "quickstart")

        problems = Store(qs_copy).verify_manifest()
        self.assertTrue(
            any("decompressed size exceeds" in p for p in problems),
            f"expected bounded decompressed size error, got: {problems}",
        )

    # --- TOML config validations -----------------------------------------------------------------

    def test_load_config_validates_dataset_quality_cadence_and_extra_fields(self) -> None:
        """load_config rejects empty dataset, nan stale, bad schedule/cadence, str extra_fields."""
        base_source = """
[[sources]]
id = "s1"
provider = "P"
url = "https://example.test/a"
terms_url = "https://example.test/t"
attribution = "P"
parser = "json_records"
[sources.parser_options]
event_time_field = "t"
[[sources.series]]
id = "s.1"
asset = "A"
unit = "u"
"""
        bad_configs = {
            "empty_dataset": 'dataset = ""\n' + base_source,
            "nan_default_stale": '[quality]\ndefault_stale_after_hours = nan\n' + base_source,
            "bad_schedule_min": '[quality]\nschedule_minutes = [2000]\n' + base_source,
            "bool_schedule_min": '[quality]\nschedule_minutes = [true]\n' + base_source,
            "bad_series_cadence": base_source + 'cadence = "bogus_cadence"\n',
            "string_extra_fields": base_source.replace(
                'event_time_field = "t"',
                'event_time_field = "t"\nextra_fields = "foo"',
            ),
        }
        for name, toml_text in bad_configs.items():
            p = Path(self.tmp.name) / f"{name}.toml"
            p.write_text(toml_text, encoding="utf-8")
            with self.assertRaises(ValueError, msg=f"expected ValueError for {name}"):
                sources.load_config(p)

    # --- CLI invalid input handling and flag conflicts -------------------------------------------

    def test_cli_handles_invalid_inputs_and_conflicting_flags_cleanly(self) -> None:
        """Invalid CLI flags/files print concise stderr error and exit 2 without tracebacks."""
        qs = str(REPO / "examples/quickstart-store")
        qs_cfg = str(REPO / "examples/quickstart.toml")
        cases = [
            [
                "asof",
                "--store",
                qs,
                "--series",
                "demo.index",
                "--start",
                "2026-11-04",
                "--end",
                "2026-11-05",
                "--daily-at",
                "25:00",
            ],
            [
                "asof",
                "--store",
                qs,
                "--series",
                "demo.index",
                "--start",
                "2026-03-29",
                "--end",
                "2026-03-29",
                "--daily-at",
                "02:30",
                "--tz",
                "Europe/Paris",
                "--nonexistent",
                "raise",
            ],
            ["collect", "--config", qs_cfg, "--store", qs, "--direct-if-older-h", "nan"],
            ["collect", "--config", qs_cfg, "--store", qs, "--direct-if-older-h", "inf"],
            ["check", "--config", str(Path(self.tmp.name) / "missing.toml"), "--store", qs],
            [
                "asof",
                "--store",
                qs,
                "--series",
                "demo.index",
                "--start",
                "2026-11-06",
                "--end",
                "2026-11-04",
                "--daily-at",
                "13:00",
            ],
            [
                "asof",
                "--store",
                qs,
                "--series",
                "demo.index",
                "--at",
                "2026-11-05T13:00:00Z",
                "--start",
                "2026-11-04",
                "--end",
                "2026-11-05",
                "--daily-at",
                "13:00",
            ],
        ]
        for argv in cases:
            rc, _out, err = _run_cli_capture(argv)
            self.assertEqual(rc, 2, f"expected exit 2 for {argv}, got {rc} (stderr={err!r})")
            self.assertIn("error:", err)
            self.assertNotIn("Traceback", err)

    # --- ingest_worker_run isolates raising request_builder --------------------------------------

    def test_ingest_worker_run_isolates_request_builder_exception(self) -> None:
        """A raising request_builder in ingest_worker_run becomes a per-source plugin error."""
        def _boom(_backfill: bool) -> sources.RequestSpec:
            raise RuntimeError("builder exploded")

        def _good_parse(_b: bytes, _r: datetime) -> list[dict[str, object]]:
            return [
                {
                    "series": "demo.g",
                    "asset": "DEMO",
                    "event_time": "2026-11-05T00:00:00Z",
                    "value": "7",
                }
            ]

        bad_src = _dummy_source(source_id="bad_src", request_builder=_boom)
        good_src = _dummy_source(
            source_id="good_src",
            url="https://example.test/good",
            series=(_dummy_series("demo.g"),),
            parse=_good_parse,
        )
        reg = sources.Registry([bad_src, good_src])
        store = Store(self.root)
        body = b"{}"
        worker_rec = {
            "schema": 2,
            "worker": "vintagelog-worker-0.1.0",
            "run_id": "20261105T120000Z-250000-abcdef12",
            "started": "2026-11-05T12:00:00.250000Z",
            "finished": "2026-11-05T12:00:01.250000Z",
            "sources": [
                {
                    "source": "bad_src",
                    "url": bad_src.url,
                    "http_status": 200,
                    "error": None,
                    "attempts": [],
                    "received_at": "2026-11-05T12:00:00.500000Z",
                    "server_date": None,
                    "content_type": "application/json",
                    "bytes": len(body),
                    "body_sha256": sha256_bytes(body),
                    "body_b64": base64.b64encode(body).decode("ascii"),
                },
                {
                    "source": "good_src",
                    "url": good_src.url,
                    "http_status": 200,
                    "error": None,
                    "attempts": [],
                    "received_at": "2026-11-05T12:00:00.500000Z",
                    "server_date": None,
                    "content_type": "application/json",
                    "bytes": len(body),
                    "body_sha256": sha256_bytes(body),
                    "body_b64": base64.b64encode(body).decode("ascii"),
                },
            ],
        }
        rec = collect.ingest_worker_run(store, reg, worker_rec, collector_commit="abc", now=T0)
        by_src = {e["source"]: e for e in rec["sources"]}
        self.assertIn("plugin: RuntimeError: builder exploded", by_src["bad_src"]["error"])
        self.assertFalse(by_src["bad_src"]["usable_ok"])
        self.assertIsNone(by_src["good_src"]["error"])
        self.assertTrue(by_src["good_src"]["usable_ok"])

    # --- Uniform LF endings in daily CSV exports -------------------------------------------------

    def test_daily_csv_export_uses_uniform_lf_line_endings(self) -> None:
        """Daily CSV exports have uniform LF line endings without mixed CRLF."""
        rc, out, _err = _run_cli_capture(
            [
                "asof",
                "--store",
                str(REPO / "examples/quickstart-store"),
                "--series",
                "demo.index",
                "--start",
                "2026-11-04",
                "--end",
                "2026-11-05",
                "--daily-at",
                "13:00",
            ]
        )
        self.assertEqual(rc, 0)
        self.assertNotIn("\r", out)
        self.assertTrue(out.startswith("# attribution: "))
        self.assertTrue(out.endswith("\n"))

    # --- Deterministic sorted dict keys in quality.report ----------------------------------------

    def test_quality_report_sorts_storage_and_matches_readme(self) -> None:
        """quality.report() bytes_by_dir keys are deterministically sorted and match README."""
        qs = REPO / "examples/quickstart-store"
        cfg = sources.load_config(REPO / "examples/quickstart.toml")
        rep = quality.report(Store(qs), T0, registry=cfg.registry)
        keys = list(rep["storage"]["bytes_by_dir"].keys())
        self.assertEqual(keys, sorted(keys))
        md = quality.to_markdown(rep)
        expected_line = (
            "Storage: 10748 bytes {'(top)': 3302, 'obs': 2969, 'quality': 2058, "
            "'raw': 260, 'revisions': 250, 'runs': 1909}."
        )
        self.assertIn(expected_line, md)
        self.assertIn(expected_line, (REPO / "README.md").read_text(encoding="utf-8"))

    # --- Lowercase 't' and comma fractional seconds in strict_eligible_at ------------------------

    def test_subsecond_regex_handles_lowercase_t_and_comma(self) -> None:
        """Lowercase 't' and comma fractional seconds are recognized without spurious +1s."""
        expected = datetime(2026, 11, 5, 12, 0, 0, 250000, tzinfo=UTC)
        samples = (
            "2026-11-05t12:00:00.250000Z",
            "2026-11-05T12:00:00,250000Z",
            "2026-11-05t12:00:00,250000z",
        )
        for ts in samples:
            self.assertTrue(has_subsecond_precision(ts), f"expected subsecond precision for {ts}")
            self.assertEqual(strict_eligible_at(ts), expected)

    # --- Parser edge cases (naive ISO, falsy pub_time, protocol-relative next) -------------------

    def test_parser_rejects_naive_iso_falsy_published_time_and_protocol_relative_next(self) -> None:
        """json_records rejects naive ISO and falsy published_time; treasury rejects //host."""
        parser = sources.make_json_records_parser(
            (_dummy_series("s.1", field="v"),),
            {"event_time_field": "t", "published_time_field": "p"},
        )
        # Naive event_time must raise ParseError
        with self.assertRaises(sources.ParseError):
            parser(json.dumps({"data": [{"t": "2026-11-05T09:00:00", "v": 1}]}).encode("utf-8"), T0)
        # Falsy non-null published_time (0 or "") must raise ParseError instead of dropping to None
        for bad_pub in (0, "", False):
            bad_doc = json.dumps({"data": [{"t": "2026-11-05T09:00:00Z", "p": bad_pub, "v": 1}]})
            with self.assertRaises(sources.ParseError):
                parser(bad_doc.encode("utf-8"), T0)
        # Protocol-relative links.next must raise ParseError
        with self.assertRaises(sources.ParseError):
            sources.treasury_next_page(
                b'{"data":[],"links":{"next":"//evil.example/v2/rates?page=2"}}',
                "https://api.fiscaldata.treasury.gov/v2/rates?page=1",
            )

    # --- API boundary checks (quality.report naive now, http.fetch HTTPS:// & attempts) -----------

    def test_api_boundary_checks_quality_and_http(self) -> None:
        """quality.report rejects naive now; http.fetch accepts HTTPS:// and attempts>=1."""
        with self.assertRaises(ValueError):
            quality.report(Store(REPO / "examples/quickstart-store"), datetime(2026, 11, 7, 12, 0))
        with self.assertRaises(ValueError):
            http.fetch("https://example.test/x", attempts=0)
        with self.assertRaises(ValueError):
            http.fetch("https://example.test/x", attempts=-1)

        class _FakeResp:
            status = 200
            headers: dict[str, str] = {}

            def __enter__(self) -> _FakeResp:
                return self

            def __exit__(self, *_args: object) -> None:
                return None

            def read(self, _n: int = -1) -> bytes:
                return b'{"ok":true}'

        res = http.fetch(
            "HTTPS://example.test/x",
            attempts=1,
            opener=lambda _req, _timeout: _FakeResp(),
            now=lambda: T0,
        )
        self.assertTrue(res.ok)

    # --- Docs Gaps #2 & #5: CLI --fold flag and missing-store warning ----------------------------

    def test_docs_gap_cli_fold_flag_and_missing_store_warning(self) -> None:
        """Docs Gaps #2 & #5: CLI supports --fold 0/1 with --tz and warns on stderr for missing --store."""
        # --fold 0 vs --fold 1 on Europe/Paris fall-back day 2026-10-25 02:30
        qs = str(REPO / "examples/quickstart-store")
        rc0, out0, _ = _run_cli_capture(
            [
                "asof",
                "--store",
                qs,
                "--series",
                "demo.index",
                "--start",
                "2026-10-25",
                "--end",
                "2026-10-25",
                "--daily-at",
                "02:30",
                "--tz",
                "Europe/Paris",
                "--fold",
                "0",
            ]
        )
        rc1, out1, _ = _run_cli_capture(
            [
                "asof",
                "--store",
                qs,
                "--series",
                "demo.index",
                "--start",
                "2026-10-25",
                "--end",
                "2026-10-25",
                "--daily-at",
                "02:30",
                "--tz",
                "Europe/Paris",
                "--fold",
                "1",
            ]
        )
        self.assertEqual(rc0, 0)
        self.assertEqual(rc1, 0)
        self.assertIn("2026-10-25T00:30:00.000000Z", out0)
        self.assertIn("2026-10-25T01:30:00.000000Z", out1)

        # Missing --store emits warning on stderr while returning exit 0
        missing = str(Path(self.tmp.name) / "does-not-exist-store")
        rc_chk, _out_chk, err_chk = _run_cli_capture(["check", "--store", missing])
        self.assertEqual(rc_chk, 0)
        self.assertIn("warning: store directory does not exist:", err_chk)

        rc_asof, out_asof, err_asof = _run_cli_capture(
            ["asof", "--store", missing, "--series", "demo.index", "--at", "2026-11-05T13:00:00Z"]
        )
        self.assertEqual(rc_asof, 0)
        self.assertEqual(json.loads(out_asof), None)
        self.assertIn("warning: store directory does not exist:", err_asof)


if __name__ == "__main__":
    unittest.main()
