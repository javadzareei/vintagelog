"""Per-source deadlines and the Worker's report of stored keys that are not run ids."""

from __future__ import annotations

import json
import shutil
import subprocess
import tempfile
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest import mock

from tests.fixtures import Clock, make_test_registry
from vintagelog import collect
from vintagelog.http import FetchResult
from vintagelog.sources import Series, Source, load_config
from vintagelog.store import Store

T0 = datetime(2026, 12, 17, 12, 0, tzinfo=UTC)
WORKER = "https://vintagelog-worker.example.workers.dev"
RUN_ID = "20261217T120000Z-000000-00000000"


def _source(**kw: Any) -> Source:
    pending = ["https://api.example.test/data?page=2", "https://api.example.test/data?page=3"]

    def next_page(_body: bytes, _cur: str) -> tuple[str | None, dict[str, Any] | None]:
        return (pending.pop(0) if pending else None), None

    return Source(
        id="paged",
        provider="Example",
        url="https://api.example.test/data?page=1",
        terms_url="https://api.example.test/terms",
        attribution="Example",
        series=(Series("ex.val", "EX", "u", "u"),),
        parse=lambda _b, _t: [],
        max_pages=5,
        next_page=next_page,
        **kw,
    )


class SourceDeadlineTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp()
        self.store = Store(Path(self.tmp) / "store")
        subprocess.run(["git", "init", "-q", str(self.store.root)], check=False)

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_default_is_ten_minutes_and_bad_values_are_refused(self) -> None:
        self.assertEqual(_source().deadline, timedelta(minutes=10))
        self.assertIsNone(_source(deadline=None).deadline)
        for bad in (timedelta(0), timedelta(seconds=-1), 30):
            with self.assertRaises(ValueError, msg=repr(bad)):
                _source(deadline=bad)

    def test_toml_deadline_s(self) -> None:
        def write(extra: str) -> Path:
            path = Path(self.tmp) / "cfg.toml"
            path.write_text(
                f"""
dataset = "test"
[[sources]]
id = "fng"
provider = "Test"
url = "https://example.test/data"
terms_url = "https://example.test/terms"
attribution = "Test"
parser = "altme_fng"
{extra}
[[sources.series]]
id = "altme.fng"
asset = "market:crypto"
unit = "index_0_100"
""",
                encoding="utf-8",
            )
            return path

        cfg = load_config(write("deadline_s = 90"))
        self.assertEqual(cfg.registry["fng"].deadline, timedelta(seconds=90))
        self.assertEqual(load_config(write("")).registry["fng"].deadline, timedelta(minutes=10))
        for bad in ("deadline_s = 0", "deadline_s = -5", 'deadline_s = "90"', "deadline_s = inf"):
            with self.assertRaises(ValueError, msg=bad):
                load_config(write(bad))

    def test_a_page_that_would_start_after_the_deadline_is_not_fetched(self) -> None:
        ticks = iter([0.0, 1.0, 50.0, 70.0])
        fetched: list[str] = []

        def fetcher(url: str, **_kw: Any) -> FetchResult:
            fetched.append(url)
            return FetchResult(url=url, status=200, body=b"{}", received_at=T0)

        entry = collect.collect_source(
            self.store,
            _source(deadline=timedelta(seconds=60)),
            run_id=RUN_ID,
            backfill=False,
            fetcher=fetcher,
            collector_commit=None,
            clock=lambda: next(ticks),
        )
        self.assertEqual(len(fetched), 2)
        self.assertEqual(entry["error"], "page 3: source deadline of 60s reached")
        self.assertFalse(entry.get("usable_ok"))

    def test_the_built_in_fetcher_gets_the_time_left(self) -> None:
        ticks = iter([0.0, 15.0])
        calls: list[dict[str, Any]] = []

        def spy(url: str, **kw: Any) -> FetchResult:
            calls.append(kw)
            return FetchResult(url=url, status=500, error="HTTP 500")

        with mock.patch.object(collect, "fetch", spy):
            collect.collect_source(
                self.store,
                _source(deadline=timedelta(seconds=60)),
                run_id=RUN_ID,
                backfill=False,
                fetcher=spy,
                collector_commit=None,
                clock=lambda: next(ticks),
            )
        self.assertEqual(calls[0]["deadline_s"], 45.0)

    def test_a_custom_fetcher_is_called_without_deadline_s(self) -> None:
        calls: list[dict[str, Any]] = []

        def custom(url: str, *, headers: dict[str, str] | None = None) -> FetchResult:
            calls.append({"headers": headers})
            return FetchResult(url=url, status=500, error="HTTP 500")

        entry = collect.collect_source(
            self.store,
            _source(),
            run_id=RUN_ID,
            backfill=False,
            fetcher=custom,
            collector_commit=None,
        )
        self.assertEqual(len(calls), 1)
        self.assertEqual(entry["error"], "HTTP 500")


class WorkerInvalidKeysTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp()
        self.store = Store(Path(self.tmp) / "store")
        subprocess.run(["git", "init", "-q", str(self.store.root)], check=False)
        self.registry = make_test_registry()

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _pull(self, doc: dict[str, Any]) -> None:
        body = json.dumps({"worker": "v", "runs": [], "unreadable_runs": [], "more": False, **doc}).encode()
        collect.pull_worker(
            self.store,
            self.registry,
            WORKER,
            worker_allowed_origins=[WORKER],
            collector_commit="abc",
            get=lambda url, **kw: FetchResult(url=url, status=200, body=body),
            token=lambda: "h.p.s",
            now=Clock(T0),
        )

    def test_status_lists_keys_the_worker_could_not_read_as_runs(self) -> None:
        self._pull({"invalid_keys": ["run/x", "run/" + "y" * 600, "run/x"]})
        keys = self.store.status()["worker"]["invalid_keys"]
        self.assertEqual(keys[0], "run/x")
        self.assertEqual(len(keys), 2)
        self.assertEqual(len(keys[1]), 512)

        self._pull({})
        self.assertNotIn("invalid_keys", self.store.status()["worker"])

    def test_a_malformed_list_fails_the_pull(self) -> None:
        self._pull({"invalid_keys": "run/x"})
        worker = self.store.status()["worker"]
        self.assertFalse(worker["last_pull_ok"])
        self.assertEqual(worker["last_pull_error"], "worker: unexpected reply")
        self.assertNotIn("invalid_keys", worker)


if __name__ == "__main__":
    unittest.main()
