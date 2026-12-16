"""Tests for the Cloudflare Worker OIDC hand-off, replay parity, and direct fallback."""

from __future__ import annotations

import base64
import json
import re
import tempfile
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from tests.fixtures import Clock, FakeFetcher, fng_body, make_test_registry, snapshot_metrics_body
from vintagelog import collect, landing
from vintagelog.http import FetchResult
from vintagelog.sources import Registry, load_config
from vintagelog.store import Store, sha256_bytes

REPO = Path(__file__).resolve().parents[1]
T0 = datetime(2026, 11, 6, 0, 0, 2, tzinfo=UTC)
WORKER = "https://vintagelog-worker.example.workers.dev"
H3 = timedelta(hours=3)


def _iso(t: datetime) -> str:
    return t.isoformat(timespec="microseconds").replace("+00:00", "Z")


def worker_source(
    registry: Registry,
    sid: str,
    status: int,
    body: bytes | None,
    received: datetime,
) -> dict[str, Any]:
    ok = status == 200 and body is not None
    return {
        "source": sid,
        "url": registry[sid].url,
        "http_status": status,
        "error": None if ok else f"HTTP {status}",
        "attempts": [
            {"at": _iso(received), "status": status, "error": None if ok else f"HTTP {status}", "waited_s": 0}
        ],
        "received_at": _iso(received) if ok else None,
        "server_date": _iso(received) if ok else None,
        "content_type": "application/json" if ok else None,
        "bytes": len(body) if ok and body else None,
        "body_sha256": sha256_bytes(body) if ok and body else None,
        "body_b64": base64.b64encode(body).decode() if ok and body else None,
    }


def worker_run(
    registry: Registry,
    started: datetime,
    answers: dict[str, tuple[int, bytes | None]],
) -> dict[str, Any]:
    return {
        "schema": 2,
        "worker": "vintagelog-worker-0.1.0",
        "run_id": started.strftime("%Y%m%dT%H%M%SZ"),
        "cron": "0 0,12 * * *",
        "scheduled_time": _iso(started.replace(second=0)),
        "started": _iso(started),
        "finished": _iso(started + timedelta(seconds=2)),
        "sources": [
            worker_source(registry, sid, st, body, started + timedelta(seconds=1))
            for sid, (st, body) in answers.items()
        ],
    }


class FakeWorker:
    """In-memory GET /runs endpoint matching worker/worker.js pagination."""

    def __init__(self, runs: list[dict[str, Any]], status: int = 200, page: int = 100) -> None:
        self.runs = runs
        self.status = status
        self.page = page
        self.urls: list[str] = []
        self.headers: list[dict[str, str]] = []

    def __call__(
        self,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        attempts: int = 5,
    ) -> FetchResult:
        del attempts
        self.urls.append(url)
        self.headers.append(dict(headers or {}))
        if self.status != 200:
            return FetchResult(url=url, status=self.status, error=f"HTTP {self.status}")
        m = re.search(r"after=([^&]+)", url)
        after = m.group(1) if m else ""
        later = sorted((r for r in self.runs if r["run_id"] > after), key=lambda r: r["run_id"])
        body = json.dumps(
            {"worker": "vintagelog-worker-0.1.0", "runs": later[: self.page], "more": len(later) > self.page}
        )
        return FetchResult(url=url, status=200, body=body.encode())


def answers(
    fng: tuple[int, bytes | None],
    metrics: tuple[int, bytes | None],
) -> dict[str, tuple[int, bytes | None]]:
    return {"altme_fng": fng, "demo_metrics": metrics}


class WorkerPathTest(unittest.TestCase):
    """Ported reference Worker-landing tests (14-22 of 22)."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name) / "a"
        self.clock = Clock(T0 + timedelta(minutes=12))
        self.registry = make_test_registry()
        self.fng = fng_body(T0, [40, 38])
        self.metrics = snapshot_metrics_body("2026-11-06T00:00:00.000Z")

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def direct_answers(
        self,
        fng: tuple[int, bytes | None] | None = None,
        metrics: tuple[int, bytes | None] | None = None,
    ) -> FakeFetcher:
        return FakeFetcher(
            self.clock,
            {
                self.registry["altme_fng"].url: fng or (200, self.fng),
                self.registry["demo_metrics"].url: metrics or (200, self.metrics),
            },
        )

    def process(
        self,
        worker: FakeWorker | None,
        fetcher: FakeFetcher,
        root: Path | None = None,
        url: str = WORKER,
        environ: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        return collect.process(
            root or self.root,
            self.registry,
            sources=["altme_fng", "demo_metrics"],
            backfill=False,
            trigger="schedule",
            collector_commit="abc",
            worker_url=url if worker else None,
            worker_allowed_origins=[WORKER],
            direct_if_older=H3,
            fetcher=fetcher,
            worker_get=worker or FakeWorker([]),
            oidc_token=lambda: "h.p.s",
            now=self.clock,
            environ=environ if environ is not None else {"GITHUB_ACTIONS": "true"},
        )

    def test_worker_js_reads_config_from_env_and_matches_example_audience(self) -> None:
        js = (REPO / "worker/worker.js").read_text(encoding="utf-8")
        cfg = load_config(REPO / "examples/vintagelog.toml")
        for env_var in (
            "VINTAGELOG_KV",
            "VINTAGELOG_SOURCES",
            "VINTAGELOG_ALLOWED_ORIGINS",
            "OIDC_REPOSITORY",
            "OIDC_REPOSITORY_OWNER_ID",
            "OIDC_WORKFLOW_REFS",
            "OIDC_AUDIENCE",
            "USER_AGENT",
        ):
            self.assertIn(env_var, js)
        self.assertIn(f'const DEFAULT_OIDC_AUDIENCE = "{landing.DEFAULT_AUDIENCE}";', js)
        self.assertEqual(cfg.worker.audience, landing.DEFAULT_AUDIENCE)
        workflow = (REPO / "examples/collect.yml").read_text(encoding="utf-8")
        self.assertIn("vintagelog-data", workflow)

    def test_worker_clock_skew_is_bounded_per_source(self) -> None:
        rec = worker_run(self.registry, T0, answers((200, self.fng), (200, self.metrics)))
        now = T0 + timedelta(seconds=1)
        rec["sources"][0]["received_at"] = _iso(now + timedelta(seconds=5))
        rec["sources"][1]["received_at"] = _iso(now + H3)
        store = Store(self.root)
        run = collect.ingest_worker_run(store, self.registry, rec, collector_commit=None, now=now)
        first, second = run["sources"]
        self.assertIsNone(first["error"])
        self.assertEqual(second["error"], "worker: received_at is in the future")
        self.assertEqual({row["available_time"] for row in store.observations()}, {first["received_at"]})

    def test_a_worker_run_gives_the_same_rows_as_a_direct_fetch(self) -> None:
        rec = worker_run(self.registry, T0, answers((200, self.fng), (200, self.metrics)))
        fetcher = self.direct_answers()
        out = self.process(FakeWorker([rec]), fetcher)
        self.assertEqual(fetcher.calls, [], "both sources are fresh: nothing fetched here")
        self.assertIsNone(out["direct"])
        [stored] = out["worker_runs"]
        self.assertEqual(stored["trigger"], "cloudflare-cron")
        self.assertEqual(stored["runner"], "cloudflare-worker vintagelog-worker-0.1.0")
        self.assertEqual(stored["processed_at"], _iso(self.clock()))

        rows = sorted(Store(self.root).observations(), key=lambda r: (r["series"], r["event_time"]))
        self.assertTrue(rows)
        received = _iso(T0 + timedelta(seconds=1))
        self.assertEqual({r["first_observed_time"] for r in rows}, {received})
        self.assertEqual({r["available_time"] for r in rows}, {received})

        other = Path(self.tmp.name) / "b"
        direct_clock = Clock(T0 + timedelta(seconds=1))
        collect.run(
            other,
            self.registry,
            sources=["altme_fng", "demo_metrics"],
            backfill=False,
            trigger="schedule",
            collector_commit="abc",
            fetcher=FakeFetcher(
                direct_clock,
                {
                    self.registry["altme_fng"].url: (200, self.fng),
                    self.registry["demo_metrics"].url: (200, self.metrics),
                },
            ),
            now=direct_clock,
        )
        direct = sorted(Store(other).observations(), key=lambda r: (r["series"], r["event_time"]))

        def strip(r: dict[str, Any]) -> dict[str, Any]:
            return {k: v for k, v in r.items() if k not in ("run_id", "raw")}

        self.assertEqual([strip(r) for r in rows], [strip(r) for r in direct])
        self.assertEqual([r["raw"]["sha256"] for r in rows], [r["raw"]["sha256"] for r in direct])
        st = Store(self.root).status()
        self.assertEqual(st["worker"]["last_run_id"], rec["run_id"])
        self.assertTrue(st["worker"]["last_pull_ok"])
        self.assertEqual(st["sources"]["demo_metrics"]["last_ok_by"], "worker")
        self.assertEqual(Store(self.root).verify_manifest(), [])

    def test_a_source_the_worker_could_not_get_is_fetched_here(self) -> None:
        # 5xx/transport errors from Worker may fall back to direct fetch
        rec_503 = worker_run(self.registry, T0, answers((200, self.fng), (503, None)))
        fetcher_503 = self.direct_answers()
        out_503 = self.process(FakeWorker([rec_503]), fetcher_503)
        self.assertEqual(fetcher_503.calls, [self.registry["demo_metrics"].url])
        self.assertEqual([e["source"] for e in out_503["direct"]["sources"]], ["demo_metrics"])
        st = Store(self.root).status()["sources"]["demo_metrics"]
        self.assertEqual(st["last_ok_by"], "github-actions")
        self.assertEqual(st["consecutive_failures"], 0)

        # HTTP 451 / 403 refusals from Worker are terminal for that source in that run (no direct fallback)
        refusal_root = Path(self.tmp.name) / "refusal"
        rec_451 = worker_run(self.registry, T0, answers((200, self.fng), (451, None)))
        fetcher_451 = self.direct_answers()
        out_451 = self.process(FakeWorker([rec_451]), fetcher_451, root=refusal_root)
        self.assertEqual(fetcher_451.calls, [])
        self.assertIsNone(out_451["direct"])
        st_451 = Store(refusal_root).status()["sources"]["demo_metrics"]
        self.assertEqual(st_451["consecutive_failures"], 1)
        self.assertEqual(st_451["last_error"]["http_status"], 451)
        self.assertEqual(st_451["last_error"]["error"], "HTTP 451")

    def test_a_failed_pull_is_reported_and_everything_is_fetched_here(self) -> None:
        fetcher = self.direct_answers()
        self.process(FakeWorker([], status=401), fetcher)
        self.assertEqual(len(fetcher.calls), 2)
        w = Store(self.root).status()["worker"]
        self.assertFalse(w["last_pull_ok"])
        self.assertEqual(w["last_pull_error"], "worker: HTTP 401")
        self.assertEqual(w["consecutive_failures"], 1)
        rep = json.loads((self.root / "quality/latest.json").read_text())
        self.assertFalse(rep["worker"]["last_pull_ok"])

    def test_the_cursor_and_no_run_stored_twice(self) -> None:
        a = worker_run(self.registry, T0, answers((200, self.fng), (200, self.metrics)))
        b = worker_run(
            self.registry,
            T0 + timedelta(hours=12),
            answers((200, self.fng), (200, snapshot_metrics_body("2026-11-06T12:00:00.000Z"))),
        )
        self.process(FakeWorker([a]), self.direct_answers())
        self.clock.t = T0 + timedelta(hours=12, minutes=12)
        worker = FakeWorker([a, b], page=1)
        out = self.process(worker, self.direct_answers())
        expected_after = (T0 - collect.DEFAULT_CURSOR_OVERLAP).strftime("%Y%m%dT%H%M%SZ")
        self.assertIn(f"after={expected_after}", worker.urls[0])
        self.assertEqual(worker.headers[0], {"Authorization": "Bearer h.p.s"})
        self.assertEqual([r["run_id"] for r in out["worker_runs"]], [b["run_id"]])
        ids = [r["run_id"] for r in Store(self.root).runs()]
        self.assertEqual(ids, [a["run_id"], b["run_id"]])

    def test_pages_are_followed(self) -> None:
        runs = [
            worker_run(
                self.registry,
                T0 + timedelta(hours=12 * i),
                answers((200, self.fng), (200, self.metrics)),
            )
            for i in range(3)
        ]
        got, version = landing.pull(
            WORKER, "h.p.s", None, get=FakeWorker(runs, page=1), allowed_origins=[WORKER]
        )
        self.assertEqual([r["run_id"] for r in got], [r["run_id"] for r in runs])
        self.assertEqual(version, "vintagelog-worker-0.1.0")

    def test_a_changed_body_or_url_is_an_error_not_data(self) -> None:
        rec = worker_run(self.registry, T0, answers((200, self.fng), (200, self.metrics)))
        rec["sources"][0]["body_b64"] = base64.b64encode(fng_body(T0, [99])).decode()
        rec["sources"][1]["url"] = "https://example.com/other"
        out = self.process(FakeWorker([rec]), self.direct_answers())
        errors = [e["error"] for e in out["worker_runs"][0]["sources"]]
        self.assertEqual(
            errors,
            ["worker: body missing or SHA-256 mismatch", "worker: URL differs from configured source"],
        )
        self.assertEqual([e["source"] for e in out["direct"]["sources"]], ["altme_fng", "demo_metrics"])
        self.assertNotIn("99", [r["value"] for r in Store(self.root).observations()])

    def test_the_worker_address_must_be_plain_https(self) -> None:
        for bad in (
            "http://x.workers.dev",
            "https://u:p@x.workers.dev",
            "https://x.workers.dev?k=1",
            "https://x.workers.dev:8443",
        ):
            with self.assertRaises(landing.LandingError, msg=bad):
                landing.worker_base(bad)
        self.assertEqual(landing.worker_base(WORKER + "/", allowed_origins=[WORKER]), WORKER)

    def test_oidc_token_request(self) -> None:
        seen: dict[str, Any] = {}

        def get(url: str, *, headers: dict[str, str] | None = None, attempts: int = 5) -> FetchResult:
            del attempts
            seen["url"], seen["headers"] = url, headers
            return FetchResult(url=url, status=200, body=b'{"value": "a.b.c"}')

        env = {
            "VINTAGELOG_OIDC_REQUEST_ORIGINS": "https://runtime.example",
            "ACTIONS_ID_TOKEN_REQUEST_URL": "https://runtime.example/token?api-version=2.0",
            "ACTIONS_ID_TOKEN_REQUEST_TOKEN": "req",
            "GITHUB_REPOSITORY": "example-org/example-repo",
        }
        tok = landing.github_oidc_token(
            audience="custom-aud",
            repository="example-org/example-repo",
            environ=env,
            get=get,
        )
        self.assertEqual(tok, "a.b.c")
        self.assertEqual(seen["url"], "https://runtime.example/token?api-version=2.0&audience=custom-aud")
        self.assertEqual(seen["headers"], {"Authorization": "bearer req"})

        with self.assertRaises(landing.LandingError):
            landing.github_oidc_token(environ={}, get=get)

        with self.assertRaises(landing.LandingError):
            landing.github_oidc_token(
                audience="custom-aud",
                repository="other-org/other-repo",
                environ=env,
                get=get,
            )


if __name__ == "__main__":
    unittest.main()
