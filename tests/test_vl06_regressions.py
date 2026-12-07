"""Regression tests for credential origins, resumable Worker pages and release examples."""

from __future__ import annotations

import json
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest

from vintagelog import collect, landing
from vintagelog.http import FetchResult
from vintagelog.sources import Registry, load_config

ROOT = Path(__file__).resolve().parents[1]
WORKER = "https://worker.example"
TOKEN_ORIGIN = "https://runtime.example"
FIRST = "20261106T120000Z-000000-11111111"
SECOND = "20261106T130000Z-000000-22222222"


def _no_request(*_args: object, **_kwargs: object) -> FetchResult:
    raise AssertionError("a request was attempted before validating the allowlist")


def test_oidc_request_requires_independent_allowlist() -> None:
    environ = {
        "ACTIONS_ID_TOKEN_REQUEST_URL": TOKEN_ORIGIN + "/request",
        "ACTIONS_ID_TOKEN_REQUEST_TOKEN": "synthetic",
    }
    with pytest.raises(landing.LandingError, match="oidc_request_origins"):
        landing.github_oidc_token(environ=environ, get=_no_request)
    with pytest.raises(landing.LandingError, match="not in allowed origins"):
        landing.github_oidc_token(environ=environ, allowed_token_origins=[WORKER], get=_no_request)


@pytest.mark.parametrize(
    ("worker_origins", "oidc_origins", "expected"),
    [(None, [TOKEN_ORIGIN], "worker.allowed_origins"), ([WORKER], None, "worker.oidc_request_origins")],
)
def test_missing_origin_config_blocks_collection_before_any_request(
    tmp_path: Path, worker_origins: list[str] | None, oidc_origins: list[str] | None, expected: str
) -> None:
    store = tmp_path / "store"
    with pytest.raises(landing.LandingError, match=expected):
        collect.process(
            store,
            Registry(),
            sources=[],
            backfill=False,
            trigger="manual",
            collector_commit=None,
            worker_url=WORKER,
            worker_allowed_origins=worker_origins,
            worker_oidc_request_origins=oidc_origins,
            worker_get=_no_request,
            fetcher=_no_request,
            environ={},
        )
    assert not store.exists()


def test_pull_creates_no_request_without_worker_allowlist() -> None:
    with pytest.raises(landing.LandingError, match="worker.allowed_origins"):
        landing.pull(WORKER, "a.b.c", None, get=_no_request)


def test_worker_pull_continues_across_unreadable_and_empty_pages() -> None:
    pages = [
        {"runs": [], "unreadable_runs": [FIRST], "next_cursor": FIRST, "continuation": "kv+/=", "more": True},
        {"runs": [], "next_cursor": FIRST, "continuation": "empty-page", "more": True},
        {"runs": [{"run_id": SECOND}], "next_cursor": SECOND, "more": False},
    ]
    queries = []

    def get(url: str, **_kwargs: object) -> FetchResult:
        queries.append(parse_qs(urlsplit(url).query))
        return FetchResult(url=url, status=200, body=json.dumps(pages.pop(0)).encode())

    unreadable: list[str] = []
    unsupported: list[dict] = []
    runs, _ = landing.pull(
        WORKER, "a.b.c", None, get=get, allowed_origins=[WORKER],
        unreadable_out=unreadable, unsupported_out=unsupported,
    )
    assert queries == [
        {},
        {"after": [FIRST], "continuation": ["kv+/="]},
        {"after": [FIRST], "continuation": ["empty-page"]},
    ]
    assert unreadable == [FIRST]
    assert unsupported == []
    assert runs == [{"run_id": SECOND}]


def test_default_and_opt_in_examples_have_separate_provider_scopes() -> None:
    default = load_config(ROOT / "examples/vintagelog.toml")
    assert default.registry.ids() == ["treasury_avg_rates"]
    assert default.worker.allowed_origins
    assert default.worker.oidc_request_origins
    private = load_config(ROOT / "examples/alternative-private.toml")
    assert private.registry.ids() == ["altme_fng"]
    assert "alternative.me" in private.registry["altme_fng"].attribution


def test_workflow_scopes_git_headers_to_remote_commands() -> None:
    workflow = (ROOT / "examples/collect.yml").read_text(encoding="utf-8")
    assert "git config http." not in workflow
    assert "unset READ_TOKEN" in workflow
    assert "unset PUSH_TOKEN" in workflow
    assert workflow.count("--config-env=http.https://github.com/.extraheader=GIT_READ_AUTH") == 2
    assert workflow.count("--config-env=http.https://github.com/.extraheader=GIT_PUSH_AUTH push") == 1
    assert "VINTAGELOG_WORKER_ALLOWED_ORIGINS: " in workflow
    assert "VINTAGELOG_OIDC_REQUEST_ORIGINS: " in workflow


def test_ci_asserts_quickstart_on_checkout_and_wheel() -> None:
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "python tests/test_quickstart_cli.py vintagelog" in ci
    assert "python tests/test_quickstart_cli.py /tmp/wheel-smoke/bin/vintagelog" in ci
