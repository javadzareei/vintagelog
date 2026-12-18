"""Run the retry cases shared with the Worker against ``vintagelog.http.fetch``."""

from __future__ import annotations

import json
import urllib.error
from datetime import UTC, datetime, timedelta
from email.message import Message
from pathlib import Path
from typing import Any

import pytest

from vintagelog import http

VECTORS = json.loads(
    (Path(__file__).resolve().parents[1] / "worker" / "fetch-policy-vectors.json").read_text(encoding="utf-8")
)


class _Resp:
    def __init__(self) -> None:
        self.status = 200
        self.headers = Message()

    def __enter__(self) -> _Resp:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def read(self, n: int) -> bytes:
        return b"{}"[:n]


@pytest.mark.parametrize("case", VECTORS["cases"], ids=lambda c: c["name"])
def test_shared_fetch_policy(case: dict[str, Any], monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(http.random, "uniform", lambda a, b: 0.0)
    clock = [datetime(2026, 1, 2, tzinfo=UTC)]
    responses = iter(case["responses"])
    sleeps: list[float] = []

    def opener(req: Any, timeout: float) -> Any:
        assert timeout > 0
        answer = next(responses)
        if answer.get("network_error"):
            raise urllib.error.URLError("connection reset")
        if answer["status"] == 200:
            return _Resp()
        headers = Message()
        if "retry_after" in answer:
            headers["Retry-After"] = answer["retry_after"]
        raise urllib.error.HTTPError(req.full_url, answer["status"], "", headers, None)

    def sleep(seconds: float) -> None:
        sleeps.append(seconds)
        clock[0] += timedelta(seconds=seconds)

    res = http.fetch(
        "https://example.invalid/x",
        opener=opener,
        sleep=sleep,
        now=lambda: clock[0],
        deadline_s=case.get("deadline_s"),
    )
    expect = case["expect"]
    assert res.ok is expect["ok"]
    assert [a.status for a in res.attempts] == expect["statuses"]
    assert sleeps == expect["sleeps_s"]
    if "error" in expect:
        assert res.error == expect["error"]


@pytest.mark.parametrize("kwargs", [{"max_wait_s": -1}, {"max_wait_s": float("inf")}, {"deadline_s": 0}])
def test_fetch_rejects_bad_limits(kwargs: dict[str, float]) -> None:
    with pytest.raises(ValueError):
        http.fetch("https://example.invalid/x", **kwargs)  # type: ignore[arg-type]


def test_deadline_cuts_the_attempt_timeout() -> None:
    timeouts: list[float] = []

    def opener(req: Any, timeout: float) -> Any:
        timeouts.append(timeout)
        raise urllib.error.URLError("down")

    clock = [datetime(2026, 1, 2, tzinfo=UTC)]

    def sleep(seconds: float) -> None:
        clock[0] += timedelta(seconds=seconds)

    http.fetch(
        "https://example.invalid/x",
        opener=opener,
        sleep=sleep,
        now=lambda: clock[0],
        deadline_s=5,
        timeout=20,
    )
    assert timeouts[0] == 5
