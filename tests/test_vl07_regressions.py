"""Regression tests for VL-07 (AG-VL-4 final-review findings)."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path

import pytest

from vintagelog import collect, http, landing, load, quality, sources
from vintagelog.store import Store

REPO = Path(__file__).resolve().parents[1]
EXAMPLES = REPO / "examples"


def _make_fetcher(payloads: dict[str, bytes], received_at: datetime):
    def _fetch(url: str, **_kwargs: object) -> http.FetchResult:
        for prefix, body in payloads.items():
            if url.startswith(prefix):
                return http.FetchResult(
                    url=url,
                    status=200,
                    body=body,
                    received_at=received_at,
                    content_type="application/json",
                )
        raise AssertionError(f"unexpected URL: {url}")

    return _fetch


def test_assumed_treasury_monthly_confirmation_receipt_no_lookahead(tmp_path: Path) -> None:
    """1.1 (Treasury): later confirmation receipt never backdates live data under basis='assumed'."""
    cfg = sources.load_config(EXAMPLES / "vintagelog.toml")
    store_root = tmp_path / "store"
    treasury_url = cfg.registry["treasury_avg_rates"].url

    t_run1 = datetime(2026, 11, 15, 12, 0, tzinfo=UTC)
    payload_run1 = json.dumps(
        {
            "data": [
                {
                    "record_date": "2026-10-31",
                    "security_desc": "Treasury Bills",
                    "avg_interest_rate_amt": "4.250",
                }
            ]
        }
    ).encode("utf-8")
    collect.run(
        store_root,
        cfg.registry,
        sources=["treasury_avg_rates"],
        backfill=False,
        trigger="schedule",
        collector_commit="test",
        fetcher=_make_fetcher({treasury_url: payload_run1}, t_run1),
        now=lambda: t_run1,
        dataset=cfg.dataset,
    )

    before_cutoff = datetime(2026, 11, 10, 12, 0, tzinfo=UTC)
    after_cutoff = datetime(2026, 11, 16, 12, 0, tzinfo=UTC)
    before_day = date(2026, 11, 10)
    after_day = date(2026, 11, 16)
    noon = time(12, 0, tzinfo=UTC)

    store = Store(store_root)
    rows_before = load.rows(store, "ust.avg_rate.bills")
    for basis in ("observed", "assumed"):
        assert load.as_of(rows_before, before_cutoff, basis=basis) is None
        assert load.vintage_as_of(rows_before, before_cutoff, basis=basis) == []
        d_before = load.daily(rows_before, before_day, before_day, noon, basis=basis)
        assert d_before[0]["value_norm"] is None
        assert d_before[0]["known_from"] is None

        live_row = load.as_of(rows_before, after_cutoff, basis=basis)
        assert live_row is not None
        assert live_row["value"] == "4.250"
        assert live_row["backfill"] is False

    # Run 2 arrives a month later with a newer period plus the unchanged 2026-10-31 row.
    t_run2 = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)
    payload_run2 = json.dumps(
        {
            "data": [
                {
                    "record_date": "2026-11-30",
                    "security_desc": "Treasury Bills",
                    "avg_interest_rate_amt": "4.100",
                },
                {
                    "record_date": "2026-10-31",
                    "security_desc": "Treasury Bills",
                    "avg_interest_rate_amt": "4.250",
                },
            ]
        }
    ).encode("utf-8")
    collect.run(
        store_root,
        cfg.registry,
        sources=["treasury_avg_rates"],
        backfill=False,
        trigger="schedule",
        collector_commit="test",
        fetcher=_make_fetcher({treasury_url: payload_run2}, t_run2),
        now=lambda: t_run2,
        dataset=cfg.dataset,
    )

    # Also test an explicit --backfill run repeating the same 2026-10-31 observation.
    t_run3 = datetime(2026, 12, 15, 12, 0, tzinfo=UTC)
    collect.run(
        store_root,
        cfg.registry,
        sources=["treasury_avg_rates"],
        backfill=True,
        trigger="manual",
        collector_commit="test",
        fetcher=_make_fetcher({treasury_url: payload_run1}, t_run3),
        now=lambda: t_run3,
        dataset=cfg.dataset,
    )

    rows_after = load.rows(store, "ust.avg_rate.bills")
    oct_rows = [r for r in rows_after if r["event_time"] == "2026-10-31T00:00:00Z"]
    assert len(oct_rows) == 3
    assert any(r["backfill"] is True for r in oct_rows)

    for basis in ("observed", "assumed"):
        assert load.as_of(rows_after, before_cutoff, basis=basis) is None
        assert load.vintage_as_of(rows_after, before_cutoff, basis=basis) == []
        d_before = load.daily(rows_after, before_day, before_day, noon, basis=basis)
        assert d_before[0]["value_norm"] is None
        assert d_before[0]["known_from"] is None

        live_row = load.as_of(rows_after, after_cutoff, basis=basis)
        assert live_row is not None
        assert live_row["value"] == "4.250"
        assert live_row["backfill"] is False
        assert live_row["first_observed_time"] == "2026-11-15T12:00:00.000000Z"

        hist = load.vintage_as_of(rows_after, after_cutoff, basis=basis)
        assert len(hist) == 1
        assert hist[0]["value"] == "4.250"
        assert hist[0]["backfill"] is False

        d_after = load.daily(rows_after, after_day, after_day, noon, basis=basis)
        assert d_after[0]["value_norm"] == pytest.approx(0.0425)
        assert d_after[0]["backfill"] is False
        assert d_after[0]["known_from"] == "2026-11-15T12:00:00.000000Z"


def test_assumed_daily_confirmation_receipt_no_lookahead(tmp_path: Path) -> None:
    """1.1 (Daily): Day-2 poll never backdates Day-1 live observation under basis='assumed'."""
    cfg = sources.load_config(EXAMPLES / "quickstart.toml")
    store_root = tmp_path / "store"
    demo_url = cfg.registry["demo_index"].url

    t_day1 = datetime(2026, 11, 5, 12, 0, tzinfo=UTC)
    payload_day1 = json.dumps(
        {"data": [{"event_time": "2026-11-05T00:00:00Z", "value": "42"}]}
    ).encode("utf-8")
    collect.run(
        store_root,
        cfg.registry,
        sources=["demo_index"],
        backfill=False,
        trigger="schedule",
        collector_commit="test",
        fetcher=_make_fetcher({demo_url: payload_day1}, t_day1),
        now=lambda: t_day1,
        dataset=cfg.dataset,
    )

    t_day2 = datetime(2026, 11, 6, 12, 0, tzinfo=UTC)
    payload_day2 = json.dumps(
        {
            "data": [
                {"event_time": "2026-11-06T00:00:00Z", "value": "50"},
                {"event_time": "2026-11-05T00:00:00Z", "value": "42"},
            ]
        }
    ).encode("utf-8")
    collect.run(
        store_root,
        cfg.registry,
        sources=["demo_index"],
        backfill=False,
        trigger="schedule",
        collector_commit="test",
        fetcher=_make_fetcher({demo_url: payload_day2}, t_day2),
        now=lambda: t_day2,
        dataset=cfg.dataset,
    )

    rows = load.rows(Store(store_root), "demo.index")
    t_early = datetime(2026, 11, 5, 6, 0, tzinfo=UTC)
    d_day1 = date(2026, 11, 5)
    t_six = time(6, 0, tzinfo=UTC)
    t_noon = time(12, 0, tzinfo=UTC)

    for basis in ("observed", "assumed"):
        assert load.as_of(rows, t_early, basis=basis) is None
        assert load.vintage_as_of(rows, t_early, basis=basis) == []
        daily_early = load.daily(rows, d_day1, d_day1, t_six, basis=basis)
        assert daily_early[0]["value_norm"] is None
        assert daily_early[0]["known_from"] is None

        at_live = load.as_of(rows, t_day1, basis=basis)
        assert at_live is not None
        assert at_live["value"] == "42"
        assert at_live["backfill"] is False
        assert load.vintage_as_of(rows, t_day1, basis=basis) == [at_live]

        daily_live = load.daily(rows, d_day1, d_day1, t_noon, basis=basis)
        assert daily_live[0]["value_norm"] == 42.0
        assert daily_live[0]["backfill"] is False
        assert daily_live[0]["known_from"] == "2026-11-05T12:00:00.000000Z"


def test_assumed_revision_legacy_guard_respects_first_receipt_floor() -> None:
    """1.1 (Revision): precise receipt clears legacy +1s guard without undercutting assumed floor."""
    initial = {
        "event_time": "2026-11-05T00:00:00Z",
        "first_observed_time": "2026-11-05T12:00:00.000000Z",
        "available_time": "2026-11-05T12:00:00.000000Z",
        "assumed_available_time": "2026-11-05T12:00:00.000000Z",
        "value": "40",
        "value_norm": 40.0,
        "validation": "ok",
        "backfill": False,
    }
    rev_legacy = {
        "event_time": "2026-11-05T00:00:00Z",
        "first_observed_time": "2026-11-06T12:00:00Z",
        "available_time": "2026-11-06T12:00:00Z",
        "assumed_available_time": "2026-11-06T12:00:00.700000Z",
        "value": "45",
        "value_norm": 45.0,
        "validation": "ok",
        "backfill": False,
    }
    rev_precise_confirm = {
        "event_time": "2026-11-05T00:00:00Z",
        "first_observed_time": "2026-11-06T12:00:00.250000Z",
        "available_time": "2026-11-06T12:00:00.250000Z",
        "assumed_available_time": "2026-11-05T02:00:00.000000Z",
        "value": "45",
        "value_norm": 45.0,
        "validation": "ok",
        "backfill": True,
    }
    series = [initial, rev_legacy, rev_precise_confirm]

    # At 12:00:00.500Z, rev_precise_confirm cannot undercut rev_legacy's 12:00:00.700Z assumed floor.
    at_500 = load.as_of(series, datetime(2026, 11, 6, 12, 0, 0, 500000, tzinfo=UTC), basis="assumed")
    assert at_500 is not None
    assert at_500["value"] == "40"

    # At 12:00:00.800Z, rev_precise_confirm clears the legacy +1s strict_eligible_at guard
    # while respecting the 12:00:00.700Z transition floor.
    at_800 = load.as_of(series, datetime(2026, 11, 6, 12, 0, 0, 800000, tzinfo=UTC), basis="assumed")
    assert at_800 is not None
    assert at_800["value"] == "45"


def test_quality_report_repeat_polls_preserve_lag_and_forward_counts(tmp_path: Path) -> None:
    """1.2: Repeat polls keep observed_lag and forward_events anchored to the state's first receipt."""
    cfg = sources.load_config(EXAMPLES / "quickstart.toml")
    store_root = tmp_path / "store"
    demo_url = cfg.registry["demo_index"].url
    store = Store(store_root)

    # Poll 1: live Day-1 observation, 300s after event_time.
    t1 = datetime(2026, 11, 5, 0, 5, tzinfo=UTC)
    body1 = json.dumps({"data": [{"event_time": "2026-11-05T00:00:00Z", "value": "42"}]}).encode("utf-8")
    collect.run(
        store_root,
        cfg.registry,
        sources=["demo_index"],
        backfill=False,
        trigger="schedule",
        collector_commit="test",
        fetcher=_make_fetcher({demo_url: body1}, t1),
        now=lambda: t1,
        dataset=cfg.dataset,
    )
    rep1 = quality.report(store, t1, registry=cfg.registry)["series"]["demo.index"]
    assert rep1["forward_events"] == 1
    assert rep1["backfill_events"] == 0
    assert rep1["revised_events"] == 0
    assert rep1["observed_lag"] == {"n": 1, "min_s": 300.0, "median_s": 300.0, "p90_s": 300.0, "max_s": 300.0}

    # Poll 2: same-day repeat poll 12 hours later, unchanged value.
    t2 = datetime(2026, 11, 5, 12, 5, tzinfo=UTC)
    collect.run(
        store_root,
        cfg.registry,
        sources=["demo_index"],
        backfill=False,
        trigger="schedule",
        collector_commit="test",
        fetcher=_make_fetcher({demo_url: body1}, t2),
        now=lambda: t2,
        dataset=cfg.dataset,
    )
    rep2 = quality.report(store, t2, registry=cfg.registry)["series"]["demo.index"]
    assert rep2["forward_events"] == 1
    assert rep2["backfill_events"] == 0
    assert rep2["revised_events"] == 0
    assert rep2["observed_lag"] == {"n": 1, "min_s": 300.0, "median_s": 300.0, "p90_s": 300.0, "max_s": 300.0}

    # Poll 3: next-day multi-row poll with Day-2 live event and unchanged Day-1 event.
    t3 = datetime(2026, 11, 6, 0, 5, tzinfo=UTC)
    body3 = json.dumps(
        {
            "data": [
                {"event_time": "2026-11-06T00:00:00Z", "value": "50"},
                {"event_time": "2026-11-05T00:00:00Z", "value": "42"},
            ]
        }
    ).encode("utf-8")
    collect.run(
        store_root,
        cfg.registry,
        sources=["demo_index"],
        backfill=False,
        trigger="schedule",
        collector_commit="test",
        fetcher=_make_fetcher({demo_url: body3}, t3),
        now=lambda: t3,
        dataset=cfg.dataset,
    )
    rep3 = quality.report(store, t3, registry=cfg.registry)["series"]["demo.index"]
    assert rep3["events"] == 2
    assert rep3["forward_events"] == 2
    assert rep3["backfill_events"] == 0
    assert rep3["revised_events"] == 0
    assert rep3["observed_lag"] == {"n": 2, "min_s": 300.0, "median_s": 300.0, "p90_s": 300.0, "max_s": 300.0}

    # Poll 4: revises 2026-11-05 to "44" (still in multi-row response); Poll 5 repeats it unchanged.
    t4 = t3 + timedelta(hours=12)
    body4 = json.dumps(
        {
            "data": [
                {"event_time": "2026-11-06T00:00:00Z", "value": "50"},
                {"event_time": "2026-11-05T00:00:00Z", "value": "44"},
            ]
        }
    ).encode("utf-8")
    collect.run(
        store_root,
        cfg.registry,
        sources=["demo_index"],
        backfill=False,
        trigger="schedule",
        collector_commit="test",
        fetcher=_make_fetcher({demo_url: body4}, t4),
        now=lambda: t4,
        dataset=cfg.dataset,
    )
    t5 = t4 + timedelta(hours=6)
    collect.run(
        store_root,
        cfg.registry,
        sources=["demo_index"],
        backfill=False,
        trigger="schedule",
        collector_commit="test",
        fetcher=_make_fetcher({demo_url: body4}, t5),
        now=lambda: t5,
        dataset=cfg.dataset,
    )
    rep5 = quality.report(store, t5, registry=cfg.registry)["series"]["demo.index"]
    assert rep5["events"] == 2
    assert rep5["revised_events"] == 1
    assert rep5["forward_events"] == 1
    assert rep5["backfill_events"] == 1
    assert rep5["observed_lag"] == {"n": 1, "min_s": 300.0, "median_s": 300.0, "p90_s": 300.0, "max_s": 300.0}


@pytest.mark.parametrize(
    "bad_origin",
    [
        "https://example.com:abc",
        "https://example.com:99999",
        "https://example.com:-1",
        "https://example.com:",
        "https://@example.com",
        "https://:@example.com",
        "https://user@example.com",
        "https://[::1]:abc",
        "https://[::1]:8443",
        "https://[::1]:",
        "https://[::1",
        "https://[not-ipv6]",
        "https://[example.com]",
        "https://[fe80::1%25eth0]",
        "https://@[::1]",
    ],
)
def test_normalize_https_origin_rejects_malformed_ports_userinfo_and_brackets(bad_origin: str) -> None:
    """1.4: normalize_https_origin raises LandingError for bad ports, userinfo, or bad IPv6."""
    with pytest.raises(landing.LandingError):
        landing.normalize_https_origin(bad_origin)
    with pytest.raises(landing.LandingError):
        landing.worker_base(bad_origin, allowed_origins=["https://example.com", "https://[::1]"])


def test_origin_parsing_handles_ipv6_and_empty_userinfo_in_oidc_url() -> None:
    """1.4: IPv6 literals stay cleanly bracketed and empty userinfo is rejected in OIDC URLs."""
    assert landing.normalize_https_origin("https://[::1]") == "https://[::1]"
    assert landing.normalize_https_origin("https://[2001:DB8:0:0::1]/") == "https://[2001:db8::1]"
    assert landing.worker_base("https://[::1]/", allowed_origins=["https://[::1]"]) == "https://[::1]"
    assert (
        landing.validate_oidc_request_url(
            "https://[2001:DB8::1]/token?api-version=2.0",
            allowed_origins=["https://[2001:db8:0:0::1]"],
        )
        == "https://[2001:DB8::1]/token?api-version=2.0"
    )

    for bad_oidc in (
        "https://@oidc.example/token",
        "https://:@oidc.example/token",
        "https://oidc.example:abc/token",
        "https://oidc.example:/token",
        "https://[::1]:abc/token",
        "https://[::1/token",
        "https://[not-ipv6]/token",
    ):
        with pytest.raises(landing.LandingError):
            landing.validate_oidc_request_url(
                bad_oidc,
                allowed_origins=["https://oidc.example", "https://[::1]"],
            )
