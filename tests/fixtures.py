"""Synthetic test fixtures and deterministic test doubles (zero network access)."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any

from vintagelog.http import FetchResult
from vintagelog.sources import (
    Registry,
    Series,
    Source,
    make_json_records_parser,
    parse_altme_fng,
    parse_treasury_avg_rates,
    treasury_next_page,
)

DAY = 86400

FNG_URL = "https://api.alternative.me/fng/?limit=10&format=json"
FNG_BACKFILL_URL = "https://api.alternative.me/fng/?limit=0&format=json"
METRICS_URL = "https://data.example.test/v1/snapshot/latest"
TREASURY_URL = (
    "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v2/accounting/od/"
    "avg_interest_rates?sort=-record_date&page[size]=20"
)


def fng_body(last_day: datetime, values: list[int], time_until_update: int = 3600) -> bytes:
    """Build a synthetic Fear & Greed JSON response (newest first, one entry per UTC day)."""
    base = int(last_day.replace(hour=0, minute=0, second=0, microsecond=0, tzinfo=UTC).timestamp())
    data = []
    for i, v in enumerate(values):
        item: dict[str, Any] = {
            "value": str(v),
            "value_classification": "Fear" if v < 50 else "Greed",
            "timestamp": str(base - i * DAY),
        }
        if i == 0:
            item["time_until_update"] = str(time_until_update)
        data.append(item)
    return json.dumps({"name": "Fear and Greed Index", "data": data, "metadata": {"error": None}}).encode()


def snapshot_metrics_body(
    updated: str,
    *,
    rate_pct: float = 58.2,
    total_index: float = 3.1e12,
    ref_period: str = "2026-11",
) -> bytes:
    """Build a synthetic multi-series JSON snapshot payload."""
    doc = {
        "data": [
            {
                "updated_at": updated,
                "published_at": updated,
                "reference_period": ref_period,
                "metrics": {
                    "share_pct": rate_pct,
                    "total_value": total_index,
                },
            }
        ]
    }
    return json.dumps(doc).encode()


def treasury_body(
    record_date: str = "2026-10-31",
    *,
    bills: str = "4.250",
    notes: str = "3.610",
    bonds: str = "3.420",
    tips: str = "1.120",
    total: str = "3.310",
) -> bytes:
    """Build a synthetic U.S. Treasury Fiscal Data average interest rates response."""
    rows = [
        ("Treasury Bills", "Marketable", bills),
        ("Treasury Notes", "Marketable", notes),
        ("Treasury Bonds", "Marketable", bonds),
        ("Treasury Inflation-Protected Securities (TIPS)", "Marketable", tips),
        ("Total Interest-bearing Debt", "Total", total),
    ]
    data = [
        {
            "record_date": record_date,
            "security_desc": desc,
            "security_type_desc": sec_type,
            "avg_interest_rate_amt": rate,
        }
        for desc, sec_type, rate in rows
    ]
    return json.dumps({"data": data}).encode()


def make_test_registry() -> Registry:
    """Build a two-source test ``Registry`` (one daily with backfill, one multi-series snapshot)."""
    fng_series = (
        Series(
            series="altme.fng",
            asset="market:crypto",
            unit="index_0_100",
            unit_norm="index_0_100",
            scale=1.0,
            lo=0.0,
            hi=100.0,
        ),
    )
    fng_source = Source(
        id="altme_fng",
        provider="Alternative.me",
        url=FNG_URL,
        backfill_url=FNG_BACKFILL_URL,
        terms_url="https://alternative.me/crypto/fear-and-greed-index/",
        attribution="Fear & Greed Index: data from alternative.me (https://alternative.me/crypto/fear-and-greed-index/)",
        cadence="daily",
        stale_after=timedelta(hours=36),
        assumed_lag=timedelta(hours=2),
        source_stale_after=timedelta(hours=48),
        series=fng_series,
        parse=parse_altme_fng,
    )

    metrics_series = (
        Series(
            series="demo.total_value",
            asset="market:demo",
            unit="USD",
            unit_norm="USD",
            scale=1.0,
            lo=1e11,
            hi=1e14,
            field="metrics.total_value",
        ),
        Series(
            series="demo.share",
            asset="DEMO",
            unit="percent",
            unit_norm="fraction",
            scale=0.01,
            lo=0.0,
            hi=100.0,
            field="metrics.share_pct",
        ),
    )
    metrics_parser = make_json_records_parser(
        metrics_series,
        {
            "data_path": "data",
            "event_time_field": "updated_at",
            "event_time_format": "iso",
            "published_time_field": "published_at",
            "reference_period_field": "reference_period",
        },
    )
    metrics_source = Source(
        id="demo_metrics",
        provider="Example Metrics",
        url=METRICS_URL,
        backfill_url=None,
        terms_url="https://data.example.test/terms",
        attribution="Synthetic test metrics (https://data.example.test/terms)",
        cadence="snapshot",
        stale_after=timedelta(hours=2),
        assumed_lag=timedelta(0),
        source_stale_after=timedelta(hours=48),
        series=metrics_series,
        parse=metrics_parser,
    )

    return Registry([fng_source, metrics_source])


def make_treasury_source(
    *,
    max_pages: int = 1,
    backfill_max_pages: int = 20,
    backfill_url: str | None = None,
) -> Source:
    """Build a ``Source`` for the synthetic U.S. Treasury Fiscal Data parser."""
    series = (
        Series("ust.avg_rate.bills", "UST:Bills", "percent", "fraction", 0.01, 0.0, 30.0),
        Series("ust.avg_rate.notes", "UST:Notes", "percent", "fraction", 0.01, 0.0, 30.0),
        Series("ust.avg_rate.bonds", "UST:Bonds", "percent", "fraction", 0.01, 0.0, 30.0),
        Series("ust.avg_rate.tips", "UST:TIPS", "percent", "fraction", 0.01, 0.0, 30.0),
        Series("ust.avg_rate.total_interest_bearing", "UST:Total", "percent", "fraction", 0.01, 0.0, 30.0),
    )
    return Source(
        id="treasury_avg_rates",
        provider="U.S. Department of the Treasury (Fiscal Data)",
        url=TREASURY_URL,
        backfill_url=backfill_url,
        terms_url="https://fiscaldata.treasury.gov/api-documentation/",
        attribution="U.S. Department of the Treasury, Fiscal Data (https://fiscaldata.treasury.gov/)",
        cadence="monthly",
        stale_after=timedelta(days=40),
        assumed_lag=timedelta(days=7),
        source_stale_after=timedelta(days=40),
        series=series,
        parse=parse_treasury_avg_rates,
        max_pages=max_pages,
        backfill_max_pages=backfill_max_pages,
        next_page=treasury_next_page,
    )


class Clock:
    """Mutable deterministic UTC clock for tests."""

    def __init__(self, t: datetime) -> None:
        self.t = t

    def __call__(self) -> datetime:
        return self.t


class FakeFetcher:
    """Deterministic URL-to-response fetcher for collection tests."""

    def __init__(self, clock: Clock, answers: dict[str, tuple[int, bytes | None]]) -> None:
        self.clock = clock
        self.answers = answers
        self.calls: list[str] = []

    def __call__(self, url: str, **kwargs: Any) -> FetchResult:
        del kwargs
        self.calls.append(url)
        status, body = self.answers[url]
        r = FetchResult(url=url, status=status)
        if status == 200:
            r.body = body
            r.received_at = self.clock()
            r.server_date = self.clock()
        else:
            r.error = f"HTTP {status}"
        return r


def ecb_eur_usd_body() -> bytes:
    """Return synthetic rows with both an observed rate and a missing observation."""
    return (
        b"\xef\xbb\xbfKEY,TIME_PERIOD,OBS_VALUE,OBS_COM\r\n"
        b'EXR.D.USD.EUR.SP00.A,2026-10-29,1.234567,"synthetic, not ECB data"\r\n'
        b"EXR.D.USD.EUR.SP00.A,2026-10-30,,\r\n"
    )
