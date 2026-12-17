"""Verify the opt-in ECB template with a synthetic response and local store."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from tests.fixtures import FakeFetcher, ecb_eur_usd_body
from vintagelog import collect, load
from vintagelog.sources import ParseError, load_config, parse_ecb_eur_usd
from vintagelog.store import Store

CONFIG = Path(__file__).resolve().parents[1] / "examples/ecb-eur-usd.toml"
RECEIVED = datetime(2026, 10, 30, 20, tzinfo=UTC)


def test_ecb_template_uses_receipt_time_and_keeps_rate_unit(tmp_path: Path) -> None:
    cfg = load_config(CONFIG)
    source = cfg.registry["ecb_eur_usd"]
    assert source.build_request(backfill=False).headers["Accept"] == "text/csv"
    fetcher = FakeFetcher(lambda: RECEIVED, {source.url: (200, ecb_eur_usd_body())})
    collect.run(
        tmp_path,
        cfg.registry,
        sources=["ecb_eur_usd"],
        backfill=False,
        trigger="manual",
        collector_commit=None,
        fetcher=fetcher,
        now=lambda: RECEIVED,
    )
    rows = load.rows(Store(tmp_path), "ecb.exr.usd_per_eur")
    assert len(rows) == 1
    row = rows[0]
    assert row["reference_period"] == "2026-10-29"
    assert row["published_time"] is None
    assert row["value_norm"] == pytest.approx(1.234567)
    assert row["unit_norm"] == "USD/EUR"
    assert "European Central Bank" in source.attribution
    assert load.vintage_as_of(rows, RECEIVED - timedelta(seconds=1)) == []
    assert len(load.vintage_as_of(rows, RECEIVED + timedelta(seconds=1))) == 1


@pytest.mark.parametrize(
    "payload",
    [
        b"KEY,TIME_PERIOD\n",
        b"KEY,TIME_PERIOD,OBS_VALUE\nEXR.D.JPY.EUR.SP00.A,2026-10-29,1.234\n",
        b"KEY,TIME_PERIOD,OBS_VALUE\nEXR.D.USD.EUR.SP00.A,not-a-date,1.234\n",
    ],
)
def test_ecb_parser_rejects_wrong_format_or_series(payload: bytes) -> None:
    with pytest.raises(ParseError):
        parse_ecb_eur_usd(payload, RECEIVED)
