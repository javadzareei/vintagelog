import json
from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from vintagelog import quality
from vintagelog.store import Store


@pytest.mark.parametrize(
    "field", ["series", "event_time", "first_observed_time", "backfill", "value", "validation"]
)
def test_quality_names_incomplete_observation(tmp_path: Path, field: str) -> None:
    now = datetime(2026, 1, 1, tzinfo=UTC)
    row = {
        "series": "example",
        "event_time": now.isoformat(),
        "first_observed_time": now.isoformat(),
        "value": 1,
        "backfill": False,
        "validation": "ok",
    }
    del row[field]
    path = tmp_path / "obs" / "example" / "2026.jsonl"
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps(row) + "\n", encoding="utf-8")

    with pytest.raises(ValueError, match=rf"2026\.jsonl.*{field}"):
        quality.report(Store(tmp_path), now)


def test_missing_days_lists_every_gap_day() -> None:
    days = {date(2026, 1, 1), date(2026, 1, 4)}
    assert quality._missing_days(days) == ["2026-01-02", "2026-01-03"]


def test_missing_days_empty_and_consecutive() -> None:
    assert quality._missing_days(set()) == []
    assert quality._missing_days({date(2026, 1, 1), date(2026, 1, 2)}) == []


def test_pct_p90_of_two_lags_is_the_larger() -> None:
    assert quality._pct([10.0, 20.0], 0.9) == 20.0
    assert quality._pct([20.0, 10.0], 0.9) == 20.0


def test_schedule_minutes_refuses_1440() -> None:
    with pytest.raises(ValueError, match="0..1439"):
        quality._validate_schedule_minutes([1440])
    assert quality._validate_schedule_minutes([1439, 0]) == [0, 1439]


def test_schedule_minutes_refuses_bool() -> None:
    with pytest.raises(ValueError, match="0..1439"):
        quality._validate_schedule_minutes([True])


def test_schedule_delay_zero_exactly_on_a_slot() -> None:
    started = datetime(2026, 1, 2, 1, 0, tzinfo=UTC)
    assert quality._schedule_delay_s(started, [60, 720]) == 0


def test_schedule_delay_before_first_slot_counts_from_yesterday() -> None:
    started = datetime(2026, 1, 2, 0, 10, tzinfo=UTC)
    # Yesterday's last slot was 12:00; 12 hours 10 minutes have elapsed.
    assert quality._schedule_delay_s(started, [60, 720]) == 43_800
