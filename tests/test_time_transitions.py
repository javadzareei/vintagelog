"""Regression tests for exact UTC microseconds."""

import re
from datetime import UTC, date, datetime, time, timedelta, tzinfo

import pytest

from vintagelog._time import (
    _find_dst_transition_utc,
    make_run_id,
    millisecond_clock_ceiling,
    parse_utc,
    resolve_local_cutoff,
)


def test_transition_with_subsecond_boundary() -> None:
    change = datetime(2400, 3, 9, 7, microsecond=1, tzinfo=UTC)

    class TestZone(tzinfo):
        def utcoffset(self, dt: datetime | None) -> timedelta:
            assert dt is not None
            return timedelta(hours=int(dt.replace(tzinfo=UTC) >= change))

        def dst(self, dt: datetime | None) -> timedelta:
            return timedelta(0)

    step = timedelta(seconds=1)
    assert _find_dst_transition_utc(change - step, change + step, TestZone()) == change


@pytest.mark.parametrize(
    ("stamp", "day", "local_time"),
    [
        ("0001-01-01T00:00:00+01:00", date.min, time.fromisoformat("00:00+01:00")),
        ("9999-12-31T23:59:59-01:00", date.max, time.fromisoformat("23:59:59-01:00")),
    ],
)
def test_utc_conversion_rejects_offsets_beyond_datetime_bounds(
    stamp: str, day: date, local_time: time
) -> None:
    with pytest.raises(ValueError, match="outside the supported UTC date range"):
        parse_utc(stamp)
    with pytest.raises(ValueError, match="outside the supported UTC date range"):
        resolve_local_cutoff(day, local_time)


def test_millisecond_clock_ceiling_keeps_fraction_past_third_digit() -> None:
    result = millisecond_clock_ceiling("2026-01-02T03:04:05.1234Z")
    assert result == datetime(2026, 1, 2, 3, 4, 5, 123400, tzinfo=UTC)


def test_millisecond_clock_ceiling_moves_trailing_zero_to_tick_end() -> None:
    result = millisecond_clock_ceiling("2026-01-02T03:04:05.1230Z")
    assert result == datetime(2026, 1, 2, 3, 4, 5, 124000, tzinfo=UTC)


def test_make_run_id_ends_in_eight_hex_characters() -> None:
    run_id = make_run_id(datetime(2026, 1, 2, 3, 4, 5, 6, tzinfo=UTC))
    assert re.fullmatch(r"20260102T030405Z-000006-[0-9a-f]{8}", run_id)
