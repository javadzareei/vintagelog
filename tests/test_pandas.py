"""Point-in-time joins must agree with the core query for each decision."""

from datetime import UTC, datetime, timedelta

import pytest

from vintagelog import load

pd = pytest.importorskip("pandas")


@pytest.mark.parametrize("basis", load.BASES)
def test_join_matches_as_of_with_late_revisions_and_unsorted_decisions(basis):
    from vintagelog.pandas import as_of_join

    start = datetime(2026, 1, 1, tzinfo=UTC)

    def at(hour):
        return start + timedelta(hours=hour)

    def receipt(event, seen, value):
        return {
            "event_time": at(event).isoformat(),
            "available_time": at(seen).isoformat(),
            "first_observed_time": at(seen).isoformat(),
            "assumed_available_time": at(event).isoformat(),
            "value": value, "value_norm": float(value), "backfill": False,
        }

    rows = [receipt(1, 9, 99), receipt(3, 6, 20), receipt(1, 2, 10), receipt(3, 8, 21)]
    dates = pd.DatetimeIndex([at(h) for h in (10, 0, 2, 4, 7, 8, 7)]).tz_convert("America/New_York")
    frame = pd.DataFrame({"date": dates}, index=[2, 2, 3, 1, 0, 7, 9])
    result = as_of_join(frame, rows, on="date", basis=basis)
    pd.testing.assert_frame_equal(result[["date"]], frame)
    for t, value in zip(dates, result["value_norm"], strict=True):
        expected = load.as_of(rows, t.to_pydatetime(), basis=basis)
        if expected is None:
            assert pd.isna(value)
        else:
            assert value == expected["value_norm"]
    assert result["is_estimate"].eq(basis != "observed").all()
    assert list(frame.columns) == ["date"]


def test_index_join_and_invalid_input():
    from vintagelog.pandas import as_of_join

    frame = pd.DataFrame(index=pd.date_range("2026-01-01", periods=2, tz="UTC"))
    assert as_of_join(frame, [])["value_norm"].isna().all()
    with pytest.raises(ValueError, match="timezone"):
        as_of_join(frame.tz_localize(None), [])
    with pytest.raises(ValueError, match="overwrite"):
        as_of_join(frame.assign(value_norm=1), [])
    with pytest.raises(ValueError, match="basis"):
        as_of_join(frame, [], basis="other")
