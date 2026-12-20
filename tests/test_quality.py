import json
from dataclasses import replace
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path

import pytest

from tests.fixtures import make_treasury_source
from vintagelog import quality, sources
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


def test_publication_calendar_skips_closures_and_detects_late_release(tmp_path: Path) -> None:
    config = Path(__file__).resolve().parents[1] / "examples/quickstart.toml"
    path = tmp_path / "source.toml"
    path.write_text(config.read_text(encoding="utf-8") + """
[sources.calendar]
weekdays = [0, 1, 2, 3, 4]
holidays = [2026-11-09]
release_window = [12:00:00, 13:00:00]
""", encoding="utf-8")
    registry = sources.load_config(path).registry
    store = Store(tmp_path / "data")
    friday = "2026-11-06T12:30:00Z"
    store.write_json("status.json", {"sources": {"demo_index": {"last_ok": friday}}})
    row = dict(series="demo.index", value=1, validation="ok", backfill=False, first_observed_time=friday)
    store.append_obs("demo_index", "2026-11", [dict(row, event_time=friday)])

    def report(at: str) -> dict:
        return quality.report(store, datetime.fromisoformat(at), registry=registry)

    assert report("2026-11-09T18:00:00Z")["stale_sources"] == []
    assert report("2026-11-10T13:00:00Z")["stale_sources"] == []
    assert report("2026-11-10T13:00:01Z")["stale_sources"] == ["demo_index"]
    late = "2026-11-10T13:15:00Z"
    store.write_json("status.json", {"sources": {"demo_index": {"last_usable_ok": late}}})
    assert report(late)["stale_sources"] == []
    wednesday = "2026-11-11T12:30:00Z"
    later = dict(row, event_time=wednesday, first_observed_time=wednesday)
    store.append_obs("demo_index", "2026-11", [later])
    store.write_json("status.json", {"sources": {"demo_index": {"last_ok": wednesday}}})
    result = report("2026-11-11T14:00:00Z")
    assert result["stale_sources"] == []
    assert result["series"]["demo.index"]["daily_missing"] == {"count": 1, "dates": ["2026-11-10"]}


def test_hour_threshold_pauses_only_on_closed_days(tmp_path: Path) -> None:
    source = make_treasury_source()
    calendar = sources.PublicationCalendar(weekdays=(0, 1, 2, 3, 4), holidays=(date(2026, 11, 9),))
    registry = sources.Registry([replace(source, calendar=calendar, source_stale_after=timedelta(days=2))])
    store = Store(tmp_path)
    store.write_json("status.json", {"sources": {source.id: {"last_ok": "2026-11-06T12:30:00Z"}}})
    at = datetime.fromisoformat("2026-11-11T12:30:00Z")
    assert quality.report(store, at, registry=registry)["stale_sources"] == []
    late = at + timedelta(microseconds=1)
    assert quality.report(store, late, registry=registry)["stale_sources"] == [source.id]


@pytest.mark.parametrize("settings", [
    {"weekdays": ()}, {"weekdays": (True,)}, {"weekdays": (7,)}, {"weekdays": 1},
    {"release_window": time(12)}, {"holidays": date(2026, 1, 1)},
    {"holidays": (datetime(2026, 1, 1),)}, {"release_window": (time(14), time(13))},
])
def test_reject_invalid_calendars(settings: dict) -> None:
    with pytest.raises(ValueError):
        sources.PublicationCalendar(**settings)
