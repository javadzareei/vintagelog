"""Tests for make_json_records_parser options and edge cases."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest

from vintagelog.sources import ParseError, Series, make_json_records_parser

RECEIVED_AT = datetime(2026, 11, 1, 12, 0, 0, tzinfo=UTC)
DEFAULT_SERIES = (
    Series(series="metric.price", asset="BTC", unit="USD", unit_norm="USD", field="price"),
)


@pytest.mark.parametrize("opts", [{}, {"event_time_field": ""}, {"event_time_field": 123}])
def test_rejects_missing_or_empty_event_time_field(opts: dict) -> None:
    with pytest.raises(ValueError, match="event_time_field"):
        make_json_records_parser(DEFAULT_SERIES, opts)


@pytest.mark.parametrize("fmt", ["epoch", "rfc2822", ""])
def test_rejects_unsupported_event_time_format(fmt: str) -> None:
    with pytest.raises(ValueError, match="unsupported event_time_format"):
        make_json_records_parser(
            DEFAULT_SERIES,
            {"event_time_field": "ts", "event_time_format": fmt},
        )


@pytest.mark.parametrize("bad", ["", 42, []])
def test_rejects_invalid_published_time_field(bad: object) -> None:
    with pytest.raises(ValueError, match="published_time_field"):
        make_json_records_parser(
            DEFAULT_SERIES,
            {"event_time_field": "ts", "published_time_field": bad},
        )


@pytest.mark.parametrize("bad", ["", 42, {}])
def test_rejects_invalid_reference_period_field(bad: object) -> None:
    with pytest.raises(ValueError, match="reference_period_field"):
        make_json_records_parser(
            DEFAULT_SERIES,
            {"event_time_field": "ts", "reference_period_field": bad},
        )


@pytest.mark.parametrize("bad", ["region", [123], ["ok", ""], {"a": 1}])
def test_rejects_invalid_extra_fields(bad: object) -> None:
    with pytest.raises(ValueError, match="extra_fields"):
        make_json_records_parser(
            DEFAULT_SERIES,
            {"event_time_field": "ts", "extra_fields": bad},
        )


def test_parses_unix_event_time_format() -> None:
    parser = make_json_records_parser(
        DEFAULT_SERIES,
        {"event_time_field": "ts", "event_time_format": "unix"},
    )
    body = json.dumps({"data": [{"ts": 1700000000, "price": 36500.5}]}).encode()
    rows = parser(body, RECEIVED_AT)
    assert len(rows) == 1
    assert rows[0]["event_time"] == "2023-11-14T22:13:20Z"
    assert rows[0]["value"] == 36500.5


def test_parses_date_event_time_format_as_midnight_utc() -> None:
    parser = make_json_records_parser(
        DEFAULT_SERIES,
        {"event_time_field": "day", "event_time_format": "date"},
    )
    body = json.dumps({"data": [{"day": "2026-07-04", "price": 100}]}).encode()
    rows = parser(body, RECEIVED_AT)
    assert len(rows) == 1
    assert rows[0]["event_time"] == "2026-07-04T00:00:00Z"
    assert rows[0]["value"] == 100


def test_parses_single_object_at_data_path_with_extra_fields() -> None:
    parser = make_json_records_parser(
        DEFAULT_SERIES,
        {
            "data_path": "payload.latest",
            "event_time_field": "ts",
            "extra_fields": ["source", "meta.unit", "missing"],
        },
    )
    body = json.dumps(
        {
            "payload": {
                "latest": {
                    "ts": "2026-10-01T08:30:00Z",
                    "price": 42.25,
                    "source": "exchange-a",
                    "meta": {"unit": "USD"},
                }
            }
        }
    ).encode()
    rows = parser(body, RECEIVED_AT)
    assert len(rows) == 1
    assert rows[0]["event_time"] == "2026-10-01T08:30:00Z"
    assert rows[0]["value"] == 42.25
    assert rows[0]["extra"] == {"source": "exchange-a", "meta.unit": "USD"}


def test_rejects_non_list_non_object_at_data_path() -> None:
    parser = make_json_records_parser(DEFAULT_SERIES, {"event_time_field": "ts"})
    body = json.dumps({"data": "not-a-container"}).encode()
    with pytest.raises(ParseError, match="expected list or object"):
        parser(body, RECEIVED_AT)


def test_rejects_non_object_item_in_list() -> None:
    parser = make_json_records_parser(DEFAULT_SERIES, {"event_time_field": "ts"})
    body = json.dumps({"data": ["not-an-object"]}).encode()
    with pytest.raises(ParseError, match="record is not an object"):
        parser(body, RECEIVED_AT)
