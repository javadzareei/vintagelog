"""Exercise configured and omitted backfill availability assumptions."""

import json
from datetime import UTC, datetime, timedelta

import pytest

from tests.fixtures import Clock, FakeFetcher
from vintagelog import collect, load
from vintagelog.sources import load_config
from vintagelog.store import Store


@pytest.mark.parametrize(
    ("config_lag", "publication_delay", "assumed_delay"),
    [("", None, 120), ("", 30, 30), ("assumed_lag_hours = 0", None, 0), ("assumed_lag_hours = 1", 30, 60)],
)
def test_backdating_requires_a_configured_lag_or_publication(
    tmp_path, config_lag, publication_delay, assumed_delay
):
    event = datetime(2026, 1, 2, tzinfo=UTC)
    received = event + timedelta(hours=2)
    config = tmp_path / "sources.toml"
    config.write_text(
        f"""dataset = "test"
[[sources]]
id = "test"
provider = "Test"
url = "https://example.test/data"
terms_url = "https://example.test/terms"
attribution = "Test"
parser = "json_records"
{config_lag}
[sources.parser_options]
data_path = "data"
event_time_field = "event"
published_time_field = "published"
[[sources.series]]
id = "test.value"
asset = "TEST"
unit = "index"
field = "value"
""",
        encoding="utf-8",
    )
    cfg = load_config(config)
    root = tmp_path / "store"
    record = {"event": event.isoformat(), "value": 1}
    if publication_delay is not None:
        record["published"] = (event + timedelta(minutes=publication_delay)).isoformat()
    clock = Clock(received)
    collect.run(
        root,
        cfg.registry,
        sources=["test"],
        backfill=False,
        trigger="manual",
        collector_commit="test",
        fetcher=FakeFetcher(
            clock,
            {
                "https://example.test/data": (
                    200,
                    json.dumps({"data": [record, {"event": received.isoformat(), "value": 2}]}).encode(),
                )
            },
        ),
        now=clock,
    )
    rows = load.rows(Store(root), "test.value")
    assert rows[0]["backfill"]
    assumed = event + timedelta(minutes=assumed_delay)
    assert load.as_of(rows, assumed - timedelta(seconds=1), basis="assumed") is None
    assert load.as_of(rows, assumed, basis="assumed") is not None
    assert load.as_of(rows, received - timedelta(seconds=1), basis="observed") is None
    assert load.as_of(rows, received, basis="observed") is not None
