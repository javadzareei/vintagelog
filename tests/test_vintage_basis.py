"""Tests for basis='vintage' queries, mixed series, CLI support, and vintage_time verification."""

from __future__ import annotations

import contextlib
import csv
import io
import json
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from random import Random
from typing import Any

import pytest

from vintagelog import cli, load
from vintagelog import store as store_module
from vintagelog.store import Store, _deterministic_gzip, dumps, hydrate_receipt, sha256_bytes

IMPORT_TIME = "2026-12-01T12:00:00.000000Z"
IMPORT_DT = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)
EVENT_Q3 = "2026-07-01T00:00:00Z"
EVENT_Q4 = "2026-10-01T00:00:00Z"

V1 = datetime(2026, 10, 30, 23, 59, 59, tzinfo=UTC)
V2 = datetime(2026, 11, 25, 23, 59, 59, tzinfo=UTC)
V3 = datetime(2026, 12, 1, 10, 0, 0, tzinfo=UTC)
V1_TEXT = "2026-10-30T23:59:59Z"
V2_TEXT = "2026-11-25T23:59:59Z"


def _row(
    *,
    event_time: str = EVENT_Q3,
    value: Any = "100.0",
    value_norm: float | None = 100.0,
    first_observed_time: str = IMPORT_TIME,
    available_time: str | None = None,
    assumed_available_time: str | None = None,
    vintage_time: Any = None,
    include_vintage_key: bool = False,
    run_id: str = "20261201T120000Z-000000-00000001",
    source_order: int = 0,
    backfill: bool = True,
    series: str = "alfred.gdp.GDP",
    source: str = "alfred_gdp",
    raw: dict[str, str] | None = None,
    reference_period: str = "2026-Q3",
) -> dict[str, Any]:
    row: dict[str, Any] = {
        "schema": store_module.SCHEMA_VERSION,
        "dataset": "test",
        "source": source,
        "provider": "Test Provider",
        "endpoint": "https://example.test/series",
        "series": series,
        "asset": "macro",
        "event_time": event_time,
        "reference_period": reference_period,
        "published_time": None,
        "collected_time": first_observed_time,
        "first_observed_time": first_observed_time,
        "available_time": available_time or first_observed_time,
        "assumed_available_time": assumed_available_time or event_time,
        "backfill": backfill,
        "backfill_provenance": "explicit_backfill" if backfill else None,
        "unit": "index",
        "value": value,
        "unit_norm": "index",
        "value_norm": value_norm,
        "freshness_s": 0.0,
        "validation": "ok",
        "issues": [],
        "revises": None,
        "raw": raw or {"path": "raw/alfred_gdp/2026-12/placeholder.json.gz", "sha256": "0" * 64},
        "run_id": run_id,
        "source_order": source_order,
        "collector_commit": "abc123",
        "extra": {},
    }
    if vintage_time is not None or include_vintage_key:
        row["vintage_time"] = vintage_time
    return row


def _imported_revisions(*, reverse_order: bool = False) -> list[dict[str, Any]]:
    specs = [
        ("100.0", 100.0, V1.isoformat().replace("+00:00", "Z")),
        ("101.5", 101.5, V2.isoformat().replace("+00:00", "Z")),
        ("102.0", 102.0, V3.isoformat().replace("+00:00", "Z")),
    ]
    if reverse_order:
        specs = list(reversed(specs))
    return [
        _row(value=val, value_norm=norm, vintage_time=vt, source_order=idx)
        for idx, (val, norm, vt) in enumerate(specs)
    ]


def _write_store(
    tmp_path: Path,
    obs_rows: list[dict[str, Any]],
    *,
    receipt_rows: list[dict[str, Any]] | None = None,
    source_id: str = "alfred_gdp",
) -> Store:
    root = tmp_path / "store"
    body = b'{"synthetic": true}'
    sha = sha256_bytes(body)
    raw_rel = f"raw/{source_id}/2026-12/{sha}.json.gz"
    raw_path = root / raw_rel
    raw_path.parent.mkdir(parents=True, exist_ok=True)
    raw_path.write_bytes(_deterministic_gzip(body))
    raw_ref = {"path": raw_rel, "sha256": sha}

    patched_obs = [{**r, "raw": raw_ref} for r in obs_rows]
    obs_path = root / f"obs/{source_id}/2026-12.jsonl"
    obs_path.parent.mkdir(parents=True, exist_ok=True)
    obs_path.write_text("".join(dumps(r) + "\n" for r in patched_obs), encoding="utf-8")

    if receipt_rows:
        patched_rec = [{**r, "raw": raw_ref} for r in receipt_rows]
        rec_path = root / f"receipts/{source_id}/2026-12.jsonl"
        rec_path.parent.mkdir(parents=True, exist_ok=True)
        rec_path.write_text("".join(dumps(r) + "\n" for r in patched_rec), encoding="utf-8")

    store = Store(root, dataset="test")
    derived = store.derive_revisions(source_id)
    if derived:
        rev_path = root / f"revisions/{source_id}.jsonl"
        rev_path.parent.mkdir(parents=True, exist_ok=True)
        rev_path.write_text("".join(dumps(r) + "\n" for r in derived), encoding="utf-8")
    store.write_manifest(IMPORT_TIME, "abc123")
    return store


def _run_cli(argv: list[str]) -> tuple[int, str, str]:
    out = io.StringIO()
    err = io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        rc = cli.main(argv)
    return rc, out.getvalue(), err.getvalue()


def test_imported_original_and_two_revisions_vintage_basis() -> None:
    rows = _imported_revisions()

    assert load.as_of(rows, V1 - timedelta(microseconds=1), basis="vintage") is None
    assert load.vintage_as_of(rows, V1 - timedelta(microseconds=1), basis="vintage") == []

    at_v1 = load.as_of(rows, V1, basis="vintage")
    assert at_v1 is not None
    assert (at_v1["value"], at_v1["basis"], at_v1["is_estimate"]) == ("100.0", "vintage", True)
    assert at_v1["revises"] is None

    between_v1_v2 = load.as_of(rows, V2 - timedelta(seconds=1), basis="vintage")
    assert between_v1_v2 is not None and between_v1_v2["value"] == "100.0"

    at_v2 = load.as_of(rows, V2, basis="vintage")
    assert at_v2 is not None
    assert (at_v2["value"], at_v2["basis"], at_v2["is_estimate"]) == ("101.5", "vintage", True)
    assert at_v2["revises"] == {"value": "100.0", "first_observed_time": None, "vintage_time": V1_TEXT}

    between_v2_v3 = load.as_of(rows, V3 - timedelta(microseconds=1), basis="vintage")
    assert between_v2_v3 is not None and between_v2_v3["value"] == "101.5"

    at_v3 = load.as_of(rows, V3, basis="vintage")
    assert at_v3 is not None
    assert (at_v3["value"], at_v3["basis"], at_v3["is_estimate"]) == ("102.0", "vintage", True)
    assert at_v3["revises"] == {"value": "101.5", "first_observed_time": None, "vintage_time": V2_TEXT}

    after_import = load.vintage_as_of(rows, IMPORT_DT + timedelta(hours=1), basis="vintage")
    assert len(after_import) == 1
    assert after_import[0]["value"] == "102.0"
    assert after_import[0]["basis"] == "vintage"
    assert after_import[0]["is_estimate"] is True

    daily_rows = load.daily(
        rows,
        date(2026, 10, 30),
        date(2026, 12, 2),
        decision_time=time(0, 0),
        basis="vintage",
    )
    by_day = {r["decision_time"][:10]: r for r in daily_rows}
    assert by_day["2026-10-30"]["value_norm"] is None
    assert by_day["2026-10-30"]["basis"] == "vintage"
    assert by_day["2026-10-30"]["is_estimate"] is True
    assert by_day["2026-10-31"]["value_norm"] == 100.0
    assert by_day["2026-10-31"]["known_from"] == "2026-10-30T23:59:59.000000Z"
    assert by_day["2026-11-26"]["value_norm"] == 101.5
    assert by_day["2026-11-26"]["known_from"] == "2026-11-25T23:59:59.000000Z"
    assert by_day["2026-12-01"]["value_norm"] == 101.5
    assert by_day["2026-12-02"]["value_norm"] == 102.0
    assert by_day["2026-12-02"]["known_from"] == "2026-12-01T10:00:00.000000Z"


def test_same_rows_under_observed_and_assumed_bases() -> None:
    rows = _imported_revisions()

    # observed never exposes imported rows before import time.
    for instant in (V1, V2, V3, IMPORT_DT - timedelta(microseconds=1)):
        assert load.as_of(rows, instant, basis="observed") is None
    obs = load.as_of(rows, IMPORT_DT, basis="observed")
    assert obs is not None
    assert (obs["value"], obs["basis"], obs["is_estimate"]) == ("102.0", "observed", False)

    # assumed exposes only the original before import time; revisions wait for first_observed_time.
    ass_v1 = load.as_of(rows, V1, basis="assumed")
    assert ass_v1 is not None
    assert (ass_v1["value"], ass_v1["basis"], ass_v1["is_estimate"]) == ("100.0", "assumed", True)
    ass_v2 = load.as_of(rows, V2, basis="assumed")
    assert ass_v2 is not None and ass_v2["value"] == "100.0"
    ass_v3 = load.as_of(rows, V3, basis="assumed")
    assert ass_v3 is not None and ass_v3["value"] == "100.0"
    ass_imp = load.as_of(rows, IMPORT_DT, basis="assumed")
    assert ass_imp is not None and ass_imp["value"] == "102.0"


def test_out_of_order_imported_rows_follow_vintage_time() -> None:
    rows = _imported_revisions(reverse_order=True)
    assert load.as_of(rows, V1, basis="vintage")["value"] == "100.0"  # type: ignore[index]
    at_v2 = load.as_of(rows, V2, basis="vintage")
    assert at_v2 is not None and at_v2["value"] == "101.5"
    assert at_v2["revises"] == {"value": "100.0", "first_observed_time": None, "vintage_time": V1_TEXT}
    at_v3 = load.as_of(rows, V3, basis="vintage")
    assert at_v3 is not None and at_v3["value"] == "102.0"
    assert at_v3["revises"] == {"value": "101.5", "first_observed_time": None, "vintage_time": V2_TEXT}


def test_random_imports_show_the_latest_vintage_and_no_later_time_in_revises() -> None:
    rng = Random(99)
    origin = datetime(2026, 11, 1, tzinfo=UTC)
    receipts = [origin + timedelta(days=d) for d in (10, 20, 40)]
    for _ in range(150):
        rows = []
        for order in range(rng.randrange(1, 7)):
            received = rng.choice(receipts)
            released = received - timedelta(days=rng.randrange(0, 12))
            drawn = rng.randrange(3)
            rows.append(_row(
                value=str(drawn),
                value_norm=float(drawn),
                first_observed_time=received.isoformat(),
                vintage_time=released.isoformat(),
                run_id=received.isoformat(),
                source_order=order,
            ))
        for day in range(0, 45, 3):
            t = origin + timedelta(days=day)
            known = [r for r in rows if datetime.fromisoformat(r["vintage_time"]) <= t]
            answer = load.as_of(rows, t, basis="vintage")
            if not known:
                assert answer is None
                continue
            # The release that came last wins; the receipt order decides between equal times.
            newest = max(
                known, key=lambda r: (r["vintage_time"], r["first_observed_time"], r["source_order"])
            )
            assert answer is not None
            assert (answer["value"], answer["value_norm"]) == (newest["value"], newest["value_norm"])
            if answer["revises"] is not None:
                assert answer["revises"]["value"] != answer["value"]
                assert datetime.fromisoformat(answer["revises"]["vintage_time"]) <= t
                received_text = answer["revises"]["first_observed_time"]
                assert received_text is None or datetime.fromisoformat(received_text) <= t


def test_older_vintage_imported_after_a_newer_one(tmp_path: Path) -> None:
    # Receipt order is 100.0 and then 101.0, but 101.0 is the older release.
    rows = [
        _row(value="100.0", value_norm=100.0, vintage_time=V2_TEXT, source_order=0),
        _row(value="101.0", value_norm=101.0, vintage_time=V1_TEXT, source_order=1),
    ]
    store = _write_store(tmp_path, rows)
    assert store.verify_manifest() == []
    assert load.as_of(rows, V1, basis="vintage")["value"] == "101.0"  # type: ignore[index]
    at_v2 = load.as_of(rows, V2, basis="vintage")
    assert at_v2 is not None and at_v2["value"] == "100.0"
    assert at_v2["revises"] == {"value": "101.0", "first_observed_time": None, "vintage_time": V1_TEXT}


def _collected(value: str, received: str, assumed: str | None = None) -> dict[str, Any]:
    return _row(
        value=value, value_norm=float(value), first_observed_time=received,
        assumed_available_time=assumed or received, run_id=received,
    )


def test_confirmation_does_not_move_an_import_before_its_release() -> None:
    rows = [
        _row(
            value="1", value_norm=1.0, first_observed_time="2026-11-20T00:00:00Z",
            vintage_time="2026-11-10T00:00:00Z", run_id="a",
        ),
        _collected("1", "2026-11-25T00:00:00Z", assumed="2026-11-01T00:00:00Z"),
    ]
    assert load.as_of(rows, datetime(2026, 11, 9, tzinfo=UTC), basis="vintage") is None
    days = load.daily(rows, date(2026, 11, 1), date(2026, 11, 30), decision_time=time(0, 0), basis="vintage")
    assert {r["known_from"] for r in days} == {None, "2026-11-10T00:00:00.000000Z"}


def test_confirmation_after_an_imported_release_brings_its_value_back() -> None:
    rows = [
        _collected("1", "2026-11-10T00:00:00Z"),
        _collected("1", "2026-11-20T00:00:00Z"),
        _row(
            value="2", value_norm=2.0, first_observed_time="2026-11-25T00:00:00Z",
            vintage_time="2026-11-15T00:00:00Z", run_id="z",
        ),
    ]
    for day, value in ((10, "1"), (14, "1"), (15, "2"), (19, "2"), (20, "1"), (30, "1")):
        answer = load.as_of(rows, datetime(2026, 11, day, 12, tzinfo=UTC), basis="vintage")
        assert answer is not None and answer["value"] == value, day


def test_daily_matches_as_of_for_random_mixed_histories() -> None:
    rng = Random(7)
    origin = datetime(2026, 11, 1, tzinfo=UTC)
    for _ in range(100):
        rows = []
        for order in range(rng.randrange(2, 7)):
            received = origin + timedelta(days=rng.randrange(5, 30))
            drawn = rng.randrange(2)
            released = None
            if rng.random() < 0.5:
                released = (received - timedelta(days=rng.randrange(10))).isoformat()
            rows.append(_row(
                value=str(drawn), value_norm=float(drawn), first_observed_time=received.isoformat(),
                assumed_available_time=(origin + timedelta(days=rng.randrange(30))).isoformat(),
                vintage_time=released, run_id=received.isoformat(), source_order=order,
            ))
        days = load.daily(
            rows, date(2026, 11, 1), date(2026, 12, 2), decision_time=time(0, 0), basis="vintage"
        )
        for offset, shown in enumerate(days):
            answer = load.as_of(rows, origin + timedelta(days=offset), basis="vintage")
            assert shown["value_norm"] == (None if answer is None else answer["value_norm"])


def test_precise_confirmation_beside_a_second_only_revision_beside_imported_rows() -> None:
    # A receipt without fractions of a second counts from the next second. A precise receipt of the
    # same value is known at its own time, as with basis "assumed".
    rows = [
        _row(value="1", value_norm=1.0, vintage_time=V1_TEXT),
        _row(
            value="2", value_norm=2.0, first_observed_time="2026-12-05T12:00:00Z",
            run_id="20261205T120000Z", backfill=False,
        ),
        _row(
            value="2", value_norm=2.0, first_observed_time="2026-12-05T12:00:00.500000Z",
            run_id="20261205T120000Z-500000-00000001", backfill=False,
        ),
    ]
    before = datetime(2026, 12, 5, 12, 0, 0, 499999, tzinfo=UTC)
    after = datetime(2026, 12, 5, 12, 0, 0, 500000, tzinfo=UTC)
    for basis in ("vintage", "assumed"):
        assert load.as_of(rows, before, basis=basis)["value"] == "1"
        assert load.as_of(rows, after, basis=basis)["value"] == "2"


def test_malformed_stored_validation_change_names_the_row() -> None:
    row = {
        **_row(vintage_time=V1_TEXT),
        "revises": {"value": "99.0", "first_observed_time": IMPORT_TIME},
        "validation_change": {
            "previous_first_observed_time": "not-a-timestamp",
        },
    }

    with pytest.raises(ValueError) as exc_info:
        load.as_of([row], IMPORT_DT, basis="vintage")

    message = str(exc_info.value)
    assert "previous_first_observed_time" in message
    assert f"event_time {EVENT_Q3!r}" in message
    assert f"first_observed_time {IMPORT_TIME!r}" in message
    assert "Invalid isoformat string" in message


@pytest.mark.parametrize("basis", ["vintage", "assumed", "observed"])
@pytest.mark.parametrize("vintage_time", [V1_TEXT, None])
def test_malformed_stored_revises_names_the_row(basis: str, vintage_time: str | None) -> None:
    row = {
        **_row(vintage_time=vintage_time),
        "revises": {"value": "9", "first_observed_time": "bogus"},
    }
    with pytest.raises(ValueError) as exc_info:
        load.as_of([row], IMPORT_DT + timedelta(days=1), basis=basis)
    message = str(exc_info.value)
    assert "invalid revises.first_observed_time" in message
    assert f"event_time {EVENT_Q3!r}" in message
    assert f"first_observed_time {IMPORT_TIME!r}" in message


def test_validation_change_follows_vintage_time_too() -> None:
    failed = {**_row(vintage_time=V1_TEXT, source_order=0), "validation": "fail", "issues": ["late"]}
    passed = {
        **_row(vintage_time=V2_TEXT, source_order=1),
        "validation_change": {
            "previous_validation": "fail", "previous_issues": ["late"],
            "previous_first_observed_time": IMPORT_TIME,
        },
    }
    change = {"previous_validation": "fail", "previous_issues": ["late"], "previous_vintage_time": V1_TEXT}
    at_v2 = load.as_of([failed, passed], V2, basis="vintage")
    assert at_v2 is not None and at_v2["revises"] is None
    assert at_v2["validation_change"] == {**change, "previous_first_observed_time": None}
    after_import = load.as_of([failed, passed], IMPORT_DT, basis="vintage")
    assert after_import is not None
    assert after_import["validation_change"] == {**change, "previous_first_observed_time": IMPORT_TIME}

    # Imported in the other order: the passed row is the older release and follows nothing.
    newer = {**failed, "vintage_time": V2_TEXT}
    older = {**passed, "vintage_time": V1_TEXT}
    at_v1 = load.as_of([newer, older], IMPORT_DT - timedelta(days=20), basis="vintage")
    assert at_v1 is not None and at_v1["validation"] == "ok"
    assert "validation_change" not in at_v1
    last = load.as_of([newer, older], IMPORT_DT, basis="vintage")
    assert last is not None and last["validation"] == "fail"
    assert last["validation_change"]["previous_validation"] == "ok"
    # The stored rows are not changed by a query.
    assert passed["validation_change"]["previous_first_observed_time"] == IMPORT_TIME

    # A single imported row whose predecessor is not loaded shows none: it may have come out first.
    for instant in (V2, IMPORT_DT):
        alone = load.as_of([passed], instant, basis="vintage")
        assert alone is not None and "validation_change" not in alone


def test_imported_row_does_not_revise_a_failed_row_that_came_out_later(tmp_path: Path) -> None:
    # The failed row was imported first, but it is the newer release. It is filtered out by default.
    failed = {
        **_row(value="999", value_norm=999.0, vintage_time=V2_TEXT, source_order=0),
        "validation": "fail", "issues": ["out of range"],
    }
    passed = {
        **_row(
            vintage_time=V1_TEXT, first_observed_time="2026-12-01T12:05:00.000000Z",
            run_id="20261201T120500Z-000000-00000001",
        ),
        "revises": {"value": "999", "first_observed_time": IMPORT_TIME},
    }
    # A row collected live is known only after its own receipt, so its stored predecessor stands.
    live = {
        **_collected("7", "2026-12-05T12:00:00.500000Z"),
        "revises": {"value": "999", "first_observed_time": IMPORT_TIME},
    }
    later_import = _row(
        value="8", value_norm=8.0, vintage_time="2026-12-08T00:00:00Z",
        first_observed_time="2026-12-09T00:00:00.500000Z", run_id="later",
    )
    store = _write_store(tmp_path, [failed, passed])
    loaded = load.rows(store, passed["series"])
    assert [row["value"] for row in loaded] == ["100.0"]
    after = IMPORT_DT + timedelta(days=5)
    shown = load.as_of(loaded, after, basis="vintage")
    assert shown is not None and shown["value"] == "100.0" and shown["revises"] is None
    alone = load.as_of([live, later_import], after, basis="vintage")
    assert alone is not None and alone["value"] == "7"
    assert alone["revises"] == live["revises"]


@pytest.mark.parametrize("bad_value", [12345, "2026-11-01T00:00:00", ""])
def test_query_names_the_row_with_an_unusable_vintage_time(tmp_path: Path, bad_value: Any) -> None:
    rows = [_row(vintage_time=bad_value, include_vintage_key=True)]
    message = r"invalid vintage_time in the row for event_time '2026-07-01.*verify"
    with pytest.raises(ValueError, match=message):
        load.as_of(rows, IMPORT_DT, basis="vintage")
    # The other bases do not read the field.
    assert load.as_of(rows, IMPORT_DT, basis="observed") is not None

    store = _write_store(tmp_path, rows)
    rc, _, err = _run_cli([
        "asof", "--store", str(store.root), "--series", "alfred.gdp.GDP",
        "--basis", "vintage", "--at", "2026-12-02T00:00:00Z",
    ])
    assert rc != 0
    assert "invalid vintage_time" in err and "Traceback" not in err


def test_mixed_series_imported_history_and_live_collection() -> None:
    live_time = "2026-12-10T09:00:00.000000Z"
    live_dt = datetime(2026, 12, 10, 9, 0, tzinfo=UTC)
    rows = [
        *_imported_revisions(),
        _row(
            event_time=EVENT_Q4,
            reference_period="2026-Q4",
            value="105.0",
            value_norm=105.0,
            first_observed_time=live_time,
            assumed_available_time=live_time,
            backfill=False,
            run_id="20261210T090000Z-000000-00000001",
            source_order=0,
        ),
    ]

    before_live = load.vintage_as_of(rows, live_dt - timedelta(seconds=1), basis="vintage")
    assert [(r["event_time"], r["value"]) for r in before_live] == [(EVENT_Q3, "102.0")]

    at_live = load.vintage_as_of(rows, live_dt, basis="vintage")
    assert [(r["event_time"], r["value"]) for r in at_live] == [
        (EVENT_Q3, "102.0"),
        (EVENT_Q4, "105.0"),
    ]
    assert all(r["basis"] == "vintage" and r["is_estimate"] is True for r in at_live)


def test_mixed_same_event_imported_and_live_transitions() -> None:
    # 1) Imported vintage followed by a live revision without vintage_time.
    live_rev_time = "2026-12-05T08:00:00.000000Z"
    live_rev_dt = datetime(2026, 12, 5, 8, 0, tzinfo=UTC)
    imp_then_live = [
        _row(value="10.0", value_norm=10.0, vintage_time="2026-11-01T00:00:00Z", source_order=0),
        _row(
            value="12.0",
            value_norm=12.0,
            first_observed_time=live_rev_time,
            assumed_available_time=live_rev_time,
            backfill=False,
            run_id="20261205T080000Z-000000-00000001",
        ),
    ]
    assert load.as_of(imp_then_live, live_rev_dt - timedelta(seconds=1), basis="vintage")["value"] == "10.0"  # type: ignore[index]
    at_live_rev = load.as_of(imp_then_live, live_rev_dt, basis="vintage")
    assert at_live_rev is not None and at_live_rev["value"] == "12.0"
    assert at_live_rev["revises"] == {
        "value": "10.0", "first_observed_time": IMPORT_TIME, "vintage_time": "2026-11-01T00:00:00Z",
    }

    # 2) Live observation collected before a later historical import for the same event.
    early_live = "2026-11-20T09:00:00.000000Z"
    early_live_dt = datetime(2026, 11, 20, 9, 0, tzinfo=UTC)
    live_then_imp = [
        _row(
            value="10.0",
            value_norm=10.0,
            first_observed_time=early_live,
            assumed_available_time=early_live,
            backfill=False,
            run_id="20261120T090000Z-000000-00000001",
        ),
        _row(
            value="9.0",
            value_norm=9.0,
            first_observed_time=IMPORT_TIME,
            vintage_time="2026-11-01T00:00:00Z",
            run_id="20261201T120000Z-000000-00000002",
        ),
    ]
    at_imp = load.as_of(live_then_imp, datetime(2026, 11, 1, 0, 0, tzinfo=UTC), basis="vintage")
    assert at_imp is not None and at_imp["value"] == "9.0"
    at_live = load.as_of(live_then_imp, early_live_dt, basis="vintage")
    assert at_live is not None and at_live["value"] == "10.0"
    # The import came after this instant, so its receipt time is not shown yet.
    assert at_live["revises"] == {
        "value": "9.0", "first_observed_time": None, "vintage_time": "2026-11-01T00:00:00Z",
    }

    # 3) Live same-value confirmation alongside an imported vintage keeps the earlier vintage_time.
    confirm_time = "2026-12-03T10:00:00.000000Z"
    with_confirm = [
        _row(value="10.0", value_norm=10.0, vintage_time="2026-11-01T00:00:00Z"),
        _row(
            value="10.0",
            value_norm=10.0,
            first_observed_time=confirm_time,
            assumed_available_time=confirm_time,
            backfill=False,
            run_id="20261203T100000Z-000000-00000001",
        ),
    ]
    daily_confirm = load.daily(
        with_confirm,
        date(2026, 11, 1),
        date(2026, 12, 4),
        decision_time=time(0, 0),
        basis="vintage",
    )
    assert daily_confirm[0]["value_norm"] == 10.0
    assert daily_confirm[0]["known_from"] == "2026-11-01T00:00:00.000000Z"
    assert daily_confirm[-1]["known_from"] == "2026-11-01T00:00:00.000000Z"


def test_store_without_vintage_time_matches_assumed() -> None:
    rows = [
        _row(
            event_time=EVENT_Q3,
            value="10.0",
            value_norm=10.0,
            first_observed_time="2026-11-05T12:00:00.000000Z",
            assumed_available_time="2026-11-01T00:00:00.000000Z",
            source_order=0,
        ),
        _row(
            event_time=EVENT_Q3,
            value="11.0",
            value_norm=11.0,
            first_observed_time="2026-11-06T12:00:00.000000Z",
            assumed_available_time="2026-11-01T00:00:00.000000Z",
            run_id="20261106T120000Z-000000-00000001",
            source_order=0,
        ),
    ]
    for instant in (
        datetime(2026, 10, 31, 23, 59, tzinfo=UTC),
        datetime(2026, 11, 1, 0, 0, tzinfo=UTC),
        datetime(2026, 11, 5, 12, 0, tzinfo=UTC),
        datetime(2026, 11, 6, 12, 0, tzinfo=UTC),
    ):
        ass_single = load.as_of(rows, instant, basis="assumed")
        vin_single = load.as_of(rows, instant, basis="vintage")
        if ass_single is None:
            assert vin_single is None
        else:
            assert vin_single is not None
            assert vin_single["basis"] == "vintage"
            assert vin_single["is_estimate"] is True
            assert {k: v for k, v in vin_single.items() if k != "basis"} == {
                k: v for k, v in ass_single.items() if k != "basis"
            }
        ass_hist = load.vintage_as_of(rows, instant, basis="assumed")
        vin_hist = load.vintage_as_of(rows, instant, basis="vintage")
        assert [
            {k: v for k, v in r.items() if k != "basis"} for r in vin_hist
        ] == [{k: v for k, v in r.items() if k != "basis"} for r in ass_hist]

    ass_daily = load.daily(rows, date(2026, 10, 31), date(2026, 11, 7), time(12, 0), basis="assumed")
    vin_daily = load.daily(rows, date(2026, 10, 31), date(2026, 11, 7), time(12, 0), basis="vintage")
    assert all(r["basis"] == "vintage" and r["is_estimate"] is True for r in vin_daily)
    assert [
        {k: v for k, v in r.items() if k != "basis"} for r in vin_daily
    ] == [{k: v for k, v in r.items() if k != "basis"} for r in ass_daily]


def test_verify_accepts_valid_vintage_time_values(tmp_path: Path) -> None:
    rows = [
        _row(value="1", value_norm=1.0, vintage_time="2026-10-30T23:59:59Z", source_order=0),
        _row(value="2", value_norm=2.0, vintage_time="2026-12-01T07:00:00-05:00", source_order=1),
        _row(value="3", value_norm=3.0, vintage_time=None, include_vintage_key=True, source_order=2),
        _row(value="4", value_norm=4.0, include_vintage_key=False, source_order=3),
    ]
    store = _write_store(tmp_path, rows)
    assert store.verify_manifest() == []
    rc, out, _ = _run_cli(["verify", "--store", str(store.root)])
    assert rc == 0
    assert "manifest ok" in out


@pytest.mark.parametrize(
    ("bad_value", "expected_fragment"),
    [
        ("2026-12-01T12:00:00.000001Z", "is after first_observed_time"),
        ("2026-12-01T14:00:00+01:00", "is after first_observed_time"),
        ("2026-11-01T00:00:00", "naive timestamp"),
        ("", "expected timezone-aware ISO-8601 string"),
        (12345, "expected timezone-aware ISO-8601 string"),
    ],
)
def test_verify_refuses_invalid_or_future_vintage_time(
    tmp_path: Path, bad_value: Any, expected_fragment: str
) -> None:
    row = _row(vintage_time=bad_value, include_vintage_key=True)
    store = _write_store(tmp_path, [row])
    problems = store.verify_manifest()
    assert any("vintage_time" in p and expected_fragment in p for p in problems), problems
    rc, out, _ = _run_cli(["verify", "--store", str(store.root)])
    assert rc == 1
    assert "vintage_time" in out
    assert "Traceback" not in out


def test_hydrate_receipt_does_not_inherit_vintage_time_and_verify_checks_receipts(tmp_path: Path) -> None:
    base = _row(value="10.0", value_norm=10.0, vintage_time="2026-11-01T00:00:00Z", source_order=0)
    live_receipt = {
        "schema": store_module.SCHEMA_VERSION,
        "series": base["series"],
        "event_time": base["event_time"],
        "first_observed_time": "2026-12-02T09:00:00.000000Z",
        "assumed_available_time": "2026-12-02T09:00:00.000000Z",
        "backfill": False,
        "backfill_provenance": None,
        "endpoint": base["endpoint"],
        "raw": base["raw"],
        "run_id": "20261202T090000Z-000000-00000001",
        "source_order": 0,
        "base_run_id": base["run_id"],
        "base_source_order": base["source_order"],
    }
    hydrated = hydrate_receipt(live_receipt, base)
    assert "vintage_time" not in hydrated

    bad_receipt = {**live_receipt, "vintage_time": "2026-12-02T09:00:01.000000Z"}
    store = _write_store(tmp_path, [base], receipt_rows=[bad_receipt])
    problems = store.verify_manifest()
    assert any(
        "vintage_time" in p and "first_observed_time" in p and "receipts/" in p for p in problems
    ), problems


def test_cli_asof_supports_basis_vintage(tmp_path: Path) -> None:
    store = _write_store(tmp_path, _imported_revisions())

    rc, out, _ = _run_cli([
        "asof", "--store", str(store.root), "--series", "alfred.gdp.GDP",
        "--basis", "vintage", "--at", "2026-11-26T00:00:00Z",
    ])
    assert rc == 0
    doc = json.loads(out)
    assert (doc["value"], doc["basis"], doc["is_estimate"]) == ("101.5", "vintage", True)

    rc, out, _ = _run_cli([
        "asof", "--store", str(store.root), "--series", "alfred.gdp.GDP",
        "--basis", "vintage", "--at", "2026-12-01T10:00:00Z", "--history",
    ])
    assert rc == 0
    hist = json.loads(out)
    assert len(hist) == 1
    assert (hist[0]["value"], hist[0]["basis"], hist[0]["is_estimate"]) == ("102.0", "vintage", True)

    rc, out, _ = _run_cli([
        "asof", "--store", str(store.root), "--series", "alfred.gdp.GDP",
        "--basis", "vintage", "--start", "2026-10-30", "--end", "2026-12-02", "--daily-at", "00:00",
    ])
    assert rc == 0
    csv_lines = [line for line in out.splitlines() if not line.startswith("#")]
    parsed = {r["decision_time"][:10]: r for r in csv.DictReader(csv_lines)}
    assert parsed["2026-10-31"]["value_norm"] == "100.0"
    assert parsed["2026-11-26"]["value_norm"] == "101.5"
    assert parsed["2026-12-02"]["value_norm"] == "102.0"
    assert all(r["basis"] == "vintage" and r["is_estimate"] == "True" for r in parsed.values())


def test_pandas_as_of_join_vintage_basis() -> None:
    pd = pytest.importorskip("pandas")
    from vintagelog.pandas import as_of_join

    live_time = "2026-12-10T09:00:00.000000Z"
    rows = [
        *_imported_revisions(),
        _row(
            event_time=EVENT_Q4,
            reference_period="2026-Q4",
            value="105.0",
            value_norm=105.0,
            first_observed_time=live_time,
            assumed_available_time=live_time,
            backfill=False,
            run_id="20261210T090000Z-000000-00000001",
        ),
    ]
    dates = pd.DatetimeIndex([
        V1 - timedelta(seconds=1),
        V1,
        V2,
        V3,
        datetime(2026, 12, 10, 9, 0, tzinfo=UTC),
    ])
    frame = pd.DataFrame(index=dates)
    joined = as_of_join(frame, rows, basis="vintage")
    assert joined["is_estimate"].all()
    for t, value in zip(dates, joined["value_norm"], strict=True):
        expected = load.as_of(rows, t.to_pydatetime(), basis="vintage")
        if expected is None:
            assert pd.isna(value)
        else:
            assert value == expected["value_norm"]
