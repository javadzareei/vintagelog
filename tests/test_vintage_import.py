"""Tests for the CSV historical-vintage importer (``vintagelog import vintages``)."""

from __future__ import annotations

import gzip
import json
import subprocess
import sys
from pathlib import Path

import pytest

from vintagelog.load import rows, vintage_as_of
from vintagelog.store import Store
from vintagelog.vintages import VintageImportError, import_vintages

ATTRIBUTION = "Example Statistics Office"
TERMS = "https://example.org/terms"


def make_csv(tmp_path: Path, body: str) -> Path:
    p = tmp_path / "vintages.csv"
    p.write_text(body, encoding="utf-8")
    return p


BASE = (
    "period,published,value\n"
    "2024-01-31,2024-02-13,101.5\n"
    "2024-02-29,2024-03-12,NA\n"
    "2024-01-31,2024-03-20,99.0\n"
)


def do_import(tmp_path: Path, body: str = BASE, **overrides) -> Store:
    csv_path = make_csv(tmp_path, body)
    store = Store(tmp_path / "store")
    import_vintages(
        store,
        csv_path,
        source=overrides.get("source", "gdp-history"),
        series=overrides.get("series", "GDP"),
        period_column=overrides.get("period_column", "period"),
        vintage_column=overrides.get("vintage_column", "published"),
        value_column=overrides.get("value_column", "value"),
        terms_url=TERMS,
        attribution=ATTRIBUTION,
        release_time=overrides.get("release_time"),
        release_tz=overrides.get("release_tz", "UTC"),
    )
    return store


def do_import_kwargs(tmp_path: Path, **overrides) -> dict:
    return dict(
        source=overrides.get("source", "gdp-history"),
        series=overrides.get("series", "GDP"),
        period_column="period",
        vintage_column="published",
        value_column="value",
        terms_url=TERMS,
        attribution=ATTRIBUTION,
        release_time=overrides.get("release_time"),
        release_tz=overrides.get("release_tz", "UTC"),
    )


def test_import_end_to_end_and_verify(tmp_path: Path) -> None:
    store = do_import(tmp_path)
    assert store.verify_manifest() == []
    assert store.verify_consistency() == []
    series = "gdp-history.GDP"
    # Before the end of the publication day nothing is known.
    assert vintage_as_of(rows(store, series), _at("2024-02-13T12:00:00Z"), basis="vintage") == []
    known = vintage_as_of(rows(store, series), _at("2024-02-14T00:00:00Z"), basis="vintage")
    assert [r["value"] for r in known] == [101.5]
    known = vintage_as_of(rows(store, series), _at("2024-03-25T00:00:00Z"), basis="vintage")
    assert [r["value"] for r in known] == [99.0]
    assert known[-1]["revises"]["value"] == 101.5
    assert known[-1]["backfill_provenance"] == "provider_vintage"
    assert known[-1]["is_estimate"] is True


def _at(text: str):
    from vintagelog._time import parse_utc

    return parse_utc(text)


def test_publication_day_is_end_of_day_in_release_tz(tmp_path: Path) -> None:
    store = do_import(tmp_path)
    row = next(r for r in store.observations("gdp-history") if r["source_order"] == 0)
    # 2024-02-13 published as a bare day: end of that UTC day, never earlier.
    assert row["vintage_time"] == "2024-02-13T23:59:59.000000Z"

    store2 = do_import(
        tmp_path,
        release_tz="+02:00",
        release_time="08:30",
        source="gdp2",
        series="GDP",
    )
    row2 = next(r for r in store2.observations("gdp2") if r["source_order"] == 0)
    # 08:30 in +02:00 on the publication day.
    assert row2["vintage_time"] == "2024-02-13T06:30:00.000000Z"


def test_receipt_times_and_raw_file(tmp_path: Path) -> None:
    store = do_import(tmp_path)
    for row in store.observations("gdp-history"):
        assert row["first_observed_time"] == row["available_time"] == row["collected_time"]
        assert row["backfill"] is True
        assert row["backfill_provenance"] == "provider_vintage"
        # vintage_time must not sit after first_observed_time (import time).
        assert row["vintage_time"] < row["first_observed_time"]
        rel = row["raw"]["path"]
        raw_bytes = (store.root / rel).read_bytes()
        assert gzip.decompress(raw_bytes) == make_csv(tmp_path, BASE).read_bytes()


def test_same_file_again_adds_nothing(tmp_path: Path) -> None:
    csv_path = make_csv(tmp_path, BASE)
    store = Store(tmp_path / "store")
    kwargs = dict(
        source="gdp-history",
        series="GDP",
        period_column="period",
        vintage_column="published",
        value_column="value",
        terms_url=TERMS,
        attribution=ATTRIBUTION,
    )
    first = import_vintages(store, csv_path, **kwargs)
    assert first.imported == 3
    manifest_before = (store.root / "manifest.json").read_text(encoding="utf-8")
    second = import_vintages(store, csv_path, **kwargs)
    assert second.imported == 0
    assert second.already_there == 3
    assert (store.root / "manifest.json").read_text(encoding="utf-8") == manifest_before


def test_newer_file_adds_only_what_is_new(tmp_path: Path) -> None:
    csv_path = make_csv(tmp_path, BASE)
    store = Store(tmp_path / "store")
    kwargs = dict(
        source="gdp-history",
        series="GDP",
        period_column="period",
        vintage_column="published",
        value_column="value",
        terms_url=TERMS,
        attribution=ATTRIBUTION,
    )
    import_vintages(store, csv_path, **kwargs)
    before = len(list(store.observations("gdp-history")))
    newer = BASE.replace("101.5", "101.5") + "2024-02-29,2024-04-10,102.5\n"
    result = import_vintages(store, make_csv(tmp_path, newer), **kwargs)
    assert result.imported == 1
    assert result.already_there == 3
    assert len(list(store.observations("gdp-history"))) == before + 1


def test_conflicting_value_for_same_period_and_publication_stops(tmp_path: Path) -> None:
    store = do_import(tmp_path)
    conflicting = "period,published,value\n2024-01-31,2024-03-20,55.0\n"
    with pytest.raises(VintageImportError) as excinfo:
        do_import(tmp_path, conflicting)
    assert "the value 55.0" in str(excinfo.value)
    assert "record 2 of the store has 99.0" in str(excinfo.value)
    # The store is unchanged: no new rows, manifest still consistent.
    assert store.verify_manifest() == []


def test_missing_value_is_stored_and_marked(tmp_path: Path) -> None:
    store = do_import(tmp_path)
    missing = [r for r in store.observations("gdp-history") if r["validation"] == "fail"]
    assert len(missing) == 1
    assert missing[0]["issues"] == ["missing_or_not_numeric"]
    assert missing[0]["value_norm"] is None
    assert missing[0]["value"] == "NA"


def test_interrupted_import_leaves_store_unchanged(tmp_path: Path) -> None:
    csv_path = make_csv(tmp_path, BASE)
    store = Store(tmp_path / "store")
    store.initialize() if hasattr(store, "initialize") else None

    def boom(*args, **kwargs):
        raise KeyboardInterrupt

    original = store.commit_source_obs
    store.commit_source_obs = boom
    with pytest.raises(KeyboardInterrupt):
        import_vintages(
            store,
            csv_path,
            source="gdp-history",
            series="GDP",
            period_column="period",
            vintage_column="published",
            value_column="value",
            terms_url=TERMS,
            attribution=ATTRIBUTION,
        )
    store.commit_source_obs = original
    # Nothing half-written: a fresh Store sees a consistent (possibly empty) store.
    fresh = Store(tmp_path / "store")
    assert fresh.verify_consistency() == []
    assert list(fresh.observations("gdp-history")) == []


def test_bad_column_and_bad_series_stop_before_writing(tmp_path: Path) -> None:
    with pytest.raises(VintageImportError) as excinfo:
        do_import(tmp_path, period_column="nope")
    assert "no column 'nope'" in str(excinfo.value)
    with pytest.raises(ValueError):  # VintageImportError is a ValueError
        do_import(tmp_path, source="bad/source", series="GDP")


def test_future_publication_stops(tmp_path: Path) -> None:
    body = "period,published,value\n2030-01-31,2099-01-01,5.0\n"
    with pytest.raises(VintageImportError) as excinfo:
        do_import(tmp_path, body)
    assert "in the future" in str(excinfo.value)


def test_release_tz_refuses_named_zone(tmp_path: Path) -> None:
    with pytest.raises(VintageImportError) as excinfo:
        do_import(tmp_path, release_tz="America/New_York")
    assert "fixed UTC offset" in str(excinfo.value)


def test_cli_import_then_asof(tmp_path: Path) -> None:
    csv_path = make_csv(tmp_path, BASE)
    store_dir = tmp_path / "store"
    run = [
        sys.executable,
        "-m",
        "vintagelog",
        "import",
        "vintages",
        str(csv_path),
        "--store",
        str(store_dir),
        "--source",
        "gdp-history",
        "--series",
        "GDP",
        "--period-column",
        "period",
        "--vintage-column",
        "published",
        "--value-column",
        "value",
        "--terms-url",
        TERMS,
        "--attribution",
        ATTRIBUTION,
    ]
    out = subprocess.run(run, capture_output=True, text=True, check=True)
    assert "imported 3 rows for GDP" in out.stdout
    assert "(vintages 2024-02-13 to 2024-03-20)" in out.stdout
    assert subprocess.run(
        [sys.executable, "-m", "vintagelog", "verify", "--store", str(store_dir)],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip() == "manifest ok"
    asof = subprocess.run(
        [
            sys.executable,
            "-m",
            "vintagelog",
            "asof",
            "--store",
            str(store_dir),
            "--series",
            "gdp-history.GDP",
            "--at",
            "2024-03-25T00:00:00Z",
            "--basis",
            "vintage",
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    doc = json.loads(asof.stdout)
    assert doc["value"] == 99.0
    assert doc["attribution"] == ATTRIBUTION
    assert doc["is_estimate"] is True


def test_non_finite_numbers_are_treated_as_missing(tmp_path: Path) -> None:
    store = do_import(tmp_path)
    extra = (
        "period,published,value\n"
        "2024-02-28,2024-04-20,nan\n"
        "2024-02-28,2024-04-21,inf\n"
        "2024-02-28,2024-04-22,1_000\n"
    )
    result = import_vintages(store, make_csv(tmp_path, extra), **do_import_kwargs(tmp_path))
    assert result.imported == 3
    rows = [r for r in store.observations("gdp-history") if r["published_time"].startswith("2024-04-2")]
    assert all(r["validation"] == "fail" and r["value_norm"] is None for r in rows)


def test_naive_publication_time_uses_release_tz(tmp_path: Path) -> None:
    kwargs = do_import_kwargs(tmp_path)
    kwargs["release_tz"] = "-05:00"
    store = do_import(tmp_path)
    extra = "period,published,value\n2024-01-31,2024-02-13 08:30,80.0\n"
    result = import_vintages(store, make_csv(tmp_path, extra), **kwargs)
    rows = [r for r in store.observations("gdp-history") if r["value"] == 80.0]
    assert rows[0]["published_time"].startswith("2024-02-13T13:30:00")


def test_bad_dates_and_options_come_back_with_our_own_text(tmp_path: Path) -> None:
    store = do_import(tmp_path)
    bad = "period,published,value\n2024-02-31,2024-04-10,90.0\n"
    with pytest.raises(VintageImportError) as excinfo:
        do_import(tmp_path, bad)
    assert "line 2" in str(excinfo.value)
    assert "not a real date" in str(excinfo.value)
    with pytest.raises(VintageImportError) as excinfo:
        do_import(tmp_path, release_tz="+99:00")
    assert "--release-tz" in str(excinfo.value)
    assert "not a real UTC offset" in str(excinfo.value)
    # A release time with leading blanks now works instead of dying on int().
    result = do_import(tmp_path, release_time=" 08:30")
    assert store.verify_manifest() == []


def test_two_missing_spellings_for_one_publication_do_not_stop(tmp_path: Path) -> None:
    store = do_import(tmp_path)
    more = "period,published,value\n2024-02-29,2024-03-12,.\n"
    result = import_vintages(store, make_csv(tmp_path, more), **do_import_kwargs(tmp_path))
    assert result.already_there == 1 and result.imported == 0


def test_two_lines_of_one_file_with_different_values_name_both_lines(tmp_path: Path) -> None:
    store = do_import(tmp_path)
    more = "period,published,value\n2024-01-31,2024-04-10,10.0\n2024-01-31,2024-04-10,11.0\n"
    with pytest.raises(VintageImportError) as excinfo:
        import_vintages(store, make_csv(tmp_path, more), **do_import_kwargs(tmp_path))
    text = str(excinfo.value)
    assert "line 3" in text and "line 2 of the file" in text and "10.0" in text


def test_a_source_the_collectors_fetch_is_refused(tmp_path: Path) -> None:
    store = Store(tmp_path / "store")
    doc = store.status()
    doc.setdefault("sources", {})["bls-cps"] = {"consecutive_failures": 0, "kind": "collector"}
    store.write_json("status.json", doc)
    other = make_csv(tmp_path, BASE)
    with pytest.raises(VintageImportError) as excinfo:
        import_vintages(store, other, **{**do_import_kwargs(tmp_path), "source": "bls-cps"})
    assert "already collected" in str(excinfo.value)
