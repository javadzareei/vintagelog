"""The optional index must produce the same results as a committed read."""

import shutil
from datetime import UTC, date, datetime, time
from pathlib import Path

import pytest

from vintagelog import load
from vintagelog.cache import QueryCache
from vintagelog.store import Store, StoreIntegrityError


@pytest.fixture
def store(tmp_path: Path) -> Store:
    example = Path(__file__).resolve().parents[1] / "examples/quickstart-store"
    return Store(shutil.copytree(example, tmp_path / "store"))


def test_cached_queries_match_jsonl(store: Store, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    series = "demo.index"
    rows = load.rows(store, series)
    QueryCache(store, tmp_path).rebuild()
    assert store.verify_manifest() == []
    cache = QueryCache(store, tmp_path)
    monkeypatch.setattr(store, "observations", lambda: pytest.fail("cache hit scanned JSONL"))
    for basis in load.BASES:
        for day in range(3, 8):
            t = datetime(2026, 11, day, 13, tzinfo=UTC)
            assert cache.as_of(series, t, basis) == load.as_of(rows, t, basis)
            assert cache.vintage_as_of(series, t, basis) == load.vintage_as_of(rows, t, basis)
        args = date(2026, 11, 3), date(2026, 11, 7), time(13), basis
        assert cache.daily(series, *args) == load.daily(rows, *args)
    assert cache.as_of("other", t) is None


def test_cache_requires_current_commit(store: Store, tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="outside"):
        QueryCache(store, store.root / "cache")
    cache = QueryCache(store, tmp_path)
    now = datetime(2026, 12, 1, tzinfo=UTC)
    with pytest.raises(StoreIntegrityError, match="rebuild"):
        cache.as_of("demo.index", now)
    assert not cache.path.exists()
    cache.rebuild()
    store.write_manifest(now.isoformat(), "new")
    with pytest.raises(StoreIntegrityError, match="rebuild"):
        cache.as_of("demo.index", now)
    cache.rebuild()
    assert cache.as_of("demo.index", now)["value"] == "45"
    store.obs_files()[0].write_bytes(b"")
    with pytest.raises(StoreIntegrityError, match="digest"):
        cache.rebuild()
    assert cache.as_of("demo.index", now)["value"] == "45"
    cache.path.write_bytes(b"broken")
    with pytest.raises(StoreIntegrityError, match="rebuild"):
        cache.as_of("demo.index", now)


def test_cache_hydrates_confirmations_and_filters_failures(store: Store, tmp_path: Path) -> None:
    original = next(store.observations())
    at = "2026-12-01T00:00:00.000000Z"
    receipt = dict(original, run_id="repeat", first_observed_time=at, base_run_id=original["run_id"])
    store.append_receipts("demo_index", "2026-12", [receipt])
    failed = dict(original, run_id="bad", validation="fail", event_time=at)
    store.append_obs("demo_index", "2026-12", [failed])
    store.write_manifest(at, None)
    QueryCache(store, tmp_path).rebuild()
    for include_failed, expected in ((False, "repeat"), (True, "bad")):
        cache = QueryCache(store, tmp_path, include_failed=include_failed)
        assert cache.as_of("demo.index", datetime.fromisoformat(at))["run_id"] == expected
