"""Durability and snapshot-consistency checks for the store."""

from __future__ import annotations

import errno
import json
import os
import shutil
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from tests.fixtures import Clock, FakeFetcher, fng_body, make_test_registry
from vintagelog import cli, collect, load
from vintagelog import store as store_module
from vintagelog.store import Store, StoreIntegrityError

EXAMPLES = Path(__file__).resolve().parents[1] / "examples"
NOW = datetime(2026, 11, 7, 12, 0, tzinfo=UTC)
T0 = datetime(2026, 1, 2, 12, 0, 0, tzinfo=UTC)


@pytest.fixture
def seeded_store(tmp_path: Path) -> Path:
    return shutil.copytree(EXAMPLES / "quickstart-store", tmp_path / "store")


def _record_fsyncs(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    synced: list[int] = []
    real_fsync = os.fsync

    def fsync(fd: int) -> None:
        synced.append(os.fstat(fd).st_ino)
        real_fsync(fd)

    monkeypatch.setattr(os, "fsync", fsync)
    return synced


def test_transaction_writes_flush_files_and_directory_entries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "store"
    store = Store(root)
    synced = _record_fsyncs(monkeypatch)
    with store.transaction():
        store.write_text("notes/a.md", "hello\n")
        store.write_manifest("2026-11-07T12:00:00Z", None)

    for path in (root / "notes/a.md", root / "manifest.json", root / "notes", root):
        assert path.stat().st_ino in synced, path
    assert not (root / ".vintagelog-txn").exists()


def test_raw_archive_without_hard_links_accepts_an_identical_copy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = Store(tmp_path / "store")
    body = b'{"value": 1}'
    rel, _ = store.raw_rel_path("demo", "20261107T120000Z", body, backfill=False)
    target = store.root / rel

    def link_after_copy_appeared(src: str | os.PathLike[str], dst: str | os.PathLike[str]) -> None:
        shutil.copyfile(src, dst)
        raise PermissionError(errno.EPERM, "hard links not allowed")

    monkeypatch.setattr(os, "link", link_after_copy_appeared)
    assert store.write_raw("demo", "20261107T120000Z", body, backfill=False)[0] == rel
    assert target.is_file()
    assert not list(target.parent.glob("*.tmp"))


def test_raw_archive_without_hard_links_rejects_a_different_copy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = Store(tmp_path / "store")
    body = b'{"value": 1}'
    rel, _ = store.raw_rel_path("demo", "20261107T120000Z", body, backfill=False)

    def link_after_other_copy_appeared(src: str | os.PathLike[str], dst: str | os.PathLike[str]) -> None:
        Path(dst).write_bytes(store_module._deterministic_gzip(b'{"value": 2}'))
        raise PermissionError(errno.EPERM, "hard links not allowed")

    monkeypatch.setattr(os, "link", link_after_other_copy_appeared)
    with pytest.raises(StoreIntegrityError, match="does not match"):
        store.write_raw("demo", "20261107T120000Z", body, backfill=False)


def test_manifest_entry_comes_from_one_read(tmp_path: Path) -> None:
    path = tmp_path / "rows.jsonl"
    long_line = json.dumps({"pad": "x" * 70_000})
    path.write_bytes(f'{{"a":1}}\n\n  \n{long_line}\n{{"b":2}}'.encode())

    entry = store_module._scan_file_entry(path, count_rows=True)

    assert entry == {
        "bytes": path.stat().st_size,
        "sha256": store_module.sha256_file(path),
        "rows": store_module._count_jsonl_rows(path),
    }
    assert entry["rows"] == 3
    assert "rows" not in store_module._scan_file_entry(path, count_rows=False)


def test_write_manifest_does_not_read_files_a_second_time(
    seeded_store: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    before = json.loads((seeded_store / "manifest.json").read_text(encoding="utf-8"))["files"]

    def second_read(path: Path) -> None:
        raise AssertionError(f"second read of {path}")

    monkeypatch.setattr(store_module, "sha256_file", second_read)
    monkeypatch.setattr(store_module, "_count_jsonl_rows", second_read)
    doc = Store(seeded_store).write_manifest("2026-11-08T12:00:00Z", None)
    assert doc["files"] == before


def test_runs_inside_a_committed_query_read_only_committed_logs(seeded_store: Path) -> None:
    store = Store(seeded_store)
    committed = list(store.runs())
    extra = seeded_store / "runs" / "2026-12.jsonl"
    extra.write_text(json.dumps({"run_id": "uncommitted"}) + "\n", encoding="utf-8")

    assert len(list(store.runs())) == len(committed) + 1
    assert store.committed_query(lambda: list(store.runs())) == committed


def test_runs_inside_a_committed_query_reject_a_changed_log(seeded_store: Path) -> None:
    store = Store(seeded_store)
    log = seeded_store / "runs" / "2026-11.jsonl"
    log.write_text(log.read_text(encoding="utf-8") + json.dumps({"run_id": "x"}) + "\n", encoding="utf-8")

    with pytest.raises(StoreIntegrityError, match="committed manifest digest"):
        store.committed_query(lambda: list(store.runs()))


def test_check_reads_one_committed_snapshot(
    seeded_store: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    status = seeded_store / "status.json"
    doc = json.loads(status.read_text(encoding="utf-8"))
    doc["tampered"] = True
    status.write_text(json.dumps(doc), encoding="utf-8")

    assert cli.main(["check", "--store", str(seeded_store), "--read-timeout", "1"]) == 2
    assert "status.json does not match its committed manifest digest" in capsys.readouterr().err


def test_reads_without_posix_locks_still_verify_every_file(
    seeded_store: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(store_module, "fcntl", None)
    store = Store(seeded_store)
    assert load.as_of(load.rows(store, "demo.index"), NOW)["value"] == "45"

    obs = next((seeded_store / "obs").rglob("*.jsonl"))
    obs.write_text(obs.read_text(encoding="utf-8").replace('"45"', '"46"'), encoding="utf-8")
    with pytest.raises(StoreIntegrityError, match="committed manifest digest"):
        load.rows(store, "demo.index")


def test_duplicate_run_id_and_source_order_is_rejected(seeded_store: Path) -> None:
    store = Store(seeded_store)
    obs = next((seeded_store / "obs").rglob("*.jsonl"))
    first = obs.read_text(encoding="utf-8").splitlines()[0]
    obs.write_text(obs.read_text(encoding="utf-8") + first + "\n", encoding="utf-8")

    with pytest.raises(StoreIntegrityError, match="duplicate run_id/source_order"):
        list(store.observations())
    with pytest.raises(StoreIntegrityError, match="duplicate run_id/source_order"):
        store.receipt_index(obs.parent.name)
    assert any("duplicate run_id/source_order" in p for p in store.verify_consistency())


def _write_legacy_store(root: Path, rows: list[tuple[str, str]], schema: int = 1) -> Store:
    """Write one legacy run that stored several days, as schema-1 collectors did (no source_order)."""
    store = Store(root)
    run_id = "20260102T120000Z"
    body = fng_body(T0, [int(value) for _, value in rows])
    raw_rel = f"raw/altme_fng/2026-01/{run_id}.json.gz"
    (root / raw_rel).parent.mkdir(parents=True)
    (root / raw_rel).write_bytes(store_module._deterministic_gzip(body))
    lines = []
    for event_time, value in rows:
        row = {
            "schema": schema, "dataset": "vintagelog", "source": "altme_fng", "provider": "Alternative.me",
            "endpoint": "https://example.test/fng", "series": "altme.fng", "asset": "market:crypto",
            "event_time": event_time, "reference_period": None, "published_time": None,
            "collected_time": "2026-01-02T12:00:00Z", "first_observed_time": "2026-01-02T12:00:00Z",
            "available_time": "2026-01-02T12:00:00Z", "assumed_available_time": "2026-01-02T12:00:00Z",
            "backfill": False, "unit": "index_0_100", "value": value, "unit_norm": "index_0_100",
            "value_norm": float(value), "freshness_s": 0.0, "validation": "ok", "issues": [],
            "revises": None, "raw": {"path": raw_rel, "sha256": store_module.sha256_bytes(body)},
            "run_id": run_id, "collector_commit": None, "extra": {},
        }
        lines.append(json.dumps(row, sort_keys=True) + "\n")
    (root / "obs/altme_fng").mkdir(parents=True)
    (root / "obs/altme_fng/2026-01.jsonl").write_text("".join(lines), encoding="utf-8")
    with store.lock():
        store.write_manifest("2026-01-02T12:00:01Z", None)
    return store


def test_schema1_run_with_several_rows_stays_readable_and_collectable(tmp_path: Path) -> None:
    root = tmp_path / "store"
    store = _write_legacy_store(root, [("2026-01-02T00:00:00Z", "40"), ("2026-01-01T00:00:00Z", "38")])

    assert store.verify_manifest() == []
    assert sorted(r["value"] for r in load.rows(store, "altme.fng")) == ["38", "40"]

    # A newer run confirms both legacy values. Each confirmation must stay tied to its own day.
    registry = make_test_registry()
    clock = Clock(T0 + timedelta(hours=1))
    collect.run(
        root,
        registry,
        sources=["altme_fng"],
        backfill=False,
        trigger="manual",
        collector_commit="abc",
        fetcher=FakeFetcher(clock, {registry["altme_fng"].url: (200, fng_body(T0, [40, 38]))}),
        now=clock,
    )
    assert store.verify_manifest() == []
    rows = load.rows(store, "altme.fng")
    assert sorted((r["event_time"], r["value"]) for r in rows) == [
        ("2026-01-01T00:00:00Z", "38"),
        ("2026-01-01T00:00:00Z", "38"),
        ("2026-01-02T00:00:00Z", "40"),
        ("2026-01-02T00:00:00Z", "40"),
    ]
    # The repeats are plain confirmations, not validation changes.
    assert not any("validation_change" in r for r in store.observations("altme_fng"))


def test_schema2_rows_without_source_order_are_still_checked_for_duplicates(tmp_path: Path) -> None:
    store = _write_legacy_store(
        tmp_path / "store", [("2026-01-02T00:00:00Z", "40"), ("2026-01-01T00:00:00Z", "38")], schema=2
    )

    with pytest.raises(StoreIntegrityError, match="duplicate run_id/source_order"):
        list(store.observations())
    with pytest.raises(StoreIntegrityError, match="duplicate run_id/source_order"):
        store.receipt_index("altme_fng")
    assert any("duplicate run_id/source_order" in p for p in store.verify_consistency())


def _collect_with_run_id(store: Store, run_id: str, value: int) -> dict[str, object]:
    registry = make_test_registry()
    clock = Clock(T0 + timedelta(hours=1))
    with store.transaction():
        return collect.collect_source(
            store,
            registry["altme_fng"],
            run_id=run_id,
            backfill=False,
            fetcher=FakeFetcher(clock, {registry["altme_fng"].url: (200, fng_body(T0, [value]))}),
            collector_commit="abc",
        )


def test_retry_with_the_same_run_id_must_carry_the_same_value(tmp_path: Path) -> None:
    store = Store(tmp_path / "store")
    run_id = "20260102T130000Z-000000-deadbeef"
    assert _collect_with_run_id(store, run_id, 40)["n_new"] == 1
    assert _collect_with_run_id(store, run_id, 40)["n_same"] == 1

    with pytest.raises(StoreIntegrityError, match="already stored with value"):
        _collect_with_run_id(store, run_id, 41)
    assert [r["value"] for r in store.observations("altme_fng")] == ["40"]
