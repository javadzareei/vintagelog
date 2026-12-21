"""Compatibility, selective reads and atomic updates of monthly manifests."""

import shutil
from pathlib import Path

import pytest

from vintagelog import load
from vintagelog.store import Store, StoreIntegrityError

NOW = "2026-12-02T00:00:00Z"


@pytest.fixture
def store(tmp_path: Path) -> Store:
    example = Path(__file__).resolve().parents[1] / "examples/quickstart-store"
    return Store(shutil.copytree(example, tmp_path / "store"))


def test_monthly_manifest_preserves_history_and_skips_later_partitions(store: Store) -> None:
    november = load.rows(store, "demo.index")
    first = november[0]
    receipt = dict(first, run_id="repeat", first_observed_time=NOW, base_run_id=first["run_id"],
                   base_source_order=0)
    store.append_receipts("demo_index", "2026-12", [receipt])
    store.sync_revisions("demo_index")
    store.write_manifest(NOW, None)
    full = load.rows(store, "demo.index")
    assert len(full) == len(november) + 1
    assert load.rows(store, "demo.index", through_month="2026-11") == november

    doc = store.write_manifest(NOW, None, partitioned=True)
    assert doc["schema_version"] == 4 and "files" not in doc
    assert "obs/demo_index/2026-11.jsonl" not in doc["root_files"]
    assert store.verify_manifest() == []
    reopened = Store(store.root)
    assert reopened.write_manifest(NOW, "next")["schema_version"] == 4
    assert load.rows(reopened, "demo.index") == full

    def both() -> tuple[list[dict], list[dict]]:
        limited = load.rows(reopened, "demo.index", through_month="2026-11")
        return limited, load.rows(reopened, "demo.index")

    assert reopened.committed_query(both) == (november, full)
    assert reopened.committed_query(lambda: list(reopened.runs())) == list(store.runs())

    december = store.root / "manifests/2026-12.json"
    december.write_bytes(b"{}")
    assert load.rows(reopened, "demo.index", through_month="2026-11") == november
    with pytest.raises(StoreIntegrityError, match="2026-12.json"):
        load.rows(reopened, "demo.index")
    assert any("2026-12.json" in error for error in reopened.verify_manifest())
    with pytest.raises(ValueError, match="YYYY-MM"):
        load.rows(store, "demo.index", through_month="2026-13")


def test_appending_a_month_preserves_earlier_partitions(store: Store) -> None:
    store.write_manifest(NOW, None, partitioned=True)
    november = store.root / "manifests/2026-11.json"
    before = november.stat().st_ino
    with store.transaction():
        store.append_run("2026-12", {"started": NOW, "sources": []})
        store.write_manifest(NOW, None)
    assert november.stat().st_ino == before
    assert store.verify_manifest() == []
    assert store.committed_query(lambda: list(store.runs()))[-1]["started"] == NOW


def test_failed_upgrade_restores_flat_manifest(store: Store, monkeypatch: pytest.MonkeyPatch) -> None:
    original = store.write_json

    def interrupt(path: str, doc: dict) -> None:
        if path == "manifest.json":
            raise KeyboardInterrupt
        original(path, doc)

    monkeypatch.setattr(store, "write_json", interrupt)
    with pytest.raises(KeyboardInterrupt):
        store.write_manifest(NOW, None, partitioned=True)
    assert not (store.root / "manifests").exists()
    assert store.verify_manifest() == []
