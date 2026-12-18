"""Checks that routine work does not grow with the length of the history."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from tests.fixtures import make_test_registry
from vintagelog import collect
from vintagelog.store import Store

T0 = datetime(2026, 1, 2, 12, 0, 0, tzinfo=UTC)


def _run(store: Store, registry: Any, i: int, *, ok: bool, status: bool = True) -> None:
    at = T0 + timedelta(hours=i)
    run_id = at.strftime("%Y%m%dT%H%M%SZ") + f"-000000-{i:08d}"
    stamp = at.strftime("%Y-%m-%dT%H:%M:%S.000000Z")
    entry: dict[str, Any] = (
        {"source": "altme_fng", "error": None, "received_at": stamp, "http_status": 200, "usable_ok": True}
        if ok
        else {"source": "altme_fng", "error": "HTTP 503", "received_at": None, "http_status": 503}
    )
    record = {
        "run_id": run_id,
        "started": stamp,
        "finished": stamp,
        "fetched_by": "github-actions",
        "sources": [entry],
    }
    with store.transaction():
        store.append_run(f"{run_id[:4]}-{run_id[4:6]}", record)
        if status:
            collect.update_status(
                store, registry, [entry], at, run_id=run_id, fetched_by="github-actions", run_at=stamp
            )


def test_update_status_reads_each_run_record_once(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    store = Store(tmp_path / "store")
    registry = make_test_registry()
    read: list[int] = []
    real = Store.runs_since

    def counting(self: Store, offsets: Any) -> Any:
        records, new_offsets = real(self, offsets)
        read.append(len(records))
        return records, new_offsets

    monkeypatch.setattr(Store, "runs_since", counting)
    monkeypatch.setattr(Store, "runs", lambda self: pytest.fail("update_status read every run"))
    for i in range(6):
        _run(store, registry, i, ok=i % 3 != 2)

    assert read == [1] * 6
    st = store.status()["sources"]["altme_fng"]
    assert [o["ok"] for o in st["outcomes"]] == [True, True, False, True, True, False]
    assert st["consecutive_failures"] == 1


def test_incremental_status_matches_a_full_rebuild(tmp_path: Path) -> None:
    store = Store(tmp_path / "store")
    registry = make_test_registry()
    for i in range(5):
        _run(store, registry, i, ok=i in (0, 2))
    incremental = store.status()["sources"]["altme_fng"]

    doc = store.status()
    del doc["runs_read"]
    doc["sources"]["altme_fng"].pop("outcomes")
    with store.transaction():
        store.write_json("status.json", doc)
    _run(store, registry, 5, ok=False, status=False)
    with store.transaction():
        collect.update_status(store, registry, [], T0 + timedelta(hours=6), run_id="", fetched_by="x")
    rebuilt = store.status()["sources"]["altme_fng"]

    assert rebuilt["outcomes"][:5] == incremental["outcomes"]
    assert len(rebuilt["outcomes"]) == 6
    assert rebuilt["consecutive_failures"] == 3


def test_runs_missing_from_an_older_status_file_are_picked_up(tmp_path: Path) -> None:
    store = Store(tmp_path / "store")
    registry = make_test_registry()
    _run(store, registry, 0, ok=True)
    _run(store, registry, 1, ok=False, status=False)
    _run(store, registry, 2, ok=False)
    st = store.status()["sources"]["altme_fng"]
    assert [o["ok"] for o in st["outcomes"]] == [True, False, False]
    assert st["consecutive_failures"] == 2


@pytest.mark.parametrize("offset", [10**9, 3, -1, "12", True])
def test_runs_since_rereads_a_file_when_the_offset_is_unusable(tmp_path: Path, offset: Any) -> None:
    store = Store(tmp_path / "store")
    registry = make_test_registry()
    _run(store, registry, 0, ok=True)
    _run(store, registry, 1, ok=True)
    name = next((store.root / "runs").glob("*.jsonl")).name
    records, offsets = store.runs_since({name: offset})
    assert len(records) == 2
    assert offsets == {name: (store.root / "runs" / name).stat().st_size}


def test_runs_since_leaves_a_partial_last_line_for_later(tmp_path: Path) -> None:
    store = Store(tmp_path / "store")
    registry = make_test_registry()
    _run(store, registry, 0, ok=True)
    path = next((store.root / "runs").glob("*.jsonl"))
    size = path.stat().st_size
    with path.open("a", encoding="utf-8") as f:
        f.write(json.dumps({"run_id": "x"})[:5])
    records, offsets = store.runs_since({})
    assert len(records) == 1
    assert offsets == {path.name: size}
