"""Cover consistent reads, transaction recovery, writer ownership and receipt cutoffs."""

from __future__ import annotations

import errno
import json
import os
import shutil
import subprocess
import sys
import threading
from collections.abc import Mapping
from dataclasses import replace
from datetime import UTC, date, datetime, time
from pathlib import Path
from unittest.mock import Mock

import pytest

from vintagelog import cli, collect, http, load, sources
from vintagelog import store as store_module
from vintagelog.store import Store, StoreIntegrityError

EXAMPLES = Path(__file__).resolve().parents[1] / "examples"
NEW_ATTRIBUTION = "Updated synthetic attribution"
OLD_ATTRIBUTION = "Synthetic quickstart series (Example Synthetic Data, CC0-1.0)"
NOW = datetime(2026, 11, 7, 12, 0, tzinfo=UTC)
QUERY_TIME = "2026-11-08T12:00:00Z"


class AbortCollection(Exception):
    """Abort after the new observations and attribution reach disk."""


@pytest.fixture
def seeded_store(tmp_path: Path) -> Path:
    """Copy the committed synthetic example store."""
    return shutil.copytree(EXAMPLES / "quickstart-store", tmp_path / "store")


def _query_args(root: Path) -> list[str]:
    return ["asof", "--store", str(root), "--series", "demo.index", "--at", QUERY_TIME]


@pytest.mark.parametrize("commit", [True, False], ids=["commit", "rollback"])
def test_reader_process_waits_for_observations_and_attribution(
    seeded_store: Path, monkeypatch: pytest.MonkeyPatch, commit: bool
) -> None:
    cfg = sources.load_config(EXAMPLES / "quickstart.toml")
    registry = sources.Registry([replace(cfg.registry["demo_index"], attribution=NEW_ATTRIBUTION)])
    response = b'{"data":[{"event_time":"2026-11-07T00:00:00Z","value":"99"}]}'

    def fetch(url: str, **_kwargs: object) -> http.FetchResult:
        return http.FetchResult(url=url, status=200, body=response, received_at=NOW)

    command = [sys.executable, "-m", "vintagelog", *_query_args(seeded_store)]
    original_write_manifest = Store.write_manifest
    python_query = """
import json, sys
from datetime import datetime
from pathlib import Path
from vintagelog import load
from vintagelog.store import Store

store = Store(Path(sys.argv[1]))
row = load.as_of(load.rows(store, "demo.index"), datetime.fromisoformat(sys.argv[2]))
print(json.dumps(row))
"""
    readers: list[subprocess.Popen[str]] = []

    def pause_before_manifest(
        store: Store, generated_at: str, collector_commit: str | None
    ) -> Mapping[str, object]:
        observation_file = seeded_store / "obs/demo_index/2026-11.jsonl"
        assert '"value":"99"' in observation_file.read_text(encoding="utf-8")
        assert NEW_ATTRIBUTION in (seeded_store / "status.json").read_text(encoding="utf-8")
        for cmd in (command, [sys.executable, "-c", python_query, str(seeded_store), QUERY_TIME]):
            reader = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            readers.append(reader)
            with pytest.raises(subprocess.TimeoutExpired):
                reader.communicate(timeout=0.4)
        timed_out = subprocess.run(
            [*command, "--read-timeout", "0.05"], capture_output=True, text=True, timeout=5, check=False
        )
        assert timed_out.returncode == 2
        assert timed_out.stdout == ""
        assert "timed out waiting for the shared query lock" in timed_out.stderr
        if not commit:
            raise AbortCollection
        return original_write_manifest(store, generated_at, collector_commit)

    def collect_once() -> None:
        collect.run(
            seeded_store,
            registry,
            sources=["demo_index"],
            backfill=False,
            trigger="manual",
            collector_commit="test",
            fetcher=fetch,
            now=lambda: NOW,
            dataset=cfg.dataset,
        )

    monkeypatch.setattr(Store, "write_manifest", pause_before_manifest)
    try:
        if commit:
            collect_once()
        else:
            with pytest.raises(AbortCollection):
                collect_once()
        for i, reader in enumerate(readers):
            stdout, stderr = reader.communicate(timeout=5)
            assert reader.returncode == 0, stderr
            row = json.loads(stdout)
            assert row["value"] == ("99" if commit else "45")
            if i == 0:
                assert row["attribution"] == (NEW_ATTRIBUTION if commit else OLD_ATTRIBUTION)
        assert Store(seeded_store).verify_manifest() == []
    finally:
        for reader in readers:
            if reader.poll() is None:
                reader.kill()
            reader.communicate(timeout=5)


@pytest.mark.parametrize("persistent", [False, True], ids=["recover-on-retry", "fail-closed"])
def test_query_retries_changed_status_bytes_before_printing(
    seeded_store: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], persistent: bool
) -> None:
    status = seeded_store / "status.json"
    original = Path.read_bytes
    reads = 0

    def read_bytes(path: Path) -> bytes:
        nonlocal reads
        data = original(path)
        if path == status:
            reads += 1
            if persistent or reads == 1:
                return data.replace(OLD_ATTRIBUTION.encode(), b"Uncommitted attribution")
        return data

    monkeypatch.setattr(Path, "read_bytes", read_bytes)
    code = cli.main(_query_args(seeded_store))
    out, err = capsys.readouterr()
    assert reads == 2
    if persistent:
        assert code == 2
        assert out == ""
        assert "status.json does not match its committed manifest digest" in err
    else:
        assert code == 0
        assert json.loads(out)["attribution"] == OLD_ATTRIBUTION


def test_partial_rollback_keeps_all_backups_and_next_writer_recovers(
    seeded_store: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = Store(seeded_store)
    readme = seeded_store / "README.md"
    status = seeded_store / "status.json"
    journal = seeded_store / ".vintagelog-txn/journal.json"
    previous_readme, previous_status = readme.read_bytes(), status.read_bytes()
    original_write = store._write_bytes_atomic
    restoring = False

    def write(path: Path, data: bytes) -> None:
        if restoring and path == readme:
            raise OSError("injected restore failure")
        original_write(path, data)

    with monkeypatch.context() as patch:
        patch.setattr(store, "_write_bytes_atomic", write)
        with (
            pytest.raises(StoreIntegrityError, match="rollback failed; retained journal") as error,
            store.transaction(),
        ):
            store.write_text("README.md", "Uncommitted contents")
            store.write_json("status.json", {"sources": {}})
            restoring = True
            raise AbortCollection

    assert str(journal) in str(error.value)
    assert journal.exists()
    assert len(list((journal.parent / "backups").iterdir())) == 2
    assert status.read_bytes() == previous_status
    assert readme.read_bytes() != previous_readme

    with Store(seeded_store).transaction():
        assert readme.read_bytes() == previous_readme
        assert status.read_bytes() == previous_status
    assert not journal.exists()
    assert store.verify_manifest() == []


def _tree(root: Path) -> dict[str, bytes | None]:
    """Map every path below ``root`` to its bytes, or to None for a folder; locks are left out."""
    return {
        path.relative_to(root).as_posix(): path.read_bytes() if path.is_file() else None
        for path in root.rglob("*")
        if path.name != ".vintagelog.lock"
    }


def _write_new_source(store: Store) -> None:
    """Write the first data of a source: raw/new_source exists then, obs/new_source not yet."""
    with store.transaction():
        store.write_raw("new_source", "20261107120000000", b"{}", backfill=False)
        store.commit_source_obs("new_source", "2026-11", [{"series": "new_source.a"}], [])


@pytest.mark.parametrize("has_data", [True, False], ids=["store-with-data", "empty-store"])
def test_rollback_when_the_folder_of_a_new_file_was_never_made(
    seeded_store: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, has_data: bool
) -> None:
    root = seeded_store if has_data else tmp_path / "empty"
    root.mkdir(exist_ok=True)
    before = _tree(root)
    original_mkdirs = store_module._mkdirs_durable

    def mkdirs(path: Path) -> None:
        if path == root / "obs/new_source":
            raise OSError(errno.ENOSPC, "No space left on device")
        original_mkdirs(path)

    with monkeypatch.context() as patch:
        patch.setattr(store_module, "_mkdirs_durable", mkdirs)
        with pytest.raises(OSError, match="No space left on device"):
            _write_new_source(Store(root))

    assert _tree(root) == before
    _write_new_source(Store(root))
    assert (root / "obs/new_source/2026-11.jsonl").is_file()


@pytest.mark.parametrize("folder", ["raw/new_source/2026-11", "obs/new_source"])
@pytest.mark.parametrize("stage", ["before-folder", "after-folder", "temporary-file"])
def test_writer_killed_around_the_folder_of_a_new_file(
    seeded_store: Path, folder: str, stage: str
) -> None:
    before = _tree(seeded_store)
    script = """
import os, sys
from pathlib import Path
from vintagelog import store as store_module

root, folder, stage = Path(sys.argv[1]), Path(sys.argv[1]) / sys.argv[2], sys.argv[3]
original_mkdirs, original_write = store_module._mkdirs_durable, store_module._write_file_durable

def mkdirs(path):
    if path == folder and stage == "before-folder":
        os._exit(9)
    original_mkdirs(path)
    if path == folder and stage == "after-folder":
        os._exit(9)

def write(path, data):
    original_write(path, data)
    if path.parent == folder and stage == "temporary-file":
        os._exit(9)

store_module._mkdirs_durable, store_module._write_file_durable = mkdirs, write
store = store_module.Store(root)
with store.transaction():
    store.write_raw("new_source", "20261107120000000", b"{}", backfill=False)
    store.commit_source_obs("new_source", "2026-11", [{"series": "new_source.a"}], [])
"""
    command = [sys.executable, "-c", script, str(seeded_store), folder, stage]
    assert subprocess.run(command, check=False, timeout=30).returncode == 9
    assert (seeded_store / ".vintagelog-txn/journal.json").exists()

    assert Store(seeded_store).recover_if_needed() is True
    assert _tree(seeded_store) == before
    assert Store(seeded_store).verify_manifest() == []


def test_rollback_goes_on_after_it_was_interrupted_itself(
    seeded_store: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The first attempt removes the new folders and stops; the second one has nothing left to remove."""
    before = _tree(seeded_store)
    store = Store(seeded_store)
    with monkeypatch.context() as patch:
        # The last step of a rollback; everything before it is done then.
        patch.setattr(store, "_remove_tree_durable", Mock(side_effect=OSError("injected failure")))
        with pytest.raises(OSError, match="injected failure"), store.transaction():
            _write_new_source(store)
            raise AbortCollection
    assert not (seeded_store / "raw/new_source").exists()

    assert Store(seeded_store).recover_if_needed() is True
    assert _tree(seeded_store) == before


def test_store_without_fcntl_rejects_writes_and_can_query(
    seeded_store: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = Store(seeded_store)
    readme = (seeded_store / "README.md").read_bytes()
    monkeypatch.setattr(store_module, "fcntl", None)
    with pytest.raises(StoreIntegrityError, match="require POSIX"):
        store.write_text("README.md", "Uncommitted contents")
    fresh_root = tmp_path / "new"
    fetcher = Mock(side_effect=AssertionError("must fail before fetching"))
    with pytest.raises(StoreIntegrityError, match="require POSIX"):
        collect.run(
            fresh_root,
            sources.Registry(),
            sources=[],
            backfill=False,
            trigger="manual",
            collector_commit=None,
            fetcher=fetcher,
        )
    assert not fresh_root.exists()
    fetcher.assert_not_called()
    assert (seeded_store / "README.md").read_bytes() == readme
    assert load.as_of(load.rows(store, "demo.index"), NOW)["value"] == "45"


def test_same_thread_reenters_and_other_thread_waits_for_own_transaction(
    seeded_store: Path,
) -> None:
    store = Store(seeded_store)
    entered = threading.Event()
    started = threading.Event()
    errors: list[Exception] = []

    def writer() -> None:
        started.set()
        try:
            with store.transaction():
                entered.set()
                store.write_text("README.md", "Second transaction")
                store.write_manifest(QUERY_TIME, None)
        except Exception as exc:
            errors.append(exc)

    thread = threading.Thread(target=writer)
    try:
        with store.transaction():
            with store.lock(), store.transaction():
                store.write_text("README.md", "First transaction")
                store.write_manifest(QUERY_TIME, None)
            thread.start()
            assert started.wait(2)
            assert not entered.wait(0.2)
    finally:
        if thread.ident is not None:
            thread.join(5)
    assert not thread.is_alive()
    assert not errors
    assert entered.is_set()
    assert store.verify_manifest() == []
    assert (seeded_store / "README.md").read_text(encoding="utf-8") == "Second transaction"


@pytest.mark.skipif(sys.platform != "linux", reason="tests a Linux fork and inherited flock")
def test_forked_store_does_not_reenter_parent_writer(seeded_store: Path) -> None:
    store = Store(seeded_store)
    with store.lock():
        pid = os.fork()
        if pid == 0:
            try:
                with store.lock():
                    os._exit(1)
            except StoreIntegrityError:
                os._exit(0)
            except BaseException:
                os._exit(2)
        _, status = os.waitpid(pid, 0)
        assert os.waitstatus_to_exitcode(status) == 0


@pytest.mark.parametrize(
    ("cutoff", "expected"),
    [
        ("2026-11-07T12:00:00.100000Z", None),
        ("2026-11-07T12:00:00.500000Z", "2026-11-07T12:00:00.250000Z"),
        ("2026-11-07T12:00:01.000000Z", "2026-11-07T12:00:00Z"),
    ],
)
def test_equivalent_precise_receipt_survives_cutoff(
    cutoff: str,
    expected: str | None,
) -> None:
    legacy_time = "2026-11-07T12:00:00Z"
    precise_time = "2026-11-07T12:00:00.250000Z"
    legacy = {
        "event_time": "2026-11-07T00:00:00Z",
        "first_observed_time": legacy_time,
        "available_time": legacy_time,
        "value": "42",
        "value_norm": 42.0,
        "validation": "ok",
        "backfill": False,
    }
    precise = dict(legacy, first_observed_time=precise_time, available_time=precise_time)
    receipts = [precise, legacy]
    instant = datetime.fromisoformat(cutoff)
    row = load.as_of(receipts, instant)
    history = load.vintage_as_of(receipts, instant)
    day = date(2026, 11, 7)
    daily = load.daily(receipts, day, day, time.fromisoformat(cutoff.split("T")[1]))
    if expected is None:
        assert row is None
        assert history == []
        assert daily[0]["known_from"] is None
    else:
        assert row["first_observed_time"] == expected
        assert history == [row]
        known_from = precise_time if expected == precise_time else "2026-11-07T12:00:01.000000Z"
        assert daily[0]["known_from"] == known_from
        assert daily[0]["value_norm"] == 42.0
