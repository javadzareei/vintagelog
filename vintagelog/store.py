"""Append-only point-in-time dataset store backed by plain files and a SHA-256 manifest.

Layout (paths relative to the store's root):

    raw/<source>/<YYYY-MM>/<sha256>[-backfill].json.gz  content-addressed raw body (gzip, mtime 0)
    obs/<source>/<YYYY-MM>.jsonl                        one line per observed value/state change
    receipts/<source>/<YYYY-MM>.jsonl                   compact confirmation receipts for unchanged values
    revisions/<source>.jsonl                            value changes derived from obs/ and receipts/
    runs/<YYYY-MM>.jsonl                                per-run log: requests, attempts, counts, errors
    status.json                                         per-source status and chronological streaks
    quality/latest.json, .md                            descriptive data-quality report after each run
    manifest.json                                       size, SHA-256, JSONL row count, and total_bytes

Files under ``raw/``, ``obs/``, ``receipts/``, and ``runs/`` are append-only / write-once:
revisions add a new observation line rather than modifying prior records, equivalent repeat
receipts are preserved compactly in ``receipts/`` so late out-of-order revisions can never change
strict vintages, and ``revisions/<source>.jsonl`` is deterministically derivable from
``obs/<source>/*.jsonl`` plus ``receipts/<source>/*.jsonl`` in canonical receipt order. Schema
version 1 and 2 stores remain readable and verifiable alongside schema version 3 stores. A
crash-safe transaction journal (``.vintagelog-txn/``) ensures interrupted multi-file writes
recover cleanly at the public entry point while preserving fail-closed rejection for unrelated
store corruption. The Git commit hash of the data branch serves as the external trust anchor
authenticating ``manifest.json`` and the immutable dataset version.
"""

from __future__ import annotations

import errno
import gzip
import hashlib
import io
import json
import os
import re
import secrets
import shutil
import threading
import time
import zlib
from collections import defaultdict
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager, suppress
from datetime import datetime
from functools import wraps
from pathlib import Path, PurePosixPath
from typing import Any, Concatenate, ParamSpec, TypeVar

try:
    import fcntl
except ImportError:  # pragma: no cover - non-POSIX fallback
    fcntl = None  # type: ignore[assignment]

from vintagelog import DATASET, SCHEMA_VERSION
from vintagelog._time import iso_event, obs_order_key, parse_utc
from vintagelog._values import same_value

ObsKey = tuple[str, str]  # (series, canonical event_time)
SUPPORTED_SCHEMA_VERSIONS = frozenset({1, 2, 3, 4})
_MONTH = r"[0-9]{4}-(?:0[1-9]|1[0-2])"
_MONTHLY_LOG = re.compile(rf"(?:(?:obs|receipts)/[^/]+|runs)/({_MONTH})\.jsonl")
_MONTHLY_RAW = re.compile(rf"raw/[^/]+/({_MONTH})/[^/]+")
_PARTITION = re.compile(rf"manifests/({_MONTH})\.json")
SOURCE_ID_RE = re.compile(r"^[A-Za-z0-9_.-]+$")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_TXN_DIR = ".vintagelog-txn"
_TXN_JOURNAL = "journal.json"
_TXN_BACKUPS = "backups"
_LOCK_FILE = ".vintagelog.lock"
MAX_RAW_DECOMPRESSED_BYTES = 8 * 1024 * 1024


def _file_month(rel: str) -> str | None:
    match = _MONTHLY_LOG.fullmatch(rel) or _MONTHLY_RAW.fullmatch(rel)
    return match[1] if match else None


def _through_month(files: dict[str, Any], month: str) -> dict[str, Any]:
    return {k: v for k, v in files.items() if (_file_month(k) or "") <= month}


def validate_source_id(source_id: str) -> str:
    """Validate that ``source_id`` is a safe path name (``[A-Za-z0-9_.-]+``, not ``.``/``..``)."""
    if (
        not isinstance(source_id, str)
        or not SOURCE_ID_RE.fullmatch(source_id)
        or source_id in (".", "..")
    ):
        raise ValueError(
            f"Source.id must match [A-Za-z0-9_.-]+ and not be '.' or '..': {source_id!r}"
        )
    return source_id


class StoreIntegrityError(RuntimeError):
    """Raised when a store fails manifest or provenance integrity checks."""

    def __init__(self, message: str, problems: Sequence[str] = ()) -> None:
        self.problems: list[str] = list(problems)
        detail = f": {'; '.join(self.problems[:5])}" if self.problems else ""
        if len(self.problems) > 5:
            detail += f" (+{len(self.problems) - 5} more)"
        super().__init__(f"{message}{detail}")


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def sha256_bytes(data: bytes) -> str:
    """Return the lowercase hexadecimal SHA-256 digest of ``data``."""
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    """Return the lowercase hexadecimal SHA-256 digest of the file at ``path``."""
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 16), b""):
            h.update(chunk)
    return h.hexdigest()


def dumps(obj: Any) -> str:
    """Serialize ``obj`` to canonical, compact single-line strict JSON (rejecting NaN/Infinity)."""
    return json.dumps(obj, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def read_jsonl(path: Path) -> Iterator[dict[str, Any]]:
    """Yield parsed JSON objects from each non-empty line in ``path``."""
    with path.open(encoding="utf-8") as f:
        yield from _parse_jsonl(f, path)


def _parse_jsonl(lines: Iterator[str], path: Path) -> Iterator[dict[str, Any]]:
    for lineno, raw in enumerate(lines, 1):
        line = raw.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError as exc:
            raise ValueError(f"{path}:{lineno}: {exc}") from exc
        if not isinstance(obj, dict):
            raise ValueError(f"{path}:{lineno}: expected JSON object")
        yield obj


def _count_jsonl_rows(path: Path) -> int:
    with path.open("rb") as f:
        return sum(1 for line in f if line.strip())


def _reject_duplicate_key(
    seen: set[tuple[str, int]], key: tuple[str, int], run_id: Any, path: Path, root: Path
) -> None:
    """Raise when a source stores two rows with the same ``(run_id, source_order)``.

    Rows written before run ids existed (``run_id`` missing) are not checked.
    """
    if not isinstance(run_id, str):
        return
    if key in seen:
        rel = path.relative_to(root).as_posix() if path.is_relative_to(root) else str(path)
        raise StoreIntegrityError(
            f"duplicate run_id/source_order {key[0]}/{key[1]} in {rel}; "
            "each collected record must have its own (run_id, source_order)"
        )
    seen.add(key)


def _scan_file_entry(path: Path, *, count_rows: bool) -> dict[str, Any]:
    """Return the manifest entry for ``path`` from a single read of its bytes."""
    h = hashlib.sha256()
    size = 0
    rows = 0
    line_has_content = False
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 16), b""):
            h.update(chunk)
            size += len(chunk)
            if not count_rows:
                continue
            *complete, tail = chunk.split(b"\n")
            for piece in complete:
                if line_has_content or piece.strip():
                    rows += 1
                line_has_content = False
            line_has_content = line_has_content or bool(tail.strip())
    entry: dict[str, Any] = {"bytes": size, "sha256": h.hexdigest()}
    if count_rows:
        entry["rows"] = rows + (1 if line_has_content else 0)
    return entry


_UNSUPPORTED_DIR_FSYNC = frozenset(
    code
    for code in (
        getattr(errno, "EINVAL", None),
        getattr(errno, "ENOTSUP", None),
        getattr(errno, "EOPNOTSUPP", None),
    )
    if code is not None
)


def _fsync_dir(path: Path) -> None:
    """Flush a directory entry change (create, rename, unlink) to disk where the OS allows it."""
    o_directory = getattr(os, "O_DIRECTORY", None)
    if o_directory is None:  # pragma: no cover - Windows cannot open a directory for fsync
        return
    fd = os.open(path, os.O_RDONLY | o_directory)
    try:
        os.fsync(fd)
    except OSError as exc:
        # Some filesystems (for example certain network mounts) do not sync directories.
        if exc.errno not in _UNSUPPORTED_DIR_FSYNC:
            raise
    finally:
        os.close(fd)


def _write_file_durable(path: Path, data: bytes) -> None:
    """Create ``path`` exclusively, write ``data`` and flush it to disk before returning."""
    with path.open("xb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())


def _mkdirs_durable(path: Path) -> None:
    """Create ``path`` and any missing parents, flushing each new directory entry."""
    missing: list[Path] = []
    cur = path
    while not cur.exists():
        missing.append(cur)
        if cur.parent == cur:
            break
        cur = cur.parent
    path.mkdir(parents=True, exist_ok=True)
    for created in reversed(missing):
        _fsync_dir(created.parent)


def _is_safe_manifest_key(root_resolved: Path, rel: str) -> bool:
    if not rel or "\\" in rel or "//" in rel or rel.startswith("./") or rel.endswith("/"):
        return False
    posix = PurePosixPath(rel)
    if posix.is_absolute() or ".." in posix.parts or "." in posix.parts:
        return False
    if rel != posix.as_posix():
        return False
    try:
        resolved = (root_resolved / posix).resolve()
        resolved.relative_to(root_resolved)
    except (OSError, ValueError):
        return False
    return True


def _has_symlink_component(root: Path, rel: str) -> bool:
    cur = root
    for part in PurePosixPath(rel).parts:
        cur = cur / part
        if cur.is_symlink():
            return True
    return False


def _stream_gzip_sha256(path: Path, *, max_bytes: int = MAX_RAW_DECOMPRESSED_BYTES) -> str:
    """Stream-decompress a gzip file into SHA-256 while enforcing a maximum decompressed byte cap."""
    h = hashlib.sha256()
    total = 0
    with gzip.open(path, "rb") as gz:
        while True:
            chunk = gz.read(1 << 16)
            if not chunk:
                break
            total += len(chunk)
            if total > max_bytes:
                raise ValueError(f"decompressed size exceeds {max_bytes} bytes")
            h.update(chunk)
    return h.hexdigest()


def _gzip_matches_bytes(path: Path, expected: bytes) -> bool:
    """Verify via bounded streaming decompression that ``path`` decompresses exactly to ``expected``."""
    offset = 0
    expected_len = len(expected)
    with gzip.open(path, "rb") as gz:
        while True:
            chunk = gz.read(1 << 16)
            if not chunk:
                break
            end = offset + len(chunk)
            if end > expected_len or expected[offset:end] != chunk:
                return False
            offset = end
    return offset == expected_len


def _deterministic_gzip(body: bytes) -> bytes:
    buf = io.BytesIO()
    with gzip.GzipFile(filename="", mode="wb", fileobj=buf, mtime=0) as gz:
        gz.write(body)
    return buf.getvalue()


def _revision_record(prev: Mapping[str, Any], cur: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "series": cur["series"],
        "event_time": cur["event_time"],
        "old_value": prev["value"],
        "old_first_observed_time": prev["first_observed_time"],
        "new_value": cur["value"],
        "new_first_observed_time": cur["first_observed_time"],
        "run_id": cur["run_id"],
    }


def _revisions_match_existing(existing: Sequence[dict[str, Any]], derived: Sequence[dict[str, Any]]) -> bool:
    if len(existing) != len(derived):
        return False
    return all(dumps(a) == dumps(b) for a, b in zip(existing, derived, strict=True))


def hydrate_receipt(receipt: Mapping[str, Any], base_row: Mapping[str, Any]) -> dict[str, Any]:
    """Materialize a compact confirmation receipt into a full observation record using ``base_row``."""
    out = dict(base_row)
    out.pop("validation_change", None)
    rx_iso = str(receipt["first_observed_time"])
    out["schema"] = int(receipt.get("schema", base_row.get("schema", SCHEMA_VERSION)))
    out["event_time"] = receipt["event_time"]
    out["collected_time"] = rx_iso
    out["first_observed_time"] = rx_iso
    out["available_time"] = rx_iso
    out["assumed_available_time"] = receipt["assumed_available_time"]
    out["backfill"] = bool(receipt["backfill"])
    out["backfill_provenance"] = receipt.get("backfill_provenance")
    out["endpoint"] = receipt["endpoint"]
    out["raw"] = dict(receipt["raw"])
    out["run_id"] = receipt["run_id"]
    out["source_order"] = int(receipt.get("source_order", 0))
    out["revises"] = None
    if isinstance(out.get("issues"), list):
        out["issues"] = list(out["issues"])
    if "reference_period" in receipt:
        out["reference_period"] = receipt["reference_period"]
    if "published_time" in receipt:
        out["published_time"] = receipt["published_time"]
    if "collector_commit" in receipt:
        out["collector_commit"] = receipt["collector_commit"]
    if "extra" in receipt:
        out["extra"] = dict(receipt["extra"] or {})
    elif isinstance(out.get("extra"), Mapping):
        out["extra"] = dict(out["extra"])
    ref_raw = out.get("published_time") or out["event_time"]
    out["freshness_s"] = round((parse_utc(rx_iso) - parse_utc(str(ref_raw))).total_seconds(), 1)
    return out


_P = ParamSpec("_P")
_T = TypeVar("_T")


def _locked_write(
    func: Callable[Concatenate[Store, _P], _T],
) -> Callable[Concatenate[Store, _P], _T]:
    @wraps(func)
    def locked(store: Store, *args: _P.args, **kwargs: _P.kwargs) -> _T:
        with store.lock():
            store.recover_if_needed()
            return func(store, *args, **kwargs)

    return locked


class _QueryMismatch(StoreIntegrityError):
    """A query could not verify the bytes of its committed snapshot."""


class Store:
    """Read, verify, recover, and append to a vintagelog dataset directory."""

    def __init__(
        self, root: Path, *, dataset: str = DATASET, read_timeout: float = 60
    ) -> None:
        """Initialize a store with a bounded shared-lock wait for committed queries."""
        if not 0 <= read_timeout < float("inf"):
            raise ValueError("read_timeout must be finite and non-negative")
        self.read_timeout = read_timeout
        self.root = Path(root)
        self.dataset = dataset
        self._pid = os.getpid()
        self._writer = threading.RLock()
        self._local = threading.local()
        self._txn_entries: dict[str, dict[str, Any]] = {}
        self._txn_backup_seq = 0
        self._txn_had_manifest = False
        self._txn_pre_manifest_sha: str | None = None
        self._txn_manifest_written = False

    # --- advisory single-writer lock ---------------------------------------------------------

    def _reset_after_fork(self) -> None:
        pid = os.getpid()
        if pid != self._pid:
            # A child must acquire its own lock, even if the forking thread
            # owned this store's writer or had a query snapshot open.
            self._writer = threading.RLock()
            self._local = threading.local()
            self._pid = pid

    @contextmanager
    def lock(self) -> Iterator[None]:
        """Acquire the exclusive POSIX store lock, with same-thread reentrancy.

        Other threads using this instance wait. Independent writers preserve the
        fail-fast behavior when the store is already locked.
        """
        self._reset_after_fork()
        if fcntl is None:
            raise StoreIntegrityError("store writes require POSIX file locking (fcntl)")
        if getattr(self._local, "manifest_files", None) is not None:
            raise StoreIntegrityError("cannot write during a committed store query")
        with self._writer:
            if getattr(self._local, "writing", False):
                yield
                return
            self.root.mkdir(parents=True, exist_ok=True)
            with self._directory_lock(fcntl.LOCK_EX, time.monotonic()):
                self._local.writing = True
                try:
                    yield
                finally:
                    self._local.writing = False

    @contextmanager
    def _directory_lock(self, mode: int, deadline: float) -> Iterator[bool]:
        # The directory is a stable inode and works for read-only checkouts. An
        # ephemeral lock file can be replaced while a reader waits on its old inode.
        assert fcntl is not None
        try:
            fd = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY)
        except FileNotFoundError:
            if mode == fcntl.LOCK_EX:
                raise
            yield False
            return
        pid = os.getpid()
        acquired = False
        try:
            while True:
                try:
                    fcntl.flock(fd, mode | fcntl.LOCK_NB)
                    acquired = True
                    break
                except BlockingIOError as exc:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        message = (
                            "is currently locked by another writer or reader"
                            if mode == fcntl.LOCK_EX
                            else "timed out waiting for the shared query lock"
                        )
                        raise StoreIntegrityError(f"store {self.root} {message}") from exc
                    time.sleep(min(remaining, 0.02))
            if not os.path.samestat(os.fstat(fd), self.root.stat()):
                raise StoreIntegrityError(f"store directory changed while locking {self.root}")
            yield True
        finally:
            if acquired and os.getpid() == pid:
                with suppress(OSError):
                    fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)

    @property
    def _txn_depth(self) -> int:
        return getattr(self._local, "txn_depth", 0)

    @_txn_depth.setter
    def _txn_depth(self, value: int) -> None:
        self._local.txn_depth = value

    # --- committed queries ------------------------------------------------------------------

    @contextmanager
    def _query_snapshot(self, deadline: float) -> Iterator[bool]:
        if fcntl is None or getattr(self._local, "writing", False):
            yield self.root.is_dir()
        else:
            with self._directory_lock(fcntl.LOCK_SH, deadline) as exists:
                yield exists

    def _query_manifest(self) -> bytes | None:
        if self._txn_dir().exists() or self._txn_dir().is_symlink():
            raise _QueryMismatch(f"unfinished store transaction at {self._txn_dir() / _TXN_JOURNAL}")
        manifest = self.root / "manifest.json"
        try:
            if manifest.is_symlink():
                raise _QueryMismatch("symlink not allowed for manifest.json")
            return manifest.read_bytes()
        except FileNotFoundError:
            if self._has_non_txn_store_files():
                raise _QueryMismatch("manifest.json missing from a nonempty store") from None
            return None
        except OSError as exc:
            raise _QueryMismatch(f"cannot read manifest.json: {exc}") from exc

    def _manifest_files(self, doc: dict[str, Any], through_month: str | None = None) -> dict[str, Any]:
        partitioned = doc.get("schema_version") == 4
        files = doc.get("root_files" if partitioned else "files")
        if not isinstance(files, dict):
            raise _QueryMismatch("manifest.json has an invalid files map")
        if not partitioned:
            return files if through_month is None else _through_month(files, through_month)

        if "files" in doc or any(_file_month(k) for k in files):
            raise _QueryMismatch("manifest.json mixes flat and partitioned entries")
        expanded = files.copy()
        for rel, entry in files.items():
            if not rel.startswith("manifests/"):
                continue
            match = _PARTITION.fullmatch(rel)
            if not match:
                raise _QueryMismatch(f"invalid manifest partition {rel}")
            month = match[1]
            if through_month is not None and month > through_month:
                continue
            try:
                part = json.loads(self._verified_bytes(self.root / rel, entry))
            except ValueError as exc:
                raise _QueryMismatch(f"invalid JSON in {rel}") from exc
            if not isinstance(part, dict) or any(_file_month(k) != month for k in part):
                raise _QueryMismatch(f"invalid files in {rel}")
            expanded.update(part)
        return expanded

    def committed_query(self, query: Callable[[], _T]) -> _T:
        """Evaluate a materialized query against one committed manifest, retrying a mismatch once.

        The callback may use ``observations()`` and ``status()``. Fully consume any
        iterators in the callback and keep output and other side effects outside it.
        """
        return self._committed_query(query, None)

    def _committed_query(self, query: Callable[[], _T], through_month: str | None) -> _T:
        # Only load.rows can request a partial snapshot. Arbitrary callbacks need the full history.
        self._reset_after_fork()
        if through_month is not None and (
            not isinstance(through_month, str) or not re.fullmatch(_MONTH, through_month)
        ):
            raise ValueError("through_month must be YYYY-MM")
        outer = getattr(self._local, "manifest_files", None)
        if outer is not None:
            if through_month is None:
                return query()
            try:
                self._local.manifest_files = _through_month(outer, through_month)
                return query()
            finally:
                self._local.manifest_files = outer
        deadline = time.monotonic() + self.read_timeout
        for attempt in range(2):
            with self._query_snapshot(deadline) as exists:
                try:
                    manifest = self._query_manifest() if exists else None
                    try:
                        doc = {"files": {}} if manifest is None else json.loads(manifest)
                    except ValueError as exc:
                        raise _QueryMismatch("manifest.json has an invalid files map") from exc
                    if not isinstance(doc, dict):
                        raise _QueryMismatch("manifest.json has an invalid files map")
                    files = self._manifest_files(doc, through_month)
                    self._local.manifest_files = files
                    try:
                        result = query()
                        if exists and self._query_manifest() != manifest:
                            raise _QueryMismatch("manifest.json changed during query")
                        return result
                    finally:
                        del self._local.manifest_files
                except _QueryMismatch as exc:
                    if attempt:
                        raise StoreIntegrityError(
                            f"cannot query committed store {self.root} after retry: {exc}"
                        ) from exc
        raise AssertionError("committed query did not run")

    def _query_jsonl_paths(self, folder: str, source: str | None) -> list[Path] | None:
        files = getattr(self._local, "manifest_files", None)
        if files is None:
            return None
        paths = []
        for rel in files:
            path = PurePosixPath(rel)
            if (
                len(path.parts) == 3
                and path.parts[0] == folder
                and (source is None or path.parts[1] == source)
                and path.suffix == ".jsonl"
            ):
                paths.append(self.root / rel)
        return sorted(paths)

    def _committed_bytes(self, path: Path) -> bytes:
        entry = self._local.manifest_files.get(path.relative_to(self.root).as_posix())
        return self._verified_bytes(path, entry)

    def _verified_bytes(self, path: Path, entry: Any) -> bytes:
        rel = path.relative_to(self.root).as_posix()
        if (
            not isinstance(entry, dict)
            or not _is_safe_manifest_key(self.root.resolve(), rel)
            or _has_symlink_component(self.root, rel)
        ):
            raise _QueryMismatch(f"{rel} is not a safe file in the committed manifest")
        try:
            data = path.read_bytes()
        except OSError as exc:
            raise _QueryMismatch(f"cannot read committed file {rel}: {exc}") from exc
        if len(data) != entry.get("bytes") or sha256_bytes(data) != entry.get("sha256"):
            raise _QueryMismatch(f"{rel} does not match its committed manifest digest")
        return data

    def _query_jsonl(self, path: Path) -> Iterator[dict[str, Any]]:
        if getattr(self._local, "manifest_files", None) is None:
            yield from read_jsonl(path)
        else:
            with io.StringIO(self._committed_bytes(path).decode("utf-8"), newline=None) as lines:
                yield from _parse_jsonl(lines, path)

    # --- transaction journal & crash recovery ------------------------------------------------

    def _txn_dir(self) -> Path:
        return self.root / _TXN_DIR

    def _write_bytes_atomic(self, path: Path, data: bytes) -> None:
        # The new file's bytes reach the disk before the rename, and the rename before this
        # returns, so the journal, each store file and manifest.json land in the order written.
        _mkdirs_durable(path.parent)
        tmp = path.parent / f".{path.name}.{secrets.token_hex(4)}.tmp"
        try:
            _write_file_durable(tmp, data)
            os.replace(tmp, path)
            _fsync_dir(path.parent)
        finally:
            if tmp.exists():
                tmp.unlink(missing_ok=True)

    def _remove_tree_durable(self, path: Path) -> None:
        shutil.rmtree(path)
        _fsync_dir(path.parent)

    def _unlink_durable(self, path: Path) -> None:
        path.unlink(missing_ok=True)
        _fsync_dir(path.parent)

    def _write_txn_journal(self, *, state: str = "in_progress") -> None:
        doc = {
            "state": state,
            "had_manifest": self._txn_had_manifest,
            "pre_manifest_sha256": self._txn_pre_manifest_sha,
            "entries": self._txn_entries,
        }
        payload = (
            json.dumps(doc, sort_keys=True, indent=1, ensure_ascii=False, allow_nan=False) + "\n"
        ).encode("utf-8")
        self._write_bytes_atomic(self._txn_dir() / _TXN_JOURNAL, payload)

    def _prune_empty_parents(self, path: Path) -> None:
        root_resolved = self.root.resolve()
        cur = path.parent
        while True:
            try:
                if cur.resolve() == root_resolved:
                    break
                cur.rmdir()
            except OSError:
                break
            cur = cur.parent

    def _cleanup_txn_tmp_files(self) -> None:
        if not self.root.exists():
            return
        for p in list(self.root.rglob("*.tmp")):
            if p.is_symlink():
                continue
            rel = p.relative_to(self.root)
            if ".git" in rel.parts or _TXN_DIR in rel.parts:
                continue
            if p.is_file():
                p.unlink(missing_ok=True)

    def _restore_journal_entries(self, txn_dir: Path, entries: Mapping[str, Any]) -> None:
        root_resolved = self.root.resolve()
        backups_dir = txn_dir / _TXN_BACKUPS
        for rel, info in reversed(list(entries.items())):
            if not isinstance(rel, str) or not _is_safe_manifest_key(root_resolved, rel):
                raise StoreIntegrityError(f"invalid transaction journal path {rel!r}")
            if not isinstance(info, Mapping) or not isinstance(info.get("existed"), bool):
                raise StoreIntegrityError(f"invalid transaction journal entry for {rel!r}")
            target = self.root / rel
            if not info["existed"]:
                with suppress(NotADirectoryError):
                    self._unlink_durable(target)
                self._prune_empty_parents(target)
                continue
            bak_name = info.get("backup")
            bak_sha = info.get("sha256")
            if (
                not isinstance(bak_name, str)
                or "/" in bak_name
                or "\\" in bak_name
                or ".." in bak_name
                or not isinstance(bak_sha, str)
                or not _SHA256_RE.fullmatch(bak_sha)
            ):
                raise StoreIntegrityError(f"invalid transaction backup metadata for {rel!r}")
            bak_path = backups_dir / bak_name
            if not bak_path.is_file():
                raise StoreIntegrityError(f"missing transaction backup {bak_name} for {rel!r}")
            data = bak_path.read_bytes()
            if sha256_bytes(data) != bak_sha:
                raise StoreIntegrityError(f"corrupt transaction backup {bak_name} for {rel!r}")
            self._write_bytes_atomic(target, data)

    def _begin_txn(self) -> None:
        self.root.mkdir(parents=True, exist_ok=True)
        txn_dir = self._txn_dir()
        if txn_dir.exists():
            raise StoreIntegrityError("incomplete transaction already in progress; recover first")
        manifest_path = self.root / "manifest.json"
        self._txn_entries = {}
        self._txn_backup_seq = 0
        self._txn_had_manifest = manifest_path.is_file()
        self._txn_pre_manifest_sha = sha256_file(manifest_path) if self._txn_had_manifest else None
        self._txn_manifest_written = False
        _mkdirs_durable(txn_dir / _TXN_BACKUPS)
        self._write_txn_journal()

    def _record_for_txn(self, rel: str) -> None:
        if self._txn_depth <= 0:
            return
        if rel in self._txn_entries:
            return
        if not _is_safe_manifest_key(self.root.resolve(), rel):
            raise StoreIntegrityError(f"unsafe transaction target path {rel!r}")
        p = self.root / rel
        if p.exists():
            self._txn_backup_seq += 1
            bak_name = f"{self._txn_backup_seq}.bak"
            data = p.read_bytes()
            digest = sha256_bytes(data)
            self._write_bytes_atomic(self._txn_dir() / _TXN_BACKUPS / bak_name, data)
            self._txn_entries[rel] = {"existed": True, "backup": bak_name, "sha256": digest}
        else:
            self._txn_entries[rel] = {"existed": False}
        self._write_txn_journal()

    def _restore_and_verify(
        self, txn_dir: Path, entries: Mapping[str, Any], pre_manifest_sha: str | None
    ) -> None:
        journal_path = txn_dir / _TXN_JOURNAL
        try:
            self._restore_journal_entries(txn_dir, entries)
            self._cleanup_txn_tmp_files()
            manifest = self.root / "manifest.json"
            if pre_manifest_sha is not None:
                if not manifest.is_file() or sha256_file(manifest) != pre_manifest_sha:
                    raise StoreIntegrityError("restored manifest does not match the pre-transaction digest")
                problems = self._verify_manifest_tree()
                if problems:
                    raise StoreIntegrityError("restored store failed manifest verification", problems)
            elif manifest.exists() or manifest.is_symlink():
                raise StoreIntegrityError("rollback left a manifest where none existed before")
        except (OSError, StoreIntegrityError) as exc:
            raise StoreIntegrityError(f"rollback failed; retained journal {journal_path}: {exc}") from exc
        self._remove_tree_durable(txn_dir)

    def _rollback_active_txn(self) -> None:
        txn_dir = self._txn_dir()
        try:
            self._write_txn_journal(state="rolling_back")
        except OSError as exc:
            raise StoreIntegrityError(
                f"cannot start rollback; retained journal {txn_dir / _TXN_JOURNAL}: {exc}"
            ) from exc
        self._restore_and_verify(txn_dir, self._txn_entries, self._txn_pre_manifest_sha)

    def _commit_active_txn(self) -> None:
        txn_dir = self._txn_dir()
        if txn_dir.exists():
            self._remove_tree_durable(txn_dir)

    @contextmanager
    def transaction(self) -> Iterator[None]:
        """Execute store updates inside a crash-recoverable on-disk transaction.

        Acquires the exclusive store lock (re-entrantly if already held). Nested ``transaction()``
        blocks join the active outer transaction. Any raised exception (including
        ``KeyboardInterrupt`` / ``BaseException``) rolls back uncommitted writes unless
        ``manifest.json`` was already atomically committed and verified.
        """
        with self.lock():
            if self._txn_depth == 0:
                self.recover_if_needed()
                self._begin_txn()
            self._txn_depth += 1
            try:
                yield
            except BaseException:
                self._txn_depth -= 1
                if self._txn_depth == 0:
                    if self._txn_manifest_written and not self._verify_manifest_tree():
                        self._commit_active_txn()
                    else:
                        self._rollback_active_txn()
                raise
            else:
                self._txn_depth -= 1
                if self._txn_depth == 0:
                    self._commit_active_txn()

    def _has_non_txn_store_files(self) -> bool:
        if not self.root.exists():
            return False
        if (self.root / "manifest.json").exists() or (self.root / "manifest.json").is_symlink():
            return True
        regular, symlinks, tmp_files = self._scan_store_tree()
        return bool(regular or symlinks or tmp_files)

    def recover_if_needed(self) -> bool:
        """Recover any interrupted on-disk transaction left by a previous crash.

        Returns True when an interrupted transaction marker was found and resolved cleanly, or False
        when no transaction marker was present. Raises ``StoreIntegrityError`` if recovery detects
        external tampering or a corrupt journal/backup.
        """
        self._reset_after_fork()
        if not self._txn_dir().exists() or self._txn_depth:
            return False
        with self.lock():
            return self._recover_if_needed()

    def _recover_if_needed(self) -> bool:
        txn_dir = self._txn_dir()
        if not txn_dir.exists():
            return False
        if self._txn_depth > 0:
            return False

        journal_path = txn_dir / _TXN_JOURNAL
        if not journal_path.is_file():
            # Interrupted during initial directory setup before journal creation.
            if (self.root / "manifest.json").is_file():
                problems = self._verify_manifest_tree()
                if problems:
                    raise StoreIntegrityError("corrupt store with incomplete transaction journal", problems)
            elif self._has_non_txn_store_files():
                raise StoreIntegrityError("incomplete transaction without journal.json over modified store")
            self._remove_tree_durable(txn_dir)
            self._cleanup_txn_tmp_files()
            return True

        try:
            journal = json.loads(journal_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise StoreIntegrityError(f"corrupt transaction journal: {exc}") from exc
        if not isinstance(journal, dict):
            raise StoreIntegrityError("corrupt transaction journal: root must be a JSON object")

        state = journal.get("state", "in_progress")
        had_manifest = journal.get("had_manifest")
        pre_sha = journal.get("pre_manifest_sha256")
        entries = journal.get("entries")
        if (
            state not in ("in_progress", "rolling_back")
            or not isinstance(had_manifest, bool)
            or (had_manifest and (not isinstance(pre_sha, str) or not _SHA256_RE.fullmatch(pre_sha)))
            or (not had_manifest and pre_sha is not None)
            or not isinstance(entries, dict)
        ):
            raise StoreIntegrityError("corrupt transaction journal: invalid metadata")

        if state == "in_progress":
            manifest_path = self.root / "manifest.json"
            if manifest_path.is_file():
                cur_sha = sha256_file(manifest_path)
                if (not had_manifest) or (cur_sha != pre_sha):
                    problems = self._verify_manifest_tree()
                    if problems:
                        raise StoreIntegrityError(
                            "manifest.json modified during interrupted transaction but verification failed",
                            problems,
                        )
                    self._remove_tree_durable(txn_dir)
                    self._cleanup_txn_tmp_files()
                    return True
            elif had_manifest:
                raise StoreIntegrityError("manifest.json missing during transaction recovery")

        self._restore_and_verify(txn_dir, entries, pre_sha)
        return True

    # --- reading -----------------------------------------------------------------------------

    def obs_files(self, source: str | None = None) -> list[Path]:
        """Return sorted observation JSONL files, optionally filtered to one ``source``."""
        if source is not None:
            validate_source_id(source)
        committed = self._query_jsonl_paths("obs", source)
        if committed is not None:
            return committed
        base = self.root / "obs"
        if not base.is_dir():
            return []
        dirs = (
            [base / source]
            if source
            else sorted(p for p in base.iterdir() if p.is_dir() and not p.is_symlink())
        )
        return sorted(f for d in dirs if d.is_dir() and not d.is_symlink() for f in d.glob("*.jsonl"))

    def receipt_files(self, source: str | None = None) -> list[Path]:
        """Return sorted compact confirmation-receipt JSONL files, optionally filtered to ``source``."""
        if source is not None:
            validate_source_id(source)
        committed = self._query_jsonl_paths("receipts", source)
        if committed is not None:
            return committed
        base = self.root / "receipts"
        if not base.is_dir():
            return []
        dirs = (
            [base / source]
            if source
            else sorted(p for p in base.iterdir() if p.is_dir() and not p.is_symlink())
        )
        return sorted(f for d in dirs if d.is_dir() and not d.is_symlink() for f in d.glob("*.jsonl"))

    def _source_ids_with_obs(self, source: str | None = None) -> list[str]:
        if source is not None:
            validate_source_id(source)
            return [source]
        committed_obs = self._query_jsonl_paths("obs", None)
        if committed_obs is not None:
            committed_receipts = self._query_jsonl_paths("receipts", None) or []
            return sorted({path.parent.name for path in (*committed_obs, *committed_receipts)})
        ids: set[str] = set()
        for sub in ("obs", "receipts"):
            base = self.root / sub
            if base.is_dir():
                ids.update(p.name for p in base.iterdir() if p.is_dir() and not p.is_symlink())
        return sorted(ids)

    @staticmethod
    def _row_int_field(row: Mapping[str, Any], field: str, default: int = 0) -> int:
        val = row.get(field, default)
        if not _is_int(val):
            raise ValueError(f"invalid {field}: {val!r}")
        return int(val)

    @staticmethod
    def _row_str_field(row: Mapping[str, Any], field: str, *, allow_empty: bool = True) -> str:
        val = row.get(field)
        if not isinstance(val, str) or (not allow_empty and not val):
            raise ValueError(f"invalid {field}: {val!r}")
        return val

    def receipt_index(
        self, source: str
    ) -> tuple[dict[tuple[str, int], dict[str, Any]], dict[tuple[str, int], tuple[str, int]]]:
        """Return ``(obs_by_key, receipt_to_base_key)`` indexed by ``(run_id, source_order)``."""
        validate_source_id(source)
        obs_by_key: dict[tuple[str, int], dict[str, Any]] = {}
        seen: set[tuple[str, int]] = set()
        for f in self.obs_files(source):
            for row in read_jsonl(f):
                rid = row.get("run_id")
                if rid is not None and not isinstance(rid, str):
                    raise ValueError(f"invalid run_id: {rid!r}")
                key = (rid or "", self._row_int_field(row, "source_order", 0))
                _reject_duplicate_key(seen, key, rid, f, self.root)
                obs_by_key[key] = row
        receipt_to_base: dict[tuple[str, int], tuple[str, int]] = {}
        for rf in self.receipt_files(source):
            for rec in read_jsonl(rf):
                r_key = (
                    self._row_str_field(rec, "run_id"),
                    self._row_int_field(rec, "source_order", 0),
                )
                _reject_duplicate_key(seen, r_key, r_key[0], rf, self.root)
                b_key = (
                    self._row_str_field(rec, "base_run_id"),
                    self._row_int_field(rec, "base_source_order", 0),
                )
                receipt_to_base[r_key] = b_key
        return obs_by_key, receipt_to_base

    def observations(
        self,
        source: str | None = None,
        *,
        include_receipts: bool = True,
        required_fields: Sequence[str] = (),
    ) -> Iterator[dict[str, Any]]:
        """Yield observations, checking requested fields before materializing receipts."""
        for src_id in self._source_ids_with_obs(source):
            obs_by_key: dict[tuple[str, int], dict[str, Any]] = {}
            seen: set[tuple[str, int]] = set()
            for f in self.obs_files(src_id):
                for row in self._query_jsonl(f):
                    for field in required_fields:
                        if field not in row:
                            raise ValueError(f"{f}: missing observation field {field!r}")
                    rid = row.get("run_id")
                    if rid is not None and not isinstance(rid, str):
                        raise ValueError(f"invalid run_id: {rid!r}")
                    key = (rid or "", self._row_int_field(row, "source_order", 0))
                    _reject_duplicate_key(seen, key, rid, f, self.root)
                    obs_by_key[key] = row
                    yield row
            if include_receipts:
                for rf in self.receipt_files(src_id):
                    rel = rf.relative_to(self.root).as_posix()
                    for rec in self._query_jsonl(rf):
                        r_key = (
                            self._row_str_field(rec, "run_id"),
                            self._row_int_field(rec, "source_order", 0),
                        )
                        _reject_duplicate_key(seen, r_key, r_key[0], rf, self.root)
                        b_key = (
                            self._row_str_field(rec, "base_run_id"),
                            self._row_int_field(rec, "base_source_order", 0),
                        )
                        base_row = obs_by_key.get(b_key)
                        if base_row is None:
                            raise StoreIntegrityError(
                                f"dangling receipt reference in {rel}: missing {b_key!r}"
                            )
                        yield hydrate_receipt(rec, base_row)

    def observations_by_event(
        self,
        source: str,
        *,
        extra_rows: Sequence[dict[str, Any]] = (),
    ) -> dict[tuple[str, datetime], list[dict[str, Any]]]:
        """Group observations for ``source`` by ``(series, parsed_event_utc)`` in receipt order."""
        validate_source_id(source)
        grouped: dict[tuple[str, datetime], list[dict[str, Any]]] = defaultdict(list)
        for row in self.observations(source):
            series = self._row_str_field(row, "series", allow_empty=False)
            ev_time = self._row_str_field(row, "event_time", allow_empty=False)
            grouped[(series, parse_utc(ev_time))].append(row)
        for row in extra_rows:
            series = self._row_str_field(row, "series", allow_empty=False)
            ev_time = self._row_str_field(row, "event_time", allow_empty=False)
            grouped[(series, parse_utc(ev_time))].append(row)
        for rows in grouped.values():
            rows.sort(key=obs_order_key)
        return dict(grouped)

    def latest_index(self, source: str) -> dict[ObsKey, dict[str, Any]]:
        """Return the latest row in receipt order for each ``(series, event_time)`` in ``source``."""
        validate_source_id(source)
        idx: dict[ObsKey, dict[str, Any]] = {}
        for (series, ev_dt), rows in self.observations_by_event(source).items():
            ev_key = iso_event(ev_dt) or rows[-1]["event_time"]
            idx[(series, ev_key)] = rows[-1]
        return idx

    def derive_revisions(
        self,
        source: str,
        *,
        extra_rows: Sequence[dict[str, Any]] = (),
    ) -> list[dict[str, Any]]:
        """Derive the canonical revision log for ``source`` from observations and receipts."""
        validate_source_id(source)
        grouped = self.observations_by_event(source, extra_rows=extra_rows)
        revs: list[dict[str, Any]] = []
        for (_, _), rows in sorted(grouped.items(), key=lambda kv: kv[0]):
            prev: dict[str, Any] | None = None
            for row in rows:
                if prev is None:
                    prev = row
                    continue
                if same_value(row["value"], prev["value"]):
                    continue
                revs.append(_revision_record(prev, row))
                prev = row
        return revs

    def runs(self) -> Iterator[dict[str, Any]]:
        """Yield all run records in chronological file order.

        Inside ``committed_query`` the run logs are the ones listed in the committed manifest,
        checked against their digests.
        """
        files = getattr(self._local, "manifest_files", None)
        if files is not None:
            paths = sorted(
                self.root / rel
                for rel in files
                if len(PurePosixPath(rel).parts) == 2
                and PurePosixPath(rel).parts[0] == "runs"
                and rel.endswith(".jsonl")
            )
            for f in paths:
                yield from self._query_jsonl(f)
            return
        base = self.root / "runs"
        if base.is_dir():
            for f in sorted(base.glob("*.jsonl")):
                yield from read_jsonl(f)

    def runs_since(
        self, offsets: Mapping[str, Any]
    ) -> tuple[list[dict[str, Any]], dict[str, int]]:
        """Return run records appended after ``offsets`` and the new offsets.

        ``offsets`` maps a ``runs/`` file name to the number of bytes already read from it.
        A file is read again from the start when its offset is not a whole number, lies past
        the end of the file, or does not fall just after a newline. Only complete lines are
        read, so the returned offsets always end on a record boundary.
        """
        base = self.root / "runs"
        records: list[dict[str, Any]] = []
        new_offsets: dict[str, int] = {}
        if not base.is_dir():
            return records, new_offsets
        for f in sorted(base.glob("*.jsonl")):
            start = offsets.get(f.name, 0)
            if isinstance(start, bool) or not isinstance(start, int) or start < 0:
                start = 0
            with f.open("rb") as fh:
                size = os.fstat(fh.fileno()).st_size
                if start > size:
                    start = 0
                elif start > 0:
                    fh.seek(start - 1)
                    if fh.read(1) != b"\n":
                        start = 0
                fh.seek(start)
                data = fh.read()
            end = data.rfind(b"\n") + 1
            text = data[:end].decode("utf-8")
            records.extend(_parse_jsonl(iter(text.splitlines()), f))
            new_offsets[f.name] = start + end
        return records, new_offsets

    def status(self) -> dict[str, Any]:
        """Return the parsed ``status.json`` document, or an empty skeleton if absent."""
        p = self.root / "status.json"
        files = getattr(self._local, "manifest_files", None)
        if files is not None:
            if "status.json" not in files:
                return {"dataset": self.dataset, "sources": {}}
            return json.loads(self._committed_bytes(p))
        if not p.exists():
            return {"dataset": self.dataset, "sources": {}}
        doc: dict[str, Any] = json.loads(p.read_text(encoding="utf-8"))
        return doc

    def has_store_files(self) -> bool:
        """Return True if the store directory has a manifest, tracked store file, or active txn."""
        if not self.root.exists():
            return False
        if self._txn_dir().exists():
            return True
        return self._has_non_txn_store_files()

    # --- writing -----------------------------------------------------------------------------

    def _validate_rel_target(self, rel: str) -> None:
        if not _is_safe_manifest_key(self.root.resolve(), rel):
            raise ValueError(f"unsafe store relative path: {rel!r}")

    @_locked_write
    def _append(self, rel: str, rows: list[dict[str, Any]]) -> None:
        if not rows:
            return
        self._validate_rel_target(rel)
        self._record_for_txn(rel)
        p = self.root / rel
        orig = p.read_bytes() if p.exists() else b""
        prefix = orig + (b"\n" if orig and not orig.endswith(b"\n") else b"")
        added = "".join(dumps(r) + "\n" for r in rows).encode("utf-8")
        self._write_bytes_atomic(p, prefix + added)

    def raw_rel_path(self, source: str, run_id: str, body: bytes, *, backfill: bool) -> tuple[str, str]:
        """Compute the content-addressed relative raw archive path and body SHA-256 digest."""
        validate_source_id(source)
        digest = sha256_bytes(body)
        month = f"{run_id[:4]}-{run_id[4:6]}"
        rel = f"raw/{source}/{month}/{digest}{'-backfill' if backfill else ''}.json.gz"
        self._validate_rel_target(rel)
        return rel, digest

    @_locked_write
    def write_raw(self, source: str, run_id: str, body: bytes, *, backfill: bool) -> tuple[str, str]:
        """Persist a raw response body as write-once, content-addressed deterministic gzip (mtime 0).

        Returns ``(rel_path, sha256)``. If an archive already exists for the same content digest,
        its decompressed bytes are verified via bounded streaming against ``body`` instead of
        overwriting the file.
        """
        rel, digest = self.raw_rel_path(source, run_id, body, backfill=backfill)
        p = self.root / rel
        if _has_symlink_component(self.root, rel):
            raise StoreIntegrityError(f"symlink not allowed for raw archive {rel}")
        _mkdirs_durable(p.parent)
        if p.exists():
            try:
                matched = _gzip_matches_bytes(p, body)
            except (OSError, EOFError, gzip.BadGzipFile, zlib.error) as exc:
                raise StoreIntegrityError(f"corrupt existing raw archive {rel}: {exc}") from exc
            if not matched:
                raise StoreIntegrityError(
                    f"existing raw archive {rel} does not match expected digest {digest}"
                )
            return rel, digest

        self._record_for_txn(rel)
        gz_bytes = _deterministic_gzip(body)
        tmp = p.parent / f".{p.name}.{secrets.token_hex(4)}.tmp"

        def check_existing() -> None:
            try:
                matched = _gzip_matches_bytes(p, body)
            except (OSError, EOFError, gzip.BadGzipFile, zlib.error) as exc:
                raise StoreIntegrityError(f"corrupt existing raw archive {rel}: {exc}") from exc
            if not matched:
                raise StoreIntegrityError(
                    f"existing raw archive {rel} does not match expected digest {digest}"
                ) from None

        try:
            _write_file_durable(tmp, gz_bytes)
            try:
                os.link(tmp, p)
            except FileExistsError:
                check_existing()
            except OSError as exc:
                if exc.errno not in (errno.EPERM, errno.EXDEV, errno.ENOTSUP, errno.EOPNOTSUPP):
                    raise
                # No hard links here: create the archive in place. If another copy appeared
                # first, accept it only when it holds the same body.
                try:
                    _write_file_durable(p, gz_bytes)
                except FileExistsError:
                    check_existing()
            _fsync_dir(p.parent)
        finally:
            if tmp.exists():
                tmp.unlink(missing_ok=True)
        return rel, digest

    def append_obs(self, source: str, month: str, rows: list[dict[str, Any]]) -> None:
        """Append observation records to ``obs/<source>/<month>.jsonl``."""
        validate_source_id(source)
        self._append(f"obs/{source}/{month}.jsonl", rows)

    def append_receipts(self, source: str, month: str, rows: list[dict[str, Any]]) -> None:
        """Append compact confirmation receipt records to ``receipts/<source>/<month>.jsonl``."""
        validate_source_id(source)
        self._append(f"receipts/{source}/{month}.jsonl", rows)

    def append_revisions(self, source: str, rows: list[dict[str, Any]]) -> None:
        """Append revision records to ``revisions/<source>.jsonl``."""
        validate_source_id(source)
        self._append(f"revisions/{source}.jsonl", rows)

    @_locked_write
    def write_revisions(self, source: str, rows: Sequence[dict[str, Any]]) -> None:
        """Atomically write the canonical derived revision log to ``revisions/<source>.jsonl``."""
        validate_source_id(source)
        rel = f"revisions/{source}.jsonl"
        self._validate_rel_target(rel)
        p = self.root / rel
        if not rows:
            if p.exists():
                self._record_for_txn(rel)
                self._unlink_durable(p)
            return
        self._record_for_txn(rel)
        content = "".join(dumps(r) + "\n" for r in rows).encode("utf-8")
        self._write_bytes_atomic(p, content)

    @_locked_write
    def sync_revisions(self, source: str) -> list[dict[str, Any]]:
        """Derive ``revisions/<source>.jsonl`` from observations/receipts and write it atomically."""
        validate_source_id(source)
        derived = self.derive_revisions(source)
        self.write_revisions(source, derived)
        return derived

    @_locked_write
    def commit_source_obs(
        self,
        source: str,
        month: str,
        new_rows: list[dict[str, Any]],
        derived_revs: Sequence[dict[str, Any]],
        *,
        receipt_rows: Sequence[dict[str, Any]] = (),
    ) -> None:
        """Stage and atomically commit observations, receipts, and derived revisions for ``source``.

        Participates in any active outer ``transaction()`` (or opens one when called standalone),
        and rolls back partial observation/receipt writes on any error (including
        ``KeyboardInterrupt`` / ``BaseException``) before re-raising.
        """
        validate_source_id(source)
        obs_rel = f"obs/{source}/{month}.jsonl"
        rec_rel = f"receipts/{source}/{month}.jsonl"
        rev_rel = f"revisions/{source}.jsonl"
        self._validate_rel_target(obs_rel)
        self._validate_rel_target(rec_rel)
        self._validate_rel_target(rev_rel)
        obs_path = self.root / obs_rel
        rec_path = self.root / rec_rel
        rev_path = self.root / rev_rel

        existing_revs: list[dict[str, Any]] = list(read_jsonl(rev_path)) if rev_path.is_file() else []
        revs_need_write = not _revisions_match_existing(existing_revs, derived_revs) or (
            not derived_revs and rev_path.exists()
        )
        if not new_rows and not receipt_rows and not revs_need_write:
            return

        with self.transaction():
            obs_existed = obs_path.exists()
            obs_orig_bytes = obs_path.read_bytes() if (new_rows and obs_existed) else b""
            obs_committed = False

            rec_existed = rec_path.exists()
            rec_orig_bytes = rec_path.read_bytes() if (receipt_rows and rec_existed) else b""
            rec_committed = False

            try:
                if new_rows:
                    self._record_for_txn(obs_rel)
                    obs_prefix = obs_orig_bytes + (
                        b"\n" if obs_orig_bytes and not obs_orig_bytes.endswith(b"\n") else b""
                    )
                    added_obs = "".join(dumps(r) + "\n" for r in new_rows).encode("utf-8")
                    self._write_bytes_atomic(obs_path, obs_prefix + added_obs)
                    obs_committed = True
                if receipt_rows:
                    self._record_for_txn(rec_rel)
                    rec_prefix = rec_orig_bytes + (
                        b"\n" if rec_orig_bytes and not rec_orig_bytes.endswith(b"\n") else b""
                    )
                    added_rec = "".join(dumps(r) + "\n" for r in receipt_rows).encode("utf-8")
                    self._write_bytes_atomic(rec_path, rec_prefix + added_rec)
                    rec_committed = True
                if revs_need_write:
                    self.write_revisions(source, derived_revs)
            except BaseException:
                if rec_committed:
                    if rec_existed:
                        self._write_bytes_atomic(rec_path, rec_orig_bytes)
                    else:
                        self._unlink_durable(rec_path)
                if obs_committed:
                    if obs_existed:
                        self._write_bytes_atomic(obs_path, obs_orig_bytes)
                    else:
                        self._unlink_durable(obs_path)
                raise

    def append_run(self, month: str, run: dict[str, Any]) -> None:
        """Append a run log record to ``runs/<month>.jsonl``."""
        self._append(f"runs/{month}.jsonl", [run])

    @_locked_write
    def _remove_raw(self, rel: str) -> None:
        self._validate_rel_target(rel)
        self._record_for_txn(rel)
        self._unlink_durable(self.root / rel)

    @_locked_write
    def write_json(self, rel: str, obj: Any) -> None:
        """Atomically write pretty-printed strict JSON (rejecting NaN/Infinity) to ``rel``."""
        self._validate_rel_target(rel)
        self._record_for_txn(rel)
        p = self.root / rel
        payload = (
            json.dumps(obj, sort_keys=True, indent=1, ensure_ascii=False, allow_nan=False) + "\n"
        ).encode("utf-8")
        self._write_bytes_atomic(p, payload)

    @_locked_write
    def write_text(self, rel: str, text: str) -> None:
        """Atomically write UTF-8 text to ``rel`` inside the store."""
        self._validate_rel_target(rel)
        self._record_for_txn(rel)
        p = self.root / rel
        self._write_bytes_atomic(p, text.encode("utf-8"))

    def _scan_store_tree(self) -> tuple[list[tuple[str, Path]], list[str], list[str]]:
        """Walk the store without following symlinks, returning ``(regular_files, symlinks, tmp_files)``."""
        regular: list[tuple[str, Path]] = []
        symlinks: list[str] = []
        tmp_files: list[str] = []
        if not self.root.exists():
            return regular, symlinks, tmp_files
        for dirpath, dirnames, filenames in os.walk(self.root, followlinks=False):
            dp = Path(dirpath)
            rel_dir = dp.relative_to(self.root)
            keep_dirs: list[str] = []
            for dname in sorted(dirnames):
                dpath = dp / dname
                rel_d = (rel_dir / dname).as_posix() if rel_dir != Path(".") else dname
                if rel_dir == Path(".") and dname in (".git", _TXN_DIR):
                    continue
                if dpath.is_symlink():
                    symlinks.append(rel_d)
                    continue
                keep_dirs.append(dname)
            dirnames[:] = keep_dirs
            for fname in sorted(filenames):
                fpath = dp / fname
                rel_f = (rel_dir / fname).as_posix() if rel_dir != Path(".") else fname
                if rel_dir == Path(".") and fname == _LOCK_FILE:
                    continue
                if fpath.is_symlink():
                    symlinks.append(rel_f)
                    continue
                if rel_f == "manifest.json":
                    continue
                if rel_f.endswith(".tmp"):
                    tmp_files.append(rel_f)
                    continue
                if fpath.is_file():
                    regular.append((rel_f, fpath))
        regular.sort(key=lambda item: item[0])
        symlinks.sort()
        tmp_files.sort()
        return regular, symlinks, tmp_files

    def _iter_manifest_paths(self) -> Iterator[tuple[str, Path]]:
        regular, _, _ = self._scan_store_tree()
        yield from regular

    @_locked_write
    def write_manifest(
        self, generated_at: str, collector_commit: str | None, *, partitioned: bool = False
    ) -> dict[str, Any]:
        """Generate and atomically write ``manifest.json`` covering every regular file in the store.

        Set partitioned=True once to opt into monthly manifests. Subsequent writes retain the layout.
        Refuses to follow or hash symlinks inside the store.
        """
        root = self.root / "manifest.json"
        if root.is_symlink():
            raise StoreIntegrityError("symlink not allowed manifest.json")
        try:
            previous = json.loads(root.read_bytes()) if root.is_file() else {}
        except ValueError as exc:
            raise StoreIntegrityError("invalid manifest.json") from exc
        if not isinstance(previous, dict):
            raise StoreIntegrityError("manifest.json root must be a JSON object")
        if previous.get("schema_version") == 4 or partitioned:
            old = previous.get("root_files") if previous.get("schema_version") == 4 else {}
            if not isinstance(old, dict):
                raise StoreIntegrityError("manifest.json has an invalid root_files map")
            with self.transaction():
                return self._write_manifest(generated_at, collector_commit, old)
        return self._write_manifest(generated_at, collector_commit, None)

    def _write_manifest(
        self, generated_at: str, collector_commit: str | None, partitions: dict[str, Any] | None
    ) -> dict[str, Any]:
        regular, symlinks, _ = self._scan_store_tree()
        if symlinks:
            raise StoreIntegrityError(
                "refusing to write manifest with symlink(s) in store",
                [f"symlink not allowed {rel}" for rel in symlinks],
            )
        files: dict[str, Any] = {}
        monthly: dict[str, dict[str, Any]] = defaultdict(dict)
        total = 0
        for rel, p in regular:
            if partitions is not None and rel.startswith("manifests/"):
                if not _PARTITION.fullmatch(rel) or rel not in partitions:
                    raise StoreIntegrityError(f"unexpected manifest partition {rel}")
                continue
            # Size, digest and row count all come from the same read, so the entry describes
            # one version of the file even if something else touches it meanwhile.
            entry = _scan_file_entry(p, count_rows=rel.endswith(".jsonl"))
            total += entry["bytes"]
            month = _file_month(rel) if partitions is not None else None
            if month:
                monthly[f"manifests/{month}.json"][rel] = entry
            else:
                files[rel] = entry
        if partitions is not None:
            if any(k.startswith("manifests/") and k not in monthly for k in partitions):
                raise StoreIntegrityError("refusing to drop a manifest partition")
            for rel, entries in monthly.items():
                payload = dumps(entries) + "\n"
                data = payload.encode("utf-8")
                if rel not in partitions or self._verified_bytes(self.root / rel, partitions[rel]) != data:
                    self.write_text(rel, payload)
                files[rel] = {"bytes": len(data), "sha256": sha256_bytes(data)}
                total += len(data)
        doc = {
            "dataset": self.dataset,
            "schema_version": 4 if partitions is not None else SCHEMA_VERSION,
            "generated_at": generated_at,
            "collector_commit": collector_commit,
            "total_bytes": total,
            "root_files" if partitions is not None else "files": files,
        }
        self.write_json("manifest.json", doc)
        if self._txn_depth > 0:
            self._txn_manifest_written = True
        return doc

    # --- verification ------------------------------------------------------------------------

    def verify_consistency(self, *, manifest_files: set[str] | None = None) -> list[str]:
        """Verify raw archive digests, receipt back-references, and revision-log derivation.

        When ``manifest_files`` is provided, also requires every referenced raw archive to be
        present in the manifest's file map. Never raises on malformed store files; returns a list
        of problem strings instead.
        """
        bad: list[str] = []
        root_resolved = self.root.resolve()
        decompressed_cache: dict[str, tuple[str | None, str | None]] = {}

        def _check_raw_ref(raw_obj: Any, context: str) -> None:
            if not isinstance(raw_obj, dict):
                bad.append(f"invalid raw reference in {context}")
                return
            raw_path = raw_obj.get("path")
            raw_sha = raw_obj.get("sha256")
            if not isinstance(raw_path, str) or not _is_safe_manifest_key(root_resolved, raw_path):
                bad.append(f"invalid raw path {raw_path!r} in {context}")
                return
            if not isinstance(raw_sha, str) or not _SHA256_RE.fullmatch(raw_sha):
                bad.append(f"invalid raw sha256 for {raw_path} in {context}")
                return
            if manifest_files is not None and raw_path not in manifest_files:
                bad.append(f"unlisted raw archive {raw_path} referenced by {context}")
                return
            if raw_path not in decompressed_cache:
                full = self.root / raw_path
                if _has_symlink_component(self.root, raw_path):
                    decompressed_cache[raw_path] = (None, f"symlink not allowed {raw_path}")
                elif not full.is_file():
                    decompressed_cache[raw_path] = (None, f"missing raw archive {raw_path}")
                else:
                    try:
                        digest = _stream_gzip_sha256(full, max_bytes=MAX_RAW_DECOMPRESSED_BYTES)
                        decompressed_cache[raw_path] = (digest, None)
                    except (OSError, EOFError, gzip.BadGzipFile, zlib.error, ValueError) as exc:
                        decompressed_cache[raw_path] = (None, f"corrupt raw archive {raw_path}: {exc}")
            actual_sha, err = decompressed_cache[raw_path]
            if err is not None:
                bad.append(f"{err} referenced by {context}")
            elif actual_sha != raw_sha:
                bad.append(f"raw digest mismatch for {raw_path} in {context}")

        # 1. Observations: raw digest checks + index per-source rows for receipt/revision verification
        obs_base = self.root / "obs"
        obs_sources: set[str] = set()
        obs_by_source: dict[str, dict[tuple[str, int], dict[str, Any]]] = {}
        keys_by_source: dict[str, set[tuple[str, int]]] = defaultdict(set)
        if obs_base.is_dir() and not obs_base.is_symlink():
            for src_dir in sorted(p for p in obs_base.iterdir() if p.is_dir() and not p.is_symlink()):
                src_id = src_dir.name
                obs_sources.add(src_id)
                idx = obs_by_source.setdefault(src_id, {})
                for obs_file in sorted(src_dir.glob("*.jsonl")):
                    if obs_file.is_symlink():
                        continue
                    rel = obs_file.relative_to(self.root).as_posix()
                    try:
                        for lineno, row in enumerate(read_jsonl(obs_file), 1):
                            ctx = f"{rel}:{lineno}"
                            _check_raw_ref(row.get("raw"), ctx)
                            r_order = row.get("source_order", 0)
                            if (
                                not isinstance(row.get("series"), str)
                                or not row["series"]
                                or not isinstance(row.get("event_time"), str)
                                or not isinstance(row.get("first_observed_time"), str)
                                or not _is_int(r_order)
                            ):
                                bad.append(f"malformed observation fields in {ctx}")
                                continue
                            if isinstance(row.get("run_id"), str):
                                key = (row["run_id"], int(r_order))
                                if key in keys_by_source[src_id]:
                                    bad.append(f"duplicate run_id/source_order {key[0]}/{key[1]} in {ctx}")
                                keys_by_source[src_id].add(key)
                                idx[key] = row
                    except (OSError, ValueError, TypeError, KeyError) as exc:
                        bad.append(f"malformed observation log {rel}: {exc}")

        # 1b. Confirmation receipts: raw digest checks + back-reference checks
        rec_base = self.root / "receipts"
        rec_sources: set[str] = set()
        if rec_base.is_dir() and not rec_base.is_symlink():
            for src_dir in sorted(p for p in rec_base.iterdir() if p.is_dir() and not p.is_symlink()):
                src_id = src_dir.name
                rec_sources.add(src_id)
                idx = obs_by_source.get(src_id, {})
                for rec_file in sorted(src_dir.glob("*.jsonl")):
                    if rec_file.is_symlink():
                        continue
                    rel = rec_file.relative_to(self.root).as_posix()
                    try:
                        for lineno, rec in enumerate(read_jsonl(rec_file), 1):
                            ctx = f"{rel}:{lineno}"
                            _check_raw_ref(rec.get("raw"), ctx)
                            b_run = rec.get("base_run_id")
                            b_ord = rec.get("base_source_order")
                            s_ord = rec.get("source_order")
                            if (
                                not isinstance(rec.get("series"), str)
                                or not isinstance(rec.get("event_time"), str)
                                or not isinstance(rec.get("first_observed_time"), str)
                                or not isinstance(rec.get("assumed_available_time"), str)
                                or not isinstance(rec.get("backfill"), bool)
                                or not isinstance(rec.get("endpoint"), str)
                                or not isinstance(rec.get("run_id"), str)
                                or not _is_int(s_ord)
                                or not isinstance(b_run, str)
                                or not _is_int(b_ord)
                            ):
                                bad.append(f"malformed receipt fields in {ctx}")
                                continue
                            r_key = (rec["run_id"], int(s_ord))
                            if r_key in keys_by_source[src_id]:
                                bad.append(f"duplicate run_id/source_order {r_key[0]}/{r_key[1]} in {ctx}")
                            keys_by_source[src_id].add(r_key)
                            try:
                                ev_dt = parse_utc(rec["event_time"])
                                parse_utc(rec["first_observed_time"])
                                parse_utc(rec["assumed_available_time"])
                            except ValueError:
                                bad.append(f"invalid receipt timestamp in {ctx}")
                                continue
                            base_row = idx.get((b_run, int(b_ord)))
                            if base_row is None:
                                bad.append(f"dangling receipt base reference {(b_run, b_ord)} in {ctx}")
                                continue
                            try:
                                base_ev_dt = parse_utc(str(base_row.get("event_time")))
                            except ValueError:
                                bad.append(f"mismatched receipt base event in {ctx}")
                                continue
                            if base_row.get("series") != rec["series"] or base_ev_dt != ev_dt:
                                bad.append(f"mismatched receipt base event in {ctx}")
                    except (OSError, ValueError, TypeError, KeyError) as exc:
                        bad.append(f"malformed receipt log {rel}: {exc}")

        # 2. Runs: raw digest checks
        runs_base = self.root / "runs"
        if runs_base.is_dir() and not runs_base.is_symlink():
            for run_file in sorted(runs_base.glob("*.jsonl")):
                if run_file.is_symlink():
                    continue
                rel = run_file.relative_to(self.root).as_posix()
                try:
                    for lineno, rec in enumerate(read_jsonl(run_file), 1):
                        sources_list = rec.get("sources")
                        if not isinstance(sources_list, list):
                            bad.append(f"malformed run record sources in {rel}:{lineno}")
                            continue
                        for entry in sources_list:
                            if not isinstance(entry, dict):
                                bad.append(f"malformed run source entry in {rel}:{lineno}")
                                continue
                            src_name = entry.get("source", "?")
                            if entry.get("raw") is not None:
                                _check_raw_ref(entry["raw"], f"{rel}:{lineno} ({src_name})")
                            raw_pages = entry.get("raw_pages")
                            if raw_pages is not None:
                                if not isinstance(raw_pages, list):
                                    bad.append(f"malformed raw_pages in {rel}:{lineno} ({src_name})")
                                else:
                                    for idx_p, page_item in enumerate(raw_pages, 1):
                                        if not isinstance(page_item, dict) or page_item.get("raw") is None:
                                            bad.append(
                                                f"malformed raw_pages[{idx_p}] in {rel}:{lineno} ({src_name})"
                                            )
                                        else:
                                            _check_raw_ref(
                                                page_item["raw"],
                                                f"{rel}:{lineno} ({src_name} page {idx_p})",
                                            )
                except (OSError, ValueError, TypeError, KeyError) as exc:
                    bad.append(f"malformed run log {rel}: {exc}")

        # 3. Revisions: verify revisions/<source>.jsonl matches observations + receipts in receipt order
        rev_base = self.root / "revisions"
        rev_sources: set[str] = set()
        if rev_base.is_dir() and not rev_base.is_symlink():
            for rev_file in sorted(rev_base.glob("*.jsonl")):
                if not rev_file.is_symlink():
                    rev_sources.add(rev_file.stem)
        for src_id in sorted(obs_sources | rec_sources | rev_sources):
            rev_file = self.root / f"revisions/{src_id}.jsonl"
            try:
                derived = self.derive_revisions(src_id)
            except (OSError, ValueError, TypeError, KeyError, StoreIntegrityError) as exc:
                bad.append(f"cannot derive revisions for {src_id}: {exc}")
                continue
            if not derived:
                if rev_file.is_file() and not rev_file.is_symlink():
                    try:
                        existing = list(read_jsonl(rev_file))
                    except (OSError, ValueError, TypeError) as exc:
                        bad.append(f"malformed revision log revisions/{src_id}.jsonl: {exc}")
                        continue
                    if existing:
                        bad.append(f"revision log mismatch revisions/{src_id}.jsonl")
                continue
            if not rev_file.is_file() or rev_file.is_symlink():
                bad.append(f"missing revision log revisions/{src_id}.jsonl")
                continue
            try:
                existing = list(read_jsonl(rev_file))
            except (OSError, ValueError, TypeError) as exc:
                bad.append(f"malformed revision log revisions/{src_id}.jsonl: {exc}")
                continue
            try:
                matched = _revisions_match_existing(existing, derived)
            except (ValueError, TypeError) as exc:
                bad.append(f"malformed revision log revisions/{src_id}.jsonl: {exc}")
                continue
            if not matched:
                bad.append(f"revision log mismatch revisions/{src_id}.jsonl")

        return bad

    def _verify_manifest_tree(self) -> list[str]:
        p = self.root / "manifest.json"
        if p.is_symlink():
            return ["symlink not allowed manifest.json"]
        if not p.is_file():
            return ["manifest.json missing"]
        try:
            doc = json.loads(p.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            return [f"manifest.json invalid JSON: {exc}"]
        if not isinstance(doc, dict):
            return ["manifest.json root must be a JSON object"]

        bad: list[str] = []
        dataset = doc.get("dataset")
        if not isinstance(dataset, str) or not dataset.strip():
            bad.append("manifest.json invalid dataset")
        schema_ver = doc.get("schema_version")
        if not _is_int(schema_ver) or schema_ver not in SUPPORTED_SCHEMA_VERSIONS:
            bad.append(f"manifest.json invalid schema_version: {schema_ver!r}")
        gen_at = doc.get("generated_at")
        if not isinstance(gen_at, str):
            bad.append("manifest.json invalid generated_at")
        else:
            try:
                parse_utc(gen_at)
            except ValueError:
                bad.append(f"manifest.json invalid generated_at: {gen_at!r}")
        if "collector_commit" not in doc or (
            doc["collector_commit"] is not None and not isinstance(doc["collector_commit"], str)
        ):
            bad.append("manifest.json invalid collector_commit")
        total_bytes = doc.get("total_bytes")
        if not _is_int(total_bytes) or total_bytes < 0:
            bad.append("manifest.json invalid total_bytes")

        try:
            manifest_files = self._manifest_files(doc)
        except _QueryMismatch as exc:
            bad.append(str(exc))
            return bad

        root_resolved = self.root.resolve()
        valid_listed: set[str] = set()
        reported_symlinks: set[str] = set()
        computed_total = 0
        all_sizes_valid = True
        for rel, entry in manifest_files.items():
            if not isinstance(rel, str) or not _is_safe_manifest_key(root_resolved, rel):
                bad.append(f"invalid path {rel}")
                all_sizes_valid = False
                continue
            valid_listed.add(rel)
            if not isinstance(entry, dict):
                bad.append(f"invalid entry {rel}")
                all_sizes_valid = False
                continue
            entry_bytes = entry.get("bytes")
            entry_sha = entry.get("sha256")
            if not _is_int(entry_bytes) or entry_bytes < 0:
                bad.append(f"invalid bytes for {rel}")
                all_sizes_valid = False
                continue
            if not isinstance(entry_sha, str) or not _SHA256_RE.fullmatch(entry_sha):
                bad.append(f"invalid sha256 for {rel}")
                all_sizes_valid = False
                continue
            computed_total += entry_bytes
            if _has_symlink_component(self.root, rel):
                bad.append(f"symlink not allowed {rel}")
                reported_symlinks.add(rel)
                continue
            f = self.root / rel
            if not f.is_file():
                bad.append(f"missing {rel}")
                continue
            try:
                actual_size = f.stat().st_size
                actual_sha = sha256_file(f)
            except OSError as exc:
                bad.append(f"unreadable {rel}: {exc}")
                continue
            if actual_size != entry_bytes or actual_sha != entry_sha:
                bad.append(f"changed {rel}")
                continue
            if rel.endswith(".jsonl"):
                entry_rows = entry.get("rows")
                if not _is_int(entry_rows) or entry_rows < 0:
                    bad.append(f"missing or invalid row count {rel}")
                    continue
                try:
                    actual_rows = _count_jsonl_rows(f)
                except OSError as exc:
                    bad.append(f"unreadable {rel}: {exc}")
                    continue
                if actual_rows != entry_rows:
                    bad.append(f"row count mismatch {rel}")
            elif "rows" in entry:
                bad.append(f"unexpected row count on non-jsonl {rel}")

        if _is_int(total_bytes) and total_bytes >= 0 and all_sizes_valid and total_bytes != computed_total:
            bad.append(f"total_bytes mismatch: manifest has {total_bytes}, expected {computed_total}")

        regular, symlinks, tmp_files = self._scan_store_tree()
        for rel in symlinks:
            if rel not in reported_symlinks:
                bad.append(f"symlink not allowed {rel}")
        for rel in tmp_files:
            if rel not in valid_listed:
                bad.append(f"unlisted temporary file {rel}")
            else:
                bad.append(f"leftover temporary file {rel}")
        for rel, _ in regular:
            if rel not in valid_listed:
                bad.append(f"unlisted {rel}")

        bad.extend(self.verify_consistency(manifest_files=valid_listed))
        return bad

    def verify_manifest(self) -> list[str]:
        """Verify every file, schema field, raw body digest, and revision log against ``manifest.json``.

        Checks active transaction markers, manifest schema and field types, missing files, changed
        byte size or SHA-256 digests, mandatory JSONL row counts, ``total_bytes``, unsafe manifest
        keys (absolute paths or ``..`` traversal), unlisted files on disk, decompressed raw archive
        digests referenced by observations, receipts, and runs, and revision-log consistency.
        Returns an empty list when valid; malformed manifests always return clear error messages
        rather than raising tracebacks.
        """
        bad = self._verify_manifest_tree()
        if self._txn_dir().exists():
            bad.insert(0, f"incomplete transaction in progress ({_TXN_DIR}); re-run collect to recover")
        return bad

    def assert_intact_if_existing(self) -> None:
        """Recover any interrupted txn, then verify an existing store or raise ``StoreIntegrityError``."""
        self.recover_if_needed()
        if not self.has_store_files():
            return
        problems = self.verify_manifest()
        if problems:
            raise StoreIntegrityError("refusing to collect into damaged store", problems)
