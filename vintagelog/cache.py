"""Optional, disposable SQLite index over a committed observation snapshot."""

import json
import sqlite3
from collections.abc import Callable, Iterator
from contextlib import closing
from datetime import date, datetime, time
from itertools import groupby
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, TypeVar

from vintagelog import load
from vintagelog._time import parse_utc, resolve_local_cutoff
from vintagelog.store import Store, StoreIntegrityError, dumps

_T = TypeVar("_T")
_Row = dict[str, Any]


class QueryCache:
    """Query a trusted local cache directory outside the store. Call rebuild() after collection."""

    def __init__(self, store: Store, directory: Path, *, include_failed: bool = False) -> None:
        self.store = store
        self.path = directory.resolve() / "vintagelog-query-v1.sqlite3"
        if self.path.is_relative_to(store.root.resolve()) or self.path.is_symlink():
            raise ValueError("cache must be outside the store and not a symlink")
        self.include_failed = include_failed

    def rebuild(self) -> None:
        """Atomically replace the index after verifying and hydrating all committed receipts."""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(dir=self.path.parent) as tmp:
            path = Path(tmp) / self.path.name
            with closing(sqlite3.connect(path)) as db:
                db.execute("CREATE TABLE snapshot (digest TEXT)")
                db.execute("CREATE TABLE obs (series, event_time, available_time, failed, payload)")

                def populate() -> None:
                    db.execute("DELETE FROM snapshot")
                    db.execute("DELETE FROM obs")
                    db.execute("INSERT INTO snapshot VALUES (?)", (self.store._snapshot_digest(),))
                    db.executemany("INSERT INTO obs VALUES (?, ?, ?, ?, ?)", (
                        (r["series"], load._iso(parse_utc(r["event_time"])),
                         load._iso(load._known_from_dt(r, "observed", is_revision=False)),
                         r["validation"] == "fail", dumps(r))
                        for r in self.store.observations()
                    ))

                self.store.committed_query(populate)
                db.execute("CREATE INDEX lookup ON obs(series, event_time, available_time)")
                db.commit()
            path.replace(self.path)

    def _query(
        self, series: str, t: datetime, basis: str, select: Callable[[Iterator[_Row]], _T],
        *, start: datetime | None = None,
    ) -> _T:
        if basis not in load.BASES:
            raise ValueError(f"basis must be one of {load.BASES}")
        cutoff = load._iso(t)

        def read() -> _T:
            with closing(sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True)) as db:
                if db.execute("SELECT digest FROM snapshot").fetchone() != (self.store._snapshot_digest(),):
                    raise StoreIntegrityError("stale query cache; rebuild it after collection")
                where = "series = ?" if self.include_failed else "series = ? AND failed = 0"
                sql = f"SELECT payload FROM obs WHERE {where}"
                params = [series]
                # Assumed estimates need the full chain to distinguish originals from revisions.
                if basis == "observed":
                    sql += " AND available_time <= ?"
                    params.append(cutoff)
                    # Older events can never displace the first day's visible event.
                    if start is not None:
                        sql += f""" AND event_time >= coalesce(
                            (SELECT max(event_time) FROM obs WHERE {where} AND available_time <= ?), '')"""
                        params.extend((series, load._iso(start)))
                cursor = db.execute(sql + " ORDER BY event_time DESC, rowid", params)
                return select(json.loads(payload) for (payload,) in cursor)

        try:
            return self.store.committed_query(read)
        except (sqlite3.DatabaseError, json.JSONDecodeError) as exc:
            raise StoreIntegrityError(f"cannot read query cache {self.path}; rebuild it") from exc

    def as_of(self, series: str, t: datetime, basis: str = "observed") -> _Row | None:
        """Stop at the newest event with an eligible receipt."""

        def latest(rows: Iterator[_Row]) -> _Row | None:
            for _, event in groupby(rows, key=lambda r: parse_utc(r["event_time"])):
                row = load.as_of(list(event), t, basis)
                if row is not None:
                    return row
            return None

        return self._query(series, t, basis, latest)

    def vintage_as_of(self, series: str, t: datetime, basis: str = "observed") -> list[_Row]:
        """Return the latest eligible receipt per event, oldest event first."""
        return self._query(series, t, basis, lambda rows: load.vintage_as_of(list(rows), t, basis))

    def daily(
        self, series: str, start: date, end: date, decision_time: time, basis: str = "observed",
        *, nonexistent: str = "shift_forward",
    ) -> list[_Row]:
        """Run the daily sweep on the indexed series through the final cutoff."""
        if start > end:
            return load.daily([], start, end, decision_time, basis)
        cutoff = resolve_local_cutoff(end, decision_time, nonexistent=nonexistent)
        first = resolve_local_cutoff(start, decision_time, nonexistent=nonexistent)
        return self._query(
            series, cutoff, basis,
            lambda rows: load.daily(list(rows), start, end, decision_time, basis, nonexistent=nonexistent),
            start=first,
        )
