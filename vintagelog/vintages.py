"""Import historical vintages from a CSV file into a store.

One CSV row is one published value: the period it describes, the day or time it
was published, and the number. The importer goes through the store's regular
transaction path, so a locked store, the crash journal and ``manifest.json``
behave exactly as in a collection, and ``vintagelog verify`` stays clean.
"""

from __future__ import annotations

import csv
import io
import math
import re
from dataclasses import dataclass
from datetime import UTC, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any

from vintagelog._time import iso_utc, parse_utc
from vintagelog.store import SCHEMA_VERSION, Store, validate_source_id

#: Values that mean "no observation" in a published file, as collectors do.
MISSING_TOKENS = frozenset({".", "NA", "N/A", ""})

_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_DATETIME_RE = re.compile(r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(:\d{2}(\.\d+)?)?(Z|[+-]\d{2}:?\d{2})?$")
_TIME_RE = re.compile(r"^([01]\d|2[0-3]):[0-5]\d$")


class VintageImportError(ValueError):
    """A CSV the importer refuses; the store is unchanged."""


@dataclass
class ImportResult:
    source: str
    series: str
    imported: int
    already_there: int
    first_vintage: str | None
    last_vintage: str | None
    run_id: str


def _parse_dt(text: str, lineno: int, column: str, zone: timezone | None) -> datetime:
    """Parse one date or timestamp; a value without a zone gets ``zone``.

    Everything is parsed here, so a bad date or an impossible hour comes back as
    a ``VintageImportError`` with the line number instead of a bare Python text.
    """
    m = _DATE_RE.fullmatch(text)
    if m:
        try:
            return datetime(int(text[:4]), int(text[5:7]), int(text[8:10]), tzinfo=UTC)
        except ValueError as exc:
            raise VintageImportError(
                f"line {lineno}: {column!r} value {text!r} is not a real date ({exc})"
            ) from None
    if _DATETIME_RE.fullmatch(text):
        normal = text.replace(" ", "T")
        try:
            if normal.endswith("Z") or re.search(r"[+-]\d{2}:?\d{2}$", normal):
                # The value carries its own zone; parse_utc checks it.
                dt = parse_utc(normal)
            else:
                fmt = "%Y-%m-%dT%H:%M:%S.%f" if "." in normal else (
                    "%Y-%m-%dT%H:%M:%S" if normal.count(":") == 2 else "%Y-%m-%dT%H:%M"
                )
                dt = datetime.strptime(normal, fmt)
        except ValueError as exc:
            raise VintageImportError(
                f"line {lineno}: {column!r} value {text!r} is not a real date or timestamp ({exc})"
            ) from None
        if dt.tzinfo is None:
            if zone is None:
                raise VintageImportError(f"line {lineno}: {column!r} value {text!r} has no UTC offset")
            dt = dt.replace(tzinfo=zone)
        return dt.astimezone(UTC)
    raise VintageImportError(f"line {lineno}: {column!r} value {text!r} is not a date or timestamp")


def _parse_period(raw: str, lineno: int, column: str) -> datetime:
    return _parse_dt(raw.strip(), lineno, column, None)


def _resolve_release_zone(release_tz: str) -> timezone:
    """Resolve ``--release-tz`` without third-party zone data.

    Accepts a fixed UTC offset such as ``UTC`` or ``+05:30``. A named IANA zone is
    refused: an unknown abbreviation would silently pick the wrong end of a day.
    """
    name = release_tz.strip()
    if name.upper() in ("UTC", "Z", "+00:00", "-00:00"):
        return UTC
    m = re.fullmatch(r"([+-])(\d{2}):?(\d{2})", name)
    if not m:
        raise VintageImportError(
            f"--release-tz {release_tz!r} is not a fixed UTC offset (e.g. 'UTC', '+02:00'); "
            "named zones are not accepted because daylight saving could misdate a release"
        )
    sign = 1 if m.group(1) == "+" else -1
    try:
        delta = timedelta(hours=int(m.group(2)), minutes=int(m.group(3)))
        return timezone(sign * delta)
    except ValueError:
        raise VintageImportError(
            f"--release-tz {release_tz!r} is not a real UTC offset: the hour must be 00-23 "
            "and the minute 00-59"
        ) from None


def _vintage_time(raw: str, lineno: int, column: str, zone: timezone, release_time: time | None) -> datetime:
    """Resolve the publication value to a UTC instant.

    A date without a time is the end of that day in ``zone`` (a late end never
    shows a value too early), unless ``release_time`` narrows it.
    """
    text = raw.strip()
    if _DATE_RE.fullmatch(text):
        day = _parse_dt(text, lineno, column, None).replace(tzinfo=None)
        if release_time is not None:
            local = day.replace(hour=release_time.hour, minute=release_time.minute)
        else:
            local = day + timedelta(days=1) - timedelta(seconds=1)
        return local.replace(tzinfo=zone).astimezone(UTC)
    if _DATETIME_RE.fullmatch(text):
        # A value without its own zone uses --release-tz, so "2024-02-13 08:30"
        # with --release-tz -05:00 works instead of dying on a naive timestamp.
        return _parse_dt(text, lineno, column, zone)
    raise VintageImportError(f"line {lineno}: {column!r} value {raw!r} is not a date or timestamp")


def _parse_value(raw: str | None) -> tuple[Any, str, float | None, list[str]]:
    """Return ``(value, validation, value_norm, issues)`` for one CSV cell."""
    text = (raw or "").strip()
    if text in MISSING_TOKENS:
        return text, "fail", None, ["missing_or_not_numeric"]
    try:
        number = float(text)
    except ValueError:
        return text, "fail", None, ["missing_or_not_numeric"]
    # nan, inf, 1e999 and Python's 1_000 are not values of a published file:
    # a number that is not finite is treated like a missing one, and thousand
    # separators are not accepted, so the store never sees them.
    if not math.isfinite(number) or "_" in text:
        return text, "fail", None, ["missing_or_not_numeric"]
    return number, "ok", number, []


def _same_value(stored: Any, value: Any, validation: str) -> bool:
    """Tell whether a stored value and a CSV cell say the same thing.

    Two spellings of "missing" ("NA" and ".") are the same: both mean no
    observation, so they do not stop the import as two values would.
    """
    if validation != "ok":
        return stored is None or (
            isinstance(stored, str) and stored.strip() in MISSING_TOKENS
        )
    if isinstance(stored, str) and stored.strip() in MISSING_TOKENS:
        return False
    return stored == value


def import_vintages(
    store: Store,
    csv_path: Path,
    *,
    source: str,
    series: str,
    period_column: str,
    vintage_column: str,
    value_column: str,
    terms_url: str,
    attribution: str,
    release_time: str | None = None,
    release_tz: str = "UTC",
) -> ImportResult:
    """Import one CSV file of historical vintages into ``store`` as one transaction."""
    validate_source_id(source)
    if not series or not re.fullmatch(r"[A-Za-z0-9_.-]+", series):
        raise VintageImportError(f"invalid series name: {series!r}")
    series_id = f"{source}.{series}"
    # A source the collectors already fetch is refused: its records would come
    # from two providers and the store could not tell them apart.
    st = store.status().get("sources", {}).get(source, {})
    if st and st.get("kind") != "vintage_import":
        raise VintageImportError(
            f"source {source!r} is already collected by the store with kind "
            f"{st.get('kind')!r}; an import must use a new source id"
        )
    zone = _resolve_release_zone(release_tz)
    rel_time = None
    if release_time is not None:
        rel_text = release_time.strip()
        if not _TIME_RE.fullmatch(rel_text):
            raise VintageImportError(f"--release-time {release_time!r} must be HH:MM")
        rel_time = time(int(rel_text[:2]), int(rel_text[3:5]))

    path = Path(csv_path)
    try:
        body = path.read_bytes()
    except OSError as exc:
        raise VintageImportError(f"cannot read {path}: {exc}") from exc
    text = body.decode("utf-8-sig")

    now = datetime.now(UTC)
    run_id = now.strftime("%Y%m%d%H%M%S") + f"{now.microsecond // 1000:03d}"
    month = f"{run_id[:4]}-{run_id[4:6]}"

    # Everything below runs under the store lock, so the list of known rows is
    # read inside it: two imports at the same time cannot both add the same rows.
    with store.transaction():
        # Existing rows for the same key: (event_time, vintage_time) -> (value, where).
        # ``where`` says where the earlier value came from: the store ("run ... record ...")
        # or an earlier line of this same file ("line ... of the file").
        known: dict[tuple[str, str], tuple[Any, str]] = {}
        for row in store.observations(source):
            if row.get("series") != series_id:
                continue
            vt = row.get("vintage_time")
            if vt is None:
                continue
            key = (row["event_time"], str(vt))
            known[key] = (
                row.get("value"),
                f"run {row.get('run_id')} record {row.get('source_order', 0)}",
            )

        rows: list[dict[str, Any]] = []
        imported = 0
        already = 0
        reader = csv.DictReader(io.StringIO(text))
        for column in (period_column, vintage_column, value_column):
            if column not in (reader.fieldnames or []):
                raise VintageImportError(
                    f"CSV has no column {column!r}; found: {reader.fieldnames}"
                )
        for record in reader:
            lineno = reader.line_num
            period_raw = (record.get(period_column) or "").strip()
            if not period_raw and not any((v or "").strip() for v in record.values() if isinstance(v, str)):
                continue  # blank line
            event = _parse_period(period_raw, lineno, period_column)
            event_iso = iso_utc(event)
            vintage = _vintage_time(record.get(vintage_column) or "", lineno, vintage_column, zone, rel_time)
            vintage_iso = iso_utc(vintage)
            if vintage > now:
                raise VintageImportError(
                    f"line {lineno}: publication {vintage_iso} is in the future; "
                    "a file cannot publish what has not come out yet"
                )
            value, validation, norm, issues = _parse_value(record.get(value_column))
            key = (event_iso, vintage_iso)
            if key in known:
                old_value, where = known[key]
                if not _same_value(old_value, value, validation):
                    raise VintageImportError(
                        f"line {lineno}: period {period_raw} published {vintage_iso} has the "
                        f"value {value!r}, but {where} of the store has {old_value!r}; "
                        "two values for one publication stop the import"
                    )
                already += 1
                continue
            known[key] = (value, f"line {lineno} of the file")
            row: dict[str, Any] = {
                "schema": SCHEMA_VERSION,
                "dataset": store.dataset,
                "source": source,
                "provider": "import",
                "endpoint": f"file:{path.name}",
                "series": series_id,
                "asset": series,
                "event_time": event_iso,
                "reference_period": period_raw,
                "published_time": vintage_iso,
                "collected_time": iso_utc(now),
                "first_observed_time": iso_utc(now),
                "available_time": iso_utc(now),
                "backfill": True,
                "backfill_provenance": "provider_vintage",
                "unit": None,
                "value": value,
                "unit_norm": "1",
                "value_norm": norm,
                "validation": validation,
                "issues": issues,
                "revises": None,
                "run_id": run_id,
                "source_order": len(rows),
                "vintage_time": vintage_iso,
                "extra": {"csv_line": lineno},
            }
            rows.append(row)
            imported += 1

        if not rows and not already:
            raise VintageImportError("the file holds no rows")

        if rows:
            raw_rel, raw_sha = store.write_raw(source, run_id, body, backfill=True)
            raw_ref = {"path": raw_rel, "sha256": raw_sha}
            for row in rows:
                row["raw"] = raw_ref
            entry = {
                "source": source,
                "at": iso_utc(now),
                "ok": True,
                "raw": raw_ref,
                "n_new": imported,
                "n_same": already,
                "kind": "vintage_import",
            }
            store.commit_source_obs(source, month, rows, store.derive_revisions(source, extra_rows=rows))
            record = {
                "run_id": run_id,
                "dataset": store.dataset,
                "trigger": "import",
                "backfill": True,
                "started": iso_utc(now),
                "finished": iso_utc(now),
                "duration_s": 0,
                "processed_at": iso_utc(now),
                "sources": [entry],
            }
            store.append_run(month, record)
            doc = store.status()
            doc["dataset"] = store.dataset
            doc["updated_at"] = iso_utc(now)
            srcs = doc.setdefault("sources", {})
            st = srcs.setdefault(source, {"consecutive_failures": 0})
            st["provider"] = "import"
            st["attribution"] = attribution
            st["terms_url"] = terms_url
            st["kind"] = "vintage_import"
            store.write_json("status.json", doc)
            store.write_manifest(iso_utc(now) or "", None)

    vintage_days = [row["published_time"] for row in rows]
    return ImportResult(
        source=source,
        series=series_id,
        imported=imported,
        already_there=already,
        first_vintage=min(vintage_days) if vintage_days else None,
        last_vintage=max(vintage_days) if vintage_days else None,
        run_id=run_id,
    )
