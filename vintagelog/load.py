"""Point-in-time queries over a vintagelog dataset store.

``as_of(series_rows, t, basis=...)`` returns the latest observation known at instant ``t`` and
nothing later:
  - ``basis="observed"`` (strict): only rows already received by ``t`` (``available_time <= t``
    and ``first_observed_time <= t``, comparing parsed UTC instants). Legacy rows stored with
    second-only precision become eligible at the next whole second. Use this basis for strict
    forward / out-of-sample evaluation.
  - ``basis="assumed"`` (**estimate for historical analysis only**): for original observations,
    uses ``assumed_available_time`` (bounded below by explicit ``published_time`` when present)
    while still gating revisions by ``first_observed_time <= t``. Assumed availability is an
    estimate and never proves a value was public at that instant.

Predecessor links (``revises``), duplicate transitions, and original/revision classification are
computed in canonical receipt order (``first_observed_time``, ``run_id``, ``source_order``), so
out-of-order ingestion never rewrites history and ``revises`` only exposes metadata knowable at
the query instant ``t``.

Rows that failed validation are excluded by default. Naive ``datetime`` objects are rejected to
prevent accidental local-timezone look-ahead shifts.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import UTC, date, datetime, time, timedelta
from typing import Any

from vintagelog._time import (
    iso_utc,
    obs_order_key,
    parse_utc,
    resolve_local_cutoff,
    strict_eligible_at,
)
from vintagelog.store import Store

BASES = ("observed", "assumed")


def _iso(t: datetime) -> str:
    """Convert a timezone-aware ``datetime`` to UTC ISO-8601 with microsecond precision."""
    out = iso_utc(t, timespec="microseconds")
    assert out is not None
    return out


def rows(store: Store, series: str, *, include_failed: bool = False) -> list[dict[str, Any]]:
    """Load all stored observation rows for ``series``, excluding failed rows by default."""
    return store.committed_query(
        lambda: [
            row for row in store.observations()
            if row["series"] == series and (include_failed or row["validation"] != "fail")
        ]
    )


def _effective_chain(
    event_rows: list[dict[str, Any]],
    cutoff: datetime,
    basis: str,
) -> list[tuple[dict[str, Any], datetime, dict[str, Any] | None]]:
    """Order receipts for one event and compute revision status and predecessor metadata."""
    if basis == "observed":
        event_rows = [
            row for row in event_rows if _known_from_dt(row, basis, is_revision=False) <= cutoff
        ]
    ordered = sorted(event_rows, key=obs_order_key)
    chain: list[tuple[dict[str, Any], datetime, dict[str, Any] | None]] = []
    last_row: dict[str, Any] | None = None
    transition_assumed_dt: datetime | None = None
    eligible_in_transition = False
    is_rev = False
    comp_rev: dict[str, Any] | None = None
    for row in ordered:
        if last_row is None:
            stored_rev = row.get("revises")
            if isinstance(stored_rev, dict) and stored_rev.get("first_observed_time"):
                rev_dt = parse_utc(str(stored_rev["first_observed_time"]))
                row_dt = parse_utc(str(row["first_observed_time"]))
                if rev_dt < row_dt:
                    is_rev = True
                    comp_rev = {
                        "value": stored_rev.get("value"),
                        "first_observed_time": stored_rev["first_observed_time"],
                    }
            else:
                val_change = row.get("validation_change")
                if isinstance(val_change, dict) and val_change.get("previous_first_observed_time"):
                    prev_dt = parse_utc(str(val_change["previous_first_observed_time"]))
                    row_dt = parse_utc(str(row["first_observed_time"]))
                    if prev_dt < row_dt:
                        is_rev = True
        elif row["value"] == last_row["value"] and row.get("validation") == last_row.get("validation"):
            # Keep the first eligible receipt of this transition. Under
            # basis="assumed", a later equivalent receipt can only clear a
            # legacy +1s strict_eligible_at guard on a revision; it must never
            # make the transition known earlier than its first receipt.
            if not eligible_in_transition:
                if basis == "assumed" and not is_rev:
                    continue
                known_dt = _known_from_dt(row, basis, is_revision=is_rev)
                if basis == "assumed" and transition_assumed_dt is not None:
                    known_dt = max(known_dt, transition_assumed_dt)
                if known_dt <= cutoff:
                    chain.append((row, known_dt, comp_rev))
                    eligible_in_transition = True
            continue
        else:
            is_rev = True
            comp_rev = (
                {
                    "value": last_row["value"],
                    "first_observed_time": last_row["first_observed_time"],
                }
                if row["value"] != last_row["value"]
                else None
            )
        known_dt = _known_from_dt(row, basis, is_revision=is_rev)
        transition_assumed_dt = _assumed_available_dt(row) if basis == "assumed" else None
        eligible_in_transition = known_dt <= cutoff
        if eligible_in_transition:
            chain.append((row, known_dt, comp_rev))
        last_row = row
    return chain


def _assumed_available_dt(row: dict[str, Any]) -> datetime:
    """Return the parsed UTC assumed-availability instant for ``row``."""
    assumed_dt = parse_utc(str(row["assumed_available_time"]))
    pub_raw = row.get("published_time")
    if pub_raw:
        pub_dt = parse_utc(str(pub_raw))
        obs_dt = parse_utc(str(row["first_observed_time"]))
        assumed_dt = max(assumed_dt, min(pub_dt, obs_dt))
    return assumed_dt


def _known_from_dt(row: dict[str, Any], basis: str, *, is_revision: bool) -> datetime:
    """Return the parsed UTC instant from which ``row`` is eligible under ``basis``."""
    obs_strict = strict_eligible_at(str(row["first_observed_time"]))
    if basis == "observed":
        avail_strict = strict_eligible_at(str(row["available_time"]))
        return max(avail_strict, obs_strict)
    if basis == "assumed":
        assumed_dt = _assumed_available_dt(row)
        if is_revision:
            return max(assumed_dt, obs_strict)
        return assumed_dt
    raise ValueError(f"basis must be one of {BASES}")


def _known_from(row: dict[str, Any], basis: str, *, is_revision: bool | None = None) -> str:
    """Return the microsecond UTC ISO timestamp from which ``row`` is eligible under ``basis``."""
    rev_flag = bool(row.get("revises")) if is_revision is None else is_revision
    return _iso(_known_from_dt(row, basis, is_revision=rev_flag))


def _vintage_with_known(
    series_rows: list[dict[str, Any]],
    t: datetime,
    basis: str = "observed",
) -> list[tuple[dict[str, Any], datetime]]:
    if t.tzinfo is None or t.utcoffset() is None:
        raise ValueError("naive datetime is not allowed; provide a timezone-aware datetime")
    if basis not in BASES:
        raise ValueError(f"basis must be one of {BASES}")
    t_utc = t.astimezone(UTC)

    by_event: dict[datetime, list[dict[str, Any]]] = defaultdict(list)
    for r in series_rows:
        by_event[parse_utc(str(r["event_time"]))].append(r)

    result: list[tuple[dict[str, Any], datetime]] = []
    for ev_dt in sorted(by_event):
        chain = _effective_chain(by_event[ev_dt], t_utc, basis)
        if chain:
            row, known_dt, exposed_rev = chain[-1]
            if exposed_rev is not None:
                rev_time = str(exposed_rev["first_observed_time"])
                rev_known = (
                    strict_eligible_at(rev_time) if basis == "observed" else parse_utc(rev_time)
                )
                if rev_known > t_utc:
                    exposed_rev = None
            out_row = dict(row)
            out_row["revises"] = exposed_rev
            out_row["basis"] = basis
            out_row["is_estimate"] = basis == "assumed"
            result.append((out_row, known_dt))
    return result


def vintage_as_of(
    series_rows: list[dict[str, Any]],
    t: datetime,
    basis: str = "observed",
) -> list[dict[str, Any]]:
    """Return the full point-in-time vintage as of ``t``: per event, the latest known revision.

    Each returned observation dict carries ``basis`` and ``is_estimate`` (``True`` when
    ``basis="assumed"``). Results are sorted ascending by parsed UTC ``event_time``. Raises
    ``ValueError`` if ``t`` is naive or ``basis`` is invalid.
    """
    return [row for row, _ in _vintage_with_known(series_rows, t, basis)]


def as_of(
    series_rows: list[dict[str, Any]],
    t: datetime,
    basis: str = "observed",
) -> dict[str, Any] | None:
    """Return the latest known observation (latest ``event_time`` and its latest revision) at ``t``.

    The returned dict carries ``basis`` and ``is_estimate`` (``True`` when ``basis="assumed"``).
    Returns ``None`` if no observation was known by ``t``. Raises ``ValueError`` if ``t`` is naive
    or ``basis`` is invalid.
    """
    vintage = _vintage_with_known(series_rows, t, basis)
    return vintage[-1][0] if vintage else None


def daily(
    series_rows: list[dict[str, Any]],
    start: date,
    end: date,
    decision_time: time,
    basis: str = "observed",
    *,
    nonexistent: str = "shift_forward",
) -> list[dict[str, Any]]:
    """Build a daily point-in-time series from ``start`` through ``end`` at ``decision_time``.

    ``decision_time`` is required (no implicit default). A naive ``datetime.time`` is interpreted
    as UTC; a timezone-aware ``datetime.time`` (including date-dependent ``ZoneInfo`` time zones)
    is combined with each calendar date ``d`` *before* resolving ``utcoffset()``.

    DST rules for timezone-aware ``decision_time``:
      - Ambiguous local times (DST fall-back folds) respect ``decision_time.fold`` (``fold=0`` is
        the earlier occurrence; ``fold=1`` is the later occurrence).
      - Nonexistent local times (DST spring-forward gaps) follow ``nonexistent``:
        ``"shift_forward"`` (default, exact first valid instant after the gap),
        ``"shift_backward"`` (last valid microsecond before the gap), or ``"raise"``.

    When ``basis="assumed"``, each row is explicitly labelled ``is_estimate=True`` because assumed
    availability is an estimate for historical analysis only.
    """
    if basis not in BASES:
        raise ValueError(f"basis must be one of {BASES}")
    out: list[dict[str, Any]] = []
    d = start
    while d <= end:
        t = resolve_local_cutoff(d, decision_time, nonexistent=nonexistent)
        vintage = _vintage_with_known(series_rows, t, basis)
        if vintage:
            r, known_dt = vintage[-1]
            known_str: str | None = _iso(known_dt)
            age_h: float | None = round(
                (t - parse_utc(str(r["event_time"]))).total_seconds() / 3600,
                2,
            )
        else:
            r = None
            known_str = None
            age_h = None
        out.append(
            {
                "decision_time": _iso(t),
                "value_norm": None if r is None else r["value_norm"],
                "event_time": None if r is None else r["event_time"],
                "reference_period": None if r is None else r.get("reference_period"),
                "known_from": known_str,
                "age_h": age_h,
                "backfill": None if r is None else r["backfill"],
                "basis": basis,
                "is_estimate": basis == "assumed",
            }
        )
        d += timedelta(days=1)
    return out
