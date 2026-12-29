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
  - ``basis="vintage"`` (**estimate for historical analysis only**): uses optional
    ``vintage_time`` as ``known_from`` for both originals and revisions so imported historical
    vintages are visible at the provider's release time while keeping ``observed`` strict. Rows
    without ``vintage_time`` fall back to the ``assumed`` rules.

Predecessor links (``revises``), duplicate transitions, and original/revision classification are
computed in canonical receipt order (``first_observed_time``, ``run_id``, ``source_order``), so
out-of-order ingestion never rewrites history and ``revises`` only exposes metadata knowable at
the query instant ``t``. When ``basis="vintage"`` and an event includes rows with
``vintage_time``, those rows are ordered by their knowledge time, so the latest ``vintage_time``
wins whatever the order of the import was. A ``revises`` built there leaves
``first_observed_time`` as ``None`` when the predecessor was imported after ``t``.

Rows that failed validation are excluded by default. Naive ``datetime`` objects are rejected to
prevent accidental local-timezone look-ahead shifts.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal, localcontext
from typing import Any

from vintagelog._time import (
    iso_event,
    iso_utc,
    obs_order_key,
    parse_utc,
    resolve_local_cutoff,
    strict_eligible_at,
)
from vintagelog._values import same_state, same_value
from vintagelog.store import Store

BASES = ("observed", "assumed", "vintage")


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


REVISION_FIELDS = (
    "series", "source", "event_time", "run_id", "source_order",
    "first_observed_time", "eligible_at", "value", "value_norm", "unit_norm",
    "validation", "previous_value", "previous_validation", "value_changed",
    "validation_changed", "revision_lag_seconds", "normalized_delta", "attribution",
)


def _normalized_delta(previous: dict[str, Any], row: dict[str, Any]) -> str | None:
    unit = row.get("unit_norm")
    old, new = previous.get("value_norm"), row.get("value_norm")
    if not unit or unit != previous.get("unit_norm"):
        return None
    if type(old) not in (int, float) or type(new) not in (int, float):
        return None
    before, after = Decimal(str(old)), Decimal(str(new))
    if not before.is_finite() or not after.is_finite():
        return None
    # Enough significant digits for an exact subtraction of the stored decimal values.
    with localcontext() as ctx:
        ctx.prec = max(before.adjusted(), after.adjusted()) - min(
            int(before.as_tuple().exponent), int(after.as_tuple().exponent)
        ) + 2
        difference = after - before
        if not difference:
            return "0"
        delta = format(difference, "f")
    return delta.rstrip("0").rstrip(".") if "." in delta else delta


def revision_history(
    series_rows: list[dict[str, Any]],
    *,
    event_time: datetime | None = None,
    at: datetime | None = None,
) -> list[dict[str, Any]]:
    """Describe receipts in canonical order, excluding receipts not strictly known at `at`.

    Predecessors are tracked by source and event. Repeated confirmations are kept but do not
    advance the predecessor of the next change. Failed rows remain visible for validation audit.
    """
    for timestamp in (event_time, at):
        if timestamp is not None and (timestamp.tzinfo is None or timestamp.utcoffset() is None):
            raise ValueError("naive datetime is not allowed; provide a timezone-aware datetime")
    previous: dict[tuple[str, str, datetime], dict[str, Any]] = {}
    result: list[dict[str, Any]] = []
    for row in sorted(series_rows, key=obs_order_key):
        event = parse_utc(row["event_time"])
        known = _known_from_dt(row, "observed", is_revision=False)
        if (event_time is not None and event != event_time) or (at is not None and known > at):
            continue
        key = (row["series"], row["source"], event)
        prior = previous.get(key)
        value_changed = prior is not None and not same_value(row["value"], prior["value"])
        validation_changed = prior is not None and row.get("validation") != prior.get("validation")
        changed = prior is not None and not same_state(row, prior)
        lag = None
        delta = None
        if prior is not None and changed:
            elapsed = parse_utc(row["first_observed_time"]) - parse_utc(prior["first_observed_time"])
            lag = elapsed.total_seconds()
            if value_changed:
                delta = _normalized_delta(prior, row)
        result.append({
            "series": row["series"],
            "source": row["source"],
            "event_time": iso_event(event),
            "run_id": row.get("run_id"),
            "source_order": row.get("source_order", 0),
            "first_observed_time": _iso(parse_utc(row["first_observed_time"])),
            "eligible_at": _iso(known),
            "value": row["value"],
            "value_norm": row.get("value_norm"),
            "unit_norm": row.get("unit_norm"),
            "validation": row.get("validation"),
            "previous_value": prior["value"] if prior is not None else None,
            "previous_validation": prior.get("validation") if prior is not None else None,
            "value_changed": value_changed,
            "validation_changed": validation_changed,
            "revision_lag_seconds": lag,
            "normalized_delta": delta,
            "attribution": row.get("attribution") or row.get("provider"),
        })
        if prior is None or changed:
            previous[key] = row
    return result


def _parse_validation_change_predecessor_time(
    row: dict[str, Any], validation_change: dict[str, Any]
) -> datetime:
    """Parse a stored validation predecessor time with context for its observation row."""
    try:
        return parse_utc(str(validation_change["previous_first_observed_time"]))
    except ValueError as exc:
        raise ValueError(
            "invalid validation_change.previous_first_observed_time in row for "
            f"event_time {row.get('event_time')!r}, "
            f"first_observed_time {row.get('first_observed_time')!r}: {exc}"
        ) from exc


def _effective_chain_vintage(
    event_rows: list[dict[str, Any]],
    cutoff: datetime,
) -> list[tuple[dict[str, Any], datetime, dict[str, Any] | None]]:
    """Order an event's rows by knowledge time when at least one row carries ``vintage_time``."""
    ordered = sorted(event_rows, key=obs_order_key)
    entries: list[tuple[datetime, tuple[datetime, str, int], dict[str, Any], dict[str, Any] | None]] = []
    last_row: dict[str, Any] | None = None
    transition_floor_dt: datetime | None = None
    is_rev = False
    for row in ordered:
        stored_comp_rev: dict[str, Any] | None = None
        if last_row is None:
            stored_rev = row.get("revises")
            if isinstance(stored_rev, dict) and stored_rev.get("first_observed_time"):
                rev_dt = parse_utc(str(stored_rev["first_observed_time"]))
                row_dt = parse_utc(str(row["first_observed_time"]))
                if rev_dt < row_dt:
                    is_rev = True
                    # The stored predecessor is not among the rows, for example because it failed
                    # validation. An imported row may have come out before it, so its receipt order
                    # says nothing here. A live row is known only after its own receipt.
                    if row.get("vintage_time") is None:
                        stored_comp_rev = {
                            "value": stored_rev.get("value"),
                            "first_observed_time": stored_rev["first_observed_time"],
                        }
            else:
                val_change = row.get("validation_change")
                if isinstance(val_change, dict) and val_change.get("previous_first_observed_time"):
                    prev_dt = _parse_validation_change_predecessor_time(row, val_change)
                    row_dt = parse_utc(str(row["first_observed_time"]))
                    if prev_dt < row_dt:
                        is_rev = True
            v_dt = _vintage_time_dt(row)
            known_dt = v_dt if v_dt is not None else _known_from_dt(row, "vintage", is_revision=is_rev)
            transition_floor_dt = v_dt if v_dt is not None else _assumed_available_dt(row)
            entries.append((known_dt, obs_order_key(row), row, stored_comp_rev))
            last_row = row
        elif same_state(row, last_row):
            # A confirmation shows the value at its own receipt. It can end an imported release in
            # between, but it never makes the transition known before its release or its assumed
            # availability. The one-second guard of an older receipt does not hold it back.
            known_dt = _known_from_dt(row, "vintage", is_revision=True)
            if row.get("vintage_time") is None and transition_floor_dt is not None:
                known_dt = max(known_dt, transition_floor_dt)
            entries.append((known_dt, obs_order_key(row), row, None))
        else:
            is_rev = True
            v_dt = _vintage_time_dt(row)
            known_dt = v_dt if v_dt is not None else _known_from_dt(row, "vintage", is_revision=True)
            transition_floor_dt = v_dt if v_dt is not None else _assumed_available_dt(row)
            entries.append((known_dt, obs_order_key(row), row, None))
            last_row = row

    entries.sort(key=lambda item: (item[0], item[1]))
    chain: list[tuple[dict[str, Any], datetime, dict[str, Any] | None]] = []
    prev_row: dict[str, Any] | None = None
    for known_dt, _, row, stored_comp_rev in entries:
        if known_dt > cutoff:
            continue
        if prev_row is not None and same_state(row, prev_row):
            continue
        if prev_row is None:
            comp_rev = (
                stored_comp_rev
                if (
                    stored_comp_rev is not None
                    and parse_utc(str(stored_comp_rev["first_observed_time"])) <= cutoff
                )
                else None
            )
        else:
            comp_rev = (
                _vintage_predecessor(prev_row, cutoff)
                if not same_value(row["value"], prev_row["value"])
                else None
            )
        shown = _with_vintage_validation_change(row, prev_row, cutoff, row is ordered[0])
        chain.append((shown, known_dt, comp_rev))
        prev_row = row
    return chain


def _with_vintage_validation_change(
    row: dict[str, Any], prev_row: dict[str, Any] | None, cutoff: datetime, first_receipt: bool
) -> dict[str, Any]:
    """Return ``row`` with a ``validation_change`` that follows knowledge time, like ``revises``.

    The stored one names the predecessor in receipt order. It is kept only for the first receipt,
    whose predecessor is not among the rows, and only if that one was received by ``cutoff``. An
    imported row drops it, because it may have come out before that predecessor.
    """
    stored = row.get("validation_change")
    change: dict[str, Any] | None = None
    if prev_row is not None:
        if same_value(row["value"], prev_row["value"]):
            predecessor = _vintage_predecessor(prev_row, cutoff)
            change = {
                "previous_validation": prev_row.get("validation"),
                "previous_issues": list(prev_row.get("issues") or []),
                "previous_first_observed_time": predecessor["first_observed_time"],
            }
            if "vintage_time" in predecessor:
                change["previous_vintage_time"] = predecessor["vintage_time"]
    elif (
        first_receipt
        and isinstance(stored, dict)
        and stored.get("previous_first_observed_time")
        and _parse_validation_change_predecessor_time(row, stored) <= cutoff
        and row.get("vintage_time") is None
    ):
        change = stored
    if change == stored:
        return row
    result = {key: value for key, value in row.items() if key != "validation_change"}
    if change is not None:
        result["validation_change"] = change
    return result


def _vintage_predecessor(row: dict[str, Any], cutoff: datetime) -> dict[str, Any]:
    """Describe ``row`` as a predecessor without a time that lies after ``cutoff``.

    An imported row is received long after its release, so its ``first_observed_time`` can be later
    than the query instant. It is ``None`` then, and ``vintage_time`` says when the value came out.
    """
    received = str(row["first_observed_time"])
    predecessor: dict[str, Any] = {
        "value": row["value"],
        "first_observed_time": received if parse_utc(received) <= cutoff else None,
    }
    if row.get("vintage_time") is not None:
        predecessor["vintage_time"] = row["vintage_time"]
    return predecessor


def _effective_chain(
    event_rows: list[dict[str, Any]],
    cutoff: datetime,
    basis: str,
) -> list[tuple[dict[str, Any], datetime, dict[str, Any] | None]]:
    """Order receipts for one event and compute revision status and predecessor metadata."""
    if basis == "vintage" and any(row.get("vintage_time") is not None for row in event_rows):
        return _effective_chain_vintage(event_rows, cutoff)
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
                    prev_dt = _parse_validation_change_predecessor_time(row, val_change)
                    row_dt = parse_utc(str(row["first_observed_time"]))
                    if prev_dt < row_dt:
                        is_rev = True
        elif same_state(row, last_row):
            # Keep the first eligible receipt of this transition. Under
            # basis="assumed" (and "vintage" fallback), a later equivalent receipt
            # can only clear a legacy +1s strict_eligible_at guard on a revision;
            # it must never make the transition known earlier than its first receipt.
            if not eligible_in_transition:
                if basis in ("assumed", "vintage") and not is_rev:
                    continue
                known_dt = _known_from_dt(row, basis, is_revision=is_rev)
                if basis in ("assumed", "vintage") and transition_assumed_dt is not None:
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
                if not same_value(row["value"], last_row["value"])
                else None
            )
        known_dt = _known_from_dt(row, basis, is_revision=is_rev)
        transition_assumed_dt = _assumed_available_dt(row) if basis in ("assumed", "vintage") else None
        eligible_in_transition = known_dt <= cutoff
        if eligible_in_transition:
            chain.append((row, known_dt, comp_rev))
        last_row = row
    return chain


def _vintage_time_dt(row: dict[str, Any]) -> datetime | None:
    """Return the parsed UTC ``vintage_time`` for ``row``, or ``None`` if absent."""
    raw = row.get("vintage_time")
    if raw is None:
        return None
    try:
        return parse_utc(raw)
    except ValueError as exc:
        raise ValueError(
            f"invalid vintage_time in the row for event_time {row.get('event_time')!r}: {exc}; "
            "run 'vintagelog verify' to list every such row"
        ) from None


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
    if basis == "vintage":
        vintage_dt = _vintage_time_dt(row)
        if vintage_dt is not None:
            return vintage_dt
        assumed_dt = _assumed_available_dt(row)
        if is_revision:
            return max(assumed_dt, obs_strict)
        return assumed_dt
    raise ValueError(f"basis must be one of {BASES}")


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
        ev_rows = by_event[ev_dt]
        has_vintage = basis == "vintage" and any(r.get("vintage_time") is not None for r in ev_rows)
        chain = _effective_chain(ev_rows, t_utc, basis)
        if chain:
            row, known_dt, exposed_rev = chain[-1]
            if exposed_rev is not None and not has_vintage:
                rev_time = str(exposed_rev["first_observed_time"])
                rev_known = (
                    strict_eligible_at(rev_time) if basis == "observed" else parse_utc(rev_time)
                )
                if rev_known > t_utc:
                    exposed_rev = None
            out_row = dict(row)
            out_row["revises"] = exposed_rev
            out_row["basis"] = basis
            out_row["is_estimate"] = basis != "observed"
            result.append((out_row, known_dt))
    return result


def vintage_as_of(
    series_rows: list[dict[str, Any]],
    t: datetime,
    basis: str = "observed",
) -> list[dict[str, Any]]:
    """Return the full point-in-time vintage as of ``t``: per event, the latest known revision.

    Each returned observation dict carries ``basis`` and ``is_estimate`` (``True`` for
    ``basis="assumed"`` and ``basis="vintage"``). Results are sorted ascending by parsed UTC
    ``event_time``. Raises ``ValueError`` if ``t`` is naive or ``basis`` is invalid.
    """
    return [row for row, _ in _vintage_with_known(series_rows, t, basis)]


def as_of(
    series_rows: list[dict[str, Any]],
    t: datetime,
    basis: str = "observed",
) -> dict[str, Any] | None:
    """Return the latest known observation (latest ``event_time`` and its latest revision) at ``t``.

    The returned dict carries ``basis`` and ``is_estimate`` (``True`` for ``basis="assumed"`` and
    ``basis="vintage"``). Returns ``None`` if no observation was known by ``t``. Raises
    ``ValueError`` if ``t`` is naive or ``basis`` is invalid.
    """
    vintage = _vintage_with_known(series_rows, t, basis)
    return vintage[-1][0] if vintage else None


def _receipt_schedule(
    series_rows: list[dict[str, Any]], basis: str
) -> tuple[dict[datetime, list[dict[str, Any]]], list[tuple[datetime, datetime]]]:
    # A chain can change only when a receipt becomes eligible. Under the
    # assumed and vintage bases the original and revision thresholds can differ.
    # Schedule both and let _effective_chain decide which actually applies.
    by_event: dict[datetime, list[dict[str, Any]]] = defaultdict(list)
    changes: list[tuple[datetime, datetime]] = []
    for row in series_rows:
        event = parse_utc(str(row["event_time"]))
        by_event[event].append(row)
        known = _known_from_dt(row, basis, is_revision=False)
        changes.append((known, event))
        if basis in ("assumed", "vintage"):
            revision = _known_from_dt(row, basis, is_revision=True)
            if revision != known:
                changes.append((revision, event))
    changes.sort()
    return by_event, changes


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

    When ``basis="assumed"`` or ``basis="vintage"``, each row is explicitly labelled
    ``is_estimate=True`` because assumed and imported vintage availability are estimates for
    historical analysis only.
    """
    if basis not in BASES:
        raise ValueError(f"basis must be one of {BASES}")
    out: list[dict[str, Any]] = []
    if start > end:
        return out

    by_event, changes = _receipt_schedule(series_rows, basis)
    cursor = 0
    latest: datetime | None = None
    selected: tuple[dict[str, Any], datetime] | None = None
    d = start
    while d <= end:
        t = resolve_local_cutoff(d, decision_time, nonexistent=nonexistent)
        changed = set()
        while cursor < len(changes) and changes[cursor][0] <= t:
            changed.add(changes[cursor][1])
            cursor += 1
        # Once visible an event stays visible. Only newer events or changes
        # to the selected event can affect the last row of the vintage.
        for event in sorted(changed, reverse=True):
            if latest is not None and event < latest:
                break
            chain = _effective_chain(by_event[event], t, basis)
            if chain:
                latest = event
                selected = chain[-1][:2]
                break
        if selected:
            r, known_dt = selected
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
                "is_estimate": basis != "observed",
            }
        )
        d += timedelta(days=1)
    return out
