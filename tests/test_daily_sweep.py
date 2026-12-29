"""Compare daily projections against independent point-in-time queries."""

from datetime import UTC, datetime, time, timedelta
from random import Random
from zoneinfo import ZoneInfo

from vintagelog import load
from vintagelog._time import parse_utc, resolve_local_cutoff


def test_daily_matches_vintage_across_clock_changes():
    rng = Random(735)
    for month in (3, 11):
        origin = datetime(2025, month, 1, tzinfo=UTC)
        rows = []
        for i in range(25):
            event = origin + timedelta(days=i)
            for j in range(5):
                received = event + timedelta(hours=rng.randrange(1, 120))
                value = rng.randrange(3)
                rows.append({
                    "event_time": event.isoformat(),
                    "first_observed_time": received.isoformat(),
                    "available_time": (received + timedelta(hours=rng.randrange(36))).isoformat(),
                    "assumed_available_time": (event + timedelta(hours=rng.randrange(48))).isoformat(),
                    "value": value, "value_norm": float(value), "backfill": j == 0,
                    "reference_period": str(i), "run_id": str(j),
                })
        rng.shuffle(rows)
        start = origin.date() - timedelta(days=1)
        for basis in load.BASES:
            clock = time(2, 30, tzinfo=ZoneInfo("America/New_York"))
            actual = load.daily(rows, start, start + timedelta(days=32), clock, basis)
            expected = []
            for offset in range(33):
                cutoff = resolve_local_cutoff(
                    start + timedelta(days=offset), clock, nonexistent="shift_forward"
                )
                vintage = load._vintage_with_known(rows, cutoff, basis)
                row, known = vintage[-1] if vintage else ({}, None)
                age = (cutoff - parse_utc(row["event_time"])).total_seconds() if row else None
                expected.append({
                    "decision_time": load._iso(cutoff),
                    "value_norm": row.get("value_norm"),
                    "event_time": row.get("event_time"),
                    "reference_period": row.get("reference_period"),
                    "known_from": load._iso(known) if known else None,
                    "age_h": round(age / 3600, 2) if age is not None else None,
                    "backfill": row.get("backfill"), "basis": basis, "is_estimate": basis != "observed",
                })
            assert actual == expected
