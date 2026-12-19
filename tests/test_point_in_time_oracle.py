"""Offline oracle for point-in-time revision visibility."""

from datetime import UTC, datetime, timedelta

import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st

from vintagelog.load import as_of, vintage_as_of

# Each (event day, receipt hour) identifies a distinct value. Availability
# delays can reverse the order in which two revisions become visible.
histories = st.dictionaries(
    st.tuples(st.integers(0, 3), st.integers(1, 12)), st.integers(0, 180), max_size=12
)


@pytest.mark.parametrize("basis", ("observed", "assumed"))
@settings(derandomize=True, deadline=None, max_examples=50)
@given(history=histories)
@example(history={(0, 9): 0, (0, 8): 120})  # Backdating must not expose the 09:00 revision early.
def test_queries_match_revision_history_oracle(basis: str, history: dict[tuple[int, int], int]) -> None:
    """Compare both queries at and just before each eligibility boundary."""
    origin = datetime(2026, 1, 1, tzinfo=UTC)
    rows = []
    eligible = {}
    first = {}
    for day, hour in sorted(history):
        first.setdefault(day, hour)
    for (day, hour), delay in history.items():
        event = origin + timedelta(days=day)
        observed = event + timedelta(hours=hour)
        available = observed + timedelta(minutes=delay)
        assumed = event if hour == first[day] else observed
        eligible[day, hour] = available if basis == "observed" else assumed
        rows.append({
            "event_time": event.isoformat(),
            "first_observed_time": observed.isoformat(timespec="microseconds"),
            "available_time": available.isoformat(timespec="microseconds"),
            "assumed_available_time": event.isoformat(),
            "run_id": f"{day}-{hour}",
            "value": hour,
            "validation": "ok",
        })

    cutoffs = {origin - timedelta(seconds=1)}
    for instant in eligible.values():
        cutoffs.update((instant, instant - timedelta(microseconds=1)))
    ordered = sorted(eligible.items())
    for cutoff in sorted(cutoffs):
        latest = {}
        for (day, hour), instant in ordered:
            if instant <= cutoff:
                latest[day] = f"{day}-{hour}"
        expected = list(latest.values())
        assert [r["run_id"] for r in vintage_as_of(rows, cutoff, basis=basis)] == expected
        row = as_of(rows, cutoff, basis=basis)
        assert (row["run_id"] if row else None) == (expected[-1] if expected else None)
