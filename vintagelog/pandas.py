"""Optional pandas integration. Install with ``pip install vintagelog[pandas]``."""

from __future__ import annotations

from typing import Any

import pandas as pd

from vintagelog.load import BASES, _effective_chain, _receipt_schedule


def as_of_join(
    frame: pd.DataFrame,
    series: list[dict[str, Any]],
    *,
    on: str | None = None,
    basis: str = "observed",
) -> pd.DataFrame:
    """Attach the latest eligible normalised value at each timezone-aware decision time.

    Pass rows for one series from ``vintagelog.load.rows``. Use the index by default
    or the datetime column named by ``on``. Rows before the first receipt have a
    missing value. The input frame, its order and its index are preserved.
    """
    if basis not in BASES:
        raise ValueError(f"basis must be one of {BASES}")
    if {"value_norm", "is_estimate"}.intersection(frame.columns):
        raise ValueError("join would overwrite value_norm or is_estimate")
    dates = frame.index if on is None else frame[on]
    if not isinstance(dates.dtype, pd.DatetimeTZDtype) or dates.isna().any():
        raise ValueError("decision times must be timezone-aware datetimes without NaT")
    times = pd.DatetimeIndex(dates).tz_convert("UTC").as_unit("us")
    left = pd.DataFrame({"at": times}).sort_values("at")
    by_event, changes = _receipt_schedule(series, basis)
    latest = None
    timeline = []
    for at, event in changes:
        if latest is not None and event < latest:
            continue
        chain = _effective_chain(by_event[event], at, basis)
        if chain:
            latest = event
            timeline.append((at, chain[-1][0]["value_norm"]))

    result = frame.copy()
    if timeline:
        right = pd.DataFrame(timeline, columns=["at", "value_norm"])
        right["at"] = pd.DatetimeIndex(right["at"]).as_unit("us")
        joined = pd.merge_asof(left, right, on="at", direction="backward")
        result["value_norm"] = joined.set_axis(left.index, axis="index").sort_index()["value_norm"].array
    else:
        result["value_norm"] = float("nan")
    result["is_estimate"] = basis != "observed"
    return result
