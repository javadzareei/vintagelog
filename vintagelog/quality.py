"""Descriptive data-quality reporting driven by per-source cadence and staleness config.

Summarizes completeness, timeliness, revisions, run failures, schedule delay, and storage usage
without special-casing any source name. Written to ``quality/latest.json`` and
``quality/latest.md`` after each collection run, or computed on demand via ``vintagelog check``.
"""

from __future__ import annotations

import itertools
import math
import statistics
from collections import Counter, defaultdict
from collections.abc import Sequence
from datetime import UTC, date, datetime, timedelta
from typing import TYPE_CHECKING, Any

from vintagelog._time import obs_order_key, parse_utc
from vintagelog._values import same_state, same_value
from vintagelog.http import iso

if TYPE_CHECKING:
    from vintagelog.sources import PublicationCalendar, Registry, Source
    from vintagelog.store import Store

DEFAULT_STALE_SOURCE_H = 48.0


def _parse_iso(value: str) -> datetime:
    return parse_utc(value)


def _pct(xs: list[float], q: float) -> float | None:
    if not xs:
        return None
    ordered = sorted(xs)
    i = min(len(ordered) - 1, max(0, round(q * (len(ordered) - 1))))
    return ordered[i]


def _lag_stats(xs: list[float]) -> dict[str, Any]:
    if not xs:
        return {"n": 0}
    return {
        "n": len(xs),
        "min_s": min(xs),
        "median_s": statistics.median(xs),
        "p90_s": _pct(xs, 0.9),
        "max_s": max(xs),
    }


def _missing_days(days: set[date], calendar: PublicationCalendar | None) -> list[str]:
    if not days:
        return []
    d, last, out = min(days), max(days), []
    while d <= last:
        if d not in days and (calendar is None or calendar.expects(d)):
            out.append(d.isoformat())
        d += timedelta(days=1)
    return out


def _stale(now: datetime, last: datetime, threshold: timedelta, calendar: PublicationCalendar | None) -> bool:
    if calendar is None:
        return now - last > threshold
    # Stop at the first missed release or when the hour budget runs out.
    for offset in range((now.date() - last.date()).days + 1):
        day = last.date() + timedelta(days=offset)
        if not calendar.expects(day):
            continue
        if calendar.release_window:
            start, end = calendar.release_window
            if last < datetime.combine(day, start, UTC):
                return now > datetime.combine(day, end, UTC)
            continue
        midnight = datetime.combine(day, datetime.min.time(), UTC)
        until = now if day == now.date() else midnight + timedelta(days=1)
        threshold -= until - max(last, midnight)
        if threshold < timedelta(0):
            return True
    return False


def _validate_schedule_minutes(schedule_minutes: Sequence[int]) -> list[int]:
    validated: list[int] = []
    for m in schedule_minutes:
        if isinstance(m, bool) or not isinstance(m, int) or not (0 <= m < 1440):
            raise ValueError(f"schedule_minutes entries must be integers in 0..1439, got {m!r}")
        validated.append(m)
    return sorted(validated)


def _schedule_delay_s(started: datetime, schedule_minutes: Sequence[int]) -> float:
    """Return seconds elapsed since the latest configured UTC slot at or before ``started``."""
    ordered = _validate_schedule_minutes(schedule_minutes)
    if not ordered:
        raise ValueError("schedule_minutes must not be empty")
    day = started.replace(hour=0, minute=0, second=0, microsecond=0)
    slots = [day + timedelta(minutes=m) for m in ordered]
    candidates = [s for s in slots if s <= started]
    if not candidates:
        candidates = [day - timedelta(days=1) + timedelta(minutes=ordered[-1])]
    return (started - max(candidates)).total_seconds()


def _series_source(name: str, registry: Registry | None) -> Source | None:
    if registry is None:
        return None
    try:
        return registry.series_spec(name)[0]
    except KeyError:
        return None


def report(
    store: Store,
    now: datetime,
    *,
    registry: Registry | None = None,
    schedule_minutes: Sequence[int] | None = None,
    default_stale_after_h: float = DEFAULT_STALE_SOURCE_H,
) -> dict[str, Any]:
    """Build a descriptive quality report dictionary for ``store`` as of timezone-aware ``now``."""
    if not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("naive datetime is not allowed; provide a timezone-aware datetime")
    now = now.astimezone(UTC)
    if (
        isinstance(default_stale_after_h, bool)
        or not isinstance(default_stale_after_h, (int, float))
        or not math.isfinite(default_stale_after_h)
        or default_stale_after_h < 0
    ):
        raise ValueError("default_stale_after_h must be finite and non-negative")
    validated_sched = _validate_schedule_minutes(schedule_minutes) if schedule_minutes else []

    status_doc = store.status()
    status = status_doc.get("sources", {})

    by_series: dict[str, list[dict[str, Any]]] = defaultdict(list)
    required = ("series", "event_time", "first_observed_time", "backfill", "value", "validation")
    for row in store.observations(required_fields=required):
        by_series[row["series"]].append(row)

    series_out: dict[str, Any] = {}
    for name, rows in sorted(by_series.items()):
        by_event: dict[datetime, list[dict[str, Any]]] = defaultdict(list)
        for r in rows:
            by_event[_parse_iso(r["event_time"])].append(r)
        current: dict[datetime, dict[str, Any]] = {}
        revised_events = 0
        for ev_dt, ev_rows in by_event.items():
            ordered_ev = sorted(ev_rows, key=obs_order_key)
            state_first = ordered_ev[0]
            distinct_values: list[Any] = [state_first["value"]]
            for r in ordered_ev[1:]:
                if not same_state(r, state_first):
                    state_first = r
                if not same_value(r["value"], distinct_values[-1]):
                    distinct_values.append(r["value"])
            current[ev_dt] = state_first
            if len(distinct_values) > 1:
                revised_events += 1
        cur = [current[k] for k in sorted(current)]
        forward = [r for r in cur if not r["backfill"]]
        event_dts = sorted(current)
        source = _series_source(name, registry)
        cadence = source.series_cadence(name) if source else "snapshot"
        attrs: list[str] = []
        for r in rows:
            sid = r.get("source")
            src_st = status.get(sid) if isinstance(sid, str) and isinstance(status, dict) else None
            attr = src_st.get("attribution") if isinstance(src_st, dict) else None
            if not (isinstance(attr, str) and attr.strip()) and registry is not None and isinstance(sid, str):
                spec = registry.get(sid)
                attr = spec.attribution if spec is not None else None
            if not (isinstance(attr, str) and attr.strip()):
                attr = r.get("provider")
            if isinstance(attr, str) and attr.strip() and attr.strip() not in attrs:
                attrs.append(attr.strip())
        out: dict[str, Any] = {
            "cadence": cadence,
            "events": len(cur),
            "rows": len(rows),
            "first_event": current[event_dts[0]]["event_time"],
            "last_event": current[event_dts[-1]]["event_time"],
            "backfill_events": len(cur) - len(forward),
            "forward_events": len(forward),
            "revised_events": revised_events,
            "validation": dict(sorted(Counter(r["validation"] for r in cur).items())),
            "issues": dict(sorted(Counter(i for r in cur for i in r.get("issues", [])).items())),
            "observed_lag": _lag_stats(
                [
                    (
                        _parse_iso(r["first_observed_time"])
                        - _parse_iso(r.get("published_time") or r["event_time"])
                    ).total_seconds()
                    for r in forward
                ]
            ),
        }
        if attrs:
            out["attribution"] = "; ".join(attrs)
        if cadence == "daily":
            days = {e.date() for e in event_dts}
            missing = _missing_days(days, source.calendar if source else None)
            out["daily_missing"] = {"count": len(missing), "dates": missing[-20:]}
            out["event_time_of_day"] = dict(sorted(Counter(e.strftime("%H:%M") for e in event_dts).items()))
            nxt_times: list[str] = []
            for r in forward:
                extra = r.get("extra")
                if not isinstance(extra, dict):
                    continue
                raw_nxt = extra.get("next_update_time")
                if not isinstance(raw_nxt, str) or not raw_nxt.strip():
                    continue
                try:
                    nxt_times.append(_parse_iso(raw_nxt).strftime("%H:%M"))
                except ValueError:
                    continue
            if nxt_times:
                out["provider_next_update_time_of_day"] = dict(sorted(Counter(nxt_times).items()))
        else:
            ts = sorted(_parse_iso(r["event_time"]) for r in forward)
            gaps = [(b - a).total_seconds() / 3600 for a, b in itertools.pairwise(ts)]
            out["snapshot_max_gap_h"] = round(max(gaps), 2) if gaps else None
            out["snapshots_per_day"] = dict(sorted(Counter(t.date().isoformat() for t in ts).items()))
            ref_periods = sorted({r["reference_period"] for r in cur if r.get("reference_period")})
            if ref_periods:
                out["reference_periods"] = len(ref_periods)
        series_out[name] = out

    runs = sorted(
        store.runs(),
        key=lambda r: (_parse_iso(r["started"]), str(r.get("run_id") or "")),
    )
    src_runs: dict[str, Counter[str]] = defaultdict(Counter)
    failures: list[dict[str, Any]] = []
    skews: list[float] = []
    for r in runs:
        for e in r["sources"]:
            usable = e.get("error") is None and e.get("usable_ok", True)
            src_runs[e["source"]]["ok" if usable else "failed"] += 1
            if not usable:
                failures.append(
                    {
                        "run_id": r["run_id"],
                        "source": e["source"],
                        "error": e.get("error") or "validation: no usable observations",
                        "http_status": e.get("http_status"),
                    }
                )
            if e.get("clock_skew_s") is not None:
                skews.append(abs(float(e["clock_skew_s"])))

    workflow_delays = (
        [
            _schedule_delay_s(_parse_iso(r["started"]), validated_sched)
            for r in runs
            if r["trigger"] == "schedule"
        ]
        if validated_sched
        else []
    )
    sched = {
        "workflow": _lag_stats(workflow_delays),
        "worker": _lag_stats(
            [
                (_parse_iso(r["started"]) - _parse_iso(r["scheduled_time"])).total_seconds()
                for r in runs
                if r["trigger"] == "cloudflare-cron" and r.get("scheduled_time")
            ]
        ),
    }

    default_threshold = timedelta(hours=default_stale_after_h)
    configured_ids = set(registry.ids()) if registry is not None else set()
    all_source_ids = sorted(set(status) | configured_ids)
    stale_sources: list[str] = []
    never_collected_sources: list[str] = []
    never_succeeded_sources: list[str] = []
    for sid in all_source_ids:
        st = status.get(sid)
        spec = registry.get(sid) if registry is not None else None
        threshold = spec.source_stale_after if spec is not None else default_threshold
        last_usable = (st.get("last_usable_ok") or st.get("last_ok")) if isinstance(st, dict) else None
        if st is None and sid not in src_runs:
            never_collected_sources.append(sid)
        if last_usable is None:
            never_succeeded_sources.append(sid)
        calendar = spec.calendar if spec else None
        if last_usable is None or _stale(now, _parse_iso(last_usable), threshold, calendar):
            stale_sources.append(sid)

    sizes: Counter[str] = Counter()
    if store.root.exists():
        for p in sorted(store.root.rglob("*")):
            if p.is_symlink():
                continue
            rel = p.relative_to(store.root)
            if (
                p.is_file()
                and ".git" not in rel.parts
                and ".vintagelog-txn" not in rel.parts
                and rel.as_posix() != ".vintagelog.lock"
                and not rel.name.endswith(".tmp")
            ):
                sizes[rel.parts[0] if len(rel.parts) > 1 else "(top)"] += p.stat().st_size
    first_run = _parse_iso(runs[0]["started"]) if runs else now
    days_running = max((now - first_run).total_seconds() / 86400, 1.0)
    total = sum(sizes.values())
    return {
        "generated_at": iso(now),
        "series": series_out,
        "runs": {
            "count": len(runs),
            "by_trigger": dict(sorted(Counter(r["trigger"] for r in runs).items())),
            "first": runs[0]["started"] if runs else None,
            "last": runs[-1]["started"] if runs else None,
            "per_source": {k: dict(sorted(v.items())) for k, v in sorted(src_runs.items())},
            "schedule_delay": sched,
            "max_clock_skew_s": max(skews) if skews else None,
            "recent_failures": failures[-10:],
        },
        "stale_sources": stale_sources,
        "never_collected_sources": never_collected_sources,
        "never_succeeded_sources": never_succeeded_sources,
        "worker": status_doc.get("worker"),
        "storage": {
            "bytes_by_dir": dict(sorted(sizes.items())),
            "total_bytes": total,
            "bytes_per_day_so_far": round(total / days_running),
        },
    }


def to_markdown(rep: dict[str, Any]) -> str:
    """Format a quality report dictionary as Markdown."""
    lines = [f"# vintagelog quality report ({rep['generated_at']})", ""]
    if rep["stale_sources"]:
        lines += [f"**Stale sources:** {', '.join(rep['stale_sources'])}", ""]
    if rep.get("never_collected_sources"):
        lines += [f"**Never collected sources:** {', '.join(rep['never_collected_sources'])}", ""]
    if rep.get("never_succeeded_sources"):
        lines += [f"**Never succeeded sources:** {', '.join(rep['never_succeeded_sources'])}", ""]
    lines += [
        "| series | cadence | events | forward | backfill | revised | validation | first | last |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    for name, s in rep["series"].items():
        val = ", ".join(f"{k} {v}" for k, v in sorted(s["validation"].items()))
        lines.append(
            f"| {name} | {s['cadence']} | {s['events']} | {s['forward_events']} | {s['backfill_events']} | "
            f"{s['revised_events']} | {val} | {s['first_event']} | {s['last_event']} |"
        )
    lines.append("")
    for name, s in rep["series"].items():
        if "daily_missing" in s:
            msg = (
                f"- `{name}`: {s['daily_missing']['count']} missing days; "
                f"event times of day {s['event_time_of_day']}"
            )
            if "provider_next_update_time_of_day" in s:
                msg += f"; provider next update {s['provider_next_update_time_of_day']}"
            lines.append(msg + ".")
    r = rep["runs"]
    w = rep.get("worker")
    if w:
        lines.append(
            f"Worker: last pull {w.get('last_pull')} ok {w.get('last_pull_ok')}, error "
            f"{w.get('last_pull_error')}, last run {w.get('last_run_id')}, {w.get('worker_version')}."
        )
    lines += [
        f"Runs: {r['count']} {r['by_trigger']}; per source {r['per_source']}; schedule delay "
        f"{r['schedule_delay']}; max clock skew {r['max_clock_skew_s']} s.",
        f"Storage: {rep['storage']['total_bytes']} bytes {rep['storage']['bytes_by_dir']}.",
    ]
    attr_lines = [
        f"- `{name}`: {s['attribution']}"
        for name, s in rep["series"].items()
        if isinstance(s.get("attribution"), str) and s["attribution"]
    ]
    if attr_lines:
        lines += ["", "Attribution:"] + attr_lines
    if r["recent_failures"]:
        lines += ["", "Recent failures:"]
        lines += [f"- {f['run_id']} {f['source']}: {f['error']}" for f in r["recent_failures"]]
    return "\n".join(lines) + "\n"


def write_quality(
    store: Store,
    now: datetime,
    *,
    registry: Registry | None = None,
    schedule_minutes: Sequence[int] | None = None,
    default_stale_after_h: float = DEFAULT_STALE_SOURCE_H,
) -> dict[str, Any]:
    """Compute and write ``quality/latest.json`` and ``quality/latest.md`` into ``store``."""
    rep = report(
        store,
        now,
        registry=registry,
        schedule_minutes=schedule_minutes,
        default_stale_after_h=default_stale_after_h,
    )
    store.write_json("quality/latest.json", rep)
    store.write_text("quality/latest.md", to_markdown(rep))
    return rep
