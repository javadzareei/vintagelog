"""Config-driven collection runs: pull optional Worker runs, fetch due sources, write reports.

Times on every stored observation (all UTC, ISO-8601):
  event_time              instant the value refers to (provider timestamp)
  reference_period        optional macro period label (e.g. "2026-Q3", "2026-10")
  published_time          when the provider states it published the value (null if absent)
  collected_time          when the collector received the response (microsecond precision)
  first_observed_time     first time this collector saw this value/state (microsecond precision)
  available_time          when a user could have known it (equal to first_observed_time)
  assumed_available_time  estimate for historical analysis only: for backfilled rows (explicit
                          backfill or older valid rows in a multi-row response),
                          min(max(event_time + source.assumed_lag, published_time), received_at);
                          without an assumed lag, min(max(event_time, published_time), received_at),
                          or received_at when there is no published_time;
                          for live newest valid observations (and failed rows), equal to received_at

One failing source never aborts the remaining sources. Values are never overwritten: changes in
value or validation state append immutable receipt evidence in ``obs/``, and
``revisions/<source>.jsonl`` is deterministically derived from ``obs/`` in canonical receipt order.
"""

from __future__ import annotations

import json
import os
import platform
import time
import urllib.parse
import warnings
from collections.abc import Callable, Collection, Mapping, Sequence, Set
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from vintagelog import DATASET, SCHEMA_VERSION, landing
from vintagelog._time import make_run_id, obs_order_key, parse_utc
from vintagelog._values import same_state, same_value
from vintagelog.http import TERMINAL_REFUSAL_STATUS, FetchResult, fetch, iso, same_origin, utcnow
from vintagelog.quality import DEFAULT_STALE_SOURCE_H, write_quality
from vintagelog.redact import header_secrets, hides_parameters, scrub, url_secrets
from vintagelog.sources import (
    HeaderValueError,
    ParseError,
    Registry,
    RequestSpec,
    Series,
    Source,
    validate,
)
from vintagelog.store import Store, StoreIntegrityError, _locked_write, hydrate_receipt

Fetcher = Callable[..., FetchResult]
_MAX_STORED_OUTCOMES = 500
_MAX_INVALID_KEYS = 100
# The response names the next page. Servers refuse longer URLs, and every credential in it is searched
# for in every error message.
_MAX_NEXT_URL_LENGTH = 8192
DEFAULT_CURSOR_OVERLAP = timedelta(minutes=15)
DEFAULT_PENDING_HORIZON = timedelta(hours=24)


def _parse_iso(value: str) -> datetime:
    return parse_utc(value)


def _dedupe_ids(sources: Sequence[str]) -> list[str]:
    return list(dict.fromkeys(sources))


def _validate_parsed_record(obs: Any, series_by_id: Mapping[str, Series]) -> tuple[Series, datetime]:
    """Validate one parsed observation record shape, types, timestamps, and JSON serializability."""
    if not isinstance(obs, Mapping):
        raise ParseError("parsed observation is not an object")
    series_id = obs.get("series")
    if not isinstance(series_id, str) or not series_id:
        raise ParseError(f"invalid series id {series_id!r}")
    s = series_by_id.get(series_id)
    if s is None:
        raise ParseError(f"undeclared series {series_id!r}")
    asset = obs.get("asset")
    if not isinstance(asset, str) or not asset.strip():
        raise ParseError(f"invalid asset for series {series_id!r}")
    event_raw = obs.get("event_time")
    if not isinstance(event_raw, str):
        raise ParseError(f"invalid event_time {event_raw!r}")
    try:
        event_dt = parse_utc(event_raw)
    except ValueError as exc:
        raise ParseError(f"bad event_time {event_raw!r}") from exc
    pub_raw = obs.get("published_time")
    if pub_raw is not None:
        if not isinstance(pub_raw, str):
            raise ParseError(f"invalid published_time {pub_raw!r}")
        try:
            parse_utc(pub_raw)
        except ValueError as exc:
            raise ParseError(f"bad published_time {pub_raw!r}") from exc
    ref_period = obs.get("reference_period")
    if ref_period is not None and not isinstance(ref_period, str):
        raise ParseError(f"invalid reference_period {ref_period!r}")
    extra = obs.get("extra")
    if extra is not None and not isinstance(extra, Mapping):
        raise ParseError("extra must be a mapping or null")
    try:
        json.dumps(obs.get("value"), allow_nan=False)
        if extra is not None:
            json.dumps(dict(extra), allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise ParseError(f"non-JSON-serializable observation payload: {exc}") from exc
    return s, event_dt


def detect_fetched_by(environ: Mapping[str, str] | None = None) -> str:
    """Determine ``fetched_by`` from the environment (``github-actions``, ``worker``, or ``local``)."""
    env = os.environ if environ is None else environ
    explicit = (env.get("VINTAGELOG_FETCHED_BY") or "").strip()
    if explicit:
        return explicit
    if env.get("GITHUB_ACTIONS", "").lower() == "true":
        return "github-actions"
    return "local"


def _call_fetcher(fetcher: Fetcher, req: RequestSpec, *, deadline_s: float | None = None) -> FetchResult:
    # Only the built-in fetcher takes a deadline; a custom fetcher keeps its own signature.
    extra: dict[str, Any] = {"deadline_s": deadline_s} if fetcher is fetch and deadline_s is not None else {}
    if req.headers:
        return fetcher(req.url, headers=req.headers, **extra)
    return fetcher(req.url, **extra)


def _entry_usable_ok(entry: Mapping[str, Any]) -> bool:
    if entry.get("error") is not None:
        return False
    if "usable_ok" in entry:
        return bool(entry["usable_ok"])
    if "n_usable" in entry:
        return int(entry["n_usable"]) > 0
    return True


def _run_actor(rec: Mapping[str, Any]) -> str:
    if rec.get("trigger") == landing.TRIGGER:
        return "worker"
    return str(rec.get("fetched_by") or "unknown")


def _outcome_from_entry(
    entry: Mapping[str, Any],
    *,
    run_id: str,
    fetched_by: str,
    fallback_at: str,
) -> dict[str, Any]:
    transport_ok = entry.get("error") is None
    usable_ok = _entry_usable_ok(entry)
    received_at = entry.get("received_at")
    at = received_at if isinstance(received_at, str) and received_at else fallback_at
    err = entry.get("error")
    if err is None and not usable_ok:
        err = "validation: no usable observations"
    return {
        "at": at,
        "run_id": run_id,
        "by": fetched_by,
        "ok": usable_ok,
        "transport_ok": transport_ok,
        "error": err,
        "http_status": entry.get("http_status"),
        "newest_event_time": entry.get("newest_event_time"),
    }


@_locked_write
def collect_source(
    store: Store,
    spec: Source,
    *,
    run_id: str,
    backfill: bool,
    fetcher: Fetcher,
    collector_commit: str | None,
    max_pages: int | None = None,
    clock: Callable[[], float] = time.monotonic,
) -> dict[str, Any]:
    """Fetch, archive, parse, validate, and stage-commit observations for one ``Source``.

    ``spec.deadline`` bounds the time spent fetching this source, all pages and retries
    together; a page that would start after it is not fetched and the source is reported
    as failed. Credentials in the request URLs are left out of the stored URLs and errors, and
    header values from the environment (``spec.headers_env``) out of the errors.
    """
    secrets: set[str] = set()
    entry = _collect_source(
        store,
        spec,
        run_id=run_id,
        backfill=backfill,
        fetcher=fetcher,
        collector_commit=collector_commit,
        max_pages=max_pages,
        clock=clock,
        secrets=secrets,
    )
    for part in (entry, *entry["attempts"]):
        if isinstance(part["error"], str):
            part["error"] = scrub(part["error"], secrets, spec.redact_params)
    return entry


def _collect_source(
    store: Store,
    spec: Source,
    *,
    run_id: str,
    backfill: bool,
    fetcher: Fetcher,
    collector_commit: str | None,
    max_pages: int | None,
    clock: Callable[[], float],
    secrets: set[str],
) -> dict[str, Any]:
    """Do the work of :func:`collect_source` and add the credentials of the requests to ``secrets``."""
    started_at = clock()
    use_backfill = backfill and spec.backfill_url is not None
    default_url = spec.backfill_url if use_backfill and spec.backfill_url else spec.url
    secrets |= url_secrets(default_url, spec.redact_params)
    entry: dict[str, Any] = {
        "source": spec.id,
        "url": spec.stored_url(default_url),
        "backfill": use_backfill,
        "http_status": None,
        "attempts": [],
        "error": None,
        "received_at": None,
        "server_date": None,
        "transport_ok": False,
        "usable_ok": False,
        "n_usable": 0,
        "n_new": 0,
        "n_revised": 0,
        "n_validation_changed": 0,
        "n_same": 0,
        "n_fail": 0,
        "n_warn": 0,
    }
    try:
        req = spec.build_request(backfill=backfill)
        if not isinstance(req, RequestSpec) or not isinstance(req.url, str):
            raise ValueError("build_request must return a RequestSpec with an HTTPS URL")
        secrets |= header_secrets(req.headers[name] for name, _ in spec.headers_env)
        secrets |= url_secrets(req.url, spec.redact_params)
        u_req = urllib.parse.urlsplit(req.url)
        if (
            u_req.scheme.lower() != "https"
            or not u_req.hostname
            or u_req.username
            or u_req.password
            or u_req.fragment
        ):
            raise ValueError(f"invalid source URL {req.url!r}")
    except HeaderValueError as exc:
        entry["error"] = f"config: {exc}"
        return entry
    except Exception as exc:
        entry["error"] = f"plugin: {type(exc).__name__}: {exc}"
        return entry

    entry["url"] = spec.stored_url(req.url)
    configured_cap = (spec.backfill_max_pages or spec.max_pages) if use_backfill else spec.max_pages
    page_cap = min(configured_cap, max_pages) if max_pages is not None else configured_cap
    cur_url = req.url
    visited_urls: set[str] = {cur_url}
    raw_pages: list[dict[str, Any]] = []
    newly_written_raws: list[str] = []
    series_by_id = {s.series: s for s in spec.series}
    page_items: list[tuple[Mapping[str, Any], str, datetime, datetime | None, dict[str, str]]] = []
    last_meta: dict[str, Any] | None = None
    truncated = False
    first_received: datetime | None = None
    latest_received: datetime | None = None

    def _finalize_raw_entry_meta() -> None:
        if raw_pages:
            entry["raw"] = raw_pages[0]["raw"]
            if len(raw_pages) > 1:
                entry["raw_pages"] = raw_pages
            entry["bytes"] = sum(int(p["bytes"]) for p in raw_pages)

    for page_num in range(1, page_cap + 1):
        # Configured headers (which may hold credentials) go only to the configured origin;
        # a next-page URL on another origin is fetched without them.
        page_headers = req.headers if same_origin(cur_url, req.url) else {}
        stored_url = spec.stored_url(cur_url)
        secrets |= url_secrets(cur_url, spec.redact_params)
        page_req = RequestSpec(url=cur_url, headers=page_headers)
        deadline_s: float | None = None
        if spec.deadline is not None:
            deadline_s = spec.deadline.total_seconds() - (clock() - started_at)
            if deadline_s <= 0:
                entry["error"] = (
                    f"page {page_num}: source deadline of {spec.deadline.total_seconds():g}s reached"
                )
                if page_num == 1:
                    entry["http_status"] = None
                _finalize_raw_entry_meta()
                return entry
        try:
            res = _call_fetcher(fetcher, page_req, deadline_s=deadline_s)
        except ValueError as exc:
            res = FetchResult(url=cur_url, error=f"request: {exc}")

        entry["attempts"].extend(dict(a.__dict__) for a in res.attempts)
        if page_num == 1:
            entry["http_status"] = res.status
            entry["error"] = res.error
            entry["received_at"] = iso(res.received_at)
            entry["server_date"] = iso(res.server_date)
        if not res.ok or res.body is None or res.received_at is None:
            if page_num > 1:
                entry["http_status"] = res.status
                entry["error"] = f"page {page_num}: {res.error}"
                _finalize_raw_entry_meta()
            return entry

        page_received = res.received_at.astimezone(UTC)
        if first_received is None:
            first_received = page_received
            entry["clock_skew_s"] = (
                round((page_received - res.server_date.astimezone(UTC)).total_seconds(), 1)
                if res.server_date is not None
                else None
            )
        if latest_received is None or page_received > latest_received:
            latest_received = page_received

        raw_candidate, _ = store.raw_rel_path(spec.id, run_id, res.body, backfill=use_backfill)
        existed_before = (store.root / raw_candidate).exists()
        raw_rel, raw_sha = store.write_raw(spec.id, run_id, res.body, backfill=use_backfill)
        if not existed_before:
            newly_written_raws.append(raw_rel)
        raw_ref = {"path": raw_rel, "sha256": raw_sha}
        raw_pages.append(
            {
                "page": page_num,
                "url": stored_url,
                "http_status": res.status,
                "bytes": len(res.body),
                "received_at": iso(page_received),
                "raw": raw_ref,
            }
        )

        try:
            raw_parsed = spec.parse(res.body, page_received)
            if isinstance(raw_parsed, (str, bytes, Mapping)):
                raise ParseError("parser must return a list of observation objects")
            if isinstance(raw_parsed, Set):
                raise ParseError("parser must return observations in order, not a set")
            if not isinstance(raw_parsed, Sequence | list):
                raw_parsed = list(raw_parsed)
            for obs in raw_parsed:
                _validate_parsed_record(obs, series_by_id)
                page_items.append((obs, stored_url, page_received, res.server_date, raw_ref))
            if spec.next_page is not None:
                next_url, page_meta = spec.next_page(res.body, cur_url)
                if page_meta:
                    last_meta = page_meta
            else:
                next_url = None
        except ParseError as exc:
            _finalize_raw_entry_meta()
            entry["error"] = f"parse: {exc}"
            return entry
        except Exception as exc:
            _finalize_raw_entry_meta()
            entry["error"] = f"parse: {type(exc).__name__}: {exc}"
            return entry

        if next_url is None:
            break
        if page_num >= page_cap:
            truncated = True
            break
        if next_url in visited_urls:
            _finalize_raw_entry_meta()
            entry["error"] = "parse: pagination loop detected"
            return entry
        if len(next_url) > _MAX_NEXT_URL_LENGTH:
            _finalize_raw_entry_meta()
            entry["error"] = f"parse: next-page URL longer than {_MAX_NEXT_URL_LENGTH} characters"
            return entry
        visited_urls.add(next_url)
        cur_url = next_url

    _finalize_raw_entry_meta()
    if spec.next_page is not None and (len(raw_pages) > 1 or truncated or last_meta is not None):
        cov: dict[str, Any] = {
            "pages_fetched": len(raw_pages),
            "page_cap": page_cap,
            "records_fetched": len(page_items),
            "truncated": truncated,
        }
        if last_meta:
            if "total_pages" in last_meta:
                cov["total_pages"] = last_meta["total_pages"]
            if "total_count" in last_meta:
                cov["total_count"] = last_meta["total_count"]
        entry["coverage"] = cov
    if truncated:
        cov_detail = (
            f"{len(raw_pages)} of {last_meta['total_pages']}"
            if last_meta and "total_pages" in last_meta
            else str(len(raw_pages))
        )
        entry["warnings"] = [
            f"coverage_truncated: fetched {cov_detail} page(s) (cap {page_cap}); more pages remain"
        ]

    if not page_items:
        entry["error"] = "parse: no observations"
        return entry

    # Pass 1: validate every observation's base rules and find newest valid event_time per series.
    prepared: list[
        tuple[
            int,
            Mapping[str, Any],
            Series,
            datetime,
            float | None,
            list[str],
            list[str],
            str,
            datetime,
            datetime | None,
            dict[str, str],
        ]
    ] = []
    valid_newest_by_series: dict[str, datetime] = {}
    newest_valid_pair: tuple[datetime, str] | None = None
    newest_any_pair: tuple[datetime, str] | None = None
    try:
        for source_order, (obs, page_url, page_rx, page_sd, page_raw_ref) in enumerate(page_items):
            s = series_by_id[obs["series"]]
            event_dt = parse_utc(str(obs["event_time"]))
            norm, fails, warns = validate(
                spec,
                s,
                obs,
                page_rx,
                page_sd,
                check_stale=False,
            )
            prepared.append(
                (source_order, obs, s, event_dt, norm, fails, warns, page_url, page_rx, page_sd, page_raw_ref)
            )
            if newest_any_pair is None or event_dt > newest_any_pair[0]:
                newest_any_pair = (event_dt, str(obs["event_time"]))
            if not fails:
                cur_max = valid_newest_by_series.get(s.series)
                if cur_max is None or event_dt > cur_max:
                    valid_newest_by_series[s.series] = event_dt
                if newest_valid_pair is None or event_dt > newest_valid_pair[0]:
                    newest_valid_pair = (event_dt, str(obs["event_time"]))
    except Exception as exc:
        entry["error"] = f"parse: {type(exc).__name__}: {exc}"
        return entry

    newest_pair = newest_valid_pair if newest_valid_pair is not None else newest_any_pair
    assert newest_pair is not None and latest_received is not None
    entry["newest_event_time"] = newest_pair[1]
    entry["freshness_s"] = round((latest_received - newest_pair[0]).total_seconds(), 1)
    entry["transport_ok"] = True

    # Pass 2: build immutable receipt rows in canonical receipt order.
    by_event = store.observations_by_event(spec.id)
    obs_by_key, receipt_to_base = store.receipt_index(spec.id)
    rows: list[dict[str, Any]] = []
    receipts: list[dict[str, Any]] = []
    hydrated_receipts: list[dict[str, Any]] = []
    n_usable = 0

    for (
        source_order,
        obs,
        s,
        event_dt,
        _norm0,
        _fails0,
        _warns0,
        page_url,
        page_rx,
        page_sd,
        page_raw_ref,
    ) in prepared:
        series_newest = valid_newest_by_series.get(s.series)
        is_newest = (not _fails0) and (series_newest is not None) and (event_dt == series_newest)
        norm, fails, warns = validate(
            spec,
            s,
            obs,
            page_rx,
            page_sd,
            check_stale=is_newest and not use_backfill,
        )
        validation_state = "fail" if fails else ("warn" if warns else "ok")
        issues = fails + warns
        if not fails:
            n_usable += 1

        event_key = (obs["series"], event_dt)
        existing_rows = by_event.setdefault(event_key, [])
        cand_key = (page_rx, run_id, source_order)

        # Idempotent retry guard for identical (run_id, source_order). A retry must carry the
        # same record; anything else would leave two different rows under one key.
        retry_key = (run_id, source_order)
        stored = next(
            (
                r
                for r in existing_rows
                if (str(r.get("run_id") or ""), int(r.get("source_order", 0))) == retry_key
            ),
            None,
        )
        if stored is None and (retry_key in obs_by_key or retry_key in receipt_to_base):
            raise StoreIntegrityError(
                f"{spec.id}: run {run_id} record {source_order} is already stored for another "
                f"event than {obs['series']} at {obs['event_time']}; use a new run id"
            )
        if stored is not None:
            if not same_value(stored["value"], obs["value"]):
                raise StoreIntegrityError(
                    f"{spec.id}: run {run_id} record {source_order} is already stored with value "
                    f"{stored['value']!r}, not {obs['value']!r}; use a new run id"
                )
            entry["n_same"] += 1
            continue

        # Classify live vs backfill from valid rows per series only.
        if use_backfill:
            late = True
            backfill_provenance: str | None = "explicit_backfill"
        elif fails:
            late = False
            backfill_provenance = None
        elif not is_newest:
            late = True
            backfill_provenance = "historical_in_batch"
        else:
            late = False
            backfill_provenance = None

        page_rx_iso = iso(page_rx)
        assert page_rx_iso is not None
        if late:
            # With no assumed_lag configured, only the provider's own publication time can move a
            # backfilled row earlier than its receipt; event_time alone says nothing about when
            # the value was public.
            lower = page_rx if spec.assumed_lag is None else event_dt + spec.assumed_lag
            if obs.get("published_time"):
                pub_dt = parse_utc(str(obs["published_time"]))
                lower = max(event_dt, pub_dt) if spec.assumed_lag is None else max(lower, pub_dt)
            assumed_iso = iso(min(lower, page_rx))
            assert assumed_iso is not None
        else:
            assumed_iso = page_rx_iso

        # Find immediate chronological predecessor at or before cand_key.
        prev: dict[str, Any] | None = None
        for r in existing_rows:
            if obs_order_key(r) <= cand_key:
                prev = r
            else:
                break

        candidate_state = {
            "value": obs["value"],
            "validation": validation_state,
            "value_norm": norm,
            "unit_norm": s.unit_norm,
            "issues": issues,
        }
        repeats_prev = prev is not None and same_state(prev, candidate_state)
        if prev is not None and repeats_prev:
            prev_key = (str(prev.get("run_id") or ""), int(prev.get("source_order", 0)))
            base_key = receipt_to_base.get(prev_key, prev_key)
            base_row = obs_by_key.get(base_key)
            if base_row is not None:
                receipt: dict[str, Any] = {
                    "schema": SCHEMA_VERSION,
                    "series": obs["series"],
                    "event_time": obs["event_time"],
                    "first_observed_time": page_rx_iso,
                    "assumed_available_time": assumed_iso,
                    "backfill": late,
                    "backfill_provenance": backfill_provenance,
                    "endpoint": page_url,
                    "raw": page_raw_ref,
                    "run_id": run_id,
                    "source_order": source_order,
                    "base_run_id": base_key[0],
                    "base_source_order": base_key[1],
                }
                if obs.get("reference_period") != base_row.get("reference_period"):
                    receipt["reference_period"] = obs.get("reference_period")
                if obs.get("published_time") != base_row.get("published_time"):
                    receipt["published_time"] = obs.get("published_time")
                if collector_commit != base_row.get("collector_commit"):
                    receipt["collector_commit"] = collector_commit
                obs_extra = dict(obs.get("extra") or {})
                if obs_extra != (base_row.get("extra") or {}):
                    receipt["extra"] = obs_extra
                hydrated = hydrate_receipt(receipt, base_row)
                receipts.append(receipt)
                hydrated_receipts.append(hydrated)
                receipt_to_base[(run_id, source_order)] = base_key
                existing_rows.append(hydrated)
                existing_rows.sort(key=obs_order_key)
                entry["n_same"] += 1
                continue

        ref_ts = parse_utc(str(obs["published_time"])) if obs.get("published_time") else event_dt
        row: dict[str, Any] = {
            "schema": SCHEMA_VERSION,
            "dataset": store.dataset,
            "source": spec.id,
            "provider": spec.provider,
            "endpoint": page_url,
            "series": obs["series"],
            "asset": obs["asset"],
            "event_time": obs["event_time"],
            "reference_period": obs.get("reference_period"),
            "published_time": obs.get("published_time"),
            "collected_time": page_rx_iso,
            "first_observed_time": page_rx_iso,
            "available_time": page_rx_iso,
            "assumed_available_time": assumed_iso,
            "backfill": late,
            "backfill_provenance": backfill_provenance,
            "unit": s.unit,
            "value": obs["value"],
            "unit_norm": s.unit_norm,
            "value_norm": norm,
            "freshness_s": round((page_rx - ref_ts).total_seconds(), 1),
            "validation": validation_state,
            "issues": issues,
            "revises": None,
            "raw": page_raw_ref,
            "run_id": run_id,
            "source_order": source_order,
            "collector_commit": collector_commit,
            "extra": dict(obs.get("extra") or {}),
        }
        if prev is not None and not same_value(prev["value"], obs["value"]):
            row["revises"] = {
                "value": prev["value"],
                "first_observed_time": prev["first_observed_time"],
            }
            entry["n_revised"] += 1
        elif repeats_prev:
            # A repeat of a legacy schema-1 row, whose shared (run_id, 0) key can't be a receipt base.
            entry["n_same"] += 1
        elif prev is not None:
            row["validation_change"] = {
                "previous_validation": prev.get("validation"),
                "previous_issues": list(prev.get("issues") or []),
                "previous_first_observed_time": prev["first_observed_time"],
            }
            entry["n_validation_changed"] += 1
        else:
            entry["n_new"] += 1

        entry["n_fail"] += bool(fails)
        entry["n_warn"] += bool(warns) and not fails
        rows.append(row)
        obs_by_key[(run_id, source_order)] = row
        existing_rows.append(row)
        existing_rows.sort(key=obs_order_key)

    entry["n_usable"] = n_usable
    entry["usable_ok"] = n_usable > 0

    month = f"{run_id[:4]}-{run_id[4:6]}"
    derived_revs = store.derive_revisions(spec.id, extra_rows=rows + hydrated_receipts)
    try:
        store.commit_source_obs(spec.id, month, rows, derived_revs, receipt_rows=receipts)
    except BaseException:
        for rel in newly_written_raws:
            store._remove_raw(rel)
        raise
    return entry


_StatusHistory = dict[str, dict[str, dict[str, Any]]]


def _index_run(history: _StatusHistory, rec: Mapping[str, Any], event_time_fallback: str) -> None:
    rid = str(rec.get("run_id") or "")
    actor = _run_actor(rec)
    rec_at = str(rec.get("finished") or rec.get("started") or event_time_fallback)
    for src_entry in rec.get("sources") or ():
        sid = str(src_entry.get("source") or "")
        if not sid:
            continue
        key = rid or f"{rec_at}:{sid}"
        history.setdefault(sid, {})[key] = _outcome_from_entry(
            src_entry,
            run_id=rid,
            fetched_by=actor,
            fallback_at=rec_at,
        )


def _merge_outcomes(
    st: dict[str, Any],
    run_outcomes: Mapping[str, dict[str, Any]],
    new_key: str | None,
    new_outcome: dict[str, Any] | None,
) -> None:
    """Merge run outcomes into one source's status entry and refresh its derived fields."""
    # Merge persisted runs/, prior status outcomes (for direct update_status calls), and new entry.
    merged: dict[str, dict[str, Any]] = {}
    for k, outcome in run_outcomes.items():
        merged[k] = outcome
    prior_outcomes = st.get("outcomes")
    if isinstance(prior_outcomes, list):
        for o in prior_outcomes:
            if isinstance(o, dict) and isinstance(o.get("at"), str):
                k = str(o.get("run_id") or o["at"])
                merged.setdefault(k, dict(o))
    elif not merged:
        # Backward compatibility with schema-1 status.json lacking outcomes[] and runs/.
        if isinstance(st.get("last_ok"), str) and st["last_ok"]:
            merged[f"legacy-ok:{st['last_ok']}"] = {
                "at": st["last_ok"],
                "run_id": "",
                "by": st.get("last_ok_by") or "unknown",
                "ok": True,
                "transport_ok": True,
                "error": None,
                "http_status": 200,
                "newest_event_time": st.get("last_newest_event_time"),
            }
        le = st.get("last_error")
        if isinstance(le, dict) and isinstance(le.get("at"), str) and le["at"]:
            merged[str(le.get("run_id") or f"legacy-err:{le['at']}")] = {
                "at": le["at"],
                "run_id": str(le.get("run_id") or ""),
                "by": le.get("by") or "unknown",
                "ok": False,
                "transport_ok": False,
                "error": le.get("error"),
                "http_status": le.get("http_status"),
                "newest_event_time": None,
            }

    if new_key is not None and new_outcome is not None:
        merged[new_key] = new_outcome

    ordered = sorted(
        merged.values(),
        key=lambda o: (parse_utc(str(o["at"])), str(o.get("run_id") or "")),
    )
    if len(ordered) > _MAX_STORED_OUTCOMES:
        ordered = ordered[-_MAX_STORED_OUTCOMES:]

    # Derive last_ok (usable), last_transport_ok, last_error, and chronological failure streak.
    usable_ok_list = [o for o in ordered if o.get("ok")]
    transport_ok_list = [o for o in ordered if o.get("transport_ok")]
    fail_list = [o for o in ordered if not o.get("ok")]

    if usable_ok_list:
        latest_ok = usable_ok_list[-1]
        st["last_ok"] = latest_ok["at"]
        st["last_usable_ok"] = latest_ok["at"]
        st["last_ok_by"] = latest_ok["by"]
        st["last_newest_event_time"] = latest_ok.get("newest_event_time")
    else:
        st.pop("last_ok", None)
        st.pop("last_usable_ok", None)

    if transport_ok_list:
        st["last_transport_ok"] = transport_ok_list[-1]["at"]
        st["last_transport_ok_by"] = transport_ok_list[-1]["by"]

    if fail_list:
        latest_err = fail_list[-1]
        st["last_error"] = {
            "at": latest_err["at"],
            "run_id": latest_err["run_id"],
            "by": latest_err["by"],
            "error": latest_err["error"],
            "http_status": latest_err["http_status"],
        }

    streak = 0
    for o in reversed(ordered):
        if o.get("ok"):
            break
        streak += 1
    st["consecutive_failures"] = streak
    st["outcomes"] = ordered


def update_status(
    store: Store,
    registry: Registry,
    entries: list[dict[str, Any]],
    now: datetime,
    *,
    run_id: str,
    fetched_by: str,
    run_at: str | None = None,
    history: _StatusHistory | None = None,
) -> dict[str, Any]:
    """Update ``status.json`` from chronologically ordered outcomes (usable vs transport success)."""
    doc = store.status()
    doc["dataset"] = store.dataset
    doc["updated_at"] = iso(now)
    srcs: dict[str, Any] = doc.setdefault("sources", {})
    event_time_fallback = run_at or iso(now) or ""

    # Read only the run records appended since the last update. status.json keeps the byte
    # offset reached in each runs/ file, so a long history is not read on every run. A missing
    # or stale offset reads that file from the start; merging is keyed, so reading a record
    # twice changes nothing. A caller that passes ``history`` has read the records already,
    # so only the offsets move forward.
    runs_read = doc.get("runs_read")
    new_runs, doc["runs_read"] = store.runs_since(runs_read if isinstance(runs_read, dict) else {})
    incremental = history is None
    if history is None:
        history = {}
        for rec in new_runs:
            _index_run(history, rec, event_time_fallback)

    entry_sources: set[str] = set()
    for e in entries:
        sid = e["source"]
        entry_sources.add(sid)
        st = srcs.setdefault(sid, {"consecutive_failures": 0})
        spec = registry[sid]
        st["provider"] = spec.provider
        st["attribution"] = spec.attribution
        st["terms_url"] = spec.terms_url

        new_outcome = _outcome_from_entry(
            e,
            run_id=run_id,
            fetched_by=fetched_by,
            fallback_at=event_time_fallback,
        )
        _merge_outcomes(
            st,
            history.get(sid, {}),
            run_id or f"{new_outcome['at']}:{sid}",
            new_outcome,
        )
        # Older outcomes cannot re-enter the newest window as more runs arrive.
        history[sid] = {str(o.get("run_id") or o["at"]): o for o in st["outcomes"]}
        if "coverage" in e:
            st["last_coverage"] = e["coverage"]
        else:
            st.pop("last_coverage", None)
        if e.get("warnings"):
            st["last_warnings"] = list(e["warnings"])
        else:
            st.pop("last_warnings", None)

    # Runs that never reached status.json (for example a status file restored from an older
    # copy) still count for sources that already have a status entry.
    for sid, run_outcomes in history.items() if incremental else ():
        if sid not in entry_sources and isinstance(srcs.get(sid), dict):
            _merge_outcomes(srcs[sid], run_outcomes, None, None)

    store.write_json("status.json", doc)
    return doc


def readme(registry: Registry, *, dataset: str = DATASET) -> str:
    """Render a human-readable ``README.md`` describing the data branch and its sources."""
    lines = [
        f"# {dataset} (schema {SCHEMA_VERSION})",
        "",
        "Append-only, point-in-time external data log written by `vintagelog`.",
        "Every raw response is stored as content-addressed deterministic gzip (mtime 0) with SHA-256",
        "digests, and observations carry separate event, publication, observation, and availability",
        "timestamps. Cite results using the Git commit hash of this data branch (which anchors",
        "`manifest.json`).",
        "",
        "Sources and attribution:",
        "",
    ]
    lines += [f"- `{s.id}`: {s.attribution} (terms: {s.terms_url})" for s in registry.values()]
    lines += [
        "",
        "Verify file integrity with:",
        "",
        "    vintagelog verify --store <path-to-this-tree>",
        "",
    ]
    return "\n".join(lines)


def _replayed(res: FetchResult, *, spec: Source, worker_url: Any) -> Fetcher:
    def _fetch(expected_url: str, **_kwargs: Any) -> FetchResult:
        # The Worker leaves credentials out of the URL it reports; an older one does not.
        reported = spec.stored_url(worker_url) if isinstance(worker_url, str) else None
        problem = None
        if reported != spec.stored_url(expected_url):
            problem = "worker: URL differs from configured source"
        elif any(hides_parameters(url, spec.redact_params) for url in (expected_url, worker_url)):
            problem = "worker: cannot check a URL with ';' after a credential; separate parameters with '&'"
        if problem and res.error is None:
            return FetchResult(
                url=res.url,
                status=res.status,
                body=None,
                received_at=res.received_at,
                server_date=res.server_date,
                content_type=res.content_type,
                attempts=list(res.attempts),
                error=problem,
            )
        return res

    return _fetch


def _seconds(a: Any, b: Any) -> float | None:
    if not (isinstance(a, str) and isinstance(b, str)):
        return None
    try:
        return round((parse_utc(b) - parse_utc(a)).total_seconds(), 1)
    except ValueError:
        return None


def _validate_worker_run_envelope(rec: Mapping[str, Any]) -> tuple[str, datetime, datetime | None]:
    if not isinstance(rec, Mapping):
        raise landing.LandingError("worker: run record is not an object")
    run_id = rec.get("run_id")
    if not isinstance(run_id, str) or not landing.RUN_ID.match(run_id):
        raise landing.LandingError(f"worker: invalid run id {run_id!r}")
    sources_raw = rec.get("sources")
    if not isinstance(sources_raw, list) or any(not isinstance(s, Mapping) for s in sources_raw):
        raise landing.LandingError(f"worker: run {run_id} has malformed sources list")
    started_raw = rec.get("started")
    if not isinstance(started_raw, str):
        raise landing.LandingError(f"worker: run {run_id} missing started timestamp")
    try:
        started_dt = parse_utc(started_raw)
    except ValueError as exc:
        raise landing.LandingError(f"worker: run {run_id} has invalid started timestamp") from exc
    finished_raw = rec.get("finished")
    finished_dt: datetime | None = None
    if finished_raw is not None:
        if not isinstance(finished_raw, str):
            raise landing.LandingError(f"worker: run {run_id} has invalid finished timestamp")
        try:
            finished_dt = parse_utc(finished_raw)
        except ValueError as exc:
            raise landing.LandingError(f"worker: run {run_id} has invalid finished timestamp") from exc
        if finished_dt < started_dt:
            raise landing.LandingError(f"worker: run {run_id} finished before started")
    sched_raw = rec.get("scheduled_time")
    if sched_raw is not None:
        if not isinstance(sched_raw, str):
            raise landing.LandingError(f"worker: run {run_id} has invalid scheduled_time")
        try:
            parse_utc(sched_raw)
        except ValueError as exc:
            raise landing.LandingError(f"worker: run {run_id} has invalid scheduled_time") from exc
    return run_id, started_dt, finished_dt


def ingest_worker_run(
    store: Store,
    registry: Registry,
    rec: dict[str, Any],
    *,
    collector_commit: str | None,
    now: datetime,
    history: _StatusHistory | None = None,
) -> dict[str, Any]:
    """Replay one Worker run into ``store`` through the same parsing and validation pipeline.

    Worker captures fetch a single URL per source without following pagination links, so replay
    caps pagination to 1 page while preserving ``coverage`` and ``coverage_truncated`` warnings.
    """
    run_id, _, _ = _validate_worker_run_envelope(rec)
    entries: list[dict[str, Any]] = []
    ignored: list[str] = []
    for src in rec["sources"]:
        src_id = src.get("source")
        spec = registry.get(str(src_id)) if isinstance(src_id, str) else None
        if spec is None:
            ignored.append(str(src_id))
            continue
        if spec.headers_env:
            # The Worker has sent the request. A missing variable must not lose what it captured.
            spec = replace(spec, headers_env=())
        res = landing.replay(src)
        entries.append(
            collect_source(
                store,
                spec,
                run_id=run_id,
                backfill=False,
                fetcher=_replayed(res, spec=spec, worker_url=src.get("url")),
                collector_commit=collector_commit,
                max_pages=1,
            )
        )
    runner = f"cloudflare-worker {rec.get('worker')}"
    record: dict[str, Any] = {
        "run_id": run_id,
        "dataset": store.dataset,
        "trigger": landing.TRIGGER,
        "backfill": False,
        "cron": rec.get("cron"),
        "scheduled_time": rec.get("scheduled_time"),
        "started": rec.get("started"),
        "finished": rec.get("finished"),
        "duration_s": _seconds(rec.get("started"), rec.get("finished")),
        "collector_commit": collector_commit,
        "runner": runner,
        "processed_at": iso(now),
        "sources": entries,
    }
    if ignored:
        record["ignored_sources"] = ignored
    store.append_run(f"{run_id[:4]}-{run_id[4:6]}", record)
    run_at = rec.get("finished") or rec.get("started") or iso(now)
    update_status(
        store, registry, entries, now, run_id=run_id, fetched_by="worker", run_at=run_at, history=history
    )
    return record


def _record_unsupported_worker_run(
    store: Store,
    registry: Registry,
    u: Mapping[str, Any],
    *,
    collector_commit: str | None,
    worker_version: str | None,
    now: datetime,
    history: _StatusHistory | None = None,
) -> dict[str, Any]:
    rid = str(u["run_id"])
    fallback_dt = landing.parse_run_id_utc(rid)
    started_str = iso(fallback_dt)
    if isinstance(u.get("started"), str):
        try:
            parse_utc(u["started"])
            started_str = u["started"]
        except ValueError:
            pass
    finished_str = started_str
    if isinstance(u.get("finished"), str):
        try:
            if parse_utc(u["finished"]) >= parse_utc(str(started_str)):
                finished_str = u["finished"]
        except ValueError:
            pass
    reason = str(u.get("reason") or "exceeds_wire_budget")
    size_b = u.get("bytes")
    limit_b = u.get("limit_bytes")
    err_msg = f"worker: unsupported run ({reason}, bytes={size_b}, limit={limit_b})"

    entries: list[dict[str, Any]] = []
    ignored: list[str] = []
    for raw_sid in u.get("sources") or ():
        if not isinstance(raw_sid, str) or raw_sid not in registry:
            ignored.append(str(raw_sid))
            continue
        spec = registry[raw_sid]
        entries.append(
            {
                "source": spec.id,
                "url": spec.stored_url(spec.url),
                "backfill": False,
                "http_status": None,
                "attempts": [],
                "error": err_msg,
                "received_at": None,
                "server_date": None,
                "transport_ok": False,
                "usable_ok": False,
                "n_usable": 0,
                "n_new": 0,
                "n_revised": 0,
                "n_validation_changed": 0,
                "n_same": 0,
                "n_fail": 0,
                "n_warn": 0,
            }
        )
    record: dict[str, Any] = {
        "run_id": rid,
        "dataset": store.dataset,
        "trigger": landing.TRIGGER,
        "backfill": False,
        "started": started_str,
        "finished": finished_str,
        "duration_s": _seconds(started_str, finished_str),
        "collector_commit": collector_commit,
        "runner": f"cloudflare-worker {worker_version}",
        "processed_at": iso(now),
        "unsupported": True,
        "unsupported_reason": reason,
        "bytes": size_b,
        "limit_bytes": limit_b,
        "error": err_msg,
        "sources": entries,
    }
    if ignored:
        record["ignored_sources"] = ignored
    store.append_run(f"{rid[:4]}-{rid[4:6]}", record)
    if entries:
        update_status(
            store, registry, entries, now, run_id=rid, fetched_by="worker", run_at=finished_str,
            history=history,
        )
    return record


def pull_worker(
    store: Store,
    registry: Registry,
    worker_url: str,
    *,
    collector_commit: str | None,
    get: landing.Get,
    token: Callable[[], str],
    now: Callable[[], datetime],
    worker_allowed_origins: Collection[str] | None = None,
    worker_after: str | None = None,
    cursor_overlap: timedelta = DEFAULT_CURSOR_OVERLAP,
    pending_horizon: timedelta = DEFAULT_PENDING_HORIZON,
) -> list[dict[str, Any]]:
    """Pull and store Worker runs using a bounded overlap window and durable seen IDs.

    Validates ``worker_url`` (and ``worker_allowed_origins``) before minting an OIDC token,
    reconciles late-visible KV runs and unreadable listed keys against durable ``runs/`` history,
    and records oversized unsupported runs and unreconciled gaps in ``status.json``.
    """
    if cursor_overlap < timedelta(0):
        raise ValueError("cursor_overlap must be non-negative")
    if cursor_overlap == timedelta(0):
        warnings.warn(
            "cursor_overlap=0 turns off the overlap window: a Worker run that becomes visible in KV "
            "after a newer run was pulled is missed unless it was reported as unreadable",
            UserWarning,
            stacklevel=2,
        )
    seen: set[str] = set()
    history: _StatusHistory = {}
    now_dt = now().astimezone(UTC)
    fallback = iso(now_dt) or ""
    for rec in store.runs():
        if rec.get("trigger") == landing.TRIGGER:
            seen.add(rec["run_id"])
        _index_run(history, rec, fallback)
    prev_high_water = max(seen) if seen else None

    prior_doc = store.status()
    prior_w = prior_doc.get("worker") if isinstance(prior_doc.get("worker"), dict) else {}

    active_pending: list[dict[str, str]] = []
    recorded_gaps: list[dict[str, Any]] = [
        g for g in (prior_w.get("unreconciled_gaps") or []) if isinstance(g, dict)
    ]
    recorded_unsupported: list[dict[str, Any]] = [
        u for u in (prior_w.get("unsupported_runs") or []) if isinstance(u, dict)
    ]
    known_gap_ids = {str(g.get("run_id")) for g in recorded_gaps}
    known_unsup_ids = {str(u.get("run_id")) for u in recorded_unsupported}

    for item in prior_w.get("pending_runs") or []:
        if not isinstance(item, dict):
            continue
        pid = item.get("run_id")
        first_seen = item.get("first_seen_at")
        if not isinstance(pid, str) or not landing.RUN_ID.match(pid) or pid in seen:
            continue
        try:
            fs_dt = parse_utc(str(first_seen)) if first_seen else now_dt
        except ValueError:
            fs_dt = now_dt
        if now_dt - fs_dt > pending_horizon:
            if pid not in known_gap_ids:
                recorded_gaps.append(
                    {
                        "run_id": pid,
                        "first_seen_at": iso(fs_dt),
                        "expired_at": iso(now_dt),
                        "reason": "unreadable_kv_value_beyond_horizon",
                    }
                )
                known_gap_ids.add(pid)
        else:
            active_pending.append({"run_id": pid, "first_seen_at": iso(fs_dt) or ""})

    after: str | None = None
    if prev_high_water is not None:
        hw_dt = landing.parse_run_id_utc(prev_high_water)
        if cursor_overlap > timedelta(0):
            after_dt = hw_dt - cursor_overlap
            for item in active_pending:
                p_dt = landing.parse_run_id_utc(item["run_id"]) - timedelta(seconds=1)
                if p_dt < after_dt:
                    after_dt = p_dt
            after = after_dt.strftime("%Y%m%dT%H%M%SZ")
        else:
            earlier_dt: datetime | None = None
            for item in active_pending:
                p_dt = landing.parse_run_id_utc(item["run_id"]) - timedelta(seconds=1)
                if p_dt < hw_dt and (earlier_dt is None or p_dt < earlier_dt):
                    earlier_dt = p_dt
            after = earlier_dt.strftime("%Y%m%dT%H%M%SZ") if earlier_dt is not None else prev_high_water
    elif active_pending:
        min_p = min(
            landing.parse_run_id_utc(item["run_id"]) for item in active_pending
        ) - timedelta(seconds=1)
        after = min_p.strftime("%Y%m%dT%H%M%SZ")

    if worker_after is not None:
        landing.parse_run_id_utc(worker_after)
        # Backfill may extend the window, never skip pending or recent runs.
        after = min(after, worker_after) if after is not None else worker_after

    # Resume a previously capped pull from a durable, already stored run ID rather than
    # spending the same response budget rereading its overlap prefix. Explicit backfills
    # still take precedence. Pending runs remain recorded for reconciliation after catch-up.
    resume_after = prior_w.get("resume_after")
    if worker_after is None and isinstance(resume_after, str) and resume_after in seen:
        after = resume_after
    else:
        resume_after = None

    done: list[dict[str, Any]] = []
    unsupported_batch: list[dict[str, Any]] = []
    unreadable_batch: list[str] = []
    invalid_keys: list[str] = []
    late_runs_recovered = 0
    error: str | None = None
    version: str | None = None
    try:
        landing.worker_base(worker_url, allowed_origins=worker_allowed_origins)
        jwt_token = token()
        capped = False
        try:
            runs, version = landing.pull(
                worker_url,
                jwt_token,
                after,
                get=get,
                allowed_origins=worker_allowed_origins,
                unsupported_out=unsupported_batch,
                unreadable_out=unreadable_batch,
                invalid_keys_out=invalid_keys,
            )
        except landing.PullLimitError as exc:
            runs, version = exc.runs, exc.version
            capped = True
            error = str(exc)
        batch_items: list[tuple[str, bool, dict[str, Any]]] = [
            (rec["run_id"], False, rec) for rec in runs
        ] + [(u["run_id"], True, u) for u in unsupported_batch]
        batch_items.sort(key=lambda item: (item[0], item[1]))
        for rid, is_unsupported, item in batch_items:
            if not is_unsupported:
                if rid not in seen:
                    done.append(
                        ingest_worker_run(
                            store, registry, item, collector_commit=collector_commit, now=now(),
                            history=history,
                        )
                    )
                    if prev_high_water is not None and rid < prev_high_water:
                        late_runs_recovered += 1
                    seen.add(rid)
            else:
                if rid not in seen:
                    done.append(
                        _record_unsupported_worker_run(
                            store,
                            registry,
                            item,
                            collector_commit=collector_commit,
                            worker_version=version,
                            history=history,
                            now=now(),
                        )
                    )
                    seen.add(rid)
                if rid not in known_unsup_ids:
                    recorded_unsupported.append(dict(item))
                    known_unsup_ids.add(rid)
        if capped:
            # Every batch item is now stored, including already-known runs.
            # Advance past that durable prefix even if this pull wrote nothing.
            if batch_items:
                resume_after = batch_items[-1][0]
        else:
            resume_after = None
        if unsupported_batch:
            ids_str = ", ".join(u["run_id"] for u in unsupported_batch)
            reasons = {str(u.get("reason") or "exceeds_wire_budget") for u in unsupported_batch}
            if reasons == {"exceeds_wire_budget"}:
                unsupported_error = f"worker: unsupported run(s) exceeding wire-byte budget: {ids_str}"
            else:
                unsupported_error = f"worker: unsupported run(s) ({', '.join(sorted(reasons))}): {ids_str}"
            error = f"{error}; {unsupported_error}" if error else unsupported_error
    except landing.LandingError as exc:
        error = str(exc)

    pending_by_id = {p["run_id"]: p for p in active_pending if p["run_id"] not in seen}
    for rid in unreadable_batch:
        if rid not in seen and rid not in pending_by_id and rid not in known_gap_ids:
            pending_by_id[rid] = {"run_id": rid, "first_seen_at": iso(now()) or ""}
    next_pending = [pending_by_id[k] for k in sorted(pending_by_id)]

    doc = store.status()
    w: dict[str, Any] = doc.setdefault("worker", {})
    w.update(
        {
            "last_pull": iso(now()),
            "last_pull_ok": error is None,
            "last_pull_error": error,
            "worker_version": version or w.get("worker_version"),
            "runs_stored_last_pull": len(done),
            "last_run_id": max(seen) if seen else None,
            "consecutive_failures": 0 if error is None else int(w.get("consecutive_failures", 0)) + 1,
            "cursor_after": after,
            "cursor_overlap_s": int(cursor_overlap.total_seconds()),
            "late_runs_recovered": late_runs_recovered,
            "pending_runs": next_pending,
            "unsupported_runs": recorded_unsupported[-50:],
            "unreconciled_gaps": recorded_gaps[-50:],
        }
    )
    if resume_after is not None:
        w["resume_after"] = resume_after
    else:
        w.pop("resume_after", None)
    # KV keys under run/ whose names are not valid run ids are never pulled; list them so
    # an operator can see and delete them.
    if invalid_keys:
        w["invalid_keys"] = sorted(set(invalid_keys))[:_MAX_INVALID_KEYS]
    else:
        w.pop("invalid_keys", None)
    store.write_json("status.json", doc)
    return done


def finalize(
    store: Store,
    registry: Registry,
    now: datetime,
    collector_commit: str | None,
    *,
    schedule_minutes: Sequence[int] = (),
    default_stale_after_h: float = DEFAULT_STALE_SOURCE_H,
) -> None:
    """Validate store provenance/consistency and write README, quality report, and ``manifest.json``."""
    problems = store.verify_consistency()
    if problems:
        raise StoreIntegrityError("refusing to finalize damaged store", problems)
    store.write_text("README.md", readme(registry, dataset=store.dataset))
    write_quality(
        store,
        now,
        registry=registry,
        schedule_minutes=schedule_minutes,
        default_stale_after_h=default_stale_after_h,
    )
    store.write_manifest(iso(now) or "", collector_commit)


def direct_run(
    store: Store,
    registry: Registry,
    *,
    sources: list[str],
    backfill: bool,
    trigger: str,
    collector_commit: str | None,
    fetcher: Fetcher | None = None,
    now: Callable[[], datetime] = utcnow,
    environ: Mapping[str, str] | None = None,
    fetched_by: str | None = None,
) -> dict[str, Any]:
    """Fetch deduplicated ``sources`` directly from this process and append one run record."""
    active_fetcher = fetch if fetcher is None else fetcher
    unique_sources = _dedupe_ids(sources)
    started = now().astimezone(UTC)
    run_id = make_run_id(started)
    entries = [
        collect_source(
            store,
            registry[sid],
            run_id=run_id,
            backfill=backfill,
            fetcher=active_fetcher,
            collector_commit=collector_commit,
        )
        for sid in unique_sources
    ]
    finished = now().astimezone(UTC)
    actor = fetched_by if fetched_by is not None else detect_fetched_by(environ)
    record = {
        "run_id": run_id,
        "dataset": store.dataset,
        "trigger": trigger,
        "backfill": backfill,
        "started": iso(started),
        "finished": iso(finished),
        "duration_s": round((finished - started).total_seconds(), 1),
        "collector_commit": collector_commit,
        "runner": f"{platform.system()} {platform.release()} python {platform.python_version()}",
        "fetched_by": actor,
        "sources": entries,
    }
    store.append_run(f"{run_id[:4]}-{run_id[4:6]}", record)
    update_status(
        store,
        registry,
        entries,
        finished,
        run_id=run_id,
        fetched_by=actor,
        run_at=iso(finished),
    )
    return record


def run(
    store_root: Path,
    registry: Registry,
    *,
    sources: list[str],
    backfill: bool,
    trigger: str,
    collector_commit: str | None,
    fetcher: Fetcher | None = None,
    now: Callable[[], datetime] = utcnow,
    environ: Mapping[str, str] | None = None,
    fetched_by: str | None = None,
    dataset: str = DATASET,
    schedule_minutes: Sequence[int] = (),
    default_stale_after_h: float = DEFAULT_STALE_SOURCE_H,
) -> dict[str, Any]:
    """Lock, recover/verify any existing store, run a direct collection of ``sources``, and finalize."""
    active_fetcher = fetch if fetcher is None else fetcher
    store = Store(store_root, dataset=dataset)
    with store.lock():
        store.assert_intact_if_existing()
        with store.transaction():
            record = direct_run(
                store,
                registry,
                sources=_dedupe_ids(sources),
                backfill=backfill,
                trigger=trigger,
                collector_commit=collector_commit,
                fetcher=active_fetcher,
                now=now,
                environ=environ,
                fetched_by=fetched_by,
            )
            finalize(
                store,
                registry,
                now(),
                collector_commit,
                schedule_minutes=schedule_minutes,
                default_stale_after_h=default_stale_after_h,
            )
    return record


def due_here(
    store: Store,
    sources: list[str],
    now: datetime,
    older_than: timedelta | None,
) -> list[str]:
    """Return deduplicated ``sources`` whose usable ``last_ok`` is missing or older than ``older_than``."""
    unique_sources = _dedupe_ids(sources)
    if older_than is None:
        return unique_sources
    now_utc = now.astimezone(UTC)
    st = store.status().get("sources", {})
    out: list[str] = []
    for sid in unique_sources:
        src_st = st.get(sid, {})
        last_usable = src_st.get("last_usable_ok") or src_st.get("last_ok")
        if not last_usable or now_utc - parse_utc(str(last_usable)) > older_than:
            out.append(sid)
    return out


def _refused_in_worker_runs(worker_runs: Sequence[Mapping[str, Any]]) -> set[str]:
    """Return source ids whose latest outcome in ``worker_runs`` is an HTTP 403/451 refusal."""
    latest_by_source: dict[str, Mapping[str, Any]] = {}
    ordered_runs = sorted(
        worker_runs,
        key=lambda r: (parse_utc(str(r.get("finished") or r.get("started"))), str(r.get("run_id") or "")),
    )
    for rec in ordered_runs:
        for entry in rec.get("sources") or ():
            if isinstance(entry, Mapping) and isinstance(entry.get("source"), str):
                latest_by_source[entry["source"]] = entry
    return {
        sid
        for sid, entry in latest_by_source.items()
        if entry.get("http_status") in TERMINAL_REFUSAL_STATUS
    }


def process(
    store_root: Path,
    registry: Registry,
    *,
    sources: list[str],
    backfill: bool,
    trigger: str,
    collector_commit: str | None,
    worker_url: str | None = None,
    worker_audience: str = landing.DEFAULT_AUDIENCE,
    worker_repository: str | None = None,
    worker_allowed_origins: Collection[str] | None = None,
    worker_oidc_request_origins: Collection[str] | None = None,
    worker_after: str | None = None,
    cursor_overlap: timedelta = DEFAULT_CURSOR_OVERLAP,
    direct_if_older: timedelta | None = None,
    fetcher: Fetcher | None = None,
    worker_get: landing.Get | None = None,
    oidc_token: Callable[[], str] | None = None,
    now: Callable[[], datetime] = utcnow,
    environ: Mapping[str, str] | None = None,
    fetched_by: str | None = None,
    dataset: str = DATASET,
    schedule_minutes: Sequence[int] = (),
    default_stale_after_h: float = DEFAULT_STALE_SOURCE_H,
) -> dict[str, Any]:
    """Lock, recover/verify any existing store, pull Worker runs, fetch still-due sources, and finalize."""
    active_fetcher = fetch if fetcher is None else fetcher
    active_worker_get = fetch if worker_get is None else worker_get
    store = Store(store_root, dataset=dataset)
    unique_sources = _dedupe_ids(sources)
    out: dict[str, Any] = {"worker_runs": [], "direct": None}
    env = os.environ if environ is None else environ
    if worker_url:
        if not worker_allowed_origins:
            raise landing.LandingError("the Worker requires a nonempty worker.allowed_origins allowlist")
        if oidc_token is None:
            worker_oidc_request_origins = landing.oidc_request_origins(worker_oidc_request_origins, env)
    with store.lock():
        store.assert_intact_if_existing()
        with store.transaction():
            if worker_url:
                token_fn = oidc_token or (
                    lambda: landing.github_oidc_token(
                        audience=worker_audience,
                        repository=worker_repository,
                        allowed_token_origins=worker_oidc_request_origins,
                        environ=env,
                        get=active_worker_get,
                    )
                )
                out["worker_runs"] = pull_worker(
                    store,
                    registry,
                    worker_url,
                    collector_commit=collector_commit,
                    get=active_worker_get,
                    token=token_fn,
                    now=now,
                    worker_allowed_origins=worker_allowed_origins,
                    worker_after=worker_after,
                    cursor_overlap=cursor_overlap,
                )
            refused = _refused_in_worker_runs(out["worker_runs"])
            due = (
                list(unique_sources)
                if backfill
                else due_here(store, unique_sources, now(), direct_if_older)
            )
            due = [sid for sid in due if sid not in refused]
            if due:
                out["direct"] = direct_run(
                    store,
                    registry,
                    sources=due,
                    backfill=backfill,
                    trigger=trigger,
                    collector_commit=collector_commit,
                    fetcher=active_fetcher,
                    now=now,
                    environ=env,
                    fetched_by=fetched_by,
                )
            finalize(
                store,
                registry,
                now(),
                collector_commit,
                schedule_minutes=schedule_minutes,
                default_stale_after_h=default_stale_after_h,
            )
    return out
