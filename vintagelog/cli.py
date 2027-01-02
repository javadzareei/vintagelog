"""Command-line interface for vintagelog: ``collect``, ``check``, ``asof``, ``revisions``, and ``verify``."""

from __future__ import annotations

import argparse
import csv
import json
import math
import os
import sys
import tomllib
from datetime import UTC, date, time, timedelta
from pathlib import Path
from typing import NoReturn
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from vintagelog import DATASET, __version__, collect, landing, load, quality
from vintagelog._time import NONEXISTENT_POLICIES, parse_utc
from vintagelog.http import utcnow
from vintagelog.sources import Config, Registry, load_config
from vintagelog.store import Store, StoreIntegrityError
from vintagelog.vintages import VintageImportError, import_vintages


def _cli_error(message: str, code: int = 2) -> NoReturn:
    print(f"error: {message}", file=sys.stderr)
    raise SystemExit(code)


def _load_config_or_exit(path: Path) -> Config:
    try:
        return load_config(path)
    except (FileNotFoundError, OSError, tomllib.TOMLDecodeError, ValueError, KeyError, TypeError) as exc:
        _cli_error(f"failed to load config {path}: {exc}")


def _load_runtime_config(config_path: Path | None, use_entry_points: bool) -> Config:
    if config_path is not None:
        cfg = _load_config_or_exit(config_path)
        if use_entry_points:
            try:
                ep_reg = Registry.load_entry_points()
                for src in ep_reg.values():
                    if src.id not in cfg.registry:
                        cfg.registry.register(src)
            except (ValueError, TypeError) as exc:
                _cli_error(f"failed to load entry points: {exc}")
        return cfg
    if use_entry_points:
        try:
            return Config(registry=Registry.load_entry_points(), dataset=DATASET)
        except (ValueError, TypeError) as exc:
            _cli_error(f"failed to load entry points: {exc}")
    _cli_error("provide --config PATH or --entry-points")


def _cmd_collect(args: argparse.Namespace) -> int:
    if args.direct_if_older_h is not None and (
        not math.isfinite(args.direct_if_older_h) or args.direct_if_older_h < 0
    ):
        _cli_error("--direct-if-older-h must be a finite non-negative number")
    cfg = _load_runtime_config(args.config, args.entry_points)
    sources = list(dict.fromkeys(args.source or cfg.registry.ids()))
    unknown = [s for s in sources if s not in cfg.registry]
    if unknown:
        _cli_error(f"unknown source id(s): {', '.join(unknown)}")
    commit = os.environ.get("GITHUB_SHA")
    older = timedelta(hours=args.direct_if_older_h) if args.direct_if_older_h is not None else None
    env_worker = (os.environ.get("VINTAGELOG_WORKER_URL") or "").strip()
    if args.worker is not None:
        worker_url: str | None = args.worker.strip()
    elif env_worker:
        worker_url = env_worker
    else:
        worker_url = cfg.worker.url
    if args.worker_after is not None:
        if not worker_url:
            _cli_error("--worker-after requires a configured Worker")
        try:
            landing.parse_run_id_utc(args.worker_after)
        except ValueError:
            _cli_error("--worker-after requires a valid Worker run ID")
    worker_origins = os.environ.get("VINTAGELOG_WORKER_ALLOWED_ORIGINS", "").strip()
    oidc_origins = os.environ.get("VINTAGELOG_OIDC_REQUEST_ORIGINS", "").strip()
    worker_allowed_origins = (
        tuple(value.strip() for value in worker_origins.split(",") if value.strip())
        if worker_origins else cfg.worker.allowed_origins
    )
    oidc_request_origins = (
        tuple(value.strip() for value in oidc_origins.split(",") if value.strip())
        if oidc_origins else cfg.worker.oidc_request_origins or None
    )
    try:
        out = collect.process(
            args.store,
            cfg.registry,
            sources=sources,
            backfill=args.backfill,
            trigger=args.trigger,
            collector_commit=commit,
            worker_url=worker_url or None,
            worker_after=args.worker_after,
            worker_audience=cfg.worker.audience,
            worker_repository=cfg.worker.repository,
            worker_allowed_origins=worker_allowed_origins,
            worker_oidc_request_origins=oidc_request_origins,
            direct_if_older=older,
            dataset=cfg.dataset,
            schedule_minutes=cfg.schedule_minutes,
            default_stale_after_h=cfg.default_stale_after_h,
        )
    except (StoreIntegrityError, landing.LandingError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        for problem in getattr(exc, "problems", ()):
            print(f"  - {problem}", file=sys.stderr)
        return 2
    worker_pull_failed = False
    worker_pull_error: object = None
    if worker_url:
        w = Store(args.store, dataset=cfg.dataset).status().get("worker", {})
        print(
            f"worker: pull ok {w.get('last_pull_ok')} runs stored {w.get('runs_stored_last_pull')} "
            f"last run {w.get('last_run_id')} error {w.get('last_pull_error')}"
        )
        if w.get("last_pull_ok") is False:
            worker_pull_failed = True
            worker_pull_error = w.get("last_pull_error")
    recs = [*out["worker_runs"], *([out["direct"]] if out["direct"] else [])]
    for rec in recs:
        for e in rec["sources"]:
            print(
                f"{rec['run_id']} {rec['trigger']} {e['source']}: status {e['http_status']} "
                f"new {e['n_new']} revised {e['n_revised']} same {e['n_same']} "
                f"fail {e['n_fail']} warn {e['n_warn']} error {e['error']}"
            )
            for wmsg in e.get("warnings") or ():
                print(f"  warning ({e['source']}): {wmsg}")
    if not out["direct"]:
        refused_any = any(
            e.get("http_status") in (403, 451)
            for rec in out["worker_runs"]
            for e in rec.get("sources") or ()
        )
        if refused_any:
            print("no direct fetch: provider refusal (403/451) from Worker is terminal for this run")
        else:
            print("no direct fetch: every source has a recent success")

    direct_entries = {e["source"]: e for e in out["direct"]["sources"]} if out["direct"] else {}
    worker_entries: dict[str, dict[str, object]] = {}
    for rec in out["worker_runs"]:
        for e in rec.get("sources") or ():
            worker_entries[e["source"]] = e
    failed_sources: list[str] = []
    attempted_usable = 0
    for sid in sources:
        if sid in direct_entries:
            if direct_entries[sid].get("usable_ok"):
                attempted_usable += 1
            else:
                failed_sources.append(sid)
        elif sid in worker_entries:
            if worker_entries[sid].get("usable_ok"):
                attempted_usable += 1
            else:
                failed_sources.append(sid)
    if failed_sources and not (args.allow_partial and attempted_usable > 0):
        print(
            f"error: no usable data collected for source(s): {', '.join(failed_sources)}",
            file=sys.stderr,
        )
        return 1
    if worker_pull_failed:
        all_recovered_direct = bool(sources) and all(
            sid in direct_entries and direct_entries[sid].get("usable_ok") for sid in sources
        )
        if not all_recovered_direct:
            print(f"error: worker pull failed: {worker_pull_error}", file=sys.stderr)
            return 1
    return 0


def _source_attribution_map(store: Store, cfg: Config | None) -> dict[str, str]:
    mapping: dict[str, str] = {}
    try:
        status_sources = store.status().get("sources", {})
    except (OSError, ValueError):
        status_sources = {}
    if isinstance(status_sources, dict):
        for sid, entry in status_sources.items():
            if isinstance(entry, dict):
                attr = entry.get("attribution")
                if isinstance(attr, str) and attr.strip():
                    mapping[str(sid)] = attr.strip()
    if cfg is not None:
        for src in cfg.registry.values():
            mapping.setdefault(src.id, src.attribution.strip())
    return mapping


def _row_attribution(row: dict[str, object], attr_map: dict[str, str]) -> str | None:
    sid = row.get("source")
    if isinstance(sid, str) and sid in attr_map:
        return attr_map[sid]
    raw_attr = row.get("attribution")
    if isinstance(raw_attr, str) and raw_attr.strip():
        return raw_attr.strip()
    provider = row.get("provider")
    if isinstance(provider, str) and provider.strip():
        return provider.strip()
    return None


def _series_attributions(
    store: Store,
    series: str,
    series_rows: list[dict[str, object]],
    cfg: Config | None,
    attr_map: dict[str, str],
) -> list[str]:
    candidates = series_rows or [r for r in store.observations() if r.get("series") == series]
    attrs: list[str] = []
    for row in candidates:
        attr = _row_attribution(row, attr_map)
        if attr and attr not in attrs:
            attrs.append(attr)
    if not attrs and cfg is not None:
        try:
            src, _ = cfg.registry.series_spec(series)
        except KeyError:
            src = None
        if src is not None and src.attribution.strip():
            attrs.append(src.attribution.strip())
    return attrs


def _cmd_check(args: argparse.Namespace) -> int:
    try:
        return _check_store(args)
    except (StoreIntegrityError, OSError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2


def _check_store(args: argparse.Namespace) -> int:
    cfg = _load_config_or_exit(args.config) if args.config else None
    if not args.store.exists():
        print(f"warning: store directory does not exist: {args.store}", file=sys.stderr)
    store = Store(args.store, dataset=cfg.dataset if cfg else DATASET, read_timeout=args.read_timeout)
    now = utcnow().astimezone(UTC)
    # Read status, observations and runs from one committed manifest, so a collector that
    # commits mid-report cannot mix two versions of the store.
    try:
        rep = store.committed_query(
            lambda: quality.report(
                store,
                now,
                registry=cfg.registry if cfg else None,
                schedule_minutes=cfg.schedule_minutes if cfg else None,
                default_stale_after_h=(
                    cfg.default_stale_after_h if cfg else quality.DEFAULT_STALE_SOURCE_H
                ),
            )
        )
    except (StoreIntegrityError, OSError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    if args.format == "json":
        sys.stdout.write(json.dumps(rep, sort_keys=True, indent=2, allow_nan=False) + "\n")
    else:
        sys.stdout.write(quality.to_markdown(rep))
    if args.fail_on_stale and rep["stale_sources"]:
        return 1
    return 0


def _cmd_asof(args: argparse.Namespace) -> int:
    try:
        return _query_asof(args)
    except (StoreIntegrityError, OSError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2


def _query_asof(args: argparse.Namespace) -> int:
    cfg = _load_config_or_exit(args.config) if args.config else None
    try:
        store = Store(args.store, dataset=cfg.dataset if cfg else DATASET, read_timeout=args.read_timeout)
    except ValueError as exc:
        _cli_error(str(exc))
    if args.at is not None:
        if any(
            v is not None for v in (args.start, args.end, args.daily_at, args.tz, args.fold)
        ):
            _cli_error("cannot combine --at with daily options (--start, --end, --daily-at, --tz, --fold)")
        try:
            dt = parse_utc(args.at)
        except ValueError as exc:
            _cli_error(f"--at must be a timezone-aware ISO-8601 timestamp ({exc})")
        if not args.store.exists():
            print(f"warning: store directory does not exist: {args.store}", file=sys.stderr)

        def snapshot() -> object:
            series_rows = load.rows(store, args.series, include_failed=args.include_failed)
            attr_map = _source_attribution_map(store, cfg)
            if args.history:
                vintage = load.vintage_as_of(series_rows, dt, basis=args.basis)
                result: object = [
                    {
                        **row,
                        **(
                            {"attribution": attr}
                            if (attr := _row_attribution(row, attr_map)) is not None
                            else {}
                        ),
                    }
                    for row in vintage
                ]
            else:
                obs = load.as_of(series_rows, dt, basis=args.basis)
                if obs is None:
                    result = None
                else:
                    attr = _row_attribution(obs, attr_map)
                    result = {**obs, "attribution": attr} if attr is not None else dict(obs)
            return result

        result = store.committed_query(snapshot)
        sys.stdout.write(json.dumps(result, sort_keys=True, indent=2, allow_nan=False) + "\n")
        return 0

    if args.history:
        _cli_error("--history can only be used with --at")
    if not (args.start and args.end and args.daily_at):
        _cli_error("pass either --at TIMESTAMP or all of --start, --end, and --daily-at")
    if args.start > args.end:
        _cli_error(f"--start ({args.start.isoformat()}) must not be after --end ({args.end.isoformat()})")
    try:
        dt_time = time.fromisoformat(args.daily_at)
    except ValueError as exc:
        _cli_error(f"invalid --daily-at {args.daily_at!r}: {exc}")
    if args.fold is not None and not args.tz:
        _cli_error("--fold requires --tz")
    if args.tz:
        if dt_time.tzinfo is not None:
            _cli_error("cannot combine --tz with an offset inside --daily-at")
        try:
            tz_info = ZoneInfo(args.tz)
        except ZoneInfoNotFoundError:
            _cli_error(f"unknown IANA timezone {args.tz!r}")
        dt_time = dt_time.replace(tzinfo=tz_info, fold=args.fold or 0)

    if not args.store.exists():
        print(f"warning: store directory does not exist: {args.store}", file=sys.stderr)

    def daily_snapshot() -> tuple[list[dict[str, object]], list[str]]:
        series_rows = load.rows(store, args.series, include_failed=args.include_failed)
        attr_map = _source_attribution_map(store, cfg)
        try:
            table = load.daily(
                series_rows,
                args.start,
                args.end,
                decision_time=dt_time,
                basis=args.basis,
                nonexistent=args.nonexistent,
            )
        except ValueError as exc:
            _cli_error(str(exc))
        return table, _series_attributions(store, args.series, series_rows, cfg, attr_map)

    table, attributions = store.committed_query(daily_snapshot)
    for attr in attributions:
        clean_attr = " ".join(attr.splitlines()).strip()
        if clean_attr:
            sys.stdout.write(f"# attribution: {clean_attr}\n")
    fieldnames = list(table[0]) if table else ["decision_time"]
    writer = csv.DictWriter(sys.stdout, fieldnames=fieldnames, lineterminator="\n")
    writer.writeheader()
    writer.writerows(table)
    return 0


def _cmd_revisions(args: argparse.Namespace) -> int:
    times = {}
    for key in ("event_time", "at"):
        raw = getattr(args, key)
        try:
            times[key] = parse_utc(raw) if raw is not None else None
        except ValueError as exc:
            _cli_error(f"--{key.replace('_', '-')} must be a timezone-aware ISO-8601 timestamp ({exc})")
    try:
        store = Store(args.store)
        if not args.store.exists():
            print(f"warning: store directory does not exist: {args.store}", file=sys.stderr)

        def snapshot() -> list[dict[str, object]]:
            receipts = load.rows(store, args.series, include_failed=True)
            report = load.revision_history(receipts, event_time=times["event_time"], at=times["at"])
            attrs = _source_attribution_map(store, None)
            for row in report:
                row["attribution"] = attrs.get(row["source"], row.get("attribution"))
            return report

        report = store.committed_query(snapshot)
        if args.format == "csv":
            writer = csv.DictWriter(sys.stdout, fieldnames=load.REVISION_FIELDS, lineterminator="\n")
            writer.writeheader()
            writer.writerows(report)
        else:
            sys.stdout.write(json.dumps(report, sort_keys=True, indent=2, allow_nan=False) + "\n")
    except (StoreIntegrityError, OSError, ValueError) as exc:
        _cli_error(str(exc))
    return 0


def _cmd_verify(args: argparse.Namespace) -> int:
    store = Store(args.store)
    bad = store.verify_manifest()
    for problem in bad:
        print(problem)
    print("manifest ok" if not bad else f"{len(bad)} problems")
    return 1 if bad else 0


def _cmd_import_vintages(args: argparse.Namespace) -> int:
    try:
        store = Store(args.store)
        result = import_vintages(
            store,
            args.csv,
            source=args.source,
            series=args.series,
            period_column=args.period_column,
            vintage_column=args.vintage_column,
            value_column=args.value_column,
            terms_url=args.terms_url,
            attribution=args.attribution,
            release_time=args.release_time,
            release_tz=args.release_tz,
        )
    except (VintageImportError, StoreIntegrityError, OSError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    if result.imported:
        first = result.first_vintage[:10]
        last = result.last_vintage[:10]
        print(
            f"imported {result.imported:,} rows for {args.series} "
            f"(vintages {first} to {last}), {result.already_there} were already there"
        )
    else:
        print(
            f"imported 0 rows for {args.series}, {result.already_there} were already there"
        )
    return 0


def build_parser() -> argparse.ArgumentParser:
    """Build the top-level ``vintagelog`` argument parser."""
    ap = argparse.ArgumentParser(
        prog="vintagelog",
        description="Append-only, point-in-time external data log in a plain Git repository.",
    )
    ap.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    sub = ap.add_subparsers(dest="command", required=True)

    p_collect = sub.add_parser("collect", help="pull optional Worker runs and fetch due sources")
    p_collect.add_argument("--store", type=Path, required=True, help="dataset directory path")
    p_collect.add_argument("--config", type=Path, help="TOML configuration file")
    p_collect.add_argument(
        "--entry-points", action="store_true", help="also load sources from Python entry points"
    )
    p_collect.add_argument("--source", action="append", help="source id to collect (repeatable)")
    p_collect.add_argument("--backfill", action="store_true", help="use each source's backfill URL")
    p_collect.add_argument(
        "--trigger",
        default=os.environ.get("GITHUB_EVENT_NAME", "manual"),
        help="run trigger label recorded in runs/",
    )
    p_collect.add_argument(
        "--worker",
        metavar="URL",
        help="Cloudflare Worker HTTPS base URL (overrides VINTAGELOG_WORKER_URL and [worker].url)",
    )
    p_collect.add_argument(
        "--direct-if-older-h",
        type=float,
        metavar="H",
        help="fetch a source directly only if its last usable success is older than H hours",
    )
    p_collect.add_argument(
        "--allow-partial",
        action="store_true",
        help=(
            "exit 0 when at least one requested source succeeds and another produces no usable data; "
            "an unrecovered Worker pull failure still exits 1"
        ),
    )
    p_collect.add_argument(
        "--worker-after",
        metavar="RUN_ID",
        help="extend the Worker replay window back to this exclusive cursor for one pull",
    )
    p_collect.set_defaults(func=_cmd_collect)

    p_check = sub.add_parser("check", help="render a descriptive data-quality report")
    p_check.add_argument("--store", type=Path, required=True, help="dataset directory path")
    p_check.add_argument("--config", type=Path, help="optional TOML config for cadence/staleness rules")
    p_check.add_argument("--format", choices=("markdown", "json"), default="markdown")
    p_check.add_argument("--fail-on-stale", action="store_true", help="exit 1 if any source is stale")
    p_check.add_argument(
        "--read-timeout",
        type=float,
        default=60,
        help="seconds to wait for the shared store lock (default 60)",
    )
    p_check.set_defaults(func=_cmd_check)

    p_asof = sub.add_parser("asof", help="query a series point in time")
    p_asof.add_argument("--store", type=Path, required=True, help="dataset directory path")
    p_asof.add_argument("--config", type=Path, help="optional TOML config for source attribution metadata")
    p_asof.add_argument("--series", required=True, help="series id to query")
    p_asof.add_argument(
        "--read-timeout",
        type=float,
        default=60,
        help="seconds to wait for the shared store lock (default 60)",
    )
    p_asof.add_argument(
        "--basis",
        choices=load.BASES,
        default="observed",
        help=(
            "availability basis: 'observed' (strict receipt), 'assumed' (historical lag estimate), "
            "or 'vintage' (imported vintage_time estimate, falling back to 'assumed')"
        ),
    )
    p_asof.add_argument("--include-failed", action="store_true", help="include rows that failed validation")
    p_asof.add_argument(
        "--at",
        help="single timezone-aware ISO-8601 timestamp (e.g. 2026-11-06T12:00:00Z)",
    )
    p_asof.add_argument(
        "--history", action="store_true", help="with --at, return the full vintage (all known events)"
    )
    p_asof.add_argument("--start", type=date.fromisoformat, help="start date for daily CSV (YYYY-MM-DD)")
    p_asof.add_argument("--end", type=date.fromisoformat, help="end date for daily CSV (YYYY-MM-DD)")
    p_asof.add_argument(
        "--daily-at",
        help="required time of day for daily CSV (HH:MM[:SS[.ffffff]]; UTC unless --tz/offset)",
    )
    p_asof.add_argument("--tz", help="optional IANA timezone name for --daily-at (e.g. Europe/Paris)")
    p_asof.add_argument(
        "--fold",
        type=int,
        choices=(0, 1),
        default=None,
        help="disambiguate DST fall-back local times with --daily-at --tz (0=earlier, 1=later)",
    )
    p_asof.add_argument(
        "--nonexistent",
        choices=sorted(NONEXISTENT_POLICIES),
        default="shift_forward",
        help="policy for nonexistent DST spring-forward local times with --daily-at --tz",
    )
    p_asof.set_defaults(func=_cmd_asof)

    p_revisions = sub.add_parser("revisions", help="inspect receipt history and changes for a series")
    p_revisions.add_argument("--store", type=Path, required=True, help="dataset directory path")
    p_revisions.add_argument("--series", required=True, help="series id to query")
    p_revisions.add_argument("--event-time", help="restrict to one timezone-aware event timestamp")
    p_revisions.add_argument("--at", help="omit receipts not known by this timezone-aware cutoff")
    p_revisions.add_argument("--format", choices=("json", "csv"), default="json")
    p_revisions.set_defaults(func=_cmd_revisions)

    p_verify = sub.add_parser("verify", help="verify every file in the store against manifest.json")
    p_verify.add_argument("--store", type=Path, required=True, help="dataset directory path")
    p_verify.set_defaults(func=_cmd_verify)

    p_import = sub.add_parser("import", help="import historical data from a file")
    import_sub = p_import.add_subparsers(dest="import_kind", required=True)
    p_vintages = import_sub.add_parser(
        "vintages", help="import past vintages from a CSV file (one row: period, published, value)"
    )
    p_vintages.add_argument("csv", type=Path, help="the CSV file to import")
    p_vintages.add_argument("--store", type=Path, required=True, help="dataset directory path")
    p_vintages.add_argument("--source", required=True, help="source id for the imported data")
    p_vintages.add_argument("--series", required=True, help="series name (becomes SOURCE.SERIES)")
    p_vintages.add_argument(
        "--period-column", required=True, help="CSV column with the period a value describes"
    )
    p_vintages.add_argument(
        "--vintage-column", required=True, help="CSV column with the publication day or time"
    )
    p_vintages.add_argument("--value-column", required=True, help="CSV column with the number")
    p_vintages.add_argument(
        "--terms-url", required=True, help="terms of use of the source the file came from"
    )
    p_vintages.add_argument("--attribution", required=True, help="attribution text recorded for the source")
    p_vintages.add_argument(
        "--release-time",
        metavar="HH:MM",
        help="publication time within the release day (default: end of the day)",
    )
    p_vintages.add_argument(
        "--release-tz",
        default="UTC",
        help="fixed UTC offset of publication days, e.g. 'UTC' or '+02:00' (default: UTC)",
    )
    p_vintages.set_defaults(func=_cmd_import_vintages)

    return ap


def main(argv: list[str] | None = None) -> int:
    """Entry point for the ``vintagelog`` command-line tool."""
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))
