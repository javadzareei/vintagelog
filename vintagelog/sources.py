"""Source interface, validation, registry, TOML config loader, and reusable parsers.

No private or restricted sources are built into the package. Sources are declared in a TOML
configuration file (parsed with the standard-library ``tomllib``) or discovered via Python
entry points in the ``vintagelog.sources`` group. Every source must declare an explicit
``terms_url`` and ``attribution``.
"""

from __future__ import annotations

import importlib
import importlib.metadata
import json
import math
import tomllib
import urllib.parse
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from typing import Any

from vintagelog import DATASET
from vintagelog._time import iso_event, parse_utc
from vintagelog.http import iso
from vintagelog.store import validate_source_id

ENTRY_POINT_GROUP = "vintagelog.sources"
VALID_CADENCES = frozenset({"daily", "monthly", "quarterly", "snapshot"})


def _check_finite_number(value: Any, *, label: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{label} must be a finite number")
    f = float(value)
    if not math.isfinite(f):
        raise ValueError(f"{label} must be finite")
    return f


class ParseError(ValueError):
    """Raised when a raw response does not match the source's expected schema."""


@dataclass(frozen=True)
class Series:
    """Definition and validation bounds for one logical time series."""

    series: str
    asset: str
    unit: str
    unit_norm: str
    scale: float = 1.0
    lo: float | None = None
    hi: float | None = None
    cadence: str | None = None
    field: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.series, str) or not self.series.strip():
            raise ValueError("Series.series must be a non-empty string")
        _check_finite_number(self.scale, label=f"Series {self.series!r}: scale")
        if self.lo is not None:
            _check_finite_number(self.lo, label=f"Series {self.series!r}: lo")
        if self.hi is not None:
            _check_finite_number(self.hi, label=f"Series {self.series!r}: hi")
        if self.lo is not None and self.hi is not None and self.lo > self.hi:
            raise ValueError(f"Series {self.series!r}: lo ({self.lo}) must not exceed hi ({self.hi})")
        if self.cadence is not None and self.cadence not in VALID_CADENCES:
            raise ValueError(
                f"Series {self.series!r}: cadence must be one of {sorted(VALID_CADENCES)}, "
                f"got {self.cadence!r}"
            )


@dataclass(frozen=True)
class RequestSpec:
    """HTTPS GET request produced by a source's request builder."""

    url: str
    headers: Mapping[str, str] = field(default_factory=dict)


RequestBuilder = Callable[[bool], RequestSpec]
Parser = Callable[[bytes, datetime], list[dict[str, Any]]]
NextPage = Callable[[bytes, str], tuple[str | None, dict[str, Any] | None]]


def _validate_https_url(url: str, *, label: str) -> None:
    if not isinstance(url, str) or not url.startswith("https://"):
        raise ValueError(f"{label} must use https://")
    u = urllib.parse.urlsplit(url)
    if u.scheme != "https" or not u.hostname or u.username or u.password or u.fragment:
        raise ValueError(f"{label} must be a valid https:// URL without embedded credentials")


def _normalize_origin(url: str, *, label: str) -> str:
    if not isinstance(url, str) or not url.strip():
        raise ValueError(f"{label} must be a non-empty https:// origin")
    u = urllib.parse.urlsplit(url.strip())
    if (
        u.scheme.lower() != "https"
        or not u.hostname
        or u.username
        or u.password
        or u.port is not None
        or u.query
        or u.fragment
        or u.path not in ("", "/")
    ):
        raise ValueError(f"{label} must be a plain https:// origin without path, port, or credentials")
    return f"https://{u.hostname.lower()}"


@dataclass(frozen=True)
class PublicationCalendar:
    """Expected UTC publication days and optional same-day release window."""

    weekdays: tuple[int, ...] = tuple(range(7))
    holidays: tuple[date, ...] = ()
    release_window: tuple[time, time] | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.weekdays, tuple) or not self.weekdays or any(
            type(d) is not int or d not in range(7) for d in self.weekdays
        ):
            raise ValueError("calendar.weekdays must contain weekdays in 0..6")
        if not isinstance(self.holidays, tuple) or any(type(d) is not date for d in self.holidays):
            raise ValueError("calendar.holidays must contain dates")
        window = self.release_window
        if window is not None and (
            not isinstance(window, tuple) or len(window) != 2
            or any(not isinstance(t, time) or t.tzinfo is not None for t in window)
            or window[0] >= window[1]
        ):
            raise ValueError("calendar.release_window must be two increasing UTC clock times")

    def expects(self, day: date) -> bool:
        """Return whether a release is scheduled on this UTC date."""
        return day.weekday() in self.weekdays and day not in self.holidays


def _calendar(raw: Any) -> PublicationCalendar | None:
    if raw is None:
        return None
    if not isinstance(raw, dict) or raw.keys() - {"weekdays", "holidays", "release_window"}:
        raise ValueError("expected calendar table with weekdays, holidays or release_window")
    if not all(isinstance(v, list) for v in raw.values()):
        raise ValueError("calendar entries must be arrays")
    return PublicationCalendar(**{k: tuple(v) for k, v in raw.items()})


@dataclass(frozen=True)
class Source:
    """Definition of one external data source with its terms, cadence, request builder, and parser."""

    id: str
    provider: str
    url: str
    terms_url: str
    attribution: str
    series: tuple[Series, ...]
    parse: Parser
    backfill_url: str | None = None
    cadence: str = "snapshot"
    stale_after: timedelta = timedelta(hours=36)
    assumed_lag: timedelta | None = None
    source_stale_after: timedelta = timedelta(hours=48)
    headers: tuple[tuple[str, str], ...] = ()
    request_builder: RequestBuilder | None = None
    max_pages: int = 1
    backfill_max_pages: int | None = None
    next_page: NextPage | None = None
    calendar: PublicationCalendar | None = None

    def __post_init__(self) -> None:
        validate_source_id(self.id)
        if self.calendar is not None and not isinstance(self.calendar, PublicationCalendar):
            raise ValueError("calendar must be a PublicationCalendar")
        _validate_https_url(self.url, label=f"Source {self.id!r}: url")
        if self.backfill_url is not None:
            _validate_https_url(self.backfill_url, label=f"Source {self.id!r}: backfill_url")
        if not (self.terms_url.startswith("https://") or self.terms_url.startswith("http://")):
            raise ValueError(f"Source {self.id!r}: terms_url must be a valid HTTP(S) URL")
        if not self.attribution or not self.attribution.strip():
            raise ValueError(f"Source {self.id!r}: attribution must be non-empty")
        if self.cadence not in VALID_CADENCES:
            raise ValueError(f"Source {self.id!r}: cadence must be one of {sorted(VALID_CADENCES)}")
        if not self.series:
            raise ValueError(f"Source {self.id!r}: must declare at least one series")
        if self.assumed_lag is not None and self.assumed_lag < timedelta(0):
            raise ValueError(f"Source {self.id!r}: assumed_lag must be non-negative")
        if self.stale_after < timedelta(0):
            raise ValueError(f"Source {self.id!r}: stale_after must be non-negative")
        if self.source_stale_after < timedelta(0):
            raise ValueError(f"Source {self.id!r}: source_stale_after must be non-negative")
        if isinstance(self.max_pages, bool) or not isinstance(self.max_pages, int) or self.max_pages < 1:
            raise ValueError(f"Source {self.id!r}: max_pages must be a positive integer")
        if self.backfill_max_pages is not None and (
            isinstance(self.backfill_max_pages, bool)
            or not isinstance(self.backfill_max_pages, int)
            or self.backfill_max_pages < 1
        ):
            raise ValueError(f"Source {self.id!r}: backfill_max_pages must be a positive integer")

    def build_request(self, *, backfill: bool = False) -> RequestSpec:
        """Build the HTTPS GET request for this source (live or backfill)."""
        if self.request_builder is not None:
            return self.request_builder(backfill)
        target = self.backfill_url if backfill and self.backfill_url else self.url
        return RequestSpec(url=target, headers=dict(self.headers))

    def series_cadence(self, series_id: str) -> str:
        """Return the effective cadence for ``series_id`` (series override or source default)."""
        for s in self.series:
            if s.series == series_id:
                return s.cadence or self.cadence
        return self.cadence


@dataclass(frozen=True)
class WorkerConfig:
    """Configuration for pulling runs from an optional Cloudflare Worker."""

    url: str | None = None
    audience: str = "vintagelog"
    repository: str | None = None
    allowed_origins: tuple[str, ...] = ()
    oidc_request_origins: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if self.url is not None:
            _normalize_origin(self.url, label="worker.url")
        for field_name in ("allowed_origins", "oidc_request_origins"):
            normalized = tuple(
                _normalize_origin(origin, label=f"worker.{field_name}")
                for origin in getattr(self, field_name)
            )
            object.__setattr__(self, field_name, normalized)


@dataclass(frozen=True)
class Config:
    """Top-level configuration loaded from a TOML file."""

    registry: Registry
    dataset: str = DATASET
    worker: WorkerConfig = field(default_factory=WorkerConfig)
    schedule_minutes: tuple[int, ...] = ()
    default_stale_after_h: float = 48.0

    def __post_init__(self) -> None:
        if not isinstance(self.dataset, str) or not self.dataset.strip():
            raise ValueError("dataset must be a non-empty string")
        val = _check_finite_number(self.default_stale_after_h, label="quality.default_stale_after_hours")
        if val < 0:
            raise ValueError("quality.default_stale_after_hours must be finite and non-negative")
        for m in self.schedule_minutes:
            if isinstance(m, bool) or not isinstance(m, int) or not (0 <= m < 1440):
                raise ValueError(f"quality.schedule_minutes entries must be integers in 0..1439, got {m!r}")


class Registry:
    """In-memory registry of ``Source`` definitions indexed by source id and series id."""

    def __init__(self, sources: Iterable[Source] = ()) -> None:
        """Create a registry, optionally populated with an initial iterable of sources."""
        self._sources: dict[str, Source] = {}
        self._series_index: dict[str, tuple[Source, Series]] = {}
        for src in sources:
            self.register(src)

    def register(self, source: Source) -> None:
        """Register a ``Source``; raises ``ValueError`` on duplicate source or series ids."""
        if source.id in self._sources:
            raise ValueError(f"duplicate source id: {source.id!r}")
        for s in source.series:
            if s.series in self._series_index:
                raise ValueError(f"duplicate series id: {s.series!r}")
        self._sources[source.id] = source
        for s in source.series:
            self._series_index[s.series] = (source, s)

    def get(self, source_id: str) -> Source | None:
        """Return the ``Source`` for ``source_id``, or ``None`` if unregistered."""
        return self._sources.get(source_id)

    def __getitem__(self, source_id: str) -> Source:
        return self._sources[source_id]

    def __contains__(self, source_id: object) -> bool:
        return source_id in self._sources

    def __iter__(self) -> Iterator[str]:
        return iter(self._sources)

    def __len__(self) -> int:
        return len(self._sources)

    def ids(self) -> list[str]:
        """Return sorted registered source ids."""
        return sorted(self._sources)

    def values(self) -> list[Source]:
        """Return all registered ``Source`` objects sorted by id."""
        return [self._sources[k] for k in sorted(self._sources)]

    def series_spec(self, series_id: str) -> tuple[Source, Series]:
        """Look up the ``(Source, Series)`` pair for ``series_id``; raises ``KeyError`` if unknown."""
        return self._series_index[series_id]

    @classmethod
    def load_entry_points(cls, group: str = ENTRY_POINT_GROUP) -> Registry:
        """Build a ``Registry`` from Python entry points registered under ``group``.

        Each entry point may resolve to a ``Source``, an iterable of ``Source`` instances,
        or a zero-argument callable returning a ``Source`` or iterable of ``Source`` instances.
        """
        reg = cls()
        for ep in importlib.metadata.entry_points(group=group):
            loaded = ep.load()
            if callable(loaded) and not isinstance(loaded, Source):
                loaded = loaded()
            if isinstance(loaded, Source):
                reg.register(loaded)
            else:
                for item in loaded:
                    if not isinstance(item, Source):
                        raise TypeError(f"entry point {ep.name!r} did not yield Source instances")
                    reg.register(item)
        return reg


# --- Parsing helpers -------------------------------------------------------------------------


def _ts(sec: Any) -> datetime:
    if isinstance(sec, bool):
        raise ParseError(f"bad unix timestamp {sec!r}")
    try:
        v = int(str(sec))
        return datetime.fromtimestamp(v, UTC)
    except (TypeError, ValueError, OverflowError, OSError) as exc:
        raise ParseError(f"bad unix timestamp {sec!r}") from exc


def _iso_time(value: Any) -> datetime:
    if not isinstance(value, str):
        raise ParseError(f"bad time {value!r}")
    try:
        return parse_utc(value)
    except ValueError as exc:
        raise ParseError(f"bad time {value!r}: {exc}") from exc


def _date_to_utc(value: Any) -> datetime:
    if not isinstance(value, str):
        raise ParseError(f"bad date {value!r}")
    try:
        d = date.fromisoformat(value)
    except ValueError as exc:
        raise ParseError(f"bad date {value!r}") from exc
    return datetime(d.year, d.month, d.day, tzinfo=UTC)


def _num(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        f = float(value)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def _load_json(body: bytes) -> Any:
    try:
        return json.loads(body)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ParseError(f"not JSON: {exc}") from exc


def _dig(obj: Any, path: str) -> Any:
    cur = obj
    for part in path.split("."):
        if not isinstance(cur, Mapping) or part not in cur:
            return None
        cur = cur[part]
    return cur


# --- Built-in parsers for public, open-terms example sources ---------------------------------


def parse_altme_fng(body: bytes, received_at: datetime) -> list[dict[str, Any]]:
    """Parse an Alternative.me Fear & Greed Index JSON response into raw observation dicts.

    Provider terms: https://alternative.me/crypto/fear-and-greed-index/
    """
    doc = _load_json(body)
    if not isinstance(doc, dict) or not isinstance(doc.get("data"), list):
        raise ParseError("no data list")
    meta = doc.get("metadata")
    if isinstance(meta, dict) and meta.get("error"):
        raise ParseError(f"provider error: {meta['error']}")
    out: list[dict[str, Any]] = []
    for item in doc["data"]:
        if not isinstance(item, dict):
            raise ParseError("data item is not an object")
        event = _ts(item.get("timestamp"))
        extra: dict[str, Any] = {"classification": item.get("value_classification")}
        tuu = _num(item.get("time_until_update"))
        if tuu is not None:
            try:
                extra["next_update_time"] = iso(received_at + timedelta(seconds=tuu))
            except (OverflowError, ValueError) as exc:
                raise ParseError(f"bad time_until_update {item.get('time_until_update')!r}") from exc
        out.append(
            {
                "series": "altme.fng",
                "asset": "market:crypto",
                "event_time": iso_event(event),
                "reference_period": event.date().isoformat(),
                "published_time": None,
                "value": item.get("value"),
                "extra": extra,
            }
        )
    return out


_TREASURY_SECURITY_SLUGS: dict[str, tuple[str, str]] = {
    "Treasury Bills": ("ust.avg_rate.bills", "UST:Bills"),
    "Treasury Notes": ("ust.avg_rate.notes", "UST:Notes"),
    "Treasury Bonds": ("ust.avg_rate.bonds", "UST:Bonds"),
    "Treasury Inflation-Protected Securities (TIPS)": ("ust.avg_rate.tips", "UST:TIPS"),
    "Total Interest-bearing Debt": ("ust.avg_rate.total_interest_bearing", "UST:Total"),
}


def parse_treasury_avg_rates(body: bytes, received_at: datetime) -> list[dict[str, Any]]:
    """Parse U.S. Treasury Fiscal Data average interest rates JSON into observation dicts.

    Provider documentation (public domain open data):
    https://fiscaldata.treasury.gov/api-documentation/
    """
    del received_at
    doc = _load_json(body)
    if not isinstance(doc, dict) or not isinstance(doc.get("data"), list):
        raise ParseError("no data list")
    out: list[dict[str, Any]] = []
    for item in doc["data"]:
        if not isinstance(item, dict):
            raise ParseError("data item is not an object")
        desc = item.get("security_desc")
        mapped = _TREASURY_SECURITY_SLUGS.get(str(desc))
        if mapped is None:
            continue
        series_id, asset = mapped
        record_date = _date_to_utc(item.get("record_date"))
        ref_period = f"{record_date.year:04d}-{record_date.month:02d}"
        out.append(
            {
                "series": series_id,
                "asset": asset,
                "event_time": iso_event(record_date),
                "reference_period": ref_period,
                "published_time": None,
                "value": item.get("avg_interest_rate_amt"),
                "extra": {
                    "security_desc": desc,
                    "security_type_desc": item.get("security_type_desc"),
                },
            }
        )
    return out


def make_json_records_parser(series_list: tuple[Series, ...], options: Mapping[str, Any]) -> Parser:
    """Build a declarative JSON parser from TOML ``parser_options`` and declared ``series``.

    Options:
      - ``data_path``: optional dotted path to the list (or single dict) of records (default ``"data"``).
      - ``event_time_field``: dotted path to the event timestamp inside each record (required).
      - ``event_time_format``: ``"iso"`` (default, timezone-aware ISO-8601), ``"unix"``, or ``"date"``
        (``YYYY-MM-DD`` mapped to ``00:00:00Z`` UTC).
      - ``published_time_field``: optional dotted path to a timezone-aware ISO publication timestamp.
      - ``reference_period_field``: optional dotted path to a reference period string (e.g. ``"2026-Q3"``).
      - ``extra_fields``: optional list of field names copied into ``extra``.
    """
    data_path = str(options.get("data_path", "data"))
    event_field = options.get("event_time_field")
    if not isinstance(event_field, str) or not event_field:
        raise ValueError("json_records parser requires parser_options.event_time_field")
    time_fmt = str(options.get("event_time_format", "iso"))
    if time_fmt not in ("iso", "unix", "date"):
        raise ValueError(f"unsupported event_time_format: {time_fmt!r}")
    pub_field = options.get("published_time_field")
    if pub_field is not None and (not isinstance(pub_field, str) or not pub_field):
        raise ValueError("parser_options.published_time_field must be a non-empty string")
    ref_field = options.get("reference_period_field")
    if ref_field is not None and (not isinstance(ref_field, str) or not ref_field):
        raise ValueError("parser_options.reference_period_field must be a non-empty string")
    raw_extra = options.get("extra_fields")
    if raw_extra is None:
        extra_fields: list[str] = []
    elif isinstance(raw_extra, list) and all(isinstance(k, str) and k for k in raw_extra):
        extra_fields = list(raw_extra)
    else:
        raise ValueError("parser_options.extra_fields must be a list of non-empty field names")

    def _parse_time(raw: Any) -> datetime:
        if time_fmt == "unix":
            return _ts(raw)
        if time_fmt == "date":
            return _date_to_utc(raw)
        return _iso_time(raw)

    def _parse(body: bytes, received_at: datetime) -> list[dict[str, Any]]:
        del received_at
        doc = _load_json(body)
        container = _dig(doc, data_path) if data_path else doc
        if isinstance(container, dict):
            records: list[Any] = [container]
        elif isinstance(container, list):
            records = container
        else:
            raise ParseError(f"expected list or object at {data_path!r}")
        out: list[dict[str, Any]] = []
        for item in records:
            if not isinstance(item, dict):
                raise ParseError("record is not an object")
            event = _parse_time(_dig(item, event_field))
            pub_raw = _dig(item, pub_field) if pub_field else None
            published = iso_event(_iso_time(pub_raw)) if pub_raw is not None else None
            ref_period = _dig(item, ref_field) if ref_field else None
            extra = {k: _dig(item, k) for k in extra_fields if _dig(item, k) is not None}
            for s in series_list:
                val_path = s.field or s.series
                out.append(
                    {
                        "series": s.series,
                        "asset": s.asset,
                        "event_time": iso_event(event),
                        "reference_period": str(ref_period) if ref_period is not None else None,
                        "published_time": published,
                        "value": _dig(item, val_path),
                        "extra": dict(extra),
                    }
                )
        return out

    return _parse


def treasury_next_page(body: bytes, current_url: str) -> tuple[str | None, dict[str, Any] | None]:
    """Extract next-page HTTPS URL and coverage metadata from a Treasury Fiscal Data response.

    Enforces same-origin, same-path HTTPS navigation without credentials so response links
    cannot redirect collection to a different host or endpoint.
    """
    doc = _load_json(body)
    if not isinstance(doc, dict):
        return None, None
    meta_raw = doc.get("meta")
    meta_info: dict[str, Any] | None = None
    if isinstance(meta_raw, Mapping):
        meta_info = {}
        for src_key, dst_key in (
            ("total-pages", "total_pages"),
            ("total-count", "total_count"),
            ("count", "page_count"),
        ):
            val = meta_raw.get(src_key)
            if isinstance(val, int) and not isinstance(val, bool) and val >= 0:
                meta_info[dst_key] = val
    links_raw = doc.get("links")
    if not isinstance(links_raw, Mapping):
        return None, meta_info
    nxt = links_raw.get("next")
    if nxt is None or nxt == "":
        return None, meta_info
    if not isinstance(nxt, str):
        raise ParseError("invalid links.next in paginated response")
    u_cur = urllib.parse.urlsplit(current_url)
    if nxt.startswith("https://"):
        u_nxt = urllib.parse.urlsplit(nxt)
        if (
            u_nxt.scheme.lower() != "https"
            or u_nxt.username
            or u_nxt.password
            or u_nxt.fragment
            or u_nxt.netloc.lower() != u_cur.netloc.lower()
            or u_nxt.path != u_cur.path
        ):
            raise ParseError("links.next must stay on the same HTTPS origin and path")
        return nxt, meta_info
    if nxt.startswith("?") or nxt.startswith("&"):
        base_qs = urllib.parse.parse_qs(u_cur.query, keep_blank_values=True)
        nxt_qs = urllib.parse.parse_qs(nxt.lstrip("?&"), keep_blank_values=True)
        base_qs.update(nxt_qs)
        new_query = urllib.parse.urlencode(base_qs, doseq=True, safe="[]")
        return urllib.parse.urlunsplit((u_cur.scheme, u_cur.netloc, u_cur.path, new_query, "")), meta_info
    if nxt.startswith("/") and not nxt.startswith("//"):
        u_nxt = urllib.parse.urlsplit(nxt)
        if u_nxt.scheme or u_nxt.netloc or u_nxt.fragment or u_nxt.path != u_cur.path:
            raise ParseError("links.next path must match the configured endpoint path")
        return urllib.parse.urlunsplit((u_cur.scheme, u_cur.netloc, u_nxt.path, u_nxt.query, "")), meta_info
    raise ParseError(f"unsupported links.next URL: {nxt!r}")


BUILTIN_PARSERS: dict[str, Parser] = {
    "altme_fng": parse_altme_fng,
    "treasury_avg_rates": parse_treasury_avg_rates,
}

BUILTIN_PAGINATORS: dict[str, NextPage] = {
    "treasury": treasury_next_page,
}


def resolve_parser(
    parser_ref: str,
    series_list: tuple[Series, ...],
    parser_options: Mapping[str, Any] | None = None,
) -> Parser:
    """Resolve a parser name (built-in or ``module:callable``) into a ``Parser`` function."""
    if parser_ref == "json_records":
        return make_json_records_parser(series_list, parser_options or {})
    if parser_ref in BUILTIN_PARSERS:
        return BUILTIN_PARSERS[parser_ref]
    if ":" not in parser_ref:
        raise ValueError(f"unknown parser {parser_ref!r}; use a built-in name or 'module:function'")
    mod_name, attr_name = parser_ref.split(":", 1)
    mod = importlib.import_module(mod_name)
    fn = getattr(mod, attr_name)
    if not callable(fn):
        raise TypeError(f"parser {parser_ref!r} is not callable")
    return fn  # type: ignore[no-any-return]


# --- TOML configuration loader ---------------------------------------------------------------


def load_config(path: Path) -> Config:
    """Load a ``Config`` (dataset metadata, Worker settings, quality rules, and sources) from TOML."""
    raw = tomllib.loads(Path(path).read_text(encoding="utf-8"))
    raw_dataset = raw.get("dataset", DATASET)
    if not isinstance(raw_dataset, str) or not raw_dataset.strip():
        raise ValueError("dataset must be a non-empty string")
    dataset = raw_dataset
    worker_raw = raw.get("worker") or {}
    if not isinstance(worker_raw, Mapping):
        raise ValueError("[worker] must be a table")
    worker_origins = {}
    for field_name in ("allowed_origins", "oidc_request_origins"):
        values = worker_raw.get(field_name, [])
        if not isinstance(values, list) or not all(isinstance(value, str) for value in values):
            raise ValueError(f"worker.{field_name} must be a list of https:// origin strings")
        worker_origins[field_name] = tuple(values)
    worker = WorkerConfig(
        url=worker_raw.get("url"),
        audience=str(worker_raw.get("audience", "vintagelog")),
        repository=worker_raw.get("repository"),
        **worker_origins,
    )
    quality_raw = raw.get("quality") or {}
    if not isinstance(quality_raw, Mapping):
        raise ValueError("[quality] must be a table")
    raw_sched = quality_raw.get("schedule_minutes", ())
    if isinstance(raw_sched, (str, bytes)) or not isinstance(raw_sched, Iterable):
        raise ValueError("quality.schedule_minutes must be a list of integers in 0..1439")
    sched_list: list[int] = []
    for m in raw_sched:
        if isinstance(m, bool) or not isinstance(m, int) or not (0 <= m < 1440):
            raise ValueError(f"quality.schedule_minutes entries must be integers in 0..1439, got {m!r}")
        sched_list.append(m)
    sched = tuple(sched_list)
    default_stale_h = _check_finite_number(
        quality_raw.get("default_stale_after_hours", 48.0),
        label="quality.default_stale_after_hours",
    )
    if default_stale_h < 0:
        raise ValueError("quality.default_stale_after_hours must be finite and non-negative")

    registry = Registry()
    for src_raw in raw.get("sources") or ():
        src_id = src_raw["id"]
        series_items = tuple(
            Series(
                series=str(s["id"]),
                asset=str(s["asset"]),
                unit=str(s["unit"]),
                unit_norm=str(s.get("unit_norm", s["unit"])),
                scale=_check_finite_number(s.get("scale", 1.0), label=f"Series {s['id']!r}: scale"),
                lo=(
                    None
                    if s.get("lo") is None
                    else _check_finite_number(s["lo"], label=f"Series {s['id']!r}: lo")
                ),
                hi=(
                    None
                    if s.get("hi") is None
                    else _check_finite_number(s["hi"], label=f"Series {s['id']!r}: hi")
                ),
                cadence=s.get("cadence"),
                field=s.get("field"),
            )
            for s in src_raw.get("series") or ()
        )
        parser_ref = str(src_raw["parser"])
        parser = resolve_parser(
            parser_ref,
            series_items,
            src_raw.get("parser_options"),
        )
        headers_raw = src_raw.get("headers") or {}
        headers_tuple = tuple(sorted((str(k), str(v)) for k, v in headers_raw.items()))
        stale_h = _check_finite_number(
            src_raw.get("stale_after_hours", 36.0),
            label=f"Source {src_id!r}: stale_after_hours",
        )
        assumed_lag_raw = src_raw.get("assumed_lag_hours")
        assumed_lag_h = (
            None
            if assumed_lag_raw is None
            else _check_finite_number(assumed_lag_raw, label=f"Source {src_id!r}: assumed_lag_hours")
        )
        source_stale_h = _check_finite_number(
            src_raw.get("source_stale_after_hours", default_stale_h),
            label=f"Source {src_id!r}: source_stale_after_hours",
        )
        for field_name, val in (
            ("stale_after_hours", stale_h),
            ("assumed_lag_hours", assumed_lag_h),
            ("source_stale_after_hours", source_stale_h),
        ):
            if val is not None and val < 0:
                raise ValueError(f"Source {src_id!r}: {field_name} must be finite and non-negative")
        max_pages = src_raw.get("max_pages", 1)
        backfill_max_pages = src_raw.get("backfill_max_pages")
        pagination_ref = src_raw.get("pagination")
        next_page: NextPage | None = None
        if pagination_ref is None:
            if parser_ref == "treasury_avg_rates":
                next_page = treasury_next_page
        elif str(pagination_ref) == "none":
            next_page = None
        elif str(pagination_ref) in BUILTIN_PAGINATORS:
            next_page = BUILTIN_PAGINATORS[str(pagination_ref)]
        else:
            raise ValueError(f"Source {src_id!r}: unknown pagination {pagination_ref!r}")
        source = Source(
            id=str(src_id),
            provider=str(src_raw["provider"]),
            url=str(src_raw["url"]),
            backfill_url=src_raw.get("backfill_url"),
            terms_url=str(src_raw["terms_url"]),
            attribution=str(src_raw["attribution"]),
            cadence=str(src_raw.get("cadence", "snapshot")),
            stale_after=timedelta(hours=stale_h),
            assumed_lag=None if assumed_lag_h is None else timedelta(hours=assumed_lag_h),
            source_stale_after=timedelta(hours=source_stale_h),
            calendar=_calendar(src_raw.get("calendar")),
            series=series_items,
            parse=parser,
            headers=headers_tuple,
            max_pages=max_pages,
            backfill_max_pages=backfill_max_pages,
            next_page=next_page,
        )
        registry.register(source)

    return Config(
        registry=registry,
        dataset=dataset,
        worker=worker,
        schedule_minutes=sched,
        default_stale_after_h=default_stale_h,
    )


# --- Validation ------------------------------------------------------------------------------


def validate(
    spec: Source,
    series: Series,
    obs: Mapping[str, Any],
    received_at: datetime,
    server_date: datetime | None,
    *,
    check_stale: bool,
) -> tuple[float | None, list[str], list[str]]:
    """Validate one parsed observation and return ``(value_norm, failures, warnings)``.

    Rows with failures remain stored for auditability, with ``value_norm = None``, and are
    excluded from point-in-time queries by default. ``check_stale`` should be True only for the
    newest valid event of a live (non-backfill) response.
    """
    fails: list[str] = []
    warns: list[str] = []
    v = _num(obs.get("value"))
    if v is None:
        fails.append("missing_or_not_numeric")
    elif (series.lo is not None and v < series.lo) or (series.hi is not None and v > series.hi):
        lo_s = "-inf" if series.lo is None else f"{series.lo:g}"
        hi_s = "inf" if series.hi is None else f"{series.hi:g}"
        fails.append(f"out_of_range[{lo_s},{hi_s}]")
    event = _iso_time(obs["event_time"]).astimezone(UTC)
    received_utc = received_at.astimezone(UTC)
    if event > received_utc + timedelta(minutes=5):
        fails.append("event_in_future")
    elif check_stale and received_utc - event > spec.stale_after:
        warns.append("stale")
    pub_raw = obs.get("published_time")
    if pub_raw is not None:
        pub = _iso_time(pub_raw).astimezone(UTC)
        if pub < event:
            warns.append("published_before_event")
        if pub > received_utc:
            warns.append("published_after_received")
    if server_date is not None and abs((received_utc - server_date.astimezone(UTC)).total_seconds()) > 120:
        warns.append("clock_skew")
    norm: float | None = None
    if v is not None and not fails:
        scaled = v * series.scale
        if not math.isfinite(scaled):
            fails.append("non_finite_normalized_value")
        else:
            norm = scaled
    return norm, fails, warns
