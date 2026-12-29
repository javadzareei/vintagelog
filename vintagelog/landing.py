"""OIDC hand-off from the optional Cloudflare Worker: pull stored runs and replay responses.

The Worker fetches configured endpoints on its own schedule and keeps each raw response with its
receive timestamp, server ``Date`` header, and attempt log in Cloudflare KV. A GitHub Actions job
authenticates with a short-lived GitHub OIDC token (``permissions: id-token: write``) using a
configured audience and repository, pulls runs newer than the last stored run id, and replays
each response through the exact same parsing and validation pipeline as direct fetches.
"""

from __future__ import annotations

import base64
import binascii
import ipaddress
import json
import math
import os
import re
import urllib.parse
from collections.abc import Callable, Collection, Mapping
from datetime import UTC, datetime
from typing import Any

from vintagelog._time import millisecond_clock_ceiling, parse_utc
from vintagelog.http import MAX_BYTES, Attempt, FetchResult, fetch
from vintagelog.store import sha256_bytes

DEFAULT_AUDIENCE = "vintagelog"
TRIGGER = "cloudflare-cron"
RUN_ID = re.compile(r"^\d{8}T\d{6}Z(?:-(?:\d{6}-)?[0-9a-f]{4,32})?$")
MAX_PAGES = 100
MAX_CONTINUATION_LENGTH = 4096
#: KV key names are at most 512 bytes; a longer string in a reply is cut to this length.
MAX_KEY_LENGTH = 512
WIRE_BUDGET_BYTES = MAX_BYTES

Get = Callable[..., FetchResult]


class LandingError(Exception):
    """Raised when OIDC token acquisition, Worker URL validation, or run pulling fails."""


class PullLimitError(LandingError):
    """A capped pull with the validated run prefix available to the collector."""

    def __init__(self, message: str, runs: list[dict[str, Any]], version: str | None) -> None:
        super().__init__(message)
        self.runs = runs
        self.version = version


def parse_run_id_utc(run_id: str) -> datetime:
    """Extract the UTC timestamp prefix from a valid ``RUN_ID`` string."""
    if not isinstance(run_id, str) or not RUN_ID.match(run_id):
        raise ValueError(f"invalid run id: {run_id!r}")
    return datetime.strptime(run_id[:16], "%Y%m%dT%H%M%SZ").replace(tzinfo=UTC)


def _split_plain_https(url: str, error_message: str) -> tuple[urllib.parse.SplitResult, str]:
    try:
        u = urllib.parse.urlsplit(url)
    except ValueError as exc:
        raise LandingError(error_message) from exc
    if u.scheme.lower() != "https" or not u.hostname or "@" in u.netloc or u.fragment:
        raise LandingError(error_message)
    try:
        port = u.port
    except ValueError as exc:
        raise LandingError(error_message) from exc
    if port is not None:
        raise LandingError(error_message)
    host = u.hostname.lower()
    if ":" in host:
        if "%" in host or not (u.netloc.startswith("[") and u.netloc.endswith("]")):
            raise LandingError(error_message)
        try:
            addr = ipaddress.IPv6Address(host)
        except ValueError as exc:
            raise LandingError(error_message) from exc
        return u, f"https://[{addr.compressed}]"
    if any(ch in u.netloc for ch in (":", "[", "]")):
        raise LandingError(error_message)
    return u, f"https://{host}"


def normalize_https_origin(url: str) -> str:
    """Validate and return a normalized ``https://host`` origin (no path, port, query, or userinfo)."""
    if not isinstance(url, str) or not url.strip():
        raise LandingError("URL must be a non-empty https string")
    msg = "the URL must be a plain https origin without credentials, port, path, or query"
    u, origin = _split_plain_https(url.strip(), msg)
    if u.query or u.path not in ("", "/"):
        raise LandingError(msg)
    return origin


def validate_oidc_request_url(
    url: str,
    *,
    allowed_origins: Collection[str] | None = None,
) -> str:
    """Require a plain HTTPS GitHub OIDC request URL on an allowed origin."""
    if not isinstance(url, str) or not url.strip():
        raise LandingError("GitHub OIDC token request URL must be non-empty")
    cleaned = url.strip()
    _, origin = _split_plain_https(cleaned, "GitHub OIDC token request URL must be a plain https URL")
    if not allowed_origins:
        raise LandingError("GitHub OIDC token requests require an origin allowlist")
    if origin not in {normalize_https_origin(o) for o in allowed_origins}:
        raise LandingError(f"GitHub OIDC token request origin {origin!r} is not in allowed origins")
    return cleaned


def _call_get(
    get: Get,
    url: str,
    *,
    headers: dict[str, str],
    attempts: int = 3,
) -> FetchResult:
    if get is fetch:
        return fetch(
            url,
            headers=headers,
            attempts=attempts,
            max_bytes=WIRE_BUDGET_BYTES,
            allow_redirects=False,
        )
    return get(url, headers=headers, attempts=attempts)


def github_oidc_token(
    audience: str = DEFAULT_AUDIENCE,
    *,
    repository: str | None = None,
    allowed_token_origins: Collection[str] | None = None,
    environ: Mapping[str, str] = os.environ,
    get: Get = fetch,
) -> str:
    """Request a GitHub Actions OIDC JWT for ``audience``.

    When ``repository`` is provided, ``GITHUB_REPOSITORY`` is required in ``environ`` and must
    match ``repository`` before requesting a token. Validates ``ACTIONS_ID_TOKEN_REQUEST_URL``
    (plain HTTPS, no credentials, required origin allowlist) and disables redirects so the
    request credential never leaves its intended origin.
    """
    if repository:
        actual_repo = (environ.get("GITHUB_REPOSITORY") or "").strip()
        if not actual_repo:
            raise LandingError(
                f"configured repository {repository!r} requires GITHUB_REPOSITORY in environment"
            )
        if actual_repo != repository:
            raise LandingError(
                f"configured repository {repository!r} does not match GITHUB_REPOSITORY {actual_repo!r}"
            )
    origins = oidc_request_origins(allowed_token_origins, environ)
    raw_url = environ.get("ACTIONS_ID_TOKEN_REQUEST_URL")
    request_token = environ.get("ACTIONS_ID_TOKEN_REQUEST_TOKEN")
    if not raw_url or not request_token:
        raise LandingError("no GitHub OIDC token here (the job needs permissions: id-token: write)")
    url = validate_oidc_request_url(raw_url, allowed_origins=origins)
    sep = "&" if "?" in url else "?"
    res = _call_get(
        get,
        f"{url}{sep}audience={urllib.parse.quote(audience)}",
        headers={"Authorization": f"bearer {request_token}"},
        attempts=3,
    )
    if not res.ok or res.body is None:
        raise LandingError(f"GitHub OIDC token: {res.error}")
    try:
        value = json.loads(res.body)["value"]
    except (ValueError, KeyError, TypeError) as exc:
        raise LandingError("GitHub OIDC token: unexpected reply") from exc
    if not isinstance(value, str) or value.count(".") != 2:
        raise LandingError("GitHub OIDC token: unexpected reply")
    return value


def oidc_request_origins(
    configured: Collection[str] | None, environ: Mapping[str, str]
) -> tuple[str, ...]:
    """Resolve the configured or environment OIDC request origin allowlist."""
    if configured is not None:
        origins = tuple(configured)
    else:
        raw = environ.get("VINTAGELOG_OIDC_REQUEST_ORIGINS", "")
        origins = tuple(origin.strip() for origin in raw.split(",") if origin.strip())
    if not origins:
        raise LandingError(
            "GitHub OIDC token requests require worker.oidc_request_origins "
            "or VINTAGELOG_OIDC_REQUEST_ORIGINS"
        )
    return tuple(normalize_https_origin(origin) for origin in origins)


def worker_base(url: str, *, allowed_origins: Collection[str] | None = None) -> str:
    """Validate and normalize a Worker base URL (plain HTTPS, required origin allowlist)."""
    try:
        base = normalize_https_origin(url)
    except LandingError as exc:
        raise LandingError("the Worker address must be a plain https URL") from exc
    if not allowed_origins:
        raise LandingError("the Worker requires a nonempty worker.allowed_origins allowlist")
    if base not in {normalize_https_origin(o) for o in allowed_origins}:
        raise LandingError(f"the Worker origin {base!r} is not in configured allowed_origins")
    return base


def pull(
    worker_url: str,
    token: str,
    after: str | None,
    *,
    get: Get = fetch,
    allowed_origins: Collection[str] | None = None,
    unsupported_out: list[dict[str, Any]] | None = None,
    unreadable_out: list[str] | None = None,
    invalid_keys_out: list[str] | None = None,
) -> tuple[list[dict[str, Any]], str | None]:
    """Pull Worker runs with ``run_id > after``, ordered oldest-first, plus Worker version.

    Requires ``allowed_origins``, rejects unexpected cursor values, enforces the
    shared ``WIRE_BUDGET_BYTES`` limit, disables redirects, and records any ``unsupported``
    oversized runs, ``unreadable_runs`` and ``invalid_keys`` (KV keys under ``run/`` that are not
    run ids) reported by the Worker. A response-cap error exposes the validated prefix
    via ``PullLimitError`` without changing the successful return contract.
    """
    base = worker_base(worker_url, allowed_origins=allowed_origins)
    if not isinstance(token, str) or not token.strip():
        raise LandingError("worker: missing OIDC token")
    cursor: str | None = after or None
    if cursor is not None and not RUN_ID.match(cursor):
        raise LandingError(f"worker: invalid cursor run id {cursor!r}")

    runs: list[dict[str, Any]] = []
    version: str | None = None
    continuation: str | None = None
    states = {(cursor, continuation)}
    for _ in range(MAX_PAGES):
        params = {k: v for k, v in (("after", cursor), ("continuation", continuation)) if v is not None}
        query = f"?{urllib.parse.urlencode(params)}" if params else ""
        res = _call_get(get, f"{base}/runs{query}", headers={"Authorization": f"Bearer {token}"}, attempts=3)
        if not res.ok or res.body is None:
            raise LandingError(f"worker: {res.error}")
        if len(res.body) > WIRE_BUDGET_BYTES:
            raise LandingError(
                f"worker: response exceeds wire-byte budget ({len(res.body)} > {WIRE_BUDGET_BYTES})"
            )
        try:
            doc = json.loads(res.body)
            if not isinstance(doc, dict) or not isinstance(doc.get("runs"), list):
                raise ValueError("missing runs list")
            batch = list(doc["runs"])
            more = bool(doc.get("more"))
            raw_ver = doc.get("worker")
            if raw_ver is not None and not isinstance(raw_ver, str):
                raise ValueError("invalid worker version")
            version = raw_ver
            raw_unsup = doc.get("unsupported")
            if raw_unsup is None:
                page_unsupported: list[Any] = []
            elif isinstance(raw_unsup, list):
                page_unsupported = list(raw_unsup)
            else:
                raise ValueError("invalid unsupported list")
            raw_unread = doc.get("unreadable_runs")
            if raw_unread is None:
                page_unreadable: list[Any] = []
            elif isinstance(raw_unread, list):
                page_unreadable = list(raw_unread)
            else:
                raise ValueError("invalid unreadable_runs list")
            raw_invalid = doc.get("invalid_keys")
            if raw_invalid is None:
                page_invalid: list[str] = []
            elif isinstance(raw_invalid, list) and all(isinstance(k, str) for k in raw_invalid):
                page_invalid = [k[:MAX_KEY_LENGTH] for k in raw_invalid]
            else:
                raise ValueError("invalid invalid_keys list")
        except (ValueError, KeyError, TypeError) as exc:
            raise LandingError("worker: unexpected reply") from exc

        for rec in batch:
            if (
                not isinstance(rec, dict)
                or not isinstance(rec.get("run_id"), str)
                or not RUN_ID.match(rec["run_id"])
            ):
                raise LandingError("worker: a run without a valid run id")
            if cursor is not None and rec["run_id"] <= cursor:
                raise LandingError("worker: returned run id does not advance past cursor")

        for u in page_unsupported:
            if (
                not isinstance(u, dict)
                or not isinstance(u.get("run_id"), str)
                or not RUN_ID.match(u["run_id"])
            ):
                raise LandingError("worker: invalid unsupported run descriptor")
            if cursor is not None and u["run_id"] <= cursor:
                raise LandingError("worker: unsupported run id does not advance past cursor")
            if unsupported_out is not None:
                unsupported_out.append(dict(u))

        for rid in page_unreadable:
            if not isinstance(rid, str) or not RUN_ID.match(rid):
                raise LandingError("worker: invalid unreadable run id")
            if unreadable_out is not None:
                unreadable_out.append(rid)

        if invalid_keys_out is not None:
            invalid_keys_out.extend(page_invalid)

        runs.extend(batch)
        raw_next = doc.get("next_cursor")
        if raw_next is not None and (not isinstance(raw_next, str) or not RUN_ID.fullmatch(raw_next)):
            raise LandingError("worker: invalid next_cursor in reply")
        next_continuation = doc.get("continuation")
        if next_continuation is not None and (
            not isinstance(next_continuation, str)
            or not 0 < len(next_continuation) <= MAX_CONTINUATION_LENGTH
            or not next_continuation.isascii()
            or not next_continuation.isprintable()
        ):
            raise LandingError("worker: invalid continuation in reply")
        if not more:
            break

        seen_ids = [rec["run_id"] for rec in batch] + [u["run_id"] for u in page_unsupported]
        next_cursor = raw_next if raw_next is not None else max(seen_ids, default=cursor)
        if cursor is not None and (next_cursor is None or next_cursor < cursor):
            raise LandingError("worker: pagination cursor moved backward")
        state = (next_cursor, next_continuation)
        if state in states:
            raise LandingError("worker: pagination cursor did not advance")
        states.add(state)
        cursor, continuation = state
    else:
        raise PullLimitError(
            f"worker: exceeded maximum pull pages ({MAX_PAGES}); "
            "pull more often, use a slower Worker cron, or reduce KEEP_S (retention)",
            sorted(runs, key=lambda r: r["run_id"]),
            version,
        )

    runs.sort(key=lambda r: r["run_id"])
    return runs, version


def _parse_iso_boundary(value: Any, field_name: str) -> tuple[datetime | None, str | None]:
    if value is None or value == "":
        return None, None
    if not isinstance(value, str):
        return None, f"worker: invalid {field_name}"
    try:
        if field_name == "received_at":
            return millisecond_clock_ceiling(value), None
        return parse_utc(value), None
    except ValueError:
        return None, f"worker: invalid {field_name}"


def replay(src: Mapping[str, Any]) -> FetchResult:
    """Convert one Worker source record into a ``FetchResult``, validating fields and body SHA-256."""
    if not isinstance(src, Mapping):
        return FetchResult(url="", error="worker: source record is not an object")

    raw_url = src.get("url")
    url_str = raw_url if isinstance(raw_url, str) else ""
    raw_status = src.get("http_status")
    status = raw_status if (isinstance(raw_status, int) and not isinstance(raw_status, bool)) else None
    raw_error = src.get("error")
    err_str = (
        raw_error
        if isinstance(raw_error, str)
        else (None if raw_error is None else "worker: invalid error field")
    )
    raw_ct = src.get("content_type")
    ct_str = raw_ct if isinstance(raw_ct, str) else None

    rx_dt, rx_err = _parse_iso_boundary(src.get("received_at"), "received_at")
    sd_dt, sd_err = _parse_iso_boundary(src.get("server_date"), "server_date")

    attempts_list: list[Attempt] = []
    attempts_err: str | None = None
    raw_attempts = src.get("attempts")
    if raw_attempts is not None:
        if not isinstance(raw_attempts, list):
            attempts_err = "worker: invalid attempts list"
        else:
            for item in raw_attempts:
                if not isinstance(item, Mapping):
                    attempts_err = "worker: invalid attempt entry"
                    break
                a_status = item.get("status")
                if a_status is not None and (not isinstance(a_status, int) or isinstance(a_status, bool)):
                    attempts_err = "worker: invalid attempt status"
                    break
                try:
                    w = float(item.get("waited_s") or 0)
                    if not math.isfinite(w):
                        raise ValueError("non-finite waited_s")
                except (TypeError, ValueError):
                    attempts_err = "worker: invalid attempt waited_s"
                    break
                a_err = item.get("error")
                attempts_list.append(
                    Attempt(
                        at=str(item.get("at", "")),
                        status=a_status,
                        error=a_err if isinstance(a_err, str) or a_err is None else str(a_err),
                        waited_s=w,
                    )
                )

    res = FetchResult(
        url=url_str,
        status=status,
        error=err_str,
        received_at=rx_dt,
        server_date=sd_dt,
        content_type=ct_str,
        attempts=attempts_list,
    )

    boundary_err = (
        ("worker: invalid source URL" if not url_str.startswith("https://") else None)
        or ("worker: invalid http_status" if raw_status is not None and status is None else None)
        or rx_err
        or sd_err
        or attempts_err
    )
    if boundary_err is not None:
        res.error = boundary_err
        res.body = None
        return res

    if res.status == 200 and res.error is None:
        b64_raw = src.get("body_b64")
        if not isinstance(b64_raw, str):
            body: bytes | None = None
        else:
            try:
                body = base64.b64decode(b64_raw, validate=True)
            except (binascii.Error, ValueError):
                body = None
        if body is None or sha256_bytes(body) != src.get("body_sha256") or res.received_at is None:
            res.error = "worker: body missing or SHA-256 mismatch"
        else:
            res.body = body
    elif res.error is None:
        res.error = f"HTTP {res.status}" if res.status is not None else "worker: no HTTP response"
    return res
