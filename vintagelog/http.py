"""Bounded HTTPS GET helper with exponential backoff and Retry-After support (stdlib only).

Extra request headers (such as an Authorization header for the Worker hand-off) are sent on the
wire but never recorded in attempt logs. Retried: transport/network errors (including
``http.client.HTTPException``), timeouts, 429, and 5xx responses. Never retried: any other HTTP
status, in particular 403 and 451 (access refusals and geographic blocks are recorded, never
worked around). Every attempt is recorded for the run log.
"""

from __future__ import annotations

import http.client
import random
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any

from vintagelog import __version__
from vintagelog._time import iso_utc

USER_AGENT = f"vintagelog/{__version__} (point-in-time data collector)"
MAX_BYTES = 8 * 1024 * 1024
MAX_WAIT_S = 60.0
RETRY_STATUS = frozenset({429, 500, 502, 503, 504})
TERMINAL_REFUSAL_STATUS = frozenset({403, 451})


@dataclass
class Attempt:
    """Single HTTP attempt recorded for diagnostics and run logs."""

    at: str
    status: int | None
    error: str | None
    waited_s: float


@dataclass
class FetchResult:
    """Outcome of an HTTPS GET call across all retry attempts."""

    url: str
    status: int | None = None
    body: bytes | None = None
    received_at: datetime | None = None
    server_date: datetime | None = None
    content_type: str | None = None
    attempts: list[Attempt] = field(default_factory=list)
    error: str | None = None

    @property
    def ok(self) -> bool:
        """Return True when the request succeeded with HTTP 200 and a non-null body."""
        return self.status == 200 and self.body is not None and self.error is None


def utcnow() -> datetime:
    """Return the current timezone-aware UTC datetime."""
    return datetime.now(UTC)


def iso(t: datetime | None) -> str | None:
    """Format a timezone-aware datetime as a UTC ISO-8601 string with microsecond precision."""
    return iso_utc(t, timespec="microseconds")


def _retry_after(value: str | None, now: Callable[[], datetime]) -> float | None:
    if not value:
        return None
    try:
        return max(0.0, float(value))
    except ValueError:
        pass
    try:
        dt = parsedate_to_datetime(value)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        return max(0.0, (dt - now()).total_seconds())
    except (TypeError, ValueError):
        return None


def _server_date(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        d = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    return d if d.tzinfo else d.replace(tzinfo=UTC)


Opener = Callable[[urllib.request.Request, float], Any]


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Refuse all HTTP redirects (used for credentialed calls)."""

    def redirect_request(
        self,
        req: urllib.request.Request,
        fp: Any,
        code: int,
        msg: str,
        headers: Any,
        newurl: str,
    ) -> urllib.request.Request | None:
        del req, fp, code, msg, headers, newurl
        return None


class _HttpsOnlyRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Allow HTTPS redirects only and strip Authorization across origin changes."""

    def redirect_request(
        self,
        req: urllib.request.Request,
        fp: Any,
        code: int,
        msg: str,
        headers: Any,
        newurl: str,
    ) -> urllib.request.Request | None:
        target = urllib.parse.urljoin(req.full_url, newurl)
        u_target = urllib.parse.urlsplit(target)
        if u_target.scheme.lower() != "https" or not u_target.hostname:
            return None
        if u_target.username or u_target.password:
            return None
        redirected = super().redirect_request(req, fp, code, msg, headers, newurl)
        if redirected is not None:
            u_orig = urllib.parse.urlsplit(req.full_url)
            u_new = urllib.parse.urlsplit(redirected.full_url)
            if (u_orig.scheme.lower(), u_orig.netloc.lower()) != (u_new.scheme.lower(), u_new.netloc.lower()):
                redirected.remove_header("Authorization")
        return redirected


_NO_REDIRECT_OPENER = urllib.request.build_opener(_NoRedirectHandler())
_HTTPS_REDIRECT_OPENER = urllib.request.build_opener(_HttpsOnlyRedirectHandler())


def _default_open(req: urllib.request.Request, timeout: float) -> Any:
    # Only https:// URLs validated by fetch() are opened.
    return _HTTPS_REDIRECT_OPENER.open(req, timeout=timeout)


def _no_redirect_open(req: urllib.request.Request, timeout: float) -> Any:
    return _NO_REDIRECT_OPENER.open(req, timeout=timeout)


def fetch(
    url: str,
    *,
    headers: Mapping[str, str] | None = None,
    user_agent: str = USER_AGENT,
    timeout: float = 20.0,
    attempts: int = 5,
    base_delay: float = 3.0,
    max_bytes: int = MAX_BYTES,
    allow_redirects: bool | None = None,
    sleep: Callable[[float], None] = time.sleep,
    opener: Opener = _default_open,
    now: Callable[[], datetime] = utcnow,
) -> FetchResult:
    """Perform an HTTPS GET with bounded retries and return a ``FetchResult``.

    Raises ``ValueError`` if ``url`` does not use ``https://`` (case-insensitive) or has no host,
    or if ``attempts`` is not a positive integer. Credentialed calls (requests carrying an
    ``Authorization`` header or ``allow_redirects=False``) refuse all HTTP redirects so tokens
    never cross origins. All network and HTTP transport errors (including
    ``http.client.HTTPException`` and body-read failures after HTTP 200) are caught, retried up to
    ``attempts`` times, and returned as a failed ``FetchResult`` so one failing source never aborts
    a collection run. HTTP 403 and 451 are never retried.
    """
    u = urllib.parse.urlsplit(url) if isinstance(url, str) else None
    if u is None or u.scheme.lower() != "https" or not u.hostname:
        raise ValueError(f"only https URLs are fetched: {url}")
    if isinstance(attempts, bool) or not isinstance(attempts, int) or attempts < 1:
        raise ValueError("attempts must be a positive integer")
    has_auth = any(k.lower() == "authorization" for k in (headers or {}))
    redirects_enabled = (not has_auth) if allow_redirects is None else bool(allow_redirects and not has_auth)
    active_opener = _no_redirect_open if (opener is _default_open and not redirects_enabled) else opener

    res = FetchResult(url=url)
    waited = 0.0
    for i in range(attempts):
        at = iso(now()) or ""
        status: int | None = None
        error: str | None = None
        retry_after: float | None = None
        transport_error = False
        req_headers = {"User-Agent": user_agent, "Accept": "application/json", **(headers or {})}
        req = urllib.request.Request(url, headers=req_headers)  # noqa: S310
        try:
            resp = active_opener(req, timeout)
            with resp as r:
                status = int(r.status)
                if status == 200:
                    body = r.read(max_bytes + 1)
                    if len(body) > max_bytes:
                        error = f"response larger than {max_bytes} bytes"
                    else:
                        res.body = body
                        res.received_at = now()
                        res.server_date = _server_date(r.headers.get("Date"))
                        res.content_type = r.headers.get("Content-Type")
                else:
                    error = f"HTTP {status}"
        except urllib.error.HTTPError as e:
            status = e.code
            error = f"HTTP {e.code}"
            retry_after = _retry_after(e.headers.get("Retry-After") if e.headers else None, now)
            e.close()
        except (urllib.error.URLError, TimeoutError, OSError, http.client.HTTPException) as e:
            transport_error = True
            error = f"{type(e).__name__}: {getattr(e, 'reason', e)}"
        res.attempts.append(Attempt(at=at, status=status, error=error, waited_s=round(waited, 3)))
        res.status = status
        res.error = error
        if error is None and status == 200:
            return res
        res.body = None
        terminal_refusal = status in TERMINAL_REFUSAL_STATUS
        retryable = (not terminal_refusal) and (
            transport_error or status is None or status in RETRY_STATUS
        )
        if not retryable or i == attempts - 1:
            break
        delay = retry_after if retry_after is not None else base_delay * (2**i) + random.uniform(0, 1)
        delay = min(delay, MAX_WAIT_S)
        sleep(delay)
        waited = delay
    if res.error is None and res.status != 200:
        res.error = f"HTTP {res.status}"
    return res
