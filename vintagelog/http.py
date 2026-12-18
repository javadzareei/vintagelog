"""Bounded HTTPS GET helper with exponential backoff and Retry-After support (stdlib only).

Extra request headers (such as an Authorization header for the Worker hand-off) are sent on the
wire but never recorded in attempt logs. Retried: transport/network errors (including
``http.client.HTTPException``), timeouts, 429, and 5xx responses. Never retried: any other HTTP
status, in particular 403 and 451 (access refusals and geographic blocks are recorded, never
worked around). Every attempt is recorded for the run log.
"""

from __future__ import annotations

import http.client
import ipaddress
import math
import random
import re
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


def _finite_non_negative(value: object) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
        and value >= 0
    )


def _server_date(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        d = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    return d if d.tzinfo else d.replace(tzinfo=UTC)


def _parse_ipv4_part(part: str) -> int | None:
    """Parse one IPv4 part the way URL parsers do: decimal, 0x hex, or leading-zero octal."""
    if re.fullmatch(r"0[xX][0-9a-fA-F]*", part):
        return int(part[2:], 16) if len(part) > 2 else 0
    if re.fullmatch(r"0[0-7]+", part):
        return int(part[1:], 8)
    if re.fullmatch(r"0|[1-9][0-9]*", part):
        return int(part)
    return None


def _ipv4_number(host: str) -> int | None:
    """Return the 32-bit IPv4 value for any numeric host form, or None for a DNS name."""
    parts = host.split(".")
    if not 1 <= len(parts) <= 4 or any(part == "" for part in parts):
        return None
    nums = [_parse_ipv4_part(part) for part in parts]
    if any(n is None or n < 0 for n in nums):
        return None
    values = [n for n in nums if n is not None]
    last = values.pop()
    if any(n > 255 for n in values) or last >= 2 ** (8 * (4 - len(values))):
        return None
    value = 0
    for n in values:
        value = value * 256 + n
    return value * 2 ** (8 * (4 - len(values))) + last


def _is_disallowed_ipv4(value: int) -> bool:
    a, b, c = value >> 24, (value >> 16) & 0xFF, (value >> 8) & 0xFF
    return (
        a in (0, 10, 127)  # this network, private, loopback
        or (a == 169 and b == 254)  # link-local
        or (a == 172 and 16 <= b <= 31)  # private
        or (a == 192 and b == 168)  # private
        or (a == 100 and 64 <= b <= 127)  # shared address space
        or (a == 192 and b == 0 and c == 0)  # IETF protocol assignments
        or (a == 198 and b in (18, 19))  # benchmarking
        or a >= 224  # multicast, reserved, broadcast
    )


def is_disallowed_host(hostname: str) -> bool:
    """Return True for loopback/private/link-local literal hosts, matching the Worker.

    Only literal hosts are classified (``localhost``, numeric IPv4 in decimal/hex/octal
    forms, and IPv6 literals including mapped/compatible/NAT64/6to4 embeddings); DNS
    names are allowed here, exactly as in ``worker/worker.js`` ``isDisallowedHost``.
    """
    host = hostname.lower().strip("[]").rstrip(".")
    if not host or "%" in host:
        return True
    if ":" not in host and not host.isascii():
        # Resolution IDNA-maps Unicode hosts to ASCII ("127。0。0。1" and
        # fullwidth "ｌｏｃａｌｈｏｓｔ" resolve as 127.0.0.1 / localhost),
        # so classify the mapped form, not the spelling in the URL. A host
        # that cannot be IDNA-encoded cannot be resolved as written either.
        try:
            host = host.encode("idna").decode("ascii")
        except UnicodeError:
            return True
    if host == "localhost" or host.endswith(".localhost"):
        return True
    if ":" in host:
        try:
            addr = ipaddress.IPv6Address(host)
        except ValueError:
            return True
        groups = [(int(addr) >> shift) & 0xFFFF for shift in range(112, -1, -16)]
        embedded = groups[6] * 65536 + groups[7]
        if groups[:6] == [0] * 6:  # ::, ::1, and IPv4-compatible ::a.b.c.d
            return True
        if groups[:5] == [0] * 5 and groups[5] == 0xFFFF:  # IPv4-mapped
            return True
        if groups[0] == 0x64 and groups[1] == 0xFF9B:  # NAT64
            return _is_disallowed_ipv4(embedded)
        if groups[0] == 0x2002:  # 6to4
            return _is_disallowed_ipv4(groups[1] * 65536 + groups[2])
        return (
            (groups[0] & 0xFFC0) == 0xFE80  # link-local
            or (groups[0] & 0xFE00) == 0xFC00  # unique-local
            or (groups[0] & 0xFF00) == 0xFF00  # multicast
        )
    v4 = _ipv4_number(host)
    return _is_disallowed_ipv4(v4) if v4 is not None else False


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


#: Headers that carry credentials. A request with any of them never follows a redirect.
CREDENTIAL_HEADERS = frozenset({"authorization", "proxy-authorization", "cookie"})

#: Headers kept when a redirect leaves the original origin; every other header is dropped.
_CROSS_ORIGIN_SAFE_HEADERS = frozenset({"user-agent", "accept"})


def _origin(url: str) -> tuple[str, str, int]:
    u = urllib.parse.urlsplit(url)
    scheme = u.scheme.lower()
    try:
        port = u.port
    except ValueError:
        port = -1
    if port is None:
        port = 443 if scheme == "https" else 80 if scheme == "http" else -1
    return scheme, (u.hostname or "").lower().rstrip("."), port


def same_origin(a: str, b: str) -> bool:
    """Return True when two URLs share scheme, host and port (default ports filled in)."""
    return _origin(a) == _origin(b)


class _HttpsOnlyRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Allow HTTPS redirects to allowed hosts only; drop caller headers cross-origin."""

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
        if is_disallowed_host(u_target.hostname):
            return None
        redirected = super().redirect_request(req, fp, code, msg, headers, newurl)
        if redirected is not None and not same_origin(req.full_url, redirected.full_url):
            for name in list(redirected.headers) + list(redirected.unredirected_hdrs):
                if name.lower() not in _CROSS_ORIGIN_SAFE_HEADERS:
                    redirected.remove_header(name)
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
    max_wait_s: float = MAX_WAIT_S,
    deadline_s: float | None = None,
) -> FetchResult:
    """Perform an HTTPS GET with bounded retries and return a ``FetchResult``.

    Raises ``ValueError`` if ``url`` does not use ``https://`` (case-insensitive), has no host,
    names a loopback/private/link-local literal host (see :func:`is_disallowed_host`), or if
    ``attempts`` is not a positive integer. Redirects are refused by default, matching the
    Worker, so a configured source URL cannot bounce collection onto another host; only an
    explicit ``allow_redirects=True`` on a non-credentialed call follows HTTPS redirects, and
    even then a redirect to a disallowed host is refused and every caller-supplied header is
    dropped when the redirect leaves the original origin. Credentialed calls (requests carrying
    an ``Authorization``, ``Proxy-Authorization`` or ``Cookie`` header) never follow redirects,
    so tokens never cross origins. All network
    and HTTP transport errors (including ``http.client.HTTPException`` and body-read failures
    after HTTP 200) are caught, retried up to
    ``attempts`` times, and returned as a failed ``FetchResult`` so one failing source never aborts
    a collection run. HTTP 403 and 451 are never retried.

    Between attempts the client waits for the server's ``Retry-After`` or an exponential backoff,
    at most ``max_wait_s`` seconds (60 by default). A ``Retry-After`` longer than ``max_wait_s``
    is respected by not retrying, rather than by retrying early. ``deadline_s`` bounds the whole
    call, attempts and waits together: each attempt's timeout is cut to the time left, and no
    attempt starts after the deadline.
    """
    u = urllib.parse.urlsplit(url) if isinstance(url, str) else None
    if u is None or u.scheme.lower() != "https" or not u.hostname:
        raise ValueError(f"only https URLs are fetched: {url}")
    if is_disallowed_host(u.hostname):
        raise ValueError(f"refusing to fetch disallowed host: {u.hostname}")
    if isinstance(attempts, bool) or not isinstance(attempts, int) or attempts < 1:
        raise ValueError("attempts must be a positive integer")
    if not _finite_non_negative(max_wait_s):
        raise ValueError("max_wait_s must be a finite number >= 0")
    if deadline_s is not None and (not _finite_non_negative(deadline_s) or deadline_s == 0):
        raise ValueError("deadline_s must be a finite number > 0")
    has_auth = any(k.lower() in CREDENTIAL_HEADERS for k in (headers or {}))
    redirects_enabled = bool(allow_redirects) and not has_auth
    active_opener = _no_redirect_open if (opener is _default_open and not redirects_enabled) else opener

    res = FetchResult(url=url)
    waited = 0.0
    started = now()

    def time_left() -> float | None:
        if deadline_s is None:
            return None
        return deadline_s - (now() - started).total_seconds()

    for i in range(attempts):
        left = time_left()
        if left is not None and left <= 0:
            res.error = f"{res.error}; deadline of {deadline_s:g}s reached"
            break
        attempt_timeout = timeout if left is None else min(timeout, left)
        at = iso(now()) or ""
        status: int | None = None
        error: str | None = None
        retry_after: float | None = None
        transport_error = False
        req_headers = {"User-Agent": user_agent, "Accept": "application/json", **(headers or {})}
        req = urllib.request.Request(url, headers=req_headers)  # noqa: S310
        try:
            resp = active_opener(req, attempt_timeout)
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
        if retry_after is not None and retry_after > max_wait_s:
            res.error = f"{error}; Retry-After {retry_after:g}s exceeds the {max_wait_s:g}s wait limit"
            break
        delay = retry_after if retry_after is not None else base_delay * (2**i) + random.uniform(0, 1)
        delay = min(delay, max_wait_s)
        left = time_left()
        if left is not None and delay >= left:
            res.error = f"{error}; deadline of {deadline_s:g}s reached"
            break
        sleep(delay)
        waited = delay
    if res.error is None and res.status != 200:
        res.error = f"HTTP {res.status}"
    return res
