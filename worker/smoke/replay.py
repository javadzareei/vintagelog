"""Check the real Worker response with the default Python landing parser."""

from __future__ import annotations

import sys

from vintagelog.http import FetchResult
from vintagelog.landing import pull, replay


def main() -> None:
    """Replay one Worker export without opening a Python network connection."""
    body = sys.stdin.buffer.read()
    origin = "https://worker.example.com"
    requests: list[str] = []

    def local_export(url: str, **_kwargs: object) -> FetchResult:
        requests.append(url)
        return FetchResult(url=url, status=200, body=body)

    runs, version = pull(origin, "local-fixture", None, get=local_export, allowed_origins={origin})
    assert requests == [f"{origin}/runs"]
    assert version
    (run,) = runs
    sources = {source["source"]: replay(source) for source in run["sources"]}
    assert set(sources) == {"ok", "forbidden", "unavailable"}
    assert sources["ok"].ok
    assert sources["ok"].body == b'{"data":[{"value":"40"}]}'
    for name, status in (("forbidden", 403), ("unavailable", 451)):
        assert sources[name].status == status
        assert sources[name].error == f"HTTP {status}"
        assert sources[name].body is None


if __name__ == "__main__":
    main()
