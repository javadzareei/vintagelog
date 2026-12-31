# vintagelog

[![PyPI](https://img.shields.io/pypi/v/vintagelog)](https://pypi.org/project/vintagelog/)
[![Python](https://img.shields.io/pypi/pyversions/vintagelog)](https://pypi.org/project/vintagelog/)
[![CI](https://github.com/javadzareei/vintagelog/actions/workflows/ci.yml/badge.svg)](https://github.com/javadzareei/vintagelog/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/javadzareei/vintagelog/blob/main/LICENSE)

**Your backtest knew numbers before they were published. vintagelog records what you could actually have known, and when.**

![Terminal recording: vintagelog verifies the example store, then returns 42 as known on November 5 and 45 a day later, with the earlier 42 kept under revises](https://raw.githubusercontent.com/javadzareei/vintagelog/main/docs/demo/quickstart.gif)

<sub>A real run of the offline quick start, on made-up data.</sub>

Economic series, sentiment indices and API data get published late, revised and backfilled. A "latest value" table hides all of that, so a backtest quietly uses information from the future. `vintagelog` keeps every observation in an append-only log in a plain Git repository (no database, no server, no stored secret) and answers "what did the data say at this moment?":

```bash
# Value of demo.index for 2026-11-05, as known at 13:00 UTC on 2026-11-05
vintagelog asof --store examples/quickstart-store --series demo.index --at 2026-11-05T13:00:00Z
# -> "value": "42", "revises": null

# Same question one day later, after the provider revised it
vintagelog asof --store examples/quickstart-store --series demo.index --at 2026-11-06T13:00:00Z
# -> "value": "45", with the earlier value recorded in "revises"
```

Standard library only at runtime (Python 3.11+). An optional Cloudflare Worker collects from a second network location without any stored secret.

**[Run the offline demo](https://github.com/javadzareei/vintagelog#quickstart-offline-synthetic-store)** to see why a decision made on November 5 should use `42`, not the revised `45`. No API key or live data is needed for the demo. **[Help improve vintagelog](https://github.com/javadzareei/vintagelog#contributing)** by trying the demo or picking up a small first task.

## Why vintagelog?

Most backtests and empirical models suffer from **look-ahead bias**: a provider publishes a value hours or weeks after the period it describes, silently revises earlier numbers, or backfills historical rows without recording when each revision became public. Querying a mutable "latest value" table mixes future information into past decisions. `vintagelog` prevents this by keeping every raw response verbatim (deterministic `mtime=0` gzip with SHA-256), never overwriting prior rows, and recording separate timestamps for when an event happened, when it was published, when it was first observed, and when a user could have known it.

## Key properties

- **Standard library only at runtime** (Python >= 3.11; zero third-party runtime dependencies).
- **Append-only Git storage**: JSONL partitioned by source and month, content-addressed `mtime=0` gzipped raw payloads, derived revision logs, and a schema-validated `manifest.json` with byte sizes, SHA-256 hashes, and JSONL row counts.
- **Explicit point-in-time queries**: `as_of()`, `vintage_as_of()`, and `daily(decision_time=...)` support both strict `observed` availability and documented `assumed` backfill lag estimates, while always gating revisions by `first_observed_time`.
- **Optional zero-secret Cloudflare Worker**: fetches configured HTTPS endpoints on a second network location and serves raw runs to GitHub Actions authenticated solely via short-lived GitHub OIDC JWTs (standard Web APIs only, with Cache API JWKS caching).
- **Provider-terms first**: every source definition requires an explicit `terms_url` and `attribution`; HTTP `403` and `451` responses are terminal (recorded, never retried, never worked around, and never bypassed by direct runner fallback in the same run).

## Quickstart (offline, synthetic store)

Install from PyPI (Python 3.11+):

```bash
pip install vintagelog
```

That gives you the `vintagelog` command and the library. The example store used below ships in the repository, so clone it to follow along:

```bash
git clone https://github.com/javadzareei/vintagelog
cd vintagelog
```

To work on vintagelog itself, install the clone instead with `python -m pip install -e ".[dev]"`.

The repository ships a tiny synthetic store at `examples/quickstart-store` (configured by `examples/quickstart.toml`) containing two runs:
1. Run 1 (`2026-11-05T12:00:00.250000Z`) observes `2026-11-05` (`42`) live and backfills `2026-11-04` (`38`) in the same batch.
2. Run 2 (`2026-11-06T08:00:00.500000Z`) observes a revision of `2026-11-05` (`42` -> `45`).

Verify every file, digest, raw archive, and revision log against `manifest.json`:

```bash
vintagelog verify --store examples/quickstart-store
```
```text
manifest ok
```

Inspect the descriptive data-quality report:

```bash
vintagelog check --config examples/quickstart.toml --store examples/quickstart-store
```
```text
# vintagelog quality report (<UTC timestamp>)

**Stale sources:** demo_index

| series | cadence | events | forward | backfill | revised | validation | first | last |
|---|---|---|---|---|---|---|---|---|
| demo.index | daily | 2 | 1 | 1 | 1 | ok 2 | 2026-11-04T00:00:00Z | 2026-11-05T00:00:00Z |

- `demo.index`: 0 missing days; event times of day {'00:00': 2}.
Runs: 2 {'manual': 1, 'schedule': 1}; per source {'demo_index': {'ok': 2}}; schedule delay {'workflow': {'n': 0}, 'worker': {'n': 0}}; max clock skew 0.0 s.
Storage: 10748 bytes {'(top)': 3302, 'obs': 2969, 'quality': 2058, 'raw': 260, 'revisions': 250, 'runs': 1909}.

Attribution:
- `demo.index`: Synthetic quickstart series (Example Synthetic Data, CC0-1.0)
```

Query the series before and after the revision (every JSON observation export includes `"attribution"`, `"basis"`, and `"is_estimate"`):

```bash
# Before the 2026-11-06 revision: returns original value "42" with revises=null
vintagelog asof --store examples/quickstart-store --series demo.index --at 2026-11-05T13:00:00Z
```
```json
{
  "asset": "DEMO",
  "assumed_available_time": "2026-11-05T12:00:00.250000Z",
  "attribution": "Synthetic quickstart series (Example Synthetic Data, CC0-1.0)",
  "available_time": "2026-11-05T12:00:00.250000Z",
  "backfill": false,
  "backfill_provenance": null,
  "basis": "observed",
  "collected_time": "2026-11-05T12:00:00.250000Z",
  "collector_commit": "quickstart",
  "dataset": "vintagelog-quickstart",
  "endpoint": "https://data.example.test/v1/index",
  "event_time": "2026-11-05T00:00:00Z",
  "extra": {},
  "first_observed_time": "2026-11-05T12:00:00.250000Z",
  "freshness_s": 43200.2,
  "is_estimate": false,
  "issues": [],
  "provider": "Example Synthetic Data",
  "published_time": null,
  "raw": {
    "path": "raw/demo_index/2026-11/ad11064db8aaa0b0d0014a763f6e28f911459408027dcd64f937df30370658d2.json.gz",
    "sha256": "ad11064db8aaa0b0d0014a763f6e28f911459408027dcd64f937df30370658d2"
  },
  "reference_period": "2026-11-05",
  "revises": null,
  "run_id": "20261105T120000Z-250000-59018665",
  "schema": 2,
  "series": "demo.index",
  "source": "demo_index",
  "source_order": 0,
  "unit": "index_0_100",
  "unit_norm": "index_0_100",
  "validation": "ok",
  "value": "42",
  "value_norm": 42.0
}
```

```bash
# After the revision: returns "45" with predecessor metadata in "revises"
vintagelog asof --store examples/quickstart-store --series demo.index --at 2026-11-06T13:00:00Z
```
```json
{
  "asset": "DEMO",
  "assumed_available_time": "2026-11-06T08:00:00.500000Z",
  "attribution": "Synthetic quickstart series (Example Synthetic Data, CC0-1.0)",
  "available_time": "2026-11-06T08:00:00.500000Z",
  "backfill": false,
  "backfill_provenance": null,
  "basis": "observed",
  "collected_time": "2026-11-06T08:00:00.500000Z",
  "collector_commit": "quickstart",
  "dataset": "vintagelog-quickstart",
  "endpoint": "https://data.example.test/v1/index",
  "event_time": "2026-11-05T00:00:00Z",
  "extra": {},
  "first_observed_time": "2026-11-06T08:00:00.500000Z",
  "freshness_s": 115200.5,
  "is_estimate": false,
  "issues": [],
  "provider": "Example Synthetic Data",
  "published_time": null,
  "raw": {
    "path": "raw/demo_index/2026-11/ccac3dd59685c0cd987a125d40d99e4e9b25547352da3a74e5f0e1559eb720af.json.gz",
    "sha256": "ccac3dd59685c0cd987a125d40d99e4e9b25547352da3a74e5f0e1559eb720af"
  },
  "reference_period": "2026-11-05",
  "revises": {
    "first_observed_time": "2026-11-05T12:00:00.250000Z",
    "value": "42"
  },
  "run_id": "20261106T080000Z-500000-4f86f8fd",
  "schema": 2,
  "series": "demo.index",
  "source": "demo_index",
  "source_order": 0,
  "unit": "index_0_100",
  "unit_norm": "index_0_100",
  "validation": "ok",
  "value": "45",
  "value_norm": 45.0
}
```


Inspect the same event's receipt and revision history instead of only its latest vintage:

```bash
# One receipt (42): the later change is not yet known.
vintagelog revisions --store examples/quickstart-store --series demo.index \
  --event-time 2026-11-05T00:00:00Z --at 2026-11-06T08:00:00.499999Z
# At the revision's receipt instant, the CSV includes 42 then 45, with a normalized delta of 3.
vintagelog revisions --store examples/quickstart-store --series demo.index \
  --event-time 2026-11-05T00:00:00Z --at 2026-11-06T08:00:00.500000Z --format csv
```

The command reads one committed snapshot. It uses strict observed availability, excludes receipts
not yet known at `--at`, and retains validation failures for audit (they are not a valid vintage).
Without `--event-time` it shows all events in the series in receipt order; without `--at` it shows
all committed receipts. Within each source and event, revision lag is measured from the previous
value or validation change. Confirmations do not reset that clock. A normalized delta is computed
only for a value change with comparable normalized units and numeric values. JSON represents
missing fields as null; CSV leaves them empty. Attribution comes from the committed store's
source metadata (falling back to the observation's provider); it is not a historical metadata snapshot.

Pass `--history` to inspect all events in the vintage at that instant (both `2026-11-04` and the revised `2026-11-05`), query `--basis assumed` (which explicitly marks JSON exports with `"basis": "assumed"` and `"is_estimate": true`), or export a daily point-in-time CSV (with a `# attribution:` header comment; pass `--tz` for local IANA cutoffs):

```bash
vintagelog asof --store examples/quickstart-store --series demo.index --at 2026-11-06T13:00:00Z --history
vintagelog asof --store examples/quickstart-store --series demo.index --at 2026-11-04T13:00:00Z --basis assumed

# Strict observed basis (2026-11-04 is empty until first observed on 2026-11-05)
vintagelog asof --store examples/quickstart-store --series demo.index \
  --start 2026-11-04 --end 2026-11-06 --daily-at 13:00 --basis observed
```
```csv
# attribution: Synthetic quickstart series (Example Synthetic Data, CC0-1.0)
decision_time,value_norm,event_time,reference_period,known_from,age_h,backfill,basis,is_estimate
2026-11-04T13:00:00.000000Z,,,,,,,observed,False
2026-11-05T13:00:00.000000Z,42.0,2026-11-05T00:00:00Z,2026-11-05,2026-11-05T12:00:00.250000Z,13.0,False,observed,False
2026-11-06T13:00:00.000000Z,45.0,2026-11-05T00:00:00Z,2026-11-05,2026-11-06T08:00:00.500000Z,37.0,False,observed,False
```

### Join at decision times with pandas (optional)

Install `pip install "vintagelog[pandas]"`. Given a loaded store and a DataFrame
with a timezone-aware `date` column, join a single series without looking ahead:

```python
from vintagelog import load
from vintagelog.pandas import as_of_join

joined = as_of_join(frame, load.rows(store, series_id), on="date")
```

Omit `on` for a timezone-aware datetime index. The returned frame adds
`value_norm` (missing before the first known value) and `is_estimate`.
The default uses observed availability. Use `basis="assumed"` only for
historical estimates. Rename existing output columns before joining.

### Read the daily CSV with pandas (optional)

Save the strict-observed CSV to `daily-observed.csv`:

```bash
vintagelog asof --store examples/quickstart-store --series demo.index \
  --start 2026-11-04 --end 2026-11-06 --daily-at 13:00 --basis observed \
  > daily-observed.csv
```

Then read it with pandas:

```python
import pandas as pd

df = pd.read_csv("daily-observed.csv", comment="#")
df["decision_time"] = pd.to_datetime(df["decision_time"], utc=True)

print(df[["decision_time", "value_norm"]])
```

November 4 remains missing (`NaN`), followed by `42.0` and `45.0` for November 5 and 6. The `comment="#"` argument skips the attribution line when parsing; the original CSV retains it.

Pandas is optional and is not a vintagelog dependency.

Compare with `basis=assumed` (an **estimate for historical analysis only**, explicitly labelled `is_estimate=True`):

```bash
vintagelog asof --store examples/quickstart-store --series demo.index \
  --start 2026-11-04 --end 2026-11-06 --daily-at 13:00 --basis assumed
```
```csv
# attribution: Synthetic quickstart series (Example Synthetic Data, CC0-1.0)
decision_time,value_norm,event_time,reference_period,known_from,age_h,backfill,basis,is_estimate
2026-11-04T13:00:00.000000Z,38.0,2026-11-04T00:00:00Z,2026-11-04,2026-11-04T02:00:00.000000Z,13.0,True,assumed,True
2026-11-05T13:00:00.000000Z,42.0,2026-11-05T00:00:00Z,2026-11-05,2026-11-05T12:00:00.250000Z,13.0,False,assumed,True
2026-11-06T13:00:00.000000Z,45.0,2026-11-05T00:00:00Z,2026-11-05,2026-11-06T08:00:00.500000Z,37.0,False,assumed,True
```

Or query `examples/quickstart-store` from Python:

```python
from datetime import UTC, date, datetime, time
from pathlib import Path

from vintagelog import load
from vintagelog.store import Store

store = Store(Path("examples/quickstart-store"))
rows = load.rows(store, "demo.index")

before = load.as_of(rows, datetime(2026, 11, 5, 13, 0, tzinfo=UTC), basis="observed")
after = load.as_of(rows, datetime(2026, 11, 6, 13, 0, tzinfo=UTC), basis="observed")
daily_obs = load.daily(rows, date(2026, 11, 4), date(2026, 11, 6), decision_time=time(13, 0), basis="observed")

print("before:", before["value_norm"], "revises:", before["revises"])
print("after:", after["value_norm"], "revises:", after["revises"])
print("daily:", [(r["decision_time"][:10], r["value_norm"], r["known_from"]) for r in daily_obs])
```
```text
before: 42.0 revises: None
after: 45.0 revises: {'value': '42', 'first_observed_time': '2026-11-05T12:00:00.250000Z'}
daily: [('2026-11-04', None, None), ('2026-11-05', 42.0, '2026-11-05T12:00:00.250000Z'), ('2026-11-06', 45.0, '2026-11-06T08:00:00.500000Z')]
```

## Live collection (example public sources)

To collect live observations from U.S. Treasury Fiscal Data using `examples/vintagelog.toml` (requires network access), write into the gitignored directory `./vintagelog-data` (or an external directory such as `/tmp/vintagelog-data`) and query using a UTC cutoff captured **after** collection finishes:

```bash
vintagelog collect --config examples/vintagelog.toml --store ./vintagelog-data
vintagelog verify --store ./vintagelog-data
vintagelog check --config examples/vintagelog.toml --store ./vintagelog-data

NOW=$(python -c "from datetime import UTC, datetime; print(datetime.now(UTC).isoformat())")
vintagelog asof --store ./vintagelog-data --series ust.avg_rate.bills --at "$NOW"
```

And in Python, pass `datetime.now(UTC)` (or a timestamp after the logged `collected_time`):

```python
from datetime import UTC, datetime
from pathlib import Path
from vintagelog import load
from vintagelog.store import Store

rows = load.rows(Store(Path("./vintagelog-data")), "ust.avg_rate.bills")
print(load.as_of(rows, datetime.now(UTC), basis="observed"))
```

### Example data terms and attribution

`vintagelog`'s code is licensed under MIT, **not** third-party provider data:

- **Alternative.me Fear & Greed Index** is an opt-in example in `examples/alternative-private.toml`. Use a private data repository or obtain the provider's permission before publishing a raw public mirror. Keep the provided attribution next to displayed data and in exports. [API rules](https://alternative.me/crypto/fear-and-greed-index/) · [Terms](https://alternative.me/terms/)
- **U.S. Treasury Fiscal Data** is the only source in the default scheduled workflow. Treasury makes the data available for copying, adaptation, and redistribution. Keep the attribution in the example. Live polls in `examples/vintagelog.toml` use a bounded 100-row first page (`max_pages = 1`, capturing ~5 recent complete months and emitting `coverage_truncated` warnings while static TOML avoids hardcoded date filters; pass `--backfill` for multi-page history). [Treasury API documentation](https://fiscaldata.treasury.gov/api-documentation/)
- Every `vintagelog asof` JSON output includes `"attribution"`, `"basis"`, and `"is_estimate"`, every `vintagelog asof` daily CSV export uses uniform LF (`\n`) line endings and begins with `# attribution:` comment line(s) (skip `#` comment lines in downstream readers, e.g. `pandas.read_csv(..., comment="#")` or filtering lines starting with `#` before `csv.DictReader`), and `vintagelog check` reports carry per-series attribution metadata.

## Historical vintages (import past data from a CSV)

A store that starts today can only answer questions about tomorrow. The
`vintagelog import vintages` command brings a CSV file of **past** publications
into the store, so point-in-time questions work from the first day. One CSV row
is one published value: the period it describes, the day it came out, and the
number. A publication day without a time counts as the end of that day in
`--release-tz` (default UTC), unless `--release-time HH:MM` narrows it — ending
the day late never shows a value too early. Imported rows are estimates under
the `vintage` query basis; `observed` is never backdated.

```console
$ vintagelog import vintages gdp.csv --store data --source gdp-history --series GDP \
      --period-column period --vintage-column published --value-column value \
      --terms-url https://example.org/terms --attribution "Example Statistics Office"
imported 1,204 rows for GDP (vintages 2009-01-30 to 2026-11-26), 0 were already there

$ vintagelog asof --store data --series gdp-history.GDP --basis vintage --at 2010-02-20T12:00:00Z
```

The last command answers: **what did we know about GDP on 20 February 2010?** —
the value as published before the 20th, never a later revision. Importing the
same file again adds nothing; a newer file adds only what is new; and the
import is one transaction, so an interrupted run leaves the store unchanged.

## Operational rules and guarantees

- **Manual Worker backfill**. Add `--worker-after 20261105T100000Z-000000-abcdef12` to
  `vintagelog collect` with a configured Worker to request runs strictly after that ID.
  Choose an ID before the gap. A later ID cannot shorten the automatic overlap or
  skip pending runs. Previously imported IDs are skipped. Omit the flag on the next pull.
- **Worker URL precedence**: `vintagelog collect` resolves the Worker base URL in order: `--worker URL` flag > `VINTAGELOG_WORKER_URL` environment variable > `[worker].url` in TOML config. Passing `--worker ""` disables the Worker for a run. Worker pulls require an explicit Worker origin allowlist and GitHub OIDC token requests require a separate origin allowlist. [Deployment setup](https://github.com/javadzareei/vintagelog/blob/main/docs/DEPLOYMENT.md#connecting-github-actions-to-the-worker)
- **Edge-versus-Git acquisition clock**: in direct runs, `collected_time`, `first_observed_time`, and `available_time` record when the runner received the HTTP response. In Worker runs, those fields record when the **Cloudflare Worker edge** fetched the upstream response, while `runs/<YYYY-MM>.jsonl` records `processed_at` when GitHub Actions committed the run to `vintagelog-data`. Consumers acting only on Git commits should treat `processed_at` (or the Git commit time) as their Git visibility boundary.
- **Time zone and precision rules**: receipt instants are stored at microsecond resolution (`.ffffffZ`) and compared as parsed UTC instants; a Worker receipt time, which has millisecond resolution, is stored as the end of its millisecond. Offset ISO-8601 inputs are converted to UTC. Legacy second-only rows without fractional seconds become eligible at the next whole second (`parsed + 1s`) in strict mode. Naive `datetime` objects and naive ISO-8601 strings (including in `json_records` `event_time_format = "iso"` and `published_time_field`) are always rejected; `event_time_format = "date"` explicitly maps `YYYY-MM-DD` dates to `00:00:00Z` UTC. `daily()` combines each calendar date with `decision_time` before resolving `utcoffset()`, preserves `fold` on DST fall-back days (CLI `--fold 0|1` with `--tz`, or `decision_time=time(..., tzinfo=ZoneInfo(...), fold=1)` in Python), and resolves spring-forward gaps via `--nonexistent` (`shift_forward` default, `shift_backward`, or `raise`).
- **Collection and recovery** — Collection and other store writes require POSIX file locking on Linux or macOS. A collector takes an exclusive advisory lock on the store directory across recovery, collection, and manifest replacement. A competing collector exits with code 2. If rollback fails, its journal and backups stay in `.vintagelog-txn/`. The next writer retries recovery and verifies the restored manifest before removing them.
- **Committed queries** — `vintagelog asof` and Python's `load.rows()` check the exact bytes they read against the committed manifest. On POSIX they hold a shared lock while querying. A digest mismatch triggers one retry, then an error if it persists. Set the shared-lock wait with `--read-timeout SECONDS` or `Store(..., read_timeout=SECONDS)` (default 60 seconds). Queries can read a committed store on platforms without POSIX locking using manifest checks alone.
- **Manifest trust** — `vintagelog verify` checks file completeness, sizes, digests, row counts, raw archive digests, receipt references, and derived revisions. For authenticity, use a trusted or signed Git commit as the external trust anchor for the store (`vintagelog-data@<sha>`).
- **Response size limit** — If an HTTP `200` body exceeds the Python collector's size limit (8 MiB by default), the collector records a failed attempt and discards the body. It does not retry the oversized response, even when attempts remain.
- **Retry limits** — A `Retry-After` of up to 60 seconds is waited for (`fetch(..., max_wait_s=...)` in Python). A longer one ends that source's retries for the run instead of retrying early. Each source also has a deadline across all its pages and retries, 10 minutes by default; set `deadline_s` on a source in TOML, or `Source(deadline=...)` (`None` turns it off).
- **Status reads only new runs** — `status.json` records how far each `runs/<YYYY-MM>.jsonl` file has been read (`runs_read`), so updating it reads only the runs appended since. Store size still grows with every raw response kept, because Git keeps each one as a blob.
- **Provider refusal behavior (`403` / `451`)**: HTTP `403` and `451` responses are terminal refusals — never retried, never worked around, and never bypassed by direct runner fallback in the same run if the Worker received `403` or `451`.
- **Partial success, Worker failure, and missing stores**: `vintagelog collect` exits `0` only when every requested due/replayed source yields usable observations and any configured Worker pull either succeeds or is fully recovered by direct fallback for all requested sources. If any requested source fails (or yields zero usable observations) or an unrecovered Worker pull fails, `collect` still writes the failure audit and updates `manifest.json` before exiting `1` (pass `--allow-partial` to exit `0` when at least one requested source succeeds and any configured Worker pull succeeds or is fully recovered by direct fallback; total failure still exits `1`). `vintagelog check --fail-on-stale` treats configured sources that never succeeded as stale. Passing a nonexistent `--store` directory to `vintagelog check` or `vintagelog asof` emits a warning on `stderr` and returns an empty report / `null` (exit `0`), whereas `vintagelog verify` exits `1` (`manifest.json missing`).
- **Scheduled collection and optional Cloudflare Worker**:
  - `examples/collect.yml` is a GitHub Actions workflow template that scopes `contents: write` and `id-token: write` solely to the collection job, checks `git ls-remote --exit-code` so remote fetch/auth failures never initialize a spurious empty branch, runs `vintagelog collect` + `vintagelog verify`, commits any failure audit before failing the job, and fails immediately on exit code `2` (store integrity error).
  - `worker/worker.js` is an optional Cloudflare Worker configured exclusively via environment variables (`VINTAGELOG_KV`, `VINTAGELOG_SOURCES`, `VINTAGELOG_ALLOWED_ORIGINS`, `OIDC_REPOSITORY`, `OIDC_REPOSITORY_OWNER_ID`, exact-match `OIDC_WORKFLOW_REFS`, `OIDC_AUDIENCE`, optional `OIDC_ISSUER`, optional `OIDC_REPOSITORY_ID`, optional `OIDC_JOB_WORKFLOW_REFS`, optional `OIDC_MAX_TOKEN_AGE_S`, optional `USER_AGENT`, `KEEP_S` integer `>= 60`, and `JWKS_TTL_S`). The Worker fetches a single URL per source without following pagination links (multi-page sources replay page 1 with `coverage_truncated` warnings). Any job passing the Worker's OIDC checks can read all retained runs in that `VINTAGELOG_KV` namespace; use a dedicated KV namespace per audience. KV keeps runs for 90 days by default (`KEEP_S`), so a collector that has not pulled for longer loses the runs that expired. Keys under `run/` that are not run ids are listed in the reply's `invalid_keys` and kept in `status.json` under `worker.invalid_keys`. `pull_worker(..., cursor_overlap=timedelta(0))` warns, because without the overlap window a run that becomes visible late in KV can be missed.

See the step-by-step [Deployment Guide](https://github.com/javadzareei/vintagelog/blob/main/docs/DEPLOYMENT.md) for setting up branches, KV namespaces, cron triggers, and exact OIDC refs from scratch.

## Documentation

- [Deployment Guide](https://github.com/javadzareei/vintagelog/blob/main/docs/DEPLOYMENT.md)
- [Design & Data Model](https://github.com/javadzareei/vintagelog/blob/main/docs/DESIGN.md)
- [Roadmap & Good First Issues](https://github.com/javadzareei/vintagelog/blob/main/docs/ROADMAP.md)
- [Contributing](https://github.com/javadzareei/vintagelog/blob/main/CONTRIBUTING.md)
- [Security Policy](https://github.com/javadzareei/vintagelog/blob/main/SECURITY.md)
- [Changelog](https://github.com/javadzareei/vintagelog/blob/main/CHANGELOG.md)

## Related tools

- [coordledger](https://github.com/javadzareei/coordledger): a fail-closed "may I run this?" gate for AI agents and people sharing one machine.
- [overfit-audit](https://github.com/javadzareei/overfit-audit): tells you how much of your best backtest is selection luck.
- [rawseal](https://github.com/javadzareei/rawseal): crash-safe archive for raw event streams.
- [reprojob](https://github.com/javadzareei/reprojob): runs a job and writes a manifest of what ran, with hashes of its inputs, outputs and environment.
- [review-ledger](https://github.com/javadzareei/review-ledger): two LLMs review your code, one checks the other's findings, and you read only the disagreements and open questions.

## Contributing

- **Try the demo, no pull request needed.** If the [offline quickstart](https://github.com/javadzareei/vintagelog#quickstart-offline-synthetic-store) is hard to follow, [open an issue](https://github.com/javadzareei/vintagelog/issues/new/choose) with your OS, Python version, and the first command or explanation that tripped you up. The bundled synthetic store is enough; please don't upload private data or credentials.
- [Good first issues nobody has opened a pull request for yet](https://github.com/javadzareei/vintagelog/issues?q=is%3Aissue%20is%3Aopen%20label%3A%22good%20first%20issue%22%20-linked%3Apr).
  If one doesn't say which code to change or how to check the result, ask in a comment.
- [Help wanted](https://github.com/javadzareei/vintagelog/issues?q=is%3Aissue%20is%3Aopen%20label%3A%22help%20wanted%22%20-linked%3Apr): larger tasks. Please comment with your plan before
  you start.

Comment on the issue before you start so two people don't work on the same change. See [CONTRIBUTING.md](https://github.com/javadzareei/vintagelog/blob/main/CONTRIBUTING.md) for setup and checks, or browse [all open issues](https://github.com/javadzareei/vintagelog/issues). Every merged pull request is credited to its author in the GitHub release notes.

## Development disclosure

This package was written with AI coding agents and reviewed by people and other AI reviewers. It is released under the MIT License with no warranty — see [LICENSE](https://github.com/javadzareei/vintagelog/blob/main/LICENSE).

## License

MIT — see [LICENSE](https://github.com/javadzareei/vintagelog/blob/main/LICENSE).
