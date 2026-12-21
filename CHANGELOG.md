# Changelog

All notable changes to `vintagelog` will be documented in this file.

## Unreleased

- Stores can opt into monthly manifests (version 4). Upgrade readers before converting. `load.rows` accepts an inclusive `through_month` on flat and monthly stores.

## 0.2.0 — 2026-12-18

New features, point-in-time fixes and a safer default for direct collection. Read the notes on `assumed_lag` and redirects before upgrading.

- Added `collect --worker-after RUN_ID` to replay older Worker runs beyond the automatic overlap.
- Worker pulls now read run history once and reuse the latest outcomes across imported runs.
- Added an optional pandas extra and `vintagelog.pandas.as_of_join` for point-in-time joins.
- Daily queries now sweep receipt eligibility times instead of rebuilding every vintage for every day.

Point-in-time fixes. Stores written by earlier versions read as before, except where noted.

- `vintagelog asof` reports timestamps outside the supported UTC date range without a traceback. `vintagelog verify` reports out-of-range manifest timestamps as invalid.
- The Worker now marks oversized sources as failed before saving a run, preserving smaller responses that fit the delivery budget.
- Queries treat receipts as the same state only when value, normalised value, normalised unit, validation and issues all match. A change to `scale` or `unit_norm` in the config now shows in `as_of`, `vintage_as_of` and `daily` from the receipt that carried it, instead of the older normalisation.
- Values are compared by JSON type as well as content, so `true`, `1` and `1.0` are different. The collector stores a change between them as a revision, and queries, quality reports and derived revision logs treat it as one.
- `assumed_lag` (TOML `assumed_lag_hours`) has no default any more. When a source does not set it, backfilled rows are dated from `published_time`, or from the time they were received, instead of from `event_time` with a zero lag. Set `assumed_lag_hours = 0` to keep the old behaviour for a source.
- The Worker reports receipt times at the millisecond precision its clock has (`.sssZ`) instead of padding them to `.sss000Z`. The collector stores a Worker `received_at` as the end of its millisecond, so a Worker receipt is never known up to 1 ms before it arrived. Receipts from older Workers are handled the same way.
- Removed the unused private `load._known_from` helper.
- Store writes are flushed to disk (`fsync`) before they are renamed into place, and directories are flushed after each create, rename and removal, so the transaction journal survives a power loss in the same order as the files it describes.
- `vintagelog check` reads status, observations and runs from one committed manifest, like `asof`, and takes `--read-timeout`. `Store.runs()` inside `committed_query` reads only committed run logs and checks their digests.
- Two rows with the same `(run_id, source_order)` in one source are now an integrity error on read and a problem in `vintagelog verify`. A collection retry that reuses a run id with a different value for a record is refused instead of counted as unchanged.
- When hard links are not available, a raw archive that already exists is compared with the new body instead of failing with `FileExistsError`.
- `manifest.json` entries take size, digest and row count from one read of each file.
- Direct collection refuses literal loopback, private, link-local and reserved hosts (including numeric IPv4 forms and IPv6 literals that embed such an address) before connecting, using the same rules as the Worker. A public DNS name that resolves to a private address is still a deployment decision; see `SECURITY.md`.
- A parser that returns a set or frozenset is recorded as a parse error, because its order is not defined. Lists, tuples and generators work as before.
- The Worker labels an HTTP 304 as not modified, and replay reports a missing HTTP response when a run has neither a status nor an error.
- Quality report errors name the source file and the missing field.
- `vintagelog asof` and `vintagelog check` report data errors on stderr with exit status 2 instead of a traceback.
- Locating a UTC offset change keeps microsecond precision instead of going through floating-point epoch seconds.
- Direct collection now refuses redirects by default, matching the Worker: a configured source whose URL redirects will fail until its URL is updated to the final destination.
- `status.json` is updated from the runs appended since the last update (it records the offsets reached in `runs_read`) instead of reading the whole run history on every collection.
- A `Retry-After` longer than 60 seconds (`fetch(..., max_wait_s=...)`) now ends that source's retries for the run instead of being shortened to 60 seconds and retried early. The Worker does the same.
- Each source has a deadline across all its pages and retries, 10 minutes by default (`Source(deadline=...)`, TOML `deadline_s`). The Worker applies the same limit per source.
- The Worker fetches at most six sources at once and sizes `GET /runs` pages without re-encoding the whole page for every record.
- `GET /runs` lists keys under `run/` that are not run ids in `invalid_keys`, and `pull_worker` keeps them in `status.json` under `worker.invalid_keys`.
- `pull_worker(..., cursor_overlap=timedelta(0))` warns that a run which becomes visible late in KV can be missed.
- `worker/fetch-policy-vectors.json` holds retry cases that the Python fetcher and the Worker both run in their tests.

Documentation, tests and project files.

- Version strings in the Python package and the Worker move to 0.2.0 together.
- A recipe for reading point-in-time CSV exports in pandas, the retry boundary for oversized HTTP 200 responses, install examples for the current release, and the full list of related tools.
- Tests compare point-in-time queries with a seeded reference implementation, cover the JSON records parser options and invalid source definitions field by field, and CI runs the optional pandas tests.
- Issue forms, a pull request template, a governance document, a root roadmap with the current status, a pinned PyPI publish action, a weekly Dependabot check for GitHub Actions and a CONTRIBUTORS.md file.

## 0.1.2 — 2026-12-16

Security fixes for request headers. Upgrading is recommended for anyone who configures source headers or runs the Worker.

- Source headers (for example API keys) are sent only to the origin they were configured for. A next-page URL on another origin is fetched without them, and a redirect to another origin keeps only `User-Agent` and `Accept`.
- Requests carrying `Cookie` or `Proxy-Authorization` now refuse redirects, as requests carrying `Authorization` already did.
- The Worker's host check also refuses numeric IPv4 forms, IPv4 addresses inside IPv6 literals, and multicast and other reserved ranges.
- New `vintagelog revisions` command shows the receipt and revision history of one event, or of a whole series, as it was known at an optional `--at` time, in JSON or CSV.
- Version strings in the Python package and the Worker move to 0.1.2 together.

## 0.1.1 — 2026-12-14

Documentation release. No change to the store format, queries or collection behaviour.

- README: new opening with a short as-of example, PyPI install instructions, related tools and a contributing section; links now point to GitHub so they work on PyPI.
- `docs/public-issues.md` now links each issue to its filed GitHub issue.
- Version strings in the Python package and the optional Cloudflare Worker move to 0.1.1 together.

## 0.1.0 — 2026-12-07

- Initial release of `vintagelog` (Python 3.11+ standard-library core plus an optional zero-dependency Cloudflare Worker using standard Web APIs only).
- Append-only Git store layout (`raw/`, `obs/`, `receipts/`, `revisions/`, `runs/`, `status.json`, `quality/`, `manifest.json`) with schema version 3 (backward-compatible reading and verification of schemas 1 and 2), content-addressed deterministic `mtime=0` gzip raw archives, compact confirmation receipts, collision-resistant run IDs, POSIX directory advisory locking (`Store.lock()`), and crash-safe transaction journaling with recoverable rollback.
- Point-in-time query engine (`as_of`, `vintage_as_of`, `daily`) with committed manifest-verified reads (shared POSIX lock with configurable `--read-timeout`), microsecond UTC precision, legacy second-only `+1s` strict eligibility, receipt-ordered revision chains, explicit `observed` vs. `assumed` backfill basis (`is_estimate`), and DST-aware timezone cutoffs (`--tz`, `--fold`, `--nonexistent`).
- Hardened HTTP client (`vintagelog.http`) and Cloudflare Worker (`worker/worker.js`) with body-read retries after HTTP 200, bounded streaming body reads, terminal `403`/`451` refusal handling (never retried or bypassed), required Worker and OIDC origin allowlists, bounded KV pagination (native list pages, 32-read `kv.get()` cap per response) with continuation cursors, shared 8 MiB wire-byte budget, bounded 15-minute KV overlap cursor, origin-pinned JWKS caching, and exact-ref GitHub OIDC verification.
- CLI (`collect`, `check`, `asof`, `verify`) with `VINTAGELOG_WORKER_URL` fallback, `--allow-partial`, `--fail-on-stale`, CSV `# attribution:` header comments, and JSON `"attribution"`, `"basis"`, and `"is_estimate"` fields on exports.
- Offline synthetic quickstart fixture (`examples/quickstart-store`), redistributable U.S. Treasury Fiscal Data default config (`examples/vintagelog.toml`), opt-in private-store Alternative.me config (`examples/alternative-private.toml`), GitHub Actions workflow template (`examples/collect.yml`), and documentation (`docs/DESIGN.md`, `docs/DEPLOYMENT.md`, `docs/ROADMAP.md`, `SECURITY.md`, `CONTRIBUTING.md`).
