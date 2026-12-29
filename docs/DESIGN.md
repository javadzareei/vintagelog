# vintagelog Design & Data Model

This document specifies the storage layout, observation schema (version 3, with backward-compatible reading of versions 1 and 2), time precision and timezone rules, point-in-time query semantics, manifest integrity guarantees, and the optional Cloudflare Worker OIDC hand-off.

## 1. Storage layout

A `vintagelog` store is a plain directory (typically tracked on an orphan Git branch such as `vintagelog-data`):

```text
<store-root>/
  raw/<source>/<YYYY-MM>/<sha256>[-backfill].json.gz   Content-addressed raw HTTP body (deterministic gzip, mtime=0)
  obs/<source>/<YYYY-MM>.jsonl                         Append-only observations, partitioned by month observed
  receipts/<source>/<YYYY-MM>.jsonl                    Compact confirmation receipts for unchanged repeat observations
  revisions/<source>.jsonl                             Value changes derived from obs/ + receipts/ in receipt order
  runs/<YYYY-MM>.jsonl                                 Append-only per-run log (attempts, statuses, counts)
  status.json                                          Current per-source status (usable/transport success, streaks)
  quality/latest.json                                  Machine-readable descriptive quality report
  quality/latest.md                                    Human-readable Markdown quality report
  README.md                                            Generated summary of dataset, sources, and terms
  manifest.json                                        Schema-validated size, SHA-256, JSONL row count, and total
```

### Append-only, write-once, and crash-safe transaction guarantees

- **Content-addressed, write-once raw archives (schema 2+)**: Raw HTTP bodies are stored at `raw/<source>/<YYYY-MM>/<sha256>[-backfill].json.gz` with deterministic gzip (`mtime=0`, empty filename header). If an identical body already exists at that path, its decompressed bytes are verified rather than overwritten; different responses can never overwrite each other even when collected within the same second. Legacy schema-1 stores with run-id filenames (`<run_id>[-backfill].json.gz`) remain readable and verifiable.
- **Collision-resistant run identifiers (schema 2+)**: Both the Python collector and the Cloudflare Worker generate run IDs of the form `YYYYMMDDTHHMMSSZ-<ffffff>-<8hex>` (UTC timestamp with microseconds plus 32-bit random hex suffix), which sort chronologically alongside legacy `YYYYMMDDTHHMMSSZ` IDs without colliding within the same second.
- **Compact confirmation receipts (schema 3)**: Equivalent repeat observations (`value`, `value_norm`, `validation`, and `issues` matching the immediate chronological predecessor) are recorded compactly in `receipts/<source>/<YYYY-MM>.jsonl` referencing `(base_run_id, base_source_order)` and hydrated on read into full observation records. Deduplication happens only when deriving the query view or revision log, so a late out-of-order intervening value never hides a subsequent repeat confirmation.
- **Single-writer advisory lock (POSIX)**: A store supports one writer at a time on POSIX systems (Linux, macOS). `Store.lock()` (acquired automatically by `collect.run()`, `collect.process()`, `Store.transaction()`, and direct store writes) takes a non-blocking exclusive POSIX advisory lock (`fcntl.flock` on the store directory descriptor) across the full recover/verify → collect → finalize critical section, with per-thread reentrancy and fork safety, failing cleanly with `StoreIntegrityError` (CLI exit code `2`) if another writer or reader holds the lock or if POSIX `fcntl` is unavailable. Legacy `.vintagelog.lock` files remain excluded from manifest tracking.
- **On-disk transaction journal and crash recovery (schema 3)**: Collection entry points (`collect.run`, `collect.process`) and `Store.commit_source_obs` record pre-images under `.vintagelog-txn/` before modifying store files and catch `BaseException` (including `KeyboardInterrupt`). Rollback keeps the journal and all backups in `.vintagelog-txn/` until every file restore finishes and the restored `manifest.json` verifies; if a restore fails partway or an interruption bypasses in-process cleanup, `Store.recover_if_needed()` retries recovery automatically at the next writer entry point while preserving fail-closed rejection for unrelated corruption.
- **Writes reach the disk in order**: every store file, transaction journal entry and backup is written to a temporary file, flushed with `fsync`, renamed into place, and its directory flushed before the next write starts. New directories and removals (rolled-back files, the finished `.vintagelog-txn/`) are flushed the same way, so after a power loss the journal on disk always describes the files on disk. Raw archives are linked into place; where the filesystem refuses hard links (`EPERM`, `EXDEV`, `ENOTSUP`), the archive is created in place, and an archive that already exists is accepted only when it holds the same body. `manifest.json` takes each file's size, digest and row count from a single read.
- **One record per key**: each `(run_id, source_order)` pair appears once per source across observations and receipts. Reads raise `StoreIntegrityError` and `vintagelog verify` reports a duplicate. A collection that reuses a run id must carry the same value for each record it already stored; a different value is refused instead of being dropped as a repeat. Legacy schema-1 rows have no `source_order`, so all rows of one schema-1 run share `(run_id, 0)`; they are exempt from this check, and a later repeat of a value from a multi-row schema-1 run is stored as a full observation rather than a receipt.

## 2. Observation record schema

Every line in `obs/<source>/<YYYY-MM>.jsonl` is a canonical JSON object (sorted keys, UTF-8). Current schema version is `3`; readers and verifiers continue to accept schema version `1` and `2` records.

| Field | Type | Description |
|---|---|---|
| `schema` | `int` | Schema version (`3`; legacy `1` and `2` supported on read). |
| `dataset` | `str` | Dataset identifier from configuration. |
| `source` | `str` | Source id from configuration. |
| `provider` | `str` | Human-readable provider name. |
| `endpoint` | `str` | HTTPS URL fetched for this observation, with the values of credential query parameters replaced by `REDACTED`. |
| `series` | `str` | Logical series identifier (e.g. `altme.fng`, `ust.avg_rate.bills`). |
| `asset` | `str` | Asset, entity, or domain tag associated with the series. |
| `event_time` | `str` | UTC ISO-8601 instant that the value refers to (preserves subseconds whenever non-zero). |
| `reference_period` | `str \| null` | Optional calendar or macro reference period (e.g. `2026-Q3`, `2026-10`, `2026-11-06`). |
| `published_time` | `str \| null` | UTC ISO-8601 instant the provider states it published the value, if reported. |
| `collected_time` | `str` | UTC ISO-8601 instant with microsecond precision (`.ffffffZ`) when the response was received. |
| `first_observed_time` | `str` | First UTC ISO-8601 microsecond instant this collector saw this state (value, normalised value and unit, validation and issues). |
| `available_time` | `str` | Earliest instant a live consumer could have known this row. Always equals `first_observed_time`, never earlier. |
| `assumed_available_time` | `str` | **Estimate for historical analysis only** (see rules below). |
| `vintage_time` | `str \| null` (optional) | UTC ISO-8601 instant when a provider originally published an imported vintage; must not be later than `first_observed_time`. Omitted or `null` on collected rows. |
| `backfill` | `bool` | `true` for explicit backfill requests or older valid rows in a multi-row response; `false` for live newest valid observations and failed rows. |
| `backfill_provenance` | `str \| null` | Schema 2: `"explicit_backfill"`, `"historical_in_batch"`, or `null` for live/failed rows. |
| `unit` | `str` | Raw provider unit (e.g. `percent`, `index_0_100`). |
| `value` | `Any` | Raw value as returned by the provider. |
| `unit_norm` | `str` | Normalized unit (e.g. `fraction`, `index_0_100`). |
| `value_norm` | `float \| null` | Normalized numeric value (`float(value) * scale`), or `null` if validation failed. |
| `freshness_s` | `float` | Seconds between `published_time` (or `event_time`) and `collected_time`. |
| `validation` | `str` | `"ok"`, `"warn"`, or `"fail"`. Failed rows remain stored for auditability and are excluded from queries by default. |
| `issues` | `list[str]` | Validation failure and warning codes (`missing_or_not_numeric`, `out_of_range[...]`, `event_in_future`, `stale`, `published_before_event`, `published_after_received`, `clock_skew`). |
| `revises` | `dict \| null` | Predecessor metadata (`{"value": ..., "first_observed_time": ...}`) computed in canonical receipt order; queries only expose predecessors knowable at the query instant. |
| `validation_change` | `dict` (optional) | Schema 2: recorded when the same value transitions validation state (e.g. `"fail"` to `"ok"`), preserving `previous_validation`, `previous_issues`, and `previous_first_observed_time`. |
| `raw` | `dict` | `{"path": "<rel>", "sha256": "<hex>"}` pointing to the archived raw payload and its uncompressed body SHA-256. |
| `run_id` | `str` | Collision-resistant UTC run identifier (`YYYYMMDDTHHMMSSZ-<ffffff>-<8hex>`, or legacy `YYYYMMDDTHHMMSSZ`). |
| `source_order` | `int` | Schema 2: 0-based index within the source's parsed list for deterministic receipt-order tie-breaking (defaults to `0` for schema 1). |
| `collector_commit` | `str \| null` | Collector repository commit hash (e.g. `GITHUB_SHA`), if available. |
| `extra` | `dict` | Additional provider-specific metadata (such as `next_update_time` or classification labels). |

## 3. Time-field rules, precision, and anti-look-ahead invariants

### Subsecond precision and parsed UTC comparisons

- Receipt instants (`collected_time`, `first_observed_time`, `available_time`, `received_at`) and decision instants (`decision_time`, `known_from`) are stored with microsecond precision (`.ffffffZ`). The Cloudflare Worker's clock counts whole milliseconds and reports `.sssZ`; the collector stores a Worker `received_at` as the end of that millisecond (`.sss` + 1 ms), so a Worker receipt is never known before the response arrived. Older Workers padded the value to `.sss000Z`; those values are treated the same way. A fraction with non-zero digits after the third is kept as given.
- All comparisons parse timestamps into UTC `datetime` instants rather than comparing raw strings. Offset ISO-8601 inputs (such as `2026-01-02T11:00:00-01:00`) are converted to UTC before comparison.
- **Strict-mode rule for second-only rows (schema 1 / legacy)**: A stored row whose receipt or availability timestamp lacks fractional seconds (e.g. `2026-01-02T12:00:00Z`) may have been floored from a later subsecond instant within that second. In strict mode (`basis="observed"`, and for revision gating under `basis="assumed"`), such rows become eligible at the **next whole second** (`parsed + 1s`). Rows stored with explicit fractional seconds (including `.000000Z`) are eligible at their exact parsed UTC instant.

### Live observations vs. backfilled history

When a source returns a batch of observations at `received_at`:

1. Negative or non-finite `assumed_lag` values are rejected at configuration and `Source` construction time. A source that sets no `assumed_lag` has none: its backfilled rows are not dated from `event_time` at all (rule 5).
2. Live vs. backfill classification is decided **per series from valid rows only**: one invalid row (such as a future-dated `event_in_future` record) cannot become the batch maximum or reclassify valid live rows as backfill.
3. A row is marked `backfill = true` **only** when either:
   - the run explicitly fetched `source.backfill_url` (`backfill_provenance = "explicit_backfill"`), or
   - the row is a valid older historical entry (`event_time < valid_newest_for_series`) in a multi-row response (`backfill_provenance = "historical_in_batch"`).
4. A genuinely delayed live newest valid observation (`received_at - event_time > source.stale_after`) is flagged with `"stale"` in `issues`, **not** marked as `backfill = true`: its `assumed_available_time` remains `received_at` so a live publication outage is never silently backdated.
5. For `backfill = true` rows, explicit `published_time` (when present) acts as a lower bound on assumed availability:
   `assumed_available_time = min(max(event_time + source.assumed_lag, published_time), received_at)`.
   When the source sets no `assumed_lag`, `event_time` is no evidence of when a value was public, so
   `assumed_available_time = min(max(event_time, published_time), received_at)`, or `received_at` when there is no `published_time`.
   Contradictory provider clocks (`published_time < event_time` or `published_time > received_at`) are flagged with `"published_before_event"` and `"published_after_received"` in `issues`.
6. `available_time` is **always** `first_observed_time` (never backdated).

### Receipt-ordered revisions and validation-state evidence

- Receipts are immutable evidence ordered canonically by `(parse_utc(first_observed_time), run_id, source_order)`.
- When collecting a candidate observation at key `K`, deduplication compares only against the immediate chronological predecessor `<= K`:
  - An earlier out-of-order receipt (for example from a delayed Worker run) is **never** dropped as a duplicate of a later receipt.
  - A change in validation state for the same value (for example `"fail"` due to `event_in_future` becoming `"ok"` after the event passes) is stored as new timestamped evidence with `validation_change` metadata rather than dropped as unchanged.
- Original vs. revision status, duplicate skipping, and predecessor `revises` metadata are computed in canonical receipt order both when deriving `revisions/<source>.jsonl` and during queries. A query at instant `t` only exposes `revises` metadata for predecessors knowable at `t`.

### Point-in-time query semantics (`vintagelog.load`)

All query functions and ISO timestamp parsers (including `json_records` with `event_time_format = "iso"` and `published_time_field`) reject naive `datetime` objects and naive ISO-8601 strings (`ValueError` / `ParseError`) to eliminate host-timezone bugs; `event_time_format = "date"` explicitly maps `YYYY-MM-DD` calendar dates to `00:00:00Z` UTC.

For any query instant `t` (UTC):

- **`basis="observed"`** (strict forward evaluation):
  - `known_from(row) = max(strict_eligible_at(available_time), strict_eligible_at(first_observed_time))`.
  - Strict queries never return a value before the instant it was first received.
- **`basis="assumed"`** (**estimate for historical analysis only**):
  - Clearly labelled as an estimate (`basis="assumed"`, `is_estimate=True` in `as_of()`, `vintage_as_of()`, and `daily()` outputs; `"observed"` queries set `is_estimate=False`, and `"vintage"` sets `is_estimate=True`); a lag alone cannot prove which vintage was public at an earlier instant.
  - For an original (initial receipt in receipt order) row: `known_from(row) = max(assumed_available_time, min(published_time, first_observed_time))` (when `published_time` is present; otherwise `assumed_available_time`).
  - For any subsequent receipt of the same event (either a value revision or a validation-state transition in canonical receipt order): `known_from(row) = max(assumed_available_time, strict_eligible_at(first_observed_time))`. Revisions and later validation-state transitions are never projected backward before their own receipt.
- **`basis="vintage"`** (**estimate for historical analysis only**):
  - Uses optional `vintage_time` as `known_from(row)` for both original rows and revisions, so imported historical vintages become visible at the provider's release instant while `basis="observed"` stays strictly tied to receipt time.
  - Rows without `vintage_time` fall back to the `basis="assumed"` rules above, allowing mixed stores of imported history and live collection.
  - When an event contains any row with `vintage_time`, rows for that event are ordered by their knowledge time (breaking ties by canonical receipt order) before collapsing equivalent consecutive states and computing `revises`.
  - The latest `vintage_time` wins, whatever the order of the import was: older vintages can be imported after newer ones, and `verify` accepts that.
  - A later receipt of the same value without `vintage_time` counts from its own receipt. It can bring a value back after an imported release in between, but it never makes the value known earlier.
  - `revises` shows no time after `t`. The predecessor's `first_observed_time` is `null` when it was imported after `t`, and its `vintage_time`, if it has one, is given next to it. `validation_change` follows the same order and rule (`previous_first_observed_time`, `previous_vintage_time`). The row's own receipt times stay as they are, also when they are after `t`.
  - The stored links name the predecessor in receipt order. When that predecessor is not among the rows, for example because it failed validation, a row with `vintage_time` shows no predecessor: it may have come out first.
  - Clearly labelled as an estimate (`basis="vintage"`, `is_estimate=True` in `as_of()`, `vintage_as_of()`, `daily()`, and `vintagelog.pandas.as_of_join()` outputs).

Given eligible rows (`known_from <= t`):

- Receipts are equivalent only when their whole state matches: `value`, `value_norm`, `unit_norm`, `validation` and `issues`. A receipt that changes only the normalised value or unit (for example after a `scale` or `unit_norm` change in the config) is a new state that queries return from its own receipt time. Values are compared by JSON type as well as content, so `true`, `1` and `1.0` are different values and a change between them is a revision.
- Eligibility is evaluated before equivalent eligible receipts are collapsed, so a precise confirmation remains visible even beside an earlier legacy second-only receipt whose `+1s` strict guard has not yet opened (while full receipt order still identifies revisions under `basis="assumed"`).
- **Committed queries**: `load.rows()`, `vintagelog asof` and `vintagelog check` (including its run history) materialize a manifest-verified snapshot, taking a shared POSIX directory lock bounded by `read_timeout` (CLI `--read-timeout`, default `60` seconds) when POSIX locking is available, hashing the exact bytes read for each consumed observation, receipt, and status file against `manifest.json`, and retrying once on a transient digest mismatch before raising `StoreIntegrityError`. On platforms without POSIX `fcntl`, read-only queries still verify every consumed file against the committed manifest.
- `vintage_as_of(rows, t, basis)` returns, per parsed UTC `event_time`, the latest eligible row in canonical receipt order with query-eligible `revises`, `basis`, and `is_estimate` metadata, sorted ascending by UTC `event_time`.
- `as_of(rows, t, basis)` returns the last element of `vintage_as_of(rows, t, basis)`, or `None`.

### Daily cutoffs and daylight saving time (`load.daily`)

`daily(rows, start, end, decision_time, basis, *, nonexistent="shift_forward")` evaluates `as_of()` once per calendar day at the required `decision_time`:

- A naive `datetime.time` is interpreted as UTC.
- A timezone-aware `datetime.time` (including date-dependent IANA `ZoneInfo` zones such as `ZoneInfo("Europe/Paris")`) is combined with each calendar date `d` **before** resolving `utcoffset()`, so summer and winter offsets are resolved for that exact date.
- **Ambiguous local times (DST fall-back folds)**: `decision_time.fold` is preserved (`fold=0`, the default, selects the earlier occurrence; `fold=1` selects the later occurrence). In the CLI, pass `--fold 0` or `--fold 1` alongside `--daily-at` and `--tz`.
- **Nonexistent local times (DST spring-forward gaps)**: controlled by `nonexistent` (CLI `--nonexistent`):
  - `"shift_forward"` (default): resolves to the exact first valid instant immediately after the gap (e.g. `2026-03-29 02:30 Europe/Paris` -> `2026-03-29T01:00:00.000000Z`, which is `03:00:00 CEST`).
  - `"shift_backward"`: resolves to one microsecond before the transition (`2026-03-29T00:59:59.999999Z`, `01:59:59.999999 CET`).
  - `"raise"`: raises `ValueError` (CLI exits `2` with a concise error on `stderr`).

## 4. Reliability, boundary validation, pagination, and usable-data tracking

- **HTTP transport isolation and body-read retries**: `vintagelog.http.fetch()` and `worker/worker.js` retry transient network errors (including `urllib.error.URLError`, `TimeoutError`, `OSError`, `http.client.HTTPException` such as `IncompleteRead`, and rejected `arrayBuffer()` body reads after HTTP 200), HTTP 429 and 5xx responses with bounded exponential backoff while preserving the HTTP status in attempt diagnostics. A `Retry-After` of up to 60 s (`max_wait_s` in Python) is waited for; a longer one ends the retries for that source in that run rather than being retried early. Each source also has a deadline across all its pages and retries (`deadline_s`, default 600 s), and every attempt's timeout is cut to the time left. Both implementations run the shared cases in `worker/fetch-policy-vectors.json`. HTTP 403 and 451 are terminal refusals: never retried, never worked around, and never bypassed via direct fallback when reported by the Worker in the same run.
- **Boundary validation and storage-error isolation**: Source identifiers must match `[A-Za-z0-9_.-]+` (excluding `.` and `..`). External source payloads, plugin request builders/parsers, TOML configuration bounds (`scale`, `lo <= hi`, finite non-negative staleness thresholds, `schedule_minutes` in `0..1439`, valid cadences), and Worker run/source records are validated for shape, types, strict JSON serializability (`allow_nan=False`), and timestamp/chronology invariants at the boundary. Data and plugin errors become per-source failures so independent sources continue and the run log (`runs/*.jsonl`) is written; storage errors (`OSError`, `StoreIntegrityError`) and `BaseException` interrupts roll back uncommitted updates and abort finalization so `manifest.json` never blesses a partial write.
- **Bounded pagination and coverage warnings**: Paginated sources (such as Treasury Fiscal Data via `pagination = "treasury"`) enforce same-origin HTTPS pagination bounded by `max_pages` (live) and `backfill_max_pages` (backfill). Every page is archived individually with per-page raw provenance (`raw_pages` on the run entry and `raw` on each observation), and stopping early at the page cap records coverage metadata and emits a `coverage_truncated` warning.
- **Usable-data success vs. transport success**: `collect_source()` records `transport_ok` separately from `usable_ok` (`n_usable > 0`, i.e. at least one parsed observation passed validation). In `status.json`, `last_transport_ok` tracks HTTP/parse success while `last_usable_ok` (and `last_ok`) track usable-data success and drive `due_here()` fallback and staleness checks. `vintagelog collect` exits `1` when any requested source produces no usable data (use `--allow-partial` to exit `0` on partial success when at least one source succeeds) or when a configured Worker pull fails without being recovered by direct fallback for all requested sources. `vintagelog check --fail-on-stale` treats configured sources with no usable success (`never_collected_sources`, `never_succeeded_sources`) as stale.
- **Chronological failure streaks**: `update_status()` derives `last_ok`, `last_usable_ok`, `last_transport_ok`, `last_error`, and `consecutive_failures` from outcomes sorted chronologically by `(parse_utc(at), run_id)`, merging persisted `runs/` with recorded outcomes.
- **Environment attribution**: `fetched_by` is derived from the runtime environment (`github-actions` when `GITHUB_ACTIONS=true`, `worker` for Worker-ingested runs or `VINTAGELOG_FETCHED_BY=worker`, and `local` otherwise).

## 5. Manifest integrity and trust model (`Store.verify_manifest`)

`write_manifest()` records every regular file in the store (excluding `.git/`, `.vintagelog-txn/`, `.vintagelog.lock`, `manifest.json`, and `*.tmp`) with its byte length, SHA-256 hash, non-empty line count (for `.jsonl` files), and `total_bytes`, and refuses to follow or hash symlinks.

`verify_manifest()` checks all of the following and returns clear verification error strings (never raising a traceback on malformed manifests or malformed observation/receipt logs):

1. **Incomplete transaction check**: flags any leftover `.vintagelog-txn/` directory until recovery runs.
2. **Manifest schema and field types**: root must be a JSON object with valid `dataset`, `schema_version` (`1`, `2`, or `3`), timezone-aware `generated_at`, `collector_commit` (`str | null`), integer `total_bytes`, and `files` map where every entry has non-negative integer `bytes`, 64-hex `sha256`, and mandatory integer `rows` for every `.jsonl` file.
3. **Per-file integrity and totals**: missing files, changed byte sizes or SHA-256 digests, `.jsonl` row-count mismatches, and `total_bytes` mismatch against the sum of listed file sizes.
4. **Path safety, symlinks, and completeness**: requires canonical relative POSIX keys (rejecting absolute paths, `..`, `./`, `//`, and backslashes), rejects symlinks anywhere in the store without following them, flags leftover `*.tmp` files, and flags any unlisted regular file on disk.
5. **Raw archive provenance, receipt back-references, and `vintage_time`**: verifies via bounded streaming gzip decompression (capped at `MAX_RAW_DECOMPRESSED_BYTES = 8 MiB`) that every observation row in `obs/`, every compact confirmation receipt in `receipts/` (plus its `(base_run_id, base_source_order)` target in `obs/`), and every source entry (including paginated `raw_pages`) in `runs/` references a listed raw `.json.gz` archive whose decompressed body SHA-256 matches the recorded digest. Optional `vintage_time` on observations and receipts must be a timezone-aware ISO-8601 instant no later than `first_observed_time`.
6. **Revision log consistency**: verifies that every `revisions/<source>.jsonl` matches the revision log deterministically derived from `obs/<source>/*.jsonl` plus `receipts/<source>/*.jsonl`.

### Pre-collection guard, recovery, missing stores, and external trust anchor

- `collect.run()` and `collect.process()` acquire `Store.lock()`, call `Store.recover_if_needed()` to clean up or roll back any `.vintagelog-txn/` transaction left by an interrupted write, then verify any existing store with `verify_manifest()` **before** collecting, and `finalize()` verifies raw/receipt/revision consistency before writing `manifest.json`. An unrelated damaged store (or lock contention) raises `StoreIntegrityError` (CLI exit code `2`) rather than silently regenerating `manifest.json` over missing or corrupted files.
- **Missing `--store` directory**: `vintagelog verify --store <missing>` exits `1` (`manifest.json missing`). `vintagelog check` and `vintagelog asof` treat a missing store directory as empty (exit `0`, empty report / `null`) and print a `warning: store directory does not exist:` notice to `stderr` so path typos do not go unnoticed.
- **Trust anchor**: `manifest.json` detects accidental corruption and uncoordinated edits, but because it lives inside the same directory, authenticating `manifest.json` itself requires an external trust anchor such as a trusted (or signed) Git commit hash (`vintagelog-data@<sha>`).

## 6. Optional Cloudflare Worker & GitHub OIDC hand-off

`worker/worker.js` fetches HTTPS URLs listed in `VINTAGELOG_SOURCES` on its Cron Trigger after validating safe unique source IDs and every URL against `VINTAGELOG_ALLOWED_ORIGINS` (rejecting embedded URL credentials, disallowed/private hosts including trailing-dot `localhost.` and IPv6 `fe80::/10`/`fc00::/7`, and all HTTP redirects) and stores unparsed raw responses (schema 2, millisecond timestamps, collision-resistant run IDs) in `VINTAGELOG_KV` with a 90-day TTL (configurable via `KEEP_S`, which must be an integer `>= 60`).

- **Single-page Worker fetches**: `worker/worker.js` fetches one configured URL per source and does **not** follow pagination links. When `ingest_worker_run()` replays a paginated source (`max_pages > 1`), pagination is capped to 1 page while still recording `coverage` metadata and `coverage_truncated` warnings whenever `next_page` reports remaining pages. Use direct runner collection (`vintagelog collect` or `--backfill`) to fetch multi-page history.

### Shared wire-byte budget, overlap cursor, and gap monitoring

- **Deliverable source size**: the Worker reads up to 8 MiB per response, but a raw body must be smaller than 6 MiB to fit after base64 encoding. The exact maximum is `3 * floor(remaining_bytes / 4)` bytes, where the remaining 8 MiB budget excludes the JSON envelope (including space for a fully escaped continuation), run metadata, and other encoded sources. Before storing a run, the Worker drops the largest bodies first until it fits, marking each affected source with `response too large to deliver`. Smaller sources retain their original order and data.
- **Wire-byte budget and bounded KV pagination**: `vintagelog.http.MAX_BYTES` and `worker/worker.js` `MAX_WIRE_BYTES` share an 8 MiB (8,388,608-byte) wire budget. Each `GET /runs` request performs at most one KV `list` call at Cloudflare KV's native page size (`KV_LIST_LIMIT = 1000`) and caps `kv.get()` reads at 32 unread runs per response (`MAX_READ_KEYS = 32`), returning `next_cursor`, an opaque `continuation` token when more KV keys remain, and `more`, while checking the final encoded UTF-8 reply byte length after any compaction across `runs`, `unsupported`, and `unreadable_runs` (and `vintagelog.landing.pull()` caps pulls at `MAX_PAGES = 100` response pages). If a single stored run exceeds the budget or contains corrupt KV JSON (`reason: "corrupt_json"`), the Worker reports it in `unsupported` with its `run_id` rather than throwing HTTP 500 or blocking subsequent healthy runs, and Python records the unsupported run in `runs/` and `status.json`.
- **Bounded overlap cursor and durable seen IDs**: Because KV listings can expose a newer run before an older run becomes visible or readable, the landing client sends `after` shifted backward by a bounded overlap window (`DEFAULT_CURSOR_OVERLAP = 15 minutes`) before the highest seen `run_id` (and pending runs can only move the cursor earlier, never forward past `prev_high_water`) and deduplicates against durable run IDs in `runs/`. Keys listed by KV whose values temporarily return `null` are reported in `unreadable_runs`, tracked in `status.json` (`worker.pending_runs`) for up to `DEFAULT_PENDING_HORIZON` (24 hours), and moved to `worker.unreconciled_gaps` if still unreadable beyond the horizon. Remaining gap risk: a run whose `run_id` appears in KV strictly earlier than `high_water - overlap` after a newer run was already ingested—without ever appearing in `unreadable_runs`—lies outside the automatic overlap window and requires a manual cursor pull.
  At the landing response cap, the collector ingests the validated prefix and reports the pull as incomplete.
  When the prefix contains durably stored runs (including already-known or recorded unsupported runs),
  `status.json` holds the last such `worker.resume_after` run ID for the next pull.
  This defers overlap and pending-run reconciliation until the backlog scan finishes without a cap; an explicit
  backfill overrides the resume cursor. A cap without any such run cannot advance it. Normal overlap, pending
  recovery and the existing late-visibility limitation apply again after catch-up.

### Edge-versus-Git acquisition clock and Worker URL precedence

- **Edge-versus-Git acquisition clock**: For direct runner collections, `collected_time`, `first_observed_time`, and `available_time` record when the local or GitHub Actions process received the HTTP response. For Worker-fetched runs, those fields record when the **Cloudflare Worker edge** received the HTTP response, while `runs/<YYYY-MM>.jsonl` records `processed_at` when the GitHub Actions job ingested that run into the Git store (`vintagelog-data`). Downstream consumers that act only once a commit lands on the Git branch should use `processed_at` (or the Git commit timestamp) as their Git-branch visibility boundary.
- **CLI Worker URL precedence**: `vintagelog collect` resolves the Worker base URL in strict order: `--worker URL` flag (pass `--worker ""` to disable) > `VINTAGELOG_WORKER_URL` environment variable > `[worker].url` in TOML config.

### Export attribution and basis labels

`vintagelog asof` and `vintagelog check` carry source attribution resolved from `status.json` (and optional `--config` or observation metadata) into every downstream export:

- JSON outputs (`vintagelog asof --at ...`, with or without `--history`) include `"attribution"`, `"basis"`, and `"is_estimate"` fields on every returned observation object; `vintagelog check --format json` includes `"attribution"` per series.
- Daily CSV exports (`vintagelog asof --start ... --end ... --daily-at ...`) use uniform LF (`\n`) line endings, emit `# attribution: ...` header comment line(s) immediately before the CSV column header (downstream readers should skip `#` comment lines, e.g. `pandas.read_csv(..., comment="#")` or filtering lines starting with `#` before `csv.DictReader`), and include `basis` and `is_estimate` columns; `vintagelog check` Markdown reports include an `Attribution:` summary and deterministic sorted dictionary keys.

### OIDC authentication and credential hygiene

1. **Required origin allowlists, pre-mint validation, and no redirects**: `collect.process()` requires nonempty HTTPS origin allowlists for both the Worker (`worker.allowed_origins`) and GitHub OIDC token requests (`worker.oidc_request_origins`), validating the Worker URL *before* requesting a GitHub OIDC JWT and failing before issuing any request if either list is missing. When `worker.repository` is configured, `GITHUB_REPOSITORY` is required in the environment and must match. Both credentialed calls (`github_oidc_token()` and `landing.pull()`) refuse all HTTP redirects so each bearer token only ever goes to its intended origin.
2. **Strict JWT and claim verification**: `worker/worker.js` enforces RS256 (`RSASSA-PKCS1-v1_5` SHA-256), finite `NumericDate` checks on `exp`, `nbf`, and `iat` (malformed `nbf`/`iat` rejected; 60-second clock-skew leeway), optional `OIDC_MAX_TOKEN_AGE_S`, exact `iss`, `aud`, `repository`, `repository_owner_id`, optional `OIDC_REPOSITORY_ID`, exact-match `OIDC_WORKFLOW_REFS` (no prefix matching), and optional exact-match `OIDC_JOB_WORKFLOW_REFS` (`job_workflow_ref` for reusable workflows). Missing required OIDC settings fail closed (`503`).
3. **JWKS origin pinning and rate-limited refresh**: The Worker derives the JWKS URL strictly from the validated HTTPS `OIDC_ISSUER` origin (`/.well-known/jwks`), refuses redirects, enforces timeouts and a 256 KiB size limit, validates at least one RS256-eligible RSA JWK before caching (`JWKS_TTL_S`, clamped to `[1, 86400]`), coalesces concurrent in-flight fetches, and rate-limits forced refreshes on unknown `kid` with a 60-second cooldown.
4. **KV exposure boundary**: Any authorized job passing the Worker's OIDC checks can read all retained runs stored in `VINTAGELOG_KV`. Use a dedicated KV namespace (and Worker deployment) per OIDC audience or trust boundary.
5. **Replay verification**: `vintagelog.landing.replay()` validates Worker record shapes, timestamps, and base64/SHA-256 body digests and verifies that the Worker's fetched URL matches the configured source URL before replaying through `collect_source()`.

