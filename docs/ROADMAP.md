# vintagelog Roadmap

This roadmap tracks planned improvements and self-contained **good first issues** for outside contributors.

## Near-term ideas (good first issues)

### 1. Document and smoke-test Worker deployment end to end
Building on [the deployment guide](DEPLOYMENT.md) and `worker/worker.test.mjs`, add an optional local Wrangler/Miniflare smoke-test script (with local fixtures) that verifies authorized `GET /runs` pagination, `403`/`451` provider refusal handling, and Python `landing.pull()` / `replay()` round-trips without hitting external networks.

### 2. Audit additional open-terms example data sources and coverage
Record each candidate provider's collection, archival, attribution, and redistribution conditions, expand `examples/` with safely redistributable public macroeconomic feeds (such as ECB SDMX, Bank of England, or BIS bulk endpoints), and add multi-page pagination fixtures alongside the existing U.S. Treasury Fiscal Data source.

### 3. Add publication calendars to freshness checks
`vintagelog.quality` currently evaluates missing days on calendar days for `daily` series and fixed hour thresholds for staleness. Allow sources to declare expected weekdays, exchange/central-bank holidays, and release windows while keeping the calendar-day default, and cover skipped holidays and late releases in tests.

### 4. Add a revision inspection command (`vintagelog revisions`)
Inspect the receipts for one event with `vintagelog revisions --store DIR --series ID --event-time TIMESTAMP`. Show receipt order, eligibility at an optional historical cutoff, value revisions and validation-state changes in stable JSON or CSV. Use the synthetic store to show how a late revision changes a vintage.

### 5. Indexed lookups / SQLite or DuckDB query cache for `as_of`
`Store.observations()` and `load.as_of()` currently scan JSONL files linearly. Multi-year high-frequency stores would benefit from an optional local read-only index (for example a rebuildable SQLite cache using the Python standard library's `sqlite3`, or an optional DuckDB adapter) keyed by `(series, event_time, available_time)` that stays out of Git.

### 6. Optional pandas / Polars export helpers
Provide an optional export helper module (keeping the core package standard-library-only) or additional CLI output formats (Parquet / NDJSON / Arrow IPC) so researchers can load `daily()` and `vintage_as_of()` outputs directly into pandas or Polars DataFrames with typed UTC timestamps and preserved attribution.

### 7. Multi-store compaction and manual KV backfill tooling
Add CLI utilities to merge two independent stores deterministically (deduplicating identical observations while preserving earliest `first_observed_time` and recomputing derived revisions), verify Git commit provenance across runs, and replay manual Worker `after=` cursors for KV keys that become visible beyond the automatic 15-minute overlap window.
