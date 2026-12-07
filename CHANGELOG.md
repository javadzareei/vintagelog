# Changelog

All notable changes to `vintagelog` will be documented in this file.

## 0.1.0 — 2026-12-07

- Initial release of `vintagelog` (Python 3.11+ standard-library core plus an optional zero-dependency Cloudflare Worker using standard Web APIs only).
- Append-only Git store layout (`raw/`, `obs/`, `receipts/`, `revisions/`, `runs/`, `status.json`, `quality/`, `manifest.json`) with schema version 3 (backward-compatible reading and verification of schemas 1 and 2), content-addressed deterministic `mtime=0` gzip raw archives, compact confirmation receipts, collision-resistant run IDs, POSIX directory advisory locking (`Store.lock()`), and crash-safe transaction journaling with recoverable rollback.
- Point-in-time query engine (`as_of`, `vintage_as_of`, `daily`) with committed manifest-verified reads (shared POSIX lock with configurable `--read-timeout`), microsecond UTC precision, legacy second-only `+1s` strict eligibility, receipt-ordered revision chains, explicit `observed` vs. `assumed` backfill basis (`is_estimate`), and DST-aware timezone cutoffs (`--tz`, `--fold`, `--nonexistent`).
- Hardened HTTP client (`vintagelog.http`) and Cloudflare Worker (`worker/worker.js`) with body-read retries after HTTP 200, bounded streaming body reads, terminal `403`/`451` refusal handling (never retried or bypassed), required Worker and OIDC origin allowlists, bounded KV pagination (native list pages, 32-read `kv.get()` cap per response) with continuation cursors, shared 8 MiB wire-byte budget, bounded 15-minute KV overlap cursor, origin-pinned JWKS caching, and exact-ref GitHub OIDC verification.
- CLI (`collect`, `check`, `asof`, `verify`) with `VINTAGELOG_WORKER_URL` fallback, `--allow-partial`, `--fail-on-stale`, CSV `# attribution:` header comments, and JSON `"attribution"`, `"basis"`, and `"is_estimate"` fields on exports.
- Offline synthetic quickstart fixture (`examples/quickstart-store`), redistributable U.S. Treasury Fiscal Data default config (`examples/vintagelog.toml`), opt-in private-store Alternative.me config (`examples/alternative-private.toml`), GitHub Actions workflow template (`examples/collect.yml`), and documentation (`docs/DESIGN.md`, `docs/DEPLOYMENT.md`, `docs/ROADMAP.md`, `SECURITY.md`, `CONTRIBUTING.md`).
