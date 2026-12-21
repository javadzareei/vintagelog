# Deploying vintagelog

This guide walks through deploying scheduled `vintagelog` collection in a GitHub repository, optionally paired with the zero-secret Cloudflare Worker (`worker/worker.js`) for edge collection and GitHub OIDC hand-off.

## 1. Repository and workflow setup

Copy the template workflow and Treasury-only configuration into your data repository. Collection uses POSIX file locking and is supported on Linux and macOS.

```bash
mkdir -p .github/workflows
cp examples/collect.yml .github/workflows/collect.yml
cp examples/vintagelog.toml vintagelog.toml
```

If your data repository does not vendor the `vintagelog` Python package itself, update the install step in `.github/workflows/collect.yml`:

```yaml
- name: Install vintagelog (standard library only, no dependencies)
  run: python -m pip install --no-deps "vintagelog==0.2.0"
```

And update the `--config` path in the collection step to match where you placed `vintagelog.toml` (for example `--config vintagelog.toml`).

### Branch setup and repository permissions

- **Orphan data branch (`vintagelog-data`)**: `examples/collect.yml` keeps collected store files on `vintagelog-data`, separate from your code branch (`main`).
  - Before collecting, the workflow runs `git ls-remote --exit-code --heads origin refs/heads/vintagelog-data` to distinguish a genuinely missing branch (exit `2`, initialized cleanly as an unborn branch) from a transport or authentication failure (any other non-zero exit code, which fails the job immediately).
- **Workflow permissions**: Keep repository-wide default `GITHUB_TOKEN` permissions read-only (`permissions: {}` at top level). The template workflow grants `contents: write` and `id-token: write` solely to the `collect` job. It scopes GitHub authentication to the individual remote-read and push commands. Git checkout state and local Git configuration contain no stored HTTP authorization header.
- **Branch protection**:
  - Require pull requests on `main` so workflow automation cannot push directly to code/config branches.
  - Protect `vintagelog-data` against force pushes and deletions (`allow force pushes: false`) to preserve append-only history, while allowing the collection workflow (via `contents: write`) to push new commits.

## 2. Configuring sources (`vintagelog.toml`)

Use the Treasury-only configuration and matching Worker sources for a public deployment. To collect the Alternative.me Fear & Greed Index, opt in with `examples/alternative-private.toml`, use a private data repository or obtain the provider's permission before publishing raw archives, and preserve the example's attribution in displays and exports. Use a separate Worker namespace if you enable edge collection for that data. [Alternative.me API rules](https://alternative.me/crypto/fear-and-greed-index/) · [Terms](https://alternative.me/terms/)

Each `[[sources]]` entry defines one upstream endpoint and one or more logical `[[sources.series]]` records.

- Required metadata: `id` (safe single-segment path name matching `[A-Za-z0-9_.-]+`, never `.` or `..`), `provider`, `url` (must be `https://` with no embedded credentials), `terms_url`, `attribution`, `parser`, and at least one `[[sources.series]]`.
- Timing and quality fields:
  - `cadence`: `"daily"`, `"monthly"`, `"quarterly"`, or `"snapshot"`.
  - `assumed_lag_hours`: non-negative lag used **only** as an estimate for backfilled history under `basis="assumed"`. Leave it out when you have no evidence for a lag: backfilled rows are then dated from `published_time`, or from the time they were received, never from `event_time`. Set `0` only if values really are public at their `event_time`.
  - `stale_after_hours`: age threshold for flagging a newest live observation with `"stale"` in `issues`.
  - `source_stale_after_hours`: age threshold for `vintagelog check --fail-on-stale`.
  - `deadline_s`: optional limit in seconds on all pages and retries of one source in one run (default `600`). A page that would start after it is not fetched, and the source is reported as failed.
- Bounded pagination: set `pagination = "treasury"`, `max_pages`, and `backfill_max_pages` for paginated APIs such as U.S. Treasury Fiscal Data. Note that `worker/worker.js` fetches only a single configured URL per source without following pagination links; Worker replays cap pagination at 1 page (recording `coverage_truncated` warnings if more pages remain), so use direct runner collection or `--backfill` for multi-page history.
- Custom parsers: use built-in `"altme_fng"` / `"treasury_avg_rates"`, declarative `"json_records"` with `[sources.parser_options]`, a `"my_module:parse_fn"` import path, or a Python entry point in the `"vintagelog.sources"` group.

## 3. Optional Cloudflare Worker and KV setup

The Cloudflare Worker (`worker/worker.js`) runs on a Cron Trigger from a second network location, archives single-request raw HTTP responses in Cloudflare KV, and serves them to GitHub Actions over `GET /runs` authenticated by short-lived GitHub OIDC JWTs. Source fetches stop after one upstream page. The separate `GET /runs` export lists at most one KV page (native page size, up to 1,000 keys) and caps `kv.get()` reads at 32 unread runs per request. Continue while `more` is true, carrying the run ID in `next_cursor` and any opaque `continuation` returned. A page can be empty or contain only unreadable keys. The collector keeps unreadable keys pending for a later pull, and records permanently unsupported runs separately.

### Dedicated KV namespace boundary

> **Security note:** Any GitHub Actions job passing the Worker's OIDC checks can read **all** retained runs stored in that Worker's `VINTAGELOG_KV` binding. Always create a dedicated KV namespace (and Worker deployment) per OIDC audience or dataset trust boundary.

Create a KV namespace in Cloudflare and configure `wrangler.toml`:

```toml
name = "vintagelog-worker"
main = "worker/worker.js"
compatibility_date = "2026-01-01"

[triggers]
crons = ["0 */6 * * *"]

[[kv_namespaces]]
binding = "VINTAGELOG_KV"
id = "<YOUR_KV_NAMESPACE_ID>"
```

### Worker environment variables

All Worker configuration is read from environment variables:

| Variable | Required | Description |
|---|---|---|
| `VINTAGELOG_KV` | Yes | Cloudflare KV namespace binding. |
| `VINTAGELOG_SOURCES` | Yes | JSON array of `[id, url]` or `{id, url, headers?}` objects (unique safe source IDs `[A-Za-z0-9_.-]+`, `https://` only, no credentials). Each entry fetches one URL without pagination. |
| `VINTAGELOG_ALLOWED_ORIGINS` | Yes | JSON array or comma-separated exact `https://` origin allowlist for source fetches (e.g. `https://api.fiscaldata.treasury.gov` for the default workflow). Redirects and private/loopback hosts are refused. |
| `OIDC_REPOSITORY` | Yes | Exact GitHub repository slug (`owner/repo`). |
| `OIDC_REPOSITORY_OWNER_ID` | Yes | Numeric GitHub owner id (`gh api users/<owner> --jq .id` or `gh api orgs/<org> --jq .id`). |
| `OIDC_WORKFLOW_REFS` | Yes | JSON array or comma-separated **exact** protected workflow refs (e.g. `owner/repo/.github/workflows/collect.yml@refs/heads/main`). Prefix matching is not used. |
| `OIDC_REPOSITORY_ID` | Optional | Numeric GitHub repository id (`gh api repos/owner/repo --jq .id`) for rename/recreation protection. |
| `OIDC_JOB_WORKFLOW_REFS` | Optional | Exact `job_workflow_ref` allowlist when invoking shared reusable workflows. |
| `OIDC_AUDIENCE` | Optional | Expected JWT `aud` claim (default: `"vintagelog"`). |
| `OIDC_ISSUER` | Optional | Trusted HTTPS OIDC issuer origin (default: `"https://token.actions.githubusercontent.com"`). |
| `OIDC_MAX_TOKEN_AGE_S` | Optional | Maximum allowed age of the JWT from `iat`, in seconds (clock-skew leeway is `60` seconds). |
| `JWKS_TTL_S` | Optional | JWKS cache TTL in seconds, clamped to `[1, 86400]` (default: `3600`). |
| `KEEP_S` | Optional | KV entry retention TTL in seconds; must be an integer `>= 60` (default: `7776000` = 90 days). Pull more often than this, or runs expire before the collector reads them. |
| `USER_AGENT` | Optional | Custom HTTP `User-Agent` header for upstream fetches. |

### Connecting GitHub Actions to the Worker

1. Set the repository variable `VINTAGELOG_WORKER_URL` in GitHub (`Settings -> Secrets and variables -> Actions -> Variables`) to your Worker's `https://...workers.dev` origin.
2. Configure both exact HTTPS origin allowlists in `vintagelog.toml`, or set the comma-separated repository variables `VINTAGELOG_WORKER_ALLOWED_ORIGINS` and `VINTAGELOG_OIDC_REQUEST_ORIGINS` forwarded by the template. Replace the example hosts with the Worker address and the trusted origin of the runner's `ACTIONS_ID_TOKEN_REQUEST_URL`. The request origin is where the runner sends its request credential. Use the configured runner origin and verify it independently before enabling the workflow. The collector fails before issuing any request when either required list is missing.

   ```toml
   [worker]
   allowed_origins = ["https://vintagelog-worker.example.workers.dev"]
   oidc_request_origins = ["https://oidc-runner.example.com"]
   audience = "vintagelog"
   repository = "your-org/your-repo"
   ```

3. Nonempty allowlist environment variables override the TOML lists for the CLI. Worker URL precedence: `--worker URL` flag > `VINTAGELOG_WORKER_URL` environment variable > `[worker].url` in TOML. Passing `--worker ""` explicitly disables the Worker for a run. When `repository` is configured, `GITHUB_REPOSITORY` is required in the environment and must match before requesting a JWT.

## 4. Operational behavior

- **Store locking and recovery** — Collection and all store writes are supported on Linux and macOS with POSIX advisory locks. Keep each store on a filesystem that supports locking its directory. A collector takes an exclusive lock across recovery, collection, and manifest replacement. A competing collector exits with code 2. As-of readers use a shared lock with a 60-second default wait, configurable with `--read-timeout`, and verify the bytes they read against the committed manifest. Read-only platforms without POSIX locking use manifest verification. When rollback fails, keep the directory named in the error intact so the next writer can recover it before proceeding. GitHub Actions also serializes its collectors using `concurrency.group` in `examples/collect.yml`.
- **Edge-versus-Git acquisition clock**: For Worker-fetched runs, `collected_time`, `first_observed_time`, and `available_time` record when the Cloudflare Worker edge received the HTTP response, while `runs/<YYYY-MM>.jsonl` records `processed_at` when the GitHub Actions job ingested that run into `vintagelog-data`. Consumers that act only after a Git commit lands on `vintagelog-data` should treat `processed_at` (or the Git commit timestamp) as their downstream visibility boundary.
- **Provider refusal behavior (`403` / `451`)**: HTTP `403` and `451` responses are terminal in both Python and the Worker. They are never retried, never worked around, and never retried via direct runner fallback in the same run if the Worker already received a `403` or `451`.
- **Partial success and exit codes**:
  - `0`: every requested due/replayed source produced usable observations (or `--allow-partial` was passed and at least one requested source succeeded) and any configured Worker pull either succeeded or was fully recovered by direct fallback for all requested sources.
  - `1`: one or more requested sources failed transport, parsing, or produced zero usable observations (or all sources failed even with `--allow-partial`), or a configured Worker pull failed without full direct fallback recovery. The workflow commits the failure audit and `status.json` first, then exits `1` to alert operators.
  - `2`: existing store failed `verify_manifest()` before collection, failed consistency checks before finalization, was locked by another writer, or CLI arguments/config were invalid; the workflow refuses to commit over a damaged or locked store.
- **Manifest trust**: `manifest.json` verifies file completeness, byte sizes, SHA-256 digests, JSONL row counts, canonical paths, symlink and leftover `.tmp` refusal, bounded streaming raw gzip body digests, and derived revisions. Authenticate `manifest.json` itself using the external Git commit hash (for example `vintagelog-data@<commit-sha>`).
- **KV eventual consistency**: The landing client pulls with a bounded 15-minute overlap window (`DEFAULT_CURSOR_OVERLAP`) and tracks temporarily unreadable KV keys in `status.json` (`worker.pending_runs` -> `worker.unreconciled_gaps` after 24 hours). Any key whose list visibility lags further than 15 minutes requires a manual `landing.pull(..., after=...)` backfill.

### Optional local Worker smoke test

From the repository root, with Node.js 24+ and Python 3.11+:

```sh
npm --prefix worker/smoke ci --ignore-scripts
npm --prefix worker/smoke test
```

Set `PYTHON` to your Python executable if it is not available as `python`.
This test runs a cron event in Miniflare with an in-memory KV namespace and synthetic provider and
identity responses. It exports the resulting run through `GET /runs` and hands its response to Python's
`landing.pull()` and `landing.replay()`. The successful response and the `403`/`451` refusals are
checked without contacting providers, GitHub, or a deployed Worker. The test uses a local entrypoint
that re-exports the Worker's default handler, so it does not validate the production Wrangler bundle.
The npm install is optional and separate from the dependency-free Worker unit tests.
