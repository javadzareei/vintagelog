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
  run: python -m pip install --no-deps "vintagelog==0.5.0"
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
- API key in a header: `headers` holds values that anyone may read. Put a key into an environment variable and name the variable in `headers_env`; see [API keys](#api-keys).
- Credentials in the URL: use a header if the provider accepts one. Some providers accept an API key only as a query parameter. The request is sent with it, but the stored `url` and `endpoint` values and the error messages hold `REDACTED` in its place. This happens by itself for common names (`key`, `token`, `secret`, `password`, `app_id`, `app_key`, `access_key`, `access_token`, `client_secret`, `signature` and similar ones, see `CREDENTIAL_PARAMS` in `vintagelog/redact.py`, and every name that ends in `api_key`; case, `-` and `_` do not matter). Name any other parameter that holds a key, for example `redact_params = ["UserID"]`. A name that is not in `url` or `backfill_url` is refused as a misspelling (with a request builder or paginator it is only a warning). In the Worker's `VINTAGELOG_SOURCES`, list the names that are in the Worker's own `url`: each side redacts only what it knows, and the Worker refuses its whole configuration when a name is not in that `url`. The check that a Worker fetches the configured URL does not see redacted values, so after a change of such a value update the Worker too. A Worker record is refused when a `;` follows the credential in the collector's URL, because the check would not see what comes after it: separate parameters with `&`. Not covered are a key in the URL's path, a key inside a percent-encoded URL that is itself a parameter value (name that outer parameter), a key that the provider repeats in its response body (raw bodies are archived unchanged), and the configuration file itself, so do not commit a real key to a repository that others can read.
- Bounded pagination: set `pagination = "treasury"`, `max_pages`, and `backfill_max_pages` for paginated APIs such as U.S. Treasury Fiscal Data. Note that `worker/worker.js` fetches only a single configured URL per source without following pagination links; Worker replays cap pagination at 1 page (recording `coverage_truncated` warnings if more pages remain), so use direct runner collection or `--backfill` for multi-page history. A next-page URL longer than 8,192 characters is refused.
- Custom parsers: use built-in `"altme_fng"` / `"treasury_avg_rates"`, declarative `"json_records"` with `[sources.parser_options]`, a `"my_module:parse_fn"` import path, or a Python entry point in the `"vintagelog.sources"` group.

### API keys

The configuration file normally lives in Git, so it names the environment variable and not the key:

```toml
[[sources]]
id = "example"
headers = { Accept = "application/json" }
headers_env = { X-Api-Key = "EXAMPLE_API_KEY" }
```

In GitHub, add the key as a repository secret (`Settings -> Secrets and variables -> Actions -> Secrets`) and pass it to the step "Collect observations" of the workflow, and to no other step:

```yaml
- name: Collect observations
  env:
    EXAMPLE_API_KEY: ${{ secrets.EXAMPLE_API_KEY }}
```

- The table takes the name of the variable (capital letters, digits and underscores), never the key itself: the name of a missing variable stands in the stored error. The variable holds the whole header value. For `Authorization`, that is `Bearer <key>` including the first word.
- It is read when a request is made. `check`, `asof`, `revisions` and `verify` work without it, and so does storing a Worker run. If it is missing or empty, that source fails with an error that names the variable, and the other sources go on.
- The value is not written to the store or printed. It is sent to the host of `url`, and with `--backfill` to the host of `backfill_url`; no redirect or next-page link takes it to another one. A response body is archived unchanged, so check that the provider does not repeat the key in it.
- Keep keys out of `url`. Request URLs are stored with the data, and only the parameters described above are redacted.
- The Worker does not read `headers_env`. Give it the header in its own `VINTAGELOG_SOURCES`, and store that variable as an encrypted secret (`npx wrangler secret put VINTAGELOG_SOURCES`) instead of writing it to `wrangler.toml`.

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
| `VINTAGELOG_SOURCES` | Yes | JSON array of `[id, url]` or `{id, url, headers?, redact_params?}` objects (unique safe source IDs `[A-Za-z0-9_.-]+`, `https://` only, no credentials). Each entry fetches one URL without pagination. |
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

### Sizing retention and pull frequency

The landing client accepts at most 100 `GET /runs` responses per pull. Two limits
share this response budget:

- **Retained keys:** KV listing starts at the beginning of the retained `run/` keys,
  even for an incremental pull. At up to 1,000 keys per response, 100,000 retained
  keys is an upper bound, not a guaranteed capacity. Keep runs per day × retention
  days well below it.
- **Unread runs:** at most 32 unread keys are read per response, so even a cold pull
  or backlog can read at most 3,200 unread runs in 100 responses. Scanning older keys,
  replaying a partially read KV page, the response byte budget, and the collector's
  overlap window can consume the budget sooner. Leave headroom for all of these.

With the example six-hour cron (4 runs/day) and the default 90-day retention,
about 360 keys are retained, even if none has been read yet. With a one-minute
cron (1,440 runs/day), the same retention keeps about 129,600 keys, passing
100,000 after about 69 days; even before that, a backlog reaches 3,200 runs in
2 days, 5 hours and 20 minutes. For a one-minute cron, 30-day retention
(`KEEP_S=2592000`) would keep about 43,200 keys, and hourly pulls would normally
add about 60 unread runs per pull (plus overlap). These estimates assume one
stored run per trigger; actual limits depend on listing and response sizes.

If the last allowed response still reports more data, `landing.pull()` raises
`PullLimitError` with the validated run prefix. The collector stores that prefix
(and any reported unsupported runs), marks the pull incomplete
(`worker.last_pull_ok=false`), and records `worker.resume_after` as the last
returned run ID that is durably stored, even if the run was already known.
The next pull resumes after that ID. A capped pull remains an error; if no
run was returned or recorded as unsupported, the resume cursor does not advance.
While catching up, forward progress takes precedence over overlap and pending-run
reconciliation; normal overlap and pending-run recovery resume once the scan
completes. Explicit backfills still take precedence.
Pull more often or slow the Worker cron to reduce future backlogs; choose a
smaller `KEEP_S` to bound retained keys. Shorter retention can expire unread
runs, so choose it with the required recovery window in mind. Retention changes
do not retroactively shorten existing KV entries' TTLs.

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
