# Security Policy

## Reporting a Vulnerability

Please **do not** report security vulnerabilities through public GitHub issues, pull requests, or discussions.

Instead, report vulnerabilities privately using **GitHub Security Advisories** ("Report a vulnerability" under the repository's **Security** tab).

Please include:

- A clear description of the issue and the affected command, module, or Worker endpoint.
- Minimal reproduction steps or a synthetic proof of concept.
- Any relevant `vintagelog` version, Python or Node.js version, and operating system details.

We aim to acknowledge reports within 7 days and coordinate a fix before public disclosure.

## Scope and Threat Model Notes

`vintagelog` provides append-only point-in-time storage, SHA-256 manifest verification, safe path and symlink checks, and an optional zero-secret Cloudflare Worker authenticated with GitHub OIDC JWTs. Please keep these boundaries in mind:

- **Manifest trust anchor**: `manifest.json` detects accidental corruption and uncoordinated edits inside the store directory, but lives alongside the store files. Authenticate `manifest.json` using an external trust anchor such as a trusted or signed Git commit (`vintagelog-data@<sha>`).
- **Required origin allowlists and no redirects**: Worker pulls require a nonempty `worker.allowed_origins` HTTPS allowlist, and GitHub OIDC token requests require a separate nonempty `worker.oidc_request_origins` allowlist. Both credentialed requests refuse HTTP redirects. Verify configured hostnames, DNS, and the runner environment as trusted deployment inputs.
- **Worker KV exposure boundary**: Any GitHub Actions job passing `worker/worker.js`'s OIDC checks (`OIDC_REPOSITORY`, `OIDC_REPOSITORY_OWNER_ID`, exact `OIDC_WORKFLOW_REFS`, `OIDC_AUDIENCE`, and optional `OIDC_REPOSITORY_ID`, `OIDC_JOB_WORKFLOW_REFS`, and `OIDC_MAX_TOKEN_AGE_S`) can read all retained runs stored in that Worker's `VINTAGELOG_KV` namespace. Use a dedicated KV namespace and Worker deployment per trust boundary.
- **Git credential scoping**: `examples/collect.yml` passes `github.token` via command-scoped Git headers for remote reads and pushes without storing authorization headers in local Git configuration.
- **Provider terms and refusals**: HTTP `403` and `451` responses are terminal refusals and are never retried, worked around, or bypassed via direct fallback in the same run.
