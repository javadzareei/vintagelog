# vintagelog-quickstart (schema 2)

Append-only, point-in-time external data log written by `vintagelog`.
Every raw response is stored as content-addressed deterministic gzip (mtime 0) with SHA-256
digests, and observations carry separate event, publication, observation, and availability
timestamps. Cite results using the Git commit hash of this data branch (which anchors
`manifest.json`).

Sources and attribution:

- `demo_index`: Synthetic quickstart series (Example Synthetic Data, CC0-1.0) (terms: https://data.example.test/terms)

Verify file integrity with:

    vintagelog verify --store <path-to-this-tree>
