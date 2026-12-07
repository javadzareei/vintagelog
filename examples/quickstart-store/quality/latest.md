# vintagelog quality report (2026-11-06T08:00:00.500000Z)

| series | cadence | events | forward | backfill | revised | validation | first | last |
|---|---|---|---|---|---|---|---|---|
| demo.index | daily | 2 | 1 | 1 | 1 | ok 2 | 2026-11-04T00:00:00Z | 2026-11-05T00:00:00Z |

- `demo.index`: 0 missing days; event times of day {'00:00': 2}.
Runs: 2 {'manual': 1, 'schedule': 1}; per source {'demo_index': {'ok': 2}}; schedule delay {'workflow': {'n': 0}, 'worker': {'n': 0}}; max clock skew 0.0 s.
Storage: 10277 bytes {'(top)': 2945, 'revisions': 250, 'quality': 1944, 'runs': 1909, 'raw': 260, 'obs': 2969}.

Attribution:
- `demo.index`: Synthetic quickstart series (Example Synthetic Data, CC0-1.0)
