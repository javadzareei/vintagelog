"""vintagelog: append-only, point-in-time external data log in a plain Git repository.

Records observations of external data series with separate event, publication, observation,
and availability timestamps so historical analyses and models can query what was known at
any point in time without look-ahead bias. Standard library only at runtime (Python 3.11+).
"""

from __future__ import annotations

__version__ = "0.1.0"
DATASET = "vintagelog"
SCHEMA_VERSION = 3

__all__ = ["DATASET", "SCHEMA_VERSION", "__version__"]
