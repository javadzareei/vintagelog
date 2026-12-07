"""Allow invoking the CLI via ``python -m vintagelog``."""

from __future__ import annotations

import sys

from vintagelog.cli import main

if __name__ == "__main__":
    sys.exit(main())
