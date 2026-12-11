#!/usr/bin/env python3
"""Root wrapper for the SSA conflict validator CLI."""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from ssa_conflict_validator.cli import main  # noqa: E402


if __name__ == "__main__":
    raise SystemExit(main())
