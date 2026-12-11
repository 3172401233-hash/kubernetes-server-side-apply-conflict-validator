#!/usr/bin/env python3
"""Minimal API example for the SSA conflict validator."""

from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from ssa_conflict_validator.scenarios import run_naive_incident, run_safe_incident


def main() -> int:
    safe = run_safe_incident()
    naive = run_naive_incident()
    print("safe verdict:", "PASS" if safe["ok"] else "FAIL")
    print(json.dumps(safe["metrics"], ensure_ascii=False, indent=2, default=str))
    print("naive reproduction:", json.dumps(naive["metrics"], ensure_ascii=False, indent=2))
    return 0 if safe["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
