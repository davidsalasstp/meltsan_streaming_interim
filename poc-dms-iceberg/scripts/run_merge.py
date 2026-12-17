#!/usr/bin/env python3
"""Local entrypoint for the SAM Lambda merge handler."""

from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "sam" / "src"))

from handler import run_merge  # noqa: E402


def main():
    raw = sys.stdin.read().strip() if not sys.stdin.isatty() else ""
    event = json.loads(raw) if raw else {}
    print(json.dumps(run_merge(event), indent=2))


if __name__ == "__main__":
    main()
