#!/usr/bin/env python
"""Refresh + publish flights end-to-end. Used as the `refresh` script for
the `flight` and `flight_watermark` refreshable roots.

Runs ingest/refresh_flights.py, uploads with ingest/publish_flights.py, then
rebuilds carriers, which come from the flights. Exit 0 only if every step succeeds.
"""

import subprocess
import sys
from pathlib import Path

INGEST_DIR = Path(__file__).resolve().parent
STEPS = (
    "refresh_flights.py",
    "publish_flights.py",
    "refresh_and_publish_carriers.py",
)


def main() -> int:
    for step in STEPS:
        print(f"--- {step} ---", flush=True)
        rc = subprocess.run(
            ["uv", "run", "--no-project", str(INGEST_DIR / step)], check=False
        ).returncode
        if rc != 0:
            return rc
    return 0


if __name__ == "__main__":
    sys.exit(main())
