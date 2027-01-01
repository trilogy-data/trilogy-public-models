#!/usr/bin/env python
"""Refresh + publish aircraft (and aircraft_models) end-to-end. Used as the
`refresh` script for the `aircraft`, `aircraft_tail_num`, and
`aircraft_model` refreshable roots.

Runs ingest/refresh_aircraft.py then ingest/publish_dimensions.py.
"""

import subprocess
import sys
from pathlib import Path

INGEST_DIR = Path(__file__).resolve().parent
REFRESH = INGEST_DIR / "refresh_aircraft.py"
PUBLISH = INGEST_DIR / "publish_dimensions.py"


def _run(script: Path, *args: str) -> int:
    print(f"--- {script.name} ---", flush=True)
    return subprocess.run(
        ["uv", "run", "--no-project", str(script), *args], check=False
    ).returncode


def main() -> int:
    rc = _run(REFRESH)
    if rc != 0:
        return rc
    return _run(PUBLISH, "aircraft_v2.parquet", "aircraft_models_v2.parquet")


if __name__ == "__main__":
    sys.exit(main())
