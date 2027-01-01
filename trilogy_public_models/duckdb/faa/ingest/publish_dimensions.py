#!/usr/bin/env -S uv run
# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "boto3>=1.36",
#   "google-cloud-storage>=2.18",
# ]
# ///
"""Upload local dimension parquets (aircraft, aircraft_models, airports,
carriers) to ``gs://trilogy_public_models/duckdb/faa/dimensions/``.

Mirrors ``publish_flights.py`` (auth, concurrent uploads), but always uploads:
the freshness probes compare the published file's Last-Modified, so a rebuild
that came out identical still has to be stamped. Name files to publish only those.

Usage:
  uv run trilogy_public_models/duckdb/faa/ingest/publish_dimensions.py
  uv run trilogy_public_models/duckdb/faa/ingest/publish_dimensions.py airports_v2.parquet
"""

from __future__ import annotations

import argparse
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import gcs

DEFAULT_SOURCE = Path(__file__).parent / "dimensions"
DEFAULT_BUCKET = gcs.BUCKET
DEFAULT_PREFIX = "duckdb/faa/dimensions"


def upload_one(
    local_path: Path, object_name: str, args: argparse.Namespace
) -> tuple[str, float, bool]:
    """Returns (object_name, seconds, uploaded)."""
    if not args.force and gcs.is_published(local_path, object_name, args.bucket):
        return (object_name, 0.0, False)
    t0 = time.monotonic()
    gcs.upload(local_path, object_name, bucket=args.bucket, project=args.project)
    return (object_name, time.monotonic() - t0, True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("names", nargs="*", help="files to publish (default: all)")
    parser.add_argument("--source", type=Path, default=DEFAULT_SOURCE)
    parser.add_argument("--bucket", default=DEFAULT_BUCKET)
    parser.add_argument("--prefix", default=DEFAULT_PREFIX)
    parser.add_argument("--project", default=None)
    parser.add_argument("--concurrency", type=int, default=4)
    args = parser.parse_args(argv)
    args.force = True

    if not args.source.exists():
        print(f"error: {args.source} does not exist", file=sys.stderr)
        return 1

    files = sorted(args.source.glob("*.parquet"))
    if args.names:
        files = [args.source / name for name in args.names]
    if not files:
        print(f"error: no .parquet files under {args.source}", file=sys.stderr)
        return 1

    total_bytes = sum(f.stat().st_size for f in files)
    prefix = args.prefix.rstrip("/")
    print(
        f"publishing {len(files)} dimension file(s), {total_bytes / 1e6:,.1f} MB total "
        f"-> gs://{args.bucket}/{prefix}/ (concurrency={args.concurrency})"
    )

    t0 = time.monotonic()
    uploaded = 0
    skipped = 0
    with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        futures = {
            pool.submit(upload_one, f, f"{prefix}/{f.name}", args): f for f in files
        }
        for fut in as_completed(futures):
            name, secs, did_upload = fut.result()
            src = futures[fut]
            mb = src.stat().st_size / 1e6
            if did_upload:
                uploaded += 1
                rate = mb / max(secs, 1e-9)
                print(
                    f"  uploaded {name} ({mb:,.2f} MB in {secs:,.1f}s, {rate:,.1f} MB/s)"
                )
            else:
                skipped += 1
                print(f"  skipped {name} (already published)")

    elapsed = time.monotonic() - t0
    print(
        f"done in {elapsed:,.1f}s ({uploaded} uploaded, {skipped} skipped). "
        f"browse: https://storage.googleapis.com/{args.bucket}/{prefix}/"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
