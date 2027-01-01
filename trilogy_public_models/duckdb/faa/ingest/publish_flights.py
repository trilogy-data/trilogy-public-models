#!/usr/bin/env -S uv run
# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "boto3>=1.36",
#   "google-cloud-storage>=2.18",
# ]
# ///
"""Upload the local yearly flight parquet files to the public trilogy models
bucket.

Each *.parquet under ``--source`` is uploaded to
``gs://{bucket}/{prefix}/<name>``; existing objects with identical bytes are
skipped unless ``--force`` is passed.

Auth: uses Application Default Credentials. If you haven't authenticated
recently, run ``gcloud auth application-default login`` first (or set
``GOOGLE_APPLICATION_CREDENTIALS`` to a service account key path).

Usage:
  uv run trilogy_public_models/duckdb/faa/ingest/publish_flights.py
  uv run trilogy_public_models/duckdb/faa/ingest/publish_flights.py \
      --source /path/to/flights_dir \
      --bucket trilogy_public_models \
      --prefix duckdb/faa/flights
"""

from __future__ import annotations

import argparse
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import gcs

DEFAULT_SOURCE = Path(__file__).parent / "flights"
DEFAULT_BUCKET = gcs.BUCKET
DEFAULT_PREFIX = "duckdb/faa/flights"
MODEL_DIR = Path(__file__).resolve().parent.parent
WATERMARK_PATH = Path(__file__).parent / "watermark.parquet"
WATERMARK_OBJECT = "duckdb/faa/watermark.parquet"


def check_models_list(files: list[Path]) -> None:
    """The models name each year's file, so a new year needs a line in them. Its
    file is public by the time this runs; add the line and refresh again."""
    model = (MODEL_DIR / "flight_all.preql").read_text(encoding="utf-8")
    if unlisted := [f.name for f in files if f"/{f.name}'" not in model]:
        raise SystemExit(
            f"published {unlisted}, but flight_all.preql does not list them; add "
            "their URLs there (and roll flight.preql forward once a year is complete)"
        )


def upload_one(
    local_path: Path, object_name: str, args: argparse.Namespace
) -> tuple[str, float, bool, float]:
    """Returns (object_name, seconds, uploaded, when cached old copies are gone)."""
    if not args.force and gcs.is_published(local_path, object_name, args.bucket):
        return (object_name, 0.0, False, 0.0)
    lifetime = gcs.cache_lifetime(object_name, args.bucket)
    t0 = time.monotonic()
    gcs.upload(local_path, object_name, bucket=args.bucket, project=args.project)
    done = time.monotonic()
    return (object_name, done - t0, True, done + lifetime)


def wait_for_cache(until: float) -> None:
    if (seconds := until - time.monotonic()) > 0:
        print(f"  waiting {seconds:,.0f}s for cached old copies to expire", flush=True)
        time.sleep(seconds)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=DEFAULT_SOURCE)
    parser.add_argument("--bucket", default=DEFAULT_BUCKET)
    parser.add_argument("--prefix", default=DEFAULT_PREFIX)
    parser.add_argument("--project", default=None, help="optional GCP project override")
    parser.add_argument(
        "--concurrency",
        type=int,
        default=4,
        help="parallel uploads (default 4)",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="re-upload even if the published bytes match",
    )
    args = parser.parse_args(argv)

    if not args.source.exists():
        print(f"error: {args.source} does not exist", file=sys.stderr)
        return 1

    if args.source.is_file():
        files = [args.source]
    else:
        files = sorted(args.source.glob("*.parquet"))

    if not files:
        print(f"error: no .parquet files under {args.source}", file=sys.stderr)
        return 1

    total_bytes = sum(f.stat().st_size for f in files)
    prefix = args.prefix.rstrip("/")
    print(
        f"publishing {len(files)} file(s), {total_bytes / 1e6:,.1f} MB total "
        f"-> gs://{args.bucket}/{prefix}/ (concurrency={args.concurrency})"
    )

    t0 = time.monotonic()
    uploaded = 0
    skipped = 0
    cached_until = 0.0
    with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        futures = {
            pool.submit(upload_one, f, f"{prefix}/{f.name}", args): f for f in files
        }
        for fut in as_completed(futures):
            name, secs, did_upload, old_until = fut.result()
            cached_until = max(cached_until, old_until)
            src = futures[fut]
            mb = src.stat().st_size / 1e6
            if did_upload:
                uploaded += 1
                rate = mb / max(secs, 1e-9)
                print(
                    f"  uploaded {name} ({mb:,.1f} MB in {secs:,.1f}s, {rate:,.1f} MB/s)"
                )
            else:
                skipped += 1
                print(f"  skipped {name} (already published)")

    elapsed = time.monotonic() - t0
    print(
        f"done in {elapsed:,.1f}s ({uploaded} uploaded, {skipped} skipped). "
        f"browse: https://storage.googleapis.com/{args.bucket}/{prefix}/"
    )

    # The watermark is what marks the flights fresh and the aggregates stale, so
    # it goes last, and only with the main flights set. The aggregates are then
    # rebuilt from the plain public URLs, which must not serve an old copy.
    if prefix == DEFAULT_PREFIX and WATERMARK_PATH.exists():
        check_models_list(files)
        wait_for_cache(cached_until)
        lifetime = gcs.cache_lifetime(WATERMARK_OBJECT, args.bucket)
        gcs.upload(
            WATERMARK_PATH,
            WATERMARK_OBJECT,
            bucket=args.bucket,
            cache_control="no-cache",
            project=args.project,
        )
        print(f"  uploaded {WATERMARK_OBJECT}")
        wait_for_cache(time.monotonic() + lifetime)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
