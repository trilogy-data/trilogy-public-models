#!/usr/bin/env -S uv run
# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "httpx",
#   "polars>=1.0",
#   "pyarrow",
# ]
# ///
"""One-shot: rewrite published flights/flights_v2_{year}.parquet files into
flights/flights_v3_{year}.parquet with the layout refresh_flights.py now
writes: one row-group per month, rows sorted within the month by SORT_KEYS,
id2 reassigned in that order, data page v2.

id2 keeps the file's own contiguous range (min..min+rows-1), so yearly files
stay disjoint and every id2 still names exactly one flight; which flight a
given id2 names changes. Counts and the aggregates are unaffected.

Lets us republish the optimised set without re-reading the BTS monthly
zips. After this runs, the v3 files sit alongside the v2 files; publish with
publish_flights.py, then point flight.preql / flight_all.preql at v3.

Usage:
  uv run trilogy_public_models/duckdb/faa/ingest/recompress_flights.py
  uv run trilogy_public_models/duckdb/faa/ingest/recompress_flights.py \
      --source flights --year 2024
"""
from __future__ import annotations

import argparse
import re
import sys
import time
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from refresh_flights import ROW_GROUP_SIZE, SORT_KEYS, YEAR_FILENAME, make_writer

DEFAULT_SOURCE = Path(__file__).parent / "flights"
SOURCE_PATTERN = re.compile(r"^flights_v2_(\d{4})\.parquet$")


def relayout(table: pa.Table) -> list[pa.Table]:
    """Month row-groups in SORT_KEYS order, with id2 renumbered across them."""
    first_id = pc.min(table["id2"]).as_py()
    last_id = pc.max(table["id2"]).as_py()
    if last_id - first_id + 1 != table.num_rows:
        raise ValueError(
            f"id2 range {first_id}..{last_id} is not contiguous over {table.num_rows} rows"
        )
    months = pc.month(table["flight_date"])
    sort_keys = [(k, "ascending") for k in SORT_KEYS]
    groups = []
    next_id = first_id
    for month in sorted(pc.unique(months).to_pylist()):
        chunk = table.filter(pc.equal(months, month))
        # nulls sort last by default, matching refresh_flights' polars sort
        chunk = chunk.take(pc.sort_indices(chunk, sort_keys=sort_keys))
        ids = pa.array(range(next_id, next_id + chunk.num_rows), pa.int64())
        chunk = chunk.set_column(chunk.schema.get_field_index("id2"), "id2", ids)
        next_id += chunk.num_rows
        groups.append(chunk)
    return groups


def recompress(src: Path, dst: Path) -> tuple[int, int, int]:
    table = pq.read_table(src)
    with make_writer(dst, table.schema) as writer:
        for group in relayout(table):
            writer.write_table(group, row_group_size=ROW_GROUP_SIZE)
    return table.num_rows, src.stat().st_size, dst.stat().st_size


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=DEFAULT_SOURCE)
    parser.add_argument(
        "--year",
        type=int,
        default=None,
        help="recompress only this year (default: all flights_v2_YYYY.parquet)",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="overwrite existing v3 files (default skips when present)",
    )
    args = parser.parse_args(argv)

    if not args.source.is_dir():
        print(f"error: {args.source} is not a directory", file=sys.stderr)
        return 1

    candidates: list[tuple[int, Path]] = []
    for p in sorted(args.source.glob("flights_v2_*.parquet")):
        m = SOURCE_PATTERN.match(p.name)
        if not m:
            continue
        year = int(m.group(1))
        if args.year is not None and year != args.year:
            continue
        candidates.append((year, p))

    if not candidates:
        print(f"no source files found under {args.source}", file=sys.stderr)
        return 1

    print(f"recompressing {len(candidates)} file(s)")
    total_in = total_out = total_rows = 0
    for year, src in candidates:
        dst = args.source / YEAR_FILENAME.format(year=year)
        if dst.exists() and not args.force:
            print(f"  skip {dst.name} (exists; pass --force to overwrite)")
            continue
        t0 = time.monotonic()
        rows, in_bytes, out_bytes = recompress(src, dst)
        elapsed = time.monotonic() - t0
        delta = (out_bytes - in_bytes) / in_bytes * 100
        print(
            f"  {dst.name}: {rows:>9,} rows  "
            f"{in_bytes / 1e6:>6.1f} MB -> {out_bytes / 1e6:>6.1f} MB  "
            f"({delta:+.1f}%, {elapsed:,.1f}s)"
        )
        total_in += in_bytes
        total_out += out_bytes
        total_rows += rows

    if total_in:
        delta = (total_out - total_in) / total_in * 100
        print(
            f"total: {total_rows:,} rows  "
            f"{total_in / 1e6:,.1f} MB -> {total_out / 1e6:,.1f} MB ({delta:+.1f}%)"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
