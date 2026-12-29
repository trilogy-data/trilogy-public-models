#!/usr/bin/env -S uv run
# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "httpx",
#   "polars>=1.0",
#   "pyarrow",
# ]
# ///
"""Download BTS Reporting Carrier On-Time Performance data and produce one
parquet per calendar year under faa/ingest/flights/flights_v3_{YEAR}.parquet,
conforming to the schema expected by faa/flight.preql.

Source: https://transtats.bts.gov/DatabaseInfo.asp?QO_VQ=EFD
Zip layout:
  https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_{YEAR}_{MONTH}.zip

Default range is the calendar year before the newest month BTS has posted,
through that month. Pass ``--full-history`` to pull from 1987-10 instead, or
override with --start/--end (YYYY-MM). A month that can't be fetched or read
stops the run: each year's file is replaced whole, so going on without it would
publish a year with a hole in it. Output is written incrementally one
month per row-group, one file per year, so the full historical pull does
not need to fit in memory and consumers can fan out parallel fetches.

id2 is yyyymm * 1,000,000 + the row's position within its month under
SORT_KEYS, a total order (it ends in the natural key). So id2 is a function
of the month's data alone: any month range can be refreshed without
colliding with the published years, and the same BTS data always yields the
same ids.

Output parquet schema (matches faa/flight.preql):
  id2, carrier, origin, destination, flight_num, flight_time, tail_num,
  flight_date, dep_time, arr_time, dep_delay, arr_delay, taxi_out,
  taxi_in, distance, cancelled, diverted

dep_time/arr_time are null when BTS did not record actuals (cancelled
before departure etc.); flight_date is the scheduled operation date and
is always populated, making it the natural partition key.
"""
from __future__ import annotations

import argparse
import io
import os
import sys
import time
import zipfile
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path

import httpx
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
from airport_codes import (
    UNKNOWN_AIRPORT_CODE,
    first_codes,
    read_published_airports,
    to_first_code,
)
from bts_ondemand import (
    ON_DEMAND_TO_PREZIP,
    BTSOnDemandError,
)
from bts_ondemand import (
    download_month as download_ondemand,
)

# BTS on-time data begins in October 1987.
HISTORY_START = (1987, 10)

DOWNLOAD_ATTEMPTS = 3

BASE_URL = "https://transtats.bts.gov/PREZIP"
FILENAME = (
    "On_Time_Reporting_Carrier_On_Time_Performance_1987_present_{year}_{month}.zip"
)

INGEST_DIR = Path(__file__).parent
RAW_DIR = INGEST_DIR / "_raw"
OUT_DIR = INGEST_DIR / "flights"
YEAR_FILENAME = "flights_v3_{year}.parquet"
WATERMARK_PATH = INGEST_DIR / "watermark.parquet"

# Parquet layout tuned for remote reads (DuckDB over HTTP, and DuckDB-WASM).
# Every byte a query touches is bucket egress, so the layout optimises the
# column chunks common queries read, measured on flights_2024 (7.1M rows):
#  - One row-group per month, so date predicates skip whole row-groups.
#  - Rows sorted within the month by SORT_KEYS. Clustering by tail number
#    turns tail_num into long dictionary runs (11.7 MB -> 0.3 MB) and carrier
#    into a handful of runs (3.1 MB -> ~0); the file shrinks 120 -> 94 MB.
#    tail_num is the join key behind every aircraft question, so it is the
#    column most queries read. (A sort by origin/destination first measured
#    bigger: it scatters tail_num again.)
#  - id2 is assigned after the sort (see month_ids), so it increases through
#    the file and DELTA_BINARY_PACKED keeps it near zero bytes.
#  - Timestamp[s] on dep_time/arr_time: BTS records minute precision.
#    Dictionary beats DELTA_BINARY_PACKED for them in this order.
#  - Data page v2 (and the format's 2.6 types), with page indexes.
# The trailing natural-key columns only break ties, making the order total.
SORT_KEYS = [
    "carrier",
    "tail_num",
    "dep_time",
    "flight_date",
    "flight_num",
    "origin",
    "destination",
]
# id2 block per month: comfortably above the busiest month (~650k flights).
MONTH_ID_SPAN = 1_000_000
DATA_PAGE_VERSION = "2.0"
ROW_GROUP_SIZE = 2_000_000
BLOOM_COLUMNS = ("tail_num", "flight_num")
DICT_COLUMNS = (
    "carrier",
    "origin",
    "destination",
    "flight_num",
    "tail_num",
    "flight_date",
    "dep_time",
    "arr_time",
    "flight_time",
    "dep_delay",
    "arr_delay",
    "taxi_out",
    "taxi_in",
    "distance",
    "cancelled",
    "diverted",
)
COLUMN_ENCODING = {"id2": "DELTA_BINARY_PACKED"}

# Sentinel values that exist as dedicated rows in the corresponding dim
# parquets (see refresh_carriers / refresh_airports / refresh_aircraft).
# Coalescing the FK columns to these keeps the count-by-X aggregates from
# silently dropping rows where BTS left the field blank, and lets the
# datasource declare these columns as non-nullable.
UNKNOWN_CARRIER_CODE = "ZZ"
UNKNOWN_TAIL_NUM = "UNKNOWN"

# Natural identity of a BTS flight row: one scheduled operation per carrier,
# flight number, date, origin, destination. PREZIP and on-demand pulls
# occasionally emit the same row twice (BTS reprocessing), which would
# otherwise produce duplicate id2s downstream.
NATURAL_KEY = ["carrier", "flight_num", "flight_date", "origin", "destination"]

# Subset of BTS columns we actually need for the flight datasource.
NEEDED_COLUMNS = [
    "FlightDate",
    "IATA_CODE_Reporting_Airline",
    "Reporting_Airline",
    "Flight_Number_Reporting_Airline",
    "Tail_Number",
    "Origin",
    "Dest",
    "CRSDepTime",
    "DepTime",
    "DepDelay",
    "TaxiOut",
    "TaxiIn",
    "CRSArrTime",
    "ArrTime",
    "ArrDelay",
    "AirTime",
    "Distance",
    "Cancelled",
    "Diverted",
]


@dataclass(frozen=True)
class MonthKey:
    year: int
    month: int

    @property
    def filename(self) -> str:
        return FILENAME.format(year=self.year, month=self.month)

    @property
    def url(self) -> str:
        return f"{BASE_URL}/{self.filename}"


def last_complete_month(today: date | None = None) -> MonthKey:
    today = today or datetime.now(UTC).date()
    y, m = today.year, today.month - 1
    if m == 0:
        y, m = y - 1, 12
    return MonthKey(y, m)


def latest_posted_month(client: httpx.Client) -> MonthKey:
    """Newest month BTS has a zip for. It posts about six weeks in arrears."""
    key = last_complete_month()
    for _ in range(6):
        resp = client.head(key.url)
        # BTS can answer 200 with an HTML page for a month it doesn't have.
        if resp.status_code == 200 and "zip" in resp.headers.get("content-type", ""):
            return key
        key = last_complete_month(date(key.year, key.month, 1))
    raise RuntimeError(f"BTS has no month posted after {key.year}-{key.month:02d}")


def month_ids(year: int, month: int, rows: int) -> range:
    """id2 for a month's rows, in SORT_KEYS order: yyyymm * MONTH_ID_SPAN + position."""
    if rows >= MONTH_ID_SPAN:
        raise ValueError(f"{year}-{month:02d} has {rows:,} rows, past its id2 block")
    base = (year * 100 + month) * MONTH_ID_SPAN
    return range(base, base + rows)


def check_start(start: MonthKey) -> None:
    """Each year's file is rewritten whole, so a run starts in January (or at
    the first month of history)."""
    if start.month != 1 and start != MonthKey(*HISTORY_START):
        raise SystemExit(
            f"--start {start.year}-{start.month:02d}: each year's file is rewritten "
            "whole, so a refresh starts in January (or use --full-history)"
        )


def parse_month(text: str) -> MonthKey:
    y, m = text.split("-")
    return MonthKey(int(y), int(m))


def iter_months(start: MonthKey, end: MonthKey):
    y, m = start.year, start.month
    while (y, m) <= (end.year, end.month):
        yield MonthKey(y, m)
        m += 1
        if m > 12:
            m = 1
            y += 1


def _is_valid_zip(path: Path) -> bool:
    """Cheap zip sniff: first two bytes must be 'PK'.

    BTS sometimes returns the TranStats homepage (HTML, ~107 KB) for months
    that aren't in the PREZIP bundle — notably all of 1990-1999. This lets us
    detect and reject those before caching.
    """
    if not path.exists() or path.stat().st_size < 4:
        return False
    with path.open("rb") as fd:
        return fd.read(2) == b"PK"


def download_zip(client: httpx.Client, key: MonthKey, dest: Path) -> Path:
    # Use the cache only if it's a real zip. HTML fallbacks from past runs
    # get evicted and retried via the on-demand form.
    if dest.exists():
        if _is_valid_zip(dest):
            print(f"skip (cached): {dest.name}")
            return dest
        print(f"evicting bad cache: {dest.name}")
        dest.unlink()

    dest.parent.mkdir(parents=True, exist_ok=True)
    print(f"downloading PREZIP: {key.url}")
    tmp = dest.with_suffix(dest.suffix + ".part")
    with client.stream("GET", key.url, timeout=None) as resp:
        resp.raise_for_status()
        with tmp.open("wb") as fd:
            for chunk in resp.iter_bytes(chunk_size=1 << 15):
                fd.write(chunk)
    if _is_valid_zip(tmp):
        tmp.replace(dest)
        return dest

    # PREZIP returned the HTML fallback. Fall back to the on-demand form.
    tmp.unlink(missing_ok=True)
    print(
        f"  PREZIP returned non-zip; falling back to on-demand form for {key.year}-{key.month:02d}"
    )
    download_ondemand(client, key.year, key.month, dest)
    return dest


def read_month_csv(zip_path: Path) -> pl.DataFrame:
    with zipfile.ZipFile(zip_path) as zf:
        csv_names = [n for n in zf.namelist() if n.lower().endswith(".csv")]
        if not csv_names:
            raise RuntimeError(f"no CSV inside {zip_path.name}")
        with zf.open(csv_names[0]) as fd:
            raw = fd.read()
    # BTS CSVs are UTF-8/Latin-1, comma-delimited, quoted strings.
    df = pl.read_csv(
        io.BytesIO(raw),
        has_header=True,
        infer_schema_length=0,  # read as strings; we'll coerce below
        ignore_errors=False,
        encoding="utf8-lossy",
    )

    # On-demand CSVs use snake-case uppercase headers (FL_DATE, OP_CARRIER, …)
    # whereas PREZIP uses mixed case (FlightDate, IATA_CODE_Reporting_Airline, …).
    # Rename to the PREZIP convention so the rest of the pipeline stays uniform.
    rename = {k: v for k, v in ON_DEMAND_TO_PREZIP.items() if k in df.columns}
    if rename:
        df = df.rename(rename)

    # On-demand encodes FlightDate as ``M/D/YYYY 12:00:00 AM``; PREZIP uses
    # ``YYYY-MM-DD``. Coerce on-demand rows to ISO so build_datetime's strptime
    # works unchanged.
    if "FlightDate" in df.columns:
        needs_convert = df.select(
            pl.col("FlightDate").str.contains(r"^\d{1,2}/\d{1,2}/\d{4}")
        ).item(0, 0)
        if needs_convert:
            df = df.with_columns(
                pl.col("FlightDate")
                .str.strptime(pl.Date, format="%m/%d/%Y %I:%M:%S %p", strict=False)
                .dt.strftime("%Y-%m-%d")
                .alias("FlightDate")
            )

    missing = [c for c in NEEDED_COLUMNS if c not in df.columns]
    if missing:
        raise RuntimeError(f"{zip_path.name} missing expected columns: {missing}")
    return df.select(NEEDED_COLUMNS)


def build_datetime(date_col: str, hhmm_col: str, out_col: str) -> pl.Expr:
    """Combine a yyyy-mm-dd date column with an 'hhmm' time column into a datetime.

    BTS encodes 2400 as midnight end-of-day; normalize to 0000 the next day.
    Returns null when the hhmm value is missing.
    """
    hhmm = pl.col(hhmm_col).str.strip_chars().cast(pl.Int32, strict=False).fill_null(-1)
    rolled = pl.when(hhmm == 2400).then(0).otherwise(hhmm)
    extra_days = pl.when(hhmm == 2400).then(1).otherwise(0)
    hours = (rolled // 100).cast(pl.Int32)
    minutes = (rolled % 100).cast(pl.Int32)
    base = pl.col(date_col).str.strptime(pl.Date, "%Y-%m-%d", strict=False)
    return (
        pl.when(hhmm < 0)
        .then(None)
        .otherwise(
            base.dt.offset_by(extra_days.cast(pl.Utf8) + "d").cast(pl.Datetime("us"))
            + pl.duration(hours=hours, minutes=minutes)
        )
        .alias(out_col)
    )


def transform(df: pl.DataFrame) -> pl.DataFrame:
    # Prefer actual times; fall back to scheduled where actuals are absent.
    dep = build_datetime("FlightDate", "DepTime", "dep_time")
    arr = build_datetime("FlightDate", "ArrTime", "arr_time")

    def yn(col):
        return (
            pl.when(pl.col(col).str.strip_chars() == "1.00")
            .then(pl.lit("Y"))
            .when(pl.col(col).str.strip_chars() == "1")
            .then(pl.lit("Y"))
            .otherwise(pl.lit("N"))
        )

    def to_int(col):
        return (
            pl.col(col)
            .str.strip_chars()
            .cast(pl.Float64, strict=False)
            .cast(pl.Int32, strict=False)
        )

    # Empty strings count as nulls for FK coalescing — BTS sometimes emits "" or
    # whitespace where it means "missing", and we need a real key value so the
    # aggregate count-by-X parquets don't drop the row.
    def nullify_blank(name: str) -> pl.Expr:
        s = pl.col(name).str.strip_chars()
        return pl.when(s == "").then(None).otherwise(s)

    def fk(expr: pl.Expr, sentinel: str) -> pl.Expr:
        return pl.when(expr.is_null()).then(pl.lit(sentinel)).otherwise(expr)

    out = df.with_columns(
        [
            fk(
                pl.coalesce(
                    nullify_blank("IATA_CODE_Reporting_Airline"),
                    nullify_blank("Reporting_Airline"),
                ),
                UNKNOWN_CARRIER_CODE,
            ).alias("carrier"),
            fk(nullify_blank("Origin"), UNKNOWN_AIRPORT_CODE).alias("origin"),
            fk(nullify_blank("Dest"), UNKNOWN_AIRPORT_CODE).alias("destination"),
            pl.col("Flight_Number_Reporting_Airline")
            .str.strip_chars()
            .alias("flight_num"),
            fk(nullify_blank("Tail_Number"), UNKNOWN_TAIL_NUM).alias("tail_num"),
            to_int("AirTime").fill_null(0).alias("flight_time"),
            to_int("DepDelay").fill_null(0).alias("dep_delay"),
            to_int("ArrDelay").fill_null(0).alias("arr_delay"),
            to_int("TaxiOut").fill_null(0).alias("taxi_out"),
            to_int("TaxiIn").fill_null(0).alias("taxi_in"),
            to_int("Distance").fill_null(0).alias("distance"),
            yn("Cancelled").alias("cancelled"),
            yn("Diverted").alias("diverted"),
            pl.col("FlightDate")
            .str.strptime(pl.Date, "%Y-%m-%d", strict=False)
            .alias("flight_date"),
            dep,
            arr,
        ]
    )

    # Flights that arrive next day have arr_time < dep_time; shift by 1 day.
    # dep_time / arr_time stay null for rows where BTS did not record the actuals
    # (cancelled before departure, cancelled before arrival, etc.) — use
    # flight_date for always-populated time slicing.
    out = out.with_columns(
        pl.when(
            pl.col("arr_time").is_not_null()
            & pl.col("dep_time").is_not_null()
            & (pl.col("arr_time") < pl.col("dep_time"))
        )
        .then(pl.col("arr_time").dt.offset_by("1d"))
        .otherwise(pl.col("arr_time"))
        .alias("arr_time")
    )

    return out.select(
        "carrier",
        "origin",
        "destination",
        "flight_num",
        "flight_time",
        "tail_num",
        "flight_date",
        "dep_time",
        "arr_time",
        "dep_delay",
        "arr_delay",
        "taxi_out",
        "taxi_in",
        "distance",
        "cancelled",
        "diverted",
    )


def prepare_for_write(frame: pl.DataFrame) -> pa.Table:
    """Cast dep_time/arr_time to seconds precision, return an arrow table.

    BTS records minute precision, so the microseconds we currently store
    are always zero — Timestamp[s] is lossless. The caller sorts by
    SORT_KEYS before assigning id2, so id2 increases through the file and
    DELTA_BINARY_PACKED collapses it to near-zero.
    """
    table = frame.to_arrow()
    new_fields = []
    for field in table.schema:
        if field.name in ("dep_time", "arr_time"):
            new_fields.append(pa.field(field.name, pa.timestamp("s")))
        else:
            new_fields.append(field)
    return table.cast(pa.schema(new_fields), safe=False)


def make_writer(path: Path, schema: pa.Schema) -> pq.ParquetWriter:
    return pq.ParquetWriter(
        path,
        schema,
        compression="zstd",
        compression_level=9,
        use_dictionary=list(DICT_COLUMNS),
        column_encoding=dict(COLUMN_ENCODING),
        write_statistics=True,
        write_page_index=True,
        bloom_filter_options={"columns": {c: True for c in BLOOM_COLUMNS}},
        data_page_version=DATA_PAGE_VERSION,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--start",
        default=os.environ.get("BTS_START"),
        help="first month to download, YYYY-MM (default: January of the year "
        "before --end)",
    )
    parser.add_argument(
        "--end",
        default=os.environ.get("BTS_END"),
        help="last month to download, YYYY-MM (default: the newest BTS has posted)",
    )
    parser.add_argument(
        "--full-history",
        action="store_true",
        help=f"start at {HISTORY_START[0]}-{HISTORY_START[1]:02d}, whatever --start says",
    )
    parser.add_argument(
        "--output-dir",
        default=str(OUT_DIR),
        help="directory to write yearly parquet files into",
    )
    args = parser.parse_args(argv)

    if args.end:
        end = parse_month(args.end)
    else:
        with httpx.Client(follow_redirects=True, timeout=60.0) as client:
            end = latest_posted_month(client)
    if args.full_history:
        start = MonthKey(*HISTORY_START)
    elif args.start:
        start = parse_month(args.start)
    else:
        start = MonthKey(end.year - 1, 1)
    months = list(iter_months(start, end))
    print(
        f"processing {len(months)} month(s) from {start.year}-{start.month:02d} to {end.year}-{end.month:02d}"
    )

    codes = first_codes(read_published_airports())
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    out_dir = Path(args.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    writer: pq.ParquetWriter | None = None
    writer_year: int | None = None
    writer_path: Path | None = None
    writer_rows = 0
    check_start(start)
    total_rows = 0
    year_files: list[tuple[int, Path, int]] = []

    def close_writer() -> None:
        nonlocal writer, writer_year, writer_path, writer_rows
        if writer is None:
            return
        writer.close()
        assert writer_path is not None and writer_year is not None
        year_files.append((writer_year, writer_path, writer_rows))
        print(
            f"  closed {writer_path.name}: {writer_rows:,} rows, "
            f"{writer_path.stat().st_size / 1e6:.1f} MB"
        )
        writer = None
        writer_year = None
        writer_path = None
        writer_rows = 0

    try:
        with httpx.Client(follow_redirects=True, http2=False, timeout=60.0) as client:
            for key in months:
                zip_path = RAW_DIR / key.filename
                for attempt in range(1, DOWNLOAD_ATTEMPTS + 1):
                    try:
                        download_zip(client, key, zip_path)
                        break
                    except (httpx.HTTPError, BTSOnDemandError) as exc:
                        if attempt == DOWNLOAD_ATTEMPTS:
                            raise
                        print(f"  attempt {attempt} failed, retrying: {exc}")
                        time.sleep(10 * attempt)
                frame = to_first_code(transform(read_month_csv(zip_path)), codes)
                # BTS has been observed to emit the same flight row twice
                # within a month (e.g. when a carrier resubmits actuals), which
                # would assign two distinct id2 values to the same operation
                # and break the (id) grain in flight_all. Dedupe on the
                # natural key so id2 stays unique to a real flight.
                before = frame.height
                frame = frame.unique(subset=NATURAL_KEY, keep="first")
                if frame.height < before:
                    print(
                        f"  deduped {before - frame.height:,} duplicate row(s) "
                        f"for {key.year}-{key.month:02d}"
                    )
                frame = frame.sort(SORT_KEYS, nulls_last=True)
                ids = pl.Series(
                    "id2",
                    month_ids(key.year, key.month, frame.height),
                    dtype=pl.Int64,
                )
                frame = frame.with_columns(ids).select(
                    "id2",
                    "carrier",
                    "origin",
                    "destination",
                    "flight_num",
                    "flight_time",
                    "tail_num",
                    "flight_date",
                    "dep_time",
                    "arr_time",
                    "dep_delay",
                    "arr_delay",
                    "taxi_out",
                    "taxi_in",
                    "distance",
                    "cancelled",
                    "diverted",
                )
                total_rows += frame.height

                table = prepare_for_write(frame)
                if writer is None or writer_year != key.year:
                    close_writer()
                    writer_path = out_dir / YEAR_FILENAME.format(year=key.year)
                    writer = make_writer(writer_path, table.schema)
                    writer_year = key.year
                    writer_rows = 0
                else:
                    # Normalize the schema so row-groups concatenate cleanly
                    # (arrow infers types per chunk; monthly BTS files vary).
                    table = table.cast(writer.schema, safe=False)
                writer.write_table(table, row_group_size=ROW_GROUP_SIZE)
                writer_rows += frame.height
                print(
                    f"  +{frame.height:>8,} rows from {key.year}-{key.month:02d} (running total {total_rows:,})"
                )
    finally:
        close_writer()

    if total_rows == 0:
        print("no data collected, aborting", file=sys.stderr)
        return 1

    total_bytes = sum(p.stat().st_size for _, p, _ in year_files)
    print(
        f"wrote {total_rows:,} rows across {len(year_files)} year file(s) "
        f"in {out_dir} ({total_bytes / 1e6:.1f} MB total)"
    )

    # Single-row watermark parquet: referenced by flight_watermark in
    # flight.preql and used by every aggregate's freshness_by check.
    # Naive UTC: data_through is declared as a naive `datetime` in
    # flight_common.preql and the parquet column is a tz-less timestamp("us").
    now = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    watermark_table = pa.table(
        {"data_through": pa.array([now], type=pa.timestamp("us"))}
    )
    pq.write_table(watermark_table, WATERMARK_PATH, compression="zstd")
    print(f"wrote watermark {WATERMARK_PATH} (data_through={now.isoformat()})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
