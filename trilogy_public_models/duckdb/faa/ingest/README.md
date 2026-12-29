# FAA flights refresh

`refresh_flights.py` downloads the BTS Reporting Carrier On-Time Performance
dataset and produces one parquet per calendar year under
`flights/flights_v3_{YEAR}.parquet`, shaped to match `faa/flight.preql`.

Source: <https://transtats.bts.gov/DatabaseInfo.asp?QO_VQ=EFD>

## Run it

```
uv run trilogy_public_models/duckdb/faa/ingest/refresh_flights.py
```

Defaults to the calendar year before the newest month BTS has posted, through
that month. A month that cannot be fetched or read stops the run, so a year is
never published with a hole in it. Override with:

```
uv run trilogy_public_models/duckdb/faa/ingest/refresh_flights.py \
    --start 2024-01 --end 2024-12
```

A run that does not start at the beginning of history must start in January,
since each year's file is rewritten whole.

Pull the full BTS history (1987-10 through the newest month posted) with:

```
uv run trilogy_public_models/duckdb/faa/ingest/refresh_flights.py --full-history
```

A full pull is ~460 monthly zips (~20 GB of compressed CSV downloads) and
produces ~40 yearly parquet files totalling ~3 GB (recent years ~94 MB). The
writer streams one row-group per month into that year's file, so the run
does not need to hold the whole dataset in memory; monthly zips are cached
under `_raw/` so re-runs are incremental.

`id2` is `yyyymm * 1,000,000 +` the row's position within its month in
`SORT_KEYS` order, which ends in the natural key (carrier, flight number,
date, origin, destination) so the order is total. An id depends only on
its month's data: any range can be refreshed without colliding with the
published years, and re-running on the same BTS data reproduces the same
ids. A month's ids change only when BTS revises that month.

### Layout

The files are read in place over HTTP, so every column chunk a query
touches is bucket egress. Within each month's row-group, rows are sorted by
carrier, tail number, then departure time (`SORT_KEYS` in
`refresh_flights.py`), and `id2` is assigned in that order. That turns
`tail_num` (the aircraft join key) into long dictionary runs, 11.7 MB to
0.3 MB a year, and leaves `id2` increasing through the file, so delta
encoding keeps it near zero bytes. Pages are
parquet data page v2. Month row-groups let date predicates skip the rest
of the year.

`recompress_flights.py` rewrites already-published `flights_v2_*` files
into this layout without re-reading BTS.

### Source fallback

BTS does not package the 1990-1999 decade under the `PREZIP/` directory —
the URL returns the TranStats homepage (HTML) with a `200 OK` and
`content-type: text/html` instead of a zip. `download_zip` sniffs the
first two bytes of the response and, when it sees HTML instead of `PK…`,
falls back to `bts_ondemand.download_month`, which drives the
`DL_SelectFields.aspx` form POST to assemble a fresh CSV. On-demand CSVs
use snake-case uppercase headers (`FL_DATE`, `OP_CARRIER`, …) and
`M/D/YYYY` dates; `read_month_csv` renames columns and re-formats dates so
downstream code doesn't need to care which source produced a month.

Any HTML files cached from earlier runs are auto-evicted on the next run.

## Probe locally

`../flight_probe.preql` declares a `flight_local_probe` datasource bound
to `./ingest/flights/*.parquet` so you can validate the output against the
flight concepts in `faa/flight.preql` before uploading.

## Publish

Upload the yearly parquet files to the public models bucket. Signs with
`GOOGLE_HMAC_KEY` / `GOOGLE_HMAC_SECRET` when set (as in the cloud job), else
uses Application Default Credentials — run `gcloud auth application-default
login` once if you haven't:

```
uv run trilogy_public_models/duckdb/faa/ingest/publish_flights.py
```

Uploads run concurrently (default 4 workers) and skip objects that already
exist with the same bytes. Pass `--force` to re-upload regardless.

`faa/flight.preql` (the last two years) and `faa/flight_all.preql` (every
year) list the yearly files explicitly. The first refresh of a new year
uploads its file and then stops, before marking anything fresh, until its URL
is added to `flight_all.preql`. Move `flight.preql` forward by hand once a year
is complete.

## Renamed and closed airports

The published airport dimension is cumulative. The airport refresh reads it
back and keeps every code in it: an airport the FAA has renamed (same site
number, new code) stays under its first code with the new one as
`current_code`, and one the FAA has dropped keeps its last row. The flight
refresh maps new codes back through the same table, and stops, naming the
codes, if flights use one with no airport row.

## Monthly job

The first deployment has to come from a login, not CI: a deploy token may not
set `secret_env`. From a clean checkout of `main`, run `trilogy cloud --org
trilogy-data sync trilogy_public_models --production`. CI updates it from then
on. Never sync this model from a branch; the scripts upload to the published
paths whatever environment they run in.
