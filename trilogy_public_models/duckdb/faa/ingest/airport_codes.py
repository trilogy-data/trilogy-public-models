"""Airport codes the flight and airport refreshes have to agree on.

``airport.code`` is the first code an airport was published under, for good, so
a rename never touches the flights already published. The published dimension is
the record of it: the airport refresh carries every code forward from there,
with the code used today as ``current_code``, and the flight refresh maps a new
code back through the same table.

Needs ``polars``.
"""

from __future__ import annotations

import io
import urllib.request

import polars as pl
from gcs import fresh_url

AIRPORTS_OBJECT = "duckdb/faa/dimensions/airports_v2.parquet"

# Row that flights with no recorded origin/destination point at. FAA identifiers
# are 3-4 characters, so this can't be one ("UNK" is: Unalakleet, AK).
UNKNOWN_AIRPORT_CODE = "UNKNOWN"


def read_published_airports() -> pl.DataFrame:
    with urllib.request.urlopen(fresh_url(AIRPORTS_OBJECT), timeout=60) as resp:
        return pl.read_parquet(io.BytesIO(resp.read()))


def first_codes(airports: pl.DataFrame) -> dict[str, str]:
    """Every code a flight can carry -> the airport's permanent code."""
    codes = dict(airports.select("current_code", "code").iter_rows())
    # A code published in its own right wins over another airport's new name.
    return codes | {code: code for code in airports["code"]}


def to_first_code(flights: pl.DataFrame, codes: dict[str, str]) -> pl.DataFrame:
    """Raises on a code with no airport row: its flights would join to nothing."""
    columns = ["origin", "destination"]
    flown = {code for column in columns for code in flights[column].unique()}
    if missing := sorted(flown - codes.keys()):
        raise ValueError(
            f"flights use airport codes the airport dimension lacks: {missing}. "
            "Refresh airports first; if the FAA lists the airport under another "
            "code, add it to IATA_TO_FAA_LID in refresh_airports.py."
        )
    return flights.with_columns(pl.col(columns).replace(codes))


def carry_forward(airports: pl.DataFrame, published: pl.DataFrame) -> pl.DataFrame:
    """Keep every published code: a renamed airport goes back to its first one,
    and an airport the FAA no longer lists keeps the row it had.

    The FAA site number survives a rename, which is what identifies one. A code
    or site number that is ambiguous between airports is left as the FAA has it.
    """
    published = published.filter(pl.col("code") != UNKNOWN_AIRPORT_CODE)
    unique_site = pl.col("site_number").is_unique()
    renamed = (
        airports.filter(unique_site)
        .join(
            published.filter(unique_site).select("site_number", first="code"),
            on="site_number",
        )
        .filter(
            ~pl.col("first").is_in(airports["code"].to_list()),
            ~pl.col("code").is_in(published["code"].to_list()),
        )
    )
    airports = airports.with_columns(
        pl.col("code").replace(dict(renamed.select("code", "first").iter_rows()))
    )
    delisted = published.filter(~pl.col("code").is_in(airports["code"].to_list()))
    print(
        f"  published codes: {renamed.height} renamed since, "
        f"{delisted.height} no longer listed by the FAA"
    )
    return pl.concat(
        [airports, delisted.select(airports.columns)], how="vertical_relaxed"
    )
