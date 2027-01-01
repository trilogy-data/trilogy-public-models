"""Offline checks of the FAA refresh scripts; no downloads or GCS writes."""

import sys
from datetime import date
from pathlib import Path

import httpx
import polars as pl
import pytest

INGEST = Path(__file__).parents[1] / "trilogy_public_models/duckdb/faa/ingest"
sys.path.insert(0, str(INGEST))

import airport_codes
import gcs
import publish_flights
import refresh_flights


def month_frame(origin: str, dest: str) -> pl.DataFrame:
    row = dict.fromkeys(refresh_flights.NEEDED_COLUMNS, "1")
    row |= {"FlightDate": "2026-08-01", "Origin": origin, "Dest": dest}
    return pl.DataFrame([row])


def airports(**site_by_code: str) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "code": [*site_by_code],
            "site_number": [*site_by_code.values()],
            "current_code": [*site_by_code],
        }
    )


def codes_of(dim: pl.DataFrame) -> dict[str, str]:
    assert dim["code"].is_unique().all()
    return dict(dim.select("code", "current_code").iter_rows())


def test_a_renamed_airport_keeps_its_first_code():
    published = airports(PBI="1", JFK="2")
    dim = airport_codes.carry_forward(airports(DJT="1", JFK="2"), published)
    assert codes_of(dim) == {"PBI": "DJT", "JFK": "JFK"}
    # and still does the month after, and after a second rename
    dim = airport_codes.carry_forward(airports(DJT="1", JFK="2"), dim)
    assert codes_of(dim) == {"PBI": "DJT", "JFK": "JFK"}
    dim = airport_codes.carry_forward(airports(XYZ="1", JFK="2"), dim)
    assert codes_of(dim) == {"PBI": "XYZ", "JFK": "JFK"}


def test_a_delisted_airport_keeps_its_row():
    published = airports(OLD="1", JFK="2", UNKNOWN="UNK")
    dim = airport_codes.carry_forward(airports(JFK="2", NEW="3"), published)
    assert codes_of(dim) == {"JFK": "JFK", "NEW": "NEW", "OLD": "OLD"}


def test_swapped_and_reused_codes_stay_unique():
    published = airports(AAA="1", BBB="2", CCC="3")
    listed = airports(AAA="2", BBB="1", CCC="4", DDD="3")
    dim = airport_codes.carry_forward(listed, published)
    assert codes_of(dim) == {"AAA": "AAA", "BBB": "BBB", "CCC": "CCC", "DDD": "DDD"}


def test_flights_are_mapped_to_first_codes():
    dim = airports(PBI="1", JFK="2", UNKNOWN="UNK").with_columns(
        current_code=pl.col("code").replace("PBI", "DJT")
    )
    codes = airport_codes.first_codes(dim)
    for origin, expected in (("DJT", "PBI"), ("PBI", "PBI"), ("", "UNKNOWN")):
        out = refresh_flights.transform(month_frame(origin, "JFK"))
        out = airport_codes.to_first_code(out, codes)
        assert out.select("origin", "destination").row(0) == (expected, "JFK")
    with pytest.raises(ValueError, match="ZZZ"):
        airport_codes.to_first_code(
            refresh_flights.transform(month_frame("ZZZ", "JFK")), codes
        )


def test_a_month_that_cannot_be_fetched_stops_the_refresh(monkeypatch, tmp_path):
    def fail(*_):
        raise httpx.ConnectError("down")

    monkeypatch.setattr(refresh_flights, "download_zip", fail)
    monkeypatch.setattr(refresh_flights, "RAW_DIR", tmp_path)
    monkeypatch.setattr(
        refresh_flights, "read_published_airports", lambda: airports(JFK="2")
    )
    monkeypatch.setattr(refresh_flights, "WATERMARK_PATH", tmp_path / "watermark")
    monkeypatch.setattr(refresh_flights.time, "sleep", lambda _: None)
    args = ["--start", "2026-01", "--end", "2026-02", "--output-dir", str(tmp_path)]
    with pytest.raises(httpx.ConnectError):
        refresh_flights.main(args)
    assert not (tmp_path / "watermark").exists()


def test_latest_posted_month_skips_html_answers(monkeypatch):
    class Client:
        def head(self, url):
            kind = "application/x-zip-compressed" if "2026_10" in url else "text/html"
            return httpx.Response(200, headers={"content-type": kind})

    monkeypatch.setattr(
        refresh_flights,
        "last_complete_month",
        lambda today=None, real=refresh_flights.last_complete_month: real(
            today or date(2027, 1, 2)
        ),
    )
    assert refresh_flights.latest_posted_month(Client()) == refresh_flights.MonthKey(
        2026, 10
    )


def test_a_year_the_models_do_not_list_blocks_the_watermark():
    publish_flights.check_models_list([Path("flights_v3_2026.parquet")])
    with pytest.raises(SystemExit, match="flights_v3_2099"):
        publish_flights.check_models_list([Path("flights_v3_2099.parquet")])


def test_upload_uses_the_hmac_pair_when_present(monkeypatch, tmp_path):
    calls = []
    monkeypatch.setattr(gcs, "_put_hmac", lambda *a: calls.append("hmac"))
    monkeypatch.setattr(gcs, "_put_adc", lambda *a: calls.append("adc"))
    for name in ("GOOGLE_HMAC_KEY", "GOOGLE_HMAC_SECRET"):
        monkeypatch.delenv(name, raising=False)
    gcs.upload(tmp_path, "x")
    monkeypatch.setenv("GOOGLE_HMAC_KEY", "k")
    monkeypatch.setenv("GOOGLE_HMAC_SECRET", "s")
    gcs.upload(tmp_path, "x")
    assert calls == ["adc", "hmac"]


@pytest.mark.parametrize(
    "cache_control, seconds",
    [("public, max-age=300", 300), ("no-cache", 0), (None, 3600)],
)
def test_cache_lifetime_of_a_replaced_object(monkeypatch, cache_control, seconds):
    headers = {} if cache_control is None else {"Cache-Control": cache_control}
    monkeypatch.setattr(gcs, "_head", lambda *_: headers)
    assert gcs.cache_lifetime("x") == seconds
    monkeypatch.setattr(gcs, "_head", lambda *_: None)
    assert gcs.cache_lifetime("x") == 0
