"""Tests for the EIA extraction module."""

from datetime import date

import pandas as pd
import pytest

from vaca_muerta_data_pipeline.extract.eia import (
    OUTPUT_COLUMNS,
    fetch_brent_prices,
    parse_brent_prices,
)


def make_record(period: str, value: str, units: str = "$/BBL") -> dict:
    """Build one EIA record with the fields parse_brent_prices uses."""
    return {"period": period, "series": "RBRTE", "value": value, "units": units}


SAMPLE_PAYLOAD = {
    "response": {
        "total": "2",
        "data": [
            make_record("2026-11-24", "91.8"),
            make_record("2026-11-23", "91.2"),
        ],
    }
}

EMPTY_PAYLOAD = {"response": {"total": "0", "data": []}}


def test_parse_returns_one_row_per_date_sorted_ascending():
    df = parse_brent_prices(SAMPLE_PAYLOAD)

    assert list(df.columns) == OUTPUT_COLUMNS
    assert len(df) == 2
    assert df["date"].is_monotonic_increasing
    assert df.loc[0, "price_usd"] == 91.2


def test_parse_converts_price_text_to_number():
    df = parse_brent_prices(SAMPLE_PAYLOAD)

    assert pd.api.types.is_float_dtype(df["price_usd"])


def test_parse_empty_response_returns_empty_dataframe_with_columns():
    df = parse_brent_prices(EMPTY_PAYLOAD)

    assert df.empty
    assert list(df.columns) == OUTPUT_COLUMNS


def test_parse_rejects_unexpected_units():
    payload = {"response": {"data": [make_record("2026-11-24", "91.8", units="$/GAL")]}}

    with pytest.raises(ValueError, match="Unexpected units"):
        parse_brent_prices(payload)


def test_fetch_rejects_start_after_end():
    with pytest.raises(ValueError):
        fetch_brent_prices(date(2026, 11, 24), date(2026, 11, 17), api_key="fake-key")
