from datetime import date

import pytest

from vaca_muerta_data_pipeline.dates import split_range


def test_split_range_covers_every_day_once():
    chunks = list(split_range(date(2024, 1, 1), date(2024, 1, 10), max_days=4))

    assert chunks == [
        (date(2024, 1, 1), date(2024, 1, 4)),
        (date(2024, 1, 5), date(2024, 1, 8)),
        (date(2024, 1, 9), date(2024, 1, 10)),
    ]


def test_split_range_single_day():
    assert list(split_range(date(2024, 1, 1), date(2024, 1, 1), max_days=365)) == [
        (date(2024, 1, 1), date(2024, 1, 1))
    ]


def test_split_range_rejects_reversed_dates():
    with pytest.raises(ValueError):
        list(split_range(date(2024, 1, 2), date(2024, 1, 1), max_days=10))
