from datetime import UTC, date, datetime

import pandas as pd
import pytest

from vaca_muerta_data_pipeline.load import warehouse
from vaca_muerta_data_pipeline.load.warehouse import (
    insert_statement,
    replace_date_range,
    table_name,
    to_rows,
)


class FakeCursor:
    def __init__(self, fail_on_insert=False):
        self.statements = []
        self.fail_on_insert = fail_on_insert

    def execute(self, sql, params=None):
        if self.fail_on_insert and sql.startswith("INSERT"):
            raise RuntimeError("insert failed")
        self.statements.append((sql, params))


class FakeConnection:
    def __init__(self, cursor):
        self._cursor = cursor
        self.committed = False
        self.rolled_back = False

    def cursor(self):
        return self._cursor

    def commit(self):
        self.committed = True

    def rollback(self):
        self.rolled_back = True


def make_prices(n_rows):
    return pd.DataFrame(
        {
            "date": pd.date_range("2026-12-01", periods=n_rows),
            "rate": [1000.0] * n_rows,
            "extracted_at": datetime(2026, 12, 12, tzinfo=UTC),
        }
    )


def test_to_rows_converts_dates_timestamps_and_missing_values():
    df = make_prices(1)
    df.loc[0, "rate"] = None

    rows = to_rows(df)

    assert rows == [(date(2026, 12, 1), None, datetime(2026, 12, 12, tzinfo=UTC))]
    assert type(rows[0][2]) is datetime


def test_insert_statement_has_one_group_per_row():
    sql = insert_statement("raw_x", ["a", "b"], 2)

    assert sql == "INSERT INTO raw_x (a, b) VALUES (%s, %s), (%s, %s)"


def test_replace_date_range_deletes_then_inserts_in_batches(monkeypatch):
    monkeypatch.setattr(warehouse, "BATCH_SIZE_ROWS", 2)
    cursor = FakeCursor()
    conn = FakeConnection(cursor)

    replace_date_range(
        conn, "raw_x", make_prices(3), date(2026, 12, 1), date(2026, 12, 3)
    )

    sqls = [sql for sql, _ in cursor.statements]
    assert sqls[0].startswith("DELETE FROM raw_x WHERE date BETWEEN")
    assert len(sqls) == 3  # delete + 2 batches (2 rows and 1 row)
    assert conn.committed


def test_replace_date_range_rolls_back_when_insert_fails():
    conn = FakeConnection(FakeCursor(fail_on_insert=True))

    with pytest.raises(RuntimeError):
        replace_date_range(
            conn, "raw_x", make_prices(1), date(2026, 12, 1), date(2026, 12, 1)
        )

    assert conn.rolled_back
    assert not conn.committed


def test_table_name_quotes_schema_starting_with_digit():
    assert table_name("2026_user_schema", "raw_x") == '"2026_user_schema".raw_x'
