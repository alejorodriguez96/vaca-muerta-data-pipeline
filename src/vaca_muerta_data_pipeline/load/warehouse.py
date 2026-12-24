from datetime import date
from typing import Any

import pandas as pd

BATCH_SIZE_ROWS = 1000

RAW_TABLES = {
    "raw_bcra_usd": """
        date DATE NOT NULL,
        currency VARCHAR(3) NOT NULL,
        rate DOUBLE PRECISION,
        extracted_at TIMESTAMPTZ NOT NULL
    """,
    "raw_eia_brent": """
        date DATE NOT NULL,
        series VARCHAR(16) NOT NULL,
        price_usd DOUBLE PRECISION,
        extracted_at TIMESTAMPTZ NOT NULL
    """,
    "raw_production": """
        date DATE NOT NULL,
        well_id BIGINT NOT NULL,
        company VARCHAR(256),
        field VARCHAR(256),
        well_status VARCHAR(128),
        well_type VARCHAR(128),
        oil_m3 DOUBLE PRECISION,
        gas_thousand_m3 DOUBLE PRECISION,
        water_m3 DOUBLE PRECISION,
        published_on DATE NOT NULL,
        extracted_at TIMESTAMPTZ NOT NULL
    """,
}


def table_name(schema: str, table: str) -> str:
    """Return schema.table with the schema quoted.

    Quoting allows schema names that are not plain identifiers, such as
    names starting with a digit.
    """
    return f'"{schema}".{table}'


def create_raw_tables(conn: Any, schema: str) -> None:
    """Create the raw tables if they do not exist yet."""
    cursor = conn.cursor()
    for table, columns in RAW_TABLES.items():
        cursor.execute(
            f"CREATE TABLE IF NOT EXISTS {table_name(schema, table)} ({columns})"
        )
    conn.commit()


def to_rows(df: pd.DataFrame) -> list[tuple]:
    """Turn a DataFrame into plain Python tuples a database driver accepts.

    Business dates (datetime without time zone) become date, timestamps with
    time zone stay datetime, and missing values become None.
    """
    df = df.copy()
    for column in df.select_dtypes(include="datetime64").columns:
        df[column] = df[column].dt.date

    def to_python(value: Any) -> Any:
        if pd.isna(value):
            return None
        if isinstance(value, pd.Timestamp):
            return value.to_pydatetime()
        return value

    return [
        tuple(to_python(v) for v in row)
        for row in df.astype(object).itertuples(index=False, name=None)
    ]


def insert_statement(table: str, columns: list[str], n_rows: int) -> str:
    """Build one INSERT with n_rows groups of placeholders."""
    row = "(" + ", ".join(["%s"] * len(columns)) + ")"
    values = ", ".join([row] * n_rows)
    return f"INSERT INTO {table} ({', '.join(columns)}) VALUES {values}"


def insert_dataframe(cursor: Any, table: str, df: pd.DataFrame) -> None:
    """Insert all rows in batches, many rows per statement."""
    rows = to_rows(df)
    columns = list(df.columns)
    for start in range(0, len(rows), BATCH_SIZE_ROWS):
        batch = rows[start : start + BATCH_SIZE_ROWS]
        params = [value for row in batch for value in row]
        cursor.execute(insert_statement(table, columns, len(batch)), params)


def replace_date_range(
    conn: Any, table: str, df: pd.DataFrame, start: date, end: date
) -> None:
    """Delete the rows between start and end (inclusive) and insert df.

    Both steps run in one transaction: if the insert fails, the delete is
    rolled back and the table keeps its previous data.
    """
    cursor = conn.cursor()
    try:
        cursor.execute(
            f"DELETE FROM {table} WHERE date BETWEEN %s AND %s", [start, end]
        )
        insert_dataframe(cursor, table, df)
        conn.commit()
    except Exception:
        conn.rollback()
        raise


def replace_table(conn: Any, table: str, df: pd.DataFrame) -> None:
    """Replace the whole content of table with df in one transaction.

    Uses DELETE instead of TRUNCATE because TRUNCATE commits on its own in
    Redshift and would leave the table empty if the insert failed.
    """
    cursor = conn.cursor()
    try:
        cursor.execute(f"DELETE FROM {table}")
        insert_dataframe(cursor, table, df)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
