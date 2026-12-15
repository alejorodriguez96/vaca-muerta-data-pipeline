"""Daily prices: official USD rate (BCRA) and Brent spot price (EIA)."""

import os
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.sdk import dag, get_current_context, task
from airflow.timetables.interval import CronDataIntervalTimetable

LOCAL_TZ = "America/Argentina/Buenos_Aires"
REDSHIFT_CONN_ID = "redshift"
# EIA publishes about a week late, so every run reloads the last days too
LOOKBACK_DAYS = 10


def run_window() -> tuple:
    """Dates this run is responsible for, both inclusive."""
    context = get_current_context()
    end = context["data_interval_end"].date() - timedelta(days=1)
    start = context["data_interval_start"].date() - timedelta(days=LOOKBACK_DAYS)
    return start, end


@dag(
    schedule=CronDataIntervalTimetable("0 9 * * 1-5", timezone=LOCAL_TZ),
    start_date=pendulum.datetime(2026, 12, 1, tz=LOCAL_TZ),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 3, "retry_delay": timedelta(minutes=5)},
    tags=["prices"],
)
def prices_daily():
    data_dir = Path(os.environ.get("DATA_DIR", "/opt/airflow/data"))
    schema = os.environ["REDSHIFT_SCHEMA"]

    @task
    def extract(source: str) -> dict:
        from vaca_muerta_data_pipeline.bronze import save_bronze
        from vaca_muerta_data_pipeline.extract.bcra import extract_usd_rates
        from vaca_muerta_data_pipeline.extract.eia import extract_brent_prices

        extractors = {"bcra_usd": extract_usd_rates, "eia_brent": extract_brent_prices}
        start, end = run_window()
        df = extractors[source](start, end)
        path = save_bronze(df, data_dir / "bronze", source, f"run_end={end}")
        return {"path": str(path), "start": str(start), "end": str(end)}

    @task
    def create_tables() -> None:
        from airflow.providers.amazon.aws.hooks.redshift_sql import RedshiftSQLHook

        from vaca_muerta_data_pipeline.load.warehouse import create_raw_tables

        conn = RedshiftSQLHook(redshift_conn_id=REDSHIFT_CONN_ID).get_conn()
        try:
            create_raw_tables(conn, schema)
        finally:
            conn.close()

    @task
    def load(source: str, bronze: dict) -> None:
        from datetime import date

        import pandas as pd
        from airflow.providers.amazon.aws.hooks.redshift_sql import RedshiftSQLHook

        from vaca_muerta_data_pipeline.load.warehouse import (
            replace_date_range,
            table_name,
        )

        df = pd.read_parquet(bronze["path"])
        conn = RedshiftSQLHook(redshift_conn_id=REDSHIFT_CONN_ID).get_conn()
        try:
            replace_date_range(
                conn,
                table_name(schema, f"raw_{source}"),
                df,
                date.fromisoformat(bronze["start"]),
                date.fromisoformat(bronze["end"]),
            )
        finally:
            conn.close()

    # Tables are created once, before both loads. If each load created them,
    # the two parallel loads would race on CREATE TABLE in Redshift.
    tables = create_tables()
    for source in ["bcra_usd", "eia_brent"]:
        bronze = extract.override(task_id=f"extract_{source}")(source)
        tables >> load.override(task_id=f"load_{source}")(source, bronze)


prices_daily()
