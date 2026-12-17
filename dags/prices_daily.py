"""Daily prices: official USD rate (BCRA) and Brent spot price (EIA)."""

import os
from datetime import date, timedelta
from pathlib import Path

import pendulum
from airflow.sdk import Param, dag, get_current_context, task
from airflow.timetables.interval import CronDataIntervalTimetable
from assets import RAW_BCRA_USD, RAW_EIA_BRENT

LOCAL_TZ = "America/Argentina/Buenos_Aires"
REDSHIFT_CONN_ID = "redshift"
# EIA publishes about a week late, so every run reloads the last days too
LOOKBACK_DAYS = 10
# Long ranges go in chunks: BCRA returns at most 1000 records per request and
# the EIA API gets slow (timeouts) when asked for many months at once.
CHUNK_DAYS = {"bcra_usd": 365, "eia_brent": 90}
OUTLETS = {"bcra_usd": RAW_BCRA_USD, "eia_brent": RAW_EIA_BRENT}


def run_window() -> tuple[date, date]:
    """Dates this run is responsible for, both inclusive.

    A manual run with start and end params loads that range instead
    (historical backfill). Otherwise it is the run's interval plus the
    lookback days.
    """
    context = get_current_context()
    params = context["params"]
    if params.get("start") or params.get("end"):
        if not (params.get("start") and params.get("end")):
            raise ValueError("Backfill needs both start and end params")
        return date.fromisoformat(params["start"]), date.fromisoformat(params["end"])
    end = context["data_interval_end"].date() - timedelta(days=1)
    start = context["data_interval_start"].date() - timedelta(days=LOOKBACK_DAYS)
    return start, end


@dag(
    schedule=CronDataIntervalTimetable("0 9 * * 1-5", timezone=LOCAL_TZ),
    start_date=pendulum.datetime(2026, 12, 1, tz=LOCAL_TZ),
    catchup=False,
    max_active_runs=1,
    params={
        "start": Param(None, type=["null", "string"], format="date"),
        "end": Param(None, type=["null", "string"], format="date"),
    },
    default_args={"retries": 3, "retry_delay": timedelta(minutes=5)},
    tags=["prices"],
)
def prices_daily():
    data_dir = Path(os.environ.get("DATA_DIR", "/opt/airflow/data"))
    schema = os.environ["REDSHIFT_SCHEMA"]

    @task
    def extract(source: str) -> dict:
        import pandas as pd

        from vaca_muerta_data_pipeline.bronze import save_bronze
        from vaca_muerta_data_pipeline.dates import split_range
        from vaca_muerta_data_pipeline.extract.bcra import extract_usd_rates
        from vaca_muerta_data_pipeline.extract.eia import extract_brent_prices

        extractors = {"bcra_usd": extract_usd_rates, "eia_brent": extract_brent_prices}
        start, end = run_window()
        chunks = [
            extractors[source](chunk_start, chunk_end)
            for chunk_start, chunk_end in split_range(start, end, CHUNK_DAYS[source])
        ]
        df = pd.concat(chunks, ignore_index=True)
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
        load_task = load.override(task_id=f"load_{source}", outlets=[OUTLETS[source]])
        tables >> load_task(source, bronze)


prices_daily()
