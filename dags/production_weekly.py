"""Vaca Muerta production: checks every week for a new publication."""

import os
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.exceptions import AirflowSkipException
from airflow.sdk import dag, task
from airflow.timetables.interval import CronDataIntervalTimetable
from assets import RAW_PRODUCTION

LOCAL_TZ = "America/Argentina/Buenos_Aires"
REDSHIFT_CONN_ID = "redshift"


@dag(
    schedule=CronDataIntervalTimetable("0 10 * * 1", timezone=LOCAL_TZ),
    start_date=pendulum.datetime(2026, 12, 1, tz=LOCAL_TZ),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=10)},
    tags=["production"],
)
def production_weekly():
    data_dir = Path(os.environ.get("DATA_DIR", "/opt/airflow/data"))
    schema = os.environ["REDSHIFT_SCHEMA"]

    @task
    def extract() -> dict:
        from vaca_muerta_data_pipeline.bronze import save_bronze
        from vaca_muerta_data_pipeline.extract.production import extract_production

        df = extract_production(data_dir / "raw" / "production")
        published = df["published_on"].iloc[0].date().isoformat()
        path = save_bronze(
            df, data_dir / "bronze", "production", f"published={published}"
        )
        return {"path": str(path), "published": published}

    @task(outlets=[RAW_PRODUCTION])
    def load(bronze: dict) -> None:
        import pandas as pd
        from airflow.providers.amazon.aws.hooks.redshift_sql import RedshiftSQLHook

        from vaca_muerta_data_pipeline.load.warehouse import (
            create_raw_tables,
            replace_table,
            table_name,
        )

        table = table_name(schema, "raw_production")
        conn = RedshiftSQLHook(redshift_conn_id=REDSHIFT_CONN_ID).get_conn()
        try:
            create_raw_tables(conn, schema)
            cursor = conn.cursor()
            cursor.execute(f"SELECT MAX(published_on) FROM {table}")
            loaded = cursor.fetchone()[0]
            if loaded is not None and loaded.isoformat() == bronze["published"]:
                raise AirflowSkipException(f"Publication {loaded} is already loaded")
            replace_table(conn, table, pd.read_parquet(bronze["path"]))
        finally:
            conn.close()

    load(extract())


production_weekly()
