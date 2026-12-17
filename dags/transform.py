"""Silver and gold: runs dbt every time the raw tables change."""

from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag
from assets import RAW_BCRA_USD, RAW_EIA_BRENT, RAW_PRODUCTION

LOCAL_TZ = "America/Argentina/Buenos_Aires"
DBT_BIN = "/home/airflow/dbt-venv/bin/dbt"
DBT_PROJECT_DIR = "/opt/airflow/transform"

# dbt reads its credentials from these variables. They are filled from the
# Airflow "redshift" connection at run time, so the password lives in one place.
DBT_ENV = {
    "DBT_HOST": "{{ conn.redshift.host }}",
    "DBT_USER": "{{ conn.redshift.login }}",
    "DBT_PASSWORD": "{{ conn.redshift.password }}",
    "DBT_DBNAME": "{{ conn.redshift.schema }}",
    "DBT_TARGET_PATH": "/tmp/dbt/target",
    "DBT_LOG_PATH": "/tmp/dbt/logs",
    "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
}


@dag(
    # Runs when both price tables were updated, or when production was.
    schedule=(RAW_BCRA_USD & RAW_EIA_BRENT) | RAW_PRODUCTION,
    start_date=pendulum.datetime(2026, 12, 1, tz=LOCAL_TZ),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["dbt"],
)
def transform():
    BashOperator(
        task_id="dbt_build",
        bash_command=(
            f"{DBT_BIN} build --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROJECT_DIR}"
        ),
        env=DBT_ENV,
        append_env=True,
    )


transform()
