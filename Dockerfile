FROM apache/airflow:3.4.0-python3.13

ARG AIRFLOW_VERSION=3.4.0
ARG PYTHON_VERSION=3.13

COPY --chown=airflow:root pyproject.toml README.md /opt/pipeline/
COPY --chown=airflow:root src /opt/pipeline/src

# Install the pipeline package with the same constraints Airflow was tested
# with, so pip never upgrades a library Airflow depends on.
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" /opt/pipeline \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

# dbt lives in its own virtual environment so its dependencies never clash
# with Airflow's. PIP_USER=false because the base image sets it to true.
RUN python -m venv /home/airflow/dbt-venv \
    && PIP_USER=false /home/airflow/dbt-venv/bin/pip install --no-cache-dir "dbt-redshift==1.11.2"
