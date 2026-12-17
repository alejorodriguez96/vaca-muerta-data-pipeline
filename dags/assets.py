"""Assets shared between the DAGs that load raw tables and the one that transforms them."""

from airflow.sdk import Asset

RAW_BCRA_USD = Asset(name="raw_bcra_usd")
RAW_EIA_BRENT = Asset(name="raw_eia_brent")
RAW_PRODUCTION = Asset(name="raw_production")
