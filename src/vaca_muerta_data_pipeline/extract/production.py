from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pandas as pd
import requests

CKAN_API_URL = "https://datos.energia.gob.ar/api/3/action"
DATASET_NAME = "produccion-de-petroleo-y-gas-por-pozo"
RESOURCE_NAME = "Producción de Pozos de Gas y Petróleo No Convencional"
METADATA_TIMEOUT_SECONDS = 30
DOWNLOAD_TIMEOUT_SECONDS = 60
CHUNK_SIZE_BYTES = 1024 * 1024

TARGET_FORMATION = "vaca muerta"
FORMATION_COLUMN = "formacion"
SOURCE_COLUMNS = {
    "anio": "year",
    "mes": "month",
    "idpozo": "well_id",
    "empresa": "company",
    "areayacimiento": "field",
    "tipoestado": "well_status",
    "tipopozo": "well_type",
    "prod_pet": "oil_m3",
    "prod_gas": "gas_thousand_m3",
    "prod_agua": "water_m3",
}
OUTPUT_COLUMNS = [
    "date",
    "well_id",
    "company",
    "field",
    "well_status",
    "well_type",
    "oil_m3",
    "gas_thousand_m3",
    "water_m3",
]


def fetch_dataset_metadata() -> dict[str, Any]:
    url = f"{CKAN_API_URL}/package_show"
    params = {"id": DATASET_NAME}
    response = requests.get(url, params=params, timeout=METADATA_TIMEOUT_SECONDS)
    response.raise_for_status()

    payload = response.json()
    if not payload["success"]:
        raise RuntimeError(f"CKAN package_show failed for {DATASET_NAME}")
    return payload["result"]


def find_resource(dataset: dict[str, Any], name: str) -> dict[str, Any]:
    matches = [
        resource for resource in dataset["resources"] if resource["name"] == name
    ]
    if len(matches) != 1:
        raise ValueError(f"Expected 1 resource named {name!r}, found {len(matches)}")
    return matches[0]


def published_on(resource: dict[str, Any]) -> str:
    timestamp = resource["last_modified"] or resource["created"]
    return datetime.fromisoformat(timestamp).date().isoformat()


def download_file(url: str, destination: Path) -> Path:
    destination.parent.mkdir(parents=True, exist_ok=True)
    partial = destination.with_suffix(".part")
    with requests.get(url, stream=True, timeout=DOWNLOAD_TIMEOUT_SECONDS) as response:
        response.raise_for_status()
        with open(partial, "wb") as f:
            f.writelines(response.iter_content(chunk_size=CHUNK_SIZE_BYTES))
    partial.replace(destination)
    return destination


def parse_production(raw: pd.DataFrame) -> pd.DataFrame:
    """Keep Vaca Muerta wells as one row per well and month.

    Raises:
        ValueError: If the file is missing any expected column.
    """
    expected = [FORMATION_COLUMN, *SOURCE_COLUMNS]
    missing = [c for c in expected if c not in raw.columns]
    if missing:
        raise ValueError(f"Missing columns in production file: {missing}")

    formation = raw[FORMATION_COLUMN].str.strip().str.lower()
    df = raw.loc[formation == TARGET_FORMATION, list(SOURCE_COLUMNS)]
    df = df.rename(columns=SOURCE_COLUMNS)
    df["date"] = pd.to_datetime({"year": df["year"], "month": df["month"], "day": 1})
    df = df[OUTPUT_COLUMNS]
    return df.sort_values(["date", "well_id"]).reset_index(drop=True)


def extract_production(download_dir: Path) -> pd.DataFrame:
    """Download the latest production file if it is new, then parse it.

    The file goes under a folder named after its publication date, so a
    rerun without a new publication reuses the file already downloaded.
    """
    resource = find_resource(fetch_dataset_metadata(), RESOURCE_NAME)
    published = published_on(resource)
    path = download_dir / f"published={published}" / "production.csv"
    if not path.exists():
        download_file(resource["url"], path)

    raw = pd.read_csv(path, usecols=[FORMATION_COLUMN, *SOURCE_COLUMNS])
    df = parse_production(raw)
    df["published_on"] = pd.to_datetime(published)
    df["extracted_at"] = datetime.now(UTC)
    return df
