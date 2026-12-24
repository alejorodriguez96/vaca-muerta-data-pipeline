import pandas as pd
import pytest

from vaca_muerta_data_pipeline.extract.production import (
    OUTPUT_COLUMNS,
    find_resource,
    parse_production,
    published_on,
)


def make_row(well_id, year, month, formation="vaca muerta"):
    return {
        "anio": year,
        "mes": month,
        "idpozo": well_id,
        "empresa": "YPF S.A.",
        "areayacimiento": "LOMA CAMPANA",
        "tipoestado": "Extracción Efectiva",
        "tipopozo": "Petrolífero",
        "prod_pet": 100.0,
        "prod_gas": 50.0,
        "prod_agua": 10.0,
        "formacion": formation,
    }


def test_parse_keeps_only_vaca_muerta():
    raw = pd.DataFrame(
        [
            make_row(1, 2026, 9),
            make_row(2, 2026, 9, formation=" Vaca Muerta "),
            make_row(3, 2026, 9, formation="lajas"),
        ]
    )

    df = parse_production(raw)

    assert list(df.columns) == OUTPUT_COLUMNS
    assert df["well_id"].tolist() == [1, 2]


def test_parse_builds_first_day_of_month_and_sorts():
    raw = pd.DataFrame([make_row(5, 2026, 9), make_row(4, 2026, 8)])

    df = parse_production(raw)

    assert df["date"].tolist() == [
        pd.Timestamp("2026-08-01"),
        pd.Timestamp("2026-09-01"),
    ]
    assert df.loc[0, "well_id"] == 4


def test_parse_returns_empty_with_columns_when_no_vaca_muerta():
    raw = pd.DataFrame([make_row(1, 2026, 9, formation="lajas")])

    df = parse_production(raw)

    assert df.empty
    assert list(df.columns) == OUTPUT_COLUMNS


def test_parse_rejects_missing_columns():
    raw = pd.DataFrame([make_row(1, 2026, 9)]).drop(columns=["prod_pet"])

    with pytest.raises(ValueError, match="prod_pet"):
        parse_production(raw)


def make_dataset(*names):
    return {
        "resources": [{"name": n, "url": f"https://x/{i}"} for i, n in enumerate(names)]
    }


def test_find_resource_returns_the_single_match():
    dataset = make_dataset("Otro archivo", "Producción No Convencional")

    resource = find_resource(dataset, "Producción No Convencional")

    assert resource["url"] == "https://x/1"


@pytest.mark.parametrize(
    "names",
    [("Otro archivo",), ("Producción No Convencional", "Producción No Convencional")],
)
def test_find_resource_fails_unless_exactly_one_match(names):
    with pytest.raises(ValueError, match="Expected 1 resource"):
        find_resource(make_dataset(*names), "Producción No Convencional")


def test_published_on_falls_back_to_created():
    resource = {"last_modified": None, "created": "2026-11-17T17:44:35.797060"}

    assert published_on(resource) == "2026-11-17"
