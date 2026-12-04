"""Fetch facts about a country from a public API and store them in a CSV.

Runs once (@once); trigger it again with a config such as {"country": "japan"}
to add more countries. Each country is one row: re-running updates it.

Primary source: REST Countries v3.1. Fallback: the World Bank API (free, no
key), used automatically when REST Countries does not answer (v3.1 is
deprecated and v5 requires an API key).
"""

from __future__ import annotations

from datetime import datetime

import requests

try:
    from airflow.sdk import dag, task  # Airflow 3
except ImportError:  # pragma: no cover
    from airflow.decorators import dag, task  # Airflow 2

from pipeline_utils import data_dir, upsert_csv

RESTCOUNTRIES_URL = "https://restcountries.com/v3.1/name/{country}"
WORLDBANK_COUNTRIES_URL = "https://api.worldbank.org/v2/country?format=json&per_page=400"
WORLDBANK_POP_URL = (
    "https://api.worldbank.org/v2/country/{code}/indicator/SP.POP.TOTL?format=json&mrnev=1"
)
OUTPUT_NAME = "countries.csv"
FIELDNAMES = [
    "nom", "capitale", "population", "region",
    "latitude", "longitude", "source", "date_extraction",
]


def fetch_from_restcountries(country: str) -> dict:
    """Source 1: REST Countries v3.1."""
    r = requests.get(RESTCOUNTRIES_URL.format(country=country), timeout=30)
    r.raise_for_status()
    data = r.json()
    if not isinstance(data, list) or not data:
        raise ValueError(f"Unexpected REST Countries response: {data}")
    c = data[0]
    latlng = c.get("capitalInfo", {}).get("latlng") or c.get("latlng") or [None, None]
    return {
        "nom": c["name"]["common"],
        "capitale": ", ".join(c.get("capital", [])),
        "population": c.get("population"),
        "region": c.get("region"),
        "latitude": latlng[0],
        "longitude": latlng[1],
        "source": "restcountries.com",
    }


def fetch_from_worldbank(country: str) -> dict:
    """Source 2 (fallback): World Bank API."""
    r = requests.get(WORLDBANK_COUNTRIES_URL, timeout=30)
    r.raise_for_status()
    countries = r.json()[1]
    match = next(
        (c for c in countries
         if c["name"].lower() == country.lower()
         and c["region"]["value"] != "Aggregates"),
        None,
    )
    if match is None:
        raise ValueError(f"Country not found in the World Bank API: {country}")

    pop = requests.get(WORLDBANK_POP_URL.format(code=match["id"]), timeout=30)
    pop.raise_for_status()
    pop_data = pop.json()[1]

    return {
        "nom": match["name"],
        "capitale": match["capitalCity"],
        "population": pop_data[0]["value"] if pop_data else None,
        "region": match["region"]["value"].strip(),
        "latitude": float(match["latitude"]) if match.get("latitude") else None,
        "longitude": float(match["longitude"]) if match.get("longitude") else None,
        "source": "api.worldbank.org",
    }


def fetch_country(country: str) -> dict:
    """Try REST Countries first, then fall back to the World Bank."""
    try:
        return fetch_from_restcountries(country)
    except Exception as e:  # noqa: BLE001 - any failure triggers the fallback
        print(f"REST Countries unavailable ({e}), falling back to the World Bank")
        return fetch_from_worldbank(country)


@dag(
    dag_id="rest_countries_to_csv",
    description="Fetch country facts from a public API and store them in a CSV",
    schedule="@once",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,  # one run at a time, so the CSV is never written in parallel
    params={"country": "morocco"},  # change it with "Trigger DAG w/ config"
    tags=["api", "csv", "etl"],
)
def rest_countries_to_csv():
    @task
    def extract(country: str) -> dict:
        record = fetch_country(country)
        print(f"Extracted: {record}")
        return record

    @task
    def load(record: dict) -> str:
        record["date_extraction"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        target = data_dir() / OUTPUT_NAME
        total = upsert_csv(target, record, key="nom", fieldnames=FIELDNAMES)
        print(f"Saved to {target} ({total} countries)")
        return str(target)

    load(extract("{{ params.country }}"))


rest_countries_to_csv()
