"""Fetch the current weather for a city and store it in a CSV.

Runs once (@once):
  1. finds the city's coordinates (Open-Meteo geocoding API),
  2. fetches the current weather (Open-Meteo forecast API, free and keyless),
  3. stores it in a CSV, one row per city (re-running updates the row).

Change the city with "Trigger DAG w/ config": {"city": "Casablanca"}.
"""

from __future__ import annotations

from datetime import datetime

import requests

try:
    from airflow.sdk import dag, task  # Airflow 3
except ImportError:  # pragma: no cover
    from airflow.decorators import dag, task  # Airflow 2

from pipeline_utils import data_dir, upsert_csv

GEOCODING_URL = "https://geocoding-api.open-meteo.com/v1/search"
FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
OUTPUT_NAME = "weather.csv"
FIELDNAMES = [
    "ville", "pays", "latitude", "longitude", "date_heure",
    "temperature_c", "humidite_pct", "vent_kmh", "code_meteo", "source",
]


def geocode_city(city: str) -> dict:
    """Return the name, country and coordinates of the best match for `city`."""
    r = requests.get(
        GEOCODING_URL,
        params={"name": city, "count": 1, "language": "en", "format": "json"},
        timeout=30,
    )
    r.raise_for_status()
    results = r.json().get("results")
    if not results:
        raise ValueError(f"City not found: {city}")
    place = results[0]
    return {
        "ville": place["name"],
        "pays": place.get("country"),
        "latitude": place["latitude"],
        "longitude": place["longitude"],
    }


def current_weather(location: dict) -> dict:
    """Return `location` enriched with the current weather there."""
    r = requests.get(
        FORECAST_URL,
        params={
            "latitude": location["latitude"],
            "longitude": location["longitude"],
            "current": "temperature_2m,relative_humidity_2m,wind_speed_10m,weather_code",
            "timezone": "auto",
        },
        timeout=30,
    )
    r.raise_for_status()
    current = r.json()["current"]
    return {
        **location,
        "date_heure": current["time"],
        "temperature_c": current["temperature_2m"],
        "humidite_pct": current["relative_humidity_2m"],
        "vent_kmh": current["wind_speed_10m"],
        "code_meteo": current["weather_code"],
        "source": "open-meteo.com",
    }


@dag(
    dag_id="weather_to_csv",
    description="Fetch the current weather for a city and store it in a CSV",
    schedule="@once",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    params={"city": "Rabat"},
    tags=["api", "csv", "etl"],
)
def weather_to_csv():
    @task
    def geocode(city: str) -> dict:
        location = geocode_city(city)
        print(f"Coordinates: {location}")
        return location

    @task
    def extract(location: dict) -> dict:
        record = current_weather(location)
        print(f"Weather: {record}")
        return record

    @task
    def load(record: dict) -> str:
        target = data_dir() / OUTPUT_NAME
        total = upsert_csv(target, record, key="ville", fieldnames=FIELDNAMES)
        print(f"Saved to {target} ({total} cities)")
        return str(target)

    load(extract(geocode("{{ params.city }}")))


weather_to_csv()
