"""
Interroger une API météo et automatiser avec Airflow

DAG exécuté une seule fois (@once) qui :
  1. trouve les coordonnées d'une ville (API de géocodage Open-Meteo),
  2. récupère la météo actuelle (API Open-Meteo, gratuite et sans clé),
  3. enregistre ces données dans un fichier CSV.

La ville se change au lancement : Trigger DAG w/ config -> {"city": "Casablanca"}.
"""

import csv
import os
from datetime import datetime

import requests

# Compatible Airflow 2.x et Airflow 3.x
try:
    from airflow.sdk import dag, task  # Airflow 3
except ImportError:
    from airflow.decorators import dag, task  # Airflow 2

GEOCODING_URL = "https://geocoding-api.open-meteo.com/v1/search"
FORECAST_URL = "https://api.open-meteo.com/v1/forecast"

OUTPUT_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "output")
OUTPUT_FILE = os.path.join(OUTPUT_DIR, "weather.csv")

FIELDNAMES = [
    "ville", "pays", "latitude", "longitude", "date_heure",
    "temperature_c", "humidite_pct", "vent_kmh", "code_meteo", "source",
]


@dag(
    dag_id="weather_to_csv",
    description="Interroger une API météo et enregistrer le résultat en CSV",
    schedule="@once",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    params={"city": "Rabat"},
    tags=["api", "meteo", "csv"],
)
def weather_to_csv():

    @task
    def geocode(city: str) -> dict:
        """Trouve latitude/longitude de la ville."""
        r = requests.get(
            GEOCODING_URL,
            params={"name": city, "count": 1, "language": "fr", "format": "json"},
            timeout=30,
        )
        r.raise_for_status()
        results = r.json().get("results")
        if not results:
            raise ValueError(f"Ville introuvable : {city}")
        place = results[0]
        location = {
            "ville": place["name"],
            "pays": place.get("country"),
            "latitude": place["latitude"],
            "longitude": place["longitude"],
        }
        print(f"Coordonnées : {location}")
        return location

    @task
    def extract(location: dict) -> dict:
        """Récupère la météo actuelle pour ces coordonnées."""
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
        record = {
            **location,
            "date_heure": current["time"],
            "temperature_c": current["temperature_2m"],
            "humidite_pct": current["relative_humidity_2m"],
            "vent_kmh": current["wind_speed_10m"],
            "code_meteo": current["weather_code"],
            "source": "open-meteo.com",
        }
        print(f"Météo extraite : {record}")
        return record

    @task
    def load(record: dict) -> str:
        """Enregistre les données dans un fichier CSV."""
        os.makedirs(OUTPUT_DIR, exist_ok=True)
        with open(OUTPUT_FILE, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=FIELDNAMES)
            writer.writeheader()
            writer.writerow(record)
        print(f"Données enregistrées dans {OUTPUT_FILE}")
        return OUTPUT_FILE

    load(extract(geocode("{{ params.city }}")))


weather_to_csv()
