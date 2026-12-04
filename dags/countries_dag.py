"""
Activité 9 : Interroger une API et automatiser avec Airflow

DAG exécuté une seule fois (@once) qui :
  1. interroge une API pour un pays donné,
  2. extrait le nom, la capitale, la population et la région,
  3. enregistre ces données dans un fichier CSV.

Source principale : API REST Countries (v3.1), comme demandé dans l'énoncé.
Source de secours : API de la Banque mondiale (gratuite, sans clé), utilisée
automatiquement si REST Countries ne répond pas (depuis fin 2026 la v3.1 est
dépréciée et la v5 exige une clé API).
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

RESTCOUNTRIES_URL = "https://restcountries.com/v3.1/name/{country}"
WORLDBANK_COUNTRIES_URL = "https://api.worldbank.org/v2/country?format=json&per_page=400"
WORLDBANK_POP_URL = (
    "https://api.worldbank.org/v2/country/{code}/indicator/SP.POP.TOTL?format=json&mrnev=1"
)

# Dans Docker : /opt/airflow/data (dossier partagé avec le dashboard Streamlit).
# En local : dags/output.
OUTPUT_DIR = (
    "/opt/airflow/data"
    if os.path.isdir("/opt/airflow/data")
    else os.path.join(os.path.dirname(os.path.abspath(__file__)), "output")
)
OUTPUT_FILE = os.path.join(OUTPUT_DIR, "countries.csv")
FIELDNAMES = [
    "nom", "capitale", "population", "region",
    "latitude", "longitude", "source", "date_extraction",
]


def fetch_from_restcountries(country: str) -> dict:
    """Source 1 : REST Countries v3.1."""
    r = requests.get(RESTCOUNTRIES_URL.format(country=country), timeout=30)
    r.raise_for_status()
    data = r.json()
    if not isinstance(data, list) or not data:
        raise ValueError(f"Réponse inattendue de REST Countries : {data}")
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
    """Source 2 (secours) : API Banque mondiale."""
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
        raise ValueError(f"Pays introuvable dans l'API Banque mondiale : {country}")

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


@dag(
    dag_id="rest_countries_to_csv",
    description="Interroger une API pays et enregistrer le résultat en CSV",
    schedule="@once",               # s'exécute une seule fois
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,              # un run à la fois (évite d'écrire le CSV en parallèle)
    params={"country": "morocco"},  # pays modifiable au lancement (Trigger DAG w/ config)
    tags=["atelier9", "api", "csv"],
)
def rest_countries_to_csv():

    @task
    def extract(country: str) -> dict:
        """Interroge l'API (REST Countries, sinon Banque mondiale) et extrait
        nom, capitale, population et région."""
        try:
            record = fetch_from_restcountries(country)
        except Exception as e:
            print(f"REST Countries indisponible ({e}) -> bascule sur la Banque mondiale")
            record = fetch_from_worldbank(country)
        print(f"Données extraites : {record}")
        return record

    @task
    def load(record: dict) -> str:
        """Enregistre les données dans un fichier CSV (une ligne par pays :
        le pays est mis à jour s'il existe déjà, ajouté sinon)."""
        os.makedirs(OUTPUT_DIR, exist_ok=True)
        record["date_extraction"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        rows = []
        if os.path.exists(OUTPUT_FILE):
            with open(OUTPUT_FILE, newline="", encoding="utf-8") as f:
                rows = [r for r in csv.DictReader(f) if r.get("nom") != record["nom"]]
        rows.append(record)

        with open(OUTPUT_FILE, "w", newline="", encoding="utf-8") as f:
            # ordre fixe : XCom ne conserve pas l'ordre des clés du dictionnaire
            writer = csv.DictWriter(f, fieldnames=FIELDNAMES, extrasaction="ignore")
            writer.writeheader()
            writer.writerows(rows)
        print(f"Données enregistrées dans {OUTPUT_FILE} ({len(rows)} pays)")
        return OUTPUT_FILE

    load(extract("{{ params.country }}"))


rest_countries_to_csv()
