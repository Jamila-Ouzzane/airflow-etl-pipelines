# Airflow ETL pipelines + Streamlit dashboard

[![CI](https://github.com/Jamila-Ouzzane/airflow-etl-pipelines/actions/workflows/ci.yml/badge.svg)](https://github.com/Jamila-Ouzzane/airflow-etl-pipelines/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-3.1-017CEE?logo=apacheairflow&logoColor=white)
![Docker](https://img.shields.io/badge/Docker%20Compose-2496ED?logo=docker&logoColor=white)
![pandas](https://img.shields.io/badge/pandas-150458?logo=pandas&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-FF4B4B?logo=streamlit&logoColor=white)

Three data pipelines orchestrated with **Apache Airflow 3** (CeleryExecutor, PostgreSQL, Redis) running in **Docker Compose**. They ingest a local CSV and two public REST APIs, and a **Streamlit** dashboard turns the results into charts and a map.

![Dashboard: grades tab](docs/dashboard-grades.png)

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        CSV[(Students CSV)]
        RC[REST Countries API<br/>+ World Bank fallback]
        OM[Open-Meteo API<br/>geocoding + forecast]
    end

    subgraph Airflow["Airflow 3 · Docker Compose"]
        D1[lecture_excel_dag<br/>profile · filter · export]
        D2[rest_countries_to_csv<br/>extract · load]
        D3[weather_to_csv<br/>geocode · extract · load]
    end

    DATA[(data/<br/>shared volume)]
    UI[Streamlit dashboard<br/>:8501]

    CSV --> D1 --> DATA
    RC --> D2 --> DATA
    OM --> D3 --> DATA
    DATA --> UI
```

| Pipeline | What it does | Output |
| --- | --- | --- |
| `lecture_excel_dag` | Reads the students CSV, logs its shape and summary statistics, keeps grades ≥ 12, and prepares the chart data | `resultat_filtre.csv`, `donnees_graphique.csv` |
| `rest_countries_to_csv` | Fetches a country's capital, population, region and coordinates. **Falls back to the World Bank API** when REST Countries is unavailable | `countries.csv` (one row per country) |
| `weather_to_csv` | Geocodes a city, then fetches its current temperature, humidity, wind and conditions | `weather.csv` (one row per city) |

The API pipelines take a parameter (`country` or `city`) through **Trigger DAG w/ config**. Re-running a pipeline updates that country's or city's row (an *upsert*), so runs are idempotent and never add duplicate rows.

## Screenshots

| Airflow: all pipelines green | Airflow: task graph of the CSV pipeline |
| --- | --- |
| ![Airflow DAG list](docs/airflow-dags.png) | ![Airflow graph view](docs/airflow-graph.png) |

| Dashboard: countries map | Dashboard: weather |
| --- | --- |
| ![Countries tab](docs/dashboard-countries.png) | ![Weather tab](docs/dashboard-weather.png) |

## Quick start

Requires Docker Desktop.

```bash
cp .env.example .env              # Windows: copy .env.example .env
docker compose up airflow-init
docker compose up -d --build
```

- Airflow UI: <http://localhost:8081> (login `airflow` / `airflow`). Turn on a DAG and click **Trigger**.
- Dashboard: <http://localhost:8501>. Each tab fills in as soon as its DAG has run.

To add data, open a DAG, choose **Trigger DAG w/ config**, and pass `{"country": "japan"}` or `{"city": "Casablanca"}`.

Stop everything with `docker compose down`. The files in `data/` stay on disk.

## Engineering notes

- **TaskFlow API**: tasks are plain Python functions. The data logic (`load_students`, `filter_passing`, `fetch_country`, `upsert_csv`…) sits outside the task wrappers, so it can be unit-tested without running Airflow.
- **Resilient ingestion**: every HTTP call has a timeout and checks its status code. The countries pipeline switches to a second provider if the first one fails.
- **Safe writes**: `max_active_runs=1` on the API DAGs prevents two runs from writing the same CSV at once, and the column order is fixed because XCom does not preserve dictionary key order.
- **One data contract**: Airflow and Streamlit share the `data/` volume, mounted read-only in the dashboard container.
- **CI**: GitHub Actions runs `ruff`, builds the project's Airflow image and imports every DAG inside it, runs the unit tests, and renders the dashboard headlessly with Streamlit's `AppTest`.

## Project structure

```
dags/
  lecture_excel_dag.py     # CSV pipeline
  countries_dag.py         # REST Countries / World Bank pipeline
  weather_dag.py           # Open-Meteo pipeline
  pipeline_utils.py        # shared paths and CSV upsert
streamlit/app.py           # dashboard (Grades · Countries · Weather)
tests/                     # DAG integrity, unit and dashboard tests
data/data_tp_airflow.csv   # source dataset (other files in data/ are generated)
docker-compose.yaml        # Airflow 3 + Postgres + Redis + Streamlit
```

## Running the tests

```bash
# Dashboard tests (any OS)
pip install -r streamlit/requirements.txt -r requirements-dev.txt
pytest tests/test_dashboard.py

# DAG tests, inside the Airflow image (as in CI)
docker build -t airflow-ci .
docker run --rm -v "$PWD:/repo" -w /repo airflow-ci \
  bash -c "pip install -q pytest && python -m pytest tests/test_dag_integrity.py tests/test_transforms.py"
```

---

Built for the *IoT & Business Intelligence* course (Activity 8: Airflow and CSV files), then extended with the API pipelines, tests and CI. The original lab write-up in French is in [README.fr.md](README.fr.md).
