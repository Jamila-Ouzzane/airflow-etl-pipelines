"""Read, profile and filter the students CSV, then prepare the dashboard data.

The DAG id and task ids are the ones required by the lab ("excel" in the
name is historical: the file processed is a CSV).
"""

from __future__ import annotations

from datetime import datetime

import pandas as pd

try:
    from airflow.sdk import dag, task  # Airflow 3
except ImportError:  # pragma: no cover
    from airflow.decorators import dag, task  # Airflow 2

from pipeline_utils import data_dir

SOURCE_NAME = "data_tp_airflow.csv"
FILTERED_NAME = "resultat_filtre.csv"
CHART_NAME = "donnees_graphique.csv"
PASS_MARK = 12


def load_students(path) -> pd.DataFrame:
    """Load the students CSV and make sure the Note column is numeric."""
    df = pd.read_csv(path)
    missing = {"Nom", "Note"} - set(df.columns)
    if missing:
        raise ValueError(f"Missing columns in {path}: {sorted(missing)}")
    df["Note"] = pd.to_numeric(df["Note"], errors="raise")
    return df


def filter_passing(df: pd.DataFrame, threshold: float = PASS_MARK) -> pd.DataFrame:
    """Keep students whose grade is at least `threshold`."""
    return df[df["Note"] >= threshold]


def chart_data(df: pd.DataFrame) -> pd.DataFrame:
    """Name and grade, best grades first (ties sorted by name)."""
    if df.empty:
        raise ValueError(f"No grade >= {PASS_MARK} to plot")
    return df[["Nom", "Note"]].sort_values(["Note", "Nom"], ascending=[False, True])


@dag(
    dag_id="lecture_excel_dag",
    description="Profile and filter the students CSV, then feed the Streamlit dashboard",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["csv", "pandas", "streamlit"],
)
def lecture_excel_dag():
    @task(task_id="lecture_fichier")
    def read_file() -> str:
        source = data_dir() / SOURCE_NAME
        df = load_students(source)
        print(f"Rows: {df.shape[0]} | Columns: {df.shape[1]}")
        print("Columns:", ", ".join(df.columns))
        print("Preview:\n", df.head().to_string(index=False))
        return str(source)

    @task(task_id="resume_donnees")
    def summarize(source: str) -> str:
        print("=== Summary statistics ===")
        print(load_students(source).describe(include="all").to_string())
        return source

    @task(task_id="filtrage_note")
    def filter_grades(source: str) -> str:
        passing = filter_passing(load_students(source))
        print(f"=== Students with a grade >= {PASS_MARK}: {len(passing)} ===")
        print(passing.to_string(index=False))
        return source

    @task(task_id="sauvegarde_donnees")
    def save(source: str) -> str:
        target = data_dir() / FILTERED_NAME
        passing = filter_passing(load_students(source))
        passing.to_csv(target, index=False)
        print(f"Saved {target} ({len(passing)} rows)")
        return str(target)

    @task(task_id="preparer_graphique")
    def prepare_chart(filtered: str) -> str:
        target = data_dir() / CHART_NAME
        chart = chart_data(load_students(filtered))
        chart.to_csv(target, index=False)
        print(f"Chart data: {target} ({len(chart)} students). Open http://localhost:8501")
        return str(target)

    prepare_chart(save(filter_grades(summarize(read_file()))))


lecture_excel_dag()
