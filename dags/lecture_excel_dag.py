"""Lecture, analyse et filtrage du CSV de l'activité 8."""

from pathlib import Path

import pandas as pd
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from pendulum import datetime


DATA_DIR = Path("/opt/airflow/data")
SOURCE = DATA_DIR / "data_tp_airflow.csv"
FILTERED = DATA_DIR / "resultat_filtre.csv"
CHART_DATA = DATA_DIR / "donnees_graphique.csv"


def lire_csv():
    df = pd.read_csv(SOURCE)
    print(f"Nombre de lignes : {df.shape[0]}")
    print(f"Nombre de colonnes : {df.shape[1]}")
    print("Colonnes :", ", ".join(df.columns))
    print("Aperçu :\n", df.head().to_string(index=False))


def resume_donnees():
    df = pd.read_csv(SOURCE)
    print("=== Résumé statistique ===")
    print(df.describe(include="all").to_string())


def filtrer_donnees():
    df = pd.read_csv(SOURCE)
    df["Note"] = pd.to_numeric(df["Note"], errors="raise")
    df_filtre = df[df["Note"] >= 12]
    print("=== Étudiants avec note ≥ 12 ===")
    print("Nombre d'étudiants :", len(df_filtre))
    print(df_filtre.to_string(index=False))


def sauvegarder_donnees():
    df = pd.read_csv(SOURCE)
    df["Note"] = pd.to_numeric(df["Note"], errors="raise")
    df_filtre = df[df["Note"] >= 12]
    df_filtre.to_csv(FILTERED, index=False)
    print(f"Fichier sauvegardé : {FILTERED} ({len(df_filtre)} lignes)")


def preparer_graphique():
    """Prepare the filtered CSV for the Streamlit bar chart."""
    df = pd.read_csv(FILTERED)
    if df.empty:
        raise ValueError("Aucune note ≥ 12 à afficher")
    if not {"Nom", "Note"}.issubset(df.columns):
        raise ValueError("Le fichier filtré doit contenir Nom et Note")
    chart = df[["Nom", "Note"]].sort_values(["Note", "Nom"], ascending=[False, True])
    chart.to_csv(CHART_DATA, index=False)
    print(f"Données du graphique : {CHART_DATA} ({len(chart)} étudiants)")
    print("Ouvrir Streamlit sur http://localhost:8501 pour voir le graphique.")


with DAG(
    dag_id="lecture_excel_dag",
    description="Traitement du CSV des étudiants (nom conservé selon l'énoncé)",
    start_date=datetime(2024, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["atelier-8", "csv"],
) as dag:
    lecture_fichier = PythonOperator(task_id="lecture_fichier", python_callable=lire_csv)
    resume = PythonOperator(task_id="resume_donnees", python_callable=resume_donnees)
    filtrage = PythonOperator(task_id="filtrage_note", python_callable=filtrer_donnees)
    sauvegarde = PythonOperator(task_id="sauvegarde_donnees", python_callable=sauvegarder_donnees)
    graphique = PythonOperator(task_id="preparer_graphique", python_callable=preparer_graphique)

    lecture_fichier >> resume >> filtrage >> sauvegarde >> graphique
