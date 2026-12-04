"""Graphique Streamlit pour le résultat filtré de l'activité 8."""

from pathlib import Path
import os

import pandas as pd
import streamlit as st


DATA_DIR = Path(os.environ.get("AIRFLOW_DATA_DIR", "/opt/airflow/data"))
FILTERED = DATA_DIR / "resultat_filtre.csv"
CHART_DATA = DATA_DIR / "donnees_graphique.csv"

st.set_page_config(page_title="Notes des étudiants", layout="wide")
st.title("Étudiants ayant une note ≥ 12")

if not FILTERED.exists() or not CHART_DATA.exists():
    st.info("Déclenchez d'abord le DAG lecture_excel_dag dans Airflow.")
    st.stop()

students = pd.read_csv(FILTERED)
chart = pd.read_csv(CHART_DATA)
st.metric("Étudiants retenus", len(students))
st.bar_chart(chart, x="Nom", y="Note", x_label="Étudiant", y_label="Note / 20")
st.subheader("Données filtrées")
st.dataframe(students, hide_index=True, width="stretch")
