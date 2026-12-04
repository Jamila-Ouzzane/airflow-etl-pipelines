"""Streamlit dashboard for the data produced by the Airflow DAGs."""

from __future__ import annotations

import os
from pathlib import Path

import altair as alt
import pandas as pd

import streamlit as st

CONTAINER_DATA_DIR = Path("/opt/airflow/data")
REPO_DATA_DIR = Path(__file__).resolve().parent.parent / "data"
DATA_DIR = Path(
    os.environ.get("AIRFLOW_DATA_DIR")
    or (CONTAINER_DATA_DIR if CONTAINER_DATA_DIR.is_dir() else REPO_DATA_DIR)
)

# WMO weather codes used by Open-Meteo, grouped.
WEATHER_LABELS = {
    0: "☀️ Clear", 1: "🌤️ Mainly clear", 2: "⛅ Partly cloudy", 3: "☁️ Overcast",
    45: "🌫️ Fog", 48: "🌫️ Rime fog",
    51: "🌦️ Light drizzle", 53: "🌦️ Drizzle", 55: "🌦️ Dense drizzle",
    61: "🌧️ Light rain", 63: "🌧️ Rain", 65: "🌧️ Heavy rain",
    71: "🌨️ Light snow", 73: "🌨️ Snow", 75: "🌨️ Heavy snow",
    80: "🌦️ Showers", 81: "🌧️ Heavy showers", 82: "⛈️ Violent showers",
    95: "⛈️ Thunderstorm", 96: "⛈️ Thunderstorm, hail", 99: "⛈️ Thunderstorm, hail",
}


def read_csv(name: str) -> pd.DataFrame | None:
    path = DATA_DIR / name
    return pd.read_csv(path) if path.exists() else None


def run_dag_hint(dag_id: str) -> None:
    st.info(f"No data yet: trigger the `{dag_id}` DAG in Airflow (http://localhost:8081).")


st.set_page_config(page_title="Airflow ETL dashboard", page_icon="📊", layout="wide")
st.title("📊 Airflow ETL dashboard")
st.caption(f"Live view of the CSV files written by the Airflow DAGs in `{DATA_DIR}`.")

grades_tab, countries_tab, weather_tab = st.tabs(["🎓 Grades", "🌍 Countries", "🌦️ Weather"])

with grades_tab:
    students = read_csv("data_tp_airflow.csv")
    filtered = read_csv("resultat_filtre.csv")
    if students is None:
        st.warning("Source file data_tp_airflow.csv not found.")
    else:
        threshold = st.slider("Pass mark", 0, 20, 12, help="The DAG uses 12.")
        passing = students[students["Note"] >= threshold].sort_values(
            ["Note", "Nom"], ascending=[False, True]
        )

        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Students", len(students))
        c2.metric(f"Grade ≥ {threshold}", len(passing))
        c3.metric("Pass rate", f"{len(passing) / len(students):.0%}")
        c4.metric("Average grade", f"{students['Note'].mean():.1f} / 20")

        left, right = st.columns(2)
        with left:
            st.subheader("Students at or above the pass mark")
            bars = (
                alt.Chart(passing)
                .mark_bar(cornerRadiusEnd=3)
                .encode(
                    x=alt.X("Note:Q", scale=alt.Scale(domain=[0, 20]), title="Grade / 20"),
                    y=alt.Y("Nom:N", sort="-x", title=None),
                    tooltip=["Nom", "Age", "Note"],
                )
            )
            st.altair_chart(bars, width="stretch")
        with right:
            st.subheader("Grade distribution")
            graded = students.assign(
                Status=students["Note"].ge(threshold).map({True: "Pass", False: "Below"})
            )
            hist = (
                alt.Chart(graded)
                .mark_bar(cornerRadiusTopLeft=3, cornerRadiusTopRight=3)
                .encode(
                    x=alt.X("Note:O", title="Grade / 20", axis=alt.Axis(labelAngle=0)),
                    y=alt.Y("count():Q", title="Students", axis=alt.Axis(tickMinStep=1)),
                    color=alt.Color(
                        "Status:N",
                        scale=alt.Scale(domain=["Pass", "Below"], range=["#0068c9", "#c7c7c7"]),
                        legend=alt.Legend(orient="top", title=None),
                    ),
                    tooltip=["Note", "Status", alt.Tooltip("count():Q", title="Students")],
                )
            )
            st.altair_chart(hist, width="stretch")

        if filtered is None:
            run_dag_hint("lecture_excel_dag")
        else:
            with st.expander(f"DAG output: resultat_filtre.csv ({len(filtered)} rows)"):
                st.dataframe(filtered, hide_index=True, width="stretch")

with countries_tab:
    countries = read_csv("countries.csv")
    if countries is None or countries.empty:
        run_dag_hint("rest_countries_to_csv")
    else:
        c1, c2 = st.columns(2)
        c1.metric("Countries", len(countries))
        c2.metric("Total population", f"{countries['population'].sum() / 1e6:,.0f} M")

        geo = countries.dropna(subset=["latitude", "longitude"])
        st.map(
            geo, latitude="latitude", longitude="longitude",
            size=350000, color="#0068c9cc", zoom=1, height=420,
        )

        st.subheader("Population by country")
        pop = (
            alt.Chart(countries)
            .mark_bar(cornerRadiusEnd=3)
            .encode(
                x=alt.X("population:Q", title="Population"),
                y=alt.Y("nom:N", sort="-x", title=None),
                color=alt.Color("region:N", title="Region"),
                tooltip=["nom", "capitale", alt.Tooltip("population:Q", format=","), "region"],
            )
        )
        st.altair_chart(pop, width="stretch")
        st.dataframe(countries, hide_index=True, width="stretch")
        st.caption("Add a country: Trigger DAG w/ config → {\"country\": \"japan\"}")

with weather_tab:
    weather = read_csv("weather.csv")
    if weather is None or weather.empty:
        run_dag_hint("weather_to_csv")
    else:
        weather["conditions"] = weather["code_meteo"].map(WEATHER_LABELS).fillna("—")
        for _, row in weather.iterrows():
            st.markdown(f"#### {row['ville']}, {row['pays']} · {row['conditions']}")
            c1, c2, c3 = st.columns(3)
            c1.metric("Temperature", f"{row['temperature_c']} °C")
            c2.metric("Humidity", f"{row['humidite_pct']} %")
            c3.metric("Wind", f"{row['vent_kmh']} km/h")
            st.caption(f"Measured at {row['date_heure']} (local time) · source {row['source']}")
        st.caption("Add a city: Trigger DAG w/ config → {\"city\": \"Casablanca\"}")
