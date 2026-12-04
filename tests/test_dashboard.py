"""Render the Streamlit dashboard headlessly against sample data."""

from pathlib import Path

import pytest

pytest.importorskip("streamlit")
from streamlit.testing.v1 import AppTest  # noqa: E402

APP = str(Path(__file__).resolve().parent.parent / "streamlit" / "app.py")


def write_samples(folder: Path) -> None:
    (folder / "data_tp_airflow.csv").write_text(
        "ID,Nom,Age,Note\n1,Ali,22,12\n2,Sara,21,9\n3,Omar,24,16\n"
    )
    (folder / "resultat_filtre.csv").write_text("ID,Nom,Age,Note\n1,Ali,22,12\n3,Omar,24,16\n")
    (folder / "countries.csv").write_text(
        "nom,capitale,population,region,latitude,longitude,source,date_extraction\n"
        "Morocco,Rabat,38430770,Africa,33.99,-6.87,api.worldbank.org,2026-12-04 10:00:00\n"
    )
    (folder / "weather.csv").write_text(
        "ville,pays,latitude,longitude,date_heure,temperature_c,humidite_pct,vent_kmh,"
        "code_meteo,source\n"
        "Rabat,Maroc,34.01,-6.83,2026-12-04T10:30,19.2,52,9.3,2,open-meteo.com\n"
    )


def test_dashboard_renders_all_tabs(monkeypatch, tmp_path):
    write_samples(tmp_path)
    monkeypatch.setenv("AIRFLOW_DATA_DIR", str(tmp_path))
    at = AppTest.from_file(APP).run(timeout=30)
    assert not at.exception
    assert len(at.tabs) == 3
    metrics = {m.label: m.value for m in at.metric}
    assert metrics["Students"] == "3"
    assert metrics["Grade ≥ 12"] == "2"
    assert metrics["Countries"] == "1"


def test_pass_mark_slider_updates_metrics(monkeypatch, tmp_path):
    write_samples(tmp_path)
    monkeypatch.setenv("AIRFLOW_DATA_DIR", str(tmp_path))
    at = AppTest.from_file(APP).run(timeout=30)
    at.slider[0].set_value(15).run(timeout=30)
    assert {m.label: m.value for m in at.metric}["Grade ≥ 15"] == "1"


def test_dashboard_without_dag_outputs_shows_hints(monkeypatch, tmp_path):
    (tmp_path / "data_tp_airflow.csv").write_text("ID,Nom,Age,Note\n1,Ali,22,12\n")
    monkeypatch.setenv("AIRFLOW_DATA_DIR", str(tmp_path))
    at = AppTest.from_file(APP).run(timeout=30)
    assert not at.exception
    assert len(at.info) == 3
