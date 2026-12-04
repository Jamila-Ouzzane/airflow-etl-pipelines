"""Unit tests for the data logic used by the DAGs (no network, no Airflow run)."""

import csv

import pandas as pd
import pytest

pytest.importorskip("airflow")
import countries_dag  # noqa: E402
import lecture_excel_dag as csv_dag  # noqa: E402

from pipeline_utils import data_dir, upsert_csv  # noqa: E402


@pytest.fixture
def students_csv(tmp_path):
    path = tmp_path / "students.csv"
    path.write_text("ID,Nom,Age,Note\n1,Ali,22,12\n2,Sara,21,9\n3,Omar,24,16\n4,Lina,20,16\n")
    return path


def test_filter_keeps_grades_at_or_above_pass_mark(students_csv):
    passing = csv_dag.filter_passing(csv_dag.load_students(students_csv))
    assert passing["Nom"].tolist() == ["Ali", "Omar", "Lina"]


def test_chart_data_sorted_by_grade_then_name(students_csv):
    chart = csv_dag.chart_data(csv_dag.filter_passing(csv_dag.load_students(students_csv)))
    assert chart["Nom"].tolist() == ["Lina", "Omar", "Ali"]
    assert list(chart.columns) == ["Nom", "Note"]


def test_chart_data_rejects_empty_input():
    with pytest.raises(ValueError):
        csv_dag.chart_data(pd.DataFrame(columns=["Nom", "Note"]))


def test_load_students_requires_columns(tmp_path):
    path = tmp_path / "bad.csv"
    path.write_text("ID,Name\n1,Ali\n")
    with pytest.raises(ValueError, match="Missing columns"):
        csv_dag.load_students(path)


def test_upsert_replaces_existing_row(tmp_path):
    path = tmp_path / "out" / "cities.csv"
    fields = ["ville", "temp"]
    upsert_csv(path, {"ville": "Rabat", "temp": 18}, "ville", fields)
    upsert_csv(path, {"ville": "Paris", "temp": 8}, "ville", fields)
    total = upsert_csv(path, {"ville": "Rabat", "temp": 21}, "ville", fields)
    with path.open(encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    assert total == 2
    assert rows == [{"ville": "Paris", "temp": "8"}, {"ville": "Rabat", "temp": "21"}]


def test_data_dir_honours_env(monkeypatch, tmp_path):
    monkeypatch.setenv("AIRFLOW_DATA_DIR", str(tmp_path))
    assert data_dir() == tmp_path


def test_country_falls_back_to_world_bank(monkeypatch):
    def down(country):
        raise ConnectionError("REST Countries is down")

    monkeypatch.setattr(countries_dag, "fetch_from_restcountries", down)
    monkeypatch.setattr(
        countries_dag, "fetch_from_worldbank", lambda c: {"nom": c, "source": "api.worldbank.org"}
    )
    assert countries_dag.fetch_country("Morocco")["source"] == "api.worldbank.org"
