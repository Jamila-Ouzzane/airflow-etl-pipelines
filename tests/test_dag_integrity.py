"""Every DAG file must import cleanly and define the expected tasks."""

from pathlib import Path

import pytest

pytest.importorskip("airflow")
from airflow.models.dagbag import DagBag  # noqa: E402

DAGS_DIR = Path(__file__).resolve().parent.parent / "dags"


@pytest.fixture(scope="module")
def dagbag() -> DagBag:
    return DagBag(dag_folder=str(DAGS_DIR), include_examples=False)


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}


def test_expected_dags(dagbag):
    assert set(dagbag.dag_ids) == {"lecture_excel_dag", "rest_countries_to_csv", "weather_to_csv"}


def test_csv_pipeline_runs_in_order(dagbag):
    dag = dagbag.dags["lecture_excel_dag"]
    order = [
        "lecture_fichier", "resume_donnees", "filtrage_note",
        "sauvegarde_donnees", "preparer_graphique",
    ]
    for upstream, downstream in zip(order, order[1:], strict=False):
        assert downstream in dag.get_task(upstream).downstream_task_ids


@pytest.mark.parametrize(
    "dag_id, tasks",
    [
        ("rest_countries_to_csv", ["extract", "load"]),
        ("weather_to_csv", ["geocode", "extract", "load"]),
    ],
)
def test_api_dags(dagbag, dag_id, tasks):
    dag = dagbag.dags[dag_id]
    assert [t.task_id for t in dag.topological_sort()] == tasks
    assert dag.max_active_runs == 1
