"""Shared helpers for the DAGs: where data lives and how CSV outputs are written."""

from __future__ import annotations

import csv
import os
from pathlib import Path

REPO_DATA_DIR = Path(__file__).resolve().parent.parent / "data"
CONTAINER_DATA_DIR = Path("/opt/airflow/data")


def data_dir() -> Path:
    """Return the shared data folder.

    Order: the AIRFLOW_DATA_DIR variable, then the folder mounted in Docker,
    then the repository's data/ folder (local runs and tests).
    """
    if env := os.environ.get("AIRFLOW_DATA_DIR"):
        return Path(env)
    if CONTAINER_DATA_DIR.is_dir():
        return CONTAINER_DATA_DIR
    return REPO_DATA_DIR


def upsert_csv(path: Path, record: dict, key: str, fieldnames: list[str]) -> int:
    """Write `record` into the CSV at `path`, replacing any row with the same `key`.

    Returns the number of rows in the file afterwards.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    rows: list[dict] = []
    if path.exists():
        with path.open(newline="", encoding="utf-8") as f:
            rows = [r for r in csv.DictReader(f) if r.get(key) != str(record[key])]
    rows.append(record)

    with path.open("w", newline="", encoding="utf-8") as f:
        # Fixed column order: XCom does not keep dictionary key order.
        writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)
    return len(rows)
