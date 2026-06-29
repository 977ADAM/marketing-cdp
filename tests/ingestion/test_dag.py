from __future__ import annotations

import pytest

pytest.importorskip("airflow.models")

from airflow.models import DagBag


def test_dag_imports_without_errors():
    dagbag = DagBag(dag_folder="dags", include_examples=False)
    assert dagbag.import_errors == {}
    dag = dagbag.get_dag("cdp_ingestion")
    assert dag is not None


def test_dag_has_expected_tasks():
    dag = DagBag(dag_folder="dags", include_examples=False).get_dag("cdp_ingestion")
    task_ids = set(dag.task_ids)
    assert "init_schema" in task_ids
    assert "dq_checks" in task_ids
    for name in ("website_events", "orders", "order_items", "email_events"):
        assert f"raw_{name}" in task_ids
        assert f"stg_{name}" in task_ids
    for name in ("users", "products", "leads", "campaigns"):
        assert f"snapshot_{name}" in task_ids
