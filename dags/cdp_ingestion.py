from __future__ import annotations

import datetime as dt
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator

from cdp.ingestion import clickhouse
from cdp.ingestion.config import SOURCES
from cdp.ingestion.jobs import load_raw, load_snapshot, load_staging
from cdp.ingestion.spark import build_spark_session

SNAPSHOTS = [n for n, s in SOURCES.items() if not s.partitioned]
PARTITIONED = [n for n, s in SOURCES.items() if s.partitioned]


def _init_schema():
    client = clickhouse.get_client()
    clickhouse.apply_ddl(client, Path("/opt/airflow/sql/ddl/databases.sql"))
    clickhouse.apply_ddl(client, Path("/opt/airflow/sql/ddl/raw"))
    clickhouse.apply_ddl(client, Path("/opt/airflow/sql/ddl/staging"))


def _snapshot(name: str):
    spark = build_spark_session(f"snapshot_{name}")
    try:
        load_snapshot.load_snapshot(SOURCES[name], spark, clickhouse.get_client())
    finally:
        spark.stop()


def _raw(name: str, ds: str):
    spark = build_spark_session(f"raw_{name}")
    try:
        load_raw.load_raw(SOURCES[name], ds, spark, clickhouse.get_client())
    finally:
        spark.stop()


def _staging(name: str, ds: str):
    spark = build_spark_session(f"stg_{name}")
    try:
        load_staging.load_staging(SOURCES[name], ds, spark, clickhouse.get_client())
    finally:
        spark.stop()


def _dq_checks(ds: str):
    from cdp.ingestion import dq, jdbc

    spark = build_spark_session("dq_checks")
    try:
        orders = jdbc.read_table(spark, "staging.orders", predicate=f"event_date = '{ds}'")
        items = jdbc.read_table(spark, "staging.order_items", predicate=f"event_date = '{ds}'")
        events = jdbc.read_table(spark, "staging.website_events", predicate=f"event_date = '{ds}'")

        dq.check_unique_key(orders, ["order_id"], "staging.orders")
        dq.check_no_negative(orders, "amount", "staging.orders")
        dq.check_subset(items, "order_id", orders, "order_id", "order_items->orders")
        dq.check_values_in(
            events, "event_type",
            {"page_view", "product_view", "add_to_cart", "checkout", "purchase"},
            "staging.website_events",
        )
    finally:
        spark.stop()


with DAG(
    dag_id="cdp_ingestion",
    schedule="@daily",
    start_date=dt.datetime(2025, 6, 17),
    end_date=dt.datetime(2026, 6, 17),
    catchup=True,
    max_active_runs=4,
    default_args={"retries": 1},
    tags=["cdp", "ingestion"],
) as dag:
    init_schema = PythonOperator(task_id="init_schema", python_callable=_init_schema)

    snapshot_tasks = [
        PythonOperator(task_id=f"snapshot_{n}", python_callable=_snapshot, op_args=[n])
        for n in SNAPSHOTS
    ]

    raw_tasks = {
        n: PythonOperator(
            task_id=f"raw_{n}", python_callable=_raw, op_args=[n], op_kwargs={"ds": "{{ ds }}"}
        )
        for n in PARTITIONED
    }
    stg_tasks = {
        n: PythonOperator(
            task_id=f"stg_{n}", python_callable=_staging, op_args=[n], op_kwargs={"ds": "{{ ds }}"}
        )
        for n in PARTITIONED
    }

    dq_checks = PythonOperator(
        task_id="dq_checks", python_callable=_dq_checks, op_kwargs={"ds": "{{ ds }}"}
    )

    init_schema >> snapshot_tasks
    # All snapshots (reference data) must finish before any partitioned load starts:
    # `snapshot_tasks` is a list, so each raw task fans in from all four snapshots.
    for n in PARTITIONED:
        snapshot_tasks >> raw_tasks[n] >> stg_tasks[n] >> dq_checks
