"""Ручной бэкфилл OpenAlex из снапшота (P7): параметры идут в bash только через env."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param

from scipulse_lib.callbacks import on_failure_callback, on_success_callback

STEPS = "bash /opt/etl/steps.sh"
DQ_ARGS = "--run-id {{ ti.task_id }}-{{ ts_nodash }}-{{ ti.try_number }} --dag-run-id {{ run_id }}"

default_args = {
    "retries": 0,
    "pool": "spark",
    "on_success_callback": on_success_callback,
    "on_failure_callback": on_failure_callback,
}

with DAG(
    dag_id="backfill_openalex",
    schedule=None,
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    params={
        "snapshot_path": Param("", type="string", description="Путь к снапшоту OpenAlex"),
        "filter": Param("", type="string", description="Фильтр works"),
    },
    tags=["scipulse", "manual"],
) as dag:
    backfill = BashOperator(
        task_id="backfill_openalex",
        bash_command=f"{STEPS} backfill_openalex",
        env={"SNAPSHOT_PATH": "{{ params.snapshot_path }}", "FILTER": "{{ params.filter }}"},
        append_env=True,
        execution_timeout=timedelta(hours=6),
    )
    dq_silver = BashOperator(
        task_id="dq_silver",
        bash_command=f"{STEPS} dq_silver {DQ_ARGS}",
        execution_timeout=timedelta(minutes=20),
    )
    gold_trends = BashOperator(
        task_id="gold_trends",
        bash_command=f"{STEPS} gold_trends --months all",
        execution_timeout=timedelta(minutes=60),
    )
    backfill >> dq_silver >> gold_trends
