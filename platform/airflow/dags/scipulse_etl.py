"""Ежедневный ETL SciPulse (ТЗ §8.2): сбор -> bronze -> silver -> gold, DQ и сверка."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

from scipulse_lib.callbacks import on_failure_callback, on_success_callback
from scipulse_lib.check_sources import run as check_sources_run

STEPS = "bash /opt/etl/steps.sh"
DQ_ARGS = "--run-id {{ ti.task_id }}-{{ ts_nodash }}-{{ ti.try_number }} --dag-run-id {{ run_id }}"

default_args = {
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "on_success_callback": on_success_callback,
    "on_failure_callback": on_failure_callback,
}


def step(task_id: str, minutes: int, args: str = "", pool: str = "spark", **kw) -> BashOperator:
    return BashOperator(
        task_id=task_id,
        bash_command=f"{STEPS} {task_id} {args}".strip(),
        execution_timeout=timedelta(minutes=minutes),
        pool=pool,
        **kw,
    )


with DAG(
    dag_id="scipulse_etl",
    schedule="0 3 * * *",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=3),
    default_args=default_args,
    tags=["scipulse"],
) as dag:
    check_sources = PythonOperator(
        task_id="check_sources",
        python_callable=check_sources_run,
        execution_timeout=timedelta(minutes=5),
    )
    harvest = step(
        "harvest",
        45,
        "--until {{ data_interval_end }} --sources {{ ti.xcom_pull(task_ids='check_sources') | join(',') }}",
        pool="default_pool",
    )
    bronze_ingest = step("bronze_ingest", 30, "--trigger availableNow")
    bronze_to_silver = step("bronze_to_silver", 30)
    enrich_projects = step("enrich_projects", 15)
    link_entities = step("link_entities", 20)
    dq_silver = step("dq_silver", 20, DQ_ARGS, retries=0)
    gold_trends = step("gold_trends", 20)
    gold_impact = step("gold_impact", 20)
    dq_gold = step("dq_gold", 10, DQ_ARGS, retries=1)
    reconcile = step(
        "reconcile", 15, '--window "{{ data_interval_start }}..{{ data_interval_end }}"', retries=1
    )

    (
        check_sources
        >> harvest
        >> bronze_ingest
        >> bronze_to_silver
        >> enrich_projects
        >> link_entities
        >> dq_silver
        >> [gold_trends, gold_impact]
        >> dq_gold
    )
    bronze_ingest >> reconcile
