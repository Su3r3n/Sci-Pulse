"""Еженедельное обслуживание Iceberg (ТЗ §8.5): rewrite -> expire -> orphans."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

from scipulse_lib.callbacks import on_failure_callback, on_success_callback

default_args = {
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(minutes=60),
    "pool": "spark",
    "on_success_callback": on_success_callback,
    "on_failure_callback": on_failure_callback,
}

with DAG(
    dag_id="iceberg_maintenance",
    schedule="0 4 * * 0",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["scipulse"],
) as dag:
    rewrite = BashOperator(task_id="rewrite_data_files", bash_command="bash /opt/etl/steps.sh maintenance_rewrite")
    expire = BashOperator(task_id="expire_snapshots", bash_command="bash /opt/etl/steps.sh maintenance_expire")
    orphans = BashOperator(task_id="remove_orphan_files", bash_command="bash /opt/etl/steps.sh maintenance_orphans")
    rewrite >> expire >> orphans
