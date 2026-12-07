"""Ручной повтор записей из DLQ: harvester replay-dlq. Параметры идут в bash только через env."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param

from scipulse_lib.callbacks import on_failure_callback, on_success_callback

with DAG(
    dag_id="dlq_replay",
    schedule=None,
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 0, "on_success_callback": on_success_callback, "on_failure_callback": on_failure_callback},
    params={
        "reason": Param(type="string", pattern="^[a-z0-9_]{1,64}$", description="Причина DLQ (reason)"),
        "since": Param(type="string", format="date-time", description="С какого момента (UTC)"),
        "dry_run": Param(True, type="boolean"),
    },
    tags=["scipulse", "manual"],
) as dag:
    BashOperator(
        task_id="replay_dlq",
        bash_command="bash /opt/etl/steps.sh replay_dlq",
        env={
            "REASON": "{{ params.reason }}",
            "SINCE": "{{ params.since }}",
            "DRY_RUN": "{{ 'true' if params.dry_run else 'false' }}",
        },
        append_env=True,
        execution_timeout=timedelta(minutes=30),
    )
