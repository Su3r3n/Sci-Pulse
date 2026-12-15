"""Ежедневный ETL SciPulse (ТЗ §8.2): сбор -> bronze -> silver -> gold, DQ и сверка."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

from scipulse_lib.callbacks import on_failure_callback, on_success_callback
from scipulse_lib.check_sources import run as check_sources_run

STEPS = "bash /opt/etl/steps.sh"
# В Airflow 3 у запуска вручную нет logical_date и интервала данных: data_interval_*, ts, ts_nodash в шаблоне не определены.
# Для них подставляется dag_run.run_after (время запуска), поэтому DAG работает и по расписанию, и при ручном запуске.
RUN_TS = "{{ ts_nodash | default(dag_run.run_after.strftime('%Y%m%dT%H%M%S'), true) }}"
INTERVAL_END = "{{ (data_interval_end | default(dag_run.run_after, true)).isoformat() }}"
# Начало окна: data_interval_start только если он есть и строго меньше конца. У планового запуска по cron (Airflow 3,
# CronTriggerTimetable) data_interval_start == data_interval_end, окно нулевой длины reconcile отвергает
# ("--window end must be after start"); тогда окно это сутки до конца. Так же для запуска вручную (интервала нет).
INTERVAL_START = (
    "{{ (data_interval_start"
    " if (data_interval_start is defined and data_interval_start and data_interval_end is defined"
    " and data_interval_start < data_interval_end)"
    " else ((data_interval_end | default(dag_run.run_after, true)) - macros.timedelta(days=1))).isoformat() }}"
)
DQ_ARGS = f"--run-id {{{{ ti.task_id }}}}-{RUN_TS}-{{{{ ti.try_number }}}} --dag-run-id {{{{ run_id }}}}"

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
        f"--until {INTERVAL_END} --sources {{{{ ti.xcom_pull(task_ids='check_sources') | join(',') }}}}",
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
        "reconcile", 15, f'--window "{INTERVAL_START}..{INTERVAL_END}"', retries=1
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
