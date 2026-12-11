"""DAG Airflow по контракту S3 (docs/plans/wave2-s3-round3-spec.md, раздел 2 «DAG scipulse_etl»,
«Остальные DAG»; раздел 4 «Импорт DAG»; карточка sprint/P2b.md). Тесты написаны до кода.

Импорт DAG требует apache-airflow==3.0.6 (ставится с constraints):
    pip install "apache-airflow==3.0.6" \
      -c https://raw.githubusercontent.com/apache/airflow/constraints-3.0.6/constraints-3.11.txt
Без Airflow тесты импорта пропускаются (importorskip); py_compile, .airflowignore и статическая
проверка params через ast выполняются всегда.

Допущения тестера:
- BashOperator-задачи вызывают `bash /opt/etl/steps.sh <task_id> ...` (у gold_trends в backfill_openalex — тоже).
- dlq_replay передаёт params в env под именами REASON, SINCE, DRY_RUN (как в tests/test_steps_sh.py).
"""

from __future__ import annotations

import ast
import os
import py_compile
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
DAGS_DIR = REPO_ROOT / "platform" / "airflow" / "dags"

DAG_IDS = {"scipulse_etl", "iceberg_maintenance", "backfill_openalex", "dlq_replay"}

# task_id -> (таймаут, ретраи, в пуле spark)
ETL_TASKS = {
    "check_sources": (timedelta(minutes=5), 2, False),
    "harvest": (timedelta(minutes=45), 2, False),
    "bronze_ingest": (timedelta(minutes=30), 2, True),
    "bronze_to_silver": (timedelta(minutes=30), 2, True),
    "enrich_projects": (timedelta(minutes=15), 2, True),
    "link_entities": (timedelta(minutes=20), 2, True),
    "dq_silver": (timedelta(minutes=20), 0, True),
    "gold_trends": (timedelta(minutes=20), 2, True),
    "gold_impact": (timedelta(minutes=20), 2, True),
    "dq_gold": (timedelta(minutes=10), 1, True),
    "reconcile": (timedelta(minutes=15), 1, True),
}

ETL_DOWNSTREAM = {
    "check_sources": {"harvest"},
    "harvest": {"bronze_ingest"},
    "bronze_ingest": {"bronze_to_silver", "reconcile"},
    "bronze_to_silver": {"enrich_projects"},
    "enrich_projects": {"link_entities"},
    "link_entities": {"dq_silver"},
    "dq_silver": {"gold_trends", "gold_impact"},
    "gold_trends": {"dq_gold"},
    "gold_impact": {"dq_gold"},
    "dq_gold": set(),
    "reconcile": set(),
}


def _dag_files() -> list[Path]:
    return sorted(p for p in DAGS_DIR.rglob("*.py") if "__pycache__" not in p.parts)


# ---------------------------------------------------------------- always (no Airflow)


def test_dag_files_exist_and_compile():
    files = _dag_files()
    assert files, f"no .py files in {DAGS_DIR}"
    for f in files:
        py_compile.compile(str(f), doraise=True)


def test_airflowignore_excludes_scipulse_lib():
    ignore = DAGS_DIR / ".airflowignore"
    assert ignore.is_file(), f"{ignore} is missing"
    assert "scipulse_lib" in ignore.read_text(encoding="utf-8")


def _static_task_kwargs() -> dict[str, dict]:
    """task_id -> {kwarg: literal} по вызовам операторов в DAG-файлах (без scipulse_lib)."""
    out: dict[str, dict] = {}
    for f in _dag_files():
        if "scipulse_lib" in f.parts:
            continue
        tree = ast.parse(f.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            kw = {k.arg: k.value for k in node.keywords if k.arg}
            tid = kw.get("task_id")
            if isinstance(tid, ast.Constant) and isinstance(tid.value, str):
                vals = {}
                for k, v in kw.items():
                    try:
                        vals[k] = ast.literal_eval(v)
                    except ValueError:
                        vals[k] = ast.unparse(v)
                out.setdefault(f"{f.stem}:{tid.value}", vals)
    return out


def test_static_bash_params_only_via_env():
    """Без Airflow: в bash_command нет подстановки params; где params используются, они идут через env=."""
    for key, kw in _static_task_kwargs().items():
        cmd = kw.get("bash_command")
        if cmd is None:
            continue
        assert "params" not in str(cmd), f"{key}: params substituted into bash_command"
        if "env" in kw and "params" in str(kw["env"]):
            assert kw.get("append_env") is True, f"{key}: env= without append_env=True"


# ---------------------------------------------------------------- import (Airflow 3.0.6)


@pytest.fixture(scope="module")
def dagbag(tmp_path_factory):
    home = tmp_path_factory.mktemp("airflow_home")
    os.environ.setdefault("AIRFLOW_HOME", str(home))
    os.environ["AIRFLOW__CORE__DAGS_FOLDER"] = str(DAGS_DIR)
    os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "False"
    os.environ.setdefault("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", f"sqlite:///{home}/airflow.db")
    pytest.importorskip("airflow", reason="apache-airflow==3.0.6 is not installed")
    from airflow.models.dagbag import DagBag

    bag = DagBag(dag_folder=str(DAGS_DIR), include_examples=False)
    return bag


def test_dags_import_without_errors(dagbag):
    assert dagbag.import_errors == {}, dagbag.import_errors


def test_four_dags(dagbag):
    assert set(dagbag.dag_ids) == DAG_IDS


def _dag(dagbag, dag_id):
    dag = dagbag.dags.get(dag_id)
    assert dag is not None, f"DAG {dag_id} not loaded; import errors: {dagbag.import_errors}"
    return dag


def _schedule(dag):
    for attr in ("schedule", "timetable_summary"):
        v = getattr(dag, attr, None)
        if v is not None and not callable(v):
            return v if isinstance(v, str) else getattr(v, "summary", v)
    return None


def test_etl_dag_settings(dagbag):
    dag = _dag(dagbag, "scipulse_etl")
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert dag.dagrun_timeout == timedelta(hours=3)
    assert dag.start_date == datetime(2026, 12, 1, tzinfo=timezone.utc)
    assert "0 3 * * *" in str(_schedule(dag)) or "0 3 * * *" in str(dag.timetable.summary)


def test_etl_exactly_eleven_tasks(dagbag):
    assert set(_dag(dagbag, "scipulse_etl").task_ids) == set(ETL_TASKS)


@pytest.mark.parametrize("task_id", sorted(ETL_TASKS))
def test_etl_task_timeout_retries_pool(dagbag, task_id):
    dag = _dag(dagbag, "scipulse_etl")
    t = dag.get_task(task_id)
    timeout, retries, spark = ETL_TASKS[task_id]
    assert t.execution_timeout == timeout
    assert t.retries == retries
    if spark:
        assert t.pool == "spark"
    else:
        assert t.pool != "spark"


def test_etl_default_retry_policy(dagbag):
    t = _dag(dagbag, "scipulse_etl").get_task("harvest")
    assert t.retry_delay == timedelta(minutes=5)
    assert t.retry_exponential_backoff is True


def test_etl_edges(dagbag):
    dag = _dag(dagbag, "scipulse_etl")
    got = {tid: set(dag.get_task(tid).downstream_task_ids) for tid in dag.task_ids}
    assert got == ETL_DOWNSTREAM


def test_etl_check_sources_is_python_operator(dagbag):
    t = _dag(dagbag, "scipulse_etl").get_task("check_sources")
    assert t.task_type == "PythonOperator"


def _cmd(task) -> str:
    return str(getattr(task, "bash_command", ""))


def test_etl_bash_arguments(dagbag):
    dag = _dag(dagbag, "scipulse_etl")
    for tid in set(ETL_TASKS) - {"check_sources"}:
        assert re.search(rf"steps\.sh\s+{tid}\b", _cmd(dag.get_task(tid))), f"{tid}: {_cmd(dag.get_task(tid))!r}"
    harvest = _cmd(dag.get_task("harvest"))
    assert "--until" in harvest and "data_interval_end" in harvest
    assert "--sources" in harvest and "check_sources" in harvest and "xcom_pull" in harvest
    assert "--trigger availableNow" in _cmd(dag.get_task("bronze_ingest"))
    for tid in ("dq_silver", "dq_gold"):
        c = _cmd(dag.get_task(tid))
        assert "--run-id" in c and "ti.try_number" in c and "ts_nodash" in c, f"{tid}: {c!r}"
        assert "--dag-run-id" in c and "run_id" in c, f"{tid}: {c!r}"
    rec = _cmd(dag.get_task("reconcile"))
    assert "--window" in rec and "data_interval_start" in rec and "data_interval_end" in rec


def test_maintenance_dag(dagbag):
    dag = _dag(dagbag, "iceberg_maintenance")
    assert "0 4 * * 0" in str(_schedule(dag)) or "0 4 * * 0" in str(dag.timetable.summary)
    assert {tid: set(dag.get_task(tid).downstream_task_ids) for tid in dag.task_ids} == {
        "rewrite_data_files": {"expire_snapshots"},
        "expire_snapshots": {"remove_orphan_files"},
        "remove_orphan_files": set(),
    }
    for t in dag.tasks:
        assert t.pool == "spark", t.task_id
        assert t.retries == 1, t.task_id
        assert t.execution_timeout == timedelta(minutes=60), t.task_id


def test_backfill_dag(dagbag):
    dag = _dag(dagbag, "backfill_openalex")
    assert dag.timetable.summary in ("None", "none", None) or _schedule(dag) is None
    assert {"snapshot_path", "filter"} <= set(dag.params.keys())
    assert {tid: set(dag.get_task(tid).downstream_task_ids) for tid in dag.task_ids} == {
        "backfill_openalex": {"dq_silver"},
        "dq_silver": {"gold_trends"},
        "gold_trends": set(),
    }
    assert "--months all" in _cmd(dag.get_task("gold_trends"))


def test_dlq_replay_dag_params_via_env(dagbag):
    dag = _dag(dagbag, "dlq_replay")
    assert dag.timetable.summary in ("None", "none", None) or _schedule(dag) is None
    assert set(dag.task_ids) == {"replay_dlq"}
    assert {"reason", "since", "dry_run"} <= set(dag.params.keys())
    assert dag.params["dry_run"] is True
    assert dag.params.get_param("reason").schema.get("pattern") == "^[a-z0-9_]{1,64}$"
    assert dag.params.get_param("since").schema.get("format") == "date-time"
    t = dag.get_task("replay_dlq")
    assert "params" not in _cmd(t)
    env = t.env or {}
    assert {"REASON", "SINCE", "DRY_RUN"} <= set(env), f"env = {env}"
    assert all("params" in str(env[k]) for k in ("REASON", "SINCE", "DRY_RUN"))
    assert t.append_env is True


def test_no_params_in_any_bash_command(dagbag):
    for dag_id in DAG_IDS & set(dagbag.dag_ids):
        for t in dagbag.dags[dag_id].tasks:
            if hasattr(t, "bash_command"):
                assert "params" not in _cmd(t), f"{dag_id}.{t.task_id}: params in bash_command"
                if "params" in str(getattr(t, "env", None) or ""):
                    assert t.append_env is True, f"{dag_id}.{t.task_id}: env= without append_env=True"


# ---------------------------------------------------------------- backfill_openalex (S4 срез 3, wave2-s4-spec-part3.md, раздел 5)

BACKFILL_PATTERNS = {
    "snapshot_path": "^[A-Za-z0-9_./=-]+$",
    "filter": "^[A-Za-z_.]+:[A-Za-z0-9|]+(,[A-Za-z_.]+:[A-Za-z0-9|]+)*$",
    "month": r"^(\d{4}-\d{2})?$",
    "approved_by": "^[A-Za-z0-9_.@-]{0,64}$",
}
BACKFILL_ENV = {"backfill_openalex": {"SNAPSHOT_PATH", "FILTER", "MONTH"}, "dq_silver": {"DQ_APPROVED_BY"}}


def test_backfill_static_env_and_append_env():
    """Без Airflow: у backfill_openalex и dq_silver params идут только через env= с append_env=True."""
    kw = _static_task_kwargs()
    for tid, names in BACKFILL_ENV.items():
        task = kw.get(f"backfill_openalex:{tid}")
        assert task is not None, f"backfill_openalex:{tid} not found"
        assert "params" not in str(task.get("bash_command")), task.get("bash_command")
        env = task.get("env")
        assert isinstance(env, dict), f"{tid}: env = {env!r}"
        assert names <= set(env), f"{tid}: env = {env}"
        assert all("params" in str(env[n]) for n in names), env
        assert task.get("append_env") is True, tid


def test_backfill_dag_params_patterns(dagbag):
    dag = _dag(dagbag, "backfill_openalex")
    assert set(BACKFILL_PATTERNS) <= set(dag.params.keys())
    for name, pattern in BACKFILL_PATTERNS.items():
        assert dag.params.get_param(name).schema.get("pattern") == pattern, name
    assert dag.params["month"] == ""
    assert dag.params["approved_by"] == ""


def test_backfill_dag_env_and_chain(dagbag):
    dag = _dag(dagbag, "backfill_openalex")
    assert {tid: set(dag.get_task(tid).downstream_task_ids) for tid in dag.task_ids} == {
        "backfill_openalex": {"dq_silver"},
        "dq_silver": {"gold_trends"},
        "gold_trends": set(),
    }
    for tid, names in BACKFILL_ENV.items():
        t = dag.get_task(tid)
        assert re.search(rf"steps\.sh\s+{tid}\b", _cmd(t)), _cmd(t)
        assert "params" not in _cmd(t)
        env = t.env or {}
        assert names <= set(env), f"{tid}: env = {env}"
        assert all("params" in str(env[n]) for n in names), env
        assert t.append_env is True, tid
    assert "params.month" in str(dag.get_task("backfill_openalex").env["MONTH"])
    assert "params.approved_by" in str(dag.get_task("dq_silver").env["DQ_APPROVED_BY"])
    assert "--months all" in _cmd(dag.get_task("gold_trends"))
