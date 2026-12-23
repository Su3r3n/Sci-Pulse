"""Колбэки задач: строка в scipulse.ops_pipeline_runs (ClickHouse HTTP, пользователь spark_writer)."""

from __future__ import annotations

import base64
import json
import logging
import os
import re
import urllib.parse
import urllib.request
from datetime import datetime, timezone

log = logging.getLogger(__name__)

_ROWS_OUT_RE = re.compile(r"^rows_out=([0-9]+)$")
_TS_FMT = "%Y-%m-%d %H:%M:%S"
_INSERT_SQL = "INSERT INTO scipulse.ops_pipeline_runs FORMAT JSONEachRow"


def parse_rows_out(xcom) -> int:
    """'rows_out=N' -> N; list -> len; всё остальное -> 0."""
    if isinstance(xcom, str):
        lines = [ln.strip() for ln in xcom.splitlines()]
        for ln in reversed(lines):
            m = _ROWS_OUT_RE.match(ln)
            if m:
                return int(m.group(1))
        return 0
    if isinstance(xcom, (list, tuple)):
        return len(xcom)
    return 0


def _utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def build_run_row(context, status: str, now: datetime) -> dict:
    ti = context.get("ti") or context["task_instance"]
    dag_run = context.get("dag_run")
    now = _utc(now)
    start = getattr(ti, "start_date", None)
    start = _utc(start) if start else now
    run_id = getattr(dag_run, "run_id", None) or getattr(ti, "run_id", None) or context.get("run_id", "")
    try:
        rows_out = parse_rows_out(ti.xcom_pull(task_ids=ti.task_id))
    except Exception:  # noqa: BLE001 - метрика не должна ронять колбэк
        log.warning("rows_out: xcom_pull failed", exc_info=True)
        rows_out = 0
    return {
        "run_id": str(run_id),
        "dag_id": ti.dag_id,
        "task_id": ti.task_id,
        "started_at": start.strftime(_TS_FMT),
        "finished_at": now.strftime(_TS_FMT),
        "duration_s": round(max((now - start).total_seconds(), 0.0), 3),
        "status": status,
        "rows_out": rows_out,
    }


def insert_rows(rows) -> None:
    """INSERT в ops_pipeline_runs под spark_writer; ошибки логируются и не пробрасываются."""
    if not rows:
        return
    try:
        host = os.environ.get("CLICKHOUSE_HOST", "clickhouse")
        port = os.environ.get("CLICKHOUSE_HTTP_PORT", "8123")
        user = os.environ.get("CLICKHOUSE_SPARK_USER", "spark_writer")
        password = os.environ.get("CLICKHOUSE_SPARK_PASSWORD", "")
        url = f"http://{host}:{port}/?" + urllib.parse.urlencode({"query": _INSERT_SQL})
        body = "\n".join(json.dumps(r, ensure_ascii=False) for r in rows).encode("utf-8")
        token = base64.b64encode(f"{user}:{password}".encode()).decode()
        req = urllib.request.Request(
            url,
            data=body,
            method="POST",
            # Только Basic-авторизация: ClickHouse отвечает 403, если логин передан и в Authorization, и в X-ClickHouse-User.
            headers={"Authorization": f"Basic {token}"},
        )
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(req, timeout=10) as resp:
            resp.read()
    except Exception as exc:  # noqa: BLE001
        log.warning("ops_pipeline_runs insert failed: %s", exc)


def _record(context, status: str) -> None:
    try:
        insert_rows([build_run_row(context, status, datetime.now(timezone.utc))])
    except Exception as exc:  # noqa: BLE001
        log.warning("ops_pipeline_runs callback failed: %s", exc)


def on_success_callback(context) -> None:
    _record(context, "success")


def on_failure_callback(context) -> None:
    _record(context, "failed")


_EXISTING_SQL = (
    "SELECT DISTINCT task_id FROM scipulse.ops_pipeline_runs "
    "WHERE run_id = {run_id:String} AND dag_id = {dag_id:String} AND startsWith(task_id, {prefix:String}) FORMAT JSONEachRow"
)


def existing_task_ids(run_id: str, dag_id: str, prefix: str) -> set:
    """task_id строк ops_pipeline_runs этого запуска с данным префиксом (для идемпотентной записи при повторе задачи).

    Ошибка запроса логируется и даёт пустое множество: лучше возможный дубль, чем потеря строки.
    """
    try:
        host = os.environ.get("CLICKHOUSE_HOST", "clickhouse")
        port = os.environ.get("CLICKHOUSE_HTTP_PORT", "8123")
        user = os.environ.get("CLICKHOUSE_SPARK_USER", "spark_writer")
        password = os.environ.get("CLICKHOUSE_SPARK_PASSWORD", "")
        params = {
            "query": _EXISTING_SQL,
            "param_run_id": run_id,
            "param_dag_id": dag_id,
            "param_prefix": prefix,
        }
        token = base64.b64encode(f"{user}:{password}".encode()).decode()
        req = urllib.request.Request(
            f"http://{host}:{port}/?" + urllib.parse.urlencode(params),
            headers={"Authorization": f"Basic {token}"},
        )
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(req, timeout=10) as resp:
            lines = resp.read().decode("utf-8").splitlines()
        return {json.loads(ln)["task_id"] for ln in lines if ln.strip()}
    except Exception as exc:  # noqa: BLE001
        log.warning("ops_pipeline_runs lookup failed: %s", exc)
        return set()
