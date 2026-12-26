"""Интеграционные проверки ClickHouse на живом стенде (docker compose --profile core, ch-init применён).

Запуск: INTEGRATION=1 python -m pytest tests/integration -q. Без INTEGRATION=1 или без 127.0.0.1:8123 — skip.

Сценарии:
1. scipulse_lib.callbacks пишет строку в ops_pipeline_runs под spark_writer; запрос несёт ровно один
   заголовок авторизации (Basic). Регрессия со стенда: логин сразу в Authorization и X-ClickHouse-User -> HTTP 403.
2. Права spark_writer: ровно те операции, что делают Spark-джобы, DQ и сверка (platform/spark/*.py,
   platform/dq/dq_run.py); запрет на остальное.
3. Представления v_etl_last_run / v_dq_last_run / v_recon_24h на засеянных данных.
4. Запросы CH-алертов (provisioning/alerting/rules.yml) и CH-панелей (dashboards/pipeline-health.json)
   под grafana_ro; readonly = 2 — настройка пользователя, а не сессии.

Допущения:
- Засеянные строки помечаются уникальным префиксом it_<hex> и удаляются после модуля (ALTER DELETE от default).
- Права на запись в «боевые» таблицы проверяются INSERT ... SELECT ... LIMIT 0: проверка доступа та же, данных нет.
- Grafana-подстановки: в текущих запросах их нет; на случай появления _grafana_sql() заменяет
  $__timeFilter(col) -> col >= now() - INTERVAL 6 HOUR, $__fromTime -> now() - INTERVAL 6 HOUR,
  $__toTime -> now(), $__interval_s -> 60. Grafana-датасорт ходит по native 9000 с defaultDatabase scipulse;
  здесь тот же пользователь по HTTP с database=scipulse (проверка прав та же).
"""

from __future__ import annotations

import ast
import importlib
import json
import re
import sys
import urllib.request
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from .chclient import ADMIN_USER, CH_HOST, CH_PORT, GRAFANA_USER, SPARK_USER, CHError, ch, ch_rows

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parents[2]
DAGS = ROOT / "platform" / "airflow" / "dags"
SPARK = ROOT / "platform" / "spark"
RULES = ROOT / "platform" / "grafana" / "provisioning" / "alerting" / "rules.yml"
DASHBOARD = ROOT / "platform" / "grafana" / "dashboards" / "pipeline-health.json"

TAG = f"it_{uuid.uuid4().hex[:8]}"
TS = "%Y-%m-%d %H:%M:%S"


def _now() -> datetime:
    """Время сервера ClickHouse (UTC), чтобы окна now() - INTERVAL совпадали с сервером."""
    return datetime.strptime(ch("SELECT toString(now('UTC'))").strip(), TS)


def _fmt(dt: datetime) -> str:
    return dt.strftime(TS)


def _insert(table: str, rows: list[dict], user=ADMIN_USER) -> None:
    body = "\n".join(json.dumps(r) for r in rows)
    ch(f"INSERT INTO scipulse.{table} FORMAT JSONEachRow\n{body}", user=user)


@pytest.fixture(scope="module", autouse=True)
def _cleanup():
    yield
    for table, col in (
        ("ops_pipeline_runs", "dag_id"),
        ("ops_dq_results", "suite"),
        ("ops_reconciliation", "topic"),
    ):
        ch(
            f"ALTER TABLE scipulse.{table} DELETE WHERE startsWith({col}, '{TAG}') SETTINGS mutations_sync = 2"
        )


# ---------------------------------------------------------------------------------------------------------------
# 1. callbacks -> ops_pipeline_runs
# ---------------------------------------------------------------------------------------------------------------


@pytest.fixture()
def callbacks(monkeypatch):
    monkeypatch.setenv("CLICKHOUSE_HOST", CH_HOST)
    monkeypatch.setenv("CLICKHOUSE_HTTP_PORT", str(CH_PORT))
    monkeypatch.setenv("CLICKHOUSE_SPARK_USER", SPARK_USER[0])
    monkeypatch.setenv("CLICKHOUSE_SPARK_PASSWORD", SPARK_USER[1])
    monkeypatch.syspath_prepend(str(DAGS))
    sys.modules.pop("scipulse_lib.callbacks", None)
    return importlib.import_module("scipulse_lib.callbacks")


@pytest.fixture()
def sent_requests(monkeypatch):
    """Перехват urllib-запросов: запрос всё равно уходит в настоящий ClickHouse."""
    sent = []
    real_build = urllib.request.build_opener

    def spy_build(*handlers):
        opener = real_build(*handlers)
        real_open = opener.open

        def spy_open(req, *a, **kw):
            sent.append(req)
            return real_open(req, *a, **kw)

        opener.open = spy_open
        return opener

    monkeypatch.setattr(urllib.request, "build_opener", spy_build)
    return sent


def _fake_context(dag_id: str, task_id: str, run_id: str, start: datetime, xcom="rows_out=7"):
    ti = SimpleNamespace(dag_id=dag_id, task_id=task_id, start_date=start, run_id=run_id)
    ti.xcom_pull = lambda task_ids=None, **_: xcom
    return {"ti": ti, "task_instance": ti, "dag_run": SimpleNamespace(run_id=run_id), "run_id": run_id}


def _runs(dag_id: str) -> list[dict]:
    return ch_rows(  # 64-битные числа в JSON идут строкой, поэтому toUInt32
        "SELECT run_id, dag_id, task_id, toString(started_at) AS started_at, toString(finished_at) AS finished_at, "
        f"duration_s, status, toUInt32(rows_out) AS rows_out FROM scipulse.ops_pipeline_runs WHERE dag_id = '{dag_id}' ORDER BY task_id"
    )


def test_double_auth_headers_rejected_by_clickhouse():
    """Факт со стенда: логин в Authorization и в X-ClickHouse-User одновременно -> HTTP 403 (code 516)."""
    with pytest.raises(CHError) as exc:
        ch("SELECT 1", user=SPARK_USER, headers={"X-ClickHouse-User": SPARK_USER[0]})
    assert exc.value.status == 403
    assert "simultaneously" in exc.value.body
    assert ch("SELECT 1", user=SPARK_USER).strip() == "1"  # только Basic — работает


def test_insert_rows_writes_row_with_single_basic_auth(callbacks, sent_requests):
    dag_id = f"{TAG}_insert"
    row = {
        "run_id": "manual__1",
        "dag_id": dag_id,
        "task_id": "t1",
        "started_at": "2026-01-01 00:00:00",
        "finished_at": "2026-01-01 00:00:05",
        "duration_s": 5.0,
        "status": "success",
        "rows_out": 3,
    }
    callbacks.insert_rows([row])

    assert len(sent_requests) == 1  # до чтения обратно: ch() тоже идёт через urllib
    hdrs = {k.lower(): v for k, v in sent_requests[0].header_items()}
    auth = [k for k in hdrs if k == "authorization" or k.startswith("x-clickhouse")]
    assert auth == ["authorization"], f"заголовки авторизации: {auth}"
    assert hdrs["authorization"].startswith("Basic ")

    got = _runs(dag_id)
    assert len(got) == 1
    assert set(got[0]) == set(row) and len(got[0]) == 8
    assert {k: got[0][k] for k in ("run_id", "task_id", "started_at", "finished_at", "status", "rows_out")} == {
        k: row[k] for k in ("run_id", "task_id", "started_at", "finished_at", "status", "rows_out")
    }


@pytest.mark.parametrize("cb_name, status", [("on_success_callback", "success"), ("on_failure_callback", "failed")])
def test_callbacks_write_row(callbacks, sent_requests, cb_name, status):
    dag_id = f"{TAG}_cb_{status}"
    start = datetime.now(timezone.utc) - timedelta(seconds=30)
    getattr(callbacks, cb_name)(_fake_context(dag_id, "load", "scheduled__2026-12-14", start))

    assert sent_requests, "колбэк не отправил запрос"
    hdrs = [k.lower() for k, _ in sent_requests[0].header_items()]
    assert not [h for h in hdrs if h.startswith("x-clickhouse")]
    got = _runs(dag_id)
    assert len(got) == 1, got
    r = got[0]
    assert len(r) == 8
    assert r["status"] == status
    assert r["run_id"] == "scheduled__2026-12-14"
    assert r["task_id"] == "load"
    assert r["rows_out"] == 7
    assert r["started_at"] == start.strftime(TS)
    assert 25 <= r["duration_s"] <= 120


# ---------------------------------------------------------------------------------------------------------------
# 2. Права spark_writer
# ---------------------------------------------------------------------------------------------------------------

WRITE_TABLES = [
    "ops_pipeline_runs",
    "ops_dq_results",
    "ops_reconciliation",
    "dm_research_trends",
    "dm_research_trends_stage",
    "dm_hep_software_impact",
    "dm_hep_software_impact_stage",
    "live_papers_1m",
    "live_papers_1m_repair_stage",
]
READ_ONLY = [
    "v_projects_current",
    "v_repos_current",
    "v_institutions_current",
    "v_project_institutions_current",
    "v_mart_freshness",
    "registry_projects",
    "registry_repos",
    "registry_institutions",
    "registry_project_institutions",
]


def _denied(sql: str, user) -> CHError:
    with pytest.raises(CHError) as exc:
        ch(sql, user=user)
    assert "ACCESS_DENIED" in exc.value.body or "READONLY" in exc.value.body or "Not enough privileges" in (
        exc.value.body
    ), exc.value.body
    return exc.value


@pytest.mark.parametrize("table", WRITE_TABLES)
def test_spark_writer_select_insert(table):
    ch(f"SELECT count() FROM scipulse.{table}", user=SPARK_USER)
    ch(f"INSERT INTO scipulse.{table} SELECT * FROM scipulse.{table} LIMIT 0", user=SPARK_USER)


@pytest.mark.parametrize("table", READ_ONLY)
def test_spark_writer_select_only(table):
    ch(f"SELECT * FROM scipulse.{table} LIMIT 1", user=SPARK_USER)
    _denied(f"INSERT INTO scipulse.{table} SELECT * FROM scipulse.{table} LIMIT 0", SPARK_USER)


def _spark_sql_constants(path: Path) -> dict:
    """Строковые константы *_QUERY / _ACTIVE модуля без импорта pyspark (ast + exec присваиваний)."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    keep = [
        n
        for n in tree.body
        if isinstance(n, ast.Assign)
        and all(isinstance(t, ast.Name) and (t.id.endswith("_QUERY") or t.id == "_ACTIVE") for t in n.targets)
    ]
    ns: dict = {}
    exec(compile(ast.Module(body=keep, type_ignores=[]), str(path), "exec"), ns)  # noqa: S102
    return {k: v for k, v in ns.items() if k.endswith("_QUERY")}


SPARK_JDBC_QUERIES = [
    (f"{mod}.{name}", sql)
    for mod in ("link_entities", "enrich_projects", "silver_to_gold_impact")
    for name, sql in _spark_sql_constants(SPARK / f"{mod}.py").items()
] + [
    ("silver_to_gold_impact.insts_all", "(SELECT name FROM v_institutions_current) AS insts_all_q"),
    ("enrich_projects.v_repos_current", "v_repos_current"),
]


@pytest.mark.parametrize("name, query", SPARK_JDBC_QUERIES, ids=[n for n, _ in SPARK_JDBC_QUERIES])
def test_spark_jdbc_reads_as_spark_writer(name, query):
    """Spark JDBC читает таблицу/подзапрос как SELECT * FROM <query> (сначала WHERE 1=0 для схемы)."""
    ch(f"SELECT * FROM {query} WHERE 1=0", user=SPARK_USER)
    ch(f"SELECT * FROM {query} LIMIT 1", user=SPARK_USER)


SPARK_DML = [
    # silver_to_gold_trends / silver_to_gold_impact / common.ch_replace_months
    "TRUNCATE TABLE IF EXISTS scipulse.dm_research_trends_stage",
    "TRUNCATE TABLE IF EXISTS scipulse.dm_hep_software_impact_stage",
    "SELECT DISTINCT toYYYYMM(month) AS ym FROM scipulse.dm_research_trends",
    "ALTER TABLE scipulse.dm_research_trends REPLACE PARTITION '197001' FROM scipulse.dm_research_trends_stage",
    "ALTER TABLE scipulse.dm_hep_software_impact REPLACE PARTITION '197001' "
    "FROM scipulse.dm_hep_software_impact_stage",
    "ALTER TABLE scipulse.dm_research_trends DROP PARTITION '197001'",
    "ALTER TABLE scipulse.dm_hep_software_impact DROP PARTITION '197001'",
    # reconcile repair
    "TRUNCATE TABLE IF EXISTS scipulse.live_papers_1m_repair_stage",
    "ALTER TABLE scipulse.live_papers_1m DELETE WHERE minute < toDateTime('1971-01-01 00:00:00') "
    "AND topic IN ('__none__') SETTINGS mutations_sync = 2",
    "INSERT INTO scipulse.live_papers_1m SELECT minute, topic, source, countState(), now64(3) "
    "FROM scipulse.live_papers_1m_repair_stage GROUP BY minute, topic, source",
    "SELECT countMerge(events) AS cnt FROM scipulse.live_papers_1m WHERE minute >= now() - INTERVAL 1 HOUR",
    # bronze_to_silver.load_repo_slugs
    "SELECT lower(r.github_full_name) AS repo_full_name, p.slug AS project_slug "
    "FROM v_repos_current AS r INNER JOIN v_projects_current AS p ON r.project_id = p.id "
    "WHERE p.status = 'active' AND r.github_full_name != ''",
]


@pytest.mark.parametrize("sql", SPARK_DML, ids=[s[:60] for s in SPARK_DML])
def test_spark_job_statements_allowed(sql):
    ch(sql, user=SPARK_USER)


@pytest.mark.parametrize(
    "sql",
    [
        "INSERT INTO scipulse.ops_dlq_events SELECT * FROM scipulse.ops_dlq_events LIMIT 0",
        "INSERT INTO scipulse.bench_events SELECT * FROM scipulse.bench_events LIMIT 0",
        "SELECT count() FROM scipulse.live_code_1m",
        "SELECT count() FROM scipulse.ops_dlq_events",
        "TRUNCATE TABLE scipulse.dm_research_trends",
        "TRUNCATE TABLE scipulse.ops_pipeline_runs",
        "DROP TABLE scipulse.dm_research_trends_stage",
        "CREATE TABLE scipulse.it_should_not_exist (x UInt8) ENGINE = Memory",
        "SELECT count() FROM system.users",
    ],
)
def test_spark_writer_denied(sql):
    _denied(sql, SPARK_USER)


# ---------------------------------------------------------------------------------------------------------------
# 3. Представления на засеянных данных
# ---------------------------------------------------------------------------------------------------------------


@pytest.fixture(scope="module")
def seeded():
    now = _now()
    dag, suite, topic = f"{TAG}_dag", f"{TAG}_suite", f"{TAG}_topic"

    def run(run_id, task, start, status):
        return {
            "run_id": run_id, "dag_id": dag, "task_id": task, "started_at": _fmt(start),
            "finished_at": _fmt(start + timedelta(minutes=1)), "duration_s": 60.0, "status": status, "rows_out": 1,
        }

    _insert("ops_pipeline_runs", [
        run("r_old", "a", now - timedelta(hours=3), "success"),
        run("r_old", "b", now - timedelta(hours=3), "success"),
        run("r_new", "a", now - timedelta(hours=2), "failed"),  # повтор ниже в том же запуске перекрывает падение
        run("r_new", "a", now - timedelta(hours=1), "success"),
        run("r_new", "b", now - timedelta(hours=1), "failed"),
    ])

    def dq(run_id, exp, ok, ts):
        return {"run_id": run_id, "dag_run_id": "d", "suite": suite, "expectation": exp, "severity": "error",
                "success": ok, "observed": "", "ts": _fmt(ts)}

    _insert("ops_dq_results", [
        dq("q_old", "e1", 0, now - timedelta(hours=3)),
        dq("q_new", "e1", 1, now - timedelta(hours=1)),
        dq("q_new", "e2", 0, now - timedelta(hours=1)),
    ])

    def rec(hour, status, checked):
        return {"run_id": "x", "topic": topic, "hour": _fmt(hour), "bronze_cnt": 10, "ch_cnt": 9, "diff": 1,
                "status": status, "checked_at": _fmt(checked)}

    h_old = (now - timedelta(days=3)).replace(minute=0, second=0)
    h_new = (now - timedelta(hours=2)).replace(minute=0, second=0)
    _insert("ops_reconciliation", [rec(h_old, "mismatch", now - timedelta(days=2))])  # старше суток
    _insert("ops_reconciliation", [rec(h_new, "ok", now - timedelta(minutes=50))])
    _insert("ops_reconciliation", [rec(h_new, "mismatch", now - timedelta(minutes=10))])  # перекрывает ok
    return SimpleNamespace(dag=dag, suite=suite, topic=topic, h_new=_fmt(h_new))


def test_v_etl_last_run_takes_last_run_id(seeded):
    rows = ch_rows(f"SELECT run_id, task_id, status FROM scipulse.v_etl_last_run WHERE dag_id = '{seeded.dag}' "
                   "ORDER BY task_id")
    assert rows == [
        {"run_id": "r_new", "task_id": "a", "status": "success"},
        {"run_id": "r_new", "task_id": "b", "status": "failed"},
    ]


def test_v_dq_last_run_takes_last_run_id(seeded):
    rows = ch_rows(f"SELECT run_id, expectation, success FROM scipulse.v_dq_last_run WHERE suite = '{seeded.suite}' "
                   "ORDER BY expectation")
    assert rows == [
        {"run_id": "q_new", "expectation": "e1", "success": 1},
        {"run_id": "q_new", "expectation": "e2", "success": 0},
    ]


def test_v_recon_24h_window_and_final(seeded):
    rows = ch_rows(f"SELECT toString(hour) AS hour, status FROM scipulse.v_recon_24h WHERE topic = '{seeded.topic}'")
    assert rows == [{"hour": seeded.h_new, "status": "mismatch"}]


# ---------------------------------------------------------------------------------------------------------------
# 4. Алерты и дашборд под grafana_ro
# ---------------------------------------------------------------------------------------------------------------

_SUBST = [
    (re.compile(r"\$__timeFilter\(([^)]+)\)"), r"\1 >= now() - INTERVAL 6 HOUR"),
    (re.compile(r"\$__fromTime"), "now() - INTERVAL 6 HOUR"),
    (re.compile(r"\$__toTime"), "now()"),
    (re.compile(r"\$__interval_s"), "60"),
]
# Плагин Grafana для ClickHouse задаёт max_execution_time в каждом запросе (см. 00_users.sql).
GRAFANA_SETTINGS = {"max_execution_time": "30"}


def _grafana_sql(sql: str) -> str:
    for pat, repl in _SUBST:
        sql = pat.sub(repl, sql)
    assert "$" not in sql, f"неизвестная подстановка Grafana: {sql}"
    return sql


def _alert_queries():
    groups = yaml.safe_load(RULES.read_text(encoding="utf-8"))["groups"]
    out = []
    for g in groups:
        for rule in g["rules"]:
            for d in rule["data"]:
                if d.get("datasourceUid") == "clickhouse":
                    out.append((rule["title"], d["model"]["rawSql"]))
    return out


def _panel_queries():
    dash = json.loads(DASHBOARD.read_text(encoding="utf-8"))
    out = []
    for p in dash["panels"]:
        for t in p.get("targets", []):
            ds = t.get("datasource") or p.get("datasource") or {}
            if "clickhouse" in str(ds.get("type", "")) or ds.get("uid") == "clickhouse":
                out.append((p["title"], t.get("rawSql") or t.get("query")))
    return out


ALERTS = _alert_queries()
PANELS = _panel_queries()


def test_found_grafana_queries():
    """Сколько CH-запросов нашлось (в rules.yml всего 6 алертов, из них ClickHouse — 3)."""
    assert len(ALERTS) >= 3 and len(PANELS) >= 5, (ALERTS, PANELS)


def test_grafana_readonly_is_user_setting():
    rows = ch_rows("SELECT value FROM system.settings_profile_elements "
                   "WHERE user_name = 'grafana_ro' AND setting_name = 'readonly'")
    assert rows == [{"value": "2"}]
    assert ch("SELECT getSetting('readonly')", user=GRAFANA_USER, settings=GRAFANA_SETTINGS).strip() == "2"


@pytest.mark.parametrize("title, sql", ALERTS, ids=[t for t, _ in ALERTS])
def test_alert_query_as_grafana_ro(title, sql, seeded):
    rows = ch_rows(_grafana_sql(sql), user=GRAFANA_USER, settings=GRAFANA_SETTINGS)
    assert len(rows) == 1 and list(rows[0]) == ["value"], rows
    if title in ("DqFailed", "ReconMismatch"):  # засеянный провал должен поднимать алерт
        assert int(rows[0]["value"]) >= 1


@pytest.mark.parametrize("title, sql", PANELS, ids=[t for t, _ in PANELS])
def test_panel_query_as_grafana_ro(title, sql, seeded):
    ch_rows(_grafana_sql(sql), user=GRAFANA_USER, settings=GRAFANA_SETTINGS)


def test_grafana_ro_cannot_write():
    _denied("INSERT INTO scipulse.ops_pipeline_runs SELECT * FROM scipulse.ops_pipeline_runs LIMIT 0", GRAFANA_USER)
    _denied("TRUNCATE TABLE scipulse.ops_pipeline_runs", GRAFANA_USER)
