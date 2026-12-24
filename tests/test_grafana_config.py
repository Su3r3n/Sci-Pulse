"""Grafana, ClickHouse-представления и Prometheus по контракту S3 (docs/plans/wave2-s3-round3-spec.md,
раздел 2 «ClickHouse», «Метрики», «Алерты», «Дашборды»; раздел 4 «Дашборды и алерты»).
Карточки sprint/P4a.md, sprint/P4c.md, sprint/P4d.md. Объём — МИНИМУМ по решению владельца:
6 правил алертов и один дашборд pipeline-health. Тесты написаны до кода.

SQL представлений выполняется на локальном ClickHouse, если он есть: бинарь `clickhouse` (clickhouse local)
или модуль `chdb` (встроенный ClickHouse). Иначе тест пропускается; на стенде владельца — через ch-init.
"""

from __future__ import annotations

import json
import re
import shutil
import subprocess
import tempfile
from pathlib import Path

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
CH_DIR = REPO_ROOT / "platform" / "clickhouse"
USERS_SQL = CH_DIR / "00_users.sql"
TABLES_SQL = CH_DIR / "01_tables.sql"
VIEWS_SQL = CH_DIR / "03_views.sql"
GRAFANA_DIR = REPO_ROOT / "platform" / "grafana"
RULES_YML = GRAFANA_DIR / "provisioning" / "alerting" / "rules.yml"
ALERTING_DIR = RULES_YML.parent
DASHBOARDS_DIR = GRAFANA_DIR / "dashboards"
PIPELINE_HEALTH = DASHBOARDS_DIR / "pipeline-health.json"
DASHBOARDS_YML = GRAFANA_DIR / "provisioning" / "dashboards" / "dashboards.yml"
PROMETHEUS_YML = REPO_ROOT / "platform" / "prometheus" / "prometheus.yml"
COMPOSE = REPO_ROOT / "docker-compose.yml"

# Коммит, на котором написаны тесты: dm_pipeline_health с него не меняется (P4a INTERFACES).
BASELINE_COMMIT = "4d2b878"

DATASOURCE_UIDS = {"prometheus", "clickhouse"}
NEW_VIEWS = ("v_etl_last_run", "v_dq_last_run", "v_recon_24h")

# title -> (uid, for в секундах, noDataState); таблица «Алерты»: все 10 правил ТЗ §9.2.
ALERTS = {
    "HarvesterDown": ("scipulse-harvester-down", 300, "Alerting"),
    "CdcDisconnected": ("scipulse-cdc-disconnected", 300, "Alerting"),
    "SourceStale": ("scipulse-source-stale", 600, "OK"),
    "NoNewPapers": ("scipulse-no-new-papers", 0, "OK"),
    "EtlRunFailed": ("scipulse-etl-run-failed", 0, "OK"),
    "ConsumerLagHigh": ("scipulse-consumer-lag-high", 600, "OK"),
    "DlqRateHigh": ("scipulse-dlq-rate-high", 900, "OK"),
    "MartStale": ("scipulse-mart-stale", 0, "OK"),
    "DqFailed": ("scipulse-dq-failed", 0, "OK"),
    "ReconMismatch": ("scipulse-recon-mismatch", 0, "OK"),
}

# CH-запросы алертов из таблицы спеки.
# DqFailed поднимают только проверки severity='error'; провал warn-проверки алерт не поднимает (решение владельца 2026-12-15:
# на стенде warn papers_positive:last_closed_month горел из-за пустого месяца при успешном DAG).
Q_DQ_FAILED = "SELECT count() AS value FROM v_dq_last_run WHERE success=0 AND severity='error'"
Q_RECON_MISMATCH = "SELECT count() AS value FROM v_recon_24h WHERE status!='ok'"
Q_ETL_RUN_FAILED = "SELECT count() AS value FROM v_etl_last_run WHERE status='failed'"


# ---------------------------------------------------------------- helpers


def _strip_sql_comments(sql: str) -> str:
    return re.sub(r"--[^\n]*", "", sql)


def _grafana_ro_grants() -> set[str]:
    text = _strip_sql_comments(USERS_SQL.read_text(encoding="utf-8"))
    return {
        m.group(1)
        for m in re.finditer(r"GRANT\s+[^;]*?\bON\s+scipulse\.(\w+)\s+TO\s+grafana_ro\b", text, re.I)
    }


def _from_objects(sql: str) -> set[str]:
    sql = _strip_sql_comments(sql)
    out = set()
    for m in re.finditer(r"\b(?:FROM|JOIN)\s+([A-Za-z_][\w.]*)", sql, re.I):
        name = m.group(1)
        if name.lower().startswith("scipulse."):
            name = name.split(".", 1)[1]
        out.add(name)
    return out


def _duration_s(v) -> int:
    if v is None or v == "" or v == 0:
        return 0
    m = re.fullmatch(r"(\d+)([smh]?)", str(v).strip())
    assert m, f"unparsable duration {v!r}"
    return int(m.group(1)) * {"": 1, "s": 1, "m": 60, "h": 3600}[m.group(2)]


def _load_rules() -> list[dict]:
    assert RULES_YML.is_file(), f"{RULES_YML} is missing"
    doc = yaml.safe_load(RULES_YML.read_text(encoding="utf-8"))
    rules = []
    for g in doc.get("groups") or []:
        for r in g.get("rules") or []:
            rules.append(r)
    return rules


def _load_dashboard() -> dict:
    assert PIPELINE_HEALTH.is_file(), f"{PIPELINE_HEALTH} is missing"
    return json.loads(PIPELINE_HEALTH.read_text(encoding="utf-8"))


def _iter_panels(panels):
    for p in panels or []:
        yield p
        yield from _iter_panels(p.get("panels"))


def _ds_uid(ds):
    if isinstance(ds, dict):
        return ds.get("uid")
    return ds


def _dashboard_targets(dash: dict):
    """(uid источника, текст запроса) по всем целям всех панелей."""
    for p in _iter_panels(dash.get("panels")):
        panel_uid = _ds_uid(p.get("datasource"))
        for t in p.get("targets") or []:
            uid = _ds_uid(t.get("datasource")) or panel_uid
            text = t.get("rawSql") or t.get("expr") or t.get("query") or ""
            yield uid, text


def _all_datasource_refs(node, path="$"):
    if isinstance(node, dict):
        for k, v in node.items():
            if k in ("datasource", "datasourceUid"):
                yield path + "." + k, v
            yield from _all_datasource_refs(v, path + "." + k)
    elif isinstance(node, list):
        for i, v in enumerate(node):
            yield from _all_datasource_refs(v, f"{path}[{i}]")


def _view_statements(sql: str) -> dict[str, str]:
    """CREATE [OR REPLACE] VIEW <name> AS ... → {name: statement} (без материализованных)."""
    out = {}
    for stmt in _strip_sql_comments(sql).split(";"):
        m = re.match(r"\s*CREATE\s+(?:OR\s+REPLACE\s+)?VIEW\s+(?:IF\s+NOT\s+EXISTS\s+)?(?:scipulse\.)?(\w+)", stmt, re.I)
        if m:
            out[m.group(1)] = stmt.strip()
    return out


# ---------------------------------------------------------------- alerts (P4c)


def test_rules_yaml_group_folder_interval():
    doc = yaml.safe_load(RULES_YML.read_text(encoding="utf-8")) if RULES_YML.is_file() else None
    assert doc, f"{RULES_YML} is missing or empty"
    groups = doc.get("groups") or []
    assert len(groups) == 1, f"want one group, got {[g.get('name') for g in groups]}"
    g = groups[0]
    assert g.get("name") == "scipulse"
    assert g.get("folder") == "SciPulse"
    assert _duration_s(g.get("interval")) == 60


def test_rules_exact_titles():
    titles = [r.get("title") for r in _load_rules()]
    assert sorted(titles) == sorted(ALERTS), f"titles = {titles}"


@pytest.mark.parametrize("title", sorted(ALERTS))
def test_rule_uid_for_nodata(title):
    rules = {r.get("title"): r for r in _load_rules()}
    assert title in rules, f"rule {title} is missing"
    r = rules[title]
    uid, for_s, nodata = ALERTS[title]
    assert r.get("uid") == uid
    assert _duration_s(r.get("for")) == for_s, f"for = {r.get('for')!r}"
    assert r.get("noDataState") == nodata


@pytest.mark.parametrize("title", sorted(ALERTS))
def test_rule_condition_refers_existing_refid(title):
    rules = {r.get("title"): r for r in _load_rules()}
    assert title in rules, f"rule {title} is missing"
    r = rules[title]
    ref_ids = [d.get("refId") for d in r.get("data") or []]
    assert len(ref_ids) == len(set(ref_ids)), f"duplicate refId in {title}: {ref_ids}"
    assert r.get("condition") in ref_ids, f"condition {r.get('condition')!r} not in {ref_ids}"


def test_cdc_disconnected_rule_uses_jmx_metric():
    """C7: запрос из таблицы спеки; метрику отдаёт JMX-агент connect (job connect, порт 9404)."""
    rule = {r.get("title"): r for r in _load_rules()}["CdcDisconnected"]
    prom = [d for d in rule["data"] if d.get("datasourceUid") == "prometheus"]
    assert [d["model"]["expr"] for d in prom] == ['max(debezium_streaming_connected{server="cdc.registry"})']
    cond = {d["refId"]: d for d in rule["data"]}[rule["condition"]]["model"]["conditions"][0]["evaluator"]
    assert cond == {"type": "lt", "params": [1]}


def _rule_query(title: str) -> tuple:
    rule = {r.get("title"): r for r in _load_rules()}[title]
    a = {d["refId"]: d for d in rule["data"]}["A"]
    cond = {d["refId"]: d for d in rule["data"]}[rule["condition"]]["model"]["conditions"][0]["evaluator"]
    return a["datasourceUid"], a["model"].get("expr") or a["model"].get("rawSql"), cond


def test_deferred_alerts_follow_spec_table():
    """SourceStale, NoNewPapers, EtlRunFailed: запросы из ТЗ §9.2, пороги 26 ч под суточный сбор (ADR-008, дополнение 1)."""
    assert _rule_query("SourceStale") == (
        "prometheus", "time() - harvester_last_success_timestamp_seconds", {"type": "gt", "params": [93600]})
    assert _rule_query("NoNewPapers") == (
        "prometheus", 'sum(increase(kafka_topic_partition_current_offset{topic=~"raw\\\\.papers\\\\..*"}[26h]))',
        {"type": "lt", "params": [1]})
    assert _rule_query("EtlRunFailed") == ("clickhouse", Q_ETL_RUN_FAILED, {"type": "gt", "params": [0]})


def test_dq_failed_rule_counts_only_error_severity():
    rules = {r.get("title"): r for r in _load_rules()}
    sqls = [
        (d.get("model") or {}).get("rawSql") or ""
        for d in rules["DqFailed"].get("data") or []
        if d.get("datasourceUid") == "clickhouse"
    ]
    assert sqls == [Q_DQ_FAILED], f"DqFailed query = {sqls}"


def test_rules_datasources_and_ch_objects_granted():
    grants = _grafana_ro_grants()
    for r in _load_rules():
        for d in r.get("data") or []:
            uid = d.get("datasourceUid")
            assert uid in DATASOURCE_UIDS | {"__expr__"}, f"{r.get('title')}: datasourceUid {uid!r}"
            if uid == "clickhouse":
                model = d.get("model") or {}
                sql = model.get("rawSql") or model.get("query") or ""
                assert sql.strip(), f"{r.get('title')}: empty ClickHouse query"
                missing = _from_objects(sql) - grants
                assert not missing, f"{r.get('title')}: no grafana_ro grant for {sorted(missing)}"


def test_contact_points_only_example():
    assert (ALERTING_DIR / "contact-points.telegram.yml.example").is_file()
    provisioned = [p.name for p in ALERTING_DIR.glob("*.y*ml") if p.name != "rules.yml"]
    assert not provisioned, f"contact points must not be provisioned: {provisioned}"


# ---------------------------------------------------------------- dashboard (P4d)


def test_pipeline_health_valid_json_and_uid():
    dash = _load_dashboard()
    assert dash.get("uid") == "scipulse-pipeline-health"


def test_all_dashboards_valid_json_unique_uid_from_file_name():
    files = sorted(DASHBOARDS_DIR.glob("*.json"))
    assert files, f"no dashboards in {DASHBOARDS_DIR}"
    uids = []
    for f in files:
        d = json.loads(f.read_text(encoding="utf-8"))
        assert d.get("uid") == f"scipulse-{f.stem}", f"{f.name}: uid {d.get('uid')!r}"
        uids.append(d["uid"])
    assert len(uids) == len(set(uids))


def test_pipeline_health_datasources_only_prometheus_or_clickhouse():
    bad = []
    for path, ds in _all_datasource_refs(_load_dashboard()):
        uid = _ds_uid(ds)
        if not isinstance(ds, dict) or uid not in DATASOURCE_UIDS:
            bad.append((path, ds))
    assert not bad, f"datasource must be {{uid: prometheus|clickhouse}}: {bad[:5]}"


def test_pipeline_health_ch_objects_granted_to_grafana_ro():
    grants = _grafana_ro_grants()
    ch = [sql for uid, sql in _dashboard_targets(_load_dashboard()) if uid == "clickhouse"]
    assert ch, "pipeline-health has no ClickHouse queries"
    missing = set()
    for sql in ch:
        missing |= _from_objects(sql) - grants
    assert not missing, f"no grafana_ro grant for {sorted(missing)}"


def test_pipeline_health_has_panels_from_spec():
    targets = list(_dashboard_targets(_load_dashboard()))
    prom = "\n".join(t for uid, t in targets if uid == "prometheus")
    ch = set()
    for uid, t in targets:
        if uid == "clickhouse":
            ch |= _from_objects(t)
    assert re.search(r'\bup\s*\{[^}]*job\s*=\s*"harvester"', prom), "no up{job=\"harvester\"} panel"
    assert "kafka_consumergroup_lag" in prom and "ch_" in prom, "no ch_* consumer lag panel"
    assert "harvester_dlq_total" in prom, "no DLQ share panel"
    assert "debezium_streaming_connected" in prom, "no CDC connected panel"
    for obj in ("dm_pipeline_health", "v_mart_freshness", *NEW_VIEWS):
        assert obj in ch, f"no ClickHouse panel reading {obj}"


# ТЗ §9.3: дашборд -> объекты ClickHouse, которые он обязан читать (Benchmark появится в S5-3).
DASHBOARD_SOURCES = {
    "research-trends": {"dm_research_trends"},
    "hep-software-impact": {"v_hep_software_impact"},
    "live-activity": {"dm_live_activity", "v_repos_current"},
    "pipeline-health": {"dm_pipeline_health", "v_mart_freshness", *NEW_VIEWS},
    "benchmark": {"bench_events"},
}


def _load_named_dashboard(name: str) -> dict:
    path = DASHBOARDS_DIR / f"{name}.json"
    assert path.is_file(), f"{path} is missing"
    return json.loads(path.read_text(encoding="utf-8"))


@pytest.mark.parametrize("name", sorted(DASHBOARD_SOURCES))
def test_dashboard_reads_its_sources_with_granted_objects_only(name):
    dash = _load_named_dashboard(name)
    assert dash.get("uid") == f"scipulse-{name}"
    bad = [(path, ds) for path, ds in _all_datasource_refs(dash)
           if not isinstance(ds, dict) or _ds_uid(ds) not in DATASOURCE_UIDS]
    assert not bad, f"datasource must be {{uid: prometheus|clickhouse}}: {bad[:5]}"
    read = set()
    for uid, sql in _dashboard_targets(dash):
        if uid == "clickhouse":
            read |= _from_objects(sql)
    assert DASHBOARD_SOURCES[name] <= read, f"{name} does not read {sorted(DASHBOARD_SOURCES[name] - read)}"
    missing = read - _grafana_ro_grants()
    assert not missing, f"no grafana_ro grant for {sorted(missing)}"


def test_panel_ids_unique_and_targets_have_queries():
    for name in DASHBOARD_SOURCES:
        dash = _load_named_dashboard(name)
        ids = [p.get("id") for p in _iter_panels(dash.get("panels"))]
        assert len(ids) == len(set(ids)), f"{name}: duplicate panel ids {ids}"
        assert all(text.strip() for _, text in _dashboard_targets(dash)), f"{name}: empty query"


def test_dashboards_provider_yaml_valid():
    assert DASHBOARDS_YML.is_file(), f"{DASHBOARDS_YML} is missing"
    doc = yaml.safe_load(DASHBOARDS_YML.read_text(encoding="utf-8"))
    assert doc.get("providers"), "dashboards.yml has no providers"


# ---------------------------------------------------------------- ClickHouse (P4a)


def test_views_sql_defines_new_views():
    views = _view_statements(VIEWS_SQL.read_text(encoding="utf-8"))
    for v in NEW_VIEWS:
        assert v in views, f"03_views.sql has no view {v}"
    assert "ops_pipeline_runs" in _from_objects(views["v_etl_last_run"])
    assert "ops_dq_results" in _from_objects(views["v_dq_last_run"])
    recon = views["v_recon_24h"]
    assert "ops_reconciliation" in _from_objects(recon)
    assert re.search(r"\bops_reconciliation\s+FINAL\b", recon, re.I), "v_recon_24h must read ops_reconciliation FINAL"


def test_grafana_ro_granted_new_views():
    grants = _grafana_ro_grants()
    missing = [v for v in NEW_VIEWS if v not in grants]
    assert not missing, f"no GRANT SELECT ... TO grafana_ro for {missing}"


def test_dm_pipeline_health_unchanged():
    if shutil.which("git") is None:
        pytest.skip("git not found")
    res = subprocess.run(
        ["git", "show", f"{BASELINE_COMMIT}:platform/clickhouse/03_views.sql"],
        cwd=REPO_ROOT, capture_output=True, text=True,
    )
    if res.returncode != 0:
        pytest.skip(f"baseline {BASELINE_COMMIT} not available")
    before = _view_statements(res.stdout)["dm_pipeline_health"]
    after = _view_statements(VIEWS_SQL.read_text(encoding="utf-8")).get("dm_pipeline_health")
    assert after is not None, "dm_pipeline_health disappeared from 03_views.sql"
    assert " ".join(after.split()) == " ".join(before.split())


class _LocalClickHouse:
    """Чистая БД scipulse в clickhouse local или chdb."""

    def __init__(self, tmp: Path):
        self.tmp = tmp
        self.binary = shutil.which("clickhouse")
        self.sess = None
        if not self.binary:
            chdb_session = pytest.importorskip("chdb.session", reason="no local ClickHouse (clickhouse or chdb)")
            self.sess = chdb_session.Session(str(tmp / "chdb"))

    def q(self, sql: str) -> str:
        if self.sess is not None:
            return str(self.sess.query(sql, "TSV")).strip()
        res = subprocess.run(
            [self.binary, "local", "--path", str(self.tmp / "ch"), "--database", "scipulse", "--multiquery", "--query", sql],
            capture_output=True, text=True,
        )
        assert res.returncode == 0, res.stderr[-2000:]
        return res.stdout.strip()

    def run_file(self, text: str):
        for stmt in _strip_sql_comments(text).split(";"):
            if stmt.strip():
                self.q(stmt)

    def close(self):
        if self.sess is not None:
            self.sess.close()


@pytest.fixture
def local_ch():
    if not shutil.which("clickhouse"):
        pytest.importorskip("chdb", reason="no local ClickHouse (clickhouse or chdb)")
    with tempfile.TemporaryDirectory() as d:
        ch = _LocalClickHouse(Path(d))
        try:
            ch.q("CREATE DATABASE IF NOT EXISTS scipulse")
            if ch.sess is not None:
                ch.q("USE scipulse")
            ch.run_file(re.sub(r"(?im)^\s*USE\s+scipulse\s*;", "", TABLES_SQL.read_text(encoding="utf-8")))
            # Материализованные представления читают Kafka-очереди (02_queues.sql); здесь только обычные VIEW.
            for name, stmt in _view_statements(VIEWS_SQL.read_text(encoding="utf-8")).items():
                ch.q(stmt)
            yield ch
        finally:
            ch.close()


def _scalar(ch, sql: str) -> int:
    return int(ch.q(f"SELECT toInt64(value) FROM ({sql.replace('FROM v_', 'FROM scipulse.v_')})"))


def test_views_apply_on_clean_db(local_ch):
    for v in NEW_VIEWS:
        assert local_ch.q(f"SELECT count() FROM scipulse.{v}") == "0"


def test_dq_failed_counts_only_last_run_per_suite(local_ch):
    ins = "INSERT INTO scipulse.ops_dq_results VALUES "
    # silver: провал в предыдущем прогоне, последний зелёный → 0.
    local_ch.q(ins + "('s1','d1','silver_papers','e1','error',0,'',now()-7200),"
                     "('s1','d1','silver_papers','e2','error',1,'',now()-7200),"
                     "('s2','d2','silver_papers','e1','error',1,'',now()-3600),"
                     "('s2','d2','silver_papers','e2','error',1,'',now()-3600)")
    assert _scalar(local_ch, Q_DQ_FAILED) == 0
    # gold: провал в последнем прогоне → 1.
    local_ch.q(ins + "('g1','d1','gold','e1','error',1,'',now()-7200),"
                     "('g2','d2','gold','e1','error',0,'',now()-3600),"
                     "('g2','d2','gold','e2','error',1,'',now()-3600)")
    assert _scalar(local_ch, Q_DQ_FAILED) == 1


def test_dq_failed_ignores_warn_failures(local_ch):
    ins = "INSERT INTO scipulse.ops_dq_results VALUES "
    # последний прогон: провалена только warn-проверка → алерт не поднимается.
    local_ch.q(ins + "('w1','d1','gold_post','papers_positive:last_closed_month','warn',0,'papers=0',now()-60),"
                     "('w1','d1','gold_post','e2','error',1,'',now()-60)")
    assert _scalar(local_ch, Q_DQ_FAILED) == 0
    # тот же набор, новый прогон: провалена error-проверка → 1.
    local_ch.q(ins + "('w2','d2','gold_post','papers_positive:last_closed_month','warn',0,'papers=0',now()),"
                     "('w2','d2','gold_post','e2','error',0,'',now())")
    assert _scalar(local_ch, Q_DQ_FAILED) == 1


def test_etl_last_run_only_latest_run_per_dag(local_ch):
    ins = "INSERT INTO scipulse.ops_pipeline_runs VALUES "
    local_ch.q(ins + "('rA','scipulse_etl','harvest',now()-7200,now()-7100,100,'failed',0),"
                     "('rB','scipulse_etl','harvest',now()-3600,now()-3500,100,'success',5),"
                     "('rB','scipulse_etl','bronze_ingest',now()-3500,now()-3400,100,'success',5)")
    assert local_ch.q("SELECT groupUniqArray(run_id) FROM scipulse.v_etl_last_run WHERE dag_id='scipulse_etl'") == "['rB']"
    assert _scalar(local_ch, Q_ETL_RUN_FAILED) == 0
    local_ch.q(ins + "('rC','scipulse_etl','harvest',now()-60,now()-30,30,'failed',0)")
    assert _scalar(local_ch, Q_ETL_RUN_FAILED) == 1


def test_etl_run_failed_clears_after_successful_retry_in_same_run(local_ch):
    """airflow tasks clear: успешный повтор в том же run_id гасит алерт, новое падение снова его поднимает."""
    ins = "INSERT INTO scipulse.ops_pipeline_runs VALUES "
    local_ch.q(ins + "('rX','retry_dag','dq_silver',now()-300,now()-290,10,'failed',0),"
                     "('rX','retry_dag','harvest',now()-400,now()-390,10,'success',5)")
    q = "SELECT count() FROM scipulse.v_etl_last_run WHERE dag_id='retry_dag' AND status='failed'"
    assert local_ch.q(q) == "1"
    local_ch.q(ins + "('rX','retry_dag','dq_silver',now()-100,now()-90,10,'success',1)")
    assert local_ch.q(q) == "0"
    assert local_ch.q("SELECT count() FROM scipulse.v_etl_last_run WHERE dag_id='retry_dag'") == "2"
    local_ch.q(ins + "('rX','retry_dag','dq_silver',now()-50,now()-40,10,'failed',0)")
    assert local_ch.q(q) == "1"


def test_mart_stale_daily_threshold_ignores_empty_marts():
    _, sql, cond = _rule_query("MartStale")
    assert "INTERVAL 26 HOUR" in sql and "MINUTE" not in sql
    assert "toUnixTimestamp(fresh_at) > 0" in sql, "пустая витрина (1970 год) не должна поднимать алерт"
    assert cond == {"type": "gt", "params": [0]}


def test_recon_24h_uses_final_and_window(local_ch):
    ins = "INSERT INTO scipulse.ops_reconciliation VALUES "
    hour = "toStartOfHour(now()-7200)"
    # Одна пара (topic, hour): старая проверка mismatch, новая ok → после FINAL ошибок нет.
    local_ch.q(ins + f"('r1','raw.papers.openalex',{hour},10,9,1,'mismatch',now()-3600)")
    local_ch.q(ins + f"('r2','raw.papers.openalex',{hour},10,10,0,'ok',now()-600)")
    # Проверка старше суток в окно не попадает.
    local_ch.q(ins + "('r0','raw.papers.arxiv',toStartOfHour(now()-200000),5,4,1,'mismatch',now()-190000)")
    assert _scalar(local_ch, Q_RECON_MISMATCH) == 0
    local_ch.q(ins + f"('r3','raw.papers.arxiv',{hour},5,4,1,'mismatch',now()-300)")
    assert _scalar(local_ch, Q_RECON_MISMATCH) == 1


# ---------------------------------------------------------------- Prometheus and compose


def test_prometheus_has_connect_job():
    doc = yaml.safe_load(PROMETHEUS_YML.read_text(encoding="utf-8"))
    jobs = {j.get("job_name"): j for j in doc.get("scrape_configs") or []}
    assert "connect" in jobs, f"jobs = {sorted(jobs)}"
    targets = [t for sc in jobs["connect"].get("static_configs") or [] for t in sc.get("targets") or []]
    assert "connect:9404" in targets


def test_compose_has_no_gf_install_plugins():
    lines = [
        ln for ln in COMPOSE.read_text(encoding="utf-8").splitlines()
        if "GF_INSTALL_PLUGINS" in ln and not ln.lstrip().startswith("#")
    ]
    assert not lines, f"GF_INSTALL_PLUGINS still in compose: {lines}"


def test_consumer_lag_rule_excludes_benchmark_group():
    """S5, R-9: at 25k events/s ch_synthetic lag reaches 13-22k; it must not fire ConsumerLagHigh."""
    rule = next(r for r in _load_rules() if r["title"] == "ConsumerLagHigh")
    expr = rule["data"][0]["model"]["expr"]
    assert 'consumergroup!="ch_synthetic"' in expr and "clamp_min(" in expr
