"""Этап 3: Spark-шаги DAG scipulse_etl на настоящих таблицах (Iceberg JDBC-каталог в Postgres, MinIO S3A, Kafka,
Schema Registry, ClickHouse) через platform/etl/steps.sh - так же, как их вызывает Airflow.

Запуск:
  SPARK_IT_PYTHON=<python с pyspark 3.5.3 и jar-ами из platform/spark/Dockerfile в pyspark/jars> \
  INTEGRATION=1 python -m pytest tests/integration/test_spark_pipeline_integration.py -q
Без INTEGRATION=1 - skip (conftest). Без портов 5432/8081/8123/9094/9100, без SPARK_IT_PYTHON/pyspark, без jar-ов,
без go/docker - skip модуля с причиной. IT_RESET_LAKE=1: перед прогоном удалить все таблицы lake.* и checkpoint
bronze (первый прогон без watermark).

Стадии - отдельные тесты в порядке DAG; состояние озера общее для модуля (как в одном dag_run):
 0 harvest (офлайн-фикстуры data/cache) -> raw.* в Kafka;
 1 bronze_ingest availableNow: строки bronze = смещения Kafka по топикам; повтор не задваивает;
 2 bronze_to_silver: silver.papers = число компонент склейки (doi/arxiv) по декодированным raw.papers.*,
   repos/releases/software_records по raw.code.*, повтор rows_out=0 и те же строки;
 3 enrich_projects, link_entities на засеянном реестре (R1, R2, R3), повтор без изменений, пустой реестр -> код 1;
 4 dq_silver: 0 на чистых данных, испорченная строка связи -> 1;
 5 gold_trends, gold_impact: строки в витринах, контрольная сумма не меняется при повторе; dq_gold;
 6 reconcile --window: ok -> ALTER DELETE 5 минут -> loss -> --repair -> ok;
 7 maintenance rewrite|expire|orphans: тег снапшота сохраняется;
 8 backfill_openalex на tests/fixtures/backfill: повтор rows_out=0, та же сумма; более новая строка silver цела;
 9 у каждого шага последняя строка stdout rows_out=<int>, код выхода шага = код джобы (проверяется в run_step).

Допущения: в raw.* уже есть сообщения прошлых прогонов (этап 2), поэтому ожидания считаются из самих топиков
(декодирование kafka-avro-console-consumer), а не константами; реестр засевается прямыми INSERT (Debezium не запущен),
id 9101+ и version = время в мс, поэтому повторный прогон перекрывает прошлые строки.
"""

from __future__ import annotations

import glob
import json
import os
import re
import shutil
import socket
import subprocess
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from .chclient import ch, ch_rows

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parents[2]
STEPS_SH = ROOT / "platform" / "etl" / "steps.sh"
JOBS_DIR = ROOT / "platform" / "spark"
DQ_DIR = ROOT / "platform" / "dq"
HELPER = Path(__file__).resolve().parent / "spark_sql_helper.py"
BACKFILL_ROOT = ROOT / "tests" / "fixtures" / "backfill"
BACKFILL_SNAPSHOT = "updated_date=2026-11-02"
BACKFILL_FILTER = "topics.id:T10001|T10002"
LOG_DIR = Path(os.environ.get("SPARK_IT_LOG_DIR", "/tmp/scipulse-spark-it"))

PAPER_TOPICS = ["raw.papers.openalex", "raw.papers.arxiv", "raw.papers.inspire"]
CODE_TOPICS = ["raw.code.github", "raw.code.zenodo"]
HARVEST_DELTA = {"raw.papers.openalex": 3, "raw.papers.arxiv": 2, "raw.papers.inspire": 3,
                 "raw.code.github": 3, "raw.code.zenodo": 3}
NEEDED_JARS = ["iceberg-spark-runtime-3.5_2.12-*.jar", "spark-sql-kafka-0-10_2.12-*.jar",
               "spark-token-provider-kafka-0-10_2.12-*.jar", "kafka-clients-*.jar", "commons-pool2-*.jar",
               "spark-avro_2.12-*.jar", "hadoop-aws-*.jar", "aws-java-sdk-bundle-*.jar", "postgresql-*.jar",
               "clickhouse-jdbc-*-all.jar"]
ROWS_OUT = re.compile(r"^rows_out=(\d+)$")

# Засев реестра (id 9101+). xrootd - НЕактивный проект: его репозиторий не должен давать R1.
PROJECTS = [
    (9101, "root", "ROOT", ["ROOT", "C++"], ["hep-ex"], "active"),
    (9102, "rucio", "Rucio", ["Rucio"], ["cs.DC"], "active"),
    (9103, "awkward-array", "Awkward Array", ["awkward"], ["hep-ex"], "active"),
    (9104, "xrootd", "XRootD", ["XRootD"], ["cs.DC"], "archived"),
]
REPOS = [(9111, 9101, "root-project/root"), (9112, 9102, "rucio/rucio"), (9113, 9103, "scikit-hep/awkward"),
         (9114, 9104, "xrootd/xrootd")]
INSTITUTIONS = [(9121, "CERN"), (9122, "Princeton")]
PROJECT_INSTS = [(9101, 9121), (9102, 9121), (9103, 9122), (9104, 9121)]
# R2: записи Zenodo в фикстурах либо без repo_full_name (13900001), либо без doi/arxiv-связей, поэтому R2 на
# фикстурах сработать не может; одна запись software_records засевается в silver напрямую.
R2_RECORD_DOI = "10.5281/zenodo.99900001"
R2_PAPER_DOI = "10.1088/1742-6596/2438/1/012010"
R2_REPO = "xrootd/xrootd"
# Более новая строка silver для W1001 из снапшота бэкфилла (updated_at снапшота 2026-11-10).
NEWER_KEY = "10.1016/j.nima.2026.01.001"
NEWER_TITLE = "IT newer silver title"


def _port_open(port: int) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=2):
            return True
    except OSError:
        return False


def _spark_python() -> str | None:
    cand = os.environ.get("SPARK_IT_PYTHON")
    return cand if cand and os.path.exists(cand) else None


def _spark_home(py: str) -> str | None:
    try:
        out = subprocess.run([py, "-c", "import os, pyspark; print(os.path.dirname(pyspark.__file__))"],
                             capture_output=True, text=True, timeout=60)
    except OSError:
        return None
    return out.stdout.strip() if out.returncode == 0 else None


def _skip_reason() -> str | None:
    down = [p for p in (5432, 8081, 8123, 9094, 9100) if not _port_open(p)]
    if down:
        return f"стенд недоступен: порты {down} закрыты"
    if shutil.which("go") is None or shutil.which("docker") is None or shutil.which("java") is None:
        return "нужны go, docker и java на хосте"
    py = _spark_python()
    if py is None:
        return "задайте SPARK_IT_PYTHON (python с pyspark 3.5.3)"
    home = _spark_home(py)
    if not home:
        return f"в {py} нет pyspark"
    missing = [j for j in NEEDED_JARS if not glob.glob(os.path.join(home, "jars", j))]
    if missing:
        return f"в {home}/jars нет jar: {missing}"
    return None


if os.environ.get("INTEGRATION") == "1":
    _reason = _skip_reason()
    if _reason:
        pytestmark = [pytestmark, pytest.mark.skip(reason=_reason)]


# --------------------------------------------------------------------------------------------- запуск шагов


class StepResult:
    def __init__(self, name, rc, stdout, stderr):
        self.name, self.rc, self.stdout, self.stderr = name, rc, stdout, stderr
        self.lines = [ln for ln in stdout.splitlines() if ln.strip()]
        m = ROWS_OUT.match(self.lines[-1]) if self.lines else None
        self.rows_out = int(m.group(1)) if m else None

    def tail(self, n=12) -> str:
        err = [ln for ln in self.stderr.splitlines()
               if re.search(r"error|exception|traceback|refus|caused by", ln, re.I) and " INFO " not in ln]
        return f"[{self.name} rc={self.rc}] stdout: {self.lines[-6:]} | stderr: {err[-n:]}"


def _env(stand, **over) -> dict:
    env = dict(os.environ)
    env.update(stand["env"])
    env.update({k: str(v) for k, v in over.items()})
    return env


def run_step(stand, step: str, *args: str, timeout: int = 900, **env_over) -> StepResult:
    """bash steps.sh <step> args; проверяет контракт (9): последняя строка stdout rows_out=<int>, и если
    джоба сама печатала rows_out, итоговая строка равна её последней такой строке."""
    t0 = time.time()
    p = subprocess.run(["bash", str(STEPS_SH), step, *args], env=_env(stand, **env_over), cwd=ROOT,
                       capture_output=True, text=True, timeout=timeout)
    res = StepResult(step, p.returncode, p.stdout, p.stderr)
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    (LOG_DIR / f"{int(t0)}_{step}.log").write_text(
        f"$ steps.sh {step} {' '.join(args)}\nrc={p.returncode} {time.time() - t0:.0f}s\n--- stdout\n{p.stdout}"
        f"\n--- stderr\n{p.stderr}")
    assert res.rows_out is not None, f"последняя строка stdout не rows_out=<int>: {res.tail()}"
    job_lines = [ln for ln in res.lines[:-1] if ROWS_OUT.match(ln)]
    if job_lines:
        assert job_lines[-1] == res.lines[-1], f"rows_out шага != rows_out джобы: {res.tail()}"
    return res


def lake(stand, *sql: str) -> list[list[dict]]:
    """SQL над lake через spark-submit (те же get_spark и jar, что у джоб)."""
    env = _env(stand)
    p = subprocess.run([f"{stand['spark_home']}/bin/spark-submit", "--master", "local[2]", "--conf",
                        "spark.driver.memory=1g", str(HELPER), json.dumps(list(sql))],
                       env=env, cwd=ROOT, capture_output=True, text=True, timeout=600)
    if p.returncode != 0:
        err = [ln for ln in p.stderr.splitlines() if "error" in ln.lower() or "Exception" in ln][-5:]
        raise RuntimeError(f"spark_sql_helper rc={p.returncode}: {err}")
    return [json.loads(ln[len("SQLRESULT "):]) for ln in p.stdout.splitlines() if ln.startswith("SQLRESULT ")]


# --------------------------------------------------------------------------------------------- Kafka-оракул


def _kafka_offsets(topic: str) -> dict[int, int]:
    from .test_harvester_integration import offsets
    return offsets(topic)


def _kafka_records(topic: str) -> list[dict]:
    from .test_harvester_integration import consume
    return consume(topic, {}, _kafka_offsets(topic))


def _opt(v):
    if isinstance(v, dict) and len(v) == 1:
        return next(iter(v.values()))
    return v


def _norm_doi(d):
    if not d:
        return None
    d = re.sub(r"^(https?://(dx\.)?doi\.org/|doi:)", "", d.strip().lower())
    return d or None


def expected_paper_components() -> int:
    """Число статей silver по ТЗ §6.5: записи склеиваются, если у них общий doi или arxiv_id (транзитивно);
    DOI 10.48550/arXiv.X - это arXiv-идентификатор X; версия vN у arXiv отбрасывается."""
    parent: dict = {}

    def find(x):
        while parent.setdefault(x, x) != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    def union(a, b):
        parent[find(a)] = find(b)

    for topic in PAPER_TOPICS:
        for r in _kafka_records(topic):
            v = r["value"]
            doi = _norm_doi(_opt(v.get("doi")))
            arx = _opt(v.get("arxiv_id"))
            if doi and doi.startswith("10.48550/arxiv."):
                arx, doi = arx or doi[len("10.48550/arxiv."):], None
            arx = re.sub(r"v\d+$", "", arx.strip()) if arx and arx.strip() else None
            ids = [i for i in (("doi", doi), ("arxiv", arx)) if i[1]]
            node = ("rec", v["source"], _opt(v["source_id"]))
            find(node)
            for i in ids:
                union(node, i)
    return len({find(n) for n in list(parent) if n[0] == "rec"})


def _ts_date(v) -> str:
    v = _opt(v)
    if isinstance(v, (int, float)):
        return datetime.fromtimestamp(v / 1000, tz=timezone.utc).strftime("%Y-%m-%d")
    return str(v)[:10]


def expected_code() -> dict:
    gh = _kafka_records("raw.code.github")
    repos = {(r["value"]["repo_full_name"].lower(), _ts_date(r["value"]["snapshot_at"]))
             for r in gh if "snapshot_at" in r["value"]}
    releases = {(r["value"]["repo_full_name"].lower(), r["value"]["tag"]) for r in gh if "tag" in r["value"]}
    software = {r["value"]["record_doi"] for r in _kafka_records("raw.code.zenodo")}
    return {"repos": repos, "releases": releases, "software": software}


# --------------------------------------------------------------------------------------------- реестр


def _now_version() -> int:
    time.sleep(0.002)
    return int(time.time() * 1000)


def _arr(xs) -> str:
    return "[" + ",".join("'" + x.replace("'", "\\'") + "'" for x in xs) + "]"


def seed_registry(deleted: bool = False) -> None:
    v, d = _now_version(), int(deleted)
    ch("INSERT INTO registry_projects (id, slug, name, description, keywords, topics, priority, status, version, "
       "is_deleted) VALUES " + ",".join(
           f"({i}, '{s}', '{n}', NULL, {_arr(k)}, {_arr(t)}, 1, '{st}', {v}, {d})"
           for i, s, n, k, t, st in PROJECTS))
    ch("INSERT INTO registry_repos (id, project_id, github_full_name, is_primary, version, is_deleted) VALUES "
       + ",".join(f"({i}, {p}, '{g}', 1, {v}, {d})" for i, p, g in REPOS))
    ch("INSERT INTO registry_institutions (id, ror_id, name, country, version, is_deleted) VALUES "
       + ",".join(f"({i}, NULL, '{n}', NULL, {v}, {d})" for i, n in INSTITUTIONS))
    ch("INSERT INTO registry_project_institutions (project_id, institution_id, version, is_deleted) VALUES "
       + ",".join(f"({p}, {i}, {v}, {d})" for p, i in PROJECT_INSTS))


def foreign_registry_rows() -> int:
    """Строки реестра, засеянные не этим модулем (мешают проверке «пустой реестр»)."""
    return int(ch("SELECT (SELECT count() FROM v_projects_current WHERE id NOT BETWEEN 9100 AND 9199) + "
                  "(SELECT count() FROM v_repos_current WHERE id NOT BETWEEN 9100 AND 9199)").strip())


# --------------------------------------------------------------------------------------------- фикстура модуля


@pytest.fixture(scope="module")
def stand(tmp_path_factory):
    py = _spark_python()
    home = _spark_home(py)
    venv_bin = os.path.dirname(py)
    hv = tmp_path_factory.mktemp("harvester") / "harvester"
    b = subprocess.run(["go", "build", "-o", str(hv), "./cmd/harvester"], cwd=ROOT / "services" / "harvester-go",
                       env=dict(os.environ, GOWORK="off"), capture_output=True, text=True, timeout=600)
    assert b.returncode == 0, b.stderr[-1500:]
    env = {
        "SPARK_HOME": home, "PATH": f"{venv_bin}:{os.environ.get('PATH', '')}",
        "PYSPARK_PYTHON": py, "PYSPARK_DRIVER_PYTHON": py, "TZ": "UTC",
        "SCIPULSE_JOBS_DIR": str(JOBS_DIR), "SCIPULSE_DQ_DIR": str(DQ_DIR), "PYTHONPATH": str(JOBS_DIR),
        "POSTGRES_HOST": "127.0.0.1", "POSTGRES_PORT": "5432",
        "MINIO_ENDPOINT": "http://127.0.0.1:9100", "KAFKA_BOOTSTRAP": "127.0.0.1:9094",
        "SCHEMA_REGISTRY_URL": "http://127.0.0.1:8081", "CLICKHOUSE_HOST": "127.0.0.1",
        "CLICKHOUSE_HTTP_PORT": "8123", "CLICKHOUSE_SPARK_USER": "spark_writer",
        "CLICKHOUSE_SPARK_PASSWORD": os.environ.get("CLICKHOUSE_SPARK_PASSWORD", "spark_writer_dev_pass"),
        # В контейнере Airflow reference смонтирован в /opt/spark/reference (значение по умолчанию джобы).
        "TOPICS_MAP_PATH": str(ROOT / "reference" / "topics_map.csv"),
        # harvester (как в docker-compose x-airflow-common)
        "HARVESTER_BIN": str(hv), "HARVESTER_MODE": "--offline",
        "HARVESTER_DB_DSN": "postgres://harvester_app:harvester_dev_pass@127.0.0.1:5432/harvester?sslmode=disable",
        "KAFKA_BROKERS": "127.0.0.1:9094", "HARVESTER_CACHE_DIR": str(ROOT / "data" / "cache"),
        "HARVESTER_METRICS_ADDR": "127.0.0.1:0",
        "BACKFILL_ROOT": str(BACKFILL_ROOT),
        "NO_PROXY": "127.0.0.1,localhost", "no_proxy": "127.0.0.1,localhost",
    }
    st = {"env": env, "spark_home": home, "facts": {}}
    if os.environ.get("IT_RESET_LAKE") == "1":
        _reset_lake(st)
    seed_registry()
    return st


def _reset_lake(st) -> None:
    tables = []
    for ns in ("bronze", "silver", "ops"):
        try:
            res = lake(st, f"SHOW TABLES IN lake.{ns}")[0]
        except RuntimeError:
            continue
        tables += [f"lake.{ns}.{r['tableName']}" for r in res]
    checkpoint = os.environ.get("BRONZE_CHECKPOINT", "s3a://warehouse/_checkpoints/bronze")
    lake(st, *[f"DROP TABLE IF EXISTS {t} PURGE" for t in tables], f"RMPATH {checkpoint}")


# --------------------------------------------------------------------------------------------- 0. harvest


def test_00_harvest_offline_to_kafka(stand):
    topics = list(HARVEST_DELTA)
    before = {t: sum(_kafka_offsets(t).values()) for t in topics}
    until = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
    res = run_step(stand, "harvest", "--until", until, "--sources", "openalex,arxiv,inspire,github,zenodo",
                   "--lock-wait", "60s", timeout=300)
    assert res.rc == 0, res.tail()
    after = {t: sum(_kafka_offsets(t).values()) for t in topics}
    assert {t: after[t] - before[t] for t in topics} == HARVEST_DELTA
    # rows_out of harvest = valid records (raw.*), not the ones that went to dlq.*
    assert res.rows_out == sum(n for t, n in HARVEST_DELTA.items() if t.startswith("raw.")), res.tail()


# --------------------------------------------------------------------------------------------- 1. bronze


def _bronze_counts(stand) -> dict:
    rows = lake(stand, "SELECT topic, count(*) AS n, count(DISTINCT partition, offset) AS d "
                       "FROM lake.bronze.raw_events GROUP BY topic")[0]
    return {r["topic"]: (r["n"], r["d"]) for r in rows}


def test_01_bronze_ingest_matches_kafka_and_is_idempotent(stand):
    before_rows = sum(n for n, _ in _bronze_counts(stand).values())
    res = run_step(stand, "bronze_ingest", "--trigger", "availableNow")
    assert res.rc == 0, res.tail()
    kafka = {t: sum(_kafka_offsets(t).values()) for t in PAPER_TOPICS + CODE_TOPICS}
    got = _bronze_counts(stand)
    assert {t: got.get(t, (0, 0))[0] for t in kafka} == kafka, "bronze != конец топиков Kafka"
    assert all(n == d for n, d in got.values()), f"дубли (partition, offset) в bronze: {got}"
    # rows_out of bronze_ingest = the rows read from Kafka in this run (new rows in bronze)
    assert res.rows_out == sum(n for n, _ in got.values()) - before_rows > 0, (res.rows_out, got, before_rows)

    res2 = run_step(stand, "bronze_ingest", "--trigger", "availableNow")
    assert res2.rc == 0, res2.tail()
    assert res2.rows_out == 0, f"повторный availableNow прочитал строки: {res2.lines}"
    assert _bronze_counts(stand) == got, "повторный availableNow задвоил bronze"


# --------------------------------------------------------------------------------------------- 2. silver


SILVER_SQL = [
    # строки бэкфилла (только openalex W100x) и засеянные тестом строки исключаются из сверки с Kafka
    "SELECT count(*) AS n, count(DISTINCT paper_key) AS k FROM lake.silver.papers "
    "WHERE NOT (map_keys(source_ids) = array('openalex') AND source_ids['openalex'] RLIKE '^W100[0-9]$')",
    "SELECT repo_full_name, CAST(snapshot_date AS string) AS d, project_slug FROM lake.silver.repos",
    "SELECT repo_full_name, tag FROM lake.silver.releases",
    f"SELECT record_doi FROM lake.silver.software_records WHERE record_doi != '{R2_RECORD_DOI}'",
    "SELECT count(*) AS n FROM lake.silver.code_events",
]


def _silver_state(stand):
    papers, repos, releases, software, events = lake(stand, *SILVER_SQL)
    return {
        "papers": (papers[0]["n"], papers[0]["k"]),
        "repos": {(r["repo_full_name"], r["d"]) for r in repos}, "repos_rows": len(repos),
        "repo_slugs": {r["repo_full_name"]: r["project_slug"] for r in repos},
        "releases": {(r["repo_full_name"], r["tag"]) for r in releases}, "releases_rows": len(releases),
        "software": {r["record_doi"] for r in software}, "software_rows": len(software),
        "events": events[0]["n"],
    }


def test_02_bronze_to_silver_counts_and_merge_idempotency(stand):
    res = run_step(stand, "bronze_to_silver")
    assert res.rc == 0, res.tail()
    assert not [ln for ln in res.lines if ln.startswith("skip: unrouted")], res.lines
    assert "avro_skipped=0" in res.stdout or res.rows_out == 0, res.lines

    exp_papers = expected_paper_components()
    exp = expected_code()
    s1 = _silver_state(stand)
    assert s1["papers"] == (exp_papers, exp_papers), f"silver.papers (строк, ключей) != {exp_papers}"
    # два типа записей raw.code.github (TopicRecordNameStrategy) разошлись по своим таблицам
    assert s1["repos"] == exp["repos"] and s1["repos_rows"] == len(exp["repos"]), s1
    assert s1["releases"] == exp["releases"] and s1["releases_rows"] == len(exp["releases"]), s1
    assert s1["software"] == exp["software"] and s1["software_rows"] == len(exp["software"]), s1
    assert s1["events"] == 0, "raw.code.events пуст, code_events должен быть пуст"
    # project_slug репозитория берётся из реестра ClickHouse (засеян до шага)
    assert s1["repo_slugs"].get("scikit-hep/awkward") == "awkward-array", s1["repo_slugs"]
    stand["facts"]["silver"] = s1

    res2 = run_step(stand, "bronze_to_silver")
    assert res2.rc == 0, res2.tail()
    assert res2.rows_out == 0, f"повтор без новых снапшотов bronze должен дать rows_out=0: {res2.lines}"
    assert _silver_state(stand) == s1


def test_02b_silver_reprocess_same_batch_is_idempotent(stand):
    """reset_watermark + bronze_to_silver: тот же батч (с дублями внутри) ещё раз через MERGE - строк не больше."""
    s1 = stand["facts"].get("silver") or _silver_state(stand)
    p = subprocess.run([f"{stand['spark_home']}/bin/spark-submit", "--master", "local[2]",
                        str(JOBS_DIR / "reset_watermark.py")], env=_env(stand), cwd=ROOT, capture_output=True,
                       text=True, timeout=600)
    assert p.returncode == 0, p.stderr[-800:]
    res = run_step(stand, "bronze_to_silver")
    assert res.rc == 0, res.tail()
    bronze_total = sum(n for n, _ in _bronze_counts(stand).values())
    assert res.rows_out == bronze_total, f"rows_out={res.rows_out}, bronze raw.* строк {bronze_total}"
    assert _silver_state(stand) == s1


# --------------------------------------------------------------------------------------------- 3. links


LINKS_SQL = [
    "SELECT paper_key, repo_full_name, rule, confidence, evidence, CAST(linked_at AS string) AS linked_at "
    "FROM lake.silver.paper_repo_links ORDER BY paper_key, repo_full_name, rule",
    "SELECT paper_key, repo_full_name, rule, confidence, evidence, review_status, "
    "CAST(linked_at AS string) AS linked_at FROM lake.silver.paper_repo_links_review "
    "ORDER BY paper_key, repo_full_name, rule",
    "SELECT paper_key, repo_links, project_slugs FROM lake.silver.papers ORDER BY paper_key",
]


def _seed_r2_software(stand) -> None:
    lake(stand,
         f"DELETE FROM lake.silver.software_records WHERE record_doi = '{R2_RECORD_DOI}'",
         "INSERT INTO lake.silver.software_records VALUES "
         f"('{R2_RECORD_DOI}', '10.5281/zenodo.99900000', '5.0', 'XRootD it record', "
         "TIMESTAMP '2024-06-05 00:00:00', "
         f"array(named_struct('relation', 'isSupplementTo', 'scheme', 'doi', 'identifier', '{R2_PAPER_DOI}')), "
         f"'{R2_REPO}')")


def test_03_enrich_projects_and_link_entities_rules(stand):
    _seed_r2_software(stand)
    res = run_step(stand, "enrich_projects")
    assert res.rc == 0, res.tail()
    assert res.rows_out > 0, f"enrich_projects не сообщил число обработанных статей: {res.lines}"
    res = run_step(stand, "link_entities")
    assert res.rc == 0, res.tail()
    links, review, papers = lake(stand, *LINKS_SQL)
    assert res.rows_out == len(links) + len(review), (res.lines, len(links), len(review))

    got = {(r["paper_key"], r["repo_full_name"], r["rule"]) for r in links}
    got_review = {(r["paper_key"], r["repo_full_name"], r["rule"]) for r in review}
    # R1: github-ссылки фикстур на репозитории активных проектов реестра; xrootd - проект archived.
    assert ("10.1016/j.cpc.2024.109001", "root-project/root", "R1") in got, got
    assert ("10.1051/epjconf/202429501001", "rucio/rucio", "R1") in got, got
    assert not [k for k in got | got_review if k[1] == "xrootd/xrootd" and k[2] != "R2"], "R1/R3 по неактивному проекту"
    assert any(k[1] == "scikit-hep/awkward" and k[2] == "R1" for k in got), f"нет R1 на awkward: {got}"
    # R2: засеянная запись Zenodo isSupplementTo doi статьи.
    assert (R2_PAPER_DOI, R2_REPO, "R2") in got, got
    # R3 (0.5 < 0.7) - только в _review, статус pending: ROOT+CERN, Rucio+CERN, Awkward Array+Princeton.
    assert ("10.1016/j.cpc.2024.109001", "root-project/root", "R3") in got_review, got_review
    assert ("10.1051/epjconf/202429501001", "rucio/rucio", "R3") in got_review, got_review
    assert ("10.5281/zenodo.4341376", "scikit-hep/awkward", "R3") in got_review, got_review
    assert all(r["confidence"] >= 0.7 for r in links) and all(r["confidence"] < 0.7 for r in review)
    assert {r["review_status"] for r in review} <= {"pending", "accepted", "rejected"}
    assert {r["rule"] for r in links} == {"R1", "R2"} and {r["rule"] for r in review} == {"R3"}
    # enrich_projects: repo_links/project_slugs статьи ROOT
    by_key = {r["paper_key"]: r for r in papers}
    assert "root-project/root" in (by_key["10.1016/j.cpc.2024.109001"]["repo_links"] or []), by_key
    assert "root" in (by_key["10.1016/j.cpc.2024.109001"]["project_slugs"] or []), by_key
    stand["facts"]["links"] = (links, review, papers)


def test_03b_link_entities_rerun_changes_nothing(stand):
    before = stand["facts"].get("links") or tuple(lake(stand, *LINKS_SQL))
    res = run_step(stand, "enrich_projects")
    assert res.rc == 0, res.tail()
    res = run_step(stand, "link_entities")
    assert res.rc == 0, res.tail()
    assert "deleted=0" in res.stdout, res.lines
    assert tuple(lake(stand, *LINKS_SQL)) == tuple(before), "повторный прогон изменил связи/обогащение"


def test_03c_empty_registry_with_existing_links_exits_1(stand):
    if foreign_registry_rows():
        pytest.skip("в реестре есть чужие строки: «пустой реестр» не получить без удаления чужих данных")
    before = lake(stand, *LINKS_SQL[:2])
    seed_registry(deleted=True)
    try:
        assert int(ch("SELECT count() FROM v_projects_current").strip()) == 0
        res = run_step(stand, "link_entities")
        assert res.rc == 1, f"ожидался код 1 при пустом реестре и существующих R1/R3: {res.tail()}"
        assert res.rows_out == 0
        assert lake(stand, *LINKS_SQL[:2]) == before, "связи изменились при отказе"
    finally:
        seed_registry(deleted=False)


# --------------------------------------------------------------------------------------------- 4. dq_silver


def _dq_args(tag: str) -> list[str]:
    rid = f"it-{tag}-{int(time.time() * 1000)}"
    return ["--run-id", rid, "--dag-run-id", f"it-{tag}"]


def test_04_dq_silver_clean_data_passes(stand):
    res = run_step(stand, "dq_silver", *_dq_args("clean"))
    assert res.rc == 0, res.tail() + " | failed: " + str([ln for ln in res.lines if "FAIL" in ln.upper()][:10])


def test_04b_dq_silver_corrupt_link_fails(stand):
    bad = ("it:corrupt", "Not A Repo", "R9")
    lake(stand, "INSERT INTO lake.silver.paper_repo_links VALUES "
                f"('{bad[0]}', '{bad[1]}', '{bad[2]}', 1.5, 'it', current_timestamp())")
    try:
        args = _dq_args("corrupt")
        res = run_step(stand, "dq_silver", *args)
        assert res.rc == 1, f"испорченная строка должна дать код 1: {res.tail()}"
        failed = ch_rows(f"SELECT suite, expectation FROM ops_dq_results WHERE run_id = '{args[1]}' AND success = 0")
        assert any(r["suite"] == "silver_links" for r in failed), failed
    finally:
        lake(stand, f"DELETE FROM lake.silver.paper_repo_links WHERE paper_key = '{bad[0]}'")
    res = run_step(stand, "dq_silver", *_dq_args("clean2"))
    assert res.rc == 0, res.tail()


# --------------------------------------------------------------------------------------------- 5. gold


TRENDS_SUM = ("SELECT count() AS n, sum(papers) AS s_papers, sum(papers_with_code) AS s_pwc, "
              "groupBitXor(cityHash64(month, topic_l1, topic_l2, papers, avg_citations, papers_with_code)) AS h "
              "FROM dm_research_trends")
IMPACT_SUM = ("SELECT count() AS n, groupUniqArray(project_slug) AS slugs, sum(linked_papers) AS s_lp, "
              "groupBitXor(cityHash64(project_slug, month, linked_papers, cited_total, releases, activity_events, "
              "top_institutions)) AS h FROM dm_hep_software_impact")


def test_05_gold_trends_and_impact_idempotent(stand):
    papers_n, linked_n = (r[0] for r in lake(
        stand,
        "SELECT count(*) AS n FROM lake.silver.papers WHERE published_at IS NOT NULL",
        "SELECT count(DISTINCT paper_key) AS n FROM lake.silver.paper_repo_links WHERE confidence >= 0.7"))
    res = run_step(stand, "gold_trends")
    assert res.rc == 0, res.tail()
    t1 = ch_rows(TRENDS_SUM)[0]
    assert int(t1["n"]) == res.rows_out > 0, (t1, res.lines)
    assert int(t1["s_papers"]) == papers_n["n"], (t1, papers_n)
    assert int(t1["s_pwc"]) == linked_n["n"], (t1, linked_n)

    res = run_step(stand, "gold_impact")
    assert res.rc == 0, res.tail()
    i1 = ch_rows(IMPACT_SUM)[0]
    assert int(i1["n"]) == res.rows_out > 0, (i1, res.lines)
    assert set(i1["slugs"]) <= {p[1] for p in PROJECTS if p[5] == "active"}, i1

    for step in ("gold_trends", "gold_impact"):
        r = run_step(stand, step)
        assert r.rc == 0, r.tail()
    assert ch_rows(TRENDS_SUM)[0] == t1, "повтор gold_trends изменил витрину"
    assert ch_rows(IMPACT_SUM)[0] == i1, "повтор gold_impact изменил витрину"
    assert int(ch("SELECT count() FROM dm_research_trends_stage").strip()) == 0
    assert int(ch("SELECT count() FROM dm_hep_software_impact_stage").strip()) == 0


def test_05b_dq_gold(stand):
    res = run_step(stand, "dq_gold", *_dq_args("gold"))
    assert res.rc == 0, res.tail()


# --------------------------------------------------------------------------------------------- 6. reconcile


def _reconcile_out(res):
    m = re.search(r"mismatches=(\d+)", res.stdout)
    bad = [ln.strip() for ln in res.lines if re.match(r"^\s+(loss|duplicate) topic=", ln)]
    return (int(m.group(1)) if m else None), bad


def _closed_hour_with_data(stand):
    rows = lake(stand,
                "SELECT date_format(date_trunc('hour', kafka_ts), 'yyyy-MM-dd HH:mm:ss') AS h, count(*) AS n "
                "FROM lake.bronze.raw_events WHERE topic LIKE 'raw.papers.%' GROUP BY 1 ORDER BY 1",
                "SELECT date_format(max(kafka_ts), 'yyyy-MM-dd HH:mm:ss') AS m FROM lake.bronze.raw_events "
                "WHERE topic LIKE 'raw.papers.%'")
    max_ts = datetime.strptime(rows[1][0]["m"], "%Y-%m-%d %H:%M:%S")
    closed = [datetime.strptime(r["h"], "%Y-%m-%d %H:%M:%S") for r in rows[0]]
    closed = [h for h in closed if h + timedelta(hours=1, minutes=15) <= max_ts]
    return (closed[-1] if closed else None), max_ts


def test_06_reconcile_ok_loss_repair(stand):
    # Kafka-engine ClickHouse должен дочитать raw.papers.* (харвест этого прогона)
    want = sum(sum(_kafka_offsets(t).values()) for t in PAPER_TOPICS)
    for _ in range(30):
        if int(ch("SELECT countMerge(events) FROM live_papers_1m").strip()) >= want:
            break
        time.sleep(2)
    hour, max_ts = _closed_hour_with_data(stand)
    if hour is None:
        pytest.skip(f"нет закрытого часа с данными: час закрыт, если newest kafka_ts ({max_ts}) >= конец часа + 15 "
                    "мин; повторите прогон позже (сообщения прошлых прогонов станут закрытым часом)")
    win = f"{hour.isoformat()}+00:00..{(hour + timedelta(hours=1)).isoformat()}+00:00"
    res = run_step(stand, "reconcile", "--window", win)
    assert res.rc == 0, res.tail()
    mism, bad = _reconcile_out(res)
    assert res.rows_out > 0 and mism == 0, (res.lines, bad)

    hs = hour.strftime("%Y-%m-%d %H:%M:%S")
    first = ch(f"SELECT min(minute) FROM live_papers_1m WHERE minute >= toDateTime('{hs}', 'UTC') "
               f"AND minute < toDateTime('{hs}', 'UTC') + INTERVAL 1 HOUR").strip()
    ch(f"ALTER TABLE live_papers_1m DELETE WHERE minute >= toDateTime('{first}', 'UTC') "
       f"AND minute < toDateTime('{first}', 'UTC') + INTERVAL 5 MINUTE", settings={"mutations_sync": "2"})
    res = run_step(stand, "reconcile", "--window", win)
    assert res.rc == 0, res.tail()
    mism, bad = _reconcile_out(res)
    assert mism and all(b.startswith("loss") for b in bad), res.lines
    rows = ch_rows("SELECT status FROM ops_reconciliation FINAL WHERE run_id = '"
                   + re.search(r"run_id=(\S+)", res.stdout).group(1) + "'")
    assert "loss" in {r["status"] for r in rows}, rows

    res = run_step(stand, "reconcile", "--repair", "--hour", hour.strftime("%Y-%m-%d %H:00"))
    assert res.rc == 0, res.tail()
    res = run_step(stand, "reconcile", "--window", win)
    assert res.rc == 0, res.tail()
    mism, bad = _reconcile_out(res)
    assert mism == 0, (res.lines, bad)


# --------------------------------------------------------------------------------------------- 7. maintenance


def test_07_maintenance_keeps_tags_and_data(stand):
    tag = "it_keep"
    snaps = lake(stand, "SELECT snapshot_id FROM lake.silver.papers.snapshots ORDER BY committed_at DESC")[0]
    lake(stand, f"ALTER TABLE lake.silver.papers DROP TAG IF EXISTS {tag}",
         f"ALTER TABLE lake.silver.papers CREATE TAG {tag} AS OF VERSION {snaps[-1]['snapshot_id']}")
    count_sql = "SELECT count(*) AS n, sum(hash(paper_key, title, cited_by_count)) AS h FROM lake.silver.papers"
    data0 = lake(stand, count_sql)[0]
    n_snaps0 = len(snaps)
    for step in ("maintenance_rewrite", "maintenance_expire", "maintenance_orphans"):
        res = run_step(stand, step, timeout=1200)
        assert res.rc == 0, res.tail()
        per_table = [ln for ln in res.lines if ln.startswith("maintenance ")]
        assert any("lake.silver.papers" in ln for ln in per_table), res.lines
    refs, snaps2, data1 = lake(
        stand, "SELECT name, type, snapshot_id FROM lake.silver.papers.refs",
        "SELECT snapshot_id FROM lake.silver.papers.snapshots", count_sql)
    tagged = [r for r in refs if r["name"] == tag]
    assert tagged and tagged[0]["type"] == "TAG", refs
    assert tagged[0]["snapshot_id"] in {s["snapshot_id"] for s in snaps2}, "снапшот тега удалён"
    assert data1 == data0, "maintenance изменил данные"
    # retain_last=20 и older_than=7 дней: все снапшоты моложе 7 дней, поэтому expire ничего не удаляет
    assert len(snaps2) >= min(n_snaps0, 20), (n_snaps0, len(snaps2))


# --------------------------------------------------------------------------------------------- 8. backfill


def _checksum(stand) -> str:
    res = run_step(stand, "backfill_openalex", "--checksum-only", SNAPSHOT_PATH=BACKFILL_SNAPSHOT,
                   FILTER=BACKFILL_FILTER)
    assert res.rc == 0, res.tail()
    m = re.search(r"^checksum=(\S+)$", res.stdout, re.M)
    assert m, res.lines
    return m.group(1)


def test_08_backfill_openalex_idempotent_and_keeps_newer(stand):
    lake(stand,
         f"DELETE FROM lake.silver.papers WHERE paper_key IN ('{NEWER_KEY}', '10.5555/hep.2025.9')",
         "INSERT INTO lake.silver.papers SELECT "
         f"'{NEWER_KEY}', '{NEWER_KEY}', NULL, array('openalex'), map('openalex', 'W1001'), '{NEWER_TITLE}', "
         "NULL, NULL, NULL, array(named_struct('name', 'A. Newer', 'orcid', CAST(NULL AS string), "
         "'affiliations', array('CERN'))), array('https://openalex.org/T10001'), 'Other', 'General', "
         "TIMESTAMP '2026-10-15 00:00:00', TIMESTAMP '2026-12-01 00:00:00', 7, "
         "CAST(array() AS array<struct<url:string,kind:string>>), TIMESTAMP '2026-12-01 00:00:00', "
         "CAST(array() AS array<string>), CAST(array() AS array<string>)")
    env = {"SNAPSHOT_PATH": BACKFILL_SNAPSHOT, "FILTER": BACKFILL_FILTER}
    r1 = run_step(stand, "backfill_openalex", **env)
    assert r1.rc == 0, r1.tail()
    assert r1.rows_out >= 1, r1.lines  # W1009 удалён перед прогоном, значит записан заново
    c1 = _checksum(stand)
    r2 = run_step(stand, "backfill_openalex", **env)
    assert r2.rc == 0, r2.tail()
    assert r2.rows_out == 0, f"повторный бэкфилл записал строки: {r2.lines}"
    assert _checksum(stand) == c1
    row = lake(stand, f"SELECT title, CAST(updated_at AS string) AS u FROM lake.silver.papers "
                      f"WHERE paper_key = '{NEWER_KEY}'")[0]
    assert row and row[0]["title"] == NEWER_TITLE and row[0]["u"].startswith("2026-12-01"), row
