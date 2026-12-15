"""Обслуживание Iceberg по контракту (docs/plans/wave2-s3-round3-spec.md, раздел 2; параметры §8.5).

    maintenance.py --action rewrite|expire|orphans [--tables …]
    по умолчанию — все таблицы lake.bronze и lake.silver;
    rewrite: target-file-size-bytes=134217728; expire: older_than=now-7d, retain_last=20;
    orphans: older_than=now-3d; теги снапшотов не трогаются; последняя строка stdout rows_out=<int>.

Допущения тестера: maintenance.main(argv) -> int (как reconcile.main), сессию берёт через get_spark,
импортированный в модуль (подменяется на локальную Iceberg-сессию из conftest), а обслуживание
вызывается процедурами Iceberg через spark.sql (CALL lake.system.…), поэтому параметры проверяются
по тексту вызовов. Сессия оборачивается прокси: он записывает SQL и не даёт джобе её остановить.
"""

import re
from datetime import datetime, timedelta, timezone

import pytest

pytest.importorskip("pyspark")

try:  # до реализации модуля нет: тесты падают по одному, не ломая сбор остальных
    import maintenance  # noqa: E402  (platform/spark на sys.path из conftest.py)
except ModuleNotFoundError:
    maintenance = None

ROWS_OUT = re.compile(r"^rows_out=[0-9]+$")


class RecordingSpark:
    def __init__(self, spark):
        self._spark = spark
        self.statements = []

    def sql(self, query, *args, **kwargs):
        self.statements.append(query)
        return self._spark.sql(query, *args, **kwargs)

    def stop(self):
        pass

    def __getattr__(self, name):
        return getattr(self._spark, name)


@pytest.fixture(autouse=True)
def _module_present():
    if maintenance is None:
        pytest.fail("platform/spark/maintenance.py is missing")


@pytest.fixture
def tables(spark):
    names = ["lake.bronze.mt_a", "lake.silver.mt_b", "lake.ops.mt_c"]
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bronze")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.ops")
    for name in names:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
        spark.sql(f"CREATE TABLE {name} (id int, v string) USING iceberg")
        for i in range(3):  # несколько мелких файлов и снапшотов
            spark.sql(f"INSERT INTO {name} VALUES ({i}, 'v{i}')")
    yield names
    for name in names:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.fixture
def rec(spark, monkeypatch):
    r = RecordingSpark(spark)
    monkeypatch.setattr(maintenance, "get_spark", lambda *a, **k: r)
    return r


def calls_for(rec, procedure):
    return [s for s in rec.statements if procedure in s]


def ts_in(statement):
    m = re.search(r"(\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2})", statement)
    assert m, f"no timestamp in {statement!r}"
    return datetime.fromisoformat(m.group(1).replace(" ", "T")).replace(tzinfo=timezone.utc)


def run_main(argv, capsys):
    rc = maintenance.main(argv)
    out = capsys.readouterr().out
    lines = [line for line in out.splitlines() if line.strip()]
    return rc, lines


def test_expire_params_and_tags_kept(spark, tables, rec, capsys):
    table = "lake.silver.mt_b"
    for i in range(25):
        spark.sql(f"INSERT INTO {table} VALUES ({100 + i}, 'x')")
    first = spark.sql(f"SELECT snapshot_id FROM {table}.snapshots ORDER BY committed_at").first()[0]
    spark.sql(f"ALTER TABLE {table} CREATE TAG keep_me AS OF VERSION {first}")

    rc, lines = run_main(["--action", "expire", "--tables", table], capsys)
    assert rc == 0
    assert lines and ROWS_OUT.match(lines[-1])

    expire = calls_for(rec, "expire_snapshots")
    assert len(expire) == 1 and table.split(".", 1)[1] in expire[0]
    assert re.search(r"retain_last\s*=>\s*20\b", expire[0]), expire[0]
    older = ts_in(expire[0])
    want = datetime.now(timezone.utc) - timedelta(days=7)
    assert abs((older - want).total_seconds()) < 3600, expire[0]

    refs = {r["name"]: r["snapshot_id"] for r in spark.sql(f"SELECT name, snapshot_id FROM {table}.refs").collect()}
    assert refs.get("keep_me") == first
    snaps = {r[0] for r in spark.sql(f"SELECT snapshot_id FROM {table}.snapshots").collect()}
    assert first in snaps
    assert spark.table(table).count() == 28


def test_rewrite_target_file_size(spark, tables, rec, capsys):
    rc, lines = run_main(["--action", "rewrite", "--tables", "lake.bronze.mt_a"], capsys)
    assert rc == 0
    assert lines and ROWS_OUT.match(lines[-1])
    rewrite = calls_for(rec, "rewrite_data_files")
    assert len(rewrite) == 1
    assert "target-file-size-bytes" in rewrite[0] and "134217728" in rewrite[0], rewrite[0]
    assert spark.table("lake.bronze.mt_a").count() == 3


def test_orphans_older_than_three_days(spark, tables, rec, capsys):
    rc, lines = run_main(["--action", "orphans", "--tables", "lake.bronze.mt_a"], capsys)
    assert rc == 0
    assert lines and ROWS_OUT.match(lines[-1])
    orphans = calls_for(rec, "remove_orphan_files")
    assert len(orphans) == 1
    want = datetime.now(timezone.utc) - timedelta(days=3)
    assert abs((ts_in(orphans[0]) - want).total_seconds()) < 3600, orphans[0]
    assert spark.table("lake.bronze.mt_a").count() == 3


def test_default_tables_are_bronze_and_silver(spark, tables, rec, capsys):
    rc, _ = run_main(["--action", "expire"], capsys)
    assert rc == 0
    expire = " ".join(calls_for(rec, "expire_snapshots"))
    assert "bronze.mt_a" in expire
    assert "silver.mt_b" in expire
    assert "ops.mt_c" not in expire


@pytest.mark.parametrize("action", ["rewrite", "expire", "orphans"])
def test_tags_are_never_dropped(spark, tables, rec, capsys, action):
    table = "lake.bronze.mt_a"
    snap = spark.sql(f"SELECT snapshot_id FROM {table}.snapshots ORDER BY committed_at").first()[0]
    spark.sql(f"ALTER TABLE {table} CREATE TAG t_{action} AS OF VERSION {snap}")
    rc, _ = run_main(["--action", action, "--tables", table], capsys)
    assert rc == 0
    assert not [s for s in rec.statements if re.search(r"\bDROP\s+TAG\b", s, re.I)]
    names = {r[0] for r in spark.sql(f"SELECT name FROM {table}.refs").collect()}
    assert f"t_{action}" in names


def test_unknown_action_fails(rec):
    try:
        rc = maintenance.main(["--action", "vacuum"])
    except SystemExit as exc:  # argparse
        rc = exc.code
    assert rc not in (0, None)
    assert not rec.statements
