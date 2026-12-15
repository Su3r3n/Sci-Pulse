"""Порог пропущенных Avro-кадров SILVER_AVRO_MAX_SKIP_RATIO (по умолчанию 0.05) в process_batch.

Ниже порога батч проходит и печатает avro_skipped=<n> total=<m>; выше порога падает до MERGE
(silver пуст) и до сдвига watermark (set_watermark в main стоит после process_batch).
"""

import inspect
from datetime import datetime

import pytest

pytest.importorskip("pyspark")

from avro_wire import REPO, REPO_DDL, frames, raw_frames, repo  # noqa: E402
from conftest import HAS_AVRO, HAS_ICEBERG  # noqa: E402

pytestmark = [
    pytest.mark.skipif(not HAS_ICEBERG, reason="Iceberg runtime jar not available"),
    pytest.mark.skipif(not HAS_AVRO, reason="spark-avro jar not available (set SPARK_AVRO_JAR)"),
]

RESOLVER = {11: REPO}.__getitem__
TOPIC = "raw.code.github"
BAD = b"\x01\x00\x00\x00\x0b" + b"\x10ab"  # неверный magic, длина > 5


@pytest.fixture
def b2s(spark, monkeypatch, tmp_path):
    monkeypatch.setenv("TOPICS_MAP_PATH", str(tmp_path / "missing.csv"))
    monkeypatch.delenv("SILVER_AVRO_MAX_SKIP_RATIO", raising=False)
    import bronze_to_silver
    from common import ensure_tables

    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
    spark.sql("DROP TABLE IF EXISTS lake.silver.repos")
    ensure_tables(spark)
    return bronze_to_silver


def _slugs(spark):
    return spark.createDataFrame([], "repo_full_name string, project_slug string")


def _batch(spark, good, bad):
    rows = [repo(f"o/r{i}", i, datetime(2026, 12, 1, 6)) for i in range(good)]
    df = frames(spark, REPO, 11, REPO_DDL, rows, TOPIC)
    if bad:
        df = df.unionByName(raw_frames(spark, [BAD] * bad, TOPIC, first_offset=1000))
    return df


def _repos(spark):
    return spark.table("lake.silver.repos").count()


def test_below_threshold_passes_and_prints_counts(b2s, spark, capsys):
    result = b2s.process_batch(spark, _batch(spark, 39, 1), RESOLVER, _slugs(spark))  # 1/40 = 2.5%
    assert result == {"repos": 39}
    assert _repos(spark) == 39
    assert "avro_skipped=1 total=40" in capsys.readouterr().out


def test_clean_batch_prints_zero_skipped(b2s, spark, capsys):
    b2s.process_batch(spark, _batch(spark, 5, 0), RESOLVER, _slugs(spark))
    assert "avro_skipped=0 total=5" in capsys.readouterr().out


def test_above_threshold_fails_before_merge(b2s, spark, capsys):
    with pytest.raises(Exception) as exc:  # 3/20 = 15%
        b2s.process_batch(spark, _batch(spark, 17, 3), RESOLVER, _slugs(spark))
    msg = str(exc.value)
    assert "avro_skipped=3 total=20" in msg and "bad_magic=3" in msg, msg
    assert _repos(spark) == 0  # MERGE не выполнялся
    assert "avro_skipped=3 total=20" in capsys.readouterr().out


def test_env_threshold_is_respected(b2s, spark, monkeypatch):
    monkeypatch.setenv("SILVER_AVRO_MAX_SKIP_RATIO", "0.2")
    assert b2s.process_batch(spark, _batch(spark, 17, 3), RESOLVER, _slugs(spark)) == {"repos": 17}
    monkeypatch.setenv("SILVER_AVRO_MAX_SKIP_RATIO", "0")
    with pytest.raises(Exception):
        b2s.process_batch(spark, _batch(spark, 17, 3), RESOLVER, _slugs(spark))


def test_invalid_env_threshold_raises(b2s, spark, monkeypatch):
    monkeypatch.setenv("SILVER_AVRO_MAX_SKIP_RATIO", "abc")
    with pytest.raises(ValueError):
        b2s.process_batch(spark, _batch(spark, 1, 0), RESOLVER, _slugs(spark))


def test_empty_batch_does_not_divide_by_zero(b2s, spark, capsys):
    empty = _batch(spark, 1, 0).limit(0)
    assert b2s.process_batch(spark, empty, RESOLVER, _slugs(spark)) == {}
    assert "avro_skipped=0 total=0" in capsys.readouterr().out


def test_watermark_is_set_only_after_process_batch(b2s):
    src = inspect.getsource(b2s.main)
    assert src.index("process_batch(") < src.rindex("set_watermark(")
