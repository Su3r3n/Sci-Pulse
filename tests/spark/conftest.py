"""Spark session for the tester's Spark tests (Волна 2 / S3).

One SparkSession per process (HANDOFF §4): if a session is already active (for example, created by
platform/spark/conftest.py when both directories run in one pytest process), it is reused and never
stopped here. Otherwise one is built with the same configuration as platform/spark/conftest.py.
platform/spark and platform/dq are put on sys.path for the modules under test.
"""

import glob
import os
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
for sub in ("platform/spark", "platform/dq"):
    path = str(REPO_ROOT / sub)
    if path not in sys.path:
        sys.path.insert(0, path)

ICEBERG_JAR = os.environ.get("ICEBERG_JAR") or next(iter(glob.glob("/opt/spark/jars/iceberg-spark-runtime*.jar")), None)
HAS_ICEBERG = bool(ICEBERG_JAR and Path(ICEBERG_JAR).exists())
# S4 / P5 (docs/plans/wave2-s4-spec-part1.md, раздел 2): spark-avro для from_avro/to_avro.
SPARK_AVRO_JAR = os.environ.get("SPARK_AVRO_JAR") or next(iter(glob.glob("/opt/spark/jars/spark-avro*.jar")), None)
HAS_AVRO = bool(SPARK_AVRO_JAR and Path(SPARK_AVRO_JAR).exists())
JARS = ",".join(j for j, ok in ((ICEBERG_JAR, HAS_ICEBERG), (SPARK_AVRO_JAR, HAS_AVRO)) if ok)


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    pytest.importorskip("pyspark")
    if not HAS_ICEBERG:
        pytest.skip("Iceberg jar not found (set ICEBERG_JAR)")
    from pyspark.sql import SparkSession

    active = SparkSession.getActiveSession()
    if active is not None:
        yield active
        return
    session = (
        SparkSession.builder.master("local[2]").appName("scipulse-tester-spark")
        .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars", JARS)
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lake.type", "hadoop")
        .config("spark.sql.catalog.lake.warehouse", str(tmp_path_factory.mktemp("warehouse")))
        .getOrCreate()
    )
    yield session
    session.stop()
