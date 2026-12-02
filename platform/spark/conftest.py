"""One shared local SparkSession for all Spark unit tests.

Several test modules need Spark; building a session per module breaks when a later module needs
the Iceberg catalog (a stopped PySpark context leaves a stale JVM session without it).
The Iceberg jar comes from ICEBERG_JAR or /opt/spark/jars (inside the spark image); without it the
session is plain Spark and tests that need Iceberg are skipped.
"""

import glob
import os
from pathlib import Path

import pytest

ICEBERG_JAR = os.environ.get("ICEBERG_JAR") or next(iter(glob.glob("/opt/spark/jars/iceberg-spark-runtime*.jar")), None)
HAS_ICEBERG = bool(ICEBERG_JAR and Path(ICEBERG_JAR).exists())


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.master("local[2]").appName("scipulse-spark-tests")
        .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
    )
    if HAS_ICEBERG:
        builder = (
            builder.config("spark.jars", ICEBERG_JAR)
            .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.lake.type", "hadoop")
            .config("spark.sql.catalog.lake.warehouse", str(tmp_path_factory.mktemp("warehouse")))
        )
    session = builder.getOrCreate()
    yield session
    session.stop()
