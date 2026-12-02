"""Regression: re-merging a paper into an existing silver row (MERGE ... WHEN MATCHED).

The first run into an empty table never exercised the MATCHED branch; `map_concat` on a source
that is already in `source_ids` failed with DUPLICATED_MAP_KEY. Needs the Iceberg runtime jar:
set ICEBERG_JAR (or run inside the spark image, where it is on the classpath); otherwise skipped.
"""

import glob
import os
import re
from datetime import datetime
from pathlib import Path

import pytest

pytest.importorskip("pyspark")
from pyspark.sql import SparkSession, functions as F  # noqa: E402

from paper_merge import dedup_batch  # noqa: E402

HERE = Path(__file__).parent
JAR = os.environ.get("ICEBERG_JAR") or next(iter(glob.glob("/opt/spark/jars/iceberg-spark-runtime*.jar")), None)

pytestmark = pytest.mark.skipif(not JAR or not Path(JAR).exists(), reason="Iceberg runtime jar not available")

SCHEMA = (
    "paper_key string, source string, source_id string, doi_clean string, arxiv_clean string, title string, "
    "abstract string, comments string, journal_ref string, "
    "authors array<struct<name:string,orcid:string,affiliations:array<string>>>, topics array<string>, "
    "topic_l1 string, topic_l2 string, published_at timestamp, updated_at timestamp, cited_by_count int, "
    "links array<struct<url:string,kind:string>>, ingested_at timestamp"
)
KEY = "10.1016/x"


def _row(source, sid, updated, title, **kw):
    return (
        KEY, source, sid, KEY, "2403.00001", title, None, kw.get("comments"), kw.get("jref"),
        [("A", kw.get("orcid"), [])], ["hep"], "Physics", "HEP", datetime(2024, 3, 15), updated,
        kw.get("cites"), [("https://e/" + source, "landing")], datetime(2026, 12, 2),
    )


@pytest.fixture()
def spark(tmp_path):
    # getOrCreate() would silently reuse a session built by another test module without the Iceberg catalog
    active = SparkSession.getActiveSession()
    if active is not None:
        active.stop()
    builder = (
        SparkSession.builder.master("local[2]").appName("silver-merge-test")
        .config("spark.jars", JAR).config("spark.ui.enabled", "false")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lake.type", "hadoop")
        .config("spark.sql.catalog.lake.warehouse", str(tmp_path / "wh"))
        .config("spark.sql.session.timeZone", "UTC")
    )
    s = builder.getOrCreate()
    yield s
    s.stop()


def _merge(spark, rows):
    upd = (
        dedup_batch(spark.createDataFrame(rows, SCHEMA))
        .withColumn("project_slugs", F.array().cast("array<string>"))
        .withColumn("repo_links", F.array().cast("array<string>"))
    )
    upd.createOrReplaceTempView("paper_updates")
    code = (HERE / "bronze_to_silver.py").read_text()
    spark.sql(re.search(r'spark\.sql\(\s*"""(\s*MERGE INTO.*?)"""', code, re.S).group(1))


def test_second_merge_unions_sources_and_keeps_arxiv_fields(spark):
    common = (HERE / "common.py").read_text()
    ddl = re.search(r"CREATE TABLE IF NOT EXISTS lake\.silver\.papers \(.*?PARTITIONED BY \(months\(published_at\)\)", common, re.S).group(0)
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
    spark.sql(ddl)

    _merge(spark, [_row("openalex", "W1", datetime(2026, 1, 1), "OA", orcid="0000-1", cites=7)])
    _merge(spark, [
        _row("openalex", "W1", datetime(2026, 1, 1), "OA", orcid="0000-1", cites=7),
        _row("arxiv", "2403.00001", datetime(2026, 2, 1), "AX", comments="code: github.com/root-project/root", jref="CPC"),
    ])

    rows = spark.sql("SELECT sources, source_ids, comments, journal_ref, cited_by_count FROM lake.silver.papers").collect()
    assert len(rows) == 1
    r = rows[0]
    assert set(r["sources"]) == {"openalex", "arxiv"}
    assert dict(r["source_ids"]) == {"openalex": "W1", "arxiv": "2403.00001"}
    assert r["comments"] == "code: github.com/root-project/root" and r["journal_ref"] == "CPC"
    assert r["cited_by_count"] == 7
