"""Read-only check of the lake after the demo slice: prints row counts and a sample.

Every output line starts with 'VERIFY' so it is easy to filter from Spark's log noise.
"""

from common import get_spark


def show(spark, title: str, sql: str, limit: int = 20) -> None:
    try:
        rows = spark.sql(sql).limit(limit).collect()
    except Exception as exc:  # table may not exist yet
        print(f"VERIFY {title}: ERROR {type(exc).__name__}: {str(exc)[:200]}")
        return
    print(f"VERIFY {title}: {len(rows)} row(s)")
    for r in rows:
        print("VERIFY   ", r.asDict())


def main() -> None:
    spark = get_spark("scipulse-verify-lake")
    spark.sparkContext.setLogLevel("ERROR")
    show(spark, "bronze.raw_events by topic", "SELECT topic, count(*) AS n FROM lake.bronze.raw_events GROUP BY topic ORDER BY topic")
    show(spark, "silver.papers count", "SELECT count(*) AS n, count(DISTINCT paper_key) AS distinct_keys FROM lake.silver.papers")
    show(spark, "silver.papers sample", "SELECT paper_key, sources, project_slugs, repo_links, left(comments, 70) AS comments, journal_ref FROM lake.silver.papers ORDER BY paper_key")
    show(spark, "ops.job_watermarks", "SELECT job, source_table, snapshot_id FROM lake.ops.job_watermarks")
    spark.stop()


if __name__ == "__main__":
    main()
