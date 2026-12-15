"""Spark job: silver.paper_repo_links + papers/releases/code_events -> ClickHouse dm_hep_software_impact (v1).

Связи статей с проектами берутся из lake.silver.paper_repo_links (confidence >= 0.7) через реестр репозиториев;
project_slugs и repo_links статьи не используются. Запись: stage + REPLACE PARTITION по месяцам результата,
DROP PARTITION по месяцам среза без строк.
"""

import argparse

from pyspark.sql import DataFrame, functions as F

from common import (
    MART_MIN_DATE,
    ch_http_exec,
    ch_insert_json,
    ch_jdbc_props,
    ch_jdbc_url,
    ch_replace_months,
    ensure_tables,
    get_spark,
    parse_months,
)
from link_entities import REPOS_QUERY
from link_rules import THRESHOLD, whole_word

TOP_N = 5


def _month(col):
    return F.to_date(F.date_trunc("month", col))


def build_impact(
    papers: DataFrame,
    links: DataFrame,
    repo_slugs: DataFrame,
    releases: DataFrame,
    events: DataFrame,
    insts_all: DataFrame,
) -> DataFrame:
    """Витрина dm_hep_software_impact без updated_at: по паре (project_slug, month)."""
    slugs = repo_slugs.select(
        F.lower(F.trim(F.col("repo_full_name"))).alias("repo"), F.col("project_slug")
    ).distinct()

    good = (
        links.filter(F.col("confidence") >= THRESHOLD)
        .select("paper_key", F.lower(F.trim(F.col("repo_full_name"))).alias("repo"))
        .join(slugs, "repo")
        .select("paper_key", "project_slug")
        .distinct()
    )
    pp = (
        # Месяц до 1970 не помещается в Date ClickHouse (common.MART_MIN_DATE).
        papers.filter(
            F.col("published_at").isNotNull() & (F.col("published_at") >= F.lit(MART_MIN_DATE).cast("timestamp"))
        )
        .select(
            "paper_key",
            _month(F.col("published_at")).alias("month"),
            F.coalesce(F.col("cited_by_count"), F.lit(0)).alias("cited"),
            F.col("authors"),
        )
        .join(good, "paper_key")
        .cache()
    )
    paper_part = pp.groupBy("project_slug", "month").agg(
        F.countDistinct("paper_key").cast("long").alias("linked_papers"),
        F.sum("cited").cast("long").alias("cited_total"),
    )
    rel_part = (
        releases.select(F.lower(F.trim(F.col("repo_full_name"))).alias("repo"), "published_at")
        .filter(F.col("published_at").isNotNull())
        .join(slugs, "repo")
        .groupBy("project_slug", _month(F.col("published_at")).alias("month"))
        .agg(F.count("*").cast("long").alias("releases"))
    )
    ev_part = (
        events.select(F.lower(F.trim(F.col("repo_full_name"))).alias("repo"), "created_at")
        .filter(F.col("created_at").isNotNull())
        .join(slugs, "repo")
        .groupBy("project_slug", _month(F.col("created_at")).alias("month"))
        .agg(F.count("*").cast("long").alias("activity_events"))
    )

    name_col = "name" if "name" in insts_all.columns else "institution_name"
    inst_names = insts_all.select(F.col(name_col).alias("inst")).filter(F.trim(F.col("inst")) != "").distinct()
    inst_hits = (
        pp.select("project_slug", "month", "paper_key", F.explode(F.flatten(F.transform("authors", lambda a: a["affiliations"]))).alias("aff"))
        .crossJoin(inst_names)
        .filter(whole_word(F.col("aff"), F.col("inst")))
        .groupBy("project_slug", "month", "inst")
        .agg(F.countDistinct("paper_key").alias("n"))
        .groupBy("project_slug", "month")
        .agg(F.sort_array(F.collect_list(F.struct((-F.col("n")).alias("neg"), F.col("inst").alias("inst")))).alias("ranked"))
        .select(
            "project_slug",
            "month",
            F.transform(F.slice(F.col("ranked"), 1, TOP_N), lambda x: x["inst"]).alias("top_institutions"),
        )
    )

    keys = (
        paper_part.select("project_slug", "month")
        .unionByName(rel_part.select("project_slug", "month"))
        .unionByName(ev_part.select("project_slug", "month"))
        .distinct()
    )
    zero = lambda c: F.coalesce(F.col(c), F.lit(0)).cast("long").alias(c)  # noqa: E731
    return (
        keys.join(paper_part, ["project_slug", "month"], "left")
        .join(rel_part, ["project_slug", "month"], "left")
        .join(ev_part, ["project_slug", "month"], "left")
        .join(inst_hits, ["project_slug", "month"], "left")
        .select(
            "project_slug",
            "month",
            zero("linked_papers"),
            zero("cited_total"),
            zero("releases"),
            zero("activity_events"),
            F.coalesce(F.col("top_institutions"), F.array().cast("array<string>")).alias("top_institutions"),
        )
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Build dm_hep_software_impact gold mart (v1)")
    parser.add_argument(
        "--months",
        default=None,
        type=parse_months,
        help="Comma-separated YYYY-MM months to recompute, or 'all'",
    )
    args = parser.parse_args()
    months = args.months

    spark = get_spark("scipulse-silver-to-gold-impact")
    ensure_tables(spark)

    def in_months(df, col):
        return df if months is None else df.filter(F.date_format(col, "yyyy-MM").isin(months))

    papers = in_months(spark.table("lake.silver.papers"), "published_at")
    releases = in_months(spark.table("lake.silver.releases"), "published_at")
    events = in_months(spark.table("lake.silver.code_events"), "created_at")
    links = spark.table("lake.silver.paper_repo_links").filter(F.col("confidence") >= THRESHOLD)
    repo_slugs = spark.read.jdbc(ch_jdbc_url(), REPOS_QUERY, properties=ch_jdbc_props())
    insts_all = spark.read.jdbc(
        ch_jdbc_url(), "(SELECT name FROM v_institutions_current) AS insts_all_q", properties=ch_jdbc_props()
    )

    agg = build_impact(papers, links, repo_slugs, releases, events, insts_all).withColumn(
        "updated_at", F.current_timestamp()
    )

    # dm_hep_software_impact has an Array column: Spark JDBC cannot write it (nor resolve the table
    # schema), so rows go through the ClickHouse HTTP interface as JSONEachRow. The mart is a small
    # project x month aggregate, so collecting it on the driver is fine.
    rows = [
        r.asDict()
        for r in agg.select(
            "project_slug",
            F.date_format("month", "yyyy-MM-dd").alias("month"),
            "linked_papers",
            "cited_total",
            "releases",
            "activity_events",
            "top_institutions",
            F.date_format("updated_at", "yyyy-MM-dd HH:mm:ss").alias("updated_at"),
        ).collect()
    ]
    result_months = sorted({r["month"][:7] for r in rows})
    has_input = any(df.limit(1).count() > 0 for df in (papers, releases, events))

    ch_http_exec("TRUNCATE TABLE IF EXISTS scipulse.dm_hep_software_impact_stage")
    written = ch_insert_json("dm_hep_software_impact_stage", rows)
    print(f"Inserted {written} row(s) into dm_hep_software_impact_stage")
    replaced, dropped = ch_replace_months("dm_hep_software_impact", "dm_hep_software_impact_stage", result_months, months, has_input=has_input)
    ch_http_exec("TRUNCATE TABLE IF EXISTS scipulse.dm_hep_software_impact_stage")
    print(f"Replaced {len(replaced)} partition(s) in dm_hep_software_impact: {replaced}; dropped: {dropped}")
    print(f"rows_out={written}")
    spark.stop()


if __name__ == "__main__":
    main()
