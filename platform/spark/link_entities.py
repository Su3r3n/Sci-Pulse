"""Spark job: связывание статей с репозиториями (S4-5, ADR-007) -> lake.silver.paper_repo_links(+_review).

  link_entities.py [--months all|YYYY-MM,...]

Результат для статей среза - функция от (статья, реестр, software), поэтому он ЗАМЕНЯЕТ прежний: один MERGE на
таблицу вставляет новые пары, обновляет confidence/evidence у существующих и удаляет пары, которых больше нет.
В _review удаляются только pending: решения accepted/rejected остаются.
"""

import argparse
import sys

from pyspark.sql import DataFrame, Window, functions as F

from common import ch_jdbc_props, ch_jdbc_url, ensure_tables, get_spark, parse_months
from link_rules import THRESHOLD, r1_links, r2_links, r3_links, split_by_threshold

KEY = ("paper_key", "repo_full_name", "rule")
LINK_COLS = ("paper_key", "repo_full_name", "rule", "confidence", "evidence")
T_LINKS = "lake.silver.paper_repo_links"
T_REVIEW = "lake.silver.paper_repo_links_review"

# M4: массивы из ClickHouse по JDBC не читаются; здесь их нет. UInt-идентификаторы приводятся к Int64.
_ACTIVE = "SELECT id, slug, name FROM v_projects_current WHERE status = 'active'"
PROJECTS_QUERY = f"""(
  SELECT toInt64(p.id) AS project_id, p.slug AS project_slug, p.name AS name, r.repo AS repo_full_name
  FROM ({_ACTIVE}) AS p
  INNER JOIN (
    SELECT project_id, argMin(github_full_name, (is_primary = 0, github_full_name)) AS repo
    FROM v_repos_current
    WHERE github_full_name != ''
    GROUP BY project_id
  ) AS r ON r.project_id = p.id
) AS projects_q"""
REPOS_QUERY = f"""(
  SELECT r.github_full_name AS repo_full_name, p.slug AS project_slug
  FROM v_repos_current AS r
  INNER JOIN ({_ACTIVE}) AS p ON p.id = r.project_id
  WHERE r.github_full_name != ''
) AS repos_q"""
INSTS_QUERY = f"""(
  SELECT toInt64(pi.project_id) AS project_id, i.name AS institution_name
  FROM v_project_institutions_current AS pi
  INNER JOIN v_institutions_current AS i ON i.id = pi.institution_id
  INNER JOIN ({_ACTIVE}) AS p ON p.id = pi.project_id
) AS insts_q"""


def compute_links(papers: DataFrame, software: DataFrame, repos: DataFrame, projects: DataFrame, insts: DataFrame):
    """(links_df, review_df) = split_by_threshold(R1 + R2 + R3, THRESHOLD)."""
    union = (
        r1_links(papers, repos)
        .unionByName(r2_links(papers, software))
        .unionByName(r3_links(papers, projects, insts))
    )
    return split_by_threshold(union, THRESHOLD)


def _dedup(new: DataFrame) -> DataFrame:
    w = Window.partitionBy(*KEY).orderBy(F.col("confidence").desc(), F.col("evidence").asc())
    return (
        new.select(*LINK_COLS)
        .filter(F.col("paper_key").isNotNull() & F.col("repo_full_name").isNotNull())
        .withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def _merge(spark, table: str, new: DataFrame, scope: DataFrame, review: bool) -> int:
    """Один MERGE: upsert новых строк + delete существующих строк среза без пары. Возвращает число удалённых."""
    new = _dedup(new).withColumn("_op", F.lit("upsert")).cache()
    existing = spark.table(table).join(scope, "paper_key", "left_semi")
    if review:
        existing = existing.filter(F.col("review_status") == "pending")
    gone = (
        existing.select(*LINK_COLS)
        .join(new.select(*KEY), list(KEY), "left_anti")
        .withColumn("_op", F.lit("delete"))
    )
    deleted = gone.count()
    source = new.unionByName(gone)
    view = "_link_src_review" if review else "_link_src_links"
    source.createOrReplaceTempView(view)
    insert_cols = ", ".join(LINK_COLS + ("linked_at",) + (("review_status",) if review else ()))
    insert_vals = ", ".join(
        [f"s.{c}" for c in LINK_COLS] + ["current_timestamp()"] + (["'pending'"] if review else [])
    )
    try:
        spark.sql(
            f"""
            MERGE INTO {table} AS t
            USING {view} AS s
            ON t.paper_key = s.paper_key AND t.repo_full_name = s.repo_full_name AND t.rule = s.rule
            WHEN MATCHED AND s._op = 'delete' THEN DELETE
            WHEN MATCHED AND s._op = 'upsert' AND NOT (t.confidence <=> s.confidence AND t.evidence <=> s.evidence)
              THEN UPDATE SET t.confidence = s.confidence, t.evidence = s.evidence
            WHEN NOT MATCHED AND s._op = 'upsert' THEN INSERT ({insert_cols}) VALUES ({insert_vals})
            """
        )
    finally:
        spark.catalog.dropTempView(view)
        new.unpersist()
    return deleted


def apply_links(spark, links_df: DataFrame, review_df: DataFrame, scope_keys_df: DataFrame) -> dict:
    """Заменяет связи статей среза. Возвращает {links: N, review: M, deleted: K} (N, M - строки нового результата)."""
    scope = scope_keys_df.select("paper_key").filter(F.col("paper_key").isNotNull()).distinct().cache()
    try:
        n_links = _dedup(links_df).count()
        n_review = _dedup(review_df).count()
        deleted = _merge(spark, T_LINKS, links_df, scope, review=False)
        deleted += _merge(spark, T_REVIEW, review_df, scope, review=True)
    finally:
        scope.unpersist()
    return {"links": n_links, "review": n_review, "deleted": deleted}


def count_auto_links(spark, scope_keys_df: DataFrame) -> int:
    """Число R1/R3 связей (links + review) статей среза: их порождает реестр, пустой реестр их стёр бы."""
    scope = scope_keys_df.select("paper_key").distinct()
    total = 0
    for table in (T_LINKS, T_REVIEW):
        total += spark.table(table).filter(F.col("rule").isin("R1", "R3")).join(scope, "paper_key").count()
    return total


def _read_registry(spark):
    url, props = ch_jdbc_url(), ch_jdbc_props()
    repos = spark.read.jdbc(url, REPOS_QUERY, properties=props)
    projects = spark.read.jdbc(url, PROJECTS_QUERY, properties=props)
    insts = spark.read.jdbc(url, INSTS_QUERY, properties=props)
    return repos, projects, insts


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Link papers to repositories (R1/R2/R3)")
    parser.add_argument("--months", default=None, type=parse_months, help="Comma-separated YYYY-MM months by published_at, or 'all'")
    args = parser.parse_args(argv)

    spark = get_spark("scipulse-link-entities")
    try:
        ensure_tables(spark)
        papers = spark.table("lake.silver.papers").select(
            "paper_key", "doi", "arxiv_id", "title", "abstract", "comments", "journal_ref", "links", "authors",
            "published_at",
        )
        if args.months is not None:
            months = args.months
            papers = papers.filter(F.date_format("published_at", "yyyy-MM").isin(months))
        software = spark.table("lake.silver.software_records")
        repos, projects, insts = _read_registry(spark)
        papers = papers.cache()
        if projects.limit(1).count() == 0 and repos.limit(1).count() == 0:
            existing = count_auto_links(spark, papers.select("paper_key"))
            if existing:
                print(
                    f"link_entities: error: empty registry, but {existing} R1/R3 link(s) exist in scope; "
                    "refusing to erase them (transient ClickHouse failure?)",
                    file=sys.stderr,
                )
                return 1
            print("warn: empty registry")
        links, review = compute_links(papers, software, repos, projects, insts)
        links, review = links.cache(), review.cache()
        res = apply_links(spark, links, review, papers.select("paper_key"))
        print(f"Merged links={res['links']} review={res['review']} deleted={res['deleted']}")
        print(f"rows_out={res['links'] + res['review']}")
    except Exception as exc:
        print(f"link_entities: error: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
