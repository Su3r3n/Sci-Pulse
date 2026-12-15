"""Spark job: Enrich lake.silver.papers with project_slugs and repo_links from ClickHouse registry."""

import os

from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType

from common import ch_jdbc_props, ch_jdbc_url, ensure_tables, get_spark
from project_match import match_projects as match_projects_py
from repo_names import GH_REPO_PATTERN, normalize_repo

# M4: generic JDBC не мапит Array(String) из ClickHouse (java.sql.Types.ARRAY).
# Подзапрос сворачивает массивы в строку с разделителем char(31), а разбор в массивы
# делает Spark (split + filter пустых элементов).
PROJECTS_QUERY = """(
  SELECT id, slug,
         arrayStringConcat(keywords, char(31)) AS keywords_s,
         arrayStringConcat(topics, char(31))   AS topics_s
  FROM v_projects_current
  WHERE status = 'active'
) AS projects_q"""

SEP = "\x1f"  # то же значение, что char(31) в запросе


def _split_lower(col_name: str):
    """Строка с разделителем -> массив непустых строк в нижнем регистре."""
    parts = F.split(F.coalesce(F.col(col_name), F.lit("")), SEP)
    return F.transform(
        F.filter(parts, lambda x: x != ""),
        lambda x: F.lower(x),
    )


def load_projects(spark, jdbc_url: str, props: dict):
    return spark.read.jdbc(jdbc_url, PROJECTS_QUERY, properties=props).select(
        "id",
        "slug",
        _split_lower("keywords_s").alias("keywords"),
        _split_lower("topics_s").alias("topics"),
    )


def main() -> None:
    spark = get_spark("scipulse-enrich-projects")
    # UDF выполняются на executor-ах: модули repo_names и project_match должны быть доступны там.
    here = os.path.dirname(os.path.abspath(__file__))
    spark.sparkContext.addPyFile(os.path.join(here, "repo_names.py"))
    spark.sparkContext.addPyFile(os.path.join(here, "project_match.py"))
    ensure_tables(spark)

    jdbc_url = ch_jdbc_url()
    props = ch_jdbc_props()

    projects = [
        {
            "id": r["id"],
            "slug": r["slug"],
            "keywords": list(r["keywords"] or []),
            "topics": list(r["topics"] or []),
        }
        for r in load_projects(spark, jdbc_url, props).collect()
    ]
    repos_df = spark.read.jdbc(jdbc_url, "v_repos_current", properties=props)

    repo_to_slug = {}
    proj_id_to_slug = {p["id"]: p["slug"] for p in projects}
    for r in repos_df.collect():
        slug = proj_id_to_slug.get(r["project_id"])
        if slug and r["github_full_name"]:
            repo_to_slug[r["github_full_name"].lower()] = (r["github_full_name"], slug)

    if not projects and not repo_to_slug:
        print("No active projects or repos in ClickHouse registry; skipping enrichment.")
        spark.stop()
        return

    @F.udf(ArrayType(StringType()))
    def match_repos(links, comments, abstract):
        found = set()

        def add_from(text):
            for m in GH_REPO_PATTERN.findall(text or ""):
                entry = repo_to_slug.get(normalize_repo(m).lower())
                if entry:
                    found.add(entry[0])

        for lnk in links or []:
            url = (lnk["url"] or "") if isinstance(lnk, dict) else (getattr(lnk, "url", "") or "")
            add_from(url)
        add_from(comments)
        add_from(abstract)
        return sorted(found)

    @F.udf(ArrayType(StringType()))
    def match_projects(title, abstract, matched_repos):
        repo_slugs = [repo_to_slug[r.lower()][1] for r in (matched_repos or []) if r.lower() in repo_to_slug]
        return match_projects_py(title, abstract, repo_slugs, projects)

    papers = spark.table("lake.silver.papers")
    # Результат - функция от (статья, реестр), поэтому значения ЗАМЕНЯЮТСЯ, а не дописываются:
    # повторный запуск после правки реестра или правил убирает устаревшие привязки.
    enriched = (
        papers.withColumn(
            "new_repos", match_repos(F.col("links"), F.col("comments"), F.col("abstract"))
        )
        .withColumn("new_slugs", match_projects(F.col("title"), F.col("abstract"), F.col("new_repos")))
        .select(
            "paper_key",
            F.col("new_repos").alias("repo_links"),
            F.col("new_slugs").alias("project_slugs"),
        )
    )

    # cache: the same rows are counted for rows_out and then used by MERGE, without a second pass over the UDFs
    enriched = enriched.cache()
    rows_out = enriched.count()
    enriched.createOrReplaceTempView("enriched_updates")
    spark.sql(
        """
        MERGE INTO lake.silver.papers AS t
        USING enriched_updates AS s
        ON t.paper_key = s.paper_key
        WHEN MATCHED THEN UPDATE SET
          t.repo_links    = s.repo_links,
          t.project_slugs = s.project_slugs
        """
    )

    print("Project enrichment completed.")
    print(f"rows_out={rows_out}")
    spark.stop()


if __name__ == "__main__":
    main()
