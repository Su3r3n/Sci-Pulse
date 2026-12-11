"""MERGE в silver-таблицы кода: repos, releases, code_events, software_records (P5).

Каждая функция дедупит батч (row_number по ключу), затем делает MERGE ... ON равенство ключей и
возвращает число строк источника. repo_full_name нормализуется как lower(trim()).
"""

import uuid

from pyspark.sql import DataFrame, SparkSession, Window, functions as F


def _norm_repo(df: DataFrame) -> DataFrame:
    return df.withColumn("repo_full_name", F.lower(F.trim(F.col("repo_full_name"))))


def _keyed(df: DataFrame, key: str) -> DataFrame:
    """Строки с пустым ключом не попадают в MERGE (NULL не совпадает по ON и плодит дубли)."""
    return df.filter(F.col(key).isNotNull())


def _latest(df: DataFrame, keys, *order_cols) -> DataFrame:
    w = Window.partitionBy(*keys).orderBy(*[F.col(c).desc() for c in order_cols])
    return df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")


def _merge(spark: SparkSession, src: DataFrame, columns, merge_sql) -> None:
    view = "code_src_" + uuid.uuid4().hex[:8]
    src.select(*columns).createOrReplaceTempView(view)
    try:
        spark.sql(merge_sql.format(src=view))
    finally:
        spark.catalog.dropTempView(view)


def merge_repos(spark: SparkSession, df: DataFrame, repo_slugs: DataFrame) -> int:
    rows = df.count()
    slugs = (
        _norm_repo(repo_slugs).groupBy("repo_full_name").agg(F.min("project_slug").alias("project_slug"))
    )
    src = (
        _keyed(_norm_repo(df), "repo_full_name")
        .withColumn("snapshot_date", F.to_date(F.col("snapshot_at")))
        .transform(lambda d: _latest(d, ["repo_full_name", "snapshot_date"], "snapshot_at", "offset"))
        .join(slugs, on="repo_full_name", how="left")
    )
    _merge(
        spark, src,
        ["repo_full_name", "project_slug", "stars", "forks", "open_issues", "archived", "pushed_at", "snapshot_date"],
        """
        MERGE INTO lake.silver.repos AS t
        USING {src} AS s
        ON t.repo_full_name = s.repo_full_name AND t.snapshot_date = s.snapshot_date
        WHEN MATCHED THEN UPDATE SET
          t.project_slug = coalesce(s.project_slug, t.project_slug),
          t.stars        = s.stars,
          t.forks        = s.forks,
          t.open_issues  = s.open_issues,
          t.archived     = s.archived,
          t.pushed_at    = s.pushed_at
        WHEN NOT MATCHED THEN INSERT *
        """,
    )
    return rows


def merge_releases(spark: SparkSession, df: DataFrame) -> int:
    rows = df.count()
    src = _latest(_keyed(_norm_repo(df), "repo_full_name"), ["repo_full_name", "tag"], "fetched_at", "offset")
    _merge(
        spark, src,
        ["repo_full_name", "tag", "name", "published_at", "prerelease", "fetched_at"],
        """
        MERGE INTO lake.silver.releases AS t
        USING {src} AS s
        ON t.repo_full_name = s.repo_full_name AND t.tag = s.tag
        WHEN MATCHED AND s.fetched_at >= t.fetched_at THEN UPDATE SET
          t.name         = s.name,
          t.published_at = s.published_at,
          t.prerelease   = s.prerelease,
          t.fetched_at   = s.fetched_at
        WHEN NOT MATCHED THEN INSERT *
        """,
    )
    return rows


def merge_code_events(spark: SparkSession, df: DataFrame) -> int:
    rows = df.count()
    src = _latest(_keyed(_norm_repo(df), "event_id"), ["event_id"], "replayed_at", "offset")
    _merge(
        spark, src,
        ["event_id", "type", "repo_full_name", "actor_login", "created_at", "replayed_at"],
        """
        MERGE INTO lake.silver.code_events AS t
        USING {src} AS s
        ON t.event_id = s.event_id
        WHEN NOT MATCHED THEN INSERT *
        """,
    )
    return rows


def merge_software(spark: SparkSession, df: DataFrame) -> int:
    rows = df.count()
    src = (
        df.withColumn("record_doi", F.lower(F.trim(F.col("record_doi"))))
        .withColumn("repo_full_name", F.lower(F.trim(F.col("repo_full_name"))))
        .transform(lambda d: _keyed(d, "record_doi"))
        .transform(lambda d: _latest(d, ["record_doi"], "kafka_ts", "offset"))
    )
    _merge(
        spark, src,
        ["record_doi", "concept_doi", "version", "title", "published_at", "related_identifiers", "repo_full_name"],
        """
        MERGE INTO lake.silver.software_records AS t
        USING {src} AS s
        ON t.record_doi = s.record_doi
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """,
    )
    return rows
