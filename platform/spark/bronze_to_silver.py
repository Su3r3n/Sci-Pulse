"""Incremental Spark job: Iceberg lake.bronze.raw_events -> lake.silver.{papers,repos,releases,code_events,software_records}."""

import os
from pathlib import Path
from pyspark.sql import Window, functions as F
from avro_router import AvroSkipRatioExceeded, decode_records, sr_resolver
from code_silver import merge_code_events, merge_releases, merge_repos, merge_software
from paper_merge import attach_silver_keys, dedup_batch, resolve_paper_keys
from common import (
    ch_query_rows,
    ensure_tables,
    get_latest_snapshot_id,
    get_spark,
    get_watermark,
    set_watermark,
)

# S6-B: one task must not hold a large share of the batch. Bronze files are combined into ~128 MB splits, and after
# Avro decoding plus cache() a 100k-row batch in 2 partitions overflowed the 2g driver (local[*]) heap.
ROWS_PER_PARTITION = int(os.getenv("BRONZE_TO_SILVER_ROWS_PER_PARTITION", "5000"))


def batch_partitions(batch_rows: int, parallelism: int, rows_per_partition: int = ROWS_PER_PARTITION) -> int:
    """Number of partitions for a bronze batch: at least `parallelism`, about `rows_per_partition` rows each."""
    per = max(1, rows_per_partition)
    return max(1, parallelism, -(-batch_rows // per))


ROUTES = {
    "org.scipulse.v1.Paper": ("papers", None),
    "org.scipulse.v1.RepoSnapshot": ("repos", "raw.code.github"),
    "org.scipulse.v1.Release": ("releases", "raw.code.github"),
    "org.scipulse.v1.CodeEvent": ("code_events", "raw.code.events"),
    "org.scipulse.v1.SoftwareRecord": ("software_records", "raw.code.zenodo"),
}


def _route(topic: str, record: str):
    """Таблица назначения для (топик, имя записи) или None."""
    table, want_topic = ROUTES.get(record, (None, None))
    if table is None:
        return None
    if table == "papers":
        return table if topic.startswith("raw.papers.") else None
    return table if topic == want_topic else None


def prepare_paper_updates(spark, paper_df):
    """Нормализация пакета paper.v1 -> одна строка на paper_key (готово к MERGE в lake.silver.papers)."""
    decoded = paper_df
    # Normalize DOI and arXiv ID (§6.5)
    norm = (
        decoded.withColumn(
            "doi_clean",
            F.lower(
                F.regexp_replace(
                    F.trim(F.col("doi")),
                    r"^(https?://(dx\.)?doi\.org/|doi:)",
                    "",
                )
            ),
        )
        .withColumn("doi_clean", F.when(F.col("doi_clean") == "", None).otherwise(F.col("doi_clean")))
        .withColumn(
            "arxiv_from_doi",
            F.when(
                F.col("doi_clean").startswith("10.48550/arxiv."),
                F.regexp_replace(F.col("doi_clean"), r"^10\.48550/arxiv\.", ""),
            ),
        )
        # m9 (§6.5): DOI 10.48550/arXiv.* — это arXiv-идентификатор, а не DOI.
        # doi обнуляется, paper_key строится от arxiv_id.
        .withColumn(
            "doi_clean",
            F.when(F.col("arxiv_from_doi").isNotNull(), None).otherwise(F.col("doi_clean")),
        )
        .withColumn(
            "arxiv_clean",
            F.regexp_replace(
                F.trim(F.coalesce(F.col("arxiv_id"), F.col("arxiv_from_doi"))),
                r"v\d+$",
                "",
            ),
        )
        .withColumn(
            "arxiv_clean",
            F.when(F.col("arxiv_clean") == "", None).otherwise(F.col("arxiv_clean")),
        )
        .withColumn(
            "paper_key",
            F.coalesce(
                F.col("doi_clean"),
                F.col("arxiv_clean"),
                F.concat(F.col("source"), F.lit(":"), F.col("source_id")),
            ),
        )
    )

    # Map topics -> topic_l1, topic_l2 using reference/topics_map.csv
    topics_csv = os.getenv("TOPICS_MAP_PATH", "/opt/spark/reference/topics_map.csv")
    if Path(topics_csv).exists():
        tmap = spark.read.option("header", "true").csv(topics_csv)
        exploded = norm.select(
            "paper_key", F.posexplode_outer("topics").alias("t_pos", "raw_topic")
        )
        joined = (
            exploded.join(F.broadcast(tmap), on="raw_topic", how="left")
            .filter(F.col("topic_l1").isNotNull())
        )
        w_topic = Window.partitionBy("paper_key").orderBy(F.col("t_pos").asc())
        mapped_topics = (
            joined.withColumn("rn", F.row_number().over(w_topic))
            .filter(F.col("rn") == 1)
            .select("paper_key", "topic_l1", "topic_l2")
        )
        norm = norm.join(mapped_topics, on="paper_key", how="left")
    else:
        norm = norm.withColumn("topic_l1", F.lit(None).cast("string")).withColumn(
            "topic_l2", F.lit(None).cast("string")
        )

    norm = norm.withColumn("topic_l1", F.coalesce(F.col("topic_l1"), F.lit("Other"))).withColumn(
        "topic_l2", F.coalesce(F.col("topic_l2"), F.lit("General"))
    )

    # Records of one paper from several sources are merged (sources union, authors with ORCID,
    # comments/journal_ref from arXiv, max cited_by_count), not reduced to a single winner (§6.5).
    # Ключ: свой -> ключ уже существующей строки silver (по paper_key, doi, arxiv_id) -> MERGE без OR.
    silver_keys = spark.table("lake.silver.papers").select("paper_key", "doi", "arxiv_id")
    norm = attach_silver_keys(resolve_paper_keys(norm), silver_keys)
    updates = (
        dedup_batch(norm, resolve_keys=False)
        .withColumn("project_slugs", F.array().cast("array<string>"))
        .withColumn("repo_links", F.array().cast("array<string>"))
    )
    return updates


def merge_papers(spark, paper_df) -> int:
    rows = paper_df.count()
    updates = prepare_paper_updates(spark, paper_df)
    updates.createOrReplaceTempView("paper_updates")

    spark.sql(
        """
        MERGE INTO lake.silver.papers AS t
        USING paper_updates AS s
        ON t.paper_key = s.paper_key
        WHEN MATCHED THEN UPDATE SET
          t.doi            = coalesce(s.doi, t.doi),
          t.arxiv_id       = coalesce(s.arxiv_id, t.arxiv_id),
          t.sources        = array_distinct(concat(t.sources, s.sources)),
          -- ключи, которые уже есть в новой карте, вытесняются новыми (иначе DUPLICATED_MAP_KEY)
          t.source_ids     = map_concat(
                               map_filter(coalesce(t.source_ids, cast(map() AS map<string, string>)),
                                          (k, v) -> NOT array_contains(map_keys(s.source_ids), k)),
                               s.source_ids),
          t.title          = CASE WHEN s.updated_at >= t.updated_at THEN s.title ELSE t.title END,
          t.abstract       = CASE WHEN s.updated_at >= t.updated_at THEN coalesce(s.abstract, t.abstract) ELSE t.abstract END,
          t.comments       = coalesce(s.comments, t.comments),
          t.journal_ref    = coalesce(s.journal_ref, t.journal_ref),
          t.authors        = CASE WHEN s.updated_at >= t.updated_at AND size(s.authors) > 0 THEN s.authors ELSE t.authors END,
          t.topics         = array_distinct(concat(coalesce(t.topics, array()), coalesce(s.topics, array()))),
          t.topic_l1       = CASE WHEN t.topic_l1 = 'Other' AND s.topic_l1 != 'Other' THEN s.topic_l1 ELSE t.topic_l1 END,
          t.topic_l2       = CASE WHEN t.topic_l2 = 'General' AND s.topic_l2 != 'General' THEN s.topic_l2 ELSE t.topic_l2 END,
          t.updated_at     = greatest(t.updated_at, s.updated_at),
          t.cited_by_count = greatest(coalesce(t.cited_by_count, 0), coalesce(s.cited_by_count, 0)),
          t.links          = CASE WHEN size(s.links) > 0 THEN s.links ELSE t.links END,
          t.ingested_at    = greatest(t.ingested_at, s.ingested_at)
        WHEN NOT MATCHED THEN INSERT *
        """
    )

    return rows


def _max_skip_ratio() -> float:
    raw = os.getenv("SILVER_AVRO_MAX_SKIP_RATIO", "0.05")
    try:
        ratio = float(raw)
    except ValueError:
        raise ValueError(f"SILVER_AVRO_MAX_SKIP_RATIO must be a number, got {raw!r}")
    if not 0 <= ratio <= 1:
        raise ValueError(f"SILVER_AVRO_MAX_SKIP_RATIO must be within [0, 1], got {raw!r}")
    return ratio


def process_batch(spark, bronze_df, resolver, repo_slugs) -> dict:
    """Разбирает батч bronze по schema id, раскладывает по таблицам silver. Возвращает {таблица: строк}."""
    raw = bronze_df.filter(
        (F.col("topic").startswith("raw.papers.") | F.col("topic").startswith("raw.code."))
        & (F.length(F.col("value")) > 5)
    )
    stats = {}
    decoded = decode_records(raw, resolver, stats)
    total, skipped = stats["total"], stats["skipped"]
    print(f"avro_skipped={skipped} total={total}")
    # Проверка до любого MERGE (и до сдвига watermark в main): джоба падает с кодом != 0.
    max_ratio = _max_skip_ratio()
    if total > 0 and skipped / total > max_ratio:
        raise AvroSkipRatioExceeded(
            f"avro skip ratio {skipped / total:.4f} > {max_ratio} (avro_skipped={skipped} total={total}; "
            f"bad_magic={stats['bad_magic']} too_short={stats['too_short']} undecodable={stats['undecodable']})"
        )

    per_table = {}
    for record, df in decoded.items():
        topics_by_table = {}
        for r in df.groupBy("topic").count().collect():
            table = _route(r["topic"], record)
            if table is None:
                print(f"skip: unrouted topic={r['topic']} record={record} rows={r['count']}")
            else:
                topics_by_table.setdefault(table, []).append(r["topic"])
        for table, topics in topics_by_table.items():
            part = df.filter(F.col("topic").isin(topics))
            per_table[table] = part if table not in per_table else per_table[table].unionByName(
                part, allowMissingColumns=True
            )

    result = {}
    if "papers" in per_table:
        result["papers"] = merge_papers(spark, per_table["papers"])
    if "repos" in per_table:
        result["repos"] = merge_repos(spark, per_table["repos"], repo_slugs)
    if "releases" in per_table:
        result["releases"] = merge_releases(spark, per_table["releases"])
    if "code_events" in per_table:
        result["code_events"] = merge_code_events(spark, per_table["code_events"])
    if "software_records" in per_table:
        result["software_records"] = merge_software(spark, per_table["software_records"])
    return result


def load_repo_slugs(spark):
    """DataFrame [repo_full_name, project_slug] из реестра ClickHouse (v_repos_current + v_projects_current)."""
    rows = ch_query_rows(
        "SELECT lower(r.github_full_name) AS repo_full_name, p.slug AS project_slug "
        "FROM v_repos_current AS r INNER JOIN v_projects_current AS p ON r.project_id = p.id "
        "WHERE p.status = 'active' AND r.github_full_name != ''"
    )
    return spark.createDataFrame(
        [(r["repo_full_name"], r["project_slug"]) for r in rows], "repo_full_name string, project_slug string"
    )


def main() -> None:
    spark = get_spark("scipulse-bronze-to-silver")
    ensure_tables(spark)

    latest_snap = get_latest_snapshot_id(spark, "lake.bronze.raw_events")
    if latest_snap is None:
        print("bronze.raw_events has no snapshots yet; nothing to process.")
        print("rows_out=0")
        spark.stop()
        return

    last_snap = get_watermark(spark, "bronze_to_silver", "lake.bronze.raw_events")
    if last_snap is not None and last_snap == latest_snap:
        print(f"Already at latest snapshot {latest_snap}; nothing to process.")
        print("rows_out=0")
        spark.stop()
        return

    reader = spark.read
    if last_snap is not None:
        reader = reader.option("start-snapshot-id", str(last_snap)).option(
            "end-snapshot-id", str(latest_snap)
        )
    else:
        reader = reader.option("snapshot-id", str(latest_snap))

    bronze_df = reader.table("lake.bronze.raw_events").filter(
        (F.col("topic").startswith("raw.papers.") | F.col("topic").startswith("raw.code."))
        & (F.length(F.col("value")) > 5)
    )

    batch_rows = bronze_df.count()
    if batch_rows == 0:
        set_watermark(spark, "bronze_to_silver", "lake.bronze.raw_events", latest_snap)
        print(f"No new paper or code events up to snapshot {latest_snap}.")
        print("rows_out=0")
        spark.stop()
        return

    bronze_df = bronze_df.repartition(batch_partitions(batch_rows, spark.sparkContext.defaultParallelism))
    resolver = sr_resolver(os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081"))
    # Ошибка резолвера или реестра роняет джобу (код 1): watermark не двигается.
    process_batch(spark, bronze_df, resolver, load_repo_slugs(spark))

    set_watermark(spark, "bronze_to_silver", "lake.bronze.raw_events", latest_snap)
    print(f"Merged paper and code updates up to snapshot {latest_snap}.")
    print(f"rows_out={batch_rows}")
    spark.stop()


if __name__ == "__main__":
    main()
