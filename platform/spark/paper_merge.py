"""Collapse several records of one paper inside a batch into a single silver row (§6.5).

Several sources describe the same paper (the same normalised DOI or arXiv id gives the same
paper_key). They must be *merged*, not reduced to one winner:
  * sources / source_ids  - union over all records
  * title, abstract       - from the record with the latest updated_at
  * cited_by_count        - maximum over sources
  * authors               - from the record that carries ORCID (usually OpenAlex), else the latest
  * comments, journal_ref - from whichever record has them (arXiv), latest first
"""

from pyspark.sql import DataFrame, Window, functions as F


def _first_non_null(column: str, order_by: str = "updated_at"):
    """Value of `column` from the latest record where it is not null."""
    return F.max(
        F.when(F.col(column).isNotNull(), F.struct(F.col(order_by).alias("_o"), F.col(column).alias("_v")))
    )["_v"]


def resolve_paper_keys(norm: DataFrame) -> DataFrame:
    """Records that share an arXiv id are one paper: an arXiv-only record (no DOI) inherits the DOI of an
    OpenAlex record with the same arXiv id, so both get the same paper_key instead of two silver rows."""
    # S6-B: not a window over arxiv_clean. Records without an arXiv id share the NULL window partition, so one task
    # buffered the whole batch (OOM at 100k rows with 2g driver). Aggregate over non-null ids and join instead.
    by_arxiv = (
        norm.filter(F.col("arxiv_clean").isNotNull() & F.col("doi_clean").isNotNull())
        .groupBy(F.col("arxiv_clean").alias("_arx"))
        .agg(F.max("doi_clean").alias("_doi_via_arxiv"))
    )
    norm = norm.join(by_arxiv, F.col("arxiv_clean") == F.col("_arx"), "left").drop("_arx")
    return norm.withColumn(
        "doi_clean", F.coalesce(F.col("doi_clean"), F.col("_doi_via_arxiv"))
    ).drop("_doi_via_arxiv").withColumn(
        "paper_key",
        F.coalesce(
            F.col("doi_clean"),
            F.col("arxiv_clean"),
            F.concat(F.col("source"), F.lit(":"), F.col("source_id")),
        ),
    )


def attach_silver_keys(norm: DataFrame, silver: DataFrame) -> DataFrame:
    """paper_key = ключ silver по paper_key, иначе min ключ по doi, иначе min ключ по arxiv_id, иначе свой.

    `silver` — столбцы paper_key, doi, arxiv_id. Если в silver уже есть дубли одной статьи, берётся min,
    поэтому MERGE ... ON t.paper_key = s.paper_key совпадает ровно с одной строкой (без OR).
    """
    by_key = silver.select(F.col("paper_key").alias("_sk")).distinct()
    by_doi = (
        silver.filter(F.col("doi").isNotNull())
        .groupBy(F.col("doi").alias("_sdoi")).agg(F.min("paper_key").alias("_kdoi"))
    )
    by_arxiv = (
        silver.filter(F.col("arxiv_id").isNotNull())
        .groupBy(F.col("arxiv_id").alias("_sarx")).agg(F.min("paper_key").alias("_karx"))
    )
    joined = (
        norm.join(by_key, F.col("paper_key") == F.col("_sk"), "left")
        .join(by_doi, F.col("doi_clean") == F.col("_sdoi"), "left")
        .join(by_arxiv, F.col("arxiv_clean") == F.col("_sarx"), "left")
    )
    return joined.withColumn(
        "paper_key", F.coalesce(F.col("_sk"), F.col("_kdoi"), F.col("_karx"), F.col("paper_key"))
    ).drop("_sk", "_sdoi", "_kdoi", "_sarx", "_karx")


def dedup_batch(norm: DataFrame, resolve_keys: bool = True) -> DataFrame:
    """`norm` has one row per source record; returns one row per paper_key.

    resolve_keys=False: paper_key уже посчитан (resolve_paper_keys + attach_silver_keys), заново не пересчитывается.
    """
    if resolve_keys:
        norm = resolve_paper_keys(norm)
    # The same source can deliver the same paper more than once in a batch (replayed fixtures, arXiv
    # v1/v2, an inclusive from_publication_date cursor): keep the latest record per (paper, source),
    # otherwise building the source_ids map fails with DUPLICATED_MAP_KEY.
    w_src = Window.partitionBy("paper_key", "source").orderBy(
        F.col("updated_at").desc(), F.col("ingested_at").desc(), F.col("source_id").asc()
    )
    norm = norm.withColumn("_src_rn", F.row_number().over(w_src)).filter(F.col("_src_rn") == 1).drop("_src_rn")
    has_orcid = F.exists("authors", lambda a: a["orcid"].isNotNull())
    ranked = norm.withColumn(
        "_authors_rank",
        F.when((F.size("authors") > 0) & has_orcid, F.lit(2))
        .when(F.size("authors") > 0, F.lit(1))
        .otherwise(F.lit(0)),
    )
    # latest record wins for title / abstract / published_at / topic mapping
    w_latest = Window.partitionBy("paper_key").orderBy(
        F.col("updated_at").desc(), F.col("ingested_at").desc(), F.col("source_id").asc()
    )
    w_authors = Window.partitionBy("paper_key").orderBy(
        F.col("_authors_rank").desc(), F.col("updated_at").desc(), F.col("ingested_at").desc(), F.col("source_id").asc()
    )
    ranked = (
        ranked.withColumn("_rn", F.row_number().over(w_latest))
        .withColumn("_authors_rn", F.row_number().over(w_authors))
    )

    winner = ranked.filter(F.col("_rn") == 1).select(
        "paper_key", "title", "abstract", "published_at", "topic_l1", "topic_l2"
    )
    authors = ranked.filter(F.col("_authors_rn") == 1).select("paper_key", "authors")

    agg = ranked.groupBy("paper_key").agg(
        F.array_sort(F.array_distinct(F.collect_list("source"))).alias("sources"),
        F.map_from_entries(F.collect_list(F.struct(F.col("source"), F.col("source_id")))).alias("source_ids"),
        _first_non_null("doi_clean").alias("doi"),
        _first_non_null("arxiv_clean").alias("arxiv_id"),
        _first_non_null("comments").alias("comments"),
        _first_non_null("journal_ref").alias("journal_ref"),
        F.array_distinct(F.flatten(F.collect_list(F.coalesce("topics", F.array().cast("array<string>"))))).alias("topics"),
        F.max("updated_at").alias("updated_at"),
        F.max("cited_by_count").alias("cited_by_count"),
        F.array_distinct(F.flatten(F.collect_list(F.coalesce("links", F.array().cast(norm.schema["links"].dataType))))).alias("links"),
        F.max("ingested_at").alias("ingested_at"),
    )

    return (
        agg.join(winner, "paper_key")
        .join(authors, "paper_key")
        .select(
            "paper_key",
            "doi",
            "arxiv_id",
            "sources",
            "source_ids",
            "title",
            "abstract",
            "comments",
            "journal_ref",
            "authors",
            "topics",
            "topic_l1",
            "topic_l2",
            "published_at",
            "updated_at",
            "cited_by_count",
            "links",
            "ingested_at",
        )
    )
