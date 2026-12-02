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


def dedup_batch(norm: DataFrame) -> DataFrame:
    """`norm` has one row per source record; returns one row per paper_key."""
    has_orcid = F.exists("authors", lambda a: a["orcid"].isNotNull())
    ranked = norm.withColumn(
        "_authors_rank",
        F.when((F.size("authors") > 0) & has_orcid, F.lit(2))
        .when(F.size("authors") > 0, F.lit(1))
        .otherwise(F.lit(0)),
    )
    # latest record wins for title / abstract / published_at / topic mapping
    w_latest = Window.partitionBy("paper_key").orderBy(F.col("updated_at").desc(), F.col("ingested_at").desc())
    w_authors = Window.partitionBy("paper_key").orderBy(
        F.col("_authors_rank").desc(), F.col("updated_at").desc(), F.col("ingested_at").desc()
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
