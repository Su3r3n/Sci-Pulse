"""Local-Spark test: records of one paper from several sources are merged, not dropped (§6.5)."""

from datetime import datetime

import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402

from paper_merge import dedup_batch  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    s = SparkSession.builder.master("local[1]").appName("paper-merge-test").config("spark.ui.enabled", "false").getOrCreate()
    yield s
    s.stop()


SCHEMA = (
    "paper_key string, source string, source_id string, doi_clean string, arxiv_clean string, title string, "
    "abstract string, comments string, journal_ref string, "
    "authors array<struct<name:string,orcid:string,affiliations:array<string>>>, topics array<string>, "
    "topic_l1 string, topic_l2 string, published_at timestamp, updated_at timestamp, cited_by_count int, "
    "links array<struct<url:string,kind:string>>, ingested_at timestamp"
)


def _row(source, source_id, updated, *, title, orcid=None, cites=None, comments=None, jref=None):
    return (
        "10.1016/x", source, source_id, "10.1016/x", "2403.00001", title, None, comments, jref,
        [("A. Author", orcid, [])], ["hep"], "Physics", "HEP", datetime(2024, 3, 15), updated, cites,
        [("https://example.org/" + source, "landing")], datetime(2026, 12, 2),
    )


def test_two_sources_one_paper_are_merged(spark):
    df = spark.createDataFrame(
        [
            _row("openalex", "W1", datetime(2026, 1, 1), title="OpenAlex title", orcid="0000-0001", cites=7),
            _row("arxiv", "2403.00001", datetime(2026, 2, 1), title="arXiv title", cites=None,
                 comments="code at https://github.com/root-project/root", jref="CPC 2024"),
        ],
        SCHEMA,
    )
    out = dedup_batch(df).collect()
    assert len(out) == 1
    r = out[0]
    assert list(r["sources"]) == ["arxiv", "openalex"]
    assert dict(r["source_ids"]) == {"openalex": "W1", "arxiv": "2403.00001"}
    assert r["title"] == "arXiv title"  # latest updated_at wins
    assert r["cited_by_count"] == 7  # max over sources
    assert r["authors"][0]["orcid"] == "0000-0001"  # authors from the ORCID source
    assert r["comments"] == "code at https://github.com/root-project/root"  # kept from arXiv
    assert r["journal_ref"] == "CPC 2024"
    assert {l["url"] for l in r["links"]} == {"https://example.org/openalex", "https://example.org/arxiv"}


def test_single_source_paper_is_unchanged(spark):
    df = spark.createDataFrame([_row("openalex", "W9", datetime(2026, 1, 1), title="T", cites=1)], SCHEMA)
    out = dedup_batch(df).collect()
    assert len(out) == 1 and list(out[0]["sources"]) == ["openalex"] and out[0]["comments"] is None
