"""Helpers for the S4/P5 tester tests: Confluent-framed Avro rows of lake.bronze.raw_events built with to_avro.

Schemas come from contracts/*.avsc (the producer side writes exactly these). No Schema Registry: the
resolver is a dict lookup, as the spec allows ({id: schema_json}.__getitem__).
"""

import json
from datetime import date, datetime
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
CONTRACTS = REPO_ROOT / "contracts"


def contract(name: str) -> str:
    return (CONTRACTS / name).read_text(encoding="utf-8")


PAPER_V1 = contract("paper.v1.avsc")
REPO = contract("repo_snapshot.v1.avsc")
RELEASE = contract("release.v1.avsc")
SOFTWARE = contract("software_record.v1.avsc")
CODE_EVENT = contract("code_event.v1.avsc")


def paper_v2() -> str:
    """Paper v1 plus one nullable field: a compatible new version of the schema."""
    s = json.loads(PAPER_V1)
    s["fields"].append({"name": "extra_note", "type": ["null", "string"], "default": None})
    return json.dumps(s)


PAPER_V2 = paper_v2()

# Catalyst DDL matching each writer schema (field order as in the .avsc).
PAPER_DDL = (
    "source string, source_id string, doi string, arxiv_id string, title string, abstract string, comments string, "
    "journal_ref string, authors array<struct<name:string,orcid:string,affiliations:array<string>>>, "
    "topics array<string>, published_at timestamp, updated_at timestamp, cited_by_count int, "
    "links array<struct<url:string,kind:string>>, ingested_at timestamp"
)
PAPER_V2_DDL = PAPER_DDL + ", extra_note string"
REPO_DDL = (
    "repo_full_name string, stars int, forks int, open_issues int, archived boolean, pushed_at timestamp, "
    "snapshot_at timestamp"
)
RELEASE_DDL = "repo_full_name string, tag string, name string, published_at timestamp, prerelease boolean, fetched_at timestamp"
SOFTWARE_DDL = (
    "record_doi string, concept_doi string, version string, title string, published_at timestamp, "
    "related_identifiers array<struct<relation:string,scheme:string,identifier:string>>, repo_full_name string"
)
CODE_EVENT_DDL = (
    "event_id string, type string, repo_full_name string, actor_login string, created_at timestamp, "
    "replayed_at timestamp, source_hour string"
)

BRONZE_COLS = ("topic", "partition", "offset", "kafka_ts", "key", "value", "ingest_date")


def paper(source_id, title, doi=None, arxiv=None, updated=datetime(2026, 12, 1), source="openalex", extra=None):
    row = (
        source, source_id, doi, arxiv, title, None, None, None, [("A. Author", None, [])], ["hep-ex"],
        datetime(2026, 11, 1), updated, 1, [], datetime(2026, 12, 2),
    )
    return row + (extra,) if extra is not None else row


def repo(name, stars, snapshot_at, pushed=datetime(2026, 12, 1, 10)):
    return (name, stars, 1, 2, False, pushed, snapshot_at)


def release(name, tag, fetched_at, title="r", published=datetime(2026, 11, 1)):
    return (name, tag, title, published, False, fetched_at)


def software(doi, title="sw", repo_name="scikit-hep/awkward"):
    return (doi, "10.5281/zenodo.1", "1.0", title, datetime(2026, 11, 28),
            [("isSupplementTo", "url", "https://github.com/" + (repo_name or "x/y"))], repo_name)


def code_event(event_id, replayed_at=datetime(2026, 12, 2, 1)):
    return (event_id, "Push", "scikit-hep/awkward", "alice", datetime(2026, 12, 1, 5), replayed_at, "2026-12-01-5")


def frames(spark, schema_json, schema_id, ddl, rows, topic, first_offset=0, kafka_ts=datetime(2026, 12, 2, 3)):
    """Bronze rows (topic, partition, offset, kafka_ts, key, value, ingest_date) with value = 0x00 + id + avro."""
    from pyspark.sql import functions as F
    from pyspark.sql.avro.functions import to_avro

    cols = [c.strip().split(" ")[0] for c in _split_ddl(ddl)]
    data = [tuple(r) + (first_offset + i,) for i, r in enumerate(rows)]
    df = spark.createDataFrame(data, ddl + ", _off bigint")
    payload = to_avro(F.struct(*[F.col(c) for c in cols]), schema_json)
    header = F.unhex(F.lit("00%08x" % schema_id))
    return df.select(
        F.lit(topic).alias("topic"),
        F.lit(0).cast("int").alias("partition"),
        F.col("_off").alias("offset"),
        F.lit(kafka_ts).cast("timestamp").alias("kafka_ts"),
        F.lit(None).cast("binary").alias("key"),
        F.concat(header, payload).alias("value"),
        F.lit(date(2026, 12, 2)).alias("ingest_date"),
    )


def raw_frames(spark, values, topic, first_offset=0):
    """Bronze rows with arbitrary value bytes (bad frames, garbage payloads)."""
    rows = [(topic, 0, first_offset + i, datetime(2026, 12, 2, 3), None, bytearray(v), date(2026, 12, 2))
            for i, v in enumerate(values)]
    return spark.createDataFrame(
        rows, "topic string, partition int, offset bigint, kafka_ts timestamp, key binary, value binary, ingest_date date"
    )


def _split_ddl(ddl: str):
    """Split a DDL string on top-level commas (not inside <...>)."""
    out, depth, cur = [], 0, ""
    for ch in ddl:
        if ch == "<":
            depth += 1
        elif ch == ">":
            depth -= 1
        if ch == "," and depth == 0:
            out.append(cur.strip())
            cur = ""
        else:
            cur += ch
    if cur.strip():
        out.append(cur.strip())
    return out
