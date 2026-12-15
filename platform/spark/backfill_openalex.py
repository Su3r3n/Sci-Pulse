"""Бэкфилл OpenAlex из CC0-снапшота прямо в lake.silver.papers (P7: S4-6).

Файлы снапшота (gzip JSON Lines, один Work на строку) -> paper.v1 (зеркало Go mapOpenAlex + ValidatePaper)
-> prepare_paper_updates -> построчное слияние с текущим silver (merge_backfill) -> MERGE только изменённых строк.
Модуль импортируется без pyspark: pyspark нужен только Spark-функциям и main.

Коды выхода: 0 успех (в т. ч. 0 кандидатов), 2 неверные аргументы, 1 ошибка выполнения
или доля битых строк выше BACKFILL_MAX_BAD_RATIO (по умолчанию 0.01) до любого MERGE.
"""

from __future__ import annotations

import argparse
import copy
import gzip
import json
import os
import re
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

SILVER_TABLE = "lake.silver.papers"
DEFAULT_ROOT = "/opt/airflow/data/backfill"
DEFAULT_MAX_BAD_RATIO = 0.01
OPENALEX_PREFIXES = ("https://openalex.org/", "http://openalex.org/")
FILTER_FIELDS = ("topics.id", "primary_topic.id", "concepts.id")
UTC = timezone.utc

PAPER_COLUMNS = [
    "source", "source_id", "doi", "arxiv_id", "title", "abstract", "comments", "journal_ref", "authors",
    "topics", "published_at", "updated_at", "cited_by_count", "links", "ingested_at",
]
SILVER_TS = ("published_at", "updated_at", "ingested_at")

_GITHUB_RE = re.compile(
    r"https?://(?:www\.)?github\.com/[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+(?:/[^\s)<>\"',;\]}]*)?", re.ASCII
)
_DOI_RE = re.compile(r"10\.\d{4,9}/\S+", re.ASCII)
_DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}")
_DATETIME_RE = re.compile(r"(\d{4}-\d{2}-\d{2})T(\d{2}:\d{2}:\d{2})(?:\.(\d+))?(Z|[+-]\d{2}:\d{2})?")
_MONTH_RE = re.compile(r"\d{4}-(0[1-9]|1[0-2])")


# ------------------------------------------------------------------------------------ фильтр, строки


def _strip_id(value) -> str:
    v = str(value).strip()
    for prefix in OPENALEX_PREFIXES:
        if v.startswith(prefix):
            v = v[len(prefix):]
            break
    return v.upper()


def parse_filter(expr: str) -> dict[str, frozenset[str]]:
    """`topics.id:T1|T2,primary_topic.id:T3` -> {поле: {ID}}; ValueError на пустой/неизвестный/кривой."""
    if not expr or not expr.strip():
        raise ValueError("empty filter")
    out: dict[str, frozenset[str]] = {}
    for clause in expr.split(","):
        field, sep, values = clause.strip().partition(":")
        field = field.strip()
        if not sep or field not in FILTER_FIELDS:
            raise ValueError(f"bad filter clause {clause!r}: field must be one of {', '.join(FILTER_FIELDS)}")
        if field in out:
            raise ValueError(f"duplicate filter field {field!r}")
        ids = [_strip_id(v) for v in values.split("|")]
        if not all(ids):
            raise ValueError(f"empty value in filter clause {clause!r}")
        out[field] = frozenset(ids)
    return out


def _ids_of(items) -> set[str]:
    return {_strip_id(i["id"]) for i in (items or []) if isinstance(i, dict) and i.get("id")}


def matches_filter(work: dict, flt: dict[str, frozenset[str]]) -> bool:
    for field, wanted in flt.items():
        if field == "topics.id":
            have = _ids_of(work.get("topics"))
        elif field == "concepts.id":
            have = _ids_of(work.get("concepts"))
        else:
            pt = work.get("primary_topic")
            have = _ids_of([pt]) if isinstance(pt, dict) else set()
        if not (have & wanted):
            return False
    return True


def in_month(work: dict, month: str | None) -> bool:
    if not month:
        return True
    pd = work.get("publication_date")
    return isinstance(pd, str) and pd[:7] == month


def parse_line(line) -> dict | None:
    if isinstance(line, bytes):
        try:
            line = line.decode("utf-8")
        except UnicodeDecodeError:
            return None
    try:
        obj = json.loads(line)
    except (ValueError, TypeError):
        return None
    return obj if isinstance(obj, dict) else None


def reconstruct_abstract(idx: dict) -> str:
    pairs = []
    for word, positions in (idx or {}).items():
        for p in positions if isinstance(positions, list) else []:
            if isinstance(p, int) and not isinstance(p, bool):
                pairs.append((p, word))
    pairs.sort()
    return " ".join(w for _, w in pairs)


# ------------------------------------------------------------------------------------ маппинг Work -> paper.v1


def _s(value) -> str:
    return value.strip() if isinstance(value, str) else ""


def _normalize_doi(raw) -> str:
    s = _s(raw)
    low = s.lower()
    for prefix in ("https://doi.org/", "http://doi.org/", "https://dx.doi.org/", "http://dx.doi.org/", "doi:"):
        if low.startswith(prefix):
            s = s[len(prefix):]
            break
    return s.strip().lower()


def _normalize_arxiv(raw) -> str:
    s = _s(raw)
    for prefix in ("https://arxiv.org/abs/", "http://arxiv.org/abs/", "arXiv:", "arxiv:"):
        if s.startswith(prefix):
            s = s[len(prefix):]
            break
    return s.strip()


def _parse_time(raw) -> datetime | None:
    s = _s(raw)
    if not s:
        return None
    try:
        if _DATE_RE.fullmatch(s):
            return datetime.strptime(s, "%Y-%m-%d").replace(tzinfo=UTC)
        m = _DATETIME_RE.fullmatch(s)
        if not m:
            return None
        day, clock, frac, zone = m.groups()
        dt = datetime.strptime(f"{day}T{clock}", "%Y-%m-%dT%H:%M:%S")
        if frac:
            dt = dt.replace(microsecond=int(frac[:6].ljust(6, "0")))
        if zone and zone != "Z":
            sign = 1 if zone[0] == "+" else -1
            offset = timedelta(hours=int(zone[1:3]), minutes=int(zone[4:6]))
            return (dt - sign * offset).replace(tzinfo=UTC)
        return dt.replace(tzinfo=UTC)
    except ValueError:
        return None


def _utc(value):
    if isinstance(value, datetime):
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    return value


def _dedup_keep_order(items):
    return list(dict.fromkeys(items))


def to_paper_row(work: dict, ingested_at: datetime) -> dict | None:
    """Зеркало Go mapOpenAlex + ValidatePaper: dict с 15 колонками paper.v1 или None, если запись невалидна."""
    source_id = _s(work.get("id"))
    for prefix in OPENALEX_PREFIXES:
        if source_id.startswith(prefix):
            source_id = source_id[len(prefix):]
            break
    source_id = source_id.strip()
    ids = work.get("ids") if isinstance(work.get("ids"), dict) else {}

    doi = _normalize_doi(work.get("doi")) or _normalize_doi(ids.get("doi")) or None
    arxiv = _normalize_arxiv(ids.get("arxiv")) or None

    abstract = _s(work.get("abstract"))
    idx = work.get("abstract_inverted_index")
    if not abstract and isinstance(idx, dict) and idx:
        abstract = reconstruct_abstract(idx)

    authors = []
    for a in work.get("authorships") or []:
        if not isinstance(a, dict):
            continue
        author = a.get("author") if isinstance(a.get("author"), dict) else {}
        name = _s(author.get("display_name"))
        if not name:
            continue
        orcid = _s(author.get("orcid"))
        for prefix in ("https://orcid.org/", "http://orcid.org/"):
            if orcid.startswith(prefix):
                orcid = orcid[len(prefix):]
                break
        affs = [_s(i.get("display_name")) for i in a.get("institutions") or [] if isinstance(i, dict)]
        affs += [_s(r) for r in a.get("raw_affiliation_strings") or []]
        authors.append({"name": name, "orcid": orcid or None, "affiliations": _dedup_keep_order([x for x in affs if x])})

    def names(items):
        return [_s(t.get("display_name")) for t in items or [] if isinstance(t, dict)]

    topics = _dedup_keep_order([n for n in names(work.get("topics")) if n])
    if not topics:
        topics = _dedup_keep_order([n for n in names(work.get("concepts")) if n])

    published = _parse_time(work.get("publication_date"))
    updated = _parse_time(work.get("updated_date")) or published

    title = _s(work.get("title"))
    links: list[dict] = []

    def add_link(raw, kind):
        u = _s(raw)
        if not u:
            return
        if _GITHUB_RE.search(u):
            kind = "code"
        links.append({"url": u, "kind": kind})

    def add_locations(loc):
        if isinstance(loc, dict):
            add_link(loc.get("landing_page_url"), "landing")
            add_link(loc.get("pdf_url"), "pdf")

    add_locations(work.get("primary_location"))
    for loc in work.get("locations") or []:
        add_locations(loc)
    if isinstance(work.get("open_access"), dict):
        add_link(work["open_access"].get("oa_url"), "pdf")
    for text in (work.get("title") if isinstance(work.get("title"), str) else "", abstract):
        for m in _GITHUB_RE.findall(text):
            cleaned = m.rstrip(".,;:!?)]}>\"'")
            if cleaned:
                links.append({"url": cleaned, "kind": "code"})
    seen, uniq = set(), []
    for lk in links:
        key = (lk["kind"], lk["url"])
        if key not in seen:
            seen.add(key)
            uniq.append(lk)

    now = _utc(ingested_at)
    if not source_id or not title or published is None or published > now + timedelta(hours=24):
        return None
    if doi and not _DOI_RE.fullmatch(doi):
        return None
    if not authors:
        return None

    cited = work.get("cited_by_count")
    return {
        "source": "openalex",
        "source_id": source_id,
        "doi": doi,
        "arxiv_id": arxiv,
        "title": title,
        "abstract": abstract or None,
        "comments": None,
        "journal_ref": None,
        "authors": authors,
        "topics": topics,
        "published_at": published,
        "updated_at": updated,
        "cited_by_count": cited if isinstance(cited, int) and not isinstance(cited, bool) else None,
        "links": uniq,
        "ingested_at": now,
    }


# ------------------------------------------------------------------------------------ слияние со строкой silver


def _plain(v):
    return v.asDict(recursive=True) if hasattr(v, "asDict") else v


def merge_backfill(t: dict | None, s: dict) -> dict | None:
    """Слияние строки снапшота `s` (после prepare_paper_updates) с строкой silver `t`; None, если писать нечего.

    cited_by_count вставляется как есть, но null нормализуется в 0 (решение владельца: иначе повторный
    прогон видит null -> 0 как изменение и даёт rows_out=1).
    """
    if t is None:
        out = copy.deepcopy(s)
        if out.get("cited_by_count") is None:
            out["cited_by_count"] = 0
        return out

    newer = _utc(s["updated_at"]) > _utc(t["updated_at"])
    t_ids = dict(t.get("source_ids") or {})
    s_ids = dict(s.get("source_ids") or {})
    out = copy.deepcopy(t)
    out["doi"] = t.get("doi") if t.get("doi") is not None else s.get("doi")
    out["arxiv_id"] = t.get("arxiv_id") if t.get("arxiv_id") is not None else s.get("arxiv_id")
    out["sources"] = _dedup_keep_order(list(t.get("sources") or []) + list(s.get("sources") or []))
    out["topics"] = _dedup_keep_order(list(t.get("topics") or []) + list(s.get("topics") or []))
    out["source_ids"] = {**t_ids, **s_ids} if newer else {**s_ids, **t_ids}
    if newer:
        out["title"] = s["title"]
        out["abstract"] = s["abstract"] if s.get("abstract") is not None else t.get("abstract")
        if s.get("authors"):
            out["authors"] = copy.deepcopy(s["authors"])
        if s.get("links"):
            out["links"] = copy.deepcopy(s["links"])
    if t.get("topic_l1") == "Other" and s.get("topic_l1") not in (None, "Other"):
        out["topic_l1"] = s["topic_l1"]
    if t.get("topic_l2") == "General" and s.get("topic_l2") not in (None, "General"):
        out["topic_l2"] = s["topic_l2"]
    out["cited_by_count"] = max(t.get("cited_by_count") or 0, s.get("cited_by_count") or 0)
    out["updated_at"] = max(_utc(t["updated_at"]), _utc(s["updated_at"]))

    def same(a, b):
        return all(
            (_utc(a.get(k)) == _utc(b.get(k)) if k in SILVER_TS else a.get(k) == b.get(k))
            for k in set(a) | set(b)
            if k != "ingested_at"
        )

    if same(out, t):
        return None
    out["ingested_at"] = s["ingested_at"]
    return out


# ------------------------------------------------------------------------------------ файлы и контрольная сумма


def list_snapshot_files(root: Path, snapshot_path: str) -> list[Path]:
    """Файлы *.gz и *.jsonl под root/snapshot_path (рекурсивно, по имени).

    ValueError, если путь вне root или это сам root (пустой путь, ".", "works/.."): иначе джоба обошла бы всю папку
    бэкфиллов, все срезы разом (P7-I1).
    """
    root_r = Path(root).resolve()
    base = (root_r / snapshot_path).resolve()
    if base == root_r:
        raise ValueError(f"snapshot path {snapshot_path!r} names the backfill root itself; give a slice inside it")
    if root_r not in base.parents:
        raise ValueError(f"snapshot path {snapshot_path!r} is outside of {root_r}")
    if not base.exists():
        raise ValueError(f"snapshot path {snapshot_path!r} does not exist")
    candidates = [base] if base.is_file() else sorted(p for p in base.rglob("*") if p.is_file())
    out = []
    for p in candidates:
        if p.suffix not in (".gz", ".jsonl"):
            continue
        real = p.resolve()
        if root_r not in real.parents:
            raise ValueError(f"snapshot file {p} resolves outside of {root_r}")
        out.append(p)
    return out


def checksum_sql(table: str = SILVER_TABLE) -> str:
    return (
        "SELECT count(*), bit_xor(xxhash64(paper_key, doi, arxiv_id, sources, "
        "array_sort(map_entries(source_ids)), title, abstract, comments, journal_ref, authors, topics, "
        "topic_l1, topic_l2, published_at, updated_at, cited_by_count, links, ingested_at, project_slugs, "
        f"repo_links)) FROM {table}"
    )


# ------------------------------------------------------------------------------------ Spark


def _paper_schema():
    from pyspark.sql.types import (
        ArrayType, IntegerType, StringType, StructField, StructType, TimestampType,
    )

    s = StringType()
    return StructType([
        StructField("source", s), StructField("source_id", s), StructField("doi", s), StructField("arxiv_id", s),
        StructField("title", s), StructField("abstract", s), StructField("comments", s), StructField("journal_ref", s),
        StructField("authors", ArrayType(StructType([
            StructField("name", s), StructField("orcid", s), StructField("affiliations", ArrayType(s)),
        ]))),
        StructField("topics", ArrayType(s)),
        StructField("published_at", TimestampType()), StructField("updated_at", TimestampType()),
        StructField("cited_by_count", IntegerType()),
        StructField("links", ArrayType(StructType([StructField("url", s), StructField("kind", s)]))),
        StructField("ingested_at", TimestampType()),
    ])


def _use_pickle_by_value():
    """Функции модуля уходят на воркеры по значению: backfill_openalex там может быть не в sys.path."""
    try:
        from pyspark import cloudpickle

        cloudpickle.register_pickle_by_value(sys.modules[__name__])
    except Exception:  # noqa: BLE001 - в spark-submit модуль и так __main__
        pass


def read_snapshot(spark, files, flt, month, ingested_at):
    """Файлы -> (DataFrame paper.v1 до дедупа, stats). stats: files, lines, bad, filtered_out, invalid, candidates."""
    _use_pickle_by_value()
    sc = spark.sparkContext
    names = ("lines", "bad", "filtered_out", "invalid")
    acc = {n: sc.accumulator(0) for n in names}
    paths = [str(p) for p in files]
    cols = PAPER_COLUMNS

    def process(path):
        opener = gzip.open if path.endswith(".gz") else open
        counts = dict.fromkeys(names, 0)
        try:
            with opener(path, "rb") as fh:
                for raw in fh:
                    if not raw.strip():
                        continue
                    counts["lines"] += 1
                    work = parse_line(raw)
                    if work is None:
                        counts["bad"] += 1
                        continue
                    if not (matches_filter(work, flt) and in_month(work, month)):
                        counts["filtered_out"] += 1
                        continue
                    row = to_paper_row(work, ingested_at)
                    if row is None:
                        counts["invalid"] += 1
                        continue
                    yield tuple(row[c] for c in cols)
        finally:
            for n, v in counts.items():
                acc[n].add(v)

    rdd = sc.parallelize(paths, max(1, len(paths))).flatMap(process).persist()
    candidates = rdd.count()
    stats = {"files": len(paths), "candidates": candidates, **{n: acc[n].value for n in names}}
    return spark.createDataFrame(rdd, _paper_schema()), stats


def backfill(spark, paper_df) -> int:
    """paper_df (paper.v1) -> MERGE изменённых строк в lake.silver.papers; возвращает число записанных строк."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import LongType, StructField, StructType

    from bronze_to_silver import prepare_paper_updates

    if paper_df.limit(1).count() == 0:
        return 0
    _use_pickle_by_value()
    silver = spark.table(SILVER_TABLE)
    cols = silver.columns
    ts = set(SILVER_TS)

    def flat(prefix):
        return [
            (F.unix_micros(F.col(c)) if c in ts else F.col(c)).alias(prefix + c) for c in cols
        ]

    updates = prepare_paper_updates(spark, paper_df).select(*flat(""))
    current = silver.select(*flat("t_"))
    joined = updates.join(current, F.col("paper_key") == F.col("t_paper_key"), "left")

    def micros(v):
        return None if v is None else datetime(1970, 1, 1, tzinfo=UTC) + timedelta(microseconds=v)

    def to_micros(v):
        if v is None:
            return None
        d = _utc(v) - datetime(1970, 1, 1, tzinfo=UTC)
        return (d.days * 86400 + d.seconds) * 1_000_000 + d.microseconds

    def decode(row, prefix):
        d = {c: _plain(row[prefix + c]) for c in cols}
        for c in ts:
            d[c] = micros(d[c])
        return d

    def run(rows):
        for row in rows:
            t = decode(row, "t_") if row["t_paper_key"] is not None else None
            out = merge_backfill(t, decode(row, ""))
            if out is not None:
                yield tuple(to_micros(out[c]) if c in ts else out[c] for c in cols)

    out_schema = StructType([
        StructField(f.name, LongType() if f.name in ts else f.dataType, True) for f in silver.schema.fields
    ])
    changed = joined.rdd.mapPartitions(run).persist()
    written = changed.count()
    if written == 0:
        return 0
    out_df = spark.createDataFrame(changed, out_schema).select(
        *[(F.timestamp_micros(F.col(c)) if c in ts else F.col(c)).alias(c) for c in cols]
    )
    out_df.createOrReplaceTempView("backfill_updates")
    spark.sql(
        f"MERGE INTO {SILVER_TABLE} t USING backfill_updates s ON t.paper_key = s.paper_key "
        "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
    )
    return written


# ------------------------------------------------------------------------------------ CLI


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Backfill lake.silver.papers from an OpenAlex snapshot")
    parser.add_argument("--snapshot-path", required=True, help="path relative to BACKFILL_ROOT (or absolute inside it)")
    parser.add_argument("--filter", required=True, help="e.g. topics.id:T10001|T10002")
    parser.add_argument("--month", default=None, help="YYYY-MM of publication_date")
    parser.add_argument("--checksum-only", action="store_true", help="print the silver checksum and exit")
    args = parser.parse_args(argv)

    try:
        if args.month and not _MONTH_RE.fullmatch(args.month):
            raise ValueError(f"bad --month {args.month!r}, expected YYYY-MM")
        flt = parse_filter(args.filter)
        root = Path(os.getenv("BACKFILL_ROOT", DEFAULT_ROOT))
        files = list_snapshot_files(root, args.snapshot_path)
        if not files:
            raise ValueError(f"no *.gz / *.jsonl files under {args.snapshot_path!r}")
        max_bad = float(os.getenv("BACKFILL_MAX_BAD_RATIO", str(DEFAULT_MAX_BAD_RATIO)))
    except ValueError as exc:
        print(f"backfill_openalex: error: {exc}", file=sys.stderr)
        return 2

    import common

    spark = common.get_spark("scipulse-backfill-openalex")
    try:
        common.ensure_tables(spark)
        if args.checksum_only:
            count, xor = tuple(spark.sql(checksum_sql()).collect()[0])
            print(f"checksum={count}:{xor}")
            print("rows_out=0")
            return 0
        ingested_at = datetime.now(UTC)
        df, stats = read_snapshot(spark, files, flt, args.month or None, ingested_at)
        if stats["lines"] and stats["bad"] / stats["lines"] > max_bad:
            print(
                f"backfill_openalex: error: bad lines {stats['bad']}/{stats['lines']} exceed "
                f"BACKFILL_MAX_BAD_RATIO={max_bad}; nothing written",
                file=sys.stderr,
            )
            return 1
        written = backfill(spark, df)
        print(
            f"backfill: files={stats['files']} lines={stats['lines']} bad={stats['bad']} "
            f"filtered_out={stats['filtered_out']} invalid={stats['invalid']} "
            f"candidates={stats['candidates']} written={written}"
        )
        print(f"rows_out={written}")
    except Exception as exc:  # noqa: BLE001
        print(f"backfill_openalex: error: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
