"""DQ gates on plain PySpark (wave 2 decision: no Great Expectations, same result format).

Suites (ТЗ §8.3):
  silver_papers  error - not-null, uniqueness, date range, DOI pattern, citations >= 0, row count vs the last successful run
  silver_code    error - unique keys, not-null repo_full_name, metrics >= 0 for the code tables; a release has a tag
                 and is not dated in the future
  silver_links   error - paper_repo_links and _review: confidence range, rule set, FK to silver_papers, name pattern,
                 unique key, threshold side (>= 0.7 links, < 0.7 review), review_status set (no row-count baseline)
  gold_post      warn  - last closed month has papers, gold sum equals silver count

  dq_run.py --suites silver_papers,gold_post --fail-on error|never --run-id ID --dag-run-id ID

Baseline (ТЗ §8.3, gate against retries): "the last successful run" is the newest run of the suite with no
error-level failure. Its row count is the base of row_count_change, and its start time is the "since" of
the row-level checks. A failed attempt is never a baseline, so an Airflow retry cannot pass the gate by
using the failed attempt's numbers.

Deviation from ТЗ §8.3 (row-level checks): the rows checked by the row-level expectations are the rows
with ingested_at or updated_at later than the "since" time, not the rows changed by the run as Iceberg
snapshots would give. An incremental read by snapshot fails on MERGE, so the time columns are used instead.
Uniqueness and row count still run over the whole table. The first run (no successful run yet) checks all rows.
Owner decision: ADR-005 follow-up.

Lookback (review E): ingested_at is the time the harvester collected a row, not the time it reached silver.
A row collected before "since" but merged into silver after it (Kafka -> bronze -> silver lag, a retry of
bronze_to_silver, a replayed offline cache) keeps an old ingested_at and would never be checked. So the
row-level checks start at since - row_checks_lookback_hours (thresholds.yaml, default 24 h). The lookback
must be longer than the largest such lag; a silver write-time column would remove the need for it (ADR-005).

Owner acceptance of a legitimate row-count jump (review F): `--accept-row-count --approved-by <who>` makes
row_count_change of silver_papers pass in this run. The run then records the current row count as the new
baseline, with "approved_by=<who> accepted=1" in observed (audit in lake.ops.dq_results and ops_dq_results,
both with the run time in ts). Without both flags the behaviour is unchanged; one flag without the other is
a usage error (exit 2). The accepted run only becomes the baseline if its other error-level checks pass.

--run-id must be unique for every attempt of the Airflow task (for example dag_run_id + try_number). The
baseline excludes every run_id that has an error-level failure, so a retry that reuses the failed attempt's
run_id is excluded together with it, and the gate can fail for the wrong reason.

Exit codes: 0 - all passed or only warn-level failures; 1 - error-level failure with --fail-on error;
2 - infrastructure error (Spark, Iceberg, ClickHouse). Usage errors are reported by argparse with exit code 2 too:
the message is on stderr and starts with "usage:", so tell them apart from infrastructure errors by that text.

Results go to Iceberg lake.ops.dq_results and ClickHouse ops_dq_results (through common.ch_insert_json).
All dates are UTC (the "today" of the gates is the UTC date).
"""

import argparse
import re
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Optional

import yaml

# common.py lives in platform/spark (shared helpers); this file is in platform/dq.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "spark"))

from pyspark.sql import DataFrame, functions as F, types as T  # noqa: E402
from common import (  # noqa: E402
    ch_insert_json,
    ch_jdbc_props,
    ch_jdbc_url,
    ensure_tables,
    get_spark,
)

THRESHOLDS_PATH = Path(__file__).with_name("thresholds.yaml")
DOI_PATTERN = r"^10\.\d{4,9}/\S+$"
ROW_COUNT_EXPECTATION = "row_count_change"
DT_SPARK_FORMAT = "yyyy-MM-dd HH:mm:ss"
DEFAULT_LOOKBACK_HOURS = 24
APPROVER_PATTERN = re.compile(r"^[A-Za-z0-9._@-]{1,64}$")  # no spaces or '=': observed stays key=value parseable

RESULT_SCHEMA = T.StructType(
    [
        T.StructField("run_id", T.StringType(), False),
        T.StructField("dag_run_id", T.StringType(), False),
        T.StructField("suite", T.StringType(), False),
        T.StructField("expectation", T.StringType(), False),
        T.StructField("severity", T.StringType(), False),
        T.StructField("success", T.BooleanType(), False),
        T.StructField("observed", T.StringType(), True),
        T.StructField("ts", T.TimestampType(), False),
    ]
)


def load_thresholds(path: Path = THRESHOLDS_PATH) -> dict:
    with open(path, encoding="utf-8") as fh:
        return yaml.safe_load(fh) or {}


def utc_today() -> date:
    return datetime.now(timezone.utc).date()


# ---------------------------------------------------------------------------
# Suite checks. Each returns [(expectation, success, observed)].
# `tables` maps table name -> DataFrame; `prev_rows` maps table name -> row count of the last successful run.
# `since` (naive UTC datetime or None): row-level checks look only at rows ingested or updated after it.
# ---------------------------------------------------------------------------


def _changed_rows(papers: DataFrame, since: Optional[datetime], lookback_hours: int = 0) -> DataFrame:
    """Rows ingested or updated after `since` minus `lookback_hours` (review E: see the module docstring)."""
    if since is None:
        return papers
    start = since - timedelta(hours=lookback_hours)
    lit = F.lit(start.strftime("%Y-%m-%d %H:%M:%S")).cast("timestamp")  # string cast: session zone (UTC)
    return papers.filter((F.col("ingested_at") > lit) | (F.col("updated_at") > lit))


def _silver_papers_checks(tables, thresholds, prev_rows, today, since=None):
    papers = tables["silver_papers"]
    lookback = int(thresholds.get("row_checks_lookback_hours", DEFAULT_LOOKBACK_HOURS))
    changed = _changed_rows(papers, since, lookback)
    scope = (
        "all"
        if since is None
        else f"since={since.strftime('%Y-%m-%d %H:%M:%S')} lookback_h={lookback}"
    )
    out = []
    # ТЗ §8.3 пишет source_id; в silver.papers такой колонки нет, есть map source_ids (§6.3).
    # Проверяем source_ids: не NULL и не пустой.
    no_source = changed.filter(F.col("source_ids").isNull() | (F.size("source_ids") == 0)).count()
    out.append(("not_null:source_ids", no_source == 0, f"nulls={no_source} scope={scope}"))
    for col in ("title", "published_at"):
        nulls = changed.filter(F.col(col).isNull()).count()
        out.append((f"not_null:{col}", nulls == 0, f"nulls={nulls} scope={scope}"))

    # Tabular check: always over the whole table.
    dup_keys = papers.groupBy("paper_key").count().filter(F.col("count") > 1).count()
    out.append(("unique:paper_key", dup_keys == 0, f"duplicated_keys={dup_keys}"))

    # "до завтра" включительно: нарушение, если published_at не раньше послезавтрашнего дня.
    lower = thresholds["published_at_min"]
    upper = (today + timedelta(days=2)).isoformat()
    out_of_range = changed.filter(
        F.col("published_at").isNotNull()
        & (
            (F.col("published_at") < F.lit(lower).cast("timestamp"))
            | (F.col("published_at") >= F.lit(upper).cast("timestamp"))
        )
    ).count()
    out.append(
        ("range:published_at", out_of_range == 0, f"out_of_range={out_of_range} window={lower}..{upper} scope={scope}")
    )

    bad_doi = changed.filter(F.col("doi").isNotNull() & ~F.col("doi").rlike(DOI_PATTERN)).count()
    out.append(("pattern:doi", bad_doi == 0, f"bad_doi={bad_doi} scope={scope}"))

    negative = changed.filter(F.col("cited_by_count") < 0).count()
    out.append(("range:cited_by_count>=0", negative == 0, f"negative={negative} scope={scope}"))

    # Tabular check: whole table against the last successful run.
    rows = papers.count()
    prev = prev_rows.get("silver_papers")
    max_pct = float(thresholds["row_count_max_change_pct"])
    if prev is None:
        out.append((ROW_COUNT_EXPECTATION, True, f"rows={rows} prev=none"))
    else:
        change = abs(rows - prev) / prev * 100 if prev else (0.0 if rows == 0 else float("inf"))
        out.append(
            (ROW_COUNT_EXPECTATION, change <= max_pct, f"rows={rows} prev={prev} change_pct={change:.2f}")
        )
    return out


def _gold_post_checks(tables, thresholds, prev_rows, today, since=None):
    # Последний закрытый месяц относительно today.
    month = (today.replace(day=1) - timedelta(days=1)).replace(day=1)
    gold = tables["dm_research_trends"]
    papers = tables["silver_papers"]

    gold_sum = gold.filter(F.col("month") == F.lit(month)).agg(F.sum("papers")).collect()[0][0] or 0
    silver_count = papers.filter(
        F.col("published_at").isNotNull()
        & (F.to_date(F.date_trunc("month", F.col("published_at"))) == F.lit(month))
    ).count()
    return [
        ("papers_positive:last_closed_month", gold_sum > 0, f"month={month} papers={gold_sum}"),
        (
            "gold_sum_equals_silver:last_closed_month",
            gold_sum == silver_count,
            f"month={month} gold={gold_sum} silver={silver_count}",
        ),
    ]


def _silver_code_checks(tables, thresholds, prev_rows, today, since=None):
    """Code tables: uniqueness of keys, not-null repo name, non-negative metrics. No row-count check."""
    repos, releases = tables["silver_repos"], tables["silver_releases"]
    events, software = tables["silver_code_events"], tables["silver_software_records"]
    out = []

    def dups(df, *cols):
        return df.groupBy(*cols).count().filter(F.col("count") > 1).count()

    for name, df, cols in (
        ("unique:repo_full_name,snapshot_date", repos, ("repo_full_name", "snapshot_date")),
        ("unique:repo_full_name,tag", releases, ("repo_full_name", "tag")),
        ("unique:event_id", events, ("event_id",)),
        ("unique:record_doi", software, ("record_doi",)),
    ):
        n = dups(df, *cols)
        out.append((name, n == 0, f"duplicated_keys={n}"))
    for table, df in (("silver_repos", repos), ("silver_releases", releases)):
        nulls = df.filter(F.col("repo_full_name").isNull()).count()
        out.append((f"not_null:repo_full_name@{table}", nulls == 0, f"nulls={nulls}"))
    # ТЗ §8.3: у релиза есть tag, дата релиза не в будущем (UTC). У черновика published_at бывает NULL: это не нарушение.
    no_tag = releases.filter(F.col("tag").isNull() | (F.trim(F.col("tag")) == "")).count()
    out.append(("not_empty:tag@silver_releases", no_tag == 0, f"empty={no_tag}"))
    tomorrow = (today + timedelta(days=1)).isoformat()
    future = releases.filter(F.col("published_at") >= F.lit(tomorrow).cast("timestamp")).count()
    out.append(("range:published_at<=today@silver_releases", future == 0, f"future={future} before={tomorrow}"))
    for col in ("stars", "forks", "open_issues"):
        negative = repos.filter(F.col(col) < 0).count()
        out.append((f"range:{col}>=0", negative == 0, f"negative={negative}"))
    return out


LINK_TABLES = ("silver_paper_repo_links", "silver_paper_repo_links_review")
LINK_RULES = ("R1", "R2", "R3")
REVIEW_STATUSES = ("pending", "accepted", "rejected")
REPO_NAME_PATTERN = r"^[a-z0-9_.-]+/[a-z0-9_.-]+$"


def _silver_links_checks(tables, thresholds, prev_rows, today, since=None):
    """Link tables, whole-table checks. No row-count baseline: prev_rows is not used by this suite."""
    papers = tables["silver_papers"]
    out = []
    for table in LINK_TABLES:
        df = tables[table]
        conf = F.col("confidence")
        checks = [
            ("range:confidence[0,1]", df.filter(conf.isNull() | (conf < 0) | (conf > 1)).count(), "out_of_range"),
            ("in_set:rule", df.filter(~F.coalesce(F.col("rule").isin(*LINK_RULES), F.lit(False))).count(), "bad_rule"),
            (
                "fk:paper_key->silver_papers",
                df.join(papers.select("paper_key").distinct(), "paper_key", "left_anti").count(),
                "orphans",
            ),
            (
                "pattern:repo_full_name",
                df.filter(~F.coalesce(F.col("repo_full_name").rlike(REPO_NAME_PATTERN), F.lit(False))).count(),
                "bad_names",
            ),
            (
                "unique:paper_key,repo_full_name,rule",
                df.groupBy("paper_key", "repo_full_name", "rule").count().filter(F.col("count") > 1).count(),
                "duplicated_keys",
            ),
        ]
        if table == "silver_paper_repo_links":
            checks.append(("range:confidence>=0.7@links", df.filter(~F.coalesce(conf >= 0.7, F.lit(False))).count(), "below"))
            suffix = f"@{table}"
        else:
            checks.append(("range:confidence<0.7@review", df.filter(~F.coalesce(conf < 0.7, F.lit(False))).count(), "above"))
            checks.append(
                (
                    "in_set:review_status",
                    df.filter(~F.coalesce(F.col("review_status").isin(*REVIEW_STATUSES), F.lit(False))).count(),
                    "bad_status",
                )
            )
            suffix = f"@{table}"
        for name, n, label in checks:
            full = name if "@" in name else f"{name}{suffix}"
            out.append((full, n == 0, f"{label}={n}"))
    return out


# suite -> (severity, tables it reads, check function)
SUITES = {
    "silver_papers": ("error", ("silver_papers",), _silver_papers_checks),
    "silver_code": (
        "error",
        ("silver_repos", "silver_releases", "silver_code_events", "silver_software_records"),
        _silver_code_checks,
    ),
    "silver_links": ("error", (*LINK_TABLES, "silver_papers"), _silver_links_checks),
    "gold_post": ("warn", ("silver_papers", "dm_research_trends"), _gold_post_checks),
}


def run_suite(
    spark,
    suite: str,
    tables: dict,
    thresholds: dict,
    prev_rows: Optional[dict],
    today: Optional[date] = None,
    since: Optional[datetime] = None,
) -> list:
    """Run one suite on the DataFrames in `tables`.

    `spark` is accepted for the common contract; the checks themselves work on the given DataFrames.
    `thresholds` is the whole thresholds.yaml dict; the suite reads its own section.
    `prev_rows` maps table name -> row count of the last successful run (missing key = no baseline).
    `since` limits the row-level checks to rows ingested or updated after it (None = all rows).
    Returns one dict per expectation: {expectation, severity, success, observed}.
    """
    if suite not in SUITES:
        raise ValueError(f"unknown suite: {suite}")
    severity, _, check = SUITES[suite]
    checks = check(tables, thresholds.get(suite) or {}, prev_rows or {}, today or utc_today(), since)
    return [
        {"expectation": name, "severity": severity, "success": bool(ok), "observed": str(observed)}
        for name, ok, observed in checks
    ]


def accept_row_count(results: list, approved_by: str) -> list:
    """Owner acceptance (--accept-row-count, review F): a row_count_change of silver_papers with rows > prev passes.

    The observed text keeps the real numbers and adds the approver, so the audit row shows both. Other
    expectations are returned unchanged. Returns new dicts; `results` is not modified.
    """
    out = []
    for r in results:
        if r["suite"] == "silver_papers" and r["expectation"] == ROW_COUNT_EXPECTATION:
            m = re.search(r"rows=(\d+)\s+prev=(\d+)", r["observed"])
            if m and int(m.group(1)) < int(m.group(2)):
                # A drop in rows is never accepted: the check stays failed, the refusal is recorded.
                r = {**r, "success": False,
                     "observed": f"{r['observed']} accept_refused=row_count_decreased approved_by={approved_by}"}
            elif m and int(m.group(1)) > int(m.group(2)):
                r = {**r, "success": True, "observed": f"{r['observed']} approved_by={approved_by} accepted=1"}
        out.append(r)
    return out


# ---------------------------------------------------------------------------
# I/O
# ---------------------------------------------------------------------------


def load_table(spark, name: str) -> DataFrame:
    if name == "silver_papers":
        return spark.table("lake.silver.papers")
    if name in ("silver_paper_repo_links", "silver_paper_repo_links_review"):
        return spark.table(f"lake.silver.{name[len('silver_'):]}")
    code_tables = {
        "silver_repos": "repos",
        "silver_releases": "releases",
        "silver_code_events": "code_events",
        "silver_software_records": "software_records",
    }
    if name in code_tables:
        return spark.table(f"lake.silver.{code_tables[name]}")
    if name == "dm_research_trends":
        return spark.read.jdbc(url=ch_jdbc_url(), table="dm_research_trends", properties=ch_jdbc_props()).select(
            "month", "papers"
        )
    raise ValueError(f"unknown table: {name}")


def successful_baseline(dq_results: DataFrame, suite: str) -> Optional[tuple]:
    """Baseline from the newest successful run of `suite` (no error-level failure in that run).

    `dq_results` is lake.ops.dq_results (or a DataFrame of the same columns). Returns (ts, rows) where ts is
    the run's start time as naive UTC and rows the row count of row_count_change (None if it has no number),
    or None when no run of the suite has succeeded yet.
    """
    dq = dq_results.filter(F.col("suite") == suite)
    failed_runs = dq.filter((F.col("severity") == "error") & ~F.col("success")).select("run_id").distinct()
    ok = dq.join(failed_runs, on="run_id", how="left_anti")
    latest = (
        ok.groupBy("run_id")
        .agg(F.max("ts").alias("ts"))
        .orderBy(F.col("ts").desc())
        .limit(1)
    )
    counts = ok.filter(F.col("expectation") == ROW_COUNT_EXPECTATION).select("run_id", "observed")
    rows = (
        latest.join(counts, on="run_id")
        .select(F.date_format("ts", DT_SPARK_FORMAT).alias("ts"), F.col("observed"))
        .limit(1)
        .collect()
    )
    if not rows:
        return None
    ts = datetime.strptime(rows[0]["ts"], "%Y-%m-%d %H:%M:%S")
    match = re.search(r"rows=(\d+)", rows[0]["observed"] or "")
    return ts, (int(match.group(1)) if match else None)


def write_results(spark, rows: list) -> None:
    """rows: dicts with the RESULT_SCHEMA keys. Iceberg first, then ClickHouse. ts is naive UTC."""
    fields = [f.name for f in RESULT_SCHEMA.fields]
    spark.createDataFrame(
        [
            tuple(
                r[f].replace(tzinfo=timezone.utc) if f == "ts" else r[f]  # aware: PySpark uses the UTC instant
                for f in fields
            )
            for r in rows
        ],
        schema=RESULT_SCHEMA,
    ).writeTo("lake.ops.dq_results").append()
    ch_insert_json(
        "ops_dq_results",
        [
            {
                **{k: r[k] for k in ("run_id", "dag_run_id", "suite", "expectation", "severity", "observed")},
                "success": int(r["success"]),
                "ts": r["ts"].strftime("%Y-%m-%d %H:%M:%S"),
            }
            for r in rows
        ],
    )


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def _run(suites: list, args) -> int:
    spark = get_spark("scipulse-dq-run")
    try:
        ensure_tables(spark)
        thresholds = load_thresholds()
        # Start time of this run, taken before the tables are read: rows ingested during the run are
        # then checked by the next run too (no gap between runs).
        ts = datetime.now(timezone.utc).replace(tzinfo=None)

        tables = {}
        for suite in suites:
            for name in SUITES[suite][1]:
                if name not in tables:
                    tables[name] = load_table(spark, name)

        prev, since = {}, None
        if "silver_papers" in suites:  # baseline belongs to the silver_papers suite only
            baseline = successful_baseline(spark.table("lake.ops.dq_results"), "silver_papers")
            if baseline is not None:
                since, prev["silver_papers"] = baseline[0], baseline[1]

        results = []
        for suite in suites:
            for r in run_suite(spark, suite, tables, thresholds, prev, since=since):
                results.append(
                    {"run_id": args.run_id, "dag_run_id": args.dag_run_id, "suite": suite, "ts": ts, **r}
                )
        if args.accept_row_count:
            results = accept_row_count(results, args.approved_by)
        write_results(spark, results)
    finally:
        spark.stop()

    for r in results:
        status = "OK" if r["success"] else "FAIL"
        print(f"{r['suite']} {r['expectation']} [{r['severity']}] {status} {r['observed']}")
    errors = [r for r in results if r["severity"] == "error" and not r["success"]]
    warns = [r for r in results if r["severity"] == "warn" and not r["success"]]
    print(f"dq_run: checks={len(results)} error_failures={len(errors)} warn_failures={len(warns)}")
    print(f"rows_out={len(results)}")
    if args.fail_on == "error" and errors:
        return 1
    return 0


def _approver(text: str) -> str:
    if not APPROVER_PATTERN.match(text):
        raise argparse.ArgumentTypeError("--approved-by: 1-64 characters of letters, digits and . _ @ -")
    return text


def main(argv: Optional[list] = None) -> int:
    parser = argparse.ArgumentParser(description="Run DQ suites over silver/gold tables")
    parser.add_argument("--suites", required=True, help=f"comma-separated: {', '.join(SUITES)}")
    parser.add_argument("--fail-on", choices=["error", "never"], default="error")
    parser.add_argument("--run-id", required=True, help="unique per attempt, e.g. dag_run_id + try_number")
    parser.add_argument("--dag-run-id", required=True)
    parser.add_argument(
        "--accept-row-count",
        action="store_true",
        help="owner acceptance: row_count_change of silver_papers passes and the current count becomes the baseline "
        "(needs --approved-by)",
    )
    parser.add_argument("--approved-by", type=_approver, default=None, help="who approved --accept-row-count")
    args = parser.parse_args(argv)

    suites = [s.strip() for s in args.suites.split(",") if s.strip()]
    unknown = [s for s in suites if s not in SUITES]
    if not suites or unknown:
        parser.error(f"unknown or empty suites: {unknown or args.suites!r}")
    if args.accept_row_count != (args.approved_by is not None):
        parser.error("--accept-row-count and --approved-by must be used together")
    if args.accept_row_count and "silver_papers" not in suites:
        parser.error("--accept-row-count applies to the silver_papers suite")

    try:
        return _run(suites, args)
    except Exception as exc:  # infrastructure failure: Spark, Iceberg, ClickHouse
        print(f"dq_run: infrastructure error: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
