"""DQ gates on plain PySpark (wave 2 decision: no Great Expectations, same result format).

Suites (ТЗ §8.3):
  silver_papers  error - not-null, uniqueness, date range, DOI pattern, citations >= 0, row count vs previous run
  gold_post      warn  - last closed month has papers, gold sum equals silver count

  dq_run.py --suites silver_papers,gold_post --fail-on error|never --run-id ID --dag-run-id ID

Exit codes: 0 - all passed or only warn-level failures; 1 - error-level failure with --fail-on error;
2 - infrastructure error (Spark, Iceberg, ClickHouse).

Results go to Iceberg lake.ops.dq_results and ClickHouse ops_dq_results (through common.ch_insert_json).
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


# ---------------------------------------------------------------------------
# Suite checks. Each returns [(expectation, success, observed)].
# `tables` maps table name -> DataFrame; `prev_rows` maps table name -> row count of the previous run.
# ---------------------------------------------------------------------------


def _silver_papers_checks(tables, thresholds, prev_rows, today):
    papers = tables["silver_papers"]
    out = []
    # ТЗ §8.3 пишет source_id; в silver.papers такой колонки нет, есть map source_ids (§6.3).
    # Проверяем source_ids: не NULL и не пустой.
    no_source = papers.filter(F.col("source_ids").isNull() | (F.size("source_ids") == 0)).count()
    out.append(("not_null:source_ids", no_source == 0, f"nulls={no_source}"))
    for col in ("title", "published_at"):
        nulls = papers.filter(F.col(col).isNull()).count()
        out.append((f"not_null:{col}", nulls == 0, f"nulls={nulls}"))

    dup_keys = papers.groupBy("paper_key").count().filter(F.col("count") > 1).count()
    out.append(("unique:paper_key", dup_keys == 0, f"duplicated_keys={dup_keys}"))

    # "до завтра" включительно: нарушение, если published_at не раньше послезавтрашнего дня.
    lower = thresholds["published_at_min"]
    upper = (today + timedelta(days=2)).isoformat()
    out_of_range = papers.filter(
        F.col("published_at").isNotNull()
        & (
            (F.col("published_at") < F.lit(lower).cast("timestamp"))
            | (F.col("published_at") >= F.lit(upper).cast("timestamp"))
        )
    ).count()
    out.append(("range:published_at", out_of_range == 0, f"out_of_range={out_of_range} window={lower}..{upper}"))

    bad_doi = papers.filter(F.col("doi").isNotNull() & ~F.col("doi").rlike(DOI_PATTERN)).count()
    out.append(("pattern:doi", bad_doi == 0, f"bad_doi={bad_doi}"))

    negative = papers.filter(F.col("cited_by_count") < 0).count()
    out.append(("range:cited_by_count>=0", negative == 0, f"negative={negative}"))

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


def _gold_post_checks(tables, thresholds, prev_rows, today):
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


# suite -> (severity, tables it reads, check function)
SUITES = {
    "silver_papers": ("error", ("silver_papers",), _silver_papers_checks),
    "gold_post": ("warn", ("silver_papers", "dm_research_trends"), _gold_post_checks),
}


def run_suite(
    spark,
    suite: str,
    tables: dict,
    thresholds: dict,
    prev_rows: Optional[dict],
    today: Optional[date] = None,
) -> list:
    """Run one suite on the DataFrames in `tables`.

    `spark` is accepted for the common contract; the checks themselves work on the given DataFrames.
    `thresholds` is the whole thresholds.yaml dict; the suite reads its own section.
    `prev_rows` maps table name -> row count of the previous run (missing key = no baseline).
    Returns one dict per expectation: {expectation, severity, success, observed}.
    """
    if suite not in SUITES:
        raise ValueError(f"unknown suite: {suite}")
    severity, _, check = SUITES[suite]
    checks = check(tables, thresholds.get(suite) or {}, prev_rows or {}, today or date.today())
    return [
        {"expectation": name, "severity": severity, "success": bool(ok), "observed": str(observed)}
        for name, ok, observed in checks
    ]


# ---------------------------------------------------------------------------
# I/O
# ---------------------------------------------------------------------------


def load_table(spark, name: str) -> DataFrame:
    if name == "silver_papers":
        return spark.table("lake.silver.papers")
    if name == "dm_research_trends":
        return spark.read.jdbc(url=ch_jdbc_url(), table="dm_research_trends", properties=ch_jdbc_props()).select(
            "month", "papers"
        )
    raise ValueError(f"unknown table: {name}")


def previous_rows(spark, suite: str) -> Optional[int]:
    """Row count recorded by the last run of `suite` (parsed from the row_count_change observed text)."""
    rows = (
        spark.table("lake.ops.dq_results")
        .filter((F.col("suite") == suite) & (F.col("expectation") == ROW_COUNT_EXPECTATION))
        .orderBy(F.col("ts").desc())
        .select("observed")
        .limit(1)
        .collect()
    )
    if not rows or not rows[0]["observed"]:
        return None
    match = re.search(r"rows=(\d+)", rows[0]["observed"])
    return int(match.group(1)) if match else None


def write_results(spark, rows: list) -> None:
    """rows: dicts with the RESULT_SCHEMA keys. Iceberg first, then ClickHouse."""
    fields = [f.name for f in RESULT_SCHEMA.fields]
    spark.createDataFrame([tuple(r[f] for f in fields) for r in rows], schema=RESULT_SCHEMA).writeTo(
        "lake.ops.dq_results"
    ).append()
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

        tables = {}
        for suite in suites:
            for name in SUITES[suite][1]:
                if name not in tables:
                    tables[name] = load_table(spark, name)
        prev = {"silver_papers": previous_rows(spark, "silver_papers")} if "silver_papers" in tables else {}

        ts = datetime.now(timezone.utc).replace(tzinfo=None)
        results = []
        for suite in suites:
            for r in run_suite(spark, suite, tables, thresholds, prev):
                results.append(
                    {"run_id": args.run_id, "dag_run_id": args.dag_run_id, "suite": suite, "ts": ts, **r}
                )
        write_results(spark, results)
    finally:
        spark.stop()

    for r in results:
        status = "OK" if r["success"] else "FAIL"
        print(f"{r['suite']} {r['expectation']} [{r['severity']}] {status} {r['observed']}")
    errors = [r for r in results if r["severity"] == "error" and not r["success"]]
    warns = [r for r in results if r["severity"] == "warn" and not r["success"]]
    print(f"dq_run: checks={len(results)} error_failures={len(errors)} warn_failures={len(warns)}")
    if args.fail_on == "error" and errors:
        return 1
    return 0


def main(argv: Optional[list] = None) -> int:
    parser = argparse.ArgumentParser(description="Run DQ suites over silver/gold tables")
    parser.add_argument("--suites", required=True, help=f"comma-separated: {', '.join(SUITES)}")
    parser.add_argument("--fail-on", choices=["error", "never"], default="error")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--dag-run-id", required=True)
    args = parser.parse_args(argv)

    suites = [s.strip() for s in args.suites.split(",") if s.strip()]
    unknown = [s for s in suites if s not in SUITES]
    if not suites or unknown:
        parser.error(f"unknown or empty suites: {unknown or args.suites!r}")

    try:
        return _run(suites, args)
    except Exception as exc:  # infrastructure failure: Spark, Iceberg, ClickHouse
        print(f"dq_run: infrastructure error: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
