"""Reconciliation of the fast path against the batch path (ТЗ §8.4).

Compares, per (topic, closed hour), the message count in bronze (lake.bronze.raw_events, by kafka_ts)
with the aggregated count in ClickHouse live_papers_1m (countMerge, by minute). Results go to
Iceberg lake.ops.reconciliation and ClickHouse ops_reconciliation (read it with FINAL).

  reconcile.py --window 'S..E' [--tolerance-pct 0]
  reconcile.py --repair --hour 'YYYY-MM-DD HH:00'

Exit codes: 0 - check finished (a mismatch is reported by the alert, not by the exit code);
1 - infrastructure error. Usage errors are reported by argparse with exit code 2.
"""

import argparse
import json
import sys
import uuid
from datetime import datetime, timedelta, timezone
from typing import Optional

import requests

from pyspark.sql import functions as F  # noqa: E402
from common import (  # noqa: E402
    ch_http_exec,
    ch_insert_json,
    ch_jdbc_props,
    ch_jdbc_url,
    ensure_tables,
    get_spark,
)

TOPIC_PREFIX = "raw.papers."
LAG = timedelta(minutes=15)
HOUR = timedelta(hours=1)
STATUS_OK, STATUS_LOSS, STATUS_DUP = "ok", "loss", "duplicate"
STAGE_TABLE = "live_papers_1m_repair_stage"
DT_FORMAT = "%Y-%m-%d %H:%M:%S"


# ---------------------------------------------------------------------------
# Pure functions
# ---------------------------------------------------------------------------


def classify(bronze: int, ch: int, tol: float = 0) -> str:
    """ok | loss | duplicate. `tol` is a percentage of the bronze count (0 = exact match, Р-9).

    ch < bronze is a loss on the fast path; ch > bronze is a duplicate insert into ClickHouse.
    """
    if tol < 0:
        raise ValueError("tol must be >= 0")
    diff = ch - bronze
    if diff == 0 or abs(diff) <= bronze * tol / 100:
        return STATUS_OK
    return STATUS_LOSS if diff < 0 else STATUS_DUP


def _floor_hour(dt: datetime) -> datetime:
    return dt.replace(minute=0, second=0, microsecond=0)


def _ceil_hour(dt: datetime) -> datetime:
    floored = _floor_hour(dt)
    return floored if floored == dt else floored + HOUR


def closed_hours(start: datetime, end: datetime, max_kafka_ts: Optional[datetime]) -> list:
    """Full hours inside [start, end) that are closed.

    The window ends at min(end, max_kafka_ts - 15 min), rounded down to the hour: the last minutes
    are still being read by ClickHouse and bronze at different times. The first hour is rounded up,
    so a partially covered hour is never counted. Returns hour starts (naive UTC datetimes).
    """
    if max_kafka_ts is None:
        return []
    stop = _floor_hour(min(end, max_kafka_ts - LAG))
    hours = []
    hour = _ceil_hour(start)
    while hour < stop:
        hours.append(hour)
        hour += HOUR
    return hours


def _parse_ts(text: str) -> datetime:
    """ISO timestamp (space or T separator) as naive UTC. A timezone offset is converted to UTC."""
    dt = datetime.fromisoformat(text.strip())
    if dt.tzinfo is not None:
        dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt


def parse_window(text: str) -> tuple:
    if ".." not in text:
        raise argparse.ArgumentTypeError("--window must look like 'S..E'")
    start, end = text.split("..", 1)
    start_dt, end_dt = _parse_ts(start), _parse_ts(end)
    if end_dt <= start_dt:
        raise argparse.ArgumentTypeError("--window end must be after start")
    return start_dt, end_dt


def parse_hour(text: str) -> datetime:
    dt = _parse_ts(text)
    if dt.minute or dt.second or dt.microsecond:
        raise argparse.ArgumentTypeError("--hour must be a whole hour, e.g. '2026-12-01 10:00'")
    return dt


# ---------------------------------------------------------------------------
# ClickHouse access (HTTP, spark_writer)
# ---------------------------------------------------------------------------


def ch_query_rows(sql: str) -> list:
    """Run a SELECT and return rows as dicts (JSONEachRow)."""
    import os

    host = os.getenv("CLICKHOUSE_HOST", "clickhouse")
    port = os.getenv("CLICKHOUSE_HTTP_PORT", "8123")
    db = os.getenv("CLICKHOUSE_DB", "scipulse")
    user = os.getenv("CLICKHOUSE_SPARK_USER", "spark_writer")
    password = os.getenv("CLICKHOUSE_SPARK_PASSWORD", "spark_writer_dev_pass")
    resp = requests.post(
        f"http://{host}:{port}/",
        params={"database": db},
        data=(sql + " FORMAT JSONEachRow").encode("utf-8"),
        auth=(user, password),
        timeout=120,
    )
    if not resp.ok:
        raise RuntimeError(f"ClickHouse HTTP error {resp.status_code}: {resp.text[:500]}")
    return [json.loads(line) for line in resp.text.splitlines() if line.strip()]


def _ch_dt(dt: datetime) -> str:
    return f"toDateTime('{dt.strftime(DT_FORMAT)}')"


# ---------------------------------------------------------------------------
# Check mode
# ---------------------------------------------------------------------------


def _check(spark, start: datetime, end: datetime, tol: float) -> int:
    run_id = str(uuid.uuid4())
    checked_at = datetime.now(timezone.utc).replace(tzinfo=None)
    papers = spark.table("lake.bronze.raw_events").filter(F.col("topic").startswith(TOPIC_PREFIX))

    max_ts = papers.agg(F.max("kafka_ts")).collect()[0][0]
    hours = closed_hours(start, end, max_ts)
    if not hours:
        print(f"reconcile: no closed hours in window {start}..{end} (max kafka_ts={max_ts})")
        return 0
    lo, hi = hours[0], hours[-1] + HOUR
    hour_set = set(hours)

    bronze = {
        (r["topic"], r["hour"]): r["cnt"]
        for r in papers.filter((F.col("kafka_ts") >= lo) & (F.col("kafka_ts") < hi))
        .groupBy("topic", F.date_trunc("hour", F.col("kafka_ts")).alias("hour"))
        .count()
        .withColumnRenamed("count", "cnt")
        .collect()
    }
    ch_rows = ch_query_rows(
        "SELECT topic, toString(toStartOfHour(minute)) AS hour, countMerge(events) AS cnt "
        f"FROM scipulse.live_papers_1m WHERE minute >= {_ch_dt(lo)} AND minute < {_ch_dt(hi)} "
        "GROUP BY topic, hour"
    )
    ch = {(r["topic"], datetime.strptime(r["hour"], DT_FORMAT)): int(r["cnt"]) for r in ch_rows}

    rows = []
    for key in sorted(set(bronze) | set(ch)):
        topic, hour = key
        if hour not in hour_set:
            continue
        b = int(bronze.get(key, 0))
        c = int(ch.get(key, 0))
        rows.append(
            {
                "run_id": run_id,
                "topic": topic,
                "hour": hour,
                "bronze_cnt": b,
                "ch_cnt": c,
                "diff": c - b,
                "status": classify(b, c, tol),
                "checked_at": checked_at,
            }
        )

    if rows:
        spark.createDataFrame(
            [
                (
                    r["run_id"], r["topic"], r["hour"], r["bronze_cnt"], r["ch_cnt"],
                    r["diff"], r["status"], r["checked_at"],
                )
                for r in rows
            ],
            schema=(
                "run_id string, topic string, hour timestamp, bronze_cnt bigint, ch_cnt bigint, "
                "diff bigint, status string, checked_at timestamp"
            ),
        ).writeTo("lake.ops.reconciliation").append()
        ch_insert_json(
            "ops_reconciliation",
            [
                {
                    **{k: r[k] for k in ("run_id", "topic", "bronze_cnt", "ch_cnt", "diff", "status")},
                    "hour": r["hour"].strftime(DT_FORMAT),
                    "checked_at": r["checked_at"].strftime(DT_FORMAT),
                }
                for r in rows
            ],
        )

    bad = [r for r in rows if r["status"] != STATUS_OK]
    print(f"reconcile: run_id={run_id} hours={len(hours)} pairs={len(rows)} mismatches={len(bad)}")
    for r in bad:
        print(f"  {r['status']} topic={r['topic']} hour={r['hour']} bronze={r['bronze_cnt']} ch={r['ch_cnt']}")
    return 0


# ---------------------------------------------------------------------------
# Repair mode: rebuild one hour of live_papers_1m from bronze (no consumer offset reset)
# ---------------------------------------------------------------------------


def _repair(spark, hour: datetime) -> int:
    end = hour + HOUR
    ch_http_exec(
        "ALTER TABLE scipulse.live_papers_1m DELETE WHERE "
        f"minute >= {_ch_dt(hour)} AND minute < {_ch_dt(end)} SETTINGS mutations_sync = 2"
    )
    ch_http_exec(f"TRUNCATE TABLE IF EXISTS scipulse.{STAGE_TABLE}")

    # One stage row per bronze message: minute by Kafka time, source = topic suffix.
    stage = (
        spark.table("lake.bronze.raw_events")
        .filter(F.col("topic").startswith(TOPIC_PREFIX))
        .filter((F.col("kafka_ts") >= F.lit(hour)) & (F.col("kafka_ts") < F.lit(end)))
        .select(
            F.date_trunc("minute", F.col("kafka_ts")).alias("minute"),
            F.col("topic"),
            F.regexp_extract(F.col("topic"), r"^raw\.papers\.(.+)$", 1).alias("source"),
        )
    )
    staged = stage.count()
    stage.write.jdbc(
        url=ch_jdbc_url(),
        table=STAGE_TABLE,
        mode="append",
        properties=ch_jdbc_props(),
    )
    ch_http_exec(
        f"INSERT INTO scipulse.live_papers_1m SELECT minute, topic, source, countState(), now64(3) "
        f"FROM scipulse.{STAGE_TABLE} GROUP BY minute, topic, source"
    )
    ch_http_exec(f"TRUNCATE TABLE IF EXISTS scipulse.{STAGE_TABLE}")
    print(f"reconcile repair: hour={hour.strftime(DT_FORMAT)} bronze_messages={staged}")
    return 0


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def main(argv: Optional[list] = None) -> int:
    parser = argparse.ArgumentParser(description="Reconcile live_papers_1m against bronze (raw.papers.*)")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--window", type=str, help="S..E in UTC, e.g. '2026-12-01 00:00..2026-12-01 12:00'")
    mode.add_argument("--repair", action="store_true", help="rebuild one hour (needs --hour)")
    parser.add_argument("--tolerance-pct", type=float, default=0.0)
    parser.add_argument("--hour", type=str, help="'YYYY-MM-DD HH:00' for --repair")
    args = parser.parse_args(argv)

    if args.repair and not args.hour:
        parser.error("--repair needs --hour")
    if args.window and args.hour:
        parser.error("--hour is only used with --repair")
    if args.window:
        try:
            start, end = parse_window(args.window)
        except (argparse.ArgumentTypeError, ValueError) as exc:
            parser.error(str(exc))
    if args.repair:
        try:
            hour = parse_hour(args.hour)
        except (argparse.ArgumentTypeError, ValueError) as exc:
            parser.error(str(exc))

    spark = None
    try:
        spark = get_spark("scipulse-reconcile")
        ensure_tables(spark)
        if args.repair:
            return _repair(spark, hour)
        return _check(spark, start, end, args.tolerance_pct)
    except Exception as exc:  # infrastructure failure
        print(f"reconcile: infrastructure error: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    sys.exit(main())
