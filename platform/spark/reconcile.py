"""Reconciliation of the fast path against the batch path (ТЗ §8.4).

Compares, per (topic, closed hour), the message count in bronze (lake.bronze.raw_events, by kafka_ts)
with the aggregated count in ClickHouse live_papers_1m (countMerge, by minute). Results go to
Iceberg lake.ops.reconciliation and ClickHouse ops_reconciliation (read it with FINAL).

  reconcile.py --window 'S..E' [--tolerance-pct 0]
  reconcile.py --repair --hour 'YYYY-MM-DD HH:00'

--tolerance-pct is a percentage of the bronze count (>= 0; 0 = exact match).

--repair rebuilds one closed hour. The hour is closed per topic: for every topic that has messages in
the hour in bronze or rows in the hour in ClickHouse, the newest bronze message of that topic must be at
least 15 minutes after the hour end. The newest message of the whole bronze is not used, so a lagging
topic keeps its hour open and is never deleted from ClickHouse without a replacement in bronze. Otherwise
the repair is refused and nothing is changed. A topic that has rows in ClickHouse for the hour but no
messages in bronze is refused too. Order: 1) stage the hour from bronze and check that the stage row count
equals the bronze message count; 2) only then DELETE the hour rows of the staged topics from
live_papers_1m (topic IN (...) and the hour) and INSERT ... SELECT from the stage (a short window);
3) check the hour again and truncate the stage. Any failure before step 2 leaves live_papers_1m untouched;
a failure inside step 2 leaves the hour empty or partial, and the error message says to rerun --repair.
The stage table is shared: do not run two repairs at the same time (the Airflow pool must not allow it).

All timestamps are UTC. Values go to Spark and ClickHouse as strings or aware UTC datetimes, never as
naive datetimes, so the result does not depend on the time zone of the Python process.

Exit codes: 0 - check finished (a mismatch is reported by the alert, not by the exit code);
1 - infrastructure error, refused repair, or usage error (argparse). Code 2 is not used here.
"""

import argparse
import sys
import uuid
from datetime import datetime, timedelta, timezone
from typing import Optional

from pyspark.sql import functions as F  # noqa: E402
from common import (  # noqa: E402
    ch_http_exec,
    ch_insert_json,
    ch_jdbc_props,
    ch_jdbc_url,
    ch_query_rows,
    ensure_tables,
    get_spark,
)

TOPIC_PREFIX = "raw.papers."
BRONZE_TABLE = "lake.bronze.raw_events"
LAG = timedelta(minutes=15)
HOUR = timedelta(hours=1)
STATUS_OK, STATUS_LOSS, STATUS_DUP = "ok", "loss", "duplicate"
STAGE_TABLE = "live_papers_1m_repair_stage"
DT_FORMAT = "%Y-%m-%d %H:%M:%S"


class _Parser(argparse.ArgumentParser):
    """argparse whose usage errors exit with 1 (the reconcile contract), not with argparse's 2."""

    def error(self, message):
        self.print_usage(sys.stderr)
        self.exit(1, f"{self.prog}: error: {message}\n")


class RepairRefused(Exception):
    """The hour cannot be repaired now. Raised before anything is changed; exit code 1."""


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


def _is_closed(hour: datetime, max_kafka_ts: Optional[datetime]) -> bool:
    """True if `hour` ends at least 15 minutes before `max_kafka_ts` (same rule as closed_hours)."""
    return max_kafka_ts is not None and max_kafka_ts - LAG >= hour + HOUR


def check_repair_allowed(hour: datetime, max_kafka_ts: Optional[datetime]) -> None:
    """Raise RepairRefused unless `hour` is closed for one given newest message time (single-topic rule)."""
    if max_kafka_ts is None:
        raise RepairRefused("there are no raw.papers.* messages in bronze, nothing to repair")
    if not _is_closed(hour, max_kafka_ts):
        raise RepairRefused(
            f"hour {hour.strftime(DT_FORMAT)} is not closed yet: it must end at least 15 minutes before "
            f"the newest bronze message ({max_kafka_ts.strftime(DT_FORMAT)}). Retry later."
        )


def check_repair_topics(hour: datetime, max_by_topic: dict, bronze_topics, ch_topics) -> None:
    """Per-topic guard of --repair (review C). Raise RepairRefused unless `hour` is closed for every affected topic.

    `max_by_topic` maps topic -> newest bronze kafka_ts of that topic (all of its messages, not only this hour).
    `bronze_topics` are the topics with messages in the hour, `ch_topics` the topics with rows in the hour in
    ClickHouse. A topic with rows in ClickHouse but no bronze messages in the hour is refused: its rows could
    not be rebuilt from bronze. Nothing is changed when this raises.
    """
    if not max_by_topic:
        raise RepairRefused("there are no raw.papers.* messages in bronze, nothing to repair")
    bronze_set, ch_set = set(bronze_topics), set(ch_topics)
    ch_only = sorted(ch_set - bronze_set)
    if ch_only:
        raise RepairRefused(
            f"topics {', '.join(ch_only)} have rows in ClickHouse for hour {hour.strftime(DT_FORMAT)} "
            "but no messages in bronze for it; refusing, nothing changed"
        )
    not_closed = [
        f"{t} (newest {max_by_topic[t].strftime(DT_FORMAT) if max_by_topic.get(t) else 'none'})"
        for t in sorted(bronze_set)
        if not _is_closed(hour, max_by_topic.get(t))
    ]
    if not_closed:
        raise RepairRefused(
            f"hour {hour.strftime(DT_FORMAT)} is not closed for: {'; '.join(not_closed)}. It must end at least "
            "15 minutes before the newest message of each of these topics. Retry later."
        )


def topic_in_list(topics) -> str:
    """Body of a SQL `topic IN (...)` list with quotes and backslashes escaped (topic names are plain, but
    they come from bronze, so they are not trusted as SQL)."""
    return ", ".join("'" + t.replace("\\", "\\\\").replace("'", "\\'") + "'" for t in sorted(topics))


def _parse_ts(text: str) -> datetime:
    """ISO timestamp (space or T separator) as naive UTC. A timezone offset is converted to UTC."""
    dt = datetime.fromisoformat(text.strip())
    if dt.tzinfo is not None:
        dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt


def _non_negative_pct(text: str) -> float:
    try:
        value = float(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"--tolerance-pct must be a number, got {text!r}")
    if not value >= 0:  # also rejects NaN
        raise argparse.ArgumentTypeError("--tolerance-pct must be >= 0")
    return value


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
# UTC helpers for Spark and ClickHouse
# ---------------------------------------------------------------------------


def _utc_lit(dt: datetime):
    """Spark timestamp literal from a naive UTC datetime: a string cast in the session zone (UTC)."""
    return F.lit(dt.strftime(DT_FORMAT)).cast("timestamp")


def _aware(dt: datetime) -> datetime:
    """Aware UTC datetime for createDataFrame (PySpark converts aware values by their UTC instant)."""
    return dt.replace(tzinfo=timezone.utc)


def _ch_dt(dt: datetime) -> str:
    return f"toDateTime('{dt.strftime(DT_FORMAT)}', 'UTC')"


def _max_kafka_ts(spark) -> Optional[datetime]:
    """Newest raw.papers.* message time as naive UTC (read as text, so the process zone is not used)."""
    text = (
        spark.table(BRONZE_TABLE)
        .filter(F.col("topic").startswith(TOPIC_PREFIX))
        .agg(F.date_format(F.max("kafka_ts"), "yyyy-MM-dd HH:mm:ss"))
        .collect()[0][0]
    )
    return _parse_ts(text) if text else None


def _pinned_bronze(spark) -> tuple:
    """(raw_events at the current Iceberg snapshot, snapshot id) for one repair (S3-M2).

    A repair reads bronze several times (topics of the hour, per-topic closure, stage count, stage write). Read
    from the live table, an append by bronze_ingest between those reads could put rows of a topic into the
    stage that the DELETE does not cover, and the hour would be doubled. All reads of a repair use one snapshot.
    A table without snapshots (nothing written yet) is read as is: (table, None).
    """
    rows = spark.sql(f"SELECT snapshot_id FROM {BRONZE_TABLE}.refs WHERE name = 'main'").collect()
    if not rows or rows[0][0] is None:
        return spark.table(BRONZE_TABLE), None
    sid = int(rows[0][0])
    return spark.sql(f"SELECT * FROM {BRONZE_TABLE} VERSION AS OF {sid}"), sid


def _max_kafka_ts_by_topic(bronze) -> dict:
    """Topic -> newest kafka_ts of that topic (naive UTC), over all its messages in `bronze` (raw_events frame)."""
    rows = (
        bronze
        .filter(F.col("topic").startswith(TOPIC_PREFIX))
        .groupBy("topic")
        .agg(F.date_format(F.max("kafka_ts"), "yyyy-MM-dd HH:mm:ss").alias("max_ts"))
        .collect()
    )
    return {r["topic"]: _parse_ts(r["max_ts"]) for r in rows if r["max_ts"]}


# ---------------------------------------------------------------------------
# Check mode
# ---------------------------------------------------------------------------


def _check(spark, start: datetime, end: datetime, tol: float) -> int:
    run_id = str(uuid.uuid4())
    checked_at = datetime.now(timezone.utc)
    papers = spark.table(BRONZE_TABLE).filter(F.col("topic").startswith(TOPIC_PREFIX))

    max_ts = _max_kafka_ts(spark)
    hours = closed_hours(start, end, max_ts)
    if not hours:
        print(f"reconcile: no closed hours in window {start}..{end} (max kafka_ts={max_ts})")
        print("rows_out=0")
        return 0
    lo, hi = hours[0], hours[-1] + HOUR
    hour_set = set(hours)

    bronze_rows = (
        papers.filter((F.col("kafka_ts") >= _utc_lit(lo)) & (F.col("kafka_ts") < _utc_lit(hi)))
        .groupBy("topic", F.date_format(F.date_trunc("hour", F.col("kafka_ts")), "yyyy-MM-dd HH:mm:ss").alias("hour"))
        .count()
        .collect()
    )
    bronze = {(r["topic"], datetime.strptime(r["hour"], DT_FORMAT)): r["count"] for r in bronze_rows}
    ch_rows = ch_query_rows(
        "SELECT topic, formatDateTime(toStartOfHour(toTimeZone(minute, 'UTC')), '%Y-%m-%d %H:%i:%S', 'UTC') AS hour, "
        f"countMerge(events) AS cnt FROM scipulse.live_papers_1m WHERE minute >= {_ch_dt(lo)} AND minute < {_ch_dt(hi)} "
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
                    r["run_id"], r["topic"], _aware(r["hour"]), r["bronze_cnt"], r["ch_cnt"],
                    r["diff"], r["status"], _aware(r["checked_at"]),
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
    print(f"rows_out={len(rows)}")
    return 0


# ---------------------------------------------------------------------------
# Repair mode: rebuild one hour of live_papers_1m from bronze (no consumer offset reset)
# ---------------------------------------------------------------------------


def _ch_topics_in_hour(hour: datetime, end: datetime) -> list:
    rows = ch_query_rows(
        f"SELECT DISTINCT topic FROM scipulse.live_papers_1m WHERE minute >= {_ch_dt(hour)} AND minute < {_ch_dt(end)}"
    )
    return [r["topic"] for r in rows]


def _repair(spark, hour: datetime) -> int:
    # First action: refuse an open hour or empty bronze before any read or CH query.
    check_repair_allowed(hour, _max_kafka_ts(spark))
    end = hour + HOUR
    hour_text = hour.strftime(DT_FORMAT)
    bronze, snapshot_id = _pinned_bronze(spark)

    # One stage row per bronze message: minute by Kafka time, source = topic suffix.
    stage = (
        bronze
        .filter(F.col("topic").startswith(TOPIC_PREFIX))
        .filter((F.col("kafka_ts") >= _utc_lit(hour)) & (F.col("kafka_ts") < _utc_lit(end)))
        .select(
            F.date_trunc("minute", F.col("kafka_ts")).alias("minute"),
            F.col("topic"),
            F.regexp_extract(F.col("topic"), r"^raw\.papers\.(.+)$", 1).alias("source"),
        )
    )
    # Closure is checked per topic: every topic with messages in the hour (bronze) or rows in the hour
    # (ClickHouse) must be closed in bronze. Nothing is changed while this can still refuse.
    bronze_topics = [r["topic"] for r in stage.select("topic").distinct().collect()]
    check_repair_topics(hour, _max_kafka_ts_by_topic(bronze), bronze_topics, _ch_topics_in_hour(hour, end))
    if not bronze_topics:
        print(f"reconcile repair: hour={hour_text} has no bronze messages and no ClickHouse rows, nothing to repair")
        return 0
    topics_sql = topic_in_list(bronze_topics)

    # Step 1: stage the hour and verify it. live_papers_1m is not touched yet.
    staged = stage.count()
    ch_http_exec(f"TRUNCATE TABLE IF EXISTS scipulse.{STAGE_TABLE}")
    stage.write.jdbc(
        url=ch_jdbc_url(),
        table=STAGE_TABLE,
        mode="append",
        properties=ch_jdbc_props(),
    )
    in_stage = int(
        ch_query_rows(
            f"SELECT count() AS cnt FROM scipulse.{STAGE_TABLE} "
            f"WHERE minute >= {_ch_dt(hour)} AND minute < {_ch_dt(end)}"
        )[0]["cnt"]
    )
    if in_stage != staged:
        raise RuntimeError(
            f"stage has {in_stage} rows for hour {hour_text}, bronze has {staged} messages; "
            "live_papers_1m is unchanged"
        )

    # Step 2: the only window in which the hour is empty. DELETE only the staged topics of the hour,
    # then INSERT from the stage. A failure here leaves the hour empty or partial: say how to recover.
    try:
        ch_http_exec(
            "ALTER TABLE scipulse.live_papers_1m DELETE WHERE "
            f"minute >= {_ch_dt(hour)} AND minute < {_ch_dt(end)} AND topic IN ({topics_sql}) "
            "SETTINGS mutations_sync = 2"
        )
        ch_http_exec(
            f"INSERT INTO scipulse.live_papers_1m SELECT minute, topic, source, countState(), now64(3) "
            f"FROM scipulse.{STAGE_TABLE} GROUP BY minute, topic, source"
        )
    except Exception as exc:
        raise RuntimeError(
            f"repair of hour {hour_text} failed in DELETE/INSERT ({type(exc).__name__}: {exc}); this hour of "
            f"live_papers_1m may be EMPTY or partial. Rerun: reconcile.py --repair --hour '{hour_text}' "
            "(the stage is kept)"
        ) from exc

    # Step 3: the hour must hold exactly the bronze count now. The stage is kept on failure for a rerun.
    live = int(
        ch_query_rows(
            "SELECT countMerge(events) AS cnt FROM scipulse.live_papers_1m "
            f"WHERE minute >= {_ch_dt(hour)} AND minute < {_ch_dt(end)} AND topic IN ({topics_sql})"
        )[0]["cnt"]
    )
    if live != staged:
        raise RuntimeError(
            f"after repair hour {hour_text} has {live} messages, bronze has {staged}; "
            f"rerun --repair --hour '{hour_text}' (the stage is kept)"
        )
    ch_http_exec(f"TRUNCATE TABLE IF EXISTS scipulse.{STAGE_TABLE}")
    print(
        f"reconcile repair: hour={hour_text} bronze_messages={staged} live_messages={live} "
        f"bronze_snapshot={snapshot_id}"
    )
    return 0


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def main(argv: Optional[list] = None) -> int:
    parser = _Parser(description="Reconcile live_papers_1m against bronze (raw.papers.*)")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--window", type=str, help="S..E in UTC, e.g. '2026-12-01 00:00..2026-12-01 12:00'")
    mode.add_argument("--repair", action="store_true", help="rebuild one closed hour (needs --hour)")
    parser.add_argument(
        "--tolerance-pct", type=_non_negative_pct, default=0.0,
        help="allowed difference, percent of the bronze count (>= 0, default 0 = exact)",
    )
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
    except RepairRefused as exc:
        print(f"reconcile: repair refused: {exc}", file=sys.stderr)
        return 1
    except Exception as exc:  # infrastructure failure
        print(f"reconcile: infrastructure error: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    sys.exit(main())
