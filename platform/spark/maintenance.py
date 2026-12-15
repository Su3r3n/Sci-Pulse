"""Iceberg maintenance (spec round 3, section 2; parameters per section 8.5).

    maintenance.py --action rewrite|expire|orphans [--tables lake.bronze.x,lake.silver.y]

Default: all tables of lake.bronze and lake.silver. Snapshot tags/branches are never dropped
(expire_snapshots keeps referenced snapshots). The last stdout line is rows_out=<int>.
"""

import argparse
import sys
from datetime import datetime, timedelta, timezone
from typing import Optional

from common import get_spark

NAMESPACES = ("lake.bronze", "lake.silver")
TARGET_FILE_SIZE_BYTES = 134217728
EXPIRE_DAYS = 7
RETAIN_LAST = 20
ORPHAN_DAYS = 3


def _ts(days: int) -> str:
    return (datetime.now(timezone.utc) - timedelta(days=days)).strftime("%Y-%m-%d %H:%M:%S")


def list_tables(spark) -> list:
    out = []
    for ns in NAMESPACES:
        for r in spark.sql(f"SHOW TABLES IN {ns}").collect():
            out.append(f"{ns}.{r['tableName']}")
    return out


def _proc_table(table: str) -> str:
    """lake.silver.t -> 'silver.t' (the catalog is given by CALL lake.system.*)."""
    return table.split(".", 1)[1]


def _call(spark, procedure: str, table: str, args: str):
    return spark.sql(f"CALL lake.system.{procedure}(table => '{_proc_table(table)}', {args})").collect()


def run_action(spark, action: str, table: str) -> int:
    if action == "rewrite":
        rows = _call(
            spark,
            "rewrite_data_files",
            table,
            f"options => map('target-file-size-bytes', '{TARGET_FILE_SIZE_BYTES}')",
        )
        return int(sum(r["rewritten_data_files_count"] for r in rows))
    if action == "expire":
        rows = _call(
            spark, "expire_snapshots", table, f"older_than => TIMESTAMP '{_ts(EXPIRE_DAYS)}', retain_last => {RETAIN_LAST}"
        )
        return int(sum(r["deleted_data_files_count"] for r in rows))
    rows = _call(spark, "remove_orphan_files", table, f"older_than => TIMESTAMP '{_ts(ORPHAN_DAYS)}'")
    return len(rows)


def main(argv: Optional[list] = None) -> int:
    parser = argparse.ArgumentParser(description="Iceberg maintenance")
    parser.add_argument("--action", required=True, choices=["rewrite", "expire", "orphans"])
    parser.add_argument("--tables", default=None, help="comma-separated; default: all lake.bronze and lake.silver")
    args = parser.parse_args(argv)

    spark = get_spark("scipulse-maintenance")
    total = 0
    try:
        tables = [t.strip() for t in args.tables.split(",") if t.strip()] if args.tables else list_tables(spark)
        for table in tables:
            n = run_action(spark, args.action, table)
            print(f"maintenance {args.action} {table}: {n}")
            total += n
    except Exception as exc:  # infrastructure error: exit 1 with a message
        print(f"maintenance: error: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    finally:
        spark.stop()
    print(f"rows_out={total}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
