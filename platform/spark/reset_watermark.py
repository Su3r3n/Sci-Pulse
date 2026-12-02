"""Forget the incremental watermark of one job so it re-reads its whole input on the next run.

Usage: spark-submit reset_watermark.py [job]   (default job: bronze_to_silver)
Safe for silver because bronze_to_silver writes with MERGE (re-processing is idempotent).
"""

import sys

from common import get_spark


def main() -> None:
    job = sys.argv[1] if len(sys.argv) > 1 else "bronze_to_silver"
    spark = get_spark("scipulse-reset-watermark")
    spark.sparkContext.setLogLevel("ERROR")
    spark.sql(f"DELETE FROM lake.ops.job_watermarks WHERE job = '{job}'")
    left = spark.sql("SELECT job, source_table, snapshot_id FROM lake.ops.job_watermarks").collect()
    print(f"RESET watermark for '{job}' removed; remaining watermarks: {[r.asDict() for r in left]}")
    spark.stop()


if __name__ == "__main__":
    main()
