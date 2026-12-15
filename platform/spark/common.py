"""Shared SparkSession, Iceberg DDL, watermark, and ClickHouse JDBC/HTTP helpers."""

import argparse
import json
import os
import re
from typing import Optional

import requests
from pyspark.sql import SparkSession


def get_spark(app_name: str) -> SparkSession:
    """Create a SparkSession configured for Iceberg JDBC catalog and MinIO S3A."""
    pg_host = os.getenv("POSTGRES_HOST", "postgres")
    pg_port = os.getenv("POSTGRES_PORT", "5432")
    iceberg_db = os.getenv("ICEBERG_DB", "iceberg_catalog")
    iceberg_user = os.getenv("ICEBERG_DB_USER", "iceberg")
    iceberg_pass = os.getenv("ICEBERG_DB_PASSWORD", "iceberg_dev_pass")

    minio_endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    minio_user = os.getenv("MINIO_ROOT_USER", "minioadmin")
    minio_pass = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin_dev_pass")
    warehouse = os.getenv("ICEBERG_WAREHOUSE", "s3a://warehouse/")

    return (
        SparkSession.builder.appName(app_name)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lake.type", "jdbc")
        .config(
            "spark.sql.catalog.lake.uri",
            f"jdbc:postgresql://{pg_host}:{pg_port}/{iceberg_db}",
        )
        .config("spark.sql.catalog.lake.jdbc.user", iceberg_user)
        .config("spark.sql.catalog.lake.jdbc.password", iceberg_pass)
        .config("spark.sql.catalog.lake.warehouse", warehouse)
        .config("spark.hadoop.fs.s3a.endpoint", minio_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", minio_user)
        .config("spark.hadoop.fs.s3a.secret.key", minio_pass)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config(
            "spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def ensure_tables(spark: SparkSession) -> None:
    """Create Iceberg namespaces and core tables if they do not exist."""
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bronze")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.ops")

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS lake.bronze.raw_events (
          topic       string,
          partition   int,
          offset      bigint,
          kafka_ts    timestamp,
          key         binary,
          value       binary,
          ingest_date date
        ) USING iceberg
        PARTITIONED BY (ingest_date)
        """
    )

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS lake.silver.papers (
          paper_key      string,
          doi            string,
          arxiv_id       string,
          sources        array<string>,
          source_ids     map<string, string>,
          title          string,
          abstract       string,
          comments       string,
          journal_ref    string,
          authors        array<struct<name: string, orcid: string, affiliations: array<string>>>,
          topics         array<string>,
          topic_l1       string,
          topic_l2       string,
          published_at   timestamp,
          updated_at     timestamp,
          cited_by_count int,
          links          array<struct<url: string, kind: string>>,
          ingested_at    timestamp,
          project_slugs  array<string>,
          repo_links     array<string>
        ) USING iceberg
        PARTITIONED BY (months(published_at))
        """
    )

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS lake.silver.repos (
          repo_full_name string,
          project_slug   string,
          stars          int,
          forks          int,
          open_issues    int,
          archived       boolean,
          pushed_at      timestamp,
          snapshot_date  date
        ) USING iceberg
        PARTITIONED BY (months(snapshot_date))
        """
    )

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS lake.silver.releases (
          repo_full_name string,
          tag            string,
          name           string,
          published_at   timestamp,
          prerelease     boolean,
          fetched_at     timestamp
        ) USING iceberg
        """
    )

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS lake.silver.code_events (
          event_id       string,
          type           string,
          repo_full_name string,
          actor_login    string,
          created_at     timestamp,
          replayed_at    timestamp
        ) USING iceberg
        PARTITIONED BY (days(created_at))
        """
    )

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS lake.silver.software_records (
          record_doi          string,
          concept_doi         string,
          version             string,
          title               string,
          published_at        timestamp,
          related_identifiers array<struct<relation: string, scheme: string, identifier: string>>,
          repo_full_name      string
        ) USING iceberg
        """
    )

    link_cols = """
          paper_key      string,
          repo_full_name string,
          rule           string,
          confidence     double,
          evidence       string,
          linked_at      timestamp"""
    spark.sql(f"CREATE TABLE IF NOT EXISTS lake.silver.paper_repo_links ({link_cols}\n        ) USING iceberg")
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS lake.silver.paper_repo_links_review ({link_cols},\n          review_status string\n        ) USING iceberg"
    )

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS lake.ops.job_watermarks (
          job          string,
          source_table string,
          snapshot_id  bigint,
          updated_at   timestamp
        ) USING iceberg
        """
    )

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS lake.ops.dq_results (
          run_id      string,
          dag_run_id  string,
          suite       string,
          expectation string,
          severity    string,
          success     boolean,
          observed    string,
          ts          timestamp
        ) USING iceberg
        """
    )

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS lake.ops.reconciliation (
          run_id     string,
          topic      string,
          hour       timestamp,
          bronze_cnt bigint,
          ch_cnt     bigint,
          diff       bigint,
          status     string,
          checked_at timestamp
        ) USING iceberg
        """
    )


def get_watermark(spark: SparkSession, job: str, source_table: str) -> Optional[int]:
    """Return the last processed Iceberg snapshot_id for (job, source_table)."""
    rows = (
        spark.table("lake.ops.job_watermarks")
        .filter(f"job = '{job}' AND source_table = '{source_table}'")
        .select("snapshot_id")
        .collect()
    )
    if not rows:
        return None
    return int(rows[0]["snapshot_id"])


def set_watermark(spark: SparkSession, job: str, source_table: str, snapshot_id: int) -> None:
    """Upsert the processed Iceberg snapshot_id watermark."""
    spark.sql(
        f"""
        MERGE INTO lake.ops.job_watermarks AS t
        USING (
          SELECT '{job}' AS job,
                 '{source_table}' AS source_table,
                 CAST({snapshot_id} AS BIGINT) AS snapshot_id,
                 current_timestamp() AS updated_at
        ) AS s
        ON t.job = s.job AND t.source_table = s.source_table
        WHEN MATCHED THEN UPDATE SET
          t.snapshot_id = s.snapshot_id,
          t.updated_at = s.updated_at
        WHEN NOT MATCHED THEN INSERT *
        """
    )


def get_latest_snapshot_id(spark: SparkSession, table: str) -> Optional[int]:
    """Return the current snapshot_id of an Iceberg table, or None if empty."""
    rows = spark.sql(f"SELECT snapshot_id FROM {table}.snapshots ORDER BY committed_at DESC LIMIT 1").collect()
    if not rows:
        return None
    return int(rows[0]["snapshot_id"])


def ch_jdbc_url() -> str:
    ch_host = os.getenv("CLICKHOUSE_HOST", "clickhouse")
    ch_port = os.getenv("CLICKHOUSE_HTTP_PORT", "8123")
    ch_db = os.getenv("CLICKHOUSE_DB", "scipulse")
    return f"jdbc:clickhouse://{ch_host}:{ch_port}/{ch_db}"


def ch_jdbc_props() -> dict:
    return {
        "driver": "com.clickhouse.jdbc.ClickHouseDriver",
        "user": os.getenv("CLICKHOUSE_SPARK_USER", "spark_writer"),
        "password": os.getenv("CLICKHOUSE_SPARK_PASSWORD", "spark_writer_dev_pass"),
    }


def _ch_post(data: bytes, params: dict, timeout: int) -> requests.Response:
    """POST to the ClickHouse HTTP interface as spark_writer. The only place with connection settings."""
    ch_host = os.getenv("CLICKHOUSE_HOST", "clickhouse")
    ch_port = os.getenv("CLICKHOUSE_HTTP_PORT", "8123")
    ch_db = os.getenv("CLICKHOUSE_DB", "scipulse")
    user = os.getenv("CLICKHOUSE_SPARK_USER", "spark_writer")
    password = os.getenv("CLICKHOUSE_SPARK_PASSWORD", "spark_writer_dev_pass")
    return requests.post(
        f"http://{ch_host}:{ch_port}/",
        params={"database": ch_db, **params},
        data=data,
        auth=(user, password),
        timeout=timeout,
    )


def ch_http_exec(sql: str) -> None:
    """Execute a DDL/DML statement against ClickHouse HTTP interface."""
    resp = _ch_post(sql.encode("utf-8"), {}, timeout=60)
    if not resp.ok:
        raise RuntimeError(f"ClickHouse HTTP error {resp.status_code}: {resp.text}")


def ch_query_rows(sql: str) -> list:
    """Run a SELECT and return rows as dicts (JSONEachRow)."""
    resp = _ch_post((sql + " FORMAT JSONEachRow").encode("utf-8"), {}, timeout=120)
    if not resp.ok:
        raise RuntimeError(f"ClickHouse HTTP error {resp.status_code}: {resp.text[:500]}")
    return [json.loads(line) for line in resp.text.splitlines() if line.strip()]


def ch_insert_json(table: str, rows: list) -> int:
    """INSERT rows (list of dicts) into scipulse.<table> through the ClickHouse HTTP interface.

    Spark's JDBC writer cannot write Array columns to ClickHouse and fails to even resolve the
    schema of a table that has one (UNRECOGNIZED_SQL_TYPE), so marts with arrays go through
    JSONEachRow. Dates/timestamps must already be strings ('YYYY-MM-DD', 'YYYY-MM-DD HH:MM:SS').
    """
    if not rows:
        return 0
    body = "\n".join(json.dumps(r, ensure_ascii=False) for r in rows).encode("utf-8")
    resp = _ch_post(body, {"query": f"INSERT INTO {table} FORMAT JSONEachRow"}, timeout=120)
    if not resp.ok:
        raise RuntimeError(f"ClickHouse HTTP insert error {resp.status_code}: {resp.text}")
    return len(rows)


_MONTH_RE = re.compile(r"^\d{4}-\d{2}$")

# Нижняя граница месяца в витринах: колонка month в ClickHouse типа Date (1970-01-01..2149-06-06), и JDBC-запись
# более раннего месяца падает («Date(-365) should be between 0 and 65535»). В silver есть статьи с 1950 года
# (thresholds.yaml); в витрины они не попадают (H4, бэкфилл OpenAlex, 2026-12-15).
MART_MIN_DATE = "1970-01-01"


def parse_months(value: str):
    """argparse type for --months: 'all' -> None, otherwise a list of 'YYYY-MM' (ArgumentTypeError -> exit code 2)."""
    value = (value or "all").strip()
    if value == "all":
        return None
    months = [m.strip() for m in value.split(",") if m.strip()]
    bad = [m for m in months if not _MONTH_RE.match(m)]
    if bad or not months:
        raise argparse.ArgumentTypeError(f"invalid --months {value!r}: expected 'all' or YYYY-MM[,YYYY-MM...]")
    return months


def ch_replace_months(
    table: str, stage: str, result_months: list, scope_months: list, has_input: bool = False
) -> tuple:
    """Replace the month partitions of mart `table` from `stage` (already filled with the new rows).

    result_months: 'YYYY-MM' months present in the new rows -> REPLACE PARTITION from stage.
    scope_months: 'YYYY-MM' months recomputed by this run, or None for 'all' (then the months already in the
    table). Scope months without rows -> DROP PARTITION, otherwise a row of a vanished link stays behind.
    Mode 'all' (scope_months is None) with an empty result and no input (has_input False) drops nothing:
    a transient empty read must not wipe the mart. Explicit scope months are always dropped when empty.
    Returns (replaced, dropped) as lists of partition ids (YYYYMM).
    """
    ym = lambda m: m.replace("-", "")[:6]  # noqa: E731
    if scope_months is None and not result_months and not has_input:
        print(f"warn: empty result for scope 'all' in {table}; partitions are not dropped")
        return [], []
    replaced = sorted({ym(m) for m in result_months})
    if scope_months is None:
        scope = {str(r["ym"]) for r in ch_query_rows(f"SELECT DISTINCT toYYYYMM(month) AS ym FROM scipulse.{table}")}
    else:
        scope = {ym(m) for m in scope_months}
    dropped = sorted(scope - set(replaced))
    for p in replaced:
        ch_http_exec(f"ALTER TABLE scipulse.{table} REPLACE PARTITION '{p}' FROM scipulse.{stage}")
    for p in dropped:
        ch_http_exec(f"ALTER TABLE scipulse.{table} DROP PARTITION '{p}'")
    return replaced, dropped
