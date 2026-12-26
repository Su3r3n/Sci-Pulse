"""Предполётная проверка источников для DAG scipulse_etl (задача check_sources)."""

from __future__ import annotations

import logging
import os
from datetime import datetime, timezone

from scipulse_lib.callbacks import existing_task_ids, insert_rows

log = logging.getLogger(__name__)

DEFAULT_SOURCES = "openalex,arxiv,inspire,github,zenodo,gharchive"
_PROBE_URLS = {
    "openalex": "https://api.openalex.org/works?per-page=1",
    "arxiv": "https://export.arxiv.org/api/query?search_query=all:test&max_results=1",
    "inspire": "https://inspirehep.net/api/literature?size=1&fields=control_number",
    "github": "https://api.github.com/rate_limit",  # не расходует лимит запросов
    "zenodo": "https://zenodo.org/api/records?size=1",
    "gharchive": "https://data.gharchive.org/2015-01-01-15.json.gz",  # HEAD: файл не скачивается
}
_PROBE_METHODS = {"gharchive": "HEAD"}
_PROBE_TIMEOUT_S = 30  # Zenodo отвечает 3-30 с


def _flag(v) -> bool:
    return bool(v() if callable(v) else v)


def _skipped_row(src: str, run_id: str, dag_id: str) -> dict:
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    return {
        "run_id": run_id,
        "dag_id": dag_id,
        "task_id": f"check_sources:{src}",
        "started_at": now,
        "finished_at": now,
        "duration_s": 0.0,
        "status": "skipped",
        "rows_out": 0,
    }


def check_sources(candidates, probe, kafka_ok, sr_ok, run_id: str = "", dag_id: str = "scipulse_etl") -> list[str]:
    """Возвращает доступные источники. RuntimeError: Kafka или SR недоступны, либо все источники."""
    candidates = list(candidates)
    if not _flag(kafka_ok):
        raise RuntimeError("Kafka is unavailable")
    if not _flag(sr_ok):
        raise RuntimeError("Schema Registry is unavailable")
    if os.environ.get("HARVESTER_MODE") == "--offline":
        return candidates

    ok: list[str] = []
    down: list[str] = []
    for src in candidates:
        try:
            alive = bool(probe(src))
        except Exception as exc:  # noqa: BLE001
            log.warning("probe %s failed: %s", src, exc)
            alive = False
        (ok if alive else down).append(src)

    if down:
        log.warning("sources unavailable, skipped: %s", ",".join(down))
        # Повтор задачи (retry) не дублирует строки: уже записанные check_sources:<src> этого запуска пропускаются.
        done = existing_task_ids(run_id, dag_id, "check_sources:") if run_id else set()
        insert_rows([_skipped_row(s, run_id, dag_id) for s in down if f"check_sources:{s}" not in done])
    if not ok:
        raise RuntimeError("all sources are unavailable: " + ",".join(down))
    return ok


def http_probe(src: str) -> bool:
    import urllib.request

    url = _PROBE_URLS.get(src)
    if url is None:
        return False
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "scipulse-airflow/1.0"},
                                     method=_PROBE_METHODS.get(src, "GET"))
        with urllib.request.urlopen(req, timeout=_PROBE_TIMEOUT_S) as r:
            return 200 <= r.status < 300
    except Exception:  # noqa: BLE001
        return False


def tcp_ok(url: str, default_port: int) -> bool:
    import socket
    import urllib.parse

    u = urllib.parse.urlparse(url if "//" in url else f"//{url}")
    try:
        with socket.create_connection((u.hostname, u.port or default_port), timeout=5):
            return True
    except Exception:  # noqa: BLE001
        return False


def run(**context) -> list[str]:
    """Вызов из PythonOperator: кандидаты из SCIPULSE_SOURCES, Kafka и SR проверяются по TCP."""
    candidates = [s.strip() for s in (os.environ.get("SCIPULSE_SOURCES") or DEFAULT_SOURCES).split(",") if s.strip()]
    brokers = os.environ.get("KAFKA_BROKERS", "kafka:9092").split(",")[0]
    sr = os.environ.get("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
    dag_run = context.get("dag_run")
    return check_sources(
        candidates,
        http_probe,
        tcp_ok(brokers, 9092),
        tcp_ok(sr, 8081),
        run_id=getattr(dag_run, "run_id", "") or "",
    )
