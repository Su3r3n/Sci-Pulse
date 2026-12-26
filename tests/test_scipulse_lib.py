"""platform/airflow/dags/scipulse_lib по контракту (docs/plans/wave2-s3-round3-spec.md, раздел 2 «scipulse_lib»,
раздел 4 «callbacks и check_sources»; карточка sprint/P2b.md). Тесты написаны до кода.

    callbacks.parse_rows_out(xcom) -> int        "rows_out=N" → N, list → len, всё остальное → 0
    callbacks.build_run_row(context, status, now) -> dict
        ровно run_id, dag_id, task_id, started_at, finished_at, duration_s, status, rows_out;
        run_id из dag_run.run_id; время UTC "YYYY-MM-DD HH:MM:SS"
    callbacks.insert_rows(rows) -> None          HTTP INSERT в ClickHouse под spark_writer; ошибку не пробрасывает
    check_sources.check_sources(candidates, probe, kafka_ok, sr_ok) -> list[str]
        RuntimeError, если недоступны Kafka, SR или все источники; при HARVESTER_MODE=--offline API не опрашиваются

Допущения тестера:
- probe(src) возвращает bool. kafka_ok и sr_ok в тестах — объекты, которые работают и как bool, и как
  вызываемые без аргументов (контракт не уточняет, флаг это или функция).
- build_run_row берёт dag_id/task_id/start_date и XCom из стандартного контекста Airflow (ti, dag_run, dag, task);
  rows_out считается через parse_rows_out по XCom задачи.
"""

from __future__ import annotations

import base64
import importlib
import re
import socket
import sys
import threading
import urllib.parse
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
DAGS_DIR = REPO_ROOT / "platform" / "airflow" / "dags"
RUN_ROW_KEYS = {"run_id", "dag_id", "task_id", "started_at", "finished_at", "duration_s", "status", "rows_out"}


def _import(name: str):
    if str(DAGS_DIR) not in sys.path:
        sys.path.insert(0, str(DAGS_DIR))
    try:
        return importlib.import_module(name)
    except ImportError as exc:  # до реализации тест красный, остальные тесты при этом собираются
        pytest.fail(f"cannot import {name} from {DAGS_DIR}: {exc}")


@pytest.fixture
def callbacks():
    return _import("scipulse_lib.callbacks")


@pytest.fixture
def cs_mod():
    return _import("scipulse_lib.check_sources")


# ---------------------------------------------------------------- parse_rows_out


@pytest.mark.parametrize(
    ("xcom", "want"),
    [
        ("rows_out=7", 7),
        (None, 0),
        (["a", "b"], 2),
        ("garbage", 0),
        ("rows_out=abc", 0),
        ("", 0),
        ([], 0),
    ],
)
def test_parse_rows_out(callbacks, xcom, want):
    got = callbacks.parse_rows_out(xcom)
    assert got == want and isinstance(got, int)


# ---------------------------------------------------------------- build_run_row


class _Obj:
    def __init__(self, **kw):
        self.__dict__.update(kw)


def _context(start: datetime, xcom="rows_out=7"):
    run_id = "scheduled__2026-12-07T03:00:00+00:00"
    ti = _Obj(
        dag_id="scipulse_etl",
        task_id="bronze_ingest",
        run_id=run_id,
        start_date=start,
        end_date=None,
        try_number=1,
        state="running",
    )
    ti.xcom_pull = lambda *a, **kw: xcom
    dag_run = _Obj(run_id=run_id, dag_id="scipulse_etl", start_date=start, logical_date=start)
    return {
        "ti": ti,
        "task_instance": ti,
        "dag_run": dag_run,
        "dag": _Obj(dag_id="scipulse_etl"),
        "task": _Obj(task_id="bronze_ingest", dag_id="scipulse_etl"),
        "run_id": run_id,
    }


def test_build_run_row_has_exactly_eight_keys_in_utc(callbacks):
    msk = timezone(timedelta(hours=3))
    start = datetime(2026, 12, 7, 6, 0, 0, tzinfo=msk)  # 03:00:00 UTC
    now = datetime(2026, 12, 7, 3, 1, 30, tzinfo=timezone.utc)
    ctx = _context(start)

    row = callbacks.build_run_row(ctx, "success", now)

    assert set(row) == RUN_ROW_KEYS, f"keys = {sorted(row)}"
    assert row["run_id"] == ctx["dag_run"].run_id
    assert row["dag_id"] == "scipulse_etl"
    assert row["task_id"] == "bronze_ingest"
    assert row["status"] == "success"
    assert row["started_at"] == "2026-12-07 03:00:00"
    assert row["finished_at"] == "2026-12-07 03:01:30"
    assert abs(float(row["duration_s"]) - 90.0) < 1.0
    assert row["rows_out"] == 7


def test_build_run_row_failed_status_and_no_xcom(callbacks):
    start = datetime(2026, 12, 7, 3, 0, 0, tzinfo=timezone.utc)
    now = start + timedelta(seconds=5)
    row = callbacks.build_run_row(_context(start, xcom=None), "failed", now)
    assert set(row) == RUN_ROW_KEYS
    assert row["status"] == "failed"
    assert row["rows_out"] == 0


# ---------------------------------------------------------------- insert_rows


def _row():
    return {
        "run_id": "r1",
        "dag_id": "scipulse_etl",
        "task_id": "harvest",
        "started_at": "2026-12-07 03:00:00",
        "finished_at": "2026-12-07 03:01:00",
        "duration_s": 60.0,
        "status": "success",
        "rows_out": 3,
    }


def _redirect_connect(monkeypatch, target):
    """Любое исходящее TCP-соединение уходит на target, вне зависимости от настроек хоста в коде."""
    orig = socket.socket.connect

    def connect(self, address):
        if self.family in (socket.AF_INET, socket.AF_INET6):
            return orig(self, target)
        return orig(self, address)

    monkeypatch.setattr(socket.socket, "connect", connect)
    monkeypatch.setattr(socket, "getaddrinfo", lambda host, port, *a, **kw: [
        (socket.AF_INET, socket.SOCK_STREAM, 6, "", target)
    ])


def test_insert_rows_swallows_connection_error(callbacks, monkeypatch):
    def refuse(self, address):
        raise ConnectionRefusedError("test: connection refused")

    monkeypatch.setattr(socket.socket, "connect", refuse)
    assert callbacks.insert_rows([_row()]) is None


def test_insert_rows_swallows_http_500_and_sends_insert_as_spark_writer(callbacks, monkeypatch):
    seen: list[str] = []

    class Handler(BaseHTTPRequestHandler):
        def _handle(self):
            n = int(self.headers.get("Content-Length") or 0)
            body = self.rfile.read(n).decode("utf-8", "replace") if n else ""
            auth = self.headers.get("Authorization", "")
            if auth.lower().startswith("basic "):
                auth += " " + base64.b64decode(auth.split(" ", 1)[1]).decode("utf-8", "replace")
            seen.append("\n".join([urllib.parse.unquote_plus(self.path), str(self.headers), auth, body]))
            self.send_response(500)
            self.send_header("Content-Length", "4")
            self.end_headers()
            self.wfile.write(b"boom")

        do_POST = _handle
        do_GET = _handle

        def log_message(self, *a):
            pass

    srv = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        _redirect_connect(monkeypatch, srv.server_address)
        assert callbacks.insert_rows([_row()]) is None
    finally:
        srv.shutdown()
        srv.server_close()

    assert seen, "insert_rows sent no HTTP request"
    req = seen[0]
    assert "INSERT INTO scipulse.ops_pipeline_runs" in req
    assert "JSONEachRow" in req
    assert "spark_writer" in req
    assert '"run_id"' in req and "r1" in req


# ---------------------------------------------------------------- check_sources


class _Flag:
    """Работает и как bool, и как вызываемый без аргументов."""

    def __init__(self, ok: bool):
        self.ok = ok

    def __bool__(self):
        return self.ok

    def __call__(self):
        return self.ok


CANDIDATES = ["openalex", "arxiv", "inspire"]


@pytest.fixture
def online(monkeypatch, callbacks, cs_mod):
    """Онлайн-режим; запись строк в ClickHouse перехвачена, сеть закрыта."""
    monkeypatch.delenv("HARVESTER_MODE", raising=False)
    written: list = []
    fake = lambda rows: written.extend(rows)  # noqa: E731
    monkeypatch.setattr(callbacks, "insert_rows", fake)
    monkeypatch.setattr(cs_mod, "insert_rows", fake, raising=False)

    def refuse(self, address):
        raise ConnectionRefusedError("test: network is closed")

    monkeypatch.setattr(socket.socket, "connect", refuse)
    return written


def _probe(down: set[str]):
    calls: list[str] = []

    def probe(src):
        calls.append(src)
        return src not in down

    return probe, calls


def test_check_sources_all_up(cs_mod, online):
    probe, _ = _probe(set())
    assert cs_mod.check_sources(list(CANDIDATES), probe, _Flag(True), _Flag(True)) == CANDIDATES


def test_check_sources_one_source_down_is_dropped(cs_mod, online):
    probe, calls = _probe({"arxiv"})
    got = cs_mod.check_sources(list(CANDIDATES), probe, _Flag(True), _Flag(True))
    assert got == ["openalex", "inspire"]
    assert set(calls) == set(CANDIDATES)


def test_check_sources_all_down_raises(cs_mod, online):
    probe, _ = _probe(set(CANDIDATES))
    with pytest.raises(RuntimeError):
        cs_mod.check_sources(list(CANDIDATES), probe, _Flag(True), _Flag(True))


@pytest.mark.parametrize(("kafka", "sr"), [(False, True), (True, False), (False, False)])
def test_check_sources_kafka_or_sr_down_raises(cs_mod, online, kafka, sr):
    probe, _ = _probe(set())
    with pytest.raises(RuntimeError):
        cs_mod.check_sources(list(CANDIDATES), probe, _Flag(kafka), _Flag(sr))


def test_check_sources_offline_does_not_probe_apis(cs_mod, online, monkeypatch):
    monkeypatch.setenv("HARVESTER_MODE", "--offline")
    probe, calls = _probe(set(CANDIDATES))  # опрос дал бы «все недоступны»
    got = cs_mod.check_sources(list(CANDIDATES), probe, _Flag(True), _Flag(True))
    assert calls == []
    assert got == CANDIDATES


def test_check_sources_skipped_rows_are_not_duplicated_on_retry(cs_mod, online, monkeypatch):
    """P2-I1: повтор задачи в том же запуске не пишет check_sources:<src> со статусом skipped второй раз."""
    stored: set[str] = set()

    def lookup(run_id, dag_id, prefix):
        return {t for t in stored if t.startswith(prefix)}

    def write(rows):
        online.extend(rows)
        stored.update(r["task_id"] for r in rows)

    monkeypatch.setattr(cs_mod, "existing_task_ids", lookup)
    monkeypatch.setattr(cs_mod, "insert_rows", write)
    probe, _ = _probe({"arxiv"})
    for _ in range(2):
        assert cs_mod.check_sources(list(CANDIDATES), probe, _Flag(True), _Flag(True), run_id="r1") == ["openalex", "inspire"]
    assert [r["task_id"] for r in online] == ["check_sources:arxiv"]


ALL_SOURCES = ["openalex", "arxiv", "inspire", "github", "zenodo", "gharchive"]


class _Resp:
    status = 200

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def test_run_collects_all_six_sources_by_default(cs_mod, online, monkeypatch):
    """В1 финального ревью: github, zenodo и gharchive отбрасывались как недоступные, потому что не имели адреса проверки."""
    import urllib.request

    requests = {}
    monkeypatch.setattr(urllib.request, "urlopen", lambda req, timeout: requests.update({req.full_url: req.get_method()}) or _Resp())
    monkeypatch.setattr(cs_mod, "tcp_ok", lambda *a: True)
    for value in (None, ""):  # пустая строка из compose равна значению по умолчанию
        monkeypatch.delenv("SCIPULSE_SOURCES", raising=False)
        if value is not None:
            monkeypatch.setenv("SCIPULSE_SOURCES", value)
        assert cs_mod.run() == ALL_SOURCES
    assert online == [], "ни один источник не пропущен"
    assert [m for u, m in requests.items() if "gharchive" in u] == ["HEAD"], "часовой файл не скачивается"


def test_run_respects_configured_sources(cs_mod, online, monkeypatch):
    monkeypatch.setenv("SCIPULSE_SOURCES", "arxiv, github")
    monkeypatch.setattr(cs_mod, "tcp_ok", lambda *a: True)
    monkeypatch.setattr(cs_mod, "http_probe", lambda src: True)
    assert cs_mod.run() == ["arxiv", "github"]


def test_compose_gives_daemon_and_dag_the_same_default_sources(cs_mod):
    compose = (Path(__file__).resolve().parents[1] / "docker-compose.yml").read_text(encoding="utf-8")
    defaults = re.findall(r"\$\{SCIPULSE_SOURCES:-([^}]*)\}", compose)
    assert defaults == [cs_mod.DEFAULT_SOURCES] * 2 == [",".join(ALL_SOURCES)] * 2
