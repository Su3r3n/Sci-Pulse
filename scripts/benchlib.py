"""Общий код для scripts/bench.py и scripts/chaos.py (S5-3, S5-4). Только стандартная библиотека.

Чистые функции (расчёты, разбор, сборка команд, логика таймаута) не ходят в сеть и в docker:
сеть, часы и sleep передаются снаружи, поэтому всё покрыто юнит-тестами tests/test_bench_chaos.py.
"""

from __future__ import annotations

import base64
import csv
import io
import json
import math
import os
import re
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, Optional

LOADGEN_URL = "http://127.0.0.1:8084"
CH_URL = "http://127.0.0.1:8123"
PROM_URL = "http://127.0.0.1:9090"
REGISTRY_URL = "http://127.0.0.1:8080"
LAG_GROUP = "ch_synthetic"  # группа Kafka engine для load.synthetic (ТЗ §2.3)
BENCH_CSV_COLUMNS = ["rate_offered", "rate_achieved", "rows", "p50_ms", "p95_ms", "p99_ms", "max_lag", "peak_mem_mb"]
CHAOS_LOG_COLUMNS = ["scenario", "fault_start", "fault_end", "recovered_at"]
SATURATION_ACHIEVED_RATIO = 0.9
SATURATION_P95_MS = 10_000.0
FORBIDDEN_DOCKER_TOKENS = {"down", "rm", "volume", "prune", "-v", "--volumes", "-f", "system", "network"}
ALLOWED_COMPOSE_ACTIONS = {"stop", "kill", "start"}


# ----------------------------------------------------------------------------------------------
# Время и форматирование
# ----------------------------------------------------------------------------------------------
def iso_utc(ts: Optional[float]) -> str:
    """Epoch-секунды -> UTC ISO-8601 с Z; пусто для None."""
    if ts is None:
        return ""
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def parse_rfc3339(value: str) -> Optional[float]:
    """RFC3339 (в т.ч. с наносекундами и Z) -> epoch-секунды; None при ошибке."""
    if not value:
        return None
    m = re.match(r"^(\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2})(\.\d+)?(Z|[+-]\d{2}:?\d{2})?$", value.strip())
    if not m:
        return None
    base, frac, tz = m.groups()
    frac = (frac or ".0")[:7]  # до микросекунд
    tz = tz or "+00:00"
    if tz == "Z":
        tz = "+00:00"
    if re.match(r"^[+-]\d{4}$", tz):
        tz = tz[:3] + ":" + tz[3:]
    try:
        dt = datetime.fromisoformat(base.replace(" ", "T") + frac + tz)
    except ValueError:
        return None
    return dt.timestamp()


def fmt_num(value: Optional[float], digits: int = 1) -> str:
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return ""
    if float(value).is_integer() and digits == 0:
        return str(int(value))
    return f"{value:.{digits}f}"


# ----------------------------------------------------------------------------------------------
# Расчёты
# ----------------------------------------------------------------------------------------------
def percentile(values: list[float], p: float) -> Optional[float]:
    """Перцентиль p (0..100), линейная интерполяция; None для пустого списка."""
    if not values:
        return None
    if not 0 <= p <= 100:
        raise ValueError("p must be in 0..100")
    s = sorted(values)
    k = (len(s) - 1) * p / 100.0
    lo, hi = math.floor(k), math.ceil(k)
    return s[lo] + (s[hi] - s[lo]) * (k - lo)


def is_saturated(offered: float, achieved: float, p95_ms: Optional[float]) -> bool:
    """Насыщение: achieved < 0,9*offered или p95 > 10 с. Нет данных о p95 при achieved в норме - не насыщение."""
    if achieved < SATURATION_ACHIEVED_RATIO * offered:
        return True
    return p95_ms is not None and p95_ms > SATURATION_P95_MS


def should_stop(saturation_flags: list[bool], consecutive: int = 2) -> bool:
    """Стоп после `consecutive` ступеней подряд с насыщением (считая с конца)."""
    if len(saturation_flags) < consecutive:
        return False
    return all(saturation_flags[-consecutive:])


def delivery_ok(sent: int, rows: int, tolerance: float = 0.001) -> bool:
    """«Отправлено против сохранено»: потерь нет, если rows >= sent*(1-tol). Дубли (rows > sent) не потеря."""
    if sent <= 0:
        return False
    return rows >= sent * (1.0 - tolerance)


def parse_status(body: Any) -> dict:
    """Ответ GET /api/v1/status -> нормализованный dict. Бросает ValueError на мусор."""
    if not isinstance(body, dict) or "state" not in body:
        raise ValueError(f"unexpected status body: {str(body)[:120]}")
    state = body.get("state")
    if state not in ("idle", "running"):
        raise ValueError(f"unknown loadgen state: {state!r}")

    def num(key: str) -> float:
        v = body.get(key, 0)
        return float(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else 0.0

    return {
        "state": state,
        "run_id": body.get("run_id") or "",
        "rate": num("rate"),
        "profile": body.get("profile") or "",
        "started_at": parse_rfc3339(str(body.get("started_at") or "")),
        "sent": int(num("sent")),
        "errors": int(num("errors")),
        "offered_rate": num("offered_rate"),
        "achieved_rate": num("achieved_rate"),
    }


def achieved_rate(sent: int, duration_s: float, reported: float = 0.0) -> float:
    """Достигнутый темп: sent/длительность; если sent неизвестен - значение из status."""
    if sent > 0 and duration_s > 0:
        return sent / duration_s
    return reported


def parse_prom_vector(body: Any) -> Optional[float]:
    """Ответ /api/v1/query (vector) -> сумма значений; None если пусто."""
    try:
        res = body["data"]["result"]
        if not res:
            return None
        return sum(float(r["value"][1]) for r in res)
    except (KeyError, TypeError, ValueError, IndexError):
        return None


def parse_metric_text(text: str, name: str) -> Optional[float]:
    """Сумма всех серий метрики `name` из текста /metrics (формат Prometheus)."""
    total, found = 0.0, False
    for line in text.splitlines():
        if line.startswith("#") or not line.startswith(name):
            continue
        rest = line[len(name):]
        if rest[:1] not in ("{", " "):
            continue
        try:
            total += float(rest.rsplit(" ", 1)[1])
            found = True
        except (IndexError, ValueError):
            continue
    return total if found else None


def parse_mem_usage(text: str) -> float:
    """'123.4MiB / 1GiB' -> МБ (MiB) использования."""
    m = re.match(r"^\s*([\d.]+)\s*([KMGT]?i?B)", text)
    if not m:
        raise ValueError(f"bad mem usage: {text!r}")
    mult = {"B": 1 / 1048576, "KB": 1 / 1024, "KIB": 1 / 1024, "MB": 1.0, "MIB": 1.0, "GB": 1024.0, "GIB": 1024.0,
            "TB": 1048576.0, "TIB": 1048576.0}[m.group(2).upper()]
    return float(m.group(1)) * mult


def total_mem_mb(docker_stats_output: str) -> float:
    """Сумма памяти по строкам `имя<TAB>MemUsage` вывода docker stats."""
    total = 0.0
    for line in docker_stats_output.splitlines():
        if "\t" not in line:
            continue
        try:
            total += parse_mem_usage(line.split("\t", 1)[1])
        except ValueError:
            continue
    return total


# ----------------------------------------------------------------------------------------------
# SQL для ClickHouse
# ----------------------------------------------------------------------------------------------
LATENCY_MS_EXPR = "(toUnixTimestamp64Micro(ingested_at) - toUnixTimestamp64Micro(produced_at)) / 1000"


def window_sql(start_ts: float, end_ts: float) -> str:
    """rows и p50/p95/p99 задержки (мс) по produced_at в окне [start, end), без прогрева."""
    a, b = int(start_ts * 1_000_000), int(end_ts * 1_000_000)
    return (
        f"SELECT count(), quantiles(0.5, 0.95, 0.99)({LATENCY_MS_EXPR}) FROM bench_events "
        f"WHERE toUnixTimestamp64Micro(produced_at) >= {a} AND toUnixTimestamp64Micro(produced_at) < {b} "
        "FORMAT TabSeparated"
    )


def count_since_sql(start_ts: float) -> str:
    a = int(start_ts * 1_000_000)
    return f"SELECT count() FROM bench_events WHERE toUnixTimestamp64Micro(produced_at) >= {a} FORMAT TabSeparated"


def recent_p95_sql(seconds: int = 10) -> str:
    """p95 задержки по строкам, принятым за последние `seconds` секунд (по ingested_at)."""
    return (
        f"SELECT count(), quantile(0.95)({LATENCY_MS_EXPR}) FROM bench_events "
        f"WHERE ingested_at >= now64(6) - INTERVAL {int(seconds)} SECOND FORMAT TabSeparated"
    )


def parse_window_row(text: str) -> tuple[int, Optional[float], Optional[float], Optional[float]]:
    """`N<TAB>[a,b,c]` -> (rows, p50, p95, p99); при rows=0 перцентили None."""
    line = text.strip().splitlines()[0] if text.strip() else ""
    parts = line.split("\t")
    if len(parts) < 2:
        raise ValueError(f"bad window row: {text[:80]!r}")
    rows = int(parts[0])
    nums = [x for x in parts[1].strip("[]").split(",") if x.strip()]
    vals = [float(x) for x in nums]
    if rows == 0 or len(vals) != 3 or any(math.isnan(v) for v in vals):
        return rows, None, None, None
    return rows, vals[0], vals[1], vals[2]


def parse_recent_p95(text: str) -> tuple[int, Optional[float]]:
    parts = text.strip().split("\t")
    if len(parts) < 2:
        raise ValueError(f"bad recent row: {text[:80]!r}")
    n = int(parts[0])
    try:
        v = float(parts[1])
    except ValueError:
        return n, None
    return (n, None) if n == 0 or math.isnan(v) else (n, v)


# ----------------------------------------------------------------------------------------------
# CSV и отчёты
# ----------------------------------------------------------------------------------------------
def bench_csv_text(rows: list[dict]) -> str:
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(BENCH_CSV_COLUMNS)
    for r in rows:
        w.writerow([
            fmt_num(r["rate_offered"], 0), fmt_num(r["rate_achieved"], 1), r["rows"],
            fmt_num(r.get("p50_ms")), fmt_num(r.get("p95_ms")), fmt_num(r.get("p99_ms")),
            fmt_num(r.get("max_lag"), 0), fmt_num(r.get("peak_mem_mb"), 0),
        ])
    return buf.getvalue()


def chaos_log_text(entries: list[dict]) -> str:
    """entries: scenario, fault_start, fault_end, recovered_at (epoch-секунды; recovered_at None -> пусто)."""
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(CHAOS_LOG_COLUMNS)
    for e in entries:
        w.writerow([e["scenario"], iso_utc(e["fault_start"]), iso_utc(e["fault_end"]), iso_utc(e.get("recovered_at"))])
    return buf.getvalue()


# ----------------------------------------------------------------------------------------------
# Восстановление с таймаутом
# ----------------------------------------------------------------------------------------------
def wait_recovered(
    poll: Callable[[], tuple[Optional[float], Optional[float]]],
    base_p95: Optional[float],
    now: Callable[[], float] = time.time,
    sleep: Callable[[float], None] = time.sleep,
    timeout_s: float = 600.0,
    interval_s: float = 2.0,
    factor: float = 1.5,
    extra_check: Optional[Callable[[], bool]] = None,
    lag_max: float = 0.0,
) -> Optional[float]:
    """Ждёт: lag <= lag_max и p95 за последние 10 с <= base_p95*factor (если есть данные).

    lag_max: под непрерывной нагрузкой lag ровно 0 почти не бывает (ClickHouse читает блоками раз в
    kafka_flush_interval_ms), поэтому сценарии передают поток за 1 с (--rate).

    poll() -> (lag, p95_recent); lag None = источник недоступен (не восстановлено), p95 None = нет строк.
    Возвращает момент восстановления (по `now`) или None по таймауту: сценарий не зависает, а получает FAIL.
    """
    deadline = now() + timeout_s
    while True:
        try:
            lag, p95 = poll()
        except Exception:  # сервис ещё поднимается
            lag, p95 = None, None
        ok = lag is not None and lag <= lag_max
        if ok and p95 is not None and base_p95 is not None:
            ok = p95 <= base_p95 * factor
        if ok and extra_check is not None:
            try:
                ok = bool(extra_check())
            except Exception:
                ok = False
        if ok:
            return now()
        if now() >= deadline:
            return None
        sleep(interval_s)


# ----------------------------------------------------------------------------------------------
# docker compose: сборка команд (только stop|kill|start)
# ----------------------------------------------------------------------------------------------
COMPOSE_BASE = ["docker", "compose", "--profile", "core", "--profile", "full"]


def assert_safe_docker(cmd: list[str]) -> list[str]:
    """Защита от разрушительных команд: ни down/rm/volume/prune/-v. Возвращает cmd или бросает ValueError."""
    bad = [t for t in cmd if t in FORBIDDEN_DOCKER_TOKENS]
    if bad:
        raise ValueError(f"forbidden docker token(s) {bad} in {cmd}")
    return cmd


def compose_fault_cmd(action: str, service: str) -> list[str]:
    if action not in ALLOWED_COMPOSE_ACTIONS:
        raise ValueError(f"fault action must be one of {sorted(ALLOWED_COMPOSE_ACTIONS)}, got {action!r}")
    if not re.match(r"^[a-z0-9][a-z0-9_-]*$", service):
        raise ValueError(f"bad service name: {service!r}")
    return assert_safe_docker(COMPOSE_BASE + [action, service])


def compose_exec_cmd(service: str, *args: str) -> list[str]:
    return assert_safe_docker(COMPOSE_BASE + ["exec", "-T", service, *args])


def compose_run_cmd(service: str, name: str, *args: str, stdin: bool = False) -> list[str]:
    """Одноразовый контейнер (`run --rm`: --rm удаляет только сам одноразовый контейнер, не тома)."""
    cmd = COMPOSE_BASE + ["--profile", "spark", "run", "--rm", "--no-deps"]
    if stdin:
        cmd.append("-T")
    cmd += ["--name", name, service, *args]
    return assert_safe_docker(cmd)


def docker_kill_cmd(container: str) -> list[str]:
    if not re.match(r"^[A-Za-z0-9][A-Za-z0-9_.-]*$", container):
        raise ValueError(f"bad container name: {container!r}")
    return assert_safe_docker(["docker", "kill", container])


# ----------------------------------------------------------------------------------------------
# Изоляция синтетики (NFR-8)
# ----------------------------------------------------------------------------------------------
ISOLATION_ALLOWED = {"bench_events", "synthetic_queue", "mv_synthetic_bench"}
ISOLATION_SQL = {
    "kafka": (
        "SELECT name, engine_full FROM system.tables WHERE database = currentDatabase() AND engine = 'Kafka' "
        "FORMAT TabSeparated"
    ),
    "refs": (
        "SELECT name, engine, create_table_query FROM system.tables WHERE database = currentDatabase() "
        "AND (positionCaseInsensitive(create_table_query, 'synthetic') > 0 OR positionCaseInsensitive(create_table_query, 'bench_events') > 0) "
        "FORMAT TabSeparated"
    ),
    "columns": (
        "SELECT table, name FROM system.columns WHERE database = currentDatabase() AND name = 'synthetic' "
        "FORMAT TabSeparated"
    ),
    "dm_leak": "SELECT name FROM system.tables WHERE database = currentDatabase() AND name LIKE 'dm\\_%' FORMAT TabSeparated",
}


def evaluate_isolation(kafka_rows: list[list[str]], ref_rows: list[list[str]], column_rows: list[list[str]],
                       dm_tables: Iterable[str], allowed: set[str] = ISOLATION_ALLOWED) -> list[str]:
    """Нарушения изоляции (пустой список = ОК).

    kafka_rows: [name, engine_full] всех Kafka-таблиц; ref_rows: [name, engine, create_query] объектов,
    упоминающих synthetic/bench_events; column_rows: [table, column] колонок `synthetic`;
    dm_tables: имена gold-витрин (dm_*), у них не должно быть колонки synthetic и ссылок на синтетику.
    """
    violations: list[str] = []
    for name, *rest in kafka_rows:
        ef = rest[0] if rest else ""
        if "load.synthetic" in ef and name not in allowed:
            violations.append(f"Kafka-таблица {name} читает load.synthetic")
    for name, _engine, *rest in ref_rows:
        q = rest[0] if rest else ""
        if name not in allowed:
            violations.append(f"объект {name} ссылается на synthetic/bench_events")
        elif "load.synthetic" in q and name != "synthetic_queue":
            violations.append(f"объект {name} упоминает load.synthetic")
    dm = set(dm_tables)
    for table, _col in column_rows:
        if table in dm:
            violations.append(f"gold-таблица {table} имеет колонку synthetic")
    return violations


def scan_static(roots: list[Path], needles: tuple[str, ...] = ("load.synthetic",)) -> list[str]:
    """Статическая проверка: ни один файл в roots не упоминает топик синтетики. Возвращает 'путь:строка'."""
    hits: list[str] = []
    for root in roots:
        files = [root] if root.is_file() else sorted(p for p in root.rglob("*") if p.is_file()) if root.exists() else []
        for p in files:
            if p.suffix.lower() in {".pyc", ".jar", ".png", ".parquet"}:
                continue
            try:
                text = p.read_text(encoding="utf-8", errors="ignore")
            except OSError:
                continue
            for i, line in enumerate(text.splitlines(), 1):
                if any(n in line for n in needles):
                    hits.append(f"{p}:{i}")
    return hits


# ----------------------------------------------------------------------------------------------
# Сверка silver (до/после C4, C5): скрипт для spark-submit и разбор вывода
# ----------------------------------------------------------------------------------------------
SILVER_TABLES = ["papers", "repos", "releases", "code_events", "software_records"]
SILVER_STATS_SCRIPT = '''
import sys
sys.path.insert(0, "/opt/spark/jobs")
from common import get_spark
spark = get_spark("scipulse-bench-silver-stats")
spark.sparkContext.setLogLevel("ERROR")
for t in %(tables)r:
    try:
        # to_json(struct(*)): xxhash64(*) rejects map columns, and silver.papers has them.
        r = spark.sql("SELECT count(*) AS n, CAST(coalesce(sum(CAST(xxhash64(to_json(struct(*))) AS DECIMAL(38,0))), 0) AS STRING) AS h "
                      "FROM lake.silver." + t).collect()[0]
        print("CHK %%s %%d %%s" %% (t, r["n"], r["h"]))
    except Exception as exc:
        print("CHK %%s ERROR %%s %%s" %% (t, type(exc).__name__, str(exc)[:200].replace("\\n", " ")))
spark.stop()
''' % {"tables": SILVER_TABLES}


def parse_chk_lines(text: str) -> dict[str, tuple[int, str]]:
    """'CHK <table> <count> <hash>' -> {table: (count, hash)}; ERROR-строки пропускаются."""
    out: dict[str, tuple[int, str]] = {}
    for line in text.splitlines():
        parts = line.strip().split()
        if len(parts) == 4 and parts[0] == "CHK" and parts[2].isdigit():
            out[parts[1]] = (int(parts[2]), parts[3])
    return out


def stats_equal(before: dict, after: dict) -> list[str]:
    """Различия двух снимков silver (пусто = идентичны). Пустой снимок - ошибка, а не «равно»."""
    if not before or not after:
        return ["снимок silver пуст (ошибка чтения)"]
    diffs = []
    for t in sorted(set(before) | set(after)):
        if before.get(t) != after.get(t):
            diffs.append(f"{t}: {before.get(t)} -> {after.get(t)}")
    return diffs


# ----------------------------------------------------------------------------------------------
# Окружение и HTTP
# ----------------------------------------------------------------------------------------------
def load_env(path: str = ".env") -> dict[str, str]:
    """Простой разбор .env (KEY=VALUE, без подстановок); значения не логируются."""
    env: dict[str, str] = {}
    p = Path(path)
    if not p.exists():
        return env
    for line in p.read_text(encoding="utf-8", errors="ignore").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        env[k.strip()] = v.strip().strip('"').strip("'")
    return env


def http_json(method: str, url: str, payload: Optional[dict] = None, headers: Optional[dict] = None,
              timeout: float = 10.0) -> tuple[int, Any]:
    h = {"Accept": "application/json", **(headers or {})}
    data = None
    if payload is not None:
        data = json.dumps(payload).encode()
        h["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=h, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            return resp.status, (json.loads(raw) if raw.strip() else None)
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            return exc.code, json.loads(raw)
        except ValueError:
            return exc.code, raw


def http_text(url: str, timeout: float = 10.0) -> str:
    with urllib.request.urlopen(url, timeout=timeout) as resp:
        return resp.read().decode("utf-8", errors="replace")


class ClickHouse:
    """Минимальный HTTP-клиент ClickHouse. Пароль идёт в Authorization и никогда не печатается."""

    def __init__(self, url: str, user: str, password: str, database: str = "scipulse"):
        self.url, self.user, self.password, self.database = url.rstrip("/"), user, password, database

    def query(self, sql: str, timeout: float = 30.0) -> str:
        qs = urllib.parse.urlencode({"database": self.database})
        token = base64.b64encode(f"{self.user}:{self.password}".encode()).decode()
        req = urllib.request.Request(f"{self.url}/?{qs}", data=sql.encode(), method="POST",
                                     headers={"Authorization": f"Basic {token}"})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.read().decode("utf-8", errors="replace")
        except urllib.error.HTTPError as exc:
            raise RuntimeError(f"ClickHouse HTTP {exc.code}: {exc.read().decode(errors='replace')[:300]}") from None


def prom_instant(prom_url: str, expr: str, timeout: float = 10.0) -> Optional[float]:
    url = f"{prom_url.rstrip('/')}/api/v1/query?" + urllib.parse.urlencode({"query": expr})
    status, body = http_json("GET", url, timeout=timeout)
    return parse_prom_vector(body) if status == 200 else None


def lag_expr(group: str = LAG_GROUP) -> str:
    # clamp_min: kafka-exporter reports -1 for a partition without a committed offset.
    return f'sum(clamp_min(kafka_consumergroup_lag{{consumergroup="{group}"}}, 0))'


def run(cmd: list[str], timeout: Optional[float] = None, input_text: Optional[str] = None) -> subprocess.CompletedProcess:
    """Запуск внешней команды; docker-команды проходят assert_safe_docker."""
    if cmd and cmd[0] == "docker":
        assert_safe_docker(cmd)
    return subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, input=input_text,
                          encoding="utf-8", errors="replace")


def ch_from_env(args_url: str, env: dict[str, str]) -> ClickHouse:
    user = os.environ.get("CLICKHOUSE_USER") or env.get("CLICKHOUSE_USER", "default")
    password = os.environ.get("CLICKHOUSE_PASSWORD") or env.get("CLICKHOUSE_PASSWORD", "")
    db = os.environ.get("CLICKHOUSE_DB") or env.get("CLICKHOUSE_DB", "scipulse")
    return ClickHouse(args_url, user, password, db)
