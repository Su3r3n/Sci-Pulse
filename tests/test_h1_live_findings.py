"""
H1, живой прогон 2026-12-14 (Ubuntu): находки, которые видны только на запущенном стеке.
Docker для тестов не нужен: проверяется текст скрипта и docker-compose.yml.

1. Гонка в scripts/h1_live_check.sh. Сразу после `up --wait` DAG ещё не были в базе Airflow: `dags unpause scipulse_etl` ответил
«No paused DAGs were found» с кодом 0, затем DAG создался на паузе, и запущенный прогон висел в queued
все 40 минут ожидания.
2. airflow-api-server на 768m работал у самого лимита (~690 МБ анонимной памяти, кэш файлов выдавлен):
Execution API отвечал задачам по 10-24 с, клиент Task SDK исчерпал повторы, dq_silver упал с пустым логом.
"""

from __future__ import annotations

import re
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
SCRIPT = REPO_ROOT / "scripts" / "h1_live_check.sh"
COMPOSE = REPO_ROOT / "docker-compose.yml"


def _text() -> str:
    return SCRIPT.read_text(encoding="utf-8")


def test_script_is_valid_bash() -> None:
    subprocess.run(["bash", "-n", str(SCRIPT)], check=True)


def test_waits_for_dags_before_import_and_trigger_steps() -> None:
    """До шага 09 есть цикл ожидания, пока все четыре DAG появятся в `airflow dags list`."""
    text = _text()
    wait = re.search(r"for i in \$\(seq 1 \d+\); do\n(?:.*\n)*?.*airflow dags list.*\n(?:.*\n)*?done", text)
    assert wait, "нет цикла ожидания DAG после up"
    assert wait.start() < text.index("step 09_dag_import_errors")
    assert wait.start() > text.index("step 08_up_full")
    for dag in ("scipulse_etl", "iceberg_maintenance", "backfill_openalex", "dlq_replay"):
        assert dag in text.split("step 09_dag_import_errors")[0].split("step 08_up_full")[1]


def test_trigger_checks_unpause_took_effect() -> None:
    """Шаг 13 проверяет is_paused False между unpause и trigger."""
    line = next(l for l in _text().splitlines() if l.lstrip().startswith("step 13_trigger_etl"))
    unpause, check, trigger = (line.index(s) for s in ("dags unpause", "is_paused +False", "dags trigger"))
    assert unpause < check < trigger


def test_seeds_registry_after_up_and_before_etl() -> None:
    """Решение владельца 2026-12-15: скрипт сидит реестр, иначе связывание и витрина влияния пустые."""
    text = _text()
    seed = text.index("step 12a_seed_registry")
    assert text.index("step 08_up_full") < seed < text.index("step 13_trigger_etl")
    assert "/r/seed_registry.py" in text[seed:seed + 400]
    assert "echo" not in text[text.index("REG_KEY="):seed], "ключ реестра не печатается"


def test_airflow_api_server_has_memory_headroom() -> None:
    """Наблюдаемые 690 MiB должны занимать не больше 75 % mem_limit (как L5 для JVM-сервисов)."""
    yaml = pytest.importorskip("yaml")
    limit = str(yaml.safe_load(COMPOSE.read_text(encoding="utf-8"))["services"]["airflow-api-server"]["mem_limit"])
    m = re.fullmatch(r"(\d+)([mg])", limit.strip().lower())
    assert m, f"unparseable mem_limit {limit!r}"
    mib = int(m.group(1)) * (1024 if m.group(2) == "g" else 1)
    assert 690 <= 0.75 * mib, f"airflow-api-server: mem_limit {mib} MiB, observed 690 MiB; raise mem_limit"
