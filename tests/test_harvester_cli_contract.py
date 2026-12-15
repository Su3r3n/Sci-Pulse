"""
Чёрный ящик CLI harvester (Волна 2 / S3, контракт docs/plans/wave2-plan.md, раздел 2):

    harvester [run] [--once] [--offline] [--sources a,b] [--until RFC3339] [--lock-wait 40m]
    источники: openalex,arxiv,inspire,github,gharchive,zenodo; коды выхода: 0 успех, 1 любая ошибка.
    --until в --offline игнорируется (R6).

Бинарник собирается один раз из services/harvester-go (GOWORK=off). Сеть не нужна: Kafka и Schema
Registry указывают на закрытый порт, поэтому офлайн-проход падает на отправке, и по логам видно,
дошёл ли он до источника (а не был пропущен из-за --until).
"""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
HARVESTER = REPO_ROOT / "services" / "harvester-go"

pytestmark = pytest.mark.skipif(shutil.which("go") is None, reason="Go toolchain not installed")

KNOWN = ["openalex", "arxiv", "inspire", "github", "gharchive", "zenodo"]


@pytest.fixture(scope="module")
def binary(tmp_path_factory) -> Path:
    out = tmp_path_factory.mktemp("bin") / "harvester"
    res = subprocess.run(
        ["go", "build", "-o", str(out), "./cmd/harvester"],
        cwd=HARVESTER, env={**os.environ, "GOWORK": "off"}, capture_output=True, text=True, timeout=600,
    )
    assert res.returncode == 0, res.stderr[-2000:]
    return out


def _run(binary: Path, *args: str, timeout: int = 60) -> subprocess.CompletedProcess:
    env = {
        **os.environ,
        "KAFKA_BROKERS": "127.0.0.1:1",
        "KAFKA_DELIVERY_TIMEOUT": "3s",
        "SCHEMA_REGISTRY_URL": "http://127.0.0.1:1",
        "HARVESTER_METRICS_ADDR": "127.0.0.1:0",
        "HARVESTER_CACHE_DIR": str(REPO_ROOT / "data" / "cache"),
        "HARVESTER_DB_DSN": "",
        "DATABASE_URL": "",
    }
    return subprocess.run([str(binary), *args], cwd=REPO_ROOT, env=env, capture_output=True, text=True,
                          timeout=timeout)


@pytest.mark.parametrize("sources", ["foo", "openalex,foo", "OpenAlex", "arxiv,,bogus"])
def test_unknown_source_exits_1(binary: Path, sources: str) -> None:
    res = _run(binary, "--once", "--offline", "--sources", sources)
    assert res.returncode == 1, (res.returncode, res.stderr[-500:])
    assert "source" in res.stderr.lower()


def test_empty_sources_exits_1(binary: Path) -> None:
    res = _run(binary, "--once", "--offline", "--sources", "")
    assert res.returncode == 1, (res.returncode, res.stderr[-500:])


@pytest.mark.parametrize("name", KNOWN)
def test_known_source_names_pass_validation(binary: Path, name: str) -> None:
    # Ошибка валидации имени («unknown source») недопустима для шести имён из контракта.
    # Сам проход может упасть (нет Kafka / источник ещё не реализован), это здесь не проверяется.
    res = _run(binary, "--once", "--offline", "--sources", name)
    assert "unknown source" not in res.stderr, res.stderr[-500:]


@pytest.mark.parametrize("until", ["yesterday", "2026-12-01", "2026-12-01 10:00:00", "2026-12-01T10:00:00"])
def test_until_not_rfc3339_is_error(binary: Path, until: str) -> None:
    res = _run(binary, "--once", "--sources", "openalex", "--until", until)
    assert res.returncode != 0
    assert "until" in res.stderr.lower(), res.stderr[-500:]


@pytest.mark.parametrize("until", ["2099-01-01T00:00:00Z", "2026-12-01T10:00:00+03:00"])
def test_offline_ignores_until(binary: Path, until: str) -> None:
    # В офлайне курсоров нет, а --until игнорируется: проход обязан дойти до отправки пачки
    # (и упасть на закрытом Schema Registry), а не пропустить источник.
    res = _run(binary, "--once", "--offline", "--sources", "openalex", "--until", until)
    out = res.stdout + res.stderr
    assert "source skipped" not in out, out[-1500:]
    assert "produce batch" in out or "raw.papers.openalex" in out, out[-1500:]
    assert res.returncode == 1  # отправка невозможна: Kafka/SR недоступны


def test_bad_lock_wait_is_error(binary: Path) -> None:
    res = _run(binary, "--once", "--offline", "--sources", "openalex", "--lock-wait", "forty")
    assert res.returncode != 0


def test_unknown_subcommand_exits_1(binary: Path) -> None:
    res = _run(binary, "frobnicate")
    assert res.returncode == 1


def test_online_without_state_db_exits_1(binary: Path) -> None:
    # Вне --offline курсоры и лок живут в Postgres; без DSN — ошибка с кодом 1, а не тихий проход.
    res = _run(binary, "--once", "--sources", "openalex")
    assert res.returncode == 1, (res.returncode, res.stderr[-500:])
