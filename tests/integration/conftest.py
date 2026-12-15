"""Интеграционные проверки на живом стенде (песочница, docker-compose профиль core).

Запускаются только при INTEGRATION=1 и доступном ClickHouse HTTP (127.0.0.1:8123 по умолчанию,
переопределяется CH_IT_HOST / CH_IT_PORT). Иначе все тесты каталога пропускаются с причиной.
"""

from __future__ import annotations

import os
import socket

import pytest

from .chclient import CH_HOST, CH_PORT


def pytest_configure(config):
    config.addinivalue_line("markers", "integration: живой стенд; нужен INTEGRATION=1 и поднятый сервис")


def _ch_reachable() -> bool:
    try:
        with socket.create_connection((CH_HOST, CH_PORT), timeout=2):
            return True
    except OSError:
        return False


def pytest_collection_modifyitems(config, items):
    here = os.path.dirname(__file__)
    ours = [it for it in items if str(it.fspath).startswith(here)]
    if not ours:
        return
    if os.environ.get("INTEGRATION") != "1":
        reason = "интеграционные тесты: задайте INTEGRATION=1 (и поднимите docker compose --profile core)"
    elif not _ch_reachable():
        reason = f"интеграционные тесты: ClickHouse HTTP {CH_HOST}:{CH_PORT} недоступен"
    else:
        return
    for it in ours:
        it.add_marker(pytest.mark.skip(reason=reason))
