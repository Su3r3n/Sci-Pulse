"""Мини-клиент ClickHouse HTTP для интеграционных тестов (urllib, без зависимостей)."""

from __future__ import annotations

import base64
import json
import os
import urllib.error
import urllib.parse
import urllib.request

CH_HOST = os.environ.get("CH_IT_HOST", "127.0.0.1")
CH_PORT = int(os.environ.get("CH_IT_PORT", "8123"))

# Пароли по умолчанию из docker-compose.yml / platform/clickhouse/init.sh / .env.example.
SPARK_USER = ("spark_writer", os.environ.get("CLICKHOUSE_SPARK_PASSWORD", "spark_writer_dev_pass"))
GRAFANA_USER = ("grafana_ro", os.environ.get("CLICKHOUSE_GRAFANA_PASSWORD", "grafana_ro_dev_pass"))
ADMIN_USER = ("default", os.environ.get("CLICKHOUSE_PASSWORD", ""))


class CHError(Exception):
    def __init__(self, status: int, body: str):
        super().__init__(f"HTTP {status}: {body[:500]}")
        self.status = status
        self.body = body


def ch(sql: str, user=ADMIN_USER, settings: dict | None = None, headers: dict | None = None) -> str:
    """POST запрос в ClickHouse HTTP; только Basic-авторизация. Ошибка -> CHError(status, body)."""
    params = {"database": "scipulse", **(settings or {})}
    url = f"http://{CH_HOST}:{CH_PORT}/?" + urllib.parse.urlencode(params)
    token = base64.b64encode(f"{user[0]}:{user[1]}".encode()).decode()
    hdrs = {"Authorization": f"Basic {token}", **(headers or {})}
    req = urllib.request.Request(url, data=sql.encode("utf-8"), method="POST", headers=hdrs)
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(req, timeout=30) as resp:
            return resp.read().decode("utf-8")
    except urllib.error.HTTPError as exc:
        raise CHError(exc.code, exc.read().decode("utf-8", "replace")) from None


def ch_rows(sql: str, user=ADMIN_USER, settings: dict | None = None) -> list[dict]:
    out = ch(sql + " FORMAT JSONEachRow", user=user, settings=settings)
    return [json.loads(ln) for ln in out.splitlines() if ln.strip()]
