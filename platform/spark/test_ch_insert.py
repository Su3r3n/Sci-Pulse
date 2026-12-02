"""ch_insert_json: rows (incl. Array columns) go to ClickHouse as JSONEachRow over HTTP."""

import json
from types import SimpleNamespace

import pytest

pytest.importorskip("pyspark")  # common.py imports pyspark at module level
import common  # noqa: E402


def test_posts_jsoneachrow_with_arrays(monkeypatch):
    seen = {}

    def fake_post(url, params=None, data=None, auth=None, timeout=None):
        seen.update(url=url, params=params, data=data, auth=auth)
        return SimpleNamespace(ok=True, status_code=200, text="")

    monkeypatch.setattr(common.requests, "post", fake_post)
    monkeypatch.setenv("CLICKHOUSE_HOST", "ch")
    rows = [
        {"project_slug": "root", "top_institutions": []},
        {"project_slug": "rucio", "top_institutions": ["CERN"]},
    ]
    assert common.ch_insert_json("dm_hep_software_impact_stage", rows) == 2
    assert seen["url"] == "http://ch:8123/"
    assert seen["params"]["query"] == "INSERT INTO dm_hep_software_impact_stage FORMAT JSONEachRow"
    lines = seen["data"].decode().splitlines()
    assert [json.loads(l) for l in lines] == rows


def test_empty_rows_is_noop(monkeypatch):
    monkeypatch.setattr(common.requests, "post", lambda *a, **k: pytest.fail("must not call ClickHouse"))
    assert common.ch_insert_json("t", []) == 0


def test_http_error_raises(monkeypatch):
    monkeypatch.setattr(common.requests, "post", lambda *a, **k: SimpleNamespace(ok=False, status_code=500, text="boom"))
    with pytest.raises(RuntimeError, match="500"):
        common.ch_insert_json("t", [{"a": 1}])
