"""S4 / срез 1: обвязка вокруг C4, C5, P5 (docs/plans/wave2-s4-spec-part1.md, разделы 1, 2, 3).

Статические проверки без Docker и сети: значение по умолчанию DQ_SILVER_SUITES, переменные compose,
строки github/zenodo в docs/sources.md, фикстуры K3 в data/cache/{github,zenodo}.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parent.parent


def test_steps_sh_default_dq_silver_suites():
    # S4 срез 2 (wave2-s4-spec-part2.md, раздел 5): по умолчанию добавлен silver_links.
    text = (ROOT / "platform" / "etl" / "steps.sh").read_text(encoding="utf-8")
    assert "${DQ_SILVER_SUITES:-silver_papers,silver_code,silver_links}" in text


def test_steps_sh_link_entities_has_no_skip_branch():
    text = (ROOT / "platform" / "etl" / "steps.sh").read_text(encoding="utf-8")
    start = text.find("step_link_entities() {")
    assert start >= 0, "step_link_entities is missing"
    nxt = text.find("\nstep_", start + 1)
    chunk = text[start: nxt if nxt > 0 else len(text)]
    assert "skip" not in chunk and "spark_job" in chunk and "link_entities.py" in chunk


@pytest.fixture(scope="module")
def compose():
    return yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))


def test_compose_spark_env_has_schema_registry_url(compose):
    assert "SCHEMA_REGISTRY_URL" in compose["x-spark-env"]


def test_compose_harvester_passes_github_token_without_value(compose):
    env = compose["services"]["harvester"]["environment"]
    env = env if isinstance(env, dict) else dict(e.split("=", 1) for e in env)
    assert env.get("GITHUB_TOKEN") == "${GITHUB_TOKEN:-}"


def test_sources_md_has_github_and_zenodo_rows_and_gharchive_s6():
    text = (ROOT / "docs" / "sources.md").read_text(encoding="utf-8")
    rows = [line for line in text.splitlines() if line.startswith("|")]
    gh = [r for r in rows if re.match(r"\|\s*`github`\s*\|", r)]
    zen = [r for r in rows if re.match(r"\|\s*`zenodo`\s*\|", r)]
    assert gh and zen, "github and zenodo need their own rows"
    for r in gh + zen:
        assert "не реализовано" not in r and "unsupported source" not in r, r
    # S6-C6: gharchive is implemented; its row documents the endpoint instead of the "S6" placeholder.
    gha = [r for r in rows if "`gharchive`" in r]
    assert gha and any("GHARCHIVE_BASE_URL" in r for r in gha)
    assert all("unsupported source" not in r for r in gha)


GITHUB = ROOT / "data" / "cache" / "github"
ZENODO = ROOT / "data" / "cache" / "zenodo"


def _load(p: Path):
    return json.loads(p.read_text(encoding="utf-8"))


def test_k3_github_fixtures_follow_api_shapes():
    repo = _load(next(GITHUB.glob("01_repo_*.json")))
    assert re.fullmatch(r"[\w.-]+/[\w.-]+", repo["full_name"])
    for k in ("stargazers_count", "forks_count", "open_issues_count", "archived", "pushed_at"):
        assert k in repo
    rels = _load(next(GITHUB.glob("02_releases_*.json")))
    assert isinstance(rels, list) and len(rels) >= 2
    assert all(re.search(r"/repos/[^/]+/[^/]+/releases/", r["url"]) for r in rels)
    assert any(r["published_at"] is None and r["draft"] for r in rels), "a draft release is needed"
    assert _load(GITHUB / "03_not_found.json")["message"] == "Not Found"
    with pytest.raises(json.JSONDecodeError):
        _load(GITHUB / "04_corrupt.json")


def test_k3_zenodo_fixtures_follow_api_shapes():
    hits = _load(ZENODO / "01_records.json")["hits"]["hits"]
    assert len(hits) >= 2
    gh = [h for h in hits if any("github.com/" in ri["identifier"] for ri in h["metadata"].get("related_identifiers", []))]
    assert gh and len(gh) < len(hits), "one hit with and one without a GitHub link"
    inv = _load(ZENODO / "02_invalid_records.json")["hits"]["hits"]
    assert any(not h.get("doi") for h in inv) and any(not h["metadata"].get("title") for h in inv)
    with pytest.raises(json.JSONDecodeError):
        _load(ZENODO / "03_corrupt.json")


# ---------------------------------------------------------------- S4 срез 3 (wave2-s4-spec-part3.md, раздел 5)

BACKFILL_VOLUME = "./data/backfill:/opt/airflow/data/backfill:ro"


def test_compose_backfill_volume_where_cache_is_mounted(compose):
    with_cache = [
        name for name, svc in compose["services"].items()
        if "./data/cache:/opt/airflow/data/cache" in (svc.get("volumes") or [])
    ]
    assert with_cache, "no service mounts ./data/cache:/opt/airflow/data/cache"
    for name in with_cache:
        assert BACKFILL_VOLUME in compose["services"][name]["volumes"], name
    for name in ("airflow-scheduler", "airflow-dag-processor", "airflow-api-server"):
        if name in compose["services"]:
            assert name in with_cache, f"{name}: no ./data/cache mount"


def test_gitignore_ignores_backfill_but_keeps_gitkeep():
    lines = (ROOT / ".gitignore").read_text(encoding="utf-8").splitlines()
    assert "data/backfill/*" in lines
    assert "!data/backfill/.gitkeep" in lines
    assert (ROOT / "data" / "backfill" / ".gitkeep").exists()
