"""Относительные ссылки README.md и docs/report.md ведут на существующие файлы (S6-D)."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
DOCS = [REPO_ROOT / "README.md", REPO_ROOT / "docs" / "report.md"]
LINK = re.compile(r"\]\(([^)\s]+)\)")


def _links(doc: Path) -> list[str]:
    out = []
    for target in LINK.findall(doc.read_text(encoding="utf-8")):
        if re.match(r"^[a-z]+:", target) or target.startswith("#"):
            continue
        out.append(target.split("#")[0])
    return out


@pytest.mark.parametrize("doc", DOCS, ids=lambda p: p.name)
def test_relative_links_exist(doc: Path) -> None:
    links = _links(doc)
    assert links
    missing = [l for l in links if not (doc.parent / l).exists()]
    assert not missing, f"{doc.name}: битые ссылки {missing}"


def test_report_fits_two_pages() -> None:
    assert len((REPO_ROOT / "docs" / "report.md").read_text(encoding="utf-8").splitlines()) <= 110


def test_readme_mentions_required_env_and_ci() -> None:
    text = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
    for needle in ("AIRFLOW_FERNET_KEY", "AIRFLOW_JWT_SECRET", "scripts/check_env.py", "workflow_dispatch"):
        assert needle in text
