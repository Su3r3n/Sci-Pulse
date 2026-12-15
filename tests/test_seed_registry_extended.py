"""reference/seed_registry.py: базовый сид §4.3 и --extended (набор для оценки связывания, H3).

Реестр подменён словарём в памяти (функция call), сеть не нужна.
"""
from __future__ import annotations

import importlib.util
import re
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]


def _load():
    spec = importlib.util.spec_from_file_location("seed_registry_ext", REPO_ROOT / "reference" / "seed_registry.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules["seed_registry_ext"] = mod
    spec.loader.exec_module(mod)
    return mod


class FakeRegistry:
    """Минимальная модель API реестра: projects, repos, institutions, связи проект-институт."""

    def __init__(self):
        self.projects: dict[int, dict] = {}
        self.repos: set[tuple[int, str]] = set()
        self.institutions: dict[int, str] = {}
        self.links: set[tuple[int, int]] = set()
        self.calls: list[tuple[str, str]] = []

    def call(self, method, path, body=None):
        self.calls.append((method, path))
        if method == "POST" and path == "/api/v1/projects":
            if any(p["slug"] == body["slug"] for p in self.projects.values()):
                return 409, "conflict"
            pid = len(self.projects) + 1
            self.projects[pid] = dict(body, id=pid)
            return 201, {"id": pid}
        if method == "GET" and path.startswith("/api/v1/projects?"):
            return 200, {"items": list(self.projects.values()), "next_cursor": None}
        m = re.fullmatch(r"/api/v1/projects/(\d+)", path)
        if method == "PATCH" and m:
            self.projects[int(m[1])].update(body)
            return 200, self.projects[int(m[1])]
        m = re.fullmatch(r"/api/v1/projects/(\d+)/repos", path)
        if method == "POST" and m:
            key = (int(m[1]), body["github_full_name"])
            if key in self.repos:
                return 409, "conflict"
            self.repos.add(key)
            return 201, {"id": len(self.repos)}
        if method == "GET" and path == "/api/v1/institutions":
            return 200, [{"id": i, "name": n} for i, n in self.institutions.items()]
        if method == "POST" and path == "/api/v1/institutions":
            if body["name"] in self.institutions.values():
                return 409, "conflict"
            iid = len(self.institutions) + 1
            self.institutions[iid] = body["name"]
            return 201, {"id": iid, "name": body["name"]}
        m = re.fullmatch(r"/api/v1/projects/(\d+)/institutions/(\d+)", path)
        if method == "PUT" and m:
            self.links.add((int(m[1]), int(m[2])))
            return 204, None
        raise AssertionError(f"unexpected call {method} {path}")


def _run(seed, reg, argv):
    seed.call = reg.call
    return seed.main(argv)


def test_base_seed_is_section_4_3_with_narrow_keywords():
    seed = _load()
    assert {p["slug"]: p["repos"] for p in seed.PROJECTS} == {
        "root": [("root-project/root", True)],
        "rucio": [("rucio/rucio", True)],
        "xrootd": [("xrootd/xrootd", True)],
    }
    for p in seed.PROJECTS + seed.EXTRA_PROJECTS:
        # topics попадают в полнотекстовый запрос INSPIRE: пустые, чтобы запрос проекта не находил всё подряд.
        assert p["topics"] == [], p["slug"]
        assert p["keywords"], p["slug"]
        assert not {"HEP", "C++", "hep-ex"} & set(p["keywords"]), p["slug"]


def test_extended_projects_are_valid():
    seed = _load()
    slugs = [p["slug"] for p in seed.PROJECTS + seed.EXTRA_PROJECTS]
    assert len(slugs) == len(set(slugs)) == 17
    repos = [r for p in seed.PROJECTS + seed.EXTRA_PROJECTS for r, _ in p["repos"]]
    assert len(repos) == len(set(r.lower() for r in repos))
    for p in seed.EXTRA_PROJECTS:
        assert re.fullmatch(r"[a-z0-9][a-z0-9-]{1,62}", p["slug"])
        assert 1 <= p["priority"] <= 5
        assert [primary for _, primary in p["repos"]].count(True) == 1
        for repo, _ in p["repos"]:
            assert re.fullmatch(r"[A-Za-z0-9-]+/[A-Za-z0-9._-]+", repo), repo


def test_default_run_seeds_only_base_projects_with_institutions():
    seed, reg = _load(), FakeRegistry()
    assert _run(seed, reg, []) == 0
    assert sorted(p["slug"] for p in reg.projects.values()) == ["root", "rucio", "xrootd"]
    assert sorted(reg.institutions.values()) == ["CERN", "Fermilab", "SLAC"]
    assert len(reg.links) == 4  # root: CERN, Fermilab; rucio: CERN; xrootd: SLAC


def test_extended_run_adds_projects_and_shares_institutions():
    seed, reg = _load(), FakeRegistry()
    assert _run(seed, reg, ["--extended"]) == 0
    assert len(reg.projects) == 17
    assert len(reg.repos) == 17
    names = list(reg.institutions.values())
    assert len(names) == len(set(names)), "one institution record per name"
    assert "CERN" in names and "Princeton U." in names
    want_links = sum(len(p["institutions"]) for p in seed.PROJECTS + seed.EXTRA_PROJECTS)
    assert len(reg.links) == want_links


def test_rerun_updates_existing_project_and_is_idempotent():
    seed, reg = _load(), FakeRegistry()
    # Реестр со старым сидом: широкие ключевые слова и тематики.
    reg.projects[1] = {"id": 1, "slug": "root", "name": "ROOT", "keywords": ["ROOT", "C++", "HEP"],
                       "topics": ["hep-ex", "physics.data-an"], "priority": 1}
    reg.repos.add((1, "root-project/root"))
    assert _run(seed, reg, []) == 0
    assert reg.projects[1]["keywords"] == ["ROOT"] and reg.projects[1]["topics"] == []
    assert ("PATCH", "/api/v1/projects/1") in reg.calls
    before = (dict(reg.projects), set(reg.repos), dict(reg.institutions), set(reg.links))
    assert _run(seed, reg, ["--extended"]) == 0
    assert _run(seed, reg, ["--extended"]) == 0
    assert len(reg.projects) == 17 and len(reg.institutions) == len(set(reg.institutions.values()))
    assert set(before[3]) <= reg.links


def test_unknown_argument_is_rejected(capsys):
    seed, reg = _load(), FakeRegistry()
    assert _run(seed, reg, ["--extend"]) == 2
    assert reg.calls == []
    assert "--extended" in capsys.readouterr().err


def test_project_names_are_not_common_words():
    """R3 ищет имя проекта целым словом без учёта регистра: имя-омоним даёт ложные связи (H3: ACTS, Combine)."""
    seed = _load()
    prose = ("a new feeble interaction acts as a portal; the target acts as a moderator; "
             "it is impossible to combine the results; our derivations combine the Ward identity")
    for p in seed.PROJECTS + seed.EXTRA_PROJECTS:
        hit = re.search(r"(?<![\w-])" + re.escape(p["name"]) + r"(?![\w-])", prose, re.IGNORECASE)
        assert hit is None, f"{p['slug']}: name {p['name']!r} matches ordinary prose"
