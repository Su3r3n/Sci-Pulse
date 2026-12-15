#!/usr/bin/env python3
"""Seed реестра (`make seed`), ТЗ §4.3: ROOT, Rucio, XRootD с их primary-репозиториями.

С флагом --extended добавляются ещё 14 проектов HEP-софта и институты проектов (набор для оценки
связывания, H3: правило R3 требует институт проекта в аффилиации автора, R1 - ссылку на репозиторий реестра).

Идемпотентен и сходится к описанию ниже:
- проект, который уже есть (409), находится через GET /api/v1/projects и обновляется PATCH до полей сида;
- связка репозитория, которая уже есть (409), пропускается;
- институт ищется по имени в GET /api/v1/institutions, иначе создаётся; привязка к проекту (PUT) идемпотентна.

Ключевые слова узкие, тематики (topics) пустые: INSPIRE ищет ключевые слова проекта как фразы по полному
тексту, и слово вроде "HEP" давало ~6000 записей в неделю на проект (H2/H3, 2026-12-15). Тематики INSPIRE
с 2026-12-15 не ищет вовсе, OpenAlex фильтрует по ним как по topics.id. Привязку статьи к проекту тематики
не создают (platform/spark/project_match.py).

Имена институтов записаны так, как INSPIRE пишет аффилиации ("CERN", "Fermilab", "Princeton U."):
R3 ищет имя института целым словом в аффилиации.

Переменные окружения:
  SEED_URL          базовый URL registry (по умолчанию http://127.0.0.1:8080)
  REGISTRY_API_KEY  ключ X-API-Key для записи
"""

import json
import os
import sys
import urllib.error
import urllib.request

BASE = os.environ.get("SEED_URL", "http://127.0.0.1:8080").rstrip("/")
API_KEY = os.environ.get("REGISTRY_API_KEY", "scipulse-registry-dev-key-change-me")

# ТЗ §4.3.
PROJECTS = [
    {
        "slug": "root",
        "name": "ROOT",
        "keywords": ["ROOT"],
        "topics": [],
        "priority": 1,
        "repos": [("root-project/root", True)],
        "institutions": ["CERN", "Fermilab"],
    },
    {
        "slug": "rucio",
        "name": "Rucio",
        "keywords": ["Rucio"],
        "topics": [],
        "priority": 1,
        "repos": [("rucio/rucio", True)],
        "institutions": ["CERN"],
    },
    {
        "slug": "xrootd",
        "name": "XRootD",
        "keywords": ["XRootD"],
        "topics": [],
        "priority": 2,
        "repos": [("xrootd/xrootd", True)],
        "institutions": ["SLAC"],
    },
]

# --extended: набор для оценки связывания (H3). Репозитории проверены на GitHub 2026-12-15 (канонические имена).
EXTRA_PROJECTS = [
    {"slug": "geant4", "name": "Geant4", "keywords": ["Geant4"],
     "repos": [("Geant4/geant4", True)], "institutions": ["CERN", "SLAC"]},
    {"slug": "cmssw", "name": "CMSSW", "keywords": ["CMSSW"],
     "repos": [("cms-sw/cmssw", True)], "institutions": ["CERN", "Fermilab"]},
    {"slug": "pyhf", "name": "pyhf", "keywords": ["pyhf"],
     "repos": [("scikit-hep/pyhf", True)], "institutions": ["CERN", "Wisconsin U., Madison"]},
    {"slug": "uproot", "name": "uproot", "keywords": ["uproot"],
     "repos": [("scikit-hep/uproot", True)], "institutions": ["Princeton U."]},
    {"slug": "awkward", "name": "Awkward Array", "keywords": ["Awkward Array"],
     "repos": [("scikit-hep/awkward", True)], "institutions": ["Princeton U."]},
    {"slug": "coffea", "name": "coffea", "keywords": ["coffea"],
     "repos": [("scikit-hep/coffea", True)], "institutions": ["Fermilab"]},
    # Имена ACTS и Combine не годятся: R3 ищет имя проекта целым словом без учёта регистра, и «acts as», «combine the
    # results» давали ложные связи (H3: 9 из 9 таких кандидатов неверные, docs/benchmarks/links-precision.md).
    {"slug": "combine", "name": "CMS Combine", "keywords": ["CMS Combine", "HiggsAnalysis-CombinedLimit"],
     "repos": [("cms-analysis/HiggsAnalysis-CombinedLimit", True)], "institutions": ["CERN"]},
    {"slug": "acts", "name": "A Common Tracking Software", "keywords": ["A Common Tracking Software", "ACTS tracking"],
     "repos": [("acts-project/acts", True)], "institutions": ["CERN"]},
    {"slug": "hls4ml", "name": "hls4ml", "keywords": ["hls4ml"],
     "repos": [("fastmachinelearning/hls4ml", True)], "institutions": ["Fermilab", "CERN"]},
    {"slug": "delphes", "name": "Delphes", "keywords": ["Delphes"],
     "repos": [("delphes/delphes", True)], "institutions": ["Louvain U."]},
    {"slug": "madanalysis5", "name": "MadAnalysis 5", "keywords": ["MadAnalysis"],
     "repos": [("MadAnalysis/madanalysis5", True)], "institutions": []},
    {"slug": "smodels", "name": "SModelS", "keywords": ["SModelS"],
     "repos": [("SModelS/smodels", True)], "institutions": []},
    {"slug": "zfit", "name": "zfit", "keywords": ["zfit"],
     "repos": [("zfit/zfit", True)], "institutions": ["Zurich U."]},
    {"slug": "hepdata", "name": "HEPData", "keywords": ["HEPData"],
     "repos": [("HEPData/hepdata", True)], "institutions": ["Durham U."]},
]
for _p in EXTRA_PROJECTS:
    _p.setdefault("topics", [])
    _p.setdefault("priority", 3)

PROJECT_FIELDS = ("slug", "name", "keywords", "topics", "priority")


def call(method, path, body=None):
    """Выполняет запрос к registry и возвращает (status, разобранное тело или текст)."""
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(
        BASE + path,
        data=data,
        method=method,
        headers={"Content-Type": "application/json", "X-API-Key": API_KEY},
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            raw = resp.read()
            return resp.status, (json.loads(raw) if raw else None)
    except urllib.error.HTTPError as err:
        return err.code, err.read().decode("utf-8", errors="replace")


def find_project_id(slug):
    """Ищет id проекта по slug, листая GET /api/v1/projects курсором по id."""
    cursor = None
    while True:
        path = "/api/v1/projects?limit=100"
        if cursor is not None:
            path += f"&cursor={cursor}"
        status, body = call("GET", path)
        if status != 200 or not isinstance(body, dict):
            raise RuntimeError(f"list projects failed: HTTP {status} {body}")
        for item in body.get("items", []):
            if item.get("slug") == slug:
                return item["id"]
        cursor = body.get("next_cursor")
        if not cursor:
            return None


def institution_ids():
    """Имя института -> id по GET /api/v1/institutions."""
    status, body = call("GET", "/api/v1/institutions")
    if status != 200 or not isinstance(body, list):
        raise RuntimeError(f"list institutions failed: HTTP {status} {body}")
    return {item["name"]: item["id"] for item in body}


def ensure_institution(name, known):
    """id института: из known, иначе POST (409 - перечитать список). None при ошибке."""
    if name in known:
        return known[name]
    status, body = call("POST", "/api/v1/institutions", {"name": name})
    if status == 201:
        known[name] = body["id"]
        print(f"institution {name}: created (id={body['id']})")
        return body["id"]
    if status == 409:
        known.update(institution_ids())
        if name in known:
            return known[name]
    print(f"institution {name}: HTTP {status} {body}", file=sys.stderr)
    return None


def seed_project(proj, known_institutions):
    """Создаёт или обновляет проект, его репозитории и институты. True, если без ошибок."""
    ok = True
    payload = {k: proj[k] for k in PROJECT_FIELDS}
    status, body = call("POST", "/api/v1/projects", payload)
    if status == 201:
        project_id = body["id"]
        print(f"project {proj['slug']}: created (id={project_id})")
    elif status == 409:
        project_id = find_project_id(proj["slug"])
        if project_id is None:
            print(f"project {proj['slug']}: conflict, but not found in list", file=sys.stderr)
            return False
        status, body = call("PATCH", f"/api/v1/projects/{project_id}", payload)
        if status != 200:
            print(f"project {proj['slug']}: update HTTP {status} {body}", file=sys.stderr)
            return False
        print(f"project {proj['slug']}: exists (id={project_id}), updated")
    else:
        print(f"project {proj['slug']}: HTTP {status} {body}", file=sys.stderr)
        return False

    for repo, is_primary in proj["repos"]:
        status, body = call(
            "POST",
            f"/api/v1/projects/{project_id}/repos",
            {"github_full_name": repo, "is_primary": is_primary},
        )
        if status == 201:
            print(f"  repo {repo}: attached (primary={is_primary})")
        elif status == 409:
            print(f"  repo {repo}: exists")
        else:
            print(f"  repo {repo}: HTTP {status} {body}", file=sys.stderr)
            ok = False

    for name in proj.get("institutions", []):
        inst_id = ensure_institution(name, known_institutions)
        if inst_id is None:
            ok = False
            continue
        status, body = call("PUT", f"/api/v1/projects/{project_id}/institutions/{inst_id}")
        if status == 204:
            print(f"  institution {name}: linked")
        else:
            print(f"  institution {name}: link HTTP {status} {body}", file=sys.stderr)
            ok = False
    return ok


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    unknown = [a for a in argv if a != "--extended"]
    if unknown:
        print(f"usage: seed_registry.py [--extended]; unknown arguments: {' '.join(unknown)}", file=sys.stderr)
        return 2
    projects = PROJECTS + (EXTRA_PROJECTS if "--extended" in argv else [])
    known = institution_ids()
    failed = False
    for proj in projects:
        if not seed_project(proj, known):
            failed = True
    return 1 if failed else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (urllib.error.URLError, OSError) as err:
        print(f"seed failed: registry unreachable at {BASE}: {err}", file=sys.stderr)
        sys.exit(1)
    except RuntimeError as err:
        print(f"seed failed: {err}", file=sys.stderr)
        sys.exit(1)
