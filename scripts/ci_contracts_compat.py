#!/usr/bin/env python3
"""CI S3-1: совместимость contracts/*.avsc с версиями из базы сравнения через Schema Registry.

Для каждой схемы, которая есть в базе сравнения (git ref): регистрируем базовую версию под каждым её
subject-ом (список берётся из scripts/init_registry.sh), ставим FULL (BACKWARD+FORWARD) и вызываем
POST /compatibility/subjects/<subject>/versions/latest для текущей версии из рабочего дерева.
Схема без базы (новый файл) пропускается. Несовместимость или ошибка SR: код выхода 1 / 2.

Только стандартная библиотека. Пример:
    python scripts/ci_contracts_compat.py --sr-url http://127.0.0.1:8081 --base-ref origin/main --fallback-ref HEAD~1
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import urllib.error
import urllib.request
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
CONTENT_TYPE = "application/vnd.schemaregistry.v1+json"
# FULL = BACKWARD + FORWARD: BACKWARD сам пропускает удаление поля (ТЗ §10.3 S3-1 требует красный CI).
# Режим меняется только в CI-реестре; на стенде subject-ы остаются BACKWARD.
COMPAT_MODE = "FULL"
ZERO_SHA = re.compile(r"^0+$")


class RegistryError(Exception):
    """Schema Registry недоступен или ответил не так, как ожидалось (код выхода 2)."""


def parse_register_subjects(script_text: str) -> list[tuple[str, str]]:
    """Пары (subject, файл схемы) из строк `register_subject "<subject>" "<file>"` init_registry.sh."""
    return re.findall(r'^register_subject\s+"([^"]+)"\s+"([^"]+)"', script_text, re.M)


def subjects_by_file(pairs: list[tuple[str, str]]) -> dict[str, list[str]]:
    out: dict[str, list[str]] = {}
    for subject, fname in pairs:
        out.setdefault(fname, []).append(subject)
    return out


def build_payload(schema_text: str) -> bytes:
    """Тело запроса SR: схема как строка (канонический JSON)."""
    canonical = json.dumps(json.loads(schema_text), separators=(",", ":"), ensure_ascii=False)
    return json.dumps({"schema": canonical}).encode("utf-8")


def parse_compat_response(status: int, body: str) -> tuple[bool, list[str]]:
    """Разбор ответа POST /compatibility/...: (совместимо, сообщения). Любой иной ответ: RegistryError."""
    try:
        data = json.loads(body) if body.strip() else {}
    except json.JSONDecodeError as exc:
        raise RegistryError(f"ответ SR не JSON (HTTP {status}): {body[:200]!r}") from exc
    if not isinstance(data, dict):
        raise RegistryError(f"неожиданный ответ SR (HTTP {status}): {body[:200]!r}")
    if status != 200 or "error_code" in data:
        raise RegistryError(f"SR вернул ошибку (HTTP {status}): {data.get('message', body[:200])}")
    if not isinstance(data.get("is_compatible"), bool):
        raise RegistryError(f"в ответе SR нет булева is_compatible: {body[:200]!r}")
    msgs = data.get("messages") or []
    return data["is_compatible"], [str(m) for m in msgs]


def pick_base_ref(candidates: list[str], exists) -> str | None:
    """Первый существующий ref; пустые значения и нулевой SHA (новая ветка в push) пропускаются."""
    for ref in candidates:
        if ref and not ZERO_SHA.match(ref) and exists(ref):
            return ref
    return None


def _http(method: str, url: str, data: bytes | None = None) -> tuple[int, str]:
    req = urllib.request.Request(url, data=data, method=method, headers={"Content-Type": CONTENT_TYPE})
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, resp.read().decode("utf-8")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", "replace")
    except (urllib.error.URLError, OSError) as exc:
        raise RegistryError(f"Schema Registry недоступен ({url}): {exc}") from exc


def _git(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(["git", *args], cwd=REPO_ROOT, capture_output=True, text=True, encoding="utf-8")


def _ref_exists(ref: str) -> bool:
    return _git("rev-parse", "--verify", "--quiet", f"{ref}^{{commit}}").returncode == 0


def _base_schema(ref: str, fname: str) -> str | None:
    res = _git("show", f"{ref}:contracts/{fname}")
    return res.stdout if res.returncode == 0 else None


def check(sr_url: str, base_ref: str, contracts_dir: Path, pairs: list[tuple[str, str]]) -> tuple[list[str], list[str]]:
    """Возвращает (нарушения, пропущенные файлы)."""
    problems: list[str] = []
    skipped: list[str] = []
    for fname, subjects in subjects_by_file(pairs).items():
        current_path = contracts_dir / fname
        if not current_path.is_file():
            problems.append(f"{fname}: файл схемы из init_registry.sh не найден")
            continue
        base = _base_schema(base_ref, fname)
        if base is None:
            skipped.append(fname)
            print(f"SKIP {fname}: в {base_ref} файла нет (новая схема)")
            continue
        base_payload = build_payload(base)
        cur_payload = build_payload(current_path.read_text(encoding="utf-8"))
        for subject in subjects:
            status, body = _http("PUT", f"{sr_url}/config/{subject}", json.dumps({"compatibility": COMPAT_MODE}).encode())
            if status != 200:
                raise RegistryError(f"PUT /config/{subject}: HTTP {status} {body[:200]}")
            status, body = _http("POST", f"{sr_url}/subjects/{subject}/versions", base_payload)
            if status != 200:
                raise RegistryError(f"регистрация базы {fname} как {subject}: HTTP {status} {body[:200]}")
            status, body = _http("POST", f"{sr_url}/compatibility/subjects/{subject}/versions/latest?verbose=true", cur_payload)
            ok, msgs = parse_compat_response(status, body)
            if ok:
                print(f"OK   {fname} -> {subject}")
            else:
                print(f"FAIL {fname} -> {subject}: {'; '.join(msgs) or 'несовместимо'}")
                problems.append(f"{fname} несовместима с {base_ref} по subject {subject}: {'; '.join(msgs)}")
    return problems, skipped


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--sr-url", default="http://127.0.0.1:8081")
    p.add_argument("--base-ref", action="append", default=[], help="база сравнения; можно несколько, берётся первая существующая")
    p.add_argument("--fallback-ref", default="origin/main")
    p.add_argument("--contracts-dir", type=Path, default=REPO_ROOT / "contracts")
    p.add_argument("--init-script", type=Path, default=REPO_ROOT / "scripts" / "init_registry.sh")
    args = p.parse_args(argv)

    pairs = parse_register_subjects(args.init_script.read_text(encoding="utf-8"))
    if not pairs:
        print("ERROR: в init_registry.sh нет строк register_subject", file=sys.stderr)
        return 2
    base_ref = pick_base_ref([*args.base_ref, args.fallback_ref], _ref_exists)
    if base_ref is None:
        print("SKIP: база сравнения не найдена (первый коммит ветки?)")
        return 0
    print(f"база сравнения: {base_ref}")
    try:
        problems, skipped = check(args.sr_url.rstrip("/"), base_ref, args.contracts_dir, pairs)
    except RegistryError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    for pr in problems:
        print(f"ERROR: {pr}", file=sys.stderr)
    print(f"итого: нарушений {len(problems)}, пропущено файлов {len(skipped)}")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
