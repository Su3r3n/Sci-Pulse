"""docs/contracts.md описывает каждое поле каждой схемы contracts/*.avsc (защита от расхождения, ТЗ §3).

Поле считается описанным, если в разделе `## <контракт>` есть строка таблицы с `имя` в обратных кавычках.
Вложенные записи (Author, Link, RelatedIdentifier) обходятся рекурсивно.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
CONTRACTS = sorted((REPO_ROOT / "contracts").glob("*.avsc"))
DOC = (REPO_ROOT / "docs" / "contracts.md").read_text(encoding="utf-8")


def _field_names(schema) -> set[str]:
    """Имена полей записи и всех вложенных записей."""
    names: set[str] = set()
    if isinstance(schema, list):
        for s in schema:
            names |= _field_names(s)
    elif isinstance(schema, dict):
        if schema.get("type") == "record":
            for f in schema["fields"]:
                names.add(f["name"])
                names |= _field_names(f["type"])
        elif schema.get("type") == "array":
            names |= _field_names(schema["items"])
    return names


def _section(contract: str) -> str:
    m = re.search(rf"^## {re.escape(contract)}\s*$(.*?)(?=^## |\Z)", DOC, re.M | re.S)
    assert m, f"в docs/contracts.md нет раздела '## {contract}'"
    return m.group(1)


def test_seven_schemas() -> None:
    assert len(CONTRACTS) == 7


@pytest.mark.parametrize("path", CONTRACTS, ids=lambda p: p.name)
def test_every_field_is_documented(path: Path) -> None:
    contract = path.name.removesuffix(".avsc")
    section = _section(contract)
    schema = json.loads(path.read_text(encoding="utf-8"))
    missing = [n for n in sorted(_field_names(schema)) if not re.search(rf"^\|\s*`{re.escape(n)}`\s*\|", section, re.M)]
    assert not missing, f"{contract}: поля без строки в таблице docs/contracts.md: {missing}"


@pytest.mark.parametrize("path", CONTRACTS, ids=lambda p: p.name)
def test_summary_row_has_subject_and_topic(path: Path) -> None:
    contract = path.name.removesuffix(".avsc")
    row = next((l for l in DOC.splitlines() if l.startswith(f"| `{contract}` |")), None)
    assert row, f"{contract}: нет строки в сводке"
    assert "BACKWARD" in row and path.name in row


def test_all_registered_subjects_are_in_doc() -> None:
    script = (REPO_ROOT / "scripts" / "init_registry.sh").read_text(encoding="utf-8")
    subjects = re.findall(r'^register_subject "([^"]+)" "([^"]+)"', script, re.M)
    assert subjects
    for subject, _file in subjects:
        assert f"`{subject}`" in DOC, f"subject {subject} не упомянут в docs/contracts.md"
