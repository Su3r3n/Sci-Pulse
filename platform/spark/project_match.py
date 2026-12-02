"""Привязка статьи к проектам реестра. Чистый Python, без pyspark (тестируется отдельно).

Приоритеты (ADR/README: «Привязка статей к проектам»):
  1. Ссылка на GitHub-репозиторий проекта в тексте/ссылках статьи -> проекты этих репозиториев.
     Это самый сильный сигнал: если он есть, ключевые слова не смотрим.
  2. Иначе ключевое слово проекта как отдельное слово в заголовке или аннотации.
  3. Общие темы (topics) привязку НЕ создают: у проектов они пересекаются (hep-ex, cs.DC), и любая
     статья по физике высоких энергий цеплялась бы ко всем проектам сразу.
"""

import re
from typing import Iterable, List, Mapping, Sequence


def keyword_in_text(keyword: str, text: str) -> bool:
    """Ключевое слово целиком, без учёта регистра. 'root' не срабатывает на 'root-cause' и 'rooted'."""
    kw = (keyword or "").strip().lower()
    if not kw:
        return False
    return re.search(r"(?<![\w-])" + re.escape(kw) + r"(?![\w-])", (text or "").lower()) is not None


def match_projects(
    title: str,
    abstract: str,
    repo_slugs: Iterable[str],
    projects: Sequence[Mapping],
) -> List[str]:
    """Slug'и проектов для статьи. repo_slugs - проекты репозиториев, найденных в статье (шаг 1)."""
    by_repo = sorted(set(s for s in repo_slugs if s))
    if by_repo:
        return by_repo
    haystack = f"{title or ''} {abstract or ''}"
    return sorted(
        {p["slug"] for p in projects if any(keyword_in_text(kw, haystack) for kw in (p.get("keywords") or []))}
    )
