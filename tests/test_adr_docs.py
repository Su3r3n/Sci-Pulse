"""ADR-008 и ADR-009 (S6-D) на месте и согласованы с конфигурацией."""

from __future__ import annotations

import re
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
ADR = REPO_ROOT / "docs" / "adr"


def _read(name: str) -> str:
    return (ADR / name).read_text(encoding="utf-8")


def test_adr_008_status_and_rule_match() -> None:
    text = _read("ADR-008-alert-thresholds-from-benchmark.md")
    assert re.search(r"\*\*Статус:\*\* Принято \(2026-12-16\)", text)
    rules = (REPO_ROOT / "platform" / "grafana" / "provisioning" / "alerting" / "rules.yml").read_text(encoding="utf-8")
    assert 'consumergroup!=\\"ch_synthetic\\"' in rules and "clamp_min" in rules
    assert 'consumergroup!="ch_synthetic"' in text and "clamp_min" in text


def test_adr_009_image_matches_env_example() -> None:
    text = _read("ADR-009-object-storage-minio.md")
    env = (REPO_ROOT / ".env.example").read_text(encoding="utf-8")
    image = re.search(r"^MINIO_IMAGE=(\S+)", env, re.M).group(1)
    assert image.startswith("bitnamilegacy/minio:") and image in text
    for alt in ("SeaweedFS", "Garage", "Ceph RGW"):
        assert alt in text
    assert re.search(r"\*\*Статус:\*\* Принято", text)
