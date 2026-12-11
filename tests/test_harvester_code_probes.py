"""
Пробы harvester-go для S4 (C4 GitHub, C5 Zenodo): источники, маппинг, обобщение sink.

Go-код проб лежит в tests/go_probes/{source,pipeline,sink}_code_probe_test.go.tmpl и подставляется в пакеты
services/harvester-go/internal/* через `go test -overlay`: в зону coder-1 ничего не пишется.
Сценарии и контракты — docs/plans/wave2-s4-spec-part1.md, разделы 1 и 4. Фикстуры — data/cache/{github,zenodo}.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
HARVESTER = REPO_ROOT / "services" / "harvester-go"
PROBES = Path(__file__).resolve().parent / "go_probes"

pytestmark = pytest.mark.skipif(shutil.which("go") is None, reason="Go toolchain not installed")


def _names(tmpl: Path) -> list[str]:
    return re.findall(r"^func (TestProbe\w+)\(", tmpl.read_text(encoding="utf-8"), re.M)


PACKAGES = {
    pkg: (PROBES / f"{pkg}_code_probe_test.go.tmpl", HARVESTER / "internal" / pkg / "zz_tester_code_probe_test.go")
    for pkg in ("source", "pipeline", "sink")
}

CASES = [(pkg, name) for pkg, (src, _) in PACKAGES.items() for name in _names(src)]


@pytest.fixture(scope="module")
def probe_output(tmp_path_factory) -> dict:
    """Run every package's probes once (go test -race), return combined output per package."""
    out = {}
    for pkg, (src, dst) in PACKAGES.items():
        assert not dst.exists(), f"{dst} must not exist on disk; it is provided via -overlay"
        overlay = tmp_path_factory.mktemp(pkg) / "overlay.json"
        overlay.write_text(json.dumps({"Replace": {str(dst): str(src)}}), encoding="utf-8")
        res = subprocess.run(
            ["go", "test", "-race", "-count=1", f"-overlay={overlay}", "-run", "^TestProbe", "-v", f"./internal/{pkg}/"],
            cwd=HARVESTER,
            env={**os.environ, "GOWORK": "off"},
            capture_output=True,
            text=True,
            timeout=900,
            check=False,
        )
        out[pkg] = res.stdout + res.stderr
    return out


def test_probe_list_is_not_empty() -> None:
    assert len(CASES) >= 30


@pytest.mark.parametrize("pkg,name", CASES)
def test_harvester_code_probe(pkg: str, name: str, probe_output: dict) -> None:
    out = probe_output[pkg]
    assert f"--- PASS: {name} " in out, f"probe {name} did not pass:\n{out[-3000:]}"
