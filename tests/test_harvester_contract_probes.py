"""
Контрактные пробы harvester-go (Волна 2 / S3): планировщик по снимку реестра, лок источника, --until.

Go-код проб лежит в tests/go_probes/*_contract*.go.tmpl / runner_lock_until_probe_test.go.tmpl и
подставляется в пакеты services/harvester-go через `go test -overlay`: в зону coder-1 ничего не пишется.
Сценарии — docs/plans/wave2-plan.md, раздел 5 («без Docker»), сигнатуры — раздел 2.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
HARVESTER = REPO_ROOT / "services" / "harvester-go"
PROBES = Path(__file__).resolve().parent / "go_probes"

pytestmark = pytest.mark.skipif(shutil.which("go") is None, reason="Go toolchain not installed")

PACKAGES = {
    "scheduler": (
        PROBES / "scheduler_contract_probe_test.go.tmpl",
        HARVESTER / "internal" / "scheduler" / "zz_tester_contract_test.go",
        [
            "TestContractPriorityOrder",
            "TestContractPausedSkipped",
            "TestContractEverySourceAppearsOnlyIfEnabled",
            "TestContractRemovedProjectDisappears",
            "TestContractUpdateToPausedRemovesJob",
        ],
    ),
    "runner": (
        PROBES / "runner_lock_until_probe_test.go.tmpl",
        HARVESTER / "internal" / "runner" / "zz_tester_lock_until_test.go",
        [
            "TestContractLockHeldElsewhereFailsWithoutRunning",
            "TestContractLockIsPerSource",
            "TestContractUntil",
        ],
    ),
}

CASES = [(pkg, name) for pkg, (_, _, names) in PACKAGES.items() for name in names]


@pytest.fixture(scope="module")
def probe_output(tmp_path_factory) -> dict:
    """Run every package's probes once (go test -race), return combined output per package."""
    out = {}
    for pkg, (src, dst, names) in PACKAGES.items():
        assert not dst.exists(), f"{dst} must not exist on disk; it is provided via -overlay"
        overlay = tmp_path_factory.mktemp(pkg) / "overlay.json"
        overlay.write_text(json.dumps({"Replace": {str(dst): str(src)}}), encoding="utf-8")
        res = subprocess.run(
            ["go", "test", "-race", "-count=1", f"-overlay={overlay}", "-run", "^(" + "|".join(names) + ")$", "-v",
             f"./internal/{pkg}/"],
            cwd=HARVESTER,
            env={**os.environ, "GOWORK": "off"},
            capture_output=True,
            text=True,
            timeout=600,
            check=False,
        )
        out[pkg] = res.stdout + res.stderr
    return out


@pytest.mark.parametrize("pkg,name", CASES)
def test_harvester_contract_probe(pkg: str, name: str, probe_output: dict) -> None:
    out = probe_output[pkg]
    assert f"--- PASS: {name} " in out, f"probe {name} did not pass:\n{out[-3000:]}"
