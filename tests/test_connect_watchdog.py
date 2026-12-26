"""С7 финального ревью: connect-task-watchdog.sh перезапускает упавшие задачи Kafka Connect.

Скрипт запускается с подставным curl в PATH: ответы задаёт тест, запросы пишутся в журнал.
"""

import os
import shutil
import subprocess
from pathlib import Path

import pytest

DEBEZIUM = Path(__file__).resolve().parents[1] / "platform" / "debezium"
pytestmark = pytest.mark.skipif(shutil.which("bash") is None, reason="bash not found")

FAKE_CURL = """#!/bin/sh
printf '%s\\n' "$*" >> "$CURL_LOG"
[ "$MODE" = down ] && exit 7
case "$*" in
  *POST*) exit 0 ;;
  */status*) printf '{"name":"registry-postgres","connector":{"state":"RUNNING"},"tasks":[{"id":0,"state":"%s"}]}' "$MODE" ;;
  */connectors) printf '["registry-postgres"]' ;;
esac
"""


def _run(tmp_path: Path, mode: str) -> tuple[subprocess.CompletedProcess, list[str]]:
    (tmp_path / "curl").write_text(FAKE_CURL, encoding="utf-8", newline="\n")
    (tmp_path / "curl").chmod(0o755)
    (tmp_path / "log").write_text("", encoding="utf-8")
    script = (DEBEZIUM / "connect-task-watchdog.sh").as_posix()
    res = subprocess.run(
        ["bash", "-c", f'chmod +x ./curl; PATH="$PWD:$PATH" CURL_LOG="$PWD/log" MODE={mode} sh "{script}" --once'],
        cwd=tmp_path, env={**os.environ}, capture_output=True, text=True, encoding="utf-8", timeout=60, check=False,
    )
    return res, [x for x in (tmp_path / "log").read_text(encoding="utf-8").splitlines() if "POST" in x]


def test_failed_task_is_restarted(tmp_path):
    res, posts = _run(tmp_path, "FAILED")
    assert res.returncode == 0, res.stderr
    assert len(posts) == 1 and "/connectors/registry-postgres/restart?includeTasks=true&onlyFailed=true" in posts[0]


@pytest.mark.parametrize("mode", ["RUNNING", "PAUSED", "down"])
def test_nothing_is_restarted_without_failure(tmp_path, mode):
    res, posts = _run(tmp_path, mode)
    assert res.returncode == 0, res.stderr
    assert posts == []


def test_entrypoint_starts_watchdog_shipped_in_image():
    entrypoint = (DEBEZIUM / "scipulse-connect-entrypoint.sh").read_text(encoding="utf-8")
    assert "/usr/local/bin/connect-task-watchdog.sh &" in entrypoint
    assert "connect-task-watchdog.sh" in (DEBEZIUM / "Dockerfile").read_text(encoding="utf-8")
