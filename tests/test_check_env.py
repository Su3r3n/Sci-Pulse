"""scripts/check_env.py: заглушки секретов Airflow из .env.example отклоняются; CONSTRAINTS и queryTimeout согласованы."""

import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "check_env.py"
GOOD_FERNET = "46BKJoQYlPPOexq0OhDZnIlNepKFf87WFwLbfzqDDho="


def _run(tmp_path, text):
    env = tmp_path / ".env"
    env.write_text(text, encoding="utf-8")
    return subprocess.run([sys.executable, str(SCRIPT), str(env)], capture_output=True, text=True)


def test_valid_secrets_pass(tmp_path):
    assert _run(tmp_path, f"AIRFLOW_FERNET_KEY={GOOD_FERNET}\nAIRFLOW_JWT_SECRET=abc123\n").returncode == 0


def test_env_example_placeholders_are_rejected_with_generation_command():
    r = subprocess.run([sys.executable, str(SCRIPT), str(ROOT / ".env.example")], capture_output=True, text=True)
    assert r.returncode == 1
    assert "AIRFLOW_FERNET_KEY" in r.stderr and "AIRFLOW_JWT_SECRET" in r.stderr and "Fernet.generate_key" in r.stderr


def test_missing_or_invalid_values_are_rejected(tmp_path):
    assert _run(tmp_path, "AIRFLOW_JWT_SECRET=x\n").returncode == 1  # fernet отсутствует
    assert _run(tmp_path, "AIRFLOW_FERNET_KEY=not-a-key\nAIRFLOW_JWT_SECRET=x\n").returncode == 1
    assert _run(tmp_path, f"AIRFLOW_FERNET_KEY={GOOD_FERNET}\nAIRFLOW_JWT_SECRET=replace-with-generated-jwt-secret\n").returncode == 1


def test_missing_env_file_is_rejected(tmp_path):
    r = subprocess.run([sys.executable, str(SCRIPT), str(tmp_path / "nope")], capture_output=True, text=True)
    assert r.returncode == 1


def test_makefile_up_full_runs_the_check_before_compose():
    mk = (ROOT / "Makefile").read_text(encoding="utf-8")
    body = re.search(r"^up-full:\n((?:\t.*\n)+)", mk, re.M).group(1)
    assert body.splitlines()[0].strip().endswith("scripts/check_env.py")


def test_grafana_profile_bounds_and_plugin_timeout():
    sql = (ROOT / "platform/clickhouse/00_users.sql").read_text(encoding="utf-8")
    assert "max_memory_usage = 800000000 MIN 100000000 MAX 1000000000" in sql
    ds = (ROOT / "platform/grafana/provisioning/datasources/datasources.yml").read_text(encoding="utf-8")
    # The plugin sends queryTimeout + 3-4 s as max_execution_time (measured: 30 -> 34, 60 -> 64), so it must stay <= 56.
    m = re.search(r'queryTimeout:\s*"?(\d+)"?', ds)
    assert m and int(m.group(1)) + 4 <= 60


def test_clickhouse_write_password_only_in_scheduler():
    dc = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    assert 'CLICKHOUSE_SPARK_PASSWORD: ""' in dc.split("airflow-perms:")[0]
    sched = dc.split("  airflow-scheduler:")[1].split("  airflow-dag-processor:")[0]
    assert "CLICKHOUSE_SPARK_PASSWORD: ${CLICKHOUSE_SPARK_PASSWORD" in sched


def test_fernet_rotation_list_is_accepted_and_bad_element_rejected(tmp_path):
    other = "dGVzdC1rZXktMzItYnl0ZXMtbG9uZy1hYmNkZWY0NTY="  # 32 байта
    assert _run(tmp_path, f"AIRFLOW_FERNET_KEY={GOOD_FERNET},{other}\nAIRFLOW_JWT_SECRET=x\n").returncode == 0
    assert _run(tmp_path, f"AIRFLOW_FERNET_KEY={GOOD_FERNET},bad\nAIRFLOW_JWT_SECRET=x\n").returncode == 1
    assert _run(tmp_path, "AIRFLOW_FERNET_KEY=,\nAIRFLOW_JWT_SECRET=x\n").returncode == 1


def test_makefile_python_is_autodetected_but_overridable():
    mk = (ROOT / "Makefile").read_text(encoding="utf-8")
    assert "ifeq ($(origin PYTHON),undefined)" in mk and "py -3" in mk
