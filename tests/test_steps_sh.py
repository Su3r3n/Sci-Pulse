"""platform/etl/steps.sh по контракту (docs/plans/wave2-s3-round3-spec.md, раздел 2 «steps.sh», раздел 4).

    bash /opt/etl/steps.sh <step> [args…]
    SPARK_SUBMIT=${SPARK_HOME:-/opt/spark}/bin/spark-submit …, JOBS_DIR=${SCIPULSE_JOBS_DIR:-…},
    DQ_DIR=${SCIPULSE_DQ_DIR:-…}, HARVESTER_BIN=${HARVESTER_BIN:-/usr/local/bin/harvester}.
    Последняя строка stdout всегда rows_out=<int>: последняя строка ^rows_out=[0-9]+$ из вывода джобы, иначе 0.
    Код выхода шага равен коду джобы; неизвестный шаг или неверные аргументы — 2 и сообщение в stderr.

spark-submit и harvester подменены заглушками (лежат и в PATH, и там, куда указывают SPARK_HOME и
HARVESTER_BIN). Заглушка пишет свои аргументы и PYTHONPATH в файл, печатает STUB_OUT и выходит с STUB_RC.

Допущение тестера: шаг replay_dlq берёт параметры из окружения REASON, SINCE и DRY_RUN (true|false),
так DAG передаёт params через env=.
"""

import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
STEPS_SH = REPO_ROOT / "platform" / "etl" / "steps.sh"
ROWS_OUT = re.compile(r"^rows_out=[0-9]+$")

pytestmark = pytest.mark.skipif(shutil.which("bash") is None, reason="bash not found")

STUB = """#!/usr/bin/env bash
{
  echo "CALL $(basename "$0")"
  for a in "$@"; do echo "ARG $a"; done
  echo "PYTHONPATH ${PYTHONPATH:-}"
} >> "$STUB_LOG"
if [ -n "${STUB_OUT:-}" ]; then printf '%b\\n' "$STUB_OUT"; fi
exit "${STUB_RC:-0}"
"""

SPARK_STEPS = [
    ("bronze_ingest", ["--trigger", "availableNow"]),
    ("bronze_to_silver", []),
    ("enrich_projects", []),
    ("dq_silver", ["--run-id", "dq_silver-20261207T030000-1", "--dag-run-id", "scheduled__2026-12-07"]),
    ("gold_trends", []),
    ("gold_impact", []),
    ("dq_gold", ["--run-id", "dq_gold-20261207T030000-1", "--dag-run-id", "scheduled__2026-12-07"]),
    ("reconcile", ["--window", "2026-12-06T03:00:00+00:00..2026-12-07T03:00:00+00:00"]),
    ("maintenance_rewrite", []),
    ("maintenance_expire", []),
    ("maintenance_orphans", []),
]


@pytest.fixture
def env(tmp_path):
    spark_home = tmp_path / "spark"
    (spark_home / "bin").mkdir(parents=True)
    bindir = tmp_path / "bin"
    bindir.mkdir()
    for path in (spark_home / "bin" / "spark-submit", bindir / "spark-submit", bindir / "harvester"):
        path.write_text(STUB)
        path.chmod(0o755)
    jobs = tmp_path / "jobs"
    jobs.mkdir()
    dq = tmp_path / "dq"
    dq.mkdir()
    e = {k: v for k, v in os.environ.items() if k not in ("HARVESTER_MODE", "REASON", "SINCE", "DRY_RUN", "SNAPSHOT_PATH", "FILTER", "MONTH", "DQ_APPROVED_BY")}
    e.update(
        PATH=f"{bindir}{os.pathsep}{e.get('PATH', '')}",
        SPARK_HOME=str(spark_home),
        SCIPULSE_JOBS_DIR=str(jobs),
        SCIPULSE_DQ_DIR=str(dq),
        HARVESTER_BIN=str(bindir / "harvester"),
        STUB_LOG=str(tmp_path / "calls.log"),
    )
    return e


def run_step(env, *args, **extra):
    e = dict(env)
    e.update(extra)
    return subprocess.run(["bash", str(STEPS_SH), *args], env=e, capture_output=True, text=True, timeout=60)


def calls(env):
    log = Path(env["STUB_LOG"])
    return log.read_text().splitlines() if log.exists() else []


def stub_args(env):
    return [line[4:] for line in calls(env) if line.startswith("ARG ")]


def last_line(stdout):
    lines = [line for line in stdout.splitlines() if line.strip()]
    assert lines, "stdout is empty"
    return lines[-1]


def test_bash_syntax():
    assert STEPS_SH.exists(), f"{STEPS_SH} is missing"
    res = subprocess.run(["bash", "-n", str(STEPS_SH)], capture_output=True, text=True)
    assert res.returncode == 0, res.stderr


def test_starts_with_strict_mode():
    assert "set -euo pipefail" in STEPS_SH.read_text()


@pytest.mark.parametrize("step,args", SPARK_STEPS, ids=[s for s, _ in SPARK_STEPS])
def test_spark_step_last_line_is_job_rows_out(env, step, args):
    res = run_step(env, step, *args, STUB_OUT="starting\\nrows_out=5\\nrows_out=42\\ndone")
    assert res.returncode == 0, res.stderr
    assert last_line(res.stdout) == "rows_out=42"
    assert any(line == "CALL spark-submit" for line in calls(env)), "spark-submit was not called"


@pytest.mark.parametrize("step", ["bronze_to_silver", "gold_trends", "reconcile"])
def test_rows_out_zero_without_line_from_job(env, step):
    res = run_step(env, step, STUB_OUT="no counter here\\nrows_out=abc")
    assert res.returncode == 0, res.stderr
    assert last_line(res.stdout) == "rows_out=0"


@pytest.mark.parametrize("rc", [1, 3])
def test_job_exit_code_is_kept(env, rc):
    res = run_step(env, "bronze_to_silver", STUB_OUT="rows_out=9", STUB_RC=str(rc))
    assert res.returncode == rc
    assert ROWS_OUT.match(last_line(res.stdout))


def test_unknown_step_exits_2(env):
    res = run_step(env, "no_such_step")
    assert res.returncode == 2
    assert res.stderr.strip()
    assert calls(env) == []


def test_missing_step_exits_2(env):
    res = run_step(env)
    assert res.returncode == 2
    assert res.stderr.strip()


def test_link_entities_calls_spark_submit_without_skip(env):
    # S4 срез 2 (wave2-s4-spec-part2.md, раздел 5): ветки skip больше нет, джоба вызывается всегда.
    res = run_step(env, "link_entities", "--months", "2026-11", STUB_OUT="Merged links=5 review=2 deleted=0\\nrows_out=7")
    assert res.returncode == 0, res.stderr
    assert "skip" not in res.stdout
    assert last_line(res.stdout) == "rows_out=7"
    assert "CALL spark-submit" in calls(env)
    args = stub_args(env)
    assert any(a.endswith("/link_entities.py") for a in args), args
    assert args[-2:] == ["--months", "2026-11"], args


def test_dq_silver_default_suites_include_silver_links(env):
    e = {k: v for k, v in env.items() if k != "DQ_SILVER_SUITES"}
    res = run_step(e, "dq_silver", "--run-id", "r", "--dag-run-id", "d", STUB_OUT="rows_out=1")
    assert res.returncode == 0, res.stderr
    args = stub_args(e)
    i = args.index("--suites")
    assert args[i + 1] == "silver_papers,silver_code,silver_links", args


def test_dq_step_has_jobs_dir_on_pythonpath(env):
    res = run_step(env, "dq_silver", "--run-id", "r", "--dag-run-id", "d", STUB_OUT="rows_out=4")
    assert res.returncode == 0, res.stderr
    pp = [line[len("PYTHONPATH "):] for line in calls(env) if line.startswith("PYTHONPATH ")]
    assert pp and env["SCIPULSE_JOBS_DIR"] in pp[-1].split(":")


def test_harvest_offline_mode_adds_flag(env):
    res = run_step(env, "harvest", "--sources", "openalex", HARVESTER_MODE="--offline", STUB_OUT="rows_out=3")
    assert res.returncode == 0, res.stderr
    args = stub_args(env)
    assert "--offline" in args
    assert "--sources" in args and "openalex" in args
    assert last_line(res.stdout) == "rows_out=3"


def test_harvest_without_mode_has_no_offline(env):
    res = run_step(env, "harvest", "--sources", "openalex")
    assert res.returncode == 0, res.stderr
    assert "--offline" not in stub_args(env)
    assert last_line(res.stdout) == "rows_out=0"


def test_harvest_runs_a_single_pass_and_does_not_pass_the_step_name(env):
    # Найдено на стенде: harvester не знает подкоманду "harvest" (допустимы run, replay-dlq, флаги), а без --once
    # он работает как демон. Шаг должен вызывать `harvester run --once ...` и не передавать имя шага.
    res = run_step(env, "harvest", "--until", "2026-12-12T03:00:00+00:00", "--sources", "openalex,arxiv")
    assert res.returncode == 0, res.stderr
    args = stub_args(env)
    assert args[:2] == ["run", "--once"], args
    assert "harvest" not in args
    assert "--until" in args and "2026-12-12T03:00:00+00:00" in args
    assert "--sources" in args and "openalex,arxiv" in args


def test_backfill_openalex_passes_env_to_spark_submit(env):
    # S4 срез 3 (wave2-s4-spec-part3.md, раздел 5): SNAPSHOT_PATH, FILTER, MONTH из env доходят до джобы.
    res = run_step(
        env, "backfill_openalex",
        SNAPSHOT_PATH="works/updated_date=2026-11-02", FILTER="topics.id:T10001|T10002", MONTH="2026-11",
        STUB_OUT="backfill: files=1 lines=10 bad=0 filtered_out=2 invalid=1 candidates=7 written=7\\nrows_out=7",
    )
    assert res.returncode == 0, res.stderr
    assert "not implemented" not in res.stdout + res.stderr
    assert "CALL spark-submit" in calls(env)
    args = stub_args(env)
    assert any(a.endswith("/backfill_openalex.py") for a in args), args
    assert args[args.index("--snapshot-path") + 1] == "works/updated_date=2026-11-02"
    assert args[args.index("--filter") + 1] == "topics.id:T10001|T10002"
    assert args[args.index("--month") + 1] == "2026-11"
    assert last_line(res.stdout) == "rows_out=7"


def test_backfill_openalex_without_month_has_no_month_flag(env):
    e = {k: v for k, v in env.items() if k != "MONTH"}
    res = run_step(e, "backfill_openalex", SNAPSHOT_PATH="works", FILTER="topics.id:T1", STUB_OUT="rows_out=0")
    assert res.returncode == 0, res.stderr
    assert "--month" not in stub_args(e)
    assert last_line(res.stdout) == "rows_out=0"


@pytest.mark.parametrize("rc", [1, 2])
def test_backfill_openalex_keeps_job_exit_code(env, rc):
    res = run_step(env, "backfill_openalex", SNAPSHOT_PATH="../x", FILTER="topics.id:T1", STUB_OUT="rows_out=0", STUB_RC=str(rc))
    assert res.returncode == rc
    assert ROWS_OUT.match(last_line(res.stdout))


def test_dq_silver_approved_by_adds_both_flags(env):
    res = run_step(env, "dq_silver", "--run-id", "r", "--dag-run-id", "d", DQ_APPROVED_BY="owner@lab", STUB_OUT="rows_out=1")
    assert res.returncode == 0, res.stderr
    args = stub_args(env)
    assert "--accept-row-count" in args, args
    assert args[args.index("--approved-by") + 1] == "owner@lab"


@pytest.mark.parametrize("value", [None, ""])
def test_dq_silver_without_approved_by_has_no_flags(env, value):
    e = {k: v for k, v in env.items() if k != "DQ_APPROVED_BY"}
    if value is not None:
        e["DQ_APPROVED_BY"] = value
    res = run_step(e, "dq_silver", "--run-id", "r", "--dag-run-id", "d", STUB_OUT="rows_out=1")
    assert res.returncode == 0, res.stderr
    args = stub_args(e)
    assert "--accept-row-count" not in args and "--approved-by" not in args, args


def test_replay_dlq_passes_reason_since_dry_run(env):
    res = run_step(env, "replay_dlq", REASON="bad_doi", SINCE="2026-12-01T00:00:00Z", DRY_RUN="true")
    assert res.returncode == 0, res.stderr
    args = stub_args(env)
    assert args[0] == "replay-dlq"
    assert args[args.index("--reason") + 1] == "bad_doi"
    assert args[args.index("--since") + 1] == "2026-12-01T00:00:00Z"
    assert "--dry-run" in args
    assert ROWS_OUT.match(last_line(res.stdout))


def test_replay_dlq_without_dry_run(env):
    res = run_step(env, "replay_dlq", REASON="bad_doi", SINCE="2026-12-01T00:00:00Z", DRY_RUN="false")
    assert res.returncode == 0, res.stderr
    assert "--dry-run" not in stub_args(env)
