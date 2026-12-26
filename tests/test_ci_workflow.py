"""Структурные проверки .github/workflows/ci.yml (ТЗ §11.1, S6-4). Без запуска GitHub Actions."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

yaml = pytest.importorskip("yaml")

REPO_ROOT = Path(__file__).resolve().parent.parent
CI = REPO_ROOT / ".github" / "workflows" / "ci.yml"
TEXT = CI.read_text(encoding="utf-8")
WF = yaml.safe_load(TEXT)
JOBS = WF["jobs"]
# PyYAML (YAML 1.1) читает ключ `on` как булево True.
ON = WF.get("on", WF.get(True))


def _steps_text(job: str) -> str:
    return "\n".join(str(s.get("run", "")) + " " + str(s.get("uses", "")) for s in JOBS[job]["steps"])


def test_all_jobs_present() -> None:
    assert {"go", "registry-sql", "python", "spark", "contracts", "dags", "e2e"} <= set(JOBS)


def test_triggers() -> None:
    assert "workflow_dispatch" in ON
    for ev in ("push", "pull_request"):
        branches = ON[ev]["branches"]
        assert "main" in branches and "claude/**" in branches


def test_go_matrix_and_checks() -> None:
    mods = JOBS["go"]["strategy"]["matrix"]["module"]
    assert sorted(mods) == ["services/common-go", "services/harvester-go", "services/loadgen-go", "services/registry-go"]
    for m in mods:
        assert (REPO_ROOT / m / "go.mod").is_file()
    text = _steps_text("go")
    assert "gofmt -l" in text
    assert "go vet ./..." in text
    assert re.search(r"go test .*-race.* \./\.\.\.", text)
    setup = next(s for s in JOBS["go"]["steps"] if "setup-go" in str(s.get("uses")))
    assert setup["with"]["go-version-file"] == "go.work"
    assert (REPO_ROOT / "go.work").is_file()


def test_registry_sql_job_runs_postgres_tests() -> None:
    """В3 финального ревью: SQL реестра проверяется на настоящем Postgres, а не только на подставном репозитории."""
    text = _steps_text("registry-sql")
    assert "up -d --wait postgres" in text
    src = (REPO_ROOT / "services/registry-go/cmd/registry/postgres_test.go").read_text(encoding="utf-8")
    env = re.search(r'testDSNEnv = "(\w+)"', src).group(1)
    assert f"export {env}=" in text, "без переменной тесты молча пропустятся"
    assert "-run '^TestPostgres'" in text
    assert len(re.findall(r"^func TestPostgres\w+\(t \*testing\.T\)", src, re.M)) >= 5


def test_e2e_checks_cdc_before_the_slice() -> None:
    """В4 финального ревью: реестр заполняется, а CDC проверяется до сборки витрин."""
    text = _steps_text("e2e")
    order = [text.index(x) for x in ("run --rm connect-init", "run --rm ch-init", "make seed", "measure_cdc_latency.py", "make e2e", "sum(linked_papers)")]
    assert order == sorted(order)


def test_manual_run_is_not_cancelled_by_push() -> None:
    assert "github.event_name" in WF["concurrency"]["group"]


def test_python_job_runs_pytest_tests_with_go() -> None:
    assert "pytest" in _steps_text("python") and "tests" in _steps_text("python")
    assert any("setup-go" in str(s.get("uses")) for s in JOBS["python"]["steps"])


def test_spark_job_uses_image_and_unit_dirs() -> None:
    text = _steps_text("spark")
    assert "build spark" in text
    assert "platform/spark" in text and "tests/spark" in text
    assert (REPO_ROOT / "platform" / "spark" / "Dockerfile").is_file()


def test_contracts_job() -> None:
    text = _steps_text("contracts")
    assert "schema-registry" in text and "kafka" in text
    assert "scripts/ci_contracts_compat.py" in text
    assert (REPO_ROOT / "scripts" / "ci_contracts_compat.py").is_file()
    checkout = JOBS["contracts"]["steps"][0]
    assert checkout["with"]["fetch-depth"] == 0  # git show базы сравнения


def test_dags_job_pins_airflow() -> None:
    text = _steps_text("dags")
    assert "apache-airflow==3.0.6" in text and "constraints-3.0.6" in text
    assert "tests/test_dags.py" in text


def test_e2e_only_on_dispatch_and_reduced_compose() -> None:
    job = JOBS["e2e"]
    assert "workflow_dispatch" in job["if"]
    assert job["steps"][1]["run"].lstrip().startswith("cp .env.example .env")
    text = _steps_text("e2e")
    assert "make e2e" in text and "--isolation-only" in text
    for banned in ("grafana", "prometheus", "airflow", "--profile full"):
        assert banned not in text.lower(), banned
    for needed in ("postgres", "kafka", "schema-registry", "connect", "minio", "clickhouse", "spark"):
        assert needed in text


def test_other_jobs_not_gated_to_dispatch() -> None:
    for name in ("go", "registry-sql", "python", "spark", "contracts", "dags"):
        assert "if" not in JOBS[name] or "workflow_dispatch" not in str(JOBS[name]["if"])


def test_no_plain_secrets() -> None:
    assert "secrets." not in TEXT, "секреты не нужны"
    for pat in (r"ghp_[A-Za-z0-9]{20,}", r"AKIA[0-9A-Z]{16}", r"(?i)(password|token|api[_-]?key)\s*[:=]\s*['\"]?[A-Za-z0-9/+_-]{12,}"):
        assert not re.search(pat, TEXT), pat
    assert WF.get("permissions") == {"contents": "read"}


def test_makefile_targets_used_by_ci_exist() -> None:
    mk = (REPO_ROOT / "Makefile").read_text(encoding="utf-8")
    assert re.search(r"^e2e:", mk, re.M)


def test_compose_services_used_by_ci_exist() -> None:
    compose = yaml.safe_load((REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    for svc in ("postgres", "kafka", "schema-registry", "registry", "connect", "minio", "clickhouse", "spark"):
        assert svc in compose["services"], svc


def test_every_job_using_compose_prepares_env_first() -> None:
    """compose требует переменные из .env (например AIRFLOW_FERNET_KEY) при разборе всего файла."""
    for name, job in JOBS.items():
        seen_env = False
        for step in job["steps"]:
            run = str(step.get("run", ""))
            if "cp .env.example .env" in run:
                seen_env = True
            if "docker compose" in run:
                assert seen_env, f"job {name}: docker compose раньше cp .env.example .env"
    assert "cp .env.example .env" in _steps_text("spark")


def test_push_base_is_merge_base() -> None:
    assert "git merge-base origin/main HEAD" in _steps_text("contracts")
