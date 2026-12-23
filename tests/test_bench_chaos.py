"""Юнит-тесты scripts/benchlib.py, bench.py, chaos.py (S5-3, S5-4): без сети и docker."""

import csv
import io
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import benchlib as bl  # noqa: E402
import bench  # noqa: E402
import chaos  # noqa: E402


def test_percentile():
    assert bl.percentile([], 50) is None
    assert bl.percentile([5], 99) == 5
    assert bl.percentile([1, 2, 3, 4], 50) == 2.5
    assert bl.percentile(list(range(101)), 95) == 95
    with pytest.raises(ValueError):
        bl.percentile([1], 101)


@pytest.mark.parametrize("off,ach,p95,exp", [
    (1000, 1000, 50, False), (1000, 899, 50, True), (1000, 900, 50, False),
    (1000, 1000, 10000, False), (1000, 1000, 10001, True), (1000, 1000, None, False),
])
def test_is_saturated(off, ach, p95, exp):
    assert bl.is_saturated(off, ach, p95) is exp


def test_should_stop_after_two_in_a_row():
    assert not bl.should_stop([True])
    assert not bl.should_stop([True, False, True])
    assert bl.should_stop([False, True, True])


def test_delivery_ok():
    assert bl.delivery_ok(1000, 1000) and bl.delivery_ok(1000, 1200)
    assert not bl.delivery_ok(1000, 990) and not bl.delivery_ok(0, 0)


def test_parse_status():
    s = bl.parse_status({"state": "running", "run_id": "r", "rate": 1000, "profile": "steady",
                         "started_at": "2026-12-16T10:00:00.123456789Z", "sent": 5, "errors": 1,
                         "offered_rate": 1000, "achieved_rate": 990.5})
    assert s["state"] == "running" and s["sent"] == 5 and s["achieved_rate"] == 990.5
    assert s["started_at"] == pytest.approx(1797415200.123456)
    assert bl.parse_status({"state": "idle"})["sent"] == 0
    for bad in (None, [], {"x": 1}, {"state": "weird"}):
        with pytest.raises(ValueError):
            bl.parse_status(bad)


def test_achieved_rate():
    assert bl.achieved_rate(60000, 60) == 1000
    assert bl.achieved_rate(0, 60, 777.0) == 777.0


def test_prom_and_metrics_parsing():
    assert bl.parse_prom_vector({"data": {"result": [{"value": [1, "3"]}, {"value": [1, "4"]}]}}) == 7
    assert bl.parse_prom_vector({"data": {"result": []}}) is None
    assert bl.parse_prom_vector("junk") is None
    text = "# HELP x\nloadgen_sent_total 10\nloadgen_sent_total_other 99\nloadgen_sent_total{a=\"b\"} 5\n"
    assert bl.parse_metric_text(text, "loadgen_sent_total") == 15
    assert bl.parse_metric_text("foo 1", "loadgen_sent_total") is None


def test_mem_parsing():
    assert bl.parse_mem_usage("512MiB / 1GiB") == 512
    assert bl.parse_mem_usage("1.5GiB / 4GiB") == 1536
    assert bl.total_mem_mb("a\t100MiB / 1GiB\nb\t1GiB / 2GiB\nbad line") == 1124
    with pytest.raises(ValueError):
        bl.parse_mem_usage("n/a")


def test_window_row_parsing():
    assert bl.parse_window_row("100\t[1.5,2.5,9.0]\n") == (100, 1.5, 2.5, 9.0)
    assert bl.parse_window_row("0\t[nan,nan,nan]") == (0, None, None, None)
    assert bl.parse_recent_p95("0\tnan") == (0, None)
    assert bl.parse_recent_p95("5\t12.5") == (5, 12.5)
    with pytest.raises(ValueError):
        bl.parse_window_row("")


def test_window_sql_excludes_warmup_by_epoch_bounds():
    sql = bl.window_sql(100.0, 160.0)
    assert "100000000" in sql and "160000000" in sql and "quantiles(0.5, 0.95, 0.99)" in sql


def test_bench_csv_columns_exact():
    rows = [{"rate_offered": 1000, "rate_achieved": 998.04, "rows": 59000, "p50_ms": 12.0, "p95_ms": 40.5,
             "p99_ms": 90.0, "max_lag": 120.0, "peak_mem_mb": None}]
    got = list(csv.reader(io.StringIO(bl.bench_csv_text(rows))))
    assert got[0] == ["rate_offered", "rate_achieved", "rows", "p50_ms", "p95_ms", "p99_ms", "max_lag", "peak_mem_mb"]
    assert got[1] == ["1000", "998.0", "59000", "12.0", "40.5", "90.0", "120", ""]


def test_chaos_log_format():
    text = bl.chaos_log_text([
        {"scenario": "C1", "fault_start": 1765879200.0, "fault_end": 1765879260.0, "recovered_at": 1765879290.5},
        {"scenario": "C3", "fault_start": 1765879200.0, "fault_end": 1765879260.0, "recovered_at": None}])
    got = list(csv.reader(io.StringIO(text)))
    assert got[0] == ["scenario", "fault_start", "fault_end", "recovered_at"]
    assert got[1] == ["C1", "2025-12-16T10:00:00.000Z", "2025-12-16T10:01:00.000Z", "2025-12-16T10:01:30.500Z"]
    assert got[2][3] == ""


class Clock:
    def __init__(self):
        self.t = 0.0

    def now(self):
        return self.t

    def sleep(self, s):
        self.t += s


def test_wait_recovered_success_and_p95_condition():
    c = Clock()
    seq = iter([(500, 100.0), (0, 400.0), (0, 140.0)])
    rec = bl.wait_recovered(lambda: next(seq), 100.0, now=c.now, sleep=c.sleep, timeout_s=100, interval_s=2)
    assert rec == 4.0  # третий опрос: lag=0 и 140 <= 150


def test_wait_recovered_timeout_is_fail_not_hang():
    c = Clock()
    assert bl.wait_recovered(lambda: (10, 1.0), 1.0, now=c.now, sleep=c.sleep, timeout_s=30, interval_s=5) is None
    assert c.t >= 30


def test_wait_recovered_tolerates_errors_and_extra_check():
    c = Clock()
    calls = {"n": 0}

    def poll():
        calls["n"] += 1
        if calls["n"] < 3:
            raise OSError("down")
        return 0, None

    assert bl.wait_recovered(poll, None, now=c.now, sleep=c.sleep, timeout_s=60, extra_check=lambda: c.t >= 4) == 4.0
    assert bl.wait_recovered(lambda: (None, None), None, now=c.now, sleep=c.sleep, timeout_s=5) is None


def test_compose_fault_commands_are_safe():
    for action in ("stop", "kill", "start"):
        cmd = bl.compose_fault_cmd(action, "kafka")
        assert cmd[:6] == ["docker", "compose", "--profile", "core", "--profile", "full"]
        assert cmd[-2:] == [action, "kafka"]
        assert not set(cmd) & {"down", "rm", "-v", "volume", "--volumes"}
    for bad in ("down", "rm", "up"):
        with pytest.raises(ValueError):
            bl.compose_fault_cmd(bad, "kafka")
    with pytest.raises(ValueError):
        bl.compose_fault_cmd("stop", "kafka; rm -rf")
    for cmd in (["docker", "compose", "down"], ["docker", "compose", "down", "-v"], ["docker", "volume", "rm", "x"],
                ["docker", "compose", "rm", "kafka"]):
        with pytest.raises(ValueError):
            bl.assert_safe_docker(cmd)
    assert bl.docker_kill_cmd("chaos-c4-ab12") == ["docker", "kill", "chaos-c4-ab12"]
    assert "--rm" in bl.compose_run_cmd("spark", "n", "bash")


def test_scripts_never_build_destructive_commands():
    for name in ("chaos.py", "bench.py", "benchlib.py"):
        src = (ROOT / "scripts" / name).read_text(encoding="utf-8")
        for bad in ('"down"', '"-v"', '"volume"', '"--volumes"', "compose down", "compose rm"):
            code_lines = [l for l in src.splitlines() if bad in l and "FORBIDDEN" not in l and not l.strip().startswith(("#", '"""'))]
            assert not code_lines, (name, bad, code_lines)


def test_isolation_evaluation():
    kafka = [["synthetic_queue", "Kafka ... kafka_topic_list = 'load.synthetic'"], ["papers_queue", "topic raw.papers"]]
    refs = [["synthetic_queue", "Kafka", "CREATE ... synthetic"], ["mv_synthetic_bench", "MaterializedView", "FROM synthetic_queue"],
            ["bench_events", "MergeTree", "synthetic UInt8"]]
    assert bl.evaluate_isolation(kafka, refs, [["bench_events", "synthetic"], ["synthetic_queue", "synthetic"]],
                                 ["dm_research_trends"]) == []
    bad = bl.evaluate_isolation(kafka + [["leak", "Kafka load.synthetic"]], refs + [["dm_x", "View", "FROM bench_events"]],
                                [["dm_research_trends", "synthetic"]], ["dm_research_trends"])
    assert len(bad) == 3


def test_scan_static(tmp_path):
    (tmp_path / "ok.py").write_text("topic = 'raw.papers'\n")
    assert bl.scan_static([tmp_path]) == []
    (tmp_path / "bad.py").write_text("x\nread('load.synthetic')\n")
    hits = bl.scan_static([tmp_path])
    assert len(hits) == 1 and hits[0].endswith("bad.py:2")
    assert bl.scan_static([tmp_path / "missing"]) == []


def test_real_spark_sources_have_no_synthetic_topic():
    assert bl.scan_static([ROOT / "platform" / "spark", ROOT / "platform" / "etl"]) == []


def test_silver_stats():
    out = "noise\nCHK papers 10 123\nCHK repos ERROR AnalysisException\nCHK releases 0 0\n"
    st = bl.parse_chk_lines(out)
    assert st == {"papers": (10, "123"), "releases": (0, "0")}
    assert bl.stats_equal(st, dict(st)) == []
    assert bl.stats_equal(st, {"papers": (11, "123"), "releases": (0, "0")})
    assert bl.stats_equal({}, st)


def test_select_scenarios_and_steps():
    assert chaos.select_scenarios("") == chaos.SCENARIOS
    assert chaos.select_scenarios("c3, C1") == ["C1", "C3"]
    with pytest.raises(ValueError):
        chaos.select_scenarios("C9")
    assert bench.build_parser().parse_args([]).steps == [1000, 2500, 5000, 10000, 15000, 20000, 25000]
    assert bench.parse_steps("1000,2000") == [1000, 2000]
    with pytest.raises(Exception):
        bench.parse_steps("0,5")


def test_load_env_and_lag_group(tmp_path):
    p = tmp_path / ".env"
    p.write_text("# c\nCLICKHOUSE_USER=u\nCLICKHOUSE_PASSWORD='p w'\nbad line\n")
    assert bl.load_env(str(p)) == {"CLICKHOUSE_USER": "u", "CLICKHOUSE_PASSWORD": "p w"}
    assert bl.load_env(str(tmp_path / "none")) == {}
    assert bl.lag_expr() == 'sum(clamp_min(kafka_consumergroup_lag{consumergroup="ch_synthetic"}, 0))'


@pytest.mark.parametrize("script", ["bench.py", "chaos.py"])
def test_help_works(script):
    r = subprocess.run([sys.executable, str(ROOT / "scripts" / script), "--help"], capture_output=True, text=True)
    assert r.returncode == 0 and "--" in r.stdout


def test_wait_recovered_accepts_lag_within_one_second_of_flow():
    """Под нагрузкой lag ровно 0 почти не бывает: сценарий передаёт lag_max = поток за 1 с."""
    c = Clock()
    assert bl.wait_recovered(lambda: (600, 1.0), 1.0, now=c.now, sleep=c.sleep, timeout_s=10) is None
    c = Clock()
    assert bl.wait_recovered(lambda: (600, 1.0), 1.0, now=c.now, sleep=c.sleep, timeout_s=10, lag_max=1000) == 0.0


def test_silver_stats_hash_handles_map_columns():
    assert "xxhash64(to_json(struct(*)))" in bl.SILVER_STATS_SCRIPT
