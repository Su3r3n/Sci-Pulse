"""Сверка fast/batch: чистые функции по контракту (docs/plans/wave2-plan.md, раздел 2 «Сверка»).

    classify(bronze, ch, tol) -> ok|loss|duplicate
    closed_hours(S, E, max_kafka_ts)  — окно урезается на 15 мин и округляется вниз до часа.

tol — процент от bronze (CLI: --tolerance-pct, по умолчанию 0). ch < bronze — потеря на быстром пути,
ch > bronze — дубль. Spark-сессия не нужна; pyspark нужен только для импорта модуля.
"""

import sys
from datetime import datetime, timedelta
from pathlib import Path

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("requests")
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "platform" / "spark"))
import reconcile  # noqa: E402


# --- classify ----------------------------------------------------------------------------------

@pytest.mark.parametrize(
    "bronze,ch,want",
    [
        (100, 100, "ok"),
        (0, 0, "ok"),
        (100, 99, "loss"),       # меньше в ClickHouse — потеря
        (100, 0, "loss"),
        (100, 101, "duplicate"),  # больше в ClickHouse — дубль
        (0, 1, "duplicate"),
        (1, 0, "loss"),
    ],
)
def test_classify_tol_zero_exact(bronze, ch, want):
    assert reconcile.classify(bronze, ch, 0) == want


def test_classify_default_tolerance_is_exact():
    # --tolerance-pct по умолчанию 0: любое расхождение — не ok.
    assert reconcile.classify(1000, 999, 0) == "loss"
    assert reconcile.classify(1000, 1001, 0) == "duplicate"


@pytest.mark.parametrize(
    "bronze,ch,tol,want",
    [
        (100, 99, 1, "ok"),          # ровно на границе допуска — ok
        (100, 101, 1, "ok"),
        (100, 98, 1, "loss"),        # за границей — знак решает тип
        (100, 102, 1, "duplicate"),
        (200, 190, 5, "ok"),
        (200, 189, 5, "loss"),
        (200, 211, 5, "duplicate"),
    ],
)
def test_classify_tolerance_boundary_and_sign(bronze, ch, tol, want):
    assert reconcile.classify(bronze, ch, tol) == want


def test_classify_returns_only_contract_values():
    seen = {reconcile.classify(b, c, t) for b in (0, 5, 100) for c in (0, 5, 100, 200) for t in (0, 10)}
    assert seen <= {"ok", "loss", "duplicate"}


# --- closed_hours ------------------------------------------------------------------------------

S = datetime(2026, 12, 1, 9, 0)
E = datetime(2026, 12, 1, 13, 0)


def H(h):
    return datetime(2026, 12, 1, h, 0)


def test_closed_hours_cut_by_15_minutes_and_floored():
    # max_kafka_ts 12:20 -> граница 12:05 -> вниз до 12:00: часы 9, 10, 11 закрыты, 12 — нет.
    assert reconcile.closed_hours(S, E, datetime(2026, 12, 1, 12, 20)) == [H(9), H(10), H(11)]


def test_closed_hours_exact_15_minute_boundary():
    # 12:15 - 15 мин = 12:00 ровно: час 11 (11:00–12:00) закрыт, 12 — нет.
    assert reconcile.closed_hours(S, E, datetime(2026, 12, 1, 12, 15)) == [H(9), H(10), H(11)]


def test_closed_hours_just_below_boundary():
    # 12:14:59 - 15 мин = 11:59:59 -> вниз до 11:00: час 11 ещё не закрыт.
    assert reconcile.closed_hours(S, E, datetime(2026, 12, 1, 12, 14, 59)) == [H(9), H(10)]


def test_closed_hours_limited_by_window_end():
    # max_kafka_ts далеко впереди: окно заканчивается на E (13:00), час 12 закрыт.
    assert reconcile.closed_hours(S, E, datetime(2026, 12, 2, 0, 0)) == [H(9), H(10), H(11), H(12)]


def test_closed_hours_window_end_not_on_hour_is_floored():
    assert reconcile.closed_hours(S, datetime(2026, 12, 1, 11, 30), datetime(2026, 12, 2)) == [H(9), H(10)]


@pytest.mark.parametrize(
    "max_ts",
    [None, datetime(2026, 12, 1, 9, 0), datetime(2026, 12, 1, 10, 14), datetime(2026, 11, 30, 23, 0)],
)
def test_closed_hours_empty_window(max_ts):
    # Нет сообщений или первый час ещё не закрыт (10:14 - 15 мин = 9:59 -> 9:00) — пусто.
    assert reconcile.closed_hours(S, E, max_ts) == []


def test_closed_hours_are_whole_hours_inside_window():
    hours = reconcile.closed_hours(datetime(2026, 12, 1, 0, 0), datetime(2026, 12, 2, 0, 0), datetime(2026, 12, 3))
    assert len(hours) == 24
    assert all(h.minute == 0 and h.second == 0 and h.microsecond == 0 for h in hours)
    assert all(b - a == timedelta(hours=1) for a, b in zip(hours, hours[1:]))


# --- --repair: только закрытый час (круг правок 1) ------------------------------------------------

def test_check_repair_allowed_closed_hour_passes():
    # Час 10:00 закрыт, если новейшее сообщение не раньше 11:15.
    reconcile.check_repair_allowed(datetime(2026, 12, 1, 10), datetime(2026, 12, 1, 11, 15))
    reconcile.check_repair_allowed(datetime(2026, 12, 1, 10), datetime(2026, 12, 2))


@pytest.mark.parametrize(
    "max_ts",
    [None, datetime(2026, 12, 1, 11, 14, 59), datetime(2026, 12, 1, 10, 30), datetime(2026, 12, 1, 9)],
)
def test_check_repair_allowed_refuses_open_hour(max_ts):
    with pytest.raises(reconcile.RepairRefused):
        reconcile.check_repair_allowed(datetime(2026, 12, 1, 10), max_ts)


def test_check_repair_allowed_agrees_with_closed_hours():
    hour = datetime(2026, 12, 1, 10)
    for minutes in range(0, 180, 7):
        max_ts = hour + timedelta(minutes=minutes)
        closed = hour in reconcile.closed_hours(hour, hour + timedelta(hours=1), max_ts)
        try:
            reconcile.check_repair_allowed(hour, max_ts)
            allowed = True
        except reconcile.RepairRefused:
            allowed = False
        assert allowed == closed, max_ts


# --- usage-ошибки CLI: код 1 (контракт сверки) ----------------------------------------------------

@pytest.mark.parametrize(
    "argv",
    [
        [],
        ["--repair"],
        ["--window", "2026-12-01 00:00..2026-12-01 12:00", "--hour", "2026-12-01 10:00"],
        ["--window", "2026-12-01 00:00..2026-12-01 12:00", "--repair", "--hour", "2026-12-01 10:00"],
        ["--repair", "--hour", "2026-12-01 10:30"],
        ["--repair", "--hour", "yesterday"],
        ["--window", "2026-12-01 00:00"],
        ["--window", "2026-12-01 12:00..2026-12-01 00:00"],
        ["--window", "2026-12-01 00:00..2026-12-01 12:00", "--tolerance-pct", "-1"],
        ["--window", "2026-12-01 00:00..2026-12-01 12:00", "--tolerance-pct", "nan"],
        ["--window", "2026-12-01 00:00..2026-12-01 12:00", "--tolerance-pct", "abc"],
        ["--bogus"],
    ],
)
def test_usage_errors_exit_1(argv, monkeypatch):
    def no_spark(*a, **k):
        raise AssertionError("usage error must be reported before Spark starts")

    monkeypatch.setattr(reconcile, "get_spark", no_spark)
    with pytest.raises(SystemExit) as exc:
        reconcile.main(argv)
    assert exc.value.code == 1


# --- CLI --repair для незакрытого часа: отказ, код 1, ClickHouse не трогается ---------------------

class _NoStopSpark:
    def __init__(self, real):
        self._real = real

    def stop(self):
        pass

    def __getattr__(self, name):
        return getattr(self._real, name)


def test_cli_repair_open_hour_refused_without_changing_clickhouse(spark, monkeypatch, capsys):
    import common

    common.ensure_tables(spark)
    topic = "raw.papers.tester_open_hour"
    # Новейшее сообщение 2099-01-01 10:20: час 10:00 закроется только в 11:15.
    spark.sql(
        "INSERT INTO lake.bronze.raw_events VALUES "
        f"('{topic}', 0, 1, TIMESTAMP '2099-01-01 10:20:00', CAST('k' AS BINARY), CAST('v' AS BINARY), "
        "DATE '2099-01-01')"
    )
    calls = []

    def record(name):
        return lambda *a, **k: calls.append(name)

    monkeypatch.setattr(reconcile, "get_spark", lambda *a, **k: _NoStopSpark(spark))
    # Чтение из ClickHouse до отказа допустимо (какие топики есть в часе) — CH пуст; изменения запрещены.
    monkeypatch.setattr(reconcile, "ch_query_rows", lambda *a, **k: [])
    for name in ("ch_http_exec", "ch_insert_json"):
        monkeypatch.setattr(reconcile, name, record(name))
    try:
        rc = reconcile.main(["--repair", "--hour", "2099-01-01 10:00"])
    finally:
        spark.sql(f"DELETE FROM lake.bronze.raw_events WHERE topic = '{topic}'")
    assert rc == 1
    assert calls == []
    assert "refused" in capsys.readouterr().err


# --- M6: _repair первым действием вызывает check_repair_allowed(hour, _max_kafka_ts(spark)) --------
# spec round3 §1 «M6», §4 «M6»: вызов до чтения stage и до запросов к CH, затем check_repair_topics.
# Открытый час или пустой bronze -> RepairRefused, main возвращает 1, CH не меняется.

M6_HOUR = datetime(2026, 12, 1, 10)


class _RecordingSpark:
    """Подделка Spark для путей отказа: любое чтение таблицы записывается и считается ошибкой порядка."""

    def __init__(self, calls):
        self._calls = calls

    def table(self, name):
        self._calls.append(f"spark.table:{name}")
        raise RuntimeError(f"bronze/stage read before check_repair_allowed: {name}")

    def sql(self, *a, **k):
        self._calls.append("spark.sql")
        raise RuntimeError("spark.sql before check_repair_allowed")

    def stop(self):
        pass


def _instrument_m6(monkeypatch, calls, max_ts):
    """Подменяет _max_kafka_ts (возвращает max_ts) и все обращения к CH; check_repair_allowed — настоящий."""
    seen = {}

    def fake_max(_spark):
        calls.append("_max_kafka_ts")
        return max_ts

    real_allowed = reconcile.check_repair_allowed

    def allowed(hour, ts):
        calls.append("check_repair_allowed")
        seen["allowed_args"] = (hour, ts)
        return real_allowed(hour, ts)

    def by_topic(_spark):
        calls.append("_max_kafka_ts_by_topic")
        return {}

    def rec(name, result=None):
        def f(*a, **k):
            calls.append(name)
            return result
        return f

    monkeypatch.setattr(reconcile, "_max_kafka_ts", fake_max)
    monkeypatch.setattr(reconcile, "check_repair_allowed", allowed)
    monkeypatch.setattr(reconcile, "_max_kafka_ts_by_topic", by_topic)
    monkeypatch.setattr(reconcile, "ch_query_rows", rec("ch_query_rows", []))
    monkeypatch.setattr(reconcile, "ch_http_exec", rec("ch_http_exec"))
    monkeypatch.setattr(reconcile, "ch_insert_json", rec("ch_insert_json"))
    monkeypatch.setattr(reconcile, "ensure_tables", lambda *a, **k: None)
    return seen


@pytest.mark.parametrize(
    "max_ts",
    [
        None,                                   # пустой bronze
        datetime(2026, 12, 1, 10, 30),          # час 10:00 ещё идёт
        datetime(2026, 12, 1, 11, 14, 59),      # час закончился, но 15 минут не прошло
    ],
    ids=["empty_bronze", "open_hour", "lag_not_passed"],
)
def test_m6_repair_refused_before_reading_stage_or_clickhouse(monkeypatch, max_ts):
    calls = []
    seen = _instrument_m6(monkeypatch, calls, max_ts)
    with pytest.raises(reconcile.RepairRefused):
        reconcile._repair(_RecordingSpark(calls), M6_HOUR)
    assert calls == ["_max_kafka_ts", "check_repair_allowed"], calls
    assert seen["allowed_args"] == (M6_HOUR, max_ts)


@pytest.mark.parametrize("max_ts", [None, datetime(2026, 12, 1, 10, 30)], ids=["empty_bronze", "open_hour"])
def test_m6_cli_repair_refused_exit_1_clickhouse_untouched(monkeypatch, capsys, max_ts):
    calls = []
    _instrument_m6(monkeypatch, calls, max_ts)
    monkeypatch.setattr(reconcile, "get_spark", lambda *a, **k: _RecordingSpark(calls))
    rc = reconcile.main(["--repair", "--hour", "2026-12-01 10:00"])
    assert rc == 1
    assert "refused" in capsys.readouterr().err
    assert calls == ["_max_kafka_ts", "check_repair_allowed"], calls
    assert not {"ch_http_exec", "ch_insert_json", "ch_query_rows"} & set(calls)


# --- S3-M2: все чтения bronze в одном ремонте идут из одного снапшота Iceberg ------------------------------------


def test_pinned_bronze_ignores_appends_after_pin(spark):
    import common

    common.ensure_tables(spark)
    topic = "raw.papers.tester_m2_pin"
    row = ("INSERT INTO lake.bronze.raw_events VALUES ('{t}', 0, {o}, TIMESTAMP '2026-12-01 10:20:00', "
           "CAST('k' AS BINARY), CAST('v' AS BINARY), DATE '2026-12-01')")
    spark.sql(row.format(t=topic, o=1))
    try:
        pinned, sid = reconcile._pinned_bronze(spark)
        assert sid is not None
        spark.sql(row.format(t=topic, o=2))  # bronze_ingest дописал во время ремонта
        assert pinned.filter(f"topic = '{topic}'").count() == 1
        assert spark.table("lake.bronze.raw_events").filter(f"topic = '{topic}'").count() == 2
    finally:
        spark.sql(f"DELETE FROM lake.bronze.raw_events WHERE topic = '{topic}'")


def test_repair_reads_stage_and_closure_from_pinned_snapshot(spark, monkeypatch):
    """Темы часа и закрытость берутся из закреплённого снапшота, а не из живой таблицы."""
    calls = []
    _instrument_m6(monkeypatch, calls, datetime(2026, 12, 1, 12, 0))
    pinned_topic = "raw.papers.tester_m2_pinned"
    frame = spark.createDataFrame(
        [(pinned_topic, 0, 1, datetime(2026, 12, 1, 10, 20), b"k", b"v", datetime(2026, 12, 1).date())],
        "topic string, partition int, offset long, kafka_ts timestamp, key binary, value binary, ingest_date date",
    )
    monkeypatch.setattr(reconcile, "_pinned_bronze", lambda _s: (frame, 42))
    seen = {}

    def by_topic(bronze):
        seen["by_topic_arg"] = bronze
        return {}

    monkeypatch.setattr(reconcile, "_max_kafka_ts_by_topic", by_topic)

    def topics(hour, max_by_topic, bronze_topics, ch_topics):
        seen["bronze_topics"] = sorted(bronze_topics)
        raise reconcile.RepairRefused("tester stop after check_repair_topics")

    monkeypatch.setattr(reconcile, "check_repair_topics", topics)
    with pytest.raises(reconcile.RepairRefused, match="tester stop"):
        reconcile._repair(spark, M6_HOUR)
    assert seen["bronze_topics"] == [pinned_topic]
    assert seen["by_topic_arg"] is frame


def test_m6_repair_closed_hour_checks_allowed_first_then_topics(spark, monkeypatch):
    """Нормальный путь: закрытый час проходит check_repair_allowed, затем вызывается check_repair_topics.

    check_repair_topics подменён и останавливает ремонт отказом, чтобы не нужен был ClickHouse по JDBC.
    """
    import common

    common.ensure_tables(spark)
    topic = "raw.papers.tester_m6_closed"
    spark.sql(
        "INSERT INTO lake.bronze.raw_events VALUES "
        f"('{topic}', 0, 1, TIMESTAMP '2026-12-01 10:20:00', CAST('k' AS BINARY), CAST('v' AS BINARY), "
        "DATE '2026-12-01')"
    )
    calls = []
    max_ts = datetime(2026, 12, 1, 12, 0)
    seen = _instrument_m6(monkeypatch, calls, max_ts)
    monkeypatch.setattr(reconcile, "_max_kafka_ts_by_topic", lambda _s: calls.append("_max_kafka_ts_by_topic")
                        or {topic: max_ts})

    def topics(hour, max_by_topic, bronze_topics, ch_topics):
        calls.append("check_repair_topics")
        seen["topics_args"] = (hour, sorted(bronze_topics))
        raise reconcile.RepairRefused("tester stop after check_repair_topics")

    monkeypatch.setattr(reconcile, "check_repair_topics", topics)
    try:
        with pytest.raises(reconcile.RepairRefused, match="tester stop"):
            reconcile._repair(spark, M6_HOUR)
    finally:
        spark.sql(f"DELETE FROM lake.bronze.raw_events WHERE topic = '{topic}'")
    assert calls[:2] == ["_max_kafka_ts", "check_repair_allowed"], calls
    assert seen["allowed_args"] == (M6_HOUR, max_ts)
    assert "check_repair_topics" in calls
    assert calls.index("check_repair_allowed") < calls.index("check_repair_topics")
    assert topic in seen["topics_args"][1]
    assert "ch_http_exec" not in calls and "ch_insert_json" not in calls
