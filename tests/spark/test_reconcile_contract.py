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
