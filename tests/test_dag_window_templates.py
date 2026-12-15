"""Окно reconcile в DAG scipulse_etl (--window "<начало>..<конец>") для трёх видов запуска.

Найдено на стенде (Ubuntu, плановый прогон): в Airflow 3 cron-расписание даёт data_interval_start == data_interval_end,
окно получалось нулевой длины, reconcile падал с "--window end must be after start". Тест достаёт шаблоны из файла DAG
разбором исходника (без импорта Airflow) и рендерит их через Jinja с контекстом, похожим на контекст задачи.
"""
import ast
import datetime as dt
import types
from pathlib import Path

import pytest

jinja2 = pytest.importorskip("jinja2")

DAG = Path(__file__).resolve().parents[1] / "platform" / "airflow" / "dags" / "scipulse_etl.py"
RUN_AFTER = dt.datetime(2026, 12, 14, 3, 0, tzinfo=dt.timezone.utc)


def _template(name: str) -> str:
    for node in ast.parse(DAG.read_text(encoding="utf-8")).body:
        if isinstance(node, ast.Assign) and any(getattr(t, "id", "") == name for t in node.targets):
            return ast.literal_eval(node.value)
    raise AssertionError(f"{name} не найден в {DAG}")


def _render(name: str, **extra) -> str:
    ctx = dict(
        dag_run=types.SimpleNamespace(run_after=RUN_AFTER),
        macros=types.SimpleNamespace(timedelta=dt.timedelta),
    )
    ctx.update(extra)
    return jinja2.Environment().from_string(_template(name)).render(**ctx)


def _window(**extra):
    return _render("INTERVAL_START", **extra), _render("INTERVAL_END", **extra)


def test_cron_run_with_equal_interval_bounds_gets_a_day_window():
    at = dt.datetime(2026, 12, 14, 3, 0, tzinfo=dt.timezone.utc)
    start, end = _window(data_interval_start=at, data_interval_end=at)
    assert (start, end) == ("2026-12-13T03:00:00+00:00", "2026-12-14T03:00:00+00:00")


def test_run_with_a_real_interval_keeps_it():
    start, end = _window(
        data_interval_start=dt.datetime(2026, 12, 13, 3, 0, tzinfo=dt.timezone.utc),
        data_interval_end=dt.datetime(2026, 12, 13, 15, 0, tzinfo=dt.timezone.utc),
    )
    assert (start, end) == ("2026-12-13T03:00:00+00:00", "2026-12-13T15:00:00+00:00")


def test_manual_run_without_an_interval_gets_a_day_before_the_run_time():
    start, end = _window()
    assert (start, end) == ("2026-12-13T03:00:00+00:00", "2026-12-14T03:00:00+00:00")


@pytest.mark.parametrize(
    "extra",
    [
        {},
        {"data_interval_start": RUN_AFTER, "data_interval_end": RUN_AFTER},
        {"data_interval_start": RUN_AFTER - dt.timedelta(hours=6), "data_interval_end": RUN_AFTER},
    ],
)
def test_the_window_always_ends_after_it_starts(extra):
    start, end = _window(**extra)
    assert dt.datetime.fromisoformat(end) > dt.datetime.fromisoformat(start)
