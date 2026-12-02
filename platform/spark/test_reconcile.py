"""Pure functions of reconcile.py: classify (tol in percent, tol=0 by default) and closed_hours."""

from datetime import datetime

import pytest

pytest.importorskip("pyspark")  # reconcile imports common, which imports pyspark

from reconcile import classify, closed_hours  # noqa: E402


def dt(text):
    return datetime.fromisoformat(text)


@pytest.mark.parametrize(
    "bronze, ch, tol, expected",
    [
        (10, 10, 0, "ok"),
        (10, 9, 0, "loss"),
        (10, 11, 0, "duplicate"),
        (0, 0, 0, "ok"),
        (100, 99, 1, "ok"),  # within 1 %
        (100, 98, 1, "loss"),
        (100, 102, 1, "duplicate"),
        (0, 3, 50, "duplicate"),  # nothing in bronze, something in ClickHouse
    ],
)
def test_classify(bronze, ch, tol, expected):
    assert classify(bronze, ch, tol) == expected


def test_classify_rejects_negative_tolerance():
    with pytest.raises(ValueError):
        classify(1, 1, -1)


def test_closed_hours_cut_fifteen_minutes_and_round_down():
    start, end = dt("2026-12-01 00:00"), dt("2026-12-01 06:00")
    # 05:14 - 15 min = 04:59 -> rounded down to 04:00: hours 00..03 are closed.
    assert closed_hours(start, end, dt("2026-12-01 05:14")) == [dt(f"2026-12-01 0{h}:00") for h in range(4)]
    # 05:15 - 15 min = 05:00: hour 04:00 is closed too.
    assert len(closed_hours(start, end, dt("2026-12-01 05:15"))) == 5


def test_closed_hours_limited_by_window_end():
    hours = closed_hours(dt("2026-12-01 00:00"), dt("2026-12-01 03:00"), dt("2026-12-02 00:00"))
    assert hours == [dt("2026-12-01 00:00"), dt("2026-12-01 01:00"), dt("2026-12-01 02:00")]


def test_closed_hours_unaligned_start_skips_partial_first_hour():
    hours = closed_hours(dt("2026-12-01 00:30"), dt("2026-12-01 03:00"), dt("2026-12-02 00:00"))
    assert hours[0] == dt("2026-12-01 01:00")


def test_closed_hours_empty_cases():
    assert closed_hours(dt("2026-12-01 00:00"), dt("2026-12-01 03:00"), None) == []
    assert closed_hours(dt("2026-12-01 00:00"), dt("2026-12-01 03:00"), dt("2026-12-01 00:10")) == []
