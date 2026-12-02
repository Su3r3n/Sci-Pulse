"""Pure functions of reconcile.py: classify (tol in percent, tol=0 by default), closed_hours,
the repair guard (check_repair_allowed) and the CLI exit code of usage errors."""

from datetime import datetime

import pytest

pytest.importorskip("pyspark")  # reconcile imports common, which imports pyspark

from reconcile import (  # noqa: E402
    RepairRefused,
    check_repair_allowed,
    check_repair_topics,
    classify,
    closed_hours,
    main,
    topic_in_list,
)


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


def test_repair_refuses_open_hour():
    hour = dt("2026-12-01 10:00")
    # The hour ends at 11:00; it is closed only when the newest message is at least 15 minutes later.
    with pytest.raises(RepairRefused, match="not closed"):
        check_repair_allowed(hour, dt("2026-12-01 11:14"))
    with pytest.raises(RepairRefused, match="not closed"):
        check_repair_allowed(dt("2026-12-01 11:00"), dt("2026-12-01 11:30"))  # the current hour
    check_repair_allowed(hour, dt("2026-12-01 11:15"))  # closed: no exception


def test_repair_refuses_when_bronze_is_empty():
    with pytest.raises(RepairRefused, match="no raw.papers"):
        check_repair_allowed(dt("2026-12-01 10:00"), None)


HOUR_10 = dt("2026-12-01 10:00")
ARXIV, OPENALEX = "raw.papers.arxiv", "raw.papers.openalex"


def test_repair_per_topic_lagging_topic_keeps_hour_open():
    # arxiv is far ahead, openalex has messages in the hour but its newest one is still inside it.
    # The global newest message (arxiv 11:30) would close the hour; per topic it must not (review C).
    max_by_topic = {ARXIV: dt("2026-12-01 11:30"), OPENALEX: dt("2026-12-01 10:30")}
    with pytest.raises(RepairRefused, match="not closed for: raw.papers.openalex"):
        check_repair_topics(HOUR_10, max_by_topic, [ARXIV, OPENALEX], [ARXIV])


def test_repair_per_topic_ch_rows_count_as_affected_topics():
    # openalex has no bronze messages in the hour but has rows in ClickHouse for it: refused, nothing deleted.
    max_by_topic = {ARXIV: dt("2026-12-01 11:30"), OPENALEX: dt("2026-12-01 12:00")}
    with pytest.raises(RepairRefused, match="topics raw.papers.openalex have rows in ClickHouse"):
        check_repair_topics(HOUR_10, max_by_topic, [ARXIV], [ARXIV, OPENALEX])


def test_repair_per_topic_allows_hour_when_every_affected_topic_is_closed():
    max_by_topic = {ARXIV: dt("2026-12-01 11:15"), OPENALEX: dt("2026-12-01 11:20")}
    check_repair_topics(HOUR_10, max_by_topic, [ARXIV, OPENALEX], [ARXIV, OPENALEX])  # no exception
    # Topics outside the hour do not block it: a topic with no messages in the hour is not affected.
    max_by_topic[OPENALEX] = dt("2026-12-01 10:10")
    check_repair_topics(HOUR_10, max_by_topic, [ARXIV], [ARXIV])  # no exception


def test_repair_per_topic_boundary_is_fifteen_minutes():
    max_by_topic = {ARXIV: dt("2026-12-01 11:14")}
    with pytest.raises(RepairRefused, match="not closed"):
        check_repair_topics(HOUR_10, max_by_topic, [ARXIV], [])
    max_by_topic[ARXIV] = dt("2026-12-01 11:15")
    check_repair_topics(HOUR_10, max_by_topic, [ARXIV], [])


def test_repair_per_topic_refuses_without_bronze():
    with pytest.raises(RepairRefused, match="no raw.papers"):
        check_repair_topics(HOUR_10, {}, [], [])


def test_topic_in_list_escapes_quotes_and_backslashes():
    assert topic_in_list([ARXIV, OPENALEX]) == "'raw.papers.arxiv', 'raw.papers.openalex'"
    assert topic_in_list(["raw.papers.a'b\\c"]) == "'raw.papers.a\\'b\\\\c'"


def test_usage_error_exits_with_one():
    for argv in (["--window", "2026-12-01 00:00..2026-12-01 01:00", "--tolerance-pct", "-1"], ["--repair"], []):
        with pytest.raises(SystemExit) as exc:
            main(argv)
        assert exc.value.code == 1
