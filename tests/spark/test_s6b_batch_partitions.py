"""S6-B: bronze_to_silver splits a large batch into partitions of about ROWS_PER_PARTITION rows."""
import pytest

pytest.importorskip("pyspark")
import bronze_to_silver as b2s  # noqa: E402


def test_small_batch_uses_parallelism():
    assert b2s.batch_partitions(10, 12, 5000) == 12


def test_large_batch_is_split_by_rows():
    assert b2s.batch_partitions(100_000, 12, 5000) == 20
    assert b2s.batch_partitions(630_000, 12, 5000) == 126
    assert b2s.batch_partitions(100_001, 4, 5000) == 21


def test_bad_settings_do_not_crash():
    assert b2s.batch_partitions(0, 0, 0) == 1
    assert b2s.batch_partitions(7, 0, 0) == 7
