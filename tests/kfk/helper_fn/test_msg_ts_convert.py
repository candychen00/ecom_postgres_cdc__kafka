"""Pure unit tests for src/kfk/helper_fn/msg_ts_convert.py.

Debezium encodes DATE as days since epoch and TIMESTAMP (MicroTimestamp)
as microseconds since epoch; these helpers convert them back to strings.
"""

import pytest

from src.kfk.helper_fn.msg_ts_convert import days_to_date, micros_to_datetime, epoch_ms_to_taipei_datetime


# ---------- days_to_date ----------

@pytest.mark.parametrize(
    "days, expected",
    [
        (0, "1970-01-01"),
        (1, "1970-01-02"),
        (-1, "1969-12-31"),
        (365, "1971-01-01"),
        (11016, "2000-02-29"),   # leap day
        (19723, "2024-01-01"),
        (20433, "2025-12-11"),
    ],
)
def test_days_to_date(days, expected):
    assert days_to_date(days) == expected


def test_days_to_date_returns_str():
    assert isinstance(days_to_date(0), str)


def test_days_to_date_out_of_range_raises():
    with pytest.raises(OverflowError):
        days_to_date(10**7)


# ---------- micros_to_datetime ----------

@pytest.mark.parametrize(
    "micros, expected",
    [
        (0, "1970-01-01 00:00:00.000000"),
        (1, "1970-01-01 00:00:00.000001"),
        (1_000_000, "1970-01-01 00:00:01.000000"),
        (-1, "1969-12-31 23:59:59.999999"),
        (86_400_000_000, "1970-01-02 00:00:00.000000"),
        (1_704_067_200_000_000, "2024-01-01 00:00:00.000000"),
        (1_704_067_200_123_456, "2024-01-01 00:00:00.123456"),
    ],
)
def test_micros_to_datetime(micros, expected):
    assert micros_to_datetime(micros) == expected


def test_micros_to_datetime_always_has_six_fraction_digits():
    out = micros_to_datetime(1_500_000)
    assert out == "1970-01-01 00:00:01.500000"
    assert len(out.split(".")[1]) == 6


def test_micros_to_datetime_is_naive_utc():
    # Result must not depend on local timezone (no tz suffix, epoch = 00:00)
    assert micros_to_datetime(0).endswith("00:00:00.000000")
    assert "+" not in micros_to_datetime(0)


# ---------- epoch_ms_to_taipei_datetime ----------

@pytest.mark.parametrize(
    "epoch_ms, expected",
    [
        (0, "1970-01-01 08:00:00.000000"),
        (1_704_067_200_000, "2024-01-01 08:00:00.000000"),
        (1_704_067_200_123, "2024-01-01 08:00:00.123000"),
        (1_704_038_400_000, "2024-01-01 00:00:00.000000"),   # 16:00 UTC prev day -> midnight Taipei
    ],
)
def test_epoch_ms_to_taipei_datetime(epoch_ms, expected):
    assert epoch_ms_to_taipei_datetime(epoch_ms) == expected


def test_epoch_ms_to_taipei_datetime_is_naive():
    out = epoch_ms_to_taipei_datetime(0)
    assert "+" not in out and "Z" not in out
