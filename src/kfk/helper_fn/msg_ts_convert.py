from datetime import datetime, timedelta, date, timezone
from zoneinfo import ZoneInfo


TAIPEI_TZ = ZoneInfo("Asia/Taipei")
DATETIME_FMT = "%Y-%m-%d %H:%M:%S.%f"


def days_to_date(days: int) -> str:
    return (date(1970, 1, 1) + timedelta(days=days)).isoformat()


def micros_to_datetime(ms: int) -> str:
    """Debezium MicroTimestamp (Postgres TIMESTAMP WITHOUT TIME ZONE) -> naive string.

    The value encodes the column's wall-clock time as if it were UTC,
    so no timezone conversion is applied.
    """
    return (datetime(1970, 1, 1) + timedelta(microseconds=ms)).strftime(DATETIME_FMT)


def epoch_ms_to_taipei_datetime(epoch_ms: int) -> str:
    """Real epoch milliseconds (e.g. Debezium `ts_ms`, which is UTC) -> naive Taiwan local time string."""
    utc_dt = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(milliseconds=epoch_ms)
    return utc_dt.astimezone(TAIPEI_TZ).strftime(DATETIME_FMT)
