#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing,
#  software distributed under the License is distributed on an
#  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
#  KIND, either express or implied.  See the License for the
#  specific language governing permissions and limitations
#  under the License.
"""Helper methods for working with date/time representations."""

from __future__ import annotations

import re
from datetime import (
    date,
    datetime,
    time,
    timedelta,
)

EPOCH_DATE = date.fromisoformat("1970-01-01")
EPOCH_TIMESTAMP = datetime.fromisoformat("1970-01-01T00:00:00.000000")
# Seconds are optional, as in Java's ISO_LOCAL_DATE_TIME
ISO_TIMESTAMP = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(?::\d{2}(?:\.\d{1,9})?)?")
ISO_TIMESTAMP_NANO = re.compile(r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2})(?:(:\d{2})(?:(\.\d{1,6})(\d{1,3})?)?)?")
EPOCH_TIMESTAMPTZ = datetime.fromisoformat("1970-01-01T00:00:00.000000+00:00")
# Seconds are optional and the zone can be an offset or the UTC designator, as in Java's ISO_DATE_TIME
ISO_TIMESTAMPTZ = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(?::\d{2}(?:\.\d{1,9})?)?([-+]\d{2}:\d{2}(?::\d{2})?|[Zz])")
ISO_TIMESTAMPTZ_NANO = re.compile(
    r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2})(?:(:\d{2})(?:(\.\d{1,6})(\d{1,3})?)?)?([-+]\d{2}:\d{2}(?::\d{2})?|[Zz])"
)


def micros_to_days(timestamp: int) -> int:
    """Convert a timestamp in microseconds to a date in days."""
    return timedelta(microseconds=timestamp).days


def micros_to_time(micros: int) -> time:
    """Convert a timestamp in microseconds to a time."""
    micros, microseconds = divmod(micros, 1000000)
    micros, seconds = divmod(micros, 60)
    micros, minutes = divmod(micros, 60)
    hours = micros
    return time(hour=hours, minute=minutes, second=seconds, microsecond=microseconds)


def date_str_to_days(date_str: str) -> int:
    """Convert an ISO-8601 formatted date to days from 1970-01-01."""
    return (date.fromisoformat(date_str) - EPOCH_DATE).days


def date_to_days(date_val: date) -> int:
    """Convert a Python date object to days from 1970-01-01."""
    return (date_val - EPOCH_DATE).days


def days_to_date(days: int) -> date:
    """Create a date from the number of days from 1970-01-01."""
    return EPOCH_DATE + timedelta(days)


def time_str_to_micros(time_str: str) -> int:
    """Convert an ISO-8601 local time to microseconds from midnight."""
    parsed_time = time.fromisoformat(time_str)
    if parsed_time.tzinfo is not None:
        raise ValueError(f"Zone offset provided, but not expected: {time_str}")
    return time_to_micros(parsed_time)


def time_to_micros(t: time) -> int:
    """Convert a datetime.time object to microseconds from midnight."""
    return (((t.hour * 60 + t.minute) * 60) + t.second) * 1_000_000 + t.microsecond


def datetime_to_micros(dt: datetime) -> int:
    """Convert a datetime to microseconds from 1970-01-01T00:00:00.000000."""
    delta = dt - EPOCH_TIMESTAMPTZ if dt.tzinfo else dt - EPOCH_TIMESTAMP
    return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds


def timestamp_to_micros(timestamp_str: str) -> int:
    """Convert an ISO-9601 formatted timestamp without zone to microseconds from 1970-01-01T00:00:00.000000."""
    if ISO_TIMESTAMP.fullmatch(timestamp_str):
        # Parse through the nanosecond path and truncate to microseconds, mirroring Java
        return nanos_to_micros(timestamp_to_nanos(timestamp_str))
    if ISO_TIMESTAMPTZ.fullmatch(timestamp_str):
        # When we can match a timestamp without a zone, we can give a more specific error
        raise ValueError(f"Zone offset provided, but not expected: {timestamp_str}")
    raise ValueError(f"Invalid timestamp without zone: {timestamp_str} (must be ISO-8601)")


def time_str_to_nanos(time_str: str) -> int:
    """Convert an ISO-8601 formatted time to nanoseconds from midnight."""
    nanos = time_to_nanos(time.fromisoformat(time_str))
    # time.fromisoformat truncates the fractional seconds to microseconds.
    if match := re.match(r"T?[\d:]+[.,]\d{6}(\d{1,3})", time_str):
        nanos += int(match.group(1).ljust(3, "0"))
    return nanos


def time_to_nanos(t: time) -> int:
    """Convert a datetime.time object to nanoseconds from midnight."""
    # python datetime and time doesn't have nanoseconds support yet
    # https://github.com/python/cpython/issues/59648
    return ((((t.hour * 60 + t.minute) * 60) + t.second) * 1_000_000 + t.microsecond) * 1_000


def datetime_to_nanos(dt: datetime) -> int:
    """Convert a datetime to nanoseconds from 1970-01-01T00:00:00.000000000."""
    # python datetime and time doesn't have nanoseconds support yet
    # https://github.com/python/cpython/issues/59648
    delta = dt - EPOCH_TIMESTAMPTZ if dt.tzinfo else dt - EPOCH_TIMESTAMP
    return ((delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds) * 1_000


def timestamp_to_nanos(timestamp_str: str) -> int:
    """Convert an ISO-9601 formatted timestamp without zone to nanoseconds from 1970-01-01T00:00:00.000000000."""
    if match := ISO_TIMESTAMP_NANO.fullmatch(timestamp_str):
        # Python datetime does not have native nanoseconds support
        # Hence we need to extract nanoseconds timestamp manually
        # group(4) holds the sub-microsecond digits (fraction positions 7-9), so
        # right-pad to 3 digits before reading them as nanoseconds (e.g. "7" -> 700).
        ns_str = (match.group(4) or "0").ljust(3, "0")
        seconds_str = match.group(2) or ""
        ms_str = match.group(3) or ""
        timestamp_str_without_ns_str = match.group(1) + seconds_str + ms_str
        return datetime_to_nanos(datetime.fromisoformat(timestamp_str_without_ns_str)) + int(ns_str)
    if ISO_TIMESTAMPTZ_NANO.fullmatch(timestamp_str):
        # When we can match a timestamp without a zone, we can give a more specific error
        raise ValueError(f"Zone offset provided, but not expected: {timestamp_str}")
    raise ValueError(f"Invalid timestamp without zone: {timestamp_str} (must be ISO-8601)")


def _utc_offset(offset: str) -> str:
    # datetime.fromisoformat does not accept a lowercase "z" designator
    if offset in ("Z", "z"):
        return "+00:00"

    # Python normalizes overflowing minutes and seconds. Match Java's ZoneOffset limits.
    hours = int(offset[1:3])
    minutes = int(offset[4:6])
    seconds = int(offset[7:9] or "0")
    if minutes >= 60 or seconds >= 60 or (hours, minutes, seconds) > (18, 0, 0):
        raise ValueError(f"Invalid zone offset: {offset}")
    return offset


def is_utc_timestamptz(timestamptz_str: str) -> bool:
    """Check that an ISO-8601 timestamp with zone has a UTC offset, like Java's DateTimeUtil.isUTCTimestamptz."""
    match = ISO_TIMESTAMPTZ_NANO.fullmatch(timestamptz_str)
    return match is not None and match.group(5).lstrip("+-") in {"Z", "z", "00:00", "00:00:00"}


def timestamptz_to_nanos(timestamptz_str: str) -> int:
    """Convert an ISO-8601 formatted timestamp with zone to nanoseconds from 1970-01-01T00:00:00.000000000+00:00."""
    if match := ISO_TIMESTAMPTZ_NANO.fullmatch(timestamptz_str):
        # Python datetime does not have native nanoseconds support
        # Hence we need to extract nanoseconds timestamp manually
        # group(4) holds the sub-microsecond digits (fraction positions 7-9), so
        # right-pad to 3 digits before reading them as nanoseconds (e.g. "7" -> 700).
        ns_str = (match.group(4) or "0").ljust(3, "0")
        seconds_str = match.group(2) or ""
        ms_str = match.group(3) or ""
        timestamptz_str_without_ns_str = match.group(1) + seconds_str + ms_str + _utc_offset(match.group(5))
        return datetime_to_nanos(datetime.fromisoformat(timestamptz_str_without_ns_str)) + int(ns_str)
    if ISO_TIMESTAMP_NANO.fullmatch(timestamptz_str):
        # When we can match a timestamp without a zone, we can give a more specific error
        raise ValueError(f"Missing zone offset: {timestamptz_str} (must be ISO-8601)")
    raise ValueError(f"Invalid timestamp with zone: {timestamptz_str} (must be ISO-8601)")


def datetime_to_millis(dt: datetime) -> int:
    """Convert a datetime to milliseconds from 1970-01-01T00:00:00.000000."""
    delta = dt - EPOCH_TIMESTAMPTZ if dt.tzinfo else dt - EPOCH_TIMESTAMP
    return (delta.days * 86400 + delta.seconds) * 1_000 + delta.microseconds // 1_000


def millis_to_datetime(millis: int) -> datetime:
    """Convert milliseconds from epoch to a timestamp."""
    dt = timedelta(milliseconds=millis)
    return EPOCH_TIMESTAMP + dt


def timestamptz_to_micros(timestamptz_str: str) -> int:
    """Convert an ISO-8601 formatted timestamp with zone to microseconds from 1970-01-01T00:00:00.000000+00:00."""
    if ISO_TIMESTAMPTZ.fullmatch(timestamptz_str):
        # Parse through the nanosecond path and truncate to microseconds, mirroring Java
        return nanos_to_micros(timestamptz_to_nanos(timestamptz_str))
    if ISO_TIMESTAMP.fullmatch(timestamptz_str):
        # When we can match a timestamp without a zone, we can give a more specific error
        raise ValueError(f"Missing zone offset: {timestamptz_str} (must be ISO-8601)")
    raise ValueError(f"Invalid timestamp with zone: {timestamptz_str} (must be ISO-8601)")


def micros_to_timestamp(micros: int) -> datetime:
    """Convert microseconds from epoch to a timestamp."""
    dt = timedelta(microseconds=micros)
    return EPOCH_TIMESTAMP + dt


def micros_to_timestamptz(micros: int) -> datetime:
    """Convert microseconds from epoch to an utc timestamp."""
    dt = timedelta(microseconds=micros)
    return EPOCH_TIMESTAMPTZ + dt


def to_human_year(year_ordinal: int) -> str:
    """Convert a DateType value to human string."""
    return f"{EPOCH_TIMESTAMP.year + year_ordinal:0=4d}"


def to_human_month(month_ordinal: int) -> str:
    """Convert a DateType value to human string."""
    return f"{EPOCH_TIMESTAMP.year + month_ordinal // 12:0=4d}-{1 + month_ordinal % 12:0=2d}"


def to_human_day(day_ordinal: int) -> str:
    """Convert a DateType value to human string."""
    return (EPOCH_DATE + timedelta(days=day_ordinal)).isoformat()


def to_human_hour(hour_ordinal: int) -> str:
    """Convert a DateType value to human string."""
    return (EPOCH_TIMESTAMP + timedelta(hours=hour_ordinal)).isoformat("-", "hours")


def to_human_time(micros_from_midnight: int) -> str:
    """Convert a TimeType value to human string."""
    return micros_to_time(micros_from_midnight).isoformat()


def to_human_timestamptz(timestamp_micros: int) -> str:
    """Convert a TimestamptzType value to human string."""
    # The same string as for the nanosecond type, so trailing zeros of the fraction are dropped here too
    return to_human_timestamptz_ns(micros_to_nanos(timestamp_micros))


def to_human_timestamp(timestamp_micros: int) -> str:
    """Convert a TimestampType value to human string."""
    return to_human_timestamp_ns(micros_to_nanos(timestamp_micros))


def to_human_timestamp_ns(timestamp_nanos: int) -> str:
    """Convert a TimestampNanoType value to human string."""
    seconds, nanos = divmod(timestamp_nanos, 1_000_000_000)
    timestamp = (EPOCH_TIMESTAMP + timedelta(seconds=seconds)).isoformat()
    # Drop trailing zeros of the fraction, like Java's ISO_LOCAL_DATE_TIME
    return f"{timestamp}.{nanos:09d}".rstrip("0") if nanos else timestamp


def to_human_timestamptz_ns(timestamp_nanos: int) -> str:
    """Convert a TimestamptzNanoType value to human string."""
    return f"{to_human_timestamp_ns(timestamp_nanos)}+00:00"


def micros_to_hours(micros: int) -> int:
    """Convert a timestamp in microseconds to hours from 1970-01-01T00:00."""
    return micros // 3_600_000_000


def _civil_from_days(days: int) -> tuple[int, int]:
    """Return the year and month of the number of days from 1970-01-01.

    The conversion uses integer arithmetic, so values outside the range of ``datetime.date``, such
    as the day after 9999-12-31, are converted as well. Based on
    https://howardhinnant.github.io/date_algorithms.html#civil_from_days.
    """
    z = days + 719468
    era = z // 146097
    doe = z - era * 146097
    yoe = (doe - doe // 1460 + doe // 36524 - doe // 146096) // 365
    doy = doe - (365 * yoe + yoe // 4 - yoe // 100)
    mp = (5 * doy + 2) // 153
    month = mp + 3 if mp < 10 else mp - 9
    year = yoe + era * 400 + (1 if month <= 2 else 0)
    return year, month


def days_to_months(days: int) -> int:
    year, month = _civil_from_days(days)
    return (year - EPOCH_DATE.year) * 12 + (month - EPOCH_DATE.month)


def micros_to_months(micros: int) -> int:
    return days_to_months(micros // 86_400_000_000)


def days_to_years(days: int) -> int:
    return _civil_from_days(days)[0] - EPOCH_DATE.year


def micros_to_years(micros: int) -> int:
    return days_to_years(micros // 86_400_000_000)


def nanos_to_timestamp(nanos: int) -> datetime:
    """Convert nanoseconds from epoch to a microsecond timestamp."""
    dt = timedelta(microseconds=nanos_to_micros(nanos))
    return EPOCH_TIMESTAMP + dt


def nanos_to_years(nanos: int) -> int:
    return days_to_years(nanos // 86_400_000_000_000)


def nanos_to_months(nanos: int) -> int:
    return days_to_months(nanos // 86_400_000_000_000)


def nanos_to_days(nanos: int) -> int:
    """Convert a timestamp in nanoseconds to a date in days."""
    return timedelta(microseconds=nanos // 1000).days


def nanos_to_time(nanos: int) -> time:
    """Convert a timestamp in nanoseconds to a microsecond precision time."""
    micros = nanos_to_micros(nanos)
    micros, microseconds = divmod(micros, 1000000)
    micros, seconds = divmod(micros, 60)
    micros, minutes = divmod(micros, 60)
    hours = micros
    return time(hour=hours, minute=minutes, second=seconds, microsecond=microseconds)


def nanos_to_hours(nanos: int) -> int:
    """Convert a timestamp in nanoseconds to hours from 1970-01-01T00:00."""
    return nanos // 3_600_000_000_000


def nanos_to_micros(nanos: int) -> int:
    """Convert a nanoseconds timestamp to microsecond timestamp by dropping precision."""
    return nanos // 1000


def micros_to_nanos(micros: int) -> int:
    """Convert a microseconds timestamp to nanosecond timestamp."""
    return micros * 1000
