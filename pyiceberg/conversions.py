# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""Utility module for various conversions around PrimitiveType implementations.

This module enables:
    - Converting partition strings to built-in python objects.
    - Converting a value to a byte buffer.
    - Converting a byte buffer to a value.
    - Converting a json-single field serialized field

Note:
    Conversion logic varies based on the PrimitiveType implementation. Therefore conversion functions
    are defined here as generic functions using the @singledispatch decorator. For each PrimitiveType
    implementation, a concrete function is registered for each generic conversion function. For PrimitiveType
    implementations that share the same conversion logic, registrations can be stacked.
"""

import codecs
import math
import uuid
from collections.abc import Callable
from datetime import date, datetime, time
from decimal import Decimal, InvalidOperation, localcontext
from functools import singledispatch
from struct import Struct
from typing import (
    Any,
)

from pyiceberg.typedef import UTF8, L
from pyiceberg.types import (
    BinaryType,
    BooleanType,
    DateType,
    DecimalType,
    DoubleType,
    FixedType,
    FloatType,
    GeographyType,
    GeometryType,
    IntegerType,
    LongType,
    PrimitiveType,
    StringType,
    TimestampNanoType,
    TimestampType,
    TimestamptzNanoType,
    TimestamptzType,
    TimeType,
    UnknownType,
    UUIDType,
    strtobool,
)
from pyiceberg.utils.datetime import (
    date_str_to_days,
    date_to_days,
    datetime_to_micros,
    datetime_to_nanos,
    days_to_date,
    is_utc_timestamptz,
    micros_to_time,
    micros_to_timestamp,
    micros_to_timestamptz,
    time_str_to_micros,
    time_to_micros,
    timestamp_to_micros,
    timestamp_to_nanos,
    timestamptz_to_micros,
    timestamptz_to_nanos,
    to_human_day,
    to_human_time,
    to_human_timestamp,
    to_human_timestamp_ns,
    to_human_timestamptz,
    to_human_timestamptz_ns,
)
from pyiceberg.utils.decimal import decimal_to_bytes, unscaled_to_decimal

HIVE_NULL = "__HIVE_DEFAULT_PARTITION__"

_BOOL_STRUCT = Struct("<?")
_INT_STRUCT = Struct("<i")
_LONG_STRUCT = Struct("<q")
_FLOAT_STRUCT = Struct("<f")
_DOUBLE_STRUCT = Struct("<d")

# Scaled bounds are not range checked: a bound can be wider than the data, and Python ints keep comparisons exact
_MICROS_PER_DAY = 86_400 * 1_000_000
_NANOS_PER_DAY = 86_400 * 1_000_000_000


class _UnrepresentablePartitionValueError(ValueError):
    """A partition value that parses, but that the partition type cannot hold without changing it."""


def handle_none(func: Callable) -> Callable:
    """Handle cases where partition values are `None` or "__HIVE_DEFAULT_PARTITION__".

    Args:
        func (Callable): A function registered to the singledispatch function `partition_to_py`.
    """

    def wrapper(primitive_type: PrimitiveType, value_str: str | None) -> Any:
        if value_str is None or value_str == HIVE_NULL:
            return None
        return func(primitive_type, value_str)

    return wrapper


@singledispatch
def partition_to_py(primitive_type: PrimitiveType, value_str: str) -> int | float | str | uuid.UUID | bytes | Decimal:
    """Convert a partition string to a python built-in.

    Args:
        primitive_type (PrimitiveType): An implementation of the PrimitiveType base class.
        value_str (str): A string representation of a partition value.

    Raises:
        ValueError: If a decimal value is non-finite or cannot fit the type exactly.
    """
    raise TypeError(f"Cannot convert '{value_str}' to unsupported type: {primitive_type}")


@partition_to_py.register(BooleanType)
@handle_none
def _(primitive_type: BooleanType, value_str: str) -> int | float | str | uuid.UUID:
    return strtobool(value_str)


@partition_to_py.register(IntegerType)
@partition_to_py.register(LongType)
@partition_to_py.register(DateType)
@partition_to_py.register(TimeType)
@partition_to_py.register(TimestampType)
@partition_to_py.register(TimestampNanoType)
@partition_to_py.register(TimestamptzType)
@partition_to_py.register(TimestamptzNanoType)
@handle_none
def _(primitive_type: PrimitiveType, value_str: str) -> int:
    """Convert a string to an integer value.

    Raises:
        ValueError: If the scale/exponent is not 0.
    """
    _, _, exponent = Decimal(value_str).as_tuple()
    if exponent != 0:  # Raise if there are digits to the right of the decimal
        raise ValueError(f"Cannot convert partition value, value cannot have fractional digits for {primitive_type} partition")
    return int(value_str)


@partition_to_py.register(FloatType)
@partition_to_py.register(DoubleType)
@handle_none
def _(_: PrimitiveType, value_str: str) -> float:
    return float(value_str)


@partition_to_py.register(StringType)
@handle_none
def _(_: StringType, value_str: str) -> str:
    return value_str


@partition_to_py.register(UUIDType)
@handle_none
def _(_: UUIDType, value_str: str) -> uuid.UUID:
    return uuid.UUID(value_str)


@partition_to_py.register(FixedType)
@partition_to_py.register(BinaryType)
@handle_none
def _(_: PrimitiveType, value_str: str) -> bytes:
    return bytes(value_str, UTF8)


@partition_to_py.register(DecimalType)
@handle_none
def _(primitive_type: DecimalType, value_str: str) -> Decimal:
    """Convert a string to a decimal with the scale of the type, such as 1.5 to 1.50 for decimal(10, 2).

    Raises:
        ValueError: If the value is not finite, or needs more digits than the precision and scale of the type allow.
    """
    value = Decimal(value_str)
    if not value.is_finite():
        raise _UnrepresentablePartitionValueError(
            f"Cannot convert partition value {value_str} to {primitive_type}, value is not finite"
        )
    # Quantize raises if the result has more digits than the precision of the type, and rounds digits beyond the scale
    try:
        with localcontext(prec=primitive_type.precision):
            rescaled = value.quantize(Decimal((0, (1,), -primitive_type.scale)))
    except InvalidOperation as e:
        raise _UnrepresentablePartitionValueError(
            f"Cannot convert partition value {value_str} to {primitive_type} without losing digits"
        ) from e
    if rescaled != value:
        raise _UnrepresentablePartitionValueError(
            f"Cannot convert partition value {value_str} to {primitive_type} without losing digits"
        )
    return rescaled


@partition_to_py.register(UnknownType)
@handle_none
def _(type_: UnknownType, _: str) -> None:
    return None


@partition_to_py.register(GeometryType)
@partition_to_py.register(GeographyType)
@handle_none
def _(_: PrimitiveType, value_str: str) -> bytes:
    """Convert a geometry/geography partition string to bytes.

    Note: Partition values for geometry/geography types are expected to be
    hex-encoded WKB (Well-Known Binary) strings.
    """
    return bytes.fromhex(value_str)


@singledispatch
def to_bytes(
    primitive_type: PrimitiveType, _: bool | bytes | Decimal | date | datetime | float | str | time | uuid.UUID
) -> bytes | None:
    """Convert a built-in python value to bytes.

    This conversion follows the serialization scheme for storing single values as individual binary values
    defined in the Iceberg specification that can be found at
    https://iceberg.apache.org/spec/#appendix-d-single-value-serialization

    Args:
        primitive_type (PrimitiveType): An implementation of the PrimitiveType base class.
        _: The value to convert to bytes (The type of this value depends on which dispatched function is
            used--check dispatchable functions for type hints).
    """
    raise TypeError(f"scale does not match {primitive_type}")


@to_bytes.register(BooleanType)
def _(_: BooleanType, value: bool) -> bytes:
    return _BOOL_STRUCT.pack(1 if value else 0)


@to_bytes.register(IntegerType)
def _(_: PrimitiveType, value: int) -> bytes:
    return _INT_STRUCT.pack(value)


@to_bytes.register(LongType)
def _(_: PrimitiveType, value: int) -> bytes:
    return _LONG_STRUCT.pack(value)


@to_bytes.register(TimestampType)
@to_bytes.register(TimestamptzType)
def _(_: PrimitiveType, value: datetime | int) -> bytes:
    if isinstance(value, datetime):
        value = datetime_to_micros(value)
    return _LONG_STRUCT.pack(value)


@to_bytes.register(TimestampNanoType)
@to_bytes.register(TimestamptzNanoType)
def _(_: PrimitiveType, value: datetime | int) -> bytes:
    if isinstance(value, datetime):
        value = datetime_to_nanos(value)
    return _LONG_STRUCT.pack(value)


@to_bytes.register(DateType)
def _(_: DateType, value: date | int) -> bytes:
    if isinstance(value, date):
        value = date_to_days(value)
    return _INT_STRUCT.pack(value)


@to_bytes.register(TimeType)
def _(_: TimeType, value: time | int) -> bytes:
    if isinstance(value, time):
        value = time_to_micros(value)
    return _LONG_STRUCT.pack(value)


@to_bytes.register(FloatType)
def _(_: FloatType, value: float) -> bytes:
    """Convert a float value into bytes.

    Note: float in python is implemented using a double in C. Therefore this involves a conversion of a 32-bit (single precision)
    float to a 64-bit (double precision) float which introduces some imprecision.
    """
    return _FLOAT_STRUCT.pack(value)


@to_bytes.register(DoubleType)
def _(_: DoubleType, value: float) -> bytes:
    return _DOUBLE_STRUCT.pack(value)


@to_bytes.register(StringType)
def _(_: StringType, value: str) -> bytes:
    return value.encode(UTF8)


@to_bytes.register(UUIDType)
def _(_: UUIDType, value: uuid.UUID | bytes) -> bytes:
    if isinstance(value, bytes):
        return value
    return value.bytes


@to_bytes.register(BinaryType)
@to_bytes.register(FixedType)
@to_bytes.register(GeometryType)
@to_bytes.register(GeographyType)
def _(_: PrimitiveType, value: bytes) -> bytes:
    return value


@to_bytes.register(DecimalType)
def _(primitive_type: DecimalType, value: Decimal) -> bytes:
    """Convert a Decimal value to bytes given a DecimalType instance with defined precision and scale.

    Args:
        primitive_type (DecimalType): A DecimalType instance with precision and scale.
        value (Decimal): A Decimal instance.

    Raises:
        ValueError: If either the precision or scale of `value` does not match that defined in the DecimalType instance.


    Returns:
        bytes: The byte representation of `value`.
    """
    _, digits, exponent = value.as_tuple()
    # A Decimal carries the negated scale as its exponent, so a value with a negative
    # scale (1E+2) must not be read as if it had the matching positive one
    value_scale = -int(exponent)
    if value_scale != primitive_type.scale:
        raise ValueError(f"Cannot serialize value, scale of value does not match type {primitive_type}: {value_scale}")
    if len(digits) > primitive_type.precision:
        raise ValueError(
            f"Cannot serialize value, precision of value is greater than precision of type {primitive_type}: {len(digits)}"
        )

    return decimal_to_bytes(value)


@to_bytes.register(UnknownType)
def _(_: UnknownType, value: Any) -> None:
    """Return None since the unknown type has no binary representation."""
    return


@singledispatch
def from_bytes(primitive_type: PrimitiveType, b: bytes) -> L:
    """Convert bytes to a built-in python value.

    Args:
        primitive_type (PrimitiveType): An implementation of the PrimitiveType base class.
        b (bytes): The bytes to convert.
    """
    raise TypeError(f"Cannot deserialize bytes, type {primitive_type} not supported: {b!r}")


@from_bytes.register(BooleanType)
def _(_: BooleanType, b: bytes) -> bool:
    return _BOOL_STRUCT.unpack(b)[0] != 0


@from_bytes.register(IntegerType)
@from_bytes.register(DateType)
def _(_: PrimitiveType, b: bytes) -> int:
    return _INT_STRUCT.unpack(b)[0]


@from_bytes.register(TimeType)
@from_bytes.register(TimestamptzType)
@from_bytes.register(TimestamptzNanoType)
def _(_: PrimitiveType, b: bytes) -> int:
    return _LONG_STRUCT.unpack(b)[0]


@from_bytes.register(TimestampType)
def _(_: TimestampType, b: bytes) -> int:
    if len(b) < 8:
        # If the length is 4 bytes, it is a date promoted to timestamp, stored as days from the epoch
        return _INT_STRUCT.unpack(b)[0] * _MICROS_PER_DAY
    return _LONG_STRUCT.unpack(b)[0]


@from_bytes.register(TimestampNanoType)
def _(_: TimestampNanoType, b: bytes) -> int:
    if len(b) < 8:
        # If the length is 4 bytes, it is a date promoted to timestamp_ns, stored as days from the epoch
        return _INT_STRUCT.unpack(b)[0] * _NANOS_PER_DAY
    return _LONG_STRUCT.unpack(b)[0]


@from_bytes.register(LongType)
def _(_: PrimitiveType, b: bytes) -> int:
    if len(b) < 8:
        # If the length is 4 bytes, it is a promoted IntegerType
        return _INT_STRUCT.unpack(b)[0]
    return _LONG_STRUCT.unpack(b)[0]


@from_bytes.register(FloatType)
def _(_: FloatType, b: bytes) -> float:
    return _FLOAT_STRUCT.unpack(b)[0]


@from_bytes.register(DoubleType)
def _(_: DoubleType, b: bytes) -> float:
    if len(b) < 8:
        # If the length is 4 bytes, it is a promoted FloatType
        return _FLOAT_STRUCT.unpack(b)[0]
    return _DOUBLE_STRUCT.unpack(b)[0]


@from_bytes.register(StringType)
def _(_: StringType, b: bytes) -> str:
    return bytes(b).decode(UTF8)


@from_bytes.register(BinaryType)
@from_bytes.register(FixedType)
@from_bytes.register(GeometryType)
@from_bytes.register(GeographyType)
def _(_: PrimitiveType, b: bytes) -> bytes:
    return b


@from_bytes.register(UUIDType)
def _(_: UUIDType, b: bytes) -> uuid.UUID:
    return uuid.UUID(bytes=b)


@from_bytes.register(DecimalType)
def _(primitive_type: DecimalType, buf: bytes) -> Decimal:
    unscaled = int.from_bytes(buf, "big", signed=True)
    return unscaled_to_decimal(unscaled, primitive_type.scale)


@from_bytes.register(UnknownType)
def _(type_: UnknownType, buf: bytes) -> None:
    return None


@singledispatch
def to_json(primitive_type: PrimitiveType, val: Any) -> L:
    """Convert built-in python values into JSON value types.

    https://iceberg.apache.org/spec/#json-single-value-serialization

    Args:
        primitive_type (PrimitiveType): An implementation of the PrimitiveType base class.
        val (Any): The arbitrary built-in value to convert into the right form
    """
    raise TypeError(f"Cannot deserialize bytes, type {primitive_type} not supported: {val}")


@to_json.register(BooleanType)
def _(_: BooleanType, val: bool) -> bool:
    """Python bool automatically converts into a JSON bool."""
    return val


@to_json.register(IntegerType)
@to_json.register(LongType)
def _(_: IntegerType | LongType, val: int) -> int:
    """Python int automatically converts to a JSON int."""
    return val


@to_json.register(DateType)
def _(_: DateType, val: date | int) -> str:
    """JSON date is string encoded."""
    if isinstance(val, date):
        val = date_to_days(val)
    return to_human_day(val)


@to_json.register(TimeType)
def _(_: TimeType, val: int | time) -> str:
    """Python time or microseconds since epoch serializes into an ISO8601 time."""
    if isinstance(val, time):
        val = time_to_micros(val)
    return to_human_time(val)


@to_json.register(TimestampType)
def _(_: PrimitiveType, val: int | datetime) -> str:
    """Python datetime (without timezone) or microseconds since epoch serializes into an ISO8601 timestamp."""
    if isinstance(val, datetime):
        val = datetime_to_micros(val)

    return to_human_timestamp(val)


@to_json.register(TimestamptzType)
def _(_: TimestamptzType, val: int | datetime) -> str:
    """Python datetime (with timezone) or microseconds since epoch serializes into an ISO8601 timestamp."""
    if isinstance(val, datetime):
        val = datetime_to_micros(val)
    return to_human_timestamptz(val)


@to_json.register(TimestampNanoType)
def _(_: TimestampNanoType, val: int | datetime) -> str:
    """Python datetime (without timezone) or nanoseconds since epoch serializes into an ISO8601 timestamp."""
    if isinstance(val, datetime):
        val = datetime_to_nanos(val)
    return to_human_timestamp_ns(val)


@to_json.register(TimestamptzNanoType)
def _(_: TimestamptzNanoType, val: int | datetime) -> str:
    """Python datetime (with timezone) or nanoseconds since epoch serializes into an ISO8601 timestamp."""
    if isinstance(val, datetime):
        val = datetime_to_nanos(val)
    return to_human_timestamptz_ns(val)


@to_json.register(FloatType)
@to_json.register(DoubleType)
def _(_: FloatType | DoubleType, val: float) -> float:
    """Float serializes into JSON float."""
    return val


@to_json.register(StringType)
def _(_: StringType, val: str) -> str:
    """Python string serializes into JSON string."""
    return val


@to_json.register(FixedType)
def _(t: FixedType, b: bytes) -> str:
    """Python bytes serializes into hexadecimal encoded string."""
    if len(t) != len(b):
        raise ValueError(f"FixedType has length {len(t)}, which is different from the value: {len(b)}")

    return codecs.encode(b, "hex").decode(UTF8)


@to_json.register(BinaryType)
def _(_: BinaryType, b: bytes) -> str:
    """Python bytes serializes into hexadecimal encoded string."""
    return codecs.encode(b, "hex").decode(UTF8)


@to_json.register(DecimalType)
def _(_: DecimalType, val: Decimal) -> str:
    """Python decimal serializes into string.

    Stores the string representation of the decimal value, specifically, for
    values with a positive scale, the number of digits to the right of the
    decimal point is used to indicate scale, for values with a negative scale,
    the scientific notation is used and the exponent must equal the negated scale.
    """
    exponent = val.as_tuple().exponent
    if isinstance(exponent, int) and exponent <= 0:
        # str() switches to scientific notation for small values, such as 0E-8
        return f"{val:f}"
    return str(val)


@to_json.register(UUIDType)
def _(_: UUIDType, val: uuid.UUID) -> str:
    """Serialize into a JSON string."""
    return str(val)


@to_json.register(GeometryType)
def _(_: GeometryType, val: bytes) -> str:
    """Serialize geometry to WKT string per Iceberg spec.

    Note: This requires WKB to WKT conversion which is not yet implemented.
    The Iceberg spec requires geometry values to be serialized as WKT strings
    in JSON, but PyIceberg stores geometry as WKB bytes at runtime.

    Raises:
        NotImplementedError: WKB to WKT conversion is not yet supported.
    """
    raise NotImplementedError(
        "Geometry JSON serialization requires WKB to WKT conversion, which is not yet implemented. "
        "See https://iceberg.apache.org/spec/#json-single-value-serialization for spec details."
    )


@to_json.register(GeographyType)
def _(_: GeographyType, val: bytes) -> str:
    """Serialize geography to WKT string per Iceberg spec.

    Note: This requires WKB to WKT conversion which is not yet implemented.
    The Iceberg spec requires geography values to be serialized as WKT strings
    in JSON, but PyIceberg stores geography as WKB bytes at runtime.

    Raises:
        NotImplementedError: WKB to WKT conversion is not yet supported.
    """
    raise NotImplementedError(
        "Geography JSON serialization requires WKB to WKT conversion, which is not yet implemented. "
        "See https://iceberg.apache.org/spec/#json-single-value-serialization for spec details."
    )


@singledispatch
def from_json(primitive_type: PrimitiveType, val: Any) -> L:
    """Convert JSON value types into built-in python values.

    https://iceberg.apache.org/spec/#json-single-value-serialization

    Args:
        primitive_type (PrimitiveType): An implementation of the PrimitiveType base class.
        val (Any): The arbitrary JSON value to convert into the right form
    """
    raise TypeError(f"Cannot deserialize bytes, type {primitive_type} not supported: {val!s}")


@from_json.register(BooleanType)
def _(primitive_type: BooleanType, val: Any) -> bool:
    """JSON bool automatically converts into a Python bool."""
    if not isinstance(val, bool):
        raise ValueError(f"Cannot deserialize value, value is not a valid {primitive_type}: {val!r}")
    return val


@from_json.register(IntegerType)
@from_json.register(LongType)
def _(primitive_type: IntegerType | LongType, val: Any) -> int:
    """JSON int automatically converts to a Python int."""
    # bool is a subclass of int
    if isinstance(val, bool) or not isinstance(val, int) or not primitive_type.min <= val <= primitive_type.max:
        raise ValueError(f"Cannot deserialize value, value is not a valid {primitive_type}: {val!r}")
    return val


@from_json.register(DateType)
def _(primitive_type: DateType, val: Any) -> date:
    """JSON date is string encoded."""
    if isinstance(val, str):
        return days_to_date(date_str_to_days(val))
    if isinstance(val, int) and not isinstance(val, bool):
        return days_to_date(val)
    if isinstance(val, date) and not isinstance(val, datetime):
        return val
    raise ValueError(f"Cannot deserialize value, value is not a valid {primitive_type}: {val!r}")


@from_json.register(TimeType)
def _(primitive_type: TimeType, val: Any) -> time:
    """JSON ISO8601 string into Python time."""
    if isinstance(val, str):
        return micros_to_time(time_str_to_micros(val))
    if isinstance(val, int) and not isinstance(val, bool):
        return micros_to_time(val)
    if isinstance(val, time):
        return val
    raise ValueError(f"Cannot deserialize value, value is not a valid {primitive_type}: {val!r}")


@from_json.register(TimestampType)
def _(primitive_type: TimestampType, val: Any) -> datetime:
    """JSON ISO8601 string into Python datetime."""
    if isinstance(val, str):
        return micros_to_timestamp(timestamp_to_micros(val))
    if isinstance(val, int) and not isinstance(val, bool):
        return micros_to_timestamp(val)
    if isinstance(val, datetime):
        return val
    raise ValueError(f"Cannot deserialize value, value is not a valid {primitive_type}: {val!r}")


@from_json.register(TimestamptzType)
def _(primitive_type: TimestamptzType, val: Any) -> datetime:
    """JSON ISO8601 string into Python datetime."""
    if isinstance(val, str):
        micros = timestamptz_to_micros(val)
        if not is_utc_timestamptz(val):
            raise ValueError(f"Cannot parse default as a {primitive_type} value: {val}, offset must be +00:00")
        return micros_to_timestamptz(micros)
    if isinstance(val, int) and not isinstance(val, bool):
        return micros_to_timestamptz(val)
    if isinstance(val, datetime):
        return val
    raise ValueError(f"Cannot deserialize value, value is not a valid {primitive_type}: {val!r}")


@from_json.register(TimestampNanoType)
def _(primitive_type: TimestampNanoType, val: Any) -> int:
    """JSON ISO8601 string into nanoseconds since epoch.

    Python datetime cannot hold nanoseconds, so the value stays an int.
    """
    if isinstance(val, str):
        return timestamp_to_nanos(val)
    if isinstance(val, datetime):
        return datetime_to_nanos(val)
    if isinstance(val, int) and not isinstance(val, bool):
        return val
    raise ValueError(f"Cannot deserialize value, value is not a valid {primitive_type}: {val!r}")


@from_json.register(TimestamptzNanoType)
def _(primitive_type: TimestamptzNanoType, val: Any) -> int:
    """JSON ISO8601 string into nanoseconds since epoch.

    Python datetime cannot hold nanoseconds, so the value stays an int.
    """
    if isinstance(val, str):
        nanos = timestamptz_to_nanos(val)
        if not is_utc_timestamptz(val):
            raise ValueError(f"Cannot parse default as a {TimestamptzNanoType()} value: {val}, offset must be +00:00")
        return nanos
    if isinstance(val, datetime):
        return datetime_to_nanos(val)
    if isinstance(val, int) and not isinstance(val, bool):
        return val
    raise ValueError(f"Cannot deserialize value, value is not a valid {primitive_type}: {val!r}")


@from_json.register(FloatType)
def _(primitive_type: FloatType, val: Any) -> float:
    """JSON float deserializes into a Python float, rounded to float32."""
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        raise ValueError(f"Cannot deserialize value, value is not a valid {primitive_type}: {val!r}")
    try:
        fval = float(val)
        if not math.isfinite(fval):
            raise ValueError(f"Cannot deserialize value, value is not a valid {primitive_type}: {val!r}")
        return _FLOAT_STRUCT.unpack(_FLOAT_STRUCT.pack(fval))[0]
    except OverflowError as e:
        raise ValueError(f"Cannot deserialize value, value is not a valid {primitive_type}: {val!r}") from e


@from_json.register(DoubleType)
def _(primitive_type: DoubleType, val: Any) -> float:
    """JSON float deserializes into a Python float."""
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        raise ValueError(f"Cannot deserialize value, value is not a valid {primitive_type}: {val!r}")
    try:
        val = float(val)
    except OverflowError as e:
        raise ValueError(f"Cannot deserialize value, value is not a valid {primitive_type}: {val!r}") from e
    if not math.isfinite(val):
        raise ValueError(f"Cannot deserialize value, value is not a valid {primitive_type}: {val!r}")
    return val


@from_json.register(StringType)
def _(primitive_type: StringType, val: Any) -> str:
    """JSON string serializes into a Python string."""
    if not isinstance(val, str):
        raise ValueError(f"Cannot deserialize value, value is not a valid {primitive_type}: {val!r}")
    return val


@from_json.register(FixedType)
def _(t: FixedType, val: Any) -> bytes:
    """JSON hexadecimal encoded string into bytes."""
    if isinstance(val, str):
        val = codecs.decode(val.encode(UTF8), "hex")
    elif not isinstance(val, bytes):
        raise ValueError(f"Cannot deserialize value, value is not a valid {t}: {val!r}")

    if len(t) != len(val):
        raise ValueError(f"FixedType has length {len(t)}, which is different from the value: {len(val)}")

    return val


@from_json.register(BinaryType)
def _(primitive_type: BinaryType, val: Any) -> bytes:
    """JSON hexadecimal encoded string into bytes."""
    if isinstance(val, bytes):
        return val
    if isinstance(val, str):
        return codecs.decode(val.encode(UTF8), "hex")
    raise ValueError(f"Cannot deserialize value, value is not a valid {primitive_type}: {val!r}")


@from_json.register(DecimalType)
def _(primitive_type: DecimalType, val: Any) -> Decimal:
    """Convert JSON string into a Python Decimal."""
    if isinstance(val, Decimal):
        decimal_val = val
    elif isinstance(val, str):
        try:
            decimal_val = Decimal(val)
        except InvalidOperation as e:
            raise ValueError(f"Cannot deserialize value, value is not a valid {primitive_type}: {val!r}") from e
    else:
        raise ValueError(f"Cannot deserialize value, value is not a valid {primitive_type}: {val!r}")
    # A Decimal carries the negated scale as its exponent, which is a string for NaN and Infinity
    exponent = decimal_val.as_tuple().exponent
    if not isinstance(exponent, int) or -exponent != primitive_type.scale:
        raise ValueError(f"Cannot deserialize value, scale of value does not match type {primitive_type}: {val}")
    return decimal_val


@from_json.register(UUIDType)
def _(primitive_type: UUIDType, val: Any) -> uuid.UUID:
    """Convert JSON string into Python UUID."""
    if isinstance(val, uuid.UUID):
        return val
    if isinstance(val, str):
        return uuid.UUID(val)
    if isinstance(val, bytes):
        return uuid.UUID(bytes=val)
    raise ValueError(f"Cannot deserialize value, value is not a valid {primitive_type}: {val!r}")


@from_json.register(GeometryType)
def _(_: GeometryType, val: str | bytes) -> bytes:
    """Convert JSON WKT string into WKB bytes per Iceberg spec.

    Note: This requires WKT to WKB conversion which is not yet implemented.
    The Iceberg spec requires geometry values to be represented as WKT strings
    in JSON, but PyIceberg stores geometry as WKB bytes at runtime.

    Raises:
        NotImplementedError: WKT to WKB conversion is not yet supported.
    """
    if isinstance(val, bytes):
        # Already WKB bytes, return as-is
        return val
    raise NotImplementedError(
        "Geometry JSON deserialization requires WKT to WKB conversion, which is not yet implemented. "
        "See https://iceberg.apache.org/spec/#json-single-value-serialization for spec details."
    )


@from_json.register(GeographyType)
def _(_: GeographyType, val: str | bytes) -> bytes:
    """Convert JSON WKT string into WKB bytes per Iceberg spec.

    Note: This requires WKT to WKB conversion which is not yet implemented.
    The Iceberg spec requires geography values to be represented as WKT strings
    in JSON, but PyIceberg stores geography as WKB bytes at runtime.

    Raises:
        NotImplementedError: WKT to WKB conversion is not yet supported.
    """
    if isinstance(val, bytes):
        # Already WKB bytes, return as-is
        return val
    raise NotImplementedError(
        "Geography JSON deserialization requires WKT to WKB conversion, which is not yet implemented. "
        "See https://iceberg.apache.org/spec/#json-single-value-serialization for spec details."
    )
