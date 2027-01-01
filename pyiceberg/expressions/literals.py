#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
from __future__ import annotations

import base64
import struct
from abc import ABC, abstractmethod
from datetime import date, datetime, time
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation, getcontext, localcontext
from functools import singledispatchmethod
from math import isfinite, isinf, isnan
from typing import Any, Generic, cast
from uuid import UUID

from pydantic import Field, SerializationInfo, model_serializer

from pyiceberg.typedef import IcebergRootModel, L
from pyiceberg.types import (
    BinaryType,
    BooleanType,
    DateType,
    DecimalType,
    DoubleType,
    FixedType,
    FloatType,
    IcebergType,
    IntegerType,
    LongType,
    StringType,
    TimestampNanoType,
    TimestampType,
    TimestamptzNanoType,
    TimestamptzType,
    TimeType,
    UUIDType,
)
from pyiceberg.utils.datetime import (
    date_str_to_days,
    date_to_days,
    datetime_to_micros,
    days_to_date,
    micros_to_days,
    micros_to_nanos,
    micros_to_time,
    micros_to_timestamp,
    micros_to_timestamptz,
    nanos_to_days,
    nanos_to_micros,
    time_str_to_micros,
    time_to_micros,
    timestamp_to_micros,
    timestamp_to_nanos,
    timestamptz_to_micros,
    timestamptz_to_nanos,
    to_human_timestamp_ns,
    to_human_timestamptz_ns,
)
from pyiceberg.utils.decimal import decimal_to_unscaled, unscaled_to_decimal
from pyiceberg.utils.singleton import Singleton

UUID_BYTES_LENGTH = 16


def _parse_numeric_string(value: str) -> Decimal:
    number = Decimal(value)
    if not number.is_finite():
        raise ValueError(f"Cannot convert non-finite numeric string: {value}")
    return number


def _check_integral(value: Decimal, type_var: IcebergType) -> None:
    """Reject values with a fractional part instead of rounding them."""
    if value != value.to_integral_value():
        raise ValueError(f"Could not convert {value} into a {type_var}, value has a fractional part")


def _check_nanos_range(nanos: int, source: int | str) -> int:
    """Reject nanoseconds that do not fit in a long, like Math.multiplyExact in Java."""
    if not LongType.min <= nanos <= LongType.max:
        raise ValueError(f"Could not convert {source} into a nanosecond timestamp, value is out of range")
    return nanos


class Literal(IcebergRootModel[L], ABC, Generic[L]):  # ty: ignore[invalid-generic-class]
    """Literal which has a value and can be converted between types."""

    root: L = Field()

    def __init__(self, value: L, value_type: type[L], /, **data: Any) -> None:
        if value is None:
            raise TypeError("Invalid literal value: None")

        super().__init__(value)
        if value is None or not isinstance(value, value_type):
            raise TypeError(f"Invalid literal value: {value!r} (not a {value_type})")
        if isinstance(value, float) and isnan(value):
            raise ValueError("Cannot create expression literal from NaN.")

    @property
    def value(self) -> L:
        return self.root

    @singledispatchmethod
    @abstractmethod
    def to(self, type_var: IcebergType) -> Literal[Any]: ...  # pragma: no cover

    def __repr__(self) -> str:
        """Return the string representation of the Literal class."""
        return f"{type(self).__name__}({self.value!r})"

    def __str__(self) -> str:
        """Return the string representation of the Literal class."""
        return str(self.value)

    def __hash__(self) -> int:
        """Return a hashed representation of the Literal class."""
        return hash(self.value)

    def __eq__(self, other: object) -> bool:
        """Return the equality of two instances of the Literal class."""
        if not isinstance(other, Literal):
            return False
        return self.value == other.value

    def __ne__(self, other: object) -> bool:
        """Return the inequality of two instances of the Literal class."""
        return not self.__eq__(other)

    def __lt__(self, other: Any) -> bool:
        """Return if one instance of the Literal class is less than another instance."""
        return self.value < other.value

    def __gt__(self, other: Any) -> bool:
        """Return if one instance of the Literal class is greater than another instance."""
        return self.value > other.value

    def __le__(self, other: Any) -> bool:
        """Return if one instance of the Literal class is less than or equal to another instance."""
        return self.value <= other.value

    def __ge__(self, other: Any) -> bool:
        """Return if one instance of the Literal class is greater than or equal to another instance."""
        return self.value >= other.value


def literal(value: L) -> Literal[L]:
    """
    Construct an Iceberg Literal based on Python primitive data type.

    Args:
        value (Python primitive type): the value to be associated with literal.

    Example:
        from pyiceberg.expressions.literals import literal.
        >>> literal(123)
        LongLiteral(123)
    """
    result: Literal[Any]
    if isinstance(value, float):
        result = DoubleLiteral(value)
    elif isinstance(value, bool):
        result = BooleanLiteral(value)
    elif isinstance(value, int):
        result = LongLiteral(value)
    elif isinstance(value, str):
        result = StringLiteral(value)
    elif isinstance(value, UUID):
        result = UUIDLiteral(value)
    elif isinstance(value, bytes):
        result = BinaryLiteral(value)
    elif isinstance(value, Decimal):
        result = DecimalLiteral(value)
    elif isinstance(value, datetime):
        if value.tzinfo is not None:
            result = TimestamptzLiteral(datetime_to_micros(value))
        else:
            result = TimestampLiteral(datetime_to_micros(value))
    elif isinstance(value, date):
        result = DateLiteral(date_to_days(value))
    elif isinstance(value, time):
        result = TimeLiteral(time_to_micros(value))
    else:
        raise TypeError(f"Invalid literal value: {value!r}")
    return cast(Literal[L], result)


class AboveMax(Literal[L]):
    def __init__(self, value: L, value_type: type[L], /, **data: Any) -> None:
        Literal.__init__(self, value, value_type, **data)

    def __repr__(self) -> str:
        """Return the string representation of the AboveMax class."""
        return f"{self.__class__.__name__}()"

    def __str__(self) -> str:
        """Return the string representation of the AboveMax class."""
        return self.__class__.__name__


class BelowMin(Literal[L]):
    def __init__(self, value: L, value_type: type[L], /, **data: Any) -> None:
        Literal.__init__(self, value, value_type, **data)

    def __repr__(self) -> str:
        """Return the string representation of the BelowMin class."""
        return f"{self.__class__.__name__}()"

    def __str__(self) -> str:
        """Return the string representation of the BelowMin class."""
        return self.__class__.__name__


class FloatAboveMax(AboveMax[float], Singleton):
    def __init__(self) -> None:
        super().__init__(FloatType.max, float)

    @singledispatchmethod
    def to(self, type_var: IcebergType) -> Literal:
        raise TypeError("Cannot change the type of FloatAboveMax")

    @to.register(FloatType)
    def _(self, _: FloatType) -> Literal[float]:
        return self


class FloatBelowMin(BelowMin[float], Singleton):
    def __init__(self) -> None:
        super().__init__(FloatType.min, float)

    @singledispatchmethod
    def to(self, type_var: IcebergType) -> Literal:
        raise TypeError("Cannot change the type of FloatBelowMin")

    @to.register(FloatType)
    def _(self, _: FloatType) -> Literal[float]:
        return self


class IntAboveMax(AboveMax[int], Singleton):
    def __init__(self) -> None:
        super().__init__(IntegerType.max, int)

    @singledispatchmethod
    def to(self, type_var: IcebergType) -> Literal:
        raise TypeError("Cannot change the type of IntAboveMax")

    @to.register(IntegerType)
    def _(self, _: IntegerType) -> Literal[int]:
        return self


class IntBelowMin(BelowMin[int], Singleton):
    def __init__(self) -> None:
        super().__init__(IntegerType.min, int)

    @singledispatchmethod
    def to(self, type_var: IcebergType) -> Literal:
        raise TypeError("Cannot change the type of IntBelowMin")

    @to.register(IntegerType)
    def _(self, _: IntegerType) -> Literal[int]:
        return self


class LongAboveMax(AboveMax[int], Singleton):
    def __init__(self) -> None:
        super().__init__(LongType.max, int)

    @singledispatchmethod
    def to(self, type_var: IcebergType) -> Literal:
        raise TypeError("Cannot change the type of LongAboveMax")

    @to.register(LongType)
    def _(self, _: LongType) -> Literal[int]:
        return self


class LongBelowMin(BelowMin[int], Singleton):
    def __init__(self) -> None:
        super().__init__(LongType.min, int)

    @singledispatchmethod
    def to(self, type_var: IcebergType) -> Literal:
        raise TypeError("Cannot change the type of LongBelowMin")

    @to.register(LongType)
    def _(self, _: LongType) -> Literal[int]:
        return self


class BooleanLiteral(Literal[bool]):
    def __init__(self, value: bool) -> None:
        super().__init__(value, bool)

    @singledispatchmethod
    def to(self, type_var: IcebergType) -> Literal[bool]:
        raise TypeError(f"Cannot convert BooleanLiteral into {type_var}")

    @to.register(BooleanType)
    def _(self, _: BooleanType) -> Literal[bool]:
        return self


class LongLiteral(Literal[int]):
    def __init__(self, value: int) -> None:
        super().__init__(value, int)

    @singledispatchmethod
    def to(self, type_var: IcebergType) -> Literal:
        raise TypeError(f"Cannot convert LongLiteral into {type_var}")

    def increment(self) -> Literal[int]:
        return LongLiteral(self.value + 1)

    def decrement(self) -> Literal[int]:
        return LongLiteral(self.value - 1)

    @to.register(LongType)
    def _(self, _: LongType) -> Literal[int]:
        if LongType.max < self.value:
            return LongAboveMax()
        if LongType.min > self.value:
            return LongBelowMin()
        return self

    @to.register(IntegerType)
    def _(self, _: IntegerType) -> Literal[int]:
        if IntegerType.max < self.value:
            return IntAboveMax()
        if IntegerType.min > self.value:
            return IntBelowMin()
        return self

    @to.register(FloatType)
    def _(self, _: FloatType) -> Literal[float]:
        if FloatType.max < self.value:
            return FloatAboveMax()
        if self.value < FloatType.min:
            return FloatBelowMin()
        return FloatLiteral(float(self.value))

    @to.register(DoubleType)
    def _(self, _: DoubleType) -> Literal[float]:
        return DoubleLiteral(float(self.value))

    @to.register(DateType)
    def _(self, _: DateType) -> Literal[int]:
        if IntegerType.max < self.value:
            return IntAboveMax()
        if IntegerType.min > self.value:
            return IntBelowMin()
        return DateLiteral(self.value)

    @to.register(TimeType)
    def _(self, _: TimeType) -> Literal[int]:
        return TimeLiteral(self.value)

    @to.register(TimestampType)
    def _(self, _: TimestampType) -> Literal[int]:
        return TimestampLiteral(self.value)

    @to.register(TimestamptzType)
    def _(self, _: TimestamptzType) -> Literal[int]:
        return TimestamptzLiteral(self.value)

    @to.register(TimestampNanoType)
    @to.register(TimestamptzNanoType)
    def _(self, type_var: TimestampNanoType | TimestamptzNanoType) -> Literal[int]:
        # Assume micros, to match the timestamp case above
        return TimestampLiteral(self.value).to(type_var)

    @to.register(DecimalType)
    def _(self, type_var: DecimalType) -> Literal[Decimal]:
        unscaled = Decimal(self.value)
        if type_var.scale == 0:
            return DecimalLiteral(unscaled)
        sign, digits, _ = unscaled.as_tuple()
        zeros = (0,) * type_var.scale
        return DecimalLiteral(Decimal((sign, digits + zeros, -type_var.scale)))


class DecimalAboveMax(AboveMax[Decimal], Singleton):
    def __init__(self, max_value: Decimal) -> None:
        super().__init__(max_value, Decimal)

    @singledispatchmethod
    def to(self, type_var: IcebergType) -> Literal:  # type: ignore
        raise TypeError("Cannot change the type of DecimalAboveMax")

    @to.register(DecimalType)
    def _(self, _: DecimalType) -> Literal[Decimal]:
        return self


class DecimalBelowMin(BelowMin[Decimal], Singleton):
    def __init__(self, min_value: Decimal) -> None:
        super().__init__(min_value, Decimal)

    @singledispatchmethod
    def to(self, type_var: IcebergType) -> Literal:  # type: ignore
        raise TypeError("Cannot change the type of DecimalBelowMin")

    @to.register(DecimalType)
    def _(self, _: DecimalType) -> Literal[Decimal]:
        return self


def _float_to_decimal(value: float, type_var: DecimalType) -> Literal[Decimal]:
    """Convert a float to a decimal column, or return the sentinel when the value is outside the column range."""
    if not isfinite(value):
        raise ValueError(f"Could not convert {value} into a {type_var}, value is not finite")
    # Use the shortest repr of the float, like BigDecimal.valueOf in Java, so 2.675 rounds to 2.68
    shortest = Decimal(str(value))
    # Quantize needs a context precision that covers every digit of the result, which can exceed the default 28 digits
    with localcontext(prec=max(getcontext().prec, type_var.precision + 2)):
        step = Decimal((0, (1,), -type_var.scale))
        limit = Decimal(10) ** (type_var.precision - type_var.scale)
        if shortest >= limit:
            return DecimalAboveMax(limit - step)
        if shortest <= -limit:
            return DecimalBelowMin(step - limit)
        rounded = shortest.quantize(step, rounding=ROUND_HALF_UP)
        # Rounding can carry a value just below the limit up to it, as 9999999.996 to 10000000.00
        if rounded >= limit:
            return DecimalAboveMax(limit - step)
        if rounded <= -limit:
            return DecimalBelowMin(step - limit)
        return DecimalLiteral(rounded)


def _serialize_float(value: float, info: SerializationInfo) -> float | str:
    # JSON has no infinity, so write it as a string like Java does
    if info.mode == "json" and isinf(value):
        return "Infinity" if value > 0 else "-Infinity"
    return value


class FloatLiteral(Literal[float]):
    def __init__(self, value: float) -> None:
        if isinstance(value, float):
            # Narrow to float32 like Java, so the value matches float32 bounds and partition values
            value = struct.unpack("<f", struct.pack("<f", value))[0]
        super().__init__(value, float)

    @model_serializer
    def ser_model(self, info: SerializationInfo) -> float | str:
        return _serialize_float(self.root, info)

    def __eq__(self, other: object) -> bool:
        """Return the equality of two instances of the FloatLiteral class."""
        return self.value == other

    def __lt__(self, other: Any) -> bool:
        """Return if one instance of the FloatLiteral class is less than another instance."""
        return self.value < other

    def __gt__(self, other: Any) -> bool:
        """Return if one instance of the FloatLiteral class is greater than another instance."""
        return self.value > other

    def __le__(self, other: Any) -> bool:
        """Return if one instance of the FloatLiteral class is less than or equal to another instance."""
        return self.value <= other

    def __ge__(self, other: Any) -> bool:
        """Return if one instance of the FloatLiteral class is greater than or equal to another instance."""
        return self.value >= other

    def __hash__(self) -> int:
        """Return a hashed representation of the FloatLiteral class."""
        return hash(self.value)

    @singledispatchmethod
    def to(self, type_var: IcebergType) -> Literal:
        raise TypeError(f"Cannot convert FloatLiteral into {type_var}")

    @to.register(FloatType)
    def _(self, _: FloatType) -> Literal[float]:
        return self

    @to.register(DoubleType)
    def _(self, _: DoubleType) -> Literal[float]:
        return DoubleLiteral(self.value)

    @to.register(DecimalType)
    def _(self, type_var: DecimalType) -> Literal[Decimal]:
        return _float_to_decimal(self.value, type_var)


class DoubleLiteral(Literal[float]):
    def __init__(self, value: float) -> None:
        super().__init__(value, float)

    @model_serializer
    def ser_model(self, info: SerializationInfo) -> float | str:
        return _serialize_float(self.root, info)

    @singledispatchmethod
    def to(self, type_var: IcebergType) -> Literal:
        raise TypeError(f"Cannot convert DoubleLiteral into {type_var}")

    @to.register(DoubleType)
    def _(self, _: DoubleType) -> Literal[float]:
        return self

    @to.register(FloatType)
    def _(self, _: FloatType) -> Literal[float]:
        if isinf(self.value):
            return FloatLiteral(self.value)
        if FloatType.max < self.value:
            return FloatAboveMax()
        if FloatType.min > self.value:
            return FloatBelowMin()
        return FloatLiteral(self.value)

    @to.register(DecimalType)
    def _(self, type_var: DecimalType) -> Literal[Decimal]:
        return _float_to_decimal(self.value, type_var)

    @to.register(IntegerType)
    @to.register(LongType)
    def _(self, type_var: IntegerType | LongType) -> Literal[int]:
        if not isfinite(self.value):
            raise ValueError(f"Could not convert {self.value} into a {type_var}, value is not finite")
        if not self.value.is_integer():
            raise ValueError(f"Could not convert {self.value} into a {type_var}, value has a fractional part")
        # The decimal conversion checks the range of the column type
        return DecimalLiteral(Decimal(self.value)).to(type_var)


class DateLiteral(Literal[int]):
    def __init__(self, value: int) -> None:
        super().__init__(value, int)

    @model_serializer
    def ser_model(self) -> date:
        return days_to_date(self.root)

    def increment(self) -> Literal[int]:
        return DateLiteral(self.value + 1)

    def decrement(self) -> Literal[int]:
        return DateLiteral(self.value - 1)

    @singledispatchmethod
    def to(self, type_var: IcebergType) -> Literal:
        raise TypeError(f"Cannot convert DateLiteral into {type_var}")

    @to.register(DateType)
    def _(self, _: DateType) -> Literal[int]:
        return self


class TimeLiteral(Literal[int]):
    def __init__(self, value: int) -> None:
        super().__init__(value, int)

    @model_serializer
    def ser_model(self) -> str:
        return micros_to_time(self.root).isoformat()

    @singledispatchmethod
    def to(self, type_var: IcebergType) -> Literal:
        raise TypeError(f"Cannot convert TimeLiteral into {type_var}")

    @to.register(TimeType)
    def _(self, _: TimeType) -> Literal[int]:
        return self


class TimestampLiteral(Literal[int]):
    def __init__(self, value: int) -> None:
        super().__init__(value, int)

    @model_serializer
    def ser_model(self) -> str:
        return micros_to_timestamp(self.root).isoformat()

    def increment(self) -> Literal[int]:
        return type(self)(self.value + 1)

    def decrement(self) -> Literal[int]:
        return type(self)(self.value - 1)

    @singledispatchmethod
    def to(self, type_var: IcebergType) -> Literal:
        raise TypeError(f"Cannot convert TimestampLiteral into {type_var}")

    @to.register(TimestampType)
    def _(self, _: TimestampType) -> Literal[int]:
        return self

    @to.register(TimestamptzType)
    def _(self, _: TimestamptzType) -> Literal[int]:
        return TimestamptzLiteral(self.value)

    @to.register(TimestampNanoType)
    def _(self, _: TimestampNanoType) -> Literal[int]:
        return TimestampNanoLiteral(_check_nanos_range(micros_to_nanos(self.value), self.value))

    @to.register(TimestamptzNanoType)
    def _(self, _: TimestamptzNanoType) -> Literal[int]:
        return TimestamptzNanoLiteral(_check_nanos_range(micros_to_nanos(self.value), self.value))

    @to.register(DateType)
    def _(self, _: DateType) -> Literal[int]:
        return DateLiteral(micros_to_days(self.value))


class TimestamptzLiteral(TimestampLiteral):
    """Timestamp literal for a timestamptz value, serialized with the +00:00 offset that the spec requires."""

    @model_serializer
    def ser_model(self) -> str:
        return micros_to_timestamptz(self.root).isoformat()

    @singledispatchmethod
    def to(self, type_var: IcebergType) -> Literal:
        raise TypeError(f"Cannot convert TimestamptzLiteral into {type_var}")

    @to.register(TimestampType)
    def _(self, _: TimestampType) -> Literal[int]:
        return TimestampLiteral(self.value)

    @to.register(TimestamptzType)
    def _(self, _: TimestamptzType) -> Literal[int]:
        return self

    @to.register(TimestampNanoType)
    def _(self, _: TimestampNanoType) -> Literal[int]:
        return TimestampNanoLiteral(_check_nanos_range(micros_to_nanos(self.value), self.value))

    @to.register(TimestamptzNanoType)
    def _(self, _: TimestamptzNanoType) -> Literal[int]:
        return TimestamptzNanoLiteral(_check_nanos_range(micros_to_nanos(self.value), self.value))

    @to.register(DateType)
    def _(self, _: DateType) -> Literal[int]:
        return DateLiteral(micros_to_days(self.value))


class TimestampNanoLiteral(Literal[int]):
    def __init__(self, value: int) -> None:
        super().__init__(value, int)

    @model_serializer
    def ser_model(self) -> str:
        return to_human_timestamp_ns(self.root)

    def increment(self) -> Literal[int]:
        return type(self)(self.value + 1)

    def decrement(self) -> Literal[int]:
        return type(self)(self.value - 1)

    @singledispatchmethod
    def to(self, type_var: IcebergType) -> Literal:
        raise TypeError(f"Cannot convert TimestampNanoLiteral into {type_var}")

    @to.register(TimestampNanoType)
    def _(self, _: TimestampNanoType) -> Literal[int]:
        return self

    @to.register(TimestamptzNanoType)
    def _(self, _: TimestamptzNanoType) -> Literal[int]:
        return TimestamptzNanoLiteral(self.value)

    @to.register(TimestampType)
    def _(self, _: TimestampType) -> Literal[int]:
        return TimestampLiteral(nanos_to_micros(self.value))

    @to.register(TimestamptzType)
    def _(self, _: TimestamptzType) -> Literal[int]:
        return TimestamptzLiteral(nanos_to_micros(self.value))

    @to.register(DateType)
    def _(self, _: DateType) -> Literal[int]:
        return DateLiteral(nanos_to_days(self.value))


class TimestamptzNanoLiteral(TimestampNanoLiteral):
    """Nanosecond timestamp literal for a timestamptz_ns value, serialized with the +00:00 offset that the spec requires."""

    @model_serializer
    def ser_model(self) -> str:
        return to_human_timestamptz_ns(self.root)

    @singledispatchmethod
    def to(self, type_var: IcebergType) -> Literal:
        raise TypeError(f"Cannot convert TimestamptzNanoLiteral into {type_var}")

    @to.register(TimestampNanoType)
    def _(self, _: TimestampNanoType) -> Literal[int]:
        return TimestampNanoLiteral(self.value)

    @to.register(TimestamptzNanoType)
    def _(self, _: TimestamptzNanoType) -> Literal[int]:
        return self

    @to.register(TimestampType)
    def _(self, _: TimestampType) -> Literal[int]:
        return TimestampLiteral(nanos_to_micros(self.value))

    @to.register(TimestamptzType)
    def _(self, _: TimestamptzType) -> Literal[int]:
        return TimestamptzLiteral(nanos_to_micros(self.value))

    @to.register(DateType)
    def _(self, _: DateType) -> Literal[int]:
        return DateLiteral(nanos_to_days(self.value))


class DecimalLiteral(Literal[Decimal]):
    def __init__(self, value: Decimal) -> None:
        super().__init__(value, Decimal)

    def increment(self) -> Literal[Decimal]:
        # A Decimal carries the negated scale as its exponent, so a value with a
        # non-negative exponent (1E+2) has a negative scale and abs() would read it wrong
        original_scale = -int(self.value.as_tuple().exponent)
        unscaled = decimal_to_unscaled(self.value)
        return DecimalLiteral(unscaled_to_decimal(unscaled + 1, original_scale))

    def decrement(self) -> Literal[Decimal]:
        original_scale = -int(self.value.as_tuple().exponent)
        unscaled = decimal_to_unscaled(self.value)
        return DecimalLiteral(unscaled_to_decimal(unscaled - 1, original_scale))

    @singledispatchmethod
    def to(self, type_var: IcebergType) -> Literal:
        raise TypeError(f"Cannot convert DecimalLiteral into {type_var}")

    @to.register(DecimalType)
    def _(self, type_var: DecimalType) -> Literal[Decimal]:
        if type_var.scale == -int(self.value.as_tuple().exponent):
            return self
        # Rescale to the column's scale, as 9.5 to 9.50 for decimal(10, 2), since bucket and truncate use the unscaled value
        # Zero has one digit at any exponent; fail fast above Emax, as quantize would first build every digit of 1E+99999999999
        if not self.value.is_zero() and self.value.adjusted() > getcontext().Emax:
            raise ValueError(f"Could not convert {self.value} into a {type_var}")
        digits = 1 if self.value.is_zero() else self.value.adjusted() + type_var.scale + 2
        try:
            with localcontext(prec=max(getcontext().prec, digits)):
                rescaled = self.value.quantize(Decimal((0, (1,), -type_var.scale)))
        except InvalidOperation as exc:
            raise ValueError(f"Could not convert {self.value} into a {type_var}") from exc
        if rescaled != self.value:
            raise ValueError(f"Could not convert {self.value} into a {type_var}, value would be rounded")
        return DecimalLiteral(rescaled)

    @to.register(IntegerType)
    def _(self, type_var: IntegerType) -> Literal[int]:
        _check_integral(self.value, type_var)
        # Compare as Decimal so a large exponent such as 1E+1000000 is not expanded into an int
        if self.value > IntegerType.max:
            return IntAboveMax()
        if self.value < IntegerType.min:
            return IntBelowMin()
        return LongLiteral(int(self.value))

    @to.register(LongType)
    def _(self, type_var: LongType) -> Literal[int]:
        _check_integral(self.value, type_var)
        if self.value > LongType.max:
            return LongAboveMax()
        if self.value < LongType.min:
            return LongBelowMin()
        return LongLiteral(int(self.value))

    @to.register(FloatType)
    def _(self, _: FloatType) -> Literal[float]:
        value_float = float(self.value)
        if value_float > FloatType.max:
            return FloatAboveMax()
        if value_float < FloatType.min:
            return FloatBelowMin()
        return FloatLiteral(value_float)

    @to.register(DoubleType)
    def _(self, _: DoubleLiteral) -> Literal[float]:
        return DoubleLiteral(float(self.value))


def _decode_hex_string(value: str, type_var: IcebergType) -> bytes:
    """Decode the hex string that JSON single-value serialization uses for binary and fixed values."""
    try:
        return base64.b16decode(value, casefold=True)
    except ValueError as e:
        raise TypeError(f"Cannot convert StringLiteral into {type_var}, not a hex string: {value}") from e


class StringLiteral(Literal[str]):
    def __init__(self, value: str) -> None:
        super().__init__(value, str)

    @singledispatchmethod
    def to(self, type_var: IcebergType) -> Literal:
        raise TypeError(f"Cannot convert StringLiteral into {type_var}")

    @to.register(StringType)
    def _(self, _: StringType) -> Literal[str]:
        return self

    @to.register(IntegerType)
    def _(self, type_var: IntegerType) -> Literal[int]:
        try:
            number = _parse_numeric_string(self.value)
            # Check the fractional part before the range check, mirroring
            # DecimalLiteral: a fractional value is not representable at all,
            # so it raises instead of returning AboveMax/BelowMin
            _check_integral(number, type_var)

            if IntegerType.max < number:
                return IntAboveMax()
            if IntegerType.min > number:
                return IntBelowMin()
            return LongLiteral(int(number))
        except (ArithmeticError, OverflowError, ValueError) as e:
            raise ValueError(f"Could not convert {self.value} into a {type_var}") from e

    @to.register(LongType)
    def _(self, type_var: LongType) -> Literal[int]:
        try:
            long_value = _parse_numeric_string(self.value)
            _check_integral(long_value, type_var)
            if LongType.max < long_value:
                return LongAboveMax()
            if LongType.min > long_value:
                return LongBelowMin()
            return LongLiteral(int(long_value))
        except (ArithmeticError, OverflowError, TypeError, ValueError) as e:
            raise ValueError(f"Could not convert {self.value} into a {type_var}") from e

    @to.register(DateType)
    def _(self, type_var: DateType) -> Literal[int]:
        try:
            return DateLiteral(date_str_to_days(self.value))
        except (TypeError, ValueError) as e:
            raise ValueError(f"Could not convert {self.value} into a {type_var}") from e

    @to.register(TimeType)
    def _(self, type_var: TimeType) -> Literal[int]:
        try:
            return TimeLiteral(time_str_to_micros(self.value))
        except (TypeError, ValueError) as e:
            raise ValueError(f"Could not convert {self.value} into a {type_var}") from e

    @to.register(TimestampType)
    def _(self, _: TimestampType) -> Literal[int]:
        return TimestampLiteral(timestamp_to_micros(self.value))

    @to.register(TimestamptzType)
    def _(self, _: TimestamptzType) -> Literal[int]:
        return TimestamptzLiteral(timestamptz_to_micros(self.value))

    @to.register(TimestampNanoType)
    def _(self, _: TimestampNanoType) -> Literal[int]:
        return TimestampNanoLiteral(_check_nanos_range(timestamp_to_nanos(self.value), self.value))

    @to.register(TimestamptzNanoType)
    def _(self, _: TimestamptzNanoType) -> Literal[int]:
        return TimestamptzNanoLiteral(_check_nanos_range(timestamptz_to_nanos(self.value), self.value))

    @to.register(UUIDType)
    def _(self, _: UUIDType) -> Literal[UUID]:
        return UUIDLiteral(UUID(self.value))

    @to.register(FixedType)
    def _(self, type_var: FixedType) -> Literal[bytes]:
        value = _decode_hex_string(self.value, type_var)
        if len(value) == len(type_var):
            return FixedLiteral(value)
        raise ValueError(f"Could not convert {self.value} into a {type_var}, lengths differ {len(value)} <> {len(type_var)}")

    @to.register(BinaryType)
    def _(self, type_var: BinaryType) -> Literal[bytes]:
        return BinaryLiteral(_decode_hex_string(self.value, type_var))

    @to.register(DecimalType)
    def _(self, type_var: DecimalType) -> Literal[Decimal]:
        return DecimalLiteral(Decimal(self.value)).to(type_var)

    @to.register(BooleanType)
    def _(self, type_var: BooleanType) -> Literal[bool]:
        value_upper = self.value.upper()
        if value_upper in ["TRUE", "FALSE"]:
            return BooleanLiteral(value_upper == "TRUE")
        raise ValueError(f"Could not convert {self.value} into a {type_var}")

    @to.register(FloatType)
    def _(self, type_var: FloatType) -> Literal[float]:
        try:
            number = float(self.value)
            # An explicit infinity is a float value, unlike a number too large for a float such as 1e400
            if isinf(number) and self.value.strip().lstrip("+-").lower() in ("inf", "infinity"):
                return FloatLiteral(number)
            if FloatType.max < number:
                return FloatAboveMax()
            if FloatType.min > number:
                return FloatBelowMin()
            return FloatLiteral(number)
        except ValueError as e:
            raise ValueError(f"Could not convert {self.value} into a {type_var}") from e

    @to.register(DoubleType)
    def _(self, type_var: DoubleType) -> Literal[float]:
        try:
            number = float(self.value)
            return DoubleLiteral(number)
        except ValueError as e:
            raise ValueError(f"Could not convert {self.value} into a {type_var}") from e

    def __repr__(self) -> str:
        """Return the string representation of the StringLiteral class."""
        return f"literal({self.value!r})"


class UUIDLiteral(Literal[UUID]):
    def __init__(self, value: UUID) -> None:
        super().__init__(value, UUID)

    @model_serializer
    def ser_model(self) -> UUID:
        return self.root

    @singledispatchmethod
    def to(self, type_var: IcebergType) -> Literal:
        raise TypeError(f"Cannot convert UUIDLiteral into {type_var}")

    @to.register(UUIDType)
    def _(self, _: UUIDType) -> Literal[UUID]:
        return self

    @to.register(FixedType)
    def _(self, type_var: FixedType) -> Literal[bytes]:
        if len(type_var) == UUID_BYTES_LENGTH:
            return FixedLiteral(self.value.bytes)
        raise TypeError(f"Cannot convert UUIDLiteral into {type_var}, different length: {len(type_var)} <> {UUID_BYTES_LENGTH}")

    @to.register(BinaryType)
    def _(self, _: BinaryType) -> Literal[bytes]:
        return BinaryLiteral(self.value.bytes)


class FixedLiteral(Literal[bytes]):
    def __init__(self, value: bytes) -> None:
        super().__init__(value, bytes)

    @model_serializer
    def ser_model(self) -> str:
        return self.root.hex()

    @singledispatchmethod
    def to(self, type_var: IcebergType) -> Literal:
        raise TypeError(f"Cannot convert FixedLiteral into {type_var}")

    @to.register(FixedType)
    def _(self, type_var: FixedType) -> Literal[bytes]:
        if len(self.value) == len(type_var):
            return self
        raise ValueError(
            f"Could not convert {self.value!r} into a {type_var}, lengths differ {len(self.value)} <> {len(type_var)}"
        )

    @to.register(BinaryType)
    def _(self, _: BinaryType) -> Literal[bytes]:
        return BinaryLiteral(self.value)

    @to.register(UUIDType)
    def _(self, type_var: UUIDType) -> Literal[UUID]:
        if len(self.value) == UUID_BYTES_LENGTH:
            return UUIDLiteral(UUID(bytes=self.value))
        raise TypeError(
            f"Could not convert {self.value!r} into a {type_var}, lengths differ {len(self.value)} <> {UUID_BYTES_LENGTH}"
        )


class BinaryLiteral(Literal[bytes]):
    def __init__(self, value: bytes) -> None:
        super().__init__(value, bytes)

    @model_serializer
    def ser_model(self) -> str:
        return self.root.hex()

    @singledispatchmethod
    def to(self, type_var: IcebergType) -> Literal:
        raise TypeError(f"Cannot convert BinaryLiteral into {type_var}")

    @to.register(BinaryType)
    def _(self, _: BinaryType) -> Literal[bytes]:
        return self

    @to.register(FixedType)
    def _(self, type_var: FixedType) -> Literal[bytes]:
        if len(type_var) == len(self.value):
            return FixedLiteral(self.value)
        raise TypeError(f"Cannot convert BinaryLiteral into {type_var}, different length: {len(type_var)} <> {len(self.value)}")

    @to.register(UUIDType)
    def _(self, type_var: UUIDType) -> Literal[UUID]:
        if len(self.value) == UUID_BYTES_LENGTH:
            return UUIDLiteral(UUID(bytes=self.value))
        raise TypeError(
            f"Cannot convert BinaryLiteral into {type_var}, different length: {UUID_BYTES_LENGTH} <> {len(self.value)}"
        )
