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

import datetime
import math
import uuid
from decimal import Decimal
from typing import (
    Any,
    assert_type,
)

import pytest
from pydantic import ValidationError

from pyiceberg.expressions.literals import (
    BinaryLiteral,
    BooleanLiteral,
    DateLiteral,
    DecimalLiteral,
    DoubleLiteral,
    FixedLiteral,
    FloatAboveMax,
    FloatBelowMin,
    FloatLiteral,
    IntAboveMax,
    IntBelowMin,
    Literal,
    LongAboveMax,
    LongBelowMin,
    LongLiteral,
    StringLiteral,
    TimeLiteral,
    TimestampLiteral,
    TimestampNanoLiteral,
    TimestamptzLiteral,
    TimestamptzNanoLiteral,
    literal,
)
from pyiceberg.types import (
    BinaryType,
    BooleanType,
    DateType,
    DecimalType,
    DoubleType,
    FixedType,
    FloatType,
    IntegerType,
    LongType,
    PrimitiveType,
    StringType,
    TimestampNanoType,
    TimestampType,
    TimestamptzNanoType,
    TimestamptzType,
    TimeType,
    UUIDType,
)


def test_literal_from_none_error() -> None:
    with pytest.raises(TypeError) as e:
        literal(None)  # type: ignore
    assert "Invalid literal value: None" in str(e.value)


def test_literal_from_nan_error() -> None:
    with pytest.raises(ValueError) as e:
        literal(float("nan"))
    assert "Cannot create expression literal from NaN." in str(e.value)


@pytest.mark.parametrize(
    "literal_class",
    [
        BooleanLiteral,
        LongLiteral,
        FloatLiteral,
        DoubleLiteral,
        DateLiteral,
        TimeLiteral,
        TimestampLiteral,
        DecimalLiteral,
        StringLiteral,
        FixedLiteral,
        BinaryLiteral,
    ],
)
def test_literal_classes_with_none_type_error(literal_class: type[PrimitiveType]) -> None:
    with pytest.raises(TypeError) as e:
        literal_class(None)
    assert "Invalid literal value: None" in str(e.value)


@pytest.mark.parametrize("literal_class", [FloatLiteral, DoubleLiteral])
def test_literal_classes_with_nan_value_error(literal_class: type[PrimitiveType]) -> None:
    with pytest.raises(ValueError) as e:
        literal_class(float("nan"))
    assert "Cannot create expression literal from NaN." in str(e.value)


# Numeric


def test_numeric_literal_comparison() -> None:
    small_lit = literal(10).to(IntegerType())
    big_lit = literal(1000).to(IntegerType())
    assert small_lit != big_lit
    assert small_lit == literal(10)
    assert small_lit < big_lit
    assert small_lit <= big_lit
    assert big_lit > small_lit
    assert big_lit >= small_lit


def test_integer_to_long_conversion() -> None:
    lit = literal(34).to(IntegerType())
    long_lit = lit.to(LongType())

    assert lit.value == long_lit.value


def test_integer_to_float_conversion() -> None:
    lit = literal(34).to(IntegerType())
    float_lit = lit.to(FloatType())

    assert lit.value == float_lit.value


def test_integer_to_double_conversion() -> None:
    lit = literal(34).to(IntegerType())
    dbl_lit = lit.to(DoubleType())

    assert lit.value == dbl_lit.value


@pytest.mark.parametrize(
    "decimal_type, decimal_value", [(DecimalType(9, 0), "34"), (DecimalType(9, 2), "34.00"), (DecimalType(9, 4), "34.0000")]
)
def test_integer_to_decimal_conversion(decimal_type: DecimalType, decimal_value: str) -> None:
    lit = literal(34).to(IntegerType())

    assert lit.to(decimal_type).value.as_tuple() == Decimal(decimal_value).as_tuple()


def test_integer_to_date_conversion() -> None:
    one_day = "2022-03-28"
    date_delta = (datetime.date.fromisoformat(one_day) - datetime.date.fromisoformat("1970-01-01")).days
    date_lit = literal(date_delta).to(DateType())

    assert isinstance(date_lit, DateLiteral)
    assert date_lit.value == date_delta


def test_long_to_date_outside_bound() -> None:
    big_lit = literal(IntegerType.max + 1).to(LongType())
    above_max_lit = big_lit.to(DateType())
    assert above_max_lit == IntAboveMax()

    small_lit = literal(IntegerType.min - 1).to(LongType())
    below_min_lit = small_lit.to(DateType())
    assert below_min_lit == IntBelowMin()


def test_long_to_integer_within_bound() -> None:
    lit = literal(34).to(LongType())
    int_lit = lit.to(IntegerType())

    assert lit.value == int_lit.value


def test_long_to_integer_outside_bound() -> None:
    big_lit = literal(IntegerType.max + 1).to(LongType())
    above_max_lit = big_lit.to(IntegerType())
    assert above_max_lit == IntAboveMax()

    small_lit = literal(IntegerType.min - 1).to(LongType())
    below_min_lit = small_lit.to(IntegerType())
    assert below_min_lit == IntBelowMin()


def test_long_to_float_conversion() -> None:
    lit = literal(34).to(LongType())
    float_lit = lit.to(FloatType())

    assert lit.value == float_lit.value


def test_long_to_float_outside_bound() -> None:
    big_lit = literal(10**39)
    above_max_lit = big_lit.to(FloatType())
    assert above_max_lit == FloatAboveMax()

    small_lit = literal(-(10**39))
    below_min_lit = small_lit.to(FloatType())
    assert below_min_lit == FloatBelowMin()


def test_double_to_float_infinity() -> None:
    assert literal(math.inf).to(FloatType()) == FloatLiteral(math.inf)
    assert literal(-math.inf).to(FloatType()) == FloatLiteral(-math.inf)


@pytest.mark.parametrize("value", ["Infinity", "-Infinity", "inf", "-inf"])
def test_infinity_string_to_float(value: str) -> None:
    assert literal(value).to(FloatType()) == FloatLiteral(float(value))


def test_out_of_range_numeric_string_to_float() -> None:
    assert literal("1e400").to(FloatType()) == FloatAboveMax()
    assert literal("-1e400").to(FloatType()) == FloatBelowMin()
    # Exponents beyond what Decimal can parse are out of range too
    assert literal("1e1000000000000000000").to(FloatType()) == FloatAboveMax()
    assert literal("-1e1000000000000000000").to(FloatType()) == FloatBelowMin()


@pytest.mark.parametrize("literal_type", [FloatLiteral, DoubleLiteral])
def test_infinite_literal_serialization(literal_type: type[FloatLiteral] | type[DoubleLiteral]) -> None:
    assert literal_type(math.inf).model_dump_json() == '"Infinity"'
    assert literal_type(-math.inf).model_dump_json() == '"-Infinity"'
    assert literal_type(math.inf).model_dump() == math.inf


def test_long_to_double_conversion() -> None:
    lit = literal(34).to(LongType())
    dbl_lit = lit.to(DoubleType())

    assert lit.value == dbl_lit.value


def test_long_to_time() -> None:
    long_lit = literal(51661919000).to(LongType())
    time_lit = long_lit.to(TimeType())

    assert isinstance(time_lit, TimeLiteral)
    assert time_lit.value == long_lit.value


def test_long_to_timestamp() -> None:
    long_lit = literal(1647305201).to(LongType())
    timestamp_lit = long_lit.to(TimestampType())

    assert timestamp_lit.value == long_lit.value


@pytest.mark.parametrize(
    "decimal_type, decimal_value", [(DecimalType(9, 0), "34"), (DecimalType(9, 2), "34.00"), (DecimalType(9, 4), "34.0000")]
)
def test_long_to_decimal_conversion(decimal_type: DecimalType, decimal_value: str) -> None:
    lit = literal(34).to(LongType())

    assert lit.to(decimal_type).value.as_tuple() == Decimal(decimal_value).as_tuple()


def test_float_to_double() -> None:
    lit = literal(34.56).to(FloatType())
    dbl_lit = lit.to(DoubleType())

    assert lit.value == dbl_lit.value


@pytest.mark.parametrize(
    "decimal_type, decimal_value", [(DecimalType(9, 1), "34.6"), (DecimalType(9, 2), "34.56"), (DecimalType(9, 4), "34.5600")]
)
def test_float_to_decimal_conversion(decimal_type: DecimalType, decimal_value: str) -> None:
    lit = literal(34.56).to(FloatType())

    assert lit.to(decimal_type).value.as_tuple() == Decimal(decimal_value).as_tuple()


def test_double_to_float_within_bound() -> None:
    lit = literal(34.56).to(DoubleType())
    float_lit = lit.to(FloatType())

    assert float_lit.value == 34.560001373291016


def test_double_to_float_outside_bound() -> None:
    big_lit = literal(FloatType.max + 1.0e37).to(DoubleType())
    above_max_lit = big_lit.to(FloatType())
    assert above_max_lit == FloatAboveMax()

    small_lit = literal(FloatType.min - 1.0e37).to(DoubleType())
    below_min_lit = small_lit.to(FloatType())
    assert below_min_lit == FloatBelowMin()


@pytest.mark.parametrize(
    "decimal_type, decimal_value", [(DecimalType(9, 1), "34.6"), (DecimalType(9, 2), "34.56"), (DecimalType(9, 4), "34.5600")]
)
def test_double_to_decimal_conversion(decimal_type: DecimalType, decimal_value: str) -> None:
    lit = literal(34.56).to(DoubleType())

    assert lit.to(decimal_type).value.as_tuple() == Decimal(decimal_value).as_tuple()


@pytest.mark.parametrize(
    "literal_class, value, decimal_value",
    [
        (DoubleLiteral, 2.675, "2.68"),
        (DoubleLiteral, 1.005, "1.01"),
        (DoubleLiteral, -2.675, "-2.68"),
        (DoubleLiteral, 0.125, "0.13"),
        (DoubleLiteral, 2.674, "2.67"),
        # FloatLiteral narrows to float32 first (2.675f is 2.674999952...), like Java's BigDecimal.valueOf(Float)
        (FloatLiteral, 2.675, "2.67"),
        (FloatLiteral, 1.005, "1.00"),
        (FloatLiteral, -2.675, "-2.67"),
        (FloatLiteral, 0.125, "0.13"),
        (FloatLiteral, 2.674, "2.67"),
    ],
)
def test_float_and_double_to_decimal_round_half_up_on_shortest_repr(
    literal_class: type[FloatLiteral] | type[DoubleLiteral], value: float, decimal_value: str
) -> None:
    lit = literal_class(value)

    assert lit.to(DecimalType(10, 2)).value.as_tuple() == Decimal(decimal_value).as_tuple()


def test_float_to_decimal_conversion_with_infinity() -> None:
    lit = FloatLiteral(float("inf"))

    with pytest.raises(ValueError) as e:
        _ = lit.to(DecimalType(9, 2))
    assert "Could not convert inf into a decimal(9, 2), value is not finite" in str(e.value)


def test_double_to_decimal_conversion_with_infinity() -> None:
    lit = DoubleLiteral(float("inf"))

    with pytest.raises(ValueError) as e:
        _ = lit.to(DecimalType(9, 2))
    assert "Could not convert inf into a decimal(9, 2), value is not finite" in str(e.value)


def test_float_to_decimal_conversion_beyond_default_context_precision() -> None:
    # The default decimal context keeps 28 digits, fewer than a decimal(38, s) value can have
    for value, decimal_type, expected in [
        (2.0**87, DecimalType(38, 2), "154742504910672530000000000.00"),
        (0.5, DecimalType(38, 30), "0.500000000000000000000000000000"),
    ]:
        for lit in (FloatLiteral(value), DoubleLiteral(value)):
            assert lit.to(decimal_type).value.as_tuple() == Decimal(expected).as_tuple(), (lit, decimal_type)


def test_decimal_to_decimal_conversion() -> None:
    lit = literal(Decimal("34.11").quantize(Decimal(".01")))

    assert lit.value.as_tuple() == lit.to(DecimalType(9, 2)).value.as_tuple()
    assert lit.value.as_tuple() == lit.to(DecimalType(11, 2)).value.as_tuple()
    with pytest.raises(ValueError) as e:
        _ = lit.to(DecimalType(9, 0))
    assert "Could not convert 34.11 into a decimal(9, 0)" in str(e.value)
    with pytest.raises(ValueError) as e:
        _ = lit.to(DecimalType(9, 1))
    assert "Could not convert 34.11 into a decimal(9, 1)" in str(e.value)
    # A larger scale keeps the value, so the literal is rescaled to the column's scale
    assert lit.to(DecimalType(9, 3)).value.as_tuple() == Decimal("34.110").as_tuple()
    assert lit.to(DecimalType(9, 4)).value.as_tuple() == Decimal("34.1100").as_tuple()
    # A negative scale binds with the column's unscaled value, 1E+2 as 100.00 and not as 0.01
    assert literal(Decimal("1E+2")).to(DecimalType(9, 2)).value.as_tuple() == Decimal("100.00").as_tuple()


def test_decimal_and_string_to_decimal_with_another_scale() -> None:
    for value, decimal_type, expected in [
        ("9.5", DecimalType(10, 2), "9.50"),
        ("-0.5", DecimalType(10, 2), "-0.50"),
        # Trailing zeros past the column's scale
        ("9.500", DecimalType(10, 2), "9.50"),
        ("18.00", DecimalType(10, 0), "18"),
        # Negative scales
        ("1E+2", DecimalType(10, 2), "100.00"),
        ("1.2E+3", DecimalType(10, 0), "1200"),
        # More digits than the column holds, which binds like 1000.00 does
        ("1000.0", DecimalType(5, 2), "1000.00"),
        # The default decimal context keeps 28 digits, fewer than a decimal(38, s) value can have
        ("1234567890123456789012345678.5", DecimalType(38, 10), "1234567890123456789012345678.5000000000"),
        ("0.5", DecimalType(38, 37), "0.5000000000000000000000000000000000000"),
    ]:
        for lit in (literal(Decimal(value)), literal(value)):
            converted = lit.to(decimal_type)
            assert type(converted) is DecimalLiteral, (lit, decimal_type)
            assert converted.value.as_tuple() == Decimal(expected).as_tuple(), (lit, decimal_type)

    # Rounding 9.505 to 9.50 or 9.51 would change which rows match
    for value, decimal_type in [("9.505", DecimalType(10, 2)), ("18.15", DecimalType(10, 0)), ("1E-30", DecimalType(38, 2))]:
        for lit in (literal(Decimal(value)), literal(value)):
            with pytest.raises(ValueError, match="value would be rounded"):
                lit.to(decimal_type)

    # A value with more digits than a decimal can hold raises ValueError, as other failed conversions do
    for value in ("1E+1000000", "1E+99999999999", "1E+999999999999999999"):
        for lit in (literal(Decimal(value)), literal(value)):
            with pytest.raises(ValueError, match=r"Could not convert 1E[+]\d+ into a decimal[(]10, 2[)]"):
                lit.to(DecimalType(10, 2))

    # Zero has a single digit at any exponent
    for lit in (literal(Decimal("0E+999999999999999999")), literal("0E+999999999999999999")):
        assert lit.to(DecimalType(10, 2)).value.as_tuple() == Decimal("0.00").as_tuple()


def test_timestamp_to_date() -> None:
    epoch_lit = TimestampLiteral(int(datetime.datetime.fromisoformat("1970-01-01T00:00:00.000000+00:00").timestamp() * 1_000_000))
    date_lit = epoch_lit.to(DateType())

    assert date_lit.value == 0


def test_string_literal() -> None:
    sqrt2 = literal("1.414").to(StringType())
    pi = literal("3.141").to(StringType())
    pi_string_lit = StringLiteral("3.141")
    pi_double_lit = literal(3.141).to(DoubleType())

    assert literal("3").to(IntegerType()) == literal(3)
    assert literal("3").to(LongType()) == literal(3)
    assert sqrt2 != pi
    assert pi != pi_double_lit
    assert pi == pi_string_lit
    assert pi == pi
    assert sqrt2 < pi
    assert sqrt2 <= pi
    assert pi > sqrt2
    assert pi >= sqrt2
    assert str(pi) == "3.141"


def test_string_to_string_literal() -> None:
    assert literal("abc") == literal("abc").to(StringType())


def test_string_to_date_literal() -> None:
    one_day = "2017-08-18"
    date_lit = literal(one_day).to(DateType())

    date_delta = (datetime.date.fromisoformat(one_day) - datetime.date.fromisoformat("1970-01-01")).days
    assert date_delta == date_lit.value


def test_string_to_time_literal() -> None:
    time_str = literal("14:21:01.919")
    time_lit = time_str.to(TimeType())

    avro_val = 51661919000

    assert isinstance(time_lit, TimeLiteral)
    assert avro_val == time_lit.value


def test_string_to_timestamp_literal() -> None:
    timestamp_str = literal("2017-08-18T14:21:01.919234+00:00")
    timestamp = timestamp_str.to(TimestamptzType())

    avro_val = 1503066061919234
    assert avro_val == timestamp.value

    timestamp_str = literal("2017-08-18T14:21:01.919234")
    timestamp = timestamp_str.to(TimestampType())
    assert avro_val == timestamp.value

    timestamp_str = literal("2017-08-18T14:21:01.919234-07:00")
    timestamp = timestamp_str.to(TimestamptzType())
    avro_val = 1503091261919234
    assert avro_val == timestamp.value

    # Seconds are optional, as in Java's ISO_LOCAL_DATE_TIME
    timestamp_str = literal("2017-08-18T14:21")
    timestamp = timestamp_str.to(TimestampType())
    assert timestamp.value == 1503066060000000

    timestamp_str = literal("2017-08-18T14:21+00:00")
    timestamp = timestamp_str.to(TimestamptzType())
    assert timestamp.value == 1503066060000000


def test_timestamp_with_zone_without_zone_in_literal() -> None:
    timestamp_str = literal("2017-08-18T14:21:01.919234")
    with pytest.raises(ValueError) as e:
        _ = timestamp_str.to(timestamp_str.to(TimestamptzType()))
    assert "Missing zone offset: 2017-08-18T14:21:01.919234 (must be ISO-8601)" in str(e.value)


def test_timestamp_literal_json_fractional_seconds() -> None:
    for micros, expected in [
        (1_500_000, "1970-01-01T00:00:01.5"),
        (-1_000, "1969-12-31T23:59:59.999"),
        (1, "1970-01-01T00:00:00.000001"),
    ]:
        assert TimestampLiteral(micros).model_dump_json() == f'"{expected}"'
        assert TimestamptzLiteral(micros).model_dump_json() == f'"{expected}+00:00"'


def test_timestamptz_literal() -> None:
    micros = 1503066061919234
    utc = datetime.datetime(2017, 8, 18, 14, 21, 1, 919234, tzinfo=datetime.UTC)
    for tstz in [
        literal("2017-08-18T14:21:01.919234+00:00").to(TimestamptzType()),
        literal("2017-08-18T07:21:01.919234-07:00").to(TimestamptzType()),
        literal(micros).to(TimestamptzType()),
        TimestampLiteral(micros).to(TimestamptzType()),
        literal(utc),
    ]:
        assert isinstance(tstz, TimestamptzLiteral)
        assert tstz.value == micros
        assert tstz.model_dump_json() == '"2017-08-18T14:21:01.919234+00:00"'

    tstz = TimestamptzLiteral(micros)
    assert tstz.to(TimestamptzType()) is tstz
    assert type(tstz.to(TimestampType())) is TimestampLiteral
    assert tstz.to(TimestampType()).value == micros
    assert tstz.to(DateType()) == literal(datetime.date(2017, 8, 18))
    assert isinstance(tstz.increment(), TimestamptzLiteral)
    assert tstz.increment().value == micros + 1
    assert isinstance(tstz.decrement(), TimestamptzLiteral)
    assert tstz.decrement().value == micros - 1

    assert type(literal(utc.replace(tzinfo=None))) is TimestampLiteral


@pytest.mark.parametrize(
    "lit, literal_class, expected_json",
    [
        (
            literal("2017-08-18T14:21:01.919234567").to(TimestampNanoType()),
            TimestampNanoLiteral,
            '"2017-08-18T14:21:01.919234567"',
        ),
        (
            literal("2017-08-18T07:21:01.919234567-07:00").to(TimestamptzNanoType()),
            TimestamptzNanoLiteral,
            '"2017-08-18T14:21:01.919234567+00:00"',
        ),
    ],
    ids=["timestamp_ns", "timestamptz_ns"],
)
def test_timestamp_nano_literal(lit: Literal[int], literal_class: type[Literal[int]], expected_json: str) -> None:
    nanos = 1503066061919234567
    assert type(lit) is literal_class
    assert lit.value == nanos
    assert lit.model_dump_json() == expected_json

    assert type(lit.to(TimestampNanoType())) is TimestampNanoLiteral
    assert type(lit.to(TimestamptzNanoType())) is TimestamptzNanoLiteral
    assert lit.to(TimestampNanoType()).value == lit.to(TimestamptzNanoType()).value == nanos
    assert type(lit.to(TimestampType())) is TimestampLiteral
    assert type(lit.to(TimestamptzType())) is TimestamptzLiteral
    assert lit.to(TimestampType()).value == lit.to(TimestamptzType()).value == 1503066061919234
    assert lit.to(DateType()) == literal(datetime.date(2017, 8, 18))
    assert type(lit.increment()) is type(lit.decrement()) is literal_class
    assert (lit.decrement().value, lit.increment().value) == (nanos - 1, nanos + 1)


def test_timestamp_nano_literal_before_epoch_rounds_down() -> None:
    assert TimestampNanoLiteral(-1).to(TimestampType()).value == -1
    assert TimestampNanoLiteral(-1).to(DateType()).value == -1


@pytest.mark.parametrize(
    "lit",
    [
        # A long is assumed to be in microseconds, like for timestamp
        literal(1503066061919234),
        TimestampLiteral(1503066061919234),
        TimestamptzLiteral(1503066061919234),
        literal(datetime.datetime(2017, 8, 18, 14, 21, 1, 919234, tzinfo=datetime.UTC)),
    ],
    ids=["long", "timestamp", "timestamptz", "datetime"],
)
@pytest.mark.parametrize(
    "target_type, literal_class",
    [(TimestampNanoType(), TimestampNanoLiteral), (TimestamptzNanoType(), TimestamptzNanoLiteral)],
    ids=["timestamp_ns", "timestamptz_ns"],
)
def test_micros_to_timestamp_nano_literal(
    lit: Literal[int], target_type: PrimitiveType, literal_class: type[Literal[int]]
) -> None:
    converted = lit.to(target_type)
    assert type(converted) is literal_class
    assert converted.value == 1503066061919234000


def test_timestamp_nano_literal_out_of_range() -> None:
    assert literal("2262-04-11T23:47:16.854775807").to(TimestampNanoType()).value == LongType.max
    assert literal("1677-09-21T00:12:43.145224192").to(TimestampNanoType()).value == LongType.min

    for lit in (
        literal("2262-04-11T23:47:16.854775808"),
        literal("1677-09-21T00:12:43.145224191"),
        literal(datetime.datetime(2300, 1, 1)),
        literal(LongType.max),
    ):
        with pytest.raises(ValueError, match="into a nanosecond timestamp, value is out of range"):
            lit.to(TimestampNanoType())
    with pytest.raises(ValueError, match="into a nanosecond timestamp, value is out of range"):
        literal("2300-01-01T00:00:00+00:00").to(TimestamptzNanoType())

    # The limit does not apply to microseconds
    assert literal("2300-01-01T00:00:00").to(TimestampType()).value == 10413792000000000


def test_timestamp_nano_literal_zone_mismatch() -> None:
    with pytest.raises(ValueError, match="Missing zone offset"):
        literal("2017-08-18T14:21:01.919234567").to(TimestamptzNanoType())
    with pytest.raises(ValueError, match="Zone offset provided, but not expected"):
        literal("2017-08-18T14:21:01.919234567+00:00").to(TimestampNanoType())


def test_invalid_timestamp_in_literal() -> None:
    timestamp_str = literal("abc")
    with pytest.raises(ValueError) as e:
        _ = timestamp_str.to(timestamp_str.to(TimestamptzType()))
    assert "Invalid timestamp with zone: abc (must be ISO-8601)" in str(e.value)


def test_timestamp_without_zone_with_zone_in_literal() -> None:
    timestamp_str = literal("2017-08-18T14:21:01.919234+07:00")
    with pytest.raises(ValueError) as e:
        _ = timestamp_str.to(TimestampType())
    assert "Zone offset provided, but not expected: 2017-08-18T14:21:01.919234+07:00" in str(e.value)


def test_invalid_timestamp_with_zone_in_literal() -> None:
    timestamp_str = literal("abc")
    with pytest.raises(ValueError) as e:
        _ = timestamp_str.to(TimestampType())
    assert "Invalid timestamp without zone: abc (must be ISO-8601)" in str(e.value)


def test_string_to_uuid_literal() -> None:
    expected = uuid.uuid4()
    uuid_str = literal(str(expected))
    uuid_lit = uuid_str.to(UUIDType())

    assert expected == uuid_lit.value


def test_string_to_decimal_literal() -> None:
    decimal_str = literal("34.560")
    decimal_lit = decimal_str.to(DecimalType(9, 3))

    assert abs(decimal_lit.value.as_tuple().exponent) == 3
    assert Decimal("34.560").as_tuple() == decimal_lit.value.as_tuple()


def test_string_to_boolean_literal() -> None:
    assert literal("true").to(BooleanType()) == literal(True)
    assert literal("True").to(BooleanType()) == literal(True)
    assert literal("false").to(BooleanType()) == literal(False)
    assert literal("False").to(BooleanType()) == literal(False)
    assert literal("TRUE").to(BooleanType()) == literal(True)
    assert literal("FALSE").to(BooleanType()) == literal(False)


def test_string_to_float_literal() -> None:
    assert literal("3.141").to(FloatType()) == literal(3.141).to(FloatType())


def test_string_to_float_outside_bound() -> None:
    big_lit_str = literal(str(FloatType.max + 1.0e37))
    assert big_lit_str.to(FloatType()) == FloatAboveMax()

    small_lit_str = literal(str(FloatType.min - 1.0e37))
    assert small_lit_str.to(FloatType()) == FloatBelowMin()


def test_string_to_double_literal() -> None:
    assert literal("3.141").to(DoubleType()) == literal(3.141)


@pytest.mark.parametrize(
    "val",
    ["unknown", "off", "on", "0", "1", "y", "yes", "n", "no", "t", "f"],
)
def test_invalid_string_to_boolean_literal(val: Any) -> None:
    invalid_boolean_str = literal(val)
    with pytest.raises(ValueError) as e:
        _ = invalid_boolean_str.to(BooleanType())
    assert f"Could not convert {val} into a boolean" in str(e.value)


# MISC


def test_python_date_conversion() -> None:
    one_day_str = "2022-03-28"

    from_str_lit = literal(one_day_str).to(DateType())

    assert isinstance(from_str_lit, DateLiteral)
    assert from_str_lit.value == 19079


@pytest.mark.parametrize(
    "lit, primitive_type",
    [
        (literal(True), BooleanType()),
        (literal(34), IntegerType()),
        (literal(3400000000), LongType()),
        (literal(34.11), FloatType()),
        (literal(3.5028235e38), DoubleType()),
        (literal(Decimal("34.55").quantize(Decimal("0.01"))), DecimalType(9, 2)),
        (literal("2017-08-18"), DateType()),
        (literal("14:21:01.919"), TimeType()),
        (literal("2017-08-18T14:21:01.919"), TimestampType()),
        (literal("abc"), StringType()),
        (literal(uuid.uuid4()), UUIDType()),
        (literal(bytes([0x01, 0x02, 0x03])), FixedType(3)),
    ],
)
def test_identity_conversions(lit: Literal[Any], primitive_type: PrimitiveType) -> None:
    expected = lit.to(primitive_type)
    assert expected is expected.to(primitive_type)


def test_fixed_literal() -> None:
    fixed_lit012 = literal(bytes([0x00, 0x01, 0x02]))
    fixed_lit013 = literal(bytes([0x00, 0x01, 0x03]))
    assert fixed_lit012 == fixed_lit012
    assert fixed_lit012 != fixed_lit013
    assert fixed_lit012 < fixed_lit013
    assert fixed_lit012 <= fixed_lit013
    assert fixed_lit013 > fixed_lit012
    assert fixed_lit013 >= fixed_lit012


def test_binary_literal() -> None:
    bin_lit012 = literal(bytes([0x00, 0x01, 0x02]))
    bin_lit013 = literal(bytes([0x00, 0x01, 0x03]))
    assert bin_lit012 == bin_lit012
    assert bin_lit012 != bin_lit013
    assert bin_lit012 < bin_lit013
    assert bin_lit012 <= bin_lit013
    assert bin_lit013 > bin_lit012
    assert bin_lit013 >= bin_lit012
    # None related


def test_raise_on_comparison_to_none() -> None:
    bin_lit012 = literal(bytes([0x00, 0x01, 0x02]))
    fixed_lit012 = literal(bytes([0x00, 0x01, 0x02]))

    with pytest.raises(AttributeError):
        _ = bin_lit012 < None

    with pytest.raises(AttributeError):
        _ = bin_lit012 <= None

    with pytest.raises(AttributeError):
        _ = bin_lit012 > None

    with pytest.raises(AttributeError):
        _ = bin_lit012 >= None

    with pytest.raises(AttributeError):
        _ = fixed_lit012 < None

    with pytest.raises(AttributeError):
        _ = fixed_lit012 <= None

    with pytest.raises(AttributeError):
        _ = fixed_lit012 > None

    with pytest.raises(AttributeError):
        _ = fixed_lit012 >= None


def test_binary_to_fixed() -> None:
    lit = literal(bytes([0x00, 0x01, 0x02]))
    fixed_lit = lit.to(FixedType(3))
    assert fixed_lit is not None
    assert lit.value == fixed_lit.value

    with pytest.raises(TypeError) as e:
        _ = lit.to(FixedType(4))
    assert "Cannot convert BinaryLiteral into fixed[4], different length: 4 <> 3" in str(e.value)


def test_binary_to_smaller_fixed_none() -> None:
    lit = literal(bytes([0x00, 0x01, 0x02]))

    with pytest.raises(TypeError) as e:
        _ = lit.to(FixedType(2))
    assert "Cannot convert BinaryLiteral into fixed[2], different length: 2 <> 3" in str(e.value)


def test_binary_to_uuid() -> None:
    test_uuid = uuid.uuid4()
    lit = literal(test_uuid.bytes)
    uuid_lit = lit.to(UUIDType())
    assert uuid_lit is not None
    assert lit.value == test_uuid.bytes
    assert uuid_lit.value == test_uuid


def test_incompatible_binary_to_uuid() -> None:
    lit = literal(bytes([0x00, 0x01, 0x02]))
    with pytest.raises(TypeError) as e:
        _ = lit.to(UUIDType())
        assert "Cannot convert BinaryLiteral into uuid, different length: 16 <> 3" in str(e.value)


def test_fixed_to_binary() -> None:
    lit = literal(bytes([0x00, 0x01, 0x02])).to(FixedType(3))
    binary_lit = lit.to(BinaryType())
    assert binary_lit is not None
    assert lit.value == binary_lit.value


def test_fixed_to_smaller_fixed_none() -> None:
    lit = literal(bytes([0x00, 0x01, 0x02])).to(FixedType(3))
    with pytest.raises(ValueError) as e:
        lit.to(lit.to(FixedType(2)))
    assert "Could not convert b'\\x00\\x01\\x02' into a fixed[2]" in str(e.value)


def test_fixed_to_uuid() -> None:
    test_uuid = uuid.uuid4()
    lit = literal(test_uuid.bytes).to(FixedType(16))
    uuid_lit = lit.to(UUIDType())
    assert uuid_lit is not None
    assert lit.value == test_uuid.bytes
    assert uuid_lit.value == test_uuid


def test_incompatible_fixed_to_uuid() -> None:
    lit = literal(bytes([0x00, 0x01, 0x02])).to(FixedType(3))
    with pytest.raises(TypeError) as e:
        _ = lit.to(UUIDType())
        assert "Cannot convert BinaryLiteral into uuid, different length: 16 <> 3" in str(e.value)


def test_above_max_float() -> None:
    a = FloatAboveMax()
    # singleton
    assert a == FloatAboveMax()
    assert str(a) == "FloatAboveMax"
    assert repr(a) == "FloatAboveMax()"
    assert a.value == FloatType.max
    assert a == eval(repr(a))
    assert a.to(FloatType()) == FloatAboveMax()


def test_below_min_float() -> None:
    b = FloatBelowMin()
    # singleton
    assert b == FloatBelowMin()
    assert str(b) == "FloatBelowMin"
    assert repr(b) == "FloatBelowMin()"
    assert b == eval(repr(b))
    assert b.value == FloatType.min
    assert b.to(FloatType()) == FloatBelowMin()


def test_above_max_int() -> None:
    a = IntAboveMax()
    # singleton
    assert a == IntAboveMax()
    assert str(a) == "IntAboveMax"
    assert repr(a) == "IntAboveMax()"
    assert a.value == IntegerType.max
    assert a == eval(repr(a))
    assert a.to(IntegerType()) == IntAboveMax()


def test_below_min_int() -> None:
    b = IntBelowMin()
    # singleton
    assert b == IntBelowMin()
    assert str(b) == "IntBelowMin"
    assert repr(b) == "IntBelowMin()"
    assert b == eval(repr(b))
    assert b.to(IntegerType()) == IntBelowMin()


def test_long_above_max_to_error() -> None:
    with pytest.raises(TypeError) as e:
        LongAboveMax().to(IntegerType())
    assert "Cannot change the type of LongAboveMax" in str(e.value)


def test_long_below_min_to_error() -> None:
    with pytest.raises(TypeError) as e:
        LongBelowMin().to(IntegerType())
    assert "Cannot change the type of LongBelowMin" in str(e.value)


def test_invalid_boolean_conversions() -> None:
    assert_invalid_conversions(
        literal(True),
        [
            IntegerType(),
            LongType(),
            FloatType(),
            DoubleType(),
            DateType(),
            TimeType(),
            TimestampType(),
            TimestamptzType(),
            DecimalType(9, 2),
            StringType(),
            UUIDType(),
            BinaryType(),
        ],
    )


def test_invalid_long_conversions() -> None:
    assert_invalid_conversions(
        literal(34).to(LongType()),
        [BooleanType(), StringType(), UUIDType(), FixedType(1), BinaryType()],
    )


@pytest.mark.parametrize(
    "lit",
    [
        literal(34.11).to(FloatType()),
        # double
        literal(34.11).to(DoubleType()),
    ],
)
@pytest.mark.parametrize(
    "test_type",
    [
        BooleanType(),
        IntegerType(),
        LongType(),
        DateType(),
        TimeType(),
        TimestampType(),
        TimestamptzType(),
        StringType(),
        UUIDType(),
        FixedType(1),
        BinaryType(),
    ],
)
def test_invalid_float_conversions(lit: Literal[Any], test_type: PrimitiveType) -> None:
    with pytest.raises(TypeError):
        _ = lit.to(test_type)


@pytest.mark.parametrize("lit", [literal("2017-08-18").to(DateType())])
@pytest.mark.parametrize(
    "test_type",
    [
        BooleanType(),
        IntegerType(),
        LongType(),
        FloatType(),
        DoubleType(),
        TimeType(),
        TimestampType(),
        TimestamptzType(),
        DecimalType(9, 2),
        StringType(),
        UUIDType(),
        FixedType(1),
        BinaryType(),
    ],
)
def test_invalid_datetime_conversions(lit: Literal[Any], test_type: PrimitiveType) -> None:
    assert_invalid_conversions(lit, [test_type])


def test_invalid_time_conversions() -> None:
    assert_invalid_conversions(
        literal("14:21:01.919").to(TimeType()),
        [
            BooleanType(),
            IntegerType(),
            LongType(),
            FloatType(),
            DoubleType(),
            DateType(),
            TimestampType(),
            TimestamptzType(),
            DecimalType(9, 2),
            StringType(),
            UUIDType(),
            FixedType(1),
            BinaryType(),
        ],
    )


def test_invalid_timestamp_conversions() -> None:
    assert_invalid_conversions(
        literal("2017-08-18T14:21:01.919").to(TimestampType()),
        [
            BooleanType(),
            IntegerType(),
            LongType(),
            FloatType(),
            DoubleType(),
            TimeType(),
            DecimalType(9, 2),
            StringType(),
            UUIDType(),
            FixedType(1),
            BinaryType(),
        ],
    )


def test_invalid_decimal_conversions() -> None:
    assert_invalid_conversions(
        literal(Decimal("34.11")),
        [
            BooleanType(),
            DateType(),
            TimeType(),
            TimestampType(),
            TimestamptzType(),
            StringType(),
            UUIDType(),
            FixedType(1),
            BinaryType(),
        ],
    )


def test_invalid_string_conversions() -> None:
    assert_invalid_conversions(
        literal("abc"),
        [FixedType(1), BinaryType()],
    )


def test_hex_string_to_binary_and_fixed() -> None:
    for value in ["00ff", "00FF"]:
        assert literal(value).to(BinaryType()) == BinaryLiteral(b"\x00\xff")
        assert literal(value).to(FixedType(2)) == FixedLiteral(b"\x00\xff")
    assert literal("").to(BinaryType()) == BinaryLiteral(b"")


def test_hex_string_to_fixed_with_wrong_length() -> None:
    with pytest.raises(ValueError, match="lengths differ 2 <> 3"):
        literal("00ff").to(FixedType(3))


def test_non_hex_string_to_binary() -> None:
    for value in ["abc", "zz", "00 ff"]:
        with pytest.raises(TypeError, match="not a hex string"):
            literal(value).to(BinaryType())


def test_invalid_uuid_conversions() -> None:
    assert_invalid_conversions(
        literal(uuid.uuid4()),
        [
            BooleanType(),
            IntegerType(),
            LongType(),
            FloatType(),
            DoubleType(),
            DateType(),
            TimeType(),
            TimestampType(),
            TimestamptzType(),
            DecimalType(9, 2),
            StringType(),
            FixedType(1),
        ],
    )


def test_invalid_fixed_conversions() -> None:
    assert_invalid_conversions(
        literal(bytes([0x00, 0x01, 0x02])).to(FixedType(3)),
        [
            BooleanType(),
            IntegerType(),
            LongType(),
            FloatType(),
            DoubleType(),
            DateType(),
            TimeType(),
            TimestampType(),
            TimestamptzType(),
            DecimalType(9, 2),
            StringType(),
            UUIDType(),
        ],
    )


def test_invalid_binary_conversions() -> None:
    assert_invalid_conversions(
        literal(bytes([0x00, 0x01, 0x02])),
        [
            BooleanType(),
            IntegerType(),
            LongType(),
            FloatType(),
            DoubleType(),
            DateType(),
            TimeType(),
            TimestampType(),
            TimestamptzType(),
            DecimalType(9, 2),
            StringType(),
            UUIDType(),
        ],
    )


def assert_invalid_conversions(lit: Literal[Any], types: list[PrimitiveType]) -> None:
    for type_var in types:
        with pytest.raises(TypeError):
            _ = lit.to(type_var)


def test_compare_floats() -> None:
    lhs = literal(18.15).to(FloatType())
    rhs = literal(19.25).to(FloatType())
    assert lhs != rhs
    assert lhs < rhs
    assert lhs <= rhs
    assert not lhs > rhs
    assert not lhs >= rhs


def test_string_to_int_max_value() -> None:
    assert isinstance(literal(str(IntegerType.max + 1)).to(IntegerType()), IntAboveMax)


def test_string_to_int_min_value() -> None:
    assert isinstance(literal(str(IntegerType.min - 1)).to(IntegerType()), IntBelowMin)


def test_string_to_long_max_value_without_precision_loss() -> None:
    assert literal(str(LongType.max)).to(LongType()) == literal(LongType.max)


def test_string_to_long_large_integer_without_precision_loss() -> None:
    assert literal("9007199254740993").to(LongType()) == literal(9007199254740993)


def test_string_to_long_decimal_like_integer_without_precision_loss() -> None:
    assert literal("9007199254740993.0").to(LongType()) == literal(9007199254740993)


def test_string_to_long_scientific_notation_integer_without_precision_loss() -> None:
    assert literal("9007199254740993e0").to(LongType()) == literal(9007199254740993)


def test_string_to_long_max_decimal_like_integer_without_precision_loss() -> None:
    assert literal(f"{LongType.max}.0").to(LongType()) == literal(LongType.max)


def test_string_to_integer_scientific_notation_without_regression() -> None:
    assert literal("1e3").to(IntegerType()) == literal(1000)


def test_string_to_integer_large_scientific_notation_above_max() -> None:
    assert isinstance(literal("1e1000000").to(IntegerType()), IntAboveMax)


def test_string_to_long_large_scientific_notation_above_max() -> None:
    assert isinstance(literal("1e1000000").to(LongType()), LongAboveMax)


def test_decimal_large_exponent_out_of_range() -> None:
    assert isinstance(literal(Decimal("1E+1000000")).to(IntegerType()), IntAboveMax)
    assert isinstance(literal(Decimal("-1E+1000000")).to(IntegerType()), IntBelowMin)
    assert isinstance(literal(Decimal("1E+1000000")).to(LongType()), LongAboveMax)
    assert isinstance(literal(Decimal("-1E+1000000")).to(LongType()), LongBelowMin)


def test_decimal_to_long_above_max() -> None:
    assert isinstance(DecimalLiteral(Decimal(LongType.max + 1)).to(LongType()), LongAboveMax)


def test_decimal_to_long_below_min() -> None:
    assert isinstance(DecimalLiteral(Decimal(LongType.min - 1)).to(LongType()), LongBelowMin)


def test_fractional_decimal_to_integral_type_raises() -> None:
    # Rounding would change the predicate, e.g. x > 2.6 would become x > 3 and drop x = 3
    for target_type in [IntegerType(), LongType()]:
        for value in ["2.5", "2.6", "-2.5", "0.1"]:
            with pytest.raises(ValueError, match=f"Could not convert {value} into a {target_type}"):
                _ = DecimalLiteral(Decimal(value)).to(target_type)


def test_fractional_string_to_integral_type_raises() -> None:
    # Rounding would change the predicate, e.g. x < "2.6" would become x < 2 and drop x = 2
    for target_type in [IntegerType(), LongType()]:
        for value in ["2.5", "2.6", "-2.5", "0.1"]:
            with pytest.raises(ValueError, match=f"Could not convert {value} into a {target_type}"):
                _ = literal(value).to(target_type)


def test_fractional_string_near_integral_type_bounds_raises() -> None:
    # Rejected even when rounding would cross the bound, mirroring DecimalLiteral
    for target_type, bound in [
        (IntegerType(), IntegerType.max),
        (IntegerType(), IntegerType.min),
        (LongType(), LongType.max),
        (LongType(), LongType.min),
    ]:
        with pytest.raises(ValueError, match=f"Could not convert {bound}.9 into a {target_type}"):
            _ = literal(f"{bound}.9").to(target_type)


def test_integral_decimal_to_integral_type() -> None:
    # A decimal literal without a fractional part, such as 2.0, still converts exactly
    for target_type in [IntegerType(), LongType()]:
        for value in ["2", "2.0", "2.00", "-2.0"]:
            assert DecimalLiteral(Decimal(value)).to(target_type) == LongLiteral(int(Decimal(value)))


def test_fractional_decimal_near_integral_type_bounds_raises() -> None:
    # Rejected even when rounding would cross the bound
    for target_type, bound in [
        (IntegerType(), IntegerType.max),
        (IntegerType(), IntegerType.min),
        (LongType(), LongType.max),
        (LongType(), LongType.min),
    ]:
        with pytest.raises(ValueError, match="value has a fractional part"):
            _ = DecimalLiteral(Decimal(f"{bound}.9")).to(target_type)


def test_string_to_integer_type_invalid_value() -> None:
    with pytest.raises(ValueError) as e:
        _ = literal("abc").to(IntegerType())
    assert "Could not convert abc into a int" in str(e.value)


def test_string_to_long_type_invalid_value() -> None:
    with pytest.raises(ValueError) as e:
        _ = literal("abc").to(LongType())
    assert "Could not convert abc into a long" in str(e.value)


def test_string_to_date_type_invalid_value() -> None:
    with pytest.raises(ValueError) as e:
        _ = literal("abc").to(DateType())
    assert "Could not convert abc into a date" in str(e.value)


def test_string_to_time_type_invalid_value() -> None:
    with pytest.raises(ValueError) as e:
        _ = literal("abc").to(TimeType())
    assert "Could not convert abc into a time" in str(e.value)


def test_string_to_decimal_type_invalid_value() -> None:
    with pytest.raises(ValueError) as e:
        _ = literal("18.15").to(DecimalType(10, 0))
    assert "Could not convert 18.15 into a decimal(10, 0), value would be rounded" in str(e.value)


def test_decimal_literal_increment() -> None:
    dec = DecimalLiteral(Decimal("10.123"))
    # Twice to check that we don't mutate the value
    assert dec.increment() == DecimalLiteral(Decimal("10.124"))
    assert dec.increment() == DecimalLiteral(Decimal("10.124"))
    # To check that the scale is still the same
    assert dec.increment().value.as_tuple() == Decimal("10.124").as_tuple()


def test_decimal_literal_decrement() -> None:
    dec = DecimalLiteral(Decimal("10.123"))
    # Twice to check that we don't mutate the value
    assert dec.decrement() == DecimalLiteral(Decimal("10.122"))
    assert dec.decrement() == DecimalLiteral(Decimal("10.122"))
    # To check that the scale is still the same
    assert dec.decrement().value.as_tuple() == Decimal("10.122").as_tuple()


def test_decimal_literal_increment_negative_scale() -> None:
    dec = DecimalLiteral(Decimal("1E+2"))
    # Twice to check that we don't mutate the value
    assert dec.increment() == DecimalLiteral(Decimal("2E+2"))
    assert dec.increment() == DecimalLiteral(Decimal("2E+2"))
    # To check that the scale is still the same (a non-negative exponent means a negative scale)
    assert dec.increment().value.as_tuple() == Decimal("2E+2").as_tuple()


def test_decimal_literal_decrement_negative_scale() -> None:
    dec = DecimalLiteral(Decimal("1E+2"))
    # Twice to check that we don't mutate the value
    assert dec.decrement() == DecimalLiteral(Decimal("0E+2"))
    assert dec.decrement() == DecimalLiteral(Decimal("0E+2"))
    # To check that the scale is still the same, also when stepping below zero
    assert dec.decrement().decrement() == DecimalLiteral(Decimal("-1E+2"))


def test_uuid_literal_initialization() -> None:
    test_uuid = uuid.UUID("f79c3e09-677c-4bbd-a479-3f349cb785e7")
    uuid_literal = literal(test_uuid)
    assert isinstance(uuid_literal, Literal)
    assert test_uuid == uuid_literal.value


def test_uuid_to_fixed() -> None:
    test_uuid = uuid.uuid4()
    uuid_literal = literal(test_uuid)
    fixed_literal = uuid_literal.to(FixedType(16))
    assert test_uuid.bytes == fixed_literal.value
    with pytest.raises(TypeError) as e:
        uuid_literal.to(FixedType(15))
    assert "Cannot convert UUIDLiteral into fixed[15], different length: 15 <> 16" in str(e.value)
    assert isinstance(fixed_literal, FixedLiteral)


def test_uuid_to_binary() -> None:
    test_uuid = uuid.uuid4()
    uuid_literal = literal(test_uuid)
    binary_literal = uuid_literal.to(BinaryType())
    assert test_uuid.bytes == binary_literal.value
    assert isinstance(binary_literal, BinaryLiteral)


def test_literal_from_submicrosecond_timestamp() -> None:
    pd = pytest.importorskip("pandas")
    instants = (pd.Timestamp.min.value, -1, 1735689600123456789, pd.Timestamp.max.value)
    for zone, nano_type, micro_type, micro_literal in [
        (None, TimestampNanoType(), TimestampType(), TimestampLiteral),
        ("UTC", TimestamptzNanoType(), TimestamptzType(), TimestamptzLiteral),
        ("America/New_York", TimestamptzNanoType(), TimestamptzType(), TimestamptzLiteral),
    ]:
        for nanos in instants if zone in (None, "UTC") else instants[1:-1]:
            value = pd.Timestamp(nanos, unit="ns", tz=zone)
            assert literal(value).to(nano_type).value == nanos
            assert literal(value).to(micro_type).value == nanos // 1000
        aligned = pd.Timestamp(-1000, unit="ns", tz=zone)
        assert type(literal(aligned)) is micro_literal
        assert literal(aligned).to(nano_type).value == -1000


def test_literal_rejects_nat() -> None:
    pd = pytest.importorskip("pandas")
    with pytest.raises(ValidationError):
        literal(pd.NaT)


def test_literal_from_datetime() -> None:
    assert isinstance(literal(datetime.datetime.now()), TimestampLiteral)


def test_literal_from_date() -> None:
    assert isinstance(literal(datetime.date.today()), DateLiteral)


def test_to_json() -> None:
    assert literal(True).model_dump_json() == "true"
    assert literal(float(123)).model_dump_json() == "123.0"
    assert literal(123).model_dump_json() == "123"
    assert literal("vo").model_dump_json() == '"vo"'
    assert (
        literal(uuid.UUID("f79c3e09-677c-4bbd-a479-3f349cb785e7")).model_dump_json() == '"f79c3e09-677c-4bbd-a479-3f349cb785e7"'
    )
    assert literal(bytes([0x01, 0x02, 0x03])).model_dump_json() == '"010203"'
    assert literal(Decimal("19.25")).model_dump_json() == '"19.25"'
    assert literal(datetime.date.fromisoformat("2022-03-28")).model_dump_json() == '"2022-03-28"'
    assert literal(datetime.time.fromisoformat("10:15:30.123456")).model_dump_json() == '"10:15:30.123456"'
    assert literal(datetime.datetime.fromisoformat("1970-11-22T00:00:00.000000")).model_dump_json() == '"1970-11-22T00:00:00"'
    assert (
        literal(datetime.datetime.fromisoformat("1970-11-22T00:00:00.000000+00:00")).model_dump_json()
        == '"1970-11-22T00:00:00+00:00"'
    )


#   __  __      ___
#  |  \/  |_  _| _ \_  _
#  | |\/| | || |  _/ || |
#  |_|  |_|\_, |_|  \_, |
#          |__/     |__/

assert_type(literal("str"), Literal[str])
assert_type(literal(True), Literal[bool])
assert_type(literal(123), Literal[int])
assert_type(literal(123.4), Literal[float])
assert_type(literal(bytes([0x01, 0x02, 0x03])), Literal[bytes])
assert_type(literal(Decimal("19.25")), Literal[Decimal])
assert_type({literal(1), literal(2), literal(3)}, set[Literal[int]])
