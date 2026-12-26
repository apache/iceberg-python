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
from decimal import Decimal

import pytest
from pyparsing import ParseException

import pyiceberg.expressions.parser as parser
from pyiceberg.expressions import (
    AlwaysFalse,
    AlwaysTrue,
    And,
    BooleanExpression,
    BoundIn,
    BoundNotIn,
    EqualTo,
    GreaterThan,
    GreaterThanOrEqual,
    In,
    IsNaN,
    IsNull,
    LessThan,
    LessThanOrEqual,
    Not,
    NotEqualTo,
    NotIn,
    NotNaN,
    NotNull,
    NotStartsWith,
    Or,
    Reference,
    StartsWith,
)
from pyiceberg.expressions.literals import DecimalLiteral, DoubleLiteral, FloatLiteral, LongLiteral, literal
from pyiceberg.expressions.visitors import bind
from pyiceberg.schema import Schema
from pyiceberg.types import DecimalType, DoubleType, FloatType, LongType, NestedField


def test_always_true() -> None:
    assert AlwaysTrue() == parser.parse("true")


def test_always_false() -> None:
    assert AlwaysFalse() == parser.parse("false")


def test_quoted_column() -> None:
    assert EqualTo("foo", True) == parser.parse('"foo" = TRUE')


def test_leading_underscore() -> None:
    assert EqualTo("_foo", True) == parser.parse("_foo = true")


def test_equals_true() -> None:
    assert EqualTo("foo", True) == parser.parse("foo = true")
    assert EqualTo("foo", True) == parser.parse("foo == TRUE")


def test_equals_false() -> None:
    assert EqualTo("foo", False) == parser.parse("foo = false")
    assert EqualTo("foo", False) == parser.parse("foo == FALSE")


def test_is_null() -> None:
    assert IsNull("foo") == parser.parse("foo is null")
    assert IsNull("foo") == parser.parse("foo IS NULL")


def test_not_null() -> None:
    assert NotNull("foo") == parser.parse("foo is not null")
    assert NotNull("foo") == parser.parse("foo IS NOT NULL")


def test_is_nan() -> None:
    assert IsNaN("foo") == parser.parse("foo is nan")
    assert IsNaN("foo") == parser.parse("foo IS NAN")


def test_not_nan() -> None:
    assert NotNaN("foo") == parser.parse("foo is not nan")
    assert NotNaN("foo") == parser.parse("foo IS NOT NaN")


def test_less_than() -> None:
    assert LessThan("foo", 5) == parser.parse("foo < 5")
    assert LessThan("foo", "a") == parser.parse("'a' > foo")


def test_less_than_or_equal() -> None:
    assert LessThanOrEqual("foo", 5) == parser.parse("foo <= 5")
    assert LessThanOrEqual("foo", "a") == parser.parse("'a' >= foo")


def test_greater_than() -> None:
    assert GreaterThan("foo", 5) == parser.parse("foo > 5")
    assert GreaterThan("foo", "a") == parser.parse("'a' < foo")


def test_greater_than_or_equal() -> None:
    assert GreaterThanOrEqual("foo", 5) == parser.parse("foo >= 5")
    assert GreaterThanOrEqual("foo", "a") == parser.parse("'a' <= foo")


def test_equal_to() -> None:
    assert EqualTo("foo", 5) == parser.parse("foo = 5")
    assert EqualTo("foo", "a") == parser.parse("'a' = foo")
    assert EqualTo("foo", "a") == parser.parse("foo == 'a'")
    assert EqualTo("foo", 5) == parser.parse("5 == foo")


def test_not_equal_to() -> None:
    assert NotEqualTo("foo", 5) == parser.parse("foo != 5")
    assert NotEqualTo("foo", "a") == parser.parse("'a' != foo")
    assert NotEqualTo("foo", "a") == parser.parse("foo <> 'a'")
    assert NotEqualTo("foo", 5) == parser.parse("5 <> foo")


@pytest.mark.parametrize(
    ("expression", "message"),
    [
        ("id =", "Expected a literal value"),
        ("id IN ()", "Expected a non-empty list of literals"),
    ],
)
def test_missing_literal_error(expression: str, message: str) -> None:
    with pytest.raises(ParseException, match=message):
        parser.parse(expression)


def test_in() -> None:
    assert In("foo", {5, 6, 7}) == parser.parse("foo in (5, 6, 7)")
    assert In("foo", {"a", "b", "c"}) == parser.parse("foo IN ('a', 'b', 'c')")
    assert In("foo", [LongLiteral(1), DecimalLiteral(Decimal("2.5"))]) == parser.parse("foo in (1, 2.5)")
    assert In("foo", [DecimalLiteral(Decimal("2.5")), LongLiteral(1), LongLiteral(-3)]) == parser.parse("foo IN (2.5, 1, -3)")


def test_in_different_types() -> None:
    with pytest.raises(ParseException):
        parser.parse("foo in (5, 'a')")
    with pytest.raises(ParseException):
        parser.parse("foo in (2.5, 'a')")
    with pytest.raises(ParseException):
        parser.parse("foo in (5, true)")


def test_not_in() -> None:
    assert NotIn("foo", {5, 6, 7}) == parser.parse("foo not in (5, 6, 7)")
    assert NotIn("foo", {"a", "b", "c"}) == parser.parse("foo NOT IN ('a', 'b', 'c')")
    assert NotIn("foo", [LongLiteral(1), DecimalLiteral(Decimal("2.5"))]) == parser.parse("foo not in (1, 2.5)")
    assert NotIn("foo", [DecimalLiteral(Decimal("2.5")), LongLiteral(1)]) == parser.parse("foo NOT IN (2.5, 1)")


def test_not_in_different_types() -> None:
    with pytest.raises(ParseException):
        parser.parse("foo not in (5, 'a')")
    with pytest.raises(ParseException):
        parser.parse("foo not in (2.5, 'a')")
    with pytest.raises(ParseException):
        parser.parse("foo not in (5, false)")


def test_bind_mixed_numeric_in_and_not_in() -> None:
    schema = Schema(
        NestedField(1, "d", DoubleType()),
        NestedField(2, "f", FloatType()),
        NestedField(3, "dec", DecimalType(10, 2)),
        NestedField(4, "i", LongType()),
    )

    for op in ("in", "not in"):
        bound_d = bind(schema, parser.parse(f"d {op} (1, 2.5)"), case_sensitive=True)
        assert isinstance(bound_d, (BoundIn, BoundNotIn))
        assert bound_d == bind(schema, parser.parse(f"d {op} (2.5, 1)"), case_sensitive=True)
        assert bound_d.literals == {DoubleLiteral(1.0), DoubleLiteral(2.5)}

        bound_f = bind(schema, parser.parse(f"f {op} (1, 2.5)"), case_sensitive=True)
        assert isinstance(bound_f, (BoundIn, BoundNotIn))
        assert bound_f == bind(schema, parser.parse(f"f {op} (2.5, 1)"), case_sensitive=True)
        assert bound_f.literals == {FloatLiteral(1.0), FloatLiteral(2.5)}

        bound_dec = bind(schema, parser.parse(f"dec {op} (1, 2.50)"), case_sensitive=True)
        assert isinstance(bound_dec, (BoundIn, BoundNotIn))
        assert bound_dec == bind(schema, parser.parse(f"dec {op} (2.50, 1)"), case_sensitive=True)
        assert bound_dec.literals == {DecimalLiteral(Decimal("1.00")), DecimalLiteral(Decimal("2.50"))}

        with pytest.raises(ValueError, match=r"Could not convert 2\.5 into a decimal"):
            bind(schema, parser.parse(f"dec {op} (1, 2.5)"), case_sensitive=True)

        # Equivalent integer and decimal literals must behave identically regardless of order.
        for expr in (f"dec {op} (1, 1.0)", f"dec {op} (1.0, 1)"):
            with pytest.raises(ValueError, match=r"Could not convert 1\.0 into a decimal"):
                bind(schema, parser.parse(expr), case_sensitive=True)

        assert bind(schema, parser.parse(f"dec {op} (1, 1.00)"), case_sensitive=True) == bind(
            schema, parser.parse(f"dec {op} (1.00, 1)"), case_sensitive=True
        )
        assert bind(schema, parser.parse(f"i {op} (1, 1.0)"), case_sensitive=True) == bind(
            schema, parser.parse(f"i {op} (1.0, 1)"), case_sensitive=True
        )


def test_simple_and() -> None:
    assert And(GreaterThanOrEqual("foo", 5), LessThan("foo", 10)) == parser.parse("5 <= foo and foo < 10")


def test_and_with_not() -> None:
    assert And(Not(GreaterThanOrEqual("foo", 5)), LessThan("foo", 10)) == parser.parse("not 5 <= foo and foo < 10")
    assert And(GreaterThanOrEqual("foo", 5), Not(LessThan("foo", 10))) == parser.parse("5 <= foo and not foo < 10")


def test_or_with_not() -> None:
    assert Or(Not(LessThan("foo", 5)), GreaterThan("foo", 10)) == parser.parse("not foo < 5 or 10 < foo")
    assert Or(LessThan("foo", 5), Not(GreaterThan("foo", 10))) == parser.parse("foo < 5 or not 10 < foo")


def test_simple_or() -> None:
    assert Or(LessThan("foo", 5), GreaterThan("foo", 10)) == parser.parse("foo < 5 or 10 < foo")


def test_and_or_without_parens() -> None:
    assert Or(And(NotNull("foo"), LessThan("foo", 5)), GreaterThan("foo", 10)) == parser.parse(
        "foo is not null and foo < 5 or 10 < foo"
    )
    assert Or(IsNull("foo"), And(GreaterThanOrEqual("foo", 5), LessThan("foo", 10))) == parser.parse(
        "foo is null or 5 <= foo and foo < 10"
    )


def test_and_or_with_parens() -> None:
    assert And(NotNull("foo"), Or(LessThan("foo", 5), GreaterThan("foo", 10))) == parser.parse(
        "foo is not null and (foo < 5 or 10 < foo)"
    )
    assert Or(IsNull("foo"), And(GreaterThanOrEqual("foo", 5), Not(LessThan("foo", 10)))) == parser.parse(
        "(foo is null) or (5 <= foo) and not(foo < 10)"
    )


def test_multiple_and_or() -> None:
    assert And(EqualTo("foo", 1), EqualTo("bar", 2), EqualTo("baz", 3)) == parser.parse("foo = 1 and bar = 2 and baz = 3")
    assert Or(EqualTo("foo", 1), EqualTo("foo", 2), EqualTo("foo", 3)) == parser.parse("foo = 1 or foo = 2 or foo = 3")
    assert Or(
        And(NotNull("foo"), LessThan("foo", 5)), And(GreaterThan("foo", 10), LessThan("foo", 100), IsNull("bar"))
    ) == parser.parse("foo is not null and foo < 5 or (foo > 10 and foo < 100 and bar is null)")


def test_like_equality() -> None:
    assert EqualTo("foo", "data") == parser.parse("foo LIKE 'data'")
    assert EqualTo("foo", "data%") == parser.parse("foo LIKE 'data\\%'")


def test_starts_with() -> None:
    assert StartsWith("foo", "data") == parser.parse("foo LIKE 'data%'")
    assert StartsWith("foo", "some % data") == parser.parse("foo LIKE 'some \\% data%'")
    assert StartsWith("foo", "some data%") == parser.parse("foo LIKE 'some data\\%%'")


def test_invalid_likes() -> None:
    invalid_statements = ["foo LIKE '%data%'", "foo LIKE 'da%ta'", "foo LIKE '%data'"]

    for statement in invalid_statements:
        with pytest.raises(ValueError) as exc_info:
            parser.parse(statement)

        assert "LIKE expressions only supports wildcard, '%', at the end of a string" in str(exc_info)


def test_not_starts_with() -> None:
    assert NotEqualTo("foo", "data") == parser.parse("foo NOT LIKE 'data'")
    assert NotStartsWith("foo", "data") == parser.parse("foo NOT LIKE 'data%'")


def test_with_function() -> None:
    with pytest.raises(ParseException) as exc_info:
        parser.parse("foo = 1 and lower(bar) = '2'")

    assert "Expected end of text, found 'and'" in str(exc_info)


def test_quoted_column_escapes() -> None:
    assert parser.parse('"a""b" = 1') == EqualTo(Reference('a"b'), literal(1))
    assert parser.parse('"""a" = 1') == EqualTo(Reference('"a'), literal(1))
    assert parser.parse('"C:\\dir" = 1') == EqualTo(Reference("C:\\dir"), literal(1))


def test_string_literal_escapes() -> None:
    assert parser.parse("path = 'C:\\dir'") == EqualTo("path", "C:\\dir")
    assert parser.parse("path = 'C:\\dir\\'") == EqualTo("path", "C:\\dir\\")
    assert parser.parse(r"path = 'C:\temp'") == EqualTo("path", r"C:\temp")
    assert parser.parse(r"path = 'C:\new\file'") == EqualTo("path", r"C:\new\file")
    assert parser.parse("path = 'it''s'") == EqualTo("path", "it's")
    assert parser.parse("path = 'a\\\\b'") == EqualTo("path", "a\\\\b")

    with pytest.raises(ParseException):
        parser.parse("path = 'a\\'b'")


def test_nested_fields() -> None:
    assert EqualTo("foo.bar", "data") == parser.parse("foo.bar = 'data'")
    assert LessThan("location.x", DecimalLiteral(Decimal("52.00"))) == parser.parse("location.x < 52.00")
    # Test issue #953 scenario - nested struct field filtering
    assert EqualTo("employment.status", "Employed") == parser.parse("employment.status = 'Employed'")
    assert EqualTo("contact.email", "test@example.com") == parser.parse("contact.email = 'test@example.com'")


def test_quoted_column_with_dots() -> None:
    with pytest.raises(ParseException) as exc_info:
        parser.parse("\"foo.bar\".baz = 'data'")

    with pytest.raises(ParseException) as exc_info:
        parser.parse("'foo.bar'.baz = 'data'")

    assert "Expected a comparison operator, found '.'" in str(exc_info.value)


def test_quoted_column_with_spaces() -> None:
    assert EqualTo("Foo Bar", "data") == parser.parse("\"Foo Bar\" = 'data'")


def test_valid_between_with_numerics() -> None:
    # numerics
    assert And(
        left=GreaterThanOrEqual(Reference(name="foo"), LongLiteral(1)),
        right=LessThanOrEqual(Reference(name="foo"), LongLiteral(3)),
    ) == parser.parse("foo between 1 and 3")
    assert And(
        left=GreaterThanOrEqual(Reference(name="foo"), LongLiteral(1)),
        right=LessThanOrEqual(Reference(name="foo"), LongLiteral(1)),
    ) == parser.parse("foo between 1 and 1")
    assert And(
        left=GreaterThanOrEqual(Reference(name="foo"), DecimalLiteral(Decimal("1.0"))),
        right=LessThanOrEqual(Reference(name="foo"), DecimalLiteral(Decimal("4.0"))),
    ) == parser.parse("foo between 1.0 and 4.0")

    # dates
    assert And(
        left=GreaterThanOrEqual(Reference(name="foo"), literal("2025-05-10")),
        right=LessThanOrEqual(Reference(name="foo"), literal("2025-05-12")),
    ) == parser.parse("foo between '2025-05-10' and '2025-05-12'")

    # timestamps
    assert And(
        left=GreaterThanOrEqual(Reference(name="foo"), literal("2025-01-01T00:00:00.000000")),
        right=LessThanOrEqual(Reference(name="foo"), literal("2025-01-10T12:00:00.000000")),
    ) == parser.parse("foo between '2025-01-01T00:00:00.000000' and '2025-01-10T12:00:00.000000'")

    assert parser.parse("foo between 1 and 3") == parser.parse("1 <= foo and foo <= 3")


@pytest.mark.parametrize(
    "expression, expected",
    [
        ("true and foo = 1", EqualTo(Reference("foo"), literal(1))),
        ("foo = 1 and true", EqualTo(Reference("foo"), literal(1))),
        ("foo = 1 or false", EqualTo(Reference("foo"), literal(1))),
        ("foo = 1 or true", AlwaysTrue()),
        ("foo = 1 and false", AlwaysFalse()),
        ("not true", AlwaysFalse()),
        ("not false", AlwaysTrue()),
    ],
)
def test_boolean_as_operand(expression: str, expected: BooleanExpression) -> None:
    assert parser.parse(expression) == expected


def test_boolean_as_literal_is_unchanged() -> None:
    assert parser.parse("foo = true") == EqualTo(Reference("foo"), literal(True))
    assert parser.parse("foo in (true, false)") == In(Reference("foo"), {literal(True), literal(False)})


def test_literal_with_tab_is_preserved() -> None:
    assert EqualTo("foo", "a\tb") == parser.parse("foo = 'a\tb'")


def test_literal_with_tab_does_not_depend_on_its_position() -> None:
    one_char_column = parser.parse("a = 'x\ty'")
    two_char_column = parser.parse("ab = 'x\ty'")

    assert one_char_column.literal.value == two_char_column.literal.value
