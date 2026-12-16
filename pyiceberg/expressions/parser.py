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
"""Parser that converts a SQL-like filter string into an Iceberg BooleanExpression.

This module enables:
    - Parsing comparisons (<, <=, >, >=, =, !=, <>), BETWEEN, IN and NOT IN.
    - Parsing IS [NOT] NULL, IS [NOT] NAN and LIKE (prefix matching only).
    - Combining predicates with NOT, AND and OR.

Note:
    The grammar should follow ANSI SQL where possible, so that a filter behaves the same
    as it would in a SQL engine. For example, identifiers are quoted with double quotes,
    string literals with single quotes, and a single quote within a string is escaped by
    doubling it. Deviations from ANSI SQL should be avoided when extending the grammar.
"""

import re
from decimal import Decimal

from pyparsing import (
    CaselessKeyword,
    DelimitedList,
    Group,
    MatchFirst,
    ParseException,
    ParserElement,
    ParseResults,
    QuotedString,
    Regex,
    Suppress,
    Word,
    alphanums,
    alphas,
    infix_notation,
    one_of,
    opAssoc,
)
from pyparsing.common import pyparsing_common as common

from pyiceberg.expressions import (
    AlwaysFalse,
    AlwaysTrue,
    And,
    BooleanExpression,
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
    Or,
    Reference,
    StartsWith,
)
from pyiceberg.expressions.literals import (
    BooleanLiteral,
    DecimalLiteral,
    DoubleLiteral,
    Literal,
    LongLiteral,
    StringLiteral,
)
from pyiceberg.typedef import L
from pyiceberg.types import strtobool

ParserElement.enable_packrat()

AND = CaselessKeyword("and")
OR = CaselessKeyword("or")
NOT = CaselessKeyword("not")
IS = CaselessKeyword("is")
IN = CaselessKeyword("in")
NULL = CaselessKeyword("null")
NAN = CaselessKeyword("nan")
LIKE = CaselessKeyword("like")
BETWEEN = CaselessKeyword("between")

unquoted_identifier = Word(alphas + "_", alphanums + "_$")
quoted_identifier = QuotedString('"', esc_quote='""', unquote_results=True)


@quoted_identifier.set_parse_action
def validate_quoted_identifier(result: ParseResults) -> str:
    if "." in result[0]:
        raise ParseException("Expected '\"', found '.'")
    return result[0]


identifier = MatchFirst([unquoted_identifier, quoted_identifier]).set_results_name("identifier")
column = DelimitedList(identifier, delim=".", combine=False).set_results_name("column").set_name("a column name")

like_regex = r"(?P<valid_wildcard>(?<!\\)%$)|(?P<invalid_wildcard>(?<!\\)%)"


@column.set_parse_action
def _(result: ParseResults) -> Reference:
    return Reference(".".join(result.column))


boolean = one_of(["true", "false"], caseless=True).set_name("a boolean")
string = QuotedString("'", esc_quote="''", unquote_results=True, convert_whitespace_escapes=False).set_name("a quoted string")
# A number with an exponent is an approximate numeric literal (a double), as in ANSI SQL
double = Regex(r"[+-]?(?:\d+\.?\d*|\.\d+)[eE][+-]?\d+").set_name("a double")
decimal = common.real().set_name("a decimal number")
integer = common.signed_integer().set_name("an integer")
literal = Group((string | double | decimal | integer | boolean).set_name("a literal value"))
literal_set = Group(
    (DelimitedList(string) | DelimitedList(double | decimal | integer) | DelimitedList(boolean)).set_name(
        "a non-empty list of literals"
    )
)


@boolean.set_parse_action
def _(result: ParseResults) -> Literal[bool]:
    if strtobool(result[0]):
        return BooleanLiteral(True)
    else:
        return BooleanLiteral(False)


@string.set_parse_action
def _(result: ParseResults) -> Literal[str]:
    return StringLiteral(result[0])


@double.set_parse_action
def _(result: ParseResults) -> Literal[float]:
    return DoubleLiteral(float(result[0]))


@decimal.set_parse_action
def _(result: ParseResults) -> Literal[Decimal]:
    return DecimalLiteral(Decimal(result[0]))


@integer.set_parse_action
def _(result: ParseResults) -> Literal[int]:
    return LongLiteral(int(result[0]))


@literal.set_parse_action
def _(result: ParseResults) -> Literal[L]:
    return result[0][0]


comparison_op = (
    one_of(["<", "<=", ">", ">=", "=", "==", "!=", "<>"], caseless=True).set_results_name("op").set_name("a comparison operator")
)
left_ref = column + comparison_op + literal
right_ref = literal + comparison_op + column
comparison = left_ref | right_ref
between = column + BETWEEN + literal + AND + literal


@between.set_parse_action
def _(result: ParseResults) -> BooleanExpression:
    return And(GreaterThanOrEqual(result.column, result[2]), LessThanOrEqual(result.column, result[4]))


@left_ref.set_parse_action
def _(result: ParseResults) -> BooleanExpression:
    if result.op == "<":
        return LessThan(result.column, result[2])
    elif result.op == "<=":
        return LessThanOrEqual(result.column, result[2])
    elif result.op == ">":
        return GreaterThan(result.column, result[2])
    elif result.op == ">=":
        return GreaterThanOrEqual(result.column, result[2])
    if result.op in ("=", "=="):
        return EqualTo(result.column, result[2])
    if result.op in ("!=", "<>"):
        return NotEqualTo(result.column, result[2])
    raise ValueError(f"Unsupported operation type: {result.op}")


@right_ref.set_parse_action
def _(result: ParseResults) -> BooleanExpression:
    if result.op == "<":
        return GreaterThan(result.column, result[0])
    elif result.op == "<=":
        return GreaterThanOrEqual(result.column, result[0])
    elif result.op == ">":
        return LessThan(result.column, result[0])
    elif result.op == ">=":
        return LessThanOrEqual(result.column, result[0])
    elif result.op in ("=", "=="):
        return EqualTo(result.column, result[0])
    elif result.op in ("!=", "<>"):
        return NotEqualTo(result.column, result[0])
    raise ValueError(f"Unsupported operation type: {result.op}")


is_not_op = (IS + NOT).set_parse_action(lambda: "IS_NOT")
null_check = column + (is_not_op | IS)("op") + NULL


@null_check.set_parse_action
def _(result: ParseResults) -> BooleanExpression:
    return NotNull(result.column) if result[1] == "IS_NOT" else IsNull(result.column)


nan_check = column + (is_not_op | IS)("op") + NAN


@nan_check.set_parse_action
def _(result: ParseResults) -> BooleanExpression:
    return NotNaN(result.column) if result[1] == "IS_NOT" else IsNaN(result.column)


not_in_op = (NOT + IN).set_parse_action(lambda: "NOT_IN")
in_check = column + (not_in_op | IN)("op") + Suppress("(") + literal_set + Suppress(")")


@in_check.set_parse_action
def _(result: ParseResults) -> BooleanExpression:
    return NotIn(result.column, result[2]) if result[1].upper() == "NOT_IN" else In(result.column, result[2])


not_like_op = (NOT + LIKE).set_parse_action(lambda: "NOT_LIKE")
starts_check = column + (not_like_op | LIKE)("op") + string


@starts_check.set_parse_action
def _(result: ParseResults) -> BooleanExpression:
    expr = _evaluate_like_statement(result)
    return ~expr if result[1].upper() == "NOT_LIKE" else expr


def _evaluate_like_statement(result: ParseResults) -> BooleanExpression:
    literal_like: StringLiteral = result[-1]

    match = re.search(like_regex, literal_like.value)

    if match and match.groupdict()["invalid_wildcard"]:
        raise ValueError("LIKE expressions only supports wildcard, '%', at the end of a string")
    elif match and match.groupdict()["valid_wildcard"]:
        return StartsWith(result.column, StringLiteral(literal_like.value[:-1].replace("\\%", "%")))
    else:
        return EqualTo(result.column, StringLiteral(literal_like.value.replace("\\%", "%")))


predicate = (between | comparison | in_check | null_check | nan_check | starts_check | boolean).set_name("a predicate")


@predicate.add_parse_action
def _(result: ParseResults) -> BooleanExpression:
    # A bare "true" or "false" in an operand position folds to AlwaysTrue or AlwaysFalse
    expr = result[0]
    if isinstance(expr, BooleanLiteral):
        return AlwaysTrue() if expr.value else AlwaysFalse()
    return expr


def handle_not(result: ParseResults) -> BooleanExpression:
    return Not(result[0][0])


def handle_and(result: ParseResults) -> BooleanExpression:
    return And(*result[0])


def handle_or(result: ParseResults) -> BooleanExpression:
    return Or(*result[0])


boolean_expression = infix_notation(
    predicate,
    [
        (Suppress(NOT), 1, opAssoc.RIGHT, handle_not),
        (Suppress(AND), 2, opAssoc.LEFT, handle_and),
        (Suppress(OR), 2, opAssoc.LEFT, handle_or),
    ],
).set_name("expr")

# pyparsing expands tabs in the input by default, which would rewrite a tab inside a string literal
# into spaces, and the number of spaces would depend on where the literal sits in the expression.
boolean_expression.parse_with_tabs()


def parse(expr: str) -> BooleanExpression:
    """Parse a boolean expression."""
    return boolean_expression.parse_string(expr, parse_all=True)[0]
