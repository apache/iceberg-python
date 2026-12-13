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
# pylint:disable=redefined-outer-name
import pytest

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
    Not,
    NotEqualTo,
    NotIn,
    NotNaN,
    NotNull,
    NotStartsWith,
    Or,
    StartsWith,
)
from pyiceberg.expressions.literals import literal
from pyiceberg.expressions.visitors import ResidualVisitor, residual_evaluator_of
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import BucketTransform, DayTransform, IdentityTransform
from pyiceberg.typedef import Record
from pyiceberg.types import DoubleType, FloatType, IntegerType, NestedField, StringType, TimestampType


def test_identity_transform_residual() -> None:
    schema = Schema(NestedField(50, "dateint", IntegerType()), NestedField(51, "hour", IntegerType()))

    spec = PartitionSpec(PartitionField(50, 1050, IdentityTransform(), "dateint_part"))

    predicate = Or(
        Or(
            And(EqualTo("dateint", 20170815), LessThan("hour", 12)),
            And(LessThan("dateint", 20170815), GreaterThan("dateint", 20170801)),
        ),
        And(EqualTo("dateint", 20170801), GreaterThan("hour", 11)),
    )
    res_eval = residual_evaluator_of(spec=spec, expr=predicate, case_sensitive=True, schema=schema)

    residual = res_eval.residual_for(Record(20170815))

    # assert residual == True
    assert isinstance(residual, LessThan)
    assert residual.term.name == "hour"  # type: ignore
    # assert residual.term.field.name == 'hour'
    assert residual.literal.value == 12
    assert type(residual) is LessThan

    residual = res_eval.residual_for(Record(20170801))

    # assert isinstance(residual, UnboundPredicate)
    from pyiceberg.expressions import LiteralPredicate

    assert isinstance(residual, LiteralPredicate)
    # assert isinstance(residual, GreaterThan)
    assert residual.term.name == "hour"  # type: ignore
    # assert residual.term.
    assert residual.literal.value == 11  # type :ignore
    # assert type(residual) == BoundGreaterThan

    residual = res_eval.residual_for(Record(20170812))

    assert residual == AlwaysTrue()

    residual = res_eval.residual_for(Record(20170817))

    assert residual == AlwaysFalse()


def test_residual_visitor_preserves_public_eval_api() -> None:
    schema = Schema(NestedField(1, "a", IntegerType()))
    spec = PartitionSpec(PartitionField(1, 1001, IdentityTransform(), "a_part"))
    visitor = ResidualVisitor(schema=schema, spec=spec, case_sensitive=True, expr=EqualTo("a", 1))

    assert visitor.eval(Record(1)) == AlwaysTrue()
    assert visitor.eval(Record(0)) == AlwaysFalse()


def test_residual_visitor_subclass_can_customize_evaluation() -> None:
    class FalseForTrueResidualVisitor(ResidualVisitor):
        def visit_true(self) -> BooleanExpression:
            return AlwaysFalse()

    schema = Schema(NestedField(1, "a", IntegerType()))
    spec = PartitionSpec(PartitionField(1, 1001, IdentityTransform(), "a_part"))
    visitor = FalseForTrueResidualVisitor(schema=schema, spec=spec, case_sensitive=True, expr=AlwaysTrue())

    assert visitor.eval(Record(1)) == AlwaysFalse()


def test_case_insensitive_identity_transform_residuals() -> None:
    schema = Schema(NestedField(50, "dateint", IntegerType()), NestedField(51, "hour", IntegerType()))

    spec = PartitionSpec(PartitionField(50, 1050, IdentityTransform(), "dateint_part"))

    predicate = Or(
        Or(
            And(EqualTo("DATEINT", 20170815), LessThan("HOUR", 12)),
            And(LessThan("dateint", 20170815), GreaterThan("dateint", 20170801)),
        ),
        And(EqualTo("Dateint", 20170801), GreaterThan("hOUr", 11)),
    )
    res_eval = residual_evaluator_of(spec=spec, expr=predicate, case_sensitive=True, schema=schema)

    with pytest.raises(ValueError) as e:
        res_eval.residual_for(Record(20170815))
    assert "Could not find field with name DATEINT, case_sensitive=True" in str(e.value)


def test_unpartitioned_residuals() -> None:
    expressions = [
        AlwaysTrue(),
        AlwaysFalse(),
        LessThan("a", 5),
        GreaterThanOrEqual("b", 16),
        NotNull("c"),
        IsNull("d"),
        In("e", [1, 2, 3]),
        NotIn("f", [1, 2, 3]),
        NotNaN("g"),
        IsNaN("h"),
        StartsWith("data", "abcd"),
        NotStartsWith("data", "abcd"),
    ]

    schema = Schema(
        NestedField(50, "dateint", IntegerType()), NestedField(51, "hour", IntegerType()), NestedField(52, "a", IntegerType())
    )
    for expr in expressions:
        from pyiceberg.partitioning import UNPARTITIONED_PARTITION_SPEC

        residual_evaluator = residual_evaluator_of(UNPARTITIONED_PARTITION_SPEC, expr, True, schema=schema)
        assert residual_evaluator.residual_for(Record()) == expr


def test_in() -> None:
    schema = Schema(NestedField(50, "dateint", IntegerType()), NestedField(51, "hour", IntegerType()))

    spec = PartitionSpec(PartitionField(50, 1050, IdentityTransform(), "dateint_part"))

    predicate = In("dateint", [20170815, 20170816, 20170817])

    res_eval = residual_evaluator_of(spec=spec, expr=predicate, case_sensitive=True, schema=schema)

    residual = res_eval.residual_for(Record(20170815))

    assert residual == AlwaysTrue()


def test_in_timestamp() -> None:
    schema = Schema(NestedField(50, "ts", TimestampType()), NestedField(51, "hour", IntegerType()))

    spec = PartitionSpec(PartitionField(50, 1000, DayTransform(), "ts_part"))

    date_20191201 = literal("2019-12-01T00:00:00").to(TimestampType()).value
    date_20191202 = literal("2019-12-02T00:00:00").to(TimestampType()).value

    day = DayTransform().transform(TimestampType())
    ts_day = day(date_20191201)  # type: ignore

    pred = In("ts", [date_20191202, date_20191201])

    res_eval = residual_evaluator_of(spec=spec, expr=pred, case_sensitive=True, schema=schema)

    residual = res_eval.residual_for(Record(ts_day))
    assert residual == pred

    residual = res_eval.residual_for(Record(ts_day + 3))  # type: ignore
    assert residual == AlwaysFalse()


def test_not_in() -> None:
    schema = Schema(NestedField(50, "dateint", IntegerType()), NestedField(51, "hour", IntegerType()))

    spec = PartitionSpec(PartitionField(50, 1050, IdentityTransform(), "dateint_part"))

    predicate = NotIn("dateint", [20170815, 20170816, 20170817])

    res_eval = residual_evaluator_of(spec=spec, expr=predicate, case_sensitive=True, schema=schema)

    residual = res_eval.residual_for(Record(20180815))
    assert residual == AlwaysTrue()

    residual = res_eval.residual_for(Record(20170815))
    assert residual == AlwaysFalse()


def test_is_nan() -> None:
    schema = Schema(NestedField(50, "double", DoubleType()), NestedField(51, "hour", IntegerType()))

    spec = PartitionSpec(PartitionField(50, 1050, IdentityTransform(), "double_part"))

    predicate = IsNaN("double")

    res_eval = residual_evaluator_of(spec=spec, expr=predicate, case_sensitive=True, schema=schema)

    residual = res_eval.residual_for(Record(float("nan")))
    assert residual == AlwaysTrue()

    residual = res_eval.residual_for(Record(2))
    assert residual == AlwaysFalse()


def test_is_not_nan() -> None:
    schema = Schema(NestedField(50, "double", DoubleType()), NestedField(51, "float", FloatType()))

    spec = PartitionSpec(PartitionField(50, 1050, IdentityTransform(), "double_part"))

    predicate = NotNaN("double")

    res_eval = residual_evaluator_of(spec=spec, expr=predicate, case_sensitive=True, schema=schema)

    residual = res_eval.residual_for(Record(None))
    assert residual == predicate

    residual = res_eval.residual_for(Record(float("nan")))
    assert residual == AlwaysFalse()

    residual = res_eval.residual_for(Record(2))
    assert residual == AlwaysTrue()

    spec = PartitionSpec(PartitionField(51, 1051, IdentityTransform(), "float_part"))

    predicate = NotNaN("float")

    res_eval = residual_evaluator_of(spec=spec, expr=predicate, case_sensitive=True, schema=schema)

    residual = res_eval.residual_for(Record(None))
    assert residual == predicate

    residual = res_eval.residual_for(Record(float("nan")))
    assert residual == AlwaysFalse()

    residual = res_eval.residual_for(Record(2))
    assert residual == AlwaysTrue()


def test_not_in_timestamp() -> None:
    schema = Schema(NestedField(50, "ts", TimestampType()), NestedField(51, "dateint", IntegerType()))

    spec = PartitionSpec(PartitionField(50, 1000, DayTransform(), "ts_part"))

    date_20191201 = literal("2019-12-01T00:00:00").to(TimestampType()).value
    date_20191202 = literal("2019-12-02T00:00:00").to(TimestampType()).value

    day = DayTransform().transform(TimestampType())
    ts_day = day(date_20191201)  # type: ignore

    pred = NotIn("ts", [date_20191202, date_20191201])

    res_eval = residual_evaluator_of(spec=spec, expr=pred, case_sensitive=True, schema=schema)

    residual = res_eval.residual_for(Record(ts_day))
    assert residual == pred
    ts_day += 3  # type: ignore
    residual = res_eval.residual_for(Record(ts_day))
    assert residual == AlwaysTrue()


def test_starts_with() -> None:
    schema = Schema(NestedField(1, "x", StringType()))
    spec = PartitionSpec(PartitionField(1, 1001, IdentityTransform(), "x_part"))

    predicate = StartsWith("x", "a")
    res_eval = residual_evaluator_of(spec=spec, expr=predicate, case_sensitive=True, schema=schema)

    assert res_eval.residual_for(Record("bb")) == AlwaysFalse()
    assert res_eval.residual_for(Record("abc")) == AlwaysTrue()
    assert res_eval.residual_for(Record("a")) == AlwaysTrue()
    assert res_eval.residual_for(Record("zoo")) == AlwaysFalse()


def test_not_starts_with() -> None:
    schema = Schema(NestedField(1, "x", StringType()))
    spec = PartitionSpec(PartitionField(1, 1001, IdentityTransform(), "x_part"))

    predicate = NotStartsWith("x", "a")
    res_eval = residual_evaluator_of(spec=spec, expr=predicate, case_sensitive=True, schema=schema)

    assert res_eval.residual_for(Record("bb")) == AlwaysTrue()
    assert res_eval.residual_for(Record("abc")) == AlwaysFalse()
    assert res_eval.residual_for(Record("a")) == AlwaysFalse()
    assert res_eval.residual_for(Record("zoo")) == AlwaysTrue()


def test_null_partition_value_only_decides_null_checks() -> None:
    schema = Schema(NestedField(1, "x", StringType(), required=False))
    identity = PartitionSpec(PartitionField(1, 1001, IdentityTransform(), "x_part"))
    bucket = PartitionSpec(PartitionField(1, 1001, BucketTransform(4), "x_bucket"))

    for spec in [identity, bucket]:
        for predicate in [NotEqualTo("x", "a"), Not(EqualTo("x", "a")), NotIn("x", ["a", "c"]), NotStartsWith("x", "a")]:
            res_eval = residual_evaluator_of(spec=spec, expr=predicate, case_sensitive=True, schema=schema)
            assert res_eval.residual_for(Record(None)) != AlwaysTrue(), (spec, predicate)

        assert (
            residual_evaluator_of(spec=spec, expr=IsNull("x"), case_sensitive=True, schema=schema).residual_for(Record(None))
            == AlwaysTrue()
        )
        assert (
            residual_evaluator_of(spec=spec, expr=NotNull("x"), case_sensitive=True, schema=schema).residual_for(Record(None))
            == AlwaysFalse()
        )


def test_residual_evaluator_identity_partition_signed_zero_in() -> None:
    for field_type in (FloatType(), DoubleType()):
        schema = Schema(NestedField(1, "f", field_type, required=False))
        spec = PartitionSpec(PartitionField(1, 1001, IdentityTransform(), "f_part"))

        pos_zero = Record(0.0)
        assert (
            residual_evaluator_of(spec=spec, expr=In("f", [-0.0, 1.0]), case_sensitive=True, schema=schema).residual_for(pos_zero)
            == AlwaysFalse()
        )
        assert (
            residual_evaluator_of(spec=spec, expr=NotIn("f", [-0.0, 1.0]), case_sensitive=True, schema=schema).residual_for(
                pos_zero
            )
            == AlwaysTrue()
        )
        assert (
            residual_evaluator_of(spec=spec, expr=In("f", [0.0, 1.0]), case_sensitive=True, schema=schema).residual_for(pos_zero)
            == AlwaysTrue()
        )
        assert (
            residual_evaluator_of(spec=spec, expr=NotIn("f", [0.0, 1.0]), case_sensitive=True, schema=schema).residual_for(
                pos_zero
            )
            == AlwaysFalse()
        )
        assert (
            residual_evaluator_of(spec=spec, expr=In("f", [-0.0, 0.0, 5.0]), case_sensitive=True, schema=schema).residual_for(
                pos_zero
            )
            == AlwaysTrue()
        )
        assert (
            residual_evaluator_of(spec=spec, expr=NotIn("f", [-0.0, 0.0, 5.0]), case_sensitive=True, schema=schema).residual_for(
                pos_zero
            )
            == AlwaysFalse()
        )

        neg_zero = Record(-0.0)
        assert (
            residual_evaluator_of(spec=spec, expr=In("f", [0.0, 1.0]), case_sensitive=True, schema=schema).residual_for(neg_zero)
            == AlwaysFalse()
        )
        assert (
            residual_evaluator_of(spec=spec, expr=NotIn("f", [0.0, 1.0]), case_sensitive=True, schema=schema).residual_for(
                neg_zero
            )
            == AlwaysTrue()
        )
        assert (
            residual_evaluator_of(spec=spec, expr=In("f", [-0.0, 1.0]), case_sensitive=True, schema=schema).residual_for(neg_zero)
            == AlwaysTrue()
        )
        assert (
            residual_evaluator_of(spec=spec, expr=NotIn("f", [-0.0, 1.0]), case_sensitive=True, schema=schema).residual_for(
                neg_zero
            )
            == AlwaysFalse()
        )
        assert (
            residual_evaluator_of(spec=spec, expr=In("f", [-0.0, 0.0, 5.0]), case_sensitive=True, schema=schema).residual_for(
                neg_zero
            )
            == AlwaysTrue()
        )
        assert (
            residual_evaluator_of(spec=spec, expr=NotIn("f", [-0.0, 0.0, 5.0]), case_sensitive=True, schema=schema).residual_for(
                neg_zero
            )
            == AlwaysFalse()
        )
