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
from collections.abc import Iterator, Mapping
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime
from threading import Event
from typing import Any
from unittest.mock import patch
from uuid import uuid4

import pyarrow as pa
import pytest

from pyiceberg.catalog import Catalog
from pyiceberg.conversions import to_bytes
from pyiceberg.expressions import (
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
    LiteralPredicate,
    Not,
    NotEqualTo,
    NotIn,
    NotNaN,
    NotNull,
    NotStartsWith,
    Or,
    StartsWith,
)
from pyiceberg.expressions.visitors import (
    IN_PREDICATE_LIMIT,
    ROWS_CANNOT_MATCH,
    ROWS_MIGHT_MATCH,
    ROWS_MIGHT_NOT_MATCH,
    ROWS_MUST_MATCH,
    _InclusiveMetricsEvaluator,
    _StrictMetricsEvaluator,
)
from pyiceberg.io.pyarrow import _dataframe_to_data_files
from pyiceberg.manifest import DataFile, FileFormat
from pyiceberg.schema import Schema
from pyiceberg.typedef import Record
from pyiceberg.types import (
    BinaryType,
    DateType,
    DoubleType,
    FloatType,
    IcebergType,
    IntegerType,
    LongType,
    NestedField,
    PrimitiveType,
    StringType,
    StructType,
    TimestampNanoType,
    TimestampType,
    TimestamptzNanoType,
)

INT_MIN_VALUE = 30
INT_MAX_VALUE = 79


def _to_byte_buffer(field_type: IcebergType, val: Any) -> bytes:
    if not isinstance(field_type, PrimitiveType):
        raise ValueError(f"Expected a PrimitiveType, got: {type(field_type)}")
    result = to_bytes(field_type, val)
    assert result is not None
    return result


INT_MIN = _to_byte_buffer(IntegerType(), INT_MIN_VALUE)
INT_MAX = _to_byte_buffer(IntegerType(), INT_MAX_VALUE)

STRING_MIN = _to_byte_buffer(StringType(), "a")
STRING_MAX = _to_byte_buffer(StringType(), "z")


class BlockingBounds(Mapping[int, bytes]):
    """Pause one metrics evaluation while another runs to detect shared state between calls."""

    def __init__(self, value: bytes, first_read: Event, release_first_read: Event) -> None:
        self.value = value
        self.first_read = first_read
        self.release_first_read = release_first_read

    def __getitem__(self, field_id: int) -> bytes:
        if field_id != 1:
            raise KeyError(field_id)
        self.first_read.set()
        if not self.release_first_read.wait(timeout=5):
            raise TimeoutError("Timed out waiting to interleave metrics evaluations")
        return self.value

    def __iter__(self) -> Iterator[int]:
        return iter((1,))

    def __len__(self) -> int:
        return 1


def _single_value_metrics_file(
    value: int,
    *,
    record_count: int = 100,
    lower_bounds: Mapping[int, bytes] | None = None,
    upper_bounds: Mapping[int, bytes] | None = None,
) -> DataFile:
    value_bytes = _to_byte_buffer(LongType(), value)
    return DataFile.from_args(
        file_path=f"file-{value}.parquet",
        file_format=FileFormat.PARQUET,
        partition=Record(),
        record_count=record_count,
        file_size_in_bytes=1,
        value_counts={1: record_count},
        null_value_counts={1: 0},
        nan_value_counts={1: 0},
        lower_bounds=lower_bounds if lower_bounds is not None else {1: value_bytes},
        upper_bounds=upper_bounds if upper_bounds is not None else {1: value_bytes},
    )


@pytest.fixture
def schema_data_file() -> Schema:
    return Schema(
        NestedField(1, "id", IntegerType(), required=True),
        NestedField(2, "no_stats", IntegerType(), required=False),
        NestedField(3, "required", StringType(), required=True),
        NestedField(4, "all_nulls", StringType(), required=False),
        NestedField(5, "some_nulls", StringType(), required=False),
        NestedField(6, "no_nulls", StringType(), required=False),
        NestedField(7, "all_nans", DoubleType(), required=False),
        NestedField(8, "some_nans", FloatType(), required=False),
        NestedField(9, "no_nans", FloatType(), required=False),
        NestedField(10, "all_nulls_double", DoubleType(), required=False),
        NestedField(11, "all_nans_v1_stats", FloatType(), required=False),
        NestedField(12, "nan_and_null_only", DoubleType(), required=False),
        NestedField(13, "no_nan_stats", DoubleType(), required=False),
        NestedField(14, "some_empty", StringType(), required=False),
    )


@pytest.fixture
def data_file() -> DataFile:
    return DataFile.from_args(
        file_path="file_1.parquet",
        file_format=FileFormat.PARQUET,
        partition={},
        record_count=50,
        file_size_in_bytes=3,
        value_counts={
            4: 50,
            5: 50,
            6: 50,
            7: 50,
            8: 50,
            9: 50,
            10: 50,
            11: 50,
            12: 50,
            13: 50,
            14: 50,
        },
        null_value_counts={4: 50, 5: 10, 6: 0, 10: 50, 11: 0, 12: 1, 14: 8},
        nan_value_counts={
            7: 50,
            8: 10,
            9: 0,
        },
        lower_bounds={
            1: to_bytes(IntegerType(), INT_MIN_VALUE),
            11: to_bytes(FloatType(), float("nan")),
            12: to_bytes(DoubleType(), float("nan")),
            14: to_bytes(StringType(), ""),
        },
        upper_bounds={
            1: to_bytes(IntegerType(), INT_MAX_VALUE),
            11: to_bytes(FloatType(), float("nan")),
            12: to_bytes(DoubleType(), float("nan")),
            14: to_bytes(StringType(), "房东整租霍营小区二层两居室"),
        },
    )


@pytest.fixture
def data_file_2() -> DataFile:
    return DataFile.from_args(
        file_path="file_2.parquet",
        file_format=FileFormat.PARQUET,
        partition={},
        record_count=50,
        file_size_in_bytes=3,
        value_counts={3: 20},
        null_value_counts={3: 2},
        nan_value_counts=None,
        lower_bounds={3: to_bytes(StringType(), "aa")},
        upper_bounds={3: to_bytes(StringType(), "dC")},
    )


@pytest.fixture
def data_file_3() -> DataFile:
    return DataFile.from_args(
        file_path="file_3.parquet",
        file_format=FileFormat.PARQUET,
        partition={},
        record_count=50,
        file_size_in_bytes=3,
        value_counts={3: 20},
        null_value_counts={3: 2},
        nan_value_counts=None,
        lower_bounds={3: to_bytes(StringType(), "1str1")},
        upper_bounds={3: to_bytes(StringType(), "3str3")},
    )


@pytest.fixture
def data_file_4() -> DataFile:
    return DataFile.from_args(
        file_path="file_4.parquet",
        file_format=FileFormat.PARQUET,
        partition={},
        record_count=50,
        file_size_in_bytes=3,
        value_counts={3: 20},
        null_value_counts={3: 2},
        nan_value_counts=None,
        lower_bounds={3: to_bytes(StringType(), "abc")},
        upper_bounds={3: to_bytes(StringType(), "イロハニホヘト")},
    )


@pytest.fixture
def data_file_5() -> DataFile:
    return DataFile.from_args(
        file_path="file_5.parquet",
        file_format=FileFormat.PARQUET,
        partition={},
        record_count=50,
        file_size_in_bytes=3,
        value_counts={3: 50},
        null_value_counts={3: 0},
        nan_value_counts=None,
        lower_bounds={3: to_bytes(StringType(), "abc")},
        upper_bounds={3: to_bytes(StringType(), "abcdefghi")},
    )


@pytest.fixture
def data_file_6() -> DataFile:
    return DataFile.from_args(
        file_path="file_6.parquet",
        file_format=FileFormat.PARQUET,
        partition={},
        record_count=50,
        file_size_in_bytes=3,
        value_counts={3: 50},
        null_value_counts=None,
        nan_value_counts=None,
        lower_bounds={3: to_bytes(StringType(), "abc")},
        upper_bounds={3: to_bytes(StringType(), "abcdefghi")},
    )


def test_all_null(schema_data_file: Schema, data_file: DataFile) -> None:
    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotNull("all_nulls")).eval(data_file)
    assert not should_read, "Should skip: no non-null value in all null column"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, LessThan("all_nulls", "a")).eval(data_file)
    assert not should_read, "Should skip: lessThan on all null column"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, LessThanOrEqual("all_nulls", "a")).eval(data_file)
    assert not should_read, "Should skip: lessThanOrEqual on all null column"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, GreaterThan("all_nulls", "a")).eval(data_file)
    assert not should_read, "Should skip: greaterThan on all null column"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, GreaterThanOrEqual("all_nulls", "a")).eval(data_file)
    assert not should_read, "Should skip: greaterThanOrEqual on all null column"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, EqualTo("all_nulls", "a")).eval(data_file)
    assert not should_read, "Should skip: equal on all null column"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotNull("some_nulls")).eval(data_file)
    assert should_read, "Should read: column with some nulls contains a non-null value"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotNull("no_nulls")).eval(data_file)
    assert should_read, "Should read: non-null column contains a non-null value"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, StartsWith("all_nulls", "asad")).eval(data_file)
    assert not should_read, "Should skip: startsWith on all null column"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotStartsWith("all_nulls", "asad")).eval(data_file)
    assert should_read, "Should read: notStartsWith on all null column"


def test_no_nulls(schema_data_file: Schema, data_file: DataFile) -> None:
    should_read = _InclusiveMetricsEvaluator(schema_data_file, IsNull("all_nulls")).eval(data_file)
    assert should_read, "Should read: at least one null value in all null column"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, IsNull("some_nulls")).eval(data_file)
    assert should_read, "Should read: column with some nulls contains a null value"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, IsNull("no_nulls")).eval(data_file)
    assert not should_read, "Should skip: non-null column contains no null values"


def test_is_nan(schema_data_file: Schema, data_file: DataFile) -> None:
    should_read = _InclusiveMetricsEvaluator(schema_data_file, IsNaN("all_nans")).eval(data_file)
    assert should_read, "Should read: at least one nan value in all nan column"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, IsNaN("some_nans")).eval(data_file)
    assert should_read, "Should read: at least one nan value in some nan column"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, IsNaN("no_nans")).eval(data_file)
    assert not should_read, "Should skip: no-nans column contains no nan values"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, IsNaN("all_nulls_double")).eval(data_file)
    assert not should_read, "Should skip: all-null column doesn't contain nan value"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, IsNaN("no_nan_stats")).eval(data_file)
    assert should_read, "Should read: no guarantee on if contains nan value without nan stats"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, IsNaN("all_nans_v1_stats")).eval(data_file)
    assert should_read, "Should read: at least one nan value in all nan column"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, IsNaN("nan_and_null_only")).eval(data_file)
    assert should_read, "Should read: at least one nan value in nan and nulls only column"


def test_not_nan(schema_data_file: Schema, data_file: DataFile) -> None:
    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotNaN("all_nans")).eval(data_file)
    assert not should_read, "Should skip: column with all nans will not contain non-nan"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotNaN("some_nans")).eval(data_file)
    assert should_read, "Should read: at least one non-nan value in some nan column"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotNaN("no_nans")).eval(data_file)
    assert should_read, "Should read: at least one non-nan value in no nan column"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotNaN("all_nulls_double")).eval(data_file)
    assert should_read, "Should read: at least one non-nan value in all null column"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotNaN("no_nan_stats")).eval(data_file)
    assert should_read, "Should read: no guarantee on if contains nan value without nan stats"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotNaN("all_nans_v1_stats")).eval(data_file)
    assert should_read, "Should read: no guarantee on if contains nan value without nan stats"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotNaN("nan_and_null_only")).eval(data_file)
    assert should_read, "Should read: at least one null value in nan and nulls only column"


def test_required_column(schema_data_file: Schema, data_file: DataFile) -> None:
    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotNull("required")).eval(data_file)
    assert should_read, "Should read: required columns are always non-null"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, IsNull("required")).eval(data_file)
    assert not should_read, "Should skip: required columns are always non-null"


def test_missing_column(schema_data_file: Schema, data_file: DataFile) -> None:
    with pytest.raises(ValueError) as exc_info:
        _ = _InclusiveMetricsEvaluator(schema_data_file, LessThan("missing", 22)).eval(data_file)

    assert str(exc_info.value) == "Could not find field with name missing, case_sensitive=True"


def test_missing_stats() -> None:
    no_stats_schema = Schema(
        NestedField(2, "no_stats", DoubleType(), required=False),
    )

    no_stats_file = DataFile.from_args(
        file_path="file_1.parquet",
        file_format=FileFormat.PARQUET,
        partition=Record(),
        record_count=50,
        value_counts=None,
        null_value_counts=None,
        nan_value_counts=None,
        lower_bounds=None,
        upper_bounds=None,
    )

    expressions: list[BooleanExpression] = [
        LessThan("no_stats", 5),
        LessThanOrEqual("no_stats", 30),
        EqualTo("no_stats", 70),
        GreaterThan("no_stats", 78),
        GreaterThanOrEqual("no_stats", 90),
        NotEqualTo("no_stats", 101),
        IsNull("no_stats"),
        NotNull("no_stats"),
        IsNaN("no_stats"),
        NotNaN("no_stats"),
    ]

    for expression in expressions:
        should_read = _InclusiveMetricsEvaluator(no_stats_schema, expression).eval(no_stats_file)
        assert should_read, f"Should read when stats are missing for: {expression}"


def test_zero_record_file_stats(schema_data_file: Schema) -> None:
    zero_record_data_file = DataFile.from_args(
        file_path="file_1.parquet", file_format=FileFormat.PARQUET, partition=Record(), record_count=0
    )

    expressions: list[BooleanExpression] = [
        LessThan("no_stats", 5),
        LessThanOrEqual("no_stats", 30),
        EqualTo("no_stats", 70),
        GreaterThan("no_stats", 78),
        GreaterThanOrEqual("no_stats", 90),
        NotEqualTo("no_stats", 101),
        IsNull("no_stats"),
        NotNull("no_stats"),
        IsNaN("no_stats"),
        NotNaN("no_stats"),
    ]

    for expression in expressions:
        should_read = _InclusiveMetricsEvaluator(schema_data_file, expression).eval(zero_record_data_file)
        assert not should_read, f"Should skip a datafile without records: {expression}"


def test_not(schema_data_file: Schema, data_file: DataFile) -> None:
    should_read = _InclusiveMetricsEvaluator(schema_data_file, Not(LessThan("id", INT_MIN_VALUE - 25))).eval(data_file)
    assert should_read, "Should read: not(false)"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, Not(GreaterThan("id", INT_MIN_VALUE - 25))).eval(data_file)
    assert not should_read, "Should skip: not(true)"


def test_and(schema_data_file: Schema, data_file: DataFile) -> None:
    should_read = _InclusiveMetricsEvaluator(
        schema_data_file, And(LessThan("id", INT_MIN_VALUE - 25), GreaterThanOrEqual("id", INT_MIN_VALUE - 30))
    ).eval(data_file)
    assert not should_read, "Should skip: and(false, true)"

    should_read = _InclusiveMetricsEvaluator(
        schema_data_file, And(LessThan("id", INT_MIN_VALUE - 25), GreaterThanOrEqual("id", INT_MIN_VALUE + 1))
    ).eval(data_file)
    assert not should_read, "Should skip: and(false, false)"

    should_read = _InclusiveMetricsEvaluator(
        schema_data_file, And(GreaterThan("id", INT_MIN_VALUE - 25), LessThanOrEqual("id", INT_MIN_VALUE))
    ).eval(data_file)
    assert should_read, "Should read: and(true, true)"


def test_or(schema_data_file: Schema, data_file: DataFile) -> None:
    should_read = _InclusiveMetricsEvaluator(
        schema_data_file, Or(LessThan("id", INT_MIN_VALUE - 25), GreaterThanOrEqual("id", INT_MAX_VALUE + 1))
    ).eval(data_file)
    assert not should_read, "Should skip: or(false, false)"

    should_read = _InclusiveMetricsEvaluator(
        schema_data_file, Or(LessThan("id", INT_MIN_VALUE - 25), GreaterThanOrEqual("id", INT_MAX_VALUE - 19))
    ).eval(data_file)
    assert should_read, "Should read: or(false, true)"


def test_integer_lt(schema_data_file: Schema, data_file: DataFile) -> None:
    should_read = _InclusiveMetricsEvaluator(schema_data_file, LessThan("id", INT_MIN_VALUE - 25)).eval(data_file)
    assert not should_read, "Should not read: id range below lower bound (5 < 30)"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, LessThan("id", INT_MIN_VALUE)).eval(data_file)
    assert not should_read, "Should not read: id range below lower bound (30 is not < 30)"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, LessThan("id", INT_MIN_VALUE + 1)).eval(data_file)
    assert should_read, "Should read: one possible id"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, LessThan("id", INT_MAX_VALUE)).eval(data_file)
    assert should_read, "Should read: may possible ids"


def test_integer_lt_eq(schema_data_file: Schema, data_file: DataFile) -> None:
    should_read = _InclusiveMetricsEvaluator(schema_data_file, LessThanOrEqual("id", INT_MIN_VALUE - 25)).eval(data_file)
    assert not should_read, "Should not read: id range below lower bound (5 < 30)"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, LessThanOrEqual("id", INT_MIN_VALUE - 1)).eval(data_file)
    assert not should_read, "Should not read: id range below lower bound (30 is not < 30)"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, LessThanOrEqual("id", INT_MIN_VALUE)).eval(data_file)
    assert should_read, "Should read: one possible id"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, LessThanOrEqual("id", INT_MAX_VALUE)).eval(data_file)
    assert should_read, "Should read: may possible ids"


def test_integer_gt(schema_data_file: Schema, data_file: DataFile) -> None:
    should_read = _InclusiveMetricsEvaluator(schema_data_file, GreaterThan("id", INT_MAX_VALUE + 6)).eval(data_file)
    assert not should_read, "Should not read: id range above upper bound (85 < 79)"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, GreaterThan("id", INT_MAX_VALUE)).eval(data_file)
    assert not should_read, "Should not read: id range above upper bound (79 is not > 79)"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, GreaterThan("id", INT_MIN_VALUE - 1)).eval(data_file)
    assert should_read, "Should read: one possible id"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, GreaterThan("id", INT_MAX_VALUE - 4)).eval(data_file)
    assert should_read, "Should read: may possible ids"


def test_integer_gt_eq(schema_data_file: Schema, data_file: DataFile) -> None:
    should_read = _InclusiveMetricsEvaluator(schema_data_file, GreaterThanOrEqual("id", INT_MAX_VALUE + 6)).eval(data_file)
    assert not should_read, "Should not read: id range above upper bound (85 < 79)"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, GreaterThanOrEqual("id", INT_MAX_VALUE + 1)).eval(data_file)
    assert not should_read, "Should not read: id range above upper bound (80 > 79)"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, GreaterThanOrEqual("id", INT_MAX_VALUE)).eval(data_file)
    assert should_read, "Should read: one possible id"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, GreaterThanOrEqual("id", INT_MAX_VALUE - 4)).eval(data_file)
    assert should_read, "Should read: may possible ids"


def test_integer_eq(schema_data_file: Schema, data_file: DataFile) -> None:
    should_read = _InclusiveMetricsEvaluator(schema_data_file, EqualTo("id", INT_MIN_VALUE - 25)).eval(data_file)
    assert not should_read, "Should not read: id below lower bound"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, EqualTo("id", INT_MIN_VALUE - 1)).eval(data_file)
    assert not should_read, "Should not read: id below lower bound"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, EqualTo("id", INT_MIN_VALUE)).eval(data_file)
    assert should_read, "Should read: id equal to lower bound"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, EqualTo("id", INT_MAX_VALUE - 4)).eval(data_file)
    assert should_read, "Should read: id between lower and upper bounds"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, EqualTo("id", INT_MAX_VALUE)).eval(data_file)
    assert should_read, "Should read: id equal to upper bound"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, EqualTo("id", INT_MAX_VALUE + 1)).eval(data_file)
    assert not should_read, "Should not read: id above upper bound"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, EqualTo("id", INT_MAX_VALUE + 6)).eval(data_file)
    assert not should_read, "Should not read: id above upper bound"


def test_integer_not_eq(schema_data_file: Schema, data_file: DataFile) -> None:
    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotEqualTo("id", INT_MIN_VALUE - 25)).eval(data_file)
    assert should_read, "Should read: id below lower bound"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotEqualTo("id", INT_MIN_VALUE - 1)).eval(data_file)
    assert should_read, "Should read: id below lower bound"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotEqualTo("id", INT_MIN_VALUE)).eval(data_file)
    assert should_read, "Should read: id equal to lower bound"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotEqualTo("id", INT_MAX_VALUE - 4)).eval(data_file)
    assert should_read, "Should read: id between lower and upper bounds"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotEqualTo("id", INT_MAX_VALUE)).eval(data_file)
    assert should_read, "Should read: id equal to upper bound"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotEqualTo("id", INT_MAX_VALUE + 1)).eval(data_file)
    assert should_read, "Should read: id above upper bound"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotEqualTo("id", INT_MAX_VALUE + 6)).eval(data_file)
    assert should_read, "Should read: id above upper bound"


def test_integer_not_eq_rewritten(schema_data_file: Schema, data_file: DataFile) -> None:
    should_read = _InclusiveMetricsEvaluator(schema_data_file, Not(EqualTo("id", INT_MIN_VALUE - 25))).eval(data_file)
    assert should_read, "Should read: id below lower bound"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, Not(EqualTo("id", INT_MIN_VALUE - 1))).eval(data_file)
    assert should_read, "Should read: id below lower bound"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, Not(EqualTo("id", INT_MIN_VALUE))).eval(data_file)
    assert should_read, "Should read: id equal to lower bound"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, Not(EqualTo("id", INT_MAX_VALUE - 4))).eval(data_file)
    assert should_read, "Should read: id between lower and upper bounds"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, Not(EqualTo("id", INT_MAX_VALUE))).eval(data_file)
    assert should_read, "Should read: id equal to upper bound"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, Not(EqualTo("id", INT_MAX_VALUE + 1))).eval(data_file)
    assert should_read, "Should read: id above upper bound"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, Not(EqualTo("id", INT_MAX_VALUE + 6))).eval(data_file)
    assert should_read, "Should read: id above upper bound"


def test_integer_case_insensitive_not_eq_rewritten(schema_data_file: Schema, data_file: DataFile) -> None:
    should_read = _InclusiveMetricsEvaluator(schema_data_file, Not(EqualTo("ID", INT_MIN_VALUE - 25)), case_sensitive=False).eval(
        data_file
    )
    assert should_read, "Should read: id below lower bound"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, Not(EqualTo("ID", INT_MIN_VALUE - 1)), case_sensitive=False).eval(
        data_file
    )
    assert should_read, "Should read: id below lower bound"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, Not(EqualTo("ID", INT_MIN_VALUE)), case_sensitive=False).eval(
        data_file
    )
    assert should_read, "Should read: id equal to lower bound"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, Not(EqualTo("ID", INT_MAX_VALUE - 4)), case_sensitive=False).eval(
        data_file
    )
    assert should_read, "Should read: id between lower and upper bounds"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, Not(EqualTo("ID", INT_MAX_VALUE)), case_sensitive=False).eval(
        data_file
    )
    assert should_read, "Should read: id equal to upper bound"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, Not(EqualTo("ID", INT_MAX_VALUE + 1)), case_sensitive=False).eval(
        data_file
    )
    assert should_read, "Should read: id above upper bound"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, Not(EqualTo("ID", INT_MAX_VALUE + 6)), case_sensitive=False).eval(
        data_file
    )
    assert should_read, "Should read: id above upper bound"


def test_missing_column_case_sensitive(schema_data_file: Schema, data_file: DataFile) -> None:
    with pytest.raises(ValueError) as exc_info:
        _ = _InclusiveMetricsEvaluator(schema_data_file, LessThan("ID", 22), case_sensitive=True).eval(data_file)

    assert str(exc_info.value) == "Could not find field with name ID, case_sensitive=True"


def test_integer_in(schema_data_file: Schema, data_file: DataFile) -> None:
    should_read = _InclusiveMetricsEvaluator(schema_data_file, In("id", {INT_MIN_VALUE - 25, INT_MIN_VALUE - 24})).eval(data_file)
    assert not should_read, "Should not read: id below lower bound (5 < 30, 6 < 30)"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, In("id", {INT_MIN_VALUE - 2, INT_MIN_VALUE - 1})).eval(data_file)
    assert not should_read, "Should not read: id below lower bound (28 < 30, 29 < 30)"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, In("id", {INT_MIN_VALUE - 1, INT_MIN_VALUE})).eval(data_file)
    assert should_read, "Should read: id equal to lower bound (30 == 30)"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, In("id", {INT_MAX_VALUE - 4, INT_MAX_VALUE - 3})).eval(data_file)
    assert should_read, "Should read: id between lower and upper bounds (30 < 75 < 79, 30 < 76 < 79)"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, In("id", {INT_MAX_VALUE, INT_MAX_VALUE + 1})).eval(data_file)
    assert should_read, "Should read: id equal to upper bound (79 == 79)"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, In("id", {INT_MAX_VALUE + 1, INT_MAX_VALUE + 2})).eval(data_file)
    assert not should_read, "Should not read: id above upper bound (80 > 79, 81 > 79)"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, In("id", {INT_MAX_VALUE + 6, INT_MAX_VALUE + 7})).eval(data_file)
    assert not should_read, "Should not read: id above upper bound (85 > 79, 86 > 79)"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, In("all_nulls", {"abc", "def"})).eval(data_file)
    assert not should_read, "Should skip: in on all nulls column"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, In("some_nulls", {"abc", "def"})).eval(data_file)
    assert should_read, "Should read: in on some nulls column"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, In("no_nulls", {"abc", "def"})).eval(data_file)
    assert should_read, "Should read: in on no nulls column"

    ids = list(range(400))
    should_read = _InclusiveMetricsEvaluator(schema_data_file, In("id", ids)).eval(data_file)
    assert should_read, "Should read: large in expression"


def test_integer_in_above_limit(schema_data_file: Schema, data_file: DataFile) -> None:
    below_lower = set(range(INT_MIN_VALUE - IN_PREDICATE_LIMIT - 1, INT_MIN_VALUE))
    should_read = _InclusiveMetricsEvaluator(schema_data_file, In("id", below_lower)).eval(data_file)
    assert not should_read, "Should not read: id below lower bound (max 29 < 30)"

    above_upper = set(range(INT_MAX_VALUE + 1, INT_MAX_VALUE + IN_PREDICATE_LIMIT + 2))
    should_read = _InclusiveMetricsEvaluator(schema_data_file, In("id", above_upper)).eval(data_file)
    assert not should_read, "Should not read: id above upper bound (min 80 > 79)"

    equal_lower = set(range(INT_MIN_VALUE - IN_PREDICATE_LIMIT, INT_MIN_VALUE + 1))
    should_read = _InclusiveMetricsEvaluator(schema_data_file, In("id", equal_lower)).eval(data_file)
    assert should_read, "Should read: id equal to lower bound (max 30 == 30)"

    equal_upper = set(range(INT_MAX_VALUE, INT_MAX_VALUE + IN_PREDICATE_LIMIT + 1))
    should_read = _InclusiveMetricsEvaluator(schema_data_file, In("id", equal_upper)).eval(data_file)
    assert should_read, "Should read: id equal to upper bound (min 79 == 79)"

    straddle = set(range(INT_MIN_VALUE - IN_PREDICATE_LIMIT, INT_MAX_VALUE + 2))
    should_read = _InclusiveMetricsEvaluator(schema_data_file, In("id", straddle)).eval(data_file)
    assert should_read, "Should read: id range overlaps bounds"

    outside_both = {*range(INT_MIN_VALUE - IN_PREDICATE_LIMIT, INT_MIN_VALUE), INT_MAX_VALUE + 1}
    should_read = _InclusiveMetricsEvaluator(schema_data_file, In("id", outside_both)).eval(data_file)
    assert not should_read, "Should not read: no id between lower and upper bounds"

    should_read = _InclusiveMetricsEvaluator(
        schema_data_file, In("all_nulls", {str(i) for i in range(IN_PREDICATE_LIMIT + 1)})
    ).eval(data_file)
    assert not should_read, "Should skip: in on all nulls column"


def test_integer_in_at_limit(schema_data_file: Schema, data_file: DataFile) -> None:
    below_lower = set(range(INT_MIN_VALUE - IN_PREDICATE_LIMIT, INT_MIN_VALUE))
    should_read = _InclusiveMetricsEvaluator(schema_data_file, In("id", below_lower)).eval(data_file)
    assert not should_read, "Should not read: id below lower bound (max 29 < 30)"

    outside_both = {*range(INT_MIN_VALUE - IN_PREDICATE_LIMIT + 1, INT_MIN_VALUE), INT_MAX_VALUE + 1}
    should_read = _InclusiveMetricsEvaluator(schema_data_file, In("id", outside_both)).eval(data_file)
    assert not should_read, "Should not read: no id between lower and upper bounds"


def test_inclusive_in_reuses_evaluator_and_handles_partial_bounds(schema_data_file: Schema) -> None:
    def _file_with_bounds(lower: int | None, upper: int | None) -> DataFile:
        return DataFile.from_args(
            file_path="file.parquet",
            file_format=FileFormat.PARQUET,
            partition=Record(),
            record_count=10,
            file_size_in_bytes=100,
            value_counts={1: 10},
            null_value_counts={1: 0},
            lower_bounds={1: _to_byte_buffer(IntegerType(), lower)} if lower is not None else {},
            upper_bounds={1: _to_byte_buffer(IntegerType(), upper)} if upper is not None else {},
        )

    with patch("pyiceberg.expressions.visitors.sorted", wraps=sorted, create=True) as mock_sorted:
        evaluator = _InclusiveMetricsEvaluator(
            schema_data_file,
            Or(In("id", {10, 50, 90}), In("id", {200, 300})),
        )
        assert mock_sorted.call_count == 2, "Each In predicate should be sorted once at evaluator init"

        assert not evaluator.eval(_file_with_bounds(0, 9)), "All literals above upper bound"
        assert evaluator.eval(_file_with_bounds(10, 20)), "Matches lower bound"
        assert not evaluator.eval(_file_with_bounds(11, 49)), "Literals straddle bounds with no overlap"
        assert evaluator.eval(_file_with_bounds(40, 60)), "Matches interior literal"
        assert evaluator.eval(_file_with_bounds(250, 300)), "Matches second In branch in Or"
        assert not evaluator.eval(_file_with_bounds(301, 400)), "All literals below lower bound"
        # Only upper bound present
        assert not evaluator.eval(_file_with_bounds(None, 9)), "Smallest literal > upper bound"
        assert evaluator.eval(_file_with_bounds(None, 10)), "Smallest literal == upper bound"
        # Only lower bound present
        assert evaluator.eval(_file_with_bounds(300, None)), "Largest literal == lower bound"
        assert not evaluator.eval(_file_with_bounds(301, None)), "Largest literal < lower bound"
        # Neither bound present
        assert evaluator.eval(_file_with_bounds(None, None)), "No bounds cannot prune"

        assert mock_sorted.call_count == 2, "Cached sorted literals should be reused across eval() calls"


def test_integer_not_in(schema_data_file: Schema, data_file: DataFile) -> None:
    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotIn("id", {INT_MIN_VALUE - 25, INT_MIN_VALUE - 24})).eval(
        data_file
    )
    assert should_read, "Should read: id below lower bound (5 < 30, 6 < 30)"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotIn("id", {INT_MIN_VALUE - 2, INT_MIN_VALUE - 1})).eval(
        data_file
    )
    assert should_read, "Should read: id below lower bound (28 < 30, 29 < 30)"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotIn("id", {INT_MIN_VALUE - 1, INT_MIN_VALUE})).eval(data_file)
    assert should_read, "Should read: id equal to lower bound (30 == 30)"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotIn("id", {INT_MAX_VALUE - 4, INT_MAX_VALUE - 3})).eval(
        data_file
    )
    assert should_read, "Should read: id between lower and upper bounds (30 < 75 < 79, 30 < 76 < 79)"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotIn("id", {INT_MAX_VALUE, INT_MAX_VALUE + 1})).eval(data_file)
    assert should_read, "Should read: id equal to upper bound (79 == 79)"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotIn("id", {INT_MAX_VALUE + 1, INT_MAX_VALUE + 2})).eval(
        data_file
    )
    assert should_read, "Should read: id above upper bound (80 > 79, 81 > 79)"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotIn("id", {INT_MAX_VALUE + 6, INT_MAX_VALUE + 7})).eval(
        data_file
    )
    assert should_read, "Should read: id above upper bound (85 > 79, 86 > 79)"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotIn("all_nulls", {"abc", "def"})).eval(data_file)
    assert should_read, "Should read: notIn on all nulls column"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotIn("some_nulls", {"abc", "def"})).eval(data_file)
    assert should_read, "Should read: in on some nulls column"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotIn("no_nulls", {"abc", "def"})).eval(data_file)
    assert should_read, "Should read: in on no nulls column"


@pytest.fixture
def schema_data_file_nan() -> Schema:
    return Schema(
        NestedField(1, "all_nan", DoubleType(), required=True),
        NestedField(2, "max_nan", DoubleType(), required=True),
        NestedField(3, "min_max_nan", FloatType(), required=False),
        NestedField(4, "all_nan_null_bounds", DoubleType(), required=True),
        NestedField(5, "some_nan_correct_bounds", FloatType(), required=False),
    )


@pytest.fixture
def data_file_nan() -> DataFile:
    return DataFile.from_args(
        file_path="file.avro",
        file_format=FileFormat.PARQUET,
        partition={},
        record_count=50,
        file_size_in_bytes=3,
        column_sizes={
            1: 10,
            2: 10,
            3: 10,
            4: 10,
            5: 10,
        },
        value_counts={
            1: 10,
            2: 10,
            3: 10,
            4: 10,
            5: 10,
        },
        null_value_counts={
            1: 0,
            2: 0,
            3: 0,
            4: 0,
            5: 0,
        },
        nan_value_counts={1: 10, 4: 10, 5: 5},
        lower_bounds={
            1: to_bytes(DoubleType(), float("nan")),
            2: to_bytes(DoubleType(), 7),
            3: to_bytes(FloatType(), float("nan")),
            5: to_bytes(FloatType(), 7),
        },
        upper_bounds={
            1: to_bytes(DoubleType(), float("nan")),
            2: to_bytes(DoubleType(), float("nan")),
            3: to_bytes(FloatType(), float("nan")),
            5: to_bytes(FloatType(), 22),
        },
    )


def test_inclusive_metrics_evaluator_less_than_and_less_than_equal(schema_data_file_nan: Schema, data_file_nan: DataFile) -> None:
    operators: tuple[type[LiteralPredicate], ...] = (LessThan, LessThanOrEqual)
    for operator in operators:
        should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, operator("all_nan", 1)).eval(data_file_nan)
        assert not should_read, "Should not match: all nan column doesn't contain number"

        should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, operator("max_nan", 1)).eval(data_file_nan)
        assert not should_read, "Should not match: 1 is smaller than lower bound"

        should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, operator("max_nan", 10)).eval(data_file_nan)
        assert should_read, "Should match: 10 is larger than lower bound"

        should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, operator("min_max_nan", 1)).eval(data_file_nan)
        assert should_read, "Should match: no visibility"

        should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, operator("all_nan_null_bounds", 1)).eval(data_file_nan)
        assert not should_read, "Should not match: all nan column doesn't contain number"

        should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, operator("some_nan_correct_bounds", 1)).eval(data_file_nan)
        assert not should_read, "Should not match: 1 is smaller than lower bound"

        should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, operator("some_nan_correct_bounds", 10)).eval(
            data_file_nan
        )
        assert should_read, "Should match: 10 larger than lower bound"


def test_inclusive_metrics_evaluator_greater_than_and_greater_than_equal(
    schema_data_file_nan: Schema, data_file_nan: DataFile
) -> None:
    operators: tuple[type[LiteralPredicate], ...] = (GreaterThan, GreaterThanOrEqual)
    for operator in operators:
        should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, operator("all_nan", 1)).eval(data_file_nan)
        assert not should_read, "Should not match: all nan column doesn't contain number"

        should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, operator("max_nan", 1)).eval(data_file_nan)
        assert should_read, "Should match: upper bound is larger than 1"

        should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, operator("max_nan", 10)).eval(data_file_nan)
        assert should_read, "Should match: upper bound is larger than 10"

        should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, operator("min_max_nan", 1)).eval(data_file_nan)
        assert should_read, "Should match: no visibility"

        should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, operator("all_nan_null_bounds", 1)).eval(data_file_nan)
        assert not should_read, "Should not match: all nan column doesn't contain number"

        should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, operator("some_nan_correct_bounds", 1)).eval(data_file_nan)
        assert should_read, "Should match: 1 is smaller than upper bound"

        should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, operator("some_nan_correct_bounds", 10)).eval(
            data_file_nan
        )
        assert should_read, "Should match: 10 is smaller than upper bound"

        should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, operator("all_nan", 30)).eval(data_file_nan)
        assert not should_read, "Should not match: 30 is greater than upper bound"


def test_inclusive_metrics_evaluator_equals(schema_data_file_nan: Schema, data_file_nan: DataFile) -> None:
    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, EqualTo("all_nan", 1)).eval(data_file_nan)
    assert not should_read, "Should not match: all nan column doesn't contain number"

    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, EqualTo("max_nan", 1)).eval(data_file_nan)
    assert not should_read, "Should not match: 1 is smaller than lower bound"

    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, EqualTo("max_nan", 10)).eval(data_file_nan)
    assert should_read, "Should match: 10 is within bounds"

    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, EqualTo("min_max_nan", 1)).eval(data_file_nan)
    assert should_read, "Should match: no visibility"

    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, EqualTo("all_nan_null_bounds", 1)).eval(data_file_nan)
    assert not should_read, "Should not match: all nan column doesn't contain number"

    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, EqualTo("some_nan_correct_bounds", 1)).eval(data_file_nan)
    assert not should_read, "Should not match: 1 is smaller than lower bound"

    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, EqualTo("some_nan_correct_bounds", 10)).eval(data_file_nan)
    assert should_read, "Should match: 10 is within bounds"

    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, EqualTo("all_nan", 30)).eval(data_file_nan)
    assert not should_read, "Should not match: 30 is greater than upper bound"


@pytest.mark.parametrize(
    ("field_type", "timestamp"),
    [
        pytest.param(TimestampNanoType(), "2025-01-01T00:00:00.000000001", id="timestamp_ns"),
        pytest.param(TimestamptzNanoType(), "2025-01-01T00:00:00.000000001+00:00", id="timestamptz_ns"),
    ],
)
def test_inclusive_metrics_evaluator_prunes_nanosecond_timestamp_files(field_type: PrimitiveType, timestamp: str) -> None:
    schema = Schema(NestedField(1, "ts", field_type, required=False))
    evaluator = _InclusiveMetricsEvaluator(schema, EqualTo("ts", timestamp))

    # The three file bounds share a microsecond but differ at nanosecond precision.
    target = 1_735_689_600_000_000_001
    assert not evaluator.eval(_single_value_metrics_file(target - 1))
    assert evaluator.eval(_single_value_metrics_file(target))
    assert not evaluator.eval(_single_value_metrics_file(target + 1))


def test_inclusive_metrics_evaluator_not_equals(schema_data_file_nan: Schema, data_file_nan: DataFile) -> None:
    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, NotEqualTo("all_nan", 1)).eval(data_file_nan)
    assert should_read, "Should match: no visibility"

    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, NotEqualTo("max_nan", 10)).eval(data_file_nan)
    assert should_read, "Should match: no visibility"

    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, NotEqualTo("max_nan", 10)).eval(data_file_nan)
    assert should_read, "Should match: no visibility"

    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, NotEqualTo("min_max_nan", 1)).eval(data_file_nan)
    assert should_read, "Should match: no visibility"

    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, NotEqualTo("all_nan_null_bounds", 1)).eval(data_file_nan)
    assert should_read, "Should match: no visibility"

    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, NotEqualTo("some_nan_correct_bounds", 1)).eval(data_file_nan)
    assert should_read, "Should match: no visibility"

    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, NotEqualTo("some_nan_correct_bounds", 10)).eval(data_file_nan)
    assert should_read, "Should match: no visibility"

    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, NotEqualTo("some_nan_correct_bounds", 30)).eval(data_file_nan)
    assert should_read, "Should match: no visibility"


def test_inclusive_metrics_evaluator_in(schema_data_file_nan: Schema, data_file_nan: DataFile) -> None:
    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, In("all_nan", (1, 10, 30))).eval(data_file_nan)
    assert not should_read, "Should not match: all nan column doesn't contain number"

    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, In("max_nan", (1, 10, 30))).eval(data_file_nan)
    assert should_read, "Should match: 10 and 30 are greater than lower bound"

    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, In("min_max_nan", (1, 10, 30))).eval(data_file_nan)
    assert should_read, "Should match: no visibility"

    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, In("all_nan_null_bounds", (1, 10, 30))).eval(data_file_nan)
    assert not should_read, "Should not match: all nan column doesn't contain number"

    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, In("some_nan_correct_bounds", (1, 10, 30))).eval(data_file_nan)
    assert should_read, "Should match: 10 within bounds"

    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, In("some_nan_correct_bounds", (1, 30))).eval(data_file_nan)
    assert not should_read, "Should not match: 1 and 30 not within bounds"

    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, In("some_nan_correct_bounds", (5, 7))).eval(data_file_nan)
    assert should_read, "Should match: overlap with lower bound"

    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, In("some_nan_correct_bounds", (22, 25))).eval(data_file_nan)
    assert should_read, "Should match: overlap with upper bounds"


def test_inclusive_metrics_evaluator_in_out_of_range_at_integer_bound() -> None:
    schema = Schema(NestedField(1, "x", IntegerType(), required=False))
    int_max = to_bytes(IntegerType(), 2147483647)
    data_file = DataFile.from_args(
        file_path="file_int_max.parquet",
        file_format=FileFormat.PARQUET,
        partition={},
        record_count=10,
        file_size_in_bytes=1,
        value_counts={1: 10},
        null_value_counts={1: 0},
        nan_value_counts={1: 0},
        lower_bounds={1: int_max},
        upper_bounds={1: int_max},
    )
    # Only out-of-range literals: the file at the integer max must not match
    assert not _InclusiveMetricsEvaluator(schema, In("x", {2147483648, 1})).eval(data_file)
    assert not _StrictMetricsEvaluator(schema, In("x", {2147483648, 2147483649})).eval(data_file)
    assert _StrictMetricsEvaluator(schema, Not(In("x", {2147483648, 1}))).eval(data_file)
    # The legitimate max next to an out-of-range literal still matches
    assert _InclusiveMetricsEvaluator(schema, In("x", {2147483647, 2147483648})).eval(data_file)
    assert _InclusiveMetricsEvaluator(schema, Not(In("x", {2147483648, 2147483649}))).eval(data_file)


def test_inclusive_metrics_evaluator_in_above_limit(schema_data_file_nan: Schema, data_file_nan: DataFile) -> None:
    below_seven = {float(i) for i in range(-IN_PREDICATE_LIMIT, 1)}
    above_twenty_two = {float(i) for i in range(30, 30 + IN_PREDICATE_LIMIT + 1)}

    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, In("all_nan", below_seven)).eval(data_file_nan)
    assert not should_read, "Should not match: all nan column doesn't contain number"

    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, In("max_nan", below_seven)).eval(data_file_nan)
    assert not should_read, "Should not match: all values are smaller than lower bound"

    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, In("max_nan", above_twenty_two)).eval(data_file_nan)
    assert should_read, "Should match: upper bound is nan"

    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, In("min_max_nan", below_seven)).eval(data_file_nan)
    assert should_read, "Should match: no visibility"

    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, In("all_nan_null_bounds", below_seven)).eval(data_file_nan)
    assert not should_read, "Should not match: all nan column doesn't contain number"

    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, In("some_nan_correct_bounds", below_seven)).eval(data_file_nan)
    assert not should_read, "Should not match: all values are smaller than lower bound"

    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, In("some_nan_correct_bounds", above_twenty_two)).eval(
        data_file_nan
    )
    assert not should_read, "Should not match: all values are larger than upper bound"


def test_inclusive_metrics_evaluator_not_in(schema_data_file_nan: Schema, data_file_nan: DataFile) -> None:
    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, NotIn("all_nan", (1, 10, 30))).eval(data_file_nan)
    assert should_read, "Should match: no visibility"

    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, NotIn("max_nan", (1, 10, 30))).eval(data_file_nan)
    assert should_read, "Should match: no visibility"

    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, NotIn("max_nan", (1, 10, 30))).eval(data_file_nan)
    assert should_read, "Should match: no visibility"

    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, NotIn("min_max_nan", (1, 10, 30))).eval(data_file_nan)
    assert should_read, "Should match: no visibility"

    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, NotIn("all_nan_null_bounds", (1, 10, 30))).eval(data_file_nan)
    assert should_read, "Should match: no visibility"

    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, NotIn("some_nan_correct_bounds", (1, 30))).eval(data_file_nan)
    assert should_read, "Should match: no visibility"

    should_read = _InclusiveMetricsEvaluator(schema_data_file_nan, NotIn("some_nan_correct_bounds", (1, 30))).eval(data_file_nan)
    assert should_read, "Should match: no visibility"


def test_string_starts_with(
    schema_data_file: Schema, data_file: DataFile, data_file_2: DataFile, data_file_3: DataFile, data_file_4: DataFile
) -> None:
    should_read = _InclusiveMetricsEvaluator(schema_data_file, StartsWith("required", "a")).eval(data_file)
    assert should_read, "Should read: no stats"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, StartsWith("required", "a")).eval(data_file_2)
    assert should_read, "Should read: range matches"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, StartsWith("required", "aa")).eval(data_file_2)
    assert should_read, "Should read: range matches"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, StartsWith("required", "aaa")).eval(data_file_2)
    assert should_read, "Should read: range matches"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, StartsWith("required", "1s")).eval(data_file_3)
    assert should_read, "Should read: range matches"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, StartsWith("required", "1str1x")).eval(data_file_3)
    assert should_read, "Should read: range matches"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, StartsWith("required", "ff")).eval(data_file_4)
    assert should_read, "Should read: range matches"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, StartsWith("required", "aB")).eval(data_file_2)
    assert not should_read, "Should not read: range doesn't match"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, StartsWith("required", "dWX")).eval(data_file_2)
    assert not should_read, "Should not read: range doesn't match"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, StartsWith("required", "5")).eval(data_file_3)
    assert not should_read, "Should not read: range doesn't match"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, StartsWith("required", "3str3x")).eval(data_file_3)
    assert not should_read, "Should not read: range doesn't match"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, StartsWith("some_empty", "房东整租霍")).eval(data_file)
    assert should_read, "Should read: range matches"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, StartsWith("all_nulls", "")).eval(data_file)
    assert not should_read, "Should not read: range doesn't match"

    # above_max = UnicodeUtil.truncateStringMax(Literal.of("イロハニホヘト"), 4).value().toString();

    # should_read = _InclusiveMetricsEvaluator(schema_data_file, StartsWith("required", above_max)).eval(data_file_4)
    # assert not should_read, "Should not read: range doesn't match"


def test_inclusive_metrics_evaluator_uses_empty_byte_lower_bound() -> None:
    schema = Schema(NestedField(1, "empty_string", StringType(), required=True))
    data_file = DataFile.from_args(
        file_path="file.parquet",
        file_format=FileFormat.PARQUET,
        partition={},
        record_count=10,
        file_size_in_bytes=1,
        value_counts={1: 10},
        null_value_counts={1: 0},
        nan_value_counts=None,
        lower_bounds={1: to_bytes(StringType(), "")},
        upper_bounds={1: to_bytes(StringType(), "")},
    )

    # Lower-bound branch: LessThan reads lower_bound only.
    should_read = _InclusiveMetricsEvaluator(schema, LessThan("empty_string", "")).eval(data_file)
    assert not should_read, "Should not read: lower bound is present and equal to the literal"

    # Upper-bound branch: GreaterThan reads upper_bound only.
    should_read = _InclusiveMetricsEvaluator(schema, GreaterThan("empty_string", "abc")).eval(data_file)
    assert not should_read, "Should not read: upper bound '' is not greater than 'abc'"

    # Both-bounds branch: EqualTo reads lower_bound and upper_bound.
    should_read = _InclusiveMetricsEvaluator(schema, EqualTo("empty_string", "abc")).eval(data_file)
    assert not should_read, "Should not read: 'abc' falls outside ['', '']"


def test_strict_metrics_evaluator_uses_empty_byte_bounds() -> None:
    schema = Schema(NestedField(1, "empty_string", StringType(), required=True))
    data_file = DataFile.from_args(
        file_path="file.parquet",
        file_format=FileFormat.PARQUET,
        partition={},
        record_count=10,
        file_size_in_bytes=1,
        value_counts={1: 10},
        null_value_counts={1: 0},
        nan_value_counts=None,
        lower_bounds={1: to_bytes(StringType(), "")},
        upper_bounds={1: to_bytes(StringType(), "")},
    )

    # Both-bounds branch: EqualTo reads lower_bound and upper_bound.
    should_read = _StrictMetricsEvaluator(schema, EqualTo("empty_string", "")).eval(data_file)
    assert should_read, "Should match: lower and upper bounds are present and equal to the literal"

    # Upper-bound branch: LessThan reads upper_bound only.
    should_read = _StrictMetricsEvaluator(schema, LessThan("empty_string", "a")).eval(data_file)
    assert should_read, "Should match: upper bound '' is strictly less than 'a'"

    # Both-bounds branch: NotEqualTo reads lower_bound and upper_bound.
    should_read = _StrictMetricsEvaluator(schema, NotEqualTo("empty_string", "abc")).eval(data_file)
    assert should_read, "Should match: 'abc' falls outside ['', '']"


# A Tokyo address, 7 characters and 21 bytes in UTF-8: a 16-byte cut ends inside its 6th character
TOKYO = "\u6771\u4eac\u90fd\u5343\u4ee3\u7530\u533a"


@pytest.fixture
def schema_cut_bounds() -> Schema:
    return Schema(
        NestedField(1, "lower_cut", StringType(), required=False),
        NestedField(2, "upper_cut", StringType(), required=False),
        NestedField(3, "both_cut", StringType(), required=False),
        NestedField(4, "binary", BinaryType(), required=False),
        NestedField(5, "not_utf8", StringType(), required=False),
    )


@pytest.fixture
def data_file_cut_bounds() -> DataFile:
    # Bounds cut at 16 bytes like binary bounds: the lower bound keeps the first 16 bytes of TOKYO, and the upper bound
    # increments the 16th byte. Both end inside a character, so they are not valid UTF-8 once the column is a string.
    cut_lower = TOKYO.encode()[:16]
    cut_upper = TOKYO.encode()[:15] + b"\xe8"
    # another Tokyo address, which sorts after TOKYO
    minato = "\u6771\u4eac\u90fd\u6e2f\u533a"
    return DataFile.from_args(
        file_path="file.parquet",
        file_format=FileFormat.PARQUET,
        partition={},
        record_count=2,
        file_size_in_bytes=1,
        value_counts={1: 2, 2: 2, 3: 2, 4: 2, 5: 2},
        null_value_counts={1: 0, 2: 0, 3: 0, 4: 0, 5: 0},
        nan_value_counts=None,
        # lower_cut holds TOKYO and minato (only the lower bound is cut, as older DuckDB versions wrote), upper_cut
        # "Paris" and TOKYO, both_cut and binary TOKYO, and not_utf8 bytes that are not text
        lower_bounds={1: cut_lower, 2: b"Paris", 3: cut_lower, 4: cut_lower, 5: b"Z\xff"},
        upper_bounds={1: minato.encode(), 2: cut_upper, 3: cut_upper, 4: cut_upper, 5: b"Z\xff"},
    )


def test_inclusive_metrics_evaluator_with_string_bounds_that_are_not_utf8(
    schema_cut_bounds: Schema, data_file_cut_bounds: DataFile
) -> None:
    for predicate, expected in [
        # a cut lower bound is trimmed to its first 5 characters, which still prune
        (LessThan("lower_cut", "A"), ROWS_CANNOT_MATCH),
        (LessThanOrEqual("both_cut", "A"), ROWS_CANNOT_MATCH),
        (EqualTo("lower_cut", "Paris"), ROWS_CANNOT_MATCH),
        (EqualTo("both_cut", "Paris"), ROWS_CANNOT_MATCH),
        (In("both_cut", {"Paris", "Rome"}), ROWS_CANNOT_MATCH),
        (StartsWith("lower_cut", "Par"), ROWS_CANNOT_MATCH),
        (NotStartsWith("lower_cut", "\u6771\u4eac\u90fd"), ROWS_CANNOT_MATCH),
        (EqualTo("lower_cut", TOKYO), ROWS_MIGHT_MATCH),
        # the valid upper bound next to it still prunes
        (In("lower_cut", {"\u9f8d", "\u9f8d\u9f8d"}), ROWS_CANNOT_MATCH),
        # a cut upper bound is ignored
        (GreaterThan("upper_cut", "\u9f8d"), ROWS_MIGHT_MATCH),
        (GreaterThanOrEqual("both_cut", "\u9f8d"), ROWS_MIGHT_MATCH),
        (EqualTo("upper_cut", "Paris"), ROWS_MIGHT_MATCH),
        (In("upper_cut", {"Paris", "Rome"}), ROWS_MIGHT_MATCH),
        (StartsWith("upper_cut", "Pa"), ROWS_MIGHT_MATCH),
        (NotStartsWith("upper_cut", "Pa"), ROWS_MIGHT_MATCH),
        # a lower bound with other bytes that are not UTF-8 keeps its valid prefix, an upper bound is ignored
        (LessThan("not_utf8", "A"), ROWS_CANNOT_MATCH),
        (GreaterThan("not_utf8", "\u9f8d"), ROWS_MIGHT_MATCH),
        # controls that pass on main: the valid bound decides first, or the column is binary
        (GreaterThan("lower_cut", "\u9f8d"), ROWS_CANNOT_MATCH),
        (EqualTo("upper_cut", "Berlin"), ROWS_CANNOT_MATCH),
        (EqualTo("binary", b"Paris"), ROWS_CANNOT_MATCH),
        (GreaterThan("binary", b"\xe9"), ROWS_CANNOT_MATCH),
    ]:
        assert _InclusiveMetricsEvaluator(schema_cut_bounds, predicate).eval(data_file_cut_bounds) is expected, predicate


def test_strict_metrics_evaluator_with_string_bounds_that_are_not_utf8(
    schema_cut_bounds: Schema, data_file_cut_bounds: DataFile
) -> None:
    for predicate, expected in [
        # a cut lower bound is trimmed to its first 5 characters, which still prove a match
        (GreaterThan("lower_cut", "Paris"), ROWS_MUST_MATCH),
        (GreaterThanOrEqual("both_cut", "Paris"), ROWS_MUST_MATCH),
        (NotEqualTo("lower_cut", "Paris"), ROWS_MUST_MATCH),
        (NotIn("lower_cut", {"Paris", "Rome"}), ROWS_MUST_MATCH),
        (EqualTo("both_cut", TOKYO), ROWS_MIGHT_NOT_MATCH),
        (In("both_cut", {TOKYO, "Osaka"}), ROWS_MIGHT_NOT_MATCH),
        # a cut upper bound is ignored
        (LessThan("upper_cut", "\u9f8d"), ROWS_MIGHT_NOT_MATCH),
        (LessThanOrEqual("both_cut", "\u9f8d"), ROWS_MIGHT_NOT_MATCH),
        (EqualTo("upper_cut", "Paris"), ROWS_MIGHT_NOT_MATCH),
        (NotEqualTo("upper_cut", "\u9f8d"), ROWS_MIGHT_NOT_MATCH),
        (In("upper_cut", {"Paris", TOKYO}), ROWS_MIGHT_NOT_MATCH),
        (NotIn("upper_cut", {"Rome", "\u9f8d"}), ROWS_MIGHT_NOT_MATCH),
        # a lower bound with other bytes that are not UTF-8 keeps its valid prefix, an upper bound is ignored
        (GreaterThan("not_utf8", "A"), ROWS_MUST_MATCH),
        (LessThan("not_utf8", "\u9f8d"), ROWS_MIGHT_NOT_MATCH),
        # controls that pass on main: the valid bound decides first, or the column is binary
        (LessThan("lower_cut", "\u9f8d"), ROWS_MUST_MATCH),
        (GreaterThan("upper_cut", "Berlin"), ROWS_MUST_MATCH),
        (LessThan("binary", b"\xff"), ROWS_MUST_MATCH),
    ]:
        assert _StrictMetricsEvaluator(schema_cut_bounds, predicate).eval(data_file_cut_bounds) is expected, predicate


def test_metrics_evaluators_reuse_with_string_bounds_that_are_not_utf8(
    schema_cut_bounds: Schema, data_file_cut_bounds: DataFile
) -> None:
    lower_bounds, upper_bounds = dict(data_file_cut_bounds.lower_bounds), dict(data_file_cut_bounds.upper_bounds)
    valid_file = DataFile.from_args(
        file_path="valid.parquet",
        file_format=FileFormat.PARQUET,
        partition={},
        record_count=2,
        file_size_in_bytes=1,
        value_counts={1: 2, 3: 2},
        null_value_counts={1: 0, 3: 0},
        nan_value_counts=None,
        lower_bounds={1: b"Amsterdam", 3: b"Amsterdam"},
        upper_bounds={1: b"Berlin", 3: b"Berlin"},
    )

    # two fields with cut bounds in one expression, then a file with valid bounds
    inclusive = _InclusiveMetricsEvaluator(schema_cut_bounds, Or(EqualTo("lower_cut", "Paris"), EqualTo("both_cut", "Paris")))
    assert inclusive.eval(data_file_cut_bounds) is ROWS_CANNOT_MATCH
    assert inclusive.eval(valid_file) is ROWS_CANNOT_MATCH
    strict = _StrictMetricsEvaluator(schema_cut_bounds, And(GreaterThan("lower_cut", "Paris"), GreaterThan("both_cut", "Paris")))
    assert strict.eval(data_file_cut_bounds) is ROWS_MUST_MATCH
    assert strict.eval(valid_file) is ROWS_MIGHT_NOT_MATCH

    # the stored bounds are not changed
    assert data_file_cut_bounds.lower_bounds == lower_bounds
    assert data_file_cut_bounds.upper_bounds == upper_bounds


def test_scan_and_delete_after_binary_to_string_change_with_cut_bounds(catalog: Catalog) -> None:
    catalog.create_namespace("default")
    tbl = catalog.create_table(
        "default.binary_to_string", Schema(NestedField(1, "id", LongType()), NestedField(2, "city", BinaryType()))
    )
    # The binary bounds are cut at 16 bytes, inside the 6th character of TOKYO: the upper bound of the first file, and
    # both bounds of the second file
    tbl.append(pa.table({"id": pa.array([1, 2], pa.int64()), "city": pa.array([b"Paris", TOKYO.encode()])}))
    tbl.append(pa.table({"id": pa.array([3], pa.int64()), "city": pa.array([TOKYO.encode()])}))
    # Stands in for a table changed from binary to string by an older PyIceberg version
    with tbl.update_schema(allow_incompatible_changes=True) as update:
        update.update_column("city", StringType())

    for row_filter, expected in [
        (EqualTo("city", "Paris"), [1]),
        (In("city", {TOKYO, "Osaka"}), [2, 3]),
        (StartsWith("city", "Par"), [1]),
    ]:
        assert sorted(tbl.scan(row_filter=row_filter).to_arrow()["id"].to_pylist()) == expected, row_filter
        assert tbl.scan(row_filter=row_filter).count() == len(expected), row_filter

    # the lower bound of the second file, trimmed to whole characters, still prunes it
    assert [task.file.record_count for task in tbl.scan(row_filter=EqualTo("city", "Paris")).plan_files()] == [2]

    tbl.delete(EqualTo("city", "Paris"))
    assert sorted(tbl.scan().to_arrow()["id"].to_pylist()) == [2, 3]


def test_scan_and_delete_with_string_lower_bound_cut_by_another_writer(catalog: Catalog) -> None:
    catalog.create_namespace("default")
    tbl = catalog.create_table(
        "default.cut_lower_bound", Schema(NestedField(1, "id", LongType()), NestedField(2, "note", StringType()))
    )
    # Older versions of DuckDB's Iceberg extension cut string lower bounds at 16 bytes, also inside a character
    # (duckdb/duckdb-iceberg#1334): here after 15 ASCII bytes, inside the 3-byte bullet
    note = "AAAAAAAAAAAAAAA\u2022 bullet"
    with tbl.transaction() as tx, tx.update_snapshot().fast_append() as append:
        df = pa.table({"id": pa.array([1], pa.int64()), "note": pa.array([note])})
        for data_file in _dataframe_to_data_files(table_metadata=tx.table_metadata, io=tbl.io, write_uuid=uuid4(), df=df):
            data_file.lower_bounds[2] = note.encode()[:16]
            append.append_data_file(data_file)

    for row_filter, expected in [(EqualTo("note", note), [1]), (StartsWith("note", "AAAA"), [1]), (EqualTo("note", "A"), [])]:
        assert tbl.scan(row_filter=row_filter).to_arrow()["id"].to_pylist() == expected, row_filter
        assert tbl.scan(row_filter=row_filter).count() == len(expected), row_filter

    # the lower bound, trimmed to whole characters, still prunes the file
    assert list(tbl.scan(row_filter=EqualTo("note", "A")).plan_files()) == []

    tbl.delete(EqualTo("note", note))
    assert tbl.scan().to_arrow().num_rows == 0


def test_string_not_starts_with(
    schema_data_file: Schema,
    data_file: DataFile,
    data_file_2: DataFile,
    data_file_3: DataFile,
    data_file_4: DataFile,
    data_file_5: DataFile,
    data_file_6: DataFile,
) -> None:
    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotStartsWith("required", "a")).eval(data_file)
    assert should_read, "Should read: no stats"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotStartsWith("required", "a")).eval(data_file_2)
    assert should_read, "Should read: range matches"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotStartsWith("required", "aa")).eval(data_file_2)
    assert should_read, "Should read: range matches"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotStartsWith("required", "aaa")).eval(data_file_2)
    assert should_read, "Should read: range matches"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotStartsWith("required", "1s")).eval(data_file_3)
    assert should_read, "Should read: range matches"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotStartsWith("required", "1str1x")).eval(data_file_3)
    assert should_read, "Should read: range matches"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotStartsWith("required", "ff")).eval(data_file_4)
    assert should_read, "Should read: range matches"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotStartsWith("required", "aB")).eval(data_file_2)
    assert should_read, "Should not read: range doesn't match"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotStartsWith("required", "dWX")).eval(data_file_2)
    assert should_read, "Should not read: range doesn't match"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotStartsWith("required", "5")).eval(data_file_3)
    assert should_read, "Should not read: range doesn't match"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotStartsWith("required", "3str3x")).eval(data_file_3)
    assert should_read, "Should not read: range doesn't match"

    # above_max = UnicodeUtil.truncateStringMax(Literal.of("イロハニホヘト"), 4).value().toString();

    # should_read = _InclusiveMetricsEvaluator(schema_data_file, NotStartsWith("required", above_max)).eval(data_file_4)
    # assert should_read, "Should not read: range doesn't match"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotStartsWith("required", "abc")).eval(data_file_5)
    assert not should_read, "Should not read: no nulls and all strings start with the prefix"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotStartsWith("required", "abcd")).eval(data_file_5)
    assert should_read, "Should read: lower bound is shorter than the prefix"

    should_read = _InclusiveMetricsEvaluator(schema_data_file, NotStartsWith("required", "abc")).eval(data_file_6)
    assert should_read, "Should read: null count is unknown, so the file may contain nulls that match"


@pytest.fixture
def strict_data_file_schema() -> Schema:
    return Schema(
        NestedField(1, "id", IntegerType(), required=True),
        NestedField(2, "no_stats", IntegerType(), required=False),
        NestedField(3, "required", StringType(), required=True),
        NestedField(4, "all_nulls", StringType(), required=False),
        NestedField(5, "some_nulls", StringType(), required=False),
        NestedField(6, "no_nulls", StringType(), required=False),
        NestedField(7, "always_5", IntegerType(), required=False),
        NestedField(8, "all_nans", DoubleType(), required=False),
        NestedField(9, "some_nans", FloatType(), required=False),
        NestedField(10, "no_nans", FloatType(), required=False),
        NestedField(11, "all_nulls_double", DoubleType(), required=False),
        NestedField(12, "all_nans_v1_stats", FloatType(), required=False),
        NestedField(13, "nan_and_null_only", DoubleType(), required=False),
        NestedField(14, "no_nan_stats", DoubleType(), required=False),
    )


@pytest.fixture
def strict_data_file_1() -> DataFile:
    return DataFile.from_args(
        file_path="file_1.parquet",
        file_format=FileFormat.PARQUET,
        partition={},
        record_count=50,
        file_size_in_bytes=3,
        value_counts={
            4: 50,
            5: 50,
            6: 50,
            8: 50,
            9: 50,
            10: 50,
            11: 50,
            12: 50,
            13: 50,
            14: 50,
        },
        null_value_counts={4: 50, 5: 10, 6: 0, 7: 0, 11: 50, 12: 0, 13: 1},
        nan_value_counts={
            8: 50,
            9: 10,
            10: 0,
        },
        lower_bounds={
            1: to_bytes(IntegerType(), INT_MIN_VALUE),
            7: to_bytes(IntegerType(), 5),
            12: to_bytes(FloatType(), float("nan")),
            13: to_bytes(DoubleType(), float("nan")),
        },
        upper_bounds={
            1: to_bytes(IntegerType(), INT_MAX_VALUE),
            7: to_bytes(IntegerType(), 5),
            12: to_bytes(FloatType(), float("nan")),
            14: to_bytes(DoubleType(), float("nan")),
        },
    )


@pytest.fixture
def strict_data_file_2() -> DataFile:
    return DataFile.from_args(
        file_path="file_2.parquet",
        file_format=FileFormat.PARQUET,
        partition={},
        record_count=50,
        file_size_in_bytes=3,
        value_counts={
            4: 50,
            5: 50,
            6: 50,
            8: 50,
        },
        null_value_counts={4: 50, 5: 10, 6: 0},
        nan_value_counts=None,
        lower_bounds={
            5: to_bytes(StringType(), "bbb"),
        },
        upper_bounds={
            5: to_bytes(StringType(), "eee"),
        },
    )


@pytest.fixture
def strict_data_file_3() -> DataFile:
    return DataFile.from_args(
        file_path="file_3.parquet",
        file_format=FileFormat.PARQUET,
        partition={},
        record_count=50,
        file_size_in_bytes=3,
        value_counts={
            4: 50,
            5: 50,
            6: 50,
        },
        null_value_counts={4: 50, 5: 10, 6: 0},
        nan_value_counts=None,
        lower_bounds={
            5: to_bytes(StringType(), "bbb"),
        },
        upper_bounds={
            5: to_bytes(StringType(), "eee"),
        },
    )


def test_strict_all_nulls(strict_data_file_schema: Schema, strict_data_file_1: DataFile) -> None:
    should_read = _StrictMetricsEvaluator(strict_data_file_schema, NotNull("all_nulls")).eval(strict_data_file_1)
    assert not should_read, "Should not match: no non-null value in all null column"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, NotNull("some_nulls")).eval(strict_data_file_1)
    assert not should_read, "Should not match: column with some nulls contains a non-null value"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, NotNull("no_nulls")).eval(strict_data_file_1)
    assert should_read, "Should match: non-null column contains no null values"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, NotEqualTo("all_nulls", "a")).eval(strict_data_file_1)
    assert should_read, "Should match: notEqual on all nulls column"


def test_strict_no_nulls(strict_data_file_schema: Schema, strict_data_file_1: DataFile) -> None:
    should_read = _StrictMetricsEvaluator(strict_data_file_schema, IsNull("all_nulls")).eval(strict_data_file_1)
    assert should_read, "Should match: all values are null"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, IsNull("some_nulls")).eval(strict_data_file_1)
    assert not should_read, "Should not match: not all values are null"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, IsNull("no_nulls")).eval(strict_data_file_1)
    assert not should_read, "Should not match: no values are null"


def test_strict_some_nulls(strict_data_file_schema: Schema, strict_data_file_2: DataFile, strict_data_file_3: DataFile) -> None:
    should_read = _StrictMetricsEvaluator(strict_data_file_schema, LessThan("some_nulls", "ggg")).eval(strict_data_file_2)
    assert not should_read, "Should not match: lessThan on some nulls column"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, LessThanOrEqual("some_nulls", "ggg")).eval(strict_data_file_2)
    assert not should_read, "Should not match: lessThanOrEqual on some nulls column"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, GreaterThan("some_nulls", "aaa")).eval(strict_data_file_2)
    assert not should_read, "Should not match: greaterThan on some nulls column"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, GreaterThanOrEqual("some_nulls", "bbb")).eval(
        strict_data_file_2
    )
    assert not should_read, "Should not match: greaterThanOrEqual on some nulls column"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, EqualTo("some_nulls", "bbb")).eval(strict_data_file_3)
    assert not should_read, "Should not match: equal on some nulls column"


def test_strict_metrics_evaluator_nested_struct_field() -> None:
    schema = Schema(
        NestedField(1, "id", IntegerType(), required=False),
        NestedField(2, "s", StructType(NestedField(3, "x", IntegerType(), required=False)), required=False),
    )
    data_file = DataFile.from_args(
        file_path="file.parquet",
        file_format=FileFormat.PARQUET,
        partition={},
        record_count=2,
        file_size_in_bytes=1,
        value_counts={3: 2},
        null_value_counts={3: 0},
        nan_value_counts=None,
        lower_bounds={3: to_bytes(IntegerType(), 1)},
        upper_bounds={3: to_bytes(IntegerType(), 1)},
    )

    for predicate in [
        GreaterThan("s.x", 0),
        GreaterThanOrEqual("s.x", 1),
        LessThan("s.x", 2),
        LessThanOrEqual("s.x", 1),
        EqualTo("s.x", 1),
        NotEqualTo("s.x", 0),
        In("s.x", {1, 2}),
        NotIn("s.x", {0, 2}),
    ]:
        assert _StrictMetricsEvaluator(schema, predicate).eval(data_file) == ROWS_MUST_MATCH


def test_strict_not_equal_and_not_in_with_mixed_nulls_and_matching_bounds() -> None:
    schema = Schema(NestedField(1, "x", IntegerType(), required=False))
    data_file = DataFile.from_args(
        file_path="file.parquet",
        file_format=FileFormat.PARQUET,
        partition={},
        record_count=2,
        file_size_in_bytes=1,
        value_counts={1: 2},
        null_value_counts={1: 1},
        nan_value_counts=None,
        lower_bounds={1: to_bytes(IntegerType(), 5)},
        upper_bounds={1: to_bytes(IntegerType(), 5)},
    )

    should_read = _StrictMetricsEvaluator(schema, NotEqualTo("x", 5)).eval(data_file)
    assert should_read == ROWS_MIGHT_NOT_MATCH, "Should not match: bounds prove the non-null value is 5"

    should_read = _StrictMetricsEvaluator(schema, NotIn("x", {5, 6})).eval(data_file)
    assert should_read == ROWS_MIGHT_NOT_MATCH, "Should not match: bounds prove the non-null value is 5"


def test_strict_in_does_not_match_zero_with_other_sign() -> None:
    schema = Schema(NestedField(1, "x", DoubleType(), required=False))

    for zero, other_zero in [(0.0, -0.0), (-0.0, 0.0)]:
        data_file = DataFile.from_args(
            file_path="file.parquet",
            file_format=FileFormat.PARQUET,
            partition={},
            record_count=1,
            file_size_in_bytes=1,
            value_counts={1: 1},
            null_value_counts={1: 0},
            nan_value_counts={1: 0},
            lower_bounds={1: to_bytes(DoubleType(), zero)},
            upper_bounds={1: to_bytes(DoubleType(), zero)},
        )

        should_read = _StrictMetricsEvaluator(schema, In("x", {other_zero, 5.0})).eval(data_file)
        assert should_read == ROWS_MIGHT_NOT_MATCH, f"Should not match: {zero} is not in {{{other_zero}, 5.0}}"

        should_read = _StrictMetricsEvaluator(schema, In("x", {zero, 5.0})).eval(data_file)
        assert should_read == ROWS_MUST_MATCH, f"Should match: {zero} is in {{{zero}, 5.0}}"


@pytest.mark.parametrize("field_type", [FloatType(), DoubleType()])
@pytest.mark.parametrize(
    "predicate",
    [
        LessThan("x", 5.0),
        LessThanOrEqual("x", 1.0),
        GreaterThan("x", 0.0),
        GreaterThanOrEqual("x", 1.0),
        EqualTo("x", 1.0),
        In("x", {1.0, 5.0}),
    ],
)
def test_strict_comparison_without_nan_count(field_type: PrimitiveType, predicate: BooleanExpression) -> None:
    schema = Schema(NestedField(1, "x", field_type, required=False))
    data_file = DataFile.from_args(
        file_path="file.parquet",
        file_format=FileFormat.PARQUET,
        partition={},
        record_count=2,
        file_size_in_bytes=1,
        value_counts={1: 2},
        null_value_counts={1: 0},
        nan_value_counts=None,
        lower_bounds={1: to_bytes(field_type, 1.0)},
        upper_bounds={1: to_bytes(field_type, 1.0)},
    )

    should_read = _StrictMetricsEvaluator(schema, predicate).eval(data_file)
    assert should_read == ROWS_MIGHT_NOT_MATCH, "Should not match: the column may contain NaN"


@pytest.mark.parametrize(
    "predicate",
    [
        LessThan("x", 5),
        LessThanOrEqual("x", 1),
        GreaterThan("x", 0),
        GreaterThanOrEqual("x", 1),
        EqualTo("x", 1),
        In("x", {1, 5}),
    ],
)
def test_strict_comparison_without_null_count(predicate: BooleanExpression) -> None:
    schema = Schema(NestedField(1, "x", IntegerType(), required=False))
    data_file = DataFile.from_args(
        file_path="file.parquet",
        file_format=FileFormat.PARQUET,
        partition={},
        record_count=2,
        file_size_in_bytes=1,
        value_counts={1: 2},
        null_value_counts=None,
        nan_value_counts=None,
        lower_bounds={1: to_bytes(IntegerType(), 1)},
        upper_bounds={1: to_bytes(IntegerType(), 1)},
    )

    should_read = _StrictMetricsEvaluator(schema, predicate).eval(data_file)
    assert should_read == ROWS_MIGHT_NOT_MATCH, "Should not match: the column may contain nulls"

    data_file_no_nulls = DataFile.from_args(
        file_path="file.parquet",
        file_format=FileFormat.PARQUET,
        partition={},
        record_count=2,
        file_size_in_bytes=1,
        value_counts={1: 2},
        null_value_counts={1: 0},
        nan_value_counts=None,
        lower_bounds={1: to_bytes(IntegerType(), 1)},
        upper_bounds={1: to_bytes(IntegerType(), 1)},
    )

    should_read = _StrictMetricsEvaluator(schema, predicate).eval(data_file_no_nulls)
    assert should_read == ROWS_MUST_MATCH, "Should match: the null count is explicitly zero"

    required_schema = Schema(NestedField(1, "x", IntegerType(), required=True))
    should_read = _StrictMetricsEvaluator(required_schema, predicate).eval(data_file)
    assert should_read == ROWS_MUST_MATCH, "Should match: a required column cannot contain nulls"

    # A recorded null count wins over required, for example after a column
    # evolved from optional to required.
    data_file_recorded_nulls = DataFile.from_args(
        file_path="file.parquet",
        file_format=FileFormat.PARQUET,
        partition={},
        record_count=2,
        file_size_in_bytes=1,
        value_counts={1: 2},
        null_value_counts={1: 1},
        nan_value_counts=None,
        lower_bounds={1: to_bytes(IntegerType(), 1)},
        upper_bounds={1: to_bytes(IntegerType(), 1)},
    )
    should_read = _StrictMetricsEvaluator(required_schema, predicate).eval(data_file_recorded_nulls)
    assert should_read == ROWS_MIGHT_NOT_MATCH, "Should not match: recorded nulls in a now-required column"


def test_strict_required_child_of_optional_struct_with_recorded_or_missing_nulls() -> None:
    schema = Schema(NestedField(1, "s", StructType(NestedField(2, "x", IntegerType(), required=True)), required=False))
    for null_value_counts in (None, {2: 1}):
        data_file = DataFile.from_args(
            file_path="file.parquet",
            file_format=FileFormat.PARQUET,
            partition={},
            record_count=2,
            file_size_in_bytes=1,
            value_counts={2: 2},
            null_value_counts=null_value_counts,
            nan_value_counts=None,
            lower_bounds={2: to_bytes(IntegerType(), 1)},
            upper_bounds={2: to_bytes(IntegerType(), 1)},
        )

        should_read = _StrictMetricsEvaluator(schema, LessThan("s.x", 5)).eval(data_file)
        assert should_read == ROWS_MIGHT_NOT_MATCH, "Should not match: a null struct makes the required child null"


def test_delete_in_keeps_zero_with_other_sign(catalog: Catalog) -> None:
    catalog.create_namespace("default")
    tbl = catalog.create_table("default.signed_zero_in", Schema(NestedField(1, "x", DoubleType(), required=False)))
    tbl.append(pa.table({"x": pa.array([0.0], pa.float64())}))

    tbl.delete(In("x", {-0.0, 5.0}))

    assert tbl.scan().to_arrow()["x"].to_pylist() == [0.0]


def test_strict_not_equal_and_not_in_with_all_nulls() -> None:
    schema = Schema(NestedField(1, "x", IntegerType(), required=False))
    data_file = DataFile.from_args(
        file_path="file.parquet",
        file_format=FileFormat.PARQUET,
        partition={},
        record_count=2,
        file_size_in_bytes=1,
        value_counts={1: 2},
        null_value_counts={1: 2},
        nan_value_counts=None,
    )

    should_read = _StrictMetricsEvaluator(schema, NotEqualTo("x", 5)).eval(data_file)
    assert should_read == ROWS_MUST_MATCH, "Should match: notEqual on all-null column"

    should_read = _StrictMetricsEvaluator(schema, NotIn("x", {5, 6})).eval(data_file)
    assert should_read == ROWS_MUST_MATCH, "Should match: notIn on all-null column"


def test_strict_is_nan(strict_data_file_schema: Schema, strict_data_file_1: DataFile) -> None:
    should_read = _StrictMetricsEvaluator(strict_data_file_schema, IsNaN("all_nans")).eval(strict_data_file_1)
    assert should_read, "Should match: all values are nan"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, IsNaN("some_nans")).eval(strict_data_file_1)
    assert not should_read, "Should not match: at least one non-nan value in some nan column"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, IsNaN("no_nans")).eval(strict_data_file_1)
    assert not should_read, "Should not match: at least one non-nan value in no nan column"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, IsNaN("all_nulls_double")).eval(strict_data_file_1)
    assert not should_read, "Should not match: at least one non-nan value in all null column"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, IsNaN("no_nan_stats")).eval(strict_data_file_1)
    assert not should_read, "Should not match: cannot determine without nan stats"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, IsNaN("all_nans_v1_stats")).eval(strict_data_file_1)
    assert not should_read, "Should not match: cannot determine without nan stats"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, IsNaN("nan_and_null_only")).eval(strict_data_file_1)
    assert not should_read, "Should not match: null values are not nan"


def test_strict_not_nan(strict_data_file_schema: Schema, strict_data_file_1: DataFile) -> None:
    should_read = _StrictMetricsEvaluator(strict_data_file_schema, NotNaN("all_nans")).eval(strict_data_file_1)
    assert not should_read, "Should not match: all values are nan"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, NotNaN("some_nans")).eval(strict_data_file_1)
    assert not should_read, "Should not match: at least one nan value in some nan column"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, NotNaN("no_nans")).eval(strict_data_file_1)
    assert should_read, "Should match: no value is nan"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, NotNaN("all_nulls_double")).eval(strict_data_file_1)
    assert should_read, "Should match: no nan value in all null column"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, NotNaN("no_nan_stats")).eval(strict_data_file_1)
    assert not should_read, "Should not match: cannot determine without nan stats"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, NotNaN("all_nans_v1_stats")).eval(strict_data_file_1)
    assert not should_read, "Should not match: all values are nan"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, NotNaN("nan_and_null_only")).eval(strict_data_file_1)
    assert not should_read, "Should not match: null values are not nan"


@pytest.mark.parametrize("field_type", [FloatType(), DoubleType()])
def test_strict_not_equal_and_not_in_with_mixed_nans_and_matching_bounds(field_type: PrimitiveType) -> None:
    schema = Schema(NestedField(1, "x", field_type, required=False))
    data_file = DataFile.from_args(
        file_path="file.parquet",
        file_format=FileFormat.PARQUET,
        partition={},
        record_count=2,
        file_size_in_bytes=1,
        value_counts={1: 2},
        null_value_counts={1: 0},
        nan_value_counts={1: 1},
        lower_bounds={1: to_bytes(field_type, 5.0)},
        upper_bounds={1: to_bytes(field_type, 5.0)},
    )

    should_read = _StrictMetricsEvaluator(schema, NotEqualTo("x", 5.0)).eval(data_file)
    assert should_read == ROWS_MIGHT_NOT_MATCH, "Should not match: bounds prove the non-NaN value is 5.0"

    should_read = _StrictMetricsEvaluator(schema, NotIn("x", {5.0, 6.0})).eval(data_file)
    assert should_read == ROWS_MIGHT_NOT_MATCH, "Should not match: bounds prove the non-NaN value is 5.0"


@pytest.mark.parametrize("field_type", [FloatType(), DoubleType()])
def test_strict_not_in_with_nan_upper_bound(field_type: PrimitiveType) -> None:
    schema = Schema(NestedField(1, "x", field_type, required=False))
    # Column contains {1.0, NaN}: min is 1.0, max is NaN (NaN sorts greatest).
    # The non-NaN row 1.0 is in the literal set, so the file cannot be proven
    # to fully match NotIn, even though the NaN count is known.
    data_file = DataFile.from_args(
        file_path="file.parquet",
        file_format=FileFormat.PARQUET,
        partition={},
        record_count=2,
        file_size_in_bytes=1,
        value_counts={1: 2},
        null_value_counts={1: 0},
        nan_value_counts={1: 1},
        lower_bounds={1: to_bytes(field_type, 1.0)},
        upper_bounds={1: to_bytes(field_type, float("nan"))},
    )

    should_read = _StrictMetricsEvaluator(schema, NotIn("x", {1.0, 2.0})).eval(data_file)
    assert should_read == ROWS_MIGHT_NOT_MATCH, (
        "NaN upper bound makes the bounds unusable: the non-NaN row 1.0 is in the literal set"
    )


@pytest.mark.parametrize("field_type", [FloatType(), DoubleType()])
def test_strict_not_equal_and_not_in_with_all_nans(field_type: PrimitiveType) -> None:
    schema = Schema(NestedField(1, "x", field_type, required=False))
    data_file = DataFile.from_args(
        file_path="file.parquet",
        file_format=FileFormat.PARQUET,
        partition={},
        record_count=2,
        file_size_in_bytes=1,
        value_counts={1: 2},
        null_value_counts={1: 0},
        nan_value_counts={1: 2},
    )

    should_read = _StrictMetricsEvaluator(schema, NotEqualTo("x", 5.0)).eval(data_file)
    assert should_read == ROWS_MUST_MATCH, "Should match: notEqual on all-NaN column"

    should_read = _StrictMetricsEvaluator(schema, NotIn("x", {5.0, 6.0})).eval(data_file)
    assert should_read == ROWS_MUST_MATCH, "Should match: notIn on all-NaN column"


def test_strict_required_column(strict_data_file_schema: Schema, strict_data_file_1: DataFile) -> None:
    should_read = _StrictMetricsEvaluator(strict_data_file_schema, NotNull("required")).eval(strict_data_file_1)
    assert should_read, "Should match: required columns are always non-null"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, IsNull("required")).eval(strict_data_file_1)
    assert not should_read, "Should not match: required columns never contain null"


def test_strict_missing_column(strict_data_file_schema: Schema, strict_data_file_1: DataFile) -> None:
    with pytest.raises(ValueError) as exc_info:
        _ = _StrictMetricsEvaluator(strict_data_file_schema, NotNull("missing")).eval(strict_data_file_1)

    assert str(exc_info.value) == "Could not find field with name missing, case_sensitive=True"


def test_strict_missing_stats(strict_data_file_schema: Schema, strict_data_file_1: DataFile) -> None:
    no_stats_schema = Schema(
        NestedField(2, "no_stats", DoubleType(), required=False),
    )

    no_stats_file = DataFile.from_args(
        file_path="file_1.parquet",
        file_format=FileFormat.PARQUET,
        partition=Record(),
        record_count=50,
        value_counts=None,
        null_value_counts=None,
        nan_value_counts=None,
        lower_bounds=None,
        upper_bounds=None,
    )

    expressions: list[BooleanExpression] = [
        LessThan("no_stats", 5),
        LessThanOrEqual("no_stats", 30),
        EqualTo("no_stats", 70),
        GreaterThan("no_stats", 78),
        GreaterThanOrEqual("no_stats", 90),
        NotEqualTo("no_stats", 101),
        IsNull("no_stats"),
        NotNull("no_stats"),
        IsNaN("no_stats"),
        NotNaN("no_stats"),
    ]

    for expression in expressions:
        should_read = _StrictMetricsEvaluator(no_stats_schema, expression).eval(no_stats_file)
        assert not should_read, f"Should never match when stats are missing for expr: {expression}"


def test_strict_zero_record_file_stats(strict_data_file_schema: Schema) -> None:
    zero_record_data_file = DataFile.from_args(
        file_path="file_1.parquet", file_format=FileFormat.PARQUET, partition=Record(), record_count=0
    )

    expressions: list[BooleanExpression] = [
        LessThan("no_stats", 5),
        LessThanOrEqual("no_stats", 30),
        EqualTo("no_stats", 70),
        GreaterThan("no_stats", 78),
        GreaterThanOrEqual("no_stats", 90),
        NotEqualTo("no_stats", 101),
        IsNull("no_stats"),
        NotNull("no_stats"),
        IsNaN("no_stats"),
        NotNaN("no_stats"),
    ]

    for expression in expressions:
        should_read = _StrictMetricsEvaluator(strict_data_file_schema, expression).eval(zero_record_data_file)
        assert should_read, f"Should always match 0-record file: {expression}"


def test_metrics_evaluators_do_not_mutate_prepared_state() -> None:
    schema = Schema(
        NestedField(1, "x", LongType(), required=True),
        NestedField(2, "nullable", StringType(), required=False),
        NestedField(3, "floating", DoubleType(), required=True),
    )
    expression = And(EqualTo("x", 10), And(IsNull("nullable"), IsNaN("floating")))
    matching_file = DataFile.from_args(
        file_path="matching.parquet",
        file_format=FileFormat.PARQUET,
        partition=Record(),
        record_count=100,
        file_size_in_bytes=1,
        value_counts={1: 100, 2: 100, 3: 100},
        null_value_counts={1: 0, 2: 100, 3: 0},
        nan_value_counts={1: 0, 3: 100},
        lower_bounds={1: to_bytes(LongType(), 10)},
        upper_bounds={1: to_bytes(LongType(), 10)},
    )
    non_matching_file = DataFile.from_args(
        file_path="non-matching.parquet",
        file_format=FileFormat.PARQUET,
        partition=Record(),
        record_count=100,
        file_size_in_bytes=1,
        value_counts={1: 100, 2: 100, 3: 100},
        null_value_counts={1: 0, 2: 0, 3: 0},
        nan_value_counts={1: 0, 3: 0},
        lower_bounds={1: to_bytes(LongType(), 20)},
        upper_bounds={1: to_bytes(LongType(), 20)},
    )
    missing_metrics_file = DataFile.from_args(
        file_path="missing-metrics.parquet",
        file_format=FileFormat.PARQUET,
        partition=Record(),
        record_count=100,
        file_size_in_bytes=1,
        value_counts=None,
        null_value_counts=None,
        nan_value_counts=None,
        lower_bounds=None,
        upper_bounds=None,
    )

    inclusive = _InclusiveMetricsEvaluator(schema, expression)
    inclusive_state = vars(inclusive).copy()
    assert inclusive.eval(matching_file) is ROWS_MIGHT_MATCH
    assert inclusive.eval(non_matching_file) is ROWS_CANNOT_MATCH
    assert inclusive.eval(missing_metrics_file) is ROWS_MIGHT_MATCH
    assert inclusive.eval(matching_file) is ROWS_MIGHT_MATCH
    assert vars(inclusive) == inclusive_state

    strict = _StrictMetricsEvaluator(schema, expression)
    strict_state = vars(strict).copy()
    assert strict.eval(matching_file) is ROWS_MUST_MATCH
    assert strict.eval(non_matching_file) is ROWS_MIGHT_NOT_MATCH
    assert strict.eval(missing_metrics_file) is ROWS_MIGHT_NOT_MATCH
    assert strict.eval(matching_file) is ROWS_MUST_MATCH
    assert vars(strict) == strict_state


def test_inclusive_metrics_evaluator_concurrent_calls_do_not_share_file_metrics() -> None:
    schema = Schema(NestedField(1, "x", LongType(), required=True))
    evaluator = _InclusiveMetricsEvaluator(schema, And(GreaterThan("x", 5), LessThan("x", 15)))
    first_read = Event()
    release_first_read = Event()
    matching_file = _single_value_metrics_file(
        10,
        upper_bounds=BlockingBounds(_to_byte_buffer(LongType(), 10), first_read, release_first_read),
    )

    with ThreadPoolExecutor(max_workers=2) as executor:
        matching_result = executor.submit(evaluator.eval, matching_file)
        assert first_read.wait(timeout=5)

        try:
            non_matching_result = executor.submit(evaluator.eval, _single_value_metrics_file(20)).result(timeout=5)
        finally:
            release_first_read.set()

        assert matching_result.result(timeout=5) is ROWS_MIGHT_MATCH
        assert non_matching_result is ROWS_CANNOT_MATCH


def test_strict_metrics_evaluator_concurrent_calls_do_not_share_file_metrics() -> None:
    schema = Schema(NestedField(1, "x", LongType(), required=True))
    evaluator = _StrictMetricsEvaluator(schema, And(GreaterThan("x", 5), LessThan("x", 15)))
    first_read = Event()
    release_first_read = Event()
    matching_file = _single_value_metrics_file(
        10,
        lower_bounds=BlockingBounds(_to_byte_buffer(LongType(), 10), first_read, release_first_read),
    )

    with ThreadPoolExecutor(max_workers=2) as executor:
        matching_result = executor.submit(evaluator.eval, matching_file)
        assert first_read.wait(timeout=5)

        try:
            non_matching_result = executor.submit(evaluator.eval, _single_value_metrics_file(20)).result(timeout=5)
        finally:
            release_first_read.set()

        assert matching_result.result(timeout=5) is ROWS_MUST_MATCH
        assert non_matching_result is ROWS_MIGHT_NOT_MATCH


def test_metrics_evaluator_record_count_short_circuits() -> None:
    schema = Schema(NestedField(1, "x", LongType(), required=True))
    zero_record_file = _single_value_metrics_file(10, record_count=0)
    negative_record_file = _single_value_metrics_file(10, record_count=-1)

    assert _InclusiveMetricsEvaluator(schema, EqualTo("x", 10)).eval(zero_record_file) is ROWS_CANNOT_MATCH
    assert (
        _InclusiveMetricsEvaluator(schema, EqualTo("x", 10), include_empty_files=True).eval(zero_record_file) is ROWS_MIGHT_MATCH
    )
    assert _InclusiveMetricsEvaluator(schema, EqualTo("x", 10)).eval(negative_record_file) is ROWS_MIGHT_MATCH
    assert _StrictMetricsEvaluator(schema, EqualTo("x", 10)).eval(zero_record_file) is ROWS_MUST_MATCH
    assert _StrictMetricsEvaluator(schema, EqualTo("x", 10)).eval(negative_record_file) is ROWS_MIGHT_NOT_MATCH


def test_strict_not(schema_data_file: Schema, strict_data_file_1: DataFile) -> None:
    should_read = _StrictMetricsEvaluator(schema_data_file, Not(LessThan("id", INT_MIN_VALUE - 25))).eval(strict_data_file_1)
    assert should_read, "Should not match: not(false)"

    should_read = _StrictMetricsEvaluator(schema_data_file, Not(GreaterThan("id", INT_MIN_VALUE - 25))).eval(strict_data_file_1)
    assert not should_read, "Should match: not(true)"


def test_strict_and(schema_data_file: Schema, strict_data_file_1: DataFile) -> None:
    should_read = _StrictMetricsEvaluator(
        schema_data_file, And(GreaterThan("id", INT_MIN_VALUE - 25), LessThanOrEqual("id", INT_MIN_VALUE))
    ).eval(strict_data_file_1)
    assert not should_read, "Should not match: range may not overlap data"

    should_read = _StrictMetricsEvaluator(
        schema_data_file, And(LessThan("id", INT_MIN_VALUE - 25), GreaterThanOrEqual("id", INT_MIN_VALUE - 30))
    ).eval(strict_data_file_1)
    assert not should_read, "Should not match: range does not overlap data"

    should_read = _StrictMetricsEvaluator(
        schema_data_file, And(LessThan("id", INT_MAX_VALUE + 6), GreaterThanOrEqual("id", INT_MIN_VALUE - 30))
    ).eval(strict_data_file_1)
    assert should_read, "Should match: range includes all data"


def test_strict_or(schema_data_file: Schema, strict_data_file_1: DataFile) -> None:
    should_read = _StrictMetricsEvaluator(
        schema_data_file, Or(LessThan("id", INT_MIN_VALUE - 25), GreaterThanOrEqual("id", INT_MAX_VALUE + 1))
    ).eval(strict_data_file_1)
    assert not should_read, "Should not match: no matching values"

    should_read = _StrictMetricsEvaluator(
        schema_data_file, Or(LessThan("id", INT_MIN_VALUE - 25), GreaterThanOrEqual("id", INT_MAX_VALUE - 19))
    ).eval(strict_data_file_1)
    assert not should_read, "Should not match: some values do not match"

    should_read = _StrictMetricsEvaluator(
        schema_data_file, Or(LessThan("id", INT_MIN_VALUE - 25), GreaterThanOrEqual("id", INT_MIN_VALUE))
    ).eval(strict_data_file_1)
    assert should_read, "Should match: all values match >= 30"


def test_strict_integer_lt(strict_data_file_schema: Schema, strict_data_file_1: DataFile) -> None:
    should_read = _StrictMetricsEvaluator(strict_data_file_schema, LessThan("id", INT_MIN_VALUE)).eval(strict_data_file_1)
    assert not should_read, "Should not match: always false"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, LessThan("id", INT_MIN_VALUE + 1)).eval(strict_data_file_1)
    assert not should_read, "Should not match: 32 and greater not in range"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, LessThan("id", INT_MAX_VALUE)).eval(strict_data_file_1)
    assert not should_read, "Should not match: 79 not in range"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, LessThan("id", INT_MAX_VALUE + 1)).eval(strict_data_file_1)
    assert should_read, "Should match: all values in range"


def test_strict_integer_lt_eq(strict_data_file_schema: Schema, strict_data_file_1: DataFile) -> None:
    should_read = _StrictMetricsEvaluator(strict_data_file_schema, LessThanOrEqual("id", INT_MIN_VALUE - 1)).eval(
        strict_data_file_1
    )
    assert not should_read, "Should not match: always false"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, LessThanOrEqual("id", INT_MIN_VALUE)).eval(strict_data_file_1)
    assert not should_read, "Should not match: 31 and greater not in range"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, LessThanOrEqual("id", INT_MAX_VALUE)).eval(strict_data_file_1)
    assert should_read, "Should match: all values in range"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, LessThanOrEqual("id", INT_MAX_VALUE + 1)).eval(
        strict_data_file_1
    )
    assert should_read, "Should match: all values in range"


def test_strict_integer_gt(strict_data_file_schema: Schema, strict_data_file_1: DataFile) -> None:
    should_read = _StrictMetricsEvaluator(strict_data_file_schema, GreaterThan("id", INT_MAX_VALUE)).eval(strict_data_file_1)
    assert not should_read, "Should not match: always false"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, GreaterThan("id", INT_MAX_VALUE - 1)).eval(strict_data_file_1)
    assert not should_read, "Should not match: 77 and less not in range"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, GreaterThan("id", INT_MIN_VALUE)).eval(strict_data_file_1)
    assert not should_read, "Should not match: 30 not in range"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, GreaterThan("id", INT_MIN_VALUE - 1)).eval(strict_data_file_1)
    assert should_read, "Should match: all values in range"


def test_strict_integer_gt_eq(strict_data_file_schema: Schema, strict_data_file_1: DataFile) -> None:
    should_read = _StrictMetricsEvaluator(strict_data_file_schema, GreaterThanOrEqual("id", INT_MAX_VALUE + 1)).eval(
        strict_data_file_1
    )
    assert not should_read, "Should not match: no values in range"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, GreaterThanOrEqual("id", INT_MAX_VALUE)).eval(
        strict_data_file_1
    )
    assert not should_read, "Should not match: 78 and lower are not in range"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, GreaterThanOrEqual("id", INT_MIN_VALUE + 1)).eval(
        strict_data_file_1
    )
    assert not should_read, "Should not match: 30 not in range"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, GreaterThanOrEqual("id", INT_MIN_VALUE)).eval(
        strict_data_file_1
    )
    assert should_read, "Should match: all values in range"


def test_strict_integer_eq(strict_data_file_schema: Schema, strict_data_file_1: DataFile) -> None:
    should_read = _StrictMetricsEvaluator(strict_data_file_schema, EqualTo("id", INT_MIN_VALUE - 25)).eval(strict_data_file_1)
    assert not should_read, "Should not match: all values != 5"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, EqualTo("id", INT_MIN_VALUE)).eval(strict_data_file_1)
    assert not should_read, "Should not match: some values != 30"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, EqualTo("id", INT_MAX_VALUE - 4)).eval(strict_data_file_1)
    assert not should_read, "Should not match: some values != 75"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, EqualTo("id", INT_MAX_VALUE)).eval(strict_data_file_1)
    assert not should_read, "Should not match: some values != 79"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, EqualTo("id", INT_MAX_VALUE + 1)).eval(strict_data_file_1)
    assert not should_read, "Should not match: some values != 80"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, EqualTo("always_5", INT_MIN_VALUE - 25)).eval(
        strict_data_file_1
    )
    assert should_read, "Should match: all values == 5"


def test_strict_integer_not_eq(strict_data_file_schema: Schema, strict_data_file_1: DataFile) -> None:
    should_read = _StrictMetricsEvaluator(strict_data_file_schema, NotEqualTo("id", INT_MIN_VALUE - 25)).eval(strict_data_file_1)
    assert should_read, "Should match: no values == 5"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, NotEqualTo("id", INT_MIN_VALUE - 1)).eval(strict_data_file_1)
    assert should_read, "Should match: no values == 39"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, NotEqualTo("id", INT_MIN_VALUE)).eval(strict_data_file_1)
    assert not should_read, "Should not match: some value may be == 30"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, NotEqualTo("id", INT_MAX_VALUE - 4)).eval(strict_data_file_1)
    assert not should_read, "Should not match: some value may be == 75"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, NotEqualTo("id", INT_MAX_VALUE)).eval(strict_data_file_1)
    assert not should_read, "Should not match: some value may be == 79"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, NotEqualTo("id", INT_MAX_VALUE + 1)).eval(strict_data_file_1)
    assert should_read, "Should match: no values == 80"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, NotEqualTo("id", INT_MAX_VALUE + 6)).eval(strict_data_file_1)
    assert should_read, "Should read: no values == 85"


def test_strict_integer_not_eq_rewritten(strict_data_file_schema: Schema, strict_data_file_1: DataFile) -> None:
    should_read = _StrictMetricsEvaluator(strict_data_file_schema, Not(EqualTo("id", INT_MIN_VALUE - 25))).eval(
        strict_data_file_1
    )
    assert should_read, "Should match: no values == 5"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, Not(EqualTo("id", INT_MIN_VALUE - 1))).eval(strict_data_file_1)
    assert should_read, "Should match: no values == 39"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, Not(EqualTo("id", INT_MIN_VALUE))).eval(strict_data_file_1)
    assert not should_read, "Should not match: some value may be == 30"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, Not(EqualTo("id", INT_MAX_VALUE - 4))).eval(strict_data_file_1)
    assert not should_read, "Should not match: some value may be == 75"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, Not(EqualTo("id", INT_MAX_VALUE))).eval(strict_data_file_1)
    assert not should_read, "Should not match: some value may be == 79"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, Not(EqualTo("id", INT_MAX_VALUE + 1))).eval(strict_data_file_1)
    assert should_read, "Should match: no values == 80"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, Not(EqualTo("id", INT_MAX_VALUE + 6))).eval(strict_data_file_1)
    assert should_read, "Should read: no values == 85"


def test_strict_integer_in(strict_data_file_schema: Schema, strict_data_file_1: DataFile) -> None:
    should_read = _StrictMetricsEvaluator(strict_data_file_schema, In("id", {INT_MIN_VALUE - 25, INT_MIN_VALUE - 24})).eval(
        strict_data_file_1
    )
    assert not should_read, "Should not match: all values != 5 and != 6"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, In("id", {INT_MIN_VALUE - 1, INT_MIN_VALUE})).eval(
        strict_data_file_1
    )
    assert not should_read, "Should not match: some values != 30 and != 31"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, In("id", {INT_MAX_VALUE - 4, INT_MAX_VALUE - 3})).eval(
        strict_data_file_1
    )
    assert not should_read, "Should not match: some values != 75 and != 76"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, In("id", {INT_MAX_VALUE, INT_MAX_VALUE + 1})).eval(
        strict_data_file_1
    )
    assert not should_read, "Should not match: some values != 78 and != 79"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, In("id", {INT_MAX_VALUE + 1, INT_MAX_VALUE + 2})).eval(
        strict_data_file_1
    )
    assert not should_read, "Should not match: some values != 80 and != 81)"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, In("always_5", {5, 6})).eval(strict_data_file_1)
    assert should_read, "Should match: all values == 5"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, In("all_nulls", {"abc", "def"})).eval(strict_data_file_1)
    assert not should_read, "Should not match: in on all nulls column"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, In("some_nulls", {"abc", "def"})).eval(strict_data_file_1)
    assert not should_read, "Should not match: in on some nulls column"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, In("no_nulls", {"abc", "def"})).eval(strict_data_file_1)
    assert not should_read, "Should not match: no_nulls field does not have bounds"


def test_strict_integer_not_in(strict_data_file_schema: Schema, strict_data_file_1: DataFile) -> None:
    # should_read = _StrictMetricsEvaluator(
    #     strict_data_file_schema, NotIn("id", {INT_MIN_VALUE - 25, INT_MIN_VALUE - 24})
    # ).eval(strict_data_file_1)
    # assert should_read, "Should match: all values != 5 and != 6"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, NotIn("id", {INT_MIN_VALUE - 1, INT_MIN_VALUE})).eval(
        strict_data_file_1
    )
    assert not should_read, "Should not match: some values may be == 30"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, NotIn("id", {INT_MAX_VALUE - 4, INT_MAX_VALUE - 3})).eval(
        strict_data_file_1
    )
    assert not should_read, "Should not match: some value may be == 75 or == 76"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, NotIn("id", {INT_MAX_VALUE, INT_MAX_VALUE + 1})).eval(
        strict_data_file_1
    )
    assert not should_read, "Should not match: some value may be == 79"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, NotIn("id", {INT_MAX_VALUE + 1, INT_MAX_VALUE + 2})).eval(
        strict_data_file_1
    )
    assert should_read, "Should match: no values == 80 or == 81"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, NotIn("always_5", {5, 6})).eval(strict_data_file_1)
    assert not should_read, "Should not match: all values == 5"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, NotIn("all_nulls", {"abc", "def"})).eval(strict_data_file_1)
    assert should_read, "Should match: notIn on all nulls column"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, NotIn("some_nulls", {"abc", "def"})).eval(strict_data_file_1)
    assert not should_read, "Should not match: mixed-null notIn cannot be proven when bounds are missing"

    should_read = _StrictMetricsEvaluator(strict_data_file_schema, NotIn("no_nulls", {"abc", "def"})).eval(strict_data_file_1)
    assert not should_read, "Should not match: no_nulls field does not have bounds"


def test_plan_and_inspect_after_date_to_timestamp_promotion(catalog: Catalog) -> None:
    # PyIceberg cannot write v3 metadata yet (#1551), so the promotion is simulated on v2 metadata. The bound
    # decoder does not depend on the format version, and the data files keep their 4-byte day counts either way.
    catalog.create_namespace("default")
    tbl = catalog.create_table("default.date_promotion", Schema(NestedField(1, "d", DateType(), required=False)))
    tbl.append(pa.table({"d": pa.array([date(2020, 1, 1), date(2021, 6, 15)], pa.date32())}))
    tbl.append(pa.table({"d": pa.array([date(2023, 3, 1), date(2024, 2, 29)], pa.date32())}))
    paths = {row["readable_metrics"]["d"]["lower_bound"]: row["file_path"] for row in tbl.inspect.files().to_pylist()}
    file_a, file_b = paths[date(2020, 1, 1)], paths[date(2023, 3, 1)]

    # date -> timestamp is a v3 promotion that promote() does not implement, so the incompatible change is allowed
    with tbl.update_schema(allow_incompatible_changes=True) as update:
        update.update_column("d", field_type=TimestampType())

    for row_filter, expected_files in [
        # file A's latest date is 2021-06-15, file B's earliest date is 2023-03-01
        (GreaterThan("d", "2022-01-01T00:00:00"), [file_b]),
        (LessThan("d", "2021-01-01T00:00:00"), [file_a]),
    ]:
        planned = tbl.scan(row_filter=row_filter).plan_files()
        assert [task.file.file_path for task in planned] == expected_files

    bounds = {row["file_path"]: row["readable_metrics"]["d"] for row in tbl.inspect.files().to_pylist()}
    assert (bounds[file_a]["lower_bound"], bounds[file_a]["upper_bound"]) == (datetime(2020, 1, 1), datetime(2021, 6, 15))
    assert (bounds[file_b]["lower_bound"], bounds[file_b]["upper_bound"]) == (datetime(2023, 3, 1), datetime(2024, 2, 29))


@pytest.mark.parametrize(
    "file_type, evolved_type, lower_bound, upper_bound, op, lit, expected",
    [
        # Int -> Long
        (IntegerType(), LongType(), 30, 79, GreaterThan, 100, ROWS_CANNOT_MATCH),
        (IntegerType(), LongType(), 30, 79, LessThan, 50, ROWS_MIGHT_MATCH),
        # Float -> Double
        (FloatType(), DoubleType(), 30.0, 79.0, GreaterThan, 100.0, ROWS_CANNOT_MATCH),
        (FloatType(), DoubleType(), 30.0, 79.0, LessThan, 50.0, ROWS_MIGHT_MATCH),
        # Date -> Timestamp, including a day count before the epoch
        (DateType(), TimestampType(), 30, 79, GreaterThan, "2022-01-01T00:00:00", ROWS_CANNOT_MATCH),
        (DateType(), TimestampType(), -10, 79, LessThan, "1969-12-31T00:00:00", ROWS_MIGHT_MATCH),
    ],
)
def test_inclusive_metrics_eval_bounds_after_promotion(
    file_type: PrimitiveType,
    evolved_type: PrimitiveType,
    lower_bound: Any,
    upper_bound: Any,
    op: Any,
    lit: Any,
    expected: bool,
) -> None:
    schema = Schema(NestedField(1, "col", evolved_type, required=True))

    data_file = DataFile.from_args(
        file_path="file_1.parquet",
        file_format=FileFormat.PARQUET,
        partition={},
        record_count=100,
        file_size_in_bytes=1024,
        lower_bounds={1: to_bytes(file_type, lower_bound)},
        upper_bounds={1: to_bytes(file_type, upper_bound)},
    )

    evaluator = _InclusiveMetricsEvaluator(schema, op("col", lit))
    assert evaluator.eval(data_file) == expected


@pytest.mark.parametrize(
    "file_type, evolved_type, lower_bound, upper_bound, op, lit, expected",
    [
        # Int -> Long
        (IntegerType(), LongType(), 30, 79, GreaterThan, 20, ROWS_MUST_MATCH),
        (IntegerType(), LongType(), 30, 79, GreaterThan, 100, ROWS_MIGHT_NOT_MATCH),
        (IntegerType(), LongType(), 30, 79, LessThan, 100, ROWS_MUST_MATCH),
        (IntegerType(), LongType(), 30, 79, LessThan, 20, ROWS_MIGHT_NOT_MATCH),
        # Float -> Double
        (FloatType(), DoubleType(), 30.0, 79.0, GreaterThan, 20.0, ROWS_MUST_MATCH),
        (FloatType(), DoubleType(), 30.0, 79.0, GreaterThan, 100.0, ROWS_MIGHT_NOT_MATCH),
        (FloatType(), DoubleType(), 30.0, 79.0, LessThan, 100.0, ROWS_MUST_MATCH),
        (FloatType(), DoubleType(), 30.0, 79.0, LessThan, 20.0, ROWS_MIGHT_NOT_MATCH),
        # Date -> Timestamp
        (DateType(), TimestampType(), 30, 79, GreaterThan, "1970-01-15T00:00:00", ROWS_MUST_MATCH),
    ],
)
def test_strict_metrics_eval_bounds_after_promotion(
    file_type: PrimitiveType,
    evolved_type: PrimitiveType,
    lower_bound: Any,
    upper_bound: Any,
    op: Any,
    lit: Any,
    expected: bool,
) -> None:
    schema = Schema(NestedField(1, "col", evolved_type, required=True))

    data_file = DataFile.from_args(
        file_path="file_1.parquet",
        file_format=FileFormat.PARQUET,
        partition={},
        record_count=100,
        file_size_in_bytes=1024,
        lower_bounds={1: to_bytes(file_type, lower_bound)},
        upper_bounds={1: to_bytes(file_type, upper_bound)},
        null_value_counts={1: 0},
        nan_value_counts={1: 0},
    )

    evaluator = _StrictMetricsEvaluator(schema, op("col", lit))
    assert evaluator.eval(data_file) == expected
