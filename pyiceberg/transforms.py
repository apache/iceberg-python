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

import base64
import datetime as py_datetime
import math
import struct
from abc import ABC, abstractmethod
from collections.abc import Callable
from decimal import Decimal, localcontext
from enum import IntEnum
from functools import singledispatch
from typing import TYPE_CHECKING, Annotated, Any, Generic, Optional, TypeAlias, TypeVar, cast
from typing import Literal as LiteralType
from uuid import UUID

import mmh3
from pydantic import (
    BeforeValidator,
    Field,
    PlainSerializer,
    PositiveInt,
    PrivateAttr,
    WithJsonSchema,
    model_serializer,
    model_validator,
)

from pyiceberg.expressions import (
    BoundEqualTo,
    BoundGreaterThan,
    BoundGreaterThanOrEqual,
    BoundIn,
    BoundLessThan,
    BoundLessThanOrEqual,
    BoundLiteralPredicate,
    BoundNotEqualTo,
    BoundNotIn,
    BoundNotStartsWith,
    BoundPredicate,
    BoundSetPredicate,
    BoundStartsWith,
    BoundTerm,
    BoundUnaryPredicate,
    EqualTo,
    GreaterThan,
    GreaterThanOrEqual,
    In,
    LessThan,
    LessThanOrEqual,
    NotEqualTo,
    NotIn,
    NotStartsWith,
    Reference,
    SetPredicate,
    StartsWith,
    UnboundPredicate,
    UnboundTerm,
)
from pyiceberg.expressions.literals import (
    DateLiteral,
    DecimalLiteral,
    Literal,
    LongLiteral,
    TimestampLiteral,
    TimestampNanoLiteral,
    literal,
)
from pyiceberg.typedef import IcebergBaseModel, IcebergRootModel, L
from pyiceberg.types import (
    BinaryType,
    DateType,
    DecimalType,
    DoubleType,
    FixedType,
    FloatType,
    GeographyType,
    GeometryType,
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
from pyiceberg.utils import datetime
from pyiceberg.utils.decimal import decimal_to_bytes, truncate_decimal
from pyiceberg.utils.lazy_import import try_import
from pyiceberg.utils.parsing import ParseNumberFromBrackets
from pyiceberg.utils.singleton import Singleton

if TYPE_CHECKING:
    import pyarrow as pa

    ArrayLike = TypeVar("ArrayLike", pa.Array, pa.ChunkedArray)

S = TypeVar("S")
T = TypeVar("T")

IDENTITY = "identity"
VOID = "void"
BUCKET = "bucket"
TRUNCATE = "truncate"
YEAR = "year"
MONTH = "month"
DAY = "day"
HOUR = "hour"

BUCKET_PARSER = ParseNumberFromBrackets(BUCKET)
TRUNCATE_PARSER = ParseNumberFromBrackets(TRUNCATE)


def _transform_literal(func: Callable[[Any], Any], lit: Literal[L]) -> Literal[L]:
    """Small helper to upwrap the value from the literal, and wrap it again."""
    return literal(func(lit.value))


def _pyiceberg_transform_wrapper(
    transform_func: Callable[["ArrayLike", Any], "ArrayLike"],
    *args: Any,
    expected_type: Optional["pa.DataType"] = None,
) -> Callable[["ArrayLike"], "ArrayLike"]:
    try:
        import pyarrow as pa
    except ModuleNotFoundError as e:
        raise ModuleNotFoundError("For partition transforms, PyArrow needs to be installed") from e

    def _transform(array: "ArrayLike") -> "ArrayLike":
        def _cast_if_needed(arr: "ArrayLike") -> "ArrayLike":
            if expected_type is not None:
                return cast("ArrayLike", arr.cast(expected_type))
            return arr

        if isinstance(array, pa.Array):
            return _cast_if_needed(transform_func(array, *args))
        if isinstance(array, pa.ChunkedArray):
            result_chunks = [_cast_if_needed(transform_func(arr, *args)) for arr in array.iterchunks()]
            return cast("ArrayLike", pa.chunked_array(result_chunks))
        raise ValueError(f"PyArrow array can only be of type pa.Array or pa.ChunkedArray, but found {type(array)}")

    return _transform


def _decode_dictionary(array: "ArrayLike") -> "ArrayLike":
    pa = try_import("pyarrow")

    if isinstance(array, pa.Array) and pa.types.is_dictionary(array.type):
        return array.dictionary_decode()
    if isinstance(array, pa.ChunkedArray) and pa.types.is_dictionary(array.type):
        return pa.chunked_array([chunk.dictionary_decode() for chunk in array.iterchunks()])
    return array


class Transform(IcebergRootModel[str], ABC, Generic[S, T]):
    """Transform base class for concrete transforms.

    A base class to transform values and project predicates on partition values.
    This class is not used directly. Instead, use one of module method to create the child classes.
    """

    root: str = Field()

    @abstractmethod
    def transform(self, source: IcebergType) -> Callable[[S | None], T | None]: ...

    @abstractmethod
    def can_transform(self, source: IcebergType) -> bool:
        return False

    @abstractmethod
    def result_type(self, source: IcebergType) -> IcebergType:
        """Return the `IcebergType` produced by this transform given a source type.

        This method defines both the physical and display representation of the partition field.

        The physical representation must conform to the Iceberg spec. The display representation
        can deviate from the spec, such as by transforming the value into a more human-readable format.
        """
        ...

    @abstractmethod
    def project(self, name: str, pred: BoundPredicate) -> UnboundPredicate | None: ...

    @abstractmethod
    def strict_project(self, name: str, pred: BoundPredicate) -> UnboundPredicate | None: ...

    @property
    def preserves_order(self) -> bool:
        return False

    def satisfies_order_of(self, other: Any) -> bool:
        return self == other

    def to_human_string(self, source_type: IcebergType, value: S | None) -> str:
        return str(value) if value is not None else "null"

    @property
    def dedup_name(self) -> str:
        return self.__str__()

    def __str__(self) -> str:
        """Return the string representation of the Transform class."""
        return self.root

    def __eq__(self, other: object) -> bool:
        """Return the equality of two instances of the Transform class."""
        if isinstance(other, Transform):
            return self.root == other.root
        return False

    @abstractmethod
    def pyarrow_transform(self, source: IcebergType) -> "Callable[[pa.Array], pa.Array]": ...


def parse_transform(v: Any) -> Transform[Any, Any]:
    if isinstance(v, str):
        if v == IDENTITY:
            return IdentityTransform()
        if v == VOID:
            return VoidTransform()
        if m := BUCKET_PARSER.regex.fullmatch(v):
            return BucketTransform(num_buckets=int(m.group(1)))
        if m := TRUNCATE_PARSER.regex.fullmatch(v):
            return TruncateTransform(width=int(m.group(1)))
        if v == YEAR:
            return YearTransform()
        if v == MONTH:
            return MonthTransform()
        if v == DAY:
            return DayTransform()
        if v == HOUR:
            return HourTransform()
        return UnknownTransform(transform=v)
    return v


if TYPE_CHECKING:
    SerializedTransform: TypeAlias = Transform[Any, Any]
else:
    SerializedTransform = Annotated[
        Transform,
        BeforeValidator(parse_transform),
        PlainSerializer(lambda c: str(c), return_type=str),
        WithJsonSchema({"type": "string"}, mode="serialization"),
    ]


class TransformSourceMixin(IcebergBaseModel):
    """Shared `source-id` and `source-ids` handling for fields that apply a transform to source columns.

    Both partition fields and sort fields carry this pair, and the spec writes only one of the
    two: `source-id` for a transform with a single argument, `source-ids` for a multi-argument
    transform.

    Attributes:
        source_id(int): The source column id of the table's schema.
        source_ids(list[int] | None): The source column ids of a multi-argument transform.
    """

    source_id: int = Field(alias="source-id")
    source_ids: list[int] | None = Field(alias="source-ids", default=None, repr=False)

    @property
    def transform_arguments(self) -> list[int]:
        """Return the source column ids that the transform is applied to."""
        source_ids = self.source_ids
        if source_ids is not None and len(source_ids) > 1:
            return list(source_ids)
        return [self.source_id]

    @property
    def is_multi_argument(self) -> bool:
        """Return True if the transform takes more than one source column."""
        return len(self.transform_arguments) > 1

    @model_validator(mode="before")
    @classmethod
    def map_source_ids_onto_source_id(cls, data: Any) -> Any:
        if not isinstance(data, dict) or "source-ids" not in data:
            return data

        if "source-id" in data:
            raise ValueError("source-id and source-ids are mutually exclusive")

        source_ids = data["source-ids"]
        if not isinstance(source_ids, list):
            return data
        if len(source_ids) == 0:
            raise ValueError("Empty source-ids is not allowed")

        data["source-id"] = source_ids[0]
        if len(source_ids) == 1:
            data.pop("source-ids", None)
            return data

        if data.get("transform") is None:
            raise ValueError("Transform is required for a multi-argument field")
        # Multi-argument transforms cannot be evaluated; per the spec, v3 readers
        # must read tables with such transforms, ignoring them
        data["transform"] = UnknownTransform(transform=str(data["transform"]))
        return data

    @model_serializer(mode="wrap")
    def _serialize_source_ids(self, handler: Any) -> Any:
        serialized = handler(self)
        # Per the spec, single-argument transforms write only source-id and
        # multi-argument transforms write only source-ids
        if self.is_multi_argument:
            serialized.pop("source-id", None)
        else:
            serialized.pop("source-ids", None)
        return serialized


class BucketTransform(Transform[S, int]):
    """Base Transform class to transform a value into a bucket partition value.

    Transforms are parameterized by a number of buckets. Bucket partition transforms use a 32-bit
    hash of the source value to produce a positive value by mod the bucket number.

    Args:
      num_buckets (int): The number of buckets.
    """

    root: str = Field()
    _num_buckets: PositiveInt = PrivateAttr()

    def __init__(self, num_buckets: int, **data: Any) -> None:
        if num_buckets <= 0:
            raise ValueError(f"Invalid number of buckets: {num_buckets} (must be > 0)")
        super().__init__(f"bucket[{num_buckets}]", **data)
        self._num_buckets = num_buckets

    @property
    def num_buckets(self) -> int:
        return self._num_buckets

    def hash(self, value: S) -> int:
        raise NotImplementedError

    def apply(self, value: S | None) -> int | None:
        return (self.hash(value) & IntegerType.max) % self._num_buckets if value else None

    def result_type(self, source: IcebergType) -> IcebergType:
        return IntegerType()

    def project(self, name: str, pred: BoundPredicate) -> UnboundPredicate | None:
        transformer = self.transform(pred.term.ref().field.field_type)

        if isinstance(pred.term, BoundTransform):
            return _project_transform_predicate(self, name, pred)
        if isinstance(pred, BoundUnaryPredicate):
            return pred.as_unbound(Reference(name))
        if isinstance(pred, BoundEqualTo):
            return pred.as_unbound(Reference(name), _transform_literal(transformer, pred.literal))
        if isinstance(pred, BoundIn):  # NotIn can't be projected
            return _set_apply_transform(name, pred, transformer)
        # - Comparison predicates can't be projected, notEq can't be projected
        # - Small ranges can be projected:
        #   For example, (x > 0) and (x < 3) can be turned into in({1, 2}) and projected.
        return None

    def strict_project(self, name: str, pred: BoundPredicate) -> UnboundPredicate | None:
        transformer = self.transform(pred.term.ref().field.field_type)

        if isinstance(pred.term, BoundTransform):
            return _project_transform_predicate(self, name, pred)
        if isinstance(pred, BoundUnaryPredicate):
            return pred.as_unbound(Reference(name))
        if isinstance(pred, BoundNotEqualTo):
            return pred.as_unbound(Reference(name), _transform_literal(transformer, pred.literal))
        if isinstance(pred, BoundNotIn):
            return _set_apply_transform(name, pred, transformer)
        # no strict projection for comparison or equality
        return None

    def can_transform(self, source: IcebergType) -> bool:
        return isinstance(
            source,
            (
                IntegerType,
                DateType,
                LongType,
                TimeType,
                TimestampType,
                TimestamptzType,
                TimestampNanoType,
                TimestamptzNanoType,
                DecimalType,
                StringType,
                FixedType,
                BinaryType,
                UUIDType,
            ),
        )

    def transform(self, source: IcebergType, bucket: bool = True) -> Callable[[Any | None], int | None]:
        if isinstance(source, TimeType):

            def hash_func(v: Any) -> int:
                if isinstance(v, py_datetime.time):
                    v = datetime.time_to_micros(v)

                return mmh3.hash(struct.pack("<q", v))

        elif isinstance(source, DateType):

            def hash_func(v: Any) -> int:
                if isinstance(v, py_datetime.date):
                    v = datetime.date_to_days(v)

                return mmh3.hash(struct.pack("<q", v))

        elif isinstance(source, (TimestampType, TimestamptzType)):

            def hash_func(v: Any) -> int:
                if isinstance(v, py_datetime.datetime):
                    v = datetime.datetime_to_micros(v)

                return mmh3.hash(struct.pack("<q", v))

        elif isinstance(source, (TimestampNanoType, TimestamptzNanoType)):

            def hash_func(v: Any) -> int:
                # In order to bucket TimestampNano the same as Timestamp
                # convert to micros before hashing.
                v = datetime.datetime_to_micros(v) if isinstance(v, py_datetime.datetime) else datetime.nanos_to_micros(v)

                return mmh3.hash(struct.pack("<q", v))

        elif isinstance(source, (IntegerType, LongType)):

            def hash_func(v: Any) -> int:
                return mmh3.hash(struct.pack("<q", v))

        elif isinstance(source, DecimalType):

            def hash_func(v: Any) -> int:
                return mmh3.hash(decimal_to_bytes(v))

        elif isinstance(source, (StringType, FixedType, BinaryType)):

            def hash_func(v: Any) -> int:
                return mmh3.hash(v)

        elif isinstance(source, UUIDType):

            def hash_func(v: Any) -> int:
                if isinstance(v, UUID):
                    return mmh3.hash(v.bytes)
                return mmh3.hash(v)

        else:
            raise ValueError(f"Unknown type {source}")

        if bucket:
            return lambda v: (hash_func(v) & IntegerType.max) % self._num_buckets if v is not None else None
        return hash_func

    def __repr__(self) -> str:
        """Return the string representation of the BucketTransform class."""
        return f"BucketTransform(num_buckets={self._num_buckets})"

    def pyarrow_transform(self, source: IcebergType) -> "Callable[[pa.Array], pa.Array]":
        pyiceberg_core_transform = try_import("pyiceberg_core", extras_name="pyiceberg-core").transform
        transform = _pyiceberg_transform_wrapper(pyiceberg_core_transform.bucket, self._num_buckets)
        return lambda array: transform(_decode_dictionary(array))


class TimeResolution(IntEnum):
    YEAR = 6
    MONTH = 5
    WEEK = 4
    DAY = 3
    HOUR = 2
    MINUTE = 1
    SECOND = 0


class TimeTransform(Transform[S, int], Singleton, Generic[S]):
    @property
    @abstractmethod
    def granularity(self) -> TimeResolution: ...

    def satisfies_order_of(self, other: Transform[S, T]) -> bool:
        return isinstance(other, TimeTransform) and self.granularity <= other.granularity

    def result_type(self, source: IcebergType) -> IcebergType:
        return IntegerType()

    @abstractmethod
    def transform(self, source: IcebergType) -> Callable[[Any | None], int | None]: ...

    def project(self, name: str, pred: BoundPredicate) -> UnboundPredicate | None:
        source = pred.term.ref().field.field_type
        transformer = self.transform(source)
        if isinstance(pred.term, BoundTransform):
            return _project_transform_predicate(self, name, pred)
        if isinstance(pred, BoundUnaryPredicate):
            return pred.as_unbound(Reference(name))
        if isinstance(pred, BoundLiteralPredicate):
            projected = _truncate_number(name, pred, transformer)
        elif isinstance(pred, BoundIn):  # NotIn can't be projected
            projected = _set_apply_transform(name, pred, transformer)
        else:
            return None
        # Like Java, do not adjust day(date): the day of a date is the date itself, so it was never one too large
        if self.granularity == TimeResolution.DAY and isinstance(source, DateType):
            return projected
        # Java's ProjectionUtil.fixInclusiveTimeProjection: also match values one too large. Iceberg Java 0.10.0 and
        # earlier wrote such values before 1970, and pyiceberg-core wrote some days that way (apache/iceberg-rust#3315)
        if isinstance(projected, LessThanOrEqual) and projected.literal.value < 0:
            return LessThanOrEqual(projected.term, projected.literal.value + 1)
        if isinstance(projected, EqualTo) and projected.literal.value < 0:
            return _with_next_of_negatives(In, projected.term, {projected.literal.value})
        if isinstance(projected, In) and any(lit.value < 0 for lit in projected.literals):
            return _with_next_of_negatives(In, projected.term, {lit.value for lit in projected.literals})
        return projected

    def strict_project(self, name: str, pred: BoundPredicate) -> UnboundPredicate | None:
        source = pred.term.ref().field.field_type
        transformer = self.transform(source)
        if isinstance(pred.term, BoundTransform):
            return _project_transform_predicate(self, name, pred)
        if isinstance(pred, BoundUnaryPredicate):
            return pred.as_unbound(Reference(name))
        if isinstance(pred, BoundLiteralPredicate):
            projected = _truncate_number_strict(name, pred, transformer)
        elif isinstance(pred, BoundNotIn):
            projected = _set_apply_transform(name, pred, transformer)
        else:
            return None
        if self.granularity == TimeResolution.DAY and isinstance(source, DateType):
            return projected
        # Java's ProjectionUtil.fixStrictTimeProjection: be true only for partitions whose rows all match, also when
        # some rows were written one partition value too large (see project)
        if isinstance(projected, GreaterThan) and projected.literal.value <= 0:
            return GreaterThan(projected.term, projected.literal.value + 1)
        if isinstance(projected, NotEqualTo) and projected.literal.value < 0:
            return _with_next_of_negatives(NotIn, projected.term, {projected.literal.value})
        if isinstance(projected, NotIn) and any(lit.value < 0 for lit in projected.literals):
            return _with_next_of_negatives(NotIn, projected.term, {lit.value for lit in projected.literals})
        return projected

    @property
    def dedup_name(self) -> str:
        return "time"

    @property
    def preserves_order(self) -> bool:
        return True


class YearTransform(TimeTransform[S]):
    """Transforms a datetime value into a year value.

    Example:
        >>> transform = YearTransform()
        >>> transform.transform(TimestampType())(1512151975038194)
        47
    """

    root: LiteralType["year"] = Field(default="year")

    def transform(self, source: IcebergType) -> Callable[[S | None], int | None]:
        if isinstance(source, DateType):

            def year_func(v: Any) -> int:
                if isinstance(v, py_datetime.date):
                    v = datetime.date_to_days(v)

                return datetime.days_to_years(v)

        elif isinstance(source, (TimestampType, TimestamptzType)):

            def year_func(v: Any) -> int:
                if isinstance(v, py_datetime.datetime):
                    v = datetime.datetime_to_micros(v)

                return datetime.micros_to_years(v)

        elif isinstance(source, (TimestampNanoType, TimestamptzNanoType)):

            def year_func(v: Any) -> int:
                # python datetime has no nanoseconds support.
                # nanosecond datetimes will be expressed as int as a workaround
                return datetime.nanos_to_years(v)

        else:
            raise ValueError(f"Cannot apply year transform for type: {source}")

        return lambda v: year_func(v) if v is not None else None

    def can_transform(self, source: IcebergType) -> bool:
        return isinstance(source, (DateType, TimestampType, TimestamptzType, TimestampNanoType, TimestamptzNanoType))

    @property
    def granularity(self) -> TimeResolution:
        return TimeResolution.YEAR

    def to_human_string(self, source_type: IcebergType, value: S | None) -> str:
        return datetime.to_human_year(value) if isinstance(value, int) else "null"

    def __repr__(self) -> str:
        """Return the string representation of the YearTransform class."""
        return "YearTransform()"

    def pyarrow_transform(self, source: IcebergType) -> "Callable[[pa.Array], pa.Array]":
        pa = try_import("pyarrow")
        pyiceberg_core_transform = try_import("pyiceberg_core", extras_name="pyiceberg-core").transform
        transform = _pyiceberg_transform_wrapper(pyiceberg_core_transform.year, expected_type=pa.int32())
        return lambda array: transform(_decode_dictionary(array))


class MonthTransform(TimeTransform[S]):
    """Transforms a datetime value into a month value.

    Example:
        >>> transform = MonthTransform()
        >>> transform.transform(DateType())(17501)
        575
    """

    root: LiteralType["month"] = Field(default="month")

    def transform(self, source: IcebergType) -> Callable[[S | None], int | None]:
        if isinstance(source, DateType):

            def month_func(v: Any) -> int:
                if isinstance(v, py_datetime.date):
                    v = datetime.date_to_days(v)

                return datetime.days_to_months(v)

        elif isinstance(source, (TimestampType, TimestamptzType)):

            def month_func(v: Any) -> int:
                if isinstance(v, py_datetime.datetime):
                    v = datetime.datetime_to_micros(v)

                return datetime.micros_to_months(v)

        elif isinstance(source, (TimestampNanoType, TimestamptzNanoType)):

            def month_func(v: Any) -> int:
                # python datetime has no nanoseconds support.
                # nanosecond datetimes will be expressed as int as a workaround
                return datetime.nanos_to_months(v)

        else:
            raise ValueError(f"Cannot apply month transform for type: {source}")

        return lambda v: month_func(v) if v is not None else None

    def can_transform(self, source: IcebergType) -> bool:
        return isinstance(source, (DateType, TimestampType, TimestamptzType, TimestampNanoType, TimestamptzNanoType))

    @property
    def granularity(self) -> TimeResolution:
        return TimeResolution.MONTH

    def to_human_string(self, source_type: IcebergType, value: S | None) -> str:
        return datetime.to_human_month(value) if isinstance(value, int) else "null"

    def __repr__(self) -> str:
        """Return the string representation of the MonthTransform class."""
        return "MonthTransform()"

    def pyarrow_transform(self, source: IcebergType) -> "Callable[[pa.Array], pa.Array]":
        pa = try_import("pyarrow")
        pyiceberg_core_transform = try_import("pyiceberg_core", extras_name="pyiceberg-core").transform

        transform = _pyiceberg_transform_wrapper(pyiceberg_core_transform.month, expected_type=pa.int32())
        return lambda array: transform(_decode_dictionary(array))


class DayTransform(TimeTransform[S]):
    """Transforms a datetime value into a day value.

    Example:
        >>> transform = DayTransform()
        >>> transform.transform(DateType())(17501)
        17501
    """

    root: LiteralType["day"] = Field(default="day")

    def transform(self, source: IcebergType) -> Callable[[S | None], int | None]:
        if isinstance(source, DateType):

            def day_func(v: Any) -> int:
                if isinstance(v, py_datetime.date):
                    v = datetime.date_to_days(v)

                return v

        elif isinstance(source, (TimestampType, TimestamptzType)):

            def day_func(v: Any) -> int:
                if isinstance(v, py_datetime.datetime):
                    v = datetime.datetime_to_micros(v)

                return datetime.micros_to_days(v)

        elif isinstance(source, (TimestampNanoType, TimestamptzNanoType)):

            def day_func(v: Any) -> int:
                # python datetime has no nanoseconds support.
                # nanosecond datetimes will be expressed as int as a workaround
                return datetime.nanos_to_days(v)

        else:
            raise ValueError(f"Cannot apply day transform for type: {source}")

        return lambda v: day_func(v) if v is not None else None

    def can_transform(self, source: IcebergType) -> bool:
        return isinstance(source, (DateType, TimestampType, TimestamptzType, TimestampNanoType, TimestamptzNanoType))

    def result_type(self, source: IcebergType) -> IcebergType:
        """Return the result type of a day transform.

        The physical representation conforms to the Iceberg spec as DateType is internally converted to int.
        The DateType returned here provides a more human-readable way to display the partition field.
        """
        return DateType()

    @property
    def granularity(self) -> TimeResolution:
        return TimeResolution.DAY

    def to_human_string(self, source_type: IcebergType, value: S | None) -> str:
        return datetime.to_human_day(value) if isinstance(value, int) else "null"

    def __repr__(self) -> str:
        """Return the string representation of the DayTransform class."""
        return "DayTransform()"

    def pyarrow_transform(self, source: IcebergType) -> "Callable[[pa.Array], pa.Array]":
        pa = try_import("pyarrow", extras_name="pyarrow")
        pyiceberg_core_transform = try_import("pyiceberg_core", extras_name="pyiceberg-core").transform

        transform = _pyiceberg_transform_wrapper(pyiceberg_core_transform.day, expected_type=pa.int32())
        return lambda array: transform(_decode_dictionary(array))


class HourTransform(TimeTransform[S]):
    """Transforms a datetime value into a hour value.

    Example:
        >>> transform = HourTransform()
        >>> transform.transform(TimestampType())(1512151975038194)
        420042
    """

    root: LiteralType["hour"] = Field(default="hour")

    def transform(self, source: IcebergType) -> Callable[[S | None], int | None]:
        if isinstance(source, (TimestampType, TimestamptzType)):

            def hour_func(v: Any) -> int:
                if isinstance(v, py_datetime.datetime):
                    v = datetime.datetime_to_micros(v)

                return datetime.micros_to_hours(v)

        elif isinstance(source, (TimestampNanoType, TimestamptzNanoType)):

            def hour_func(v: Any) -> int:
                # python datetime has no nanoseconds support.
                # nanosecond datetimes will be expressed as int as a workaround
                return datetime.nanos_to_hours(v)

        else:
            raise ValueError(f"Cannot apply hour transform for type: {source}")

        return lambda v: hour_func(v) if v is not None else None

    def can_transform(self, source: IcebergType) -> bool:
        return isinstance(source, (TimestampType, TimestamptzType, TimestampNanoType, TimestamptzNanoType))

    @property
    def granularity(self) -> TimeResolution:
        return TimeResolution.HOUR

    def to_human_string(self, source_type: IcebergType, value: S | None) -> str:
        return datetime.to_human_hour(value) if isinstance(value, int) else "null"

    def __repr__(self) -> str:
        """Return the string representation of the HourTransform class."""
        return "HourTransform()"

    def pyarrow_transform(self, source: IcebergType) -> "Callable[[pa.Array], pa.Array]":
        pyiceberg_core_transform = try_import("pyiceberg_core", extras_name="pyiceberg-core").transform

        transform = _pyiceberg_transform_wrapper(pyiceberg_core_transform.hour)
        return lambda array: transform(_decode_dictionary(array))


def _base64encode(buffer: bytes) -> str:
    """Convert bytes to base64 string."""
    return base64.b64encode(buffer).decode("ISO-8859-1")


class IdentityTransform(Transform[S, S]):
    """Transforms a value into itself.

    Example:
        >>> transform = IdentityTransform()
        >>> transform.transform(StringType())('hello-world')
        'hello-world'
    """

    root: LiteralType["identity"] = Field(default="identity")

    def __init__(self) -> None:
        super().__init__("identity")

    def transform(self, source: IcebergType) -> Callable[[S | None], S | None]:
        return lambda v: v

    def can_transform(self, source: IcebergType) -> bool:
        return source.is_primitive and not isinstance(source, (GeographyType, GeometryType))

    def result_type(self, source: IcebergType) -> IcebergType:
        return source

    def project(self, name: str, pred: BoundPredicate) -> UnboundPredicate | None:
        if isinstance(pred.term, BoundTransform):
            return _project_transform_predicate(self, name, pred)
        if isinstance(pred, BoundUnaryPredicate):
            return pred.as_unbound(Reference(name))
        if isinstance(pred, BoundLiteralPredicate):
            return pred.as_unbound(Reference(name), pred.literal)
        if isinstance(pred, BoundSetPredicate):
            return pred.as_unbound(Reference(name), pred.literals)
        return None

    def strict_project(self, name: str, pred: BoundPredicate) -> UnboundPredicate | None:
        if isinstance(pred, BoundUnaryPredicate):
            return pred.as_unbound(Reference(name))
        if isinstance(pred, BoundLiteralPredicate):
            return pred.as_unbound(Reference(name), pred.literal)
        if isinstance(pred, BoundSetPredicate):
            return pred.as_unbound(Reference(name), pred.literals)
        return None

    @property
    def preserves_order(self) -> bool:
        return True

    def satisfies_order_of(self, other: Transform[S, T]) -> bool:
        """Ordering by value is the same as long as the other preserves order."""
        return other.preserves_order

    def to_human_string(self, source_type: IcebergType, value: S | None) -> str:
        return _human_string(value, source_type) if value is not None else "null"

    def __str__(self) -> str:
        """Return the string representation of the IdentityTransform class."""
        return "identity"

    def __repr__(self) -> str:
        """Return the string representation of the IdentityTransform class."""
        return "IdentityTransform()"

    def pyarrow_transform(self, source: IcebergType) -> "Callable[[pa.Array], pa.Array]":
        return lambda v: v


_INT_MIN = -(2**31)
_LONG_MIN = -(2**63)


def _truncate_int(value: int) -> int:
    """Wrap a truncated int to the signed 32-bit range, matching Java overflow."""
    return (value - _INT_MIN) % (2**32) + _INT_MIN


def _truncate_long(value: int) -> int:
    """Wrap a truncated long to the signed 64-bit range, matching Java overflow."""
    return (value - _LONG_MIN) % (2**64) + _LONG_MIN


class TruncateTransform(Transform[S, S]):
    """A transform for truncating a value to a specified width.

    Args:
      width (int): The truncate width, should be positive.

    Raises:
      ValueError: If a type is provided that is incompatible with a Truncate transform.
    """

    root: str = Field()
    _source_type: IcebergType = PrivateAttr()
    _width: PositiveInt = PrivateAttr()

    def __init__(self, width: int, **data: Any) -> None:
        if width <= 0:
            raise ValueError(f"Invalid truncate width: {width} (must be > 0)")
        super().__init__(root=f"truncate[{width}]", **data)
        self._width = width

    def can_transform(self, source: IcebergType) -> bool:
        return isinstance(source, (IntegerType, LongType, StringType, BinaryType, DecimalType))

    def result_type(self, source: IcebergType) -> IcebergType:
        return source

    @property
    def preserves_order(self) -> bool:
        return True

    @property
    def source_type(self) -> IcebergType:
        return self._source_type

    def project(self, name: str, pred: BoundPredicate) -> UnboundPredicate | None:
        field_type = pred.term.ref().field.field_type

        if isinstance(pred.term, BoundTransform):
            return _project_transform_predicate(self, name, pred)

        if isinstance(pred, BoundUnaryPredicate):
            return pred.as_unbound(Reference(name))
        if isinstance(pred, BoundIn):
            return _set_apply_transform(name, pred, self.transform(field_type))
        if isinstance(field_type, (IntegerType, LongType, DecimalType)):
            if isinstance(pred, BoundLiteralPredicate):
                return _truncate_number(name, pred, self.transform(field_type))
        elif isinstance(field_type, (BinaryType, StringType)) and isinstance(pred, BoundLiteralPredicate):
            if isinstance(pred, BoundNotStartsWith):
                literal_width = len(pred.literal.value)
                if literal_width < self.width:
                    return pred.as_unbound(name, pred.literal.value)
                if literal_width == self.width:
                    return NotEqualTo(name, pred.literal.value)
                return None
            return _truncate_array(name, pred, self.transform(field_type))
        return None

    def strict_project(self, name: str, pred: BoundPredicate) -> UnboundPredicate | None:
        field_type = pred.term.ref().field.field_type

        if isinstance(pred.term, BoundTransform):
            return _project_transform_predicate(self, name, pred)

        if isinstance(pred, BoundUnaryPredicate):
            return pred.as_unbound(Reference(name))

        if isinstance(field_type, (IntegerType, LongType, DecimalType)):
            if isinstance(pred, BoundLiteralPredicate):
                return _truncate_number_strict(name, pred, self.transform(field_type))
            if isinstance(pred, BoundNotIn):
                return _set_apply_transform(name, pred, self.transform(field_type))
            return None

        if isinstance(pred, BoundLiteralPredicate):
            if isinstance(pred, BoundStartsWith):
                literal_width = len(pred.literal.value)
                if literal_width < self.width:
                    return pred.as_unbound(name, pred.literal.value)
                if literal_width == self.width:
                    return EqualTo(name, pred.literal.value)
                return None
            if isinstance(pred, BoundNotStartsWith):
                literal_width = len(pred.literal.value)
                if literal_width < self.width:
                    return pred.as_unbound(name, pred.literal.value)
                if literal_width == self.width:
                    return NotEqualTo(name, pred.literal.value)
                return pred.as_unbound(name, self.transform(field_type)(pred.literal.value))
            # ProjectionUtil.truncateArrayStrict(name, pred, this);
            return _truncate_array_strict(name, pred, self.transform(field_type))
        if isinstance(pred, BoundNotIn):
            return _set_apply_transform(name, pred, self.transform(field_type))
        return None

    @property
    def width(self) -> int:
        return self._width

    def transform(self, source: IcebergType) -> Callable[[S | None], S | None]:
        if isinstance(source, (IntegerType, LongType)):
            wrap = _truncate_int if isinstance(source, IntegerType) else _truncate_long

            def truncate_func(v: Any) -> Any:
                return wrap(v - v % self._width)

        elif isinstance(source, (StringType, BinaryType)):

            def truncate_func(v: Any) -> Any:
                return v[0 : min(self._width, len(v))]

        elif isinstance(source, DecimalType):

            def truncate_func(v: Any) -> Any:
                return truncate_decimal(v, self._width)

        else:
            raise ValueError(f"Cannot truncate for type: {source}")

        return lambda v: truncate_func(v) if v is not None else None

    def satisfies_order_of(self, other: Transform[S, T]) -> bool:
        if self == other:
            return True
        if isinstance(other, TruncateTransform):
            # Matches the Java implementation: a truncation satisfies the order of any truncation with a
            # width less than or equal to its own.
            return self.width >= other.width

        return False

    def to_human_string(self, source_type: IcebergType, value: S | None) -> str:
        if value is None:
            return "null"
        if isinstance(value, bytes):
            return _base64encode(value)
        return str(value)

    def __repr__(self) -> str:
        """Return the string representation of the TruncateTransform class."""
        return f"TruncateTransform(width={self._width})"

    def pyarrow_transform(self, source: IcebergType) -> "Callable[[pa.Array], pa.Array]":
        pyiceberg_core_transform = try_import("pyiceberg_core", extras_name="pyiceberg-core").transform

        transform = _pyiceberg_transform_wrapper(pyiceberg_core_transform.truncate, self._width)
        return lambda array: transform(_decode_dictionary(array))


@singledispatch
def _human_string(value: Any, _type: IcebergType) -> str:
    return str(value)


@_human_string.register(bytes)
def _(value: bytes, _type: IcebergType) -> str:
    return _base64encode(value)


@_human_string.register(int)
def _(value: int, _type: IcebergType) -> str:
    return _int_to_human_string(_type, value)


@_human_string.register(bool)
def _(value: bool, _type: IcebergType) -> str:
    return str(value).lower()


@_human_string.register(float)
def _(value: float, _type: IcebergType) -> str:
    # Match the shortest representations used by Float.toString/Double.toString since JDK 19.
    if not isinstance(_type, (FloatType, DoubleType)):
        return str(value)
    if math.isnan(value):
        return "NaN"
    if math.isinf(value):
        return "-Infinity" if value < 0 else "Infinity"
    if value == 0:
        return "-0.0" if math.copysign(1, value) < 0 else "0.0"

    is_float = isinstance(_type, FloatType)
    if is_float:
        try:
            packed_value = struct.pack(">f", value)
        except OverflowError:
            return "-Infinity" if value < 0 else "Infinity"
    else:
        packed_value = struct.pack(">d", value)

    pack_format = ">f" if is_float else ">d"
    value = struct.unpack(pack_format, packed_value)[0]
    bits = int.from_bytes(packed_value, byteorder="big")
    exponent_mask = 0x7F800000 if is_float else 0x7FF0000000000000
    max_precision = 9 if is_float else 17

    def round_trips(candidate: Decimal) -> bool:
        try:
            return struct.pack(pack_format, float(candidate)) == packed_value
        except OverflowError:
            return False

    with localcontext() as context:
        context.prec = 50
        exact_value = Decimal(value)

        # Java uses two significant digits for subnormal float and double values.
        min_precision = 2 if bits & exponent_mask == 0 else 1
        for precision in range(min_precision, max_precision + 1):
            rounded = Decimal(format(value, f".{precision}g"))
            if round_trips(rounded):
                return _decimal_to_java_floating_string(rounded)

            unit = Decimal(1).scaleb(exact_value.copy_abs().adjusted() - precision + 1)
            candidates = [candidate for candidate in (rounded - unit, rounded + unit) if round_trips(candidate)]
            if candidates:
                nearest = min(
                    candidates,
                    key=lambda candidate: (abs(candidate - exact_value), int(candidate.as_tuple().digits[-1]) % 2),
                )
                return _decimal_to_java_floating_string(nearest)

    raise ArithmeticError(f"Unable to format {value!r} as a Java {'float' if is_float else 'double'}")


def _decimal_to_java_floating_string(value: Decimal) -> str:
    sign = "-" if value.is_signed() else ""
    decimal_value = value.copy_abs()
    parts = decimal_value.as_tuple()
    digits = "".join(str(digit) for digit in parts.digits)
    exponent = parts.exponent
    if not isinstance(exponent, int):
        raise ArithmeticError(f"Unable to format non-finite decimal {value!r}")
    while len(digits) > 1 and digits.endswith("0"):
        digits = digits[:-1]
        exponent += 1

    scientific_exponent = len(digits) + exponent - 1
    if scientific_exponent < -3 or scientific_exponent >= 7:
        return f"{sign}{digits[0]}.{digits[1:] or '0'}E{scientific_exponent}"

    decimal_point = scientific_exponent + 1
    if decimal_point <= 0:
        formatted = f"0.{'0' * -decimal_point}{digits}"
    elif decimal_point >= len(digits):
        formatted = f"{digits}{'0' * (decimal_point - len(digits))}.0"
    else:
        formatted = f"{digits[:decimal_point]}.{digits[decimal_point:]}"
    return sign + formatted


@singledispatch
def _int_to_human_string(_type: IcebergType, value: int) -> str:
    return str(value)


@_int_to_human_string.register(DateType)
def _(_type: IcebergType, value: int) -> str:
    return datetime.to_human_day(value)


@_int_to_human_string.register(TimeType)
def _(_type: IcebergType, value: int) -> str:
    return datetime.to_human_time(value)


@_int_to_human_string.register(TimestampType)
def _(_type: IcebergType, value: int) -> str:
    return datetime.to_human_timestamp(value)


@_int_to_human_string.register(TimestamptzType)
def _(_type: IcebergType, value: int) -> str:
    return datetime.to_human_timestamptz(value)


@_int_to_human_string.register(TimestampNanoType)
def _(_type: IcebergType, value: int) -> str:
    return datetime.to_human_timestamp_ns(value)


@_int_to_human_string.register(TimestamptzNanoType)
def _(_type: IcebergType, value: int) -> str:
    return datetime.to_human_timestamptz_ns(value)


class UnknownTransform(Transform[S, T]):
    """A transform that represents when an unknown transform is provided.

    Args:
      transform (str): A string name of a transform.

    Keyword Args:
      source_type (IcebergType): An Iceberg `Type`.
    """

    root: LiteralType["unknown"] = Field(default="unknown")
    _transform: str = PrivateAttr()

    def __init__(self, transform: str, **data: Any):
        super().__init__(**data)
        self._transform = transform

    def transform(self, source: IcebergType) -> Callable[[S | None], T | None]:
        raise AttributeError(f"Cannot apply unsupported transform: {self}")

    def can_transform(self, source: IcebergType) -> bool:
        return False

    def result_type(self, source: IcebergType) -> StringType:
        return StringType()

    def project(self, name: str, pred: BoundPredicate) -> UnboundPredicate | None:
        return None

    def strict_project(self, name: str, pred: BoundPredicate) -> UnboundPredicate | None:
        return None

    def __str__(self) -> str:
        """Return the original transform name so it round-trips through serialization."""
        return self._transform

    def __repr__(self) -> str:
        """Return the string representation of the UnknownTransform class."""
        return f"UnknownTransform(transform={self._transform!r})"

    def __eq__(self, other: object) -> bool:
        """Compare the preserved transform name, since every unknown transform shares one root value."""
        if isinstance(other, UnknownTransform):
            return self._transform == other._transform
        return False

    def __hash__(self) -> int:
        """Hash the preserved transform name so distinct unknown transforms do not collide."""
        return hash((self.root, self._transform))

    def pyarrow_transform(self, source: IcebergType) -> "Callable[[pa.Array], pa.Array]":
        raise NotImplementedError


class VoidTransform(Transform[S, None], Singleton):
    """A transform that always returns None."""

    root: str = "void"

    def transform(self, source: IcebergType) -> Callable[[S | None], T | None]:
        return lambda v: None

    def can_transform(self, source: IcebergType) -> bool:
        return True

    def result_type(self, source: IcebergType) -> IcebergType:
        return source

    def project(self, name: str, pred: BoundPredicate) -> UnboundPredicate | None:
        return None

    def strict_project(self, name: str, pred: BoundPredicate) -> UnboundPredicate | None:
        return None

    def to_human_string(self, source_type: IcebergType, value: S | None) -> str:
        return "null"

    def __repr__(self) -> str:
        """Return the string representation of the VoidTransform class."""
        return "VoidTransform()"

    def pyarrow_transform(self, source: IcebergType) -> "Callable[[pa.Array], pa.Array]":
        try:
            import pyarrow as pa
        except ModuleNotFoundError as e:
            raise ModuleNotFoundError("For partition transforms, PyArrow needs to be installed") from e

        return lambda arr: pa.nulls(len(arr), type=arr.type)


def _truncate_number(
    name: str, pred: BoundLiteralPredicate, transform: Callable[[Any | None], Any | None]
) -> UnboundPredicate | None:
    boundary = pred.literal

    if not isinstance(boundary, (LongLiteral, DecimalLiteral, DateLiteral, TimestampLiteral, TimestampNanoLiteral)):
        raise ValueError(f"Expected a numeric literal, got: {type(boundary)}")

    if isinstance(pred, BoundLessThan):
        return LessThanOrEqual(Reference(name), _transform_literal(transform, boundary.decrement()))
    if isinstance(pred, BoundLessThanOrEqual):
        return LessThanOrEqual(Reference(name), _transform_literal(transform, boundary))
    if isinstance(pred, BoundGreaterThan):
        return GreaterThanOrEqual(Reference(name), _transform_literal(transform, boundary.increment()))
    if isinstance(pred, BoundGreaterThanOrEqual):
        return GreaterThanOrEqual(Reference(name), _transform_literal(transform, boundary))
    if isinstance(pred, BoundEqualTo):
        return EqualTo(Reference(name), _transform_literal(transform, boundary))
    return None


def _truncate_number_strict(
    name: str, pred: BoundLiteralPredicate, transform: Callable[[Any | None], Any | None]
) -> UnboundPredicate | None:
    boundary = pred.literal

    if not isinstance(boundary, (LongLiteral, DecimalLiteral, DateLiteral, TimestampLiteral, TimestampNanoLiteral)):
        raise ValueError(f"Expected a numeric literal, got: {type(boundary)}")

    if isinstance(pred, BoundLessThan):
        return LessThan(Reference(name), _transform_literal(transform, boundary))
    if isinstance(pred, BoundLessThanOrEqual):
        return LessThan(Reference(name), _transform_literal(transform, boundary.increment()))
    if isinstance(pred, BoundGreaterThan):
        return GreaterThan(Reference(name), _transform_literal(transform, boundary))
    if isinstance(pred, BoundGreaterThanOrEqual):
        return GreaterThan(Reference(name), _transform_literal(transform, boundary.decrement()))
    if isinstance(pred, BoundNotEqualTo):
        return NotEqualTo(Reference(name), _transform_literal(transform, boundary))
    if isinstance(pred, BoundEqualTo):
        # there is no predicate that guarantees equality because adjacent longs transform to the
        # same value
        return None
    return None


def _truncate_array_strict(
    name: str, pred: BoundLiteralPredicate, transform: Callable[[Any | None], Any | None]
) -> UnboundPredicate | None:
    boundary = pred.literal

    if isinstance(pred, (BoundLessThan, BoundLessThanOrEqual)):
        return LessThan(Reference(name), _transform_literal(transform, boundary))
    if isinstance(pred, (BoundGreaterThan, BoundGreaterThanOrEqual)):
        return GreaterThan(Reference(name), _transform_literal(transform, boundary))
    if isinstance(pred, BoundNotEqualTo):
        return NotEqualTo(Reference(name), _transform_literal(transform, boundary))
    return None


def _truncate_array(
    name: str, pred: BoundLiteralPredicate, transform: Callable[[Any | None], Any | None]
) -> UnboundPredicate | None:
    boundary = pred.literal

    if isinstance(pred, (BoundLessThan, BoundLessThanOrEqual)):
        return LessThanOrEqual(Reference(name), _transform_literal(transform, boundary))
    if isinstance(pred, (BoundGreaterThan, BoundGreaterThanOrEqual)):
        return GreaterThanOrEqual(Reference(name), _transform_literal(transform, boundary))
    if isinstance(pred, BoundEqualTo):
        return EqualTo(Reference(name), _transform_literal(transform, boundary))
    if isinstance(pred, BoundStartsWith):
        return StartsWith(Reference(name), _transform_literal(transform, boundary))
    if isinstance(pred, BoundNotStartsWith):
        return NotStartsWith(Reference(name), _transform_literal(transform, boundary))
    return None


def _project_transform_predicate(
    transform: Transform[Any, Any], partition_name: str, pred: BoundPredicate
) -> UnboundPredicate | None:
    term = pred.term
    if isinstance(term, BoundTransform) and transform == term.transform:
        return _remove_transform(partition_name, pred)
    return None


def _remove_transform(partition_name: str, pred: BoundPredicate) -> UnboundPredicate:
    if isinstance(pred, BoundUnaryPredicate):
        return pred.as_unbound(Reference(partition_name))
    if isinstance(pred, BoundLiteralPredicate):
        return pred.as_unbound(Reference(partition_name), pred.literal)
    if isinstance(pred, BoundSetPredicate):
        return pred.as_unbound(Reference(partition_name), pred.literals)
    raise ValueError(f"Cannot replace transform in unknown predicate: {pred}")


def _set_apply_transform(name: str, pred: BoundSetPredicate, transform: Callable[[Any], Any]) -> UnboundPredicate:
    literals = pred.literals
    if isinstance(pred, BoundSetPredicate):
        transformed_literals = {_transform_literal(transform, literal) for literal in literals}
        return pred.as_unbound(Reference(name=name), literals=transformed_literals)
    raise ValueError(f"Unknown BoundSetPredicate: {pred}")


def _with_next_of_negatives(set_type: type[SetPredicate], term: UnboundTerm, values: set[int]) -> SetPredicate:
    """Build an In or NotIn on the values, plus the value one larger than each negative value."""
    return set_type(term, values | {value + 1 for value in values if value < 0})


class BoundTransform(BoundTerm):
    """A transform expression."""

    transform: Transform[Any, Any]

    def __init__(self, term: BoundTerm, transform: Transform[Any, Any]):
        self.term: BoundTerm = term
        self.transform = transform
