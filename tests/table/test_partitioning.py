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
from decimal import Decimal
from typing import Any
from uuid import UUID

import pytest

from pyiceberg.exceptions import ValidationError
from pyiceberg.partitioning import (
    UNPARTITIONED_PARTITION_SPEC,
    PartitionField,
    PartitionSpec,
    partition_record_value,
    validate_partition_name,
)
from pyiceberg.schema import Schema
from pyiceberg.transforms import (
    BucketTransform,
    DayTransform,
    HourTransform,
    IdentityTransform,
    MonthTransform,
    TruncateTransform,
    UnknownTransform,
    VoidTransform,
    YearTransform,
)
from pyiceberg.typedef import Record
from pyiceberg.types import (
    BinaryType,
    DateType,
    DecimalType,
    DoubleType,
    FixedType,
    FloatType,
    IntegerType,
    LongType,
    NestedField,
    PrimitiveType,
    StringType,
    StructType,
    TimestampNanoType,
    TimestampType,
    TimestamptzNanoType,
    TimestamptzType,
    TimeType,
    UUIDType,
)


def test_partition_field_init() -> None:
    bucket_transform = BucketTransform(100)  # type: ignore
    partition_field = PartitionField(3, 1000, bucket_transform, "id")

    assert partition_field.source_id == 3
    assert partition_field.field_id == 1000
    assert partition_field.transform == bucket_transform
    assert partition_field.name == "id"
    assert partition_field == partition_field
    assert str(partition_field) == "1000: id: bucket[100](3)"
    assert (
        repr(partition_field)
        == "PartitionField(source_id=3, field_id=1000, transform=BucketTransform(num_buckets=100), name='id')"
    )


def test_unpartitioned_partition_spec_repr() -> None:
    assert repr(PartitionSpec()) == "PartitionSpec(spec_id=0)"


def test_partition_spec_init() -> None:
    bucket_transform: BucketTransform = BucketTransform(4)  # type: ignore

    id_field1 = PartitionField(3, 1001, bucket_transform, "id")
    partition_spec1 = PartitionSpec(id_field1)

    assert partition_spec1.spec_id == 0
    assert partition_spec1 == partition_spec1
    assert partition_spec1 != id_field1
    assert str(partition_spec1) == f"[\n  {id_field1!s}\n]"
    assert not partition_spec1.is_unpartitioned()
    # only differ by PartitionField field_id
    id_field2 = PartitionField(3, 1002, bucket_transform, "id")
    partition_spec2 = PartitionSpec(id_field2)
    assert partition_spec1 != partition_spec2
    assert partition_spec1.compatible_with(partition_spec2)
    assert partition_spec1.fields_by_source_id(3) == [id_field1]
    # Does not exist
    assert partition_spec1.fields_by_source_id(1925) == []


def test_partition_compatible_with() -> None:
    bucket_transform: BucketTransform = BucketTransform(4)  # type: ignore
    field1 = PartitionField(3, 100, bucket_transform, "id")
    field2 = PartitionField(3, 102, bucket_transform, "id")
    lhs = PartitionSpec(
        field1,
    )
    rhs = PartitionSpec(field1, field2)
    assert not lhs.compatible_with(rhs)


def test_partition_compatible_with_compares_every_source_id() -> None:
    # multi-argument fields differ in their later source ids, which the first one cannot show
    lhs = PartitionSpec.model_validate(
        {"spec-id": 0, "fields": [{"field-id": 1000, "name": "p", "source-ids": [1, 2], "transform": "zorder(a,b)"}]}
    )
    rhs = PartitionSpec.model_validate(
        {"spec-id": 0, "fields": [{"field-id": 1000, "name": "p", "source-ids": [1, 3], "transform": "zorder(a,c)"}]}
    )

    assert not lhs.compatible_with(rhs)
    assert lhs.compatible_with(lhs)


def test_unpartitioned() -> None:
    assert len(UNPARTITIONED_PARTITION_SPEC.fields) == 0
    assert UNPARTITIONED_PARTITION_SPEC.is_unpartitioned()
    assert str(UNPARTITIONED_PARTITION_SPEC) == "[]"


def test_serialize_unpartitioned_spec() -> None:
    assert UNPARTITIONED_PARTITION_SPEC.model_dump_json() == """{"spec-id":0,"fields":[]}"""


def test_serialize_partition_spec() -> None:
    partitioned = PartitionSpec(
        PartitionField(source_id=1, field_id=1000, transform=TruncateTransform(width=19), name="str_truncate"),
        PartitionField(source_id=2, field_id=1001, transform=BucketTransform(num_buckets=25), name="int_bucket"),
        spec_id=3,
    )
    assert partitioned.model_dump_json() == (
        '{"spec-id":3,"fields":['
        '{"source-id":1,"field-id":1000,"transform":"truncate[19]","name":"str_truncate"},'
        '{"source-id":2,"field-id":1001,"transform":"bucket[25]","name":"int_bucket"}]}'
    )


def test_deserialize_unpartition_spec() -> None:
    json_partition_spec = """{"spec-id":0,"fields":[]}"""
    spec = PartitionSpec.model_validate_json(json_partition_spec)

    assert spec == PartitionSpec(spec_id=0)


def test_deserialize_partition_spec() -> None:
    json_partition_spec = (
        '{"spec-id": 3, "fields": ['
        '{"source-id": 1, "field-id": 1000, "transform": "truncate[19]", "name": "str_truncate"}, '
        '{"source-id": 2, "field-id": 1001, "transform": "bucket[25]", "name": "int_bucket"}]}'
    )

    spec = PartitionSpec.model_validate_json(json_partition_spec)

    assert spec == PartitionSpec(
        PartitionField(source_id=1, field_id=1000, transform=TruncateTransform(width=19), name="str_truncate"),
        PartitionField(source_id=2, field_id=1001, transform=BucketTransform(num_buckets=25), name="int_bucket"),
        spec_id=3,
    )


def test_partition_spec_to_path() -> None:
    schema = Schema(
        NestedField(field_id=1, name="str", field_type=StringType(), required=False),
        NestedField(field_id=2, name="other_str", field_type=StringType(), required=False),
        NestedField(field_id=3, name="int", field_type=IntegerType(), required=True),
    )

    spec = PartitionSpec(
        PartitionField(source_id=1, field_id=1000, transform=TruncateTransform(width=19), name="my#str%bucket"),
        PartitionField(source_id=2, field_id=1001, transform=IdentityTransform(), name="other str+bucket"),
        PartitionField(source_id=3, field_id=1002, transform=BucketTransform(num_buckets=25), name="my!int:bucket"),
        spec_id=3,
    )

    record = Record("my+str", "( )", 10)

    # Both partition field names and values should be URL encoded, with spaces mapping to plus signs, to match the Java
    # behaviour: https://github.com/apache/iceberg/blob/ca3db931b0f024f0412084751ac85dd4ef2da7e7/api/src/main/java/org/apache/iceberg/PartitionSpec.java#L198-L204
    assert spec.partition_to_path(record, schema) == "my%23str%25bucket=my%2Bstr/other+str%2Bbucket=%28+%29/my%21int%3Abucket=10"


def test_partition_spec_to_path_asterisk_and_tilde() -> None:
    schema = Schema(NestedField(field_id=1, name="str", field_type=StringType(), required=False))
    spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="my*str~field"))

    # java.net.URLEncoder leaves "*" as is and escapes "~"
    assert spec.partition_to_path(Record("a*b~c-d_e.f"), schema) == "my*str%7Efield=a*b%7Ec-d_e.f"


def test_partition_spec_to_path_dropped_source_id() -> None:
    schema = Schema(
        NestedField(field_id=1, name="str", field_type=StringType(), required=False),
        NestedField(field_id=2, name="other_str", field_type=StringType(), required=False),
        NestedField(field_id=3, name="int", field_type=IntegerType(), required=True),
    )

    spec = PartitionSpec(
        PartitionField(source_id=1, field_id=1000, transform=TruncateTransform(width=19), name="my#str%bucket"),
        PartitionField(source_id=2, field_id=1001, transform=IdentityTransform(), name="other str+bucket"),
        # Point partition field to missing source id
        PartitionField(source_id=4, field_id=1002, transform=BucketTransform(num_buckets=25), name="my!int:bucket"),
        spec_id=3,
    )

    record = Record("my+str", "( )", 10)

    # Both partition field names and values should be URL encoded, with spaces mapping to plus signs, to match the Java
    # behaviour: https://github.com/apache/iceberg/blob/ca3db931b0f024f0412084751ac85dd4ef2da7e7/api/src/main/java/org/apache/iceberg/PartitionSpec.java#L198-L204
    assert spec.partition_to_path(record, schema) == "my%23str%25bucket=my%2Bstr/other+str%2Bbucket=%28+%29/my%21int%3Abucket=10"


def test_partition_from_path_identity() -> None:
    schema = Schema(
        NestedField(field_id=1, name="foo", field_type=StringType(), required=False),
        NestedField(field_id=2, name="baz", field_type=IntegerType(), required=True),
    )
    spec = PartitionSpec(
        PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="foo"),
        PartitionField(source_id=2, field_id=1001, transform=IdentityTransform(), name="baz"),
        spec_id=0,
    )

    assert spec._partition_from_path("s3://bucket/table/data/foo=hello/baz=123/00000-0.parquet", schema) == Record("hello", 123)


def test_partition_from_path_empty_string() -> None:
    schema = Schema(
        NestedField(field_id=1, name="foo", field_type=StringType(), required=False),
        NestedField(field_id=2, name="baz", field_type=IntegerType(), required=False),
    )
    spec = PartitionSpec(
        PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="foo"),
        PartitionField(source_id=2, field_id=1001, transform=IdentityTransform(), name="baz"),
        spec_id=0,
    )

    # An empty string is a real partition value, distinct from __HIVE_DEFAULT_PARTITION__
    assert spec._partition_from_path("s3://bucket/table/data/foo=/baz=123/00000-0.parquet", schema) == Record("", 123)
    assert spec._partition_from_path(
        "s3://bucket/table/data/foo=__HIVE_DEFAULT_PARTITION__/baz=123/00000-0.parquet", schema
    ) == Record(None, 123)
    # Round-trips with partition_to_path, which writes foo= for an empty string
    path = spec.partition_to_path(Record("", 123), schema)
    assert spec._partition_from_path(f"s3://bucket/table/data/{path}/00000-0.parquet", schema) == Record("", 123)
    # An empty value for a non-string field keeps the existing behaviour of inferring null
    assert spec._partition_from_path("s3://bucket/table/data/foo=hello/baz=/00000-0.parquet", schema) == Record("hello", None)


def test_partition_from_path_with_void_field() -> None:
    schema = Schema(
        NestedField(field_id=1, name="foo", field_type=StringType(), required=False),
        NestedField(field_id=2, name="bar", field_type=StringType(), required=False),
        NestedField(field_id=3, name="baz", field_type=IntegerType(), required=False),
    )
    for void_source_id in (2, 99):  # 99 is not in the schema, like a dropped column
        for void_position in range(3):
            fields = [
                PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="foo"),
                PartitionField(source_id=3, field_id=1001, transform=IdentityTransform(), name="baz"),
            ]
            void_field = PartitionField(source_id=void_source_id, field_id=1002, transform=VoidTransform(), name="bar")
            fields.insert(void_position, void_field)
            expected: list[str | int | None] = ["hello", 123]
            expected.insert(void_position, None)

            spec = PartitionSpec(*fields)

            # Without the void field, and as written by partition_to_path
            paths = ["foo=hello/baz=123", spec.partition_to_path(Record(*expected), schema)]
            assert paths[1].count("bar=null") == 1
            for path in paths:
                assert spec._partition_from_path(f"s3://bucket/table/data/{path}/00000-0.parquet", schema) == Record(*expected)


def test_partition_from_path_multiple_void_fields() -> None:
    schema = Schema(
        NestedField(field_id=1, name="foo", field_type=StringType(), required=False),
        NestedField(field_id=2, name="bar", field_type=StringType(), required=False),
    )
    spec = PartitionSpec(
        PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="foo"),
        PartitionField(source_id=2, field_id=1001, transform=VoidTransform(), name="bar"),
        PartitionField(source_id=3, field_id=1002, transform=VoidTransform(), name="baz"),
    )
    expected = Record("hello", None, None)
    for path in ["foo=hello", "foo=hello/bar=null", "foo=hello/baz=null", "foo=hello/bar=null/baz=null"]:
        assert spec._partition_from_path(f"s3://bucket/table/data/{path}/00000-0.parquet", schema) == expected

    for path in ["other=1", "foo=hello/other=1", "foo=hello/baz=null/bar=null", "bar=null/baz=null", "foo/bar=null"]:
        assert spec._partition_from_path(f"s3://bucket/table/data/{path}/00000-0.parquet", schema) is None


def test_partition_from_path_only_void_fields() -> None:
    schema = Schema(NestedField(field_id=1, name="foo", field_type=StringType(), required=False))
    spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=VoidTransform(), name="foo"))
    assert spec._partition_from_path("s3://bucket/table/data/foo=hello/00000-0.parquet", schema) is None


def test_partition_from_path_unpartitioned() -> None:
    schema = Schema(NestedField(field_id=1, name="foo", field_type=StringType(), required=False))
    assert UNPARTITIONED_PARTITION_SPEC._partition_from_path("s3://bucket/table/data/00000-0.parquet", schema) is None


def test_partition_from_path_not_hive_style() -> None:
    schema = Schema(NestedField(field_id=1, name="foo", field_type=StringType(), required=False))
    spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="foo"), spec_id=0)

    assert spec._partition_from_path("s3://bucket/table/data/00000-0.parquet", schema) is None


def test_partition_from_path_field_name_mismatch() -> None:
    schema = Schema(NestedField(field_id=1, name="foo", field_type=StringType(), required=False))
    spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="foo"), spec_id=0)

    assert spec._partition_from_path("s3://bucket/table/data/wrong=hello/00000-0.parquet", schema) is None


def test_partition_from_path_field_name_case_insensitive() -> None:
    schema = Schema(NestedField(field_id=1, name="i", field_type=IntegerType(), required=True))
    spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="i"), spec_id=0)

    assert spec._partition_from_path("s3://bucket/table/data/I=123/00000-0.parquet", schema) == Record(123)


def test_partition_from_path_unparsable_value() -> None:
    schema = Schema(NestedField(field_id=1, name="dt", field_type=DateType(), required=False))
    spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="dt"), spec_id=0)

    for value in ("not-a-date", "2024-02-30", "19789"):
        assert spec._partition_from_path(f"s3://bucket/table/data/dt={value}/00000-0.parquet", schema) is None


def test_partition_from_path_date_and_time_types() -> None:
    cases: list[tuple[PrimitiveType, str, int]] = [
        (DateType(), "2024-03-07", 19789),
        (DateType(), "1969-12-31", -1),
        (TimeType(), "12:30:01.000001", 45_001_000_001),
        (TimestampType(), "2024-03-07T12:30:01.000001", 1_709_814_601_000_001),
        (TimestamptzType(), "2024-03-07T12:30:01.000001+00:00", 1_709_814_601_000_001),
        (TimestampNanoType(), "2024-03-07T12:30:01.000000001", 1_709_814_601_000_000_001),
        (TimestamptzNanoType(), "2024-03-07T12:30:01.000000001+00:00", 1_709_814_601_000_000_001),
    ]
    for field_type, path_value, expected in cases:
        schema = Schema(NestedField(field_id=1, name="ts", field_type=field_type, required=False))
        spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="ts"))

        assert spec._partition_from_path(f"s3://bucket/table/data/ts={path_value}/00000-0.parquet", schema) == Record(expected)
        # The path that PyIceberg writes reads back as the same value
        path = spec.partition_to_path(Record(expected), schema)
        assert spec._partition_from_path(f"s3://bucket/table/data/{path}/00000-0.parquet", schema) == Record(expected)
        for null_value in ("", "__HIVE_DEFAULT_PARTITION__"):
            assert spec._partition_from_path(f"s3://bucket/table/data/ts={null_value}/00000-0.parquet", schema) == Record(None)


def test_partition_from_path_bucket_transform_unsupported() -> None:
    schema = Schema(NestedField(field_id=1, name="int", field_type=IntegerType(), required=True))
    spec = PartitionSpec(
        PartitionField(source_id=1, field_id=1000, transform=BucketTransform(num_buckets=3), name="int_bucket"), spec_id=0
    )

    assert spec._partition_from_path("s3://bucket/table/data/int_bucket=1/00000-0.parquet", schema) is None


def test_partition_from_path_truncate_transform_unsupported() -> None:
    schema = Schema(NestedField(field_id=1, name="str", field_type=StringType(), required=False))
    spec = PartitionSpec(
        PartitionField(source_id=1, field_id=1000, transform=TruncateTransform(width=3), name="str_trunc"), spec_id=0
    )

    assert spec._partition_from_path("s3://bucket/table/data/str_trunc=abc/00000-0.parquet", schema) is None


def test_partition_from_path_identity_binary_unsupported() -> None:
    schema = Schema(NestedField(field_id=1, name="bin", field_type=BinaryType(), required=False))
    spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="bin"), spec_id=0)

    # base64-encoded path value, not decodable back to bytes
    assert spec._partition_from_path("s3://bucket/table/data/bin=YWJj/00000-0.parquet", schema) is None


def test_partition_from_path_time_transform_unsupported() -> None:
    schema = Schema(NestedField(field_id=1, name="date", field_type=DateType(), required=False))
    spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=MonthTransform(), name="date_month"), spec_id=0)

    # calendar string in path, not the raw int
    assert spec._partition_from_path("s3://bucket/table/data/date_month=2024-03/00000-0.parquet", schema) is None


def test_partition_from_path_void_transform_unsupported() -> None:
    schema = Schema(NestedField(field_id=1, name="foo", field_type=StringType(), required=False))
    spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=VoidTransform(), name="foo_null"), spec_id=0)

    assert spec._partition_from_path("s3://bucket/table/data/foo_null=null/00000-0.parquet", schema) is None


def test_partition_from_path_url_encoded_value() -> None:
    schema = Schema(NestedField(field_id=1, name="foo", field_type=StringType(), required=False))
    spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="foo"), spec_id=0)

    assert spec._partition_from_path("s3://bucket/table/data/foo=a%2Bb/00000-0.parquet", schema) == Record("a+b")
    # only %XX is unescaped, like Spark's partition discovery
    assert spec._partition_from_path("s3://bucket/table/data/foo=a+b/00000-0.parquet", schema) == Record("a+b")
    assert spec._partition_from_path("s3://bucket/table/data/foo=a%20b/00000-0.parquet", schema) == Record("a b")


def test_partition_type(table_schema_simple: Schema) -> None:
    spec = PartitionSpec(
        PartitionField(source_id=1, field_id=1000, transform=TruncateTransform(width=19), name="str_truncate"),
        PartitionField(source_id=2, field_id=1001, transform=BucketTransform(num_buckets=25), name="int_bucket"),
        spec_id=3,
    )

    assert spec.partition_type(table_schema_simple) == StructType(
        NestedField(field_id=1000, name="str_truncate", field_type=StringType(), required=False),
        # Optional although bar is required, as in Java: a void transform or a NULL parent struct can still give NULL
        NestedField(field_id=1001, name="int_bucket", field_type=IntegerType(), required=False),
    )


def test_partition_type_missing_source_field(table_schema_simple: Schema) -> None:
    spec = PartitionSpec(
        PartitionField(source_id=1, field_id=1000, transform=TruncateTransform(width=19), name="str_truncate"),
        PartitionField(source_id=10, field_id=1001, transform=BucketTransform(num_buckets=25), name="int_bucket"),
        spec_id=3,
    )

    assert spec.partition_type(table_schema_simple) == StructType(
        NestedField(field_id=1000, name="str_truncate", field_type=StringType(), required=False),
        NestedField(field_id=1001, name="int_bucket", field_type=IntegerType(), required=False),
    )


def test_validate_partition_name_with_dropped_source_column() -> None:
    # Columns 2 and 3 were dropped, and columns 4 and 5 reuse the names of the partition fields sourced from them
    schema = Schema(
        NestedField(1, "id", LongType(), required=True),
        NestedField(4, "category", StringType(), required=False),
        NestedField(5, "ts_day", DateType(), required=False),
        NestedField(6, "loc", StructType(NestedField(7, "city", StringType(), required=False)), required=False),
    )
    validate_partition_name("category", IdentityTransform(), 2, schema, set())
    validate_partition_name("category", VoidTransform(), 2, schema, set())
    validate_partition_name("ts_day", DayTransform(), 3, schema, set())

    # The checks that do not look at the schema still apply
    with pytest.raises(ValueError, match="Undefined name"):
        validate_partition_name("", IdentityTransform(), 2, schema, set())
    with pytest.raises(ValueError, match="Partition name has to be unique: category"):
        validate_partition_name("category", IdentityTransform(), 2, schema, {"category"})

    # A field whose source column still exists, also a nested one, cannot take the name of another column
    with pytest.raises(ValueError, match="Cannot create identity partition sourced from different field in schema: category"):
        validate_partition_name("category", IdentityTransform(), 1, schema, set())
    with pytest.raises(ValueError, match="Cannot create partition with a name that exists in schema: ts_day"):
        validate_partition_name("ts_day", BucketTransform(16), 7, schema, set())


def test_uuid_identity_partition_record_value_and_path() -> None:
    schema = Schema(NestedField(field_id=1, name="u", field_type=UUIDType(), required=False))
    spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="u"))
    value = UUID(int=1)
    for raw in (value, value.bytes):
        assert partition_record_value(spec.fields[0], raw, schema) == value, raw
    # The partition path holds the uuid string, as in Java
    assert spec.partition_to_path(Record(value), schema) == "u=00000000-0000-0000-0000-000000000001"


def test_float_identity_partition_paths() -> None:
    for source_type, value, expected in (
        (FloatType(), 0.10000000149011612, "f=0.1"),
        (DoubleType(), 1.0e7, "f=1.0E7"),
        (FloatType(), 1.0e39, "f=Infinity"),
        (FloatType(), -1.0e39, "f=-Infinity"),
    ):
        schema = Schema(NestedField(field_id=1, name="f", field_type=source_type, required=False))
        spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="f"))

        assert spec.partition_to_path(Record(value), schema) == expected


def test_timestamp_ns_identity_partition_path() -> None:
    schema = Schema(
        NestedField(field_id=1, name="ts", field_type=TimestampNanoType(), required=False),
        NestedField(field_id=2, name="tstz", field_type=TimestamptzNanoType(), required=False),
    )
    spec = PartitionSpec(
        PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="ts"),
        PartitionField(source_id=2, field_id=1001, transform=IdentityTransform(), name="tstz"),
    )
    value = 1512151975038194789
    # The partition path holds the ISO timestamp, as in Java
    assert (
        spec.partition_to_path(Record(value, value), schema)
        == "ts=2017-12-01T18%3A12%3A55.038194789/tstz=2017-12-01T18%3A12%3A55.038194789%2B00%3A00"
    )


@pytest.mark.parametrize(
    "source_type, value",
    [
        (IntegerType(), 22),
        (LongType(), 22),
        (DecimalType(9, 5), Decimal("19.25")),
        (DateType(), datetime.date(1925, 5, 22)),
        (TimeType(), datetime.time(19, 25, 00)),
        (TimestampType(), datetime.datetime(2022, 5, 1, 22, 1, 1)),
        (TimestamptzType(), datetime.datetime(2022, 5, 1, 22, 1, 1, tzinfo=datetime.UTC)),
        (StringType(), "abc"),
        (UUIDType(), UUID("12345678-1234-5678-1234-567812345678").bytes),
        (FixedType(5), 'b"\x8e\xd1\x87\x01"'),
        (BinaryType(), b"\x8e\xd1\x87\x01"),
    ],
)
def test_transform_consistency_with_pyarrow_transform(source_type: PrimitiveType, value: Any) -> None:
    import pyarrow as pa

    all_transforms = [  # type: ignore
        IdentityTransform(),
        BucketTransform(10),
        TruncateTransform(10),
        YearTransform(),
        MonthTransform(),
        DayTransform(),
        HourTransform(),
    ]
    for t in all_transforms:
        if t.can_transform(source_type):
            assert t.transform(source_type)(value) == t.pyarrow_transform(source_type)(pa.array([value])).to_pylist()[0]


def test_deserialize_partition_field_v2() -> None:
    json_partition_spec = """{"source-id": 1, "field-id": 1000, "transform": "truncate[19]", "name": "str_truncate"}"""

    field = PartitionField.model_validate_json(json_partition_spec)
    assert field == PartitionField(source_id=1, field_id=1000, transform=TruncateTransform(width=19), name="str_truncate")


def test_deserialize_partition_field_v3() -> None:
    json_partition_spec = """{"source-ids": [1], "field-id": 1000, "transform": "truncate[19]", "name": "str_truncate"}"""

    field = PartitionField.model_validate_json(json_partition_spec)
    assert field == PartitionField(source_id=1, field_id=1000, transform=TruncateTransform(width=19), name="str_truncate")


def test_deserialize_partition_field_empty_source_ids_rejected() -> None:
    json_partition_spec = """{"source-ids": [], "field-id": 1000, "transform": "identity", "name": "x"}"""
    with pytest.raises(Exception, match="Empty source-ids is not allowed"):
        PartitionField.model_validate_json(json_partition_spec)


def test_deserialize_partition_field_source_id_and_source_ids_rejected() -> None:
    json_partition_spec = """{"source-id": 5, "source-ids": [1, 2], "field-id": 1000, "transform": "bucket[4]", "name": "m"}"""
    with pytest.raises(Exception, match="source-id and source-ids are mutually exclusive"):
        PartitionField.model_validate_json(json_partition_spec)


def test_deserialize_partition_field_multi_arg() -> None:
    import json as json_lib

    from pyiceberg.transforms import UnknownTransform

    json_partition_spec = """{"source-ids": [1, 2], "field-id": 1000, "transform": "bucket[4]", "name": "multi_bucket"}"""
    field = PartitionField.model_validate_json(json_partition_spec)

    # v3 readers must read tables with multi-argument transforms, treating them as unknown
    assert isinstance(field.transform, UnknownTransform)
    assert field.source_id == 1
    assert field.source_ids == [1, 2]

    # the field must round-trip: source-ids only, with the original transform name
    serialized = json_lib.loads(field.model_dump_json())
    assert serialized["source-ids"] == [1, 2]
    assert "source-id" not in serialized
    assert serialized["transform"] == "bucket[4]"

    assert str(field) == "1000: multi_bucket: bucket[4](1, 2)"


def test_serialize_partition_field_single_source_id_only() -> None:
    import json as json_lib

    json_partition_spec = """{"source-ids": [1], "field-id": 1000, "transform": "truncate[19]", "name": "str_truncate"}"""
    field = PartitionField.model_validate_json(json_partition_spec)
    serialized = json_lib.loads(field.model_dump_json())
    assert serialized["source-id"] == 1
    assert "source-ids" not in serialized
    # a single-element source-ids is normalized onto source-id
    assert field.source_ids is None


def test_partition_type_with_multi_arg_field() -> None:
    from pyiceberg.types import StringType

    schema = Schema(NestedField(1, "a", IntegerType()), NestedField(2, "b", IntegerType()))
    field = PartitionField.model_validate_json(
        """{"source-ids": [1, 2], "field-id": 1000, "transform": "bucket[4]", "name": "m"}"""
    )
    spec = PartitionSpec(field)
    struct = spec.partition_type(schema)
    assert struct.fields[0].field_type == StringType()


def test_incompatible_source_column_not_found() -> None:
    schema = Schema(NestedField(1, "foo", IntegerType()), NestedField(2, "bar", IntegerType()))

    spec = PartitionSpec(PartitionField(3, 1000, IdentityTransform(), "some_partition"))

    with pytest.raises(ValidationError) as exc:
        spec.check_compatible(schema)

    assert "Cannot find source column for partition field: 1000: some_partition: identity(3)" in str(exc.value)


def test_incompatible_non_primitive_type() -> None:
    schema = Schema(NestedField(1, "foo", StructType()), NestedField(2, "bar", IntegerType()))

    spec = PartitionSpec(PartitionField(1, 1000, IdentityTransform(), "some_partition"))

    with pytest.raises(ValidationError) as exc:
        spec.check_compatible(schema)

    assert "Cannot partition by non-primitive source field: 1: foo: optional struct<>" in str(exc.value)


def test_compatible_unknown_transform() -> None:
    schema = Schema(NestedField(1, "foo", IntegerType()), NestedField(2, "bar", StructType(NestedField(3, "baz", IntegerType()))))

    # Like Java, a transform this version does not know is assumed valid for its source
    PartitionSpec(PartitionField(1, 1000, UnknownTransform("zorder[3]"), "some_partition")).check_compatible(schema)

    # but the source must still exist and be primitive
    with pytest.raises(ValidationError, match="Cannot find source column for partition field"):
        PartitionSpec(PartitionField(9, 1000, UnknownTransform("zorder[3]"), "some_partition")).check_compatible(schema)
    with pytest.raises(ValidationError, match="Cannot partition by non-primitive source field"):
        PartitionSpec(PartitionField(2, 1000, UnknownTransform("zorder[3]"), "some_partition")).check_compatible(schema)


def test_incompatible_transform_source_type() -> None:
    schema = Schema(NestedField(1, "foo", IntegerType()), NestedField(2, "bar", IntegerType()))

    spec = PartitionSpec(PartitionField(1, 1000, YearTransform(), "some_partition"))

    with pytest.raises(ValidationError) as exc:
        spec.check_compatible(schema)

    assert "Invalid source field foo with type int for transform: year" in str(exc.value)


def test_deserialize_partition_field_multi_arg_requires_transform() -> None:
    json_partition_spec = """{"source-ids": [1, 2], "field-id": 1000, "name": "m"}"""
    with pytest.raises(Exception, match="Transform is required for a multi-argument field"):
        PartitionField.model_validate_json(json_partition_spec)


def test_partition_field_transform_arguments() -> None:
    single = PartitionField(source_id=1, field_id=1000, transform=TruncateTransform(width=19), name="str_truncate")
    assert single.transform_arguments == [1]
    assert single.is_multi_argument is False

    multi = PartitionField.model_validate_json(
        """{"source-ids": [1, 2], "field-id": 1000, "transform": "bucket[4]", "name": "m"}"""
    )
    assert multi.transform_arguments == [1, 2]
    assert multi.is_multi_argument is True
