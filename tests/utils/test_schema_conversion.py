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
from typing import Any

import pytest

from pyiceberg.schema import Schema
from pyiceberg.types import (
    BinaryType,
    BooleanType,
    DateType,
    DecimalType,
    FixedType,
    IntegerType,
    ListType,
    LongType,
    MapType,
    NestedField,
    StringType,
    StructType,
    TimestampNanoType,
    TimestampType,
    TimestamptzNanoType,
    UnknownType,
    UUIDType,
)
from pyiceberg.utils.schema_conversion import AvroSchemaConversion


def test_avro_to_iceberg(avro_schema_manifest_file_v1: dict[str, Any]) -> None:
    iceberg_schema = AvroSchemaConversion().avro_to_iceberg(avro_schema_manifest_file_v1)
    expected_iceberg_schema = Schema(
        NestedField(
            field_id=500, name="manifest_path", field_type=StringType(), required=True, doc="Location URI with FS scheme"
        ),
        NestedField(field_id=501, name="manifest_length", field_type=LongType(), required=True, doc="Total file size in bytes"),
        NestedField(field_id=502, name="partition_spec_id", field_type=IntegerType(), required=True, doc="Spec ID used to write"),
        NestedField(
            field_id=503,
            name="added_snapshot_id",
            field_type=LongType(),
            required=False,
            doc="Snapshot ID that added the manifest",
        ),
        NestedField(
            field_id=504, name="added_data_files_count", field_type=IntegerType(), required=False, doc="Added entry count"
        ),
        NestedField(
            field_id=505, name="existing_data_files_count", field_type=IntegerType(), required=False, doc="Existing entry count"
        ),
        NestedField(
            field_id=506, name="deleted_data_files_count", field_type=IntegerType(), required=False, doc="Deleted entry count"
        ),
        NestedField(
            field_id=507,
            name="partitions",
            field_type=ListType(
                element_id=508,
                element_type=StructType(
                    NestedField(
                        field_id=509,
                        name="contains_null",
                        field_type=BooleanType(),
                        required=True,
                        doc="True if any file has a null partition value",
                    ),
                    NestedField(
                        field_id=518,
                        name="contains_nan",
                        field_type=BooleanType(),
                        required=False,
                        doc="True if any file has a nan partition value",
                    ),
                    NestedField(
                        field_id=510,
                        name="lower_bound",
                        field_type=BinaryType(),
                        required=False,
                        doc="Partition lower bound for all files",
                    ),
                    NestedField(
                        field_id=511,
                        name="upper_bound",
                        field_type=BinaryType(),
                        required=False,
                        doc="Partition upper bound for all files",
                    ),
                ),
                element_required=True,
            ),
            required=False,
            doc="Summary for each partition",
        ),
        NestedField(field_id=512, name="added_rows_count", field_type=LongType(), required=False, doc="Added rows count"),
        NestedField(field_id=513, name="existing_rows_count", field_type=LongType(), required=False, doc="Existing rows count"),
        NestedField(field_id=514, name="deleted_rows_count", field_type=LongType(), required=False, doc="Deleted rows count"),
        schema_id=1,
        identifier_field_ids=[],
    )
    assert iceberg_schema == expected_iceberg_schema


def test_avro_list_required_primitive() -> None:
    avro_schema = {
        "type": "record",
        "name": "avro_schema",
        "fields": [
            {
                "name": "array_with_string",
                "type": {
                    "type": "array",
                    "items": "string",
                    "default": [],
                    "element-id": 101,
                },
                "field-id": 100,
            },
        ],
    }

    expected_iceberg_schema = Schema(
        NestedField(
            field_id=100,
            name="array_with_string",
            field_type=ListType(element_id=101, element_type=StringType(), element_required=True),
            required=True,
        ),
        schema_id=1,
    )

    iceberg_schema = AvroSchemaConversion().avro_to_iceberg(avro_schema)

    assert expected_iceberg_schema == iceberg_schema


def test_avro_list_wrapped_primitive() -> None:
    avro_schema = {
        "type": "record",
        "name": "avro_schema",
        "fields": [
            {
                "name": "array_with_string",
                "type": {
                    "type": "array",
                    "items": {"type": "string"},
                    "default": [],
                    "element-id": 101,
                },
                "field-id": 100,
            },
        ],
    }

    expected_iceberg_schema = Schema(
        NestedField(
            field_id=100,
            name="array_with_string",
            field_type=ListType(element_id=101, element_type=StringType(), element_required=True),
            required=True,
        ),
        schema_id=1,
    )

    iceberg_schema = AvroSchemaConversion().avro_to_iceberg(avro_schema)

    assert expected_iceberg_schema == iceberg_schema


def test_avro_list_required_record() -> None:
    avro_schema = {
        "type": "record",
        "name": "avro_schema",
        "fields": [
            {
                "name": "array_with_record",
                "type": {
                    "type": "array",
                    "items": {
                        "type": "record",
                        "name": "r101",
                        "fields": [
                            {
                                "name": "contains_null",
                                "type": "boolean",
                                "field-id": 102,
                            },
                            {
                                "name": "contains_nan",
                                "type": ["null", "boolean"],
                                "field-id": 103,
                            },
                        ],
                    },
                    "element-id": 101,
                },
                "field-id": 100,
            }
        ],
    }

    expected_iceberg_schema = Schema(
        NestedField(
            field_id=100,
            name="array_with_record",
            field_type=ListType(
                element_id=101,
                element_type=StructType(
                    NestedField(field_id=102, name="contains_null", field_type=BooleanType(), required=True),
                    NestedField(field_id=103, name="contains_nan", field_type=BooleanType(), required=False),
                ),
                element_required=True,
            ),
            required=True,
        ),
        schema_id=1,
        identifier_field_ids=[],
    )

    iceberg_schema = AvroSchemaConversion().avro_to_iceberg(avro_schema)

    assert expected_iceberg_schema == iceberg_schema


def test_resolve_union() -> None:
    assert AvroSchemaConversion()._resolve_union([{"type": "null"}, "long"]) == ("long", False)

    with pytest.raises(TypeError) as exc_info:
        AvroSchemaConversion()._resolve_union(["null", "string", "long"])

    assert "Non-optional types aren't part of the Iceberg specification" in str(exc_info.value)


def test_nested_type() -> None:
    # In the case a primitive field is nested
    assert AvroSchemaConversion()._convert_schema({"type": {"type": "string"}}) == StringType()


def test_map_type() -> None:
    avro_type = {
        "type": "map",
        "values": ["null", "long"],
        "key-id": 101,
        "value-id": 102,
    }
    actual = AvroSchemaConversion()._convert_schema(avro_type)
    expected = MapType(key_id=101, key_type=StringType(), value_id=102, value_type=LongType(), value_required=False)
    assert actual == expected


def test_fixed_type() -> None:
    avro_type = {"type": "fixed", "size": 22}
    actual = AvroSchemaConversion()._convert_schema(avro_type)
    expected = FixedType(22)
    assert actual == expected


def test_unknown_primitive() -> None:
    avro_type = "null"
    actual = AvroSchemaConversion()._convert_schema(avro_type)
    expected = UnknownType()
    assert actual == expected


def test_plain_null_field_is_optional() -> None:
    conversion = AvroSchemaConversion()
    avro_schema: dict[str, Any] = {
        "type": "record",
        "name": "r102",
        "fields": [
            {"name": "plain_null", "type": "null", "default": None, "field-id": 1000},
            {"name": "null_union", "type": ["null", "null"], "default": None, "field-id": 1001},
        ],
    }
    assert conversion.avro_to_iceberg(avro_schema) == Schema(
        NestedField(field_id=1000, name="plain_null", field_type=UnknownType(), required=False),
        NestedField(field_id=1001, name="null_union", field_type=UnknownType(), required=False),
    )
    # Only the plain null is written without a union branch
    assert conversion.null_field_ids == {1000}

    conversion.avro_to_iceberg({"type": "record", "name": "r102", "fields": [avro_schema["fields"][1]]})
    assert conversion.null_field_ids == set()


def test_unrecognized_complex_type() -> None:
    with pytest.raises(TypeError) as exc_info:
        avro_type = {
            "type": "UnrecognizedType",
        }
        AvroSchemaConversion()._convert_schema(avro_type)
    assert "Type not recognized: {'type': 'UnrecognizedType'}" in str(exc_info.value)


def test_convert_field_without_field_id() -> None:
    with pytest.raises(ValueError) as exc_info:
        avro_field = {
            "name": "contains_null",
            "type": "boolean",
        }
        AvroSchemaConversion()._convert_field(avro_field)
    assert "Cannot convert field, missing field-id" in str(exc_info.value)


def test_convert_record_type_without_record() -> None:
    with pytest.raises(ValueError) as exc_info:
        avro_field = {"type": "non-record", "name": "avro_schema", "fields": []}
        AvroSchemaConversion()._convert_record_type(avro_field)
    assert "Expected record type, got" in str(exc_info.value)


def test_avro_list_missing_element_id() -> None:
    avro_type = {
        "name": "array_with_string",
        "type": {
            "type": "array",
            "items": "string",
            "default": [],
            # "element-id": 101,
        },
        "field-id": 100,
    }

    with pytest.raises(ValueError) as exc_info:
        AvroSchemaConversion()._convert_array_type(avro_type)

    assert "Cannot convert array-type, missing element-id:" in str(exc_info.value)


def test_avro_decimal_without_scale() -> None:
    for physical_type in ({"type": "bytes"}, {"type": "fixed", "name": "amount_fixed", "size": 4}):
        decimal = {**physical_type, "logicalType": "decimal", "precision": 9}
        field = {"name": "amount", "field-id": 1, "type": decimal}
        schema = AvroSchemaConversion().avro_to_iceberg({"type": "record", "name": "t", "fields": [field]})
        assert schema.find_field(1).field_type == DecimalType(9, 0)


def test_convert_decimal_type() -> None:
    avro_decimal_type = {"type": "bytes", "logicalType": "decimal", "precision": 25, "scale": 19}
    actual = AvroSchemaConversion()._convert_logical_type(avro_decimal_type)
    expected = DecimalType(precision=25, scale=19)
    assert actual == expected


def test_convert_date_type() -> None:
    avro_logical_type = {"type": "int", "logicalType": "date"}
    actual = AvroSchemaConversion()._convert_logical_type(avro_logical_type)
    assert actual == DateType()


def test_convert_uuid_str_type() -> None:
    avro_logical_type = {"type": "string", "logicalType": "uuid"}
    actual = AvroSchemaConversion()._convert_logical_type(avro_logical_type)
    assert actual == UUIDType()


def test_convert_uuid_fixed_type() -> None:
    avro_logical_type = {"type": "fixed", "logicalType": "uuid"}
    actual = AvroSchemaConversion()._convert_logical_type(avro_logical_type)
    assert actual == UUIDType()


def test_convert_timestamp_micros_type() -> None:
    avro_logical_type = {"type": "int", "logicalType": "timestamp-micros"}
    actual = AvroSchemaConversion()._convert_logical_type(avro_logical_type)
    assert actual == TimestampType()


def test_convert_timestamp_nanos_type() -> None:
    for adjust_to_utc, expected in [
        (None, TimestampNanoType()),
        (False, TimestampNanoType()),
        (True, TimestamptzNanoType()),
    ]:
        avro_logical_type: dict[str, Any] = {"type": "long", "logicalType": "timestamp-nanos"}
        if adjust_to_utc is not None:
            avro_logical_type["adjust-to-utc"] = adjust_to_utc
        actual = AvroSchemaConversion()._convert_logical_type(avro_logical_type)
        assert actual == expected, f"adjust-to-utc={adjust_to_utc}"


def test_timestamp_nanos_avro_schema_round_trip() -> None:
    schema = Schema(
        NestedField(field_id=1, name="ts_ns", field_type=TimestampNanoType(), required=True),
        NestedField(field_id=2, name="tstz_ns", field_type=TimestamptzNanoType(), required=False),
    )
    avro_schema = AvroSchemaConversion().iceberg_to_avro(schema)
    assert isinstance(avro_schema, dict)
    assert AvroSchemaConversion().avro_to_iceberg(avro_schema) == schema


def test_unknown_logical_type() -> None:
    """Test raising a ValueError when converting an unknown logical type as part of an Avro schema conversion"""
    avro_logical_type = {"type": "bytes", "logicalType": "date"}
    with pytest.raises(ValueError) as exc_info:
        AvroSchemaConversion()._convert_logical_type(avro_logical_type)

    assert "Unknown logical/physical type combination:" in str(exc_info.value)


def test_logical_map_with_invalid_fields() -> None:
    avro_type = {
        "type": "array",
        "logicalType": "map",
        "items": {
            "type": "record",
            "name": "k101_v102",
            "fields": [
                {"name": "key", "type": "int", "field-id": 101},
                {"name": "value", "type": "string", "field-id": 102},
                {"name": "other", "type": "bytes", "field-id": 103},
            ],
        },
    }

    with pytest.raises(ValueError) as exc_info:
        AvroSchemaConversion()._convert_logical_map_type(avro_type)

    assert "Invalid key-value pair schema:" in str(exc_info.value)


def test_iceberg_to_avro_manifest_list(avro_schema_manifest_file_v1: dict[str, Any]) -> None:
    """Round trip the manifest list"""
    iceberg_schema = AvroSchemaConversion().avro_to_iceberg(avro_schema_manifest_file_v1)
    avro_result = AvroSchemaConversion().iceberg_to_avro(iceberg_schema, schema_name="manifest_file")
    assert avro_schema_manifest_file_v1 == avro_result


def test_iceberg_to_avro_manifest(avro_schema_manifest_entry: dict[str, Any]) -> None:
    """Round trip the manifest itself"""
    iceberg_schema = AvroSchemaConversion().avro_to_iceberg(avro_schema_manifest_entry)
    avro_result = AvroSchemaConversion().iceberg_to_avro(iceberg_schema, schema_name="manifest_entry")
    assert avro_schema_manifest_entry == avro_result


def test_avro_to_iceberg_named_type_references() -> None:
    """Read Avro schemas that reuse named decimal, fixed, and uuid types by reference."""
    dec = {"type": "fixed", "name": "decimal_10_2", "size": 5, "logicalType": "decimal", "precision": 10, "scale": 2}
    fixed = {"type": "fixed", "name": "fixed_8", "size": 8}
    uuid = {"type": "fixed", "name": "uuid_fixed", "size": 16, "logicalType": "uuid"}
    avro_schema = {
        "type": "record",
        "name": "r102",
        "fields": [
            {"name": "dec_a", "type": ["null", dec], "field-id": 1000, "default": None},
            {"name": "dec_b", "type": ["null", "decimal_10_2"], "field-id": 1001, "default": None},
            {"name": "fix_a", "type": fixed, "field-id": 1002},
            {"name": "fix_b", "type": "fixed_8", "field-id": 1003},
            {"name": "uuid_a", "type": ["null", uuid], "field-id": 1004, "default": None},
            {"name": "uuid_b", "type": ["null", "uuid_fixed"], "field-id": 1005, "default": None},
        ],
    }

    iceberg_schema = AvroSchemaConversion().avro_to_iceberg(avro_schema)
    expected = Schema(
        NestedField(field_id=1000, name="dec_a", field_type=DecimalType(10, 2), required=False),
        NestedField(field_id=1001, name="dec_b", field_type=DecimalType(10, 2), required=False),
        NestedField(field_id=1002, name="fix_a", field_type=FixedType(8), required=True),
        NestedField(field_id=1003, name="fix_b", field_type=FixedType(8), required=True),
        NestedField(field_id=1004, name="uuid_a", field_type=UUIDType(), required=False),
        NestedField(field_id=1005, name="uuid_b", field_type=UUIDType(), required=False),
        schema_id=1,
    )
    assert iceberg_schema == expected


def test_avro_to_iceberg_lenient_repeated_named_definitions() -> None:
    """Continue reading legacy Avro schemas that repeat named type definitions."""
    dec = {"type": "fixed", "name": "decimal_10_2", "size": 5, "logicalType": "decimal", "precision": 10, "scale": 2}
    avro_schema = {
        "type": "record",
        "name": "r102",
        "fields": [
            {"name": "a", "type": ["null", dec], "field-id": 1000, "default": None},
            {"name": "b", "type": ["null", dict(dec)], "field-id": 1001, "default": None},
        ],
    }

    iceberg_schema = AvroSchemaConversion().avro_to_iceberg(avro_schema)
    assert iceberg_schema.find_field("a").field_type == DecimalType(10, 2)
    assert iceberg_schema.find_field("b").field_type == DecimalType(10, 2)


def test_iceberg_to_avro_emits_named_type_references_on_repeat() -> None:
    """Define named fixed/decimal/uuid types once and reference them by name thereafter."""
    schema = Schema(
        NestedField(field_id=1000, name="dec_a", field_type=DecimalType(10, 2), required=False),
        NestedField(field_id=1001, name="dec_b", field_type=DecimalType(10, 2), required=False),
        NestedField(field_id=1002, name="dec_other", field_type=DecimalType(12, 4), required=False),
        NestedField(field_id=1003, name="fix_a", field_type=FixedType(8), required=True),
        NestedField(field_id=1004, name="fix_b", field_type=FixedType(8), required=False),
        NestedField(field_id=1005, name="uuid_a", field_type=UUIDType(), required=True),
        NestedField(field_id=1006, name="uuid_b", field_type=UUIDType(), required=False),
        schema_id=1,
    )

    avro_schema = AvroSchemaConversion().iceberg_to_avro(schema, schema_name="r102")
    fields = {f["name"]: f["type"] for f in avro_schema["fields"]}

    assert isinstance(fields["dec_a"][1], dict)
    assert fields["dec_a"][1]["name"] == "decimal_10_2"
    assert fields["dec_b"] == ["null", "decimal_10_2"]
    assert isinstance(fields["dec_other"][1], dict)
    assert fields["dec_other"][1]["name"] == "decimal_12_4"

    assert isinstance(fields["fix_a"], dict)
    assert fields["fix_a"]["name"] == "fixed_8"
    assert fields["fix_b"] == ["null", "fixed_8"]

    assert isinstance(fields["uuid_a"], dict)
    assert fields["uuid_a"]["name"] == "uuid_fixed"
    assert fields["uuid_b"] == ["null", "uuid_fixed"]

    assert AvroSchemaConversion().avro_to_iceberg(avro_schema) == schema
