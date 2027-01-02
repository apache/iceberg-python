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
import json
import pickle
import re
from datetime import date, datetime
from decimal import Decimal
from typing import Any

import pydantic_core
import pytest

from pyiceberg.exceptions import ValidationError
from pyiceberg.schema import Schema
from pyiceberg.types import (
    DEFAULT_GEOGRAPHY_ALGORITHM,
    DEFAULT_GEOGRAPHY_CRS,
    DEFAULT_GEOMETRY_CRS,
    BinaryType,
    BooleanType,
    DateType,
    DecimalType,
    DoubleType,
    FixedType,
    FloatType,
    GeographyType,
    GeometryType,
    IcebergType,
    IntegerType,
    ListType,
    LongType,
    MapType,
    NestedField,
    PrimitiveType,
    StringType,
    StructType,
    TimestampNanoType,
    TimestampType,
    TimestamptzNanoType,
    TimestamptzType,
    TimeType,
    UnknownType,
    UUIDType,
    VectorType,
    strtobool,
    transform_dict_value_to_str,
)

non_parameterized_types = [
    (1, BooleanType),
    (2, IntegerType),
    (3, LongType),
    (4, FloatType),
    (5, DoubleType),
    (6, DateType),
    (7, TimeType),
    (8, TimestampType),
    (9, TimestamptzType),
    (10, StringType),
    (11, UUIDType),
    (12, BinaryType),
]

primitive_types = {
    "boolean": BooleanType,
    "int": IntegerType,
    "long": LongType,
    "float": FloatType,
    "double": DoubleType,
    "date": DateType,
    "time": TimeType,
    "timestamp": TimestampType,
    "timestamptz": TimestamptzType,
    "string": StringType,
    "uuid": UUIDType,
    "binary": BinaryType,
}


@pytest.mark.parametrize("input_index, input_type", non_parameterized_types)
def test_repr_primitive_types(input_index: int, input_type: type[PrimitiveType]) -> None:
    assert isinstance(eval(repr(input_type())), input_type)
    assert input_type == pickle.loads(pickle.dumps(input_type))


@pytest.mark.parametrize(
    "input_type, result",
    [
        (BooleanType(), True),
        (IntegerType(), True),
        (LongType(), True),
        (FloatType(), True),
        (DoubleType(), True),
        (DateType(), True),
        (TimeType(), True),
        (TimestampType(), True),
        (TimestamptzType(), True),
        (StringType(), True),
        (UUIDType(), True),
        (BinaryType(), True),
        (DecimalType(32, 3), True),
        (FixedType(8), True),
        (ListType(1, StringType(), True), False),
        (
            MapType(1, StringType(), 2, IntegerType(), False),
            False,
        ),
        (
            StructType(
                NestedField(1, "required_field", StringType(), required=False),
                NestedField(2, "optional_field", IntegerType(), required=True),
            ),
            False,
        ),
        (NestedField(1, "required_field", StringType(), required=False), False),
    ],
)
def test_is_primitive(input_type: IcebergType, result: bool) -> None:
    assert input_type.is_primitive == result


def test_fixed_type() -> None:
    type_var = FixedType(length=5)
    assert len(type_var) == 5
    assert str(type_var) == "fixed[5]"
    assert repr(type_var) == "FixedType(length=5)"
    assert str(type_var) == str(eval(repr(type_var)))
    assert type_var == FixedType(5)
    assert type_var != FixedType(6)
    assert type_var == pickle.loads(pickle.dumps(type_var))


def test_decimal_type() -> None:
    type_var = DecimalType(precision=9, scale=2)
    assert type_var.precision == 9
    assert type_var.scale == 2
    assert str(type_var) == "decimal(9, 2)"
    assert repr(type_var) == "DecimalType(precision=9, scale=2)"
    assert str(type_var) == str(eval(repr(type_var)))
    assert type_var == DecimalType(9, 2)
    assert type_var != DecimalType(9, 3)
    assert type_var == pickle.loads(pickle.dumps(type_var))


def test_struct_type() -> None:
    type_var = StructType(
        NestedField(1, "optional_field", IntegerType(), required=True),
        NestedField(2, "required_field", FixedType(5), required=False),
        NestedField(
            3,
            "required_field",
            StructType(
                NestedField(4, "optional_field", DecimalType(8, 2), required=True),
                NestedField(5, "required_field", LongType(), required=False),
            ),
            required=False,
        ),
    )
    assert len(type_var.fields) == 3
    assert str(type_var) == str(eval(repr(type_var)))
    assert type_var == eval(repr(type_var))
    assert type_var != StructType(NestedField(1, "optional_field", IntegerType(), required=True))
    assert type_var == pickle.loads(pickle.dumps(type_var))


def test_struct_field_by_name() -> None:
    lower_field = NestedField(1, "lower_case_field", IntegerType(), required=True)
    upper_field = NestedField(2, "UPPER_CASE_FIELD", IntegerType(), required=True)
    type_var = StructType(lower_field, upper_field)

    assert type_var.field_by_name("lower_case_field", case_sensitive=False) == lower_field
    assert type_var.field_by_name("upper_case_field", case_sensitive=False) == upper_field
    assert type_var.field_by_name("nonexistent_field", case_sensitive=False) is None

    assert type_var.field_by_name("lower_case_field", case_sensitive=True) == lower_field
    assert type_var.field_by_name("upper_case_field", case_sensitive=True) is None
    assert type_var.field_by_name("nonexistent_field", case_sensitive=True) is None


def test_struct_field_by_name_case_insensitive_duplicates() -> None:
    upper_field = NestedField(1, "ID", LongType(), required=False)
    lower_field = NestedField(2, "id", LongType(), required=False)
    safe_field = NestedField(3, "safe", LongType(), required=False)
    type_var = StructType(upper_field, lower_field, safe_field)

    assert type_var.field_by_name("ID", case_sensitive=True) == upper_field
    assert type_var.field_by_name("id", case_sensitive=True) == lower_field
    assert type_var.field_by_name("safe", case_sensitive=True) == safe_field

    # As in Java's caseInsensitiveField, every case-insensitive lookup fails while the index cannot be built
    for name in ("ID", "Id", "id", "safe", "nonexistent_field"):
        with pytest.raises(ValueError, match="Cannot build lower case index: ID and id collide"):
            type_var.field_by_name(name, case_sensitive=False)

    # The same holds for a struct nested in another struct
    profile_field = NestedField(4, "profile", type_var, required=False)
    assert StructType(profile_field).field_by_name("PROFILE", case_sensitive=False) == profile_field
    profile_type = profile_field.field_type
    assert isinstance(profile_type, StructType)
    with pytest.raises(ValueError, match="Cannot build lower case index: ID and id collide"):
        profile_type.field_by_name("Id", case_sensitive=False)


def test_list_type() -> None:
    type_var = ListType(
        1,
        StructType(
            NestedField(2, "optional_field", DecimalType(8, 2), required=True),
            NestedField(3, "required_field", LongType(), required=False),
        ),
        False,
    )
    assert isinstance(type_var.element_field.field_type, StructType)
    assert len(type_var.element_field.field_type.fields) == 2
    assert type_var.element_field.field_id == 1
    assert str(type_var) == str(eval(repr(type_var)))
    assert type_var == eval(repr(type_var))
    assert type_var != ListType(
        1,
        StructType(
            NestedField(2, "optional_field", DecimalType(8, 2), required=True),
        ),
        True,
    )
    assert type_var == pickle.loads(pickle.dumps(type_var))
    assert hash(type_var) == hash(eval(repr(type_var)))
    assert len({ListType(1, StringType(), True), ListType(1, StringType(), True)}) == 1
    assert hash(StructType(NestedField(1, "a", ListType(2, StringType(), True), required=False))) == hash(
        StructType(NestedField(1, "a", ListType(2, StringType(), True), required=False))
    )


def test_map_type() -> None:
    type_var = MapType(1, DoubleType(), 2, UUIDType(), False)
    assert isinstance(type_var.key_field.field_type, DoubleType)
    assert type_var.key_field.field_id == 1
    assert isinstance(type_var.value_field.field_type, UUIDType)
    assert type_var.value_field.field_id == 2
    assert str(type_var) == str(eval(repr(type_var)))
    assert type_var == eval(repr(type_var))
    assert type_var != MapType(1, LongType(), 2, UUIDType(), False)
    assert type_var != MapType(1, DoubleType(), 2, StringType(), True)
    assert type_var == pickle.loads(pickle.dumps(type_var))


def test_nested_field() -> None:
    field_var = NestedField(
        1,
        "optional_field1",
        StructType(
            NestedField(
                2,
                "optional_field2",
                ListType(
                    3,
                    DoubleType(),
                    element_required=False,
                ),
                required=True,
            ),
        ),
        required=True,
    )
    assert field_var.required
    assert not field_var.optional
    assert field_var.field_id == 1
    assert isinstance(field_var.field_type, StructType)
    assert str(field_var) == str(eval(repr(field_var)))
    assert field_var == pickle.loads(pickle.dumps(field_var))

    with pytest.raises(pydantic_core.ValidationError, match="Cannot deserialize value, value is not a valid string"):
        _ = (NestedField(1, "field", StringType(), required=True, write_default=(1, "a", True)),)  # type: ignore


@pytest.mark.parametrize("field_type", [UnknownType(), "unknown"], ids=["instance", "string"])
def test_nested_field_rejects_required_unknown(field_type: IcebergType | str) -> None:
    with pytest.raises(ValueError, match="Cannot create required field with unknown type: field"):
        NestedField(1, "field", field_type, required=True)

    assert NestedField(1, "field", field_type).optional


@pytest.mark.parametrize(
    "field_type",
    [
        {"type": "struct", "fields": [{"id": 2, "name": "child", "type": "unknown", "required": True}]},
        {"type": "list", "element-id": 2, "element": "unknown", "element-required": True},
        {"type": "map", "key-id": 2, "key": "unknown", "value-id": 3, "value": "string", "value-required": False},
        {"type": "map", "key-id": 2, "key": "string", "value-id": 3, "value": "unknown", "value-required": True},
    ],
    ids=["struct-child", "list-element", "map-key", "map-value"],
)
def test_schema_rejects_required_unknown_nested_fields(field_type: dict[str, Any]) -> None:
    with pytest.raises(ValueError, match="Cannot create required field with unknown type:"):
        Schema.model_validate({"type": "struct", "fields": [{"id": 1, "name": "field", "required": False, "type": field_type}]})


def test_schema_rejects_missing_required_keys() -> None:
    for key, field_type in [
        ("required", {"type": "struct", "fields": [{"id": 2, "name": "child", "type": "int"}]}),
        ("element-required", {"type": "list", "element-id": 2, "element": "int"}),
        ("value-required", {"type": "map", "key-id": 2, "key": "string", "value-id": 3, "value": "int"}),
        ("fields", {"type": "struct"}),
    ]:
        with pytest.raises(ValueError, match=f"Cannot parse missing field: {key}"):
            Schema.model_validate(
                {"type": "struct", "fields": [{"id": 1, "name": "field", "required": False, "type": field_type}]}
            )

    with pytest.raises(ValueError, match="Cannot parse missing field: required"):
        Schema.model_validate({"type": "struct", "fields": [{"id": 1, "name": "field", "type": "int"}]})


def test_schema_roundtrip_by_name() -> None:
    schema = Schema(
        NestedField(1, "list", ListType(2, IntegerType(), element_required=True), required=False),
        NestedField(3, "map", MapType(4, StringType(), 5, IntegerType(), value_required=False), required=True),
    )
    assert Schema.model_validate(schema.model_dump(by_alias=False)) == schema


def test_nested_field_complex_type_as_str_unsupported() -> None:
    unsupported_types = ["list", "map", "struct"]
    for type_str in unsupported_types:
        with pytest.raises(ValueError) as exc_info:
            _ = NestedField(1, "field", type_str, required=True)
        assert f"Unsupported field type: '{type_str}'" in str(exc_info.value)


def test_nested_field_primitive_type_as_str() -> None:
    for type_str, type_class in primitive_types.items():
        field_var = NestedField(
            1,
            "field",
            type_str,
            required=True,
        )
        assert isinstance(field_var.field_type, type_class), (
            f"Expected {type_class.__name__}, got {field_var.field_type.__class__.__name__}"
        )

    # Test that passing 'bool' raises a ValueError, as it should be 'boolean'
    with pytest.raises(ValueError) as exc_info:
        _ = NestedField(1, "field", "bool", required=True)
    assert "Unsupported field type: 'bool'" in str(exc_info.value)


@pytest.mark.parametrize("input_index,input_type", non_parameterized_types)
@pytest.mark.parametrize("check_index,check_type", non_parameterized_types)
def test_non_parameterized_type_equality(
    input_index: int, input_type: type[PrimitiveType], check_index: int, check_type: type[PrimitiveType]
) -> None:
    if input_index == check_index:
        assert input_type() == check_type()
    else:
        assert input_type() != check_type()


# Examples based on https://iceberg.apache.org/spec/#appendix-c-json-serialization
def test_serialization_boolean() -> None:
    assert BooleanType().model_dump_json() == '"boolean"'


def test_deserialization_boolean() -> None:
    assert BooleanType.model_validate_json('"boolean"') == BooleanType()


def test_str_boolean() -> None:
    assert str(BooleanType()) == "boolean"


def test_repr_boolean() -> None:
    assert repr(BooleanType()) == "BooleanType()"


def test_serialization_int() -> None:
    assert IntegerType().model_dump_json() == '"int"'


def test_deserialization_int() -> None:
    assert IntegerType.model_validate_json('"int"') == IntegerType()


def test_str_int() -> None:
    assert str(IntegerType()) == "int"


def test_repr_int() -> None:
    assert repr(IntegerType()) == "IntegerType()"


def test_serialization_long() -> None:
    assert LongType().model_dump_json() == '"long"'


def test_deserialization_long() -> None:
    assert LongType.model_validate_json('"long"') == LongType()


def test_str_long() -> None:
    assert str(LongType()) == "long"


def test_repr_long() -> None:
    assert repr(LongType()) == "LongType()"


def test_serialization_float() -> None:
    assert FloatType().model_dump_json() == '"float"'


def test_deserialization_float() -> None:
    assert FloatType.model_validate_json('"float"') == FloatType()


def test_str_float() -> None:
    assert str(FloatType()) == "float"


def test_repr_float() -> None:
    assert repr(FloatType()) == "FloatType()"


def test_serialization_double() -> None:
    assert DoubleType().model_dump_json() == '"double"'


def test_deserialization_double() -> None:
    assert DoubleType.model_validate_json('"double"') == DoubleType()


def test_str_double() -> None:
    assert str(DoubleType()) == "double"


def test_repr_double() -> None:
    assert repr(DoubleType()) == "DoubleType()"


def test_serialization_date() -> None:
    assert DateType().model_dump_json() == '"date"'


def test_deserialization_date() -> None:
    assert DateType.model_validate_json('"date"') == DateType()


def test_str_date() -> None:
    assert str(DateType()) == "date"


def test_repr_date() -> None:
    assert repr(DateType()) == "DateType()"


def test_serialization_time() -> None:
    assert TimeType().model_dump_json() == '"time"'


def test_deserialization_time() -> None:
    assert TimeType.model_validate_json('"time"') == TimeType()


def test_str_time() -> None:
    assert str(TimeType()) == "time"


def test_repr_time() -> None:
    assert repr(TimeType()) == "TimeType()"


def test_serialization_timestamp() -> None:
    assert TimestampType().model_dump_json() == '"timestamp"'


def test_deserialization_timestamp() -> None:
    assert TimestampType.model_validate_json('"timestamp"') == TimestampType()


def test_str_timestamp() -> None:
    assert str(TimestampType()) == "timestamp"


def test_repr_timestamp() -> None:
    assert repr(TimestampType()) == "TimestampType()"


def test_serialization_timestamptz() -> None:
    assert TimestamptzType().model_dump_json() == '"timestamptz"'


def test_deserialization_timestamptz() -> None:
    assert TimestamptzType.model_validate_json('"timestamptz"') == TimestamptzType()


def test_str_timestamptz() -> None:
    assert str(TimestamptzType()) == "timestamptz"


def test_repr_timestamptz() -> None:
    assert repr(TimestamptzType()) == "TimestamptzType()"


def test_serialization_string() -> None:
    assert StringType().model_dump_json() == '"string"'


def test_deserialization_string() -> None:
    assert StringType.model_validate_json('"string"') == StringType()


def test_str_string() -> None:
    assert str(StringType()) == "string"


def test_repr_string() -> None:
    assert repr(StringType()) == "StringType()"


def test_serialization_uuid() -> None:
    assert UUIDType().model_dump_json() == '"uuid"'


def test_deserialization_uuid() -> None:
    assert UUIDType.model_validate_json('"uuid"') == UUIDType()


def test_str_uuid() -> None:
    assert str(UUIDType()) == "uuid"


def test_repr_uuid() -> None:
    assert repr(UUIDType()) == "UUIDType()"


def test_serialization_fixed() -> None:
    assert FixedType(22).model_dump_json() == '"fixed[22]"'


def test_deserialization_fixed() -> None:
    fixed = FixedType.model_validate_json('"fixed[22]"')
    assert fixed == FixedType(22)
    assert len(fixed) == 22

    for type_str in ["fixed[ 22 ]", "fixed[22 ]", "fixed[ 22]", "fixed[\t22\n]"]:
        assert FixedType.model_validate(type_str) == FixedType(22)


def test_deserialization_fixed_failure() -> None:
    with pytest.raises(ValidationError) as exc_info:
        _ = FixedType.model_validate_json('"fixed[abc]"')

    assert "Could not match fixed[abc], expected format fixed[22]" in str(exc_info.value)


def test_fixed_length_must_not_be_negative() -> None:
    for length in [-1, -22]:
        with pytest.raises(ValidationError, match="Fixed length must not be negative"):
            FixedType(length)

    with pytest.raises(ValidationError, match="Fixed length must not be negative"):
        FixedType.model_validate({"length": -1})


def test_str_fixed() -> None:
    assert str(FixedType(22)) == "fixed[22]"


def test_repr_fixed() -> None:
    assert repr(FixedType(22)) == "FixedType(length=22)"


def test_serialization_binary() -> None:
    assert BinaryType().model_dump_json() == '"binary"'


def test_deserialization_binary() -> None:
    assert BinaryType.model_validate_json('"binary"') == BinaryType()


def test_str_binary() -> None:
    assert str(BinaryType()) == "binary"


def test_repr_binary() -> None:
    assert repr(BinaryType()) == "BinaryType()"


def test_serialization_decimal() -> None:
    assert DecimalType(25, 19).model_dump_json() == '"decimal(25, 19)"'


def test_deserialization_decimal() -> None:
    decimal = DecimalType.model_validate_json('"decimal(25, 19)"')
    assert decimal == DecimalType(25, 19)
    assert decimal.precision == 25
    assert decimal.scale == 19


def test_deserialization_decimal_optional_whitespace() -> None:
    # Readers accept optional whitespace around parameters and the separator.
    for decimal_str in ["decimal(9,2)", "decimal(9, 2)", "decimal( 9, 2 )", "decimal( 9 , 2 )", "decimal(9 ,2)"]:
        assert DecimalType.model_validate_json(f'"{decimal_str}"') == DecimalType(9, 2)


def test_deserialization_decimal_failure() -> None:
    with pytest.raises(ValidationError) as exc_info:
        _ = DecimalType.model_validate_json('"decimal(abc, def)"')

    assert "Could not parse decimal(abc, def) into a DecimalType" in str(exc_info.value)

    with pytest.raises(ValidationError, match="Could not parse decimal\\(9, 2\\)foo into a DecimalType"):
        DecimalType.model_validate_json('"decimal(9, 2)foo"')


def test_str_decimal() -> None:
    assert str(DecimalType(25, 19)) == "decimal(25, 19)"


def test_repr_decimal() -> None:
    assert repr(DecimalType(25, 19)) == "DecimalType(precision=25, scale=19)"


def test_nested_field_decimal_default_scale() -> None:
    for value in ["1.23", "-1.23", "0.00"]:
        field = NestedField(1, "f", DecimalType(9, 2), initial_default=value, write_default=Decimal(value))
        field_json = field.model_dump_json()
        assert json.loads(field_json)["initial-default"] == json.loads(field_json)["write-default"] == value
        assert NestedField.model_validate_json(field_json).model_dump_json() == field_json
    for key in ["initial-default", "write-default"]:
        for invalid in ["1.2", "1.234", "-1.2", "0"]:
            with pytest.raises(ValueError, match=rf"scale of value does not match type decimal\(9, 2\): {invalid}"):
                NestedField.model_validate_json(json.dumps({"id": 1, "name": "f", "type": "decimal(9, 2)", key: invalid}))


@pytest.mark.parametrize("key", ["initial-default", "write-default"])
@pytest.mark.parametrize("invalid", ["abc", "", "1.2.3", 1, 1.5, True, ["1.00"]])
def test_nested_field_decimal_default_invalid_json_value(key: str, invalid: Any) -> None:
    with pytest.raises(ValueError, match=re.escape(f"Cannot deserialize value, value is not a valid decimal(9, 2): {invalid!r}")):
        NestedField.model_validate_json(json.dumps({"id": 1, "name": "f", "type": "decimal(9, 2)", key: invalid}))


def test_nested_field_decimal_default_json_number() -> None:
    # A JSON number is rejected even when its scale matches the type
    with pytest.raises(ValueError, match=re.escape("Cannot deserialize value, value is not a valid decimal(9, 0): 1")):
        NestedField.model_validate_json('{"id": 1, "name": "f", "type": "decimal(9, 0)", "write-default": 1}')

    field = NestedField.model_validate_json('{"id": 1, "name": "f", "type": "decimal(9, 2)", "write-default": "1.00"}')
    assert field.write_default == Decimal("1.00")


@pytest.mark.parametrize("key", ["initial-default", "write-default"])
@pytest.mark.parametrize(
    "type_str, invalid",
    [
        ("fixed[4]", 1),
        ("fixed[4]", True),
        ("fixed[4]", [1, 2, 3, 4]),
        ("binary", 1),
        ("binary", True),
        ("binary", ["01"]),
        ("uuid", 1),
        ("uuid", True),
        ("uuid", ["00000000-0000-0000-0000-000000000000"]),
        ("float", True),
        ("float", "1.5"),
        ("float", [1.5]),
        ("double", True),
        ("double", "1.5"),
        ("double", [1.5]),
        ("date", True),
        ("date", 1.5),
        ("date", ["2020-01-01"]),
        ("time", True),
        ("time", 1.5),
        ("time", ["12:00:00"]),
        ("timestamp", True),
        ("timestamp", 1.5),
        ("timestamp", ["2020-01-01T00:00:00"]),
        ("timestamptz", True),
        ("timestamptz", 1.5),
        ("timestamptz", ["2020-01-01T00:00:00+00:00"]),
        ("timestamp_ns", True),
        ("timestamp_ns", 1.5),
        ("timestamp_ns", ["2020-01-01T00:00:00"]),
        ("timestamptz_ns", True),
        ("timestamptz_ns", 1.5),
        ("timestamptz_ns", ["2020-01-01T00:00:00+00:00"]),
    ],
)
def test_nested_field_default_invalid_json_value(key: str, type_str: str, invalid: Any) -> None:
    with pytest.raises(ValueError, match=re.escape(f"Cannot deserialize value, value is not a valid {type_str}: {invalid!r}")):
        NestedField.model_validate_json(json.dumps({"id": 1, "name": "f", "type": type_str, key: invalid}))


@pytest.mark.parametrize("key", ["initial-default", "write-default"])
@pytest.mark.parametrize("type_str", ["timestamptz", "timestamptz_ns"])
def test_nested_field_timestamptz_default_rejects_non_utc_offset(key: str, type_str: str) -> None:
    with pytest.raises(ValueError, match=r"offset must be \+00:00"):
        NestedField.model_validate_json(json.dumps({"id": 1, "name": "f", "type": type_str, key: "2007-12-03T10:15:30+01:00"}))


def test_repr_nested_field_default_nones_should_not_appear() -> None:
    assert (
        repr(NestedField(1, "required_field", StringType(), required=False, initial_default=None, write_default=None))
        == "NestedField(field_id=1, name='required_field', field_type=StringType(), required=False)"
    )
    assert (
        repr(NestedField(1, "required_field", StringType(), required=False, initial_default="hello", write_default=None))
        == "NestedField(field_id=1, name='required_field', field_type=StringType(), required=False, initial_default='hello')"
    )
    assert repr(NestedField(1, "required_field", StringType(), required=False, initial_default="hello", write_default="bye")) == (
        "NestedField(field_id=1, name='required_field', field_type=StringType(), required=False, "
        "initial_default='hello', write_default='bye')"
    )


def test_nested_field_initial_default_internal_value() -> None:
    # initial_default keeps the Python value, readers and bound literals use days or microseconds for temporal types
    for field_type, default, value, internal in [
        (DateType(), "2020-01-01", date(2020, 1, 1), 18262),
        (TimestampType(), "2020-01-01T00:00:01", datetime(2020, 1, 1, 0, 0, 1), 1577836801000000),
        (IntegerType(), 5, 5, 5),
    ]:
        field = NestedField(1, "f", field_type, initial_default=default)
        assert field.initial_default == value
        assert field.initial_default_value == internal
        assert NestedField.model_validate_json(field.model_dump_json()).initial_default_value == internal
    with pytest.raises(ValueError, match=r"scale of value does not match type decimal\(9, 2\): 1\.2"):
        NestedField(1, "f", DecimalType(9, 2), initial_default="1.2")


def test_nested_field_integer_default_range() -> None:
    for field_type, min_value, max_value in [(IntegerType(), -(2**31), 2**31 - 1), (LongType(), -(2**63), 2**63 - 1)]:
        for value in [min_value, max_value]:
            field = NestedField(1, "f", field_type, initial_default=value, write_default=value)
            assert field.initial_default_value == value
            assert NestedField.model_validate_json(field.model_dump_json()) == field
        for key in ["initial-default", "write-default"]:
            for invalid in [min_value - 1, max_value + 1, "1", True, 1.0]:
                with pytest.raises(ValueError, match=f"Cannot deserialize value, value is not a valid {field_type}: {invalid!r}"):
                    NestedField.model_validate_json(json.dumps({"id": 1, "name": "f", "type": str(field_type), key: invalid}))


def test_nested_field_floating_default_rejects_non_finite() -> None:
    for field_type, invalid_values in [
        (FloatType(), [1e39, 10**400, float("inf"), float("-inf"), float("nan")]),
        (DoubleType(), [10**400, float("inf"), float("-inf"), float("nan")]),
    ]:
        for key in ["initial-default", "write-default"]:
            for invalid in invalid_values:
                with pytest.raises(
                    ValueError, match=re.escape(f"Cannot deserialize value, value is not a valid {field_type}: {invalid!r}")
                ):
                    NestedField.model_validate_json(json.dumps({"id": 1, "name": "f", "type": str(field_type), key: invalid}))


def test_serialization_nestedfield() -> None:
    expected = '{"id":1,"name":"required_field","type":"string","required":true,"doc":"this is a doc"}'
    actual = NestedField(1, "required_field", StringType(), True, "this is a doc").model_dump_json()
    assert expected == actual


def test_serialization_nestedfield_no_doc() -> None:
    expected = '{"id":1,"name":"required_field","type":"string","required":true}'
    actual = NestedField(1, "required_field", StringType(), True).model_dump_json()
    assert expected == actual


def test_nested_field_boolean_and_string_default_type() -> None:
    cases: list[tuple[BooleanType | StringType, bool | str, list[str | int | float]]] = [
        (BooleanType(), True, ["true", 1]),
        (StringType(), "iceberg", [5, True, 1.0]),
    ]
    for field_type, valid, invalids in cases:
        field = NestedField(1, "f", field_type, initial_default=valid, write_default=valid)  # type: ignore[type-var]
        assert NestedField.model_validate_json(field.model_dump_json()) == field
        for key in ["initial-default", "write-default"]:
            for invalid in invalids:
                with pytest.raises(ValueError, match=f"Cannot deserialize value, value is not a valid {field_type}: {invalid!r}"):
                    NestedField.model_validate_json(json.dumps({"id": 1, "name": "f", "type": str(field_type), key: invalid}))


def test_str_nestedfield() -> None:
    assert str(NestedField(1, "required_field", StringType(), True)) == "1: required_field: required string"


def test_repr_nestedfield() -> None:
    assert (
        repr(NestedField(1, "required_field", StringType(), True))
        == "NestedField(field_id=1, name='required_field', field_type=StringType(), required=True)"
    )


def test_nestedfield_by_alias() -> None:
    # We should be able to initialize a NestedField by alias
    expected = NestedField(1, "required_field", StringType(), True, "this is a doc")
    actual = NestedField(id=1, name="required_field", type="string", required=True, doc="this is a doc")
    assert expected == actual


def test_deserialization_nestedfield() -> None:
    expected = NestedField(1, "required_field", StringType(), True, "this is a doc")
    actual = NestedField.model_validate_json(
        '{"id": 1, "name": "required_field", "type": "string", "required": true, "doc": "this is a doc"}'
    )
    assert expected == actual


def test_deserialization_nestedfield_inner() -> None:
    expected = NestedField(1, "required_field", StringType(), True, "this is a doc")
    actual = NestedField.model_validate_json(
        '{"id":1,"name":"required_field","type":"string","required":true,"doc":"this is a doc"}'
    )
    assert expected == actual


def test_serialization_struct() -> None:
    actual = StructType(
        NestedField(1, "required_field", StringType(), True, "this is a doc"), NestedField(2, "optional_field", IntegerType())
    ).model_dump_json()
    expected = (
        '{"type":"struct","fields":['
        '{"id":1,"name":"required_field","type":"string","required":true,"doc":"this is a doc"},'
        '{"id":2,"name":"optional_field","type":"int","required":false}'
        "]}"
    )
    assert actual == expected


def test_deserialization_struct() -> None:
    actual = StructType.model_validate_json(
        """
    {
        "type": "struct",
        "fields": [{
                "id": 1,
                "name": "required_field",
                "type": "string",
                "required": true,
                "doc": "this is a doc"
            },
            {
                "id": 2,
                "name": "optional_field",
                "type": "int",
                "required": false
            }
        ]
    }
    """
    )

    expected = StructType(
        NestedField(1, "required_field", StringType(), True, "this is a doc"), NestedField(2, "optional_field", IntegerType())
    )

    assert actual == expected


def test_str_struct(simple_struct: StructType) -> None:
    assert str(simple_struct) == "struct<1: required_field: required string (this is a doc), 2: optional_field: optional int>"


def test_repr_struct(simple_struct: StructType) -> None:
    assert repr(simple_struct) == (
        "StructType(fields=(NestedField(field_id=1, name='required_field', field_type=StringType(), required=True), "
        "NestedField(field_id=2, name='optional_field', field_type=IntegerType(), required=False),))"
    )


def test_serialization_list(simple_list: ListType) -> None:
    actual = simple_list.model_dump_json()
    expected = '{"type":"list","element-id":22,"element":"string","element-required":true}'
    assert actual == expected


def test_deserialization_list(simple_list: ListType) -> None:
    actual = ListType.model_validate_json('{"type": "list", "element-id": 22, "element": "string", "element-required": true}')
    assert actual == simple_list


def test_str_list(simple_list: ListType) -> None:
    assert str(simple_list) == "list<string>"


def test_repr_list(simple_list: ListType) -> None:
    assert repr(simple_list) == "ListType(type='list', element_id=22, element_type=StringType(), element_required=True)"


def test_serialization_map(simple_map: MapType) -> None:
    actual = simple_map.model_dump_json()
    expected = """{"type":"map","key-id":19,"key":"string","value-id":25,"value":"double","value-required":false}"""

    assert actual == expected


def test_deserialization_map(simple_map: MapType) -> None:
    actual = MapType.model_validate_json(
        """{"type": "map", "key-id": 19, "key": "string", "value-id": 25, "value": "double", "value-required": false}"""
    )
    assert actual == simple_map


def test_str_map(simple_map: MapType) -> None:
    assert str(simple_map) == "map<string, double>"


def test_repr_map(simple_map: MapType) -> None:
    assert (
        repr(simple_map)
        == "MapType(type='map', key_id=19, key_type=StringType(), value_id=25, value_type=DoubleType(), value_required=False)"
    )


def test_types_singleton() -> None:
    """The types are immutable so we can return the same instance multiple times"""
    assert id(BooleanType()) == id(BooleanType())
    assert id(FixedType(22)) == id(FixedType(22))
    assert id(FixedType(19)) != id(FixedType(25))


def test_deepcopy_of_singleton_fixed_type() -> None:
    """FixedType is a singleton, so deepcopy should return the same instance"""
    from copy import deepcopy

    list_of_fixed_types = [FixedType(22), FixedType(19)]
    copied_list = deepcopy(list_of_fixed_types)

    for lhs, rhs in zip(list_of_fixed_types, copied_list, strict=True):
        assert id(lhs) == id(rhs)


def test_strtobool() -> None:
    # Values that should return True
    true_values = ["y", "yes", "t", "true", "on", "1"]
    for val in true_values:
        assert strtobool(val) is True, f"Expected True for value: {val}"

    # Values that should return False
    false_values = ["n", "no", "f", "false", "off", "0"]
    for val in false_values:
        assert strtobool(val) is False, f"Expected False for value: {val}"

    # Values that should raise ValueError
    invalid_values = ["maybe", "2", "trueish", "falseish", "", " "]
    for val in invalid_values:
        with pytest.raises(ValueError, match=f"Invalid truth value: {val!r}"):
            strtobool(val)


def test_transform_dict_value_to_str() -> None:
    input_dict = {"key1": 1, "key2": 2.0, "key3": "3", "key4: ": True, "key5": False}
    expected_dict = {"key1": "1", "key2": "2.0", "key3": "3", "key4: ": "true", "key5": "false"}
    # valid values
    assert transform_dict_value_to_str(input_dict) == expected_dict
    # Null value not allowed, should raise ValueError
    input_dict["key6"] = None
    with pytest.raises(ValueError, match="None type is not a supported value in properties: key6"):
        transform_dict_value_to_str(input_dict)


# Geometry Type Tests


def test_geometry_type_default() -> None:
    """Test GeometryType with default CRS."""
    type_var = GeometryType()
    assert type_var.crs == DEFAULT_GEOMETRY_CRS
    assert str(type_var) == "geometry(OGC:CRS84)"
    assert repr(type_var) == "GeometryType()"
    assert type_var.minimum_format_version() == 3
    assert type_var.is_primitive


def test_geometry_type_custom_crs() -> None:
    """Test GeometryType with custom CRS."""
    type_var = GeometryType("EPSG:4326")
    assert type_var.crs == "EPSG:4326"
    assert str(type_var) == "geometry(EPSG:4326)"
    assert repr(type_var) == "GeometryType(crs='EPSG:4326')"


def test_geometry_type_equality() -> None:
    """Test GeometryType equality and hashing."""
    assert GeometryType() == GeometryType()
    assert GeometryType("EPSG:4326") == GeometryType("EPSG:4326")
    assert GeometryType() != GeometryType("EPSG:4326")
    assert hash(GeometryType()) == hash(GeometryType())
    assert hash(GeometryType("EPSG:4326")) == hash(GeometryType("EPSG:4326"))


def test_geometry_type_pickle() -> None:
    """Test GeometryType pickle round-trip."""
    assert GeometryType() == pickle.loads(pickle.dumps(GeometryType()))
    assert GeometryType("EPSG:4326") == pickle.loads(pickle.dumps(GeometryType("EPSG:4326")))


def test_geometry_type_serialization() -> None:
    """Test GeometryType JSON serialization."""
    assert GeometryType().model_dump_json() == '"geometry(OGC:CRS84)"'
    assert GeometryType("EPSG:4326").model_dump_json() == '"geometry(EPSG:4326)"'
    assert GeometryType.model_validate_json(GeometryType().model_dump_json()) == GeometryType()
    assert GeometryType.model_validate_json(GeometryType("EPSG:4326").model_dump_json()) == GeometryType("EPSG:4326")


def test_geometry_type_deserialization() -> None:
    """Test GeometryType JSON deserialization."""
    assert GeometryType.model_validate_json('"geometry"') == GeometryType()
    assert GeometryType.model_validate_json("\"geometry('EPSG:4326')\"") == GeometryType("EPSG:4326")
    for value in ("geometry(OGC:CRS84)", " GEOMETRY ( OGC:CRS84 ) ", "Geometry", 'geometry("OGC:CRS84")'):
        assert GeometryType.model_validate_json(json.dumps(value)) == GeometryType()
        assert IcebergType.model_validate(value) == GeometryType()
        assert NestedField.model_validate({"id": 1, "name": "geom", "type": value}).field_type == GeometryType()
    for crs in ("EPSG:3857", "projjson:custom_crs", "srid:0", "custom"):
        assert GeometryType.model_validate_json(json.dumps(f"geometry({crs})")) == GeometryType(crs)


def test_geometry_type_deserialization_failure() -> None:
    """Test GeometryType deserialization with invalid input."""
    for value in ("geometry()", "geometry( )", "geometry(a,b)", "geometry('EPSG:4326\")", "geometry(a) trailing"):
        with pytest.raises(ValidationError, match="Could not parse"):
            GeometryType.model_validate_json(json.dumps(value))


def test_geometry_type_singleton() -> None:
    """Test that GeometryType uses singleton pattern for same CRS."""
    assert id(GeometryType()) == id(GeometryType())
    assert id(GeometryType("EPSG:4326")) == id(GeometryType("EPSG:4326"))
    assert id(GeometryType()) != id(GeometryType("EPSG:4326"))


# Geography Type Tests


def test_geography_type_default() -> None:
    """Test GeographyType with default CRS and algorithm."""
    type_var = GeographyType()
    assert type_var.crs == DEFAULT_GEOGRAPHY_CRS
    assert type_var.algorithm == DEFAULT_GEOGRAPHY_ALGORITHM
    assert str(type_var) == "geography(OGC:CRS84, spherical)"
    assert repr(type_var) == "GeographyType()"
    assert type_var.minimum_format_version() == 3
    assert type_var.is_primitive


def test_geography_type_custom_crs() -> None:
    """Test GeographyType with custom CRS."""
    type_var = GeographyType("EPSG:4326")
    assert type_var.crs == "EPSG:4326"
    assert type_var.algorithm == DEFAULT_GEOGRAPHY_ALGORITHM
    assert str(type_var) == "geography(EPSG:4326, spherical)"
    assert repr(type_var) == "GeographyType(crs='EPSG:4326')"


def test_geography_type_custom_crs_and_algorithm() -> None:
    """Test GeographyType with custom CRS and algorithm."""
    type_var = GeographyType("EPSG:4326", "karney")
    assert type_var.crs == "EPSG:4326"
    assert type_var.algorithm == "karney"
    assert str(type_var) == "geography(EPSG:4326, karney)"
    assert repr(type_var) == "GeographyType(crs='EPSG:4326', algorithm='karney')"


def test_geography_type_equality() -> None:
    """Test GeographyType equality and hashing."""
    assert GeographyType() == GeographyType()
    assert GeographyType("EPSG:4326") == GeographyType("EPSG:4326")
    assert GeographyType("EPSG:4326", "karney") == GeographyType("EPSG:4326", "karney")
    assert GeographyType() != GeographyType("EPSG:4326")
    assert GeographyType("EPSG:4326") != GeographyType("EPSG:4326", "karney")
    assert hash(GeographyType()) == hash(GeographyType())


def test_geography_type_pickle() -> None:
    """Test GeographyType pickle round-trip."""
    assert GeographyType() == pickle.loads(pickle.dumps(GeographyType()))
    assert GeographyType("EPSG:4326", "karney") == pickle.loads(pickle.dumps(GeographyType("EPSG:4326", "karney")))


def test_geography_type_serialization() -> None:
    """Test GeographyType JSON serialization."""
    assert GeographyType().model_dump_json() == '"geography(OGC:CRS84, spherical)"'
    assert GeographyType("EPSG:4326").model_dump_json() == '"geography(EPSG:4326, spherical)"'
    assert GeographyType("EPSG:4326", "karney").model_dump_json() == '"geography(EPSG:4326, karney)"'
    assert GeographyType.model_validate_json(GeographyType().model_dump_json()) == GeographyType()
    assert GeographyType.model_validate_json(GeographyType("EPSG:4326").model_dump_json()) == GeographyType("EPSG:4326")
    assert GeographyType.model_validate_json(GeographyType("EPSG:4326", "karney").model_dump_json()) == GeographyType(
        "EPSG:4326", "karney"
    )


def test_geography_type_deserialization() -> None:
    """Test GeographyType JSON deserialization."""
    assert GeographyType.model_validate_json('"geography"') == GeographyType()
    assert GeographyType.model_validate_json("\"geography('EPSG:4326')\"") == GeographyType("EPSG:4326")
    assert GeographyType.model_validate_json("\"geography('EPSG:4326', 'karney')\"") == GeographyType("EPSG:4326", "karney")
    for value in (
        "geography(OGC:CRS84, spherical)",
        " GEOGRAPHY ( OGC:CRS84 , SPHERICAL ) ",
        "Geography",
        "geography(OGC:CRS84)",
        'geography("OGC:CRS84", "spherical")',
    ):
        assert GeographyType.model_validate_json(json.dumps(value)) == GeographyType()
        assert IcebergType.model_validate(value) == GeographyType()
        assert NestedField.model_validate({"id": 1, "name": "geog", "type": value}).field_type == GeographyType()
    for algorithm in ("spherical", "vincenty", "thomas", "andoyer", "karney"):
        assert GeographyType.model_validate_json(json.dumps(f"geography(EPSG:4326, {algorithm})")) == GeographyType(
            "EPSG:4326", algorithm
        )
    for raw in (["EPSG:4326", "KARNEY"], {"crs": "EPSG:4326", "algorithm": "Karney"}):
        geography = GeographyType.model_validate(raw)
        assert geography == GeographyType("EPSG:4326", "karney")
        assert str(geography) == "geography(EPSG:4326, karney)"


def test_geography_type_deserialization_failure() -> None:
    """Test GeographyType deserialization with invalid input."""
    for value in (
        "geography()",
        "geography( )",
        "geography(,spherical)",
        "geography(OGC:CRS84,)",
        "geography(a,b,c)",
        "geography('OGC:CRS84\", spherical)",
        "geography(OGC:CRS84, 'spherical\")",
        "geography(a) trailing",
    ):
        with pytest.raises(ValidationError, match="Could not parse"):
            GeographyType.model_validate_json(json.dumps(value))


def test_geography_type_deserialization_invalid_algorithm() -> None:
    for value in ("geography(OGC:CRS84, bogus)", "geography(OGC:CRS84, planar)"):
        with pytest.raises(ValidationError, match="Invalid edge interpolation algorithm"):
            GeographyType.model_validate_json(json.dumps(value))
    for raw in (["OGC:CRS84", "bogus"], {"crs": "OGC:CRS84", "algorithm": "planar"}):
        with pytest.raises(ValidationError, match="Invalid edge interpolation algorithm"):
            GeographyType.model_validate(raw)
    with pytest.raises(ValidationError, match="Invalid edge interpolation algorithm"):
        GeographyType("OGC:CRS84", "bogus")


def test_geography_type_singleton() -> None:
    """Test that GeographyType uses singleton pattern for same parameters."""
    assert id(GeographyType()) == id(GeographyType())
    assert id(GeographyType("EPSG:4326")) == id(GeographyType("EPSG:4326"))
    assert id(GeographyType("EPSG:4326", "karney")) == id(GeographyType("EPSG:4326", "karney"))
    assert id(GeographyType()) != id(GeographyType("EPSG:4326"))


# NestedField with geometry/geography types


def test_nested_field_with_geometry() -> None:
    """Test NestedField with GeometryType."""
    field = NestedField(1, "location", GeometryType(), required=True)
    assert isinstance(field.field_type, GeometryType)
    assert field.field_type.crs == DEFAULT_GEOMETRY_CRS


def test_nested_field_with_geography() -> None:
    """Test NestedField with GeographyType."""
    field = NestedField(1, "location", GeographyType("EPSG:4326", "karney"), required=True)
    assert isinstance(field.field_type, GeographyType)
    assert field.field_type.crs == "EPSG:4326"
    assert field.field_type.algorithm == "karney"


def test_nested_field_geometry_as_string() -> None:
    """Test NestedField with geometry type specified as string."""
    field = NestedField(1, "location", "geometry", required=True)
    assert isinstance(field.field_type, GeometryType)
    assert field.field_type.crs == DEFAULT_GEOMETRY_CRS


def test_nested_field_geography_as_string() -> None:
    """Test NestedField with geography type specified as string."""
    field = NestedField(1, "location", "geography", required=True)
    assert isinstance(field.field_type, GeographyType)
    assert field.field_type.crs == DEFAULT_GEOGRAPHY_CRS
    assert field.field_type.algorithm == DEFAULT_GEOGRAPHY_ALGORITHM


def test_nested_field_geometry_with_params_as_string() -> None:
    """Test NestedField with parameterized geometry type as string."""
    field = NestedField(1, "location", "geometry('EPSG:4326')", required=True)
    assert isinstance(field.field_type, GeometryType)
    assert field.field_type.crs == "EPSG:4326"


def test_nested_field_geography_with_params_as_string() -> None:
    """Test NestedField with parameterized geography type as string."""
    field = NestedField(1, "location", "geography('EPSG:4326', 'karney')", required=True)
    assert isinstance(field.field_type, GeographyType)
    assert field.field_type.crs == "EPSG:4326"
    assert field.field_type.algorithm == "karney"


@pytest.mark.parametrize("key", ["initial-default", "write-default"])
@pytest.mark.parametrize(
    "field_type, default",
    [
        (UnknownType(), "a"),
        (GeometryType(), "POINT (30 10)"),
        (GeometryType("EPSG:4326"), b"\x01\x01"),
        (GeographyType(), "POINT (30 10)"),
        (GeographyType("EPSG:4326", "karney"), b"\x01\x01"),
        (VectorType("float32", 2), [1.0, 2.0]),
    ],
    ids=str,
)
def test_nested_field_rejects_non_null_default(field_type: PrimitiveType, default: str | bytes | list[float], key: str) -> None:
    error = re.escape(f"Invalid default value for {field_type}: {default!r} (must be null)")
    # Both as constructed in Python and as loaded from JSON, where the type is a string
    for type_value in (field_type, str(field_type)):
        field = {"id": 1, "name": "field", "type": type_value, "required": False}
        with pytest.raises(ValueError, match=error):
            NestedField.model_validate({**field, key: default})

        assert NestedField.model_validate({**field, key: None}) == NestedField(1, "field", field_type)


def test_vector_type() -> None:
    type_var = VectorType("float32", 768)
    assert type_var.element_type == "float32"
    assert type_var.dimension == 768
    assert str(type_var) == "vector(float32, 768)"
    assert repr(type_var) == "VectorType(element_type='float32', dimension=768)"
    assert type_var.minimum_format_version() == 4
    assert type_var.is_primitive


def test_vector_type_equality() -> None:
    assert VectorType("int32", 8) == VectorType("int32", 8)
    assert VectorType("INT32", 8) == VectorType("int32", 8)
    assert hash(VectorType("int32", 8)) == hash(VectorType("int32", 8))
    assert VectorType("int32", 8) != VectorType("int64", 8)
    assert VectorType("int32", 8) != VectorType("int32", 16)
    assert VectorType("int32", 8) != ListType(1, IntegerType(), element_required=True)


def test_vector_type_pickle() -> None:
    assert VectorType("float32", 768) == pickle.loads(pickle.dumps(VectorType("float32", 768)))


def test_vector_type_serialization() -> None:
    for element_type in ("int8", "int16", "int32", "int64", "float16", "float32", "float64"):
        type_var = VectorType(element_type, 128)
        assert type_var.model_dump_json() == f'"vector({element_type}, 128)"'
        assert VectorType.model_validate_json(type_var.model_dump_json()) == type_var
        assert IcebergType.model_validate(str(type_var)) == type_var


def test_vector_type_deserialization() -> None:
    for value, expected in (
        ("vector(int32, 768)", VectorType("int32", 768)),
        ("Vector(Float32, 3)", VectorType("float32", 3)),
        ("vector(float32, 1)", VectorType("float32", 1)),
        ("vector(INT8, 16)", VectorType("int8", 16)),
        ("vector( float64 , 1536 )", VectorType("float64", 1536)),
    ):
        assert IcebergType.model_validate(value) == expected
        assert NestedField.model_validate({"id": 1, "name": "emb", "type": value, "required": True}).field_type == expected


def test_vector_type_deserialization_failure() -> None:
    for value in (
        "vector",
        "vector()",
        "vector(float32)",
        "vector(float32, -1)",
        "vector(float32, 3) trailing",
        "vector(float32, \u0663)",
    ):
        with pytest.raises(ValidationError, match="Could not parse"):
            IcebergType.model_validate(value)

    with pytest.raises(ValidationError, match="Invalid vector element type: string"):
        IcebergType.model_validate("vector(string, 3)")


def test_vector_type_validation() -> None:
    with pytest.raises(ValidationError, match="Invalid vector element type: float"):
        VectorType("float", 3)

    for dimension in (0, -1, 2**31):
        with pytest.raises(ValidationError, match=f"Vector dimension must be between 1 and 2147483647: {dimension}"):
            VectorType("float32", dimension)

    assert VectorType("float32", 2**31 - 1).dimension == 2**31 - 1


def test_decimal_precision_validation() -> None:
    """Test that DecimalType rejects precision outside the [1, 38] range."""
    decimal_type = DecimalType(38, 2)
    assert decimal_type.precision == 38

    with pytest.raises(ValidationError, match="Decimal precision must be between 1 and 38"):
        DecimalType(39, 2)

    with pytest.raises(ValidationError, match="Decimal precision must be between 1 and 38"):
        DecimalType(0, 2)

    with pytest.raises(ValidationError, match="Decimal precision must be between 1 and 38"):
        DecimalType(-5, 2)


def test_decimal_scale_validation() -> None:
    """Test that DecimalType rejects a scale that is negative or exceeds the precision."""
    assert DecimalType(9, 9).scale == 9
    assert DecimalType(9, 0).scale == 0

    with pytest.raises(ValidationError, match="Decimal scale must be between 0 and the precision"):
        DecimalType(10, -1)

    with pytest.raises(ValidationError, match="Decimal scale must be between 0 and the precision"):
        DecimalType(5, 10)


def test_nested_field_nanosecond_defaults() -> None:
    """Nanosecond defaults load as nanoseconds since epoch and serialize back without losing precision."""
    for field_type, expected_json in (
        (TimestampNanoType(), "2017-11-16T22:31:08.123456789"),
        (TimestamptzNanoType(), "2017-11-16T22:31:08.123456789+00:00"),
    ):
        field = NestedField(1, "ts", field_type, initial_default=expected_json)

        assert field.initial_default == 1510871468123456789
        assert field.model_dump()["initial-default"] == expected_json
