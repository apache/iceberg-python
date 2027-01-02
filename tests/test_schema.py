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

from collections.abc import Callable
from textwrap import dedent
from typing import Any

import pyarrow as pa
import pytest

from pyiceberg.exceptions import ResolveError, ValidationError
from pyiceberg.io.pyarrow import UnsupportedPyArrowTypeException
from pyiceberg.schema import (
    Accessor,
    Schema,
    _check_schema_compatible,
    assign_fresh_schema_ids,
    build_position_accessors,
    index_by_id,
    index_by_name,
    promote,
    prune_columns,
    sanitize_column_names,
)
from pyiceberg.table import Table, Transaction
from pyiceberg.table.metadata_columns import project_schema
from pyiceberg.table.update.schema import UpdateSchema
from pyiceberg.typedef import EMPTY_DICT, StructProtocol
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
)

TEST_PRIMITIVE_TYPES = [
    BooleanType(),
    IntegerType(),
    LongType(),
    FloatType(),
    DoubleType(),
    DecimalType(10, 2),
    DecimalType(38, 2),
    StringType(),
    DateType(),
    TimeType(),
    TimestamptzType(),
    TimestampType(),
    BinaryType(),
    FixedType(16),
    FixedType(20),
    UUIDType(),
]


def test_assign_fresh_schema_ids_preserves_defaults() -> None:
    schema = Schema(NestedField(42, "retries", IntegerType(), initial_default=1, write_default=0))

    field = assign_fresh_schema_ids(schema).find_field(1)

    assert field.initial_default == 1
    assert field.initial_default_value == 1
    assert field.write_default == 0


def test_schema_str(table_schema_simple: Schema) -> None:
    """Test casting a schema to a string"""
    assert str(table_schema_simple) == dedent(
        """\
    table {
      1: foo: optional string
      2: bar: required int
      3: baz: optional boolean
    }"""
    )


def test_schema_repr_single_field() -> None:
    """Test schema representation"""
    actual = repr(Schema(NestedField(field_id=1, name="foo", field_type=StringType()), schema_id=1))
    expected = (
        "Schema(NestedField(field_id=1, name='foo', field_type=StringType(), required=False), "
        "schema_id=1, identifier_field_ids=[])"
    )
    assert expected == actual


def test_schema_repr_two_fields() -> None:
    """Test schema representation"""
    actual = repr(
        Schema(
            NestedField(field_id=1, name="foo", field_type=StringType()),
            NestedField(field_id=2, name="bar", field_type=IntegerType(), required=False),
            schema_id=1,
        )
    )
    expected = (
        "Schema(NestedField(field_id=1, name='foo', field_type=StringType(), required=False), "
        "NestedField(field_id=2, name='bar', field_type=IntegerType(), required=False), "
        "schema_id=1, identifier_field_ids=[])"
    )
    assert expected == actual


def test_empty_schema_equality() -> None:
    assert Schema() == Schema()


def test_schema_equality_ignores_identifier_field_order() -> None:
    fields = (
        NestedField(field_id=1, name="foo", field_type=LongType(), required=True),
        NestedField(field_id=2, name="bar", field_type=LongType(), required=True),
    )
    assert Schema(*fields, identifier_field_ids=[1, 2]) == Schema(*fields, identifier_field_ids=[2, 1])


def test_schema_raise_on_duplicate_names() -> None:
    """Test schema representation"""
    with pytest.raises(ValueError) as exc_info:
        Schema(
            NestedField(field_id=1, name="foo", field_type=StringType(), required=False),
            NestedField(field_id=2, name="bar", field_type=IntegerType(), required=True),
            NestedField(field_id=3, name="baz", field_type=BooleanType(), required=False),
            NestedField(field_id=4, name="baz", field_type=BooleanType(), required=False),
            schema_id=1,
            identifier_field_ids=[2],
        )

    assert "Invalid schema, multiple fields for name baz: 3 and 4" in str(exc_info.value)


def test_schema_raise_on_duplicate_field_ids() -> None:
    # Unassigned fields carry ID -1 until fresh IDs are assigned, so -1 can repeat, also nested
    Schema(
        NestedField(field_id=-1, name="foo", field_type=IntegerType(), required=False),
        NestedField(field_id=-1, name="bar", field_type=StringType(), required=False),
        NestedField(
            field_id=-1,
            name="baz",
            field_type=StructType(NestedField(field_id=-1, name="qux", field_type=IntegerType(), required=False)),
            required=False,
        ),
        NestedField(
            field_id=-1,
            name="quux",
            field_type=MapType(key_id=-1, key_type=StringType(), value_id=-1, value_type=IntegerType(), value_required=False),
            required=False,
        ),
    )

    # ID 0 is not an unassigned marker, so it cannot repeat either
    with pytest.raises(ValueError, match="multiple fields for id 0"):
        Schema(
            NestedField(field_id=0, name="foo", field_type=IntegerType(), required=False),
            NestedField(field_id=0, name="bar", field_type=StringType(), required=False),
        )

    with pytest.raises(ValueError, match="Invalid schema, multiple fields for id 1: foo and bar"):
        Schema(
            NestedField(field_id=1, name="foo", field_type=IntegerType(), required=False),
            NestedField(field_id=1, name="bar", field_type=StringType(), required=False),
        )

    # Nested fields, list elements, and map keys share the same ID space
    with pytest.raises(ValueError, match="multiple fields for id 2"):
        Schema(
            NestedField(
                field_id=1,
                name="foo",
                field_type=StructType(
                    NestedField(field_id=2, name="bar", field_type=IntegerType(), required=False),
                    NestedField(field_id=2, name="baz", field_type=IntegerType(), required=False),
                ),
                required=False,
            )
        )

    with pytest.raises(ValueError, match="multiple fields for id 1"):
        Schema(
            NestedField(field_id=1, name="foo", field_type=IntegerType(), required=False),
            NestedField(
                field_id=2,
                name="bar",
                field_type=ListType(element_id=1, element_type=IntegerType(), element_required=False),
                required=False,
            ),
        )

    with pytest.raises(ValueError, match="multiple fields for id 1"):
        Schema(
            NestedField(field_id=1, name="foo", field_type=IntegerType(), required=False),
            NestedField(
                field_id=2,
                name="bar",
                field_type=MapType(key_id=1, key_type=StringType(), value_id=3, value_type=IntegerType(), value_required=False),
                required=False,
            ),
        )

    with pytest.raises(ValueError, match="multiple fields for id 1"):
        Schema(
            NestedField(field_id=1, name="foo", field_type=IntegerType(), required=False),
            NestedField(
                field_id=2,
                name="bar",
                field_type=MapType(key_id=3, key_type=StringType(), value_id=1, value_type=IntegerType(), value_required=False),
                required=False,
            ),
        )


def test_schema_index_by_id_visitor(table_schema_nested: Schema) -> None:
    """Test index_by_id visitor function"""
    index = index_by_id(table_schema_nested)
    assert index == {
        1: NestedField(field_id=1, name="foo", field_type=StringType(), required=False),
        2: NestedField(field_id=2, name="bar", field_type=IntegerType(), required=True),
        3: NestedField(field_id=3, name="baz", field_type=BooleanType(), required=False),
        4: NestedField(
            field_id=4,
            name="qux",
            field_type=ListType(element_id=5, element_type=StringType(), element_required=True),
            required=True,
        ),
        5: NestedField(field_id=5, name="element", field_type=StringType(), required=True),
        6: NestedField(
            field_id=6,
            name="quux",
            field_type=MapType(
                key_id=7,
                key_type=StringType(),
                value_id=8,
                value_type=MapType(key_id=9, key_type=StringType(), value_id=10, value_type=IntegerType(), value_required=True),
                value_required=True,
            ),
            required=True,
        ),
        7: NestedField(field_id=7, name="key", field_type=StringType(), required=True),
        9: NestedField(field_id=9, name="key", field_type=StringType(), required=True),
        8: NestedField(
            field_id=8,
            name="value",
            field_type=MapType(key_id=9, key_type=StringType(), value_id=10, value_type=IntegerType(), value_required=True),
            required=True,
        ),
        10: NestedField(field_id=10, name="value", field_type=IntegerType(), required=True),
        11: NestedField(
            field_id=11,
            name="location",
            field_type=ListType(
                element_id=12,
                element_type=StructType(
                    NestedField(field_id=13, name="latitude", field_type=FloatType(), required=False),
                    NestedField(field_id=14, name="longitude", field_type=FloatType(), required=False),
                ),
                element_required=True,
            ),
            required=True,
        ),
        12: NestedField(
            field_id=12,
            name="element",
            field_type=StructType(
                NestedField(field_id=13, name="latitude", field_type=FloatType(), required=False),
                NestedField(field_id=14, name="longitude", field_type=FloatType(), required=False),
            ),
            required=True,
        ),
        13: NestedField(field_id=13, name="latitude", field_type=FloatType(), required=False),
        14: NestedField(field_id=14, name="longitude", field_type=FloatType(), required=False),
        15: NestedField(
            field_id=15,
            name="person",
            field_type=StructType(
                NestedField(field_id=16, name="name", field_type=StringType(), required=False),
                NestedField(field_id=17, name="age", field_type=IntegerType(), required=True),
            ),
            required=False,
        ),
        16: NestedField(field_id=16, name="name", field_type=StringType(), required=False),
        17: NestedField(field_id=17, name="age", field_type=IntegerType(), required=True),
    }


def test_schema_index_by_name_visitor(table_schema_nested: Schema) -> None:
    """Test index_by_name visitor function"""
    table_schema_nested = Schema(
        NestedField(field_id=1, name="foo", field_type=StringType(), required=False),
        NestedField(field_id=2, name="bar", field_type=IntegerType(), required=True),
        NestedField(field_id=3, name="baz", field_type=BooleanType(), required=False),
        NestedField(
            field_id=4,
            name="qux",
            field_type=ListType(element_id=5, element_type=StringType(), element_required=True),
            required=True,
        ),
        NestedField(
            field_id=6,
            name="quux",
            field_type=MapType(
                key_id=7,
                key_type=StringType(),
                value_id=8,
                value_type=MapType(key_id=9, key_type=StringType(), value_id=10, value_type=IntegerType(), value_required=True),
                value_required=True,
            ),
            required=True,
        ),
        NestedField(
            field_id=11,
            name="location",
            field_type=ListType(
                element_id=12,
                element_type=StructType(
                    NestedField(field_id=13, name="latitude", field_type=FloatType(), required=False),
                    NestedField(field_id=14, name="longitude", field_type=FloatType(), required=False),
                ),
                element_required=True,
            ),
            required=True,
        ),
        NestedField(
            field_id=15,
            name="person",
            field_type=StructType(
                NestedField(field_id=16, name="name", field_type=StringType(), required=False),
                NestedField(field_id=17, name="age", field_type=IntegerType(), required=True),
            ),
            required=False,
        ),
        schema_id=1,
        identifier_field_ids=[2],
    )
    index = index_by_name(table_schema_nested)
    assert index == {
        "foo": 1,
        "bar": 2,
        "baz": 3,
        "qux": 4,
        "qux.element": 5,
        "quux": 6,
        "quux.key": 7,
        "quux.value": 8,
        "quux.value.key": 9,
        "quux.value.value": 10,
        "location": 11,
        "location.element": 12,
        "location.element.latitude": 13,
        "location.element.longitude": 14,
        "location.latitude": 13,
        "location.longitude": 14,
        "person": 15,
        "person.name": 16,
        "person.age": 17,
    }


def test_index_by_name_rejects_non_struct_type() -> None:
    with pytest.raises(AttributeError, match="ListType object has no attribute 'fields'"):
        index_by_name(ListType(element_id=1, element_type=StringType(), element_required=True))


def test_schema_find_column_name(table_schema_nested: Schema) -> None:
    """Test finding a column name using its field ID"""
    assert table_schema_nested.find_column_name(1) == "foo"
    assert table_schema_nested.find_column_name(2) == "bar"
    assert table_schema_nested.find_column_name(3) == "baz"
    assert table_schema_nested.find_column_name(4) == "qux"
    assert table_schema_nested.find_column_name(5) == "qux.element"
    assert table_schema_nested.find_column_name(6) == "quux"
    assert table_schema_nested.find_column_name(7) == "quux.key"
    assert table_schema_nested.find_column_name(8) == "quux.value"
    assert table_schema_nested.find_column_name(9) == "quux.value.key"
    assert table_schema_nested.find_column_name(10) == "quux.value.value"
    assert table_schema_nested.find_column_name(11) == "location"
    assert table_schema_nested.find_column_name(12) == "location.element"
    assert table_schema_nested.find_column_name(13) == "location.element.latitude"
    assert table_schema_nested.find_column_name(14) == "location.element.longitude"


def test_schema_find_column_name_on_id_not_found(table_schema_nested: Schema) -> None:
    """Test raising an error when a field ID cannot be found"""
    assert table_schema_nested.find_column_name(99) is None


def test_schema_find_column_name_by_id(table_schema_simple: Schema) -> None:
    """Test finding a column name given its field ID"""
    assert table_schema_simple.find_column_name(1) == "foo"
    assert table_schema_simple.find_column_name(2) == "bar"
    assert table_schema_simple.find_column_name(3) == "baz"


def test_schema_find_field_by_id(table_schema_simple: Schema) -> None:
    """Test finding a column using its field ID"""
    index = index_by_id(table_schema_simple)

    column1 = index[1]
    assert isinstance(column1, NestedField)
    assert column1.field_id == 1
    assert column1.field_type == StringType()
    assert column1.required is False

    column2 = index[2]
    assert isinstance(column2, NestedField)
    assert column2.field_id == 2
    assert column2.field_type == IntegerType()
    assert column2.required is True

    column3 = index[3]
    assert isinstance(column3, NestedField)
    assert column3.field_id == 3
    assert column3.field_type == BooleanType()
    assert column3.required is False


def test_schema_find_field_by_id_raise_on_unknown_field(table_schema_simple: Schema) -> None:
    """Test raising when the field ID is not found among columns"""
    index = index_by_id(table_schema_simple)
    with pytest.raises(Exception) as exc_info:
        _ = index[4]
    assert str(exc_info.value) == "4"


def test_schema_find_field_type_by_id(table_schema_simple: Schema) -> None:
    """Test retrieving a columns' type using its field ID"""
    index = index_by_id(table_schema_simple)
    assert index[1] == NestedField(field_id=1, name="foo", field_type=StringType(), required=False)
    assert index[2] == NestedField(field_id=2, name="bar", field_type=IntegerType(), required=True)
    assert index[3] == NestedField(field_id=3, name="baz", field_type=BooleanType(), required=False)


def test_index_by_id_schema_visitor_raise_on_unregistered_type() -> None:
    """Test raising a NotImplementedError when an invalid type is provided to the index_by_id function"""
    with pytest.raises(NotImplementedError) as exc_info:
        index_by_id("foo")  # type: ignore
    assert "Cannot visit non-type: foo" in str(exc_info.value)


def test_schema_find_field(table_schema_simple: Schema) -> None:
    """Test finding a field in a schema"""
    assert (
        table_schema_simple.find_field(1)
        == table_schema_simple.find_field("foo")
        == table_schema_simple.find_field("FOO", case_sensitive=False)
        == NestedField(field_id=1, name="foo", field_type=StringType(), required=False)
    )
    assert (
        table_schema_simple.find_field(2)
        == table_schema_simple.find_field("bar")
        == table_schema_simple.find_field("BAR", case_sensitive=False)
        == NestedField(field_id=2, name="bar", field_type=IntegerType(), required=True)
    )
    assert (
        table_schema_simple.find_field(3)
        == table_schema_simple.find_field("baz")
        == table_schema_simple.find_field("BAZ", case_sensitive=False)
        == NestedField(field_id=3, name="baz", field_type=BooleanType(), required=False)
    )


def test_schema_find_type(table_schema_simple: Schema) -> None:
    """Test finding the type of a column given its field ID"""
    assert (
        table_schema_simple.find_type(1)
        == table_schema_simple.find_type("foo")
        == table_schema_simple.find_type("FOO", case_sensitive=False)
        == StringType()
    )
    assert (
        table_schema_simple.find_type(2)
        == table_schema_simple.find_type("bar")
        == table_schema_simple.find_type("BAR", case_sensitive=False)
        == IntegerType()
    )
    assert (
        table_schema_simple.find_type(3)
        == table_schema_simple.find_type("baz")
        == table_schema_simple.find_type("BAZ", case_sensitive=False)
        == BooleanType()
    )


def test_build_position_accessors(table_schema_nested: Schema) -> None:
    accessors = build_position_accessors(table_schema_nested)
    assert accessors == {
        1: Accessor(position=0, inner=None),
        2: Accessor(position=1, inner=None),
        3: Accessor(position=2, inner=None),
        4: Accessor(position=3, inner=None),
        6: Accessor(position=4, inner=None),
        11: Accessor(position=5, inner=None),
        15: Accessor(position=6, inner=None),
        16: Accessor(position=6, inner=Accessor(position=0, inner=None)),
        17: Accessor(position=6, inner=Accessor(position=1, inner=None)),
    }


def test_build_position_accessors_with_struct(table_schema_nested: Schema) -> None:
    class TestStruct(StructProtocol):
        def __init__(self, pos: dict[int, Any] = EMPTY_DICT):
            self._pos: dict[int, Any] = pos

        def __setitem__(self, pos: int, value: Any) -> None:
            pass

        def __getitem__(self, pos: int) -> Any:
            return self._pos[pos]

    accessors = build_position_accessors(table_schema_nested)
    container = TestStruct({6: TestStruct({0: "name"})})
    inner_accessor = accessors.get(16)
    assert inner_accessor
    assert inner_accessor.get(container) == "name"


def test_serialize_schema(table_schema_with_full_nested_fields: Schema) -> None:
    actual = table_schema_with_full_nested_fields.model_dump_json()
    expected = (
        '{"type":"struct","fields":['
        '{"id":1,"name":"foo","type":"string","required":false,"doc":"foo doc",'
        '"initial-default":"foo initial","write-default":"foo write"},'
        '{"id":2,"name":"bar","type":"int","required":true,"doc":"bar doc",'
        '"initial-default":42,"write-default":43},'
        '{"id":3,"name":"baz","type":"boolean","required":false,"doc":"baz doc",'
        '"initial-default":true,"write-default":false}],'
        '"schema-id":1,"identifier-field-ids":[2]}'
    )
    assert actual == expected


def test_deserialize_schema(table_schema_with_full_nested_fields: Schema) -> None:
    actual = Schema.model_validate_json(
        '{"type": "struct", "fields": ['
        '{"id": 1, "name": "foo", "type": "string", "required": false, "doc": "foo doc", '
        '"initial-default": "foo initial", "write-default": "foo write"}, '
        '{"id": 2, "name": "bar", "type": "int", "required": true, "doc": "bar doc", '
        '"initial-default": 42, "write-default": 43}, '
        '{"id": 3, "name": "baz", "type": "boolean", "required": false, "doc": "baz doc", '
        '"initial-default": true, "write-default": false}], '
        '"schema-id": 1, "identifier-field-ids": [2]}'
    )
    expected = table_schema_with_full_nested_fields
    assert actual == expected


def test_sanitize() -> None:
    before_sanitized = Schema(
        NestedField(field_id=1, name="foo_field/bar", field_type=StringType(), required=True),
        NestedField(
            field_id=2,
            name="foo_list/bar",
            field_type=ListType(element_id=3, element_type=StringType(), element_required=True),
            required=True,
        ),
        NestedField(
            field_id=4,
            name="foo_map/bar",
            field_type=MapType(
                key_id=5,
                key_type=StringType(),
                value_id=6,
                value_type=MapType(key_id=7, key_type=StringType(), value_id=20, value_type=IntegerType(), value_required=True),
                value_required=True,
            ),
            required=True,
        ),
        NestedField(
            field_id=8,
            name="foo_struct/bar",
            field_type=StructType(
                NestedField(field_id=9, name="foo_struct_1/bar", field_type=StringType(), required=False),
                NestedField(field_id=10, name="foo_struct_2/bar", field_type=IntegerType(), required=True),
            ),
            required=False,
        ),
        NestedField(
            field_id=11,
            name="foo_list_2/bar",
            field_type=ListType(
                element_id=12,
                element_type=StructType(
                    NestedField(field_id=13, name="foo_list_2_1/bar", field_type=LongType(), required=True),
                    NestedField(field_id=14, name="foo_list_2_2/bar", field_type=LongType(), required=True),
                ),
                element_required=False,
            ),
            required=False,
        ),
        NestedField(
            field_id=15,
            name="foo_map_2/bar",
            field_type=MapType(
                key_id=16,
                value_id=17,
                key_type=StructType(
                    NestedField(field_id=18, name="foo_map_2_1/bar", field_type=StringType(), required=True),
                ),
                value_type=StructType(
                    NestedField(field_id=19, name="foo_map_2_2/bar", field_type=FloatType(), required=True),
                ),
                value_required=True,
            ),
            required=True,
        ),
        schema_id=1,
        identifier_field_ids=[1],
    )
    expected_schema = Schema(
        NestedField(field_id=1, name="foo_field_x2Fbar", field_type=StringType(), required=True),
        NestedField(
            field_id=2,
            name="foo_list_x2Fbar",
            field_type=ListType(element_id=3, element_type=StringType(), element_required=True),
            required=True,
        ),
        NestedField(
            field_id=4,
            name="foo_map_x2Fbar",
            field_type=MapType(
                key_id=5,
                key_type=StringType(),
                value_id=6,
                value_type=MapType(key_id=7, key_type=StringType(), value_id=20, value_type=IntegerType(), value_required=True),
                value_required=True,
            ),
            required=True,
        ),
        NestedField(
            field_id=8,
            name="foo_struct_x2Fbar",
            field_type=StructType(
                NestedField(field_id=9, name="foo_struct_1_x2Fbar", field_type=StringType(), required=False),
                NestedField(field_id=10, name="foo_struct_2_x2Fbar", field_type=IntegerType(), required=True),
            ),
            required=False,
        ),
        NestedField(
            field_id=11,
            name="foo_list_2_x2Fbar",
            field_type=ListType(
                element_id=12,
                element_type=StructType(
                    NestedField(field_id=13, name="foo_list_2_1_x2Fbar", field_type=LongType(), required=True),
                    NestedField(field_id=14, name="foo_list_2_2_x2Fbar", field_type=LongType(), required=True),
                ),
                element_required=False,
            ),
            required=False,
        ),
        NestedField(
            field_id=15,
            name="foo_map_2_x2Fbar",
            field_type=MapType(
                key_id=16,
                value_id=17,
                key_type=StructType(
                    NestedField(field_id=18, name="foo_map_2_1_x2Fbar", field_type=StringType(), required=True),
                ),
                value_type=StructType(
                    NestedField(field_id=19, name="foo_map_2_2_x2Fbar", field_type=FloatType(), required=True),
                ),
                value_required=True,
            ),
            required=True,
        ),
        schema_id=1,
        identifier_field_ids=[1],
    )
    assert sanitize_column_names(before_sanitized) == expected_schema


def test_sanitize_keeps_column_defaults() -> None:
    schema = Schema(
        NestedField(field_id=1, name="id", field_type=LongType(), required=True),
        NestedField(
            field_id=2,
            name="status",
            field_type=StringType(),
            required=False,
            initial_default="new",
            write_default="pending",
        ),
        NestedField(
            field_id=3,
            name="nested",
            field_type=StructType(
                NestedField(field_id=4, name="x", field_type=StringType(), required=False, initial_default="hi"),
                NestedField(field_id=5, name="y", field_type=StringType(), required=False),
            ),
            required=False,
        ),
    )

    # Sanitizing names that are already compatible must not change the schema
    assert sanitize_column_names(schema) == schema

    # Fields that do get renamed keep their defaults, including nested fields
    renamed = sanitize_column_names(
        Schema(
            NestedField(
                field_id=1,
                name="st-atus",
                field_type=StringType(),
                required=False,
                initial_default="new",
                write_default="pending",
            ),
            NestedField(
                field_id=2,
                name="nest-ed",
                field_type=StructType(
                    NestedField(field_id=3, name="x/y", field_type=StringType(), required=False, initial_default="hi")
                ),
                required=False,
            ),
        )
    )
    assert renamed.find_field(1).name == "st_x2Datus"
    assert renamed.find_field(1).initial_default == "new"
    assert renamed.find_field(1).write_default == "pending"
    assert renamed.find_field(3).name == "x_x2Fy"
    assert renamed.find_field(3).initial_default == "hi"


def test_prune_columns_string(table_schema_nested_with_struct_key_map: Schema) -> None:
    assert prune_columns(table_schema_nested_with_struct_key_map, {1}, False) == Schema(
        NestedField(field_id=1, name="foo", field_type=StringType(), required=True), schema_id=1, identifier_field_ids=[1]
    )


def test_prune_columns_string_full(table_schema_nested_with_struct_key_map: Schema) -> None:
    assert prune_columns(table_schema_nested_with_struct_key_map, {1}, True) == Schema(
        NestedField(field_id=1, name="foo", field_type=StringType(), required=True),
        schema_id=1,
        identifier_field_ids=[1],
    )


def test_prune_columns_keeps_nested_identifier_field() -> None:
    schema = Schema(
        NestedField(
            field_id=10,
            name="s",
            field_type=StructType(
                NestedField(field_id=11, name="x", field_type=IntegerType(), required=True),
                NestedField(field_id=12, name="y", field_type=IntegerType(), required=False),
            ),
            required=True,
        ),
        NestedField(field_id=20, name="b", field_type=IntegerType(), required=False),
        schema_id=1,
        identifier_field_ids=[11],
    )

    # Selecting the struct keeps the nested identifier field, so it stays an identifier
    assert prune_columns(schema, {10}, True).identifier_field_ids == [11]
    assert schema.select("s").identifier_field_ids == [11]
    # Selecting the identifier field itself also keeps it
    assert prune_columns(schema, {11}, False).identifier_field_ids == [11]
    # Pruning the identifier field away drops it from the identifier fields
    assert prune_columns(schema, {20}, True).identifier_field_ids == []
    # The struct is retained but the identifier field inside it is pruned away
    assert prune_columns(schema, {12}, False).identifier_field_ids == []


def test_prune_columns_list(table_schema_nested: Schema) -> None:
    assert prune_columns(table_schema_nested, {5}, False) == Schema(
        NestedField(
            field_id=4,
            name="qux",
            field_type=ListType(type="list", element_id=5, element_type=StringType(), element_required=True),
            required=True,
        ),
        schema_id=1,
        identifier_field_ids=[],
    )


def test_prune_columns_list_itself(table_schema_nested: Schema) -> None:
    with pytest.raises(ValueError) as exc_info:
        assert prune_columns(table_schema_nested, {4}, False)
    assert "Cannot explicitly project List or Map types, 4:qux of type list<string> was selected" in str(exc_info.value)


def test_prune_columns_list_full(table_schema_nested: Schema) -> None:
    assert prune_columns(table_schema_nested, {5}, True) == Schema(
        NestedField(
            field_id=4,
            name="qux",
            field_type=ListType(type="list", element_id=5, element_type=StringType(), element_required=True),
            required=True,
        ),
        schema_id=1,
        identifier_field_ids=[],
    )


def test_prune_columns_map(table_schema_nested: Schema) -> None:
    assert prune_columns(table_schema_nested, {9}, False) == Schema(
        NestedField(
            field_id=6,
            name="quux",
            field_type=MapType(
                type="map",
                key_id=7,
                key_type=StringType(),
                value_id=8,
                value_type=MapType(
                    type="map", key_id=9, key_type=StringType(), value_id=10, value_type=IntegerType(), value_required=True
                ),
                value_required=True,
            ),
            required=True,
        ),
        schema_id=1,
        identifier_field_ids=[],
    )


def test_prune_columns_map_itself(table_schema_nested: Schema) -> None:
    with pytest.raises(ValueError) as exc_info:
        assert prune_columns(table_schema_nested, {6}, False)
    assert "Cannot explicitly project List or Map types, 6:quux of type map<string, map<string, int>> was selected" in str(
        exc_info.value
    )


def test_prune_columns_map_full(table_schema_nested: Schema) -> None:
    assert prune_columns(table_schema_nested, {9}, True) == Schema(
        NestedField(
            field_id=6,
            name="quux",
            field_type=MapType(
                type="map",
                key_id=7,
                key_type=StringType(),
                value_id=8,
                value_type=MapType(
                    type="map", key_id=9, key_type=StringType(), value_id=10, value_type=IntegerType(), value_required=True
                ),
                value_required=True,
            ),
            required=True,
        ),
        schema_id=1,
        identifier_field_ids=[],
    )


def test_prune_columns_map_key(table_schema_nested: Schema) -> None:
    assert prune_columns(table_schema_nested, {10}, False) == Schema(
        NestedField(
            field_id=6,
            name="quux",
            field_type=MapType(
                type="map",
                key_id=7,
                key_type=StringType(),
                value_id=8,
                value_type=MapType(
                    type="map", key_id=9, key_type=StringType(), value_id=10, value_type=IntegerType(), value_required=True
                ),
                value_required=True,
            ),
            required=True,
        ),
        schema_id=1,
        identifier_field_ids=[],
    )


def test_prune_columns_struct(table_schema_nested: Schema) -> None:
    assert prune_columns(table_schema_nested, {16}, False) == Schema(
        NestedField(
            field_id=15,
            name="person",
            field_type=StructType(NestedField(field_id=16, name="name", field_type=StringType(), required=False)),
            required=False,
        ),
        schema_id=1,
        identifier_field_ids=[],
    )


def test_prune_columns_struct_full(table_schema_nested: Schema) -> None:
    actual = prune_columns(table_schema_nested, {16}, True)
    assert actual == Schema(
        NestedField(
            field_id=15,
            name="person",
            field_type=StructType(NestedField(field_id=16, name="name", field_type=StringType(), required=False)),
            required=False,
        ),
        schema_id=1,
        identifier_field_ids=[],
    )


def test_prune_columns_empty_struct() -> None:
    schema_empty_struct = Schema(
        NestedField(
            field_id=15,
            name="person",
            field_type=StructType(),
            required=False,
        )
    )
    assert prune_columns(schema_empty_struct, {15}, False) == Schema(
        NestedField(field_id=15, name="person", field_type=StructType(), required=False), schema_id=0, identifier_field_ids=[]
    )


def test_prune_columns_empty_struct_full() -> None:
    schema_empty_struct = Schema(
        NestedField(
            field_id=15,
            name="person",
            field_type=StructType(),
            required=False,
        )
    )
    assert prune_columns(schema_empty_struct, {15}, True) == Schema(
        NestedField(field_id=15, name="person", field_type=StructType(), required=False), schema_id=0, identifier_field_ids=[]
    )


def test_prune_columns_struct_in_map() -> None:
    table_schema_nested = Schema(
        NestedField(
            field_id=6,
            name="id_to_person",
            field_type=MapType(
                key_id=7,
                key_type=IntegerType(),
                value_id=8,
                value_type=StructType(
                    NestedField(field_id=10, name="name", field_type=StringType(), required=False),
                    NestedField(field_id=11, name="age", field_type=IntegerType(), required=True),
                ),
                value_required=True,
            ),
            required=True,
        ),
        schema_id=1,
        identifier_field_ids=[],
    )
    assert prune_columns(table_schema_nested, {11}, False) == Schema(
        NestedField(
            field_id=6,
            name="id_to_person",
            field_type=MapType(
                type="map",
                key_id=7,
                key_type=IntegerType(),
                value_id=8,
                value_type=StructType(NestedField(field_id=11, name="age", field_type=IntegerType(), required=True)),
                value_required=True,
            ),
            required=True,
        ),
        schema_id=1,
        identifier_field_ids=[],
    )


def test_prune_columns_struct_in_map_full() -> None:
    table_schema_nested = Schema(
        NestedField(
            field_id=6,
            name="id_to_person",
            field_type=MapType(
                key_id=7,
                key_type=IntegerType(),
                value_id=8,
                value_type=StructType(
                    NestedField(field_id=10, name="name", field_type=StringType(), required=False),
                    NestedField(field_id=11, name="age", field_type=IntegerType(), required=True),
                ),
                value_required=True,
            ),
            required=True,
        ),
        schema_id=1,
        identifier_field_ids=[],
    )
    assert prune_columns(table_schema_nested, {11}, True) == Schema(
        NestedField(
            field_id=6,
            name="id_to_person",
            field_type=MapType(
                type="map",
                key_id=7,
                key_type=IntegerType(),
                value_id=8,
                value_type=StructType(NestedField(field_id=11, name="age", field_type=IntegerType(), required=True)),
                value_required=True,
            ),
            required=True,
        ),
        schema_id=1,
        identifier_field_ids=[],
    )


def test_prune_columns_select_original_schema(table_schema_nested: Schema) -> None:
    ids = set(range(table_schema_nested.highest_field_id))
    assert prune_columns(table_schema_nested, ids, True) == table_schema_nested


def test_schema_select(table_schema_nested: Schema) -> None:
    assert table_schema_nested.select("bar", "baz") == Schema(
        NestedField(field_id=2, name="bar", field_type=IntegerType(), required=True),
        NestedField(field_id=3, name="baz", field_type=BooleanType(), required=False),
        schema_id=1,
        identifier_field_ids=[2],
    )


def test_schema_select_case_insensitive(table_schema_nested: Schema) -> None:
    assert table_schema_nested.select("BAZ", case_sensitive=False) == Schema(
        NestedField(field_id=3, name="baz", field_type=BooleanType(), required=False), schema_id=1, identifier_field_ids=[]
    )


def test_schema_select_cant_be_found(table_schema_nested: Schema) -> None:
    with pytest.raises(ValueError) as exc_info:
        table_schema_nested.select("BAZ", case_sensitive=True)
    assert "Could not find column: 'BAZ'" in str(exc_info.value)


def test_schema_case_insensitive_lookup_of_case_variant_names_raises() -> None:
    schema = Schema(
        NestedField(field_id=1, name="ID", field_type=LongType(), required=False),
        NestedField(field_id=2, name="id", field_type=LongType(), required=False),
    )
    assert schema.find_field("ID").field_id == 1
    assert schema.find_field("id").field_id == 2
    for name in ("ID", "Id", "id"):
        with pytest.raises(ValueError, match="Cannot build lower case index: ID and id collide"):
            schema.find_field(name, case_sensitive=False)
        with pytest.raises(ValueError, match="Cannot build lower case index: ID and id collide"):
            schema.select(name, case_sensitive=False)


def test_schema_case_insensitive_lookup_of_nested_case_variant_names_raises() -> None:
    schema = Schema(
        NestedField(
            field_id=1,
            name="profile",
            field_type=StructType(
                NestedField(field_id=2, name="CODE", field_type=LongType(), required=False),
                NestedField(field_id=3, name="code", field_type=LongType(), required=False),
            ),
            required=False,
        ),
    )
    assert schema.find_field("profile.code").field_id == 3
    with pytest.raises(ValueError, match=r"Cannot build lower case index: profile.CODE and profile.code collide"):
        schema.find_field("profile.code", case_sensitive=False)


def test_schema_case_insensitive_lookup_of_list_element_struct_field() -> None:
    """The short name of a list element struct field maps to the same field ID, which is not a collision."""
    schema = Schema(
        NestedField(
            field_id=1,
            name="items",
            field_type=ListType(
                element_id=2,
                element_type=StructType(NestedField(field_id=3, name="value", field_type=LongType(), required=False)),
                element_required=False,
            ),
            required=False,
        ),
    )
    assert schema.find_field("ITEMS.VALUE", case_sensitive=False).field_id == 3
    assert schema.find_field("items.element.value", case_sensitive=False).field_id == 3


def test_schema_case_insensitive_lookup_rejects_collision_for_any_name() -> None:
    schema = Schema(
        NestedField(1, "ID", LongType()),
        NestedField(2, "id", LongType()),
        NestedField(3, "safe", LongType()),
    )
    # As in Java, the lower-case index cannot be built, so unambiguous and missing names fail too
    for name in ("safe", "missing"):
        with pytest.raises(ValueError, match="Cannot build lower case index: ID and id collide"):
            schema.find_field(name, case_sensitive=False)
        with pytest.raises(ValueError, match="Cannot build lower case index: ID and id collide"):
            schema.select(name, case_sensitive=False)


def test_metadata_column_projection_propagates_case_collision() -> None:
    schema = Schema(NestedField(1, "ID", LongType()), NestedField(2, "id", LongType()))
    with pytest.raises(ValueError, match="Cannot build lower case index: ID and id collide"):
        project_schema(schema, ("_row_id",), case_sensitive=False, format_version=3)


def test_identifier_field_lookup_propagates_case_collision(table_v2: Table) -> None:
    schema = Schema(NestedField(1, "ID", LongType(), required=True), NestedField(2, "id", LongType(), required=True))
    update = UpdateSchema(transaction=Transaction(table_v2), schema=schema, case_sensitive=False)
    update.set_identifier_fields("ID")
    with pytest.raises(ValueError, match="Cannot build lower case index: ID and id collide"):
        update._apply()


def test_update_a_column_added_in_the_same_update(table_v2: Table) -> None:
    schema = Schema(NestedField(1, "id", LongType(), required=False))
    update = UpdateSchema(transaction=Transaction(table_v2), schema=schema)
    update.add_column("data", StringType())
    update.set_default_value("data", "unknown")
    update.update_column("data", doc="the data")

    field = update._apply().find_field("data")
    assert field.write_default == "unknown"
    assert field.initial_default is None
    assert field.doc == "the data"


def test_update_the_type_of_a_column_added_in_the_same_update(table_v2: Table) -> None:
    schema = Schema(NestedField(1, "id", LongType(), required=False))
    update = UpdateSchema(transaction=Transaction(table_v2), schema=schema)
    update.add_column("count", IntegerType(), default_value=1)
    update.update_column("count", field_type=LongType())

    field = update._apply().find_field("count")
    assert field.field_type == LongType()
    assert field.initial_default == 1
    assert field.write_default == 1


def test_make_a_column_added_in_the_same_update_required(table_v2: Table) -> None:
    schema = Schema(NestedField(1, "id", LongType(), required=False))
    update = UpdateSchema(transaction=Transaction(table_v2), schema=schema)
    update.add_column("data", StringType(), default_value="unknown")
    update.update_column("data", required=True)

    field = update._apply().find_field("data")
    assert field.required
    assert field.initial_default == "unknown"


def test_make_a_column_added_without_a_default_required(table_v2: Table) -> None:
    schema = Schema(NestedField(1, "id", LongType(), required=False))
    update = UpdateSchema(transaction=Transaction(table_v2), schema=schema)
    update.add_column("data", StringType())

    with pytest.raises(ValueError, match="Cannot change column nullability: data: optional -> required"):
        update.update_column("data", required=True)


def test_make_an_existing_column_with_a_default_required(table_v2: Table) -> None:
    schema = Schema(NestedField(1, "x", IntegerType(), required=False, initial_default=7))
    update = UpdateSchema(transaction=Transaction(table_v2), schema=schema)

    # Only a column added in this update can rely on its initial default, an existing one is still
    # optional -> required, as in Java's SchemaUpdate.requireColumn
    with pytest.raises(ValueError, match="Cannot change column nullability: x: optional -> required"):
        update.update_column("x", required=True)


def test_update_the_type_of_a_column_twice_in_the_same_update(table_v2: Table) -> None:
    schema = Schema(NestedField(1, "amount", DecimalType(9, 2), required=False))
    update = UpdateSchema(transaction=Transaction(table_v2), schema=schema)
    update.update_column("amount", field_type=DecimalType(12, 2))

    # The second change is checked against the pending decimal(12, 2), not against the decimal(9, 2) in
    # the schema, so decimal(10, 2) is a narrowing and is rejected, as in Java's SchemaUpdate.updateColumn
    with pytest.raises(ValidationError, match=r"Cannot change column type: amount: decimal\(12, 2\) -> decimal\(10, 2\)"):
        update.update_column("amount", field_type=DecimalType(10, 2))


def test_update_a_column_added_over_a_deleted_one(table_v2: Table) -> None:
    schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "data", StringType(), required=False),
    )
    update = UpdateSchema(transaction=Transaction(table_v2), schema=schema)
    update.delete_column("data")
    update.add_column("data", StringType())

    # As in Java, the name still resolves to the deleted column first
    with pytest.raises(ValueError, match="Cannot update a column that will be deleted: data"):
        update.set_default_value("data", "unknown")


def test_update_a_column_that_does_not_exist(table_v2: Table) -> None:
    schema = Schema(NestedField(1, "id", LongType(), required=False))
    update = UpdateSchema(transaction=Transaction(table_v2), schema=schema)

    with pytest.raises(ValueError, match="Could not find field with name missing"):
        update.set_default_value("missing", "unknown")


def test_update_a_column_added_in_the_same_update_case_insensitive(table_v2: Table) -> None:
    schema = Schema(NestedField(1, "id", LongType(), required=False))
    update = UpdateSchema(transaction=Transaction(table_v2), schema=schema, case_sensitive=False)
    update.add_column("Data", StringType())
    update.set_default_value("DATA", "unknown")

    assert update._apply().find_field("Data").write_default == "unknown"


def can_promote_decimal(file_type: DecimalType, read_type: DecimalType) -> bool:
    return file_type.precision <= read_type.precision and file_type.scale == read_type.scale


def should_promote(file_type: IcebergType, read_type: IcebergType) -> bool:
    if isinstance(file_type, IntegerType) and isinstance(read_type, LongType):
        return True
    if isinstance(file_type, FloatType) and isinstance(read_type, DoubleType):
        return True
    if isinstance(file_type, DecimalType) and isinstance(read_type, DecimalType):
        return can_promote_decimal(file_type, read_type)
    return bool(isinstance(file_type, FixedType) and isinstance(read_type, UUIDType) and len(file_type) == 16)


def test_identifier_fields_fails(table_schema_nested_with_struct_key_map: Schema) -> None:
    with pytest.raises(ValueError) as exc_info:
        Schema(*table_schema_nested_with_struct_key_map.fields, schema_id=1, identifier_field_ids=[999])
    assert "Could not find field with id: 999" in str(exc_info.value)

    with pytest.raises(ValueError) as exc_info:
        Schema(*table_schema_nested_with_struct_key_map.fields, schema_id=1, identifier_field_ids=[11])
    assert "Identifier field 11 invalid: not a primitive type field" in str(exc_info.value)

    with pytest.raises(ValueError) as exc_info:
        Schema(*table_schema_nested_with_struct_key_map.fields, schema_id=1, identifier_field_ids=[3])
    assert "Identifier field 3 invalid: not a required field" in str(exc_info.value)

    with pytest.raises(ValueError) as exc_info:
        Schema(*table_schema_nested_with_struct_key_map.fields, schema_id=1, identifier_field_ids=[28])
    assert "Identifier field 28 invalid: must not be float or double field" in str(exc_info.value)

    with pytest.raises(ValueError) as exc_info:
        Schema(*table_schema_nested_with_struct_key_map.fields, schema_id=1, identifier_field_ids=[29])
    assert "Identifier field 29 invalid: must not be float or double field" in str(exc_info.value)

    with pytest.raises(ValueError) as exc_info:
        Schema(*table_schema_nested_with_struct_key_map.fields, schema_id=1, identifier_field_ids=[23])
    assert (
        f"Cannot add field zip as an identifier field: must not be nested in "
        f"{table_schema_nested_with_struct_key_map.find_field('location')}" in str(exc_info.value)
    )

    with pytest.raises(ValueError) as exc_info:
        Schema(*table_schema_nested_with_struct_key_map.fields, schema_id=1, identifier_field_ids=[26])
    assert (
        f"Cannot add field x as an identifier field: must not be nested in "
        f"{table_schema_nested_with_struct_key_map.find_field('points')}" in str(exc_info.value)
    )

    with pytest.raises(ValueError) as exc_info:
        Schema(*table_schema_nested_with_struct_key_map.fields, schema_id=1, identifier_field_ids=[17])
    assert (
        f"Cannot add field age as an identifier field: must not be nested in an optional field "
        f"{table_schema_nested_with_struct_key_map.find_field('person')}" in str(exc_info.value)
    )


@pytest.mark.parametrize(
    "file_type",
    TEST_PRIMITIVE_TYPES,
)
@pytest.mark.parametrize(
    "read_type",
    TEST_PRIMITIVE_TYPES,
)
def test_promotion(file_type: IcebergType, read_type: IcebergType) -> None:
    if file_type == read_type:
        return
    if should_promote(file_type, read_type):
        assert promote(file_type, read_type) == read_type
    else:
        with pytest.raises(ResolveError):
            promote(file_type, read_type)


def test_decimal_promotion() -> None:
    # Widening precision while keeping the scale fixed is allowed.
    assert promote(DecimalType(9, 2), DecimalType(18, 2)) == DecimalType(18, 2)
    # Equal precision and scale resolves to the read type.
    assert promote(DecimalType(9, 2), DecimalType(9, 2)) == DecimalType(9, 2)
    # Changing the scale is never allowed, even when the precision widens.
    with pytest.raises(ResolveError):
        promote(DecimalType(9, 2), DecimalType(18, 4))
    # Reducing the precision is not allowed.
    with pytest.raises(ResolveError):
        promote(DecimalType(18, 2), DecimalType(9, 2))


def test_unknown_type_promotion_to_primitive() -> None:
    """Test that UnknownType can be promoted to primitive types (V3+ behavior)"""
    unknown_type = UnknownType()

    assert promote(unknown_type, StringType()) == StringType()
    assert promote(unknown_type, IntegerType()) == IntegerType()
    assert promote(unknown_type, BooleanType()) == BooleanType()
    assert promote(unknown_type, FloatType()) == FloatType()


def test_unknown_type_promotion_to_non_primitive_raises_resolve_error() -> None:
    """Test that UnknownType cannot be promoted to non-primitive types and raises ResolveError"""
    unknown_type = UnknownType()

    with pytest.raises(ResolveError) as exc_info:
        promote(unknown_type, ListType(element_id=1, element_type=StringType(), element_required=False))

    assert "Cannot promote unknown to list<string>" in str(exc_info.value)

    with pytest.raises(ResolveError) as exc_info:
        promote(unknown_type, MapType(key_id=1, key_type=StringType(), value_id=2, value_type=StringType(), value_required=False))

    assert "Cannot promote unknown to map<string, string>" in str(exc_info.value)

    with pytest.raises(ResolveError) as exc_info:
        promote(unknown_type, StructType(NestedField(field_id=1, name="field", field_type=StringType(), required=False)))

    assert "Cannot promote unknown to struct<1: field: optional string>" in str(exc_info.value)


@pytest.fixture
def primitive_fields() -> list[NestedField]:
    return [
        NestedField(field_id=1, name=str(primitive_type), field_type=primitive_type, required=False)
        for primitive_type in TEST_PRIMITIVE_TYPES
    ]


def test_add_top_level_primitives(primitive_fields: list[NestedField], table_v2: Table) -> None:
    for primitive_field in primitive_fields:
        new_schema = Schema(primitive_field)
        applied = UpdateSchema(transaction=Transaction(table_v2), schema=Schema()).union_by_name(new_schema)._apply()
        assert applied == new_schema


def test_add_top_level_list_of_primitives(primitive_fields: NestedField, table_v2: Table) -> None:
    for primitive_type in TEST_PRIMITIVE_TYPES:
        new_schema = Schema(
            NestedField(
                field_id=1,
                name="aList",
                field_type=ListType(element_id=2, element_type=primitive_type, element_required=False),
                required=False,
            )
        )
        applied = UpdateSchema(transaction=Transaction(table_v2), schema=Schema()).union_by_name(new_schema)._apply()
        assert applied.as_struct() == new_schema.as_struct()


def test_add_top_level_map_of_primitives(primitive_fields: NestedField, table_v2: Table) -> None:
    for primitive_type in TEST_PRIMITIVE_TYPES:
        new_schema = Schema(
            NestedField(
                field_id=1,
                name="aMap",
                field_type=MapType(
                    key_id=2, key_type=primitive_type, value_id=3, value_type=primitive_type, value_required=False
                ),
                required=False,
            )
        )
        applied = UpdateSchema(transaction=Transaction(table_v2), schema=Schema()).union_by_name(new_schema)._apply()
        assert applied.as_struct() == new_schema.as_struct()


def test_union_by_name_updates_write_default(table_v3: Table) -> None:
    current = Schema(NestedField(1, "aCol", IntegerType(), required=True, initial_default=34, write_default=34))
    new_schema = Schema(NestedField(1, "aCol", IntegerType(), required=True, initial_default=99, write_default=35))

    applied = UpdateSchema(transaction=Transaction(table_v3), schema=current).union_by_name(new_schema)._apply()

    assert applied.find_field("aCol").write_default == 35
    assert applied.find_field("aCol").initial_default == 34


@pytest.mark.parametrize("field_type", [TimestampNanoType(), TimestamptzNanoType()])
@pytest.mark.parametrize("current_default, new_default", [(0, 2), (2, 1700000000000000000)])
def test_union_by_name_updates_nano_timestamp_write_default(
    table_v3: Table, field_type: PrimitiveType, current_default: int, new_default: int
) -> None:
    current = Schema(
        NestedField(1, "aCol", field_type, required=True, initial_default=current_default, write_default=current_default)
    )
    new_schema = Schema(
        NestedField(1, "aCol", field_type, required=True, initial_default=current_default, write_default=new_default)
    )

    applied = UpdateSchema(transaction=Transaction(table_v3), schema=current).union_by_name(new_schema)._apply()

    assert applied.find_field("aCol").write_default == new_default
    assert applied.find_field("aCol").initial_default == current_default


def test_add_top_struct_of_primitives(primitive_fields: NestedField, table_v2: Table) -> None:
    for primitive_type in TEST_PRIMITIVE_TYPES:
        new_schema = Schema(
            NestedField(
                field_id=1,
                name="aStruct",
                field_type=StructType(NestedField(field_id=2, name="primitive", field_type=primitive_type, required=False)),
                required=False,
            )
        )
        applied = UpdateSchema(transaction=Transaction(table_v2), schema=Schema()).union_by_name(new_schema)._apply()
        assert applied.as_struct() == new_schema.as_struct()


def test_add_nested_primitive(primitive_fields: NestedField, table_v2: Table) -> None:
    for primitive_type in TEST_PRIMITIVE_TYPES:
        current_schema = Schema(NestedField(field_id=1, name="aStruct", field_type=StructType(), required=False))
        new_schema = Schema(
            NestedField(
                field_id=1,
                name="aStruct",
                field_type=StructType(NestedField(field_id=2, name="primitive", field_type=primitive_type, required=False)),
                required=False,
            )
        )
        applied = UpdateSchema(transaction=Transaction(table_v2), schema=current_schema).union_by_name(new_schema)._apply()
        assert applied.as_struct() == new_schema.as_struct()


def _primitive_fields(types: list[PrimitiveType], start_id: int = 0) -> list[NestedField]:
    fields = []
    for iceberg_type in types:
        fields.append(NestedField(field_id=start_id, name=str(iceberg_type), field_type=iceberg_type, required=False))
        start_id = start_id + 1

    return fields


def test_add_nested_primitives(primitive_fields: NestedField, table_v2: Table) -> None:
    current_schema = Schema(NestedField(field_id=1, name="aStruct", field_type=StructType(), required=False))
    new_schema = Schema(
        NestedField(
            field_id=1, name="aStruct", field_type=StructType(*_primitive_fields(TEST_PRIMITIVE_TYPES, 2)), required=False
        )
    )
    applied = UpdateSchema(transaction=Transaction(table_v2), schema=current_schema).union_by_name(new_schema)._apply()
    assert applied.as_struct() == new_schema.as_struct()


@pytest.mark.parametrize("allow_incompatible_changes", [False, True])
def test_union_adds_required_columns_as_optional(table_v2: Table, allow_incompatible_changes: bool) -> None:
    current_schema = Schema(
        NestedField(1, "id", LongType(), required=True),
        NestedField(2, "address", StructType(NestedField(3, "street", StringType(), required=True)), required=True),
    )
    new_schema = Schema(
        NestedField(1, "id", LongType(), required=True),
        NestedField(
            2,
            "address",
            StructType(
                NestedField(3, "street", StringType(), required=True),
                NestedField(4, "city", StringType(), required=True),
            ),
            required=True,
        ),
        NestedField(5, "name", StringType(), required=True),
    )

    applied = (
        UpdateSchema(
            transaction=Transaction(table_v2), allow_incompatible_changes=allow_incompatible_changes, schema=current_schema
        )
        .union_by_name(new_schema)
        ._apply()
    )

    # The new columns become optional, the existing ones stay required
    assert applied.find_field("address.city").optional
    assert applied.find_field("name").optional
    assert applied.find_field("id").required
    assert applied.find_field("address").required
    assert applied.find_field("address.street").required


@pytest.mark.parametrize("required", [False, True])
@pytest.mark.parametrize(
    "field_type, initial_default, write_default",
    [
        (LongType(), 34, 35),
        (LongType(), None, 35),
        (LongType(), 34, None),
        (TimestampNanoType(), 1, 2),
    ],
)
def test_union_keeps_defaults_of_new_columns(
    table_v3: Table, required: bool, field_type: PrimitiveType, initial_default: int | None, write_default: int | None
) -> None:
    current_schema = Schema(
        NestedField(1, "address", StructType(NestedField(2, "street", StringType(), required=False)), required=False),
    )

    def new_field(field_id: int) -> NestedField:
        return NestedField(
            field_id, "added", field_type, required=required, initial_default=initial_default, write_default=write_default
        )

    new_schema = Schema(
        NestedField(1, "address", StructType(new_field(2)), required=False),
        new_field(3),
    )

    applied = UpdateSchema(transaction=Transaction(table_v3), schema=current_schema).union_by_name(new_schema)._apply()

    for name in ("added", "address.added"):
        field = applied.find_field(name)
        assert field.optional
        assert field.initial_default == initial_default
        assert field.write_default == write_default


def test_add_nested_lists(primitive_fields: NestedField, table_v2: Table) -> None:
    new_schema = Schema(
        NestedField(
            field_id=1,
            name="aList",
            type=ListType(
                element_id=2,
                element_type=ListType(
                    element_id=3,
                    element_type=ListType(
                        element_id=4,
                        element_type=ListType(
                            element_id=5,
                            element_type=ListType(
                                element_id=6,
                                element_type=ListType(
                                    element_id=7,
                                    element_type=ListType(
                                        element_id=8,
                                        element_type=ListType(element_id=9, element_type=DecimalType(precision=20, scale=11)),
                                        element_required=False,
                                    ),
                                    element_required=False,
                                ),
                                element_required=False,
                            ),
                            element_required=False,
                        ),
                        element_required=False,
                    ),
                    element_required=False,
                ),
                element_required=False,
            ),
            required=False,
        )
    )
    applied = UpdateSchema(transaction=Transaction(table_v2), schema=Schema()).union_by_name(new_schema)._apply()
    assert applied.as_struct() == new_schema.as_struct()


def test_add_nested_struct(primitive_fields: NestedField, table_v2: Table) -> None:
    new_schema = Schema(
        NestedField(
            field_id=1,
            name="struct1",
            type=StructType(
                NestedField(
                    field_id=2,
                    name="struct2",
                    type=StructType(
                        NestedField(
                            field_id=3,
                            name="struct3",
                            type=StructType(
                                NestedField(
                                    field_id=4,
                                    name="struct4",
                                    type=StructType(
                                        NestedField(
                                            field_id=5,
                                            name="struct5",
                                            type=StructType(
                                                NestedField(
                                                    field_id=6,
                                                    name="struct6",
                                                    type=StructType(
                                                        NestedField(field_id=7, name="aString", field_type=StringType())
                                                    ),
                                                    required=False,
                                                )
                                            ),
                                            required=False,
                                        )
                                    ),
                                    required=False,
                                )
                            ),
                            required=False,
                        )
                    ),
                    required=False,
                )
            ),
            required=False,
        )
    )
    applied = UpdateSchema(transaction=Transaction(table_v2), schema=Schema()).union_by_name(new_schema)._apply()
    assert applied.as_struct() == new_schema.as_struct()


def test_add_nested_maps(primitive_fields: NestedField, table_v2: Table) -> None:
    new_schema = Schema(
        NestedField(
            field_id=1,
            name="struct",
            field_type=MapType(
                key_id=2,
                value_id=3,
                key_type=StringType(),
                value_type=MapType(
                    key_id=4,
                    value_id=5,
                    key_type=StringType(),
                    value_type=MapType(
                        key_id=6,
                        value_id=7,
                        key_type=StringType(),
                        value_type=MapType(
                            key_id=8,
                            value_id=9,
                            key_type=StringType(),
                            value_type=MapType(
                                key_id=10,
                                value_id=11,
                                key_type=StringType(),
                                value_type=MapType(key_id=12, value_id=13, key_type=StringType(), value_type=StringType()),
                                value_required=False,
                            ),
                            value_required=False,
                        ),
                        value_required=False,
                    ),
                    value_required=False,
                ),
                value_required=False,
            ),
            required=False,
        )
    )
    applied = UpdateSchema(transaction=Transaction(table_v2), schema=Schema()).union_by_name(new_schema)._apply()
    assert applied.as_struct() == new_schema.as_struct()


def test_detect_invalid_top_level_list(table_v2: Table) -> None:
    current_schema = Schema(
        NestedField(
            field_id=1,
            name="aList",
            field_type=ListType(element_id=2, element_type=StringType(), element_required=False),
            required=False,
        )
    )
    new_schema = Schema(
        NestedField(
            field_id=1,
            name="aList",
            field_type=ListType(element_id=2, element_type=DoubleType(), element_required=False),
            required=False,
        )
    )

    with pytest.raises(ValidationError, match=r"Cannot change column type: aList.element: string -> double"):
        _ = UpdateSchema(transaction=Transaction(table_v2), schema=current_schema).union_by_name(new_schema)._apply()


def test_detect_invalid_top_level_maps(table_v2: Table) -> None:
    current_schema = Schema(
        NestedField(
            field_id=1,
            name="aMap",
            field_type=MapType(key_id=2, value_id=3, key_type=StringType(), value_type=StringType(), value_required=False),
            required=False,
        )
    )
    new_schema = Schema(
        NestedField(
            field_id=1,
            name="aMap",
            field_type=MapType(key_id=2, value_id=3, key_type=UUIDType(), value_type=StringType(), value_required=False),
            required=False,
        )
    )

    with pytest.raises(ValidationError, match=r"Cannot change column type: aMap.key: string -> uuid"):
        _ = UpdateSchema(transaction=Transaction(table_v2), schema=current_schema).union_by_name(new_schema)._apply()


def test_allow_double_to_float(table_v2: Table) -> None:
    current_schema = Schema(NestedField(field_id=1, name="aCol", field_type=DoubleType(), required=False))
    new_schema = Schema(NestedField(field_id=1, name="aCol", field_type=FloatType(), required=False))

    applied = UpdateSchema(transaction=Transaction(table_v2), schema=current_schema).union_by_name(new_schema)._apply()

    assert applied.as_struct() == current_schema.as_struct()
    assert len(applied.fields) == 1
    assert isinstance(applied.fields[0].field_type, DoubleType)


def test_promote_float_to_double(table_v2: Table) -> None:
    current_schema = Schema(NestedField(field_id=1, name="aCol", field_type=FloatType(), required=False))
    new_schema = Schema(NestedField(field_id=1, name="aCol", field_type=DoubleType(), required=False))

    applied = UpdateSchema(transaction=Transaction(table_v2), schema=current_schema).union_by_name(new_schema)._apply()

    assert applied.as_struct() == new_schema.as_struct()
    assert len(applied.fields) == 1
    assert isinstance(applied.fields[0].field_type, DoubleType)


def test_allow_long_to_int(table_v2: Table) -> None:
    current_schema = Schema(NestedField(field_id=1, name="aCol", field_type=LongType(), required=False))
    new_schema = Schema(NestedField(field_id=1, name="aCol", field_type=IntegerType(), required=False))

    applied = UpdateSchema(transaction=Transaction(table_v2), schema=current_schema).union_by_name(new_schema)._apply()

    assert applied.as_struct() == current_schema.as_struct()
    assert len(applied.fields) == 1
    assert isinstance(applied.fields[0].field_type, LongType)


def test_promote_int_to_long(table_v2: Table) -> None:
    current_schema = Schema(NestedField(field_id=1, name="aCol", field_type=IntegerType(), required=False))
    new_schema = Schema(NestedField(field_id=1, name="aCol", field_type=LongType(), required=False))

    applied = UpdateSchema(transaction=Transaction(table_v2), schema=current_schema).union_by_name(new_schema)._apply()

    assert applied.as_struct() == new_schema.as_struct()
    assert len(applied.fields) == 1
    assert isinstance(applied.fields[0].field_type, LongType)


def test_detect_invalid_promotion_string_to_float(table_v2: Table) -> None:
    current_schema = Schema(NestedField(field_id=1, name="aCol", field_type=StringType(), required=False))
    new_schema = Schema(NestedField(field_id=1, name="aCol", field_type=FloatType(), required=False))

    with pytest.raises(ValidationError, match="Cannot change column type: aCol: string -> float"):
        _ = UpdateSchema(transaction=Transaction(table_v2), schema=current_schema).union_by_name(new_schema)._apply()


def test_update_column_allows_fixed_to_uuid(table_v2: Table) -> None:
    # Not a valid promotion in the spec, but allowed on purpose, see promote()
    current_schema = Schema(NestedField(field_id=1, name="aCol", field_type=FixedType(16), required=False))
    update = UpdateSchema(transaction=Transaction(table_v2), schema=current_schema).update_column("aCol", UUIDType())
    assert update._apply().find_field("aCol").field_type == UUIDType()

    current_schema = Schema(NestedField(field_id=1, name="aCol", field_type=FixedType(15), required=False))
    with pytest.raises(ValidationError, match=r"^Cannot change column type: aCol: fixed\[15\] -> uuid$"):
        UpdateSchema(transaction=Transaction(table_v2), schema=current_schema).update_column("aCol", UUIDType())


def test_update_column_rejects_string_binary_change(table_v2: Table) -> None:
    for current_type, new_type in [(StringType(), BinaryType()), (BinaryType(), StringType())]:
        current_schema = Schema(NestedField(field_id=1, name="aCol", field_type=current_type, required=False))
        new_schema = Schema(NestedField(field_id=1, name="aCol", field_type=new_type, required=False))
        message = f"^Cannot change column type: aCol: {current_type} -> {new_type}$"
        with pytest.raises(ValidationError, match=message):
            UpdateSchema(transaction=Transaction(table_v2), schema=current_schema).update_column("aCol", new_type)
        with pytest.raises(ValidationError, match=message):
            UpdateSchema(transaction=Transaction(table_v2), schema=current_schema).union_by_name(new_schema)


@pytest.mark.parametrize(
    "current_type, new_type, current_default, new_default",
    [
        (StringType(), BinaryType(), "2024", b"2024"),
        (StringType(), BinaryType(), "abc", b"abc"),
        (StringType(), BinaryType(), "\u00e9", b"\xc3\xa9"),
        (BinaryType(), StringType(), b"hi", "hi"),
    ],
)
def test_update_column_keeps_default_value_between_string_and_binary(
    table_v3: Table, current_type: IcebergType, new_type: IcebergType, current_default: Any, new_default: Any
) -> None:
    current_schema = Schema(
        NestedField(
            field_id=1,
            name="aCol",
            field_type=current_type,
            required=False,
            initial_default=current_default,
            write_default=current_default,
        )
    )

    applied = (
        UpdateSchema(transaction=Transaction(table_v3), schema=current_schema, allow_incompatible_changes=True)
        .update_column("aCol", new_type)
        ._apply()
    )

    field = applied.find_field("aCol")
    assert field.field_type == new_type
    assert field.initial_default == new_default
    assert field.write_default == new_default


@pytest.mark.parametrize(
    "pending_update",
    [
        lambda update: update.rename_column("aCol", "bCol"),
        lambda update: update.update_column("aCol", doc="a doc"),
        lambda update: update.make_column_optional("aCol"),
    ],
    ids=["rename", "doc", "optional"],
)
def test_update_column_keeps_default_value_after_pending_update(
    table_v3: Table, pending_update: Callable[[UpdateSchema], UpdateSchema]
) -> None:
    current_schema = Schema(
        NestedField(field_id=1, name="aCol", field_type=StringType(), required=True, initial_default="ab", write_default="ab")
    )

    update = UpdateSchema(transaction=Transaction(table_v3), schema=current_schema, allow_incompatible_changes=True)
    applied = pending_update(update).update_column("aCol", BinaryType())._apply()

    field = applied.find_field(1)
    assert field.field_type == BinaryType()
    assert field.initial_default == b"ab"
    assert field.write_default == b"ab"


def test_update_column_rejects_binary_default_that_is_not_utf8(table_v3: Table) -> None:
    current_schema = Schema(
        NestedField(
            field_id=1, name="aCol", field_type=BinaryType(), required=False, initial_default=b"\xff", write_default=b"\xff"
        )
    )

    with pytest.raises(ValueError, match="is not valid UTF-8"):
        UpdateSchema(transaction=Transaction(table_v3), schema=current_schema, allow_incompatible_changes=True).update_column(
            "aCol", StringType()
        )


# decimal(P,S) Fixed-point decimal; precision P, scale S -> Scale is fixed [1],
# precision must be 38 or less
def test_type_promote_decimal_to_fixed_scale_with_wider_precision(table_v2: Table) -> None:
    current_schema = Schema(NestedField(field_id=1, name="aCol", field_type=DecimalType(precision=20, scale=1), required=False))
    new_schema = Schema(NestedField(field_id=1, name="aCol", field_type=DecimalType(precision=22, scale=1), required=False))

    applied = UpdateSchema(transaction=Transaction(table_v2), schema=current_schema).union_by_name(new_schema)._apply()

    assert applied.as_struct() == new_schema.as_struct()
    assert len(applied.fields) == 1
    field = applied.fields[0]
    decimal_type = field.field_type
    assert isinstance(decimal_type, DecimalType)
    assert decimal_type.precision == 22
    assert decimal_type.scale == 1


def test_add_nested_structs(primitive_fields: NestedField, table_v2: Table) -> None:
    schema = Schema(
        NestedField(
            field_id=1,
            name="struct1",
            field_type=StructType(
                NestedField(
                    field_id=2,
                    name="struct2",
                    field_type=StructType(
                        NestedField(
                            field_id=3,
                            name="list",
                            field_type=ListType(
                                element_id=4,
                                element_type=StructType(
                                    NestedField(field_id=5, name="value", field_type=StringType(), required=False)
                                ),
                                element_required=False,
                            ),
                            required=False,
                        )
                    ),
                    required=False,
                )
            ),
            required=False,
        )
    )
    new_schema = Schema(
        NestedField(
            field_id=1,
            name="struct1",
            field_type=StructType(
                NestedField(
                    field_id=2,
                    name="struct2",
                    field_type=StructType(
                        NestedField(
                            field_id=3,
                            name="list",
                            field_type=ListType(
                                element_id=4,
                                element_type=StructType(
                                    NestedField(field_id=5, name="time", field_type=TimeType(), required=False)
                                ),
                                element_required=False,
                            ),
                            required=False,
                        )
                    ),
                    required=False,
                )
            ),
            required=False,
        )
    )
    applied = UpdateSchema(transaction=Transaction(table_v2), schema=schema).union_by_name(new_schema)._apply()

    expected = Schema(
        NestedField(
            field_id=1,
            name="struct1",
            field_type=StructType(
                NestedField(
                    field_id=2,
                    name="struct2",
                    field_type=StructType(
                        NestedField(
                            field_id=3,
                            name="list",
                            field_type=ListType(
                                element_id=4,
                                element_type=StructType(
                                    NestedField(field_id=5, name="value", field_type=StringType(), required=False),
                                    NestedField(field_id=6, name="time", field_type=TimeType(), required=False),
                                ),
                                element_required=False,
                            ),
                            required=False,
                        )
                    ),
                    required=False,
                )
            ),
            required=False,
        )
    )

    assert applied.as_struct() == expected.as_struct()


def test_replace_list_with_primitive(table_v2: Table) -> None:
    current_schema = Schema(NestedField(field_id=1, name="aCol", field_type=ListType(element_id=2, element_type=StringType())))
    new_schema = Schema(NestedField(field_id=1, name="aCol", field_type=StringType()))

    with pytest.raises(ValidationError, match="Cannot change column type: list<string> is not a primitive"):
        _ = UpdateSchema(transaction=Transaction(table_v2), schema=current_schema).union_by_name(new_schema)._apply()


def test_mirrored_schemas(table_v2: Table) -> None:
    current_schema = Schema(
        NestedField(9, "struct1", StructType(NestedField(8, "string1", StringType(), required=False)), required=False),
        NestedField(6, "list1", ListType(element_id=7, element_type=StringType(), element_required=False), required=False),
        NestedField(5, "string2", StringType(), required=False),
        NestedField(4, "string3", StringType(), required=False),
        NestedField(3, "string4", StringType(), required=False),
        NestedField(2, "string5", StringType(), required=False),
        NestedField(1, "string6", StringType(), required=False),
    )
    mirrored_schema = Schema(
        NestedField(1, "struct1", StructType(NestedField(2, "string1", StringType(), required=False))),
        NestedField(3, "list1", ListType(element_id=4, element_type=StringType(), element_required=False), required=False),
        NestedField(5, "string2", StringType(), required=False),
        NestedField(6, "string3", StringType(), required=False),
        NestedField(7, "string4", StringType(), required=False),
        NestedField(8, "string5", StringType(), required=False),
        NestedField(9, "string6", StringType(), required=False),
    )

    applied = UpdateSchema(transaction=Transaction(table_v2), schema=current_schema).union_by_name(mirrored_schema)._apply()

    assert applied.as_struct() == current_schema.as_struct()


def test_add_new_top_level_struct(table_v2: Table) -> None:
    current_schema = Schema(
        NestedField(
            1,
            "map1",
            MapType(
                key_id=2,
                value_id=3,
                key_type=StringType(),
                value_type=ListType(
                    element_id=4,
                    element_type=StructType(NestedField(field_id=5, name="string", field_type=StringType(), required=False)),
                ),
                value_required=False,
            ),
        )
    )
    observed_schema = Schema(
        NestedField(
            1,
            "map1",
            MapType(
                key_id=2,
                value_id=3,
                key_type=StringType(),
                value_type=ListType(
                    element_id=4,
                    element_type=StructType(NestedField(field_id=5, name="string", field_type=StringType(), required=False)),
                ),
                value_required=False,
            ),
        ),
        NestedField(
            field_id=6,
            name="struct1",
            field_type=StructType(
                NestedField(
                    field_id=7,
                    name="d1",
                    field_type=StructType(NestedField(field_id=8, name="d2", field_type=StringType(), required=False)),
                    required=False,
                )
            ),
            required=False,
        ),
    )

    applied = UpdateSchema(transaction=Transaction(table_v2), schema=current_schema).union_by_name(observed_schema)._apply()

    assert applied.as_struct() == observed_schema.as_struct()


def test_append_nested_struct(table_v2: Table) -> None:
    current_schema = Schema(
        NestedField(
            field_id=1,
            name="s1",
            field_type=StructType(
                NestedField(
                    field_id=2,
                    name="s2",
                    field_type=StructType(
                        NestedField(
                            field_id=3,
                            name="s3",
                            field_type=StructType(NestedField(field_id=4, name="s4", field_type=StringType(), required=False)),
                        )
                    ),
                    required=False,
                )
            ),
        )
    )
    observed_schema = Schema(
        NestedField(
            field_id=1,
            name="s1",
            field_type=StructType(
                NestedField(
                    field_id=2,
                    name="s2",
                    field_type=StructType(
                        NestedField(
                            field_id=3,
                            name="s3",
                            field_type=StructType(NestedField(field_id=4, name="s4", field_type=StringType(), required=False)),
                            required=False,
                        ),
                        NestedField(
                            field_id=5,
                            name="repeat",
                            field_type=StructType(
                                NestedField(
                                    field_id=6,
                                    name="s1",
                                    field_type=StructType(
                                        NestedField(
                                            field_id=7,
                                            name="s2",
                                            field_type=StructType(
                                                NestedField(
                                                    field_id=8,
                                                    name="s3",
                                                    field_type=StructType(
                                                        NestedField(field_id=9, name="s4", field_type=StringType())
                                                    ),
                                                    required=False,
                                                )
                                            ),
                                            required=False,
                                        )
                                    ),
                                    required=False,
                                )
                            ),
                            required=False,
                        ),
                        required=False,
                    ),
                    required=False,
                )
            ),
            required=False,
        )
    )

    applied = UpdateSchema(transaction=Transaction(table_v2), schema=current_schema).union_by_name(observed_schema)._apply()

    assert applied.as_struct() == observed_schema.as_struct()


def test_append_nested_lists(table_v2: Table) -> None:
    current_schema = Schema(
        NestedField(
            field_id=1,
            name="s1",
            field_type=StructType(
                NestedField(
                    field_id=2,
                    name="s2",
                    field_type=StructType(
                        NestedField(
                            field_id=3,
                            name="s3",
                            field_type=StructType(
                                NestedField(
                                    field_id=4,
                                    name="list1",
                                    field_type=ListType(element_id=5, element_type=StringType(), element_required=False),
                                    required=False,
                                )
                            ),
                            required=False,
                        )
                    ),
                    required=False,
                )
            ),
            required=False,
        )
    )

    observed_schema = Schema(
        NestedField(
            field_id=1,
            name="s1",
            field_type=StructType(
                NestedField(
                    field_id=2,
                    name="s2",
                    field_type=StructType(
                        NestedField(
                            field_id=3,
                            name="s3",
                            field_type=StructType(
                                NestedField(
                                    field_id=4,
                                    name="list2",
                                    field_type=ListType(element_id=5, element_type=StringType(), element_required=False),
                                    required=False,
                                )
                            ),
                            required=False,
                        )
                    ),
                    required=False,
                )
            ),
            required=False,
        )
    )
    union = UpdateSchema(transaction=Transaction(table_v2), schema=current_schema).union_by_name(observed_schema)._apply()

    expected = Schema(
        NestedField(
            field_id=1,
            name="s1",
            field_type=StructType(
                NestedField(
                    field_id=2,
                    name="s2",
                    field_type=StructType(
                        NestedField(
                            field_id=3,
                            name="s3",
                            field_type=StructType(
                                NestedField(
                                    field_id=4,
                                    name="list1",
                                    field_type=ListType(element_id=5, element_type=StringType(), element_required=False),
                                    required=False,
                                ),
                                NestedField(
                                    field_id=6,
                                    name="list2",
                                    field_type=ListType(element_id=7, element_type=StringType(), element_required=False),
                                    required=False,
                                ),
                            ),
                            required=False,
                        )
                    ),
                    required=False,
                )
            ),
            required=False,
        )
    )

    assert union.as_struct() == expected.as_struct()


def test_union_with_pa_schema(primitive_fields: NestedField, table_v2: Table) -> None:
    base_schema = Schema(NestedField(field_id=1, name="foo", field_type=StringType(), required=True))

    pa_schema = pa.schema(
        [
            pa.field("foo", pa.string(), nullable=False),
            pa.field("bar", pa.int32(), nullable=True),
            pa.field("baz", pa.bool_(), nullable=True),
        ]
    )

    new_schema = UpdateSchema(transaction=Transaction(table_v2), schema=base_schema).union_by_name(pa_schema)._apply()

    expected_schema = Schema(
        NestedField(field_id=1, name="foo", field_type=StringType(), required=True),
        NestedField(field_id=2, name="bar", field_type=IntegerType(), required=False),
        NestedField(field_id=3, name="baz", field_type=BooleanType(), required=False),
    )

    assert new_schema == expected_schema


def test_as_struct_returns_same_struct() -> None:
    schema = Schema(NestedField(field_id=1, name="foo", field_type=StringType(), required=True))

    assert schema.as_struct() == StructType(*schema.fields)
    assert schema.as_struct() is schema.as_struct()


def test_union_with_pa_schema_uses_table_format_version(table_v2: Table, table_v3: Table) -> None:
    pa_schema = pa.schema(
        [
            pa.field("ts", pa.timestamp("ns"), nullable=True),
            pa.field("tstz", pa.timestamp("ns", tz="UTC"), nullable=True),
            pa.field("note", pa.null(), nullable=True),
        ]
    )

    new_schema = UpdateSchema(transaction=Transaction(table_v3), schema=Schema()).union_by_name(pa_schema)._apply()

    assert new_schema == Schema(
        NestedField(field_id=1, name="ts", field_type=TimestampNanoType(), required=False),
        NestedField(field_id=2, name="tstz", field_type=TimestamptzNanoType(), required=False),
        NestedField(field_id=3, name="note", field_type=UnknownType(), required=False),
    )

    with pytest.raises(UnsupportedPyArrowTypeException, match=r"Column 'ts' has an unsupported type: timestamp\[ns\]"):
        UpdateSchema(transaction=Transaction(table_v2), schema=Schema()).union_by_name(pa_schema)

    with pytest.raises(UnsupportedPyArrowTypeException, match=r"Column 'ts' has an unsupported type: timestamp\[ns\]"):
        UpdateSchema(transaction=Transaction(table_v3), schema=Schema()).union_by_name(pa_schema, format_version=2)


def test_rename_struct_containing_identifier_field(table_v2: Table) -> None:
    schema = Schema(
        NestedField(
            field_id=1,
            name="user",
            field_type=StructType(NestedField(field_id=2, name="id", field_type=LongType(), required=True)),
            required=True,
        ),
        identifier_field_ids=[2],
    )

    applied = UpdateSchema(transaction=Transaction(table_v2), schema=schema).rename_column("user", "account")._apply()

    assert applied.identifier_field_ids == [2]
    assert applied.identifier_field_names() == {"account.id"}


def test_rename_identifier_field(table_v2: Table) -> None:
    schema = Schema(NestedField(field_id=1, name="foo", field_type=StringType(), required=True), identifier_field_ids=[1])

    applied = UpdateSchema(transaction=Transaction(table_v2), schema=schema).rename_column("foo", "bar")._apply()

    assert applied.identifier_field_ids == [1]
    assert applied.identifier_field_names() == {"bar"}


def test_rename_column_after_set_identifier_fields(table_v2: Table) -> None:
    user = NestedField(
        field_id=1,
        name="user",
        field_type=StructType(NestedField(field_id=2, name="id", field_type=LongType(), required=True)),
        required=True,
    )
    update = UpdateSchema(transaction=Transaction(table_v2), schema=Schema(user))
    update.set_identifier_fields("user.id")
    applied = update.rename_column("user", "account")._apply()

    assert applied.identifier_field_ids == [2]
    assert applied.identifier_field_names() == {"account.id"}


def test_delete_identifier_field(table_v2: Table) -> None:
    schema = Schema(NestedField(field_id=1, name="foo", field_type=StringType(), required=True), identifier_field_ids=[1])

    with pytest.raises(ValueError) as exc_info:
        UpdateSchema(transaction=Transaction(table_v2), schema=schema).delete_column("foo")._apply()

    assert "Cannot find identifier field foo. In case of deletion, update the identifier fields first." in str(exc_info)


def test_set_identifier_fields_after_reusing_renamed_column_name(table_v2: Table) -> None:
    schema = Schema(
        NestedField(field_id=1, name="a", field_type=LongType(), required=True),
        NestedField(field_id=2, name="b", field_type=LongType(), required=True),
    )

    applied = (
        UpdateSchema(transaction=Transaction(table_v2), schema=schema)
        .rename_column("b", "b_legacy")
        .rename_column("a", "b")
        .set_identifier_fields("b")
        ._apply()
    )

    assert applied.identifier_field_ids == [1]
    assert applied.identifier_field_names() == {"b"}


def test_set_identifier_fields_surfaces_pending_duplicate_column_name(table_v2: Table) -> None:
    schema = Schema(
        NestedField(field_id=1, name="a", field_type=LongType(), required=True),
        NestedField(field_id=2, name="b", field_type=LongType(), required=True),
    )

    with pytest.raises(ValueError, match="Invalid schema, multiple fields for name b"):
        (
            UpdateSchema(transaction=Transaction(table_v2), schema=schema)
            .rename_column("a", "b")
            .set_identifier_fields("b")
            ._apply()
        )


def test_set_identifier_fields_with_transient_duplicate_column_name(table_v2: Table) -> None:
    schema = Schema(
        NestedField(field_id=1, name="id", field_type=LongType(), required=True),
        NestedField(field_id=2, name="a", field_type=LongType(), required=False),
        NestedField(field_id=3, name="b", field_type=LongType(), required=False),
    )

    applied = (
        UpdateSchema(transaction=Transaction(table_v2), schema=schema)
        .rename_column("a", "b")
        .set_identifier_fields("id")
        .rename_column("b", "c")
        ._apply()
    )

    assert applied.identifier_field_ids == [1]
    assert applied.identifier_field_names() == {"id"}
    assert [field.name for field in applied.fields] == ["id", "b", "c"]


def test_set_identifier_fields_before_add_column(table_v2: Table) -> None:
    schema = Schema(NestedField(field_id=1, name="id", field_type=LongType(), required=True))

    applied = (
        UpdateSchema(transaction=Transaction(table_v2), schema=schema, allow_incompatible_changes=True)
        .set_identifier_fields("id", "new_field")
        .add_column("new_field", StringType(), required=True)
        ._apply()
    )

    assert applied.identifier_field_ids == [1, 2]
    assert applied.identifier_field_names() == {"id", "new_field"}


def test_set_identifier_fields_after_deleting_and_replacing_column(table_v2: Table) -> None:
    schema = Schema(NestedField(field_id=1, name="id", field_type=LongType(), required=True), identifier_field_ids=[1])

    applied = (
        UpdateSchema(transaction=Transaction(table_v2), schema=schema, allow_incompatible_changes=True)
        .delete_column("id")
        .add_column("id", LongType(), required=True)
        .set_identifier_fields("id")
        ._apply()
    )

    assert applied.identifier_field_ids == [2]
    assert applied.identifier_field_names() == {"id"}


def test_set_identifier_fields_on_added_nested_column_before_struct_rename(table_v2: Table) -> None:
    schema = Schema(
        NestedField(
            field_id=1,
            name="user",
            field_type=StructType(NestedField(field_id=2, name="name", field_type=StringType(), required=False)),
            required=True,
        )
    )

    applied = (
        UpdateSchema(transaction=Transaction(table_v2), schema=schema, allow_incompatible_changes=True)
        .add_column(("user", "id"), LongType(), required=True)
        .set_identifier_fields("user.id")
        .rename_column("user", "account")
        ._apply()
    )

    assert applied.identifier_field_ids == [3]
    assert applied.identifier_field_names() == {"account.id"}


def test_set_identifier_fields_rejects_stale_pre_rename_name(table_v2: Table) -> None:
    schema = Schema(NestedField(field_id=1, name="a", field_type=LongType(), required=True))

    with pytest.raises(ValueError, match="Cannot find identifier field a"):
        (
            UpdateSchema(transaction=Transaction(table_v2), schema=schema)
            .rename_column("a", "b")
            .set_identifier_fields("a")
            ._apply()
        )


def test_arrow_schema() -> None:
    base_schema = Schema(
        NestedField(field_id=1, name="foo", field_type=StringType(), required=True),
        NestedField(field_id=2, name="bar", field_type=IntegerType(), required=False),
        NestedField(field_id=3, name="baz", field_type=BooleanType(), required=False),
    )

    expected_schema = pa.schema(
        [
            pa.field("foo", pa.large_string(), nullable=False),
            pa.field("bar", pa.int32(), nullable=True),
            pa.field("baz", pa.bool_(), nullable=True),
        ]
    )

    assert base_schema.as_arrow() == expected_schema


def test_check_schema_compatible_optional_map_field_missing() -> None:
    """Test that optional map field missing from provided schema is compatible (issue #2684)."""
    requested_schema = Schema(
        NestedField(field_id=1, name="id", field_type=LongType(), required=True),
        NestedField(
            field_id=2,
            name="data",
            field_type=MapType(key_id=3, key_type=StringType(), value_id=4, value_type=StringType()),
            required=False,  # Optional map field
        ),
    )
    # Provided schema is missing the optional map field
    provided_schema = Schema(
        NestedField(field_id=1, name="id", field_type=LongType(), required=True),
    )
    # Should not raise - optional field can be missing
    _check_schema_compatible(requested_schema, provided_schema)


def test_check_schema_compatible_required_map_field_missing() -> None:
    """Test that required map field missing from provided schema raises error."""
    requested_schema = Schema(
        NestedField(field_id=1, name="id", field_type=LongType(), required=True),
        NestedField(
            field_id=2,
            name="data",
            field_type=MapType(key_id=3, key_type=StringType(), value_id=4, value_type=StringType()),
            required=True,  # Required map field
        ),
    )
    # Provided schema is missing the required map field
    provided_schema = Schema(
        NestedField(field_id=1, name="id", field_type=LongType(), required=True),
    )
    # Should raise - required field cannot be missing
    with pytest.raises(ValueError, match="Mismatch in fields"):
        _check_schema_compatible(requested_schema, provided_schema)


def test_check_schema_compatible_optional_list_field_missing() -> None:
    """Test that optional list field missing from provided schema is compatible."""
    requested_schema = Schema(
        NestedField(field_id=1, name="id", field_type=LongType(), required=True),
        NestedField(
            field_id=2,
            name="items",
            field_type=ListType(element_id=3, element_type=StringType(), element_required=True),
            required=False,  # Optional list field
        ),
    )
    # Provided schema is missing the optional list field
    provided_schema = Schema(
        NestedField(field_id=1, name="id", field_type=LongType(), required=True),
    )
    # Should not raise - optional field can be missing
    _check_schema_compatible(requested_schema, provided_schema)


def test_check_schema_compatible_optional_struct_field_missing() -> None:
    """Test that optional struct field missing from provided schema is compatible."""
    requested_schema = Schema(
        NestedField(field_id=1, name="id", field_type=LongType(), required=True),
        NestedField(
            field_id=2,
            name="details",
            field_type=StructType(
                NestedField(field_id=3, name="name", field_type=StringType(), required=True),
                NestedField(field_id=4, name="count", field_type=IntegerType(), required=True),
            ),
            required=False,  # Optional struct field
        ),
    )
    # Provided schema is missing the optional struct field
    provided_schema = Schema(
        NestedField(field_id=1, name="id", field_type=LongType(), required=True),
    )
    # Should not raise - optional field can be missing
    _check_schema_compatible(requested_schema, provided_schema)


def test_check_schema_compatible_optional_map_field_present() -> None:
    """Test that optional map field present in provided schema is compatible."""
    requested_schema = Schema(
        NestedField(field_id=1, name="id", field_type=LongType(), required=True),
        NestedField(
            field_id=2,
            name="data",
            field_type=MapType(key_id=3, key_type=StringType(), value_id=4, value_type=StringType()),
            required=False,
        ),
    )
    provided_schema = Schema(
        NestedField(field_id=1, name="id", field_type=LongType(), required=True),
        NestedField(
            field_id=2,
            name="data",
            field_type=MapType(key_id=3, key_type=StringType(), value_id=4, value_type=StringType()),
            required=False,
        ),
    )
    # Should not raise - schemas match
    _check_schema_compatible(requested_schema, provided_schema)
