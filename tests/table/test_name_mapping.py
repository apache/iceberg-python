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
from collections import ChainMap
from collections.abc import Iterator

import pytest

from pyiceberg.schema import Schema, visit_with_partner
from pyiceberg.table.name_mapping import (
    MappedField,
    NameMapping,
    NameMappingAccessor,
    NameMappingProjectionVisitor,
    _IndexByName,
    apply_name_mapping,
    create_mapping_from_schema,
    parse_mapping_from_json,
    update_mapping,
)
from pyiceberg.types import BooleanType, FloatType, IntegerType, ListType, MapType, NestedField, StringType, StructType


@pytest.fixture(scope="session")
def table_name_mapping_nested() -> NameMapping:
    return NameMapping(
        [
            MappedField(field_id=1, names=["foo"]),
            MappedField(field_id=2, names=["bar"]),
            MappedField(field_id=3, names=["baz"]),
            MappedField(field_id=4, names=["qux"], fields=[MappedField(field_id=5, names=["element"])]),
            MappedField(
                field_id=6,
                names=["quux"],
                fields=[
                    MappedField(field_id=7, names=["key"]),
                    MappedField(
                        field_id=8,
                        names=["value"],
                        fields=[
                            MappedField(field_id=9, names=["key"]),
                            MappedField(field_id=10, names=["value"]),
                        ],
                    ),
                ],
            ),
            MappedField(
                field_id=11,
                names=["location"],
                fields=[
                    MappedField(
                        field_id=12,
                        names=["element"],
                        fields=[
                            MappedField(field_id=13, names=["latitude"]),
                            MappedField(field_id=14, names=["longitude"]),
                        ],
                    )
                ],
            ),
            MappedField(
                field_id=15,
                names=["person"],
                fields=[
                    MappedField(field_id=16, names=["name"]),
                    MappedField(field_id=17, names=["age"]),
                ],
            ),
        ]
    )


def test_json_mapped_field_deserialization() -> None:
    mapped_field = """{
        "field-id": 1,
        "names": ["id", "record_id"]
    }
    """
    assert MappedField(field_id=1, names=["id", "record_id"]) == MappedField.model_validate_json(mapped_field)

    mapped_field_with_null_fields = """{
        "field-id": 1,
        "names": ["id", "record_id"],
        "fields": null
    }
    """
    assert MappedField(field_id=1, names=["id", "record_id"]) == MappedField.model_validate_json(mapped_field_with_null_fields)


def test_json_mapped_field_no_names_deserialization() -> None:
    mapped_field = """{
        "field-id": 1,
        "names": []
    }
    """
    assert MappedField(field_id=1, names=[]) == MappedField.model_validate_json(mapped_field)

    mapped_field_with_null_fields = """{
        "field-id": 1,
        "names": [],
        "fields": null
    }
    """
    assert MappedField(field_id=1, names=[]) == MappedField.model_validate_json(mapped_field_with_null_fields)


def test_json_mapped_field_missing_names_defaults_to_empty() -> None:
    name_mapping = parse_mapping_from_json(
        '[{"field-id": 1, "fields": [{"field-id": 2, "names": ["b"]}]}, {"field-id": 3}, {"field-id": 4, "names": ["d"]}]'
    )

    assert name_mapping == NameMapping(
        [
            MappedField(field_id=1, fields=[MappedField(field_id=2, names=["b"])]),
            MappedField(field_id=3, names=[]),
            MappedField(field_id=4, names=["d"]),
        ]
    )
    assert MappedField(field_id=3).names == []
    assert str(name_mapping) == "[\n  ([] -> 1 ([b] -> 2))\n  ([] -> 3)\n  ([d] -> 4)\n]"
    assert name_mapping.model_dump_json() == (
        '[{"names":[],"field-id":1,"fields":[{"names":["b"],"field-id":2}]},{"names":[],"field-id":3},{"names":["d"],"field-id":4}]'
    )
    # A mapped field without names is not reachable by name, nor are its children
    assert name_mapping._field_by_name == {"d": MappedField(field_id=4, names=["d"])}


def test_json_mapped_field_no_field_id_deserialization() -> None:
    mapped_field = """{
        "names": []
    }
    """
    assert MappedField(field_id=None, names=[]) == MappedField.model_validate_json(mapped_field)

    mapped_field_with_null_fields = """{
        "names": [],
        "fields": null
    }
    """
    assert MappedField(names=[]) == MappedField.model_validate_json(mapped_field_with_null_fields)


def test_json_name_mapping_deserialization() -> None:
    name_mapping = """
[
    {
        "field-id": 1,
        "names": [
            "id",
            "record_id"
        ]
    },
    {
        "field-id": 2,
        "names": [
            "data"
        ]
    },
    {
        "field-id": 3,
        "names": [
            "location"
        ],
        "fields": [
            {
                "field-id": 4,
                "names": [
                    "latitude",
                    "lat"
                ]
            },
            {
                "field-id": 5,
                "names": [
                    "longitude",
                    "long"
                ]
            }
        ]
    }
]
    """

    assert parse_mapping_from_json(name_mapping) == NameMapping(
        [
            MappedField(field_id=1, names=["id", "record_id"]),
            MappedField(field_id=2, names=["data"]),
            MappedField(
                names=["location"],
                field_id=3,
                fields=[
                    MappedField(field_id=4, names=["latitude", "lat"]),
                    MappedField(field_id=5, names=["longitude", "long"]),
                ],
            ),
        ]
    )


def test_json_mapped_field_no_field_id_serialization() -> None:
    table_name_mapping_nested_no_field_id = NameMapping(
        [
            MappedField(field_id=1, names=["foo"]),
            MappedField(field_id=None, names=["bar"]),
            MappedField(field_id=2, names=["qux"], fields=[MappedField(field_id=None, names=["element"])]),
        ]
    )

    assert table_name_mapping_nested_no_field_id.model_dump_json() == (
        '[{"names":["foo"],"field-id":1},{"names":["bar"]},{"names":["qux"],"field-id":2,"fields":[{"names":["element"]}]}]'
    )


def test_json_serialization(table_name_mapping_nested: NameMapping) -> None:
    assert table_name_mapping_nested.model_dump_json() == (
        '[{"names":["foo"],"field-id":1},{"names":["bar"],"field-id":2},{"names":["baz"],"field-id":3},'
        '{"names":["qux"],"field-id":4,"fields":[{"names":["element"],"field-id":5}]},'
        '{"names":["quux"],"field-id":6,"fields":[{"names":["key"],"field-id":7},'
        '{"names":["value"],"field-id":8,"fields":[{"names":["key"],"field-id":9},{"names":["value"],"field-id":10}]}]},'
        '{"names":["location"],"field-id":11,"fields":[{"names":["element"],"field-id":12,"fields":'
        '[{"names":["latitude"],"field-id":13},{"names":["longitude"],"field-id":14}]}]},'
        '{"names":["person"],"field-id":15,"fields":[{"names":["name"],"field-id":16},{"names":["age"],"field-id":17}]}]'
    )


def test_name_mapping_to_string() -> None:
    nm = NameMapping(
        [
            MappedField(field_id=1, names=["id", "record_id"]),
            MappedField(field_id=2, names=["data"]),
            MappedField(
                names=["location"],
                field_id=3,
                fields=[
                    MappedField(field_id=4, names=["lat", "latitude"]),
                    MappedField(field_id=5, names=["long", "longitude"]),
                ],
            ),
        ]
    )

    assert (
        str(nm)
        == """[
  ([id, record_id] -> 1)
  ([data] -> 2)
  ([location] -> 3 ([lat, latitude] -> 4), ([long, longitude] -> 5))
]"""
    )


def test_mapping_from_schema(table_schema_nested: Schema, table_name_mapping_nested: NameMapping) -> None:
    nm = create_mapping_from_schema(table_schema_nested)
    assert nm == table_name_mapping_nested


def test_mapping_by_name(table_name_mapping_nested: NameMapping) -> None:
    assert table_name_mapping_nested._field_by_name == {
        "person.age": MappedField(field_id=17, names=["age"]),
        "person.name": MappedField(field_id=16, names=["name"]),
        "person": MappedField(
            field_id=15,
            names=["person"],
            fields=[MappedField(field_id=16, names=["name"]), MappedField(field_id=17, names=["age"])],
        ),
        "location.element.longitude": MappedField(field_id=14, names=["longitude"]),
        "location.element.latitude": MappedField(field_id=13, names=["latitude"]),
        "location.element": MappedField(
            field_id=12,
            names=["element"],
            fields=[MappedField(field_id=13, names=["latitude"]), MappedField(field_id=14, names=["longitude"])],
        ),
        "location": MappedField(
            field_id=11,
            names=["location"],
            fields=[
                MappedField(
                    field_id=12,
                    names=["element"],
                    fields=[MappedField(field_id=13, names=["latitude"]), MappedField(field_id=14, names=["longitude"])],
                )
            ],
        ),
        "quux.value.value": MappedField(field_id=10, names=["value"]),
        "quux.value.key": MappedField(field_id=9, names=["key"]),
        "quux.value": MappedField(
            field_id=8,
            names=["value"],
            fields=[MappedField(field_id=9, names=["key"]), MappedField(field_id=10, names=["value"])],
        ),
        "quux.key": MappedField(field_id=7, names=["key"]),
        "quux": MappedField(
            field_id=6,
            names=["quux"],
            fields=[
                MappedField(field_id=7, names=["key"]),
                MappedField(
                    field_id=8,
                    names=["value"],
                    fields=[MappedField(field_id=9, names=["key"]), MappedField(field_id=10, names=["value"])],
                ),
            ],
        ),
        "qux.element": MappedField(field_id=5, names=["element"]),
        "qux": MappedField(field_id=4, names=["qux"], fields=[MappedField(field_id=5, names=["element"])]),
        "baz": MappedField(field_id=3, names=["baz"]),
        "bar": MappedField(field_id=2, names=["bar"]),
        "foo": MappedField(field_id=1, names=["foo"]),
    }


def test_update_mapping_no_updates_or_adds(table_name_mapping_nested: NameMapping) -> None:
    assert update_mapping(table_name_mapping_nested, {}, {}) == table_name_mapping_nested


def test_update_mapping_does_not_modify_input(table_name_mapping_nested: NameMapping) -> None:
    original = table_name_mapping_nested.model_copy(deep=True)

    updated = update_mapping(
        table_name_mapping_nested,
        {1: NestedField(1, "foo_update", StringType(), True)},
        {-1: [NestedField(18, "add_18", StringType(), True)]},
    )

    assert table_name_mapping_nested == original
    assert updated != original
    assert updated.root[0].names == ["foo", "foo_update"]


def test_update_mapping(table_name_mapping_nested: NameMapping) -> None:
    updates = {1: NestedField(1, "foo_update", StringType(), True)}
    adds = {
        -1: [NestedField(18, "add_18", StringType(), True)],
        15: [NestedField(19, "name", StringType(), True), NestedField(20, "add_20", StringType(), True)],
    }

    expected = NameMapping(
        [
            MappedField(field_id=1, names=["foo", "foo_update"]),
            MappedField(field_id=2, names=["bar"]),
            MappedField(field_id=3, names=["baz"]),
            MappedField(field_id=4, names=["qux"], fields=[MappedField(field_id=5, names=["element"])]),
            MappedField(
                field_id=6,
                names=["quux"],
                fields=[
                    MappedField(field_id=7, names=["key"]),
                    MappedField(
                        field_id=8,
                        names=["value"],
                        fields=[
                            MappedField(field_id=9, names=["key"]),
                            MappedField(field_id=10, names=["value"]),
                        ],
                    ),
                ],
            ),
            MappedField(
                field_id=11,
                names=["location"],
                fields=[
                    MappedField(
                        field_id=12,
                        names=["element"],
                        fields=[
                            MappedField(field_id=13, names=["latitude"]),
                            MappedField(field_id=14, names=["longitude"]),
                        ],
                    )
                ],
            ),
            MappedField(
                field_id=15,
                names=["person"],
                fields=[
                    MappedField(field_id=17, names=["age"]),
                    MappedField(field_id=19, names=["name"]),
                    MappedField(field_id=20, names=["add_20"]),
                ],
            ),
            MappedField(field_id=18, names=["add_18"]),
        ]
    )
    assert update_mapping(table_name_mapping_nested, updates, adds) == expected


def test_mapping_using_by_visitor(table_schema_nested: Schema, table_name_mapping_nested: NameMapping) -> None:
    # Unassigned fields carry ID -1, the convention the PyArrow conversion path uses
    schema_without_ids = Schema(
        NestedField(field_id=-1, name="foo", field_type=StringType(), required=False),
        NestedField(field_id=-1, name="bar", field_type=IntegerType(), required=True),
        NestedField(field_id=-1, name="baz", field_type=BooleanType(), required=False),
        NestedField(
            field_id=-1,
            name="qux",
            field_type=ListType(element_id=-1, element_type=StringType(), element_required=True),
            required=True,
        ),
        NestedField(
            field_id=-1,
            name="quux",
            field_type=MapType(
                key_id=-1,
                key_type=StringType(),
                value_id=-1,
                value_type=MapType(key_id=-1, key_type=StringType(), value_id=-1, value_type=IntegerType(), value_required=True),
                value_required=True,
            ),
            required=True,
        ),
        NestedField(
            field_id=-1,
            name="location",
            field_type=ListType(
                element_id=-1,
                element_type=StructType(
                    NestedField(field_id=-1, name="latitude", field_type=FloatType(), required=False),
                    NestedField(field_id=-1, name="longitude", field_type=FloatType(), required=False),
                ),
                element_required=True,
            ),
            required=True,
        ),
        NestedField(
            field_id=-1,
            name="person",
            field_type=StructType(
                NestedField(field_id=-1, name="name", field_type=StringType(), required=False),
                NestedField(field_id=-1, name="age", field_type=IntegerType(), required=True),
            ),
            required=False,
        ),
    )
    assert apply_name_mapping(schema_without_ids, table_name_mapping_nested).fields == table_schema_nested.fields


def test_mapping_preserves_field_defaults() -> None:
    schema_without_ids = Schema(
        NestedField(
            field_id=-1,
            name="foo",
            field_type=StringType(),
            required=False,
            initial_default="init",
            write_default="write",
        ),
    )
    name_mapping = NameMapping([MappedField(field_id=1, names=["foo"])])

    mapped_field = apply_name_mapping(schema_without_ids, name_mapping).fields[0]

    assert mapped_field.initial_default == "init"
    assert mapped_field.write_default == "write"


def test_update_mapping_reassigns_name_to_field_id_zero() -> None:
    unmapped = Schema(NestedField(-1, "foo", IntegerType(), True))

    mapping = NameMapping([MappedField(field_id=1, names=["foo"]), MappedField(field_id=0, names=["status"])])
    updated = update_mapping(mapping, {0: NestedField(0, "foo", IntegerType(), True)}, {})
    assert updated == NameMapping([MappedField(field_id=0, names=["status", "foo"])])
    assert apply_name_mapping(unmapped, updated).find_field("foo").field_id == 0

    added = update_mapping(
        NameMapping([MappedField(field_id=1, names=["foo"])]),
        {},
        {-1: [NestedField(0, "foo", IntegerType(), True)]},
    )
    assert added == NameMapping([MappedField(field_id=0, names=["foo"])])
    assert apply_name_mapping(unmapped, added).find_field("foo").field_id == 0

    self_assigned = update_mapping(mapping, {0: NestedField(0, "status", IntegerType(), True)}, {})
    assert self_assigned == mapping

    from_zero = update_mapping(mapping, {1: NestedField(1, "status", StringType(), False)}, {})
    assert from_zero == NameMapping([MappedField(field_id=1, names=["foo", "status"])])


def test_index_by_name_preserves_first_field_precedence_and_key_order() -> None:
    nested_collision = MappedField(field_id=1, names=["a"], fields=[MappedField(field_id=2, names=["b"])])
    flat_collision = MappedField(field_id=3, names=["a.b"])
    duplicate_first = MappedField(field_id=4, names=["dup", "alias"])
    duplicate_second = MappedField(field_id=5, names=["dup", "second"])
    nameless_parent = MappedField(field_id=6, names=[], fields=[MappedField(field_id=7, names=["hidden"])])
    name_mapping = NameMapping([nested_collision, flat_collision, duplicate_first, duplicate_second, nameless_parent])

    index = name_mapping._field_by_name
    expected = dict(
        ChainMap(
            {"a.b": MappedField(field_id=2, names=["b"]), "a": nested_collision},
            {"a.b": flat_collision},
            {"dup": duplicate_first, "alias": duplicate_first},
            {"dup": duplicate_second, "second": duplicate_second},
            {},
        )
    )

    assert index == expected, "Indexed fields must match first-field precedence"
    assert list(index.keys()) == list(expected.keys()), "Indexed field key order must match ChainMap order"
    assert NameMapping([])._field_by_name == {}, "Empty NameMapping must produce an empty index"


def test_name_mapping_accessor_preserves_first_match_across_partner_forms() -> None:
    first = MappedField(field_id=1, names=["dup", "primary"])
    second = MappedField(field_id=2, names=["dup", "secondary"])
    nameless = MappedField(field_id=3, names=[])
    parent = MappedField(field_id=10, names=["parent"], fields=[first, second, nameless])
    name_mapping = NameMapping([first, second, nameless])
    accessor = NameMappingAccessor()

    from_mapping = accessor.field_partner(name_mapping, -1, "dup")
    from_alias = accessor.field_partner(name_mapping.root, -1, "secondary")
    from_mapped_field = accessor.field_partner(parent, -1, "dup")
    missing = accessor.field_partner(parent, -1, "absent")
    from_none = accessor.field_partner(None, -1, "dup")

    assert from_mapping == first, "Duplicate names must resolve to the first MappedField"
    assert from_alias == second, "Secondary alias must resolve to its MappedField"
    assert from_mapped_field == first, "Nested MappedField partner must resolve to the first matching child"
    assert missing is None, "Unknown field name must return None"
    assert from_none is None, "None partner must return None"


def test_apply_name_mapping_indexes_sibling_fields_once() -> None:
    class CountingFieldList(list[MappedField]):
        def __init__(self, items: list[MappedField]) -> None:
            super().__init__(items)
            self.iterations = 0

        def __iter__(self) -> Iterator[MappedField]:
            self.iterations += 1
            return super().__iter__()

    field_count = 64
    schema_without_ids = Schema(
        *[NestedField(field_id=-1, name=f"col_{idx}", field_type=IntegerType()) for idx in range(field_count)]
    )
    counting_fields = CountingFieldList([MappedField(field_id=idx + 1, names=[f"col_{idx}"]) for idx in range(field_count)])
    accessor = NameMappingAccessor()

    mapped_schema = visit_with_partner(schema_without_ids, counting_fields, NameMappingProjectionVisitor(), accessor)

    assert len(mapped_schema.fields) == field_count, "Mapped schema must contain all fields"
    assert [field.field_id for field in mapped_schema.fields] == list(range(1, field_count + 1)), (
        "Mapped schema must assign every field ID from the partner list"
    )
    assert counting_fields.iterations == 1, f"Expected a single sibling-list scan, got {counting_fields.iterations}"


def test_index_by_name_merges_sibling_dicts_without_quadratic_lookups() -> None:
    class CountingLookupDict(dict[str, MappedField]):
        lookups = 0

        def __getitem__(self, key: str) -> MappedField:
            CountingLookupDict.lookups += 1
            return super().__getitem__(key)

    field_count = 64
    sibling_results: list[dict[str, MappedField]] = [
        CountingLookupDict({f"col_{idx}": MappedField(field_id=idx + 1, names=[f"col_{idx}"])}) for idx in range(field_count)
    ]
    CountingLookupDict.lookups = 0

    merged = _IndexByName().fields([], sibling_results)

    assert len(merged) == field_count, "Merged index must contain every sibling field"
    assert CountingLookupDict.lookups <= field_count, (
        f"Expected at most {field_count} dict lookups during merge, got {CountingLookupDict.lookups}"
    )
