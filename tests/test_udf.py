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
import copy
import uuid
from typing import Any

import pytest
from pydantic import ValidationError
from pydantic_core import PydanticSerializationError

from pyiceberg.types import DecimalType, IntegerType, StringType
from pyiceberg.udf.metadata import (
    SQLUdfRepresentation,
    UdfDefinition,
    UdfListType,
    UdfMetadata,
    UdfNestedField,
    UdfParameter,
    UdfStructType,
    UnknownUdfRepresentation,
    canonical_definition_id,
)


def test_udf_metadata_scalar(example_udf_metadata_scalar: dict[str, Any]) -> None:
    metadata = UdfMetadata.model_validate(example_udf_metadata_scalar)
    assert metadata.function_uuid == uuid.UUID("42fd3f91-bc10-41c1-8a52-92b57dd0a9b2")
    assert metadata.doc == "Overloaded scalar UDF for integer and float inputs"
    assert metadata.secure is False
    assert metadata.properties == {}
    assert [definition.definition_id for definition in metadata.definitions] == ["int", "float"]
    assert len(metadata.definition_log) == 3

    definition = metadata.definition("int")
    assert definition is not None
    assert definition.parameters == [UdfParameter(name="x", type=IntegerType(), doc="Input integer")]
    assert definition.return_type == IntegerType()
    assert definition.return_nullable is True
    assert definition.function_type == "udf"

    current = definition.current_version()
    assert current.version_id == 2
    assert current.deterministic is True
    assert current.on_null_input == "call"
    assert [(r.root.dialect, r.root.sql) for r in current.representations] == [("trino", "x + 1"), ("spark", "x + 1")]
    assert definition.version(1) is not None
    assert definition.version(3) is None
    assert metadata.definition("long") is None

    assert UdfMetadata.model_validate_json(metadata.model_dump_json()) == metadata


def test_udf_metadata_table(example_udf_metadata_table: dict[str, Any]) -> None:
    metadata = UdfMetadata.model_validate(example_udf_metadata_table)
    definition = metadata.definition("string")
    assert definition is not None
    assert definition.function_type == "udtf"
    assert definition.return_type == UdfStructType(
        fields=[UdfNestedField(name="name", type=StringType()), UdfNestedField(name="color", type=StringType())]
    )
    assert UdfMetadata.model_validate_json(metadata.model_dump_json()) == metadata


def test_udf_type_parsing() -> None:
    parameter = UdfParameter.model_validate({"name": "x", "type": " decimal( 9 , 2 ) "})
    assert parameter.type == DecimalType(9, 2)
    assert parameter.model_dump() == {"name": "x", "type": "decimal(9, 2)"}

    parameter = UdfParameter.model_validate({"name": "x", "type": {"type": "list", "element": "int", "element-id": 1}})
    assert parameter.type == UdfListType(element=IntegerType())


def test_canonical_definition_id() -> None:
    cases: list[tuple[list[Any], str]] = [
        ([], ""),
        (["int", "string"], "int,string"),
        (["decimal(9,2)", "fixed[16]"], "decimal(9, 2),fixed[16]"),
        (["geometry", "geography(EPSG:4326)"], "geometry(OGC:CRS84),geography(EPSG:4326, spherical)"),
        ([{"type": "list", "element": "int"}], "list<int>"),
        ([{"type": "map", "key": "string", "value": {"type": "list", "element": "long"}}], "map<string,list<long>>"),
        (
            [{"type": "struct", "fields": [{"name": "a", "type": "int"}, {"name": "b", "type": "decimal(9, 2)"}]}],
            "struct<a:int,b:decimal(9, 2)>",
        ),
        ([{"type": "struct", "fields": [{"name": "a:int,b", "type": "int"}]}], "struct<a\\:int\\,b:int>"),
        ([{"type": "struct", "fields": [{"name": "\\<>", "type": "int"}]}], "struct<\\\\\\<\\>:int>"),
    ]
    for types, expected in cases:
        parameters = [UdfParameter.model_validate({"name": f"p{i}", "type": t}) for i, t in enumerate(types)]
        assert canonical_definition_id(parameters) == expected


def _scalar_definition(**overrides: Any) -> dict[str, Any]:
    definition = {
        "definition-id": "int",
        "parameters": [{"name": "x", "type": "int"}],
        "return-type": "int",
        "function-type": "udf",
        "versions": [
            {"version-id": 1, "representations": [{"type": "sql", "dialect": "trino", "sql": "x + 1"}], "timestamp-ms": 1}
        ],
        "current-version-id": 1,
    }
    return {**definition, **overrides}


def test_invalid_udf_definition() -> None:
    sql = {"type": "sql", "dialect": "trino", "sql": "x + 1"}
    cases: list[tuple[dict[str, Any], str]] = [
        ({"parameters": [{"name": "x", "type": "'int'"}]}, "must not contain quote characters"),
        ({"parameters": [{"name": "x", "type": "foo"}]}, "Type not recognized: foo"),
        ({"parameters": [{"name": "x", "type": {"type": "array", "element": "int"}}]}, "array"),
        ({"parameters": [{"name": "x", "type": {"type": "primitive"}}]}, "input_value={'type': 'primitive'}"),
        (
            {
                "definition-id": "struct<a:int,a:int>",
                "parameters": [{"name": "x", "type": {"type": "struct", "fields": [{"name": "a", "type": "int"}] * 2}}],
            },
            "Duplicate struct field name: a",
        ),
        (
            {
                "definition-id": "struct<:int>",
                "parameters": [{"name": "x", "type": {"type": "struct", "fields": [{"name": "", "type": "int"}]}}],
            },
            "Struct field name must not be empty",
        ),
        ({"definition-id": "int", "parameters": [{"name": "", "type": "int"}]}, "parameter name must not be empty"),
        ({"definition-id": "int,int", "parameters": [{"name": "x", "type": "int"}] * 2}, "duplicate parameter name x"),
        ({"function-type": "udtf"}, "udtf must return a non-empty struct"),
        ({"function-type": "udtf", "return-type": {"type": "struct", "fields": []}}, "udtf must return a non-empty struct"),
        ({"definition-id": "string"}, "Invalid definition 'string': does not match parameter types 'int'"),
        ({"definition-id": "int,int"}, "does not match parameter types 'int'"),
        ({"versions": []}, "no versions"),
        ({"versions": [{"version-id": 1, "representations": [sql], "timestamp-ms": 1}] * 2}, "duplicate version-id 1"),
        ({"current-version-id": 2}, "unknown current-version-id 2"),
        ({"current-version-id": -1}, "current-version-id\n  Input should be greater than or equal to 0"),
        ({"versions": [{"version-id": -1, "representations": [sql], "timestamp-ms": 1}]}, "version-id\n  Input should be"),
        ({"versions": [{"version-id": 1, "representations": [sql], "timestamp-ms": -1}]}, "timestamp-ms\n  Input should be"),
        (
            {"versions": [{"version-id": 1, "representations": [], "timestamp-ms": 1}]},
            "Invalid definition version 1: no representations",
        ),
        (
            {"versions": [{"version-id": 1, "representations": [sql, {**sql, "dialect": "Trino"}], "timestamp-ms": 1}]},
            "multiple representations for dialect trino",
        ),
    ]
    for overrides, match in cases:
        with pytest.raises(ValidationError, match=match):
            UdfDefinition.model_validate(_scalar_definition(**overrides))

    # A udf may return an empty struct
    UdfDefinition.model_validate(_scalar_definition(**{"return-type": {"type": "struct", "fields": []}}))

    # A definition-id differing from the canonical form only in whitespace is accepted
    definition = UdfDefinition.model_validate(
        _scalar_definition(**{"definition-id": "decimal(9,2)", "parameters": [{"name": "x", "type": "decimal(9,2)"}]})
    )
    assert definition.definition_id == "decimal(9,2)"
    assert canonical_definition_id(definition.parameters) == "decimal(9, 2)"


def test_unknown_udf_representation() -> None:
    sql = {"type": "SQL", "dialect": "trino", "sql": "x + 1"}
    unknown = {"type": "Python", "body": "x + 1"}
    definition = UdfDefinition.model_validate(
        _scalar_definition(versions=[{"version-id": 1, "representations": [sql, unknown, unknown], "timestamp-ms": 1}])
    )
    assert [r.root for r in definition.current_version().representations] == [
        SQLUdfRepresentation(dialect="trino", sql="x + 1"),
        UnknownUdfRepresentation(type="python"),
        UnknownUdfRepresentation(type="python"),
    ]
    with pytest.raises(PydanticSerializationError, match="Cannot serialize unsupported UDF representation: python"):
        definition.model_dump_json()


def test_invalid_udf_metadata(example_udf_metadata_scalar: dict[str, Any]) -> None:
    int_definition, float_definition = example_udf_metadata_scalar["definitions"]
    cases: list[tuple[dict[str, Any], str]] = [
        ({"function-uuid": "not-a-uuid"}, "function-uuid\n  Input should be a valid UUID"),
        ({"format-version": 2}, "format-version"),
        ({"definitions": []}, "no definitions"),
        ({"definitions": [int_definition, int_definition]}, "duplicate definition-id 'int'"),
        (
            {
                "definitions": [
                    {**int_definition, "specific-name": "add_one"},
                    {**float_definition, "specific-name": "add_one"},
                ]
            },
            "duplicate specific-name 'add_one'",
        ),
        (
            {"definition-log": [{"timestamp-ms": -1, "definition-versions": [{"definition-id": "int", "version-id": 1}]}]},
            "timestamp-ms\n  Input should be greater than or equal to 0",
        ),
        (
            {"definition-log": [{"timestamp-ms": 1, "definition-versions": [{"definition-id": "int", "version-id": -1}]}]},
            "version-id\n  Input should be greater than or equal to 0",
        ),
        (
            {"definition-log": [{"timestamp-ms": 1, "definition-versions": []}]},
            "Invalid definition-log entry at 1: no definition-versions",
        ),
        (
            {"definition-log": [{"timestamp-ms": 1, "definition-versions": [{"definition-id": "int", "version-id": 1}] * 2}]},
            "Invalid definition-log entry at 1: duplicate definition-id 'int'",
        ),
    ]
    for overrides, match in cases:
        with pytest.raises(ValidationError, match=match):
            UdfMetadata.model_validate({**copy.deepcopy(example_udf_metadata_scalar), **overrides})
