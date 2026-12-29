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
import builtins
import json
import os
import warnings
from pathlib import Path
from typing import Any

import pytest

from pyiceberg.exceptions import ValidationError
from pyiceberg.schema import Schema, SchemaVisitor, visit
from pyiceberg.types import (
    DecimalType,
    FixedType,
    GeographyType,
    GeometryType,
    ListType,
    MapType,
    NestedField,
    PrimitiveType,
    StructType,
)

pytestmark = pytest.mark.skipif("ICEBERG_VERIFICATION_DIR" not in os.environ, reason="ICEBERG_VERIFICATION_DIR is not set")

SURFACES = ("primitive", "nested", "variant", "geospatial")

# Cases for types that PyIceberg does not model
UNSUPPORTED = {
    "variant/variant",
}


class _DecodeType(SchemaVisitor[dict[str, Any]]):
    def schema(self, schema: Schema, struct_result: dict[str, Any]) -> dict[str, Any]:
        return struct_result

    def struct(self, struct: StructType, field_results: builtins.list[dict[str, Any]]) -> dict[str, Any]:
        return {"type": "struct", "fields": field_results}

    def field(self, field: NestedField, field_result: dict[str, Any]) -> dict[str, Any]:
        return {"id": field.field_id, "name": field.name, "required": field.required, "type": field_result}

    def list(self, list_type: ListType, element_result: dict[str, Any]) -> dict[str, Any]:
        return {
            "type": "list",
            "element-id": list_type.element_id,
            "element-required": list_type.element_required,
            "element": element_result,
        }

    def map(self, map_type: MapType, key_result: dict[str, Any], value_result: dict[str, Any]) -> dict[str, Any]:
        return {
            "type": "map",
            "key-id": map_type.key_id,
            "key": key_result,
            "value-id": map_type.value_id,
            "value-required": map_type.value_required,
            "value": value_result,
        }

    def primitive(self, primitive: PrimitiveType) -> dict[str, Any]:
        if isinstance(primitive, DecimalType):
            return {"type": "decimal", "precision": primitive.precision, "scale": primitive.scale}
        if isinstance(primitive, FixedType):
            return {"type": "fixed", "length": len(primitive)}
        if isinstance(primitive, GeometryType):
            return {"type": "geometry", "crs": primitive.crs}
        if isinstance(primitive, GeographyType):
            return {"type": "geography", "crs": primitive.crs, "algorithm": primitive.algorithm}
        return {"type": str(primitive)}


def _case_error(case: dict[str, Any]) -> str | None:
    schema_json = {"type": "struct", "fields": [{"id": 1000, "name": "f", "required": False, "type": case["input"]}]}
    try:
        schema = Schema.model_validate(schema_json)
    except (ValueError, ValidationError) as e:
        return None if not case["valid"] else f"rejected: {e}"

    field_type = schema.fields[0].field_type
    if not case["valid"]:
        return f"accepted as {field_type!r}"
    if (decoded := visit(field_type, _DecodeType())) != case["decoded"]:
        return f"decoded as {decoded}"
    if "canonical" in case and (written := json.loads(schema.model_dump_json())["fields"][0]["type"]) != case["canonical"]:
        return f"written as {written!r}"
    return None


@pytest.mark.filterwarnings("default:Advisory failure:UserWarning")
def test_types() -> None:
    root = Path(os.environ["ICEBERG_VERIFICATION_DIR"]) / "table-spec" / "types"
    errors = {}
    for surface in SURFACES:
        cases = json.loads((root / surface / "cases.json").read_text())["cases"]
        assert cases, f"No cases in {surface}"
        for case in cases:
            try:
                error = _case_error(case)
            except Exception as e:
                error = f"raised {e!r}"
            if error:
                name = f"{surface}/{case['id']}"
                if case.get("normative_level") == "should":
                    warnings.warn(f"Advisory failure in {name}: {error}", stacklevel=1)
                else:
                    errors[name] = error

    assert {name: error for name, error in errors.items() if name not in UNSUPPORTED} == {}
    assert UNSUPPORTED - errors.keys() == set(), "Remove passing cases from UNSUPPORTED"
