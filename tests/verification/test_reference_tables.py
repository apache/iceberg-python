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
from collections.abc import Callable
from pathlib import Path, PurePosixPath
from typing import Any
from urllib.parse import urlparse

import pytest

from pyiceberg.conversions import from_json
from pyiceberg.io.pyarrow import PyArrowFile, PyArrowFileIO
from pyiceberg.schema import Schema, SchemaVisitor, visit
from pyiceberg.table import StaticTable
from pyiceberg.table.metadata_columns import METADATA_COLUMNS
from pyiceberg.types import ListType, LongType, MapType, NestedField, PrimitiveType, StructType

pytestmark = pytest.mark.skipif("ICEBERG_VERIFICATION_DIR" not in os.environ, reason="ICEBERG_VERIFICATION_DIR is not set")

# Tables with types that PyIceberg does not model
UNSUPPORTED = {
    "v3/variant-parquet-data",
}


class _ReferenceTableFileIO(PyArrowFileIO):
    def __init__(self, table_dir: Path, table_location: str) -> None:
        super().__init__()
        self.table_dir = table_dir
        self.table_path = PurePosixPath(urlparse(table_location).path)

    def new_input(self, location: str) -> PyArrowFile:
        # Resolve the fixture's absolute URIs relative to the checked-out reference table
        relative_path = PurePosixPath(urlparse(location).path).relative_to(self.table_path)
        return super().new_input(str(self.table_dir.joinpath(*relative_path.parts)))


Decoder = Callable[[Any], Any]


def _nullable(decoder: Decoder) -> Decoder:
    return lambda value: None if value is None else decoder(value)


class _DecodeJson(SchemaVisitor[Decoder]):
    """Build a decoder from the fixtures' JSON single-value form to the values PyArrow returns."""

    def schema(self, schema: Schema, struct_result: Decoder) -> Decoder:
        return struct_result

    def struct(self, struct: StructType, field_results: builtins.list[Decoder]) -> Decoder:
        decoders = {str(field.field_id): (field.name, result) for field, result in zip(struct.fields, field_results, strict=True)}
        return _nullable(lambda value: {decoders[key][0]: decoders[key][1](val) for key, val in value.items()})

    def field(self, field: NestedField, field_result: Decoder) -> Decoder:
        return field_result

    def list(self, list_type: ListType, element_result: Decoder) -> Decoder:
        return _nullable(lambda value: [element_result(element) for element in value])

    def map(self, map_type: MapType, key_result: Decoder, value_result: Decoder) -> Decoder:
        return _nullable(
            lambda value: {key_result(k): value_result(v) for k, v in zip(value["keys"], value["values"], strict=True)}
        )

    def primitive(self, primitive: PrimitiveType) -> Decoder:
        if isinstance(primitive, LongType):
            # The fixtures write long values as strings
            return _nullable(lambda value: from_json(primitive, int(value)))
        return _nullable(lambda value: from_json(primitive, value))


def _table_error(root: Path, entry: dict[str, Any]) -> str | None:
    table_dir = root / entry["name"]
    table = StaticTable.from_metadata(str(root / entry["metadata"]))
    table.io = _ReferenceTableFileIO(table_dir, table.location())
    decode_row = visit(Schema(*table.schema().fields, *METADATA_COLUMNS.values()), _DecodeJson())
    snapshots = json.loads((table_dir / "expected" / "scan.json").read_text())["snapshots"]
    if not snapshots:
        return "no snapshots"

    for snapshot in snapshots:
        snapshot_id = int(snapshot["snapshot-id"])
        expected_rows = [decode_row(row) for row in snapshot["rows"]]
        selected_fields = ("*", *(column for column in METADATA_COLUMNS if any(column in row for row in expected_rows)))
        scan = table.scan(snapshot_id=snapshot_id, selected_fields=selected_fields)
        # Rows are compared as multisets, and map entries as sets
        missing_rows = expected_rows
        unexpected_rows = []
        for row in scan.to_arrow().to_pylist(maps_as_pydicts="strict"):
            if row in missing_rows:
                missing_rows.remove(row)
            else:
                unexpected_rows.append(row)
        if missing_rows or unexpected_rows:
            return f"snapshot {snapshot_id} is missing {missing_rows} and returned unexpected {unexpected_rows}"
    return None


def test_reference_tables() -> None:
    root = Path(os.environ["ICEBERG_VERIFICATION_DIR"]) / "reference-tables"
    entries = json.loads((root / "index.json").read_text())["tables"]
    assert entries, "No tables"
    errors = {}
    for entry in entries:
        try:
            error = _table_error(root, entry)
        except Exception as e:
            error = f"raised {e!r}"
        if error:
            errors[entry["name"]] = error

    assert {name: error for name, error in errors.items() if name not in UNSUPPORTED} == {}
    assert UNSUPPORTED - errors.keys() == set(), "Remove passing tables from UNSUPPORTED"
