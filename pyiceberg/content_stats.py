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
"""Field IDs and types of the v4 `content_stats` struct.

https://iceberg.apache.org/spec/#content-stats
"""

from __future__ import annotations

import builtins
import itertools
from collections.abc import Callable, Iterable

from pyiceberg.schema import PreOrderSchemaVisitor, Schema, pre_order_visit
from pyiceberg.table.metadata_columns import LAST_UPDATED_SEQUENCE_NUMBER, ROW_ID
from pyiceberg.types import (
    BinaryType,
    DoubleType,
    FloatType,
    GeographyType,
    GeometryType,
    IcebergType,
    ListType,
    LongType,
    MapType,
    NestedField,
    PrimitiveType,
    StringType,
    StructType,
)

_NUM_RESERVED_FIELD_STATS_IDS = 200
_METADATA_STATS_RANGE_START = 9_000
_CONTENT_STATS_RANGE_START = 10_000
_CONTENT_STATS_RANGE_END = 200_000_000  # exclusive
# Field IDs at or above this end have stats IDs at or above _CONTENT_STATS_RANGE_END
_DATA_FIELD_ID_END = 999_950  # exclusive

_LAST_UPDATED_SEQUENCE_NUMBER_BASE_ID = 9_000
_ROW_ID_BASE_ID = 9_200
_LAST_UPDATED_TIMESTAMP_BASE_ID = 9_400
# `_last_updated_timestamp` is not a metadata column yet
LAST_UPDATED_TIMESTAMP_FIELD_ID = 2147483538

LOWER_BOUND_OFFSET = 1
UPPER_BOUND_OFFSET = 2
VALUE_COUNT_OFFSET = 3
NULL_VALUE_COUNT_OFFSET = 4
NAN_VALUE_COUNT_OFFSET = 5
TOTAL_BYTES_OFFSET = 6

GEO_LOWER_X_OFFSET = 10
GEO_LOWER_Y_OFFSET = 11
GEO_LOWER_Z_OFFSET = 12
GEO_LOWER_M_OFFSET = 13

GEO_UPPER_X_OFFSET = 14
GEO_UPPER_Y_OFFSET = 15
GEO_UPPER_Z_OFFSET = 16
GEO_UPPER_M_OFFSET = 17

_METADATA_FIELD_ID_TO_BASE_ID = {
    LAST_UPDATED_SEQUENCE_NUMBER.field_id: _LAST_UPDATED_SEQUENCE_NUMBER_BASE_ID,
    ROW_ID.field_id: _ROW_ID_BASE_ID,
    LAST_UPDATED_TIMESTAMP_FIELD_ID: _LAST_UPDATED_TIMESTAMP_BASE_ID,
}


def stats_base_id(field_id: int) -> int | None:
    """Return the ID of the stats struct for a table field, or None if its stats can't be stored."""
    if 0 <= field_id < _DATA_FIELD_ID_END:
        return _CONTENT_STATS_RANGE_START + _NUM_RESERVED_FIELD_STATS_IDS * field_id
    return _METADATA_FIELD_ID_TO_BASE_ID.get(field_id)


def _check_stats_id(stats_id: int) -> None:
    if not _METADATA_STATS_RANGE_START <= stats_id < _CONTENT_STATS_RANGE_END:
        raise ValueError(f"Invalid stats field ID: {stats_id}")


def stats_field_id(stats_id: int) -> int:
    """Return the ID of the table field that a stats struct or a field in it belongs to."""
    _check_stats_id(stats_id)
    if stats_id < _CONTENT_STATS_RANGE_START:
        for field_id, base_id in _METADATA_FIELD_ID_TO_BASE_ID.items():
            if base_id <= stats_id < base_id + _NUM_RESERVED_FIELD_STATS_IDS:
                return field_id
        raise NotImplementedError(f"Unsupported metadata stats field ID: {stats_id}")
    return (stats_id - _CONTENT_STATS_RANGE_START) // _NUM_RESERVED_FIELD_STATS_IDS


def stats_offset(stats_id: int) -> int:
    """Return the offset of a stats field ID within its stats struct, or 0 for the stats struct itself."""
    _check_stats_id(stats_id)
    return stats_id % _NUM_RESERVED_FIELD_STATS_IDS


def _geo_lower_bound(base_id: int) -> StructType:
    return StructType(
        NestedField(
            base_id + GEO_LOWER_X_OFFSET, "x", DoubleType(), required=True, doc="Bounding box westernmost/xmin; [-180..180]"
        ),
        NestedField(
            base_id + GEO_LOWER_Y_OFFSET, "y", DoubleType(), required=True, doc="Bounding box southernmost/ymin; [-90..90]"
        ),
        NestedField(base_id + GEO_LOWER_Z_OFFSET, "z", DoubleType(), required=False, doc="Bounding box zmin"),
        NestedField(base_id + GEO_LOWER_M_OFFSET, "m", DoubleType(), required=False, doc="Bounding box mmin"),
    )


def _geo_upper_bound(base_id: int) -> StructType:
    return StructType(
        NestedField(
            base_id + GEO_UPPER_X_OFFSET, "x", DoubleType(), required=True, doc="Bounding box easternmost/xmax; [-180..180]"
        ),
        NestedField(
            base_id + GEO_UPPER_Y_OFFSET, "y", DoubleType(), required=True, doc="Bounding box northernmost/ymax; [-90..90]"
        ),
        NestedField(base_id + GEO_UPPER_Z_OFFSET, "z", DoubleType(), required=False, doc="Bounding box zmax"),
        NestedField(base_id + GEO_UPPER_M_OFFSET, "m", DoubleType(), required=False, doc="Bounding box mmax"),
    )


def _field_stats_struct(field_type: PrimitiveType, base_id: int) -> StructType:
    """Return the stats struct with every stat that a writer may store for the type."""
    is_geo = isinstance(field_type, (GeometryType, GeographyType))
    lower_type: IcebergType = _geo_lower_bound(base_id) if is_geo else field_type
    upper_type: IcebergType = _geo_upper_bound(base_id) if is_geo else field_type
    fields = [
        NestedField(base_id + LOWER_BOUND_OFFSET, "lower_bound", lower_type, required=False),
        NestedField(base_id + UPPER_BOUND_OFFSET, "upper_bound", upper_type, required=False),
        NestedField(
            base_id + VALUE_COUNT_OFFSET,
            "value_count",
            LongType(),
            required=False,
            doc="Number of values (including null and NaN)",
        ),
        # The spec only has it for optional fields, but Java writes it for every field
        NestedField(
            base_id + NULL_VALUE_COUNT_OFFSET, "null_value_count", LongType(), required=False, doc="Number of null values"
        ),
    ]
    if isinstance(field_type, (FloatType, DoubleType)):
        fields.append(
            NestedField(
                base_id + NAN_VALUE_COUNT_OFFSET, "nan_value_count", LongType(), required=False, doc="Number of NaN values"
            )
        )
    if is_geo or isinstance(field_type, (StringType, BinaryType)):
        fields.append(NestedField(base_id + TOTAL_BYTES_OFFSET, "total_bytes", LongType(), required=False))
    return StructType(*fields)


class _ReadStatsFields(PreOrderSchemaVisitor[list[NestedField]]):
    """Collect the stats structs of the selected fields that are not in a list or map."""

    _field_ids: set[int]
    _path: builtins.list[str]
    _field: NestedField | None
    _names: set[str]

    def __init__(self, field_ids: set[int]) -> None:
        self._field_ids = field_ids
        self._path = []
        self._field = None
        self._names = set()

    def schema(self, schema: Schema, struct_result: Callable[[], builtins.list[NestedField]]) -> builtins.list[NestedField]:
        return struct_result()

    def struct(
        self, struct: StructType, field_results: builtins.list[Callable[[], builtins.list[NestedField]]]
    ) -> builtins.list[NestedField]:
        return list(itertools.chain.from_iterable(result() for result in field_results))

    def field(self, field: NestedField, field_result: Callable[[], builtins.list[NestedField]]) -> builtins.list[NestedField]:
        self._field = field
        self._path.append(field.name)
        result = field_result()
        self._path.pop()
        return result

    # A list or map may hold many values per row
    def list(self, list_type: ListType, element_result: Callable[[], builtins.list[NestedField]]) -> builtins.list[NestedField]:
        return []

    def map(
        self,
        map_type: MapType,
        key_result: Callable[[], builtins.list[NestedField]],
        value_result: Callable[[], builtins.list[NestedField]],
    ) -> builtins.list[NestedField]:
        return []

    def primitive(self, primitive: PrimitiveType) -> builtins.list[NestedField]:
        if self._field is None or self._field.field_id not in self._field_ids:
            return []
        if (base_id := stats_base_id(self._field.field_id)) is None:
            return []
        # Names are informational, since stats are resolved by ID
        name = "_".join(self._path)
        if name in self._names:
            name = f"{name}_{self._field.field_id}"
        self._names.add(name)
        return [NestedField(base_id, name, _field_stats_struct(primitive, base_id), required=False)]


def stats_read_type(schema: Schema, field_ids: Iterable[int]) -> StructType:
    """Return the `content_stats` struct to read the stats of the given table fields.

    Field IDs that are not in the schema, or whose stats can't be stored, are ignored.
    """
    return StructType(*pre_order_visit(schema, _ReadStatsFields(set(field_ids))))
