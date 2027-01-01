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
import pytest

from pyiceberg.content_stats import (
    _DATA_FIELD_ID_END,
    LAST_UPDATED_TIMESTAMP_FIELD_ID,
    stats_base_id,
    stats_field_id,
    stats_offset,
    stats_read_type,
)
from pyiceberg.schema import Schema
from pyiceberg.table.metadata_columns import LAST_UPDATED_SEQUENCE_NUMBER, ROW_ID
from pyiceberg.types import (
    BinaryType,
    DoubleType,
    FloatType,
    GeographyType,
    GeometryType,
    IntegerType,
    ListType,
    LongType,
    MapType,
    NestedField,
    StringType,
    StructType,
)


def test_stats_ids() -> None:
    for field_id, base_id in [
        (0, 10_000),
        (2, 10_400),
        (_DATA_FIELD_ID_END - 1, 199_999_800),
        (LAST_UPDATED_SEQUENCE_NUMBER.field_id, 9_000),
        (ROW_ID.field_id, 9_200),
        (LAST_UPDATED_TIMESTAMP_FIELD_ID, 9_400),
    ]:
        assert stats_base_id(field_id) == base_id
        for offset in range(200):
            assert stats_field_id(base_id + offset) == field_id
            assert stats_offset(base_id + offset) == offset


def test_stats_ids_out_of_range() -> None:
    for field_id in [-1, _DATA_FIELD_ID_END, LAST_UPDATED_TIMESTAMP_FIELD_ID - 1]:
        assert stats_base_id(field_id) is None

    for stats_id in [-1, 8_999, 200_000_000]:
        with pytest.raises(ValueError, match=f"Invalid stats field ID: {stats_id}"):
            stats_field_id(stats_id)
        with pytest.raises(ValueError, match=f"Invalid stats field ID: {stats_id}"):
            stats_offset(stats_id)

    # the rest of the metadata range isn't assigned to a reserved field
    for stats_id in [9_600, 9_999]:
        with pytest.raises(NotImplementedError, match=f"Unsupported metadata stats field ID: {stats_id}"):
            stats_field_id(stats_id)


def test_stats_read_type_spec_example() -> None:
    schema = Schema(
        NestedField(2, "id", IntegerType(), required=True),
        NestedField(3, "data", StringType(), required=False),
    )

    assert stats_read_type(schema, [2, 3]) == StructType(
        NestedField(
            10_400,
            "id",
            StructType(
                NestedField(10_401, "lower_bound", IntegerType(), required=False),
                NestedField(10_402, "upper_bound", IntegerType(), required=False),
                NestedField(10_403, "value_count", LongType(), required=False, doc="Number of values (including null and NaN)"),
                # also read for required fields, since Java writes it
                NestedField(10_404, "null_value_count", LongType(), required=False, doc="Number of null values"),
            ),
            required=False,
        ),
        NestedField(
            10_600,
            "data",
            StructType(
                NestedField(10_601, "lower_bound", StringType(), required=False),
                NestedField(10_602, "upper_bound", StringType(), required=False),
                NestedField(10_603, "value_count", LongType(), required=False, doc="Number of values (including null and NaN)"),
                NestedField(10_604, "null_value_count", LongType(), required=False, doc="Number of null values"),
                NestedField(10_606, "total_bytes", LongType(), required=False),
            ),
            required=False,
        ),
    )


def test_stats_read_type_geo_spec_example() -> None:
    for geo_type in [GeometryType(), GeographyType()]:
        schema = Schema(NestedField(4, "location", geo_type, required=False))

        assert stats_read_type(schema, [4]) == StructType(
            NestedField(
                10_800,
                "location",
                StructType(
                    NestedField(
                        10_801,
                        "lower_bound",
                        StructType(
                            NestedField(
                                10_810, "x", DoubleType(), required=True, doc="Bounding box westernmost/xmin; [-180..180]"
                            ),
                            NestedField(
                                10_811, "y", DoubleType(), required=True, doc="Bounding box southernmost/ymin; [-90..90]"
                            ),
                            NestedField(10_812, "z", DoubleType(), required=False, doc="Bounding box zmin"),
                            NestedField(10_813, "m", DoubleType(), required=False, doc="Bounding box mmin"),
                        ),
                        required=False,
                    ),
                    NestedField(
                        10_802,
                        "upper_bound",
                        StructType(
                            NestedField(
                                10_814, "x", DoubleType(), required=True, doc="Bounding box easternmost/xmax; [-180..180]"
                            ),
                            NestedField(
                                10_815, "y", DoubleType(), required=True, doc="Bounding box northernmost/ymax; [-90..90]"
                            ),
                            NestedField(10_816, "z", DoubleType(), required=False, doc="Bounding box zmax"),
                            NestedField(10_817, "m", DoubleType(), required=False, doc="Bounding box mmax"),
                        ),
                        required=False,
                    ),
                    NestedField(
                        10_803, "value_count", LongType(), required=False, doc="Number of values (including null and NaN)"
                    ),
                    NestedField(10_804, "null_value_count", LongType(), required=False, doc="Number of null values"),
                    NestedField(10_806, "total_bytes", LongType(), required=False),
                ),
                required=False,
            ),
        )


def test_stats_read_type_stats_by_type() -> None:
    for field_type, offsets in [
        (IntegerType(), [1, 2, 3, 4]),
        (FloatType(), [1, 2, 3, 4, 5]),
        (DoubleType(), [1, 2, 3, 4, 5]),
        (StringType(), [1, 2, 3, 4, 6]),
        (BinaryType(), [1, 2, 3, 4, 6]),
    ]:
        stats_struct = stats_read_type(Schema(NestedField(1, "col", field_type, required=True)), [1]).fields[0].field_type
        assert isinstance(stats_struct, StructType)
        assert [field.field_id - 10_200 for field in stats_struct.fields] == offsets, field_type
        for field in stats_struct.fields[:2]:
            assert field.field_type == field_type


def test_stats_read_type_nested_fields() -> None:
    schema = Schema(
        NestedField(1, "id", LongType(), required=True),
        NestedField(
            2,
            "location",
            StructType(
                NestedField(3, "lat", FloatType(), required=True),
                NestedField(4, "long", FloatType(), required=True),
            ),
            required=False,
        ),
        NestedField(5, "values", ListType(6, IntegerType(), element_required=False), required=False),
        NestedField(
            7,
            "points",
            ListType(8, StructType(NestedField(9, "x", IntegerType(), required=True)), element_required=True),
            required=False,
        ),
        NestedField(10, "properties", MapType(11, StringType(), 12, StringType(), value_required=False), required=False),
    )

    # structs, lists, maps and fields in lists or maps have no stats, and unknown IDs are ignored
    read_type = stats_read_type(schema, range(1, 14))
    assert [(field.field_id, field.name) for field in read_type.fields] == [
        (10_200, "id"),
        (10_600, "location_lat"),
        (10_800, "location_long"),
    ]

    assert [field.field_id for field in stats_read_type(schema, [4, 4, 1]).fields] == [10_200, 10_800]
    assert stats_read_type(schema, []) == StructType()

    # flattened names may collide
    schema = Schema(
        NestedField(1, "a_b", IntegerType(), required=True),
        NestedField(2, "a", StructType(NestedField(3, "b", IntegerType(), required=True)), required=True),
    )
    assert [field.name for field in stats_read_type(schema, [1, 3]).fields] == ["a_b", "a_b_3"]


def test_stats_read_type_field_id_without_stats() -> None:
    schema = Schema(NestedField(_DATA_FIELD_ID_END, "id", LongType(), required=True))

    assert stats_read_type(schema, [_DATA_FIELD_ID_END]) == StructType()
