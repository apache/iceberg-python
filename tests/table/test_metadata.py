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

import io
import json
from copy import copy, deepcopy
from typing import Any
from unittest.mock import MagicMock, patch
from uuid import UUID

import pytest
from pydantic import ValidationError as PydanticValidationError

from pyiceberg.exceptions import ValidationError
from pyiceberg.io import load_file_io
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.serializers import FromByteStream
from pyiceberg.table import Table
from pyiceberg.table.metadata import (
    EncryptedKey,
    TableMetadataUtil,
    TableMetadataV1,
    TableMetadataV2,
    TableMetadataV3,
    TableMetadataV4,
    new_table_metadata,
)
from pyiceberg.table.refs import SnapshotRef, SnapshotRefType
from pyiceberg.table.sorting import UNSORTED_SORT_ORDER, NullOrder, SortDirection, SortField, SortOrder
from pyiceberg.table.update import (
    AddPartitionSpecUpdate,
    AddSchemaUpdate,
    SetCurrentSchemaUpdate,
    SetDefaultSpecUpdate,
    update_table_metadata,
)
from pyiceberg.transforms import BucketTransform, IdentityTransform, VoidTransform
from pyiceberg.typedef import UTF8
from pyiceberg.types import (
    BooleanType,
    FloatType,
    IntegerType,
    ListType,
    LongType,
    MapType,
    NestedField,
    PrimitiveType,
    StringType,
    StructType,
    TimestampNanoType,
    TimestamptzNanoType,
    UnknownType,
)


def test_from_dict_v1(example_table_metadata_v1: dict[str, Any]) -> None:
    """Test initialization of a TableMetadata instance from a dictionary"""
    TableMetadataUtil.parse_obj(example_table_metadata_v1)


def test_from_dict_v1_parse_raw(example_table_metadata_v1: dict[str, Any]) -> None:
    """Test initialization of a TableMetadata instance from a str"""
    TableMetadataUtil.parse_raw(json.dumps(example_table_metadata_v1))


def test_from_dict_v2(example_table_metadata_v2: dict[str, Any]) -> None:
    """Test initialization of a TableMetadata instance from a dictionary"""
    TableMetadataUtil.parse_obj(example_table_metadata_v2)


def test_from_dict_v2_parse_raw(example_table_metadata_v2: dict[str, Any]) -> None:
    """Test initialization of a TableMetadata instance from a str"""
    TableMetadataUtil.parse_raw(json.dumps(example_table_metadata_v2))


def test_from_byte_stream(example_table_metadata_v2: dict[str, Any]) -> None:
    """Test generating a TableMetadata instance from a file-like byte stream"""
    data = bytes(json.dumps(example_table_metadata_v2), encoding=UTF8)
    byte_stream = io.BytesIO(data)
    FromByteStream.table_metadata(byte_stream=byte_stream)


def test_v2_metadata_parsing(example_table_metadata_v2: dict[str, Any]) -> None:
    """Test retrieving values from a TableMetadata instance of version 2"""
    table_metadata = TableMetadataUtil.parse_obj(example_table_metadata_v2)

    assert table_metadata.format_version == 2
    assert table_metadata.table_uuid == UUID("9c12d441-03fe-4693-9a96-a0705ddf69c1")
    assert table_metadata.location == "s3://bucket/test/location"
    assert table_metadata.last_sequence_number == 34
    assert table_metadata.last_updated_ms == 1602638573590
    assert table_metadata.last_column_id == 3
    assert table_metadata.schemas[0].schema_id == 0
    assert table_metadata.current_schema_id == 1
    assert table_metadata.partition_specs[0].spec_id == 0
    assert table_metadata.default_spec_id == 0
    assert table_metadata.last_partition_id == 1000
    assert table_metadata.properties["read.split.target.size"] == "134217728"
    assert table_metadata.current_snapshot_id == 3055729675574597004
    assert table_metadata.snapshots[0].snapshot_id == 3051729675574597004
    assert table_metadata.snapshot_log[0].timestamp_ms == 1515100955770
    assert table_metadata.sort_orders[0].order_id == 3
    assert table_metadata.default_sort_order_id == 3


def test_v1_metadata_parsing_directly(example_table_metadata_v1: dict[str, Any]) -> None:
    """Test retrieving values from a TableMetadata instance of version 1"""
    table_metadata = TableMetadataV1(**example_table_metadata_v1)

    assert isinstance(table_metadata, TableMetadataV1)

    # The version 1 will automatically be bumped to version 2
    assert table_metadata.format_version == 1
    assert table_metadata.table_uuid == UUID("d20125c8-7284-442c-9aea-15fee620737c")
    assert table_metadata.location == "s3://bucket/test/location"
    assert table_metadata.last_updated_ms == 1602638573874
    assert table_metadata.last_column_id == 3
    assert table_metadata.schemas == [
        Schema(
            NestedField(field_id=1, name="x", field_type=LongType(), required=True),
            NestedField(field_id=2, name="y", field_type=LongType(), required=True, doc="comment"),
            NestedField(field_id=3, name="z", field_type=LongType(), required=True),
            identifier_field_ids=[],
        )
    ]
    assert table_metadata.schemas[0].schema_id == 0
    assert table_metadata.current_schema_id == 0
    assert table_metadata.partition_specs == [
        PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="x"))
    ]
    assert table_metadata.default_spec_id == 0
    assert table_metadata.last_partition_id == 1000
    assert table_metadata.current_snapshot_id is None
    assert table_metadata.default_sort_order_id == 0


def test_parsing_correct_types(example_table_metadata_v2: dict[str, Any]) -> None:
    table_metadata = TableMetadataV2(**example_table_metadata_v2)
    assert isinstance(table_metadata.schemas[0], Schema)
    assert isinstance(table_metadata.schemas[0].fields[0], NestedField)
    assert isinstance(table_metadata.schemas[0].fields[0].field_type, LongType)


def test_updating_metadata(example_table_metadata_v2: dict[str, Any]) -> None:
    """Test creating a new TableMetadata instance that's an updated version of
    an existing TableMetadata instance"""
    table_metadata = TableMetadataV2(**example_table_metadata_v2)

    new_schema = {
        "type": "struct",
        "schema-id": 1,
        "fields": [
            {"id": 1, "name": "foo", "required": True, "type": "string"},
            {"id": 2, "name": "bar", "required": True, "type": "string"},
            {"id": 3, "name": "baz", "required": True, "type": "string"},
        ],
    }

    mutable_table_metadata = table_metadata.model_dump()
    mutable_table_metadata["schemas"].append(new_schema)
    mutable_table_metadata["current-schema-id"] = 1

    table_metadata = TableMetadataV2(**mutable_table_metadata)

    assert table_metadata.current_schema_id == 1
    assert table_metadata.schemas[-1] == Schema(**new_schema)


def test_serialize_v1(example_table_metadata_v1: dict[str, Any]) -> None:
    table_metadata = TableMetadataV1(**example_table_metadata_v1)
    table_metadata_json = table_metadata.model_dump_json()
    expected = """{"location":"s3://bucket/test/location","table-uuid":"d20125c8-7284-442c-9aea-15fee620737c","last-updated-ms":1602638573874,"last-column-id":3,"schemas":[{"type":"struct","fields":[{"id":1,"name":"x","type":"long","required":true},{"id":2,"name":"y","type":"long","required":true,"doc":"comment"},{"id":3,"name":"z","type":"long","required":true}],"schema-id":0,"identifier-field-ids":[]}],"current-schema-id":0,"partition-specs":[{"spec-id":0,"fields":[{"source-id":1,"field-id":1000,"transform":"identity","name":"x"}]}],"default-spec-id":0,"last-partition-id":1000,"properties":{},"snapshots":[{"snapshot-id":1925,"timestamp-ms":1602638573822,"manifest-list":"s3://bucket/test/manifest-list"}],"snapshot-log":[],"metadata-log":[],"sort-orders":[{"order-id":0,"fields":[]}],"default-sort-order-id":0,"refs":{},"statistics":[],"partition-statistics":[],"format-version":1,"schema":{"type":"struct","fields":[{"id":1,"name":"x","type":"long","required":true},{"id":2,"name":"y","type":"long","required":true,"doc":"comment"},{"id":3,"name":"z","type":"long","required":true}],"schema-id":0,"identifier-field-ids":[]},"partition-spec":[{"source-id":1,"field-id":1000,"transform":"identity","name":"x"}]}"""
    assert table_metadata_json == expected


def test_serialize_v2(example_table_metadata_v2: dict[str, Any]) -> None:
    table_metadata = TableMetadataV2(**example_table_metadata_v2).model_dump_json()
    expected = """{"location":"s3://bucket/test/location","table-uuid":"9c12d441-03fe-4693-9a96-a0705ddf69c1","last-updated-ms":1602638573590,"last-column-id":3,"schemas":[{"type":"struct","fields":[{"id":1,"name":"x","type":"long","required":true}],"schema-id":0,"identifier-field-ids":[]},{"type":"struct","fields":[{"id":1,"name":"x","type":"long","required":true},{"id":2,"name":"y","type":"long","required":true,"doc":"comment"},{"id":3,"name":"z","type":"long","required":true}],"schema-id":1,"identifier-field-ids":[1,2]}],"current-schema-id":1,"partition-specs":[{"spec-id":0,"fields":[{"source-id":1,"field-id":1000,"transform":"identity","name":"x"}]}],"default-spec-id":0,"last-partition-id":1000,"properties":{"read.split.target.size":"134217728"},"current-snapshot-id":3055729675574597004,"snapshots":[{"snapshot-id":3051729675574597004,"sequence-number":0,"timestamp-ms":1515100955770,"manifest-list":"s3://a/b/1.avro","summary":{"operation":"append"}},{"snapshot-id":3055729675574597004,"parent-snapshot-id":3051729675574597004,"sequence-number":1,"timestamp-ms":1555100955770,"manifest-list":"s3://a/b/2.avro","summary":{"operation":"append"},"schema-id":1}],"snapshot-log":[{"snapshot-id":3051729675574597004,"timestamp-ms":1515100955770},{"snapshot-id":3055729675574597004,"timestamp-ms":1555100955770}],"metadata-log":[{"metadata-file":"s3://bucket/.../v1.json","timestamp-ms":1515100}],"sort-orders":[{"order-id":3,"fields":[{"source-id":2,"transform":"identity","direction":"asc","null-order":"nulls-first"},{"source-id":3,"transform":"bucket[4]","direction":"desc","null-order":"nulls-last"}]}],"default-sort-order-id":3,"refs":{"test":{"snapshot-id":3051729675574597004,"type":"tag","max-ref-age-ms":10000000},"main":{"snapshot-id":3055729675574597004,"type":"branch"}},"statistics":[],"partition-statistics":[],"format-version":2,"last-sequence-number":34}"""
    assert table_metadata == expected


def test_serialize_v3(example_table_metadata_v3: dict[str, Any]) -> None:
    table_metadata = TableMetadataV3(**example_table_metadata_v3).model_dump_json()
    expected = """{"location":"s3://bucket/test/location","table-uuid":"9c12d441-03fe-4693-9a96-a0705ddf69c1","last-updated-ms":1602638573590,"last-column-id":3,"schemas":[{"type":"struct","fields":[{"id":1,"name":"x","type":"long","required":true}],"schema-id":0,"identifier-field-ids":[]},{"type":"struct","fields":[{"id":1,"name":"x","type":"long","required":true},{"id":2,"name":"y","type":"long","required":true,"doc":"comment"},{"id":3,"name":"z","type":"long","required":true},{"id":4,"name":"u","type":"unknown","required":false},{"id":5,"name":"ns","type":"timestamp_ns","required":true},{"id":6,"name":"nstz","type":"timestamptz_ns","required":true}],"schema-id":1,"identifier-field-ids":[1,2]}],"current-schema-id":1,"partition-specs":[{"spec-id":0,"fields":[{"source-id":1,"field-id":1000,"transform":"identity","name":"x"}]}],"default-spec-id":0,"last-partition-id":1000,"properties":{"read.split.target.size":"134217728"},"current-snapshot-id":3055729675574597004,"snapshots":[{"snapshot-id":3051729675574597004,"sequence-number":0,"timestamp-ms":1515100955770,"manifest-list":"s3://a/b/1.avro","summary":{"operation":"append"}},{"snapshot-id":3055729675574597004,"parent-snapshot-id":3051729675574597004,"sequence-number":1,"timestamp-ms":1555100955770,"manifest-list":"s3://a/b/2.avro","summary":{"operation":"append"},"schema-id":1}],"snapshot-log":[{"snapshot-id":3051729675574597004,"timestamp-ms":1515100955770},{"snapshot-id":3055729675574597004,"timestamp-ms":1555100955770}],"metadata-log":[{"metadata-file":"s3://bucket/.../v1.json","timestamp-ms":1515100}],"sort-orders":[{"order-id":3,"fields":[{"source-id":2,"transform":"identity","direction":"asc","null-order":"nulls-first"},{"source-id":3,"transform":"bucket[4]","direction":"desc","null-order":"nulls-last"}]}],"default-sort-order-id":3,"refs":{"test":{"snapshot-id":3051729675574597004,"type":"tag","max-ref-age-ms":10000000},"main":{"snapshot-id":3055729675574597004,"type":"branch"}},"statistics":[],"partition-statistics":[],"format-version":3,"last-sequence-number":34,"next-row-id":1}"""
    assert table_metadata == expected


def test_serialize_v3_round_trip(example_table_metadata_v3: dict[str, Any]) -> None:
    table_metadata = TableMetadataV3(**example_table_metadata_v3)
    reparsed = TableMetadataV3(**json.loads(table_metadata.model_dump_json()))
    assert table_metadata == reparsed


def test_migrate_v1_schemas(example_table_metadata_v1: dict[str, Any]) -> None:
    table_metadata = TableMetadataV1(**example_table_metadata_v1)

    assert isinstance(table_metadata, TableMetadataV1)
    assert len(table_metadata.schemas) == 1
    assert table_metadata.schemas[0] == table_metadata.schema_


def test_migrate_v1_partition_specs(example_table_metadata_v1: dict[str, Any]) -> None:
    # Copy the example, and add a spec
    table_metadata = TableMetadataV1(**example_table_metadata_v1)
    assert isinstance(table_metadata, TableMetadataV1)
    assert len(table_metadata.partition_specs) == 1
    # Spec ID gets added automatically
    assert table_metadata.partition_specs == [
        PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="x")),
    ]


def test_v1_partition_fields_without_field_id(example_table_metadata_v1: dict[str, Any]) -> None:
    metadata = copy(example_table_metadata_v1)
    metadata["partition-spec"] = [
        {"name": "x", "transform": "identity", "source-id": 1},
        {"name": "y", "transform": "identity", "source-id": 2},
    ]
    metadata.pop("partition-specs", None)

    table_metadata = TableMetadataV1(**metadata)

    assert table_metadata.partition_specs == [
        PartitionSpec(
            PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="x"),
            PartitionField(source_id=2, field_id=1001, transform=IdentityTransform(), name="y"),
        )
    ]
    assert table_metadata.last_partition_id == 1001

    metadata["partition-specs"] = [
        {"spec-id": 0, "fields": [{"name": "x", "transform": "identity", "source-id": 1}]},
        {
            "spec-id": 1,
            "fields": [
                {"name": "x", "transform": "identity", "source-id": 1},
                {"name": "y", "transform": "identity", "source-id": 2},
            ],
        },
    ]

    table_metadata = TableMetadataV1(**metadata)

    assert [[field.field_id for field in spec.fields] for spec in table_metadata.partition_specs] == [[1000], [1000, 1001]]
    assert table_metadata.last_partition_id == 1001

    # A spec that mixes fields with and without ids is rejected, as in Java
    for fields in (
        [
            {"name": "x", "transform": "identity", "source-id": 1},
            {"name": "y", "transform": "identity", "source-id": 2, "field-id": 1000},
        ],
        [
            {"name": "x", "transform": "identity", "source-id": 1, "field-id": 1000},
            {"name": "y", "transform": "identity", "source-id": 2},
        ],
    ):
        metadata["partition-specs"] = [{"spec-id": 0, "fields": fields}]
        with pytest.raises(PydanticValidationError, match="Cannot parse spec with missing field IDs: 1 missing of 2 fields"):
            TableMetadataV1(**metadata)


def test_new_table_metadata_with_explicit_v1_format() -> None:
    schema = Schema(
        NestedField(field_id=10, name="foo", field_type=StringType(), required=False),
        NestedField(field_id=22, name="bar", field_type=IntegerType(), required=True),
        NestedField(field_id=33, name="baz", field_type=BooleanType(), required=False),
        schema_id=10,
        identifier_field_ids=[22],
    )

    partition_spec = PartitionSpec(
        PartitionField(source_id=22, field_id=1022, transform=IdentityTransform(), name="bar"), spec_id=10
    )

    sort_order = SortOrder(
        SortField(source_id=10, transform=IdentityTransform(), direction=SortDirection.ASC, null_order=NullOrder.NULLS_LAST),
        order_id=10,
    )

    actual = new_table_metadata(
        schema=schema,
        partition_spec=partition_spec,
        sort_order=sort_order,
        location="s3://some_v1_location/",
        properties={"format-version": "1"},
    )

    expected_schema = Schema(
        NestedField(field_id=1, name="foo", field_type=StringType(), required=False),
        NestedField(field_id=2, name="bar", field_type=IntegerType(), required=True),
        NestedField(field_id=3, name="baz", field_type=BooleanType(), required=False),
        schema_id=0,
        identifier_field_ids=[2],
    )

    expected_spec = PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="bar"))

    expected_sort_order = SortOrder(
        SortField(source_id=1, transform=IdentityTransform(), direction=SortDirection.ASC, null_order=NullOrder.NULLS_LAST),
        order_id=1,
    )

    expected = TableMetadataV1(
        location="s3://some_v1_location/",
        table_uuid=actual.table_uuid,
        last_updated_ms=actual.last_updated_ms,
        last_column_id=3,
        schemas=[expected_schema],
        schema_=expected_schema,
        current_schema_id=0,
        partition_spec=[field.model_dump() for field in expected_spec.fields],
        partition_specs=[expected_spec],
        default_spec_id=0,
        last_partition_id=1000,
        properties={},
        current_snapshot_id=None,
        snapshots=[],
        snapshot_log=[],
        metadata_log=[],
        sort_orders=[expected_sort_order],
        default_sort_order_id=1,
        refs={},
        format_version=1,
    )

    assert actual.model_dump() == expected.model_dump()
    assert actual.schemas == [expected_schema]
    assert actual.partition_specs == [expected_spec]
    assert actual.sort_orders == [expected_sort_order]


def test_new_table_metadata_does_not_change_properties() -> None:
    properties = {"format-version": "1", "owner": "etl"}
    metadata = new_table_metadata(
        schema=Schema(), partition_spec=PartitionSpec(), sort_order=SortOrder(), location="s3://bucket", properties=properties
    )
    assert (metadata.format_version, metadata.properties) == (1, {"owner": "etl"})
    assert properties == {"format-version": "1", "owner": "etl"}


def test_invalid_format_version(example_table_metadata_v1: dict[str, Any]) -> None:
    """Test the exception when trying to load an unknown version"""

    example_table_metadata_v22 = copy(example_table_metadata_v1)
    example_table_metadata_v22["format-version"] = -1

    with pytest.raises(ValidationError) as exc_info:
        TableMetadataUtil.parse_raw(json.dumps(example_table_metadata_v22))

    assert "Input tag '-1' found using 'format_version'" in str(exc_info.value)


def test_current_schema_not_found() -> None:
    """Test that we raise an exception when the schema can't be found"""

    table_metadata_schema_not_found = {
        "format-version": 2,
        "table-uuid": "d20125c8-7284-442c-9aea-15fee620737c",
        "location": "s3://bucket/test/location",
        "last-updated-ms": 1602638573874,
        "last-column-id": 3,
        "schemas": [
            {"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "x", "required": True, "type": "long"}]},
            {
                "type": "struct",
                "schema-id": 1,
                "identifier-field-ids": [1, 2],
                "fields": [
                    {"id": 1, "name": "x", "required": True, "type": "long"},
                    {"id": 2, "name": "y", "required": True, "type": "long", "doc": "comment"},
                    {"id": 3, "name": "z", "required": True, "type": "long"},
                ],
            },
        ],
        "current-schema-id": 2,
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": [{"name": "x", "transform": "identity", "source-id": 1, "field-id": 1000}]}],
        "last-partition-id": 1000,
        "default-sort-order-id": 0,
        "properties": {},
        "current-snapshot-id": -1,
        "snapshots": [],
    }

    with pytest.raises(ValidationError) as exc_info:
        TableMetadataUtil.parse_raw(json.dumps(table_metadata_schema_not_found))

    assert "current-schema-id 2 can't be found in the schemas" in str(exc_info.value)


def test_sort_order_not_found() -> None:
    """Test that we raise an exception when the schema can't be found"""

    table_metadata_schema_not_found = {
        "format-version": 2,
        "table-uuid": "d20125c8-7284-442c-9aea-15fee620737c",
        "location": "s3://bucket/test/location",
        "last-updated-ms": 1602638573874,
        "last-column-id": 3,
        "schemas": [
            {
                "type": "struct",
                "schema-id": 0,
                "identifier-field-ids": [1, 2],
                "fields": [
                    {"id": 1, "name": "x", "required": True, "type": "long"},
                    {"id": 2, "name": "y", "required": True, "type": "long", "doc": "comment"},
                    {"id": 3, "name": "z", "required": True, "type": "long"},
                ],
            },
        ],
        "default-sort-order-id": 4,
        "sort-orders": [
            {
                "order-id": 3,
                "fields": [
                    {"transform": "identity", "source-id": 2, "direction": "asc", "null-order": "nulls-first"},
                    {"transform": "bucket[4]", "source-id": 3, "direction": "desc", "null-order": "nulls-last"},
                ],
            }
        ],
        "current-schema-id": 0,
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": [{"name": "x", "transform": "identity", "source-id": 1, "field-id": 1000}]}],
        "last-partition-id": 1000,
        "properties": {},
        "current-snapshot-id": -1,
        "snapshots": [],
    }

    with pytest.raises(ValidationError) as exc_info:
        TableMetadataUtil.parse_raw(json.dumps(table_metadata_schema_not_found))

    assert "default-sort-order-id 4 can't be found" in str(exc_info.value)


def test_sort_order_unsorted() -> None:
    """Test that we raise an exception when the schema can't be found"""

    table_metadata_schema_not_found = {
        "format-version": 2,
        "table-uuid": "d20125c8-7284-442c-9aea-15fee620737c",
        "location": "s3://bucket/test/location",
        "last-updated-ms": 1602638573874,
        "last-column-id": 3,
        "schemas": [
            {
                "type": "struct",
                "schema-id": 0,
                "identifier-field-ids": [1, 2],
                "fields": [
                    {"id": 1, "name": "x", "required": True, "type": "long"},
                    {"id": 2, "name": "y", "required": True, "type": "long", "doc": "comment"},
                    {"id": 3, "name": "z", "required": True, "type": "long"},
                ],
            },
        ],
        "default-sort-order-id": 0,
        "sort-orders": [],
        "current-schema-id": 0,
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": [{"name": "x", "transform": "identity", "source-id": 1, "field-id": 1000}]}],
        "last-partition-id": 1000,
        "properties": {},
        "current-snapshot-id": -1,
        "snapshots": [],
    }

    table_metadata = TableMetadataUtil.parse_raw(json.dumps(table_metadata_schema_not_found))

    # Most important here is that we correctly handle sort-order-id 0
    assert len(table_metadata.sort_orders) == 0


def test_invalid_partition_spec() -> None:
    table_metadata_spec_not_found = {
        "format-version": 2,
        "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
        "location": "s3://bucket/test/location",
        "last-sequence-number": 34,
        "last-updated-ms": 1602638573590,
        "last-column-id": 3,
        "current-schema-id": 1,
        "schemas": [
            {"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "x", "required": True, "type": "long"}]},
            {
                "type": "struct",
                "schema-id": 1,
                "identifier-field-ids": [1, 2],
                "fields": [
                    {"id": 1, "name": "x", "required": True, "type": "long"},
                    {"id": 2, "name": "y", "required": True, "type": "long", "doc": "comment"},
                    {"id": 3, "name": "z", "required": True, "type": "long"},
                ],
            },
        ],
        "sort-orders": [],
        "default-sort-order-id": 0,
        "default-spec-id": 1,
        "partition-specs": [{"spec-id": 0, "fields": [{"name": "x", "transform": "identity", "source-id": 1, "field-id": 1000}]}],
        "last-partition-id": 1000,
    }
    with pytest.raises(ValidationError) as exc_info:
        TableMetadataUtil.parse_raw(json.dumps(table_metadata_spec_not_found))

    assert "default-spec-id 1 can't be found" in str(exc_info.value)


def test_v1_writing_metadata(example_table_metadata_v1: dict[str, Any]) -> None:
    """
    https://iceberg.apache.org/spec/#version-2

    Writing v1 metadata:
        - Table metadata field last-sequence-number should not be written
    """

    table_metadata = TableMetadataV1(**example_table_metadata_v1)
    metadata_v1_json = table_metadata.model_dump_json()
    metadata_v1 = json.loads(metadata_v1_json)

    assert "last-sequence-number" not in metadata_v1


def test_v1_writes_current_schema_and_partition_spec(example_table_metadata_v1: dict[str, Any]) -> None:
    """
    https://iceberg.apache.org/spec/#table-metadata-fields

    Writing v1 metadata:
        - The deprecated schema and partition-spec fields must hold the current schema and partition spec
    """
    table_metadata = TableMetadataV1(**example_table_metadata_v1)
    new_schema = Schema(*table_metadata.schema().fields, NestedField(4, "w", LongType()), schema_id=1)
    new_spec = PartitionSpec(PartitionField(source_id=2, field_id=1001, transform=IdentityTransform(), name="y"), spec_id=1)

    updated_metadata = update_table_metadata(
        table_metadata,
        (
            AddSchemaUpdate(schema_=new_schema),
            SetCurrentSchemaUpdate(schema_id=-1),
            AddPartitionSpecUpdate(spec=new_spec),
            SetDefaultSpecUpdate(spec_id=-1),
        ),
    )
    metadata_v1 = json.loads(updated_metadata.model_dump_json())

    assert metadata_v1["current-schema-id"] == 1
    assert metadata_v1["schema"] == metadata_v1["schemas"][1]
    assert metadata_v1["default-spec-id"] == 1
    assert metadata_v1["partition-spec"] == metadata_v1["partition-specs"][1]["fields"]


def test_v1_metadata_for_v2(example_table_metadata_v1: dict[str, Any]) -> None:
    """
    https://iceberg.apache.org/spec/#version-2

    Reading v1 metadata for v2:
        - Table metadata field last-sequence-number must default to 0
    """

    table_metadata = TableMetadataV1(**example_table_metadata_v1).to_v2()

    assert table_metadata.last_sequence_number == 0


def test_v1_write_metadata_for_v2() -> None:
    """
    https://iceberg.apache.org/spec/#version-2

    Table metadata JSON:
        - last-sequence-number was added and is required; default to 0 when reading v1 metadata
        - table-uuid is now required
        - current-schema-id is now required
        - schemas is now required
        - partition-specs is now required
        - default-spec-id is now required
        - last-partition-id is now required
        - sort-orders is now required
        - default-sort-order-id is now required
        - schema is no longer required and should be omitted; use schemas and current-schema-id instead
        - partition-spec is no longer required and should be omitted; use partition-specs and default-spec-id instead
    """

    minimal_example_v1: dict[str, Any] = {
        "format-version": 1,
        "location": "s3://bucket/test/location",
        "last-updated-ms": 1602638573874,
        "last-column-id": 3,
        "schema": {
            "type": "struct",
            "fields": [
                {"id": 1, "name": "x", "required": True, "type": "long"},
                {"id": 2, "name": "y", "required": True, "type": "long", "doc": "comment"},
                {"id": 3, "name": "z", "required": True, "type": "long"},
            ],
        },
        "partition-spec": [{"name": "x", "transform": "identity", "source-id": 1, "field-id": 1000}],
        "properties": {},
        "current-snapshot-id": -1,
        "snapshots": [{"snapshot-id": 1925, "timestamp-ms": 1602638573822, "manifest-list": "s3://bucket/test/manifests"}],
    }

    table_metadata = TableMetadataV1(**minimal_example_v1).to_v2()
    metadata_v2_json = table_metadata.model_dump_json()
    metadata_v2 = json.loads(metadata_v2_json)

    assert metadata_v2["last-sequence-number"] == 0
    assert UUID(metadata_v2["table-uuid"]) is not None
    assert metadata_v2["current-schema-id"] == 0
    assert metadata_v2["schemas"] == [
        {
            "fields": [
                {"id": 1, "name": "x", "required": True, "type": "long"},
                {"doc": "comment", "id": 2, "name": "y", "required": True, "type": "long"},
                {"id": 3, "name": "z", "required": True, "type": "long"},
            ],
            "identifier-field-ids": [],
            "schema-id": 0,
            "type": "struct",
        }
    ]
    assert metadata_v2["partition-specs"] == [
        {
            "spec-id": 0,
            "fields": [{"name": "x", "transform": "identity", "source-id": 1, "field-id": 1000}],
        }
    ]
    assert metadata_v2["default-spec-id"] == 0
    assert metadata_v2["last-partition-id"] == 1000
    assert metadata_v2["sort-orders"] == [{"order-id": 0, "fields": []}]
    assert metadata_v2["default-sort-order-id"] == 0
    # Deprecated fields
    assert "schema" not in metadata_v2
    assert "partition-spec" not in metadata_v2


def test_v2_ref_creation(example_table_metadata_v2: dict[str, Any]) -> None:
    table_metadata = TableMetadataV2(**example_table_metadata_v2)
    assert table_metadata.refs == {
        "main": SnapshotRef(
            snapshot_id=3055729675574597004,
            snapshot_ref_type=SnapshotRefType.BRANCH,
            min_snapshots_to_keep=None,
            max_snapshot_age_ms=None,
            max_ref_age_ms=None,
        ),
        "test": SnapshotRef(
            snapshot_id=3051729675574597004,
            snapshot_ref_type=SnapshotRefType.TAG,
            min_snapshots_to_keep=None,
            max_snapshot_age_ms=None,
            max_ref_age_ms=10000000,
        ),
    }


def test_metadata_v1() -> None:
    valid_v1: dict[str, Any] = {
        "format-version": 1,
        "table-uuid": "bf289591-dcc0-4234-ad4f-5c3eed811a29",
        "location": "s3://tabular-wh-us-west-2-dev/8bcb0838-50fc-472d-9ddb-8feb89ef5f1e/bf289591-dcc0-4234-ad4f-5c3eed811a29",
        "last-updated-ms": 1657810967051,
        "last-column-id": 3,
        "schema": {
            "type": "struct",
            "schema-id": 0,
            "identifier-field-ids": [2],
            "fields": [
                {"id": 1, "name": "foo", "required": False, "type": "string"},
                {"id": 2, "name": "bar", "required": True, "type": "int"},
                {"id": 3, "name": "baz", "required": False, "type": "boolean"},
            ],
        },
        "current-schema-id": 0,
        "schemas": [
            {
                "type": "struct",
                "schema-id": 0,
                "identifier-field-ids": [2],
                "fields": [
                    {"id": 1, "name": "foo", "required": False, "type": "string"},
                    {"id": 2, "name": "bar", "required": True, "type": "int"},
                    {"id": 3, "name": "baz", "required": False, "type": "boolean"},
                ],
            }
        ],
        "partition-spec": [],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {
            "write.delete.parquet.compression-codec": "zstd",
            "write.metadata.compression-codec": "gzip",
            "write.summary.partition-limit": "100",
            "write.parquet.compression-codec": "zstd",
        },
        "current-snapshot-id": -1,
        "refs": {},
        "snapshots": [],
        "snapshot-log": [],
        "metadata-log": [],
    }
    TableMetadataV1(**valid_v1)


@patch("time.time", MagicMock(return_value=12345))
def test_make_metadata_fresh() -> None:
    schema = Schema(
        NestedField(field_id=10, name="foo", field_type=StringType(), required=False),
        NestedField(field_id=22, name="bar", field_type=IntegerType(), required=True),
        NestedField(field_id=33, name="baz", field_type=BooleanType(), required=False),
        NestedField(
            field_id=41,
            name="qux",
            field_type=ListType(element_id=56, element_type=StringType(), element_required=True),
            required=True,
        ),
        NestedField(
            field_id=6,
            name="quux",
            field_type=MapType(
                key_id=77,
                key_type=StringType(),
                value_id=88,
                value_type=MapType(key_id=91, key_type=StringType(), value_id=102, value_type=IntegerType(), value_required=True),
                value_required=True,
            ),
            required=True,
        ),
        NestedField(
            field_id=113,
            name="location",
            field_type=ListType(
                element_id=124,
                element_type=StructType(
                    NestedField(field_id=132, name="latitude", field_type=FloatType(), required=False),
                    NestedField(field_id=143, name="longitude", field_type=FloatType(), required=False),
                ),
                element_required=True,
            ),
            required=True,
        ),
        NestedField(
            field_id=155,
            name="person",
            field_type=StructType(
                NestedField(field_id=169, name="name", field_type=StringType(), required=False),
                NestedField(field_id=178, name="age", field_type=IntegerType(), required=True),
            ),
            required=False,
        ),
        schema_id=10,
        identifier_field_ids=[22],
    )

    partition_spec = PartitionSpec(
        PartitionField(source_id=22, field_id=1022, transform=IdentityTransform(), name="bar"), spec_id=10
    )

    sort_order = SortOrder(
        SortField(source_id=10, transform=IdentityTransform(), direction=SortDirection.ASC, null_order=NullOrder.NULLS_LAST),
        order_id=10,
    )

    actual = new_table_metadata(
        schema=schema, partition_spec=partition_spec, sort_order=sort_order, location="s3://", properties={}
    )

    expected = TableMetadataV2(
        location="s3://",
        table_uuid=actual.table_uuid,
        last_updated_ms=actual.last_updated_ms,
        last_column_id=17,
        schemas=[
            Schema(
                NestedField(field_id=1, name="foo", field_type=StringType(), required=False),
                NestedField(field_id=2, name="bar", field_type=IntegerType(), required=True),
                NestedField(field_id=3, name="baz", field_type=BooleanType(), required=False),
                NestedField(
                    field_id=4,
                    name="qux",
                    field_type=ListType(type="list", element_id=8, element_type=StringType(), element_required=True),
                    required=True,
                ),
                NestedField(
                    field_id=5,
                    name="quux",
                    field_type=MapType(
                        type="map",
                        key_id=9,
                        key_type=StringType(),
                        value_id=10,
                        value_type=MapType(
                            type="map",
                            key_id=11,
                            key_type=StringType(),
                            value_id=12,
                            value_type=IntegerType(),
                            value_required=True,
                        ),
                        value_required=True,
                    ),
                    required=True,
                ),
                NestedField(
                    field_id=6,
                    name="location",
                    field_type=ListType(
                        type="list",
                        element_id=13,
                        element_type=StructType(
                            NestedField(field_id=14, name="latitude", field_type=FloatType(), required=False),
                            NestedField(field_id=15, name="longitude", field_type=FloatType(), required=False),
                        ),
                        element_required=True,
                    ),
                    required=True,
                ),
                NestedField(
                    field_id=7,
                    name="person",
                    field_type=StructType(
                        NestedField(field_id=16, name="name", field_type=StringType(), required=False),
                        NestedField(field_id=17, name="age", field_type=IntegerType(), required=True),
                    ),
                    required=False,
                ),
                schema_id=0,
                identifier_field_ids=[2],
            )
        ],
        current_schema_id=0,
        partition_specs=[PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="bar"))],
        default_spec_id=0,
        last_partition_id=1000,
        properties={},
        current_snapshot_id=None,
        snapshots=[],
        snapshot_log=[],
        metadata_log=[],
        sort_orders=[
            SortOrder(
                SortField(
                    source_id=1, transform=IdentityTransform(), direction=SortDirection.ASC, null_order=NullOrder.NULLS_LAST
                ),
                order_id=1,
            )
        ],
        default_sort_order_id=1,
        refs={},
        format_version=2,
        last_sequence_number=0,
    )

    assert actual.model_dump() == expected.model_dump()


def test_new_table_metadata_with_v3_schema() -> None:
    schema = Schema(
        NestedField(field_id=10, name="foo", field_type=StringType(), required=False),
        NestedField(field_id=22, name="bar", field_type=IntegerType(), required=True),
        NestedField(field_id=33, name="baz", field_type=BooleanType(), required=False),
        NestedField(field_id=34, name="qux", field_type=TimestampNanoType(), required=False),
        NestedField(field_id=35, name="quux", field_type=TimestamptzNanoType(), required=False),
        schema_id=10,
        identifier_field_ids=[22],
    )

    partition_spec = PartitionSpec(
        PartitionField(source_id=22, field_id=1022, transform=IdentityTransform(), name="bar"), spec_id=10
    )

    sort_order = SortOrder(
        SortField(source_id=10, transform=IdentityTransform(), direction=SortDirection.ASC, null_order=NullOrder.NULLS_LAST),
        order_id=10,
    )

    actual = new_table_metadata(
        schema=schema,
        partition_spec=partition_spec,
        sort_order=sort_order,
        location="s3://some_v1_location/",
        properties={"format-version": "3"},
    )

    expected_schema = Schema(
        NestedField(field_id=1, name="foo", field_type=StringType(), required=False),
        NestedField(field_id=2, name="bar", field_type=IntegerType(), required=True),
        NestedField(field_id=3, name="baz", field_type=BooleanType(), required=False),
        NestedField(field_id=4, name="qux", field_type=TimestampNanoType(), required=False),
        NestedField(field_id=5, name="quux", field_type=TimestamptzNanoType(), required=False),
        schema_id=0,
        identifier_field_ids=[2],
    )

    expected_spec = PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="bar"))

    expected_sort_order = SortOrder(
        SortField(source_id=1, transform=IdentityTransform(), direction=SortDirection.ASC, null_order=NullOrder.NULLS_LAST),
        order_id=1,
    )

    expected = TableMetadataV3(
        location="s3://some_v1_location/",
        table_uuid=actual.table_uuid,
        last_updated_ms=actual.last_updated_ms,
        last_column_id=5,
        schemas=[expected_schema],
        schema_=expected_schema,
        current_schema_id=0,
        partition_spec=[field.model_dump() for field in expected_spec.fields],
        partition_specs=[expected_spec],
        default_spec_id=0,
        last_partition_id=1000,
        properties={},
        current_snapshot_id=None,
        snapshots=[],
        snapshot_log=[],
        metadata_log=[],
        sort_orders=[expected_sort_order],
        default_sort_order_id=1,
        refs={},
        format_version=3,
        next_row_id=0,
    )

    assert actual.model_dump() == expected.model_dump()
    assert json.loads(actual.model_dump_json())["next-row-id"] == 0
    assert actual.schemas == [expected_schema]
    assert actual.partition_specs == [expected_spec]
    assert actual.sort_orders == [expected_sort_order]


def test_construct_v3_metadata_defaults_next_row_id(example_table_metadata_v2: dict[str, Any]) -> None:
    """Upgrading V2 metadata to V3 via _construct_without_validation initializes next-row-id to 0."""
    v2_metadata = TableMetadataV2(**example_table_metadata_v2)
    upgraded = TableMetadataUtil._construct_without_validation(v2_metadata.model_copy(update={"format_version": 3}))

    assert isinstance(upgraded, TableMetadataV3)
    assert upgraded.next_row_id == 0
    assert json.loads(upgraded.model_dump_json())["next-row-id"] == 0


@pytest.mark.parametrize(
    "field_type",
    [
        TimestampNanoType(),
        TimestamptzNanoType(),
        UnknownType(),
    ],
)
def test_new_table_metadata_format_v2_with_v3_schema_fails(field_type: PrimitiveType) -> None:
    schema = Schema(
        NestedField(field_id=34, name="qux", field_type=field_type, required=False),
        schema_id=10,
    )

    partition_spec = PartitionSpec(
        PartitionField(source_id=34, field_id=1022, transform=IdentityTransform(), name="qux"), spec_id=10
    )

    sort_order = SortOrder(
        SortField(source_id=34, transform=IdentityTransform(), direction=SortDirection.ASC, null_order=NullOrder.NULLS_LAST),
        order_id=34,
    )

    with pytest.raises(ValueError, match=f"{field_type} is only supported in 3 or higher. Current format version is: 2"):
        new_table_metadata(
            schema=schema,
            partition_spec=partition_spec,
            sort_order=sort_order,
            location="s3://some_v1_location/",
            properties={"format-version": "2"},
        )


def test_new_table_metadata_with_duplicate_partition_name_fails() -> None:
    schema = Schema(
        NestedField(field_id=10, name="foo", field_type=StringType(), required=False),
        NestedField(field_id=22, name="bar", field_type=IntegerType(), required=False),
    )

    partition_spec = PartitionSpec(
        PartitionField(source_id=10, field_id=1000, transform=IdentityTransform(), name="part"),
        PartitionField(source_id=22, field_id=1001, transform=IdentityTransform(), name="part"),
    )

    with pytest.raises(ValueError, match="Partition name has to be unique: part"):
        new_table_metadata(
            schema=schema,
            partition_spec=partition_spec,
            sort_order=SortOrder(),
            location="s3://some_v1_location/",
            properties={"format-version": "2"},
        )


def test_encrypted_key_minimal() -> None:
    # Mirrors Java's TestEncryptedKeyParser, where the key metadata is base64 of b"key"
    key = EncryptedKey.model_validate_json('{"key-id": "a", "encrypted-key-metadata": "a2V5"}')

    assert key.key_id == "a"
    assert key.encrypted_key_metadata == b"key"
    assert key.encrypted_by_id is None
    assert key.properties == {}


def test_encrypted_key_full() -> None:
    key = EncryptedKey.model_validate_json(
        '{"key-id": "a", "encrypted-key-metadata": "a2V5", "encrypted-by-id": "b", "properties": {"test": "value"}}'
    )

    assert key.key_id == "a"
    assert key.encrypted_key_metadata == b"key"
    assert key.encrypted_by_id == "b"
    assert key.properties == {"test": "value"}


def test_encrypted_key_serialize() -> None:
    key = EncryptedKey(key_id="a", encrypted_key_metadata=b"key", encrypted_by_id="b", properties={"test": "value"})

    expected = '{"key-id":"a","encrypted-key-metadata":"a2V5","encrypted-by-id":"b","properties":{"test":"value"}}'
    assert key.model_dump_json() == expected


def test_encrypted_key_serialize_minimal() -> None:
    key = EncryptedKey(key_id="a", encrypted_key_metadata=b"key")

    assert key.model_dump_json() == '{"key-id":"a","encrypted-key-metadata":"a2V5","properties":{}}'


@pytest.mark.parametrize(
    "payload, missing",
    [
        ('{"encrypted-key-metadata": "a2V5"}', "key-id"),
        ('{"key-id": "a"}', "encrypted-key-metadata"),
    ],
)
def test_encrypted_key_missing_required_field(payload: str, missing: str) -> None:
    with pytest.raises(PydanticValidationError) as exc_info:
        EncryptedKey.model_validate_json(payload)

    assert missing in str(exc_info.value)


@pytest.mark.parametrize(
    "encrypted_key_metadata",
    [
        "a2V*5",  # character outside the base64 alphabet
        "a2V5=extra",
        "a2V",  # incorrect padding
        "not base64",
    ],
)
def test_encrypted_key_malformed_base64(encrypted_key_metadata: str) -> None:
    with pytest.raises(PydanticValidationError, match="encrypted-key-metadata"):
        EncryptedKey.model_validate({"key-id": "a", "encrypted-key-metadata": encrypted_key_metadata})


def test_v3_metadata_parsing_encryption_keys(example_table_metadata_v3: dict[str, Any]) -> None:
    metadata = {
        **example_table_metadata_v3,
        "encryption-keys": [
            {
                "key-id": "table-key-1",
                "encrypted-key-metadata": "a2V5",
                "encrypted-by-id": "external-key-1",
                "properties": {"a": "b"},
            },
            {"key-id": "table-key-2", "encrypted-key-metadata": "a2V5", "encrypted-by-id": "table-key-1"},
        ],
        "snapshots": [
            {**snapshot, "key-id": "table-key-2"} if snapshot["snapshot-id"] == 3055729675574597004 else snapshot
            for snapshot in example_table_metadata_v3["snapshots"]
        ],
    }

    table_metadata = TableMetadataUtil.parse_obj(metadata)

    assert isinstance(table_metadata, TableMetadataV3)
    assert [key.key_id for key in table_metadata.encryption_keys] == ["table-key-1", "table-key-2"]
    assert table_metadata.encryption_keys[0].encrypted_key_metadata == b"key"
    assert table_metadata.encryption_keys[0].properties == {"a": "b"}
    assert table_metadata.encryption_keys[1].encrypted_by_id == "table-key-1"

    current_snapshot = table_metadata.snapshot_by_id(3055729675574597004)
    assert current_snapshot is not None
    assert current_snapshot.key_id == "table-key-2"


def test_v3_metadata_without_encryption_keys(example_table_metadata_v3: dict[str, Any]) -> None:
    table_metadata = TableMetadataUtil.parse_obj(example_table_metadata_v3)

    assert isinstance(table_metadata, TableMetadataV3)
    assert table_metadata.encryption_keys == []
    for snapshot in table_metadata.snapshots:
        assert snapshot.key_id is None

    assert "encryption-keys" not in table_metadata.model_dump(mode="json")


def test_v3_metadata_with_encryption_keys_serializes_them(example_table_metadata_v3: dict[str, Any]) -> None:
    table_metadata = TableMetadataUtil.parse_obj(
        {**example_table_metadata_v3, "encryption-keys": [{"key-id": "a", "encrypted-key-metadata": "a2V5"}]}
    )

    assert table_metadata.model_dump(mode="json")["encryption-keys"] == [
        {"key-id": "a", "encrypted-key-metadata": "a2V5", "properties": {}}
    ]


def test_v3_metadata_encryption_keys_round_trip_through_json(example_table_metadata_v3: dict[str, Any]) -> None:
    encryption_keys = [
        {"key-id": "table-key-1", "encrypted-key-metadata": "a2V5", "properties": {"a": "b"}},
        {"key-id": "table-key-2", "encrypted-key-metadata": "a2V5", "encrypted-by-id": "table-key-1"},
    ]
    table_metadata = TableMetadataUtil.parse_obj({**example_table_metadata_v3, "encryption-keys": encryption_keys})

    serialized = table_metadata.model_dump_json()
    assert json.loads(serialized)["encryption-keys"] == [
        {"key-id": "table-key-1", "encrypted-key-metadata": "a2V5", "properties": {"a": "b"}},
        {"key-id": "table-key-2", "encrypted-key-metadata": "a2V5", "encrypted-by-id": "table-key-1", "properties": {}},
    ]
    assert TableMetadataUtil.parse_raw(serialized) == table_metadata


def test_specs_struct_resolves_dropped_partition_source_from_historical_schemas() -> None:
    initial_schema = Schema(
        NestedField(1, "id", LongType()),
        NestedField(2, "p", StringType()),
        NestedField(3, "v", IntegerType()),
        schema_id=0,
    )
    promoted_schema = Schema(
        NestedField(1, "id", LongType()),
        NestedField(2, "p", StringType()),
        NestedField(3, "v", LongType()),
        schema_id=1,
    )
    dropped_schema = Schema(NestedField(1, "id", LongType()), schema_id=2)

    spec_p = PartitionSpec(PartitionField(2, 1000, IdentityTransform(), "p"), spec_id=0)
    spec_v = PartitionSpec(PartitionField(3, 1001, IdentityTransform(), "v"), spec_id=1)

    table_metadata = TableMetadataV2(
        location="s3://bucket/test/location",
        schemas=[initial_schema, promoted_schema, dropped_schema],
        current_schema_id=2,
        partition_specs=[spec_p, spec_v, PartitionSpec(spec_id=2)],
        default_spec_id=2,
        last_column_id=3,
        last_partition_id=1001,
    )

    assert table_metadata.specs_struct() == StructType(
        NestedField(1000, "p", StringType(), required=False),
        NestedField(1001, "v", LongType(), required=False),
    )


@pytest.mark.parametrize(
    ("spec_names", "expected_names"),
    [
        # The later field reuses the name of the removed one
        ([{1000: "p"}, {1001: "p"}], ["p_1000", "p"]),
        ([{1000: "p"}, {1001: "p"}, {1002: "p"}], ["p_1000", "p_1001", "p"]),
        # The field that takes the name has the lower field ID
        ([{1000: "p", 1001: "q"}, {1000: "q"}], ["q", "q_1001"]),
        # The name is free again after the later field is renamed
        ([{1000: "p"}, {1001: "p"}, {1001: "q"}], ["p", "q"]),
        # Another field already has the new name
        ([{1000: "p", 1002: "p_1000"}, {1001: "p", 1002: "p_1000"}], ["p_1000_1000", "p", "p_1000"]),
    ],
)
def test_specs_struct_reused_partition_field_name(spec_names: list[dict[int, str]], expected_names: list[str]) -> None:
    table_metadata = TableMetadataV2(
        location="s3://bucket/test/location",
        schemas=[Schema(*[NestedField(i, f"c{i}", StringType()) for i in range(3)], schema_id=0)],
        current_schema_id=0,
        partition_specs=[
            PartitionSpec(
                *[PartitionField(field_id - 1000, field_id, IdentityTransform(), name) for field_id, name in names.items()],
                spec_id=spec_id,
            )
            for spec_id, names in enumerate(spec_names)
        ],
        default_spec_id=len(spec_names) - 1,
        last_column_id=2,
        last_partition_id=1002,
    )

    assert [field.name for field in table_metadata.specs_struct().fields] == expected_names
    # A struct of a single spec keeps the names of that spec
    for spec_id, names in enumerate(spec_names):
        assert {field.field_id: field.name for field in table_metadata.specs_struct([spec_id]).fields} == names


def test_specs_struct_keeps_type_of_removed_field_on_v1_table() -> None:
    schema = Schema(NestedField(1, "a", StringType()), NestedField(2, "b", StringType()), schema_id=0)
    table_metadata = TableMetadataV1(
        location="s3://bucket/test/location",
        schema=schema,
        schemas=[schema],
        current_schema_id=0,
        partition_specs=[
            PartitionSpec(PartitionField(1, 1000, IdentityTransform(), "a"), spec_id=0),
            PartitionSpec(PartitionField(1, 1000, BucketTransform(4), "a_bucket"), spec_id=1),
            PartitionSpec(
                PartitionField(1, 1000, VoidTransform(), "a_renamed"),
                PartitionField(2, 1001, VoidTransform(), "b_void"),
                spec_id=2,
            ),
        ],
        default_spec_id=2,
        last_column_id=2,
        last_partition_id=1001,
    )

    # The type also comes from the earlier specs if only the last one is selected
    for spec_ids in (None, [2]):
        assert table_metadata.specs_struct(spec_ids) == StructType(
            NestedField(1000, "a_renamed", IntegerType(), required=False),
            NestedField(1001, "b_void", StringType(), required=False),
        )
    # The selected specs come first
    assert table_metadata.specs_struct([0]) == StructType(NestedField(1000, "a", StringType(), required=False))
    assert table_metadata.specs_struct([0, 2]) == StructType(
        NestedField(1000, "a_renamed", StringType(), required=False),
        NestedField(1001, "b_void", StringType(), required=False),
    )


def test_specs_struct_falls_back_to_unknown_when_source_missing_from_all_schemas() -> None:
    table_metadata = TableMetadataV2(
        location="s3://bucket/test/location",
        schemas=[Schema(NestedField(1, "id", LongType()), schema_id=0)],
        current_schema_id=0,
        partition_specs=[PartitionSpec(PartitionField(2, 1000, IdentityTransform(), "p"), spec_id=0)],
        default_spec_id=0,
        last_column_id=2,
        last_partition_id=1000,
    )

    assert table_metadata.specs_struct() == StructType(
        NestedField(1000, "p", UnknownType(), required=False),
    )


@pytest.mark.parametrize("example_fixture", ["example_table_metadata_v2", "example_table_metadata_v3"])
def test_snapshot_sequence_number_greater_than_last_sequence_number(example_fixture: str, request: pytest.FixtureRequest) -> None:
    metadata = deepcopy(request.getfixturevalue(example_fixture))
    metadata["snapshots"][-1]["sequence-number"] = metadata["last-sequence-number"] + 1

    with pytest.raises(ValidationError, match="Invalid snapshot with sequence number 35 greater than last sequence number 34"):
        TableMetadataUtil.parse_raw(json.dumps(metadata))


@pytest.mark.parametrize("example_fixture", ["example_table_metadata_v2", "example_table_metadata_v3"])
def test_snapshot_sequence_number_equal_to_last_sequence_number(example_fixture: str, request: pytest.FixtureRequest) -> None:
    metadata = deepcopy(request.getfixturevalue(example_fixture))
    metadata["snapshots"][-1]["sequence-number"] = metadata["last-sequence-number"]

    assert TableMetadataUtil.parse_raw(json.dumps(metadata)).snapshots[-1].sequence_number == 34


@pytest.mark.parametrize("example_fixture", ["example_table_metadata_v2", "example_table_metadata_v3"])
def test_main_branch_matches_current_snapshot(example_fixture: str, request: pytest.FixtureRequest) -> None:
    metadata = deepcopy(request.getfixturevalue(example_fixture))
    current_snapshot_id = metadata["current-snapshot-id"]
    metadata["refs"]["main"] = {"snapshot-id": current_snapshot_id, "type": "branch"}

    assert TableMetadataUtil.parse_raw(json.dumps(metadata)).refs["main"].snapshot_id == current_snapshot_id


@pytest.mark.parametrize("example_fixture", ["example_table_metadata_v2", "example_table_metadata_v3"])
def test_main_branch_does_not_match_current_snapshot(example_fixture: str, request: pytest.FixtureRequest) -> None:
    metadata = deepcopy(request.getfixturevalue(example_fixture))
    other_snapshot_id = metadata["snapshots"][0]["snapshot-id"]
    assert other_snapshot_id != metadata["current-snapshot-id"]
    metadata["refs"]["main"] = {"snapshot-id": other_snapshot_id, "type": "branch"}

    with pytest.raises(
        ValidationError,
        match=f"Current snapshot ID does not match main branch \\({metadata['current-snapshot-id']} != {other_snapshot_id}\\)",
    ):
        TableMetadataUtil.parse_raw(json.dumps(metadata))


@pytest.mark.parametrize("example_fixture", ["example_table_metadata_v2", "example_table_metadata_v3"])
def test_main_branch_without_current_snapshot(example_fixture: str, request: pytest.FixtureRequest) -> None:
    metadata = deepcopy(request.getfixturevalue(example_fixture))
    metadata["refs"]["main"] = {"snapshot-id": metadata["current-snapshot-id"], "type": "branch"}
    metadata["current-snapshot-id"] = -1

    with pytest.raises(ValidationError, match="Current snapshot is not set, but main branch exists"):
        TableMetadataUtil.parse_raw(json.dumps(metadata))


def test_v1_snapshots_without_sequence_number(example_table_metadata_v1: dict[str, Any]) -> None:
    metadata = deepcopy(example_table_metadata_v1)
    for snapshot in metadata["snapshots"]:
        snapshot.pop("sequence-number", None)

    assert len(TableMetadataUtil.parse_raw(json.dumps(metadata)).snapshots) == len(metadata["snapshots"])


def test_v1_sort_orders_default_and_model_construct(example_table_metadata_v1: dict[str, Any]) -> None:
    assert TableMetadataV1.model_construct(last_column_id=-1, schema=Schema()).sort_orders == []

    overrides: tuple[dict[str, Any], ...] = ({}, {"sort-orders": []}, {"sort-orders": None})
    for override in overrides:
        metadata = deepcopy(example_table_metadata_v1)
        metadata.pop("sort-orders", None)
        metadata.update(override)
        parsed = TableMetadataUtil.parse_obj(metadata)
        assert parsed.sort_orders == [UNSORTED_SORT_ORDER]


def test_invalid_schema_error_not_masked_by_current_schema_id(example_table_metadata_v2: dict[str, Any]) -> None:
    metadata = deepcopy(example_table_metadata_v2)
    metadata["schemas"][0]["fields"][0]["type"] = "bogus_type"

    with pytest.raises(PydanticValidationError, match="bogus_type"):
        TableMetadataUtil.parse_obj(metadata)


def _example_table_metadata_v4(example_table_metadata_v3: dict[str, Any]) -> dict[str, Any]:
    metadata = deepcopy(example_table_metadata_v3)
    metadata["format-version"] = 4
    for key in ("current-snapshot-id", "snapshots", "snapshot-log", "refs"):
        metadata.pop(key)
    return metadata


def test_parse_v4(example_table_metadata_v3: dict[str, Any]) -> None:
    metadata = _example_table_metadata_v4(example_table_metadata_v3)

    for table_metadata in (TableMetadataUtil.parse_obj(metadata), TableMetadataUtil.parse_raw(json.dumps(metadata))):
        assert isinstance(table_metadata, TableMetadataV4)
        assert table_metadata.format_version == 4
        assert table_metadata.last_sequence_number == 34
        assert table_metadata.next_row_id == 1
        assert table_metadata.snapshots == []
        assert table_metadata.current_snapshot() is None
        assert table_metadata.next_sequence_number() == 35
        assert TableMetadataUtil.parse_raw(table_metadata.model_dump_json()) == table_metadata

        table = Table(("db", "t"), table_metadata, "s3://bucket/metadata.json", load_file_io(), MagicMock())
        assert table.last_sequence_number == 34


def test_parse_v4_missing_required_fields(example_table_metadata_v3: dict[str, Any]) -> None:
    for field in ("last-sequence-number", "next-row-id"):
        metadata = _example_table_metadata_v4(example_table_metadata_v3)
        metadata.pop(field)

        with pytest.raises(ValidationError, match=field):
            TableMetadataUtil.parse_raw(json.dumps(metadata))


def test_parse_v4_without_location(example_table_metadata_v3: dict[str, Any]) -> None:
    null_location = {**_example_table_metadata_v4(example_table_metadata_v3), "location": None}
    missing_location = _example_table_metadata_v4(example_table_metadata_v3)
    missing_location.pop("location")

    for metadata in (null_location, missing_location):
        table_metadata = TableMetadataUtil.parse_raw(json.dumps(metadata))
        assert table_metadata.location is None

        # location must be omitted, not written as null
        metadata_json = table_metadata.model_dump_json()
        assert '"location"' not in metadata_json
        assert TableMetadataUtil.parse_raw(metadata_json) == table_metadata

        table = Table(("db", "t"), table_metadata, "s3://bucket/metadata.json", load_file_io(), MagicMock())
        for method in (table.location, table.location_provider):
            with pytest.raises(NotImplementedError, match="Format version 4 tables without a location are not supported"):
                method()


def test_parse_v4_relative_location(example_table_metadata_v3: dict[str, Any]) -> None:
    metadata = {**_example_table_metadata_v4(example_table_metadata_v3), "location": "relative/path"}

    with pytest.raises(ValidationError, match="Invalid table location in format v4, must be absolute: relative/path"):
        TableMetadataUtil.parse_raw(json.dumps(metadata))


def test_parse_missing_location_before_v4(
    example_table_metadata_v1: dict[str, Any],
    example_table_metadata_v2: dict[str, Any],
    example_table_metadata_v3: dict[str, Any],
) -> None:
    for example_table_metadata in (example_table_metadata_v1, example_table_metadata_v2, example_table_metadata_v3):
        metadata = deepcopy(example_table_metadata)
        metadata.pop("location")

        with pytest.raises(ValidationError, match="location"):
            TableMetadataUtil.parse_raw(json.dumps(metadata))


def test_parse_v4_with_snapshots(example_table_metadata_v3: dict[str, Any]) -> None:
    metadata = _example_table_metadata_v4(example_table_metadata_v3)
    metadata["snapshots"] = example_table_metadata_v3["snapshots"]

    with pytest.raises(NotImplementedError, match="Reading snapshots of format version 4 tables is not supported"):
        TableMetadataUtil.parse_raw(json.dumps(metadata))


def test_update_v4(example_table_metadata_v3: dict[str, Any]) -> None:
    table_metadata = TableMetadataUtil.parse_obj(_example_table_metadata_v4(example_table_metadata_v3))

    with pytest.raises(NotImplementedError, match="Writing format version 4 tables is not supported"):
        update_table_metadata(table_metadata, (SetDefaultSpecUpdate(spec_id=0),))
