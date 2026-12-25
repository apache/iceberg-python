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
# pylint:disable=redefined-outer-name,eval-used
import gc
import re
import uuid
import weakref
from pathlib import Path
from typing import Any, cast
from urllib.parse import urlparse

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pyiceberg import __version__
from pyiceberg.catalog import Catalog
from pyiceberg.catalog.noop import NoopCatalog
from pyiceberg.exceptions import ValidationException
from pyiceberg.expressions import AlwaysFalse, EqualTo
from pyiceberg.io import load_file_io
from pyiceberg.io.pyarrow import _dataframe_to_data_files
from pyiceberg.manifest import DataFile, DataFileContent, FileFormat, ManifestContent, ManifestEntry, ManifestFile
from pyiceberg.partitioning import UNPARTITIONED_PARTITION_SPEC, PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.table.deletion_vector import DeletionVector
from pyiceberg.table.metadata import TableMetadataV3, new_table_metadata
from pyiceberg.table.puffin import PuffinFile, PuffinWriter
from pyiceberg.table.snapshots import (
    Operation,
    Snapshot,
    SnapshotSummaryCollector,
    Summary,
    ancestors_between,
    ancestors_between_ids,
    ancestors_of,
    is_ancestor_of,
    is_parent_ancestor_of,
    latest_ancestor_before_timestamp,
    update_snapshot_summaries,
)
from pyiceberg.table.sorting import UNSORTED_SORT_ORDER
from pyiceberg.transforms import IdentityTransform
from pyiceberg.typedef import Record
from pyiceberg.types import (
    BooleanType,
    IntegerType,
    LongType,
    NestedField,
    StringType,
)


@pytest.fixture
def snapshot() -> Snapshot:
    return Snapshot(
        snapshot_id=25,
        parent_snapshot_id=19,
        sequence_number=200,
        timestamp_ms=1602638573590,
        manifest_list="s3:/a/b/c.avro",
        summary=Summary(Operation.APPEND),
        schema_id=3,
    )


@pytest.fixture
def snapshot_with_properties() -> Snapshot:
    return Snapshot(
        snapshot_id=25,
        parent_snapshot_id=19,
        sequence_number=200,
        timestamp_ms=1602638573590,
        manifest_list="s3:/a/b/c.avro",
        summary=Summary(Operation.APPEND, foo="bar"),
        schema_id=3,
    )


def test_serialize_summary() -> None:
    assert Summary(Operation.APPEND).model_dump_json() == """{"operation":"append"}"""


def test_summary_set_operation() -> None:
    summary = Summary(Operation.APPEND)
    summary["operation"] = "delete"
    assert summary.operation == Operation.DELETE


def test_serialize_summary_with_properties() -> None:
    summary = Summary(Operation.APPEND, property="yes")
    assert summary.model_dump_json() == """{"operation":"append","property":"yes"}"""


def test_serialize_snapshot(snapshot: Snapshot) -> None:
    assert snapshot.model_dump_json() == (
        '{"snapshot-id":25,"parent-snapshot-id":19,"sequence-number":200,"timestamp-ms":1602638573590,'
        '"manifest-list":"s3:/a/b/c.avro","summary":{"operation":"append"},"schema-id":3}'
    )


def test_serialize_snapshot_without_sequence_number() -> None:
    snapshot = Snapshot(
        snapshot_id=25,
        parent_snapshot_id=19,
        sequence_number=None,
        timestamp_ms=1602638573590,
        manifest_list="s3:/a/b/c.avro",
        summary=Summary(Operation.APPEND),
        schema_id=3,
    )
    actual = snapshot.model_dump_json()
    expected = (
        '{"snapshot-id":25,"parent-snapshot-id":19,"timestamp-ms":1602638573590,'
        '"manifest-list":"s3:/a/b/c.avro","summary":{"operation":"append"},"schema-id":3}'
    )
    assert actual == expected


def test_serialize_snapshot_with_properties(snapshot_with_properties: Snapshot) -> None:
    assert snapshot_with_properties.model_dump_json() == (
        '{"snapshot-id":25,"parent-snapshot-id":19,"sequence-number":200,"timestamp-ms":1602638573590,'
        '"manifest-list":"s3:/a/b/c.avro","summary":{"operation":"append","foo":"bar"},"schema-id":3}'
    )


def test_deserialize_summary() -> None:
    summary = Summary.model_validate_json("""{"operation": "append"}""")
    assert summary.operation == Operation.APPEND


def test_deserialize_summary_with_properties() -> None:
    summary = Summary.model_validate_json("""{"operation": "append", "property": "yes"}""")
    assert summary.operation == Operation.APPEND
    assert summary.additional_properties == {"property": "yes"}


def test_summary_as_mapping() -> None:
    summary = Summary(Operation.APPEND, **{"added-records": "3", "total-records": "3"})
    assert list(summary) == ["operation", "added-records", "total-records"]
    assert list(summary.keys()) == ["operation", "added-records", "total-records"]
    assert dict(summary) == {"operation": Operation.APPEND, "added-records": "3", "total-records": "3"}
    assert "added-records" in summary
    assert "operation" in summary
    assert "deleted-records" not in summary


def test_deserialize_snapshot(snapshot: Snapshot) -> None:
    payload = (
        '{"snapshot-id": 25, "parent-snapshot-id": 19, "sequence-number": 200, "timestamp-ms": 1602638573590, '
        '"manifest-list": "s3:/a/b/c.avro", "summary": {"operation": "append"}, "schema-id": 3}'
    )
    actual = Snapshot.model_validate_json(payload)
    assert actual == snapshot


def test_deserialize_snapshot_without_operation(snapshot: Snapshot) -> None:
    payload = (
        '{"snapshot-id": 25, "parent-snapshot-id": 19, "sequence-number": 200, "timestamp-ms": 1602638573590, '
        '"manifest-list": "s3:/a/b/c.avro", "summary": {}, "schema-id": 3}'
    )
    with pytest.warns(UserWarning, match="Encountered invalid snapshot summary: operation is missing, defaulting to overwrite"):
        actual = Snapshot.model_validate_json(payload)
    assert actual.summary.operation == Operation.OVERWRITE


def test_deserialize_snapshot_with_properties(snapshot_with_properties: Snapshot) -> None:
    payload = (
        '{"snapshot-id":25,"parent-snapshot-id":19,"sequence-number":200,"timestamp-ms":1602638573590,'
        '"manifest-list":"s3:/a/b/c.avro","summary":{"operation":"append","foo":"bar"},"schema-id":3}'
    )
    snapshot = Snapshot.model_validate_json(payload)
    assert snapshot == snapshot_with_properties


def test_snapshot_repr(snapshot: Snapshot) -> None:
    assert repr(snapshot) == (
        "Snapshot(snapshot_id=25, parent_snapshot_id=19, sequence_number=200, timestamp_ms=1602638573590, "
        "manifest_list='s3:/a/b/c.avro', summary=Summary(Operation.APPEND), schema_id=3)"
    )
    assert snapshot == eval(repr(snapshot))


def test_snapshot_with_properties_repr(snapshot_with_properties: Snapshot) -> None:
    assert repr(snapshot_with_properties) == (
        "Snapshot(snapshot_id=25, parent_snapshot_id=19, sequence_number=200, timestamp_ms=1602638573590, "
        "manifest_list='s3:/a/b/c.avro', summary=Summary(Operation.APPEND, **{'foo': 'bar'}), schema_id=3)"
    )
    assert snapshot_with_properties == eval(repr(snapshot_with_properties))


@pytest.fixture
def snapshot_with_key_id() -> Snapshot:
    return Snapshot(
        snapshot_id=25,
        parent_snapshot_id=19,
        sequence_number=200,
        timestamp_ms=1602638573590,
        manifest_list="s3:/a/b/c.avro",
        summary=Summary(Operation.APPEND),
        schema_id=3,
        key_id="table-key-1",
    )


def test_serialize_snapshot_with_key_id(snapshot_with_key_id: Snapshot) -> None:
    assert snapshot_with_key_id.model_dump_json() == (
        '{"snapshot-id":25,"parent-snapshot-id":19,"sequence-number":200,"timestamp-ms":1602638573590,'
        '"manifest-list":"s3:/a/b/c.avro","summary":{"operation":"append"},"schema-id":3,"key-id":"table-key-1"}'
    )


def test_deserialize_snapshot_with_key_id(snapshot_with_key_id: Snapshot) -> None:
    payload = (
        '{"snapshot-id": 25, "parent-snapshot-id": 19, "sequence-number": 200, "timestamp-ms": 1602638573590, '
        '"manifest-list": "s3:/a/b/c.avro", "summary": {"operation": "append"}, "schema-id": 3, "key-id": "table-key-1"}'
    )
    assert Snapshot.model_validate_json(payload) == snapshot_with_key_id


def test_snapshot_without_key_id_omits_it(snapshot: Snapshot) -> None:
    assert snapshot.key_id is None
    assert "key-id" not in snapshot.model_dump_json()


def test_snapshot_with_key_id_repr(snapshot_with_key_id: Snapshot) -> None:
    assert repr(snapshot_with_key_id) == (
        "Snapshot(snapshot_id=25, parent_snapshot_id=19, sequence_number=200, timestamp_ms=1602638573590, "
        "manifest_list='s3:/a/b/c.avro', summary=Summary(Operation.APPEND), schema_id=3, key_id='table-key-1')"
    )
    assert snapshot_with_key_id == eval(repr(snapshot_with_key_id))


@pytest.fixture
def manifest_file() -> ManifestFile:
    return ManifestFile.from_args(
        content=ManifestContent.DATA,
        manifest_length=100,
        added_files_count=1,
        existing_files_count=2,
        deleted_files_count=3,
        added_rows_count=100,
        existing_rows_count=110,
        deleted_rows_count=120,
    )


@pytest.mark.integration
def test_snapshot_summary_collector(table_schema_simple: Schema) -> None:
    ssc = SnapshotSummaryCollector()

    assert ssc.build() == {}
    data_file = DataFile.from_args(content=DataFileContent.DATA, record_count=100, file_size_in_bytes=1234, partition=Record())
    ssc.add_file(data_file, schema=table_schema_simple)

    assert ssc.build() == {
        "added-data-files": "1",
        "added-files-size": "1234",
        "added-records": "100",
    }


def test_snapshot_summary_collector_dv_content_size(table_schema_simple: Schema) -> None:
    ssc = SnapshotSummaryCollector()
    dv = DataFile.from_args(
        content=DataFileContent.POSITION_DELETES,
        file_format=FileFormat.PUFFIN,
        record_count=5,
        file_size_in_bytes=1000,
        content_offset=4,
        content_size_in_bytes=20,
        partition=Record(),
    )
    ssc.add_file(dv, schema=table_schema_simple)
    ssc.remove_file(dv, schema=table_schema_simple)

    summary = ssc.build()
    assert summary["added-files-size"] == "20"
    assert summary["removed-files-size"] == "20"


def test_snapshot_summary_collector_dvs(table_schema_simple: Schema) -> None:
    ssc = SnapshotSummaryCollector()
    pos_delete = DataFile.from_args(
        content=DataFileContent.POSITION_DELETES,
        file_format=FileFormat.PARQUET,
        record_count=3,
        file_size_in_bytes=10,
        partition=Record(),
    )
    dv = DataFile.from_args(
        content=DataFileContent.POSITION_DELETES,
        file_format=FileFormat.PUFFIN,
        record_count=5,
        file_size_in_bytes=1000,
        content_offset=4,
        content_size_in_bytes=20,
        partition=Record(),
    )
    ssc.add_file(pos_delete, schema=table_schema_simple)
    ssc.add_file(dv, schema=table_schema_simple)
    ssc.remove_file(dv, schema=table_schema_simple)

    assert ssc.build() == {
        "added-files-size": "30",
        "removed-files-size": "20",
        "added-delete-files": "2",
        "removed-delete-files": "1",
        "added-position-delete-files": "1",
        "added-dvs": "1",
        "removed-dvs": "1",
        "added-position-deletes": "8",
        "removed-position-deletes": "5",
    }


@pytest.mark.integration
def test_snapshot_summary_collector_with_partition() -> None:
    # Given

    ssc = SnapshotSummaryCollector()

    assert ssc.build() == {}
    schema = Schema(
        NestedField(field_id=1, name="bool_field", field_type=BooleanType(), required=False),
        NestedField(field_id=2, name="string_field", field_type=StringType(), required=False),
        NestedField(field_id=3, name="int_field", field_type=IntegerType(), required=False),
    )
    spec = PartitionSpec(PartitionField(source_id=3, field_id=1001, transform=IdentityTransform(), name="int_field"))
    data_file_1 = DataFile.from_args(content=DataFileContent.DATA, record_count=100, file_size_in_bytes=1234, partition=Record(1))
    data_file_2 = DataFile.from_args(content=DataFileContent.DATA, record_count=200, file_size_in_bytes=4321, partition=Record(2))
    # When
    ssc.add_file(data_file=data_file_1, schema=schema, partition_spec=spec)
    ssc.remove_file(data_file=data_file_1, schema=schema, partition_spec=spec)
    ssc.remove_file(data_file=data_file_2, schema=schema, partition_spec=spec)

    # Then
    assert ssc.build() == {
        "added-files-size": "1234",
        "removed-files-size": "5555",
        "added-data-files": "1",
        "deleted-data-files": "2",
        "added-records": "100",
        "deleted-records": "300",
        "changed-partition-count": "2",
    }

    # When
    ssc.set_partition_summary_limit(10)

    # Then
    assert ssc.build() == {
        "added-files-size": "1234",
        "removed-files-size": "5555",
        "added-data-files": "1",
        "deleted-data-files": "2",
        "added-records": "100",
        "deleted-records": "300",
        "changed-partition-count": "2",
        "partition-summaries-included": "true",
        "partitions.int_field=1": (
            "added-files-size=1234,removed-files-size=1234,added-data-files=1,"
            "deleted-data-files=1,added-records=100,deleted-records=100"
        ),
        "partitions.int_field=2": "removed-files-size=4321,deleted-data-files=1,deleted-records=200",
    }


@pytest.mark.integration
def test_snapshot_summary_collector_with_partition_limit_in_constructor() -> None:
    # Given
    partition_summary_limit = 10
    ssc = SnapshotSummaryCollector(partition_summary_limit=partition_summary_limit)

    assert ssc.build() == {}
    schema = Schema(
        NestedField(field_id=1, name="bool_field", field_type=BooleanType(), required=False),
        NestedField(field_id=2, name="string_field", field_type=StringType(), required=False),
        NestedField(field_id=3, name="int_field", field_type=IntegerType(), required=False),
    )
    spec = PartitionSpec(PartitionField(source_id=3, field_id=1001, transform=IdentityTransform(), name="int_field"))
    data_file_1 = DataFile.from_args(content=DataFileContent.DATA, record_count=100, file_size_in_bytes=1234, partition=Record(1))
    data_file_2 = DataFile.from_args(content=DataFileContent.DATA, record_count=200, file_size_in_bytes=4321, partition=Record(2))

    # When
    ssc.add_file(data_file=data_file_1, schema=schema, partition_spec=spec)
    ssc.remove_file(data_file=data_file_1, schema=schema, partition_spec=spec)
    ssc.remove_file(data_file=data_file_2, schema=schema, partition_spec=spec)

    # Then
    assert ssc.build() == {
        "added-files-size": "1234",
        "removed-files-size": "5555",
        "added-data-files": "1",
        "deleted-data-files": "2",
        "added-records": "100",
        "deleted-records": "300",
        "changed-partition-count": "2",
        "partition-summaries-included": "true",
        "partitions.int_field=1": (
            "added-files-size=1234,removed-files-size=1234,added-data-files=1,"
            "deleted-data-files=1,added-records=100,deleted-records=100"
        ),
        "partitions.int_field=2": "removed-files-size=4321,deleted-data-files=1,deleted-records=200",
    }


@pytest.mark.integration
def test_partition_summaries_included_not_set_when_no_change() -> None:
    ssc = SnapshotSummaryCollector()
    # No files added, so no partition_metrics
    ssc.set_partition_summary_limit(10)
    result = ssc.build()
    assert "partition-summaries-included" not in result
    assert result == {}  # Should be empty dict


@pytest.mark.integration
def test_partition_summaries_included_not_set_when_unpartitioned_files(table_schema_simple: Schema) -> None:
    ssc = SnapshotSummaryCollector()
    data_file = DataFile.from_args(content=DataFileContent.DATA, record_count=100, file_size_in_bytes=1234, partition=Record())
    ssc.add_file(data_file, schema=table_schema_simple)
    ssc.set_partition_summary_limit(10)
    result = ssc.build()
    assert "partition-summaries-included" not in result


def test_merge_snapshot_summaries_empty() -> None:
    assert update_snapshot_summaries(Summary(Operation.APPEND)) == Summary(
        operation=Operation.APPEND,
        **{
            "total-data-files": "0",
            "total-delete-files": "0",
            "total-records": "0",
            "total-files-size": "0",
            "total-position-deletes": "0",
            "total-equality-deletes": "0",
        },
    )


def test_merge_snapshot_summaries_empty_previous_summary_writes_no_totals() -> None:
    # A previous snapshot without a summary has no totals to build on (Java emits no total-* keys either)
    actual = update_snapshot_summaries(
        Summary(Operation.APPEND, **{"added-data-files": "1", "added-records": "3"}),
        previous_summary={},
    )
    assert actual == Summary(Operation.APPEND, **{"added-data-files": "1", "added-records": "3"})


def test_append_to_snapshot_without_summary_writes_no_totals(catalog: Catalog) -> None:
    catalog.create_namespace("default")
    schema = Schema(NestedField(1, "x", IntegerType(), required=False))
    tbl = catalog.create_table("default.no_summary_parent", schema)
    data = pa.table({"x": pa.array([1, 2, 3], pa.int32())}, schema=pa.schema([pa.field("x", pa.int32())]))
    tbl.append(data)
    assert tbl.current_snapshot().summary["total-records"] == "3"  # type: ignore

    # The summary is optional in v1, so the parent snapshot may not have one
    parent = tbl.metadata.snapshots[0].model_copy(update={"summary": None})
    tbl.metadata = tbl.metadata.model_copy(update={"snapshots": [parent]})
    tbl.append(data)

    summary = tbl.current_snapshot().summary  # type: ignore
    assert summary["added-records"] == "3"  # type: ignore
    assert not any(key.startswith("total-") for key in summary.additional_properties)  # type: ignore


def test_merge_snapshot_summaries_new_summary() -> None:
    actual = update_snapshot_summaries(
        summary=Summary(
            operation=Operation.APPEND,
            **{
                "added-data-files": "1",
                "added-delete-files": "2",
                "added-equality-deletes": "3",
                "added-files-size": "4",
                "added-position-deletes": "5",
                "added-records": "6",
            },
        )
    )

    expected = Summary(
        operation=Operation.APPEND,
        **{
            "added-data-files": "1",
            "added-delete-files": "2",
            "added-equality-deletes": "3",
            "added-files-size": "4",
            "added-position-deletes": "5",
            "added-records": "6",
            "total-data-files": "1",
            "total-delete-files": "2",
            "total-records": "6",
            "total-files-size": "4",
            "total-position-deletes": "5",
            "total-equality-deletes": "3",
        },
    )

    assert actual == expected


def test_merge_snapshot_summaries_overwrite_summary() -> None:
    actual = update_snapshot_summaries(
        summary=Summary(
            operation=Operation.OVERWRITE,
            **{
                "added-data-files": "1",
                "added-delete-files": "2",
                "added-equality-deletes": "3",
                "added-files-size": "4",
                "added-position-deletes": "5",
                "added-records": "6",
            },
        ),
        previous_summary={
            "total-data-files": "1",
            "total-delete-files": "1",
            "total-equality-deletes": "1",
            "total-files-size": "1",
            "total-position-deletes": "1",
            "total-records": "1",
        },
    )

    expected = {
        "added-data-files": "1",
        "added-delete-files": "2",
        "added-equality-deletes": "3",
        "added-files-size": "4",
        "added-position-deletes": "5",
        "added-records": "6",
        "total-data-files": "2",
        "total-delete-files": "3",
        "total-records": "7",
        "total-files-size": "5",
        "total-position-deletes": "6",
        "total-equality-deletes": "4",
    }

    assert actual.additional_properties == expected


def test_invalid_operation() -> None:
    with pytest.raises(ValueError) as e:
        update_snapshot_summaries(summary=Summary(Operation.REPLACE))
    assert "Operation not implemented: Operation.REPLACE" in str(e.value)


def test_invalid_type() -> None:
    with pytest.raises(ValueError) as e:
        update_snapshot_summaries(
            summary=Summary(
                operation=Operation.OVERWRITE,
                **{
                    "added-data-files": "1",
                    "added-delete-files": "2",
                    "added-equality-deletes": "3",
                    "added-files-size": "4",
                    "added-position-deletes": "5",
                    "added-records": "6",
                },
            ),
            previous_summary={"total-data-files": "abc"},  # should be a number
        )

    assert "Could not parse summary property total-data-files to an int: abc" in str(e.value)


def test_ancestors_of(table_v2: Table) -> None:
    assert list(ancestors_of(table_v2.current_snapshot(), table_v2.metadata)) == [
        Snapshot(
            snapshot_id=3055729675574597004,
            parent_snapshot_id=3051729675574597004,
            sequence_number=1,
            timestamp_ms=1555100955770,
            manifest_list="s3://a/b/2.avro",
            summary=Summary(Operation.APPEND),
            schema_id=1,
        ),
        Snapshot(
            snapshot_id=3051729675574597004,
            parent_snapshot_id=None,
            sequence_number=0,
            timestamp_ms=1515100955770,
            manifest_list="s3://a/b/1.avro",
            summary=Summary(Operation.APPEND),
            schema_id=None,
        ),
    ]


def test_ancestors_of_recursive_error(table_v2_with_extensive_snapshots: Table) -> None:
    # Test RecursionError: maximum recursion depth exceeded
    assert (
        len(
            list(
                ancestors_of(
                    table_v2_with_extensive_snapshots.current_snapshot(),
                    table_v2_with_extensive_snapshots.metadata,
                )
            )
        )
        == 2000
    )


def test_ancestors_between(table_v2_with_extensive_snapshots: Table) -> None:
    oldest_snapshot = table_v2_with_extensive_snapshots.snapshots()[0]
    current_snapshot = cast(Snapshot, table_v2_with_extensive_snapshots.current_snapshot())
    assert (
        len(
            list(
                ancestors_between(
                    oldest_snapshot,
                    current_snapshot,
                    table_v2_with_extensive_snapshots.metadata,
                )
            )
        )
        == 2000
    )


def test_is_ancestor_of(table_v2: Table) -> None:
    snapshot_id, ancestor_snapshot_id = 3055729675574597004, 3051729675574597004

    # The older snapshot is an ancestor of the newer one.
    assert is_ancestor_of(snapshot_id, ancestor_snapshot_id, table_v2.metadata)
    # A snapshot is its own ancestor.
    assert is_ancestor_of(snapshot_id, snapshot_id, table_v2.metadata)
    # A descendant is not an ancestor of its parent.
    assert not is_ancestor_of(ancestor_snapshot_id, snapshot_id, table_v2.metadata)
    # An ID not in the chain is not an ancestor.
    assert not is_ancestor_of(snapshot_id, 42, table_v2.metadata)
    # Raises when the start snapshot ID is missing from metadata.
    with pytest.raises(ValueError, match="Cannot find snapshot: 42"):
        is_ancestor_of(42, snapshot_id, table_v2.metadata)


def test_is_parent_ancestor_of(table_v2: Table) -> None:
    snapshot_id, ancestor_snapshot_id = 3055729675574597004, 3051729675574597004

    # The older snapshot is the parent of an ancestor (here, of `snapshot_id` itself).
    assert is_parent_ancestor_of(snapshot_id, ancestor_snapshot_id, table_v2.metadata)
    # A snapshot is not its own parent ancestor.
    assert not is_parent_ancestor_of(snapshot_id, snapshot_id, table_v2.metadata)
    # A descendant is not a parent ancestor of its parent.
    assert not is_parent_ancestor_of(ancestor_snapshot_id, snapshot_id, table_v2.metadata)
    # An ID not referenced anywhere in the chain is not a parent ancestor.
    assert not is_parent_ancestor_of(snapshot_id, 42, table_v2.metadata)
    # Raises when the start snapshot ID is missing from metadata.
    with pytest.raises(ValueError, match="Cannot find snapshot: 42"):
        is_parent_ancestor_of(42, snapshot_id, table_v2.metadata)


def test_ancestors_between_ids(table_v2: Table) -> None:
    snapshot_id, ancestor_snapshot_id = 3055729675574597004, 3051729675574597004

    # Exclusive-inclusive: just `snapshot_id`.
    assert [s.snapshot_id for s in ancestors_between_ids(ancestor_snapshot_id, snapshot_id, table_v2.metadata)] == [snapshot_id]
    # Equal from/to is empty.
    assert list(ancestors_between_ids(snapshot_id, snapshot_id, table_v2.metadata)) == []


def test_ancestors_between_ids_missing_from_snapshot(table_v2: Table) -> None:
    snapshot_id, ancestor_snapshot_id = 3055729675574597004, 3051729675574597004

    # With from=None, all ancestors are returned.
    assert [
        s.snapshot_id
        for s in ancestors_between_ids(
            from_snapshot_id_exclusive=None, to_snapshot_id_inclusive=snapshot_id, table_metadata=table_v2.metadata
        )
    ] == [snapshot_id, ancestor_snapshot_id]


def test_latest_ancestor_before_timestamp() -> None:
    from pyiceberg.table.metadata import TableMetadataV2

    # Create metadata with 4 snapshots at ordered timestamps
    metadata = TableMetadataV2.model_validate(
        {
            "format-version": 2,
            "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
            "location": "s3://bucket/test/location",
            "last-sequence-number": 4,
            "last-updated-ms": 1602638573590,
            "last-column-id": 1,
            "current-schema-id": 0,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "x", "required": True, "type": "long"}]}],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999,
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}],
            "current-snapshot-id": 4,
            "snapshots": [
                {
                    "snapshot-id": 1,
                    "timestamp-ms": 1000,
                    "sequence-number": 1,
                    "summary": {"operation": "append"},
                    "manifest-list": "s3://a/1.avro",
                },
                {
                    "snapshot-id": 2,
                    "parent-snapshot-id": 1,
                    "timestamp-ms": 2000,
                    "sequence-number": 2,
                    "summary": {"operation": "append"},
                    "manifest-list": "s3://a/2.avro",
                },
                {
                    "snapshot-id": 3,
                    "parent-snapshot-id": 2,
                    "timestamp-ms": 3000,
                    "sequence-number": 3,
                    "summary": {"operation": "append"},
                    "manifest-list": "s3://a/3.avro",
                },
                {
                    "snapshot-id": 4,
                    "parent-snapshot-id": 3,
                    "timestamp-ms": 4000,
                    "sequence-number": 4,
                    "summary": {"operation": "append"},
                    "manifest-list": "s3://a/4.avro",
                },
            ],
        }
    )

    result = latest_ancestor_before_timestamp(metadata, 3500)
    assert result is not None
    assert result.snapshot_id == 3

    result = latest_ancestor_before_timestamp(metadata, 2500)
    assert result is not None
    assert result.snapshot_id == 2

    result = latest_ancestor_before_timestamp(metadata, 5000)
    assert result is not None
    assert result.snapshot_id == 4

    result = latest_ancestor_before_timestamp(metadata, 3000)
    assert result is not None
    assert result.snapshot_id == 2

    result = latest_ancestor_before_timestamp(metadata, 1000)
    assert result is None


def test_snapshot_producer_bounded_metadata_access(table_v2: Table) -> None:
    """Transaction.table_metadata replays staged updates via update_table_metadata on
    every access, so the snapshot producer must not read it once per item. Guards the
    hoisting introduced in #2674 and extended here.
    """
    from unittest import mock

    from pyiceberg.table.update import update_table_metadata
    from pyiceberg.table.update.snapshot import _FastAppendFiles, _MergeAppendFiles

    def make_file() -> DataFile:
        return DataFile.from_args(
            content=DataFileContent.DATA, record_count=1, file_size_in_bytes=1, partition=Record(), spec_id=0
        )

    txn = table_v2.transaction()
    # Stage an update, so every read calls update_table_metadata
    txn.set_properties(test_a="test_a")

    with mock.patch("pyiceberg.table.update_table_metadata", wraps=update_table_metadata) as spy:
        # _summary() cost must not scale with the number of data files
        def summary_calls(n_files: int) -> int:
            append = _FastAppendFiles(operation=Operation.APPEND, transaction=txn, io=table_v2.io)
            for _ in range(n_files):
                append.append_data_file(make_file())
            spy.reset_mock()
            append._summary()
            return spy.call_count

        few, many = summary_calls(10), summary_calls(100)
        assert few == many, f"_summary() update_table_metadata calls scale with file count ({few} vs {many})"
        assert many <= 2, f"_summary() triggered {many} update_table_metadata calls; expected O(1)"

        # _MergeAppendFiles.__init__ should add exactly one call over _FastAppendFiles.__init__
        spy.reset_mock()
        _FastAppendFiles(operation=Operation.APPEND, transaction=txn, io=table_v2.io)
        fast_init = spy.call_count
        spy.reset_mock()
        _MergeAppendFiles(operation=Operation.APPEND, transaction=txn, io=table_v2.io)
        merge_init = spy.call_count
        assert merge_init - fast_init == 1, (
            f"_MergeAppendFiles.__init__ made {merge_init - fast_init} extra update_table_metadata "
            "calls over its superclass; expected 1 (hoisted)"
        )


def test_append_snapshot_producer_defaults_to_merge_append(table_v2: Table) -> None:
    from pyiceberg.table.update.snapshot import _MergeAppendFiles

    append = table_v2.transaction()._append_snapshot_producer({})

    assert type(append) is _MergeAppendFiles


def test_append_snapshot_producer_uses_fast_append_when_manifest_merge_disabled(table_v2: Table) -> None:
    from pyiceberg.table.update.snapshot import _FastAppendFiles

    transaction = table_v2.transaction()
    transaction.set_properties({"commit.manifest-merge.enabled": "false"})

    append = transaction._append_snapshot_producer({})

    assert type(append) is _FastAppendFiles


def test_overwrite_snapshot_producer_released_after_building_manifest_evaluator(table_v2: Table) -> None:
    gc_was_enabled = gc.isenabled()
    gc.disable()
    try:
        producer = table_v2.transaction().update_snapshot().overwrite()
        spec_id = table_v2.spec().spec_id
        partition_filters = producer.partition_filters
        assert partition_filters[spec_id] is AlwaysFalse()
        producer._build_manifest_evaluator(spec_id)
        producer_ref = weakref.ref(producer)

        del producer

        assert producer_ref() is None
        assert partition_filters[spec_id] is AlwaysFalse()
    finally:
        if gc_was_enabled:
            gc.enable()


@pytest.fixture
def overwrite_table(catalog: Catalog, arrow_table_simple: pa.Table) -> Table:
    catalog.create_namespace("default")
    table = catalog.create_table("default.overwrite", arrow_table_simple.schema)
    table.append(arrow_table_simple)
    return table


def test_snapshot_writes_include_engine_metadata(
    enable_environment_context: None, catalog: Catalog, arrow_table_simple: pa.Table
) -> None:
    catalog.create_namespace("default")
    table = catalog.create_table("default.engine_metadata", arrow_table_simple.schema)
    table.append(arrow_table_simple)
    table.overwrite(arrow_table_simple)
    table.delete()

    table.refresh()
    snapshots = table.snapshots()
    assert snapshots
    for snapshot in snapshots:
        assert snapshot.summary is not None
        assert snapshot.summary["engine-name"] == "pyiceberg"
        assert snapshot.summary["engine-version"] == __version__


def test_snapshot_engine_metadata_overrides_snapshot_properties(
    enable_environment_context: None, catalog: Catalog, arrow_table_simple: pa.Table
) -> None:
    catalog.create_namespace("default")
    table = catalog.create_table("default.engine_metadata", arrow_table_simple.schema)
    table.append(
        arrow_table_simple,
        snapshot_properties={
            "engine-name": "custom-engine",
            "engine-version": "custom-version",
            "job-id": "snapshot-job",
        },
    )

    table.refresh()
    snapshot = table.current_snapshot()
    assert snapshot is not None
    assert snapshot.summary is not None
    assert snapshot.summary["engine-name"] == "pyiceberg"
    assert snapshot.summary["engine-version"] == __version__
    assert snapshot.summary["job-id"] == "snapshot-job"


def _write_data_file(table: Table, rows: pa.Table) -> DataFile:
    return next(
        iter(
            _dataframe_to_data_files(
                table_metadata=table.metadata,
                df=rows,
                io=table.io,
                write_uuid=uuid.uuid4(),
            )
        )
    )


def _total_data_file_count(table: Table) -> int:
    snapshot = table.current_snapshot()
    assert snapshot is not None and snapshot.summary is not None
    return int(snapshot.summary.additional_properties["total-data-files"])


def test_overwrite_replaces_existing_file(overwrite_table: Table, arrow_table_simple: pa.Table) -> None:
    original_file = next(iter(overwrite_table.scan().plan_files())).file
    replacement = _write_data_file(overwrite_table, arrow_table_simple.slice(0, 1))

    with overwrite_table.transaction() as tx, tx.update_snapshot().overwrite() as overwrite:
        overwrite.delete_data_file(original_file)
        overwrite.append_data_file(replacement)

    assert overwrite_table.scan().to_arrow()["foo"].to_pylist() == ["a"]
    assert _total_data_file_count(overwrite_table) == 1


def test_overwrite_rejects_explicit_delete_missing_from_base_snapshot(catalog: Catalog, overwrite_table: Table) -> None:
    stale_file = next(iter(overwrite_table.scan().plan_files())).file
    stale_rows = overwrite_table.scan().to_arrow()

    # Delete the file before the replacement transaction begins
    with catalog.load_table(overwrite_table.name()).transaction() as tx, tx.update_snapshot().overwrite() as overwrite:
        overwrite.delete_data_file(stale_file)

    current = catalog.load_table(overwrite_table.name())
    replacement = _write_data_file(current, stale_rows)
    expected_error = re.escape(f"Missing required files to delete: {stale_file.file_path}")

    with (
        pytest.raises(ValidationException, match=expected_error),
        current.transaction() as tx,
        tx.update_snapshot().overwrite() as overwrite,
    ):
        overwrite.delete_data_file(stale_file)
        overwrite.append_data_file(replacement)

    metadata_path = Path(urlparse(current.location()).path) / "metadata"
    assert not any(metadata_path.glob(f"{overwrite.commit_uuid}-m*.avro"))

    committed = catalog.load_table(overwrite_table.name())
    assert committed.scan().to_arrow()["foo"].to_pylist() == []
    assert _total_data_file_count(committed) == 0


def test_overwrite_rejects_explicit_delete_without_parent_snapshot(
    catalog: Catalog, overwrite_table: Table, arrow_table_simple: pa.Table
) -> None:
    stale_file = next(iter(overwrite_table.scan().plan_files())).file
    empty = catalog.create_table("default.empty", arrow_table_simple.schema)
    expected_error = re.escape(f"Missing required files to delete: {stale_file.file_path}")

    with (
        pytest.raises(ValidationException, match=expected_error),
        empty.transaction() as tx,
        tx.update_snapshot().overwrite() as overwrite,
    ):
        overwrite.delete_data_file(stale_file)


def test_overwrite_drops_previous_deleted_only_manifests(overwrite_table: Table, arrow_table_simple: pa.Table) -> None:
    for i in range(5):
        current_files = [task.file for task in overwrite_table.scan().plan_files()]
        replacement = _write_data_file(overwrite_table, arrow_table_simple.slice(i % len(arrow_table_simple), 1))

        with overwrite_table.transaction() as tx, tx.update_snapshot().overwrite() as overwrite:
            for data_file in current_files:
                overwrite.delete_data_file(data_file)
            overwrite.append_data_file(replacement)

        snapshot = overwrite_table.current_snapshot()
        assert snapshot is not None
        manifests = snapshot.manifests(overwrite_table.io)
        live_manifests = [m for m in manifests if m.has_added_files() or m.has_existing_files()]
        deleted_only_manifests = [m for m in manifests if not (m.has_added_files() or m.has_existing_files())]

        assert len(manifests) == 2
        assert len(live_manifests) == 1
        assert len(deleted_only_manifests) == 1
        assert deleted_only_manifests[0].added_snapshot_id == snapshot.snapshot_id
        assert _total_data_file_count(overwrite_table) == 1


def test_overwrite_drops_deleted_only_manifests_across_partitions(catalog: Catalog) -> None:
    catalog.create_namespace("default")
    schema = Schema(
        NestedField(1, "part", StringType(), required=False),
        NestedField(2, "val", IntegerType(), required=False),
    )
    spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="part"))
    table = catalog.create_table("default.partitioned_overwrite", schema=schema, partition_spec=spec)

    table.append(pa.table({"part": ["a", "b"], "val": pa.array([1, 2], type=pa.int32())}))

    # Overwrite partition "a" -> leaves a deleted-only manifest for partition "a"
    file_a = next(task.file for task in table.scan(row_filter="part == 'a'").plan_files())
    new_a = _write_data_file(table, pa.table({"part": ["a"], "val": pa.array([10], type=pa.int32())}))
    with table.transaction() as tx, tx.update_snapshot().overwrite() as overwrite:
        overwrite.delete_data_file(file_a)
        overwrite.append_data_file(new_a)

    # Overwrite partition "b" -> must drop partition "a"'s prior deleted-only manifest while keeping "a"'s live manifest
    file_b = next(task.file for task in table.scan(row_filter="part == 'b'").plan_files())
    new_b = _write_data_file(table, pa.table({"part": ["b"], "val": pa.array([20], type=pa.int32())}))
    with table.transaction() as tx, tx.update_snapshot().overwrite() as overwrite:
        overwrite.delete_data_file(file_b)
        overwrite.append_data_file(new_b)

    snapshot = table.current_snapshot()
    assert snapshot is not None
    manifests = snapshot.manifests(table.io)
    deleted_only_manifests = [m for m in manifests if not (m.has_added_files() or m.has_existing_files())]

    assert len(deleted_only_manifests) == 1
    assert deleted_only_manifests[0].added_snapshot_id == snapshot.snapshot_id
    assert sorted(table.scan().to_arrow().to_pylist(), key=lambda r: r["part"]) == [
        {"part": "a", "val": 10},
        {"part": "b", "val": 20},
    ]


def test_overwrite_skips_reading_deleted_only_manifests(
    overwrite_table: Table, arrow_table_simple: pa.Table, monkeypatch: pytest.MonkeyPatch
) -> None:
    first_file = next(iter(overwrite_table.scan().plan_files())).file
    second_file = _write_data_file(overwrite_table, arrow_table_simple.slice(0, 1))
    with overwrite_table.transaction() as tx, tx.update_snapshot().overwrite() as overwrite:
        overwrite.delete_data_file(first_file)
        overwrite.append_data_file(second_file)

    first_snapshot = overwrite_table.current_snapshot()
    assert first_snapshot is not None
    deleted_only_paths = {
        m.manifest_path
        for m in first_snapshot.manifests(overwrite_table.io)
        if not (m.has_added_files() or m.has_existing_files())
    }
    assert len(deleted_only_paths) == 1

    fetched_paths: list[str] = []
    original_fetch = ManifestFile.fetch_manifest_entry

    def tracking_fetch(self: ManifestFile, *args: Any, **kwargs: Any) -> list[ManifestEntry]:
        fetched_paths.append(self.manifest_path)
        return original_fetch(self, *args, **kwargs)

    monkeypatch.setattr(ManifestFile, "fetch_manifest_entry", tracking_fetch)

    third_file = _write_data_file(overwrite_table, arrow_table_simple.slice(1, 1))
    with overwrite_table.transaction() as tx, tx.update_snapshot().overwrite() as overwrite:
        overwrite.delete_data_file(second_file)
        overwrite.append_data_file(third_file)

    assert deleted_only_paths.isdisjoint(fetched_paths)
    assert overwrite_table.scan().to_arrow()["foo"].to_pylist() == ["b"]


def test_manifest_list_receives_first_row_id_for_v3(table_v3: Table) -> None:
    """The V3 manifest list writer requires first-row-id, so the producer has to supply it."""
    from unittest import mock

    from pyiceberg.table.update.snapshot import _FastAppendFiles

    txn = table_v3.transaction()
    append = _FastAppendFiles(operation=Operation.APPEND, transaction=txn, io=table_v3.io)

    with (
        mock.patch("pyiceberg.table.update.snapshot.write_manifest_list") as writer,
        mock.patch.object(_FastAppendFiles, "_manifests", return_value=[]),
    ):
        append._commit()

    assert writer.call_args.kwargs["format_version"] == 3
    assert writer.call_args.kwargs["first_row_id"] == table_v3.metadata.next_row_id


def test_manifest_list_first_row_id_defaults_when_next_row_id_missing(table_v3: Table) -> None:
    from unittest import mock

    from pyiceberg.table.metadata import INITIAL_ROW_ID
    from pyiceberg.table.update.snapshot import _FastAppendFiles

    table_v3.metadata = table_v3.metadata.model_copy(update={"next_row_id": None})
    txn = table_v3.transaction()
    append = _FastAppendFiles(operation=Operation.APPEND, transaction=txn, io=table_v3.io)

    with (
        mock.patch("pyiceberg.table.update.snapshot.write_manifest_list") as writer,
        mock.patch.object(_FastAppendFiles, "_manifests", return_value=[]),
    ):
        append._commit()

    assert writer.call_args.kwargs["first_row_id"] == INITIAL_ROW_ID


def test_manifest_list_has_no_first_row_id_for_v2(table_v2: Table) -> None:
    from unittest import mock

    from pyiceberg.table.update.snapshot import _FastAppendFiles

    txn = table_v2.transaction()
    append = _FastAppendFiles(operation=Operation.APPEND, transaction=txn, io=table_v2.io)

    with (
        mock.patch("pyiceberg.table.update.snapshot.write_manifest_list") as writer,
        mock.patch.object(_FastAppendFiles, "_manifests", return_value=[]),
    ):
        append._commit()

    assert writer.call_args.kwargs["format_version"] == 2
    assert writer.call_args.kwargs["first_row_id"] is None


@pytest.fixture
def empty_table_v3(tmp_path: Path, arrow_table_simple: pa.Table) -> Table:
    """An empty V3 table; writing V3 metadata files is not supported, so commits stay staged in a transaction."""
    metadata = new_table_metadata(
        schema=Catalog._convert_schema_if_needed(arrow_table_simple.schema, format_version=3),
        partition_spec=UNPARTITIONED_PARTITION_SPEC,
        sort_order=UNSORTED_SORT_ORDER,
        location=str(tmp_path),
        properties={"format-version": "3"},
    ).model_copy(update={"next_row_id": 0})
    return Table(
        identifier=("default", "lineage"),
        metadata=metadata,
        metadata_location=f"{tmp_path}/metadata/00000.metadata.json",
        io=load_file_io(),
        catalog=NoopCatalog("NoopCatalog"),
    )


def test_v3_append_assigns_row_lineage(empty_table_v3: Table, arrow_table_simple: pa.Table) -> None:
    txn = empty_table_v3.transaction()

    txn.append(arrow_table_simple)
    first = txn.table_metadata.current_snapshot()
    assert first is not None
    assert (first.first_row_id, first.added_rows) == (0, 3)
    assert txn.table_metadata.next_row_id == 3

    txn.append(arrow_table_simple)
    second = txn.table_metadata.current_snapshot()
    assert second is not None
    assert (second.first_row_id, second.added_rows) == (3, 3)
    assert txn.table_metadata.next_row_id == 6


def test_v3_add_files_assigns_row_lineage(empty_table_v3: Table, arrow_table_simple: pa.Table, tmp_path: Path) -> None:
    file_path = str(tmp_path / "data.parquet")
    pq.write_table(arrow_table_simple, file_path)
    txn = empty_table_v3.transaction()

    txn.add_files([file_path])

    snapshot = txn.table_metadata.current_snapshot()
    assert snapshot is not None
    assert (snapshot.first_row_id, snapshot.added_rows) == (0, 3)
    assert txn.table_metadata.next_row_id == 3


def test_v3_delete_assigns_row_ids_to_rewritten_rows_only(empty_table_v3: Table, arrow_table_simple: pa.Table) -> None:
    txn = empty_table_v3.transaction()
    txn.append(arrow_table_simple)

    txn.delete("bar == 1")

    snapshot = txn.table_metadata.current_snapshot()
    assert snapshot is not None
    # the rewritten data file holds the 2 surviving rows; the old file's DELETED entry uses no row IDs
    assert (snapshot.first_row_id, snapshot.added_rows) == (3, 2)
    assert txn.table_metadata.next_row_id == 5


def _create_v3_table(catalog: Catalog, name: str, rows: list[list[int]]) -> Table:
    catalog.create_namespace_if_not_exists("default")
    table = catalog.create_table(
        f"default.{name}",
        schema=Schema(NestedField(1, "x", LongType(), required=False)),
        properties={"format-version": "3"},
    )
    for batch in rows:
        table.append(pa.table({"x": pa.array(batch, type=pa.int64())}))
    return table


def _data_file(table: Table, first_value: int) -> DataFile:
    return next(
        task.file
        for task in table.scan().plan_files()
        if task.file.lower_bounds and int.from_bytes(task.file.lower_bounds[1], "little", signed=True) == first_value
    )


def _write_dvs(table: Table, positions_by_data_file: dict[str, list[int]]) -> list[DataFile]:
    """Write one Puffin file holding a DV per data file."""
    path = f"{table.location()}/data/{uuid.uuid4()}.puffin"
    with PuffinWriter(table.io.new_output(path)) as writer:
        for data_file_path, positions in positions_by_data_file.items():
            writer.add_blob(DeletionVector.from_positions(data_file_path, positions).to_blob())

    with table.io.new_input(path).open() as f:
        puffin_bytes = f.read()
    return [
        DataFile.from_args(
            _table_format_version=3,
            content=DataFileContent.POSITION_DELETES,
            file_path=path,
            file_format=FileFormat.PUFFIN,
            partition=Record(),
            record_count=len(positions_by_data_file[blob.properties["referenced-data-file"]]),
            file_size_in_bytes=len(puffin_bytes),
            referenced_data_file=blob.properties["referenced-data-file"],
            content_offset=blob.offset,
            content_size_in_bytes=blob.length,
            spec_id=0,
        )
        for blob in PuffinFile(puffin_bytes).footer.blobs
    ]


def _commit_row_delta(table: Table, **changes: list[DataFile]) -> None:
    with table.transaction() as tx, tx.update_snapshot().row_delta() as row_delta:
        for data_file in changes.get("add_rows", []):
            row_delta.add_rows(data_file)
        for delete_file in changes.get("add_deletes", []):
            row_delta.add_deletes(delete_file)
        for data_file in changes.get("remove_rows", []):
            row_delta.remove_rows(data_file)
        for delete_file in changes.get("remove_deletes", []):
            row_delta.remove_deletes(delete_file)


def test_row_delta_adds_deletion_vector(catalog: Catalog) -> None:
    table = _create_v3_table(catalog, "row_delta_add_dv", [[10, 11, 12, 13]])
    data_file = _data_file(table, 10)
    (dv,) = _write_dvs(table, {data_file.file_path: [1, 3]})

    _commit_row_delta(table, add_deletes=[dv])

    snapshot = table.current_snapshot()
    assert snapshot is not None and snapshot.summary is not None
    assert snapshot.summary.operation == Operation.DELETE
    assert snapshot.summary["added-dvs"] == "1"
    assert snapshot.summary["added-position-deletes"] == "2"
    assert snapshot.summary["total-delete-files"] == "1"
    assert [manifest.content for manifest in snapshot.manifests(table.io)] == [ManifestContent.DELETES, ManifestContent.DATA]
    # DVs do not consume row IDs
    assert snapshot.added_rows == 0
    assert isinstance(table.metadata, TableMetadataV3)
    assert table.metadata.next_row_id == 4
    assert catalog.load_table("default.row_delta_add_dv").scan().to_arrow()["x"].to_pylist() == [10, 12]


def test_row_delta_replaces_deletion_vector(catalog: Catalog) -> None:
    table = _create_v3_table(catalog, "row_delta_replace_dv", [[10, 11, 12, 13]])
    data_file = _data_file(table, 10)
    (dv,) = _write_dvs(table, {data_file.file_path: [1]})
    _commit_row_delta(table, add_deletes=[dv])
    (merged_dv,) = _write_dvs(table, {data_file.file_path: [0, 1]})

    _commit_row_delta(table, add_deletes=[merged_dv], remove_deletes=[dv])

    snapshot = table.current_snapshot()
    assert snapshot is not None and snapshot.summary is not None
    assert snapshot.summary["added-dvs"] == "1"
    assert snapshot.summary["removed-dvs"] == "1"
    assert snapshot.summary["total-delete-files"] == "1"
    assert table.scan().to_arrow()["x"].to_pylist() == [12, 13]


def test_row_delta_removes_dvs_of_removed_data_files(catalog: Catalog) -> None:
    table = _create_v3_table(catalog, "row_delta_dangling_dv", [[10, 11], [20, 21]])
    first, second = _data_file(table, 10), _data_file(table, 20)
    dvs = _write_dvs(table, {first.file_path: [0], second.file_path: [1]})
    _commit_row_delta(table, add_deletes=dvs)

    _commit_row_delta(table, remove_rows=[first])

    snapshot = table.current_snapshot()
    assert snapshot is not None and snapshot.summary is not None
    assert snapshot.summary.operation == Operation.OVERWRITE
    assert snapshot.summary["deleted-data-files"] == "1"
    # the DV of the removed data file is dropped, the DV sharing its Puffin file is kept
    assert snapshot.summary["removed-dvs"] == "1"
    assert snapshot.summary["total-delete-files"] == "1"
    assert table.scan().to_arrow()["x"].to_pylist() == [20]
    assert [task.file.file_path for task in table.scan().plan_files()] == [second.file_path]


def test_row_delta_removes_one_of_the_dvs_sharing_a_puffin_file(catalog: Catalog) -> None:
    table = _create_v3_table(catalog, "row_delta_shared_puffin", [[10, 11], [20, 21]])
    first, second = _data_file(table, 10), _data_file(table, 20)
    first_dv, second_dv = _write_dvs(table, {first.file_path: [0], second.file_path: [0]})
    _commit_row_delta(table, add_deletes=[first_dv, second_dv])

    _commit_row_delta(table, remove_deletes=[first_dv])

    snapshot = table.current_snapshot()
    assert snapshot is not None and snapshot.summary is not None
    assert snapshot.summary["removed-dvs"] == "1"
    assert snapshot.summary["total-delete-files"] == "1"
    assert set(table.scan().to_arrow()["x"].to_pylist()) == {10, 11, 21}


def test_row_delta_operation(catalog: Catalog) -> None:
    table = _create_v3_table(catalog, "row_delta_operation", [[10, 11]])
    new_rows = list(_dataframe_to_data_files(table.metadata, pa.table({"x": pa.array([30], type=pa.int64())}), table.io))
    (dv,) = _write_dvs(table, {_data_file(table, 10).file_path: [0]})

    for changes, operation in [
        ({"add_rows": new_rows}, Operation.APPEND),
        ({"add_deletes": [dv]}, Operation.DELETE),
        ({"remove_rows": new_rows}, Operation.OVERWRITE),
    ]:
        _commit_row_delta(table, **changes)
        snapshot = table.current_snapshot()
        assert snapshot is not None and snapshot.summary is not None
        assert snapshot.summary.operation == operation

    assert table.scan().to_arrow()["x"].to_pylist() == [11]


def test_row_delta_rejects_unsupported_delete_files(catalog: Catalog) -> None:
    table = _create_v3_table(catalog, "row_delta_rejects", [[10, 11]])
    data_file = _data_file(table, 10)
    (dv,) = _write_dvs(table, {data_file.file_path: [0]})

    def copy_of(delete_file: DataFile, **overrides: Any) -> DataFile:
        args = {field: getattr(delete_file, field) for field in ("file_path", "partition", "record_count", "file_size_in_bytes")}
        args.update(
            content=delete_file.content,
            file_format=delete_file.file_format,
            referenced_data_file=delete_file.referenced_data_file,
            content_offset=delete_file.content_offset,
            content_size_in_bytes=delete_file.content_size_in_bytes,
            spec_id=delete_file.spec_id,
        )
        args.update(overrides)
        return DataFile.from_args(_table_format_version=3, **args)

    for delete_file, message in [
        (copy_of(dv, content=DataFileContent.EQUALITY_DELETES), "Writing equality deletes is not supported"),
        (copy_of(dv, file_format=FileFormat.PARQUET), "Must use deletion vectors for position deletes in v3"),
        (copy_of(dv, content_offset=None), "content offset is missing"),
        (copy_of(dv, spec_id=1), "Cannot find partition spec 1"),
    ]:
        with pytest.raises(ValueError, match=message):
            table.transaction().update_snapshot().row_delta().add_deletes(delete_file)

    with pytest.raises(ValueError, match="Cannot add multiple deletion vectors for data file"):
        table.transaction().update_snapshot().row_delta().add_deletes(dv).add_deletes(copy_of(dv, content_offset=0))

    with pytest.raises(ValueError, match="Not a data file"):
        table.transaction().update_snapshot().row_delta().add_rows(dv)

    catalog.create_table("default.row_delta_rejects_v2", schema=table.schema(), properties={"format-version": "2"})
    with pytest.raises(ValueError, match="Writing delete files is only supported for v3 tables, got v2"):
        catalog.load_table("default.row_delta_rejects_v2").transaction().update_snapshot().row_delta().add_deletes(dv)


def test_row_delta_validate_deleted_files(catalog: Catalog) -> None:
    table = _create_v3_table(catalog, "row_delta_validate_deleted", [[10, 11]])
    (dv,) = _write_dvs(table, {_data_file(table, 10).file_path: [0]})

    with (
        pytest.raises(ValidationException, match=re.escape(f"Missing required files to delete: {dv.file_path}")),
        table.transaction() as tx,
        tx.update_snapshot().row_delta() as row_delta,
    ):
        row_delta.remove_deletes(dv).validate_deleted_files()


def test_row_delta_rejects_removing_a_referenced_data_file(catalog: Catalog) -> None:
    table = _create_v3_table(catalog, "row_delta_remove_referenced", [[10, 11]])
    data_file = _data_file(table, 10)

    with (
        pytest.raises(ValidationException, match="that are referenced by new delete files"),
        table.transaction() as tx,
        tx.update_snapshot().row_delta() as row_delta,
    ):
        row_delta.remove_rows(data_file).validate_data_files_exist([data_file.file_path])


def test_concurrent_row_delta_for_the_same_data_file_raises(catalog: Catalog) -> None:
    table = _create_v3_table(catalog, "row_delta_concurrent_same_file", [[10, 11, 12]])
    data_file = _data_file(table, 10)
    (first_dv,) = _write_dvs(table, {data_file.file_path: [0]})
    (second_dv,) = _write_dvs(table, {data_file.file_path: [1]})
    concurrent = catalog.load_table("default.row_delta_concurrent_same_file")

    _commit_row_delta(table, add_deletes=[first_dv])

    with pytest.raises(ValidationException, match=re.escape(f"Found concurrently added DV for {data_file.file_path}")):
        _commit_row_delta(concurrent, add_deletes=[second_dv])
    assert catalog.load_table("default.row_delta_concurrent_same_file").scan().to_arrow()["x"].to_pylist() == [11, 12]


def test_concurrent_row_delta_for_other_data_files_retries(catalog: Catalog) -> None:
    table = _create_v3_table(catalog, "row_delta_concurrent_other_file", [[10, 11], [20, 21]])
    first, second = _data_file(table, 10), _data_file(table, 20)
    (first_dv,) = _write_dvs(table, {first.file_path: [0]})
    (second_dv,) = _write_dvs(table, {second.file_path: [0]})
    concurrent = catalog.load_table("default.row_delta_concurrent_other_file")

    _commit_row_delta(table, add_deletes=[first_dv])
    _commit_row_delta(concurrent, add_deletes=[second_dv])

    refreshed = catalog.load_table("default.row_delta_concurrent_other_file")
    assert set(refreshed.scan().to_arrow()["x"].to_pylist()) == {11, 21}
    snapshot = refreshed.current_snapshot()
    assert snapshot is not None and snapshot.summary is not None
    assert snapshot.summary["total-delete-files"] == "2"


def test_concurrent_row_delta_validates_referenced_data_files_exist(catalog: Catalog) -> None:
    identifier = "default.row_delta_concurrent_removed_file"
    table = _create_v3_table(catalog, "row_delta_concurrent_removed_file", [[10, 11]])

    # an OVERWRITE snapshot removing the file always conflicts, a DELETE snapshot only when deleted files are validated
    for copy_on_write, validate_deleted_files, conflicts in [(True, False, True), (False, True, True), (False, False, False)]:
        data_file = _data_file(table, 10)
        (dv,) = _write_dvs(table, {data_file.file_path: [0]})
        concurrent = catalog.load_table(identifier)
        tx = table.transaction()
        row_delta = tx.update_snapshot().row_delta().add_deletes(dv).validate_data_files_exist([data_file.file_path])
        if validate_deleted_files:
            row_delta.validate_deleted_files()
        if copy_on_write:
            concurrent.delete("x == 11")
        else:
            concurrent.delete_files([data_file.file_path])
        row_delta.commit()

        if conflicts:
            with pytest.raises(
                ValidationException, match=re.escape(f"Data files were concurrently deleted: {[data_file.file_path]}")
            ):
                tx.commit_transaction()
        else:
            tx.commit_transaction()
        table = catalog.load_table(identifier)
        table.append(pa.table({"x": pa.array([10, 11], type=pa.int64())}))


def test_concurrent_row_delta_validates_no_conflicting_data_files(catalog: Catalog) -> None:
    table = _create_v3_table(catalog, "row_delta_concurrent_append", [[10, 11]])
    (dv,) = _write_dvs(table, {_data_file(table, 10).file_path: [0]})
    concurrent = catalog.load_table("default.row_delta_concurrent_append")
    concurrent.append(pa.table({"x": pa.array([10], type=pa.int64())}))

    with (
        pytest.raises(ValidationException, match="Found conflicting files that can contain records matching"),
        table.transaction() as tx,
        tx.update_snapshot().row_delta() as row_delta,
    ):
        row_delta.add_deletes(dv).conflict_detection_filter(EqualTo("x", 10)).validate_no_conflicting_data_files()


def test_concurrent_row_delta_validates_no_conflicting_delete_files(catalog: Catalog) -> None:
    for name, remove_data_file, message in [
        ("row_delta_concurrent_dv_filter", False, "Found new conflicting delete files that can apply to records matching"),
        ("row_delta_concurrent_dv_removed_file", True, "Cannot commit, found new delete for replace data file"),
    ]:
        table = _create_v3_table(catalog, name, [[10, 11]])
        data_file = _data_file(table, 10)
        (dv,) = _write_dvs(table, {data_file.file_path: [0]})
        new_rows = list(_dataframe_to_data_files(table.metadata, pa.table({"x": pa.array([30], type=pa.int64())}), table.io))
        tx = table.transaction()
        row_delta = (
            tx.update_snapshot().row_delta().conflict_detection_filter(EqualTo("x", 10)).validate_no_conflicting_delete_files()
        )
        if remove_data_file:
            row_delta.remove_rows(data_file)
        else:
            row_delta.add_rows(new_rows[0])
        _commit_row_delta(catalog.load_table(f"default.{name}"), add_deletes=[dv])
        row_delta.commit()

        with pytest.raises(ValidationException, match=message):
            tx.commit_transaction()
