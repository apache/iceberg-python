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
import gc
import re
import time
import uuid
import weakref
from collections import Counter
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any, cast
from urllib.parse import urlparse

import pyarrow as pa
import pytest

from pyiceberg import __version__
from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import ValidationException
from pyiceberg.expressions import AlwaysFalse
from pyiceberg.io import FileIO
from pyiceberg.io.pyarrow import _dataframe_to_data_files
from pyiceberg.manifest import DataFile, DataFileContent, FileFormat, ManifestContent, ManifestEntry, ManifestFile
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table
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
from pyiceberg.transforms import IdentityTransform
from pyiceberg.typedef import Record
from pyiceberg.types import (
    BooleanType,
    IntegerType,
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


def test_summary_get() -> None:
    summary = Summary(Operation.APPEND, **{"added-records": "3"})
    assert summary.get("added-records", "0") == "3"
    assert summary.get("operation", "unknown") == Operation.APPEND
    assert summary.get("OPERATION", "unknown") == Operation.APPEND
    assert summary.get("deleted-records", "0") == "0"
    assert summary.get("deleted-records", default="0") == "0"
    assert summary.get("deleted-records") is None

    # A key that is present with a None value does not fall back to the default
    summary["added-records"] = None
    assert summary.get("added-records", "0") is None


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


def test_snapshot_repr_escapes() -> None:
    snapshot = Snapshot(snapshot_id=1, manifest_list="s3://bucket/team's/list.avro", key_id=r"team\new")
    assert eval(repr(snapshot)) == snapshot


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


def test_invalid_summary_count() -> None:
    for name in ("added-records", "deleted-records"):
        summary = Summary(Operation.OVERWRITE, **{name: "oops"})
        with pytest.raises(ValueError, match=f"Could not parse summary property {name} to an int: oops"):
            update_snapshot_summaries(summary, {"total-records": "10"})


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


def test_ancestors_of_scans_snapshots_once(table_v2_with_extensive_snapshots: Table) -> None:
    class CountingList(list[Snapshot]):
        scans = 0

        def __iter__(self) -> Iterator[Snapshot]:
            self.scans += 1
            return super().__iter__()

    snapshots = CountingList(table_v2_with_extensive_snapshots.snapshots())
    metadata = table_v2_with_extensive_snapshots.metadata.model_copy(update={"snapshots": snapshots})

    ancestors = iter(ancestors_of(snapshots[-1], metadata))
    # The snapshots are not read before the first parent is needed.
    assert next(ancestors) == snapshots[-1]
    assert snapshots.scans == 0

    assert list(ancestors) == table_v2_with_extensive_snapshots.snapshots()[-2::-1]
    assert snapshots.scans == 1


def test_ancestors_of_follows_parent_ids(table_v2: Table) -> None:
    # 0 <- 1 <- 2, with 3 branching off 0
    root, child, grandchild, sibling = [
        Snapshot(snapshot_id=snapshot_id, parent_snapshot_id=parent_snapshot_id, manifest_list="s3://a/b/1.avro")
        for snapshot_id, parent_snapshot_id in [(0, None), (1, 0), (2, 1), (3, 0)]
    ]
    # Parents do not have to be listed before their children.
    metadata = table_v2.metadata.model_copy(update={"snapshots": [grandchild, sibling, child, root]})

    assert list(ancestors_of(grandchild, metadata)) == [grandchild, child, root]
    assert list(ancestors_of(sibling, metadata)) == [sibling, root]
    assert list(ancestors_of(None, metadata)) == []

    # The walk stops at an expired parent.
    metadata = metadata.model_copy(update={"snapshots": [grandchild, sibling, child]})
    assert list(ancestors_of(grandchild, metadata)) == [grandchild, child]
    assert list(ancestors_of(sibling, metadata)) == [sibling]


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


def test_latest_ancestor_at_epoch() -> None:
    from pyiceberg.table.metadata import TableMetadataV2

    before = Snapshot(snapshot_id=1, timestamp_ms=-1, manifest_list="before.avro")
    epoch = Snapshot(snapshot_id=2, parent_snapshot_id=1, timestamp_ms=0, manifest_list="epoch.avro")
    metadata = TableMetadataV2.model_construct(current_snapshot_id=2, snapshots=[before, epoch])

    assert latest_ancestor_before_timestamp(metadata, 1) == epoch
    assert latest_ancestor_before_timestamp(metadata, 0) == before
    assert latest_ancestor_before_timestamp(metadata, -1) is None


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


def test_overwrite_reads_each_parent_manifest_once(
    catalog: Catalog, arrow_table_simple: pa.Table, monkeypatch: pytest.MonkeyPatch
) -> None:
    catalog.create_namespace("default")
    table = catalog.create_table("default.overwrite_reads_each_parent_manifest_once", arrow_table_simple.schema)
    for _ in range(3):
        table.append(arrow_table_simple)

    table = catalog.load_table(table.name())
    snapshot = table.current_snapshot()
    assert snapshot is not None
    data_manifests = {
        manifest.manifest_path for manifest in snapshot.manifests(table.io) if manifest.content == ManifestContent.DATA
    }
    assert len(data_manifests) == 3

    file_to_delete = next(iter(table.scan().plan_files())).file
    reads: Counter[str] = Counter()
    original_fetch = ManifestFile.fetch_manifest_entry

    def counting_fetch(
        self: ManifestFile,
        io: FileIO,
        discard_deleted: bool = True,
        entry_filter: Callable[[ManifestEntry], bool] | None = None,
    ) -> list[ManifestEntry]:
        reads[self.manifest_path] += 1
        return original_fetch(self, io, discard_deleted=discard_deleted, entry_filter=entry_filter)

    monkeypatch.setattr(ManifestFile, "fetch_manifest_entry", counting_fetch)

    with table.transaction() as tx, tx.update_snapshot().overwrite() as overwrite:
        overwrite.delete_data_file(file_to_delete)

    assert set(reads) == data_manifests
    assert set(reads.values()) == {1}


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


def test_overwrite_missing_required_delete_does_not_leave_rewritten_manifest(
    catalog: Catalog, arrow_table_simple: pa.Table
) -> None:
    catalog.create_namespace("default")
    table = catalog.create_table(
        "default.overwrite_missing_required_delete_does_not_leave_rewritten_manifest", arrow_table_simple.schema
    )
    kept_file = _write_data_file(table, arrow_table_simple)
    deleted_file = _write_data_file(table, arrow_table_simple)
    with table.transaction() as tx, tx.update_snapshot().fast_append() as append:
        append.append_data_file(kept_file)
        append.append_data_file(deleted_file)

    table = catalog.load_table(table.name())
    missing_file = _write_data_file(table, arrow_table_simple)

    with (
        pytest.raises(ValidationException, match="Missing required files to delete"),
        table.transaction() as tx,
        tx.update_snapshot().overwrite() as overwrite,
    ):
        overwrite.delete_data_file(deleted_file)
        overwrite.delete_data_file(missing_file)

    metadata_path = Path(urlparse(table.location()).path) / "metadata"
    assert not any(metadata_path.glob(f"{overwrite.commit_uuid}-m*.avro"))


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


def test_snapshot_timestamp_after_parent(table_v2: Table) -> None:
    from unittest import mock

    from pyiceberg.table.update import AddSnapshotUpdate
    from pyiceberg.table.update.snapshot import _FastAppendFiles

    parent = table_v2.current_snapshot()
    assert parent is not None
    future_ms = int(time.time() * 1000) + 3_600_000
    table_v2.metadata = table_v2.metadata.model_copy(
        update={
            "snapshots": [
                snapshot.model_copy(update={"timestamp_ms": future_ms})
                if snapshot.snapshot_id == parent.snapshot_id
                else snapshot
                for snapshot in table_v2.metadata.snapshots
            ]
        }
    )
    append = _FastAppendFiles(operation=Operation.APPEND, transaction=table_v2.transaction(), io=table_v2.io)

    with (
        mock.patch("pyiceberg.table.update.snapshot.write_manifest_list"),
        mock.patch.object(_FastAppendFiles, "_manifests", return_value=[]),
    ):
        (add_snapshot, *_), _ = append._commit()

    assert isinstance(add_snapshot, AddSnapshotUpdate)
    assert add_snapshot.snapshot.parent_snapshot_id == parent.snapshot_id
    assert add_snapshot.snapshot.timestamp_ms == future_ms + 1


def test_snapshot_timestamp_uses_current_time(table_v2: Table) -> None:
    from unittest import mock

    from pyiceberg.table.update import AddSnapshotUpdate
    from pyiceberg.table.update.snapshot import _FastAppendFiles

    append = _FastAppendFiles(operation=Operation.APPEND, transaction=table_v2.transaction(), io=table_v2.io)
    before_ms = int(time.time() * 1000)

    with (
        mock.patch("pyiceberg.table.update.snapshot.write_manifest_list"),
        mock.patch.object(_FastAppendFiles, "_manifests", return_value=[]),
    ):
        (add_snapshot, *_), _ = append._commit()

    assert isinstance(add_snapshot, AddSnapshotUpdate)
    assert add_snapshot.snapshot.timestamp_ms >= before_ms
