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
import gzip
import json
import re
import sys
import uuid
import warnings
from copy import copy
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest
from pydantic import BaseModel, TypeAdapter, ValidationError
from pytest_lazy_fixtures import lf

from pyiceberg.catalog import Catalog
from pyiceberg.catalog.noop import NoopCatalog
from pyiceberg.exceptions import CommitFailedException, ValidationException
from pyiceberg.exceptions import ValidationError as IcebergValidationError
from pyiceberg.expressions import (
    AlwaysTrue,
    And,
    BooleanExpression,
    EqualTo,
    In,
    IsNaN,
    IsNull,
    StartsWith,
)
from pyiceberg.expressions.visitors import bind
from pyiceberg.io import PY_IO_IMPL, FileIO, load_file_io
from pyiceberg.manifest import DataFile, FileFormat
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.serializers import ToOutputFile
from pyiceberg.table import (
    CommitTableRequest,
    FileScanTask,
    StagedTable,
    StaticTable,
    Table,
    TableIdentifier,
    TableProperties,
    Transaction,
)
from pyiceberg.table.labels import Labels
from pyiceberg.table.metadata import EncryptedKey, TableMetadataUtil, TableMetadataV1, TableMetadataV2, _generate_snapshot_id
from pyiceberg.table.metadata_columns import LAST_UPDATED_SEQUENCE_NUMBER, ROW_ID, project_schema, split_selected_fields
from pyiceberg.table.refs import MAIN_BRANCH, SnapshotRef, SnapshotRefType
from pyiceberg.table.snapshots import (
    MetadataLogEntry,
    Operation,
    Snapshot,
    SnapshotLogEntry,
    Summary,
)
from pyiceberg.table.sorting import (
    UNSORTED_SORT_ORDER,
    NullOrder,
    SortDirection,
    SortField,
    SortOrder,
)
from pyiceberg.table.statistics import BlobMetadata, PartitionStatisticsFile, StatisticsFile
from pyiceberg.table.update import (
    AddEncryptionKeyUpdate,
    AddPartitionSpecUpdate,
    AddSchemaUpdate,
    AddSnapshotUpdate,
    AddSortOrderUpdate,
    AssertCreate,
    AssertCurrentSchemaId,
    AssertDefaultSortOrderId,
    AssertDefaultSpecId,
    AssertLastAssignedFieldId,
    AssertLastAssignedPartitionId,
    AssertRefSnapshotId,
    AssertTableUUID,
    RemoveEncryptionKeyUpdate,
    RemovePartitionSpecsUpdate,
    RemovePartitionStatisticsUpdate,
    RemovePropertiesUpdate,
    RemoveSchemasUpdate,
    RemoveSnapshotRefUpdate,
    RemoveSnapshotsUpdate,
    RemoveStatisticsUpdate,
    SetCurrentSchemaUpdate,
    SetDefaultSortOrderUpdate,
    SetDefaultSpecUpdate,
    SetPartitionStatisticsUpdate,
    SetPropertiesUpdate,
    SetSnapshotRefUpdate,
    SetStatisticsUpdate,
    TableUpdate,
    _apply_table_update,
    _TableMetadataUpdateContext,
    update_table_metadata,
)
from pyiceberg.table.update.schema import UpdateSchema
from pyiceberg.transforms import (
    BucketTransform,
    DayTransform,
    IdentityTransform,
    TruncateTransform,
    VoidTransform,
)
from pyiceberg.typedef import Record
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
    TimestampType,
    TimestamptzType,
    TimeType,
    UUIDType,
)
from tests.table.test_commit_retry import commit_partition_position_delete


def test_schema(table_v2: Table) -> None:
    assert table_v2.schema() == Schema(
        NestedField(field_id=1, name="x", field_type=LongType(), required=True),
        NestedField(field_id=2, name="y", field_type=LongType(), required=True, doc="comment"),
        NestedField(field_id=3, name="z", field_type=LongType(), required=True),
        identifier_field_ids=[1, 2],
    )
    assert table_v2.schema().schema_id == 1


def test_schemas(table_v2: Table) -> None:
    assert table_v2.schemas() == {
        0: Schema(
            NestedField(field_id=1, name="x", field_type=LongType(), required=True),
            identifier_field_ids=[],
        ),
        1: Schema(
            NestedField(field_id=1, name="x", field_type=LongType(), required=True),
            NestedField(field_id=2, name="y", field_type=LongType(), required=True, doc="comment"),
            NestedField(field_id=3, name="z", field_type=LongType(), required=True),
            identifier_field_ids=[1, 2],
        ),
    }
    assert table_v2.schemas()[0].schema_id == 0
    assert table_v2.schemas()[1].schema_id == 1


def test_spec(table_v2: Table) -> None:
    assert table_v2.spec() == PartitionSpec(
        PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="x"), spec_id=0
    )


def test_specs(table_v2: Table) -> None:
    assert table_v2.specs() == {
        0: PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="x"), spec_id=0)
    }


def test_sort_order(table_v2: Table) -> None:
    assert table_v2.sort_order() == SortOrder(
        SortField(source_id=2, transform=IdentityTransform(), direction=SortDirection.ASC, null_order=NullOrder.NULLS_FIRST),
        SortField(
            source_id=3,
            transform=BucketTransform(num_buckets=4),
            direction=SortDirection.DESC,
            null_order=NullOrder.NULLS_LAST,
        ),
        order_id=3,
    )


def test_sort_orders(table_v2: Table) -> None:
    assert table_v2.sort_orders() == {
        3: SortOrder(
            SortField(source_id=2, transform=IdentityTransform(), direction=SortDirection.ASC, null_order=NullOrder.NULLS_FIRST),
            SortField(
                source_id=3,
                transform=BucketTransform(num_buckets=4),
                direction=SortDirection.DESC,
                null_order=NullOrder.NULLS_LAST,
            ),
            order_id=3,
        )
    }


def test_location(table_v2: Table) -> None:
    assert table_v2.location() == "s3://bucket/test/location"


def test_labels_default_to_empty(table_v2: Table) -> None:
    assert table_v2.labels == Labels()


def test_current_snapshot(table_v2: Table) -> None:
    assert table_v2.current_snapshot() == Snapshot(
        snapshot_id=3055729675574597004,
        parent_snapshot_id=3051729675574597004,
        sequence_number=1,
        timestamp_ms=1555100955770,
        manifest_list="s3://a/b/2.avro",
        summary=Summary(operation=Operation.APPEND),
        schema_id=1,
    )


def test_snapshot_by_id(table_v2: Table) -> None:
    assert table_v2.snapshot_by_id(3055729675574597004) == Snapshot(
        snapshot_id=3055729675574597004,
        parent_snapshot_id=3051729675574597004,
        sequence_number=1,
        timestamp_ms=1555100955770,
        manifest_list="s3://a/b/2.avro",
        summary=Summary(operation=Operation.APPEND),
        schema_id=1,
    )


def test_snapshot_by_timestamp(table_v2: Table) -> None:
    assert table_v2.snapshot_as_of_timestamp(1515100955770) == Snapshot(
        snapshot_id=3051729675574597004,
        parent_snapshot_id=None,
        sequence_number=0,
        timestamp_ms=1515100955770,
        manifest_list="s3://a/b/1.avro",
        summary=Summary(Operation.APPEND),
        schema_id=None,
    )
    assert table_v2.snapshot_as_of_timestamp(1515100955770, inclusive=False) is None


def test_snapshot_by_timestamp_with_unordered_snapshot_log(table_v2: Table) -> None:
    # Writers with slightly skewed clocks can append snapshot log entries out of timestamp order
    first, second = table_v2.metadata.snapshot_log
    now = second.timestamp_ms
    log = [
        SnapshotLogEntry(snapshot_id=second.snapshot_id, timestamp_ms=now),
        SnapshotLogEntry(snapshot_id=first.snapshot_id, timestamp_ms=now - 10_000),
    ]
    table_v2.metadata = table_v2.metadata.model_copy(update={"snapshot_log": log})

    latest = table_v2.snapshot_as_of_timestamp(now)
    assert latest is not None
    assert latest.snapshot_id == second.snapshot_id

    earlier = table_v2.snapshot_as_of_timestamp(now - 5_000)
    assert earlier is not None
    assert earlier.snapshot_id == first.snapshot_id

    assert table_v2.snapshot_as_of_timestamp(now - 10_000, inclusive=False) is None

    # On equal timestamps the later entry wins
    tied = [SnapshotLogEntry(snapshot_id=first.snapshot_id, timestamp_ms=now), log[0]]
    table_v2.metadata = table_v2.metadata.model_copy(update={"snapshot_log": tied})
    result = table_v2.snapshot_as_of_timestamp(now)
    assert result is not None
    assert result.snapshot_id == second.snapshot_id


def test_snapshot_by_id_does_not_exist(table_v2: Table) -> None:
    assert table_v2.snapshot_by_id(-1) is None


def test_snapshot_by_name(table_v2: Table) -> None:
    assert table_v2.snapshot_by_name("test") == Snapshot(
        snapshot_id=3051729675574597004,
        parent_snapshot_id=None,
        sequence_number=0,
        timestamp_ms=1515100955770,
        manifest_list="s3://a/b/1.avro",
        summary=Summary(operation=Operation.APPEND),
        schema_id=None,
    )


def test_snapshot_by_name_does_not_exist(table_v2: Table) -> None:
    assert table_v2.snapshot_by_name("doesnotexist") is None


def test_repr(table_v2: Table) -> None:
    expected = """table(
  1: x: required long,
  2: y: required long (comment),
  3: z: required long
),
partition by: [x],
sort order: [2 ASC NULLS FIRST, bucket[4](3) DESC NULLS LAST],
snapshot: Operation.APPEND: id=3055729675574597004, parent_id=3051729675574597004, schema_id=1"""
    assert repr(table_v2) == expected


def test_history(table_v2: Table) -> None:
    assert table_v2.history() == [
        SnapshotLogEntry(snapshot_id=3051729675574597004, timestamp_ms=1515100955770),
        SnapshotLogEntry(snapshot_id=3055729675574597004, timestamp_ms=1555100955770),
    ]


@pytest.mark.parametrize(
    "table_fixture",
    [
        pytest.param(lf("table_v2"), id="parquet"),
        pytest.param(lf("table_v2_orc"), id="orc"),
    ],
)
def test_table_scan_select(table_fixture: Table) -> None:
    scan = table_fixture.scan()
    assert scan.selected_fields == ("*",)
    assert scan.select("a", "b").selected_fields == ("a", "b")
    assert scan.select("a", "c").select("a").selected_fields == ("a",)


def test_table_scan_select_chained_case_insensitive_and_wildcard(table_v2: Table, table_v3: Table) -> None:
    scan = table_v2.scan(case_sensitive=False)

    assert scan.select("X", "Y").select("x").selected_fields == ("X",)
    assert scan.select("x", "y").select("X").selected_fields == ("x",)
    assert [field.name for field in scan.select("X", "Y").select("x").projection().fields] == ["x"]
    assert scan.select("x", "y").select("*").selected_fields == ("x", "y")
    assert table_v2.scan().select("x", "y").select("*").selected_fields == ("x", "y")
    assert table_v2.scan().select("x", "y").select("*", "y").selected_fields == ("x", "y")
    assert table_v2.scan().select("x", "y").select("X").selected_fields == ()
    assert table_v2.scan().select("y", "x").select("x", "y").selected_fields == ("y", "x")
    assert table_v3.scan().select("*", "_row_id").selected_fields == ("*", "_row_id")
    assert table_v3.scan().select("*", "_row_id").projection().fields == (*table_v3.schema().fields, ROW_ID)


def test_table_scan_row_filter(table_v2: Table) -> None:
    scan = table_v2.scan()
    assert scan.row_filter == AlwaysTrue()
    assert scan.filter(EqualTo("x", 10)).row_filter == EqualTo("x", 10)
    assert scan.filter(EqualTo("x", 10)).filter(In("y", (10, 11))).row_filter == And(EqualTo("x", 10), In("y", (10, 11)))


def test_table_scan_ref(table_v2: Table) -> None:
    scan = table_v2.scan()
    assert scan.use_ref("test").snapshot_id == 3051729675574597004


@pytest.mark.parametrize(
    "snapshot_id, expected_snapshot_id",
    [(None, 3055729675574597004), (0, 0), (3051729675574597004, 3051729675574597004)],
)
def test_table_scan_snapshot(table_v2: Table, snapshot_id: int | None, expected_snapshot_id: int) -> None:
    table_v2.metadata.snapshots.append(
        Snapshot(snapshot_id=0, timestamp_ms=1515100955769, manifest_list="s3://a/b/zero.avro", schema_id=0)
    )

    snapshot = table_v2.scan(snapshot_id=snapshot_id).snapshot()

    assert snapshot is not None
    assert snapshot.snapshot_id == expected_snapshot_id


def test_table_scan_missing_snapshot_zero(table_v2: Table) -> None:
    assert table_v2.scan(snapshot_id=0).snapshot() is None


def test_table_scan_plan_files_missing_snapshot(table_v2: Table) -> None:
    # table_v2 has no snapshot with id 0, so planning raises the same error as projection() and to_arrow()
    scan = table_v2.scan(snapshot_id=0)

    with pytest.raises(ValueError, match="Snapshot not found: 0"):
        scan.plan_files()

    with pytest.raises(ValueError, match="Snapshot not found: 0"):
        scan.count()


@pytest.mark.parametrize("snapshot_id", [0, 3051729675574597004])
def test_table_scan_ref_cannot_override_snapshot(table_v2: Table, snapshot_id: int) -> None:
    with pytest.raises(ValueError, match=f"Cannot override ref, already set snapshot id={snapshot_id}"):
        table_v2.scan(snapshot_id=snapshot_id).use_ref("test")


def test_table_scan_ref_does_not_exists(table_v2: Table) -> None:
    scan = table_v2.scan()

    with pytest.raises(ValueError) as exc_info:
        _ = scan.use_ref("boom")

    assert "Cannot scan unknown ref=boom" in str(exc_info.value)


def test_table_scan_ref_projects_branch_with_table_schema_and_tag_with_snapshot_schema(catalog: Catalog) -> None:
    import pyarrow as pa

    catalog.create_namespace("default")
    table = catalog.create_table("default.refs", schema=Schema(NestedField(1, "x", LongType(), required=False)))
    table.append(pa.table({"x": pa.array([1], pa.int64())}))
    snapshot_id = table.metadata.current_snapshot_id
    assert snapshot_id is not None
    table.manage_snapshots().create_branch(snapshot_id, "b").create_tag(snapshot_id, "t").commit()

    with table.update_schema() as update:
        update.add_column("y", StringType())

    # A schema change does not create a snapshot, so the branch tip still names the old schema
    assert table.scan().use_ref("b").to_arrow().to_pylist() == [{"x": 1, "y": None}]
    assert table.scan().use_ref(MAIN_BRANCH).to_arrow().to_pylist() == [{"x": 1, "y": None}]
    assert table.scan().use_ref("t").to_arrow().to_pylist() == [{"x": 1}]
    assert table.scan(snapshot_id=snapshot_id).to_arrow().to_pylist() == [{"x": 1}]


def test_table_scan_projection_full_schema(table_v2: Table) -> None:
    scan = table_v2.scan()
    projection_schema = scan.select("x", "y", "z").projection()
    assert projection_schema == Schema(
        NestedField(field_id=1, name="x", field_type=LongType(), required=True),
        NestedField(field_id=2, name="y", field_type=LongType(), required=True, doc="comment"),
        NestedField(field_id=3, name="z", field_type=LongType(), required=True),
        identifier_field_ids=[1, 2],
    )
    assert projection_schema.schema_id == 1


def test_table_scan_projection_single_column(table_v2: Table) -> None:
    scan = table_v2.scan()
    projection_schema = scan.select("y").projection()
    assert projection_schema == Schema(
        NestedField(field_id=2, name="y", field_type=LongType(), required=True, doc="comment"),
        identifier_field_ids=[2],
    )
    assert projection_schema.schema_id == 1


def test_table_scan_projection_single_column_case_sensitive(table_v2: Table) -> None:
    scan = table_v2.scan()
    projection_schema = scan.with_case_sensitive(False).select("Y").projection()
    assert projection_schema == Schema(
        NestedField(field_id=2, name="y", field_type=LongType(), required=True, doc="comment"),
        identifier_field_ids=[2],
    )
    assert projection_schema.schema_id == 1


def test_case_insensitive_operations_raise_on_case_variant_columns(catalog: Catalog) -> None:
    """A case-insensitive lookup of ID on a table with ID and id raises, instead of acting on the id column."""
    import pyarrow as pa

    catalog.create_namespace("default")
    schema = Schema(NestedField(1, "ID", LongType(), required=False), NestedField(2, "id", LongType(), required=False))
    table = catalog.create_table("default.case_variants", schema=schema)
    table.append(pa.table({"ID": pa.array([5, 6], pa.int64()), "id": pa.array([7, 5], pa.int64())}))
    collision = "Cannot build lower case index: ID and id collide"

    with pytest.raises(ValueError, match=collision):
        table.delete("ID = 5", case_sensitive=False)
    with pytest.raises(ValueError, match=collision):
        table.scan(row_filter=EqualTo("ID", 5), case_sensitive=False).to_arrow()
    with pytest.raises(ValueError, match=collision):
        table.update_sort_order(case_sensitive=False).asc("ID", IdentityTransform()).commit()
    with pytest.raises(ValueError, match=collision), table.update_schema(case_sensitive=False) as update:
        update.delete_column("ID")
    with pytest.raises(ValueError, match=collision), table.update_schema(case_sensitive=False) as update:
        update.rename_column("ID", "key")
    with pytest.raises(ValueError, match=collision), table.update_schema(case_sensitive=False) as update:
        update.add_column("Id", LongType())
    with pytest.raises(ValueError, match=collision), table.update_schema(case_sensitive=False) as update:
        update.move_first("ID")

    reloaded = catalog.load_table("default.case_variants")
    assert reloaded.schema() == schema
    assert sorted((row["ID"], row["id"]) for row in reloaded.scan().to_arrow().to_pylist()) == [(5, 7), (6, 5)]


def test_case_sensitive_and_unambiguous_operations_are_unchanged(catalog: Catalog) -> None:
    """Exact-case lookups still resolve each column on a table with ID and id, and unambiguous names work case-insensitively."""
    import pyarrow as pa

    catalog.create_namespace("default")
    schema = Schema(NestedField(1, "ID", LongType(), required=False), NestedField(2, "id", LongType(), required=False))
    table = catalog.create_table("default.case_variants_exact", schema=schema)
    table.append(pa.table({"ID": pa.array([5, 6], pa.int64()), "id": pa.array([7, 5], pa.int64())}))

    assert table.scan(row_filter=EqualTo("ID", 5)).to_arrow()["id"].to_pylist() == [7]
    table.delete("ID = 5")
    assert sorted((row["ID"], row["id"]) for row in table.scan().to_arrow().to_pylist()) == [(6, 5)]

    unambiguous = catalog.create_table("default.unambiguous", schema=Schema(NestedField(1, "ID", LongType(), required=False)))
    unambiguous.append(pa.table({"ID": pa.array([5, 6], pa.int64())}))
    unambiguous.delete("id = 5", case_sensitive=False)
    assert unambiguous.scan().to_arrow()["ID"].to_pylist() == [6]


def test_append_arrow_table_with_duplicate_field_ids_raises(catalog: Catalog) -> None:
    """Two Arrow columns sharing one PARQUET:field_id must not append as one column."""
    import pyarrow as pa

    catalog.create_namespace("default")
    schema = Schema(
        NestedField(1, "full_name", StringType(), required=False),
        NestedField(2, "other", StringType(), required=False),
    )
    table = catalog.create_table("default.duplicate_field_ids", schema=schema)
    arrow_schema = pa.schema(
        [
            pa.field("full_name", pa.string(), metadata={"PARQUET:field_id": "1"}),
            pa.field("other", pa.string(), metadata={"PARQUET:field_id": "1"}),
        ]
    )
    df = pa.Table.from_arrays([pa.array(["a"]), pa.array(["z"])], schema=arrow_schema)

    with pytest.raises(ValueError, match="multiple fields for id 1: full_name and other"):
        table.append(df)

    # An extra column must not turn this into a more-columns error either
    arrow_schema_with_extra = pa.schema(
        [
            pa.field("full_name", pa.string(), metadata={"PARQUET:field_id": "1"}),
            pa.field("other", pa.string(), metadata={"PARQUET:field_id": "1"}),
            pa.field("extra", pa.string(), metadata={"PARQUET:field_id": "3"}),
        ]
    )
    df_with_extra = pa.Table.from_arrays([pa.array(["a"]), pa.array(["z"]), pa.array(["e"])], schema=arrow_schema_with_extra)
    with pytest.raises(ValueError, match="multiple fields for id 1: full_name and other"):
        table.append(df_with_extra)

    assert table.scan().to_arrow().num_rows == 0


def test_table_scan_projection_unknown_column(table_v2: Table) -> None:
    scan = table_v2.scan()

    with pytest.raises(ValueError) as exc_info:
        _ = scan.select("a").projection()

    assert "Could not find column: 'a'" in str(exc_info.value)


def test_time_travel_row_filter_after_drop_and_readd(catalog: Catalog, arrow_table_simple: pa.Table) -> None:
    catalog.create_namespace("default")
    table = catalog.create_table("default.readded_column", schema=arrow_table_simple.schema)
    table.append(arrow_table_simple)
    snapshot = table.current_snapshot()
    assert snapshot is not None
    table.manage_snapshots().create_tag(snapshot.snapshot_id, "before_schema_change").commit()

    with table.update_schema() as update:
        update.delete_column("bar")
    with table.update_schema() as update:
        update.add_column("bar", IntegerType())

    for scan in (
        table.scan(snapshot_id=snapshot.snapshot_id, row_filter="bar >= 2"),
        table.scan(row_filter="BAR >= 2", case_sensitive=False).use_ref("before_schema_change"),
    ):
        for selected_fields in (("*",), ("foo",)):
            projected_scan = scan.select(*selected_fields)
            expected = arrow_table_simple.slice(1)
            if selected_fields != ("*",):
                expected = expected.select(selected_fields)
            assert projected_scan.to_arrow().to_pydict() == expected.to_pydict()
            assert projected_scan.to_arrow_batch_reader().read_all().to_pydict() == expected.to_pydict()
            assert projected_scan.count() == 2

    for current_scan in (table.scan(row_filter="bar >= 2"), table.incremental_append_scan(row_filter="bar >= 2")):
        assert current_scan.to_arrow().num_rows == 0
        assert current_scan.to_arrow_batch_reader().read_all().num_rows == 0
    assert table.scan(row_filter="bar >= 2").count() == 0
    assert table.scan(row_filter="bar IS NULL").count() == 3


def test_branch_row_filter_after_drop_and_readd(catalog: Catalog, arrow_table_simple: pa.Table) -> None:
    catalog.create_namespace("default")
    table = catalog.create_table("default.branch_column_replacement", schema=arrow_table_simple.schema)
    table.append(arrow_table_simple)
    snapshot = table.current_snapshot()
    assert snapshot is not None
    table.manage_snapshots().create_branch(snapshot.snapshot_id, "audit").create_tag(snapshot.snapshot_id, "before").commit()

    with table.update_schema() as update:
        update.delete_column("bar")
    with table.update_schema() as update:
        update.add_column("bar", IntegerType())

    expected = {"foo": ["a", "b", "c"], "baz": [True, False, True], "bar": [None, None, None]}
    for branch in (MAIN_BRANCH, "audit"):
        scan = table.scan().use_ref(branch)
        filtered = scan.with_case_sensitive(False).filter("BAR >= 2").select("foo")
        assert filtered.to_arrow().to_pydict() == {"foo": []}
        assert filtered.to_arrow_batch_reader().read_all().to_pydict() == {"foo": []}
        assert filtered.count() == 0
        assert scan.projection() == table.schema()
        assert scan.to_arrow().to_pydict() == expected
        assert scan.to_arrow_batch_reader().read_all().to_pydict() == expected
        assert scan.filter("bar IS NULL").count() == 3

    for scan in (table.scan(snapshot_id=snapshot.snapshot_id), table.scan().use_ref("before")):
        assert scan.to_arrow().to_pydict() == arrow_table_simple.to_pydict()
        assert scan.filter("bar >= 2").select("foo").to_arrow().to_pydict() == {"foo": ["b", "c"]}


def test_branch_row_filter_after_column_rename(catalog: Catalog, arrow_table_simple: pa.Table) -> None:
    catalog.create_namespace("default")
    table = catalog.create_table("default.branch_column_rename", schema=arrow_table_simple.schema)
    table.append(arrow_table_simple)
    snapshot = table.current_snapshot()
    assert snapshot is not None
    table.manage_snapshots().create_branch(snapshot.snapshot_id, "audit").commit()
    with table.update_schema() as update:
        update.rename_column("bar", "score")

    for branch in (MAIN_BRANCH, "audit"):
        scan = table.scan().use_ref(branch)
        filtered = scan.with_case_sensitive(False).filter("SCORE >= 2").select("foo")
        assert filtered.to_arrow().to_pydict() == {"foo": ["b", "c"]}
        assert filtered.to_arrow_batch_reader().read_all().to_pydict() == {"foo": ["b", "c"]}
        assert filtered.count() == 2
        assert scan.projection() == table.schema()
        assert scan.to_arrow().to_pydict() == {"foo": ["a", "b", "c"], "score": [1, 2, 3], "baz": [True, False, True]}
        with pytest.raises(ValueError, match="Could not find field with name bar"):
            scan.filter("bar >= 2").to_arrow()


def test_time_travel_row_filter_after_partition_column_rename(catalog: Catalog, arrow_table_simple: pa.Table) -> None:
    catalog.create_namespace("default")
    table = catalog.create_table("default.renamed_partition_column", schema=arrow_table_simple.schema)
    with table.update_spec() as update:
        update.add_identity("baz")
    table.append(arrow_table_simple)
    snapshot = table.current_snapshot()
    assert snapshot is not None
    with table.update_schema() as update:
        update.rename_column("baz", "enabled")
        update.add_column("added", IntegerType())

    scan = table.scan(snapshot_id=snapshot.snapshot_id, row_filter="baz = false", selected_fields=("foo",))
    tasks = list(scan.plan_files())
    assert len(tasks) == 1
    assert tasks[0].residual == AlwaysTrue()
    assert scan.to_arrow().to_pydict() == {"foo": ["b"]}
    assert scan.to_arrow_batch_reader().read_all().to_pydict() == {"foo": ["b"]}
    assert scan.count() == 1

    for column, row_filter in (("enabled", "enabled = false"), ("added", "added = 1")):
        with pytest.raises(ValueError, match=f"Could not find field with name {column}"):
            table.scan(snapshot_id=snapshot.snapshot_id, row_filter=row_filter).to_arrow()
    assert table.scan(row_filter="enabled = false", selected_fields=("foo",)).to_arrow().to_pydict() == {"foo": ["b"]}


def test_delete_after_column_rename_uses_current_schema(catalog: Catalog, arrow_table_simple: pa.Table) -> None:
    catalog.create_namespace("default")
    for branch in (MAIN_BRANCH, "audit"):
        table = catalog.create_table(f"default.delete_after_rename_{branch}", schema=arrow_table_simple.schema)
        table.append(arrow_table_simple)
        snapshot = table.current_snapshot()
        assert snapshot is not None
        if branch != MAIN_BRANCH:
            table.manage_snapshots().create_branch(snapshot.snapshot_id, branch).commit()
        with table.update_schema() as update:
            update.rename_column("bar", "score")

        table.delete("score >= 2", branch=branch)
        assert table.scan().use_ref(branch).to_arrow().to_pydict() == {"foo": ["a"], "score": [1], "baz": [True]}
        if branch != MAIN_BRANCH:
            assert table.scan().count() == 3


def test_table_scan_projection_row_lineage_columns(table_v3: Table) -> None:
    projection_schema = table_v3.scan().select("x", "_row_id", "_last_updated_sequence_number").projection()
    assert projection_schema == Schema(
        NestedField(field_id=1, name="x", field_type=LongType(), required=True),
        ROW_ID,
        LAST_UPDATED_SEQUENCE_NUMBER,
        identifier_field_ids=[1],
    )
    assert projection_schema.schema_id == 1


def test_table_scan_projection_row_lineage_columns_with_star(table_v3: Table) -> None:
    projection_schema = table_v3.scan(selected_fields=("*", "_row_id")).projection()
    assert projection_schema.fields == (*table_v3.schema().fields, ROW_ID)


def test_table_scan_projection_row_lineage_columns_case_insensitive(table_v3: Table) -> None:
    projection_schema = table_v3.scan().with_case_sensitive(False).select("X", "_ROW_ID").projection()
    assert [field.name for field in projection_schema.fields] == ["x", "_row_id"]


def test_table_scan_projection_row_lineage_columns_case_sensitive(table_v3: Table) -> None:
    with pytest.raises(ValueError, match="Could not find column: '_ROW_ID'"):
        table_v3.scan().select("x", "_ROW_ID").projection()


def test_table_scan_projection_row_lineage_columns_before_v3(table_v2: Table) -> None:
    with pytest.raises(ValueError, match="Cannot select _row_id: row lineage requires format version 3"):
        table_v2.scan().select("x", "_row_id").projection()


def test_incremental_append_scan_projection_row_lineage_columns(table_v3: Table) -> None:
    projection_schema = table_v3.incremental_append_scan(selected_fields=("x", "_row_id")).projection()
    assert [field.name for field in projection_schema.fields] == ["x", "_row_id"]


def test_project_schema_prefers_schema_column_over_metadata_column() -> None:
    schema = Schema(NestedField(field_id=1, name="_row_id", field_type=LongType(), required=True))
    assert project_schema(schema, ("_row_id",), case_sensitive=True, format_version=3) == schema
    assert split_selected_fields(schema, ("_row_id", "_last_updated_sequence_number"), case_sensitive=True) == (
        ("_row_id",),
        (LAST_UPDATED_SEQUENCE_NUMBER,),
    )


def test_data_scan_plan_files_no_current_snapshot(example_table_metadata_no_snapshot_v1: dict[str, Any]) -> None:
    table = Table(
        identifier=("default", "test_no_snapshot"),
        metadata=TableMetadataV1(**example_table_metadata_no_snapshot_v1),
        metadata_location="s3://bucket/test/metadata.json",
        io=load_file_io(),
        catalog=NoopCatalog("noop"),
    )
    assert table.current_snapshot() is None

    scan = table.scan()
    assert list(scan.plan_files()) == []
    assert scan.count() == 0
    assert len(scan.to_arrow()) == 0


def test_data_scan_count_respects_limit(catalog: Catalog) -> None:
    import pyarrow as pa

    catalog.create_namespace("default")
    schema = Schema(NestedField(1, "id", LongType(), required=False))
    table = catalog.create_table("default.count_limit", schema=schema)
    for start in (0, 5, 10):
        table.append(pa.Table.from_pylist([{"id": i} for i in range(start, start + 5)], schema=schema.as_arrow()))

    # Counted from the file metadata
    for limit, expected in [(1, 1), (5, 5), (7, 7), (15, 15), (20, 15)]:
        assert table.scan(limit=limit).count() == expected

    # Counted by reading the files, as the residual filter has to be evaluated
    assert table.scan(row_filter="id >= 3").count() == 12
    for limit, expected in [(1, 1), (4, 4), (12, 12), (20, 12)]:
        assert table.scan(row_filter="id >= 3", limit=limit).count() == expected


def _corrupt_column(table: Table, name: str) -> None:
    """Overwrite a column in all data files, so that reading it fails."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    for task in table.scan().plan_files():
        with table.io.new_input(task.file.file_path).open() as input_stream:
            content = bytearray(input_stream.read())
        row_group = pq.read_metadata(pa.BufferReader(bytes(content))).row_group(0)
        for column in map(row_group.column, range(row_group.num_columns)):
            if column.path_in_schema == name:
                start = column.dictionary_page_offset or column.data_page_offset
                content[start : start + column.total_compressed_size] = bytes(column.total_compressed_size)
        with table.io.new_output(task.file.file_path).create(overwrite=True) as output_stream:
            output_stream.write(content)


def test_data_scan_count_only_reads_filter_columns(catalog: Catalog) -> None:
    import pyarrow as pa

    catalog.create_namespace("default")
    schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "text", StringType(), required=False),
        NestedField(
            3,
            "point",
            StructType(NestedField(4, "x", LongType(), required=False), NestedField(5, "y", LongType(), required=False)),
            required=False,
        ),
    )
    table = catalog.create_table("default.count_columns", schema=schema)
    rows = [{"id": i, "text": f"text-{i}", "point": {"x": i, "y": None if i < 2 else i}} for i in range(5)]
    table.append(pa.Table.from_pylist(rows, schema=table.schema().as_arrow()))
    with table.update_schema() as update:
        update.add_column("added", LongType())

    _corrupt_column(table, "text")
    with pytest.raises(OSError):
        table.scan(row_filter="id >= 3").to_arrow()

    for row_filter, limit, expected in [
        ("id >= 3", None, 2),
        ("id >= 1", 2, 2),
        ("point.y is null", None, 2),
        ("id >= 3 and point.y = 4", None, 1),
        ("id >= 3 and added is null", None, 2),
        ("id >= 3 and added = 1", None, 0),
    ]:
        assert table.scan(row_filter=row_filter, limit=limit).count() == expected, row_filter

    # The selected fields are not read, but have to exist
    assert table.scan(row_filter="id >= 3", selected_fields=("text",)).count() == 2
    with pytest.raises(ValueError, match="Could not find column: 'unknown'"):
        table.scan(row_filter="id >= 3", selected_fields=("unknown",)).count()
    # Also when the count comes from metadata only
    with pytest.raises(ValueError, match="Could not find column: 'unknown'"):
        table.scan(selected_fields=("unknown",)).count()


def test_data_scan_count_with_positional_deletes_only_reads_filter_columns(catalog: Catalog) -> None:
    import pyarrow as pa

    catalog.create_namespace("default")
    schema = Schema(NestedField(1, "id", LongType(), required=False), NestedField(2, "text", StringType(), required=False))
    table = catalog.create_table("default.count_columns_deletes", schema=schema, properties={"format-version": "2"})
    table.append(pa.Table.from_pylist([{"id": i, "text": f"text-{i}"} for i in range(5)], schema=schema.as_arrow()))
    _corrupt_column(table, "text")

    data_file = next(iter(table.scan().plan_files())).file
    for pos in (0, 4):
        commit_partition_position_delete(table, Record(), data_file.file_path, pos=pos)

    for row_filter, expected in [(AlwaysTrue(), 3), (EqualTo("id", 3), 1), (EqualTo("id", 4), 0)]:
        scan = table.scan(row_filter=row_filter)
        with pytest.raises(OSError):
            scan.to_arrow()
        assert scan.count() == expected, row_filter


def test_scan_rejects_negative_limit(catalog: Catalog) -> None:
    import pyarrow as pa

    catalog.create_namespace("default")
    schema = Schema(NestedField(1, "id", LongType(), required=False))
    table = catalog.create_table("default.negative_limit", schema=schema)
    table.append(pa.Table.from_pylist([{"id": i} for i in range(5)], schema=schema.as_arrow()))

    with pytest.raises(ValueError, match="Limit must be non-negative"):
        table.scan(limit=-1)
    with pytest.raises(ValueError, match="Limit must be non-negative"):
        table.scan().update(limit=-3)
    with pytest.raises(ValueError, match="Limit must be non-negative"):
        table.incremental_append_scan(limit=-1)
    with pytest.raises(ValueError, match="Limit must be non-negative"):
        table.incremental_append_scan().update(limit=-3)

    assert table.scan(limit=0).count() == 0
    assert table.scan(limit=2).count() == 2


def test_data_scan_count_without_pyarrow(table_v2: Table, monkeypatch: pytest.MonkeyPatch) -> None:
    data_file = DataFile.from_args(
        file_path="s3://bucket/data.parquet",
        file_format=FileFormat.PARQUET,
        partition=Record(),
        record_count=3,
        file_size_in_bytes=1,
    )
    tasks = [FileScanTask(data_file)]
    scan = table_v2.scan()
    monkeypatch.setattr(scan, "plan_files", lambda: tasks)
    monkeypatch.setitem(sys.modules, "pyiceberg.io.pyarrow", None)

    # Without a residual or delete files, the record count of the file is used
    assert scan.count() == 3

    # Otherwise the file has to be read
    tasks.append(FileScanTask(data_file, residual=EqualTo("x", 1)))
    with pytest.raises(ModuleNotFoundError):
        scan.count()


def test_incremental_append_scan_default(table_v2: Table) -> None:
    scan = table_v2.incremental_append_scan()
    assert scan.row_filter == AlwaysTrue()
    assert scan.selected_fields == ("*",)
    assert scan.case_sensitive is True
    assert scan.from_snapshot_id is None
    assert scan.from_snapshot_inclusive is False
    assert scan.to_snapshot_id is None


def test_incremental_append_scan_no_current_snapshot(example_table_metadata_no_snapshot_v1: dict[str, Any]) -> None:
    table = Table(
        identifier=("default", "test_no_snapshot"),
        metadata=TableMetadataV1(**example_table_metadata_no_snapshot_v1),
        metadata_location="s3://bucket/test/metadata.json",
        io=load_file_io(),
        catalog=NoopCatalog("noop"),
    )
    assert table.current_snapshot() is None

    # With no range set and no current snapshot, there is nothing to scan.
    assert list(table.incremental_append_scan().plan_files()) == []

    # The guard doesn't mask a missing end: an explicit start with no resolvable end still errors.
    with pytest.raises(ValueError, match="End snapshot is not set and table has no current snapshot"):
        list(table.incremental_append_scan(from_snapshot_id_exclusive=42).plan_files())


def test_incremental_append_scan_factory_maps_to_exclusive_from(table_v2: Table) -> None:
    older_snapshot_id, newer_snapshot_id = 3051729675574597004, 3055729675574597004
    scan = table_v2.incremental_append_scan(
        from_snapshot_id_exclusive=older_snapshot_id,
        to_snapshot_id_inclusive=newer_snapshot_id,
    )
    assert scan.from_snapshot_id == older_snapshot_id
    assert scan.from_snapshot_inclusive is False
    assert scan.to_snapshot_id == newer_snapshot_id


def test_incremental_append_scan_builders(table_v2: Table) -> None:
    older_snapshot_id, newer_snapshot_id = 3051729675574597004, 3055729675574597004
    # Builders return refined copies; the snapshot-independent helpers still chain and must
    # round-trip the range through `update()`.
    scan = (
        table_v2.incremental_append_scan()
        .from_snapshot_id_exclusive(older_snapshot_id)
        .to_snapshot_id_inclusive(newer_snapshot_id)
        .filter(EqualTo("x", 1))
        .select("x", "y")
        .with_case_sensitive(False)
    )
    assert scan.from_snapshot_id == older_snapshot_id
    assert scan.from_snapshot_inclusive is False
    assert scan.to_snapshot_id == newer_snapshot_id
    assert scan.row_filter == EqualTo("x", 1)
    assert set(scan.selected_fields) == {"x", "y"}
    assert scan.case_sensitive is False

    # `from_snapshot_id_inclusive` flips the flag on the same slot.
    inclusive_scan = table_v2.incremental_append_scan().from_snapshot_id_inclusive(older_snapshot_id)
    assert inclusive_scan.from_snapshot_id == older_snapshot_id
    assert inclusive_scan.from_snapshot_inclusive is True


def test_incremental_append_scan_projection_uses_current_schema(table_v2: Table) -> None:
    scan = table_v2.incremental_append_scan(selected_fields=("x", "y"))
    projection_schema = scan.projection()
    assert projection_schema.schema_id == 1
    assert {f.name for f in projection_schema.fields} == {"x", "y"}


def test_incremental_append_scan_unset_from_resolves_to_oldest_ancestor(table_v2: Table) -> None:
    older_snapshot_id, current_snapshot_id = 3051729675574597004, 3055729675574597004
    # `older` is the oldest ancestor of `current`; an unset start resolves to a None exclusive
    # boundary (i.e. the whole lineage of the end snapshot is in range).
    scan = table_v2.incremental_append_scan(to_snapshot_id_inclusive=current_snapshot_id)
    assert scan._validate_and_resolve_snapshots() == (None, current_snapshot_id)
    assert table_v2.snapshot_by_id(older_snapshot_id).parent_snapshot_id is None  # type: ignore[union-attr]


def test_incremental_append_scan_inclusive_from_resolves_to_parent(table_v2: Table) -> None:
    older_snapshot_id, current_snapshot_id = 3051729675574597004, 3055729675574597004
    # An inclusive start resolves to its parent as the exclusive boundary; `older` is the root,
    # so its parent (None) becomes the boundary and the start snapshot itself stays in range.
    scan = table_v2.incremental_append_scan().from_snapshot_id_inclusive(older_snapshot_id)
    assert scan._validate_and_resolve_snapshots() == (None, current_snapshot_id)

    # An inclusive start that isn't an ancestor of the end snapshot is rejected.
    bad_scan = table_v2.incremental_append_scan(to_snapshot_id_inclusive=older_snapshot_id).from_snapshot_id_inclusive(
        current_snapshot_id
    )
    with pytest.raises(ValueError, match=r"Starting snapshot .inclusive. .* is not an ancestor"):
        bad_scan._validate_and_resolve_snapshots()

    # Unlike an exclusive start (which admits an expired snapshot), an inclusive start must be
    # present in the metadata, since its parent is needed to form the exclusive boundary.
    missing_scan = table_v2.incremental_append_scan().from_snapshot_id_inclusive(42)
    with pytest.raises(ValueError, match=r"Start snapshot .inclusive. not found in table metadata: 42"):
        missing_scan._validate_and_resolve_snapshots()


def test_incremental_append_scan_invalid_to_snapshot(table_v2: Table) -> None:
    scan = table_v2.incremental_append_scan(
        from_snapshot_id_exclusive=3051729675574597004,
        to_snapshot_id_inclusive=42,
    )
    with pytest.raises(ValueError, match="End snapshot not found in table metadata: 42"):
        list(scan.plan_files())


@pytest.mark.parametrize(
    "from_snapshot_id, to_snapshot_id, expected",
    [
        # Fabricated 'from' snapshot ID, unrelated to the table.
        (42, 3055729675574597004, "Starting snapshot .exclusive. 42 is not a parent ancestor"),
        # 'from' and 'to' reversed (newer used as exclusive start).
        (3055729675574597004, 3051729675574597004, "is not a parent ancestor of end snapshot"),
        # Equal from/to: a snapshot is never its own parent ancestor.
        (3055729675574597004, 3055729675574597004, "is not a parent ancestor of end snapshot"),
    ],
)
def test_incremental_append_scan_rejects_non_parent_ancestor_from(
    table_v2: Table, from_snapshot_id: int, to_snapshot_id: int, expected: str
) -> None:
    scan = table_v2.incremental_append_scan(
        from_snapshot_id_exclusive=from_snapshot_id,
        to_snapshot_id_inclusive=to_snapshot_id,
    )
    with pytest.raises(ValueError, match=expected):
        list(scan.plan_files())


def test_incremental_append_scan_to_snapshot_defaults_to_current(table_v2: Table) -> None:
    older_snapshot_id, current_snapshot_id = 3051729675574597004, 3055729675574597004
    assert table_v2.current_snapshot().snapshot_id == current_snapshot_id  # type: ignore[union-attr]

    # Omitting `to_snapshot_id_inclusive` resolves to the table's current snapshot.
    scan = table_v2.incremental_append_scan(from_snapshot_id_exclusive=older_snapshot_id)
    assert scan._validate_and_resolve_snapshots() == (older_snapshot_id, current_snapshot_id)


def test_incremental_append_scan_admits_expired_from_snapshot(example_table_metadata_v2: dict[str, Any]) -> None:
    # The exclusive `from` snapshot does not need to be present in the table metadata, as long as
    # some ancestor of `to` references it as a parent. Here we drop the oldest snapshot from the
    # metadata (simulating snapshot expiration) and verify that the remaining-but-now-expired
    # snapshot ID is still accepted as the exclusive `from`.
    expired_snapshot_id = 3051729675574597004
    remaining_snapshot_id = 3055729675574597004

    metadata_dict = {**example_table_metadata_v2}
    metadata_dict["snapshots"] = [
        snapshot for snapshot in metadata_dict["snapshots"] if snapshot["snapshot-id"] != expired_snapshot_id
    ]
    # The remaining snapshot still references the expired one as its parent.
    table = Table(
        identifier=("dummy", "test"),
        metadata=TableMetadataV2(**metadata_dict),
        metadata_location="s3://bucket/test/metadata.json",
        io=load_file_io(),
        catalog=NoopCatalog("noop"),
    )
    assert table.snapshot_by_id(expired_snapshot_id) is None
    assert table.snapshot_by_id(remaining_snapshot_id) is not None

    scan = table.incremental_append_scan(
        from_snapshot_id_exclusive=expired_snapshot_id,
        to_snapshot_id_inclusive=remaining_snapshot_id,
    )
    # The private validation method must accept this combination; we don't call `plan_files()` here
    # because that would require real manifest files.
    assert scan._validate_and_resolve_snapshots() == (expired_snapshot_id, remaining_snapshot_id)


def test_incremental_append_scan_from_snapshot_expired_by_maintenance(catalog: Catalog) -> None:
    # Same as the test above, but the snapshot is removed by `expire_snapshots`, which must keep
    # the parent id of the remaining child so that the expired `from` is still accepted.
    import pyarrow as pa

    catalog.create_namespace("default")
    table = catalog.create_table("default.expired_from_snapshot", schema=pa.schema([("n", pa.int64())]))
    appended_snapshot_ids: list[int] = []
    for n in (10, 20, 30):
        table.append(pa.table({"n": [n]}))
        appended_snapshot_ids.append(table.current_snapshot().snapshot_id)  # type: ignore[union-attr]

    table.maintenance.expire_snapshots().by_id(appended_snapshot_ids[0]).commit()

    assert table.snapshot_by_id(appended_snapshot_ids[0]) is None
    # Only the rows appended after the expired `from` snapshot, i.e. by the second and third appends.
    result = table.incremental_append_scan(from_snapshot_id_exclusive=appended_snapshot_ids[0]).to_arrow()
    assert sorted(result["n"].to_pylist()) == [20, 30]


def test_incremental_append_scan_update_preserves_type(table_v2: Table) -> None:
    # `update()` lives on BaseScan and uses `type(self)(...)` to construct the copy;
    # verify the concrete type is preserved through both `update` and the fluent helpers.
    base_scan = table_v2.incremental_append_scan(from_snapshot_id_exclusive=123)
    base_type = type(base_scan)
    assert base_type.__name__ == "IncrementalAppendScan"
    assert type(base_scan.update(from_snapshot_id=456)) is base_type
    assert type(base_scan.from_snapshot_id_exclusive(456)) is base_type
    assert type(base_scan.from_snapshot_id_inclusive(456)) is base_type
    assert type(base_scan.to_snapshot_id_inclusive(789)) is base_type
    assert type(base_scan.filter(EqualTo("x", 1))) is base_type
    assert type(base_scan.select("x")) is base_type
    assert type(base_scan.with_case_sensitive(False)) is base_type

    # The snapshot range round-trips through the public attributes (update() reconstructs by keyword).
    assert base_scan.from_snapshot_id_inclusive(456).from_snapshot_inclusive is True
    assert base_scan.to_snapshot_id_inclusive(789).to_snapshot_id == 789
    assert base_scan.update(to_snapshot_id=789).update(to_snapshot_id=None).to_snapshot_id is None


def test_incremental_append_scan_staged_table_raises(table_v2: Table) -> None:
    # Mirrors StagedTable.scan: a staged table has no committed metadata to scan against.
    staged_table = StagedTable(
        identifier=table_v2._identifier,
        metadata=table_v2.metadata,
        metadata_location=table_v2.metadata_location,
        io=table_v2.io,
        catalog=table_v2.catalog,
    )
    with pytest.raises(ValueError, match="Cannot scan a staged table"):
        staged_table.incremental_append_scan()


def test_incremental_append_scan_dictionary_columns(catalog: Catalog) -> None:
    import pyarrow as pa

    from pyiceberg.io.pyarrow import schema_to_pyarrow

    catalog.create_namespace("default")
    schema = Schema(
        NestedField(1, "id", IntegerType(), required=False),
        NestedField(2, "label", StringType(), required=False),
    )
    table = catalog.create_table("default.incremental_dictionary_columns", schema=schema)
    for rows in ([(1, "a")], [(2, "b"), (3, "b")], [(4, "a")]):
        table.append(pa.Table.from_pylist([{"id": i, "label": label} for i, label in rows], schema=schema_to_pyarrow(schema)))

    # Excludes the first append, so the scan spans the files added by the last two.
    scan = table.incremental_append_scan(from_snapshot_id_exclusive=table.snapshots()[0].snapshot_id)
    for result in (
        scan.to_arrow(dictionary_columns=("label",)),
        scan.to_arrow_batch_reader(dictionary_columns=("label",)).read_all(),
    ):
        assert pa.types.is_dictionary(result.schema.field("label").type)
        assert result.schema.field("id").type == pa.int32()
        assert sorted(zip(result["id"].to_pylist(), result["label"].to_pylist(), strict=True)) == [(2, "b"), (3, "b"), (4, "a")]


def test_static_table_same_as_table(table_v2: Table, metadata_location: str) -> None:
    static_table = StaticTable.from_metadata(metadata_location)
    assert isinstance(static_table, Table)
    assert static_table.metadata == table_v2.metadata


def test_static_table_gz_same_as_table(table_v2: Table, metadata_location_gz: str) -> None:
    static_table = StaticTable.from_metadata(metadata_location_gz)
    assert isinstance(static_table, Table)
    assert static_table.metadata == table_v2.metadata


def test_static_table_legacy_gz_name_same_as_table(table_v2: Table, tmp_path: Path) -> None:
    # Java still reads the legacy "<name>.metadata.json.gz" file name
    metadata_location = str(tmp_path / f"{uuid.uuid4()}.metadata.json.gz")
    with gzip.open(metadata_location, "wb") as f:
        f.write(table_v2.metadata.model_dump_json().encode("utf-8"))

    static_table = StaticTable.from_metadata(metadata_location)
    assert static_table.metadata_location == metadata_location
    assert static_table.metadata == table_v2.metadata


def test_static_table_version_hint_same_as_table(
    table_v2: Table,
    table_location_with_version_hint_full: str,
    table_location_with_version_hint_numeric: str,
    table_location_with_version_hint_non_numeric: str,
) -> None:
    for table_location in [
        table_location_with_version_hint_full,
        table_location_with_version_hint_numeric,
        table_location_with_version_hint_non_numeric,
    ]:
        static_table = StaticTable.from_metadata(table_location)
        assert isinstance(static_table, Table)
        assert static_table.metadata == table_v2.metadata


def test_static_table_version_hint_legacy_gz_name(table_v2: Table, tmp_path: Path) -> None:
    metadata_dir = tmp_path / "metadata"
    metadata_dir.mkdir()
    metadata_location = metadata_dir / f"{uuid.uuid4()}.metadata.json.gz"
    with gzip.open(metadata_location, "wb") as f:
        f.write(table_v2.metadata.model_dump_json().encode("utf-8"))
    (metadata_dir / "version-hint.text").write_text(metadata_location.name, encoding="utf-8")

    static_table = StaticTable.from_metadata(str(tmp_path))
    assert static_table.metadata_location == f"{tmp_path}/metadata/{metadata_location.name}"
    assert static_table.metadata == table_v2.metadata


@pytest.mark.parametrize("metadata_file", ["v3.gz.metadata.json", "v3.metadata.json.gz"])
def test_static_table_numeric_version_hint_gz(table_v2: Table, tmp_path: Path, metadata_file: str) -> None:
    # Like Java's HadoopTableOperations, a numeric version hint also finds gzip metadata files
    metadata_dir = tmp_path / "metadata"
    metadata_dir.mkdir()
    with gzip.open(metadata_dir / metadata_file, "wb") as f:
        f.write(table_v2.metadata.model_dump_json().encode("utf-8"))
    (metadata_dir / "version-hint.text").write_text("3", encoding="utf-8")

    static_table = StaticTable.from_metadata(str(tmp_path))
    assert static_table.metadata_location == f"{tmp_path}/metadata/{metadata_file}"
    assert static_table.metadata == table_v2.metadata


def test_static_table_numeric_version_hint_prefers_uncompressed(table_v2: Table, tmp_path: Path) -> None:
    metadata_dir = tmp_path / "metadata"
    metadata_dir.mkdir()
    (metadata_dir / "v3.metadata.json").write_text(table_v2.metadata.model_dump_json(), encoding="utf-8")
    (metadata_dir / "v3.gz.metadata.json").write_bytes(b"not read")
    (metadata_dir / "version-hint.text").write_text("3", encoding="utf-8")

    static_table = StaticTable.from_metadata(str(tmp_path))
    assert static_table.metadata_location == f"{tmp_path}/metadata/v3.metadata.json"


def test_static_table_version_hint_uri_location(table_v2: Table, tmp_path: Path) -> None:
    # Fails on Windows if the locations are built with os.path.join
    table_root = f"file://{tmp_path}"
    file_io = load_file_io(location=table_root)

    for version_hint_content, metadata_file in [
        ("v3.metadata.json", "v3.metadata.json"),
        ("3", "v3.metadata.json"),
        ("some-uuid", "some-uuid.metadata.json"),
    ]:
        metadata_location = f"{table_root}/metadata/{metadata_file}"
        ToOutputFile.table_metadata(table_v2.metadata, file_io.new_output(metadata_location), overwrite=True)
        with file_io.new_output(f"{table_root}/metadata/version-hint.text").create(overwrite=True) as f:
            f.write(version_hint_content.encode("utf-8"))

        static_table = StaticTable.from_metadata(table_root)
        assert static_table.metadata_location == metadata_location
        assert static_table.metadata == table_v2.metadata


@pytest.mark.parametrize(
    "version_hint_content,metadata_file",
    [
        ("3\n", "v3.metadata.json"),
        ("3\r\n", "v3.metadata.json"),
        ("3\nignored second line\n", "v3.metadata.json"),
        ("v3.metadata.json\n", "v3.metadata.json"),
        ("some-uuid\n", "some-uuid.metadata.json"),
    ],
)
def test_static_table_version_hint_trailing_newline(
    table_v2: Table, tmp_path: Path, version_hint_content: str, metadata_file: str
) -> None:
    table_root = f"file://{tmp_path}"
    file_io = load_file_io(location=table_root)
    metadata_location = f"{table_root}/metadata/{metadata_file}"
    ToOutputFile.table_metadata(table_v2.metadata, file_io.new_output(metadata_location), overwrite=True)
    with file_io.new_output(f"{table_root}/metadata/version-hint.text").create(overwrite=True) as f:
        f.write(version_hint_content.encode("utf-8"))

    static_table = StaticTable.from_metadata(table_root)
    assert static_table.metadata_location == metadata_location
    assert static_table.metadata == table_v2.metadata


def test_static_table_io_does_not_exist(metadata_location: str) -> None:
    with pytest.raises(ValueError):
        StaticTable.from_metadata(metadata_location, {PY_IO_IMPL: "pyiceberg.does.not.exist.FileIO"})


def test_static_table_properties_outrank_metadata_properties(metadata_location: str) -> None:
    static_table = StaticTable.from_metadata(metadata_location, {"read.split.target.size": "1"})
    assert static_table.metadata.properties["read.split.target.size"] == "134217728"
    assert static_table.io.properties["read.split.target.size"] == "1"


def test_serialize_set_properties_updates() -> None:
    assert (
        SetPropertiesUpdate(updates={"abc": "🤪"}).model_dump_json() == """{"action":"set-properties","updates":{"abc":"🤪"}}"""
    )


def test_add_column(table_v2: Table) -> None:
    update = UpdateSchema(transaction=table_v2.transaction())
    update.add_column(path="b", field_type=IntegerType())
    apply_schema: Schema = update._apply()
    assert len(apply_schema.fields) == 4

    assert apply_schema == Schema(
        NestedField(field_id=1, name="x", field_type=LongType(), required=True),
        NestedField(field_id=2, name="y", field_type=LongType(), required=True, doc="comment"),
        NestedField(field_id=3, name="z", field_type=LongType(), required=True),
        NestedField(field_id=4, name="b", field_type=IntegerType(), required=False),
        identifier_field_ids=[1, 2],
    )
    assert apply_schema.schema_id == 2
    assert apply_schema.highest_field_id == 4


@pytest.mark.parametrize(
    "field_type, value",
    [
        (IntegerType(), 2**31),
        (IntegerType(), -(2**31) - 1),
        (LongType(), 2**63),
        (LongType(), -(2**63) - 1),
        (FloatType(), 1e39),
        (DateType(), 2**31),
    ],
)
def test_default_value_out_of_range(table_v2: Table, field_type: IcebergType, value: Any) -> None:
    with pytest.raises(ValueError, match=re.escape(f"Invalid default value: {value!r} is out of range for {field_type}")):
        UpdateSchema(transaction=table_v2.transaction()).add_column("d", field_type, default_value=value)

    update = UpdateSchema(transaction=table_v2.transaction(), schema=Schema(NestedField(1, "d", field_type)))
    with pytest.raises(ValueError, match=re.escape(f"Invalid default value: {value!r} is out of range for {field_type}")):
        update.set_default_value("d", value)


def test_default_value_bounds_are_valid(table_v2: Table) -> None:
    new_schema = UpdateSchema(transaction=table_v2.transaction()).add_column("d", IntegerType(), default_value=2**31 - 1)._apply()
    assert new_schema.find_field("d").initial_default == 2**31 - 1


def test_add_column_under_deleted_ancestor(table_v2: Table) -> None:
    schema = Schema(NestedField(1, "a", StructType(NestedField(2, "b", StructType(NestedField(3, "x", IntegerType()))))))
    update = UpdateSchema(transaction=table_v2.transaction(), schema=schema)
    update.delete_column("a")
    with pytest.raises(ValueError, match=r"Cannot add to a column that will be deleted: a\.b"):
        update.add_column(("a", "b", "c"), IntegerType())


def test_add_column_under_deleted_ancestor_with_list(table_v2: Table) -> None:
    schema = Schema(
        NestedField(
            1,
            "a",
            StructType(NestedField(2, "l", ListType(3, StructType(NestedField(4, "x", IntegerType())), element_required=False))),
        )
    )
    update = UpdateSchema(transaction=table_v2.transaction(), schema=schema)
    update.delete_column("a")
    with pytest.raises(ValueError, match=r"Cannot add to a column that will be deleted: a\.l\.element"):
        update.add_column(("a", "l", "element", "y"), IntegerType())
    with pytest.raises(ValueError, match=r"Cannot add to a column that will be deleted: a\.l"):
        update.add_column(("a", "l", "y"), IntegerType())


def test_add_column_under_surviving_ancestor(table_v2: Table) -> None:
    schema = Schema(NestedField(1, "a", StructType(NestedField(2, "b", StructType(NestedField(3, "x", IntegerType()))))))
    update = UpdateSchema(transaction=table_v2.transaction(), schema=schema)
    update.delete_column(("a", "b", "x"))
    update.add_column(("a", "b", "c"), IntegerType())
    assert update._apply().find_field("a.b.c").field_type == IntegerType()


def test_add_column_to_deleted_struct(table_v2: Table) -> None:
    schema = Schema(NestedField(1, "s", StructType(NestedField(2, "a", IntegerType()))))
    update = UpdateSchema(transaction=table_v2.transaction(), schema=schema)
    update.delete_column("s")
    with pytest.raises(ValueError, match="Cannot add to a column that will be deleted: s"):
        update.add_column(("s", "b"), IntegerType())


def test_add_column_to_deleted_list_of_struct(table_v2: Table) -> None:
    schema = Schema(NestedField(1, "l", ListType(2, StructType(NestedField(3, "a", IntegerType())), element_required=False)))
    update = UpdateSchema(transaction=table_v2.transaction(), schema=schema)
    update.delete_column("l")
    with pytest.raises(ValueError, match="Cannot add to a column that will be deleted: l"):
        update.add_column(("l", "b"), IntegerType())


def test_add_column_to_deleted_map_with_struct_value(table_v2: Table) -> None:
    schema = Schema(
        NestedField(1, "m", MapType(2, StringType(), 3, StructType(NestedField(4, "a", IntegerType())), value_required=False))
    )
    update = UpdateSchema(transaction=table_v2.transaction(), schema=schema)
    update.delete_column("m")
    with pytest.raises(ValueError, match="Cannot add to a column that will be deleted: m"):
        update.add_column(("m", "b"), IntegerType())


def test_delete_list_of_struct_with_addition(table_v2: Table) -> None:
    schema = Schema(NestedField(1, "l", ListType(2, StructType(NestedField(3, "a", IntegerType())), element_required=False)))
    update = UpdateSchema(transaction=table_v2.transaction(), schema=schema)
    update.add_column(("l", "b"), IntegerType())
    with pytest.raises(ValueError, match="Cannot delete a column that has additions: l"):
        update.delete_column("l")


def test_delete_map_with_struct_value_with_addition(table_v2: Table) -> None:
    schema = Schema(
        NestedField(1, "m", MapType(2, StringType(), 3, StructType(NestedField(4, "a", IntegerType())), value_required=False))
    )
    update = UpdateSchema(transaction=table_v2.transaction(), schema=schema)
    update.add_column(("m", "b"), IntegerType())
    with pytest.raises(ValueError, match="Cannot delete a column that has additions: m"):
        update.delete_column("m")


def test_delete_struct_with_addition_to_nested_struct(table_v2: Table) -> None:
    schema = Schema(NestedField(1, "a", StructType(NestedField(2, "b", StructType(NestedField(3, "x", IntegerType()))))))
    update = UpdateSchema(transaction=table_v2.transaction(), schema=schema)
    update.add_column(("a", "b", "c"), IntegerType())
    with pytest.raises(ValueError, match="Cannot delete a column that has additions: a"):
        update.delete_column("a")


def test_move_column_deleted_and_added_back(table_v2: Table) -> None:
    update = UpdateSchema(transaction=table_v2.transaction())
    update.delete_column("z")
    update.add_column(path="z", field_type=StringType())
    update.move_after("z", "x")
    apply_schema: Schema = update._apply()

    assert apply_schema == Schema(
        NestedField(field_id=1, name="x", field_type=LongType(), required=True),
        NestedField(field_id=4, name="z", field_type=StringType(), required=False),
        NestedField(field_id=2, name="y", field_type=LongType(), required=True, doc="comment"),
        identifier_field_ids=[1, 2],
    )


def test_move_column_deleted_and_added_back_case_insensitive(table_v2: Table) -> None:
    update = UpdateSchema(transaction=table_v2.transaction(), case_sensitive=False)
    update.delete_column("z")
    update.add_column(path="Z", field_type=StringType())
    update.move_first("z")
    update.move_after("y", "z")
    apply_schema: Schema = update._apply()

    assert apply_schema == Schema(
        NestedField(field_id=4, name="Z", field_type=StringType(), required=False),
        NestedField(field_id=2, name="y", field_type=LongType(), required=True, doc="comment"),
        NestedField(field_id=1, name="x", field_type=LongType(), required=True),
        identifier_field_ids=[1, 2],
    )


def test_move_nested_column_added_in_same_update(table_v2: Table) -> None:
    schema = Schema(
        NestedField(1, "person", StructType(NestedField(2, "name", StringType()), NestedField(3, "age", IntegerType()))),
        NestedField(4, "points", ListType(5, StructType(NestedField(6, "x", DoubleType()), NestedField(7, "y", DoubleType())))),
        NestedField(
            8,
            "attrs",
            MapType(9, StringType(), 10, StructType(NestedField(11, "x", DoubleType()), NestedField(12, "y", DoubleType()))),
        ),
    )

    # A list or map as the parent: the added field by the path as passed in and by its name in the schema, also when a
    # deleted field had that name
    for column, struct, x_id in (("points", "points.element", 6), ("attrs", "attrs.value", 11)):
        update = UpdateSchema(transaction=table_v2.transaction(), schema=schema)
        update.add_column((column, "z"), DoubleType())
        update.move_before((column, "z"), (column, "x"))
        update.delete_column((column, "y"))
        update.add_column((column, "y"), StringType())
        update.move_before(f"{struct}.y", f"{struct}.z")
        new_schema = update._apply()

        assert new_schema.find_type(struct) == StructType(
            NestedField(14, "y", StringType()), NestedField(13, "z", DoubleType()), NestedField(x_id, "x", DoubleType())
        )

    # The parent struct spelled in another case
    update = UpdateSchema(transaction=table_v2.transaction(), schema=schema, case_sensitive=False)
    update.add_column(("Person", "email"), StringType())
    update.move_before(("Person", "email"), ("Person", "name"))
    new_schema = update._apply()

    assert new_schema.find_type("person") == StructType(
        NestedField(13, "email", StringType()), NestedField(2, "name", StringType()), NestedField(3, "age", IntegerType())
    )

    # A field added to a struct named "" is named ".z" in the schema, so "z" is still the top-level column
    schema = Schema(NestedField(1, "", StructType(NestedField(2, "x", IntegerType()))), NestedField(3, "z", IntegerType()))
    update = UpdateSchema(transaction=table_v2.transaction(), schema=schema)
    update.add_column(("", "z"), StringType())
    update.move_first("z")

    assert update._apply().as_struct() == StructType(
        NestedField(3, "z", IntegerType()),
        NestedField(1, "", StructType(NestedField(2, "x", IntegerType()), NestedField(4, "z", StringType()))),
    )


def test_move_relative_to_nested_column_added_in_same_update(table_v2: Table) -> None:
    schema = Schema(
        NestedField(1, "points", ListType(2, StructType(NestedField(3, "x", DoubleType()), NestedField(4, "y", DoubleType())))),
        NestedField(5, "struct", StructType(NestedField(6, "field1", StringType()))),
    )

    # The added field as the anchor, and two fields added under differently cased parents
    update = UpdateSchema(transaction=table_v2.transaction(), schema=schema, case_sensitive=False)
    update.add_column(("points", "z"), DoubleType())
    update.move_after(("points", "x"), ("points", "z"))
    update.add_column(("struct", "field2"), IntegerType())
    update.add_column(("STRUCT", "field3"), DoubleType())
    update.move_before("STRUCT.FIELD3", "struct.FIELD2")
    new_schema = update._apply()

    assert new_schema.find_type("points.element") == StructType(
        NestedField(4, "y", DoubleType()), NestedField(7, "z", DoubleType()), NestedField(3, "x", DoubleType())
    )
    assert new_schema.find_type("struct") == StructType(
        NestedField(6, "field1", StringType()), NestedField(9, "field3", DoubleType()), NestedField(8, "field2", IntegerType())
    )

    # A field of another struct is still rejected
    update = UpdateSchema(transaction=table_v2.transaction(), schema=schema).add_column(("points", "z"), DoubleType())
    with pytest.raises(ValueError, match=r"Cannot move field points.z to a different struct"):
        update.move_before(("points", "z"), ("struct", "field1"))


def test_update_schema_moves_column_properties(catalog: Catalog) -> None:
    import pyarrow as pa

    catalog.create_namespace("default")
    schema = Schema(
        NestedField(1, "email", StringType(), required=False),
        NestedField(2, "n", LongType(), required=False),
        NestedField(3, "location", StructType(NestedField(4, "lat", DoubleType(), required=False)), required=False),
    )
    properties = {"write.metadata.metrics.column.email": "none", "write.metadata.metrics.column.location.lat": "none"}
    table = catalog.create_table("default.column_properties", schema=schema, properties=properties)

    with table.update_schema() as update:
        update.rename_column("email", "contact_email")
        update.rename_column("location", "loc")
    assert table.properties == {
        "write.metadata.metrics.column.contact_email": "none",
        "write.metadata.metrics.column.loc.lat": "none",
    }

    # The metrics mode still applies to the renamed columns, so only n has a value count
    table.append(pa.table({"contact_email": ["bob@example.com"], "n": pa.array([1], pa.int64()), "loc": [{"lat": 1.0}]}))
    assert [task.file.value_counts for task in table.scan().plan_files()] == [{2: 1}]

    # Dropping a column removes its properties, also when a new column takes its name
    with table.update_schema() as update:
        update.delete_column("contact_email")
        update.add_column("contact_email", StringType())
        update.delete_column("loc")
    assert catalog.load_table("default.column_properties").properties == {}


def test_update_schema_column_properties_in_transaction(catalog: Catalog) -> None:
    catalog.create_namespace("default")
    schema = Schema(*(NestedField(field_id, name, LongType(), required=False) for field_id, name in enumerate("abc", start=1)))
    table = catalog.create_table("default.column_properties", schema=schema)
    prefixes = [
        "write.metadata.metrics.column",
        "write.parquet.bloom-filter-enabled.column",
        "write.parquet.bloom-filter-fpp.column",
        "write.parquet.bloom-filter-ndv.column",
        "write.parquet.stats-enabled.column",
        "write.parquet.compression-codec.column",
        "write.parquet.compression-level.column",
        "write.parquet.dict-encoding-enabled.column",
    ]

    with table.transaction() as txn:
        txn.set_properties({f"{prefix}.{name}": name for prefix in prefixes for name in ["a", "b", "B", "c", "missing"]})
        with txn.update_schema() as update:
            update.delete_column("a")
            update.rename_column("b", "a")
            update.rename_column("c", "missing")

    # The properties of b and c move to their new names, the ones of the dropped a are removed, and B matches no column
    assert catalog.load_table("default.column_properties").properties == {
        f"{prefix}.{name}": value for prefix in prefixes for name, value in [("a", "b"), ("B", "B"), ("missing", "c")]
    }


def test_update_schema_prefers_full_name_column_property(catalog: Catalog) -> None:
    import pyarrow as pa

    catalog.create_namespace("default")
    lat = NestedField(3, "lat", LongType(), required=False)
    schema = Schema(NestedField(1, "points", ListType(2, StructType(lat), element_required=False), required=False))
    full_name = {"write.metadata.metrics.column.points.element.lat": "none"}
    short_name = {"write.metadata.metrics.column.points.lat": "full"}

    orders = {"default.full_first": {**full_name, **short_name}, "default.short_first": {**short_name, **full_name}}
    for identifier, column_properties in orders.items():
        properties = {"write.metadata.metrics.default": "none", **column_properties}
        table = catalog.create_table(identifier, schema=schema, properties=properties)
        with table.update_schema() as update:
            update.rename_column("points", "pts")
        assert table.properties == {
            "write.metadata.metrics.default": "none",
            "write.metadata.metrics.column.pts.element.lat": "none",
        }

        # The writer applies the full-name key, so lat still has no metrics
        table.append(pa.table({"pts": [[{"lat": 1}]]}))
        assert [task.file.value_counts for task in table.scan().plan_files()] == [{}]

    # A short-name key alone moves to the full name, as in Java
    table = catalog.create_table("default.short_only", schema=schema, properties=short_name)
    with table.update_schema() as update:
        update.rename_column("points", "pts")
    assert table.properties == {"write.metadata.metrics.column.pts.element.lat": "full"}


def test_update_column(table_v1: Table, table_v2: Table) -> None:
    """
    Table should be able to update existing property `doc`
    Table should also be able to update property `required`, if the field is not an identifier field.
    """
    comment2 = "comment2"
    for table in [table_v1, table_v2]:
        original_schema = table.schema()
        # update existing doc to a new doc
        assert original_schema.find_field("y").doc == "comment"
        new_schema = table.transaction().update_schema().update_column("y", doc=comment2)._apply()
        assert new_schema.find_field("y").doc == comment2, "failed to update existing field doc"

        # update existing doc to an empty string
        assert new_schema.find_field("y").doc == comment2
        new_schema2 = table.transaction().update_schema().update_column("y", doc="")._apply()
        assert new_schema2.find_field("y").doc == "", "failed to remove existing field doc"

        # update required to False
        assert original_schema.find_field("z").required is True
        new_schema3 = table.transaction().update_schema().update_column("z", required=False)._apply()
        assert new_schema3.find_field("z").required is False, "failed to update existing field required"

        # assert the above two updates also works with union_by_name
        assert table.update_schema().union_by_name(new_schema)._apply() == new_schema, (
            "failed to update existing field doc with union_by_name"
        )
        assert table.update_schema().union_by_name(new_schema2)._apply() == new_schema2, (
            "failed to remove existing field doc with union_by_name"
        )
        assert table.update_schema().union_by_name(new_schema3)._apply() == new_schema3, (
            "failed to update existing field required with union_by_name"
        )


def test_add_primitive_type_column(table_v2: Table) -> None:
    primitive_type: dict[str, PrimitiveType] = {
        "boolean": BooleanType(),
        "int": IntegerType(),
        "long": LongType(),
        "float": FloatType(),
        "double": DoubleType(),
        "date": DateType(),
        "time": TimeType(),
        "timestamp": TimestampType(),
        "timestamptz": TimestamptzType(),
        "string": StringType(),
        "uuid": UUIDType(),
        "binary": BinaryType(),
    }

    for name, type_ in primitive_type.items():
        field_name = f"new_column_{name}"
        update = UpdateSchema(transaction=table_v2.transaction())
        update.add_column(path=field_name, field_type=type_, doc=f"new_column_{name}")
        new_schema = update._apply()

        field: NestedField = new_schema.find_field(field_name)
        assert field.field_type == type_
        assert field.doc == f"new_column_{name}"


def test_add_nested_type_column(table_v2: Table) -> None:
    # add struct type column
    field_name = "new_column_struct"
    update = UpdateSchema(transaction=table_v2.transaction())
    struct_ = StructType(
        NestedField(1, "lat", DoubleType()),
        NestedField(2, "long", DoubleType()),
    )
    update.add_column(path=field_name, field_type=struct_)
    schema_ = update._apply()
    field: NestedField = schema_.find_field(field_name)
    assert field.field_type == StructType(
        NestedField(5, "lat", DoubleType()),
        NestedField(6, "long", DoubleType()),
    )
    assert schema_.highest_field_id == 6


def test_add_nested_map_type_column(table_v2: Table) -> None:
    # add map type column
    field_name = "new_column_map"
    update = UpdateSchema(transaction=table_v2.transaction())
    map_ = MapType(1, StringType(), 2, IntegerType(), False)
    update.add_column(path=field_name, field_type=map_)
    new_schema = update._apply()
    field: NestedField = new_schema.find_field(field_name)
    assert field.field_type == MapType(5, StringType(), 6, IntegerType(), False)
    assert new_schema.highest_field_id == 6


def test_add_nested_list_type_column(table_v2: Table) -> None:
    # add list type column
    field_name = "new_column_list"
    update = UpdateSchema(transaction=table_v2.transaction())
    list_ = ListType(
        element_id=101,
        element_type=StructType(
            NestedField(102, "lat", DoubleType()),
            NestedField(103, "long", DoubleType()),
        ),
        element_required=False,
    )
    update.add_column(path=field_name, field_type=list_)
    new_schema = update._apply()
    field: NestedField = new_schema.find_field(field_name)
    assert field.field_type == ListType(
        element_id=5,
        element_type=StructType(
            NestedField(6, "lat", DoubleType()),
            NestedField(7, "long", DoubleType()),
        ),
        element_required=False,
    )
    assert new_schema.highest_field_id == 7


def test_update_list_element_required(table_v2: Table) -> None:
    """Test that update_column can change list element's required property."""
    # Add a list column with optional elements
    update = UpdateSchema(transaction=table_v2.transaction())
    update.add_column(path="tags", field_type=ListType(element_id=1, element_type=StringType(), element_required=False))
    schema_with_list = update._apply()

    # Verify initial state
    field = schema_with_list.find_field("tags")
    assert isinstance(field.field_type, ListType)
    assert field.field_type.element_required is False

    # Update element to required
    update2 = UpdateSchema(transaction=table_v2.transaction(), allow_incompatible_changes=True, schema=schema_with_list)
    new_schema = update2.update_column(("tags", "element"), required=True)._apply()

    # Verify the update
    field = new_schema.find_field("tags")
    assert isinstance(field.field_type, ListType)
    assert field.field_type.element_required is True


def test_update_map_value_required(table_v2: Table) -> None:
    """Test that update_column can change map value's required property."""
    # Add a map column with optional values
    update = UpdateSchema(transaction=table_v2.transaction())
    update.add_column(
        path="metadata",
        field_type=MapType(key_id=1, key_type=StringType(), value_id=2, value_type=IntegerType(), value_required=False),
    )
    schema_with_map = update._apply()

    # Verify initial state
    field = schema_with_map.find_field("metadata")
    assert isinstance(field.field_type, MapType)
    assert field.field_type.value_required is False

    # Update value to required
    update2 = UpdateSchema(transaction=table_v2.transaction(), allow_incompatible_changes=True, schema=schema_with_map)
    new_schema = update2.update_column(("metadata", "value"), required=True)._apply()

    # Verify the update
    field = new_schema.find_field("metadata")
    assert isinstance(field.field_type, MapType)
    assert field.field_type.value_required is True


def test_update_list_element_required_to_optional(table_v2: Table) -> None:
    """Test that update_column can change list element from required to optional (safe direction)."""
    # Add a list column with required elements
    update = UpdateSchema(transaction=table_v2.transaction())
    update.add_column(path="tags", field_type=ListType(element_id=1, element_type=StringType(), element_required=True))
    schema_with_list = update._apply()

    # Verify initial state
    field = schema_with_list.find_field("tags")
    assert isinstance(field.field_type, ListType)
    assert field.field_type.element_required is True

    # Update element to optional - should work without allow_incompatible_changes
    update2 = UpdateSchema(transaction=table_v2.transaction(), schema=schema_with_list)
    new_schema = update2.update_column(("tags", "element"), required=False)._apply()

    # Verify the update
    field = new_schema.find_field("tags")
    assert isinstance(field.field_type, ListType)
    assert field.field_type.element_required is False


def test_update_list_element_required_fails_without_allow_incompatible(table_v2: Table) -> None:
    """Test that optional -> required fails without allow_incompatible_changes."""
    # Add a list column with optional elements
    update = UpdateSchema(transaction=table_v2.transaction())
    update.add_column(path="tags", field_type=ListType(element_id=1, element_type=StringType(), element_required=False))
    schema_with_list = update._apply()

    # Try to update element to required without allow_incompatible_changes - should fail
    update2 = UpdateSchema(transaction=table_v2.transaction(), schema=schema_with_list)
    with pytest.raises(ValueError, match="Cannot change column nullability"):
        update2.update_column(("tags", "element"), required=True)._apply()


def test_update_map_value_required_fails_without_allow_incompatible(table_v2: Table) -> None:
    """Test that optional -> required for map value fails without allow_incompatible_changes."""
    # Add a map column with optional values
    update = UpdateSchema(transaction=table_v2.transaction())
    update.add_column(
        path="metadata",
        field_type=MapType(key_id=1, key_type=StringType(), value_id=2, value_type=IntegerType(), value_required=False),
    )
    schema_with_map = update._apply()

    # Try to update value to required without allow_incompatible_changes - should fail
    update2 = UpdateSchema(transaction=table_v2.transaction(), schema=schema_with_map)
    with pytest.raises(ValueError, match="Cannot change column nullability"):
        update2.update_column(("metadata", "value"), required=True)._apply()


def test_rename_doc_default_on_list_element_and_map_value_fail(table_v2: Table) -> None:
    """A list element and a map value have no name, doc, or default, so those changes raise instead of dropping."""
    schema = Schema(
        NestedField(1, "lst", ListType(2, IntegerType(), element_required=False), required=False),
        NestedField(3, "mp", MapType(4, StringType(), 5, IntegerType(), value_required=False), required=False),
        NestedField(
            6,
            "pts",
            ListType(7, StructType(NestedField(8, "x", IntegerType(), required=False)), element_required=False),
            required=False,
        ),
    )

    def update(**kwargs: Any) -> UpdateSchema:
        return UpdateSchema(transaction=table_v2.transaction(), schema=schema, **kwargs)

    for path, kind in [("lst.element", "list element"), ("mp.value", "map value")]:
        with pytest.raises(ValueError, match=f"Cannot rename a {kind}"):
            update().rename_column(path, "renamed")
        with pytest.raises(ValueError, match=f"Cannot set doc for a {kind}"):
            update().update_column(path, doc="a doc")
        with pytest.raises(ValueError, match=f"Cannot set a default value for a {kind}"):
            update().set_default_value(path, 5)
        # allow_incompatible_changes does not bypass these, same as map keys
        with pytest.raises(ValueError, match=f"Cannot rename a {kind}"):
            update(allow_incompatible_changes=True).rename_column(path, "renamed")

    # A doc combined with a type change raises before anything is staged
    combined = update()
    with pytest.raises(ValueError, match="Cannot set doc for a list element"):
        combined.update_column("lst.element", field_type=LongType(), doc="a doc")
    assert combined._apply() == schema

    # Type and required changes on element and value still apply
    promoted = update().update_column("lst.element", field_type=LongType())._apply()
    assert promoted.find_field("lst").field_type == ListType(2, LongType(), element_required=False)
    required = update(allow_incompatible_changes=True).update_column(("mp", "value"), required=True)._apply()
    assert required.find_field("mp").field_type == MapType(4, StringType(), 5, IntegerType(), value_required=True)

    # No-ops stay allowed
    assert update().rename_column("lst.element", "element")._apply() == schema
    assert update().set_default_value("mp.value", None)._apply() == schema

    # A struct field inside an element keeps its name, doc, and default
    renamed = update().rename_column("pts.element.x", "z")._apply()
    assert renamed.find_field("pts.element.z").field_id == 8
    documented = update().update_column("pts.element.x", doc="the x")._apply()
    assert documented.find_field("pts.element.x").doc == "the x"
    defaulted = update().set_default_value("pts.element.x", 5)._apply()
    assert defaulted.find_field("pts.element.x").write_default == 5

    # Case-insensitive paths raise too, and so does the apply-time backstop
    with pytest.raises(ValueError, match="Cannot set doc for a list element"):
        UpdateSchema(transaction=table_v2.transaction(), schema=schema, case_sensitive=False).update_column(
            "LST.ELEMENT", doc="a doc"
        )
    for path, field_id, kind in [("lst.element", 2, "list element"), ("mp.value", 5, "map value")]:
        staged = update().update_column(path, field_type=LongType())
        staged._updates[field_id] = NestedField(field_id, "zz", LongType(), required=False)
        with pytest.raises(ValueError, match=f"Cannot update name, doc, or default of a {kind}"):
            staged._apply()


def test_update_column_required_after_pending_optional(table_v2: Table) -> None:
    """The requirement check compares against the pending update, not the original column."""
    update = UpdateSchema(transaction=table_v2.transaction(), allow_incompatible_changes=True)
    update.update_column("x", required=False).update_column("x", required=True)
    assert update._apply().find_field("x").required


def test_update_column_required_after_pending_optional_fails_without_allow_incompatible(table_v2: Table) -> None:
    update = UpdateSchema(transaction=table_v2.transaction())
    update.update_column("x", required=False)
    with pytest.raises(ValueError, match="Cannot change column nullability: x: optional -> required"):
        update.update_column("x", required=True)


def test_set_default_value_pending_optional(table_v2: Table) -> None:
    """The default value check compares against the pending update, not the original column."""
    schema = Schema(NestedField(1, "d", IntegerType(), required=True, initial_default=10, write_default=10))
    update = UpdateSchema(transaction=table_v2.transaction(), schema=schema)
    update.make_column_optional("d").set_default_value("d", None)
    field = update._apply().find_field("d")
    assert not field.required
    assert field.write_default is None


def test_set_default_value_pending_restore_original(table_v2: Table) -> None:
    schema = Schema(NestedField(1, "d", IntegerType(), required=True, initial_default=10, write_default=10))
    update = UpdateSchema(transaction=table_v2.transaction(), schema=schema)
    update.set_default_value("d", 20).set_default_value("d", 10)
    assert update._apply().find_field("d").write_default == 10


def test_set_default_value_pending_type(table_v2: Table) -> None:
    schema = Schema(NestedField(1, "d", IntegerType()))
    update = UpdateSchema(transaction=table_v2.transaction(), schema=schema)
    update.update_column("d", LongType()).set_default_value("d", 2**40)
    field = update._apply().find_field("d")
    assert field.field_type == LongType()
    assert field.write_default == 2**40


def test_modify_column_under_deleted_ancestor(table_v2: Table) -> None:
    schema = Schema(
        NestedField(
            1,
            "a",
            StructType(
                NestedField(2, "b", StructType(NestedField(3, "x", IntegerType(), required=True))),
                NestedField(
                    4,
                    "l",
                    ListType(5, StructType(NestedField(6, "y", IntegerType(), required=True)), element_required=False),
                ),
            ),
        )
    )
    cases: list[tuple[str | tuple[str, ...], str | tuple[str, ...]]] = [
        ("a", ("a", "b", "x")),
        (("a", "b"), ("a", "b", "x")),
        ("a", "a.b.x"),
        ("a", ("a", "l", "element", "y")),
        (("a", "l"), ("a", "l", "element", "y")),
    ]
    for deleted, target in cases:
        update = UpdateSchema(transaction=table_v2.transaction(), schema=schema)
        update.delete_column(deleted)
        with pytest.raises(ValueError, match="Cannot update a column that will be deleted"):
            update.update_column(target, doc="d")
        with pytest.raises(ValueError, match="Cannot rename a column that will be deleted"):
            update.rename_column(target, "z")
        with pytest.raises(ValueError, match="Cannot update a column that will be deleted"):
            update.make_column_optional(target)
        with pytest.raises(ValueError, match="Cannot update a column that will be deleted"):
            update.set_default_value(target, 1)
        parent = tuple(target.split(".")) if isinstance(target, str) else target
        with pytest.raises(ValueError, match="Cannot add to a column that will be deleted"):
            update.add_column((*parent[:-1], "c"), IntegerType())

    # a deleted descendant does not block changes to its ancestors
    update = UpdateSchema(transaction=table_v2.transaction(), schema=schema)
    update.delete_column(("a", "b", "x"))
    update.update_column(("a", "b"), doc="d")
    assert update._apply().find_field("a.b").doc == "d"


def test_move_deleted_column_fails(table_v2: Table) -> None:
    schema = Schema(
        NestedField(1, "a", IntegerType()),
        NestedField(2, "b", IntegerType()),
        NestedField(3, "s", StructType(NestedField(4, "x", IntegerType()), NestedField(5, "y", IntegerType()))),
    )

    update = UpdateSchema(transaction=table_v2.transaction(), schema=schema)
    update.delete_column("a")
    with pytest.raises(ValueError, match="Cannot move missing column: a"):
        update.move_first("a")
    with pytest.raises(ValueError, match="Cannot move b before missing column: a"):
        update.move_before("b", "a")
    with pytest.raises(ValueError, match="Cannot move b after missing column: a"):
        update.move_after("b", "a")
    with pytest.raises(ValueError, match="Cannot move missing column: a"):
        update.move_before("a", "b")
    with pytest.raises(ValueError, match="Cannot move missing column: a"):
        update.move_after("a", "b")

    # Moving a column under a deleted ancestor is also rejected
    update.delete_column("s")
    with pytest.raises(ValueError, match=r"Cannot move missing column: s\.x"):
        update.move_first(("s", "x"))

    # Deleting a column referenced by a pending move is rejected
    update = UpdateSchema(transaction=table_v2.transaction(), schema=schema)
    update.move_first("a")
    with pytest.raises(ValueError, match="Cannot delete a column that has moves: a"):
        update.delete_column("a")

    update = UpdateSchema(transaction=table_v2.transaction(), schema=schema)
    update.move_before("b", "a")
    with pytest.raises(ValueError, match="Cannot delete a column that has moves: a"):
        update.delete_column("a")

    update = UpdateSchema(transaction=table_v2.transaction(), schema=schema)
    update.move_first(("s", "x"))
    with pytest.raises(ValueError, match="Cannot delete a column that has moves: s"):
        update.delete_column("s")

    # Re-adding a deleted column with the same name allows moving the new column
    update = UpdateSchema(transaction=table_v2.transaction(), schema=schema)
    update.delete_column("a")
    update.add_column("a", IntegerType())
    update.move_first("a")
    assert [f.name for f in update._apply().fields] == ["a", "b", "s"]


def test_move_deleted_column_case_insensitive_fails(table_v2: Table) -> None:
    schema = Schema(
        NestedField(1, "A", IntegerType()),
        NestedField(2, "B", IntegerType()),
        NestedField(3, "S", StructType(NestedField(4, "X", IntegerType()), NestedField(5, "Y", IntegerType()))),
    )

    update = UpdateSchema(transaction=table_v2.transaction(), schema=schema, case_sensitive=False)
    update.delete_column("a")
    with pytest.raises(ValueError, match="Cannot move missing column: A"):
        update.move_first("A")
    with pytest.raises(ValueError, match="Cannot move b before missing column: A"):
        update.move_before("b", "A")
    with pytest.raises(ValueError, match="Cannot move B after missing column: a"):
        update.move_after("B", "a")

    update.delete_column("s")
    with pytest.raises(ValueError, match=r"Cannot move missing column: S\.x"):
        update.move_first(("S", "x"))

    update = UpdateSchema(transaction=table_v2.transaction(), schema=schema, case_sensitive=False)
    update.move_first(("s", "X"))
    with pytest.raises(ValueError, match="Cannot delete a column that has moves: S"):
        update.delete_column("S")

    update = UpdateSchema(transaction=table_v2.transaction(), schema=schema, case_sensitive=False)
    update.delete_column("a")
    update.add_column("A", IntegerType())
    update.move_first("a")
    assert [f.name for f in update._apply().fields] == ["A", "B", "S"]


def test_update_map_key_fails(table_v2: Table) -> None:
    """Test that updating map keys is not allowed."""
    # Add a map column
    update = UpdateSchema(transaction=table_v2.transaction())
    update.add_column(
        path="metadata",
        field_type=MapType(key_id=1, key_type=StringType(), value_id=2, value_type=IntegerType(), value_required=False),
    )
    schema_with_map = update._apply()

    # Try to update the key - should fail even with allow_incompatible_changes
    update2 = UpdateSchema(transaction=table_v2.transaction(), allow_incompatible_changes=True, schema=schema_with_map)
    with pytest.raises(ValueError, match="Cannot update map keys"):
        update2.update_column(("metadata", "key"), required=False)._apply()


def test_update_map_value_required_to_optional(table_v2: Table) -> None:
    """Test that update_column can change map value from required to optional (safe direction)."""
    # Add a map column with required values
    update = UpdateSchema(transaction=table_v2.transaction())
    update.add_column(
        path="metadata",
        field_type=MapType(key_id=1, key_type=StringType(), value_id=2, value_type=IntegerType(), value_required=True),
    )
    schema_with_map = update._apply()

    # Verify initial state
    field = schema_with_map.find_field("metadata")
    assert isinstance(field.field_type, MapType)
    assert field.field_type.value_required is True

    # Update value to optional - should work without allow_incompatible_changes
    update2 = UpdateSchema(transaction=table_v2.transaction(), schema=schema_with_map)
    new_schema = update2.update_column(("metadata", "value"), required=False)._apply()

    # Verify the update
    field = new_schema.find_field("metadata")
    assert isinstance(field.field_type, MapType)
    assert field.field_type.value_required is False


def test_update_list_and_map_in_single_schema_change(table_v2: Table) -> None:
    """Test updating both list element and map value required properties in a single schema change."""
    # Add both a list and a map column with optional elements/values
    update = UpdateSchema(transaction=table_v2.transaction())
    update.add_column(path="tags", field_type=ListType(element_id=1, element_type=StringType(), element_required=False))
    update.add_column(
        path="metadata",
        field_type=MapType(key_id=1, key_type=StringType(), value_id=2, value_type=IntegerType(), value_required=False),
    )
    schema_with_both = update._apply()

    # Verify initial state
    list_field = schema_with_both.find_field("tags")
    assert isinstance(list_field.field_type, ListType)
    assert list_field.field_type.element_required is False

    map_field = schema_with_both.find_field("metadata")
    assert isinstance(map_field.field_type, MapType)
    assert map_field.field_type.value_required is False

    # Update both in a single schema change
    update2 = UpdateSchema(transaction=table_v2.transaction(), allow_incompatible_changes=True, schema=schema_with_both)
    update2.update_column(("tags", "element"), required=True)
    update2.update_column(("metadata", "value"), required=True)
    new_schema = update2._apply()

    # Verify both updates
    list_field = new_schema.find_field("tags")
    assert isinstance(list_field.field_type, ListType)
    assert list_field.field_type.element_required is True

    map_field = new_schema.find_field("metadata")
    assert isinstance(map_field.field_type, MapType)
    assert map_field.field_type.value_required is True


def test_update_nested_list_in_struct_required(table_v2: Table) -> None:
    """Test updating nested list element required property inside a struct."""

    # Add a struct column containing a list
    update = UpdateSchema(transaction=table_v2.transaction())
    struct_type = StructType(
        NestedField(
            field_id=1,
            name="coordinates",
            field_type=ListType(element_id=2, element_type=DoubleType(), element_required=False),
            required=False,
        )
    )
    update.add_column(path="location", field_type=struct_type)
    schema_with_nested = update._apply()

    # Verify initial state
    field = schema_with_nested.find_field("location")
    assert isinstance(field.field_type, StructType)
    nested_list = field.field_type.fields[0].field_type
    assert isinstance(nested_list, ListType)
    assert nested_list.element_required is False

    # Update nested list element to required
    update2 = UpdateSchema(transaction=table_v2.transaction(), allow_incompatible_changes=True, schema=schema_with_nested)
    new_schema = update2.update_column(("location", "coordinates", "element"), required=True)._apply()

    # Verify the update
    field = new_schema.find_field("location")
    nested_list = field.field_type.fields[0].field_type
    assert isinstance(nested_list, ListType)
    assert nested_list.element_required is True


def test_commit_to_table_with_unknown_transforms(example_table_metadata_v2: dict[str, Any]) -> None:
    """Like Java, a transform this version does not know does not block commits and is written back unchanged."""
    metadata = json.loads(json.dumps(example_table_metadata_v2))
    metadata["partition-specs"][0]["fields"][0]["transform"] = "zorder[3]"
    metadata["sort-orders"][0]["fields"][1]["transform"] = "zorder[3]"
    base_metadata = TableMetadataUtil.parse_obj(metadata)

    new_metadata = update_table_metadata(base_metadata, (SetPropertiesUpdate(updates={"k": "v"}),))

    assert new_metadata.properties["k"] == "v"
    written = json.loads(new_metadata.model_dump_json())
    assert written["partition-specs"][0]["fields"][0]["transform"] == "zorder[3]"
    assert written["sort-orders"][0]["fields"][1]["transform"] == "zorder[3]"


def test_apply_set_properties_update(table_v2: Table) -> None:
    base_metadata = table_v2.metadata

    new_metadata_no_update = update_table_metadata(base_metadata, (SetPropertiesUpdate(updates={}),))
    assert new_metadata_no_update == base_metadata

    new_metadata = update_table_metadata(
        base_metadata, (SetPropertiesUpdate(updates={"read.split.target.size": "123", "test_a": "test_a", "test_b": "test_b"}),)
    )

    assert base_metadata.properties == {"read.split.target.size": "134217728"}
    assert new_metadata.properties == {"read.split.target.size": "123", "test_a": "test_a", "test_b": "test_b"}

    new_metadata_add_only = update_table_metadata(new_metadata, (SetPropertiesUpdate(updates={"test_c": "test_c"}),))

    assert new_metadata_add_only.properties == {
        "read.split.target.size": "123",
        "test_a": "test_a",
        "test_b": "test_b",
        "test_c": "test_c",
    }
    assert new_metadata_add_only.last_updated_ms > base_metadata.last_updated_ms


def test_set_properties_format_version_upgrades(table_v1: Table) -> None:
    transaction = table_v1.transaction()
    transaction.set_properties({"format-version": "2", "owner": "test"})

    assert transaction.table_metadata.format_version == 2
    assert transaction.table_metadata.properties["owner"] == "test"
    assert "format-version" not in transaction.table_metadata.properties


def test_set_properties_same_format_version_is_noop(table_v2: Table) -> None:
    transaction = table_v2.transaction()
    transaction.set_properties({"format-version": "2"})

    assert transaction.table_metadata == table_v2.metadata
    assert transaction._updates == ()


@pytest.mark.parametrize("format_version", ["2.0", "two"])
def test_set_properties_rejects_non_integer_format_version(table_v1: Table, format_version: str) -> None:
    with pytest.raises(ValueError, match="Could not parse table property format-version to an integer"):
        table_v1.transaction().set_properties({"format-version": format_version})


@pytest.mark.parametrize("format_version", ["", None])
def test_set_properties_rejects_empty_format_version(table_v1: Table, format_version: str | None) -> None:
    with pytest.raises(ValueError, match="Invalid table property format-version"):
        table_v1.transaction().set_properties({"format-version": format_version})


def test_set_properties_format_version_commits_once(catalog: Catalog, table_schema_simple: Schema) -> None:
    catalog.create_namespace("ns")
    table = catalog.create_table("ns.t", table_schema_simple, properties={"format-version": "1"})

    Transaction(table, autocommit=True).set_properties({"format-version": "2", "owner": "test"})

    table = catalog.load_table("ns.t")
    assert table.format_version == 2
    assert table.properties["owner"] == "test"
    assert len(table.metadata.metadata_log) == 1


def test_set_properties_rejects_format_version_downgrade(table_v2: Table) -> None:
    with pytest.raises(ValueError, match="Cannot downgrade v2 table to v1"):
        table_v2.transaction().set_properties({"format-version": "1"})


def test_apply_set_properties_update_skips_unchanged_values(table_v2: Table) -> None:
    base_metadata = table_v2.metadata

    # The property already has this value, so nothing changes and nothing is recorded
    unchanged = update_table_metadata(base_metadata, (SetPropertiesUpdate(updates={"read.split.target.size": "134217728"}),))
    assert unchanged == base_metadata

    # A new key, or a new value for an existing key, is a real change
    added = update_table_metadata(base_metadata, (SetPropertiesUpdate(updates={"test_a": "test_a"}),))
    assert added.properties == {"read.split.target.size": "134217728", "test_a": "test_a"}

    changed = update_table_metadata(base_metadata, (SetPropertiesUpdate(updates={"read.split.target.size": "1"}),))
    assert changed.properties == {"read.split.target.size": "1"}

    # Mixed: one unchanged key and one new key still commits both
    mixed = update_table_metadata(
        base_metadata, (SetPropertiesUpdate(updates={"read.split.target.size": "134217728", "test_b": "test_b"}),)
    )
    assert mixed.properties == {"read.split.target.size": "134217728", "test_b": "test_b"}


@pytest.mark.parametrize("table_fixture", ["table_v1", "table_v2"])
@pytest.mark.parametrize("property_name", ["encryption.key-id", "encryption.data-key-length"])
def test_apply_set_properties_update_rejects_encryption_before_v3(
    table_fixture: str, property_name: str, request: pytest.FixtureRequest
) -> None:
    table: Table = request.getfixturevalue(table_fixture)

    with pytest.raises(ValueError, match=rf"Invalid properties for v{table.format_version}: \['{property_name}'\]"):
        update_table_metadata(table.metadata, (SetPropertiesUpdate(updates={property_name: "value"}),))


def test_apply_set_properties_update_allows_encryption_on_v3(table_v3: Table) -> None:
    new_metadata = update_table_metadata(
        table_v3.metadata,
        (SetPropertiesUpdate(updates={"encryption.key-id": "key", "encryption.data-key-length": "32"}),),
    )

    assert new_metadata.properties["encryption.key-id"] == "key"
    assert new_metadata.properties["encryption.data-key-length"] == "32"


def test_apply_remove_encryption_property_before_v3(table_v2: Table) -> None:
    # A pre-v3 table that already has encryption.key-id must be repairable
    base_metadata = table_v2.metadata.model_copy(
        update={"properties": {**table_v2.metadata.properties, "encryption.key-id": "key"}}
    )

    new_metadata = update_table_metadata(base_metadata, (RemovePropertiesUpdate(removals=["encryption.key-id"]),))

    assert "encryption.key-id" not in new_metadata.properties


def test_apply_remove_properties_update(table_v2: Table) -> None:
    base_metadata = update_table_metadata(
        table_v2.metadata,
        (SetPropertiesUpdate(updates={"test_a": "test_a", "test_b": "test_b", "test_c": "test_c", "test_d": "test_d"}),),
    )

    new_metadata_no_removal = update_table_metadata(base_metadata, (RemovePropertiesUpdate(removals=[]),))

    assert base_metadata == new_metadata_no_removal

    new_metadata = update_table_metadata(base_metadata, (RemovePropertiesUpdate(removals=["test_a", "test_c"]),))

    assert base_metadata.properties == {
        "read.split.target.size": "134217728",
        "test_a": "test_a",
        "test_b": "test_b",
        "test_c": "test_c",
        "test_d": "test_d",
    }
    assert new_metadata.properties == {"read.split.target.size": "134217728", "test_b": "test_b", "test_d": "test_d"}


def test_apply_remove_properties_update_ignores_unset_keys(table_v2: Table) -> None:
    base_metadata = table_v2.metadata

    new_metadata_no_removal = update_table_metadata(base_metadata, (RemovePropertiesUpdate(removals=["test_a"]),))

    # Removing only unset keys is a no-op: nothing is recorded, so last_updated_ms is not bumped
    # and the catalogs' skip-commit check still recognizes the metadata as unchanged
    assert new_metadata_no_removal == base_metadata

    new_metadata = update_table_metadata(base_metadata, (RemovePropertiesUpdate(removals=["read.split.target.size", "test_a"]),))

    assert base_metadata.properties == {"read.split.target.size": "134217728"}
    assert new_metadata.properties == {}
    assert new_metadata.last_updated_ms > base_metadata.last_updated_ms


def test_apply_remove_properties_update_removes_empty_string_value(table_v2: Table) -> None:
    base_metadata = update_table_metadata(table_v2.metadata, (SetPropertiesUpdate(updates={"empty": ""}),))
    assert base_metadata.properties["empty"] == ""

    new_metadata = update_table_metadata(base_metadata, (RemovePropertiesUpdate(removals=["empty"]),))

    # A property set to an empty string is still a set property, so removing it is a real change
    assert "empty" not in new_metadata.properties
    assert new_metadata != base_metadata


def test_apply_add_schema_update(table_v2: Table) -> None:
    transaction = table_v2.transaction()
    update = transaction.update_schema()
    update.add_column(path="b", field_type=IntegerType())
    update.commit()

    test_context = _TableMetadataUpdateContext()

    new_table_metadata = _apply_table_update(transaction._updates[0], base_metadata=table_v2.metadata, context=test_context)
    assert len(new_table_metadata.schemas) == 3
    assert new_table_metadata.current_schema_id == 1
    assert len(test_context._updates) == 1
    assert test_context._updates[0] == transaction._updates[0]
    assert test_context.is_added_schema(2)

    new_table_metadata = _apply_table_update(transaction._updates[1], base_metadata=new_table_metadata, context=test_context)
    assert len(new_table_metadata.schemas) == 3
    assert new_table_metadata.current_schema_id == 2
    assert len(test_context._updates) == 2
    assert test_context._updates[1] == transaction._updates[1]
    assert test_context.is_added_schema(2)


def test_apply_add_schema_update_with_id_of_a_different_schema(table_v2: Table) -> None:
    existing_schema = table_v2.metadata.schema_by_id(1)
    assert existing_schema is not None
    other_schema = Schema(
        *existing_schema.fields,
        NestedField(field_id=4, name="extra", field_type=LongType(), required=False),
        schema_id=existing_schema.schema_id,
    )

    with pytest.raises(ValueError, match="Schema with id 1 already exists"):
        update_table_metadata(table_v2.metadata, (AddSchemaUpdate(schema_=other_schema),))


def test_apply_add_schema_update_with_an_existing_schema_is_a_no_op(table_v2: Table) -> None:
    existing_schema = table_v2.metadata.schema_by_id(1)
    assert existing_schema is not None
    test_context = _TableMetadataUpdateContext()

    new_metadata = _apply_table_update(
        AddSchemaUpdate(schema_=existing_schema), base_metadata=table_v2.metadata, context=test_context
    )

    assert new_metadata == table_v2.metadata
    assert [schema.schema_id for schema in new_metadata.schemas] == [0, 1]
    assert new_metadata.last_column_id == table_v2.metadata.last_column_id
    # Recorded, so that a following SetCurrentSchemaUpdate(-1) resolves to the schema
    assert test_context.is_added_schema(1)


def test_update_metadata_table_schema(table_v2: Table) -> None:
    transaction = table_v2.transaction()
    update = transaction.update_schema()
    update.add_column(path="b", field_type=IntegerType())
    update.commit()
    new_metadata = update_table_metadata(table_v2.metadata, transaction._updates)
    apply_schema: Schema = next(schema for schema in new_metadata.schemas if schema.schema_id == 2)
    assert len(apply_schema.fields) == 4

    assert apply_schema == Schema(
        NestedField(field_id=1, name="x", field_type=LongType(), required=True),
        NestedField(field_id=2, name="y", field_type=LongType(), required=True, doc="comment"),
        NestedField(field_id=3, name="z", field_type=LongType(), required=True),
        NestedField(field_id=4, name="b", field_type=IntegerType(), required=False),
        identifier_field_ids=[1, 2],
    )
    assert apply_schema.schema_id == 2
    assert apply_schema.highest_field_id == 4

    assert new_metadata.current_schema_id == 2


def test_transaction_table_metadata_without_staged_updates(table_v2: Table) -> None:
    transaction = table_v2.transaction()
    assert transaction.table_metadata is table_v2.metadata


def test_transaction_table_metadata_with_staged_updates(table_v2: Table) -> None:
    transaction = table_v2.transaction()
    transaction.set_properties(test_a="test_a")

    assert transaction.table_metadata.properties["test_a"] == "test_a"
    assert transaction.table_metadata is not table_v2.metadata
    assert "test_a" not in table_v2.metadata.properties


def test_update_metadata_add_snapshot(table_v2: Table) -> None:
    new_snapshot = Snapshot(
        snapshot_id=25,
        parent_snapshot_id=19,
        sequence_number=200,
        timestamp_ms=1602638593590,
        manifest_list="s3:/a/b/c.avro",
        summary=Summary(Operation.APPEND),
        schema_id=3,
    )

    new_metadata = update_table_metadata(table_v2.metadata, (AddSnapshotUpdate(snapshot=new_snapshot),))
    assert len(new_metadata.snapshots) == 3
    assert new_metadata.snapshots[-1] == new_snapshot
    assert new_metadata.last_sequence_number == new_snapshot.sequence_number
    assert new_metadata.last_updated_ms == new_snapshot.timestamp_ms


def test_update_metadata_drops_intermediate_snapshots_from_snapshot_log(table_v2: Table) -> None:
    metadata = table_v2.metadata
    timestamp_ms = metadata.last_updated_ms + 1_000

    updates: list[TableUpdate] = []
    for offset, snapshot_id in enumerate((25, 26)):
        updates += [
            AddSnapshotUpdate(
                snapshot=Snapshot(
                    snapshot_id=snapshot_id,
                    parent_snapshot_id=metadata.current_snapshot_id,
                    sequence_number=metadata.last_sequence_number + 1 + offset,
                    timestamp_ms=timestamp_ms + offset,
                    manifest_list="s3:/a/b/c.avro",
                    summary=Summary(Operation.APPEND),
                    schema_id=1,
                )
            ),
            SetSnapshotRefUpdate(ref_name=MAIN_BRANCH, type="branch", snapshot_id=snapshot_id),
        ]

    # Snapshot 25 is replaced by 26 in the same commit, so it was never the current snapshot
    table_v2.metadata = update_table_metadata(metadata, tuple(updates))
    assert table_v2.history() == [*metadata.snapshot_log, SnapshotLogEntry(snapshot_id=26, timestamp_ms=timestamp_ms + 1)]
    assert table_v2.snapshot_by_id(25) is not None
    assert table_v2.snapshot_as_of_timestamp(timestamp_ms) == table_v2.snapshot_by_id(metadata.snapshot_log[-1].snapshot_id)
    assert table_v2.snapshot_as_of_timestamp(timestamp_ms + 1) == table_v2.snapshot_by_id(26)

    # Committed separately, both snapshots have been current
    assert update_table_metadata(update_table_metadata(metadata, tuple(updates[:2])), tuple(updates[2:])).snapshot_log == [
        *metadata.snapshot_log,
        SnapshotLogEntry(snapshot_id=25, timestamp_ms=timestamp_ms),
        SnapshotLogEntry(snapshot_id=26, timestamp_ms=timestamp_ms + 1),
    ]


def test_update_metadata_set_ref_snapshot(table_v2: Table) -> None:
    update, _ = table_v2.transaction()._set_ref_snapshot(
        snapshot_id=3051729675574597004,
        ref_name="main",
        type="branch",
        max_ref_age_ms=123123123,
        max_snapshot_age_ms=12312312312,
        min_snapshots_to_keep=1,
    )

    new_metadata = update_table_metadata(table_v2.metadata, update)
    assert len(new_metadata.snapshot_log) == 3
    assert new_metadata.snapshot_log[2].snapshot_id == 3051729675574597004
    assert new_metadata.current_snapshot_id == 3051729675574597004
    assert new_metadata.last_updated_ms > table_v2.metadata.last_updated_ms
    assert new_metadata.refs["main"] == SnapshotRef(
        snapshot_id=3051729675574597004,
        snapshot_ref_type="branch",
        min_snapshots_to_keep=1,
        max_snapshot_age_ms=12312312312,
        max_ref_age_ms=123123123,
    )


def test_update_metadata_set_snapshot_ref(table_v2: Table) -> None:
    update = SetSnapshotRefUpdate(
        ref_name="main",
        type="branch",
        snapshot_id=3051729675574597004,
        max_ref_age_ms=123123123,
        max_snapshot_age_ms=12312312312,
        min_snapshots_to_keep=1,
    )

    new_metadata = update_table_metadata(table_v2.metadata, (update,))
    assert len(new_metadata.snapshot_log) == 3
    assert new_metadata.snapshot_log[2].snapshot_id == 3051729675574597004
    assert new_metadata.current_snapshot_id == 3051729675574597004
    assert new_metadata.last_updated_ms > table_v2.metadata.last_updated_ms
    assert new_metadata.refs[update.ref_name] == SnapshotRef(
        snapshot_id=3051729675574597004,
        snapshot_ref_type="branch",
        min_snapshots_to_keep=1,
        max_snapshot_age_ms=12312312312,
        max_ref_age_ms=123123123,
    )


def test_update_metadata_set_snapshot_ref_rejects_main_tag(table_v2: Table) -> None:
    update = SetSnapshotRefUpdate(ref_name="main", type="tag", snapshot_id=3051729675574597004)

    with pytest.raises(ValueError, match="Cannot set main to a tag, it must be a branch"):
        update_table_metadata(table_v2.metadata, (update,))


def test_manage_snapshots_create_tag_main_when_main_is_absent(table_v2: Table) -> None:
    # Dropping the current snapshot removes main but keeps the other snapshots and refs
    table_v2.metadata = update_table_metadata(table_v2.metadata, (RemoveSnapshotsUpdate(snapshot_ids=[3055729675574597004]),))
    assert "main" not in table_v2.metadata.refs

    updates = table_v2.manage_snapshots().create_tag(3051729675574597004, "main")._updates

    with pytest.raises(ValueError, match="Cannot set main to a tag, it must be a branch"):
        update_table_metadata(table_v2.metadata, updates)


def test_update_metadata_set_snapshot_ref_allows_other_tags(table_v2: Table) -> None:
    update = SetSnapshotRefUpdate(ref_name="v1", type="tag", snapshot_id=3051729675574597004)

    new_metadata = update_table_metadata(table_v2.metadata, (update,))

    assert new_metadata.refs["v1"] == SnapshotRef(snapshot_id=3051729675574597004, snapshot_ref_type="tag")
    assert new_metadata.current_snapshot_id == table_v2.metadata.current_snapshot_id
    assert new_metadata.snapshot_log == table_v2.metadata.snapshot_log


def test_update_remove_snapshots(table_v2: Table) -> None:
    remove_snapshot = 3051729675574597004
    keep_snapshot = 3055729675574597004
    # assert fixture data to easily understand the test assumptions
    assert len(table_v2.metadata.snapshots) == 2
    assert len(table_v2.metadata.snapshot_log) == 2
    assert len(table_v2.metadata.refs) == 2
    update = RemoveSnapshotsUpdate(snapshot_ids=[remove_snapshot])
    new_metadata = update_table_metadata(table_v2.metadata, (update,))
    assert len(new_metadata.snapshots) == 1
    assert new_metadata.snapshots[0].snapshot_id == keep_snapshot
    # remove_snapshot is keep_snapshot's parent in the fixture; the parent id is kept even though it now dangles
    assert new_metadata.snapshots[0].parent_snapshot_id == remove_snapshot
    assert new_metadata.current_snapshot_id == keep_snapshot
    assert new_metadata.last_updated_ms > table_v2.metadata.last_updated_ms
    assert len(new_metadata.snapshot_log) == 1
    assert new_metadata.snapshot_log[0].snapshot_id == keep_snapshot
    assert len(new_metadata.refs) == 1
    assert new_metadata.refs["main"].snapshot_id == keep_snapshot


def test_update_remove_snapshots_with_no_snapshot_ids(table_v2: Table) -> None:
    new_metadata = update_table_metadata(table_v2.metadata, (RemoveSnapshotsUpdate(snapshot_ids=[]),))

    # Removing no snapshots is a no-op: nothing is recorded, so last_updated_ms is not bumped
    # and the catalogs' skip-commit check still recognizes the metadata as unchanged
    assert new_metadata == table_v2.metadata


def test_update_remove_snapshots_doesnt_exist(table_v2: Table) -> None:
    update = RemoveSnapshotsUpdate(
        snapshot_ids=[123],
    )
    with pytest.raises(ValueError, match="Snapshot with snapshot id 123 does not exist"):
        update_table_metadata(table_v2.metadata, (update,))


def test_update_remove_snapshots_remove_current_snapshot_id(table_v2: Table) -> None:
    update = RemoveSnapshotsUpdate(snapshot_ids=[3055729675574597004])
    new_metadata = update_table_metadata(table_v2.metadata, (update,))
    assert len(new_metadata.refs) == 1
    assert new_metadata.refs["test"].snapshot_id == 3051729675574597004
    assert new_metadata.current_snapshot_id is None


def test_update_remove_snapshot_ref(table_v2: Table) -> None:
    # assert fixture data to easily understand the test assumptions
    assert len(table_v2.metadata.refs) == 2
    update = RemoveSnapshotRefUpdate(ref_name="test")
    new_metadata = update_table_metadata(table_v2.metadata, (update,))
    assert len(new_metadata.refs) == 1
    assert new_metadata.refs["main"].snapshot_id == 3055729675574597004


def test_update_metadata_add_update_sort_order(table_v2: Table) -> None:
    new_sort_order = SortOrder(order_id=table_v2.sort_order().order_id + 1)
    new_metadata = update_table_metadata(
        table_v2.metadata,
        (AddSortOrderUpdate(sort_order=new_sort_order), SetDefaultSortOrderUpdate(sort_order_id=-1)),
    )
    assert len(new_metadata.sort_orders) == 2
    assert new_metadata.sort_orders[-1] == new_sort_order
    assert new_metadata.default_sort_order_id == new_sort_order.order_id
    assert new_metadata.last_updated_ms > table_v2.metadata.last_updated_ms


def test_update_metadata_update_sort_order_invalid(table_v2: Table) -> None:
    with pytest.raises(ValueError, match="Cannot set current sort order to the last added one when no sort order has been added"):
        update_table_metadata(table_v2.metadata, (SetDefaultSortOrderUpdate(sort_order_id=-1),))

    invalid_order_id = 10
    with pytest.raises(ValueError, match=f"Sort order with id {invalid_order_id} does not exist"):
        update_table_metadata(table_v2.metadata, (SetDefaultSortOrderUpdate(sort_order_id=invalid_order_id),))


def _schema_with_added_columns() -> Schema:
    return Schema(
        NestedField(field_id=1, name="x", field_type=LongType(), required=True),
        NestedField(field_id=2, name="y", field_type=LongType(), required=True, doc="comment"),
        NestedField(field_id=3, name="z", field_type=LongType(), required=True),
        NestedField(field_id=4, name="w", field_type=LongType(), required=False),
        NestedField(field_id=5, name="l", field_type=ListType(element_id=6, element_type=IntegerType()), required=False),
        schema_id=2,
    )


@pytest.mark.parametrize(
    "spec, error",
    [
        (
            PartitionSpec(PartitionField(source_id=99, field_id=1001, transform=IdentityTransform(), name="u"), spec_id=1),
            "Cannot find source column for partition field",
        ),
        (
            PartitionSpec(PartitionField(source_id=1, field_id=1001, transform=DayTransform(), name="x_day"), spec_id=1),
            "Invalid source field x with type long for transform: day",
        ),
    ],
)
def test_update_metadata_add_partition_spec_invalid(table_v2: Table, spec: PartitionSpec, error: str) -> None:
    with pytest.raises(IcebergValidationError, match=error):
        update_table_metadata(table_v2.metadata, (AddPartitionSpecUpdate(spec=spec),))


@pytest.mark.parametrize(
    "set_current_schema_first, source_id, error",
    [
        (True, 4, None),
        (True, 5, "Cannot partition by non-primitive source field"),
        (False, 4, "Cannot find source column for partition field"),
    ],
)
def test_update_metadata_add_partition_spec_uses_current_schema(
    table_v2: Table, set_current_schema_first: bool, source_id: int, error: str | None
) -> None:
    spec = PartitionSpec(PartitionField(source_id=source_id, field_id=1001, transform=IdentityTransform(), name="p"), spec_id=1)
    schema_updates: tuple[TableUpdate, ...] = (
        AddSchemaUpdate(schema_=_schema_with_added_columns()),
        SetCurrentSchemaUpdate(schema_id=-1),
    )
    spec_update = AddPartitionSpecUpdate(spec=spec)
    updates = (*schema_updates, spec_update) if set_current_schema_first else (schema_updates[0], spec_update, schema_updates[1])

    if error is None:
        assert update_table_metadata(table_v2.metadata, updates).partition_specs[-1] == spec
    else:
        with pytest.raises(IcebergValidationError, match=error):
            update_table_metadata(table_v2.metadata, updates)


@pytest.mark.parametrize(
    "sort_order, error",
    [
        (
            SortOrder(SortField(source_id=99, transform=IdentityTransform()), order_id=4),
            "Cannot find source column for sort field",
        ),
        (
            SortOrder(SortField(source_id=1, transform=DayTransform()), order_id=4),
            "Invalid source field x with type long for transform: day",
        ),
    ],
)
def test_update_metadata_add_sort_order_invalid(table_v2: Table, sort_order: SortOrder, error: str) -> None:
    with pytest.raises(IcebergValidationError, match=error):
        update_table_metadata(table_v2.metadata, (AddSortOrderUpdate(sort_order=sort_order),))


@pytest.mark.parametrize(
    "set_current_schema_first, source_id, error",
    [
        (True, 4, None),
        (True, 5, "Cannot sort by non-primitive source field"),
        (False, 4, "Cannot find source column for sort field"),
    ],
)
def test_update_metadata_add_sort_order_uses_current_schema(
    table_v2: Table, set_current_schema_first: bool, source_id: int, error: str | None
) -> None:
    sort_order = SortOrder(SortField(source_id=source_id, transform=IdentityTransform()), order_id=4)
    schema_updates: tuple[TableUpdate, ...] = (
        AddSchemaUpdate(schema_=_schema_with_added_columns()),
        SetCurrentSchemaUpdate(schema_id=-1),
    )
    sort_order_update = AddSortOrderUpdate(sort_order=sort_order)
    updates = (
        (*schema_updates, sort_order_update)
        if set_current_schema_first
        else (schema_updates[0], sort_order_update, schema_updates[1])
    )

    if error is None:
        assert update_table_metadata(table_v2.metadata, updates).sort_orders[-1] == sort_order
    else:
        with pytest.raises(IcebergValidationError, match=error):
            update_table_metadata(table_v2.metadata, updates)


def test_update_metadata_re_adding_existing_partition_spec_is_not_checked_again(table_v2: Table) -> None:
    # The existing spec is identity(x), and x is dropped from the current schema before the spec is re-added
    existing_spec = table_v2.metadata.spec()
    schema_without_x = Schema(
        NestedField(field_id=2, name="y", field_type=LongType(), required=True),
        NestedField(field_id=3, name="z", field_type=LongType(), required=True),
        schema_id=2,
    )
    updates = (
        AddPartitionSpecUpdate(spec=PartitionSpec(spec_id=1)),
        SetDefaultSpecUpdate(spec_id=-1),
        AddSchemaUpdate(schema_=schema_without_x),
        SetCurrentSchemaUpdate(schema_id=-1),
        AddPartitionSpecUpdate(spec=existing_spec),
    )

    assert update_table_metadata(table_v2.metadata, updates).current_schema_id == 2


def test_update_metadata_checks_partition_names_against_current_schema(table_v2: Table) -> None:
    # Each case adds a column and a partition field of the same name that is not sourced from that column
    cases = [
        (
            PartitionField(source_id=1, field_id=1001, transform=BucketTransform(4), name="x_bucket"),
            "Cannot create partition with a name that exists in schema: x_bucket",
        ),
        (
            PartitionField(source_id=1, field_id=1001, transform=IdentityTransform(), name="x_copy"),
            "Cannot create identity partition sourced from different field in schema: x_copy",
        ),
    ]
    for field, error in cases:
        schema = Schema(
            *table_v2.metadata.schema().fields,
            NestedField(field_id=4, name=field.name, field_type=LongType(), required=False),
            schema_id=2,
        )
        spec = PartitionSpec(field, spec_id=1)
        schema_updates = (AddSchemaUpdate(schema_=schema), SetCurrentSchemaUpdate(schema_id=-1))
        spec_updates = (AddPartitionSpecUpdate(spec=spec), SetDefaultSpecUpdate(spec_id=-1))

        # Either change is refused on top of the other, as when a stale handle commits it after another writer
        with pytest.raises(ValueError, match=error):
            update_table_metadata(update_table_metadata(table_v2.metadata, schema_updates), spec_updates)
        with pytest.raises(ValueError, match=error):
            update_table_metadata(update_table_metadata(table_v2.metadata, spec_updates), schema_updates)


def test_update_metadata_set_current_schema_allows_partition_name_of_dropped_source(table_v2: Table) -> None:
    # Spec 0 is identity(x); x is dropped and a new column takes its name, which leaves spec 0 as a historical spec
    schema = Schema(
        NestedField(field_id=2, name="y", field_type=LongType(), required=True),
        NestedField(field_id=3, name="z", field_type=LongType(), required=True),
        NestedField(field_id=4, name="x", field_type=LongType(), required=False),
        schema_id=2,
    )
    updates = (
        AddPartitionSpecUpdate(spec=PartitionSpec(spec_id=1)),
        SetDefaultSpecUpdate(spec_id=-1),
        AddSchemaUpdate(schema_=schema),
        SetCurrentSchemaUpdate(schema_id=-1),
    )

    assert update_table_metadata(table_v2.metadata, updates).current_schema_id == 2


def test_update_metadata_re_adding_existing_sort_order_is_not_checked_again(table_v2: Table) -> None:
    # The existing sort order sorts by y and bucket(z), and z is dropped from the current schema before it is re-added
    existing_sort_order = table_v2.metadata.sort_order_by_id(3)
    assert existing_sort_order is not None
    schema_without_z = Schema(
        NestedField(field_id=1, name="x", field_type=LongType(), required=True),
        NestedField(field_id=2, name="y", field_type=LongType(), required=True),
        schema_id=2,
    )
    updates = (
        AddSortOrderUpdate(sort_order=UNSORTED_SORT_ORDER),
        SetDefaultSortOrderUpdate(sort_order_id=UNSORTED_SORT_ORDER.order_id),
        AddSchemaUpdate(schema_=schema_without_z),
        SetCurrentSchemaUpdate(schema_id=-1),
        AddSortOrderUpdate(sort_order=existing_sort_order),
    )

    assert update_table_metadata(table_v2.metadata, updates).current_schema_id == 2


def test_update_metadata_re_adding_existing_partition_spec_does_not_duplicate_it(table_v2: Table) -> None:
    existing_spec = table_v2.metadata.spec()
    new_spec = PartitionSpec(spec_id=1)

    added = update_table_metadata(table_v2.metadata, (AddPartitionSpecUpdate(spec=new_spec),))
    re_added = update_table_metadata(added, (AddPartitionSpecUpdate(spec=new_spec), AddPartitionSpecUpdate(spec=existing_spec)))

    assert [spec.spec_id for spec in added.partition_specs] == [0, 1]
    assert re_added.model_copy(update={"last_updated_ms": added.last_updated_ms}) == added


def test_update_metadata_re_adding_existing_partition_spec_can_be_set_as_default(table_v2: Table) -> None:
    new_spec = PartitionSpec(spec_id=1)
    added = update_table_metadata(table_v2.metadata, (AddPartitionSpecUpdate(spec=new_spec),))

    # Spec 1 already exists, so adding it again must still let "the last added spec" resolve to it
    updated = update_table_metadata(added, (AddPartitionSpecUpdate(spec=new_spec), SetDefaultSpecUpdate(spec_id=-1)))

    assert updated.default_spec_id == 1
    assert [spec.spec_id for spec in updated.partition_specs] == [0, 1]


def test_update_metadata_re_adding_existing_sort_order_does_not_duplicate_it(table_v2: Table) -> None:
    existing_sort_order = table_v2.metadata.sort_order_by_id(3)
    assert existing_sort_order is not None
    new_sort_order = SortOrder(SortField(source_id=2, transform=IdentityTransform()), order_id=4)

    added = update_table_metadata(table_v2.metadata, (AddSortOrderUpdate(sort_order=new_sort_order),))
    re_added = update_table_metadata(
        added, (AddSortOrderUpdate(sort_order=new_sort_order), AddSortOrderUpdate(sort_order=existing_sort_order))
    )

    assert [sort_order.order_id for sort_order in added.sort_orders] == [
        table_order.order_id for table_order in table_v2.metadata.sort_orders
    ] + [4]
    assert re_added.model_copy(update={"last_updated_ms": added.last_updated_ms}) == added


def test_update_metadata_re_adding_existing_sort_order_can_be_set_as_default(table_v2: Table) -> None:
    new_sort_order = SortOrder(SortField(source_id=2, transform=IdentityTransform()), order_id=4)
    added = update_table_metadata(table_v2.metadata, (AddSortOrderUpdate(sort_order=new_sort_order),))

    # Order 4 already exists, so adding it again must still let "the last added order" resolve to it
    updated = update_table_metadata(
        added, (AddSortOrderUpdate(sort_order=new_sort_order), SetDefaultSortOrderUpdate(sort_order_id=-1))
    )

    assert updated.default_sort_order_id == 4
    assert [sort_order.order_id for sort_order in updated.sort_orders] == [
        sort_order.order_id for sort_order in added.sort_orders
    ]


def test_update_metadata_with_multiple_updates(table_v1: Table) -> None:
    base_metadata = table_v1.metadata
    transaction = table_v1.transaction()
    transaction.upgrade_table_version(format_version=2)

    schema_update_1 = transaction.update_schema()
    schema_update_1.add_column(path="b", field_type=IntegerType())
    schema_update_1.commit()

    transaction.set_properties(owner="test", test_a="test_a", test_b="test_b", test_c="test_c")

    test_updates = transaction._updates

    new_snapshot = Snapshot(
        snapshot_id=25,
        parent_snapshot_id=19,
        sequence_number=200,
        timestamp_ms=1602638593590,
        manifest_list="s3:/a/b/c.avro",
        summary=Summary(Operation.APPEND),
        schema_id=3,
    )

    test_updates += (
        AddSnapshotUpdate(snapshot=new_snapshot),
        SetPropertiesUpdate(updates={"test_a": "test_a1"}),
        SetSnapshotRefUpdate(
            ref_name="main",
            type="branch",
            snapshot_id=25,
            max_ref_age_ms=123123123,
            max_snapshot_age_ms=12312312312,
            min_snapshots_to_keep=1,
        ),
        RemovePropertiesUpdate(removals=["test_c", "test_b"]),
    )

    new_metadata = update_table_metadata(base_metadata, test_updates)
    # rebuild the metadata to trigger validation
    new_metadata = TableMetadataUtil.parse_obj(copy(new_metadata.model_dump()))

    # UpgradeFormatVersionUpdate
    assert new_metadata.format_version == 2
    assert isinstance(new_metadata, TableMetadataV2)

    # UpdateSchema
    assert len(new_metadata.schemas) == 2
    assert new_metadata.current_schema_id == 1
    assert new_metadata.schema_by_id(new_metadata.current_schema_id).highest_field_id == 4  # type: ignore

    # AddSchemaUpdate
    assert len(new_metadata.snapshots) == 2
    assert new_metadata.snapshots[-1] == new_snapshot
    assert new_metadata.last_sequence_number == new_snapshot.sequence_number
    assert new_metadata.last_updated_ms == new_snapshot.timestamp_ms

    # SetSnapshotRefUpdate
    assert len(new_metadata.snapshot_log) == 1
    assert new_metadata.snapshot_log[0].snapshot_id == 25
    assert new_metadata.current_snapshot_id == 25
    assert new_metadata.last_updated_ms == 1602638593590
    assert new_metadata.refs["main"] == SnapshotRef(
        snapshot_id=25,
        snapshot_ref_type="branch",
        min_snapshots_to_keep=1,
        max_snapshot_age_ms=12312312312,
        max_ref_age_ms=123123123,
    )

    # Set/RemovePropertiesUpdate
    assert new_metadata.properties == {"owner": "test", "test_a": "test_a1"}


def test_update_metadata_schema_immutability(
    table_v2_with_fixed_and_decimal_types: TableMetadataV2,
) -> None:
    update = SetSnapshotRefUpdate(
        ref_name="main",
        type="branch",
        snapshot_id=3051729675574597004,
        max_ref_age_ms=123123123,
        max_snapshot_age_ms=12312312312,
        min_snapshots_to_keep=1,
    )

    new_metadata = update_table_metadata(
        table_v2_with_fixed_and_decimal_types.metadata,
        (update,),
    )

    assert new_metadata.schemas[0].fields == (
        NestedField(field_id=1, name="x", field_type=LongType(), required=True),
        NestedField(field_id=4, name="a", field_type=DecimalType(precision=16, scale=2), required=True),
        NestedField(field_id=5, name="b", field_type=DecimalType(precision=16, scale=8), required=True),
        NestedField(field_id=6, name="c", field_type=FixedType(length=16), required=True),
        NestedField(field_id=7, name="d", field_type=FixedType(length=18), required=True),
    )


def test_metadata_isolation_from_illegal_updates(table_v1: Table) -> None:
    base_metadata = table_v1.metadata
    base_metadata_backup = base_metadata.model_copy(deep=True)

    # Apply legal updates on the table metadata
    transaction = table_v1.transaction()
    schema_update_1 = transaction.update_schema()
    schema_update_1.add_column(path="b", field_type=IntegerType())
    schema_update_1.commit()
    test_updates = transaction._updates
    new_snapshot = Snapshot(
        snapshot_id=25,
        parent_snapshot_id=19,
        sequence_number=200,
        timestamp_ms=1602638573590,
        manifest_list="s3:/a/b/c.avro",
        summary=Summary(Operation.APPEND),
        schema_id=3,
    )
    test_updates += (
        AddSnapshotUpdate(snapshot=new_snapshot),
        SetSnapshotRefUpdate(
            ref_name="main",
            type="branch",
            snapshot_id=25,
            max_ref_age_ms=123123123,
            max_snapshot_age_ms=12312312312,
            min_snapshots_to_keep=1,
        ),
    )
    new_metadata = update_table_metadata(base_metadata, test_updates)

    # Check that the original metadata is not modified
    assert base_metadata == base_metadata_backup

    # Perform illegal update on the new metadata:
    # TableMetadata should be immutable, but the pydantic's frozen config cannot prevent
    # operations such as list append.
    new_metadata.partition_specs.append(PartitionSpec(spec_id=0))
    assert len(new_metadata.partition_specs) == 2

    # The original metadata should not be affected by the illegal update on the new metadata
    assert len(base_metadata.partition_specs) == 1


def test_update_metadata_shares_unchanged_models(table_v2: Table) -> None:
    base_metadata = table_v2.metadata
    new_metadata = update_table_metadata(base_metadata, (SetPropertiesUpdate(updates={"test_a": "test_a"}),))

    # The containers are copied, so a list append or dict assignment cannot reach the base metadata
    assert new_metadata.snapshots is not base_metadata.snapshots
    assert new_metadata.refs is not base_metadata.refs
    assert new_metadata.properties is not base_metadata.properties
    # The frozen models they hold are shared, so the cost does not grow with the table history
    assert all(new is base for new, base in zip(new_metadata.snapshots, base_metadata.snapshots, strict=True))
    assert all(new is base for new, base in zip(new_metadata.schemas, base_metadata.schemas, strict=True))
    assert "test_a" not in base_metadata.properties


def test_generate_snapshot_id(table_v2: Table) -> None:
    assert isinstance(_generate_snapshot_id(), int)
    assert isinstance(table_v2.metadata.new_snapshot_id(), int)


def test_assert_create(table_v2: Table) -> None:
    AssertCreate().validate(None)

    with pytest.raises(CommitFailedException, match="Table already exists"):
        AssertCreate().validate(table_v2.metadata)


def test_assert_table_uuid(table_v2: Table) -> None:
    base_metadata = table_v2.metadata
    AssertTableUUID(uuid=base_metadata.table_uuid).validate(base_metadata)

    with pytest.raises(CommitFailedException, match="Requirement failed: current table metadata is missing"):
        AssertTableUUID(uuid=uuid.UUID("9c12d441-03fe-4693-9a96-a0705ddf69c2")).validate(None)

    with pytest.raises(
        CommitFailedException,
        match="Table UUID does not match: 9c12d441-03fe-4693-9a96-a0705ddf69c2 != 9c12d441-03fe-4693-9a96-a0705ddf69c1",
    ):
        AssertTableUUID(uuid=uuid.UUID("9c12d441-03fe-4693-9a96-a0705ddf69c2")).validate(base_metadata)


def test_assert_ref_snapshot_id(table_v2: Table) -> None:
    base_metadata = table_v2.metadata
    AssertRefSnapshotId(ref=MAIN_BRANCH, snapshot_id=base_metadata.current_snapshot_id).validate(base_metadata)

    with pytest.raises(CommitFailedException, match="Requirement failed: current table metadata is missing"):
        AssertRefSnapshotId(ref=MAIN_BRANCH, snapshot_id=1).validate(None)

    with pytest.raises(
        CommitFailedException,
        match=f"Requirement failed: branch {MAIN_BRANCH} was created concurrently",
    ):
        AssertRefSnapshotId(ref=MAIN_BRANCH, snapshot_id=None).validate(base_metadata)

    with pytest.raises(
        CommitFailedException,
        match=f"Requirement failed: branch {MAIN_BRANCH} has changed: expected id 1, found 3055729675574597004",
    ):
        AssertRefSnapshotId(ref=MAIN_BRANCH, snapshot_id=1).validate(base_metadata)

    non_existing_ref = "not_exist_branch_or_tag"
    assert table_v2.refs().get("not_exist_branch_or_tag") is None

    with pytest.raises(
        CommitFailedException,
        match=f"Requirement failed: branch or tag {non_existing_ref} is missing, expected 1",
    ):
        AssertRefSnapshotId(ref=non_existing_ref, snapshot_id=1).validate(base_metadata)

    # existing Tag in metadata: test
    ref_tag = table_v2.refs().get("test")
    assert ref_tag is not None
    assert ref_tag.snapshot_ref_type == SnapshotRefType.TAG, "TAG test should be present in table to be tested"

    with pytest.raises(
        CommitFailedException,
        match="Requirement failed: tag test has changed: expected id 3055729675574597004, found 3051729675574597004",
    ):
        AssertRefSnapshotId(ref="test", snapshot_id=3055729675574597004).validate(base_metadata)

    expected_json = '{"type":"assert-ref-snapshot-id","ref":"main","snapshot-id":null}'
    assert AssertRefSnapshotId(ref="main").model_dump_json() == expected_json


def test_assert_last_assigned_field_id(table_v2: Table) -> None:
    base_metadata = table_v2.metadata
    AssertLastAssignedFieldId(last_assigned_field_id=base_metadata.last_column_id).validate(base_metadata)

    with pytest.raises(CommitFailedException, match="Requirement failed: current table metadata is missing"):
        AssertLastAssignedFieldId(last_assigned_field_id=1).validate(None)

    with pytest.raises(
        CommitFailedException,
        match="Requirement failed: last assigned field id has changed: expected 1, found 3",
    ):
        AssertLastAssignedFieldId(last_assigned_field_id=1).validate(base_metadata)


def test_assert_current_schema_id(table_v2: Table) -> None:
    base_metadata = table_v2.metadata
    AssertCurrentSchemaId(current_schema_id=base_metadata.current_schema_id).validate(base_metadata)

    with pytest.raises(CommitFailedException, match="Requirement failed: current table metadata is missing"):
        AssertCurrentSchemaId(current_schema_id=1).validate(None)

    with pytest.raises(
        CommitFailedException,
        match="Requirement failed: current schema id has changed: expected 2, found 1",
    ):
        AssertCurrentSchemaId(current_schema_id=2).validate(base_metadata)


def test_last_assigned_partition_id(table_v2: Table) -> None:
    base_metadata = table_v2.metadata
    AssertLastAssignedPartitionId(last_assigned_partition_id=base_metadata.last_partition_id).validate(base_metadata)

    with pytest.raises(CommitFailedException, match="Requirement failed: current table metadata is missing"):
        AssertLastAssignedPartitionId(last_assigned_partition_id=1).validate(None)

    with pytest.raises(
        CommitFailedException,
        match="Requirement failed: last assigned partition id has changed: expected 1, found 1000",
    ):
        AssertLastAssignedPartitionId(last_assigned_partition_id=1).validate(base_metadata)


def test_update_spec_rejects_duplicate_partition_name(table_v2: Table) -> None:
    txn = table_v2.transaction()
    txn.update_spec().add_field("y", BucketTransform(16), "y_bucket").commit()

    with pytest.raises(ValueError, match="Partition name has to be unique: y_bucket"):
        txn.update_spec().rename_field("x", "y_bucket").commit()

    with pytest.raises(ValueError, match="Partition name has to be unique: z_bucket"):
        txn.update_spec().rename_field("y_bucket", "z_bucket").add_field("z", BucketTransform(16), "z_bucket").commit()


def test_update_spec_rejects_empty_partition_name(table_v2: Table) -> None:
    with pytest.raises(ValueError, match="Undefined name"):
        table_v2.transaction().update_spec().add_field("z", BucketTransform(16), "").commit()


@pytest.mark.parametrize("table", [lf("table_v2"), lf("table_v3")])
def test_update_spec_reuses_removed_partition_field_id(table: Table) -> None:
    txn = table.transaction()
    txn.update_spec().remove_field("x").add_field("y", BucketTransform(16), "y_bucket").commit()
    txn.update_spec().add_identity("x").commit()

    assert txn.table_metadata.spec().fields == (
        PartitionField(source_id=2, field_id=1001, transform=BucketTransform(16), name="y_bucket"),
        PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="x"),
    )
    assert txn.table_metadata.last_partition_id == 1001


@pytest.mark.parametrize("table", [lf("table_v2"), lf("table_v3")])
def test_update_spec_remove_and_add_same_field_reuses_id(table: Table) -> None:
    txn = table.transaction()
    txn.update_spec().remove_field("x").add_identity("x").commit()

    assert txn.table_metadata.spec().fields == (
        PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="x"),
    )
    assert txn.table_metadata.last_partition_id == 1000


def test_update_spec_remove_and_add_field_with_same_name(table_v1: Table, table_v2: Table) -> None:
    for table in [table_v1, table_v2]:
        txn = table.transaction()
        txn.update_spec().add_field("y", BucketTransform(16), "y_shard").commit()
        txn.update_spec().remove_field("y_shard").add_field("y", BucketTransform(32), "y_shard").commit()

        if table.format_version == 1:
            assert txn.table_metadata.spec().fields == (
                PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="x"),
                PartitionField(source_id=2, field_id=1001, transform=VoidTransform(), name="y_shard_1001"),
                PartitionField(source_id=2, field_id=1002, transform=BucketTransform(32), name="y_shard"),
            )
        else:
            assert txn.table_metadata.spec().fields == (
                PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="x"),
                PartitionField(source_id=2, field_id=1002, transform=BucketTransform(32), name="y_shard"),
            )


def test_update_spec_rename_onto_removed_partition_field_name(catalog: Catalog) -> None:
    catalog.create_namespace("default")
    schema = Schema(
        NestedField(1, "x", IntegerType(), required=False),
        NestedField(2, "y", IntegerType(), required=False),
    )
    spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="x"))
    table = catalog.create_table(
        "default.rename_onto_removed", schema=schema, partition_spec=spec, properties={"format-version": "1"}
    )
    table.update_spec().add_field("y", BucketTransform(16), "y_shard").commit()
    table.update_spec().remove_field("y_shard").commit()
    table.update_spec().rename_field("x", "y_shard").commit()

    assert catalog.load_table("default.rename_onto_removed").spec().fields == (
        PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="y_shard"),
        PartitionField(source_id=2, field_id=1001, transform=VoidTransform(), name="y_shard_1001"),
    )


def test_update_spec_rename_onto_explicit_void_partition_field_name(table_v2: Table) -> None:
    txn = table_v2.transaction()
    txn.update_spec().add_field("y", VoidTransform(), "y_shard").commit()
    txn.update_spec().rename_field("x", "y_shard").commit()

    assert txn.table_metadata.spec().fields == (
        PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="y_shard"),
        PartitionField(source_id=2, field_id=1001, transform=VoidTransform(), name="y_shard_1001"),
    )


def test_update_spec_rename_to_unused_partition_field_name(table_v2: Table) -> None:
    txn = table_v2.transaction()
    txn.update_spec().rename_field("x", "x_shard").commit()

    assert txn.table_metadata.spec().fields == (
        PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="x_shard"),
    )


def test_update_spec_rename_onto_void_rejects_removal_in_same_update(table_v1: Table, table_v2: Table) -> None:
    for table in (table_v1, table_v2):
        txn = table.transaction()
        txn.update_spec().add_field("y", VoidTransform(), "y_shard").commit()

        with pytest.raises(ValueError, match=r"^Cannot delete and rename partition field y_shard$"):
            txn.update_spec().remove_field("y_shard").rename_field("x", "y_shard").commit()

        with pytest.raises(ValueError, match=r"^Cannot rename and delete field y_shard$"):
            txn.update_spec().rename_field("x", "y_shard").remove_field("y_shard").commit()


def test_update_spec_cascades_void_name_collisions(table_v2: Table) -> None:
    for add_field in (False, True):
        txn = table_v2.transaction()
        txn.update_spec().add_field("y", VoidTransform(), "y_shard").add_field("z", VoidTransform(), "y_shard_1001").commit()

        expected: tuple[PartitionField, ...] = (
            PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="x" if add_field else "y_shard"),
            PartitionField(source_id=2, field_id=1001, transform=VoidTransform(), name="y_shard_1001"),
            PartitionField(source_id=3, field_id=1002, transform=VoidTransform(), name="y_shard_1001_1002"),
        )
        if add_field:
            txn.update_spec().add_field("y", BucketTransform(16), "y_shard").commit()
            expected += (PartitionField(source_id=2, field_id=1003, transform=BucketTransform(16), name="y_shard"),)
        else:
            txn.update_spec().rename_field("x", "y_shard").commit()

        assert txn.table_metadata.spec().fields == expected


def test_assert_default_spec_id(table_v2: Table) -> None:
    base_metadata = table_v2.metadata
    AssertDefaultSpecId(default_spec_id=base_metadata.default_spec_id).validate(base_metadata)

    with pytest.raises(CommitFailedException, match="Requirement failed: current table metadata is missing"):
        AssertDefaultSpecId(default_spec_id=1).validate(None)

    with pytest.raises(
        CommitFailedException,
        match="Requirement failed: default spec id has changed: expected 1, found 0",
    ):
        AssertDefaultSpecId(default_spec_id=1).validate(base_metadata)


def test_assert_default_sort_order_id(table_v2: Table) -> None:
    base_metadata = table_v2.metadata
    AssertDefaultSortOrderId(default_sort_order_id=base_metadata.default_sort_order_id).validate(base_metadata)

    with pytest.raises(CommitFailedException, match="Requirement failed: current table metadata is missing"):
        AssertDefaultSortOrderId(default_sort_order_id=1).validate(None)

    with pytest.raises(
        CommitFailedException,
        match="Requirement failed: default sort order id has changed: expected 1, found 3",
    ):
        AssertDefaultSortOrderId(default_sort_order_id=1).validate(base_metadata)


def test_correct_schema() -> None:
    table_metadata = TableMetadataV2.model_validate(
        {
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
                        {"id": 2, "name": "y", "required": True, "type": "long"},
                        {"id": 3, "name": "z", "required": True, "type": "long"},
                    ],
                },
            ],
            "default-spec-id": 0,
            "partition-specs": [
                {"spec-id": 0, "fields": [{"name": "x", "transform": "identity", "source-id": 1, "field-id": 1000}]}
            ],
            "last-partition-id": 1000,
            "default-sort-order-id": 0,
            "sort-orders": [],
            "current-snapshot-id": 123,
            "snapshots": [
                {
                    "snapshot-id": 234,
                    "timestamp-ms": 1515100955770,
                    "sequence-number": 0,
                    "summary": {"operation": "append"},
                    "manifest-list": "s3://a/b/1.avro",
                    "schema-id": 10,
                },
                {
                    "snapshot-id": 123,
                    "timestamp-ms": 1515100955770,
                    "sequence-number": 0,
                    "summary": {"operation": "append"},
                    "manifest-list": "s3://a/b/1.avro",
                    "schema-id": 0,
                },
            ],
        }
    )

    t = Table(
        identifier=("default", "t1"),
        metadata=table_metadata,
        metadata_location="s3://../..",
        io=load_file_io(),
        catalog=NoopCatalog("NoopCatalog"),
    )

    # Should use the current schema, instead the one from the snapshot
    projection_schema = t.scan().projection()
    assert projection_schema == Schema(
        NestedField(field_id=1, name="x", field_type=LongType(), required=True),
        NestedField(field_id=2, name="y", field_type=LongType(), required=True),
        NestedField(field_id=3, name="z", field_type=LongType(), required=True),
        identifier_field_ids=[1, 2],
    )
    assert projection_schema.schema_id == 1

    # When we explicitly filter on the commit, we want to have the schema that's linked to the snapshot
    projection_schema = t.scan(snapshot_id=123).projection()
    assert projection_schema == Schema(
        NestedField(field_id=1, name="x", field_type=LongType(), required=True),
        identifier_field_ids=[],
    )
    assert projection_schema.schema_id == 0

    with pytest.warns(UserWarning, match="Metadata does not contain schema with id: 10"):
        t.scan(snapshot_id=234).projection()

    # Invalid snapshot
    with pytest.raises(ValueError) as exc_info:
        _ = t.scan(snapshot_id=-1).projection()

    assert "Snapshot not found: -1" in str(exc_info.value)


def test_table_properties(example_table_metadata_v2: dict[str, Any]) -> None:
    # metadata properties are all strings
    for k, v in example_table_metadata_v2["properties"].items():
        assert isinstance(k, str)
        assert isinstance(v, str)
    metadata = TableMetadataV2(**example_table_metadata_v2)
    for k, v in metadata.properties.items():
        assert isinstance(k, str)
        assert isinstance(v, str)

    # property can be set to int, but still serialized as string
    property_with_int = {"property_name": 42}
    new_example_table_metadata_v2: dict[str, Any] = {**example_table_metadata_v2, "properties": property_with_int}
    assert isinstance(new_example_table_metadata_v2["properties"]["property_name"], int)
    new_metadata = TableMetadataV2(**new_example_table_metadata_v2)
    assert isinstance(new_metadata.properties["property_name"], str)


def test_table_properties_raise_for_none_value(example_table_metadata_v2: dict[str, Any]) -> None:
    property_with_none = {"property_name": None}
    example_table_metadata_v2 = {**example_table_metadata_v2, "properties": property_with_none}
    with pytest.raises(ValidationError) as exc_info:
        TableMetadataV2(**example_table_metadata_v2)
    assert "None type is not a supported value in properties: property_name" in str(exc_info.value)


def test_serialize_commit_table_request() -> None:
    request = CommitTableRequest(
        requirements=(AssertTableUUID(uuid="4bfd18a3-74c6-478e-98b1-71c4c32f4163"),),
        identifier=TableIdentifier(namespace=["a"], name="b"),
    )

    deserialized_request = CommitTableRequest.model_validate_json(request.model_dump_json())
    assert request == deserialized_request


def test_update_metadata_log(table_v2: Table) -> None:
    new_snapshot = Snapshot(
        snapshot_id=25,
        parent_snapshot_id=19,
        sequence_number=200,
        timestamp_ms=1602638593590,
        manifest_list="s3:/a/b/c.avro",
        summary=Summary(Operation.APPEND),
        schema_id=3,
    )

    new_metadata = update_table_metadata(
        table_v2.metadata, (AddSnapshotUpdate(snapshot=new_snapshot),), False, table_v2.metadata_location
    )
    assert len(new_metadata.metadata_log) == 2


def test_update_metadata_last_updated_ms_not_before_metadata_log(table_v2: Table) -> None:
    stale_snapshot = Snapshot(
        snapshot_id=25,
        parent_snapshot_id=19,
        sequence_number=200,
        timestamp_ms=table_v2.metadata.last_updated_ms - 61_000,
        manifest_list="s3:/a/b/c.avro",
        summary=Summary(Operation.APPEND),
        schema_id=3,
    )

    new_metadata = update_table_metadata(
        table_v2.metadata, (AddSnapshotUpdate(snapshot=stale_snapshot),), False, table_v2.metadata_location
    )
    assert new_metadata.last_updated_ms > new_metadata.metadata_log[-1].timestamp_ms


def test_update_metadata_log_overflow(table_v2: Table) -> None:
    metadata_log = [
        MetadataLogEntry(
            timestamp_ms=1602638593590 + i,
            metadata_file=f"/path/to/metadata/{i}.json",
        )
        for i in range(10)
    ]
    table_v2.metadata = table_v2.metadata.model_copy(update={"metadata_log": metadata_log, "last_updated_ms": 1602638593600})
    table_v2.metadata_location = "/path/to/metadata/10.json"
    assert len(table_v2.metadata.metadata_log) == 10

    base_metadata = table_v2.metadata
    new_metadata = update_table_metadata(
        base_metadata,
        (SetPropertiesUpdate(updates={"write.metadata.previous-versions-max": "5"}),),
        False,
        table_v2.metadata_location,
    )
    assert len(new_metadata.metadata_log) == 5
    assert new_metadata.metadata_log[-1].metadata_file == "/path/to/metadata/10.json"

    # check invalid value of write.metadata.previous-versions-max
    new_metadata = update_table_metadata(
        base_metadata,
        (SetPropertiesUpdate(updates={"write.metadata.previous-versions-max": "0"}),),
        False,
        table_v2.metadata_location,
    )
    assert len(new_metadata.metadata_log) == 1


def test_remove_partition_spec_update(table_v2: Table) -> None:
    base_metadata = table_v2.metadata
    new_spec = PartitionSpec(PartitionField(source_id=2, field_id=1001, transform=IdentityTransform(), name="y"), spec_id=1)
    metadata_with_new_spec = update_table_metadata(base_metadata, (AddPartitionSpecUpdate(spec=new_spec),))

    assert len(metadata_with_new_spec.partition_specs) == 2

    update = RemovePartitionSpecsUpdate(spec_ids=[1])
    updated_metadata = update_table_metadata(
        metadata_with_new_spec,
        (update,),
    )

    assert len(updated_metadata.partition_specs) == 1


def test_remove_partition_spec_update_spec_does_not_exist(table_v2: Table) -> None:
    update = RemovePartitionSpecsUpdate(
        spec_ids=[123],
    )
    with pytest.raises(ValueError, match="Partition spec with id 123 does not exist"):
        update_table_metadata(table_v2.metadata, (update,))


def test_remove_partition_spec_update_default_spec(table_v2: Table) -> None:
    update = RemovePartitionSpecsUpdate(
        spec_ids=[0],
    )
    with pytest.raises(ValueError, match="Cannot remove default partition spec: 0"):
        update_table_metadata(table_v2.metadata, (update,))


def test_remove_schemas_update(table_v2: Table) -> None:
    base_metadata = table_v2.metadata
    assert len(base_metadata.schemas) == 2

    update = RemoveSchemasUpdate(schema_ids=[0])
    updated_metadata = update_table_metadata(
        base_metadata,
        (update,),
    )

    assert len(updated_metadata.schemas) == 1


def test_remove_schemas_update_schema_does_not_exist(table_v2: Table) -> None:
    update = RemoveSchemasUpdate(
        schema_ids=[123],
    )
    with pytest.raises(ValueError, match="Schema with schema id 123 does not exist"):
        update_table_metadata(table_v2.metadata, (update,))


def test_remove_schemas_update_current_schema(table_v2: Table) -> None:
    update = RemoveSchemasUpdate(
        schema_ids=[1],
    )
    with pytest.raises(ValueError, match="Cannot remove current schema with id 1"):
        update_table_metadata(table_v2.metadata, (update,))


def test_set_statistics_update(table_v2_with_statistics: Table) -> None:
    snapshot_id = table_v2_with_statistics.metadata.current_snapshot_id

    blob_metadata = BlobMetadata(
        type="apache-datasketches-theta-v1",
        snapshot_id=snapshot_id,
        sequence_number=2,
        fields=[1],
        properties={"prop-key": "prop-value"},
    )

    statistics_file = StatisticsFile(
        snapshot_id=snapshot_id,
        statistics_path="s3://bucket/warehouse/stats.puffin",
        file_size_in_bytes=124,
        file_footer_size_in_bytes=27,
        blob_metadata=[blob_metadata],
    )

    update = SetStatisticsUpdate(
        snapshot_id=snapshot_id,
        statistics=statistics_file,
    )

    assert model_roundtrips(update)

    new_metadata = update_table_metadata(
        table_v2_with_statistics.metadata,
        (update,),
    )

    expected = """
    {
      "snapshot-id": 3055729675574597004,
      "statistics-path": "s3://bucket/warehouse/stats.puffin",
      "file-size-in-bytes": 124,
      "file-footer-size-in-bytes": 27,
      "blob-metadata": [
        {
          "type": "apache-datasketches-theta-v1",
          "snapshot-id": 3055729675574597004,
          "sequence-number": 2,
          "fields": [
            1
          ],
          "properties": {
            "prop-key": "prop-value"
          }
        }
      ]
    }"""

    assert len(new_metadata.statistics) == 2

    updated_statistics = [stat for stat in new_metadata.statistics if stat.snapshot_id == snapshot_id]

    assert len(updated_statistics) == 1
    assert json.loads(updated_statistics[0].model_dump_json()) == json.loads(expected)


def test_set_statistics_update_handles_deprecated_snapshot_id(table_v2_with_statistics: Table) -> None:
    snapshot_id = table_v2_with_statistics.metadata.current_snapshot_id

    blob_metadata = BlobMetadata(
        type="apache-datasketches-theta-v1",
        snapshot_id=snapshot_id,
        sequence_number=2,
        fields=[1],
        properties={"prop-key": "prop-value"},
    )

    statistics_file = StatisticsFile(
        snapshot_id=snapshot_id,
        statistics_path="s3://bucket/warehouse/stats.puffin",
        file_size_in_bytes=124,
        file_footer_size_in_bytes=27,
        blob_metadata=[blob_metadata],
    )
    update_with_model = SetStatisticsUpdate(statistics=statistics_file)
    assert model_roundtrips(update_with_model)
    assert update_with_model.snapshot_id == snapshot_id

    update_with_dict = SetStatisticsUpdate.model_validate({"statistics": statistics_file.model_dump()})
    assert model_roundtrips(update_with_dict)
    assert update_with_dict.snapshot_id == snapshot_id

    update_json = """
        {
            "statistics":
                 {
                     "snapshot-id": 3055729675574597004,
                     "statistics-path": "s3://a/b/stats.puffin",
                     "file-size-in-bytes": 413,
                     "file-footer-size-in-bytes": 42,
                     "blob-metadata": [
                         {
                             "type": "apache-datasketches-theta-v1",
                             "snapshot-id": 3055729675574597004,
                             "sequence-number": 1,
                             "fields": [1]
                         }
                     ]
                 }
        }
    """

    update_with_json = SetStatisticsUpdate.model_validate_json(update_json)
    assert model_roundtrips(update_with_json)
    assert update_with_json.snapshot_id == snapshot_id


def test_remove_statistics_update(table_v2_with_statistics: Table) -> None:
    update = RemoveStatisticsUpdate(
        snapshot_id=3055729675574597004,
    )

    remove_metadata = update_table_metadata(
        table_v2_with_statistics.metadata,
        (update,),
    )

    assert len(remove_metadata.statistics) == 1


def test_remove_statistics_update_without_file_is_noop(table_v2_with_statistics: Table) -> None:
    # Removing statistics that do not exist leaves the metadata unchanged, also when repeated
    new_metadata = update_table_metadata(
        table_v2_with_statistics.metadata,
        (
            RemoveStatisticsUpdate(snapshot_id=123456789),
            RemoveStatisticsUpdate(snapshot_id=123456789),
        ),
    )

    assert new_metadata == table_v2_with_statistics.metadata


def test_set_partition_statistics_update(table_v2_with_statistics: Table) -> None:
    snapshot_id = table_v2_with_statistics.metadata.current_snapshot_id

    partition_statistics_file = PartitionStatisticsFile(
        snapshot_id=snapshot_id,
        statistics_path="s3://bucket/warehouse/stats.parquet",
        file_size_in_bytes=124,
    )

    update = SetPartitionStatisticsUpdate(
        partition_statistics=partition_statistics_file,
    )

    # Verify that serialization uses 'partition-statistics' alias
    dumped_with_alias = update.model_dump(by_alias=True)
    assert "partition-statistics" in dumped_with_alias

    new_metadata = update_table_metadata(
        table_v2_with_statistics.metadata,
        (update,),
    )

    expected = """
    {
      "snapshot-id": 3055729675574597004,
      "statistics-path": "s3://bucket/warehouse/stats.parquet",
      "file-size-in-bytes": 124
    }"""

    assert len(new_metadata.partition_statistics) == 1

    updated_statistics = [stat for stat in new_metadata.partition_statistics if stat.snapshot_id == snapshot_id]

    assert len(updated_statistics) == 1
    assert json.loads(updated_statistics[0].model_dump_json()) == json.loads(expected)


def test_remove_partition_statistics_update(table_v2_with_statistics: Table) -> None:
    # Add partition statistics file.
    snapshot_id = table_v2_with_statistics.metadata.current_snapshot_id

    partition_statistics_file = PartitionStatisticsFile(
        snapshot_id=snapshot_id,
        statistics_path="s3://bucket/warehouse/stats.parquet",
        file_size_in_bytes=124,
    )

    update = SetPartitionStatisticsUpdate(
        partition_statistics=partition_statistics_file,
    )

    new_metadata = update_table_metadata(
        table_v2_with_statistics.metadata,
        (update,),
    )
    assert len(new_metadata.partition_statistics) == 1

    # Remove the same partition statistics file.
    remove_update = RemovePartitionStatisticsUpdate(snapshot_id=snapshot_id)

    remove_metadata = update_table_metadata(
        new_metadata,
        (remove_update,),
    )

    assert len(remove_metadata.partition_statistics) == 0


def test_remove_partition_statistics_update_without_file_is_noop(table_v2_with_statistics: Table) -> None:
    # Removing a partition statistics file that does not exist leaves the metadata unchanged, also when repeated
    new_metadata = update_table_metadata(
        table_v2_with_statistics.metadata,
        (
            RemovePartitionStatisticsUpdate(snapshot_id=123456789),
            RemovePartitionStatisticsUpdate(snapshot_id=123456789),
        ),
    )

    assert new_metadata == table_v2_with_statistics.metadata


def test_add_encryption_key_update(table_v3: Table) -> None:
    kek = EncryptedKey(key_id="kek", encrypted_key_metadata=b"wrapped-kek", encrypted_by_id="master", properties={"a": "b"})
    manifest_list_key = EncryptedKey(key_id="manifest-list-key", encrypted_key_metadata=b"wrapped-dek", encrypted_by_id="kek")

    new_metadata = update_table_metadata(
        table_v3.metadata,
        (AddEncryptionKeyUpdate(encryption_key=kek), AddEncryptionKeyUpdate(encryption_key=manifest_list_key)),
    )

    assert new_metadata.encryption_keys == [kek, manifest_list_key]


def test_add_encryption_key_update_with_existing_key_id(table_v3: Table) -> None:
    key = EncryptedKey(key_id="kek", encrypted_key_metadata=b"wrapped-kek")
    base_metadata = update_table_metadata(table_v3.metadata, (AddEncryptionKeyUpdate(encryption_key=key),))

    context = _TableMetadataUpdateContext()
    duplicate = EncryptedKey(key_id="kek", encrypted_key_metadata=b"other")
    new_metadata = _apply_table_update(AddEncryptionKeyUpdate(encryption_key=duplicate), base_metadata, context)

    assert new_metadata.encryption_keys == [key]
    assert not context.has_changes()


def test_remove_encryption_key_update(table_v3: Table) -> None:
    first = EncryptedKey(key_id="first", encrypted_key_metadata=b"first")
    second = EncryptedKey(key_id="second", encrypted_key_metadata=b"second")
    base_metadata = update_table_metadata(
        table_v3.metadata, (AddEncryptionKeyUpdate(encryption_key=first), AddEncryptionKeyUpdate(encryption_key=second))
    )

    new_metadata = update_table_metadata(base_metadata, (RemoveEncryptionKeyUpdate(key_id="first"),))

    assert new_metadata.encryption_keys == [second]


def test_remove_encryption_key_update_with_missing_key_id(table_v3: Table) -> None:
    context = _TableMetadataUpdateContext()
    new_metadata = _apply_table_update(RemoveEncryptionKeyUpdate(key_id="missing"), table_v3.metadata, context)

    assert new_metadata == table_v3.metadata
    assert not context.has_changes()


@pytest.mark.parametrize(
    "update",
    [
        AddEncryptionKeyUpdate(encryption_key=EncryptedKey(key_id="a", encrypted_key_metadata=b"key")),
        RemoveEncryptionKeyUpdate(key_id="a"),
    ],
)
def test_encryption_key_updates_require_v3(table_v2: Table, update: TableUpdate) -> None:
    with pytest.raises(ValueError, match="Encryption keys are not supported in format version 2"):
        update_table_metadata(table_v2.metadata, (update,))


def test_serialize_encryption_key_updates() -> None:
    add = AddEncryptionKeyUpdate(encryption_key=EncryptedKey(key_id="a", encrypted_key_metadata=b"key", encrypted_by_id="b"))
    remove = RemoveEncryptionKeyUpdate(key_id="a")

    assert json.loads(add.model_dump_json()) == {
        "action": "add-encryption-key",
        "encryption-key": {"key-id": "a", "encrypted-key-metadata": "a2V5", "encrypted-by-id": "b", "properties": {}},
    }
    assert json.loads(remove.model_dump_json()) == {"action": "remove-encryption-key", "key-id": "a"}
    assert TypeAdapter(TableUpdate).validate_json(add.model_dump_json()) == add
    assert TypeAdapter(TableUpdate).validate_json(remove.model_dump_json()) == remove


def test_encryption_manager_of_unencrypted_table(table_v3: Table) -> None:
    assert table_v3.encryption_manager is None


def test_encryption_manager_requires_kms_client(example_table_metadata_v3_encrypted: dict[str, Any]) -> None:
    table_metadata = TableMetadataUtil.parse_obj(example_table_metadata_v3_encrypted)
    table = Table(("database", "table"), table_metadata, "s3://bucket/metadata.json", load_file_io(), NoopCatalog("noop"))

    with pytest.raises(ValueError, match="no key management client was provided"):
        table.scan()


def test_encryption_manager_follows_current_metadata(table_v3_encrypted: Table) -> None:
    assert table_v3_encrypted.encryption_manager is not None

    # Catalogs must not let encryption.key-id be removed, but removing it shows the manager follows the current metadata
    table_v3_encrypted.metadata = table_v3_encrypted.metadata.model_copy(update={"properties": {}})

    assert table_v3_encrypted.encryption_manager is None


def test_encryption_manager_is_reused_until_metadata_changes(table_v3_encrypted: Table, monkeypatch: pytest.MonkeyPatch) -> None:
    kms = table_v3_encrypted._kms_client
    assert kms is not None
    unwrap_key = kms.unwrap_key
    calls = []

    def _spy(wrapped_key: bytes, wrapping_key_id: str) -> bytes:
        calls.append(wrapping_key_id)
        return unwrap_key(wrapped_key, wrapping_key_id)

    monkeypatch.setattr(kms, "unwrap_key", _spy)

    for _ in range(3):
        list(table_v3_encrypted.scan().plan_files())
    table_v3_encrypted.inspect.manifests()
    table_v3_encrypted.inspect.all_manifests()
    assert len(calls) == 1

    table_v3_encrypted.metadata = table_v3_encrypted.metadata.model_copy()
    list(table_v3_encrypted.scan().plan_files())
    assert len(calls) == 2


def test_scan_encrypted_table(table_v3_encrypted: Table) -> None:
    """The manifest list was encrypted by iceberg-rust, and lists no manifests."""
    assert list(table_v3_encrypted.scan().plan_files()) == []
    assert list(table_v3_encrypted.incremental_append_scan().plan_files()) == []
    assert table_v3_encrypted.scan().to_arrow().num_rows == 0


def test_inspect_encrypted_table(table_v3_encrypted: Table) -> None:
    assert table_v3_encrypted.inspect.manifests().num_rows == 0
    assert table_v3_encrypted.inspect.all_manifests().num_rows == 0
    assert table_v3_encrypted.inspect.entries().num_rows == 0
    assert table_v3_encrypted.inspect.partitions().num_rows == 0


def test_add_snapshot_update_fails_without_first_row_id(table_v3: Table) -> None:
    new_snapshot = Snapshot(
        snapshot_id=25,
        parent_snapshot_id=19,
        sequence_number=200,
        timestamp_ms=1602638593590,
        manifest_list="s3:/a/b/c.avro",
        summary=Summary(Operation.APPEND),
        schema_id=3,
    )

    with pytest.raises(
        ValueError,
        match="Cannot add snapshot without first row id",
    ):
        update_table_metadata(table_v3.metadata, (AddSnapshotUpdate(snapshot=new_snapshot),))


def test_add_snapshot_update_fails_with_smaller_first_row_id(table_v3: Table) -> None:
    new_snapshot = Snapshot(
        snapshot_id=25,
        parent_snapshot_id=19,
        sequence_number=200,
        timestamp_ms=1602638593590,
        manifest_list="s3:/a/b/c.avro",
        summary=Summary(Operation.APPEND),
        schema_id=3,
        first_row_id=0,
    )

    with pytest.raises(
        CommitFailedException,
        match="Cannot add a snapshot with first row id smaller than the table's next-row-id",
    ):
        update_table_metadata(table_v3.metadata, (AddSnapshotUpdate(snapshot=new_snapshot),))


@pytest.mark.parametrize("table", [lf("table_v2"), lf("table_v3")])
def test_add_snapshot_update_fails_with_stale_sequence_number(table: Table) -> None:
    last_sequence_number = table.metadata.last_sequence_number
    new_snapshot = Snapshot(
        snapshot_id=25,
        parent_snapshot_id=3055729675574597004,
        sequence_number=last_sequence_number,
        timestamp_ms=1602638593590,
        manifest_list="s3:/a/b/c.avro",
        summary=Summary(Operation.APPEND),
        schema_id=1,
        first_row_id=2,
    )

    with pytest.raises(
        CommitFailedException,
        match=(
            f"Cannot add snapshot with sequence number {last_sequence_number} "
            f"older than last sequence number {last_sequence_number}"
        ),
    ):
        update_table_metadata(table.metadata, (AddSnapshotUpdate(snapshot=new_snapshot),))


def test_add_snapshot_update_updates_next_row_id(table_v3: Table) -> None:
    new_snapshot = Snapshot(
        snapshot_id=25,
        parent_snapshot_id=19,
        sequence_number=200,
        timestamp_ms=1602638593590,
        manifest_list="s3:/a/b/c.avro",
        summary=Summary(Operation.APPEND),
        schema_id=3,
        first_row_id=2,
        added_rows=10,
    )

    new_metadata = update_table_metadata(table_v3.metadata, (AddSnapshotUpdate(snapshot=new_snapshot),))
    assert new_metadata.next_row_id == 11


def test_add_snapshot_update_fails_without_added_rows(table_v3: Table) -> None:
    new_snapshot = Snapshot(
        snapshot_id=25,
        parent_snapshot_id=19,
        sequence_number=200,
        timestamp_ms=1602638593590,
        manifest_list="s3:/a/b/c.avro",
        summary=Summary(Operation.APPEND),
        schema_id=3,
        first_row_id=2,
    )

    with pytest.raises(
        ValueError,
        match="Cannot add snapshot without added rows",
    ):
        update_table_metadata(table_v3.metadata, (AddSnapshotUpdate(snapshot=new_snapshot),))


def test_add_snapshot_update_keeps_next_row_id_unset_below_v3(table_v2: Table) -> None:
    new_snapshot = Snapshot(
        snapshot_id=25,
        parent_snapshot_id=3055729675574597004,
        sequence_number=200,
        timestamp_ms=1602638593590,
        manifest_list="s3:/a/b/c.avro",
        summary=Summary(Operation.APPEND),
        schema_id=3,
    )

    new_metadata = update_table_metadata(table_v2.metadata, (AddSnapshotUpdate(snapshot=new_snapshot),))
    assert "next-row-id" not in json.loads(new_metadata.model_dump_json())


@pytest.mark.parametrize("table", [lf("table_v1"), lf("table_v2")])
def test_add_snapshot_update_rejects_v3_fields_before_v3(table: Table) -> None:
    cases: list[tuple[int | None, int | None, str | None, list[str]]] = [
        (0, None, None, ["first-row-id"]),
        (None, 0, None, ["added-rows"]),
        (None, None, "key-1", ["key-id"]),
        (2, 10, "key-1", ["added-rows", "first-row-id", "key-id"]),
    ]

    for first_row_id, added_rows, key_id, expected_fields in cases:
        new_snapshot = Snapshot(
            snapshot_id=25,
            parent_snapshot_id=table.metadata.current_snapshot_id,
            sequence_number=table.metadata.next_sequence_number(),
            timestamp_ms=1602638593590,
            manifest_list="s3:/a/b/c.avro",
            summary=Summary(Operation.APPEND),
            schema_id=table.metadata.current_schema_id,
            first_row_id=first_row_id,
            added_rows=added_rows,
            key_id=key_id,
        )

        with pytest.raises(
            ValueError,
            match=re.escape(f"Invalid snapshot fields for v{table.format_version}: {expected_fields}"),
        ):
            update_table_metadata(table.metadata, (AddSnapshotUpdate(snapshot=new_snapshot),))


def test_add_snapshot_update_allows_v3_fields_on_v3(table_v3: Table) -> None:
    new_snapshot = Snapshot(
        snapshot_id=25,
        parent_snapshot_id=19,
        sequence_number=200,
        timestamp_ms=1602638593590,
        manifest_list="s3:/a/b/c.avro",
        summary=Summary(Operation.APPEND),
        schema_id=3,
        first_row_id=2,
        added_rows=10,
        key_id="key-1",
    )

    new_metadata = update_table_metadata(table_v3.metadata, (AddSnapshotUpdate(snapshot=new_snapshot),))
    assert new_metadata.snapshots[-1].key_id == "key-1"
    assert new_metadata.snapshots[-1].first_row_id == 2
    assert new_metadata.snapshots[-1].added_rows == 10
    assert new_metadata.next_row_id == 11


def test_remove_snapshot_with_v3_fields_before_v3(table_v2: Table) -> None:
    invalid_snapshot = Snapshot(
        snapshot_id=999,
        parent_snapshot_id=table_v2.metadata.current_snapshot_id,
        sequence_number=table_v2.metadata.next_sequence_number(),
        timestamp_ms=1602638593590,
        manifest_list="s3:/a/b/c.avro",
        summary=Summary(Operation.APPEND),
        schema_id=table_v2.metadata.current_schema_id,
        first_row_id=2,
        added_rows=10,
        key_id="key-1",
    )
    base_metadata = table_v2.metadata.model_copy(update={"snapshots": [*table_v2.metadata.snapshots, invalid_snapshot]})

    new_metadata = update_table_metadata(base_metadata, (RemoveSnapshotsUpdate(snapshot_ids=[999]),))
    assert new_metadata.snapshot_by_id(999) is None


def model_roundtrips(model: BaseModel) -> bool:
    """Helper assertion that tests if a pydantic model roundtrips
    successfully.
    """
    __tracebackhide__ = True
    model_data = model.model_dump()
    if model != type(model).model_validate(model_data):
        pytest.fail(f"model {type(model)} did not roundtrip successfully")
    return True


def test_check_uuid_raises_when_mismatch(table_v2: Table, example_table_metadata_v2: dict[str, Any]) -> None:
    different_uuid = "550e8400-e29b-41d4-a716-446655440000"
    metadata_with_different_uuid: dict[str, Any] = {**example_table_metadata_v2, "table-uuid": different_uuid}
    new_metadata = TableMetadataV2(**metadata_with_different_uuid)

    with pytest.raises(ValueError) as exc_info:
        Table._check_uuid(table_v2.metadata, new_metadata)

    assert "Table UUID does not match" in str(exc_info.value)
    assert different_uuid in str(exc_info.value)


def test_check_uuid_passes_when_match(table_v2: Table, example_table_metadata_v2: dict[str, Any]) -> None:
    new_metadata = TableMetadataV2(**example_table_metadata_v2)
    # Should not raise with same uuid
    Table._check_uuid(table_v2.metadata, new_metadata)


def test_build_large_partition_predicate(table_v2: Table) -> None:
    with table_v2.transaction() as tx:
        schema = table_v2.schema()
        spec = table_v2.spec()
        expr = tx._build_partition_predicate(
            partition_records={Record(i) for i in range(5000)},
            partition_fields=[(schema.find_field(field.source_id).name) for field in spec.fields],
        )

    bind(table_v2.metadata.schema(), expr, case_sensitive=True)


def test_build_partition_predicate_with_nan_and_null(table_v2: Table) -> None:
    with table_v2.transaction() as tx:
        expr = tx._build_partition_predicate(
            partition_records={Record(float("nan"), None, 1.0)},
            partition_fields=["a", "b", "c"],
        )

    assert expr == And(IsNaN("a"), IsNull("b"), EqualTo("c", 1.0))


def test_write_null_partition_value_of_required_field_in_null_struct(catalog: Catalog) -> None:
    """A required field inside a NULL optional struct is NULL, and so is its partition value."""
    import pyarrow as pa

    catalog.create_namespace("default")
    address = StructType(NestedField(3, "zip", LongType(), required=True))
    schema = Schema(NestedField(1, "id", LongType(), required=True), NestedField(2, "address", address, required=False))
    rows = pa.Table.from_pylist([{"id": 1, "address": {"zip": 94107}}, {"id": 2, "address": None}], schema=schema.as_arrow())
    for field in [
        PartitionField(source_id=3, field_id=1000, transform=IdentityTransform(), name="zip"),
        PartitionField(source_id=3, field_id=1000, transform=BucketTransform(4), name="zip_bucket"),
    ]:
        table = catalog.create_table(f"default.{field.name}", schema=schema, partition_spec=PartitionSpec(field))

        table.append(rows)
        assert table.scan().to_arrow().sort_by("id").to_pylist() == rows.to_pylist(), field.name
        # The overwrite also rewrites the manifest entry that holds the NULL partition value
        table.overwrite(rows)
        assert table.scan().to_arrow().sort_by("id").to_pylist() == rows.to_pylist(), field.name


def test_append_after_removing_v1_partition_field_on_required_column(catalog: Catalog) -> None:
    """A v1 table keeps a removed partition field as a void transform, which always produces NULL."""
    import pyarrow as pa

    catalog.create_namespace("default")
    schema = Schema(NestedField(1, "id", LongType(), required=True), NestedField(2, "category", StringType(), required=True))
    spec = PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="category"))
    table = catalog.create_table("default.v1_void", schema=schema, partition_spec=spec, properties={"format-version": "1"})
    table.append(pa.Table.from_pylist([{"id": 1, "category": "a"}], schema=schema.as_arrow()))
    with table.update_spec() as update:
        update.remove_field("category")
    assert isinstance(table.spec().fields[0].transform, VoidTransform)

    table.append(pa.Table.from_pylist([{"id": 2, "category": "b"}], schema=schema.as_arrow()))
    assert table.scan().to_arrow().sort_by("id").to_pylist() == [{"id": 1, "category": "a"}, {"id": 2, "category": "b"}]


def test_overwrite_delete_data_file_on_bucket_partition(catalog: Catalog) -> None:
    """Delete a data file without projecting its already-transformed partition value again."""
    import pyarrow as pa

    from pyiceberg.io.pyarrow import schema_to_pyarrow

    catalog.create_namespace("default")
    schema = Schema(
        NestedField(1, "tenant_id", StringType(), required=False),
        NestedField(2, "value", IntegerType(), required=False),
    )
    spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=BucketTransform(8), name="tenant_id_bucket"))
    table = catalog.create_table("default.bucket_file_delete", schema=schema, partition_spec=spec)

    table.append(pa.Table.from_pylist([{"tenant_id": "tenant-a", "value": 1}], schema=schema_to_pyarrow(schema)))
    data_file = next(iter(table.scan().plan_files())).file

    with table.transaction() as transaction, transaction.update_snapshot().overwrite() as overwrite:
        overwrite.delete_data_file(data_file)

    assert table.scan().to_arrow().num_rows == 0


def test_delete_without_pyarrow(catalog: Catalog, monkeypatch: pytest.MonkeyPatch) -> None:
    import pyarrow as pa

    from pyiceberg.io.pyarrow import schema_to_pyarrow

    catalog.create_namespace("default")
    schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "category", StringType(), required=False),
    )
    spec = PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="category"))
    table = catalog.create_table("default.delete_without_pyarrow", schema=schema, partition_spec=spec)
    table.append(pa.table({"id": [1, 2, 3, 4], "category": ["a", "a", "b", "b"]}, schema=schema_to_pyarrow(schema)))

    monkeypatch.setitem(sys.modules, "pyiceberg.io.pyarrow", None)

    # The file of category a only holds matching rows, so it is dropped without reading it
    table.delete(EqualTo("category", "a"))

    # The file of category b also holds a row to keep, so it has to be rewritten
    with pytest.raises(ModuleNotFoundError):
        table.delete(EqualTo("id", 3))

    assert len(table.snapshots()) == 2
    assert [(task.file.partition, task.file.record_count) for task in table.scan().plan_files()] == [(Record("b"), 2)]


def test_delete_files_removes_data_files(catalog: Catalog) -> None:
    import pyarrow as pa

    from pyiceberg.io.pyarrow import schema_to_pyarrow

    catalog.create_namespace("default")
    schema = Schema(NestedField(1, "x", IntegerType(), required=False))
    table = catalog.create_table("default.delete_files", schema=schema)
    table.append(pa.table({"x": [1, 2]}, schema=schema_to_pyarrow(schema)))
    table.append(pa.table({"x": [3]}, schema=schema_to_pyarrow(schema)))
    table = catalog.load_table("default.delete_files")

    files = table.inspect.files().to_pylist()
    assert len(files) == 2
    file_to_delete = next(data_file["file_path"] for data_file in files if data_file["record_count"] == 1)

    table.delete_files([file_to_delete], snapshot_properties={"source": "test"})

    table = catalog.load_table("default.delete_files")
    assert table.scan().to_arrow().to_pylist() == [{"x": 1}, {"x": 2}]
    snapshot = table.current_snapshot()
    assert snapshot is not None
    assert snapshot.summary is not None
    assert snapshot.summary.additional_properties["source"] == "test"
    assert snapshot.summary.operation == Operation.DELETE


def test_delete_files_rejects_missing_and_duplicate_paths(catalog: Catalog) -> None:
    import pyarrow as pa

    from pyiceberg.io.pyarrow import schema_to_pyarrow

    catalog.create_namespace("default")
    schema = Schema(NestedField(1, "x", IntegerType(), required=False))
    table = catalog.create_table("default.delete_files_errors", schema=schema)
    table.append(pa.table({"x": [1]}, schema=schema_to_pyarrow(schema)))
    file_path = next(data_file["file_path"] for data_file in table.inspect.files().to_pylist())

    with pytest.raises(ValueError, match="File paths must be unique"):
        table.delete_files([file_path, file_path])

    with pytest.raises(ValidationException, match="Missing required files to delete"):
        table.delete_files(["file:///missing.parquet"])

    with pytest.raises(ValueError, match="Branch does not exist: missing"):
        table.delete_files([file_path], branch="missing")


def test_partial_delete_keeps_earlier_deletes_outside_the_filter(catalog: Catalog) -> None:
    """Rewriting a file applies all of its delete files, not only those whose bounds can match the delete filter."""
    import pyarrow as pa

    catalog.create_namespace("default")
    schema = Schema(NestedField(1, "k", LongType(), required=False), NestedField(2, "v", StringType(), required=False))
    table = catalog.create_table("default.partial_delete", schema=schema, properties={"format-version": "2"})
    table.append(pa.table({"k": [1, 2, 3], "v": ["a", "b", "c"]}))
    data_file = next(iter(table.scan().plan_files())).file

    # The delete file stores the deleted row (2, 'b'), so a scan for k = 1 skips it.
    commit_partition_position_delete(table, Record(), data_file.file_path, pos=1, row={"k": 2, "v": "b"})
    assert [task.delete_files for task in table.scan(row_filter="k = 1").plan_files()] == [set()]

    table.delete("k = 1")

    assert table.scan().to_arrow()["k"].to_pylist() == [3]


def test_delete_drops_files_whose_partition_decides_the_filter(catalog: Catalog) -> None:
    """Drop a file from metadata when its partition decides what its column bounds cannot prove."""
    import pyarrow as pa

    catalog.create_namespace("default")
    schema = Schema(
        NestedField(1, "tenant_id", StringType(), required=False), NestedField(2, "kind", StringType(), required=False)
    )
    spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="tenant_id"))
    table = catalog.create_table("default.delete_partition_residual", schema=schema, partition_spec=spec)

    # The default truncate(16) metrics keep the same prefix of each tenant as the bounds, so they prove no equality.
    tenant_a, tenant_b, tenant_c = (f"00000000-0000-4000-8000-00000000000{tenant}" for tenant in "abc")
    rows = [(tenant_a, "x"), (tenant_b, "x"), (tenant_c, "x"), (tenant_c, "y"), (None, "x")]
    table.append(pa.Table.from_pylist([{"tenant_id": tenant, "kind": kind} for tenant, kind in rows], schema=schema.as_arrow()))

    def delete(delete_filter: BooleanExpression) -> tuple[Operation, list[tuple[str | None, str]]]:
        table.delete(delete_filter)
        snapshot = table.current_snapshot()
        assert snapshot is not None and snapshot.summary is not None
        remaining = table.scan().to_arrow().sort_by([("tenant_id", "ascending"), ("kind", "ascending")]).to_pylist()
        return snapshot.summary.operation, [(row["tenant_id"], row["kind"]) for row in remaining]

    # The partition decides the whole filter
    assert delete(EqualTo("tenant_id", tenant_a)) == (Operation.DELETE, rows[1:])
    # The partition decides its part of the filter, and the bounds of kind prove the rest
    assert delete(And(EqualTo("tenant_id", tenant_b), EqualTo("kind", "x"))) == (Operation.DELETE, rows[2:])
    # The bounds of kind cannot prove the rest, so the file is rewritten
    assert delete(And(EqualTo("tenant_id", tenant_c), EqualTo("kind", "x"))) == (Operation.OVERWRITE, rows[3:])


def test_delete_uses_the_residual_of_a_truncate_partition(catalog: Catalog) -> None:
    """Drop a file whose truncate partition proves the filter, and rewrite a file whose partition cannot prove it."""
    import pyarrow as pa

    catalog.create_namespace("default")
    schema = Schema(NestedField(1, "tenant_id", StringType(), required=False))
    spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=TruncateTransform(24), name="tenant_id_trunc"))
    table = catalog.create_table("default.delete_truncate_residual", schema=schema, partition_spec=spec)

    # Two tenants share the first partition and its file, the third is alone in the second
    prefix_a, prefix_b = "00000000-0000-4000-8000-", "11111111-1111-4111-8111-"
    tenants = [f"{prefix_a}00000000000a", f"{prefix_a}00000000000b", f"{prefix_b}00000000000a"]
    table.append(pa.Table.from_pylist([{"tenant_id": tenant} for tenant in tenants], schema=schema.as_arrow()))

    def delete(delete_filter: BooleanExpression) -> tuple[Operation, list[str]]:
        table.delete(delete_filter)
        snapshot = table.current_snapshot()
        assert snapshot is not None and snapshot.summary is not None
        return snapshot.summary.operation, sorted(table.scan().to_arrow()["tenant_id"].to_pylist())

    # The partition proves a prefix as long as its width, which column bounds never prove
    assert delete(StartsWith("tenant_id", prefix_b)) == (Operation.DELETE, tenants[:2])
    # The partition cannot prove an equality and neither can the truncated bounds, so the file is rewritten
    assert delete(EqualTo("tenant_id", tenants[0])) == (Operation.OVERWRITE, tenants[1:2])


def _table_with_pre_epoch_row_one_day_high(catalog: Catalog, identifier: str) -> Table:
    """Write 1969-11-30 23:59:59.5 to the 1969-12-01 partition, the layout of apache/iceberg-rust#3315."""
    from datetime import datetime

    import pyarrow as pa

    from pyiceberg.io.pyarrow import write_file
    from pyiceberg.partitioning import PartitionFieldValue, PartitionKey
    from pyiceberg.table import WriteTask

    schema = Schema(NestedField(1, "id", LongType(), required=False), NestedField(2, "ts", TimestampType(), required=False))
    spec = PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=DayTransform(), name="ts_day"))
    table = catalog.create_table(identifier, schema=schema, partition_spec=spec)

    rows = [{"id": 1, "ts": datetime(1969, 11, 30, 23, 59, 59, 500000)}, {"id": 2, "ts": datetime(1969, 12, 1, 8)}]
    task = WriteTask(
        write_uuid=uuid.uuid4(),
        task_id=0,
        schema=schema,
        record_batches=pa.Table.from_pylist(rows, schema=schema.as_arrow()).to_batches(),
        # Day -31 is 1969-12-01
        partition_key=PartitionKey(field_values=[PartitionFieldValue(spec.fields[0], -31)], partition_spec=spec, schema=schema),
    )
    with table.transaction() as tx, tx.update_snapshot().fast_append() as fast_append:
        for data_file in write_file(table.io, table.metadata, iter([task])):
            fast_append.append_data_file(data_file)
    return table


def test_scan_reads_pre_epoch_row_written_one_day_high(catalog: Catalog) -> None:
    """Scan and count a row before 1970 that is in the partition of the next day, as Java does."""
    catalog.create_namespace("default")
    table = _table_with_pre_epoch_row_one_day_high(catalog, "default.scan_pre_epoch_day")

    for row_filter in [
        "ts < '1969-12-01T00:00:00'",
        "ts = '1969-11-30T23:59:59.5'",
        "ts IN ('1969-11-30T23:59:59.5', '1970-01-02T00:00:00')",
    ]:
        assert table.scan(row_filter=row_filter).to_arrow()["id"].to_pylist() == [1]
    # count() must read the file: its partition does not prove the filter for row 1
    assert table.scan(row_filter="ts >= '1969-12-01T00:00:00'").count() == 1


def test_delete_keeps_pre_epoch_row_written_one_day_high(catalog: Catalog) -> None:
    """Rewrite instead of drop a file whose partition is one day high for a row before 1970, as Java does."""
    catalog.create_namespace("default")
    # Row 1 matches none of the filters, and is in the partition of 1969-12-01
    for name, delete_filter in [
        ("gt_eq", "ts >= '1969-12-01T00:00:00'"),
        ("not_eq", "ts != '1969-11-30T23:59:59.5'"),
        ("not_in", "ts NOT IN ('1969-11-30T23:59:59.5', '1970-01-02T00:00:00')"),
        ("not_lt", "NOT (ts < '1969-12-01T00:00:00')"),
    ]:
        table = _table_with_pre_epoch_row_one_day_high(catalog, f"default.delete_pre_epoch_day_{name}")
        table.delete(delete_filter)
        snapshot = table.current_snapshot()
        assert snapshot is not None and snapshot.summary is not None
        assert (snapshot.summary.operation, table.scan().to_arrow()["id"].to_pylist()) == (Operation.OVERWRITE, [1])


def test_static_table_forwards_location_to_table_file_io(metadata_location: str, monkeypatch: pytest.MonkeyPatch) -> None:
    seen_locations: list[str | None] = []
    real_load_file_io = load_file_io

    def _spy(*args: Any, **kwargs: Any) -> FileIO:
        if "location" in kwargs:
            seen_locations.append(kwargs["location"])
        elif len(args) >= 2:
            seen_locations.append(args[1])
        else:
            seen_locations.append(None)
        return real_load_file_io(*args, **kwargs)

    monkeypatch.setattr("pyiceberg.table.load_file_io", _spy)

    StaticTable.from_metadata(metadata_location)

    assert seen_locations, "expected at least one load_file_io call"
    assert all(loc is not None for loc in seen_locations), f"load_file_io called without a location: {seen_locations}"


def test_table_to_polars_forwards_kwargs(table_v2: Table, monkeypatch: pytest.MonkeyPatch) -> None:
    import polars as pl

    recorded_calls: list[tuple[Any, dict[str, Any]]] = []

    def mock_scan_iceberg(source: Any, **kwargs: Any) -> Any:
        recorded_calls.append((source, kwargs))
        return "mock_lazy_frame"

    monkeypatch.setattr(pl, "scan_iceberg", mock_scan_iceberg)

    # Test without kwargs
    res1 = table_v2.to_polars()
    assert res1 == "mock_lazy_frame"
    assert recorded_calls[0] == (table_v2, {})

    # Test with kwargs
    storage_options = {"s3": {"endpoint": "https://s3.custom.endpoint"}}
    res2 = table_v2.to_polars(storage_options=storage_options, snapshot_id=12345, reader_override="native")
    assert res2 == "mock_lazy_frame"
    assert recorded_calls[1] == (
        table_v2,
        {"storage_options": storage_options, "snapshot_id": 12345, "reader_override": "native"},
    )


@pytest.mark.parametrize("upgrade_to_v2", [False, True])
def test_dynamic_partition_overwrite_with_void_partition_field(catalog: Catalog, upgrade_to_v2: bool) -> None:
    import pyarrow as pa

    catalog.create_namespace("default")
    schema = Schema(
        NestedField(1, "category", StringType(), required=False),
        NestedField(2, "region", StringType(), required=False),
        NestedField(3, "value", LongType(), required=False),
    )
    spec = PartitionSpec(
        PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="category"),
        PartitionField(source_id=2, field_id=1001, transform=IdentityTransform(), name="region"),
    )
    table = catalog.create_table(
        f"default.dynamic_overwrite_void_{upgrade_to_v2}",
        schema=schema,
        partition_spec=spec,
        properties={"format-version": "1"},
    )
    table.append(
        pa.table(
            {"category": ["A", "A", "B"], "region": ["us", "eu", "eu"], "value": [1, 2, 3]},
            schema=schema.as_arrow(),
        )
    )

    with table.update_spec() as update:
        update.remove_field("region")
    if upgrade_to_v2:
        with table.transaction() as tx:
            tx.upgrade_table_version(2)

    table.dynamic_partition_overwrite(pa.table({"category": ["A"], "region": ["us"], "value": [100]}, schema=schema.as_arrow()))

    rows = sorted(zip(*table.scan().to_arrow().to_pydict().values(), strict=True))
    assert rows == [("A", "us", 100), ("B", "eu", 3)]


def test_dynamic_partition_overwrite_with_leading_void_partition_field(catalog: Catalog) -> None:
    import pyarrow as pa

    catalog.create_namespace("default")
    schema = Schema(
        NestedField(1, "category", StringType(), required=False),
        NestedField(2, "region", StringType(), required=False),
        NestedField(3, "value", LongType(), required=False),
    )
    spec = PartitionSpec(
        PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="category"),
        PartitionField(source_id=2, field_id=1001, transform=IdentityTransform(), name="region"),
    )
    table = catalog.create_table(
        "default.dynamic_overwrite_leading_void",
        schema=schema,
        partition_spec=spec,
        properties={"format-version": "1"},
    )
    table.append(
        pa.table(
            {"category": ["A", "B"], "region": ["us", "eu"], "value": [1, 2]},
            schema=schema.as_arrow(),
        )
    )

    with table.update_spec() as update:
        update.remove_field("category")

    table.dynamic_partition_overwrite(pa.table({"category": ["C"], "region": ["eu"], "value": [200]}, schema=schema.as_arrow()))

    rows = sorted(zip(*table.scan().to_arrow().to_pydict().values(), strict=True))
    assert rows == [("A", "us", 1), ("C", "eu", 200)]


def test_dynamic_partition_overwrite_all_void_partition_fields_raises(catalog: Catalog) -> None:
    import pyarrow as pa

    catalog.create_namespace("default")
    schema = Schema(
        NestedField(1, "category", StringType(), required=False),
        NestedField(2, "value", LongType(), required=False),
    )
    spec = PartitionSpec(
        PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="category"),
    )
    table = catalog.create_table(
        "default.dynamic_overwrite_all_void",
        schema=schema,
        partition_spec=spec,
        properties={"format-version": "1"},
    )
    with table.update_spec() as update:
        update.remove_field("category")

    with pytest.raises(ValueError, match="Cannot apply dynamic overwrite on an unpartitioned table"):
        table.dynamic_partition_overwrite(pa.table({"category": ["A"], "value": [1]}, schema=schema.as_arrow()))


def test_dynamic_partition_overwrite_after_update_spec_in_transaction(catalog: Catalog) -> None:
    """Partition the new files with the spec staged in the transaction, not the committed one."""
    import pyarrow as pa

    catalog.create_namespace("default")
    schema = Schema(
        NestedField(1, "a", LongType(), required=False),
        NestedField(2, "b", LongType(), required=False),
    )
    spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="a"))
    table = catalog.create_table("default.overwrite_staged_spec", schema=schema, partition_spec=spec)

    def to_arrow(*rows: tuple[int, int]) -> pa.Table:
        return pa.Table.from_pylist([{"a": a, "b": b} for a, b in rows], schema=schema.as_arrow())

    table.append(to_arrow((1, 9), (2, 1), (3, 2)))

    with table.transaction() as tx:
        with tx.update_spec() as update:
            update.remove_field("a")
            update.add_identity("b")
        tx.dynamic_partition_overwrite(to_arrow((1, 2)))

    # Only partition b = 2 is replaced, so (3, 2) becomes (1, 2) and the other rows survive
    assert sorted((row["a"], row["b"]) for row in table.scan().to_arrow().to_pylist()) == [(1, 2), (1, 9), (2, 1)]
    assert [(row["a"], row["b"]) for row in table.scan(row_filter="b == 2").to_arrow().to_pylist()] == [(1, 2)]


def test_dynamic_partition_overwrite_after_add_column_in_transaction(catalog: Catalog) -> None:
    """Partition the new files by a column added earlier in the same transaction."""
    import pyarrow as pa

    catalog.create_namespace("default")
    schema = Schema(
        NestedField(1, "a", LongType(), required=False),
        NestedField(2, "b", LongType(), required=False),
    )
    spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="a"))
    table = catalog.create_table("default.overwrite_staged_column", schema=schema, partition_spec=spec)
    table.append(pa.Table.from_pylist([{"a": 1, "b": 9}, {"a": 2, "b": 1}], schema=schema.as_arrow()))

    with table.transaction() as tx:
        with tx.update_schema() as update:
            update.add_column("w", LongType())
        with tx.update_spec() as update:
            update.add_identity("w")
        tx.dynamic_partition_overwrite(
            pa.Table.from_pylist([{"a": 1, "b": 2, "w": 7}], schema=tx.table_metadata.schema().as_arrow())
        )

    result = sorted((row["a"], row["b"], row["w"]) for row in table.scan().to_arrow().to_pylist())
    assert result == [(1, 2, 7), (1, 9, None), (2, 1, None)]
    assert [row["a"] for row in table.scan(row_filter="w == 7").to_arrow().to_pylist()] == [1]


def test_dynamic_partition_overwrite_after_remove_field_with_void_field_in_transaction(catalog: Catalog) -> None:
    """Ensure staged spec removal alongside an existing void field uses the transaction's spec."""
    import pyarrow as pa

    catalog.create_namespace("default")
    schema = Schema(
        NestedField(1, "p", StringType(), required=False),
        NestedField(2, "q", StringType(), required=False),
        NestedField(3, "r", StringType(), required=False),
        NestedField(4, "id", LongType(), required=False),
    )
    spec = PartitionSpec(
        PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="p"),
        PartitionField(source_id=2, field_id=1001, transform=IdentityTransform(), name="q"),
        PartitionField(source_id=3, field_id=1002, transform=IdentityTransform(), name="r"),
    )
    table = catalog.create_table(
        "default.overwrite_staged_remove_with_void",
        schema=schema,
        partition_spec=spec,
        properties={"format-version": "1"},
    )
    table.append(
        pa.table(
            {"p": ["A", "B", "C"], "q": ["X", "Y", "Z"], "r": ["U", None, "V"], "id": [1, 2, 3]},
            schema=schema.as_arrow(),
        )
    )

    with table.update_spec() as update:
        update.remove_field("q")
    with table.transaction() as tx:
        tx.upgrade_table_version(2)

    with table.transaction() as tx:
        tx.update_spec().remove_field("p").commit()
        tx.dynamic_partition_overwrite(
            pa.table(
                {"p": ["N"], "q": ["Q"], "r": ["U"], "id": [100]},
                schema=schema.as_arrow(),
            )
        )

    ids = sorted(row["id"] for row in table.scan().to_arrow().to_pylist())
    assert ids == [2, 3, 100]


def test_manifest_compression_codec(catalog: Catalog) -> None:
    import fastavro
    import pyarrow as pa

    catalog.create_namespace("default")
    schema = Schema(NestedField(1, "x", LongType(), required=False))
    df = pa.table({"x": pa.array([1], pa.int64())})

    for i, (properties, expected_codec) in enumerate(
        [
            ({}, "deflate"),
            ({TableProperties.MANIFEST_COMPRESSION: "zstd"}, "zstandard"),
            ({TableProperties.MANIFEST_COMPRESSION: "zstd", TableProperties.WRITE_AVRO_COMPRESSION: "null"}, "zstandard"),
            ({TableProperties.WRITE_AVRO_COMPRESSION: "null"}, "null"),
            # Like Java, Iceberg codec names are matched case-insensitively and include uncompressed
            ({TableProperties.MANIFEST_COMPRESSION: "uncompressed"}, "null"),
            ({TableProperties.MANIFEST_COMPRESSION: "ZSTD"}, "zstandard"),
            ({TableProperties.WRITE_AVRO_COMPRESSION: "UNCOMPRESSED"}, "null"),
        ]
    ):
        table = catalog.create_table(f"default.manifest_compression_{i}", schema=schema, properties=properties)
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            table.append(df)
        deprecated = TableProperties.MANIFEST_COMPRESSION not in properties and bool(properties)
        assert any(TableProperties.MANIFEST_COMPRESSION in str(w.message) for w in caught) == deprecated

        snapshot = table.current_snapshot()
        assert snapshot is not None
        for path in [snapshot.manifest_list, *(m.manifest_path for m in snapshot.manifests(table.io))]:
            with table.io.new_input(path).open() as f:
                assert fastavro.reader(f).codec == expected_codec
