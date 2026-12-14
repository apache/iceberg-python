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

"""
Consolidated behavior tests for InMemoryCatalog and SqlCatalog.
"""

import contextlib
import json
import logging
import os
from collections.abc import Callable, Generator
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest import mock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pydantic_core import ValidationError
from pytest_lazy_fixtures import lf
from sqlalchemy.exc import IntegrityError

from pyiceberg.catalog import Catalog, delete_files
from pyiceberg.exceptions import (
    CommitFailedException,
    NamespaceAlreadyExistsError,
    NamespaceNotEmptyError,
    NoSuchNamespaceError,
    NoSuchTableError,
    NoSuchViewError,
    TableAlreadyExistsError,
    ViewAlreadyExistsError,
)
from pyiceberg.exceptions import ValidationError as IcebergValidationError
from pyiceberg.expressions import EqualTo, NotEqualTo
from pyiceberg.io import FileIO, InputFile, OutputFile, load_file_io
from pyiceberg.io.pyarrow import _dataframe_to_data_files, schema_to_pyarrow
from pyiceberg.manifest import ManifestFile
from pyiceberg.partitioning import UNPARTITIONED_PARTITION_SPEC, PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table, TableProperties
from pyiceberg.table.refs import MAIN_BRANCH
from pyiceberg.table.snapshots import Operation
from pyiceberg.table.sorting import UNSORTED_SORT_ORDER, NullOrder, SortDirection, SortField, SortOrder
from pyiceberg.table.statistics import StatisticsFile
from pyiceberg.table.update import AddSchemaUpdate, SetCurrentSchemaUpdate
from pyiceberg.transforms import BucketTransform, DayTransform, IdentityTransform, TruncateTransform
from pyiceberg.typedef import Identifier, Record
from pyiceberg.types import (
    BooleanType,
    DateType,
    DoubleType,
    FloatType,
    IntegerType,
    ListType,
    LongType,
    NestedField,
    StringType,
    StructType,
    TimestampNanoType,
    TimestampType,
    UnknownType,
)
from pyiceberg.view.metadata import SQLViewRepresentation, ViewRepresentation, ViewVersion


# Name parsing tests
def test_namespace_from_tuple() -> None:
    identifier = ("com", "organization", "department", "my_table")
    namespace_from = Catalog.namespace_from(identifier)
    assert namespace_from == ("com", "organization", "department")


def test_namespace_from_str() -> None:
    identifier = "com.organization.department.my_table"
    namespace_from = Catalog.namespace_from(identifier)
    assert namespace_from == ("com", "organization", "department")


def test_name_from_tuple() -> None:
    identifier = ("com", "organization", "department", "my_table")
    name_from = Catalog.table_name_from(identifier)
    assert name_from == "my_table"


def test_name_from_str() -> None:
    identifier = "com.organization.department.my_table"
    name_from = Catalog.table_name_from(identifier)
    assert name_from == "my_table"


# Create table tests
def test_create_table(catalog: Catalog, test_table_identifier: Identifier, table_schema_simple: Schema) -> None:
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    table = catalog.create_table(test_table_identifier, table_schema_simple)
    loaded = catalog.load_table(test_table_identifier)
    assert loaded.name() == table.name()
    assert loaded.metadata_location == table.metadata_location


def test_create_table_if_not_exists_duplicated_table(
    catalog: Catalog, table_schema_nested: Schema, test_table_identifier: Identifier
) -> None:
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    table1 = catalog.create_table(test_table_identifier, table_schema_nested)
    table2 = catalog.create_table_if_not_exists(test_table_identifier, table_schema_nested)
    assert table1.name() == table2.name()


def test_create_table_raises_error_when_table_already_exists(
    catalog: Catalog, test_table_identifier: Identifier, table_schema_nested: Schema
) -> None:
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    table = catalog.create_table(test_table_identifier, table_schema_nested)
    with pytest.raises(TableAlreadyExistsError):
        catalog.create_table(test_table_identifier, table_schema_nested)
    catalog.create_table_if_not_exists(test_table_identifier, table_schema_nested)

    metadata_file = Path(table.metadata_location[len("file://") :])
    assert list(metadata_file.parent.iterdir()) == [metadata_file]


def test_create_table_transaction_raises_error_when_table_already_exists(
    catalog: Catalog, test_table_identifier: Identifier, table_schema_nested: Schema
) -> None:
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    catalog.create_table(test_table_identifier, table_schema_nested)
    with pytest.raises(TableAlreadyExistsError):
        catalog.create_table_transaction(test_table_identifier, table_schema_nested)


def test_table_exists(catalog: Catalog, test_table_identifier: Identifier, table_schema_nested: Schema) -> None:
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    catalog.create_table(test_table_identifier, table_schema_nested, properties={"format-version": "2"})
    assert catalog.table_exists(test_table_identifier)


def test_table_exists_on_table_not_found(catalog: Catalog, test_table_identifier: Identifier) -> None:
    assert not catalog.table_exists(test_table_identifier)


def test_create_table_raises_error_when_namespace_does_not_exist(catalog: Catalog, table_schema_simple: Schema) -> None:
    with pytest.raises(NoSuchNamespaceError):
        catalog.create_table(("non_existent_ns", "table"), table_schema_simple)


def test_table_raises_error_on_table_not_found(catalog: Catalog, test_table_identifier: Identifier) -> None:
    identifier_str = ".".join(test_table_identifier)
    with pytest.raises(NoSuchTableError, match=f"Table does not exist: {identifier_str}"):
        catalog.load_table(test_table_identifier)


def test_create_table_without_namespace(catalog: Catalog, table_schema_nested: Schema, table_name: str) -> None:
    with pytest.raises(NoSuchNamespaceError):
        catalog.create_table(table_name, table_schema_nested)


@pytest.mark.parametrize("format_version", [1, 2])
def test_create_table_transaction(catalog: Catalog, format_version: int) -> None:
    identifier = f"default.arrow_create_table_transaction_{catalog.name}_{format_version}"
    with contextlib.suppress(NamespaceAlreadyExistsError):
        catalog.create_namespace("default")

    with contextlib.suppress(NoSuchTableError):
        catalog.drop_table(identifier=identifier)

    pa_table = pa.Table.from_pydict(
        {
            "foo": ["a", None, "z"],
        },
        schema=pa.schema([pa.field("foo", pa.large_string(), nullable=True)]),
    )

    pa_table_with_column = pa.Table.from_pydict(
        {
            "foo": ["a", None, "z"],
            "bar": [19, None, 25],
        },
        schema=pa.schema(
            [
                pa.field("foo", pa.large_string(), nullable=True),
                pa.field("bar", pa.int32(), nullable=True),
            ]
        ),
    )

    with catalog.create_table_transaction(
        identifier=identifier, schema=pa_table.schema, properties={"format-version": str(format_version)}
    ) as txn:
        with txn.update_snapshot().fast_append() as snapshot_update:
            for data_file in _dataframe_to_data_files(table_metadata=txn.table_metadata, df=pa_table, io=txn._table.io):
                snapshot_update.append_data_file(data_file)

        with txn.update_schema() as schema_txn:
            schema_txn.union_by_name(pa_table_with_column.schema)

        with txn.update_snapshot().fast_append() as snapshot_update:
            for data_file in _dataframe_to_data_files(
                table_metadata=txn.table_metadata, df=pa_table_with_column, io=txn._table.io
            ):
                snapshot_update.append_data_file(data_file)

    tbl = catalog.load_table(identifier=identifier)
    assert tbl.format_version == format_version
    assert len(tbl.scan().to_arrow()) == 6


def test_create_or_replace_table(catalog: Catalog, random_table_identifier: Identifier) -> None:
    catalog.create_namespace(Catalog.namespace_from(random_table_identifier))
    df = pa.table({"foo": ["a", "b"], "bar": pa.array([1, 2], pa.int32())})

    # Creates the table when it does not exist
    table = catalog.create_or_replace_table_transaction(
        random_table_identifier, df.schema, properties={"keep": "me"}
    ).commit_transaction()
    table.append(df)
    old_snapshot_id = table.metadata.current_snapshot_id

    new_df = pa.table({"bar": pa.array([3], pa.int32()), "baz": [True]})
    with catalog.create_or_replace_table_transaction(random_table_identifier, new_df.schema, properties={"new": "prop"}) as txn:
        txn.append(new_df)

    replaced = catalog.load_table(random_table_identifier)
    assert replaced.metadata.table_uuid == table.metadata.table_uuid
    # bar keeps its field ID, baz gets a new one above last-column-id
    assert [(f.name, f.field_id) for f in replaced.schema().fields] == [("bar", 2), ("baz", 3)]
    assert replaced.properties["keep"] == "me" and replaced.properties["new"] == "prop"
    # History is kept, but the new snapshot starts a fresh lineage with only the new data
    assert old_snapshot_id in [s.snapshot_id for s in replaced.snapshots()]
    assert replaced.current_snapshot().parent_snapshot_id is None  # type: ignore
    assert replaced.scan().to_arrow() == new_df


def test_replace_table_reuses_partition_spec_and_schema(catalog: Catalog, random_table_identifier: Identifier) -> None:
    catalog.create_namespace(Catalog.namespace_from(random_table_identifier))
    schema = Schema(NestedField(1, "foo", StringType()), NestedField(2, "bar", IntegerType()))
    spec = PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="bar"))
    catalog.create_table(random_table_identifier, schema, partition_spec=spec)

    unpartitioned = catalog.replace_table_transaction(random_table_identifier, schema).commit_transaction()
    assert unpartitioned.spec().is_unpartitioned()
    assert unpartitioned.current_snapshot() is None

    replaced = catalog.replace_table_transaction(random_table_identifier, schema, partition_spec=spec).commit_transaction()
    assert replaced.metadata.default_spec_id == 0
    assert replaced.spec().fields[0].field_id == 1000
    assert len(replaced.metadata.schemas) == 1


def test_replace_table_transaction_raises_when_table_does_not_exist(
    catalog: Catalog, random_table_identifier: Identifier, table_schema_simple: Schema
) -> None:
    with pytest.raises(NoSuchTableError):
        catalog.replace_table_transaction(random_table_identifier, table_schema_simple)


def test_replace_table_fails_when_table_is_recreated(
    catalog: Catalog, random_table_identifier: Identifier, table_schema_simple: Schema
) -> None:
    catalog.create_namespace(Catalog.namespace_from(random_table_identifier))
    catalog.create_table(random_table_identifier, table_schema_simple)
    txn = catalog.replace_table_transaction(random_table_identifier, table_schema_simple)

    catalog.drop_table(random_table_identifier)
    catalog.create_table(random_table_identifier, table_schema_simple)

    with pytest.raises(CommitFailedException):
        txn.commit_transaction()


def test_replace_table_fails_on_concurrent_id_clash(
    catalog: Catalog, random_table_identifier: Identifier, table_schema_simple: Schema
) -> None:
    catalog.create_namespace(Catalog.namespace_from(random_table_identifier))
    table = catalog.create_table(random_table_identifier, table_schema_simple)
    new_schema = Schema(NestedField(1, "foo", StringType()), NestedField(2, "qux", IntegerType()))

    # A concurrent change that adds no column IDs would otherwise reuse the ID of the schema added by the replace
    txn = catalog.replace_table_transaction(random_table_identifier, new_schema)
    txn.append(pa.Table.from_pylist([{"foo": "a", "qux": 1}], schema=schema_to_pyarrow(txn.table_metadata.schema())))
    manifest_list = txn.table_metadata.current_snapshot().manifest_list  # type: ignore
    table.update_schema().rename_column("baz", "renamed").commit()
    with pytest.raises(ValueError, match="Schema with id 1 already exists"):
        txn.commit_transaction()
    assert not table.io.new_input(manifest_list).exists()

    # Renaming back restores the current schema ID, but the intermediate schema already took the new ID
    txn = catalog.replace_table_transaction(random_table_identifier, new_schema)
    table.update_schema().rename_column("renamed", "other").commit()
    table.update_schema().rename_column("other", "renamed").commit()
    with pytest.raises(ValueError, match="already exists"):
        txn.commit_transaction()

    txn = catalog.replace_table_transaction(random_table_identifier, table.schema(), sort_order=SortOrder(SortField(source_id=1)))
    table.update_sort_order().desc("foo", IdentityTransform()).commit()
    with pytest.raises(ValueError, match="already exists"):
        txn.commit_transaction()

    loaded = catalog.load_table(random_table_identifier)
    assert loaded.schema() == table.schema()
    assert len(loaded.metadata.schemas) == 3
    assert len({schema.schema_id for schema in loaded.metadata.schemas}) == 3

    # Removing a partition field adds a spec without new partition field IDs
    identifier = (random_table_identifier[0], f"{random_table_identifier[1]}_partitioned")
    spec = PartitionSpec(
        PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="foo"),
        PartitionField(source_id=2, field_id=1001, transform=IdentityTransform(), name="bar"),
    )
    partitioned = catalog.create_table(identifier, table_schema_simple, partition_spec=spec)
    new_spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="foo"))
    txn = catalog.replace_table_transaction(identifier, table_schema_simple, partition_spec=new_spec)
    partitioned.update_spec().remove_field("foo").commit()
    with pytest.raises(ValueError, match="already exists"):
        txn.commit_transaction()
    assert len({s.spec_id for s in catalog.load_table(identifier).metadata.partition_specs}) == 2


def test_replace_table_does_not_reuse_short_names(catalog: Catalog, random_table_identifier: Identifier) -> None:
    catalog.create_namespace(Catalog.namespace_from(random_table_identifier))
    catalog.create_table(
        random_table_identifier, Schema(NestedField(1, "items", ListType(2, StructType(NestedField(3, "x", StringType())))))
    )
    # `items.x` is also a short name of `items.element.x` in the base schema
    new_schema = Schema(
        NestedField(
            1,
            "items",
            StructType(
                NestedField(2, "x", IntegerType()), NestedField(3, "element", StructType(NestedField(4, "x", StringType())))
            ),
        )
    )
    with catalog.create_or_replace_table_transaction(random_table_identifier, new_schema) as txn:
        txn.append(
            pa.Table.from_pylist(
                [{"items": {"x": 1, "element": {"x": "a"}}}], schema=schema_to_pyarrow(txn.table_metadata.schema())
            )
        )

    table = catalog.load_table(random_table_identifier)
    items = table.schema().find_field("items").field_type
    assert isinstance(items, StructType)
    assert [(f.name, f.field_id) for f in items.fields] == [("x", 4), ("element", 2)]
    assert table.scan().to_arrow().to_pylist() == [{"items": {"x": 1, "element": {"x": "a"}}}]


def test_replace_empty_table_removes_concurrent_first_append(catalog: Catalog, random_table_identifier: Identifier) -> None:
    catalog.create_namespace(Catalog.namespace_from(random_table_identifier))
    df = pa.table({"foo": ["a"]})
    table = catalog.create_table(random_table_identifier, df.schema)

    txn = catalog.replace_table_transaction(random_table_identifier, df.schema)
    table.append(df)
    txn.commit_transaction()

    assert catalog.load_table(random_table_identifier).current_snapshot() is None


def test_replace_table_does_not_reuse_shared_partition_field_ids(
    catalog: Catalog, random_table_identifier: Identifier, tmp_path: Path
) -> None:
    # A table upgraded from v1, whose specs were numbered by position, so both start at 1000
    location = f"file://{tmp_path}/table"
    metadata = {
        "format-version": 2,
        "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
        "location": location,
        "last-sequence-number": 0,
        "last-updated-ms": 1,
        "last-column-id": 2,
        "current-schema-id": 0,
        "schemas": [
            {
                "type": "struct",
                "schema-id": 0,
                "fields": [
                    {"id": 1, "name": "a", "required": False, "type": "long"},
                    {"id": 2, "name": "b", "required": False, "type": "string"},
                ],
            }
        ],
        "default-spec-id": 1,
        "partition-specs": [
            {"spec-id": 0, "fields": [{"name": "a_bucket", "transform": "bucket[4]", "source-id": 1, "field-id": 1000}]},
            {"spec-id": 1, "fields": [{"name": "b", "transform": "identity", "source-id": 2, "field-id": 1000}]},
        ],
        "last-partition-id": 1000,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
    }
    metadata_location = tmp_path / "table" / "metadata" / "00000-9c12d441-03fe-4693-9a96-a0705ddf69c1.metadata.json"
    metadata_location.parent.mkdir(parents=True)
    metadata_location.write_text(json.dumps(metadata))
    catalog.create_namespace(Catalog.namespace_from(random_table_identifier))
    table = catalog.register_table(random_table_identifier, str(metadata_location))

    spec = PartitionSpec(
        PartitionField(source_id=1, field_id=1000, transform=BucketTransform(4), name="a_bucket"),
        PartitionField(source_id=2, field_id=1001, transform=IdentityTransform(), name="b"),
    )
    with catalog.create_or_replace_table_transaction(random_table_identifier, table.schema(), partition_spec=spec) as txn:
        txn.append(pa.Table.from_pylist([{"a": 1, "b": "x"}], schema=schema_to_pyarrow(table.schema())))

    replaced = catalog.load_table(random_table_identifier)
    assert [f.field_id for f in replaced.spec().fields] == [1000, 1001]
    assert replaced.scan().to_arrow().to_pylist() == [{"a": 1, "b": "x"}]


def test_replace_table_without_new_ids_ignores_concurrent_id_assignment(
    catalog: Catalog, random_table_identifier: Identifier, table_schema_simple: Schema
) -> None:
    catalog.create_namespace(Catalog.namespace_from(random_table_identifier))
    table = catalog.create_table(random_table_identifier, table_schema_simple)

    # The replace reuses the current schema and spec, so like Java it does not assert the last assigned IDs
    txn = catalog.replace_table_transaction(random_table_identifier, table_schema_simple)
    table.update_spec().add_identity("foo").commit()
    table.update_schema().add_column("extra", StringType()).commit()
    txn.commit_transaction()

    replaced = catalog.load_table(random_table_identifier)
    assert replaced.schema() == table_schema_simple
    assert replaced.spec().is_unpartitioned()


def test_replace_table_cleans_up_on_failed_commit(catalog: Catalog, random_table_identifier: Identifier) -> None:
    catalog.create_namespace(Catalog.namespace_from(random_table_identifier))
    df = pa.table({"foo": ["a", "b"]})
    table = catalog.create_table(random_table_identifier, df.schema)
    table.append(df)
    snapshot_id = table.metadata.current_snapshot_id
    table.manage_snapshots().create_branch(snapshot_id, "audit").create_branch(snapshot_id, "other").commit()  # type: ignore

    # A concurrent commit to a branch written by the replace fails it, instead of being dropped from the branch.
    # A concurrent commit to another branch makes the sequence number of a snapshot with a parent stale.
    for branch, concurrent_branch in [(MAIN_BRANCH, MAIN_BRANCH), ("audit", "audit"), ("audit", "other")]:
        txn = catalog.replace_table_transaction(random_table_identifier, df.schema)
        txn.append(df, branch=branch)
        manifest_list = txn.table_metadata.snapshot_by_name(branch).manifest_list  # type: ignore

        table.append(df, branch=concurrent_branch)
        with pytest.raises(CommitFailedException):
            txn.commit_transaction()
        assert not table.io.new_input(manifest_list).exists()

        with pytest.raises(RuntimeError, match="cannot be reused"):
            txn.commit_transaction()


def test_replace_table_fails_when_sequence_number_advanced(catalog: Catalog, random_table_identifier: Identifier) -> None:
    catalog.create_namespace(Catalog.namespace_from(random_table_identifier))
    df = pa.table({"foo": ["a"]})
    table = catalog.create_table(random_table_identifier, df.schema)
    table.append(df)
    table.manage_snapshots().create_branch(table.metadata.current_snapshot_id, "audit").commit()  # type: ignore

    txn = catalog.replace_table_transaction(random_table_identifier, df.schema)
    txn.append(df)
    manifest_list = txn.table_metadata.snapshot_by_name(MAIN_BRANCH).manifest_list  # type: ignore

    # Commits to a branch the replace does not write, then expired, still advanced last-sequence-number
    table.append(df, branch="audit")
    table.append(df, branch="audit")
    audit_snapshot_ids = [s.snapshot_id for s in table.snapshots() if s.snapshot_id != table.metadata.current_snapshot_id]
    table.manage_snapshots().remove_branch("audit").commit()
    table.maintenance.expire_snapshots().by_ids(audit_snapshot_ids).commit()

    with pytest.raises(CommitFailedException, match="older than last sequence number"):
        txn.commit_transaction()
    assert not table.io.new_input(manifest_list).exists()
    assert catalog.load_table(random_table_identifier).metadata.last_sequence_number == 3


@pytest.mark.filterwarnings("ignore:Delete operation did not match any records")
def test_replace_table_dynamic_partition_overwrite_uses_new_spec(catalog: Catalog, random_table_identifier: Identifier) -> None:
    catalog.create_namespace(Catalog.namespace_from(random_table_identifier))
    df = pa.table({"foo": ["a", "b"]})
    table = catalog.create_table(random_table_identifier, df.schema)
    table.append(df)
    spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="foo"))

    with catalog.replace_table_transaction(random_table_identifier, table.schema(), partition_spec=spec) as txn:
        txn.dynamic_partition_overwrite(df)

    replaced = catalog.load_table(random_table_identifier)
    assert {task.file.spec_id for task in replaced.scan().plan_files()} == {replaced.spec().spec_id}
    assert replaced.scan().to_arrow().sort_by("foo") == df


def test_replace_v1_table_partitioning(catalog: Catalog, random_table_identifier: Identifier) -> None:
    catalog.create_namespace(Catalog.namespace_from(random_table_identifier))
    schema = Schema(NestedField(1, "foo", StringType()))
    spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="foo"))
    catalog.create_table(random_table_identifier, schema, partition_spec=spec, properties={"format-version": "1"})

    # Also when upgrading: Java keeps the current v1 partition fields, which is not supported yet
    for properties in [{}, {TableProperties.FORMAT_VERSION: "2"}]:
        with pytest.raises(ValueError, match="upgrade it to format version 2 before the replace"):
            catalog.replace_table_transaction(random_table_identifier, schema, partition_spec=spec, properties=properties)

    # An unpartitioned v1 table has nothing to keep, so it can become partitioned when upgraded to v2
    unpartitioned_identifier = (*random_table_identifier[:-1], f"{random_table_identifier[-1]}_unpartitioned")
    catalog.create_table(unpartitioned_identifier, schema, properties={"format-version": "1"})
    with pytest.raises(ValueError, match="set format-version to 2"):
        catalog.replace_table_transaction(unpartitioned_identifier, schema, partition_spec=spec)
    with catalog.replace_table_transaction(
        unpartitioned_identifier, schema, partition_spec=spec, properties={TableProperties.FORMAT_VERSION: "2"}
    ) as txn:
        txn.append(pa.table({"foo": ["a"]}))
    replaced = catalog.load_table(unpartitioned_identifier)
    assert replaced.format_version == 2
    assert [f.field_id for f in replaced.spec().fields] == [1000]
    assert replaced.scan().to_arrow().num_rows == 1


def test_replace_table_writes_to_new_location(catalog: Catalog, random_table_identifier: Identifier) -> None:
    catalog.create_namespace(Catalog.namespace_from(random_table_identifier))
    df = pa.table({"foo": ["a", "b"]})
    table = catalog.create_table(random_table_identifier, df.schema)
    new_location = f"{table.location()}_replaced"

    with catalog.replace_table_transaction(random_table_identifier, df.schema, location=new_location) as txn:
        txn.append(df)

    replaced = catalog.load_table(random_table_identifier)
    snapshot = replaced.current_snapshot()
    assert snapshot is not None
    assert snapshot.manifest_list.startswith(new_location)
    assert all(m.manifest_path.startswith(new_location) for m in snapshot.manifests(replaced.io))
    assert all(task.file.file_path.startswith(new_location) for task in replaced.scan().plan_files())


def test_replace_table_rejects_invalid_format_version(
    catalog: Catalog, random_table_identifier: Identifier, table_schema_simple: Schema
) -> None:
    catalog.create_namespace(Catalog.namespace_from(random_table_identifier))
    catalog.create_table(random_table_identifier, table_schema_simple)

    for properties in [{TableProperties.FORMAT_VERSION: "99"}, {TableProperties.ENCRYPTION_KEY_ID: "key"}]:
        with pytest.raises(ValueError):
            catalog.replace_table_transaction(random_table_identifier, table_schema_simple, properties=properties)


def test_create_table_default_sort_order(
    catalog: Catalog, table_schema_nested: Schema, test_table_identifier: Identifier
) -> None:
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    table = catalog.create_table(test_table_identifier, table_schema_nested)
    assert table.sort_order().order_id == 0, "Order ID must match"
    assert table.sort_order().is_unsorted is True, "Order must be unsorted"
    catalog.drop_table(test_table_identifier)


def test_create_v1_tables_with_shared_properties(catalog: Catalog, table_schema_nested: Schema) -> None:
    catalog.create_namespace("default")
    properties = {"format-version": "1", "owner": "etl"}
    catalog.create_table("default.first", table_schema_nested, properties=properties)
    catalog.create_table_if_not_exists("default.first", table_schema_nested, properties=properties)
    catalog.create_table("default.second", table_schema_nested, properties=properties)
    catalog.create_table_transaction("default.third", table_schema_nested, properties=properties).commit_transaction()

    tables = [catalog.load_table(f"default.{name}") for name in ("first", "second", "third")]
    assert [table.format_version for table in tables] == [1, 1, 1]
    assert [table.properties for table in tables] == [{"owner": "etl"}] * 3
    assert properties == {"format-version": "1", "owner": "etl"}


def test_create_v1_table(catalog: Catalog, table_schema_nested: Schema, test_table_identifier: Identifier) -> None:
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    table = catalog.create_table(test_table_identifier, table_schema_nested, properties={"format-version": "1"})
    assert table.sort_order().order_id == 0, "Order ID must match"
    assert table.sort_order().is_unsorted is True, "Order must be unsorted"
    assert table.format_version == 1
    assert table.spec() == UNPARTITIONED_PARTITION_SPEC
    catalog.drop_table(test_table_identifier)


@pytest.mark.parametrize("format_version", [1, 2])
def test_create_table_rejects_encryption_properties_before_v3(
    catalog: Catalog, table_schema_nested: Schema, test_table_identifier: Identifier, format_version: int
) -> None:
    catalog.create_namespace(Catalog.namespace_from(test_table_identifier))

    with pytest.raises(ValueError, match=rf"Invalid properties for v{format_version}: \['encryption.key-id'\]"):
        catalog.create_table(
            test_table_identifier,
            table_schema_nested,
            properties={"format-version": str(format_version), "encryption.key-id": "key"},
        )

    assert not catalog.table_exists(test_table_identifier)


def test_create_table_custom_sort_order(catalog: Catalog, table_schema_nested: Schema, test_table_identifier: Identifier) -> None:
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    order = SortOrder(SortField(source_id=2, transform=IdentityTransform(), null_order=NullOrder.NULLS_FIRST))
    table = catalog.create_table(test_table_identifier, table_schema_nested, sort_order=order)
    given_sort_order = table.sort_order()
    assert given_sort_order.order_id == 1, "Order ID must match"
    assert len(given_sort_order.fields) == 1, "Order must have 1 field"
    assert given_sort_order.fields[0].direction == SortDirection.ASC, "Direction must match"
    assert given_sort_order.fields[0].null_order == NullOrder.NULLS_FIRST, "Null order must match"
    assert isinstance(given_sort_order.fields[0].transform, IdentityTransform), "Transform must match"
    catalog.drop_table(test_table_identifier)


def test_update_sort_order_default_null_order(
    catalog: Catalog, table_schema_simple: Schema, test_table_identifier: Identifier
) -> None:
    catalog.create_namespace(Catalog.namespace_from(test_table_identifier))
    table = catalog.create_table(test_table_identifier, table_schema_simple)

    # Without a null order, ascending fields are nulls-first and descending fields are nulls-last
    table.update_sort_order().asc("foo", IdentityTransform()).desc("bar", IdentityTransform()).commit()
    assert table.sort_order() == SortOrder(
        SortField(source_id=1, transform=IdentityTransform(), direction=SortDirection.ASC, null_order=NullOrder.NULLS_FIRST),
        SortField(source_id=2, transform=IdentityTransform(), direction=SortDirection.DESC, null_order=NullOrder.NULLS_LAST),
        order_id=1,
    )

    # An explicit null order is kept
    table.update_sort_order().asc("foo", IdentityTransform(), NullOrder.NULLS_LAST).desc(
        "bar", IdentityTransform(), NullOrder.NULLS_FIRST
    ).commit()
    assert table.sort_order() == SortOrder(
        SortField(source_id=1, transform=IdentityTransform(), direction=SortDirection.ASC, null_order=NullOrder.NULLS_LAST),
        SortField(source_id=2, transform=IdentityTransform(), direction=SortDirection.DESC, null_order=NullOrder.NULLS_FIRST),
        order_id=2,
    )
    catalog.drop_table(test_table_identifier)


def test_create_table_with_default_warehouse_location(
    warehouse: Path, catalog_with_warehouse: Catalog, table_schema_nested: Schema, test_table_identifier: Identifier
) -> None:
    identifier_tuple = Catalog.identifier_to_tuple(test_table_identifier)
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog_with_warehouse.create_namespace(namespace)
    catalog_with_warehouse.create_table(test_table_identifier, table_schema_nested)
    table = catalog_with_warehouse.load_table(test_table_identifier)
    assert table.name() == identifier_tuple
    assert table.metadata_location.startswith(f"file://{warehouse}")
    assert os.path.exists(table.metadata_location[len("file://") :])
    catalog_with_warehouse.drop_table(test_table_identifier)


def test_create_table_location_override(
    catalog: Catalog,
    tmp_path: Path,
    table_schema_nested: Schema,
    test_table_identifier: Identifier,
    test_table_properties: dict[str, str],
) -> None:
    test_partition_spec = PartitionSpec(PartitionField(name="x", transform=IdentityTransform(), source_id=1, field_id=1000))
    new_location = f"file://{tmp_path}/new_location"
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    table = catalog.create_table(
        identifier=test_table_identifier,
        schema=table_schema_nested,
        location=new_location,
        partition_spec=test_partition_spec,
        properties=test_table_properties,
    )
    assert catalog.load_table(test_table_identifier) == table
    assert table.location() == new_location


@pytest.mark.parametrize(
    "partition_spec, sort_order, error",
    [
        (
            PartitionSpec(PartitionField(source_id=3, field_id=1000, transform=IdentityTransform(), name="l")),
            UNSORTED_SORT_ORDER,
            "Cannot partition by non-primitive source field",
        ),
        (
            PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=DayTransform(), name="s_day")),
            UNSORTED_SORT_ORDER,
            "Invalid source field s with type string for transform: day",
        ),
        (
            PartitionSpec(PartitionField(source_id=5, field_id=1000, transform=BucketTransform(4), name="d_bucket")),
            UNSORTED_SORT_ORDER,
            "Invalid source field d with type double for transform: bucket",
        ),
        (
            UNPARTITIONED_PARTITION_SPEC,
            SortOrder(SortField(source_id=3, transform=IdentityTransform())),
            "Cannot sort by non-primitive source field",
        ),
        (
            UNPARTITIONED_PARTITION_SPEC,
            SortOrder(SortField(source_id=2, transform=DayTransform())),
            "Invalid source field s with type string for transform: day",
        ),
    ],
)
def test_create_table_rejects_incompatible_spec_or_sort_order(
    catalog: Catalog,
    test_table_identifier: Identifier,
    partition_spec: PartitionSpec,
    sort_order: SortOrder,
    error: str,
) -> None:
    schema = Schema(
        NestedField(1, "id", LongType(), required=True),
        NestedField(2, "s", StringType(), required=False),
        NestedField(3, "l", ListType(4, IntegerType()), required=False),
        NestedField(5, "d", DoubleType(), required=False),
    )
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)

    with pytest.raises(IcebergValidationError, match=error):
        catalog.create_table(test_table_identifier, schema, partition_spec=partition_spec, sort_order=sort_order)

    assert not catalog.table_exists(test_table_identifier)


def test_create_table_with_compatible_spec_and_sort_order(catalog: Catalog, test_table_identifier: Identifier) -> None:
    schema = Schema(NestedField(1, "id", LongType(), required=True), NestedField(2, "ts", TimestampType(), required=False))
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)

    table = catalog.create_table(
        test_table_identifier,
        schema,
        partition_spec=PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=DayTransform(), name="ts_day")),
        sort_order=SortOrder(SortField(source_id=1, transform=IdentityTransform())),
    )

    assert table.spec().fields[0].transform == DayTransform()
    assert table.sort_order().fields[0].transform == IdentityTransform()


def test_create_table_removes_trailing_slash_from_location(
    warehouse: Path, catalog: Catalog, table_schema_nested: Schema, test_table_identifier: Identifier
) -> None:
    identifier_tuple = Catalog.identifier_to_tuple(test_table_identifier)
    namespace = Catalog.namespace_from(test_table_identifier)
    table_name = Catalog.table_name_from(identifier_tuple)
    location = f"file://{warehouse}/{catalog.name}/{table_name}-given"
    catalog.create_namespace(namespace)
    catalog.create_table(test_table_identifier, table_schema_nested, location=f"{location}/")
    table = catalog.load_table(test_table_identifier)
    assert table.name() == identifier_tuple
    assert table.metadata_location.startswith(f"file://{warehouse}")
    assert os.path.exists(table.metadata_location[len("file://") :])
    assert table.location() == location
    catalog.drop_table(test_table_identifier)


def test_create_tables_idempotency(catalog: Catalog) -> None:
    # Second initialization should not fail even if tables are already created
    catalog.create_tables()  # type: ignore[attr-defined]
    catalog.create_tables()  # type: ignore[attr-defined]


def test_create_table_pyarrow_schema(
    catalog: Catalog,
    pyarrow_schema_simple_without_ids: pa.Schema,
    test_table_identifier: Identifier,
    test_table_properties: dict[str, str],
) -> None:
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    table = catalog.create_table(
        identifier=test_table_identifier,
        schema=pyarrow_schema_simple_without_ids,
        properties=test_table_properties,
    )
    assert catalog.load_table(test_table_identifier) == table


def test_write_pyarrow_schema(catalog: Catalog, test_table_identifier: Identifier) -> None:
    pyarrow_table = pa.Table.from_arrays(
        [
            pa.array([None, "A", "B", "C"]),  # 'foo' column
            pa.array([1, 2, 3, 4]),  # 'bar' column
            pa.array([True, None, False, True]),  # 'baz' column
            pa.array([None, "A", "B", "C"]),  # 'large' column
        ],
        schema=pa.schema(
            [
                pa.field("foo", pa.large_string(), nullable=True),
                pa.field("bar", pa.int32(), nullable=False),
                pa.field("baz", pa.bool_(), nullable=True),
                pa.field("large", pa.large_string(), nullable=True),
            ]
        ),
    )
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    table = catalog.create_table(test_table_identifier, pyarrow_table.schema)
    table.append(pyarrow_table)


def test_scan_mixed_dictionary_and_plain_string_batches(catalog: Catalog, test_table_identifier: Identifier) -> None:
    catalog.create_namespace(Catalog.namespace_from(test_table_identifier))
    table = catalog.create_table(test_table_identifier, schema=pa.schema([pa.field("s", pa.string())]))

    table.append(pa.table({"s": pa.array(["a"]).dictionary_encode()}))
    table.append(pa.table({"s": pa.array(["b"])}))

    scanned = table.scan().to_arrow()
    assert scanned.schema.field("s").type == pa.string()
    assert sorted(scanned["s"].to_pylist()) == ["a", "b"]


def test_scan_dictionary_encoded_batches_keep_dictionary_type(catalog: Catalog, test_table_identifier: Identifier) -> None:
    catalog.create_namespace(Catalog.namespace_from(test_table_identifier))
    table = catalog.create_table(test_table_identifier, schema=pa.schema([pa.field("s", pa.string())]))

    table.append(pa.table({"s": pa.array(["a", "b"]).dictionary_encode()}))
    table.append(pa.table({"s": pa.array(["b", "c"]).dictionary_encode()}))

    scanned = table.scan().to_arrow()
    assert pa.types.is_dictionary(scanned.schema.field("s").type)
    assert sorted(scanned["s"].to_pylist()) == ["a", "b", "b", "c"]


@pytest.mark.parametrize(
    "schema,expected",
    [
        (lf("pyarrow_schema_simple_without_ids"), lf("iceberg_schema_simple_no_ids")),
        (lf("table_schema_simple"), lf("table_schema_simple")),
        (lf("table_schema_nested"), lf("table_schema_nested")),
        (lf("pyarrow_schema_nested_without_ids"), lf("iceberg_schema_nested_no_ids")),
    ],
)
def test_convert_schema_if_needed(
    schema: Schema | pa.Schema,
    expected: Schema,
    catalog: Catalog,
) -> None:
    assert expected == catalog._convert_schema_if_needed(schema)


# Register table tests


def test_register_table(catalog: Catalog, test_table_identifier: Identifier, metadata_location: str) -> None:
    identifier_tuple = Catalog.identifier_to_tuple(test_table_identifier)
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    table = catalog.register_table(test_table_identifier, metadata_location)
    assert table.name() == identifier_tuple
    assert table.metadata_location == metadata_location
    assert os.path.exists(metadata_location)
    catalog.drop_table(test_table_identifier)


def test_register_existing_table(catalog: Catalog, test_table_identifier: Identifier, metadata_location: str) -> None:
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    catalog.register_table(test_table_identifier, metadata_location)
    with pytest.raises(TableAlreadyExistsError):
        catalog.register_table(test_table_identifier, metadata_location)


# Load table tests


def test_load_table(catalog: Catalog, table_schema_nested: Schema, test_table_identifier: Identifier) -> None:
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    table = catalog.create_table(test_table_identifier, table_schema_nested)
    loaded_table = catalog.load_table(test_table_identifier)
    assert table.name() == loaded_table.name()
    assert table.metadata_location == loaded_table.metadata_location
    assert table.metadata == loaded_table.metadata


def test_load_table_from_self_identifier(
    catalog: Catalog, table_schema_nested: Schema, test_table_identifier: Identifier
) -> None:
    identifier_tuple = Catalog.identifier_to_tuple(test_table_identifier)
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    table = catalog.create_table(test_table_identifier, table_schema_nested)
    intermediate = catalog.load_table(test_table_identifier)
    assert intermediate.name() == identifier_tuple
    loaded_table = catalog.load_table(intermediate.name())
    assert table.name() == loaded_table.name()
    assert table.metadata_location == loaded_table.metadata_location
    assert table.metadata == loaded_table.metadata


# Rename table tests


def test_rename_table(
    catalog: Catalog, table_schema_nested: Schema, test_table_identifier: Identifier, another_table_identifier: Identifier
) -> None:
    from_namespace = Catalog.namespace_from(test_table_identifier)
    to_namespace = Catalog.namespace_from(another_table_identifier)
    catalog.create_namespace(from_namespace)
    catalog.create_namespace(to_namespace)
    table = catalog.create_table(test_table_identifier, table_schema_nested)
    assert table.name() == test_table_identifier
    catalog.rename_table(test_table_identifier, another_table_identifier)
    new_table = catalog.load_table(another_table_identifier)
    assert new_table.name() == another_table_identifier
    assert new_table.metadata_location == table.metadata_location
    with pytest.raises(NoSuchTableError):
        catalog.load_table(test_table_identifier)


def test_rename_table_from_self_identifier(
    catalog: Catalog, table_schema_nested: Schema, test_table_identifier: Identifier, another_table_identifier: Identifier
) -> None:
    from_namespace = Catalog.namespace_from(test_table_identifier)
    to_namespace = Catalog.namespace_from(another_table_identifier)
    catalog.create_namespace(from_namespace)
    catalog.create_namespace(to_namespace)
    table = catalog.create_table(test_table_identifier, table_schema_nested)
    assert table.name() == test_table_identifier
    catalog.rename_table(table.name(), another_table_identifier)
    new_table = catalog.load_table(another_table_identifier)
    assert new_table.name() == another_table_identifier
    assert new_table.metadata_location == table.metadata_location
    with pytest.raises(NoSuchTableError):
        catalog.load_table(table.name())
    with pytest.raises(NoSuchTableError):
        catalog.load_table(test_table_identifier)


def test_rename_table_to_existing_one(
    catalog: Catalog, table_schema_nested: Schema, test_table_identifier: Identifier, another_table_identifier: Identifier
) -> None:
    from_namespace = Catalog.namespace_from(test_table_identifier)
    to_namespace = Catalog.namespace_from(another_table_identifier)
    catalog.create_namespace(from_namespace)
    catalog.create_namespace(to_namespace)
    table = catalog.create_table(test_table_identifier, table_schema_nested)
    assert table.name() == test_table_identifier
    new_table = catalog.create_table(another_table_identifier, table_schema_nested)
    assert new_table.name() == another_table_identifier
    with pytest.raises(TableAlreadyExistsError):
        catalog.rename_table(test_table_identifier, another_table_identifier)


def test_rename_missing_table(catalog: Catalog, test_table_identifier: Identifier, another_table_identifier: Identifier) -> None:
    from_namespace = Catalog.namespace_from(test_table_identifier)
    to_namespace = Catalog.namespace_from(another_table_identifier)
    catalog.create_namespace(from_namespace)
    catalog.create_namespace(to_namespace)
    with pytest.raises(NoSuchTableError):
        catalog.rename_table(test_table_identifier, another_table_identifier)


def test_rename_table_to_missing_namespace(
    catalog: Catalog, table_schema_nested: Schema, test_table_identifier: Identifier, another_table_identifier: Identifier
) -> None:
    from_namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(from_namespace)
    table = catalog.create_table(test_table_identifier, table_schema_nested)
    assert table.name() == test_table_identifier
    with pytest.raises(NoSuchNamespaceError):
        catalog.rename_table(test_table_identifier, another_table_identifier)


# Drop table tests


def test_drop_table(catalog: Catalog, table_schema_nested: Schema, test_table_identifier: Identifier) -> None:
    identifier_tuple = Catalog.identifier_to_tuple(test_table_identifier)
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    table = catalog.create_table(test_table_identifier, table_schema_nested)
    assert table.name() == identifier_tuple
    catalog.drop_table(test_table_identifier)
    with pytest.raises(NoSuchTableError):
        catalog.load_table(test_table_identifier)


def test_drop_table_from_self_identifier(
    catalog: Catalog, table_schema_nested: Schema, test_table_identifier: Identifier
) -> None:
    identifier_tuple = Catalog.identifier_to_tuple(test_table_identifier)
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    table = catalog.create_table(test_table_identifier, table_schema_nested)
    assert table.name() == identifier_tuple
    catalog.drop_table(table.name())
    with pytest.raises(NoSuchTableError):
        catalog.load_table(table.name())
    with pytest.raises(NoSuchTableError):
        catalog.load_table(test_table_identifier)


def test_drop_table_that_does_not_exist_raise_error(catalog: Catalog, test_table_identifier: Identifier) -> None:
    with pytest.raises(NoSuchTableError):
        catalog.drop_table(test_table_identifier)


def test_purge_table(catalog: Catalog, table_schema_simple: Schema, test_table_identifier: Identifier) -> None:
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    catalog.create_table(test_table_identifier, table_schema_simple)
    catalog.purge_table(test_table_identifier)
    with pytest.raises(NoSuchTableError, match=f"Table does not exist: {'.'.join(test_table_identifier)}"):
        catalog.load_table(test_table_identifier)


@pytest.mark.parametrize(
    "gc_enabled, data_files_kept",
    [
        (None, False),
        ("true", False),
        ("false", True),
    ],
)
def test_purge_table_respects_gc_enabled(
    catalog: Catalog,
    table_schema_simple: Schema,
    test_table_identifier: Identifier,
    gc_enabled: str | None,
    data_files_kept: bool,
) -> None:
    catalog.create_namespace(Catalog.namespace_from(test_table_identifier))
    properties = {"gc.enabled": gc_enabled} if gc_enabled is not None else {}
    table = catalog.create_table(test_table_identifier, table_schema_simple, properties=properties)
    table.append(pa.Table.from_pydict({"foo": ["a"], "bar": [1], "baz": [True]}, schema=schema_to_pyarrow(table_schema_simple)))
    data_file_paths = [task.file.file_path for task in table.scan().plan_files()]
    metadata_location = table.metadata_location
    assert data_file_paths

    catalog.purge_table(test_table_identifier)

    with pytest.raises(NoSuchTableError):
        catalog.load_table(test_table_identifier)
    # Data files can be shared with another table when gc.enabled is false, so they are kept. Metadata is always removed.
    assert [table.io.new_input(path).exists() for path in data_file_paths] == [data_files_kept] * len(data_file_paths)
    assert not table.io.new_input(metadata_location).exists()


def test_purge_table_deletes_statistics_files(
    catalog: Catalog, table_schema_simple: Schema, test_table_identifier: Identifier
) -> None:
    catalog.create_namespace(Catalog.namespace_from(test_table_identifier))
    table = catalog.create_table(test_table_identifier, table_schema_simple)
    table.append(pa.Table.from_pydict({"foo": ["a"], "bar": [1], "baz": [True]}, schema=schema_to_pyarrow(table_schema_simple)))
    snapshot_id = table.metadata.current_snapshot_id
    assert snapshot_id is not None
    statistics_path = f"{table.location()}/metadata/{snapshot_id}.stats"
    partition_statistics_path = f"{table.location()}/metadata/partition-stats-{snapshot_id}.parquet"
    for path in (statistics_path, partition_statistics_path):
        with table.io.new_output(path).create() as output_stream:
            output_stream.write(b"statistics")
    table.update_statistics().set_statistics(
        StatisticsFile(
            snapshot_id=snapshot_id,
            statistics_path=statistics_path,
            file_size_in_bytes=10,
            file_footer_size_in_bytes=0,
            blob_metadata=[],
        )
    ).commit()
    table.update_partition_statistics().set_partition_statistics(snapshot_id, partition_statistics_path, 10).commit()

    catalog.purge_table(test_table_identifier)

    assert not table.io.new_input(statistics_path).exists()
    assert not table.io.new_input(partition_statistics_path).exists()


def test_purge_table_reads_shared_manifests_once(
    catalog: Catalog, table_schema_simple: Schema, test_table_identifier: Identifier
) -> None:
    catalog.create_namespace(Catalog.namespace_from(test_table_identifier))
    table = catalog.create_table(test_table_identifier, table_schema_simple)
    for _ in range(3):
        table.append(
            pa.Table.from_pydict({"foo": ["a"], "bar": [1], "baz": [True]}, schema=schema_to_pyarrow(table_schema_simple))
        )
    data_file_paths = [task.file.file_path for task in table.scan().plan_files()]
    assert len(data_file_paths) == 3
    # Every append keeps the manifests of the earlier snapshots
    assert [len(snapshot.manifests(table.io)) for snapshot in table.metadata.snapshots] == [1, 2, 3]

    read_manifest = ManifestFile.fetch_manifest_entry
    with mock.patch.object(ManifestFile, "fetch_manifest_entry", autospec=True, side_effect=read_manifest) as mock_read:
        catalog.purge_table(test_table_identifier)

    assert mock_read.call_count == 3
    assert not any(table.io.new_input(path).exists() for path in data_file_paths)


def test_purge_encrypted_table_without_kms_client(
    catalog: Catalog, test_table_identifier: Identifier, example_table_metadata_v3_encrypted: dict[str, Any], tmp_path: Path
) -> None:
    metadata_location = tmp_path / "00000-encrypted.metadata.json"
    metadata_location.write_text(json.dumps(example_table_metadata_v3_encrypted))
    catalog.create_namespace(Catalog.namespace_from(test_table_identifier))
    catalog.register_table(test_table_identifier, str(metadata_location))

    with pytest.raises(ValueError, match="no key management client was provided"):
        catalog.purge_table(test_table_identifier)

    assert catalog.table_exists(test_table_identifier)


# List tables tests


def test_list_tables(
    catalog: Catalog, table_schema_nested: Schema, test_table_identifier: Identifier, another_table_identifier: Identifier
) -> None:
    namespace_1 = Catalog.namespace_from(test_table_identifier)
    namespace_2 = Catalog.namespace_from(another_table_identifier)
    catalog.create_namespace(namespace_1)
    catalog.create_namespace(namespace_2)
    catalog.create_table(test_table_identifier, table_schema_nested)
    catalog.create_table(another_table_identifier, table_schema_nested)
    identifier_list = catalog.list_tables(namespace_1)
    assert len(identifier_list) == 1
    assert test_table_identifier in identifier_list

    identifier_list = catalog.list_tables(namespace_2)
    assert len(identifier_list) == 1
    assert another_table_identifier in identifier_list


def test_list_tables_under_a_namespace(catalog: Catalog, table_schema_nested: Schema, test_table_identifier: Identifier) -> None:
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    catalog.create_table(test_table_identifier, table_schema_nested)
    new_namespace = ("new", "namespace")
    catalog.create_namespace(new_namespace)
    all_tables = catalog.list_tables(namespace=namespace)
    new_namespace_tables = catalog.list_tables(new_namespace)
    assert all_tables
    assert test_table_identifier in all_tables
    assert new_namespace_tables == []


def test_list_tables_when_missing_namespace(catalog: Catalog, test_namespace: Identifier) -> None:
    with pytest.raises(NoSuchNamespaceError):
        catalog.list_tables(test_namespace)


# Commit table tests
def test_commit_table(catalog: Catalog, table_schema_nested: Schema, test_table_identifier: Identifier) -> None:
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    table = catalog.create_table(test_table_identifier, table_schema_nested)
    last_updated_ms = table.metadata.last_updated_ms
    original_table_metadata_location = table.metadata_location
    original_table_last_updated_ms = table.metadata.last_updated_ms

    assert catalog._parse_metadata_version(table.metadata_location) == 0  # type: ignore[attr-defined]
    assert table.metadata.current_schema_id == 0

    transaction = table.transaction()
    update = transaction.update_schema()
    update.add_column(path="b", field_type=IntegerType())
    update.commit()
    transaction.commit_transaction()

    updated_table_metadata = table.metadata

    assert catalog._parse_metadata_version(table.metadata_location) == 1  # type: ignore[attr-defined]
    assert updated_table_metadata.current_schema_id == 1
    assert len(updated_table_metadata.schemas) == 2
    new_schema = next(schema for schema in updated_table_metadata.schemas if schema.schema_id == 1)
    assert new_schema
    assert new_schema == update._apply()
    assert new_schema.find_field("b").field_type == IntegerType()
    assert updated_table_metadata.last_updated_ms > last_updated_ms
    assert len(updated_table_metadata.metadata_log) == 1
    assert updated_table_metadata.metadata_log[0].metadata_file == original_table_metadata_location
    assert updated_table_metadata.metadata_log[0].timestamp_ms == original_table_last_updated_ms


def test_catalog_commit_table_applies_schema_updates(
    catalog: Catalog,
    table_schema_nested: Schema,
    test_table_identifier: Identifier,
) -> None:
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    table = catalog.create_table(test_table_identifier, table_schema_nested)

    new_schema = Schema(
        NestedField(1, "x", LongType()),
        NestedField(2, "y", LongType(), doc="comment"),
        NestedField(3, "z", LongType()),
        NestedField(4, "add", LongType()),
        schema_id=1,
    )

    response = table.catalog.commit_table(
        table,
        updates=(
            AddSchemaUpdate(schema=new_schema),
            SetCurrentSchemaUpdate(),
        ),
        requirements=(),
    )
    assert response.metadata.table_uuid == table.metadata.table_uuid
    assert len(response.metadata.schemas) == 2
    assert response.metadata.schemas[1] == new_schema
    assert response.metadata.current_schema_id == new_schema.schema_id


def test_concurrent_commit_table(catalog: Catalog, table_schema_nested: Schema, test_table_identifier: Identifier) -> None:
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    table_a = catalog.create_table(test_table_identifier, table_schema_nested)
    table_b = catalog.load_table(test_table_identifier)

    with table_a.update_schema() as update:
        update.add_column(path="b", field_type=IntegerType())

    # This one should fail since it already has been updated
    with (
        pytest.raises(CommitFailedException, match="Requirement failed: current schema id has changed: expected 0, found 1"),
        table_b.update_schema() as update,
    ):
        update.add_column(path="c", field_type=IntegerType())


def test_stale_update_spec_rejects_name_of_concurrently_added_column(
    catalog: Catalog, table_schema_simple: Schema, test_table_identifier: Identifier
) -> None:
    catalog.create_namespace(Catalog.namespace_from(test_table_identifier))
    stale_table = catalog.create_table(test_table_identifier, table_schema_simple)

    with catalog.load_table(test_table_identifier).update_schema() as update:
        update.add_column(path="bar_bucket", field_type=LongType())

    with (
        pytest.raises(ValueError, match="Cannot create partition with a name that exists in schema: bar_bucket"),
        stale_table.update_spec() as update,
    ):
        update.add_field("bar", BucketTransform(4), "bar_bucket")

    assert catalog.load_table(test_table_identifier).spec() == UNPARTITIONED_PARTITION_SPEC


def test_stale_update_schema_rejects_name_of_concurrently_added_partition_field(
    catalog: Catalog, table_schema_simple: Schema, test_table_identifier: Identifier
) -> None:
    catalog.create_namespace(Catalog.namespace_from(test_table_identifier))
    stale_table = catalog.create_table(test_table_identifier, table_schema_simple)

    with catalog.load_table(test_table_identifier).update_spec() as update:
        update.add_field("bar", BucketTransform(4), "bar_bucket")

    with (
        pytest.raises(ValueError, match="Cannot create partition with a name that exists in schema: bar_bucket"),
        stale_table.update_schema() as update,
    ):
        update.add_column(path="bar_bucket", field_type=LongType())

    assert catalog.load_table(test_table_identifier).schema() == table_schema_simple


def test_delete_metadata_multiple(catalog: Catalog, table_schema_nested: Schema, random_table_identifier: Identifier) -> None:
    namespace = Catalog.namespace_from(random_table_identifier)
    catalog.create_namespace(namespace)
    table = catalog.create_table(random_table_identifier, table_schema_nested)

    original_metadata_location = table.metadata_location

    for i in range(5):
        with table.transaction() as transaction, transaction.update_schema() as update:
            update.add_column(path=f"new_column_{i}", field_type=IntegerType())

    assert len(table.metadata.metadata_log) == 5
    assert os.path.exists(original_metadata_location[len("file://") :])

    # Set the max versions property to 2, and delete after commit
    new_property = {
        TableProperties.METADATA_PREVIOUS_VERSIONS_MAX: "2",
        TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED: "true",
    }

    with table.transaction() as transaction:
        transaction.set_properties(properties=new_property)

    # Verify that only the most recent metadata files are kept
    assert len(table.metadata.metadata_log) == 2
    updated_metadata_1, updated_metadata_2 = table.metadata.metadata_log

    # new metadata log was added, so earlier metadata logs are removed.
    with table.transaction() as transaction, transaction.update_schema() as update:
        update.add_column(path="new_column_x", field_type=IntegerType())

    assert len(table.metadata.metadata_log) == 2
    assert not os.path.exists(original_metadata_location[len("file://") :])
    assert not os.path.exists(updated_metadata_1.metadata_file[len("file://") :])
    assert os.path.exists(updated_metadata_2.metadata_file[len("file://") :])


def test_delete_metadata_already_removed_by_server_does_not_warn(
    catalog: Catalog, table_schema_nested: Schema, random_table_identifier: Identifier, caplog: pytest.LogCaptureFixture
) -> None:
    """A REST catalog server may remove old metadata files during the commit, before the client tries."""
    namespace = Catalog.namespace_from(random_table_identifier)
    catalog.create_namespace(namespace)
    table = catalog.create_table(
        random_table_identifier,
        table_schema_nested,
        properties={
            TableProperties.METADATA_PREVIOUS_VERSIONS_MAX: "2",
            TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED: "true",
        },
    )

    removed_by_server = 0
    with caplog.at_level(logging.WARNING, logger="pyiceberg.catalog"):
        for i in range(6):
            # With previous-versions-max=2, a commit on a full log drops the oldest entry.
            # Simulate the server deleting that file as part of the commit.
            if len(table.metadata.metadata_log) >= 2:
                oldest = table.metadata.metadata_log[0].metadata_file.replace("file://", "")
                os.remove(oldest)
                removed_by_server += 1

            with table.update_schema() as update:
                update.add_column(path=f"new_column_{i}", field_type=IntegerType())

    assert removed_by_server > 0
    assert "Failed to delete metadata file" not in caplog.text


def test_delete_files_still_warns_on_other_os_errors(caplog: pytest.LogCaptureFixture) -> None:
    class PermissionDeniedIO(FileIO):
        def new_input(self, location: str) -> InputFile:
            raise NotImplementedError

        def new_output(self, location: str) -> OutputFile:
            raise NotImplementedError

        def delete(self, location: str | InputFile | OutputFile) -> None:
            raise PermissionError(f"denied: {location}")

    with caplog.at_level(logging.WARNING, logger="pyiceberg.catalog"):
        delete_files(PermissionDeniedIO(), {"file:///warehouse/00000.metadata.json"}, "metadata")

    assert "Failed to delete metadata file file:///warehouse/00000.metadata.json" in caplog.text


# Table properties tests


def test_table_properties_int_value(catalog: Catalog, table_schema_simple: Schema, test_table_identifier: Identifier) -> None:
    # table properties can be set to int, but still serialized to string
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    property_with_int = {"property_name": 42}
    table = catalog.create_table(test_table_identifier, table_schema_simple, properties=property_with_int)
    assert isinstance(table.properties["property_name"], str)


def test_table_properties_raise_for_none_value(
    catalog: Catalog, table_schema_simple: Schema, test_table_identifier: Identifier
) -> None:
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    property_with_none = {"property_name": None}
    with pytest.raises(ValidationError) as exc_info:
        _ = catalog.create_table(test_table_identifier, table_schema_simple, properties=property_with_none)
    assert "None type is not a supported value in properties: property_name" in str(exc_info.value)


def test_remove_properties_already_removed_by_concurrent_commit(
    catalog: Catalog, table_schema_simple: Schema, test_table_identifier: Identifier
) -> None:
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    table = catalog.create_table(test_table_identifier, table_schema_simple, properties={"a": "1", "b": "2"})

    transaction = table.transaction().remove_properties("a", "b")
    catalog.load_table(test_table_identifier).transaction().remove_properties("a").commit_transaction()
    transaction.commit_transaction()

    assert catalog.load_table(test_table_identifier).properties == {}


def test_remove_unset_properties_writes_no_new_metadata(
    catalog: Catalog, table_schema_simple: Schema, test_table_identifier: Identifier
) -> None:
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    table = catalog.create_table(test_table_identifier, table_schema_simple, properties={"a": "1"})

    metadata_location = table.metadata_location
    table.transaction().remove_properties("missing", "also-missing").commit_transaction()

    loaded = catalog.load_table(test_table_identifier)
    assert loaded.properties == {"a": "1"}
    # Nothing was removed, so the staged metadata equals the current metadata and the
    # catalog must skip the commit instead of writing a metadata version that changes nothing
    assert loaded.metadata_location == metadata_location


def test_set_unchanged_properties_writes_no_new_metadata(
    catalog: Catalog, table_schema_simple: Schema, test_table_identifier: Identifier
) -> None:
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    table = catalog.create_table(test_table_identifier, table_schema_simple, properties={"a": "1"})

    metadata_location = table.metadata_location
    table.transaction().set_properties(a="1").commit_transaction()

    loaded = catalog.load_table(test_table_identifier)
    assert loaded.properties["a"] == "1"
    # The value is already set, so the staged metadata equals the current metadata and the
    # catalog must skip the commit instead of writing a metadata version that changes nothing
    assert loaded.metadata_location == metadata_location


# Append table


def test_append_table(catalog: Catalog, table_schema_simple: Schema, test_table_identifier: Identifier) -> None:
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    table = catalog.create_table(test_table_identifier, table_schema_simple)

    df = pa.Table.from_pydict(
        {
            "foo": ["a"],
            "bar": [1],
            "baz": [True],
        },
        schema=schema_to_pyarrow(table_schema_simple),
    )

    table.append(df)

    # new snapshot is written in APPEND mode
    assert len(table.metadata.snapshots) == 1
    assert table.metadata.snapshots[0].snapshot_id == table.metadata.current_snapshot_id
    assert table.metadata.snapshots[0].parent_snapshot_id is None
    assert table.metadata.snapshots[0].sequence_number == 1
    assert table.metadata.snapshots[0].summary is not None
    assert table.metadata.snapshots[0].summary.operation == Operation.APPEND
    assert table.metadata.snapshots[0].summary["added-data-files"] == "1"
    assert table.metadata.snapshots[0].summary["added-records"] == "1"
    assert table.metadata.snapshots[0].summary["total-data-files"] == "1"
    assert table.metadata.snapshots[0].summary["total-records"] == "1"
    assert len(table.metadata.metadata_log) == 1

    # read back the data
    assert df == table.scan().to_arrow()


# Expire snapshots


def test_expire_snapshots_with_nothing_to_expire_writes_no_new_metadata(
    catalog: Catalog, table_schema_simple: Schema, test_table_identifier: Identifier
) -> None:
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    table = catalog.create_table(test_table_identifier, table_schema_simple)
    df = pa.Table.from_pydict({"foo": ["a"], "bar": [1], "baz": [True]}, schema=schema_to_pyarrow(table_schema_simple))
    table.append(df)
    table.append(df)

    metadata_location = table.metadata_location
    metadata_log = table.metadata.metadata_log
    table.maintenance.expire_snapshots().older_than(datetime.now() - timedelta(days=5)).commit()
    table.maintenance.expire_snapshots().commit()

    loaded = catalog.load_table(test_table_identifier)
    # Nothing was expired, so the staged metadata equals the current metadata and the
    # catalog must skip the commit instead of writing a metadata version that changes nothing
    assert loaded.metadata_location == metadata_location
    assert loaded.metadata.metadata_log == metadata_log
    assert len(loaded.metadata.snapshots) == 2

    # Expiring a snapshot still commits
    first_snapshot_id = loaded.metadata.snapshots[0].snapshot_id
    loaded.maintenance.expire_snapshots().by_id(first_snapshot_id).commit()
    loaded = catalog.load_table(test_table_identifier)
    assert loaded.metadata_location != metadata_location
    assert [snapshot.snapshot_id for snapshot in loaded.metadata.snapshots] == [loaded.metadata.current_snapshot_id]


# Test writes
def test_table_writes_metadata_to_custom_location(
    catalog: Catalog,
    test_table_identifier: Identifier,
    table_schema_simple: Schema,
    warehouse: Path,
) -> None:
    namespace = Catalog.namespace_from(test_table_identifier)
    metadata_path = f"file://{warehouse}/custom/path"
    catalog.create_namespace(namespace)
    table = catalog.create_table(
        identifier=test_table_identifier,
        schema=table_schema_simple,
        properties={TableProperties.WRITE_METADATA_PATH: metadata_path},
    )
    df = pa.Table.from_pydict(
        {"foo": ["a"], "bar": [1], "baz": [True]},
        schema=schema_to_pyarrow(table_schema_simple),
    )
    table.append(df)
    snapshot = table.current_snapshot()
    assert snapshot is not None
    manifests = snapshot.manifests(table.io)
    location_provider = table.location_provider()

    assert location_provider.new_metadata_location("").startswith(metadata_path)
    assert manifests[0].manifest_path.startswith(metadata_path)
    assert table.location() != metadata_path
    assert table.metadata_location.startswith(metadata_path)


def test_table_writes_metadata_to_default_path(
    catalog: Catalog,
    test_table_identifier: Identifier,
    table_schema_simple: Schema,
    test_table_properties: dict[str, str],
) -> None:
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    table = catalog.create_table(
        identifier=test_table_identifier,
        schema=table_schema_simple,
        properties=test_table_properties,
    )
    metadata_path = f"{table.location()}/metadata"
    df = pa.Table.from_pydict(
        {"foo": ["a"], "bar": [1], "baz": [True]},
        schema=schema_to_pyarrow(table_schema_simple),
    )
    table.append(df)
    snapshot = table.current_snapshot()
    assert snapshot is not None
    manifests = snapshot.manifests(table.io)
    location_provider = table.location_provider()

    assert location_provider.new_metadata_location("").startswith(metadata_path)
    assert manifests[0].manifest_path.startswith(metadata_path)
    assert table.metadata_location.startswith(metadata_path)


def test_table_writes_metadata_without_existence_check(
    catalog: Catalog, test_table_identifier: Identifier, table_schema_simple: Schema, monkeypatch: pytest.MonkeyPatch
) -> None:
    def reject_existence_check(self: object) -> bool:
        raise PermissionError("existence check rejected by the storage")

    monkeypatch.setattr("pyiceberg.io.pyarrow.PyArrowFile.exists", reject_existence_check)
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    table = catalog.create_table(test_table_identifier, table_schema_simple)
    table.transaction().set_properties(a="1").commit_transaction()

    assert catalog.load_table(test_table_identifier).properties == {"a": "1"}


def test_table_metadata_writes_reflect_latest_path(
    catalog: Catalog,
    test_table_identifier: Identifier,
    table_schema_simple: Schema,
    warehouse: Path,
) -> None:
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    table = catalog.create_table(
        identifier=test_table_identifier,
        schema=table_schema_simple,
    )

    initial_metadata_path = f"{table.location()}/metadata"
    assert table.location_provider().new_metadata_location("metadata.json") == f"{initial_metadata_path}/metadata.json"

    # update table with new path for metadata
    new_metadata_path = f"file://{warehouse}/custom/path"
    table.transaction().set_properties({TableProperties.WRITE_METADATA_PATH: new_metadata_path}).commit_transaction()

    assert table.location_provider().new_metadata_location("metadata.json") == f"{new_metadata_path}/metadata.json"


def test_table_writes_gzip_metadata_when_compression_codec_is_set(
    catalog: Catalog,
    test_table_identifier: Identifier,
    table_schema_simple: Schema,
) -> None:
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    table = catalog.create_table(
        identifier=test_table_identifier,
        schema=table_schema_simple,
        properties={TableProperties.METADATA_COMPRESSION: "gzip"},
    )
    assert table.metadata_location.endswith(".gz.metadata.json")
    with table.io.new_input(table.metadata_location).open() as stream:
        assert stream.read(2) == b"\x1f\x8b"  # gzip magic number

    df = pa.Table.from_pydict(
        {"foo": ["a"], "bar": [1], "baz": [True]},
        schema=schema_to_pyarrow(table_schema_simple),
    )
    table.append(df)

    # a later commit keeps the codec, and the version is parsed from the gzip file name
    assert table.metadata_location.endswith(".gz.metadata.json")
    assert table.metadata_location.split("/")[-1].startswith("00001-")
    loaded_table = catalog.load_table(test_table_identifier)
    assert loaded_table.metadata_location == table.metadata_location
    assert loaded_table.metadata == table.metadata


def test_table_metadata_compression_codec_default_and_set_on_commit(
    catalog: Catalog,
    test_table_identifier: Identifier,
    table_schema_simple: Schema,
) -> None:
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    table = catalog.create_table(identifier=test_table_identifier, schema=table_schema_simple)
    assert table.metadata_location.endswith(".metadata.json")
    assert not table.metadata_location.endswith(".gz.metadata.json")

    # the codec set in a commit applies to the metadata file that the commit writes
    table.transaction().set_properties({TableProperties.METADATA_COMPRESSION: "gzip"}).commit_transaction()
    assert table.metadata_location.endswith(".gz.metadata.json")
    assert catalog.load_table(test_table_identifier).metadata_location == table.metadata_location


def test_table_metadata_invalid_compression_codec_raises(
    catalog: Catalog,
    test_table_identifier: Identifier,
    table_schema_simple: Schema,
) -> None:
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    with pytest.raises(ValueError, match="snappy"):
        catalog.create_table(
            identifier=test_table_identifier,
            schema=table_schema_simple,
            properties={TableProperties.METADATA_COMPRESSION: "snappy"},
        )
    assert not catalog.table_exists(test_table_identifier)

    table = catalog.create_table(identifier=test_table_identifier, schema=table_schema_simple)
    with pytest.raises(ValueError, match="snappy"):
        table.transaction().set_properties({TableProperties.METADATA_COMPRESSION: "snappy"}).commit_transaction()
    assert catalog.load_table(test_table_identifier).metadata_location == table.metadata_location


def test_table_metadata_legacy_invalid_compression_codec_on_commit(
    catalog: Catalog,
    test_table_identifier: Identifier,
    metadata_location: str,
    tmp_path: Path,
) -> None:
    # metadata registered with a codec this version rejects: commits without changes still work
    # the table location is local, so the commit that removes the codec can write its metadata file
    metadata = json.loads(Path(metadata_location).read_text())
    metadata["location"] = f"file://{tmp_path}/table"
    metadata.setdefault("properties", {})[TableProperties.METADATA_COMPRESSION] = "snappy"
    legacy_location = str(tmp_path / "table" / "metadata" / "00000-6c97e413-d51b-4538-ac70-12fe2a85cb83.metadata.json")
    Path(legacy_location).parent.mkdir(parents=True)
    Path(legacy_location).write_text(json.dumps(metadata))
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    table = catalog.register_table(test_table_identifier, legacy_location)

    table.transaction().set_properties({}).commit_transaction()
    assert table.metadata_location == legacy_location

    # a change writes new metadata, so the unsupported codec raises
    with pytest.raises(ValueError, match="snappy"):
        table.transaction().set_properties({"owner": "test"}).commit_transaction()
    assert catalog.load_table(test_table_identifier).metadata_location == legacy_location

    # removing the property writes new metadata with the default codec
    table.transaction().remove_properties(TableProperties.METADATA_COMPRESSION).commit_transaction()
    assert table.metadata_location != legacy_location
    assert table.metadata_location.endswith(".metadata.json")


def test_union_by_name_case_insensitive_duplicates(catalog: Catalog) -> None:
    catalog.create_namespace_if_not_exists("default")
    schema = Schema(NestedField(1, "ID", LongType(), required=False), NestedField(2, "id", LongType(), required=False))
    table = catalog.create_table("default.case_variants", schema=schema)
    # A case-insensitive union fails on the table's ID and id, and the table is left unchanged
    # An id-only schema adds nothing, so only the struct lookup can raise here
    id_only = Schema(NestedField(1, "id", LongType(), required=False))
    with (
        pytest.raises(ValueError, match="Cannot build lower case index: ID and id collide"),
        table.update_schema(case_sensitive=False) as update,
    ):
        update.union_by_name(id_only)
    assert catalog.load_table("default.case_variants").schema() == schema

    # The case-sensitive union matches id exactly and adds name
    incoming = Schema(NestedField(1, "id", LongType(), required=False), NestedField(2, "name", StringType(), required=False))
    with table.update_schema() as update:
        update.union_by_name(incoming)
    assert [field.name for field in catalog.load_table("default.case_variants").schema().fields] == ["ID", "id", "name"]

    # Without a collision, a case-insensitive union still matches the existing column
    single_schema = Schema(NestedField(1, "ID", LongType(), required=False))
    single = catalog.create_table("default.single", schema=single_schema)
    with single.update_schema(case_sensitive=False) as update:
        update.union_by_name(Schema(NestedField(1, "id", LongType(), required=False)))
    assert catalog.load_table("default.single").schema() == single_schema

    # The same collision inside a struct column fails the union, and the table is left unchanged
    profile = Schema(
        NestedField(2, "ID", LongType(), required=False),
        NestedField(3, "id", LongType(), required=False),
    ).as_struct()
    nested_schema = Schema(NestedField(1, "profile", profile, required=False))
    nested = catalog.create_table("default.nested_variants", schema=nested_schema)
    incoming_profile = Schema(NestedField(4, "id", LongType(), required=False)).as_struct()
    with (
        pytest.raises(ValueError, match="Cannot build lower case index: ID and id collide"),
        nested.update_schema(case_sensitive=False) as update,
    ):
        update.union_by_name(Schema(NestedField(1, "profile", incoming_profile, required=False)))
    assert catalog.load_table("default.nested_variants").schema() == nested_schema


def test_create_table_from_unsigned_arrow_schema(catalog: Catalog) -> None:
    # uint32 needs a long to hold all its values, also in a list, a struct or a map and as the values of a dictionary,
    # and uint64 values that fit a long are written as one.
    # The indices of a dictionary are not data, so a categorical with uint32 indices stays a string column.
    catalog.create_namespace("default")
    df = pa.table(
        {
            "u8": pa.array([1, 255], pa.uint8()),
            "u16": pa.array([1, 65535], pa.uint16()),
            "u32": pa.array([1, 2**32 - 1], pa.uint32()),
            "u64": pa.array([1, 2**63 - 1], pa.uint64()),
            "u32_dictionary": pa.DictionaryArray.from_arrays(pa.array([0, 1], pa.int8()), pa.array([1, 2**32 - 1], pa.uint32())),
            "u32_list": pa.array([[1], [2**32 - 1]], pa.list_(pa.uint32())),
            "u32_struct": pa.array([{"u": 1}, {"u": 2**32 - 1}], pa.struct([("u", pa.uint32())])),
            "u32_map": pa.array([[(1, 1)], [(2**32 - 1, 2**32 - 1)]], pa.map_(pa.uint32(), pa.uint32())),
            "category": pa.DictionaryArray.from_arrays(pa.array([0, 1], pa.uint32()), pa.array(["a", "b"])),
        }
    )
    table = catalog.create_table("default.unsigned", schema=df.schema)
    expected_types = {
        "u8": IntegerType(),
        "u16": IntegerType(),
        "u32": LongType(),
        "u64": LongType(),
        "u32_dictionary": LongType(),
        "u32_list.element": LongType(),
        "u32_struct.u": LongType(),
        "u32_map.key": LongType(),
        "u32_map.value": LongType(),
        "category": StringType(),
    }
    assert {column: table.schema().find_type(column) for column in expected_types} == expected_types

    table.append(df)

    # Every integer column is stored as a plain signed integer, without an unsigned annotation
    (task,) = table.scan().plan_files()
    with table.io.new_input(task.file.file_path).open() as stream:
        parquet_schema = pq.read_metadata(stream).schema
    assert {column.path: (column.physical_type, column.logical_type.type) for column in parquet_schema} == {
        "u8": ("INT32", "NONE"),
        "u16": ("INT32", "NONE"),
        "u32": ("INT64", "NONE"),
        "u64": ("INT64", "NONE"),
        "u32_dictionary": ("INT64", "NONE"),
        "u32_list.list.element": ("INT64", "NONE"),
        "u32_struct.u": ("INT64", "NONE"),
        "u32_map.key_value.key": ("INT64", "NONE"),
        "u32_map.key_value.value": ("INT64", "NONE"),
        "category": ("BYTE_ARRAY", "STRING"),
    }
    assert table.scan().to_arrow().to_pylist() == df.to_pylist()


def test_write_unsigned_input_that_does_not_fit_is_rejected(catalog: Catalog) -> None:
    # uint64 values that fit a long are appended, a value above 2**63 - 1 overflows the checked cast,
    # and uint32 data needs a long column. The table is partitioned by another column, so x reaches the cast.
    catalog.create_namespace("default")
    cases: list[tuple[IntegerType | LongType, pa.Array, pa.Array, str]] = [
        (LongType(), pa.array([1], pa.uint64()), pa.array([2, 2**64 - 1], pa.uint64()), "not in range"),
        (IntegerType(), pa.array([1], pa.int32()), pa.array([2, 3], pa.uint32()), "Mismatch in fields"),
    ]
    for iceberg_type, fits, does_not_fit, message in cases:
        identifier = f"default.{does_not_fit.type}"
        table = catalog.create_table(
            identifier,
            schema=Schema(NestedField(1, "p", IntegerType(), required=False), NestedField(2, "x", iceberg_type, required=False)),
            partition_spec=PartitionSpec(PartitionField(1, 1000, IdentityTransform(), "p")),
        )
        table.append(pa.table({"p": pa.array([1], pa.int32()), "x": fits}))
        df = pa.table({"p": pa.array([1, 1], pa.int32()), "x": does_not_fit})
        with pytest.raises(ValueError, match=message):
            table.append(df)
        with pytest.raises(ValueError, match=message):
            table.overwrite(df)
        with pytest.raises(ValueError, match=message):
            table.dynamic_partition_overwrite(df)
        with pytest.raises(ValueError, match=message):
            table.upsert(df, join_cols=["x"])
        table = catalog.load_table(identifier)
        assert len(table.snapshots()) == 1
        assert table.scan().to_arrow().to_pylist() == [{"p": 1, "x": 1}]


def test_union_by_name_promotes_int_column_to_long_for_uint32(catalog: Catalog) -> None:
    # Tables created from uint32 data by earlier versions have int columns, which union_by_name promotes to long
    catalog.create_namespace("default")
    table = catalog.create_table(
        "default.counts",
        schema=pa.schema([("n", pa.int32()), ("ns", pa.list_(pa.int32())), ("m", pa.map_(pa.int32(), pa.string()))]),
    )
    with table.update_schema() as update:
        update.union_by_name(pa.schema([("n", pa.uint32()), ("ns", pa.list_(pa.uint32()))]))
    assert {column: table.schema().find_type(column) for column in ("n", "ns.element", "m.key")} == {
        "n": LongType(),
        "ns.element": LongType(),
        "m.key": IntegerType(),
    }

    table.append(pa.table({"n": pa.array([2**32 - 1], pa.uint32()), "ns": pa.array([[2**32 - 1]], pa.list_(pa.uint32()))}))
    assert table.scan().to_arrow().to_pylist() == [{"n": 2**32 - 1, "ns": [2**32 - 1], "m": None}]

    # A map key cannot be promoted, so uint32 keys have to be cast to int32 before a write
    with pytest.raises(ValueError, match="Cannot update map keys"), table.update_schema() as update:
        update.union_by_name(pa.schema([("m", pa.map_(pa.uint32(), pa.string()))]))


@pytest.mark.parametrize("with_field_ids", [False, True], ids=["name-mapping", "field-ids"])
def test_add_files_with_unsigned_integer_columns(catalog: Catalog, tmp_path: Path, with_field_ids: bool) -> None:
    # Files written by other tools can store unsigned integers: uint32 and uint64 go under long columns, uint16 under an
    # int column. They are read as signed integers and can be rewritten and promoted.
    catalog.create_namespace("default")
    table = catalog.create_table(
        "default.unsigned_files",
        schema=Schema(
            NestedField(1, "id", LongType(), required=False),
            NestedField(2, "u16", IntegerType(), required=False),
            NestedField(3, "u32", LongType(), required=False),
            NestedField(4, "u64", LongType(), required=False),
        ),
    )
    fields = [
        pa.field("id", pa.int64()),
        pa.field("u16", pa.uint16()),
        pa.field("u32", pa.uint32()),
        pa.field("u64", pa.uint64()),
    ]
    if with_field_ids:
        fields = [field.with_metadata({"PARQUET:field_id": str(field_id)}) for field_id, field in enumerate(fields, start=1)]
    file_path = f"{tmp_path}/unsigned.parquet"
    data = {"id": [1, 2, 3], "u16": [1, 2, 2**16 - 1], "u32": [1, 2, 2**32 - 1], "u64": [1, 2, 2**63 - 1]}
    pq.write_table(pa.table(data, schema=pa.schema(fields)), file_path)
    assert [str(column.logical_type) for column in pq.read_metadata(file_path).schema] == [
        "None",
        "Int(bitWidth=16, isSigned=false)",
        "Int(bitWidth=32, isSigned=false)",
        "Int(bitWidth=64, isSigned=false)",
    ]
    table.add_files([file_path])

    rows = [
        {"id": 1, "u16": 1, "u32": 1, "u64": 1},
        {"id": 2, "u16": 2, "u32": 2, "u64": 2},
        {"id": 3, "u16": 2**16 - 1, "u32": 2**32 - 1, "u64": 2**63 - 1},
    ]
    result = table.scan().to_arrow()
    assert [result.schema.field(name).type for name in ("u16", "u32", "u64")] == [pa.int32(), pa.int64(), pa.int64()]
    assert result.to_pylist() == rows
    assert table.scan(row_filter="u32 = 2").to_arrow().to_pylist() == rows[1:2]
    assert table.scan(selected_fields=("id",)).to_arrow().to_pylist() == [{"id": 1}, {"id": 2}, {"id": 3}]

    table.delete("id = 1")
    assert table.scan().to_arrow().to_pylist() == rows[1:]

    with table.update_schema() as update:
        update.update_column("u16", LongType())
    result = table.scan().to_arrow()
    assert result.schema.field("u16").type == pa.int64()
    assert result.to_pylist() == rows[1:]


def test_transaction_writes_manifests_to_staged_metadata_path(
    catalog: Catalog,
    test_table_identifier: Identifier,
    table_schema_simple: Schema,
    warehouse: Path,
) -> None:
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    table = catalog.create_table(identifier=test_table_identifier, schema=table_schema_simple)
    metadata_path = f"file://{warehouse}/custom/path"
    df = pa.Table.from_pydict(
        {"foo": ["a"], "bar": [1], "baz": [True]},
        schema=schema_to_pyarrow(table_schema_simple),
    )

    with table.transaction() as txn:
        txn.set_properties({TableProperties.WRITE_METADATA_PATH: metadata_path})
        txn.append(df)

    snapshot = table.current_snapshot()
    assert snapshot is not None
    assert snapshot.manifest_list.startswith(metadata_path)
    assert all(manifest.manifest_path.startswith(metadata_path) for manifest in snapshot.manifests(table.io))
    assert table.metadata_location.startswith(metadata_path)


@pytest.mark.parametrize("format_version", [1, 2])
def test_write_and_evolve(catalog: Catalog, format_version: int) -> None:
    identifier = f"default.arrow_write_data_and_evolve_schema_v{format_version}"

    with contextlib.suppress(NamespaceAlreadyExistsError):
        catalog.create_namespace("default")

    with contextlib.suppress(NoSuchTableError):
        catalog.drop_table(identifier=identifier)

    pa_table = pa.Table.from_pydict(
        {
            "foo": ["a", None, "z"],
        },
        schema=pa.schema([pa.field("foo", pa.large_string(), nullable=True)]),
    )

    tbl = catalog.create_table(identifier=identifier, schema=pa_table.schema, properties={"format-version": str(format_version)})

    pa_table_with_column = pa.Table.from_pydict(
        {
            "foo": ["a", None, "z"],
            "bar": [19, None, 25],
        },
        schema=pa.schema(
            [
                pa.field("foo", pa.large_string(), nullable=True),
                pa.field("bar", pa.int32(), nullable=True),
            ]
        ),
    )

    with tbl.transaction() as txn:
        with txn.update_schema() as schema_txn:
            schema_txn.union_by_name(pa_table_with_column.schema)

        txn.append(pa_table_with_column)
        txn.overwrite(pa_table_with_column)
        txn.delete("foo = 'a'")


# Merge manifests
@pytest.mark.parametrize("format_version", [1, 2])
def test_merge_manifests_local_file_system(catalog: Catalog, arrow_table_with_null: pa.Table, format_version: int) -> None:
    # To catch manifest file name collision bug during merge:
    # https://github.com/apache/iceberg-python/pull/363#discussion_r1660691918
    catalog.create_namespace_if_not_exists("default")
    with contextlib.suppress(NoSuchTableError):
        catalog.drop_table("default.test_merge_manifest")
    tbl = catalog.create_table(
        "default.test_merge_manifest",
        arrow_table_with_null.schema,
        properties={
            "commit.manifest-merge.enabled": "true",
            "commit.manifest.min-count-to-merge": "2",
            "format-version": format_version,
        },
    )

    for _ in range(5):
        tbl.append(arrow_table_with_null)

    assert len(tbl.scan().to_arrow()) == 5 * len(arrow_table_with_null)
    current_snapshot = tbl.current_snapshot()
    assert current_snapshot
    manifests = current_snapshot.manifests(tbl.io)
    assert len(manifests) == 1


# Add column to table


def test_add_column(catalog: Catalog, table_schema_simple: Schema, random_table_identifier: Identifier) -> None:
    namespace = Catalog.namespace_from(random_table_identifier)
    catalog.create_namespace(namespace)
    table = catalog.create_table(random_table_identifier, table_schema_simple)
    table.update_schema().add_column(path="new_column1", field_type=IntegerType()).commit()
    assert table.schema() == Schema(
        NestedField(field_id=1, name="foo", field_type=StringType(), required=False),
        NestedField(field_id=2, name="bar", field_type=IntegerType(), required=True),
        NestedField(field_id=3, name="baz", field_type=BooleanType(), required=False),
        NestedField(field_id=4, name="new_column1", field_type=IntegerType(), required=False),
        schema_id=1,
        identifier_field_ids=[2],
    )
    assert table.schema().schema_id == 1

    transaction = table.transaction()
    transaction.update_schema().add_column(path="new_column2", field_type=IntegerType(), doc="doc").commit()
    transaction.commit_transaction()

    assert table.schema() == Schema(
        NestedField(field_id=1, name="foo", field_type=StringType(), required=False),
        NestedField(field_id=2, name="bar", field_type=IntegerType(), required=True),
        NestedField(field_id=3, name="baz", field_type=BooleanType(), required=False),
        NestedField(field_id=4, name="new_column1", field_type=IntegerType(), required=False),
        NestedField(field_id=5, name="new_column2", field_type=IntegerType(), required=False, doc="doc"),
        identifier_field_ids=[2],
    )
    assert table.schema().schema_id == 2


def test_add_column_with_statement(catalog: Catalog, table_schema_simple: Schema, random_table_identifier: Identifier) -> None:
    namespace = Catalog.namespace_from(random_table_identifier)
    catalog.create_namespace(namespace)
    table = catalog.create_table(random_table_identifier, table_schema_simple)

    with table.update_schema() as tx:
        tx.add_column(path="new_column1", field_type=IntegerType())

    assert table.schema() == Schema(
        NestedField(field_id=1, name="foo", field_type=StringType(), required=False),
        NestedField(field_id=2, name="bar", field_type=IntegerType(), required=True),
        NestedField(field_id=3, name="baz", field_type=BooleanType(), required=False),
        NestedField(field_id=4, name="new_column1", field_type=IntegerType(), required=False),
        identifier_field_ids=[2],
    )
    assert table.schema().schema_id == 1

    with table.transaction() as tx:
        tx.update_schema().add_column(path="new_column2", field_type=IntegerType(), doc="doc").commit()

    assert table.schema() == Schema(
        NestedField(field_id=1, name="foo", field_type=StringType(), required=False),
        NestedField(field_id=2, name="bar", field_type=IntegerType(), required=True),
        NestedField(field_id=3, name="baz", field_type=BooleanType(), required=False),
        NestedField(field_id=4, name="new_column1", field_type=IntegerType(), required=False),
        NestedField(field_id=5, name="new_column2", field_type=IntegerType(), required=False, doc="doc"),
        identifier_field_ids=[2],
    )
    assert table.schema().schema_id == 2


def test_update_schema_with_statement_does_not_commit_on_exception(
    catalog: Catalog, table_schema_simple: Schema, random_table_identifier: Identifier
) -> None:
    namespace = Catalog.namespace_from(random_table_identifier)
    catalog.create_namespace(namespace)
    table = catalog.create_table(random_table_identifier, table_schema_simple)

    with pytest.raises(ValueError), table.update_schema() as tx:
        tx.add_column(path="should_not_commit", field_type=IntegerType())
        int("boom")

    assert table.schema() == table_schema_simple
    assert table.schema().schema_id == 0

    reloaded = catalog.load_table(random_table_identifier)
    assert reloaded.schema() == table_schema_simple
    assert reloaded.schema().schema_id == 0


# Namespace tests


def test_create_namespace(catalog: Catalog, test_namespace: Identifier, test_table_properties: dict[str, str]) -> None:
    catalog.create_namespace(test_namespace, test_table_properties)
    assert catalog.namespace_exists(test_namespace)
    assert (Catalog.identifier_to_tuple(test_namespace)[:1]) in catalog.list_namespaces()
    assert test_table_properties == catalog.load_namespace_properties(test_namespace)


def test_create_namespace_raises_error_on_existing_namespace(
    catalog: Catalog, test_namespace: Identifier, test_table_properties: dict[str, str]
) -> None:
    catalog.create_namespace(test_namespace, test_table_properties)
    with pytest.raises(NamespaceAlreadyExistsError):
        catalog.create_namespace(test_namespace, test_table_properties)


def test_create_namespace_if_not_exists(catalog: Catalog, database_name: str) -> None:
    catalog.create_namespace(database_name)
    assert (database_name,) in catalog.list_namespaces()
    catalog.create_namespace_if_not_exists(database_name)
    assert (database_name,) in catalog.list_namespaces()


def test_create_namespaces_sharing_same_prefix(catalog: Catalog, test_namespace: Identifier) -> None:
    child_namespace = (*test_namespace, "child")
    # Parent first
    catalog.create_namespace(test_namespace)
    # Then child
    catalog.create_namespace(child_namespace)


def test_create_namespace_with_comment_and_location(catalog: Catalog, test_namespace: Identifier) -> None:
    test_location = "/test/location"
    test_properties = {
        "comment": "this is a test description",
        "location": test_location,
    }
    catalog.create_namespace(namespace=test_namespace, properties=test_properties)
    loaded_database_list = catalog.list_namespaces()
    assert Catalog.identifier_to_tuple(test_namespace)[:1] in loaded_database_list
    properties = catalog.load_namespace_properties(test_namespace)
    assert properties["comment"] == "this is a test description"
    assert properties["location"] == test_location


@pytest.mark.filterwarnings("ignore")
def test_create_namespace_with_null_properties(catalog: Catalog, test_namespace: Identifier) -> None:
    with pytest.raises(IntegrityError):
        catalog.create_namespace(namespace=test_namespace, properties={None: "value"})  # type: ignore

    with pytest.raises(IntegrityError):
        catalog.create_namespace(namespace=test_namespace, properties={"key": None})


@pytest.mark.parametrize("empty_namespace", ["", (), ("",), ("", ""), " ", (" ",)])
def test_create_namespace_with_empty_identifier(catalog: Catalog, empty_namespace: Any) -> None:
    with pytest.raises(NoSuchNamespaceError):
        catalog.create_namespace(empty_namespace)


# Get namespace tests


def test_get_namespace_metadata_raises_error_when_namespace_does_not_exist(catalog: Catalog, test_namespace: Identifier) -> None:
    namespace = ".".join(test_namespace)
    with pytest.raises(NoSuchNamespaceError, match=f"Namespace {namespace} does not exists"):
        catalog.load_namespace_properties(test_namespace)


def test_namespace_exists(catalog: Catalog) -> None:
    for ns in [("db1",), ("db1", "ns1"), ("db2", "ns1"), ("db3", "ns1", "ns2")]:
        catalog.create_namespace(ns)
        assert catalog.namespace_exists(ns)

    # `db2` exists because `db2.ns1` exists
    assert catalog.namespace_exists("db2")
    # `db3.ns1` exists because `db3.ns1.ns2` exists
    assert catalog.namespace_exists("db3.ns1")
    # make sure '_' is escaped in the query
    assert not catalog.namespace_exists("db_")
    # make sure '%' is escaped in the query
    assert not catalog.namespace_exists("db%")
    # namespaces are case-sensitive, also when matching a parent namespace
    assert not catalog.namespace_exists("DB2")
    assert not catalog.namespace_exists("db3.NS1")


def test_parent_namespace_match_is_case_sensitive(catalog: Catalog, table_schema_simple: Schema) -> None:
    # https://github.com/apache/iceberg-python/issues/4163: with only `sales.eu`, `SALES` must not be treated as existing
    catalog.create_namespace(("sales", "eu"))
    catalog.create_table(("sales", "eu", "orders"), table_schema_simple)

    with pytest.raises(NoSuchNamespaceError):
        catalog.create_table(("SALES", "orders"), table_schema_simple)

    catalog.create_namespace("SALES")
    assert catalog.namespace_exists("SALES")
    assert catalog.namespace_exists("sales")


# Namespace properties


def test_load_namespace_properties(catalog: Catalog, test_namespace: Identifier) -> None:
    warehouse_location = "/test/location"
    test_properties = {
        "comment": "this is a test description",
        "location": f"{warehouse_location}/{test_namespace}",
        "test_property1": "1",
        "test_property2": "2",
        "test_property3": "3",
    }

    catalog.create_namespace(test_namespace, test_properties)
    listed_properties = catalog.load_namespace_properties(test_namespace)
    for k, v in listed_properties.items():
        assert k in test_properties
        assert v == test_properties[k]


def test_load_namespace_properties_non_existing_namespace(catalog: Catalog) -> None:
    with pytest.raises(NoSuchNamespaceError):
        catalog.load_namespace_properties("does_not_exist")


def test_load_empty_namespace_properties(catalog: Catalog, test_namespace: Identifier) -> None:
    catalog.create_namespace(test_namespace)
    listed_properties = catalog.load_namespace_properties(test_namespace)
    assert listed_properties == {}


# List namespaces tests


def test_list_namespaces(catalog: Catalog) -> None:
    namespace_list = ["db", "db.ns1", "db.ns1.ns2", "db.ns2", "db2", "db2.ns1", "db%"]
    for namespace in namespace_list:
        if not catalog.namespace_exists(namespace):
            catalog.create_namespace(namespace)

    ns_list = catalog.list_namespaces()
    for ns in [("db",), ("db%",), ("db2",)]:
        assert ns in ns_list

    ns_list = catalog.list_namespaces("db")
    assert sorted(ns_list) == [("db", "ns1"), ("db", "ns2")]

    ns_list = catalog.list_namespaces("db.ns1")
    assert sorted(ns_list) == [("db", "ns1", "ns2")]

    ns_list = catalog.list_namespaces("db.ns1.ns2")
    assert len(ns_list) == 0


def test_list_namespaces_fuzzy_match(catalog: Catalog) -> None:
    namespace_list = ["db.ns1", "db.ns1.ns2", "db.ns2", "db.ns1X.ns3", "db_.ns1.ns2", "db2.ns1.ns2"]
    for namespace in namespace_list:
        if not catalog.namespace_exists(namespace):
            catalog.create_namespace(namespace)

    assert catalog.list_namespaces("db.ns1") == [("db", "ns1", "ns2")]

    assert catalog.list_namespaces("db_.ns1") == [("db_", "ns1", "ns2")]


def test_list_namespaces_normalizes_parent_whitespace(catalog: Catalog) -> None:
    for namespace in ("sales", "sales.daily", "sales.daily.hourly", "sales_other", "sales_other.child"):
        catalog.create_namespace(namespace)

    for parent in (" sales ", (" sales ",)):
        assert catalog.list_namespaces(parent) == [("sales", "daily")]

    for nested_parent in ("sales. daily ", (" sales ", " daily ")):
        assert catalog.list_namespaces(nested_parent) == [("sales", "daily", "hourly")]

    root_namespaces = [("sales",), ("sales_other",)]
    assert sorted(catalog.list_namespaces()) == root_namespaces
    assert sorted(catalog.list_namespaces(())) == root_namespaces
    assert catalog.list_namespaces("") == []

    for invalid_parent in (" ", (" ",)):
        with pytest.raises(NoSuchNamespaceError, match="only whitespace"):
            catalog.list_namespaces(invalid_parent)


def test_list_non_existing_namespaces(catalog: Catalog) -> None:
    with pytest.raises(NoSuchNamespaceError):
        catalog.list_namespaces("does_not_exist")


# Update namespace properties tests


def test_update_namespace_properties(catalog: Catalog, test_namespace: Identifier) -> None:
    warehouse_location = "/test/location"
    test_properties = {
        "comment": "this is a test description",
        "location": f"{warehouse_location}/{test_namespace}",
        "test_property1": "1",
        "test_property2": "2",
        "test_property3": "3",
    }
    removals = {"test_property1", "test_property2", "test_property3", "should_not_removed"}
    updates = {"test_property4": "4", "test_property5": "5", "comment": "updated test description"}
    catalog.create_namespace(test_namespace, test_properties)
    update_report = catalog.update_namespace_properties(test_namespace, removals, updates)
    for k in updates:
        assert k in update_report.updated
    for k in removals:
        if k == "should_not_removed":
            assert k in update_report.missing
        else:
            assert k in update_report.removed
    assert catalog.load_namespace_properties(test_namespace) == {
        "comment": "updated test description",
        "test_property4": "4",
        "test_property5": "5",
        "location": f"{warehouse_location}/{test_namespace}",
    }


def test_update_namespace_properties_removes_all_properties(catalog: Catalog, test_namespace: Identifier) -> None:
    catalog.create_namespace(test_namespace, {"comment": "this is a test description"})
    update_report = catalog.update_namespace_properties(test_namespace, removals={"comment"})
    assert update_report.removed == ["comment"]
    assert catalog.namespace_exists(test_namespace)
    assert test_namespace in catalog.list_namespaces(test_namespace[:-1])
    assert catalog.load_namespace_properties(test_namespace) == {}


def test_namespace_rejects_reserved_exists_property(catalog: Catalog, test_namespace: Identifier) -> None:
    with pytest.raises(ValueError, match="Cannot set reserved property: exists"):
        catalog.create_namespace(test_namespace, {"exists": "false"})
    assert not catalog.namespace_exists(test_namespace)

    catalog.create_namespace(test_namespace, {"comment": "this is a test description"})
    with pytest.raises(ValueError, match="Cannot set reserved property: exists"):
        catalog.update_namespace_properties(test_namespace, updates={"exists": "false"})

    update_report = catalog.update_namespace_properties(test_namespace, removals={"exists", "comment"})
    assert update_report.removed == ["comment"]
    assert update_report.missing == ["exists"]
    assert catalog.namespace_exists(test_namespace)
    assert catalog.load_namespace_properties(test_namespace) == {}


def test_update_namespace_metadata_raises_error_when_namespace_does_not_exist(
    catalog: Catalog, test_namespace: Identifier, test_table_properties: dict[str, str]
) -> None:
    namespace = ".".join(test_namespace)
    with pytest.raises(NoSuchNamespaceError, match=f"Namespace {namespace} does not exists"):
        catalog.update_namespace_properties(test_namespace, updates=test_table_properties)


def test_update_namespace_metadata(catalog: Catalog, test_namespace: Identifier, test_table_properties: dict[str, str]) -> None:
    catalog.create_namespace(test_namespace, test_table_properties)
    new_metadata = {"key3": "value3", "key4": "value4"}
    summary = catalog.update_namespace_properties(test_namespace, updates=new_metadata)
    assert catalog.namespace_exists(test_namespace)
    assert new_metadata.items() <= catalog.load_namespace_properties(test_namespace).items()
    assert summary.removed == []
    assert sorted(summary.updated) == ["key3", "key4"]
    assert summary.missing == []


def test_update_namespace_metadata_removals(
    catalog: Catalog, test_namespace: Identifier, test_table_properties: dict[str, str]
) -> None:
    catalog.create_namespace(test_namespace, test_table_properties)
    new_metadata = {"key3": "value3", "key4": "value4"}
    remove_metadata = {"key1"}
    summary = catalog.update_namespace_properties(test_namespace, remove_metadata, new_metadata)
    assert catalog.namespace_exists(test_namespace)
    assert new_metadata.items() <= catalog.load_namespace_properties(test_namespace).items()
    assert remove_metadata.isdisjoint(catalog.load_namespace_properties(test_namespace).keys())
    assert summary.removed == ["key1"]
    assert sorted(summary.updated) == ["key3", "key4"]
    assert summary.missing == []


# Drop namespace tests


def test_drop_namespace(catalog: Catalog, table_schema_nested: Schema, test_table_identifier: Identifier) -> None:
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    assert catalog.namespace_exists(namespace)
    catalog.create_table(test_table_identifier, table_schema_nested)
    with pytest.raises(NamespaceNotEmptyError):
        catalog.drop_namespace(namespace)
    catalog.drop_table(test_table_identifier)
    catalog.drop_namespace(namespace)
    assert not catalog.namespace_exists(namespace)


def test_drop_namespace_raises_error_when_namespace_does_not_exist(catalog: Catalog) -> None:
    with pytest.raises(NoSuchNamespaceError):
        catalog.drop_namespace("does_not_exist")


def test_drop_namespace_raises_error_when_namespace_not_empty(
    catalog: Catalog, table_schema_nested: Schema, test_table_identifier: Identifier
) -> None:
    namespace = Catalog.namespace_from(test_table_identifier)
    catalog.create_namespace(namespace)
    catalog.create_table(test_table_identifier, table_schema_nested)
    with pytest.raises(NamespaceNotEmptyError, match=f"Namespace {'.'.join(namespace)} is not empty"):
        catalog.drop_namespace(namespace)


def test_drop_namespace_raises_error_when_namespace_has_child_namespaces(catalog: Catalog, test_namespace: Identifier) -> None:
    child_namespace = (*test_namespace, "child")
    catalog.create_namespace(test_namespace)
    catalog.create_namespace(child_namespace)
    with pytest.raises(NamespaceNotEmptyError, match=f"Namespace {'.'.join(test_namespace)} is not empty. 1 namespaces exist."):
        catalog.drop_namespace(test_namespace)
    assert catalog.namespace_exists(test_namespace)
    assert catalog.namespace_exists(child_namespace)
    catalog.drop_namespace(child_namespace)
    catalog.drop_namespace(test_namespace)
    assert not catalog.namespace_exists(test_namespace)


# RecordBatchReader streaming append/overwrite tests
#
# Streaming writes accept a pa.RecordBatchReader and microbatch it into target-sized
# Parquet files instead of materialising the full Arrow Table in memory. Tracks
# https://github.com/apache/iceberg-python/issues/2152.


def _simple_arrow_table() -> pa.Table:
    return pa.Table.from_pydict(
        {"foo": ["a", None, "z"]},
        schema=pa.schema([pa.field("foo", pa.large_string(), nullable=True)]),
    )


def _simple_record_batch_reader(num_batches: int = 3) -> tuple[pa.RecordBatchReader, int]:
    """Build an N-batch reader of the simple schema. Returns (reader, total_rows)."""
    pa_table = _simple_arrow_table()
    batches = pa_table.to_batches() * num_batches
    reader = pa.RecordBatchReader.from_batches(pa_table.schema, iter(batches))
    return reader, sum(b.num_rows for b in batches)


def test_append_record_batch_reader(catalog: Catalog) -> None:
    catalog.create_namespace("default")
    identifier = f"default.append_record_batch_reader_{catalog.name}"
    reader, total_rows = _simple_record_batch_reader(num_batches=3)
    tbl = catalog.create_table(identifier=identifier, schema=reader.schema)

    tbl.append(reader)

    assert len(tbl.scan().to_arrow()) == total_rows


def test_append_record_batch_reader_microbatched(catalog: Catalog) -> None:
    """A reader bigger than the per-file target produces multiple Parquet files
    in a single snapshot — verifying the byte-budget microbatching path."""
    catalog.create_namespace("default")
    identifier = f"default.append_record_batch_reader_microbatch_{catalog.name}"
    reader, total_rows = _simple_record_batch_reader(num_batches=8)
    # Force every batch to roll a new file by setting an absurdly small target size.
    tbl = catalog.create_table(
        identifier=identifier,
        schema=reader.schema,
        properties={TableProperties.WRITE_TARGET_FILE_SIZE_BYTES: "1"},
    )

    tbl.append(reader)

    snapshot = tbl.metadata.current_snapshot()
    assert snapshot is not None
    assert snapshot.summary is not None
    added_files = snapshot.summary["added-data-files"]
    assert added_files is not None and int(added_files) > 1, snapshot.summary
    assert len(tbl.scan().to_arrow()) == total_rows


def test_append_record_batch_reader_empty(catalog: Catalog) -> None:
    catalog.create_namespace("default")
    identifier = f"default.append_record_batch_reader_empty_{catalog.name}"
    schema = _simple_arrow_table().schema
    reader = pa.RecordBatchReader.from_batches(schema, iter([]))
    tbl = catalog.create_table(identifier=identifier, schema=schema)

    tbl.append(reader)

    assert len(tbl.scan().to_arrow()) == 0


def test_overwrite_record_batch_reader(catalog: Catalog) -> None:
    catalog.create_namespace("default")
    identifier = f"default.overwrite_record_batch_reader_{catalog.name}"
    pa_table = _simple_arrow_table()
    tbl = catalog.create_table(identifier=identifier, schema=pa_table.schema)
    tbl.append(pa_table)
    assert len(tbl.scan().to_arrow()) == pa_table.num_rows

    reader, total_rows = _simple_record_batch_reader(num_batches=2)
    tbl.overwrite(reader)

    assert len(tbl.scan().to_arrow()) == total_rows


def test_delete_and_overwrite_filter_with_null(catalog: Catalog) -> None:
    catalog.create_namespace("default")
    pa_table = pa.table({"x": [1, 2, 3], "p": [1, 2, 2], "v": [None, None, "c"]})
    filters = [
        # A null v makes the second branch null for x=2, which matches neither branch
        "(p == 1 AND v IS NULL) OR (p == 2 AND v == 'c')",
        # A null v leaves the filter true for x=1
        "p == 1 OR v == 'c'",
        "v != 'c'",
        "NOT (v == 'c')",
    ]
    for i, row_filter in enumerate(filters):
        tbl = catalog.create_table(identifier=f"default.delete_filter_with_null_{i}_{catalog.name}", schema=pa_table.schema)
        tbl.append(pa_table)
        matched = set(tbl.scan(row_filter=row_filter).to_arrow()["x"].to_pylist())
        expected = sorted({1, 2, 3} - matched)

        tbl.delete(row_filter)
        assert sorted(tbl.scan().to_arrow()["x"].to_pylist()) == expected, row_filter

        tbl.overwrite(pa_table, overwrite_filter="x > 0")
        tbl.overwrite(pa_table.slice(0, 0), overwrite_filter=row_filter)
        assert sorted(tbl.scan().to_arrow()["x"].to_pylist()) == expected, row_filter


def test_delete_and_overwrite_filter_with_nan(catalog: Catalog) -> None:
    catalog.create_namespace("default")
    nan = float("nan")
    pa_table = pa.table({"id": [1, 2, 3, 4], "x": [nan, 1.0, nan, 5.0], "y": [2.0, 9.0, 9.0, None]})
    filters = {
        # The filter is true for id=1 through y, although x is NaN
        "x == 1.0 OR y == 2.0": [3, 4],
        "x != 5.0": [4],
        "x NOT IN (1.0, 5.0)": [2, 4],
        # Comparisons that are false for NaN keep the row
        "x == 1.0": [1, 3, 4],
        "x > 1.0": [1, 2, 3],
        "NOT (x > 1.0)": [1, 3, 4],  # rewritten to x <= 1.0
        "NOT (x > 1.0) OR y == 2.0": [3, 4],
        "x IS NAN AND y == 2.0": [2, 3, 4],
    }
    for i, (row_filter, expected) in enumerate(filters.items()):
        tbl = catalog.create_table(identifier=f"default.delete_filter_with_nan_{i}_{catalog.name}", schema=pa_table.schema)
        tbl.append(pa_table)
        matched = set(tbl.scan(row_filter=row_filter).to_arrow()["id"].to_pylist())
        assert sorted({1, 2, 3, 4} - matched) == expected, row_filter

        tbl.delete(row_filter)
        assert sorted(tbl.scan().to_arrow()["id"].to_pylist()) == expected, row_filter

        tbl.overwrite(pa_table, overwrite_filter="id > 0")
        tbl.overwrite(pa_table.slice(0, 0), overwrite_filter=row_filter)
        assert sorted(tbl.scan().to_arrow()["id"].to_pylist()) == expected, row_filter


def test_delete_on_nested_struct_field(catalog: Catalog) -> None:
    catalog.create_namespace("default")
    arrow_schema = pa.schema([pa.field("id", pa.int32()), pa.field("s", pa.struct([pa.field("x", pa.int32())]))])
    tbl = catalog.create_table(identifier=f"default.delete_nested_struct_field_{catalog.name}", schema=arrow_schema)
    tbl.append(pa.table({"id": [1, 2], "s": [{"x": 1}, {"x": 7}]}, schema=arrow_schema))

    tbl.delete(NotEqualTo("s.x", 1))

    assert tbl.scan().to_arrow()["id"].to_pylist() == [1]


LONG_NAME = "3f1c2a9e-5b7d-4e8a-9c1f-0a2b3c4d5e6f"


@pytest.mark.parametrize(
    "delete_filter, expected_operation, remaining_ids",
    [
        # Strict metrics cannot prove that every row matches an IN filter, so the file is read and rewritten.
        # No row is left, so the commit only removes the file.
        ("id in (1, 2, 3)", Operation.DELETE, [10, 11]),
        # The bounds of a string longer than 16 characters are truncated, so the file is read and rewritten.
        (f"name == '{LONG_NAME}'", Operation.DELETE, [10, 11]),
        # Rows are left in both files, so the commit removes and adds files.
        ("id in (1, 10)", Operation.OVERWRITE, [3, 11]),
    ],
)
def test_delete_snapshot_operation_follows_the_changed_files(
    catalog: Catalog, delete_filter: str, expected_operation: Operation, remaining_ids: list[int]
) -> None:
    catalog.create_namespace("default")
    arrow_schema = pa.schema([("id", pa.int64()), ("name", pa.string())])
    tbl = catalog.create_table(f"default.delete_snapshot_operation_{catalog.name}", schema=arrow_schema)
    tbl.append(pa.table({"id": [1, 3], "name": [LONG_NAME, LONG_NAME]}, schema=arrow_schema))
    tbl.append(pa.table({"id": [10, 11], "name": ["b", "b"]}, schema=arrow_schema))

    tbl.delete(delete_filter)

    assert [snapshot.summary.operation for snapshot in tbl.snapshots() if snapshot.summary] == [
        Operation.APPEND,
        Operation.APPEND,
        expected_operation,
    ]
    assert sorted(tbl.scan().to_arrow()["id"].to_pylist()) == remaining_ids


def test_overwrite_snapshot_that_only_adds_files_is_an_append(catalog: Catalog) -> None:
    catalog.create_namespace("default")
    arrow_schema = pa.schema([("id", pa.int64())])
    tbl = catalog.create_table(f"default.overwrite_only_adds_{catalog.name}", schema=arrow_schema)
    tbl.append(pa.table({"id": [1]}, schema=arrow_schema))
    data_files = list(
        _dataframe_to_data_files(table_metadata=tbl.metadata, df=pa.table({"id": [2]}, schema=arrow_schema), io=tbl.io)
    )

    with tbl.transaction() as tx, tx.update_snapshot().overwrite() as overwrite:
        for data_file in data_files:
            overwrite.append_data_file(data_file)

    assert [snapshot.summary.operation for snapshot in tbl.snapshots() if snapshot.summary] == [
        Operation.APPEND,
        Operation.APPEND,
    ]
    assert sorted(tbl.scan().to_arrow()["id"].to_pylist()) == [1, 2]


def test_overwrite_snapshot_with_row_filter_that_adds_files_is_an_overwrite(catalog: Catalog) -> None:
    catalog.create_namespace("default")
    arrow_schema = pa.schema([("id", pa.int64())])
    tbl = catalog.create_table(f"default.overwrite_row_filter_adds_{catalog.name}", schema=arrow_schema)
    tbl.append(pa.table({"id": [1]}, schema=arrow_schema))
    data_files = list(
        _dataframe_to_data_files(table_metadata=tbl.metadata, df=pa.table({"id": [2]}, schema=arrow_schema), io=tbl.io)
    )

    # No complete file matches the row filter, but the commit still deletes by a row filter, like Java's
    # deleteByRowFilter, so it must not show up as an append in incremental append scans.
    with tbl.transaction() as tx, tx.update_snapshot().overwrite() as overwrite:
        overwrite.delete_by_predicate(EqualTo("id", 5))
        for data_file in data_files:
            overwrite.append_data_file(data_file)

    assert [snapshot.summary.operation for snapshot in tbl.snapshots() if snapshot.summary] == [
        Operation.APPEND,
        Operation.OVERWRITE,
    ]


def test_overwrite_snapshot_without_changes_on_empty_table_is_an_overwrite(catalog: Catalog) -> None:
    catalog.create_namespace("default")
    tbl = catalog.create_table(f"default.overwrite_no_changes_{catalog.name}", schema=pa.schema([("id", pa.int64())]))

    with tbl.transaction() as tx, tx.update_snapshot().overwrite():
        pass

    # Java falls back to OVERWRITE, also when the branch has no snapshot yet.
    assert [snapshot.summary.operation for snapshot in tbl.snapshots() if snapshot.summary] == [Operation.OVERWRITE]


def test_overwrite_adds_one_entry_to_history(catalog: Catalog) -> None:
    catalog.create_namespace("default")
    table = catalog.create_table("default.overwrite_history", schema=pa.schema([("x", pa.int64())]))
    table.append(pa.table({"x": [1]}))
    table.overwrite(pa.table({"x": [2]}))

    append, delete, overwrite = table.snapshots()
    assert [snapshot.summary.operation for snapshot in (append, delete, overwrite) if snapshot.summary] == [
        Operation.APPEND,
        Operation.DELETE,
        Operation.APPEND,
    ]
    # The delete and the append are committed together, so the table was never empty
    for tbl in (table, catalog.load_table("default.overwrite_history")):
        assert [entry.snapshot_id for entry in tbl.history()] == [append.snapshot_id, overwrite.snapshot_id]


def test_append_record_batch_reader_to_partitioned_table_raises(catalog: Catalog) -> None:
    catalog.create_namespace("default")
    identifier = f"default.append_record_batch_reader_partitioned_{catalog.name}"
    iceberg_schema = Schema(
        NestedField(1, "id", IntegerType(), required=False),
        NestedField(2, "bucket", StringType(), required=False),
    )
    partition_spec = PartitionSpec(
        PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="bucket"),
    )
    tbl = catalog.create_table(identifier=identifier, schema=iceberg_schema, partition_spec=partition_spec)

    arrow_schema = schema_to_pyarrow(iceberg_schema)
    reader = pa.RecordBatchReader.from_batches(arrow_schema, iter([]))
    with pytest.raises(NotImplementedError, match="partitioned table"):
        tbl.append(reader)


def test_append_invalid_input_type_raises(catalog: Catalog) -> None:
    catalog.create_namespace("default")
    identifier = f"default.append_invalid_input_{catalog.name}"
    pa_table = _simple_arrow_table()
    tbl = catalog.create_table(identifier=identifier, schema=pa_table.schema)
    with pytest.raises(ValueError, match=r"Expected pa.Table, pa.RecordBatchReader, or an object implementing"):
        tbl.append("not an arrow object")


@pytest.mark.parametrize("format_version", [1, 2])
def test_update_schema_rejects_v3_only_types(catalog: Catalog, format_version: int) -> None:
    catalog.create_namespace("default")
    identifier = f"default.reject_v3_types_v{format_version}_{catalog.name}"
    tbl = catalog.create_table(
        identifier=identifier,
        schema=Schema(NestedField(1, "id", LongType(), required=False)),
        properties={"format-version": str(format_version)},
    )

    with pytest.raises(ValueError, match="timestamp_ns is only supported in 3 or higher"):
        tbl.update_schema().add_column("ts", TimestampNanoType()).commit()
    with pytest.raises(ValueError, match="unknown is only supported in 3 or higher"):
        tbl.update_schema().add_column("u", UnknownType()).commit()
    with pytest.raises(ValueError, match=rf"Null type .* not supported in Iceberg format version {format_version}\."):
        tbl.update_schema().union_by_name(pa.schema([pa.field("u", pa.null())])).commit()

    assert catalog.load_table(identifier).schema() == Schema(NestedField(1, "id", LongType(), required=False))


@pytest.mark.parametrize("format_version", [1, 2])
def test_update_schema_commit_checks_format_version(catalog: Catalog, format_version: int) -> None:
    catalog.create_namespace("default")
    identifier = f"default.commit_checks_format_version_v{format_version}_{catalog.name}"
    tbl = catalog.create_table(
        identifier=identifier,
        schema=Schema(NestedField(1, "id", LongType(), required=False)),
        properties={"format-version": str(format_version)},
    )

    # The check runs while building the updates, before they reach the table metadata
    update = tbl.update_schema().add_column("ts", TimestampNanoType())
    with pytest.raises(ValueError, match="timestamp_ns is only supported in 3 or higher"):
        update._commit()


@pytest.mark.parametrize("format_version", [1, 2])
def test_update_schema_rejects_initial_default_before_v3(catalog: Catalog, format_version: int) -> None:
    catalog.create_namespace("default")
    identifier = f"default.reject_initial_default_v{format_version}_{catalog.name}"
    tbl = catalog.create_table(
        identifier=identifier,
        schema=Schema(NestedField(1, "id", LongType(), required=False)),
        properties={"format-version": str(format_version)},
    )

    with pytest.raises(ValueError, match="Non-null initial-default for d is only supported in 3 or higher"):
        tbl.update_schema().add_column("d", IntegerType(), default_value=5).commit()


def test_readd_column_after_identity_partition_drop(catalog: Catalog) -> None:
    # Follows Java's TestAlterTablePartitionFields.testReaddColumnAfterIdentityPartitionDrop
    catalog.create_namespace("default")
    identifier = f"default.readd_column_after_identity_partition_drop_{catalog.name}"
    tbl = catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(1, "id", LongType(), required=True),
            NestedField(2, "category", StringType(), required=False),
            NestedField(3, "data", StringType(), required=False),
        ),
        partition_spec=PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="category")),
    )
    tbl.update_spec().remove_field("category").commit()
    tbl.update_schema().rename_column("category", "old_category").commit()

    # The removed partition field still has its source column, so a new column cannot take its name
    with pytest.raises(ValueError, match="Cannot create identity partition sourced from different field in schema: category"):
        tbl.update_schema().add_column("category", StringType()).commit()

    tbl.update_schema().delete_column("old_category").commit()
    tbl.update_schema().add_column("category", StringType()).commit()

    tbl.append(pa.Table.from_pydict({"id": [1], "data": ["a"], "category": ["books"]}, schema=schema_to_pyarrow(tbl.schema())))
    assert tbl.scan().to_arrow().to_pylist() == [{"id": 1, "data": "a", "category": "books"}]


@pytest.mark.parametrize("format_version", [1, 2])
def test_evolve_table_after_partition_source_name_reused(catalog: Catalog, format_version: int) -> None:
    catalog.create_namespace("default")
    identifier = f"default.evolve_table_after_partition_source_name_reused_v{format_version}_{catalog.name}"
    tbl = catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(1, "id", LongType(), required=True),
            NestedField(2, "category", StringType(), required=False),
        ),
        partition_spec=PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="category")),
        properties={"format-version": str(format_version)},
    )
    tbl.update_spec().remove_field("category").commit()
    # The column is dropped and re-added by another engine, such as Spark with Iceberg 1.11
    re_added = Schema(
        NestedField(1, "id", LongType(), required=True),
        NestedField(3, "category", StringType(), required=False),
        schema_id=1,
    )
    catalog.commit_table(tbl, requirements=(), updates=(AddSchemaUpdate(schema=re_added), SetCurrentSchemaUpdate()))
    tbl.refresh()

    tbl.update_schema().union_by_name(tbl.schema()).commit()
    tbl.update_schema().add_column("data", StringType()).commit()
    assert [(field.field_id, field.name) for field in tbl.schema().fields] == [(1, "id"), (3, "category"), (4, "data")]

    # On v1 the removed field stays in the current spec as a void field, which update_spec checks too
    tbl.update_spec().add_identity("id").commit()
    assert tbl.spec().fields[-1].name == "id"


def test_append_nan_to_identity_partitioned_table(catalog: Catalog) -> None:
    catalog.create_namespace("default")
    identifier = f"default.append_nan_identity_partition_{catalog.name}"
    iceberg_schema = Schema(
        NestedField(1, "id", IntegerType(), required=False),
        NestedField(2, "value", DoubleType(), required=False),
    )
    partition_spec = PartitionSpec(
        PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="value"),
    )
    tbl = catalog.create_table(identifier=identifier, schema=iceberg_schema, partition_spec=partition_spec)

    tbl.append(
        pa.Table.from_pydict(
            # -float("nan") has the sign bit set, but both NaNs are one partition value
            {"id": [1, 2, 3, 4], "value": [1.0, float("nan"), None, -float("nan")]},
            schema=schema_to_pyarrow(iceberg_schema),
        )
    )

    assert sorted(tbl.scan().to_arrow()["id"].to_pylist()) == [1, 2, 3, 4]
    assert sorted(tbl.scan(row_filter="value is nan").to_arrow()["id"].to_pylist()) == [2, 4]


def test_add_files_after_removing_partition_field(catalog: Catalog, tmp_path: Path) -> None:
    catalog.create_namespace("default")
    data = pa.table({"category": ["a", "b"], "id": [5, 5]})
    tbl = catalog.create_table(
        f"default.add_files_removed_partition_field_{catalog.name}",
        data.schema,
        properties={TableProperties.FORMAT_VERSION: "1"},
    )
    with tbl.update_spec() as update:
        update.add_identity("category").add_identity("id")
    with tbl.update_spec() as update:
        update.remove_field("category")

    file_path = f"{tmp_path}/data.parquet"
    pq.write_table(data, file_path)
    tbl.add_files([file_path])

    # A V1 table keeps the removed field as a void field
    assert [task.file.partition for task in tbl.scan().plan_files()] == [Record(None, 5)]
    assert tbl.scan().to_arrow().to_pylist() == data.to_pylist()


def test_add_files_refuses_partition_value_with_nulls(catalog: Catalog) -> None:
    import pyarrow.parquet as pq

    catalog.create_namespace("default")
    iceberg_schema = Schema(
        NestedField(1, "id", IntegerType(), required=False),
        NestedField(2, "s", StringType(), required=False),
    )
    partition_spec = PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="s"))
    arrow_schema = schema_to_pyarrow(iceberg_schema)

    def write_file(tbl: Table, name: str, ids: list[int], values: list[str | None]) -> str:
        file_path = f"{tbl.location()}/data/{name}.parquet"
        with tbl.io.new_output(file_path).create(overwrite=True) as fos:
            pq.write_table(pa.Table.from_pydict({"id": ids, "s": values}, schema=arrow_schema), fos)
        return file_path

    identifier = f"default.add_files_partition_{catalog.name}"
    tbl = catalog.create_table(identifier, schema=iceberg_schema, partition_spec=partition_spec)
    tbl.add_files([write_file(tbl, "a", [1, 2], ["a", "a"]), write_file(tbl, "null", [3, 4], [None, None])])
    assert sorted(tbl.scan(row_filter="s = 'a'").to_arrow()["id"].to_pylist()) == [1, 2]
    assert sorted(tbl.scan(row_filter="s IS NULL").to_arrow()["id"].to_pylist()) == [3, 4]

    # A value and NULL are two partition values, like 'a' and 'b'
    with pytest.raises(ValueError, match="more than one partition values for Partition Field: s"):
        tbl.add_files([write_file(tbl, "a_and_null", [5, 6], ["a", None])])

    assert sorted(tbl.scan().to_arrow()["id"].to_pylist()) == [1, 2, 3, 4]


def test_add_files_infers_date_partition_from_path(catalog: Catalog) -> None:
    import pyarrow.parquet as pq

    catalog.create_namespace("default")
    iceberg_schema = Schema(
        NestedField(1, "id", IntegerType(), required=False),
        NestedField(2, "country", StringType(), required=False),
        NestedField(3, "dt", DateType(), required=False),
    )
    partition_spec = PartitionSpec(
        PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="country"),
        PartitionField(source_id=3, field_id=1001, transform=IdentityTransform(), name="dt"),
    )
    identifier = f"default.add_files_date_path_{catalog.name}"
    tbl = catalog.create_table(identifier, schema=iceberg_schema, partition_spec=partition_spec)

    # The file leaves out the partition columns, so their values can only come from the path
    file_path = f"{tbl.location()}/data/country=US/dt=2024-03-07/data.parquet"
    with tbl.io.new_output(file_path).create(overwrite=True) as fos:
        pq.write_table(pa.table({"id": pa.array([1, 2], type=pa.int32())}), fos)
    tbl.add_files([file_path])

    assert tbl.inspect.files()["partition"].to_pylist() == [{"country": "US", "dt": date(2024, 3, 7)}]
    assert tbl.scan(row_filter="country = 'US' and dt = '2024-03-07'").to_arrow()["id"].to_pylist() == [1, 2]


def test_append_signed_zero_to_identity_partitioned_table(catalog: Catalog) -> None:
    catalog.create_namespace("default")
    identifier = f"default.append_signed_zero_identity_partition_{catalog.name}"
    iceberg_schema = Schema(
        NestedField(1, "id", IntegerType(), required=False),
        NestedField(2, "value", DoubleType(), required=False),
    )
    partition_spec = PartitionSpec(
        PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="value"),
    )
    tbl = catalog.create_table(identifier=identifier, schema=iceberg_schema, partition_spec=partition_spec)

    tbl.append(
        pa.Table.from_pydict(
            {"id": [1, 2, 3], "value": [-0.0, 0.0, 1.0]},
            schema=schema_to_pyarrow(iceberg_schema),
        )
    )

    # Each row is written once, although -0.0 and 0.0 compare equal
    assert sorted(tbl.scan().to_arrow()["id"].to_pylist()) == [1, 2, 3]
    assert sorted(tbl.scan(row_filter="value = 0").to_arrow()["id"].to_pylist()) == [1, 2]


def test_append_with_partition_fields_on_one_source_column(catalog: Catalog) -> None:
    catalog.create_namespace("default")
    schema = Schema(NestedField(1, "a", LongType(), required=False), NestedField(2, "b", StringType(), required=False))
    tables = [
        catalog.create_table(
            f"default.bucket_and_truncate_{catalog.name}",
            schema,
            partition_spec=PartitionSpec(
                PartitionField(source_id=1, field_id=1000, transform=BucketTransform(4), name="a_bucket"),
                PartitionField(source_id=1, field_id=1001, transform=TruncateTransform(10), name="a_trunc"),
            ),
        )
    ]
    for format_version in (1, 2):
        tbl = catalog.create_table(
            f"default.add_bucket_v{format_version}_{catalog.name}",
            schema,
            partition_spec=PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="a")),
            properties={"format-version": str(format_version)},
        )
        with tbl.update_spec() as update:
            if format_version == 1:
                # v1 keeps the removed field as void(a)
                update.remove_field("a")
            update.add_field("a", BucketTransform(4), "a_bucket")
        tables.append(tbl)

    values = [1, 15, None]
    for tbl in tables:
        assert [field.source_id for field in tbl.spec().fields] == [1, 1]
        tbl.append(pa.Table.from_pydict({"a": values, "b": ["x", "y", "z"]}, schema=schema_to_pyarrow(schema)))

        expected = {Record(*[field.transform.transform(LongType())(value) for field in tbl.spec().fields]) for value in values}
        assert {task.file.partition for task in tbl.scan().plan_files()} == expected
        assert len(list(tbl.scan(row_filter="a = 15").plan_files())) == 1
        assert tbl.scan(row_filter="a = 15").to_arrow()["b"].to_pylist() == ["y"]


def _table_with_null_partition(catalog: Catalog, name: str, partition_spec: PartitionSpec) -> Table:
    schema = Schema(NestedField(1, "p", StringType(), required=False), NestedField(2, "f", DoubleType(), required=False))
    catalog.create_namespace_if_not_exists("default")
    tbl = catalog.create_table(identifier=f"default.{name}_{catalog.name}", schema=schema, partition_spec=partition_spec)
    tbl.append(
        pa.Table.from_pydict(
            {
                "p": ["a", "a", "b", "b", "c", "c", None, None, "b", "b"],
                "f": [1.0, 1.0, 2.0, 2.0, float("nan"), float("nan"), 1.0, 1.0, None, None],
            },
            schema=schema_to_pyarrow(schema),
        )
    )
    return tbl


def test_count_matches_to_arrow_with_null_partition_values(catalog: Catalog) -> None:
    identity = PartitionSpec(
        PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="p"),
        PartitionField(source_id=2, field_id=1001, transform=IdentityTransform(), name="f"),
    )
    bucket = PartitionSpec(
        PartitionField(source_id=1, field_id=1000, transform=BucketTransform(4), name="p_bucket"),
        PartitionField(source_id=2, field_id=1001, transform=IdentityTransform(), name="f"),
    )
    evolved = _table_with_null_partition(
        catalog,
        "count_null_partition_evolved",
        PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="p")),
    )
    # Files written under the old spec keep a NULL p partition value that the current spec no longer has
    with evolved.update_spec() as update:
        update.remove_field("p")
    evolved.append(evolved.scan().to_arrow())
    tables = [
        _table_with_null_partition(catalog, "count_null_partition_identity", identity),
        _table_with_null_partition(catalog, "count_null_partition_bucket", bucket),
        evolved,
    ]
    row_filters = ["p != 'a'", "p not in ('a', 'c')", "not p = 'a'", "p not like 'a%'", "f is not nan", "p is null", "true"]
    for tbl in tables:
        for row_filter in row_filters:
            scan = tbl.scan(row_filter=row_filter)
            assert scan.count() == len(scan.to_arrow()), (tbl.name(), row_filter)


def test_count_reads_null_partition_only_when_filter_compares_it(catalog: Catalog) -> None:
    partition_spec = PartitionSpec(
        PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="p"),
        PartitionField(source_id=2, field_id=1001, transform=IdentityTransform(), name="f"),
    )
    # Each row filter maps to (filter selecting files to delete, expected count), and count() must not read those files
    cases = {
        "true": ("true", 10),
        "p is null": ("p is null", 2),
        "p is not null or f = 1.0": ("p is null", 10),
        "p != 'a'": ("p is not null", 6),
        "f = 1.0": ("f = 1.0", 4),
    }
    for i, (row_filter, (metadata_only_filter, expected)) in enumerate(cases.items()):
        tbl = _table_with_null_partition(catalog, f"count_metadata_only_{i}", partition_spec)
        # Deleting those files makes any read of them fail
        for task in tbl.scan(row_filter=metadata_only_filter).plan_files():
            tbl.io.delete(task.file.file_path)
        assert tbl.scan(row_filter=row_filter).count() == expected, row_filter


def _nan_partitioned_table(catalog: Catalog, name: str) -> Table:
    iceberg_schema = Schema(
        NestedField(1, "id", IntegerType(), required=False),
        NestedField(2, "value", DoubleType(), required=False),
    )
    partition_spec = PartitionSpec(
        PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="value"),
    )
    tbl = catalog.create_table(f"default.{name}_{catalog.name}", schema=iceberg_schema, partition_spec=partition_spec)
    tbl.append(_id_value_rows(tbl, [1, 2, 3, 4], [1.0, 1.0, float("nan"), float("nan")]))
    return tbl


def _id_value_rows(tbl: Table, ids: list[int], values: list[float]) -> pa.Table:
    return pa.Table.from_pydict({"id": ids, "value": values}, schema=schema_to_pyarrow(tbl.schema()))


def test_replace_files_in_nan_identity_partition(catalog: Catalog) -> None:
    catalog.create_namespace("default")
    cases: list[tuple[str, Callable[[Table], None], list[int], list[int]]] = [
        ("delete_nan_file", lambda t: t.delete("value is nan"), [1, 2], []),
        ("rewrite_nan_file", lambda t: t.delete("id = 3"), [1, 2, 4], [4]),
        ("overwrite", lambda t: t.overwrite(_id_value_rows(t, [9], [2.0])), [9], []),
        (
            "dynamic_overwrite",
            lambda t: t.dynamic_partition_overwrite(_id_value_rows(t, [9], [float("nan")])),
            [1, 2, 9],
            [9],
        ),
    ]
    for name, operation, expected_ids, expected_nan_ids in cases:
        tbl = _nan_partitioned_table(catalog, name)

        operation(tbl)

        assert sorted(tbl.scan().to_arrow()["id"].to_pylist()) == expected_ids, name
        assert sorted(tbl.scan(row_filter="value is nan").to_arrow()["id"].to_pylist()) == expected_nan_ids, name


def test_delete_not_null_removes_nan_rows(catalog: Catalog) -> None:
    catalog.create_namespace("default")
    identifier = f"default.delete_not_null_nan_{catalog.name}"
    iceberg_schema = Schema(
        NestedField(1, "id", IntegerType(), required=False),
        NestedField(2, "value", DoubleType(), required=False),
    )
    tbl = catalog.create_table(identifier=identifier, schema=iceberg_schema)
    # The null row means the file is rewritten rather than dropped as a whole
    tbl.append(
        pa.Table.from_pydict({"id": [1, 2, 3], "value": [1.0, float("nan"), None]}, schema=schema_to_pyarrow(iceberg_schema))
    )

    # NaN is not null, so the delete removes the same rows that the scan returns
    assert sorted(tbl.scan(row_filter="value is not null").to_arrow()["id"].to_pylist()) == [1, 2]
    tbl.delete("value is not null")
    assert tbl.scan().to_arrow()["id"].to_pylist() == [3]


def test_delete_keeps_nan_rows_that_do_not_match_the_filter(catalog: Catalog) -> None:
    catalog.create_namespace("default")
    identifier = f"default.delete_keeps_nan_rows_{catalog.name}"
    iceberg_schema = Schema(
        NestedField(1, "id", IntegerType(), required=False),
        NestedField(2, "value", DoubleType(), required=False),
    )
    tbl = catalog.create_table(identifier=identifier, schema=iceberg_schema)
    tbl.append(
        pa.Table.from_pydict(
            {"id": [1, 2], "value": [1.0, float("nan")]},
            schema=schema_to_pyarrow(iceberg_schema),
        )
    )

    # NaN < 5.0 is false, so the NaN row must survive and the file cannot be dropped as a whole
    tbl.delete("value < 5.0")

    assert tbl.scan().to_arrow()["id"].to_pylist() == [2]


def test_delete_keeps_nan_rows_of_an_added_file(catalog: Catalog) -> None:
    import pyarrow.parquet as pq

    catalog.create_namespace("default")
    identifier = f"default.delete_keeps_nan_rows_of_an_added_file_{catalog.name}"
    iceberg_schema = Schema(
        NestedField(1, "id", IntegerType(), required=False),
        NestedField(2, "value", DoubleType(), required=False),
    )
    tbl = catalog.create_table(identifier=identifier, schema=iceberg_schema)
    file_path = f"{tbl.location()}/data/added.parquet"
    with tbl.io.new_output(file_path).create(overwrite=True) as fos:
        pq.write_table(
            pa.Table.from_pydict(
                {"id": [1, 2, 3], "value": [1.0, float("nan"), 2.0]},
                schema=schema_to_pyarrow(iceberg_schema),
            ),
            fos,
        )
    # Parquet statistics have no NaN count, so the added file has none
    tbl.add_files([file_path])

    # NaN < 5.0 is false, so the NaN row must survive and the file cannot be dropped as a whole
    tbl.delete("value < 5.0")

    assert tbl.scan().to_arrow()["id"].to_pylist() == [2]


def test_scan_integer_column_with_decimal_literal(catalog: Catalog) -> None:
    catalog.create_namespace("default")
    identifier = f"default.scan_integer_decimal_literal_{catalog.name}"
    tbl = catalog.create_table(identifier=identifier, schema=pa.schema([pa.field("x", pa.int32())]))
    tbl.append(pa.table({"x": pa.array([1, 2, 3, 4], pa.int32())}))

    # A literal with no fractional part, such as 2.0, still filters exactly
    assert sorted(tbl.scan(row_filter="x > 2.0").to_arrow()["x"].to_pylist()) == [3, 4]
    assert tbl.scan(row_filter="x = 2.0").to_arrow()["x"].to_pylist() == [2]
    # Rounding 2.6 to 3 would turn x > 2.6 into x > 3 and silently drop x = 3
    with pytest.raises(ValueError, match=r"Could not convert 2.6 into a int"):
        tbl.scan(row_filter="x > 2.6").to_arrow()


def test_scan_null_filter_on_list_and_map_columns(catalog: Catalog) -> None:
    catalog.create_namespace("default")
    data = pa.table(
        {
            "id": pa.array([1, 2, 3], pa.int32()),
            "tags": pa.array([["a"], [], None], pa.list_(pa.string())),
            "props": pa.array([[("k", 1)], [], None], pa.map_(pa.string(), pa.int32())),
            "points": pa.array([[{"x": 1}], [], None], pa.list_(pa.struct([("x", pa.int32())]))),
        }
    )
    tbl = catalog.create_table(f"default.scan_null_filter_list_map_{catalog.name}", schema=data.schema)
    tbl.append(data)

    for column in ("tags", "props", "points"):
        assert tbl.scan(row_filter=f"{column} is null").to_arrow()["id"].to_pylist() == [3], column
        assert sorted(tbl.scan(row_filter=f"{column} is not null").to_arrow()["id"].to_pylist()) == [1, 2], column
        assert tbl.scan(row_filter=f"{column} is null", selected_fields=("id",)).to_arrow().to_pydict() == {"id": [3]}, column


def test_scan_negated_comparison_matches_file_pruning_for_nan(catalog: Catalog) -> None:
    catalog.create_namespace("default")
    identifier = f"default.scan_negated_comparison_nan_{catalog.name}"
    iceberg_schema = Schema(
        NestedField(1, "id", IntegerType(), required=False),
        NestedField(2, "value", DoubleType(), required=False),
    )
    tbl = catalog.create_table(identifier=identifier, schema=iceberg_schema)
    arrow_schema = schema_to_pyarrow(iceberg_schema)
    # value >= 6.0 keeps the first file (upper bound 7.0) and skips the second (upper bound 5.0)
    tbl.append(pa.Table.from_pydict({"id": [1, 2], "value": [float("nan"), 7.0]}, schema=arrow_schema))
    tbl.append(pa.Table.from_pydict({"id": [3, 4], "value": [float("nan"), 5.0]}, schema=arrow_schema))

    # NOT is rewritten to the complementary predicate at the file and at the row level, so NaN does not match
    # value >= 6.0 in either file
    for row_filter, expected_ids in [
        ("not value < 6.0", [2]),
        ("value >= 6.0", [2]),
        ("not (value < 6.0 and id = 1)", [2, 3, 4]),
        ("value >= 6.0 or id != 1", [2, 3, 4]),
    ]:
        assert tbl.scan(row_filter=row_filter).to_arrow().sort_by("id")["id"].to_pylist() == expected_ids, row_filter


def test_record_batch_reader_consumed_exactly_once(catalog: Catalog) -> None:
    """The streaming path must consume the underlying generator exactly once.
    A regression that drained the reader twice (e.g. an extra .schema access
    that materialised the iterator, or a retry-loop without a fresh reader)
    would silently lose data — the second pass is empty.
    """
    catalog.create_namespace("default")
    identifier = f"default.record_batch_reader_consumed_once_{catalog.name}"
    pa_table = _simple_arrow_table()
    consumed_batches = 0

    def tracking_batches() -> Generator[pa.RecordBatch, None, None]:
        nonlocal consumed_batches
        for batch in pa_table.to_batches() * 3:
            consumed_batches += 1
            yield batch

    reader = pa.RecordBatchReader.from_batches(pa_table.schema, tracking_batches())
    tbl = catalog.create_table(identifier=identifier, schema=pa_table.schema)

    tbl.append(reader)

    # The generator should have been driven to exhaustion exactly once: 3 batches.
    assert consumed_batches == 3
    assert len(tbl.scan().to_arrow()) == pa_table.num_rows * 3


def test_record_batch_reader_schema_mismatch_writes_no_files(catalog: Catalog) -> None:
    """A schema mismatch must fail before any data files are written. Otherwise
    we'd leak orphan parquet files in storage (and a partial commit that picks
    them up later via add_files would be a correctness disaster).
    """
    catalog.create_namespace("default")
    identifier = f"default.record_batch_reader_schema_mismatch_{catalog.name}"
    iceberg_schema = Schema(NestedField(1, "foo", StringType(), required=False))
    tbl = catalog.create_table(identifier=identifier, schema=iceberg_schema)

    bad_schema = pa.schema([pa.field("foo", pa.int64(), nullable=True)])
    bad_reader = pa.RecordBatchReader.from_batches(
        bad_schema,
        iter([pa.RecordBatch.from_pylist([{"foo": 1}], schema=bad_schema)]),
    )

    with pytest.raises(ValueError):
        tbl.append(bad_reader)

    # No snapshot should have been produced: the schema check runs before
    # _append_snapshot_producer opens.
    assert tbl.metadata.current_snapshot() is None
    assert len(tbl.scan().to_arrow()) == 0


def _create_float_table(catalog: Catalog, name: str, partitioned: bool) -> Table:
    catalog.create_namespace("default")
    iceberg_schema = Schema(
        NestedField(1, "id", IntegerType(), required=False),
        NestedField(2, "value", FloatType(), required=False),
    )
    partition_spec = (
        PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="value"))
        if partitioned
        else UNPARTITIONED_PARTITION_SPEC
    )
    tbl = catalog.create_table(identifier=f"default.{name}_{catalog.name}", schema=iceberg_schema, partition_spec=partition_spec)
    # 0.1 and 0.7 are not exact in float32, and they end up as the bounds of the data file (or as partition values)
    tbl.append(pa.Table.from_pydict({"id": [1, 2, 3], "value": [0.1, 0.4, 0.7]}, schema=schema_to_pyarrow(iceberg_schema)))
    return tbl


@pytest.mark.parametrize("partitioned", [False, True])
def test_scan_float_column_by_value(catalog: Catalog, partitioned: bool) -> None:
    tbl = _create_float_table(catalog, "scan_float_column", partitioned)

    assert tbl.scan(row_filter="value = 0.1").to_arrow()["id"].to_pylist() == [1]
    assert tbl.scan(row_filter="value <= 0.1").to_arrow()["id"].to_pylist() == [1]
    assert tbl.scan(row_filter="value >= 0.7").to_arrow()["id"].to_pylist() == [3]
    assert sorted(tbl.scan(row_filter="value in (0.1, 0.7)").to_arrow()["id"].to_pylist()) == [1, 3]


@pytest.mark.parametrize("partitioned", [False, True])
@pytest.mark.parametrize("delete_filter, remaining", [("value != 0.1", [1]), ("value = 0.1", [2, 3])])
def test_delete_float_column_by_value(catalog: Catalog, partitioned: bool, delete_filter: str, remaining: list[int]) -> None:
    tbl = _create_float_table(catalog, "delete_float_column", partitioned)

    tbl.delete(delete_filter)

    assert sorted(tbl.scan().to_arrow()["id"].to_pylist()) == remaining


# View tests
def _view_version(*dialects: str) -> ViewVersion:
    return ViewVersion(
        schema_id=7,
        representations=[ViewRepresentation(SQLViewRepresentation(sql="SELECT 1", dialect=dialect)) for dialect in dialects],
        default_namespace=("default",),
    )


def test_create_view(catalog: Catalog, table_schema_simple: Schema) -> None:
    catalog.create_namespace("default")
    view = catalog.create_view("default.my_view", table_schema_simple, _view_version("spark"), properties={"key": "value"})

    assert view.name() == ("default", "my_view")
    assert view.metadata_location is not None
    assert view.metadata_location.endswith(".gz.metadata.json")
    assert view.location().endswith("/default/my_view")
    assert view.properties == {"key": "value"}
    assert view.current_version().version_id == 1
    assert view.current_version().schema_id == view.schema().schema_id == 0
    assert view.sql_for("spark") == SQLViewRepresentation(sql="SELECT 1", dialect="spark")
    assert [(entry.version_id, entry.timestamp_ms) for entry in view.history()] == [(1, view.current_version().timestamp_ms)]
    assert catalog.load_view("default.my_view") == view
    assert catalog.view_exists("default.my_view")
    assert catalog.list_views("default") == [("default", "my_view")]
    assert catalog.list_tables("default") == []
    assert not catalog.table_exists("default.my_view")


def test_create_view_with_uncompressed_metadata(catalog: Catalog, table_schema_simple: Schema) -> None:
    catalog.create_namespace("default")
    view = catalog.create_view(
        "default.my_view",
        table_schema_simple,
        _view_version("spark"),
        properties={TableProperties.METADATA_COMPRESSION: "none"},
    )

    assert view.metadata_location is not None
    assert not view.metadata_location.endswith(".gz.metadata.json")
    assert catalog.load_view("default.my_view") == view


def test_create_view_conflicts(catalog: Catalog, table_schema_simple: Schema) -> None:
    catalog.create_namespace("default")
    catalog.create_table("default.my_table", table_schema_simple)
    catalog.create_view("default.my_view", table_schema_simple, _view_version("spark"))

    with pytest.raises(ViewAlreadyExistsError):
        catalog.create_view("default.my_view", table_schema_simple, _view_version("spark"))
    with pytest.raises(TableAlreadyExistsError):
        catalog.create_view("default.my_table", table_schema_simple, _view_version("spark"))
    with pytest.raises(TableAlreadyExistsError):
        catalog.create_table("default.my_view", table_schema_simple)
    with pytest.raises(NoSuchNamespaceError):
        catalog.create_view("missing.my_view", table_schema_simple, _view_version("spark"))
    with pytest.raises(ValueError, match="Cannot add multiple queries for dialect spark"):
        catalog.create_view("default.other_view", table_schema_simple, _view_version("spark", "Spark"))
    with pytest.raises(ValueError, match="Cannot create view without specifying a query"):
        catalog.create_view("default.other_view", table_schema_simple, _view_version())


def test_load_view_does_not_exist(catalog: Catalog, table_schema_simple: Schema) -> None:
    catalog.create_namespace("default")
    catalog.create_table("default.my_table", table_schema_simple)

    for identifier in ["default.missing", "default.my_table"]:
        assert not catalog.view_exists(identifier)
        with pytest.raises(NoSuchViewError):
            catalog.load_view(identifier)


def test_list_views_namespace_does_not_exist(catalog: Catalog) -> None:
    with pytest.raises(NoSuchNamespaceError):
        catalog.list_views("missing")


def test_drop_view(catalog: Catalog, table_schema_simple: Schema) -> None:
    catalog.create_namespace("default")
    view = catalog.create_view("default.my_view", table_schema_simple, _view_version("spark"))
    assert view.metadata_location is not None
    io = load_file_io(location=view.metadata_location)

    catalog.drop_view("default.my_view")

    assert not catalog.view_exists("default.my_view")
    assert not io.new_input(view.metadata_location).exists()
    with pytest.raises(NoSuchViewError):
        catalog.drop_view("default.my_view")


def test_drop_view_with_missing_metadata(catalog: Catalog, table_schema_simple: Schema) -> None:
    catalog.create_namespace("default")
    view = catalog.create_view("default.my_view", table_schema_simple, _view_version("spark"))
    assert view.metadata_location is not None
    load_file_io(location=view.metadata_location).delete(view.metadata_location)

    catalog.drop_view("default.my_view")

    assert not catalog.view_exists("default.my_view")


def test_drop_view_keeps_metadata_when_gc_disabled(catalog: Catalog, table_schema_simple: Schema) -> None:
    catalog.create_namespace("default")
    view = catalog.create_view(
        "default.my_view", table_schema_simple, _view_version("spark"), properties={TableProperties.GC_ENABLED: "false"}
    )
    assert view.metadata_location is not None

    catalog.drop_view("default.my_view")

    assert not catalog.view_exists("default.my_view")
    assert load_file_io(location=view.metadata_location).new_input(view.metadata_location).exists()


def test_drop_view_does_not_drop_table(catalog: Catalog, table_schema_simple: Schema) -> None:
    catalog.create_namespace("default")
    catalog.create_table("default.my_table", table_schema_simple)

    with pytest.raises(NoSuchViewError):
        catalog.drop_view("default.my_table")
    assert catalog.table_exists("default.my_table")


def test_rename_view(catalog: Catalog, table_schema_simple: Schema) -> None:
    catalog.create_namespace("default")
    catalog.create_namespace("other")
    view = catalog.create_view("default.my_view", table_schema_simple, _view_version("spark"))

    catalog.rename_view("default.my_view", "other.renamed_view")

    assert not catalog.view_exists("default.my_view")
    renamed = catalog.load_view("other.renamed_view")
    assert renamed.name() == ("other", "renamed_view")
    assert renamed.metadata == view.metadata


def test_rename_view_errors(catalog: Catalog, table_schema_simple: Schema) -> None:
    catalog.create_namespace("default")
    catalog.create_table("default.my_table", table_schema_simple)
    catalog.create_view("default.my_view", table_schema_simple, _view_version("spark"))
    catalog.create_view("default.other_view", table_schema_simple, _view_version("spark"))

    with pytest.raises(NoSuchViewError):
        catalog.rename_view("default.missing", "default.new_view")
    with pytest.raises(NoSuchViewError):
        catalog.rename_view("default.my_table", "default.new_view")
    with pytest.raises(NoSuchNamespaceError):
        catalog.rename_view("default.my_view", "missing.new_view")
    with pytest.raises(ViewAlreadyExistsError, match="Table already exists"):
        catalog.rename_view("default.my_view", "default.my_table")
    with pytest.raises(ViewAlreadyExistsError, match="View already exists"):
        catalog.rename_view("default.my_view", "default.other_view")

    catalog.rename_view("default.my_view", "default.my_view")
    assert catalog.view_exists("default.my_view")


def test_register_view(catalog: Catalog, table_schema_simple: Schema) -> None:
    catalog.create_namespace("default")
    catalog.create_table("default.my_table", table_schema_simple)
    view = catalog.create_view("default.my_view", table_schema_simple, _view_version("spark"))
    assert view.metadata_location is not None

    registered = catalog.register_view("default.registered_view", view.metadata_location)

    assert registered.name() == ("default", "registered_view")
    assert registered.metadata == view.metadata
    assert catalog.load_view("default.registered_view") == registered
    with pytest.raises(ViewAlreadyExistsError):
        catalog.register_view("default.my_view", view.metadata_location)
    with pytest.raises(TableAlreadyExistsError):
        catalog.register_view("default.my_table", view.metadata_location)
    with pytest.raises(NoSuchNamespaceError):
        catalog.register_view("missing.my_view", view.metadata_location)
    with pytest.raises(ValueError, match="Cannot register an empty metadata file location as a view"):
        catalog.register_view("default.other_view", "")


def test_drop_namespace_with_view(catalog: Catalog, table_schema_simple: Schema) -> None:
    catalog.create_namespace("default")
    catalog.create_view("default.my_view", table_schema_simple, _view_version("spark"))

    with pytest.raises(NamespaceNotEmptyError, match="1 views exist"):
        catalog.drop_namespace("default")

    catalog.drop_view("default.my_view")
    catalog.drop_namespace("default")
    assert not catalog.namespace_exists("default")
