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
"""Tests for pre-v3 tables that already contain features that are only valid in v3."""

import json
from collections.abc import Callable, Generator
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from pyiceberg.catalog import Catalog
from pyiceberg.catalog.memory import InMemoryCatalog
from pyiceberg.exceptions import ValidationException
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import LongType, NestedField, StringType

DATA = pa.table({"id": pa.array([1, 2], pa.int64()), "bad": pa.array([10, 20], pa.int64())})

InvalidTableFactory = Callable[..., Table]


@pytest.fixture
def catalog(tmp_path: Path) -> Generator[Catalog, None, None]:
    catalog = InMemoryCatalog("test", warehouse=f"file://{tmp_path}")
    catalog.create_namespace("default")
    yield catalog
    catalog.close()


@pytest.fixture
def invalid_table(catalog: Catalog, tmp_path: Path) -> InvalidTableFactory:
    """Create a table with data, and add v3-only features to its metadata file, as another client could have done."""

    def _create(
        *features: str, format_version: int = 2, partition_column: str | None = None, properties: dict[str, str] | None = None
    ) -> Table:
        schema = Schema(NestedField(1, "id", LongType()), NestedField(2, "bad", LongType()))
        spec = PartitionSpec()
        if partition_column:
            source_id = schema.find_field(partition_column).field_id
            spec = PartitionSpec(PartitionField(source_id, 1000, IdentityTransform(), partition_column))
        valid = catalog.create_table(
            "default.valid",
            schema=schema,
            partition_spec=spec,
            properties={"format-version": str(format_version), **(properties or {})},
        )
        valid.append(DATA)

        metadata: dict[str, Any] = json.loads(valid.metadata.model_dump_json())
        if "initial-default" in features:
            schemas = metadata["schemas"] + ([metadata["schema"]] if "schema" in metadata else [])
            for schema_json in schemas:
                schema_json["fields"][1]["initial-default"] = 5
        if "encryption" in features:
            metadata["properties"]["encryption.key-id"] = "key"

        metadata_location = tmp_path / "invalid.metadata.json"
        metadata_location.write_text(json.dumps(metadata))
        return catalog.register_table("default.invalid", f"file://{metadata_location}")

    return _create


def _data_files(tmp_path: Path) -> set[Path]:
    return {path for path in tmp_path.rglob("*") if path.suffix in {".parquet", ".avro"}}


def _update_schema(table: Table) -> None:
    with table.update_schema() as update:
        update.add_column("new", StringType())


def _update_spec(table: Table) -> None:
    with table.update_spec() as update:
        update.add_identity("id")


def _update_sort_order(table: Table) -> None:
    with table.update_sort_order() as update:
        update.asc("id", IdentityTransform())


def _set_properties(table: Table) -> None:
    with table.transaction() as transaction:
        transaction.set_properties({"a": "b"})


def _create_tag(table: Table) -> None:
    snapshot = table.current_snapshot()
    assert snapshot is not None
    table.manage_snapshots().create_tag(snapshot.snapshot_id, "tag").commit()


@pytest.mark.parametrize("feature, name", [("initial-default", "initial-default for bad"), ("encryption", "encryption.key-id")])
@pytest.mark.parametrize(
    "write",
    [
        pytest.param(lambda table: table.append(DATA), id="append"),
        pytest.param(lambda table: table.overwrite(DATA), id="overwrite"),
        pytest.param(lambda table: table.dynamic_partition_overwrite(DATA), id="dynamic_partition_overwrite"),
        pytest.param(lambda table: table.upsert(DATA.slice(0, 1).set_column(1, "bad", [[99]]), join_cols=["id"]), id="upsert"),
        pytest.param(lambda table: table.delete("id = 1"), id="delete"),
        pytest.param(_update_schema, id="update_schema"),
        pytest.param(_update_spec, id="update_spec"),
        pytest.param(_update_sort_order, id="update_sort_order"),
        pytest.param(_set_properties, id="set_properties"),
        pytest.param(_create_tag, id="create_tag"),
    ],
)
def test_reject_changes_to_invalid_table(
    invalid_table: InvalidTableFactory,
    catalog: Catalog,
    tmp_path: Path,
    write: Callable[[Table], None],
    feature: str,
    name: str,
) -> None:
    partition_column = "bad" if write is not _update_spec else None
    table = invalid_table(feature, partition_column=partition_column)
    files_before = _data_files(tmp_path)

    # update_schema already rejects a new schema that keeps an unsupported column
    if write is _update_schema and feature == "initial-default":
        expected = pytest.raises(ValueError, match="Non-null initial-default for bad")
    else:
        expected = pytest.raises(ValidationException, match=name)
    with expected:
        write(table)

    assert _data_files(tmp_path) == files_before, "A rejected write must not leave files behind"
    assert catalog.load_table("default.invalid").metadata == table.metadata


@pytest.mark.parametrize("feature", ["initial-default", "encryption"])
def test_reject_upgrade_of_invalid_table(invalid_table: InvalidTableFactory, catalog: Catalog, feature: str) -> None:
    table = invalid_table(feature, format_version=1)

    match = "Cannot change v1 table with unsupported features"
    with pytest.raises(ValidationException, match=match), table.transaction() as transaction:
        transaction.upgrade_table_version(2)

    assert catalog.load_table("default.invalid").format_version == 1


def test_read_invalid_table(invalid_table: InvalidTableFactory) -> None:
    assert invalid_table("initial-default").scan().to_arrow().num_rows == 2


def test_repair_schema(invalid_table: InvalidTableFactory) -> None:
    table = invalid_table("initial-default", properties={"schema.name-mapping.default": '[{"field-id": 1, "names": ["id"]}]'})

    with table.update_schema() as update:
        update.delete_column("bad")

    table.append(DATA.select(["id"]))
    assert table.scan().to_arrow().num_rows == 4


def test_repair_property(invalid_table: InvalidTableFactory) -> None:
    table = invalid_table("encryption")

    with table.transaction() as transaction:
        transaction.remove_properties("encryption.key-id")

    table.append(DATA)
    assert table.scan().to_arrow().num_rows == 4


def test_reject_partial_repair(invalid_table: InvalidTableFactory, catalog: Catalog) -> None:
    table = invalid_table("initial-default", "encryption")

    with pytest.raises(ValidationException, match="initial-default for bad"), table.transaction() as transaction:
        transaction.remove_properties("encryption.key-id")
    with pytest.raises(ValidationException, match=r"encryption\.key-id"), table.update_schema() as update:
        update.delete_column("bad")
    assert catalog.load_table("default.invalid").metadata == table.metadata

    # Everything that is unsupported has to be removed at once
    with table.transaction() as transaction:
        transaction.remove_properties("encryption.key-id")
        with transaction.update_schema() as update:
            update.delete_column("bad")

    table.append(DATA.select(["id"]))
    assert table.scan().to_arrow().num_rows == 4


@pytest.mark.parametrize("format_version", [1, 2])
def test_repair_partition_source_column(invalid_table: InvalidTableFactory, format_version: int) -> None:
    table = invalid_table("initial-default", format_version=format_version, partition_column="bad")

    # The column can only be dropped once it is no longer a partition source, so both changes are one repair
    with table.transaction() as transaction:
        with transaction.update_spec() as update_spec:
            update_spec.remove_field("bad")
        with transaction.update_schema() as update_schema:
            update_schema.delete_column("bad")

    table.append(DATA.select(["id"]))
    assert table.scan().to_arrow().num_rows == 4


def test_repair_and_write_in_one_transaction(invalid_table: InvalidTableFactory) -> None:
    table = invalid_table("initial-default", format_version=1)

    with table.transaction() as transaction:
        with transaction.update_schema() as update:
            update.delete_column("bad")
        transaction.upgrade_table_version(2)
        transaction.append(DATA.select(["id"]))

    assert table.format_version == 2
    assert table.scan().to_arrow().num_rows == 4


def test_reject_write_before_repair_in_one_transaction(invalid_table: InvalidTableFactory) -> None:
    table = invalid_table("encryption")

    with pytest.raises(ValidationException, match=r"encryption\.key-id"), table.transaction() as transaction:
        transaction.append(DATA)
        transaction.remove_properties("encryption.key-id")


@pytest.mark.parametrize("concurrent_append", [True, False])
def test_reject_write_when_table_becomes_invalid_before_commit(catalog: Catalog, tmp_path: Path, concurrent_append: bool) -> None:
    identifier = "default.concurrent"
    schema = Schema(NestedField(1, "id", LongType()), NestedField(2, "bad", LongType()))
    table = catalog.create_table(identifier, schema=schema, properties={"commit.retry.min-wait-ms": "1"})
    table.append(DATA)

    transaction = table.transaction()
    manifests_before = set(tmp_path.rglob("*.avro"))
    transaction.append(DATA)
    written_manifests = set(tmp_path.rglob("*.avro")) - manifests_before
    assert written_manifests

    if concurrent_append:
        # Moves the branch head, so that the commit fails once and is retried on the invalid table
        catalog.load_table(identifier).append(DATA)

    # Another client adds a v3-only feature
    metadata = json.loads(catalog.load_table(identifier).metadata.model_dump_json())
    metadata["properties"]["encryption.key-id"] = "key"
    metadata_location = tmp_path / "concurrent.metadata.json"
    metadata_location.write_text(json.dumps(metadata))
    catalog.drop_table(identifier)
    catalog.register_table(identifier, f"file://{metadata_location}")
    manifests_before = set(tmp_path.rglob("*.avro")) - written_manifests

    with pytest.raises(ValidationException, match=r"encryption\.key-id"):
        transaction.commit_transaction()

    assert set(tmp_path.rglob("*.avro")) == manifests_before, "The manifests of the rejected commit must be cleaned up"
    assert catalog.load_table(identifier).metadata_location == f"file://{metadata_location}"
