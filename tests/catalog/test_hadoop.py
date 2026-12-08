#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing,
#  software distributed under the License is distributed on an
#  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
#  KIND, either express or implied.  See the License for the
#  specific language governing permissions and limitations
#  under the License.
# pylint: disable=redefined-outer-name
from pathlib import Path

import pytest

from pyiceberg.catalog import load_catalog
from pyiceberg.catalog.hadoop import HadoopCatalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.io import load_file_io
from pyiceberg.partitioning import UNPARTITIONED_PARTITION_SPEC
from pyiceberg.schema import Schema
from pyiceberg.serializers import ToOutputFile
from pyiceberg.table.metadata import new_table_metadata
from pyiceberg.table.sorting import UNSORTED_SORT_ORDER
from pyiceberg.types import LongType, NestedField

SCHEMA = Schema(NestedField(1, "id", LongType(), required=False))


def write_hadoop_table(warehouse: str, database: str, table: str, version: int = 1, version_hint: bool = True) -> str:
    """Write a table in the Java HadoopCatalog layout and return its location."""
    table_location = f"{warehouse.rstrip('/')}/{database}.db/{table}"
    metadata = new_table_metadata(
        location=table_location,
        schema=SCHEMA,
        partition_spec=UNPARTITIONED_PARTITION_SPEC,
        sort_order=UNSORTED_SORT_ORDER,
    )
    io = load_file_io({}, table_location)
    ToOutputFile.table_metadata(metadata, io.new_output(f"{table_location}/metadata/v{version}.metadata.json"))
    if version_hint:
        with io.new_output(f"{table_location}/metadata/version-hint.text").create() as output:
            output.write(str(version).encode())
    return table_location


@pytest.fixture
def warehouse(tmp_path: Path) -> str:
    return tmp_path.as_posix()


def test_load_table_by_identifier(warehouse: str) -> None:
    write_hadoop_table(warehouse, "default", "tbl")

    catalog = HadoopCatalog("test", warehouse=warehouse)
    table = catalog.load_table("default.tbl")

    assert table.name() == ("default", "tbl")
    assert table.metadata_location == f"{warehouse}/default.db/tbl/metadata/v1.metadata.json"
    assert table.schema() == SCHEMA
    assert catalog.table_exists("default.tbl")


def test_load_table_by_location(tmp_path: Path) -> None:
    table_location = write_hadoop_table(tmp_path.as_posix(), "default", "tbl")

    # A location is enough to open the table, no warehouse is configured
    catalog = HadoopCatalog("test")
    table = catalog.load_table(table_location)

    assert table.name() == ("default", "tbl")
    assert table.metadata.location == table_location


def test_load_table_with_properties_positionally(warehouse: str) -> None:
    write_hadoop_table(warehouse, "default", "tbl")

    catalog = HadoopCatalog("test", {"warehouse": warehouse})

    assert catalog.load_table("default.tbl").name() == ("default", "tbl")


def test_load_table_missing(warehouse: str) -> None:
    catalog = HadoopCatalog("test", warehouse=warehouse)

    with pytest.raises(NoSuchTableError, match="no version-hint.text"):
        catalog.load_table("default.missing")


def test_load_table_without_version_hint(tmp_path: Path) -> None:
    table_location = write_hadoop_table(tmp_path.as_posix(), "default", "tbl", version_hint=False)

    catalog = HadoopCatalog("test")
    with pytest.raises(NoSuchTableError, match="no version-hint.text"):
        catalog.load_table(table_location)


def test_load_table_points_at_a_missing_metadata_file(tmp_path: Path) -> None:
    table_location = f"{tmp_path.as_posix()}/default.db/tbl"
    io = load_file_io({}, table_location)
    with io.new_output(f"{table_location}/metadata/version-hint.text").create() as output:
        output.write(b"1")

    catalog = HadoopCatalog("test")
    with pytest.raises(NoSuchTableError, match="no metadata file"):
        catalog.load_table(table_location)


def test_load_table_uses_the_version_in_the_hint(warehouse: str) -> None:
    table_location = write_hadoop_table(warehouse, "default", "tbl", version=1)
    write_hadoop_table(warehouse, "default", "tbl", version=2, version_hint=False)

    catalog = HadoopCatalog("test", warehouse=warehouse)

    assert catalog.load_table("default.tbl").metadata_location == f"{table_location}/metadata/v1.metadata.json"

    io = load_file_io({}, table_location)
    with io.new_output(f"{table_location}/metadata/version-hint.text").create(overwrite=True) as output:
        output.write(b"2")

    assert catalog.load_table("default.tbl").metadata_location == f"{table_location}/metadata/v2.metadata.json"


def test_read_only(warehouse: str) -> None:
    write_hadoop_table(warehouse, "default", "tbl")
    catalog = HadoopCatalog("test", warehouse=warehouse)
    table = catalog.load_table("default.tbl")

    for operation in [
        lambda: catalog.create_namespace("default"),
        lambda: catalog.drop_namespace("default"),
        lambda: catalog.list_namespaces(),
        lambda: catalog.list_tables("default"),
        lambda: catalog.drop_table("default.tbl"),
        lambda: catalog.rename_table("default.tbl", "default.other"),
        lambda: catalog.commit_table(table, requirements=(), updates=()),
    ]:
        with pytest.raises(NotImplementedError):
            operation()


def test_load_catalog(warehouse: str) -> None:
    catalog = load_catalog("test", type="hadoop", warehouse=warehouse)

    assert isinstance(catalog, HadoopCatalog)


def test_load_catalog_requires_warehouse() -> None:
    with pytest.raises(ValueError, match="Warehouse missing"):
        load_catalog("test", type="hadoop")
