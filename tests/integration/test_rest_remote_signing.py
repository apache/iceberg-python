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
# pylint:disable=redefined-outer-name
"""Integration tests for S3 remote signing against Lakekeeper, which signs every request to the object store."""

from collections.abc import Generator

import pyarrow as pa
import pytest

from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import SignError
from pyiceberg.io import S3_ACCESS_KEY_ID, S3_REMOTE_SIGNING_ENABLED, S3_SECRET_ACCESS_KEY, S3_SIGNER
from pyiceberg.io.fsspec import FsspecFileIO
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import LongType, NestedField, StringType
from tests.conftest import clean_up

SCHEMA = Schema(
    NestedField(field_id=1, name="id", field_type=LongType(), required=False),
    NestedField(field_id=2, name="category", field_type=StringType(), required=False),
)

ARROW_TABLE = pa.Table.from_pydict(
    {"id": [1, 2, 3, 4], "category": ["a", "b", "c", "a"]},
    schema=SCHEMA.as_arrow(),
)


@pytest.fixture
def table(session_catalog_lakekeeper: Catalog, database_name: str, table_name: str) -> Generator[Table, None, None]:
    session_catalog_lakekeeper.create_namespace(database_name)
    yield session_catalog_lakekeeper.create_table(
        (database_name, table_name),
        schema=SCHEMA,
        partition_spec=PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="category")),
    )
    clean_up(session_catalog_lakekeeper)


@pytest.mark.integration
def test_remote_signing_file_io(table: Table) -> None:
    assert isinstance(table.io, FsspecFileIO)
    assert table.io.properties[S3_SIGNER] == "S3V4RestSigner"
    assert table.io.properties[S3_REMOTE_SIGNING_ENABLED] == "true"
    assert S3_ACCESS_KEY_ID not in table.io.properties
    assert S3_SECRET_ACCESS_KEY not in table.io.properties


@pytest.mark.integration
def test_remote_signing_append_and_scan(table: Table) -> None:
    # One data file per partition, written concurrently
    table.append(ARROW_TABLE)

    assert len(list(table.scan().plan_files())) == 3
    assert table.scan().to_arrow().sort_by("id") == ARROW_TABLE


@pytest.mark.integration
def test_remote_signing_delete(table: Table) -> None:
    table.append(ARROW_TABLE)
    data_file = next(iter(table.scan().plan_files())).file.file_path
    assert table.io.new_input(data_file).exists()

    # Goes through DeleteObjects, which needs the request body to be signed
    table.io.delete(data_file)

    assert not table.io.new_input(data_file).exists()


@pytest.mark.integration
def test_remote_signing_rejects_location_outside_table(table: Table) -> None:
    with pytest.raises(SignError, match="Failed to sign request"):
        table.io.new_input(f"{table.location()}-other/data.parquet").open()
