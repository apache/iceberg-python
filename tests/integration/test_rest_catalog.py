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

import time

import pyarrow as pa
import pytest
from pytest_lazy_fixtures import lf

from pyiceberg.catalog.rest import SNAPSHOT_LOADING_MODE, RestCatalog
from pyiceberg.exceptions import NoSuchViewError
from pyiceberg.schema import Schema
from pyiceberg.view.metadata import SQLViewRepresentation, ViewVersion

TEST_NAMESPACE_IDENTIFIER = "TEST NS"


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog")])
def test_namespace_exists(catalog: RestCatalog) -> None:
    if not catalog.namespace_exists(TEST_NAMESPACE_IDENTIFIER):
        catalog.create_namespace(TEST_NAMESPACE_IDENTIFIER)

    assert catalog.namespace_exists(TEST_NAMESPACE_IDENTIFIER)


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog")])
def test_namespace_not_exists(catalog: RestCatalog) -> None:
    if catalog.namespace_exists(TEST_NAMESPACE_IDENTIFIER):
        catalog.drop_namespace(TEST_NAMESPACE_IDENTIFIER)

    assert not catalog.namespace_exists(TEST_NAMESPACE_IDENTIFIER)


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog")])
def test_create_namespace_if_not_exists(catalog: RestCatalog) -> None:
    if catalog.namespace_exists(TEST_NAMESPACE_IDENTIFIER):
        catalog.drop_namespace(TEST_NAMESPACE_IDENTIFIER)

    catalog.create_namespace_if_not_exists(TEST_NAMESPACE_IDENTIFIER)

    assert catalog.namespace_exists(TEST_NAMESPACE_IDENTIFIER)


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog")])
def test_create_namespace_if_already_existing(catalog: RestCatalog) -> None:
    if not catalog.namespace_exists(TEST_NAMESPACE_IDENTIFIER):
        catalog.create_namespace(TEST_NAMESPACE_IDENTIFIER)

    catalog.create_namespace_if_not_exists(TEST_NAMESPACE_IDENTIFIER)

    assert catalog.namespace_exists(TEST_NAMESPACE_IDENTIFIER)


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog")])
def test_load_view(catalog: RestCatalog, table_schema_nested: Schema, database_name: str, view_name: str) -> None:
    identifier = (database_name, view_name)
    if not catalog.namespace_exists(database_name):
        catalog.create_namespace(database_name)

    view_version = ViewVersion(
        version_id=1,
        schema_id=1,
        timestamp_ms=int(time.time() * 1000),
        summary={},
        representations=[
            SQLViewRepresentation(
                type="sql",
                sql="SELECT 1 as some_col",
                dialect="spark",
            )
        ],
        default_namespace=["default"],
    )
    view = catalog.create_view(identifier, table_schema_nested, view_version=view_version)
    loaded_view = catalog.load_view(identifier)
    assert view.metadata_location is not None
    assert view == loaded_view


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog")])
def test_load_view_with_table_ident(
    catalog: RestCatalog, table_name: str, table_schema_nested: Schema, database_name: str
) -> None:
    table_identifier = (database_name, table_name)
    if not catalog.namespace_exists(database_name):
        catalog.create_namespace(database_name)

    if not catalog.table_exists(table_identifier):
        catalog.create_table(table_identifier, table_schema_nested)

    assert catalog.table_exists(table_identifier)
    with pytest.raises(NoSuchViewError):
        catalog.load_view(table_identifier)


@pytest.mark.integration
def test_refs_snapshot_loading_mode_reads_all_snapshots(
    session_catalog: RestCatalog, table_name: str, database_name: str
) -> None:
    identifier = (database_name, table_name)
    session_catalog.create_namespace_if_not_exists(database_name)
    table = session_catalog.create_table(identifier, schema=pa.schema([("id", pa.int64())]))
    for i in range(3):
        table.append(pa.table({"id": [i]}))
    first = table.history()[0]

    refs_catalog = RestCatalog("rest", **{**session_catalog.properties, SNAPSHOT_LOADING_MODE: "refs"})
    # The server leaves out the two older snapshots, because no branch or tag references them.
    assert len(refs_catalog._load_table_response(identifier, "refs").metadata.snapshots) == 1
    refs_table = refs_catalog.load_table(identifier)

    assert sorted(refs_table.incremental_append_scan().to_arrow()["id"].to_pylist()) == [0, 1, 2]
    assert (as_of := refs_table.snapshot_as_of_timestamp(first.timestamp_ms)) is not None
    assert as_of.snapshot_id == first.snapshot_id
