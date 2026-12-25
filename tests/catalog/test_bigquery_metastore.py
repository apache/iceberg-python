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
import copy
import os
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pyarrow as pa
import pytest
from google.api_core.exceptions import Conflict, NotFound, PreconditionFailed
from google.cloud.bigquery import Dataset, DatasetReference, Table, TableReference
from google.cloud.bigquery.external_config import ExternalCatalogDatasetOptions, ExternalCatalogTableOptions
from pytest_mock import MockFixture

from pyiceberg.catalog.bigquery_metastore import ICEBERG_TABLE_TYPE_VALUE, TABLE_TYPE_PROP, BigQueryMetastoreCatalog
from pyiceberg.exceptions import (
    CommitFailedException,
    NamespaceAlreadyExistsError,
    NoSuchIcebergTableError,
    NoSuchNamespaceError,
    NoSuchTableError,
    TableAlreadyExistsError,
    ValidationException,
)
from pyiceberg.schema import Schema
from pyiceberg.table.update import AssertCurrentSchemaId, SetPropertiesUpdate
from pyiceberg.types import StringType


def dataset_mock() -> Dataset:
    d = Dataset(DatasetReference(dataset_id="my-dataset", project="my-project"))
    d.external_catalog_dataset_options = ExternalCatalogDatasetOptions(
        default_storage_location_uri="gs://test-bucket/iceberg-dataset"
    )
    return d


def table_mock() -> Table:
    t = Table(TableReference(dataset_ref=DatasetReference(dataset_id="my-dataset", project="my-project"), table_id="my-table"))
    t.external_catalog_table_options = ExternalCatalogTableOptions(
        parameters={
            "metadata_location": "gs://alexstephen-test-bq-bucket/my_iceberg_database_aaaaaaaaaaaaaaaaaaaa.db/my_iceberg_table-bbbbbbbbbbbbbbbbbbbb/metadata/12343-aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa.metadata",
            TABLE_TYPE_PROP: ICEBERG_TABLE_TYPE_VALUE,
        }
    )
    return t


def test_create_table_with_database_location(
    mocker: MockFixture, _bucket_initialize: None, table_schema_nested: Schema, gcp_dataset_name: str, table_name: str
) -> None:
    # Setup mocks for GCP.
    client_mock = MagicMock()
    client_mock.get_dataset.return_value = dataset_mock()
    client_mock.get_table.return_value = table_mock()

    # Setup mocks for GCS.
    file_mock = MagicMock()

    mocker.patch("pyiceberg.catalog.bigquery_metastore.Client", return_value=client_mock)
    mocker.patch("pyiceberg.catalog.bigquery_metastore.FromInputFile.table_metadata", return_value=file_mock)
    mocker.patch.dict(os.environ, values={"PYICEBERG_LEGACY_CURRENT_SNAPSHOT_ID": "True"})
    mocker.patch("pyiceberg.catalog.ToOutputFile.table_metadata", return_value=None)

    catalog_name = "test_ddb_catalog"
    identifier = (gcp_dataset_name, table_name)
    test_catalog = BigQueryMetastoreCatalog(
        catalog_name, **{"gcp.bigquery.project-id": "alexstephen-test-1", "warehouse": "gs://alexstephen-test-bq-bucket/"}
    )
    test_catalog.create_namespace(namespace=gcp_dataset_name)
    table = test_catalog.create_table(identifier, table_schema_nested)
    assert table.name() == identifier


def test_drop_table_with_database_location(
    mocker: MockFixture, _bucket_initialize: None, table_schema_nested: Schema, gcp_dataset_name: str, table_name: str
) -> None:
    # Setup mocks for GCP.
    client_mock = MagicMock()
    client_mock.get_dataset.return_value = dataset_mock()
    client_mock.get_table.return_value = table_mock()

    # Setup mocks for GCS.
    file_mock = MagicMock()

    mocker.patch("pyiceberg.catalog.bigquery_metastore.Client", return_value=client_mock)
    mocker.patch("pyiceberg.catalog.bigquery_metastore.FromInputFile.table_metadata", return_value=file_mock)
    mocker.patch.dict(os.environ, values={"PYICEBERG_LEGACY_CURRENT_SNAPSHOT_ID": "True"})
    mocker.patch("pyiceberg.catalog.ToOutputFile.table_metadata", return_value=None)

    catalog_name = "test_ddb_catalog"
    identifier = (gcp_dataset_name, table_name)
    test_catalog = BigQueryMetastoreCatalog(
        catalog_name, **{"gcp.bigquery.project-id": "alexstephen-test-1", "warehouse": "gs://alexstephen-test-bq-bucket/"}
    )
    test_catalog.create_namespace(namespace=gcp_dataset_name)
    test_catalog.create_table(identifier, table_schema_nested)
    test_catalog.drop_table(identifier)

    client_mock.get_table.side_effect = NotFound("Table Not Found")
    mocker.patch("pyiceberg.catalog.bigquery_metastore.Client", return_value=client_mock)

    # Expect that the table no longer exists.
    try:
        test_catalog.load_table(identifier)
        raise AssertionError
    except NoSuchTableError:
        assert True


def test_drop_table_that_does_not_exist(mocker: MockFixture, gcp_dataset_name: str, table_name: str) -> None:
    client_mock = MagicMock()
    client_mock.get_table.side_effect = NotFound("Not found: Table")
    mocker.patch("pyiceberg.catalog.bigquery_metastore.Client", return_value=client_mock)
    mocker.patch.dict(os.environ, values={"PYICEBERG_LEGACY_CURRENT_SNAPSHOT_ID": "True"})
    catalog = BigQueryMetastoreCatalog("test_catalog", **{"gcp.bigquery.project-id": "my-project"})

    with pytest.raises(NoSuchTableError, match=f"^Table does not exist: {gcp_dataset_name}.{table_name}$"):
        catalog.drop_table((gcp_dataset_name, table_name))

    client_mock.delete_table.assert_not_called()


def test_drop_table_deleted_after_get(mocker: MockFixture, gcp_dataset_name: str, table_name: str) -> None:
    client_mock = MagicMock()
    client_mock.get_table.return_value = table_mock()
    client_mock.delete_table.side_effect = NotFound("Not found: Table")
    mocker.patch("pyiceberg.catalog.bigquery_metastore.Client", return_value=client_mock)
    mocker.patch.dict(os.environ, values={"PYICEBERG_LEGACY_CURRENT_SNAPSHOT_ID": "True"})
    catalog = BigQueryMetastoreCatalog("test_catalog", **{"gcp.bigquery.project-id": "my-project"})

    with pytest.raises(NoSuchTableError, match=f"^Table does not exist: {gcp_dataset_name}.{table_name}$"):
        catalog.drop_table((gcp_dataset_name, table_name))


@pytest.mark.parametrize("table_type", [ICEBERG_TABLE_TYPE_VALUE, "iceberg"])
def test_drop_table_deletes_iceberg_table(mocker: MockFixture, gcp_dataset_name: str, table_name: str, table_type: str) -> None:
    bq_table = table_mock()
    bq_table.external_catalog_table_options = ExternalCatalogTableOptions(
        parameters={"metadata_location": "gs://bucket/metadata.json", TABLE_TYPE_PROP: table_type}
    )
    client_mock = MagicMock()
    client_mock.get_table.return_value = bq_table
    mocker.patch("pyiceberg.catalog.bigquery_metastore.Client", return_value=client_mock)
    mocker.patch.dict(os.environ, values={"PYICEBERG_LEGACY_CURRENT_SNAPSHOT_ID": "True"})
    catalog = BigQueryMetastoreCatalog("test_catalog", **{"gcp.bigquery.project-id": "my-project"})

    catalog.drop_table((gcp_dataset_name, table_name))

    expected_ref = TableReference(
        dataset_ref=DatasetReference(project="my-project", dataset_id=gcp_dataset_name), table_id=table_name
    )
    client_mock.get_table.assert_called_once_with(expected_ref)
    client_mock.delete_table.assert_called_once_with(expected_ref)


def view_mock() -> Table:
    view = Table(TableReference(dataset_ref=DatasetReference(dataset_id="my-dataset", project="my-project"), table_id="my-view"))
    view.view_query = "SELECT 1"
    return view


def native_table_mock() -> Table:
    return Table(TableReference(dataset_ref=DatasetReference(dataset_id="my-dataset", project="my-project"), table_id="my-table"))


def external_table_mock(parameters: dict[str, str] | None) -> Table:
    t = native_table_mock()
    t.external_catalog_table_options = ExternalCatalogTableOptions(parameters=parameters)
    return t


@pytest.mark.parametrize(
    "bq_table_factory",
    [
        view_mock,
        native_table_mock,
        lambda: external_table_mock(None),
        lambda: external_table_mock({"metadata_location": "gs://bucket/metadata.json", TABLE_TYPE_PROP: "HIVE"}),
        lambda: external_table_mock({TABLE_TYPE_PROP: ICEBERG_TABLE_TYPE_VALUE}),
    ],
    ids=["view", "native-table", "no-parameters", "non-iceberg-external-table", "missing-metadata-location"],
)
def test_drop_table_does_not_delete_non_iceberg_table(
    mocker: MockFixture, gcp_dataset_name: str, table_name: str, bq_table_factory: Callable[[], Table]
) -> None:
    client_mock = MagicMock()
    client_mock.get_table.return_value = bq_table_factory()
    mocker.patch("pyiceberg.catalog.bigquery_metastore.Client", return_value=client_mock)
    mocker.patch.dict(os.environ, values={"PYICEBERG_LEGACY_CURRENT_SNAPSHOT_ID": "True"})
    catalog = BigQueryMetastoreCatalog("test_catalog", **{"gcp.bigquery.project-id": "my-project"})

    with pytest.raises(NoSuchIcebergTableError, match=f"^Table is not a valid Iceberg table: {gcp_dataset_name}.{table_name}$"):
        catalog.drop_table((gcp_dataset_name, table_name))

    client_mock.delete_table.assert_not_called()


def test_drop_namespace(mocker: MockFixture, gcp_dataset_name: str) -> None:
    client_mock = MagicMock()
    mocker.patch("pyiceberg.catalog.bigquery_metastore.Client", return_value=client_mock)
    mocker.patch.dict(os.environ, values={"PYICEBERG_LEGACY_CURRENT_SNAPSHOT_ID": "True"})

    catalog_name = "test_catalog"
    test_catalog = BigQueryMetastoreCatalog(catalog_name, **{"gcp.bigquery.project-id": "alexstephen-test-1"})

    test_catalog.drop_namespace(gcp_dataset_name)
    client_mock.delete_dataset.assert_called_once()
    args, _ = client_mock.delete_dataset.call_args
    assert isinstance(args[0], Dataset)
    assert args[0].dataset_id == gcp_dataset_name


def test_create_namespace_already_exists(mocker: MockFixture, gcp_dataset_name: str) -> None:
    client_mock = MagicMock()
    client_mock.create_dataset.side_effect = Conflict("Already Exists")
    mocker.patch("pyiceberg.catalog.bigquery_metastore.Client", return_value=client_mock)
    mocker.patch.dict(os.environ, values={"PYICEBERG_LEGACY_CURRENT_SNAPSHOT_ID": "True"})
    catalog = BigQueryMetastoreCatalog(
        "test_catalog", **{"gcp.bigquery.project-id": "my-project", "warehouse": "gs://test-bucket/warehouse"}
    )

    with pytest.raises(NamespaceAlreadyExistsError, match=f"^Namespace {gcp_dataset_name} already exists$"):
        catalog.create_namespace(gcp_dataset_name)


def test_list_tables(mocker: MockFixture, gcp_dataset_name: str) -> None:
    client_mock = MagicMock()

    # Mock list_tables to return an iterator of TableListItem
    table_list_item_1 = MagicMock()
    table_list_item_1.table_id = "iceberg_table_A"
    table_list_item_1.reference = TableReference(
        dataset_ref=DatasetReference(project="my-project", dataset_id=gcp_dataset_name), table_id="iceberg_table_A"
    )

    table_list_item_2 = MagicMock()
    table_list_item_2.table_id = "iceberg_table_B"
    table_list_item_2.reference = TableReference(
        dataset_ref=DatasetReference(project="my-project", dataset_id=gcp_dataset_name), table_id="iceberg_table_B"
    )

    client_mock.list_tables.return_value = iter([table_list_item_1, table_list_item_2])

    # Mock get_table to always return a table that is considered an Iceberg table.
    # The table_mock() function already creates a table with the necessary Iceberg properties.
    client_mock.get_table.return_value = table_mock()

    mocker.patch("pyiceberg.catalog.bigquery_metastore.Client", return_value=client_mock)
    mocker.patch.dict(os.environ, values={"PYICEBERG_LEGACY_CURRENT_SNAPSHOT_ID": "True"})

    catalog_name = "test_catalog"
    test_catalog = BigQueryMetastoreCatalog(catalog_name, **{"gcp.bigquery.project-id": "my-project"})

    tables = test_catalog.list_tables(gcp_dataset_name)

    # Assert that all tables returned by client.list_tables are listed
    assert len(tables) == 2
    assert (gcp_dataset_name, "iceberg_table_A") in tables
    assert (gcp_dataset_name, "iceberg_table_B") in tables

    client_mock.list_tables.assert_called_once_with(dataset=DatasetReference(project="my-project", dataset_id=gcp_dataset_name))


def test_list_namespaces(mocker: MockFixture) -> None:
    client_mock = MagicMock()
    dataset_item_1 = Dataset(DatasetReference(project="my-project", dataset_id="dataset1"))
    dataset_item_2 = Dataset(DatasetReference(project="my-project", dataset_id="dataset2"))
    client_mock.list_datasets.return_value = iter([dataset_item_1, dataset_item_2])

    mocker.patch("pyiceberg.catalog.bigquery_metastore.Client", return_value=client_mock)
    mocker.patch.dict(os.environ, values={"PYICEBERG_LEGACY_CURRENT_SNAPSHOT_ID": "True"})

    catalog_name = "test_catalog"
    test_catalog = BigQueryMetastoreCatalog(catalog_name, **{"gcp.bigquery.project-id": "my-project"})

    namespaces = test_catalog.list_namespaces()
    assert len(namespaces) == 2
    assert ("dataset1",) in namespaces
    assert ("dataset2",) in namespaces
    client_mock.list_datasets.assert_called_once()


def test_load_namespace_properties_rejects_multipart_namespace(mocker: MockFixture) -> None:
    client_mock = MagicMock()
    mocker.patch("pyiceberg.catalog.bigquery_metastore.Client", return_value=client_mock)
    mocker.patch.dict(os.environ, values={"PYICEBERG_LEGACY_CURRENT_SNAPSHOT_ID": "True"})
    catalog = BigQueryMetastoreCatalog("test_catalog", **{"gcp.bigquery.project-id": "my-project"})

    with pytest.raises(NoSuchNamespaceError, match="hierarchical namespaces are not supported"):
        catalog.load_namespace_properties(("dataset", "table"))

    client_mock.get_dataset.assert_not_called()


def test_both_credential_properties_error_names_the_real_keys(mocker: MockFixture) -> None:
    mocker.patch("pyiceberg.catalog.bigquery_metastore.Client", return_value=MagicMock())
    mocker.patch.dict(os.environ, values={"PYICEBERG_LEGACY_CURRENT_SNAPSHOT_ID": "True"})
    properties = {
        "gcp.bigquery.project-id": "my-project",
        "gcp.bigquery.credential-file": "/path/to/service-account.json",
        "gcp.bigquery.credentials-info": '{"type": "service_account"}',
    }

    with pytest.raises(ValueError) as exc_info:
        BigQueryMetastoreCatalog("test_catalog", **properties)

    assert str(exc_info.value) == "Cannot specify both `gcp.bigquery.credential-file` and `gcp.bigquery.credentials-info`"


class FakeBigQueryClient:
    """Keep BigQuery tables in memory and change the etag on every write, like the BigQuery API does."""

    def __init__(self) -> None:
        self.tables: dict[str, dict[str, Any]] = {}
        self.updates: list[dict[str, Any]] = []
        self.autodetect_schema: list[bool] = []
        self.etag = 0

    def _store(self, key: str, resource: dict[str, Any]) -> None:
        self.etag += 1
        self.tables[key] = {**copy.deepcopy(resource), "etag": f"etag-{self.etag}"}

    def create_dataset(self, dataset: Dataset) -> None:
        pass

    def get_dataset(self, dataset_ref: DatasetReference) -> Dataset:
        return Dataset(dataset_ref)

    def create_table(self, table: Table) -> None:
        key = str(table.reference)
        if key in self.tables:
            raise Conflict("Already Exists: Table")
        self._store(key, table.to_api_repr())

    def get_table(self, table_ref: TableReference) -> Table:
        key = str(table_ref)
        if key not in self.tables:
            raise NotFound("Not found: Table")
        return Table.from_api_repr(copy.deepcopy(self.tables[key]))

    def update_table(self, table: Table, fields: list[str], autodetect_schema: bool = False) -> None:
        key = str(table.reference)
        if key not in self.tables:
            raise NotFound("Not found: Table")
        if table.etag != self.tables[key]["etag"]:
            raise PreconditionFailed("Precondition check failed.")
        self.updates.append(table._build_resource(fields))
        self.autodetect_schema.append(autodetect_schema)
        self._store(key, {**self.tables[key], **self.updates[-1]})

    def options(self, table_ref: TableReference) -> ExternalCatalogTableOptions:
        options = self.get_table(table_ref).external_catalog_table_options
        assert options is not None
        return options

    def parameters(self, table_ref: TableReference) -> dict[str, Any]:
        parameters = self.options(table_ref).parameters
        assert parameters is not None
        return parameters


@pytest.fixture
def fake_client(mocker: MockFixture) -> FakeBigQueryClient:
    client = FakeBigQueryClient()
    mocker.patch("pyiceberg.catalog.bigquery_metastore.Client", return_value=client)
    mocker.patch.dict(os.environ, values={"PYICEBERG_LEGACY_CURRENT_SNAPSHOT_ID": "True"})
    return client


@pytest.fixture
def local_catalog(fake_client: FakeBigQueryClient, tmp_path: Path) -> BigQueryMetastoreCatalog:
    return BigQueryMetastoreCatalog(
        "test_catalog", **{"gcp.bigquery.project-id": "my-project", "warehouse": f"file://{tmp_path}"}
    )


def bq_table_ref(dataset_name: str, table_name: str) -> TableReference:
    return TableReference(dataset_ref=DatasetReference(project="my-project", dataset_id=dataset_name), table_id=table_name)


def test_commit_table_append(
    local_catalog: BigQueryMetastoreCatalog,
    fake_client: FakeBigQueryClient,
    table_schema_simple: Schema,
    gcp_dataset_name: str,
    table_name: str,
) -> None:
    identifier = (gcp_dataset_name, table_name)
    table_ref = bq_table_ref(gcp_dataset_name, table_name)
    table = local_catalog.create_table(identifier, table_schema_simple)
    created_metadata_location = table.metadata_location
    created_storage_descriptor = fake_client.options(table_ref).storage_descriptor
    assert created_storage_descriptor is not None

    table.append(
        pa.Table.from_pylist(
            [{"foo": "a", "bar": 1, "baz": True}, {"foo": "b", "bar": 2, "baz": False}],
            schema=table_schema_simple.as_arrow(),
        )
    )

    assert table.metadata_location != created_metadata_location
    assert TABLE_TYPE_PROP not in table.metadata.properties
    assert "metadata_location" not in table.metadata.properties

    parameters = fake_client.parameters(table_ref)
    assert parameters["metadata_location"] == table.metadata_location
    assert parameters["previous_metadata_location"] == created_metadata_location
    assert parameters[TABLE_TYPE_PROP] == ICEBERG_TABLE_TYPE_VALUE
    assert parameters["uuid"] == str(table.metadata.table_uuid)
    assert parameters["numFiles"] == "1"
    assert parameters["numRows"] == "2"
    storage_descriptor = fake_client.options(table_ref).storage_descriptor
    assert storage_descriptor is not None
    assert storage_descriptor.to_api_repr() == created_storage_descriptor.to_api_repr()

    loaded = local_catalog.load_table(identifier)
    assert loaded.metadata_location == table.metadata_location
    assert loaded.metadata == table.metadata
    assert loaded.scan().to_arrow().sort_by("bar").column("foo").to_pylist() == ["a", "b"]


def test_commit_table_retries_after_concurrent_append(
    local_catalog: BigQueryMetastoreCatalog,
    fake_client: FakeBigQueryClient,
    table_schema_simple: Schema,
    gcp_dataset_name: str,
    table_name: str,
) -> None:
    identifier = (gcp_dataset_name, table_name)
    table = local_catalog.create_table(identifier, table_schema_simple)
    other_table = local_catalog.load_table(identifier)

    table.append(pa.Table.from_pylist([{"foo": "a", "bar": 1, "baz": True}], schema=table_schema_simple.as_arrow()))
    other_table.append(pa.Table.from_pylist([{"foo": "b", "bar": 2, "baz": False}], schema=table_schema_simple.as_arrow()))

    loaded = local_catalog.load_table(identifier)
    assert loaded.metadata_location == other_table.metadata_location
    assert len(loaded.snapshots()) == 2
    assert loaded.scan().to_arrow().sort_by("bar").column("foo").to_pylist() == ["a", "b"]
    assert fake_client.parameters(bq_table_ref(gcp_dataset_name, table_name))["numRows"] == "2"


def test_commit_table_keeps_connection(
    local_catalog: BigQueryMetastoreCatalog,
    fake_client: FakeBigQueryClient,
    table_schema_simple: Schema,
    gcp_dataset_name: str,
    table_name: str,
) -> None:
    table_ref = bq_table_ref(gcp_dataset_name, table_name)
    table = local_catalog.create_table((gcp_dataset_name, table_name), table_schema_simple)
    fake_client.tables[str(table_ref)]["externalCatalogTableOptions"]["connectionId"] = "my-project.us.my-connection"

    with table.transaction() as transaction:
        transaction.set_properties({"owner": "someone"})

    assert fake_client.options(table_ref).connection_id == "my-project.us.my-connection"
    assert fake_client.parameters(table_ref)["owner"] == "someone"


def test_commit_table_schema_and_properties(
    local_catalog: BigQueryMetastoreCatalog,
    fake_client: FakeBigQueryClient,
    table_schema_simple: Schema,
    gcp_dataset_name: str,
    table_name: str,
) -> None:
    identifier = (gcp_dataset_name, table_name)
    table = local_catalog.create_table(identifier, table_schema_simple)

    with table.transaction() as transaction:
        with transaction.update_schema() as update_schema:
            update_schema.add_column("qux", StringType())
        transaction.set_properties({"owner": "someone"})

    loaded = local_catalog.load_table(identifier)
    assert loaded.schema().find_field("qux").field_type == StringType()
    assert loaded.properties == {"owner": "someone"}
    assert fake_client.parameters(bq_table_ref(gcp_dataset_name, table_name))["owner"] == "someone"
    # Only the options of the table are sent to BigQuery.
    assert len(fake_client.updates) == 1
    assert fake_client.updates[0].keys() == {"externalCatalogTableOptions"}
    # BigQuery must detect the schema again, otherwise it keeps the old schema without "qux".
    assert fake_client.autodetect_schema == [True]


def test_commit_table_without_changes(
    local_catalog: BigQueryMetastoreCatalog,
    fake_client: FakeBigQueryClient,
    table_schema_simple: Schema,
    gcp_dataset_name: str,
    table_name: str,
) -> None:
    table = local_catalog.create_table((gcp_dataset_name, table_name), table_schema_simple)
    bq_table = fake_client.get_table(bq_table_ref(gcp_dataset_name, table_name))

    response = local_catalog.commit_table(table, requirements=(), updates=())

    assert response.metadata_location == table.metadata_location
    assert response.metadata == table.metadata
    assert fake_client.get_table(bq_table_ref(gcp_dataset_name, table_name)).etag == bq_table.etag


def test_commit_table_requirement_not_met(
    local_catalog: BigQueryMetastoreCatalog,
    fake_client: FakeBigQueryClient,
    table_schema_simple: Schema,
    gcp_dataset_name: str,
    table_name: str,
) -> None:
    table = local_catalog.create_table((gcp_dataset_name, table_name), table_schema_simple)
    stale_table = local_catalog.load_table((gcp_dataset_name, table_name))
    with table.update_schema() as update_schema:
        update_schema.add_column("qux", StringType())
    bq_table = fake_client.get_table(bq_table_ref(gcp_dataset_name, table_name))

    with pytest.raises(CommitFailedException, match="current schema id has changed"):
        local_catalog.commit_table(
            stale_table,
            requirements=(AssertCurrentSchemaId(current_schema_id=stale_table.metadata.current_schema_id),),
            updates=(SetPropertiesUpdate(updates={"owner": "someone"}),),
        )

    assert fake_client.get_table(bq_table_ref(gcp_dataset_name, table_name)).etag == bq_table.etag


def test_commit_table_concurrent_update(
    mocker: MockFixture,
    local_catalog: BigQueryMetastoreCatalog,
    fake_client: FakeBigQueryClient,
    table_schema_simple: Schema,
    gcp_dataset_name: str,
    table_name: str,
) -> None:
    identifier = (gcp_dataset_name, table_name)
    table_ref = bq_table_ref(gcp_dataset_name, table_name)
    table = local_catalog.create_table(identifier, table_schema_simple)
    update_table = fake_client.update_table

    def concurrent_update_first(bq_table: Table, fields: list[str], autodetect_schema: bool = False) -> None:
        # Another writer changes the table after this commit has read it.
        update_table(fake_client.get_table(table_ref), fields, autodetect_schema)
        update_table(bq_table, fields, autodetect_schema)

    mocker.patch.object(fake_client, "update_table", side_effect=concurrent_update_first)

    with pytest.raises(
        CommitFailedException,
        match=f"^Cannot commit {gcp_dataset_name}.{table_name} because BigQuery detected a concurrent update to the table$",
    ):
        local_catalog.commit_table(table, requirements=(), updates=(SetPropertiesUpdate(updates={"owner": "someone"}),))

    assert fake_client.parameters(table_ref)["metadata_location"] == table.metadata_location
    assert "owner" not in local_catalog.load_table(identifier).properties


def test_commit_table_without_etag(
    mocker: MockFixture,
    local_catalog: BigQueryMetastoreCatalog,
    fake_client: FakeBigQueryClient,
    table_schema_simple: Schema,
    gcp_dataset_name: str,
    table_name: str,
) -> None:
    table = local_catalog.create_table((gcp_dataset_name, table_name), table_schema_simple)
    del fake_client.tables[str(bq_table_ref(gcp_dataset_name, table_name))]["etag"]
    update_table = mocker.spy(fake_client, "update_table")
    write_metadata = mocker.spy(local_catalog, "_write_metadata")

    with pytest.raises(ValidationException, match=f"^Etag of legacy table {gcp_dataset_name}.{table_name} is empty"):
        local_catalog.commit_table(table, requirements=(), updates=(SetPropertiesUpdate(updates={"owner": "someone"}),))

    update_table.assert_not_called()
    write_metadata.assert_not_called()


def test_commit_table_dropped_during_commit(
    mocker: MockFixture,
    local_catalog: BigQueryMetastoreCatalog,
    fake_client: FakeBigQueryClient,
    table_schema_simple: Schema,
    gcp_dataset_name: str,
    table_name: str,
) -> None:
    table = local_catalog.create_table((gcp_dataset_name, table_name), table_schema_simple)
    mocker.patch.object(fake_client, "update_table", side_effect=NotFound("Not found: Table"))

    with pytest.raises(NoSuchTableError, match=f"^Table does not exist: {gcp_dataset_name}.{table_name}$"):
        local_catalog.commit_table(table, requirements=(), updates=(SetPropertiesUpdate(updates={"owner": "someone"}),))


def test_commit_table_does_not_update_non_iceberg_table(
    mocker: MockFixture,
    local_catalog: BigQueryMetastoreCatalog,
    fake_client: FakeBigQueryClient,
    table_schema_simple: Schema,
    gcp_dataset_name: str,
    table_name: str,
) -> None:
    table_ref = bq_table_ref(gcp_dataset_name, table_name)
    table = local_catalog.create_table((gcp_dataset_name, table_name), table_schema_simple)
    view = Table(table_ref)
    view.view_query = "SELECT 1"
    fake_client._store(str(table_ref), view.to_api_repr())
    update_table = mocker.spy(fake_client, "update_table")

    with pytest.raises(NoSuchIcebergTableError, match=f"^Table is not a valid Iceberg table: {gcp_dataset_name}.{table_name}$"):
        local_catalog.commit_table(table, requirements=(), updates=(SetPropertiesUpdate(updates={"owner": "someone"}),))

    update_table.assert_not_called()


def test_create_table_transaction(
    local_catalog: BigQueryMetastoreCatalog,
    fake_client: FakeBigQueryClient,
    table_schema_simple: Schema,
    gcp_dataset_name: str,
    table_name: str,
) -> None:
    identifier = (gcp_dataset_name, table_name)

    with local_catalog.create_table_transaction(identifier, table_schema_simple) as transaction:
        transaction.set_properties({"owner": "someone"})
        with pytest.raises(NoSuchTableError):
            local_catalog.load_table(identifier)

    table = local_catalog.load_table(identifier)
    assert table.schema().as_struct() == table_schema_simple.as_struct()
    assert table.properties == {"owner": "someone"}
    parameters = fake_client.parameters(bq_table_ref(gcp_dataset_name, table_name))
    assert parameters["metadata_location"] == table.metadata_location
    assert "previous_metadata_location" not in parameters


def test_create_table_transaction_table_created_concurrently(
    mocker: MockFixture,
    local_catalog: BigQueryMetastoreCatalog,
    fake_client: FakeBigQueryClient,
    table_schema_simple: Schema,
    gcp_dataset_name: str,
    table_name: str,
) -> None:
    transaction = local_catalog.create_table_transaction((gcp_dataset_name, table_name), table_schema_simple)
    mocker.patch.object(fake_client, "create_table", side_effect=Conflict("Already Exists: Table"))

    with pytest.raises(TableAlreadyExistsError, match=f"^Table {table_name} already exists$"):
        transaction.commit_transaction()
