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
import os
from collections.abc import Callable
from pathlib import Path
from unittest.mock import MagicMock

import pyarrow as pa
import pytest
from google.api_core.exceptions import BadRequest, Conflict, NotFound
from google.cloud.bigquery import Dataset, DatasetReference, Table, TableReference
from google.cloud.bigquery.external_config import ExternalCatalogDatasetOptions, ExternalCatalogTableOptions
from pytest_mock import MockFixture

from pyiceberg.catalog.bigquery_metastore import ICEBERG_TABLE_TYPE_VALUE, TABLE_TYPE_PROP, BigQueryMetastoreCatalog
from pyiceberg.exceptions import (
    NamespaceAlreadyExistsError,
    NamespaceNotEmptyError,
    NoSuchIcebergTableError,
    NoSuchNamespaceError,
    NoSuchTableError,
    TableAlreadyExistsError,
)
from pyiceberg.schema import Schema
from pyiceberg.types import TimestampNanoType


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
    client_mock.get_table.side_effect = [NotFound("Not found: Table"), table_mock()]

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


def test_create_table_already_exists(
    mocker: MockFixture, table_schema_nested: Schema, gcp_dataset_name: str, table_name: str, tmp_path: Path
) -> None:
    client_mock = MagicMock()
    client_mock.get_table.return_value = native_table_mock()
    mocker.patch("pyiceberg.catalog.bigquery_metastore.Client", return_value=client_mock)
    mocker.patch.dict(os.environ, values={"PYICEBERG_LEGACY_CURRENT_SNAPSHOT_ID": "True"})
    catalog = BigQueryMetastoreCatalog("test_catalog", **{"gcp.bigquery.project-id": "my-project"})

    with pytest.raises(TableAlreadyExistsError, match=f"^Table {gcp_dataset_name}.{table_name} already exists$"):
        catalog.create_table((gcp_dataset_name, table_name), table_schema_nested, location=f"file://{tmp_path}")

    assert not list(tmp_path.iterdir())


def test_create_and_register_table_in_missing_namespace(
    mocker: MockFixture, table_schema_nested: Schema, gcp_dataset_name: str, table_name: str, tmp_path: Path
) -> None:
    client_mock = MagicMock()
    client_mock.get_table.side_effect = NotFound("Not found: Dataset")
    client_mock.create_table.side_effect = NotFound("Not found: Dataset")
    mocker.patch("pyiceberg.catalog.bigquery_metastore.Client", return_value=client_mock)
    mocker.patch.dict(os.environ, values={"PYICEBERG_LEGACY_CURRENT_SNAPSHOT_ID": "True"})
    catalog = BigQueryMetastoreCatalog("test_catalog", **{"gcp.bigquery.project-id": "my-project"})
    identifier = (gcp_dataset_name, table_name)

    with pytest.raises(NoSuchNamespaceError, match=f"^Namespace does not exist: {gcp_dataset_name}$"):
        catalog.create_table(identifier, table_schema_nested, location=tmp_path.as_uri())

    # Register the metadata file that the failed create_table has written
    metadata_location = next((tmp_path / "metadata").iterdir()).as_uri()
    with pytest.raises(NoSuchNamespaceError, match=f"^Namespace does not exist: {gcp_dataset_name}$"):
        catalog.register_table(identifier, metadata_location)


def test_create_v3_table_from_pyarrow_schema(mocker: MockFixture, gcp_dataset_name: str, table_name: str) -> None:
    client_mock = MagicMock()
    client_mock.get_dataset.return_value = dataset_mock()
    client_mock.get_table.side_effect = [NotFound("Not found: Table"), table_mock()]
    mocker.patch("pyiceberg.catalog.bigquery_metastore.Client", return_value=client_mock)
    mocker.patch("pyiceberg.catalog.bigquery_metastore.FromInputFile.table_metadata")
    mocker.patch.dict(os.environ, values={"PYICEBERG_LEGACY_CURRENT_SNAPSHOT_ID": "True"})
    write_metadata = mocker.patch("pyiceberg.catalog.ToOutputFile.table_metadata")
    catalog = BigQueryMetastoreCatalog("test", **{"gcp.bigquery.project-id": "my-project", "warehouse": "gs://bucket/"})

    catalog.create_table(
        (gcp_dataset_name, table_name),
        pa.schema([pa.field("ts", pa.timestamp("ns"))]),
        properties={"format-version": "3"},
    )

    metadata = write_metadata.call_args.args[0]
    assert metadata.format_version == 3
    assert metadata.schema().find_type("ts") == TimestampNanoType()


def test_drop_table_with_database_location(
    mocker: MockFixture, _bucket_initialize: None, table_schema_nested: Schema, gcp_dataset_name: str, table_name: str
) -> None:
    # Setup mocks for GCP.
    client_mock = MagicMock()
    client_mock.get_dataset.return_value = dataset_mock()
    client_mock.get_table.side_effect = [NotFound("Not found: Table"), table_mock(), table_mock()]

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
def test_load_table_rejects_non_iceberg_table(
    mocker: MockFixture, gcp_dataset_name: str, table_name: str, bq_table_factory: Callable[[], Table]
) -> None:
    client_mock = MagicMock()
    client_mock.get_table.return_value = bq_table_factory()
    mocker.patch("pyiceberg.catalog.bigquery_metastore.Client", return_value=client_mock)
    mocker.patch.dict(os.environ, values={"PYICEBERG_LEGACY_CURRENT_SNAPSHOT_ID": "True"})
    load_file_io_mock = mocker.patch("pyiceberg.catalog.bigquery_metastore.load_file_io")
    catalog = BigQueryMetastoreCatalog("test_catalog", **{"gcp.bigquery.project-id": "my-project"})

    with pytest.raises(NoSuchIcebergTableError, match=f"^Table is not a valid Iceberg table: {gcp_dataset_name}.{table_name}$"):
        catalog.load_table((gcp_dataset_name, table_name))

    assert not catalog.table_exists((gcp_dataset_name, table_name))
    load_file_io_mock.assert_not_called()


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


def test_drop_non_empty_namespace(mocker: MockFixture, gcp_dataset_name: str) -> None:
    client_mock = MagicMock()
    client_mock.delete_dataset.side_effect = BadRequest(
        f"Dataset my-project:{gcp_dataset_name} is still in use", errors=[{"reason": "resourceInUse"}]
    )
    mocker.patch("pyiceberg.catalog.bigquery_metastore.Client", return_value=client_mock)
    mocker.patch.dict(os.environ, values={"PYICEBERG_LEGACY_CURRENT_SNAPSHOT_ID": "True"})
    catalog = BigQueryMetastoreCatalog("test_catalog", **{"gcp.bigquery.project-id": "my-project"})

    with pytest.raises(NamespaceNotEmptyError, match=f"^Namespace {gcp_dataset_name} is not empty$"):
        catalog.drop_namespace(gcp_dataset_name)


def test_drop_namespace_other_bad_request(mocker: MockFixture, gcp_dataset_name: str) -> None:
    client_mock = MagicMock()
    client_mock.delete_dataset.side_effect = BadRequest("Invalid dataset ID", errors=[{"reason": "invalid"}])
    mocker.patch("pyiceberg.catalog.bigquery_metastore.Client", return_value=client_mock)
    mocker.patch.dict(os.environ, values={"PYICEBERG_LEGACY_CURRENT_SNAPSHOT_ID": "True"})
    catalog = BigQueryMetastoreCatalog("test_catalog", **{"gcp.bigquery.project-id": "my-project"})

    with pytest.raises(BadRequest, match="Invalid dataset ID"):
        catalog.drop_namespace(gcp_dataset_name)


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
