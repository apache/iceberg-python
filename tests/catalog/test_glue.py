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
import json
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from io import BytesIO
from typing import Any
from unittest import mock

import boto3
import pyarrow as pa
import pytest
from botocore.awsrequest import AWSPreparedRequest, AWSResponse
from botocore.credentials import AssumeRoleCredentialFetcher
from botocore.exceptions import ReadTimeoutError
from moto import mock_aws

from pyiceberg.catalog import _get_aws_session_with_assumed_role
from pyiceberg.catalog.glue import GLUE_CONNECTION_S3_TABLES, GlueCatalog
from pyiceberg.exceptions import (
    CommitFailedException,
    CommitStateUnknownException,
    NamespaceAlreadyExistsError,
    NamespaceNotEmptyError,
    NoSuchIcebergTableError,
    NoSuchNamespaceError,
    NoSuchPropertyException,
    NoSuchTableError,
    TableAlreadyExistsError,
)
from pyiceberg.io.pyarrow import schema_to_pyarrow
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.typedef import Properties
from pyiceberg.types import IntegerType
from tests.conftest import (
    BUCKET_NAME,
    TABLE_METADATA_LOCATION_REGEX,
    UNIFIED_AWS_SESSION_PROPERTIES,
)

S3TABLES_WAREHOUSE_LOCATION = "s3tables-warehouse-location"


def _patch_moto_for_s3tables(monkeypatch: pytest.MonkeyPatch) -> None:
    """Patch moto to simulate S3 Tables federated databases.

    Moto does not support FederatedDatabase on GetDatabase responses or
    auto-populating StorageDescriptor.Location for S3 Tables. These patches
    simulate the S3 Tables service behavior so that the GlueCatalog S3 Tables
    code path can be tested end-to-end with moto.
    """
    from moto.glue.models import FakeDatabase, FakeTable

    # Patch 1: Make GetDatabase return FederatedDatabase from the stored input.
    _original_db_as_dict = FakeDatabase.as_dict

    def _db_as_dict_with_federated(self):  # type: ignore
        result = _original_db_as_dict(self)
        if federated := self.input.get("FederatedDatabase"):
            result["FederatedDatabase"] = federated
        return result

    monkeypatch.setattr(FakeDatabase, "as_dict", _db_as_dict_with_federated)

    # Patch 2: When a table is created with format=ICEBERG (the S3 Tables convention),
    # inject a StorageDescriptor.Location to simulate S3 Tables vending a table
    # warehouse location.
    _original_table_init = FakeTable.__init__

    def _table_init_with_location(self, database_name, table_name, table_input, *args, **kwargs):  # type: ignore
        if table_input.get("Parameters", {}).get("format") == "ICEBERG" and "StorageDescriptor" not in table_input:
            table_input = {
                **table_input,
                "StorageDescriptor": {
                    "Columns": [],
                    "Location": f"s3://{S3TABLES_WAREHOUSE_LOCATION}/{database_name}/{table_name}/",
                    "InputFormat": "",
                    "OutputFormat": "",
                    "SerdeInfo": {},
                },
            }
        _original_table_init(self, database_name, table_name, table_input, *args, **kwargs)

    monkeypatch.setattr(FakeTable, "__init__", _table_init_with_location)

    # Create a bucket backing the simulated table warehouse location. S3 Tables manages
    # this storage internally, but in tests moto needs a real bucket for metadata file
    # writes to succeed.
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket=S3TABLES_WAREHOUSE_LOCATION)


def _patch_moto_for_table_versions(monkeypatch: pytest.MonkeyPatch) -> None:
    """Patch moto to reject an UpdateTable with an outdated VersionId, as Glue does."""
    from moto.core.exceptions import JsonRESTError
    from moto.glue.responses import GlueResponse

    _original_update_table = GlueResponse.update_table

    def _update_table_with_version_check(self):  # type: ignore
        table = self.glue_backend.get_table(self.parameters["DatabaseName"], self.parameters["TableInput"]["Name"])
        version_id = table.as_dict()["VersionId"]
        if self.parameters.get("VersionId", version_id) != version_id:
            raise JsonRESTError("ConcurrentModificationException", "Update table failed due to concurrent modifications.")
        return _original_update_table(self)

    monkeypatch.setattr(GlueResponse, "update_table", _update_table_with_version_check)


def _retry_first_attempt(catalog: GlueCatalog, before_retry: Callable[[], None] | None = None) -> None:
    """Make the client send the next update a second time, as when the response to its first attempt is lost."""
    retried = False

    def needs_retry(attempts: int, **kwargs: Any) -> int | None:
        nonlocal retried
        if retried:
            return None
        retried = True
        if before_retry is not None:
            before_retry()
        return 0

    catalog.glue.meta.events.register_first("needs-retry.glue.UpdateTable", needs_retry)


class _RawResponse(BytesIO):
    def stream(self, **kwargs: Any) -> Iterator[bytes]:
        yield self.read()


def _glue_error_response(request: AWSPreparedRequest, status: int, code: str) -> AWSResponse:
    """Return a Glue error response to the request, as Glue would send it."""
    body = json.dumps({"__type": code, "message": "Answered by the test"}).encode()
    return AWSResponse(request.url, status, {}, _RawResponse(body))


def _answer_first_attempt(
    catalog: GlueCatalog,
    answer: Callable[[AWSPreparedRequest], AWSResponse],
    before_answer: Callable[[], None] | None = None,
) -> None:
    """Answer the first attempt of the next update in place of Glue."""
    answered = False

    def before_send(request: AWSPreparedRequest, **kwargs: Any) -> AWSResponse | None:
        nonlocal answered
        if answered:
            return None
        answered = True
        if before_answer is not None:
            before_answer()
        response = answer(request)
        # Moto handles every request sent to an AWS endpoint, including one that is answered here
        request.url = "https://answered.invalid/"
        return response

    catalog.glue.meta.events.register_first("before-send.glue.UpdateTable", before_send)


def _raise_read_timeout(request: AWSPreparedRequest) -> AWSResponse:
    raise ReadTimeoutError(endpoint_url=request.url)


def _server_error(request: AWSPreparedRequest) -> AWSResponse:
    return _glue_error_response(request, 500, "InternalServiceException")


def _glue_catalog(moto_endpoint_url: str, database_name: str, **properties: Any) -> GlueCatalog:
    """Create a Glue catalog with a database, writing to the moto bucket."""
    catalog = GlueCatalog("glue", **{"s3.endpoint": moto_endpoint_url, "warehouse": f"s3://{BUCKET_NAME}", **properties})
    catalog.create_namespace(namespace=database_name)
    return catalog


def _other_writer(catalog: GlueCatalog) -> GlueCatalog:
    """Return another catalog for the same Glue tables, with its own client."""
    return GlueCatalog("glue", **catalog.properties)


@mock_aws
def test_create_table_with_database_location(
    _glue: boto3.client,
    _bucket_initialize: None,
    moto_endpoint_url: str,
    table_schema_nested: Schema,
    database_name: str,
    table_name: str,
) -> None:
    catalog_name = "glue"
    identifier = (database_name, table_name)
    test_catalog = GlueCatalog(catalog_name, client=None, **{"s3.endpoint": moto_endpoint_url})
    test_catalog.create_namespace(namespace=database_name, properties={"location": f"s3://{BUCKET_NAME}/{database_name}.db"})
    table = test_catalog.create_table(identifier, table_schema_nested)
    assert table.name() == identifier
    assert TABLE_METADATA_LOCATION_REGEX.match(table.metadata_location)
    assert test_catalog._parse_metadata_version(table.metadata_location) == 0

    # Ensure schema is also pushed to Glue
    table_info = _glue.get_table(
        DatabaseName=database_name,
        Name=table_name,
    )
    storage_descriptor = table_info["Table"]["StorageDescriptor"]
    columns = storage_descriptor["Columns"]
    assert len(columns) == len(table_schema_nested.fields)
    assert columns[0] == {
        "Name": "foo",
        "Type": "string",
        "Parameters": {"iceberg.field.id": "1", "iceberg.field.optional": "true", "iceberg.field.current": "true"},
    }

    assert storage_descriptor["Location"] == f"s3://{BUCKET_NAME}/{database_name}.db/{table_name}"


@mock_aws
def test_remove_unset_properties_writes_no_new_metadata(
    _glue: boto3.client,
    _bucket_initialize: None,
    moto_endpoint_url: str,
    table_schema_nested: Schema,
    database_name: str,
    table_name: str,
) -> None:
    catalog_name = "glue"
    identifier = (database_name, table_name)
    test_catalog = GlueCatalog(catalog_name, client=None, **{"s3.endpoint": moto_endpoint_url})
    test_catalog.create_namespace(namespace=database_name, properties={"location": f"s3://{BUCKET_NAME}/{database_name}.db"})
    table = test_catalog.create_table(identifier, table_schema_nested, properties={"a": "1"})

    metadata_location = table.metadata_location
    table.transaction().remove_properties("missing").commit_transaction()

    loaded = test_catalog.load_table(identifier)
    assert loaded.properties["a"] == "1"
    # Nothing was removed, so the staged metadata equals the current metadata and the
    # catalog must skip the commit instead of writing a metadata version that changes nothing
    assert loaded.metadata_location == metadata_location


@mock_aws
def test_create_v1_table(
    _bucket_initialize: None,
    _glue: boto3.client,
    moto_endpoint_url: str,
    table_schema_nested: Schema,
    database_name: str,
    table_name: str,
) -> None:
    catalog_name = "glue"
    test_catalog = GlueCatalog(catalog_name, client=None, **{"s3.endpoint": moto_endpoint_url})
    test_catalog.create_namespace(namespace=database_name, properties={"location": f"s3://{BUCKET_NAME}/{database_name}.db"})
    table = test_catalog.create_table(
        (database_name, table_name), table_schema_nested, properties={"format-version": "1", "enabled": True}
    )
    assert table.format_version == 1

    table_info = _glue.get_table(
        DatabaseName=database_name,
        Name=table_name,
    )
    assert table_info["Table"]["Parameters"] == {
        "table_type": "ICEBERG",
        "metadata_location": table.metadata_location,
        "enabled": "true",
    }

    storage_descriptor = table_info["Table"]["StorageDescriptor"]
    columns = storage_descriptor["Columns"]
    assert len(columns) == len(table_schema_nested.fields)
    assert columns[0] == {
        "Name": "foo",
        "Type": "string",
        "Parameters": {"iceberg.field.id": "1", "iceberg.field.optional": "true", "iceberg.field.current": "true"},
    }

    assert storage_descriptor["Location"] == f"s3://{BUCKET_NAME}/{database_name}.db/{table_name}"


@mock_aws
def test_create_table_with_default_warehouse(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_nested: Schema, database_name: str, table_name: str
) -> None:
    catalog_name = "glue"
    identifier = (database_name, table_name)
    test_catalog = GlueCatalog(
        catalog_name, client=None, **{"s3.endpoint": moto_endpoint_url, "warehouse": f"s3://{BUCKET_NAME}"}
    )
    test_catalog.create_namespace(namespace=database_name)
    table = test_catalog.create_table(identifier, table_schema_nested)
    assert table.name() == identifier
    assert TABLE_METADATA_LOCATION_REGEX.match(table.metadata_location)
    assert test_catalog._parse_metadata_version(table.metadata_location) == 0


@mock_aws
def test_create_table_with_given_location(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_nested: Schema, database_name: str, table_name: str
) -> None:
    catalog_name = "glue"
    identifier = (database_name, table_name)
    test_catalog = GlueCatalog(catalog_name, client=None, **{"s3.endpoint": moto_endpoint_url})
    test_catalog.create_namespace(namespace=database_name)
    table = test_catalog.create_table(
        identifier=identifier, schema=table_schema_nested, location=f"s3://{BUCKET_NAME}/{database_name}.db/{table_name}"
    )
    assert table.name() == identifier
    assert TABLE_METADATA_LOCATION_REGEX.match(table.metadata_location)
    assert test_catalog._parse_metadata_version(table.metadata_location) == 0


@mock_aws
def test_create_table_removes_trailing_slash_in_location(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_nested: Schema, database_name: str, table_name: str
) -> None:
    catalog_name = "glue"
    identifier = (database_name, table_name)
    test_catalog = GlueCatalog(catalog_name, client=None, **{"s3.endpoint": moto_endpoint_url})
    test_catalog.create_namespace(namespace=database_name)
    location = f"s3://{BUCKET_NAME}/{database_name}.db/{table_name}"
    table = test_catalog.create_table(identifier=identifier, schema=table_schema_nested, location=f"{location}/")
    assert table.name() == identifier
    assert table.location() == location
    assert TABLE_METADATA_LOCATION_REGEX.match(table.metadata_location)
    assert test_catalog._parse_metadata_version(table.metadata_location) == 0


@mock_aws
def test_create_table_with_pyarrow_schema(
    _bucket_initialize: None,
    moto_endpoint_url: str,
    pyarrow_schema_simple_without_ids: pa.Schema,
    database_name: str,
    table_name: str,
) -> None:
    catalog_name = "glue"
    identifier = (database_name, table_name)
    test_catalog = GlueCatalog(catalog_name, client=None, **{"s3.endpoint": moto_endpoint_url})
    test_catalog.create_namespace(namespace=database_name)
    table = test_catalog.create_table(
        identifier=identifier,
        schema=pyarrow_schema_simple_without_ids,
        location=f"s3://{BUCKET_NAME}/{database_name}.db/{table_name}",
    )
    assert table.name() == identifier
    assert TABLE_METADATA_LOCATION_REGEX.match(table.metadata_location)
    assert test_catalog._parse_metadata_version(table.metadata_location) == 0


@mock_aws
def test_create_table_with_no_location(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_nested: Schema, database_name: str, table_name: str
) -> None:
    catalog_name = "glue"
    identifier = (database_name, table_name)
    test_catalog = GlueCatalog(catalog_name, client=None, **{"s3.endpoint": moto_endpoint_url})
    test_catalog.create_namespace(namespace=database_name)
    with pytest.raises(ValueError):
        test_catalog.create_table(identifier=identifier, schema=table_schema_nested)


@mock_aws
def test_create_table_with_strips(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_nested: Schema, database_name: str, table_name: str
) -> None:
    catalog_name = "glue"
    identifier = (database_name, table_name)
    test_catalog = GlueCatalog(catalog_name, client=None, **{"s3.endpoint": moto_endpoint_url})
    test_catalog.create_namespace(namespace=database_name, properties={"location": f"s3://{BUCKET_NAME}/{database_name}.db/"})
    table = test_catalog.create_table(identifier, table_schema_nested)
    assert table.name() == identifier
    assert TABLE_METADATA_LOCATION_REGEX.match(table.metadata_location)
    assert test_catalog._parse_metadata_version(table.metadata_location) == 0


@mock_aws
def test_create_table_with_strips_bucket_root(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_nested: Schema, database_name: str, table_name: str
) -> None:
    identifier = (database_name, table_name)
    test_catalog = GlueCatalog("glue", client=None, **{"s3.endpoint": moto_endpoint_url, "warehouse": f"s3://{BUCKET_NAME}/"})
    test_catalog.create_namespace(namespace=database_name)
    table_strip = test_catalog.create_table(identifier, table_schema_nested)
    assert table_strip.name() == identifier
    assert TABLE_METADATA_LOCATION_REGEX.match(table_strip.metadata_location)
    assert test_catalog._parse_metadata_version(table_strip.metadata_location) == 0


@mock_aws
def test_create_table_with_no_database(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_nested: Schema, database_name: str, table_name: str
) -> None:
    identifier = (database_name, table_name)
    test_catalog = GlueCatalog("glue", client=None, **{"s3.endpoint": moto_endpoint_url})
    with pytest.raises(NoSuchNamespaceError):
        test_catalog.create_table(identifier=identifier, schema=table_schema_nested)


@mock_aws
def test_create_table_with_glue_catalog_id(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_nested: Schema, database_name: str, table_name: str
) -> None:
    catalog_name = "glue"
    catalog_id = "444444444444"
    identifier = (database_name, table_name)
    test_catalog = GlueCatalog(
        catalog_name, client=None, **{"s3.endpoint": moto_endpoint_url, "warehouse": f"s3://{BUCKET_NAME}", "glue.id": catalog_id}
    )
    test_catalog.create_namespace(namespace=database_name)
    table = test_catalog.create_table(identifier, table_schema_nested)
    assert table.name() == identifier
    assert TABLE_METADATA_LOCATION_REGEX.match(table.metadata_location)
    assert test_catalog._parse_metadata_version(table.metadata_location) == 0

    glue = boto3.client("glue")
    databases = glue.get_databases()
    assert databases["DatabaseList"][0]["CatalogId"] == catalog_id


@mock_aws
def test_create_duplicated_table(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_nested: Schema, database_name: str, table_name: str
) -> None:
    identifier = (database_name, table_name)
    test_catalog = GlueCatalog("glue", client=None, **{"s3.endpoint": moto_endpoint_url, "warehouse": f"s3://{BUCKET_NAME}/"})
    test_catalog.create_namespace(namespace=database_name)
    test_catalog.create_table(identifier, table_schema_nested)
    with pytest.raises(TableAlreadyExistsError):
        test_catalog.create_table(identifier, table_schema_nested)


@mock_aws
def test_load_table(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_nested: Schema, database_name: str, table_name: str
) -> None:
    catalog_name = "glue"
    identifier = (database_name, table_name)
    test_catalog = GlueCatalog(
        catalog_name, client=None, **{"s3.endpoint": moto_endpoint_url, "warehouse": f"s3://{BUCKET_NAME}/"}
    )
    test_catalog.create_namespace(namespace=database_name)
    test_catalog.create_table(identifier, table_schema_nested)
    table = test_catalog.load_table(identifier)
    assert table.name() == identifier
    assert TABLE_METADATA_LOCATION_REGEX.match(table.metadata_location)
    assert test_catalog._parse_metadata_version(table.metadata_location) == 0


@mock_aws
def test_load_table_from_self_identifier(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_nested: Schema, database_name: str, table_name: str
) -> None:
    catalog_name = "glue"
    identifier = (database_name, table_name)
    test_catalog = GlueCatalog(
        catalog_name, client=None, **{"s3.endpoint": moto_endpoint_url, "warehouse": f"s3://{BUCKET_NAME}/"}
    )
    test_catalog.create_namespace(namespace=database_name)
    intermediate = test_catalog.create_table(identifier, table_schema_nested)
    table = test_catalog.load_table(intermediate.name())
    assert table.name() == identifier
    assert TABLE_METADATA_LOCATION_REGEX.match(table.metadata_location)


@mock_aws
def test_load_non_exist_table(_bucket_initialize: None, moto_endpoint_url: str, database_name: str, table_name: str) -> None:
    identifier = (database_name, table_name)
    test_catalog = GlueCatalog("glue", client=None, **{"s3.endpoint": moto_endpoint_url, "warehouse": f"s3://{BUCKET_NAME}/"})
    test_catalog.create_namespace(namespace=database_name)
    with pytest.raises(NoSuchTableError):
        test_catalog.load_table(identifier)


@mock_aws
def test_drop_table(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_nested: Schema, database_name: str, table_name: str
) -> None:
    catalog_name = "glue"
    identifier = (database_name, table_name)
    test_catalog = GlueCatalog(
        catalog_name, client=None, **{"s3.endpoint": moto_endpoint_url, "warehouse": f"s3://{BUCKET_NAME}/"}
    )
    test_catalog.create_namespace(namespace=database_name)
    test_catalog.create_table(identifier, table_schema_nested)
    table = test_catalog.load_table(identifier)
    assert table.name() == identifier
    assert TABLE_METADATA_LOCATION_REGEX.match(table.metadata_location)
    test_catalog.drop_table(identifier)
    with pytest.raises(NoSuchTableError):
        test_catalog.load_table(identifier)


@mock_aws
def test_drop_table_from_self_identifier(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_nested: Schema, database_name: str, table_name: str
) -> None:
    catalog_name = "glue"
    identifier = (database_name, table_name)
    test_catalog = GlueCatalog(
        catalog_name, client=None, **{"s3.endpoint": moto_endpoint_url, "warehouse": f"s3://{BUCKET_NAME}/"}
    )
    test_catalog.create_namespace(namespace=database_name)
    test_catalog.create_table(identifier, table_schema_nested)
    table = test_catalog.load_table(identifier)
    assert table.name() == identifier
    assert TABLE_METADATA_LOCATION_REGEX.match(table.metadata_location)
    test_catalog.drop_table(table.name())
    with pytest.raises(NoSuchTableError):
        test_catalog.load_table(identifier)
    with pytest.raises(NoSuchTableError):
        test_catalog.load_table(table.name())


@mock_aws
def test_drop_non_exist_table(_bucket_initialize: None, moto_endpoint_url: str, database_name: str, table_name: str) -> None:
    identifier = (database_name, table_name)
    test_catalog = GlueCatalog("glue", client=None, **{"s3.endpoint": moto_endpoint_url, "warehouse": f"s3://{BUCKET_NAME}/"})
    with pytest.raises(NoSuchTableError):
        test_catalog.drop_table(identifier)


@mock_aws
def test_rename_table(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_nested: Schema, database_name: str, table_name: str
) -> None:
    new_table_name = f"{table_name}_new"
    identifier = (database_name, table_name)
    new_identifier = (database_name, new_table_name)
    test_catalog = GlueCatalog("glue", client=None, **{"s3.endpoint": moto_endpoint_url, "warehouse": f"s3://{BUCKET_NAME}/"})
    test_catalog.create_namespace(namespace=database_name)
    table = test_catalog.create_table(identifier, table_schema_nested)
    assert table.name() == identifier
    assert TABLE_METADATA_LOCATION_REGEX.match(table.metadata_location)
    assert test_catalog._parse_metadata_version(table.metadata_location) == 0
    test_catalog.rename_table(identifier, new_identifier)
    new_table = test_catalog.load_table(new_identifier)
    assert new_table.name() == new_identifier
    # the metadata_location should not change
    assert new_table.metadata_location == table.metadata_location
    # old table should be dropped
    with pytest.raises(NoSuchTableError):
        test_catalog.load_table(identifier)


@mock_aws
def test_rename_table_from_self_identifier(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_nested: Schema, database_name: str, table_name: str
) -> None:
    new_table_name = f"{table_name}_new"
    identifier = (database_name, table_name)
    new_identifier = (database_name, new_table_name)
    test_catalog = GlueCatalog("glue", client=None, **{"s3.endpoint": moto_endpoint_url, "warehouse": f"s3://{BUCKET_NAME}/"})
    test_catalog.create_namespace(namespace=database_name)
    table = test_catalog.create_table(identifier, table_schema_nested)
    assert table.name() == identifier
    assert TABLE_METADATA_LOCATION_REGEX.match(table.metadata_location)
    test_catalog.rename_table(table.name(), new_identifier)
    new_table = test_catalog.load_table(new_identifier)
    assert new_table.name() == new_identifier
    # the metadata_location should not change
    assert new_table.metadata_location == table.metadata_location
    # old table should be dropped
    with pytest.raises(NoSuchTableError):
        test_catalog.load_table(identifier)
    with pytest.raises(NoSuchTableError):
        test_catalog.load_table(table.name())


@mock_aws
def test_rename_table_no_params(
    _glue: boto3.client, _bucket_initialize: None, moto_endpoint_url: str, database_name: str, table_name: str
) -> None:
    new_database_name = f"{database_name}_new"
    new_table_name = f"{table_name}_new"
    identifier = (database_name, table_name)
    new_identifier = (new_database_name, new_table_name)
    test_catalog = GlueCatalog("glue", client=None, **{"s3.endpoint": moto_endpoint_url, "warehouse": f"s3://{BUCKET_NAME}/"})
    test_catalog.create_namespace(namespace=database_name)
    test_catalog.create_namespace(namespace=new_database_name)
    _glue.create_table(
        DatabaseName=database_name,
        TableInput={"Name": table_name, "TableType": "EXTERNAL_TABLE", "Parameters": {"table_type": "iceberg"}},
    )
    with pytest.raises(NoSuchPropertyException):
        test_catalog.rename_table(identifier, new_identifier)


@mock_aws
def test_rename_non_iceberg_table(
    _glue: boto3.client, _bucket_initialize: None, moto_endpoint_url: str, database_name: str, table_name: str
) -> None:
    new_database_name = f"{database_name}_new"
    new_table_name = f"{table_name}_new"
    identifier = (database_name, table_name)
    new_identifier = (new_database_name, new_table_name)
    test_catalog = GlueCatalog("glue", client=None, **{"s3.endpoint": moto_endpoint_url, "warehouse": f"s3://{BUCKET_NAME}/"})
    test_catalog.create_namespace(namespace=database_name)
    test_catalog.create_namespace(namespace=new_database_name)
    _glue.create_table(
        DatabaseName=database_name,
        TableInput={
            "Name": table_name,
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {"table_type": "noniceberg", "metadata_location": "test"},
        },
    )
    with pytest.raises(NoSuchIcebergTableError):
        test_catalog.rename_table(identifier, new_identifier)


@mock_aws
def test_list_tables(
    _bucket_initialize: None,
    moto_endpoint_url: str,
    table_schema_nested: Schema,
    database_name: str,
    table_list: list[str],
) -> None:
    test_catalog = GlueCatalog("glue", client=None, **{"s3.endpoint": moto_endpoint_url, "warehouse": f"s3://{BUCKET_NAME}/"})
    test_catalog.create_namespace(namespace=database_name)

    non_iceberg_table_name = "non_iceberg_table"
    non_table_type_table_name = "non_table_type_table"
    glue_client = boto3.client("glue", endpoint_url=moto_endpoint_url)
    glue_client.create_table(
        DatabaseName=database_name,
        TableInput={
            "Name": non_iceberg_table_name,
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {"table_type": "noniceberg"},
        },
    )
    glue_client.create_table(
        DatabaseName=database_name,
        TableInput={
            "Name": non_table_type_table_name,
            "TableType": "OTHER_TABLE_TYPE",
            "Parameters": {},
        },
    )

    for table_name in table_list:
        test_catalog.create_table((database_name, table_name), table_schema_nested)
    loaded_table_list = test_catalog.list_tables(database_name)

    assert (database_name, non_iceberg_table_name) not in loaded_table_list
    assert (database_name, non_table_type_table_name) not in loaded_table_list
    for table_name in table_list:
        assert (database_name, table_name) in loaded_table_list


@mock_aws
def test_list_namespaces(_bucket_initialize: None, moto_endpoint_url: str, database_list: list[str]) -> None:
    test_catalog = GlueCatalog("glue", client=None, **{"s3.endpoint": moto_endpoint_url})
    for database_name in database_list:
        test_catalog.create_namespace(namespace=database_name)
    loaded_database_list = test_catalog.list_namespaces()
    for database_name in database_list:
        assert (database_name,) in loaded_database_list


@mock_aws
def test_create_namespace_no_properties(_bucket_initialize: None, moto_endpoint_url: str, database_name: str) -> None:
    test_catalog = GlueCatalog("glue", client=None, **{"s3.endpoint": moto_endpoint_url})
    test_catalog.create_namespace(namespace=database_name)
    loaded_database_list = test_catalog.list_namespaces()
    assert len(loaded_database_list) == 1
    assert (database_name,) in loaded_database_list
    properties = test_catalog.load_namespace_properties(database_name)
    assert properties == {}


@mock_aws
def test_create_namespace_with_comment_and_location(
    _glue: boto3.client, _bucket_initialize: None, moto_endpoint_url: str, database_name: str
) -> None:
    test_location = f"s3://{BUCKET_NAME}/{database_name}.db"
    test_properties = {
        "comment": "this is a test description",
        "location": test_location,
    }
    test_catalog = GlueCatalog("glue", client=None, **{"s3.endpoint": moto_endpoint_url})
    test_catalog.create_namespace(namespace=database_name, properties=test_properties)
    loaded_database_list = test_catalog.list_namespaces()
    assert len(loaded_database_list) == 1
    assert (database_name,) in loaded_database_list
    properties = test_catalog.load_namespace_properties(database_name)
    assert properties["comment"] == "this is a test description"
    assert properties["location"] == test_location
    assert _glue.get_database(Name=database_name)["Database"]["Description"] == "this is a test description"


def _assert_namespace_description(glue: boto3.client, catalog: GlueCatalog, database_name: str, expected: str | None) -> None:
    database = glue.get_database(Name=database_name)["Database"]
    assert database.get("Description") == expected
    assert "comment" not in database["Parameters"]
    assert "Description" not in database["Parameters"]
    properties = catalog.load_namespace_properties(database_name)
    assert properties.get("comment") == expected
    assert "Description" not in properties


@mock_aws
@pytest.mark.parametrize(
    "properties, expected",
    [
        ({"comment": "from comment"}, "from comment"),
        ({"Description": "from Description"}, "from Description"),
        ({"comment": "from comment", "Description": "from Description"}, "from comment"),
    ],
)
def test_create_namespace_description_from_properties(
    _glue: boto3.client, moto_endpoint_url: str, database_name: str, properties: Properties, expected: str
) -> None:
    test_catalog = GlueCatalog("glue", client=None, **{"s3.endpoint": moto_endpoint_url})
    test_catalog.create_namespace(database_name, properties)
    _assert_namespace_description(_glue, test_catalog, database_name, expected)
    assert _glue.get_database(Name=database_name)["Database"]["Parameters"] == {}


@mock_aws
def test_load_namespace_properties_with_legacy_comment_parameter(_glue: boto3.client, moto_endpoint_url: str) -> None:
    # Older versions stored "comment" as a Glue database parameter
    _glue.create_database(DatabaseInput={"Name": "only_parameter", "Parameters": {"comment": "parameter"}})
    _glue.create_database(DatabaseInput={"Name": "both", "Description": "description", "Parameters": {"comment": "parameter"}})
    test_catalog = GlueCatalog("glue", client=None, **{"s3.endpoint": moto_endpoint_url})

    assert test_catalog.load_namespace_properties("only_parameter") == {"comment": "parameter"}
    assert test_catalog.load_namespace_properties("both") == {"comment": "description"}

    # Any update moves the description out of the parameters
    test_catalog.update_namespace_properties("only_parameter", updates={"key": "value"})
    database = _glue.get_database(Name="only_parameter")["Database"]
    assert database["Description"] == "parameter"
    assert database["Parameters"] == {"key": "value"}


@mock_aws
@pytest.mark.parametrize(
    "updates, removals, expected",
    [
        ({"key": "value"}, set(), "current"),
        ({"comment": "new"}, set(), "new"),
        ({"Description": "new"}, set(), "new"),
        ({"comment": "new", "Description": "new"}, set(), "new"),
        ({}, {"comment"}, None),
        ({}, {"Description"}, None),
    ],
)
def test_update_namespace_description(
    _glue: boto3.client,
    moto_endpoint_url: str,
    database_name: str,
    updates: Properties,
    removals: set[str],
    expected: str | None,
) -> None:
    test_catalog = GlueCatalog("glue", client=None, **{"s3.endpoint": moto_endpoint_url})
    test_catalog.create_namespace(database_name, {"comment": "current"})
    test_catalog.update_namespace_properties(database_name, removals=removals, updates=updates)
    _assert_namespace_description(_glue, test_catalog, database_name, expected)


@mock_aws
@pytest.mark.parametrize("edit, expected", [({"key": "value"}, "current"), ({"comment": "new"}, "new")])
def test_update_namespace_description_after_load(
    _glue: boto3.client, moto_endpoint_url: str, database_name: str, edit: Properties, expected: str
) -> None:
    test_catalog = GlueCatalog("glue", client=None, **{"s3.endpoint": moto_endpoint_url})
    test_catalog.create_namespace(database_name, {"comment": "current"})
    # Send the loaded properties back with one key edited
    properties = {**test_catalog.load_namespace_properties(database_name), **edit}
    test_catalog.update_namespace_properties(database_name, updates=properties)
    _assert_namespace_description(_glue, test_catalog, database_name, expected)


@mock_aws
def test_update_namespace_description_after_load_with_legacy_key(
    _glue: boto3.client, moto_endpoint_url: str, database_name: str
) -> None:
    test_catalog = GlueCatalog("glue", client=None, **{"s3.endpoint": moto_endpoint_url})
    test_catalog.create_namespace(database_name, {"comment": "current"})
    # The loaded "comment" conflicts with the edited "Description" instead of silently overriding it
    properties = {**test_catalog.load_namespace_properties(database_name), "Description": "new"}
    with pytest.raises(ValueError, match="Cannot set both comment and Description to different values"):
        test_catalog.update_namespace_properties(database_name, updates=properties)
    _assert_namespace_description(_glue, test_catalog, database_name, "current")


@mock_aws
@pytest.mark.parametrize(
    "properties, removals, updates, removed, updated, missing, expected",
    [
        ({"comment": "current"}, {"comment"}, {}, {"comment"}, set(), set(), None),
        # "Description" is reported as "comment"
        ({"comment": "current"}, {"Description"}, {}, {"comment"}, set(), set(), None),
        ({"comment": "current"}, set(), {"Description": "x"}, set(), {"comment"}, set(), "x"),
        ({}, {"comment"}, {}, set(), set(), {"comment"}, None),
    ],
)
def test_update_namespace_description_summary(
    _glue: boto3.client,
    moto_endpoint_url: str,
    database_name: str,
    properties: Properties,
    removals: set[str],
    updates: Properties,
    removed: set[str],
    updated: set[str],
    missing: set[str],
    expected: str | None,
) -> None:
    test_catalog = GlueCatalog("glue", client=None, **{"s3.endpoint": moto_endpoint_url})
    test_catalog.create_namespace(database_name, properties)
    summary = test_catalog.update_namespace_properties(database_name, removals=removals, updates=updates)
    assert set(summary.removed) == removed
    assert set(summary.updated) == updated
    assert set(summary.missing) == missing
    _assert_namespace_description(_glue, test_catalog, database_name, expected)


@mock_aws
@pytest.mark.parametrize(
    "removals, updates",
    [
        ({"comment"}, {"comment": "x"}),
        ({"Description"}, {"comment": "x"}),
        ({"comment"}, {"Description": "x"}),
    ],
)
def test_update_namespace_description_overlap(
    _glue: boto3.client, moto_endpoint_url: str, database_name: str, removals: set[str], updates: Properties
) -> None:
    test_catalog = GlueCatalog("glue", client=None, **{"s3.endpoint": moto_endpoint_url})
    test_catalog.create_namespace(database_name, {"comment": "current"})
    with pytest.raises(ValueError, match="Updates and deletes have an overlap"):
        test_catalog.update_namespace_properties(database_name, removals=removals, updates=updates)
    _assert_namespace_description(_glue, test_catalog, database_name, "current")


@mock_aws
def test_update_namespace_description_conflict(_glue: boto3.client, moto_endpoint_url: str, database_name: str) -> None:
    test_catalog = GlueCatalog("glue", client=None, **{"s3.endpoint": moto_endpoint_url})
    test_catalog.create_namespace(database_name, {"comment": "current"})
    with pytest.raises(ValueError, match="Cannot set both comment and Description to different values"):
        test_catalog.update_namespace_properties(database_name, updates={"comment": "one", "Description": "two"})
    _assert_namespace_description(_glue, test_catalog, database_name, "current")


@mock_aws
def test_create_duplicated_namespace(_bucket_initialize: None, moto_endpoint_url: str, database_name: str) -> None:
    test_catalog = GlueCatalog("glue", client=None, **{"s3.endpoint": moto_endpoint_url})
    test_catalog.create_namespace(namespace=database_name)
    loaded_database_list = test_catalog.list_namespaces()
    assert len(loaded_database_list) == 1
    assert (database_name,) in loaded_database_list
    with pytest.raises(NamespaceAlreadyExistsError):
        test_catalog.create_namespace(namespace=database_name, properties={"test": "test"})


@mock_aws
def test_drop_namespace(_bucket_initialize: None, moto_endpoint_url: str, database_name: str) -> None:
    test_catalog = GlueCatalog("glue", client=None, **{"s3.endpoint": moto_endpoint_url})
    test_catalog.create_namespace(namespace=database_name)
    loaded_database_list = test_catalog.list_namespaces()
    assert len(loaded_database_list) == 1
    assert (database_name,) in loaded_database_list
    test_catalog.drop_namespace(database_name)
    loaded_database_list = test_catalog.list_namespaces()
    assert len(loaded_database_list) == 0


@mock_aws
def test_drop_non_empty_namespace(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_nested: Schema, database_name: str, table_name: str
) -> None:
    identifier = (database_name, table_name)
    test_catalog = GlueCatalog("glue", client=None, **{"s3.endpoint": moto_endpoint_url, "warehouse": f"s3://{BUCKET_NAME}/"})
    test_catalog.create_namespace(namespace=database_name)
    test_catalog.create_table(identifier, table_schema_nested)
    assert len(test_catalog.list_tables(database_name)) == 1
    with pytest.raises(NamespaceNotEmptyError):
        test_catalog.drop_namespace(database_name)


@mock_aws
def test_drop_namespace_that_contains_non_iceberg_tables(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_nested: Schema, database_name: str, table_name: str
) -> None:
    test_catalog = GlueCatalog("glue", client=None, **{"s3.endpoint": moto_endpoint_url, "warehouse": f"s3://{BUCKET_NAME}/"})
    test_catalog.create_namespace(namespace=database_name)
    test_catalog.glue.create_table(DatabaseName=database_name, TableInput={"Name": "hive_table"})

    with pytest.raises(NamespaceNotEmptyError):
        test_catalog.drop_namespace(database_name)


@mock_aws
def test_drop_non_exist_namespace(_bucket_initialize: None, moto_endpoint_url: str, database_name: str) -> None:
    test_catalog = GlueCatalog("glue", client=None, **{"s3.endpoint": moto_endpoint_url})
    with pytest.raises(NoSuchNamespaceError):
        test_catalog.drop_namespace(database_name)


@mock_aws
def test_load_namespace_properties(_bucket_initialize: None, moto_endpoint_url: str, database_name: str) -> None:
    test_location = f"s3://{BUCKET_NAME}/{database_name}.db"
    test_properties = {
        "comment": "this is a test description",
        "location": test_location,
        "test_property1": "1",
        "test_property2": "2",
        "test_property3": "3",
    }
    test_catalog = GlueCatalog("glue", client=None, **{"s3.endpoint": moto_endpoint_url})
    test_catalog.create_namespace(database_name, test_properties)
    listed_properties = test_catalog.load_namespace_properties(database_name)
    for k, v in listed_properties.items():
        assert k in test_properties
        assert v == test_properties[k]


@mock_aws
def test_load_non_exist_namespace_properties(_bucket_initialize: None, moto_endpoint_url: str, database_name: str) -> None:
    test_catalog = GlueCatalog("glue", client=None, **{"s3.endpoint": moto_endpoint_url})
    with pytest.raises(NoSuchNamespaceError):
        test_catalog.load_namespace_properties(database_name)


@mock_aws
def test_update_namespace_properties(
    _glue: boto3.client, _bucket_initialize: None, moto_endpoint_url: str, database_name: str
) -> None:
    test_properties = {
        "comment": "this is a test description",
        "location": f"s3://{BUCKET_NAME}/{database_name}.db",
        "test_property1": "1",
        "test_property2": "2",
        "test_property3": "3",
    }
    removals = {"test_property1", "test_property2", "test_property3", "should_not_removed"}
    updates = {"test_property4": "4", "test_property5": "5", "comment": "updated test description"}
    test_catalog = GlueCatalog("glue", client=None, **{"s3.endpoint": moto_endpoint_url})
    test_catalog.create_namespace(database_name, test_properties)
    update_report = test_catalog.update_namespace_properties(database_name, removals, updates)
    for k in updates.keys():
        assert k in update_report.updated
    for k in removals:
        if k == "should_not_removed":
            assert k in update_report.missing
        else:
            assert k in update_report.removed
    assert "updated test description" == test_catalog.load_namespace_properties(database_name)["comment"]
    assert _glue.get_database(Name=database_name)["Database"]["Description"] == "updated test description"
    test_catalog.drop_namespace(database_name)


@mock_aws
def test_load_empty_namespace_properties(_bucket_initialize: None, moto_endpoint_url: str, database_name: str) -> None:
    test_catalog = GlueCatalog("glue", client=None, **{"s3.endpoint": moto_endpoint_url})
    test_catalog.create_namespace(database_name)
    listed_properties = test_catalog.load_namespace_properties(database_name)
    assert listed_properties == {}


@mock_aws
def test_load_default_namespace_properties(_glue, _bucket_initialize: None, moto_endpoint_url: str, database_name: str) -> None:  # type: ignore
    # simulate creating database with default settings through AWS Glue Web Console
    _glue.create_database(DatabaseInput={"Name": database_name})
    test_catalog = GlueCatalog("glue", client=None, **{"s3.endpoint": moto_endpoint_url})
    listed_properties = test_catalog.load_namespace_properties(database_name)
    assert listed_properties == {}


@mock_aws
def test_update_namespace_properties_overlap_update_removal(
    _bucket_initialize: None, moto_endpoint_url: str, database_name: str
) -> None:
    test_properties = {
        "comment": "this is a test description",
        "location": f"s3://{BUCKET_NAME}/{database_name}.db",
        "test_property1": "1",
        "test_property2": "2",
        "test_property3": "3",
    }
    removals = {"test_property1", "test_property2", "test_property3", "should_not_removed"}
    updates = {"test_property1": "4", "test_property5": "5", "comment": "updated test description"}
    test_catalog = GlueCatalog("glue", client=None, **{"s3.endpoint": moto_endpoint_url})
    test_catalog.create_namespace(database_name, test_properties)
    with pytest.raises(ValueError):
        test_catalog.update_namespace_properties(database_name, removals, updates)
    # should not modify the properties
    assert test_catalog.load_namespace_properties(database_name) == test_properties


@mock_aws
def test_passing_glue_session_properties() -> None:
    session_properties: Properties = {
        "glue.access-key-id": "glue.access-key-id",
        "glue.secret-access-key": "glue.secret-access-key",
        "glue.profile-name": "glue.profile-name",
        "glue.region": "glue.region",
        "glue.session-token": "glue.session-token",
        **UNIFIED_AWS_SESSION_PROPERTIES,
    }

    with mock.patch("boto3.Session") as mock_session:
        test_catalog = GlueCatalog("glue", **session_properties)

    mock_session.assert_called_with(
        aws_access_key_id="glue.access-key-id",
        aws_secret_access_key="glue.secret-access-key",
        aws_session_token="glue.session-token",
        region_name="glue.region",
        profile_name="glue.profile-name",
        botocore_session=None,
    )
    assert test_catalog.glue is mock_session().client()


@mock_aws
def test_passing_unified_session_properties_to_glue() -> None:
    session_properties: Properties = {
        "glue.profile-name": "glue.profile-name",
        **UNIFIED_AWS_SESSION_PROPERTIES,
    }

    with mock.patch("boto3.Session") as mock_session:
        test_catalog = GlueCatalog("glue", **session_properties)

    mock_session.assert_called_with(
        aws_access_key_id="client.access-key-id",
        aws_secret_access_key="client.secret-access-key",
        aws_session_token="client.session-token",
        region_name="client.region",
        profile_name="glue.profile-name",
        botocore_session=None,
    )
    assert test_catalog.glue is mock_session().client()


@mock_aws
def test_glue_assume_role_with_unified_role_properties() -> None:
    role_arn = "arn:aws:iam::123456789012:role/my-glue-role"
    session_properties: Properties = {
        "client.role-arn": role_arn,
        "client.role-session-name": "my-session",
        "client.region": "us-east-1",
    }

    with mock.patch(
        "pyiceberg.catalog.glue._get_aws_session_with_assumed_role",
        wraps=_get_aws_session_with_assumed_role,
    ) as mock_assume_role:
        GlueCatalog("glue", **session_properties)

    mock_assume_role.assert_called_once_with(
        session=mock.ANY,
        role_arn=role_arn,
        role_session_name="my-session",
        region_name="us-east-1",
    )


@mock_aws
def test_glue_assume_role_prefixed_properties_take_precedence() -> None:
    session_properties: Properties = {
        "glue.role-arn": "arn:aws:iam::123456789012:role/glue-specific-role",
        "glue.role-session-name": "glue-session",
        "client.role-arn": "arn:aws:iam::123456789012:role/unified-role",
        "client.role-session-name": "unified-session",
        "client.region": "us-east-1",
    }

    with mock.patch(
        "pyiceberg.catalog.glue._get_aws_session_with_assumed_role",
        wraps=_get_aws_session_with_assumed_role,
    ) as mock_assume_role:
        GlueCatalog("glue", **session_properties)

    mock_assume_role.assert_called_once_with(
        session=mock.ANY,
        role_arn="arn:aws:iam::123456789012:role/glue-specific-role",
        role_session_name="glue-session",
        region_name="us-east-1",
    )


@mock_aws
def test_glue_assume_role_properties_take_precedence_over_role_properties() -> None:
    session_properties: Properties = {
        "client.assume-role.arn": "arn:aws:iam::123456789012:role/assume-role",
        "client.assume-role.session-name": "assume-role-session",
        "client.role-arn": "arn:aws:iam::123456789012:role/role",
        "client.role-session-name": "role-session",
        "client.region": "us-east-1",
    }

    with mock.patch(
        "pyiceberg.catalog.glue._get_aws_session_with_assumed_role",
        wraps=_get_aws_session_with_assumed_role,
    ) as mock_assume_role:
        GlueCatalog("glue", **session_properties)

    mock_assume_role.assert_called_once_with(
        session=mock.ANY,
        role_arn="arn:aws:iam::123456789012:role/assume-role",
        role_session_name="assume-role-session",
        region_name="us-east-1",
    )


@mock_aws
def test_glue_no_role_arn_does_not_assume_role() -> None:
    with mock.patch("pyiceberg.catalog.glue._get_aws_session_with_assumed_role") as mock_assume_role:
        GlueCatalog("glue", **{"client.region": "us-east-1"})

    mock_assume_role.assert_not_called()


@mock_aws
def test_get_aws_session_with_assumed_role_returns_temporary_credentials() -> None:
    base_session = boto3.Session(
        aws_access_key_id="base-access-key",
        aws_secret_access_key="base-secret-key",
        region_name="us-east-1",
    )

    assumed_session = _get_aws_session_with_assumed_role(
        session=base_session,
        role_arn="arn:aws:iam::123456789012:role/my-role",
        role_session_name="test-session",
        region_name="us-east-1",
    )

    credentials = assumed_session.get_credentials()
    assert credentials is not None
    # Temporary credentials from STS AssumeRole always carry a session token.
    assert credentials.token is not None
    assert assumed_session.region_name == "us-east-1"


@mock_aws
def test_glue_assume_role_credentials_are_refreshed_before_expiry() -> None:
    catalog = GlueCatalog(
        "glue",
        **{"client.role-arn": "arn:aws:iam::123456789012:role/my-glue-role", "client.region": "us-east-1"},
    )
    credentials = catalog.glue._request_signer._credentials
    now = datetime.now(UTC)

    with mock.patch.object(
        AssumeRoleCredentialFetcher,
        "_get_credentials",
        autospec=True,
        side_effect=AssumeRoleCredentialFetcher._get_credentials,
    ) as mock_assume_role:
        catalog.list_namespaces()
        assert mock_assume_role.call_count == 1

        # moto issues one-hour credentials: 48 minutes later they are inside botocore's 15-minute refresh window.
        later = now + timedelta(minutes=48)
        with (
            mock.patch("botocore.credentials._local_now", return_value=later),
            mock.patch.object(credentials, "_time_fetcher", return_value=later),
        ):
            catalog.list_namespaces()
        assert mock_assume_role.call_count == 2


@mock_aws
def test_commit_table_update_schema(
    _glue: boto3.client,
    _bucket_initialize: None,
    moto_endpoint_url: str,
    table_schema_nested: Schema,
    database_name: str,
    table_name: str,
) -> None:
    catalog_name = "glue"
    identifier = (database_name, table_name)
    test_catalog = GlueCatalog(
        catalog_name, client=None, **{"s3.endpoint": moto_endpoint_url, "warehouse": f"s3://{BUCKET_NAME}"}
    )
    test_catalog.create_namespace(namespace=database_name)
    table = test_catalog.create_table(identifier, table_schema_nested)
    original_table_metadata = table.metadata
    original_table_metadata_location = table.metadata_location
    original_table_last_updated_ms = table.metadata.last_updated_ms

    assert TABLE_METADATA_LOCATION_REGEX.match(original_table_metadata_location)
    assert test_catalog._parse_metadata_version(original_table_metadata_location) == 0
    assert original_table_metadata.current_schema_id == 0
    assert len(original_table_metadata.metadata_log) == 0

    transaction = table.transaction()
    update = transaction.update_schema()
    update.add_column(path="b", field_type=IntegerType())
    update.commit()
    transaction.commit_transaction()

    updated_table_metadata = table.metadata

    assert TABLE_METADATA_LOCATION_REGEX.match(table.metadata_location)
    assert test_catalog._parse_metadata_version(table.metadata_location) == 1
    assert updated_table_metadata.current_schema_id == 1
    assert len(updated_table_metadata.schemas) == 2
    new_schema = next(schema for schema in updated_table_metadata.schemas if schema.schema_id == 1)
    assert new_schema
    assert new_schema == update._apply()
    assert new_schema.find_field("b").field_type == IntegerType()
    assert len(updated_table_metadata.metadata_log) == 1
    assert updated_table_metadata.metadata_log[0].metadata_file == original_table_metadata_location
    assert updated_table_metadata.metadata_log[0].timestamp_ms == original_table_last_updated_ms

    # Ensure schema is also pushed to Glue
    table_info = _glue.get_table(
        DatabaseName=database_name,
        Name=table_name,
    )
    storage_descriptor = table_info["Table"]["StorageDescriptor"]
    columns = storage_descriptor["Columns"]
    assert len(columns) == len(table_schema_nested.fields) + 1
    assert columns[-1] == {
        "Name": "b",
        "Type": "int",
        "Parameters": {"iceberg.field.id": "18", "iceberg.field.optional": "true", "iceberg.field.current": "true"},
    }
    assert storage_descriptor["Location"] == f"s3://{BUCKET_NAME}/{database_name}.db/{table_name}"


@mock_aws
def test_commit_table_properties(
    _glue: boto3.client,
    _bucket_initialize: None,
    moto_endpoint_url: str,
    table_schema_nested: Schema,
    database_name: str,
    table_name: str,
) -> None:
    catalog_name = "glue"
    identifier = (database_name, table_name)
    test_catalog = GlueCatalog(
        catalog_name, client=None, **{"s3.endpoint": moto_endpoint_url, "warehouse": f"s3://{BUCKET_NAME}"}
    )
    test_catalog.create_namespace(namespace=database_name)
    table = test_catalog.create_table(identifier=identifier, schema=table_schema_nested, properties={"test_a": "test_a"})

    assert test_catalog._parse_metadata_version(table.metadata_location) == 0

    transaction = table.transaction()
    transaction.set_properties(test_a="test_aa", test_b="test_b", test_c="test_c", Description="test_description")
    transaction.remove_properties("test_b")
    transaction.commit_transaction()

    updated_table_metadata = table.metadata
    assert test_catalog._parse_metadata_version(table.metadata_location) == 1
    assert updated_table_metadata.properties == {"Description": "test_description", "test_a": "test_aa", "test_c": "test_c"}

    table_info = _glue.get_table(
        DatabaseName=database_name,
        Name=table_name,
    )
    assert table_info["Table"]["Description"] == "test_description"
    assert table_info["Table"]["Parameters"]["test_a"] == "test_aa"
    assert table_info["Table"]["Parameters"]["test_c"] == "test_c"


@mock_aws
@pytest.mark.parametrize(
    "properties, expected",
    [
        ({"comment": "from comment"}, "from comment"),
        ({"Description": "from Description"}, "from Description"),
        ({"comment": "from comment", "Description": "from Description"}, "from comment"),
    ],
)
def test_create_table_description_from_properties(
    _glue: boto3.client,
    _bucket_initialize: None,
    moto_endpoint_url: str,
    table_schema_nested: Schema,
    database_name: str,
    table_name: str,
    properties: Properties,
    expected: str,
) -> None:
    test_catalog = GlueCatalog("glue", **{"s3.endpoint": moto_endpoint_url, "warehouse": f"s3://{BUCKET_NAME}"})
    test_catalog.create_namespace(namespace=database_name)
    test_catalog.create_table(identifier=(database_name, table_name), schema=table_schema_nested, properties=properties)
    table_info = _glue.get_table(DatabaseName=database_name, Name=table_name)
    assert table_info["Table"]["Description"] == expected


@mock_aws
def test_commit_table_comment_updates_description(
    _glue: boto3.client,
    _bucket_initialize: None,
    moto_endpoint_url: str,
    table_schema_nested: Schema,
    database_name: str,
    table_name: str,
) -> None:
    identifier = (database_name, table_name)
    test_catalog = GlueCatalog("glue", **{"s3.endpoint": moto_endpoint_url, "warehouse": f"s3://{BUCKET_NAME}"})
    test_catalog.create_namespace(namespace=database_name)
    table = test_catalog.create_table(identifier=identifier, schema=table_schema_nested, properties={"comment": "before"})

    table.transaction().set_properties(comment="after").commit_transaction()

    table_info = _glue.get_table(DatabaseName=database_name, Name=table_name)
    assert table_info["Table"]["Description"] == "after"


@mock_aws
@pytest.mark.parametrize("key", ["comment", "Description"])
def test_commit_table_removed_description_clears_glue_description(
    _glue: boto3.client,
    _bucket_initialize: None,
    moto_endpoint_url: str,
    table_schema_nested: Schema,
    database_name: str,
    table_name: str,
    key: str,
) -> None:
    identifier = (database_name, table_name)
    test_catalog = GlueCatalog("glue", **{"s3.endpoint": moto_endpoint_url, "warehouse": f"s3://{BUCKET_NAME}"})
    test_catalog.create_namespace(namespace=database_name)
    table = test_catalog.create_table(identifier=identifier, schema=table_schema_nested, properties={key: "before"})
    assert _glue.get_table(DatabaseName=database_name, Name=table_name)["Table"]["Description"] == "before"

    table.transaction().remove_properties(key).commit_transaction()

    assert "Description" not in _glue.get_table(DatabaseName=database_name, Name=table_name)["Table"]


@mock_aws
def test_commit_table_prunes_removed_properties(
    _glue: boto3.client,
    _bucket_initialize: None,
    moto_endpoint_url: str,
    table_schema_nested: Schema,
    database_name: str,
    table_name: str,
) -> None:
    catalog_name = "glue"
    identifier = (database_name, table_name)
    test_catalog = GlueCatalog(
        catalog_name, client=None, **{"s3.endpoint": moto_endpoint_url, "warehouse": f"s3://{BUCKET_NAME}"}
    )
    test_catalog.create_namespace(namespace=database_name)
    table = test_catalog.create_table(
        identifier=identifier, schema=table_schema_nested, properties={"test_a": "test_a", "test_b": "test_b"}
    )

    transaction = table.transaction()
    transaction.remove_properties("test_b")
    transaction.commit_transaction()

    assert table.metadata.properties == {"test_a": "test_a"}

    table_info = _glue.get_table(DatabaseName=database_name, Name=table_name)
    assert table_info["Table"]["Parameters"]["test_a"] == "test_a"
    assert "test_b" not in table_info["Table"]["Parameters"]


@mock_aws
def test_commit_table_keeps_glue_column_comments(
    _glue: boto3.client,
    _bucket_initialize: None,
    moto_endpoint_url: str,
    table_schema_nested: Schema,
    database_name: str,
    table_name: str,
) -> None:
    catalog_name = "glue"
    identifier = (database_name, table_name)
    test_catalog = GlueCatalog(
        catalog_name, client=None, **{"s3.endpoint": moto_endpoint_url, "warehouse": f"s3://{BUCKET_NAME}"}
    )
    test_catalog.create_namespace(namespace=database_name)
    table = test_catalog.create_table(identifier=identifier, schema=table_schema_nested)

    glue_table = _glue.get_table(DatabaseName=database_name, Name=table_name)["Table"]
    glue_table["StorageDescriptor"]["Columns"][0]["Comment"] = "comment set in Glue"
    _glue.update_table(
        DatabaseName=database_name,
        TableInput={
            "Name": table_name,
            "TableType": glue_table["TableType"],
            "Parameters": glue_table["Parameters"],
            "StorageDescriptor": glue_table["StorageDescriptor"],
        },
    )

    table.transaction().set_properties(test_a="test_a").commit_transaction()

    columns = _glue.get_table(DatabaseName=database_name, Name=table_name)["Table"]["StorageDescriptor"]["Columns"]
    assert columns[0]["Name"] == "foo"
    assert columns[0]["Comment"] == "comment set in Glue"


@mock_aws
def test_commit_table_properties_do_not_overwrite_reserved_parameters(
    _glue: boto3.client,
    _bucket_initialize: None,
    moto_endpoint_url: str,
    table_schema_nested: Schema,
    database_name: str,
    table_name: str,
) -> None:
    identifier = (database_name, table_name)
    test_catalog = GlueCatalog("glue", client=None, **{"s3.endpoint": moto_endpoint_url, "warehouse": f"s3://{BUCKET_NAME}"})
    test_catalog.create_namespace(namespace=database_name)
    table = test_catalog.create_table(identifier=identifier, schema=table_schema_nested)
    previous_metadata_location = table.metadata_location

    table.transaction().set_properties(
        table_type="bogus",
        metadata_location="s3://bogus/metadata.json",
        previous_metadata_location="s3://bogus/previous.metadata.json",
    ).commit_transaction()

    parameters = _glue.get_table(DatabaseName=database_name, Name=table_name)["Table"]["Parameters"]
    assert parameters["table_type"] == "ICEBERG"
    assert parameters["metadata_location"] == table.metadata_location
    assert parameters["previous_metadata_location"] == previous_metadata_location
    assert test_catalog.load_table(identifier).metadata_location == table.metadata_location

    # Removing the properties must not prune the reserved parameters either
    table.transaction().remove_properties("table_type", "metadata_location", "previous_metadata_location").commit_transaction()
    assert test_catalog.load_table(identifier).metadata_location == table.metadata_location


@mock_aws
def test_commit_append_table_snapshot_properties(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_simple: Schema, database_name: str, table_name: str
) -> None:
    catalog_name = "glue"
    identifier = (database_name, table_name)
    test_catalog = GlueCatalog(
        catalog_name, client=None, **{"s3.endpoint": moto_endpoint_url, "warehouse": f"s3://{BUCKET_NAME}"}
    )
    test_catalog.create_namespace(namespace=database_name)
    table = test_catalog.create_table(identifier=identifier, schema=table_schema_simple)

    assert test_catalog._parse_metadata_version(table.metadata_location) == 0

    table.append(
        pa.Table.from_pylist(
            [{"foo": "foo_val", "bar": 1, "baz": False}],
            schema=schema_to_pyarrow(table_schema_simple),
        ),
        snapshot_properties={"snapshot_prop_a": "test_prop_a"},
    )

    updated_table_metadata = table.metadata
    summary = updated_table_metadata.snapshots[-1].summary
    assert test_catalog._parse_metadata_version(table.metadata_location) == 1
    assert summary is not None
    assert summary["snapshot_prop_a"] == "test_prop_a"


@mock_aws
def test_commit_table_without_get_database_permission(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_simple: Schema, database_name: str, table_name: str
) -> None:
    identifier = (database_name, table_name)
    test_catalog = GlueCatalog("glue", client=None, **{"s3.endpoint": moto_endpoint_url, "warehouse": f"s3://{BUCKET_NAME}"})
    test_catalog.create_namespace(namespace=database_name)
    test_catalog.create_table(identifier=identifier, schema=table_schema_simple)
    df = pa.Table.from_pylist([{"foo": "foo_val", "bar": 1, "baz": False}], schema=schema_to_pyarrow(table_schema_simple))

    # A writer that may call GetTable and UpdateTable, but not GetDatabase
    access_denied = test_catalog.glue.exceptions.AccessDeniedException(
        {"Error": {"Code": "AccessDeniedException", "Message": "Not authorized to perform: glue:GetDatabase"}}, "GetDatabase"
    )
    with mock.patch.object(test_catalog.glue, "get_database", side_effect=access_denied) as get_database:
        test_catalog.load_table(identifier).append(df)

    get_database.assert_not_called()
    assert test_catalog.load_table(identifier).scan().to_arrow() == df


@mock_aws
def test_commit_overwrite_table_snapshot_properties(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_simple: Schema, database_name: str, table_name: str
) -> None:
    catalog_name = "glue"
    identifier = (database_name, table_name)
    test_catalog = GlueCatalog(
        catalog_name, client=None, **{"s3.endpoint": moto_endpoint_url, "warehouse": f"s3://{BUCKET_NAME}"}
    )
    test_catalog.create_namespace(namespace=database_name)
    table = test_catalog.create_table(identifier=identifier, schema=table_schema_simple)

    assert test_catalog._parse_metadata_version(table.metadata_location) == 0

    table.append(
        pa.Table.from_pylist(
            [{"foo": "foo_val", "bar": 1, "baz": False}],
            schema=schema_to_pyarrow(table_schema_simple),
        ),
        snapshot_properties={"snapshot_prop_a": "test_prop_a"},
    )

    assert test_catalog._parse_metadata_version(table.metadata_location) == 1

    table.overwrite(
        pa.Table.from_pylist(
            [{"foo": "foo_val", "bar": 2, "baz": True}],
            schema=schema_to_pyarrow(table_schema_simple),
        ),
        snapshot_properties={"snapshot_prop_b": "test_prop_b"},
    )

    updated_table_metadata = table.metadata
    summary = updated_table_metadata.snapshots[-1].summary
    assert test_catalog._parse_metadata_version(table.metadata_location) == 2
    assert summary is not None
    assert summary["snapshot_prop_a"] is None
    assert summary["snapshot_prop_b"] == "test_prop_b"
    assert len(updated_table_metadata.metadata_log) == 2


@mock_aws
@pytest.mark.parametrize(
    "fail", [pytest.param(_raise_read_timeout, id="read-timeout"), pytest.param(_server_error, id="server-error")]
)
def test_commit_table_retried_update_that_landed_succeeds(
    monkeypatch: pytest.MonkeyPatch,
    _bucket_initialize: None,
    moto_endpoint_url: str,
    table_schema_simple: Schema,
    database_name: str,
    table_name: str,
    fail: Callable[[AWSPreparedRequest], AWSResponse],
) -> None:
    _patch_moto_for_table_versions(monkeypatch)
    identifier = (database_name, table_name)
    test_catalog = _glue_catalog(moto_endpoint_url, database_name)
    table = test_catalog.create_table(identifier, table_schema_simple)

    def apply_then_fail(request: AWSPreparedRequest) -> AWSResponse:
        boto3.client("glue", region_name="us-east-1").update_table(**json.loads(request.body))
        return fail(request)

    # Glue applies the first attempt but its response is lost, so Glue rejects the retry because the table moved past
    # its version
    _answer_first_attempt(test_catalog, apply_then_fail)
    _retry_first_attempt(test_catalog)
    table.transaction().set_properties(owner="pyiceberg").commit_transaction()

    assert test_catalog.load_table(identifier).properties["owner"] == "pyiceberg"


@mock_aws
def test_commit_table_retried_append_whose_snapshot_was_expired_succeeds(
    monkeypatch: pytest.MonkeyPatch,
    _bucket_initialize: None,
    moto_endpoint_url: str,
    table_schema_simple: Schema,
    database_name: str,
    table_name: str,
) -> None:
    _patch_moto_for_table_versions(monkeypatch)
    identifier = (database_name, table_name)
    test_catalog = _glue_catalog(moto_endpoint_url, database_name)
    table = test_catalog.create_table(identifier, table_schema_simple)
    df = pa.Table.from_pylist([{"foo": "foo_val", "bar": 1, "baz": False}], schema=schema_to_pyarrow(table_schema_simple))

    def append_on_top_and_expire() -> None:
        # The other writer's snapshot still references the manifest of the snapshot it expires
        other_table = _other_writer(test_catalog).load_table(identifier)
        landed_snapshot_id = other_table.metadata.current_snapshot_id
        assert landed_snapshot_id is not None
        other_table.append(df)
        other_table.maintenance.expire_snapshots().by_id(landed_snapshot_id).commit()

    # The first attempt lands, so Glue rejects the retry because the table moved past its version
    _retry_first_attempt(test_catalog, before_retry=append_on_top_and_expire)
    table.append(df)

    assert test_catalog.load_table(identifier).scan().to_arrow().num_rows == 2


@mock_aws
def test_commit_table_retried_append_that_left_the_metadata_log_has_unknown_state(
    monkeypatch: pytest.MonkeyPatch,
    _bucket_initialize: None,
    moto_endpoint_url: str,
    table_schema_simple: Schema,
    database_name: str,
    table_name: str,
) -> None:
    _patch_moto_for_table_versions(monkeypatch)
    identifier = (database_name, table_name)
    test_catalog = _glue_catalog(moto_endpoint_url, database_name)
    table = test_catalog.create_table(identifier, table_schema_simple, properties={"write.metadata.previous-versions-max": "1"})
    df = pa.Table.from_pylist([{"foo": "foo_val", "bar": 1, "baz": False}], schema=schema_to_pyarrow(table_schema_simple))

    def append_on_top_and_expire() -> None:
        # Two commits on top of the first attempt push it out of the metadata log
        other_table = _other_writer(test_catalog).load_table(identifier)
        landed_snapshot_id = other_table.metadata.current_snapshot_id
        assert landed_snapshot_id is not None
        other_table.append(df)
        other_table.maintenance.expire_snapshots().by_id(landed_snapshot_id).commit()

    # The first attempt lands, so Glue rejects the retry, but the table no longer shows it. Its files are kept.
    _retry_first_attempt(test_catalog, before_retry=append_on_top_and_expire)
    with pytest.raises(CommitStateUnknownException):
        table.append(df)

    assert test_catalog.load_table(identifier).scan().to_arrow().num_rows == 2


@mock_aws
@pytest.mark.parametrize(
    "answer",
    [
        pytest.param(_raise_read_timeout, id="read-timeout"),
        pytest.param(_server_error, id="server-error"),
        pytest.param(lambda request: _glue_error_response(request, 400, "OperationTimeoutException"), id="operation-timeout"),
        pytest.param(lambda request: _glue_error_response(request, 400, "RequestTimeoutException"), id="request-timeout"),
    ],
)
def test_commit_table_update_that_failed_without_being_applied_has_unknown_state(
    _bucket_initialize: None,
    moto_endpoint_url: str,
    table_schema_simple: Schema,
    database_name: str,
    table_name: str,
    answer: Callable[[AWSPreparedRequest], AWSResponse],
) -> None:
    identifier = (database_name, table_name)
    test_catalog = _glue_catalog(moto_endpoint_url, database_name, **{"glue.max-retries": 0})
    table = test_catalog.create_table(identifier, table_schema_simple)

    # Glue may still apply an update that failed without being rejected
    _answer_first_attempt(test_catalog, answer)
    with pytest.raises(CommitStateUnknownException):
        table.transaction().set_properties(owner="pyiceberg").commit_transaction()

    assert "owner" not in test_catalog.load_table(identifier).properties


@mock_aws
def test_commit_table_retried_update_with_failed_status_check_has_unknown_state(
    monkeypatch: pytest.MonkeyPatch,
    _bucket_initialize: None,
    moto_endpoint_url: str,
    table_schema_simple: Schema,
    database_name: str,
    table_name: str,
) -> None:
    _patch_moto_for_table_versions(monkeypatch)
    identifier = (database_name, table_name)
    test_catalog = _glue_catalog(moto_endpoint_url, database_name)
    table = test_catalog.create_table(identifier, table_schema_simple)

    def drop_table(**kwargs: Any) -> None:
        _other_writer(test_catalog).drop_table(identifier)

    # The first attempt lands, so Glue rejects the retry, and the table is dropped before the commit status is checked
    _retry_first_attempt(test_catalog)
    test_catalog.glue.meta.events.register("after-call.glue.UpdateTable", drop_table)

    with pytest.raises(CommitStateUnknownException):
        table.transaction().set_properties(owner="pyiceberg").commit_transaction()


@mock_aws
def test_commit_table_conflict_without_retry_raises_commit_failed(
    monkeypatch: pytest.MonkeyPatch,
    _bucket_initialize: None,
    moto_endpoint_url: str,
    table_schema_simple: Schema,
    database_name: str,
    table_name: str,
) -> None:
    _patch_moto_for_table_versions(monkeypatch)
    identifier = (database_name, table_name)
    test_catalog = _glue_catalog(moto_endpoint_url, database_name)
    table = test_catalog.create_table(identifier, table_schema_simple)

    def set_property_concurrently(**kwargs: Any) -> None:
        _other_writer(test_catalog).load_table(identifier).transaction().set_properties(other="value").commit_transaction()

    def drop_table(**kwargs: Any) -> None:
        _other_writer(test_catalog).drop_table(identifier)

    test_catalog.glue.meta.events.register("before-call.glue.UpdateTable", set_property_concurrently)
    # A check would fail on the dropped table, but a rejection of a request sent once proves it did not land
    test_catalog.glue.meta.events.register("after-call.glue.UpdateTable", drop_table)

    with pytest.raises(CommitFailedException, match="Glue detected concurrent update"):
        table.transaction().set_properties(owner="pyiceberg").commit_transaction()


@mock_aws
@pytest.mark.parametrize(
    "glue_catalog",
    [
        pytest.param(_glue_catalog, id="catalog-client"),
        pytest.param(
            lambda url, database: _glue_catalog(url, database, client=boto3.client("glue", region_name="us-east-1")),
            id="user-client",
        ),
    ],
)
def test_commit_table_append_that_conflicts_after_throttling_is_retried(
    monkeypatch: pytest.MonkeyPatch,
    _bucket_initialize: None,
    moto_endpoint_url: str,
    table_schema_simple: Schema,
    database_name: str,
    table_name: str,
    glue_catalog: Callable[[str, str], GlueCatalog],
) -> None:
    _patch_moto_for_table_versions(monkeypatch)
    identifier = (database_name, table_name)
    test_catalog = glue_catalog(moto_endpoint_url, database_name)
    table = test_catalog.create_table(identifier, table_schema_simple)
    df = pa.Table.from_pylist([{"foo": "foo_val", "bar": 1, "baz": False}], schema=schema_to_pyarrow(table_schema_simple))

    def append_concurrently() -> None:
        _other_writer(test_catalog).load_table(identifier).append(df)

    # Glue throttles the first attempt while another writer appends, then rejects the retry because the table moved past
    # its version. Glue rejected both attempts, so the transaction retries the commit.
    _answer_first_attempt(
        test_catalog, lambda request: _glue_error_response(request, 400, "ThrottlingException"), before_answer=append_concurrently
    )
    _retry_first_attempt(test_catalog)
    table.append(df)

    assert test_catalog.load_table(identifier).scan().to_arrow().num_rows == 2


@mock_aws
def test_commit_table_retried_update_that_landed_without_attempt_record_succeeds(
    monkeypatch: pytest.MonkeyPatch,
    _bucket_initialize: None,
    moto_endpoint_url: str,
    table_schema_simple: Schema,
    database_name: str,
    table_name: str,
) -> None:
    _patch_moto_for_table_versions(monkeypatch)
    identifier = (database_name, table_name)
    test_catalog = _glue_catalog(moto_endpoint_url, database_name)
    table = test_catalog.create_table(identifier, table_schema_simple)
    # A client assigned after the catalog was created doesn't record whether Glue rejected each attempt
    test_catalog.glue = boto3.client("glue", region_name="us-east-1")

    # The first attempt lands, so Glue rejects the retry because the table moved past its version
    _retry_first_attempt(test_catalog)
    table.transaction().set_properties(owner="pyiceberg").commit_transaction()

    assert test_catalog.load_table(identifier).properties["owner"] == "pyiceberg"


@mock_aws
@pytest.mark.parametrize("format_version", [1, 2])
def test_create_table_transaction(
    _glue: boto3.client,
    _bucket_initialize: None,
    moto_endpoint_url: str,
    table_schema_nested: Schema,
    database_name: str,
    table_name: str,
    format_version: int,
) -> None:
    catalog_name = "glue"
    identifier = (database_name, table_name)
    test_catalog = GlueCatalog(
        catalog_name, client=None, **{"s3.endpoint": moto_endpoint_url, "warehouse": f"s3://{BUCKET_NAME}"}
    )
    test_catalog.create_namespace(namespace=database_name)

    with test_catalog.create_table_transaction(
        identifier,
        table_schema_nested,
        partition_spec=PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="foo")),
        properties={"format-version": format_version},
    ) as txn:
        last_updated_metadata = txn.table_metadata.last_updated_ms
        with txn.update_schema() as update_schema:
            update_schema.add_column(path="b", field_type=IntegerType())

        with txn.update_spec() as update_spec:
            update_spec.add_identity("bar")

        txn.set_properties(test_a="test_aa", test_b="test_b", test_c="test_c")

    table = test_catalog.load_table(identifier)

    assert TABLE_METADATA_LOCATION_REGEX.match(table.metadata_location)
    assert test_catalog._parse_metadata_version(table.metadata_location) == 0
    assert table.format_version == format_version
    assert table.schema().find_field("b").field_type == IntegerType()
    assert table.properties == {"test_a": "test_aa", "test_b": "test_b", "test_c": "test_c"}
    assert table.spec().last_assigned_field_id == 1001
    assert table.spec().fields_by_source_id(1)[0].name == "foo"
    assert table.spec().fields_by_source_id(1)[0].field_id == 1000
    assert table.spec().fields_by_source_id(1)[0].transform == IdentityTransform()
    assert table.spec().fields_by_source_id(2)[0].name == "bar"
    assert table.spec().fields_by_source_id(2)[0].field_id == 1001
    assert table.spec().fields_by_source_id(2)[0].transform == IdentityTransform()
    assert table.metadata.last_updated_ms > last_updated_metadata


@mock_aws
def test_table_exists(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_simple: Schema, database_name: str, table_name: str
) -> None:
    catalog_name = "glue"
    identifier = (database_name, table_name)
    test_catalog = GlueCatalog(
        catalog_name, client=None, **{"s3.endpoint": moto_endpoint_url, "warehouse": f"s3://{BUCKET_NAME}"}
    )
    test_catalog.create_namespace(namespace=database_name)
    test_catalog.create_table(identifier=identifier, schema=table_schema_simple)
    # Act and Assert for an existing table
    assert test_catalog.table_exists(identifier) is True
    # Act and Assert for a non-existing table
    assert test_catalog.table_exists(("non", "exist")) is False


@mock_aws
def test_register_table_with_given_location(
    _bucket_initialize: None, moto_endpoint_url: str, metadata_location: str, database_name: str, table_name: str
) -> None:
    catalog_name = "glue"
    identifier = (database_name, table_name)
    location = metadata_location
    test_catalog = GlueCatalog(
        catalog_name, client=None, **{"s3.endpoint": moto_endpoint_url, "warehouse": f"s3://{BUCKET_NAME}"}
    )
    test_catalog.create_namespace(namespace=database_name, properties={"location": f"s3://{BUCKET_NAME}/{database_name}.db"})
    table = test_catalog.register_table(identifier, location)
    assert table.name() == identifier
    assert test_catalog.table_exists(identifier) is True


@mock_aws
def test_glue_endpoint_override(_bucket_initialize: None, moto_endpoint_url: str, database_name: str) -> None:
    catalog_name = "glue"
    test_endpoint = "https://test-endpoint"
    test_catalog = GlueCatalog(
        catalog_name,
        client=None,
        **{"s3.endpoint": moto_endpoint_url, "warehouse": f"s3://{BUCKET_NAME}", "glue.endpoint": test_endpoint},
    )
    assert test_catalog.glue.meta.endpoint_url == test_endpoint


@mock_aws
def test_glue_client_override() -> None:
    catalog_name = "glue"
    test_client = boto3.client("glue", region_name="us-west-2")
    test_catalog = GlueCatalog(catalog_name, test_client)
    assert test_catalog.glue is test_client


def _create_s3tables_database(catalog: GlueCatalog, database_name: str) -> None:
    """Create a Glue database with S3 Tables federation metadata."""
    catalog.glue.create_database(
        DatabaseInput={
            "Name": database_name,
            "FederatedDatabase": {
                "Identifier": "arn:aws:s3tables:us-east-1:123456789012:bucket/my-bucket",
                "ConnectionType": GLUE_CONNECTION_S3_TABLES,
            },
        }
    )


@mock_aws
def test_create_table_s3tables(
    monkeypatch: pytest.MonkeyPatch,
    _bucket_initialize: None,
    moto_endpoint_url: str,
    table_schema_nested: Schema,
    database_name: str,
    table_name: str,
) -> None:
    _patch_moto_for_s3tables(monkeypatch)

    identifier = (database_name, table_name)
    test_catalog = GlueCatalog("s3tables", client=None, **{"s3.endpoint": moto_endpoint_url})
    _create_s3tables_database(test_catalog, database_name)

    table = test_catalog.create_table(identifier, table_schema_nested, properties={"format-version": "2"})
    assert table.name() == identifier
    assert table.location() == f"s3://{S3TABLES_WAREHOUSE_LOCATION}/{database_name}/{table_name}"
    assert table.metadata_location.startswith(f"s3://{S3TABLES_WAREHOUSE_LOCATION}/{database_name}/{table_name}/metadata/00000-")
    assert table.metadata_location.endswith(".metadata.json")
    assert test_catalog._parse_metadata_version(table.metadata_location) == 0
    parameters = test_catalog.glue.get_table(DatabaseName=database_name, Name=table_name)["Table"]["Parameters"]
    assert parameters == {"table_type": "ICEBERG", "metadata_location": table.metadata_location}


@mock_aws
def test_create_table_s3tables_rejects_location(
    monkeypatch: pytest.MonkeyPatch,
    _bucket_initialize: None,
    moto_endpoint_url: str,
    table_schema_nested: Schema,
    database_name: str,
    table_name: str,
) -> None:
    _patch_moto_for_s3tables(monkeypatch)

    identifier = (database_name, table_name)
    test_catalog = GlueCatalog("s3tables", client=None, **{"s3.endpoint": moto_endpoint_url})
    _create_s3tables_database(test_catalog, database_name)

    with pytest.raises(ValueError, match="Cannot specify a location for S3 Tables table"):
        test_catalog.create_table(identifier, table_schema_nested, location="s3://some-bucket/some-path")


@mock_aws
def test_create_table_s3tables_duplicate(
    monkeypatch: pytest.MonkeyPatch,
    _bucket_initialize: None,
    moto_endpoint_url: str,
    table_schema_nested: Schema,
    database_name: str,
    table_name: str,
) -> None:
    _patch_moto_for_s3tables(monkeypatch)

    identifier = (database_name, table_name)
    test_catalog = GlueCatalog("s3tables", client=None, **{"s3.endpoint": moto_endpoint_url})
    _create_s3tables_database(test_catalog, database_name)

    test_catalog.create_table(identifier, table_schema_nested)
    with pytest.raises(TableAlreadyExistsError):
        test_catalog.create_table(identifier, table_schema_nested)
