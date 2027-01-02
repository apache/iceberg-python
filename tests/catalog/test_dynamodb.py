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
from pathlib import Path
from typing import TYPE_CHECKING, Any
from unittest import mock

import boto3
import pyarrow as pa
import pytest
from botocore.exceptions import ClientError
from moto import mock_aws

if TYPE_CHECKING:
    from mypy_boto3_dynamodb.client import DynamoDBClient

from pyiceberg.catalog import METADATA_LOCATION, TABLE_TYPE, _get_aws_session_with_assumed_role
from pyiceberg.catalog.dynamodb import (
    ACTIVE,
    DYNAMODB_COL_CREATED_AT,
    DYNAMODB_COL_IDENTIFIER,
    DYNAMODB_COL_NAMESPACE,
    DYNAMODB_COL_VERSION,
    DYNAMODB_TABLE_NAME_DEFAULT,
    DynamoDbCatalog,
    _add_property_prefix,
)
from pyiceberg.exceptions import (
    CommitFailedException,
    GenericDynamoDbError,
    NamespaceAlreadyExistsError,
    NamespaceNotEmptyError,
    NoSuchIcebergTableError,
    NoSuchNamespaceError,
    NoSuchPropertyException,
    NoSuchTableError,
    TableAlreadyExistsError,
)
from pyiceberg.schema import Schema
from pyiceberg.typedef import Properties
from tests.conftest import (
    BUCKET_NAME,
    TABLE_METADATA_LOCATION_REGEX,
    UNIFIED_AWS_SESSION_PROPERTIES,
)


@mock_aws
def test_create_dynamodb_catalog_with_table_name(_dynamodb: "DynamoDBClient", _bucket_initialize: None) -> None:
    DynamoDbCatalog("test_ddb_catalog")
    response = _dynamodb.describe_table(TableName=DYNAMODB_TABLE_NAME_DEFAULT)
    assert response["Table"]["TableName"] == DYNAMODB_TABLE_NAME_DEFAULT
    assert response["Table"]["TableStatus"] == ACTIVE

    custom_table_name = "custom_table_name"
    DynamoDbCatalog("test_ddb_catalog", client=None, **{"table-name": custom_table_name})
    response = _dynamodb.describe_table(TableName=custom_table_name)
    assert response["Table"]["TableName"] == custom_table_name
    assert response["Table"]["TableStatus"] == ACTIVE

    java_table_name = "java_table_name"
    DynamoDbCatalog("test_ddb_catalog", client=None, **{"dynamodb.table-name": java_table_name})
    response = _dynamodb.describe_table(TableName=java_table_name)
    assert response["Table"]["TableName"] == java_table_name
    assert response["Table"]["TableStatus"] == ACTIVE

    native_table_name = "native_table_name"
    DynamoDbCatalog(
        "test_ddb_catalog", client=None, **{"table-name": native_table_name, "dynamodb.table-name": "ignored_table_name"}
    )
    response = _dynamodb.describe_table(TableName=native_table_name)
    assert response["Table"]["TableName"] == native_table_name


@pytest.mark.parametrize("operation", ["describe_table", "create_table"])
def test_catalog_initialization_wraps_throttling(_dynamodb: "DynamoDBClient", operation: str) -> None:
    error = ClientError({"Error": {"Code": "ThrottlingException", "Message": "slow down"}}, operation)
    with (
        mock.patch.object(_dynamodb, operation, side_effect=error) as request,
        pytest.raises(GenericDynamoDbError, match="slow down") as raised,
    ):
        DynamoDbCatalog("test_ddb_catalog", client=_dynamodb)

    request.assert_called_once()
    assert raised.value.__cause__ is error


@pytest.mark.parametrize("operation", ["describe_table", "create_table"])
def test_catalog_initialization_passes_through_access_denied(_dynamodb: "DynamoDBClient", operation: str) -> None:
    error = ClientError({"Error": {"Code": "AccessDeniedException", "Message": "denied"}}, operation)
    with mock.patch.object(_dynamodb, operation, side_effect=error) as request, pytest.raises(ClientError) as raised:
        DynamoDbCatalog("test_ddb_catalog", client=_dynamodb)

    request.assert_called_once()
    assert raised.value is error


@mock_aws
def test_create_table_with_database_location(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_nested: Schema, database_name: str, table_name: str
) -> None:
    catalog_name = "test_ddb_catalog"
    identifier = (database_name, table_name)
    test_catalog = DynamoDbCatalog(catalog_name, client=None, **{"s3.endpoint": moto_endpoint_url})
    test_catalog.create_namespace(namespace=database_name, properties={"location": f"s3://{BUCKET_NAME}/{database_name}.db"})
    table = test_catalog.create_table(identifier, table_schema_nested)
    assert table.name() == identifier
    assert TABLE_METADATA_LOCATION_REGEX.match(table.metadata_location)


@mock_aws
def test_create_table_with_pyarrow_schema(
    _bucket_initialize: None,
    moto_endpoint_url: str,
    pyarrow_schema_simple_without_ids: pa.Schema,
    database_name: str,
    table_name: str,
) -> None:
    catalog_name = "test_ddb_catalog"
    identifier = (database_name, table_name)
    test_catalog = DynamoDbCatalog(catalog_name, client=None, **{"s3.endpoint": moto_endpoint_url})
    test_catalog.create_namespace(namespace=database_name, properties={"location": f"s3://{BUCKET_NAME}/{database_name}.db"})
    table = test_catalog.create_table(identifier, pyarrow_schema_simple_without_ids)
    assert table.name() == identifier
    assert TABLE_METADATA_LOCATION_REGEX.match(table.metadata_location)


@mock_aws
def test_create_table_with_default_warehouse(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_nested: Schema, database_name: str, table_name: str
) -> None:
    catalog_name = "test_ddb_catalog"
    identifier = (database_name, table_name)
    test_catalog = DynamoDbCatalog(
        catalog_name, client=None, **{"s3.endpoint": moto_endpoint_url, "warehouse": f"s3://{BUCKET_NAME}"}
    )
    test_catalog.create_namespace(namespace=database_name)
    table = test_catalog.create_table(identifier, table_schema_nested)
    assert table.name() == identifier
    assert TABLE_METADATA_LOCATION_REGEX.match(table.metadata_location)


@mock_aws
def test_create_table_with_given_location(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_nested: Schema, database_name: str, table_name: str
) -> None:
    catalog_name = "test_ddb_catalog"
    identifier = (database_name, table_name)
    test_catalog = DynamoDbCatalog(catalog_name, client=None, **{"s3.endpoint": moto_endpoint_url})
    test_catalog.create_namespace(namespace=database_name)
    table = test_catalog.create_table(
        identifier=identifier, schema=table_schema_nested, location=f"s3://{BUCKET_NAME}/{database_name}.db/{table_name}"
    )
    assert table.name() == identifier
    assert TABLE_METADATA_LOCATION_REGEX.match(table.metadata_location)


@mock_aws
def test_create_table_removes_trailing_slash_in_location(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_nested: Schema, database_name: str, table_name: str
) -> None:
    catalog_name = "test_ddb_catalog"
    identifier = (database_name, table_name)
    test_catalog = DynamoDbCatalog(catalog_name, client=None, **{"s3.endpoint": moto_endpoint_url})
    test_catalog.create_namespace(namespace=database_name)
    location = f"s3://{BUCKET_NAME}/{database_name}.db/{table_name}"
    table = test_catalog.create_table(identifier=identifier, schema=table_schema_nested, location=f"{location}/")
    assert table.name() == identifier
    assert table.location() == location
    assert TABLE_METADATA_LOCATION_REGEX.match(table.metadata_location)


@mock_aws
def test_create_table_with_no_location(
    _bucket_initialize: None, table_schema_nested: Schema, database_name: str, table_name: str
) -> None:
    identifier = (database_name, table_name)
    test_catalog = DynamoDbCatalog("test_ddb_catalog")
    test_catalog.create_namespace(namespace=database_name)
    with pytest.raises(ValueError):
        test_catalog.create_table(identifier=identifier, schema=table_schema_nested)


@mock_aws
def test_create_table_with_strips(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_nested: Schema, database_name: str, table_name: str
) -> None:
    catalog_name = "test_ddb_catalog"
    identifier = (database_name, table_name)
    test_catalog = DynamoDbCatalog(catalog_name, client=None, **{"s3.endpoint": moto_endpoint_url})
    test_catalog.create_namespace(namespace=database_name, properties={"location": f"s3://{BUCKET_NAME}/{database_name}.db/"})
    table = test_catalog.create_table(identifier, table_schema_nested)
    assert table.name() == identifier
    assert TABLE_METADATA_LOCATION_REGEX.match(table.metadata_location)


@mock_aws
def test_create_table_with_strips_bucket_root(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_nested: Schema, database_name: str, table_name: str
) -> None:
    catalog_name = "test_ddb_catalog"
    identifier = (database_name, table_name)
    test_catalog = DynamoDbCatalog(
        catalog_name, client=None, **{"s3.endpoint": moto_endpoint_url, "warehouse": f"s3://{BUCKET_NAME}/"}
    )
    test_catalog.create_namespace(namespace=database_name)
    table_strip = test_catalog.create_table(identifier, table_schema_nested)
    assert table_strip.name() == identifier
    assert TABLE_METADATA_LOCATION_REGEX.match(table_strip.metadata_location)


@mock_aws
def test_create_table_with_no_database(
    _bucket_initialize: None, table_schema_nested: Schema, database_name: str, table_name: str
) -> None:
    identifier = (database_name, table_name)
    test_catalog = DynamoDbCatalog("test_ddb_catalog")
    with pytest.raises(NoSuchNamespaceError):
        test_catalog.create_table(identifier=identifier, schema=table_schema_nested)


@mock_aws
def test_create_duplicated_table(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_nested: Schema, database_name: str, table_name: str
) -> None:
    identifier = (database_name, table_name)
    test_catalog = DynamoDbCatalog(
        "test_ddb_catalog", client=None, **{"warehouse": f"s3://{BUCKET_NAME}", "s3.endpoint": moto_endpoint_url}
    )
    test_catalog.create_namespace(namespace=database_name)
    table = test_catalog.create_table(identifier, table_schema_nested)
    with pytest.raises(TableAlreadyExistsError):
        test_catalog.create_table(identifier, table_schema_nested)

    metadata_files = boto3.client("s3").list_objects_v2(Bucket=BUCKET_NAME)["Contents"]
    assert [f"s3://{BUCKET_NAME}/{file['Key']}" for file in metadata_files] == [table.metadata_location]


@mock_aws
def test_create_table_if_not_exists_duplicated_table(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_nested: Schema, database_name: str, table_name: str
) -> None:
    identifier = (database_name, table_name)
    test_catalog = DynamoDbCatalog(
        "test_ddb_catalog", client=None, **{"warehouse": f"s3://{BUCKET_NAME}", "s3.endpoint": moto_endpoint_url}
    )
    test_catalog.create_namespace(namespace=database_name)
    table1 = test_catalog.create_table(identifier, table_schema_nested)
    table2 = test_catalog.create_table_if_not_exists(identifier, table_schema_nested)
    assert table1.name() == table2.name()


@mock_aws
def test_create_v1_table(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_nested: Schema, database_name: str, table_name: str
) -> None:
    test_catalog = DynamoDbCatalog(
        "test_ddb_catalog", client=None, **{"warehouse": f"s3://{BUCKET_NAME}", "s3.endpoint": moto_endpoint_url}
    )
    test_catalog.create_namespace(namespace=database_name)
    properties = {"format-version": "1", "owner": "etl", "enabled": True}
    table = test_catalog.create_table((database_name, table_name), table_schema_nested, properties=properties)
    assert table.format_version == 1
    assert properties == {"format-version": "1", "owner": "etl", "enabled": True}

    item = test_catalog._get_iceberg_table_item(database_name=database_name, table_name=table_name)
    assert item[_add_property_prefix("owner")] == {"S": "etl"}
    assert item[_add_property_prefix("enabled")] == {"S": "true"}
    assert _add_property_prefix("format-version") not in item


@mock_aws
def test_load_table(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_nested: Schema, database_name: str, table_name: str
) -> None:
    catalog_name = "test_ddb_catalog"
    identifier = (database_name, table_name)
    test_catalog = DynamoDbCatalog(
        catalog_name, client=None, **{"warehouse": f"s3://{BUCKET_NAME}", "s3.endpoint": moto_endpoint_url}
    )
    test_catalog.create_namespace(namespace=database_name)
    test_catalog.create_table(identifier, table_schema_nested)
    table = test_catalog.load_table(identifier)
    assert table.name() == identifier
    assert TABLE_METADATA_LOCATION_REGEX.match(table.metadata_location)


@mock_aws
def test_load_table_from_self_identifier(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_nested: Schema, database_name: str, table_name: str
) -> None:
    catalog_name = "test_ddb_catalog"
    identifier = (database_name, table_name)
    test_catalog = DynamoDbCatalog(
        catalog_name, client=None, **{"warehouse": f"s3://{BUCKET_NAME}", "s3.endpoint": moto_endpoint_url}
    )
    test_catalog.create_namespace(namespace=database_name)
    test_catalog.create_table(identifier, table_schema_nested)
    intermediate = test_catalog.load_table(identifier)
    table = test_catalog.load_table(intermediate.name())
    assert table.name() == identifier
    assert TABLE_METADATA_LOCATION_REGEX.match(table.metadata_location)


@mock_aws
def test_load_non_exist_table(_bucket_initialize: None, database_name: str, table_name: str) -> None:
    identifier = (database_name, table_name)
    test_catalog = DynamoDbCatalog("test_ddb_catalog", warehouse=f"s3://{BUCKET_NAME}")
    test_catalog.create_namespace(namespace=database_name)
    with pytest.raises(NoSuchTableError):
        test_catalog.load_table(identifier)


@mock_aws
def test_drop_table(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_nested: Schema, database_name: str, table_name: str
) -> None:
    catalog_name = "test_ddb_catalog"
    identifier = (database_name, table_name)
    test_catalog = DynamoDbCatalog(
        catalog_name, client=None, **{"warehouse": f"s3://{BUCKET_NAME}", "s3.endpoint": moto_endpoint_url}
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
    catalog_name = "test_ddb_catalog"
    identifier = (database_name, table_name)
    test_catalog = DynamoDbCatalog(
        catalog_name, client=None, **{"warehouse": f"s3://{BUCKET_NAME}", "s3.endpoint": moto_endpoint_url}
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
def test_drop_non_exist_table(_bucket_initialize: None, database_name: str, table_name: str) -> None:
    identifier = (database_name, table_name)
    test_catalog = DynamoDbCatalog("test_ddb_catalog", warehouse=f"s3://{BUCKET_NAME}")
    with pytest.raises(NoSuchTableError):
        test_catalog.drop_table(identifier)


@mock_aws
def test_drop_non_iceberg_table(_dynamodb: boto3.client, _bucket_initialize: None, database_name: str, table_name: str) -> None:
    test_catalog = DynamoDbCatalog("test_ddb_catalog", warehouse=f"s3://{BUCKET_NAME}")
    test_catalog.create_namespace(namespace=database_name)

    cases = [
        ({TABLE_TYPE: "non-iceberg-table-type", METADATA_LOCATION: "test-metadata-location"}, NoSuchIcebergTableError),
        ({METADATA_LOCATION: "test-metadata-location"}, NoSuchPropertyException),
    ]
    for index, (properties, expected_exception) in enumerate(cases):
        identifier = (database_name, f"{table_name}_{index}")
        item = {
            DYNAMODB_COL_IDENTIFIER: {"S": f"{database_name}.{identifier[1]}"},
            DYNAMODB_COL_NAMESPACE: {"S": database_name},
            DYNAMODB_COL_VERSION: {"S": "test-version"},
            DYNAMODB_COL_CREATED_AT: {"S": "test-1873287263487623"},
        }
        item.update({_add_property_prefix(key): {"S": val} for key, val in properties.items()})
        test_catalog._put_dynamo_item(
            item=item,
            condition_expression=f"attribute_not_exists({DYNAMODB_COL_IDENTIFIER})",
        )

        with pytest.raises(expected_exception):
            test_catalog.drop_table(identifier)

        response = _dynamodb.get_item(
            TableName=DYNAMODB_TABLE_NAME_DEFAULT,
            Key={
                DYNAMODB_COL_IDENTIFIER: {"S": f"{database_name}.{identifier[1]}"},
                DYNAMODB_COL_NAMESPACE: {"S": database_name},
            },
        )
        assert "Item" in response


@mock_aws
def test_drop_iceberg_table_without_metadata_location(
    _dynamodb: boto3.client, _bucket_initialize: None, database_name: str, table_name: str
) -> None:
    identifier = (database_name, table_name)
    test_catalog = DynamoDbCatalog("test_ddb_catalog", warehouse=f"s3://{BUCKET_NAME}")
    test_catalog.create_namespace(namespace=database_name)

    test_catalog._put_dynamo_item(
        item={
            DYNAMODB_COL_IDENTIFIER: {"S": f"{database_name}.{table_name}"},
            DYNAMODB_COL_NAMESPACE: {"S": database_name},
            DYNAMODB_COL_VERSION: {"S": "test-version"},
            DYNAMODB_COL_CREATED_AT: {"S": "test-1873287263487623"},
            _add_property_prefix(TABLE_TYPE): {"S": "ICEBERG"},
        },
        condition_expression=f"attribute_not_exists({DYNAMODB_COL_IDENTIFIER})",
    )

    test_catalog.drop_table(identifier)

    response = _dynamodb.get_item(
        TableName=DYNAMODB_TABLE_NAME_DEFAULT,
        Key={
            DYNAMODB_COL_IDENTIFIER: {"S": f"{database_name}.{table_name}"},
            DYNAMODB_COL_NAMESPACE: {"S": database_name},
        },
    )
    assert "Item" not in response


@mock_aws
def test_rename_table(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_nested: Schema, database_name: str, table_name: str
) -> None:
    catalog_name = "test_ddb_catalog"
    new_table_name = f"{table_name}_new"
    identifier = (database_name, table_name)
    new_identifier = (database_name, new_table_name)
    test_catalog = DynamoDbCatalog(
        catalog_name, client=None, **{"warehouse": f"s3://{BUCKET_NAME}", "s3.endpoint": moto_endpoint_url}
    )
    test_catalog.create_namespace(namespace=database_name)
    table = test_catalog.create_table(identifier, table_schema_nested)
    assert table.name() == identifier
    assert TABLE_METADATA_LOCATION_REGEX.match(table.metadata_location)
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
    catalog_name = "test_ddb_catalog"
    new_table_name = f"{table_name}_new"
    identifier = (database_name, table_name)
    new_identifier = (database_name, new_table_name)
    test_catalog = DynamoDbCatalog(
        catalog_name, client=None, **{"warehouse": f"s3://{BUCKET_NAME}", "s3.endpoint": moto_endpoint_url}
    )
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
def test_rename_table_detects_concurrent_update(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_simple: Schema, database_name: str, table_name: str
) -> None:
    identifier = (database_name, table_name)
    new_identifier = (database_name, f"{table_name}_new")
    test_catalog = DynamoDbCatalog(
        "test_ddb_catalog", client=None, **{"warehouse": f"s3://{BUCKET_NAME}", "s3.endpoint": moto_endpoint_url}
    )
    test_catalog.create_namespace(namespace=database_name)
    test_catalog.create_table(identifier, table_schema_simple)
    ensure_namespace_exists = test_catalog._ensure_namespace_exists

    def commit_from_another_writer(database_name: str) -> dict[str, Any]:
        # Another writer commits after the rename has read the table item
        test_catalog.dynamodb.update_item(
            TableName=test_catalog.dynamodb_table_name,
            Key={DYNAMODB_COL_IDENTIFIER: {"S": ".".join(identifier)}, DYNAMODB_COL_NAMESPACE: {"S": database_name}},
            UpdateExpression="SET #location = :location, #version = :version",
            ExpressionAttributeNames={
                "#location": _add_property_prefix(METADATA_LOCATION),
                "#version": DYNAMODB_COL_VERSION,
            },
            ExpressionAttributeValues={":location": {"S": "new-location"}, ":version": {"S": "new-version"}},
        )
        return ensure_namespace_exists(database_name)

    with (
        mock.patch.object(test_catalog, "_ensure_namespace_exists", side_effect=commit_from_another_writer),
        pytest.raises(CommitFailedException, match="concurrent update detected"),
    ):
        test_catalog.rename_table(identifier, new_identifier)

    # The table keeps its name and the other writer's commit
    item = test_catalog._get_iceberg_table_item(database_name=database_name, table_name=table_name)
    assert item[_add_property_prefix(METADATA_LOCATION)] == {"S": "new-location"}
    assert not test_catalog.table_exists(new_identifier)


@mock_aws
def test_drop_table_detects_concurrent_update(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_simple: Schema, database_name: str, table_name: str
) -> None:
    identifier = (database_name, table_name)
    test_catalog = DynamoDbCatalog(
        "test_ddb_catalog", client=None, **{"warehouse": f"s3://{BUCKET_NAME}", "s3.endpoint": moto_endpoint_url}
    )
    test_catalog.create_namespace(namespace=database_name)
    test_catalog.create_table(identifier, table_schema_simple)
    delete_dynamo_item = test_catalog._delete_dynamo_item

    def commit_from_another_writer(**kwargs: Any) -> None:
        # Another writer commits after the drop has read the table item
        test_catalog.dynamodb.update_item(
            TableName=test_catalog.dynamodb_table_name,
            Key={DYNAMODB_COL_IDENTIFIER: {"S": ".".join(identifier)}, DYNAMODB_COL_NAMESPACE: {"S": database_name}},
            UpdateExpression="SET #location = :location, #version = :version",
            ExpressionAttributeNames={
                "#location": _add_property_prefix(METADATA_LOCATION),
                "#version": DYNAMODB_COL_VERSION,
            },
            ExpressionAttributeValues={":location": {"S": "new-location"}, ":version": {"S": "new-version"}},
        )
        delete_dynamo_item(**kwargs)

    with (
        mock.patch.object(test_catalog, "_delete_dynamo_item", side_effect=commit_from_another_writer),
        pytest.raises(CommitFailedException, match="concurrent update detected"),
    ):
        test_catalog.drop_table(identifier)

    item = test_catalog._get_iceberg_table_item(database_name=database_name, table_name=table_name)
    assert item[_add_property_prefix(METADATA_LOCATION)] == {"S": "new-location"}
    assert item[DYNAMODB_COL_VERSION] == {"S": "new-version"}


@mock_aws
def test_rename_table_to_existing_table(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_simple: Schema, database_name: str, table_name: str
) -> None:
    identifier = (database_name, table_name)
    new_identifier = (database_name, f"{table_name}_new")
    test_catalog = DynamoDbCatalog(
        "test_ddb_catalog", client=None, **{"warehouse": f"s3://{BUCKET_NAME}", "s3.endpoint": moto_endpoint_url}
    )
    test_catalog.create_namespace(namespace=database_name)
    table = test_catalog.create_table(identifier, table_schema_simple)
    other_table = test_catalog.create_table(new_identifier, table_schema_simple)

    for to_identifier in (new_identifier, identifier):
        with pytest.raises(TableAlreadyExistsError):
            test_catalog.rename_table(identifier, to_identifier)

    assert test_catalog.load_table(identifier).metadata_location == table.metadata_location
    assert test_catalog.load_table(new_identifier).metadata_location == other_table.metadata_location


@mock_aws
@pytest.mark.parametrize("error_code", ["TransactionCanceledException", "ThrottlingException"])
def test_rename_table_wraps_dynamodb_errors(
    _bucket_initialize: None,
    moto_endpoint_url: str,
    table_schema_simple: Schema,
    database_name: str,
    table_name: str,
    error_code: str,
) -> None:
    identifier = (database_name, table_name)
    new_identifier = (database_name, f"{table_name}_new")
    test_catalog = DynamoDbCatalog(
        "test_ddb_catalog", client=None, **{"warehouse": f"s3://{BUCKET_NAME}", "s3.endpoint": moto_endpoint_url}
    )
    test_catalog.create_namespace(namespace=database_name)
    test_catalog.create_table(identifier, table_schema_simple)

    # The cancellation has no CancellationReasons, which are optional
    # from_code returns a plain ClientError for the codes that the botocore version does not know
    error = test_catalog.dynamodb.exceptions.from_code(error_code)(
        {"Error": {"Code": error_code, "Message": "try again"}}, "TransactWriteItems"
    )
    with (
        mock.patch.object(test_catalog.dynamodb, "transact_write_items", side_effect=error),
        pytest.raises(GenericDynamoDbError, match="try again"),
    ):
        test_catalog.rename_table(identifier, new_identifier)


@pytest.mark.parametrize("metadata_read", ["_convert_dynamo_table_item_to_iceberg_table", "load_table"])
def test_rename_table_passes_through_metadata_throttling(
    _dynamodb: "DynamoDBClient", tmp_path: Path, table_schema_simple: Schema, metadata_read: str
) -> None:
    catalog = DynamoDbCatalog("test_ddb_catalog", client=_dynamodb, warehouse=tmp_path.as_uri())
    catalog.create_namespace("default")
    catalog.create_table("default.old_table", table_schema_simple)
    error = ClientError({"Error": {"Code": "ThrottlingException", "Message": "slow down"}}, "GetObject")

    with mock.patch.object(catalog, metadata_read, side_effect=error), pytest.raises(ClientError) as raised:
        catalog.rename_table("default.old_table", "default.new_table")

    assert raised.value is error


@mock_aws
def test_fail_on_rename_table_with_missing_required_params(_bucket_initialize: None, database_name: str, table_name: str) -> None:
    new_database_name = f"{database_name}_new"
    new_table_name = f"{table_name}_new"
    identifier = (database_name, table_name)
    new_identifier = (new_database_name, new_table_name)
    test_catalog = DynamoDbCatalog("test_ddb_catalog", warehouse=f"s3://{BUCKET_NAME}")
    test_catalog.create_namespace(namespace=database_name)
    test_catalog.create_namespace(namespace=new_database_name)

    # Missing required params
    test_catalog._put_dynamo_item(
        item={
            DYNAMODB_COL_IDENTIFIER: {"S": f"{database_name}.{table_name}"},
            DYNAMODB_COL_NAMESPACE: {"S": database_name},
        },
        condition_expression=f"attribute_not_exists({DYNAMODB_COL_IDENTIFIER})",
    )

    with pytest.raises(NoSuchPropertyException):
        test_catalog.rename_table(identifier, new_identifier)


@mock_aws
def test_fail_on_rename_non_iceberg_table(
    _dynamodb: boto3.client, _bucket_initialize: None, database_name: str, table_name: str
) -> None:
    new_database_name = f"{database_name}_new"
    new_table_name = f"{table_name}_new"
    identifier = (database_name, table_name)
    new_identifier = (new_database_name, new_table_name)
    test_catalog = DynamoDbCatalog("test_ddb_catalog", warehouse=f"s3://{BUCKET_NAME}")
    test_catalog.create_namespace(namespace=database_name)
    test_catalog.create_namespace(namespace=new_database_name)

    # Wrong TABLE_TYPE param
    test_catalog._put_dynamo_item(
        item={
            DYNAMODB_COL_IDENTIFIER: {"S": f"{database_name}.{table_name}"},
            DYNAMODB_COL_NAMESPACE: {"S": database_name},
            DYNAMODB_COL_CREATED_AT: {"S": "test-1873287263487623"},
            _add_property_prefix(TABLE_TYPE): {"S": "non-iceberg-table-type"},
            _add_property_prefix(METADATA_LOCATION): {"S": "test-metadata-location"},
        },
        condition_expression=f"attribute_not_exists({DYNAMODB_COL_IDENTIFIER})",
    )

    with pytest.raises(NoSuchIcebergTableError):
        test_catalog.rename_table(identifier, new_identifier)


@mock_aws
def test_list_tables(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_nested: Schema, database_name: str, table_list: list[str]
) -> None:
    test_catalog = DynamoDbCatalog(
        "test_ddb_catalog", client=None, **{"warehouse": f"s3://{BUCKET_NAME}", "s3.endpoint": moto_endpoint_url}
    )
    test_catalog.create_namespace(namespace=database_name)
    for table_name in table_list:
        test_catalog.create_table((database_name, table_name), table_schema_nested)
    loaded_table_list = test_catalog.list_tables(database_name)
    for table_name in table_list:
        assert (database_name, table_name) in loaded_table_list


@mock_aws
def test_list_tables_empty_namespace(_bucket_initialize: None, database_name: str) -> None:
    test_catalog = DynamoDbCatalog("test_ddb_catalog")
    test_catalog.create_namespace(namespace=database_name)
    assert test_catalog.list_tables(database_name) == []


@mock_aws
def test_list_tables_non_exist_namespace(_bucket_initialize: None, database_name: str) -> None:
    test_catalog = DynamoDbCatalog("test_ddb_catalog")
    with pytest.raises(NoSuchNamespaceError, match=f"Namespace does not exist: {database_name}"):
        test_catalog.list_tables(database_name)


@mock_aws
def test_list_namespaces(_bucket_initialize: None, database_list: list[str]) -> None:
    test_catalog = DynamoDbCatalog("test_ddb_catalog")
    for database_name in database_list:
        test_catalog.create_namespace(namespace=database_name)
    loaded_database_list = test_catalog.list_namespaces()
    for database_name in database_list:
        assert (database_name,) in loaded_database_list


@mock_aws
def test_throttling_errors_are_wrapped(_bucket_initialize: None, database_name: str) -> None:
    test_catalog = DynamoDbCatalog("test_ddb_catalog")
    test_catalog.create_namespace(namespace=database_name)

    for operation, call in (
        ("query", lambda: test_catalog.list_tables(database_name)),
        ("query", test_catalog.list_namespaces),
        ("get_item", lambda: test_catalog.load_namespace_properties(database_name)),
        ("put_item", lambda: test_catalog.create_namespace(f"{database_name}_new")),
        ("delete_item", lambda: test_catalog.drop_namespace(database_name)),
    ):
        # from_code returns a plain ClientError for codes unknown to this botocore version.
        error = test_catalog.dynamodb.exceptions.from_code("ThrottlingException")(
            {"Error": {"Code": "ThrottlingException", "Message": "slow down"}}, operation
        )
        with (
            mock.patch.object(test_catalog.dynamodb, operation, side_effect=error),
            pytest.raises(GenericDynamoDbError, match="slow down"),
        ):
            call()


@mock_aws
def test_other_client_errors_are_not_wrapped(_bucket_initialize: None, database_name: str) -> None:
    test_catalog = DynamoDbCatalog("test_ddb_catalog")
    error = ClientError({"Error": {"Code": "AccessDeniedException", "Message": "denied"}}, "GetItem")
    with mock.patch.object(test_catalog.dynamodb, "get_item", side_effect=error), pytest.raises(ClientError, match="denied"):
        test_catalog.load_namespace_properties(database_name)


@mock_aws
def test_list_errors_are_wrapped(_bucket_initialize: None, database_name: str) -> None:
    test_catalog = DynamoDbCatalog("test_ddb_catalog")
    test_catalog.dynamodb.delete_table(TableName=DYNAMODB_TABLE_NAME_DEFAULT)

    with pytest.raises(GenericDynamoDbError):
        test_catalog.list_tables(database_name)
    with pytest.raises(GenericDynamoDbError):
        test_catalog.list_namespaces()


@mock_aws
def test_create_namespace_no_properties(_bucket_initialize: None, database_name: str) -> None:
    test_catalog = DynamoDbCatalog("test_ddb_catalog")
    test_catalog.create_namespace(namespace=database_name)
    loaded_database_list = test_catalog.list_namespaces()
    assert len(loaded_database_list) == 1
    assert (database_name,) in loaded_database_list
    properties = test_catalog.load_namespace_properties(database_name)
    assert properties == {}


@mock_aws
def test_create_namespace_with_comment_and_location(_bucket_initialize: None, database_name: str) -> None:
    test_location = f"s3://{BUCKET_NAME}/{database_name}.db"
    test_properties = {
        "comment": "this is a test description",
        "location": test_location,
    }
    test_catalog = DynamoDbCatalog("test_ddb_catalog")
    test_catalog.create_namespace(namespace=database_name, properties=test_properties)
    loaded_database_list = test_catalog.list_namespaces()
    assert len(loaded_database_list) == 1
    assert (database_name,) in loaded_database_list
    properties = test_catalog.load_namespace_properties(database_name)
    assert properties["comment"] == "this is a test description"
    assert properties["location"] == test_location


@mock_aws
def test_create_duplicated_namespace(_bucket_initialize: None, database_name: str) -> None:
    test_catalog = DynamoDbCatalog("test_ddb_catalog")
    test_catalog.create_namespace(namespace=database_name)
    loaded_database_list = test_catalog.list_namespaces()
    assert len(loaded_database_list) == 1
    assert (database_name,) in loaded_database_list
    with pytest.raises(NamespaceAlreadyExistsError):
        test_catalog.create_namespace(namespace=database_name, properties={"test": "test"})


@mock_aws
def test_drop_namespace(_bucket_initialize: None, database_name: str) -> None:
    test_catalog = DynamoDbCatalog("test_ddb_catalog")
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
    test_catalog = DynamoDbCatalog(
        "test_ddb_catalog", client=None, **{"warehouse": f"s3://{BUCKET_NAME}", "s3.endpoint": moto_endpoint_url}
    )
    test_catalog.create_namespace(namespace=database_name)
    test_catalog.create_table(identifier, table_schema_nested)
    assert len(test_catalog.list_tables(database_name)) == 1
    with pytest.raises(NamespaceNotEmptyError):
        test_catalog.drop_namespace(database_name)


@mock_aws
def test_drop_non_exist_namespace(_bucket_initialize: None, database_name: str) -> None:
    test_catalog = DynamoDbCatalog("test_ddb_catalog")
    with pytest.raises(NoSuchNamespaceError):
        test_catalog.drop_namespace(database_name)


@mock_aws
def test_load_namespace_properties(_bucket_initialize: None, database_name: str) -> None:
    test_location = f"s3://{BUCKET_NAME}/{database_name}.db"
    test_properties = {
        "comment": "this is a test description",
        "location": test_location,
        "test_property1": "1",
        "test_property2": "2",
        "test_property3": "3",
    }
    test_catalog = DynamoDbCatalog("test_ddb_catalog")
    test_catalog.create_namespace(database_name, test_properties)
    listed_properties = test_catalog.load_namespace_properties(database_name)
    for k, v in listed_properties.items():
        assert k in test_properties
        assert v == test_properties[k]


@mock_aws
def test_load_non_exist_namespace_properties(_bucket_initialize: None, database_name: str) -> None:
    test_catalog = DynamoDbCatalog("test_ddb_catalog")
    with pytest.raises(NoSuchNamespaceError):
        test_catalog.load_namespace_properties(database_name)


@mock_aws
def test_update_namespace_properties(_bucket_initialize: None, database_name: str) -> None:
    test_properties = {
        "comment": "this is a test description",
        "location": f"s3://{BUCKET_NAME}/{database_name}.db",
        "test_property1": "1",
        "test_property2": "2",
        "test_property3": "3",
    }
    removals = {"test_property1", "test_property2", "test_property3", "should_not_removed"}
    updates = {"test_property4": "4", "test_property5": "5", "comment": "updated test description"}
    test_catalog = DynamoDbCatalog("test_ddb_catalog")
    test_catalog.create_namespace(database_name, test_properties)
    update_report = test_catalog.update_namespace_properties(database_name, removals, updates)
    for k in updates:
        assert k in update_report.updated
    for k in removals:
        if k == "should_not_removed":
            assert k in update_report.missing
        else:
            assert k in update_report.removed
    assert test_catalog.load_namespace_properties(database_name)["comment"] == "updated test description"
    test_catalog.drop_namespace(database_name)


@mock_aws
def test_update_namespace_properties_detects_concurrent_update(_bucket_initialize: None, database_name: str) -> None:
    test_catalog = DynamoDbCatalog("test_ddb_catalog")
    other_catalog = DynamoDbCatalog("other_ddb_catalog")
    test_catalog.create_namespace(database_name, {"owner": "me"})
    put_dynamo_item = test_catalog._put_dynamo_item

    def update_from_another_writer(**kwargs: Any) -> None:
        # Another writer updates the namespace after this one has read it
        other_catalog.update_namespace_properties(database_name, updates={"theirs": "1"})
        put_dynamo_item(**kwargs)

    with (
        mock.patch.object(test_catalog, "_put_dynamo_item", side_effect=update_from_another_writer),
        pytest.raises(CommitFailedException, match="concurrent update detected"),
    ):
        test_catalog.update_namespace_properties(database_name, updates={"ours": "1"})

    assert test_catalog.load_namespace_properties(database_name) == {"owner": "me", "theirs": "1"}

    # It works again once the namespace is read again
    test_catalog.update_namespace_properties(database_name, updates={"ours": "1"})
    assert test_catalog.load_namespace_properties(database_name) == {"owner": "me", "theirs": "1", "ours": "1"}


@mock_aws
def test_update_namespace_properties_detects_concurrent_drop(_bucket_initialize: None, database_name: str) -> None:
    test_catalog = DynamoDbCatalog("test_ddb_catalog")
    test_catalog.create_namespace(database_name)
    put_dynamo_item = test_catalog._put_dynamo_item

    def drop_from_another_writer(**kwargs: Any) -> None:
        test_catalog.drop_namespace(database_name)
        put_dynamo_item(**kwargs)

    with (
        mock.patch.object(test_catalog, "_put_dynamo_item", side_effect=drop_from_another_writer),
        pytest.raises(CommitFailedException, match="concurrent update detected"),
    ):
        test_catalog.update_namespace_properties(database_name, updates={"ours": "1"})

    assert (database_name,) not in test_catalog.list_namespaces()


@mock_aws
def test_load_empty_namespace_properties(_bucket_initialize: None, database_name: str) -> None:
    test_catalog = DynamoDbCatalog("test_ddb_catalog")
    test_catalog.create_namespace(database_name)
    listed_properties = test_catalog.load_namespace_properties(database_name)
    assert listed_properties == {}


@mock_aws
def test_update_namespace_properties_overlap_update_removal(_bucket_initialize: None, database_name: str) -> None:
    test_properties = {
        "comment": "this is a test description",
        "location": f"s3://{BUCKET_NAME}/{database_name}.db",
        "test_property1": "1",
        "test_property2": "2",
        "test_property3": "3",
    }
    removals = {"test_property1", "test_property2", "test_property3", "should_not_removed"}
    updates = {"test_property1": "4", "test_property5": "5", "comment": "updated test description"}
    test_catalog = DynamoDbCatalog("test_ddb_catalog")
    test_catalog.create_namespace(database_name, test_properties)
    with pytest.raises(ValueError):
        test_catalog.update_namespace_properties(database_name, removals, updates)
    # should not modify the properties
    assert test_catalog.load_namespace_properties(database_name) == test_properties


@mock_aws
def test_passing_glue_session_properties() -> None:
    session_properties: Properties = {
        "dynamodb.access-key-id": "dynamodb.access-key-id",
        "dynamodb.secret-access-key": "dynamodb.secret-access-key",
        "dynamodb.profile-name": "dynamodb.profile-name",
        "dynamodb.region": "dynamodb.region",
        "dynamodb.session-token": "dynamodb.session-token",
        **UNIFIED_AWS_SESSION_PROPERTIES,
    }

    with mock.patch("boto3.Session") as mock_session:
        mock_client = mock.Mock()
        mock_session.return_value.client.return_value = mock_client
        mock_client.describe_table.return_value = {"Table": {"TableStatus": "ACTIVE"}}
        test_catalog = DynamoDbCatalog("dynamodb", **session_properties)

        mock_session.assert_called_with(
            aws_access_key_id="dynamodb.access-key-id",
            aws_secret_access_key="dynamodb.secret-access-key",
            aws_session_token="dynamodb.session-token",
            region_name="dynamodb.region",
            profile_name="dynamodb.profile-name",
            botocore_session=None,
        )
        assert test_catalog.dynamodb is mock_session().client()


@mock_aws
def test_passing_unified_session_properties_to_dynamodb() -> None:
    session_properties: Properties = {
        "dynamodb.profile-name": "dynamodb.profile-name",
        **UNIFIED_AWS_SESSION_PROPERTIES,
    }

    with mock.patch("boto3.Session") as mock_session:
        mock_client = mock.Mock()
        mock_session.return_value.client.return_value = mock_client
        mock_client.describe_table.return_value = {"Table": {"TableStatus": "ACTIVE"}}
        test_catalog = DynamoDbCatalog("dynamodb", **session_properties)

        mock_session.assert_called_with(
            aws_access_key_id="client.access-key-id",
            aws_secret_access_key="client.secret-access-key",
            aws_session_token="client.session-token",
            region_name="client.region",
            profile_name="dynamodb.profile-name",
            botocore_session=None,
        )
        assert test_catalog.dynamodb is mock_session().client()


@mock_aws
def test_dynamodb_assume_role_with_unified_role_properties() -> None:
    role_arn = "arn:aws:iam::123456789012:role/my-dynamodb-role"
    session_properties: Properties = {
        "client.role-arn": role_arn,
        "client.role-session-name": "my-session",
        "client.region": "us-east-1",
    }

    with mock.patch(
        "pyiceberg.catalog.dynamodb._get_aws_session_with_assumed_role",
        wraps=_get_aws_session_with_assumed_role,
    ) as mock_assume_role:
        DynamoDbCatalog("dynamodb", **session_properties)

    mock_assume_role.assert_called_once_with(
        session=mock.ANY,
        role_arn=role_arn,
        role_session_name="my-session",
        region_name="us-east-1",
    )


@mock_aws
def test_dynamodb_assume_role_prefixed_properties_take_precedence() -> None:
    session_properties: Properties = {
        "dynamodb.role-arn": "arn:aws:iam::123456789012:role/dynamodb-specific-role",
        "dynamodb.role-session-name": "dynamodb-session",
        "client.role-arn": "arn:aws:iam::123456789012:role/unified-role",
        "client.role-session-name": "unified-session",
        "client.region": "us-east-1",
    }

    with mock.patch(
        "pyiceberg.catalog.dynamodb._get_aws_session_with_assumed_role",
        wraps=_get_aws_session_with_assumed_role,
    ) as mock_assume_role:
        DynamoDbCatalog("dynamodb", **session_properties)

    mock_assume_role.assert_called_once_with(
        session=mock.ANY,
        role_arn="arn:aws:iam::123456789012:role/dynamodb-specific-role",
        role_session_name="dynamodb-session",
        region_name="us-east-1",
    )


@mock_aws
def test_dynamodb_assume_role_properties_take_precedence_over_role_properties() -> None:
    session_properties: Properties = {
        "client.assume-role.arn": "arn:aws:iam::123456789012:role/assume-role",
        "client.assume-role.session-name": "assume-role-session",
        "client.role-arn": "arn:aws:iam::123456789012:role/role",
        "client.role-session-name": "role-session",
        "client.region": "us-east-1",
    }

    with mock.patch(
        "pyiceberg.catalog.dynamodb._get_aws_session_with_assumed_role",
        wraps=_get_aws_session_with_assumed_role,
    ) as mock_assume_role:
        DynamoDbCatalog("dynamodb", **session_properties)

    mock_assume_role.assert_called_once_with(
        session=mock.ANY,
        role_arn="arn:aws:iam::123456789012:role/assume-role",
        role_session_name="assume-role-session",
        region_name="us-east-1",
    )


@mock_aws
def test_dynamodb_no_role_arn_does_not_assume_role() -> None:
    with mock.patch("pyiceberg.catalog.dynamodb._get_aws_session_with_assumed_role") as mock_assume_role:
        DynamoDbCatalog("dynamodb", **{"client.region": "us-east-1"})

    mock_assume_role.assert_not_called()


@mock_aws
def test_table_exists(
    _bucket_initialize: None, moto_endpoint_url: str, table_schema_nested: Schema, database_name: str, table_name: str
) -> None:
    identifier = (database_name, table_name)
    test_catalog = DynamoDbCatalog(
        "test_ddb_catalog", client=None, **{"warehouse": f"s3://{BUCKET_NAME}", "s3.endpoint": moto_endpoint_url}
    )
    test_catalog.create_namespace(namespace=database_name)
    test_catalog.create_table(identifier, table_schema_nested)
    # Act and Assert for an existing table
    assert test_catalog.table_exists(identifier) is True
    # Act and Assert for an non-existing  table
    assert test_catalog.table_exists(("non", "exist")) is False


@mock_aws
def test_dynamodb_client_override() -> None:
    catalog_name = "glue"
    test_client = boto3.client("dynamodb", region_name="us-west-2")
    test_catalog = DynamoDbCatalog(catalog_name, test_client)
    assert test_catalog.dynamodb is test_client
