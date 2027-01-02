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
import uuid
from time import time
from typing import TYPE_CHECKING, Any, Optional, Union, cast

import boto3
from botocore.exceptions import ClientError
from typing_extensions import override

from pyiceberg.catalog import (
    BOTOCORE_SESSION,
    ICEBERG,
    METADATA,
    METADATA_LOCATION,
    PREVIOUS_METADATA_LOCATION,
    TABLE_TYPE,
    MetastoreCatalog,
    PropertiesUpdateSummary,
    _get_aws_session_with_assumed_role,
    delete_files,
)
from pyiceberg.exceptions import (
    CommitFailedException,
    CommitStateUnknownException,
    ConditionalCheckFailedException,
    GenericDynamoDbError,
    NamespaceAlreadyExistsError,
    NamespaceNotEmptyError,
    NoSuchIcebergTableError,
    NoSuchNamespaceError,
    NoSuchPropertyException,
    NoSuchTableError,
    TableAlreadyExistsError,
)
from pyiceberg.io import (
    AWS_ACCESS_KEY_ID,
    AWS_ASSUME_ROLE_ARN,
    AWS_ASSUME_ROLE_SESSION_NAME,
    AWS_REGION,
    AWS_ROLE_ARN,
    AWS_ROLE_SESSION_NAME,
    AWS_SECRET_ACCESS_KEY,
    AWS_SESSION_TOKEN,
    load_file_io,
)
from pyiceberg.partitioning import UNPARTITIONED_PARTITION_SPEC, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.serializers import FromInputFile
from pyiceberg.table import CommitTableResponse, Table, TableProperties
from pyiceberg.table.locations import load_location_provider
from pyiceberg.table.metadata import new_table_metadata
from pyiceberg.table.sorting import UNSORTED_SORT_ORDER, SortOrder
from pyiceberg.table.update import (
    TableRequirement,
    TableUpdate,
)
from pyiceberg.typedef import EMPTY_DICT, Identifier, Properties, TableVersion
from pyiceberg.utils.properties import get_first_property_value
from pyiceberg.view import View
from pyiceberg.view.metadata import ViewVersion

if TYPE_CHECKING:
    import pyarrow as pa
    from mypy_boto3_dynamodb.client import DynamoDBClient
    from mypy_boto3_dynamodb.type_defs import (
        AttributeDefinitionTypeDef,
        GlobalSecondaryIndexTypeDef,
        KeySchemaElementTypeDef,
    )


DYNAMODB_CLIENT = "dynamodb"

DYNAMODB_COL_IDENTIFIER = "identifier"
DYNAMODB_COL_NAMESPACE = "namespace"
DYNAMODB_COL_VERSION = "v"
DYNAMODB_COL_UPDATED_AT = "updated_at"
DYNAMODB_COL_CREATED_AT = "created_at"
DYNAMODB_NAMESPACE = "NAMESPACE"
DYNAMODB_NAMESPACE_GSI = "namespace-identifier"
DYNAMODB_PAY_PER_REQUEST = "PAY_PER_REQUEST"

DYNAMODB_TABLE_NAME = "table-name"
DYNAMODB_TABLE_NAME_JAVA = "dynamodb.table-name"
DYNAMODB_TABLE_NAME_DEFAULT = "iceberg"

PROPERTY_KEY_PREFIX = "p."

ACTIVE = "ACTIVE"
ITEM = "Item"

DYNAMODB_PROFILE_NAME = "dynamodb.profile-name"
DYNAMODB_REGION = "dynamodb.region"
DYNAMODB_ACCESS_KEY_ID = "dynamodb.access-key-id"
DYNAMODB_SECRET_ACCESS_KEY = "dynamodb.secret-access-key"
DYNAMODB_SESSION_TOKEN = "dynamodb.session-token"
DYNAMODB_ROLE_ARN = "dynamodb.role-arn"
DYNAMODB_ROLE_SESSION_NAME = "dynamodb.role-session-name"


def _exception_message(exception: Any) -> str:
    return getattr(exception, "message", str(exception))


def _was_retried(exception: Exception) -> bool:
    """Return whether the client retried the failed request, so that an earlier attempt may have been applied."""
    response = getattr(exception.__cause__, "response", {})
    return response.get("ResponseMetadata", {}).get("RetryAttempts") != 0


class DynamoDbCatalog(MetastoreCatalog):
    def __init__(self, name: str, client: Optional["DynamoDBClient"] = None, **properties: str):
        """Dynamodb catalog.

        Args:
            name: Name to identify the catalog.
            client: An optional boto3 dynamodb client.
            properties: Properties for dynamodb client construction and configuration.
        """
        super().__init__(name, **properties)
        if client is not None:
            self.dynamodb = client
        else:
            region_name = get_first_property_value(properties, DYNAMODB_REGION, AWS_REGION)
            session = boto3.Session(
                profile_name=properties.get(DYNAMODB_PROFILE_NAME),
                region_name=region_name,
                botocore_session=properties.get(BOTOCORE_SESSION),
                aws_access_key_id=get_first_property_value(properties, DYNAMODB_ACCESS_KEY_ID, AWS_ACCESS_KEY_ID),
                aws_secret_access_key=get_first_property_value(properties, DYNAMODB_SECRET_ACCESS_KEY, AWS_SECRET_ACCESS_KEY),
                aws_session_token=get_first_property_value(properties, DYNAMODB_SESSION_TOKEN, AWS_SESSION_TOKEN),
            )
            if role_arn := get_first_property_value(properties, DYNAMODB_ROLE_ARN, AWS_ASSUME_ROLE_ARN, AWS_ROLE_ARN):
                session = _get_aws_session_with_assumed_role(
                    session=session,
                    role_arn=role_arn,
                    role_session_name=get_first_property_value(
                        properties, DYNAMODB_ROLE_SESSION_NAME, AWS_ASSUME_ROLE_SESSION_NAME, AWS_ROLE_SESSION_NAME
                    ),
                    region_name=region_name,
                )
            self.dynamodb = session.client(DYNAMODB_CLIENT)

        self.dynamodb_table_name = (
            get_first_property_value(self.properties, DYNAMODB_TABLE_NAME, DYNAMODB_TABLE_NAME_JAVA)
            or DYNAMODB_TABLE_NAME_DEFAULT
        )
        self._ensure_catalog_table_exists_or_create()

    def _ensure_catalog_table_exists_or_create(self) -> None:
        if self._dynamodb_table_exists():
            return

        try:
            self.dynamodb.create_table(
                TableName=self.dynamodb_table_name,
                AttributeDefinitions=CREATE_CATALOG_ATTRIBUTE_DEFINITIONS,
                KeySchema=CREATE_CATALOG_KEY_SCHEMA,
                GlobalSecondaryIndexes=CREATE_CATALOG_GLOBAL_SECONDARY_INDEXES,
                BillingMode=DYNAMODB_PAY_PER_REQUEST,
            )
        except (
            self.dynamodb.exceptions.ResourceInUseException,
            self.dynamodb.exceptions.LimitExceededException,
            self.dynamodb.exceptions.InternalServerError,
        ) as e:
            raise GenericDynamoDbError(_exception_message(e)) from e

    def _dynamodb_table_exists(self) -> bool:
        try:
            response = self.dynamodb.describe_table(TableName=self.dynamodb_table_name)
        except self.dynamodb.exceptions.ResourceNotFoundException:
            return False
        except self.dynamodb.exceptions.InternalServerError as e:
            raise GenericDynamoDbError(_exception_message(e)) from e

        if response["Table"]["TableStatus"] != ACTIVE:
            raise GenericDynamoDbError(f"DynamoDB table for catalog {self.dynamodb_table_name} is not {ACTIVE}")
        return True

    @override
    def create_table(
        self,
        identifier: str | Identifier,
        schema: Union[Schema, "pa.Schema"],
        location: str | None = None,
        partition_spec: PartitionSpec = UNPARTITIONED_PARTITION_SPEC,
        sort_order: SortOrder = UNSORTED_SORT_ORDER,
        properties: Properties = EMPTY_DICT,
    ) -> Table:
        """
        Create an Iceberg table.

        Args:
            identifier: Table identifier.
            schema: Table's schema.
            location: Location for the table. Optional Argument.
            partition_spec: PartitionSpec for the table.
            sort_order: SortOrder for the table.
            properties: Table properties that can be a string based dictionary.

        Returns:
            Table: the created table instance.

        Raises:
            AlreadyExistsError: If a table with the name already exists.
            ValueError: If the identifier is invalid, or no path is given to store metadata.

        """
        schema = self._convert_schema_if_needed(
            schema,
            cast(
                TableVersion,
                int(properties.get(TableProperties.FORMAT_VERSION, TableProperties.DEFAULT_FORMAT_VERSION)),
            ),
        )

        database_name, table_name = self.identifier_to_database_and_table(identifier)
        self._check_table_does_not_exist(identifier)

        location = self._resolve_table_location(location, database_name, table_name)
        provider = load_location_provider(table_location=location, table_properties=properties)
        metadata_location = provider.new_table_metadata_file_location()

        metadata = new_table_metadata(
            location=location, schema=schema, partition_spec=partition_spec, sort_order=sort_order, properties=properties
        )
        io = load_file_io(properties=self.properties, location=metadata_location)
        self._write_metadata(metadata, io, metadata_location)

        self._ensure_namespace_exists(database_name=database_name)

        try:
            self._put_dynamo_item(
                item=_get_create_table_item(
                    database_name=database_name,
                    table_name=table_name,
                    properties=metadata.properties,
                    metadata_location=metadata_location,
                ),
                condition_expression=f"attribute_not_exists({DYNAMODB_COL_IDENTIFIER})",
            )
        except ConditionalCheckFailedException as e:
            raise TableAlreadyExistsError(f"Table {database_name}.{table_name} already exists") from e

        return self.load_table(identifier=identifier)

    @override
    def register_table(self, identifier: str | Identifier, metadata_location: str, overwrite: bool = False) -> Table:
        """Register a new table using existing metadata.

        Args:
            identifier (Union[str, Identifier]): Table identifier for the table
            metadata_location (str): The location to the metadata
            overwrite (bool): Whether to overwrite the existing table, default False

        Returns:
            Table: The newly registered table

        Raises:
            TableAlreadyExistsError: If the table already exists
        """
        raise NotImplementedError

    @override
    def commit_table(
        self, table: Table, requirements: tuple[TableRequirement, ...], updates: tuple[TableUpdate, ...]
    ) -> CommitTableResponse:
        """Commit updates to a table.

        Args:
            table (Table): The table to be updated.
            requirements: (Tuple[TableRequirement, ...]): Table requirements.
            updates: (Tuple[TableUpdate, ...]): Table updates.

        Returns:
            CommitTableResponse: The updated metadata.

        Raises:
            NoSuchTableError: If a table with the given identifier does not exist.
            CommitFailedException: Requirement not met, or a conflict with a concurrent commit.
            CommitStateUnknownException: If it cannot be determined whether the commit was applied.
        """
        table_identifier = table.name()
        database_name, table_name = self.identifier_to_database_and_table(table_identifier, NoSuchTableError)

        current_item: dict[str, Any] | None
        current_table: Table | None
        try:
            current_item = self._get_iceberg_table_item(database_name=database_name, table_name=table_name)
            current_table = self._convert_dynamo_table_item_to_iceberg_table(dynamo_table_item=current_item)
        except NoSuchTableError:
            current_item = None
            current_table = None

        if current_item is not None and current_table is not None:
            # Like Java's checkMetadataLocation, the table being committed must be based on the current metadata,
            # and everything is checked before new metadata is written
            if table.metadata_location != current_table.metadata_location:
                raise CommitFailedException(
                    f"Cannot commit {database_name}.{table_name} because base metadata location "
                    f"'{table.metadata_location}' is not same as the current DynamoDb location "
                    f"'{current_table.metadata_location}'"
                )
            if DYNAMODB_COL_VERSION not in current_item:
                raise CommitFailedException(
                    f"Cannot commit {database_name}.{table_name}: the DynamoDb item has no {DYNAMODB_COL_VERSION} attribute"
                )

        updated_staged_table = self._update_and_stage_table(current_table, table_identifier, requirements, updates)
        if current_table and updated_staged_table.metadata == current_table.metadata:
            # no changes, do nothing
            return CommitTableResponse(metadata=current_table.metadata, metadata_location=current_table.metadata_location)
        if current_item is None:
            # A staged create, as from create_table_transaction
            self._ensure_namespace_exists(database_name=database_name)
        self._write_metadata(
            metadata=updated_staged_table.metadata,
            io=updated_staged_table.io,
            metadata_path=updated_staged_table.metadata_location,
        )

        try:
            if current_item is not None and current_table is not None:
                self._update_table_item(
                    current_item=current_item,
                    current_table=current_table,
                    properties=updated_staged_table.properties,
                    metadata_location=updated_staged_table.metadata_location,
                )
            else:
                item = _get_create_table_item(
                    database_name=database_name,
                    table_name=table_name,
                    properties=updated_staged_table.properties,
                    metadata_location=updated_staged_table.metadata_location,
                )
                self._put_dynamo_item(item=item, condition_expression=f"attribute_not_exists({DYNAMODB_COL_IDENTIFIER})")
        except Exception as e:
            condition_failed = isinstance(e, ConditionalCheckFailedException)
            # Like Java, only a condition failure without retries is conclusive. Any other error can hide a commit
            # that was applied, and a retry fails the condition when an earlier attempt already changed the item.
            if (condition_failed and not _was_retried(e)) or not self._is_committed(
                database_name, table_name, updated_staged_table.metadata_location, e
            ):
                delete_files(updated_staged_table.io, {updated_staged_table.metadata_location}, METADATA)
                if not condition_failed:
                    raise CommitFailedException(f"Cannot commit {database_name}.{table_name} due to unexpected exception") from e
                if current_item is None:
                    raise TableAlreadyExistsError(f"Table {database_name}.{table_name} already exists") from e
                raise CommitFailedException(f"Cannot commit {database_name}.{table_name}: concurrent update detected") from e

        return CommitTableResponse(
            metadata=updated_staged_table.metadata, metadata_location=updated_staged_table.metadata_location
        )

    @override
    def load_table(self, identifier: str | Identifier) -> Table:
        """
        Load the table's metadata and returns the table instance.

        You can also use this method to check for table existence using 'try catalog.table() except TableNotFoundError'.
        Note: This method doesn't scan data stored in the table.

        Args:
            identifier: Table identifier.

        Returns:
            Table: the table instance with its metadata.

        Raises:
            NoSuchTableError: If a table with the name does not exist, or the identifier is invalid.
        """
        database_name, table_name = self.identifier_to_database_and_table(identifier, NoSuchTableError)
        dynamo_table_item = self._get_iceberg_table_item(database_name=database_name, table_name=table_name)
        return self._convert_dynamo_table_item_to_iceberg_table(dynamo_table_item=dynamo_table_item)

    @override
    def drop_table(self, identifier: str | Identifier) -> None:
        """Drop a table.

        Args:
            identifier: Table identifier.

        Raises:
            NoSuchTableError: If a table with the name does not exist, or the identifier is invalid.
            NoSuchIcebergTableError: When the table's table_type is not Iceberg.
            NoSuchPropertyException: When the table has no table_type.
            CommitFailedException: When the table is changed or dropped while it is being dropped.
        """
        database_name, table_name = self.identifier_to_database_and_table(identifier, NoSuchTableError)

        dynamo_table_item = self._get_iceberg_table_item(database_name=database_name, table_name=table_name)
        _check_iceberg_table_type(
            _convert_dynamo_item_to_regular_dict(dynamo_table_item), database_name=database_name, table_name=table_name
        )
        version = dynamo_table_item[DYNAMODB_COL_VERSION]

        try:
            self._delete_dynamo_item(
                namespace=database_name,
                identifier=f"{database_name}.{table_name}",
                condition_expression=f"{DYNAMODB_COL_VERSION} = :v",
                expression_attribute_values={":v": version},
            )
        except ConditionalCheckFailedException as e:
            raise CommitFailedException(f"Cannot drop {database_name}.{table_name}: concurrent update detected") from e

    @override
    def rename_table(self, from_identifier: str | Identifier, to_identifier: str | Identifier) -> Table:
        """Rename a fully classified table name.

        This method can only rename Iceberg tables in AWS Glue.

        Args:
            from_identifier: Existing table identifier.
            to_identifier: New table identifier.

        Returns:
            Table: the updated table instance with its metadata.

        Raises:
            ValueError: When from table identifier is invalid.
            NoSuchTableError: When a table with the name does not exist.
            NoSuchIcebergTableError: When from table is not a valid iceberg table.
            NoSuchPropertyException: When from table miss some required properties.
            NoSuchNamespaceError: When the destination namespace doesn't exist.
            TableAlreadyExistsError: When a table with the new name already exists.
            CommitFailedException: When the table is changed or dropped while it is being renamed.
        """
        from_database_name, from_table_name = self.identifier_to_database_and_table(from_identifier, NoSuchTableError)
        to_database_name, to_table_name = self.identifier_to_database_and_table(to_identifier)

        from_table_item = self._get_iceberg_table_item(database_name=from_database_name, table_name=from_table_name)

        try:
            # Verify that from_identifier is a valid iceberg table
            self._convert_dynamo_table_item_to_iceberg_table(dynamo_table_item=from_table_item)
        except NoSuchPropertyException as e:
            raise NoSuchPropertyException(
                f"Failed to rename table {from_database_name}.{from_table_name} since it is missing required properties"
            ) from e
        except NoSuchIcebergTableError as e:
            raise NoSuchIcebergTableError(
                f"Failed to rename table {from_database_name}.{from_table_name} since it is not a valid iceberg table"
            ) from e

        self._ensure_namespace_exists(database_name=from_database_name)
        self._ensure_namespace_exists(database_name=to_database_name)

        # A transaction cannot write the same item twice
        if (from_database_name, from_table_name) == (to_database_name, to_table_name):
            raise TableAlreadyExistsError(f"Table {to_database_name}.{to_table_name} already exists")

        from_version = from_table_item[DYNAMODB_COL_VERSION]["S"]
        to_table_item = _get_rename_table_item(
            from_dynamo_table_item=from_table_item, to_database_name=to_database_name, to_table_name=to_table_name
        )

        # Like Java, move the item in one transaction, and only if it is unchanged since it was read
        try:
            self.dynamodb.transact_write_items(
                TransactItems=[
                    {
                        "Delete": {
                            "TableName": self.dynamodb_table_name,
                            "Key": {
                                DYNAMODB_COL_IDENTIFIER: {"S": f"{from_database_name}.{from_table_name}"},
                                DYNAMODB_COL_NAMESPACE: {"S": from_database_name},
                            },
                            "ConditionExpression": f"{DYNAMODB_COL_VERSION} = :v",
                            "ExpressionAttributeValues": {":v": {"S": from_version}},
                        }
                    },
                    {
                        "Put": {
                            "TableName": self.dynamodb_table_name,
                            "Item": to_table_item,
                            "ConditionExpression": f"attribute_not_exists({DYNAMODB_COL_IDENTIFIER})",
                        }
                    },
                ]
            )
        except self.dynamodb.exceptions.TransactionCanceledException as e:
            # The reasons are optional, and in the order of the transaction's items
            reasons = e.response.get("CancellationReasons")
            delete_reason, put_reason = (reason.get("Code") for reason in reasons) if reasons else (None, None)
            if put_reason == "ConditionalCheckFailed":
                raise TableAlreadyExistsError(f"Table {to_database_name}.{to_table_name} already exists") from e
            if delete_reason == "ConditionalCheckFailed":
                raise CommitFailedException(
                    f"Cannot rename {from_database_name}.{from_table_name}: concurrent update detected"
                ) from e
            raise GenericDynamoDbError(_exception_message(e)) from e
        except (
            self.dynamodb.exceptions.ProvisionedThroughputExceededException,
            self.dynamodb.exceptions.RequestLimitExceeded,
            self.dynamodb.exceptions.InternalServerError,
            self.dynamodb.exceptions.ResourceNotFoundException,
        ) as e:
            raise GenericDynamoDbError(_exception_message(e)) from e
        except ClientError as e:
            # Older botocore versions have no ThrottlingException on the DynamoDB client
            if e.response["Error"]["Code"] == "ThrottlingException":
                raise GenericDynamoDbError(_exception_message(e)) from e
            raise

        return self.load_table(to_identifier)

    @override
    def create_namespace(self, namespace: str | Identifier, properties: Properties = EMPTY_DICT) -> None:
        """Create a namespace in the catalog.

        Args:
            namespace: Namespace identifier.
            properties: A string dictionary of properties for the given namespace.

        Raises:
            ValueError: If the identifier is invalid.
            AlreadyExistsError: If a namespace with the given name already exists.
        """
        database_name = self.identifier_to_database(namespace)

        try:
            self._put_dynamo_item(
                item=_get_create_database_item(database_name=database_name, properties=properties),
                condition_expression=f"attribute_not_exists({DYNAMODB_COL_NAMESPACE})",
            )
        except ConditionalCheckFailedException as e:
            raise NamespaceAlreadyExistsError(f"Database {database_name} already exists") from e

    @override
    def drop_namespace(self, namespace: str | Identifier) -> None:
        """Drop a namespace.

        A Glue namespace can only be dropped if it is empty.

        Args:
            namespace: Namespace identifier.

        Raises:
            NoSuchNamespaceError: If a namespace with the given name does not exist, or the identifier is invalid.
            NamespaceNotEmptyError: If the namespace is not empty.
        """
        database_name = self.identifier_to_database(namespace, NoSuchNamespaceError)
        table_identifiers = self.list_tables(namespace=database_name)

        if len(table_identifiers) > 0:
            raise NamespaceNotEmptyError(f"Database {database_name} is not empty")

        try:
            self._delete_dynamo_item(
                namespace=database_name,
                identifier=DYNAMODB_NAMESPACE,
                condition_expression=f"attribute_exists({DYNAMODB_COL_IDENTIFIER})",
            )
        except ConditionalCheckFailedException as e:
            raise NoSuchNamespaceError(f"Database does not exist: {database_name}") from e

    @override
    def list_tables(self, namespace: str | Identifier) -> list[Identifier]:
        """List Iceberg tables under the given namespace in the catalog.

        Args:
            namespace (str | Identifier): Namespace identifier to search.

        Returns:
            List[Identifier]: list of table identifiers.

        Raises:
            NoSuchNamespaceError: If a namespace with the given name does not exist, or the identifier is invalid.
        """
        database_name = self.identifier_to_database(namespace, NoSuchNamespaceError)

        paginator = self.dynamodb.get_paginator("query")

        table_identifiers = []
        try:
            page_iterator = paginator.paginate(
                TableName=self.dynamodb_table_name,
                IndexName=DYNAMODB_NAMESPACE_GSI,
                KeyConditionExpression=f"{DYNAMODB_COL_NAMESPACE} = :namespace ",
                ExpressionAttributeValues={
                    ":namespace": {
                        "S": database_name,
                    }
                },
            )
            for page in page_iterator:
                for item in page["Items"]:
                    _dict = _convert_dynamo_item_to_regular_dict(item)
                    identifier_col = _dict[DYNAMODB_COL_IDENTIFIER]
                    if identifier_col == DYNAMODB_NAMESPACE:
                        continue

                    table_identifiers.append(self.identifier_to_tuple(identifier_col))
        except (
            self.dynamodb.exceptions.ProvisionedThroughputExceededException,
            self.dynamodb.exceptions.RequestLimitExceeded,
            self.dynamodb.exceptions.InternalServerError,
            self.dynamodb.exceptions.ResourceNotFoundException,
        ) as e:
            raise GenericDynamoDbError(_exception_message(e)) from e

        if not table_identifiers:
            # GSI queries are eventually consistent, so check the namespace with a consistent read
            self._ensure_namespace_exists(database_name=database_name)

        return table_identifiers

    @override
    def list_namespaces(self, namespace: str | Identifier = ()) -> list[Identifier]:
        """List top-level namespaces from the catalog.

        We do not support hierarchical namespace.

        Returns:
            List[Identifier]: a List of namespace identifiers.
        """
        # Hierarchical namespace is not supported. Return an empty list
        if namespace:
            return []

        paginator = self.dynamodb.get_paginator("query")

        database_identifiers = []
        try:
            page_iterator = paginator.paginate(
                TableName=self.dynamodb_table_name,
                ConsistentRead=True,
                KeyConditionExpression=f"{DYNAMODB_COL_IDENTIFIER} = :identifier",
                ExpressionAttributeValues={
                    ":identifier": {
                        "S": DYNAMODB_NAMESPACE,
                    }
                },
            )
            for page in page_iterator:
                for item in page["Items"]:
                    _dict = _convert_dynamo_item_to_regular_dict(item)
                    namespace_col = _dict[DYNAMODB_COL_NAMESPACE]
                    database_identifiers.append(self.identifier_to_tuple(namespace_col))
        except (
            self.dynamodb.exceptions.ProvisionedThroughputExceededException,
            self.dynamodb.exceptions.RequestLimitExceeded,
            self.dynamodb.exceptions.InternalServerError,
            self.dynamodb.exceptions.ResourceNotFoundException,
        ) as e:
            raise GenericDynamoDbError(_exception_message(e)) from e

        return database_identifiers

    @override
    def load_namespace_properties(self, namespace: str | Identifier) -> Properties:
        """
        Get properties for a namespace.

        Args:
            namespace: Namespace identifier.

        Returns:
            Properties: Properties for the given namespace.

        Raises:
            NoSuchNamespaceError: If a namespace with the given name does not exist, or identifier is invalid.
        """
        database_name = self.identifier_to_database(namespace, NoSuchNamespaceError)
        namespace_item = self._get_iceberg_namespace_item(database_name=database_name)
        namespace_dict = _convert_dynamo_item_to_regular_dict(namespace_item)
        return _get_namespace_properties(namespace_dict=namespace_dict)

    @override
    def update_namespace_properties(
        self, namespace: str | Identifier, removals: set[str] | None = None, updates: Properties = EMPTY_DICT
    ) -> PropertiesUpdateSummary:
        """
        Remove or update provided property keys for a namespace.

        Args:
            namespace: Namespace identifier
            removals: Set of property keys that need to be removed. Optional Argument.
            updates: Properties to be updated for the given namespace.

        Raises:
            NoSuchNamespaceError: If a namespace with the given name does not exist， or identifier is invalid.
            ValueError: If removals and updates have overlapping keys.
            CommitFailedException: When the namespace is changed or dropped while it is being updated.
        """
        database_name = self.identifier_to_database(namespace, NoSuchNamespaceError)
        namespace_item = self._get_iceberg_namespace_item(database_name=database_name)
        namespace_dict = _convert_dynamo_item_to_regular_dict(namespace_item)
        current_properties = _get_namespace_properties(namespace_dict=namespace_dict)

        properties_update_summary, updated_properties = self._get_updated_props_and_update_summary(
            current_properties=current_properties, removals=removals, updates=updates
        )

        try:
            self._put_dynamo_item(
                item=_get_update_database_item(
                    namespace_item=namespace_item,
                    updated_properties=updated_properties,
                ),
                condition_expression=f"{DYNAMODB_COL_VERSION} = :v",
                expression_attribute_values={":v": namespace_item[DYNAMODB_COL_VERSION]},
            )
        except ConditionalCheckFailedException as e:
            raise CommitFailedException(f"Cannot update namespace {database_name}: concurrent update detected") from e

        return properties_update_summary

    @override
    def create_view(
        self,
        identifier: str | Identifier,
        schema: Union[Schema, "pa.Schema"],
        view_version: ViewVersion,
        location: str | None = None,
        properties: Properties = EMPTY_DICT,
    ) -> View:
        raise NotImplementedError

    @override
    def replace_view(
        self,
        identifier: str | Identifier,
        schema: Union[Schema, "pa.Schema"],
        view_version: ViewVersion,
        location: str | None = None,
        properties: Properties = EMPTY_DICT,
    ) -> View:
        raise NotImplementedError

    @override
    def list_views(self, namespace: str | Identifier) -> list[Identifier]:
        raise NotImplementedError

    @override
    def register_view(self, identifier: str | Identifier, metadata_location: str) -> View:
        raise NotImplementedError

    @override
    def drop_view(self, identifier: str | Identifier) -> None:
        raise NotImplementedError

    @override
    def view_exists(self, identifier: str | Identifier) -> bool:
        raise NotImplementedError

    @override
    def load_view(self, identifier: str | Identifier) -> View:
        raise NotImplementedError

    @override
    def rename_view(self, from_identifier: str | Identifier, to_identifier: str | Identifier) -> None:
        raise NotImplementedError

    def _get_iceberg_table_item(self, database_name: str, table_name: str) -> dict[str, Any]:
        try:
            return self._get_dynamo_item(identifier=f"{database_name}.{table_name}", namespace=database_name)
        except ValueError as e:
            raise NoSuchTableError(f"Table does not exist: {database_name}.{table_name}") from e

    def _get_iceberg_namespace_item(self, database_name: str) -> dict[str, Any]:
        try:
            return self._get_dynamo_item(identifier=DYNAMODB_NAMESPACE, namespace=database_name)
        except ValueError as e:
            raise NoSuchNamespaceError(f"Namespace does not exist: {database_name}") from e

    def _ensure_namespace_exists(self, database_name: str) -> dict[str, Any]:
        return self._get_iceberg_namespace_item(database_name)

    def _get_dynamo_item(self, identifier: str, namespace: str) -> dict[str, Any]:
        try:
            response = self.dynamodb.get_item(
                TableName=self.dynamodb_table_name,
                ConsistentRead=True,
                Key={
                    DYNAMODB_COL_IDENTIFIER: {
                        "S": identifier,
                    },
                    DYNAMODB_COL_NAMESPACE: {
                        "S": namespace,
                    },
                },
            )
            if ITEM in response:
                return response[ITEM]
            raise ValueError(f"Item not found. identifier: {identifier} - namespace: {namespace}")
        except self.dynamodb.exceptions.ResourceNotFoundException as e:
            raise ValueError(f"Item not found. identifier: {identifier} - namespace: {namespace}") from e
        except (
            self.dynamodb.exceptions.ProvisionedThroughputExceededException,
            self.dynamodb.exceptions.RequestLimitExceeded,
            self.dynamodb.exceptions.InternalServerError,
        ) as e:
            raise GenericDynamoDbError(_exception_message(e)) from e

    def _put_dynamo_item(
        self,
        item: dict[str, Any],
        condition_expression: str,
        expression_attribute_values: dict[str, Any] | None = None,
    ) -> None:
        put_kwargs: dict[str, Any] = {}
        if expression_attribute_values:
            put_kwargs["ExpressionAttributeValues"] = expression_attribute_values
        try:
            self.dynamodb.put_item(
                TableName=self.dynamodb_table_name,
                Item=item,
                ConditionExpression=condition_expression,
                **put_kwargs,
            )
        except self.dynamodb.exceptions.ConditionalCheckFailedException as e:
            raise ConditionalCheckFailedException(f"Condition expression check failed: {condition_expression} - {item}") from e
        except (
            self.dynamodb.exceptions.ProvisionedThroughputExceededException,
            self.dynamodb.exceptions.RequestLimitExceeded,
            self.dynamodb.exceptions.InternalServerError,
            self.dynamodb.exceptions.ResourceNotFoundException,
            self.dynamodb.exceptions.ItemCollectionSizeLimitExceededException,
            self.dynamodb.exceptions.TransactionConflictException,
        ) as e:
            raise GenericDynamoDbError(_exception_message(e)) from e

    def _is_committed(self, database_name: str, table_name: str, metadata_location: str, commit_error: Exception) -> bool:
        """Return whether the table's current or previous metadata includes the metadata location of a failed commit.

        Raises:
            CommitStateUnknownException: If the table cannot be loaded. The new metadata file must then be kept.
        """
        try:
            table = self.load_table((database_name, table_name))
        except Exception as e:
            raise CommitStateUnknownException(
                f"Cannot determine whether the commit to {database_name}.{table_name} was applied: "
                f"{commit_error}; failed to load the table: {e}"
            ) from commit_error
        return metadata_location == table.metadata_location or any(
            entry.metadata_file == metadata_location for entry in table.metadata.metadata_log
        )

    def _update_table_item(
        self, current_item: dict[str, Any], current_table: Table, properties: Properties, metadata_location: str
    ) -> None:
        """Update the table item of a commit in place, like Java, so that attributes the commit does not own are kept.

        The table properties are set, and those the commit removed are removed. The update only succeeds if the
        item's version is unchanged since it was read, so a concurrent commit makes this one fail instead of
        being overwritten.
        """
        attributes: dict[str, dict[str, str]] = {
            **{_add_property_prefix(key): {"S": value} for key, value in properties.items()},
            _add_property_prefix(TABLE_TYPE): {"S": ICEBERG.upper()},
            _add_property_prefix(METADATA_LOCATION): {"S": metadata_location},
            _add_property_prefix(PREVIOUS_METADATA_LOCATION): {"S": current_table.metadata_location},
            DYNAMODB_COL_VERSION: {"S": str(uuid.uuid4())},
            DYNAMODB_COL_UPDATED_AT: {"N": str(round(time() * 1000))},
        }
        # A removed table property can share its name with an attribute the catalog sets, which must stay
        removed = [attribute for key in current_table.properties if (attribute := _add_property_prefix(key)) not in attributes]

        names = {"#version": DYNAMODB_COL_VERSION}
        values: dict[str, Any] = {":version": current_item[DYNAMODB_COL_VERSION]}
        set_parts = []
        for idx, (attribute, value) in enumerate(attributes.items()):
            names[f"#k{idx}"] = attribute
            values[f":v{idx}"] = value
            set_parts.append(f"#k{idx} = :v{idx}")
        remove_parts = []
        for idx, attribute in enumerate(removed):
            names[f"#r{idx}"] = attribute
            remove_parts.append(f"#r{idx}")
        update_expression = f"SET {', '.join(set_parts)}" + (f" REMOVE {', '.join(remove_parts)}" if remove_parts else "")

        condition_expression = "#version = :version"
        try:
            self.dynamodb.update_item(
                TableName=self.dynamodb_table_name,
                Key={
                    DYNAMODB_COL_IDENTIFIER: current_item[DYNAMODB_COL_IDENTIFIER],
                    DYNAMODB_COL_NAMESPACE: current_item[DYNAMODB_COL_NAMESPACE],
                },
                UpdateExpression=update_expression,
                ConditionExpression=condition_expression,
                ExpressionAttributeNames=names,
                ExpressionAttributeValues=values,
            )
        except self.dynamodb.exceptions.ConditionalCheckFailedException as e:
            raise ConditionalCheckFailedException(
                f"Condition expression check failed: {condition_expression} - {current_item[DYNAMODB_COL_IDENTIFIER]}"
            ) from e
        except (
            self.dynamodb.exceptions.ProvisionedThroughputExceededException,
            self.dynamodb.exceptions.RequestLimitExceeded,
            self.dynamodb.exceptions.InternalServerError,
            self.dynamodb.exceptions.ResourceNotFoundException,
            self.dynamodb.exceptions.ItemCollectionSizeLimitExceededException,
            self.dynamodb.exceptions.TransactionConflictException,
        ) as e:
            raise GenericDynamoDbError(_exception_message(e)) from e

    def _delete_dynamo_item(
        self,
        namespace: str,
        identifier: str,
        condition_expression: str,
        expression_attribute_values: dict[str, Any] | None = None,
    ) -> None:
        delete_kwargs: dict[str, Any] = {}
        if expression_attribute_values:
            delete_kwargs["ExpressionAttributeValues"] = expression_attribute_values
        try:
            self.dynamodb.delete_item(
                TableName=self.dynamodb_table_name,
                Key={
                    DYNAMODB_COL_IDENTIFIER: {
                        "S": identifier,
                    },
                    DYNAMODB_COL_NAMESPACE: {
                        "S": namespace,
                    },
                },
                ConditionExpression=condition_expression,
                **delete_kwargs,
            )
        except self.dynamodb.exceptions.ConditionalCheckFailedException as e:
            raise ConditionalCheckFailedException(
                f"Condition expression check failed: {condition_expression} - {identifier}"
            ) from e
        except (
            self.dynamodb.exceptions.ProvisionedThroughputExceededException,
            self.dynamodb.exceptions.RequestLimitExceeded,
            self.dynamodb.exceptions.InternalServerError,
            self.dynamodb.exceptions.ResourceNotFoundException,
            self.dynamodb.exceptions.ItemCollectionSizeLimitExceededException,
            self.dynamodb.exceptions.TransactionConflictException,
        ) as e:
            raise GenericDynamoDbError(_exception_message(e)) from e

    def _convert_dynamo_table_item_to_iceberg_table(self, dynamo_table_item: dict[str, Any]) -> Table:
        table_dict = _convert_dynamo_item_to_regular_dict(dynamo_table_item)

        for prop in [_add_property_prefix(prop) for prop in (TABLE_TYPE, METADATA_LOCATION)] + [
            DYNAMODB_COL_IDENTIFIER,
            DYNAMODB_COL_NAMESPACE,
            DYNAMODB_COL_CREATED_AT,
        ]:
            if prop not in table_dict:
                raise NoSuchPropertyException(f"Iceberg required property {prop} is missing: {dynamo_table_item}")

        identifier = table_dict[DYNAMODB_COL_IDENTIFIER]
        metadata_location = table_dict[_add_property_prefix(METADATA_LOCATION)]
        database_name, table_name = self.identifier_to_database_and_table(identifier, NoSuchTableError)

        _check_iceberg_table_type(table_dict, database_name=database_name, table_name=table_name)

        io = load_file_io(properties=self.properties, location=metadata_location)
        file = io.new_input(metadata_location)
        metadata = FromInputFile.table_metadata(file)
        return Table(
            identifier=(database_name, table_name),
            metadata=metadata,
            metadata_location=metadata_location,
            io=self._load_file_io(location=metadata_location, table_properties=metadata.properties),
            catalog=self,
        )

    def _get_default_warehouse_location(self, database_name: str, table_name: str) -> str:
        """Override the default warehouse location to follow Hive-style conventions."""
        return self._get_hive_style_warehouse_location(database_name, table_name)


def _get_create_table_item(database_name: str, table_name: str, properties: Properties, metadata_location: str) -> dict[str, Any]:
    current_timestamp_ms = str(round(time() * 1000))
    _dict = {
        DYNAMODB_COL_IDENTIFIER: {
            "S": f"{database_name}.{table_name}",
        },
        DYNAMODB_COL_NAMESPACE: {
            "S": database_name,
        },
        DYNAMODB_COL_VERSION: {
            "S": str(uuid.uuid4()),
        },
        DYNAMODB_COL_CREATED_AT: {
            "N": current_timestamp_ms,
        },
        DYNAMODB_COL_UPDATED_AT: {
            "N": current_timestamp_ms,
        },
    }

    for key, val in properties.items():
        _dict[_add_property_prefix(key)] = {"S": val}

    _dict[_add_property_prefix(TABLE_TYPE)] = {"S": ICEBERG.upper()}
    _dict[_add_property_prefix(METADATA_LOCATION)] = {"S": metadata_location}
    _dict[_add_property_prefix(PREVIOUS_METADATA_LOCATION)] = {"S": ""}

    return _dict


def _get_rename_table_item(from_dynamo_table_item: dict[str, Any], to_database_name: str, to_table_name: str) -> dict[str, Any]:
    _dict = from_dynamo_table_item
    current_timestamp_ms = str(round(time() * 1000))
    _dict[DYNAMODB_COL_IDENTIFIER]["S"] = f"{to_database_name}.{to_table_name}"
    _dict[DYNAMODB_COL_NAMESPACE]["S"] = to_database_name
    _dict[DYNAMODB_COL_VERSION]["S"] = str(uuid.uuid4())
    _dict[DYNAMODB_COL_UPDATED_AT]["N"] = current_timestamp_ms
    return _dict


def _get_create_database_item(database_name: str, properties: Properties) -> dict[str, Any]:
    current_timestamp_ms = str(round(time() * 1000))
    _dict = {
        DYNAMODB_COL_IDENTIFIER: {
            "S": DYNAMODB_NAMESPACE,
        },
        DYNAMODB_COL_NAMESPACE: {
            "S": database_name,
        },
        DYNAMODB_COL_VERSION: {
            "S": str(uuid.uuid4()),
        },
        DYNAMODB_COL_CREATED_AT: {
            "N": current_timestamp_ms,
        },
        DYNAMODB_COL_UPDATED_AT: {
            "N": current_timestamp_ms,
        },
    }

    for key, val in properties.items():
        _dict[_add_property_prefix(key)] = {"S": val}

    return _dict


def _get_update_database_item(namespace_item: dict[str, Any], updated_properties: Properties) -> dict[str, Any]:
    current_timestamp_ms = str(round(time() * 1000))

    _dict = {
        DYNAMODB_COL_IDENTIFIER: namespace_item[DYNAMODB_COL_IDENTIFIER],
        DYNAMODB_COL_NAMESPACE: namespace_item[DYNAMODB_COL_NAMESPACE],
        DYNAMODB_COL_VERSION: {
            "S": str(uuid.uuid4()),
        },
        DYNAMODB_COL_CREATED_AT: namespace_item[DYNAMODB_COL_CREATED_AT],
        DYNAMODB_COL_UPDATED_AT: {
            "N": current_timestamp_ms,
        },
    }

    for key, val in updated_properties.items():
        _dict[_add_property_prefix(key)] = {"S": val}

    return _dict


CREATE_CATALOG_ATTRIBUTE_DEFINITIONS: "list[AttributeDefinitionTypeDef]" = [
    {
        "AttributeName": DYNAMODB_COL_IDENTIFIER,
        "AttributeType": "S",
    },
    {
        "AttributeName": DYNAMODB_COL_NAMESPACE,
        "AttributeType": "S",
    },
]

CREATE_CATALOG_KEY_SCHEMA: "list[KeySchemaElementTypeDef]" = [
    {
        "AttributeName": DYNAMODB_COL_IDENTIFIER,
        "KeyType": "HASH",
    },
    {
        "AttributeName": DYNAMODB_COL_NAMESPACE,
        "KeyType": "RANGE",
    },
]


CREATE_CATALOG_GLOBAL_SECONDARY_INDEXES: "list[GlobalSecondaryIndexTypeDef]" = [
    {
        "IndexName": DYNAMODB_NAMESPACE_GSI,
        "KeySchema": [
            {
                "AttributeName": DYNAMODB_COL_NAMESPACE,
                "KeyType": "HASH",
            },
            {
                "AttributeName": DYNAMODB_COL_IDENTIFIER,
                "KeyType": "RANGE",
            },
        ],
        "Projection": {
            "ProjectionType": "KEYS_ONLY",
        },
    }
]


def _get_namespace_properties(namespace_dict: dict[str, str]) -> Properties:
    # removeprefix removes the literal prefix, unlike lstrip which removes any leading prefix characters
    return {
        key.removeprefix(PROPERTY_KEY_PREFIX): val for key, val in namespace_dict.items() if key.startswith(PROPERTY_KEY_PREFIX)
    }


def _convert_dynamo_item_to_regular_dict(dynamo_json: dict[str, Any]) -> dict[str, str]:
    """Convert a dynamo json to a regular json.

    Example of a dynamo json:
    {
        "AlbumTitle": {
            "S": "Songs About Life",
        },
        "Artist": {
            "S": "Acme Band",
        },
        "SongTitle": {
            "S": "Happy Day",
        }
    }

    Converted to regular json:
    {
        "AlbumTitle": "Songs About Life",
        "Artist": "Acme Band",
        "SongTitle": "Happy Day"
    }

    Only "S" and "N" data types are supported since those are the only ones that Iceberg is utilizing.
    """
    regular_json = {}
    for column_name, val_dict in dynamo_json.items():
        keys = list(val_dict.keys())

        if len(keys) != 1:
            raise ValueError(f"Expecting only 1 key: {keys}")

        data_type = keys[0]
        if data_type not in ("S", "N"):
            raise ValueError("Only S and N data types are supported.")

        values = list(val_dict.values())
        if len(values) != 1:
            raise ValueError(f"Expecting only 1 value: {values}")

        column_value = values[0]
        regular_json[column_name] = column_value

    return regular_json


def _check_iceberg_table_type(table_dict: dict[str, str], database_name: str, table_name: str) -> None:
    if (table_type := table_dict.get(_add_property_prefix(TABLE_TYPE))) is None:
        raise NoSuchPropertyException(f"Iceberg required property {_add_property_prefix(TABLE_TYPE)} is missing: {table_dict}")
    if table_type.lower() != ICEBERG:
        raise NoSuchIcebergTableError(f"Property table_type is {table_type}, expected {ICEBERG}: {database_name}.{table_name}")


def _add_property_prefix(prop: str) -> str:
    return PROPERTY_KEY_PREFIX + prop
