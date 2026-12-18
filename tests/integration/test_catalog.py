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
import uuid
from collections.abc import Generator
from pathlib import Path, PosixPath
from typing import Any

import pytest
from pytest_lazy_fixtures import lf
from thrift.Thrift import TApplicationException

from pyiceberg.catalog import Catalog, MetastoreCatalog, load_catalog
from pyiceberg.catalog.hive import HiveCatalog
from pyiceberg.catalog.memory import InMemoryCatalog
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import (
    CommitFailedException,
    NamespaceAlreadyExistsError,
    NamespaceNotEmptyError,
    NoSuchNamespaceError,
    NoSuchTableError,
    NoSuchViewError,
    TableAlreadyExistsError,
    ValidationError,
)
from pyiceberg.io import WAREHOUSE
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import INITIAL_SCHEMA_ID, Schema
from pyiceberg.table.metadata import INITIAL_SPEC_ID
from pyiceberg.table.sorting import INITIAL_SORT_ORDER_ID, SortField, SortOrder
from pyiceberg.transforms import BucketTransform, DayTransform, IdentityTransform
from pyiceberg.types import IntegerType, LongType, NestedField, StringType, TimestampType, UUIDType
from pyiceberg.view import View
from pyiceberg.view.metadata import SQLViewRepresentation, ViewMetadata, ViewRepresentation, ViewVersion
from tests.conftest import (
    clean_up,
    does_support_atomic_concurrent_updates,
    does_support_dot_in_identifier,
    does_support_nested_namespaces,
    does_support_purge_table,
    does_support_schema_evolution,
    does_support_slash_in_identifier,
)


@pytest.fixture(scope="function")
def memory_catalog(tmp_path: PosixPath, database_name: str) -> Generator[Catalog, None, None]:
    test_catalog = InMemoryCatalog(
        "test.in_memory.catalog", **{WAREHOUSE: tmp_path.absolute().as_posix(), "test.key": "test.value"}
    )
    yield test_catalog

    clean_up(test_catalog, database_name)
    test_catalog.close()


@pytest.fixture(scope="function")
def sqlite_catalog_memory(warehouse: Path, database_name: str) -> Generator[Catalog, None, None]:
    test_catalog = SqlCatalog(
        "sqlitememory", uri="sqlite:///:memory:", warehouse=f"file://{warehouse}", **{"jdbc.strict-mode": "true"}
    )

    yield test_catalog

    clean_up(test_catalog, database_name)
    test_catalog.close()


@pytest.fixture(scope="function")
def sqlite_catalog_file(warehouse: Path, database_name: str) -> Generator[Catalog, None, None]:
    test_catalog = SqlCatalog(
        "sqlitefile",
        uri=f"sqlite:////{warehouse}/sql-catalog.db",
        warehouse=f"file://{warehouse}",
        **{"jdbc.strict-mode": "true"},
    )

    yield test_catalog

    clean_up(test_catalog, database_name)
    test_catalog.close()


@pytest.fixture(scope="function")
def rest_catalog(database_name: str) -> Generator[Catalog, None, None]:
    test_catalog = RestCatalog("rest", uri="http://localhost:8181")

    yield test_catalog

    clean_up(test_catalog, database_name)


@pytest.fixture(scope="function")
def rest_test_catalog(database_name: str) -> Generator[Catalog, None, None]:
    if test_catalog_name := os.environ.get("PYICEBERG_TEST_CATALOG"):
        test_catalog = load_catalog(test_catalog_name)
        yield test_catalog
        clean_up(test_catalog, database_name)
    else:
        pytest.skip("PYICEBERG_TEST_CATALOG environment variables not set")


@pytest.fixture(scope="function")
def hive_catalog(database_name: str) -> Generator[Catalog, None, None]:
    test_catalog = HiveCatalog(
        "test_hive_catalog",
        **{
            "uri": "thrift://localhost:9083",
            "s3.endpoint": "http://localhost:9000",
            "s3.access-key-id": "admin",
            "s3.secret-access-key": "password",
        },
    )
    yield test_catalog
    clean_up(test_catalog, database_name)


CATALOGS = [
    lf("memory_catalog"),
    lf("sqlite_catalog_memory"),
    lf("sqlite_catalog_file"),
    lf("rest_catalog"),
    lf("hive_catalog"),
    lf("rest_test_catalog"),
]


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_create_table_with_default_location(
    test_catalog: Catalog, table_schema_nested: Schema, table_name: str, database_name: str
) -> None:
    identifier = (database_name, table_name)
    test_catalog.create_namespace(database_name)
    test_catalog.create_table(identifier, table_schema_nested)
    table = test_catalog.load_table(identifier)
    assert table.name() == identifier
    assert MetastoreCatalog._parse_metadata_version(table.metadata_location) == 0


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_create_table_with_invalid_database(test_catalog: Catalog, table_schema_nested: Schema, table_name: str) -> None:
    identifier = ("invalid", table_name)
    with pytest.raises(NoSuchNamespaceError):
        test_catalog.create_table(identifier, table_schema_nested)


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_create_duplicated_table(test_catalog: Catalog, table_schema_nested: Schema, database_name: str, table_name: str) -> None:
    test_catalog.create_namespace(database_name)
    test_catalog.create_table((database_name, table_name), table_schema_nested)
    with pytest.raises(TableAlreadyExistsError):
        test_catalog.create_table((database_name, table_name), table_schema_nested)


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_create_table_if_not_exists_duplicated_table(
    test_catalog: Catalog, table_schema_nested: Schema, database_name: str, table_name: str
) -> None:
    test_catalog.create_namespace(database_name)
    table1 = test_catalog.create_table((database_name, table_name), table_schema_nested)
    table2 = test_catalog.create_table_if_not_exists((database_name, table_name), table_schema_nested)
    assert table1.name() == table2.name()


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_load_table(test_catalog: Catalog, table_schema_nested: Schema, database_name: str, table_name: str) -> None:
    identifier = (database_name, table_name)
    test_catalog.create_namespace(database_name)
    table = test_catalog.create_table(identifier, table_schema_nested)
    loaded_table = test_catalog.load_table(identifier)
    assert table.name() == loaded_table.name()
    assert table.metadata_location == loaded_table.metadata_location
    assert table.metadata == loaded_table.metadata


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_list_tables(test_catalog: Catalog, table_schema_nested: Schema, database_name: str, table_list: list[str]) -> None:
    test_catalog.create_namespace(database_name)
    for table_name in table_list:
        test_catalog.create_table((database_name, table_name), table_schema_nested)
    identifier_list = test_catalog.list_tables(database_name)
    assert len(identifier_list) == len(table_list)
    for table_name in table_list:
        assert (database_name, table_name) in identifier_list


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_rename_table(test_catalog: Catalog, table_schema_nested: Schema, table_name: str, database_name: str) -> None:
    new_database_name = f"{database_name}_new"
    test_catalog.create_namespace(database_name)
    test_catalog.create_namespace(new_database_name)

    identifier = (database_name, table_name)
    table = test_catalog.create_table(identifier, table_schema_nested)
    assert table.name() == identifier

    new_table_name = f"rename-{table_name}"
    new_identifier = (new_database_name, new_table_name)
    test_catalog.rename_table(identifier, new_identifier)
    new_table = test_catalog.load_table(new_identifier)

    assert new_table.name() == new_identifier
    assert new_table.metadata_location == table.metadata_location

    with pytest.raises(NoSuchTableError):
        test_catalog.load_table(identifier)


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_rename_table_already_exists(
    test_catalog: Catalog, table_schema_nested: Schema, table_name: str, database_name: str
) -> None:
    new_database_name = f"{database_name}_new"
    test_catalog.create_namespace(database_name)
    test_catalog.create_namespace(new_database_name)

    identifier = (database_name, table_name)
    table = test_catalog.create_table(identifier, table_schema_nested)
    assert table.name() == identifier

    new_table_name = f"rename-{table_name}"
    new_identifier = (new_database_name, new_table_name)
    new_table = test_catalog.create_table(new_identifier, table_schema_nested)
    assert new_table.name() == new_identifier

    with pytest.raises(TableAlreadyExistsError):
        test_catalog.rename_table(identifier, new_identifier)

    assert test_catalog.table_exists(identifier)
    assert test_catalog.table_exists(new_identifier)


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_drop_table(test_catalog: Catalog, table_schema_nested: Schema, table_name: str, database_name: str) -> None:
    identifier = (database_name, table_name)
    test_catalog.create_namespace(database_name)
    table = test_catalog.create_table(identifier, table_schema_nested)
    assert table.name() == identifier
    test_catalog.drop_table(identifier)
    with pytest.raises(NoSuchTableError):
        test_catalog.load_table(identifier)


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_purge_table(test_catalog: Catalog, table_schema_nested: Schema, table_name: str, database_name: str) -> None:
    if not does_support_purge_table(test_catalog):
        pytest.skip("Catalog does not support purge_table operation")

    identifier = (database_name, table_name)
    test_catalog.create_namespace(database_name)
    test_catalog.create_table(identifier, table_schema_nested)
    table = test_catalog.load_table(identifier)
    assert table.name() == identifier
    test_catalog.purge_table(identifier)
    with pytest.raises(NoSuchTableError):
        test_catalog.load_table(identifier)


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_table_exists(test_catalog: Catalog, table_schema_nested: Schema, database_name: str, table_name: str) -> None:
    test_catalog.create_namespace(database_name)
    test_catalog.create_table((database_name, table_name), table_schema_nested)
    assert test_catalog.table_exists((database_name, table_name)) is True


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_update_table_transaction(test_catalog: Catalog, test_schema: Schema, table_name: str, database_name: str) -> None:
    identifier = (database_name, table_name)

    test_catalog.create_namespace(database_name)
    table = test_catalog.create_table(identifier, test_schema)
    assert test_catalog.table_exists(identifier)

    expected_schema = Schema(
        NestedField(1, "VendorID", IntegerType(), False),
        NestedField(2, "tpep_pickup_datetime", TimestampType(), False),
        NestedField(3, "new_col", IntegerType(), False),
    )

    expected_spec = PartitionSpec(PartitionField(3, 1000, IdentityTransform(), "new_col"))

    with table.transaction() as transaction:
        with transaction.update_schema() as update_schema:
            update_schema.add_column("new_col", IntegerType())

        with transaction.update_spec() as update_spec:
            update_spec.add_field("new_col", IdentityTransform())

    table = test_catalog.load_table(identifier)
    assert table.schema().as_struct() == expected_schema.as_struct()
    assert table.spec().fields == expected_spec.fields


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_update_schema_conflict(test_catalog: Catalog, test_schema: Schema, table_name: str, database_name: str) -> None:
    if not does_support_atomic_concurrent_updates(test_catalog):
        pytest.skip("Catalog does not support atomic concurrent updates")

    identifier = (database_name, table_name)

    test_catalog.create_namespace(database_name)
    table = test_catalog.create_table(identifier, test_schema)
    assert test_catalog.table_exists(identifier)

    original_update = table.update_schema().add_column("new_col", LongType())

    # Update schema concurrently so that the original update fails
    concurrent_update = test_catalog.load_table(identifier).update_schema().delete_column("VendorID")
    concurrent_update.commit()

    expected_schema = Schema(NestedField(2, "tpep_pickup_datetime", TimestampType(), False))

    with pytest.raises(CommitFailedException):
        original_update.commit()

    table = test_catalog.load_table(identifier)
    assert table.schema().as_struct() == expected_schema.as_struct()


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_create_table_transaction_simple(test_catalog: Catalog, test_schema: Schema, table_name: str, database_name: str) -> None:
    identifier = (database_name, table_name)

    test_catalog.create_namespace(database_name)
    table_transaction = test_catalog.create_table_transaction(identifier, test_schema)
    assert not test_catalog.table_exists(identifier)

    table_transaction.update_schema().add_column("new_col", IntegerType()).commit()
    assert not test_catalog.table_exists(identifier)

    table_transaction.commit_transaction()
    assert test_catalog.table_exists(identifier)

    table = test_catalog.load_table(identifier)
    assert table.schema().find_type("new_col").is_primitive


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_create_table_transaction_multiple_schemas(
    test_catalog: Catalog, test_schema: Schema, test_partition_spec: PartitionSpec, table_name: str, database_name: str
) -> None:
    identifier = (database_name, table_name)

    test_catalog.create_namespace(database_name)
    table_transaction = test_catalog.create_table_transaction(
        identifier=identifier,
        schema=test_schema,
        partition_spec=test_partition_spec,
        sort_order=SortOrder(SortField(source_id=1)),
    )
    assert not test_catalog.table_exists(identifier)

    table_transaction.update_schema().add_column("new_col", IntegerType()).commit()
    assert not test_catalog.table_exists(identifier)

    table_transaction.update_schema().add_column("new_col_1", UUIDType()).commit()
    assert not test_catalog.table_exists(identifier)

    table_transaction.update_spec().add_field("new_col", IdentityTransform()).commit()
    assert not test_catalog.table_exists(identifier)

    # TODO: test replace sort order when available

    expected_schema = Schema(
        NestedField(1, "VendorID", IntegerType(), False),
        NestedField(2, "tpep_pickup_datetime", TimestampType(), False),
        NestedField(3, "new_col", IntegerType(), False),
        NestedField(4, "new_col_1", UUIDType(), False),
    )

    expected_spec = PartitionSpec(
        PartitionField(1, 1000, IdentityTransform(), "VendorID"),
        PartitionField(2, 1001, DayTransform(), "tpep_pickup_day"),
        PartitionField(3, 1002, IdentityTransform(), "new_col"),
    )

    table_transaction.commit_transaction()
    assert test_catalog.table_exists(identifier)

    table = test_catalog.load_table(identifier)
    assert table.schema().as_struct() == expected_schema.as_struct()
    assert table.schema().schema_id == INITIAL_SCHEMA_ID + 2
    assert table.spec().fields == expected_spec.fields
    assert table.spec().spec_id == INITIAL_SPEC_ID + 1
    assert table.sort_order().order_id == INITIAL_SORT_ORDER_ID


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_concurrent_create_transaction(test_catalog: Catalog, test_schema: Schema, table_name: str, database_name: str) -> None:
    identifier = (database_name, table_name)

    test_catalog.create_namespace(database_name)
    table = test_catalog.create_table_transaction(identifier=identifier, schema=test_schema)
    assert not test_catalog.table_exists(identifier)

    test_catalog.create_table(identifier, test_schema)
    with pytest.raises(CommitFailedException):
        table.commit_transaction()


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_create_namespace(test_catalog: Catalog, database_name: str) -> None:
    assert not test_catalog.namespace_exists(database_name)

    test_catalog.create_namespace(database_name)
    assert test_catalog.namespace_exists(database_name)
    assert (database_name,) in test_catalog.list_namespaces()


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_create_duplicate_namespace(test_catalog: Catalog, database_name: str) -> None:
    test_catalog.create_namespace(database_name)
    with pytest.raises(NamespaceAlreadyExistsError):
        test_catalog.create_namespace(database_name)


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_create_namespace_if_not_exists(test_catalog: Catalog, database_name: str) -> None:
    test_catalog.create_namespace(database_name)
    test_catalog.create_namespace_if_not_exists(database_name)
    assert (database_name,) in test_catalog.list_namespaces()


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_create_namespace_with_comment(test_catalog: Catalog, database_name: str) -> None:
    test_properties = {
        "comment": "this is a test description",
    }
    test_catalog.create_namespace(namespace=database_name, properties=test_properties)
    loaded_database_list = test_catalog.list_namespaces()
    assert (database_name,) in loaded_database_list
    properties = test_catalog.load_namespace_properties(database_name)
    assert properties["comment"] == "this is a test description"


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_list_namespaces(test_catalog: Catalog, database_list: list[str]) -> None:
    for database_name in database_list:
        test_catalog.create_namespace(database_name)
    db_list = test_catalog.list_namespaces()
    for database_name in database_list:
        assert (database_name,) in db_list
    assert len(test_catalog.list_namespaces(next(iter(database_list)))) == 0


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_drop_namespace(test_catalog: Catalog, table_schema_nested: Schema, table_name: str, database_name: str) -> None:
    test_catalog.create_namespace(database_name)
    assert (database_name,) in test_catalog.list_namespaces()
    test_catalog.create_table((database_name, table_name), table_schema_nested)
    with pytest.raises(NamespaceNotEmptyError):
        test_catalog.drop_namespace(database_name)
    test_catalog.drop_table((database_name, table_name))
    test_catalog.drop_namespace(database_name)
    assert (database_name,) not in test_catalog.list_namespaces()


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_load_namespace_properties(test_catalog: Catalog, database_name: str) -> None:
    test_properties = {
        "comment": "this is a test description",
        "test_property1": "1",
        "test_property2": "2",
        "test_property3": "3",
    }
    test_catalog.create_namespace(database_name, test_properties)
    listed_properties = test_catalog.load_namespace_properties(database_name)
    for k, v in test_properties.items():
        assert v == listed_properties[k]


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_update_namespace_properties(test_catalog: Catalog, database_name: str) -> None:
    test_properties = {
        "comment": "this is a test description",
        "test_property1": "1",
        "test_property2": "2",
        "test_property3": "3",
    }
    removals = {"test_property1", "test_property2", "test_property3", "should_not_removed"}
    updates = {"test_property4": "4", "test_property5": "5", "comment": "updated test description"}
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


@pytest.mark.integration
@pytest.mark.parametrize(
    "field, value",
    [("description", ""), ("description", None), ("locationUri", None)],
)
def test_hive_keeps_blank_namespace_comment_and_location(
    hive_catalog: HiveCatalog, database_name: str, field: str, value: str | None
) -> None:
    location = f"s3a://warehouse/hive/{database_name}.db"
    hive_catalog.create_namespace(database_name, {"comment": "this is a test description", "location": location})

    with hive_catalog._client as open_client:
        database = open_client.get_database(database_name)
        setattr(database, field, value)
        open_client.alter_database(database_name, database)
        database = open_client.get_database(database_name)

    assert (database.description, database.locationUri) == ("this is a test description", location), (
        f"Hive no longer keeps the namespace {field} when set to {value!r}: "
        "revisit the check in HiveCatalog.update_namespace_properties"
    )


@pytest.mark.integration
def test_hive_rejects_empty_namespace_location(hive_catalog: HiveCatalog, database_name: str) -> None:
    hive_catalog.create_namespace(database_name, {"location": f"s3a://warehouse/hive/{database_name}.db"})

    with hive_catalog._client as open_client:
        database = open_client.get_database(database_name)
        database.locationUri = ""
        # If Hive starts accepting an empty location, revisit the check in HiveCatalog.update_namespace_properties.
        with pytest.raises(TApplicationException):
            open_client.alter_database(database_name, database)


@pytest.mark.integration
@pytest.mark.parametrize(
    "removals, updates, key",
    [
        ({"comment"}, {}, "comment"),
        ({"location"}, {}, "location"),
        (set(), {"comment": ""}, "comment"),
        (set(), {"location": ""}, "location"),
    ],
)
def test_hive_update_namespace_properties_rejects_clearing_comment_or_location(
    hive_catalog: HiveCatalog, database_name: str, removals: set[str], updates: dict[str, str], key: str
) -> None:
    hive_catalog.create_namespace(
        database_name, {"comment": "this is a test description", "location": f"s3a://warehouse/hive/{database_name}.db"}
    )
    properties = hive_catalog.load_namespace_properties(database_name)

    with pytest.raises(ValueError, match=f"^Hive cannot remove namespace properties: {key}$"):
        hive_catalog.update_namespace_properties(database_name, removals=removals, updates=updates)

    assert hive_catalog.load_namespace_properties(database_name) == properties


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_update_table_spec(test_catalog: Catalog, test_schema: Schema, table_name: str, database_name: str) -> None:
    identifier = (database_name, table_name)
    test_catalog.create_namespace(database_name)
    table = test_catalog.create_table(identifier, test_schema)

    with table.update_spec() as update:
        update.add_field(source_column_name="VendorID", transform=BucketTransform(16), partition_field_name="shard")

    loaded = test_catalog.load_table(identifier)
    expected_spec = PartitionSpec(
        PartitionField(source_id=1, field_id=1000, transform=BucketTransform(16), name="shard"), spec_id=1
    )
    # The spec ID may not match, so check equality of the fields
    assert loaded.spec() == expected_spec


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_update_table_spec_conflict(test_catalog: Catalog, test_schema: Schema, table_name: str, database_name: str) -> None:
    identifier = (database_name, table_name)
    test_catalog.create_namespace(database_name)
    spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=BucketTransform(16), name="id_bucket"))
    table = test_catalog.create_table(identifier, test_schema, partition_spec=spec)

    update = table.update_spec()
    update.add_field(source_column_name="tpep_pickup_datetime", transform=BucketTransform(16), partition_field_name="shard")

    # update with conflict
    conflict_table = test_catalog.load_table(identifier)
    with conflict_table.update_spec() as conflict_update:
        conflict_update.remove_field("id_bucket")

    with pytest.raises(
        CommitFailedException, match=r"Requirement failed: default spec id has changed|default partition spec changed"
    ):
        update.commit()

    loaded = test_catalog.load_table(identifier)
    assert loaded.spec() == PartitionSpec(spec_id=1)


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_update_table_spec_then_revert(test_catalog: Catalog, test_schema: Schema, table_name: str, database_name: str) -> None:
    identifier = (database_name, table_name)
    test_catalog.create_namespace(database_name)

    initial_spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=BucketTransform(16), name="id_bucket"))

    table = test_catalog.create_table(identifier, test_schema, partition_spec=initial_spec, properties={"format-version": "2"})
    assert table.format_version == 2

    with table.update_spec() as update:
        update.add_identity(source_column_name="tpep_pickup_datetime")

    with table.update_spec() as update:
        update.remove_field("tpep_pickup_datetime")

    assert table.spec() == initial_spec


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_remove_properties_already_removed_by_concurrent_commit(
    test_catalog: Catalog, test_schema: Schema, table_name: str, database_name: str
) -> None:
    identifier = (database_name, table_name)
    test_catalog.create_namespace(database_name)
    table = test_catalog.create_table(identifier, test_schema, properties={"a": "1", "b": "2"})

    transaction = table.transaction().remove_properties("a", "b")
    test_catalog.load_table(identifier).transaction().remove_properties("a", "b").commit_transaction()
    metadata_location = test_catalog.load_table(identifier).metadata_location
    transaction.commit_transaction()

    loaded = test_catalog.load_table(identifier)
    assert "a" not in loaded.properties and "b" not in loaded.properties
    if not isinstance(test_catalog, RestCatalog):
        # Every key was already removed, so the staged metadata equals the current metadata and the
        # catalog must skip the commit. A REST server decides this itself and may still write a version.
        assert loaded.metadata_location == metadata_location


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_register_table(test_catalog: Catalog, table_schema_nested: Schema, table_name: str, database_name: str) -> None:
    identifier = (database_name, table_name)

    test_catalog.create_namespace_if_not_exists(database_name)

    table = test_catalog.create_table(
        identifier=identifier,
        schema=table_schema_nested,
    )

    assert test_catalog.table_exists(identifier)
    test_catalog.drop_table(identifier)
    assert not test_catalog.table_exists(identifier)
    test_catalog.register_table((database_name, "register_table"), metadata_location=table.metadata_location)
    assert test_catalog.table_exists((database_name, "register_table"))


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_register_table_existing(test_catalog: Catalog, table_schema_nested: Schema, table_name: str, database_name: str) -> None:
    identifier = (database_name, table_name)

    test_catalog.create_namespace_if_not_exists(database_name)

    table = test_catalog.create_table(
        identifier=identifier,
        schema=table_schema_nested,
    )

    assert test_catalog.table_exists(identifier)
    # Assert that registering the table again raises TableAlreadyExistsError
    with pytest.raises(TableAlreadyExistsError):
        test_catalog.register_table(identifier, metadata_location=table.metadata_location)


@pytest.mark.integration
def test_rest_basic_create_view(rest_catalog: RestCatalog, database_name: str, view_name: str) -> None:
    """Ported from Java's ViewCatalogTests#basicCreateView."""
    identifier = (database_name, view_name)

    rest_catalog.create_namespace_if_not_exists(database_name)
    assert not rest_catalog.view_exists(identifier)

    view = rest_catalog.create_view(
        identifier,
        schema=Schema(
            NestedField(field_id=3, name="id", field_type=IntegerType(), required=True, doc="unique ID"),
            NestedField(field_id=4, name="data", field_type=StringType(), required=True),
            schema_id=5,
        ),
        view_version=ViewVersion(
            version_id=1,
            schema_id=0,
            representations=[ViewRepresentation(SQLViewRepresentation(type="sql", sql="select * from ns.tbl", dialect="spark"))],
            default_namespace=(database_name,),
        ),
    )

    assert rest_catalog.view_exists(identifier)
    assert view.name() == identifier
    assert len(view.history()) == 1
    assert view.history()[0].version_id == 1
    assert view.schema().schema_id == 0

    assert (
        view.schema().as_struct()
        == Schema(
            NestedField(field_id=1, name="id", field_type=IntegerType(), required=True, doc="unique ID"),
            NestedField(field_id=2, name="data", field_type=StringType(), required=True),
        ).as_struct()
    )
    assert list(view.schemas().keys()) == [0]
    assert view.versions == [view.current_version()]

    current_version = view.current_version()
    assert current_version == ViewVersion(
        version_id=1,
        schema_id=0,
        timestamp_ms=current_version.timestamp_ms,
        summary=current_version.summary,
        representations=[ViewRepresentation(SQLViewRepresentation(type="sql", sql="select * from ns.tbl", dialect="spark"))],
        default_namespace=(database_name,),
    )


@pytest.mark.integration
def test_rest_list_views(
    rest_catalog: RestCatalog, example_view_metadata_v1: dict[str, Any], database_name: str, view_name: str
) -> None:
    identifier = (database_name, view_name)

    rest_catalog.create_namespace_if_not_exists(database_name)
    view = View(identifier, ViewMetadata.model_validate(example_view_metadata_v1))

    assert identifier not in rest_catalog.list_views(database_name)

    rest_catalog.create_view(identifier, view.schema(), view.current_version())

    assert identifier in rest_catalog.list_views(database_name)


@pytest.mark.integration
def test_rest_create_view(
    rest_catalog: RestCatalog, example_view_metadata_v1: dict[str, Any], database_name: str, view_name: str
) -> None:
    identifier = (database_name, view_name)

    rest_catalog.create_namespace_if_not_exists(database_name)
    view = View(identifier, ViewMetadata.model_validate(example_view_metadata_v1))

    assert not rest_catalog.view_exists(identifier)

    rest_catalog.create_view(identifier, view.schema(), view.current_version())

    assert rest_catalog.view_exists(identifier)
    assert rest_catalog.load_view(identifier).schema() == view.schema()


@pytest.mark.integration
def test_rest_replace_view(
    rest_catalog: RestCatalog,
    example_view_metadata_v1: dict[str, Any],
    example_view_metadata_v1_multiple_versions: dict[str, Any],
    database_name: str,
    view_name: str,
) -> None:
    identifier = (database_name, view_name)

    rest_catalog.create_namespace_if_not_exists(database_name)
    new_view = View(identifier, ViewMetadata.model_validate(example_view_metadata_v1))

    assert not rest_catalog.view_exists(identifier)

    rest_catalog.create_view(identifier, new_view.schema(), new_view.current_version())
    assert rest_catalog.view_exists(identifier)
    assert rest_catalog.load_view(identifier).schema() == new_view.schema()

    replaced_view = View(identifier, ViewMetadata.model_validate(example_view_metadata_v1_multiple_versions))
    rest_catalog.replace_view(identifier, replaced_view.schema(), replaced_view.current_version())
    assert rest_catalog.view_exists(identifier)
    assert rest_catalog.load_view(identifier).schema() == replaced_view.schema()


@pytest.mark.integration
def test_rest_replace_view_reuse_version_id(
    rest_catalog: RestCatalog, example_view_metadata_v1: dict[str, Any], database_name: str, view_name: str
) -> None:
    identifier = (database_name, view_name)

    rest_catalog.create_namespace_if_not_exists(database_name)
    view = View(identifier, ViewMetadata.model_validate(example_view_metadata_v1))
    rest_catalog.create_view(identifier, view.schema(), view.current_version())

    representation = SQLViewRepresentation(type="sql", sql="SELECT 42", dialect="spark")
    new_version = view.current_version().model_copy(update={"representations": [ViewRepresentation(root=representation)]})
    assert new_version.version_id == 1
    rest_catalog.replace_view(identifier, view.schema(), new_version)

    current_version = rest_catalog.load_view(identifier).current_version()
    assert current_version.version_id == 2
    assert current_version.representations[0].root.sql == "SELECT 42"


@pytest.mark.integration
def test_rest_replace_nonexistent_view(
    rest_catalog: RestCatalog, example_view_metadata_v1: dict[str, Any], database_name: str, view_name: str
) -> None:
    identifier = (database_name, view_name)

    rest_catalog.create_namespace_if_not_exists(database_name)
    view = View(identifier, ViewMetadata.model_validate(example_view_metadata_v1))

    assert not rest_catalog.view_exists(identifier)

    with pytest.raises(NoSuchViewError):
        rest_catalog.replace_view(identifier, view.schema(), view.current_version())


@pytest.mark.integration
def test_rest_replace_view_with_table(
    rest_catalog: RestCatalog, test_schema: Schema, example_view_metadata_v1: dict[str, Any], database_name: str, view_name: str
) -> None:
    identifier = (database_name, view_name)

    rest_catalog.create_namespace_if_not_exists(database_name)
    rest_catalog.create_table(identifier, test_schema)

    view = View(identifier, ViewMetadata.model_validate(example_view_metadata_v1))

    with pytest.raises(TableAlreadyExistsError):
        rest_catalog.replace_view(identifier, view.schema(), view.current_version())


@pytest.mark.integration
def test_rest_drop_view(
    rest_catalog: RestCatalog, example_view_metadata_v1: dict[str, Any], database_name: str, view_name: str
) -> None:
    identifier = (database_name, view_name)

    rest_catalog.create_namespace_if_not_exists(database_name)
    view = View(identifier, ViewMetadata.model_validate(example_view_metadata_v1))

    rest_catalog.create_view(identifier, view.schema(), view.current_version())
    assert rest_catalog.view_exists(identifier)

    rest_catalog.drop_view(identifier)
    assert not rest_catalog.view_exists(identifier)


@pytest.mark.integration
def test_rest_identifiers_with_special_characters(
    rest_catalog: RestCatalog, table_schema_simple: Schema, example_view_metadata_v1: dict[str, Any]
) -> None:
    """Names that need URL encoding must round-trip unchanged through path, query, and body parameters."""
    # "%" is omitted because the REST fixture's Jetty rejects "%25" in URL paths ("400 Ambiguous URI path encoding")
    for name in ["with space", "a+b&c=d", "\u65e5\u672c"]:
        parent = (f"{name}_{uuid.uuid4().hex}",)
        namespace = (*parent, name)
        table_identifier = (*namespace, f"table {name}")
        view_identifier = (*namespace, f"view {name}")
        registered_view_identifier = (*namespace, f"registered view {name}")
        renamed_view_identifier = (*namespace, f"renamed view {name}")

        rest_catalog.create_namespace(parent)
        rest_catalog.create_namespace(namespace, properties={"key": name})
        assert parent in rest_catalog.list_namespaces()
        assert rest_catalog.list_namespaces(parent) == [namespace]
        assert rest_catalog.namespace_exists(namespace)
        assert rest_catalog.load_namespace_properties(namespace)["key"] == name

        rest_catalog.create_table(table_identifier, table_schema_simple)
        assert rest_catalog.table_exists(table_identifier)
        assert rest_catalog.list_tables(namespace) == [table_identifier]
        table = rest_catalog.load_table(table_identifier)
        assert table.name() == table_identifier
        with table.transaction() as tx:
            tx.set_properties(key=name)
        assert rest_catalog.load_table(table_identifier).properties["key"] == name

        view = View(view_identifier, ViewMetadata.model_validate(example_view_metadata_v1))
        created_view = rest_catalog.create_view(view_identifier, view.schema(), view.current_version())
        assert rest_catalog.view_exists(view_identifier)
        assert rest_catalog.list_views(namespace) == [view_identifier]

        assert created_view.metadata_location is not None
        rest_catalog.register_view(registered_view_identifier, created_view.metadata_location)
        assert rest_catalog.view_exists(registered_view_identifier)
        assert sorted(rest_catalog.list_views(namespace)) == sorted([view_identifier, registered_view_identifier])

        rest_catalog.rename_view(registered_view_identifier, renamed_view_identifier)
        assert sorted(rest_catalog.list_views(namespace)) == sorted([view_identifier, renamed_view_identifier])

        rest_catalog.drop_view(renamed_view_identifier)
        rest_catalog.drop_view(view_identifier)
        rest_catalog.drop_table(table_identifier)
        rest_catalog.drop_namespace(namespace)
        rest_catalog.drop_namespace(parent)
        assert not rest_catalog.namespace_exists(parent)


@pytest.mark.integration
def test_rest_rename_view(
    rest_catalog: RestCatalog, example_view_metadata_v1: dict[str, Any], database_name: str, view_name: str
) -> None:
    from_identifier = (database_name, view_name)
    to_identifier = (database_name, f"{view_name}_renamed")

    rest_catalog.create_namespace_if_not_exists(database_name)
    view = View(from_identifier, ViewMetadata.model_validate(example_view_metadata_v1))

    rest_catalog.create_view(from_identifier, view.schema(), view.current_version())
    assert rest_catalog.view_exists(from_identifier)

    rest_catalog.rename_view(from_identifier, to_identifier)

    assert not rest_catalog.view_exists(from_identifier)
    assert rest_catalog.view_exists(to_identifier)


@pytest.mark.integration
def test_rest_rename_view_across_namespaces(
    rest_catalog: RestCatalog, example_view_metadata_v1: dict[str, Any], database_name: str, view_name: str
) -> None:
    to_database_name = f"{database_name}_renamed"
    from_identifier = (database_name, view_name)
    to_identifier = (to_database_name, view_name)

    rest_catalog.create_namespace_if_not_exists(database_name)
    rest_catalog.create_namespace_if_not_exists(to_database_name)
    view = View(from_identifier, ViewMetadata.model_validate(example_view_metadata_v1))

    rest_catalog.create_view(from_identifier, view.schema(), view.current_version())
    assert rest_catalog.view_exists(from_identifier)

    rest_catalog.rename_view(from_identifier, to_identifier)

    assert not rest_catalog.view_exists(from_identifier)
    assert rest_catalog.view_exists(to_identifier)


@pytest.mark.integration
def test_rest_custom_namespace_separator(rest_catalog: RestCatalog, table_schema_simple: Schema) -> None:
    """
    Tests that the REST catalog correctly picks up the namespace-separator from the config endpoint.
    The REST Catalog is configured with a '.' namespace separator.
    """
    assert rest_catalog._namespace_separator == "."

    unique_id = uuid.uuid4().hex
    parent_namespace = (f"test_parent_{unique_id}",)
    child_namespace_part = "child"
    full_namespace_tuple = (*parent_namespace, child_namespace_part)

    table_name = "my_table"
    full_table_identifier_tuple = (*full_namespace_tuple, table_name)

    rest_catalog.create_namespace(namespace=parent_namespace)
    rest_catalog.create_namespace(namespace=full_namespace_tuple)

    namespaces = rest_catalog.list_namespaces(parent_namespace)
    assert full_namespace_tuple in namespaces

    # Test with a table
    table = rest_catalog.create_table(identifier=full_table_identifier_tuple, schema=table_schema_simple)
    assert table.name() == full_table_identifier_tuple

    tables = rest_catalog.list_tables(full_namespace_tuple)
    assert full_table_identifier_tuple in tables

    loaded_table = rest_catalog.load_table(identifier=full_table_identifier_tuple)
    assert loaded_table.name() == full_table_identifier_tuple


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_incompatible_partitioned_schema_evolution(
    test_catalog: Catalog, test_schema: Schema, test_partition_spec: PartitionSpec, database_name: str, table_name: str
) -> None:
    if not does_support_schema_evolution(test_catalog):
        pytest.skip(f"{type(test_catalog).__name__} does not support schema evolution")

    identifier = (database_name, table_name)
    test_catalog.create_namespace(database_name)
    table = test_catalog.create_table(identifier, test_schema, partition_spec=test_partition_spec)
    assert test_catalog.table_exists(identifier)

    with pytest.raises(ValidationError):
        with table.update_schema() as update:
            update.delete_column("VendorID")

    # Assert column was not dropped
    assert "VendorID" in table.schema().column_names

    with table.transaction() as transaction:
        with transaction.update_spec() as spec_update:
            spec_update.remove_field("VendorID")

        with transaction.update_schema() as schema_update:
            schema_update.delete_column("VendorID")

    assert table.spec() == PartitionSpec(PartitionField(2, 1001, DayTransform(), "tpep_pickup_day"), spec_id=1)
    assert table.schema() == Schema(NestedField(2, "tpep_pickup_datetime", TimestampType(), False))


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_namespace_with_slash(test_catalog: Catalog) -> None:
    if not does_support_slash_in_identifier(test_catalog):
        pytest.skip(f"{type(test_catalog).__name__} does not support slash in namespace")

    namespace = ("new/db",)

    if namespace in test_catalog.list_namespaces():
        test_catalog.drop_namespace(namespace)

    assert namespace not in test_catalog.list_namespaces()

    test_catalog.create_namespace(namespace)
    assert namespace in test_catalog.list_namespaces()

    properties = test_catalog.load_namespace_properties(namespace)
    assert properties is not None

    test_catalog.drop_namespace(namespace)
    assert namespace not in test_catalog.list_namespaces()


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_incompatible_sorted_schema_evolution(
    test_catalog: Catalog, test_schema: Schema, test_sort_order: SortOrder, database_name: str, table_name: str
) -> None:
    if not does_support_schema_evolution(test_catalog):
        pytest.skip(f"{type(test_catalog).__name__} does not support schema evolution")

    identifier = (database_name, table_name)
    test_catalog.create_namespace(database_name)
    table = test_catalog.create_table(identifier, test_schema, sort_order=test_sort_order)
    assert test_catalog.table_exists(identifier)

    with pytest.raises(ValidationError):
        with table.update_schema() as update:
            update.delete_column("VendorID")

    assert table.schema() == Schema(
        NestedField(1, "VendorID", IntegerType(), False), NestedField(2, "tpep_pickup_datetime", TimestampType(), False)
    )


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_namespace_with_dot(test_catalog: Catalog) -> None:
    if not does_support_dot_in_identifier(test_catalog):
        pytest.skip(f"{type(test_catalog).__name__} does not support dot in namespace")

    namespace = ("new.db",)

    if test_catalog.namespace_exists(namespace):
        test_catalog.drop_namespace(namespace)

    assert not test_catalog.namespace_exists(namespace)

    test_catalog.create_namespace(namespace)
    assert test_catalog.namespace_exists(namespace)

    # Hierarchical catalogs might treat this as multiple levels.
    if does_support_nested_namespaces(test_catalog):
        namespaces = test_catalog.list_namespaces()
        assert ("new",) in namespaces or ("new.db",) in namespaces
    else:
        assert namespace in test_catalog.list_namespaces()

    properties = test_catalog.load_namespace_properties(namespace)
    assert properties is not None

    test_catalog.drop_namespace(namespace)
    assert not test_catalog.namespace_exists(namespace)


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_table_name_with_slash(test_catalog: Catalog, table_schema_simple: Schema) -> None:
    if not does_support_slash_in_identifier(test_catalog):
        pytest.skip(f"{type(test_catalog).__name__} does not support slash in table name")

    namespace = ("ns_slash",)
    table_ident = ("ns_slash", "tab/le")

    if not test_catalog.namespace_exists(namespace):
        test_catalog.create_namespace(namespace)

    if test_catalog.table_exists(table_ident):
        test_catalog.drop_table(table_ident)

    assert not test_catalog.table_exists(table_ident)

    test_catalog.create_table(table_ident, table_schema_simple)
    assert test_catalog.table_exists(table_ident)

    table = test_catalog.load_table(table_ident)
    assert table.schema().as_struct() == table_schema_simple.as_struct()

    test_catalog.drop_table(table_ident)
    assert not test_catalog.table_exists(table_ident)


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_table_name_with_dot(test_catalog: Catalog, table_schema_simple: Schema) -> None:
    if not does_support_dot_in_identifier(test_catalog):
        pytest.skip(f"{type(test_catalog).__name__} does not support dot in table name")

    namespace = ("ns_dot",)
    table_ident = ("ns_dot", "ta.ble")

    if not test_catalog.namespace_exists(namespace):
        test_catalog.create_namespace(namespace)

    if test_catalog.table_exists(table_ident):
        test_catalog.drop_table(table_ident)

    assert not test_catalog.table_exists(table_ident)

    test_catalog.create_table(table_ident, table_schema_simple)
    assert test_catalog.table_exists(table_ident)

    assert table_ident in test_catalog.list_tables(namespace)

    table = test_catalog.load_table(table_ident)
    assert table.schema().as_struct() == table_schema_simple.as_struct()

    test_catalog.drop_table(table_ident)
    assert not test_catalog.table_exists(table_ident)


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_drop_missing_table(test_catalog: Catalog, database_name: str) -> None:
    test_catalog.create_namespace_if_not_exists(database_name)
    table_ident = (database_name, "missing_table")
    assert not test_catalog.table_exists(table_ident)
    with pytest.raises(NoSuchTableError):
        test_catalog.drop_table(table_ident)


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_drop_nonexistent_namespace(test_catalog: Catalog) -> None:
    namespace = ("non_existent_namespace",)
    with pytest.raises(NoSuchNamespaceError):
        test_catalog.drop_namespace(namespace)


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_rename_table_missing_source_table(test_catalog: Catalog, table_name: str, database_name: str) -> None:
    test_catalog.create_namespace_if_not_exists(database_name)
    identifier = (database_name, table_name)
    new_identifier = (database_name, f"rename-{table_name}")

    with pytest.raises(NoSuchTableError):
        test_catalog.rename_table(identifier, new_identifier)


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_rename_table_destination_namespace_missing(
    test_catalog: Catalog, table_schema_nested: Schema, table_name: str, database_name: str
) -> None:
    test_catalog.create_namespace_if_not_exists(database_name)
    identifier = (database_name, table_name)
    test_catalog.create_table(identifier, table_schema_nested)

    new_database_name = "non_existent_namespace"
    new_identifier = (new_database_name, table_name)

    with pytest.raises(NoSuchNamespaceError):
        test_catalog.rename_table(identifier, new_identifier)


@pytest.mark.integration
@pytest.mark.parametrize("test_catalog", CATALOGS)
def test_load_missing_table(test_catalog: Catalog, database_name: str, table_name: str) -> None:
    test_catalog.create_namespace_if_not_exists(database_name)
    identifier = (database_name, table_name)

    with pytest.raises(NoSuchTableError):
        test_catalog.load_table(identifier)
