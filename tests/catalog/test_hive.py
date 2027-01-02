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
import base64
import contextlib
import copy
import getpass
import os
import re
import struct
import sys
import threading
import uuid
from collections.abc import Generator
from copy import deepcopy
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, call, patch

import pytest
import thrift.transport.TSocket
from hive_metastore.ttypes import (
    AlreadyExistsException,
    EnvironmentContext,
    FieldSchema,
    GetTableRequest,
    GetTableResult,
    GetTablesRequest,
    GetTablesResult,
    InvalidOperationException,
    LockResponse,
    LockState,
    MetaException,
    NoSuchLockException,
    NoSuchObjectException,
    PrincipalType,
    SerDeInfo,
    SkewedInfo,
    StorageDescriptor,
    UnlockRequest,
)
from hive_metastore.ttypes import Database as HiveDatabase
from hive_metastore.ttypes import Table as HiveTable

from pyiceberg.catalog import PropertiesUpdateSummary
from pyiceberg.catalog.hive import (
    DO_NOT_UPDATE_STATS,
    DO_NOT_UPDATE_STATS_DEFAULT,
    HIVE_KERBEROS_AUTH,
    HIVE_KERBEROS_SERVICE_HOST,
    HIVE_KERBEROS_SERVICE_NAME,
    LOCK_CHECK_MAX_WAIT_TIME,
    LOCK_CHECK_MAX_WAIT_TIME_MS,
    LOCK_CHECK_MIN_WAIT_TIME,
    LOCK_CHECK_MIN_WAIT_TIME_MS,
    LOCK_CHECK_RETRIES,
    HiveCatalog,
    SchemaToHiveConverter,
    _construct_hive_storage_descriptor,
    _FailoverHiveClient,
    _HiveClient,
)
from pyiceberg.exceptions import (
    CommitFailedException,
    NamespaceAlreadyExistsError,
    NamespaceNotEmptyError,
    NoSuchIcebergTableError,
    NoSuchNamespaceError,
    NoSuchPropertyException,
    NoSuchTableError,
    TableAlreadyExistsError,
    WaitingForLockException,
)
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema, visit
from pyiceberg.table import CreateTableTransaction, Table, TableProperties
from pyiceberg.table.metadata import TableMetadataUtil, TableMetadataV1, TableMetadataV2
from pyiceberg.table.refs import SnapshotRef, SnapshotRefType
from pyiceberg.table.snapshots import (
    MetadataLogEntry,
    Operation,
    Snapshot,
    SnapshotLogEntry,
    Summary,
)
from pyiceberg.table.sorting import (
    NullOrder,
    SortDirection,
    SortField,
    SortOrder,
)
from pyiceberg.transforms import BucketTransform, IdentityTransform
from pyiceberg.typedef import UTF8
from pyiceberg.types import (
    BinaryType,
    BooleanType,
    DateType,
    DecimalType,
    DoubleType,
    FixedType,
    FloatType,
    GeographyType,
    GeometryType,
    IcebergType,
    IntegerType,
    ListType,
    LongType,
    MapType,
    NestedField,
    StringType,
    StructType,
    TimestampNanoType,
    TimestampType,
    TimestamptzNanoType,
    TimestamptzType,
    TimeType,
    UUIDType,
)

HIVE_CATALOG_NAME = "hive"
HIVE_METASTORE_FAKE_URL = "thrift://unknown:9083"


@pytest.fixture
def hive_table(metadata_location: str) -> HiveTable:
    return HiveTable(
        tableName="new_tabl2e",
        dbName="default",
        owner="fokkodriesprong",
        createTime=1659092339,
        lastAccessTime=1659092,
        retention=0,
        sd=StorageDescriptor(
            cols=[
                FieldSchema(name="foo", type="string", comment=None),
                FieldSchema(name="bar", type="int", comment=None),
                FieldSchema(name="baz", type="boolean", comment=None),
            ],
            location="file:/tmp/new_tabl2e",
            inputFormat="org.apache.hadoop.mapred.FileInputFormat",
            outputFormat="org.apache.hadoop.mapred.FileOutputFormat",
            compressed=False,
            numBuckets=0,
            serdeInfo=SerDeInfo(
                name=None,
                serializationLib="org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
                parameters={},
                description=None,
                serializerClass=None,
                deserializerClass=None,
                serdeType=None,
            ),
            bucketCols=[],
            sortCols=[],
            parameters={},
            skewedInfo=SkewedInfo(skewedColNames=[], skewedColValues=[], skewedColValueLocationMaps={}),
            storedAsSubDirectories=False,
        ),
        partitionKeys=[],
        parameters={
            "EXTERNAL": "TRUE",
            "transient_lastDdlTime": "1659092339",
            "table_type": "ICEBERG",
            "metadata_location": metadata_location,
        },
        viewOriginalText=None,
        viewExpandedText=None,
        tableType="EXTERNAL_TABLE",
        privileges=None,
        temporary=False,
        rewriteEnabled=False,
        creationMetadata=None,
        catName="hive",
        ownerType=1,
        writeId=-1,
        isStatsCompliant=None,
        colStats=None,
        accessType=None,
        requiredReadCapabilities=None,
        requiredWriteCapabilities=None,
        id=None,
        fileMetadata=None,
        dictionary=None,
        txnId=None,
    )


@pytest.fixture(scope="session")
def hive_database(tmp_path_factory: pytest.TempPathFactory) -> HiveDatabase:
    # Pre-create the directory, this has to be done because
    # of a local FS. Not needed with an actual object store.
    database_path = tmp_path_factory.mktemp("database")
    manifest_path = database_path / "database" / "table" / "metadata"
    manifest_path.mkdir(parents=True)
    return HiveDatabase(
        name="default",
        description=None,
        locationUri=str(database_path / "database"),
        parameters={"test": "property"},
        privileges=None,
        ownerName=None,
        ownerType=1,
        catalogName="hive",
        createTime=None,
        managedLocationUri=None,
        type=None,
        connector_name=None,
        remote_dbname=None,
    )


class SaslServer(threading.Thread):
    def __init__(self, socket: thrift.transport.TSocket.TServerSocket, response: bytes) -> None:
        super().__init__()
        self.daemon = True
        self._socket = socket
        self._response = response
        self._port = None
        self._port_bound = threading.Event()
        self._clients: list[thrift.transport.TSocket.TSocket] = []  # Track accepted client connections

    def run(self) -> None:
        self._socket.listen()

        try:
            address = self._socket.handle.getsockname()
            # AF_INET addresses are 2-tuples (host, port) and AF_INET6 are
            # 4-tuples (host, port, ...), i.e. port is always at index 1.
            _host, self._port, *_ = address
        finally:
            self._port_bound.set()

        # Accept connections and respond to each connection with the same message.
        # The responsibility for closing the connection is on the client
        while True:
            try:
                client = self._socket.accept()
                if client:
                    self._clients.append(client)  # Track the client
                    client.write(self._response)
                    client.flush()
            except Exception:
                break

    @property
    def port(self) -> int | None:
        self._port_bound.wait()
        return self._port

    def close(self) -> None:
        with contextlib.suppress(Exception):
            self._socket.close()
        self.join(timeout=5)
        for client in self._clients:
            with contextlib.suppress(Exception):
                client.close()


@pytest.fixture(scope="session")
def kerberized_hive_metastore_fake_url() -> Generator[str, None, None]:
    server = SaslServer(
        # Port 0 means pick any available port.
        socket=thrift.transport.TSocket.TServerSocket(port=0),
        # Always return a message with status 5 (COMPLETE).
        response=struct.pack(">BI", 5, 0),
    )
    server.start()
    yield f"thrift://localhost:{server.port}"
    server.close()


def test_no_uri_supplied() -> None:
    with pytest.raises(KeyError):
        HiveCatalog("production")


def test_check_number_of_namespaces(table_schema_simple: Schema) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    with pytest.raises(ValueError):
        catalog.create_table(("default", "namespace", "table"), schema=table_schema_simple)

    with pytest.raises(ValueError):
        catalog.create_table("default.namespace.table", schema=table_schema_simple)

    with pytest.raises(ValueError):
        catalog.create_table(("table",), schema=table_schema_simple)

    with pytest.raises(ValueError):
        catalog.create_table("table", schema=table_schema_simple)


@patch("time.time", MagicMock(return_value=12345))
def test_create_table_uses_java_owner_property(
    table_schema_with_all_types: Schema, hive_database: HiveDatabase, hive_table: HiveTable
) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)
    catalog._client = MagicMock()
    catalog._client.__enter__().create_table.return_value = None
    catalog._client.__enter__().get_table.side_effect = [NoSuchObjectException(), hive_table]
    catalog._client.__enter__().get_table_req.side_effect = [NoSuchObjectException(), GetTableResult(table=hive_table)]
    catalog._client.__enter__().get_database.return_value = hive_database

    catalog.create_table(
        ("default", "table"), schema=table_schema_with_all_types, properties={"hive.metastore.table.owner": "javaberg"}
    )

    called_hive_table: HiveTable = catalog._client.__enter__().create_table.call_args[0][0]
    assert called_hive_table.owner == "javaberg"
    assert "hive.metastore.table.owner" not in called_hive_table.parameters


@patch("time.time", MagicMock(return_value=12345))
def test_create_table_prefers_native_owner_property(
    table_schema_with_all_types: Schema, hive_database: HiveDatabase, hive_table: HiveTable
) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)
    catalog._client = MagicMock()
    catalog._client.__enter__().create_table.return_value = None
    catalog._client.__enter__().get_table.side_effect = [NoSuchObjectException(), hive_table]
    catalog._client.__enter__().get_table_req.side_effect = [NoSuchObjectException(), GetTableResult(table=hive_table)]
    catalog._client.__enter__().get_database.return_value = hive_database

    catalog.create_table(
        ("default", "table"),
        schema=table_schema_with_all_types,
        properties={"owner": "native", "hive.metastore.table.owner": "javaberg"},
    )

    called_hive_table: HiveTable = catalog._client.__enter__().create_table.call_args[0][0]
    assert called_hive_table.owner == "native"
    assert "hive.metastore.table.owner" not in called_hive_table.parameters


@pytest.mark.parametrize("hive2_compatible", [True, False])
@patch("time.time", MagicMock(return_value=12345))
def test_create_table(
    table_schema_with_all_types: Schema, hive_database: HiveDatabase, hive_table: HiveTable, hive2_compatible: bool
) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)
    if hive2_compatible:
        catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL, **{"hive.hive2-compatible": "true"})

    catalog._client = MagicMock()
    catalog._client.__enter__().create_table.return_value = None
    catalog._client.__enter__().get_table.side_effect = [NoSuchObjectException(), hive_table]
    catalog._client.__enter__().get_table_req.side_effect = [NoSuchObjectException(), GetTableResult(table=hive_table)]
    catalog._client.__enter__().get_database.return_value = hive_database
    catalog.create_table(("default", "table"), schema=table_schema_with_all_types, properties={"owner": "javaberg"})

    called_hive_table: HiveTable = catalog._client.__enter__().create_table.call_args[0][0]
    # This one is generated within the function itself, so we need to extract
    # it to construct the assert_called_with
    metadata_location: str = called_hive_table.parameters["metadata_location"]
    assert metadata_location.endswith(".metadata.json")
    assert "/database/table/metadata/" in metadata_location.replace("\\", "/")
    catalog._client.__enter__().create_table.assert_called_with(
        HiveTable(
            tableName="table",
            dbName="default",
            owner="javaberg",
            createTime=12345,
            lastAccessTime=12345,
            retention=None,
            sd=StorageDescriptor(
                cols=[
                    FieldSchema(name="boolean", type="boolean", comment=None),
                    FieldSchema(name="integer", type="int", comment=None),
                    FieldSchema(name="long", type="bigint", comment=None),
                    FieldSchema(name="float", type="float", comment=None),
                    FieldSchema(name="double", type="double", comment=None),
                    FieldSchema(name="decimal", type="decimal(32,3)", comment=None),
                    FieldSchema(name="date", type="date", comment=None),
                    FieldSchema(name="time", type="string", comment=None),
                    FieldSchema(name="timestamp", type="timestamp", comment=None),
                    FieldSchema(
                        name="timestamptz",
                        type="timestamp" if hive2_compatible else "timestamp with local time zone",
                        comment=None,
                    ),
                    FieldSchema(name="string", type="string", comment=None),
                    FieldSchema(name="uuid", type="string", comment=None),
                    FieldSchema(name="fixed", type="binary", comment=None),
                    FieldSchema(name="binary", type="binary", comment=None),
                    FieldSchema(name="list", type="array<string>", comment=None),
                    FieldSchema(name="map", type="map<string,int>", comment=None),
                    FieldSchema(name="struct", type="struct<inner_string:string,inner_int:int>", comment=None),
                ],
                location=f"{hive_database.locationUri}/table",
                inputFormat="org.apache.hadoop.mapred.FileInputFormat",
                outputFormat="org.apache.hadoop.mapred.FileOutputFormat",
                compressed=None,
                numBuckets=None,
                serdeInfo=SerDeInfo(
                    name=None,
                    serializationLib="org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
                    parameters=None,
                    description=None,
                    serializerClass=None,
                    deserializerClass=None,
                    serdeType=None,
                ),
                bucketCols=None,
                sortCols=None,
                parameters=None,
                skewedInfo=None,
                storedAsSubDirectories=None,
            ),
            partitionKeys=None,
            parameters={
                "EXTERNAL": "TRUE",
                "table_type": "ICEBERG",
                "metadata_location": metadata_location,
                "write.parquet.compression-codec": "zstd",
                "owner": "javaberg",
            },
            viewOriginalText=None,
            viewExpandedText=None,
            tableType="EXTERNAL_TABLE",
            privileges=None,
            temporary=False,
            rewriteEnabled=None,
            creationMetadata=None,
            catName=None,
            ownerType=1,
            writeId=-1,
            isStatsCompliant=None,
            colStats=None,
            accessType=None,
            requiredReadCapabilities=None,
            requiredWriteCapabilities=None,
            id=None,
            fileMetadata=None,
            dictionary=None,
            txnId=None,
        )
    )

    with open(metadata_location, encoding=UTF8) as f:
        payload = f.read()

    metadata = TableMetadataUtil.parse_raw(payload)

    assert "database/table" in metadata.location

    expected = TableMetadataV2(
        location=metadata.location,
        table_uuid=metadata.table_uuid,
        last_updated_ms=metadata.last_updated_ms,
        last_column_id=22,
        schemas=[
            Schema(
                NestedField(field_id=1, name="boolean", field_type=BooleanType(), required=True),
                NestedField(field_id=2, name="integer", field_type=IntegerType(), required=True),
                NestedField(field_id=3, name="long", field_type=LongType(), required=True),
                NestedField(field_id=4, name="float", field_type=FloatType(), required=True),
                NestedField(field_id=5, name="double", field_type=DoubleType(), required=True),
                NestedField(field_id=6, name="decimal", field_type=DecimalType(precision=32, scale=3), required=True),
                NestedField(field_id=7, name="date", field_type=DateType(), required=True),
                NestedField(field_id=8, name="time", field_type=TimeType(), required=True),
                NestedField(field_id=9, name="timestamp", field_type=TimestampType(), required=True),
                NestedField(field_id=10, name="timestamptz", field_type=TimestamptzType(), required=True),
                NestedField(field_id=11, name="string", field_type=StringType(), required=True),
                NestedField(field_id=12, name="uuid", field_type=UUIDType(), required=True),
                NestedField(field_id=13, name="fixed", field_type=FixedType(length=12), required=True),
                NestedField(field_id=14, name="binary", field_type=BinaryType(), required=True),
                NestedField(
                    field_id=15,
                    name="list",
                    field_type=ListType(type="list", element_id=18, element_type=StringType(), element_required=True),
                    required=True,
                ),
                NestedField(
                    field_id=16,
                    name="map",
                    field_type=MapType(
                        type="map", key_id=19, key_type=StringType(), value_id=20, value_type=IntegerType(), value_required=True
                    ),
                    required=True,
                ),
                NestedField(
                    field_id=17,
                    name="struct",
                    field_type=StructType(
                        NestedField(field_id=21, name="inner_string", field_type=StringType(), required=False),
                        NestedField(field_id=22, name="inner_int", field_type=IntegerType(), required=True),
                    ),
                    required=False,
                ),
                schema_id=0,
                identifier_field_ids=[2],
            )
        ],
        current_schema_id=0,
        last_partition_id=999,
        properties={"owner": "javaberg", "write.parquet.compression-codec": "zstd"},
        partition_specs=[PartitionSpec()],
        default_spec_id=0,
        current_snapshot_id=None,
        snapshots=[],
        snapshot_log=[],
        metadata_log=[],
        sort_orders=[SortOrder(order_id=0)],
        default_sort_order_id=0,
        refs={},
        format_version=2,
        last_sequence_number=0,
    )

    assert metadata.model_dump() == expected.model_dump()


@pytest.mark.parametrize("hive2_compatible", [True, False])
@patch("time.time", MagicMock(return_value=12345))
def test_create_table_with_given_location_removes_trailing_slash(
    table_schema_with_all_types: Schema, hive_database: HiveDatabase, hive_table: HiveTable, hive2_compatible: bool
) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)
    if hive2_compatible:
        catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL, **{"hive.hive2-compatible": "true"})

    location = f"{hive_database.locationUri}/table-given-location"

    catalog._client = MagicMock()
    catalog._client.__enter__().create_table.return_value = None
    catalog._client.__enter__().get_table.side_effect = [NoSuchObjectException(), hive_table]
    catalog._client.__enter__().get_table_req.side_effect = [NoSuchObjectException(), GetTableResult(table=hive_table)]
    catalog._client.__enter__().get_database.return_value = hive_database
    catalog.create_table(
        ("default", "table"), schema=table_schema_with_all_types, properties={"owner": "javaberg"}, location=f"{location}/"
    )

    called_hive_table: HiveTable = catalog._client.__enter__().create_table.call_args[0][0]
    # This one is generated within the function itself, so we need to extract
    # it to construct the assert_called_with
    metadata_location: str = called_hive_table.parameters["metadata_location"]
    assert metadata_location.endswith(".metadata.json")
    assert "/database/table-given-location/metadata/" in metadata_location.replace("\\", "/")
    catalog._client.__enter__().create_table.assert_called_with(
        HiveTable(
            tableName="table",
            dbName="default",
            owner="javaberg",
            createTime=12345,
            lastAccessTime=12345,
            retention=None,
            sd=StorageDescriptor(
                cols=[
                    FieldSchema(name="boolean", type="boolean", comment=None),
                    FieldSchema(name="integer", type="int", comment=None),
                    FieldSchema(name="long", type="bigint", comment=None),
                    FieldSchema(name="float", type="float", comment=None),
                    FieldSchema(name="double", type="double", comment=None),
                    FieldSchema(name="decimal", type="decimal(32,3)", comment=None),
                    FieldSchema(name="date", type="date", comment=None),
                    FieldSchema(name="time", type="string", comment=None),
                    FieldSchema(name="timestamp", type="timestamp", comment=None),
                    FieldSchema(
                        name="timestamptz",
                        type="timestamp" if hive2_compatible else "timestamp with local time zone",
                        comment=None,
                    ),
                    FieldSchema(name="string", type="string", comment=None),
                    FieldSchema(name="uuid", type="string", comment=None),
                    FieldSchema(name="fixed", type="binary", comment=None),
                    FieldSchema(name="binary", type="binary", comment=None),
                    FieldSchema(name="list", type="array<string>", comment=None),
                    FieldSchema(name="map", type="map<string,int>", comment=None),
                    FieldSchema(name="struct", type="struct<inner_string:string,inner_int:int>", comment=None),
                ],
                location=f"{hive_database.locationUri}/table-given-location",
                inputFormat="org.apache.hadoop.mapred.FileInputFormat",
                outputFormat="org.apache.hadoop.mapred.FileOutputFormat",
                compressed=None,
                numBuckets=None,
                serdeInfo=SerDeInfo(
                    name=None,
                    serializationLib="org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
                    parameters=None,
                    description=None,
                    serializerClass=None,
                    deserializerClass=None,
                    serdeType=None,
                ),
                bucketCols=None,
                sortCols=None,
                parameters=None,
                skewedInfo=None,
                storedAsSubDirectories=None,
            ),
            partitionKeys=None,
            parameters={
                "EXTERNAL": "TRUE",
                "table_type": "ICEBERG",
                "metadata_location": metadata_location,
                "write.parquet.compression-codec": "zstd",
                "owner": "javaberg",
            },
            viewOriginalText=None,
            viewExpandedText=None,
            tableType="EXTERNAL_TABLE",
            privileges=None,
            temporary=False,
            rewriteEnabled=None,
            creationMetadata=None,
            catName=None,
            ownerType=1,
            writeId=-1,
            isStatsCompliant=None,
            colStats=None,
            accessType=None,
            requiredReadCapabilities=None,
            requiredWriteCapabilities=None,
            id=None,
            fileMetadata=None,
            dictionary=None,
            txnId=None,
        )
    )

    with open(metadata_location, encoding=UTF8) as f:
        payload = f.read()

    metadata = TableMetadataUtil.parse_raw(payload)

    assert "database/table-given-location" in metadata.location

    expected = TableMetadataV2(
        location=metadata.location,
        table_uuid=metadata.table_uuid,
        last_updated_ms=metadata.last_updated_ms,
        last_column_id=22,
        schemas=[
            Schema(
                NestedField(field_id=1, name="boolean", field_type=BooleanType(), required=True),
                NestedField(field_id=2, name="integer", field_type=IntegerType(), required=True),
                NestedField(field_id=3, name="long", field_type=LongType(), required=True),
                NestedField(field_id=4, name="float", field_type=FloatType(), required=True),
                NestedField(field_id=5, name="double", field_type=DoubleType(), required=True),
                NestedField(field_id=6, name="decimal", field_type=DecimalType(precision=32, scale=3), required=True),
                NestedField(field_id=7, name="date", field_type=DateType(), required=True),
                NestedField(field_id=8, name="time", field_type=TimeType(), required=True),
                NestedField(field_id=9, name="timestamp", field_type=TimestampType(), required=True),
                NestedField(field_id=10, name="timestamptz", field_type=TimestamptzType(), required=True),
                NestedField(field_id=11, name="string", field_type=StringType(), required=True),
                NestedField(field_id=12, name="uuid", field_type=UUIDType(), required=True),
                NestedField(field_id=13, name="fixed", field_type=FixedType(length=12), required=True),
                NestedField(field_id=14, name="binary", field_type=BinaryType(), required=True),
                NestedField(
                    field_id=15,
                    name="list",
                    field_type=ListType(type="list", element_id=18, element_type=StringType(), element_required=True),
                    required=True,
                ),
                NestedField(
                    field_id=16,
                    name="map",
                    field_type=MapType(
                        type="map", key_id=19, key_type=StringType(), value_id=20, value_type=IntegerType(), value_required=True
                    ),
                    required=True,
                ),
                NestedField(
                    field_id=17,
                    name="struct",
                    field_type=StructType(
                        NestedField(field_id=21, name="inner_string", field_type=StringType(), required=False),
                        NestedField(field_id=22, name="inner_int", field_type=IntegerType(), required=True),
                    ),
                    required=False,
                ),
                schema_id=0,
                identifier_field_ids=[2],
            )
        ],
        current_schema_id=0,
        last_partition_id=999,
        properties={"owner": "javaberg", "write.parquet.compression-codec": "zstd"},
        partition_specs=[PartitionSpec()],
        default_spec_id=0,
        current_snapshot_id=None,
        snapshots=[],
        snapshot_log=[],
        metadata_log=[],
        sort_orders=[SortOrder(order_id=0)],
        default_sort_order_id=0,
        refs={},
        format_version=2,
        last_sequence_number=0,
    )

    assert metadata.model_dump() == expected.model_dump()


@pytest.mark.parametrize(
    "iceberg_type",
    [TimestampNanoType(), TimestamptzNanoType(), GeometryType(), GeographyType()],
    ids=["timestamp_ns", "timestamptz_ns", "geometry", "geography"],
)
def test_schema_to_hive_unsupported_type(iceberg_type: IcebergType) -> None:
    schema = Schema(NestedField(field_id=1, name="col", field_type=iceberg_type, required=False))
    with pytest.raises(TypeError, match=re.escape(f"Unsupported type for Hive: {iceberg_type}")):
        visit(schema, SchemaToHiveConverter(hive2_compatible=False))


@patch("time.time", MagicMock(return_value=12345))
def test_create_v1_table(table_schema_simple: Schema, hive_database: HiveDatabase, hive_table: HiveTable) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    catalog._client = MagicMock()
    catalog._client.__enter__().create_table.return_value = None
    catalog._client.__enter__().get_table_req.side_effect = [NoSuchObjectException(), GetTableResult(table=hive_table)]
    catalog._client.__enter__().get_database.return_value = hive_database
    catalog.create_table(
        ("default", "table"), schema=table_schema_simple, properties={"owner": "javaberg", "format-version": "1"}
    )

    # Test creating V1 table
    called_v1_table: HiveTable = catalog._client.__enter__().create_table.call_args[0][0]
    metadata_location = called_v1_table.parameters["metadata_location"]
    with open(metadata_location, encoding=UTF8) as f:
        payload = f.read()

    expected_schema = Schema(
        NestedField(field_id=1, name="foo", field_type=StringType(), required=False),
        NestedField(field_id=2, name="bar", field_type=IntegerType(), required=True),
        NestedField(field_id=3, name="baz", field_type=BooleanType(), required=False),
        schema_id=0,
        identifier_field_ids=[2],
    )
    actual_v1_metadata = TableMetadataUtil.parse_raw(payload)
    expected_spec = PartitionSpec()
    expected_v1_metadata = TableMetadataV1(
        location=actual_v1_metadata.location,
        table_uuid=actual_v1_metadata.table_uuid,
        last_updated_ms=actual_v1_metadata.last_updated_ms,
        last_column_id=3,
        schema=expected_schema,
        schemas=[expected_schema],
        current_schema_id=0,
        last_partition_id=999,
        properties={"owner": "javaberg", "write.parquet.compression-codec": "zstd"},
        partition_spec=[],
        partition_specs=[expected_spec],
        default_spec_id=0,
        current_snapshot_id=None,
        snapshots=[],
        snapshot_log=[],
        metadata_log=[],
        sort_orders=[SortOrder(order_id=0)],
        default_sort_order_id=0,
        refs={},
        format_version=1,
    )

    assert actual_v1_metadata.model_dump() == expected_v1_metadata.model_dump()


def test_load_table(hive_table: HiveTable) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    catalog._client = MagicMock()
    catalog._client.__enter__().get_table_req.return_value = GetTableResult(table=hive_table)
    table = catalog.load_table(("default", "new_tabl2e"))

    catalog._client.__enter__().get_table_req.assert_called_with(GetTableRequest(dbName="default", tblName="new_tabl2e"))

    expected = TableMetadataV2(
        location="s3://bucket/test/location",
        table_uuid=uuid.UUID("9c12d441-03fe-4693-9a96-a0705ddf69c1"),
        last_updated_ms=1602638573590,
        last_column_id=3,
        schemas=[
            Schema(
                NestedField(field_id=1, name="x", field_type=LongType(), required=True),
                schema_id=0,
                identifier_field_ids=[],
            ),
            Schema(
                NestedField(field_id=1, name="x", field_type=LongType(), required=True),
                NestedField(field_id=2, name="y", field_type=LongType(), required=True, doc="comment"),
                NestedField(field_id=3, name="z", field_type=LongType(), required=True),
                schema_id=1,
                identifier_field_ids=[1, 2],
            ),
        ],
        current_schema_id=1,
        partition_specs=[
            PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="x"), spec_id=0)
        ],
        default_spec_id=0,
        last_partition_id=1000,
        properties={"read.split.target.size": "134217728"},
        current_snapshot_id=3055729675574597004,
        snapshots=[
            Snapshot(
                snapshot_id=3051729675574597004,
                parent_snapshot_id=None,
                sequence_number=0,
                timestamp_ms=1515100955770,
                manifest_list="s3://a/b/1.avro",
                summary=Summary(operation=Operation.APPEND),
                schema_id=None,
            ),
            Snapshot(
                snapshot_id=3055729675574597004,
                parent_snapshot_id=3051729675574597004,
                sequence_number=1,
                timestamp_ms=1555100955770,
                manifest_list="s3://a/b/2.avro",
                summary=Summary(operation=Operation.APPEND),
                schema_id=1,
            ),
        ],
        snapshot_log=[
            SnapshotLogEntry(snapshot_id=3051729675574597004, timestamp_ms=1515100955770),
            SnapshotLogEntry(snapshot_id=3055729675574597004, timestamp_ms=1555100955770),
        ],
        metadata_log=[MetadataLogEntry(metadata_file="s3://bucket/.../v1.json", timestamp_ms=1515100)],
        sort_orders=[
            SortOrder(
                SortField(
                    source_id=2, transform=IdentityTransform(), direction=SortDirection.ASC, null_order=NullOrder.NULLS_FIRST
                ),
                SortField(
                    source_id=3,
                    transform=BucketTransform(num_buckets=4),
                    direction=SortDirection.DESC,
                    null_order=NullOrder.NULLS_LAST,
                ),
                order_id=3,
            )
        ],
        default_sort_order_id=3,
        refs={
            "test": SnapshotRef(
                snapshot_id=3051729675574597004,
                snapshot_ref_type=SnapshotRefType.TAG,
                min_snapshots_to_keep=None,
                max_snapshot_age_ms=None,
                max_ref_age_ms=10000000,
            ),
            "main": SnapshotRef(
                snapshot_id=3055729675574597004,
                snapshot_ref_type=SnapshotRefType.BRANCH,
                min_snapshots_to_keep=None,
                max_snapshot_age_ms=None,
                max_ref_age_ms=None,
            ),
        },
        format_version=2,
        last_sequence_number=34,
    )

    assert table.name() == ("default", "new_tabl2e")
    assert expected == table.metadata


@pytest.mark.parametrize("table_type", ["non_iceberg", None])
def test_create_table_already_exists(
    table_schema_simple: Schema, hive_table: HiveTable, table_type: str | None, tmp_path: Path
) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)
    if table_type is None:
        hive_table.parameters.pop("table_type")
    else:
        hive_table.parameters["table_type"] = table_type

    catalog._client = MagicMock()
    catalog._client.__enter__().get_table_req.return_value = GetTableResult(table=hive_table)

    with pytest.raises(TableAlreadyExistsError) as exc_info:
        catalog.create_table_transaction(("default", "new_table"), schema=table_schema_simple)

    assert "Table default.new_table already exists" in str(exc_info.value)

    with pytest.raises(TableAlreadyExistsError, match=r"^Table default\.new_table already exists$"):
        catalog.create_table(("default", "new_table"), schema=table_schema_simple, location=f"file://{tmp_path}")

    assert not list(tmp_path.iterdir())


def test_create_table_transaction(table_schema_simple: Schema, hive_database: HiveDatabase) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    catalog._client = MagicMock()
    catalog._client.__enter__().get_table_req.side_effect = NoSuchObjectException(message="hive.default.table table not found")
    catalog._client.__enter__().get_database.return_value = hive_database

    txn = catalog.create_table_transaction(("default", "table"), schema=table_schema_simple)

    assert isinstance(txn, CreateTableTransaction)
    catalog._client.__enter__().create_table.assert_not_called()


def test_load_table_from_self_identifier(hive_table: HiveTable) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    catalog._client = MagicMock()
    catalog._client.__enter__().get_table_req.return_value = GetTableResult(table=hive_table)
    intermediate = catalog.load_table(("default", "new_tabl2e"))
    table = catalog.load_table(intermediate.name())

    catalog._client.__enter__().get_table_req.assert_called_with(GetTableRequest(dbName="default", tblName="new_tabl2e"))

    expected = TableMetadataV2(
        location="s3://bucket/test/location",
        table_uuid=uuid.UUID("9c12d441-03fe-4693-9a96-a0705ddf69c1"),
        last_updated_ms=1602638573590,
        last_column_id=3,
        schemas=[
            Schema(
                NestedField(field_id=1, name="x", field_type=LongType(), required=True),
                schema_id=0,
                identifier_field_ids=[],
            ),
            Schema(
                NestedField(field_id=1, name="x", field_type=LongType(), required=True),
                NestedField(field_id=2, name="y", field_type=LongType(), required=True, doc="comment"),
                NestedField(field_id=3, name="z", field_type=LongType(), required=True),
                schema_id=1,
                identifier_field_ids=[1, 2],
            ),
        ],
        current_schema_id=1,
        partition_specs=[
            PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="x"), spec_id=0)
        ],
        default_spec_id=0,
        last_partition_id=1000,
        properties={"read.split.target.size": "134217728"},
        current_snapshot_id=3055729675574597004,
        snapshots=[
            Snapshot(
                snapshot_id=3051729675574597004,
                parent_snapshot_id=None,
                sequence_number=0,
                timestamp_ms=1515100955770,
                manifest_list="s3://a/b/1.avro",
                summary=Summary(operation=Operation.APPEND),
                schema_id=None,
            ),
            Snapshot(
                snapshot_id=3055729675574597004,
                parent_snapshot_id=3051729675574597004,
                sequence_number=1,
                timestamp_ms=1555100955770,
                manifest_list="s3://a/b/2.avro",
                summary=Summary(operation=Operation.APPEND),
                schema_id=1,
            ),
        ],
        snapshot_log=[
            SnapshotLogEntry(snapshot_id=3051729675574597004, timestamp_ms=1515100955770),
            SnapshotLogEntry(snapshot_id=3055729675574597004, timestamp_ms=1555100955770),
        ],
        metadata_log=[MetadataLogEntry(metadata_file="s3://bucket/.../v1.json", timestamp_ms=1515100)],
        sort_orders=[
            SortOrder(
                SortField(
                    source_id=2, transform=IdentityTransform(), direction=SortDirection.ASC, null_order=NullOrder.NULLS_FIRST
                ),
                SortField(
                    source_id=3,
                    transform=BucketTransform(num_buckets=4),
                    direction=SortDirection.DESC,
                    null_order=NullOrder.NULLS_LAST,
                ),
                order_id=3,
            )
        ],
        default_sort_order_id=3,
        refs={
            "test": SnapshotRef(
                snapshot_id=3051729675574597004,
                snapshot_ref_type=SnapshotRefType.TAG,
                min_snapshots_to_keep=None,
                max_snapshot_age_ms=None,
                max_ref_age_ms=10000000,
            ),
            "main": SnapshotRef(
                snapshot_id=3055729675574597004,
                snapshot_ref_type=SnapshotRefType.BRANCH,
                min_snapshots_to_keep=None,
                max_snapshot_age_ms=None,
                max_ref_age_ms=None,
            ),
        },
        format_version=2,
        last_sequence_number=34,
    )

    assert table.name() == ("default", "new_tabl2e")
    assert expected == table.metadata


def test_rename_table(hive_table: HiveTable) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)
    catalog.table_exists = MagicMock(return_value=False)  # type: ignore[method-assign]

    renamed_table = copy.deepcopy(hive_table)
    renamed_table.dbName = "default"
    renamed_table.tableName = "new_tabl3e"

    catalog._client = MagicMock()
    catalog._client.__enter__().get_table_req.side_effect = [
        GetTableResult(table=hive_table),
        GetTableResult(table=renamed_table),
    ]
    catalog._client.__enter__().alter_table_with_environment_context.return_value = None

    from_identifier = ("default", "new_tabl2e")
    to_identifier = ("default", "new_tabl3e")
    table = catalog.rename_table(from_identifier, to_identifier)

    assert table.name() == to_identifier

    calls = [
        call(GetTableRequest(dbName="default", tblName="new_tabl2e")),
        call(GetTableRequest(dbName="default", tblName="new_tabl3e")),
    ]
    catalog._client.__enter__().get_table_req.assert_has_calls(calls)
    catalog._client.__enter__().alter_table_with_environment_context.assert_called_with(
        dbname="default",
        tbl_name="new_tabl2e",
        new_tbl=renamed_table,
        environment_context=EnvironmentContext(properties={DO_NOT_UPDATE_STATS: DO_NOT_UPDATE_STATS_DEFAULT}),
    )


def test_rename_table_from_self_identifier(hive_table: HiveTable) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)
    catalog.table_exists = MagicMock(return_value=False)  # type: ignore[method-assign]

    catalog._client = MagicMock()
    catalog._client.__enter__().get_table_req.return_value = GetTableResult(table=hive_table)

    from_identifier = ("default", "new_tabl2e")
    from_table = catalog.load_table(from_identifier)
    catalog._client.__enter__().get_table_req.assert_called_with(GetTableRequest(dbName="default", tblName="new_tabl2e"))

    renamed_table = copy.deepcopy(hive_table)
    renamed_table.dbName = "default"
    renamed_table.tableName = "new_tabl3e"

    catalog._client.__enter__().get_table_req.side_effect = [
        GetTableResult(table=hive_table),
        GetTableResult(table=renamed_table),
    ]
    catalog._client.__enter__().alter_table_with_environment_context.return_value = None
    to_identifier = ("default", "new_tabl3e")
    table = catalog.rename_table(from_table.name(), to_identifier)

    assert table.name() == to_identifier

    calls = [
        call(GetTableRequest(dbName="default", tblName="new_tabl2e")),
        call(GetTableRequest(dbName="default", tblName="new_tabl3e")),
    ]
    catalog._client.__enter__().get_table_req.assert_has_calls(calls)
    catalog._client.__enter__().alter_table_with_environment_context.assert_called_with(
        dbname="default",
        tbl_name="new_tabl2e",
        new_tbl=renamed_table,
        environment_context=EnvironmentContext(properties={DO_NOT_UPDATE_STATS: DO_NOT_UPDATE_STATS_DEFAULT}),
    )


def test_rename_table_to_non_iceberg_table_already_exists(hive_table: HiveTable) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)
    catalog.table_exists = MagicMock(return_value=False)  # type: ignore[method-assign]

    catalog._client = MagicMock()
    catalog._client.__enter__().get_table_req.return_value = GetTableResult(table=hive_table)
    catalog._client.__enter__().alter_table_with_environment_context.side_effect = InvalidOperationException(
        message="new table default.new_table already exists"
    )

    with pytest.raises(TableAlreadyExistsError) as exc_info:
        catalog.rename_table(("default", "some_table"), ("default", "New_Table"))

    assert "Table already exists: New_Table" in str(exc_info.value)


def test_rename_table_from_does_not_exists() -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)
    catalog.table_exists = MagicMock(return_value=False)  # type: ignore[method-assign]

    catalog._client = MagicMock()
    catalog._client.__enter__().get_table_req.side_effect = NoSuchObjectException(
        message="hive.default.does_not_exists table not found"
    )

    with pytest.raises(NoSuchTableError) as exc_info:
        catalog.rename_table(("default", "does_not_exists"), ("default", "new_table"))

    assert "Table does not exist: default.does_not_exists" in str(exc_info.value)


def test_rename_table_to_namespace_does_not_exists(hive_table: HiveTable) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)
    catalog.table_exists = MagicMock(return_value=False)  # type: ignore[method-assign]

    catalog._client = MagicMock()
    catalog._client.__enter__().get_table_req.return_value = GetTableResult(table=hive_table)
    catalog._client.__enter__().alter_table_with_environment_context.side_effect = InvalidOperationException(
        message=(
            "Unable to change partition or table. Database default does not exist "
            "Check metastore logs for detailed stack.does_not_exists"
        )
    )

    with pytest.raises(NoSuchNamespaceError) as exc_info:
        catalog.rename_table(("default", "does_exists"), ("default_does_not_exists", "new_table"))

    assert "Database does not exists: default_does_not_exists" in str(exc_info.value)


def test_rename_table_to_table_already_exists(hive_table: HiveTable) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)
    catalog.load_table = MagicMock(return_value=hive_table)  # type: ignore[method-assign]

    with pytest.raises(TableAlreadyExistsError) as exc_info:
        catalog.rename_table(("default", "some_table"), ("default", "new_tabl2e"))

    assert "Table already exists: new_tabl2e" in str(exc_info.value)


@pytest.mark.parametrize(
    ("table_parameters", "expected_exception"),
    [
        (
            {"EXTERNAL": "TRUE", "transient_lastDdlTime": "1659092339"},
            NoSuchPropertyException,
        ),
        (
            {"EXTERNAL": "TRUE", "transient_lastDdlTime": "1659092339", "table_type": "hive"},
            NoSuchIcebergTableError,
        ),
    ],
)
def test_rename_table_rejects_non_iceberg_table(
    hive_table: HiveTable, table_parameters: dict[str, str], expected_exception: type[Exception]
) -> None:
    non_iceberg_table = copy.deepcopy(hive_table)
    non_iceberg_table.parameters = table_parameters

    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)
    catalog.table_exists = MagicMock(return_value=False)  # type: ignore[method-assign]

    catalog._client = MagicMock()
    catalog._client.__enter__().get_table_req.return_value = GetTableResult(table=non_iceberg_table)

    with pytest.raises(expected_exception):
        catalog.rename_table(("default", "hive_table"), ("default", "renamed_table"))

    catalog._client.__enter__().alter_table_with_environment_context.assert_not_called()


def test_drop_database_does_not_empty() -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    catalog._client = MagicMock()
    catalog._client.__enter__().drop_database.side_effect = InvalidOperationException(
        message="Database not_empty is not empty. One or more tables exist."
    )

    with pytest.raises(NamespaceNotEmptyError) as exc_info:
        catalog.drop_namespace(("not_empty",))

    assert "Database not_empty is not empty" in str(exc_info.value)


def test_drop_database_does_not_exists() -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    catalog._client = MagicMock()
    catalog._client.__enter__().drop_database.side_effect = MetaException(message="java.lang.NullPointerException")

    with pytest.raises(NoSuchNamespaceError) as exc_info:
        catalog.drop_namespace(("does_not_exists",))

    assert "Database does not exists: does_not_exists" in str(exc_info.value)


def test_list_tables(hive_table: HiveTable) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    tbl1 = deepcopy(hive_table)
    tbl1.tableName = "table1"
    tbl1.dbName = "database"
    tbl2 = deepcopy(hive_table)
    tbl2.tableName = "table2"
    tbl2.dbName = "database"
    tbl3 = deepcopy(hive_table)
    tbl3.tableName = "table3"
    tbl3.dbName = "database"
    assert tbl3.parameters is not None
    tbl3.parameters["table_type"] = "non_iceberg"
    tbl4 = deepcopy(hive_table)
    tbl4.tableName = "table4"
    tbl4.dbName = "database"
    tbl4.parameters.pop("table_type")
    tbl5 = deepcopy(hive_table)
    tbl5.tableName = "table5"
    tbl5.dbName = "database"
    tbl5.parameters = None

    catalog._client = MagicMock()
    catalog._client.__enter__().get_all_tables.return_value = ["table1", "table2", "table3", "table4", "table5"]
    catalog._client.__enter__().get_table_objects_by_name_req.return_value = GetTablesResult(
        tables=[tbl1, tbl2, tbl3, tbl4, tbl5]
    )

    got_tables = catalog.list_tables("database")
    assert got_tables == [("database", "table1"), ("database", "table2")]
    catalog._client.__enter__().get_all_tables.assert_called_with(db_name="database")
    catalog._client.__enter__().get_table_objects_by_name_req.assert_called_with(
        GetTablesRequest(dbName="database", tblNames=["table1", "table2", "table3", "table4", "table5"])
    )


def test_list_namespaces() -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    catalog._client = MagicMock()
    catalog._client.__enter__().get_all_databases.return_value = ["namespace1", "namespace2"]

    assert catalog.list_namespaces() == [("namespace1",), ("namespace2",)]

    catalog._client.__enter__().get_all_databases.assert_called()


def test_drop_table(hive_table: HiveTable) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    catalog._client = MagicMock()
    catalog._client.__enter__().get_table_req.return_value = GetTableResult(table=hive_table)

    catalog.drop_table(("default", "table"))

    catalog._client.__enter__().drop_table.assert_called_with(dbname="default", name="table", deleteData=False)


@pytest.mark.parametrize(
    ("table_parameters", "expected_exception"),
    [
        ({"EXTERNAL": "TRUE"}, NoSuchPropertyException),
        ({"EXTERNAL": "TRUE", "table_type": "hive"}, NoSuchIcebergTableError),
    ],
)
def test_drop_table_rejects_non_iceberg_table(
    hive_table: HiveTable, table_parameters: dict[str, str], expected_exception: type[Exception]
) -> None:
    non_iceberg_table = copy.deepcopy(hive_table)
    non_iceberg_table.parameters = table_parameters

    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)
    catalog._client = MagicMock()
    catalog._client.__enter__().get_table_req.return_value = GetTableResult(table=non_iceberg_table)

    with pytest.raises(expected_exception):
        catalog.drop_table(("default", "hive_table"))

    catalog._client.__enter__().drop_table.assert_not_called()


def test_drop_table_disappears_before_drop(hive_table: HiveTable) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    catalog._client = MagicMock()
    catalog._client.__enter__().get_table_req.return_value = GetTableResult(table=hive_table)
    catalog._client.__enter__().drop_table.side_effect = NoSuchObjectException(message="does_not_exists")

    with pytest.raises(NoSuchTableError):
        catalog.drop_table(("default", "table"))


def test_drop_table_from_self_identifier(hive_table: HiveTable) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    catalog._client = MagicMock()
    catalog._client.__enter__().get_table_req.return_value = GetTableResult(table=hive_table)
    table = catalog.load_table(("default", "new_tabl2e"))

    catalog._client.__enter__().get_all_databases.return_value = ["namespace1", "namespace2"]
    catalog.drop_table(table.name())

    catalog._client.__enter__().drop_table.assert_called_with(dbname="default", name="new_tabl2e", deleteData=False)


def test_drop_table_does_not_exists() -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    catalog._client = MagicMock()
    catalog._client.__enter__().get_table_req.side_effect = NoSuchObjectException(message="does_not_exists")

    with pytest.raises(NoSuchTableError) as exc_info:
        catalog.drop_table(("default", "does_not_exists"))

    assert "Table does not exists: does_not_exists" in str(exc_info.value)


def test_purge_table(table_schema_simple: Schema, hive_database: HiveDatabase) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    catalog._client = MagicMock()
    client = catalog._client.__enter__()
    client.get_database.return_value = hive_database

    def get_table_req(_: GetTableRequest) -> GetTableResult:
        if client.create_table.call_args is None:
            raise NoSuchObjectException
        return GetTableResult(table=client.create_table.call_args[0][0])

    client.get_table_req.side_effect = get_table_req
    table = catalog.create_table(("default", "table"), schema=table_schema_simple)
    assert os.path.exists(table.metadata_location)

    catalog.purge_table(("default", "table"))

    client.drop_table.assert_called_with(dbname="default", name="table", deleteData=False)
    assert not os.path.exists(table.metadata_location)


def test_create_database() -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    catalog._client = MagicMock()
    catalog._client.__enter__().create_database.return_value = None

    catalog.create_namespace("default", {"property": "true"})

    catalog._client.__enter__().create_database.assert_called_with(
        HiveDatabase(
            name="default",
            description=None,
            locationUri=None,
            parameters={"property": "true"},
            privileges=None,
            ownerName=getpass.getuser(),
            ownerType=PrincipalType.USER,
            catalogName=None,
            createTime=None,
            managedLocationUri=None,
            type=None,
            connector_name=None,
            remote_dbname=None,
        )
    )


def test_create_database_with_java_owner() -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    catalog._client = MagicMock()
    catalog._client.__enter__().create_database.return_value = None

    catalog.create_namespace(
        "default",
        {
            "hive.metastore.database.owner": "javaberg",
            "hive.metastore.database.owner-type": "USER",
            "property": "true",
        },
    )

    called_database: HiveDatabase = catalog._client.__enter__().create_database.call_args[0][0]
    assert called_database.ownerName == "javaberg"
    assert called_database.ownerType == PrincipalType.USER
    assert called_database.parameters == {"property": "true"}


def test_create_database_with_java_owner_without_owner_type() -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    catalog._client = MagicMock()
    catalog._client.__enter__().create_database.return_value = None

    catalog.create_namespace("default", {"hive.metastore.database.owner": "javaberg"})

    called_database: HiveDatabase = catalog._client.__enter__().create_database.call_args[0][0]
    assert called_database.ownerName == "javaberg"
    assert called_database.ownerType is None
    assert called_database.parameters == {}


def test_create_database_defaults_owner_to_current_user() -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    catalog._client = MagicMock()
    catalog._client.__enter__().create_database.return_value = None

    catalog.create_namespace("default")

    called_database: HiveDatabase = catalog._client.__enter__().create_database.call_args[0][0]
    assert called_database.ownerName == getpass.getuser()
    assert called_database.ownerType == PrincipalType.USER
    assert called_database.parameters == {}


@pytest.fixture
def unresolvable_user(monkeypatch: pytest.MonkeyPatch) -> str:
    """Run as a user without a name, as in a container started under an arbitrary uid."""
    import pwd

    for variable in ("LOGNAME", "USER", "LNAME", "USERNAME"):
        monkeypatch.delenv(variable, raising=False)
    monkeypatch.setattr(pwd, "getpwuid", MagicMock(side_effect=KeyError("getpwuid(): uid not found")))
    with pytest.raises((OSError, KeyError)):
        getpass.getuser()
    return str(os.getuid())


@pytest.mark.skipif(sys.platform == "win32", reason="requires the pwd module")
def test_create_database_defaults_owner_to_the_uid_of_a_user_without_a_name(unresolvable_user: str) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    catalog._client = MagicMock()
    catalog._client.__enter__().create_database.return_value = None

    catalog.create_namespace("default")

    called_database: HiveDatabase = catalog._client.__enter__().create_database.call_args[0][0]
    assert called_database.ownerName == unresolvable_user
    assert called_database.ownerType == PrincipalType.USER


@pytest.mark.skipif(sys.platform == "win32", reason="requires the pwd module")
def test_lock_request_uses_the_uid_of_a_user_without_a_name(unresolvable_user: str) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    assert catalog._create_lock_request("database", "table").user == unresolvable_user


@pytest.mark.parametrize(
    "error",
    [
        ModuleNotFoundError("No module named 'pwd'"),  # Windows before Python 3.13
        OSError("No username set in the environment"),  # Windows since Python 3.13
    ],
)
def test_lock_request_fails_for_a_user_without_a_name_and_uid(monkeypatch: pytest.MonkeyPatch, error: Exception) -> None:
    monkeypatch.setattr(getpass, "getuser", MagicMock(side_effect=error))
    monkeypatch.delattr(os, "getuid", raising=False)
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    with pytest.raises(OSError, match="Cannot determine the current user"):
        catalog._create_lock_request("database", "table")


def test_lock_request_uses_the_uid_when_the_pwd_module_is_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(getpass, "getuser", MagicMock(side_effect=ModuleNotFoundError("No module named 'pwd'")))
    monkeypatch.setattr(os, "getuid", lambda: 12345, raising=False)
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    assert catalog._create_lock_request("database", "table").user == "12345"


def test_create_database_rejects_owner_type_without_owner() -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    catalog._client = MagicMock()

    with pytest.raises(ValueError, match=r"hive.metastore.database.owner-type requires hive.metastore.database.owner"):
        catalog.create_namespace("default", {"hive.metastore.database.owner-type": "USER"})


def test_create_database_rejects_lowercase_owner_type() -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    catalog._client = MagicMock()

    with pytest.raises(ValueError, match=r"Invalid hive.metastore.database.owner-type: group"):
        catalog.create_namespace(
            "default",
            {
                "hive.metastore.database.owner": "javaberg",
                "hive.metastore.database.owner-type": "group",
            },
        )


def test_create_database_already_exists() -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    catalog._client = MagicMock()
    catalog._client.__enter__().create_database.side_effect = AlreadyExistsException(message="Database default already exists")

    with pytest.raises(NamespaceAlreadyExistsError) as exc_info:
        catalog.create_namespace("default")

    assert "Database default already exists" in str(exc_info.value)


def test_load_namespace_properties(hive_database: HiveDatabase) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    catalog._client = MagicMock()
    catalog._client.__enter__().get_database.return_value = hive_database

    assert catalog.load_namespace_properties("default2") == {"location": hive_database.locationUri, "test": "property"}

    catalog._client.__enter__().get_database.assert_called_with(name="default2")


def test_load_namespace_properties_includes_owner(hive_database: HiveDatabase) -> None:
    database = deepcopy(hive_database)
    database.ownerName = "javaberg"
    database.ownerType = PrincipalType.USER

    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    catalog._client = MagicMock()
    catalog._client.__enter__().get_database.return_value = database

    assert catalog.load_namespace_properties("default2") == {
        "location": database.locationUri,
        "test": "property",
        "hive.metastore.database.owner": "javaberg",
        "hive.metastore.database.owner-type": "USER",
    }


def test_load_namespace_properties_with_none_parameters(hive_database: HiveDatabase) -> None:
    database = deepcopy(hive_database)
    database.parameters = None

    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    catalog._client = MagicMock()
    catalog._client.__enter__().get_database.return_value = database

    assert catalog.load_namespace_properties("default2") == {"location": database.locationUri}
    assert database.parameters is None


def test_load_namespace_properties_does_not_exists() -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    catalog._client = MagicMock()
    catalog._client.__enter__().get_database.side_effect = NoSuchObjectException(message="does_not_exists")

    with pytest.raises(NoSuchNamespaceError) as exc_info:
        catalog.load_namespace_properties(("does_not_exists",))

    assert "Database does not exists: does_not_exists" in str(exc_info.value)


def test_update_namespace_properties(hive_database: HiveDatabase) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    catalog._client = MagicMock()
    catalog._client.__enter__().get_database.return_value = hive_database
    catalog._client.__enter__().alter_database.return_value = None

    assert catalog.update_namespace_properties(
        namespace="default", removals={"test", "does_not_exists"}, updates={"label": "core"}
    ) == PropertiesUpdateSummary(removed=["test"], updated=["label"], missing=["does_not_exists"])

    catalog._client.__enter__().alter_database.assert_called_with(
        "default",
        HiveDatabase(
            name="default",
            description=None,
            locationUri=hive_database.locationUri,
            parameters={"label": "core"},
            privileges=None,
            ownerName=None,
            ownerType=1,
            catalogName="hive",
            createTime=None,
            managedLocationUri=None,
            type=None,
            connector_name=None,
            remote_dbname=None,
        ),
    )


def test_update_namespace_properties_with_none_parameters(hive_database: HiveDatabase) -> None:
    database = deepcopy(hive_database)
    database.parameters = None

    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    catalog._client = MagicMock()
    catalog._client.__enter__().get_database.return_value = database
    catalog._client.__enter__().alter_database.return_value = None

    assert catalog.update_namespace_properties(
        namespace="default", removals={"does_not_exists"}, updates={"label": "core"}
    ) == PropertiesUpdateSummary(removed=[], updated=["label"], missing=["does_not_exists"])

    altered_database: HiveDatabase = catalog._client.__enter__().alter_database.call_args[0][1]
    assert altered_database.parameters == {"label": "core"}


def test_update_namespace_properties_removes_owner(hive_database: HiveDatabase) -> None:
    database = deepcopy(hive_database)
    database.ownerName = "javaberg"
    database.ownerType = PrincipalType.USER

    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    catalog._client = MagicMock()
    catalog._client.__enter__().get_database.return_value = database
    catalog._client.__enter__().alter_database.return_value = None

    summary = catalog.update_namespace_properties(
        namespace="default",
        removals={"hive.metastore.database.owner", "hive.metastore.database.owner-type"},
    )

    assert set(summary.removed) == {"hive.metastore.database.owner", "hive.metastore.database.owner-type"}
    assert summary.missing == []

    altered_database: HiveDatabase = catalog._client.__enter__().alter_database.call_args[0][1]
    assert altered_database.ownerName == getpass.getuser()
    assert altered_database.ownerType == PrincipalType.USER


def test_update_namespace_properties_rejects_setting_owner_alone(hive_database: HiveDatabase) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    catalog._client = MagicMock()
    catalog._client.__enter__().get_database.return_value = hive_database

    with pytest.raises(ValueError, match="has to be performed together or not at all"):
        catalog.update_namespace_properties("default", updates={"hive.metastore.database.owner": "alice"})


def test_update_namespace_properties_rejects_setting_owner_type_alone(hive_database: HiveDatabase) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    catalog._client = MagicMock()
    catalog._client.__enter__().get_database.return_value = hive_database

    with pytest.raises(ValueError, match="has to be performed together or not at all"):
        catalog.update_namespace_properties("default", updates={"hive.metastore.database.owner-type": "USER"})


def test_update_namespace_properties_rejects_removing_owner_alone(hive_database: HiveDatabase) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    catalog._client = MagicMock()
    catalog._client.__enter__().get_database.return_value = hive_database

    with pytest.raises(ValueError, match="has to be performed together or not at all"):
        catalog.update_namespace_properties("default", removals={"hive.metastore.database.owner"})


@pytest.mark.parametrize(
    "removals, updates, key",
    [
        ({"comment"}, {}, "comment"),
        ({"location"}, {}, "location"),
        (set(), {"comment": ""}, "comment"),
        (set(), {"comment": "  "}, "comment"),
        (set(), {"comment": None}, "comment"),
        (set(), {"location": ""}, "location"),
        (set(), {"location": "  "}, "location"),
        (set(), {"location": None}, "location"),
    ],
)
def test_update_namespace_properties_rejects_clearing_comment_or_location(
    hive_database: HiveDatabase, removals: set[str], updates: dict[str, str | None], key: str
) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    catalog._client = MagicMock()
    catalog._client.__enter__().get_database.return_value = hive_database

    with pytest.raises(ValueError, match=f"^Hive cannot remove namespace properties: {key}$"):
        catalog.update_namespace_properties("default", removals=removals, updates=updates)

    catalog._client.__enter__().alter_database.assert_not_called()


@pytest.mark.parametrize("updates, key", [({"comment": "new"}, "comment"), ({"location": "s3://warehouse/new"}, "location")])
@pytest.mark.parametrize("hive2_compatible", [True, False])
def test_update_namespace_properties_hive2_rejects_changing_comment_or_location(
    hive_database: HiveDatabase, updates: dict[str, str], key: str, hive2_compatible: bool
) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL, **{"hive.hive2-compatible": str(hive2_compatible)})

    catalog._client = MagicMock()
    catalog._client.__enter__().get_database.return_value = hive_database

    if hive2_compatible:
        with pytest.raises(ValueError, match=f"^Hive 2 cannot change namespace properties: {key}$"):
            catalog.update_namespace_properties("default", updates=updates)
        catalog._client.__enter__().alter_database.assert_not_called()
    else:
        catalog.update_namespace_properties("default", updates=updates)
        catalog._client.__enter__().alter_database.assert_called_once()


def test_update_namespace_properties_hive2_rejects_blank_comment(hive_database: HiveDatabase) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL, **{"hive.hive2-compatible": "true"})

    catalog._client = MagicMock()
    catalog._client.__enter__().get_database.return_value = hive_database

    with pytest.raises(ValueError, match=r"^Hive 2 cannot change namespace properties: comment$"):
        catalog.update_namespace_properties("default", updates={"comment": ""})
    catalog._client.__enter__().alter_database.assert_not_called()


def test_update_namespace_properties_hive2_allows_unchanged_comment_and_location(hive_database: HiveDatabase) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL, **{"hive.hive2-compatible": "true"})
    database = deepcopy(hive_database)
    database.description = "a comment"
    location = database.locationUri

    catalog._client = MagicMock()
    catalog._client.__enter__().get_database.return_value = database

    catalog.update_namespace_properties(
        "default", updates={"comment": "a comment", "location": location, "owner": "example-owner"}
    )

    catalog._client.__enter__().alter_database.assert_called_once()
    altered_database: HiveDatabase = catalog._client.__enter__().alter_database.call_args[0][1]
    assert altered_database.parameters["owner"] == "example-owner"
    assert altered_database.description == "a comment"
    assert altered_database.locationUri == location


def test_update_namespace_properties_hive2_rejects_changed_location_with_unchanged_comment(hive_database: HiveDatabase) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL, **{"hive.hive2-compatible": "true"})
    database = deepcopy(hive_database)
    database.description = "a comment"
    database.locationUri = "s3://warehouse/current"

    catalog._client = MagicMock()
    catalog._client.__enter__().get_database.return_value = database

    with pytest.raises(ValueError, match=r"^Hive 2 cannot change namespace properties: location$"):
        catalog.update_namespace_properties("default", updates={"comment": "a comment", "location": "s3://warehouse/new"})
    catalog._client.__enter__().alter_database.assert_not_called()


@pytest.mark.parametrize("removals", [set(), {"comment"}])
def test_update_namespace_properties_namespace_does_not_exists(removals: set[str]) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    catalog._client = MagicMock()
    catalog._client.__enter__().get_database.side_effect = NoSuchObjectException(message="does_not_exists")

    with pytest.raises(NoSuchNamespaceError) as exc_info:
        catalog.update_namespace_properties(("does_not_exists",), removals=removals, updates={})

    assert "Database does not exists: does_not_exists" in str(exc_info.value)
    catalog._client.__enter__().alter_database.assert_not_called()


def test_update_namespace_properties_overlap() -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)

    with pytest.raises(ValueError) as exc_info:
        catalog.update_namespace_properties(("table",), removals=set("a"), updates={"a": "b"})

    assert "Updates and deletes have an overlap: {'a'}" in str(exc_info.value)


def test_construct_hive_storage_descriptor_simple(table_schema_simple: Schema) -> None:
    descriptor = _construct_hive_storage_descriptor(table_schema_simple, "s3://")
    assert descriptor == StorageDescriptor(
        cols=[
            FieldSchema(name="foo", type="string", comment=None),
            FieldSchema(name="bar", type="int", comment=None),
            FieldSchema(name="baz", type="boolean", comment=None),
        ],
        location="s3://",
        inputFormat="org.apache.hadoop.mapred.FileInputFormat",
        outputFormat="org.apache.hadoop.mapred.FileOutputFormat",
        compressed=None,
        numBuckets=None,
        serdeInfo=SerDeInfo(
            name=None,
            serializationLib="org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
            parameters=None,
            description=None,
            serializerClass=None,
            deserializerClass=None,
            serdeType=None,
        ),
        bucketCols=None,
        sortCols=None,
        parameters=None,
        skewedInfo=None,
        storedAsSubDirectories=None,
    )


def test_construct_hive_storage_descriptor_nested(table_schema_nested: Schema) -> None:
    descriptor = _construct_hive_storage_descriptor(table_schema_nested, "s3://")
    assert descriptor == StorageDescriptor(
        cols=[
            FieldSchema(name="foo", type="string", comment=None),
            FieldSchema(name="bar", type="int", comment=None),
            FieldSchema(name="baz", type="boolean", comment=None),
            FieldSchema(name="qux", type="array<string>", comment=None),
            FieldSchema(name="quux", type="map<string,map<string,int>>", comment=None),
            FieldSchema(name="location", type="array<struct<latitude:float,longitude:float>>", comment=None),
            FieldSchema(name="person", type="struct<name:string,age:int>", comment=None),
        ],
        location="s3://",
        inputFormat="org.apache.hadoop.mapred.FileInputFormat",
        outputFormat="org.apache.hadoop.mapred.FileOutputFormat",
        compressed=None,
        numBuckets=None,
        serdeInfo=SerDeInfo(
            name=None,
            serializationLib="org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
            parameters=None,
            description=None,
            serializerClass=None,
            deserializerClass=None,
            serdeType=None,
        ),
        bucketCols=None,
        sortCols=None,
        parameters=None,
        skewedInfo=None,
        storedAsSubDirectories=None,
    )


def test_resolve_table_location_warehouse(hive_database: HiveDatabase) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, warehouse="/tmp/warehouse/", uri=HIVE_METASTORE_FAKE_URL)

    # Set this one to None, so we'll fall back to the properties
    hive_database.locationUri = None

    catalog._client = MagicMock()
    catalog._client.__enter__().get_database.return_value = hive_database

    location = catalog._resolve_table_location(None, "database", "table")
    assert location == "/tmp/warehouse/database.db/table"


def test_hive_wait_for_lock() -> None:
    lockid = 12345
    acquired = LockResponse(lockid=lockid, state=LockState.ACQUIRED)
    waiting = LockResponse(lockid=lockid, state=LockState.WAITING)
    prop = {
        "uri": HIVE_METASTORE_FAKE_URL,
        LOCK_CHECK_MIN_WAIT_TIME: 0.1,
        LOCK_CHECK_MAX_WAIT_TIME: 0.5,
        LOCK_CHECK_RETRIES: 5,
    }
    catalog = HiveCatalog(HIVE_CATALOG_NAME, **prop)  # type: ignore
    catalog._client = MagicMock()
    catalog._client.lock.return_value = LockResponse(lockid=lockid, state=LockState.WAITING)

    # lock will be acquired after 3 retries
    catalog._client.check_lock.side_effect = [waiting if i < 2 else acquired for i in range(10)]
    response: LockResponse = catalog._wait_for_lock("db", "tbl", lockid, catalog._client)
    assert response.state == LockState.ACQUIRED
    assert catalog._client.check_lock.call_count == 3

    # lock wait should exit with WaitingForLockException finally after enough retries
    catalog._client.check_lock.reset_mock()
    catalog._client.check_lock.side_effect = [waiting for _ in range(10)]
    with pytest.raises(WaitingForLockException):
        catalog._wait_for_lock("db", "tbl", lockid, catalog._client)
    assert catalog._client.check_lock.call_count == 5


def test_hive_unlock_failure_preserves_lock_timeout(
    table_schema_simple: Schema, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL, **{LOCK_CHECK_RETRIES: "1"})
    catalog._client = MagicMock()
    client = catalog._client.__enter__()
    client.get_table_req.side_effect = NoSuchObjectException(message="table not found")
    waiting = LockResponse(lockid=123, state=LockState.WAITING)
    client.lock.return_value = waiting
    client.check_lock.return_value = waiting
    client.unlock.side_effect = MetaException(message="unlock unavailable")

    transaction = catalog.create_table_transaction(("default", "lock_timeout"), table_schema_simple, location=tmp_path.as_uri())
    with pytest.raises(CommitFailedException, match="Failed to acquire lock"):
        transaction.commit_transaction()

    client.check_lock.assert_called_once()
    client.unlock.assert_called_once_with(UnlockRequest(lockid=123))
    client.create_table.assert_not_called()
    client.alter_table_with_environment_context.assert_not_called()
    assert "Failed to unlock Hive lock 123 for default.lock_timeout: MetaException(message='unlock unavailable')" in caplog.text


def test_hive_unlock_failure_preserves_commit_error(
    table_schema_simple: Schema, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)
    catalog._client = MagicMock()
    client = catalog._client.__enter__()
    client.get_table_req.side_effect = NoSuchObjectException(message="table not found")
    client.lock.return_value = LockResponse(lockid=123, state=LockState.ACQUIRED)
    create_error = AlreadyExistsException(message="concurrent table creation")
    client.create_table.side_effect = create_error
    client.unlock.side_effect = MetaException(message="unlock unavailable")

    transaction = catalog.create_table_transaction(("default", "commit_error"), table_schema_simple, location=tmp_path.as_uri())
    with pytest.raises(TableAlreadyExistsError) as exc_info:
        transaction.commit_transaction()

    assert exc_info.value.__cause__ is create_error
    client.create_table.assert_called_once()
    client.unlock.assert_called_once_with(UnlockRequest(lockid=123))
    assert "Failed to unlock Hive lock 123 for default.commit_error: MetaException(message='unlock unavailable')" in caplog.text


def test_hive_unlock_after_successful_commit(
    table_schema_simple: Schema, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    for table_name, unlock_error in (
        ("commit_control", None),
        ("commit_unlock_error", MetaException(message="unlock unavailable")),
    ):
        catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)
        catalog._client = MagicMock()
        client = catalog._client.__enter__()
        client.get_table_req.side_effect = NoSuchObjectException(message="table not found")
        client.lock.return_value = LockResponse(lockid=123, state=LockState.ACQUIRED)
        client.unlock.side_effect = unlock_error

        caplog.clear()
        identifier = ("default", table_name)
        transaction = catalog.create_table_transaction(identifier, table_schema_simple, location=(tmp_path / table_name).as_uri())
        assert transaction.commit_transaction().name() == identifier
        client.lock.assert_called_once()
        client.create_table.assert_called_once()
        client.unlock.assert_called_once_with(UnlockRequest(lockid=123))
        assert ("Failed to unlock Hive lock 123" in caplog.text) == (unlock_error is not None)


def _create_table_with_mocked_client(location: str) -> tuple[HiveCatalog, MagicMock, Table]:
    """Create a table in a catalog with a mocked client that keeps the Hive table, so that it can be altered and loaded again."""
    hive_tables: list[HiveTable] = []

    def get_table(_: GetTableRequest) -> GetTableResult:
        if not hive_tables:
            raise NoSuchObjectException(message="table not found")
        return GetTableResult(table=deepcopy(hive_tables[-1]))

    catalog = HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL)
    catalog._client = MagicMock()
    client = catalog._client.__enter__()
    client.create_table.side_effect = hive_tables.append
    client.alter_table_with_environment_context.side_effect = lambda new_tbl, **_: hive_tables.append(new_tbl)
    client.get_table_req.side_effect = get_table
    client.lock.return_value = client.check_lock.return_value = LockResponse(lockid=123, state=LockState.ACQUIRED)

    schema = Schema(NestedField(1, "x", LongType(), required=False))
    properties = {TableProperties.COMMIT_MIN_RETRY_WAIT_MS: "1"}
    return catalog, client, catalog.create_table("default.lock", schema, location=location, properties=properties)


def test_hive_commit_retries_when_lock_expired(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The metastore drops a lock without a heartbeat, so another writer can commit during a slow commit."""
    import pyarrow as pa

    catalog, client, table = _create_table_with_mocked_client(tmp_path.as_uri())
    other = catalog.load_table("default.lock")
    write_metadata = catalog._write_metadata

    def write_metadata_slowly(**kwargs: Any) -> None:
        monkeypatch.setattr(catalog, "_write_metadata", write_metadata)
        write_metadata(**kwargs)
        other.append(pa.table({"x": [1]}))
        client.check_lock.side_effect = [NoSuchLockException(message="No such lock lockid:123"), client.lock.return_value]

    monkeypatch.setattr(catalog, "_write_metadata", write_metadata_slowly)
    table.append(pa.table({"x": [2]}))

    # The commit of the other writer is kept
    assert sorted(catalog.load_table("default.lock").scan().to_arrow()["x"].to_pylist()) == [1, 2]


@pytest.mark.parametrize(
    "check_lock", [NoSuchLockException(message="No such lock lockid:123"), LockResponse(lockid=123, state=LockState.WAITING)]
)
def test_hive_commit_fails_without_active_lock(check_lock: LockResponse | Exception, tmp_path: Path) -> None:
    _, client, table = _create_table_with_mocked_client(tmp_path.as_uri())
    client.check_lock.side_effect = [check_lock]

    with pytest.raises(CommitFailedException, match=r"Lost the lock for default\.lock"):
        table.transaction().set_properties(a="b").commit_transaction()

    client.alter_table_with_environment_context.assert_not_called()
    client.unlock.assert_called_once_with(UnlockRequest(lockid=123))


def test_hive_lock_check_java_millisecond_properties() -> None:
    catalog = HiveCatalog(
        HIVE_CATALOG_NAME,
        uri=HIVE_METASTORE_FAKE_URL,
        **{
            LOCK_CHECK_MIN_WAIT_TIME_MS: "100",
            LOCK_CHECK_MAX_WAIT_TIME_MS: "500",
        },
    )

    assert catalog._lock_check_min_wait_time == 0.1
    assert catalog._lock_check_max_wait_time == 0.5


def test_hive_lock_check_native_properties_take_precedence() -> None:
    catalog = HiveCatalog(
        HIVE_CATALOG_NAME,
        uri=HIVE_METASTORE_FAKE_URL,
        **{
            LOCK_CHECK_MIN_WAIT_TIME: "1.5",
            LOCK_CHECK_MIN_WAIT_TIME_MS: "100",
            LOCK_CHECK_MAX_WAIT_TIME: "2.5",
            LOCK_CHECK_MAX_WAIT_TIME_MS: "500",
        },
    )

    assert catalog._lock_check_min_wait_time == 1.5
    assert catalog._lock_check_max_wait_time == 2.5


def test_hive_lock_check_retries_must_be_integer() -> None:
    with pytest.raises(ValueError, match=r"Could not parse table property lock-check-retries to an integer: 4.0"):
        HiveCatalog(HIVE_CATALOG_NAME, uri=HIVE_METASTORE_FAKE_URL, **{LOCK_CHECK_RETRIES: "4.0"})


def test_create_hive_client_success() -> None:
    properties = {"uri": "thrift://localhost:10000", "ugi": "user"}

    with patch("pyiceberg.catalog.hive._HiveClient", return_value=MagicMock()) as mock_hive_client:
        client = HiveCatalog._create_hive_client(properties)
        mock_hive_client.assert_called_once_with("thrift://localhost:10000", "user", False, "hive", None)
        assert client is not None


def test_create_hive_client_with_kerberos_success() -> None:
    properties = {
        "uri": "thrift://localhost:10000",
        "ugi": "user",
        HIVE_KERBEROS_AUTH: "true",
        HIVE_KERBEROS_SERVICE_NAME: "hiveuser",
    }
    with patch("pyiceberg.catalog.hive._HiveClient", return_value=MagicMock()) as mock_hive_client:
        client = HiveCatalog._create_hive_client(properties)
        mock_hive_client.assert_called_once_with("thrift://localhost:10000", "user", True, "hiveuser", None)
        assert client is not None


def test_create_hive_client_with_kerberos_service_host() -> None:
    properties = {
        "uri": "thrift://localhost:10000",
        "ugi": "user",
        HIVE_KERBEROS_AUTH: "true",
        HIVE_KERBEROS_SERVICE_NAME: "hiveuser",
        HIVE_KERBEROS_SERVICE_HOST: "hive-host.example.com",
    }
    with patch("pyiceberg.catalog.hive._HiveClient", return_value=MagicMock()) as mock_hive_client:
        client = HiveCatalog._create_hive_client(properties)
        mock_hive_client.assert_called_once_with("thrift://localhost:10000", "user", True, "hiveuser", "hive-host.example.com")
        assert client is not None


def test_create_hive_client_multiple_uris() -> None:
    properties = {"uri": "thrift://localhost:10000,thrift://localhost:10001", "ugi": "user"}

    with patch("pyiceberg.catalog.hive._HiveClient") as mock_hive_client:
        mock_hive_client.side_effect = [Exception("Connection failed"), MagicMock()]

        client = HiveCatalog._create_hive_client(properties)
        assert mock_hive_client.call_count == 2
        mock_hive_client.assert_has_calls(
            [
                call("thrift://localhost:10000", "user", False, "hive", None),
                call("thrift://localhost:10001", "user", False, "hive", None),
            ]
        )
        assert client is not None


@pytest.mark.parametrize("reachable_first", [True, False])
def test_create_hive_client_multiple_uris_skips_unreachable_uri(reachable_first: bool) -> None:
    # Port 0 means pick any available port.
    reachable = thrift.transport.TSocket.TServerSocket(port=0)
    reachable.listen()
    unreachable = thrift.transport.TSocket.TServerSocket(port=0)
    unreachable.listen()
    uris = [
        f"thrift://localhost:{reachable.handle.getsockname()[1]}",
        f"thrift://localhost:{unreachable.handle.getsockname()[1]}",
    ]
    unreachable.close()
    properties = {"uri": ",".join(uris if reachable_first else reversed(uris))}

    try:
        with HiveCatalog._create_hive_client(properties):
            pass
    finally:
        reachable.close()


def test_create_hive_client_failure() -> None:
    properties = {"uri": "thrift://localhost:10000,thrift://localhost:10001", "ugi": "user"}

    with patch("pyiceberg.catalog.hive._HiveClient", side_effect=Exception("Connection failed")) as mock_hive_client:
        with pytest.raises(Exception, match="Connection failed"):
            HiveCatalog._create_hive_client(properties)
        assert mock_hive_client.call_count == 2


@pytest.mark.parametrize(
    ("ugi", "expected"),
    [
        ("alice", ("alice", [])),
        ("alice:staff", ("alice", ["staff"])),
        ("alice:staff:dev", ("alice", ["staff", "dev"])),
        ("alice:", ("alice", [])),
        ("alice::dev", ("alice", ["dev"])),
    ],
)
def test_hive_client_set_ugi_with_group_names(ugi: str, expected: tuple[str, list[str]]) -> None:
    hive_client = _HiveClient(uri=HIVE_METASTORE_FAKE_URL, ugi=ugi)

    with patch("pyiceberg.catalog.hive.Client") as mock_client:
        hive_client._client()

    mock_client.return_value.set_ugi.assert_called_once_with(*expected)


@pytest.mark.parametrize("ugi", [None, ""])
def test_hive_client_without_ugi_does_not_call_set_ugi(ugi: str | None) -> None:
    hive_client = _HiveClient(uri=HIVE_METASTORE_FAKE_URL, ugi=ugi)

    with patch("pyiceberg.catalog.hive.Client") as mock_client:
        hive_client._client()

    mock_client.return_value.set_ugi.assert_not_called()


@pytest.mark.parametrize("ugi", [":staff", ":", "::dev"])
def test_hive_client_rejects_empty_user_name(ugi: str) -> None:
    with pytest.raises(ValueError, match="the user name must not be empty"):
        _HiveClient(uri=HIVE_METASTORE_FAKE_URL, ugi=ugi)


@pytest.mark.skipif(sys.platform == "win32", reason="Kerberos/puresasl not available on Windows")
def test_create_hive_client_with_kerberos(
    kerberized_hive_metastore_fake_url: str,
) -> None:
    properties = {
        "uri": kerberized_hive_metastore_fake_url,
        "ugi": "user",
        HIVE_KERBEROS_AUTH: "true",
    }
    client = HiveCatalog._create_hive_client(properties)
    assert client is not None


@pytest.mark.skipif(sys.platform == "win32", reason="Kerberos/puresasl not available on Windows")
def test_create_hive_client_with_kerberos_using_context_manager(
    kerberized_hive_metastore_fake_url: str,
) -> None:
    client = _HiveClient(
        uri=kerberized_hive_metastore_fake_url,
        kerberos_auth=True,
    )
    with (
        patch(
            "puresasl.mechanisms.kerberos.authGSSClientStep",
            return_value=None,
        ),
        patch(
            "puresasl.mechanisms.kerberos.authGSSClientResponse",
            return_value=base64.b64encode(b"Some Response"),
        ),
        patch(
            "puresasl.mechanisms.GSSAPIMechanism.complete",
            return_value=True,
        ),
    ):
        with client as open_client:
            assert open_client._iprot.trans.isOpen()

        assert not open_client._iprot.trans.isOpen()
        # Use the context manager a second time to see if
        # closing and re-opening work as expected.
        with client as open_client:
            assert open_client._iprot.trans.isOpen()


@pytest.mark.skipif(sys.platform == "win32", reason="Kerberos/puresasl not available on Windows")
def test_kerberized_client_uses_fresh_transport_on_reuse(
    kerberized_hive_metastore_fake_url: str,
) -> None:
    """Reusing the context manager must reinitialize the transport."""
    client = _HiveClient(
        uri=kerberized_hive_metastore_fake_url,
        kerberos_auth=True,
    )
    with (
        patch(
            "puresasl.mechanisms.kerberos.authGSSClientStep",
            return_value=None,
        ),
        patch(
            "puresasl.mechanisms.kerberos.authGSSClientResponse",
            return_value=base64.b64encode(b"Some Response"),
        ),
        patch(
            "puresasl.mechanisms.GSSAPIMechanism.complete",
            return_value=True,
        ),
    ):
        with client:
            first_transport_id = id(client._transport)

        with client:
            second_transport_id = id(client._transport)

        assert first_transport_id != second_transport_id


@pytest.mark.skipif(sys.platform == "win32", reason="Kerberos/puresasl not available on Windows")
def test_kerberized_client_falls_back_after_failed_handshake(
    kerberized_hive_metastore_fake_url: str,
) -> None:
    server = SaslServer(
        # Port 0 means pick any available port.
        socket=thrift.transport.TSocket.TServerSocket(port=0),
        # Always return a message with status 4 (ERROR).
        response=struct.pack(">BI", 4, 0),
    )
    server.start()
    client = HiveCatalog._create_hive_client(
        {"uri": f"thrift://localhost:{server.port},{kerberized_hive_metastore_fake_url}", HIVE_KERBEROS_AUTH: "true"}
    )
    assert isinstance(client, _FailoverHiveClient)
    with (
        patch(
            "puresasl.mechanisms.kerberos.authGSSClientStep",
            return_value=None,
        ),
        patch(
            "puresasl.mechanisms.kerberos.authGSSClientResponse",
            return_value=base64.b64encode(b"Some Response"),
        ),
        patch(
            "puresasl.mechanisms.GSSAPIMechanism.complete",
            return_value=True,
        ),
    ):
        try:
            for _ in range(2):
                with client:
                    pass
            assert not client._clients[0]._transport.isOpen()
        finally:
            server.close()


@pytest.mark.skipif(sys.platform == "win32", reason="Kerberos/puresasl not available on Windows")
def test_kerberized_client_uses_configured_service_host() -> None:
    """The SASL host must come from hive.kerberos-service-host, or the URI host when unset."""
    configured = _HiveClient(
        uri="thrift://metastore-lb:9083",
        kerberos_auth=True,
        kerberos_service_name="hive",
        kerberos_service_host="metastore-host",
    )
    assert configured._transport.sasl.host == "metastore-host"
    assert configured._transport.sasl.service == "hive"

    default = _HiveClient(
        uri="thrift://metastore-lb:9083",
        kerberos_auth=True,
        kerberos_service_name="hive",
    )
    assert default._transport.sasl.host == "metastore-lb"
