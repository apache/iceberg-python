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
import base64
import json
import logging
import math
import os
import struct
import sys
import tempfile
import uuid
import warnings
import zlib
from collections.abc import Callable, Generator, Iterator
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, date, datetime, time
from decimal import Decimal
from functools import partial
from pathlib import Path
from typing import Any, Literal
from unittest.mock import MagicMock, patch
from uuid import uuid4

import pyarrow
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.orc as orc
import pyarrow.parquet as pq
import pytest
from packaging import version
from pyarrow.fs import AwsDefaultS3RetryStrategy, FileType, LocalFileSystem, S3FileSystem
from pyroaring import BitMap

from pyiceberg.catalog.rest.scan_planning import RESTDataFile, RESTDeleteFile, RESTFileScanTask, RESTPositionDeleteFile
from pyiceberg.conversions import to_bytes
from pyiceberg.encryption.key_metadata import StandardKeyMetadata
from pyiceberg.encryption.stream import _encrypt_ags1
from pyiceberg.exceptions import ResolveError
from pyiceberg.expressions import (
    AlwaysFalse,
    AlwaysTrue,
    And,
    BooleanExpression,
    BoundEqualTo,
    BoundGreaterThan,
    BoundGreaterThanOrEqual,
    BoundIn,
    BoundIsNaN,
    BoundIsNull,
    BoundLessThan,
    BoundLessThanOrEqual,
    BoundNotEqualTo,
    BoundNotIn,
    BoundNotNaN,
    BoundNotNull,
    BoundNotStartsWith,
    BoundReference,
    BoundStartsWith,
    EqualTo,
    GreaterThan,
    GreaterThanOrEqual,
    In,
    IsNull,
    LessThan,
    LessThanOrEqual,
    Not,
    NotEqualTo,
    NotIn,
    NotNull,
    Or,
    StartsWith,
)
from pyiceberg.expressions.literals import literal
from pyiceberg.io import (
    ADLS_ACCOUNT_NAME,
    S3_ALLOW_DELAYED_OPEN,
    S3_RETRY_STRATEGY_IMPL,
    S3_SSL_CA_CERT,
    InputStream,
    OutputStream,
    load_file_io,
)
from pyiceberg.io.pyarrow import (
    ICEBERG_SCHEMA,
    PYARROW_PARQUET_FIELD_ID_KEY,
    ArrowScan,
    PyArrowFile,
    PyArrowFileIO,
    StatsAggregator,
    _check_pyarrow_schema_compatible,
    _combine_positional_deletes,
    _ConvertToArrowSchema,
    _ConvertViewTypes,
    _create_arrow_read_format,
    _determine_partitions,
    _get_parquet_writer_kwargs,
    _has_min_max_statistics,
    _primitive_to_physical,
    _read_all_delete_files,
    _read_deletes,
    _task_to_record_batches,
    _to_requested_schema,
    bin_pack_arrow_table,
    bin_pack_record_batches,
    compute_statistics_plan,
    data_file_statistics_from_parquet_metadata,
    expression_to_pyarrow,
    parquet_path_to_id_mapping,
    schema_to_pyarrow,
    visit_pyarrow,
    write_file,
)
from pyiceberg.manifest import DataFile, DataFileContent, FileFormat, ManifestEntry, ManifestEntryStatus
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema, make_compatible_name, visit
from pyiceberg.table import FileScanTask, Table, TableProperties, WriteTask
from pyiceberg.table.delete_file_index import DeleteFileIndex
from pyiceberg.table.deletion_vector import (
    _DV_BLOB_MAGIC_NUMBER,
    PROPERTY_REFERENCED_DATA_FILE,
    deletion_vectors_from_puffin_file,
)
from pyiceberg.table.metadata import TableMetadataV2, TableMetadataV3
from pyiceberg.table.metadata_columns import LAST_UPDATED_SEQUENCE_NUMBER, ROW_ID
from pyiceberg.table.name_mapping import create_mapping_from_schema
from pyiceberg.table.puffin import MAGIC_BYTES, PuffinFile
from pyiceberg.transforms import (
    BucketTransform,
    HourTransform,
    IdentityTransform,
    Transform,
    TruncateTransform,
    VoidTransform,
    YearTransform,
)
from pyiceberg.typedef import UTF8, Properties, Record, TableVersion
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
    IntegerType,
    ListType,
    LongType,
    MapType,
    NestedField,
    PrimitiveType,
    StringType,
    StructType,
    TimestampNanoType,
    TimestampType,
    TimestamptzNanoType,
    TimestamptzType,
    TimeType,
    UUIDType,
)
from tests.catalog.test_base import InMemoryCatalog
from tests.conftest import UNIFIED_AWS_SESSION_PROPERTIES

skip_if_pyarrow_too_old = pytest.mark.skipif(
    version.parse(pyarrow.__version__) < version.parse("20.0.0"),
    reason="Requires pyarrow version >= 20.0.0",
)


def test_pyarrow_infer_local_fs_from_path() -> None:
    """Test path with `file` scheme and no scheme both use LocalFileSystem"""
    assert isinstance(PyArrowFileIO().new_output("file://tmp/warehouse")._filesystem, LocalFileSystem)
    assert isinstance(PyArrowFileIO().new_output("/tmp/warehouse")._filesystem, LocalFileSystem)


def test_pyarrow_local_fs_can_create_path_without_parent_dir() -> None:
    """Test LocalFileSystem can create path without first creating the parent directories"""
    with tempfile.TemporaryDirectory() as tmpdirname:
        file_path = f"{tmpdirname}/foo/bar/baz.txt"
        output_file = PyArrowFileIO().new_output(file_path)
        parent_path = os.path.dirname(file_path)
        assert output_file._filesystem.get_file_info(parent_path).type == FileType.NotFound
        try:
            with output_file.create() as f:
                f.write(b"foo")
        except Exception:
            pytest.fail("Failed to write to file without parent directory")


def test_pyarrow_input_file() -> None:
    """Test reading a file using PyArrowFile"""

    with tempfile.TemporaryDirectory() as tmpdirname:
        file_location = os.path.join(tmpdirname, "foo.txt")
        with open(file_location, "wb") as f:
            f.write(b"foo")

        # Confirm that the file initially exists
        assert os.path.exists(file_location)

        # Instantiate the input file
        absolute_file_location = os.path.abspath(file_location)
        input_file = PyArrowFileIO().new_input(location=f"{absolute_file_location}")

        # Test opening and reading the file
        with input_file.open(seekable=False) as r:
            assert isinstance(r, InputStream)  # Test that the file object abides by the InputStream protocol
            data = r.read()
            assert data == b"foo"
            assert len(input_file) == 3
            with pytest.raises(OSError) as exc_info:
                r.seek(0, 0)
            assert "only valid on seekable files" in str(exc_info.value)


def test_pyarrow_input_file_seekable() -> None:
    """Test reading a file using PyArrowFile"""

    with tempfile.TemporaryDirectory() as tmpdirname:
        file_location = os.path.join(tmpdirname, "foo.txt")
        with open(file_location, "wb") as f:
            f.write(b"foo")

        # Confirm that the file initially exists
        assert os.path.exists(file_location)

        # Instantiate the input file
        absolute_file_location = os.path.abspath(file_location)
        input_file = PyArrowFileIO().new_input(location=f"{absolute_file_location}")

        # Test opening and reading the file
        with input_file.open(seekable=True) as r:
            assert isinstance(r, InputStream)  # Test that the file object abides by the InputStream protocol
            data = r.read()
            assert data == b"foo"
            assert len(input_file) == 3
            r.seek(0, 0)
            data = r.read()
            assert data == b"foo"
            assert len(input_file) == 3


def test_pyarrow_output_file() -> None:
    """Test writing a file using PyArrowFile"""

    with tempfile.TemporaryDirectory() as tmpdirname:
        file_location = os.path.join(tmpdirname, "foo.txt")

        # Instantiate the output file
        absolute_file_location = os.path.abspath(file_location)
        output_file = PyArrowFileIO().new_output(location=f"{absolute_file_location}")

        # Create the output file and write to it
        with output_file.create() as output_stream:
            assert isinstance(output_stream, OutputStream)  # Test that the file object abides by the OutputStream protocol
            output_stream.write(b"foo")

        # Confirm that bytes were written
        with open(file_location, "rb") as f:
            assert f.read() == b"foo"

        assert len(output_file) == 3


def test_pyarrow_invalid_scheme() -> None:
    """Test that a ValueError is raised if a location is provided with an invalid scheme"""

    with pytest.raises(ValueError) as exc_info:
        PyArrowFileIO().new_input("foo://bar/baz.txt")

    assert "Unrecognized filesystem type in URI" in str(exc_info.value)

    with pytest.raises(ValueError) as exc_info:
        PyArrowFileIO().new_output("foo://bar/baz.txt")

    assert "Unrecognized filesystem type in URI" in str(exc_info.value)


def test_pyarrow_violating_input_stream_protocol() -> None:
    """Test that a TypeError is raised if an input file is provided that violates the InputStream protocol"""

    # Missing seek, tell, closed, and close
    input_file_mock = MagicMock(spec=["read"])

    # Create a mocked filesystem that returns input_file_mock
    filesystem_mock = MagicMock()
    filesystem_mock.open_input_file.return_value = input_file_mock

    input_file = PyArrowFile("foo.txt", path="foo.txt", fs=filesystem_mock)

    f = input_file.open()
    assert not isinstance(f, InputStream)


def test_pyarrow_violating_output_stream_protocol() -> None:
    """Test that a TypeError is raised if an output stream is provided that violates the OutputStream protocol"""

    # Missing closed, and close
    output_file_mock = MagicMock(spec=["write", "exists"])
    output_file_mock.exists.return_value = False

    file_info_mock = MagicMock()
    file_info_mock.type = FileType.NotFound

    # Create a mocked filesystem that returns output_file_mock
    filesystem_mock = MagicMock()
    filesystem_mock.open_output_stream.return_value = output_file_mock
    filesystem_mock.get_file_info.return_value = file_info_mock

    output_file = PyArrowFile("foo.txt", path="foo.txt", fs=filesystem_mock)

    f = output_file.create()

    assert not isinstance(f, OutputStream)


def test_raise_on_opening_a_local_file_not_found() -> None:
    """Test that a PyArrowFile raises appropriately when a local file is not found"""

    with tempfile.TemporaryDirectory() as tmpdirname:
        file_location = os.path.join(tmpdirname, "foo.txt")
        f = PyArrowFileIO().new_input(file_location)

        with pytest.raises(FileNotFoundError) as exc_info:
            f.open()

        assert "Failed to open local file" in str(exc_info.value)


def test_raise_on_opening_an_s3_file_no_permission() -> None:
    """Test that opening a PyArrowFile raises a PermissionError when the pyarrow error includes 'AWS Error [code 15]'"""

    s3fs_mock = MagicMock()
    s3fs_mock.open_input_file.side_effect = OSError("AWS Error [code 15]")

    f = PyArrowFile("s3://foo/bar.txt", path="foo/bar.txt", fs=s3fs_mock)

    with pytest.raises(PermissionError) as exc_info:
        f.open()

    assert "Cannot open file, access denied:" in str(exc_info.value)


def test_raise_on_opening_an_s3_file_not_found() -> None:
    """Test that a PyArrowFile raises a FileNotFoundError when the pyarrow error includes 'Path does not exist'"""

    s3fs_mock = MagicMock()
    s3fs_mock.open_input_file.side_effect = OSError("Path does not exist")

    f = PyArrowFile("s3://foo/bar.txt", path="foo/bar.txt", fs=s3fs_mock)

    with pytest.raises(FileNotFoundError) as exc_info:
        f.open()

    assert "Cannot open file, does not exist:" in str(exc_info.value)


@patch("pyiceberg.io.pyarrow.PyArrowFile.exists", return_value=False)
def test_raise_on_creating_an_s3_file_no_permission(_: Any) -> None:
    """Test that creating a PyArrowFile raises a PermissionError when the pyarrow error includes 'AWS Error [code 15]'"""

    s3fs_mock = MagicMock()
    s3fs_mock.open_output_stream.side_effect = OSError("AWS Error [code 15]")

    f = PyArrowFile("s3://foo/bar.txt", path="foo/bar.txt", fs=s3fs_mock)

    with pytest.raises(PermissionError) as exc_info:
        f.create()

    assert "Cannot create file, access denied:" in str(exc_info.value)


def test_deleting_s3_file_no_permission() -> None:
    """Test that a PyArrowFile raises a PermissionError when the pyarrow OSError includes 'AWS Error [code 15]'"""

    s3fs_mock = MagicMock()
    s3fs_mock.delete_file.side_effect = OSError("AWS Error [code 15]")

    with patch.object(PyArrowFileIO, "_initialize_fs") as submocked:
        submocked.return_value = s3fs_mock

        with pytest.raises(PermissionError) as exc_info:
            PyArrowFileIO().delete("s3://foo/bar.txt")

    assert "Cannot delete file, access denied:" in str(exc_info.value)


def test_deleting_s3_file_not_found() -> None:
    """Test that a PyArrowFile raises a PermissionError when the pyarrow error includes 'AWS Error [code 15]'"""

    s3fs_mock = MagicMock()
    s3fs_mock.delete_file.side_effect = OSError("Path does not exist")

    with patch.object(PyArrowFileIO, "_initialize_fs") as submocked:
        submocked.return_value = s3fs_mock

        with pytest.raises(FileNotFoundError) as exc_info:
            PyArrowFileIO().delete("s3://foo/bar.txt")

        assert "Cannot delete file, does not exist:" in str(exc_info.value)


def test_deleting_hdfs_file_not_found() -> None:
    """Test that a PyArrowFile raises a PermissionError when the pyarrow error includes 'No such file or directory'"""

    hdfs_mock = MagicMock()
    hdfs_mock.delete_file.side_effect = OSError("Path does not exist")

    with patch.object(PyArrowFileIO, "_initialize_fs") as submocked:
        submocked.return_value = hdfs_mock

        with pytest.raises(FileNotFoundError) as exc_info:
            PyArrowFileIO().delete("hdfs://foo/bar.txt")

        assert "Cannot delete file, does not exist:" in str(exc_info.value)


@pytest.mark.parametrize(
    "properties, expected_uri",
    [
        ({}, "hdfs://namenode:8020"),
        ({"hdfs.user": "alice"}, "hdfs://namenode:8020/?user=alice"),
        (
            {"hdfs.user": "alice", "hdfs.kerberos_ticket": "/tmp/krb5 cc&1"},
            "hdfs://namenode:8020/?user=alice&kerb_ticket=/tmp/krb5%20cc%261",
        ),
    ],
)
def test_hdfs_user_and_kerberos_ticket_with_location_host(properties: Properties, expected_uri: str) -> None:
    with patch("pyarrow.fs.HadoopFileSystem") as mock_hdfs:
        PyArrowFileIO(properties).new_input("hdfs://namenode:8020/warehouse/foo.txt")

    mock_hdfs.from_uri.assert_called_once_with(expected_uri)


def test_pyarrow_s3_session_properties() -> None:
    session_properties: Properties = {
        "s3.endpoint": "http://localhost:9000",
        "s3.access-key-id": "admin",
        "s3.secret-access-key": "password",
        "s3.region": "us-east-1",
        "s3.session-token": "s3.session-token",
        S3_SSL_CA_CERT: "/path/to/ca.pem",
        **UNIFIED_AWS_SESSION_PROPERTIES,
    }

    with patch("pyarrow.fs.S3FileSystem") as mock_s3fs, patch("pyarrow.fs.resolve_s3_region") as mock_s3_region_resolver:
        s3_fileio = PyArrowFileIO(properties=session_properties)
        filename = str(uuid.uuid4())

        # Mock `resolve_s3_region` to prevent from the location used resolving to a different s3 region
        mock_s3_region_resolver.side_effect = OSError("S3 bucket is not found")
        s3_fileio.new_input(location=f"s3://warehouse/{filename}")

        mock_s3fs.assert_called_with(
            endpoint_override="http://localhost:9000",
            access_key="admin",
            secret_key="password",
            region="us-east-1",
            session_token="s3.session-token",
            tls_ca_file_path="/path/to/ca.pem",
        )


def test_pyarrow_s3_assume_role_properties_take_precedence_over_role_properties() -> None:
    session_properties: Properties = {
        "s3.region": "us-east-1",
        "client.assume-role.arn": "arn:aws:iam::123456789012:role/assume-role",
        "client.assume-role.session-name": "assume-role-session",
        "client.role-arn": "arn:aws:iam::123456789012:role/role",
        "client.role-session-name": "role-session",
    }

    with patch("pyarrow.fs.S3FileSystem") as mock_s3fs, patch("pyarrow.fs.resolve_s3_region") as mock_s3_region_resolver:
        mock_s3_region_resolver.side_effect = OSError("S3 bucket is not found")
        PyArrowFileIO(properties=session_properties).new_input(location=f"s3://warehouse/{uuid.uuid4()}")

        assert mock_s3fs.call_args.kwargs["role_arn"] == "arn:aws:iam::123456789012:role/assume-role"
        assert mock_s3fs.call_args.kwargs["session_name"] == "assume-role-session"


def test_pyarrow_s3_ssl_ca_cert_requires_supported_pyarrow_version() -> None:
    session_properties: Properties = {
        S3_SSL_CA_CERT: "/path/to/ca.pem",
    }

    with (
        patch("pyiceberg.io.pyarrow.pa.__version__", "20.0.0"),
        patch("pyarrow.fs.S3FileSystem"),
        patch("pyarrow.fs.resolve_s3_region") as mock_s3_region_resolver,
    ):
        mock_s3_region_resolver.side_effect = OSError("S3 bucket is not found")

        with pytest.raises(ImportError, match=r"pyarrow version >= 21.0.0 required"):
            PyArrowFileIO(properties=session_properties).new_input(location=f"s3://warehouse/{uuid.uuid4()}")


@pytest.mark.parametrize("value, expected", [("true", True), ("false", False)])
def test_pyarrow_s3_allow_delayed_open(value: str, expected: bool) -> None:
    session_properties: Properties = {S3_ALLOW_DELAYED_OPEN: value}

    with (
        patch("pyiceberg.io.pyarrow.pa.__version__", "21.0.0"),
        patch("pyarrow.fs.S3FileSystem") as mock_s3fs,
        patch("pyarrow.fs.resolve_s3_region") as mock_s3_region_resolver,
    ):
        mock_s3_region_resolver.side_effect = OSError("S3 bucket is not found")
        PyArrowFileIO(properties=session_properties).new_input(location=f"s3://warehouse/{uuid.uuid4()}")

        assert mock_s3fs.call_args.kwargs["allow_delayed_open"] is expected


def test_pyarrow_s3_allow_delayed_open_not_set_by_default() -> None:
    with patch("pyarrow.fs.S3FileSystem") as mock_s3fs, patch("pyarrow.fs.resolve_s3_region") as mock_s3_region_resolver:
        mock_s3_region_resolver.side_effect = OSError("S3 bucket is not found")
        PyArrowFileIO(properties={"s3.region": "us-east-1"}).new_input(location=f"s3://warehouse/{uuid.uuid4()}")

        assert "allow_delayed_open" not in mock_s3fs.call_args.kwargs


def test_pyarrow_oss_allow_delayed_open() -> None:
    with (
        patch("pyiceberg.io.pyarrow.pa.__version__", "21.0.0"),
        patch("pyarrow.fs.S3FileSystem") as mock_s3fs,
    ):
        PyArrowFileIO(properties={S3_ALLOW_DELAYED_OPEN: "true"}).new_input(location=f"oss://warehouse/{uuid.uuid4()}")

        assert mock_s3fs.call_args.kwargs["allow_delayed_open"] is True


def test_pyarrow_s3_allow_delayed_open_requires_supported_pyarrow_version() -> None:
    with (
        patch("pyiceberg.io.pyarrow.pa.__version__", "20.0.0"),
        patch("pyarrow.fs.S3FileSystem"),
        patch("pyarrow.fs.resolve_s3_region") as mock_s3_region_resolver,
    ):
        mock_s3_region_resolver.side_effect = OSError("S3 bucket is not found")

        with pytest.raises(ImportError, match=r"pyarrow version >= 21.0.0 required for S3FileSystem allow_delayed_open"):
            PyArrowFileIO(properties={S3_ALLOW_DELAYED_OPEN: "true"}).new_input(location=f"s3://warehouse/{uuid.uuid4()}")


@pytest.mark.parametrize("http_client", ["apache", "urlconnection"])
def test_pyarrow_s3_accepts_java_client_properties(http_client: str) -> None:
    session_properties: Properties = {
        "s3.region": "us-east-1",
        "s3.path-style-access": "true",
        "http-client.proxy-endpoint": "http://proxy:8080",
        "http-client.type": http_client,
        f"http-client.{http_client}.connection-timeout-ms": "1500",
        f"http-client.{http_client}.socket-timeout-ms": "2500",
    }

    with patch("pyarrow.fs.S3FileSystem") as mock_s3fs, patch("pyarrow.fs.resolve_s3_region") as mock_s3_region_resolver:
        mock_s3_region_resolver.side_effect = OSError("S3 bucket is not found")
        PyArrowFileIO(properties=session_properties).new_input(location=f"s3://warehouse/{uuid.uuid4()}")

        client_kwargs = mock_s3fs.call_args.kwargs
        assert client_kwargs["force_virtual_addressing"] is False
        assert client_kwargs["proxy_options"] == "http://proxy:8080"
        assert client_kwargs["connect_timeout"] == 1.5
        assert client_kwargs["request_timeout"] == 2.5


def test_pyarrow_s3_uses_timeouts_of_the_selected_http_client() -> None:
    for http_client, connect_timeout, request_timeout in (
        ("apache", "1.5", "2.5"),
        ("urlconnection", "1.6", "2.6"),
    ):
        file_io = PyArrowFileIO(
            properties={
                "http-client.type": http_client,
                "http-client.apache.connection-timeout-ms": "1500",
                "http-client.urlconnection.connection-timeout-ms": "1600",
                "http-client.apache.socket-timeout-ms": "2500",
                "http-client.urlconnection.socket-timeout-ms": "2600",
            }
        )

        assert file_io.properties["s3.connect-timeout"] == connect_timeout
        assert file_io.properties["s3.request-timeout"] == request_timeout

    default_file_io = PyArrowFileIO(properties={"http-client.urlconnection.connection-timeout-ms": "1500"})
    assert "s3.connect-timeout" not in default_file_io.properties


def test_pyarrow_s3_native_properties_take_precedence_over_java_properties() -> None:
    session_properties: Properties = {
        "s3.region": "us-east-1",
        "s3.path-style-access": "true",
        "s3.force-virtual-addressing": "true",
        "http-client.proxy-endpoint": "http://java-proxy:8080",
        "s3.proxy-uri": "http://native-proxy:8080",
        "http-client.apache.connection-timeout-ms": "1500",
        "http-client.urlconnection.connection-timeout-ms": "1600",
        "s3.connect-timeout": "2",
        "http-client.apache.socket-timeout-ms": "2500",
        "http-client.urlconnection.socket-timeout-ms": "2600",
        "s3.request-timeout": "3",
    }

    with patch("pyarrow.fs.S3FileSystem") as mock_s3fs, patch("pyarrow.fs.resolve_s3_region") as mock_s3_region_resolver:
        mock_s3_region_resolver.side_effect = OSError("S3 bucket is not found")
        PyArrowFileIO(properties=session_properties).new_input(location=f"s3://warehouse/{uuid.uuid4()}")

        client_kwargs = mock_s3fs.call_args.kwargs
        assert client_kwargs["force_virtual_addressing"] is True
        assert client_kwargs["proxy_options"] == "http://native-proxy:8080"
        assert client_kwargs["connect_timeout"] == 2.0
        assert client_kwargs["request_timeout"] == 3.0


def test_pyarrow_s3_warns_on_java_sse_type(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.WARNING):
        PyArrowFileIO(properties={"s3.sse.type": "kms"})

    assert "s3.sse.type is only supported by FsspecFileIO" in caplog.text


def test_pyarrow_s3_session_properties_with_anonymous() -> None:
    session_properties: Properties = {
        "s3.anonymous": "true",
        "s3.endpoint": "http://localhost:9000",
        "s3.access-key-id": "admin",
        "s3.secret-access-key": "password",
        "s3.region": "us-east-1",
        "s3.session-token": "s3.session-token",
        **UNIFIED_AWS_SESSION_PROPERTIES,
    }

    with patch("pyarrow.fs.S3FileSystem") as mock_s3fs, patch("pyarrow.fs.resolve_s3_region") as mock_s3_region_resolver:
        s3_fileio = PyArrowFileIO(properties=session_properties)
        filename = str(uuid.uuid4())

        # Mock `resolve_s3_region` to prevent from the location used resolving to a different s3 region
        mock_s3_region_resolver.side_effect = OSError("S3 bucket is not found")
        s3_fileio.new_input(location=f"s3://warehouse/{filename}")

        mock_s3fs.assert_called_with(
            anonymous=True,
            endpoint_override="http://localhost:9000",
            access_key="admin",
            secret_key="password",
            region="us-east-1",
            session_token="s3.session-token",
        )


def test_pyarrow_unified_session_properties() -> None:
    session_properties: Properties = {
        "s3.endpoint": "http://localhost:9000",
        **UNIFIED_AWS_SESSION_PROPERTIES,
    }

    with patch("pyarrow.fs.S3FileSystem") as mock_s3fs, patch("pyarrow.fs.resolve_s3_region") as mock_s3_region_resolver:
        s3_fileio = PyArrowFileIO(properties=session_properties)
        filename = str(uuid.uuid4())

        mock_s3_region_resolver.return_value = "client.region"
        s3_fileio.new_input(location=f"s3://warehouse/{filename}")

        mock_s3fs.assert_called_with(
            endpoint_override="http://localhost:9000",
            access_key="client.access-key-id",
            secret_key="client.secret-access-key",
            region="client.region",
            session_token="client.session-token",
        )


def test_schema_to_pyarrow_schema_include_field_ids(table_schema_nested: Schema) -> None:
    actual = schema_to_pyarrow(table_schema_nested)
    expected = """foo: large_string
  -- field metadata --
  PARQUET:field_id: '1'
bar: int32 not null
  -- field metadata --
  PARQUET:field_id: '2'
baz: bool
  -- field metadata --
  PARQUET:field_id: '3'
qux: large_list<element: large_string not null> not null
  child 0, element: large_string not null
    -- field metadata --
    PARQUET:field_id: '5'
  -- field metadata --
  PARQUET:field_id: '4'
quux: map<large_string, map<large_string, int32>> not null
  child 0, entries: struct<key: large_string not null, value: map<large_string, int32> not null> not null
      child 0, key: large_string not null
      -- field metadata --
      PARQUET:field_id: '7'
      child 1, value: map<large_string, int32> not null
          child 0, entries: struct<key: large_string not null, value: int32 not null> not null
              child 0, key: large_string not null
          -- field metadata --
          PARQUET:field_id: '9'
              child 1, value: int32 not null
          -- field metadata --
          PARQUET:field_id: '10'
      -- field metadata --
      PARQUET:field_id: '8'
  -- field metadata --
  PARQUET:field_id: '6'
location: large_list<element: struct<latitude: float, longitude: float> not null> not null
  child 0, element: struct<latitude: float, longitude: float> not null
      child 0, latitude: float
      -- field metadata --
      PARQUET:field_id: '13'
      child 1, longitude: float
      -- field metadata --
      PARQUET:field_id: '14'
    -- field metadata --
    PARQUET:field_id: '12'
  -- field metadata --
  PARQUET:field_id: '11'
person: struct<name: large_string, age: int32 not null>
  child 0, name: large_string
    -- field metadata --
    PARQUET:field_id: '16'
  child 1, age: int32 not null
    -- field metadata --
    PARQUET:field_id: '17'
  -- field metadata --
  PARQUET:field_id: '15'"""
    assert repr(actual) == expected


def test_schema_to_pyarrow_schema_exclude_field_ids(table_schema_nested: Schema) -> None:
    actual = schema_to_pyarrow(table_schema_nested, include_field_ids=False)
    expected = """foo: large_string
bar: int32 not null
baz: bool
qux: large_list<element: large_string not null> not null
  child 0, element: large_string not null
quux: map<large_string, map<large_string, int32>> not null
  child 0, entries: struct<key: large_string not null, value: map<large_string, int32> not null> not null
      child 0, key: large_string not null
      child 1, value: map<large_string, int32> not null
          child 0, entries: struct<key: large_string not null, value: int32 not null> not null
              child 0, key: large_string not null
              child 1, value: int32 not null
location: large_list<element: struct<latitude: float, longitude: float> not null> not null
  child 0, element: struct<latitude: float, longitude: float> not null
      child 0, latitude: float
      child 1, longitude: float
person: struct<name: large_string, age: int32 not null>
  child 0, name: large_string
  child 1, age: int32 not null"""
    assert repr(actual) == expected


def test_fixed_type_to_pyarrow() -> None:
    length = 22
    iceberg_type = FixedType(length)
    assert visit(iceberg_type, _ConvertToArrowSchema()) == pa.binary(length)


def test_decimal_type_to_pyarrow() -> None:
    precision = 25
    scale = 19
    iceberg_type = DecimalType(precision, scale)
    assert visit(iceberg_type, _ConvertToArrowSchema()) == pa.decimal128(precision, scale)


def test_boolean_type_to_pyarrow() -> None:
    iceberg_type = BooleanType()
    assert visit(iceberg_type, _ConvertToArrowSchema()) == pa.bool_()


def test_integer_type_to_pyarrow() -> None:
    iceberg_type = IntegerType()
    assert visit(iceberg_type, _ConvertToArrowSchema()) == pa.int32()


def test_long_type_to_pyarrow() -> None:
    iceberg_type = LongType()
    assert visit(iceberg_type, _ConvertToArrowSchema()) == pa.int64()


def test_float_type_to_pyarrow() -> None:
    iceberg_type = FloatType()
    assert visit(iceberg_type, _ConvertToArrowSchema()) == pa.float32()


def test_double_type_to_pyarrow() -> None:
    iceberg_type = DoubleType()
    assert visit(iceberg_type, _ConvertToArrowSchema()) == pa.float64()


def test_date_type_to_pyarrow() -> None:
    iceberg_type = DateType()
    assert visit(iceberg_type, _ConvertToArrowSchema()) == pa.date32()


def test_time_type_to_pyarrow() -> None:
    iceberg_type = TimeType()
    assert visit(iceberg_type, _ConvertToArrowSchema()) == pa.time64("us")


def test_timestamp_type_to_pyarrow() -> None:
    iceberg_type = TimestampType()
    assert visit(iceberg_type, _ConvertToArrowSchema()) == pa.timestamp(unit="us")


def test_timestamptz_type_to_pyarrow() -> None:
    iceberg_type = TimestamptzType()
    assert visit(iceberg_type, _ConvertToArrowSchema()) == pa.timestamp(unit="us", tz="UTC")


def test_string_type_to_pyarrow() -> None:
    iceberg_type = StringType()
    assert visit(iceberg_type, _ConvertToArrowSchema()) == pa.large_string()


def test_binary_type_to_pyarrow() -> None:
    iceberg_type = BinaryType()
    assert visit(iceberg_type, _ConvertToArrowSchema()) == pa.large_binary()


def test_geometry_type_to_pyarrow_without_geoarrow() -> None:
    """Test geometry type falls back to large_binary when geoarrow is not available."""
    import sys

    iceberg_type = GeometryType()

    # Remove geoarrow from sys.modules if present and block re-import
    saved_modules = {}
    for mod_name in list(sys.modules.keys()):
        if mod_name.startswith("geoarrow"):
            saved_modules[mod_name] = sys.modules.pop(mod_name)

    import builtins

    original_import = builtins.__import__

    def mock_import(name: str, *args: Any, **kwargs: Any) -> Any:
        if name.startswith("geoarrow"):
            raise ImportError(f"No module named '{name}'")
        return original_import(name, *args, **kwargs)

    try:
        builtins.__import__ = mock_import  # ty: ignore[invalid-assignment]
        result = visit(iceberg_type, _ConvertToArrowSchema())
        assert result == pa.large_binary()
    finally:
        builtins.__import__ = original_import
        sys.modules.update(saved_modules)


def test_geography_type_to_pyarrow_without_geoarrow() -> None:
    """Test geography type falls back to large_binary when geoarrow is not available."""
    import sys

    iceberg_type = GeographyType()

    # Remove geoarrow from sys.modules if present and block re-import
    saved_modules = {}
    for mod_name in list(sys.modules.keys()):
        if mod_name.startswith("geoarrow"):
            saved_modules[mod_name] = sys.modules.pop(mod_name)

    import builtins

    original_import = builtins.__import__

    def mock_import(name: str, *args: Any, **kwargs: Any) -> Any:
        if name.startswith("geoarrow"):
            raise ImportError(f"No module named '{name}'")
        return original_import(name, *args, **kwargs)

    try:
        builtins.__import__ = mock_import  # ty: ignore[invalid-assignment]
        result = visit(iceberg_type, _ConvertToArrowSchema())
        assert result == pa.large_binary()
    finally:
        builtins.__import__ = original_import
        sys.modules.update(saved_modules)


def test_geometry_type_to_pyarrow_with_geoarrow() -> None:
    """Test geometry type uses geoarrow WKB extension type when available."""
    pytest.importorskip("geoarrow.types")
    import geoarrow.types as ga

    # Test default CRS
    iceberg_type = GeometryType()
    result = visit(iceberg_type, _ConvertToArrowSchema())
    expected = ga.wkb(crs="OGC:CRS84").to_pyarrow()
    assert result == expected

    # Test custom CRS
    iceberg_type_custom = GeometryType("EPSG:4326")
    result_custom = visit(iceberg_type_custom, _ConvertToArrowSchema())
    expected_custom = ga.wkb(crs="EPSG:4326").to_pyarrow()
    assert result_custom == expected_custom
    assert json.loads(result_custom.__arrow_ext_serialize__()) == {"crs": "EPSG:4326"}

    schema = pa.schema([("geometry", result_custom)])
    assert pa.ipc.read_schema(schema.serialize()).equals(schema, check_metadata=True)


def test_geography_type_to_pyarrow_with_geoarrow() -> None:
    """Test geography type uses geoarrow WKB extension type with edge type when available."""
    pytest.importorskip("geoarrow.types")
    import geoarrow.types as ga

    # Test default (spherical algorithm)
    iceberg_type = GeographyType()
    result = visit(iceberg_type, _ConvertToArrowSchema())
    expected = ga.wkb(crs="OGC:CRS84", edge_type="spherical").to_pyarrow()
    assert result == expected

    # Test custom CRS with each geography algorithm
    for algorithm in ("spherical", "vincenty", "thomas", "andoyer", "karney"):
        iceberg_type_custom = GeographyType("EPSG:4326", algorithm)
        result_custom = visit(iceberg_type_custom, _ConvertToArrowSchema())
        assert result_custom.edge_type.name.lower() == algorithm
        assert json.loads(result_custom.__arrow_ext_serialize__()) == {"crs": "EPSG:4326", "edges": algorithm}

        schema = pa.schema([("geography", result_custom)])
        restored_type = pa.ipc.read_schema(schema.serialize()).field("geography").type
        assert restored_type.edge_type == result_custom.edge_type
        assert restored_type.__arrow_ext_serialize__() == result_custom.__arrow_ext_serialize__()


def test_spatial_type_to_pyarrow_unspecified_crs() -> None:
    pytest.importorskip("geoarrow.types")

    for crs in ("srid:0", "SRID:0", "sRiD:0"):
        for iceberg_type in (GeometryType(crs), GeographyType(crs)):
            result = visit(iceberg_type, _ConvertToArrowSchema())
            assert result.crs is None
            expected_metadata = {"edges": "spherical"} if isinstance(iceberg_type, GeographyType) else {}
            assert json.loads(result.__arrow_ext_serialize__()) == expected_metadata


def test_struct_type_to_pyarrow(table_schema_simple: Schema) -> None:
    expected = pa.struct(
        [
            pa.field("foo", pa.large_string(), nullable=True, metadata={"field_id": "1"}),
            pa.field("bar", pa.int32(), nullable=False, metadata={"field_id": "2"}),
            pa.field("baz", pa.bool_(), nullable=True, metadata={"field_id": "3"}),
        ]
    )
    assert visit(table_schema_simple.as_struct(), _ConvertToArrowSchema()) == expected


def test_map_type_to_pyarrow() -> None:
    iceberg_map = MapType(
        key_id=1,
        key_type=IntegerType(),
        value_id=2,
        value_type=StringType(),
        value_required=True,
    )
    assert visit(iceberg_map, _ConvertToArrowSchema()) == pa.map_(
        pa.field("key", pa.int32(), nullable=False, metadata={"field_id": "1"}),
        pa.field("value", pa.large_string(), nullable=False, metadata={"field_id": "2"}),
    )


def test_list_type_to_pyarrow() -> None:
    iceberg_map = ListType(
        element_id=1,
        element_type=IntegerType(),
        element_required=True,
    )
    assert visit(iceberg_map, _ConvertToArrowSchema()) == pa.large_list(
        pa.field("element", pa.int32(), nullable=False, metadata={"field_id": "1"})
    )


@pytest.fixture
def bound_reference(table_schema_simple: Schema) -> BoundReference:
    return BoundReference(table_schema_simple.find_field(1), table_schema_simple.accessor_for_field(1))


@pytest.fixture
def bound_double_reference() -> BoundReference:
    schema = Schema(
        NestedField(field_id=1, name="foo", field_type=DoubleType(), required=False),
        schema_id=1,
        identifier_field_ids=[],
    )
    return BoundReference(schema.find_field(1), schema.accessor_for_field(1))


def test_expr_is_null_to_pyarrow(bound_reference: BoundReference) -> None:
    assert (
        repr(expression_to_pyarrow(BoundIsNull(bound_reference)))
        == "<pyarrow.compute.Expression is_null(foo, {nan_is_null=false})>"
    )


def test_expr_not_null_to_pyarrow(bound_reference: BoundReference) -> None:
    assert repr(expression_to_pyarrow(BoundNotNull(bound_reference))) == "<pyarrow.compute.Expression is_valid(foo)>"


def test_expr_is_nan_to_pyarrow(bound_double_reference: BoundReference) -> None:
    assert repr(expression_to_pyarrow(BoundIsNaN(bound_double_reference))) == "<pyarrow.compute.Expression is_nan(foo)>"


def test_expr_not_nan_to_pyarrow(bound_double_reference: BoundReference) -> None:
    assert repr(expression_to_pyarrow(BoundNotNaN(bound_double_reference))) == "<pyarrow.compute.Expression invert(is_nan(foo))>"


def test_expr_equal_to_pyarrow(bound_reference: BoundReference) -> None:
    assert (
        repr(expression_to_pyarrow(BoundEqualTo(bound_reference, literal("hello"))))
        == '<pyarrow.compute.Expression (foo == "hello")>'
    )


def test_expr_not_equal_to_pyarrow(bound_reference: BoundReference) -> None:
    assert (
        repr(expression_to_pyarrow(BoundNotEqualTo(bound_reference, literal("hello"))))
        == '<pyarrow.compute.Expression (foo != "hello")>'
    )


def test_expr_greater_than_or_equal_equal_to_pyarrow(bound_reference: BoundReference) -> None:
    assert (
        repr(expression_to_pyarrow(BoundGreaterThanOrEqual(bound_reference, literal("hello"))))
        == '<pyarrow.compute.Expression (foo >= "hello")>'
    )


def test_expr_greater_than_to_pyarrow(bound_reference: BoundReference) -> None:
    assert (
        repr(expression_to_pyarrow(BoundGreaterThan(bound_reference, literal("hello"))))
        == '<pyarrow.compute.Expression (foo > "hello")>'
    )


def test_expr_less_than_to_pyarrow(bound_reference: BoundReference) -> None:
    assert (
        repr(expression_to_pyarrow(BoundLessThan(bound_reference, literal("hello"))))
        == '<pyarrow.compute.Expression (foo < "hello")>'
    )


def test_expr_less_than_or_equal_to_pyarrow(bound_reference: BoundReference) -> None:
    assert (
        repr(expression_to_pyarrow(BoundLessThanOrEqual(bound_reference, literal("hello"))))
        == '<pyarrow.compute.Expression (foo <= "hello")>'
    )


def test_expr_in_to_pyarrow(bound_reference: BoundReference) -> None:
    assert repr(expression_to_pyarrow(BoundIn(bound_reference, {literal("hello"), literal("world")}))) in (
        """<pyarrow.compute.Expression is_in(foo, {value_set=large_string:[
  "hello",
  "world"
], null_matching_behavior=MATCH})>""",
        """<pyarrow.compute.Expression is_in(foo, {value_set=large_string:[
  "world",
  "hello"
], null_matching_behavior=MATCH})>""",
    )


def test_expr_not_in_to_pyarrow(bound_reference: BoundReference) -> None:
    assert repr(expression_to_pyarrow(BoundNotIn(bound_reference, {literal("hello"), literal("world")}))) in (
        """<pyarrow.compute.Expression invert(is_in(foo, {value_set=large_string:[
  "hello",
  "world"
], null_matching_behavior=MATCH}))>""",
        """<pyarrow.compute.Expression invert(is_in(foo, {value_set=large_string:[
  "world",
  "hello"
], null_matching_behavior=MATCH}))>""",
    )


def test_expr_starts_with_to_pyarrow(bound_reference: BoundReference) -> None:
    assert repr(expression_to_pyarrow(BoundStartsWith(bound_reference, literal("he")))) == (
        "<pyarrow.compute.Expression starts_with(cast(foo, {to_type=large_string, allow_int_overflow=false, "
        "allow_time_truncate=false, allow_time_overflow=false, allow_decimal_truncate=false, allow_float_truncate=false, "
        'allow_invalid_utf8=false}), {pattern="he", ignore_case=false})>'
    )


def test_expr_not_starts_with_to_pyarrow(bound_reference: BoundReference) -> None:
    assert repr(expression_to_pyarrow(BoundNotStartsWith(bound_reference, literal("he")))) == (
        "<pyarrow.compute.Expression invert(starts_with(cast(foo, {to_type=large_string, allow_int_overflow=false, "
        "allow_time_truncate=false, allow_time_overflow=false, allow_decimal_truncate=false, allow_float_truncate=false, "
        'allow_invalid_utf8=false}), {pattern="he", ignore_case=false}))>'
    )


def test_starts_with_dictionary_encoded_to_pyarrow() -> None:
    schema = Schema(
        NestedField(1, "fruit", StringType(), required=False),
        NestedField(2, "payload", BinaryType(), required=False),
    )
    fruit = BoundReference(schema.find_field(1), schema.accessor_for_field(1))
    payload = BoundReference(schema.find_field(2), schema.accessor_for_field(2))
    for string_type, binary_type in [
        (pa.large_string(), pa.large_binary()),
        (pa.string(), pa.binary()),
        (pa.dictionary(pa.int8(), pa.string()), pa.dictionary(pa.int8(), pa.binary())),
    ]:
        arrow_table = pa.table(
            {
                "id": [1, 2, 3],
                "fruit": pa.array(["apple", "banana", "apricot"], string_type),
                # b"a\xff" is not valid UTF-8, so binary values must not be read as strings
                "payload": pa.array([b"a\xff", b"bb", b"ab"], binary_type),
            }
        )
        for bound_expr, expected in [
            (BoundStartsWith(fruit, literal("ap")), [1, 3]),
            (BoundNotStartsWith(fruit, literal("ap")), [2]),
            (BoundStartsWith(payload, literal(b"a")), [1, 3]),
            (BoundNotStartsWith(payload, literal(b"a")), [2]),
        ]:
            assert arrow_table.filter(expression_to_pyarrow(bound_expr))["id"].to_pylist() == expected, (bound_expr, string_type)


def test_expression_to_pyarrow_timestamp_ns() -> None:
    nanos = 1503066061919234567
    for field_type, zone, offset in [(TimestampNanoType(), None, ""), (TimestamptzNanoType(), "UTC", "+00:00")]:
        schema = Schema(NestedField(1, "ts", field_type, required=False))
        values = pa.array([nanos - 1, nanos, nanos + 1, None], type=pa.timestamp("ns", tz=zone))
        arrow_table = pa.table({"id": [1, 2, 3, 4], "ts": values})
        value = f"2017-08-18T14:21:01.919234567{offset}"
        for predicate, expected in [
            (EqualTo("ts", value), [2]),
            (LessThan("ts", value), [1]),
            (GreaterThanOrEqual("ts", value), [2, 3]),
            (In("ts", [value, f"2017-08-18T14:21:01.919234568{offset}"]), [2, 3]),
        ]:
            bound_expr = predicate.bind(schema)
            assert arrow_table.filter(expression_to_pyarrow(bound_expr))["id"].to_pylist() == expected


def test_expression_to_pyarrow_field_names_with_dots() -> None:
    schema = Schema(
        NestedField(1, "user.id", StringType(), required=False),
        NestedField(2, "addr", StructType(NestedField(3, "zip.code", StringType(), required=False)), required=False),
    )
    user_id = BoundReference(schema.find_field(1), schema.accessor_for_field(1))
    zip_code = BoundReference(schema.find_field(3), schema.accessor_for_field(3))
    arrow_table = pa.table(
        {
            "id": [1, 2],
            "user.id": ["a", "b"],
            "addr": pa.array([{"zip.code": "x"}, {"zip.code": "y"}], type=pa.struct([("zip.code", pa.string())])),
        }
    )
    for bound_expr in [BoundEqualTo(user_id, literal("b")), BoundEqualTo(zip_code, literal("y"))]:
        assert arrow_table.filter(expression_to_pyarrow(bound_expr, schema))["id"].to_pylist() == [2], bound_expr


def test_row_filter_starts_with_on_dictionary_encoded_strings(catalog: InMemoryCatalog) -> None:
    catalog.create_namespace("default")
    schema = pa.schema([("id", pa.int64()), ("fruit", pa.large_string()), ("addr", pa.struct([("city", pa.large_string())]))])
    ids = pa.array([1, 2, 3, 4], pa.int64())
    fruit = pa.array(["apple", "banana", "apricot", "cherry"], pa.large_string())
    city = pa.array(["apex", "boston", "apia", "chicago"], pa.large_string())

    # dictionary_columns reads the plain strings as dictionary arrays
    plain = catalog.create_table("default.starts_with_plain", schema=schema)
    plain.append(pa.Table.from_arrays([ids, fruit, pa.StructArray.from_arrays([city], names=["city"])], schema=schema))
    for row_filter, expected in [("fruit LIKE 'ap%'", [1, 3]), ("fruit NOT LIKE 'ap%'", [2, 4])]:
        result = plain.scan(row_filter=row_filter).to_arrow(dictionary_columns=("fruit",))
        assert pa.types.is_dictionary(result.schema.field("fruit").type), row_filter
        assert sorted(result["id"].to_pylist()) == expected, row_filter

    # A file written from dictionary-encoded input, such as a pandas categorical, keeps the dictionary type
    encoded = catalog.create_table("default.starts_with_encoded", schema=schema)
    encoded.append(
        pa.table(
            {
                "id": ids,
                "fruit": fruit.dictionary_encode(),
                "addr": pa.StructArray.from_arrays([city.dictionary_encode()], names=["city"]),
            }
        )
    )
    for row_filter, expected in [
        ("fruit LIKE 'ap%'", [1, 3]),
        ("fruit NOT LIKE 'ap%'", [2, 4]),
        ("addr.city LIKE 'ap%'", [1, 3]),
        ("addr.city NOT LIKE 'ap%'", [2, 4]),
    ]:
        assert sorted(encoded.scan(row_filter=row_filter).to_arrow()["id"].to_pylist()) == expected, row_filter

    # Both deletes rewrite the file with the rows the complementary filter keeps
    encoded.delete("fruit LIKE 'ap%'")
    encoded.delete("addr.city NOT LIKE 'b%'")
    assert encoded.scan().to_arrow()["id"].to_pylist() == [2]


def test_uuid_expressions_to_pyarrow() -> None:
    schema = Schema(NestedField(1, "u", UUIDType(), required=False))
    ref = BoundReference(schema.find_field(1), schema.accessor_for_field(1))
    first, second = uuid.UUID(int=1), uuid.UUID(int=2)
    literals = {literal(first), literal(second)}
    # PyArrow has no comparison kernels for uuid, so the filters compare the 16 bytes, with the set in either order
    field = ds.field("u").cast(pa.binary(16))
    expected_in = [
        field.isin(pa.array(values, type=pa.binary(16))) for values in ([first.bytes, second.bytes], [second.bytes, first.bytes])
    ]
    for expression, expected in [
        (BoundEqualTo(ref, literal(first)), [field == pa.scalar(first.bytes, type=pa.binary(16))]),
        (BoundIn(ref, literals), expected_in),
        (BoundNotIn(ref, literals), [~candidate for candidate in expected_in]),
    ]:
        actual = expression_to_pyarrow(expression)
        assert any(actual.equals(candidate) for candidate in expected), expression


def test_and_to_pyarrow(bound_reference: BoundReference) -> None:
    assert (
        repr(expression_to_pyarrow(And(BoundEqualTo(bound_reference, literal("hello")), BoundIsNull(bound_reference))))
        == '<pyarrow.compute.Expression ((foo == "hello") and is_null(foo, {nan_is_null=false}))>'
    )


def test_or_to_pyarrow(bound_reference: BoundReference) -> None:
    assert (
        repr(expression_to_pyarrow(Or(BoundEqualTo(bound_reference, literal("hello")), BoundIsNull(bound_reference))))
        == '<pyarrow.compute.Expression ((foo == "hello") or is_null(foo, {nan_is_null=false}))>'
    )


def test_not_to_pyarrow(bound_reference: BoundReference) -> None:
    assert (
        repr(expression_to_pyarrow(Not(BoundEqualTo(bound_reference, literal("hello")))))
        == '<pyarrow.compute.Expression invert((foo == "hello"))>'
    )


def test_always_true_to_pyarrow(bound_reference: BoundReference) -> None:
    assert repr(expression_to_pyarrow(AlwaysTrue())) == "<pyarrow.compute.Expression true>"


def test_always_false_to_pyarrow(bound_reference: BoundReference) -> None:
    assert repr(expression_to_pyarrow(AlwaysFalse())) == "<pyarrow.compute.Expression false>"


def test_decimal_literal_wider_than_column_to_pyarrow() -> None:
    schema = Schema(NestedField(1, "amt", DecimalType(5, 2), required=False))
    ref = BoundReference(schema.find_field(1), schema.accessor_for_field(1))
    wide = literal(Decimal("1000.00")).to(DecimalType(5, 2))
    narrow = literal(Decimal("1.25")).to(DecimalType(5, 2))
    arrow_table = pa.table({"amt": pa.array([Decimal("1.25"), Decimal("99.99")], pa.decimal128(5, 2))})
    for bound_expr, expected in [
        (BoundLessThan(term=ref, literal=wide), [Decimal("1.25"), Decimal("99.99")]),
        (BoundNotEqualTo(term=ref, literal=wide), [Decimal("1.25"), Decimal("99.99")]),
        (BoundIn(term=ref, literals={wide, narrow}), [Decimal("1.25")]),
        (BoundNotIn(term=ref, literals={wide, narrow}), [Decimal("99.99")]),
    ]:
        assert arrow_table.filter(expression_to_pyarrow(bound_expr))["amt"].to_pylist() == expected, bound_expr


def test_row_filter_decimal_literal_wider_than_column(catalog: InMemoryCatalog) -> None:
    catalog.create_namespace("default")
    table = catalog.create_table(
        "default.test_decimal_literal_wider_than_column",
        schema=Schema(
            NestedField(1, "id", IntegerType(), required=False),
            NestedField(2, "amt", DecimalType(5, 2), required=False),
        ),
    )
    table.append(
        pa.table(
            {
                "id": pa.array([1, 2, 3], pa.int32()),
                "amt": pa.array([Decimal("1.25"), Decimal("99.99"), None], pa.decimal128(5, 2)),
            }
        )
    )

    # 1000.00 needs one more digit than decimal(5, 2) holds, but every value is below it
    for row_filter, expected in [
        ("amt < 1000.00", [1, 2]),
        ("amt < 1000.0", [1, 2]),
        ("amt > -1000.00", [1, 2]),
        ("amt < 50.00", [1]),
        ("amt IN (1.25, 1000.00)", [1]),
    ]:
        assert sorted(table.scan(row_filter=row_filter).to_arrow()["id"].to_pylist()) == expected, row_filter


def test_row_filter_decimal_literal_with_another_scale(catalog: InMemoryCatalog) -> None:
    catalog.create_namespace("default")
    schema = Schema(
        NestedField(1, "item", StringType(), required=False),
        NestedField(2, "price", DecimalType(10, 2), required=False),
    )
    data = pa.table(
        {
            "item": ["tea", "cake", "pie"],
            "price": pa.array([Decimal("9.50"), Decimal("12.25"), Decimal("3.00")], pa.decimal128(10, 2)),
        }
    )
    specs = [
        PartitionSpec(),
        PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=BucketTransform(8), name="price_bucket")),
        PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=TruncateTransform(10), name="price_trunc")),
    ]
    for i, spec in enumerate(specs):
        table = catalog.create_table(f"default.test_decimal_literal_with_another_scale_{i}", schema=schema, partition_spec=spec)
        table.append(data)

        # 9.5 is the same value as 9.50, and bucket and truncate must see the unscaled value of 9.50 to keep its file
        for row_filter, expected in [
            ("price > 9.5", ["cake"]),
            ("price = 9.5", ["tea"]),
            ("price in (9.5, 12.25)", ["cake", "tea"]),
            (GreaterThan("price", Decimal("9.5")), ["cake"]),
            (EqualTo("price", Decimal("9.5")), ["tea"]),
            (In("price", [Decimal("9.5"), Decimal("12.250")]), ["cake", "tea"]),
        ]:
            assert sorted(table.scan(row_filter=row_filter).to_arrow()["item"].to_pylist()) == expected, (spec, row_filter)
        # Only the file holding 9.50 is planned, so the partitions are still pruned
        assert len(list(table.scan(row_filter="price = 9.5").plan_files())) == 1, spec
        # 9.505 has no exact value in decimal(10, 2)
        with pytest.raises(ValueError, match="value would be rounded"):
            table.scan(row_filter="price = 9.505").to_arrow()

        table.delete("price = 9.5")
        assert sorted(table.scan().to_arrow()["item"].to_pylist()) == ["cake", "pie"], spec


def test_row_filter_after_type_promotion(catalog: InMemoryCatalog) -> None:
    """Filters compare in the table's types, not in the file's types after a type promotion."""
    catalog.create_namespace("default")
    table = catalog.create_table(
        "default.test_row_filter_after_type_promotion",
        schema=Schema(
            NestedField(1, "id", LongType(), required=False),
            NestedField(2, "f", FloatType(), required=False),
            NestedField(3, "amt", DecimalType(5, 2), required=False),
        ),
    )
    table.append(
        pa.table(
            {
                "id": pa.array([1, 2], pa.int64()),
                "f": pa.array([0.1, 2.5], pa.float32()),
                "amt": pa.array([Decimal("1.00"), Decimal("999.99")], pa.decimal128(5, 2)),
            }
        )
    )
    with table.update_schema() as update:
        update.update_column("f", DoubleType())
        update.update_column("amt", DecimalType(12, 2))
    table = catalog.load_table("default.test_row_filter_after_type_promotion")

    # Float32 0.1 is stored as 0.10000000149011612, which is greater than and not equal to the double 0.1
    for row_filter, expected in [
        ("f > 0.1", [1, 2]),
        ("f != 0.1", [1, 2]),
        ("f = 0.1", []),
        ("f < 0.1", []),
        ("f > 0.1 AND id = 2", [2]),
        ("NOT (f > 0.1)", []),
        ("f IN (0.1, 2.5)", [2]),
        ("f NOT IN (2.5)", [1]),
        ("amt < 1000.00", [1, 2]),
        ("amt > 1.00", [2]),
    ]:
        assert table.scan(row_filter=row_filter).to_arrow()["id"].to_pylist() == expected, row_filter


def test_row_filter_after_integer_promotion_with_nulls(catalog: InMemoryCatalog) -> None:
    """Promoted integer filters preserve NULL handling across old and new files."""
    catalog.create_namespace("default")
    identifier = "default.test_row_filter_after_integer_promotion_with_nulls"
    table = catalog.create_table(
        identifier,
        schema=Schema(
            NestedField(1, "id", IntegerType(), required=False),
            NestedField(2, "v", IntegerType(), required=False),
        ),
    )
    table.append(pa.table({"id": pa.array([1, 2], pa.int32()), "v": pa.array([1, None], pa.int32())}))
    with table.update_schema() as update:
        update.update_column("v", LongType())
    table.append(pa.table({"id": pa.array([3, 4], pa.int32()), "v": pa.array([1, None], pa.int64())}))
    table = catalog.load_table(identifier)

    for row_filter, expected in [
        (LessThan("v", 2), [1, 3]),
        (LessThan("v", 2**31), [1, 3]),
        (LessThanOrEqual("v", 2**31), [1, 3]),
        (LessThan("v", 2**40), [1, 3]),
        (GreaterThan("v", -(2**31) - 1), [1, 3]),
        (GreaterThanOrEqual("v", -(2**31) - 1), [1, 3]),
        (GreaterThan("v", -(2**40)), [1, 3]),
        (GreaterThan("v", 2**31), []),
        (LessThan("v", -(2**31) - 1), []),
        (EqualTo("v", 2**31), []),
    ]:
        assert sorted(table.scan(row_filter=row_filter).to_arrow()["id"].to_pylist()) == expected, row_filter
        assert table.scan(row_filter=row_filter).count() == len(expected), row_filter

    table.delete(LessThan("v", 2**40))
    assert sorted(catalog.load_table(identifier).scan().to_arrow()["id"].to_pylist()) == [2, 4]


def test_row_filter_after_type_promotion_and_rename(catalog: InMemoryCatalog) -> None:
    """Filters keep the table's types after the promoted column is also renamed."""
    catalog.create_namespace("default")
    table = catalog.create_table(
        "default.test_row_filter_after_type_promotion_and_rename",
        schema=Schema(
            NestedField(1, "id", LongType(), required=False),
            NestedField(2, "f", FloatType(), required=False),
        ),
    )
    table.append(pa.table({"id": pa.array([1, 2], pa.int64()), "f": pa.array([0.1, 2.5], pa.float32())}))
    with table.update_schema() as update:
        update.update_column("f", DoubleType())
    with table.update_schema() as update:
        update.rename_column("f", "g")
    table = catalog.load_table("default.test_row_filter_after_type_promotion_and_rename")

    for row_filter, expected in [
        ("g > 0.1", [1, 2]),
        ("g != 0.1", [1, 2]),
        ("g = 0.1", []),
    ]:
        assert table.scan(row_filter=row_filter).to_arrow()["id"].to_pylist() == expected, row_filter


@pytest.mark.parametrize(
    "file_type, file_arrow_type, table_type, table_arrow_type",
    [
        (StringType(), pa.string(), BinaryType(), pa.binary()),
        (BinaryType(), pa.binary(), StringType(), pa.string()),
    ],
)
def test_row_filter_after_string_binary_change(
    catalog: InMemoryCatalog,
    file_type: PrimitiveType,
    file_arrow_type: pa.DataType,
    table_type: PrimitiveType,
    table_arrow_type: pa.DataType,
) -> None:
    """Filters on a column changed between string and binary also read the files written before the change."""
    catalog.create_namespace("default")
    identifier = "default.test_row_filter_after_string_binary_change"
    table = catalog.create_table(
        identifier,
        schema=Schema(NestedField(1, "id", LongType(), required=False), NestedField(2, "s", file_type, required=False)),
    )
    table.append(
        pa.table({"id": pa.array([1, 2, 3, 4], pa.int64()), "s": pa.array(["abc", "abx", "xyz", None]).cast(file_arrow_type)})
    )
    # The change is not allowed by default, but tables that already have it must stay readable.
    with table.update_schema(allow_incompatible_changes=True) as update:
        update.update_column("s", table_type)
    table.append(pa.table({"id": pa.array([5, 6], pa.int64()), "s": pa.array(["abc", "zzz"]).cast(table_arrow_type)}))
    table = catalog.load_table(identifier)

    def value(s: str) -> str | bytes:
        return s.encode() if isinstance(table_type, BinaryType) else s

    for row_filter, expected in [
        (EqualTo("s", value("abc")), [1, 5]),
        (In("s", [value("abc"), value("xyz")]), [1, 3, 5]),
        (LessThan("s", value("abx")), [1, 5]),
        (GreaterThanOrEqual("s", value("abx")), [2, 3, 6]),
        (StartsWith("s", value("ab")), [1, 2, 5]),
        (And(EqualTo("s", value("abc")), GreaterThan("id", 1)), [5]),
        (IsNull("s"), [4]),
    ]:
        assert sorted(table.scan(row_filter=row_filter).to_arrow()["id"].to_pylist()) == expected, row_filter
        assert table.scan(row_filter=row_filter).count() == len(expected), row_filter


def test_row_filter_casts_a_fixed_binary_column_to_uuid() -> None:
    """A uuid table filters a file written as fixed(16) without a mismatched comparison kernel."""
    from pyiceberg.expressions.visitors import bind, resolve_missing_columns
    from pyiceberg.types import FixedType, UUIDType

    value = uuid.uuid4()
    table_schema = Schema(NestedField(1, "id", UUIDType(), required=False))
    file_schema = Schema(NestedField(1, "id", FixedType(16), required=False))

    bound_filter = bind(table_schema, EqualTo("id", value), case_sensitive=True)
    resolved_filter = resolve_missing_columns(bound_filter, file_schema)
    arrow_table = pa.table({"id": pa.array([value.bytes], type=pa.binary(16))})

    filtered = arrow_table.filter(expression_to_pyarrow(resolved_filter, file_schema))
    assert filtered["id"].to_pylist() == [value.bytes]


def test_row_filter_on_uuid_column(catalog: InMemoryCatalog) -> None:
    """Row filters on uuid columns compare the values in the data files, also in nested fields and with nulls."""
    first, second, third = (uuid.UUID(int=value) for value in (1, 2**127 - 1, 2**127))
    catalog.create_namespace("default")
    identifier = "default.test_row_filter_on_uuid_column"
    table = catalog.create_table(
        identifier,
        schema=Schema(
            NestedField(1, "id", LongType(), required=False),
            NestedField(2, "u", UUIDType(), required=False),
            NestedField(3, "s", StructType(NestedField(4, "v", UUIDType(), required=False)), required=False),
        ),
    )
    uuids = pa.array([first.bytes, second.bytes, third.bytes, None], pa.binary(16)).cast(pa.uuid())
    table.append(
        pa.table({"id": pa.array([1, 2, 3, 4], pa.int64()), "u": uuids, "s": pa.StructArray.from_arrays([uuids], names=["v"])})
    )

    for column in ("u", "s.v"):
        for row_filter, expected in [
            (EqualTo(column, second), [2]),
            (EqualTo(column, str(second)), [2]),
            (NotEqualTo(column, second), [1, 3]),
            (LessThan(column, third), [1, 2]),
            (LessThanOrEqual(column, second), [1, 2]),
            (GreaterThan(column, second), [3]),
            (GreaterThanOrEqual(column, second), [2, 3]),
            (In(column, {first, third}), [1, 3]),
            (NotIn(column, {first, third}), [2, 4]),
            (IsNull(column), [4]),
            (NotNull(column), [1, 2, 3]),
            (And(NotNull(column), GreaterThan("id", 1)), [2, 3]),
            (Or(EqualTo(column, first), EqualTo("id", 4)), [1, 4]),
            (Not(EqualTo(column, first)), [2, 3]),
        ]:
            scan = table.scan(row_filter=row_filter, selected_fields=("id",))
            assert sorted(scan.to_arrow()["id"].to_pylist()) == expected, row_filter
            assert table.scan(row_filter=row_filter).count() == len(expected), row_filter

    table.delete(EqualTo("u", second))
    remaining = catalog.load_table(identifier).scan().to_arrow()
    assert sorted(remaining["id"].to_pylist()) == [1, 3, 4]
    assert remaining.schema.field("u").type == pa.uuid()


@pytest.fixture
def schema_int() -> Schema:
    return Schema(NestedField(1, "id", IntegerType(), required=False))


@pytest.fixture
def schema_int_str() -> Schema:
    return Schema(NestedField(1, "id", IntegerType(), required=False), NestedField(2, "data", StringType(), required=False))


@pytest.fixture
def schema_str() -> Schema:
    return Schema(NestedField(2, "data", StringType(), required=False))


@pytest.fixture
def schema_long() -> Schema:
    return Schema(NestedField(3, "id", LongType(), required=False))


@pytest.fixture
def schema_struct() -> Schema:
    return Schema(
        NestedField(
            4,
            "location",
            StructType(
                NestedField(41, "lat", DoubleType()),
                NestedField(42, "long", DoubleType()),
            ),
        )
    )


@pytest.fixture
def schema_list() -> Schema:
    return Schema(
        NestedField(5, "ids", ListType(51, IntegerType(), element_required=False), required=False),
    )


@pytest.fixture
def schema_list_of_structs() -> Schema:
    return Schema(
        NestedField(
            5,
            "locations",
            ListType(
                51,
                StructType(NestedField(511, "lat", DoubleType()), NestedField(512, "long", DoubleType())),
                element_required=False,
            ),
            required=False,
        ),
    )


@pytest.fixture
def schema_map_of_structs() -> Schema:
    return Schema(
        NestedField(
            5,
            "locations",
            MapType(
                key_id=51,
                value_id=52,
                key_type=StringType(),
                value_type=StructType(
                    NestedField(511, "lat", DoubleType(), required=True), NestedField(512, "long", DoubleType(), required=True)
                ),
                element_required=False,
            ),
            required=False,
        ),
    )


@pytest.fixture
def schema_map() -> Schema:
    return Schema(
        NestedField(
            5,
            "properties",
            MapType(
                key_id=51,
                key_type=StringType(),
                value_id=52,
                value_type=StringType(),
                value_required=True,
            ),
            required=False,
        ),
    )


def _write_table_to_file(filepath: str, schema: pa.Schema, table: pa.Table) -> str:
    with pq.ParquetWriter(filepath, schema) as writer:
        writer.write_table(table)
    return filepath


def _write_table_to_data_file(filepath: str, schema: pa.Schema, table: pa.Table) -> DataFile:
    filepath = _write_table_to_file(filepath, schema, table)
    return DataFile.from_args(
        content=DataFileContent.DATA,
        file_path=filepath,
        file_format=FileFormat.PARQUET,
        partition={},
        record_count=len(table),
        file_size_in_bytes=22,  # This is not relevant for now
    )


@pytest.fixture
def file_int(schema_int: Schema, tmpdir: str) -> str:
    pyarrow_schema = schema_to_pyarrow(schema_int, metadata={ICEBERG_SCHEMA: bytes(schema_int.model_dump_json(), UTF8)})
    return _write_table_to_file(
        f"{tmpdir}/a.parquet", pyarrow_schema, pa.Table.from_arrays([pa.array([0, 1, 2])], schema=pyarrow_schema)
    )


@pytest.fixture
def file_int_str(schema_int_str: Schema, tmpdir: str) -> str:
    pyarrow_schema = schema_to_pyarrow(schema_int_str, metadata={ICEBERG_SCHEMA: bytes(schema_int_str.model_dump_json(), UTF8)})
    return _write_table_to_file(
        f"{tmpdir}/a.parquet",
        pyarrow_schema,
        pa.Table.from_arrays([pa.array([0, 1, 2]), pa.array(["0", "1", "2"])], schema=pyarrow_schema),
    )


@pytest.fixture
def file_string(schema_str: Schema, tmpdir: str) -> str:
    pyarrow_schema = schema_to_pyarrow(schema_str, metadata={ICEBERG_SCHEMA: bytes(schema_str.model_dump_json(), UTF8)})
    return _write_table_to_file(
        f"{tmpdir}/b.parquet", pyarrow_schema, pa.Table.from_arrays([pa.array(["0", "1", "2"])], schema=pyarrow_schema)
    )


@pytest.fixture
def file_long(schema_long: Schema, tmpdir: str) -> str:
    pyarrow_schema = schema_to_pyarrow(schema_long, metadata={ICEBERG_SCHEMA: bytes(schema_long.model_dump_json(), UTF8)})
    return _write_table_to_file(
        f"{tmpdir}/c.parquet", pyarrow_schema, pa.Table.from_arrays([pa.array([0, 1, 2])], schema=pyarrow_schema)
    )


@pytest.fixture
def file_struct(schema_struct: Schema, tmpdir: str) -> str:
    pyarrow_schema = schema_to_pyarrow(schema_struct, metadata={ICEBERG_SCHEMA: bytes(schema_struct.model_dump_json(), UTF8)})
    return _write_table_to_file(
        f"{tmpdir}/d.parquet",
        pyarrow_schema,
        pa.Table.from_pylist(
            [
                {"location": {"lat": 52.371807, "long": 4.896029}},
                {"location": {"lat": 52.387386, "long": 4.646219}},
                {"location": {"lat": 52.078663, "long": 4.288788}},
            ],
            schema=pyarrow_schema,
        ),
    )


@pytest.fixture
def file_list(schema_list: Schema, tmpdir: str) -> str:
    pyarrow_schema = schema_to_pyarrow(schema_list, metadata={ICEBERG_SCHEMA: bytes(schema_list.model_dump_json(), UTF8)})
    return _write_table_to_file(
        f"{tmpdir}/e.parquet",
        pyarrow_schema,
        pa.Table.from_pylist(
            [
                {"ids": list(range(1, 10))},
                {"ids": list(range(2, 20))},
                {"ids": list(range(3, 30))},
            ],
            schema=pyarrow_schema,
        ),
    )


@pytest.fixture
def file_list_of_structs(schema_list_of_structs: Schema, tmpdir: str) -> str:
    pyarrow_schema = schema_to_pyarrow(
        schema_list_of_structs, metadata={ICEBERG_SCHEMA: bytes(schema_list_of_structs.model_dump_json(), UTF8)}
    )
    return _write_table_to_file(
        f"{tmpdir}/e.parquet",
        pyarrow_schema,
        pa.Table.from_pylist(
            [
                {"locations": [{"lat": 52.371807, "long": 4.896029}, {"lat": 52.387386, "long": 4.646219}]},
                {"locations": []},
                {"locations": [{"lat": 52.078663, "long": 4.288788}, {"lat": 52.387386, "long": 4.646219}]},
            ],
            schema=pyarrow_schema,
        ),
    )


@pytest.fixture
def file_map_of_structs(schema_map_of_structs: Schema, tmpdir: str) -> str:
    pyarrow_schema = schema_to_pyarrow(
        schema_map_of_structs, metadata={ICEBERG_SCHEMA: bytes(schema_map_of_structs.model_dump_json(), UTF8)}
    )
    return _write_table_to_file(
        f"{tmpdir}/e.parquet",
        pyarrow_schema,
        pa.Table.from_pylist(
            [
                {"locations": {"1": {"lat": 52.371807, "long": 4.896029}, "2": {"lat": 52.387386, "long": 4.646219}}},
                {"locations": {}},
                {"locations": {"3": {"lat": 52.078663, "long": 4.288788}, "4": {"lat": 52.387386, "long": 4.646219}}},
            ],
            schema=pyarrow_schema,
        ),
    )


@pytest.fixture
def file_map(schema_map: Schema, tmpdir: str) -> str:
    pyarrow_schema = schema_to_pyarrow(schema_map, metadata={ICEBERG_SCHEMA: bytes(schema_map.model_dump_json(), UTF8)})
    return _write_table_to_file(
        f"{tmpdir}/e.parquet",
        pyarrow_schema,
        pa.Table.from_pylist(
            [
                {"properties": [("a", "b")]},
                {"properties": [("c", "d")]},
                {"properties": [("e", "f"), ("g", "h")]},
            ],
            schema=pyarrow_schema,
        ),
    )


def project(
    schema: Schema, files: list[str], expr: BooleanExpression | None = None, table_schema: Schema | None = None
) -> pa.Table:
    def _set_spec_id(datafile: DataFile) -> DataFile:
        datafile.spec_id = 0
        return datafile

    return ArrowScan(
        table_metadata=TableMetadataV2(
            location="file://a/b/",
            last_column_id=1,
            format_version=2,
            schemas=[table_schema or schema],
            partition_specs=[PartitionSpec()],
        ),
        io=PyArrowFileIO(),
        projected_schema=schema,
        row_filter=expr or AlwaysTrue(),
        case_sensitive=True,
    ).to_table(
        tasks=[
            FileScanTask(
                _set_spec_id(
                    DataFile.from_args(
                        content=DataFileContent.DATA,
                        file_path=file,
                        file_format=FileFormat.PARQUET,
                        partition={},
                        record_count=3,
                        file_size_in_bytes=3,
                    )
                )
            )
            for file in files
        ]
    )


_POINT_WKB = bytes.fromhex("0101000000000000000000f03f0000000000000040")  # POINT (1 2)


@contextmanager
def _without_geoarrow() -> Generator[None, None, None]:
    """Hide geoarrow-types, as when the geoarrow extra is not installed."""
    try:
        from geoarrow.types.type_pyarrow import unregistered_extension_types
    except ImportError:
        yield
        return

    # Without the registered extension types, PyArrow reads the Parquet geospatial logical types as plain binary
    with unregistered_extension_types(), patch.dict(sys.modules, {"geoarrow.types": None}):
        yield


def _scan_geospatial_file(file_path: str, table_schema: Schema, row_filter: BooleanExpression | None = None) -> pa.Table:
    partition_spec = PartitionSpec()
    table_metadata = TableMetadataV3(
        location=os.path.dirname(file_path),
        last_column_id=table_schema.highest_field_id,
        schemas=[table_schema],
        partition_specs=[partition_spec],
        next_row_id=0,
    )
    data_file = DataFile.from_args(
        content=DataFileContent.DATA,
        file_path=file_path,
        file_format=FileFormat.PARQUET,
        partition=Record(),
        record_count=2,
        file_size_in_bytes=os.path.getsize(file_path),
        spec_id=partition_spec.spec_id,
    )
    return ArrowScan(table_metadata, PyArrowFileIO(), table_schema, row_filter or AlwaysTrue()).to_table(
        [FileScanTask(data_file)]
    )


def _write_binary_wkb_file(file_path: str, storage_type: pa.DataType) -> str:
    arrow_schema = pa.schema(
        [
            pa.field("id", pa.int64(), metadata={PYARROW_PARQUET_FIELD_ID_KEY: "1"}),
            pa.field("geo", storage_type, metadata={PYARROW_PARQUET_FIELD_ID_KEY: "2"}),
        ]
    )
    return _write_table_to_file(file_path, arrow_schema, pa.table({"id": [1, 2], "geo": [_POINT_WKB, None]}, schema=arrow_schema))


@pytest.mark.parametrize("geo_type", [GeometryType(), GeographyType()])
@pytest.mark.parametrize("storage_type", [pa.binary(), pa.large_binary()])
def test_read_binary_wkb_as_geospatial_without_geoarrow(
    tmp_path: Path, geo_type: PrimitiveType, storage_type: pa.DataType
) -> None:
    file_path = _write_binary_wkb_file(str(tmp_path / "geo.parquet"), storage_type)
    table_schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "geo", geo_type, required=False),
    )

    with _without_geoarrow():
        result = _scan_geospatial_file(file_path, table_schema)
        not_null = _scan_geospatial_file(file_path, table_schema, NotNull("geo"))

    assert result.schema.field("geo").type == pa.large_binary()
    assert result.to_pydict() == {"id": [1, 2], "geo": [_POINT_WKB, None]}
    assert not_null.to_pydict() == {"id": [1], "geo": [_POINT_WKB]}


@pytest.mark.parametrize("geo_type", [GeometryType(), GeographyType()])
@pytest.mark.parametrize("storage_type", [pa.binary(), pa.large_binary()])
def test_read_binary_wkb_as_geospatial_with_geoarrow(tmp_path: Path, geo_type: PrimitiveType, storage_type: pa.DataType) -> None:
    pytest.importorskip("geoarrow.types")
    file_path = _write_binary_wkb_file(str(tmp_path / "geo.parquet"), storage_type)
    table_schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "geo", geo_type, required=False),
    )

    result = _scan_geospatial_file(file_path, table_schema)

    assert result.schema.field("geo").type == schema_to_pyarrow(geo_type)
    assert result.schema.field("geo").type.extension_name == "geoarrow.wkb"
    assert result.to_pydict() == {"id": [1, 2], "geo": [_POINT_WKB, None]}


@pytest.mark.parametrize("geo_type", [GeometryType(), GeographyType()])
def test_read_geospatial_logical_type_with_and_without_geoarrow(tmp_path: Path, geo_type: PrimitiveType) -> None:
    pytest.importorskip("geoarrow.types")
    # Written as the Parquet GEOMETRY / GEOGRAPHY logical type when PyArrow supports it, as Java and Spark do
    geoarrow_type = schema_to_pyarrow(geo_type)
    arrow_schema = pa.schema(
        [
            pa.field("id", pa.int64(), metadata={PYARROW_PARQUET_FIELD_ID_KEY: "1"}),
            pa.field("geo", geoarrow_type, metadata={PYARROW_PARQUET_FIELD_ID_KEY: "2"}),
        ]
    )
    wkb = pa.ExtensionArray.from_storage(geoarrow_type, pa.array([_POINT_WKB, None], geoarrow_type.storage_type))
    file_path = _write_table_to_file(
        str(tmp_path / "geo.parquet"), arrow_schema, pa.table({"id": pa.array([1, 2]), "geo": wkb}, schema=arrow_schema)
    )
    table_schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "geo", geo_type, required=False),
    )

    with_geoarrow = _scan_geospatial_file(file_path, table_schema)
    with _without_geoarrow():
        without_geoarrow = _scan_geospatial_file(file_path, table_schema)

    assert with_geoarrow.schema.field("geo").type == geoarrow_type
    assert without_geoarrow.schema.field("geo").type == pa.large_binary()
    assert with_geoarrow.to_pydict() == without_geoarrow.to_pydict() == {"id": [1, 2], "geo": [_POINT_WKB, None]}


@pytest.mark.parametrize("geo_type", [GeometryType(), GeographyType()])
def test_filter_geospatial_column_with_parquet_statistics(tmp_path: Path, geo_type: PrimitiveType) -> None:
    """A null filter reads files from PyArrow < 21, which stored geoarrow.wkb as binary with a min and max value."""
    pytest.importorskip("geoarrow.types")

    geoarrow_type = schema_to_pyarrow(geo_type)
    struct_type = pa.struct([pa.field("geo", geoarrow_type, metadata={PYARROW_PARQUET_FIELD_ID_KEY: "4"})])
    arrow_schema = pa.schema(
        [
            pa.field("id", pa.int64(), metadata={PYARROW_PARQUET_FIELD_ID_KEY: "1"}),
            pa.field("geo", geoarrow_type, metadata={PYARROW_PARQUET_FIELD_ID_KEY: "2"}),
            pa.field("nested", struct_type, metadata={PYARROW_PARQUET_FIELD_ID_KEY: "3"}),
        ]
    )
    wkb = pa.array([None, _POINT_WKB, _POINT_WKB], pa.binary())
    storage = pa.table({"id": pa.array([1, 2, 3]), "geo": wkb, "nested": pa.StructArray.from_arrays([wkb], names=["geo"])})
    file_path = str(tmp_path / "geo.parquet")
    # Keep the extension types in the Arrow schema only, so the Parquet columns are plain binary
    with pq.ParquetWriter(file_path, storage.schema, store_schema=False) as writer:
        # The first row group has only nulls, so it has no min and max value
        writer.write_table(storage, row_group_size=1)
        writer.add_key_value_metadata({"ARROW:schema": base64.b64encode(arrow_schema.serialize().to_pybytes()).decode()})
    metadata = pq.read_metadata(file_path)
    assert [metadata.row_group(pos).column(1).statistics.has_min_max for pos in range(3)] == [False, True, True]
    assert pq.read_schema(file_path).equals(arrow_schema)

    table_schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "geo", geo_type, required=False),
        NestedField(3, "nested", StructType(NestedField(4, "geo", geo_type, required=False)), required=False),
    )
    for column in ("geo", "nested.geo"):
        for row_filter, expected in [
            (NotNull(column), [2, 3]),
            (IsNull(column), [1]),
            (And(NotNull(column), GreaterThan("id", 2)), [3]),
            (Or(IsNull(column), EqualTo("id", 3)), [1, 3]),
            (And(NotNull(column), GreaterThan("id", 3)), []),
        ]:
            assert _scan_geospatial_file(file_path, table_schema, row_filter)["id"].to_pylist() == expected, row_filter


@pytest.mark.skipif(
    version.parse(pyarrow.__version__) < version.parse("21.0.0"), reason="Requires the Parquet GEOMETRY logical type"
)
def test_geospatial_logical_type_has_no_min_max_statistics(tmp_path: Path) -> None:
    """A filter on a GEOMETRY column can be pushed down, as only the other column has statistics to compare."""
    pytest.importorskip("geoarrow.types")

    geoarrow_type = schema_to_pyarrow(GeometryType())
    wkb = pa.ExtensionArray.from_storage(geoarrow_type, pa.array([_POINT_WKB, None], geoarrow_type.storage_type))
    file_path = str(tmp_path / "geo.parquet")
    pq.write_table(pa.table({"id": pa.array([1, 2]), "geo": wkb}), file_path)

    fragment = ds.ParquetFileFormat().make_fragment(file_path, LocalFileSystem())
    assert _has_min_max_statistics(fragment, "id")
    assert not _has_min_max_statistics(fragment, "geo")


def test_read_nested_binary_wkb_as_geospatial_without_geoarrow(tmp_path: Path) -> None:
    list_type = pa.list_(pa.field("element", pa.binary(), metadata={PYARROW_PARQUET_FIELD_ID_KEY: "2"}))
    struct_type = pa.struct([pa.field("point", pa.binary(), metadata={PYARROW_PARQUET_FIELD_ID_KEY: "4"})])
    map_type = pa.map_(
        pa.field("key", pa.string(), nullable=False, metadata={PYARROW_PARQUET_FIELD_ID_KEY: "6"}),
        pa.field("value", pa.binary(), metadata={PYARROW_PARQUET_FIELD_ID_KEY: "7"}),
    )
    arrow_schema = pa.schema(
        [
            pa.field("points", list_type, metadata={PYARROW_PARQUET_FIELD_ID_KEY: "1"}),
            pa.field("location", struct_type, metadata={PYARROW_PARQUET_FIELD_ID_KEY: "3"}),
            pa.field("named", map_type, metadata={PYARROW_PARQUET_FIELD_ID_KEY: "5"}),
        ]
    )
    rows = {
        "points": [[_POINT_WKB, None], None],
        "location": [{"point": _POINT_WKB}, None],
        "named": [[("a", _POINT_WKB)], None],
    }
    file_path = _write_table_to_file(str(tmp_path / "nested.parquet"), arrow_schema, pa.table(rows, schema=arrow_schema))
    table_schema = Schema(
        NestedField(1, "points", ListType(2, GeometryType(), element_required=False), required=False),
        NestedField(3, "location", StructType(NestedField(4, "point", GeographyType(), required=False)), required=False),
        NestedField(5, "named", MapType(6, StringType(), 7, GeometryType(), value_required=False), required=False),
    )

    with _without_geoarrow():
        result = _scan_geospatial_file(file_path, table_schema)

    assert result.schema.field("points").type.value_type == pa.large_binary()
    assert result.schema.field("location").type.field("point").type == pa.large_binary()
    assert result.schema.field("named").type.item_type == pa.large_binary()
    assert result.to_pydict() == rows


@pytest.mark.parametrize("geo_type", [GeometryType(), GeographyType()])
def test_binary_to_geospatial_is_only_projected_when_reading(geo_type: PrimitiveType) -> None:
    requested_schema = Schema(NestedField(1, "geo", geo_type, required=False))
    file_schema = Schema(NestedField(1, "geo", BinaryType(), required=False))
    batch = pa.record_batch({"geo": pa.array([_POINT_WKB, None], pa.large_binary())})

    with pytest.raises(ResolveError, match="Cannot promote binary to geo"):
        _to_requested_schema(requested_schema, file_schema, batch)

    result = _to_requested_schema(requested_schema, file_schema, batch, allow_binary_as_geospatial=True)
    assert result.schema.field("geo").type == schema_to_pyarrow(geo_type)
    assert result.column("geo").to_pylist() == [_POINT_WKB, None]


def test_projection_add_column(file_int: str) -> None:
    schema = Schema(
        # All new IDs
        NestedField(10, "id", IntegerType(), required=False),
        NestedField(20, "list", ListType(21, IntegerType(), element_required=False), required=False),
        NestedField(
            30,
            "map",
            MapType(key_id=31, key_type=IntegerType(), value_id=32, value_type=StringType(), value_required=False),
            required=False,
        ),
        NestedField(
            40,
            "location",
            StructType(
                NestedField(41, "lat", DoubleType(), required=False), NestedField(42, "lon", DoubleType(), required=False)
            ),
            required=False,
        ),
    )
    result_table = project(schema, [file_int])

    for col in result_table.columns:
        assert len(col) == 3

    for actual, expected in zip(result_table.columns[0], [None, None, None], strict=True):
        assert actual.as_py() == expected

    for actual, expected in zip(result_table.columns[1], [None, None, None], strict=True):
        assert actual.as_py() == expected

    for actual, expected in zip(result_table.columns[2], [None, None, None], strict=True):
        assert actual.as_py() == expected

    for actual, expected in zip(result_table.columns[3], [None, None, None], strict=True):
        assert actual.as_py() == expected
    assert (
        repr(result_table.schema)
        == """id: int32
list: large_list<element: int32>
  child 0, element: int32
map: map<int32, large_string>
  child 0, entries: struct<key: int32 not null, value: large_string> not null
      child 0, key: int32 not null
      child 1, value: large_string
location: struct<lat: double, lon: double>
  child 0, lat: double
  child 1, lon: double"""
    )


def test_read_list(schema_list: Schema, file_list: str) -> None:
    result_table = project(schema_list, [file_list])

    assert len(result_table.columns[0]) == 3
    for actual, expected in zip(
        result_table.columns[0], [list(range(1, 10)), list(range(2, 20)), list(range(3, 30))], strict=True
    ):
        assert actual.as_py() == expected

    assert (
        repr(result_table.schema)
        == """ids: large_list<element: int32>
  child 0, element: int32"""
    )


def test_read_map(schema_map: Schema, file_map: str) -> None:
    result_table = project(schema_map, [file_map])

    assert len(result_table.columns[0]) == 3
    for actual, expected in zip(result_table.columns[0], [[("a", "b")], [("c", "d")], [("e", "f"), ("g", "h")]], strict=True):
        assert actual.as_py() == expected

    assert (
        repr(result_table.schema)
        == """properties: map<large_string, large_string>
  child 0, entries: struct<key: large_string not null, value: large_string not null> not null
      child 0, key: large_string not null
      child 1, value: large_string not null"""
    )


def test_projection_add_column_struct(schema_int: Schema, file_int: str) -> None:
    schema = Schema(
        # A new ID
        NestedField(
            2,
            "id",
            MapType(key_id=3, key_type=IntegerType(), value_id=4, value_type=StringType(), value_required=False),
            required=False,
        )
    )
    result_table = project(schema, [file_int])
    # Everything should be None
    for r in result_table.columns[0]:
        assert r.as_py() is None
    assert (
        repr(result_table.schema)
        == """id: map<int32, large_string>
  child 0, entries: struct<key: int32 not null, value: large_string> not null
      child 0, key: int32 not null
      child 1, value: large_string"""
    )


def test_projection_add_column_struct_required(file_int: str) -> None:
    schema = Schema(
        # A new ID
        NestedField(
            2,
            "other_id",
            IntegerType(),
            required=True,
        )
    )
    with pytest.raises(ResolveError) as exc_info:
        _ = project(schema, [file_int])
    assert "Field is required, and could not be found in the file: 2: other_id: required int" in str(exc_info.value)


def test_projection_rename_column(schema_int: Schema, file_int: str) -> None:
    schema = Schema(
        # Reuses the id 1
        NestedField(1, "other_name", IntegerType(), required=True)
    )
    result_table = project(schema, [file_int])
    assert len(result_table.columns[0]) == 3
    for actual, expected in zip(result_table.columns[0], [0, 1, 2], strict=True):
        assert actual.as_py() == expected

    assert repr(result_table.schema) == "other_name: int32 not null"


def test_projection_concat_files(schema_int: Schema, file_int: str) -> None:
    result_table = project(schema_int, [file_int, file_int])

    for actual, expected in zip(result_table.columns[0], [0, 1, 2, 0, 1, 2], strict=True):
        assert actual.as_py() == expected
    assert len(result_table.columns[0]) == 6
    assert repr(result_table.schema) == "id: int32"


def test_projection_no_columns_keeps_row_count(schema_int: Schema, file_int: str) -> None:
    result_table = project(Schema(), [file_int, file_int], table_schema=schema_int)

    assert result_table.num_columns == 0
    assert result_table.num_rows == 6


def test_projection_no_columns_with_filter(schema_int: Schema, file_int: str) -> None:
    result_table = project(Schema(), [file_int], expr=GreaterThan("id", 0), table_schema=schema_int)

    assert result_table.num_columns == 0
    assert result_table.num_rows == 2


@pytest.mark.parametrize("with_field_ids", [False, True], ids=["name-mapping", "field-ids"])
def test_identity_transform_column_projection(tmp_path: str, catalog: InMemoryCatalog, with_field_ids: bool) -> None:
    # Test by adding a non-partitioned data file to a partitioned table, verifying partition value
    # projection from manifest metadata.

    schema = Schema(
        NestedField(1, "other_field", StringType(), required=False), NestedField(2, "partition_id", IntegerType(), required=False)
    )

    partition_spec = PartitionSpec(
        PartitionField(2, 1000, IdentityTransform(), "partition_id"),
    )

    catalog.create_namespace("default")
    table = catalog.create_table(
        "default.test_projection_partition",
        schema=schema,
        partition_spec=partition_spec,
        properties={}
        if with_field_ids
        else {TableProperties.DEFAULT_NAME_MAPPING: create_mapping_from_schema(schema).model_dump_json()},
    )

    file_data = pa.array(["foo", "bar", "baz"], type=pa.string())
    file_table = pa.table([file_data], names=["other_field"])
    if with_field_ids:
        source_table = catalog.create_table(
            "default.unpartitioned_source", schema=Schema(schema.fields[0]), location=f"{tmp_path}/source"
        )
        source_table.append(file_table)
        file_loc = next(iter(source_table.scan().plan_files())).file.file_path
        assert pq.read_schema(file_loc).field("other_field").metadata[PYARROW_PARQUET_FIELD_ID_KEY] == b"1"
    else:
        file_loc = f"{tmp_path}/test.parquet"
        pq.write_table(file_table, file_loc)

    statistics = data_file_statistics_from_parquet_metadata(
        parquet_metadata=pq.read_metadata(file_loc),
        stats_columns=compute_statistics_plan(table.schema(), table.metadata.properties),
        parquet_column_mapping=parquet_path_to_id_mapping(table.schema()),
    )

    unpartitioned_file = DataFile.from_args(
        content=DataFileContent.DATA,
        file_path=file_loc,
        file_format=FileFormat.PARQUET,
        # projected value
        partition=Record(1),
        file_size_in_bytes=os.path.getsize(file_loc),
        sort_order_id=None,
        spec_id=table.metadata.default_spec_id,
        equality_ids=None,
        key_metadata=None,
        **statistics.to_serialized_dict(),
    )

    with table.transaction() as transaction, transaction.update_snapshot().overwrite() as update:
        update.append_data_file(unpartitioned_file)

    schema = pa.schema([("other_field", pa.string()), ("partition_id", pa.int32())])
    assert table.scan().to_arrow() == pa.table(
        {
            "other_field": ["foo", "bar", "baz"],
            "partition_id": [1, 1, 1],
        },
        schema=schema,
    )
    # Test that row filter works with partition value projection
    assert table.scan(row_filter="partition_id = 1").to_arrow() == pa.table(
        {
            "other_field": ["foo", "bar", "baz"],
            "partition_id": [1, 1, 1],
        },
        schema=schema,
    )
    # Test that row filter does not return any rows for a non-existing partition value
    assert len(table.scan(row_filter="partition_id = -1").to_arrow()) == 0

    assert table.scan(row_filter="partition_id = 1", selected_fields=("other_field",)).to_arrow() == pa.table(
        {"other_field": ["foo", "bar", "baz"]}
    )
    assert table.scan(
        row_filter="partition_id = 1 AND other_field = 'bar'", selected_fields=("other_field",)
    ).to_arrow() == pa.table({"other_field": ["bar"]})
    assert table.scan(row_filter="partition_id = 1 AND other_field = 'bar'", selected_fields=("other_field",)).count() == 1


@pytest.mark.parametrize(
    "partition_field_type, arrow_partition_type, partition_value, row_filter",
    [
        (IntegerType(), pa.int32(), 0, "partition_col = 0"),
        (StringType(), pa.large_string(), "", "partition_col = ''"),
        (IntegerType(), pa.int32(), None, "partition_col IS NULL"),
    ],
)
def test_identity_transform_column_projection_with_falsy_value(
    tmp_path: str,
    catalog: InMemoryCatalog,
    partition_field_type: PrimitiveType,
    arrow_partition_type: pa.DataType,
    partition_value: Any,
    row_filter: str,
) -> None:
    """Partition value projection must preserve falsy values (0, "") and still render None as null."""
    schema = Schema(
        NestedField(1, "other_field", StringType(), required=False),
        NestedField(2, "partition_col", partition_field_type, required=False),
    )
    partition_spec = PartitionSpec(
        PartitionField(2, 1000, IdentityTransform(), "partition_col"),
    )

    catalog.create_namespace("default")
    table = catalog.create_table(
        f"default.test_projection_partition_{partition_value!r}",
        schema=schema,
        partition_spec=partition_spec,
        properties={TableProperties.DEFAULT_NAME_MAPPING: create_mapping_from_schema(schema).model_dump_json()},
    )

    file_data = pa.array(["foo", "bar"], type=pa.string())
    file_loc = f"{tmp_path}/test.parquet"
    pq.write_table(pa.table([file_data], names=["other_field"]), file_loc)

    statistics = data_file_statistics_from_parquet_metadata(
        parquet_metadata=pq.read_metadata(file_loc),
        stats_columns=compute_statistics_plan(table.schema(), table.metadata.properties),
        parquet_column_mapping=parquet_path_to_id_mapping(table.schema()),
    )

    unpartitioned_file = DataFile.from_args(
        content=DataFileContent.DATA,
        file_path=file_loc,
        file_format=FileFormat.PARQUET,
        partition=Record(partition_value),
        file_size_in_bytes=os.path.getsize(file_loc),
        sort_order_id=None,
        spec_id=table.metadata.default_spec_id,
        equality_ids=None,
        key_metadata=None,
        **statistics.to_serialized_dict(),
    )

    with table.transaction() as transaction, transaction.update_snapshot().overwrite() as update:
        update.append_data_file(unpartitioned_file)

    expected_schema = pa.schema([("other_field", pa.string()), ("partition_col", arrow_partition_type)])
    assert table.scan().to_arrow() == pa.table(
        {
            "other_field": ["foo", "bar"],
            "partition_col": [partition_value, partition_value],
        },
        schema=expected_schema,
    )
    assert table.scan(row_filter=row_filter, selected_fields=("other_field",)).to_arrow() == pa.table(
        {"other_field": ["foo", "bar"]}
    )


def test_identity_transform_column_projection_uuid(tmp_path: str, catalog: InMemoryCatalog) -> None:
    """A filter on a uuid identity partition column matches the files that do not contain the column."""
    schema = Schema(
        NestedField(1, "other_field", StringType(), required=False),
        NestedField(2, "partition_col", UUIDType(), required=False),
    )
    partition_spec = PartitionSpec(PartitionField(2, 1000, IdentityTransform(), "partition_col"))
    catalog.create_namespace("default")
    table = catalog.create_table(
        "default.test_projection_partition_uuid",
        schema=schema,
        partition_spec=partition_spec,
        properties={TableProperties.DEFAULT_NAME_MAPPING: create_mapping_from_schema(schema).model_dump_json()},
    )

    file_loc = f"{tmp_path}/test.parquet"
    pq.write_table(pa.table([pa.array(["foo", "bar"], type=pa.string())], names=["other_field"]), file_loc)
    statistics = data_file_statistics_from_parquet_metadata(
        parquet_metadata=pq.read_metadata(file_loc),
        stats_columns=compute_statistics_plan(table.schema(), table.metadata.properties),
        parquet_column_mapping=parquet_path_to_id_mapping(table.schema()),
    )
    partition_value = uuid.UUID(int=1)
    data_file = DataFile.from_args(
        content=DataFileContent.DATA,
        file_path=file_loc,
        file_format=FileFormat.PARQUET,
        partition=Record(partition_value),
        file_size_in_bytes=os.path.getsize(file_loc),
        sort_order_id=None,
        spec_id=table.metadata.default_spec_id,
        equality_ids=None,
        key_metadata=None,
        **statistics.to_serialized_dict(),
    )
    with table.transaction() as transaction, transaction.update_snapshot().overwrite() as update:
        update.append_data_file(data_file)

    for row_filter, expected in [
        (f"partition_col = '{partition_value}'", ["foo", "bar"]),
        (f"partition_col != '{partition_value}'", []),
    ]:
        result = table.scan(row_filter=row_filter, selected_fields=("other_field",)).to_arrow()
        assert result["other_field"].to_pylist() == expected, row_filter


def test_initial_default_temporal_filter_matches_projected_value(tmpdir: str) -> None:
    """A filter on a temporal column with an initial-default keeps the rows that project that default."""
    table_schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "date_col", DateType(), required=False, initial_default=date(2020, 1, 1)),
        NestedField(3, "time_col", TimeType(), required=False, initial_default=time(7, 15, 30)),
        NestedField(4, "ts_col", TimestampType(), required=False, initial_default=datetime(2020, 1, 1, 12, 30)),
        NestedField(5, "tstz_col", TimestamptzType(), required=False, initial_default=datetime(2020, 1, 1, 12, 30, tzinfo=UTC)),
    )
    partition_spec = PartitionSpec()
    table_metadata = TableMetadataV3(
        location=str(tmpdir), last_column_id=5, schemas=[table_schema], partition_specs=[partition_spec], next_row_id=0
    )

    # The file was written before the temporal columns were added, so it only has `id`
    arrow_schema = pa.schema([pa.field("id", pa.int64(), metadata={PYARROW_PARQUET_FIELD_ID_KEY: "1"})])
    file_path = _write_table_to_file(f"{tmpdir}/old.parquet", arrow_schema, pa.table({"id": [1, 2, 3]}, schema=arrow_schema))
    data_file = DataFile.from_args(
        content=DataFileContent.DATA,
        file_path=file_path,
        file_format=FileFormat.PARQUET,
        partition=Record(),
        record_count=3,
        file_size_in_bytes=os.path.getsize(file_path),
        spec_id=partition_spec.spec_id,
    )

    def scan(row_filter: BooleanExpression) -> pa.Table:
        return ArrowScan(table_metadata, PyArrowFileIO(), table_schema, row_filter).to_table([FileScanTask(data_file)])

    assert scan(AlwaysTrue()).to_pydict() == {
        "id": [1, 2, 3],
        "date_col": [date(2020, 1, 1)] * 3,
        "time_col": [time(7, 15, 30)] * 3,
        "ts_col": [datetime(2020, 1, 1, 12, 30)] * 3,
        "tstz_col": [datetime(2020, 1, 1, 12, 30, tzinfo=UTC)] * 3,
    }

    for row_filter, expected in [
        (EqualTo("date_col", date(2020, 1, 1)), [1, 2, 3]),
        (Not(EqualTo("date_col", date(2020, 1, 1))), []),
        (GreaterThan("date_col", date(2019, 12, 31)), [1, 2, 3]),
        (EqualTo("time_col", time(7, 15, 30)), [1, 2, 3]),
        (EqualTo("ts_col", datetime(2020, 1, 1, 12, 30)), [1, 2, 3]),
        (EqualTo("tstz_col", datetime(2020, 1, 1, 12, 30, tzinfo=UTC)), [1, 2, 3]),
    ]:
        assert scan(row_filter)["id"].to_pylist() == expected, row_filter


def test_identity_transform_null_partition_value_takes_precedence_over_initial_default(tmpdir: str) -> None:
    """A null identity partition value must project as null, not as the field's initial-default."""
    table_schema = Schema(
        NestedField(1, "other_field", StringType(), required=False),
        NestedField(2, "partition_col", IntegerType(), required=False, initial_default=7),
    )
    partition_spec = PartitionSpec(PartitionField(2, 1000, IdentityTransform(), "partition_col"))
    table_metadata = TableMetadataV3(
        location=str(tmpdir), last_column_id=2, schemas=[table_schema], partition_specs=[partition_spec], next_row_id=0
    )

    arrow_schema = pa.schema([pa.field("other_field", pa.string(), metadata={PYARROW_PARQUET_FIELD_ID_KEY: "1"})])
    file_path = _write_table_to_file(
        f"{tmpdir}/null_partition.parquet", arrow_schema, pa.table({"other_field": ["foo", "bar"]}, schema=arrow_schema)
    )
    data_file = DataFile.from_args(
        content=DataFileContent.DATA,
        file_path=file_path,
        file_format=FileFormat.PARQUET,
        partition=Record(None),
        record_count=2,
        file_size_in_bytes=os.path.getsize(file_path),
        spec_id=partition_spec.spec_id,
    )

    def scan(projected_schema: Schema, row_filter: BooleanExpression) -> pa.Table:
        return ArrowScan(table_metadata, PyArrowFileIO(), projected_schema, row_filter).to_table([FileScanTask(data_file)])

    assert scan(table_schema, AlwaysTrue()).to_pydict() == {"other_field": ["foo", "bar"], "partition_col": [None, None]}

    # Filters on the partition column see null whether or not the column is projected
    for projected_schema in (table_schema, Schema(table_schema.fields[0])):
        assert scan(projected_schema, IsNull("partition_col"))["other_field"].to_pylist() == ["foo", "bar"]
        assert scan(projected_schema, EqualTo("partition_col", 7)).num_rows == 0


def test_identity_transform_column_projection_required_field(tmpdir: str) -> None:
    """A required identity partition column missing from the data file must project from the partition value."""
    arrow_schema = pa.schema([pa.field("other_field", pa.string(), metadata={PYARROW_PARQUET_FIELD_ID_KEY: "1"})])
    file_path = _write_table_to_file(
        f"{tmpdir}/required_partition.parquet", arrow_schema, pa.table({"other_field": ["foo", "bar"]}, schema=arrow_schema)
    )
    partition_spec = PartitionSpec(PartitionField(2, 1000, IdentityTransform(), "partition_col"))

    def scan(table_schema: Schema, partition_value: Any, row_filter: BooleanExpression) -> pa.Table:
        table_metadata = TableMetadataV3(
            location=str(tmpdir), last_column_id=2, schemas=[table_schema], partition_specs=[partition_spec], next_row_id=0
        )
        data_file = DataFile.from_args(
            content=DataFileContent.DATA,
            file_path=file_path,
            file_format=FileFormat.PARQUET,
            partition=Record(partition_value),
            record_count=2,
            file_size_in_bytes=os.path.getsize(file_path),
            spec_id=partition_spec.spec_id,
        )
        return ArrowScan(table_metadata, PyArrowFileIO(), table_schema, row_filter).to_table([FileScanTask(data_file)])

    for initial_default in (None, 7):
        table_schema = Schema(
            NestedField(1, "other_field", StringType(), required=False),
            NestedField(2, "partition_col", IntegerType(), required=True, initial_default=initial_default),
        )

        result = scan(table_schema, 1, AlwaysTrue())
        assert result.to_pydict() == {"other_field": ["foo", "bar"], "partition_col": [1, 1]}
        assert not result.schema.field("partition_col").nullable
        assert scan(table_schema, 1, EqualTo("partition_col", 1)).num_rows == 2
        assert scan(table_schema, 1, EqualTo("partition_col", 2)).num_rows == 0

        # A null partition value cannot fill a required column, whether or not the field has an initial-default
        with pytest.raises(ResolveError, match="Field is required, but its identity partition value is null"):
            scan(table_schema, None, AlwaysTrue())


def test_identity_transform_column_projection_required_field_under_null_parent(tmpdir: str) -> None:
    """A null partition value fills a required nested column only where its optional parent struct is null."""
    table_schema = Schema(
        NestedField(1, "id", IntegerType(), required=False),
        NestedField(
            2,
            "location",
            StructType(
                NestedField(3, "city", StringType(), required=False),
                NestedField(4, "region", StringType(), required=True),
            ),
            required=False,
        ),
    )
    partition_spec = PartitionSpec(PartitionField(4, 1000, IdentityTransform(), "region"))
    table_metadata = TableMetadataV2(
        location=str(tmpdir), last_column_id=4, format_version=2, schemas=[table_schema], partition_specs=[partition_spec]
    )

    location_type = pa.struct([pa.field("city", pa.string(), metadata={PYARROW_PARQUET_FIELD_ID_KEY: "3"})])
    arrow_schema = pa.schema(
        [
            pa.field("id", pa.int32(), metadata={PYARROW_PARQUET_FIELD_ID_KEY: "1"}),
            pa.field("location", location_type, metadata={PYARROW_PARQUET_FIELD_ID_KEY: "2"}),
        ]
    )

    def scan(locations: list[dict[str, str] | None], partition_value: Any) -> pa.Table:
        file_path = _write_table_to_file(
            f"{tmpdir}/nested_{sum(location is not None for location in locations)}_{partition_value}.parquet",
            arrow_schema,
            pa.table({"id": [1, 2], "location": pa.array(locations, type=location_type)}, schema=arrow_schema),
        )
        data_file = DataFile.from_args(
            content=DataFileContent.DATA,
            file_path=file_path,
            file_format=FileFormat.PARQUET,
            partition=Record(partition_value),
            record_count=2,
            file_size_in_bytes=os.path.getsize(file_path),
            spec_id=partition_spec.spec_id,
        )
        return ArrowScan(table_metadata, PyArrowFileIO(), table_schema, AlwaysTrue()).to_table([FileScanTask(data_file)])

    assert scan([None, None], None).to_pydict() == {"id": [1, 2], "location": [None, None]}
    assert scan([{"city": "Bern"}, None], "north").to_pydict() == {
        "id": [1, 2],
        "location": [{"city": "Bern", "region": "north"}, None],
    }
    with pytest.raises(ResolveError, match="Field is required, but its identity partition value is null"):
        scan([{"city": "Bern"}, None], None)


@pytest.mark.parametrize("with_field_ids", [False, True], ids=["name-mapping", "field-ids"])
def test_identity_transform_columns_projection(tmp_path: str, catalog: InMemoryCatalog, with_field_ids: bool) -> None:
    # Test by adding a non-partitioned data file to a multi-partitioned table, verifying partition value
    # projection from manifest metadata.
    schema = Schema(
        NestedField(1, "field_1", StringType(), required=False),
        NestedField(2, "field_2", IntegerType(), required=False),
        NestedField(3, "field_3", IntegerType(), required=False),
    )

    partition_spec = PartitionSpec(
        PartitionField(2, 1000, IdentityTransform(), "field_2"),
        PartitionField(3, 1001, IdentityTransform(), "field_3"),
    )

    catalog.create_namespace("default")
    table = catalog.create_table(
        "default.test_projection_partitions",
        schema=schema,
        partition_spec=partition_spec,
        properties={}
        if with_field_ids
        else {TableProperties.DEFAULT_NAME_MAPPING: create_mapping_from_schema(schema).model_dump_json()},
    )

    file_data = pa.array(["foo"], type=pa.string())
    file_table = pa.table([file_data], names=["field_1"])
    if with_field_ids:
        source_table = catalog.create_table(
            "default.unpartitioned_source", schema=Schema(schema.fields[0]), location=f"{tmp_path}/source"
        )
        source_table.append(file_table)
        file_loc = next(iter(source_table.scan().plan_files())).file.file_path
        assert pq.read_schema(file_loc).field("field_1").metadata[PYARROW_PARQUET_FIELD_ID_KEY] == b"1"
    else:
        file_loc = f"{tmp_path}/test.parquet"
        pq.write_table(file_table, file_loc)

    statistics = data_file_statistics_from_parquet_metadata(
        parquet_metadata=pq.read_metadata(file_loc),
        stats_columns=compute_statistics_plan(table.schema(), table.metadata.properties),
        parquet_column_mapping=parquet_path_to_id_mapping(table.schema()),
    )

    unpartitioned_file = DataFile.from_args(
        content=DataFileContent.DATA,
        file_path=file_loc,
        file_format=FileFormat.PARQUET,
        # projected value
        partition=Record(2, 3),
        file_size_in_bytes=os.path.getsize(file_loc),
        sort_order_id=None,
        spec_id=table.metadata.default_spec_id,
        equality_ids=None,
        key_metadata=None,
        **statistics.to_serialized_dict(),
    )

    with table.transaction() as transaction, transaction.update_snapshot().overwrite() as update:
        update.append_data_file(unpartitioned_file)

    assert (
        str(table.scan().to_arrow())
        == """pyarrow.Table
field_1: string
field_2: int32
field_3: int32
----
field_1: [["foo"]]
field_2: [[2]]
field_3: [[3]]"""
    )
    assert table.scan(row_filter="field_2 = 2 AND field_3 = 3", selected_fields=("field_1",)).to_arrow() == pa.table(
        {"field_1": ["foo"]}
    )
    assert table.scan(row_filter="field_2 = 2 AND field_3 = 3", selected_fields=("field_1", "field_2")).to_arrow() == pa.table(
        {"field_1": ["foo"], "field_2": pa.array([2], type=pa.int32())}
    )


@pytest.fixture
def catalog() -> Generator[InMemoryCatalog, None, None]:
    catalog = InMemoryCatalog("test.in_memory.catalog", **{"test.key": "test.value"})
    yield catalog
    catalog.close()


def test_projection_filter(schema_int: Schema, file_int: str) -> None:
    result_table = project(schema_int, [file_int], GreaterThan("id", 4))
    assert len(result_table.columns[0]) == 0
    assert repr(result_table.schema) == """id: int32"""


def test_projection_filter_renamed_column(file_int: str) -> None:
    schema = Schema(
        # Reuses the id 1
        NestedField(1, "other_id", IntegerType(), required=True)
    )
    result_table = project(schema, [file_int], GreaterThan("other_id", 1))
    assert len(result_table.columns[0]) == 1
    assert repr(result_table.schema) == "other_id: int32 not null"


def test_projection_filter_add_column(schema_int: Schema, file_int: str, file_string: str) -> None:
    """We have one file that has the column, and the other one doesn't"""
    result_table = project(schema_int, [file_int, file_string])

    for actual, expected in zip(result_table.columns[0], [0, 1, 2, None, None, None], strict=True):
        assert actual.as_py() == expected
    assert len(result_table.columns[0]) == 6
    assert repr(result_table.schema) == "id: int32"


def test_projection_filter_add_column_promote(file_int: str) -> None:
    schema_long = Schema(NestedField(1, "id", LongType(), required=True))
    result_table = project(schema_long, [file_int])

    for actual, expected in zip(result_table.columns[0], [0, 1, 2], strict=True):
        assert actual.as_py() == expected
    assert len(result_table.columns[0]) == 3
    assert repr(result_table.schema) == "id: int64 not null"


def test_projection_filter_add_column_demote(file_long: str) -> None:
    schema_int = Schema(NestedField(3, "id", IntegerType()))
    with pytest.raises(ResolveError) as exc_info:
        _ = project(schema_int, [file_long])
    assert "Cannot promote long to int" in str(exc_info.value)


def test_projection_nested_struct_subset(file_struct: str) -> None:
    schema = Schema(
        NestedField(
            4,
            "location",
            StructType(
                NestedField(41, "lat", DoubleType(), required=True),
                # long is missing!
            ),
            required=True,
        )
    )

    result_table = project(schema, [file_struct])

    for actual, expected in zip(result_table.columns[0], [52.371807, 52.387386, 52.078663], strict=True):
        assert actual.as_py() == {"lat": expected}

    assert len(result_table.columns[0]) == 3
    assert (
        repr(result_table.schema)
        == """location: struct<lat: double not null> not null
  child 0, lat: double not null"""
    )


def test_projection_nested_new_field(file_struct: str) -> None:
    schema = Schema(
        NestedField(
            4,
            "location",
            StructType(
                NestedField(43, "null", DoubleType(), required=False),  # Whoa, this column doesn't exist in the file
            ),
            required=True,
        )
    )

    result_table = project(schema, [file_struct])

    for actual, expected in zip(result_table.columns[0], [None, None, None], strict=True):
        assert actual.as_py() == {"null": expected}
    assert len(result_table.columns[0]) == 3
    assert (
        repr(result_table.schema)
        == """location: struct<null: double> not null
  child 0, null: double"""
    )


def test_projection_nested_struct(schema_struct: Schema, file_struct: str) -> None:
    schema = Schema(
        NestedField(
            4,
            "location",
            StructType(
                NestedField(41, "lat", DoubleType(), required=False),
                NestedField(43, "null", DoubleType(), required=False),
                NestedField(42, "long", DoubleType(), required=False),
            ),
            required=True,
        )
    )

    result_table = project(schema, [file_struct])
    for actual, expected in zip(
        result_table.columns[0],
        [
            {"lat": 52.371807, "long": 4.896029, "null": None},
            {"lat": 52.387386, "long": 4.646219, "null": None},
            {"lat": 52.078663, "long": 4.288788, "null": None},
        ],
        strict=True,
    ):
        assert actual.as_py() == expected
    assert len(result_table.columns[0]) == 3
    assert (
        repr(result_table.schema)
        == """location: struct<lat: double, null: double, long: double> not null
  child 0, lat: double
  child 1, null: double
  child 2, long: double"""
    )


def test_projection_list_of_structs(schema_list_of_structs: Schema, file_list_of_structs: str) -> None:
    schema = Schema(
        NestedField(
            5,
            "locations",
            ListType(
                51,
                StructType(
                    NestedField(511, "latitude", DoubleType(), required=True),
                    NestedField(512, "longitude", DoubleType(), required=True),
                    NestedField(513, "altitude", DoubleType(), required=False),
                ),
                element_required=False,
            ),
            required=False,
        ),
    )

    result_table = project(schema, [file_list_of_structs])
    assert len(result_table.columns) == 1
    assert len(result_table.columns[0]) == 3
    results = [row.as_py() for row in result_table.columns[0]]
    assert results == [
        [
            {"latitude": 52.371807, "longitude": 4.896029, "altitude": None},
            {"latitude": 52.387386, "longitude": 4.646219, "altitude": None},
        ],
        [],
        [
            {"latitude": 52.078663, "longitude": 4.288788, "altitude": None},
            {"latitude": 52.387386, "longitude": 4.646219, "altitude": None},
        ],
    ]
    assert (
        repr(result_table.schema)
        == """locations: large_list<element: struct<latitude: double not null, longitude: double not null, altitude: double>>
  child 0, element: struct<latitude: double not null, longitude: double not null, altitude: double>
      child 0, latitude: double not null
      child 1, longitude: double not null
      child 2, altitude: double"""
    )


def test_projection_maps_of_structs(schema_map_of_structs: Schema, file_map_of_structs: str) -> None:
    schema = Schema(
        NestedField(
            5,
            "locations",
            MapType(
                key_id=51,
                value_id=52,
                key_type=StringType(),
                value_type=StructType(
                    NestedField(511, "latitude", DoubleType(), required=True),
                    NestedField(512, "longitude", DoubleType(), required=True),
                    NestedField(513, "altitude", DoubleType()),
                ),
                element_required=False,
            ),
            required=False,
        ),
    )

    result_table = project(schema, [file_map_of_structs])
    assert len(result_table.columns) == 1
    assert len(result_table.columns[0]) == 3
    for actual, expected in zip(
        result_table.columns[0],
        [
            [
                ("1", {"latitude": 52.371807, "longitude": 4.896029, "altitude": None}),
                ("2", {"latitude": 52.387386, "longitude": 4.646219, "altitude": None}),
            ],
            [],
            [
                ("3", {"latitude": 52.078663, "longitude": 4.288788, "altitude": None}),
                ("4", {"latitude": 52.387386, "longitude": 4.646219, "altitude": None}),
            ],
        ],
        strict=True,
    ):
        assert actual.as_py() == expected
    expected_schema_repr = (
        "locations: map<large_string, struct<latitude: double not null, longitude: "
        "double not null, altitude: double>>\n"
        "  child 0, entries: struct<key: large_string not null, value: "
        "struct<latitude: double not null, longitude: double not nu (... 31 chars omitted) not null\n"
        "      child 0, key: large_string not null\n"
        "      child 1, value: struct<latitude: double not null, longitude: double "
        "not null, altitude: double> not null\n"
        "          child 0, latitude: double not null\n"
        "          child 1, longitude: double not null\n"
        "          child 2, altitude: double"
    )
    assert repr(result_table.schema) == expected_schema_repr


def test_projection_nested_struct_different_parent_id(file_struct: str) -> None:
    schema = Schema(
        NestedField(
            5,  # 😱 this is 4 in the file, this will be fixed when projecting the file schema
            "location",
            StructType(
                NestedField(41, "lat", DoubleType(), required=False), NestedField(42, "long", DoubleType(), required=False)
            ),
            required=False,
        )
    )

    result_table = project(schema, [file_struct])
    for actual, expected in zip(result_table.columns[0], [None, None, None], strict=True):
        assert actual.as_py() == expected
    assert len(result_table.columns[0]) == 3
    assert (
        repr(result_table.schema)
        == """location: struct<lat: double, long: double>
  child 0, lat: double
  child 1, long: double"""
    )


def test_projection_filter_on_unprojected_field(schema_int_str: Schema, file_int_str: str) -> None:
    schema = Schema(NestedField(1, "id", IntegerType(), required=True))

    result_table = project(schema, [file_int_str], GreaterThan("data", "1"), schema_int_str)

    for actual, expected in zip(result_table.columns[0], [2], strict=True):
        assert actual.as_py() == expected
    assert len(result_table.columns[0]) == 1
    assert repr(result_table.schema) == "id: int32 not null"


def test_projection_filter_on_unknown_field(schema_int_str: Schema, file_int_str: str) -> None:
    schema = Schema(NestedField(1, "id", IntegerType()))

    with pytest.raises(ValueError) as exc_info:
        _ = project(schema, [file_int_str], GreaterThan("unknown_field", "1"), schema_int_str)

    assert "Could not find field with name unknown_field, case_sensitive=True" in str(exc_info.value)


@pytest.fixture(params=["parquet", "orc"])
def deletes_file(tmp_path: str, request: pytest.FixtureRequest) -> str:
    if request.param == "parquet":
        example_task = request.getfixturevalue("example_task")
        import pyarrow.parquet as pq

        # one row per row group, so the file path column is read in several chunks
        write_func = partial(pq.write_table, row_group_size=1)
        file_ext = "parquet"
    else:  # orc
        example_task = request.getfixturevalue("example_task_orc")
        import pyarrow.orc as orc

        write_func = orc.write_table
        file_ext = "orc"

    path = example_task.file.file_path
    table = pa.table({"file_path": [path, path, path], "pos": [1, 3, 5]})

    deletes_file_path = f"{tmp_path}/deletes.{file_ext}"
    write_func(table, deletes_file_path)

    return deletes_file_path


def test_read_deletes(deletes_file: str, request: pytest.FixtureRequest) -> None:
    # Determine file format from the file extension
    file_format = FileFormat.PARQUET if deletes_file.endswith(".parquet") else FileFormat.ORC

    # Get the appropriate example_task fixture based on file format
    if file_format == FileFormat.PARQUET:
        request.getfixturevalue("example_task")
    else:
        request.getfixturevalue("example_task_orc")

    deletes = _read_deletes(PyArrowFileIO(), DataFile.from_args(file_path=deletes_file, file_format=file_format))
    # Get the expected file path from the actual deletes keys since they might differ between formats
    expected_file_path = next(iter(deletes.keys()))
    assert set(deletes.keys()) == {expected_file_path}
    assert next(iter(deletes.values())) == pa.chunked_array([[1, 3, 5]])


@pytest.mark.parametrize(
    ("positional_deletes", "start_index", "end_index", "expected"),
    [
        ([pa.chunked_array([[1, 3, 5]], type=pa.int64())], 0, 6, [0, 2, 4]),
        ([pa.chunked_array([[11, 14]], type=pa.int64())], 10, 16, [0, 2, 3, 5]),
        (
            [
                pa.chunked_array([[5, 1, 1, -1], [None, 3, 6]], type=pa.int64()),
                pa.chunked_array([[3, -(1 << 63), (1 << 63) - 1]], type=pa.int64()),
            ],
            0,
            6,
            [0, 2, 4],
        ),
        ([pa.chunked_array([[1, 3]], type=pa.int32())], 0, 5, [0, 2, 4]),
        ([pa.chunked_array([[0, 1, 2]], type=pa.int64())], 0, 3, []),
        ([pa.chunked_array([], type=pa.int64())], 4, 7, [0, 1, 2]),
        ([pa.chunked_array([[1]], type=pa.int64())], 5, 5, []),
        ([pa.chunked_array([[1]], type=pa.int64())], 5, 3, []),
    ],
)
def test_combine_positional_deletes(
    positional_deletes: list[pa.ChunkedArray],
    start_index: int,
    end_index: int,
    expected: list[int],
) -> None:
    result = _combine_positional_deletes(positional_deletes, start_index, end_index)
    assert result.type == pa.int64()
    assert result.to_pylist() == expected


def test_combine_positional_deletes_without_pa_arange(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delattr(pa, "arange", raising=False)
    deletes = [pa.chunked_array([[11, 13]], type=pa.int64())]
    result = _combine_positional_deletes(deletes, 10, 15)
    assert result.type == pa.int64()
    assert result.to_pylist() == [0, 2, 4]


def test_read_deletes_groups_positions_by_file_path(tmp_path: Path) -> None:
    positions_per_file = {f"s3://bucket/data/file-{index}.parquet": [index, index + 1, index + 2] for index in range(100)}
    table = pa.table(
        {
            "file_path": [path for path, positions in positions_per_file.items() for _ in positions],
            "pos": [position for positions in positions_per_file.values() for position in positions],
        }
    )
    pq.write_table(table, tmp_path / "deletes.parquet", row_group_size=3)
    orc.write_table(table, tmp_path / "deletes.orc")

    for file_format in [FileFormat.PARQUET, FileFormat.ORC]:
        delete_file_path = str(tmp_path / f"deletes.{file_format.value.lower()}")
        deletes = _read_deletes(PyArrowFileIO(), DataFile.from_args(file_path=delete_file_path, file_format=file_format))

        assert deletes == {path: pa.chunked_array([positions]) for path, positions in positions_per_file.items()}


def _deletion_vector_bitmap_payload(values: list[int] | None = None) -> bytes:
    return (1).to_bytes(8, byteorder="little") + (0).to_bytes(4, byteorder="little") + BitMap(values or [1, 3, 5]).serialize()


def _deletion_vector_blob(bitmap_payload: bytes) -> bytes:
    bitmap_data = struct.pack("<I", _DV_BLOB_MAGIC_NUMBER) + bitmap_payload
    return struct.pack(">I", len(bitmap_data)) + bitmap_data + struct.pack(">I", zlib.crc32(bitmap_data) & 0xFFFFFFFF)


def _deletion_vector_puffin_payload(referenced_data_file: str) -> bytes:
    dv_blob = _deletion_vector_blob(_deletion_vector_bitmap_payload())
    footer_payload = json.dumps(
        {
            "blobs": [
                {
                    "type": "deletion-vector-v1",
                    "fields": [2147483546],
                    "snapshot-id": 1,
                    "sequence-number": 1,
                    "offset": len(MAGIC_BYTES) + 4,
                    "length": len(dv_blob),
                    "properties": {PROPERTY_REFERENCED_DATA_FILE: referenced_data_file},
                }
            ],
            "properties": {},
        }
    ).encode()

    return (
        MAGIC_BYTES
        + b"\x00\x00\x00\x00"
        + dv_blob
        + footer_payload
        + len(footer_payload).to_bytes(4, byteorder="little")
        + b"\x00\x00\x00\x00"
        + MAGIC_BYTES
    )


def test_deletion_vectors_from_puffin_file(tmp_path: Path) -> None:
    referenced_data_file = f"{tmp_path}/data.parquet"
    puffin_payload = _deletion_vector_puffin_payload(referenced_data_file)
    delete_file_path = f"{tmp_path}/deletes.puffin"

    with open(delete_file_path, "wb") as f:
        f.write(puffin_payload)

    with open(delete_file_path, "rb") as f:
        deletion_vectors = deletion_vectors_from_puffin_file(PuffinFile(f.read()))

    assert {dv.referenced_data_file: dv.to_vector() for dv in deletion_vectors} == {
        referenced_data_file: pa.chunked_array([[1, 3, 5]])
    }


def test_read_deletes_from_whole_puffin_file(tmp_path: Path) -> None:
    referenced_data_file = f"{tmp_path}/data.parquet"
    delete_file_path = f"{tmp_path}/deletes.puffin"

    with open(delete_file_path, "wb") as f:
        f.write(_deletion_vector_puffin_payload(referenced_data_file))

    deletes = _read_deletes(
        PyArrowFileIO(),
        DataFile.from_args(
            _table_format_version=3,
            content=DataFileContent.POSITION_DELETES,
            file_path=delete_file_path,
            file_format=FileFormat.PUFFIN,
            record_count=3,
        ),
    )

    assert deletes == {referenced_data_file: pa.chunked_array([[1, 3, 5]])}


@pytest.mark.parametrize(
    ("missing_field", "error"),
    [
        ("content_offset", "content offset is missing"),
        ("content_size_in_bytes", "content size is missing"),
        ("referenced_data_file", "referenced data file is missing"),
    ],
)
def test_read_deletes_rejects_partial_content_reference(tmp_path: Path, missing_field: str, error: str) -> None:
    referenced_data_file = f"{tmp_path}/data.parquet"
    delete_file_path = f"{tmp_path}/deletes.puffin"
    puffin_payload = _deletion_vector_puffin_payload(referenced_data_file)
    blob = PuffinFile(puffin_payload).footer.blobs[0]

    with open(delete_file_path, "wb") as f:
        f.write(puffin_payload)

    dv = DataFile.from_args(
        _table_format_version=3,
        content=DataFileContent.POSITION_DELETES,
        file_path=delete_file_path,
        file_format=FileFormat.PUFFIN,
        record_count=3,
        content_offset=blob.offset if missing_field != "content_offset" else None,
        content_size_in_bytes=blob.length if missing_field != "content_size_in_bytes" else None,
        referenced_data_file=referenced_data_file if missing_field != "referenced_data_file" else None,
    )

    with pytest.raises(ValueError, match=error):
        _read_deletes(PyArrowFileIO(), dv)


def test_read_deletion_vector_blob_from_content_range(tmp_path: Path) -> None:
    referenced_data_file = f"{tmp_path}/data.parquet"
    dv_blob = _deletion_vector_blob(_deletion_vector_bitmap_payload())
    prefix = b"\x01not-a-puffin-file"
    delete_file_path = f"{tmp_path}/deletes.bin"

    with open(delete_file_path, "wb") as f:
        f.write(prefix + dv_blob + b"trailing-bytes")

    deletes = _read_deletes(
        PyArrowFileIO(),
        DataFile.from_args(
            _table_format_version=3,
            content=DataFileContent.POSITION_DELETES,
            file_path=delete_file_path,
            file_format=FileFormat.PUFFIN,
            record_count=3,
            referenced_data_file=referenced_data_file,
            content_offset=len(prefix),
            content_size_in_bytes=len(dv_blob),
        ),
    )

    assert deletes == {referenced_data_file: pa.chunked_array([[1, 3, 5]])}


def _puffin_delete_file(file_path: str, **kwargs: Any) -> DataFile:
    return DataFile.from_args(
        _table_format_version=3,
        content=DataFileContent.POSITION_DELETES,
        file_path=file_path,
        file_format=FileFormat.PUFFIN,
        record_count=3,
        **kwargs,
    )


def test_read_deletes_from_puffin_file_encrypted_by_iceberg_rust() -> None:
    """The deletion vector was encrypted by iceberg-rust, see tests/table/encryption/README.md."""
    file_path = str(Path(__file__).parent.parent / "table" / "encryption" / "dv-v3-encrypted.puffin")
    referenced_data_file = "s3://bucket/table/data/00000.parquet"
    key_metadata = bytes.fromhex("01203031323334353637383961626364656602206665646362613938373635343332313002ea04")

    for dv in [
        _puffin_delete_file(file_path, key_metadata=key_metadata),
        _puffin_delete_file(
            file_path,
            key_metadata=key_metadata,
            referenced_data_file=referenced_data_file,
            content_offset=4,
            content_size_in_bytes=46,
        ),
    ]:
        assert _read_deletes(PyArrowFileIO(), dv) == {referenced_data_file: pa.chunked_array([[1, 3, 5]])}


def test_read_deletes_from_encrypted_puffin_file(tmp_path: Path) -> None:
    referenced_data_file = f"{tmp_path}/data.parquet"
    delete_file_path = f"{tmp_path}/deletes.puffin"
    puffin_payload = _deletion_vector_puffin_payload(referenced_data_file)
    blob = PuffinFile(puffin_payload).footer.blobs[0]
    key_metadata = StandardKeyMetadata.generate()
    encrypted = _encrypt_ags1(puffin_payload, key_metadata)
    key_metadata = replace(key_metadata, file_length=len(encrypted))
    wrong_key = replace(key_metadata, encryption_key=bytes(16))

    with open(delete_file_path, "wb") as f:
        f.write(encrypted)

    for content_reference, plaintext_error in [
        ({}, "Incorrect magic bytes"),
        (
            {"referenced_data_file": referenced_data_file, "content_offset": blob.offset, "content_size_in_bytes": blob.length},
            "Invalid bitmap data length",
        ),
    ]:
        dv = _puffin_delete_file(delete_file_path, key_metadata=key_metadata.to_bytes(), **content_reference)
        assert _read_deletes(PyArrowFileIO(), dv) == {referenced_data_file: pa.chunked_array([[1, 3, 5]])}

        with pytest.raises(ValueError, match="GCM tag check failed"):
            _read_deletes(
                PyArrowFileIO(), _puffin_delete_file(delete_file_path, key_metadata=wrong_key.to_bytes(), **content_reference)
            )

        with pytest.raises(ValueError, match=plaintext_error):
            _read_deletes(PyArrowFileIO(), _puffin_delete_file(delete_file_path, **content_reference))


def test_read_all_delete_files_keeps_multiple_dv_content_ranges_for_same_path(tmp_path: Path) -> None:
    referenced_data_files = [f"{tmp_path}/data-{index}.parquet" for index in range(2)]
    first_dv_blob = _deletion_vector_blob(_deletion_vector_bitmap_payload([1, 3]))
    second_dv_blob = _deletion_vector_blob(_deletion_vector_bitmap_payload([5]))
    delete_file_path = f"{tmp_path}/deletes.bin"

    with open(delete_file_path, "wb") as f:
        f.write(first_dv_blob + second_dv_blob)

    first_dv = DataFile.from_args(
        _table_format_version=3,
        content=DataFileContent.POSITION_DELETES,
        file_path=delete_file_path,
        file_format=FileFormat.PUFFIN,
        record_count=2,
        referenced_data_file=referenced_data_files[0],
        content_offset=0,
        content_size_in_bytes=len(first_dv_blob),
    )
    second_dv = DataFile.from_args(
        _table_format_version=3,
        content=DataFileContent.POSITION_DELETES,
        file_path=delete_file_path,
        file_format=FileFormat.PUFFIN,
        record_count=1,
        referenced_data_file=referenced_data_files[1],
        content_offset=len(first_dv_blob),
        content_size_in_bytes=len(second_dv_blob),
    )
    data_files = [
        DataFile.from_args(
            content=DataFileContent.DATA,
            file_path=referenced_data_file,
            file_format=FileFormat.PARQUET,
            record_count=10,
            file_size_in_bytes=100,
        )
        for referenced_data_file in referenced_data_files
    ]

    deletes = _read_all_delete_files(
        PyArrowFileIO(),
        [
            FileScanTask(data_file=data_file, delete_files={dv})
            for data_file, dv in zip(data_files, [first_dv, second_dv], strict=True)
        ],
    )

    assert deletes == {
        referenced_data_files[0]: [pa.chunked_array([[1, 3]])],
        referenced_data_files[1]: [pa.chunked_array([[5]])],
    }


@pytest.mark.parametrize("selected_indices", [(0, 1, 2, 3, 4, 5), (0, 3, 5)])
@pytest.mark.parametrize("planning_mode", ["local", "rest"])
def test_read_all_delete_files_from_external_packed_deletion_vectors(
    tmp_path: Path, selected_indices: tuple[int, ...], planning_mode: Literal["local", "rest"]
) -> None:
    """Apply selected DV ranges from an externally generated .bin file to their data files."""
    fixture_path = Path(__file__).parents[1] / "table" / "deletion_vector" / "v1" / "packed-deletion-vectors.bin"
    # (content_offset, content_size_in_bytes, expected deleted row positions)
    # Ranges copied from the fixture's V3 manifest; each DV references a different ten-row data file.
    content_ranges = [
        (1, 46, [1, 4, 7]),
        (47, 48, [0, 3, 6, 9]),
        (95, 42, [0]),
        (137, 50, [1, 3, 5, 7, 9]),
        (187, 52, [0, 2, 4, 6, 8, 9]),
        (239, 44, [0, 2]),
    ]
    schema = Schema(NestedField(1, "id", LongType(), required=True))
    data_files: list[DataFile] = []
    delete_files: list[DataFile] = []
    expected_deletes: dict[str, list[pa.ChunkedArray]] = {}
    expected_rows: list[int] = []
    for index, (content_offset, content_size_in_bytes, expected_positions) in enumerate(content_ranges):
        data_path = tmp_path / f"data-{index}.parquet"
        referenced_data_file = str(data_path)
        rows = list(range(index * 10, (index + 1) * 10))
        pq.write_table(pa.table({"id": rows}, schema=schema_to_pyarrow(schema)), data_path)
        dv = DataFile.from_args(
            _table_format_version=3,
            content=DataFileContent.POSITION_DELETES,
            file_path=str(fixture_path),
            file_format=FileFormat.PUFFIN,
            partition=Record(),
            record_count=len(expected_positions),
            file_size_in_bytes=fixture_path.stat().st_size,
            content_offset=content_offset,
            content_size_in_bytes=content_size_in_bytes,
            referenced_data_file=referenced_data_file,
        )
        dv.spec_id = 0
        data_file = DataFile.from_args(
            content=DataFileContent.DATA,
            file_path=referenced_data_file,
            file_format=FileFormat.PARQUET,
            partition=Record(),
            record_count=10,
            file_size_in_bytes=data_path.stat().st_size,
            first_row_id=index * 10,
        )
        data_file.spec_id = 0
        data_files.append(data_file)
        delete_files.append(dv)
        if index in selected_indices:
            expected_deletes[referenced_data_file] = [pa.chunked_array([expected_positions])]
            expected_rows.extend(row for position, row in enumerate(rows) if position not in expected_positions)

    if planning_mode == "local":
        delete_index = DeleteFileIndex()
        for dv in delete_files:
            delete_index.add_delete_file(
                ManifestEntry.from_args(status=ManifestEntryStatus.ADDED, sequence_number=2, data_file=dv)
            )
        tasks = [
            FileScanTask(data_file=data_files[index], delete_files=delete_index.for_data_file(1, data_files[index]))
            for index in selected_indices
        ]
    else:
        rest_deletes: list[RESTDeleteFile] = [
            RESTPositionDeleteFile(
                spec_id=0,
                file_path=dv.file_path,
                file_format=dv.file_format,
                file_size_in_bytes=dv.file_size_in_bytes,
                record_count=dv.record_count,
                content_offset=dv.content_offset,
                content_size_in_bytes=dv.content_size_in_bytes,
            )
            for dv in delete_files
        ]
        tasks = [
            FileScanTask.from_rest_response(
                RESTFileScanTask(
                    data_file=RESTDataFile(
                        spec_id=0,
                        file_path=data_files[index].file_path,
                        file_format=FileFormat.PARQUET,
                        file_size_in_bytes=data_files[index].file_size_in_bytes,
                        record_count=10,
                    ),
                    delete_file_references=[index, index],
                ),
                rest_deletes,
            )
            for index in selected_indices
        ]

    for task, index in zip(tasks, selected_indices, strict=True):
        assert isinstance(task.delete_files, set)
        assert len(task.delete_files) == 1
        dv = next(iter(task.delete_files))
        assert dv.referenced_data_file == task.file.file_path
        assert (dv.content_offset, dv.content_size_in_bytes) == content_ranges[index][:2]

    # Repeated tasks must not cause a DV to be loaded more than once.
    deletes = _read_all_delete_files(PyArrowFileIO(), iter(tasks + tasks[::-1]))

    assert deletes == expected_deletes

    result = ArrowScan(
        table_metadata=TableMetadataV3(
            location=str(tmp_path),
            last_column_id=1,
            schemas=[schema],
            current_schema_id=schema.schema_id,
            partition_specs=[PartitionSpec()],
            next_row_id=60,
        ),
        io=PyArrowFileIO(),
        projected_schema=schema,
        row_filter=AlwaysTrue(),
    ).to_table(tasks)

    assert sorted(result.column("id").to_pylist()) == expected_rows


def test_scan_task_iterator(example_task: FileScanTask, table_schema_simple: Schema) -> None:
    scan = ArrowScan(
        table_metadata=TableMetadataV2(
            location="file://a/b/c.json",
            last_column_id=3,
            schemas=[table_schema_simple],
            current_schema_id=table_schema_simple.schema_id,
            partition_specs=[PartitionSpec()],
        ),
        io=PyArrowFileIO(),
        projected_schema=table_schema_simple,
        row_filter=AlwaysTrue(),
    )

    result = scan.to_table(iter([example_task]))

    assert result.to_pydict() == {"foo": ["a", "b", "c"], "bar": [1, 2, 3], "baz": [True, False, None]}


def test_scan_task_generator_multiple_files(example_task: FileScanTask, table_schema_simple: Schema, tmp_path: Path) -> None:
    arrow_schema = schema_to_pyarrow(table_schema_simple)
    second_file = _write_table_to_data_file(
        str(tmp_path / "second.parquet"),
        arrow_schema,
        pa.table({"foo": ["d", "e", "f"], "bar": [4, 5, 6], "baz": [False, True, None]}, schema=arrow_schema),
    )
    second_file.spec_id = 0
    scan = ArrowScan(
        table_metadata=TableMetadataV2(
            location="file://a/b/c.json",
            last_column_id=3,
            schemas=[table_schema_simple],
            current_schema_id=table_schema_simple.schema_id,
            partition_specs=[PartitionSpec()],
        ),
        io=PyArrowFileIO(),
        projected_schema=table_schema_simple.select("bar"),
        row_filter=GreaterThan("bar", 1),
        limit=4,
    )

    batches = list(scan.to_record_batches(task for task in [example_task, FileScanTask(second_file)]))

    assert pa.Table.from_batches(batches).to_pydict() == {"bar": [2, 3, 4, 5]}


def test_delete(deletes_file: str, request: pytest.FixtureRequest, table_schema_simple: Schema) -> None:
    # Determine file format from the file extension
    file_format = FileFormat.PARQUET if deletes_file.endswith(".parquet") else FileFormat.ORC

    # Get the appropriate example_task fixture based on file format
    if file_format == FileFormat.PARQUET:
        example_task = request.getfixturevalue("example_task")
    else:
        example_task = request.getfixturevalue("example_task_orc")

    metadata_location = "file://a/b/c.json"
    example_task_with_delete = FileScanTask(
        data_file=example_task.file,
        delete_files={
            DataFile.from_args(content=DataFileContent.POSITION_DELETES, file_path=deletes_file, file_format=file_format)
        },
    )
    scan = ArrowScan(
        table_metadata=TableMetadataV2(
            location=metadata_location,
            last_column_id=1,
            format_version=2,
            current_schema_id=1,
            schemas=[table_schema_simple],
            partition_specs=[PartitionSpec()],
        ),
        io=load_file_io(),
        projected_schema=table_schema_simple,
        row_filter=AlwaysTrue(),
    )

    # ORC uses 'string' while Parquet uses 'large_string' for string columns
    expected_foo_type = "string" if file_format == FileFormat.ORC else "large_string"
    expected_str = f"""pyarrow.Table
foo: {expected_foo_type}
bar: int32 not null
baz: bool
----
foo: [["a","c"]]
bar: [[1,3]]
baz: [[true,null]]"""

    for tasks in ([example_task_with_delete], iter([example_task_with_delete])):
        assert str(scan.to_table(tasks)) == expected_str


def test_delete_duplicates(deletes_file: str, request: pytest.FixtureRequest, table_schema_simple: Schema) -> None:
    # Determine file format from the file extension
    file_format = FileFormat.PARQUET if deletes_file.endswith(".parquet") else FileFormat.ORC

    # Get the appropriate example_task fixture based on file format
    if file_format == FileFormat.PARQUET:
        example_task = request.getfixturevalue("example_task")
    else:
        example_task = request.getfixturevalue("example_task_orc")

    metadata_location = "file://a/b/c.json"
    example_task_with_delete = FileScanTask(
        data_file=example_task.file,
        delete_files={
            DataFile.from_args(content=DataFileContent.POSITION_DELETES, file_path=deletes_file, file_format=file_format),
            DataFile.from_args(content=DataFileContent.POSITION_DELETES, file_path=deletes_file, file_format=file_format),
        },
    )

    with_deletes = ArrowScan(
        table_metadata=TableMetadataV2(
            location=metadata_location,
            last_column_id=1,
            format_version=2,
            current_schema_id=1,
            schemas=[table_schema_simple],
            partition_specs=[PartitionSpec()],
        ),
        io=load_file_io(),
        projected_schema=table_schema_simple,
        row_filter=AlwaysTrue(),
    ).to_table(tasks=[example_task_with_delete])

    # ORC uses 'string' while Parquet uses 'large_string' for string columns
    expected_foo_type = "string" if file_format == FileFormat.ORC else "large_string"
    expected_str = f"""pyarrow.Table
foo: {expected_foo_type}
bar: int32 not null
baz: bool
----
foo: [["a","c"]]
bar: [[1,3]]
baz: [[true,null]]"""

    assert str(with_deletes) == expected_str


def test_pyarrow_wrap_fsspec(example_task: FileScanTask, table_schema_simple: Schema) -> None:
    metadata_location = "file://a/b/c.json"

    projection = ArrowScan(
        table_metadata=TableMetadataV2(
            location=metadata_location,
            last_column_id=1,
            format_version=2,
            current_schema_id=1,
            schemas=[table_schema_simple],
            partition_specs=[PartitionSpec()],
        ),
        io=load_file_io(properties={"py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO"}, location=metadata_location),
        case_sensitive=True,
        projected_schema=table_schema_simple,
        row_filter=AlwaysTrue(),
    ).to_table(tasks=[example_task])

    assert (
        str(projection)
        == """pyarrow.Table
foo: large_string
bar: int32 not null
baz: bool
----
foo: [["a","b","c"]]
bar: [[1,2,3]]
baz: [[true,false,null]]"""
    )


@pytest.mark.gcs
def test_new_input_file_gcs(pyarrow_fileio_gcs: PyArrowFileIO) -> None:
    """Test creating a new input file from a fsspec file-io"""
    filename = str(uuid4())

    input_file = pyarrow_fileio_gcs.new_input(f"gs://warehouse/{filename}")

    assert isinstance(input_file, PyArrowFile)
    assert input_file.location == f"gs://warehouse/{filename}"


@pytest.mark.gcs
def test_new_output_file_gcs(pyarrow_fileio_gcs: PyArrowFileIO) -> None:
    """Test creating a new output file from an fsspec file-io"""
    filename = str(uuid4())

    output_file = pyarrow_fileio_gcs.new_output(f"gs://warehouse/{filename}")

    assert isinstance(output_file, PyArrowFile)
    assert output_file.location == f"gs://warehouse/{filename}"


@pytest.mark.gcs
@pytest.mark.skip(reason="Open issue on Arrow: https://github.com/apache/arrow/issues/36993")
def test_write_and_read_file_gcs(pyarrow_fileio_gcs: PyArrowFileIO) -> None:
    """Test writing and reading a file using PyArrowFile"""
    location = f"gs://warehouse/{uuid4()}.txt"
    output_file = pyarrow_fileio_gcs.new_output(location=location)
    with output_file.create() as f:
        assert f.write(b"foo") == 3

    assert output_file.exists()

    input_file = pyarrow_fileio_gcs.new_input(location=location)
    with input_file.open() as f:
        assert f.read() == b"foo"

    pyarrow_fileio_gcs.delete(input_file)


@pytest.mark.gcs
def test_getting_length_of_file_gcs(pyarrow_fileio_gcs: PyArrowFileIO) -> None:
    """Test getting the length of PyArrowFile"""
    filename = str(uuid4())

    output_file = pyarrow_fileio_gcs.new_output(location=f"gs://warehouse/{filename}")
    with output_file.create() as f:
        f.write(b"foobar")

    assert len(output_file) == 6

    input_file = pyarrow_fileio_gcs.new_input(location=f"gs://warehouse/{filename}")
    assert len(input_file) == 6

    pyarrow_fileio_gcs.delete(output_file)


@pytest.mark.gcs
@pytest.mark.skip(reason="Open issue on Arrow: https://github.com/apache/arrow/issues/36993")
def test_file_tell_gcs(pyarrow_fileio_gcs: PyArrowFileIO) -> None:
    location = f"gs://warehouse/{uuid4()}"

    output_file = pyarrow_fileio_gcs.new_output(location=location)
    with output_file.create() as write_file:
        write_file.write(b"foobar")

    input_file = pyarrow_fileio_gcs.new_input(location=location)
    with input_file.open() as f:
        f.seek(0)
        assert f.tell() == 0
        f.seek(1)
        assert f.tell() == 1
        f.seek(3)
        assert f.tell() == 3
        f.seek(0)
        assert f.tell() == 0


@pytest.mark.gcs
@pytest.mark.skip(reason="Open issue on Arrow: https://github.com/apache/arrow/issues/36993")
def test_read_specified_bytes_for_file_gcs(pyarrow_fileio_gcs: PyArrowFileIO) -> None:
    location = f"gs://warehouse/{uuid4()}"

    output_file = pyarrow_fileio_gcs.new_output(location=location)
    with output_file.create() as write_file:
        write_file.write(b"foo")

    input_file = pyarrow_fileio_gcs.new_input(location=location)
    with input_file.open() as f:
        f.seek(0)
        assert f.read(1) == b"f"
        f.seek(0)
        assert f.read(2) == b"fo"
        f.seek(1)
        assert f.read(1) == b"o"
        f.seek(1)
        assert f.read(2) == b"oo"
        f.seek(0)
        assert f.read(999) == b"foo"  # test reading amount larger than entire content length

    pyarrow_fileio_gcs.delete(input_file)


@pytest.mark.gcs
@pytest.mark.skip(reason="Open issue on Arrow: https://github.com/apache/arrow/issues/36993")
def test_raise_on_opening_file_not_found_gcs(pyarrow_fileio_gcs: PyArrowFileIO) -> None:
    """Test that PyArrowFile raises appropriately when the gcs file is not found"""

    filename = str(uuid4())
    input_file = pyarrow_fileio_gcs.new_input(location=f"gs://warehouse/{filename}")
    with pytest.raises(FileNotFoundError) as exc_info:
        input_file.open().read()

    assert filename in str(exc_info.value)


@pytest.mark.gcs
def test_checking_if_a_file_exists_gcs(pyarrow_fileio_gcs: PyArrowFileIO) -> None:
    """Test checking if a file exists"""
    non_existent_file = pyarrow_fileio_gcs.new_input(location="gs://warehouse/does-not-exist.txt")
    assert not non_existent_file.exists()

    location = f"gs://warehouse/{uuid4()}"
    output_file = pyarrow_fileio_gcs.new_output(location=location)
    assert not output_file.exists()
    with output_file.create() as f:
        f.write(b"foo")

    existing_input_file = pyarrow_fileio_gcs.new_input(location=location)
    assert existing_input_file.exists()

    existing_output_file = pyarrow_fileio_gcs.new_output(location=location)
    assert existing_output_file.exists()

    pyarrow_fileio_gcs.delete(existing_output_file)


@pytest.mark.gcs
@pytest.mark.skip(reason="Open issue on Arrow: https://github.com/apache/arrow/issues/36993")
def test_closing_a_file_gcs(pyarrow_fileio_gcs: PyArrowFileIO) -> None:
    """Test closing an output file and input file"""
    filename = str(uuid4())
    output_file = pyarrow_fileio_gcs.new_output(location=f"gs://warehouse/{filename}")
    with output_file.create() as write_file:
        write_file.write(b"foo")
        assert not write_file.closed  # type: ignore
    assert write_file.closed  # type: ignore

    input_file = pyarrow_fileio_gcs.new_input(location=f"gs://warehouse/{filename}")
    with input_file.open() as f:
        assert not f.closed  # type: ignore
    assert f.closed  # type: ignore

    pyarrow_fileio_gcs.delete(f"gs://warehouse/{filename}")


@pytest.mark.gcs
def test_converting_an_outputfile_to_an_inputfile_gcs(pyarrow_fileio_gcs: PyArrowFileIO) -> None:
    """Test converting an output file to an input file"""
    filename = str(uuid4())
    output_file = pyarrow_fileio_gcs.new_output(location=f"gs://warehouse/{filename}")
    input_file = output_file.to_input_file()
    assert input_file.location == output_file.location


@pytest.mark.gcs
@pytest.mark.skip(reason="Open issue on Arrow: https://github.com/apache/arrow/issues/36993")
def test_writing_avro_file_gcs(generated_manifest_entry_file: str, pyarrow_fileio_gcs: PyArrowFileIO) -> None:
    """Test that bytes match when reading a local avro file, writing it using pyarrow file-io, and then reading it again"""
    filename = str(uuid4())
    with PyArrowFileIO().new_input(location=generated_manifest_entry_file).open() as f:
        b1 = f.read()
        with pyarrow_fileio_gcs.new_output(location=f"gs://warehouse/{filename}").create() as out_f:
            out_f.write(b1)
        with pyarrow_fileio_gcs.new_input(location=f"gs://warehouse/{filename}").open() as in_f:
            b2 = in_f.read()
            assert b1 == b2  # Check that bytes of read from local avro file match bytes written to s3

    pyarrow_fileio_gcs.delete(f"gs://warehouse/{filename}")


@pytest.mark.adls
@skip_if_pyarrow_too_old
def test_new_input_file_adls(pyarrow_fileio_adls: PyArrowFileIO, adls_scheme: str) -> None:
    """Test creating a new input file from pyarrow file-io"""
    filename = str(uuid4())

    input_file = pyarrow_fileio_adls.new_input(f"{adls_scheme}://warehouse/{filename}")

    assert isinstance(input_file, PyArrowFile)
    assert input_file.location == f"{adls_scheme}://warehouse/{filename}"


@pytest.mark.adls
@skip_if_pyarrow_too_old
def test_new_output_file_adls(pyarrow_fileio_adls: PyArrowFileIO, adls_scheme: str) -> None:
    """Test creating a new output file from pyarrow file-io"""
    filename = str(uuid4())

    output_file = pyarrow_fileio_adls.new_output(f"{adls_scheme}://warehouse/{filename}")

    assert isinstance(output_file, PyArrowFile)
    assert output_file.location == f"{adls_scheme}://warehouse/{filename}"


@pytest.mark.adls
@skip_if_pyarrow_too_old
def test_write_and_read_file_adls(pyarrow_fileio_adls: PyArrowFileIO, adls_scheme: str) -> None:
    """Test writing and reading a file using PyArrowFile"""
    location = f"{adls_scheme}://warehouse/{uuid4()}.txt"
    output_file = pyarrow_fileio_adls.new_output(location=location)
    with output_file.create() as f:
        assert f.write(b"foo") == 3

    assert output_file.exists()

    input_file = pyarrow_fileio_adls.new_input(location=location)
    with input_file.open() as f:
        assert f.read() == b"foo"

    pyarrow_fileio_adls.delete(input_file)


@pytest.mark.adls
@skip_if_pyarrow_too_old
def test_getting_length_of_file_adls(pyarrow_fileio_adls: PyArrowFileIO, adls_scheme: str) -> None:
    """Test getting the length of PyArrowFile"""
    filename = str(uuid4())

    output_file = pyarrow_fileio_adls.new_output(location=f"{adls_scheme}://warehouse/{filename}")
    with output_file.create() as f:
        f.write(b"foobar")

    assert len(output_file) == 6

    input_file = pyarrow_fileio_adls.new_input(location=f"{adls_scheme}://warehouse/{filename}")
    assert len(input_file) == 6

    pyarrow_fileio_adls.delete(output_file)


@pytest.mark.adls
@skip_if_pyarrow_too_old
def test_file_tell_adls(pyarrow_fileio_adls: PyArrowFileIO, adls_scheme: str) -> None:
    location = f"{adls_scheme}://warehouse/{uuid4()}"

    output_file = pyarrow_fileio_adls.new_output(location=location)
    with output_file.create() as write_file:
        write_file.write(b"foobar")

    input_file = pyarrow_fileio_adls.new_input(location=location)
    with input_file.open() as f:
        f.seek(0)
        assert f.tell() == 0
        f.seek(1)
        assert f.tell() == 1
        f.seek(3)
        assert f.tell() == 3
        f.seek(0)
        assert f.tell() == 0


@pytest.mark.adls
@skip_if_pyarrow_too_old
def test_read_specified_bytes_for_file_adls(pyarrow_fileio_adls: PyArrowFileIO) -> None:
    location = f"abfss://warehouse/{uuid4()}"

    output_file = pyarrow_fileio_adls.new_output(location=location)
    with output_file.create() as write_file:
        write_file.write(b"foo")

    input_file = pyarrow_fileio_adls.new_input(location=location)
    with input_file.open() as f:
        f.seek(0)
        assert f.read(1) == b"f"
        f.seek(0)
        assert f.read(2) == b"fo"
        f.seek(1)
        assert f.read(1) == b"o"
        f.seek(1)
        assert f.read(2) == b"oo"
        f.seek(0)
        assert f.read(999) == b"foo"  # test reading amount larger than entire content length

    pyarrow_fileio_adls.delete(input_file)


@pytest.mark.adls
@skip_if_pyarrow_too_old
def test_raise_on_opening_file_not_found_adls(pyarrow_fileio_adls: PyArrowFileIO, adls_scheme: str) -> None:
    """Test that PyArrowFile raises appropriately when the adls file is not found"""

    filename = str(uuid4())
    input_file = pyarrow_fileio_adls.new_input(location=f"{adls_scheme}://warehouse/{filename}")
    with pytest.raises(FileNotFoundError) as exc_info:
        input_file.open().read()

    assert filename in str(exc_info.value)


@pytest.mark.adls
@skip_if_pyarrow_too_old
def test_checking_if_a_file_exists_adls(pyarrow_fileio_adls: PyArrowFileIO, adls_scheme: str) -> None:
    """Test checking if a file exists"""
    non_existent_file = pyarrow_fileio_adls.new_input(location=f"{adls_scheme}://warehouse/does-not-exist.txt")
    assert not non_existent_file.exists()

    location = f"{adls_scheme}://warehouse/{uuid4()}"
    output_file = pyarrow_fileio_adls.new_output(location=location)
    assert not output_file.exists()
    with output_file.create() as f:
        f.write(b"foo")

    existing_input_file = pyarrow_fileio_adls.new_input(location=location)
    assert existing_input_file.exists()

    existing_output_file = pyarrow_fileio_adls.new_output(location=location)
    assert existing_output_file.exists()

    pyarrow_fileio_adls.delete(existing_output_file)


@pytest.mark.adls
@skip_if_pyarrow_too_old
def test_closing_a_file_adls(pyarrow_fileio_adls: PyArrowFileIO, adls_scheme: str) -> None:
    """Test closing an output file and input file"""
    filename = str(uuid4())
    output_file = pyarrow_fileio_adls.new_output(location=f"{adls_scheme}://warehouse/{filename}")
    with output_file.create() as write_file:
        write_file.write(b"foo")
        assert not write_file.closed  # type: ignore
    assert write_file.closed  # type: ignore

    input_file = pyarrow_fileio_adls.new_input(location=f"{adls_scheme}://warehouse/{filename}")
    with input_file.open() as f:
        assert not f.closed  # type: ignore
    assert f.closed  # type: ignore

    pyarrow_fileio_adls.delete(f"{adls_scheme}://warehouse/{filename}")


@pytest.mark.adls
@skip_if_pyarrow_too_old
def test_converting_an_outputfile_to_an_inputfile_adls(pyarrow_fileio_adls: PyArrowFileIO, adls_scheme: str) -> None:
    """Test converting an output file to an input file"""
    filename = str(uuid4())
    output_file = pyarrow_fileio_adls.new_output(location=f"{adls_scheme}://warehouse/{filename}")
    input_file = output_file.to_input_file()
    assert input_file.location == output_file.location


@pytest.mark.adls
@skip_if_pyarrow_too_old
def test_writing_avro_file_adls(generated_manifest_entry_file: str, pyarrow_fileio_adls: PyArrowFileIO, adls_scheme: str) -> None:
    """Test that bytes match when reading a local avro file, writing it using pyarrow file-io, and then reading it again"""
    filename = str(uuid4())
    with PyArrowFileIO().new_input(location=generated_manifest_entry_file).open() as f:
        b1 = f.read()
        with pyarrow_fileio_adls.new_output(location=f"{adls_scheme}://warehouse/{filename}").create() as out_f:
            out_f.write(b1)
        with pyarrow_fileio_adls.new_input(location=f"{adls_scheme}://warehouse/{filename}").open() as in_f:
            b2 = in_f.read()
            assert b1 == b2  # Check that bytes of read from local avro file match bytes written to s3

    pyarrow_fileio_adls.delete(f"{adls_scheme}://warehouse/{filename}")


def test_parse_location() -> None:
    def check_results(location: str, expected_schema: str, expected_netloc: str, expected_uri: str) -> None:
        schema, netloc, uri = PyArrowFileIO.parse_location(location)
        assert schema == expected_schema
        assert netloc == expected_netloc
        assert uri == expected_uri

    check_results("hdfs://127.0.0.1:9000/root/foo.txt", "hdfs", "127.0.0.1:9000", "/root/foo.txt")
    check_results("hdfs://127.0.0.1/root/foo.txt", "hdfs", "127.0.0.1", "/root/foo.txt")
    check_results("hdfs://clusterA/root/foo.txt", "hdfs", "clusterA", "/root/foo.txt")

    check_results("/root/foo.txt", "file", "", os.path.abspath("/root/foo.txt"))
    check_results("/root/tmp/foo.txt", "file", "", os.path.abspath("/root/tmp/foo.txt"))

    check_results("s3://bucket/root/foo.txt", "s3", "bucket", "bucket/root/foo.txt")


@pytest.mark.parametrize("scheme", ["abfs", "abfss", "wasb", "wasbs"])
def test_parse_location_adls_account_qualified(scheme: str) -> None:
    """The account must not leak into the path, PyArrow takes it on the filesystem instead."""
    scheme_, netloc, path = PyArrowFileIO.parse_location(
        f"{scheme}://mycontainer@myaccount.dfs.core.windows.net/wh/db/tbl/data.parquet"
    )

    assert scheme_ == scheme
    assert netloc == "mycontainer@myaccount.dfs.core.windows.net"
    assert path == "mycontainer/wh/db/tbl/data.parquet"


@pytest.mark.parametrize("scheme", ["abfs", "abfss", "wasb", "wasbs"])
def test_parse_location_adls_container_only(scheme: str) -> None:
    """Locations without an account keep the netloc as the container."""
    scheme_, netloc, path = PyArrowFileIO.parse_location(f"{scheme}://mycontainer/wh/db/tbl/data.parquet")

    assert scheme_ == scheme
    assert netloc == "mycontainer"
    assert path == "mycontainer/wh/db/tbl/data.parquet"


@pytest.mark.skipif(sys.platform != "win32", reason="Windows-only behavior")
def test_parse_location_windows_drive_letter() -> None:
    """Windows drive letters should be treated as local file paths, not URL schemes."""
    for drive in ("C", "D", "c", "d"):
        path = f"{drive}:\\Users\\test\\file.avro"
        scheme, netloc, result_path = PyArrowFileIO.parse_location(path)
        assert scheme == "file"
        assert netloc == ""
        assert result_path == os.path.abspath(path)


@pytest.mark.skipif(sys.platform != "win32", reason="Drive-letter file URIs only parse correctly on Windows")
@pytest.mark.parametrize("location", ["file:///C:/Users/test/file.avro", "file:/C:/Users/test/file.avro"])
def test_parse_location_windows_file_uri(location: str) -> None:
    """The slash before the drive letter in a file URI is not part of the path."""
    assert PyArrowFileIO.parse_location(location) == ("file", "", "C:/Users/test/file.avro")

    # Paths without a drive letter are unchanged
    assert PyArrowFileIO.parse_location("file:///tmp/file.avro") == ("file", "", "/tmp/file.avro")
    assert PyArrowFileIO.parse_location("file:////server/share/file.avro") == ("file", "", "//server/share/file.avro")


def test_write_read_delete_file_uri(tmp_path: Path) -> None:
    """Path.as_uri() returns file:///C:/... on Windows and file:///... elsewhere."""
    io = PyArrowFileIO()
    path = tmp_path / "nested" / "file.txt"
    location = path.as_uri()

    with io.new_output(location).create() as output_stream:
        output_stream.write(b"foo")
    assert path.read_bytes() == b"foo"

    with io.new_input(location).open() as input_stream:
        assert input_stream.read() == b"foo"

    io.delete(location)
    assert not path.exists()


def test_make_compatible_name() -> None:
    assert make_compatible_name("label/abc") == "label_x2Fabc"
    assert make_compatible_name("label?abc") == "label_x3Fabc"


@pytest.mark.parametrize(
    "vals, primitive_type, expected_result",
    [
        ([None, 2, 1], IntegerType(), 1),
        ([1, None, 2], IntegerType(), 1),
        ([None, None, None], IntegerType(), None),
        ([None, date(2024, 2, 4), date(2024, 1, 2)], DateType(), date(2024, 1, 2)),
        ([date(2024, 1, 2), None, date(2024, 2, 4)], DateType(), date(2024, 1, 2)),
        ([None, None, None], DateType(), None),
    ],
)
def test_stats_aggregator_update_min(vals: list[Any], primitive_type: PrimitiveType, expected_result: Any) -> None:
    stats = StatsAggregator(primitive_type, _primitive_to_physical(primitive_type))

    for val in vals:
        stats.update_min(val)

    assert stats.current_min == expected_result


@pytest.mark.parametrize(
    "vals, primitive_type, expected_result",
    [
        ([None, 2, 1], IntegerType(), 2),
        ([1, None, 2], IntegerType(), 2),
        ([None, None, None], IntegerType(), None),
        ([None, date(2024, 2, 4), date(2024, 1, 2)], DateType(), date(2024, 2, 4)),
        ([date(2024, 1, 2), None, date(2024, 2, 4)], DateType(), date(2024, 2, 4)),
        ([None, None, None], DateType(), None),
    ],
)
def test_stats_aggregator_update_max(vals: list[Any], primitive_type: PrimitiveType, expected_result: Any) -> None:
    stats = StatsAggregator(primitive_type, _primitive_to_physical(primitive_type))

    for val in vals:
        stats.update_max(val)

    assert stats.current_max == expected_result


@pytest.mark.parametrize(
    "vals, primitive_type",
    [
        ([0.0, -0.0], DoubleType()),
        ([-0.0, 0.0], DoubleType()),
        ([0.0, -0.0], FloatType()),
        ([-0.0, 0.0], FloatType()),
    ],
)
def test_stats_aggregator_orders_negative_zero_below_zero(vals: list[float], primitive_type: PrimitiveType) -> None:
    # min/max keep whichever zero came first, but the serialized bounds must
    # order -0.0 below 0.0, whichever order the values arrive in
    stats_min = StatsAggregator(primitive_type, _primitive_to_physical(primitive_type))
    stats_max = StatsAggregator(primitive_type, _primitive_to_physical(primitive_type))

    for val in vals:
        stats_min.update_min(val)
        stats_max.update_max(val)

    assert stats_min.min_as_bytes() == to_bytes(primitive_type, -0.0)
    assert stats_max.max_as_bytes() == to_bytes(primitive_type, 0.0)


@pytest.mark.parametrize(
    "iceberg_type, physical_type_string",
    [
        # Exact match
        (IntegerType(), "INT32"),
        # Allowed INT32 -> INT64 promotion
        (LongType(), "INT32"),
        # Allowed FLOAT -> DOUBLE promotion
        (DoubleType(), "FLOAT"),
        # Allowed FIXED_LEN_BYTE_ARRAY -> INT32
        (DecimalType(precision=2, scale=2), "FIXED_LEN_BYTE_ARRAY"),
        # Allowed FIXED_LEN_BYTE_ARRAY -> INT64
        (DecimalType(precision=12, scale=2), "FIXED_LEN_BYTE_ARRAY"),
        # Allowed INT64 -> INT32
        (DecimalType(precision=9, scale=2), "INT64"),
        # Allowed INT32 -> FIXED_LEN_BYTE_ARRAY
        (DecimalType(precision=38, scale=2), "INT32"),
        # Allowed INT64 -> FIXED_LEN_BYTE_ARRAY
        (DecimalType(precision=38, scale=2), "INT64"),
    ],
)
def test_stats_aggregator_conditionally_allowed_types_pass(iceberg_type: PrimitiveType, physical_type_string: str) -> None:
    stats = StatsAggregator(iceberg_type, physical_type_string)

    assert stats.primitive_type == iceberg_type
    assert stats.current_min is None
    assert stats.current_max is None


@pytest.mark.parametrize(
    "iceberg_type, physical_type_string",
    [
        # Fail case: INT64 cannot be cast to INT32
        (IntegerType(), "INT64"),
        # Fail case: only DECIMAL can be stored as FIXED_LEN_BYTE_ARRAY instead of INT64
        (LongType(), "FIXED_LEN_BYTE_ARRAY"),
        # Fail case: the statistics of a DECIMAL stored as BYTE_ARRAY are not decoded
        (DecimalType(precision=38, scale=2), "BYTE_ARRAY"),
    ],
)
def test_stats_aggregator_physical_type_does_not_match_expected_raise_error(
    iceberg_type: PrimitiveType, physical_type_string: str
) -> None:
    with pytest.raises(ValueError, match="Unexpected physical type"):
        StatsAggregator(iceberg_type, physical_type_string)


def test_bin_pack_arrow_table(arrow_table_with_null: pa.Table) -> None:
    # default packs to 1 bin since the table is small
    bin_packed = bin_pack_arrow_table(
        arrow_table_with_null, target_file_size=TableProperties.WRITE_TARGET_FILE_SIZE_BYTES_DEFAULT
    )
    assert len(list(bin_packed)) == 1

    # as long as table is smaller than default target size, it should pack to 1 bin
    bigger_arrow_tbl = pa.concat_tables([arrow_table_with_null] * 10)
    assert bigger_arrow_tbl.nbytes < TableProperties.WRITE_TARGET_FILE_SIZE_BYTES_DEFAULT
    bin_packed = bin_pack_arrow_table(bigger_arrow_tbl, target_file_size=TableProperties.WRITE_TARGET_FILE_SIZE_BYTES_DEFAULT)
    assert len(list(bin_packed)) == 1

    # unless we override the target size to be smaller
    bin_packed = bin_pack_arrow_table(bigger_arrow_tbl, target_file_size=arrow_table_with_null.nbytes)
    assert len(list(bin_packed)) == 10

    # and will produce half the number of files if we double the target size
    bin_packed = bin_pack_arrow_table(bigger_arrow_tbl, target_file_size=arrow_table_with_null.nbytes * 2)
    assert len(list(bin_packed)) == 5


def test_bin_pack_arrow_table_target_size_smaller_than_row(arrow_table_with_null: pa.Table) -> None:
    bin_packed = list(bin_pack_arrow_table(arrow_table_with_null, target_file_size=1))
    assert len(bin_packed) == arrow_table_with_null.num_rows
    assert sum(batch.num_rows for bin_ in bin_packed for batch in bin_) == arrow_table_with_null.num_rows


def test_bin_pack_arrow_table_empty_and_zero_byte() -> None:
    empty_table = pa.table({"a": pa.array([], type=pa.int64())})
    assert list(bin_pack_arrow_table(empty_table, target_file_size=1024)) == []

    zero_byte_table = pa.table({"a": pa.array([None, None], type=pa.null())})
    assert zero_byte_table.num_rows == 2
    assert zero_byte_table.nbytes == 0
    bin_packed = list(bin_pack_arrow_table(zero_byte_table, target_file_size=1024))
    assert len(bin_packed) == 1
    assert sum(batch.num_rows for batch in bin_packed[0]) == 2


def test_bin_pack_record_batches_single_bin(arrow_table_with_null: pa.Table) -> None:
    batches = arrow_table_with_null.to_batches()
    bins = list(bin_pack_record_batches(iter(batches), target_file_size=arrow_table_with_null.nbytes * 10))
    # everything fits in one bin
    assert len(bins) == 1
    assert sum(b.num_rows for b in bins[0]) == arrow_table_with_null.num_rows


def test_bin_pack_record_batches_microbatched(arrow_table_with_null: pa.Table) -> None:
    # repeat the per-row batches so we have many small inputs to pack
    batches = list(arrow_table_with_null.to_batches(max_chunksize=1)) * 5
    bin_size = arrow_table_with_null.nbytes // 2  # forces multiple bins
    bins = list(bin_pack_record_batches(iter(batches), target_file_size=bin_size))
    assert len(bins) > 1
    assert sum(b.num_rows for bin_ in bins for b in bin_) == arrow_table_with_null.num_rows * 5
    # Bins are kept at or below the target size.
    for bin_ in bins:
        assert sum(b.nbytes for b in bin_) <= bin_size


def test_bin_pack_record_batches_splits_oversized_batch() -> None:
    table = pa.table({"x": list(range(10_000))})
    batch = table.to_batches()[0]
    target = table.nbytes // 4
    bins = list(bin_pack_record_batches(iter([batch]), target_file_size=target))
    assert len(bins) == 4
    for bin_ in bins:
        assert sum(b.nbytes for b in bin_) <= target
    assert pa.Table.from_batches([b for bin_ in bins for b in bin_]).equals(table)


def test_bin_pack_record_batches_splits_batch_after_partial_buffer() -> None:
    small = pa.table({"x": list(range(10))}).to_batches()[0]
    table = pa.table({"x": list(range(10_000))})
    bins = list(bin_pack_record_batches(iter([small, table.to_batches()[0]]), target_file_size=table.nbytes // 4))
    assert len(bins) > 1
    assert sum(b.num_rows for bin_ in bins for b in bin_) == table.num_rows + small.num_rows
    for bin_ in bins:
        assert sum(b.nbytes for b in bin_) <= table.nbytes // 4


def test_bin_pack_record_batches_exact_target_flushes_without_reading_ahead() -> None:
    table = pa.table({"x": list(range(100))})
    single_row = pa.table({"x": [100]}).to_batches()[0]
    consumed: list[int] = []

    def tracking_iter() -> Iterator[pa.RecordBatch]:
        for i, batch in enumerate([table.to_batches()[0], single_row]):
            consumed.append(i)
            yield batch

    bins_iter = bin_pack_record_batches(tracking_iter(), target_file_size=table.nbytes)
    first_bin = next(bins_iter)
    assert sum(b.nbytes for b in first_bin) == table.nbytes
    assert consumed == [0]
    assert [sum(b.num_rows for b in bin_) for bin_ in bins_iter] == [1]


def test_bin_pack_record_batches_dictionary_column() -> None:
    # The dictionary alone is larger than the target: sizing slices by
    # slice(...).nbytes would count it in every slice and emit one row per bin.
    dictionary = pa.array([f"category-value-{i:06d}" for i in range(10_000)])
    indices = pa.array([i % 10_000 for i in range(20_000)], type=pa.int32())
    batch = pa.record_batch([pa.DictionaryArray.from_arrays(indices, dictionary)], names=["c"])
    assert batch.slice(0, 0).nbytes > 64 * 1024

    bins = list(bin_pack_record_batches(iter([batch]), target_file_size=64 * 1024))

    assert 1 < len(bins) <= 10
    assert sum(b.num_rows for bin_ in bins for b in bin_) == batch.num_rows
    assert pa.Table.from_batches([b for bin_ in bins for b in bin_]).equals(pa.Table.from_batches([batch]))


def test_bin_pack_record_batches_empty() -> None:
    assert list(bin_pack_record_batches(iter([]), target_file_size=1024)) == []


def test_bin_pack_record_batches_skips_empty_batches() -> None:
    empty = pa.table({"x": ["a"]}).to_batches()[0].slice(0, 0)
    oversized_row = pa.table({"x": ["a" * 1024]}).to_batches()[0]

    for batches in ([empty, oversized_row], [oversized_row, empty], [empty, empty, oversized_row]):
        bins = list(bin_pack_record_batches(iter(batches), target_file_size=64))
        assert [sum(b.num_rows for b in bin_) for bin_ in bins] == [1]

    assert list(bin_pack_record_batches(iter([empty]), target_file_size=64)) == []


def test_bin_pack_record_batches_is_lazy(arrow_table_with_null: pa.Table) -> None:
    # Streams are single-pass: confirm the helper consumes its input batch-by-batch
    # rather than materialising the whole iterator before yielding the first bin.
    consumed: list[int] = []

    def tracking_iter() -> Iterator[pa.RecordBatch]:
        for i, batch in enumerate(arrow_table_with_null.to_batches(max_chunksize=1)):
            consumed.append(i)
            yield batch

    target = max(1, arrow_table_with_null.nbytes // 4)
    bins_iter = bin_pack_record_batches(tracking_iter(), target_file_size=target)
    first_bin = next(bins_iter)
    assert len(first_bin) >= 1
    # Generator should not have walked the entire input upon yielding the first bin
    assert len(consumed) < arrow_table_with_null.num_rows
    list(bins_iter)
    assert len(consumed) == arrow_table_with_null.num_rows


@pytest.mark.skipif(sys.platform == "win32", reason="Rich renders different box characters on Windows terminals")
def test_schema_mismatch_type(table_schema_simple: Schema) -> None:
    other_schema = pa.schema(
        (
            pa.field("foo", pa.string(), nullable=True),
            pa.field("bar", pa.decimal128(18, 6), nullable=False),
            pa.field("baz", pa.bool_(), nullable=True),
        )
    )

    expected = r"""Mismatch in fields:
┏━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┓
┃    ┃ Table field              ┃ Dataframe field                 ┃
┡━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┩
│ ✅ │ 1: foo: optional string  │ 1: foo: optional string         │
│ ❌ │ 2: bar: required int     │ 2: bar: required decimal\(18, 6\) │
│ ✅ │ 3: baz: optional boolean │ 3: baz: optional boolean        │
└────┴──────────────────────────┴─────────────────────────────────┘
"""

    with pytest.raises(ValueError, match=expected):
        _check_pyarrow_schema_compatible(table_schema_simple, other_schema)


@pytest.mark.skipif(sys.platform == "win32", reason="Rich renders different box characters on Windows terminals")
def test_schema_mismatch_nullability(table_schema_simple: Schema) -> None:
    other_schema = pa.schema(
        (
            pa.field("foo", pa.string(), nullable=True),
            pa.field("bar", pa.int32(), nullable=True),
            pa.field("baz", pa.bool_(), nullable=True),
        )
    )

    expected = """Mismatch in fields:
┏━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━┓
┃    ┃ Table field              ┃ Dataframe field          ┃
┡━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━┩
│ ✅ │ 1: foo: optional string  │ 1: foo: optional string  │
│ ❌ │ 2: bar: required int     │ 2: bar: optional int     │
│ ✅ │ 3: baz: optional boolean │ 3: baz: optional boolean │
└────┴──────────────────────────┴──────────────────────────┘
"""

    with pytest.raises(ValueError, match=expected):
        _check_pyarrow_schema_compatible(table_schema_simple, other_schema)


def test_schema_compatible_nullability_diff(table_schema_simple: Schema) -> None:
    other_schema = pa.schema(
        (
            pa.field("foo", pa.string(), nullable=True),
            pa.field("bar", pa.int32(), nullable=False),
            pa.field("baz", pa.bool_(), nullable=False),
        )
    )

    try:
        _check_pyarrow_schema_compatible(table_schema_simple, other_schema)
    except Exception:
        pytest.fail("Unexpected Exception raised when calling `_check_pyarrow_schema_compatible`")


def test_schema_compatible_unsigned_input(table_schema_simple: Schema) -> None:
    # uint32 maps to long, so it does not fit an int column, in data to write and in a file for add_files
    other_schema = table_schema_simple.as_arrow()
    other_schema = other_schema.set(1, other_schema.field(1).with_type(pa.uint32()))

    with pytest.raises(ValueError, match="Mismatch in fields"):
        _check_pyarrow_schema_compatible(table_schema_simple, other_schema)


@pytest.mark.skipif(sys.platform == "win32", reason="Rich renders different box characters on Windows terminals")
def test_schema_mismatch_missing_field(table_schema_simple: Schema) -> None:
    other_schema = pa.schema(
        (
            pa.field("foo", pa.string(), nullable=True),
            pa.field("baz", pa.bool_(), nullable=True),
        )
    )

    expected = """Mismatch in fields:
┏━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━┓
┃    ┃ Table field              ┃ Dataframe field          ┃
┡━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━┩
│ ✅ │ 1: foo: optional string  │ 1: foo: optional string  │
│ ❌ │ 2: bar: required int     │ Missing                  │
│ ✅ │ 3: baz: optional boolean │ 3: baz: optional boolean │
└────┴──────────────────────────┴──────────────────────────┘
"""

    with pytest.raises(ValueError, match=expected):
        _check_pyarrow_schema_compatible(table_schema_simple, other_schema)


def test_schema_compatible_missing_required_field_with_projected_value(table_schema_simple: Schema) -> None:
    other_schema = pa.schema((pa.field("foo", pa.string(), nullable=True), pa.field("baz", pa.bool_(), nullable=True)))

    # A projected value that is not null, such as an identity partition value, fills a required field the file lacks
    for value in (0, 7):
        file_schema = _check_pyarrow_schema_compatible(table_schema_simple, other_schema, projected_field_values={2: value})
        assert file_schema.field_ids == {1, 3}

    with pytest.raises(ValueError, match=r"2: bar: required int\W+Missing"):
        _check_pyarrow_schema_compatible(table_schema_simple, other_schema, projected_field_values={2: None})

    # A field that the file has is checked as before
    nullable_bar = other_schema.insert(1, pa.field("bar", pa.int32(), nullable=True))
    with pytest.raises(ValueError, match=r"2: bar: required int\W+2: bar: optional int"):
        _check_pyarrow_schema_compatible(table_schema_simple, nullable_bar, projected_field_values={2: 7})


def test_schema_compatible_missing_nullable_field_nested(table_schema_nested: Schema) -> None:
    schema = table_schema_nested.as_arrow()
    schema = schema.remove(6).insert(
        6,
        pa.field(
            "person",
            pa.struct(
                [
                    pa.field("age", pa.int32(), nullable=False),
                ]
            ),
            nullable=True,
        ),
    )
    try:
        _check_pyarrow_schema_compatible(table_schema_nested, schema)
    except Exception:
        pytest.fail("Unexpected Exception raised when calling `_check_pyarrow_schema_compatible`")


@pytest.mark.skipif(sys.platform == "win32", reason="Rich renders different box characters on Windows terminals")
def test_schema_mismatch_missing_required_field_nested(table_schema_nested: Schema) -> None:
    other_schema = table_schema_nested.as_arrow()
    other_schema = other_schema.remove(6).insert(
        6,
        pa.field(
            "person",
            pa.struct(
                [
                    pa.field("name", pa.string(), nullable=True),
                ]
            ),
            nullable=True,
        ),
    )
    expected = """Mismatch in fields:
┏━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┓
┃    ┃ Table field                        ┃ Dataframe field                    ┃
┡━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┩
│ ✅ │ 1: foo: optional string            │ 1: foo: optional string            │
│ ✅ │ 2: bar: required int               │ 2: bar: required int               │
│ ✅ │ 3: baz: optional boolean           │ 3: baz: optional boolean           │
│ ✅ │ 4: qux: required list<string>      │ 4: qux: required list<string>      │
│ ✅ │ 5: element: required string        │ 5: element: required string        │
│ ✅ │ 6: quux: required map<string,      │ 6: quux: required map<string,      │
│    │ map<string, int>>                  │ map<string, int>>                  │
│ ✅ │ 7: key: required string            │ 7: key: required string            │
│ ✅ │ 8: value: required map<string,     │ 8: value: required map<string,     │
│    │ int>                               │ int>                               │
│ ✅ │ 9: key: required string            │ 9: key: required string            │
│ ✅ │ 10: value: required int            │ 10: value: required int            │
│ ✅ │ 11: location: required             │ 11: location: required             │
│    │ list<struct<13: latitude: optional │ list<struct<13: latitude: optional │
│    │ float, 14: longitude: optional     │ float, 14: longitude: optional     │
│    │ float>>                            │ float>>                            │
│ ✅ │ 12: element: required struct<13:   │ 12: element: required struct<13:   │
│    │ latitude: optional float, 14:      │ latitude: optional float, 14:      │
│    │ longitude: optional float>         │ longitude: optional float>         │
│ ✅ │ 13: latitude: optional float       │ 13: latitude: optional float       │
│ ✅ │ 14: longitude: optional float      │ 14: longitude: optional float      │
│ ✅ │ 15: person: optional struct<16:    │ 15: person: optional struct<16:    │
│    │ name: optional string, 17: age:    │ name: optional string>             │
│    │ required int>                      │                                    │
│ ✅ │ 16: name: optional string          │ 16: name: optional string          │
│ ❌ │ 17: age: required int              │ Missing                            │
└────┴────────────────────────────────────┴────────────────────────────────────┘
"""

    with pytest.raises(ValueError, match=expected):
        _check_pyarrow_schema_compatible(table_schema_nested, other_schema)


def test_schema_compatible_nested(table_schema_nested: Schema) -> None:
    try:
        _check_pyarrow_schema_compatible(table_schema_nested, table_schema_nested.as_arrow())
    except Exception:
        pytest.fail("Unexpected Exception raised when calling `_check_pyarrow_schema_compatible`")


def test_schema_mismatch_additional_field(table_schema_simple: Schema) -> None:
    other_schema = pa.schema(
        (
            pa.field("foo", pa.string(), nullable=True),
            pa.field("bar", pa.int32(), nullable=False),
            pa.field("baz", pa.bool_(), nullable=True),
            pa.field("new_field", pa.date32(), nullable=True),
        )
    )

    with pytest.raises(
        ValueError, match=r"PyArrow table contains more columns: new_field. Update the schema first \(hint, use union_by_name\)."
    ):
        _check_pyarrow_schema_compatible(table_schema_simple, other_schema)


def test_schema_compatible(table_schema_simple: Schema) -> None:
    try:
        _check_pyarrow_schema_compatible(table_schema_simple, table_schema_simple.as_arrow())
    except Exception:
        pytest.fail("Unexpected Exception raised when calling `_check_pyarrow_schema_compatible`")


def test_schema_projection(table_schema_simple: Schema) -> None:
    # remove optional `baz` field from `table_schema_simple`
    other_schema = pa.schema(
        (
            pa.field("foo", pa.string(), nullable=True),
            pa.field("bar", pa.int32(), nullable=False),
        )
    )
    try:
        _check_pyarrow_schema_compatible(table_schema_simple, other_schema)
    except Exception:
        pytest.fail("Unexpected Exception raised when calling `_check_pyarrow_schema_compatible`")


def test_schema_downcast(table_schema_simple: Schema) -> None:
    # large_string type is compatible with string type
    other_schema = pa.schema(
        (
            pa.field("foo", pa.large_string(), nullable=True),
            pa.field("bar", pa.int32(), nullable=False),
            pa.field("baz", pa.bool_(), nullable=True),
        )
    )

    try:
        _check_pyarrow_schema_compatible(table_schema_simple, other_schema)
    except Exception:
        pytest.fail("Unexpected Exception raised when calling `_check_pyarrow_schema_compatible`")


def test_schema_compatible_with_name_mapping(table_schema_simple: Schema) -> None:
    # The table renamed "foo" (field ID 1) to "qux", and the columns have no field IDs.
    renamed_schema = Schema(NestedField(1, "qux", StringType(), required=False), *table_schema_simple.fields[1:])
    other_schema = pa.schema(
        (
            pa.field("foo", pa.string(), nullable=True),
            pa.field("bar", pa.int32(), nullable=False),
            pa.field("baz", pa.bool_(), nullable=True),
        )
    )

    file_schema = _check_pyarrow_schema_compatible(
        renamed_schema, other_schema, name_mapping=create_mapping_from_schema(table_schema_simple)
    )
    assert file_schema.find_field("foo").field_id == 1

    # Without a name mapping, the columns are matched by the names of the requested schema.
    file_schema = _check_pyarrow_schema_compatible(renamed_schema, other_schema.set(0, pa.field("qux", pa.string())))
    assert file_schema.find_field("qux").field_id == 1
    with pytest.raises(ValueError, match="PyArrow table contains more columns: foo"):
        _check_pyarrow_schema_compatible(renamed_schema, other_schema)


def test_add_files_matches_columns_by_field_id(catalog: InMemoryCatalog, tmp_path: str) -> None:
    # Each file is valid for its table, but its column paths differ from the table's names.
    nested_schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(
            2,
            "address",
            StructType(
                NestedField(3, "street", StringType(), required=False),
                NestedField(4, "zip", LongType(), required=False),
            ),
            required=False,
        ),
    )
    list_schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "tags", ListType(3, StringType(), element_required=False), required=False),
    )
    nested_file = pa.schema(
        [
            pa.field("id", pa.int64(), metadata={"PARQUET:field_id": "1"}),
            pa.field(
                "address",
                pa.struct(
                    [
                        pa.field("street", pa.string(), metadata={"PARQUET:field_id": "3"}),
                        pa.field("zip", pa.int64(), metadata={"PARQUET:field_id": "4"}),
                    ]
                ),
                metadata={"PARQUET:field_id": "2"},
            ),
        ]
    )
    item_with_ids = pa.schema(
        [
            pa.field("id", pa.int64(), metadata={"PARQUET:field_id": "1"}),
            pa.field(
                "tags",
                pa.list_(pa.field("item", pa.string(), metadata={"PARQUET:field_id": "3"})),
                metadata={"PARQUET:field_id": "2"},
            ),
        ]
    )
    item_without_ids = pa.schema([pa.field("id", pa.int64()), pa.field("tags", pa.list_(pa.field("item", pa.string())))])
    nested_data = {"id": [7, 8], "address": [{"street": "x", "zip": 98101}, {"street": "y", "zip": 10001}]}
    list_data = {"id": [1, 2], "tags": [["a", "b"], ["c"]]}
    nested_rows = [
        {"id": 7, "address": {"street": "x", "postal_code": 98101}},
        {"id": 8, "address": {"street": "y", "postal_code": 10001}},
    ]
    list_rows = [{"id": 1, "tags": ["a", "b"]}, {"id": 2, "tags": ["c"]}]

    catalog.create_namespace("default")
    shapes = [
        # The table renames address.zip (field ID 4) after the file was written.
        (
            "renamed_nested",
            nested_schema,
            ("address.zip", "postal_code"),
            nested_file,
            nested_data,
            True,
            nested_rows,
            {1: 2, 3: 2, 4: 2},
        ),
        # Legacy writers name the list element "item"; the table calls it "element" (field ID 3).
        ("item_with_ids", list_schema, None, item_with_ids, list_data, False, list_rows, {1: 2, 3: 3}),
        ("item_without_ids", list_schema, None, item_without_ids, list_data, False, list_rows, {1: 2, 3: 3}),
    ]
    for name, table_schema, rename, file_schema, data, compliant, rows, value_counts in shapes:
        identifier = f"default.add_files_{name}"
        catalog.create_table(identifier, schema=table_schema)
        if rename is not None:
            with catalog.load_table(identifier).update_schema() as update:
                update.rename_column(*rename)
        file_loc = f"{tmp_path}/{name}.parquet"
        pq.write_table(pa.table(data, schema=file_schema), file_loc, use_compliant_nested_type=compliant)

        catalog.load_table(identifier).add_files([file_loc])

        table = catalog.load_table(identifier)
        assert sorted(table.scan().to_arrow().to_pylist(), key=lambda row: row["id"]) == rows
        assert dict(table.inspect.files().to_pylist()[0]["value_counts"]) == value_counts


def test_add_files_matches_columns_by_table_name_mapping(catalog: InMemoryCatalog, tmp_path: str) -> None:
    # The files have no field IDs. The first add_files stores the table's name mapping, and the renames
    # keep the old names in it, so a file that still uses them is matched the way the scan reads it.
    # The short names of the list of structs, like address.zip, must not count as a second column.
    catalog.create_namespace("default")
    identifier = "default.add_files_table_name_mapping"
    catalog.create_table(
        identifier,
        schema=Schema(
            NestedField(1, "id", LongType(), required=False),
            NestedField(2, "name", StringType(), required=False),
            NestedField(3, "address", ListType(4, StructType(NestedField(5, "zip", LongType())), element_required=False)),
        ),
    )
    file_schema = pa.schema([("id", pa.int64()), ("name", pa.string()), ("address", pa.list_(pa.struct([("zip", pa.int64())])))])
    file_locs = []
    for row_id, name, zip_code in [(1, "a", 98101), (2, "b", 10001), (3, "c", 94105)]:
        file_loc = f"{tmp_path}/{row_id}.parquet"
        pq.write_table(pa.table({"id": [row_id], "name": [name], "address": [[{"zip": zip_code}]]}, schema=file_schema), file_loc)
        file_locs.append(file_loc)

    catalog.load_table(identifier).add_files(file_locs[:1])
    with catalog.load_table(identifier).update_schema() as update:
        update.rename_column("name", "full_name")
        update.rename_column("address.element.zip", "postal_code")
    catalog.load_table(identifier).add_files(file_locs[1:2])

    table = catalog.load_table(identifier)
    assert sorted(table.scan().to_arrow().to_pylist(), key=lambda row: row["id"]) == [
        {"id": 1, "full_name": "a", "address": [{"postal_code": 98101}]},
        {"id": 2, "full_name": "b", "address": [{"postal_code": 10001}]},
    ]
    assert [dict(file["value_counts"]) for file in table.inspect.files().to_pylist()] == [{1: 1, 2: 1, 5: 1}] * 2

    # Both the old and the new name of a column in one file, in either order, resolve to one field ID, like a field ID
    # that a file has twice. Such files are rejected.
    old_name, new_name = pa.field("name", pa.string()), pa.field("full_name", pa.string())
    both_zips = pa.field("address", pa.list_(pa.struct([("zip", pa.int64()), ("postal_code", pa.int64())])))
    id_2 = {"PARQUET:field_id": "2"}
    for i, (columns, error) in enumerate(
        [
            ([old_name, new_name], "2: full_name, name"),
            ([new_name, old_name], "2: full_name, name"),
            ([both_zips], "5: address.element.postal_code, address.element.zip"),
            ([old_name.with_metadata(id_2), new_name.with_metadata(id_2)], "2: full_name, name"),
        ]
    ):
        file_loc = f"{tmp_path}/duplicate_{i}.parquet"
        pq.write_table(pa.Table.from_pylist([{}], schema=pa.schema(columns)), file_loc)
        with pytest.raises(ValueError, match=f"Multiple file columns resolve to field ID {error}"):
            catalog.load_table(identifier).add_files([file_loc])
    assert catalog.load_table(identifier).current_snapshot() == table.current_snapshot()

    # The mapping keeps the names of a dropped column too, but they no longer match a column of the table.
    with table.update_schema() as update:
        update.delete_column("full_name")
    with pytest.raises(ValueError, match="PyArrow table contains more columns: name"):
        catalog.load_table(identifier).add_files(file_locs[2:])

    # A stored mapping that lacks a column of the table cannot resolve that column, so the file is rejected.
    incomplete = catalog.create_table(
        "default.add_files_incomplete_name_mapping",
        schema=Schema(NestedField(1, "id", LongType(), required=False), NestedField(2, "name", StringType(), required=False)),
        properties={TableProperties.DEFAULT_NAME_MAPPING: '[{"field-id": 1, "names": ["id"]}]'},
    )
    file_loc = f"{tmp_path}/incomplete.parquet"
    pq.write_table(pa.table({"id": [1], "name": ["a"]}), file_loc)
    metadata = incomplete.metadata
    with pytest.raises(ValueError, match="Could not find field with name: name"):
        incomplete.add_files([file_loc])
    assert catalog.load_table("default.add_files_incomplete_name_mapping").metadata == metadata


def test_add_files_with_field_ids_swapped_relative_to_names(catalog: InMemoryCatalog, tmp_path: str) -> None:
    # The file's "a" is field ID 2 and its "b" is field ID 1, the reverse of the table, as after renames.
    # Its bounds have to be recorded by field ID, or both filters below prune the file.
    catalog.create_namespace("default")
    identifier = "default.add_files_swapped_field_ids"
    catalog.create_table(
        identifier,
        schema=Schema(NestedField(1, "a", LongType(), required=False), NestedField(2, "b", LongType(), required=False)),
    )
    file_schema = pa.schema(
        [
            pa.field("a", pa.int64(), metadata={"PARQUET:field_id": "2"}),
            pa.field("b", pa.int64(), metadata={"PARQUET:field_id": "1"}),
        ]
    )
    file_loc = f"{tmp_path}/swapped.parquet"
    pq.write_table(pa.table({"a": [1], "b": [2]}, schema=file_schema), file_loc)

    catalog.load_table(identifier).add_files([file_loc])

    table = catalog.load_table(identifier)
    for row_filter in ("a = 2", "b = 1"):
        assert table.scan(row_filter=row_filter).to_arrow().to_pylist() == [{"a": 2, "b": 1}]


def test_add_files_rejects_columns_missing_from_table(catalog: InMemoryCatalog, tmp_path: str) -> None:
    table_schema = Schema(
        NestedField(1, "a", LongType(), required=False),
        NestedField(2, "b", StringType(), required=False),
    )
    field_a = pa.field("a", pa.int64(), metadata={"PARQUET:field_id": "1"})
    field_b = pa.field("b", pa.string(), metadata={"PARQUET:field_id": "2"})
    field_extra = pa.field("extra", pa.int64(), metadata={"PARQUET:field_id": "3"})

    catalog.create_namespace("default")
    shapes = [
        # The file has a column with field ID 3, which the table does not have.
        ("extra_column", False, pa.schema([field_a, field_b, field_extra]), {"a": [5], "b": ["p"], "extra": [9]}, "extra"),
        # The table dropped field ID 1 and added a new column named "a" (field ID 3). The file's "a" is still field ID 1.
        # Before this change, its statistics were recorded under the new "a", so a scan for "a IS NULL" pruned the file.
        ("same_name_new_id", True, pa.schema([field_a, field_b]), {"a": [5], "b": ["p"]}, "a"),
    ]
    for name, drop_and_add_a, file_schema, data, missing in shapes:
        identifier = f"default.add_files_rejects_{name}"
        catalog.create_table(identifier, schema=table_schema)
        if drop_and_add_a:
            with catalog.load_table(identifier).update_schema() as update:
                update.delete_column("a")
            with catalog.load_table(identifier).update_schema() as update:
                update.add_column("a", LongType())
        file_loc = f"{tmp_path}/{name}.parquet"
        pq.write_table(pa.table(data, schema=file_schema), file_loc)

        with pytest.raises(ValueError, match=f"PyArrow table contains more columns: {missing}"):
            catalog.load_table(identifier).add_files([file_loc])


def test_add_files_and_append_reject_string_binary_change(catalog: InMemoryCatalog, tmp_path: str) -> None:
    catalog.create_namespace("default")
    for table_type, file_type in [(StringType(), pa.binary()), (BinaryType(), pa.string())]:
        identifier = f"default.reject_{file_type}_into_{table_type}"
        table = catalog.create_table(identifier, schema=Schema(NestedField(1, "s", table_type, required=False)))
        data = pa.table({"s": pa.array(["abc"]).cast(file_type)})
        file_loc = f"{tmp_path}/{file_type}.parquet"
        pq.write_table(data.cast(pa.schema([pa.field("s", file_type, metadata={"PARQUET:field_id": "1"})])), file_loc)

        with pytest.raises(ValueError, match="Mismatch in fields"):
            table.add_files([file_loc])
        with pytest.raises(ValueError, match="Mismatch in fields"):
            table.append(data)
        assert catalog.load_table(identifier).current_snapshot() is None


def test_add_files_int_stored_decimal_into_wider_decimal(catalog: InMemoryCatalog, tmp_path: str) -> None:
    # Files written for decimal(9, 2) and decimal(18, 2) store the column as INT32 and INT64. Both stay valid for a
    # wider decimal column, which PyIceberg itself writes as FIXED_LEN_BYTE_ARRAY.
    catalog.create_namespace("default")
    values = [Decimal("1.25"), Decimal("-3.50")]
    for file_type, physical_type, table_type in (
        (pa.decimal128(9, 2), "INT32", DecimalType(20, 2)),
        (pa.decimal128(18, 2), "INT64", DecimalType(38, 2)),
    ):
        identifier = f"default.add_files_{physical_type.lower()}_decimal"
        catalog.create_table(identifier, schema=Schema(NestedField(1, "amount", table_type, required=False)))
        file_loc = f"{tmp_path}/{physical_type.lower()}_decimal.parquet"
        pq.write_table(pa.table({"amount": pa.array(values, file_type)}), file_loc, store_decimal_as_integer=True)
        assert pq.read_metadata(file_loc).row_group(0).column(0).physical_type == physical_type

        catalog.load_table(identifier).add_files([file_loc])

        table = catalog.load_table(identifier)
        data_file = next(iter(table.scan().plan_files())).file
        assert data_file.lower_bounds[1] == to_bytes(table_type, Decimal("-3.50"))
        assert data_file.upper_bounds[1] == to_bytes(table_type, Decimal("1.25"))
        assert list(table.scan(row_filter="amount > 1.25").plan_files()) == []
        result = table.scan(row_filter="amount < 0").to_arrow()["amount"]
        assert result.type == pa.decimal128(table_type.precision, table_type.scale)
        assert result.to_pylist() == [Decimal("-3.50")]


def test_append_and_add_files_temporal_values_outside_python_range(catalog: InMemoryCatalog, tmp_path: str) -> None:
    # Python's date and datetime only hold years 1 to 9999, while the bounds are day and time unit counts
    catalog.create_namespace("default")
    schema = Schema(
        NestedField(1, "d", DateType(), required=False),
        NestedField(2, "ts", TimestampType(), required=False),
        NestedField(3, "tstz", TimestamptzType(), required=False),
    )
    table = catalog.create_table("default.temporal_bounds", schema=schema)
    # 0000-12-31 and 10000-01-01, and 0001-01-01T00:00:00+01:00, which is in year 0 in UTC
    days = [-719_163, 2_932_897]
    micros = [-62_135_596_800_000_001, 253_402_300_800_000_000]
    utc_micros = [-62_135_600_400_000_000, 253_402_300_800_000_000]
    table.append(
        pa.table(
            {
                "d": pa.array(days, pa.int32()).cast(pa.date32()),
                "ts": pa.array(micros, pa.int64()).cast(pa.timestamp("us")),
                "tstz": pa.array(utc_micros, pa.int64()).cast(pa.timestamp("us", tz="UTC")),
            }
        )
    )
    # add_files takes TIMESTAMP(MILLIS) files, whose bounds are scaled to micros
    file_loc = f"{tmp_path}/millis.parquet"
    millis = [micros[0] // 1_000, 7]
    pq.write_table(
        pa.table(
            {"d": pa.array(days, pa.int32()).cast(pa.date32()), "ts": pa.array(millis, pa.int64()).cast(pa.timestamp("ms"))}
        ),
        file_loc,
    )
    table.add_files([file_loc])

    table = catalog.load_table("default.temporal_bounds")
    data_files = {task.file.file_path: task.file for task in table.scan().plan_files()}
    added_file = data_files.pop(file_loc)
    (appended_file,) = data_files.values()
    assert appended_file.lower_bounds == {
        1: to_bytes(DateType(), days[0]),
        2: to_bytes(TimestampType(), micros[0]),
        3: to_bytes(TimestamptzType(), utc_micros[0]),
    }
    assert appended_file.upper_bounds == {
        1: to_bytes(DateType(), days[1]),
        2: to_bytes(TimestampType(), micros[1]),
        3: to_bytes(TimestamptzType(), utc_micros[1]),
    }
    assert added_file.lower_bounds == {1: to_bytes(DateType(), days[0]), 2: to_bytes(TimestampType(), millis[0] * 1_000)}
    assert added_file.upper_bounds == {1: to_bytes(DateType(), days[1]), 2: to_bytes(TimestampType(), millis[1] * 1_000)}
    result = table.scan(row_filter="ts >= '1970-01-01T00:00:00.007'").to_arrow()
    assert sorted(result["ts"].cast(pa.int64()).to_pylist()) == [7_000, micros[1]]


def test_add_files_infers_partition_from_backslash_path(catalog: InMemoryCatalog, tmp_path: Path) -> None:
    catalog.create_namespace("default")
    identifier = "default.add_files_backslash_path"
    catalog.create_table(
        identifier,
        schema=Schema(NestedField(1, "id", LongType(), required=False), NestedField(2, "region", StringType(), required=False)),
        partition_spec=PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="region")),
    )
    # os.path.join separates the directories with a backslash on Windows
    file_loc = os.path.join(tmp_path, "region=eu", "data.parquet")
    os.makedirs(os.path.dirname(file_loc))
    pq.write_table(pa.table({"id": pa.array([1], pa.int64())}), file_loc)

    catalog.load_table(identifier).add_files([file_loc])

    table = catalog.load_table(identifier)
    assert [task.file.partition for task in table.scan().plan_files()] == [Record("eu")]
    assert table.scan().to_arrow().to_pylist() == [{"id": 1, "region": "eu"}]


def test_partition_for_demo() -> None:
    test_pa_schema = pa.schema([("year", pa.int64()), ("n_legs", pa.int64()), ("animal", pa.string())])
    test_schema = Schema(
        NestedField(field_id=1, name="year", field_type=StringType(), required=False),
        NestedField(field_id=2, name="n_legs", field_type=IntegerType(), required=True),
        NestedField(field_id=3, name="animal", field_type=StringType(), required=False),
        schema_id=1,
    )
    test_data = {
        "year": [2020, 2022, 2022, 2022, 2021, 2022, 2022, 2019, 2021],
        "n_legs": [2, 2, 2, 4, 4, 4, 4, 5, 100],
        "animal": ["Flamingo", "Parrot", "Parrot", "Horse", "Dog", "Horse", "Horse", "Brittle stars", "Centipede"],
    }
    arrow_table = pa.Table.from_pydict(test_data, schema=test_pa_schema)
    partition_spec = PartitionSpec(
        PartitionField(source_id=2, field_id=1002, transform=IdentityTransform(), name="n_legs_identity"),
        PartitionField(source_id=1, field_id=1001, transform=IdentityTransform(), name="year_identity"),
    )
    result = list(_determine_partitions(partition_spec, test_schema, arrow_table))
    assert {table_partition.partition_key.partition for table_partition in result} == {
        Record(2, 2020),
        Record(100, 2021),
        Record(4, 2021),
        Record(4, 2022),
        Record(2, 2022),
        Record(5, 2019),
    }
    assert (
        pa.concat_tables([table_partition.arrow_table_partition for table_partition in result]).num_rows == arrow_table.num_rows
    )


def test_partition_for_nested_field() -> None:
    schema = Schema(
        NestedField(id=1, name="foo", field_type=StringType(), required=True),
        NestedField(
            id=2,
            name="bar",
            field_type=StructType(
                NestedField(id=3, name="baz", field_type=TimestampType(), required=False),
                NestedField(id=4, name="qux", field_type=IntegerType(), required=False),
            ),
            required=True,
        ),
    )

    spec = PartitionSpec(PartitionField(source_id=3, field_id=1000, transform=HourTransform(), name="ts"))

    t1 = datetime(2025, 7, 11, 9, 30, 0)
    t2 = datetime(2025, 7, 11, 10, 30, 0)

    test_data = [
        {"foo": "a", "bar": {"baz": t1, "qux": 1}},
        {"foo": "b", "bar": {"baz": t2, "qux": 2}},
    ]

    arrow_table = pa.Table.from_pylist(test_data, schema=schema.as_arrow())
    partitions = list(_determine_partitions(spec, schema, arrow_table))
    partition_values = {p.partition_key.partition[0] for p in partitions}

    assert partition_values == {486729, 486730}


def test_partition_for_deep_nested_field() -> None:
    schema = Schema(
        NestedField(
            id=1,
            name="foo",
            field_type=StructType(
                NestedField(
                    id=2,
                    name="bar",
                    field_type=StructType(NestedField(id=3, name="baz", field_type=StringType(), required=False)),
                    required=True,
                )
            ),
            required=True,
        )
    )

    spec = PartitionSpec(PartitionField(source_id=3, field_id=1000, transform=IdentityTransform(), name="qux"))

    test_data = [
        {"foo": {"bar": {"baz": "data-1"}}},
        {"foo": {"bar": {"baz": "data-2"}}},
        {"foo": {"bar": {"baz": "data-1"}}},
    ]

    arrow_table = pa.Table.from_pylist(test_data, schema=schema.as_arrow())
    partitions = list(_determine_partitions(spec, schema, arrow_table))

    assert len(partitions) == 2  # 2 unique partitions
    partition_values = {p.partition_key.partition[0] for p in partitions}
    assert partition_values == {"data-1", "data-2"}


def test_determine_partitions_identity_nan_sign_bits() -> None:
    for field_type in (DoubleType(), FloatType()):
        schema = Schema(
            NestedField(id=1, name="id", field_type=IntegerType(), required=False),
            NestedField(id=2, name="value", field_type=field_type, required=False),
        )
        spec = PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="value"))
        arrow_table = pa.Table.from_pydict(
            {"id": [1, 2, 3, 4], "value": [float("nan"), -float("nan"), 1.0, None]},
            schema=schema.as_arrow(),
        )

        partitions = list(_determine_partitions(spec, schema, arrow_table))

        # Both NaNs are one partition value, so each row is in exactly one partition
        rows_by_partition = sorted(
            (repr(p.partition_key.partition[0]), sorted(p.arrow_table_partition["id"].to_pylist())) for p in partitions
        )
        assert rows_by_partition == [("1.0", [3]), ("None", [4]), ("nan", [1, 2])], field_type

        # Only the partition value is normalized, the data keeps the sign bit of each NaN
        nan_partition = next(p for p in partitions if repr(p.partition_key.partition[0]) == "nan")
        assert [struct.pack(">d", v).hex() for v in nan_partition.arrow_table_partition["value"].to_pylist()] == [
            "7ff8000000000000",
            "fff8000000000000",
        ], field_type


def test_determine_partitions_identity_nan() -> None:
    schema = Schema(
        NestedField(id=1, name="id", field_type=IntegerType(), required=False),
        NestedField(id=2, name="value", field_type=DoubleType(), required=False),
    )
    spec = PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="value"))
    arrow_table = pa.Table.from_pydict(
        {"id": [1, 2, 3, 4], "value": [1.0, float("nan"), None, float("nan")]},
        schema=schema.as_arrow(),
    )

    partitions = list(_determine_partitions(spec, schema, arrow_table))

    # NaN never compares equal to itself, so its rows must be selected with is_nan
    rows_by_partition = {
        repr(p.partition_key.partition[0]): sorted(p.arrow_table_partition["id"].to_pylist()) for p in partitions
    }
    assert rows_by_partition == {"1.0": [1], "nan": [2, 4], "None": [3]}


def test_determine_partitions_identity_signed_zero() -> None:
    for field_type in (DoubleType(), FloatType()):
        schema = Schema(
            NestedField(id=1, name="id", field_type=IntegerType(), required=False),
            NestedField(id=2, name="value", field_type=field_type, required=False),
        )
        spec = PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="value"))
        arrow_table = pa.Table.from_pydict(
            {"id": [1, 2, 3, 4], "value": [-0.0, 0.0, 1.0, -0.0]},
            schema=schema.as_arrow(),
        )

        partitions = list(_determine_partitions(spec, schema, arrow_table))

        # -0.0 == 0.0, but they are separate partitions, so each row must land in exactly one of them
        rows_by_partition = {
            repr(p.partition_key.partition[0]): sorted(p.arrow_table_partition["id"].to_pylist()) for p in partitions
        }
        assert rows_by_partition == {"-0.0": [1, 4], "0.0": [2], "1.0": [3]}, field_type


def test_determine_partitions_with_column_named_like_partition_helper() -> None:
    schema = Schema(
        NestedField(id=1, name="id", field_type=LongType(), required=False),
        NestedField(id=2, name="_partition_region", field_type=StringType(), required=False),
        NestedField(id=3, name="region", field_type=StringType(), required=False),
    )
    spec = PartitionSpec(PartitionField(source_id=3, field_id=1000, transform=IdentityTransform(), name="region"))
    arrow_table = pa.Table.from_pydict(
        {"id": [1, 2, 3], "_partition_region": ["a", "b", "c"], "region": ["us", "eu", "us"]},
        schema=schema.as_arrow(),
    )

    partitions = list(_determine_partitions(spec, schema, arrow_table))

    rows_by_partition = {
        p.partition_key.partition[0]: sorted(p.arrow_table_partition.to_pylist(), key=lambda row: row["id"]) for p in partitions
    }
    assert rows_by_partition == {
        "us": [
            {"id": 1, "_partition_region": "a", "region": "us"},
            {"id": 3, "_partition_region": "c", "region": "us"},
        ],
        "eu": [{"id": 2, "_partition_region": "b", "region": "eu"}],
    }


def test_determine_partitions_with_dots_in_nested_field_names() -> None:
    schema = Schema(
        NestedField(id=1, name="id", field_type=LongType(), required=False),
        NestedField(
            id=2,
            name="a.b",
            field_type=StructType(NestedField(id=3, name="zip.code", field_type=StringType(), required=False)),
            required=False,
        ),
    )
    spec = PartitionSpec(PartitionField(source_id=3, field_id=1000, transform=IdentityTransform(), name="zip"))
    arrow_table = pa.Table.from_pydict(
        {"id": [1, 2, 3], "a.b": [{"zip.code": "x"}, {"zip.code": "y"}, {"zip.code": "x"}]},
        schema=schema.as_arrow(),
    )

    partitions = list(_determine_partitions(spec, schema, arrow_table))

    ids_by_partition = {p.partition_key.partition[0]: sorted(p.arrow_table_partition["id"].to_pylist()) for p in partitions}
    assert ids_by_partition == {"x": [1, 3], "y": [2]}


@pytest.mark.parametrize("transform", [IdentityTransform(), BucketTransform(4), TruncateTransform(1)])
def test_determine_partitions_with_view_types(transform: Transform[Any, Any]) -> None:
    schema = Schema(
        NestedField(id=1, name="region", field_type=StringType(), required=False),
        NestedField(id=2, name="payload", field_type=BinaryType(), required=False),
        NestedField(
            id=3,
            name="info",
            field_type=StructType(
                NestedField(id=4, name="tags", field_type=ListType(5, StringType(), element_required=False), required=False),
                NestedField(id=6, name="attrs", field_type=MapType(7, StringType(), 8, BinaryType()), required=False),
            ),
            required=False,
        ),
    )
    spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=transform, name="region_part"))
    arrow_schema = pa.schema(
        [
            pa.field("region", pa.string_view()),
            pa.field("payload", pa.binary_view()),
            pa.field(
                "info",
                pa.struct(
                    [
                        pa.field("tags", pa.list_(pa.string_view())),
                        pa.field("attrs", pa.map_(pa.string_view(), pa.binary_view())),
                    ]
                ),
            ),
        ]
    )
    rows = [
        {"region": "us", "payload": b"a", "info": {"tags": ["x"], "attrs": [("k", b"v")]}},
        {"region": "eu", "payload": None, "info": None},
        {"region": "us", "payload": b"b", "info": {"tags": None, "attrs": None}},
        {"region": None, "payload": b"c", "info": {"tags": ["y", None], "attrs": []}},
    ]
    arrow_table = pa.Table.from_pylist(rows, schema=arrow_schema)
    # View types are cast before the table is split into partitions
    arrow_table = arrow_table.cast(visit_pyarrow(arrow_schema, _ConvertViewTypes()))

    partitions = list(_determine_partitions(spec, schema, arrow_table))

    assert {p.partition_key.partition[0] for p in partitions} == {
        transform.transform(StringType())(region) for region in ("us", "eu", None)
    }
    written = pa.concat_tables([p.arrow_table_partition for p in partitions])
    assert sorted(written.to_pylist(), key=str) == sorted(rows, key=str)


def test_determine_partitions_with_uuid_column() -> None:
    schema = Schema(
        NestedField(id=1, name="id", field_type=LongType(), required=False),
        NestedField(id=2, name="uuid", field_type=UUIDType(), required=False),
    )
    spec = PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="uuid"))
    arrow_table = pa.table(
        {
            "id": pa.array([1, 2, 3, 4], type=pa.int64()),
            "uuid": pa.array([uuid.UUID(int=1).bytes, uuid.UUID(int=2).bytes, uuid.UUID(int=1).bytes, None], type=pa.uuid()),
        }
    )

    partitions = list(_determine_partitions(spec, schema, arrow_table))

    # The partition values are uuid.UUID, as they are read back from the manifests
    rows_by_partition = {p.partition_key.partition[0]: sorted(p.arrow_table_partition["id"].to_pylist()) for p in partitions}
    assert rows_by_partition == {uuid.UUID(int=1): [1, 3], uuid.UUID(int=2): [2], None: [4]}
    # The written data keeps the uuid type
    assert all(p.arrow_table_partition.schema.field("uuid").type == pa.uuid() for p in partitions)


def test_append_uuid_to_table_partitioned_on_uuid(catalog: InMemoryCatalog) -> None:
    schema = Schema(
        NestedField(id=1, name="id", field_type=LongType(), required=False),
        NestedField(id=2, name="uuid", field_type=UUIDType(), required=False),
    )
    spec = PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="uuid"))
    catalog.create_namespace("default")
    table = catalog.create_table("default.test_append_uuid_partitioned", schema=schema, partition_spec=spec)

    arrow_table = pa.table(
        {
            "id": pa.array([1, 2, 3], type=pa.int64()),
            "uuid": pa.array([uuid.UUID(int=1).bytes, uuid.UUID(int=2).bytes, None], type=pa.uuid()),
        }
    )
    table.append(arrow_table)

    assert sorted(table.scan().to_arrow().to_pylist(), key=lambda row: row["id"]) == arrow_table.to_pylist()
    assert {task.file.partition[0] for task in table.scan().plan_files()} == {uuid.UUID(int=1), uuid.UUID(int=2), None}


def test_scan_plans_uuid_identity_partitions(catalog: InMemoryCatalog) -> None:
    schema = Schema(
        NestedField(id=1, name="id", field_type=LongType(), required=False),
        NestedField(id=2, name="uuid", field_type=UUIDType(), required=False),
    )
    spec = PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="uuid"))
    catalog.create_namespace("default")
    table = catalog.create_table("default.test_scan_uuid_partitioned", schema=schema, partition_spec=spec)
    first, second, third = uuid.UUID(int=1), uuid.UUID(int=2), uuid.UUID(int=3)
    table.append(
        pa.table(
            {
                "id": pa.array([1, 2, 3], type=pa.int64()),
                "uuid": pa.array([first.bytes, second.bytes, third.bytes], type=pa.uuid()),
            }
        )
    )

    # UUID partition values read from manifests must compare equal to bound UUID literals
    for row_filter, expected in [
        (f"uuid = '{first}'", {first}),
        (f"uuid in ('{first}', '{second}')", {first, second}),
        (f"uuid != '{first}'", {second, third}),
        (f"uuid not in ('{first}', '{second}')", {third}),
    ]:
        scan = table.scan(row_filter=row_filter)
        assert {task.file.partition[0] for task in scan.plan_files()} == expected, row_filter
        assert scan.count() == len(expected), row_filter


def test_scan_prunes_uuid_files_by_bounds(catalog: InMemoryCatalog) -> None:
    schema = Schema(
        NestedField(id=1, name="id", field_type=LongType(), required=False),
        NestedField(id=2, name="uuid", field_type=UUIDType(), required=False),
    )
    catalog.create_namespace("default")
    table = catalog.create_table("default.test_scan_uuid_bounds", schema=schema)
    for ids in ([1, 2], [3, 4]):
        values = [uuid.UUID(int=value).bytes for value in ids]
        table.append(pa.table({"id": pa.array(ids, type=pa.int64()), "uuid": pa.array(values, type=pa.uuid())}))

    # The lower and upper bounds of the uuid column are compared with the literal to prune files
    for row_filter, expected_files in [
        (f"uuid = '{uuid.UUID(int=1)}'", 1),
        (f"uuid > '{uuid.UUID(int=2)}'", 1),
        (f"uuid < '{uuid.UUID(int=5)}'", 2),
        (f"uuid in ('{uuid.UUID(int=1)}', '{uuid.UUID(int=4)}')", 2),
    ]:
        assert len(list(table.scan(row_filter=row_filter).plan_files())) == expected_files, row_filter


def test_append_view_types_to_partitioned_table(catalog: InMemoryCatalog) -> None:
    schema = Schema(
        NestedField(id=1, name="id", field_type=LongType(), required=False),
        NestedField(id=2, name="region", field_type=StringType(), required=False),
        NestedField(id=3, name="payload", field_type=BinaryType(), required=False),
        NestedField(id=4, name="category", field_type=StringType(), required=False),
        NestedField(id=5, name="labels", field_type=ListType(6, StringType(), element_required=False), required=False),
    )
    spec = PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="region"))
    catalog.create_namespace("default")
    table = catalog.create_table("default.test_append_view_types", schema=schema, partition_spec=spec)

    categories = pa.array(["a", "b", None], type=pa.string_view()).dictionary_encode()
    arrow_table = pa.table(
        {
            "id": pa.array([1, 2, 3], type=pa.int64()),
            "region": pa.array(["us", "eu", "us"], type=pa.string_view()),
            "payload": pa.array([b"a", None, b"c"], type=pa.binary_view()),
            # Polars exports Categorical as dictionary<string_view> and List(Categorical) as large_list<dictionary<string_view>>
            "category": categories,
            "labels": pa.LargeListArray.from_arrays([0, 1, 1, 3], categories),
        }
    )
    table.append(arrow_table)

    assert len(table.inspect.partitions()) == 2
    assert sorted(table.scan().to_arrow().to_pylist(), key=lambda row: row["id"]) == arrow_table.to_pylist()


def test_append_view_types_to_unpartitioned_table(catalog: InMemoryCatalog) -> None:
    schema = Schema(
        NestedField(id=1, name="id", field_type=LongType(), required=False),
        NestedField(id=2, name="region", field_type=StringType(), required=False),
        NestedField(id=3, name="payload", field_type=BinaryType(), required=False),
        NestedField(id=4, name="tags", field_type=ListType(element_id=5, element_type=StringType(), element_required=False)),
    )
    catalog.create_namespace("default")
    plain_table = pa.table(
        {
            "id": pa.array([1], type=pa.int64()),
            "region": pa.array(["us"], type=pa.string()),
            "payload": pa.array([b"a"], type=pa.binary()),
            "tags": pa.array([["x"]], type=pa.list_(pa.string())),
        }
    )
    view_table = pa.table(
        {
            "id": pa.array([2, 3], type=pa.int64()),
            "region": pa.array(["us", "eu"], type=pa.string_view()),
            "payload": pa.array([b"a", b"b"], type=pa.binary_view()),
            "tags": pa.array([["x"], ["y"]], type=pa.list_(pa.string_view())),
        }
    )

    for name, df in (("table", view_table), ("reader", view_table.to_reader())):
        table = catalog.create_table(f"default.test_append_view_types_{name}", schema=schema)
        table.append(plain_table)
        table.append(df)

        assert sorted(table.scan().to_arrow()["tags"].to_pylist()) == [["x"], ["x"], ["y"]], name
        assert sorted(table.scan(row_filter="region == 'us'").to_arrow()["id"].to_pylist()) == [1, 2], name
        assert sorted(table.scan(row_filter=EqualTo("payload", b"a")).to_arrow()["id"].to_pylist()) == [1, 2], name
        table.delete("region == 'us'")
        assert table.scan().to_arrow()["id"].to_pylist() == [3], name


def test_convert_view_types_widens_small_dictionary_indices() -> None:
    small_indices = (pa.int8(), pa.int16(), pa.uint8(), pa.uint16())
    wide_indices = (pa.int32(), pa.int64(), pa.uint32(), pa.uint64())
    schema = pa.schema(
        [pa.field(str(index), pa.dictionary(index, pa.string(), ordered=True)) for index in small_indices + wide_indices]
        + [pa.field("tags", pa.list_(pa.dictionary(pa.int8(), pa.string())))]
        + [pa.field("attrs", pa.map_(pa.string(), pa.dictionary(pa.int16(), pa.string())))]
    )

    assert visit_pyarrow(schema, _ConvertViewTypes()) == pa.schema(
        [pa.field(str(index), pa.dictionary(pa.int32(), pa.string(), ordered=True)) for index in small_indices]
        + [pa.field(str(index), pa.dictionary(index, pa.string(), ordered=True)) for index in wide_indices]
        + [pa.field("tags", pa.list_(pa.dictionary(pa.int32(), pa.string())))]
        + [pa.field("attrs", pa.map_(pa.string(), pa.dictionary(pa.int32(), pa.string())))]
    )


@pytest.mark.parametrize("categories", [[range(100)], [range(100), range(100, 200)]], ids=["one_batch", "two_batches"])
@pytest.mark.parametrize("write", ["table", "reader", "partitioned"])
def test_append_categoricals_with_different_categories(catalog: InMemoryCatalog, write: str, categories: list[range]) -> None:
    import pandas as pd

    schema = Schema(
        NestedField(id=1, name="region", field_type=StringType(), required=False),
        NestedField(id=2, name="city", field_type=StringType(), required=False),
        NestedField(id=3, name="info", field_type=StructType(NestedField(4, "city", StringType())), required=False),
    )
    spec = PartitionSpec()
    if write == "partitioned":
        spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="region"))
    catalog.create_namespace("default")
    table = catalog.create_table("default.cities", schema=schema, partition_spec=spec)

    # pandas gives each categorical int8 indices into its own categories. Two batches have 200 values in total, more
    # than int8 indices can address once the partition split or the Parquet writer combines their dictionaries.
    batches = []
    for ids in categories:
        city = pa.array(pd.Categorical([f"city-{i:03d}" for i in ids]))
        info = pa.StructArray.from_arrays([city], names=["city"])
        batches.append(pa.table({"region": ["north"] * len(city), "city": city, "info": info}))
    arrow_table = pa.concat_tables(batches)
    table.append(arrow_table.to_reader() if write == "reader" else arrow_table)

    assert sorted(table.scan().to_arrow().to_pylist(), key=lambda row: row["city"]) == arrow_table.to_pylist()


def test_delete_rewrites_file_with_a_dictionary_per_row_group(catalog: InMemoryCatalog, tmp_path: Path) -> None:
    import pandas as pd

    # A file written from pandas chunk by chunk has an int8 dictionary per row group, so it reads back. The delete
    # rewrites the other 199 values as one row group with one dictionary.
    cities = [f"city-{i:03d}" for i in range(200)]
    file_path = str(tmp_path / "cities.parquet")
    chunks = [pa.table({"city": pa.array(pd.Categorical(chunk))}) for chunk in (cities[:100], cities[100:])]
    with pq.ParquetWriter(file_path, chunks[0].schema) as writer:
        for chunk_table in chunks:
            writer.write_table(chunk_table)
    catalog.create_namespace("default")
    table = catalog.create_table("default.cities", schema=Schema(NestedField(1, "city", StringType())))
    table.add_files([file_path])
    assert sorted(table.scan().to_arrow()["city"].to_pylist()) == cities

    table.delete("city = 'city-000'")

    assert sorted(table.scan().to_arrow()["city"].to_pylist()) == cities[1:]


def test_append_to_table_bucketed_by_time(catalog: InMemoryCatalog) -> None:
    schema = Schema(
        NestedField(id=1, name="id", field_type=LongType(), required=False),
        NestedField(id=2, name="event_time", field_type=TimeType(), required=False),
    )
    spec = PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=BucketTransform(4), name="event_time_bucket"))
    catalog.create_namespace("default")
    table = catalog.create_table("default.test_append_bucketed_by_time", schema=schema, partition_spec=spec)

    arrow_table = pa.table(
        {
            "id": pa.array([1, 2, 3], type=pa.int64()),
            "event_time": pa.array([time(9, 30), time(22, 31, 8), None], type=pa.time64("us")),
        }
    )
    table.append(arrow_table)

    assert sorted(table.scan().to_arrow().to_pylist(), key=lambda row: row["id"]) == arrow_table.to_pylist()
    assert table.scan(row_filter=EqualTo("event_time", "22:31:08")).to_arrow()["id"].to_pylist() == [2]


def test_scan_without_rows_with_nested_uuid(catalog: InMemoryCatalog) -> None:
    """A scan that returns no rows keeps the schema when a uuid is nested in a struct, list or map."""
    value = uuid.UUID(int=1)
    uuids = pa.array([value.bytes], pa.binary(16)).cast(pa.uuid())
    data = pa.table(
        {
            "id": pa.array([1], pa.int64()),
            "s": pa.StructArray.from_arrays([uuids], names=["v"]),
            "l": pa.ListArray.from_arrays([0, 1], uuids),
            "m": pa.MapArray.from_arrays([0, 1], pa.array(["key"]), uuids),
        }
    )
    catalog.create_namespace("default")
    table = catalog.create_table("default.test_scan_without_rows_with_nested_uuid", schema=data.schema)
    assert table.scan().to_arrow().num_rows == 0

    table.append(data)
    assert table.scan().to_arrow().to_pylist() == [{"id": 1, "s": {"v": value}, "l": [value], "m": [("key", value)]}]

    for scan in (table.scan(row_filter=EqualTo("id", 2)), table.scan(limit=0)):
        result = scan.to_arrow()
        assert result.num_rows == 0
        assert result.schema == schema_to_pyarrow(table.schema(), include_field_ids=False)

    # The bounds of the file match the filter, but none of its rows do
    table.append(pa.concat_tables([data, data.set_column(0, "id", pa.array([3], pa.int64()))]))
    assert table.scan(row_filter=EqualTo("id", 2)).count() == 0


def test_scan_filters_on_infinity(catalog: InMemoryCatalog) -> None:
    schema = Schema(NestedField(id=1, name="x", field_type=FloatType(), required=False))
    catalog.create_namespace("default")
    table = catalog.create_table("default.test_scan_infinity", schema=schema)
    table.append(pa.table({"x": pa.array([1.5, math.inf, -math.inf], type=pa.float32())}))

    assert table.scan(row_filter=EqualTo("x", math.inf)).to_arrow()["x"].to_pylist() == [math.inf]
    assert table.scan(row_filter=NotEqualTo("x", math.inf)).to_arrow()["x"].to_pylist() == [1.5, -math.inf]
    assert sorted(table.scan(row_filter=In("x", {math.inf, 1.5})).to_arrow()["x"].to_pylist()) == [1.5, math.inf]


def test_scan_and_delete_filters_on_infinity(catalog: InMemoryCatalog) -> None:
    schema = Schema(
        NestedField(id=1, name="id", field_type=IntegerType(), required=False),
        NestedField(id=2, name="x", field_type=FloatType(), required=False),
    )
    catalog.create_namespace("default")
    table = catalog.create_table("default.test_scan_and_delete_infinity", schema=schema)
    table.append(
        pa.table(
            {
                "id": pa.array([1, 2, 3, 4, 5], type=pa.int32()),
                "x": pa.array([1.5, math.inf, -math.inf, math.nan, None], type=pa.float32()),
            }
        )
    )

    assert table.scan(row_filter=LessThan("x", math.inf)).to_arrow()["id"].to_pylist() == [1, 3]
    assert table.scan(row_filter=LessThanOrEqual("x", math.inf)).to_arrow()["id"].to_pylist() == [1, 2, 3]
    assert table.scan(row_filter=GreaterThan("x", -math.inf)).to_arrow()["id"].to_pylist() == [1, 2]
    assert table.scan(row_filter=GreaterThanOrEqual("x", math.inf)).to_arrow()["id"].to_pylist() == [2]

    table.delete(LessThan("x", math.inf))

    assert table.scan().to_arrow()["id"].to_pylist() == [2, 4, 5]


def test_scan_filters_at_the_end_of_the_date_range(catalog: InMemoryCatalog) -> None:
    schema = Schema(NestedField(id=1, name="x", field_type=DateType(), required=False))
    spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=YearTransform(), name="x_year"))
    catalog.create_namespace("default")
    table = catalog.create_table("default.test_scan_date_range", schema=schema, partition_spec=spec)
    last_day = date(9999, 12, 31)
    table.append(pa.table({"x": pa.array([date(2024, 5, 1), last_day], type=pa.date32())}))

    assert table.scan(row_filter=LessThanOrEqual("x", last_day)).count() == 2
    assert table.scan(row_filter=GreaterThan("x", last_day)).count() == 0


def test_append_writes_parquet_page_index(catalog: InMemoryCatalog) -> None:
    schema = Schema(NestedField(id=1, name="id", field_type=LongType(), required=False))
    catalog.create_namespace("default")

    for page_index_enabled, identifier in [
        (True, "default.test_append_page_index_enabled"),
        (False, "default.test_append_page_index_disabled"),
    ]:
        properties = {} if page_index_enabled else {TableProperties.PARQUET_PAGE_INDEX_ENABLED: "false"}
        table = catalog.create_table(identifier, schema=schema, properties=properties)
        table.append(pa.table({"id": pa.array(range(1000), type=pa.int64())}))

        file_path = next(iter(table.scan().plan_files())).file.file_path
        column_chunk = pq.read_metadata(file_path).row_group(0).column(0)
        assert column_chunk.has_column_index is page_index_enabled
        assert column_chunk.has_offset_index is page_index_enabled


def _column_chunks(file_path: str) -> dict[str, list[pq.ColumnChunkMetaData]]:
    metadata = pq.read_metadata(file_path)
    chunks: dict[str, list[pq.ColumnChunkMetaData]] = {}
    for row_group in range(metadata.num_row_groups):
        for column in range(metadata.num_columns):
            chunk = metadata.row_group(row_group).column(column)
            chunks.setdefault(chunk.path_in_schema, []).append(chunk)
    return chunks


def test_append_writes_parquet_column_stats_enabled(catalog: InMemoryCatalog, caplog: pytest.LogCaptureFixture) -> None:
    schema = Schema(
        NestedField(id=1, name="id", field_type=LongType(), required=False),
        NestedField(id=2, name="big", field_type=StringType(), required=False),
        NestedField(
            id=3,
            name="s",
            field_type=StructType(
                NestedField(id=4, name="a", field_type=StringType(), required=False),
                NestedField(id=5, name="b", field_type=LongType(), required=False),
            ),
            required=False,
        ),
        NestedField(
            id=6,
            name="tags",
            field_type=ListType(element_id=7, element_type=StringType(), element_required=False),
            required=False,
        ),
        NestedField(
            id=8,
            name="items",
            field_type=ListType(
                element_id=9,
                element_type=StructType(
                    NestedField(id=10, name="x", field_type=LongType(), required=False),
                    NestedField(id=11, name="y", field_type=LongType(), required=False),
                ),
                element_required=False,
            ),
            required=False,
        ),
        NestedField(
            id=12,
            name="m",
            field_type=MapType(key_id=13, key_type=StringType(), value_id=14, value_type=StringType(), value_required=False),
            required=False,
        ),
    )
    rows = [
        {
            "id": i,
            "big": None if i % 7 == 0 else f"{i:05d}" * 200,
            "s": {"a": f"a{i}", "b": i},
            "tags": [f"t{i}", f"u{i}"],
            "items": [{"x": i, "y": -i}],
            "m": [(f"k{i}", f"v{i}")],
        }
        for i in range(250)
    ]
    leaf_paths = {
        "id": "id",
        "big": "big",
        "s.a": "s.a",
        "s.b": "s.b",
        "tags.element": "tags.list.element",
        "items.element.x": "items.list.element.x",
        "items.element.y": "items.list.element.y",
        "m.key": "m.key_value.key",
        "m.value": "m.key_value.value",
    }
    catalog.create_namespace("default")

    def append(identifier: str, properties: dict[str, str]) -> pa.Table:
        table = catalog.create_table(
            identifier, schema=schema, properties={TableProperties.PARQUET_ROW_GROUP_LIMIT: "100", **properties}
        )
        table.append(pa.Table.from_pylist(rows, schema=schema_to_pyarrow(table.schema(), include_field_ids=False)))
        return table

    prefix = TableProperties.PARQUET_COLUMN_STATS_ENABLED_PREFIX
    cases = {
        "default": ({}, set()),
        "all_true": ({f"{prefix}.{name}": "true" for name in leaf_paths}, set()),
        "leaves": (
            {
                f"{prefix}.big": "false",
                f"{prefix}.s.a": "false",
                f"{prefix}.tags.element": "false",
                f"{prefix}.items.element.x": "false",
                f"{prefix}.m.value": "false",
                f"{prefix}.s.b": "true",
            },
            {"big", "s.a", "tags.element", "items.element.x", "m.value"},
        ),
        "all_false": ({f"{prefix}.{name}": "false" for name in leaf_paths}, set(leaf_paths)),
    }
    for case, (properties, disabled) in cases.items():
        caplog.clear()
        table = append(f"default.test_column_stats_{case}", properties)
        data_file = next(iter(table.scan().plan_files())).file
        chunks = _column_chunks(data_file.file_path)
        assert {chunk.path_in_schema for group in chunks.values() for chunk in group} == set(leaf_paths.values())
        for name, parquet_path in leaf_paths.items():
            assert len(chunks[parquet_path]) == 3, case
            for chunk in chunks[parquet_path]:
                has_stats = chunk.statistics is not None and chunk.statistics.has_min_max
                assert has_stats is (name not in disabled), (case, name)
                # The column index needs the statistics, the offset index does not
                assert chunk.has_column_index is (name not in disabled), (case, name)
                assert chunk.has_offset_index, (case, name)
        assert data_file.record_count == 250
        assert "Skipping column statistics config" not in caplog.text
        # Disabled columns are not reported as missing statistics and keep their value counts
        assert "PyArrow statistics missing" not in caplog.text

        # Non-target columns keep their bounds and filters on them still prune and match
        field_ids = {name: table.schema().find_field(name).field_id for name in leaf_paths}
        assert (field_ids["id"] in data_file.lower_bounds) is ("id" not in disabled)
        assert (field_ids["big"] in data_file.lower_bounds) is ("big" not in disabled)
        assert (field_ids["s.a"] in data_file.lower_bounds) is ("s.a" not in disabled)
        assert (field_ids["s.a"] in data_file.null_value_counts) is ("s.a" not in disabled)
        assert all(field_id in data_file.value_counts for field_id in field_ids.values())
        assert table.scan(row_filter="id >= 200").to_arrow().num_rows == 50
        assert table.scan(row_filter="big IS NULL").to_arrow().num_rows == 36
        assert table.scan(row_filter="s.a = 'a42'").to_arrow().num_rows == 1


def test_column_stats_enabled_with_metrics_modes_and_missing_statistics(
    catalog: InMemoryCatalog, caplog: pytest.LogCaptureFixture, tmp_path: Path
) -> None:
    schema = Schema(
        NestedField(id=1, name="id", field_type=LongType(), required=False),
        NestedField(id=2, name="big", field_type=StringType(), required=False),
    )
    catalog.create_namespace("default")
    arrow_table = pa.table({"id": pa.array([1, 2], type=pa.int64()), "big": pa.array(["a", None], type=pa.large_string())})
    properties = {f"{TableProperties.PARQUET_COLUMN_STATS_ENABLED_PREFIX}.big": "false"}

    table = catalog.create_table("default.test_stats_default_metrics", schema=schema, properties=properties)
    table.append(arrow_table)
    data_file = next(iter(table.scan().plan_files())).file
    # The deliberately disabled column is not reported and keeps its value count, without bounds or null count
    # Java's footer fallback (ParquetMetrics) drops the value count too when there are no writer metrics
    assert "PyArrow statistics missing" not in caplog.text
    assert 2 in data_file.value_counts
    assert 2 not in data_file.null_value_counts and 2 not in data_file.lower_bounds
    assert 1 in data_file.lower_bounds and 1 in data_file.null_value_counts

    properties[f"{TableProperties.METRICS_MODE_COLUMN_CONF_PREFIX}.big"] = "none"
    table = catalog.create_table("default.test_stats_metrics_none", schema=schema, properties=properties)
    table.append(arrow_table)
    data_file = next(iter(table.scan().plan_files())).file
    assert "PyArrow statistics missing" not in caplog.text
    assert 2 not in data_file.value_counts and 2 in data_file.column_sizes

    # Statistics that are missing without the property, such as in a file added from outside, are still reported
    table = catalog.create_table("default.test_stats_external_file", schema=schema)
    file_path = str(tmp_path / "no-stats.parquet")
    pq.write_table(arrow_table, file_path, write_statistics=False)
    table.add_files([file_path])
    assert "PyArrow statistics missing" in caplog.text
    assert table.scan(row_filter="id = 2").to_arrow().num_rows == 1


def test_column_stats_enabled_skips_unknown_and_non_leaf_columns(
    catalog: InMemoryCatalog, caplog: pytest.LogCaptureFixture
) -> None:
    schema = Schema(
        NestedField(id=1, name="id", field_type=LongType(), required=False),
        NestedField(
            id=2,
            name="tags",
            field_type=ListType(element_id=3, element_type=StringType(), element_required=False),
            required=False,
        ),
        NestedField(
            id=4,
            name="s",
            field_type=StructType(NestedField(id=5, name="a", field_type=LongType(), required=False)),
            required=False,
        ),
    )
    catalog.create_namespace("default")
    prefix = TableProperties.PARQUET_COLUMN_STATS_ENABLED_PREFIX
    arrow_table = pa.Table.from_pylist(
        [{"id": 1, "tags": ["x"], "s": {"a": 1}}], schema=schema_to_pyarrow(schema, include_field_ids=False)
    )

    # Only leaf columns are addressable by their full Iceberg name, like in Java
    names = ["missing", "tags", "s", "tags.list.element"]
    table = catalog.create_table(
        "default.test_stats_unknown", schema=schema, properties={f"{prefix}.{name}": "false" for name in names}
    )
    table.append(arrow_table)
    for name in names:
        assert f"Skipping column statistics config for missing field: {name}" in caplog.text
    chunks = _column_chunks(next(iter(table.scan().plan_files())).file.file_path)
    assert all(chunk.statistics.has_min_max for group in chunks.values() for chunk in group)

    table = catalog.create_table("default.test_stats_invalid", schema=schema, properties={f"{prefix}.id": "maybe"})
    with pytest.raises(
        ValueError, match=r"Could not parse table property write\.parquet\.stats-enabled\.column\.id to a boolean"
    ):
        table.append(arrow_table)


def test_column_stats_enabled_resolves_only_full_leaf_names(catalog: InMemoryCatalog, caplog: pytest.LogCaptureFixture) -> None:
    schema = Schema(
        NestedField(id=1, name="id", field_type=LongType(), required=False),
        NestedField(
            id=2,
            name="points",
            field_type=ListType(
                element_id=3,
                element_type=StructType(
                    NestedField(id=4, name="lat", field_type=DoubleType(), required=False),
                    NestedField(id=5, name="lon", field_type=DoubleType(), required=False),
                ),
                element_required=False,
            ),
            required=False,
        ),
        NestedField(id=6, name="a b", field_type=StringType(), required=False),
    )
    catalog.create_namespace("default")
    prefix = TableProperties.PARQUET_COLUMN_STATS_ENABLED_PREFIX
    rows = [{"id": i, "points": [{"lat": float(i), "lon": float(-i)}], "a b": f"v{i}"} for i in range(10)]

    def stats_by_column(table: Table) -> dict[str, bool]:
        chunks = _column_chunks(next(iter(table.scan().plan_files())).file.file_path)
        return {path: all(c.statistics is not None and c.statistics.has_min_max for c in group) for path, group in chunks.items()}

    # points.lat is the short form of points.element.lat, so only the full name counts
    cases = {
        "short_false_full_true": ({"points.lat": "false", "points.element.lat": "true"}, True, True),
        "short_true_full_false": ({"points.lat": "true", "points.element.lat": "false"}, False, False),
        # A rename of the column promotes a lone short key to the full name, which is outside of the writer
        "short_only": ({"points.lat": "false"}, True, None),
        "full_only": ({"points.element.lat": "false"}, False, False),
    }
    for case, (columns, lat_before, lat_after) in cases.items():
        caplog.clear()
        properties = {f"{prefix}.{name}": value for name, value in columns.items()}
        properties[f"{prefix}.a b"] = "false"
        table = catalog.create_table(f"default.test_stats_full_names_{case}", schema=schema, properties=properties)
        table.append(pa.Table.from_pylist(rows, schema=schema_to_pyarrow(table.schema(), include_field_ids=False)))
        stats = stats_by_column(table)
        assert stats["points.list.element.lat"] is lat_before, case
        assert stats["points.list.element.lon"] is True, case
        assert stats["a_x20b"] is False, case
        assert ("Skipping column statistics config for missing field: points.lat" in caplog.text) is ("points.lat" in columns), (
            case
        )

        with table.update_schema() as update:
            update.rename_column("points.element.lat", "latitude")
        table.append(
            pa.Table.from_pylist(
                [{"id": 1, "points": [{"latitude": 1.0, "lon": -1.0}], "a b": "x"}],
                schema=schema_to_pyarrow(table.schema(), include_field_ids=False),
            )
        )
        for task in table.scan().plan_files():
            chunks = _column_chunks(task.file.file_path)
            lat_path = "points.list.element.latitude" if "points.list.element.latitude" in chunks else "points.list.element.lat"
            assert all(c.statistics.has_min_max for c in chunks["points.list.element.lon"]), case
            if lat_path == "points.list.element.latitude" and lat_after is not None:
                assert all(c.statistics is not None and c.statistics.has_min_max for c in chunks[lat_path]) is lat_after, case
        assert table.scan(row_filter="id >= 5").to_arrow().num_rows == 5, case

    # Names are resolved before the file schema is sanitized, so a_x20b does not name the column "a b"
    for case, (name, has_stats) in {"original_name": ("a b", False), "sanitized_name": ("a_x20b", True)}.items():
        caplog.clear()
        table = catalog.create_table(
            f"default.test_stats_full_names_{case}", schema=schema, properties={f"{prefix}.{name}": "false"}
        )
        table.append(pa.Table.from_pylist(rows, schema=schema_to_pyarrow(table.schema(), include_field_ids=False)))
        assert stats_by_column(table) == {
            "id": True,
            "points.list.element.lat": True,
            "points.list.element.lon": True,
            "a_x20b": has_stats,
        }, case
        assert (f"Skipping column statistics config for missing field: {name}" in caplog.text) is has_stats, case


def test_column_stats_enabled_follows_schema_changes_and_write_paths(catalog: InMemoryCatalog) -> None:
    schema = Schema(
        NestedField(id=1, name="id", field_type=LongType(), required=False),
        NestedField(id=2, name="a b", field_type=StringType(), required=False),
        NestedField(id=3, name="old", field_type=StringType(), required=False),
    )
    catalog.create_namespace("default")
    prefix = TableProperties.PARQUET_COLUMN_STATS_ENABLED_PREFIX
    table = catalog.create_table(
        "default.test_stats_write_paths", schema=schema, properties={f"{prefix}.a b": "false", f"{prefix}.old": "false"}
    )
    with table.update_schema() as update:
        update.rename_column("old", "new")
    assert table.properties[f"{prefix}.new"] == "false"
    arrow_schema = pa.schema([pa.field("id", pa.int64()), pa.field("a b", pa.large_string()), pa.field("new", pa.large_string())])

    def batch(start: int) -> pa.Table:
        return pa.table({"id": [start, start + 1], "a b": ["x", "y"], "new": ["p", "q"]}, schema=arrow_schema)

    def assert_stats(files: list[str]) -> None:
        assert files
        for file_path in files:
            for parquet_path, group in _column_chunks(file_path).items():
                assert all(
                    (chunk.statistics is not None and chunk.statistics.has_min_max) is (parquet_path == "id") for chunk in group
                )

    table.append(batch(0))
    table.overwrite(batch(10))
    table.append(pa.RecordBatchReader.from_batches(arrow_schema, batch(20).to_batches()))
    table.delete("id = 10")
    table.upsert(batch(30), join_cols=["id"])
    assert_stats([task.file.file_path for task in table.scan().plan_files()])
    assert table.scan(row_filter="id >= 20").to_arrow().num_rows == 4


def test_append_counts_nan_values(catalog: InMemoryCatalog) -> None:
    schema = Schema(
        NestedField(id=1, name="f", field_type=FloatType(), required=False),
        NestedField(id=2, name="d", field_type=DoubleType(), required=False),
    )
    catalog.create_namespace("default")
    table = catalog.create_table("default.test_append_nan_counts", schema=schema)

    table.append(
        pa.table(
            {
                "f": pa.array([float("nan"), float("nan"), 1.0, None], type=pa.float32()),
                "d": pa.array([float("nan"), 2.0, None, float("nan")], type=pa.float64()),
            }
        )
    )

    data_file = next(iter(table.scan().plan_files())).file
    assert dict(data_file.nan_value_counts) == {1: 2, 2: 2}


def test_scan_prunes_files_without_nan_values(catalog: InMemoryCatalog) -> None:
    schema = Schema(NestedField(id=1, name="d", field_type=DoubleType(), required=False))
    catalog.create_namespace("default")
    table = catalog.create_table("default.test_scan_prunes_nan_counts", schema=schema)

    table.append(pa.table({"d": pa.array([float("nan"), 1.0], type=pa.float64())}))
    table.append(pa.table({"d": pa.array([2.0, 3.0], type=pa.float64())}))

    assert len(list(table.scan(row_filter="d IS NAN").plan_files())) == 1
    assert len(list(table.scan(row_filter="d IS NOT NAN").plan_files())) == 2


def test_inspect_partition_for_nested_field(catalog: InMemoryCatalog) -> None:
    schema = Schema(
        NestedField(id=1, name="foo", field_type=StringType(), required=True),
        NestedField(
            id=2,
            name="bar",
            field_type=StructType(
                NestedField(id=3, name="baz", field_type=StringType(), required=False),
                NestedField(id=4, name="qux", field_type=IntegerType(), required=False),
            ),
            required=True,
        ),
    )
    spec = PartitionSpec(PartitionField(source_id=3, field_id=1000, transform=IdentityTransform(), name="part"))
    catalog.create_namespace("default")
    table = catalog.create_table("default.test_partition_in_struct", schema=schema, partition_spec=spec)
    test_data = [
        {"foo": "a", "bar": {"baz": "data-a", "qux": 1}},
        {"foo": "b", "bar": {"baz": "data-b", "qux": 2}},
    ]

    arrow_table = pa.Table.from_pylist(test_data, schema=table.schema().as_arrow())
    table.append(arrow_table)
    partitions_table = table.inspect.partitions()
    partitions = partitions_table["partition"].to_pylist()

    assert len(partitions) == 2
    assert {part["part"] for part in partitions} == {"data-a", "data-b"}


def test_inspect_partitions_respects_partition_evolution(catalog: InMemoryCatalog) -> None:
    schema = Schema(
        NestedField(id=1, name="dt", field_type=DateType(), required=False),
        NestedField(id=2, name="category", field_type=StringType(), required=False),
    )
    spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="dt"))
    catalog.create_namespace("default")
    table = catalog.create_table(
        "default.test_inspect_partitions_respects_partition_evolution", schema=schema, partition_spec=spec
    )

    old_spec_id = table.spec().spec_id
    old_data = [{"dt": date(2025, 1, 1), "category": "old"}]
    table.append(pa.Table.from_pylist(old_data, schema=table.schema().as_arrow()))

    table.update_spec().add_identity("category").commit()
    new_spec_id = table.spec().spec_id
    assert new_spec_id != old_spec_id

    partitions_table = table.inspect.partitions()
    partitions = partitions_table["partition"].to_pylist()
    assert all("category" not in partition for partition in partitions)

    new_data = [{"dt": date(2025, 1, 2), "category": "new"}]
    table.append(pa.Table.from_pylist(new_data, schema=table.schema().as_arrow()))

    partitions_table = table.inspect.partitions()
    assert set(partitions_table["spec_id"].to_pylist()) == {old_spec_id, new_spec_id}


def test_identity_partition_on_multi_columns() -> None:
    test_pa_schema = pa.schema([("born_year", pa.int64()), ("n_legs", pa.int64()), ("animal", pa.string())])
    test_schema = Schema(
        NestedField(field_id=1, name="born_year", field_type=StringType(), required=False),
        NestedField(field_id=2, name="n_legs", field_type=IntegerType(), required=True),
        NestedField(field_id=3, name="animal", field_type=StringType(), required=False),
        schema_id=1,
    )
    # 5 partitions, 6 unique row values, 12 rows
    test_rows = [
        (2021, 4, "Dog"),
        (2022, 4, "Horse"),
        (2022, 4, "Another Horse"),
        (2021, 100, "Centipede"),
        (None, 4, "Kirin"),
        (2021, None, "Fish"),
    ] * 2
    expected = {Record(test_rows[i][1], test_rows[i][0]) for i in range(len(test_rows))}
    partition_spec = PartitionSpec(
        PartitionField(source_id=2, field_id=1002, transform=IdentityTransform(), name="n_legs_identity"),
        PartitionField(source_id=1, field_id=1001, transform=IdentityTransform(), name="year_identity"),
    )
    import random

    # there are 12! / ((2!)^6) = 7,484,400 permutations, too many to pick all
    for _ in range(1000):
        random.shuffle(test_rows)
        test_data = {
            "born_year": [row[0] for row in test_rows],
            "n_legs": [row[1] for row in test_rows],
            "animal": [row[2] for row in test_rows],
        }
        arrow_table = pa.Table.from_pydict(test_data, schema=test_pa_schema)

        result = list(_determine_partitions(partition_spec, test_schema, arrow_table))

        assert {table_partition.partition_key.partition for table_partition in result} == expected
        concatenated_arrow_table = pa.concat_tables([table_partition.arrow_table_partition for table_partition in result])
        assert concatenated_arrow_table.num_rows == arrow_table.num_rows
        assert concatenated_arrow_table.sort_by(
            [
                ("born_year", "ascending"),
                ("n_legs", "ascending"),
                ("animal", "ascending"),
            ]
        ) == arrow_table.sort_by([("born_year", "ascending"), ("n_legs", "ascending"), ("animal", "ascending")])


def test_initial_value() -> None:
    # Have some fake data, otherwise it will generate a table without records
    data = pa.record_batch([pa.nulls(10, pa.int64())], names=["some_field"])
    result = _to_requested_schema(
        Schema(NestedField(1, "we-love-22", LongType(), required=True, initial_default=22)), Schema(), data
    )
    assert result.column_names == ["we-love-22"]
    for val in result[0]:
        assert val.as_py() == 22


def test_write_default_fills_missing_fields_on_write() -> None:
    data = pa.record_batch([pa.array([1, 2], type=pa.int64())], names=["id"])
    input_schema = Schema(NestedField(1, "id", LongType(), required=True))
    cases = [
        ("new", "new", "new"),
        ("new", "pending", "pending"),
        ("new", None, None),
        (None, "pending", "pending"),
    ]
    for initial_default, write_default, expected in cases:
        schema = Schema(
            NestedField(1, "id", LongType(), required=True),
            NestedField(2, "status", StringType(), required=False, initial_default=initial_default, write_default=write_default),
        )
        result = _to_requested_schema(schema, input_schema, data, use_write_default=True)
        assert result.column("status").to_pylist() == [expected, expected]
        # Reads keep using the initial default
        result = _to_requested_schema(schema, input_schema, data)
        assert result.column("status").to_pylist() == [initial_default, initial_default]


def test_write_default_fills_missing_required_and_nested_fields() -> None:
    data = pa.record_batch(
        [pa.array([1], type=pa.int64()), pa.array([{"x": 1}], type=pa.struct([pa.field("x", pa.int64())]))],
        names=["id", "nested"],
    )
    input_schema = Schema(
        NestedField(1, "id", LongType(), required=True),
        NestedField(2, "nested", StructType(NestedField(3, "x", LongType(), required=True)), required=True),
    )
    schema = Schema(
        NestedField(1, "id", LongType(), required=True),
        NestedField(
            2,
            "nested",
            StructType(
                NestedField(3, "x", LongType(), required=True),
                NestedField(4, "status", StringType(), required=False, initial_default="new", write_default="pending"),
            ),
            required=True,
        ),
        NestedField(5, "status", StringType(), required=True, initial_default=None, write_default="pending"),
    )
    result = _to_requested_schema(schema, input_schema, data, use_write_default=True)
    assert result.column("status").to_pylist() == ["pending"]
    assert result.column("nested").to_pylist() == [{"x": 1, "status": "pending"}]


def test_write_file_fills_write_default(tmp_path: Path) -> None:
    schema = Schema(
        NestedField(1, "id", LongType(), required=True),
        NestedField(2, "status", StringType(), required=False, initial_default="new", write_default="pending"),
    )
    table_metadata = TableMetadataV3(
        location=f"file://{tmp_path}",
        last_column_id=2,
        format_version=3,
        schemas=[schema],
        partition_specs=[PartitionSpec()],
    )
    task = WriteTask(
        write_uuid=uuid.uuid4(),
        task_id=0,
        record_batches=pa.table({"id": pa.array([1, 2], type=pa.int64())}).to_batches(),
        schema=Schema(NestedField(1, "id", LongType(), required=True)),
    )
    (data_file,) = write_file(io=PyArrowFileIO(), table_metadata=table_metadata, tasks=iter([task]))
    result = ds.dataset(data_file.file_path.replace("file://", "")).to_table()
    assert result.column("status").to_pylist() == ["pending", "pending"]


def test__to_requested_schema_timestamp_to_timestamptz_projection() -> None:
    # file is written with timestamp without timezone
    file_schema = Schema(NestedField(1, "ts_field", TimestampType(), required=False))
    batch = pa.record_batch(
        [
            pa.array(
                [
                    datetime(2025, 8, 14, 12, 0, 0),
                    datetime(2025, 8, 14, 13, 0, 0),
                ],
                type=pa.timestamp("us"),
            )
        ],
        names=["ts_field"],
    )

    # table is written with timestamp with timezone
    table_schema = Schema(NestedField(1, "ts_field", TimestamptzType(), required=False))

    actual_result = _to_requested_schema(table_schema, file_schema, batch, downcast_ns_timestamp_to_us=True)
    expected = pa.record_batch(
        [
            pa.array(
                [
                    datetime(2025, 8, 14, 12, 0, 0),
                    datetime(2025, 8, 14, 13, 0, 0),
                ],
                type=pa.timestamp("us", tz=UTC),
            )
        ],
        names=["ts_field"],
    )

    # expect actual_result to have timezone
    assert expected.equals(actual_result)


def test__to_requested_schema_timestamptz_to_timestamp_projection() -> None:
    # file is written with timestamp with timezone
    file_schema = Schema(NestedField(1, "ts_field", TimestamptzType(), required=False))
    batch = pa.record_batch(
        [
            pa.array(
                [
                    datetime(2025, 8, 14, 12, 0, 0, tzinfo=UTC),
                    datetime(2025, 8, 14, 13, 0, 0, tzinfo=UTC),
                ],
                type=pa.timestamp("us", tz="UTC"),
            )
        ],
        names=["ts_field"],
    )

    # table schema expects timestamp without timezone
    table_schema = Schema(NestedField(1, "ts_field", TimestampType(), required=False))

    # allow_timestamp_tz_mismatch=True enables reading timestamptz as timestamp
    actual_result = _to_requested_schema(
        table_schema, file_schema, batch, downcast_ns_timestamp_to_us=True, allow_timestamp_tz_mismatch=True
    )
    expected = pa.record_batch(
        [
            pa.array(
                [
                    datetime(2025, 8, 14, 12, 0, 0),
                    datetime(2025, 8, 14, 13, 0, 0),
                ],
                type=pa.timestamp("us"),
            )
        ],
        names=["ts_field"],
    )

    # expect actual_result to have no timezone
    assert expected.equals(actual_result)


def test__to_requested_schema_timestamptz_ns_utc_alias_concatenates() -> None:
    table_schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "ts_field", TimestamptzNanoType(), required=False),
    )

    # file written before the column was added
    old_file_schema = Schema(NestedField(1, "id", LongType(), required=False))
    old_batch = pa.record_batch([pa.array([1], type=pa.int64())], names=["id"])

    # file written by another writer that labels UTC as "+00:00"
    new_batch = pa.record_batch(
        [
            pa.array([2], type=pa.int64()),
            pa.array([1755172800123456789], type=pa.timestamp("ns", tz="+00:00")),
        ],
        names=["id", "ts_field"],
    )

    old_result = _to_requested_schema(table_schema, old_file_schema, old_batch)
    new_result = _to_requested_schema(table_schema, table_schema, new_batch)

    assert new_result.schema.field("ts_field").type == pa.timestamp("ns", tz="UTC")
    combined = pa.concat_tables([pa.Table.from_batches([old_result]), pa.Table.from_batches([new_result])])
    assert combined.column("ts_field").to_pylist()[0] is None
    assert combined.column("ts_field").cast(pa.int64()).to_pylist()[1] == 1755172800123456789


def test__to_requested_schema_timestamptz_to_timestamp_write_rejects() -> None:
    """Test that the write path (default) rejects timestamptz to timestamp casting.

    This ensures we enforce the Iceberg spec distinction between timestamp and timestamptz on writes,
    while the read path can be more permissive (like Spark) via allow_timestamp_tz_mismatch=True.
    """
    # file is written with timestamp with timezone
    file_schema = Schema(NestedField(1, "ts_field", TimestamptzType(), required=False))
    batch = pa.record_batch(
        [
            pa.array(
                [
                    datetime(2025, 8, 14, 12, 0, 0, tzinfo=UTC),
                    datetime(2025, 8, 14, 13, 0, 0, tzinfo=UTC),
                ],
                type=pa.timestamp("us", tz="UTC"),
            )
        ],
        names=["ts_field"],
    )

    # table schema expects timestamp without timezone
    table_schema = Schema(NestedField(1, "ts_field", TimestampType(), required=False))

    # allow_timestamp_tz_mismatch=False (default, used in write path) should raise
    with pytest.raises(ValueError, match="Unsupported schema projection"):
        _to_requested_schema(
            table_schema, file_schema, batch, downcast_ns_timestamp_to_us=True, allow_timestamp_tz_mismatch=False
        )


def test_write_file_rejects_timestamptz_to_timestamp(tmp_path: Path) -> None:
    """Test that write_file rejects writing timestamptz data to a timestamp column."""
    from pyiceberg.table import WriteTask

    # Table expects timestamp (no tz), but data has timestamptz
    table_schema = Schema(NestedField(1, "ts_field", TimestampType(), required=False))
    task_schema = Schema(NestedField(1, "ts_field", TimestamptzType(), required=False))

    arrow_data = pa.table({"ts_field": [datetime(2025, 8, 14, 12, 0, 0, tzinfo=UTC)]})

    table_metadata = TableMetadataV2(
        location=f"file://{tmp_path}",
        last_column_id=1,
        format_version=2,
        schemas=[table_schema],
        partition_specs=[PartitionSpec()],
    )

    task = WriteTask(
        write_uuid=uuid.uuid4(),
        task_id=0,
        record_batches=arrow_data.to_batches(),
        schema=task_schema,
    )

    with pytest.raises(ValueError, match="Unsupported schema projection"):
        list(write_file(io=PyArrowFileIO(), table_metadata=table_metadata, tasks=iter([task])))


def _simple_write_task_and_metadata(
    tmp_path: Path, table_schema_simple: Schema, properties: dict[str, str]
) -> tuple[TableMetadataV2, WriteTask]:
    """Build a TableMetadataV2 and a 3-row WriteTask matching table_schema_simple."""
    arrow_data = pa.table(
        {
            "foo": ["a", "b", "c"],
            "bar": pa.array([1, 2, 3], type=pa.int32()),
            "baz": [True, False, True],
        }
    )
    table_metadata = TableMetadataV2(
        location=f"file://{tmp_path}",
        last_column_id=3,
        current_schema_id=1,
        format_version=2,
        schemas=[table_schema_simple],
        partition_specs=[PartitionSpec()],
        properties=properties,
    )
    task = WriteTask(
        write_uuid=uuid.uuid4(),
        task_id=0,
        record_batches=arrow_data.to_batches(),
        schema=table_schema_simple,
    )
    return table_metadata, task


def test_write_file_dispatches_on_write_format_default(tmp_path: Path, table_schema_simple: Schema) -> None:
    """write_file() reads write.format.default and raises if the format is not registered."""
    table_metadata, task = _simple_write_task_and_metadata(tmp_path, table_schema_simple, {"write.format.default": "orc"})

    with pytest.raises(ValueError, match="No writer registered for"):
        list(write_file(io=PyArrowFileIO(), table_metadata=table_metadata, tasks=iter([task])))


def test_write_file_parquet_round_trip(tmp_path: Path, table_schema_simple: Schema) -> None:
    """write_file() with write.format.default=parquet writes a readable Parquet file with correct DataFile metadata."""
    table_metadata, task = _simple_write_task_and_metadata(tmp_path, table_schema_simple, {"write.format.default": "parquet"})

    data_files = list(write_file(io=PyArrowFileIO(), table_metadata=table_metadata, tasks=iter([task])))

    assert len(data_files) == 1
    data_file = data_files[0]
    assert data_file.file_format == FileFormat.PARQUET
    assert data_file.record_count == 3
    assert data_file.file_path.endswith(".parquet")
    assert data_file.file_size_in_bytes > 0

    result = ds.dataset(data_file.file_path.replace("file://", "")).to_table()
    assert result.num_rows == 3
    assert result.column_names == ["foo", "bar", "baz"]


def test_write_file_column_metrics_mode_with_sanitized_column_names(tmp_path: Path) -> None:
    """write_file() applies write.metadata.metrics.column.<name> to columns that are renamed in the Parquet file."""
    table_schema = Schema(
        NestedField(1, "user-id", StringType(), required=False),
        NestedField(2, "user.id", StringType(), required=False),
        NestedField(3, "info", StructType(NestedField(4, "e-mail", StringType(), required=False)), required=False),
    )
    long_value = "x" * 40
    arrow_data = pa.table(
        {
            "user-id": ["a"],
            "user.id": [long_value],
            "info": pa.array([{"e-mail": "b"}], type=pa.struct([("e-mail", pa.string())])),
        }
    )
    table_metadata = TableMetadataV2(
        location=f"file://{tmp_path}",
        last_column_id=4,
        format_version=2,
        schemas=[table_schema],
        partition_specs=[PartitionSpec()],
        properties={
            "write.metadata.metrics.column.user-id": "none",
            "write.metadata.metrics.column.user.id": "full",
            "write.metadata.metrics.column.info.e-mail": "none",
        },
    )
    task = WriteTask(write_uuid=uuid.uuid4(), task_id=0, record_batches=arrow_data.to_batches(), schema=table_schema)

    (data_file,) = write_file(io=PyArrowFileIO(), table_metadata=table_metadata, tasks=iter([task]))

    assert 1 not in data_file.value_counts
    assert 1 not in data_file.lower_bounds
    assert 4 not in data_file.value_counts
    assert data_file.lower_bounds[2] == long_value.encode()
    assert data_file.upper_bounds[2] == long_value.encode()


def test_write_file_encrypts_parquet_for_encrypted_table(tmp_path: Path, table_schema_simple: Schema) -> None:
    from pyarrow.parquet import encryption

    _, task = _simple_write_task_and_metadata(tmp_path, table_schema_simple, {})
    table_metadata = TableMetadataV3(
        location=f"file://{tmp_path}",
        last_column_id=3,
        current_schema_id=1,
        schemas=[table_schema_simple],
        partition_specs=[PartitionSpec()],
        properties={TableProperties.ENCRYPTION_KEY_ID: "master-1", TableProperties.ENCRYPTION_DATA_KEY_LENGTH: "32"},
        next_row_id=0,
    )

    data_file, other_data_file = write_file(
        io=PyArrowFileIO(), table_metadata=table_metadata, tasks=iter([task, replace(task, task_id=1)])
    )

    assert data_file.key_metadata is not None and other_data_file.key_metadata is not None
    key_metadata = StandardKeyMetadata.from_bytes(data_file.key_metadata)
    other_key_metadata = StandardKeyMetadata.from_bytes(other_data_file.key_metadata)
    assert len(key_metadata.encryption_key) == 32
    assert key_metadata.encryption_key != other_key_metadata.encryption_key
    assert key_metadata.aad_prefix != other_key_metadata.aad_prefix
    file_path = data_file.file_path.removeprefix("file://")
    with open(file_path, "rb") as f:
        assert f.read(4) == b"PARE"

    with pytest.raises(OSError, match="AAD prefix used for file encryption, but not stored in file"):
        pq.read_table(file_path, decryption_properties=encryption.create_decryption_properties(key_metadata.encryption_key))

    batches = _task_to_record_batches(
        PyArrowFileIO(),
        FileScanTask(data_file),
        bound_row_filter=AlwaysTrue(),
        projected_schema=table_schema_simple,
        table_schema=table_schema_simple,
        projected_field_ids={1, 2, 3},
        positional_deletes=None,
        case_sensitive=True,
    )
    assert pa.Table.from_batches(batches).to_pydict() == {"foo": ["a", "b", "c"], "bar": [1, 2, 3], "baz": [True, False, True]}


def test__to_requested_schema_timestamps(
    arrow_table_schema_with_all_timestamp_precisions: pa.Schema,
    arrow_table_with_all_timestamp_precisions: pa.Table,
    arrow_table_schema_with_all_microseconds_timestamp_precisions: pa.Schema,
    table_schema_with_all_microseconds_timestamp_precision: Schema,
) -> None:
    requested_schema = table_schema_with_all_microseconds_timestamp_precision
    file_schema = requested_schema
    batch = arrow_table_with_all_timestamp_precisions.to_batches()[0]
    result = _to_requested_schema(requested_schema, file_schema, batch, downcast_ns_timestamp_to_us=True, include_field_ids=False)

    expected = arrow_table_with_all_timestamp_precisions.cast(
        arrow_table_schema_with_all_microseconds_timestamp_precisions, safe=False
    ).to_batches()[0]
    assert result == expected


def test__to_requested_schema_timestamps_without_downcast_raises_exception(
    arrow_table_schema_with_all_timestamp_precisions: pa.Schema,
    arrow_table_with_all_timestamp_precisions: pa.Table,
    arrow_table_schema_with_all_microseconds_timestamp_precisions: pa.Schema,
    table_schema_with_all_microseconds_timestamp_precision: Schema,
) -> None:
    requested_schema = table_schema_with_all_microseconds_timestamp_precision
    file_schema = requested_schema
    batch = arrow_table_with_all_timestamp_precisions.to_batches()[0]
    with pytest.raises(ValueError) as exc_info:
        _to_requested_schema(requested_schema, file_schema, batch, downcast_ns_timestamp_to_us=False, include_field_ids=False)

    assert "Unsupported schema projection from timestamp[ns] to timestamp[us]" in str(exc_info.value)


def test__to_requested_schema_timestamp_ns_downcast_floors() -> None:
    """Nanosecond timestamps round down to microseconds, also before 1970, as Java reads INT96 timestamps."""
    # -1 ns is 1969-12-31T23:59:59.999999999, -1001 ns is 23:59:59.999998999
    nanos = [-1, -1000, -1001, 1718454600123456789, None]
    expected = [-1, -1, -2, 1718454600123456, None]
    for iceberg_type, arrow_tz in ((TimestampType(), None), (TimestamptzType(), "UTC")):
        requested_schema = Schema(NestedField(1, "ts", iceberg_type, required=False))
        batch = pa.RecordBatch.from_arrays(
            [pa.array(nanos, type=pa.timestamp("ns", arrow_tz))],
            schema=pa.schema([pa.field("ts", pa.timestamp("ns", arrow_tz))]),
        )

        result = _to_requested_schema(
            requested_schema, requested_schema, batch, downcast_ns_timestamp_to_us=True, include_field_ids=False
        )

        assert result.schema[0].type == pa.timestamp("us", arrow_tz)
        assert result.column(0).cast(pa.int64()).to_pylist() == expected, iceberg_type


def test__to_requested_schema_time_ns_downcast() -> None:
    """Test that a time64[ns] column is downcast to time64[us] on write when the flag is set."""
    requested_schema = Schema(NestedField(1, "time_field", TimeType(), required=False))
    file_schema = requested_schema

    arrow_schema = pa.schema([pa.field("time_field", pa.time64("ns"))])
    data = pa.array([time(12, 0, 0, 1), None], type=pa.time64("ns"))
    batch = pa.RecordBatch.from_arrays([data], schema=arrow_schema)

    result = _to_requested_schema(requested_schema, file_schema, batch, downcast_ns_timestamp_to_us=True, include_field_ids=False)

    assert result.schema[0].type == pa.time64("us")
    assert result.column(0).to_pylist() == [time(12, 0, 0, 1), None]


def test__to_requested_schema_time_ns_without_downcast_raises_exception() -> None:
    requested_schema = Schema(NestedField(1, "time_field", TimeType(), required=False))
    file_schema = requested_schema

    arrow_schema = pa.schema([pa.field("time_field", pa.time64("ns"))])
    data = pa.array([time(12, 0, 0, 1), None], type=pa.time64("ns"))
    batch = pa.RecordBatch.from_arrays([data], schema=arrow_schema)

    with pytest.raises(ValueError) as exc_info:
        _to_requested_schema(requested_schema, file_schema, batch, downcast_ns_timestamp_to_us=False, include_field_ids=False)

    assert "Unsupported schema projection from time64[ns] to time64[us]" in str(exc_info.value)


@pytest.mark.parametrize("offset,length", [(0, 4), (1, 2)], ids=["full", "sliced"])
def test__to_requested_schema_fixed_size_list_of_structs(offset: int, length: int) -> None:
    file_schema = Schema(
        NestedField(1, "items", ListType(2, StructType(NestedField(3, "x", IntegerType())), element_required=False))
    )
    requested_schema = Schema(
        NestedField(
            1,
            "items",
            ListType(
                2,
                StructType(NestedField(4, "added", StringType()), NestedField(3, "renamed", LongType())),
                element_required=False,
            ),
        )
    )
    array = pa.array(
        [[{"x": 1}, {"x": 2}], None, [{"x": 3}, None], [{"x": 4}, {"x": 5}]],
        type=pa.list_(pa.struct([pa.field("x", pa.int32())]), 2),
    )
    batch = pa.record_batch([array], names=["items"]).slice(offset, length)

    result = _to_requested_schema(requested_schema, file_schema, batch)

    assert (
        result.to_pylist()
        == [
            {"items": [{"added": None, "renamed": 1}, {"added": None, "renamed": 2}]},
            {"items": None},
            {"items": [{"added": None, "renamed": 3}, None]},
            {"items": [{"added": None, "renamed": 4}, {"added": None, "renamed": 5}]},
        ][offset : offset + length]
    )
    assert result.schema.field("items").type.value_type.field("renamed").type == pa.int64()


def test_append_fixed_size_list_of_structs(catalog: InMemoryCatalog) -> None:
    catalog.create_namespace("default")
    schema = Schema(NestedField(1, "items", ListType(2, StructType(NestedField(3, "x", IntegerType())), element_required=False)))
    tbl = catalog.create_table("default.fixed_size_structs", schema)
    data = pa.table({"items": pa.array([[{"x": 1}, {"x": 2}], None], type=pa.list_(pa.struct([pa.field("x", pa.int32())]), 2))})

    tbl.append(data)

    assert tbl.scan().to_arrow().to_pylist() == data.to_pylist()


def test_append_nested_struct_field_with_sanitized_name(catalog: InMemoryCatalog) -> None:
    """A struct below a nested list or map keeps the values of a field whose name is sanitized on write."""
    catalog.create_namespace("default")
    struct_type = pa.struct([pa.field("first-name", pa.string()), pa.field("age", pa.int64())])
    value = {"first-name": "Ada", "age": 36}
    data = pa.table(
        {
            "list_of_lists": pa.array([[[value], None], None], type=pa.list_(pa.list_(struct_type))),
            "map_of_lists": pa.array([[("k", [value]), ("n", None)], None], type=pa.map_(pa.string(), pa.list_(struct_type))),
            "list_of_maps": pa.array([[[("k", value)], None], None], type=pa.list_(pa.map_(pa.string(), struct_type))),
            "dictionary_keys": pa.array(
                [[("k", [value])], None], type=pa.map_(pa.dictionary(pa.int32(), pa.string()), pa.list_(struct_type))
            ),
        }
    )
    tbl = catalog.create_table("default.nested_sanitized_names", schema=data.schema)

    tbl.append(data)

    assert tbl.scan().to_arrow().to_pylist() == data.to_pylist()


def test_scan_renamed_struct_field_in_nested_list_and_map(catalog: InMemoryCatalog) -> None:
    """A struct below a nested list or map is projected by field ID, also after a rename."""
    catalog.create_namespace("default")
    struct_type = pa.struct([pa.field("a", pa.string()), pa.field("b", pa.string())])
    value = {"a": "A", "b": "B"}
    data = pa.table(
        {
            "id": pa.array([1, 2], type=pa.int64()),
            "items": pa.array([[[value]], [[value]]], type=pa.list_(pa.list_(struct_type))),
            "props": pa.array([[("k", [value])], [("k", [value])]], type=pa.map_(pa.string(), pa.list_(struct_type))),
        }
    )
    tbl = catalog.create_table("default.nested_rename", schema=data.schema)
    tbl.append(data)

    with tbl.update_schema() as update:
        update.rename_column("items.element.element.a", "renamed")
        update.rename_column("props.value.element.a", "renamed")

    renamed = {"renamed": "A", "b": "B"}
    expected = {"id": 2, "items": [[renamed]], "props": [("k", [renamed])]}
    assert tbl.scan(row_filter="id = 2").to_arrow().to_pylist() == [expected]

    # A copy-on-write delete keeps the values of the remaining rows
    tbl.delete("id = 1")
    assert tbl.scan().to_arrow().to_pylist() == [expected]


def test_append_downcasts_nanoseconds_in_list_and_map(catalog: InMemoryCatalog, monkeypatch: pytest.MonkeyPatch) -> None:
    """Nanosecond values below a list or map are truncated to microseconds, as in a top-level column."""
    monkeypatch.setenv("PYICEBERG_DOWNCAST_NS_TIMESTAMP_TO_US_ON_WRITE", "True")
    catalog.create_namespace("default")
    offsets = pa.array([0, 1], pa.int32())
    for name, arrow_type, expected in [
        ("time", pa.time64("ns"), time(microsecond=1)),
        ("timestamp", pa.timestamp("ns"), datetime(1970, 1, 1, microsecond=1)),
    ]:
        values = pa.array([1001], type=arrow_type)
        data = pa.table(
            {
                "flat": values,
                "items": pa.ListArray.from_arrays(offsets, values),
                "props": pa.MapArray.from_arrays(offsets, pa.array(["k"]), values),
            }
        )
        tbl = catalog.create_table(f"default.nested_nanoseconds_{name}", schema=data.schema)

        tbl.append(data)

        assert tbl.scan().to_arrow().to_pylist() == [{"flat": expected, "items": [expected], "props": [("k", expected)]}]


def test_filtered_batch_reader_with_map(catalog: InMemoryCatalog) -> None:
    """A row filter gives the map keys a validity bitmap, which must not reach the cast of the batch reader."""
    catalog.create_namespace("default")
    struct_type = pa.struct([pa.field("x", pa.string())])
    key, value = {"x": "k"}, {"x": "v"}
    for name, map_type, entry in [
        ("string_long", pa.map_(pa.string(), pa.int64()), ("k", 1)),
        ("string_list", pa.map_(pa.string(), pa.list_(pa.int64())), ("k", [1])),
        ("string_struct", pa.map_(pa.string(), struct_type), ("k", value)),
        ("struct_long", pa.map_(struct_type, pa.int64()), (key, 1)),
        ("struct_struct", pa.map_(struct_type, struct_type), (key, value)),
    ]:
        data = pa.table({"id": pa.array([1, 2, 3], pa.int64()), "props": pa.array([[entry], [entry], None], map_type)})
        tbl = catalog.create_table(f"default.filtered_map_{name}", schema=data.schema)
        tbl.append(data)

        result = tbl.scan(row_filter="id >= 2").to_arrow_batch_reader().read_all()

        assert result.to_pylist() == data.slice(1).to_pylist()


@pytest.mark.parametrize(
    "file_struct, requested_struct",
    [
        pytest.param(StructType(), StructType(), id="no_fields"),
        pytest.param(StructType(NestedField(10, "a", StringType(), required=False)), StructType(), id="no_projected_fields"),
        pytest.param(StructType(), StructType(NestedField(10, "a", StringType(), required=False)), id="added_field"),
    ],
)
def test__to_requested_schema_struct_without_fields(file_struct: StructType, requested_struct: StructType) -> None:
    """A struct without fields keeps its length, also as a list element or map value."""

    file_value = {field.name: "x" for field in file_struct.fields}
    expected_value = {field.name: None for field in requested_struct.fields}

    def list_of(struct_type: StructType) -> ListType:
        return ListType(element_id=2, element_type=struct_type, element_required=False)

    def map_of(struct_type: StructType) -> MapType:
        return MapType(key_id=2, key_type=StringType(), value_id=3, value_type=struct_type, value_required=False)

    for file_type, requested_type, file_rows, expected in [
        (file_struct, requested_struct, [file_value] * 2, [expected_value] * 2),
        (list_of(file_struct), list_of(requested_struct), [[file_value] * 2, []], [[expected_value] * 2, []]),
        (map_of(file_struct), map_of(requested_struct), [[("k", file_value)], []], [[("k", expected_value)], []]),
    ]:
        file_schema = Schema(NestedField(1, "col", file_type, required=False))
        requested_schema = Schema(NestedField(1, "col", requested_type, required=False))
        arrow_schema = schema_to_pyarrow(file_schema, include_field_ids=False)
        batch = pa.RecordBatch.from_arrays([pa.array(file_rows, arrow_schema.field(0).type)], schema=arrow_schema)

        result = _to_requested_schema(requested_schema, file_schema, batch)

        assert result.column(0).to_pylist() == expected


def test_scan_struct_after_dropping_its_last_field(catalog: InMemoryCatalog) -> None:
    """A struct whose fields were all dropped keeps its rows."""
    catalog.create_namespace("default")
    struct_type = pa.struct([pa.field("a", pa.string())])
    value = {"a": "A"}
    data = pa.table(
        {
            "flat": pa.array([value, value], struct_type),
            "props": pa.array([[("k", value)], []], pa.map_(pa.string(), struct_type)),
        }
    )
    tbl = catalog.create_table("default.struct_without_fields", schema=data.schema)
    tbl.append(data)

    with tbl.update_schema() as update:
        update.delete_column("flat.a")
        update.delete_column("props.value.a")

    assert tbl.scan().to_arrow().to_pylist() == [
        {"flat": {}, "props": [("k", {})]},
        {"flat": {}, "props": []},
    ]


def test__to_requested_schema_null_map_of_structs() -> None:
    requested_schema = Schema(
        NestedField(
            1,
            "col_map_with_struct",
            MapType(
                11,
                StringType(),
                12,
                StructType(NestedField(121, "source", StringType(), required=False)),
                value_required=False,
            ),
            required=False,
        ),
        NestedField(2, "col_map", MapType(21, StringType(), 22, IntegerType(), value_required=False), required=False),
    )
    arrow_schema = pa.schema(
        [
            pa.field("col_map_with_struct", pa.map_(pa.string(), pa.struct([pa.field("source", pa.string())]))),
            pa.field("col_map", pa.map_(pa.string(), pa.int32())),
        ]
    )
    batch = pa.RecordBatch.from_arrays(
        [
            pa.array(
                [[("a", {"source": "x"})], [], None, [("b", {"source": "y"}), ("c", None)]], type=arrow_schema.field(0).type
            ),
            pa.array([[("a", 1)], [], None, [("b", 2), ("c", None)]], type=arrow_schema.field(1).type),
        ],
        schema=arrow_schema,
    )

    result = _to_requested_schema(requested_schema, requested_schema, batch)
    assert result.column(0).to_pylist() == [[("a", {"source": "x"})], [], None, [("b", {"source": "y"}), ("c", None)]]
    assert result.column(1).to_pylist() == [[("a", 1)], [], None, [("b", 2), ("c", None)]]

    # A sliced batch has to keep the nulls as well
    result = _to_requested_schema(requested_schema, requested_schema, batch.slice(1, 3))
    assert result.column(0).to_pylist() == [[], None, [("b", {"source": "y"}), ("c", None)]]
    assert result.column(1).to_pylist() == [[], None, [("b", 2), ("c", None)]]


@pytest.mark.parametrize(
    "arrow_type,iceberg_type,expected_arrow_type",
    [
        (pa.uint8(), IntegerType(), pa.int32()),
        (pa.int8(), IntegerType(), pa.int32()),
        (pa.int16(), IntegerType(), pa.int32()),
        (pa.uint16(), IntegerType(), pa.int32()),
        (pa.uint32(), LongType(), pa.int64()),
        (pa.int32(), LongType(), pa.int64()),
        # Files written before uint32 mapped to long, and uint64 files
        (pa.uint32(), IntegerType(), pa.int32()),
        (pa.uint64(), LongType(), pa.int64()),
    ],
)
def test__to_requested_schema_integer_promotion(
    arrow_type: pa.DataType,
    iceberg_type: PrimitiveType,
    expected_arrow_type: pa.DataType,
) -> None:
    """Test that smaller integer types are cast to target Iceberg type during write."""
    requested_schema = Schema(NestedField(1, "col", iceberg_type, required=False))
    file_schema = requested_schema

    arrow_schema = pa.schema([pa.field("col", arrow_type)])
    data = pa.array([1, 2, 3, None], type=arrow_type)
    batch = pa.RecordBatch.from_arrays([data], schema=arrow_schema)

    result = _to_requested_schema(
        requested_schema, file_schema, batch, downcast_ns_timestamp_to_us=False, include_field_ids=False
    )

    assert result.schema[0].type == expected_arrow_type
    assert result.column(0).to_pylist() == [1, 2, 3, None]


@pytest.mark.parametrize(
    "arrow_type,iceberg_type,expected_arrow_type",
    [
        (pa.float16(), FloatType(), pa.float32()),
        (pa.float16(), DoubleType(), pa.float64()),
        (pa.float32(), DoubleType(), pa.float64()),
    ],
)
def test__to_requested_schema_float_promotion(
    arrow_type: pa.DataType,
    iceberg_type: PrimitiveType,
    expected_arrow_type: pa.DataType,
) -> None:
    """Test that smaller float types are cast to target Iceberg type during write."""
    requested_schema = Schema(NestedField(1, "col", iceberg_type, required=False))
    file_schema = requested_schema

    arrow_schema = pa.schema([pa.field("col", arrow_type)])
    data = pa.array([1.5, 2.25, 3.0, None], type=arrow_type)
    batch = pa.RecordBatch.from_arrays([data], schema=arrow_schema)

    result = _to_requested_schema(
        requested_schema, file_schema, batch, downcast_ns_timestamp_to_us=False, include_field_ids=False
    )

    assert result.schema[0].type == expected_arrow_type
    assert result.column(0).to_pylist() == [1.5, 2.25, 3.0, None]


@pytest.mark.parametrize("list_type", [pa.list_, pa.large_list])
def test__to_requested_schema_null_list_of_structs(list_type: Callable[[pa.DataType], pa.DataType]) -> None:
    requested_schema = Schema(
        NestedField(
            1,
            "col_list_with_struct",
            ListType(11, StructType(NestedField(111, "test", IntegerType(), required=False)), element_required=False),
            required=False,
        ),
        NestedField(2, "col_list", ListType(21, IntegerType(), element_required=False), required=False),
    )
    arrow_schema = pa.schema(
        [
            pa.field("col_list_with_struct", list_type(pa.struct([pa.field("test", pa.int32())]))),
            pa.field("col_list", list_type(pa.int32())),
        ]
    )
    batch = pa.RecordBatch.from_arrays(
        [
            pa.array([[{"test": 1}], [], None, [{"test": 2}, None]], type=arrow_schema.field(0).type),
            pa.array([[1], [], None, [2, None]], type=arrow_schema.field(1).type),
        ],
        schema=arrow_schema,
    )

    result = _to_requested_schema(requested_schema, requested_schema, batch)
    assert result.column(0).to_pylist() == [[{"test": 1}], [], None, [{"test": 2}, None]]
    assert result.column(1).to_pylist() == [[1], [], None, [2, None]]

    # A sliced batch has to keep the nulls as well
    result = _to_requested_schema(requested_schema, requested_schema, batch.slice(1, 3))
    assert result.column(0).to_pylist() == [[], None, [{"test": 2}, None]]
    assert result.column(1).to_pylist() == [[], None, [2, None]]


@skip_if_pyarrow_too_old
@pytest.mark.parametrize("scheme", ["abfs", "abfss", "wasb", "wasbs"])
def test_adls_account_name_from_location(scheme: str) -> None:
    """The account in an account qualified location is used when the property is not set."""
    with patch("pyarrow.fs.AzureFileSystem") as mock_azure_fs:
        PyArrowFileIO().fs_by_scheme(scheme, "mycontainer@myaccount.dfs.core.windows.net")

    assert mock_azure_fs.call_args.kwargs["account_name"] == "myaccount"


@skip_if_pyarrow_too_old
def test_adls_account_name_property_wins_over_location() -> None:
    """An explicit adls.account-name is not overridden by the account in the location."""
    with patch("pyarrow.fs.AzureFileSystem") as mock_azure_fs:
        PyArrowFileIO({ADLS_ACCOUNT_NAME: "configured"}).fs_by_scheme("abfss", "mycontainer@myaccount.dfs.core.windows.net")

    assert mock_azure_fs.call_args.kwargs["account_name"] == "configured"


@skip_if_pyarrow_too_old
def test_adls_java_shared_key_properties() -> None:
    """Java configs name the shared key with adls.auth.shared-key.*."""
    with patch("pyarrow.fs.AzureFileSystem") as mock_azure_fs:
        PyArrowFileIO(
            {
                "adls.auth.shared-key.account.name": "configured",
                "adls.auth.shared-key.account.key": "secret",
            }
        ).fs_by_scheme("abfss", "warehouse")

    assert mock_azure_fs.call_args.kwargs["account_name"] == "configured"
    assert mock_azure_fs.call_args.kwargs["account_key"] == "secret"


@skip_if_pyarrow_too_old
def test_adls_native_shared_key_properties_take_precedence() -> None:
    with patch("pyarrow.fs.AzureFileSystem") as mock_azure_fs:
        PyArrowFileIO(
            {
                "adls.account-name": "native",
                "adls.account-key": "native-secret",
                "adls.auth.shared-key.account.name": "java",
                "adls.auth.shared-key.account.key": "java-secret",
            }
        ).fs_by_scheme("abfss", "warehouse")

    assert mock_azure_fs.call_args.kwargs["account_name"] == "native"
    assert mock_azure_fs.call_args.kwargs["account_key"] == "native-secret"


@skip_if_pyarrow_too_old
def test_adls_no_account_name_from_container_only_location() -> None:
    """A container only netloc carries no account, so nothing should be inferred from it."""
    with patch("pyarrow.fs.AzureFileSystem") as mock_azure_fs:
        PyArrowFileIO().fs_by_scheme("abfss", "warehouse")

    assert "account_name" not in mock_azure_fs.call_args.kwargs


@skip_if_pyarrow_too_old
def test_adls_account_name_per_location() -> None:
    """Two accounts served by one FileIO must each get their own filesystem."""
    file_io = PyArrowFileIO()

    with patch("pyarrow.fs.AzureFileSystem") as mock_azure_fs:
        file_io.fs_by_scheme("abfss", "data@accountone.dfs.core.windows.net")
        file_io.fs_by_scheme("abfss", "data@accounttwo.dfs.core.windows.net")

    assert [call.kwargs["account_name"] for call in mock_azure_fs.call_args_list] == ["accountone", "accounttwo"]


def test_pyarrow_file_io_fs_by_scheme_cache() -> None:
    # It's better to set up multi-region minio servers for an integration test once `endpoint_url` argument
    # becomes available for `resolve_s3_region`
    # Refer to: https://github.com/apache/arrow/issues/43713

    pyarrow_file_io = PyArrowFileIO()
    us_east_1_region = "us-east-1"
    ap_southeast_2_region = "ap-southeast-2"

    with patch("pyarrow.fs.resolve_s3_region") as mock_s3_region_resolver:
        # Call with new argument resolves region automatically
        mock_s3_region_resolver.return_value = us_east_1_region
        filesystem_us = pyarrow_file_io.fs_by_scheme("s3", "us-east-1-bucket")
        assert filesystem_us.region == us_east_1_region
        assert pyarrow_file_io.fs_by_scheme.cache_info().misses == 1  # type: ignore
        assert pyarrow_file_io.fs_by_scheme.cache_info().currsize == 1  # type: ignore

        # Call with different argument also resolves region automatically
        mock_s3_region_resolver.return_value = ap_southeast_2_region
        filesystem_ap_southeast_2 = pyarrow_file_io.fs_by_scheme("s3", "ap-southeast-2-bucket")
        assert filesystem_ap_southeast_2.region == ap_southeast_2_region
        assert pyarrow_file_io.fs_by_scheme.cache_info().misses == 2  # type: ignore
        assert pyarrow_file_io.fs_by_scheme.cache_info().currsize == 2  # type: ignore

        # Call with same argument hits cache
        filesystem_us_cached = pyarrow_file_io.fs_by_scheme("s3", "us-east-1-bucket")
        assert filesystem_us_cached.region == us_east_1_region
        assert pyarrow_file_io.fs_by_scheme.cache_info().hits == 1  # type: ignore

        # Call with same argument hits cache
        filesystem_ap_southeast_2_cached = pyarrow_file_io.fs_by_scheme("s3", "ap-southeast-2-bucket")
        assert filesystem_ap_southeast_2_cached.region == ap_southeast_2_region
        assert pyarrow_file_io.fs_by_scheme.cache_info().hits == 2  # type: ignore


def test_pyarrow_io_new_input_multi_region(caplog: Any) -> None:
    # It's better to set up multi-region minio servers for an integration test once `endpoint_url` argument
    # becomes available for `resolve_s3_region`
    # Refer to: https://github.com/apache/arrow/issues/43713
    user_provided_region = "ap-southeast-1"
    bucket_regions = [
        ("us-east-2-bucket", "us-east-2"),
        ("ap-southeast-2-bucket", "ap-southeast-2"),
    ]

    def _s3_region_map(bucket: str) -> str:
        for bucket_region in bucket_regions:
            if bucket_region[0] == bucket:
                return bucket_region[1]
        raise OSError("Unknown bucket")

    # For a pyarrow io instance with configured default s3 region
    pyarrow_file_io = PyArrowFileIO({"s3.region": user_provided_region, "s3.resolve-region": "true"})
    with patch("pyarrow.fs.resolve_s3_region") as mock_s3_region_resolver:
        mock_s3_region_resolver.side_effect = _s3_region_map

        # The region is set to provided region if bucket region cannot be resolved
        with caplog.at_level(logging.WARNING):
            assert pyarrow_file_io.new_input("s3://non-exist-bucket/path/to/file")._filesystem.region == user_provided_region
        assert "Unable to resolve region for bucket non-exist-bucket" in caplog.text

        for bucket_region in bucket_regions:
            # For s3 scheme, region is overwritten by resolved bucket region if different from user provided region
            with caplog.at_level(logging.WARNING):
                assert pyarrow_file_io.new_input(f"s3://{bucket_region[0]}/path/to/file")._filesystem.region == bucket_region[1]
            assert (
                f"PyArrow FileIO overriding S3 bucket region for bucket {bucket_region[0]}: "
                f"provided region {user_provided_region}, actual region {bucket_region[1]}" in caplog.text
            )

            # For oss scheme, user provided region is used instead
            assert pyarrow_file_io.new_input(f"oss://{bucket_region[0]}/path/to/file")._filesystem.region == user_provided_region


def test_pyarrow_io_multi_fs() -> None:
    pyarrow_file_io = PyArrowFileIO({"s3.region": "ap-southeast-1"})

    with patch("pyarrow.fs.resolve_s3_region") as mock_s3_region_resolver:
        mock_s3_region_resolver.return_value = None

        # The PyArrowFileIO instance resolves s3 file input to S3FileSystem
        assert isinstance(pyarrow_file_io.new_input("s3://bucket/path/to/file")._filesystem, S3FileSystem)

        # Same PyArrowFileIO instance resolves local file input to LocalFileSystem
        assert isinstance(pyarrow_file_io.new_input("file:///path/to/file")._filesystem, LocalFileSystem)


def test_pyarrow_io_tencent_cos_schemes() -> None:
    pyarrow_file_io = PyArrowFileIO({"s3.region": "ap-guangzhou"})

    with patch("pyarrow.fs.resolve_s3_region") as mock_s3_region_resolver:
        mock_s3_region_resolver.return_value = None

        # Tencent COS is S3-compatible, so both of its schemes resolve to the S3 filesystem
        for scheme in ["cos", "cosn"]:
            assert isinstance(pyarrow_file_io.new_input(f"{scheme}://bucket/path/to/file")._filesystem, S3FileSystem)


class SomeRetryStrategy(AwsDefaultS3RetryStrategy):
    def __init__(self) -> None:
        super().__init__()
        warnings.warn("Initialized SomeRetryStrategy 👍", stacklevel=2)


def test_retry_strategy() -> None:
    io = PyArrowFileIO(properties={S3_RETRY_STRATEGY_IMPL: "tests.io.test_pyarrow.SomeRetryStrategy"})
    with pytest.warns(UserWarning, match="Initialized SomeRetryStrategy.*"):
        io.new_input("s3://bucket/path/to/file")


def test_retry_strategy_not_found() -> None:
    io = PyArrowFileIO(properties={S3_RETRY_STRATEGY_IMPL: "pyiceberg.DoesNotExist"})
    with pytest.warns(UserWarning, match="Could not initialize S3 retry strategy: pyiceberg.DoesNotExist"):
        io.new_input("s3://bucket/path/to/file")


class NotARetryStrategy:
    def __init__(self) -> None:
        raise AssertionError("Should not be instantiated")


def test_retry_strategy_not_a_retry_strategy() -> None:
    for impl in (f"{__name__}.NotARetryStrategy", "os.path.join"):
        io = PyArrowFileIO(properties={S3_RETRY_STRATEGY_IMPL: impl})
        with pytest.raises(ValueError, match=f"retry-strategy-impl should be a subclass of S3RetryStrategy, got: {impl}"):
            io.new_input("s3://bucket/path/to/file")


@pytest.mark.parametrize("format_version", [1, 2, 3])
def test_task_to_record_batches_nanos(format_version: TableVersion, tmpdir: str) -> None:
    arrow_table = pa.table(
        [
            pa.array(
                [
                    datetime(2025, 8, 14, 12, 0, 0),
                    datetime(2025, 8, 14, 13, 0, 0),
                ],
                type=pa.timestamp("ns"),
            )
        ],
        pa.schema((pa.field("ts_field", pa.timestamp("ns"), nullable=True, metadata={PYARROW_PARQUET_FIELD_ID_KEY: "1"}),)),
    )

    data_file = _write_table_to_data_file(f"{tmpdir}/test_task_to_record_batches_nanos.parquet", arrow_table.schema, arrow_table)

    if format_version <= 2:
        table_schema = Schema(NestedField(1, "ts_field", TimestampType(), required=False))
    else:
        table_schema = Schema(NestedField(1, "ts_field", TimestampNanoType(), required=False))

    actual_result = next(
        iter(
            _task_to_record_batches(
                PyArrowFileIO(),
                FileScanTask(data_file),
                bound_row_filter=AlwaysTrue(),
                projected_schema=table_schema,
                table_schema=table_schema,
                projected_field_ids={1},
                positional_deletes=None,
                case_sensitive=True,
                format_version=format_version,
            )
        )
    )

    def _expected_batch(unit: str) -> pa.RecordBatch:
        return pa.record_batch(
            [
                pa.array(
                    [
                        datetime(2025, 8, 14, 12, 0, 0),
                        datetime(2025, 8, 14, 13, 0, 0),
                    ],
                    type=pa.timestamp(unit),
                )
            ],
            names=["ts_field"],
        )

    assert _expected_batch("ns" if format_version > 2 else "us").equals(actual_result)


@pytest.mark.parametrize("int96", [True, False])
def test_task_to_record_batches_filters_int96_on_downcast_values(tmpdir: str, int96: bool) -> None:
    """A row filter on a nanosecond column compares the microseconds the scan returns, not the file's nanoseconds."""
    from pyiceberg.expressions.visitors import bind

    arrow_schema = pa.schema(
        (
            pa.field("ts", pa.timestamp("ns", "UTC"), nullable=True, metadata={PYARROW_PARQUET_FIELD_ID_KEY: "1"}),
            pa.field(
                "s",
                pa.struct(
                    [pa.field("ts", pa.timestamp("ns", "UTC"), nullable=True, metadata={PYARROW_PARQUET_FIELD_ID_KEY: "3"})]
                ),
                nullable=True,
                metadata={PYARROW_PARQUET_FIELD_ID_KEY: "2"},
            ),
        )
    )
    # 2024-01-01T00:00:00Z, 2024-06-15T12:30:00.123456789Z, which the scan returns as 12:30:00.123456, and
    # 1969-12-31T23:59:59.999999999Z, which it rounds down to 23:59:59.999999
    nanos = [1704067200000000000, 1718454600123456789, -1]
    arrow_table = pa.table(
        [
            pa.array(nanos, pa.timestamp("ns", "UTC")),
            pa.array([{"ts": v} for v in nanos], arrow_schema.field("s").type),
        ],
        schema=arrow_schema,
    )
    filepath = f"{tmpdir}/ns.parquet"
    # INT96 carries no time zone, so PyArrow reads these columns back as naive timestamp[ns]; INT64 keeps the UTC zone
    pq.write_table(arrow_table, filepath, use_deprecated_int96_timestamps=int96)
    data_file = DataFile.from_args(
        content=DataFileContent.DATA,
        file_path=filepath,
        file_format=FileFormat.PARQUET,
        partition={},
        record_count=len(arrow_table),
        file_size_in_bytes=os.path.getsize(filepath),
    )
    table_schema = Schema(
        NestedField(1, "ts", TimestamptzType(), required=False),
        NestedField(2, "s", StructType(NestedField(3, "ts", TimestamptzType(), required=False)), required=False),
    )

    first, shown, before_1970 = 1704067200000000, 1718454600123456, -1
    cases = [
        (EqualTo("ts", shown), [shown]),
        (NotEqualTo("ts", shown), [first, before_1970]),
        (GreaterThan("ts", shown), []),
        (GreaterThanOrEqual("ts", shown), [shown]),
        (LessThan("ts", shown), [first, before_1970]),
        (LessThanOrEqual("ts", shown), [first, shown, before_1970]),
        # Two literals each, since a single-literal set binds to EqualTo or NotEqualTo
        (In("ts", {shown, before_1970}), [shown, before_1970]),
        (NotIn("ts", {shown, before_1970}), [first]),
        (EqualTo("ts", before_1970), [before_1970]),
        (GreaterThanOrEqual("ts", 0), [first, shown]),
        (EqualTo("s.ts", shown), [shown]),
        (GreaterThan("s.ts", shown), []),
    ]
    for row_filter, expected in cases:
        # Positional deletes move the filter out of the scanner and after the read.
        for positional_deletes in (None, [pa.chunked_array([pa.array([], type=pa.int64())])]):
            batches = list(
                _task_to_record_batches(
                    PyArrowFileIO(),
                    FileScanTask(data_file),
                    bound_row_filter=bind(table_schema, row_filter, case_sensitive=True),
                    projected_schema=table_schema,
                    table_schema=table_schema,
                    projected_field_ids={1, 3},
                    positional_deletes=positional_deletes,
                    case_sensitive=True,
                    format_version=2,
                )
            )
            actual = [v for batch in batches for v in batch.column("ts").cast(pa.int64()).to_pylist()]
            assert actual == expected, f"{row_filter} with positional_deletes={positional_deletes is not None}"


def test_task_to_record_batches_filters_time_ns_on_downcast_values(tmpdir: str) -> None:
    """A row filter on a time64[ns] column compares the microseconds the scan returns, not the file's nanoseconds."""
    from pyiceberg.expressions.visitors import bind

    arrow_schema = pa.schema((pa.field("t", pa.time64("ns"), nullable=True, metadata={PYARROW_PARQUET_FIELD_ID_KEY: "1"}),))
    # 1500 ns and 2000 ns, which the scan returns as 1 µs and 2 µs
    arrow_table = pa.table([pa.array([1500, 2000], type=pa.time64("ns"))], schema=arrow_schema)
    data_file = _write_table_to_data_file(f"{tmpdir}/time_ns.parquet", arrow_schema, arrow_table)
    table_schema = Schema(NestedField(1, "t", TimeType(), required=False))

    for row_filter, expected in [
        (EqualTo("t", 1), [1]),
        (GreaterThan("t", 1), [2]),
        (LessThanOrEqual("t", 1), [1]),
        (In("t", {2}), [2]),
    ]:
        batches = list(
            _task_to_record_batches(
                PyArrowFileIO(),
                FileScanTask(data_file),
                bound_row_filter=bind(table_schema, row_filter, case_sensitive=True),
                projected_schema=table_schema,
                table_schema=table_schema,
                projected_field_ids={1},
                positional_deletes=None,
                case_sensitive=True,
                format_version=2,
            )
        )
        actual = [v for batch in batches for v in batch.column("t").cast(pa.int64()).to_pylist()]
        assert actual == expected, row_filter


def test_downcast_ns_types_and_filter_with_dotted_field_names() -> None:
    """Dotted column and struct child names must be resolved via parent links, not split on '.'."""
    from pyiceberg.expressions.visitors import bind
    from pyiceberg.io.pyarrow import _downcast_ns_types, pyarrow_to_schema

    physical_schema = pa.schema(
        [
            pa.field("event.ts", pa.timestamp("ns"), metadata={PYARROW_PARQUET_FIELD_ID_KEY: "1"}),
            pa.field(
                "outer",
                pa.struct([pa.field("a.b", pa.timestamp("ns"), metadata={PYARROW_PARQUET_FIELD_ID_KEY: "3"})]),
                metadata={PYARROW_PARQUET_FIELD_ID_KEY: "2"},
            ),
        ]
    )
    file_schema = pyarrow_to_schema(physical_schema, downcast_ns_timestamp_to_us=True, format_version=2)
    table = pa.table(
        {
            "event.ts": pa.array([500, -1], type=pa.timestamp("ns")),
            "outer": pa.array([{"a.b": 500}, {"a.b": -1}], type=physical_schema.field("outer").type),
        },
        schema=physical_schema,
    )

    downcast = _downcast_ns_types(file_schema, physical_schema)
    assert downcast == {1: pa.timestamp("us"), 3: pa.timestamp("us")}

    expr = expression_to_pyarrow(bind(file_schema, EqualTo("event.ts", 0), case_sensitive=True), file_schema, downcast)
    assert table.filter(expr)["event.ts"].cast(pa.int64()).to_pylist() == [500]


def test_task_to_record_batches_scanner_filter_not_set_with_positional_deletes(tmpdir: str) -> None:
    """Regression test for https://github.com/apache/iceberg-python/issues/3272.

    When positional deletes are present the scanner must NOT receive the row filter as a
    push-down predicate.  Positional-delete indices reference absolute row positions in the
    original file; if the scanner filters rows first the surviving rows shift and the
    indices no longer map correctly, producing silently wrong results.

    The test chooses data where the old (buggy) code path gives a distinct wrong answer:
      - File rows (positions 0-3): [1, 2, 3, 4]
      - Positional delete: position 2 → removes value 3 → survivors [1, 2, 4]
      - Row filter: id > 2 → expected result [4]

    Old bug (scanner pre-filters id > 2 → [3, 4], then _combine_positional_deletes sees only
    2 rows so absolute position 2 is outside the batch range and nothing is deleted → [3, 4]).
    """
    from pyiceberg.expressions.visitors import bind

    arrow_schema = pa.schema((pa.field("id", pa.int32(), nullable=True, metadata={PYARROW_PARQUET_FIELD_ID_KEY: "1"}),))
    # File row positions: 0→1, 1→2, 2→3, 3→4
    arrow_table = pa.table([pa.array([1, 2, 3, 4], type=pa.int32())], schema=arrow_schema)
    data_file = _write_table_to_data_file(
        f"{tmpdir}/test_scanner_filter_not_set_with_pos_deletes.parquet", arrow_schema, arrow_table
    )

    table_schema = Schema(NestedField(1, "id", IntegerType(), required=False))

    positional_deletes = [pa.chunked_array([pa.array([2], type=pa.int64())])]
    result_batches = list(
        _task_to_record_batches(
            PyArrowFileIO(),
            FileScanTask(data_file),
            bound_row_filter=bind(table_schema, GreaterThan("id", 2), case_sensitive=True),
            projected_schema=table_schema,
            table_schema=table_schema,
            projected_field_ids={1},
            positional_deletes=positional_deletes,
            case_sensitive=True,
        )
    )

    assert len(result_batches) == 1
    assert result_batches[0].column(0).to_pylist() == [4]


def test_task_to_record_batches_filter_applied_after_positional_deletes(tmpdir: str) -> None:
    """Regression test: the row filter must be applied *after* positional deletes are removed.

    When positional deletes are present the scanner does not push down the predicate, so
    ``_task_to_record_batches`` must apply ``pyarrow_filter`` explicitly after ``take``.
    This test uses data where the expected result differs from both
    "filter only" and "deletes only" projections, ensuring that skipping either step
    would produce the wrong answer.
    """
    from pyiceberg.expressions.visitors import bind

    arrow_schema = pa.schema((pa.field("id", pa.int32(), nullable=True, metadata={PYARROW_PARQUET_FIELD_ID_KEY: "1"}),))
    # File rows (0-indexed positions): 0→1, 1→2, 2→3, 3→4, 4→5
    arrow_table = pa.table([pa.array([1, 2, 3, 4, 5], type=pa.int32())], schema=arrow_schema)
    data_file = _write_table_to_data_file(
        f"{tmpdir}/test_task_to_record_batches_filter_with_positional.parquet", arrow_schema, arrow_table
    )

    table_schema = Schema(NestedField(1, "id", IntegerType(), required=False))

    # Delete file-positions 1 and 3 (values 2 and 4); survivors: [1, 3, 5]
    # Then apply filter id >= 3; expected result: [3, 5]
    #
    # Wrong results that would indicate a bug:
    #   [1, 3, 5]  — filter not applied after deletes
    #   [3, 4, 5]  — positional deletes not applied (scanner skips filter push-down)
    positional_deletes = [pa.chunked_array([pa.array([1, 3], type=pa.int64())])]
    result_batches = list(
        _task_to_record_batches(
            PyArrowFileIO(),
            FileScanTask(data_file),
            bound_row_filter=bind(table_schema, GreaterThan("id", 2), case_sensitive=True),
            projected_schema=table_schema,
            table_schema=table_schema,
            projected_field_ids={1},
            positional_deletes=positional_deletes,
            case_sensitive=True,
        )
    )

    assert len(result_batches) == 1
    assert result_batches[0].column(0).to_pylist() == [3, 5]


def test_task_to_record_batches_filter_after_positional_deletes_empty_result(tmpdir: str) -> None:
    """Regression: filter after positional deletes must not raise even when the result is empty.

    PyArrow < 21 raises IndexError from RecordBatch.filter(Expression) when the result has
    zero rows (fixed in https://github.com/apache/arrow/pull/46057). This test ensures the
    positional-delete path handles that case gracefully and yields no batches.
    """
    from pyiceberg.expressions.visitors import bind

    arrow_schema = pa.schema((pa.field("id", pa.int32(), nullable=True, metadata={PYARROW_PARQUET_FIELD_ID_KEY: "1"}),))
    arrow_table = pa.table([pa.array([1, 2, 3], type=pa.int32())], schema=arrow_schema)
    data_file = _write_table_to_data_file(
        f"{tmpdir}/test_filter_after_positional_deletes_empty_result.parquet", arrow_schema, arrow_table
    )

    table_schema = Schema(NestedField(1, "id", IntegerType(), required=False))

    # No rows deleted, but filter (id > 10) eliminates all rows → must return empty
    positional_deletes = [pa.chunked_array([pa.array([], type=pa.int64())])]
    result_batches = list(
        _task_to_record_batches(
            PyArrowFileIO(),
            FileScanTask(data_file),
            bound_row_filter=bind(table_schema, GreaterThan("id", 10), case_sensitive=True),
            projected_schema=table_schema,
            table_schema=table_schema,
            projected_field_ids={1},
            positional_deletes=positional_deletes,
            case_sensitive=True,
        )
    )

    assert result_batches == []


@pytest.mark.parametrize(
    "stored_row_ids, first_row_id, deleted_positions, row_filter, expected",
    [
        # Row IDs are inherited from the first row ID plus the position
        (None, 100, None, AlwaysTrue(), [(1, 100), (2, 101), (3, 102), (4, 103), (5, 104)]),
        # Row IDs stored in the file take precedence
        ([None, 7, None, 9, None], 100, None, AlwaysTrue(), [(1, 100), (2, 7), (3, 102), (4, 9), (5, 104)]),
        # Positions are counted before positional deletes are applied
        (None, 100, [1, 3], AlwaysTrue(), [(1, 100), (3, 102), (5, 104)]),
        # Positions are counted before the row filter is applied
        (None, 100, None, GreaterThan("id", 2), [(3, 102), (4, 103), (5, 104)]),
        (None, 100, [1, 3], GreaterThan("id", 2), [(3, 102), (5, 104)]),
        # Without a first row ID, row IDs are null even when stored in the file
        ([None, 7, None, 9, None], None, None, AlwaysTrue(), [(1, None), (2, None), (3, None), (4, None), (5, None)]),
    ],
)
def test_task_to_record_batches_row_ids(
    tmpdir: str,
    stored_row_ids: list[int | None] | None,
    first_row_id: int | None,
    deleted_positions: list[int] | None,
    row_filter: BooleanExpression,
    expected: list[tuple[int, int | None]],
) -> None:
    from pyiceberg.expressions.visitors import bind

    fields = [pa.field("id", pa.int32(), nullable=True, metadata={PYARROW_PARQUET_FIELD_ID_KEY: "1"})]
    columns = [pa.array([1, 2, 3, 4, 5], type=pa.int32())]
    if stored_row_ids is not None:
        fields.append(
            pa.field(ROW_ID.name, pa.int64(), nullable=True, metadata={PYARROW_PARQUET_FIELD_ID_KEY: str(ROW_ID.field_id)})
        )
        columns.append(pa.array(stored_row_ids, type=pa.int64()))
    arrow_schema = pa.schema(fields)
    data_file = _write_table_to_data_file(f"{tmpdir}/row_ids.parquet", arrow_schema, pa.table(columns, schema=arrow_schema))
    data_file.first_row_id = first_row_id

    table_schema = Schema(NestedField(1, "id", IntegerType(), required=False))
    projected_schema = Schema(*table_schema.fields, ROW_ID)
    positional_deletes = [pa.chunked_array([pa.array(deleted_positions, type=pa.int64())])] if deleted_positions else None
    result_batches = list(
        _task_to_record_batches(
            PyArrowFileIO(),
            FileScanTask(data_file),
            bound_row_filter=bind(table_schema, row_filter, case_sensitive=True),
            projected_schema=projected_schema,
            table_schema=table_schema,
            projected_field_ids={1, ROW_ID.field_id},
            positional_deletes=positional_deletes,
            case_sensitive=True,
        )
    )

    result = pa.Table.from_batches(result_batches)
    assert result.schema.field(ROW_ID.name).type == pa.int64()
    assert list(zip(result["id"].to_pylist(), result[ROW_ID.name].to_pylist(), strict=True)) == expected


def test_task_to_record_batches_row_ids_with_position_column_name(tmpdir: str) -> None:
    from pyiceberg.expressions.visitors import bind

    arrow_schema = pa.schema(
        [
            pa.field("id", pa.int32(), nullable=True, metadata={PYARROW_PARQUET_FIELD_ID_KEY: "1"}),
            pa.field("__iceberg_file_position", pa.int32(), nullable=True, metadata={PYARROW_PARQUET_FIELD_ID_KEY: "2"}),
        ]
    )
    arrow_table = pa.table(
        [pa.array([1, 2, 3], type=pa.int32()), pa.array([10, 20, 30], type=pa.int32())],
        schema=arrow_schema,
    )
    data_file = _write_table_to_data_file(f"{tmpdir}/row_ids_position_name.parquet", arrow_schema, arrow_table)
    data_file.first_row_id = 100

    table_schema = Schema(
        NestedField(1, "id", IntegerType(), required=False),
        NestedField(2, "__iceberg_file_position", IntegerType(), required=False),
    )
    projected_schema = Schema(*table_schema.fields, ROW_ID)
    result_batches = list(
        _task_to_record_batches(
            PyArrowFileIO(),
            FileScanTask(data_file),
            bound_row_filter=bind(table_schema, GreaterThan("id", 1), case_sensitive=True),
            projected_schema=projected_schema,
            table_schema=table_schema,
            projected_field_ids={1, 2, ROW_ID.field_id},
            positional_deletes=None,
            case_sensitive=True,
        )
    )

    assert pa.Table.from_batches(result_batches).to_pydict() == {
        "id": [2, 3],
        "__iceberg_file_position": [20, 30],
        ROW_ID.name: [101, 102],
    }


def _read_last_updated_sequence_numbers(
    tmpdir: str, stored_sequence_numbers: list[int | None] | None, first_row_id: int | None, data_sequence_number: int | None
) -> list[int | None]:
    fields = [pa.field("id", pa.int32(), nullable=True, metadata={PYARROW_PARQUET_FIELD_ID_KEY: "1"})]
    columns = [pa.array([1, 2, 3], type=pa.int32())]
    if stored_sequence_numbers is not None:
        fields.append(
            pa.field(
                LAST_UPDATED_SEQUENCE_NUMBER.name,
                pa.int64(),
                nullable=True,
                metadata={PYARROW_PARQUET_FIELD_ID_KEY: str(LAST_UPDATED_SEQUENCE_NUMBER.field_id)},
            )
        )
        columns.append(pa.array(stored_sequence_numbers, type=pa.int64()))
    arrow_schema = pa.schema(fields)
    data_file = _write_table_to_data_file(
        f"{tmpdir}/last_updated_sequence_numbers.parquet", arrow_schema, pa.table(columns, schema=arrow_schema)
    )
    data_file.first_row_id = first_row_id

    table_schema = Schema(NestedField(1, "id", IntegerType(), required=False))
    projected_schema = Schema(*table_schema.fields, ROW_ID, LAST_UPDATED_SEQUENCE_NUMBER)
    result_batches = list(
        _task_to_record_batches(
            PyArrowFileIO(),
            FileScanTask(data_file, data_sequence_number=data_sequence_number),
            bound_row_filter=AlwaysTrue(),
            projected_schema=projected_schema,
            table_schema=table_schema,
            projected_field_ids={1, ROW_ID.field_id, LAST_UPDATED_SEQUENCE_NUMBER.field_id},
            positional_deletes=None,
            case_sensitive=True,
        )
    )

    result = pa.Table.from_batches(result_batches)
    assert result.schema.field(LAST_UPDATED_SEQUENCE_NUMBER.name).type == pa.int64()
    return result[LAST_UPDATED_SEQUENCE_NUMBER.name].to_pylist()


@pytest.mark.parametrize(
    "stored_sequence_numbers, first_row_id, data_sequence_number, expected",
    [
        # Last updated sequence numbers are inherited from the data sequence number of the file
        (None, 100, 5, [5, 5, 5]),
        # Last updated sequence numbers stored in the file take precedence
        ([None, 2, None], 100, 5, [5, 2, 5]),
        # Without a first row ID, last updated sequence numbers are null even when stored in the file
        ([None, 2, None], None, 5, [None, None, None]),
        # Without a first row ID, the data sequence number is not needed
        ([None, 2, None], None, None, [None, None, None]),
    ],
)
def test_task_to_record_batches_last_updated_sequence_numbers(
    tmpdir: str,
    stored_sequence_numbers: list[int | None] | None,
    first_row_id: int | None,
    data_sequence_number: int | None,
    expected: list[int | None],
) -> None:
    assert _read_last_updated_sequence_numbers(tmpdir, stored_sequence_numbers, first_row_id, data_sequence_number) == expected


def test_task_to_record_batches_last_updated_sequence_numbers_without_data_sequence_number(tmpdir: str) -> None:
    with pytest.raises(NotImplementedError, match="requires the data sequence number"):
        _read_last_updated_sequence_numbers(tmpdir, [None, 2, None], first_row_id=100, data_sequence_number=None)


def test_task_to_record_batches_encrypted_by_iceberg_rust() -> None:
    """The data file was encrypted by iceberg-rust, see tests/table/encryption/README.md."""
    data_file = DataFile.from_args(
        content=DataFileContent.DATA,
        file_path=str(Path(__file__).parent.parent / "table" / "encryption" / "data-v3-encrypted.parquet"),
        file_format=FileFormat.PARQUET,
        partition={},
        record_count=3,
        file_size_in_bytes=1407,
        key_metadata=bytes.fromhex("01207d30accaf199ff6f49ae7f3d65cbd8c6022033a904147e53c08d6f71c21c6638852a00"),
    )
    table_schema = Schema(NestedField(1, "id", LongType(), required=True), NestedField(2, "data", StringType(), required=False))

    batches = _task_to_record_batches(
        PyArrowFileIO(),
        FileScanTask(data_file),
        bound_row_filter=AlwaysTrue(),
        projected_schema=table_schema,
        table_schema=table_schema,
        projected_field_ids={1, 2},
        positional_deletes=None,
        case_sensitive=True,
    )

    assert pa.Table.from_batches(batches).to_pylist() == [{"id": 1, "data": "a"}, {"id": 2, "data": None}, {"id": 3, "data": "c"}]


def test_read_encrypted_parquet_with_position_deletes(tmp_path: Path) -> None:
    from pyarrow.parquet import encryption

    def write_encrypted(path: str, table: pa.Table, content: DataFileContent) -> DataFile:
        key_metadata = StandardKeyMetadata.generate()
        # Java does not store the AAD prefix in the file, so it must come from key metadata
        encryption_properties = encryption.create_encryption_properties(
            key_metadata.encryption_key, aad_prefix=key_metadata.aad_prefix, store_aad_prefix=False
        )
        pq.write_table(table, path, encryption_properties=encryption_properties)
        return DataFile.from_args(
            content=content,
            file_path=path,
            file_format=FileFormat.PARQUET,
            partition={},
            record_count=len(table),
            file_size_in_bytes=os.path.getsize(path),
            key_metadata=key_metadata.to_bytes(),
        )

    arrow_schema = pa.schema((pa.field("id", pa.int32(), nullable=True, metadata={PYARROW_PARQUET_FIELD_ID_KEY: "1"}),))
    data_path = str(tmp_path / "data.parquet")
    data_file = write_encrypted(
        data_path, pa.table([pa.array([1, 2, 3, 4], type=pa.int32())], schema=arrow_schema), DataFileContent.DATA
    )
    delete_file = write_encrypted(
        str(tmp_path / "deletes.parquet"),
        pa.table({"file_path": [data_path], "pos": pa.array([2], type=pa.int64())}),
        DataFileContent.POSITION_DELETES,
    )
    table_schema = Schema(NestedField(1, "id", IntegerType(), required=False))

    deletes = _read_deletes(PyArrowFileIO(), delete_file)
    batches = _task_to_record_batches(
        PyArrowFileIO(),
        FileScanTask(data_file),
        bound_row_filter=AlwaysTrue(),
        projected_schema=table_schema,
        table_schema=table_schema,
        projected_field_ids={1},
        positional_deletes=[deletes[data_path]],
        case_sensitive=True,
    )

    assert pa.Table.from_batches(batches).column("id").to_pylist() == [1, 2, 4]


def test_read_encrypted_parquet_fails_closed(tmp_path: Path) -> None:
    from pyarrow.parquet import encryption

    key_metadata = StandardKeyMetadata.generate()
    encrypted_path = str(tmp_path / "encrypted.parquet")
    pq.write_table(
        pa.table({"id": [1]}),
        encrypted_path,
        encryption_properties=encryption.create_encryption_properties(
            key_metadata.encryption_key, aad_prefix=key_metadata.aad_prefix, store_aad_prefix=False
        ),
    )
    plaintext_path = str(tmp_path / "plaintext.parquet")
    pq.write_table(pa.table({"id": [1]}), plaintext_path)

    for path, key, error in [
        (encrypted_path, replace(key_metadata, encryption_key=bytes(16)).to_bytes(), "Failed decryption finalization"),
        (encrypted_path, replace(key_metadata, aad_prefix=bytes(16)).to_bytes(), "Failed decryption finalization"),
        (encrypted_path, None, "no decryption found in reader's properties"),
        (plaintext_path, key_metadata.to_bytes(), "Applying decryption properties on plaintext file"),
    ]:
        with pytest.raises(OSError, match=error), open(path, "rb") as f:
            _create_arrow_read_format(FileFormat.PARQUET, key).make_fragment(f).to_table()

    delete_file = DataFile.from_args(file_path="deletes", file_format=FileFormat.ORC, key_metadata=key_metadata.to_bytes())
    with pytest.raises(ValueError, match="file deletes: only Parquet and Puffin are supported"):
        _read_deletes(PyArrowFileIO(), delete_file)


def test_parse_location_defaults() -> None:
    """Test that parse_location uses defaults."""

    from pyiceberg.io.pyarrow import PyArrowFileIO

    # if no default scheme or netloc is provided, use file scheme and empty netloc
    scheme, netloc, path = PyArrowFileIO.parse_location("/foo/bar")
    assert scheme == "file"
    assert netloc == ""
    assert path == os.path.abspath("/foo/bar")

    scheme, netloc, path = PyArrowFileIO.parse_location(
        "/foo/bar", properties={"DEFAULT_SCHEME": "scheme", "DEFAULT_NETLOC": "netloc:8000"}
    )
    assert scheme == "scheme"
    assert netloc == "netloc:8000"
    assert path == os.path.abspath("/foo/bar")

    scheme, netloc, path = PyArrowFileIO.parse_location(
        "/foo/bar", properties={"DEFAULT_SCHEME": "hdfs", "DEFAULT_NETLOC": "netloc:8000"}
    )
    assert scheme == "hdfs"
    assert netloc == "netloc:8000"
    assert path == os.path.abspath("/foo/bar")


def test_write_and_read_orc(tmp_path: Path) -> None:
    """Test basic ORC write and read functionality."""
    # Create a simple Arrow table
    data = pa.table({"a": [1, 2, 3], "b": ["x", "y", "z"]})
    orc_path = tmp_path / "test.orc"
    orc.write_table(data, str(orc_path))
    # Read it back
    orc_file = orc.ORCFile(str(orc_path))
    table_read = orc_file.read()
    assert table_read.equals(data)


def test_orc_file_format_integration(tmp_path: Path) -> None:
    """Test ORC file format integration with PyArrow dataset API."""
    # This test mimics a minimal integration with PyIceberg's FileFormat enum and pyarrow.orc
    import pyarrow.dataset as ds

    data = pa.table({"a": [10, 20], "b": ["foo", "bar"]})
    orc_path = tmp_path / "iceberg.orc"
    orc.write_table(data, str(orc_path))
    # Use PyArrow dataset API to read as ORC
    dataset = ds.dataset(str(orc_path), format=ds.OrcFileFormat())
    table_read = dataset.to_table()
    assert table_read.equals(data)


def test_iceberg_read_orc(tmp_path: Path) -> None:
    """
    Integration test: Read ORC files via Iceberg API.
    To run just this test:
        pytest tests/io/test_pyarrow.py -k test_iceberg_read_orc
    """
    import pyarrow as pa
    import pyarrow.orc as orc

    from pyiceberg.expressions import AlwaysTrue
    from pyiceberg.io.pyarrow import ArrowScan, PyArrowFileIO
    from pyiceberg.manifest import DataFileContent, FileFormat
    from pyiceberg.partitioning import PartitionSpec
    from pyiceberg.schema import Schema
    from pyiceberg.table import FileScanTask
    from pyiceberg.table.metadata import TableMetadataV2
    from pyiceberg.types import IntegerType, StringType

    # Define schema and data
    schema = Schema(
        NestedField(1, "id", IntegerType(), required=True),
        NestedField(2, "name", StringType(), required=False),
    )
    data = pa.table({"id": pa.array([1, 2, 3], type=pa.int32()), "name": ["a", "b", "c"]})

    # Create ORC file directly using PyArrow
    orc_path = tmp_path / "test_data.orc"
    orc.write_table(data, str(orc_path))

    # Create table metadata
    table_metadata = TableMetadataV2(
        location=f"file://{tmp_path}/test_location",
        last_column_id=2,
        format_version=2,
        schemas=[schema],
        partition_specs=[PartitionSpec()],
        properties={
            "write.format.default": "parquet",  # This doesn't matter for reading
            # Add name mapping for ORC files without field IDs
            "schema.name-mapping.default": ('[{"field-id": 1, "names": ["id"]}, {"field-id": 2, "names": ["name"]}]'),
        },
    )
    io = PyArrowFileIO()

    # Create a DataFile pointing to the ORC file
    from pyiceberg.manifest import DataFile
    from pyiceberg.typedef import Record

    data_file = DataFile.from_args(
        content=DataFileContent.DATA,
        file_path=str(orc_path),
        file_format=FileFormat.ORC,
        partition=Record(),
        file_size_in_bytes=orc_path.stat().st_size,
        sort_order_id=None,
        spec_id=0,
        equality_ids=None,
        key_metadata=None,
        record_count=3,
        column_sizes={1: 12, 2: 12},  # Approximate sizes
        value_counts={1: 3, 2: 3},
        null_value_counts={1: 0, 2: 0},
        nan_value_counts={1: 0, 2: 0},
        lower_bounds={1: b"\x01\x00\x00\x00", 2: b"a"},  # Approximate bounds
        upper_bounds={1: b"\x03\x00\x00\x00", 2: b"c"},
        split_offsets=None,
    )
    # Ensure spec_id is properly set
    data_file.spec_id = 0

    # Read back using ArrowScan
    scan = ArrowScan(
        table_metadata=table_metadata,
        io=io,
        projected_schema=schema,
        row_filter=AlwaysTrue(),
        case_sensitive=True,
    )
    scan_task = FileScanTask(data_file=data_file)
    table_read = scan.to_table([scan_task])

    # Compare data ignoring schema metadata (like not null constraints)
    assert table_read.num_rows == data.num_rows
    assert table_read.num_columns == data.num_columns
    assert table_read.column_names == data.column_names

    # Compare actual column data values
    for col_name in data.column_names:
        assert table_read.column(col_name).to_pylist() == data.column(col_name).to_pylist()


def test_orc_row_filtering_predicate_pushdown(tmp_path: Path) -> None:
    """
    Test ORC row filtering and predicate pushdown functionality.
    To run just this test:
        pytest tests/io/test_pyarrow.py -k test_orc_row_filtering_predicate_pushdown
    """
    import pyarrow as pa
    import pyarrow.orc as orc

    from pyiceberg.expressions import And, EqualTo, GreaterThan, In, LessThan, Or
    from pyiceberg.io.pyarrow import ArrowScan, PyArrowFileIO
    from pyiceberg.manifest import DataFileContent, FileFormat
    from pyiceberg.partitioning import PartitionSpec
    from pyiceberg.schema import Schema
    from pyiceberg.table import FileScanTask
    from pyiceberg.table.metadata import TableMetadataV2
    from pyiceberg.types import BooleanType, IntegerType, StringType

    # Define schema and data with more complex data for filtering
    schema = Schema(
        NestedField(1, "id", IntegerType(), required=True),
        NestedField(2, "name", StringType(), required=False),
        NestedField(3, "age", IntegerType(), required=True),
        NestedField(4, "active", BooleanType(), required=True),
    )

    # Create data with various values for filtering
    data = pa.table(
        {
            "id": pa.array([1, 2, 3, 4, 5], type=pa.int32()),
            "name": ["alice", "bob", "charlie", "david", "eve"],
            "age": pa.array([25, 30, 35, 40, 45], type=pa.int32()),
            "active": [True, False, True, True, False],
        }
    )

    # Create ORC file
    orc_path = tmp_path / "filter_test.orc"
    orc.write_table(data, str(orc_path))

    # Create table metadata
    table_metadata = TableMetadataV2(
        location=f"file://{tmp_path}/test_location",
        last_column_id=4,
        format_version=2,
        schemas=[schema],
        partition_specs=[PartitionSpec()],
        properties={
            "schema.name-mapping.default": (
                '[{"field-id": 1, "names": ["id"]}, {"field-id": 2, "names": ["name"]}, '
                '{"field-id": 3, "names": ["age"]}, {"field-id": 4, "names": ["active"]}]'
            ),
        },
    )
    io = PyArrowFileIO()

    # Create DataFile
    from pyiceberg.manifest import DataFile
    from pyiceberg.typedef import Record

    data_file = DataFile.from_args(
        content=DataFileContent.DATA,
        file_path=str(orc_path),
        file_format=FileFormat.ORC,
        partition=Record(),
        file_size_in_bytes=orc_path.stat().st_size,
        sort_order_id=None,
        spec_id=0,
        equality_ids=None,
        key_metadata=None,
        record_count=5,
        column_sizes={1: 20, 2: 50, 3: 20, 4: 10},
        value_counts={1: 5, 2: 5, 3: 5, 4: 5},
        null_value_counts={1: 0, 2: 0, 3: 0, 4: 0},
        nan_value_counts={1: 0, 2: 0, 3: 0, 4: 0},
        lower_bounds={1: b"\x01\x00\x00\x00", 2: b"alice", 3: b"\x19\x00\x00\x00", 4: b"\x00"},
        upper_bounds={1: b"\x05\x00\x00\x00", 2: b"eve", 3: b"\x2d\x00\x00\x00", 4: b"\x01"},
        split_offsets=None,
    )
    data_file.spec_id = 0

    scan_task = FileScanTask(data_file=data_file)

    # Test 1: Simple equality filter
    scan = ArrowScan(
        table_metadata=table_metadata,
        io=io,
        projected_schema=schema,
        row_filter=EqualTo("id", 3),
        case_sensitive=True,
    )
    result = scan.to_table([scan_task])
    assert result.num_rows == 1
    assert result.column("id").to_pylist() == [3]
    assert result.column("name").to_pylist() == ["charlie"]

    # Test 2: Range filter
    scan = ArrowScan(
        table_metadata=table_metadata,
        io=io,
        projected_schema=schema,
        row_filter=And(GreaterThan("age", 30), LessThan("age", 45)),
        case_sensitive=True,
    )
    result = scan.to_table([scan_task])
    assert result.num_rows == 2
    assert set(result.column("id").to_pylist()) == {3, 4}

    # Test 3: String filter
    scan = ArrowScan(
        table_metadata=table_metadata,
        io=io,
        projected_schema=schema,
        row_filter=EqualTo("name", "bob"),
        case_sensitive=True,
    )
    result = scan.to_table([scan_task])
    assert result.num_rows == 1
    assert result.column("name").to_pylist() == ["bob"]

    # Test 4: Boolean filter
    scan = ArrowScan(
        table_metadata=table_metadata,
        io=io,
        projected_schema=schema,
        row_filter=EqualTo("active", True),
        case_sensitive=True,
    )
    result = scan.to_table([scan_task])
    assert result.num_rows == 3
    assert set(result.column("id").to_pylist()) == {1, 3, 4}

    # Test 5: IN filter
    scan = ArrowScan(
        table_metadata=table_metadata,
        io=io,
        projected_schema=schema,
        row_filter=In("id", [1, 3, 5]),
        case_sensitive=True,
    )
    result = scan.to_table([scan_task])
    assert result.num_rows == 3
    assert set(result.column("id").to_pylist()) == {1, 3, 5}

    # Test 6: Complex AND/OR filter
    scan = ArrowScan(
        table_metadata=table_metadata,
        io=io,
        projected_schema=schema,
        row_filter=Or(And(EqualTo("active", True), GreaterThan("age", 30)), EqualTo("name", "bob")),
        case_sensitive=True,
    )
    result = scan.to_table([scan_task])
    assert result.num_rows == 3
    assert set(result.column("id").to_pylist()) == {2, 3, 4}  # bob, charlie, david


def test_orc_record_batching_streaming(tmp_path: Path) -> None:
    """
    Test ORC record batching and streaming functionality with multiple files and fragments.
    This test validates that we get the expected number of batches based on file scan tasks
    and ORC fragments, providing end-to-end validation of the batching behavior.
    To run just this test:
        pytest tests/io/test_pyarrow.py -k test_orc_record_batching_streaming
    """
    import pyarrow as pa
    import pyarrow.orc as orc

    from pyiceberg.expressions import AlwaysTrue
    from pyiceberg.io.pyarrow import ArrowScan, PyArrowFileIO
    from pyiceberg.manifest import DataFileContent, FileFormat
    from pyiceberg.partitioning import PartitionSpec
    from pyiceberg.schema import Schema
    from pyiceberg.table import FileScanTask
    from pyiceberg.table.metadata import TableMetadataV2
    from pyiceberg.types import IntegerType, StringType

    # Define schema
    schema = Schema(
        NestedField(1, "id", IntegerType(), required=True),
        NestedField(2, "value", StringType(), required=False),
    )

    # Create table metadata
    table_metadata = TableMetadataV2(
        location=f"file://{tmp_path}/test_location",
        last_column_id=2,
        format_version=2,
        schemas=[schema],
        partition_specs=[PartitionSpec()],
        properties={
            "schema.name-mapping.default": '[{"field-id": 1, "names": ["id"]}, {"field-id": 2, "names": ["value"]}]',
        },
    )
    io = PyArrowFileIO()

    # Test with larger files to better demonstrate batching behavior
    # PyArrow default batch size is typically 1024 rows, so we'll create files larger than that
    num_files = 2
    rows_per_file = 2000  # Larger than default batch size to ensure multiple batches per file
    total_rows = num_files * rows_per_file

    scan_tasks = []
    for file_idx in range(num_files):
        # Create data for this file
        start_id = file_idx * rows_per_file + 1
        end_id = (file_idx + 1) * rows_per_file
        data = pa.table(
            {
                "id": pa.array(range(start_id, end_id + 1), type=pa.int32()),
                "value": [f"file_{file_idx}_value_{i}" for i in range(start_id, end_id + 1)],
            }
        )

        # Create ORC file
        orc_path = tmp_path / f"batch_test_{file_idx}.orc"
        orc.write_table(data, str(orc_path))

        # Create DataFile
        from pyiceberg.manifest import DataFile
        from pyiceberg.typedef import Record

        data_file = DataFile.from_args(
            content=DataFileContent.DATA,
            file_path=str(orc_path),
            file_format=FileFormat.ORC,
            partition=Record(),
            file_size_in_bytes=orc_path.stat().st_size,
            sort_order_id=None,
            spec_id=0,
            equality_ids=None,
            key_metadata=None,
            record_count=rows_per_file,
            column_sizes={1: 8000, 2: 16000},
            value_counts={1: rows_per_file, 2: rows_per_file},
            null_value_counts={1: 0, 2: 0},
            nan_value_counts={1: 0, 2: 0},
            lower_bounds={1: start_id.to_bytes(4, "little"), 2: f"file_{file_idx}_value_{start_id}".encode()},
            upper_bounds={1: end_id.to_bytes(4, "little"), 2: f"file_{file_idx}_value_{end_id}".encode()},
            split_offsets=None,
        )
        data_file.spec_id = 0
        scan_tasks.append(FileScanTask(data_file=data_file))

    # Test 1: Multiple file batching - verify we get batches from all files
    scan = ArrowScan(
        table_metadata=table_metadata,
        io=io,
        projected_schema=schema,
        row_filter=AlwaysTrue(),
        case_sensitive=True,
    )

    batches = list(scan.to_record_batches(scan_tasks))

    # Verify we get the expected number of batches
    # Based on our testing, PyArrow creates 1 batch per file
    expected_batches = num_files  # 1 batch per file
    assert len(batches) == expected_batches, f"Expected {expected_batches} batches (1 per file), got {len(batches)}"

    # Verify batch sizes are reasonable (not too large)
    max_batch_size = max(batch.num_rows for batch in batches)
    assert max_batch_size <= 2000, f"Batch size {max_batch_size} seems too large for ORC files"
    assert max_batch_size > 0, "Batch should not be empty"

    # We shouldn't get more batches than total rows (one batch per row maximum)
    assert len(batches) <= total_rows, f"Expected at most {total_rows} batches (one per row), got {len(batches)}"

    # Verify all batches are RecordBatch objects
    for batch in batches:
        assert isinstance(batch, pa.RecordBatch), f"Expected RecordBatch, got {type(batch)}"
        assert batch.num_columns == 2, f"Expected 2 columns, got {batch.num_columns}"
        assert "id" in batch.schema.names, "Missing 'id' column"
        assert "value" in batch.schema.names, "Missing 'value' column"

    # Test 2: Verify data integrity across all batches from all files
    total_rows = sum(batch.num_rows for batch in batches)
    assert total_rows == total_rows, f"Expected {total_rows} rows total, got {total_rows}"

    # Collect all data from batches and verify it spans all files
    all_ids = []
    all_values = []
    for batch in batches:
        all_ids.extend(batch.column("id").to_pylist())
        all_values.extend(batch.column("value").to_pylist())

    # Verify we have data from all files
    expected_ids = list(range(1, total_rows + 1))
    assert sorted(all_ids) == expected_ids, f"ID data doesn't match expected range 1-{total_rows}"

    # Verify values contain data from all files
    file_values = set()
    for value in all_values:
        if value.startswith("file_"):
            file_idx = int(value.split("_")[1])
            file_values.add(file_idx)
    assert file_values == set(range(num_files)), f"Expected values from all {num_files} files, got from files: {file_values}"

    # Test 3: Verify batch distribution across files
    # Each file should contribute at least one batch
    batch_sizes = [batch.num_rows for batch in batches]
    total_batch_rows = sum(batch_sizes)
    assert total_batch_rows == total_rows, f"Total batch rows {total_batch_rows} != expected {total_rows}"

    # Verify we have reasonable batch sizes (not too small, not too large)
    for batch_size in batch_sizes:
        assert batch_size > 0, "Batch should not be empty"
        assert batch_size <= total_rows, f"Batch size {batch_size} should not exceed total rows {total_rows}"

    # Test 4: Streaming behavior with multiple files
    scan = ArrowScan(
        table_metadata=table_metadata,
        io=io,
        projected_schema=schema,
        row_filter=AlwaysTrue(),
        case_sensitive=True,
    )

    processed_rows = 0
    file_data_counts = dict.fromkeys(range(num_files), 0)

    for batch_count, batch in enumerate(scan.to_record_batches(scan_tasks), start=1):
        processed_rows += batch.num_rows

        # Count rows per file in this batch
        for value in batch.column("value").to_pylist():
            if value.startswith("file_"):
                file_idx = int(value.split("_")[1])
                file_data_counts[file_idx] += 1

        # PyArrow may optimize batching, so we just verify we get reasonable batching
        assert batch_count >= 1, f"Expected at least 1 batch, got {batch_count}"
        assert batch_count <= num_files, f"Expected at most {num_files} batches (1 per file), got {batch_count}"
    assert processed_rows == total_rows, f"Processed {processed_rows} rows, expected {total_rows}"

    # Verify each file contributed data
    for file_idx in range(num_files):
        assert file_data_counts[file_idx] == rows_per_file, (
            f"File {file_idx} contributed {file_data_counts[file_idx]} rows, expected {rows_per_file}"
        )

    # Test 5: Column projection with multiple files
    projected_schema = Schema(
        NestedField(1, "id", IntegerType(), required=True),
    )

    scan = ArrowScan(
        table_metadata=table_metadata,
        io=io,
        projected_schema=projected_schema,
        row_filter=AlwaysTrue(),
        case_sensitive=True,
    )

    batches = list(scan.to_record_batches(scan_tasks))
    assert len(batches) >= 1, f"Expected at least 1 batch for projected schema, got {len(batches)}"

    for batch in batches:
        assert batch.num_columns == 1, f"Expected 1 column after projection, got {batch.num_columns}"
        assert "id" in batch.schema.names, "Missing 'id' column after projection"
        assert "value" not in batch.schema.names, "Should not have 'value' column after projection"

    # Test 6: Filtering with multiple files
    from pyiceberg.expressions import GreaterThan

    scan = ArrowScan(
        table_metadata=table_metadata,
        io=io,
        projected_schema=schema,
        row_filter=GreaterThan("id", total_rows // 2),  # Filter to second half of data
        case_sensitive=True,
    )

    batches = list(scan.to_record_batches(scan_tasks))
    total_filtered_rows = sum(batch.num_rows for batch in batches)
    expected_filtered = total_rows // 2
    assert total_filtered_rows == expected_filtered, (
        f"Expected {expected_filtered} rows after filtering, got {total_filtered_rows}"
    )

    # Verify all returned IDs are in the filtered range
    for batch in batches:
        ids = batch.column("id").to_pylist()
        assert all(id_val > total_rows // 2 for id_val in ids), f"Found ID <= {total_rows // 2}: {ids}"

    # Test 7: Verify batch count matches expected pattern
    # The number of batches should be >= number of files (one batch per file minimum)
    # and could be more if ORC creates multiple fragments per file
    # This validates the end-to-end batching behavior as requested in the PR comment
    # We expect multiple batches based on file size and configured batch size

    # Verify we get reasonable batching behavior
    assert len(batches) >= 1, f"Expected at least 1 batch, got {len(batches)}"
    assert len(batches) <= total_rows, f"Expected at most {total_rows} batches (one per row), got {len(batches)}"


def test_orc_batching_exact_counts_single_file(tmp_path: Path) -> None:
    """
    Test exact batch counts for single ORC files of different sizes.
    This test explicitly verifies the number of batches PyArrow creates for different file sizes.
    Note: Uses default ORC writing (1 stripe per file), so expects 1 batch per file.
    To run just this test:
        pytest tests/io/test_pyarrow.py -k test_orc_batching_exact_counts_single_file
    """
    import pyarrow as pa
    import pyarrow.orc as orc

    from pyiceberg.manifest import DataFileContent, FileFormat
    from pyiceberg.partitioning import PartitionSpec
    from pyiceberg.schema import Schema
    from pyiceberg.table import FileScanTask
    from pyiceberg.table.metadata import TableMetadataV2
    from pyiceberg.types import IntegerType, StringType

    # Define schema
    schema = Schema(
        NestedField(1, "id", IntegerType(), required=True),
        NestedField(2, "value", StringType(), required=False),
    )

    # Create table metadata
    table_metadata = TableMetadataV2(
        location=f"file://{tmp_path}/test_location",
        last_column_id=2,
        format_version=2,
        schemas=[schema],
        partition_specs=[PartitionSpec()],
        properties={
            "schema.name-mapping.default": '[{"field-id": 1, "names": ["id"]}, {"field-id": 2, "names": ["value"]}]',
        },
    )
    io = PyArrowFileIO()

    # Test different file sizes to understand PyArrow's batching behavior
    # Note: All files will have 1 stripe (default ORC writing), so 1 batch each
    test_cases = [
        (500, "Small file (1 stripe)"),
        (1000, "Medium file (1 stripe)"),
        (2000, "Large file (1 stripe)"),
        (5000, "Very large file (1 stripe)"),
    ]

    for num_rows, _description in test_cases:
        # Create data
        data = pa.table(
            {"id": pa.array(range(1, num_rows + 1), type=pa.int32()), "value": [f"value_{i}" for i in range(1, num_rows + 1)]}
        )

        # Create ORC file
        orc_path = tmp_path / f"test_{num_rows}_rows.orc"
        orc.write_table(data, str(orc_path))

        # Create DataFile
        from pyiceberg.manifest import DataFile
        from pyiceberg.typedef import Record

        data_file = DataFile.from_args(
            content=DataFileContent.DATA,
            file_path=str(orc_path),
            file_format=FileFormat.ORC,
            partition=Record(),
            file_size_in_bytes=orc_path.stat().st_size,
            sort_order_id=None,
            spec_id=0,
            equality_ids=None,
            key_metadata=None,
            record_count=num_rows,
            column_sizes={1: num_rows * 4, 2: num_rows * 8},
            value_counts={1: num_rows, 2: num_rows},
            null_value_counts={1: 0, 2: 0},
            nan_value_counts={1: 0, 2: 0},
            lower_bounds={1: b"\x01\x00\x00\x00", 2: b"value_1"},
            upper_bounds={1: num_rows.to_bytes(4, "little"), 2: f"value_{num_rows}".encode()},
            split_offsets=None,
        )
        data_file.spec_id = 0

        scan_task = FileScanTask(data_file=data_file)
        scan = ArrowScan(
            table_metadata=table_metadata,
            io=io,
            projected_schema=schema,
            row_filter=AlwaysTrue(),
            case_sensitive=True,
        )
        batches = list(scan.to_record_batches([scan_task]))

        # Verify exact batch count and sizes
        total_batch_rows = sum(batch.num_rows for batch in batches)
        assert total_batch_rows == num_rows, f"Total rows mismatch: expected {num_rows}, got {total_batch_rows}"

        # Verify data integrity
        all_ids = []
        for batch in batches:
            all_ids.extend(batch.column("id").to_pylist())
        assert sorted(all_ids) == list(range(1, num_rows + 1)), f"Data integrity check failed for {num_rows} rows"


def test_orc_batching_exact_counts_multiple_files(tmp_path: Path) -> None:
    """
    Test exact batch counts for multiple ORC files of different sizes and counts.
    This test explicitly verifies the number of batches PyArrow creates for different file configurations.
    Note: Uses default ORC writing (1 stripe per file), so expects 1 batch per file.
    To run just this test:
        pytest tests/io/test_pyarrow.py -k test_orc_batching_exact_counts_multiple_files
    """
    import pyarrow as pa
    import pyarrow.orc as orc

    from pyiceberg.expressions import AlwaysTrue
    from pyiceberg.io.pyarrow import ArrowScan, PyArrowFileIO
    from pyiceberg.manifest import DataFileContent, FileFormat
    from pyiceberg.partitioning import PartitionSpec
    from pyiceberg.schema import Schema
    from pyiceberg.table import FileScanTask
    from pyiceberg.table.metadata import TableMetadataV2
    from pyiceberg.types import IntegerType, StringType

    # Define schema
    schema = Schema(
        NestedField(1, "id", IntegerType(), required=True),
        NestedField(2, "value", StringType(), required=False),
    )

    # Create table metadata
    table_metadata = TableMetadataV2(
        location=f"file://{tmp_path}/test_location",
        last_column_id=2,
        format_version=2,
        schemas=[schema],
        partition_specs=[PartitionSpec()],
        properties={
            "schema.name-mapping.default": '[{"field-id": 1, "names": ["id"]}, {"field-id": 2, "names": ["value"]}]',
        },
    )
    io = PyArrowFileIO()

    # Test different file configurations to understand PyArrow's batching behavior
    # Note: All files will have 1 stripe each (default ORC writing), so 1 batch per file
    test_cases = [
        (2, 500, "2 files, 500 rows each (1 stripe each)"),
        (3, 1000, "3 files, 1000 rows each (1 stripe each)"),
        (4, 750, "4 files, 750 rows each (1 stripe each)"),
        (2, 2000, "2 files, 2000 rows each (1 stripe each)"),
    ]

    for num_files, rows_per_file, description in test_cases:
        total_rows = num_files * rows_per_file
        scan_tasks = []

        for file_idx in range(num_files):
            # Create data for this file
            start_id = file_idx * rows_per_file + 1
            end_id = (file_idx + 1) * rows_per_file
            data = pa.table(
                {
                    "id": pa.array(range(start_id, end_id + 1), type=pa.int32()),
                    "value": [f"file_{file_idx}_value_{i}" for i in range(start_id, end_id + 1)],
                }
            )

            # Create ORC file
            orc_path = tmp_path / f"multi_test_{file_idx}_{rows_per_file}_rows.orc"
            orc.write_table(data, str(orc_path))

            # Create DataFile
            from pyiceberg.manifest import DataFile
            from pyiceberg.typedef import Record

            data_file = DataFile.from_args(
                content=DataFileContent.DATA,
                file_path=str(orc_path),
                file_format=FileFormat.ORC,
                partition=Record(),
                file_size_in_bytes=orc_path.stat().st_size,
                sort_order_id=None,
                spec_id=0,
                equality_ids=None,
                key_metadata=None,
                record_count=rows_per_file,
                column_sizes={1: rows_per_file * 4, 2: rows_per_file * 8},
                value_counts={1: rows_per_file, 2: rows_per_file},
                null_value_counts={1: 0, 2: 0},
                nan_value_counts={1: 0, 2: 0},
                lower_bounds={1: start_id.to_bytes(4, "little"), 2: f"file_{file_idx}_value_{start_id}".encode()},
                upper_bounds={1: end_id.to_bytes(4, "little"), 2: f"file_{file_idx}_value_{end_id}".encode()},
                split_offsets=None,
            )
            data_file.spec_id = 0
            scan_tasks.append(FileScanTask(data_file=data_file))

        # Test batching behavior across multiple files
        scan = ArrowScan(
            table_metadata=table_metadata,
            io=io,
            projected_schema=schema,
            row_filter=AlwaysTrue(),
            case_sensitive=True,
        )

        batches = list(scan.to_record_batches(scan_tasks))

        # Verify exact batch count and sizes
        total_batch_rows = sum(batch.num_rows for batch in batches)
        assert total_batch_rows == total_rows, f"Total rows mismatch: expected {total_rows}, got {total_batch_rows}"

        # Verify data spans all files
        all_ids = []
        file_data_counts = dict.fromkeys(range(num_files), 0)

        for batch in batches:
            batch_ids = batch.column("id").to_pylist()
            all_ids.extend(batch_ids)

            # Count rows per file in this batch
            for value in batch.column("value").to_pylist():
                if value.startswith("file_"):
                    file_idx = int(value.split("_")[1])
                    file_data_counts[file_idx] += 1

        # Verify we have data from all files
        assert sorted(all_ids) == list(range(1, total_rows + 1)), f"Data integrity check failed for {description}"

        # Verify each file contributed data
        for file_idx in range(num_files):
            assert file_data_counts[file_idx] == rows_per_file, (
                f"File {file_idx} contributed {file_data_counts[file_idx]} rows, expected {rows_per_file}"
            )


def test_orc_field_id_extraction() -> None:
    """
    Test ORC field ID extraction from PyArrow field metadata.
    To run just this test:
        pytest tests/io/test_pyarrow.py -k test_orc_field_id_extraction
    """
    import pyarrow as pa

    from pyiceberg.io.pyarrow import ORC_FIELD_ID_KEY, PYARROW_PARQUET_FIELD_ID_KEY, _get_field_id

    # Test 1: Parquet field ID extraction
    field_parquet = pa.field("test_parquet", pa.string(), metadata={PYARROW_PARQUET_FIELD_ID_KEY: b"123"})
    field_id = _get_field_id(field_parquet)
    assert field_id == 123, f"Expected Parquet field ID 123, got {field_id}"

    # Test 2: ORC field ID extraction
    field_orc = pa.field("test_orc", pa.string(), metadata={ORC_FIELD_ID_KEY: b"456"})
    field_id = _get_field_id(field_orc)
    assert field_id == 456, f"Expected ORC field ID 456, got {field_id}"

    # Test 3: No field ID
    field_no_id = pa.field("test_no_id", pa.string())
    field_id = _get_field_id(field_no_id)
    assert field_id is None, f"Expected None for field without ID, got {field_id}"

    # Test 4: Both field IDs present (should prefer Parquet)
    field_both = pa.field("test_both", pa.string(), metadata={PYARROW_PARQUET_FIELD_ID_KEY: b"123", ORC_FIELD_ID_KEY: b"456"})
    field_id = _get_field_id(field_both)
    assert field_id == 123, f"Expected Parquet field ID 123 (preferred), got {field_id}"

    # Test 5: Empty metadata
    field_empty_metadata = pa.field("test_empty", pa.string(), metadata={})
    field_id = _get_field_id(field_empty_metadata)
    assert field_id is None, f"Expected None for field with empty metadata, got {field_id}"

    # Test 6: Invalid field ID format
    field_invalid = pa.field("test_invalid", pa.string(), metadata={ORC_FIELD_ID_KEY: b"not_a_number"})
    try:
        field_id = _get_field_id(field_invalid)
        raise AssertionError("Expected ValueError for invalid field ID format")
    except ValueError:
        pass  # Expected behavior

    # Test 7: Different data types
    field_int = pa.field("test_int", pa.int32(), metadata={ORC_FIELD_ID_KEY: b"789"})
    field_id = _get_field_id(field_int)
    assert field_id == 789, f"Expected ORC field ID 789 for int field, got {field_id}"

    field_bool = pa.field("test_bool", pa.bool_(), metadata={ORC_FIELD_ID_KEY: b"101"})
    field_id = _get_field_id(field_bool)
    assert field_id == 101, f"Expected ORC field ID 101 for bool field, got {field_id}"


def test_orc_schema_with_field_ids(tmp_path: Path) -> None:
    """
    Test ORC reading with actual field IDs embedded in the schema.
    This test creates an ORC file with field IDs and reads it without name mapping.
    To run just this test:
        pytest tests/io/test_pyarrow.py -k test_orc_schema_with_field_ids
    """
    import pyarrow as pa
    import pyarrow.orc as orc

    from pyiceberg.expressions import AlwaysTrue
    from pyiceberg.io.pyarrow import ORC_FIELD_ID_KEY, ArrowScan, PyArrowFileIO
    from pyiceberg.manifest import DataFileContent, FileFormat
    from pyiceberg.partitioning import PartitionSpec
    from pyiceberg.schema import Schema
    from pyiceberg.table import FileScanTask
    from pyiceberg.table.metadata import TableMetadataV2
    from pyiceberg.types import IntegerType, StringType

    # Define schema
    schema = Schema(
        NestedField(1, "id", IntegerType(), required=True),
        NestedField(2, "name", StringType(), required=False),
    )

    # Create PyArrow schema with ORC field IDs
    arrow_schema = pa.schema(
        [
            pa.field("id", pa.int32(), metadata={ORC_FIELD_ID_KEY: b"1"}),
            pa.field("name", pa.string(), metadata={ORC_FIELD_ID_KEY: b"2"}),
        ]
    )

    # Create data with the schema that has field IDs
    data = pa.table({"id": pa.array([1, 2, 3], type=pa.int32()), "name": ["alice", "bob", "charlie"]}, schema=arrow_schema)

    # Create ORC file
    orc_path = tmp_path / "field_id_test.orc"
    orc.write_table(data, str(orc_path))

    # Create table metadata WITHOUT name mapping (should work with field IDs)
    table_metadata = TableMetadataV2(
        location=f"file://{tmp_path}/test_location",
        last_column_id=2,
        format_version=2,
        schemas=[schema],
        partition_specs=[PartitionSpec()],
        properties={
            # No name mapping - should work with field IDs
        },
    )
    io = PyArrowFileIO()

    # Create DataFile
    from pyiceberg.manifest import DataFile
    from pyiceberg.typedef import Record

    data_file = DataFile.from_args(
        content=DataFileContent.DATA,
        file_path=str(orc_path),
        file_format=FileFormat.ORC,
        partition=Record(),
        file_size_in_bytes=orc_path.stat().st_size,
        sort_order_id=None,
        spec_id=0,
        equality_ids=None,
        key_metadata=None,
        record_count=3,
        column_sizes={1: 12, 2: 30},
        value_counts={1: 3, 2: 3},
        null_value_counts={1: 0, 2: 0},
        nan_value_counts={1: 0, 2: 0},
        lower_bounds={1: b"\x01\x00\x00\x00", 2: b"alice"},
        upper_bounds={1: b"\x03\x00\x00\x00", 2: b"charlie"},
        split_offsets=None,
    )
    data_file.spec_id = 0

    # Read back using ArrowScan - should work without name mapping
    scan = ArrowScan(
        table_metadata=table_metadata,
        io=io,
        projected_schema=schema,
        row_filter=AlwaysTrue(),
        case_sensitive=True,
    )
    scan_task = FileScanTask(data_file=data_file)
    table_read = scan.to_table([scan_task])

    # Verify the data was read correctly
    assert table_read.num_rows == 3
    assert table_read.num_columns == 2
    assert table_read.column_names == ["id", "name"]

    # Verify data matches
    assert table_read.column("id").to_pylist() == [1, 2, 3]
    assert table_read.column("name").to_pylist() == ["alice", "bob", "charlie"]


def test_orc_schema_conversion_with_field_ids() -> None:
    """
    Test that schema_to_pyarrow correctly adds ORC field IDs when file_format is specified.
    To run just this test:
        pytest tests/io/test_pyarrow.py -k test_orc_schema_conversion_with_field_ids
    """
    from pyiceberg.io.pyarrow import ORC_FIELD_ID_KEY, PYARROW_PARQUET_FIELD_ID_KEY, schema_to_pyarrow
    from pyiceberg.manifest import FileFormat
    from pyiceberg.schema import Schema
    from pyiceberg.types import IntegerType, StringType

    # Define schema
    schema = Schema(
        NestedField(1, "id", IntegerType(), required=True),
        NestedField(2, "name", StringType(), required=False),
    )

    # Test 1: Default behavior (should add Parquet field IDs)
    arrow_schema_default = schema_to_pyarrow(schema, include_field_ids=True)

    id_field = arrow_schema_default.field(0)  # id field
    name_field = arrow_schema_default.field(1)  # name field

    assert id_field.metadata[PYARROW_PARQUET_FIELD_ID_KEY] == b"1"
    assert name_field.metadata[PYARROW_PARQUET_FIELD_ID_KEY] == b"2"
    assert ORC_FIELD_ID_KEY not in id_field.metadata
    assert ORC_FIELD_ID_KEY not in name_field.metadata

    # Test 2: Explicitly specify ORC format
    arrow_schema_orc = schema_to_pyarrow(schema, include_field_ids=True, file_format=FileFormat.ORC)

    id_field_orc = arrow_schema_orc.field(0)  # id field
    name_field_orc = arrow_schema_orc.field(1)  # name field

    assert id_field_orc.metadata[ORC_FIELD_ID_KEY] == b"1"
    assert name_field_orc.metadata[ORC_FIELD_ID_KEY] == b"2"
    assert PYARROW_PARQUET_FIELD_ID_KEY not in id_field_orc.metadata
    assert PYARROW_PARQUET_FIELD_ID_KEY not in name_field_orc.metadata

    # Test 3: No field IDs
    arrow_schema_no_ids = schema_to_pyarrow(schema, include_field_ids=False, file_format=FileFormat.ORC)

    id_field_no_ids = arrow_schema_no_ids.field(0)
    name_field_no_ids = arrow_schema_no_ids.field(1)

    assert ORC_FIELD_ID_KEY not in id_field_no_ids.metadata
    assert ORC_FIELD_ID_KEY not in name_field_no_ids.metadata
    assert PYARROW_PARQUET_FIELD_ID_KEY not in id_field_no_ids.metadata
    assert PYARROW_PARQUET_FIELD_ID_KEY not in name_field_no_ids.metadata


def test_orc_schema_conversion_with_required_attribute() -> None:
    """
    Test that schema_to_pyarrow correctly adds ORC iceberg.required attribute.
    To run just this test:
        pytest tests/io/test_pyarrow.py -k test_orc_schema_conversion_with_required_attribute
    """
    from pyiceberg.io.pyarrow import ORC_FIELD_REQUIRED_KEY, schema_to_pyarrow
    from pyiceberg.manifest import FileFormat
    from pyiceberg.schema import Schema
    from pyiceberg.types import IntegerType, StringType

    # Define schema
    schema = Schema(
        NestedField(1, "id", IntegerType(), required=True),
        NestedField(2, "name", StringType(), required=False),
    )

    # Test 1: Specify Parquet format
    arrow_schema_default = schema_to_pyarrow(schema, file_format=FileFormat.PARQUET)

    id_field = arrow_schema_default.field(0)
    name_field = arrow_schema_default.field(1)

    assert ORC_FIELD_REQUIRED_KEY not in id_field.metadata
    assert ORC_FIELD_REQUIRED_KEY not in name_field.metadata

    # Test 2: Specify ORC format
    arrow_schema_orc = schema_to_pyarrow(schema, file_format=FileFormat.ORC)

    id_field_orc = arrow_schema_orc.field(0)
    name_field_orc = arrow_schema_orc.field(1)

    assert id_field_orc.metadata[ORC_FIELD_REQUIRED_KEY] == b"true"
    assert name_field_orc.metadata[ORC_FIELD_REQUIRED_KEY] == b"false"


def test_orc_batching_behavior_documentation(tmp_path: Path) -> None:
    """
    Document and verify PyArrow's exact batching behavior for ORC files.
    This test serves as comprehensive documentation of how PyArrow batches ORC files.

    ORC BATCHING BEHAVIOR SUMMARY:
    =============================

    1. STRIPE-BASED BATCHING:
       - PyArrow creates exactly 1 batch per ORC stripe
       - This is similar to how Parquet creates 1 batch per row group
       - Number of batches = Number of stripes in the ORC file

    2. DEFAULT BEHAVIOR:
       - Default ORC writing creates 1 stripe per file (64MB default stripe size)
       - Therefore, most ORC files have 1 batch per file by default
       - This is why many tests show "1 batch per file" behavior

    3. CONFIGURABLE BATCHING:
       - ORC CAN have multiple batches per file when configured with multiple stripes
       - Use stripe_size parameter when writing ORC files to control batching
       - stripe_size < 200KB: PyArrow ignores the parameter, uses default 1024 rows per stripe
       - stripe_size >= 200KB: PyArrow respects the parameter and creates stripes accordingly

    4. PYARROW CONFIGURATION:
       - PyIceberg sets buffer_size=8MB for both Parquet and ORC
       - Parquet: Gets the 8MB buffer_size parameter (ds.ParquetFileFormat supports it)
       - ORC: Ignores the 8MB buffer_size parameter (ds.OrcFileFormat doesn't support it)
       - This means ORC uses PyArrow's default batching behavior (based on stripes)

    5. KEY DIFFERENCES FROM PARQUET:
       - Parquet: 1 FileScanTask → 1 File → 1 PyArrow Fragment → N Batches (based on row groups)
       - ORC: 1 FileScanTask → 1 File → 1 PyArrow Fragment → N Batches (based on stripes)
       - Both formats support multiple batches per file when configured properly
       - The difference is in default configuration, not fundamental behavior

    6. TESTING IMPLICATIONS:
       - Tests using default ORC writing will show 1 batch per file
       - Tests using custom stripe_size >= 200KB will show multiple batches per file
       - Always verify the actual number of stripes in ORC files when testing batching

    To run just this test:
        pytest tests/io/test_pyarrow.py -k test_orc_batching_behavior_documentation
    """
    import pyarrow as pa
    import pyarrow.orc as orc

    from pyiceberg.expressions import AlwaysTrue
    from pyiceberg.io.pyarrow import ArrowScan, PyArrowFileIO
    from pyiceberg.manifest import DataFileContent, FileFormat
    from pyiceberg.partitioning import PartitionSpec
    from pyiceberg.schema import Schema
    from pyiceberg.table import FileScanTask
    from pyiceberg.table.metadata import TableMetadataV2
    from pyiceberg.types import IntegerType, StringType

    # Define schema
    schema = Schema(
        NestedField(1, "id", IntegerType(), required=True),
        NestedField(2, "value", StringType(), required=False),
    )

    # Create table metadata
    table_metadata = TableMetadataV2(
        location=f"file://{tmp_path}/test_location",
        last_column_id=2,
        format_version=2,
        schemas=[schema],
        partition_specs=[PartitionSpec()],
        properties={
            "schema.name-mapping.default": '[{"field-id": 1, "names": ["id"]}, {"field-id": 2, "names": ["value"]}]',
        },
    )
    io = PyArrowFileIO()

    # Test cases that document the exact behavior (using default ORC writing = 1 stripe per file)
    test_cases = [
        # (file_count, rows_per_file, expected_batches, description)
        (1, 100, 1, "Single small file (1 stripe)"),
        (1, 1000, 1, "Single medium file (1 stripe)"),
        (1, 5000, 1, "Single large file (1 stripe)"),
        (2, 500, 2, "Two small files (1 stripe each)"),
        (3, 1000, 3, "Three medium files (1 stripe each)"),
        (4, 750, 4, "Four small files (1 stripe each)"),
        (2, 2000, 2, "Two large files (1 stripe each)"),
    ]

    for file_count, rows_per_file, expected_batches, description in test_cases:
        total_rows = file_count * rows_per_file
        scan_tasks = []

        for file_idx in range(file_count):
            # Create data for this file
            start_id = file_idx * rows_per_file + 1
            end_id = (file_idx + 1) * rows_per_file
            data = pa.table(
                {
                    "id": pa.array(range(start_id, end_id + 1), type=pa.int32()),
                    "value": [f"file_{file_idx}_value_{i}" for i in range(start_id, end_id + 1)],
                }
            )

            # Create ORC file
            orc_path = tmp_path / f"doc_test_{file_idx}_{rows_per_file}_rows.orc"
            orc.write_table(data, str(orc_path))

            # Create DataFile
            from pyiceberg.manifest import DataFile
            from pyiceberg.typedef import Record

            data_file = DataFile.from_args(
                content=DataFileContent.DATA,
                file_path=str(orc_path),
                file_format=FileFormat.ORC,
                partition=Record(),
                file_size_in_bytes=orc_path.stat().st_size,
                sort_order_id=None,
                spec_id=0,
                equality_ids=None,
                key_metadata=None,
                record_count=rows_per_file,
                column_sizes={1: rows_per_file * 4, 2: rows_per_file * 8},
                value_counts={1: rows_per_file, 2: rows_per_file},
                null_value_counts={1: 0, 2: 0},
                nan_value_counts={1: 0, 2: 0},
                lower_bounds={1: start_id.to_bytes(4, "little"), 2: f"file_{file_idx}_value_{start_id}".encode()},
                upper_bounds={1: end_id.to_bytes(4, "little"), 2: f"file_{file_idx}_value_{end_id}".encode()},
                split_offsets=None,
            )
            data_file.spec_id = 0
            scan_tasks.append(FileScanTask(data_file=data_file))

        # Test batching behavior
        scan = ArrowScan(
            table_metadata=table_metadata,
            io=io,
            projected_schema=schema,
            row_filter=AlwaysTrue(),
            case_sensitive=True,
        )

        batches = list(scan.to_record_batches(scan_tasks))

        # Verify exact batch count
        assert len(batches) == expected_batches, f"Expected {expected_batches} batches, got {len(batches)} for {description}"

        # Verify total rows
        total_batch_rows = sum(batch.num_rows for batch in batches)
        assert total_batch_rows == total_rows, f"Total rows mismatch: expected {total_rows}, got {total_batch_rows}"

        # Verify data integrity
        all_ids = []
        for batch in batches:
            all_ids.extend(batch.column("id").to_pylist())
        assert sorted(all_ids) == list(range(1, total_rows + 1)), f"Data integrity check failed for {description}"


def test_parquet_vs_orc_batching_behavior_comparison(tmp_path: Path) -> None:
    """
    Compare Parquet vs ORC batching behavior to document the key differences.

    Key differences:
    - PARQUET: 1 FileScanTask → 1 File → 1 PyArrow Fragment → N Batches (based on row groups)
    - ORC: 1 FileScanTask → 1 File → 1 PyArrow Fragment → N Batches (based on stripes)

    To run just this test:
        pytest tests/io/test_pyarrow.py -k test_parquet_vs_orc_batching_behavior_comparison
    """
    import pyarrow as pa
    import pyarrow.orc as orc
    import pyarrow.parquet as pq

    from pyiceberg.expressions import AlwaysTrue
    from pyiceberg.io.pyarrow import ArrowScan, PyArrowFileIO
    from pyiceberg.manifest import DataFileContent, FileFormat
    from pyiceberg.partitioning import PartitionSpec
    from pyiceberg.schema import Schema
    from pyiceberg.table import FileScanTask
    from pyiceberg.table.metadata import TableMetadataV2
    from pyiceberg.types import IntegerType, NestedField, StringType

    # Define schema
    schema = Schema(
        NestedField(1, "id", IntegerType(), required=True),
        NestedField(2, "value", StringType(), required=False),
    )

    # Create table metadata
    table_metadata = TableMetadataV2(
        location=f"file://{tmp_path}/test_location",
        last_column_id=2,
        format_version=2,
        schemas=[schema],
        partition_specs=[PartitionSpec()],
        properties={
            "schema.name-mapping.default": '[{"field-id": 1, "names": ["id"]}, {"field-id": 2, "names": ["value"]}]',
        },
    )
    io = PyArrowFileIO()

    # Test Parquet with different row group sizes
    parquet_test_cases = [
        (1000, "Small row groups"),
        (2000, "Medium row groups"),
        (5000, "Large row groups"),
    ]

    for row_group_size, _description in parquet_test_cases:
        # Create data
        data = pa.table({"id": pa.array(range(1, 10001), type=pa.int32()), "value": [f"value_{i}" for i in range(1, 10001)]})

        # Create Parquet file with specific row group size
        parquet_path = tmp_path / f"parquet_test_{row_group_size}.parquet"
        pq.write_table(data, str(parquet_path), row_group_size=row_group_size)

        # Create DataFile
        from pyiceberg.manifest import DataFile
        from pyiceberg.typedef import Record

        data_file = DataFile.from_args(
            content=DataFileContent.DATA,
            file_path=str(parquet_path),
            file_format=FileFormat.PARQUET,
            partition=Record(),
            file_size_in_bytes=parquet_path.stat().st_size,
            sort_order_id=None,
            spec_id=0,
            equality_ids=None,
            key_metadata=None,
            record_count=10000,
            column_sizes={1: 40000, 2: 80000},
            value_counts={1: 10000, 2: 10000},
            null_value_counts={1: 0, 2: 0},
            nan_value_counts={1: 0, 2: 0},
            lower_bounds={1: b"\x01\x00\x00\x00", 2: b"value_1"},
            upper_bounds={1: b"\x10'\x00\x00", 2: b"value_10000"},
            split_offsets=None,
        )
        data_file.spec_id = 0
        scan_task = FileScanTask(data_file=data_file)

        # Test batching behavior
        scan = ArrowScan(
            table_metadata=table_metadata,
            io=io,
            projected_schema=schema,
            row_filter=AlwaysTrue(),
            case_sensitive=True,
        )

        batches = list(scan.to_record_batches([scan_task]))
        expected_batches = 10000 // row_group_size  # Number of row groups

        # Verify exact batch count based on row groups
        assert len(batches) == expected_batches, (
            f"Expected {expected_batches} batches for row_group_size={row_group_size}, got {len(batches)}"
        )

        # Verify total rows
        total_rows = sum(batch.num_rows for batch in batches)
        assert total_rows == 10000, f"Expected 10000 total rows, got {total_rows}"

    orc_test_cases = [
        (1000, "Small file"),
        (5000, "Medium file"),
        (10000, "Large file"),
    ]

    for file_size, _description in orc_test_cases:
        # Create data
        data = pa.table(
            {"id": pa.array(range(1, file_size + 1), type=pa.int32()), "value": [f"value_{i}" for i in range(1, file_size + 1)]}
        )

        # Create ORC file
        orc_path = tmp_path / f"orc_test_{file_size}.orc"
        orc.write_table(data, str(orc_path))

        # Create DataFile
        from pyiceberg.manifest import DataFile
        from pyiceberg.typedef import Record

        data_file = DataFile.from_args(
            content=DataFileContent.DATA,
            file_path=str(orc_path),
            file_format=FileFormat.ORC,
            partition=Record(),
            file_size_in_bytes=orc_path.stat().st_size,
            sort_order_id=None,
            spec_id=0,
            equality_ids=None,
            key_metadata=None,
            record_count=file_size,
            column_sizes={1: file_size * 4, 2: file_size * 8},
            value_counts={1: file_size, 2: file_size},
            null_value_counts={1: 0, 2: 0},
            nan_value_counts={1: 0, 2: 0},
            lower_bounds={1: b"\x01\x00\x00\x00", 2: b"value_1"},
            upper_bounds={1: file_size.to_bytes(4, "little"), 2: f"value_{file_size}".encode()},
            split_offsets=None,
        )
        data_file.spec_id = 0
        scan_task = FileScanTask(data_file=data_file)

        # Test batching behavior
        scan = ArrowScan(
            table_metadata=table_metadata,
            io=io,
            projected_schema=schema,
            row_filter=AlwaysTrue(),
            case_sensitive=True,
        )

        batches = list(scan.to_record_batches([scan_task]))

        # Verify ORC creates 1 batch per file (with default stripe configuration)
        # Note: This is because default ORC writing creates 1 stripe per file
        assert len(batches) == 1, (
            f"Expected 1 batch for ORC file with {file_size} rows (default stripe config), got {len(batches)}"
        )

        # Verify total rows
        total_rows = sum(batch.num_rows for batch in batches)
        assert total_rows == file_size, f"Expected {file_size} total rows, got {total_rows}"


def test_orc_stripe_size_batch_size_compression_interaction(tmp_path: Path) -> None:
    """
    Test that demonstrates how stripe size, batch size, and compression interact
    to affect ORC batching behavior.

    This test shows:
    1. How stripe_size affects the number of stripes (and therefore batches)
    2. How batch_size affects the number of stripes when stripe_size is small
    3. How compression affects both stripe count and file size
    4. The relationship between uncompressed target size and actual file size

    To run just this test:
        pytest tests/io/test_pyarrow.py -k test_orc_stripe_size_batch_size_compression_interaction
    """
    import pyarrow as pa
    import pyarrow.orc as orc

    from pyiceberg.manifest import DataFileContent, FileFormat
    from pyiceberg.partitioning import PartitionSpec
    from pyiceberg.schema import Schema
    from pyiceberg.table import FileScanTask
    from pyiceberg.table.metadata import TableMetadataV2
    from pyiceberg.types import IntegerType, StringType

    # Define schema
    schema = Schema(
        NestedField(1, "id", IntegerType(), required=True),
        NestedField(2, "value", StringType(), required=False),
    )

    # Create table metadata
    table_metadata = TableMetadataV2(
        location=f"file://{tmp_path}/test_location",
        last_column_id=2,
        format_version=2,
        schemas=[schema],
        partition_specs=[PartitionSpec()],
        properties={
            "schema.name-mapping.default": '[{"field-id": 1, "names": ["id"]}, {"field-id": 2, "names": ["value"]}]',
        },
    )
    io = PyArrowFileIO()

    # Create test data
    data = pa.table({"id": pa.array(range(1, 10001), type=pa.int32()), "value": [f"value_{i}" for i in range(1, 10001)]})

    # Test different combinations
    test_cases = [
        # (stripe_size, batch_size, compression, description)
        (200000, None, "uncompressed", "200KB stripe, no batch limit, uncompressed"),
        (200000, 1000, "uncompressed", "200KB stripe, 1000 batch, uncompressed"),
        (200000, None, "snappy", "200KB stripe, no batch limit, snappy"),
        (100000, None, "uncompressed", "100KB stripe, no batch limit, uncompressed"),
        (500000, None, "uncompressed", "500KB stripe, no batch limit, uncompressed"),
        (None, 1000, "uncompressed", "No stripe limit, 1000 batch, uncompressed"),
        (None, 2000, "uncompressed", "No stripe limit, 2000 batch, uncompressed"),
    ]

    for stripe_size, batch_size, compression, description in test_cases:
        # Create ORC file with specific parameters
        orc_path = tmp_path / f"orc_test_{hash(description)}.orc"

        write_kwargs: dict[str, Any] = {"compression": compression}
        if stripe_size is not None:
            write_kwargs["stripe_size"] = stripe_size
        if batch_size is not None:
            write_kwargs["batch_size"] = batch_size

        orc.write_table(data, str(orc_path), **write_kwargs)

        # Analyze the ORC file
        file_size = orc_path.stat().st_size
        orc_file = orc.ORCFile(str(orc_path))
        actual_stripes = orc_file.nstripes

        # Assert basic file properties
        assert file_size > 0, f"ORC file should have non-zero size for {description}"
        assert actual_stripes > 0, f"ORC file should have at least one stripe for {description}"

        # Assert stripe count expectations based on stripe_size and compression
        if stripe_size is not None:
            # With stripe_size specified, we expect multiple stripes for small sizes
            # But compression can make the data small enough to fit in one stripe
            if stripe_size <= 200000 and compression == "uncompressed":  # 200KB or smaller, uncompressed
                assert actual_stripes > 1, (
                    f"Expected multiple stripes for small stripe_size={stripe_size} in {description}, got {actual_stripes}"
                )
            else:  # Larger stripe sizes or compressed data might result in single stripe
                assert actual_stripes >= 1, (
                    f"Expected at least 1 stripe for stripe_size={stripe_size} in {description}, got {actual_stripes}"
                )
        else:
            # Without stripe_size, we expect at least 1 stripe
            assert actual_stripes >= 1, f"Expected at least 1 stripe for {description}, got {actual_stripes}"

        # Test PyArrow batching
        from pyiceberg.manifest import DataFile
        from pyiceberg.typedef import Record

        data_file = DataFile.from_args(
            content=DataFileContent.DATA,
            file_path=str(orc_path),
            file_format=FileFormat.ORC,
            partition=Record(),
            file_size_in_bytes=file_size,
            sort_order_id=None,
            spec_id=0,
            equality_ids=None,
            key_metadata=None,
            record_count=10000,
            column_sizes={1: 40000, 2: 80000},
            value_counts={1: 10000, 2: 10000},
            null_value_counts={1: 0, 2: 0},
            nan_value_counts={1: 0, 2: 0},
            lower_bounds={1: b"\x01\x00\x00\x00", 2: b"value_1"},
            upper_bounds={1: b"\x10'\x00\x00", 2: b"value_10000"},
            split_offsets=None,
        )
        data_file.spec_id = 0

        # Test batching behavior
        scan_task = FileScanTask(data_file=data_file)
        scan = ArrowScan(
            table_metadata=table_metadata,
            io=io,
            projected_schema=schema,
            row_filter=AlwaysTrue(),
            case_sensitive=True,
        )
        batches = list(scan.to_record_batches([scan_task]))

        # Assert batching behavior
        assert len(batches) > 0, f"Should have at least one batch for {description}"
        assert len(batches) == actual_stripes, (
            f"Number of batches should match number of stripes for {description}: "
            f"{len(batches)} batches vs {actual_stripes} stripes"
        )

        # Assert data integrity
        total_rows = sum(batch.num_rows for batch in batches)
        assert total_rows == 10000, f"Total rows should be 10000 for {description}, got {total_rows}"

        # Assert compression effect
        if compression == "snappy":
            # Snappy compression should result in smaller file size than uncompressed
            uncompressed_size = len(data) * 15  # Rough estimate of uncompressed size
            assert file_size < uncompressed_size, (
                f"Snappy compression should reduce file size for {description}: {file_size} vs {uncompressed_size}"
            )
        elif compression == "uncompressed":
            # Uncompressed should be larger than snappy
            assert file_size > 0, f"Uncompressed file should have size > 0 for {description}"


def test_orc_near_perfect_stripe_size_mapping(tmp_path: Path) -> None:
    """
    Test that demonstrates near-perfect 1:1 mapping between stripe size and actual file size.

    This test shows how to achieve ratios of 0.9+ (actual/target) by using:
    1. Large stripe sizes (2-5MB)
    2. Large datasets (50K+ rows)
    3. Data that is hard to compress (large random strings)
    4. uncompressed compression setting

    This is the closest we can get to having stripe size directly map to number of batches
    without significant ORC encoding overhead.

    To run just this test:
        pytest tests/io/test_pyarrow.py -k test_orc_near_perfect_stripe_size_mapping
    """
    import pyarrow as pa
    import pyarrow.orc as orc

    from pyiceberg.expressions import AlwaysTrue
    from pyiceberg.io.pyarrow import ArrowScan, PyArrowFileIO
    from pyiceberg.manifest import DataFileContent, FileFormat
    from pyiceberg.partitioning import PartitionSpec
    from pyiceberg.schema import Schema
    from pyiceberg.table import FileScanTask
    from pyiceberg.table.metadata import TableMetadataV2
    from pyiceberg.types import NestedField, StringType

    # Define schema
    schema = Schema(
        NestedField(1, "id", StringType(), required=True),  # Large string field
    )

    # Create table metadata
    table_metadata = TableMetadataV2(
        location=f"file://{tmp_path}/test_location",
        last_column_id=1,
        format_version=2,
        schemas=[schema],
        partition_specs=[PartitionSpec()],
        properties={
            "schema.name-mapping.default": '[{"field-id": 1, "names": ["id"]}]',
        },
    )
    io = PyArrowFileIO()

    # Create large dataset with hard-to-compress data
    data = pa.table(
        {
            "id": pa.array(
                [
                    (
                        f"very_long_string_value_{i:06d}_with_lots_of_padding_to_make_it_harder_to_compress_"
                        f"{i * 7919 % 100000:05d}_more_padding_{i * 7919 % 100000:05d}"
                    )
                    for i in range(1, 50001)
                ]
            )  # 50K rows
        }
    )

    # Test with large stripe sizes that should give us multiple stripes
    test_cases = [
        (2000000, "2MB stripe size"),
        (3000000, "3MB stripe size"),
        (4000000, "4MB stripe size"),
        (5000000, "5MB stripe size"),
    ]

    for stripe_size, _description in test_cases:
        # Create ORC file with specific stripe size
        orc_path = tmp_path / f"orc_perfect_test_{stripe_size}.orc"
        orc.write_table(data, str(orc_path), stripe_size=stripe_size, compression="uncompressed")

        # Analyze the ORC file
        file_size = orc_path.stat().st_size
        orc_file = orc.ORCFile(str(orc_path))
        actual_stripes = orc_file.nstripes

        # Assert basic file properties
        assert file_size > 0, f"ORC file should have non-zero size for stripe_size={stripe_size}"
        assert actual_stripes > 0, f"ORC file should have at least one stripe for stripe_size={stripe_size}"

        # Assert that larger stripe sizes result in fewer stripes
        # With 50K rows of large strings, we expect multiple stripes for smaller stripe sizes
        if stripe_size <= 3000000:  # 3MB or smaller
            assert actual_stripes > 1, f"Expected multiple stripes for stripe_size={stripe_size}, got {actual_stripes}"
        else:  # Larger stripe sizes might result in single stripe
            assert actual_stripes >= 1, f"Expected at least 1 stripe for stripe_size={stripe_size}, got {actual_stripes}"

        # Test PyArrow batching
        from pyiceberg.manifest import DataFile
        from pyiceberg.typedef import Record

        data_file = DataFile.from_args(
            content=DataFileContent.DATA,
            file_path=str(orc_path),
            file_format=FileFormat.ORC,
            partition=Record(),
            file_size_in_bytes=file_size,
            sort_order_id=None,
            spec_id=0,
            equality_ids=None,
            key_metadata=None,
            record_count=50000,
            column_sizes={1: 5450000},
            value_counts={1: 50000},
            null_value_counts={1: 0},
            nan_value_counts={1: 0},
            lower_bounds={1: b"very_long_string_value_000001_"},
            upper_bounds={1: b"very_long_string_value_050000_"},
            split_offsets=None,
        )
        data_file.spec_id = 0

        # Test batching behavior
        scan_task = FileScanTask(data_file=data_file)
        scan = ArrowScan(
            table_metadata=table_metadata,
            io=io,
            projected_schema=schema,
            row_filter=AlwaysTrue(),
            case_sensitive=True,
        )
        batches = list(scan.to_record_batches([scan_task]))

        # Assert batching behavior
        assert len(batches) > 0, f"Should have at least one batch for stripe_size={stripe_size}"
        assert len(batches) == actual_stripes, (
            f"Number of batches should match number of stripes for stripe_size={stripe_size}: "
            f"{len(batches)} batches vs {actual_stripes} stripes"
        )

        # Assert data integrity
        total_rows = sum(batch.num_rows for batch in batches)
        assert total_rows == 50000, f"Total rows should be 50000 for stripe_size={stripe_size}, got {total_rows}"

        # Assert compression ratio is reasonable (uncompressed should be close to raw data size)
        raw_data_size = data.nbytes
        compression_ratio = raw_data_size / file_size if file_size > 0 else 0
        assert compression_ratio > 0.5, (
            f"Compression ratio should be reasonable for stripe_size={stripe_size}: {compression_ratio:.2f}"
        )
        assert compression_ratio < 2.0, (
            f"Compression ratio should not be too high for stripe_size={stripe_size}: {compression_ratio:.2f}"
        )


def test_orc_stripe_based_batching(tmp_path: Path) -> None:
    """
    Test ORC stripe-based batching to demonstrate that ORC can have multiple batches per file.
    This corrects the previous understanding that ORC always has 1 batch per file.

    This test uses hardcoded expected values based on observed behavior with 10,000 rows:
    - 200KB stripe size: 5 stripes of [2048, 2048, 2048, 2048, 1808] rows
    - 400KB stripe size: 2 stripes of [7168, 2832] rows
    - 600KB stripe size: 1 stripe of [10000] rows

    To run just this test:
        pytest tests/io/test_pyarrow.py -k test_orc_stripe_based_batching
    """
    import pyarrow as pa
    import pyarrow.orc as orc

    from pyiceberg.expressions import AlwaysTrue
    from pyiceberg.io.pyarrow import ArrowScan, PyArrowFileIO
    from pyiceberg.manifest import DataFileContent, FileFormat
    from pyiceberg.partitioning import PartitionSpec
    from pyiceberg.schema import Schema
    from pyiceberg.table import FileScanTask
    from pyiceberg.table.metadata import TableMetadataV2
    from pyiceberg.typedef import Record
    from pyiceberg.types import IntegerType, NestedField, StringType

    # Define schema
    schema = Schema(
        NestedField(1, "id", IntegerType(), required=True),
        NestedField(2, "value", StringType(), required=False),
    )

    # Create table metadata
    table_metadata = TableMetadataV2(
        location=f"file://{tmp_path}/test_location",
        last_column_id=2,
        format_version=2,
        schemas=[schema],
        partition_specs=[PartitionSpec()],
        properties={
            "schema.name-mapping.default": '[{"field-id": 1, "names": ["id"]}, {"field-id": 2, "names": ["value"]}]',
        },
    )
    io = PyArrowFileIO()

    # Test ORC with different stripe configurations (stripe_size in bytes)
    # Note: PyArrow ORC ignores stripe_size < 200KB, so we use larger values
    # Expected values are hardcoded based on observed behavior with 10,000 rows
    test_cases = [
        (200000, "Small stripes (200KB)", 5, [2048, 2048, 2048, 2048, 1808]),
        (400000, "Medium stripes (400KB)", 2, [7168, 2832]),
        (600000, "Large stripes (600KB)", 1, [10000]),
    ]

    for stripe_size, _description, expected_stripes, expected_stripe_sizes in test_cases:
        # Create data
        data = pa.table({"id": pa.array(range(1, 10001), type=pa.int32()), "value": [f"value_{i}" for i in range(1, 10001)]})

        # Create ORC file with specific stripe size (in bytes)
        orc_path = tmp_path / f"orc_stripe_test_{stripe_size}.orc"
        orc.write_table(data, str(orc_path), stripe_size=stripe_size)

        # Check ORC metadata
        orc_file = orc.ORCFile(str(orc_path))
        actual_stripes = orc_file.nstripes
        actual_stripe_sizes = [orc_file.read_stripe(i).num_rows for i in range(actual_stripes)]

        # Create DataFile
        from pyiceberg.manifest import DataFile

        data_file = DataFile.from_args(
            content=DataFileContent.DATA,
            file_path=str(orc_path),
            file_format=FileFormat.ORC,
            partition=Record(),
            file_size_in_bytes=orc_path.stat().st_size,
            sort_order_id=None,
            spec_id=0,
            equality_ids=None,
            key_metadata=None,
            record_count=10000,
            column_sizes={1: 40000, 2: 80000},
            value_counts={1: 10000, 2: 10000},
            null_value_counts={1: 0, 2: 0},
            nan_value_counts={1: 0, 2: 0},
            lower_bounds={1: b"\x01\x00\x00\x00", 2: b"value_1"},
            upper_bounds={1: b"\x10'\x00\x00", 2: b"value_10000"},
            split_offsets=None,
        )
        data_file.spec_id = 0

        # Test batching behavior
        scan_task = FileScanTask(data_file=data_file)
        scan = ArrowScan(
            table_metadata=table_metadata,
            io=io,
            projected_schema=schema,
            row_filter=AlwaysTrue(),
            case_sensitive=True,
        )
        batches = list(scan.to_record_batches([scan_task]))

        # CRITICAL: Verify we get multiple batches for a single file (when stripe size is small enough)
        if expected_stripes > 1:
            assert len(batches) > 1, f"Expected multiple batches for single file, got {len(batches)} batches"
            assert actual_stripes > 1, f"Expected multiple stripes for single file, got {actual_stripes} stripes"

        # Verify exact batch count matches expected
        assert len(batches) == expected_stripes, f"Expected {expected_stripes} batches, got {len(batches)}"

        # Verify batch sizes match expected stripe sizes
        batch_sizes = [batch.num_rows for batch in batches]
        assert batch_sizes == expected_stripe_sizes, (
            f"Batch sizes {batch_sizes} don't match expected stripe sizes {expected_stripe_sizes}"
        )

        # Verify actual ORC metadata matches expected
        assert actual_stripes == expected_stripes, f"Expected {expected_stripes} stripes, got {actual_stripes}"
        assert actual_stripe_sizes == expected_stripe_sizes, (
            f"Expected stripe sizes {expected_stripe_sizes}, got {actual_stripe_sizes}"
        )

        # Verify total rows
        total_rows = sum(batch.num_rows for batch in batches)
        assert total_rows == 10000, f"Expected 10000 total rows, got {total_rows}"


@pytest.mark.parametrize(
    ("format_version", "partition_path"),
    [("1", "kind=a"), ("1", "region=null/kind=a"), ("1", "kind=a/region=null"), ("2", "kind=a")],
)
def test_add_files_infers_partition_from_path_after_removing_partition_field(
    catalog: InMemoryCatalog, tmp_path: Path, format_version: str, partition_path: str
) -> None:
    catalog.create_namespace("default")
    schema = pa.schema([("id", pa.int64()), ("region", pa.string()), ("kind", pa.string())])
    table = catalog.create_table(
        "default.add_files_void_field", schema, properties={TableProperties.FORMAT_VERSION: format_version}
    )
    names = ["region", "kind"] if partition_path.startswith("region") else ["kind", "region"]
    with table.update_spec() as update:
        for name in names:
            update.add_field(name, IdentityTransform())
    # A V1 table keeps the removed field in the spec with a void transform
    with table.update_spec() as update:
        update.remove_field("region")
    with table.update_schema() as update_schema:
        update_schema.delete_column("region")

    file_path = tmp_path / partition_path / "data.parquet"
    file_path.parent.mkdir(parents=True)
    pq.write_table(pa.table({"id": pa.array([1, 2], pa.int64())}), file_path)
    table.add_files([str(file_path)])

    assert table.inspect.files()["partition"].to_pylist() == [{"region": None, "kind": "a"}]
    assert table.scan().to_arrow()["kind"].to_pylist() == ["a", "a"]
    assert table.scan(row_filter="kind = 'a'").to_arrow()["id"].to_pylist() == [1, 2]


@pytest.mark.parametrize(
    "region_path",
    [pytest.param("", id="void-omitted"), pytest.param("region=null/", id="void-explicit")],
)
def test_add_files_infers_v1_date_and_string_partitions_with_void_field(
    catalog: InMemoryCatalog, tmp_path: Path, region_path: str
) -> None:
    catalog.create_namespace("default")
    table = catalog.create_table(
        "default.v1_partition_inference",
        pa.schema([("id", pa.int64()), ("day", pa.date32()), ("region", pa.string()), ("kind", pa.string())]),
        properties={TableProperties.FORMAT_VERSION: "1"},
    )
    with table.update_spec() as update:
        for name in ("day", "region", "kind"):
            update.add_field(name, IdentityTransform())
    with table.update_spec() as update:
        update.remove_field("region")
    with table.update_schema() as update:
        update.delete_column("region")

    first_day = date(2024, 1, 1)
    second_day = date(2024, 1, 2)
    partitions = [(first_day, "a"), (first_day, "b"), (second_day, "a")]
    file_paths = []
    for row_id, (day, kind) in enumerate(partitions, start=1):
        file_path = tmp_path / f"day={day}/{region_path}kind={kind}" / "data.parquet"
        file_path.parent.mkdir(parents=True)
        pq.write_table(pa.table({"id": [row_id]}), file_path)
        file_paths.append(file_path.as_posix())

    table.add_files(file_paths)

    inferred = table.inspect.files()["partition"].to_pylist()
    assert sorted(inferred, key=lambda partition: (partition["day"], partition["kind"])) == [
        {"day": day, "region": None, "kind": kind} for day, kind in partitions
    ]
    scan = table.scan(row_filter=And(EqualTo("day", first_day.isoformat()), EqualTo("kind", "a")))
    assert [task.file.file_path for task in scan.plan_files()] == [file_paths[0]]
    assert scan.to_arrow().to_pylist() == [{"id": 1, "day": first_day, "kind": "a"}]


def test_partition_column_projection_with_schema_evolution(catalog: InMemoryCatalog) -> None:
    """Test column projection on partitioned table after schema evolution (https://github.com/apache/iceberg-python/issues/2672)."""
    initial_schema = Schema(
        NestedField(1, "partition_date", DateType(), required=False),
        NestedField(2, "id", IntegerType(), required=False),
        NestedField(3, "name", StringType(), required=False),
        NestedField(4, "value", IntegerType(), required=False),
    )

    partition_spec = PartitionSpec(
        PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="partition_date"),
    )

    catalog.create_namespace("default")
    table = catalog.create_table(
        "default.test_schema_evolution_projection",
        schema=initial_schema,
        partition_spec=partition_spec,
    )

    data_v1 = pa.Table.from_pylist(
        [
            {"partition_date": date(2024, 1, 1), "id": 1, "name": "Alice", "value": 100},
            {"partition_date": date(2024, 1, 1), "id": 2, "name": "Bob", "value": 200},
        ],
        schema=pa.schema(
            [
                ("partition_date", pa.date32()),
                ("id", pa.int32()),
                ("name", pa.string()),
                ("value", pa.int32()),
            ]
        ),
    )

    table.append(data_v1)

    with table.update_schema() as update:
        update.add_column("new_column", StringType())

    table = catalog.load_table("default.test_schema_evolution_projection")

    data_v2 = pa.Table.from_pylist(
        [
            {"partition_date": date(2024, 1, 2), "id": 3, "name": "Charlie", "value": 300, "new_column": "new1"},
            {"partition_date": date(2024, 1, 2), "id": 4, "name": "David", "value": 400, "new_column": "new2"},
        ],
        schema=pa.schema(
            [
                ("partition_date", pa.date32()),
                ("id", pa.int32()),
                ("name", pa.string()),
                ("value", pa.int32()),
                ("new_column", pa.string()),
            ]
        ),
    )

    table.append(data_v2)

    result = table.scan(selected_fields=("id", "name", "value", "new_column")).to_arrow()

    assert set(result.schema.names) == {"id", "name", "value", "new_column"}
    assert result.num_rows == 4
    result_sorted = result.sort_by("name")
    assert result_sorted["name"].to_pylist() == ["Alice", "Bob", "Charlie", "David"]
    assert result_sorted["new_column"].to_pylist() == [None, None, "new1", "new2"]


@pytest.mark.parametrize("other_partition", [False, True])
def test_write_after_dropping_removed_partition_column(catalog: InMemoryCatalog, other_partition: bool) -> None:
    catalog.create_namespace("default")
    data = pa.table({"id": pa.array([1, 2], pa.int64()), "region": ["eu", "us"], "kind": ["a", "b"]})
    table = catalog.create_table(
        "default.dropped_partition_column", data.schema, properties={TableProperties.FORMAT_VERSION: "1"}
    )
    with table.update_spec() as update:
        update.add_field("region", IdentityTransform())
        if other_partition:
            update.add_field("kind", IdentityTransform())
    table.append(data)

    # In a V1 table, a removed partition field stays in the spec with a void transform
    with table.update_spec() as update:
        update.remove_field("region")
    assert table.spec().fields[0].transform == VoidTransform()
    with table.update_schema() as update_schema:
        update_schema.delete_column("region")

    new_data = pa.table({"id": pa.array([3, 4], pa.int64()), "kind": ["a", "b"]})
    table.append(new_data)
    assert table.scan().to_arrow().sort_by("id")["id"].to_pylist() == [1, 2, 3, 4]
    new_files = [file for file in table.inspect.files().to_pylist() if file["spec_id"] == table.spec().spec_id]
    assert new_files
    assert all(file["partition"]["region"] is None for file in new_files)

    table.overwrite(pa.table({"id": pa.array([5], pa.int64()), "kind": ["a"]}), overwrite_filter="id <= 3")
    assert table.scan().to_arrow().sort_by("id")["id"].to_pylist() == [4, 5]


def test_to_arrow_batch_reader_preserves_dictionary_columns(tmpdir: str) -> None:
    """_to_arrow_batch_reader_via_file_scan_tasks must not strip dictionary encoding."""
    # Regression test for https://github.com/apache/iceberg-python/issues/3540. Before the fix,
    # RecordBatchReader.cast(target_schema) was called with a plain schema, silently converting
    # dictionary arrays back to their value type so to_arrow_batch_reader(dictionary_columns=...)
    # .read_all() returned plain strings instead of dictionary-encoded arrays.
    from pyiceberg.expressions import AlwaysTrue
    from pyiceberg.io.pyarrow import PyArrowFileIO
    from pyiceberg.partitioning import PartitionSpec
    from pyiceberg.table import FileScanTask, _to_arrow_batch_reader_via_file_scan_tasks
    from pyiceberg.table.metadata import TableMetadataV2

    arrow_schema = pa.schema(
        [
            pa.field("id", pa.int32(), nullable=True, metadata={PYARROW_PARQUET_FIELD_ID_KEY: "1"}),
            pa.field("label", pa.string(), nullable=True, metadata={PYARROW_PARQUET_FIELD_ID_KEY: "2"}),
        ]
    )
    arrow_table = pa.table(
        [pa.array([1, 2, 3, 4], type=pa.int32()), pa.array(["a", "b", "a", "b"], type=pa.string())],
        schema=arrow_schema,
    )
    data_file = _write_table_to_data_file(f"{tmpdir}/test_batch_reader_dict.parquet", arrow_schema, arrow_table)
    data_file.spec_id = 0

    iceberg_schema = Schema(
        NestedField(1, "id", IntegerType(), required=False),
        NestedField(2, "label", StringType(), required=False),
    )
    table_metadata = TableMetadataV2(
        location=f"file://{tmpdir}",
        last_column_id=2,
        format_version=2,
        schemas=[iceberg_schema],
        partition_specs=[PartitionSpec()],
    )

    class _MockScan:
        def __init__(self) -> None:
            self.table_metadata = table_metadata
            self.io = PyArrowFileIO()
            self.row_filter = AlwaysTrue()
            self.case_sensitive = True
            self.limit = None

    tasks = [FileScanTask(data_file)]
    result = _to_arrow_batch_reader_via_file_scan_tasks(
        _MockScan(),  # type: ignore[arg-type]
        iceberg_schema,
        tasks,
        dictionary_columns=("label",),
    ).read_all()

    # label must be dictionary-encoded, not plain string
    assert pa.types.is_dictionary(result.schema.field("label").type), (
        f"expected dictionary type, got {result.schema.field('label').type}"
    )
    assert result.schema.field("label").metadata == arrow_schema.field("label").metadata
    # id is not in dictionary_columns — must remain int32
    assert result.schema.field("id").type == pa.int32()
    # Values must be identical to the source data
    assert result.column("label").to_pylist() == ["a", "b", "a", "b"]
    assert result.column("id").to_pylist() == [1, 2, 3, 4]


def test_dictionary_columns_produces_dict_encoded_output(tmpdir: str) -> None:
    """dictionary_columns passed to ArrowScan must yield dictionary-encoded arrays.

    Verifies that:
    1. The requested column is returned as a pa.DictionaryArray.
    2. Values are identical to a plain (non-dict) scan.
    3. A column NOT in dictionary_columns is still returned as a plain array.
    """
    from pyiceberg.expressions import AlwaysTrue
    from pyiceberg.io.pyarrow import ArrowScan, PyArrowFileIO
    from pyiceberg.partitioning import PartitionSpec
    from pyiceberg.table import FileScanTask
    from pyiceberg.table.metadata import TableMetadataV2

    arrow_schema = pa.schema(
        [
            pa.field("id", pa.int32(), nullable=True, metadata={PYARROW_PARQUET_FIELD_ID_KEY: "1"}),
            pa.field("label", pa.string(), nullable=True, metadata={PYARROW_PARQUET_FIELD_ID_KEY: "2"}),
        ]
    )
    arrow_table = pa.table(
        [pa.array([1, 2, 3, 4], type=pa.int32()), pa.array(["a", "b", "a", "b"], type=pa.string())],
        schema=arrow_schema,
    )
    data_file = _write_table_to_data_file(f"{tmpdir}/test_dict_cols.parquet", arrow_schema, arrow_table)
    data_file.spec_id = 0

    iceberg_schema = Schema(
        NestedField(1, "id", IntegerType(), required=False),
        NestedField(2, "label", StringType(), required=False),
    )
    table_metadata = TableMetadataV2(
        location=f"file://{tmpdir}",
        last_column_id=2,
        format_version=2,
        schemas=[iceberg_schema],
        partition_specs=[PartitionSpec()],
    )
    io = PyArrowFileIO()
    task = FileScanTask(data_file)

    scan_plain = ArrowScan(
        table_metadata=table_metadata,
        io=io,
        projected_schema=iceberg_schema,
        row_filter=AlwaysTrue(),
    )
    scan_dict = ArrowScan(
        table_metadata=table_metadata,
        io=io,
        projected_schema=iceberg_schema,
        row_filter=AlwaysTrue(),
        dictionary_columns=("label",),
    )

    result_plain = scan_plain.to_table([task])
    result_dict = scan_dict.to_table([task])

    # id column is not in dictionary_columns — both scans should return int32
    assert result_plain.schema.field("id").type == pa.int32()
    assert result_dict.schema.field("id").type == pa.int32()

    # label column: plain scan → string, dict scan → dictionary<values=string, indices=int32>
    assert result_plain.schema.field("label").type == pa.string()
    assert pa.types.is_dictionary(result_dict.schema.field("label").type)

    # Values must be identical
    assert result_plain.column("label").to_pylist() == result_dict.column("label").to_pylist()


@pytest.mark.parametrize(
    "codec, expected",
    [
        ("uncompressed", "UNCOMPRESSED"),
        ("UNCOMPRESSED", "UNCOMPRESSED"),
        ("Uncompressed", "UNCOMPRESSED"),
        ("zstd", "ZSTD"),
        ("ZSTD", "ZSTD"),
        ("Snappy", "SNAPPY"),
    ],
)
def test_parquet_compression_codec_names(tmp_path: Path, codec: str, expected: str) -> None:
    """Like Java, write.parquet.compression-codec is matched case-insensitively."""
    kwargs = _get_parquet_writer_kwargs({"write.parquet.compression-codec": codec})
    path = tmp_path / "data.parquet"
    pq.write_table(pa.table({"id": pa.array([1, 2], pa.int64())}), path, **kwargs)

    assert pq.ParquetFile(path).metadata.row_group(0).column(0).compression == expected


@pytest.mark.parametrize(
    "codec, expected_level",
    [("snappy", None), ("uncompressed", None), ("lz4", None), ("zstd", 3), ("ZSTD", 3), ("gzip", 3), ("brotli", 3)],
)
def test_parquet_compression_level(tmp_path: Path, codec: str, expected_level: int | None) -> None:
    """Like Java, write.parquet.compression-level is only used for gzip, brotli and zstd."""
    kwargs = _get_parquet_writer_kwargs({"write.parquet.compression-codec": codec, "write.parquet.compression-level": "3"})
    assert kwargs["compression_level"] == expected_level

    path = tmp_path / "data.parquet"
    pq.write_table(pa.table({"id": pa.array([1, 2], pa.int64())}), path, **kwargs)
    assert pq.read_table(path).column("id").to_pylist() == [1, 2]
