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

import asyncio
import os
import pickle
import tempfile
import threading
import uuid
import warnings
from datetime import datetime
from pathlib import Path
from typing import Any
from unittest import mock

import pytest
from botocore import UNSIGNED
from botocore.auth import S3SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.config import Config
from botocore.credentials import Credentials
from fsspec.implementations.local import LocalFileSystem
from fsspec.spec import AbstractFileSystem
from google.oauth2.credentials import Credentials as GoogleCredentials
from requests_mock import ANY, Mocker

from pyiceberg.catalog.rest import RemoteSigningConfig, _user_agent
from pyiceberg.catalog.rest.auth import AUTH_MANAGER
from pyiceberg.exceptions import SignError
from pyiceberg.io import fsspec
from pyiceberg.io.fsspec import FsspecFileIO, S3V4RestSigner
from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.typedef import Properties
from tests.conftest import UNIFIED_AWS_SESSION_PROPERTIES


def test_fsspec_infer_local_fs_from_path(fsspec_fileio: FsspecFileIO) -> None:
    """Test path with `file` scheme and no scheme both use LocalFileSystem"""
    assert isinstance(fsspec_fileio.new_output("file://tmp/warehouse")._fs, LocalFileSystem)
    assert isinstance(fsspec_fileio.new_output("/tmp/warehouse")._fs, LocalFileSystem)


def test_fsspec_local_fs_can_create_path_without_parent_dir(fsspec_fileio: FsspecFileIO) -> None:
    """Test LocalFileSystem can create path without first creating the parent directories"""
    with tempfile.TemporaryDirectory() as tmpdirname:
        file_path = f"{tmpdirname}/foo/bar/baz.txt"
        output_file = fsspec_fileio.new_output(file_path)
        parent_path = os.path.dirname(file_path)
        assert output_file._fs.exists(parent_path) is False
        try:
            with output_file.create() as f:
                f.write(b"foo")
        except Exception:
            pytest.fail("Failed to write to file without parent directory")


@pytest.mark.parametrize("as_uri", [False, True], ids=["path", "file-uri"])
def test_fsspec_local_fs_exists_with_file_scheme(fsspec_fileio: FsspecFileIO, tmp_path: Path, as_uri: bool) -> None:
    """Test that exists() and create(overwrite=False) work for local paths with and without the file scheme"""
    file_path = tmp_path / "foo.txt"
    location = file_path.as_uri() if as_uri else str(file_path)

    assert not fsspec_fileio.new_input(location).exists()
    assert not fsspec_fileio.new_output(location).exists()

    with fsspec_fileio.new_output(location).create() as f:
        f.write(b"foo")

    assert fsspec_fileio.new_input(location).exists()
    assert fsspec_fileio.new_output(location).exists()
    with pytest.raises(FileExistsError):
        fsspec_fileio.new_output(location).create(overwrite=False)
    assert file_path.read_bytes() == b"foo"


def test_fsspec_get_fs_instance_per_thread_caching(fsspec_fileio: FsspecFileIO) -> None:
    """Test that filesystem instances are cached per-thread by `FsspecFileIO.get_fs`"""
    fs_instances: list[AbstractFileSystem] = []
    start_work_events: list[threading.Event] = [threading.Event() for _ in range(2)]

    def get_fs(start_work_event: threading.Event) -> None:
        # Wait to be told to actually start getting the filesystem instances
        start_work_event.wait()

        # Call twice to ensure caching within the same thread
        fs_instances.extend(fsspec_fileio.get_fs("file") for _ in range(2))

    threads = [threading.Thread(target=get_fs, args=[start_work_event]) for start_work_event in start_work_events]

    # Start both threads (which will immediately block on their `Event`s) as we want to ensure distinct
    # `threading.get_ident()` values that are used in the `fsspec.spec.AbstractFileSystem`s cache keys..
    for thread in threads:
        thread.start()

    # Get the filesystem instances in the first thread and wait for completion
    start_work_events[0].set()
    threads[0].join()

    # Get the filesystem instances in the second thread and wait for completion
    start_work_events[1].set()
    threads[1].join()

    # Same thread, same instance
    assert fs_instances[0] is fs_instances[1]
    assert fs_instances[2] is fs_instances[3]

    # Different threads, different instances
    assert fs_instances[0] is not fs_instances[2]


@pytest.mark.s3
def test_fsspec_new_input_file(fsspec_fileio: FsspecFileIO) -> None:
    """Test creating a new input file from a fsspec file-io"""
    filename = str(uuid.uuid4())

    input_file = fsspec_fileio.new_input(f"s3://warehouse/{filename}")

    assert isinstance(input_file, fsspec.FsspecInputFile)
    assert input_file.location == f"s3://warehouse/{filename}"


@pytest.mark.s3
def test_fsspec_new_s3_output_file(fsspec_fileio: FsspecFileIO) -> None:
    """Test creating a new output file from an fsspec file-io"""
    filename = str(uuid.uuid4())

    output_file = fsspec_fileio.new_output(f"s3://warehouse/{filename}")

    assert isinstance(output_file, fsspec.FsspecOutputFile)
    assert output_file.location == f"s3://warehouse/{filename}"


@pytest.mark.s3
def test_fsspec_write_and_read_file(fsspec_fileio: FsspecFileIO) -> None:
    """Test writing and reading a file using FsspecInputFile and FsspecOutputFile"""
    filename = str(uuid.uuid4())
    output_file = fsspec_fileio.new_output(location=f"s3://warehouse/{filename}")
    with output_file.create() as f:
        f.write(b"foo")

    input_file = fsspec_fileio.new_input(f"s3://warehouse/{filename}")
    assert input_file.open().read() == b"foo"

    fsspec_fileio.delete(input_file)


@pytest.mark.s3
def test_fsspec_getting_length_of_file(fsspec_fileio: FsspecFileIO) -> None:
    """Test getting the length of an FsspecInputFile and FsspecOutputFile"""
    filename = str(uuid.uuid4())

    output_file = fsspec_fileio.new_output(location=f"s3://warehouse/{filename}")
    with output_file.create() as f:
        f.write(b"foobar")

    assert len(output_file) == 6

    input_file = fsspec_fileio.new_input(location=f"s3://warehouse/{filename}")
    assert len(input_file) == 6

    fsspec_fileio.delete(output_file)


@pytest.mark.parametrize("size_key", ["Size", "size"])
def test_fsspec_getting_zero_length_of_file(size_key: str) -> None:
    """Test getting zero-byte lengths from object metadata."""
    location = "s3://warehouse/empty-file"
    fs = mock.Mock(spec=AbstractFileSystem)
    fs.info.return_value = {size_key: 0}

    output_file = fsspec.FsspecOutputFile(location=location, fs=fs)
    assert len(output_file) == 0

    input_file = fsspec.FsspecInputFile(location=location, fs=fs)
    assert len(input_file) == 0


@pytest.mark.s3
def test_fsspec_file_tell(fsspec_fileio: FsspecFileIO) -> None:
    """Test finding cursor position for an fsspec file-io file"""

    filename = str(uuid.uuid4())

    output_file = fsspec_fileio.new_output(location=f"s3://warehouse/{filename}")
    with output_file.create() as write_file:
        write_file.write(b"foobar")

    input_file = fsspec_fileio.new_input(location=f"s3://warehouse/{filename}")
    f = input_file.open()

    f.seek(0)
    assert f.tell() == 0
    f.seek(1)
    assert f.tell() == 1
    f.seek(3)
    assert f.tell() == 3
    f.seek(0)
    assert f.tell() == 0


@pytest.mark.s3
def test_fsspec_read_specified_bytes_for_file(fsspec_fileio: FsspecFileIO) -> None:
    """Test reading a specified number of bytes from an fsspec file-io file"""

    filename = str(uuid.uuid4())
    output_file = fsspec_fileio.new_output(location=f"s3://warehouse/{filename}")
    with output_file.create() as write_file:
        write_file.write(b"foo")

    input_file = fsspec_fileio.new_input(location=f"s3://warehouse/{filename}")
    f = input_file.open()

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

    fsspec_fileio.delete(input_file)


@pytest.mark.s3
def test_fsspec_raise_on_opening_file_not_found(fsspec_fileio: FsspecFileIO) -> None:
    """Test that an fsspec input file raises appropriately when the s3 file is not found"""

    filename = str(uuid.uuid4())
    input_file = fsspec_fileio.new_input(location=f"s3://warehouse/{filename}")
    with pytest.raises(FileNotFoundError) as exc_info:
        input_file.open().read()

    assert filename in str(exc_info.value)


@pytest.mark.s3
def test_checking_if_a_file_exists(fsspec_fileio: FsspecFileIO) -> None:
    """Test checking if a file exists"""

    non_existent_file = fsspec_fileio.new_input(location="s3://warehouse/does-not-exist.txt")
    assert not non_existent_file.exists()

    filename = str(uuid.uuid4())
    output_file = fsspec_fileio.new_output(location=f"s3://warehouse/{filename}")
    assert not output_file.exists()
    with output_file.create() as f:
        f.write(b"foo")

    existing_input_file = fsspec_fileio.new_input(location=f"s3://warehouse/{filename}")
    assert existing_input_file.exists()

    existing_output_file = fsspec_fileio.new_output(location=f"s3://warehouse/{filename}")
    assert existing_output_file.exists()

    fsspec_fileio.delete(existing_output_file)


@pytest.mark.s3
def test_closing_a_file(fsspec_fileio: FsspecFileIO) -> None:
    """Test closing an output file and input file"""
    filename = str(uuid.uuid4())
    output_file = fsspec_fileio.new_output(location=f"s3://warehouse/{filename}")
    with output_file.create() as write_file:
        write_file.write(b"foo")
        assert not write_file.closed  # type: ignore
    assert write_file.closed  # type: ignore

    input_file = fsspec_fileio.new_input(location=f"s3://warehouse/{filename}")
    f = input_file.open()
    assert not f.closed  # type: ignore
    f.close()
    assert f.closed  # type: ignore

    fsspec_fileio.delete(f"s3://warehouse/{filename}")


@pytest.mark.s3
def test_fsspec_converting_an_outputfile_to_an_inputfile(fsspec_fileio: FsspecFileIO) -> None:
    """Test converting an output file to an input file"""
    filename = str(uuid.uuid4())
    output_file = fsspec_fileio.new_output(location=f"s3://warehouse/{filename}")
    input_file = output_file.to_input_file()
    assert input_file.location == output_file.location


@pytest.mark.s3
def test_writing_avro_file(generated_manifest_entry_file: str, fsspec_fileio: FsspecFileIO) -> None:
    """Test that bytes match when reading a local avro file, writing it using fsspec file-io, and then reading it again"""
    filename = str(uuid.uuid4())
    with PyArrowFileIO().new_input(location=generated_manifest_entry_file).open() as f:
        b1 = f.read()
        with fsspec_fileio.new_output(location=f"s3://warehouse/{filename}").create() as out_f:
            out_f.write(b1)
        with fsspec_fileio.new_input(location=f"s3://warehouse/{filename}").open() as in_f:
            b2 = in_f.read()
            assert b1 == b2  # Check that bytes of read from local avro file match bytes written to s3

    fsspec_fileio.delete(f"s3://warehouse/{filename}")


@pytest.mark.s3
def test_fsspec_pickle_round_trip_s3(fsspec_fileio: FsspecFileIO) -> None:
    _test_fsspec_pickle_round_trip(fsspec_fileio, "s3://warehouse/foo.txt")


def test_fsspec_s3_session_properties() -> None:
    session_properties: Properties = {
        "s3.endpoint": "http://localhost:9000",
        "s3.access-key-id": "admin",
        "s3.secret-access-key": "password",
        "s3.region": "us-east-1",
        "s3.session-token": "s3.session-token",
        **UNIFIED_AWS_SESSION_PROPERTIES,
    }

    with mock.patch("s3fs.S3FileSystem") as mock_s3fs:
        s3_fileio = FsspecFileIO(properties=session_properties)
        filename = str(uuid.uuid4())

        s3_fileio.new_input(location=f"s3://warehouse/{filename}")

        mock_s3fs.assert_called_with(
            anon=False,
            client_kwargs={
                "endpoint_url": "http://localhost:9000",
                "aws_access_key_id": "admin",
                "aws_secret_access_key": "password",
                "region_name": "us-east-1",
                "aws_session_token": "s3.session-token",
            },
            config_kwargs={},
        )


@pytest.mark.parametrize(
    ("force_virtual_addressing", "config_kwargs"),
    [
        ("true", {"s3": {"addressing_style": "virtual"}}),
        ("false", {}),
        (True, {"s3": {"addressing_style": "virtual"}}),
        (False, {}),
    ],
)
def test_fsspec_s3_session_properties_force_virtual_addressing(
    force_virtual_addressing: str | bool, config_kwargs: Properties
) -> None:
    session_properties: Properties = {
        "s3.force-virtual-addressing": force_virtual_addressing,
        "s3.endpoint": "http://localhost:9000",
        "s3.access-key-id": "admin",
        "s3.secret-access-key": "password",
        "s3.region": "us-east-1",
        "s3.session-token": "s3.session-token",
        **UNIFIED_AWS_SESSION_PROPERTIES,
    }

    with mock.patch("s3fs.S3FileSystem") as mock_s3fs:
        s3_fileio = FsspecFileIO(properties=session_properties)
        filename = str(uuid.uuid4())

        s3_fileio.new_input(location=f"s3://warehouse/{filename}")

        mock_s3fs.assert_called_with(
            anon=False,
            client_kwargs={
                "endpoint_url": "http://localhost:9000",
                "aws_access_key_id": "admin",
                "aws_secret_access_key": "password",
                "region_name": "us-east-1",
                "aws_session_token": "s3.session-token",
            },
            config_kwargs=config_kwargs,
        )


@pytest.mark.parametrize("http_client", ["apache", "urlconnection"])
def test_fsspec_s3_accepts_java_client_properties(http_client: str) -> None:
    session_properties: Properties = {
        "s3.path-style-access": "false",
        "http-client.proxy-endpoint": "http://proxy:8080",
        "http-client.type": http_client,
        f"http-client.{http_client}.connection-timeout-ms": "1500",
        f"http-client.{http_client}.socket-timeout-ms": "2500",
        "s3.endpoint": "http://localhost:9000",
        "s3.access-key-id": "admin",
        "s3.secret-access-key": "password",
        "s3.region": "us-east-1",
        "s3.session-token": "s3.session-token",
        **UNIFIED_AWS_SESSION_PROPERTIES,
    }

    with mock.patch("s3fs.S3FileSystem") as mock_s3fs:
        FsspecFileIO(properties=session_properties).new_input(location=f"s3://warehouse/{uuid.uuid4()}")

        config_kwargs = mock_s3fs.call_args.kwargs["config_kwargs"]
        assert config_kwargs["s3"] == {"addressing_style": "virtual"}
        assert config_kwargs["proxies"] == {"http": "http://proxy:8080", "https": "http://proxy:8080"}
        assert config_kwargs["connect_timeout"] == 1.5
        assert config_kwargs["read_timeout"] == 2.5


@pytest.mark.parametrize(
    ("force_virtual_addressing", "addressing_style"),
    [(None, "path"), ("true", "virtual"), ("false", "path")],
)
def test_fsspec_s3_path_style_access(force_virtual_addressing: str | None, addressing_style: str) -> None:
    session_properties: Properties = {"s3.path-style-access": "true", "s3.region": "us-east-1"}
    if force_virtual_addressing is not None:
        session_properties["s3.force-virtual-addressing"] = force_virtual_addressing

    with mock.patch("s3fs.S3FileSystem") as mock_s3fs:
        FsspecFileIO(properties=session_properties).new_input(location=f"s3://warehouse/{uuid.uuid4()}")

        assert mock_s3fs.call_args.kwargs["config_kwargs"]["s3"] == {"addressing_style": addressing_style}


@pytest.mark.parametrize(
    ("sse_type", "server_side_encryption", "kms_key_id"),
    [
        ("s3", "AES256", None),
        ("kms", "aws:kms", "test-key"),
        ("dsse-kms", "aws:kms:dsse", "test-key"),
        ("none", None, None),
    ],
)
def test_fsspec_s3_accepts_java_sse_type(sse_type: str, server_side_encryption: str | None, kms_key_id: str | None) -> None:
    session_properties: Properties = {
        "s3.sse.type": sse_type,
        "s3.sse.key": "test-key",
        "s3.endpoint": "http://localhost:9000",
        "s3.access-key-id": "admin",
        "s3.secret-access-key": "password",
        "s3.region": "us-east-1",
        "s3.session-token": "s3.session-token",
        **UNIFIED_AWS_SESSION_PROPERTIES,
    }

    with mock.patch("s3fs.S3FileSystem") as mock_s3fs:
        FsspecFileIO(properties=session_properties).new_input(location=f"s3://warehouse/{uuid.uuid4()}")

        additional_kwargs = mock_s3fs.call_args.kwargs.get("s3_additional_kwargs", {})
        assert additional_kwargs.get("ServerSideEncryption") == server_side_encryption
        assert additional_kwargs.get("SSEKMSKeyId") == kms_key_id


def test_fsspec_s3_native_sse_takes_precedence_over_java_sse_type() -> None:
    session_properties: Properties = {
        "s3.sse.type": "kms",
        "s3.sse.key": "java-key",
        "s3.server-side-encryption": "AES256",
        "s3.sse-kms-key-id": "native-key",
        "s3.endpoint": "http://localhost:9000",
        "s3.access-key-id": "admin",
        "s3.secret-access-key": "password",
        "s3.region": "us-east-1",
        "s3.session-token": "s3.session-token",
        **UNIFIED_AWS_SESSION_PROPERTIES,
    }

    with mock.patch("s3fs.S3FileSystem") as mock_s3fs:
        FsspecFileIO(properties=session_properties).new_input(location=f"s3://warehouse/{uuid.uuid4()}")

        additional_kwargs = mock_s3fs.call_args.kwargs["s3_additional_kwargs"]
        assert additional_kwargs["ServerSideEncryption"] == "AES256"
        assert additional_kwargs["SSEKMSKeyId"] == "native-key"


def test_fsspec_s3_rejects_unsupported_java_sse_type() -> None:
    with pytest.raises(ValueError, match=r"Unsupported s3.sse.type: custom"):
        FsspecFileIO(properties={"s3.sse.type": "custom"})


def test_fsspec_s3_session_properties_with_anonymous() -> None:
    session_properties: Properties = {
        "s3.anonymous": "true",
        "s3.endpoint": "http://localhost:9000",
        "s3.access-key-id": "admin",
        "s3.secret-access-key": "password",
        "s3.region": "us-east-1",
        "s3.session-token": "s3.session-token",
        **UNIFIED_AWS_SESSION_PROPERTIES,
    }

    with mock.patch("s3fs.S3FileSystem") as mock_s3fs:
        s3_fileio = FsspecFileIO(properties=session_properties)
        filename = str(uuid.uuid4())

        s3_fileio.new_input(location=f"s3://warehouse/{filename}")

        mock_s3fs.assert_called_with(
            anon=True,
            client_kwargs={
                "endpoint_url": "http://localhost:9000",
                "aws_access_key_id": "admin",
                "aws_secret_access_key": "password",
                "region_name": "us-east-1",
                "aws_session_token": "s3.session-token",
            },
            config_kwargs={},
        )


def test_fsspec_unified_session_properties() -> None:
    session_properties: Properties = {
        "s3.endpoint": "http://localhost:9000",
        **UNIFIED_AWS_SESSION_PROPERTIES,
    }

    with mock.patch("s3fs.S3FileSystem") as mock_s3fs:
        s3_fileio = FsspecFileIO(properties=session_properties)
        filename = str(uuid.uuid4())

        s3_fileio.new_input(location=f"s3://warehouse/{filename}")

        mock_s3fs.assert_called_with(
            anon=False,
            client_kwargs={
                "endpoint_url": "http://localhost:9000",
                "aws_access_key_id": "client.access-key-id",
                "aws_secret_access_key": "client.secret-access-key",
                "region_name": "client.region",
                "aws_session_token": "client.session-token",
            },
            config_kwargs={},
        )


def test_fsspec_s3_encryption_additional_kwargs() -> None:
    session_properties: Properties = {
        "s3.server-side-encryption": "aws:kms",
        "s3.sse-kms-key-id": "arn:aws:kms:us-east-1:123456789012:key/test-key",
        **UNIFIED_AWS_SESSION_PROPERTIES,
    }

    with mock.patch("s3fs.S3FileSystem") as mock_s3fs:
        s3_fileio = FsspecFileIO(properties=session_properties)
        filename = str(uuid.uuid4())

        s3_fileio.new_input(location=f"s3://warehouse/{filename}")

        call_kwargs = mock_s3fs.call_args.kwargs
        assert call_kwargs["s3_additional_kwargs"] == {
            "ServerSideEncryption": "aws:kms",
            "SSEKMSKeyId": "arn:aws:kms:us-east-1:123456789012:key/test-key",
        }


def test_fsspec_s3_encryption_additional_kwargs_partial() -> None:
    session_properties: Properties = {
        "s3.server-side-encryption": "AES256",
        **UNIFIED_AWS_SESSION_PROPERTIES,
    }

    with mock.patch("s3fs.S3FileSystem") as mock_s3fs:
        s3_fileio = FsspecFileIO(properties=session_properties)
        filename = str(uuid.uuid4())

        s3_fileio.new_input(location=f"s3://warehouse/{filename}")

        call_kwargs = mock_s3fs.call_args.kwargs
        assert call_kwargs["s3_additional_kwargs"] == {"ServerSideEncryption": "AES256"}


def test_fsspec_registers_legacy_adls_schemes(fsspec_fileio: FsspecFileIO) -> None:
    """Test that the legacy wasb and wasbs schemes use the ADLS filesystem."""
    for scheme in ("wasb", "wasbs"):
        with mock.patch("pyiceberg.io.fsspec._adls", return_value=mock.sentinel.fs) as adls:
            assert fsspec_fileio.get_fs(scheme, "account.blob.core.windows.net") is mock.sentinel.fs
            adls.assert_called_once_with(fsspec_fileio.properties, "account.blob.core.windows.net")


@pytest.mark.adls
def test_fsspec_new_input_file_adls(adls_fsspec_fileio: FsspecFileIO) -> None:
    """Test creating a new input file from an fsspec file-io"""
    filename = str(uuid.uuid4())

    input_file = adls_fsspec_fileio.new_input(f"abfss://tests/{filename}")

    assert isinstance(input_file, fsspec.FsspecInputFile)
    assert input_file.location == f"abfss://tests/{filename}"


@pytest.mark.adls
def test_fsspec_new_abfss_output_file_adls(adls_fsspec_fileio: FsspecFileIO) -> None:
    """Test creating a new output file from an fsspec file-io"""
    filename = str(uuid.uuid4())

    output_file = adls_fsspec_fileio.new_output(f"abfss://tests/{filename}")

    assert isinstance(output_file, fsspec.FsspecOutputFile)
    assert output_file.location == f"abfss://tests/{filename}"


@pytest.mark.adls
def test_fsspec_write_and_read_file_adls(adls_fsspec_fileio: FsspecFileIO) -> None:
    """Test writing and reading a file using FsspecInputFile and FsspecOutputFile"""
    filename = str(uuid.uuid4())
    output_file = adls_fsspec_fileio.new_output(location=f"abfss://tests/{filename}")
    with output_file.create() as f:
        f.write(b"foo")

    input_file = adls_fsspec_fileio.new_input(f"abfss://tests/{filename}")
    assert input_file.open().read() == b"foo"

    adls_fsspec_fileio.delete(input_file)


@pytest.mark.adls
def test_fsspec_getting_length_of_file_adls(adls_fsspec_fileio: FsspecFileIO) -> None:
    """Test getting the length of an FsspecInputFile and FsspecOutputFile"""
    filename = str(uuid.uuid4())

    output_file = adls_fsspec_fileio.new_output(location=f"abfss://tests/{filename}")
    with output_file.create() as f:
        f.write(b"foobar")

    assert len(output_file) == 6

    input_file = adls_fsspec_fileio.new_input(location=f"abfss://tests/{filename}")
    assert len(input_file) == 6

    adls_fsspec_fileio.delete(output_file)


@pytest.mark.adls
def test_fsspec_file_tell_adls(adls_fsspec_fileio: FsspecFileIO) -> None:
    """Test finding cursor position for an fsspec file-io file"""

    filename = str(uuid.uuid4())

    output_file = adls_fsspec_fileio.new_output(location=f"abfss://tests/{filename}")
    with output_file.create() as write_file:
        write_file.write(b"foobar")

    input_file = adls_fsspec_fileio.new_input(location=f"abfss://tests/{filename}")
    f = input_file.open()

    f.seek(0)
    assert f.tell() == 0
    f.seek(1)
    assert f.tell() == 1
    f.seek(3)
    assert f.tell() == 3
    f.seek(0)
    assert f.tell() == 0

    adls_fsspec_fileio.delete(f"abfss://tests/{filename}")


@pytest.mark.adls
def test_fsspec_read_specified_bytes_for_file_adls(adls_fsspec_fileio: FsspecFileIO) -> None:
    """Test reading a specified number of bytes from an fsspec file-io file"""

    filename = str(uuid.uuid4())
    output_file = adls_fsspec_fileio.new_output(location=f"abfss://tests/{filename}")
    with output_file.create() as write_file:
        write_file.write(b"foo")

    input_file = adls_fsspec_fileio.new_input(location=f"abfss://tests/{filename}")
    f = input_file.open()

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

    adls_fsspec_fileio.delete(input_file)


@pytest.mark.adls
def test_fsspec_raise_on_opening_file_not_found_adls(adls_fsspec_fileio: FsspecFileIO) -> None:
    """Test that an fsspec input file raises appropriately when the adls file is not found"""

    filename = str(uuid.uuid4())
    input_file = adls_fsspec_fileio.new_input(location=f"abfss://tests/{filename}")
    with pytest.raises(FileNotFoundError) as exc_info:
        input_file.open().read()

    assert filename in str(exc_info.value)


@pytest.mark.adls
def test_checking_if_a_file_exists_adls(adls_fsspec_fileio: FsspecFileIO) -> None:
    """Test checking if a file exists"""

    non_existent_file = adls_fsspec_fileio.new_input(location="abfss://tests/does-not-exist.txt")
    assert not non_existent_file.exists()

    filename = str(uuid.uuid4())
    output_file = adls_fsspec_fileio.new_output(location=f"abfss://tests/{filename}")
    assert not output_file.exists()
    with output_file.create() as f:
        f.write(b"foo")

    existing_input_file = adls_fsspec_fileio.new_input(location=f"abfss://tests/{filename}")
    assert existing_input_file.exists()

    existing_output_file = adls_fsspec_fileio.new_output(location=f"abfss://tests/{filename}")
    assert existing_output_file.exists()

    adls_fsspec_fileio.delete(existing_output_file)


@pytest.mark.adls
def test_closing_a_file_adls(adls_fsspec_fileio: FsspecFileIO) -> None:
    """Test closing an output file and input file"""
    filename = str(uuid.uuid4())
    output_file = adls_fsspec_fileio.new_output(location=f"abfss://tests/{filename}")
    with output_file.create() as write_file:
        write_file.write(b"foo")
        assert not write_file.closed  # type: ignore
    assert write_file.closed  # type: ignore

    input_file = adls_fsspec_fileio.new_input(location=f"abfss://tests/{filename}")
    f = input_file.open()
    assert not f.closed  # type: ignore
    f.close()
    assert f.closed  # type: ignore

    adls_fsspec_fileio.delete(f"abfss://tests/{filename}")


@pytest.mark.adls
def test_fsspec_converting_an_outputfile_to_an_inputfile_adls(adls_fsspec_fileio: FsspecFileIO) -> None:
    """Test converting an output file to an input file"""
    filename = str(uuid.uuid4())
    output_file = adls_fsspec_fileio.new_output(location=f"abfss://tests/{filename}")
    input_file = output_file.to_input_file()
    assert input_file.location == output_file.location


@pytest.mark.adls
def test_writing_avro_file_adls(generated_manifest_entry_file: str, adls_fsspec_fileio: FsspecFileIO) -> None:
    """Test that bytes match when reading a local avro file, writing it using fsspec file-io, and then reading it again"""
    filename = str(uuid.uuid4())
    with PyArrowFileIO().new_input(location=generated_manifest_entry_file).open() as f:
        b1 = f.read()
        with adls_fsspec_fileio.new_output(location=f"abfss://tests/{filename}").create() as out_f:
            out_f.write(b1)
        with adls_fsspec_fileio.new_input(location=f"abfss://tests/{filename}").open() as in_f:
            b2 = in_f.read()
            assert b1 == b2  # Check that bytes of read from local avro file match bytes written to adls

    adls_fsspec_fileio.delete(f"abfss://tests/{filename}")


@pytest.mark.adls
def test_fsspec_pickle_round_trip_aldfs(adls_fsspec_fileio: FsspecFileIO) -> None:
    _test_fsspec_pickle_round_trip(adls_fsspec_fileio, "abfss://tests/foo.txt")


@pytest.mark.adls
def test_adls_account_name_sas_token_extraction() -> None:
    session_properties: Properties = {
        "adls.tenant-id": "test-tenant-id",
        "adls.account-host": "testaccount.dfs.core.windows.net",
        "adls.sas-token.testaccount.dfs.core.windows.net": "test-sas-token",
        "adls.sas-token-expires-at-ms.testaccount.dfs.core.windows.net": "1757597218121",
    }

    with mock.patch("adlfs.AzureBlobFileSystem") as mock_adlfs:
        adls_fileio = FsspecFileIO(properties=session_properties)
        filename = str(uuid.uuid4())

        adls_fileio.new_input(location=f"abfss://tests/{filename}")

        mock_adlfs.assert_called_with(
            connection_string=None,
            credential=None,
            account_name="testaccount",
            account_key=None,
            sas_token="test-sas-token",
            tenant_id="test-tenant-id",
            client_id=None,
            client_secret=None,
            account_host="testaccount.dfs.core.windows.net",
            anon=None,
        )


def test_fsspec_adls_accepts_java_shared_key_properties() -> None:
    session_properties: Properties = {
        "adls.auth.shared-key.account.name": "testaccount",
        "adls.auth.shared-key.account.key": "test-key",
    }

    with mock.patch("adlfs.AzureBlobFileSystem") as mock_adlfs:
        FsspecFileIO(properties=session_properties).new_input(location="abfss://tests/file.parquet")

        client_kwargs = mock_adlfs.call_args.kwargs
        assert client_kwargs["account_name"] == "testaccount"
        assert client_kwargs["account_key"] == "test-key"


def test_fsspec_adls_native_shared_key_properties_take_precedence() -> None:
    session_properties: Properties = {
        "adls.account-name": "native",
        "adls.account-key": "native-secret",
        "adls.auth.shared-key.account.name": "java",
        "adls.auth.shared-key.account.key": "java-secret",
    }

    with mock.patch("adlfs.AzureBlobFileSystem") as mock_adlfs:
        FsspecFileIO(properties=session_properties).new_input(location="abfss://tests/file.parquet")

        client_kwargs = mock_adlfs.call_args.kwargs
        assert client_kwargs["account_name"] == "native"
        assert client_kwargs["account_key"] == "native-secret"


def test_adls_account_name_extracted_from_uri_hostname() -> None:
    """Test that account_name is extracted from the ABFSS URI hostname when not in properties."""
    session_properties: Properties = {
        "adls.tenant-id": "test-tenant-id",
        "adls.client-id": "test-client-id",
        "adls.client-secret": "test-client-secret",
    }

    with mock.patch("adlfs.AzureBlobFileSystem") as mock_adlfs:
        adls_fileio = FsspecFileIO(properties=session_properties)

        adls_fileio.new_input(
            location="abfss://dd-michelada-us3-prod-dog@usagestorageprod.dfs.core.windows.net"
            "/unified_datasets/aggregated/data/file.parquet"
        )

        mock_adlfs.assert_called_with(
            connection_string=None,
            credential=None,
            account_name="usagestorageprod",
            account_key=None,
            sas_token=None,
            tenant_id="test-tenant-id",
            client_id="test-client-id",
            client_secret="test-client-secret",
            account_host=None,
            anon=None,
        )


def test_fsspec_adls_accepts_java_connection_string_endpoint() -> None:
    session_properties: Properties = {
        "adls.connection-string.connectionaccount.dfs.core.windows.net": "https://connectionaccount.dfs.core.windows.net",
    }

    with mock.patch("adlfs.AzureBlobFileSystem") as mock_adlfs:
        FsspecFileIO(properties=session_properties).new_input(
            location="abfss://container@connectionaccount.dfs.core.windows.net/file.parquet"
        )

        client_kwargs = mock_adlfs.call_args.kwargs
        assert client_kwargs["account_name"] == "connectionaccount"
        assert client_kwargs["account_host"] == "connectionaccount.dfs.core.windows.net"
        assert client_kwargs["connection_string"] is None


def test_fsspec_adls_connection_string_endpoint_without_scheme() -> None:
    session_properties: Properties = {
        "adls.connection-string.connectionaccount.dfs.core.windows.net": "connectionaccount.dfs.core.windows.net",
    }

    with mock.patch("adlfs.AzureBlobFileSystem") as mock_adlfs:
        FsspecFileIO(properties=session_properties).new_input(
            location="abfss://container@connectionaccount.dfs.core.windows.net/file.parquet"
        )

        assert mock_adlfs.call_args.kwargs["account_host"] == "connectionaccount.dfs.core.windows.net"


@pytest.mark.parametrize(
    "endpoint",
    [
        "http://connectionaccount.dfs.core.windows.net",
        "https://connectionaccount.dfs.core.windows.net/devstoreaccount1",
    ],
)
def test_fsspec_adls_connection_string_endpoint_rejects_unsupported_endpoints(endpoint: str) -> None:
    session_properties: Properties = {
        "adls.connection-string.connectionaccount.dfs.core.windows.net": endpoint,
    }

    with pytest.raises(ValueError, match="only supports https endpoints without a path"):
        FsspecFileIO(properties=session_properties).new_input(
            location="abfss://container@connectionaccount.dfs.core.windows.net/file.parquet"
        )


def test_fsspec_adls_connection_string_must_match_the_host() -> None:
    session_properties: Properties = {
        "adls.connection-string.connectionaccount": "https://connectionaccount.dfs.core.windows.net",
    }

    with mock.patch("adlfs.AzureBlobFileSystem") as mock_adlfs:
        FsspecFileIO(properties=session_properties).new_input(
            location="abfss://container@connectionaccount.dfs.core.windows.net/file.parquet"
        )

        client_kwargs = mock_adlfs.call_args.kwargs
        assert client_kwargs["account_host"] is None
        assert client_kwargs["connection_string"] is None


def test_adls_account_name_resolved_per_location() -> None:
    """Two locations in different accounts must each get a filesystem for their own account."""
    session_properties: Properties = {"adls.tenant-id": "test-tenant-id"}

    with mock.patch("adlfs.AzureBlobFileSystem") as mock_adlfs:
        adls_fileio = FsspecFileIO(properties=session_properties)

        adls_fileio.new_input(location="abfss://data@accountone.dfs.core.windows.net/wh/t/a.parquet")
        adls_fileio.new_input(location="abfss://data@accounttwo.dfs.core.windows.net/wh/t/b.parquet")

    account_names = [call.kwargs["account_name"] for call in mock_adlfs.call_args_list]
    assert account_names == ["accountone", "accounttwo"]


ADLS_HOST_ONE = "accountone.dfs.core.windows.net"
ADLS_HOST_TWO = "accounttwo.dfs.core.windows.net"
ADLS_BOTH_TOKENS = {f"adls.sas-token.{ADLS_HOST_ONE}": "token-one", f"adls.sas-token.{ADLS_HOST_TWO}": "token-two"}
ADLS_CUSTOM_HOST = {
    "adls.account-name": "devstoreaccount1",
    "adls.account-host": "storage.example.com",
    "adls.sas-token.storage.example.com": "token-custom",
}


@pytest.mark.parametrize(
    "properties, location, expected_account, expected_token",
    [
        pytest.param(ADLS_BOTH_TOKENS, f"abfss://data@{ADLS_HOST_ONE}/a", "accountone", "token-one", id="first-account"),
        pytest.param(ADLS_BOTH_TOKENS, f"abfss://data@{ADLS_HOST_TWO}/b", "accounttwo", "token-two", id="second-account"),
        pytest.param(
            ADLS_BOTH_TOKENS, "wasbs://data@accounttwo.blob.core.windows.net/b", "accounttwo", "token-two", id="blob-endpoint"
        ),
        pytest.param(
            {"adls.sas-token.accounttwo": "token-two"},
            f"abfss://data@{ADLS_HOST_TWO}/b",
            "accounttwo",
            "token-two",
            id="key-without-host-suffix",
        ),
        pytest.param(
            {f"adls.sas-token.{ADLS_HOST_ONE}": "token-one"},
            f"abfss://data@{ADLS_HOST_TWO}/b",
            "accounttwo",
            None,
            id="token-of-another-account-not-used",
        ),
        pytest.param(
            {"adls.sas-token.accounttwo.blob.core.windows.net": "token-blob", **ADLS_BOTH_TOKENS},
            f"abfss://data@{ADLS_HOST_TWO}/b",
            "accounttwo",
            "token-two",
            id="exact-host-preferred",
        ),
        pytest.param(
            ADLS_CUSTOM_HOST,
            "abfss://data@storage.example.com/b",
            "devstoreaccount1",
            "token-custom",
            id="custom-host-with-explicit-account",
        ),
        pytest.param(
            {"adls.account-name": "accountone", **ADLS_BOTH_TOKENS},
            f"abfss://data@{ADLS_HOST_TWO}/b",
            "accountone",
            "token-two",
            id="exact-host-preferred-over-explicit-account",
        ),
        pytest.param(
            {"adls.sas-token": "token", **ADLS_BOTH_TOKENS},
            f"abfss://data@{ADLS_HOST_TWO}/b",
            "accounttwo",
            "token",
            id="token-without-host-preferred",
        ),
        pytest.param(ADLS_BOTH_TOKENS, "abfss://data/b", "accountone", "token-one", id="no-host"),
        pytest.param(
            {"adls.account-name": "accounttwo", **ADLS_BOTH_TOKENS},
            "abfss://data/b",
            "accounttwo",
            "token-two",
            id="no-host-with-explicit-account",
        ),
        pytest.param(
            {"adls.account-name": "accountthree", **ADLS_BOTH_TOKENS},
            "abfss://data/b",
            "accountthree",
            None,
            id="no-host-token-of-another-account-not-used",
        ),
        pytest.param(ADLS_CUSTOM_HOST, "abfss://data/b", "devstoreaccount1", "token-custom", id="no-host-with-account-host"),
    ],
)
def test_adls_sas_token_resolved_per_location(
    properties: Properties, location: str, expected_account: str, expected_token: str | None
) -> None:
    """Each location must use the SAS token of its own host or account."""
    with mock.patch("adlfs.AzureBlobFileSystem") as mock_adlfs:
        FsspecFileIO(properties=properties).new_input(location=location)

    client_kwargs = mock_adlfs.call_args.kwargs
    assert (client_kwargs["account_name"], client_kwargs["sas_token"]) == (expected_account, expected_token)


def test_adls_does_not_mutate_properties() -> None:
    """Resolving an account or SAS token from a location must not write it back into the shared properties."""
    original_properties: Properties = {
        "adls.tenant-id": "test-tenant-id",
        "adls.sas-token.accountone.dfs.core.windows.net": "test-sas-token",
    }
    session_properties: Properties = dict(original_properties)

    with mock.patch("adlfs.AzureBlobFileSystem"):
        adls_fileio = FsspecFileIO(properties=session_properties)
        adls_fileio.new_input(location="abfss://data@accountone.dfs.core.windows.net/wh/t/a.parquet")

    assert "adls.account-name" not in adls_fileio.properties
    assert "adls.sas-token" not in adls_fileio.properties
    assert session_properties == original_properties


def test_adls_account_name_not_overridden_when_in_properties() -> None:
    """Test that explicit adls.account-name in properties is not overridden by URI hostname."""
    session_properties: Properties = {
        "adls.account-name": "explicitly-configured-account",
        "adls.tenant-id": "test-tenant-id",
        "adls.client-id": "test-client-id",
        "adls.client-secret": "test-client-secret",
    }

    with mock.patch("adlfs.AzureBlobFileSystem") as mock_adlfs:
        adls_fileio = FsspecFileIO(properties=session_properties)

        adls_fileio.new_input(location="abfss://container@usagestorageprod.dfs.core.windows.net/path/file.parquet")

        mock_adlfs.assert_called_with(
            connection_string=None,
            credential=None,
            account_name="explicitly-configured-account",
            account_key=None,
            sas_token=None,
            tenant_id="test-tenant-id",
            client_id="test-client-id",
            client_secret="test-client-secret",
            account_host=None,
            anon=None,
        )


def test_adls_anon_parsed_as_bool() -> None:
    """Test that adls.anon reaches adlfs as a bool, and stays None so adlfs can resolve the credential itself."""
    cases: list[tuple[Properties, bool | None]] = [
        ({}, None),
        ({"adls.anon": ""}, None),
        ({"adls.anon": "true"}, True),
        ({"adls.anon": "false"}, False),
        ({"adls.anon": True}, True),
        ({"adls.anon": False}, False),
    ]

    for anon_properties, expected_anon in cases:
        with mock.patch("adlfs.AzureBlobFileSystem") as mock_adlfs:
            adls_fileio = FsspecFileIO(properties={"adls.account-name": "testaccount", **anon_properties})

            adls_fileio.new_input(location="abfss://tests/foo.parquet")

            assert mock_adlfs.call_args.kwargs["anon"] is expected_anon, anon_properties


def test_adls_anon_rejects_invalid_value() -> None:
    """Test that a non-boolean adls.anon raises instead of being passed to adlfs as a truthy string."""
    with mock.patch("adlfs.AzureBlobFileSystem"):
        adls_fileio = FsspecFileIO(properties={"adls.account-name": "testaccount", "adls.anon": "sometimes"})

        with pytest.raises(ValueError, match=r"adls.anon"):
            adls_fileio.new_input(location="abfss://tests/foo.parquet")


def test_fsspec_gcs_token_with_expiry() -> None:
    """Test that a GCS token with an expiry is passed to gcsfs as google-auth credentials."""
    properties: Properties = {"gcs.oauth2.token": "token", "gcs.oauth2.token-expires-at": "1700000000000"}

    with mock.patch("gcsfs.GCSFileSystem") as mock_gcsfs:
        FsspecFileIO(properties=properties).new_input(location="gs://bucket/path/file.parquet")

    token = mock_gcsfs.call_args.kwargs["token"]
    assert isinstance(token, GoogleCredentials)
    assert token.token == "token"
    assert token.expiry == datetime(2023, 11, 14, 22, 13, 20)


def test_fsspec_gcs_token_without_expiry() -> None:
    """Test that a GCS token without an expiry is passed to gcsfs unchanged."""
    properties: Properties = {"gcs.oauth2.token": "token"}

    with mock.patch("gcsfs.GCSFileSystem") as mock_gcsfs:
        FsspecFileIO(properties=properties).new_input(location="gs://bucket/path/file.parquet")

    assert mock_gcsfs.call_args.kwargs["token"] == "token"


@pytest.mark.parametrize(
    ("properties", "expected_requester_pays"),
    [
        ({}, False),
        ({"gcs.requester-pays": "true"}, True),
        ({"gcs.requester-pays": "false"}, False),
        ({"gcs.user-project": "my-billing-project"}, "my-billing-project"),
        ({"gcs.user-project": ""}, False),
        ({"gcs.requester-pays": ""}, False),
        ({"gcs.requester-pays": "", "gcs.user-project": "my-billing-project"}, "my-billing-project"),
        ({"gcs.requester-pays": "false", "gcs.user-project": "my-billing-project"}, False),
        ({"gcs.requester-pays": "true", "gcs.user-project": "my-billing-project"}, True),
    ],
)
def test_fsspec_gcs_user_project_property(properties: Properties, expected_requester_pays: bool | str) -> None:
    """Test that gcs.user-project falls back to gcsfs requester_pays with native-key precedence."""
    with mock.patch("gcsfs.GCSFileSystem") as mock_gcsfs:
        FsspecFileIO(properties=properties).new_input(location="gs://bucket/path/file.parquet")

    assert mock_gcsfs.call_args.kwargs["requester_pays"] == expected_requester_pays


@pytest.mark.gcs
def test_fsspec_new_input_file_gcs(fsspec_fileio_gcs: FsspecFileIO) -> None:
    """Test creating a new input file from a fsspec file-io"""
    location = f"gs://warehouse/{uuid.uuid4()}.txt"

    input_file = fsspec_fileio_gcs.new_input(location=location)

    assert isinstance(input_file, fsspec.FsspecInputFile)
    assert input_file.location == location


@pytest.mark.gcs
def test_fsspec_new_output_file_gcs(fsspec_fileio_gcs: FsspecFileIO) -> None:
    """Test creating a new output file from an fsspec file-io"""
    location = f"gs://warehouse/{uuid.uuid4()}.txt"

    output_file = fsspec_fileio_gcs.new_output(location=location)

    assert isinstance(output_file, fsspec.FsspecOutputFile)
    assert output_file.location == location


@pytest.mark.gcs
def test_fsspec_write_and_read_file_gcs(fsspec_fileio_gcs: FsspecFileIO) -> None:
    """Test writing and reading a file using FsspecInputFile and FsspecOutputFile"""
    location = f"gs://warehouse/{uuid.uuid4()}.txt"
    output_file = fsspec_fileio_gcs.new_output(location=location)
    with output_file.create() as f:
        f.write(b"foo")

    input_file = fsspec_fileio_gcs.new_input(location)
    with input_file.open() as f:
        assert f.read() == b"foo"

    fsspec_fileio_gcs.delete(input_file)


@pytest.mark.gcs
def test_fsspec_getting_length_of_file_gcs(fsspec_fileio_gcs: FsspecFileIO) -> None:
    """Test getting the length of an FsspecInputFile and FsspecOutputFile"""
    location = f"gs://warehouse/{uuid.uuid4()}.txt"

    output_file = fsspec_fileio_gcs.new_output(location=location)
    with output_file.create() as f:
        f.write(b"foobar")

    assert len(output_file) == 6

    input_file = fsspec_fileio_gcs.new_input(location=location)
    assert len(input_file) == 6

    fsspec_fileio_gcs.delete(output_file)


@pytest.mark.gcs
def test_fsspec_file_tell_gcs(fsspec_fileio_gcs: FsspecFileIO) -> None:
    """Test finding cursor position for an fsspec file-io file"""
    location = f"gs://warehouse/{uuid.uuid4()}.txt"

    output_file = fsspec_fileio_gcs.new_output(location=location)
    with output_file.create() as write_file:
        write_file.write(b"foobar")

    input_file = fsspec_fileio_gcs.new_input(location=location)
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
def test_fsspec_read_specified_bytes_for_file_gcs(fsspec_fileio_gcs: FsspecFileIO) -> None:
    """Test reading a specified number of bytes from a fsspec file-io file"""
    location = f"gs://warehouse/{uuid.uuid4()}.txt"

    output_file = fsspec_fileio_gcs.new_output(location=location)
    with output_file.create() as write_file:
        write_file.write(b"foo")

    input_file = fsspec_fileio_gcs.new_input(location=location)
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

    fsspec_fileio_gcs.delete(input_file)


@pytest.mark.gcs
def test_fsspec_raise_on_opening_file_not_found_gcs(fsspec_fileio_gcs: FsspecFileIO) -> None:
    """Test that a fsspec input file raises appropriately when the gcs file is not found"""
    location = f"gs://warehouse/{uuid.uuid4()}.txt"
    input_file = fsspec_fileio_gcs.new_input(location=location)
    with pytest.raises(FileNotFoundError) as exc_info:
        input_file.open().read()

    assert location in str(exc_info.value)


@pytest.mark.gcs
def test_checking_if_a_file_exists_gcs(fsspec_fileio_gcs: FsspecFileIO) -> None:
    """Test checking if a file exists"""

    non_existent_file = fsspec_fileio_gcs.new_input(location="gs://warehouse/does-not-exist.txt")
    assert not non_existent_file.exists()

    location = f"gs://warehouse/{uuid.uuid4()}.txt"
    output_file = fsspec_fileio_gcs.new_output(location=location)
    assert not output_file.exists()
    with output_file.create() as f:
        f.write(b"foo")

    existing_input_file = fsspec_fileio_gcs.new_input(location=location)
    assert existing_input_file.exists()

    existing_output_file = fsspec_fileio_gcs.new_output(location=location)
    assert existing_output_file.exists()

    fsspec_fileio_gcs.delete(existing_output_file)


@pytest.mark.gcs
def test_closing_a_file_gcs(fsspec_fileio_gcs: FsspecFileIO) -> None:
    """Test closing an output file and input file"""
    location = f"gs://warehouse/{uuid.uuid4()}.txt"
    output_file = fsspec_fileio_gcs.new_output(location=location)
    with output_file.create() as write_file:
        write_file.write(b"foo")
        assert not write_file.closed  # type: ignore
    assert write_file.closed  # type: ignore

    input_file = fsspec_fileio_gcs.new_input(location=location)
    f = input_file.open()
    assert not f.closed  # type: ignore
    f.close()
    assert f.closed  # type: ignore

    fsspec_fileio_gcs.delete(location=location)


@pytest.mark.gcs
def test_fsspec_converting_an_outputfile_to_an_inputfile_gcs(fsspec_fileio_gcs: FsspecFileIO) -> None:
    """Test converting an output file to an input file"""
    filename = str(uuid.uuid4())
    output_file = fsspec_fileio_gcs.new_output(location=f"gs://warehouse/{filename}")
    input_file = output_file.to_input_file()
    assert input_file.location == output_file.location


@pytest.mark.gcs
def test_writing_avro_file_gcs(generated_manifest_entry_file: str, fsspec_fileio_gcs: FsspecFileIO) -> None:
    """Test that bytes match when reading a local avro file, writing it using fsspec file-io, and then reading it again"""
    filename = str(uuid.uuid4())
    with PyArrowFileIO().new_input(location=generated_manifest_entry_file).open() as f:
        b1 = f.read()
        with fsspec_fileio_gcs.new_output(location=f"gs://warehouse/{filename}").create() as out_f:
            out_f.write(b1)
        with fsspec_fileio_gcs.new_input(location=f"gs://warehouse/{filename}").open() as in_f:
            b2 = in_f.read()
            assert b1 == b2  # Check that bytes of read from local avro file match bytes written to s3

    fsspec_fileio_gcs.delete(f"gs://warehouse/{filename}")


@pytest.mark.gcs
def test_fsspec_pickle_roundtrip_gcs(fsspec_fileio_gcs: FsspecFileIO) -> None:
    _test_fsspec_pickle_round_trip(fsspec_fileio_gcs, "gs://warehouse/foo.txt")


def _test_fsspec_pickle_round_trip(fsspec_fileio: FsspecFileIO, location: str) -> None:
    serialized_file_io = pickle.dumps(fsspec_fileio)
    deserialized_file_io = pickle.loads(serialized_file_io)
    output_file = deserialized_file_io.new_output(location)
    with output_file.create() as f:
        f.write(b"foo")

    input_file = deserialized_file_io.new_input(location)
    with input_file.open() as f:
        data = f.read()
        assert data == b"foo"
        assert len(input_file) == 3
    deserialized_file_io.delete(location)


TEST_URI = "https://iceberg-test-signer"


def _sign_with_session(session: Any, uri: str) -> AWSRequest:
    request = AWSRequest(method="PUT", url=uri, headers={}, data=b"", params={})
    request.context = {"client_region": "us-east-1"}
    asyncio.run(
        session.get_component("event_emitter").emit(
            "before-sign.s3",
            request=request,
            signing_name="s3",
            region_name="us-east-1",
            signature_version=UNSIGNED,
            request_signer=None,
            operation_name="PutObject",
        )
    )
    return request


def test_s3_registers_the_signer_on_the_session(requests_mock: Mocker) -> None:
    new_uri = "https://other-bucket/object"
    requests_mock.post(
        f"{TEST_URI}/v1/aws/s3/sign",
        json={"uri": new_uri, "headers": {"Authorization": ["AWS4-HMAC-SHA256 Credential=abc"]}, "extensions": {}},
        status_code=200,
    )

    with mock.patch("s3fs.S3FileSystem") as mock_s3fs:
        fsspec._s3(
            {
                "s3.signer": "S3V4RestSigner",
                "uri": TEST_URI,
                "rest.remote-signing.endpoint": "v1/aws/s3/sign",
                "s3.endpoint": "http://localhost:9000",
            }
        )

    session = mock_s3fs.call_args.kwargs["session"]
    request = _sign_with_session(session, "https://bucket/object")

    assert request.url == new_uri
    assert request.headers["Authorization"] == "AWS4-HMAC-SHA256 Credential=abc"


def test_s3_registers_the_signer_per_session(requests_mock: Mocker) -> None:
    signers = [
        ("https://first-signer", "https://bucket/first"),
        ("https://second-signer", "https://bucket/second"),
    ]
    for signer_uri, signed_uri in signers:
        requests_mock.post(
            f"{signer_uri}/v1/aws/s3/sign",
            json={"uri": signed_uri, "headers": {"Authorization": ["AWS4-HMAC-SHA256 Credential=abc"]}, "extensions": {}},
            status_code=200,
        )

    sessions = []
    with mock.patch("s3fs.S3FileSystem") as mock_s3fs:
        for signer_uri, _ in signers:
            fsspec._s3(
                {
                    "s3.signer": "S3V4RestSigner",
                    "uri": signer_uri,
                    "rest.remote-signing.endpoint": "v1/aws/s3/sign",
                    "s3.endpoint": "http://localhost:9000",
                }
            )
            sessions.append(mock_s3fs.call_args.kwargs["session"])

    assert sessions[0] is not sessions[1]
    for session, (_, signed_uri) in zip(sessions, signers, strict=True):
        assert _sign_with_session(session, "https://bucket/object").url == signed_uri


def test_s3v4_rest_signer(requests_mock: Mocker) -> None:
    new_uri = "https://other-bucket/metadata/snap-8048355899640248710-1-a5c8ea2d-aa1f-48e8-89f4-1fa69db8c742.avro"
    requests_mock.post(
        f"{TEST_URI}/v1/aws/s3/sign",
        json={
            "uri": new_uri,
            "headers": {
                "Authorization": [
                    "AWS4-HMAC-SHA256 Credential=ASIAQPRZZYGHUT57DL3I/20221017/us-west-2/s3/aws4_request, "
                    "SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-security-token, "
                    "Signature=430582a17d61ab02c272896fa59195f277af4bdf2121c441685e589f044bbe02"
                ],
                "Host": ["bucket.s3.us-west-2.amazonaws.com"],
                "User-Agent": ["Botocore/1.27.59 Python/3.10.7 Darwin/21.5.0"],
                "x-amz-content-sha256": ["UNSIGNED-PAYLOAD"],
                "X-Amz-Date": ["20221017T102940Z"],
                "X-Amz-Security-Token": [
                    "YQoJb3JpZ2luX2VjEDoaCXVzLXdlc3QtMiJGMEQCID/fFxZP5oaEgQmcwP6XhZa0xSq9lmLSx8ffaWbySfUPAiAesa7sjd/WV4uwRTO0S03y/MWVtgpH+/NyZQ4bZgLVriqrAggTEAEaDDAzMzQwNzIyMjE1OSIMOeFOWhZIurMmAqjsKogCxMCqxX8ZjK0gacAkcDqBCyA7qTSLhdfKQIH/w7WpLBU1km+cRUWWCudan6gZsAq867DBaKEP7qI05DAWr9MChAkgUgyI8/G3Z23ET0gAedf3GsJbakB0F1kklx8jPmj4BPCht9RcTiXiJ5DxTS/cRCcalIQXmPFbaJSqpBusVG2EkWnm1v7VQrNPE2Os2b2P293vpbhwkyCEQiGRVva4Sw9D1sKvqSsK10QCRG+os6dFEOu1kARaXi6pStvR4OVmj7OYeAYjzaFchn7nz2CSae0M4IluiYQ01eQAywbfRo9DpKSmDM/DnPZWJnD/woLhaaaCrCxSSEaFsvGOHFhLd3Rknw1v0jADMILUtJoGOp4BpqKqyMz0CY3kpKL0jfR3ykTf/ge9wWVE0Alr7wRIkGCIURkhslGHqSyFRGoTqIXaxU+oPbwlw/0w/nYO7qQ6bTANOWye/wgw4h/NmJ6vU7wnZTXwREf1r6MF72++bE/fMk19LfVb8jN/qrUqAUXTc8gBAUxL5pgy8+oT/JnI2BkVrrLS4ilxEXP9Ahm+6GDUYXV4fBpqpZwdkzQ/5Gw="
                ],
                "X-Custom-Header": ["value"],
            },
            "extensions": {},
        },
        status_code=200,
    )

    request = AWSRequest(
        method="HEAD",
        url="https://bucket/metadata/snap-8048355899640248710-1-a5c8ea2d-aa1f-48e8-89f4-1fa69db8c742.avro",
        headers={"User-Agent": "Botocore/1.27.59 Python/3.10.7 Darwin/21.5.0"},
        data=b"",
        params={},
        auth_path="/metadata/snap-8048355899640248710-1-a5c8ea2d-aa1f-48e8-89f4-1fa69db8c742.avro",
    )
    request.context = {
        "client_region": "us-west-2",
        "has_streaming_input": False,
        "auth_type": None,
        "signing": {"bucket": "bucket"},
        "retries": {"attempt": 1, "invocation-id": "75d143fb-0219-439b-872c-18213d1c8d54"},
    }

    signer = S3V4RestSigner(
        properties={
            "token": "abc",
            "uri": TEST_URI,
            "rest.remote-signing.endpoint": "v1/aws/s3/sign",
            "header.X-Custom-Header": "value",
        }
    )
    signer(request)

    assert request.url == new_uri
    assert dict(request.headers) == {
        "Authorization": (
            "AWS4-HMAC-SHA256 Credential=ASIAQPRZZYGHUT57DL3I/20221017/us-west-2/s3/aws4_request, "
            "SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-security-token, "
            "Signature=430582a17d61ab02c272896fa59195f277af4bdf2121c441685e589f044bbe02"
        ),
        "Host": "bucket.s3.us-west-2.amazonaws.com",
        "User-Agent": "Botocore/1.27.59 Python/3.10.7 Darwin/21.5.0",
        "X-Amz-Date": "20221017T102940Z",
        "X-Amz-Security-Token": (
            "YQoJb3JpZ2luX2VjEDoaCXVzLXdlc3QtMiJGMEQCID/fFxZP5oaEgQmcwP6XhZa0xSq9lmLSx8ffaWbySfUPAiAesa7sjd"
            "/WV4uwRTO0S03y/MWVtgpH+/NyZQ4bZgLVriqrAggTEAEaDDAzMzQwNzIyMjE1OSIMOeFOWhZIurMmAqjsKogCxMCqxX8Z"
            "jK0gacAkcDqBCyA7qTSLhdfKQIH/w7WpLBU1km+cRUWWCudan6gZsAq867DBaKEP7qI05DAWr9MChAkgUgyI8/G3Z23ET0"
            "gAedf3GsJbakB0F1kklx8jPmj4BPCht9RcTiXiJ5DxTS/cRCcalIQXmPFbaJSqpBusVG2EkWnm1v7VQrNPE2Os2b2P293v"
            "pbhwkyCEQiGRVva4Sw9D1sKvqSsK10QCRG+os6dFEOu1kARaXi6pStvR4OVmj7OYeAYjzaFchn7nz2CSae0M4IluiYQ01e"
            "QAywbfRo9DpKSmDM/DnPZWJnD/woLhaaaCrCxSSEaFsvGOHFhLd3Rknw1v0jADMILUtJoGOp4BpqKqyMz0CY3kpKL0jfR3"
            "ykTf/ge9wWVE0Alr7wRIkGCIURkhslGHqSyFRGoTqIXaxU+oPbwlw/0w/nYO7qQ6bTANOWye/wgw4h/NmJ6vU7wnZTXwRE"
            "f1r6MF72++bE/fMk19LfVb8jN/qrUqAUXTc8gBAUxL5pgy8+oT/JnI2BkVrrLS4ilxEXP9Ahm+6GDUYXV4fBpqpZwdkzQ/"
            "5Gw="
        ),
        "x-amz-content-sha256": "UNSIGNED-PAYLOAD",
        "X-Custom-Header": "value",
    }
    assert requests_mock.last_request.headers["User-Agent"] == _user_agent()
    assert requests_mock.last_request.json()["provider"] == "s3"


def test_s3v4_rest_signer_replaces_existing_headers(requests_mock: Mocker) -> None:
    requests_mock.post(
        f"{TEST_URI}/v1/aws/s3/sign",
        json={
            "uri": "https://bucket/metadata/file.avro",
            "headers": {
                "Authorization": ["AWS4-HMAC-SHA256 Credential=..., SignedHeaders=..., Signature=..."],
                "x-amz-content-sha256": ["UNSIGNED-PAYLOAD"],
                "User-Agent": ["Botocore/1.27.59"],
            },
            "extensions": {},
        },
        status_code=200,
    )

    request = AWSRequest(
        method="PUT",
        url="https://bucket/metadata/file.avro",
        headers={
            "User-Agent": "Botocore/1.27.59",
            "X-Amz-Content-SHA256": "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
        },
        data=b"",
        params={},
        auth_path="/metadata/file.avro",
    )
    request.context = {"client_region": "us-west-2"}

    signer = S3V4RestSigner(properties={"token": "abc", "uri": TEST_URI, "rest.remote-signing.endpoint": "v1/aws/s3/sign"})
    signer(request)

    assert request.headers.get_all("x-amz-content-sha256") == ["UNSIGNED-PAYLOAD"]
    assert request.headers.get_all("User-Agent") == ["Botocore/1.27.59"]
    assert len(request.headers.get_all("Authorization")) == 1


@pytest.mark.s3
def test_s3v4_rest_signer_write_read_delete(request: pytest.FixtureRequest, requests_mock: Mocker) -> None:
    """Test writing, reading, and deleting an S3 file through a REST signing service"""
    credentials = Credentials(request.config.getoption("--s3.access-key-id"), request.config.getoption("--s3.secret-access-key"))

    def sign(signer_request: Any, _: Any) -> dict[str, Any]:
        signer_body = signer_request.json()
        aws_request = AWSRequest(
            method=signer_body["method"],
            url=signer_body["uri"],
            headers={key: values[0] for key, values in signer_body["headers"].items()},
        )
        # Upload bodies are not forwarded for signing, so leave the payload unsigned
        aws_request.context["client_config"] = Config(s3={"payload_signing_enabled": False})
        S3SigV4Auth(credentials, "s3", signer_body["region"]).add_auth(aws_request)
        signed_headers = ("Authorization", "X-Amz-Content-SHA256", "X-Amz-Date")
        return {"uri": signer_body["uri"], "headers": {key: [aws_request.headers[key]] for key in signed_headers}}

    requests_mock.post(f"{TEST_URI}/v1/aws/s3/sign", json=sign)
    fileio = FsspecFileIO(
        properties={
            "s3.endpoint": request.config.getoption("--s3.endpoint"),
            "s3.signer": "S3V4RestSigner",
            "uri": TEST_URI,
            "rest.remote-signing.endpoint": "v1/aws/s3/sign",
        }
    )
    filename = str(uuid.uuid4())
    location = f"s3://warehouse/{filename}"

    with fileio.new_output(location).create() as f:
        f.write(b"foo")
    assert fileio.new_input(location).open().read() == b"foo"
    fileio.delete(location)
    assert not fileio.new_input(location).exists()

    signer_bodies = [signer_request.json() for signer_request in requests_mock.request_history]
    request_bodies = [signer_body["body"] for signer_body in signer_bodies if "body" in signer_body]
    assert len(request_bodies) == 1
    assert f"<Key>{filename}</Key>" in request_bodies[0]


def test_s3v4_rest_signer_endpoint(requests_mock: Mocker) -> None:
    new_uri = "https://other-bucket/metadata/snap-8048355899640248710-1-a5c8ea2d-aa1f-48e8-89f4-1fa69db8c742.avro"
    endpoint = "v1/main/s3-sign/foo.bar?e=e&b=b&k=k=k&s=s&w=w"
    requests_mock.post(
        f"{TEST_URI}/{endpoint}",
        json={
            "uri": new_uri,
            "headers": {
                "Authorization": [
                    "AWS4-HMAC-SHA256 Credential=ASIAQPRZZYGHUT57DL3I/20221017/us-west-2/s3/aws4_request, "
                    "SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-security-token, "
                    "Signature=430582a17d61ab02c272896fa59195f277af4bdf2121c441685e589f044bbe02"
                ],
                "Host": ["bucket.s3.us-west-2.amazonaws.com"],
                "User-Agent": ["Botocore/1.27.59 Python/3.10.7 Darwin/21.5.0"],
                "x-amz-content-sha256": ["UNSIGNED-PAYLOAD"],
                "X-Amz-Date": ["20221017T102940Z"],
                "X-Amz-Security-Token": [
                    "YQoJb3JpZ2luX2VjEDoaCXVzLXdlc3QtMiJGMEQCID/fFxZP5oaEgQmcwP6XhZa0xSq9lmLSx8ffaWbySfUPAiAesa7sjd/WV4uwRTO0S03y/MWVtgpH+/NyZQ4bZgLVriqrAggTEAEaDDAzMzQwNzIyMjE1OSIMOeFOWhZIurMmAqjsKogCxMCqxX8ZjK0gacAkcDqBCyA7qTSLhdfKQIH/w7WpLBU1km+cRUWWCudan6gZsAq867DBaKEP7qI05DAWr9MChAkgUgyI8/G3Z23ET0gAedf3GsJbakB0F1kklx8jPmj4BPCht9RcTiXiJ5DxTS/cRCcalIQXmPFbaJSqpBusVG2EkWnm1v7VQrNPE2Os2b2P293vpbhwkyCEQiGRVva4Sw9D1sKvqSsK10QCRG+os6dFEOu1kARaXi6pStvR4OVmj7OYeAYjzaFchn7nz2CSae0M4IluiYQ01eQAywbfRo9DpKSmDM/DnPZWJnD/woLhaaaCrCxSSEaFsvGOHFhLd3Rknw1v0jADMILUtJoGOp4BpqKqyMz0CY3kpKL0jfR3ykTf/ge9wWVE0Alr7wRIkGCIURkhslGHqSyFRGoTqIXaxU+oPbwlw/0w/nYO7qQ6bTANOWye/wgw4h/NmJ6vU7wnZTXwREf1r6MF72++bE/fMk19LfVb8jN/qrUqAUXTc8gBAUxL5pgy8+oT/JnI2BkVrrLS4ilxEXP9Ahm+6GDUYXV4fBpqpZwdkzQ/5Gw="
                ],
            },
            "extensions": {},
        },
        status_code=200,
    )

    request = AWSRequest(
        method="HEAD",
        url="https://bucket/metadata/snap-8048355899640248710-1-a5c8ea2d-aa1f-48e8-89f4-1fa69db8c742.avro",
        headers={"User-Agent": "Botocore/1.27.59 Python/3.10.7 Darwin/21.5.0"},
        data=b"",
        params={},
        auth_path="/metadata/snap-8048355899640248710-1-a5c8ea2d-aa1f-48e8-89f4-1fa69db8c742.avro",
    )
    request.context = {
        "client_region": "us-west-2",
        "has_streaming_input": False,
        "auth_type": None,
        "signing": {"bucket": "bucket"},
        "retries": {"attempt": 1, "invocation-id": "75d143fb-0219-439b-872c-18213d1c8d54"},
    }

    signer = S3V4RestSigner(properties={"token": "abc", "uri": TEST_URI, "rest.remote-signing.endpoint": endpoint})
    signer(request)

    assert request.url == new_uri
    assert dict(request.headers) == {
        "Authorization": (
            "AWS4-HMAC-SHA256 Credential=ASIAQPRZZYGHUT57DL3I/20221017/us-west-2/s3/aws4_request, "
            "SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-security-token, "
            "Signature=430582a17d61ab02c272896fa59195f277af4bdf2121c441685e589f044bbe02"
        ),
        "Host": "bucket.s3.us-west-2.amazonaws.com",
        "User-Agent": "Botocore/1.27.59 Python/3.10.7 Darwin/21.5.0",
        "X-Amz-Date": "20221017T102940Z",
        "X-Amz-Security-Token": (
            "YQoJb3JpZ2luX2VjEDoaCXVzLXdlc3QtMiJGMEQCID/fFxZP5oaEgQmcwP6XhZa0xSq9lmLSx8ffaWbySfUPAiAesa7sjd"
            "/WV4uwRTO0S03y/MWVtgpH+/NyZQ4bZgLVriqrAggTEAEaDDAzMzQwNzIyMjE1OSIMOeFOWhZIurMmAqjsKogCxMCqxX8Z"
            "jK0gacAkcDqBCyA7qTSLhdfKQIH/w7WpLBU1km+cRUWWCudan6gZsAq867DBaKEP7qI05DAWr9MChAkgUgyI8/G3Z23ET0"
            "gAedf3GsJbakB0F1kklx8jPmj4BPCht9RcTiXiJ5DxTS/cRCcalIQXmPFbaJSqpBusVG2EkWnm1v7VQrNPE2Os2b2P293v"
            "pbhwkyCEQiGRVva4Sw9D1sKvqSsK10QCRG+os6dFEOu1kARaXi6pStvR4OVmj7OYeAYjzaFchn7nz2CSae0M4IluiYQ01e"
            "QAywbfRo9DpKSmDM/DnPZWJnD/woLhaaaCrCxSSEaFsvGOHFhLd3Rknw1v0jADMILUtJoGOp4BpqKqyMz0CY3kpKL0jfR3"
            "ykTf/ge9wWVE0Alr7wRIkGCIURkhslGHqSyFRGoTqIXaxU+oPbwlw/0w/nYO7qQ6bTANOWye/wgw4h/NmJ6vU7wnZTXwRE"
            "f1r6MF72++bE/fMk19LfVb8jN/qrUqAUXTc8gBAUxL5pgy8+oT/JnI2BkVrrLS4ilxEXP9Ahm+6GDUYXV4fBpqpZwdkzQ/"
            "5Gw="
        ),
        "x-amz-content-sha256": "UNSIGNED-PAYLOAD",
    }


def _head_request() -> AWSRequest:
    request = AWSRequest(method="HEAD", url="https://bucket/object", headers={}, data=b"")
    request.context = {"client_region": "us-west-2"}
    return request


def test_s3v4_rest_signer_resolves_the_signing_url(requests_mock: Mocker) -> None:
    requests_mock.post(ANY, json={"uri": "https://bucket/object", "headers": {}})
    deprecated = "Deprecated in 0.13.0, will be removed in 0.14.0. The property"
    remove_uri = "is deprecated. Remove it, so that the signer uses the catalog URI."
    remove_endpoint = "is deprecated. Remove it, so that the signer uses the signing endpoint of the table."
    table_endpoint = "v1/namespaces/db/tables/t/sign"
    cases: list[tuple[Properties, str, list[str]]] = [
        # The signing endpoint of the table, which the REST catalog sets.
        ({"uri": "https://catalog", "rest.remote-signing.endpoint": table_endpoint}, f"https://catalog/{table_endpoint}", []),
        # The deprecated signer.uri replaces the catalog URI, as in the Java implementation.
        (
            {"uri": "https://catalog", "signer.uri": "https://signer", "rest.remote-signing.endpoint": table_endpoint},
            f"https://signer/{table_endpoint}",
            [f"{deprecated} signer.uri {remove_uri}"],
        ),
        # The deprecated signer.endpoint replaces the signing endpoint of the table.
        (
            {"uri": "https://catalog", "signer.endpoint": "v1/sign", "rest.remote-signing.endpoint": table_endpoint},
            "https://catalog/v1/sign",
            [f"{deprecated} signer.endpoint {remove_endpoint}"],
        ),
        # The s3.signer.* properties take precedence over the signer.* properties.
        (
            {
                "uri": "https://catalog",
                "signer.uri": "https://signer",
                "signer.endpoint": "v1/sign",
                "s3.signer.uri": "https://legacy-signer",
                "s3.signer.endpoint": "v1/legacy/sign",
            },
            "https://legacy-signer/v1/legacy/sign",
            [f"{deprecated} s3.signer.uri {remove_uri}", f"{deprecated} s3.signer.endpoint {remove_endpoint}"],
        ),
        # No endpoint properties. The signer uses the deprecated default endpoint.
        (
            {"uri": "https://catalog"},
            "https://catalog/v1/aws/s3/sign",
            [
                "Deprecated in 0.13.0, will be removed in 0.14.0. "
                "The S3 signer endpoint is not set, so the signer uses the deprecated default v1/aws/s3/sign."
            ],
        ),
        # An absolute endpoint does not use the base URI.
        (
            {"uri": "https://catalog", "signer.endpoint": "https://signer/v1/sign"},
            "https://signer/v1/sign",
            [f"{deprecated} signer.endpoint {remove_endpoint}"],
        ),
        # One slash joins the base URI and the endpoint path.
        (
            {"uri": "https://catalog/", "rest.remote-signing.endpoint": f"/{table_endpoint}"},
            f"https://catalog/{table_endpoint}",
            [],
        ),
    ]

    for properties, expected_url, expected_warnings in cases:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            signer = S3V4RestSigner(properties=properties)
        assert [str(warning.message) for warning in caught] == expected_warnings

        signer(_head_request())
        assert requests_mock.last_request.url == expected_url


def test_s3v4_rest_signer_requires_a_uri() -> None:
    with pytest.raises(ValueError, match=r"^S3 signer service URI is required\. Set uri\.$"):
        S3V4RestSigner(properties={"rest.remote-signing.endpoint": "v1/aws/s3/sign"})


def test_s3v4_rest_signer_sends_the_remote_signing_config(requests_mock: Mocker) -> None:
    requests_mock.post(f"{TEST_URI}/v1/aws/s3/sign", json={"uri": "https://bucket/object", "headers": {}})
    config = RemoteSigningConfig(properties={"key": "value"}, headers={"X-Custom-Header": ["a", "b"]})
    signer = S3V4RestSigner(
        properties={
            "uri": TEST_URI,
            "rest.remote-signing.endpoint": "v1/aws/s3/sign",
            "rest.remote-signing.config": config.model_dump_json(),
            "header.X-Custom-Header": "from-catalog-properties",
        }
    )

    signer(_head_request())

    # The headers from the remote signing config take precedence over the header.* properties.
    assert requests_mock.last_request.headers["X-Custom-Header"] == "a, b"
    assert requests_mock.last_request.json()["properties"] == {"key": "value"}


def test_s3v4_rest_signer_uses_the_ssl_settings(requests_mock: Mocker, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("REQUESTS_CA_BUNDLE", raising=False)
    monkeypatch.delenv("CURL_CA_BUNDLE", raising=False)
    requests_mock.post(f"{TEST_URI}/v1/aws/s3/sign", json={"uri": "https://bucket/object", "headers": {}})
    signer = S3V4RestSigner(
        properties={
            "uri": TEST_URI,
            "rest.remote-signing.endpoint": "v1/aws/s3/sign",
            "ssl": {"cabundle": "/ca.pem", "client": {"cert": "/cert.pem", "key": "/key.pem"}},
        }
    )

    signer(_head_request())

    assert requests_mock.last_request.verify == "/ca.pem"
    assert requests_mock.last_request.cert == ("/cert.pem", "/key.pem")


def test_s3v4_rest_signer_rejects_a_non_dict_ssl() -> None:
    with pytest.raises(ValueError, match=r"^`ssl` must be a mapping, got: str$"):
        S3V4RestSigner(properties={"uri": TEST_URI, "rest.remote-signing.endpoint": "v1/aws/s3/sign", "ssl": "/ca.pem"})


def test_s3v4_rest_signer_forbidden(requests_mock: Mocker) -> None:
    requests_mock.post(
        f"{TEST_URI}/v1/aws/s3/sign",
        json={
            "method": "HEAD",
            "region": "us-west-2",
            "uri": "https://bucket/metadata/snap-8048355899640248710-1-a5c8ea2d-aa1f-48e8-89f4-1fa69db8c742.avro",
            "headers": {"User-Agent": ["Botocore/1.27.59 Python/3.10.7 Darwin/21.5.0"]},
        },
        status_code=401,
    )

    request = AWSRequest(
        method="HEAD",
        url="https://bucket/metadata/snap-8048355899640248710-1-a5c8ea2d-aa1f-48e8-89f4-1fa69db8c742.avro",
        headers={"User-Agent": "Botocore/1.27.59 Python/3.10.7 Darwin/21.5.0"},
        data=b"",
        params={},
        auth_path="/metadata/snap-8048355899640248710-1-a5c8ea2d-aa1f-48e8-89f4-1fa69db8c742.avro",
    )
    request.context = {
        "client_region": "us-west-2",
        "has_streaming_input": False,
        "auth_type": None,
        "signing": {"bucket": "bucket"},
        "retries": {"attempt": 1, "invocation-id": "75d143fb-0219-439b-872c-18213d1c8d54"},
    }

    signer = S3V4RestSigner(properties={"token": "abc", "uri": TEST_URI, "rest.remote-signing.endpoint": "v1/aws/s3/sign"})
    with pytest.raises(SignError) as exc_info:
        signer(request)

    assert (
        "Failed to sign request 401: {'method': 'HEAD', 'region': 'us-west-2', "
        "'uri': 'https://bucket/metadata/snap-8048355899640248710-1-a5c8ea2d-aa1f-48e8-89f4-1fa69db8c742.avro', "
        "'headers': {'User-Agent': ['Botocore/1.27.59 Python/3.10.7 Darwin/21.5.0']}, 'provider': 's3'}" in str(exc_info.value)
    )


def test_s3v4_rest_signer_uses_auth_manager(requests_mock: Mocker) -> None:
    new_uri = "https://bucket/metadata/snap-signed.avro"
    requests_mock.post(
        f"{TEST_URI}/v1/aws/s3/sign",
        json={
            "uri": new_uri,
            "headers": {
                "Authorization": ["AWS4-HMAC-SHA256 Credential=ASIA.../s3/aws4_request, SignedHeaders=host, Signature=abc"],
                "Host": ["bucket.s3.us-west-2.amazonaws.com"],
            },
            "extensions": {},
        },
        status_code=200,
    )

    request = AWSRequest(
        method="HEAD",
        url="https://bucket/metadata/snap-foo.avro",
        headers={"User-Agent": "Botocore/1.27.59 Python/3.10.7 Darwin/21.5.0"},
        data=b"",
        params={},
        auth_path="/metadata/snap-foo.avro",
    )
    request.context = {
        "client_region": "us-west-2",
        "has_streaming_input": False,
        "auth_type": None,
        "signing": {"bucket": "bucket"},
        "retries": {"attempt": 1, "invocation-id": "75d143fb-0219-439b-872c-18213d1c8d54"},
    }

    class DummyAuthManager:
        def __init__(self) -> None:
            self.calls = 0

        def auth_header(self) -> str:
            self.calls += 1
            return "Bearer via-manager"

    auth_manager = DummyAuthManager()

    signer = S3V4RestSigner(
        properties={AUTH_MANAGER: auth_manager, "uri": TEST_URI, "rest.remote-signing.endpoint": "v1/aws/s3/sign"}
    )
    signer(request)

    assert auth_manager.calls == 1
    assert requests_mock.last_request is not None
    assert requests_mock.last_request.headers["Authorization"] == "Bearer via-manager"
    assert request.url == new_uri
