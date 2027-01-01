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
"""FileIO implementation for reading and writing table files that uses pyarrow.fs.

This file contains a FileIO implementation that relies on the filesystem interface provided
by PyArrow. It relies on PyArrow's `from_uri` method that infers the correct filesystem
type to use. Theoretically, this allows the supported storage types to grow naturally
with the pyarrow library.
"""

from __future__ import annotations

import builtins
import fnmatch
import functools
import importlib
import itertools
import json
import logging
import math
import operator
import os
import re
import uuid
import warnings
from abc import ABC, abstractmethod
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
from decimal import Decimal
from enum import Enum
from functools import lru_cache, singledispatch
from importlib import import_module
from typing import (
    IO,
    TYPE_CHECKING,
    Any,
    Generic,
    TypeVar,
    cast,
    overload,
)
from urllib.parse import quote, urlencode, urlparse

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.lib
import pyarrow.parquet as pq
from pyarrow import ChunkedArray
from pyarrow._s3fs import S3RetryStrategy
from pyarrow.fs import (
    FileInfo,
    FileSystem,
    FileType,
    LocalFileSystem,
)
from typing_extensions import override

from pyiceberg.conversions import to_bytes
from pyiceberg.encryption.key_metadata import StandardKeyMetadata
from pyiceberg.encryption.manager import _new_data_file_key_metadata
from pyiceberg.exceptions import ResolveError
from pyiceberg.expressions import AlwaysTrue, BooleanExpression, BoundTerm
from pyiceberg.expressions.literals import Literal
from pyiceberg.expressions.visitors import (
    BoundBooleanExpressionVisitor,
    _is_string_binary_change,
    bind,
    extract_field_ids,
    resolve_missing_columns,
    rewrite_not,
)
from pyiceberg.expressions.visitors import visit as boolean_expression_visit
from pyiceberg.io import (
    ADLS_ACCOUNT_KEY,
    ADLS_ACCOUNT_NAME,
    ADLS_BLOB_STORAGE_AUTHORITY,
    ADLS_BLOB_STORAGE_SCHEME,
    ADLS_CLIENT_ID,
    ADLS_CLIENT_SECRET,
    ADLS_DFS_STORAGE_AUTHORITY,
    ADLS_DFS_STORAGE_SCHEME,
    ADLS_SAS_TOKEN,
    ADLS_SHARED_KEY_ACCOUNT_KEY,
    ADLS_SHARED_KEY_ACCOUNT_NAME,
    ADLS_TENANT_ID,
    AWS_ACCESS_KEY_ID,
    AWS_ASSUME_ROLE_ARN,
    AWS_ASSUME_ROLE_SESSION_NAME,
    AWS_REGION,
    AWS_ROLE_ARN,
    AWS_ROLE_SESSION_NAME,
    AWS_SECRET_ACCESS_KEY,
    AWS_SESSION_TOKEN,
    GCS_DEFAULT_LOCATION,
    GCS_SERVICE_HOST,
    GCS_TOKEN,
    GCS_TOKEN_EXPIRES_AT_MS,
    HDFS_HOST,
    HDFS_KERB_TICKET,
    HDFS_PORT,
    HDFS_USER,
    S3_ACCESS_KEY_ID,
    S3_ALLOW_DELAYED_OPEN,
    S3_ANONYMOUS,
    S3_CONNECT_TIMEOUT,
    S3_ENDPOINT,
    S3_FORCE_VIRTUAL_ADDRESSING,
    S3_PROXY_URI,
    S3_REGION,
    S3_REQUEST_TIMEOUT,
    S3_RESOLVE_REGION,
    S3_RETRY_STRATEGY_IMPL,
    S3_ROLE_ARN,
    S3_ROLE_SESSION_NAME,
    S3_SECRET_ACCESS_KEY,
    S3_SESSION_TOKEN,
    S3_SSE_TYPE,
    S3_SSL_CA_CERT,
    FileIO,
    InputFile,
    InputStream,
    OutputFile,
    OutputStream,
    _is_local_path,
    _resolve_s3_properties,
)
from pyiceberg.io.fileformat import DataFileStatistics as DataFileStatistics
from pyiceberg.io.fileformat import FileFormatFactory, FileFormatModel, FileFormatWriter
from pyiceberg.manifest import (
    DataFile,
    DataFileContent,
    FileFormat,
)
from pyiceberg.partitioning import PartitionFieldValue, PartitionKey, PartitionSpec
from pyiceberg.schema import (
    PartnerAccessor,
    PreOrderSchemaVisitor,
    Schema,
    SchemaVisitorPerPrimitiveType,
    SchemaWithPartnerVisitor,
    _check_schema_compatible,
    _DuplicateFieldIdError,
    build_position_accessors,
    index_by_id,
    pre_order_visit,
    promote,
    prune_columns,
    sanitize_column_names,
    visit,
    visit_with_partner,
)
from pyiceberg.table import DOWNCAST_NS_TIMESTAMP_TO_US_ON_WRITE, TableProperties
from pyiceberg.table.deletion_vector import read_deletion_vectors
from pyiceberg.table.locations import load_location_provider
from pyiceberg.table.metadata import TableMetadata
from pyiceberg.table.metadata_columns import LAST_UPDATED_SEQUENCE_NUMBER, ROW_ID
from pyiceberg.table.name_mapping import NameMapping, apply_name_mapping
from pyiceberg.table.sorting import SortOrder
from pyiceberg.transforms import IdentityTransform, TruncateTransform, VoidTransform
from pyiceberg.typedef import EMPTY_DICT, Properties, Record, TableVersion
from pyiceberg.types import (
    DEFAULT_GEOMETRY_CRS,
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
    PrimitiveType,
    StringType,
    StructType,
    TimestampNanoType,
    TimestampType,
    TimestamptzNanoType,
    TimestamptzType,
    TimeType,
    UnknownType,
    UUIDType,
    strtobool,
)
from pyiceberg.utils.concurrent import ExecutorFactory
from pyiceberg.utils.config import Config
from pyiceberg.utils.datetime import millis_to_datetime
from pyiceberg.utils.decimal import unscaled_to_decimal
from pyiceberg.utils.deprecated import deprecated
from pyiceberg.utils.properties import get_first_property_value, property_as_bool, property_as_int
from pyiceberg.utils.singleton import Singleton
from pyiceberg.utils.truncate import truncate_upper_bound_binary_string, truncate_upper_bound_text_string

if TYPE_CHECKING:
    from pyiceberg.table import FileScanTask, WriteTask

logger = logging.getLogger(__name__)

ONE_MEGABYTE = 1024 * 1024
BUFFER_SIZE = "buffer-size"
ICEBERG_SCHEMA = b"iceberg.schema"
# The PARQUET: in front means that it is Parquet specific, in this case the field_id
PYARROW_PARQUET_FIELD_ID_KEY = b"PARQUET:field_id"
# ORC field ID key for Iceberg field IDs in ORC metadata
ORC_FIELD_ID_KEY = b"iceberg.id"
ORC_FIELD_REQUIRED_KEY = b"iceberg.required"
PYARROW_FIELD_DOC_KEY = b"doc"
LIST_ELEMENT_NAME = "element"
MAP_KEY_NAME = "key"
MAP_VALUE_NAME = "value"
# Temporary column that tracks the position of each row in its file while rows are filtered
_POSITION_COLUMN = "__iceberg_file_position"
DOC = "doc"
UTC_ALIASES = {"UTC", "+00:00", "Etc/UTC", "Z"}
ADLS_SCHEMES = frozenset({"abfs", "abfss", "wasb", "wasbs"})

T = TypeVar("T")


@lru_cache
def _cached_resolve_s3_region(bucket: str) -> str | None:
    from pyarrow.fs import resolve_s3_region

    try:
        return resolve_s3_region(bucket=bucket)
    except (OSError, TypeError):
        logger.warning("Unable to resolve region for bucket %s", bucket)
        return None


def _import_retry_strategy(impl: str) -> S3RetryStrategy | None:
    try:
        path_parts = impl.split(".")
        if len(path_parts) < 2:
            raise ValueError(f"retry-strategy-impl should be full path (module.CustomS3RetryStrategy), got: {impl}")
        module_name, class_name = ".".join(path_parts[:-1]), path_parts[-1]
        module = importlib.import_module(module_name)
        class_ = getattr(module, class_name)
        if not (isinstance(class_, type) and issubclass(class_, S3RetryStrategy)):
            raise ValueError(f"retry-strategy-impl should be a subclass of S3RetryStrategy, got: {impl}")
        return class_()
    except (ModuleNotFoundError, AttributeError):
        warnings.warn(f"Could not initialize S3 retry strategy: {impl}", stacklevel=2)
        return None


class UnsupportedPyArrowTypeException(Exception):
    """Cannot convert PyArrow type to corresponding Iceberg type."""

    def __init__(self, field: pa.Field, *args: Any):
        self.field = field
        super().__init__(*args)


class PyArrowLocalFileSystem(LocalFileSystem):
    def open_output_stream(self, path: str, *args: Any, **kwargs: Any) -> pyarrow.NativeFile:
        # In LocalFileSystem, parent directories must be first created before opening an output stream
        self.create_dir(os.path.dirname(path), recursive=True)
        return super().open_output_stream(path, *args, **kwargs)


class PyArrowFile(InputFile, OutputFile):
    """A combined InputFile and OutputFile implementation using pyarrow filesystem.

    This class generates pyarrow.lib.NativeFile instances.

    Args:
        location (str): A URI or a path to a local file.

    Attributes:
        location(str): The URI or path to a local file for a PyArrowFile instance.

    Examples:
        >>> from pyiceberg.io.pyarrow import PyArrowFile
        >>> # input_file = PyArrowFile("s3://foo/bar.txt")
        >>> # Read the contents of the PyArrowFile instance
        >>> # Make sure that you have permissions to read/write
        >>> # file_content = input_file.open().read()

        >>> # output_file = PyArrowFile("s3://baz/qux.txt")
        >>> # Write bytes to a file
        >>> # Make sure that you have permissions to read/write
        >>> # output_file.create().write(b'foobytes')
    """

    _filesystem: FileSystem
    _path: str
    _buffer_size: int

    def __init__(self, location: str, path: str, fs: FileSystem, buffer_size: int = ONE_MEGABYTE):
        self._filesystem = fs
        self._path = path
        self._buffer_size = buffer_size
        super().__init__(location=location)

    def _file_info(self) -> FileInfo:
        """Retrieve a pyarrow.fs.FileInfo object for the location.

        Raises:
            PermissionError: If the file at self.location cannot be accessed due to a permission error such as
                an AWS error code 15.
        """
        try:
            file_info = self._filesystem.get_file_info(self._path)
        except OSError as e:
            if e.errno == 13 or "AWS Error [code 15]" in str(e):
                raise PermissionError(f"Cannot get file info, access denied: {self.location}") from e
            raise  # pragma: no cover - If some other kind of OSError, raise the raw error

        if file_info.type == FileType.NotFound:
            raise FileNotFoundError(f"Cannot get file info, file not found: {self.location}")
        return file_info

    @override
    def __len__(self) -> int:
        """Return the total length of the file, in bytes."""
        file_info = self._file_info()
        if file_info.size is None:
            raise ValueError(f"Cannot determine length of {self.location}")
        return file_info.size

    @override
    def exists(self) -> bool:
        """Check whether the location exists."""
        try:
            self._file_info()  # raises FileNotFoundError if it does not exist
            return True
        except FileNotFoundError:
            return False

    @override
    def open(self, seekable: bool = True) -> InputStream:
        """Open the location using a PyArrow FileSystem inferred from the location.

        Args:
            seekable: If the stream should support seek, or if it is consumed sequential.

        Returns:
            pyarrow.lib.NativeFile: A NativeFile instance for the file located at `self.location`.

        Raises:
            FileNotFoundError: If the file at self.location does not exist.
            PermissionError: If the file at self.location cannot be accessed due to a permission error such as
                an AWS error code 15.
        """
        try:
            if seekable:
                input_file = self._filesystem.open_input_file(self._path)
            else:
                input_file = self._filesystem.open_input_stream(self._path, buffer_size=self._buffer_size)
        except (FileNotFoundError, PermissionError):
            raise
        except OSError as e:
            if e.errno == 2 or "Path does not exist" in str(e):
                raise FileNotFoundError(f"Cannot open file, does not exist: {self.location}") from e
            if e.errno == 13 or "AWS Error [code 15]" in str(e):
                raise PermissionError(f"Cannot open file, access denied: {self.location}") from e
            raise  # pragma: no cover - If some other kind of OSError, raise the raw error
        return input_file

    @override
    def create(self, overwrite: bool = False) -> OutputStream:
        """Create a writable pyarrow.lib.NativeFile for this PyArrowFile's location.

        Args:
            overwrite (bool): Whether to overwrite the file if it already exists.

        Returns:
            pyarrow.lib.NativeFile: A NativeFile instance for the file located at self.location.

        Raises:
            FileExistsError: If the file already exists at `self.location` and `overwrite` is False.

        Note:
            This retrieves a pyarrow NativeFile by opening an output stream. If overwrite is set to False,
            a check is first performed to verify that the file does not exist. This is not thread-safe and
            a possibility does exist that the file can be created by a concurrent process after the existence
            check yet before the output stream is created. In such a case, the default pyarrow behavior will
            truncate the contents of the existing file when opening the output stream.
        """
        try:
            if not overwrite and self.exists() is True:
                raise FileExistsError(f"Cannot create file, already exists: {self.location}")
            output_file = self._filesystem.open_output_stream(self._path, buffer_size=self._buffer_size)
        except PermissionError:
            raise
        except OSError as e:
            if e.errno == 13 or "AWS Error [code 15]" in str(e):
                raise PermissionError(f"Cannot create file, access denied: {self.location}") from e
            raise  # pragma: no cover - If some other kind of OSError, raise the raw error
        return output_file

    @override
    def to_input_file(self) -> PyArrowFile:
        """Return a new PyArrowFile for the location of an existing PyArrowFile instance.

        This method is included to abide by the OutputFile abstract base class. Since this implementation uses a single
        PyArrowFile class (as opposed to separate InputFile and OutputFile implementations), this method effectively returns
        a copy of the same instance.
        """
        return self


class PyArrowFileIO(FileIO):
    fs_by_scheme: Callable[[str, str | None], FileSystem]
    _transient_attrs = (*FileIO._transient_attrs, "fs_by_scheme")

    def __init__(self, properties: Properties = EMPTY_DICT):
        if str(properties.get(S3_SSE_TYPE) or "none").lower() != "none":
            logger.warning(
                "%s is only supported by FsspecFileIO; PyArrowFileIO writes objects without server-side encryption.",
                S3_SSE_TYPE,
            )
        super().__init__(properties=_resolve_s3_properties(properties))

    def _init_transient(self) -> None:
        super()._init_transient()
        self.fs_by_scheme = lru_cache(self._initialize_fs)

    @staticmethod
    def parse_location(location: str, properties: Properties = EMPTY_DICT) -> tuple[str, str, str]:
        r"""Return (scheme, netloc, path) for the given location.

        Uses DEFAULT_SCHEME and DEFAULT_NETLOC if scheme/netloc are missing.
        On Windows, paths with drive letters (e.g. 'C:\\...') are treated as
        local file paths rather than URIs.
        """
        if _is_local_path(location):
            default_scheme = properties.get("DEFAULT_SCHEME", "file")
            default_netloc = properties.get("DEFAULT_NETLOC", "")
            return default_scheme, default_netloc, os.path.abspath(location)

        uri = urlparse(location)

        if not uri.scheme:
            default_scheme = properties.get("DEFAULT_SCHEME", "file")
            default_netloc = properties.get("DEFAULT_NETLOC", "")
            return default_scheme, default_netloc, os.path.abspath(location)
        if uri.scheme in ("hdfs", "viewfs"):
            return uri.scheme, uri.netloc, uri.path
        if uri.scheme in ADLS_SCHEMES and uri.username:
            # Azure locations are <container>@<account>.<host>/<path>. The account is
            # configured on the AzureFileSystem itself, which expects paths of the form
            # <container>/<path>, so only the container belongs in the path here.
            return uri.scheme, uri.netloc, f"{uri.username}{uri.path}"
        if uri.scheme == "file" and _is_local_path(uri.path[1:]):
            # On Windows, file:///C:/path parses to /C:/path, which is not a valid path
            return uri.scheme, uri.netloc, uri.path[1:]
        return uri.scheme, uri.netloc, f"{uri.netloc}{uri.path}"

    def _initialize_fs(self, scheme: str, netloc: str | None = None) -> FileSystem:
        """Initialize FileSystem for different scheme."""
        if scheme == "oss":
            return self._initialize_oss_fs()

        if scheme in {"s3", "s3a", "s3n", "cos", "cosn"}:
            return self._initialize_s3_fs(netloc)

        if scheme in {"hdfs", "viewfs"}:
            return self._initialize_hdfs_fs(scheme, netloc)

        if scheme in {"gs", "gcs"}:
            return self._initialize_gcs_fs()

        if scheme in ADLS_SCHEMES:
            return self._initialize_azure_fs(netloc)

        if scheme == "file":
            return self._initialize_local_fs()

        raise ValueError(f"Unrecognized filesystem type in URI: {scheme}")

    def _set_tls_ca_file_path(self, client_kwargs: dict[str, Any]) -> None:
        if tls_ca_file_path := self.properties.get(S3_SSL_CA_CERT):
            min_pyarrow_version_supporting_tls_ca_file_path = (21, 0)
            if tuple(map(int, pa.__version__.split(".")[:2])) < min_pyarrow_version_supporting_tls_ca_file_path:
                raise ImportError(
                    "pyarrow version >= 21.0.0 required for S3FileSystem tls_ca_file_path support, "
                    f"but found version {pa.__version__}."
                )
            client_kwargs["tls_ca_file_path"] = tls_ca_file_path

    def _set_allow_delayed_open(self, client_kwargs: dict[str, Any]) -> None:
        if self.properties.get(S3_ALLOW_DELAYED_OPEN) is not None:
            min_pyarrow_version_supporting_allow_delayed_open = (21, 0)
            if tuple(map(int, pa.__version__.split(".")[:2])) < min_pyarrow_version_supporting_allow_delayed_open:
                raise ImportError(
                    "pyarrow version >= 21.0.0 required for S3FileSystem allow_delayed_open support, "
                    f"but found version {pa.__version__}."
                )
            client_kwargs["allow_delayed_open"] = property_as_bool(self.properties, S3_ALLOW_DELAYED_OPEN, False)

    def _initialize_oss_fs(self) -> FileSystem:
        from pyarrow.fs import S3FileSystem

        client_kwargs: dict[str, Any] = {
            "endpoint_override": self.properties.get(S3_ENDPOINT),
            "access_key": get_first_property_value(self.properties, S3_ACCESS_KEY_ID, AWS_ACCESS_KEY_ID),
            "secret_key": get_first_property_value(self.properties, S3_SECRET_ACCESS_KEY, AWS_SECRET_ACCESS_KEY),
            "session_token": get_first_property_value(self.properties, S3_SESSION_TOKEN, AWS_SESSION_TOKEN),
            "region": get_first_property_value(self.properties, S3_REGION, AWS_REGION),
            "force_virtual_addressing": property_as_bool(self.properties, S3_FORCE_VIRTUAL_ADDRESSING, True),
        }

        if proxy_uri := self.properties.get(S3_PROXY_URI):
            client_kwargs["proxy_options"] = proxy_uri

        if connect_timeout := self.properties.get(S3_CONNECT_TIMEOUT):
            client_kwargs["connect_timeout"] = float(connect_timeout)

        if request_timeout := self.properties.get(S3_REQUEST_TIMEOUT):
            client_kwargs["request_timeout"] = float(request_timeout)

        if role_arn := get_first_property_value(self.properties, S3_ROLE_ARN, AWS_ASSUME_ROLE_ARN, AWS_ROLE_ARN):
            client_kwargs["role_arn"] = role_arn

        if session_name := get_first_property_value(
            self.properties, S3_ROLE_SESSION_NAME, AWS_ASSUME_ROLE_SESSION_NAME, AWS_ROLE_SESSION_NAME
        ):
            client_kwargs["session_name"] = session_name

        if s3_anonymous := self.properties.get(S3_ANONYMOUS):
            client_kwargs["anonymous"] = strtobool(s3_anonymous)

        self._set_tls_ca_file_path(client_kwargs)
        self._set_allow_delayed_open(client_kwargs)

        return S3FileSystem(**client_kwargs)

    def _initialize_s3_fs(self, netloc: str | None) -> FileSystem:
        from pyarrow.fs import S3FileSystem

        provided_region = get_first_property_value(self.properties, S3_REGION, AWS_REGION)

        # Do this when we don't provide the region at all, or when we explicitly enable it
        if provided_region is None or property_as_bool(self.properties, S3_RESOLVE_REGION, False) is True:
            # Resolve region from netloc(bucket), fallback to user-provided region
            # Only supported by buckets hosted by S3
            bucket_region = _cached_resolve_s3_region(bucket=netloc) or provided_region
            if provided_region is not None and bucket_region != provided_region:
                logger.warning(
                    "PyArrow FileIO overriding S3 bucket region for bucket %s: provided region %s, actual region %s",
                    netloc,
                    provided_region,
                    bucket_region,
                )
        else:
            bucket_region = provided_region

        client_kwargs: dict[str, Any] = {
            "endpoint_override": self.properties.get(S3_ENDPOINT),
            "access_key": get_first_property_value(self.properties, S3_ACCESS_KEY_ID, AWS_ACCESS_KEY_ID),
            "secret_key": get_first_property_value(self.properties, S3_SECRET_ACCESS_KEY, AWS_SECRET_ACCESS_KEY),
            "session_token": get_first_property_value(self.properties, S3_SESSION_TOKEN, AWS_SESSION_TOKEN),
            "region": bucket_region,
        }

        if proxy_uri := self.properties.get(S3_PROXY_URI):
            client_kwargs["proxy_options"] = proxy_uri

        if connect_timeout := self.properties.get(S3_CONNECT_TIMEOUT):
            client_kwargs["connect_timeout"] = float(connect_timeout)

        if request_timeout := self.properties.get(S3_REQUEST_TIMEOUT):
            client_kwargs["request_timeout"] = float(request_timeout)

        if role_arn := get_first_property_value(self.properties, S3_ROLE_ARN, AWS_ASSUME_ROLE_ARN, AWS_ROLE_ARN):
            client_kwargs["role_arn"] = role_arn

        if session_name := get_first_property_value(
            self.properties, S3_ROLE_SESSION_NAME, AWS_ASSUME_ROLE_SESSION_NAME, AWS_ROLE_SESSION_NAME
        ):
            client_kwargs["session_name"] = session_name

        if self.properties.get(S3_FORCE_VIRTUAL_ADDRESSING) is not None:
            client_kwargs["force_virtual_addressing"] = property_as_bool(self.properties, S3_FORCE_VIRTUAL_ADDRESSING, False)

        if (retry_strategy_impl := self.properties.get(S3_RETRY_STRATEGY_IMPL)) and (
            retry_instance := _import_retry_strategy(retry_strategy_impl)
        ):
            client_kwargs["retry_strategy"] = retry_instance

        if s3_anonymous := self.properties.get(S3_ANONYMOUS):
            client_kwargs["anonymous"] = strtobool(s3_anonymous)

        self._set_tls_ca_file_path(client_kwargs)
        self._set_allow_delayed_open(client_kwargs)

        return S3FileSystem(**client_kwargs)

    def _initialize_azure_fs(self, netloc: str | None = None) -> FileSystem:
        # https://arrow.apache.org/docs/python/generated/pyarrow.fs.AzureFileSystem.html
        from packaging import version

        min_pyarrow_version_supporting_azure_fs = "20.0.0"
        if version.parse(pyarrow.__version__) < version.parse(min_pyarrow_version_supporting_azure_fs):
            raise ImportError(
                f"pyarrow version >= {min_pyarrow_version_supporting_azure_fs} required for AzureFileSystem support, "
                f"but found version {pyarrow.__version__}."
            )

        from pyarrow.fs import AzureFileSystem

        client_kwargs: dict[str, Any] = {}

        account_name = get_first_property_value(self.properties, ADLS_ACCOUNT_NAME, ADLS_SHARED_KEY_ACCOUNT_NAME)
        if account_name is None and netloc and "@" in netloc:
            account_name = netloc.rpartition("@")[2].split(".")[0] or None

        if account_name:
            client_kwargs["account_name"] = account_name

        if account_key := get_first_property_value(self.properties, ADLS_ACCOUNT_KEY, ADLS_SHARED_KEY_ACCOUNT_KEY):
            client_kwargs["account_key"] = account_key

        if blob_storage_authority := self.properties.get(ADLS_BLOB_STORAGE_AUTHORITY):
            client_kwargs["blob_storage_authority"] = blob_storage_authority

        if dfs_storage_authority := self.properties.get(ADLS_DFS_STORAGE_AUTHORITY):
            client_kwargs["dfs_storage_authority"] = dfs_storage_authority

        if blob_storage_scheme := self.properties.get(ADLS_BLOB_STORAGE_SCHEME):
            client_kwargs["blob_storage_scheme"] = blob_storage_scheme

        if dfs_storage_scheme := self.properties.get(ADLS_DFS_STORAGE_SCHEME):
            client_kwargs["dfs_storage_scheme"] = dfs_storage_scheme

        if sas_token := self.properties.get(ADLS_SAS_TOKEN):
            client_kwargs["sas_token"] = sas_token

        if client_id := self.properties.get(ADLS_CLIENT_ID):
            client_kwargs["client_id"] = client_id
        if client_secret := self.properties.get(ADLS_CLIENT_SECRET):
            client_kwargs["client_secret"] = client_secret
        if tenant_id := self.properties.get(ADLS_TENANT_ID):
            client_kwargs["tenant_id"] = tenant_id

        # Validate that all three are provided together for ClientSecretCredential
        credential_keys = ["client_id", "client_secret", "tenant_id"]
        provided_keys = [key for key in credential_keys if key in client_kwargs]
        if provided_keys and len(provided_keys) != len(credential_keys):
            missing_keys = [key for key in credential_keys if key not in client_kwargs]
            raise ValueError(
                f"client_id, client_secret, and tenant_id must all be provided together "
                f"to use ClientSecretCredential for Azure authentication. "
                f"Provided: {provided_keys}, Missing: {missing_keys}"
            )

        return AzureFileSystem(**client_kwargs)

    def _initialize_hdfs_fs(self, scheme: str, netloc: str | None) -> FileSystem:
        from pyarrow.fs import HadoopFileSystem

        hdfs_kwargs: dict[str, Any] = {}
        if user := self.properties.get(HDFS_USER):
            hdfs_kwargs["user"] = user
        if kerb_ticket := self.properties.get(HDFS_KERB_TICKET):
            hdfs_kwargs["kerb_ticket"] = kerb_ticket
        if netloc:
            query = f"/?{urlencode(hdfs_kwargs, safe='/', quote_via=quote)}" if hdfs_kwargs else ""
            return HadoopFileSystem.from_uri(f"{scheme}://{netloc}{query}")
        if host := self.properties.get(HDFS_HOST):
            hdfs_kwargs["host"] = host
        if port := self.properties.get(HDFS_PORT):
            # port should be an integer type
            hdfs_kwargs["port"] = int(port)

        return HadoopFileSystem(**hdfs_kwargs)

    def _initialize_gcs_fs(self) -> FileSystem:
        from pyarrow.fs import GcsFileSystem

        gcs_kwargs: dict[str, Any] = {}
        if access_token := self.properties.get(GCS_TOKEN):
            gcs_kwargs["access_token"] = access_token
        if expiration := self.properties.get(GCS_TOKEN_EXPIRES_AT_MS):
            gcs_kwargs["credential_token_expiration"] = millis_to_datetime(int(expiration))
        if bucket_location := self.properties.get(GCS_DEFAULT_LOCATION):
            gcs_kwargs["default_bucket_location"] = bucket_location
        if endpoint := self.properties.get(GCS_SERVICE_HOST):
            url_parts = urlparse(endpoint)
            gcs_kwargs["scheme"] = url_parts.scheme
            gcs_kwargs["endpoint_override"] = url_parts.netloc

        return GcsFileSystem(**gcs_kwargs)

    def _initialize_local_fs(self) -> FileSystem:
        return PyArrowLocalFileSystem()

    @override
    def new_input(self, location: str) -> PyArrowFile:
        """Get a PyArrowFile instance to read bytes from the file at the given location.

        Args:
            location (str): A URI or a path to a local file.

        Returns:
            PyArrowFile: A PyArrowFile instance for the given location.
        """
        scheme, netloc, path = self.parse_location(location, self.properties)
        return PyArrowFile(
            fs=self.fs_by_scheme(scheme, netloc),
            location=location,
            path=path,
            buffer_size=int(self.properties.get(BUFFER_SIZE, ONE_MEGABYTE)),
        )

    @override
    def new_output(self, location: str) -> PyArrowFile:
        """Get a PyArrowFile instance to write bytes to the file at the given location.

        Args:
            location (str): A URI or a path to a local file.

        Returns:
            PyArrowFile: A PyArrowFile instance for the given location.
        """
        scheme, netloc, path = self.parse_location(location, self.properties)
        return PyArrowFile(
            fs=self.fs_by_scheme(scheme, netloc),
            location=location,
            path=path,
            buffer_size=int(self.properties.get(BUFFER_SIZE, ONE_MEGABYTE)),
        )

    @override
    def delete(self, location: str | InputFile | OutputFile) -> None:
        """Delete the file at the given location.

        Args:
            location (Union[str, InputFile, OutputFile]): The URI to the file--if an InputFile instance or
                an OutputFile instance is provided, the location attribute for that instance is used as
                the location to delete.

        Raises:
            FileNotFoundError: When the file at the provided location does not exist.
            PermissionError: If the file at the provided location cannot be accessed due to a permission error such as
                an AWS error code 15.
        """
        str_location = location.location if isinstance(location, (InputFile, OutputFile)) else location
        scheme, netloc, path = self.parse_location(str_location, self.properties)
        fs = self.fs_by_scheme(scheme, netloc)

        try:
            fs.delete_file(path)
        except FileNotFoundError:
            raise
        except PermissionError:
            raise
        except OSError as e:
            if e.errno == 2 or "Path does not exist" in str(e):
                raise FileNotFoundError(f"Cannot delete file, does not exist: {location}") from e
            if e.errno == 13 or "AWS Error [code 15]" in str(e):
                raise PermissionError(f"Cannot delete file, access denied: {location}") from e
            raise  # pragma: no cover - If some other kind of OSError, raise the raw error


@overload
def schema_to_pyarrow(
    schema: Schema,
    metadata: dict[bytes, bytes] = EMPTY_DICT,
    include_field_ids: bool = True,
    file_format: FileFormat = FileFormat.PARQUET,
) -> pa.Schema: ...


@overload
def schema_to_pyarrow(
    schema: IcebergType,
    metadata: dict[bytes, bytes] = EMPTY_DICT,
    include_field_ids: bool = True,
    file_format: FileFormat = FileFormat.PARQUET,
) -> pa.DataType: ...


def schema_to_pyarrow(
    schema: Schema | IcebergType,
    metadata: dict[bytes, bytes] = EMPTY_DICT,
    include_field_ids: bool = True,
    file_format: FileFormat = FileFormat.PARQUET,
) -> pa.Schema | pa.DataType:
    return visit(schema, _ConvertToArrowSchema(metadata, include_field_ids, file_format))


# The result type depends on the kind of node that is visited
class _ConvertToArrowSchema(SchemaVisitorPerPrimitiveType[Any]):
    _metadata: dict[bytes, bytes]

    def __init__(
        self, metadata: dict[bytes, bytes] = EMPTY_DICT, include_field_ids: bool = True, file_format: FileFormat | None = None
    ) -> None:
        self._metadata = metadata
        self._include_field_ids = include_field_ids
        self._file_format = file_format

    def schema(self, _: Schema, struct_result: pa.StructType) -> pa.Schema:
        return pa.schema(list(struct_result), metadata=cast(dict[bytes | str, bytes | str], self._metadata))

    def struct(self, _: StructType, field_results: builtins.list[pa.DataType]) -> pa.DataType:
        return pa.struct(cast(Iterable[pa.Field], field_results))

    def field(self, field: NestedField, field_result: pa.DataType) -> pa.Field:
        metadata = {}
        if field.doc is not None:
            metadata[PYARROW_FIELD_DOC_KEY] = field.doc
        if self._include_field_ids:
            # Add field ID based on file format
            if self._file_format == FileFormat.ORC:
                metadata[ORC_FIELD_ID_KEY] = str(field.field_id)
            else:
                # Default to Parquet for backward compatibility
                metadata[PYARROW_PARQUET_FIELD_ID_KEY] = str(field.field_id)
        if self._file_format == FileFormat.ORC:
            metadata[ORC_FIELD_REQUIRED_KEY] = str(field.required).lower()

        return pa.field(
            name=field.name,
            type=field_result,
            nullable=field.optional,
            metadata=metadata,
        )

    def list(self, list_type: ListType, element_result: pa.DataType) -> pa.DataType:
        element_field = self.field(list_type.element_field, element_result)
        return pa.large_list(value_type=element_field)

    def map(self, map_type: MapType, key_result: pa.DataType, value_result: pa.DataType) -> pa.DataType:
        key_field = self.field(map_type.key_field, key_result)
        value_field = self.field(map_type.value_field, value_result)
        return pa.map_(key_type=cast(pa.DataType, key_field), item_type=cast(pa.DataType, value_field))

    def visit_fixed(self, fixed_type: FixedType) -> pa.DataType:
        return pa.binary(len(fixed_type))

    def visit_decimal(self, decimal_type: DecimalType) -> pa.DataType:
        # It looks like decimal{32,64} is not fully implemented:
        # https://github.com/apache/arrow/issues/25483
        # https://github.com/apache/arrow/issues/43956
        # However, if we keep it as 128 in memory, and based on the
        # precision/scale Arrow will map it to INT{32,64}
        # https://github.com/apache/arrow/blob/598938711a8376cbfdceaf5c77ab0fd5057e6c02/cpp/src/parquet/arrow/schema.cc#L380-L392
        return pa.decimal128(decimal_type.precision, decimal_type.scale)

    def visit_boolean(self, _: BooleanType) -> pa.DataType:
        return pa.bool_()

    def visit_integer(self, _: IntegerType) -> pa.DataType:
        return pa.int32()

    def visit_long(self, _: LongType) -> pa.DataType:
        return pa.int64()

    def visit_float(self, _: FloatType) -> pa.DataType:
        # 32-bit IEEE 754 floating point
        return pa.float32()

    def visit_double(self, _: DoubleType) -> pa.DataType:
        # 64-bit IEEE 754 floating point
        return pa.float64()

    def visit_date(self, _: DateType) -> pa.DataType:
        # Date encoded as an int
        return pa.date32()

    def visit_time(self, _: TimeType) -> pa.DataType:
        return pa.time64("us")

    def visit_timestamp(self, _: TimestampType) -> pa.DataType:
        return pa.timestamp(unit="us")

    def visit_timestamp_ns(self, _: TimestampNanoType) -> pa.DataType:
        return pa.timestamp(unit="ns")

    def visit_timestamptz(self, _: TimestamptzType) -> pa.DataType:
        return pa.timestamp(unit="us", tz="UTC")

    def visit_timestamptz_ns(self, _: TimestamptzNanoType) -> pa.DataType:
        return pa.timestamp(unit="ns", tz="UTC")

    def visit_string(self, _: StringType) -> pa.DataType:
        return pa.large_string()

    def visit_uuid(self, _: UUIDType) -> pa.DataType:
        return pa.uuid()

    def visit_unknown(self, _: UnknownType) -> pa.DataType:
        """Type `UnknownType` can be promoted to any primitive type in V3+ tables per the Iceberg spec."""
        return pa.null()

    def visit_binary(self, _: BinaryType) -> pa.DataType:
        return pa.large_binary()

    def visit_geometry(self, geometry_type: GeometryType) -> pa.DataType:
        """Convert geometry type to PyArrow type.

        When geoarrow-types is available, returns a GeoArrow WKB extension type
        with CRS metadata. Otherwise, falls back to large_binary which stores WKB bytes.
        """
        try:
            import geoarrow.types as ga
            from geoarrow.types.type_pyarrow import register_extension_types

            register_extension_types()

            # Iceberg cannot represent a GeoArrow/GeoPandas/GeoParquet None CRS as None,
            # as its default is OGC:CRS84. Instead, we use the SRID:0 string in the
            # Iceberg and Parquet specification examples as the sentinel. This follows
            # the meaning of srid:0 in the GeoParquet 2.0 specification, PostGIS, and
            # GeoPackage, as well as its mapping to the Parquet logical type in arrow-rs
            # and Arrow C++.
            crs = None if geometry_type.crs.lower() == "srid:0" else geometry_type.crs
            return ga.wkb(crs=crs).to_pyarrow()
        except ImportError:
            return pa.large_binary()

    def visit_geography(self, geography_type: GeographyType) -> pa.DataType:
        """Convert geography type to PyArrow type.

        When geoarrow-types is available, returns a GeoArrow WKB extension type
        with CRS and edge type metadata. Otherwise, falls back to large_binary which stores WKB bytes.
        """
        try:
            import geoarrow.types as ga
            from geoarrow.types.type_pyarrow import register_extension_types

            register_extension_types()

            crs = None if geography_type.crs.lower() == "srid:0" else geography_type.crs
            return ga.wkb(crs=crs, edge_type=geography_type.algorithm).to_pyarrow()
        except ImportError:
            return pa.large_binary()


# PyArrow has no comparison kernels for arrow.uuid, so compare the 16 bytes
_UUID_STORAGE_TYPE = pa.binary(16)


def _literal_arrow_type(iceberg_type: IcebergType, values: Iterable[Any]) -> pa.DataType:
    """Return the Arrow type for literals compared with a column of the given type.

    A decimal literal can have more digits than the column, e.g. 1000.00 for decimal(5, 2),
    so the precision is widened to hold every literal. The scale always stays the column's.
    """
    if isinstance(iceberg_type, DecimalType):
        digits = [len(value.as_tuple().digits) for value in values if isinstance(value, Decimal)]
        return pa.decimal128(max([iceberg_type.precision, *digits]), iceberg_type.scale)
    if isinstance(iceberg_type, UUIDType):
        return _UUID_STORAGE_TYPE
    return visit(iceberg_type, _ConvertToArrowSchema())


def _to_arrow_value(value: Any) -> Any:
    # PyArrow builds uuid values from their 16 bytes; older PyArrow releases reject a uuid.UUID
    return value.bytes if isinstance(value, uuid.UUID) else value


def _convert_scalar(value: Any, iceberg_type: IcebergType) -> pa.Scalar:
    if not isinstance(iceberg_type, PrimitiveType):
        raise ValueError(f"Expected primitive type, got: {iceberg_type}")
    return pa.scalar(value=_to_arrow_value(value), type=_literal_arrow_type(iceberg_type, [value]))


def _field_path(schema: Schema, field_id: int) -> tuple[str, ...]:
    # Walk up the parents instead of splitting the full name, since a field name can contain a dot
    path = [schema._lazy_id_to_field[field_id].name]
    parent_id = schema._lazy_id_to_parent.get(field_id)
    while parent_id is not None:
        path.insert(0, schema._lazy_id_to_field[parent_id].name)
        parent_id = schema._lazy_id_to_parent.get(parent_id)
    return tuple(path)


class _ConvertToArrowExpression(BoundBooleanExpressionVisitor[pc.Expression]):
    """Convert Iceberg bound expressions to PyArrow expressions.

    Args:
        schema: Optional Iceberg schema to resolve full field paths for nested fields.
                If not provided, only the field name will be used (not dotted path).
    """

    _schema: Schema | None
    _downcast_ns_types: dict[int, pa.DataType]

    def __init__(self, schema: Schema | None = None, downcast_ns_types: dict[int, pa.DataType] = EMPTY_DICT):
        self._schema = schema
        self._downcast_ns_types = downcast_ns_types

    def _get_field_name(self, term: BoundTerm) -> str | tuple[str, ...]:
        """Get the field name or nested field path for a bound term.

        For nested struct fields, returns a tuple of field names (e.g., ("mazeMetadata", "run_id")).
        For top-level fields, returns just the field name as a string.

        PyArrow requires nested field references as tuples, not dotted strings.
        """
        if self._schema is not None and term.ref().field.field_id in self._schema._lazy_id_to_field:
            path = _field_path(self._schema, term.ref().field.field_id)
            return path if len(path) > 1 else path[0]
        # Fallback to just the field name if schema is not available
        return term.ref().field.name

    def _get_field(self, term: BoundTerm) -> pc.Expression:
        """Get the field holding the values the scan returns.

        A nanosecond file column that the scan downcasts to microseconds is compared after the same downcast, so a
        filter matches the value the scan returns rather than the nanoseconds in the file. A file that holds a narrower
        promoted type is then cast to the table's type.
        """
        field_ref = pc.field(self._get_field_name(term))
        downcast = self._downcast_ns_types.get(term.ref().field.field_id)
        if downcast is not None:
            if pa.types.is_timestamp(downcast):
                field_ref = _floor_ns_timestamp_to_us(field_ref, downcast)
            else:
                # A time of day is never negative, so the plain cast rounds down as the projection does
                field_ref = field_ref.cast(downcast, safe=False)
        table_type = term.ref().field.field_type
        if isinstance(table_type, UUIDType):
            return field_ref.cast(_UUID_STORAGE_TYPE)
        if self._schema is not None:
            try:
                file_type = self._schema.find_type(term.ref().field.field_id)
            except ValueError:
                return field_ref
            if file_type != table_type:
                return field_ref.cast(visit(table_type, _ConvertToArrowSchema()))
        return field_ref

    def visit_in(self, term: BoundTerm, literals: set[Any]) -> pc.Expression:
        pyarrow_literals = pa.array(
            [_to_arrow_value(literal) for literal in literals], type=_literal_arrow_type(term.ref().field.field_type, literals)
        )
        return self._get_field(term).isin(pyarrow_literals)

    def visit_not_in(self, term: BoundTerm, literals: set[Any]) -> pc.Expression:
        pyarrow_literals = pa.array(
            [_to_arrow_value(literal) for literal in literals], type=_literal_arrow_type(term.ref().field.field_type, literals)
        )
        return ~self._get_field(term).isin(pyarrow_literals)

    def visit_is_nan(self, term: BoundTerm) -> pc.Expression:
        ref = pc.field(self._get_field_name(term))
        return cast(pc.Expression, pc.is_nan(ref))

    def visit_not_nan(self, term: BoundTerm) -> pc.Expression:
        ref = pc.field(self._get_field_name(term))
        return cast(pc.Expression, pc.invert(pc.is_nan(ref)))

    def visit_is_null(self, term: BoundTerm) -> pc.Expression:
        return pc.field(self._get_field_name(term)).is_null(nan_is_null=False)

    def visit_not_null(self, term: BoundTerm) -> pc.Expression:
        return cast(pc.Expression, pc.field(self._get_field_name(term)).is_valid())

    def visit_equal(self, term: BoundTerm, literal: Literal[Any]) -> pc.Expression:
        return self._get_field(term) == _convert_scalar(literal.value, term.ref().field.field_type)

    def visit_not_equal(self, term: BoundTerm, literal: Literal[Any]) -> pc.Expression:
        return self._get_field(term) != _convert_scalar(literal.value, term.ref().field.field_type)

    def visit_greater_than_or_equal(self, term: BoundTerm, literal: Literal[Any]) -> pc.Expression:
        return self._get_field(term) >= _convert_scalar(literal.value, term.ref().field.field_type)

    def visit_greater_than(self, term: BoundTerm, literal: Literal[Any]) -> pc.Expression:
        return self._get_field(term) > _convert_scalar(literal.value, term.ref().field.field_type)

    def visit_less_than(self, term: BoundTerm, literal: Literal[Any]) -> pc.Expression:
        return self._get_field(term) < _convert_scalar(literal.value, term.ref().field.field_type)

    def visit_less_than_or_equal(self, term: BoundTerm, literal: Literal[Any]) -> pc.Expression:
        return self._get_field(term) <= _convert_scalar(literal.value, term.ref().field.field_type)

    def _starts_with_input(self, term: BoundTerm) -> pc.Expression:
        # starts_with has no kernel for dictionary-encoded input (https://github.com/apache/arrow/issues/40430), unlike the
        # comparison and is_in kernels, so read the field as the Arrow type of its Iceberg type (large_string or large_binary)
        return pc.field(self._get_field_name(term)).cast(visit(term.ref().field.field_type, _ConvertToArrowSchema()))

    def visit_starts_with(self, term: BoundTerm, literal: Literal[Any]) -> pc.Expression:
        return cast(pc.Expression, pc.starts_with(self._starts_with_input(term), literal.value))

    def visit_not_starts_with(self, term: BoundTerm, literal: Literal[Any]) -> pc.Expression:
        return cast(pc.Expression, pc.invert(pc.starts_with(self._starts_with_input(term), literal.value)))

    def visit_true(self) -> pc.Expression:
        return pc.scalar(True)

    def visit_false(self) -> pc.Expression:
        return pc.scalar(False)

    def visit_not(self, child_result: pc.Expression) -> pc.Expression:
        return ~child_result

    def visit_and(self, left_result: pc.Expression, right_result: pc.Expression) -> pc.Expression:
        return left_result & right_result

    def visit_or(self, left_result: pc.Expression, right_result: pc.Expression) -> pc.Expression:
        return left_result | right_result


def expression_to_pyarrow(
    expr: BooleanExpression, schema: Schema | None = None, downcast_ns_types: dict[int, pa.DataType] = EMPTY_DICT
) -> pc.Expression:
    """Convert an Iceberg boolean expression to a PyArrow expression.

    Args:
        expr: The Iceberg boolean expression to convert.
        schema: Optional Iceberg schema to resolve full field paths for nested fields.
                If provided, nested struct fields will use dotted paths (e.g., "parent.child").
        downcast_ns_types: Optional microsecond Arrow types by field ID for nanosecond timestamp and time file columns
                that the scan downcasts. Comparisons on these fields use the downcast values.

    Returns:
        A PyArrow compute expression.
    """
    return boolean_expression_visit(expr, _ConvertToArrowExpression(schema, downcast_ns_types))


def _downcast_ns_types(file_schema: Schema, physical_schema: pa.Schema) -> dict[int, pa.DataType]:
    """Return the microsecond Arrow type, by field ID, of each nanosecond timestamp or time file column the scan downcasts."""
    downcast: dict[int, pa.DataType] = {}
    for field_id, field in index_by_id(file_schema).items():
        if not isinstance(field.field_type, (TimestampType, TimestamptzType, TimeType)):
            continue
        if field_id not in file_schema._lazy_id_to_field:
            continue
        arrow_type: pa.DataType = pa.struct(list(physical_schema))
        for part in _field_path(file_schema, field_id):
            if not pa.types.is_struct(arrow_type) or arrow_type.get_field_index(part) < 0:
                break
            arrow_type = arrow_type.field(part).type
        else:
            if pa.types.is_timestamp(arrow_type) and arrow_type.unit == "ns":
                downcast[field_id] = pa.timestamp("us", tz=arrow_type.tz)
            elif pa.types.is_time64(arrow_type) and arrow_type.unit == "ns":
                downcast[field_id] = pa.time64("us")
    return downcast


def _expression_to_complementary_pyarrow(expr: BooleanExpression, schema: Schema | None = None) -> pc.Expression:
    """Complementary filter conversion function of expression_to_pyarrow.

    Could not use expression_to_pyarrow(Not(expr)) to achieve this complementary effect because
    ~ in pyarrow.compute.Expression does not handle null: where expr evaluates to null, Not(expr) is null too
    and the row is dropped. Only the rows where expr is true are deleted, so null is read as false.
    Not is rewritten first, as in a scan: for NaN, Not(x > 1) is true but the rewritten x <= 1 is false, and a
    delete must use the same row predicate as a scan.
    """
    return ~pc.coalesce(cast(Any, expression_to_pyarrow(rewrite_not(expr), schema)), cast(Any, pc.scalar(False)))


def _create_arrow_read_format(file_format: FileFormat, key_metadata: bytes | None, **kwargs: Any) -> ds.FileFormat:
    if file_format == FileFormat.PARQUET:
        if key_metadata is not None:
            kwargs["decryption_properties"] = _parquet_decryption_properties(key_metadata)
        return ds.ParquetFileFormat(**kwargs)
    if file_format == FileFormat.ORC:
        # ORC doesn't support pre_buffer and buffer_size parameters
        orc_kwargs = {k: v for k, v in kwargs.items() if k not in ["pre_buffer", "buffer_size"]}
        return ds.OrcFileFormat(**orc_kwargs)
    raise ValueError(f"Unsupported file format: {file_format}")


def _check_encryption_supported(data_file: DataFile) -> None:
    if data_file.key_metadata is not None and data_file.file_format not in (FileFormat.PARQUET, FileFormat.PUFFIN):
        raise ValueError(
            f"Cannot read encrypted {data_file.file_format} file {data_file.file_path}: only Parquet and Puffin are supported"
        )


def _parquet_decryption_properties(key_metadata: bytes) -> pq.FileDecryptionProperties:
    try:
        encryption = import_module("pyarrow.parquet.encryption")
        helper_name = "create_decryption_properties"
        create_decryption_properties = getattr(encryption, helper_name)
    except (ImportError, AttributeError) as e:
        raise ImportError(f"pyarrow >= 25.0.0 required to read encrypted Parquet files, found {pyarrow.__version__}") from e

    metadata = StandardKeyMetadata.from_bytes(key_metadata)
    return create_decryption_properties(metadata.encryption_key, aad_prefix=metadata.aad_prefix)


def _parquet_encryption_properties(key_metadata: StandardKeyMetadata | None) -> pq.FileEncryptionProperties | None:
    if key_metadata is None:
        return None

    try:
        encryption = import_module("pyarrow.parquet.encryption")
        helper_name = "create_encryption_properties"
        create_encryption_properties = getattr(encryption, helper_name)
    except (ImportError, AttributeError) as e:
        raise ImportError(f"pyarrow >= 25.0.0 required to write encrypted Parquet files, found {pyarrow.__version__}") from e

    # Java does not store the AAD prefix in the file, readers take it from key metadata
    return create_encryption_properties(key_metadata.encryption_key, aad_prefix=key_metadata.aad_prefix, store_aad_prefix=False)


def _read_deletes(io: FileIO, data_file: DataFile) -> dict[str, pa.ChunkedArray]:
    _check_encryption_supported(data_file)
    if data_file.file_format == FileFormat.PARQUET:
        with io.new_input(data_file.file_path).open() as fi:
            delete_fragment = _create_arrow_read_format(
                data_file.file_format,
                data_file.key_metadata,
                dictionary_columns=("file_path",),
                pre_buffer=True,
                buffer_size=ONE_MEGABYTE,
            ).make_fragment(cast(IO[Any], fi))
            table = ds.Scanner.from_fragment(fragment=delete_fragment).to_table()
    elif data_file.file_format == FileFormat.ORC:
        with io.new_input(data_file.file_path).open() as fi:
            delete_fragment = _create_arrow_read_format(data_file.file_format, data_file.key_metadata).make_fragment(
                cast(IO[Any], fi)
            )
            table = ds.Scanner.from_fragment(fragment=delete_fragment).to_table()
    elif data_file.file_format == FileFormat.PUFFIN:
        return {dv.referenced_data_file: dv.to_vector() for dv in read_deletion_vectors(io, data_file)}
    else:
        raise ValueError(f"Delete file format not supported: {data_file.file_format}")

    unique_paths = table.column("file_path").unique()
    # Spark writes one delete file per data file by default (write.delete.granularity=file), skip the group-by
    if len(unique_paths) == 1:
        return {cast(str, unique_paths.to_pylist()[0]): table.column("pos")}

    grouped = table.unify_dictionaries().group_by("file_path", use_threads=False).aggregate([("pos", "list")])
    return {
        file_path.as_py(): pa.chunked_array([positions.values])
        for file_path, positions in zip(grouped.column("file_path"), grouped.column("pos_list"), strict=True)
    }


def _range_array(start: int, stop: int) -> pa.Array:
    """Create a contiguous int64 range array [start, stop) using pa.arange when available (PyArrow >= 21)."""
    # Keep range() fallback while pyproject.toml supports pyarrow>=18.0.0.
    arange = getattr(pa, "arange", None)
    if arange is not None:
        return arange(start, stop)
    return pa.array(range(start, stop), type=pa.int64())


def _combine_positional_deletes(positional_deletes: list[pa.ChunkedArray], start_index: int, end_index: int) -> pa.Array:
    if len(positional_deletes) == 1:
        all_chunks = positional_deletes[0]
    else:
        all_chunks = pa.chunked_array(itertools.chain(*[arr.chunks for arr in positional_deletes]))

    full_range = _range_array(start_index, end_index)

    # Filter out values in all_chunks from full_range
    result = pc.filter(full_range, pc.invert(pc.is_in(full_range, value_set=all_chunks)))

    # Subtract the start_index from each element in the result
    return cast(pa.Array, pc.subtract(result, pa.scalar(start_index)))


def pyarrow_to_schema(
    schema: pa.Schema,
    name_mapping: NameMapping | None = None,
    downcast_ns_timestamp_to_us: bool = False,
    format_version: TableVersion = TableProperties.DEFAULT_FORMAT_VERSION,
    prune_fields_without_ids: bool = False,
) -> Schema:
    """Convert a PyArrow schema to an Iceberg schema.

    Args:
        schema: The PyArrow schema to convert.
        name_mapping: Used when the schema has no field IDs.
        downcast_ns_timestamp_to_us: Downcast nanosecond timestamps to microseconds.
        format_version: The Iceberg table format version.
        prune_fields_without_ids: If some fields have field IDs, drop the ones that do not
            (including lists whose element has no ID) instead of falling back to the name
            mapping, like the Java Parquet reader does. A map is kept when either its key or
            its value has an ID, and key and value are matched by position. Only meant for
            reading data files. Writes keep the stricter check, so extra columns are rejected
            instead of silently dropped.
    """
    if prune_fields_without_ids and _has_any_field_ids(schema):
        # Prune before conversion, so an unsupported type in a column without an ID does not fail the read.
        # Any field ID means the file is read by ID, even if every field ends up pruned.
        schema = _prune_fields_without_ids(schema)
    has_ids = visit_pyarrow(schema, _HasIds())
    if has_ids:
        return visit_pyarrow(
            schema, _ConvertToIceberg(downcast_ns_timestamp_to_us=downcast_ns_timestamp_to_us, format_version=format_version)
        )
    if name_mapping is not None:
        # Name mapping discards the file's field IDs, so reject duplicates before they are lost
        visit_pyarrow(schema, _RejectDuplicateFieldIds())
        schema_without_ids = _pyarrow_to_schema_without_ids(
            schema, downcast_ns_timestamp_to_us=downcast_ns_timestamp_to_us, format_version=format_version
        )
        return apply_name_mapping(schema_without_ids, name_mapping)
    raise ValueError(
        "Parquet file does not have field-ids and the Iceberg table does not have 'schema.name-mapping.default' defined"
    )


def _has_any_field_ids(schema: pa.Schema) -> bool:
    """Return whether any field in the schema, including nested ones, has a field ID."""
    return any(_field_has_any_ids(field) for field in schema)


def _field_has_any_ids(field: pa.Field) -> bool:
    if _get_field_id(field) is not None:
        return True
    arrow_type = field.type
    if pa.types.is_struct(arrow_type):
        return any(_field_has_any_ids(arrow_type.field(i)) for i in range(arrow_type.num_fields))
    if isinstance(arrow_type, (pa.ListType, pa.LargeListType, pa.FixedSizeListType)):
        return _field_has_any_ids(arrow_type.value_field)
    if isinstance(arrow_type, pa.MapType):
        return _field_has_any_ids(arrow_type.key_field) or _field_has_any_ids(arrow_type.item_field)
    return False


def _prune_fields_without_ids(schema: pa.Schema) -> pa.Schema:
    """Drop fields without a field ID, so only the columns with IDs are read.

    A list is dropped when its element has no ID. A map is kept when its key or
    value has an ID, including when only one side has one, matching Java's
    PruneColumns.map; key and value are later matched by position. A map is
    dropped when pruning its key would remove some of the key's fields, since a
    partial struct key can abort a filtered scan. A struct whose children all
    get dropped is dropped as well.
    """
    fields = [pruned for field in schema if (pruned := _prune_field_without_id(field)) is not None]
    # Placeholders let _ConvertToIceberg convert a kept map whose key or value has no ID.
    # Projection matches map key and value by position, not by these IDs.
    ids = itertools.count(-1, -1)
    fields = [_assign_missing_field_ids(field, ids) for field in fields]
    return pa.schema(fields, metadata=cast(dict[bytes | str, bytes | str] | None, schema.metadata))


def _prune_field_without_id(field: pa.Field) -> pa.Field | None:
    if _get_field_id(field) is None:
        return None
    pruned_type = _prune_type_without_ids(field.type)
    if pruned_type is None:
        return None
    return field.with_type(pruned_type)


def _prune_type_without_ids(arrow_type: pa.DataType) -> pa.DataType | None:
    if pa.types.is_struct(arrow_type):
        children = [arrow_type.field(i) for i in range(arrow_type.num_fields)]
        pruned_children = [pruned for child in children if (pruned := _prune_field_without_id(child)) is not None]
        return pa.struct(pruned_children) if pruned_children else None
    if isinstance(arrow_type, (pa.ListType, pa.LargeListType, pa.FixedSizeListType)):
        element_field = _prune_field_without_id(arrow_type.value_field)
        if element_field is None:
            return None
        if isinstance(arrow_type, pa.LargeListType):
            return pa.large_list(element_field)
        if isinstance(arrow_type, pa.FixedSizeListType):
            return pa.list_(element_field, arrow_type.list_size)
        return pa.list_(element_field)
    if isinstance(arrow_type, pa.MapType):
        # Like Java's PruneColumns.map: keep the whole map when either child has any ID.
        # TypeWithSchemaVisitor (and ArrowAccessor) later match key and value by position.
        if not _field_has_any_ids(arrow_type.key_field) and not _field_has_any_ids(arrow_type.item_field):
            return None
        # A non-primitive key that would lose fields can produce null map keys and
        # abort a filtered scan; drop the map instead, as the previous reader did.
        if _map_key_loses_fields_when_pruned(arrow_type.key_field):
            return None
        key_field = _keep_map_child(arrow_type.key_field)
        value_field = _keep_map_child(arrow_type.item_field)
        return pa.map_(cast(pa.DataType, key_field), cast(pa.DataType, value_field), arrow_type.keys_sorted)
    return arrow_type


def _map_key_loses_fields_when_pruned(key_field: pa.Field) -> bool:
    """Return whether pruning a non-primitive map key would drop some of its fields."""
    key_type = key_field.type
    if not _is_nested_arrow_type(key_type):
        return False
    pruned_type = _prune_type_without_ids(key_type)
    if pruned_type is None:
        return True
    return _arrow_nested_field_count(pruned_type) < _arrow_nested_field_count(key_type)


def _is_nested_arrow_type(arrow_type: pa.DataType) -> bool:
    return pa.types.is_struct(arrow_type) or isinstance(
        arrow_type, (pa.ListType, pa.LargeListType, pa.FixedSizeListType, pa.MapType)
    )


def _arrow_nested_field_count(arrow_type: pa.DataType) -> int:
    if pa.types.is_struct(arrow_type):
        return arrow_type.num_fields + sum(
            _arrow_nested_field_count(arrow_type.field(i).type) for i in range(arrow_type.num_fields)
        )
    if isinstance(arrow_type, (pa.ListType, pa.LargeListType, pa.FixedSizeListType)):
        return 1 + _arrow_nested_field_count(arrow_type.value_field.type)
    if isinstance(arrow_type, pa.MapType):
        return 2 + _arrow_nested_field_count(arrow_type.key_field.type) + _arrow_nested_field_count(arrow_type.item_field.type)
    return 0


def _keep_map_child(field: pa.Field) -> pa.Field:
    """Keep a map key or value so the map can be matched by position.

    If this side has an ID, still prune nested fields without one. If pruning
    would drop the type, or this side itself has no ID, leave the field as-is;
    missing IDs are filled in after the map is kept.
    """
    if _get_field_id(field) is None:
        return field
    pruned_type = _prune_type_without_ids(field.type)
    if pruned_type is None:
        return field
    return field.with_type(pruned_type)


def _assign_missing_field_ids(field: pa.Field, ids: Iterator[int]) -> pa.Field:
    """Assign placeholder field IDs to any field that does not already have one."""
    metadata = dict(field.metadata or {})
    if _get_field_id(field) is None:
        metadata[PYARROW_PARQUET_FIELD_ID_KEY] = str(next(ids)).encode()
    new_type = _assign_missing_type_ids(field.type, ids)
    return pa.field(field.name, new_type, nullable=field.nullable, metadata=metadata or None)


def _assign_missing_type_ids(arrow_type: pa.DataType, ids: Iterator[int]) -> pa.DataType:
    if pa.types.is_struct(arrow_type):
        children = [_assign_missing_field_ids(arrow_type.field(i), ids) for i in range(arrow_type.num_fields)]
        return pa.struct(children)
    if isinstance(arrow_type, (pa.ListType, pa.LargeListType, pa.FixedSizeListType)):
        element_field = _assign_missing_field_ids(arrow_type.value_field, ids)
        if isinstance(arrow_type, pa.LargeListType):
            return pa.large_list(element_field)
        if isinstance(arrow_type, pa.FixedSizeListType):
            return pa.list_(element_field, arrow_type.list_size)
        return pa.list_(element_field)
    if isinstance(arrow_type, pa.MapType):
        key_field = _assign_missing_field_ids(arrow_type.key_field, ids)
        value_field = _assign_missing_field_ids(arrow_type.item_field, ids)
        return pa.map_(cast(pa.DataType, key_field), cast(pa.DataType, value_field), arrow_type.keys_sorted)
    return arrow_type


def _align_map_key_value_ids(file_schema: Schema, table_schema: Schema) -> Schema:
    """Match file map key/value IDs to the table schema by position.

    Java's TypeWithSchemaVisitor pairs a file map's key and value with the table
    map's key and value by position, not by field ID. After pruning, a file map
    may have a placeholder ID on the side that had no field ID; only those
    placeholders are rewritten, so IDs the file already has stay in place.
    Rewriting them here lets projection and filters find the table fields.
    """
    aligned = _align_iceberg_type(file_schema.as_struct(), table_schema.as_struct())
    if not isinstance(aligned, StructType) or aligned == file_schema.as_struct():
        return file_schema
    return Schema(
        *aligned.fields,
        schema_id=file_schema.schema_id,
        identifier_field_ids=list(file_schema.identifier_field_ids),
    )


def _align_iceberg_type(file_type: IcebergType, table_type: IcebergType) -> IcebergType:
    if isinstance(file_type, MapType) and isinstance(table_type, MapType):
        return MapType(
            key_id=table_type.key_id if file_type.key_id < 0 else file_type.key_id,
            key_type=_align_iceberg_type(file_type.key_type, table_type.key_type),
            value_id=table_type.value_id if file_type.value_id < 0 else file_type.value_id,
            value_type=_align_iceberg_type(file_type.value_type, table_type.value_type),
            value_required=file_type.value_required,
        )
    if isinstance(file_type, ListType) and isinstance(table_type, ListType):
        return ListType(
            element_id=table_type.element_id if file_type.element_id < 0 else file_type.element_id,
            element_type=_align_iceberg_type(file_type.element_type, table_type.element_type),
            element_required=file_type.element_required,
        )
    if isinstance(file_type, StructType) and isinstance(table_type, StructType):
        table_fields = {field.field_id: field for field in table_type.fields}
        fields: list[NestedField] = []
        changed = False
        for field in file_type.fields:
            table_field = table_fields.get(field.field_id)
            if table_field is None:
                fields.append(field)
                continue
            new_type = _align_iceberg_type(field.field_type, table_field.field_type)
            if new_type is field.field_type or new_type == field.field_type:
                fields.append(field)
            else:
                changed = True
                fields.append(
                    NestedField(
                        field_id=field.field_id,
                        name=field.name,
                        field_type=new_type,
                        required=field.required,
                        doc=field.doc,
                    )
                )
        return StructType(*fields) if changed else file_type
    return file_type


def _pyarrow_to_schema_without_ids(
    schema: pa.Schema,
    downcast_ns_timestamp_to_us: bool = False,
    format_version: TableVersion = TableProperties.DEFAULT_FORMAT_VERSION,
) -> Schema:
    return visit_pyarrow(
        schema,
        _ConvertToIcebergWithoutIDs(downcast_ns_timestamp_to_us=downcast_ns_timestamp_to_us, format_version=format_version),
    )


def _pyarrow_schema_ensure_large_types(schema: pa.Schema) -> pa.Schema:
    return visit_pyarrow(schema, _ConvertToLargeTypes())


def _pyarrow_schema_ensure_small_types(schema: pa.Schema) -> pa.Schema:
    return visit_pyarrow(schema, _ConvertToSmallTypes())


@singledispatch
def visit_pyarrow(obj: pa.DataType | pa.Schema, visitor: PyArrowSchemaVisitor[T]) -> T:
    """Apply a pyarrow schema visitor to any point within a schema.

    The function traverses the schema in post-order fashion.

    Args:
        obj (Union[pa.DataType, pa.Schema]): An instance of a Schema or an IcebergType.
        visitor (PyArrowSchemaVisitor[T]): An instance of an implementation of the generic PyarrowSchemaVisitor base class.

    Raises:
        NotImplementedError: If attempting to visit an unrecognized object type.
    """
    raise NotImplementedError(f"Cannot visit non-type: {obj}")


@visit_pyarrow.register(pa.Schema)
def _(obj: pa.Schema, visitor: PyArrowSchemaVisitor[T]) -> T:
    return visitor.schema(obj, visit_pyarrow(pa.struct(obj), visitor))


@visit_pyarrow.register(pa.StructType)
def _(obj: pa.StructType, visitor: PyArrowSchemaVisitor[T]) -> T:
    results = [visit_pyarrow(field, visitor) for field in obj]

    return visitor.struct(obj, results)


@visit_pyarrow.register(pa.ListType)
@visit_pyarrow.register(pa.FixedSizeListType)
@visit_pyarrow.register(pa.LargeListType)
def _(obj: pa.ListType | pa.LargeListType | pa.FixedSizeListType, visitor: PyArrowSchemaVisitor[T]) -> T:
    visitor.before_list_element(obj.value_field)
    result = visit_pyarrow(obj.value_type, visitor)
    visitor.after_list_element(obj.value_field)
    return visitor.list(obj, result)


@visit_pyarrow.register(pa.MapType)
def _(obj: pa.MapType, visitor: PyArrowSchemaVisitor[T]) -> T:
    visitor.before_map_key(obj.key_field)
    key_result = visit_pyarrow(obj.key_type, visitor)
    visitor.after_map_key(obj.key_field)

    visitor.before_map_value(obj.item_field)
    value_result = visit_pyarrow(obj.item_type, visitor)
    visitor.after_map_value(obj.item_field)

    return visitor.map(obj, key_result, value_result)


@visit_pyarrow.register(pa.DictionaryType)
def _(obj: pa.DictionaryType, visitor: PyArrowSchemaVisitor[T]) -> T:
    # Parquet has no dictionary type. dictionary-encoding is handled
    # as an encoding detail, not as a separate type.
    # We will follow this approach in determining the Iceberg Type,
    # as we only support parquet in PyIceberg for now.
    logger.warning("Iceberg does not have a dictionary type. %s will be inferred as %s on read.", type(obj), obj.value_type)
    return visit_pyarrow(obj.value_type, visitor)


@visit_pyarrow.register(pa.Field)
def _(obj: pa.Field, visitor: PyArrowSchemaVisitor[T]) -> T:
    field_type = obj.type

    visitor.before_field(obj)
    try:
        result = visit_pyarrow(field_type, visitor)
    except TypeError as e:
        raise UnsupportedPyArrowTypeException(obj, f"Column '{obj.name}' has an unsupported type: {field_type}") from e
    visitor.after_field(obj)

    return visitor.field(obj, result)


@visit_pyarrow.register(pa.DataType)
def _(obj: pa.DataType, visitor: PyArrowSchemaVisitor[T]) -> T:
    if pa.types.is_nested(obj):
        raise TypeError(f"Expected primitive type, got: {type(obj)}")
    return visitor.primitive(obj)


class PyArrowSchemaVisitor(ABC, Generic[T]):
    def before_field(self, field: pa.Field) -> None:
        """Override this method to perform an action immediately before visiting a field."""

    def after_field(self, field: pa.Field) -> None:
        """Override this method to perform an action immediately after visiting a field."""

    def before_list_element(self, element: pa.Field) -> None:
        """Override this method to perform an action immediately before visiting an element within a ListType."""

    def after_list_element(self, element: pa.Field) -> None:
        """Override this method to perform an action immediately after visiting an element within a ListType."""

    def before_map_key(self, key: pa.Field) -> None:
        """Override this method to perform an action immediately before visiting a key within a MapType."""

    def after_map_key(self, key: pa.Field) -> None:
        """Override this method to perform an action immediately after visiting a key within a MapType."""

    def before_map_value(self, value: pa.Field) -> None:
        """Override this method to perform an action immediately before visiting a value within a MapType."""

    def after_map_value(self, value: pa.Field) -> None:
        """Override this method to perform an action immediately after visiting a value within a MapType."""

    @abstractmethod
    def schema(self, schema: pa.Schema, struct_result: T) -> T:
        """Visit a schema."""

    @abstractmethod
    def struct(self, struct: pa.StructType, field_results: builtins.list[T]) -> T:
        """Visit a struct."""

    @abstractmethod
    def field(self, field: pa.Field, field_result: T) -> T:
        """Visit a field."""

    @abstractmethod
    def list(self, list_type: pa.ListType | pa.LargeListType | pa.FixedSizeListType, element_result: T) -> T:
        """Visit a list."""

    @abstractmethod
    def map(self, map_type: pa.MapType, key_result: T, value_result: T) -> T:
        """Visit a map."""

    @abstractmethod
    def primitive(self, primitive: pa.DataType) -> T:
        """Visit a primitive type."""


def _get_field_id(field: pa.Field) -> int | None:
    """Return the Iceberg field ID from Parquet or ORC metadata if available."""
    if field.metadata:
        # Try Parquet field ID first
        if field_id_bytes := field.metadata.get(PYARROW_PARQUET_FIELD_ID_KEY):
            return int(field_id_bytes.decode())

        # Fallback: try ORC field ID
        if field_id_bytes := field.metadata.get(ORC_FIELD_ID_KEY):
            return int(field_id_bytes.decode())

    return None


class _HasIds(PyArrowSchemaVisitor[bool]):
    def schema(self, schema: pa.Schema, struct_result: bool) -> bool:
        return struct_result

    def struct(self, struct: pa.StructType, field_results: builtins.list[bool]) -> bool:
        return all(field_results)

    def field(self, field: pa.Field, field_result: bool) -> bool:
        return all([_get_field_id(field) is not None, field_result])

    def list(self, list_type: pa.ListType | pa.LargeListType | pa.FixedSizeListType, element_result: bool) -> bool:
        element_field = list_type.value_field
        element_id = _get_field_id(element_field)
        return element_result and element_id is not None

    def map(self, map_type: pa.MapType, key_result: bool, value_result: bool) -> bool:
        key_field = map_type.key_field
        key_id = _get_field_id(key_field)
        value_field = map_type.item_field
        value_id = _get_field_id(value_field)
        return all([key_id is not None, value_id is not None, key_result, value_result])

    def primitive(self, primitive: pa.DataType) -> bool:
        return True


class _RejectDuplicateFieldIds(PyArrowSchemaVisitor[None]):
    """Reject duplicate explicit field IDs before any name-mapping fallback."""

    def __init__(self) -> None:
        self._id_to_name: dict[int, str] = {}
        self._field_names: builtins.list[str] = []

    def before_field(self, field: pa.Field) -> None:
        self._field_names.append(field.name)

    def after_field(self, field: pa.Field) -> None:
        self._field_names.pop()

    def before_list_element(self, element: pa.Field) -> None:
        self._field_names.append(element.name)

    def after_list_element(self, element: pa.Field) -> None:
        self._field_names.pop()

    def before_map_key(self, key: pa.Field) -> None:
        self._field_names.append(key.name)

    def after_map_key(self, key: pa.Field) -> None:
        self._field_names.pop()

    def before_map_value(self, value: pa.Field) -> None:
        self._field_names.append(value.name)

    def after_map_value(self, value: pa.Field) -> None:
        self._field_names.pop()

    def schema(self, schema: pa.Schema, struct_result: None) -> None:
        return None

    def struct(self, struct: pa.StructType, field_results: builtins.list[None]) -> None:
        return None

    def field(self, field: pa.Field, field_result: None) -> None:
        self._check(field)

    def list(self, list_type: pa.ListType | pa.LargeListType | pa.FixedSizeListType, element_result: None) -> None:
        self._check(list_type.value_field)

    def map(self, map_type: pa.MapType, key_result: None, value_result: None) -> None:
        self._check(map_type.key_field)
        self._check(map_type.item_field)

    def primitive(self, primitive: pa.DataType) -> None:
        return None

    def _check(self, field: pa.Field) -> None:
        field_id = _get_field_id(field)
        # Field ID -1 marks fields that have not been assigned an ID yet, so it can repeat.
        if field_id is None or field_id == -1:
            return
        full_name = ".".join([*self._field_names, field.name])
        if field_id in self._id_to_name:
            raise _DuplicateFieldIdError(field_id, self._id_to_name[field_id], full_name)
        self._id_to_name[field_id] = full_name


def _geoarrow_crs_to_iceberg(crs: object) -> str:
    """Convert GeoArrow CRS metadata to a compact Iceberg CRS identifier."""
    # Missing CRS has a specific meaning in GeoArrow that aligns with a
    # GeoParquet "null" CRS and a GeoPandas "None" CRS. From the Iceberg
    # and Parquet examples and GeoParquet 2.0 guidance, the corresponding
    # Iceberg string is "srid:0".
    if crs is None:
        return "srid:0"

    # PROJJSON CRSes need their authority:code extracted, because the Iceberg
    # spec forbids storing a PROJJSON string inline in the schema
    # (PROJJSON strings are typically several kilobytes and types are repeated
    # in metadata frequently).
    if isinstance(crs, dict):
        crs_id = crs.get("id")
        if (
            not isinstance(crs_id, dict)
            or not isinstance(crs_id.get("authority"), str)
            or not crs_id["authority"]
            or not isinstance(crs_id.get("code"), (str, int, float))
            or isinstance(crs_id["code"], bool)
        ):
            raise ValueError(
                "GeoArrow PROJJSON CRS must have an authority/code ID; inline PROJJSON is not supported in Iceberg schemas"
            )
        crs = f"{crs_id['authority']}:{crs_id['code']}"

    if not isinstance(crs, str):
        raise ValueError("GeoArrow CRS must be a string, a PROJJSON object, or null")

    # Parquet omits these exact identifiers, defaulting to OGC:CRS84. This ensures
    # that the Parquet type and the Iceberg type match for the most common two CRS
    # values. The two values are implicitly equivalent according to the Coordinate
    # Axis Order of the Parquet specification.
    if crs in (DEFAULT_GEOMETRY_CRS, "EPSG:4326"):
        return DEFAULT_GEOMETRY_CRS

    # Otherwise, preserve the string exactly as PyArrow writes it.
    if not crs.strip():
        raise ValueError("Geospatial CRS must be non-empty")

    return crs


# The result type depends on the kind of node that is visited
class _ConvertToIceberg(PyArrowSchemaVisitor[Any]):
    """Converts PyArrowSchema to Iceberg Schema."""

    _field_names: builtins.list[str]

    def __init__(
        self, downcast_ns_timestamp_to_us: bool = False, format_version: TableVersion = TableProperties.DEFAULT_FORMAT_VERSION
    ) -> None:
        self._field_names = []
        self._downcast_ns_timestamp_to_us = downcast_ns_timestamp_to_us
        self._format_version = format_version

    def _field_id(self, field: pa.Field) -> int:
        if (field_id := _get_field_id(field)) is not None:
            return field_id
        raise ValueError(f"Cannot convert {field} to Iceberg Field as field_id is empty.")

    def schema(self, schema: pa.Schema, struct_result: StructType) -> Schema:
        return Schema(*struct_result.fields)

    def struct(self, struct: pa.StructType, field_results: builtins.list[NestedField]) -> StructType:
        return StructType(*field_results)

    def field(self, field: pa.Field, field_result: IcebergType) -> NestedField:
        field_id = self._field_id(field)
        doc_bytes = (field.metadata or {}).get(PYARROW_FIELD_DOC_KEY)
        field_doc = doc_bytes.decode() if doc_bytes is not None else None
        return NestedField(field_id, field.name, field_result, required=not field.nullable, doc=field_doc)

    def list(self, list_type: pa.ListType | pa.LargeListType | pa.FixedSizeListType, element_result: IcebergType) -> ListType:
        element_field = list_type.value_field
        element_id = self._field_id(element_field)
        return ListType(element_id, element_result, element_required=not element_field.nullable)

    def map(self, map_type: pa.MapType, key_result: IcebergType, value_result: IcebergType) -> MapType:
        key_field = map_type.key_field
        key_id = self._field_id(key_field)
        value_field = map_type.item_field
        value_id = self._field_id(value_field)
        return MapType(key_id, key_result, value_id, value_result, value_required=not value_field.nullable)

    def primitive(self, primitive: pa.DataType) -> PrimitiveType:
        if pa.types.is_boolean(primitive):
            return BooleanType()
        if pa.types.is_integer(primitive):
            width = primitive.bit_width
            # Unsigned 32-bit integers need a long to hold every value, like Java's MessageTypeToType
            if width < 32 or (width == 32 and pa.types.is_signed_integer(primitive)):
                return IntegerType()
            if width <= 64:
                return LongType()
            # Does not exist (yet)
            raise TypeError(f"Unsupported integer type: {primitive}")
        if pa.types.is_float16(primitive):
            # Iceberg has no half-precision float; widen to single precision (lossless)
            return FloatType()
        if pa.types.is_float32(primitive):
            return FloatType()
        if pa.types.is_float64(primitive):
            return DoubleType()
        if isinstance(primitive, pa.Decimal128Type):
            primitive = cast(pa.Decimal128Type, primitive)
            return DecimalType(primitive.precision, primitive.scale)
        if pa.types.is_string(primitive) or pa.types.is_large_string(primitive) or pa.types.is_string_view(primitive):
            return StringType()
        if pa.types.is_date32(primitive):
            return DateType()
        if isinstance(primitive, pa.Time64Type):
            if primitive.unit == "us":
                return TimeType()
            if primitive.unit == "ns":
                if self._downcast_ns_timestamp_to_us:
                    logger.warning("Iceberg does not yet support 'ns' time precision. Downcasting to 'us'.")
                    return TimeType()
                raise TypeError(
                    "Iceberg does not yet support 'ns' time precision. "
                    "Use 'downcast-ns-timestamp-to-us-on-write' configuration property to automatically "
                    "downcast 'ns' to 'us' on write.",
                )
        elif pa.types.is_timestamp(primitive):
            primitive = cast(pa.TimestampType, primitive)
            if primitive.unit in ("s", "ms", "us"):
                # Supported types, will be upcast automatically to 'us'
                pass
            elif primitive.unit == "ns":
                if self._downcast_ns_timestamp_to_us:
                    logger.warning("Iceberg does not yet support 'ns' timestamp precision. Downcasting to 'us'.")
                elif self._format_version >= 3:
                    if primitive.tz in UTC_ALIASES:
                        return TimestamptzNanoType()
                    if primitive.tz is None:
                        return TimestampNanoType()
                else:
                    raise TypeError(
                        "Iceberg does not yet support 'ns' timestamp precision. "
                        "Use 'downcast-ns-timestamp-to-us-on-write' configuration property to automatically "
                        "downcast 'ns' to 'us' on write.",
                    )
            else:
                raise TypeError(f"Unsupported precision for timestamp type: {primitive.unit}")

            if primitive.tz in UTC_ALIASES:
                return TimestamptzType()
            if primitive.tz is None:
                return TimestampType()

        elif pa.types.is_binary(primitive) or pa.types.is_large_binary(primitive) or pa.types.is_binary_view(primitive):
            return BinaryType()
        elif pa.types.is_fixed_size_binary(primitive):
            primitive = cast(pa.FixedSizeBinaryType, primitive)
            return FixedType(primitive.byte_width)
        elif pa.types.is_null(primitive):
            # PyArrow null type (pa.null()) is converted to Iceberg UnknownType
            # UnknownType can be promoted to any primitive type in V3+ tables per the Iceberg spec
            if self._format_version < 3:
                field_path = ".".join(self._field_names) if self._field_names else "<root>"
                raise ValueError(
                    "Null type (pa.null()) is not supported in Iceberg format version "
                    f"{self._format_version}. Field: {field_path}. "
                    "Requires format-version=3+ or use a concrete type (string, int, boolean, etc.)."
                )
            return UnknownType()
        elif isinstance(primitive, pa.UuidType):
            return UUIDType()
        elif isinstance(primitive, pa.ExtensionType) and primitive.extension_name == "geoarrow.wkb":
            metadata = json.loads(primitive.__arrow_ext_serialize__())
            crs = _geoarrow_crs_to_iceberg(metadata.get("crs"))
            edges = metadata.get("edges", "planar")
            if edges == "planar":
                return GeometryType(crs)
            return GeographyType(crs, edges)

        raise TypeError(f"Unsupported type: {primitive}")

    def before_field(self, field: pa.Field) -> None:
        self._field_names.append(field.name)

    def after_field(self, field: pa.Field) -> None:
        self._field_names.pop()

    def before_list_element(self, element: pa.Field) -> None:
        self._field_names.append(LIST_ELEMENT_NAME)

    def after_list_element(self, element: pa.Field) -> None:
        self._field_names.pop()

    def before_map_key(self, key: pa.Field) -> None:
        self._field_names.append(MAP_KEY_NAME)

    def after_map_key(self, key: pa.Field) -> None:
        self._field_names.pop()

    def before_map_value(self, value: pa.Field) -> None:
        self._field_names.append(MAP_VALUE_NAME)

    def after_map_value(self, value: pa.Field) -> None:
        self._field_names.pop()


# The result type depends on the kind of node that is visited
class _ConvertToLargeTypes(PyArrowSchemaVisitor[Any]):
    def schema(self, schema: pa.Schema, struct_result: pa.StructType) -> pa.Schema:
        return pa.schema(struct_result)

    def struct(self, struct: pa.StructType, field_results: builtins.list[pa.Field]) -> pa.StructType:
        return pa.struct(field_results)

    def field(self, field: pa.Field, field_result: pa.DataType) -> pa.Field:
        return field.with_type(field_result)

    def list(self, list_type: pa.ListType | pa.LargeListType | pa.FixedSizeListType, element_result: pa.DataType) -> pa.DataType:
        return pa.large_list(element_result)

    def map(self, map_type: pa.MapType, key_result: pa.DataType, value_result: pa.DataType) -> pa.DataType:
        return pa.map_(key_result, value_result)

    def primitive(self, primitive: pa.DataType) -> pa.DataType:
        if primitive == pa.string():
            return pa.large_string()
        if primitive == pa.binary():
            return pa.large_binary()
        return primitive


# The result type depends on the kind of node that is visited
class _ConvertToSmallTypes(PyArrowSchemaVisitor[Any]):
    def schema(self, schema: pa.Schema, struct_result: pa.StructType) -> pa.Schema:
        return pa.schema(struct_result)

    def struct(self, struct: pa.StructType, field_results: builtins.list[pa.Field]) -> pa.StructType:
        return pa.struct(field_results)

    def field(self, field: pa.Field, field_result: pa.DataType) -> pa.Field:
        return field.with_type(field_result)

    def list(self, list_type: pa.ListType | pa.LargeListType | pa.FixedSizeListType, element_result: pa.DataType) -> pa.DataType:
        return pa.list_(element_result)

    def map(self, map_type: pa.MapType, key_result: pa.DataType, value_result: pa.DataType) -> pa.DataType:
        return pa.map_(key_result, value_result)

    def primitive(self, primitive: pa.DataType) -> pa.DataType:
        if primitive == pa.large_string():
            return pa.string()
        if primitive == pa.large_binary():
            return pa.binary()
        return primitive


# The result type depends on the kind of node that is visited
class _ConvertPrimitiveTypes(PyArrowSchemaVisitor[Any]):
    """Rebuild an Arrow schema or type, replacing each primitive type with what ``primitive`` returns.

    Everything else is kept as is: list flavour, field names, nullability, metadata and dictionary encoding, except that
    dictionary indices narrower than 32 bits are widened to int32 (see _keep_dictionary).
    """

    def schema(self, schema: pa.Schema, struct_result: pa.StructType) -> pa.Schema:
        return pa.schema(struct_result, metadata=cast(dict[bytes | str, bytes | str] | None, schema.metadata))

    def struct(self, struct: pa.StructType, field_results: builtins.list[pa.Field]) -> pa.StructType:
        return pa.struct(field_results)

    def field(self, field: pa.Field, field_result: pa.DataType) -> pa.Field:
        return field.with_type(_keep_dictionary(field.type, field_result))

    def list(self, list_type: pa.ListType | pa.LargeListType | pa.FixedSizeListType, element_result: pa.DataType) -> pa.DataType:
        value_field = list_type.value_field.with_type(_keep_dictionary(list_type.value_type, element_result))
        if isinstance(list_type, pa.FixedSizeListType):
            return pa.list_(value_field, list_type.list_size)
        if isinstance(list_type, pa.LargeListType):
            return pa.large_list(value_field)
        return pa.list_(value_field)

    def map(self, map_type: pa.MapType, key_result: pa.DataType, value_result: pa.DataType) -> pa.DataType:
        # pyarrow-stubs spells keys_sorted as key_sorted and rejects pa.Field arguments
        return pa.map_(  # ty: ignore[no-matching-overload]
            map_type.key_field.with_type(_keep_dictionary(map_type.key_type, key_result)),
            map_type.item_field.with_type(_keep_dictionary(map_type.item_type, value_result)),
            keys_sorted=map_type.keys_sorted,
        )


class _ConvertViewTypes(_ConvertPrimitiveTypes):
    """Replace string_view and binary_view, including nested occurrences, with large_string and large_binary."""

    def primitive(self, primitive: pa.DataType) -> pa.DataType:
        if pa.types.is_string_view(primitive):
            return pa.large_string()
        if pa.types.is_binary_view(primitive):
            return pa.large_binary()
        return primitive


def _keep_dictionary(original: pa.DataType, result: pa.DataType) -> pa.DataType:
    """Re-apply dictionary encoding that visit_pyarrow strips before visiting the value type.

    Indices narrower than 32 bits are widened to int32. A partition or a Parquet row group can combine the dictionaries
    of several chunks, whose union the narrower type may not address, and PyArrow reads the file back with the index
    type it stores.
    """
    if isinstance(original, pa.DictionaryType):
        index_type = pa.int32() if original.index_type.bit_width < 32 else original.index_type
        return pa.dictionary(index_type, cast(Any, result), ordered=original.ordered)
    return result


class _ConvertToStorageTypes(_ConvertPrimitiveTypes):
    """Replace extension types such as ``arrow.uuid``, including nested occurrences, with their storage types."""

    def primitive(self, primitive: pa.DataType) -> pa.DataType:
        if isinstance(primitive, pa.BaseExtensionType):
            return primitive.storage_type
        return primitive


class _ConvertToIcebergWithoutIDs(_ConvertToIceberg):
    """
    Converts PyArrowSchema to Iceberg Schema with all -1 ids.

    The schema generated through this visitor should always be
    used in conjunction with `new_table_metadata` function to
    assign new field ids in order. This is currently used only
    when creating an Iceberg Schema from a PyArrow schema when
    creating a new Iceberg table.
    """

    def _field_id(self, field: pa.Field) -> int:
        return -1


def _get_column_projection_values(
    file: DataFile,
    projected_field_ids: set[int],
    table_schema: Schema,
    partition_spec: PartitionSpec | None,
    file_project_field_ids: set[int],
) -> dict[int, Any]:
    """Return identity partition values for projected field IDs missing from the data file."""
    missing_field_ids = projected_field_ids.difference(file_project_field_ids)
    if len(missing_field_ids) == 0 or partition_spec is None:
        return EMPTY_DICT

    partition_schema = partition_spec.partition_type(table_schema)
    accessors = build_position_accessors(partition_schema)

    projected_missing_fields = {}
    for field_id in missing_field_ids:
        for partition_field in partition_spec.fields_by_source_id(field_id):
            if isinstance(partition_field.transform, IdentityTransform):
                projected_missing_fields[field_id] = accessors[partition_field.field_id].get(file.partition)

    return projected_missing_fields


def _has_min_max_statistics(fragment: ds.Fragment, column_name: str | None) -> bool:
    """Return whether a row group of the Parquet file has a min and max value for the column."""
    if not isinstance(fragment, ds.ParquetFileFragment):
        return False

    metadata = fragment.metadata
    column_index = next((pos for pos in range(metadata.num_columns) if metadata.schema.column(pos).path == column_name), None)
    if column_index is None:
        return False

    all_statistics = (metadata.row_group(pos).column(column_index).statistics for pos in range(metadata.num_row_groups))
    return any(statistics is not None and statistics.has_min_max for statistics in all_statistics)


def _task_to_record_batches(
    io: FileIO,
    task: FileScanTask,
    bound_row_filter: BooleanExpression,
    projected_schema: Schema,
    table_schema: Schema,
    projected_field_ids: set[int],
    positional_deletes: list[ChunkedArray] | None,
    case_sensitive: bool,
    name_mapping: NameMapping | None = None,
    partition_spec: PartitionSpec | None = None,
    format_version: TableVersion = TableProperties.DEFAULT_FORMAT_VERSION,
    downcast_ns_timestamp_to_us: bool | None = None,
    dictionary_columns: tuple[str, ...] = (),
) -> Iterator[pa.RecordBatch]:
    _check_encryption_supported(task.file)
    format_kwargs: dict[str, Any] = {"pre_buffer": True, "buffer_size": ONE_MEGABYTE * 8}
    if dictionary_columns and task.file.file_format == FileFormat.PARQUET:
        format_kwargs["dictionary_columns"] = dictionary_columns
    if (
        task.file.file_format == FileFormat.PARQUET
        and hasattr(ds.ParquetFragmentScanOptions, "arrow_extensions_enabled")
        and any(
            isinstance(table_schema.find_type(field_id), (GeometryType, GeographyType))
            for field_id in projected_field_ids & table_schema.field_ids
        )
    ):
        # Dataset scans disable logical-type extension decoding by default.
        format_kwargs["arrow_extensions_enabled"] = True
    arrow_format = _create_arrow_read_format(task.file.file_format, task.file.key_metadata, **format_kwargs)
    with io.new_input(task.file.file_path).open() as fin:
        fragment = arrow_format.make_fragment(cast(IO[Any], fin))
        physical_schema = fragment.physical_schema

        # For V1 and V2, we only support Timestamp 'us' in Iceberg Schema,
        # therefore it is reasonable to always cast 'ns' timestamp to 'us' on read.
        # For V3 this has to set explicitly to avoid nanosecond timestamp to be down-casted by default
        downcast_ns_timestamp_to_us = (
            downcast_ns_timestamp_to_us if downcast_ns_timestamp_to_us is not None else format_version <= 2
        )
        file_schema = pyarrow_to_schema(
            physical_schema,
            name_mapping,
            downcast_ns_timestamp_to_us=downcast_ns_timestamp_to_us,
            format_version=format_version,
            prune_fields_without_ids=True,
        )
        file_schema = _align_map_key_value_ids(file_schema, projected_schema)

        # Apply column projection rules: https://iceberg.apache.org/spec/#column-projection
        projected_missing_fields = _get_column_projection_values(
            task.file, projected_field_ids, table_schema, partition_spec, file_schema.field_ids
        )

        pyarrow_filter = None
        filters_extension_statistics = False
        if bound_row_filter is not AlwaysTrue():
            # Keep the predicates on a column whose file type would narrow a promoted literal bound to the table schema,
            # so integer to long, float to double, and decimal precision promotions compare in the table's type.
            file_row_filter = resolve_missing_columns(
                bound_row_filter, file_schema, case_sensitive=case_sensitive, projected_field_values=projected_missing_fields
            )
            # Rewrite NOT into the complementary predicates, as the manifest and metrics evaluators do, so a row
            # matches the same predicate that decided whether its file was read
            pyarrow_filter = expression_to_pyarrow(
                rewrite_not(file_row_filter),
                file_schema,
                _downcast_ns_types(file_schema, physical_schema) if downcast_ns_timestamp_to_us else EMPTY_DICT,
            )
            # Arrow cannot compare the Parquet statistics of an arrow.uuid or geoarrow.wkb column, so a filter on it cannot
            # be pushed down. Columns with the GEOMETRY or GEOGRAPHY logical type have no such statistics.
            filters_extension_statistics = any(
                isinstance(field_type := file_schema.find_type(field_id), UUIDType)
                or (
                    isinstance(field_type, (GeometryType, GeographyType))
                    and _has_min_max_statistics(fragment, file_schema.find_column_name(field_id))
                )
                for field_id in extract_field_ids(file_row_filter)
            )

        file_project_schema = prune_columns(file_schema, projected_field_ids, select_full_types=False)

        # Row IDs are derived from the position of each row in the file, so rows must not be filtered before they are counted
        row_id_index = next(
            (index for index, field in enumerate(projected_schema.fields) if field.field_id == ROW_ID.field_id), None
        )
        filter_after_read = bool(positional_deletes) or row_id_index is not None or filters_extension_statistics
        last_updated_index = next(
            (
                index
                for index, field in enumerate(projected_schema.fields)
                if field.field_id == LAST_UPDATED_SEQUENCE_NUMBER.field_id
            ),
            None,
        )

        fragment_scanner = ds.Scanner.from_fragment(
            fragment=fragment,
            schema=physical_schema,
            # This will push down the query to Arrow.
            # But in case there are positional deletes or row IDs, rows must be counted before filtering,
            # and a filter on extension type statistics can only run on the rows that were read
            filter=pyarrow_filter if not filter_after_read else None,
            columns=[col.name for col in file_project_schema.columns],
        )

        next_index = 0
        batches = fragment_scanner.to_batches()
        for batch in batches:
            next_index = next_index + len(batch)
            current_index = next_index - len(batch)
            current_batch = batch
            positions = _range_array(current_index, next_index) if row_id_index is not None else None

            if positional_deletes:
                # Create the mask of indices that we're interested in
                indices = _combine_positional_deletes(positional_deletes, current_index, current_index + len(batch))
                current_batch = current_batch.take(indices)
                if positions is not None:
                    positions = positions.take(indices)

            if filter_after_read and pyarrow_filter is not None:
                # Temporary fix until PyArrow 21 is the minimum supported version
                # (https://github.com/apache/arrow/pull/46057): RecordBatch.filter raises
                # IndexError on PyArrow <21 when the result is empty; Table.filter does not.
                table = pa.Table.from_batches([current_batch])
                # Avoid conflicts with the data columns
                position_column = _POSITION_COLUMN
                while position_column in table.column_names:
                    position_column = f"_{position_column}"
                if positions is not None:
                    table = table.append_column(position_column, positions)
                table = table.filter(pyarrow_filter)
                if positions is not None:
                    positions = table.column(position_column).combine_chunks()
                    table = table.drop_columns([position_column])
                current_batch = current_batch.slice(0, 0) if table.num_rows == 0 else table.combine_chunks().to_batches()[0]

            # skip empty batches
            if current_batch.num_rows == 0:
                continue

            result_batch = _to_requested_schema(
                projected_schema,
                file_project_schema,
                current_batch,
                downcast_ns_timestamp_to_us=downcast_ns_timestamp_to_us,
                projected_missing_fields=projected_missing_fields,
                allow_timestamp_tz_mismatch=True,
                allow_binary_as_geospatial=True,
            )
            if row_id_index is not None and positions is not None:
                result_batch = _assign_row_ids(result_batch, row_id_index, positions, task.file.first_row_id)
            if last_updated_index is not None:
                result_batch = _assign_last_updated_sequence_numbers(
                    result_batch, last_updated_index, task.file.first_row_id, task.data_sequence_number
                )
            yield result_batch


def _assign_row_ids(batch: pa.RecordBatch, row_id_index: int, positions: pa.Array, first_row_id: int | None) -> pa.RecordBatch:
    """Replace null row IDs with the file's first row ID plus the row position.

    When the data file has no first row ID, every row ID is null.
    """
    if first_row_id is None:
        row_ids = pa.nulls(len(batch), type=pa.int64())
    else:
        row_ids = pc.coalesce(batch.column(row_id_index), pc.add(positions, pa.scalar(first_row_id, type=pa.int64())))
    return batch.set_column(row_id_index, batch.schema.field(row_id_index), row_ids)


def _assign_last_updated_sequence_numbers(
    batch: pa.RecordBatch, last_updated_index: int, first_row_id: int | None, data_sequence_number: int | None
) -> pa.RecordBatch:
    """Replace null last updated sequence numbers with the data sequence number of the file.

    When the data file has no first row ID, every last updated sequence number is null.
    """
    if first_row_id is None:
        sequence_numbers = pa.nulls(len(batch), type=pa.int64())
    elif data_sequence_number is None:
        # REST scan planning does not return the data sequence number
        raise NotImplementedError(f"Reading {LAST_UPDATED_SEQUENCE_NUMBER.name} requires the data sequence number of the file")
    else:
        sequence_numbers = pc.coalesce(batch.column(last_updated_index), pa.scalar(data_sequence_number, type=pa.int64()))
    return batch.set_column(last_updated_index, batch.schema.field(last_updated_index), cast(pa.Array, sequence_numbers))


@dataclass(frozen=True, slots=True)
class _DeleteFileKey:
    """Identity of a delete file or a referenced DV range."""

    file_path: str
    content_offset: int | None
    content_size_in_bytes: int | None


def _read_all_delete_files(io: FileIO, tasks: Iterable[FileScanTask]) -> dict[str, list[ChunkedArray]]:
    deletes_per_file: dict[str, list[ChunkedArray]] = {}
    # DataFile equality uses only the path; DVs from different tasks may share a file.
    unique_deletes: dict[_DeleteFileKey, DataFile] = {}
    for task in tasks:
        for delete_file in task.delete_files:
            key = _DeleteFileKey(delete_file.file_path, delete_file.content_offset, delete_file.content_size_in_bytes)
            unique_deletes.setdefault(key, delete_file)
    if len(unique_deletes) > 0:
        executor = ExecutorFactory.get_or_create()
        deletes_per_files: Iterator[dict[str, ChunkedArray]] = executor.map(
            lambda args: _read_deletes(*args),
            [(io, delete_file) for delete_file in unique_deletes.values()],
        )
        for delete in deletes_per_files:
            for file, arr in delete.items():
                if file in deletes_per_file:
                    deletes_per_file[file].append(arr)
                else:
                    deletes_per_file[file] = [arr]

    return deletes_per_file


def _decode_mixed_dictionary_columns(tables: list[pa.Table], dictionary_columns: tuple[str, ...]) -> list[pa.Table]:
    """Decode dictionary-encoded columns only in tables whose encoding differs from other tables.

    Files with dictionary-encoded columns and files with plain columns produce different batch
    schemas, which cannot be concatenated. Decoding only the columns where the tables disagree
    gives the batches one logical schema, while columns that are dictionary-encoded in every
    table, and columns requested as dictionaries, stay as they are.
    """
    mixed_columns = {
        field.name
        for field in tables[0].schema
        if field.name not in dictionary_columns
        and len({pa.types.is_dictionary(table.schema.field(field.name).type) for table in tables}) > 1
    }
    if not mixed_columns:
        return tables

    return [
        table.cast(
            pa.schema(
                (
                    field.with_type(field.type.value_type)
                    if field.name in mixed_columns and pa.types.is_dictionary(field.type)
                    else field
                    for field in table.schema
                ),
                metadata=cast(dict[bytes | str, bytes | str] | None, table.schema.metadata),
            )
        )
        for table in tables
    ]


class ArrowScan:
    _table_metadata: TableMetadata
    _io: FileIO
    _projected_schema: Schema
    _bound_row_filter: BooleanExpression
    _case_sensitive: bool
    _limit: int | None
    _downcast_ns_timestamp_to_us: bool | None
    _dictionary_columns: tuple[str, ...]
    """Scan the Iceberg Table and create an Arrow construct.

    Attributes:
        _table_metadata: Current table metadata of the Iceberg table
        _io: PyIceberg FileIO implementation from which to fetch the io properties
        _projected_schema: Iceberg Schema to project onto the data files
        _bound_row_filter: Schema bound row expression to filter the data with
        _case_sensitive: Case sensitivity when looking up column names
        _limit: Limit the number of records.
        _downcast_ns_timestamp_to_us: Whether to downcast nanosecond timestamps to microseconds on read.
        _dictionary_columns: Column names to read as dictionary-encoded arrays.
    """

    def __init__(
        self,
        table_metadata: TableMetadata,
        io: FileIO,
        projected_schema: Schema,
        row_filter: BooleanExpression,
        case_sensitive: bool = True,
        limit: int | None = None,
        *,
        dictionary_columns: tuple[str, ...] = (),
    ) -> None:
        self._table_metadata = table_metadata
        self._io = io
        self._projected_schema = projected_schema
        # Register extension types before inspecting any data file schemas.
        self._arrow_schema = schema_to_pyarrow(projected_schema, include_field_ids=False)
        self._bound_row_filter = bind(table_metadata.schema(), row_filter, case_sensitive=case_sensitive)
        self._case_sensitive = case_sensitive
        self._limit = limit
        self._downcast_ns_timestamp_to_us = Config().get_bool(DOWNCAST_NS_TIMESTAMP_TO_US_ON_WRITE)
        self._dictionary_columns = dictionary_columns

    @property
    def _projected_field_ids(self) -> set[int]:
        """Set of field IDs that should be projected from the data files."""
        schema = self._table_metadata.schema()
        filter_field_ids = extract_field_ids(self._bound_row_filter)
        # A list or map cannot be projected by its own ID, so a filter on one reads its nested fields instead
        nested_field_ids = prune_columns(
            schema, {id for id in filter_field_ids if isinstance(schema.find_type(id), (MapType, ListType))}
        ).field_ids
        return {
            id
            for id in self._projected_schema.field_ids
            if not isinstance(self._projected_schema.find_type(id), (MapType, ListType))
        }.union(id for id in filter_field_ids | nested_field_ids if not isinstance(schema.find_type(id), (MapType, ListType)))

    def to_table(self, tasks: Iterable[FileScanTask]) -> pa.Table:
        """Scan the Iceberg table and return a pa.Table.

        Returns a pa.Table with data from the Iceberg table by resolving the
        right columns that match the current table schema. Only data that
        matches the provided row_filter expression is returned.

        Args:
            tasks: FileScanTasks representing the data files and delete files to read from.

        Returns:
            A PyArrow table. Total number of rows will be capped if specified.

        Raises:
            ResolveError: When a required field cannot be found in the file
            ValueError: When a field type in the file cannot be projected to the schema type
        """
        batches = self.to_record_batches(tasks)
        if not self._projected_schema.fields:
            # pa.concat_tables drops the rows of tables without columns
            return pa.Table.from_batches(batches, schema=self._arrow_schema)

        try:
            first_batch = next(batches)
        except StopIteration:
            # Schema.empty_table() fails on an extension type nested in a struct, list or map, such as arrow.uuid
            return pa.Table.from_batches([], schema=self._arrow_schema)

        # Note: cannot use pa.Table.from_batches(itertools.chain([first_batch], batches)))
        #       as different batches can use different schema's (due to large_ types)
        tables = [pa.Table.from_batches([batch]) for batch in itertools.chain([first_batch], batches)]
        tables = _decode_mixed_dictionary_columns(tables, self._dictionary_columns)
        return pa.concat_tables(tables, promote_options="permissive")

    def to_record_batches(self, tasks: Iterable[FileScanTask]) -> Iterator[pa.RecordBatch]:
        """Scan the Iceberg table and return an Iterator[pa.RecordBatch].

        Returns an Iterator of pa.RecordBatch with data from the Iceberg table
        by resolving the right columns that match the current table schema.
        Only data that matches the provided row_filter expression is returned.

        Args:
            tasks: FileScanTasks representing the data files and delete files to read from.

        Returns:
            An Iterator of PyArrow RecordBatches.
            Total number of rows will be capped if specified.

        Raises:
            ResolveError: When a required field cannot be found in the file
            ValueError: When a field type in the file cannot be projected to the schema type
        """
        # Delete-file discovery and data reads both need to iterate over the tasks.
        tasks = list(tasks)
        deletes_per_file = _read_all_delete_files(self._io, tasks)

        total_row_count = 0
        executor = ExecutorFactory.get_or_create()

        def batches_for_task(task: FileScanTask) -> list[pa.RecordBatch]:
            # Materialize the iterator here to ensure execution happens within the executor.
            # Otherwise, the iterator would be lazily consumed later (in the main thread),
            # defeating the purpose of using executor.map.
            return list(self._record_batches_from_scan_tasks_and_deletes([task], deletes_per_file))

        limit_reached = False
        for batches in executor.map(batches_for_task, tasks):
            for batch in batches:
                current_batch_size = len(batch)
                if self._limit is not None and total_row_count + current_batch_size >= self._limit:
                    yield batch.slice(0, self._limit - total_row_count)

                    limit_reached = True
                    break
                else:
                    yield batch
                    total_row_count += current_batch_size

            if limit_reached:
                # This break will also cancel all running tasks in the executor
                break

    def _record_batches_from_scan_tasks_and_deletes(
        self, tasks: Iterable[FileScanTask], deletes_per_file: dict[str, list[ChunkedArray]]
    ) -> Iterator[pa.RecordBatch]:
        total_row_count = 0
        for task in tasks:
            if self._limit is not None and total_row_count >= self._limit:
                break
            batches = _task_to_record_batches(
                self._io,
                task,
                self._bound_row_filter,
                self._projected_schema,
                self._table_metadata.schema(),
                self._projected_field_ids,
                deletes_per_file.get(task.file.file_path),
                self._case_sensitive,
                self._table_metadata.name_mapping(),
                self._table_metadata.specs().get(task.file.spec_id),
                self._table_metadata.format_version,
                self._downcast_ns_timestamp_to_us,
                self._dictionary_columns,
            )
            for batch in batches:
                if self._limit is not None:
                    if total_row_count >= self._limit:
                        break
                    elif total_row_count + len(batch) >= self._limit:
                        batch = batch.slice(0, self._limit - total_row_count)
                yield batch
                total_row_count += len(batch)


def _to_requested_schema(
    requested_schema: Schema,
    file_schema: Schema,
    batch: pa.RecordBatch,
    downcast_ns_timestamp_to_us: bool = False,
    include_field_ids: bool = False,
    projected_missing_fields: dict[int, Any] = EMPTY_DICT,
    allow_timestamp_tz_mismatch: bool = False,
    format_model: FileFormatModel | None = None,
    allow_binary_as_geospatial: bool = False,
    use_write_default: bool = False,
) -> pa.RecordBatch:
    if not requested_schema.fields:
        # A struct array without fields has length 0, so keep the rows of the batch instead
        return batch.select([])

    # We could reuse some of these visitors
    struct_array = visit_with_partner(
        requested_schema,
        batch,
        ArrowProjectionVisitor(
            file_schema,
            downcast_ns_timestamp_to_us,
            include_field_ids,
            projected_missing_fields=projected_missing_fields,
            allow_timestamp_tz_mismatch=allow_timestamp_tz_mismatch,
            format_model=format_model,
            allow_binary_as_geospatial=allow_binary_as_geospatial,
            use_write_default=use_write_default,
        ),
        ArrowAccessor(file_schema),
    )
    return pa.RecordBatch.from_struct_array(struct_array)


_NsTimestamps = TypeVar("_NsTimestamps", pa.Array, pc.Expression)


def _floor_ns_timestamp_to_us(values: _NsTimestamps, target_type: pa.TimestampType) -> _NsTimestamps:
    """Downcast nanosecond timestamps to microseconds, rounding down as Java reads INT96 timestamps.

    A plain unsafe cast truncates toward zero, which moves a value before 1970 with a sub-microsecond
    part one microsecond later, e.g. 1969-12-31T23:59:59.999999999 to 1970-01-01T00:00:00. Accepts an
    array, for the projection, or an expression, for a row filter, so both see the same values.
    """
    # Divide the epoch nanoseconds rather than use floor_temporal, which cannot parse some UTC aliases such as "Z".
    nanos = values.cast(pa.int64())
    if isinstance(nanos, pc.Expression):
        quotient = pc.divide(nanos, 1000)  # truncates toward zero
        product = cast(pc.Expression, pc.multiply(quotient, 1000))
        remainder = cast(pc.Expression, pc.subtract(nanos, product))
        correction = cast(pc.Expression, pc.less(remainder, pa.scalar(0))).cast(pa.int64())
        return cast(_NsTimestamps, pc.subtract(quotient, correction).cast(target_type))

    nanos_array = cast(pa.Int64Array, nanos)
    quotient_array = pc.divide(nanos_array, 1000)  # truncates toward zero
    product_array = cast(pa.Int64Array, pc.multiply(quotient_array, 1000))
    remainder_array = cast(pa.Int64Array, pc.subtract(nanos_array, product_array))
    correction_array = cast(pa.Int64Array, pc.less(remainder_array, pa.scalar(0)).cast(pa.int64()))
    return cast(_NsTimestamps, pc.subtract(quotient_array, correction_array).cast(target_type))


class ArrowProjectionVisitor(SchemaWithPartnerVisitor[pa.Array, pa.Array | None]):
    _file_schema: Schema
    _include_field_ids: bool
    _downcast_ns_timestamp_to_us: bool
    _projected_missing_fields: dict[int, Any]
    _allow_timestamp_tz_mismatch: bool
    _format_model: FileFormatModel | None
    _allow_binary_as_geospatial: bool
    _use_write_default: bool

    def __init__(
        self,
        file_schema: Schema,
        downcast_ns_timestamp_to_us: bool = False,
        include_field_ids: bool = False,
        projected_missing_fields: dict[int, Any] = EMPTY_DICT,
        allow_timestamp_tz_mismatch: bool = False,
        format_model: FileFormatModel | None = None,
        allow_binary_as_geospatial: bool = False,
        use_write_default: bool = False,
    ) -> None:
        if include_field_ids and format_model is None:
            raise ValueError("format_model is required when include_field_ids=True")
        self._file_schema = file_schema
        self._include_field_ids = include_field_ids
        self._downcast_ns_timestamp_to_us = downcast_ns_timestamp_to_us
        self._projected_missing_fields = projected_missing_fields
        # When True, allows projecting timestamptz (UTC) to timestamp (no tz).
        # Allowed for reading (aligns with Spark); disallowed for writing to enforce Iceberg spec's strict typing.
        self._allow_timestamp_tz_mismatch = allow_timestamp_tz_mismatch
        self._format_model = format_model
        # When True, allows projecting binary to geometry and geography, whose values are WKB stored in a binary column.
        # PyArrow reads these columns as plain binary when it cannot decode the Parquet logical type, e.g. without
        # geoarrow-types. Allowed for reading (aligns with Java); disallowed for writing, and not a promotion in the spec.
        self._allow_binary_as_geospatial = allow_binary_as_geospatial
        # Writes fill omitted fields with the write default, reads with the initial default
        self._use_write_default = use_write_default

    def _cast_if_needed(self, field: NestedField, values: pa.Array) -> pa.Array:
        file_field = self._file_schema.find_field(field.field_id)

        if field.field_type.is_primitive:
            if (target_type := schema_to_pyarrow(field.field_type, include_field_ids=self._include_field_ids)) != values.type:
                if field.field_type == TimestampType():
                    source_tz_compatible = values.type.tz is None or (
                        self._allow_timestamp_tz_mismatch and values.type.tz in UTC_ALIASES
                    )
                    if (
                        pa.types.is_timestamp(target_type)
                        and not target_type.tz
                        and pa.types.is_timestamp(values.type)
                        and source_tz_compatible
                    ):
                        # Downcasting of nanoseconds to microseconds
                        if target_type.unit == "us" and values.type.unit == "ns" and self._downcast_ns_timestamp_to_us:
                            return _floor_ns_timestamp_to_us(values, target_type)
                        if target_type.unit == "us" and values.type.unit in {"s", "ms", "us"}:
                            return values.cast(target_type)
                    raise ValueError(f"Unsupported schema projection from {values.type} to {target_type}")
                if field.field_type == TimestamptzType():
                    if (
                        pa.types.is_timestamp(target_type)
                        and target_type.tz == "UTC"
                        and pa.types.is_timestamp(values.type)
                        and (values.type.tz in UTC_ALIASES or values.type.tz is None)
                    ):
                        # Downcasting of nanoseconds to microseconds
                        if target_type.unit == "us" and values.type.unit == "ns" and self._downcast_ns_timestamp_to_us:
                            return _floor_ns_timestamp_to_us(values, target_type)
                        if target_type.unit == "us" and values.type.unit in {"s", "ms", "us"}:
                            return values.cast(target_type)
                    raise ValueError(f"Unsupported schema projection from {values.type} to {target_type}")
                if field.field_type == TimestamptzNanoType():
                    # Writers label UTC differently (e.g. "+00:00"); relabel so files can be concatenated
                    if (
                        pa.types.is_timestamp(target_type)
                        and target_type.tz == "UTC"
                        and pa.types.is_timestamp(values.type)
                        and values.type.unit == "ns"
                        and (values.type.tz in UTC_ALIASES or values.type.tz is None)
                    ):
                        return values.cast(target_type)
                    raise ValueError(f"Unsupported schema projection from {values.type} to {target_type}")
                if field.field_type == TimeType():
                    # Downcasting of nanoseconds to microseconds
                    if (
                        pa.types.is_time(target_type)
                        and pa.types.is_time(values.type)
                        and target_type.unit == "us"
                        and values.type.unit == "ns"
                        and self._downcast_ns_timestamp_to_us
                    ):
                        return values.cast(target_type, safe=False)
                    raise ValueError(f"Unsupported schema projection from {values.type} to {target_type}")
                if isinstance(field.field_type, (IntegerType, LongType)):
                    # Cast smaller integer types to target type for cross-platform compatibility
                    # Only allow widening conversions (smaller bit width to larger)
                    # Narrowing conversions fall through to promote() handling below
                    source_type = values.type.value_type if pa.types.is_dictionary(values.type) else values.type
                    if pa.types.is_integer(source_type):
                        source_width = source_type.bit_width
                        target_width = target_type.bit_width
                        # Unsigned integers are written as signed, the checked cast raises on overflow
                        if source_width < target_width or pa.types.is_unsigned_integer(source_type):
                            return values.cast(target_type)
                elif isinstance(field.field_type, (FloatType, DoubleType)):
                    # Cast smaller float types to target type for cross-platform compatibility
                    # Only allow widening conversions (smaller bit width to larger), e.g. float16 -> float32
                    # Narrowing conversions fall through to promote() handling below
                    if pa.types.is_floating(values.type):
                        source_width = values.type.bit_width
                        target_width = target_type.bit_width
                        if source_width < target_width:
                            return values.cast(target_type)

            if field.field_type != file_field.field_type:
                # promote() rejects string <-> binary, but tables changed by older versions must stay readable.
                # It also rejects binary -> geometry / geography, which is only projected when reading.
                if _is_string_binary_change(file_field.field_type, field.field_type) or (
                    self._allow_binary_as_geospatial
                    and isinstance(file_field.field_type, BinaryType)
                    and isinstance(field.field_type, (GeometryType, GeographyType))
                ):
                    read_type = field.field_type
                else:
                    read_type = promote(file_field.field_type, field.field_type)
                return values.cast(schema_to_pyarrow(read_type, include_field_ids=self._include_field_ids))

        return values

    def _construct_field(self, field: NestedField, arrow_type: pa.DataType) -> pa.Field:
        metadata: dict[bytes, bytes] = {}
        if field.doc is not None:
            metadata[PYARROW_FIELD_DOC_KEY] = field.doc.encode()
        if self._format_model is not None:
            self._format_model.add_field_metadata(field, metadata, self._include_field_ids)

        return pa.field(
            name=field.name,
            type=arrow_type,
            nullable=field.optional,
            metadata=metadata,
        )

    def schema(self, schema: Schema, schema_partner: pa.Array | None, struct_result: pa.Array | None) -> pa.Array | None:
        return struct_result

    def struct(
        self, struct: StructType, struct_array: pa.Array | None, field_results: builtins.list[pa.Array | None]
    ) -> pa.Array | None:
        if struct_array is None:
            return None
        field_arrays: list[pa.Array] = []
        fields: list[pa.Field] = []
        for field, field_array in zip(struct.fields, field_results, strict=True):
            default = field.write_default if self._use_write_default else field.initial_default
            if field_array is not None:
                array = self._cast_if_needed(field, field_array)
                field_arrays.append(array)
                fields.append(self._construct_field(field, array.type))
            elif field.field_id in self._projected_missing_fields:
                # An identity partition column that is not stored in the data file takes its value from the partition
                projected_value = self._projected_missing_fields[field.field_id]
                # A null can fill a required field only where its parent struct is null as well
                parent_is_null = not isinstance(struct_array, pa.RecordBatch) and struct_array.null_count == len(struct_array)
                if projected_value is None and field.required and not parent_is_null:
                    raise ResolveError(f"Field is required, but its identity partition value is null: {field}")
                arrow_type = schema_to_pyarrow(field.field_type, include_field_ids=self._include_field_ids)
                # pyarrow-stubs lacks fallback overloads accepting a general DataType / Scalar
                field_arrays.append(
                    pa.repeat(pa.scalar(projected_value, type=arrow_type), len(struct_array))  # ty: ignore[no-matching-overload]
                )
                fields.append(self._construct_field(field, arrow_type))
            elif field.optional or default is not None:
                # When an optional field is added, or when a required field with a non-null default is added
                arrow_type = schema_to_pyarrow(field.field_type, include_field_ids=self._include_field_ids)
                if default is None:
                    field_arrays.append(pa.nulls(len(struct_array), type=arrow_type))  # ty: ignore[no-matching-overload]
                else:
                    field_arrays.append(
                        pa.repeat(pa.scalar(default, type=arrow_type), len(struct_array))  # ty: ignore[no-matching-overload]
                    )
                fields.append(self._construct_field(field, arrow_type))
            else:
                raise ResolveError(f"Field is required, and could not be found in the file: {field}")

        return pa.StructArray.from_arrays(
            arrays=field_arrays,
            fields=fields,
            # Casting a map aborts if its struct keys have a validity bitmap: https://github.com/apache/arrow/issues/51029
            # A struct without projected fields takes its length from the mask
            mask=struct_array.is_null()
            if isinstance(struct_array, pa.StructArray) and (struct_array.null_count or not field_arrays)
            else None,
        )

    def field(self, field: NestedField, _: pa.Array | None, field_array: pa.Array | None) -> pa.Array | None:
        return field_array

    def list(self, list_type: ListType, list_array: pa.Array | None, value_array: pa.Array | None) -> pa.Array | None:
        if isinstance(list_array, (pa.ListArray, pa.LargeListArray, pa.FixedSizeListArray)) and value_array is not None:
            list_initializer = pa.large_list if isinstance(list_array, pa.LargeListArray) else pa.list_
            value_array = self._cast_if_needed(list_type.element_field, value_array)
            # Casting the original list would match nested struct fields by name, so rebuild it around the projected values
            # Keep the validity and offsets buffers of the original array, otherwise null lists become empty lists
            if isinstance(list_array, pa.FixedSizeListArray):
                array_type = pa.list_(value_array.type, list_array.type.list_size)
                buffers = list_array.buffers()[:1]
            else:
                array_type = list_initializer(value_array.type)
                buffers = list_array.buffers()[:2]
            list_array = pa.Array.from_buffers(
                array_type,
                len(list_array),
                buffers,
                list_array.null_count,
                list_array.offset,
                [value_array],
            )
            arrow_field = list_initializer(self._construct_field(list_type.element_field, value_array.type))
            return list_array.cast(arrow_field)
        return None

    def map(
        self, map_type: MapType, map_array: pa.Array | None, key_result: pa.Array | None, value_result: pa.Array | None
    ) -> pa.Array | None:
        if isinstance(map_array, pa.MapArray) and key_result is not None and value_result is not None:
            key_result = self._cast_if_needed(map_type.key_field, key_result)
            value_result = self._cast_if_needed(map_type.value_field, value_result)
            arrow_field = pa.map_(
                cast(pa.DataType, self._construct_field(map_type.key_field, key_result.type)),
                cast(pa.DataType, self._construct_field(map_type.value_field, value_result.type)),
            )
            if not pa.types.is_nested(key_result.type) and not pa.types.is_dictionary(key_result.type):
                # A row filter leaves a validity bitmap on the keys, which aborts a later cast of the map in PyArrow < 26.
                # This can be removed once we require PyArrow >= 26: https://github.com/apache/arrow/issues/51029
                key_result = pa.Array.from_buffers(
                    key_result.type, len(key_result), [None, *key_result.buffers()[1:]], 0, key_result.offset
                )
            # Arrow does not allow reordering of fields, therefore we have to copy the array :(
            entries = pa.StructArray.from_arrays(
                [key_result, value_result], fields=[arrow_field.key_field, arrow_field.item_field]
            )
            # Keep the validity and offsets buffers of the original array, otherwise null maps become empty maps
            return pa.Array.from_buffers(
                arrow_field,
                len(map_array),
                map_array.buffers()[:2],
                map_array.null_count,
                map_array.offset,
                [entries],
            )
        return None

    def primitive(self, _: PrimitiveType, array: pa.Array | None) -> pa.Array | None:
        return array


class ArrowAccessor(PartnerAccessor[pa.Array]):
    file_schema: Schema

    def __init__(self, file_schema: Schema):
        self.file_schema = file_schema

    def schema_partner(self, partner: pa.Array | None) -> pa.Array | None:
        return partner

    def field_partner(self, partner_struct: pa.Array | None, field_id: int, _: str) -> pa.Array | None:
        if partner_struct is not None:
            # use the field name from the file schema
            try:
                name = self.file_schema.find_field(field_id).name
            except ValueError:
                return None

            if isinstance(partner_struct, pa.StructArray):
                return partner_struct.field(name)
            if isinstance(partner_struct, pa.Table):
                return partner_struct.column(name).combine_chunks()
            if isinstance(partner_struct, pa.RecordBatch):
                return partner_struct.column(name)
            raise ValueError(f"Cannot find {name} in expected partner_struct type {type(partner_struct)}")

        return None

    def list_element_partner(self, partner_list: pa.Array | None) -> pa.Array | None:
        return partner_list.values if isinstance(partner_list, (pa.ListArray, pa.LargeListArray, pa.FixedSizeListArray)) else None

    def map_key_partner(self, partner_map: pa.Array | None) -> pa.Array | None:
        return partner_map.keys if isinstance(partner_map, pa.MapArray) else None

    def map_value_partner(self, partner_map: pa.Array | None) -> pa.Array | None:
        return partner_map.items if isinstance(partner_map, pa.MapArray) else None


def _primitive_to_physical(iceberg_type: PrimitiveType) -> str:
    return visit(iceberg_type, _PRIMITIVE_TO_PHYSICAL_TYPE_VISITOR)


class PrimitiveToPhysicalType(SchemaVisitorPerPrimitiveType[str]):
    def schema(self, schema: Schema, struct_result: str) -> str:
        raise ValueError(f"Expected primitive-type, got: {schema}")

    def struct(self, struct: StructType, field_results: builtins.list[str]) -> str:
        raise ValueError(f"Expected primitive-type, got: {struct}")

    def field(self, field: NestedField, field_result: str) -> str:
        raise ValueError(f"Expected primitive-type, got: {field}")

    def list(self, list_type: ListType, element_result: str) -> str:
        raise ValueError(f"Expected primitive-type, got: {list_type}")

    def map(self, map_type: MapType, key_result: str, value_result: str) -> str:
        raise ValueError(f"Expected primitive-type, got: {map_type}")

    def visit_fixed(self, fixed_type: FixedType) -> str:
        return "FIXED_LEN_BYTE_ARRAY"

    def visit_decimal(self, decimal_type: DecimalType) -> str:
        return "INT32" if decimal_type.precision <= 9 else "INT64" if decimal_type.precision <= 18 else "FIXED_LEN_BYTE_ARRAY"

    def visit_boolean(self, boolean_type: BooleanType) -> str:
        return "BOOLEAN"

    def visit_integer(self, integer_type: IntegerType) -> str:
        return "INT32"

    def visit_long(self, long_type: LongType) -> str:
        return "INT64"

    def visit_float(self, float_type: FloatType) -> str:
        return "FLOAT"

    def visit_double(self, double_type: DoubleType) -> str:
        return "DOUBLE"

    def visit_date(self, date_type: DateType) -> str:
        return "INT32"

    def visit_time(self, time_type: TimeType) -> str:
        return "INT64"

    def visit_timestamp(self, timestamp_type: TimestampType) -> str:
        return "INT64"

    def visit_timestamp_ns(self, timestamp_type: TimestampNanoType) -> str:
        return "INT64"

    def visit_timestamptz(self, timestamptz_type: TimestamptzType) -> str:
        return "INT64"

    def visit_timestamptz_ns(self, timestamptz_ns_type: TimestamptzNanoType) -> str:
        return "INT64"

    def visit_string(self, string_type: StringType) -> str:
        return "BYTE_ARRAY"

    def visit_uuid(self, uuid_type: UUIDType) -> str:
        return "FIXED_LEN_BYTE_ARRAY"

    def visit_binary(self, binary_type: BinaryType) -> str:
        return "BYTE_ARRAY"

    def visit_unknown(self, unknown_type: UnknownType) -> str:
        return "UNKNOWN"

    def visit_geometry(self, geometry_type: GeometryType) -> str:
        return "BYTE_ARRAY"

    def visit_geography(self, geography_type: GeographyType) -> str:
        return "BYTE_ARRAY"


_PRIMITIVE_TO_PHYSICAL_TYPE_VISITOR = PrimitiveToPhysicalType()


class StatsAggregator:
    current_min: Any
    current_max: Any
    trunc_length: int | None

    def __init__(self, iceberg_type: PrimitiveType, physical_type_string: str, trunc_length: int | None = None) -> None:
        self.current_min = None
        self.current_max = None
        self.trunc_length = trunc_length

        expected_physical_type = _primitive_to_physical(iceberg_type)

        # TODO: Refactor to use promotion logic
        if expected_physical_type != physical_type_string:
            # Allow promotable physical types
            # INT32 -> INT64 and FLOAT -> DOUBLE are safe type casts
            if (
                (physical_type_string == "INT32" and expected_physical_type == "INT64")
                or (physical_type_string == "FLOAT" and expected_physical_type == "DOUBLE")
                # Allow DECIMAL to be stored as FIXED_LEN_BYTE_ARRAY, INT32 or INT64, also after its precision is widened
                or (isinstance(iceberg_type, DecimalType) and physical_type_string in ("FIXED_LEN_BYTE_ARRAY", "INT32", "INT64"))
            ):
                pass
            else:
                raise ValueError(
                    f"Unexpected physical type {physical_type_string} for {iceberg_type}, expected {expected_physical_type}"
                )

        self.primitive_type = iceberg_type

    def serialize(self, value: Any) -> bytes:
        return cast(bytes, to_bytes(self.primitive_type, value))

    def update_min(self, val: Any | None) -> None:
        if self.current_min is None:
            self.current_min = val
        elif val is not None:
            self.current_min = min(self.current_min, val)
            if isinstance(val, float) and val == 0.0 and math.copysign(1.0, val) < 0 and self.current_min == 0.0:
                # min keeps the existing zero on a tie, but bounds must order -0.0 below 0.0
                self.current_min = val

    def update_max(self, val: Any | None) -> None:
        if self.current_max is None:
            self.current_max = val
        elif val is not None:
            self.current_max = max(self.current_max, val)
            if isinstance(val, float) and val == 0.0 and math.copysign(1.0, val) > 0 and self.current_max == 0.0:
                # max keeps the existing zero on a tie, but bounds must order -0.0 below 0.0
                self.current_max = val

    def min_as_bytes(self) -> bytes | None:
        if self.current_min is None:
            return None

        return self.serialize(
            self.current_min
            if self.trunc_length is None
            else TruncateTransform(width=self.trunc_length).transform(self.primitive_type)(self.current_min)
        )

    def max_as_bytes(self) -> bytes | None:
        if self.current_max is None:
            return None

        if self.primitive_type == StringType():
            if not isinstance(self.current_max, str):
                raise ValueError("Expected the current_max to be a string")
            s_result = truncate_upper_bound_text_string(self.current_max, self.trunc_length)
            return self.serialize(s_result) if s_result is not None else None
        if self.primitive_type == BinaryType():
            if not isinstance(self.current_max, bytes):
                raise ValueError("Expected the current_max to be bytes")
            b_result = truncate_upper_bound_binary_string(self.current_max, self.trunc_length)
            return self.serialize(b_result) if b_result is not None else None
        if self.trunc_length is not None:
            raise ValueError(f"{self.primitive_type} cannot be truncated")
        return self.serialize(self.current_max)


DEFAULT_TRUNCATION_LENGTH = 16
TRUNCATION_EXPR = r"^truncate\((\d+)\)$"


class MetricModeTypes(Enum):
    TRUNCATE = "truncate"
    NONE = "none"
    COUNTS = "counts"
    FULL = "full"


@dataclass(frozen=True)
class MetricsMode(Singleton):
    type: MetricModeTypes
    length: int | None = None


def match_metrics_mode(mode: str) -> MetricsMode:
    sanitized_mode = mode.strip().lower()
    if sanitized_mode.startswith("truncate"):
        m = re.match(TRUNCATION_EXPR, sanitized_mode)
        if m:
            length = int(m[1])
            if length < 1:
                raise ValueError("Truncation length must be larger than 0")
            return MetricsMode(MetricModeTypes.TRUNCATE, int(m[1]))
        raise ValueError(f"Malformed truncate: {mode}")
    if sanitized_mode == "none":
        return MetricsMode(MetricModeTypes.NONE)
    if sanitized_mode == "counts":
        return MetricsMode(MetricModeTypes.COUNTS)
    if sanitized_mode == "full":
        return MetricsMode(MetricModeTypes.FULL)
    raise ValueError(f"Unsupported metrics mode: {mode}")


class _LimitMetricsFieldIds(PreOrderSchemaVisitor[None]):
    """Collect the primitive field ids that get the default metrics mode.

    Mirrors Java's MetricsConfig.limitFieldIds: struct fields add their primitive children
    before descending into nested fields, and list and map add their primitive element, key,
    or value ids before descending.
    """

    limit: int
    field_ids: set[int]

    def __init__(self, limit: int) -> None:
        self.limit = limit
        self.field_ids = set()

    def _should_continue(self) -> bool:
        return len(self.field_ids) < self.limit

    def schema(self, schema: Schema, struct_result: Callable[[], None]) -> None:
        struct_result()

    def struct(self, struct: StructType, field_results: builtins.list[Callable[[], None]]) -> None:
        for field in struct.fields:
            if not self._should_continue():
                break
            if isinstance(field.field_type, PrimitiveType):
                self.field_ids.add(field.field_id)
        for field_result in field_results:
            if not self._should_continue():
                break
            field_result()

    def field(self, field: NestedField, field_result: Callable[[], None]) -> None:
        field_result()

    def list(self, list_type: ListType, element_result: Callable[[], None]) -> None:
        if self._should_continue() and isinstance(list_type.element_type, PrimitiveType):
            self.field_ids.add(list_type.element_id)
        element_result()

    def map(self, map_type: MapType, key_result: Callable[[], None], value_result: Callable[[], None]) -> None:
        if self._should_continue() and isinstance(map_type.key_type, PrimitiveType):
            self.field_ids.add(map_type.key_id)
        if self._should_continue() and isinstance(map_type.value_type, PrimitiveType):
            self.field_ids.add(map_type.value_id)
        key_result()
        value_result()

    def primitive(self, primitive: PrimitiveType) -> None:
        return None


def _limit_metrics_field_ids(schema: Schema, limit: int) -> set[int]:
    """Return the primitive field ids that get the default metrics mode, in schema order."""
    limiter = _LimitMetricsFieldIds(limit)
    pre_order_visit(schema, limiter)
    return limiter.field_ids


def _promote_to_include_bounds(mode: MetricsMode) -> MetricsMode:
    """Promote a metrics mode so that it includes bounds, mirroring Java's MetricsConfig.promoteToIncludeBounds."""
    if mode.type in [MetricModeTypes.NONE, MetricModeTypes.COUNTS]:
        return MetricsMode(MetricModeTypes.TRUNCATE, DEFAULT_TRUNCATION_LENGTH)
    return mode


@dataclass(frozen=True)
class StatisticsCollector:
    field_id: int
    iceberg_type: PrimitiveType
    mode: MetricsMode
    column_name: str


class PyArrowStatisticsCollector(PreOrderSchemaVisitor[list[StatisticsCollector]]):
    _field_id: int = 0
    _schema: Schema
    _properties: dict[str, str]
    _default_mode: str
    _configured_default: bool
    _inferred_field_ids: set[int]
    _sort_field_ids: frozenset[int]
    _partition_field_ids: frozenset[int]
    _collection_depth: int = 0

    def __init__(
        self,
        schema: Schema,
        properties: dict[str, str],
        sort_order: SortOrder | None = None,
        partition_spec: PartitionSpec | None = None,
    ):
        from pyiceberg.table import TableProperties

        self._schema = schema
        self._properties = properties
        self._configured_default = TableProperties.DEFAULT_WRITE_METRICS_MODE in self._properties
        self._default_mode = self._properties.get(
            TableProperties.DEFAULT_WRITE_METRICS_MODE, TableProperties.DEFAULT_WRITE_METRICS_MODE_DEFAULT
        )
        max_inferred = property_as_int(
            properties,
            TableProperties.METRICS_MAX_INFERRED_COLUMN_DEFAULTS,
            TableProperties.METRICS_MAX_INFERRED_COLUMN_DEFAULTS_DEFAULT,
        )
        if max_inferred < 0:
            logger.warning(
                "Invalid value for %s (negative): %s, falling back to %s",
                TableProperties.METRICS_MAX_INFERRED_COLUMN_DEFAULTS,
                max_inferred,
                TableProperties.METRICS_MAX_INFERRED_COLUMN_DEFAULTS_DEFAULT,
            )
            max_inferred = TableProperties.METRICS_MAX_INFERRED_COLUMN_DEFAULTS_DEFAULT
        self._inferred_field_ids = _limit_metrics_field_ids(schema, max_inferred)
        # Mirrors Java's MetricsConfig: only sort fields and partition fields whose
        # transform preserves order promote the metrics of their source column.
        self._sort_field_ids = (
            frozenset(field.source_id for field in sort_order.fields if field.transform.preserves_order)
            if sort_order is not None
            else frozenset()
        )
        self._partition_field_ids = (
            frozenset(field.source_id for field in partition_spec.fields if field.transform.preserves_order)
            if partition_spec is not None
            else frozenset()
        )

    def schema(
        self, schema: Schema, struct_result: Callable[[], builtins.list[StatisticsCollector]]
    ) -> builtins.list[StatisticsCollector]:
        return struct_result()

    def struct(
        self, struct: StructType, field_results: builtins.list[Callable[[], builtins.list[StatisticsCollector]]]
    ) -> builtins.list[StatisticsCollector]:
        return list(itertools.chain(*[result() for result in field_results]))

    def field(
        self, field: NestedField, field_result: Callable[[], builtins.list[StatisticsCollector]]
    ) -> builtins.list[StatisticsCollector]:
        self._field_id = field.field_id
        return field_result()

    def list(
        self, list_type: ListType, element_result: Callable[[], builtins.list[StatisticsCollector]]
    ) -> builtins.list[StatisticsCollector]:
        self._field_id = list_type.element_id
        self._collection_depth += 1
        try:
            return element_result()
        finally:
            self._collection_depth -= 1

    def map(
        self,
        map_type: MapType,
        key_result: Callable[[], builtins.list[StatisticsCollector]],
        value_result: Callable[[], builtins.list[StatisticsCollector]],
    ) -> builtins.list[StatisticsCollector]:
        self._collection_depth += 1
        try:
            self._field_id = map_type.key_id
            k = key_result()
            self._field_id = map_type.value_id
            v = value_result()
        finally:
            self._collection_depth -= 1
        return k + v

    def primitive(self, primitive: PrimitiveType) -> builtins.list[StatisticsCollector]:
        from pyiceberg.table import TableProperties

        column_name = self._schema.find_column_name(self._field_id)
        if column_name is None:
            return []

        col_mode = self._properties.get(f"{TableProperties.METRICS_MODE_COLUMN_CONF_PREFIX}.{column_name}")
        if col_mode:
            metrics_mode = match_metrics_mode(col_mode)
        elif not self._configured_default and self._field_id not in self._inferred_field_ids:
            # Columns past the limit keep their place in the plan without collecting metrics.
            metrics_mode = MetricsMode(MetricModeTypes.NONE)
        else:
            metrics_mode = match_metrics_mode(self._default_mode)

        if not col_mode and self._field_id in self._sort_field_ids:
            # Sort columns collect bounds by default; an explicit column mode, resolved
            # above, still wins. Mirrors Java's MetricsConfig.sortColumnModes.
            metrics_mode = _promote_to_include_bounds(metrics_mode)

        if self._field_id in self._partition_field_ids:
            # Forced even over an explicit column mode, as in Java's
            # MetricsConfig.partitionColumnModes, which is applied last.
            metrics_mode = MetricsMode(MetricModeTypes.FULL)

        if not isinstance(primitive, (StringType, BinaryType)) and metrics_mode.type == MetricModeTypes.TRUNCATE:
            metrics_mode = MetricsMode(MetricModeTypes.FULL)

        if self._collection_depth > 0 and metrics_mode.type in (MetricModeTypes.TRUNCATE, MetricModeTypes.FULL):
            # Bounds for list and map elements cannot be used for filtering and Java drops them
            metrics_mode = MetricsMode(MetricModeTypes.COUNTS)

        return [StatisticsCollector(field_id=self._field_id, iceberg_type=primitive, mode=metrics_mode, column_name=column_name)]


def compute_statistics_plan(
    schema: Schema,
    table_properties: dict[str, str],
    sort_order: SortOrder | None = None,
    partition_spec: PartitionSpec | None = None,
) -> dict[int, StatisticsCollector]:
    """
    Compute the statistics plan for all columns.

    The resulting list is assumed to have the same length and same order as the columns in the pyarrow table.
    This allows the list to map from the column index to the Iceberg column ID.
    For each element, the desired metrics collection that was provided by the user in the configuration
    is computed and then adjusted according to the data type of the column. For fields inside
    lists and maps the minimum and maximum values are not computed. And truncation is only applied to text
    or binary strings.

    Following Java's MetricsConfig, source columns of order-preserving sort fields are promoted
    to a mode that includes bounds (unless a mode is configured for the column), and source
    columns of order-preserving partition fields are forced to full metrics.

    Args:
        table_properties (from pyiceberg.table.metadata.TableMetadata): The Iceberg table metadata properties.
            They are required to compute the mapping of column position to iceberg schema type id. It's also
            used to set the mode for column metrics collection
        sort_order: The table's sort order, used to promote the metrics of its source columns.
        partition_spec: The table's partition spec, used to promote the metrics of its source columns.
    """
    stats_cols = pre_order_visit(schema, PyArrowStatisticsCollector(schema, table_properties, sort_order, partition_spec))
    result: dict[int, StatisticsCollector] = {}
    for stats_col in stats_cols:
        result[stats_col.field_id] = stats_col
    return result


@dataclass(frozen=True)
class ID2ParquetPath:
    field_id: int
    parquet_path: str


class ID2ParquetPathVisitor(PreOrderSchemaVisitor[list[ID2ParquetPath]]):
    _field_id: int = 0
    _path: builtins.list[str]

    def __init__(self) -> None:
        self._path = []

    def schema(self, schema: Schema, struct_result: Callable[[], builtins.list[ID2ParquetPath]]) -> builtins.list[ID2ParquetPath]:
        return struct_result()

    def struct(
        self, struct: StructType, field_results: builtins.list[Callable[[], builtins.list[ID2ParquetPath]]]
    ) -> builtins.list[ID2ParquetPath]:
        return list(itertools.chain(*[result() for result in field_results]))

    def field(
        self, field: NestedField, field_result: Callable[[], builtins.list[ID2ParquetPath]]
    ) -> builtins.list[ID2ParquetPath]:
        self._field_id = field.field_id
        self._path.append(field.name)
        result = field_result()
        self._path.pop()
        return result

    def list(
        self, list_type: ListType, element_result: Callable[[], builtins.list[ID2ParquetPath]]
    ) -> builtins.list[ID2ParquetPath]:
        self._field_id = list_type.element_id
        self._path.append("list.element")
        result = element_result()
        self._path.pop()
        return result

    def map(
        self,
        map_type: MapType,
        key_result: Callable[[], builtins.list[ID2ParquetPath]],
        value_result: Callable[[], builtins.list[ID2ParquetPath]],
    ) -> builtins.list[ID2ParquetPath]:
        self._field_id = map_type.key_id
        self._path.append("key_value.key")
        k = key_result()
        self._path.pop()
        self._field_id = map_type.value_id
        self._path.append("key_value.value")
        v = value_result()
        self._path.pop()
        return k + v

    def primitive(self, primitive: PrimitiveType) -> builtins.list[ID2ParquetPath]:
        return [ID2ParquetPath(field_id=self._field_id, parquet_path=".".join(self._path))]


def parquet_path_to_id_mapping(
    schema: Schema,
) -> dict[str, int]:
    """
    Compute the mapping of parquet column path to Iceberg ID.

    For each column, the parquet file metadata has a path_in_schema attribute that follows
    a specific naming scheme for nested columns. This function computes a mapping of
    the full paths to the corresponding Iceberg IDs.

    Args:
        schema (pyiceberg.schema.Schema): The current table schema.
    """
    result: dict[str, int] = {}
    for pair in pre_order_visit(schema, ID2ParquetPathVisitor()):
        result[pair.parquet_path] = pair.field_id
    return result


class _ArrowVisibleValuesAccessor(ArrowAccessor):
    """Partner accessor that only returns the child values that are visible through the parent array.

    ArrowAccessor returns the full child arrays, which can hold values outside of a slice or below a
    null parent. Those values are not written to the file, so they are left out here.
    """

    def field_partner(self, partner_struct: pa.Array | None, field_id: int, _: str) -> pa.Array | None:
        if not isinstance(partner_struct, (pa.StructArray, pa.RecordBatch)):
            return super().field_partner(partner_struct, field_id, _)

        try:
            name = self.file_schema.find_field(field_id).name
        except ValueError:
            return None

        if isinstance(partner_struct, pa.RecordBatch):
            index = partner_struct.schema.get_field_index(name)
            return partner_struct.column(index) if index >= 0 else None

        index = partner_struct.type.get_field_index(name)
        # struct_field also applies the validity of the parent struct
        return pc.struct_field(partner_struct, [index]) if index >= 0 else None

    def list_element_partner(self, partner_list: pa.Array | None) -> pa.Array | None:
        return (
            partner_list.flatten() if isinstance(partner_list, (pa.ListArray, pa.LargeListArray, pa.FixedSizeListArray)) else None
        )

    def map_key_partner(self, partner_map: pa.Array | None) -> pa.Array | None:
        entries = self._map_entries(partner_map)
        return entries.field(0) if entries is not None else None

    def map_value_partner(self, partner_map: pa.Array | None) -> pa.Array | None:
        entries = self._map_entries(partner_map)
        return entries.field(1) if entries is not None else None

    @staticmethod
    def _map_entries(partner_map: pa.Array | None) -> pa.StructArray | None:
        if not isinstance(partner_map, pa.MapArray):
            return None
        # flatten has no kernel for maps, so the map is read as a list of its entries
        entries_type = pa.list_(pa.struct([partner_map.type.key_field, partner_map.type.item_field]))
        return cast(pa.StructArray, cast(pa.ListArray, partner_map.cast(entries_type)).flatten())


class _NanValueCountVisitor(SchemaWithPartnerVisitor[pa.Array, None]):
    """Count the non-null NaN values of the float and double fields, including nested fields."""

    def __init__(self, field_ids: set[int]) -> None:
        self._field_ids = field_ids
        self._field_id_stack: list[int] = []
        self.nan_value_counts: dict[int, int] = {}

    def before_field(self, field: NestedField, field_partner: pa.Array | None) -> None:
        self._field_id_stack.append(field.field_id)

    def after_field(self, field: NestedField, field_partner: pa.Array | None) -> None:
        self._field_id_stack.pop()

    def schema(self, schema: Schema, schema_partner: pa.Array | None, struct_result: None) -> None:
        return None

    def struct(self, struct: StructType, struct_partner: pa.Array | None, field_results: builtins.list[None]) -> None:
        return None

    def field(self, field: NestedField, field_partner: pa.Array | None, field_result: None) -> None:
        return None

    def list(self, list_type: ListType, list_partner: pa.Array | None, element_result: None) -> None:
        return None

    def map(self, map_type: MapType, map_partner: pa.Array | None, key_result: None, value_result: None) -> None:
        return None

    def primitive(self, primitive: PrimitiveType, primitive_partner: pa.Array | None) -> None:
        field_id = self._field_id_stack[-1]
        if field_id in self._field_ids and primitive_partner is not None and pa.types.is_floating(primitive_partner.type):
            count = pc.sum(cast(Any, pc.is_nan(primitive_partner)), min_count=0).as_py()
            self.nan_value_counts[field_id] = self.nan_value_counts.get(field_id, 0) + count


def _nan_value_counts_from_arrow(
    table: pa.Table, schema: Schema, stats_columns: dict[int, StatisticsCollector]
) -> dict[int, int]:
    """Count the non-null NaN values of the float and double columns, including nested fields.

    PyArrow does not expose the NaN count of a Parquet column statistic, so the counts are taken
    from the data before it is written. Float and double fields inside structs, list elements,
    and map keys and values are counted as well. Columns that cannot be counted are left out,
    which only means the file cannot be pruned on NaN counts.

    Args:
        table (pyarrow.Table): The data that is written to the file.
        schema (Schema): The Iceberg schema of the file.
        stats_columns (dict[int, StatisticsCollector]): The statistics gathering plan.

    Returns:
        A mapping of Iceberg field ID to the number of non-null NaN values.
    """
    nan_field_ids = {
        field_id
        for field_id, stats_col in stats_columns.items()
        if isinstance(stats_col.iceberg_type, (FloatType, DoubleType)) and stats_col.mode != MetricsMode(MetricModeTypes.NONE)
    }
    if not nan_field_ids:
        return {}

    visitor = _NanValueCountVisitor(nan_field_ids)
    accessor = _ArrowVisibleValuesAccessor(schema)
    for batch in table.to_batches():
        visit_with_partner(schema, batch, visitor, accessor)

    return visitor.nan_value_counts


def _file_parquet_path_to_id_mapping(parquet_metadata: pq.FileMetaData, file_schema: Schema) -> dict[str, int]:
    """
    Compute the mapping of the parquet column paths of a file to the Iceberg IDs of its columns.

    Unlike `parquet_path_to_id_mapping`, the paths are the ones stored in the file, so a list element keeps
    the name that the file gives it. The IDs come from the schema of the file, so a column keeps its ID
    when the table has renamed it.

    Args:
        parquet_metadata (pyarrow.parquet.FileMetaData): The metadata of the parquet file.
        file_schema (pyiceberg.schema.Schema): The Iceberg schema of the file, as returned by
            `_check_pyarrow_schema_compatible`.
    """
    # The leaf fields of the file schema are in the same depth-first order as the parquet columns.
    # Note: `column(pos).path` spells the list element `item`, while `path_in_schema` (used for
    # the stats lookup) spells it `element`; the mapping is keyed by the file's own paths on purpose.
    field_ids = [pair.field_id for pair in pre_order_visit(file_schema, ID2ParquetPathVisitor())]
    paths = [parquet_metadata.schema.column(pos).path for pos in range(parquet_metadata.num_columns)]
    return dict(zip(paths, field_ids, strict=True))


def data_file_statistics_from_parquet_metadata(
    parquet_metadata: pq.FileMetaData,
    stats_columns: dict[int, StatisticsCollector],
    parquet_column_mapping: dict[str, int],
    nan_value_counts: dict[int, int] | None = None,
) -> DataFileStatistics:
    """
    Compute and return DataFileStatistics that includes the following.

    - record_count
    - column_sizes
    - value_counts
    - null_value_counts
    - nan_value_counts
    - column_aggregates
    - split_offsets

    Args:
        parquet_metadata (pyarrow.parquet.FileMetaData): A pyarrow metadata object.
        stats_columns (Dict[int, StatisticsCollector]): The statistics gathering plan. It is required to
            set the mode for column metrics collection
        parquet_column_mapping (Dict[str, int]): The mapping of the parquet file name to the field ID
        nan_value_counts (dict[int, int] | None): The NaN value counts computed from the data, if available
    """
    column_sizes: dict[int, int] = {}
    value_counts: dict[int, int] = {}
    split_offsets: list[int] = []

    null_value_counts: dict[int, int] = {}
    nan_value_counts = dict(nan_value_counts or {})

    col_aggs = {}

    invalidate_col: set[int] = set()
    invalidate_null_counts: set[int] = set()
    without_bounds: set[int] = set()
    for r in range(parquet_metadata.num_row_groups):
        # References:
        # https://github.com/apache/iceberg/blob/fc381a81a1fdb8f51a0637ca27cd30673bd7aad3/parquet/src/main/java/org/apache/iceberg/parquet/ParquetUtil.java#L232
        # https://github.com/apache/parquet-mr/blob/ac29db4611f86a07cc6877b416aa4b183e09b353/parquet-hadoop/src/main/java/org/apache/parquet/hadoop/metadata/ColumnChunkMetaData.java#L184

        row_group = parquet_metadata.row_group(r)

        data_offset = row_group.column(0).data_page_offset
        dictionary_offset = row_group.column(0).dictionary_page_offset

        if row_group.column(0).has_dictionary_page and dictionary_offset is not None and dictionary_offset < data_offset:
            split_offsets.append(dictionary_offset)
        else:
            split_offsets.append(data_offset)

        for pos in range(parquet_metadata.num_columns):
            column = row_group.column(pos)
            field_id = parquet_column_mapping[column.path_in_schema]

            stats_col = stats_columns[field_id]

            column_sizes.setdefault(field_id, 0)
            column_sizes[field_id] += column.total_compressed_size

            if stats_col.mode == MetricsMode(MetricModeTypes.NONE):
                continue

            value_counts[field_id] = value_counts.get(field_id, 0) + column.num_values

            statistics = column.statistics
            if statistics is not None:
                try:
                    has_null_count = bool(getattr(statistics, "has_null_count", False))
                    if has_null_count and statistics.null_count is not None:
                        null_value_counts[field_id] = null_value_counts.get(field_id, 0) + statistics.null_count
                    else:
                        invalidate_null_counts.add(field_id)

                    if stats_col.mode == MetricsMode(MetricModeTypes.COUNTS):
                        continue

                    if not statistics.has_min_max:
                        if not (has_null_count and statistics.null_count == column.num_values):
                            without_bounds.add(field_id)
                        continue

                    if field_id not in col_aggs:
                        try:
                            col_aggs[field_id] = StatsAggregator(
                                stats_col.iceberg_type, statistics.physical_type, stats_col.mode.length
                            )
                        except ValueError as e:
                            raise ValueError(f"{e} for column '{stats_col.column_name}'") from e

                    if isinstance(stats_col.iceberg_type, DecimalType) and statistics.physical_type != "FIXED_LEN_BYTE_ARRAY":
                        scale = stats_col.iceberg_type.scale
                        (
                            col_aggs[field_id].update_min(unscaled_to_decimal(statistics.min_raw, scale))
                            if statistics.min_raw is not None
                            else None
                        )
                        (
                            col_aggs[field_id].update_max(unscaled_to_decimal(statistics.max_raw, scale))
                            if statistics.max_raw is not None
                            else None
                        )
                    elif isinstance(
                        stats_col.iceberg_type,
                        (DateType, TimeType, TimestampType, TimestamptzType, TimestampNanoType, TimestamptzNanoType),
                    ):
                        # Read the stored days or time units: Python's date and datetime only hold years 1 to 9999.
                        # TIMESTAMP(MILLIS) files from add_files get their bounds in micros, the unit a scan returns.
                        scale = 1_000 if json.loads(statistics.logical_type.to_json()).get("timeUnit") == "milliseconds" else 1
                        min_raw, max_raw = statistics.min_raw, statistics.max_raw
                        col_aggs[field_id].update_min(min_raw * scale if min_raw is not None else None)
                        col_aggs[field_id].update_max(max_raw * scale if max_raw is not None else None)
                    else:
                        col_aggs[field_id].update_min(statistics.min)
                        col_aggs[field_id].update_max(statistics.max)

                except pyarrow.lib.ArrowNotImplementedError as e:
                    invalidate_col.add(field_id)
                    logger.warning(e)
            else:
                invalidate_col.add(field_id)
                logger.warning("PyArrow statistics missing for column %d when writing file", pos)

    split_offsets.sort()

    for field_id in invalidate_col:
        col_aggs.pop(field_id, None)
        null_value_counts.pop(field_id, None)

    for field_id in invalidate_null_counts:
        null_value_counts.pop(field_id, None)

    for field_id in without_bounds:
        col_aggs.pop(field_id, None)

    return DataFileStatistics(
        record_count=parquet_metadata.num_rows,
        column_sizes=column_sizes,
        value_counts=value_counts,
        null_value_counts=null_value_counts,
        nan_value_counts=nan_value_counts,
        column_aggregates=col_aggs,
        split_offsets=split_offsets,
    )


class ParquetFormatWriter(FileFormatWriter):
    """Writes Arrow tables to a Parquet file."""

    def __init__(
        self,
        output_file: OutputFile,
        file_schema: Schema,
        properties: Properties,
        key_metadata: StandardKeyMetadata | None = None,
        sort_order: SortOrder | None = None,
        partition_spec: PartitionSpec | None = None,
    ) -> None:
        self._output_file = output_file
        self._file_schema = file_schema
        self._writer: pq.ParquetWriter | None = None
        self._fos: OutputStream | None = None
        self._parquet_writer_kwargs = _get_parquet_writer_kwargs(properties)
        self._parquet_writer_kwargs["encryption_properties"] = _parquet_encryption_properties(key_metadata)
        self._stats_columns = compute_statistics_plan(file_schema, properties, sort_order, partition_spec)
        self._nan_value_counts: dict[int, int] = {}
        self._row_group_size = property_as_int(
            properties=properties,
            property_name=TableProperties.PARQUET_ROW_GROUP_LIMIT,
            default=TableProperties.PARQUET_ROW_GROUP_LIMIT_DEFAULT,
        )

    def write(self, table: pa.Table) -> None:
        if self._writer is None:
            fos = self._output_file.create(overwrite=True)
            try:
                self._writer = pq.ParquetWriter(
                    cast(IO[Any], fos),
                    schema=table.schema,
                    store_decimal_as_integer=True,
                    **self._parquet_writer_kwargs,
                )
            except Exception:
                fos.close()
                raise
            self._fos = fos
        self._writer.write(table, row_group_size=self._row_group_size)
        for field_id, count in _nan_value_counts_from_arrow(table, self._file_schema, self._stats_columns).items():
            self._nan_value_counts[field_id] = self._nan_value_counts.get(field_id, 0) + count

    def close(self) -> DataFileStatistics:
        if self._result is not None:
            return self._result
        if self._writer is None or self._fos is None:
            raise ValueError("Cannot close a writer that was never written to")
        with self._fos:
            self._writer.close()
            self._result = data_file_statistics_from_parquet_metadata(
                parquet_metadata=self._writer.writer.metadata,
                stats_columns=self._stats_columns,
                parquet_column_mapping=parquet_path_to_id_mapping(self._file_schema),
                nan_value_counts=self._nan_value_counts,
            )
        return self._result


class ParquetFormatModel(FileFormatModel):
    """Format model for Apache Parquet."""

    @property
    def format(self) -> FileFormat:
        return FileFormat.PARQUET

    def file_extension(self) -> str:
        return "parquet"

    def create_writer(
        self,
        output_file: OutputFile,
        file_schema: Schema,
        properties: Properties,
        key_metadata: StandardKeyMetadata | None = None,
        sort_order: SortOrder | None = None,
        partition_spec: PartitionSpec | None = None,
    ) -> ParquetFormatWriter:
        return ParquetFormatWriter(output_file, file_schema, properties, key_metadata, sort_order, partition_spec)

    def add_field_metadata(self, field: NestedField, metadata: dict[bytes, bytes], include_field_ids: bool) -> None:
        if include_field_ids:
            metadata[PYARROW_PARQUET_FIELD_ID_KEY] = str(field.field_id).encode()


FileFormatFactory.register(ParquetFormatModel())


def _metrics_properties_for_file_schema(properties: Properties, table_schema: Schema, file_schema: Schema) -> Properties:
    from pyiceberg.table import TableProperties

    file_properties = dict(properties)
    for field_id in file_schema.field_ids:
        table_column_name = table_schema.find_column_name(field_id)
        if col_mode := properties.get(f"{TableProperties.METRICS_MODE_COLUMN_CONF_PREFIX}.{table_column_name}"):
            file_column_name = file_schema.find_column_name(field_id)
            file_properties[f"{TableProperties.METRICS_MODE_COLUMN_CONF_PREFIX}.{file_column_name}"] = col_mode
    return file_properties


def write_file(io: FileIO, table_metadata: TableMetadata, tasks: Iterator[WriteTask]) -> Iterator[DataFile]:
    from pyiceberg.table import DOWNCAST_NS_TIMESTAMP_TO_US_ON_WRITE, TableProperties

    file_format = FileFormat(
        table_metadata.properties.get(
            TableProperties.WRITE_FILE_FORMAT,
            TableProperties.WRITE_FILE_FORMAT_DEFAULT,
        )
    )
    format_model = FileFormatFactory.get(file_format)
    location_provider = load_location_provider(table_location=table_metadata.location, table_properties=table_metadata.properties)

    def write_data_file(task: WriteTask) -> DataFile:
        table_schema = table_metadata.schema()
        if (sanitized_schema := sanitize_column_names(table_schema)) != table_schema:
            file_schema = sanitized_schema
            file_properties = _metrics_properties_for_file_schema(table_metadata.properties, table_schema, file_schema)
        else:
            file_schema = table_schema
            file_properties = table_metadata.properties

        downcast_ns_timestamp_to_us = Config().get_bool(DOWNCAST_NS_TIMESTAMP_TO_US_ON_WRITE) or False
        batches = [
            _to_requested_schema(
                requested_schema=file_schema,
                file_schema=task.schema,
                batch=batch,
                downcast_ns_timestamp_to_us=downcast_ns_timestamp_to_us,
                include_field_ids=True,
                format_model=format_model,
                use_write_default=True,
            )
            for batch in task.record_batches
        ]
        arrow_table = pa.Table.from_batches(batches)
        file_path = location_provider.new_data_location(
            data_file_name=task.generate_data_file_filename(format_model.file_extension()),
            partition_key=task.partition_key,
        )
        fo = io.new_output(file_path)
        key_metadata = _new_data_file_key_metadata(table_metadata)
        writer = format_model.create_writer(
            fo,
            file_schema,
            file_properties,
            key_metadata=key_metadata,
            sort_order=table_metadata.sort_order(),
            partition_spec=table_metadata.spec(),
        )
        with writer:
            writer.write(arrow_table)
        statistics = writer.result()

        return DataFile.from_args(
            content=DataFileContent.DATA,
            file_path=file_path,
            file_format=file_format,
            partition=task.partition_key.partition if task.partition_key else Record(),
            file_size_in_bytes=len(fo),
            # After this has been fixed:
            # https://github.com/apache/iceberg-python/issues/271
            # sort_order_id=task.sort_order_id,
            sort_order_id=None,
            # Just copy these from the table for now
            spec_id=table_metadata.default_spec_id,
            equality_ids=None,
            key_metadata=key_metadata.to_bytes() if key_metadata is not None else None,
            **statistics.to_serialized_dict(),
        )

    executor = ExecutorFactory.get_or_create()
    data_files = executor.map(write_data_file, tasks)

    return iter(data_files)


def bin_pack_arrow_table(tbl: pa.Table, target_file_size: int) -> Iterator[list[pa.RecordBatch]]:
    """Bin-pack ``tbl`` into groups of RecordBatches, each ~``target_file_size``.

    Note:
        ``target_file_size`` is measured in **uncompressed in-memory** Arrow bytes
        (``Table.nbytes`` / ``RecordBatch.nbytes``), not compressed on-disk Parquet
        bytes. The resulting Parquet file after compression (zstd by default,
        plus dictionary/RLE encoding) is typically 3-10× smaller than
        ``target_file_size``. This is a coarse proxy for the spec-defined
        ``write.target-file-size-bytes`` and will be tightened to true on-disk
        bytes once the writer is switched to a rolling-``ParquetWriter`` with
        ``OutputStream.tell()`` (#2998).
    """
    from pyiceberg.utils.bin_packing import PackingIterator

    if tbl.num_rows == 0:
        return iter(())
    if tbl.nbytes == 0:
        return iter([tbl.to_batches()])

    avg_row_size_bytes = tbl.nbytes / tbl.num_rows
    target_rows_per_file = max(1, int(target_file_size / avg_row_size_bytes))
    batches = tbl.to_batches(max_chunksize=target_rows_per_file)
    return PackingIterator(
        items=batches,
        target_weight=target_file_size,
        lookback=len(batches),  # ignore lookback
        weight_func=lambda x: x.nbytes,
        largest_bin_first=False,
    )


def bin_pack_record_batches(batches: Iterable[pa.RecordBatch], target_file_size: int) -> Iterator[list[pa.RecordBatch]]:
    """Microbatch a single-pass stream of RecordBatches into target-sized groups.

    Unlike :func:`bin_pack_arrow_table`, this consumes ``batches`` lazily and
    holds at most one in-flight buffer in memory, bounded by ``target_file_size``.
    Suitable for streaming inputs (``pa.RecordBatchReader``,
    ``Iterator[pa.RecordBatch]``) where the total size is unknown up front and
    the caller cannot afford to materialise the full dataset.

    Each yielded list of batches is intended to be written as a single Parquet
    data file. Bins are kept at or below ``target_file_size``: a batch that
    would push the buffer past the target is sliced with
    ``RecordBatch.slice`` (zero copy), so a single large batch is split across
    bins instead of forcing one oversized file. The exception is a single row
    larger than ``target_file_size``, which is kept whole in its own bin.
    Because this is single-pass FIFO accumulation (no lookback), the last bin
    may be smaller than ``target_file_size``.

    Rows are sliced by the batch's average row size, as in
    :func:`bin_pack_arrow_table`, and bins are accounted in those estimated
    bytes. Sizing slices by ``RecordBatch.slice(...).nbytes`` instead would
    count fixed per-batch buffers, such as a dictionary, in every slice, which
    degenerates to one row per bin when the dictionary alone exceeds the
    target.

    Note:
        ``target_file_size`` is measured in **uncompressed in-memory** Arrow
        bytes (``RecordBatch.nbytes``), not compressed on-disk Parquet bytes.
        The resulting Parquet file after compression is typically 3-10×
        smaller than ``target_file_size``. Matches the existing
        :func:`bin_pack_arrow_table` semantics; both will be tightened to true
        on-disk bytes once the writer is switched to a rolling-
        ``ParquetWriter`` with ``OutputStream.tell()`` (#2998).
    """
    buffer: list[pa.RecordBatch] = []
    buffer_bytes = 0.0
    for batch in batches:
        batch_bytes = batch.nbytes
        if batch.num_rows == 0:
            continue
        if batch_bytes == 0:
            buffer.append(batch)
            if buffer_bytes >= target_file_size:
                yield buffer
                buffer, buffer_bytes = [], 0.0
            continue
        offset = 0
        while offset < batch.num_rows:
            rows = min(batch.num_rows - offset, int(max(target_file_size - buffer_bytes, 0) * batch.num_rows / batch_bytes))
            if rows == 0 and buffer:
                yield buffer
                buffer, buffer_bytes = [], 0.0
                continue
            # A single row larger than the target is kept whole in its own bin.
            rows = max(rows, 1)
            buffer.append(batch.slice(offset, rows))
            buffer_bytes += batch_bytes * rows / batch.num_rows
            offset += rows
            if offset < batch.num_rows or buffer_bytes >= target_file_size:
                yield buffer
                buffer, buffer_bytes = [], 0.0
    if buffer:
        yield buffer


def _check_pyarrow_schema_compatible(
    requested_schema: Schema,
    provided_schema: pa.Schema,
    downcast_ns_timestamp_to_us: bool = False,
    format_version: TableVersion = TableProperties.DEFAULT_FORMAT_VERSION,
    name_mapping: NameMapping | None = None,
    projected_field_values: dict[int, Any] = EMPTY_DICT,
) -> Schema:
    """
    Check if the `requested_schema` is compatible with `provided_schema`.

    Two schemas are considered compatible when they are equal in terms of the Iceberg Schema type.
    If `provided_schema` lacks field IDs, its columns get them from `name_mapping`, which defaults to the names of
    `requested_schema`. A required field that is not inside an optional field can be missing from `provided_schema` when
    `projected_field_values` holds a non-null value for it, as the scan reads an identity partition value for a column
    missing from a data file.

    Returns:
        The Iceberg schema of `provided_schema`, with the field IDs of its columns.

    Raises:
        ValueError: If the schemas are not compatible.
    """
    if name_mapping is None:
        name_mapping = requested_schema.name_mapping

    try:
        iceberg_schema = pyarrow_to_schema(
            provided_schema,
            name_mapping=name_mapping,
            downcast_ns_timestamp_to_us=downcast_ns_timestamp_to_us,
            format_version=format_version,
        )
    except _DuplicateFieldIdError:
        # Two provided columns resolve to one field ID, which is not an extra-column problem
        raise
    except ValueError as e:
        schema_without_ids = _pyarrow_to_schema_without_ids(
            provided_schema, downcast_ns_timestamp_to_us=downcast_ns_timestamp_to_us, format_version=format_version
        )
        additional_names = set(schema_without_ids._name_to_id.keys()) - set(requested_schema._name_to_id.keys())
        if not additional_names:
            # The table has every file column, so keep the original error, such as a column the name mapping lacks
            raise
        raise ValueError(
            f"PyArrow table contains more columns: {', '.join(sorted(additional_names))}. "
            "Update the schema first (hint, use union_by_name)."
        ) from e
    _check_schema_compatible(requested_schema, iceberg_schema, projected_field_values)
    return iceberg_schema


@deprecated(deprecated_in="0.13.0", removed_in="0.14.0", help_message="Use parquet_file_to_data_file(...) instead")
def parquet_files_to_data_files(io: FileIO, table_metadata: TableMetadata, file_paths: Iterator[str]) -> Iterator[DataFile]:
    for file_path in file_paths:
        data_file = parquet_file_to_data_file(io=io, table_metadata=table_metadata, file_path=file_path)
        yield data_file


def parquet_file_to_data_file(io: FileIO, table_metadata: TableMetadata, file_path: str) -> DataFile:
    input_file = io.new_input(file_path)
    with input_file.open() as input_stream:
        parquet_metadata = pq.read_metadata(cast(IO[Any], input_stream))

    arrow_schema = parquet_metadata.schema.to_arrow_schema()

    if _has_any_field_ids(arrow_schema) and not visit_pyarrow(arrow_schema, _HasIds()):
        # The reader only reads the columns with field IDs, so the others would silently be read as null
        raise ValueError(
            f"Cannot add file {file_path}: it has field IDs on only some of its columns. "
            "Columns without a field ID would be read as null."
        )

    schema = table_metadata.schema()
    partition_spec = table_metadata.spec()
    # Local paths on Windows separate directories with a backslash
    is_local_path = _is_local_path(file_path) or not urlparse(file_path).scheme
    hive_path = file_path.replace(os.sep, "/") if is_local_path else file_path
    path_partition = partition_spec._partition_from_path(hive_path, schema)
    # The scan reads a column missing from the file as its identity partition value, so a path value can fill a required one.
    # A column in an optional struct is null in the rows where the struct is null, so its path value cannot fill a required one.
    path_values = (
        {
            field.source_id: path_partition[pos]
            for pos, field in enumerate(partition_spec.fields)
            if isinstance(field.transform, IdentityTransform)
        }
        if path_partition is not None
        else EMPTY_DICT
    )
    # Like the scan, use the table's name mapping, which keeps the old names of renamed columns.
    try:
        file_schema = _check_pyarrow_schema_compatible(
            schema,
            arrow_schema,
            format_version=table_metadata.format_version,
            name_mapping=table_metadata.name_mapping(),
            projected_field_values=path_values,
        )
    except _DuplicateFieldIdError as e:
        # Two file columns resolve to one field ID, for example the old and the new name of a renamed column.
        # Schema construction rejects the duplicate, so no file schema exists to inspect here.
        raise ValueError(f"Multiple file columns resolve to field ID {e.field_id}: {', '.join(sorted(e.field_names))}") from e

    # Uses the table metadata's current spec and sort order, so a file written under an
    # older spec is evaluated against the current one
    stats_columns = compute_statistics_plan(
        schema, table_metadata.properties, sort_order=table_metadata.sort_order(), partition_spec=table_metadata.spec()
    )
    parquet_column_mapping = _file_parquet_path_to_id_mapping(parquet_metadata, file_schema)
    if additional_paths := sorted(path for path, field_id in parquet_column_mapping.items() if field_id not in stats_columns):
        raise ValueError(
            f"PyArrow table contains more columns: {', '.join(additional_paths)}. "
            "Update the schema first (hint, use union_by_name)."
        )

    statistics = data_file_statistics_from_parquet_metadata(
        parquet_metadata=parquet_metadata,
        stats_columns=stats_columns,
        parquet_column_mapping=parquet_column_mapping,
    )
    partition = statistics.partition(partition_spec, schema)
    if path_partition is not None:
        # Identity values are constants in Java, so the path only supplies columns missing from the file
        file_field_ids = set(parquet_column_mapping.values())
        partition = Record(
            *[
                path_partition[pos] if field.source_id not in file_field_ids else partition[pos]
                for pos, field in enumerate(partition_spec.fields)
            ]
        )
    return DataFile.from_args(
        content=DataFileContent.DATA,
        file_path=file_path,
        file_format=FileFormat.PARQUET,
        partition=partition,
        file_size_in_bytes=len(input_file),
        sort_order_id=None,
        spec_id=table_metadata.default_spec_id,
        equality_ids=None,
        key_metadata=None,
        **statistics.to_serialized_dict(),
    )


ICEBERG_UNCOMPRESSED_CODEC = "uncompressed"
PYARROW_UNCOMPRESSED_CODEC = "none"
PYARROW_CODECS_WITH_LEVEL = {"gzip", "brotli", "zstd"}


def _get_parquet_writer_kwargs(table_properties: Properties) -> dict[str, Any]:
    from pyiceberg.table import TableProperties

    for key_pattern in [
        TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES,
        TableProperties.PARQUET_BLOOM_FILTER_MAX_BYTES,
        f"{TableProperties.PARQUET_BLOOM_FILTER_COLUMN_ENABLED_PREFIX}.*",
    ]:
        if unsupported_keys := fnmatch.filter(table_properties, key_pattern):
            warnings.warn(f"Parquet writer option(s) {unsupported_keys} not implemented", stacklevel=2)

    compression_codec = table_properties.get(TableProperties.PARQUET_COMPRESSION, TableProperties.PARQUET_COMPRESSION_DEFAULT)
    compression_level = property_as_int(
        properties=table_properties,
        property_name=TableProperties.PARQUET_COMPRESSION_LEVEL,
        default=TableProperties.PARQUET_COMPRESSION_LEVEL_DEFAULT,
    )
    # Like Java, the codec name is matched case-insensitively. PyArrow already does that for its other codec names.
    if compression_codec.lower() == ICEBERG_UNCOMPRESSED_CODEC:
        compression_codec = PYARROW_UNCOMPRESSED_CODEC
    # Like Java, only these codecs use the level. PyArrow raises an error if a codec does not support one.
    if compression_codec.lower() not in PYARROW_CODECS_WITH_LEVEL:
        compression_level = None

    kwargs: dict[str, Any] = {
        "compression": compression_codec,
        "compression_level": compression_level,
        "write_page_index": property_as_bool(
            properties=table_properties,
            property_name=TableProperties.PARQUET_PAGE_INDEX_ENABLED,
            default=TableProperties.PARQUET_PAGE_INDEX_ENABLED_DEFAULT,
        ),
        "data_page_size": property_as_int(
            properties=table_properties,
            property_name=TableProperties.PARQUET_PAGE_SIZE_BYTES,
            default=TableProperties.PARQUET_PAGE_SIZE_BYTES_DEFAULT,
        ),
        "dictionary_pagesize_limit": property_as_int(
            properties=table_properties,
            property_name=TableProperties.PARQUET_DICT_SIZE_BYTES,
            default=TableProperties.PARQUET_DICT_SIZE_BYTES_DEFAULT,
        ),
    }
    # pyarrow added max_rows_per_page, the per-page row limit, in 23.0.0.
    if tuple(map(int, pa.__version__.split(".")[:2])) >= (23, 0):
        kwargs["max_rows_per_page"] = property_as_int(
            properties=table_properties,
            property_name=TableProperties.PARQUET_PAGE_ROW_LIMIT,
            default=TableProperties.PARQUET_PAGE_ROW_LIMIT_DEFAULT,
        )
    elif TableProperties.PARQUET_PAGE_ROW_LIMIT in table_properties:
        warnings.warn(f"{TableProperties.PARQUET_PAGE_ROW_LIMIT} requires pyarrow >= 23.0.0", stacklevel=2)
    return kwargs


def _dataframe_to_data_files(
    table_metadata: TableMetadata,
    df: pa.Table | pa.RecordBatchReader,
    io: FileIO,
    write_uuid: uuid.UUID | None = None,
    counter: itertools.count[int] | None = None,
) -> Iterable[DataFile]:
    """Convert a PyArrow Table or RecordBatchReader into DataFiles.

    For a ``pa.Table`` the data is materialised in memory and bin-packed into
    target-sized files (with partition splitting if the table is partitioned).

    For a ``pa.RecordBatchReader`` batches are streamed and microbatched into
    target-sized files using bounded memory (see :func:`bin_pack_record_batches`).
    Streaming writes are currently only supported on unpartitioned tables;
    partitioned support is tracked in
    https://github.com/apache/iceberg-python/issues/2152.

    Returns:
        An iterable that supplies datafiles that represent the input data.
    """
    from pyiceberg.table import DOWNCAST_NS_TIMESTAMP_TO_US_ON_WRITE, TableProperties, WriteTask

    counter = counter or itertools.count(0)
    write_uuid = write_uuid or uuid.uuid4()
    target_file_size: int = property_as_int(
        properties=table_metadata.properties,
        property_name=TableProperties.WRITE_TARGET_FILE_SIZE_BYTES,
        default=TableProperties.WRITE_TARGET_FILE_SIZE_BYTES_DEFAULT,
    )
    # Cast view types to large_string and large_binary. PyArrow cannot yet
    # filter on view types or combine them with the string and binary columns
    # of other data files, so a table written with them could not be scanned
    # with a filter or deleted from. The view types can be kept once PyArrow
    # supports both. The cast also widens dictionary indices narrower than
    # 32 bits, see _keep_dictionary.
    arrow_schema = visit_pyarrow(df.schema, _ConvertViewTypes())
    if arrow_schema != df.schema:
        df = df.cast(arrow_schema)

    name_mapping = table_metadata.schema().name_mapping
    downcast_ns_timestamp_to_us = Config().get_bool(DOWNCAST_NS_TIMESTAMP_TO_US_ON_WRITE) or False
    task_schema = pyarrow_to_schema(
        df.schema,
        name_mapping=name_mapping,
        downcast_ns_timestamp_to_us=downcast_ns_timestamp_to_us,
        format_version=table_metadata.format_version,
    )

    if isinstance(df, pa.RecordBatchReader):
        if not table_metadata.spec().is_unpartitioned():
            raise NotImplementedError(
                "Writing a pa.RecordBatchReader to a partitioned table is not yet supported. "
                "Materialise the reader as a pa.Table first, or follow "
                "https://github.com/apache/iceberg-python/issues/2152 for partitioned streaming support."
            )
        yield from write_file(
            io=io,
            table_metadata=table_metadata,
            tasks=(
                WriteTask(write_uuid=write_uuid, task_id=next(counter), record_batches=batches, schema=task_schema)
                for batches in bin_pack_record_batches(df, target_file_size)
            ),
        )
        return

    if table_metadata.spec().is_unpartitioned():
        yield from write_file(
            io=io,
            table_metadata=table_metadata,
            tasks=(
                WriteTask(write_uuid=write_uuid, task_id=next(counter), record_batches=batches, schema=task_schema)
                for batches in bin_pack_arrow_table(df, target_file_size)
            ),
        )
    else:
        partitions = _determine_partitions(spec=table_metadata.spec(), schema=table_metadata.schema(), arrow_table=df)
        yield from write_file(
            io=io,
            table_metadata=table_metadata,
            tasks=(
                WriteTask(
                    write_uuid=write_uuid,
                    task_id=next(counter),
                    record_batches=batches,
                    partition_key=partition.partition_key,
                    schema=task_schema,
                )
                for partition in partitions
                for batches in bin_pack_arrow_table(partition.arrow_table_partition, target_file_size)
            ),
        )


@dataclass(frozen=True)
class _TablePartition:
    partition_key: PartitionKey
    arrow_table_partition: pa.Table


def _determine_partitions(spec: PartitionSpec, schema: Schema, arrow_table: pa.Table) -> Iterable[_TablePartition]:
    """Based on the iceberg table partition spec, filter the arrow table into partitions with their keys.

    Example:
    Input:
    An arrow table with partition key of ['n_legs', 'year'] and with data of
    {'year': [2020, 2022, 2022, 2021, 2022, 2022, 2022, 2019, 2021],
     'n_legs': [2, 2, 2, 4, 4, 4, 4, 5, 100],
     'animal': ["Flamingo", "Parrot", "Parrot", "Dog", "Horse", "Horse", "Horse","Brittle stars", "Centipede"]}.
    The algorithm:
    - We determine the set of unique partition keys
    - Then we produce a set of partitions by filtering on each of the combinations
    - We combine the chunks to create a copy to avoid GIL congestion on the original table
    """
    # Assign unique names to columns where the partition transform has been applied
    # to avoid conflicts with the data columns
    partition_fields: list[str] = []
    for field in spec.fields:
        name = f"_partition_{field.name}"
        while name in arrow_table.column_names or name in partition_fields:
            name = f"_{name}"
        partition_fields.append(name)

    for partition, name in zip(spec.fields, partition_fields, strict=True):
        if isinstance(partition.transform, VoidTransform):
            # Always null, and the source column may have been dropped from the schema
            arrow_table = arrow_table.append_column(name, pa.nulls(len(arrow_table)))
            continue
        source_field = schema.find_field(partition.source_id)
        field_array = _get_field_from_arrow_table(arrow_table, _field_path(schema, partition.source_id))
        partition_array = partition.transform.pyarrow_transform(source_field.field_type)(cast(pa.Array, field_array))
        # PyArrow has no group by or equality kernels for extension types such as arrow.uuid, so use their storage type
        if isinstance(partition_array.type, pa.BaseExtensionType):
            partition_array = partition_array.cast(partition_array.type.storage_type)
        # Arrow groups floats by their bits, but NaNs with any sign or payload are one partition value
        if pa.types.is_floating(partition_array.type):
            nan = pa.scalar(math.nan, type=partition_array.type)
            partition_array = pc.if_else(pc.is_nan(partition_array), nan, partition_array)
        arrow_table = arrow_table.append_column(name, partition_array)

    unique_partition_fields = arrow_table.select(partition_fields).group_by(partition_fields).aggregate([])

    for unique_partition in unique_partition_fields.to_pylist():
        partition_key = PartitionKey(
            field_values=[
                PartitionFieldValue(field=field, value=unique_partition[name])
                for field, name in zip(spec.fields, partition_fields, strict=True)
            ],
            partition_spec=spec,
            schema=schema,
        )
        filtered_table = arrow_table.filter(
            functools.reduce(
                operator.and_,
                [
                    _partition_value_filter(partition_field_name, unique_partition[partition_field_name])
                    for field, partition_field_name in zip(spec.fields, partition_fields, strict=True)
                ],
            )
        )
        filtered_table = filtered_table.drop_columns(partition_fields)

        # The combine_chunks seems to be counter-intuitive to do, but it actually returns
        # fresh buffers that don't interfere with each other when it is written out to file
        yield _TablePartition(
            partition_key=partition_key,
            arrow_table_partition=filtered_table.combine_chunks(),
        )


def _partition_value_filter(partition_field_name: str, value: Any) -> pc.Expression:
    """Build a filter that selects the rows of one partition value, where null and NaN never compare equal."""
    if value is None:
        return pc.field(partition_field_name).is_null()
    if isinstance(value, float) and math.isnan(value):
        return cast(pc.Expression, pc.is_nan(pc.field(partition_field_name)))
    if isinstance(value, float) and value == 0.0:
        # -0.0 and 0.0 are separate partitions but compare equal, so also match the sign (1 / -0.0 is -inf)
        field = pc.field(partition_field_name)
        return (field == value) & (pc.divide(pc.scalar(1.0), field) == math.copysign(math.inf, value))
    return pc.field(partition_field_name) == value


def _get_field_from_arrow_table(arrow_table: pa.Table, field_path: tuple[str, ...]) -> pa.ChunkedArray:
    """Get a field from an Arrow table, supporting both top-level fields and nested field paths.

    Args:
        arrow_table: The Arrow table containing the field
        field_path: The names from the top-level field down to the field (e.g., ("bar", "baz") for nested access)

    Returns:
        The field as a PyArrow ChunkedArray

    Raises:
        KeyError: If the field path cannot be resolved
    """
    # Get the top-level column from the table (e.g., "bar" from ("bar", "baz"))
    field_array = arrow_table[field_path[0]]
    if len(field_path) == 1:
        return field_array
    # Navigate into the struct using the remaining path parts
    return pc.struct_field(field_array, list(field_path[1:]))
