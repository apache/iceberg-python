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
"""Base FileIO classes for implementing reading and writing table files.

The FileIO abstraction includes a subset of full filesystem implementations. Specifically,
Iceberg needs to read or write a file at a given location (as a seekable stream), as well
as check if a file exists. An implementation of the FileIO abstract base class is responsible
for returning an InputFile instance, an OutputFile instance, and deleting a file given
its location.
"""

from __future__ import annotations

import importlib
import logging
import os
import threading
import warnings
from abc import ABC, abstractmethod
from collections.abc import Callable
from io import SEEK_SET
from types import TracebackType
from typing import (
    ClassVar,
    Protocol,
    Self,
    runtime_checkable,
)
from urllib.parse import urlparse

from cachetools import TTLCache, cached

from pyiceberg.typedef import EMPTY_DICT, Properties
from pyiceberg.utils.properties import property_as_bool, property_as_float, property_as_int
from pyiceberg.utils.transient import _TransientStateMixin

logger = logging.getLogger(__name__)


def _is_local_path(path: str) -> bool:
    r"""Check if a path is a local filesystem path rather than a URI.

    Uses os.path.splitdrive to detect Windows drive letters (e.g. 'C:\\...')
    in a platform-aware way. On non-Windows systems, splitdrive always returns
    an empty drive component, so this only triggers on Windows.
    """
    drive, _ = os.path.splitdrive(path)
    return drive != ""


AWS_PROFILE_NAME = "client.profile-name"
AWS_REGION = "client.region"
AWS_ACCESS_KEY_ID = "client.access-key-id"
AWS_SECRET_ACCESS_KEY = "client.secret-access-key"
AWS_SESSION_TOKEN = "client.session-token"
AWS_ROLE_ARN = "client.role-arn"
AWS_ROLE_SESSION_NAME = "client.role-session-name"
AWS_ASSUME_ROLE_ARN = "client.assume-role.arn"
AWS_ASSUME_ROLE_SESSION_NAME = "client.assume-role.session-name"
S3_PROFILE_NAME = "s3.profile-name"
S3_ANONYMOUS = "s3.anonymous"
S3_ENDPOINT = "s3.endpoint"
S3_ACCESS_KEY_ID = "s3.access-key-id"
S3_SECRET_ACCESS_KEY = "s3.secret-access-key"
S3_SESSION_TOKEN = "s3.session-token"
S3_REGION = "s3.region"
S3_RESOLVE_REGION = "s3.resolve-region"
S3_SSL_CA_CERT = "s3.ssl.ca-cert"
S3_PROXY_URI = "s3.proxy-uri"
S3_CONNECT_TIMEOUT = "s3.connect-timeout"
S3_REQUEST_TIMEOUT = "s3.request-timeout"
S3_SIGNER = "s3.signer"
S3_REMOTE_SIGNING_ENABLED = "s3.remote-signing-enabled"
S3_SIGNER_URI = "s3.signer.uri"
S3_SIGNER_ENDPOINT = "s3.signer.endpoint"
S3_SIGNER_ENDPOINT_DEFAULT = "v1/aws/s3/sign"
SIGNER_URI = "signer.uri"
SIGNER_ENDPOINT = "signer.endpoint"
# The REST catalog sets these properties on the FileIO of a table, for the remote signer.
REMOTE_SIGNING_ENDPOINT = "rest.remote-signing.endpoint"
REMOTE_SIGNING_CONFIG = "rest.remote-signing.config"
S3_ROLE_ARN = "s3.role-arn"
S3_ROLE_SESSION_NAME = "s3.role-session-name"
S3_FORCE_VIRTUAL_ADDRESSING = "s3.force-virtual-addressing"
S3_RETRY_STRATEGY_IMPL = "s3.retry-strategy-impl"
S3_ALLOW_DELAYED_OPEN = "s3.allow-delayed-open"
S3_SERVER_SIDE_ENCRYPTION = "s3.server-side-encryption"
S3_SSE_KMS_KEY_ID = "s3.sse-kms-key-id"
S3_SSE_TYPE = "s3.sse.type"
S3_SSE_KEY = "s3.sse.key"
S3_PATH_STYLE_ACCESS = "s3.path-style-access"
S3_PROXY_ENDPOINT = "http-client.proxy-endpoint"
HTTP_CLIENT_TYPE = "http-client.type"
S3_APACHE_CONNECT_TIMEOUT_MS = "http-client.apache.connection-timeout-ms"
S3_APACHE_SOCKET_TIMEOUT_MS = "http-client.apache.socket-timeout-ms"
S3_URLCONNECTION_CONNECT_TIMEOUT_MS = "http-client.urlconnection.connection-timeout-ms"
S3_URLCONNECTION_SOCKET_TIMEOUT_MS = "http-client.urlconnection.socket-timeout-ms"

S3_SSE_TYPE_TO_ENCRYPTION = {
    "s3": "AES256",
    "kms": "aws:kms",
    "dsse-kms": "aws:kms:dsse",
}
HDFS_HOST = "hdfs.host"
HDFS_PORT = "hdfs.port"
HDFS_USER = "hdfs.user"
HDFS_KERB_TICKET = "hdfs.kerberos_ticket"
ADLS_CONNECTION_STRING = "adls.connection-string"
ADLS_CREDENTIAL = "adls.credential"
ADLS_ACCOUNT_NAME = "adls.account-name"
ADLS_ACCOUNT_KEY = "adls.account-key"
ADLS_SHARED_KEY_ACCOUNT_NAME = "adls.auth.shared-key.account.name"
ADLS_SHARED_KEY_ACCOUNT_KEY = "adls.auth.shared-key.account.key"
ADLS_SAS_TOKEN = "adls.sas-token"
ADLS_TENANT_ID = "adls.tenant-id"
ADLS_CLIENT_ID = "adls.client-id"
ADLS_CLIENT_SECRET = "adls.client-secret"
ADLS_ACCOUNT_HOST = "adls.account-host"
ADLS_BLOB_STORAGE_AUTHORITY = "adls.blob-storage-authority"
ADLS_DFS_STORAGE_AUTHORITY = "adls.dfs-storage-authority"
ADLS_BLOB_STORAGE_SCHEME = "adls.blob-storage-scheme"
ADLS_DFS_STORAGE_SCHEME = "adls.dfs-storage-scheme"
ADLS_TOKEN = "adls.token"
ADLS_ANON = "adls.anon"
GCS_TOKEN = "gcs.oauth2.token"
GCS_TOKEN_EXPIRES_AT_MS = "gcs.oauth2.token-expires-at"
GCS_PROJECT_ID = "gcs.project-id"
GCS_ACCESS = "gcs.access"
GCS_CONSISTENCY = "gcs.consistency"
GCS_CACHE_TIMEOUT = "gcs.cache-timeout"
GCS_REQUESTER_PAYS = "gcs.requester-pays"
GCS_USER_PROJECT = "gcs.user-project"
GCS_SESSION_KWARGS = "gcs.session-kwargs"
GCS_SERVICE_HOST = "gcs.service.host"
GCS_DEFAULT_LOCATION = "gcs.default-bucket-location"
GCS_VERSION_AWARE = "gcs.version-aware"
HF_ENDPOINT = "hf.endpoint"
HF_TOKEN = "hf.token"

IO_MANIFEST_CACHE_ENABLED = "io.manifest.cache-enabled"
IO_MANIFEST_CACHE_MAX_TOTAL_BYTES = "io.manifest.cache.max-total-bytes"
IO_MANIFEST_CACHE_MAX_CONTENT_LENGTH = "io.manifest.cache.max-content-length"
IO_MANIFEST_CACHE_EXPIRATION_INTERVAL_MS = "io.manifest.cache.expiration-interval-ms"

IO_MANIFEST_CACHE_MAX_TOTAL_BYTES_DEFAULT = 100 * 1024 * 1024
IO_MANIFEST_CACHE_MAX_CONTENT_LENGTH_DEFAULT = 8 * 1024 * 1024
IO_MANIFEST_CACHE_EXPIRATION_INTERVAL_MS_DEFAULT = 60_000


def _resolve_s3_properties(properties: Properties) -> Properties:
    resolved: Properties = dict(properties)

    if S3_FORCE_VIRTUAL_ADDRESSING not in resolved and resolved.get(S3_PATH_STYLE_ACCESS) not in (None, ""):
        virtual_addressing = not property_as_bool(resolved, S3_PATH_STYLE_ACCESS, False)
        resolved[S3_FORCE_VIRTUAL_ADDRESSING] = str(virtual_addressing).lower()

    if S3_PROXY_URI not in resolved and (proxy_endpoint := resolved.get(S3_PROXY_ENDPOINT)) not in (None, ""):
        resolved[S3_PROXY_URI] = proxy_endpoint

    # Java only applies the timeouts of the configured HTTP client, see HttpClientProperties#applyHttpClientConfigurations
    http_client_type = resolved.get(HTTP_CLIENT_TYPE) or "apache"
    if http_client_type == "urlconnection":
        connect_timeout_key, socket_timeout_key = S3_URLCONNECTION_CONNECT_TIMEOUT_MS, S3_URLCONNECTION_SOCKET_TIMEOUT_MS
    elif http_client_type == "apache":
        connect_timeout_key, socket_timeout_key = S3_APACHE_CONNECT_TIMEOUT_MS, S3_APACHE_SOCKET_TIMEOUT_MS
    else:
        raise ValueError(f"Unrecognized {HTTP_CLIENT_TYPE}: {http_client_type}")

    if S3_CONNECT_TIMEOUT not in resolved and (timeout_ms := property_as_float(resolved, connect_timeout_key)) is not None:
        resolved[S3_CONNECT_TIMEOUT] = str(timeout_ms / 1000)

    if S3_REQUEST_TIMEOUT not in resolved and (timeout_ms := property_as_float(resolved, socket_timeout_key)) is not None:
        resolved[S3_REQUEST_TIMEOUT] = str(timeout_ms / 1000)

    if S3_SERVER_SIDE_ENCRYPTION not in resolved and (sse_type := resolved.get(S3_SSE_TYPE)) not in (None, ""):
        normalized_sse_type = str(sse_type).lower()
        if normalized_sse_type != "none":
            if (encryption := S3_SSE_TYPE_TO_ENCRYPTION.get(normalized_sse_type)) is None:
                raise ValueError(f"Unsupported {S3_SSE_TYPE}: {sse_type}")
            resolved[S3_SERVER_SIDE_ENCRYPTION] = encryption
            if (
                normalized_sse_type in ("kms", "dsse-kms")
                and S3_SSE_KMS_KEY_ID not in resolved
                and (sse_key := resolved.get(S3_SSE_KEY)) not in (None, "")
            ):
                resolved[S3_SSE_KMS_KEY_ID] = sse_key

    return resolved


@runtime_checkable
class InputStream(Protocol):
    """A protocol for the file-like object returned by InputFile.open(...).

    This outlines the minimally required methods for a seekable input stream returned from an InputFile
    implementation's `open(...)` method. These methods are a subset of IOBase/RawIOBase.
    """

    @abstractmethod
    def read(self, size: int = 0, /) -> bytes: ...

    @abstractmethod
    def seek(self, offset: int, whence: int = SEEK_SET, /) -> int: ...

    @abstractmethod
    def tell(self) -> int: ...

    @abstractmethod
    def close(self) -> None: ...

    def __enter__(self) -> Self:
        """Provide setup when opening an InputStream using a 'with' statement."""

    @abstractmethod
    def __exit__(
        self, exctype: type[BaseException] | None, excinst: BaseException | None, exctb: TracebackType | None, /
    ) -> None:
        """Perform cleanup when exiting the scope of a 'with' statement."""


@runtime_checkable
class OutputStream(Protocol):  # pragma: no cover
    """A protocol for the file-like object returned by OutputFile.create(...).

    This outlines the minimally required methods for a writable output stream returned from an OutputFile
    implementation's `create(...)` method. These methods are a subset of IOBase/RawIOBase.
    """

    @abstractmethod
    def write(self, b: bytes, /) -> int: ...

    @abstractmethod
    def tell(self) -> int: ...

    @abstractmethod
    def close(self) -> None: ...

    @abstractmethod
    def __enter__(self) -> OutputStream:
        """Provide setup when opening an OutputStream using a 'with' statement."""

    @abstractmethod
    def __exit__(
        self, exctype: type[BaseException] | None, excinst: BaseException | None, exctb: TracebackType | None, /
    ) -> None:
        """Perform cleanup when exiting the scope of a 'with' statement."""


class InputFile(ABC):
    """A base class for InputFile implementations.

    Args:
        location (str): A URI or a path to a local file.

    Attributes:
        location (str): The URI or path to a local file for an InputFile instance.
        exists (bool): Whether the file exists or not.
    """

    def __init__(self, location: str):
        self._location = location

    @abstractmethod
    def __len__(self) -> int:
        """Return the total length of the file, in bytes."""

    @property
    def location(self) -> str:
        """The fully-qualified location of the input file."""
        return self._location

    @abstractmethod
    def exists(self) -> bool:
        """Check whether the location exists.

        Raises:
            PermissionError: If the file at self.location cannot be accessed due to a permission error.
        """

    @abstractmethod
    def open(self, seekable: bool = True) -> InputStream:
        """Return an object that matches the InputStream protocol.

        Args:
            seekable: If the stream should support seek, or if it is consumed sequential.

        Returns:
            InputStream: An object that matches the InputStream protocol.

        Raises:
            PermissionError: If the file at self.location cannot be accessed due to a permission error.
            FileNotFoundError: If the file at self.location does not exist.
        """


class OutputFile(ABC):
    """A base class for OutputFile implementations.

    Args:
        location (str): A URI or a path to a local file.

    Attributes:
        location (str): The URI or path to a local file for an OutputFile instance.
        exists (bool): Whether the file exists or not.
    """

    def __init__(self, location: str):
        self._location = location

    @abstractmethod
    def __len__(self) -> int:
        """Return the total length of the file, in bytes."""

    @property
    def location(self) -> str:
        """The fully-qualified location of the output file."""
        return self._location

    @abstractmethod
    def exists(self) -> bool:
        """Check whether the location exists.

        Raises:
            PermissionError: If the file at self.location cannot be accessed due to a permission error.
        """

    @abstractmethod
    def to_input_file(self) -> InputFile:
        """Return an InputFile for the location of this output file."""

    @abstractmethod
    def create(self, overwrite: bool = False) -> OutputStream:
        """Return an object that matches the OutputStream protocol.

        Args:
            overwrite (bool): If the file already exists at `self.location`
                and `overwrite` is False a FileExistsError should be raised.

        Returns:
            OutputStream: An object that matches the OutputStream protocol.

        Raises:
            PermissionError: If the file at self.location cannot be accessed due to a permission error.
            FileExistsError: If the file at self.location already exists and `overwrite=False`.
        """


def _cached_reader(io: FileIO) -> Callable[[str], bytes] | None:
    """Return a function that reads files through a cache bounded by total size and entry age, or None when disabled."""
    properties = io.properties
    if not property_as_bool(properties, IO_MANIFEST_CACHE_ENABLED, False):
        return None

    max_total_bytes: int = property_as_int(
        properties, IO_MANIFEST_CACHE_MAX_TOTAL_BYTES, IO_MANIFEST_CACHE_MAX_TOTAL_BYTES_DEFAULT
    )
    max_content_length: int = property_as_int(
        properties, IO_MANIFEST_CACHE_MAX_CONTENT_LENGTH, IO_MANIFEST_CACHE_MAX_CONTENT_LENGTH_DEFAULT
    )
    expiration_interval_ms: int = property_as_int(
        properties, IO_MANIFEST_CACHE_EXPIRATION_INTERVAL_MS, IO_MANIFEST_CACHE_EXPIRATION_INTERVAL_MS_DEFAULT
    )
    cache: TTLCache[str, bytes] = TTLCache(
        maxsize=max_total_bytes,
        ttl=expiration_interval_ms / 1000,
        # Files over max_content_length count as larger than the cache, so cached() does not keep them
        getsizeof=lambda data: len(data) if len(data) <= max_content_length else max_total_bytes + 1,
    )

    @cached(cache, lock=threading.Lock())
    def read(location: str) -> bytes:
        with io.new_input(location).open() as stream:
            return stream.read()

    return read


class FileIO(_TransientStateMixin, ABC):
    """A base class for FileIO implementations."""

    properties: Properties
    _transient_attrs: ClassVar[tuple[str, ...]] = ("_read_cached",)

    def __init__(self, properties: Properties = EMPTY_DICT):
        self.properties = properties
        self._init_transient()

    def _init_transient(self) -> None:
        # Unpickled FileIOs start with an empty cache
        self._read_cached = _cached_reader(self)

    @property
    def read_cached(self) -> Callable[[str], bytes] | None:
        """Return the function that reads files through the manifest cache, or None when the cache is disabled."""
        return self._read_cached

    def canonical_file_path(self, location: str) -> str:
        """Return a normalized key for the file this FileIO opens at ``location``.

        Only local path and file-URI spellings are normalized. Implementations
        whose path handling differs, such as different default schemes, should
        override this.
        """
        parsed = urlparse(location)
        if parsed.scheme == "file":
            local_path = parsed.path
            if parsed.netloc and parsed.netloc != "localhost":
                local_path = f"//{parsed.netloc}{local_path}"
            elif os.name == "nt" and len(local_path) >= 3 and local_path[0] == "/" and local_path[2] == ":":
                local_path = local_path[1:]
        elif parsed.scheme == "" or (len(location) >= 2 and location[1] == ":" and os.path.splitdrive(location)[0]):
            local_path = location
        else:
            return location
        return os.path.normcase(os.path.abspath(local_path))

    @abstractmethod
    def new_input(self, location: str) -> InputFile:
        """Get an InputFile instance to read bytes from the file at the given location.

        Args:
            location (str): A URI or a path to a local file.
        """

    @abstractmethod
    def new_output(self, location: str) -> OutputFile:
        """Get an OutputFile instance to write bytes to the file at the given location.

        Args:
            location (str): A URI or a path to a local file.
        """

    @abstractmethod
    def delete(self, location: str | InputFile | OutputFile) -> None:
        """Delete the file at the given path.

        Args:
            location (Union[str, InputFile, OutputFile]): A URI or a path to a local file--if an InputFile instance or
                an OutputFile instance is provided, the location attribute for that instance is used as the URI to delete.

        Raises:
            PermissionError: If the file at location cannot be accessed due to a permission error.
            FileNotFoundError: When the file at the provided location does not exist.
        """


LOCATION = "location"
WAREHOUSE = "warehouse"

ARROW_FILE_IO = "pyiceberg.io.pyarrow.PyArrowFileIO"
FSSPEC_FILE_IO = "pyiceberg.io.fsspec.FsspecFileIO"

# Mappings from the Java FileIO impl to a Python one. The list is ordered by preference.
# If an implementation isn't installed, it will fall back to the next one.
SCHEMA_TO_FILE_IO: dict[str, list[str]] = {
    "s3": [ARROW_FILE_IO, FSSPEC_FILE_IO],
    "s3a": [ARROW_FILE_IO, FSSPEC_FILE_IO],
    "s3n": [ARROW_FILE_IO, FSSPEC_FILE_IO],
    "oss": [ARROW_FILE_IO],
    "cos": [ARROW_FILE_IO],
    "cosn": [ARROW_FILE_IO],
    "gs": [ARROW_FILE_IO],
    "file": [ARROW_FILE_IO, FSSPEC_FILE_IO],
    "hdfs": [ARROW_FILE_IO],
    "viewfs": [ARROW_FILE_IO],
    "abfs": [FSSPEC_FILE_IO, ARROW_FILE_IO],
    "abfss": [FSSPEC_FILE_IO, ARROW_FILE_IO],
    "wasb": [FSSPEC_FILE_IO, ARROW_FILE_IO],
    "wasbs": [FSSPEC_FILE_IO, ARROW_FILE_IO],
    "hf": [FSSPEC_FILE_IO],
}


def _import_file_io(io_impl: str, properties: Properties) -> FileIO | None:
    try:
        path_parts = io_impl.split(".")
        if len(path_parts) < 2:
            raise ValueError(f"py-io-impl should be full path (module.CustomFileIO), got: {io_impl}")
        module_name, class_name = ".".join(path_parts[:-1]), path_parts[-1]
        module = importlib.import_module(module_name)
        class_ = getattr(module, class_name)
        if not (isinstance(class_, type) and issubclass(class_, FileIO)):
            raise ValueError(f"py-io-impl should be a subclass of FileIO, got: {io_impl}")
        return class_(properties)
    except ModuleNotFoundError:
        logger.warning("Could not initialize FileIO: %s", io_impl, exc_info=logger.isEnabledFor(logging.DEBUG))
        return None


PY_IO_IMPL = "py-io-impl"


def _infer_file_io_from_scheme(path: str, properties: Properties) -> FileIO | None:
    if _is_local_path(path):
        scheme = "file"
    else:
        parsed_url = urlparse(path)
        scheme = parsed_url.scheme

    if scheme:
        if file_ios := SCHEMA_TO_FILE_IO.get(scheme):
            for file_io_path in file_ios:
                if file_io := _import_file_io(file_io_path, properties):
                    return file_io
        else:
            warnings.warn(f"No preferred file implementation for scheme: {scheme}", stacklevel=2)
    return None


def load_file_io(properties: Properties = EMPTY_DICT, location: str | None = None) -> FileIO:
    # First look for the py-io-impl property to directly load the class
    if io_impl := properties.get(PY_IO_IMPL):
        if file_io := _import_file_io(io_impl, properties):
            logger.info("Loaded FileIO: %s", io_impl)
            return file_io
        raise ValueError(f"Could not initialize FileIO: {io_impl}")

    # Check the table location
    if location and (file_io := _infer_file_io_from_scheme(location, properties)):
        return file_io

    # Look at the schema of the warehouse
    if (warehouse_location := properties.get(WAREHOUSE)) and (
        file_io := _infer_file_io_from_scheme(warehouse_location, properties)
    ):
        return file_io

    try:
        # Default to PyArrow
        logger.info("Defaulting to PyArrow FileIO")
        from pyiceberg.io.pyarrow import PyArrowFileIO

        return PyArrowFileIO(properties)
    except ModuleNotFoundError as e:
        raise ModuleNotFoundError(
            "Could not load a FileIO, please consider installing one: "
            'pip3 install "pyiceberg[pyarrow]", for more options refer to the docs.'
        ) from e
