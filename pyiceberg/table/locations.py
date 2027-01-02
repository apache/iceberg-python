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
import importlib
import logging
import re
import uuid
from abc import ABC, abstractmethod
from urllib.parse import urlparse

import mmh3

from pyiceberg.partitioning import PartitionKey
from pyiceberg.typedef import Properties
from pyiceberg.utils.properties import property_as_bool

logger = logging.getLogger(__name__)

# RFC 3986 section 3.1: scheme = ALPHA *( ALPHA / DIGIT / "+" / "-" / "." )
_URI_SCHEME = re.compile(r"[A-Za-z][A-Za-z0-9+.-]*:")
# A local Windows path starts with a drive letter, such as `C:\`, or is a UNC path, such as `\\server\share`.
_WINDOWS_PATH = re.compile(r"[A-Za-z]:[\\/]|\\\\")


def has_scheme(location: str) -> bool:
    """Return whether the location starts with a URI scheme such as `s3:`, `hdfs:` or `file:`."""
    return _URI_SCHEME.match(location) is not None


def _to_forward_slashes(location: str) -> str:
    """Return a local Windows path with `/` as the separator, and any other location as-is."""
    return location.replace("\\", "/") if _WINDOWS_PATH.match(location) else location


def resolve_location(table_location: str, location: str) -> str:
    """Resolve a location against the table location, as described in the spec's "Paths in Metadata" section.

    A location with a URI scheme is returned as-is. Otherwise, the table location and the location are joined by `/`.
    The separator is always added, so a table location ending with `/` or a location starting with `/` yields `//`.
    """
    if has_scheme(location):
        return location
    return f"{table_location}/{location}"


def relativize_location(table_location: str, location: str) -> str:
    """Relativize a location against the table location.

    If the location starts with the table location followed by `/`, the rest after that separator is returned.
    Otherwise, the location is returned as-is, including when the table location ends with `/`.
    """
    prefix = f"{table_location}/"
    if location.startswith(prefix):
        return location[len(prefix) :]
    return location


class LocationProvider(ABC):
    """A base class for location providers, that provide file locations for a table's write tasks.

    Args:
        table_location (str): The table's base storage location.
        table_properties (Properties): The table's properties.
    """

    table_location: str
    table_properties: Properties

    data_path: str
    metadata_path: str

    def __init__(self, table_location: str, table_properties: Properties):
        self.table_location = table_location
        self.table_properties = table_properties

        from pyiceberg.table import TableProperties

        if path := table_properties.get(TableProperties.WRITE_DATA_PATH):
            self.data_path = path.rstrip("/")
        else:
            self.data_path = f"{self.table_location.rstrip('/')}/data"

        if path := table_properties.get(TableProperties.WRITE_METADATA_PATH):
            self.metadata_path = path.rstrip("/")
        else:
            self.metadata_path = f"{self.table_location.rstrip('/')}/metadata"

    @abstractmethod
    def new_data_location(self, data_file_name: str, partition_key: PartitionKey | None = None) -> str:
        """Return a fully-qualified data file location for the given filename.

        Args:
            data_file_name (str): The name of the data file.
            partition_key (Optional[PartitionKey]): The data file's partition key. If None, the data is not partitioned.

        Returns:
            str: A fully-qualified location URI for the data file.
        """

    def new_table_metadata_file_location(self, new_version: int = 0) -> str:
        """Return a fully-qualified metadata file location for a new table version.

        Args:
            new_version (int): Version number of the metadata file.

        Returns:
            str: fully-qualified URI for the new table metadata file.

        Raises:
            ValueError: If the version is negative, or the metadata compression codec is not supported.
        """
        from pyiceberg.serializers import METADATA_FILE_EXTENSIONS
        from pyiceberg.table import TableProperties

        if new_version < 0:
            raise ValueError(f"Table metadata version: `{new_version}` must be a non-negative integer")

        codec = self.table_properties.get(TableProperties.METADATA_COMPRESSION, TableProperties.METADATA_COMPRESSION_DEFAULT)
        extension = METADATA_FILE_EXTENSIONS.get(codec.lower())
        if extension is None:
            raise ValueError(
                f"Invalid {TableProperties.METADATA_COMPRESSION}: {codec}, expected one of {', '.join(METADATA_FILE_EXTENSIONS)}"
            )

        file_name = f"{new_version:05d}-{uuid.uuid4()}{extension}.metadata.json"
        return self.new_metadata_location(file_name)

    def new_metadata_location(self, metadata_file_name: str) -> str:
        """Return a fully-qualified metadata file location for the given filename.

        Args:
            metadata_file_name (str): Name of the metadata file.

        Returns:
            str: A fully-qualified location URI for the metadata file.
        """
        return f"{self.metadata_path}/{metadata_file_name}"


class SimpleLocationProvider(LocationProvider):
    def __init__(self, table_location: str, table_properties: Properties):
        super().__init__(table_location, table_properties)

    def new_data_location(self, data_file_name: str, partition_key: PartitionKey | None = None) -> str:
        return (
            f"{self.data_path}/{partition_key.to_path()}/{data_file_name}"
            if partition_key
            else f"{self.data_path}/{data_file_name}"
        )


class ObjectStoreLocationProvider(LocationProvider):
    HASH_BINARY_STRING_BITS = 20
    ENTROPY_DIR_LENGTH = 4
    ENTROPY_DIR_DEPTH = 3

    _include_partition_paths: bool
    _path_context: str | None

    def __init__(self, table_location: str, table_properties: Properties):
        super().__init__(table_location, table_properties)
        from pyiceberg.table import TableProperties

        self._include_partition_paths = property_as_bool(
            self.table_properties,
            TableProperties.WRITE_OBJECT_STORE_PARTITIONED_PATHS,
            TableProperties.WRITE_OBJECT_STORE_PARTITIONED_PATHS_DEFAULT,
        )
        # Like Java, files of a data path outside the table location, which other tables may share,
        # go under the table's parent and table directory names after the hash.
        base_location = _to_forward_slashes(table_location).rstrip("/")
        data_path = _to_forward_slashes(self.data_path)
        self._path_context = (
            None
            if data_path == base_location or data_path.startswith(f"{base_location}/")
            else self._compute_path_context(table_location)
        )

    def new_data_location(self, data_file_name: str, partition_key: PartitionKey | None = None) -> str:
        if self._include_partition_paths and partition_key:
            return self.new_data_location(f"{partition_key.to_path()}/{data_file_name}")

        hashed_path = self._compute_hash(data_file_name)

        if self._path_context:
            return f"{self.data_path}/{hashed_path}/{self._path_context}/{data_file_name}"

        return (
            f"{self.data_path}/{hashed_path}/{data_file_name}"
            if self._include_partition_paths
            else f"{self.data_path}/{hashed_path}-{data_file_name}"
        )

    @staticmethod
    def _compute_path_context(table_location: str) -> str:
        """Return the names of the table location's parent directory and of the table location, such as `db/table`."""
        path = _to_forward_slashes(table_location).rstrip("/")
        # With a scheme, only the path counts, so neither the scheme nor a bucket or host gets into the context.
        # The path from urlparse would end at the first "#" or "?", which are valid in a location.
        if scheme := urlparse(path).scheme:
            path = path[len(scheme) + 1 :]
            if path.startswith("//"):
                path = path[2:].partition("/")[2]
        return "/".join([segment for segment in path.split("/") if segment][-2:])

    @staticmethod
    def _compute_hash(data_file_name: str) -> str:
        # Bitwise AND to combat sign-extension; bitwise OR to preserve leading zeroes that `bin` would otherwise strip.
        top_mask = 1 << ObjectStoreLocationProvider.HASH_BINARY_STRING_BITS
        hash_code = mmh3.hash(data_file_name) & (top_mask - 1) | top_mask
        return ObjectStoreLocationProvider._dirs_from_hash(bin(hash_code)[-ObjectStoreLocationProvider.HASH_BINARY_STRING_BITS :])

    @staticmethod
    def _dirs_from_hash(file_hash: str) -> str:
        """Divides hash into directories for optimized orphan removal operation using ENTROPY_DIR_DEPTH and ENTROPY_DIR_LENGTH."""
        total_entropy_length = ObjectStoreLocationProvider.ENTROPY_DIR_DEPTH * ObjectStoreLocationProvider.ENTROPY_DIR_LENGTH

        hash_with_dirs = [
            file_hash[i : i + ObjectStoreLocationProvider.ENTROPY_DIR_LENGTH]
            for i in range(0, total_entropy_length, ObjectStoreLocationProvider.ENTROPY_DIR_LENGTH)
        ]

        if len(file_hash) > total_entropy_length:
            hash_with_dirs.append(file_hash[total_entropy_length:])

        return "/".join(hash_with_dirs)


def _import_location_provider(
    location_provider_impl: str, table_location: str, table_properties: Properties
) -> LocationProvider | None:
    from pyiceberg.table import TableProperties

    try:
        path_parts = location_provider_impl.split(".")
        if len(path_parts) < 2:
            raise ValueError(
                f"{TableProperties.WRITE_PY_LOCATION_PROVIDER_IMPL} should be full path "
                f"(module.CustomLocationProvider), got: {location_provider_impl}"
            )
        module_name, class_name = ".".join(path_parts[:-1]), path_parts[-1]
        module = importlib.import_module(module_name)
        class_ = getattr(module, class_name)
        if not (isinstance(class_, type) and issubclass(class_, LocationProvider)):
            raise ValueError(
                f"{TableProperties.WRITE_PY_LOCATION_PROVIDER_IMPL} should be a subclass of LocationProvider, "
                f"got: {location_provider_impl}"
            )
        return class_(table_location, table_properties)
    except ModuleNotFoundError:
        logger.warning(
            "Could not initialize LocationProvider: %s",
            location_provider_impl,
            exc_info=logger.isEnabledFor(logging.DEBUG),
        )
        return None


def load_location_provider(table_location: str, table_properties: Properties) -> LocationProvider:
    from pyiceberg.table import TableProperties

    table_location = table_location.rstrip("/")

    if location_provider_impl := table_properties.get(TableProperties.WRITE_PY_LOCATION_PROVIDER_IMPL):
        if location_provider := _import_location_provider(location_provider_impl, table_location, table_properties):
            logger.info("Loaded LocationProvider: %s", location_provider_impl)
            return location_provider
        raise ValueError(f"Could not initialize LocationProvider: {location_provider_impl}")

    if property_as_bool(table_properties, TableProperties.OBJECT_STORE_ENABLED, TableProperties.OBJECT_STORE_ENABLED_DEFAULT):
        return ObjectStoreLocationProvider(table_location, table_properties)
    return SimpleLocationProvider(table_location, table_properties)
