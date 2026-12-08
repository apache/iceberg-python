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
"""Read-only catalog for tables in the layout of Java's HadoopCatalog.

A table lives at ``<warehouse>/<namespace>.db/<table>`` and keeps its metadata in
``metadata/v<n>.metadata.json``, with ``metadata/version-hint.text`` naming the current version.
This module opens tables in that layout and leaves namespace and table administration unimplemented.
"""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

from typing_extensions import override

from pyiceberg.catalog import (
    WAREHOUSE_LOCATION,
    Catalog,
    MetastoreCatalog,
    PropertiesUpdateSummary,
)
from pyiceberg.exceptions import NoSuchNamespaceError, NoSuchTableError
from pyiceberg.partitioning import UNPARTITIONED_PARTITION_SPEC
from pyiceberg.serializers import FromInputFile
from pyiceberg.table import Table
from pyiceberg.table.sorting import UNSORTED_SORT_ORDER
from pyiceberg.typedef import EMPTY_DICT, Identifier, Properties

if TYPE_CHECKING:
    import pyarrow as pa

    from pyiceberg.io import FileIO
    from pyiceberg.partitioning import PartitionSpec
    from pyiceberg.schema import Schema
    from pyiceberg.table import CommitTableResponse
    from pyiceberg.table.sorting import SortOrder
    from pyiceberg.table.update import TableRequirement, TableUpdate
    from pyiceberg.view import View

VERSION_HINT = "version-hint.text"


class HadoopCatalog(MetastoreCatalog):
    """Catalog for reading tables stored in a warehouse without a metastore.

    Tables are read from ``<warehouse>/<namespace>.db/<table>``, matching Java's HadoopCatalog.
    The catalog is read-only: creating, committing, dropping and listing are not implemented yet.
    """

    def __init__(self, name: str, properties: Properties | None = None, **kwargs: str) -> None:
        super().__init__(name, **{**(properties or {}), **kwargs})

    @override
    def load_table(self, identifier: str | Identifier) -> Table:
        """Load a table by identifier, or by its location when a URI or an absolute path is given.

        Args:
            identifier (str | Identifier): Table identifier, or the table location.

        Returns:
            Table: The table at the identifier or location.

        Raises:
            NoSuchTableError: When the table has no ``metadata/version-hint.text`` or metadata file.
        """
        table_location = self._table_location(identifier)
        io = self._load_file_io(location=table_location)
        metadata_location = self._metadata_location(io, table_location, identifier)

        metadata = FromInputFile.table_metadata(io.new_input(metadata_location))
        return Table(
            identifier=self._identifier_from_location(identifier, table_location),
            metadata=metadata,
            metadata_location=metadata_location,
            io=self._load_file_io(location=metadata_location, table_properties=metadata.properties),
            catalog=self,
        )

    def _table_location(self, identifier: str | Identifier) -> str:
        if isinstance(identifier, str) and self._is_location(identifier):
            return identifier.rstrip("/")

        if not (warehouse := self.properties.get(WAREHOUSE_LOCATION)):
            raise ValueError(
                "A warehouse location is required to load a table by identifier, set it with the 'warehouse' property"
            )

        database_name, table_name = self.identifier_to_database_and_table(identifier)
        return f"{str(warehouse).rstrip('/')}/{database_name}.db/{table_name}"

    def _metadata_location(self, io: FileIO, table_location: str, identifier: str | Identifier) -> str:
        hint_location = f"{table_location}/metadata/{VERSION_HINT}"
        hint_file = io.new_input(hint_location)
        if not hint_file.exists():
            raise NoSuchTableError(f"Table does not exist: {identifier!r}, no {VERSION_HINT} at {hint_location}")

        with hint_file.open() as stream:
            version = stream.read().decode("utf-8").strip()
        if not version.isdigit():
            raise NoSuchTableError(f"Table does not exist: {identifier!r}, invalid version in {hint_location}: {version!r}")

        metadata_location = f"{table_location}/metadata/v{int(version)}.metadata.json"
        if not io.new_input(metadata_location).exists():
            raise NoSuchTableError(f"Table does not exist: {identifier!r}, no metadata file at {metadata_location}")
        return metadata_location

    @staticmethod
    def _is_location(identifier: str) -> bool:
        return "://" in identifier or identifier.startswith("/") or bool(os.path.splitdrive(identifier)[0])

    def _identifier_from_location(self, identifier: str | Identifier, table_location: str) -> Identifier:
        if not (isinstance(identifier, str) and self._is_location(identifier)):
            return Catalog.identifier_to_tuple(identifier)

        parts = [part for part in table_location.split("/") if part]
        table_name = parts[-1]
        namespace = parts[-2] if len(parts) > 1 else ""
        if namespace.endswith(".db"):
            namespace = namespace[: -len(".db")]
        return (namespace, table_name) if namespace else (table_name,)

    @override
    def create_table(
        self,
        identifier: str | Identifier,
        schema: Schema | pa.Schema,
        location: str | None = None,
        partition_spec: PartitionSpec = UNPARTITIONED_PARTITION_SPEC,
        sort_order: SortOrder = UNSORTED_SORT_ORDER,
        properties: Properties = EMPTY_DICT,
    ) -> Table:
        raise NotImplementedError("HadoopCatalog is read-only, creating a table is not implemented")

    @override
    def register_table(self, identifier: str | Identifier, metadata_location: str, overwrite: bool = False) -> Table:
        raise NotImplementedError("HadoopCatalog is read-only, registering a table is not implemented")

    @override
    def drop_table(self, identifier: str | Identifier) -> None:
        raise NotImplementedError("HadoopCatalog is read-only, dropping a table is not implemented")

    @override
    def rename_table(self, from_identifier: str | Identifier, to_identifier: str | Identifier) -> Table:
        raise NotImplementedError("HadoopCatalog is read-only, renaming a table is not implemented")

    @override
    def commit_table(
        self, table: Table, requirements: tuple[TableRequirement, ...], updates: tuple[TableUpdate, ...]
    ) -> CommitTableResponse:
        raise NotImplementedError("HadoopCatalog is read-only, committing a table is not implemented")

    @override
    def create_namespace(self, namespace: str | Identifier, properties: Properties = EMPTY_DICT) -> None:
        raise NotImplementedError("HadoopCatalog is read-only, creating a namespace is not implemented")

    @override
    def drop_namespace(self, namespace: str | Identifier) -> None:
        raise NotImplementedError("HadoopCatalog is read-only, dropping a namespace is not implemented")

    @override
    def list_tables(self, namespace: str | Identifier) -> list[Identifier]:
        raise NotImplementedError("HadoopCatalog is read-only, listing tables is not implemented")

    @override
    def list_namespaces(self, namespace: str | Identifier = ()) -> list[Identifier]:
        raise NotImplementedError("HadoopCatalog is read-only, listing namespaces is not implemented")

    @override
    def load_namespace_properties(self, namespace: str | Identifier) -> Properties:
        raise NoSuchNamespaceError(f"Namespace properties are not supported by HadoopCatalog: {namespace}")

    @override
    def update_namespace_properties(
        self, namespace: str | Identifier, removals: set[str] | None = None, updates: Properties = EMPTY_DICT
    ) -> PropertiesUpdateSummary:
        raise NotImplementedError("HadoopCatalog is read-only, updating namespace properties is not implemented")

    @override
    def view_exists(self, identifier: str | Identifier) -> bool:
        return False

    @override
    def list_views(self, namespace: str | Identifier) -> list[Identifier]:
        return []

    @override
    def load_view(self, identifier: str | Identifier) -> View:
        raise NotImplementedError("HadoopCatalog does not support views")

    @override
    def register_view(self, identifier: str | Identifier, metadata_location: str) -> View:
        raise NotImplementedError("HadoopCatalog does not support views")

    @override
    def drop_view(self, identifier: str | Identifier) -> None:
        raise NotImplementedError("HadoopCatalog does not support views")

    @override
    def rename_view(self, from_identifier: str | Identifier, to_identifier: str | Identifier) -> None:
        raise NotImplementedError("HadoopCatalog does not support views")
