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
from __future__ import annotations

import math
import threading
import time
from collections.abc import Callable
from typing import TYPE_CHECKING

from cachetools import Cache, TTLCache
from typing_extensions import override

from pyiceberg.catalog import Catalog, PropertiesUpdateSummary
from pyiceberg.exceptions import TableAlreadyExistsError
from pyiceberg.partitioning import UNPARTITIONED_PARTITION_SPEC, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import CommitTableResponse, CreateTableTransaction, Table
from pyiceberg.table.sorting import UNSORTED_SORT_ORDER, SortOrder
from pyiceberg.table.update import TableRequirement, TableUpdate
from pyiceberg.typedef import EMPTY_DICT, Identifier, Properties
from pyiceberg.view import View
from pyiceberg.view.metadata import ViewVersion

if TYPE_CHECKING:
    import pyarrow as pa

CACHE_ENABLED = "cache-enabled"
CACHE_ENABLED_DEFAULT = False
CACHE_CASE_SENSITIVE = "cache.case-sensitive"
CACHE_CASE_SENSITIVE_DEFAULT = True
# Entries expire this long after their last access. 0 disables the cache, a negative value never expires entries.
CACHE_EXPIRATION_INTERVAL_MS = "cache.expiration-interval-ms"
CACHE_EXPIRATION_INTERVAL_MS_DEFAULT = 30_000


class CachingCatalog(Catalog):
    """Catalog that wraps another catalog to cache loaded tables.

    Cached tables are the instances returned by the wrapped catalog, so commits and refreshes through them keep the
    cached entry up to date. Changes made outside of the cached instance are not visible until the entry expires,
    is invalidated, or the table is refreshed.
    """

    def __init__(
        self,
        catalog: Catalog,
        case_sensitive: bool = CACHE_CASE_SENSITIVE_DEFAULT,
        expiration_interval_ms: int = CACHE_EXPIRATION_INTERVAL_MS_DEFAULT,
        timer: Callable[[], float] = time.monotonic,
    ):
        if expiration_interval_ms == 0:
            raise ValueError(f"When {CACHE_EXPIRATION_INTERVAL_MS} is set to 0, the catalog cache should be disabled")
        super().__init__(catalog.name, **catalog.properties)
        self._catalog = catalog
        self._case_sensitive = case_sensitive
        self._lock = threading.Lock()
        # Incremented on every invalidation, so a load that races with one is not cached
        self._generation = 0
        self._table_cache: Cache[Identifier, Table]
        if expiration_interval_ms > 0:
            self._table_cache = TTLCache(maxsize=math.inf, ttl=expiration_interval_ms / 1000, timer=timer)
        else:
            self._table_cache = Cache(maxsize=math.inf)

    def _canonicalize_identifier(self, identifier: str | Identifier) -> Identifier:
        identifier_tuple = self.identifier_to_tuple(identifier)
        if self._case_sensitive:
            return identifier_tuple
        return tuple(part.lower() for part in identifier_tuple)

    def _get_cached(self, identifier: Identifier) -> Table | None:
        with self._lock:
            table = self._table_cache.get(identifier)
            if table is not None:
                # Re-insert to expire after access rather than after write
                self._table_cache[identifier] = table
            return table

    def invalidate_table(self, identifier: str | Identifier) -> None:
        """Remove a table from the cache, so the next load fetches it from the wrapped catalog.

        Args:
            identifier (str | Identifier): Table identifier.
        """
        with self._lock:
            self._generation += 1
            self._table_cache.pop(self._canonicalize_identifier(identifier), None)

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
        canonicalized = self._canonicalize_identifier(identifier)
        if self._get_cached(canonicalized) is not None:
            raise TableAlreadyExistsError(f"Table already exists: {'.'.join(self.identifier_to_tuple(identifier))}")
        table = self._catalog.create_table(identifier, schema, location, partition_spec, sort_order, properties)
        with self._lock:
            self._table_cache[canonicalized] = table
        return table

    @override
    def create_table_transaction(
        self,
        identifier: str | Identifier,
        schema: Schema | pa.Schema,
        location: str | None = None,
        partition_spec: PartitionSpec = UNPARTITIONED_PARTITION_SPEC,
        sort_order: SortOrder = UNSORTED_SORT_ORDER,
        properties: Properties = EMPTY_DICT,
    ) -> CreateTableTransaction:
        # The table doesn't exist until the transaction commits, so the cache is left as is
        return self._catalog.create_table_transaction(identifier, schema, location, partition_spec, sort_order, properties)

    @override
    def load_table(self, identifier: str | Identifier) -> Table:
        canonicalized = self._canonicalize_identifier(identifier)
        if (cached := self._get_cached(canonicalized)) is not None:
            return cached
        with self._lock:
            generation = self._generation
        table = self._catalog.load_table(canonicalized)
        with self._lock:
            if generation != self._generation:
                return table
            # Keep the first instance if another thread loaded the table concurrently
            return self._table_cache.setdefault(canonicalized, table)

    @override
    def table_exists(self, identifier: str | Identifier) -> bool:
        if self._get_cached(self._canonicalize_identifier(identifier)) is not None:
            return True
        return self._catalog.table_exists(identifier)

    @override
    def view_exists(self, identifier: str | Identifier) -> bool:
        return self._catalog.view_exists(identifier)

    @override
    def namespace_exists(self, namespace: str | Identifier) -> bool:
        return self._catalog.namespace_exists(namespace)

    @override
    def register_table(self, identifier: str | Identifier, metadata_location: str, overwrite: bool = False) -> Table:
        table = self._catalog.register_table(identifier, metadata_location, overwrite)
        self.invalidate_table(identifier)
        return table

    @override
    def drop_table(self, identifier: str | Identifier) -> None:
        try:
            self._catalog.drop_table(identifier)
        finally:
            self.invalidate_table(identifier)

    @override
    def purge_table(self, identifier: str | Identifier) -> None:
        try:
            self._catalog.purge_table(identifier)
        finally:
            self.invalidate_table(identifier)

    @override
    def rename_table(self, from_identifier: str | Identifier, to_identifier: str | Identifier) -> Table:
        try:
            return self._catalog.rename_table(from_identifier, to_identifier)
        finally:
            self.invalidate_table(from_identifier)
            self.invalidate_table(to_identifier)

    @override
    def commit_table(
        self, table: Table, requirements: tuple[TableRequirement, ...], updates: tuple[TableUpdate, ...]
    ) -> CommitTableResponse:
        return self._catalog.commit_table(table, requirements, updates)

    @override
    def create_namespace(self, namespace: str | Identifier, properties: Properties = EMPTY_DICT) -> None:
        self._catalog.create_namespace(namespace, properties)

    @override
    def drop_namespace(self, namespace: str | Identifier) -> None:
        self._catalog.drop_namespace(namespace)

    @override
    def list_tables(self, namespace: str | Identifier) -> list[Identifier]:
        return self._catalog.list_tables(namespace)

    @override
    def list_namespaces(self, namespace: str | Identifier = ()) -> list[Identifier]:
        return self._catalog.list_namespaces(namespace)

    @override
    def list_views(self, namespace: str | Identifier) -> list[Identifier]:
        return self._catalog.list_views(namespace)

    @override
    def load_view(self, identifier: str | Identifier) -> View:
        return self._catalog.load_view(identifier)

    @override
    def load_namespace_properties(self, namespace: str | Identifier) -> Properties:
        return self._catalog.load_namespace_properties(namespace)

    @override
    def update_namespace_properties(
        self, namespace: str | Identifier, removals: set[str] | None = None, updates: Properties = EMPTY_DICT
    ) -> PropertiesUpdateSummary:
        return self._catalog.update_namespace_properties(namespace, removals, updates)

    @override
    def register_view(self, identifier: str | Identifier, metadata_location: str) -> View:
        return self._catalog.register_view(identifier, metadata_location)

    @override
    def drop_view(self, identifier: str | Identifier) -> None:
        self._catalog.drop_view(identifier)

    @override
    def create_view(
        self,
        identifier: str | Identifier,
        schema: Schema | pa.Schema,
        view_version: ViewVersion,
        location: str | None = None,
        properties: Properties = EMPTY_DICT,
    ) -> View:
        return self._catalog.create_view(identifier, schema, view_version, location, properties)

    @override
    def rename_view(self, from_identifier: str | Identifier, to_identifier: str | Identifier) -> None:
        self._catalog.rename_view(from_identifier, to_identifier)

    @override
    def replace_view(
        self,
        identifier: str | Identifier,
        schema: Schema | pa.Schema,
        view_version: ViewVersion,
        location: str | None = None,
        properties: Properties = EMPTY_DICT,
    ) -> View:
        return self._catalog.replace_view(identifier, schema, view_version, location, properties)

    @override
    def supports_server_side_planning(self, table_config: Properties = EMPTY_DICT) -> bool:
        return self._catalog.supports_server_side_planning(table_config)

    @override
    def close(self) -> None:
        with self._lock:
            self._table_cache.clear()
        self._catalog.close()

    def __repr__(self) -> str:
        """Return the string representation of the CachingCatalog class."""
        return f"{self.name} ({self.__class__} wrapping {self._catalog.__class__})"
