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

import itertools
import logging
import math
import random
import time
import uuid
import warnings
from abc import ABC, abstractmethod
from collections.abc import Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass
from functools import cached_property
from itertools import chain
from types import TracebackType
from typing import TYPE_CHECKING, Any, NamedTuple, Self, cast

from cachetools import LRUCache
from pydantic import Field

from pyiceberg.encryption.kms import KeyManagementClient
from pyiceberg.exceptions import CommitFailedException, CommitStateUnknownException, ValidationException
from pyiceberg.expressions import AlwaysFalse, AlwaysTrue, And, BooleanExpression, EqualTo, IsNaN, IsNull, Or, Reference
from pyiceberg.expressions.visitors import (
    ResidualEvaluator,
    _InclusiveMetricsEvaluator,
    bind,
    expression_evaluator,
    extract_field_ids,
    inclusive_projection,
    manifest_evaluator,
)
from pyiceberg.io import FileIO, load_file_io
from pyiceberg.manifest import (
    DataFile,
    DataFileContent,
    FileFormat,
    ManifestContent,
    ManifestEntry,
    ManifestEntryStatus,
    ManifestFile,
)
from pyiceberg.partitioning import (
    PARTITION_FIELD_ID_START,
    UNPARTITIONED_PARTITION_SPEC,
    PartitionField,
    PartitionKey,
    PartitionSpec,
    assign_fresh_partition_spec_ids,
)
from pyiceberg.schema import Schema, assign_fresh_schema_ids_for_replace
from pyiceberg.table.delete_file_index import DeleteFileIndex
from pyiceberg.table.inspect import InspectTable
from pyiceberg.table.labels import Labels
from pyiceberg.table.locations import LocationProvider, load_location_provider
from pyiceberg.table.maintenance import MaintenanceTable
from pyiceberg.table.metadata import (
    INITIAL_SEQUENCE_NUMBER,
    SUPPORTED_TABLE_FORMAT_VERSION,
    TableMetadata,
    TableMetadataV2,
    TableMetadataV3,
    _check_properties_format_version_compatibility,
)
from pyiceberg.table.metadata_columns import project_schema, split_selected_fields
from pyiceberg.table.name_mapping import NameMapping
from pyiceberg.table.refs import MAIN_BRANCH, SnapshotRef, SnapshotRefType
from pyiceberg.table.snapshots import (
    Operation,
    Snapshot,
    SnapshotLogEntry,
    ancestors_between_ids,
    is_ancestor_of,
    is_parent_ancestor_of,
)
from pyiceberg.table.sorting import UNSORTED_SORT_ORDER, SortOrder, assign_fresh_sort_order_ids
from pyiceberg.table.update import (
    AddPartitionSpecUpdate,
    AddSchemaUpdate,
    AddSnapshotUpdate,
    AddSortOrderUpdate,
    AssertCreate,
    AssertLastAssignedFieldId,
    AssertLastAssignedPartitionId,
    AssertRefSnapshotId,
    AssertTableUUID,
    AssignUUIDUpdate,
    RemovePropertiesUpdate,
    RemoveSnapshotRefUpdate,
    SetCurrentSchemaUpdate,
    SetDefaultSortOrderUpdate,
    SetDefaultSpecUpdate,
    SetLocationUpdate,
    SetPropertiesUpdate,
    SetSnapshotRefUpdate,
    TableRequirement,
    TableUpdate,
    UpdatesAndRequirements,
    UpgradeFormatVersionUpdate,
    update_table_metadata,
)
from pyiceberg.table.update.partition_statistics import UpdatePartitionStatistics
from pyiceberg.table.update.schema import UpdateSchema
from pyiceberg.table.update.snapshot import ManageSnapshots, UpdateSnapshot, _FastAppendFiles
from pyiceberg.table.update.sorting import UpdateSortOrder
from pyiceberg.table.update.spec import UpdateSpec
from pyiceberg.table.update.statistics import UpdateStatistics
from pyiceberg.transforms import IdentityTransform, VoidTransform
from pyiceberg.typedef import (
    EMPTY_DICT,
    ArrowStreamExportable,
    IcebergBaseModel,
    IcebergRootModel,
    Identifier,
    KeyDefaultDict,
    Properties,
    Record,
    TableVersion,
)
from pyiceberg.types import strtobool
from pyiceberg.utils.concurrent import ExecutorFactory
from pyiceberg.utils.config import Config
from pyiceberg.utils.properties import property_as_bool, property_as_int

if TYPE_CHECKING:
    import bodo.pandas as bd
    import daft
    import pandas as pd
    import polars as pl
    import pyarrow as pa
    import ray
    from duckdb import DuckDBPyConnection

    from pyiceberg.catalog import Catalog
    from pyiceberg.catalog.rest.scan_planning import RESTContentFile, RESTDeleteFile, RESTFileScanTask
    from pyiceberg.encryption.manager import EncryptionManager
    from pyiceberg.table.update.snapshot import _SnapshotProducer

logger = logging.getLogger(__name__)

ALWAYS_TRUE = AlwaysTrue()
DOWNCAST_NS_TIMESTAMP_TO_US_ON_WRITE = "downcast-ns-timestamp-to-us-on-write"


@dataclass()
class UpsertResult:
    """Summary the upsert operation."""

    rows_updated: int = 0
    rows_inserted: int = 0


class TableProperties:
    RESIDUAL_CACHE_MAX_SIZE = "read.residual-cache.max-size"
    RESIDUAL_CACHE_MAX_SIZE_DEFAULT = 128

    PARQUET_ROW_GROUP_SIZE_BYTES = "write.parquet.row-group-size-bytes"
    PARQUET_ROW_GROUP_SIZE_BYTES_DEFAULT = 128 * 1024 * 1024  # 128 MB

    PARQUET_ROW_GROUP_LIMIT = "write.parquet.row-group-limit"
    PARQUET_ROW_GROUP_LIMIT_DEFAULT = 1048576

    PARQUET_PAGE_SIZE_BYTES = "write.parquet.page-size-bytes"
    PARQUET_PAGE_SIZE_BYTES_DEFAULT = 1024 * 1024  # 1 MB

    PARQUET_PAGE_ROW_LIMIT = "write.parquet.page-row-limit"
    PARQUET_PAGE_ROW_LIMIT_DEFAULT = 20000

    PARQUET_PAGE_INDEX_ENABLED = "write.parquet.page-index-enabled"
    PARQUET_PAGE_INDEX_ENABLED_DEFAULT = True

    PARQUET_DICT_SIZE_BYTES = "write.parquet.dict-size-bytes"
    PARQUET_DICT_SIZE_BYTES_DEFAULT = 2 * 1024 * 1024  # 2 MB

    PARQUET_COMPRESSION = "write.parquet.compression-codec"
    PARQUET_COMPRESSION_DEFAULT = "zstd"

    PARQUET_COMPRESSION_LEVEL = "write.parquet.compression-level"
    PARQUET_COMPRESSION_LEVEL_DEFAULT = None

    PARQUET_BLOOM_FILTER_MAX_BYTES = "write.parquet.bloom-filter-max-bytes"
    PARQUET_BLOOM_FILTER_MAX_BYTES_DEFAULT = 1024 * 1024

    PARQUET_BLOOM_FILTER_COLUMN_ENABLED_PREFIX = "write.parquet.bloom-filter-enabled.column"
    PARQUET_BLOOM_FILTER_COLUMN_FPP_PREFIX = "write.parquet.bloom-filter-fpp.column"
    PARQUET_BLOOM_FILTER_COLUMN_NDV_PREFIX = "write.parquet.bloom-filter-ndv.column"
    PARQUET_COLUMN_STATS_ENABLED_PREFIX = "write.parquet.stats-enabled.column"
    PARQUET_COLUMN_COMPRESSION_CODEC_PREFIX = "write.parquet.compression-codec.column"
    PARQUET_COLUMN_COMPRESSION_LEVEL_PREFIX = "write.parquet.compression-level.column"
    PARQUET_DICT_ENCODING_ENABLED_COLUMN_PREFIX = "write.parquet.dict-encoding-enabled.column"

    WRITE_TARGET_FILE_SIZE_BYTES = "write.target-file-size-bytes"
    WRITE_TARGET_FILE_SIZE_BYTES_DEFAULT = 512 * 1024 * 1024  # 512 MB

    WRITE_AVRO_COMPRESSION = "write.avro.compression-codec"
    WRITE_AVRO_COMPRESSION_DEFAULT = "gzip"

    MANIFEST_COMPRESSION = "write.manifest.compression-codec"
    MANIFEST_COMPRESSION_DEFAULT = "gzip"

    DEFAULT_WRITE_METRICS_MODE = "write.metadata.metrics.default"
    DEFAULT_WRITE_METRICS_MODE_DEFAULT = "truncate(16)"

    METRICS_MODE_COLUMN_CONF_PREFIX = "write.metadata.metrics.column"
    METRICS_MAX_INFERRED_COLUMN_DEFAULTS = "write.metadata.metrics.max-inferred-column-defaults"
    METRICS_MAX_INFERRED_COLUMN_DEFAULTS_DEFAULT = 100

    # Prefixes of the properties keyed by column name, renamed or removed when the column is renamed or dropped
    COLUMN_PROPERTY_PREFIXES = (
        METRICS_MODE_COLUMN_CONF_PREFIX,
        PARQUET_BLOOM_FILTER_COLUMN_ENABLED_PREFIX,
        PARQUET_BLOOM_FILTER_COLUMN_FPP_PREFIX,
        PARQUET_BLOOM_FILTER_COLUMN_NDV_PREFIX,
        PARQUET_COLUMN_STATS_ENABLED_PREFIX,
        PARQUET_COLUMN_COMPRESSION_CODEC_PREFIX,
        PARQUET_COLUMN_COMPRESSION_LEVEL_PREFIX,
        PARQUET_DICT_ENCODING_ENABLED_COLUMN_PREFIX,
    )

    WRITE_PARTITION_SUMMARY_LIMIT = "write.summary.partition-limit"
    WRITE_PARTITION_SUMMARY_LIMIT_DEFAULT = 0

    WRITE_PY_LOCATION_PROVIDER_IMPL = "write.py-location-provider.impl"

    OBJECT_STORE_ENABLED = "write.object-storage.enabled"
    OBJECT_STORE_ENABLED_DEFAULT = False

    WRITE_OBJECT_STORE_PARTITIONED_PATHS = "write.object-storage.partitioned-paths"
    WRITE_OBJECT_STORE_PARTITIONED_PATHS_DEFAULT = True

    WRITE_DATA_PATH = "write.data.path"

    WRITE_FILE_FORMAT = "write.format.default"
    WRITE_FILE_FORMAT_DEFAULT = "parquet"
    WRITE_METADATA_PATH = "write.metadata.path"

    DELETE_MODE = "write.delete.mode"
    DELETE_MODE_COPY_ON_WRITE = "copy-on-write"
    DELETE_MODE_MERGE_ON_READ = "merge-on-read"
    DELETE_MODE_DEFAULT = DELETE_MODE_COPY_ON_WRITE

    DEFAULT_NAME_MAPPING = "schema.name-mapping.default"
    FORMAT_VERSION = "format-version"
    DEFAULT_FORMAT_VERSION: TableVersion = 2

    ENCRYPTION_KEY_ID = "encryption.key-id"
    ENCRYPTION_DATA_KEY_LENGTH = "encryption.data-key-length"
    ENCRYPTION_DATA_KEY_LENGTH_DEFAULT = 16

    MANIFEST_TARGET_SIZE_BYTES = "commit.manifest.target-size-bytes"
    MANIFEST_TARGET_SIZE_BYTES_DEFAULT = 8 * 1024 * 1024  # 8 MB

    MANIFEST_MIN_MERGE_COUNT = "commit.manifest.min-count-to-merge"
    MANIFEST_MIN_MERGE_COUNT_DEFAULT = 100

    MANIFEST_MERGE_ENABLED = "commit.manifest-merge.enabled"
    MANIFEST_MERGE_ENABLED_DEFAULT = True

    METADATA_COMPRESSION = "write.metadata.compression-codec"
    METADATA_COMPRESSION_DEFAULT = "none"

    METADATA_PREVIOUS_VERSIONS_MAX = "write.metadata.previous-versions-max"
    METADATA_PREVIOUS_VERSIONS_MAX_DEFAULT = 100

    METADATA_DELETE_AFTER_COMMIT_ENABLED = "write.metadata.delete-after-commit.enabled"
    METADATA_DELETE_AFTER_COMMIT_ENABLED_DEFAULT = False

    GC_ENABLED = "gc.enabled"
    GC_ENABLED_DEFAULT = True

    MAX_SNAPSHOT_AGE_MS = "history.expire.max-snapshot-age-ms"
    MAX_SNAPSHOT_AGE_MS_DEFAULT = 5 * 24 * 60 * 60 * 1000  # 5 days

    MIN_SNAPSHOTS_TO_KEEP = "history.expire.min-snapshots-to-keep"
    MIN_SNAPSHOTS_TO_KEEP_DEFAULT = 1

    COMMIT_NUM_RETRIES = "commit.retry.num-retries"
    COMMIT_NUM_RETRIES_DEFAULT = 4

    COMMIT_MIN_RETRY_WAIT_MS = "commit.retry.min-wait-ms"
    COMMIT_MIN_RETRY_WAIT_MS_DEFAULT = 100

    COMMIT_MAX_RETRY_WAIT_MS = "commit.retry.max-wait-ms"
    COMMIT_MAX_RETRY_WAIT_MS_DEFAULT = 60000

    COMMIT_TOTAL_RETRY_TIME_MS = "commit.retry.total-timeout-ms"
    COMMIT_TOTAL_RETRY_TIME_MS_DEFAULT = 1800000  # 30 minutes

    WRITE_DELETE_ISOLATION_LEVEL = "write.delete.isolation-level"
    WRITE_UPDATE_ISOLATION_LEVEL = "write.update.isolation-level"
    WRITE_ISOLATION_LEVEL_DEFAULT = "serializable"


class Transaction:
    _table: Table
    _autocommit: bool
    _updates: tuple[TableUpdate, ...]
    _requirements: tuple[TableRequirement, ...]

    def __init__(self, table: Table, autocommit: bool = False):
        """Open a transaction to stage and commit changes to a table.

        Args:
            table: The table that will be altered.
            autocommit: Option to automatically commit the changes when they are staged.
        """
        self._table = table
        self._autocommit = autocommit
        self._updates = ()
        self._requirements = ()
        self._snapshot_producers: list[_SnapshotProducer[Any]] = []
        self._failed = False

    @property
    def table_metadata(self) -> TableMetadata:
        if not self._updates:
            return self._table.metadata
        return update_table_metadata(self._table.metadata, self._updates)

    def __enter__(self) -> Self:
        """Start a transaction to update the table."""
        return self

    def __exit__(self, exctype: type[BaseException] | None, excinst: BaseException | None, exctb: TracebackType | None) -> None:
        """Close and commit the transaction if no exceptions have been raised."""
        if exctype is None and excinst is None and exctb is None:
            self.commit_transaction()

    def _stage(
        self,
        updates: tuple[TableUpdate, ...],
        requirements: tuple[TableRequirement, ...] = (),
    ) -> Transaction:
        """Stage updates to the transaction state without committing to the catalog.

        Args:
            updates: The updates to stage.
            requirements: The requirements that must be met.

        Returns:
            This transaction for method chaining.
        """
        for requirement in requirements:
            requirement.validate(self.table_metadata)

        self._updates += updates

        # For the requirements, it does not make sense to add a requirement more than once
        # For example, you cannot assert that the current schema has two different IDs.
        # Ref assertions are the exception: they apply per ref, so each ref keeps its own first assertion.
        def _requirement_key(requirement: TableRequirement) -> tuple[type[TableRequirement], str | None]:
            return type(requirement), requirement.ref if isinstance(requirement, AssertRefSnapshotId) else None

        existing_requirements = {_requirement_key(requirement) for requirement in self._requirements}
        for new_requirement in requirements:
            if _requirement_key(new_requirement) not in existing_requirements:
                self._requirements = (*self._requirements, new_requirement)

        return self

    def _register_snapshot_producer(self, producer: _SnapshotProducer[Any]) -> None:
        """Register a snapshot producer for retry support."""
        self._snapshot_producers.append(producer)

    def _apply(
        self,
        updates: tuple[TableUpdate, ...],
        requirements: tuple[TableRequirement, ...] = (),
    ) -> Transaction:
        """Check if the requirements are met, and applies the updates to the metadata."""
        self._stage(updates, requirements)

        if self._autocommit:
            self.commit_transaction()

        return self

    def upgrade_table_version(self, format_version: TableVersion) -> Transaction:
        """Set the table to a certain version.

        Args:
            format_version: The newly set version.

        Returns:
            The alter table builder.
        """
        if updates := self._upgrade_table_version_updates(format_version):
            return self._apply(updates)

        return self

    def _upgrade_table_version_updates(self, format_version: int) -> tuple[TableUpdate, ...]:
        if format_version not in {1, 2}:
            raise ValueError(f"Unsupported table format version: {format_version}")

        if format_version < self.table_metadata.format_version:
            raise ValueError(f"Cannot downgrade v{self.table_metadata.format_version} table to v{format_version}")

        if format_version > self.table_metadata.format_version:
            return (UpgradeFormatVersionUpdate(format_version=format_version),)

        return ()

    def set_properties(self, properties: Properties = EMPTY_DICT, **kwargs: Any) -> Transaction:
        """Set properties.

        When a property is already set, it will be overwritten.

        Setting the `format-version` property upgrades the table to that format
        version instead of storing it as a property.

        Args:
            properties: The properties set on the table.
            kwargs: properties can also be pass as kwargs.

        Returns:
            The alter table builder.
        """
        if properties and kwargs:
            raise ValueError("Cannot pass both properties and kwargs")
        updates = dict(properties or kwargs)
        table_updates: tuple[TableUpdate, ...] = ()
        if TableProperties.FORMAT_VERSION in updates:
            if (format_version := property_as_int(updates, TableProperties.FORMAT_VERSION)) is None:
                raise ValueError(
                    f"Invalid table property {TableProperties.FORMAT_VERSION}: {updates[TableProperties.FORMAT_VERSION]!r}"
                )
            table_updates += self._upgrade_table_version_updates(format_version)
            del updates[TableProperties.FORMAT_VERSION]
        if updates:
            table_updates += (SetPropertiesUpdate(updates=updates),)
        if table_updates:
            return self._apply(table_updates)
        return self

    def _set_ref_snapshot(
        self,
        snapshot_id: int,
        ref_name: str,
        type: str,
        max_ref_age_ms: int | None = None,
        max_snapshot_age_ms: int | None = None,
        min_snapshots_to_keep: int | None = None,
    ) -> UpdatesAndRequirements:
        """Update a ref to a snapshot.

        Returns:
            The updates and requirements for the set-snapshot-ref staged
        """
        updates = (
            SetSnapshotRefUpdate(
                snapshot_id=snapshot_id,
                ref_name=ref_name,
                type=type,
                max_ref_age_ms=max_ref_age_ms,
                max_snapshot_age_ms=max_snapshot_age_ms,
                min_snapshots_to_keep=min_snapshots_to_keep,
            ),
        )
        requirements = (
            AssertRefSnapshotId(
                snapshot_id=self.table_metadata.refs[ref_name].snapshot_id if ref_name in self.table_metadata.refs else None,
                ref=ref_name,
            ),
        )

        return updates, requirements

    def _build_partition_predicate(self, partition_records: set[Record], partition_fields: list[str]) -> BooleanExpression:
        """Build a filter predicate matching any of the input partition records.

        Args:
            partition_records: A set of partition records to match
            partition_fields: The field names to reference for each position in a partition record

        Returns:
            A predicate matching any of the input partition records.
        """
        if not partition_records or not partition_fields:
            return AlwaysFalse()

        per_record_exprs: list[BooleanExpression] = []
        for partition_record in partition_records:
            predicates: list[BooleanExpression] = []
            for pos, partition_field in enumerate(partition_fields):
                ref = Reference(partition_field)
                value = partition_record[pos]
                if value is None:
                    predicates.append(IsNull(ref))
                elif isinstance(value, float) and math.isnan(value):
                    predicates.append(IsNaN(ref))
                else:
                    predicates.append(EqualTo(ref, value))
            per_record_exprs.append(And(*predicates) if len(predicates) > 1 else predicates[0])

        return Or(*per_record_exprs) if len(per_record_exprs) > 1 else per_record_exprs[0]

    def _append_snapshot_producer(
        self, snapshot_properties: dict[str, str], branch: str | None = MAIN_BRANCH
    ) -> _FastAppendFiles:
        """Determine the append type based on table properties.

        Args:
            snapshot_properties: Custom properties to be added to the snapshot summary
        Returns:
            Either a fast-append or a merge-append snapshot producer.
        """
        manifest_merge_enabled = property_as_bool(
            self.table_metadata.properties,
            TableProperties.MANIFEST_MERGE_ENABLED,
            TableProperties.MANIFEST_MERGE_ENABLED_DEFAULT,
        )
        update_snapshot = self.update_snapshot(snapshot_properties=snapshot_properties, branch=branch)
        return update_snapshot.merge_append() if manifest_merge_enabled else update_snapshot.fast_append()

    def update_schema(self, allow_incompatible_changes: bool = False, case_sensitive: bool = True) -> UpdateSchema:
        """Create a new UpdateSchema to alter the columns of this table.

        Args:
            allow_incompatible_changes: If changes are allowed that might break downstream consumers.
            case_sensitive: If field names are case-sensitive.

        Returns:
            A new UpdateSchema.
        """
        return UpdateSchema(
            self,
            allow_incompatible_changes=allow_incompatible_changes,
            case_sensitive=case_sensitive,
            name_mapping=self.table_metadata.name_mapping(),
        )

    def update_sort_order(self, case_sensitive: bool = True) -> UpdateSortOrder:
        """Create a new UpdateSortOrder to update the sort order of this table.

        Args:
            case_sensitive: If field names are case-sensitive.

        Returns:
            A new UpdateSortOrder.
        """
        return UpdateSortOrder(
            self,
            case_sensitive=case_sensitive,
        )

    def update_snapshot(
        self, snapshot_properties: dict[str, str] = EMPTY_DICT, branch: str | None = MAIN_BRANCH
    ) -> UpdateSnapshot:
        """Create a new UpdateSnapshot to produce a new snapshot for the table.

        Returns:
            A new UpdateSnapshot
        """
        return UpdateSnapshot(self, io=self._table.io, branch=branch, snapshot_properties=snapshot_properties)

    def update_statistics(self) -> UpdateStatistics:
        """
        Create a new UpdateStatistics to update the statistics of the table.

        Returns:
            A new UpdateStatistics
        """
        return UpdateStatistics(transaction=self)

    def update_partition_statistics(self) -> UpdatePartitionStatistics:
        """
        Create a new UpdatePartitionStatistics to update the partition statistics of the table.

        Returns:
            A new UpdatePartitionStatistics
        """
        return UpdatePartitionStatistics(transaction=self)

    def _prepare_arrow_input(
        self, df: pa.Table | pa.RecordBatchReader | ArrowStreamExportable
    ) -> pa.Table | pa.RecordBatchReader:
        """Return the write input as Arrow data that matches the table schema."""
        import pyarrow as pa

        from pyiceberg.io.pyarrow import _check_pyarrow_schema_compatible

        if isinstance(df, (pa.Table, pa.RecordBatchReader)):
            arrow_data, read_into_memory = df, False
        elif hasattr(df, "__arrow_c_stream__"):
            # Streaming writes need an unpartitioned table, so the stream is
            # read into memory for a partitioned one
            arrow_data = pa.RecordBatchReader.from_stream(df)
            read_into_memory = not self.table_metadata.spec().is_unpartitioned()
        else:
            raise ValueError(
                f"Expected pa.Table, pa.RecordBatchReader, or an object implementing the "
                f"Arrow PyCapsule interface (__arrow_c_stream__), got: {df!r}"
            )

        _check_pyarrow_schema_compatible(
            self.table_metadata.schema(),
            provided_schema=arrow_data.schema,
            downcast_ns_timestamp_to_us=Config().get_bool(DOWNCAST_NS_TIMESTAMP_TO_US_ON_WRITE) or False,
            format_version=self.table_metadata.format_version,
        )

        if read_into_memory and isinstance(arrow_data, pa.RecordBatchReader):
            return arrow_data.read_all()
        return arrow_data

    def append(
        self,
        df: pa.Table | pa.RecordBatchReader | ArrowStreamExportable,
        snapshot_properties: dict[str, str] = EMPTY_DICT,
        branch: str | None = MAIN_BRANCH,
    ) -> None:
        """
        Shorthand API for appending PyArrow data to a table transaction.

        Accepts a fully materialised ``pa.Table`` or a streaming
        ``pa.RecordBatchReader``. Streaming is microbatched by
        ``write.target-file-size-bytes`` so memory stays bounded; the reader is
        consumed once and cannot be reused.

        Streaming writes are currently only supported on unpartitioned tables;
        passing a ``pa.RecordBatchReader`` for a partitioned table raises
        ``NotImplementedError``. See
        https://github.com/apache/iceberg-python/issues/2152.

        Any other object implementing the Arrow PyCapsule stream interface
        (``__arrow_c_stream__``), such as a Polars DataFrame, is accepted as
        well. It is streamed into an unpartitioned table and read into memory
        for a partitioned one.

        Note:
            When ``df`` is a ``pa.RecordBatchReader`` the reader is consumed
            once and cannot be replayed. If the catalog commit fails (e.g.
            ``CommitFailedException`` from a concurrent writer) the reader is
            already drained and a naive retry will append zero rows. Callers
            that need at-least-once semantics should either:

            - reconstruct the reader on each attempt via a factory callable,
              or
            - use a two-stage pattern — write Parquet files explicitly and
              then call :meth:`add_files` (whose input is a replayable list of
              paths) within a retry loop.

            Failures during the write stage (mid-stream reader exception, S3
            errors) do not commit a snapshot, but may leave orphan data files
            in storage that are not referenced by any snapshot. Clean these
            up with expire/orphan-file maintenance jobs.

            ``write.target-file-size-bytes`` is currently interpreted as
            uncompressed in-memory Arrow bytes (the bin-packing weight) rather
            than compressed on-disk Parquet bytes. The resulting files are
            typically 3-10× smaller than the property suggests after
            compression. This matches the existing ``pa.Table`` write path and
            will be tightened once the writer is switched to a
            rolling-``ParquetWriter`` with ``OutputStream.tell()`` (#2998).

        Args:
            df: An Arrow Table, RecordBatchReader or PyCapsule stream of records to append.
            snapshot_properties: Custom properties to be added to the snapshot summary
            branch: Branch Reference to run the append operation
        """
        try:
            import pyarrow as pa
        except ModuleNotFoundError as e:
            raise ModuleNotFoundError("For writes PyArrow needs to be installed") from e

        from pyiceberg.io.pyarrow import _dataframe_to_data_files

        df = self._prepare_arrow_input(df)

        with self._append_snapshot_producer(snapshot_properties, branch=branch) as append_files:
            # For pa.Table we can short-circuit empty inputs cheaply. For a
            # RecordBatchReader the stream is consumed lazily by
            # _dataframe_to_data_files and an empty reader simply yields zero
            # data files (the snapshot is still committed for symmetry with the
            # pa.Table case where empty inputs also produce a snapshot).
            if isinstance(df, pa.RecordBatchReader) or df.shape[0] > 0:
                data_files = _dataframe_to_data_files(
                    table_metadata=self.table_metadata, write_uuid=append_files.commit_uuid, df=df, io=self._table.io
                )
                for data_file in data_files:
                    append_files.append_data_file(data_file)

    def dynamic_partition_overwrite(
        self, df: pa.Table, snapshot_properties: dict[str, str] = EMPTY_DICT, branch: str | None = MAIN_BRANCH
    ) -> None:
        """
        Shorthand for overwriting existing partitions with a PyArrow table.

        The function detects partition values in the provided arrow table using the current
        partition spec, and deletes existing partitions matching these values. Finally, the
        data in the table is appended to the table.

        Args:
            df: The Arrow dataframe that will be used to overwrite the table
            snapshot_properties: Custom properties to be added to the snapshot summary
            branch: Branch Reference to run the dynamic partition overwrite operation
        """
        try:
            import pyarrow as pa
        except ModuleNotFoundError as e:
            raise ModuleNotFoundError("For writes PyArrow needs to be installed") from e

        from pyiceberg.io.pyarrow import _check_pyarrow_schema_compatible, _dataframe_to_data_files

        if not isinstance(df, pa.Table):
            raise ValueError(f"Expected PyArrow table, got: {df}")

        non_void_fields = [
            (pos, field)
            for pos, field in enumerate(self.table_metadata.spec().fields)
            if not isinstance(field.transform, VoidTransform)
        ]
        if not non_void_fields:
            raise ValueError("Cannot apply dynamic overwrite on an unpartitioned table.")

        for _, field in non_void_fields:
            if not isinstance(field.transform, IdentityTransform):
                raise ValueError(
                    f"For now dynamic overwrite does not support a table with non-identity-transform field "
                    f"in the latest partition spec: {field}"
                )

        downcast_ns_timestamp_to_us = Config().get_bool(DOWNCAST_NS_TIMESTAMP_TO_US_ON_WRITE) or False
        _check_pyarrow_schema_compatible(
            self.table_metadata.schema(),
            provided_schema=df.schema,
            downcast_ns_timestamp_to_us=downcast_ns_timestamp_to_us,
            format_version=self.table_metadata.format_version,
        )

        # If dataframe does not have data, there is no need to overwrite
        if df.shape[0] == 0:
            return

        append_snapshot_commit_uuid = uuid.uuid4()
        data_files: list[DataFile] = list(
            _dataframe_to_data_files(
                table_metadata=self.table_metadata, write_uuid=append_snapshot_commit_uuid, df=df, io=self._table.io
            )
        )

        # data_file.partition is positional over spec.fields, including void fields, so project to the active ones
        partitions_to_overwrite = {Record(*(data_file.partition[pos] for pos, _ in non_void_fields)) for data_file in data_files}
        partitions_fields = [self.table_metadata.schema().find_field(field.source_id).name for _, field in non_void_fields]
        delete_filter = self._build_partition_predicate(
            partition_records=partitions_to_overwrite, partition_fields=partitions_fields
        )
        self.delete(
            delete_filter=delete_filter,
            snapshot_properties=snapshot_properties,
            branch=branch,
            _isolation_operation=Operation.OVERWRITE,
        )

        with self._append_snapshot_producer(snapshot_properties, branch=branch) as append_files:
            append_files.commit_uuid = append_snapshot_commit_uuid
            for data_file in data_files:
                append_files.append_data_file(data_file)

    def overwrite(
        self,
        df: pa.Table | pa.RecordBatchReader | ArrowStreamExportable,
        overwrite_filter: BooleanExpression | str = ALWAYS_TRUE,
        snapshot_properties: dict[str, str] = EMPTY_DICT,
        case_sensitive: bool = True,
        branch: str | None = MAIN_BRANCH,
    ) -> None:
        """
        Shorthand for adding a table overwrite with a PyArrow table or RecordBatchReader to the transaction.

        Accepts a fully materialised ``pa.Table`` or a streaming
        ``pa.RecordBatchReader``. Streaming is microbatched by
        ``write.target-file-size-bytes`` so memory stays bounded; the reader is
        consumed once and cannot be reused.

        Streaming writes are currently only supported on unpartitioned tables;
        passing a ``pa.RecordBatchReader`` for a partitioned table raises
        ``NotImplementedError``. See
        https://github.com/apache/iceberg-python/issues/2152.

        Any other object implementing the Arrow PyCapsule stream interface
        (``__arrow_c_stream__``), such as a Polars DataFrame, is accepted as
        well. It is streamed into an unpartitioned table and read into memory
        for a partitioned one.

        Note:
            When ``df`` is a ``pa.RecordBatchReader`` the reader is consumed
            once and cannot be replayed. If the catalog commit fails (e.g.
            ``CommitFailedException`` from a concurrent writer) the reader is
            already drained and a naive retry will write zero rows. Callers
            that need at-least-once semantics should either:

            - reconstruct the reader on each attempt via a factory callable,
              or
            - use a two-stage pattern — write Parquet files explicitly and
              then call :meth:`add_files` (whose input is a replayable list
              of paths) within a retry loop.

            Failures during the write stage (mid-stream reader exception, S3
            errors) do not commit a snapshot, but may leave orphan data files
            in storage that are not referenced by any snapshot. Clean these
            up with expire/orphan-file maintenance jobs.

            ``write.target-file-size-bytes`` is currently interpreted as
            uncompressed in-memory Arrow bytes (the bin-packing weight) rather
            than compressed on-disk Parquet bytes. The resulting files are
            typically 3-10× smaller than the property suggests after
            compression. This matches the existing ``pa.Table`` write path and
            will be tightened once the writer is switched to a
            rolling-``ParquetWriter`` with ``OutputStream.tell()`` (#2998).

        An overwrite may produce zero or more snapshots based on the operation:

            - DELETE: In case existing Parquet files can be dropped completely.
            - OVERWRITE: In case existing Parquet files need to be rewritten to drop rows that match the overwrite filter.
            - APPEND: In case new data is being inserted into the table.

        Args:
            df: An Arrow Table, RecordBatchReader or PyCapsule stream of records to write.
            overwrite_filter: ALWAYS_TRUE when you overwrite all the data,
                              or a boolean expression in case of a partial overwrite
            snapshot_properties: Custom properties to be added to the snapshot summary
            case_sensitive: A bool determine if the provided `overwrite_filter` is case-sensitive
            branch: Branch Reference to run the overwrite operation
        """
        try:
            import pyarrow as pa
        except ModuleNotFoundError as e:
            raise ModuleNotFoundError("For writes PyArrow needs to be installed") from e

        from pyiceberg.io.pyarrow import _dataframe_to_data_files

        df = self._prepare_arrow_input(df)

        if overwrite_filter != AlwaysFalse():
            # Only delete when the filter is != AlwaysFalse
            self.delete(
                delete_filter=overwrite_filter,
                case_sensitive=case_sensitive,
                snapshot_properties=snapshot_properties,
                branch=branch,
                _isolation_operation=Operation.OVERWRITE,
            )

        with self._append_snapshot_producer(snapshot_properties, branch=branch) as append_files:
            # See append() for the empty-input handling rationale.
            if isinstance(df, pa.RecordBatchReader) or df.shape[0] > 0:
                data_files = _dataframe_to_data_files(
                    table_metadata=self.table_metadata, write_uuid=append_files.commit_uuid, df=df, io=self._table.io
                )
                for data_file in data_files:
                    append_files.append_data_file(data_file)

    def delete(
        self,
        delete_filter: str | BooleanExpression,
        snapshot_properties: dict[str, str] = EMPTY_DICT,
        case_sensitive: bool = True,
        branch: str | None = MAIN_BRANCH,
        _isolation_operation: Operation | None = None,
    ) -> None:
        """
        Shorthand for deleting record from a table.

        A delete may produce zero or more snapshots based on the operation:

            - DELETE: In case existing Parquet files can be dropped completely, also when a rewrite leaves no rows.
            - OVERWRITE: In case existing Parquet files need to be rewritten to drop rows that match the delete filter.

        Args:
            delete_filter: A boolean expression to delete rows from a table
            snapshot_properties: Custom properties to be added to the snapshot summary
            case_sensitive: A bool determine if the provided `delete_filter` is case-sensitive
            branch: Branch Reference to run the delete operation
        """
        if (
            self.table_metadata.properties.get(TableProperties.DELETE_MODE, TableProperties.DELETE_MODE_DEFAULT)
            == TableProperties.DELETE_MODE_MERGE_ON_READ
        ):
            warnings.warn("Merge on read is not yet supported, falling back to copy-on-write", stacklevel=2)

        if isinstance(delete_filter, str):
            delete_filter = _parse_row_filter(delete_filter)

        with self.update_snapshot(snapshot_properties=snapshot_properties, branch=branch).delete() as delete_snapshot:
            if _isolation_operation is not None:
                delete_snapshot._isolation_operation = _isolation_operation
            delete_snapshot.delete_by_predicate(delete_filter, case_sensitive)

        # Check if there are any files that require an actual rewrite of a data file
        if delete_snapshot.rewrites_needed is True:
            from pyiceberg.io.pyarrow import ArrowScan, _dataframe_to_data_files, _expression_to_complementary_pyarrow

            bound_delete_filter = bind(self.table_metadata.schema(), delete_filter, case_sensitive)
            preserve_row_filter = _expression_to_complementary_pyarrow(bound_delete_filter, self.table_metadata.schema())

            # Each file is rewritten in full, so it needs every delete file that applies to it,
            # not only those whose bounds can match the delete filter.
            planner = ManifestGroupPlanner(
                table_metadata=self.table_metadata,
                io=self._table.io,
                row_filter=delete_filter,
                case_sensitive=case_sensitive,
                _ignore_residuals=True,
            )
            snapshot = self.table_metadata.snapshot_by_name(branch)
            files = planner.plan_files(snapshot.manifests(self._table.io)) if snapshot is not None else []

            commit_uuid = uuid.uuid4()
            counter = itertools.count(0)

            replaced_files: list[tuple[DataFile, list[DataFile]]] = []
            # This will load the Parquet file into memory, including:
            #   - Filter out the rows based on the delete filter
            #   - Projecting it to the current schema
            #   - Applying the positional deletes if they are there
            # When writing
            #   - Apply the latest partition-spec
            #   - And sort order when added
            for original_file in files:
                df = ArrowScan(
                    table_metadata=self.table_metadata,
                    io=self._table.io,
                    projected_schema=self.table_metadata.schema(),
                    row_filter=AlwaysTrue(),
                ).to_table(tasks=[original_file])
                filtered_df = df.filter(preserve_row_filter)

                # Only rewrite if there are records being deleted
                if len(filtered_df) == 0:
                    replaced_files.append((original_file.file, []))
                elif len(df) != len(filtered_df):
                    replaced_files.append(
                        (
                            original_file.file,
                            list(
                                _dataframe_to_data_files(
                                    io=self._table.io,
                                    df=filtered_df,
                                    table_metadata=self.table_metadata,
                                    write_uuid=commit_uuid,
                                    counter=counter,
                                )
                            ),
                        )
                    )

            if len(replaced_files) > 0:
                with self.update_snapshot(
                    snapshot_properties=snapshot_properties, branch=branch
                ).overwrite() as overwrite_snapshot:
                    if _isolation_operation is not None:
                        overwrite_snapshot._isolation_operation = _isolation_operation
                    overwrite_snapshot._starting_snapshot_id = delete_snapshot._starting_snapshot_id
                    overwrite_snapshot.commit_uuid = commit_uuid
                    overwrite_snapshot.delete_by_predicate(delete_filter, case_sensitive)
                    for original_data_file, replaced_data_files in replaced_files:
                        overwrite_snapshot.delete_data_file(original_data_file)
                        for replaced_data_file in replaced_data_files:
                            overwrite_snapshot.append_data_file(replaced_data_file)

        if not delete_snapshot.files_affected and not delete_snapshot.rewrites_needed:
            warnings.warn("Delete operation did not match any records", stacklevel=2)

    def upsert(
        self,
        df: pa.Table,
        join_cols: list[str] | None = None,
        when_matched_update_all: bool = True,
        when_not_matched_insert_all: bool = True,
        case_sensitive: bool = True,
        branch: str | None = MAIN_BRANCH,
        snapshot_properties: dict[str, str] = EMPTY_DICT,
    ) -> UpsertResult:
        """Shorthand API for performing an upsert to an iceberg table.

        Args:
            df: The input dataframe to upsert with the table's data.
            join_cols: Columns to join on, if not provided, it will use the identifier-field-ids.
            when_matched_update_all: Bool indicating to update rows that are matched but require an update
                due to a value in a non-key column changing
            when_not_matched_insert_all: Bool indicating new rows to be inserted that do not match any
                existing rows in the table
            case_sensitive: Bool indicating if the match should be case-sensitive
            branch: Branch Reference to run the upsert operation
            snapshot_properties: Custom properties to be added to the snapshot summary

        To learn more about the identifier-field-ids: https://iceberg.apache.org/spec/#identifier-field-ids

            Example Use Cases:
                Case 1: Both Parameters = True (Full Upsert)
                Existing row found → Update it
                New row found → Insert it

                Case 2: when_matched_update_all = False, when_not_matched_insert_all = True
                Existing row found → Do nothing (no updates)
                New row found → Insert it

                Case 3: when_matched_update_all = True, when_not_matched_insert_all = False
                Existing row found → Update it
                New row found → Do nothing (no inserts)

                Case 4: Both Parameters = False (No Merge Effect)
                Existing row found → Do nothing
                New row found → Do nothing
                (Function effectively does nothing)

        Returns:
            An UpsertResult class (contains details of rows updated and inserted)
        """
        try:
            import pyarrow as pa
            import pyarrow.compute as pc
        except ModuleNotFoundError as e:
            raise ModuleNotFoundError("For writes PyArrow needs to be installed") from e

        from pyiceberg.io.pyarrow import expression_to_pyarrow
        from pyiceberg.table import upsert_util

        if join_cols is None:
            join_cols = []
            for field_id in self.table_metadata.schema().identifier_field_ids:
                col = self.table_metadata.schema().find_column_name(field_id)
                if col is not None:
                    join_cols.append(col)
                else:
                    raise ValueError(f"Field-ID could not be found: {join_cols}")

        if len(join_cols) == 0:
            raise ValueError("Join columns could not be found, please set identifier-field-ids or pass in explicitly.")

        if not case_sensitive:
            # The join columns select columns of the dataframe, which carry the names of the table schema
            schema = self.table_metadata.schema()
            join_cols = [
                schema.find_column_name(schema.find_field(col, case_sensitive=False).field_id) or col for col in join_cols
            ]

        if not when_matched_update_all and not when_not_matched_insert_all:
            raise ValueError("no upsert options selected...exiting")

        if upsert_util.has_duplicate_rows(df, join_cols):
            raise ValueError("Duplicate rows found in source dataset based on the key columns. No upsert executed")

        from pyiceberg.io.pyarrow import _check_pyarrow_schema_compatible

        downcast_ns_timestamp_to_us = Config().get_bool(DOWNCAST_NS_TIMESTAMP_TO_US_ON_WRITE) or False
        _check_pyarrow_schema_compatible(
            self.table_metadata.schema(),
            provided_schema=df.schema,
            downcast_ns_timestamp_to_us=downcast_ns_timestamp_to_us,
            format_version=self.table_metadata.format_version,
        )

        # get list of rows that exist so we don't have to load the entire target table
        matched_predicate = upsert_util.create_match_filter(df, join_cols)

        # We must use Transaction.table_metadata for the scan. This includes all uncommitted - but relevant - changes.

        matched_iceberg_record_batches_scan = DataScan(
            table_metadata=self.table_metadata,
            io=self._table.io,
            row_filter=matched_predicate,
            case_sensitive=case_sensitive,
        )

        if branch in self.table_metadata.refs:
            matched_iceberg_record_batches_scan = matched_iceberg_record_batches_scan.use_ref(branch)

        matched_iceberg_record_batches = matched_iceberg_record_batches_scan.to_arrow_batch_reader()

        batches_to_overwrite = []
        overwrite_predicates = []
        rows_to_insert = df

        for batch in matched_iceberg_record_batches:
            rows = pa.Table.from_batches([batch])

            if when_matched_update_all:
                # function get_rows_to_update is doing a check on non-key columns to see if any of the
                # values have actually changed. We don't want to do just a blanket overwrite for matched
                # rows if the actual non-key column data hasn't changed.
                # this extra step avoids unnecessary IO and writes
                rows_to_update = upsert_util.get_rows_to_update(df, rows, join_cols)

                if len(rows_to_update) > 0:
                    # build the match predicate filter
                    overwrite_mask_predicate = upsert_util.create_match_filter(rows_to_update, join_cols)

                    batches_to_overwrite.append(rows_to_update)
                    overwrite_predicates.append(overwrite_mask_predicate)

            if when_not_matched_insert_all:
                expr_match = upsert_util.create_match_filter(rows, join_cols)
                expr_match_bound = bind(self.table_metadata.schema(), expr_match, case_sensitive=case_sensitive)
                expr_match_arrow = expression_to_pyarrow(expr_match_bound)

                # Filter rows per batch.
                # a null match result means no match
                rows_to_insert = rows_to_insert.filter(~pc.coalesce(cast(Any, expr_match_arrow), cast(Any, False)))

        update_row_cnt = 0
        insert_row_cnt = 0

        if batches_to_overwrite:
            rows_to_update = pa.concat_tables(batches_to_overwrite)
            update_row_cnt = len(rows_to_update)
            self.overwrite(
                rows_to_update,
                overwrite_filter=Or(*overwrite_predicates) if len(overwrite_predicates) > 1 else overwrite_predicates[0],
                branch=branch,
                snapshot_properties=snapshot_properties,
            )

        if when_not_matched_insert_all:
            insert_row_cnt = len(rows_to_insert)
            if rows_to_insert:
                self.append(rows_to_insert, branch=branch, snapshot_properties=snapshot_properties)

        return UpsertResult(rows_updated=update_row_cnt, rows_inserted=insert_row_cnt)

    def _find_data_files(self, file_paths: list[str], branch: str | None = None) -> list[DataFile]:
        """Return the live data files in a branch whose paths are in `file_paths`."""
        snapshot = self.table_metadata.snapshot_by_name(branch)
        if snapshot is None:
            return []

        candidates = set(file_paths)
        io = self._table.io
        data_manifests = [m for m in snapshot.manifests(io) if m.content == ManifestContent.DATA]

        def path_filter(data_file: DataFile) -> bool:
            return data_file.file_path in candidates

        executor = ExecutorFactory.get_or_create()
        entries = chain.from_iterable(
            executor.map(
                lambda args: _open_manifest(*args),
                [(io, manifest, path_filter, lambda _: True) for manifest in data_manifests],
            )
        )
        return [entry.data_file for entry in entries]

    def add_files(
        self,
        file_paths: list[str],
        snapshot_properties: dict[str, str] = EMPTY_DICT,
        check_duplicate_files: bool = True,
        branch: str | None = MAIN_BRANCH,
    ) -> None:
        """
        Shorthand API for adding files as data files to the table transaction.

        Args:
            file_paths: The list of full file paths to be added as data files to the table

        Raises:
            FileNotFoundError: If the file does not exist.
            ValueError: Raises a ValueError given file_paths contains duplicate files
            ValueError: Raises a ValueError given file_paths already referenced by table
            ValueError: Raises a ValueError given a file whose columns cannot be resolved unambiguously or are incompatible
                with the table schema
            ValidationException: Raises a ValidationException if a file becomes referenced during a commit retry
        """
        if len(file_paths) != len(set(file_paths)):
            raise ValueError("File paths must be unique")

        if check_duplicate_files:
            referenced_files = [data_file.file_path for data_file in self._find_data_files(file_paths, branch)]
            if referenced_files:
                raise ValueError(f"Cannot add files that are already referenced by table, files: {', '.join(referenced_files)}")

        if self.table_metadata.name_mapping() is None:
            self.set_properties(
                {TableProperties.DEFAULT_NAME_MAPPING: self.table_metadata.schema().name_mapping.model_dump_json()}
            )
        with self._append_snapshot_producer(snapshot_properties, branch=branch) as append_files:
            if check_duplicate_files:

                def validate_duplicate_files() -> None:
                    referenced_files = [data_file.file_path for data_file in self._find_data_files(file_paths, branch)]
                    if referenced_files:
                        raise ValidationException(
                            f"Cannot add files that are already referenced by table, files: {', '.join(referenced_files)}"
                        )

                append_files._set_retry_validator(validate_duplicate_files)
            data_files = _parquet_files_to_data_files(
                table_metadata=self.table_metadata, file_paths=file_paths, io=self._table.io
            )
            for data_file in data_files:
                append_files.append_data_file(data_file)

    def delete_files(
        self,
        file_paths: list[str],
        snapshot_properties: dict[str, str] = EMPTY_DICT,
        branch: str | None = MAIN_BRANCH,
    ) -> None:
        """Remove data files from the table transaction.

        Args:
            file_paths: The full paths of the data files to remove.
            snapshot_properties: Custom properties to be added to the snapshot summary.
            branch: Branch Reference to run the delete operation.

        Raises:
            ValueError: If a path is duplicated.
            ValidationException: If a path is not referenced by the table.
        """
        if not file_paths:
            return

        if len(file_paths) != len(set(file_paths)):
            raise ValueError("File paths must be unique")

        if branch is not None and branch not in self.table_metadata.refs:
            raise ValueError(f"Branch does not exist: {branch}")

        data_files = {data_file.file_path: data_file for data_file in self._find_data_files(file_paths, branch)}

        missing = set(file_paths) - data_files.keys()
        if missing:
            raise ValidationException(f"Missing required files to delete: {', '.join(sorted(missing))}")

        with self.update_snapshot(snapshot_properties=snapshot_properties, branch=branch).delete_files(set(data_files.values())):
            pass

    def update_spec(self) -> UpdateSpec:
        """Create a new UpdateSpec to update the partitioning of the table.

        Returns:
            A new UpdateSpec.
        """
        return UpdateSpec(self)

    def remove_properties(self, *removals: str) -> Transaction:
        """Remove properties.

        Args:
            removals: Properties to be removed.

        Returns:
            The alter table builder.
        """
        return self._apply((RemovePropertiesUpdate(removals=removals),))

    def update_location(self, location: str) -> Transaction:
        """Set the new table location.

        Args:
            location: The new location of the table.

        Returns:
            The alter table builder.
        """
        raise NotImplementedError("Not yet implemented")

    def commit_transaction(self) -> Table:
        """Commit the changes to the catalog.

        Returns:
            The table with the updates applied.
        """
        if self._failed:
            raise RuntimeError("This transaction failed to commit and cannot be reused; create a new transaction.")
        if len(self._updates) > 0:
            properties = self._table.metadata.properties
            num_retries: int = max(
                0,
                property_as_int(properties, TableProperties.COMMIT_NUM_RETRIES, TableProperties.COMMIT_NUM_RETRIES_DEFAULT),
            )
            # All retry properties are clamped to non-negative values: a negative wait
            # would raise ValueError from time.sleep mid-retry and mask the original
            # CommitFailedException.
            min_wait_ms: int = max(
                0,
                property_as_int(
                    properties, TableProperties.COMMIT_MIN_RETRY_WAIT_MS, TableProperties.COMMIT_MIN_RETRY_WAIT_MS_DEFAULT
                ),
            )
            max_wait_ms: int = max(
                0,
                property_as_int(
                    properties, TableProperties.COMMIT_MAX_RETRY_WAIT_MS, TableProperties.COMMIT_MAX_RETRY_WAIT_MS_DEFAULT
                ),
            )
            total_timeout_ms: int = max(
                0,
                property_as_int(
                    properties, TableProperties.COMMIT_TOTAL_RETRY_TIME_MS, TableProperties.COMMIT_TOTAL_RETRY_TIME_MS_DEFAULT
                ),
            )
            start_time = time.monotonic()
            self._requirements += (AssertTableUUID(uuid=self.table_metadata.table_uuid),)

            try:
                try:
                    for attempt in range(num_retries + 1):
                        try:
                            self._table._do_commit(
                                updates=self._updates,
                                requirements=self._requirements,
                            )
                            self._cleanup_uncommitted_manifests()
                            break
                        except CommitFailedException:
                            elapsed_ms = (time.monotonic() - start_time) * 1000
                            if attempt == num_retries or not self._snapshot_producers or elapsed_ms >= total_timeout_ms:
                                # The catalog can apply a commit and still report failure, for example
                                # when the response is lost. Check before cleaning up, since cleaning
                                # up a snapshot that landed would leave the table unreadable.
                                if self._snapshot_producers and self._attempt_landed():
                                    self._cleanup_uncommitted_manifests()
                                    break
                                raise

                            wait = min(min_wait_ms * (2**attempt), max_wait_ms)
                            jitter = random.uniform(0, 0.1 * wait)
                            logger.warning(
                                "Commit failed due to a concurrent update, retrying (%s/%s) in %s ms",
                                attempt + 1,
                                num_retries,
                                round(wait + jitter),
                            )
                            time.sleep((wait + jitter) / 1000.0)

                            if self._attempt_landed():
                                # A previous attempt actually landed even though it was reported as
                                # failed (for example a lost response that the transport layer retried).
                                # The snapshot id is stable across attempts, so finding it in the
                                # refreshed metadata means the commit is already applied. Stop here
                                # instead of committing the same data again.
                                self._cleanup_uncommitted_manifests()
                                break
                            self._rebuild_snapshot_updates()
                except (CommitFailedException, ValidationException):
                    # These exceptions guarantee the commit did not land, so it is safe to delete the
                    # files written for it. Any other exception (unknown outcome, or a commit that already
                    # succeeded) is re-raised without deleting, since those files may be referenced by the
                    # catalog's current snapshot and deleting them would corrupt the table for all readers.
                    for producer in self._snapshot_producers:
                        producer._clean_all_uncommitted()
                    raise
            except Exception:
                # Any failure leaves the transaction in an indeterminate state (files deleted, or the
                # commit outcome unknown), so mark it as failed to refuse reuse.
                self._failed = True
                raise

            self._snapshot_producers = []

        elif self._snapshot_producers:
            # An empty staged output (e.g. a delete whose plan matched nothing) skips the
            # commit loop above, so run concurrency validation explicitly before reporting success.
            try:
                self._table.refresh()
                self._resolve_commit_windows()
                for producer in self._snapshot_producers:
                    producer._validate_concurrency()
            except Exception:
                for producer in self._snapshot_producers:
                    producer._clean_all_uncommitted()
                self._failed = True
                raise

            self._snapshot_producers = []

        self._updates = ()
        self._requirements = ()

        return self._table

    def _attempt_landed(self) -> bool:
        """Refresh the table and return whether a snapshot added by this transaction is present.

        Raises:
            CommitStateUnknownException: If the table cannot be refreshed, the outcome is unknown and
                the files written for the attempt must not be deleted.
        """
        try:
            self._table.refresh()
        except Exception as e:
            raise CommitStateUnknownException(
                f"Commit failed and the table could not be refreshed to check whether it landed: {e}"
            ) from e

        # A commit adds all of its snapshots or none, so finding one is enough. Another writer may have
        # expired the others, since no ref points at a snapshot once another is committed on top of it.
        added_snapshot_ids = {update.snapshot.snapshot_id for update in self._updates if isinstance(update, AddSnapshotUpdate)}
        return any(self._table.metadata.snapshot_by_id(snapshot_id) is not None for snapshot_id in added_snapshot_ids)

    def _cleanup_uncommitted_manifests(self) -> None:
        """Clean up manifests from failed retry attempts after a successful commit."""
        for producer in self._snapshot_producers:
            producer._cleanup_uncommitted()

    def _resolve_commit_windows(self) -> None:
        """Resolve each producer's commit window against the refreshed metadata of its own branch.

        The window starts where the transaction first wrote to the branch. Later producers on the same
        branch start from a snapshot staged by this transaction, which the catalog has never seen.
        """
        from pyiceberg.table.update.snapshot import CommitWindow

        windows: dict[str | None, CommitWindow] = {}
        for producer in self._snapshot_producers:
            branch = producer._target_branch
            if branch not in windows:
                windows[branch] = CommitWindow.resolve(self._table.metadata, producer._starting_snapshot_id, branch)
            producer._commit_window = windows[branch]

    def _rebuild_snapshot_updates(self) -> None:
        """Rebuild snapshot updates for retry by re-executing registered producers."""
        from pyiceberg.table.update import AddSnapshotUpdate, AssertRefSnapshotId, SetSnapshotRefUpdate

        self._updates = tuple(u for u in self._updates if not isinstance(u, (AddSnapshotUpdate, SetSnapshotRefUpdate)))
        self._requirements = tuple(r for r in self._requirements if not isinstance(r, AssertRefSnapshotId))

        self._resolve_commit_windows()
        for producer in self._snapshot_producers:
            producer._refresh_for_retry()
            producer._validate_concurrency()
            updates, requirements = producer._commit()
            self._stage(updates, requirements)


class CreateTableTransaction(Transaction):
    """A transaction that involves the creation of a new table."""

    def _initial_changes(self, table_metadata: TableMetadata) -> None:
        """Set the initial changes that can reconstruct the initial table metadata when creating the CreateTableTransaction."""
        self._updates += (
            AssignUUIDUpdate(uuid=table_metadata.table_uuid),
            UpgradeFormatVersionUpdate(format_version=table_metadata.format_version),
        )

        schema: Schema = table_metadata.schema()
        self._updates += (
            AddSchemaUpdate(schema_=schema),
            SetCurrentSchemaUpdate(schema_id=-1),
        )

        spec: PartitionSpec = table_metadata.spec()
        if spec.is_unpartitioned():
            self._updates += (AddPartitionSpecUpdate(spec=UNPARTITIONED_PARTITION_SPEC),)
        else:
            self._updates += (AddPartitionSpecUpdate(spec=spec),)
        self._updates += (SetDefaultSpecUpdate(spec_id=-1),)

        sort_order: SortOrder | None = table_metadata.sort_order_by_id(table_metadata.default_sort_order_id)
        if sort_order is None or sort_order.is_unsorted:
            self._updates += (AddSortOrderUpdate(sort_order=UNSORTED_SORT_ORDER),)
        else:
            self._updates += (AddSortOrderUpdate(sort_order=sort_order),)
        self._updates += (SetDefaultSortOrderUpdate(sort_order_id=-1),)

        self._updates += (
            SetLocationUpdate(location=table_metadata.location),
            SetPropertiesUpdate(updates=table_metadata.properties),
        )

    def __init__(self, table: StagedTable):
        super().__init__(table, autocommit=False)
        self._initial_changes(table.metadata)

    def commit_transaction(self) -> Table:
        """Commit the changes to the catalog.

        In the case of a CreateTableTransaction, the only requirement is AssertCreate.
        Returns:
            The table with the updates applied.
        """
        if len(self._updates) > 0:
            self._table._do_commit(
                updates=self._updates,
                requirements=(AssertCreate(),),
            )

        self._updates = ()
        self._requirements = ()

        return self._table


class ReplaceTableTransaction(Transaction):
    """A transaction that atomically replaces the definition and data of an existing table.

    Mirrors Java's TableMetadata.buildReplacement: the UUID, snapshots and history are kept, the main
    branch is removed, field IDs are reused by name, and properties are merged into the existing ones.
    """

    def __init__(
        self,
        table: Table,
        schema: Schema,
        location: str | None = None,
        partition_spec: PartitionSpec = UNPARTITIONED_PARTITION_SPEC,
        sort_order: SortOrder = UNSORTED_SORT_ORDER,
        properties: Properties = EMPTY_DICT,
    ):
        super().__init__(table, autocommit=False)
        base = table.metadata
        properties = dict(properties)
        format_version = int(properties.pop(TableProperties.FORMAT_VERSION, base.format_version))
        if format_version < base.format_version:
            raise ValueError(f"Cannot downgrade v{base.format_version} table to v{format_version}")
        if format_version > base.format_version and format_version > SUPPORTED_TABLE_FORMAT_VERSION:
            raise ValueError(f"Unsupported table format version: {format_version}")
        if base.format_version == 1 and not base.spec().is_unpartitioned():
            # TODO: support Java's v1 path, which keeps the current partition fields (as void transforms if dropped)
            raise ValueError(
                "Replacing a partitioned v1 table is not supported, upgrade it to format version 2 before the replace"
            )
        if format_version == 1 and not partition_spec.is_unpartitioned():
            raise ValueError("Partitioning a v1 table in a replace is not supported, set format-version to 2")
        schema.check_format_version_compatibility(format_version)
        _check_properties_format_version_compatibility(properties, format_version)

        fresh_schema = assign_fresh_schema_ids_for_replace(schema, base.schema(), base.last_column_id)
        fresh_spec = assign_fresh_partition_spec_ids(partition_spec, schema, fresh_schema)
        fresh_sort_order = assign_fresh_sort_order_ids(sort_order, schema, fresh_schema)

        if format_version > base.format_version:
            self._updates += (UpgradeFormatVersionUpdate(format_version=format_version),)
        # Unlike Java, also sent when there is no main yet, so a concurrent first append does not survive the replace.
        # Removing a missing ref is a no-op.
        self._updates += (RemoveSnapshotRefUpdate(ref_name=MAIN_BRANCH),)

        # Reuse partition field IDs by (source, transform), new fields get IDs above last_partition_id. Like Java, a v1
        # table only reuses the IDs of its current spec, since its historical specs can share IDs
        reused_specs = base.partition_specs if base.format_version > 1 else [base.spec()]
        existing_fields = sorted((f for s in reused_specs for f in s.fields), key=lambda f: f.field_id)
        field_ids = {(f.source_id, str(f.transform)): f.field_id for f in existing_fields}  # highest ID wins, like Java
        next_field_id = itertools.count((base.last_partition_id or PARTITION_FIELD_ID_START - 1) + 1)
        reused_fields: list[PartitionField] = []
        for f in fresh_spec.fields:
            field_id = field_ids.get((f.source_id, str(f.transform)))
            # Specs of a table upgraded from v1 can share IDs, so two fields could otherwise get the same one
            if field_id is None or any(r.field_id == field_id for r in reused_fields):
                field_id = next(next_field_id)
            reused_fields.append(PartitionField(source_id=f.source_id, field_id=field_id, transform=f.transform, name=f.name))
        fresh_spec = PartitionSpec(*reused_fields)

        # Reuse an existing schema, spec or sort order when identical, otherwise add it and make it the default
        if (schema_id := next((s.schema_id for s in base.schemas if s == fresh_schema), None)) is not None:
            self._updates += (SetCurrentSchemaUpdate(schema_id=schema_id),)
        else:
            new_schema_id = max(s.schema_id for s in base.schemas) + 1
            self._updates += (
                AddSchemaUpdate(schema_=fresh_schema.model_copy(update={"schema_id": new_schema_id})),
                SetCurrentSchemaUpdate(schema_id=-1),
            )

        if (spec_id := next((s.spec_id for s in base.partition_specs if s.fields == fresh_spec.fields), None)) is not None:
            self._updates += (SetDefaultSpecUpdate(spec_id=spec_id),)
        else:
            new_spec_id = max(s.spec_id for s in base.partition_specs) + 1
            self._updates += (
                AddPartitionSpecUpdate(spec=PartitionSpec(*fresh_spec.fields, spec_id=new_spec_id)),
                SetDefaultSpecUpdate(spec_id=-1),
            )

        if (order_id := next((o.order_id for o in base.sort_orders if o.fields == fresh_sort_order.fields), None)) is not None:
            self._updates += (SetDefaultSortOrderUpdate(sort_order_id=order_id),)
        elif fresh_sort_order.is_unsorted:
            # The unsorted order always has ID 0
            self._updates += (AddSortOrderUpdate(sort_order=UNSORTED_SORT_ORDER), SetDefaultSortOrderUpdate(sort_order_id=0))
        else:
            new_order_id = max(o.order_id for o in base.sort_orders) + 1
            self._updates += (
                AddSortOrderUpdate(sort_order=SortOrder(*fresh_sort_order.fields, order_id=new_order_id)),
                SetDefaultSortOrderUpdate(sort_order_id=-1),
            )

        if location and location.rstrip("/") != base.location:
            self._updates += (SetLocationUpdate(location=location.rstrip("/")),)
        if properties:
            self._updates += (SetPropertiesUpdate(updates=properties),)

    def commit_transaction(self) -> Table:
        """Commit the replacement to the catalog.

        Like Java's UpdateRequirements.forReplaceTable, the current schema, spec and sort order are overwritten
        regardless of concurrent changes; the table identity and, when new IDs are assigned, the last assigned IDs
        are asserted.

        Unlike Java, each branch written in the transaction is also asserted (main, when data is written), so a
        concurrent commit to it fails the replace instead of being dropped from the branch.

        Returns:
            The table with the updates applied.
        """
        if self._failed:
            raise RuntimeError("This transaction failed to commit and cannot be reused; create a new transaction.")
        if len(self._updates) > 0:
            base = self._table.metadata
            requirements: tuple[TableRequirement, ...] = (AssertTableUUID(uuid=base.table_uuid),)
            # Like Java, the last assigned IDs are only asserted when new ones may be assigned
            if any(isinstance(u, AddSchemaUpdate) for u in self._updates):
                requirements += (AssertLastAssignedFieldId(last_assigned_field_id=base.last_column_id),)
            if any(isinstance(u, AddPartitionSpecUpdate) for u in self._updates):
                requirements += (AssertLastAssignedPartitionId(last_assigned_partition_id=base.last_partition_id),)
            for branch in {p._target_branch for p in self._snapshot_producers if p._target_branch is not None}:
                ref = base.refs.get(branch)
                requirements += (AssertRefSnapshotId(ref=branch, snapshot_id=ref.snapshot_id if ref else None),)
            try:
                try:
                    self._table._do_commit(updates=self._updates, requirements=requirements)  # pylint: disable=W0212
                except (CommitFailedException, ValueError):
                    # Same as Transaction.commit_transaction: only delete the written files when the commit did not land.
                    # A ValueError comes from a concurrent commit that took the ID of an added schema, spec or sort order
                    if not (self._snapshot_producers and self._attempt_landed()):
                        for producer in self._snapshot_producers:
                            producer._clean_all_uncommitted()
                        raise
            except Exception:
                self._failed = True
                raise

            self._snapshot_producers = []

        self._updates = ()
        self._requirements = ()

        return self._table


class Namespace(IcebergRootModel[list[str]]):
    """Reference to one or more levels of a namespace."""

    root: list[str] = Field(
        ...,
        description="Reference to one or more levels of a namespace",
    )


class TableIdentifier(IcebergBaseModel):
    """Fully Qualified identifier to a table."""

    namespace: Namespace
    name: str


class CommitTableRequest(IcebergBaseModel):
    """A pydantic BaseModel for a table commit request."""

    identifier: TableIdentifier = Field()
    requirements: tuple[TableRequirement, ...] = Field(default_factory=tuple)
    updates: tuple[TableUpdate, ...] = Field(default_factory=tuple)


class CommitTableResponse(IcebergBaseModel):
    """A pydantic BaseModel for a table commit response."""

    metadata: TableMetadata
    metadata_location: str = Field(alias="metadata-location")


class _CachedEncryptionManager(NamedTuple):
    """An encryption manager, reused with its unwrapped KEKs until the table metadata it was built from changes."""

    metadata: TableMetadata
    manager: EncryptionManager | None


class Table:
    """An Iceberg table."""

    _identifier: Identifier = Field()
    metadata: TableMetadata
    metadata_location: str = Field()
    io: FileIO
    catalog: Catalog
    config: dict[str, str]
    # Catalog-provided labels, set when the catalog loads the table. They are not table state, so refresh() and commits keep them.
    labels: Labels
    _referenced_by: tuple[Identifier, ...] | None

    def __init__(
        self,
        identifier: Identifier,
        metadata: TableMetadata,
        metadata_location: str,
        io: FileIO,
        catalog: Catalog,
        config: dict[str, str] = EMPTY_DICT,
        kms_client: KeyManagementClient | None = None,
        labels: Labels | None = None,
        referenced_by: Sequence[Identifier] | None = None,
    ) -> None:
        self._identifier = identifier
        self.metadata = metadata
        self.metadata_location = metadata_location
        self.io = io
        self.catalog = catalog
        self.config = config
        self._kms_client = kms_client
        self.labels = labels if labels is not None else Labels()
        self._referenced_by = tuple(referenced_by) if referenced_by else None
        self._encryption_manager: _CachedEncryptionManager | None = None

    @property
    def encryption_manager(self) -> EncryptionManager | None:
        """The table's encryption manager, or None if the table is not encrypted.

        The manager is built from the current metadata, and rebuilt when the metadata changes.

        Raises:
            ValueError: If the table is encrypted but no key management client was provided.
        """
        from pyiceberg.encryption.manager import EncryptionManager

        cached = self._encryption_manager
        if cached is None or cached.metadata is not self.metadata:
            cached = self._encryption_manager = _CachedEncryptionManager(
                self.metadata, EncryptionManager.from_table_metadata(self._kms_client, self.metadata)
            )
        return cached.manager

    def transaction(self) -> Transaction:
        """Create a new transaction object to first stage the changes, and then commit them to the catalog.

        Returns:
            The transaction object
        """
        return Transaction(self)

    @property
    def inspect(self) -> InspectTable:
        """Return the InspectTable object to browse the table metadata.

        Returns:
            InspectTable object based on this Table.
        """
        return InspectTable(self)

    @property
    def maintenance(self) -> MaintenanceTable:
        """Return the MaintenanceTable object for maintenance.

        Returns:
            MaintenanceTable object based on this Table.
        """
        return MaintenanceTable(self)

    def refresh(self) -> Table:
        """Refresh the current table metadata.

        Returns:
            An updated instance of the same Iceberg table
        """
        from pyiceberg.catalog.rest import RestCatalog

        if self._referenced_by and isinstance(self.catalog, RestCatalog):
            fresh = self.catalog.load_table(self._identifier, referenced_by=self._referenced_by)
        else:
            fresh = self.catalog.load_table(self._identifier)
        self._check_uuid(self.metadata, fresh.metadata)
        self.metadata = fresh.metadata
        self.io = fresh.io
        self.metadata_location = fresh.metadata_location
        self.config = fresh.config
        return self

    def name(self) -> Identifier:
        """Return the identifier of this table.

        Returns:
            An Identifier tuple of the table name
        """
        return self._identifier

    def scan(
        self,
        row_filter: str | BooleanExpression = ALWAYS_TRUE,
        selected_fields: tuple[str, ...] = ("*",),
        case_sensitive: bool = True,
        snapshot_id: int | None = None,
        options: Properties = EMPTY_DICT,
        limit: int | None = None,
    ) -> DataScan:
        """Fetch a DataScan based on the table's current metadata.

            The data scan can be used to project the table's data
            that matches the provided row_filter onto the table's
            current schema.

        Args:
            row_filter:
                A string or BooleanExpression that describes the
                desired rows
            selected_fields:
                A tuple of strings representing the column names
                to return in the output dataframe.
            case_sensitive:
                If True column matching is case sensitive
            snapshot_id:
                Optional Snapshot ID to time travel to. If None,
                scans the table as of the current snapshot ID.
            options:
                Additional Table properties as a dictionary of
                string key value pairs to use for this scan.
            limit:
                An integer representing the number of rows to
                return in the scan result. If None, fetches all
                matching rows.

        Returns:
            A DataScan based on the table's current metadata.
        """
        return DataScan(
            table_metadata=self.metadata,
            io=self.io,
            row_filter=row_filter,
            selected_fields=selected_fields,
            case_sensitive=case_sensitive,
            snapshot_id=snapshot_id,
            options=options,
            limit=limit,
            catalog=self.catalog,
            table_identifier=self._identifier,
            table_config=self.config,
            encryption_manager=self.encryption_manager,
        )

    def incremental_append_scan(
        self,
        *,
        from_snapshot_id_exclusive: int | None = None,
        to_snapshot_id_inclusive: int | None = None,
        row_filter: str | BooleanExpression = ALWAYS_TRUE,
        selected_fields: tuple[str, ...] = ("*",),
        case_sensitive: bool = True,
        options: Properties = EMPTY_DICT,
        limit: int | None = None,
    ) -> IncrementalAppendScan:
        """Fetch an IncrementalAppendScan based on the table's current metadata.

        The incremental append scan returns the rows added by append snapshots in a snapshot
        range that match the provided row_filter, projected onto the table's current schema.
        Non-append snapshots in the range are skipped, so this is not a changelog scan.

        Args:
            from_snapshot_id_exclusive:
                Optional ID of the snapshot to start the incremental scan from, exclusively. If not set, the scan
                starts from the oldest ancestor of the end snapshot (inclusive).
            to_snapshot_id_inclusive:
                Optional ID of the snapshot to end the incremental scan at, inclusively. If not set, it defaults to
                the table's current snapshot.
            row_filter:
                A string or BooleanExpression that describes the
                desired rows.
            selected_fields:
                A tuple of strings representing the column names
                to return in the output dataframe.
            case_sensitive:
                If True column matching is case sensitive.
            options:
                Additional Table properties as a dictionary of
                string key value pairs to use for this scan.
            limit:
                An integer representing the number of rows to
                return in the scan result. If None, fetches all
                matching rows.

        Returns:
            An IncrementalAppendScan based on the table's current metadata and provided parameters.
        """
        return IncrementalAppendScan(
            table_metadata=self.metadata,
            io=self.io,
            row_filter=row_filter,
            selected_fields=selected_fields,
            case_sensitive=case_sensitive,
            from_snapshot_id=from_snapshot_id_exclusive,
            from_snapshot_inclusive=False,
            to_snapshot_id=to_snapshot_id_inclusive,
            options=options,
            limit=limit,
            encryption_manager=self.encryption_manager,
        )

    @property
    def format_version(self) -> TableVersion:
        return self.metadata.format_version

    def schema(self) -> Schema:
        """Return the schema for this table."""
        return next(schema for schema in self.metadata.schemas if schema.schema_id == self.metadata.current_schema_id)

    def schemas(self) -> dict[int, Schema]:
        """Return a dict of the schema of this table."""
        return {schema.schema_id: schema for schema in self.metadata.schemas}

    def spec(self) -> PartitionSpec:
        """Return the partition spec of this table."""
        return next(spec for spec in self.metadata.partition_specs if spec.spec_id == self.metadata.default_spec_id)

    def specs(self) -> dict[int, PartitionSpec]:
        """Return a dict the partition specs this table."""
        return {spec.spec_id: spec for spec in self.metadata.partition_specs}

    def sort_order(self) -> SortOrder:
        """Return the sort order of this table."""
        return next(
            sort_order for sort_order in self.metadata.sort_orders if sort_order.order_id == self.metadata.default_sort_order_id
        )

    def sort_orders(self) -> dict[int, SortOrder]:
        """Return a dict of the sort orders of this table."""
        return {sort_order.order_id: sort_order for sort_order in self.metadata.sort_orders}

    def last_partition_id(self) -> int:
        """Return the highest assigned partition field ID across all specs or 999 if only the unpartitioned spec exists."""
        if self.metadata.last_partition_id:
            return self.metadata.last_partition_id
        return PARTITION_FIELD_ID_START - 1

    @property
    def properties(self) -> dict[str, str]:
        """Properties of the table."""
        return self.metadata.properties

    def location(self) -> str:
        """Return the table's base location."""
        return self.metadata.location

    def location_provider(self) -> LocationProvider:
        """Return the table's location provider."""
        return load_location_provider(table_location=self.metadata.location, table_properties=self.metadata.properties)

    @property
    def last_sequence_number(self) -> int:
        if isinstance(self.metadata, (TableMetadataV2, TableMetadataV3)):
            return self.metadata.last_sequence_number
        return INITIAL_SEQUENCE_NUMBER

    def current_snapshot(self) -> Snapshot | None:
        """Get the current snapshot for this table, or None if there is no current snapshot."""
        if self.metadata.current_snapshot_id is not None:
            return self.snapshot_by_id(self.metadata.current_snapshot_id)
        return None

    def snapshots(self) -> list[Snapshot]:
        return self.metadata.snapshots

    def snapshot_by_id(self, snapshot_id: int) -> Snapshot | None:
        """Get the snapshot of this table with the given id, or None if there is no matching snapshot."""
        return self.metadata.snapshot_by_id(snapshot_id)

    def snapshot_by_name(self, name: str) -> Snapshot | None:
        """Return the snapshot referenced by the given name or null if no such reference exists."""
        if ref := self.metadata.refs.get(name):
            return self.snapshot_by_id(ref.snapshot_id)
        return None

    def snapshot_as_of_timestamp(self, timestamp_ms: int, inclusive: bool = True) -> Snapshot | None:
        """Get the snapshot that was current as of or right before the given timestamp, or None if there is no matching snapshot.

        Args:
            timestamp_ms: Find snapshot that was current at/before this timestamp
            inclusive: Includes timestamp_ms in search when True. Excludes timestamp_ms when False
        """
        # The snapshot log is not guaranteed to be ordered by timestamp, so pick the latest timestamp rather than the last entry
        candidate: SnapshotLogEntry | None = None
        for log_entry in self.history():
            if log_entry.timestamp_ms > timestamp_ms or (not inclusive and log_entry.timestamp_ms == timestamp_ms):
                continue
            # On equal timestamps the later entry wins, it is the state that was current last
            if candidate is None or log_entry.timestamp_ms >= candidate.timestamp_ms:
                candidate = log_entry
        return self.snapshot_by_id(candidate.snapshot_id) if candidate is not None else None

    def history(self) -> list[SnapshotLogEntry]:
        """Get the snapshot history of this table."""
        return self.metadata.snapshot_log

    def manage_snapshots(self) -> ManageSnapshots:
        """
        Shorthand to run snapshot management operations like create branch, create tag, etc.

        Use table.manage_snapshots().<operation>().commit() to run a specific operation.
        Use table.manage_snapshots().<operation-one>().<operation-two>().commit() to run multiple operations.
        Pending changes are applied on commit.

        We can also use context managers to make more changes. For example,

        with table.manage_snapshots() as ms:
           ms.create_tag(snapshot_id1, "Tag_A").create_tag(snapshot_id2, "Tag_B")
        """
        return ManageSnapshots(transaction=Transaction(self, autocommit=True))

    def update_statistics(self) -> UpdateStatistics:
        """
        Shorthand to run statistics management operations like add statistics and remove statistics.

        Use table.update_statistics().<operation>().commit() to run a specific operation.
        Use table.update_statistics().<operation-one>().<operation-two>().commit() to run multiple operations.

        Pending changes are applied on commit.

        We can also use context managers to make more changes. For example:

        with table.update_statistics() as update:
            update.set_statistics(statistics_file=statistics_file)
            update.remove_statistics(snapshot_id=2)
        """
        return UpdateStatistics(transaction=Transaction(self, autocommit=True))

    def update_partition_statistics(self) -> UpdatePartitionStatistics:
        """
        Shorthand to run partition statistics management operations like set and remove partition statistics.

        Use table.update_partition_statistics().<operation>().commit() to run a specific operation.
        Use table.update_partition_statistics().<operation-one>().<operation-two>().commit() to run multiple operations.

        Pending changes are applied on commit.

        We can also use context managers to make more changes. For example:

        with table.update_partition_statistics() as update:
            update.set_partition_statistics(partition_statistics_file=partition_statistics_file)
            update.remove_partition_statistics(snapshot_id=2)
        """
        return UpdatePartitionStatistics(transaction=Transaction(self, autocommit=True))

    def update_schema(self, allow_incompatible_changes: bool = False, case_sensitive: bool = True) -> UpdateSchema:
        """Create a new UpdateSchema to alter the columns of this table.

        Args:
            allow_incompatible_changes: If changes are allowed that might break downstream consumers.
            case_sensitive: If field names are case-sensitive.

        Returns:
            A new UpdateSchema.
        """
        return UpdateSchema(
            transaction=Transaction(self, autocommit=True),
            allow_incompatible_changes=allow_incompatible_changes,
            case_sensitive=case_sensitive,
            name_mapping=self.name_mapping(),
        )

    def update_sort_order(self, case_sensitive: bool = True) -> UpdateSortOrder:
        """Create a new UpdateSortOrder to update the sort order of this table.

        Returns:
            A new UpdateSortOrder.
        """
        return UpdateSortOrder(transaction=Transaction(self, autocommit=True), case_sensitive=case_sensitive)

    def name_mapping(self) -> NameMapping | None:
        """Return the table's field-id NameMapping."""
        return self.metadata.name_mapping()

    def upsert(
        self,
        df: pa.Table,
        join_cols: list[str] | None = None,
        when_matched_update_all: bool = True,
        when_not_matched_insert_all: bool = True,
        case_sensitive: bool = True,
        branch: str | None = MAIN_BRANCH,
        snapshot_properties: dict[str, str] = EMPTY_DICT,
    ) -> UpsertResult:
        """Shorthand API for performing an upsert to an iceberg table.

        Args:
            df: The input dataframe to upsert with the table's data.
            join_cols: Columns to join on, if not provided, it will use the identifier-field-ids.
            when_matched_update_all: Bool indicating to update rows that are matched but require an update
                due to a value in a non-key column changing
            when_not_matched_insert_all: Bool indicating new rows to be inserted that do not match any
                existing rows in the table
            case_sensitive: Bool indicating if the match should be case-sensitive
            branch: Branch Reference to run the upsert operation
            snapshot_properties: Custom properties to be added to the snapshot summary

        To learn more about the identifier-field-ids: https://iceberg.apache.org/spec/#identifier-field-ids

            Example Use Cases:
                Case 1: Both Parameters = True (Full Upsert)
                Existing row found → Update it
                New row found → Insert it

                Case 2: when_matched_update_all = False, when_not_matched_insert_all = True
                Existing row found → Do nothing (no updates)
                New row found → Insert it

                Case 3: when_matched_update_all = True, when_not_matched_insert_all = False
                Existing row found → Update it
                New row found → Do nothing (no inserts)

                Case 4: Both Parameters = False (No Merge Effect)
                Existing row found → Do nothing
                New row found → Do nothing
                (Function effectively does nothing)

        Returns:
            An UpsertResult class (contains details of rows updated and inserted)
        """
        with self.transaction() as tx:
            return tx.upsert(
                df=df,
                join_cols=join_cols,
                when_matched_update_all=when_matched_update_all,
                when_not_matched_insert_all=when_not_matched_insert_all,
                case_sensitive=case_sensitive,
                branch=branch,
                snapshot_properties=snapshot_properties,
            )

    def append(
        self,
        df: pa.Table | pa.RecordBatchReader | ArrowStreamExportable,
        snapshot_properties: dict[str, str] = EMPTY_DICT,
        branch: str | None = MAIN_BRANCH,
    ) -> None:
        """
        Shorthand API for appending PyArrow data to the table.

        Accepts a ``pa.Table``, a streaming ``pa.RecordBatchReader`` or any other
        object implementing the Arrow PyCapsule stream interface. See
        :meth:`Transaction.append` for streaming semantics and partition
        limitations.

        Args:
            df: An Arrow Table, RecordBatchReader or PyCapsule stream of records to append.
            snapshot_properties: Custom properties to be added to the snapshot summary
            branch: Branch Reference to run the append operation
        """
        with self.transaction() as tx:
            tx.append(df=df, snapshot_properties=snapshot_properties, branch=branch)

    def dynamic_partition_overwrite(
        self, df: pa.Table, snapshot_properties: dict[str, str] = EMPTY_DICT, branch: str | None = MAIN_BRANCH
    ) -> None:
        """Shorthand for dynamic overwriting the table with a PyArrow table.

        Old partitions are auto detected and replaced with data files created for input arrow table.
        Args:
            df: The Arrow dataframe that will be used to overwrite the table
            snapshot_properties: Custom properties to be added to the snapshot summary
            branch: Branch Reference to run the dynamic partition overwrite operation
        """
        with self.transaction() as tx:
            tx.dynamic_partition_overwrite(df=df, snapshot_properties=snapshot_properties, branch=branch)

    def overwrite(
        self,
        df: pa.Table | pa.RecordBatchReader | ArrowStreamExportable,
        overwrite_filter: BooleanExpression | str = ALWAYS_TRUE,
        snapshot_properties: dict[str, str] = EMPTY_DICT,
        case_sensitive: bool = True,
        branch: str | None = MAIN_BRANCH,
    ) -> None:
        """
        Shorthand for overwriting the table with a PyArrow Table or RecordBatchReader.

        Accepts a ``pa.Table``, a streaming ``pa.RecordBatchReader`` or any other
        object implementing the Arrow PyCapsule stream interface. See
        :meth:`Transaction.overwrite` for streaming semantics and partition
        limitations.

        An overwrite may produce zero or more snapshots based on the operation:

            - DELETE: In case existing Parquet files can be dropped completely.
            - OVERWRITE: In case existing Parquet files need to be rewritten to drop rows that match the overwrite filter..
            - APPEND: In case new data is being inserted into the table.

        Args:
            df: An Arrow Table, RecordBatchReader or PyCapsule stream of records to write.
            overwrite_filter: ALWAYS_TRUE when you overwrite all the data,
                              or a boolean expression in case of a partial overwrite
            snapshot_properties: Custom properties to be added to the snapshot summary
            case_sensitive: A bool determine if the provided `overwrite_filter` is case-sensitive
            branch: Branch Reference to run the overwrite operation
        """
        with self.transaction() as tx:
            tx.overwrite(
                df=df,
                overwrite_filter=overwrite_filter,
                case_sensitive=case_sensitive,
                snapshot_properties=snapshot_properties,
                branch=branch,
            )

    def delete(
        self,
        delete_filter: BooleanExpression | str = ALWAYS_TRUE,
        snapshot_properties: dict[str, str] = EMPTY_DICT,
        case_sensitive: bool = True,
        branch: str | None = MAIN_BRANCH,
    ) -> None:
        """
        Shorthand for deleting rows from the table.

        Args:
            delete_filter: The predicate that used to remove rows
            snapshot_properties: Custom properties to be added to the snapshot summary
            case_sensitive: A bool determine if the provided `delete_filter` is case-sensitive
            branch: Branch Reference to run the delete operation
        """
        with self.transaction() as tx:
            tx.delete(
                delete_filter=delete_filter, case_sensitive=case_sensitive, snapshot_properties=snapshot_properties, branch=branch
            )

    def add_files(
        self,
        file_paths: list[str],
        snapshot_properties: dict[str, str] = EMPTY_DICT,
        check_duplicate_files: bool = True,
        branch: str | None = MAIN_BRANCH,
    ) -> None:
        """
        Shorthand API for adding files as data files to the table.

        Args:
            file_paths: The list of full file paths to be added as data files to the table

        Raises:
            FileNotFoundError: If the file does not exist.
            ValueError: If the columns of a file cannot be resolved unambiguously or are incompatible with the table schema.
        """
        with self.transaction() as tx:
            tx.add_files(
                file_paths=file_paths,
                snapshot_properties=snapshot_properties,
                check_duplicate_files=check_duplicate_files,
                branch=branch,
            )

    def delete_files(
        self,
        file_paths: list[str],
        snapshot_properties: dict[str, str] = EMPTY_DICT,
        branch: str | None = MAIN_BRANCH,
    ) -> None:
        """Shorthand API for removing data files from the table.

        Args:
            file_paths: The full paths of the data files to remove.
            snapshot_properties: Custom properties to be added to the snapshot summary.
            branch: Branch Reference to run the delete operation.

        Raises:
            ValueError: If a path is duplicated.
            ValidationException: If a path is not referenced by the table.
        """
        with self.transaction() as tx:
            tx.delete_files(file_paths=file_paths, snapshot_properties=snapshot_properties, branch=branch)

    def update_spec(self, case_sensitive: bool = True) -> UpdateSpec:
        return UpdateSpec(Transaction(self, autocommit=True), case_sensitive=case_sensitive)

    def refs(self) -> dict[str, SnapshotRef]:
        """Return the snapshot references in the table."""
        return self.metadata.refs

    @staticmethod
    def _check_uuid(current_metadata: TableMetadata, new_metadata: TableMetadata) -> None:
        """Validate that the table UUID matches after refresh."""
        current = current_metadata.table_uuid
        refreshed = new_metadata.table_uuid

        if current != refreshed:
            raise ValueError(f"Table UUID does not match: current={current} != refreshed={refreshed}")

    def _do_commit(self, updates: tuple[TableUpdate, ...], requirements: tuple[TableRequirement, ...]) -> None:
        response = self.catalog.commit_table(self, requirements, updates)

        # Ensure table uuid has not changed
        self._check_uuid(self.metadata, response.metadata)

        # https://github.com/apache/iceberg/blob/f6faa58/core/src/main/java/org/apache/iceberg/CatalogUtil.java#L527
        # delete old metadata if METADATA_DELETE_AFTER_COMMIT_ENABLED is set to true and uses
        # TableProperties.METADATA_PREVIOUS_VERSIONS_MAX to determine how many previous versions to keep -
        # everything else will be removed.
        try:
            self.catalog._delete_old_metadata(self.io, self.metadata, response.metadata)
        except Exception as e:
            warnings.warn(f"Failed to delete old metadata after commit: {e}", stacklevel=2)

        self.metadata = response.metadata
        self.metadata_location = response.metadata_location

    def __eq__(self, other: object) -> bool:
        """Return the equality of two instances of the Table class."""
        return (
            self.name() == other.name() and self.metadata == other.metadata and self.metadata_location == other.metadata_location
            if isinstance(other, Table)
            else False
        )

    def __repr__(self) -> str:
        """Return the string representation of the Table class."""
        table_name = self.catalog.table_name_from(self._identifier)
        schema_str = ",\n  ".join(str(column) for column in self.schema().columns if self.schema())
        partition_str = f"partition by: [{', '.join(field.name for field in self.spec().fields if self.spec())}]"
        sort_order_str = f"sort order: [{', '.join(str(field) for field in self.sort_order().fields if self.sort_order())}]"
        snapshot_str = f"snapshot: {str(self.current_snapshot()) if self.current_snapshot() else 'null'}"
        return f"{table_name}(\n  {schema_str}\n),\n{partition_str},\n{sort_order_str},\n{snapshot_str}"

    def to_daft(self) -> daft.DataFrame:
        """Read a Daft DataFrame lazily from this Iceberg table.

        Returns:
            daft.DataFrame: Unmaterialized Daft Dataframe created from the Iceberg table
        """
        import daft

        return daft.read_iceberg(self)

    def to_bodo(self) -> bd.DataFrame:
        """Read a bodo DataFrame lazily from this Iceberg table.

        Returns:
            bd.DataFrame: Unmaterialized Bodo Dataframe created from the Iceberg table
        """
        import bodo.pandas as bd

        return bd.read_iceberg_table(self)

    def to_polars(self, **kwargs: Any) -> pl.LazyFrame:
        """Lazily read from this Apache Iceberg table.

        Args:
            **kwargs: Additional keyword arguments to forward to :func:`polars.scan_iceberg`
                (e.g. ``storage_options``, ``snapshot_id``, ``reader_override``).

        Returns:
            pl.LazyFrame: Unmaterialized Polars LazyFrame created from the Iceberg table.
        """
        import polars as pl

        return pl.scan_iceberg(self, **kwargs)


class StaticTable(Table):
    """Load a table directly from a metadata file (i.e., without using a catalog)."""

    def refresh(self) -> Table:
        """Refresh the current table metadata."""
        raise NotImplementedError("To be implemented")

    @classmethod
    def _metadata_location_from_version_hint(cls, metadata_location: str, properties: Properties = EMPTY_DICT) -> str:
        # Using os.path.join here would produce "\" separators on Windows, breaking URI locations
        metadata_dir = f"{metadata_location.rstrip('/')}/metadata"
        version_hint_location = f"{metadata_dir}/version-hint.text"
        io = load_file_io(properties=properties, location=version_hint_location)
        file = io.new_input(version_hint_location)

        with file.open() as stream:
            # Like Java's HadoopTableOperations, only the first line counts, so a trailing newline is fine
            lines = stream.read().decode("utf-8").splitlines()

        content = lines[0] if lines else ""
        if content.endswith((".metadata.json", ".metadata.json.gz")):
            return f"{metadata_dir}/{content}"
        if content.isnumeric():
            # Like Java's HadoopTableOperations, the version's file may be gzip compressed, possibly with the legacy name
            candidates = [
                f"{metadata_dir}/v{content}{suffix}" for suffix in (".metadata.json", ".gz.metadata.json", ".metadata.json.gz")
            ]
            return next((candidate for candidate in candidates if io.new_input(candidate).exists()), candidates[0])
        return f"{metadata_dir}/{content}.metadata.json"

    @classmethod
    def from_metadata(cls, metadata_location: str, properties: Properties = EMPTY_DICT) -> StaticTable:
        if not metadata_location.endswith((".metadata.json", ".metadata.json.gz")):
            metadata_location = StaticTable._metadata_location_from_version_hint(metadata_location, properties)

        io = load_file_io(properties=properties, location=metadata_location)
        file = io.new_input(metadata_location)

        from pyiceberg.serializers import FromInputFile

        metadata = FromInputFile.table_metadata(file)

        from pyiceberg.catalog.noop import NoopCatalog

        return cls(
            identifier=("static-table", metadata_location),
            metadata_location=metadata_location,
            metadata=metadata,
            io=load_file_io({**metadata.properties, **properties}, location=metadata_location),
            catalog=NoopCatalog("static-table"),
        )


class StagedTable(Table):
    def refresh(self) -> Table:
        raise ValueError("Cannot refresh a staged table")

    def scan(
        self,
        row_filter: str | BooleanExpression = ALWAYS_TRUE,
        selected_fields: tuple[str, ...] = ("*",),
        case_sensitive: bool = True,
        snapshot_id: int | None = None,
        options: Properties = EMPTY_DICT,
        limit: int | None = None,
    ) -> DataScan:
        raise ValueError("Cannot scan a staged table")

    def incremental_append_scan(
        self,
        *,
        from_snapshot_id_exclusive: int | None = None,
        to_snapshot_id_inclusive: int | None = None,
        row_filter: str | BooleanExpression = ALWAYS_TRUE,
        selected_fields: tuple[str, ...] = ("*",),
        case_sensitive: bool = True,
        options: Properties = EMPTY_DICT,
        limit: int | None = None,
    ) -> IncrementalAppendScan:
        raise ValueError("Cannot scan a staged table")

    def to_daft(self) -> daft.DataFrame:
        raise ValueError("Cannot convert a staged table to a Daft DataFrame")


def _parse_row_filter(expr: str | BooleanExpression) -> BooleanExpression:
    """Accept an expression in the form of a BooleanExpression or a string.

    In the case of a string, it will be converted into a unbound BooleanExpression.

    Args:
        expr: Expression as a BooleanExpression or a string.

    Returns: An unbound BooleanExpression.
    """
    from pyiceberg.expressions import parser

    return parser.parse(expr) if isinstance(expr, str) else expr


class BaseScan(ABC):
    """A base class for all table scans."""

    table_metadata: TableMetadata
    io: FileIO
    row_filter: BooleanExpression
    selected_fields: tuple[str, ...]
    case_sensitive: bool
    options: Properties
    limit: int | None
    encryption_manager: EncryptionManager | None

    def __init__(
        self,
        table_metadata: TableMetadata,
        io: FileIO,
        row_filter: str | BooleanExpression = ALWAYS_TRUE,
        selected_fields: tuple[str, ...] = ("*",),
        case_sensitive: bool = True,
        options: Properties = EMPTY_DICT,
        limit: int | None = None,
        encryption_manager: EncryptionManager | None = None,
    ):
        self.table_metadata = table_metadata
        self.io = io
        self.row_filter = _parse_row_filter(row_filter)
        self.selected_fields = selected_fields
        self.case_sensitive = case_sensitive
        self.options = options
        if limit is not None and limit < 0:
            raise ValueError(f"Limit must be non-negative, got: {limit}")
        self.limit = limit
        self.encryption_manager = encryption_manager

    @abstractmethod
    def plan_files(self) -> Iterable[ScanTask]: ...

    @abstractmethod
    def to_arrow(self) -> pa.Table: ...

    def update(self, **overrides: Any) -> Self:
        """Create a copy of this table scan with updated fields."""
        from inspect import signature

        # Extract those attributes that are constructor parameters. We don't use self.__dict__ as the kwargs to the
        # constructors because it may contain additional attributes that are not part of the constructor signature.
        params = signature(type(self).__init__).parameters.keys() - {"self"}  # Skip "self" parameter
        kwargs = {param: getattr(self, param) for param in params}  # Assume parameters are attributes

        return type(self)(**{**kwargs, **overrides})

    def select(self, *field_names: str) -> Self:
        if "*" in self.selected_fields:
            return self.update(selected_fields=field_names)
        if "*" in field_names:
            # "*" keeps the current selection under the narrowing semantics of chained select
            return self.update(selected_fields=self.selected_fields)

        def key(name: str) -> str:
            return name if self.case_sensitive else name.lower()

        requested = {key(name) for name in field_names}
        return self.update(selected_fields=tuple(name for name in dict.fromkeys(self.selected_fields) if key(name) in requested))

    def filter(self, expr: str | BooleanExpression) -> Self:
        return self.update(row_filter=And(self.row_filter, _parse_row_filter(expr)))

    def with_case_sensitive(self, case_sensitive: bool = True) -> Self:
        return self.update(case_sensitive=case_sensitive)

    def to_pandas(self, **kwargs: Any) -> pd.DataFrame:
        """Read a Pandas DataFrame eagerly from this Iceberg table.

        Returns:
            pd.DataFrame: Materialized Pandas Dataframe from the Iceberg table
        """
        return self.to_arrow().to_pandas(**kwargs)

    def to_duckdb(self, table_name: str, connection: DuckDBPyConnection | None = None) -> DuckDBPyConnection:
        """Shorthand for loading the Iceberg Table in DuckDB.

        Returns:
            DuckDBPyConnection: In memory DuckDB connection with the Iceberg table.
        """
        import duckdb

        con = connection or duckdb.connect(database=":memory:")
        con.register(table_name, self.to_arrow())

        return con

    def to_ray(self) -> ray.data.dataset.Dataset:
        """Read a Ray Dataset eagerly from this Iceberg table.

        Returns:
            ray.data.dataset.Dataset: Materialized Ray Dataset from the Iceberg table
        """
        import ray

        return ray.data.from_arrow(self.to_arrow())

    def to_polars(self) -> pl.DataFrame:
        """Read a Polars DataFrame from this Iceberg table.

        Returns:
            pl.DataFrame: Materialized Polars Dataframe from the Iceberg table
        """
        import polars as pl

        result = pl.from_arrow(self.to_arrow())
        if isinstance(result, pl.Series):
            result = result.to_frame()

        return result


class TableScan(BaseScan):
    """A base class for table scans targeting a single snapshot."""

    snapshot_id: int | None
    catalog: Catalog | None
    table_identifier: Identifier | None
    table_config: Properties

    def __init__(
        self,
        table_metadata: TableMetadata,
        io: FileIO,
        row_filter: str | BooleanExpression = ALWAYS_TRUE,
        selected_fields: tuple[str, ...] = ("*",),
        case_sensitive: bool = True,
        snapshot_id: int | None = None,
        options: Properties = EMPTY_DICT,
        limit: int | None = None,
        catalog: Catalog | None = None,
        table_identifier: Identifier | None = None,
        table_config: Properties = EMPTY_DICT,
        encryption_manager: EncryptionManager | None = None,
        ref: str | None = None,
    ):
        super().__init__(
            table_metadata=table_metadata,
            io=io,
            row_filter=row_filter,
            selected_fields=selected_fields,
            case_sensitive=case_sensitive,
            options=options,
            limit=limit,
            encryption_manager=encryption_manager,
        )
        self.snapshot_id = snapshot_id
        self.catalog = catalog
        self.table_identifier = table_identifier
        self.table_config = table_config
        self.ref = ref

    def snapshot(self) -> Snapshot | None:
        if self.snapshot_id is not None:
            return self.table_metadata.snapshot_by_id(self.snapshot_id)
        return self.table_metadata.current_snapshot()

    def projection(self) -> Schema:
        current_schema = self.table_metadata.schema()
        if self.snapshot_id is not None and not self._reads_branch():
            snapshot = self.table_metadata.snapshot_by_id(self.snapshot_id)
            if snapshot is not None:
                if snapshot.schema_id is not None:
                    try:
                        current_schema = next(
                            schema for schema in self.table_metadata.schemas if schema.schema_id == snapshot.schema_id
                        )
                    except StopIteration:
                        warnings.warn(f"Metadata does not contain schema with id: {snapshot.schema_id}", stacklevel=2)
            else:
                raise ValueError(f"Snapshot not found: {self.snapshot_id}")

        return project_schema(current_schema, self.selected_fields, self.case_sensitive, self.table_metadata.format_version)

    def use_ref(self, name: str) -> Self:
        if self.snapshot_id is not None:
            raise ValueError(f"Cannot override ref, already set snapshot id={self.snapshot_id}")
        if snapshot := self.table_metadata.snapshot_by_name(name):
            return self.update(snapshot_id=snapshot.snapshot_id, ref=name)

        raise ValueError(f"Cannot scan unknown ref={name}")

    def _reads_branch(self) -> bool:
        # Like Java's SnapshotUtil.schemaFor(table, ref): a branch reads with the table schema, a tag with its snapshot's
        ref = self.table_metadata.refs.get(self.ref) if self.ref is not None else None
        return ref is not None and ref.snapshot_ref_type == SnapshotRefType.BRANCH

    @abstractmethod
    def count(self) -> int: ...


class ScanTask:
    pass


@dataclass(init=False)
class FileScanTask(ScanTask):
    """Task representing a data file and its corresponding delete files."""

    file: DataFile
    delete_files: set[DataFile]
    residual: BooleanExpression
    data_sequence_number: int | None

    def __init__(
        self,
        data_file: DataFile,
        delete_files: set[DataFile] | None = None,
        residual: BooleanExpression = ALWAYS_TRUE,
        data_sequence_number: int | None = None,
    ) -> None:
        self.file = data_file
        self.delete_files = delete_files or set()
        self.residual = residual
        self.data_sequence_number = data_sequence_number

    @staticmethod
    def from_rest_response(
        rest_task: RESTFileScanTask,
        delete_files: list[RESTDeleteFile],
        *,
        fallback_residual: BooleanExpression = ALWAYS_TRUE,
    ) -> FileScanTask:
        """Convert a RESTFileScanTask to a FileScanTask.

        Args:
            rest_task: The REST file scan task.
            delete_files: The list of delete files from the ScanTasks response.
            fallback_residual: The scan filter to use when the server omits the residual.

        Returns:
            A FileScanTask with the converted data and delete files.

        Raises:
            NotImplementedError: If equality delete files are encountered.
        """
        from pyiceberg.catalog.rest.scan_planning import RESTEqualityDeleteFile

        data_file = _rest_file_to_data_file(rest_task.data_file)

        resolved_deletes: set[DataFile] = set()
        if rest_task.delete_file_references:
            for idx in rest_task.delete_file_references:
                delete_file = delete_files[idx]
                if isinstance(delete_file, RESTEqualityDeleteFile):
                    raise NotImplementedError(f"PyIceberg does not yet support equality deletes: {delete_file.file_path}")
                resolved_deletes.add(_rest_file_to_data_file(delete_file, default_referenced_data_file=data_file.file_path))

        return FileScanTask(
            data_file=data_file,
            delete_files=resolved_deletes,
            residual=rest_task.residual_filter if rest_task.residual_filter is not None else fallback_residual,
        )


def _rest_file_to_data_file(rest_file: RESTContentFile, default_referenced_data_file: str | None = None) -> DataFile:
    """Convert a REST content file to a manifest DataFile."""
    from pyiceberg.catalog.rest.scan_planning import RESTDataFile, RESTPositionDeleteFile

    if isinstance(rest_file, RESTDataFile):
        column_sizes = rest_file.column_sizes.to_dict() if rest_file.column_sizes else None
        value_counts = rest_file.value_counts.to_dict() if rest_file.value_counts else None
        null_value_counts = rest_file.null_value_counts.to_dict() if rest_file.null_value_counts else None
        nan_value_counts = rest_file.nan_value_counts.to_dict() if rest_file.nan_value_counts else None
    else:
        column_sizes = None
        value_counts = None
        null_value_counts = None
        nan_value_counts = None

    referenced_data_file = None
    if isinstance(rest_file, RESTPositionDeleteFile):
        referenced_data_file = rest_file.referenced_data_file
        # Infer the DV target from its task only for range reads, preserving whole-Puffin fallback.
        if (
            referenced_data_file is None
            and rest_file.file_format == FileFormat.PUFFIN
            and (rest_file.content_offset is not None or rest_file.content_size_in_bytes is not None)
        ):
            referenced_data_file = default_referenced_data_file

    data_file = DataFile.from_args(
        content=DataFileContent.from_rest_type(rest_file.content),
        file_path=rest_file.file_path,
        file_format=rest_file.file_format,
        partition=Record(*rest_file.partition) if rest_file.partition else Record(),
        record_count=rest_file.record_count,
        file_size_in_bytes=rest_file.file_size_in_bytes,
        column_sizes=column_sizes,
        value_counts=value_counts,
        null_value_counts=null_value_counts,
        nan_value_counts=nan_value_counts,
        split_offsets=rest_file.split_offsets,
        sort_order_id=rest_file.sort_order_id,
        referenced_data_file=referenced_data_file,
        content_offset=rest_file.content_offset if isinstance(rest_file, RESTPositionDeleteFile) else None,
        content_size_in_bytes=rest_file.content_size_in_bytes if isinstance(rest_file, RESTPositionDeleteFile) else None,
        first_row_id=rest_file.first_row_id if isinstance(rest_file, RESTDataFile) else None,
    )
    data_file.spec_id = rest_file.spec_id
    return data_file


def _open_manifest(
    io: FileIO,
    manifest: ManifestFile,
    partition_filter: Callable[[DataFile], bool],
    metrics_evaluator: Callable[[DataFile], bool],
) -> list[ManifestEntry]:
    """Open a manifest file and return matching manifest entries.

    Returns:
        A list of ManifestEntry that matches the provided filters.
    """
    return manifest.fetch_manifest_entry(
        io, discard_deleted=True, entry_filter=lambda e: partition_filter(e.data_file) and metrics_evaluator(e.data_file)
    )


def _min_sequence_number(manifests: list[ManifestFile]) -> int:
    try:
        return min(
            manifest.min_sequence_number or INITIAL_SEQUENCE_NUMBER
            for manifest in manifests
            if manifest.content == ManifestContent.DATA
        )
    except ValueError:
        # In case of an empty iterator
        return INITIAL_SEQUENCE_NUMBER


def _to_arrow_via_file_scan_tasks(
    scan: BaseScan, projected_schema: Schema, tasks: Iterable[FileScanTask], dictionary_columns: tuple[str, ...] = ()
) -> pa.Table:
    """Materialize a scan into an Arrow table given its planned ``FileScanTask``s."""
    from pyiceberg.io.pyarrow import ArrowScan

    return ArrowScan(
        scan.table_metadata,
        scan.io,
        projected_schema,
        scan.row_filter,
        scan.case_sensitive,
        scan.limit,
        dictionary_columns=dictionary_columns,
    ).to_table(tasks)


def _to_arrow_batch_reader_via_file_scan_tasks(
    scan: BaseScan,
    projected_schema: Schema,
    tasks: Iterable[FileScanTask],
    dictionary_columns: tuple[str, ...] = (),
    include_field_ids: bool = True,
) -> pa.RecordBatchReader:
    """Stream a scan into an Arrow ``RecordBatchReader`` given its planned ``FileScanTask``s."""
    import pyarrow as pa

    from pyiceberg.io.pyarrow import ArrowScan, schema_to_pyarrow

    target_schema = schema_to_pyarrow(projected_schema, include_field_ids=include_field_ids)
    batches = ArrowScan(
        scan.table_metadata,
        scan.io,
        projected_schema,
        scan.row_filter,
        scan.case_sensitive,
        scan.limit,
        dictionary_columns=dictionary_columns,
    ).to_record_batches(tasks)

    if dictionary_columns:
        # Arrow determines the dictionary type; the projection owns field IDs and nullability.
        dict_col_set = set(dictionary_columns)
        first_batch = next(batches, None)
        if first_batch is not None:
            batches = chain([first_batch], batches)
            target_schema = pa.schema(
                [
                    field.with_type(first_batch.schema.field(field.name).type) if field.name in dict_col_set else field
                    for field in target_schema
                ],
                metadata=cast(dict[bytes | str, bytes | str] | None, target_schema.metadata),
            )

    return pa.RecordBatchReader.from_batches(target_schema, batches).cast(target_schema)


class DataScan(TableScan):
    @cached_property
    def _manifest_planner(self) -> ManifestGroupPlanner:
        return ManifestGroupPlanner(
            table_metadata=self.table_metadata,
            io=self.io,
            row_filter=self.row_filter,
            case_sensitive=self.case_sensitive,
            options=self.options,
        )

    @cached_property
    def partition_filters(self) -> KeyDefaultDict[int, BooleanExpression]:
        return self._manifest_planner.partition_filters

    def _plan_manifest_entries(self) -> Iterator[list[ManifestEntry]]:
        """Filter and return manifest entries based on partition and metrics evaluators.

        Returns:
            Iterator of ManifestEntry objects that match the scan's partition filter.
        """
        snapshot = self.snapshot()
        if not snapshot:
            return iter([])

        return self._manifest_planner.plan_manifest_entries(snapshot.manifests(self.io, self.encryption_manager))

    def _should_use_server_side_planning(self) -> bool:
        """Check if server-side scan planning should be used for this scan."""
        if not self.catalog:
            return False
        return self.catalog.supports_server_side_planning(self.table_config)

    def _plan_files_server_side(self) -> Iterable[FileScanTask]:
        """Plan files using REST server-side scan planning."""
        from pyiceberg.catalog.rest import RestCatalog
        from pyiceberg.catalog.rest.scan_planning import PlanTableScanRequest

        if not isinstance(self.catalog, RestCatalog):
            raise TypeError("REST scan planning requires a RestCatalog")
        if self.table_identifier is None:
            raise ValueError("REST scan planning requires a table identifier")

        # Metadata columns are not in the table schema, so the server cannot resolve them
        schema_fields, _ = split_selected_fields(self.table_metadata.schema(), self.selected_fields, self.case_sensitive)
        has_row_filter = self.row_filter != ALWAYS_TRUE
        request = PlanTableScanRequest(
            snapshot_id=self.snapshot_id,
            select=list(schema_fields) if schema_fields != ("*",) else None,
            filter=self.row_filter if has_row_filter else None,
            case_sensitive=self.case_sensitive,
            # A server may plan only enough files to hold the limit. A row filter can remove rows from those
            # files, so send the limit only when the scan has no row filter.
            min_rows_requested=self.limit if not has_row_filter else None,
        )

        result = self.catalog._plan_scan_result(self.table_identifier, request)
        location = result.tasks[0].file.file_path if result.tasks else None
        plan_io = self.catalog._file_io_from_plan(self.io.properties, result.storage_credentials, location)
        if plan_io is not None:
            self.io = plan_io
        return result.tasks

    def _plan_files_local(self) -> Iterable[FileScanTask]:
        """Plan files locally by reading manifests."""
        snapshot = self.snapshot()
        if not snapshot:
            if self.snapshot_id is not None:
                raise ValueError(f"Snapshot not found: {self.snapshot_id}")
            return []
        return self._manifest_planner.plan_files(snapshot.manifests(self.io, self.encryption_manager))

    def plan_files(self) -> Iterable[FileScanTask]:
        """Plans the relevant files by filtering on the PartitionSpecs.

        If the table comes from a REST catalog with scan planning enabled,
        this will use server-side scan planning. Otherwise, it falls back
        to local planning.

        Returns:
            List of FileScanTasks that contain both data and delete files.
        """
        if self._should_use_server_side_planning():
            return self._plan_files_server_side()
        return self._plan_files_local()

    def to_arrow(self, dictionary_columns: tuple[str, ...] = ()) -> pa.Table:
        """Read an Arrow table eagerly from this DataScan.

        All rows will be loaded into memory at once.

        Args:
            dictionary_columns:
                A tuple of column names that PyArrow should read as
                dictionary-encoded (``pa.DictionaryArray``).  Dictionary
                encoding can substantially reduce memory usage for columns
                with low-cardinality repeated string values.
                Only applies to Parquet files; silently ignored for ORC.

        Returns:
            pa.Table: Materialized Arrow Table from the Iceberg table's DataScan
        """
        return _to_arrow_via_file_scan_tasks(self, self.projection(), self.plan_files(), dictionary_columns=dictionary_columns)

    def to_arrow_batch_reader(self, dictionary_columns: tuple[str, ...] = ()) -> pa.RecordBatchReader:
        """Return an Arrow RecordBatchReader from this DataScan.

        For large results, using a RecordBatchReader requires less memory than
        loading an Arrow Table for the same DataScan, because a RecordBatch
        is read one at a time.

        Args:
            dictionary_columns:
                A tuple of column names that PyArrow should read as
                dictionary-encoded (``pa.DictionaryArray``).  Dictionary
                encoding can substantially reduce memory usage for columns
                with low-cardinality repeated string values.
                Only applies to Parquet files; silently ignored for ORC.

        Returns:
            pa.RecordBatchReader: Arrow RecordBatchReader from the Iceberg table's DataScan
                which can be used to read a stream of record batches one by one.
        """
        # Field IDs are dropped, as in to_arrow() and __arrow_c_stream__. They only have
        # meaning inside this table, and a write to another table would match columns by them.
        return _to_arrow_batch_reader_via_file_scan_tasks(
            self, self.projection(), self.plan_files(), dictionary_columns=dictionary_columns, include_field_ids=False
        )

    def __arrow_c_stream__(self, requested_schema: object | None = None) -> object:
        """Export this scan's result as an Arrow C stream (PyCapsule interface).

        Field IDs are dropped, as in to_arrow(). They only have meaning
        inside this table, and a write to another table would match columns
        by them.
        """
        reader = _to_arrow_batch_reader_via_file_scan_tasks(self, self.projection(), self.plan_files(), include_field_ids=False)
        return reader.__arrow_c_stream__(requested_schema)

    def count(self) -> int:
        # Usage: Calculates the total number of records in a Scan that haven't had positional deletes.
        res = 0
        # Reject invalid selected fields, even though they are not read
        self.projection()
        # every task is a FileScanTask
        tasks = self.plan_files()

        for task in tasks:
            if self.limit is not None and res >= self.limit:
                break

            # task.residual is a Boolean Expression if the filter condition is fully satisfied by the
            # partition value and task.delete_files represents that positional delete haven't been merged yet
            # hence those files have to read as a pyarrow table applying the filter and deletes
            if task.residual == AlwaysTrue() and len(task.delete_files) == 0:
                # Every File has a metadata stat that stores the file record count
                res += task.file.record_count
            else:
                from pyiceberg.io.pyarrow import ArrowScan

                arrow_scan = ArrowScan(
                    table_metadata=self.table_metadata,
                    io=self.io,
                    projected_schema=Schema(),  # Only the row count is needed, ArrowScan adds the columns of the row filter
                    row_filter=self.row_filter,
                    case_sensitive=self.case_sensitive,
                    limit=None if self.limit is None else self.limit - res,
                )
                tbl = arrow_scan.to_table([task])
                res += len(tbl)
        return res if self.limit is None else min(res, self.limit)


class IncrementalAppendScan(BaseScan):
    """An incremental scan of a table's data that accumulates appended data between two snapshots.

    Args:
        from_snapshot_id:
            ID of the snapshot to start the incremental scan from. If None, the scan starts from
            the oldest ancestor of the "to" snapshot (inclusive).
        from_snapshot_inclusive:
            Whether from_snapshot_id is included in the scan. If False, the start snapshot is
            exclusive.
        to_snapshot_id:
            Optional ID of the snapshot to end the incremental scan at, inclusively.
            Omitting it will default to the table's current snapshot.
        row_filter:
            A string or BooleanExpression that describes the
            desired rows
        selected_fields:
            A tuple of strings representing the column names
            to return in the output dataframe.
        case_sensitive:
            If True column matching is case sensitive
        options:
            Additional Table properties as a dictionary of
            string key value pairs to use for this scan.
        limit:
            An integer representing the number of rows to
            return in the scan result. If None, fetches all
            matching rows.
        encryption_manager:
            Decrypts the manifest lists of encrypted snapshots.
    """

    from_snapshot_id: int | None
    from_snapshot_inclusive: bool
    to_snapshot_id: int | None

    def __init__(
        self,
        table_metadata: TableMetadata,
        io: FileIO,
        row_filter: str | BooleanExpression = ALWAYS_TRUE,
        selected_fields: tuple[str, ...] = ("*",),
        case_sensitive: bool = True,
        from_snapshot_id: int | None = None,
        from_snapshot_inclusive: bool = False,
        to_snapshot_id: int | None = None,
        options: Properties = EMPTY_DICT,
        limit: int | None = None,
        encryption_manager: EncryptionManager | None = None,
    ):
        super().__init__(
            table_metadata=table_metadata,
            io=io,
            row_filter=row_filter,
            selected_fields=selected_fields,
            case_sensitive=case_sensitive,
            options=options,
            limit=limit,
            encryption_manager=encryption_manager,
        )
        self.from_snapshot_id = from_snapshot_id
        self.from_snapshot_inclusive = from_snapshot_inclusive
        self.to_snapshot_id = to_snapshot_id

    def from_snapshot_id_exclusive(self, from_snapshot_id: int) -> Self:
        """Return a copy of this scan that starts (exclusively) from the given snapshot ID."""
        return self.update(from_snapshot_id=from_snapshot_id, from_snapshot_inclusive=False)

    def from_snapshot_id_inclusive(self, from_snapshot_id: int) -> Self:
        """Return a copy of this scan that starts (inclusively) from the given snapshot ID."""
        return self.update(from_snapshot_id=from_snapshot_id, from_snapshot_inclusive=True)

    def to_snapshot_id_inclusive(self, to_snapshot_id: int) -> Self:
        """Return a copy of this scan that ends (inclusively) at the given snapshot ID."""
        return self.update(to_snapshot_id=to_snapshot_id)

    def projection(self) -> Schema:
        return project_schema(
            self.table_metadata.schema(), self.selected_fields, self.case_sensitive, self.table_metadata.format_version
        )

    def plan_files(self) -> Iterable[FileScanTask]:
        """Plans the relevant files added between the specified snapshots."""
        # With neither bound set, an empty table (no current snapshot) has nothing to scan.
        if self.from_snapshot_id is None and self.to_snapshot_id is None and self.table_metadata.current_snapshot() is None:
            return []

        from_snapshot_id_exclusive, to_snapshot_id = self._validate_and_resolve_snapshots()

        append_snapshots = [
            snapshot
            for snapshot in ancestors_between_ids(
                from_snapshot_id_exclusive=from_snapshot_id_exclusive,
                to_snapshot_id_inclusive=to_snapshot_id,
                table_metadata=self.table_metadata,
            )
            if snapshot.summary is not None and snapshot.summary.operation == Operation.APPEND
        ]
        if len(append_snapshots) == 0:
            return []

        append_snapshot_ids = {snapshot.snapshot_id for snapshot in append_snapshots}

        manifests = list(
            {
                manifest_file
                for snapshot in append_snapshots
                for manifest_file in snapshot.manifests(self.io, self.encryption_manager)
                if manifest_file.content == ManifestContent.DATA and manifest_file.added_snapshot_id in append_snapshot_ids
            }
        )

        return ManifestGroupPlanner(
            table_metadata=self.table_metadata,
            io=self.io,
            row_filter=self.row_filter,
            case_sensitive=self.case_sensitive,
            options=self.options,
        ).plan_files(
            manifests=manifests,
            manifest_entry_filter=lambda manifest_entry: (
                manifest_entry.snapshot_id in append_snapshot_ids and manifest_entry.status == ManifestEntryStatus.ADDED
            ),
        )

    def to_arrow(self, dictionary_columns: tuple[str, ...] = ()) -> pa.Table:
        """Read an Arrow table eagerly from this IncrementalAppendScan.

        All rows will be loaded into memory at once.

        Args:
            dictionary_columns:
                A tuple of column names that PyArrow should read as
                dictionary-encoded (``pa.DictionaryArray``).  Dictionary
                encoding can substantially reduce memory usage for columns
                with low-cardinality repeated string values.
                Only applies to Parquet files; silently ignored for ORC.

        Returns:
            pa.Table: Materialized Arrow Table from the Iceberg table's IncrementalAppendScan
        """
        return _to_arrow_via_file_scan_tasks(self, self.projection(), self.plan_files(), dictionary_columns=dictionary_columns)

    def to_arrow_batch_reader(self, dictionary_columns: tuple[str, ...] = ()) -> pa.RecordBatchReader:
        """Return an Arrow RecordBatchReader from this IncrementalAppendScan.

        For large results, using a RecordBatchReader requires less memory than
        loading an Arrow Table for the same IncrementalAppendScan, because a
        RecordBatch is read one at a time.

        Args:
            dictionary_columns:
                A tuple of column names that PyArrow should read as
                dictionary-encoded (``pa.DictionaryArray``).  Dictionary
                encoding can substantially reduce memory usage for columns
                with low-cardinality repeated string values.
                Only applies to Parquet files; silently ignored for ORC.

        Returns:
            pa.RecordBatchReader: Arrow RecordBatchReader from the Iceberg table's IncrementalAppendScan
                which can be used to read a stream of record batches one by one.
        """
        # Field IDs are dropped, as in to_arrow() and __arrow_c_stream__. They only have
        # meaning inside this table, and a write to another table would match columns by them.
        return _to_arrow_batch_reader_via_file_scan_tasks(
            self, self.projection(), self.plan_files(), dictionary_columns=dictionary_columns, include_field_ids=False
        )

    def __arrow_c_stream__(self, requested_schema: object | None = None) -> object:
        """Export this scan's result as an Arrow C stream (PyCapsule interface).

        Field IDs are dropped, as in to_arrow(). They only have meaning
        inside this table, and a write to another table would match columns
        by them.
        """
        reader = _to_arrow_batch_reader_via_file_scan_tasks(self, self.projection(), self.plan_files(), include_field_ids=False)
        return reader.__arrow_c_stream__(requested_schema)

    def _validate_and_resolve_snapshots(self) -> tuple[int | None, int]:
        """Resolve the configured range to ``(from_snapshot_id_exclusive, to_snapshot_id_inclusive)``.

        A ``None`` "from" means the scan starts from the oldest ancestor of the end snapshot.
        """
        # Resolve the inclusive end snapshot, defaulting to the table's current snapshot.
        if self.to_snapshot_id is not None:
            if self.table_metadata.snapshot_by_id(self.to_snapshot_id) is None:
                raise ValueError(f"End snapshot not found in table metadata: {self.to_snapshot_id}")
            to_snapshot_id = self.to_snapshot_id
        else:
            current_snapshot = self.table_metadata.current_snapshot()
            if current_snapshot is None:
                raise ValueError("End snapshot is not set and table has no current snapshot")
            to_snapshot_id = current_snapshot.snapshot_id

        # An unset start scans the whole lineage of the end snapshot (from its oldest ancestor).
        if self.from_snapshot_id is None:
            return None, to_snapshot_id

        if self.from_snapshot_inclusive:
            # An inclusive start must be present (its parent becomes the exclusive boundary, and may
            # be None when the start is the root) and an ancestor of the end snapshot.
            from_snapshot = self.table_metadata.snapshot_by_id(self.from_snapshot_id)
            if from_snapshot is None:
                raise ValueError(f"Start snapshot (inclusive) not found in table metadata: {self.from_snapshot_id}")
            if not is_ancestor_of(to_snapshot_id, self.from_snapshot_id, self.table_metadata):
                raise ValueError(
                    f"Starting snapshot (inclusive) {self.from_snapshot_id} is not an ancestor of end snapshot {to_snapshot_id}"
                )
            return from_snapshot.parent_snapshot_id, to_snapshot_id

        # An exclusive start does not need to be present in the table metadata (it may have been
        # expired). It is valid as long as it is the parent of some ancestor of the end snapshot.
        if not is_parent_ancestor_of(to_snapshot_id, self.from_snapshot_id, self.table_metadata):
            raise ValueError(
                f"Starting snapshot (exclusive) {self.from_snapshot_id} is not a parent ancestor of end snapshot {to_snapshot_id}"
            )
        return self.from_snapshot_id, to_snapshot_id


class ManifestGroupPlanner:
    """Plans the scan tasks for a group of manifests."""

    table_metadata: TableMetadata
    io: FileIO
    row_filter: BooleanExpression
    case_sensitive: bool
    options: Properties

    def __init__(
        self,
        table_metadata: TableMetadata,
        io: FileIO,
        row_filter: str | BooleanExpression = ALWAYS_TRUE,
        case_sensitive: bool = True,
        options: Properties = EMPTY_DICT,
        _ignore_residuals: bool = False,
    ):
        self.table_metadata = table_metadata
        self.io = io
        self.row_filter = _parse_row_filter(row_filter)
        self.case_sensitive = case_sensitive
        self.options = options
        # Set when the planned data files are read in full, as in a rewrite. Residuals are then always true, and delete
        # files are kept even if their bounds cannot match the row filter, as no residual drops the rows they delete.
        self._ignore_residuals = _ignore_residuals

    @cached_property
    def partition_filters(self) -> KeyDefaultDict[int, BooleanExpression]:
        return KeyDefaultDict(self._build_partition_projection)

    def plan_manifest_entries(self, manifests: Iterable[ManifestFile]) -> Iterator[list[ManifestEntry]]:
        """Filter the given manifests using partition summaries and read the matching manifest entries.

        For each manifest that passes the partition-summary filter, returns a list of its
        manifest entries that match the partition and metrics evaluators. The returned iterator
        yields one list per manifest (in parallel).
        """
        # step 1: filter manifests using partition summaries
        # the filter depends on the partition spec used to write the manifest file, so create a cache of filters for each spec id

        manifest_evaluators: dict[int, Callable[[ManifestFile], bool]] = KeyDefaultDict(self._build_manifest_evaluator)

        manifests = [
            manifest_file for manifest_file in manifests if manifest_evaluators[manifest_file.partition_spec_id](manifest_file)
        ]

        # step 2: filter the data files in each manifest
        # this filter depends on the partition spec used to write the manifest file

        partition_evaluators: dict[int, Callable[[DataFile], bool]] = KeyDefaultDict(self._build_partition_evaluator)
        metrics_evaluator = self._build_metrics_evaluator()

        min_sequence_number = _min_sequence_number(manifests)

        executor = ExecutorFactory.get_or_create()
        return executor.map(
            lambda args: _open_manifest(*args),
            [
                (
                    self.io,
                    manifest,
                    partition_evaluators[manifest.partition_spec_id],
                    metrics_evaluator
                    if manifest.content == ManifestContent.DATA or not self._ignore_residuals
                    else lambda _: True,
                )
                for manifest in manifests
                if self._check_sequence_number(min_sequence_number, manifest)
            ],
        )

    def plan_files(
        self,
        manifests: Iterable[ManifestFile],
        manifest_entry_filter: Callable[[ManifestEntry], bool] = lambda _: True,
    ) -> Iterable[FileScanTask]:
        """Plan the file scan tasks for the given manifests.

        ``manifest_entry_filter`` is an additional predicate applied after the partition
        evaluator; entries for which it returns False are excluded from the result.

        Returns:
            List of FileScanTasks that contain both data and delete files.
        """
        data_entries: list[ManifestEntry] = []
        delete_index = DeleteFileIndex()

        residual_evaluators: dict[int, ResidualEvaluator] = KeyDefaultDict(self._build_residual_evaluator)
        referenced_field_ids = extract_field_ids(
            bind(self.table_metadata.schema(), self.row_filter, case_sensitive=self.case_sensitive)
        )
        partition_specs = self.table_metadata.specs()
        residual_cache_key_positions: dict[int, tuple[int, ...]] = KeyDefaultDict(
            lambda spec_id: tuple(
                pos
                for pos, partition_field in enumerate(partition_specs[spec_id].fields)
                if partition_field.source_id in referenced_field_ids
            )
        )
        # A residual can only depend on partition fields derived from source columns
        # referenced by the scan filter. Keep the cache local and bounded.
        residual_cache_max_size = property_as_int(
            self.options,
            TableProperties.RESIDUAL_CACHE_MAX_SIZE,
            TableProperties.RESIDUAL_CACHE_MAX_SIZE_DEFAULT,
        )
        if residual_cache_max_size is None or residual_cache_max_size <= 0:
            raise ValueError(f"{TableProperties.RESIDUAL_CACHE_MAX_SIZE} must be a positive integer")
        residual_cache: LRUCache[tuple[int, tuple[Any, ...]], BooleanExpression] = LRUCache(maxsize=residual_cache_max_size)

        def residual_for(data_file: DataFile) -> BooleanExpression:
            partition = data_file.partition
            partition_values = tuple(partition[pos] for pos in residual_cache_key_positions[data_file.spec_id])
            cache_key = data_file.spec_id, partition_values
            try:
                return residual_cache[cache_key]
            except KeyError:
                residual = residual_evaluators[data_file.spec_id].residual_for(partition)
                residual_cache[cache_key] = residual
                return residual

        for manifest_entry in chain.from_iterable(self.plan_manifest_entries(manifests)):
            if not manifest_entry_filter(manifest_entry):
                continue

            data_file = manifest_entry.data_file
            if data_file.content == DataFileContent.DATA:
                data_entries.append(manifest_entry)
            elif data_file.content == DataFileContent.POSITION_DELETES:
                delete_index.add_delete_file(manifest_entry, partition_key=data_file.partition)
            elif data_file.content == DataFileContent.EQUALITY_DELETES:
                raise ValueError("PyIceberg does not yet support equality deletes: https://github.com/apache/iceberg/issues/6568")
            else:
                raise ValueError(f"Unknown DataFileContent ({data_file.content}): {manifest_entry}")

        return [
            FileScanTask(
                data_entry.data_file,
                delete_files=delete_index.for_data_file(
                    data_entry.sequence_number or INITIAL_SEQUENCE_NUMBER,
                    data_entry.data_file,
                    partition_key=data_entry.data_file.partition,
                ),
                residual=ALWAYS_TRUE if self._ignore_residuals else residual_for(data_entry.data_file),
                data_sequence_number=data_entry.sequence_number,
            )
            for data_entry in data_entries
        ]

    def _build_partition_projection(self, spec_id: int) -> BooleanExpression:
        project = inclusive_projection(self.table_metadata.schema(), self.table_metadata.specs()[spec_id], self.case_sensitive)
        return project(self.row_filter)

    def _build_manifest_evaluator(self, spec_id: int) -> Callable[[ManifestFile], bool]:
        spec = self.table_metadata.specs()[spec_id]
        return manifest_evaluator(spec, self.table_metadata.schema(), self.partition_filters[spec_id], self.case_sensitive)

    def _build_partition_evaluator(self, spec_id: int) -> Callable[[DataFile], bool]:
        spec = self.table_metadata.specs()[spec_id]
        partition_type = spec.partition_type(self.table_metadata.schema())
        partition_schema = Schema(*partition_type.fields)
        partition_expr = self.partition_filters[spec_id]
        evaluator = expression_evaluator(partition_schema, partition_expr, self.case_sensitive)

        # Expression evaluators keep input-specific state local to each call, so the
        # prepared evaluator can be shared by every manifest using this spec.
        return lambda data_file: evaluator(data_file.partition)

    def _build_metrics_evaluator(self) -> Callable[[DataFile], bool]:
        schema = self.table_metadata.schema()
        include_empty_files = strtobool(self.options.get("include_empty_files", "false"))

        # Metrics evaluators keep file-specific state local to each call, so one
        # prepared evaluator can be shared across all manifest tasks in this plan.
        return _InclusiveMetricsEvaluator(
            schema,
            self.row_filter,
            self.case_sensitive,
            include_empty_files,
        ).eval

    def _build_residual_evaluator(self, spec_id: int) -> ResidualEvaluator:
        spec = self.table_metadata.specs()[spec_id]

        from pyiceberg.expressions.visitors import residual_evaluator_of

        return residual_evaluator_of(
            spec=spec,
            expr=self.row_filter,
            case_sensitive=self.case_sensitive,
            schema=self.table_metadata.schema(),
        )

    @staticmethod
    def _check_sequence_number(min_sequence_number: int, manifest: ManifestFile) -> bool:
        """Ensure that no manifests are loaded that contain deletes that are older than the data.

        Args:
            min_sequence_number (int): The minimal sequence number.
            manifest (ManifestFile): A ManifestFile that can be either data or deletes.

        Returns:
            Boolean indicating if it is either a data file, or a relevant delete file.
        """
        return manifest.content == ManifestContent.DATA or (
            # Not interested in deletes that are older than the data
            manifest.content == ManifestContent.DELETES
            and (manifest.sequence_number or INITIAL_SEQUENCE_NUMBER) >= min_sequence_number
        )


@dataclass(frozen=True)
class WriteTask:
    """Task with the parameters for writing a DataFile."""

    write_uuid: uuid.UUID
    task_id: int
    schema: Schema
    record_batches: list[pa.RecordBatch]
    sort_order_id: int | None = None
    partition_key: PartitionKey | None = None

    def generate_data_file_filename(self, extension: str) -> str:
        # Mimics the behavior in the Java API:
        # https://github.com/apache/iceberg/blob/a582968975dd30ff4917fbbe999f1be903efac02/core/src/main/java/org/apache/iceberg/io/OutputFileFactory.java#L92-L101
        return f"00000-{self.task_id}-{self.write_uuid}.{extension}"


def _parquet_files_to_data_files(table_metadata: TableMetadata, file_paths: list[str], io: FileIO) -> Iterable[DataFile]:
    """Convert a list files into DataFiles.

    Returns:
        An iterable that supplies DataFiles that describe the parquet files.
    """
    from pyiceberg.io.pyarrow import parquet_file_to_data_file

    executor = ExecutorFactory.get_or_create()
    futures = [executor.submit(parquet_file_to_data_file, io, table_metadata, file_path) for file_path in file_paths]

    return [f.result() for f in futures if f.result()]
