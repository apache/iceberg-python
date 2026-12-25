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
import uuid
import weakref
from abc import abstractmethod
from collections import defaultdict
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import cached_property, lru_cache
from typing import TYPE_CHECKING, Generic

from pyiceberg.avro.codecs import AvroCompressionCodec
from pyiceberg.exceptions import (
    NoSuchSnapshotRefError,
    NotAncestorError,
    SnapshotRefTypeError,
    ValidationException,
)
from pyiceberg.expressions import AlwaysFalse, BooleanExpression, Or
from pyiceberg.expressions.visitors import (
    ROWS_MIGHT_NOT_MATCH,
    ROWS_MUST_MATCH,
    _InclusiveMetricsEvaluator,
    _StrictMetricsEvaluator,
    expression_evaluator,
    inclusive_projection,
    manifest_evaluator,
    residual_evaluator_of,
)
from pyiceberg.io import FileIO, OutputFile
from pyiceberg.manifest import (
    DataFile,
    DataFileContent,
    ManifestContent,
    ManifestEntry,
    ManifestEntryStatus,
    ManifestFile,
    ManifestWriter,
    write_manifest,
    write_manifest_list,
)
from pyiceberg.partitioning import PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table.deletion_vector import _is_deletion_vector, _validate_deletion_vector_content
from pyiceberg.table.locations import LocationProvider, load_location_provider
from pyiceberg.table.metadata import INITIAL_ROW_ID, TableMetadataV3
from pyiceberg.table.refs import MAIN_BRANCH, SnapshotRef, SnapshotRefType
from pyiceberg.table.snapshots import (
    Operation,
    Snapshot,
    SnapshotSummaryCollector,
    Summary,
    ancestors_of,
    is_ancestor_of,
    latest_ancestor_before_timestamp,
    update_snapshot_summaries,
)
from pyiceberg.table.update import (
    AddSnapshotUpdate,
    AssertRefSnapshotId,
    RemoveSnapshotRefUpdate,
    RemoveSnapshotsUpdate,
    SetSnapshotRefUpdate,
    TableRequirement,
    TableUpdate,
    U,
    UpdatesAndRequirements,
    UpdateTableMetadata,
)
from pyiceberg.typedef import EMPTY_DICT, KeyDefaultDict, Properties, Record
from pyiceberg.utils.bin_packing import ListPacker
from pyiceberg.utils.concurrent import ExecutorFactory
from pyiceberg.utils.datetime import datetime_to_millis
from pyiceberg.utils.deprecated import deprecation_message
from pyiceberg.utils.properties import property_as_bool, property_as_int

if TYPE_CHECKING:
    from pyiceberg.table import Transaction
    from pyiceberg.table.metadata import TableMetadata

logger = logging.getLogger(__name__)


def _new_manifest_file_name(num: int, commit_uuid: uuid.UUID) -> str:
    return f"{commit_uuid}-m{num}.avro"


def _new_manifest_list_file_name(snapshot_id: int, attempt: int, commit_uuid: uuid.UUID) -> str:
    # Mimics the behavior in Java:
    # https://github.com/apache/iceberg/blob/c862b9177af8e2d83122220764a056f3b96fd00c/core/src/main/java/org/apache/iceberg/SnapshotProducer.java#L491
    return f"snap-{snapshot_id}-{attempt}-{commit_uuid}.avro"


@dataclass(frozen=True)
class CommitWindow:
    """Tracks the commit range to validate against during retry.

    base_id: The starting snapshot id (exclusive lower bound, fixed across retries). It is kept
        even when the refreshed metadata no longer exposes the snapshot.
    head: The branch HEAD snapshot after metadata refresh (inclusive upper bound).
    """

    base_id: int | None
    head: Snapshot | None

    @classmethod
    def resolve(cls, metadata: TableMetadata, base_id: int | None, branch: str | None) -> CommitWindow:
        """Resolve a CommitWindow from metadata, starting snapshot ID, and target branch."""
        return cls(base_id=base_id, head=metadata.snapshot_by_name(branch))

    def is_empty(self) -> bool:
        """Return True if no concurrent commits occurred (validation can be skipped).

        A None base_id means the operation started on a table with no snapshots. If a head
        exists, another writer landed a snapshot concurrently, so the window is not empty.
        """
        return self.head is None or (self.base_id is not None and self.base_id == self.head.snapshot_id)


def _manifest_content(content_file: DataFile) -> ManifestContent:
    return ManifestContent.DATA if content_file.content == DataFileContent.DATA else ManifestContent.DELETES


def _manifest_compression(properties: Properties) -> AvroCompressionCodec:
    from pyiceberg.table import TableProperties

    if TableProperties.MANIFEST_COMPRESSION not in properties and TableProperties.WRITE_AVRO_COMPRESSION in properties:
        deprecation_message(
            deprecated_in="0.13.0",
            removed_in="0.14.0",
            help_message=f"Using {TableProperties.WRITE_AVRO_COMPRESSION} for manifests is deprecated. "
            f"Set {TableProperties.MANIFEST_COMPRESSION} instead.",
        )
    return properties.get(  # type: ignore
        TableProperties.MANIFEST_COMPRESSION,
        properties.get(TableProperties.WRITE_AVRO_COMPRESSION, TableProperties.MANIFEST_COMPRESSION_DEFAULT),
    )


class _SnapshotProducer(UpdateTableMetadata[U], Generic[U]):
    commit_uuid: uuid.UUID
    _io: FileIO
    _operation: Operation
    _snapshot_id: int
    _parent_snapshot_id: int | None
    _starting_snapshot_id: int | None
    _added_data_files: list[DataFile]
    _manifest_num_counter: itertools.count[int]
    _deleted_data_files: set[DataFile]
    _compression: AvroCompressionCodec
    _target_branch: str | None
    _predicate: BooleanExpression
    _case_sensitive: bool
    _commit_window: CommitWindow | None
    _written_manifests: list[str]
    _uncommitted_manifests: list[str]
    _written_manifest_lists: list[str]
    _isolation_operation: Operation
    _retry_validator: Callable[[], None] | None

    def __init__(
        self,
        operation: Operation,
        transaction: Transaction,
        io: FileIO,
        commit_uuid: uuid.UUID | None = None,
        snapshot_properties: dict[str, str] = EMPTY_DICT,
        branch: str | None = MAIN_BRANCH,
    ) -> None:
        super().__init__(transaction)
        self.commit_uuid = commit_uuid or uuid.uuid4()
        self._io = io
        self._operation = operation
        self._snapshot_id = self._transaction.table_metadata.new_snapshot_id()
        self._added_data_files = []
        self._deleted_data_files = set()
        self.snapshot_properties = snapshot_properties
        self._manifest_num_counter = itertools.count(0)
        self._written_manifests = []
        self._uncommitted_manifests = []
        self._written_manifest_lists = []
        self._compression = _manifest_compression(self._transaction.table_metadata.properties)
        self._target_branch = self._validate_target_branch(branch=branch)
        self._parent_snapshot_id = self._current_branch_head_id()
        self._starting_snapshot_id = self._parent_snapshot_id
        self._predicate = AlwaysFalse()
        self._case_sensitive = True
        self._commit_window = None
        self._isolation_operation: Operation = Operation.DELETE
        self._retry_validator = None

    def _set_retry_validator(self, validator: Callable[[], None]) -> None:
        self._retry_validator = validator

    def _validate_concurrency(self) -> None:
        """Validate retry-specific invariants and conflicts with concurrent changes."""
        if self._retry_validator is not None:
            self._retry_validator()
        self._validate_concurrent_changes()

    def _validate_target_branch(self, branch: str | None) -> str | None:
        # if branch is none, write will be written into a staging snapshot
        if branch is not None and branch in self._transaction.table_metadata.refs:
            ref = self._transaction.table_metadata.refs[branch]
            if ref.snapshot_ref_type != SnapshotRefType.BRANCH:
                raise ValueError(f"{branch} is a tag, not a branch. Tags cannot be targets for producing snapshots")
        return branch

    def _current_branch_head_id(self) -> int | None:
        """Return the snapshot id at the head of the target branch, or None if the branch has no snapshot."""
        snapshot = self._transaction.table_metadata.snapshot_by_name(self._target_branch)
        return snapshot.snapshot_id if snapshot else None

    def append_data_file(self, data_file: DataFile) -> _SnapshotProducer[U]:
        if data_file.content != DataFileContent.DATA:
            raise ValueError(f"Not a data file: {data_file.file_path}")
        self._added_data_files.append(data_file)
        return self

    def delete_data_file(self, data_file: DataFile) -> _SnapshotProducer[U]:
        self._deleted_data_files.add(data_file)
        return self

    def _added_files(self) -> list[DataFile]:
        """Return the content files added by this snapshot."""
        return self._added_data_files

    def _removed_files(self) -> Iterable[DataFile]:
        """Return the content files removed by this snapshot, for the summary."""
        return self._deleted_data_files

    @abstractmethod
    def _deleted_entries(self) -> list[ManifestEntry]: ...

    @abstractmethod
    def _existing_manifests(self) -> list[ManifestFile]: ...

    def _process_manifests(self, manifests: list[ManifestFile]) -> list[ManifestFile]:
        """To perform any post-processing on the manifests before writing them to the new snapshot."""
        return manifests

    def _manifests(self) -> list[ManifestFile]:
        def _write_added_manifest() -> list[ManifestFile]:
            if added_files := self._added_files():
                added_manifests = []
                partition_groups: dict[tuple[int, ManifestContent], list[DataFile]] = defaultdict(list)
                for data_file in added_files:
                    partition_groups[(data_file.spec_id, _manifest_content(data_file))].append(data_file)
                for (spec_id, content), data_files in partition_groups.items():
                    with self.new_manifest_writer(self.spec(spec_id), content) as writer:
                        for data_file in data_files:
                            writer.add(
                                ManifestEntry.from_args(
                                    status=ManifestEntryStatus.ADDED,
                                    snapshot_id=self._snapshot_id,
                                    sequence_number=None,
                                    file_sequence_number=None,
                                    data_file=data_file,
                                )
                            )
                    added_manifests.append(writer.to_manifest_file())
                return added_manifests
            return []

        def _write_delete_manifest() -> list[ManifestFile]:
            if len(deleted_entries) > 0:
                deleted_manifests = []
                partition_groups: dict[tuple[int, ManifestContent], list[ManifestEntry]] = defaultdict(list)
                for deleted_entry in deleted_entries:
                    data_file = deleted_entry.data_file
                    partition_groups[(data_file.spec_id, _manifest_content(data_file))].append(deleted_entry)
                for (spec_id, content), entries in partition_groups.items():
                    with self.new_manifest_writer(self.spec(spec_id), content) as writer:
                        for entry in entries:
                            writer.add_entry(entry)
                    deleted_manifests.append(writer.to_manifest_file())
                return deleted_manifests
            return []

        # Updates self._predicate with computed partition predicate for manifest pruning
        self._build_delete_files_partition_predicate()
        # Plan deletes before starting manifest writers so validation failures do not leave orphaned manifests
        deleted_entries = self._deleted_entries()

        executor = ExecutorFactory.get_or_create()

        added_manifests = executor.submit(_write_added_manifest)
        delete_manifests = executor.submit(_write_delete_manifest)
        existing_manifests = executor.submit(self._existing_manifests)

        return self._process_manifests(added_manifests.result() + delete_manifests.result() + existing_manifests.result())

    def _snapshot_operation(self) -> Operation:
        """Return the operation to write in the snapshot summary."""
        return self._operation

    def _summary(self, snapshot_properties: dict[str, str] = EMPTY_DICT) -> Summary:
        from pyiceberg.table import TableProperties

        # avoid copying metadata for each data file
        table_metadata = self._transaction.table_metadata
        schema = table_metadata.schema()
        specs = table_metadata.specs()

        partition_summary_limit = int(
            table_metadata.properties.get(
                TableProperties.WRITE_PARTITION_SUMMARY_LIMIT, TableProperties.WRITE_PARTITION_SUMMARY_LIMIT_DEFAULT
            )
        )
        ssc = SnapshotSummaryCollector(partition_summary_limit=partition_summary_limit)

        for data_file in self._added_files():
            ssc.add_file(
                data_file=data_file,
                partition_spec=specs[data_file.spec_id],
                schema=schema,
            )

        for data_file in self._removed_files():
            ssc.remove_file(
                data_file=data_file,
                partition_spec=specs[data_file.spec_id],
                schema=schema,
            )

        previous_snapshot = (
            table_metadata.snapshot_by_id(self._parent_snapshot_id) if self._parent_snapshot_id is not None else None
        )

        return update_snapshot_summaries(
            summary=Summary(operation=self._snapshot_operation(), **ssc.build(), **snapshot_properties),
            previous_summary=(previous_snapshot.summary or {}) if previous_snapshot is not None else None,
        )

    def _commit(self) -> UpdatesAndRequirements:
        new_manifests = self._manifests()
        next_sequence_number = self._transaction.table_metadata.next_sequence_number()

        summary = self._summary(self.snapshot_properties)
        file_name = _new_manifest_list_file_name(
            snapshot_id=self._snapshot_id,
            attempt=0,
            commit_uuid=self.commit_uuid,
        )
        manifest_list_file_path = self._location_provider().new_metadata_location(file_name)
        self._written_manifest_lists.append(manifest_list_file_path)

        first_row_id: int | None = None
        added_rows: int | None = None

        if isinstance(self._transaction.table_metadata, TableMetadataV3):
            first_row_id = self._transaction.table_metadata.next_row_id or INITIAL_ROW_ID

        with write_manifest_list(
            format_version=self._transaction.table_metadata.format_version,
            output_file=self._io.new_output(manifest_list_file_path),
            snapshot_id=self._snapshot_id,
            parent_snapshot_id=self._parent_snapshot_id,
            sequence_number=next_sequence_number,
            avro_compression=self._compression,
            first_row_id=first_row_id,
        ) as writer:
            writer.add_manifests(new_manifests)

        if first_row_id is not None and (next_row_id := writer.next_row_id) is not None:
            # row IDs assigned to manifests without a first_row_id, including existing rows of upgraded tables
            added_rows = next_row_id - first_row_id

        snapshot = Snapshot(
            snapshot_id=self._snapshot_id,
            parent_snapshot_id=self._parent_snapshot_id,
            manifest_list=manifest_list_file_path,
            sequence_number=next_sequence_number,
            summary=summary,
            schema_id=self._transaction.table_metadata.current_schema_id,
            first_row_id=first_row_id,
            added_rows=added_rows,
        )

        add_snapshot_update = AddSnapshotUpdate(snapshot=snapshot)

        if self._target_branch is None:
            return (
                (add_snapshot_update,),
                (),
            )
        existing_ref = self._transaction.table_metadata.refs.get(self._target_branch)
        return (
            (
                add_snapshot_update,
                SetSnapshotRefUpdate(
                    snapshot_id=self._snapshot_id,
                    ref_name=self._target_branch,
                    type=SnapshotRefType.BRANCH,
                    max_ref_age_ms=existing_ref.max_ref_age_ms if existing_ref else None,
                    max_snapshot_age_ms=existing_ref.max_snapshot_age_ms if existing_ref else None,
                    min_snapshots_to_keep=existing_ref.min_snapshots_to_keep if existing_ref else None,
                ),
            ),
            (
                AssertRefSnapshotId(
                    snapshot_id=self._transaction.table_metadata.refs[self._target_branch].snapshot_id
                    if self._target_branch in self._transaction.table_metadata.refs
                    else None,
                    ref=self._target_branch,
                ),
            ),
        )

    @property
    def snapshot_id(self) -> int:
        return self._snapshot_id

    def schema(self) -> Schema:
        return self._transaction.table_metadata.schema()

    def spec(self, spec_id: int) -> PartitionSpec:
        return self._transaction.table_metadata.specs()[spec_id]

    def new_manifest_writer(self, spec: PartitionSpec, content: ManifestContent = ManifestContent.DATA) -> ManifestWriter:
        return write_manifest(
            format_version=self._transaction.table_metadata.format_version,
            spec=spec,
            schema=self.schema(),
            output_file=self.new_manifest_output(),
            snapshot_id=self._snapshot_id,
            avro_compression=self._compression,
            content=content,
        )

    def new_manifest_output(self) -> OutputFile:
        file_name = _new_manifest_file_name(num=next(self._manifest_num_counter), commit_uuid=self.commit_uuid)
        file_path = self._location_provider().new_metadata_location(file_name)
        self._written_manifests.append(file_path)
        return self._io.new_output(file_path)

    def _location_provider(self) -> LocationProvider:
        # Use the metadata of the transaction, as for data files, in case it changed the location or properties
        table_metadata = self._transaction.table_metadata
        return load_location_provider(table_location=table_metadata.location, table_properties=table_metadata.properties)

    def fetch_manifest_entry(self, manifest: ManifestFile, discard_deleted: bool = True) -> list[ManifestEntry]:
        return manifest.fetch_manifest_entry(io=self._io, discard_deleted=discard_deleted)

    def commit(self) -> None:
        self._transaction._register_snapshot_producer(self)
        super().commit()

    def _cleanup_uncommitted(self) -> None:
        """Delete manifest files and manifest lists from failed retry attempts."""
        for path in self._uncommitted_manifests:
            try:
                self._io.delete(path)
            except Exception:
                logger.warning("Failed to delete uncommitted manifest: %s", path, exc_info=True)
        self._uncommitted_manifests.clear()
        # Delete all manifest lists except the last one (which the committed snapshot references)
        if len(self._written_manifest_lists) > 1:
            for path in self._written_manifest_lists[:-1]:
                try:
                    self._io.delete(path)
                except Exception:
                    logger.warning("Failed to delete uncommitted manifest list: %s", path, exc_info=True)
            self._written_manifest_lists = self._written_manifest_lists[-1:]

    def _clean_all_uncommitted(self) -> None:
        """Clean up all manifests and manifest lists on abort."""
        for path in itertools.chain(self._uncommitted_manifests, self._written_manifests):
            try:
                self._io.delete(path)
            except Exception:
                logger.warning("Failed to delete uncommitted manifest: %s", path, exc_info=True)
        for path in self._written_manifest_lists:
            try:
                self._io.delete(path)
            except Exception:
                logger.warning("Failed to delete uncommitted manifest list: %s", path, exc_info=True)
        self._uncommitted_manifests.clear()
        self._written_manifests.clear()
        self._written_manifest_lists.clear()

    def _refresh_for_retry(self) -> None:
        """Reset state for a retry attempt with refreshed metadata."""
        self._uncommitted_manifests.extend(self._written_manifests)
        self._written_manifests.clear()
        self._parent_snapshot_id = self._current_branch_head_id()
        # The snapshot id is kept stable across attempts so it acts as an idempotency key: if a
        # previous attempt actually landed but its response was lost, the id can be found in the
        # refreshed metadata and the commit is not repeated.
        self._manifest_num_counter = itertools.count(0)
        self.commit_uuid = uuid.uuid4()

    def _validate_concurrent_changes(self) -> None:
        """Validate that concurrent changes do not conflict with this operation.

        Uses the CommitWindow to determine which catalog commits to validate against.
        The window spans from base (when the operation began) to head (latest branch
        HEAD), covering all external concurrent commits.

        Subclasses that do not require validation (e.g. fast append) should override
        with a no-op.
        """
        from pyiceberg.table.snapshots import IsolationLevel
        from pyiceberg.table.update.validate import (
            _validate_added_data_files,
            _validate_data_files_exist,
            _validate_deleted_data_files,
            _validate_no_new_delete_files,
            _validate_no_new_deletes_for_data_files,
        )

        if self._commit_window is None or self._commit_window.is_empty():
            return

        catalog_head = self._commit_window.head
        starting_snapshot_id = self._commit_window.base_id

        if catalog_head is None:
            return

        table = self._transaction._table
        isolation_level = table.metadata.isolation_level(self._isolation_operation)
        conflict_detection_filter = self._predicate if self._predicate != AlwaysFalse() else None

        if isolation_level == IsolationLevel.SERIALIZABLE and self._conflicts_with_added_data_files():
            _validate_added_data_files(table, catalog_head, conflict_detection_filter, starting_snapshot_id, self._case_sensitive)

        if self._predicate != AlwaysFalse():
            # partition_set is None, so any concurrently committed delete file counts as
            # a conflict even in unrelated partitions. Scope this via partition projection
            # (as Java does) when delete-file write support lands.
            _validate_no_new_delete_files(
                table, catalog_head, conflict_detection_filter, None, starting_snapshot_id, self._case_sensitive
            )
            _validate_deleted_data_files(
                table, catalog_head, conflict_detection_filter, starting_snapshot_id, self._case_sensitive
            )

        if self._deleted_data_files:
            partition_set: dict[int, set[Record]] = defaultdict(set)
            for data_file in self._deleted_data_files:
                partition_set[data_file.spec_id].add(data_file.partition)
            _validate_data_files_exist(
                table,
                catalog_head,
                {data_file.file_path for data_file in self._deleted_data_files},
                starting_snapshot_id,
                partition_set=partition_set,
            )
            _validate_no_new_deletes_for_data_files(table, catalog_head, self._deleted_data_files, starting_snapshot_id)

    def _conflicts_with_added_data_files(self) -> bool:
        """Return whether a concurrent append conflicts with this operation."""
        return True

    def _build_partition_projection(self, spec_id: int) -> BooleanExpression:
        project = inclusive_projection(self.schema(), self.spec(spec_id), self._case_sensitive)
        return project(self._predicate)

    @cached_property
    def partition_filters(self) -> KeyDefaultDict[int, BooleanExpression]:
        """Cache partition projections by spec ID with a weak reference to the producer."""
        producer = weakref.proxy(self)
        return KeyDefaultDict(lambda spec_id: producer._build_partition_projection(spec_id))

    def _build_manifest_evaluator(self, spec_id: int) -> Callable[[ManifestFile], bool]:
        return manifest_evaluator(self.spec(spec_id), self.schema(), self.partition_filters[spec_id], self._case_sensitive)

    def delete_by_predicate(self, predicate: BooleanExpression, case_sensitive: bool = True) -> None:
        self._predicate = Or(self._predicate, predicate)
        self._case_sensitive = case_sensitive

    def _build_delete_files_partition_predicate(self) -> None:
        """Build BooleanExpression based on deleted data files partitions."""
        partition_to_overwrite: dict[int, set[Record]] = {}
        for data_file in self._deleted_data_files:
            group = partition_to_overwrite.setdefault(data_file.spec_id, set())
            group.add(data_file.partition)

        for spec_id, partition_records in partition_to_overwrite.items():
            self.partition_filters[spec_id] = Or(
                self.partition_filters[spec_id],
                self._transaction._build_partition_predicate(
                    partition_records=partition_records,
                    partition_fields=[field.name for field in self.spec(spec_id).fields],
                ),
            )


class _DeleteFiles(_SnapshotProducer["_DeleteFiles"]):
    """Will delete manifest entries from the current snapshot based on the predicate.

    This will produce a DELETE snapshot:
        Data files were removed and their contents logically deleted and/or delete
        files were added to delete rows.

    From the specification
    """

    # The set of data files this delete was planned to drop, frozen at first plan.
    # Reused across retries so the delete is not replanned against a newer head.
    _planned_delete_files: set[DataFile] | None = None

    # The exact files requested by a path-based delete. Unlike a predicate delete, these files
    # must all be present even when the operation is retried against a newer snapshot.
    _explicit_delete_files: set[DataFile] | None

    def __init__(
        self,
        operation: Operation,
        transaction: Transaction,
        io: FileIO,
        commit_uuid: uuid.UUID | None = None,
        snapshot_properties: dict[str, str] = EMPTY_DICT,
        branch: str | None = MAIN_BRANCH,
        explicit_delete_files: set[DataFile] | None = None,
    ) -> None:
        super().__init__(operation, transaction, io, commit_uuid, snapshot_properties, branch)
        self._explicit_delete_files = set(explicit_delete_files) if explicit_delete_files is not None else None

    def _conflicts_with_added_data_files(self) -> bool:
        """Return whether a concurrent append conflicts with this path-based delete."""
        return self._explicit_delete_files is None

    def _commit(self) -> UpdatesAndRequirements:
        # Only produce a commit when there is something to delete
        if self.files_affected:
            return super()._commit()
        return (), ()

    @cached_property
    def _compute_deletes(self) -> tuple[list[ManifestFile], list[ManifestEntry], bool]:
        """Computes all the delete operation and cache it when nothing changes.

        Returns:
            - List of existing manifests that are not affected by the delete operation.
            - The manifest-entries that are deleted based on the metadata.
            - Flag indicating that rewrites of data-files are needed.
        """

        def _copy_with_new_status(entry: ManifestEntry, status: ManifestEntryStatus) -> ManifestEntry:
            return ManifestEntry.from_args(
                status=status,
                # When a file is replaced or deleted from the dataset, its manifest entry fields store the
                # snapshot ID in which the file was deleted and status 2 (deleted).
                snapshot_id=self.snapshot_id if status == ManifestEntryStatus.DELETED else entry.snapshot_id,
                sequence_number=entry.sequence_number,
                file_sequence_number=entry.file_sequence_number,
                data_file=entry.data_file,
            )

        # avoid copying metadata for each evaluator
        table_metadata = self._transaction.table_metadata
        schema = table_metadata.schema()

        manifest_evaluators: dict[int, Callable[[ManifestFile], bool]] = KeyDefaultDict(self._build_manifest_evaluator)
        strict_metrics_evaluator = _StrictMetricsEvaluator(schema, self._predicate, case_sensitive=self._case_sensitive).eval
        inclusive_metrics_evaluator = _InclusiveMetricsEvaluator(
            schema, self._predicate, case_sensitive=self._case_sensitive
        ).eval

        def _build_partition_evaluator(spec_id: int) -> Callable[[Record], bool]:
            partition_schema = Schema(*self.spec(spec_id).partition_type(schema).fields)
            return expression_evaluator(partition_schema, self.partition_filters[spec_id], self._case_sensitive)

        partition_evaluators: dict[int, Callable[[Record], bool]] = KeyDefaultDict(_build_partition_evaluator)

        @lru_cache(maxsize=128)
        def _residual_metrics_evaluator(spec_id: int, partition: Record) -> Callable[[DataFile], bool]:
            residual_evaluator = residual_evaluator_of(self.spec(spec_id), self._predicate, self._case_sensitive, schema)
            residual = residual_evaluator.residual_for(partition)
            return _StrictMetricsEvaluator(schema, residual, case_sensitive=self._case_sensitive).eval

        def _evaluate(spec_id: int, data_file: DataFile) -> tuple[bool, bool]:
            """Return whether all rows of the file match the predicate and, if not, whether some rows might match."""
            if strict_metrics_evaluator(data_file) == ROWS_MUST_MATCH:
                return True, False
            if inclusive_metrics_evaluator(data_file) == ROWS_MIGHT_NOT_MATCH:
                return False, False
            if self.spec(spec_id).is_unpartitioned():
                # Without a partition the residual is the predicate itself, which the bounds could not decide
                return False, True
            # The column bounds cannot decide, for example because they are truncated. Like Java's ManifestFilterManager,
            # let the partition of the file decide what it can, and evaluate the metrics on the rest of the predicate.
            if not partition_evaluators[spec_id](data_file.partition):
                return False, False
            if _residual_metrics_evaluator(spec_id, data_file.partition)(data_file) == ROWS_MUST_MATCH:
                return True, False
            return False, True

        existing_manifests = []
        total_deleted_entries = []
        partial_rewrites_needed = False
        self._deleted_data_files = set()
        explicit_files = self._explicit_delete_files

        # Determine the snapshot to read manifests from for deletion
        # Should be the current tip of the _target_branch
        parent_snapshot_id_for_delete_source = self._parent_snapshot_id
        if parent_snapshot_id_for_delete_source is not None:
            snapshot = table_metadata.snapshot_by_id(parent_snapshot_id_for_delete_source)
            if snapshot:  # Ensure snapshot is found
                for manifest_file in snapshot.manifests(io=self._io):
                    if manifest_file.content == ManifestContent.DATA:
                        if explicit_files is None and not manifest_evaluators[manifest_file.partition_spec_id](manifest_file):
                            # If the manifest isn't relevant, we can just keep it in the manifest-list
                            existing_manifests.append(manifest_file)
                        else:
                            # It is relevant, let's check out the content
                            deleted_entries = []
                            existing_entries = []
                            for entry in manifest_file.fetch_manifest_entry(io=self._io, discard_deleted=True):
                                # An explicit delete drops exactly the requested files. A predicate
                                # delete uses the planned set on retries, so a file is dropped only
                                # if it was planned originally and concurrently added files survive.
                                if explicit_files is not None:
                                    should_delete = entry.data_file in explicit_files
                                    might_match = False
                                elif self._planned_delete_files is not None:
                                    should_delete = entry.data_file in self._planned_delete_files
                                    might_match = False
                                else:
                                    should_delete, might_match = _evaluate(manifest_file.partition_spec_id, entry.data_file)

                                if should_delete:
                                    # Based on the metadata, it can be dropped right away
                                    deleted_entries.append(_copy_with_new_status(entry, ManifestEntryStatus.DELETED))
                                    self._deleted_data_files.add(entry.data_file)
                                else:
                                    # Based on the metadata, we cannot determine if it can be deleted
                                    existing_entries.append(_copy_with_new_status(entry, ManifestEntryStatus.EXISTING))
                                    if might_match:
                                        partial_rewrites_needed = True

                            if len(deleted_entries) > 0:
                                total_deleted_entries += deleted_entries

                                # Rewrite the manifest
                                if len(existing_entries) > 0:
                                    with self.new_manifest_writer(spec=self.spec(manifest_file.partition_spec_id)) as writer:
                                        for existing_entry in existing_entries:
                                            writer.add_entry(existing_entry)
                                    existing_manifests.append(writer.to_manifest_file())
                            else:
                                existing_manifests.append(manifest_file)
                    else:
                        existing_manifests.append(manifest_file)

        if explicit_files is not None:
            found_paths = {data_file.file_path for data_file in self._deleted_data_files}
            if missing := {data_file.file_path for data_file in explicit_files} - found_paths:
                raise ValidationException(f"Missing required files to delete: {', '.join(sorted(missing))}")

        if self._planned_delete_files is None:
            # Freeze the set of files this delete operates on so retries reuse it instead of replanning.
            self._planned_delete_files = set(self._deleted_data_files)

        return existing_manifests, total_deleted_entries, partial_rewrites_needed

    def _existing_manifests(self) -> list[ManifestFile]:
        return self._compute_deletes[0]

    def _deleted_entries(self) -> list[ManifestEntry]:
        return self._compute_deletes[1]

    @property
    def rewrites_needed(self) -> bool:
        """Indicate if data files need to be rewritten."""
        return self._compute_deletes[2]

    @property
    def files_affected(self) -> bool:
        """Indicate if any manifest-entries can be dropped."""
        return len(self._deleted_entries()) > 0

    def _refresh_for_retry(self) -> None:
        """Reset state for a retry attempt, clearing the cached delete computation."""
        super()._refresh_for_retry()
        # Clear @cached_property by removing it from the instance __dict__.
        # _compute_deletes depends on _parent_snapshot_id which changes on retry.
        if "_compute_deletes" in self.__dict__:
            del self.__dict__["_compute_deletes"]


class _FastAppendFiles(_SnapshotProducer["_FastAppendFiles"]):
    def _validate_concurrent_changes(self) -> None:
        """Skip validation; appends do not conflict with other operations."""

    def _existing_manifests(self) -> list[ManifestFile]:
        """To determine if there are any existing manifest files.

        A fast append will add another ManifestFile to the ManifestList.
        All the existing manifest files are considered existing.
        """
        existing_manifests: list[ManifestFile] = []

        if self._parent_snapshot_id is not None:
            previous_snapshot = self._transaction.table_metadata.snapshot_by_id(self._parent_snapshot_id)

            if previous_snapshot is None:
                raise ValueError(f"Snapshot could not be found: {self._parent_snapshot_id}")

            existing_manifests.extend(
                manifest
                for manifest in previous_snapshot.manifests(io=self._io)
                if manifest.has_added_files() or manifest.has_existing_files() or manifest.added_snapshot_id == self._snapshot_id
            )

        return existing_manifests

    def _deleted_entries(self) -> list[ManifestEntry]:
        """To determine if we need to record any deleted manifest entries.

        In case of an append, nothing is deleted.
        """
        return []


class _MergeAppendFiles(_FastAppendFiles):
    _target_size_bytes: int
    _min_count_to_merge: int
    _merge_enabled: bool

    def __init__(
        self,
        operation: Operation,
        transaction: Transaction,
        io: FileIO,
        branch: str | None = MAIN_BRANCH,
        commit_uuid: uuid.UUID | None = None,
        snapshot_properties: dict[str, str] = EMPTY_DICT,
    ) -> None:
        from pyiceberg.table import TableProperties

        super().__init__(operation, transaction, io, commit_uuid, snapshot_properties, branch)
        table_properties = self._transaction.table_metadata.properties
        self._target_size_bytes = property_as_int(
            table_properties,
            TableProperties.MANIFEST_TARGET_SIZE_BYTES,
            TableProperties.MANIFEST_TARGET_SIZE_BYTES_DEFAULT,
        )
        self._min_count_to_merge = property_as_int(
            table_properties,
            TableProperties.MANIFEST_MIN_MERGE_COUNT,
            TableProperties.MANIFEST_MIN_MERGE_COUNT_DEFAULT,
        )
        self._merge_enabled = property_as_bool(
            table_properties,
            TableProperties.MANIFEST_MERGE_ENABLED,
            TableProperties.MANIFEST_MERGE_ENABLED_DEFAULT,
        )

    def _process_manifests(self, manifests: list[ManifestFile]) -> list[ManifestFile]:
        """To perform any post-processing on the manifests before writing them to the new snapshot.

        In _MergeAppendFiles, we merge manifests based on the target size and the minimum count to merge
        if automatic merge is enabled.
        """
        unmerged_data_manifests = [manifest for manifest in manifests if manifest.content == ManifestContent.DATA]
        unmerged_deletes_manifests = [manifest for manifest in manifests if manifest.content == ManifestContent.DELETES]

        data_manifest_merge_manager = _ManifestMergeManager(
            target_size_bytes=self._target_size_bytes,
            min_count_to_merge=self._min_count_to_merge,
            merge_enabled=self._merge_enabled,
            snapshot_producer=self,
        )

        return data_manifest_merge_manager.merge_manifests(unmerged_data_manifests) + unmerged_deletes_manifests


class _OverwriteFiles(_SnapshotProducer["_OverwriteFiles"]):
    """Overwrites data from the table.

    Data and delete files were added and removed in a logical overwrite operation. The snapshot operation
    follows the data files that were changed, see ``_snapshot_operation``.
    """

    def _snapshot_operation(self) -> Operation:
        """Return the operation that matches the data files added and removed, like Java's BaseOverwriteFiles.

        A commit that only removes data files is a DELETE, for example when a delete rewrites a file and no
        row is left. A commit that only adds data files is an APPEND. A row filter from ``delete_by_predicate``
        counts as removing data files. Delete files are not data files, so a commit that adds delete files
        stays an OVERWRITE. Everything else is an OVERWRITE, also on a branch without snapshots.
        """
        adds_data_files = any(data_file.content == DataFileContent.DATA for data_file in self._added_data_files)
        deletes_data_files = self._predicate != AlwaysFalse() or any(
            data_file.content == DataFileContent.DATA for data_file in self._deleted_data_files
        )
        if deletes_data_files and not adds_data_files:
            return Operation.DELETE
        if adds_data_files and not deletes_data_files:
            return Operation.APPEND
        return Operation.OVERWRITE

    def _existing_manifests(self) -> list[ManifestFile]:
        """Determine if there are any existing manifest files."""
        existing_files = []

        manifest_evaluators: dict[int, Callable[[ManifestFile], bool]] = KeyDefaultDict(self._build_manifest_evaluator)
        if snapshot := self._transaction.table_metadata.snapshot_by_name(name=self._target_branch):
            for manifest_file in snapshot.manifests(io=self._io):
                if not (
                    manifest_file.has_added_files()
                    or manifest_file.has_existing_files()
                    or manifest_file.added_snapshot_id == self._snapshot_id
                ):
                    continue

                # Manifest does not contain rows that match the files to delete partitions
                if not manifest_evaluators[manifest_file.partition_spec_id](manifest_file):
                    existing_files.append(manifest_file)
                    continue

                entries_to_write: set[ManifestEntry] = set()
                found_deleted_entries: set[ManifestEntry] = set()

                for entry in manifest_file.fetch_manifest_entry(io=self._io, discard_deleted=True):
                    if entry.data_file in self._deleted_data_files:
                        found_deleted_entries.add(entry)
                    else:
                        entries_to_write.add(entry)

                # Is the intercept the empty set?
                if len(found_deleted_entries) == 0:
                    existing_files.append(manifest_file)
                    continue

                # Delete all files from manifest
                if len(entries_to_write) == 0:
                    continue

                # We have to rewrite the manifest file without the deleted data files
                with self.new_manifest_writer(self.spec(manifest_file.partition_spec_id)) as writer:
                    for entry in entries_to_write:
                        writer.add_entry(
                            ManifestEntry.from_args(
                                status=ManifestEntryStatus.EXISTING,
                                snapshot_id=entry.snapshot_id,
                                sequence_number=entry.sequence_number,
                                file_sequence_number=entry.file_sequence_number,
                                data_file=entry.data_file,
                            )
                        )
                existing_files.append(writer.to_manifest_file())

        return existing_files

    def _deleted_entries(self) -> list[ManifestEntry]:
        """To determine if we need to record any deleted entries.

        With a full overwrite all the entries are considered deleted.
        With partial overwrites we have to use the predicate to evaluate
        which entries are affected.
        """
        if self._parent_snapshot_id is not None:
            previous_snapshot = self._transaction.table_metadata.snapshot_by_id(self._parent_snapshot_id)
            if previous_snapshot is None:
                # This should never happen since you cannot overwrite an empty table
                raise ValueError(f"Could not find the previous snapshot: {self._parent_snapshot_id}")

            executor = ExecutorFactory.get_or_create()
            manifest_evaluators: dict[int, Callable[[ManifestFile], bool]] = KeyDefaultDict(self._build_manifest_evaluator)

            def _get_entries(manifest: ManifestFile) -> list[ManifestEntry]:
                if not (manifest.has_added_files() or manifest.has_existing_files()):
                    return []
                if not manifest_evaluators[manifest.partition_spec_id](manifest):
                    return []

                return [
                    ManifestEntry.from_args(
                        status=ManifestEntryStatus.DELETED,
                        snapshot_id=self._snapshot_id,
                        sequence_number=entry.sequence_number,
                        file_sequence_number=entry.file_sequence_number,
                        data_file=entry.data_file,
                    )
                    for entry in manifest.fetch_manifest_entry(self._io, discard_deleted=True)
                    if entry.data_file.content == DataFileContent.DATA and entry.data_file in self._deleted_data_files
                ]

            list_of_entries = executor.map(_get_entries, previous_snapshot.manifests(self._io))
            deleted_entries = list(itertools.chain(*list_of_entries))
        else:
            deleted_entries = []

        self._validate_required_deletes(deleted_entries)

        return deleted_entries

    def _validate_required_deletes(self, deleted_entries: list[ManifestEntry]) -> None:
        """Validate that explicitly deleted data files exist in the parent snapshot.

        Files passed to `delete_data_file` are required deletes. If one is absent, an overwrite
        could commit replacement files without the corresponding deletion and produce incorrect
        snapshot summary totals.

        Args:
            deleted_entries: Live parent-snapshot entries selected for deletion.

        Raises:
            ValidationException: If a required data file is missing.
        """
        found_data_files = {entry.data_file for entry in deleted_entries}
        if missing := [data_file.file_path for data_file in self._deleted_data_files if data_file not in found_data_files]:
            raise ValidationException(f"Missing required files to delete: {', '.join(sorted(missing))}")


def _delete_file_key(delete_file: DataFile) -> tuple[str, int | None]:
    # DVs of different data files can share a Puffin file
    return delete_file.file_path, delete_file.content_offset


class _RowDelta(_SnapshotProducer["_RowDelta"]):
    """Adds and removes data files and deletion vectors in a single snapshot.

    The operation is APPEND, DELETE, or OVERWRITE depending on the changes, following Java's BaseRowDelta.
    """

    _added_delete_files: list[DataFile]
    _dvs_by_referenced_file: dict[str, DataFile]
    _removed_delete_files: dict[tuple[str, int | None], DataFile]
    _referenced_data_files: set[str]
    _conflict_detection_filter: BooleanExpression | None
    _validate_deletes: bool
    _validate_new_data_files: bool
    _validate_new_delete_files: bool

    def __init__(
        self,
        transaction: Transaction,
        io: FileIO,
        commit_uuid: uuid.UUID | None = None,
        snapshot_properties: dict[str, str] = EMPTY_DICT,
        branch: str | None = MAIN_BRANCH,
    ) -> None:
        super().__init__(Operation.OVERWRITE, transaction, io, commit_uuid, snapshot_properties, branch)
        self._added_delete_files = []
        self._dvs_by_referenced_file = {}
        self._removed_delete_files = {}
        self._referenced_data_files = set()
        self._conflict_detection_filter = None
        self._validate_deletes = False
        self._validate_new_data_files = False
        self._validate_new_delete_files = False

    def add_rows(self, data_file: DataFile) -> _RowDelta:
        self.append_data_file(data_file)
        return self

    def add_deletes(self, delete_file: DataFile) -> _RowDelta:
        self._check_delete_file(delete_file)
        referenced_data_file = delete_file.referenced_data_file
        if referenced_data_file is None:
            raise ValueError(f"Invalid deletion vector, referenced data file is missing: {delete_file.file_path}")
        if referenced_data_file in self._dvs_by_referenced_file:
            raise ValueError(f"Cannot add multiple deletion vectors for data file: {referenced_data_file}")
        self._dvs_by_referenced_file[referenced_data_file] = delete_file
        self._added_delete_files.append(delete_file)
        return self

    def remove_rows(self, data_file: DataFile) -> _RowDelta:
        self.delete_data_file(data_file)
        return self

    def remove_deletes(self, delete_file: DataFile) -> _RowDelta:
        self._removed_delete_files[_delete_file_key(delete_file)] = delete_file
        return self

    def validate_data_files_exist(self, data_file_paths: Iterable[str]) -> _RowDelta:
        """Fail the commit if a concurrent operation removed one of the referenced data files."""
        self._referenced_data_files.update(data_file_paths)
        return self

    def validate_deleted_files(self) -> _RowDelta:
        """Fail the commit if a removed file is missing or a concurrent delete removed a referenced data file."""
        self._validate_deletes = True
        return self

    def conflict_detection_filter(self, conflict_detection_filter: BooleanExpression, case_sensitive: bool = True) -> _RowDelta:
        self._conflict_detection_filter = conflict_detection_filter
        self._case_sensitive = case_sensitive
        return self

    def validate_no_conflicting_data_files(self) -> _RowDelta:
        """Fail the commit if a concurrent operation added data files matching the conflict detection filter."""
        self._validate_new_data_files = True
        return self

    def validate_no_conflicting_delete_files(self) -> _RowDelta:
        """Fail the commit if a concurrent operation added delete files matching the conflict detection filter."""
        self._validate_new_delete_files = True
        return self

    def _check_delete_file(self, delete_file: DataFile) -> None:
        format_version = self._transaction.table_metadata.format_version
        if format_version < 3:
            raise ValueError(f"Writing delete files is only supported for v3 tables, got v{format_version}")
        if delete_file.content == DataFileContent.EQUALITY_DELETES:
            raise ValueError(f"Writing equality deletes is not supported: {delete_file.file_path}")
        if not _is_deletion_vector(delete_file):
            raise ValueError(f"Must use deletion vectors for position deletes in v{format_version}: {delete_file.file_path}")
        _validate_deletion_vector_content(delete_file)
        if delete_file.spec_id not in self._transaction.table_metadata.specs():
            raise ValueError(f"Cannot find partition spec {delete_file.spec_id} for delete file: {delete_file.file_path}")

    def _row_delta_operation(self) -> Operation:
        adds_data_files = len(self._added_data_files) > 0
        adds_delete_files = len(self._added_delete_files) > 0
        if adds_data_files and not adds_delete_files and not self._deleted_data_files:
            return Operation.APPEND
        if adds_delete_files and not adds_data_files:
            return Operation.DELETE
        return Operation.OVERWRITE

    def _commit(self) -> UpdatesAndRequirements:
        if deleted_with_new_deletes := sorted(
            data_file.file_path for data_file in self._deleted_data_files if data_file.file_path in self._referenced_data_files
        ):
            raise ValidationException(
                f"Cannot delete data files {deleted_with_new_deletes} that are referenced by new delete files"
            )
        self._operation = self._row_delta_operation()
        return super()._commit()

    def _added_files(self) -> list[DataFile]:
        return self._added_data_files + self._added_delete_files

    def _removed_files(self) -> Iterable[DataFile]:
        return [entry.data_file for entry in self._deleted_entries()]

    def _build_delete_files_partition_predicate(self) -> None:
        """Prune manifests by the partitions of the removed data files and DVs."""
        partitions: dict[int, set[Record]] = defaultdict(set)
        for content_file in itertools.chain(self._deleted_data_files, self._removed_delete_files.values()):
            partitions[content_file.spec_id].add(content_file.partition)

        for spec_id, partition_records in partitions.items():
            self.partition_filters[spec_id] = Or(
                self.partition_filters[spec_id],
                self._transaction._build_partition_predicate(
                    partition_records=partition_records,
                    partition_fields=[field.name for field in self.spec(spec_id).fields],
                ),
            )

    @cached_property
    def _compute_changes(self) -> tuple[list[ManifestFile], list[ManifestEntry]]:
        """Return the parent manifests to keep and the entries this snapshot removes.

        Removes the requested data files and DVs, and the DVs of removed data files.
        """
        removed_data_paths = {data_file.file_path for data_file in self._deleted_data_files}
        existing_manifests: list[ManifestFile] = []
        deleted_entries: list[ManifestEntry] = []

        def is_removed(entry: ManifestEntry) -> bool:
            content_file = entry.data_file
            if content_file.content == DataFileContent.DATA:
                return content_file.file_path in removed_data_paths
            return _delete_file_key(content_file) in self._removed_delete_files or (
                _is_deletion_vector(content_file) and content_file.referenced_data_file in removed_data_paths
            )

        parent = (
            self._transaction.table_metadata.snapshot_by_id(self._parent_snapshot_id)
            if self._parent_snapshot_id is not None
            else None
        )
        if parent is not None:
            manifest_evaluators: dict[int, Callable[[ManifestFile], bool]] = KeyDefaultDict(self._build_manifest_evaluator)
            for manifest in parent.manifests(io=self._io):
                # deleted-only manifests are only kept by the snapshot that wrote them
                if not (manifest.has_added_files() or manifest.has_existing_files()):
                    continue
                if manifest.content == ManifestContent.DATA:
                    may_remove = bool(removed_data_paths)
                else:
                    # removed data files also remove their DVs
                    may_remove = bool(self._removed_delete_files or removed_data_paths)
                if not may_remove or not manifest_evaluators[manifest.partition_spec_id](manifest):
                    existing_manifests.append(manifest)
                    continue

                kept_entries: list[ManifestEntry] = []
                removed_entries: list[ManifestEntry] = []
                for entry in manifest.fetch_manifest_entry(io=self._io, discard_deleted=True):
                    (removed_entries if is_removed(entry) else kept_entries).append(entry)

                if not removed_entries:
                    existing_manifests.append(manifest)
                    continue

                deleted_entries.extend(
                    ManifestEntry.from_args(
                        status=ManifestEntryStatus.DELETED,
                        snapshot_id=self._snapshot_id,
                        sequence_number=entry.sequence_number,
                        file_sequence_number=entry.file_sequence_number,
                        data_file=entry.data_file,
                    )
                    for entry in removed_entries
                )
                if kept_entries:
                    with self.new_manifest_writer(self.spec(manifest.partition_spec_id), manifest.content) as writer:
                        for entry in kept_entries:
                            writer.existing(entry)
                    existing_manifests.append(writer.to_manifest_file())

        if self._validate_deletes:
            found_data_paths = set()
            found_delete_keys = set()
            for entry in deleted_entries:
                if entry.data_file.content == DataFileContent.DATA:
                    found_data_paths.add(entry.data_file.file_path)
                else:
                    found_delete_keys.add(_delete_file_key(entry.data_file))
            missing = (removed_data_paths - found_data_paths) | {
                file_path for file_path, _ in self._removed_delete_files.keys() - found_delete_keys
            }
            if missing:
                raise ValidationException(f"Missing required files to delete: {', '.join(sorted(missing))}")

        return existing_manifests, deleted_entries

    def _existing_manifests(self) -> list[ManifestFile]:
        return self._compute_changes[0]

    def _deleted_entries(self) -> list[ManifestEntry]:
        return self._compute_changes[1]

    def _refresh_for_retry(self) -> None:
        super()._refresh_for_retry()
        # depends on _parent_snapshot_id, which changes on retry
        self.__dict__.pop("_compute_changes", None)

    def _validate_concurrent_changes(self) -> None:
        """Validate concurrent changes like Java's BaseRowDelta.validate."""
        from pyiceberg.table.update.validate import (
            _validate_added_data_files,
            _validate_added_dvs,
            _validate_data_files_exist,
            _validate_no_new_delete_files,
            _validate_no_new_deletes_for_data_files,
        )

        if self._commit_window is None or self._commit_window.is_empty():
            return

        catalog_head = self._commit_window.head
        if catalog_head is None:
            return

        table = self._transaction._table
        starting_snapshot_id = self._commit_window.base_id
        conflict_detection_filter = self._conflict_detection_filter

        if self._referenced_data_files:
            _validate_data_files_exist(
                table,
                catalog_head,
                self._referenced_data_files,
                starting_snapshot_id,
                data_filter=conflict_detection_filter,
                skip_deletes=not self._validate_deletes,
                case_sensitive=self._case_sensitive,
            )

        if self._validate_new_data_files:
            _validate_added_data_files(table, catalog_head, conflict_detection_filter, starting_snapshot_id, self._case_sensitive)

        if self._validate_new_delete_files:
            if self._deleted_data_files:
                # ignores the conflict detection filter, which can only add conflicts
                _validate_no_new_deletes_for_data_files(table, catalog_head, self._deleted_data_files, starting_snapshot_id)
            _validate_no_new_delete_files(
                table, catalog_head, conflict_detection_filter, None, starting_snapshot_id, self._case_sensitive
            )

        # DVs for data files added in this snapshot cannot conflict; ignores the conflict detection filter
        added_data_paths = {data_file.file_path for data_file in self._added_data_files}
        _validate_added_dvs(table, catalog_head, self._dvs_by_referenced_file.keys() - added_data_paths, starting_snapshot_id)


class UpdateSnapshot:
    _transaction: Transaction
    _io: FileIO
    _branch: str | None
    _snapshot_properties: dict[str, str]

    def __init__(
        self,
        transaction: Transaction,
        io: FileIO,
        branch: str | None = MAIN_BRANCH,
        snapshot_properties: dict[str, str] = EMPTY_DICT,
    ) -> None:
        self._transaction = transaction
        self._io = io
        self._snapshot_properties = snapshot_properties
        self._branch = branch

    def fast_append(self) -> _FastAppendFiles:
        return _FastAppendFiles(
            operation=Operation.APPEND,
            transaction=self._transaction,
            io=self._io,
            branch=self._branch,
            snapshot_properties=self._snapshot_properties,
        )

    def merge_append(self) -> _MergeAppendFiles:
        return _MergeAppendFiles(
            operation=Operation.APPEND,
            transaction=self._transaction,
            io=self._io,
            branch=self._branch,
            snapshot_properties=self._snapshot_properties,
        )

    def overwrite(self, commit_uuid: uuid.UUID | None = None) -> _OverwriteFiles:
        return _OverwriteFiles(
            commit_uuid=commit_uuid,
            operation=Operation.OVERWRITE,
            transaction=self._transaction,
            io=self._io,
            branch=self._branch,
            snapshot_properties=self._snapshot_properties,
        )

    def delete(self) -> _DeleteFiles:
        return _DeleteFiles(
            operation=Operation.DELETE,
            transaction=self._transaction,
            io=self._io,
            branch=self._branch,
            snapshot_properties=self._snapshot_properties,
        )

    def row_delta(self) -> _RowDelta:
        return _RowDelta(
            transaction=self._transaction,
            io=self._io,
            branch=self._branch,
            snapshot_properties=self._snapshot_properties,
        )

    def delete_files(self, data_files: set[DataFile]) -> _DeleteFiles:
        return _DeleteFiles(
            operation=Operation.DELETE,
            transaction=self._transaction,
            io=self._io,
            branch=self._branch,
            snapshot_properties=self._snapshot_properties,
            explicit_delete_files=data_files,
        )


class _ManifestMergeManager(Generic[U]):
    _target_size_bytes: int
    _min_count_to_merge: int
    _merge_enabled: bool
    _snapshot_producer: _SnapshotProducer[U]

    def __init__(
        self, target_size_bytes: int, min_count_to_merge: int, merge_enabled: bool, snapshot_producer: _SnapshotProducer[U]
    ) -> None:
        self._target_size_bytes = target_size_bytes
        self._min_count_to_merge = min_count_to_merge
        self._merge_enabled = merge_enabled
        self._snapshot_producer = snapshot_producer

    def _group_by_spec(self, manifests: list[ManifestFile]) -> dict[int, list[ManifestFile]]:
        groups = defaultdict(list)
        for manifest in manifests:
            groups[manifest.partition_spec_id].append(manifest)
        return groups

    def _create_manifest(self, spec_id: int, manifest_bin: list[ManifestFile]) -> ManifestFile:
        with self._snapshot_producer.new_manifest_writer(spec=self._snapshot_producer.spec(spec_id)) as writer:
            for manifest in manifest_bin:
                for entry in self._snapshot_producer.fetch_manifest_entry(manifest=manifest, discard_deleted=False):
                    if entry.status == ManifestEntryStatus.DELETED and entry.snapshot_id == self._snapshot_producer.snapshot_id:
                        #  only files deleted by this snapshot should be added to the new manifest
                        writer.delete(entry)
                    elif entry.status == ManifestEntryStatus.ADDED and entry.snapshot_id == self._snapshot_producer.snapshot_id:
                        # added entries from this snapshot are still added, otherwise they should be existing
                        writer.add(entry)
                    elif entry.is_live():
                        # add all non-deleted files from the old manifest as existing files
                        writer.existing(entry)

        return writer.to_manifest_file()

    def _merge_group(self, first_manifest: ManifestFile, spec_id: int, manifests: list[ManifestFile]) -> list[ManifestFile]:
        packer: ListPacker[ManifestFile] = ListPacker(target_weight=self._target_size_bytes, lookback=1, largest_bin_first=False)
        bins: list[list[ManifestFile]] = packer.pack_end(manifests, lambda m: m.manifest_length)

        def merge_bin(manifest_bin: list[ManifestFile]) -> list[ManifestFile]:
            output_manifests = []
            if len(manifest_bin) == 1:
                output_manifests.append(manifest_bin[0])
            elif first_manifest in manifest_bin and len(manifest_bin) < self._min_count_to_merge:
                #  if the bin has the first manifest (the new data files or an appended manifest file) then only
                #  merge it if the number of manifests is above the minimum count. this is applied only to bins
                #  with an in-memory manifest so that large manifests don't prevent merging older groups.
                output_manifests.extend(manifest_bin)
            else:
                output_manifests.append(self._create_manifest(spec_id, manifest_bin))

            return output_manifests

        executor = ExecutorFactory.get_or_create()
        futures = [executor.submit(merge_bin, b) for b in bins]
        bin_results: list[list[ManifestFile]] = [r for f in futures if (r := f.result())]

        return [manifest for bin_result in bin_results for manifest in bin_result]

    def merge_manifests(self, manifests: list[ManifestFile]) -> list[ManifestFile]:
        if not self._merge_enabled or len(manifests) == 0:
            return manifests

        first_manifest = manifests[0]
        groups = self._group_by_spec(manifests)

        merged_manifests = []
        for spec_id in reversed(groups):
            merged_manifests.extend(self._merge_group(first_manifest, spec_id, groups[spec_id]))

        return merged_manifests


class ManageSnapshots(UpdateTableMetadata["ManageSnapshots"]):
    """
    Run snapshot management operations using APIs.

    APIs include create branch, create tag, etc.

    Use table.manage_snapshots().<operation>().commit() to run a specific operation.
    Use table.manage_snapshots().<operation-one>().<operation-two>().commit() to run multiple operations.
    Pending changes are applied on commit.

    We can also use context managers to make more changes. For example,

    with table.manage_snapshots() as ms:
       ms.create_tag(snapshot_id1, "Tag_A").create_tag(snapshot_id2, "Tag_B")
    """

    _updates: tuple[TableUpdate, ...]
    _requirements: tuple[TableRequirement, ...]

    def __init__(self, transaction: Transaction) -> None:
        super().__init__(transaction)
        self._updates = ()
        self._requirements = ()

    def _commit(self) -> UpdatesAndRequirements:
        """Apply the pending changes and commit."""
        return self._updates, self._requirements

    def _commit_if_ref_updates_exist(self) -> None:
        """Stage any pending ref updates to the transaction state."""
        if self._updates:
            self._transaction._stage(*self._commit())
            self._updates = ()
            self._requirements = ()

    def _effective_refs(self) -> dict[str, SnapshotRef]:
        """Return refs as they would appear after all currently-staged updates.

        Committed refs from ``table_metadata.refs`` overlaid with the effects
        of every ``SetSnapshotRefUpdate`` / ``RemoveSnapshotRefUpdate`` that has
        been accumulated onto ``self._updates`` in this chain, in order. Later
        stages win. Callers use this instead of ``table_metadata.refs`` when a
        decision needs to observe the results of earlier operations in the
        same ``manage_snapshots()`` chain.

        Note that this projection is for *decision-making* only. Requirements
        emitted via ``_set_ref_snapshot`` continue to reference committed
        state, which is what the catalog checks at commit time and what makes
        concurrent-write detection correct.
        """
        refs: dict[str, SnapshotRef] = dict(self._transaction.table_metadata.refs)
        for update in self._updates:
            if isinstance(update, SetSnapshotRefUpdate):
                refs[update.ref_name] = SnapshotRef(
                    snapshot_id=update.snapshot_id,
                    snapshot_ref_type=update.type,
                    max_ref_age_ms=update.max_ref_age_ms,
                    max_snapshot_age_ms=update.max_snapshot_age_ms,
                    min_snapshots_to_keep=update.min_snapshots_to_keep,
                )
            elif isinstance(update, RemoveSnapshotRefUpdate):
                refs.pop(update.ref_name, None)
        return refs

    def _remove_ref_snapshot(self, ref_name: str) -> ManageSnapshots:
        """Remove a snapshot ref.

        Args:
            ref_name: branch / tag name to remove
        Stages the updates and requirements for the remove-snapshot-ref.

        Returns:
            This method for chaining
        """
        updates = (RemoveSnapshotRefUpdate(ref_name=ref_name),)
        requirements = (
            AssertRefSnapshotId(
                snapshot_id=self._transaction.table_metadata.refs[ref_name].snapshot_id
                if ref_name in self._transaction.table_metadata.refs
                else None,
                ref=ref_name,
            ),
        )
        self._updates += updates
        self._requirements += requirements
        return self

    def create_tag(self, snapshot_id: int, tag_name: str, max_ref_age_ms: int | None = None) -> ManageSnapshots:
        """
        Create a new tag pointing to the given snapshot id.

        Args:
            snapshot_id (int): snapshot id of the existing snapshot to tag
            tag_name (str): name of the tag
            max_ref_age_ms (Optional[int]): max ref age in milliseconds

        Returns:
            This for method chaining

        Raises:
            ValueError: If a branch or tag with this name already exists.
        """
        if tag_name in self._effective_refs():
            raise ValueError(f"Ref {tag_name} already exists")
        update, requirement = self._transaction._set_ref_snapshot(
            snapshot_id=snapshot_id,
            ref_name=tag_name,
            type=SnapshotRefType.TAG,
            max_ref_age_ms=max_ref_age_ms,
        )
        self._updates += update
        self._requirements += requirement
        return self

    def remove_tag(self, tag_name: str) -> ManageSnapshots:
        """
        Remove a tag.

        Args:
            tag_name (str): name of tag to remove
        Returns:
            This for method chaining

        Raises:
            NoSuchSnapshotRefError: If the tag does not exist.
            SnapshotRefTypeError: If the name belongs to a branch.
        """
        ref = self._effective_refs().get(tag_name)
        if ref is None:
            raise NoSuchSnapshotRefError(f"Tag does not exist: {tag_name}")
        if ref.snapshot_ref_type != SnapshotRefType.TAG:
            raise SnapshotRefTypeError(f"Ref {tag_name} is a branch, not a tag")
        return self._remove_ref_snapshot(ref_name=tag_name)

    def replace_tag(self, tag_name: str, snapshot_id: int) -> ManageSnapshots:
        """
        Replace the tag with the given name to point to the specified snapshot.

        The tag max ref age is preserved.

        Args:
            tag_name (str): Tag to replace
            snapshot_id (int): new snapshot id for the given tag

        Returns:
            This for method chaining

        Raises:
            NoSuchSnapshotRefError: If the tag does not exist.
            SnapshotRefTypeError: If the name belongs to a branch.
        """
        # Stage pending updates so that the transaction metadata reflects earlier operations in the chain
        self._commit_if_ref_updates_exist()

        ref = self._transaction.table_metadata.refs.get(tag_name)
        if ref is None:
            raise NoSuchSnapshotRefError(f"Tag does not exist: {tag_name}")
        if ref.snapshot_ref_type != SnapshotRefType.TAG:
            raise SnapshotRefTypeError(f"Ref {tag_name} is a branch, not a tag")

        update, requirement = self._transaction._set_ref_snapshot(
            snapshot_id=snapshot_id,
            ref_name=tag_name,
            type=SnapshotRefType.TAG,
            max_ref_age_ms=ref.max_ref_age_ms,
        )
        self._updates += update
        self._requirements += requirement
        return self

    def replace_branch(self, branch_name: str, snapshot_id: int) -> ManageSnapshots:
        """
        Replace the branch with the given name to point to the specified snapshot.

        The branch retention settings are preserved.

        Args:
            branch_name (str): Branch to replace
            snapshot_id (int): new snapshot id for the given branch

        Returns:
            This for method chaining

        Raises:
            NoSuchSnapshotRefError: If the branch does not exist.
            SnapshotRefTypeError: If the name belongs to a tag.
        """
        if (ref := self._effective_refs().get(branch_name)) is None:
            raise NoSuchSnapshotRefError(f"Branch does not exist: {branch_name}")
        if ref.snapshot_ref_type != SnapshotRefType.BRANCH:
            raise SnapshotRefTypeError(f"Ref {branch_name} is a tag, not a branch")

        update, requirement = self._transaction._set_ref_snapshot(
            snapshot_id=snapshot_id,
            ref_name=branch_name,
            type=SnapshotRefType.BRANCH,
            max_ref_age_ms=ref.max_ref_age_ms,
            max_snapshot_age_ms=ref.max_snapshot_age_ms,
            min_snapshots_to_keep=ref.min_snapshots_to_keep,
        )
        self._updates += update
        self._requirements += requirement
        return self

    def create_branch(
        self,
        snapshot_id: int,
        branch_name: str,
        max_ref_age_ms: int | None = None,
        max_snapshot_age_ms: int | None = None,
        min_snapshots_to_keep: int | None = None,
    ) -> ManageSnapshots:
        """
        Create a new branch pointing to the given snapshot id.

        Args:
            snapshot_id (int): snapshot id of existing snapshot at which the branch is created.
            branch_name (str): name of the new branch
            max_ref_age_ms (Optional[int]): max ref age in milliseconds
            max_snapshot_age_ms (Optional[int]): max age of snapshots to keep in milliseconds
            min_snapshots_to_keep (Optional[int]): min number of snapshots to keep for the branch
        Returns:
            This for method chaining

        Raises:
            ValueError: If a branch or tag with this name already exists.
        """
        if branch_name in self._effective_refs():
            raise ValueError(f"Ref {branch_name} already exists")
        update, requirement = self._transaction._set_ref_snapshot(
            snapshot_id=snapshot_id,
            ref_name=branch_name,
            type=SnapshotRefType.BRANCH,
            max_ref_age_ms=max_ref_age_ms,
            max_snapshot_age_ms=max_snapshot_age_ms,
            min_snapshots_to_keep=min_snapshots_to_keep,
        )
        self._updates += update
        self._requirements += requirement
        return self

    def remove_branch(self, branch_name: str) -> ManageSnapshots:
        """
        Remove a branch.

        Args:
            branch_name (str): name of branch to remove
        Returns:
            This for method chaining

        Raises:
            ValueError: If the branch is main.
            NoSuchSnapshotRefError: If the branch does not exist.
            SnapshotRefTypeError: If the name belongs to a tag.
        """
        if branch_name == MAIN_BRANCH:
            raise ValueError("Cannot remove main branch")
        ref = self._effective_refs().get(branch_name)
        if ref is None:
            raise NoSuchSnapshotRefError(f"Branch does not exist: {branch_name}")
        if ref.snapshot_ref_type != SnapshotRefType.BRANCH:
            raise SnapshotRefTypeError(f"Ref {branch_name} is a tag, not a branch")
        return self._remove_ref_snapshot(ref_name=branch_name)

    def rename_branch(self, name: str, new_name: str) -> ManageSnapshots:
        """
        Rename a branch.

        Args:
            name (str): name of branch to rename
            new_name (str): the desired new name of the branch
        Returns:
            This for method chaining

        Raises:
            ValueError: If the branch is main, or a ref with the new name already exists.
            NoSuchSnapshotRefError: If the branch does not exist.
            SnapshotRefTypeError: If the name belongs to a tag.
        """
        if name == MAIN_BRANCH:
            raise ValueError("Cannot rename main branch")

        refs = self._effective_refs()
        if (ref := refs.get(name)) is None:
            raise NoSuchSnapshotRefError(f"Branch does not exist: {name}")
        if ref.snapshot_ref_type != SnapshotRefType.BRANCH:
            raise SnapshotRefTypeError(f"Ref {name} is a tag, not a branch")
        if new_name in refs:
            raise ValueError(f"Ref {new_name} already exists")

        return self.create_branch(
            snapshot_id=ref.snapshot_id,
            branch_name=new_name,
            max_ref_age_ms=ref.max_ref_age_ms,
            max_snapshot_age_ms=ref.max_snapshot_age_ms,
            min_snapshots_to_keep=ref.min_snapshots_to_keep,
        ).remove_branch(name)

    def set_max_snapshot_age_ms(self, branch_name: str, max_snapshot_age_ms: int) -> ManageSnapshots:
        """Set the maximum age of snapshots to keep for a branch.

        Other branch settings are preserved.

        Args:
            branch_name: Branch to update.
            max_snapshot_age_ms: Maximum snapshot age in milliseconds, must be greater than 0.

        Returns:
            This for method chaining.

        Raises:
            ValueError: If max_snapshot_age_ms is not greater than 0.
            NoSuchSnapshotRefError: If the branch does not exist.
            SnapshotRefTypeError: If the name belongs to a tag.
        """
        if max_snapshot_age_ms <= 0:
            raise ValueError(f"Max snapshot age must be greater than 0 ms: {max_snapshot_age_ms}")
        if (ref := self._effective_refs().get(branch_name)) is None:
            raise NoSuchSnapshotRefError(f"Branch does not exist: {branch_name}")
        if ref.snapshot_ref_type != SnapshotRefType.BRANCH:
            raise SnapshotRefTypeError(f"Ref {branch_name} is a tag, not a branch")

        update, requirement = self._transaction._set_ref_snapshot(
            snapshot_id=ref.snapshot_id,
            ref_name=branch_name,
            type=SnapshotRefType.BRANCH,
            max_ref_age_ms=ref.max_ref_age_ms,
            max_snapshot_age_ms=max_snapshot_age_ms,
            min_snapshots_to_keep=ref.min_snapshots_to_keep,
        )
        self._updates += update
        self._requirements += requirement
        return self

    def set_min_snapshots_to_keep(self, branch_name: str, min_snapshots_to_keep: int) -> ManageSnapshots:
        """Set the minimum number of snapshots to keep for a branch.

        Other branch settings are preserved.

        Args:
            branch_name: Branch to update.
            min_snapshots_to_keep: Minimum number of snapshots to keep, must be greater than 0.

        Returns:
            This for method chaining.

        Raises:
            ValueError: If min_snapshots_to_keep is not greater than 0.
            NoSuchSnapshotRefError: If the branch does not exist.
            SnapshotRefTypeError: If the name belongs to a tag.
        """
        if min_snapshots_to_keep <= 0:
            raise ValueError(f"Min snapshots to keep must be greater than 0: {min_snapshots_to_keep}")
        if (ref := self._effective_refs().get(branch_name)) is None:
            raise NoSuchSnapshotRefError(f"Branch does not exist: {branch_name}")
        if ref.snapshot_ref_type != SnapshotRefType.BRANCH:
            raise SnapshotRefTypeError(f"Ref {branch_name} is a tag, not a branch")

        update, requirement = self._transaction._set_ref_snapshot(
            snapshot_id=ref.snapshot_id,
            ref_name=branch_name,
            type=SnapshotRefType.BRANCH,
            max_ref_age_ms=ref.max_ref_age_ms,
            max_snapshot_age_ms=ref.max_snapshot_age_ms,
            min_snapshots_to_keep=min_snapshots_to_keep,
        )
        self._updates += update
        self._requirements += requirement
        return self

    def set_max_ref_age_ms(self, name: str, max_ref_age_ms: int) -> ManageSnapshots:
        """Set the maximum age of a branch or tag before it is expired.

        Other ref settings are preserved.

        Args:
            name: Branch or tag to update.
            max_ref_age_ms: Maximum ref age in milliseconds, must be greater than 0.

        Returns:
            This for method chaining.

        Raises:
            ValueError: If max_ref_age_ms is not greater than 0.
            NoSuchSnapshotRefError: If the ref does not exist.
        """
        if max_ref_age_ms <= 0:
            raise ValueError(f"Max reference age must be greater than 0 ms: {max_ref_age_ms}")
        if (ref := self._effective_refs().get(name)) is None:
            raise NoSuchSnapshotRefError(f"Ref does not exist: {name}")

        update, requirement = self._transaction._set_ref_snapshot(
            snapshot_id=ref.snapshot_id,
            ref_name=name,
            type=ref.snapshot_ref_type,
            max_ref_age_ms=max_ref_age_ms,
            max_snapshot_age_ms=ref.max_snapshot_age_ms,
            min_snapshots_to_keep=ref.min_snapshots_to_keep,
        )
        self._updates += update
        self._requirements += requirement
        return self

    def set_current_snapshot(self, snapshot_id: int | None = None, ref_name: str | None = None) -> ManageSnapshots:
        """Set the current snapshot to a specific snapshot ID or ref.

        Args:
            snapshot_id: The ID of the snapshot to set as current.
            ref_name: The snapshot reference (branch or tag) to set as current.

        Returns:
            This for method chaining.

        Raises:
            ValueError: If neither or both arguments are provided, or if the snapshot/ref does not exist.
        """
        self._commit_if_ref_updates_exist()

        if (snapshot_id is None) == (ref_name is None):
            raise ValueError("Either snapshot_id or ref_name must be provided, not both")

        target_snapshot_id: int
        if snapshot_id is not None:
            target_snapshot_id = snapshot_id
        else:
            if ref_name not in self._transaction.table_metadata.refs:
                raise ValueError(f"Cannot find matching snapshot ID for ref: {ref_name}")
            target_snapshot_id = self._transaction.table_metadata.refs[ref_name].snapshot_id

        if self._transaction.table_metadata.snapshot_by_id(target_snapshot_id) is None:
            raise ValueError(f"Cannot set current snapshot to unknown snapshot id: {target_snapshot_id}")

        existing_ref = self._transaction.table_metadata.refs.get(MAIN_BRANCH)
        update, requirement = self._transaction._set_ref_snapshot(
            snapshot_id=target_snapshot_id,
            ref_name=MAIN_BRANCH,
            type=SnapshotRefType.BRANCH,
            max_ref_age_ms=existing_ref.max_ref_age_ms if existing_ref else None,
            max_snapshot_age_ms=existing_ref.max_snapshot_age_ms if existing_ref else None,
            min_snapshots_to_keep=existing_ref.min_snapshots_to_keep if existing_ref else None,
        )
        self._transaction._stage(update, requirement)
        return self

    def rollback_to_snapshot(self, snapshot_id: int) -> ManageSnapshots:
        """Rollback the table to the given snapshot id.

        The snapshot needs to be an ancestor of the current table state.

        Args:
            snapshot_id (int): rollback to this snapshot_id that used to be current.

        Returns:
            This for method chaining

        Raises:
            ValueError: If the snapshot does not exist or is not an ancestor of the current table state.
        """
        if not self._transaction.table_metadata.snapshot_by_id(snapshot_id):
            raise ValueError(f"Cannot roll back to unknown snapshot id: {snapshot_id}")

        if not self._is_current_ancestor(snapshot_id):
            raise ValueError(f"Cannot roll back to snapshot, not an ancestor of the current state: {snapshot_id}")

        return self.set_current_snapshot(snapshot_id=snapshot_id)

    def rollback_to_timestamp(self, timestamp_ms: int) -> ManageSnapshots:
        """Rollback the table to the latest snapshot before the given timestamp.

        Finds the latest ancestor snapshot whose timestamp is before the given timestamp and rolls back to it.

        Args:
            timestamp_ms: Rollback to the latest snapshot before this timestamp in milliseconds.

        Returns:
            This for method chaining

        Raises:
            ValueError: If no valid snapshot exists older than the given timestamp.
        """
        snapshot = latest_ancestor_before_timestamp(self._transaction.table_metadata, timestamp_ms)
        if snapshot is None:
            raise ValueError(f"Cannot roll back, no valid snapshot older than: {timestamp_ms}")

        return self.set_current_snapshot(snapshot_id=snapshot.snapshot_id)

    def _is_current_ancestor(self, snapshot_id: int) -> bool:
        return snapshot_id in self._current_ancestors()

    def _current_ancestors(self) -> set[int]:
        return {
            a.snapshot_id
            for a in ancestors_of(
                self._transaction.table_metadata.current_snapshot(),
                self._transaction.table_metadata,
            )
        }

    def fast_forward_branch(self, from_branch: str, to_ref: str) -> ManageSnapshots:
        """Fast-forward ``from_branch`` to the snapshot referenced by ``to_ref``.

        * If ``from_branch`` does not exist, it is created pointing at ``to_ref``'s snapshot (Java/Spark parity).
        * If both refs already point to the same snapshot the call is a no-op.
        * Otherwise ``from_branch`` must be a branch (not a tag) and its current snapshot
        must be an ancestor of ``to_ref``'s snapshot.

        Within a single ``manage_snapshots()`` chain, ref lookups observe earlier staged
        operations via :meth:`_effective_refs`. This means that `create_branch(...)` followed
        by `fast_forward_branch(...)` on the same ref works as expected.

        Args:
            from_branch: name of the branch to advance.
            to_ref: name of the branch or tag whose snapshot ``from_branch`` will point to.

        Returns:
            This for method chaining.

        Raises:
            NoSuchSnapshotRefError: ``to_ref`` does not exist.
            SnapshotRefTypeError: ``from_branch`` exists but is a tag.
            NotAncestorError: ``from_branch``'s snapshot is not an ancestor of ``to_ref``'s snapshot.
        """
        refs = self._effective_refs()

        if (to_snapshot_ref := refs.get(to_ref)) is None:
            raise NoSuchSnapshotRefError(f"Ref does not exist: {to_ref}")
        to_snapshot_id = to_snapshot_ref.snapshot_id

        if from_branch not in refs:
            return self.create_branch(snapshot_id=to_snapshot_id, branch_name=from_branch)

        from_ref = refs[from_branch]
        if from_ref.snapshot_ref_type != SnapshotRefType.BRANCH:
            raise SnapshotRefTypeError(f"Ref {from_branch} is a tag, not a branch")

        if from_ref.snapshot_id == to_snapshot_id:
            return self

        if not is_ancestor_of(to_snapshot_id, from_ref.snapshot_id, self._transaction.table_metadata):
            raise NotAncestorError(f"Cannot fast-forward: {from_branch} is not an ancestor of {to_ref}")

        update, requirement = self._transaction._set_ref_snapshot(
            snapshot_id=to_snapshot_id,
            ref_name=from_branch,
            type=SnapshotRefType.BRANCH,
            max_ref_age_ms=from_ref.max_ref_age_ms,
            max_snapshot_age_ms=from_ref.max_snapshot_age_ms,
            min_snapshots_to_keep=from_ref.min_snapshots_to_keep,
        )
        self._updates += update
        self._requirements += requirement
        return self


class ExpireSnapshots(UpdateTableMetadata["ExpireSnapshots"]):
    """Expire snapshots by ID.

    Use table.expire_snapshots().<operation>().commit() to run a specific operation.
    Use table.expire_snapshots().<operation-one>().<operation-two>().commit() to run multiple operations.
    Pending changes are applied on commit.
    """

    _updates: tuple[TableUpdate, ...]
    _requirements: tuple[TableRequirement, ...]
    _snapshot_ids_to_expire: set[int]

    def __init__(self, transaction: Transaction) -> None:
        from pyiceberg.table import TableProperties

        super().__init__(transaction)
        if not property_as_bool(
            transaction.table_metadata.properties, TableProperties.GC_ENABLED, TableProperties.GC_ENABLED_DEFAULT
        ):
            raise ValidationException("Cannot expire snapshots: GC is disabled (deleting files may corrupt other tables)")
        self._updates = ()
        self._requirements = ()
        self._snapshot_ids_to_expire = set()

    def _commit(self) -> UpdatesAndRequirements:
        """
        Commit the staged updates and requirements.

        This will remove the snapshots with the given IDs, but will always skip protected snapshots (branch/tag heads).

        Returns:
            Tuple of updates and requirements to be committed,
            as required by the calling parent apply functions.
        """
        # Remove any protected snapshot IDs from the set to expire, just in case
        protected_ids = self._get_protected_snapshot_ids()
        self._snapshot_ids_to_expire -= protected_ids
        update = RemoveSnapshotsUpdate(snapshot_ids=self._snapshot_ids_to_expire)
        self._updates += (update,)
        return self._updates, self._requirements

    def _get_protected_snapshot_ids(self) -> set[int]:
        """
        Get the IDs of protected snapshots.

        These are the HEAD snapshots of all branches and all tagged snapshots.  These ids are to be excluded from expiration.

        Returns:
            Set of protected snapshot IDs to exclude from expiration.
        """
        return {
            ref.snapshot_id
            for ref in self._transaction.table_metadata.refs.values()
            if ref.snapshot_ref_type in [SnapshotRefType.TAG, SnapshotRefType.BRANCH]
        }

    def by_id(self, snapshot_id: int) -> ExpireSnapshots:
        """
        Expire a snapshot by its ID.

        This will mark the snapshot for expiration.

        Args:
            snapshot_id (int): The ID of the snapshot to expire.

        Returns:
            This for method chaining.
        """
        if self._transaction.table_metadata.snapshot_by_id(snapshot_id) is None:
            raise ValueError(f"Snapshot with ID {snapshot_id} does not exist.")

        if snapshot_id in self._get_protected_snapshot_ids():
            raise ValueError(f"Snapshot with ID {snapshot_id} is protected and cannot be expired.")

        self._snapshot_ids_to_expire.add(snapshot_id)

        return self

    def by_ids(self, snapshot_ids: list[int]) -> ExpireSnapshots:
        """
        Expire multiple snapshots by their IDs.

        This will mark the snapshots for expiration.

        Args:
            snapshot_ids (List[int]): List of snapshot IDs to expire.

        Returns:
            This for method chaining.
        """
        for snapshot_id in snapshot_ids:
            self.by_id(snapshot_id)
        return self

    def older_than(self, dt: datetime) -> ExpireSnapshots:
        """
        Expire all unprotected snapshots with a timestamp older than a given value.

        The snapshots that a branch's retention policy keeps are not expired: the most recent
        ancestors of each branch, up to its min-snapshots-to-keep, and its ancestors newer than its
        max-snapshot-age-ms. A branch without these settings keeps the number of snapshots in the table
        property history.expire.min-snapshots-to-keep, and its ancestors newer than dt.

        Args:
            dt (datetime): Only snapshots with datetime < this value will be expired.
                A naive datetime is read as local time, like datetime.now() returns it.

        Returns:
            This for method chaining.
        """
        protected_ids = self._get_protected_snapshot_ids()
        if dt.tzinfo is None:
            dt = dt.astimezone()
        expire_from = datetime_to_millis(dt)
        retained_ids = self._get_branch_retained_snapshot_ids(expire_from)
        for snapshot in self._transaction.table_metadata.snapshots:
            if (
                snapshot.timestamp_ms < expire_from
                and snapshot.snapshot_id not in protected_ids
                and snapshot.snapshot_id not in retained_ids
            ):
                self._snapshot_ids_to_expire.add(snapshot.snapshot_id)
        return self

    def _get_branch_retained_snapshot_ids(self, expire_older_than_ms: int) -> set[int]:
        """Get the IDs of the snapshots that the retention policies of the branches keep.

        Args:
            expire_older_than_ms (int): The cutoff for a branch without its own max-snapshot-age-ms.

        Returns:
            Set of the IDs of the ancestors of each branch that its retention policy keeps.
        """
        from pyiceberg.table import TableProperties

        metadata = self._transaction.table_metadata
        default_min_snapshots_to_keep = property_as_int(
            metadata.properties, TableProperties.MIN_SNAPSHOTS_TO_KEEP, TableProperties.MIN_SNAPSHOTS_TO_KEEP_DEFAULT
        )
        now_ms = datetime_to_millis(datetime.now(UTC))
        retained_ids: set[int] = set()
        for ref in metadata.refs.values():
            if ref.snapshot_ref_type != SnapshotRefType.BRANCH:
                continue
            older_than_ms = now_ms - ref.max_snapshot_age_ms if ref.max_snapshot_age_ms is not None else expire_older_than_ms
            min_snapshots_to_keep = (
                ref.min_snapshots_to_keep if ref.min_snapshots_to_keep is not None else default_min_snapshots_to_keep
            )
            branch_retained_ids: set[int] = set()
            for ancestor in ancestors_of(metadata.snapshot_by_id(ref.snapshot_id), metadata):
                if len(branch_retained_ids) >= min_snapshots_to_keep and ancestor.timestamp_ms < older_than_ms:
                    break
                branch_retained_ids.add(ancestor.snapshot_id)
            retained_ids |= branch_retained_ids
        return retained_ids
