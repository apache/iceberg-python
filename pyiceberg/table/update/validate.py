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
from collections.abc import Iterator

from pyiceberg.exceptions import ValidationException
from pyiceberg.expressions import AlwaysTrue, BooleanExpression
from pyiceberg.expressions.visitors import ROWS_CANNOT_MATCH, _InclusiveMetricsEvaluator
from pyiceberg.manifest import (
    INITIAL_SEQUENCE_NUMBER,
    DataFile,
    ManifestContent,
    ManifestEntry,
    ManifestEntryStatus,
    ManifestFile,
)
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.table.delete_file_index import DeleteFileIndex
from pyiceberg.table.deletion_vector import _is_deletion_vector
from pyiceberg.table.snapshots import Operation, Snapshot, ancestors_between_ids
from pyiceberg.typedef import Record

VALIDATE_DATA_FILES_EXIST_OPERATIONS: set[Operation] = {Operation.OVERWRITE, Operation.REPLACE, Operation.DELETE}
VALIDATE_DATA_FILES_EXIST_SKIP_DELETE_OPERATIONS: set[Operation] = {Operation.OVERWRITE, Operation.REPLACE}
VALIDATE_ADDED_DATA_FILES_OPERATIONS: set[Operation] = {Operation.APPEND, Operation.OVERWRITE}
VALIDATE_ADDED_DELETE_FILES_OPERATIONS: set[Operation] = {Operation.DELETE, Operation.OVERWRITE}
VALIDATE_ADDED_DVS_OPERATIONS: set[Operation] = {Operation.OVERWRITE, Operation.DELETE, Operation.REPLACE}


def _validation_history(
    table: Table,
    from_snapshot_id: int | None,
    to_snapshot: Snapshot,
    matching_operations: set[Operation],
    manifest_content_filter: ManifestContent,
) -> tuple[list[ManifestFile], set[int]]:
    """Return newly added manifests and snapshot IDs between the starting snapshot and parent snapshot.

    Walks from to_snapshot backwards towards from_snapshot_id, collecting manifests from
    snapshots whose operations match. from_snapshot_id is excluded from results. A None
    from_snapshot_id walks the entire history of to_snapshot down to the root.

    Only the snapshots after the starting snapshot need to be present, so a catalog that no
    longer exposes the starting snapshot can still validate a window that connects to it.

    Args:
        table: Table to get the history from
        from_snapshot_id: Snapshot id where the walk stops (exclusive), or None to walk the whole history
        to_snapshot: Snapshot where the walk starts
        matching_operations: Operations to match on
        manifest_content_filter: Manifest content type to filter

    Raises:
        ValidationException: If a snapshot in the history has no summary, or if the history
            does not connect the last known ancestor to the starting snapshot

    Returns:
        List of manifest files and set of snapshots ID's matching conditions
    """
    if from_snapshot_id is not None and from_snapshot_id == to_snapshot.snapshot_id:
        return [], set()

    manifests_files: list[ManifestFile] = []
    snapshots: set[int] = set()

    last_snapshot = None
    for snapshot in ancestors_between_ids(from_snapshot_id, to_snapshot.snapshot_id, table.metadata):
        last_snapshot = snapshot
        summary = snapshot.summary
        if summary is None:
            raise ValidationException(f"No summary found for snapshot {snapshot}!")
        if summary.operation not in matching_operations:
            continue

        snapshots.add(snapshot.snapshot_id)
        manifests_files.extend(
            [
                manifest
                for manifest in snapshot.manifests(table.io)
                if manifest.added_snapshot_id == snapshot.snapshot_id and manifest.content == manifest_content_filter
            ]
        )

    if last_snapshot is not None and last_snapshot.parent_snapshot_id != from_snapshot_id:
        raise ValidationException(
            f"Cannot determine history between starting snapshot {from_snapshot_id} "
            f"and the last known ancestor {last_snapshot.snapshot_id}"
        )

    return manifests_files, snapshots


def _filter_manifest_entries(
    entry: ManifestEntry,
    snapshot_ids: set[int],
    data_filter: BooleanExpression | None,
    partition_set: dict[int, set[Record]] | None,
    entry_status: ManifestEntryStatus | None,
    schema: Schema,
    case_sensitive: bool = True,
) -> bool:
    """Filter manifest entries based on data filter and partition set.

    Args:
        entry: Manifest entry to filter
        snapshot_ids: set of snapshot ids to match data files
        data_filter: Optional filter to match data files
        partition_set: Optional set of partitions to match data files
        entry_status: Optional status to match data files
        schema: schema for filtering
        case_sensitive: Whether the data filter binds column names case-sensitively

    Returns:
        True if the entry should be included, False otherwise
    """
    if entry.snapshot_id not in snapshot_ids:
        return False

    if entry_status is not None and entry.status != entry_status:
        return False

    if data_filter is not None:
        evaluator = _InclusiveMetricsEvaluator(schema, data_filter, case_sensitive=case_sensitive)
        if evaluator.eval(entry.data_file) is ROWS_CANNOT_MATCH:
            return False

    if partition_set is not None:
        partition = entry.data_file.partition
        spec_id = entry.data_file.spec_id
        if spec_id not in partition_set or partition not in partition_set[spec_id]:
            return False

    return True


def _deleted_data_files(
    table: Table,
    starting_snapshot: Snapshot,
    data_filter: BooleanExpression | None,
    partition_set: dict[int, set[Record]] | None,
    parent_snapshot_id: int | None,
    case_sensitive: bool = True,
    matching_operations: set[Operation] = VALIDATE_DATA_FILES_EXIST_OPERATIONS,
) -> Iterator[ManifestEntry]:
    """Find deleted data files matching a filter since a starting snapshot.

    Args:
        table: Table to validate
        starting_snapshot: Ending snapshot on the branch being validated
        data_filter: Expression used to find deleted data files
        partition_set: dict of {spec_id: set[partition]} to filter on
        parent_snapshot_id: Snapshot id current at the start of the operation, excluded from the scan
        case_sensitive: Whether the data filter binds column names case-sensitively
        matching_operations: Operations whose removed data files are returned

    Returns:
        List of conflicting manifest-entries
    """
    # if there is no current table state, no files have been deleted
    manifests, snapshot_ids = _validation_history(
        table,
        parent_snapshot_id,
        starting_snapshot,
        matching_operations,
        ManifestContent.DATA,
    )

    for manifest in manifests:
        for entry in manifest.fetch_manifest_entry(table.io, discard_deleted=False):
            if _filter_manifest_entries(
                entry, snapshot_ids, data_filter, partition_set, ManifestEntryStatus.DELETED, table.schema(), case_sensitive
            ):
                yield entry


def _validate_deleted_data_files(
    table: Table,
    starting_snapshot: Snapshot,
    data_filter: BooleanExpression | None,
    parent_snapshot_id: int | None,
    case_sensitive: bool = True,
) -> None:
    """Validate that no files matching a filter have been deleted from the table since a starting snapshot.

    Args:
        table: Table to validate
        starting_snapshot: Ending snapshot on the branch being validated
        data_filter: Expression used to find deleted data files
        parent_snapshot_id: Snapshot id current at the start of the operation
        case_sensitive: Whether the data filter binds column names case-sensitively

    """
    conflicting_paths = sorted(
        {
            entry.data_file.file_path
            for entry in _deleted_data_files(table, starting_snapshot, data_filter, None, parent_snapshot_id, case_sensitive)
        }
    )
    if conflicting_paths:
        raise ValidationException(
            "Found conflicting deleted files that can contain records matching "
            f"{data_filter or AlwaysTrue()}: {conflicting_paths}"
        )


def _validate_data_files_exist(
    table: Table,
    starting_snapshot: Snapshot,
    data_file_paths: set[str],
    parent_snapshot_id: int | None,
    partition_set: dict[int, set[Record]] | None = None,
    data_filter: BooleanExpression | None = None,
    skip_deletes: bool = False,
    case_sensitive: bool = True,
) -> None:
    """Validate that the data files have not been concurrently removed.

    Args:
        table: Table to validate
        starting_snapshot: Ending snapshot on the branch being validated
        data_file_paths: Paths of the data files that must still exist
        parent_snapshot_id: Snapshot id current at the start of the operation, excluded from the scan
        partition_set: Optional partitions of the data files, to prune the scan
        data_filter: Optional filter to match data files
        skip_deletes: Whether to ignore data files removed by delete operations
        case_sensitive: Whether the data filter binds column names case-sensitively
    """
    matching_operations = (
        VALIDATE_DATA_FILES_EXIST_SKIP_DELETE_OPERATIONS if skip_deletes else VALIDATE_DATA_FILES_EXIST_OPERATIONS
    )
    conflicting_paths = {
        entry.data_file.file_path
        for entry in _deleted_data_files(
            table, starting_snapshot, data_filter, partition_set, parent_snapshot_id, case_sensitive, matching_operations
        )
        if entry.data_file.file_path in data_file_paths
    }
    if conflicting_paths:
        raise ValidationException(f"Data files were concurrently deleted: {sorted(conflicting_paths)}")


def _added_data_files(
    table: Table,
    starting_snapshot: Snapshot,
    data_filter: BooleanExpression | None,
    partition_set: dict[int, set[Record]] | None,
    parent_snapshot_id: int | None,
    case_sensitive: bool = True,
) -> Iterator[ManifestEntry]:
    """Return manifest entries for data files added between the starting snapshot and parent snapshot.

    Args:
        table: Table to get the history from
        starting_snapshot: Ending snapshot on the branch being validated
        data_filter: Optional filter to match data files
        partition_set: Optional set of partitions to match data files
        parent_snapshot_id: Snapshot id current at the start of the operation, excluded from the scan
        case_sensitive: Whether the data filter binds column names case-sensitively

    Returns:
        Iterator of manifest entries for added data files matching the conditions
    """
    manifests, snapshot_ids = _validation_history(
        table,
        parent_snapshot_id,
        starting_snapshot,
        VALIDATE_ADDED_DATA_FILES_OPERATIONS,
        ManifestContent.DATA,
    )

    for manifest in manifests:
        for entry in manifest.fetch_manifest_entry(table.io):
            if _filter_manifest_entries(entry, snapshot_ids, data_filter, partition_set, None, table.schema(), case_sensitive):
                yield entry


def _added_delete_files(
    table: Table,
    starting_snapshot: Snapshot,
    data_filter: BooleanExpression | None,
    partition_set: dict[int, set[Record]] | None,
    parent_snapshot_id: int | None,
    case_sensitive: bool = True,
) -> DeleteFileIndex:
    """Return matching delete files that have been added to the table since a starting snapshot.

    Args:
        table: Table to get the history from
        starting_snapshot: Ending snapshot on the branch being validated
        data_filter: Optional filter to match data files
        partition_set: Optional set of partitions to match data files
        parent_snapshot_id: Snapshot id current at the start of the operation, excluded from the scan
        case_sensitive: Whether the data filter binds column names case-sensitively

    Returns:
        DeleteFileIndex
    """
    if table.format_version < 2:
        return DeleteFileIndex()

    manifests, snapshot_ids = _validation_history(
        table, parent_snapshot_id, starting_snapshot, VALIDATE_ADDED_DELETE_FILES_OPERATIONS, ManifestContent.DELETES
    )

    dfi = DeleteFileIndex()

    for manifest in manifests:
        for entry in manifest.fetch_manifest_entry(table.io, discard_deleted=True):
            if _filter_manifest_entries(
                entry, snapshot_ids, data_filter, partition_set, ManifestEntryStatus.ADDED, table.schema(), case_sensitive
            ):
                dfi.add_delete_file(entry, entry.data_file.partition)

    return dfi


def _starting_sequence_number(table: Table, starting_snapshot_id: int | None) -> int:
    """Find the starting sequence number from a snapshot id.

    Args:
        table: Table to find snapshot from
        starting_snapshot_id: Snapshot id from where to start looking

    Returns:
        Sequence number as int
    """
    if starting_snapshot_id is not None:
        starting_snapshot = table.metadata.snapshot_by_id(starting_snapshot_id)
        if starting_snapshot is not None and starting_snapshot.sequence_number is not None:
            return starting_snapshot.sequence_number
    return INITIAL_SEQUENCE_NUMBER


def _validate_added_data_files(
    table: Table,
    starting_snapshot: Snapshot,
    data_filter: BooleanExpression | None,
    parent_snapshot_id: int | None,
    case_sensitive: bool = True,
) -> None:
    """Validate that no files matching a filter have been added to the table since a starting snapshot.

    Args:
        table: Table to validate
        starting_snapshot: Ending snapshot on the branch being validated
        data_filter: Expression used to find added data files
        parent_snapshot_id: Snapshot id current at the start of the operation
        case_sensitive: Whether the data filter binds column names case-sensitively

    """
    conflicting_paths = sorted(
        {
            entry.data_file.file_path
            for entry in _added_data_files(table, starting_snapshot, data_filter, None, parent_snapshot_id, case_sensitive)
        }
    )
    if conflicting_paths:
        raise ValidationException(
            f"Found conflicting files that can contain records matching {data_filter or AlwaysTrue()}: {conflicting_paths}"
        )


def _validate_no_new_delete_files(
    table: Table,
    starting_snapshot: Snapshot,
    data_filter: BooleanExpression | None,
    partition_set: dict[int, set[Record]] | None,
    parent_snapshot_id: int | None,
    case_sensitive: bool = True,
) -> None:
    """Validate no new delete files matching a filter have been added to the table since starting a snapshot.

    Args:
        table: Table to validate
        starting_snapshot: Ending snapshot on the branch being validated
        data_filter: Expression used to find added data files
        partition_set: Dictionary of partition spec to set of partition records
        parent_snapshot_id: Snapshot id current at the start of the operation
        case_sensitive: Whether the data filter binds column names case-sensitively
    """
    deletes = _added_delete_files(table, starting_snapshot, data_filter, partition_set, parent_snapshot_id, case_sensitive)

    if deletes.is_empty():
        return

    conflicting_delete_paths = [file.file_path for file in deletes.referenced_delete_files()]
    raise ValidationException(
        f"Found new conflicting delete files that can apply to records matching {data_filter}: {conflicting_delete_paths}"
    )


def _validate_no_new_deletes_for_data_files(
    table: Table,
    starting_snapshot: Snapshot,
    data_files: set[DataFile],
    parent_snapshot_id: int | None,
) -> None:
    """Validate no new delete files must be applied for data files that have been added to the table since a starting snapshot.

    Args:
        table: Table to validate
        starting_snapshot: Ending snapshot on the branch being validated
        data_files: data files to validate have no new deletes
        parent_snapshot_id: Snapshot id current at the start of the operation
    """
    # If there is no current state, or no files has been added
    if table.format_version < 2:
        return

    # The data files are rewritten in full, so a delete file outside the operation's filter still applies to them
    deletes = _added_delete_files(table, starting_snapshot, None, None, parent_snapshot_id)
    seq_num = _starting_sequence_number(table, parent_snapshot_id)

    # Fail to any delete file found that applies to files written in or before the starting snapshot
    for data_file in data_files:
        delete_files = deletes.for_data_file(seq_num, data_file, data_file.partition)
        if len(delete_files) > 0:
            raise ValidationException(f"Cannot commit, found new delete for replace data file {data_file}")


def _validate_added_dvs(
    table: Table,
    starting_snapshot: Snapshot,
    referenced_data_files: set[str],
    parent_snapshot_id: int | None,
) -> None:
    """Validate that no DVs have been concurrently added for the data files referenced by new DVs.

    Args:
        table: Table to validate
        starting_snapshot: Ending snapshot on the branch being validated
        referenced_data_files: Data file paths that new DVs apply to
        parent_snapshot_id: Snapshot id current at the start of the operation, excluded from the scan
    """
    if not referenced_data_files:
        return

    manifests, snapshot_ids = _validation_history(
        table, parent_snapshot_id, starting_snapshot, VALIDATE_ADDED_DVS_OPERATIONS, ManifestContent.DELETES
    )

    for manifest in manifests:
        if not manifest.has_added_files():
            continue
        for entry in manifest.fetch_manifest_entry(table.io, discard_deleted=True):
            delete_file = entry.data_file
            if (
                entry.snapshot_id in snapshot_ids
                and _is_deletion_vector(delete_file)
                and delete_file.referenced_data_file in referenced_data_files
            ):
                raise ValidationException(
                    f"Found concurrently added DV for {delete_file.referenced_data_file}: {delete_file.file_path}"
                )
