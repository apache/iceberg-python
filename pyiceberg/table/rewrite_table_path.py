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
"""Rewrite the paths in table metadata so that a copy of the table works under a new location prefix.

Mirrors Java's RewriteTablePath action: https://iceberg.apache.org/docs/latest/spark-procedures/#rewrite_table_path
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass

from pyiceberg.io import FileIO
from pyiceberg.manifest import (
    POSITIONAL_DELETE_SCHEMA,
    DataFile,
    DataFileContent,
    FileFormat,
    ManifestContent,
    ManifestEntry,
    ManifestFile,
    _copy_data_file,
    _copy_manifest_file,
    _write_delete_manifest,
    write_manifest,
    write_manifest_list,
)
from pyiceberg.partitioning import PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.serializers import FromInputFile, ToOutputFile
from pyiceberg.table.metadata import TableMetadata, TableMetadataV2, TableMetadataV3
from pyiceberg.table.snapshots import Snapshot
from pyiceberg.typedef import TableVersion
from pyiceberg.utils.concurrent import ExecutorFactory

_FILE_SEPARATOR = "/"

# Same keys as Java's RewriteTablePathUtil.replacePaths
_PATH_PROPERTIES = frozenset(
    {
        "write.object-storage.path",
        "write.folder-storage.path",
        "write.data.path",
        "write.metadata.path",
    }
)

_DELETE_FILE_PATH_FIELD_ID = POSITIONAL_DELETE_SCHEMA.find_field("file_path").field_id


@dataclass(frozen=True)
class RewriteTablePathResult:
    """Summary of a table path rewrite."""

    staging_location: str
    """Location of the rewritten metadata files."""

    file_list_location: str | None
    """Location of the `source,target` CSV of files to copy, or None if it was not created."""

    latest_version: str
    """File name of the latest rewritten metadata.json."""

    rewritten_delete_file_paths_count: int
    """Number of position delete files with rewritten paths."""

    rewritten_manifest_file_paths_count: int
    """Number of manifest files with rewritten paths."""


def _with_separator(path: str) -> str:
    return path if path.endswith(_FILE_SEPARATOR) else path + _FILE_SEPARATOR


def _relativize(path: str, prefix: str) -> str:
    to_remove = _with_separator(prefix)
    normalized_path = _with_separator(path)
    if not normalized_path.startswith(to_remove):
        raise ValueError(f"Path {normalized_path} does not start with {to_remove}")
    return "" if normalized_path == to_remove else path[len(to_remove) :]


def _combine_paths(base: str, relative_path: str) -> str:
    return base if not relative_path else _with_separator(base) + relative_path


def _new_path(path: str, source_prefix: str, target_prefix: str) -> str:
    return _combine_paths(target_prefix, _relativize(path, source_prefix))


def _staging_path(path: str, source_prefix: str, staging_dir: str) -> str:
    # Keeps the path relative to the source prefix, so files with the same name don't collide
    return _combine_paths(staging_dir, _relativize(path, source_prefix))


def _file_name(path: str) -> str:
    return path[path.rfind(_FILE_SEPARATOR) + 1 :]


def _replace_paths(metadata: TableMetadata, source_prefix: str, target_prefix: str) -> TableMetadata:
    def rewrite(path: str) -> str:
        return _new_path(path, source_prefix, target_prefix)

    return metadata.model_copy(
        update={
            "location": rewrite(metadata.location),
            "properties": {
                key: rewrite(value) if key in _PATH_PROPERTIES else value for key, value in metadata.properties.items()
            },
            "metadata_log": [
                entry.model_copy(update={"metadata_file": rewrite(entry.metadata_file)}) for entry in metadata.metadata_log
            ],
            "snapshots": [
                snapshot.model_copy(update={"manifest_list": rewrite(snapshot.manifest_list)}) for snapshot in metadata.snapshots
            ],
            "statistics": [
                stats.model_copy(update={"statistics_path": rewrite(stats.statistics_path)}) for stats in metadata.statistics
            ],
            "partition_statistics": [
                stats.model_copy(update={"statistics_path": rewrite(stats.statistics_path)})
                for stats in metadata.partition_statistics
            ],
        }
    )


def _replace_path_bounds(
    delete_file: DataFile, source_prefix: str, target_prefix: str
) -> tuple[dict[int, bytes] | None, dict[int, bytes] | None]:
    """Return the bounds of a position delete file with its file_path bounds rewritten, or dropped when they differ."""
    lower_bounds = dict(delete_file.lower_bounds) if delete_file.lower_bounds is not None else None
    upper_bounds = dict(delete_file.upper_bounds) if delete_file.upper_bounds is not None else None
    lower = lower_bounds.get(_DELETE_FILE_PATH_FIELD_ID) if lower_bounds is not None else None
    upper = upper_bounds.get(_DELETE_FILE_PATH_FIELD_ID) if upper_bounds is not None else None

    if lower_bounds is not None and upper_bounds is not None and lower is not None and lower == upper:
        # The bounds are only used for filtering when they match (file-scoped deletes)
        bound = _new_path(lower.decode("utf-8"), source_prefix, target_prefix).encode("utf-8")
        lower_bounds[_DELETE_FILE_PATH_FIELD_ID] = bound
        upper_bounds[_DELETE_FILE_PATH_FIELD_ID] = bound
    else:
        if lower_bounds is not None:
            lower_bounds.pop(_DELETE_FILE_PATH_FIELD_ID, None)
        if upper_bounds is not None:
            upper_bounds.pop(_DELETE_FILE_PATH_FIELD_ID, None)

    return lower_bounds, upper_bounds


class _RewriteTablePath:
    def __init__(
        self,
        io: FileIO,
        metadata: TableMetadata,
        metadata_location: str,
        source_prefix: str,
        target_prefix: str,
        start_version: str | None,
        end_version: str | None,
        staging_location: str | None,
        create_file_list: bool,
    ) -> None:
        if not source_prefix:
            raise ValueError(f"Source prefix('{source_prefix}') cannot be empty.")
        if not target_prefix:
            raise ValueError(f"Target prefix('{target_prefix}') cannot be empty.")
        if source_prefix == target_prefix:
            raise ValueError(f"Source prefix cannot be the same as target prefix ({source_prefix})")
        if start_version is not None and not start_version.strip():
            raise ValueError(f"Start version('{start_version}') cannot be empty.")
        if end_version is not None and not end_version.strip():
            raise ValueError(f"End version('{end_version}') cannot be empty.")
        if staging_location is not None and not staging_location:
            raise ValueError(f"Staging location('{staging_location}') cannot be empty.")

        self._io = io
        self._source_prefix = source_prefix
        self._target_prefix = target_prefix
        self._create_file_list = create_file_list

        self._end_location = self._resolve_version(metadata, metadata_location, end_version) if end_version else metadata_location
        self._start_location = self._resolve_version(metadata, metadata_location, start_version) if start_version else None

        if staging_location is not None:
            self._staging_dir = _with_separator(staging_location)
        else:
            metadata_dir = metadata_location[: metadata_location.rfind(_FILE_SEPARATOR) + 1]
            if not metadata_dir:
                raise ValueError("Failed to get the metadata file root directory")
            self._staging_dir = f"{metadata_dir}copy-table-staging-{uuid.uuid4()}/"

    def _resolve_version(self, metadata: TableMetadata, metadata_location: str, version: str) -> str:
        candidates = [metadata_location] + [entry.metadata_file for entry in metadata.metadata_log]
        matches = [location for location in candidates if _file_name(location) == version]
        if not matches:
            raise ValueError(f"Cannot find provided version file {version} in metadata log.")
        location = matches[-1]
        if not self._io.new_input(location).exists():
            raise ValueError(f"Version file {location} does not exist.")
        return location

    def _rewrite_path(self, path: str) -> str:
        return _new_path(path, self._source_prefix, self._target_prefix)

    def _stage(self, path: str) -> str:
        return _staging_path(path, self._source_prefix, self._staging_dir)

    def execute(self) -> RewriteTablePathResult:
        from pyiceberg.table.update.snapshot import _manifest_compression

        end_metadata = FromInputFile.table_metadata(self._io.new_input(self._end_location))
        start_metadata = (
            FromInputFile.table_metadata(self._io.new_input(self._start_location)) if self._start_location is not None else None
        )

        self._end_metadata = end_metadata
        self._avro_compression = _manifest_compression(end_metadata.properties)
        self._start_sequence_number = (
            start_metadata.last_sequence_number if isinstance(start_metadata, (TableMetadataV2, TableMetadataV3)) else 0
        )
        start_snapshot_ids = {snapshot.snapshot_id for snapshot in start_metadata.snapshots} if start_metadata else set()
        self._start_snapshot_ids = set(start_snapshot_ids)
        if start_metadata is not None and self._start_sequence_number == 0:
            # Without sequence numbers, entries of snapshots expired before the start version look new
            self._start_snapshot_ids |= self._snapshot_ids_committed_before_start(start_metadata)

        copy_plan: set[tuple[str, str]] = set()
        executor = ExecutorFactory.get_or_create()

        version_files = self._version_files(end_metadata)
        version_metadata = list(executor.map(self._read_version_file, version_files))
        valid_snapshots = self._valid_snapshots(end_metadata, version_metadata, start_snapshot_ids)
        manifests_to_rewrite: dict[str, ManifestFile] = {}
        for manifests in executor.map(lambda snapshot: snapshot.manifests(self._io), valid_snapshots):
            for manifest in manifests:
                if manifest.key_metadata is not None:
                    raise ValueError("Cannot rewrite table paths for encrypted tables")
                if self._committed_after(manifest.sequence_number, manifest.added_snapshot_id):
                    manifests_to_rewrite.setdefault(manifest.manifest_path, manifest)

        # Collected before writing anything, so unsupported delete files don't leave staged files behind
        delete_files = self._position_deletes_to_rewrite(
            [manifest for manifest in manifests_to_rewrite.values() if manifest.content == ManifestContent.DELETES]
        )

        copy_plan.update(executor.map(self._rewrite_version_file, version_files, version_metadata))

        rewritten_delete_file_sizes = self._rewrite_position_deletes(delete_files)

        rewritten_manifest_lengths: dict[str, int] = {}
        for manifest_path, manifest_length, file_pairs in executor.map(
            lambda manifest: self._rewrite_manifest(manifest, rewritten_delete_file_sizes), manifests_to_rewrite.values()
        ):
            rewritten_manifest_lengths[manifest_path] = manifest_length
            copy_plan.update(file_pairs)

        for file_pairs in executor.map(
            lambda snapshot: self._rewrite_manifest_list(snapshot, rewritten_manifest_lengths), valid_snapshots
        ):
            copy_plan.update(file_pairs)

        copy_plan.update(self._statistics_file_pairs(end_metadata, start_metadata))

        file_list_location = None
        if self._create_file_list:
            file_list_location = f"{self._staging_dir}file-list"
            with self._io.new_output(file_list_location).create(overwrite=True) as output_stream:
                output_stream.write("".join(f"{source},{target}\n" for source, target in copy_plan).encode("utf-8"))

        return RewriteTablePathResult(
            staging_location=self._staging_dir,
            file_list_location=file_list_location,
            latest_version=_file_name(self._end_location),
            rewritten_delete_file_paths_count=len(rewritten_delete_file_sizes),
            rewritten_manifest_file_paths_count=len(manifests_to_rewrite),
        )

    def _version_files(self, end_metadata: TableMetadata) -> list[str]:
        if self._end_location == self._start_location:
            return []
        version_files = [self._end_location]
        for entry in reversed(end_metadata.metadata_log):
            if entry.metadata_file == self._start_location:
                break
            if not self._io.new_input(entry.metadata_file).exists():
                raise ValueError(f"Version file {entry.metadata_file} doesn't exist")
            version_files.append(entry.metadata_file)
        return version_files

    def _read_version_file(self, location: str) -> TableMetadata:
        if location == self._end_location:
            return self._end_metadata
        return FromInputFile.table_metadata(self._io.new_input(location))

    def _valid_snapshots(
        self, end_metadata: TableMetadata, version_metadata: list[TableMetadata], start_snapshot_ids: set[int]
    ) -> list[Snapshot]:
        snapshots = {snapshot.snapshot_id: snapshot for snapshot in end_metadata.snapshots}
        checked = set(snapshots)
        # Rewritten version files still reference snapshots expired before the end version
        for metadata in version_metadata:
            for snapshot in metadata.snapshots:
                if snapshot.snapshot_id in checked:
                    continue
                checked.add(snapshot.snapshot_id)
                # Skipped when expiration deleted the manifest list, since the source can't read it either
                if self._io.new_input(snapshot.manifest_list).exists():
                    snapshots[snapshot.snapshot_id] = snapshot
        return [snapshot for snapshot_id, snapshot in snapshots.items() if snapshot_id not in start_snapshot_ids]

    def _rewrite_version_file(self, location: str, metadata: TableMetadata) -> tuple[str, str]:
        output_location = self._stage(location)
        ToOutputFile.table_metadata(
            _replace_paths(metadata, self._source_prefix, self._target_prefix),
            self._io.new_output(output_location),
            overwrite=True,
        )
        return output_location, self._rewrite_path(location)

    def _committed_after(self, sequence_number: int | None, snapshot_id: int | None) -> bool:
        if self._start_sequence_number > 0 and sequence_number is not None and sequence_number != self._start_sequence_number:
            return sequence_number > self._start_sequence_number
        # An equal sequence number can come from a retried replace, so the snapshot decides
        return snapshot_id not in self._start_snapshot_ids

    def _snapshot_ids_committed_before_start(self, start_metadata: TableMetadata) -> set[int]:
        current_snapshot_ids = {snapshot.snapshot_id for snapshot in self._end_metadata.snapshots}
        manifests: dict[str, ManifestFile] = {}
        for snapshot in start_metadata.snapshots:
            if snapshot.snapshot_id in current_snapshot_ids:
                for manifest in snapshot.manifests(self._io):
                    manifests.setdefault(manifest.manifest_path, manifest)

        snapshot_ids = {manifest.added_snapshot_id for manifest in manifests.values() if manifest.added_snapshot_id is not None}
        for manifest in manifests.values():
            snapshot_ids.update(
                entry.snapshot_id for entry in manifest.fetch_manifest_entry(self._io) if entry.snapshot_id is not None
            )
        return snapshot_ids

    def _position_deletes_to_rewrite(self, delete_manifests: list[ManifestFile]) -> list[DataFile]:
        delete_files: dict[str, DataFile] = {}
        executor = ExecutorFactory.get_or_create()
        for entries in executor.map(lambda manifest: manifest.fetch_manifest_entry(self._io), delete_manifests):
            for entry in entries:
                if entry.data_file.content == DataFileContent.POSITION_DELETES:
                    delete_files.setdefault(entry.data_file.file_path, entry.data_file)

        for delete_file in delete_files.values():
            if delete_file.file_format != FileFormat.PARQUET:
                raise NotImplementedError(f"Rewriting {delete_file.file_format} position delete files is not supported")
        return list(delete_files.values())

    def _rewrite_position_deletes(self, delete_files: list[DataFile]) -> dict[str, int]:
        from pyiceberg.io.pyarrow import _rewrite_position_delete_file

        def rewrite(delete_file: DataFile) -> tuple[str, int]:
            size = _rewrite_position_delete_file(
                self._io,
                delete_file,
                self._stage(delete_file.file_path),
                self._source_prefix,
                self._target_prefix,
            )
            return delete_file.file_path, size

        return dict(ExecutorFactory.get_or_create().map(rewrite, delete_files))

    def _rewrite_manifest(
        self, manifest: ManifestFile, rewritten_delete_file_sizes: dict[str, int]
    ) -> tuple[str, int, list[tuple[str, str]]]:
        if manifest.added_snapshot_id is None:
            raise ValueError(f"Missing added snapshot ID in manifest {manifest.manifest_path}")

        metadata = self._end_metadata
        spec = metadata.specs()[manifest.partition_spec_id]
        output_file = self._io.new_output(self._stage(manifest.manifest_path))
        writer_factory = write_manifest if manifest.content == ManifestContent.DATA else _write_delete_manifest
        writer = writer_factory(
            format_version=self._file_format_version(manifest.sequence_number),
            spec=spec,
            schema=self._partition_schema(spec, manifest.added_snapshot_id),
            output_file=output_file,
            snapshot_id=manifest.added_snapshot_id,
            avro_compression=self._avro_compression,
        )

        file_pairs: list[tuple[str, str]] = []
        with writer:
            for entry in manifest.fetch_manifest_entry(self._io, discard_deleted=False):
                source_file = entry.data_file
                copy_source = source_file.file_path
                if source_file.content == DataFileContent.POSITION_DELETES:
                    lower_bounds, upper_bounds = _replace_path_bounds(source_file, self._source_prefix, self._target_prefix)
                    rewritten_file = _copy_data_file(
                        source_file,
                        file_path=self._rewrite_path(source_file.file_path),
                        file_size_in_bytes=rewritten_delete_file_sizes.get(source_file.file_path, source_file.file_size_in_bytes),
                        lower_bounds=lower_bounds,
                        upper_bounds=upper_bounds,
                        referenced_data_file=(
                            self._rewrite_path(source_file.referenced_data_file) if source_file.referenced_data_file else None
                        ),
                    )
                    copy_source = self._stage(source_file.file_path)
                else:
                    rewritten_file = _copy_data_file(source_file, file_path=self._rewrite_path(source_file.file_path))

                writer.add_entry(
                    ManifestEntry.from_args(
                        status=entry.status,
                        snapshot_id=entry.snapshot_id,
                        sequence_number=entry.sequence_number,
                        file_sequence_number=entry.file_sequence_number,
                        data_file=rewritten_file,
                    )
                )
                if entry.is_live() and self._committed_after(entry.file_sequence_number, entry.snapshot_id):
                    file_pairs.append((copy_source, rewritten_file.file_path))

        return manifest.manifest_path, len(output_file), file_pairs

    def _file_format_version(self, sequence_number: int | None) -> TableVersion:
        # Files written before an upgrade from v1 have sequence number 0
        return 1 if not sequence_number else self._end_metadata.format_version

    def _partition_schema(self, spec: PartitionSpec, snapshot_id: int) -> Schema:
        """Return a schema with the source columns of the spec, so partition values of dropped columns keep their type."""
        metadata = self._end_metadata
        source_ids = {field.source_id for field in spec.fields}
        candidates = [metadata.schema()]
        snapshot = metadata.snapshot_by_id(snapshot_id)
        if snapshot is not None and snapshot.schema_id is not None and (schema := metadata.schema_by_id(snapshot.schema_id)):
            candidates.append(schema)
        candidates.extend(reversed(metadata.schemas))
        for schema in candidates:
            if source_ids <= schema._lazy_id_to_field.keys():
                return schema
        return metadata.schema()

    def _rewrite_manifest_list(self, snapshot: Snapshot, rewritten_manifest_lengths: dict[str, int]) -> list[tuple[str, str]]:
        output_location = self._stage(snapshot.manifest_list)
        file_pairs = [(output_location, self._rewrite_path(snapshot.manifest_list))]

        rewritten_manifests = []
        for manifest in snapshot.manifests(self._io):
            rewritten_manifest = _copy_manifest_file(
                manifest,
                manifest_path=self._rewrite_path(manifest.manifest_path),
                # Manifests rewritten by an earlier run keep their source length
                manifest_length=rewritten_manifest_lengths.get(manifest.manifest_path, manifest.manifest_length),
            )
            rewritten_manifests.append(rewritten_manifest)
            if manifest.manifest_path in rewritten_manifest_lengths:
                file_pairs.append((self._stage(manifest.manifest_path), rewritten_manifest.manifest_path))

        with write_manifest_list(
            format_version=self._file_format_version(snapshot.sequence_number),
            output_file=self._io.new_output(output_location),
            snapshot_id=snapshot.snapshot_id,
            parent_snapshot_id=snapshot.parent_snapshot_id,
            sequence_number=snapshot.sequence_number,
            avro_compression=self._avro_compression,
        ) as writer:
            writer.add_manifests(rewritten_manifests)

        return file_pairs

    def _statistics_file_pairs(self, end_metadata: TableMetadata, start_metadata: TableMetadata | None) -> set[tuple[str, str]]:
        """Statistics files are copied as is, since they hold no absolute paths."""
        paths = [stats.statistics_path for stats in end_metadata.statistics] + [
            stats.statistics_path for stats in end_metadata.partition_statistics
        ]
        if start_metadata is not None:
            start_paths = {stats.statistics_path for stats in start_metadata.statistics} | {
                stats.statistics_path for stats in start_metadata.partition_statistics
            }
            paths = [path for path in paths if path not in start_paths]
        return {(path, self._rewrite_path(path)) for path in paths}
