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

from bisect import bisect_left, bisect_right

from pyiceberg.manifest import INITIAL_SEQUENCE_NUMBER, DataFile, ManifestEntry
from pyiceberg.typedef import UTF8, Record

PATH_FIELD_ID = 2147483546
_EMPTY_RECORD = Record()


class _PathBoundedDeletes:
    """Pre-decoded path-bounds sub-index built lazily for partition-scoped position deletes."""

    __slots__ = (
        "bounded_entries",
        "bounded_lowers",
        "bounded_prefix_max_seq",
        "bounded_prefix_max_upper",
        "fallback_files",
        "fallback_seqs",
        "unbounded_files",
        "unbounded_seqs",
    )

    def __init__(self, data_files: list[DataFile], seqs: list[int]) -> None:
        unbounded_seqs: list[int] = []
        unbounded_files: list[DataFile] = []
        fallback_seqs: list[int] = []
        fallback_files: list[DataFile] = []
        bounded: list[tuple[str, str, int, DataFile]] = []

        for delete_file, seq in zip(data_files, seqs, strict=True):
            lower_bounds = delete_file.lower_bounds
            upper_bounds = delete_file.upper_bounds
            if not lower_bounds or not upper_bounds or PATH_FIELD_ID not in lower_bounds or PATH_FIELD_ID not in upper_bounds:
                unbounded_seqs.append(seq)
                unbounded_files.append(delete_file)
                continue

            if delete_file.record_count == 0:
                continue
            if delete_file.record_count < 0:
                unbounded_seqs.append(seq)
                unbounded_files.append(delete_file)
                continue
            if _contains_nulls_or_nans_only(delete_file):
                continue

            lower_bytes = lower_bounds.get(PATH_FIELD_ID)
            upper_bytes = upper_bounds.get(PATH_FIELD_ID)
            if lower_bytes is None and upper_bytes is None:
                unbounded_seqs.append(seq)
                unbounded_files.append(delete_file)
                continue

            if isinstance(lower_bytes, (bytes, bytearray, memoryview)) and isinstance(
                upper_bytes, (bytes, bytearray, memoryview)
            ):
                try:
                    lower_path = bytes(lower_bytes).decode(UTF8)
                    upper_path = bytes(upper_bytes).decode(UTF8)
                except UnicodeDecodeError:
                    fallback_seqs.append(seq)
                    fallback_files.append(delete_file)
                else:
                    if lower_path <= upper_path:
                        bounded.append((lower_path, upper_path, seq, delete_file))
            else:
                fallback_seqs.append(seq)
                fallback_files.append(delete_file)

        self.unbounded_seqs = unbounded_seqs
        self.unbounded_files = unbounded_files
        self.fallback_seqs = fallback_seqs
        self.fallback_files = fallback_files

        if bounded:
            bounded.sort(key=lambda item: item[0])
            lowers: list[str] = []
            entries: list[tuple[str, int, DataFile]] = []
            prefix_max_upper: list[str] = []
            prefix_max_seq: list[int] = []
            max_upper = bounded[0][1]
            max_seq = bounded[0][2]
            for lower_path, upper_path, seq, delete_file in bounded:
                lowers.append(lower_path)
                entries.append((upper_path, seq, delete_file))
                if upper_path > max_upper:
                    max_upper = upper_path
                if seq > max_seq:
                    max_seq = seq
                prefix_max_upper.append(max_upper)
                prefix_max_seq.append(max_seq)
            self.bounded_lowers = lowers
            self.bounded_entries = entries
            self.bounded_prefix_max_upper = prefix_max_upper
            self.bounded_prefix_max_seq = prefix_max_seq
        else:
            self.bounded_lowers = []
            self.bounded_entries = []
            self.bounded_prefix_max_upper = []
            self.bounded_prefix_max_seq = []

    def add_matching(self, seq: int, data_file: DataFile, out: set[DataFile]) -> None:
        if self.unbounded_files:
            start_idx = bisect_left(self.unbounded_seqs, seq)
            if start_idx == 0:
                out.update(self.unbounded_files)
            elif start_idx < len(self.unbounded_files):
                out.update(self.unbounded_files[start_idx:])

        if self.bounded_lowers:
            file_path = data_file.file_path
            hi = bisect_right(self.bounded_lowers, file_path)
            if hi > 0:
                lo = bisect_left(self.bounded_prefix_max_upper, file_path, 0, hi)
                if lo < hi:
                    lo = bisect_left(self.bounded_prefix_max_seq, seq, lo, hi)
                    entries = self.bounded_entries
                    for idx in range(lo, hi):
                        upper_path, delete_seq, delete_file = entries[idx]
                        if delete_seq >= seq and upper_path >= file_path:
                            out.add(delete_file)

        if self.fallback_files:
            start_idx = bisect_left(self.fallback_seqs, seq)
            for idx in range(start_idx, len(self.fallback_files)):
                delete_file = self.fallback_files[idx]
                if _applies_to_data_file(delete_file, data_file):
                    out.add(delete_file)


class PositionDeletes:
    """Collects position delete files and indexes them by sequence number."""

    __slots__ = ("_buffer", "_data_files", "_path_index", "_seqs")

    def __init__(self) -> None:
        self._buffer: list[tuple[DataFile, int]] | None = []
        self._seqs: list[int] = []
        self._data_files: list[DataFile] = []
        self._path_index: _PathBoundedDeletes | None = None

    def add(self, delete_file: DataFile, seq_num: int) -> None:
        if self._buffer is None:
            raise ValueError("Cannot add files after indexing")
        self._buffer.append((delete_file, seq_num))

    def _ensure_indexed(self) -> None:
        if self._buffer is not None:
            if len(self._buffer) == 1:
                delete_file, seq = self._buffer[0]
                self._seqs = [seq]
                self._data_files = [delete_file]
            elif self._buffer:
                sorted_files = sorted(self._buffer, key=lambda file: file[1])
                self._seqs = [seq for _, seq in sorted_files]
                self._data_files = [delete_file for delete_file, _ in sorted_files]
            self._buffer = None

    def filter_by_seq(self, seq: int) -> list[DataFile]:
        self._ensure_indexed()
        if not self._data_files:
            return []
        start_idx = bisect_left(self._seqs, seq)
        return self._data_files[start_idx:]

    def _add_by_seq(self, seq: int, out: set[DataFile]) -> None:
        self._ensure_indexed()
        if not self._data_files:
            return
        if len(self._data_files) == 1:
            if self._seqs[0] >= seq:
                out.add(self._data_files[0])
            return
        start_idx = bisect_left(self._seqs, seq)
        if start_idx == 0:
            out.update(self._data_files)
        elif start_idx < len(self._data_files):
            out.update(self._data_files[start_idx:])

    def _add_matching(self, seq: int, data_file: DataFile, out: set[DataFile]) -> None:
        if self._path_index is None:
            self._ensure_indexed()
            self._path_index = _PathBoundedDeletes(self._data_files, self._seqs)
        self._path_index.add_matching(seq, data_file, out)

    def referenced_delete_files(self) -> list[DataFile]:
        self._ensure_indexed()
        return list(self._data_files)


def _contains_nulls_or_nans_only(delete_file: DataFile) -> bool:
    value_counts = delete_file.value_counts
    if not value_counts:
        return False
    value_count = value_counts.get(PATH_FIELD_ID)
    if not value_count:
        return False
    null_counts = delete_file.null_value_counts
    if null_counts and null_counts.get(PATH_FIELD_ID) == value_count:
        return True
    nan_counts = delete_file.nan_value_counts
    return bool(nan_counts and nan_counts.get(PATH_FIELD_ID) == value_count)


def _applies_to_data_file(delete_file: DataFile, data_file: DataFile) -> bool:
    lower_bounds = delete_file.lower_bounds
    upper_bounds = delete_file.upper_bounds
    if not lower_bounds or not upper_bounds or PATH_FIELD_ID not in lower_bounds or PATH_FIELD_ID not in upper_bounds:
        return True

    if delete_file.record_count == 0:
        return False
    if delete_file.record_count < 0:
        return True
    if _contains_nulls_or_nans_only(delete_file):
        return False

    file_path = data_file.file_path
    lower_bytes = lower_bounds.get(PATH_FIELD_ID)
    if lower_bytes is not None and bytes(lower_bytes).decode(UTF8) > file_path:
        return False

    upper_bytes = upper_bounds.get(PATH_FIELD_ID)
    return upper_bytes is None or bytes(upper_bytes).decode(UTF8) >= file_path


def _referenced_data_file_path(delete_file: DataFile) -> str | None:
    """Return the path, if the path bounds evaluate to the same location."""
    lower_bounds = delete_file.lower_bounds
    upper_bounds = delete_file.upper_bounds

    if not lower_bounds or not upper_bounds:
        return None

    lower = lower_bounds.get(PATH_FIELD_ID)
    upper = upper_bounds.get(PATH_FIELD_ID)

    if lower and upper and lower == upper:
        try:
            return lower.decode(UTF8)
        except (UnicodeDecodeError, AttributeError):
            pass

    return None


def _partition_key(spec_id: int, partition: Record | None) -> tuple[int, Record]:
    if partition:
        return spec_id, partition
    return spec_id, _EMPTY_RECORD  # unpartitioned handling


class DeleteFileIndex:
    """Indexes position delete files by partition and by exact data file path."""

    def __init__(self) -> None:
        self._by_partition: dict[tuple[int, Record], PositionDeletes] = {}
        self._by_path: dict[str, PositionDeletes] = {}

    def is_empty(self) -> bool:
        return not self._by_partition and not self._by_path

    def add_delete_file(self, manifest_entry: ManifestEntry, partition_key: Record | None = None) -> None:
        delete_file = manifest_entry.data_file
        seq = manifest_entry.sequence_number or INITIAL_SEQUENCE_NUMBER
        target_path = delete_file.referenced_data_file or _referenced_data_file_path(delete_file)

        if target_path:
            deletes = self._by_path.setdefault(target_path, PositionDeletes())
            deletes.add(delete_file, seq)
        else:
            key = _partition_key(delete_file.spec_id or 0, partition_key)
            deletes = self._by_partition.setdefault(key, PositionDeletes())
            deletes.add(delete_file, seq)

    def for_data_file(self, seq_num: int, data_file: DataFile, partition_key: Record | None = None) -> set[DataFile]:
        if self.is_empty():
            return set()

        # DVs are indexed by target path; a valid snapshot has at most one DV per data file.
        deletes: set[DataFile] = set()
        if self._by_partition:
            key = _partition_key(data_file.spec_id or 0, partition_key)
            partition_deletes = self._by_partition.get(key)
            if partition_deletes:
                partition_deletes._add_matching(seq_num, data_file, deletes)

        if self._by_path:
            path_deletes = self._by_path.get(data_file.file_path)
            if path_deletes:
                path_deletes._add_by_seq(seq_num, deletes)

        return deletes

    def referenced_delete_files(self) -> list[DataFile]:
        data_files: list[DataFile] = []

        for deletes in self._by_partition.values():
            data_files.extend(deletes.referenced_delete_files())

        for deletes in self._by_path.values():
            data_files.extend(deletes.referenced_delete_files())

        return data_files
