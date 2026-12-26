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
import pytest

from pyiceberg.expressions import EqualTo
from pyiceberg.expressions.visitors import _InclusiveMetricsEvaluator
from pyiceberg.manifest import POSITIONAL_DELETE_SCHEMA, DataFile, DataFileContent, FileFormat, ManifestEntry, ManifestEntryStatus
from pyiceberg.table.delete_file_index import PATH_FIELD_ID, DeleteFileIndex, PositionDeletes
from pyiceberg.typedef import Record


def _create_data_file(file_path: str = "s3://bucket/data.parquet", spec_id: int = 0) -> DataFile:
    data_file = DataFile.from_args(
        content=DataFileContent.DATA,
        file_path=file_path,
        file_format=FileFormat.PARQUET,
        partition=Record(),
        record_count=100,
        file_size_in_bytes=1000,
    )
    data_file._spec_id = spec_id
    return data_file


def _create_positional_delete(
    sequence_number: int = 1, file_path: str = "s3://bucket/data.parquet", spec_id: int = 0
) -> ManifestEntry:
    delete_file = DataFile.from_args(
        content=DataFileContent.POSITION_DELETES,
        file_path=f"s3://bucket/pos-delete-{sequence_number}.parquet",
        file_format=FileFormat.PARQUET,
        partition=Record(),
        record_count=10,
        file_size_in_bytes=100,
        lower_bounds={PATH_FIELD_ID: file_path.encode()},
        upper_bounds={PATH_FIELD_ID: file_path.encode()},
    )
    delete_file._spec_id = spec_id
    return ManifestEntry.from_args(status=ManifestEntryStatus.ADDED, sequence_number=sequence_number, data_file=delete_file)


def _create_partition_delete(sequence_number: int = 1, spec_id: int = 0, partition: Record | None = None) -> ManifestEntry:
    delete_file = DataFile.from_args(
        content=DataFileContent.POSITION_DELETES,
        file_path=f"s3://bucket/pos-delete-{sequence_number}.parquet",
        file_format=FileFormat.PARQUET,
        partition=partition or Record(),
        record_count=10,
        file_size_in_bytes=100,
    )
    delete_file._spec_id = spec_id
    return ManifestEntry.from_args(status=ManifestEntryStatus.ADDED, sequence_number=sequence_number, data_file=delete_file)


def _create_deletion_vector(
    sequence_number: int = 1,
    file_path: str = "s3://bucket/data.parquet",
    spec_id: int = 0,
    delete_file_path: str | None = None,
    content_offset: int | None = None,
    content_size_in_bytes: int | None = None,
) -> ManifestEntry:
    delete_file = DataFile.from_args(
        _table_format_version=3,
        content=DataFileContent.POSITION_DELETES,
        file_path=delete_file_path or f"s3://bucket/deletion-vector-{sequence_number}.puffin",
        file_format=FileFormat.PUFFIN,
        partition=Record(),
        record_count=10,
        file_size_in_bytes=100,
        referenced_data_file=file_path,
        content_offset=content_offset,
        content_size_in_bytes=content_size_in_bytes,
    )
    delete_file._spec_id = spec_id
    return ManifestEntry.from_args(status=ManifestEntryStatus.ADDED, sequence_number=sequence_number, data_file=delete_file)


def test_empty_index() -> None:
    index = DeleteFileIndex()
    data_file = _create_data_file()
    assert index.for_data_file(1, data_file) == set()


def test_sequence_number_filtering() -> None:
    index = DeleteFileIndex()

    index.add_delete_file(_create_positional_delete(sequence_number=2))
    index.add_delete_file(_create_positional_delete(sequence_number=4))
    index.add_delete_file(_create_positional_delete(sequence_number=6))

    data_file = _create_data_file()

    assert len(index.for_data_file(1, data_file)) == 3
    assert len(index.for_data_file(2, data_file)) == 3
    assert len(index.for_data_file(3, data_file)) == 2
    assert len(index.for_data_file(5, data_file)) == 1
    assert len(index.for_data_file(7, data_file)) == 0


def test_path_specific_deletes() -> None:
    index = DeleteFileIndex()

    index.add_delete_file(_create_positional_delete(sequence_number=2, file_path="s3://bucket/a.parquet"))
    index.add_delete_file(_create_positional_delete(sequence_number=2, file_path="s3://bucket/b.parquet"))

    file_a = _create_data_file(file_path="s3://bucket/a.parquet")
    file_b = _create_data_file(file_path="s3://bucket/b.parquet")
    file_c = _create_data_file(file_path="s3://bucket/c.parquet")

    assert len(index.for_data_file(1, file_a)) == 1
    assert len(index.for_data_file(1, file_b)) == 1
    assert len(index.for_data_file(1, file_c)) == 0


def test_partitioned_deletes() -> None:
    index = DeleteFileIndex()

    partition_1 = Record(1)
    partition_2 = Record(2)

    index.add_delete_file(_create_partition_delete(sequence_number=2, spec_id=0, partition=partition_1), partition_1)
    index.add_delete_file(_create_partition_delete(sequence_number=2, spec_id=0, partition=partition_2), partition_2)

    data_file = _create_data_file()

    assert len(index.for_data_file(1, data_file, partition_1)) == 1
    assert len(index.for_data_file(1, data_file, partition_2)) == 1
    assert len(index.for_data_file(1, data_file, Record(3))) == 0


def test_mix_path_and_partition_deletes() -> None:
    index = DeleteFileIndex()

    partition = Record(1)

    index.add_delete_file(_create_positional_delete(sequence_number=2, file_path="s3://bucket/a.parquet"))
    index.add_delete_file(_create_partition_delete(sequence_number=3, spec_id=0, partition=partition), partition)

    data_file = _create_data_file(file_path="s3://bucket/a.parquet")

    result = index.for_data_file(1, data_file, partition)
    assert len(result) == 2


def test_dvs_treated_as_position_deletes() -> None:
    index = DeleteFileIndex()

    index.add_delete_file(_create_positional_delete(sequence_number=2, file_path="s3://bucket/a.parquet"))
    index.add_delete_file(_create_deletion_vector(sequence_number=3, file_path="s3://bucket/a.parquet"))

    data_file = _create_data_file(file_path="s3://bucket/a.parquet")

    result = index.for_data_file(1, data_file)
    assert len(result) == 2
    assert all(d.content == DataFileContent.POSITION_DELETES for d in result)


def test_dvs_with_same_file_path_are_matched_by_referenced_data_file() -> None:
    index = DeleteFileIndex()
    shared_file_path = "s3://bucket/deletion-vectors.bin"

    index.add_delete_file(
        _create_deletion_vector(
            sequence_number=2,
            file_path="s3://bucket/a.parquet",
            delete_file_path=shared_file_path,
            content_offset=4,
            content_size_in_bytes=10,
        )
    )
    index.add_delete_file(
        _create_deletion_vector(
            sequence_number=3,
            file_path="s3://bucket/b.parquet",
            delete_file_path=shared_file_path,
            content_offset=40,
            content_size_in_bytes=12,
        )
    )

    first_deletes = index.for_data_file(1, _create_data_file("s3://bucket/a.parquet"))
    second_deletes = index.for_data_file(1, _create_data_file("s3://bucket/b.parquet"))
    assert len(first_deletes) == len(second_deletes) == 1
    assert {dv.referenced_data_file for dv in first_deletes} == {"s3://bucket/a.parquet"}
    assert {dv.referenced_data_file for dv in second_deletes} == {"s3://bucket/b.parquet"}
    assert not index.for_data_file(1, _create_data_file("s3://bucket/unrelated.parquet"))
    assert isinstance(first_deletes, set)
    result = [*first_deletes, *second_deletes]

    assert len(result) == 2
    assert {(dv.file_path, dv.content_offset, dv.content_size_in_bytes) for dv in result} == {
        (shared_file_path, 4, 10),
        (shared_file_path, 40, 12),
    }


def test_cannot_add_after_indexing() -> None:
    group = PositionDeletes()
    group.add(_create_positional_delete(sequence_number=1).data_file, 1)

    group.filter_by_seq(0)

    with pytest.raises(ValueError, match="Cannot add files after indexing"):
        group.add(_create_positional_delete(sequence_number=2).data_file, 2)


def test_record_equality_for_partition_lookup() -> None:
    index = DeleteFileIndex()

    partition_a = Record(1, "foo")
    partition_b = Record(1, "foo")
    partition_c = Record(1, "bar")

    assert partition_a == partition_b
    assert partition_a != partition_c

    index.add_delete_file(_create_partition_delete(sequence_number=2, spec_id=0, partition=partition_a), partition_a)

    data_file = _create_data_file()

    assert len(index.for_data_file(1, data_file, partition_b)) == 1
    assert len(index.for_data_file(1, data_file, partition_c)) == 0


def test_record_equality_for_nan_partition_lookup() -> None:
    index = DeleteFileIndex()
    index.add_delete_file(_create_partition_delete(sequence_number=2, partition=Record(float("nan"))), Record(float("nan")))

    assert len(index.for_data_file(1, _create_data_file(), Record(float("nan")))) == 1


def make_bounded_partition_delete(
    sequence_number: int,
    lower_path: bytes | None,
    upper_path: bytes | None,
    *,
    record_count: int = 10,
    spec_id: int = 0,
    partition: Record | None = None,
    value_counts: dict[int, int] | None = None,
    null_value_counts: dict[int, int] | None = None,
    nan_value_counts: dict[int, int] | None = None,
    delete_path: str | None = None,
) -> ManifestEntry:
    delete_file = DataFile.from_args(
        content=DataFileContent.POSITION_DELETES,
        file_path=delete_path or f"s3://bucket/bounded-delete-{sequence_number}.parquet",
        file_format=FileFormat.PARQUET,
        partition=partition or Record(),
        record_count=record_count,
        file_size_in_bytes=100,
        lower_bounds={PATH_FIELD_ID: lower_path},
        upper_bounds={PATH_FIELD_ID: upper_path},
        value_counts=value_counts,
        null_value_counts=null_value_counts,
        nan_value_counts=nan_value_counts,
    )
    delete_file._spec_id = spec_id
    return ManifestEntry.from_args(status=ManifestEntryStatus.ADDED, sequence_number=sequence_number, data_file=delete_file)


def test_bounded_partition_deletes_match_metrics_evaluator_oracle() -> None:
    partition = Record(1)
    entries = [
        make_bounded_partition_delete(
            2, b"s3://bucket/a.parquet", b"s3://bucket/c.parquet", partition=partition, delete_path="s3://bucket/del-ac.parquet"
        ),
        make_bounded_partition_delete(
            5, b"s3://bucket/b.parquet", b"s3://bucket/e.parquet", partition=partition, delete_path="s3://bucket/del-be.parquet"
        ),
        make_bounded_partition_delete(
            1, b"s3://bucket/a.parquet", b"s3://bucket/z.parquet", partition=partition, delete_path="s3://bucket/del-span.parquet"
        ),
        make_bounded_partition_delete(
            6,
            b"s3://bucket/a.parquet",
            b"s3://bucket/z.parquet",
            record_count=0,
            partition=partition,
            delete_path="s3://bucket/del-empty.parquet",
        ),
        make_bounded_partition_delete(
            6,
            b"s3://bucket/d.parquet",
            b"s3://bucket/e.parquet",
            record_count=-1,
            partition=partition,
            delete_path="s3://bucket/del-unknown-count.parquet",
        ),
        make_bounded_partition_delete(
            6,
            b"s3://bucket/a.parquet",
            b"s3://bucket/z.parquet",
            partition=partition,
            value_counts={PATH_FIELD_ID: 4},
            null_value_counts={PATH_FIELD_ID: 4},
            delete_path="s3://bucket/del-all-null.parquet",
        ),
        make_bounded_partition_delete(
            6,
            b"s3://bucket/a.parquet",
            b"s3://bucket/z.parquet",
            partition=partition,
            value_counts={PATH_FIELD_ID: 4},
            nan_value_counts={PATH_FIELD_ID: 4},
            delete_path="s3://bucket/del-all-nan.parquet",
        ),
        make_bounded_partition_delete(
            6,
            b"s3://bucket/z.parquet",
            b"s3://bucket/a.parquet",
            partition=partition,
            delete_path="s3://bucket/del-inverted.parquet",
        ),
        make_bounded_partition_delete(6, b"", b"", partition=partition, delete_path="s3://bucket/del-empty-bytes.parquet"),
        make_bounded_partition_delete(
            6, b"s3://bucket/c.parquet", None, partition=partition, delete_path="s3://bucket/del-half-lower.parquet"
        ),
        make_bounded_partition_delete(
            6, None, b"s3://bucket/c.parquet", partition=partition, delete_path="s3://bucket/del-half-upper.parquet"
        ),
        make_bounded_partition_delete(6, None, None, partition=partition, delete_path="s3://bucket/del-both-none.parquet"),
        make_bounded_partition_delete(
            4,
            "s3://bucket/café.parquet".encode(),
            "s3://bucket/数据.parquet".encode(),
            partition=partition,
            delete_path="s3://bucket/del-unicode.parquet",
        ),
        _create_partition_delete(sequence_number=3, spec_id=0, partition=partition),
    ]
    index = DeleteFileIndex()
    for entry in entries:
        index.add_delete_file(entry, partition)
    query_paths = [
        "",
        "s3://bucket/0.parquet",
        "s3://bucket/a.parquet",
        "s3://bucket/b.parquet",
        "s3://bucket/c.parquet",
        "s3://bucket/d.parquet",
        "s3://bucket/f.parquet",
        "s3://bucket/café.parquet",
        "s3://bucket/数据.parquet",
        "s3://bucket/🚀.parquet",
    ]
    query_seqs = [1, 2, 3, 5, 6, 7]

    for query_seq in query_seqs:
        for query_path in query_paths:
            data_file = _create_data_file(file_path=query_path)
            evaluator = _InclusiveMetricsEvaluator(POSITIONAL_DELETE_SCHEMA, EqualTo("file_path", query_path))
            expected = {
                entry.data_file
                for entry in entries
                if (entry.sequence_number or 0) >= query_seq
                and (
                    not entry.data_file.lower_bounds
                    or not entry.data_file.upper_bounds
                    or PATH_FIELD_ID not in entry.data_file.lower_bounds
                    or PATH_FIELD_ID not in entry.data_file.upper_bounds
                    or evaluator.eval(entry.data_file)
                )
            }

            actual = index.for_data_file(query_seq, data_file, partition)

            assert actual == expected, f"DeleteFileIndex mismatch for seq={query_seq}, path={query_path!r}"


def test_invalid_utf8_bounds_defer_decode_error_until_evaluated() -> None:
    partition = Record(1)
    bad_entry = make_bounded_partition_delete(
        3, b"\xff\xfe", b"s3://bucket/z.parquet", partition=partition, delete_path="s3://bucket/del-bad-utf8.parquet"
    )
    index = DeleteFileIndex()

    index.add_delete_file(bad_entry, partition)
    referenced = index.referenced_delete_files()
    higher_seq_result = index.for_data_file(4, _create_data_file("s3://bucket/a.parquet"), partition)

    assert referenced == [bad_entry.data_file], "Adding invalid-UTF-8 delete file must not fail eagerly"
    assert higher_seq_result == set(), "Higher-sequence data file must not decode skipped delete bounds"
    with pytest.raises(UnicodeDecodeError, match="utf-8"):
        index.for_data_file(2, _create_data_file("s3://bucket/a.parquet"), partition)


def test_bounded_partition_deletes_avoid_per_pair_metrics_evaluator_and_bound_reads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fail_on_evaluator_eval(self: _InclusiveMetricsEvaluator, file: DataFile) -> bool:
        raise AssertionError("DeleteFileIndex must not invoke _InclusiveMetricsEvaluator.eval per data file")

    partition = Record(1)
    delete_count = 40
    data_count = 60
    index = DeleteFileIndex()
    for delete_idx in range(delete_count):
        lower_idx = (delete_idx * data_count) // delete_count
        upper_idx = min(data_count - 1, lower_idx + 2)
        entry = make_bounded_partition_delete(
            delete_idx + 1,
            f"s3://bucket/part-{lower_idx:04d}.parquet".encode(),
            f"s3://bucket/part-{upper_idx:04d}.parquet".encode(),
            partition=partition,
            delete_path=f"s3://bucket/del-{delete_idx:04d}.parquet",
        )
        index.add_delete_file(entry, partition)
    monkeypatch.setattr(_InclusiveMetricsEvaluator, "eval", fail_on_evaluator_eval)

    matched_counts = [
        len(index.for_data_file(1, _create_data_file(f"s3://bucket/part-{data_idx:04d}.parquet"), partition))
        for data_idx in range(data_count)
    ]

    assert sum(matched_counts) > 0, "Bounded partition deletes must match overlapping data files"
    assert matched_counts[0] == 1, f"Expected first data file to match one delete file, got {matched_counts[0]}"


def test_filter_by_seq_and_referenced_delete_files_return_independent_lists() -> None:
    empty_delete = make_bounded_partition_delete(
        2, b"s3://bucket/a.parquet", b"s3://bucket/b.parquet", record_count=0, delete_path="s3://bucket/del-zero.parquet"
    ).data_file
    active_delete = make_bounded_partition_delete(
        4, b"s3://bucket/a.parquet", b"s3://bucket/b.parquet", record_count=5, delete_path="s3://bucket/del-active.parquet"
    ).data_file
    group = PositionDeletes()
    group.add(active_delete, 4)
    group.add(empty_delete, 2)

    filtered = group.filter_by_seq(2)
    filtered.clear()
    referenced = group.referenced_delete_files()
    referenced.clear()

    assert group.filter_by_seq(2) == [empty_delete, active_delete], "Mutating filter_by_seq output must not affect index"
    assert group.filter_by_seq(3) == [active_delete], "filter_by_seq must retain sequence ordering after mutation"
    assert group.referenced_delete_files() == [empty_delete, active_delete], (
        "referenced_delete_files must return an independent list including zero-record delete files"
    )
