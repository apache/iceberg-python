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
import os
import shutil
from collections.abc import Generator
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pyiceberg.avro.file import AvroFile
from pyiceberg.expressions import EqualTo
from pyiceberg.io.pyarrow import PYARROW_PARQUET_FIELD_ID_KEY
from pyiceberg.manifest import (
    DataFile,
    DataFileContent,
    FileFormat,
    ManifestEntry,
    ManifestEntryStatus,
    _write_delete_manifest,
    write_manifest_list,
)
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import StaticTable, Table
from pyiceberg.table.rewrite_table_path import _new_path, _replace_path_bounds, _staging_path
from pyiceberg.table.snapshots import Operation, Snapshot, Summary
from pyiceberg.table.statistics import StatisticsFile
from pyiceberg.table.update import AddSnapshotUpdate, SetSnapshotRefUpdate
from pyiceberg.transforms import IdentityTransform
from pyiceberg.typedef import Record
from pyiceberg.types import LongType, NestedField, StringType
from tests.catalog.test_base import InMemoryCatalog

ARROW_SCHEMA = pa.schema([pa.field("id", pa.int64()), pa.field("name", pa.string())])
POSITION_DELETE_ARROW_SCHEMA = pa.schema(
    [
        pa.field("file_path", pa.string(), nullable=False, metadata={PYARROW_PARQUET_FIELD_ID_KEY: "2147483546"}),
        pa.field("pos", pa.int64(), nullable=False, metadata={PYARROW_PARQUET_FIELD_ID_KEY: "2147483545"}),
    ]
)


@pytest.fixture
def source_prefix(tmp_path: Path) -> str:
    return (tmp_path / "source").as_posix()


@pytest.fixture
def target_prefix(tmp_path: Path) -> str:
    return (tmp_path / "a-longer-target").as_posix()


@pytest.fixture
def catalog(source_prefix: str) -> Generator[InMemoryCatalog, None, None]:
    catalog = InMemoryCatalog("test.in_memory.catalog", warehouse=source_prefix)
    catalog.create_namespace("default")
    yield catalog
    catalog.close()


def _create_table(catalog: InMemoryCatalog, format_version: int = 2) -> Table:
    return catalog.create_table(
        f"default.v{format_version}", schema=ARROW_SCHEMA, properties={"format-version": str(format_version)}
    )


def _copy_files(file_list_location: str) -> list[tuple[str, str]]:
    pairs = []
    for line in Path(file_list_location).read_text().splitlines():
        source, target = line.split(",")
        os.makedirs(os.path.dirname(target), exist_ok=True)
        shutil.copyfile(source, target)
        pairs.append((source, target))
    return pairs


def test_new_path() -> None:
    assert _new_path("s3://a/b/c.parquet", "s3://a", "s3://x/y") == "s3://x/y/b/c.parquet"
    assert _new_path("s3://a/b/c.parquet", "s3://a/", "s3://x/y/") == "s3://x/y/b/c.parquet"
    assert _new_path("s3://a", "s3://a", "s3://x") == "s3://x"
    assert _staging_path("s3://a/b/c.parquet", "s3://a", "s3://staging") == "s3://staging/b/c.parquet"
    # Only matches whole path segments
    with pytest.raises(ValueError, match=r"Path s3://ab/c.parquet/ does not start with s3://a/"):
        _new_path("s3://ab/c.parquet", "s3://a", "s3://x")


def test_replace_path_bounds() -> None:
    def delete_file(lower: bytes, upper: bytes) -> DataFile:
        return DataFile.from_args(
            content=DataFileContent.POSITION_DELETES,
            file_path="/src/delete.parquet",
            file_format=FileFormat.PARQUET,
            lower_bounds={2147483546: lower, 2147483545: b"\x00"},
            upper_bounds={2147483546: upper, 2147483545: b"\x01"},
        )

    file_scoped = delete_file(b"/src/data.parquet", b"/src/data.parquet")
    lower_bounds, upper_bounds = _replace_path_bounds(file_scoped, "/src", "/target")
    assert lower_bounds == {2147483546: b"/target/data.parquet", 2147483545: b"\x00"}
    assert upper_bounds == {2147483546: b"/target/data.parquet", 2147483545: b"\x01"}

    partition_scoped = delete_file(b"/src/a.parquet", b"/src/b.parquet")
    lower_bounds, upper_bounds = _replace_path_bounds(partition_scoped, "/src", "/target")
    assert lower_bounds == {2147483545: b"\x00"}
    assert upper_bounds == {2147483545: b"\x01"}


def test_rewrite_table_path(catalog: InMemoryCatalog, source_prefix: str, target_prefix: str) -> None:
    for format_version in (1, 2):
        tbl = _create_table(catalog, format_version)
        tbl.append(pa.Table.from_pylist([{"id": 1, "name": "a"}, {"id": 2, "name": "b"}], schema=ARROW_SCHEMA))
        tbl.append(pa.Table.from_pylist([{"id": 3, "name": "c"}], schema=ARROW_SCHEMA))
        tbl.delete(EqualTo("id", 1))

        result = tbl.maintenance.rewrite_table_path(source_prefix, target_prefix)

        assert result.staging_location.startswith(f"{tbl.location()}/metadata/copy-table-staging-")
        assert result.latest_version == os.path.basename(tbl.metadata_location)
        assert result.rewritten_delete_file_paths_count == 0
        assert result.rewritten_manifest_file_paths_count == len(
            {manifest.manifest_path for snapshot in tbl.snapshots() for manifest in snapshot.manifests(tbl.io)}
        )
        assert result.file_list_location is not None
        pairs = _copy_files(result.file_list_location)
        assert all(target.startswith(f"{target_prefix}/") for _, target in pairs)
        live_data_files = {task.file.file_path for task in tbl.scan().plan_files()}
        assert live_data_files <= {source for source, _ in pairs}

        target = StaticTable.from_metadata(_new_path(tbl.metadata_location, source_prefix, target_prefix))
        assert target.location() == _new_path(tbl.location(), source_prefix, target_prefix)
        assert [entry.metadata_file for entry in target.metadata.metadata_log] == [
            _new_path(entry.metadata_file, source_prefix, target_prefix) for entry in tbl.metadata.metadata_log
        ]
        for snapshot in tbl.snapshots():
            target_snapshot = target.snapshot_by_id(snapshot.snapshot_id)
            assert target_snapshot is not None
            for manifest in target_snapshot.manifests(target.io):
                assert manifest.manifest_path.startswith(target_prefix)
                assert manifest.manifest_length == os.path.getsize(manifest.manifest_path)
                for entry in manifest.fetch_manifest_entry(target.io, discard_deleted=False):
                    assert entry.data_file.file_path.startswith(target_prefix)
            assert target.scan(snapshot_id=snapshot.snapshot_id).to_arrow().sort_by("id") == tbl.scan(
                snapshot_id=snapshot.snapshot_id
            ).to_arrow().sort_by("id")


def test_rewrite_table_path_incremental(catalog: InMemoryCatalog, source_prefix: str, target_prefix: str) -> None:
    for format_version in (1, 2):
        tbl = _create_table(catalog, format_version)
        tbl.append(pa.Table.from_pylist([{"id": 1, "name": "a"}], schema=ARROW_SCHEMA))
        first = tbl.maintenance.rewrite_table_path(source_prefix, target_prefix)
        assert first.file_list_location is not None
        first_pairs = _copy_files(first.file_list_location)

        tbl.append(pa.Table.from_pylist([{"id": 2, "name": "b"}], schema=ARROW_SCHEMA))
        second = tbl.maintenance.rewrite_table_path(source_prefix, target_prefix, start_version=first.latest_version)
        assert second.file_list_location is not None
        second_pairs = _copy_files(second.file_list_location)

        first_data_files = {source for source, _ in first_pairs if source.endswith(".parquet")}
        second_data_files = {source for source, _ in second_pairs if source.endswith(".parquet")}
        assert not first_data_files & second_data_files
        assert {task.file.file_path for task in tbl.scan().plan_files()} == first_data_files | second_data_files
        assert second.rewritten_manifest_file_paths_count == 1

        target = StaticTable.from_metadata(_new_path(tbl.metadata_location, source_prefix, target_prefix))
        assert target.scan().to_arrow().sort_by("id") == tbl.scan().to_arrow().sort_by("id")

        unchanged = tbl.maintenance.rewrite_table_path(source_prefix, target_prefix, start_version=second.latest_version)
        assert unchanged.file_list_location is not None
        assert Path(unchanged.file_list_location).read_text() == ""


def test_rewrite_table_path_statistics_files(catalog: InMemoryCatalog, source_prefix: str, target_prefix: str) -> None:
    tbl = _create_table(catalog)
    tbl.append(pa.Table.from_pylist([{"id": 1, "name": "a"}], schema=ARROW_SCHEMA))
    snapshot_id = tbl.metadata.current_snapshot_id
    assert snapshot_id is not None
    stats_path = f"{tbl.location()}/metadata/stats.puffin"
    partition_stats_path = f"{tbl.location()}/metadata/partition-stats.parquet"
    for path in (stats_path, partition_stats_path):
        Path(path).write_bytes(b"stats")
    with tbl.update_statistics() as update:
        update.set_statistics(
            StatisticsFile(
                snapshot_id=snapshot_id,
                statistics_path=stats_path,
                file_size_in_bytes=5,
                file_footer_size_in_bytes=1,
                blob_metadata=[],
            )
        )
    with tbl.update_partition_statistics() as update:
        update.set_partition_statistics(snapshot_id=snapshot_id, statistics_path=partition_stats_path, file_size_in_bytes=5)

    first = tbl.maintenance.rewrite_table_path(source_prefix, target_prefix)
    assert first.file_list_location is not None
    pairs = set(_copy_files(first.file_list_location))
    target_stats_path = _new_path(stats_path, source_prefix, target_prefix)
    target_partition_stats_path = _new_path(partition_stats_path, source_prefix, target_prefix)
    assert {(stats_path, target_stats_path), (partition_stats_path, target_partition_stats_path)} <= pairs

    target = StaticTable.from_metadata(_new_path(tbl.metadata_location, source_prefix, target_prefix))
    assert [stats.statistics_path for stats in target.metadata.statistics] == [target_stats_path]
    assert [stats.statistics_path for stats in target.metadata.partition_statistics] == [target_partition_stats_path]

    # Statistics files copied by the first run are not copied again
    tbl.append(pa.Table.from_pylist([{"id": 2, "name": "b"}], schema=ARROW_SCHEMA))
    second = tbl.maintenance.rewrite_table_path(source_prefix, target_prefix, start_version=first.latest_version)
    assert second.file_list_location is not None
    assert not {stats_path, partition_stats_path} & {source for source, _ in _copy_files(second.file_list_location)}


def test_rewrite_table_path_end_version_and_staging_location(
    catalog: InMemoryCatalog, source_prefix: str, tmp_path: Path
) -> None:
    tbl = _create_table(catalog)
    tbl.append(pa.Table.from_pylist([{"id": 1, "name": "a"}], schema=ARROW_SCHEMA))
    end_version = os.path.basename(tbl.metadata_location)
    tbl.append(pa.Table.from_pylist([{"id": 2, "name": "b"}], schema=ARROW_SCHEMA))

    staging = (tmp_path / "staging").as_posix()
    result = tbl.maintenance.rewrite_table_path(
        source_prefix, "s3://bucket/warehouse", end_version=end_version, staging_location=staging, create_file_list=False
    )

    assert result.staging_location == f"{staging}/"
    assert result.latest_version == end_version
    assert result.file_list_location is None
    staged_versions = {path.name for path in (tmp_path / "staging" / "default" / "v2" / "metadata").glob("*.metadata.json")}
    assert staged_versions == {end_version} | {os.path.basename(entry.metadata_file) for entry in tbl.metadata.metadata_log[:-1]}


def test_rewrite_table_path_validation(catalog: InMemoryCatalog, source_prefix: str, tmp_path: Path) -> None:
    tbl = _create_table(catalog)

    with pytest.raises(ValueError, match=r"Source prefix\(''\) cannot be empty."):
        tbl.maintenance.rewrite_table_path("", "/target")
    with pytest.raises(ValueError, match=r"Target prefix\(''\) cannot be empty."):
        tbl.maintenance.rewrite_table_path(source_prefix, "")
    with pytest.raises(ValueError, match="Source prefix cannot be the same as target prefix"):
        tbl.maintenance.rewrite_table_path(source_prefix, source_prefix)
    with pytest.raises(ValueError, match=r"Cannot find provided version file unknown.metadata.json in metadata log."):
        tbl.maintenance.rewrite_table_path(source_prefix, "/target", start_version="unknown.metadata.json")
    with pytest.raises(ValueError, match="does not start with /elsewhere/"):
        tbl.maintenance.rewrite_table_path("/elsewhere", "/target", staging_location=(tmp_path / "staging").as_posix())


def _add_position_delete_snapshot(tbl: Table, delete_file: DataFile) -> None:
    parent = tbl.current_snapshot()
    assert parent is not None

    snapshot_id = parent.snapshot_id + 1
    sequence_number = tbl.metadata.next_sequence_number()
    with _write_delete_manifest(
        format_version=2,
        spec=tbl.spec(),
        schema=tbl.schema(),
        output_file=tbl.io.new_output(f"{tbl.location()}/metadata/delete-manifest.avro"),
        snapshot_id=snapshot_id,
        avro_compression="null",
    ) as writer:
        writer.add_entry(
            ManifestEntry.from_args(
                status=ManifestEntryStatus.ADDED,
                snapshot_id=snapshot_id,
                data_file=delete_file,
            )
        )
    manifest_list = f"{tbl.location()}/metadata/snap-{snapshot_id}.avro"
    with write_manifest_list(
        format_version=2,
        output_file=tbl.io.new_output(manifest_list),
        snapshot_id=snapshot_id,
        parent_snapshot_id=parent.snapshot_id,
        sequence_number=sequence_number,
        avro_compression="null",
    ) as list_writer:
        list_writer.add_manifests([*parent.manifests(tbl.io), writer.to_manifest_file()])

    snapshot = Snapshot(
        snapshot_id=snapshot_id,
        parent_snapshot_id=parent.snapshot_id,
        sequence_number=sequence_number,
        timestamp_ms=parent.timestamp_ms + 1,
        manifest_list=manifest_list,
        summary=Summary(Operation.DELETE),
        schema_id=tbl.schema().schema_id,
    )
    with tbl.transaction() as tx:
        tx._apply(
            (
                AddSnapshotUpdate(snapshot=snapshot),
                SetSnapshotRefUpdate(ref_name="main", type="branch", snapshot_id=snapshot_id),
            )
        )


def test_rewrite_table_path_position_deletes(catalog: InMemoryCatalog, source_prefix: str, target_prefix: str) -> None:
    for index, with_referenced_data_file in enumerate((False, True)):
        tbl = catalog.create_table(f"default.deletes_{index}", schema=ARROW_SCHEMA, properties={"format-version": "2"})
        tbl.append(pa.Table.from_pylist([{"id": 1, "name": "a"}, {"id": 2, "name": "b"}], schema=ARROW_SCHEMA))
        data_path = next(iter(tbl.scan().plan_files())).file.file_path
        delete_path = f"{tbl.location()}/data/delete.parquet"
        pq.write_table(pa.table({"file_path": [data_path], "pos": [0]}, POSITION_DELETE_ARROW_SCHEMA), delete_path)
        _add_position_delete_snapshot(
            tbl,
            DataFile.from_args(
                content=DataFileContent.POSITION_DELETES,
                file_path=delete_path,
                file_format=FileFormat.PARQUET,
                partition=Record(),
                record_count=1,
                file_size_in_bytes=os.path.getsize(delete_path),
                lower_bounds={2147483546: data_path.encode()},
                upper_bounds={2147483546: data_path.encode()},
                referenced_data_file=data_path if with_referenced_data_file else None,
            ),
        )
        expected = tbl.scan().to_arrow()
        assert expected["id"].to_pylist() == [2]

        result = tbl.maintenance.rewrite_table_path(source_prefix, target_prefix)

        assert result.rewritten_delete_file_paths_count == 1
        assert result.file_list_location is not None
        _copy_files(result.file_list_location)
        # The copy must not read anything from the source
        shutil.rmtree(tbl.location())
        target = StaticTable.from_metadata(_new_path(tbl.metadata_location, source_prefix, target_prefix))
        assert target.scan().to_arrow() == expected
        (task,) = target.scan().plan_files()
        (delete_file,) = task.delete_files
        assert delete_file.file_path == _new_path(delete_path, source_prefix, target_prefix)
        assert delete_file.file_size_in_bytes == os.path.getsize(delete_file.file_path)
        if with_referenced_data_file:
            assert delete_file.referenced_data_file == _new_path(data_path, source_prefix, target_prefix)


def test_rewrite_table_path_unsupported_position_delete_format(
    catalog: InMemoryCatalog, source_prefix: str, tmp_path: Path
) -> None:
    tbl = _create_table(catalog)
    tbl.append(pa.Table.from_pylist([{"id": 1, "name": "a"}], schema=ARROW_SCHEMA))
    _add_position_delete_snapshot(
        tbl,
        DataFile.from_args(
            content=DataFileContent.POSITION_DELETES,
            file_path=f"{tbl.location()}/data/delete.orc",
            file_format=FileFormat.ORC,
            partition=Record(),
            record_count=1,
            file_size_in_bytes=10,
        ),
    )

    staging = tmp_path / "staging"
    with pytest.raises(NotImplementedError, match="Rewriting ORC position delete files is not supported"):
        tbl.maintenance.rewrite_table_path(source_prefix, "/target", staging_location=staging.as_posix())
    assert not staging.exists()


def test_rewrite_table_path_keeps_partition_of_dropped_column(
    catalog: InMemoryCatalog, source_prefix: str, target_prefix: str
) -> None:
    schema = Schema(NestedField(1, "id", LongType()), NestedField(2, "p", StringType()))
    spec = PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="p"))
    for format_version in (1, 2):
        tbl = catalog.create_table(
            f"default.dropped_{format_version}",
            schema=schema,
            partition_spec=spec,
            properties={"format-version": str(format_version)},
        )
        tbl.append(pa.Table.from_pylist([{"id": 1, "p": "a"}], schema=schema.as_arrow()))
        version = tbl.metadata_location
        with tbl.update_spec() as update_spec:
            update_spec.remove_field("p")
        with tbl.update_schema() as update_schema:
            update_schema.delete_column("p")
        expected = StaticTable.from_metadata(version).scan(row_filter=EqualTo("p", "a")).to_arrow()
        assert expected.num_rows == 1

        result = tbl.maintenance.rewrite_table_path(source_prefix, target_prefix)

        assert result.file_list_location is not None
        _copy_files(result.file_list_location)
        target = StaticTable.from_metadata(_new_path(version, source_prefix, target_prefix))
        assert target.scan(row_filter=EqualTo("p", "a")).to_arrow() == expected


def test_rewrite_table_path_snapshot_expired_in_range(catalog: InMemoryCatalog, source_prefix: str, target_prefix: str) -> None:
    for format_version in (1, 2):
        for deleted_manifest_list in (False, True):
            tbl = catalog.create_table(
                f"default.expired_{format_version}_{deleted_manifest_list}",
                schema=ARROW_SCHEMA,
                properties={"format-version": str(format_version)},
            )
            tbl.append(pa.Table.from_pylist([{"id": 1, "name": "a"}], schema=ARROW_SCHEMA))
            first = tbl.maintenance.rewrite_table_path(source_prefix, target_prefix)
            assert first.file_list_location is not None
            _copy_files(first.file_list_location)

            tbl.append(pa.Table.from_pylist([{"id": 2, "name": "b"}], schema=ARROW_SCHEMA))
            expired = tbl.current_snapshot()
            assert expired is not None
            version = tbl.metadata_location
            tbl.append(pa.Table.from_pylist([{"id": 3, "name": "c"}], schema=ARROW_SCHEMA))
            tbl.maintenance.expire_snapshots().by_id(expired.snapshot_id).commit()
            if deleted_manifest_list:
                os.remove(expired.manifest_list)

            result = tbl.maintenance.rewrite_table_path(source_prefix, target_prefix, start_version=first.latest_version)

            assert result.file_list_location is not None
            targets = {target for _, target in _copy_files(result.file_list_location)}
            expired_target = _new_path(expired.manifest_list, source_prefix, target_prefix)
            if deleted_manifest_list:
                assert expired_target not in targets
            else:
                assert expired_target in targets
                target = StaticTable.from_metadata(_new_path(version, source_prefix, target_prefix))
                assert target.scan().to_arrow() == StaticTable.from_metadata(version).scan().to_arrow()


def test_rewrite_table_path_keeps_format_version_of_files(
    catalog: InMemoryCatalog, source_prefix: str, target_prefix: str
) -> None:
    def format_version(tbl: Table, path: str) -> str:
        with AvroFile[Record](tbl.io.new_input(path)) as avro_file:
            return avro_file.header.meta["format-version"]

    tbl = _create_table(catalog, format_version=1)
    tbl.append(pa.Table.from_pylist([{"id": 1, "name": "a"}], schema=ARROW_SCHEMA))
    v1_snapshot = tbl.current_snapshot()
    assert v1_snapshot is not None
    v1_version = tbl.metadata_location
    tbl.transaction().upgrade_table_version(format_version=2).commit_transaction()
    tbl.append(pa.Table.from_pylist([{"id": 2, "name": "b"}], schema=ARROW_SCHEMA))
    v2_snapshot = tbl.current_snapshot()
    assert v2_snapshot is not None

    result = tbl.maintenance.rewrite_table_path(source_prefix, target_prefix)

    assert result.file_list_location is not None
    _copy_files(result.file_list_location)
    target = StaticTable.from_metadata(_new_path(tbl.metadata_location, source_prefix, target_prefix))
    for snapshot in (v1_snapshot, v2_snapshot):
        target_snapshot = target.snapshot_by_id(snapshot.snapshot_id)
        assert target_snapshot is not None
        assert format_version(target, target_snapshot.manifest_list) == format_version(tbl, snapshot.manifest_list)
        for source_manifest, target_manifest in zip(
            snapshot.manifests(tbl.io), target_snapshot.manifests(target.io), strict=True
        ):
            assert format_version(target, target_manifest.manifest_path) == format_version(tbl, source_manifest.manifest_path)
    v1_target = StaticTable.from_metadata(_new_path(v1_version, source_prefix, target_prefix))
    assert v1_target.scan().to_arrow() == StaticTable.from_metadata(v1_version).scan().to_arrow()
