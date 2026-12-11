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

import logging
import threading
import uuid
from collections.abc import Callable, Generator
from concurrent.futures import Future, ThreadPoolExecutor
from pathlib import PosixPath
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pyiceberg.conversions import to_bytes
from pyiceberg.io import FileIO, InputFile, OutputFile
from pyiceberg.manifest import DataFile, DataFileContent, FileFormat
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table.inspect import InspectTable, _readable_bound
from pyiceberg.table.snapshots import Snapshot
from pyiceberg.transforms import IdentityTransform
from pyiceberg.typedef import Record
from pyiceberg.types import (
    DoubleType,
    FloatType,
    IntegerType,
    ListType,
    LongType,
    MapType,
    NestedField,
    PrimitiveType,
    StringType,
    UUIDType,
)
from pyiceberg.utils.concurrent import ExecutorFactory
from tests.catalog.test_base import InMemoryCatalog


def test_readable_bound_with_empty_bytes() -> None:
    assert _readable_bound(StringType(), to_bytes(StringType(), "")) == ""


def test_readable_bound_without_bound() -> None:
    assert _readable_bound(StringType(), None) is None


@pytest.fixture
def catalog(tmp_path: PosixPath) -> Generator[InMemoryCatalog, None, None]:
    cat = InMemoryCatalog("test.in_memory.catalog", warehouse=tmp_path.absolute().as_posix())
    cat.create_namespace("default")
    yield cat
    cat.close()


def test_inspect_entries_and_files_render_empty_string_bound(catalog: InMemoryCatalog) -> None:
    schema = Schema(NestedField(1, "s", StringType(), required=False))
    tbl = catalog.create_table("default.empty_string_bound", schema)
    tbl.append(pa.table({"s": [""]}, schema=pa.schema([pa.field("s", pa.large_string(), nullable=True)])))

    entries_metrics = tbl.inspect.entries().to_pydict()["readable_metrics"][0]["s"]
    assert entries_metrics["lower_bound"] == ""
    assert entries_metrics["upper_bound"] == ""

    files_metrics = tbl.inspect.files().to_pydict()["readable_metrics"][0]["s"]
    assert files_metrics["lower_bound"] == ""
    assert files_metrics["upper_bound"] == ""


def test_inspect_entries_and_files_render_null_bound(catalog: InMemoryCatalog) -> None:
    schema = Schema(NestedField(1, "s", StringType(), required=False))
    tbl = catalog.create_table("default.null_bound", schema)
    tbl.append(pa.table({"s": [None]}, schema=pa.schema([pa.field("s", pa.large_string(), nullable=True)])))

    entries_metrics = tbl.inspect.entries().to_pydict()["readable_metrics"][0]["s"]
    assert entries_metrics["lower_bound"] is None
    assert entries_metrics["upper_bound"] is None

    files_metrics = tbl.inspect.files().to_pydict()["readable_metrics"][0]["s"]
    assert files_metrics["lower_bound"] is None
    assert files_metrics["upper_bound"] is None


def test_inspect_entries_and_files_with_data_file_without_metrics(catalog: InMemoryCatalog) -> None:
    # column_sizes and the other metric maps are optional in a data file
    schema = Schema(NestedField(1, "x", LongType(), required=False))
    tbl = catalog.create_table("default.no_metrics", schema)
    data_file = DataFile.from_args(
        content=DataFileContent.DATA,
        file_path=f"{tbl.location()}/data/a.parquet",
        file_format=FileFormat.PARQUET,
        partition=Record(),
        record_count=1,
        file_size_in_bytes=1,
        spec_id=tbl.metadata.default_spec_id,
    )
    with tbl.transaction() as tx, tx.update_snapshot().fast_append() as fast_append:
        fast_append.append_data_file(data_file)

    entries = tbl.inspect.entries().to_pylist()
    assert len(entries) == 1
    for metric in ("column_sizes", "value_counts", "null_value_counts", "nan_value_counts"):
        assert entries[0]["data_file"][metric] == []
    assert entries[0]["readable_metrics"]["x"]["column_size"] is None

    files = tbl.inspect.files().to_pylist()
    assert len(files) == 1
    assert files[0]["column_sizes"] is None


def test_inspect_snapshots_operation_is_null_without_summary(catalog: InMemoryCatalog) -> None:
    schema = Schema(NestedField(1, "x", LongType(), required=False))
    tbl = catalog.create_table("default.snapshot_without_summary", schema)
    tbl.append(pa.table({"x": [1]}, schema=pa.schema([pa.field("x", pa.int64())])))
    assert tbl.inspect.snapshots().column("operation").to_pylist() == ["append"]

    # The summary is optional in v1, so a snapshot without one has no operation
    snapshot = tbl.metadata.snapshots[0].model_copy(update={"summary": None})
    tbl.metadata = tbl.metadata.model_copy(update={"snapshots": [snapshot]})

    snapshots = tbl.inspect.snapshots()
    assert snapshots.column("operation").to_pylist() == [None]
    assert snapshots.column("summary").to_pylist() == [None]


@pytest.mark.parametrize("method", ["files", "data_files", "delete_files", "all_files", "all_data_files", "all_delete_files"])
def test_inspect_files_of_snapshot_without_manifests(catalog: InMemoryCatalog, method: str) -> None:
    tbl = catalog.create_table("default.no_manifests", Schema(NestedField(1, "x", LongType(), required=False)))
    tbl.append(pa.table({"x": pa.array([], pa.int64())}))

    assert getattr(tbl.inspect, method)() == tbl.inspect._get_files_schema().empty_table()


def test_inspect_all_files_keeps_history_when_current_snapshot_has_no_manifests(catalog: InMemoryCatalog) -> None:
    tbl = catalog.create_table("default.overwritten_with_empty", Schema(NestedField(1, "x", LongType(), required=False)))
    tbl.append(pa.table({"x": pa.array([1], pa.int64())}))
    tbl.overwrite(pa.table({"x": pa.array([], pa.int64())}))

    assert tbl.inspect.files().num_rows == 0
    assert tbl.inspect.all_files().num_rows == 1


@pytest.mark.parametrize("newest_first", [False, True])
def test_partitions_last_updated_uses_latest_snapshot_regardless_of_order(newest_first: bool) -> None:
    # Manifest entries are visited in manifest order, which is not chronological, so the
    # `partitions` metadata table must keep the snapshot with the highest commit timestamp
    # per partition regardless of the order in which the entries are aggregated.
    older = Snapshot(snapshot_id=6446744073709551000, timestamp_ms=1000, manifest_list="file:///dev/null")
    newer = Snapshot(snapshot_id=8446744073709551111, timestamp_ms=5000, manifest_list="file:///dev/null")

    data_file = DataFile.from_args(content=DataFileContent.DATA, record_count=1, file_size_in_bytes=1, partition=Record("a"))
    data_file.spec_id = 0

    inspect = InspectTable.__new__(InspectTable)
    partitions_map: dict[tuple[int, Any], Any] = {}
    for snapshot in [newer, older] if newest_first else [older, newer]:
        inspect._update_partitions_map_from_manifest_entry(partitions_map, data_file, {"part": "a"}, snapshot)

    (partition_row,) = partitions_map.values()
    assert partition_row["last_updated_at"] == newer.timestamp_ms
    assert partition_row["last_updated_snapshot_id"] == newer.snapshot_id


def test_inspect_manifests_preserves_empty_string_bounds(catalog: InMemoryCatalog) -> None:
    schema = Schema(NestedField(1, "s", StringType()))
    spec = PartitionSpec(PartitionField(1, 1000, IdentityTransform(), "s"))
    tbl = catalog.create_table("default.empty_string_partition", schema, partition_spec=spec)
    tbl.append(pa.table({"s": [""]}, schema=pa.schema([pa.field("s", pa.large_string())])))

    partition_summary = tbl.inspect.manifests().to_pydict()["partition_summaries"][0][0]
    assert partition_summary["lower_bound"] == ""
    assert partition_summary["upper_bound"] == ""


def test_inspect_files_and_entries_render_uuid_bounds(catalog: InMemoryCatalog) -> None:
    schema = Schema(NestedField(1, "u", UUIDType(), required=False))
    tbl = catalog.create_table("default.uuid_bounds", schema)
    value = uuid.UUID(int=1)
    tbl.append(pa.table({"u": pa.array([value.bytes], pa.uuid())}))

    entries = tbl.inspect.entries()
    assert entries.schema.field("readable_metrics").type.field("u").type.field("lower_bound").type == pa.uuid()
    entries_metrics = entries.to_pydict()["readable_metrics"][0]["u"]
    assert entries_metrics["lower_bound"] == value
    assert entries_metrics["upper_bound"] == value

    for files_table in [tbl.inspect.files(), tbl.inspect.data_files(), tbl.inspect.all_files(), tbl.inspect.all_data_files()]:
        files_metrics = files_table.to_pydict()["readable_metrics"][0]["u"]
        assert files_metrics["lower_bound"] == value
        assert files_metrics["upper_bound"] == value

    assert tbl.inspect.delete_files().num_rows == 0
    assert tbl.inspect.all_delete_files().num_rows == 0


def test_inspect_files_of_empty_table_with_uuid_column(catalog: InMemoryCatalog) -> None:
    tbl = catalog.create_table("default.empty_uuid", Schema(NestedField(1, "u", UUIDType(), required=False)))

    assert tbl.inspect.files().num_rows == 0
    assert tbl.inspect.all_files().num_rows == 0

    # A snapshot without manifests
    tbl.append(pa.table({"u": pa.array([], pa.uuid())}))
    assert tbl.inspect.files().num_rows == 0
    assert tbl.inspect.all_files().num_rows == 0


def test_inspect_entries_and_partitions_with_uuid_on_table_without_snapshots(catalog: InMemoryCatalog) -> None:
    schema = Schema(NestedField(1, "u", UUIDType(), required=False))
    spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="u"))
    tbl = catalog.create_table("default.uuid_no_snapshots", schema, partition_spec=spec)

    entries = tbl.inspect.entries()
    partitions = tbl.inspect.partitions()
    assert entries.num_rows == 0
    assert partitions.num_rows == 0

    tbl.append(pa.table({"u": pa.array([uuid.UUID(int=1).bytes], pa.uuid())}))
    assert entries.schema == tbl.inspect.entries().schema
    assert partitions.schema == tbl.inspect.partitions().schema


def test_inspect_files_and_entries_with_uuid_in_list_and_map(catalog: InMemoryCatalog) -> None:
    schema = Schema(
        NestedField(1, "l", ListType(2, UUIDType(), element_required=False), required=False),
        NestedField(3, "m", MapType(4, StringType(), 5, UUIDType(), value_required=False), required=False),
    )
    tbl = catalog.create_table("default.uuid_list_map", schema)
    uuids = pa.array([uuid.UUID(int=3).bytes], pa.uuid())
    lists = pa.LargeListArray.from_arrays([0, 1], uuids)
    maps = pa.MapArray.from_arrays([0, 1], pa.array(["k"]), uuids)
    tbl.append(pa.table({"l": lists, "m": maps}))

    for metadata_table in [tbl.inspect.entries(), tbl.inspect.files(), tbl.inspect.all_files()]:
        readable_metrics_type = metadata_table.schema.field("readable_metrics").type
        assert readable_metrics_type.field("l.element").type.field("lower_bound").type == pa.uuid()
        assert readable_metrics_type.field("m.value").type.field("lower_bound").type == pa.uuid()
        # Bounds are not kept for fields in a list or map
        readable_metrics = metadata_table.to_pydict()["readable_metrics"][0]
        assert readable_metrics["l.element"]["lower_bound"] is None
        assert readable_metrics["m.value"]["upper_bound"] is None


def test_inspect_files_and_entries_readable_metrics_of_nested_columns(catalog: InMemoryCatalog) -> None:
    df = pa.table(
        {
            "id": pa.array([1, 2], pa.int64()),
            "location": pa.array(
                [{"lat": 1.5, "lon": 2.5}, {"lat": 3.5, "lon": 4.5}], pa.struct([("lat", pa.float64()), ("lon", pa.float64())])
            ),
            "tags": pa.array([["a", "b"], ["c"]], pa.large_list(pa.large_string())),
            "props": pa.array([[("k1", 10)], [("k2", 20)]], pa.map_(pa.large_string(), pa.int64())),
        }
    )
    tbl = catalog.create_table("default.nested_readable_metrics", schema=df.schema)
    tbl.append(df)

    # Like Java, one entry per primitive leaf, keyed by its full name and sorted by name, with
    # (value_count, null_value_count, nan_value_count, lower_bound, upper_bound). List and map leaves have no bounds.
    expected = {
        "id": (2, 0, None, 1, 2),
        "location.lat": (2, 0, 0, 1.5, 3.5),
        "location.lon": (2, 0, 0, 2.5, 4.5),
        "props.key": (2, 0, None, None, None),
        "props.value": (2, 0, None, None, None),
        "tags.element": (3, 0, None, None, None),
    }
    field_ids = {name: tbl.schema().find_field(name).field_id for name in expected}
    for metadata_table in [tbl.inspect.entries(), tbl.inspect.files(), tbl.inspect.all_files()]:
        row = metadata_table.to_pylist()[0]
        # entries() nests the file columns in data_file
        column_sizes = dict(row.get("data_file", row)["column_sizes"])
        readable_metrics = row["readable_metrics"]
        assert list(readable_metrics) == list(expected)
        for name, (value_count, null_value_count, nan_value_count, lower_bound, upper_bound) in expected.items():
            assert readable_metrics[name] == {
                "column_size": column_sizes[field_ids[name]],
                "value_count": value_count,
                "null_value_count": null_value_count,
                "nan_value_count": nan_value_count,
                "lower_bound": lower_bound,
                "upper_bound": upper_bound,
            }, name


def test_from_pylist_casts_uuid_inside_plain_and_fixed_size_lists() -> None:
    from pyiceberg.table.inspect import _from_pylist

    # PyIceberg schemas only produce large_list, but a hand-built schema with the other list kinds must work too
    schema = pa.schema([pa.field("l", pa.list_(pa.uuid())), pa.field("f", pa.list_(pa.uuid(), 1))])
    value = uuid.UUID(int=4)
    table = _from_pylist([{"l": [value.bytes], "f": [value.bytes]}], schema)
    assert table.schema == schema
    assert table.to_pydict() == {"l": [[value]], "f": [[value]]}


def test_inspect_partitions_and_files_render_uuid_partition(catalog: InMemoryCatalog, tmp_path: PosixPath) -> None:
    schema = Schema(NestedField(1, "u", UUIDType(), required=False))
    spec = PartitionSpec(PartitionField(1, 1000, IdentityTransform(), "u"))
    tbl = catalog.create_table("default.uuid_partition", schema, partition_spec=spec)
    value = uuid.UUID(int=2)
    data_file = f"{tmp_path}/uuid-partition.parquet"
    pq.write_table(pa.table({"u": pa.array([value.bytes], pa.uuid())}), data_file)
    tbl.add_files([data_file])

    partitions = tbl.inspect.partitions()
    assert partitions.schema.field("partition").type.field("u").type == pa.uuid()
    assert partitions.to_pydict()["partition"] == [{"u": value}]
    assert tbl.inspect.files().to_pydict()["partition"] == [{"u": value}]
    assert tbl.inspect.entries().to_pydict()["data_file"][0]["partition"] == {"u": value}


def test_inspect_bounds_after_type_promotion(catalog: InMemoryCatalog) -> None:
    # Promotion does not rewrite existing files, so their bounds keep the narrower 4-byte encoding
    # while the current schema type is the 8-byte one.
    cases: list[tuple[str, PrimitiveType, PrimitiveType, pa.DataType, list[float]]] = [
        ("int_to_long", IntegerType(), LongType(), pa.int32(), [1, 2]),
        ("float_to_double", FloatType(), DoubleType(), pa.float32(), [1.5, 2.5]),
    ]
    for name, file_type, promoted_type, arrow_type, values in cases:
        schema = Schema(NestedField(1, "v", file_type, required=False))
        spec = PartitionSpec(PartitionField(1, 1000, IdentityTransform(), "v"))
        tbl = catalog.create_table(f"default.{name}", schema, partition_spec=spec)
        tbl.append(pa.table({"v": values}, schema=pa.schema([pa.field("v", arrow_type, nullable=True)])))

        with tbl.update_schema() as update:
            update.update_column("v", field_type=promoted_type)

        for files_table in [
            tbl.inspect.entries(),
            tbl.inspect.files(),
            tbl.inspect.data_files(),
            tbl.inspect.all_files(),
            tbl.inspect.all_data_files(),
        ]:
            metrics = [m["v"] for m in files_table.to_pydict()["readable_metrics"]]
            assert sorted(m["lower_bound"] for m in metrics) == values, name
            assert sorted(m["upper_bound"] for m in metrics) == values, name

        partition_summaries = tbl.inspect.manifests().to_pydict()["partition_summaries"][0]
        assert partition_summaries[0]["lower_bound"] == str(values[0]), name
        assert partition_summaries[0]["upper_bound"] == str(values[-1]), name


def test_inspect_partitions_and_files_after_rename_field(catalog: InMemoryCatalog) -> None:
    schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "p", StringType(), required=False),
    )
    spec = PartitionSpec(PartitionField(2, 1000, IdentityTransform(), "p"))
    tbl = catalog.create_table("default.renamed_partition_col", schema, partition_spec=spec)
    tbl.append(pa.table({"id": [1, 2], "p": ["a", "b"]}))

    with tbl.update_spec() as spec_update:
        spec_update.rename_field("p", "p_renamed")
    tbl.append(pa.table({"id": [3], "p": ["c"]}))

    partitions = tbl.inspect.partitions().to_pydict()
    assert sorted(part["p_renamed"] for part in partitions["partition"]) == ["a", "b", "c"]
    assert set(partitions["spec_id"]) == {0, 1}

    for files_table in [
        tbl.inspect.files(),
        tbl.inspect.data_files(),
        tbl.inspect.all_files(),
        tbl.inspect.all_data_files(),
    ]:
        assert sorted(part["p_renamed"] for part in files_table.to_pydict()["partition"]) == ["a", "b", "c"]

    entries = tbl.inspect.entries().to_pydict()
    assert sorted(df["partition"]["p_renamed"] for df in entries["data_file"]) == ["a", "b", "c"]


@pytest.mark.parametrize("column", ["country", "population"])  # with the same type as region, and with another one
def test_inspect_after_reusing_partition_field_name(catalog: InMemoryCatalog, column: str) -> None:
    data = pa.table({"region": ["south"], "country": ["br"], "population": pa.array([203], pa.int32())})
    tbl = catalog.create_table("default.reused_partition_field_name", data.schema)
    with tbl.update_spec() as update:
        update.add_field("region", IdentityTransform(), "place")
    tbl.append(data)
    with tbl.update_spec() as update:
        update.remove_field("place")
        update.add_field(column, IdentityTransform(), "place")
    tbl.append(data)

    expected = [{"place_1000": "south", "place": None}, {"place_1000": None, "place": data[column][0].as_py()}]
    for partitions in (
        tbl.inspect.files()["partition"].to_pylist(),
        tbl.inspect.all_files()["partition"].to_pylist(),
        tbl.inspect.partitions()["partition"].to_pylist(),
        [data_file["partition"] for data_file in tbl.inspect.entries()["data_file"].to_pylist()],
    ):
        assert sorted(partitions, key=lambda partition: partition["place"] is not None) == expected


@pytest.mark.parametrize("field_type, arrow_type", [(FloatType(), pa.float32()), (DoubleType(), pa.float64())])
def test_inspect_partitions_groups_float_partition_values(
    catalog: InMemoryCatalog, field_type: PrimitiveType, arrow_type: pa.DataType
) -> None:
    schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "f", field_type, required=False),
    )
    spec = PartitionSpec(PartitionField(2, 1000, IdentityTransform(), "f"))
    tbl = catalog.create_table("default.float_partitions", schema, partition_spec=spec)
    data = pa.table({"id": pa.array([1, 2, 3, 4], pa.int64()), "f": pa.array([float("nan"), -0.0, 0.0, 1.5], arrow_type)})
    tbl.append(data)
    tbl.append(data)

    # Like Java's PartitionsTable: NaN equals NaN, and -0.0 and 0.0 are different partitions
    partitions = tbl.inspect.partitions().to_pylist()
    assert len(partitions) == 4
    counts = {str(row["partition"]["f"]): (row["record_count"], row["file_count"]) for row in partitions}
    assert counts == {"nan": (2, 2), "-0.0": (2, 2), "0.0": (2, 2), "1.5": (2, 2)}


def test_inspect_files_after_v1_partition_field_readd(catalog: InMemoryCatalog) -> None:
    schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "p", StringType(), required=False),
    )
    spec = PartitionSpec(PartitionField(2, 1000, IdentityTransform(), "p"))
    tbl = catalog.create_table("default.v1_partition_readd", schema, partition_spec=spec, properties={"format-version": "1"})
    tbl.append(pa.table({"id": [1, 2], "p": ["a", "b"]}))

    with tbl.update_spec() as spec_update:
        spec_update.remove_field("p")
    with tbl.update_spec() as spec_update:
        spec_update.add_identity("p")

    # In v1, the voided field is renamed to p_1000 and the new identity field is assigned id 1001 with name p.
    # Pre-existing data files from spec 0 belong to field 1000 (p_1000), not the newly added field 1001 (p).
    for files_table in [tbl.inspect.files(), tbl.inspect.all_files()]:
        partitions = files_table.to_pydict()["partition"]
        assert sorted(part["p_1000"] for part in partitions) == ["a", "b"]
        assert all(part["p"] is None for part in partitions)

    entries = tbl.inspect.entries().to_pydict()
    entry_partitions = [df["partition"] for df in entries["data_file"]]
    assert sorted(part["p_1000"] for part in entry_partitions) == ["a", "b"]
    assert all(part["p"] is None for part in entry_partitions)


def test_inspect_after_dropping_old_partition_column(catalog: InMemoryCatalog) -> None:
    schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "p", StringType(), required=False),
        NestedField(3, "q", StringType(), required=False),
    )
    spec = PartitionSpec(PartitionField(2, 1000, IdentityTransform(), "p"))
    tbl = catalog.create_table("default.dropped_partition_col", schema, partition_spec=spec)
    tbl.append(pa.table({"id": [1, 2], "p": ["a", "b"], "q": ["x", "y"]}))

    with tbl.update_spec() as spec_update:
        spec_update.remove_field("p")
    with tbl.update_schema() as schema_update:
        schema_update.delete_column("p")

    assert tbl.inspect.partitions().to_pydict()["partition"] == [{"p": "a"}, {"p": "b"}]
    for table_view in [
        tbl.inspect.entries(),
        tbl.inspect.files(),
        tbl.inspect.data_files(),
        tbl.inspect.all_files(),
        tbl.inspect.all_data_files(),
    ]:
        assert table_view.num_rows == 2
    assert tbl.inspect.delete_files().num_rows == 0
    assert tbl.inspect.all_delete_files().num_rows == 0

    for manifest_table in [tbl.inspect.manifests(), tbl.inspect.all_manifests()]:
        assert manifest_table.to_pydict()["partition_summaries"][0] == [
            {"contains_null": False, "contains_nan": False, "lower_bound": "a", "upper_bound": "b"}
        ]

    # Appending under an unpartitioned spec and a newly evolved partition column also stays readable
    tbl.append(pa.table({"id": [3], "q": ["z"]}))
    with tbl.update_spec() as spec_update:
        spec_update.add_identity("q")
    tbl.append(pa.table({"id": [4], "q": ["w"]}))

    assert sorted(
        [(row["p"], row["q"]) for row in tbl.inspect.partitions().to_pydict()["partition"]],
        key=lambda item: (item[0] or "", item[1] or ""),
    ) == [(None, None), (None, "w"), ("a", None), ("b", None)]
    assert tbl.inspect.entries().num_rows == 4
    assert tbl.inspect.files().num_rows == 4
    assert tbl.inspect.all_files().num_rows == 4


def test_inspect_after_promoting_then_dropping_partition_column(catalog: InMemoryCatalog) -> None:
    schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "v", IntegerType(), required=False),
    )
    spec = PartitionSpec(PartitionField(2, 1000, IdentityTransform(), "v"))
    tbl = catalog.create_table("default.promoted_then_dropped", schema, partition_spec=spec)
    tbl.append(pa.table({"id": pa.array([1, 2], pa.int64()), "v": pa.array([10, 20], pa.int32())}))

    with tbl.update_schema() as schema_update:
        schema_update.update_column("v", field_type=LongType())
    with tbl.update_spec() as spec_update:
        spec_update.remove_field("v")
    with tbl.update_schema() as schema_update:
        schema_update.delete_column("v")

    assert sorted(row["v"] for row in tbl.inspect.partitions().to_pydict()["partition"]) == [10, 20]
    assert tbl.inspect.manifests().to_pydict()["partition_summaries"][0] == [
        {"contains_null": False, "contains_nan": False, "lower_bound": "10", "upper_bound": "20"}
    ]


@pytest.mark.parametrize("method", ["files", "data_files", "delete_files"])
def test_inspect_files_with_snapshot_id_zero_on_table_without_snapshots(catalog: InMemoryCatalog, method: str) -> None:
    tbl = catalog.create_table("default.no_snapshots", Schema(NestedField(1, "x", LongType(), required=False)))

    assert getattr(tbl.inspect, method)().num_rows == 0
    with pytest.raises(ValueError, match="Cannot find snapshot with ID 0"):
        getattr(tbl.inspect, method)(snapshot_id=0)


def test_inspect_entries_and_partitions_on_table_without_snapshots(catalog: InMemoryCatalog) -> None:
    tbl = catalog.create_table(
        "default.entries_partitions_no_snapshots",
        Schema(NestedField(1, "x", LongType(), required=False)),
        partition_spec=PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="x")),
    )

    entries = tbl.inspect.entries()
    assert entries.num_rows == 0
    assert entries.column_names == [
        "status",
        "snapshot_id",
        "sequence_number",
        "file_sequence_number",
        "data_file",
        "readable_metrics",
    ]

    partitions = tbl.inspect.partitions()
    assert partitions.num_rows == 0
    assert partitions.column_names == [
        "partition",
        "spec_id",
        "record_count",
        "file_count",
        "total_data_file_size_in_bytes",
        "position_delete_record_count",
        "position_delete_file_count",
        "equality_delete_record_count",
        "equality_delete_file_count",
        "last_updated_at",
        "last_updated_snapshot_id",
    ]

    tbl.append(pa.table({"x": pa.array([1], pa.int64())}))
    partitions_after_append = tbl.inspect.partitions()
    assert partitions_after_append.num_rows == 1
    assert partitions.schema.equals(partitions_after_append.schema)

    unpartitioned_tbl = catalog.create_table(
        "default.unpartitioned_no_snapshots", Schema(NestedField(1, "x", LongType(), required=False))
    )
    unpartitioned_partitions = unpartitioned_tbl.inspect.partitions()
    assert unpartitioned_partitions.num_rows == 0
    assert unpartitioned_partitions.column_names == [
        "record_count",
        "file_count",
        "total_data_file_size_in_bytes",
        "position_delete_record_count",
        "position_delete_file_count",
        "equality_delete_record_count",
        "equality_delete_file_count",
        "last_updated_at",
        "last_updated_snapshot_id",
    ]

    for method in ("entries", "partitions"):
        with pytest.raises(ValueError, match="Cannot find snapshot with ID 0"):
            getattr(tbl.inspect, method)(snapshot_id=0)


class _DelegatingFileIO(FileIO):
    """Delegating FileIO test double that records input reads and supports an optional hook."""

    def __init__(self, delegate: FileIO, on_new_input: Callable[[str], None] | None = None) -> None:
        super().__init__(delegate.properties)
        self._delegate = delegate
        self._on_new_input = on_new_input
        self.read_locations: list[str] = []

    def new_input(self, location: str) -> InputFile:
        self.read_locations.append(location)
        if self._on_new_input is not None:
            self._on_new_input(location)
        return self._delegate.new_input(location)

    def new_output(self, location: str) -> OutputFile:
        return self._delegate.new_output(location)

    def delete(self, location: str | InputFile | OutputFile) -> None:
        self._delegate.delete(location)


def test_inspect_metadata_log_entries_loads_properties_and_reuses_current_metadata(catalog: InMemoryCatalog) -> None:
    schema = Schema(NestedField(1, "id", LongType(), required=True))
    tbl = catalog.create_table("default.metadata_log_properties", schema, properties={"key1": "value1"})
    initial_properties = dict(tbl.metadata.properties)

    with tbl.transaction() as tx:
        tx.set_properties({"key2": "value2"})
    updated_properties = dict(tbl.metadata.properties)

    with tbl.transaction() as tx:
        tx.remove_properties("key1")
    final_properties = dict(tbl.metadata.properties)

    recording_io = _DelegatingFileIO(tbl.io)
    tbl.io = recording_io

    result = tbl.inspect.metadata_log_entries()

    assert result.column_names == [
        "timestamp",
        "file",
        "latest_snapshot_id",
        "latest_schema_id",
        "latest_sequence_number",
        "properties",
    ]
    assert result.schema.field("properties").type == pa.map_(pa.string(), pa.string())
    assert result.schema.field("properties").nullable is True

    rows = result.to_pylist()
    expected_files = [entry.metadata_file for entry in tbl.metadata.metadata_log] + [tbl.metadata_location]
    assert [row["file"] for row in rows] == expected_files
    assert [dict(row["properties"]) for row in rows] == [initial_properties, updated_properties, final_properties]
    assert sorted(recording_io.read_locations) == sorted(entry.metadata_file for entry in tbl.metadata.metadata_log)
    assert tbl.metadata_location not in recording_io.read_locations


def test_inspect_metadata_log_entries_missing_historical_file_returns_null(
    catalog: InMemoryCatalog, caplog: pytest.LogCaptureFixture
) -> None:
    schema = Schema(NestedField(1, "id", LongType(), required=True))
    tbl = catalog.create_table("default.metadata_log_missing_file", schema, properties={"key": "old"})
    with tbl.transaction() as tx:
        tx.set_properties({"key": "new"})

    previous_file = tbl.metadata.metadata_log[0].metadata_file
    tbl.io.delete(previous_file)

    with caplog.at_level(logging.WARNING, logger="pyiceberg.table.inspect"):
        rows = tbl.inspect.metadata_log_entries().to_pylist()

    assert len(rows) == 2
    assert rows[0]["file"] == previous_file
    assert rows[0]["properties"] is None
    assert rows[1]["file"] == tbl.metadata_location
    assert dict(rows[1]["properties"]) == tbl.metadata.properties
    assert any(previous_file in record.message for record in caplog.records)


def test_inspect_metadata_log_entries_propagates_read_failure(catalog: InMemoryCatalog) -> None:
    schema = Schema(NestedField(1, "id", LongType(), required=True))
    tbl = catalog.create_table("default.metadata_log_read_failure", schema, properties={"key": "old"})
    with tbl.transaction() as tx:
        tx.set_properties({"key": "new"})

    previous_file = tbl.metadata.metadata_log[0].metadata_file

    def fail_on_previous(location: str) -> None:
        if location == previous_file:
            raise PermissionError(f"Access denied: {location}")

    tbl.io = _DelegatingFileIO(tbl.io, on_new_input=fail_on_previous)

    with pytest.raises(PermissionError, match="Access denied"):
        tbl.inspect.metadata_log_entries()


def test_inspect_metadata_log_entries_preserves_order_with_out_of_order_parallel_reads(
    catalog: InMemoryCatalog, monkeypatch: pytest.MonkeyPatch
) -> None:
    schema = Schema(NestedField(1, "id", LongType(), required=True))
    tbl = catalog.create_table("default.metadata_log_parallel_order", schema, properties={"key": "v1"})
    v1_properties = dict(tbl.metadata.properties)

    with tbl.transaction() as tx:
        tx.set_properties({"key": "v2"})
    v2_properties = dict(tbl.metadata.properties)

    with tbl.transaction() as tx:
        tx.set_properties({"key": "v3"})
    v3_properties = dict(tbl.metadata.properties)

    assert len(tbl.metadata.metadata_log) == 2
    second_completed = threading.Event()
    submitted_tasks = 0

    class _OutOfOrderExecutor(ThreadPoolExecutor):
        def submit(self, fn: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Future[Any]:
            nonlocal submitted_tasks
            task_index = submitted_tasks
            submitted_tasks += 1

            def _run() -> Any:
                if task_index == 0:
                    assert second_completed.wait(timeout=10.0)
                try:
                    return fn(*args, **kwargs)
                finally:
                    if task_index == 1:
                        second_completed.set()

            return super().submit(_run)

    with _OutOfOrderExecutor(max_workers=2) as executor:
        monkeypatch.setattr(ExecutorFactory, "get_or_create", lambda: executor)
        rows = tbl.inspect.metadata_log_entries().to_pylist()

    assert submitted_tasks == 2
    assert [(row["file"], dict(row["properties"])) for row in rows] == [
        (tbl.metadata.metadata_log[0].metadata_file, v1_properties),
        (tbl.metadata.metadata_log[1].metadata_file, v2_properties),
        (tbl.metadata_location, v3_properties),
    ]


def test_inspect_metadata_log_entries_gzip_compressed_metadata(catalog: InMemoryCatalog) -> None:
    schema = Schema(NestedField(1, "id", LongType(), required=True))
    tbl = catalog.create_table(
        "default.metadata_log_gzip",
        schema,
        properties={"write.metadata.compression-codec": "gzip", "key": "v1"},
    )
    v1_properties = dict(tbl.metadata.properties)

    with tbl.transaction() as tx:
        tx.set_properties({"key": "v2"})
    v2_properties = dict(tbl.metadata.properties)

    assert tbl.metadata.metadata_log[0].metadata_file.endswith(".gz.metadata.json")

    rows = tbl.inspect.metadata_log_entries().to_pylist()
    assert [dict(row["properties"]) for row in rows] == [v1_properties, v2_properties]


def test_inspect_metadata_log_entries_skips_historical_reads_when_properties_not_selected(catalog: InMemoryCatalog) -> None:
    schema = Schema(NestedField(1, "id", LongType(), required=True))
    tbl = catalog.create_table("default.metadata_log_skip_properties", schema, properties={"key": "old"})
    with tbl.transaction() as tx:
        tx.set_properties({"key": "new"})

    recording_io = _DelegatingFileIO(tbl.io)
    tbl.io = recording_io

    expected_files = [tbl.metadata.metadata_log[0].metadata_file, tbl.metadata_location]

    file_only = tbl.inspect.metadata_log_entries(selected_fields=("file",))
    assert file_only.column_names == ["file"]
    assert file_only.column("file").to_pylist() == expected_files
    assert recording_io.read_locations == []

    # Returned columns follow canonical schema order regardless of selected_fields order
    ts_and_file = tbl.inspect.metadata_log_entries(selected_fields=("file", "timestamp"))
    assert ts_and_file.column_names == ["timestamp", "file"]
    assert ts_and_file.column("file").to_pylist() == expected_files
    assert recording_io.read_locations == []


def test_inspect_metadata_log_entries_selected_fields_case_sensitivity_and_unknown_column(catalog: InMemoryCatalog) -> None:
    schema = Schema(NestedField(1, "id", LongType(), required=True))
    tbl = catalog.create_table("default.metadata_log_selected_fields_case", schema, properties={"key": "old"})
    initial_properties = dict(tbl.metadata.properties)
    with tbl.transaction() as tx:
        tx.set_properties({"key": "new"})
    updated_properties = dict(tbl.metadata.properties)

    case_insensitive = tbl.inspect.metadata_log_entries(selected_fields=("FILE", "PROPERTIES"), case_sensitive=False)
    assert case_insensitive.column_names == ["file", "properties"]
    assert [dict(props) for props in case_insensitive.column("properties").to_pylist()] == [
        initial_properties,
        updated_properties,
    ]

    with pytest.raises(ValueError, match="Could not find column: 'FILE'"):
        tbl.inspect.metadata_log_entries(selected_fields=("FILE",), case_sensitive=True)

    with pytest.raises(ValueError, match="Could not find column: 'nonexistent'"):
        tbl.inspect.metadata_log_entries(selected_fields=("nonexistent",))


def test_inspect_manifests_by_snapshot_id(catalog: InMemoryCatalog) -> None:
    tbl = catalog.create_table("default.manifests_by_snapshot", Schema(NestedField(1, "x", LongType(), required=False)))

    tbl.append(pa.table({"x": [1]}))
    s1 = tbl.current_snapshot()
    assert s1 is not None

    tbl.append(pa.table({"x": [2]}))
    s2 = tbl.current_snapshot()
    assert s2 is not None

    current_manifests = tbl.inspect.manifests()
    assert current_manifests.num_rows == 2
    assert current_manifests.equals(tbl.inspect.manifests(snapshot_id=s2.snapshot_id))

    s1_manifests = tbl.inspect.manifests(snapshot_id=s1.snapshot_id)
    assert s1_manifests.num_rows == 1
    assert s1_manifests.to_pydict()["added_snapshot_id"] == [s1.snapshot_id]


def test_inspect_manifests_empty_and_missing_snapshot(catalog: InMemoryCatalog) -> None:
    tbl = catalog.create_table("default.manifests_missing_snapshot", Schema(NestedField(1, "x", LongType(), required=False)))

    empty_manifests = tbl.inspect.manifests()
    assert empty_manifests.num_rows == 0
    assert empty_manifests.schema == tbl.inspect._get_manifests_schema()

    for bad_id in (0, 999):
        with pytest.raises(ValueError, match=f"Cannot find snapshot with ID {bad_id}"):
            tbl.inspect.manifests(snapshot_id=bad_id)

    tbl.append(pa.table({"x": [1]}))
    for bad_id in (0, 999):
        with pytest.raises(ValueError, match=f"Cannot find snapshot with ID {bad_id}"):
            tbl.inspect.manifests(snapshot_id=bad_id)


def test_inspect_manifests_historical_snapshot_after_schema_and_spec_evolution(catalog: InMemoryCatalog) -> None:
    schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "p", StringType(), required=False),
        NestedField(3, "q", StringType(), required=False),
    )
    spec = PartitionSpec(PartitionField(2, 1000, IdentityTransform(), "p"))
    tbl = catalog.create_table("default.manifests_historical_evolution", schema, partition_spec=spec)

    tbl.append(pa.table({"id": [1, 2], "p": ["a", "b"], "q": ["x", "y"]}))
    s1 = tbl.current_snapshot()
    assert s1 is not None

    with tbl.update_spec() as spec_update:
        spec_update.rename_field("p", "p_renamed")
    tbl.append(pa.table({"id": [3], "p": ["c"], "q": ["z"]}))
    s2 = tbl.current_snapshot()
    assert s2 is not None

    with tbl.update_spec() as spec_update:
        spec_update.remove_field("p_renamed")
        spec_update.add_identity("q")
    with tbl.update_schema() as schema_update:
        schema_update.delete_column("p")
    with tbl.update_schema() as schema_update:
        schema_update.add_column("p", IntegerType())
    with tbl.update_spec() as spec_update:
        spec_update.add_identity("p")
    tbl.append(pa.table({"id": pa.array([4], pa.int64()), "q": ["w"], "p": pa.array([10], pa.int32())}))

    s1_manifests = tbl.inspect.manifests(snapshot_id=s1.snapshot_id).to_pydict()
    assert s1_manifests["added_snapshot_id"] == [s1.snapshot_id]
    assert s1_manifests["partition_summaries"] == [
        [{"contains_null": False, "contains_nan": False, "lower_bound": "a", "upper_bound": "b"}]
    ]

    s2_manifests = tbl.inspect.manifests(snapshot_id=s2.snapshot_id).to_pydict()
    assert len(s2_manifests["added_snapshot_id"]) == 2
    summaries_by_snapshot = dict(zip(s2_manifests["added_snapshot_id"], s2_manifests["partition_summaries"], strict=True))
    assert summaries_by_snapshot[s1.snapshot_id] == [
        {"contains_null": False, "contains_nan": False, "lower_bound": "a", "upper_bound": "b"}
    ]
    assert summaries_by_snapshot[s2.snapshot_id] == [
        {"contains_null": False, "contains_nan": False, "lower_bound": "c", "upper_bound": "c"}
    ]
