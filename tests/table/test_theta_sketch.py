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
import json
import struct
from collections.abc import Generator
from os import path
from pathlib import Path

import pyarrow as pa
import pytest
from pytest_mock import MockFixture

from pyiceberg.exceptions import NotInstalledError
from pyiceberg.schema import Schema
from pyiceberg.table.puffin import MAGIC_BYTES, PuffinFile
from pyiceberg.table.theta_sketch import ThetaSketchBuilder, theta_sketches_from_puffin_file
from pyiceberg.types import IntegerType, ListType, LongType, NestedField, StringType, StructType, TimestampType
from tests.catalog.test_base import InMemoryCatalog

pytest.importorskip("datasketches")

from datasketches import compact_theta_sketch, theta_union, update_theta_sketch  # noqa: E402


def _open_fixture(file: str) -> bytes:
    cur_dir = path.dirname(path.realpath(__file__))
    with open(f"{cur_dir}/puffin/v1/{file}", "rb") as f:
        return f.read()


def _make_sketch(values: list[int]) -> compact_theta_sketch:
    ts = update_theta_sketch()
    for v in values:
        ts.update(v)
    return ts.compact()


@pytest.fixture
def empty_sketch_bytes() -> bytes:
    return update_theta_sketch().compact().serialize()


@pytest.fixture
def three_value_sketch_bytes() -> bytes:
    return _make_sketch([1, 2, 3]).serialize()


THETA = "apache-datasketches-theta-v1"


def _build_puffin_file(blobs: list[tuple[bytes, list[int], str]]) -> bytes:
    # Puffin layout: magic(4) + blobs + footer_json + footer_size(4) + flags(4) + magic(4)
    # Blob offsets are file-absolute; first blob starts immediately after the 4-byte magic.
    payload = b""
    footer_blobs = []
    for blob_bytes, field_ids, blob_type in blobs:
        footer_blobs.append(
            {
                "type": blob_type,
                "snapshot-id": 1,
                "sequence-number": 1,
                "fields": field_ids,
                "offset": len(MAGIC_BYTES) + len(payload),
                "length": len(blob_bytes),
            }
        )
        payload += blob_bytes
    footer_json = json.dumps({"blobs": footer_blobs, "properties": {}}, separators=(",", ":")).encode("utf-8")
    footer_size_bytes = len(footer_json).to_bytes(4, byteorder="little")
    flags = b"\x00\x00\x00\x00"
    return MAGIC_BYTES + payload + footer_json + footer_size_bytes + flags + MAGIC_BYTES


def test_theta_sketches_from_puffin_file_single_field(three_value_sketch_bytes: bytes) -> None:
    puffin_file = PuffinFile(_build_puffin_file([(three_value_sketch_bytes, [5], THETA)]))

    sketches = theta_sketches_from_puffin_file(puffin_file)

    assert list(sketches) == [5]
    assert sketches[5].get_estimate() == pytest.approx(3.0)


def test_theta_sketches_from_puffin_file_skips_multi_field_blob(three_value_sketch_bytes: bytes) -> None:
    puffin_file = PuffinFile(
        _build_puffin_file([(three_value_sketch_bytes, [1, 2], THETA), (three_value_sketch_bytes, [3], THETA)])
    )

    assert list(theta_sketches_from_puffin_file(puffin_file)) == [3]


def test_theta_sketches_from_puffin_file_skips_other_blob_types(three_value_sketch_bytes: bytes) -> None:
    puffin_file = PuffinFile(
        _build_puffin_file([(b"not a sketch", [4], "deletion-vector-v1"), (three_value_sketch_bytes, [5], THETA)])
    )

    assert list(theta_sketches_from_puffin_file(puffin_file)) == [5]


def test_theta_sketches_from_puffin_file_truncated_payload(three_value_sketch_bytes: bytes) -> None:
    puffin_file = PuffinFile(_build_puffin_file([(three_value_sketch_bytes[:-1], [5], THETA)]))

    with pytest.raises(ValueError, match="Invalid Theta sketch payload"):
        theta_sketches_from_puffin_file(puffin_file)


def test_theta_sketches_without_datasketches(mocker: MockFixture, three_value_sketch_bytes: bytes) -> None:
    mocker.patch.dict("sys.modules", {"datasketches": None})
    puffin_file = PuffinFile(_build_puffin_file([(three_value_sketch_bytes, [5], THETA)]))

    with pytest.raises(NotInstalledError, match=r"pyiceberg\[datasketches\]"):
        theta_sketches_from_puffin_file(puffin_file)


def test_theta_sketches_from_puffin_file_duplicate_field_rejected(three_value_sketch_bytes: bytes) -> None:
    puffin_file = PuffinFile(_build_puffin_file([(three_value_sketch_bytes, [5], THETA), (three_value_sketch_bytes, [5], THETA)]))

    with pytest.raises(ValueError, match="Multiple Theta sketch blobs for field: 5"):
        theta_sketches_from_puffin_file(puffin_file)


def test_theta_sketches_from_puffin_file_empty_sketch(empty_sketch_bytes: bytes) -> None:
    puffin_file = PuffinFile(_build_puffin_file([(empty_sketch_bytes, [7], THETA)]))

    sketches = theta_sketches_from_puffin_file(puffin_file)

    assert sketches[7].is_empty()
    assert sketches[7].get_estimate() == 0.0


def test_theta_sketches_from_trino_written_puffin_file() -> None:
    puffin_file = PuffinFile(_open_fixture("theta-sketches.puffin"))
    sketches = theta_sketches_from_puffin_file(puffin_file)

    assert list(sketches) == [1, 2, 3]
    for sketch in sketches.values():
        assert sketch.get_estimate() == pytest.approx(5.0)


def _union_result(sketch: update_theta_sketch) -> bytes:
    union = theta_union()
    union.update(sketch)
    return union.get_result().serialize()


def test_theta_sketch_builder_matches_datasketches() -> None:
    # The DataSketches update of a str or int hashes its UTF-8 or 8-byte little-endian representation,
    # which is the single-value serialization of string and long values
    for count in [0, 1, 3, 4096, 4097, 20000]:
        builder = ThetaSketchBuilder()
        expected = update_theta_sketch()
        for i in range(count):
            builder.update(f"value-{i}".encode())
            builder.update(struct.pack("<q", i))
            expected.update(f"value-{i}")
            expected.update(i)
        assert builder.serialize() == _union_result(expected)
        assert builder.estimate() == compact_theta_sketch.deserialize(builder.serialize()).get_estimate()


def test_theta_sketch_builder_ignores_duplicates() -> None:
    builder = ThetaSketchBuilder()
    for value in [b"a", b"b", b"a", b"c", b"b"]:
        builder.update(value)
    assert builder.estimate() == 3.0


@pytest.fixture
def catalog(tmp_path: Path) -> Generator[InMemoryCatalog, None, None]:
    cat = InMemoryCatalog("test.in_memory.catalog", warehouse=tmp_path.absolute().as_posix())
    cat.create_namespace("default")
    yield cat
    cat.close()


_SCHEMA = Schema(
    NestedField(1, "id", LongType()),
    NestedField(2, "name", StringType()),
    NestedField(3, "ts", TimestampType()),
    NestedField(4, "point", StructType(NestedField(6, "x", IntegerType()))),
    NestedField(5, "tags", ListType(7, StringType(), element_required=False)),
)


def _arrow_table(ids: list[int | None], names: list[str | None]) -> pa.Table:
    return pa.table(
        {
            "id": pa.array(ids, pa.int64()),
            "name": pa.array(names, pa.large_string()),
            "ts": pa.array([1_000_000 * (i or 0) for i in ids], pa.timestamp("us")),
            "point": pa.array([{"x": (i or 0) % 2} for i in ids], pa.struct([("x", pa.int32())])),
            "tags": pa.array([["a"] for _ in ids], pa.large_list(pa.large_string())),
        }
    )


def test_compute_table_stats(catalog: InMemoryCatalog) -> None:
    tbl = catalog.create_table("default.compute_table_stats", _SCHEMA)
    tbl.append(_arrow_table([1, 2, 3, None], ["a", "b", "a", None]))
    snapshot = tbl.current_snapshot()
    assert snapshot is not None

    statistics_file = tbl.maintenance.compute_table_stats()

    assert statistics_file is not None
    assert tbl.metadata.statistics == [statistics_file]
    assert statistics_file.snapshot_id == snapshot.snapshot_id
    assert statistics_file.statistics_path.startswith(f"{tbl.location()}/metadata/{snapshot.snapshot_id}-")
    assert statistics_file.statistics_path.endswith(".stats")
    # Defaults to the top-level primitive columns
    assert [(blob.type, blob.fields, blob.properties) for blob in statistics_file.blob_metadata] == [
        ("apache-datasketches-theta-v1", [1], {"ndv": "3"}),
        ("apache-datasketches-theta-v1", [2], {"ndv": "2"}),
        ("apache-datasketches-theta-v1", [3], {"ndv": "4"}),
    ]
    assert all(blob.snapshot_id == snapshot.snapshot_id for blob in statistics_file.blob_metadata)
    assert all(blob.sequence_number == snapshot.sequence_number for blob in statistics_file.blob_metadata)

    with tbl.io.new_input(statistics_file.statistics_path).open() as f:
        puffin_bytes = f.read()
    assert len(puffin_bytes) == statistics_file.file_size_in_bytes
    puffin_file = PuffinFile(puffin_bytes)
    assert {blob.compression_codec for blob in puffin_file.footer.blobs} == {"zstd"}
    sketches = theta_sketches_from_puffin_file(puffin_file)
    assert {field_id: sketch.get_estimate() for field_id, sketch in sketches.items()} == {1: 3.0, 2: 2.0, 3: 4.0}


def test_compute_table_stats_with_snapshot_and_columns(catalog: InMemoryCatalog) -> None:
    tbl = catalog.create_table("default.compute_table_stats", _SCHEMA)
    tbl.append(_arrow_table([1, 2], ["a", "b"]))
    first_snapshot = tbl.current_snapshot()
    assert first_snapshot is not None
    tbl.append(_arrow_table([3, 4, 5], ["c", "d", "e"]))

    statistics_file = tbl.maintenance.compute_table_stats(
        snapshot_id=first_snapshot.snapshot_id, columns=["name", "point.x", "name"]
    )

    assert statistics_file is not None
    assert statistics_file.snapshot_id == first_snapshot.snapshot_id
    assert [(blob.fields, blob.properties) for blob in statistics_file.blob_metadata] == [
        ([2], {"ndv": "2"}),
        ([6], {"ndv": "2"}),
    ]


def test_compute_table_stats_empty_table(catalog: InMemoryCatalog) -> None:
    tbl = catalog.create_table("default.compute_table_stats", _SCHEMA)

    assert tbl.maintenance.compute_table_stats() is None
    assert tbl.metadata.statistics == []


def test_compute_table_stats_invalid_arguments(catalog: InMemoryCatalog) -> None:
    tbl = catalog.create_table("default.compute_table_stats", _SCHEMA)
    tbl.append(_arrow_table([1], ["a"]))

    with pytest.raises(ValueError, match="Snapshot not found: 123"):
        tbl.maintenance.compute_table_stats(snapshot_id=123)
    with pytest.raises(ValueError, match="Columns cannot be empty"):
        tbl.maintenance.compute_table_stats(columns=[])
    with pytest.raises(ValueError, match="Can't find column missing in table"):
        tbl.maintenance.compute_table_stats(columns=["missing"])
    with pytest.raises(
        ValueError, match=r"Can't compute stats on non-primitive type column: point \(struct<6: x: optional int>\)"
    ):
        tbl.maintenance.compute_table_stats(columns=["point"])
    with pytest.raises(ValueError, match="Can't compute stats on column nested in a list or map: tags.element"):
        tbl.maintenance.compute_table_stats(columns=["tags.element"])
    assert tbl.metadata.statistics == []
