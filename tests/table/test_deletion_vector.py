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
import struct
import zlib
from os import path
from pathlib import Path

import pyarrow as pa
import pytest
from pyroaring import BitMap

from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.manifest import DataFile, DataFileContent, FileFormat
from pyiceberg.table.deletion_vector import (
    _DV_BLOB_MAGIC_NUMBER,
    DELETION_VECTOR_MAGIC,
    MAX_POSITION,
    PROPERTY_REFERENCED_DATA_FILE,
    ROW_POSITION_FIELD_ID,
    DeletionVector,
    _deserialize_dv_blob,
    _has_deletion_vector_content_reference,
    read_deletion_vectors,
)


def _open_file(file: str) -> bytes:
    cur_dir = path.dirname(path.realpath(__file__))
    with open(f"{cur_dir}/bitmaps/{file}", "rb") as f:
        return f.read()


def _dv_blob(bitmap_payload: bytes) -> bytes:
    bitmap_data = struct.pack("<I", _DV_BLOB_MAGIC_NUMBER) + bitmap_payload
    return struct.pack(">I", len(bitmap_data)) + bitmap_data + struct.pack(">I", zlib.crc32(bitmap_data) & 0xFFFFFFFF)


def _bitmap_payload() -> bytes:
    return (1).to_bytes(8, byteorder="little") + (0).to_bytes(4, byteorder="little") + BitMap([1, 3, 5]).serialize()


def test_deserialize_deletion_vector_blob() -> None:
    actual = _deserialize_dv_blob(_dv_blob(_bitmap_payload()), record_count=3)

    assert actual == [BitMap([1, 3, 5])]


def test_deserialize_deletion_vector_blob_invalid_length() -> None:
    with pytest.raises(ValueError, match="Invalid bitmap data length"):
        _deserialize_dv_blob(_dv_blob(_bitmap_payload())[:-1])


def test_deserialize_deletion_vector_blob_invalid_magic() -> None:
    bitmap_data = struct.pack("<I", _DV_BLOB_MAGIC_NUMBER + 1) + _bitmap_payload()
    blob = struct.pack(">I", len(bitmap_data)) + bitmap_data + struct.pack(">I", zlib.crc32(bitmap_data) & 0xFFFFFFFF)

    with pytest.raises(ValueError, match="Invalid magic number"):
        _deserialize_dv_blob(blob)


def test_deserialize_deletion_vector_blob_invalid_crc() -> None:
    blob = bytearray(_dv_blob(_bitmap_payload()))
    blob[-1] ^= 1

    with pytest.raises(ValueError, match="Invalid CRC"):
        _deserialize_dv_blob(bytes(blob))


def test_deserialize_deletion_vector_blob_invalid_cardinality() -> None:
    with pytest.raises(ValueError, match="Invalid cardinality"):
        _deserialize_dv_blob(_dv_blob(_bitmap_payload()), record_count=4)


def _data_file(
    content_offset: int | None = None,
    content_size_in_bytes: int | None = None,
    referenced_data_file: str | None = None,
) -> DataFile:
    return DataFile.from_args(
        _table_format_version=3,
        content=DataFileContent.POSITION_DELETES,
        file_path="deletes.puffin",
        file_format=FileFormat.PUFFIN,
        record_count=1,
        content_offset=content_offset,
        content_size_in_bytes=content_size_in_bytes,
        referenced_data_file=referenced_data_file,
    )


def test_has_deletion_vector_content_reference() -> None:
    assert not _has_deletion_vector_content_reference(_data_file())
    assert _has_deletion_vector_content_reference(_data_file(content_offset=0))
    assert _has_deletion_vector_content_reference(_data_file(content_size_in_bytes=1))
    assert _has_deletion_vector_content_reference(_data_file(referenced_data_file="data.parquet"))


def test_read_external_deletion_vector_content_range() -> None:
    """Read an externally generated Iceberg DV blob from a .bin content range."""
    fixture_path = Path(__file__).parent / "deletion_vector" / "v1" / "deletion-vector.bin"
    # The V3 manifest points past the one-byte file prefix to the complete DV blob.
    dv = DataFile.from_args(
        _table_format_version=3,
        content=DataFileContent.POSITION_DELETES,
        file_path=str(fixture_path),
        file_format=FileFormat.PUFFIN,
        record_count=3,
        content_offset=1,
        content_size_in_bytes=46,
        referenced_data_file="data.parquet",
    )

    deletion_vectors = read_deletion_vectors(PyArrowFileIO(), dv)

    assert len(deletion_vectors) == 1
    assert deletion_vectors[0].referenced_data_file == "data.parquet"
    assert deletion_vectors[0].to_vector().to_pylist() == [1, 4, 5]


def test_map_empty() -> None:
    puffin = _open_file("64mapempty.bin")

    expected: list[BitMap] = []
    actual = DeletionVector._deserialize_bitmap(puffin)

    assert expected == actual
    vector = DeletionVector("data.parquet", actual).to_vector()
    assert vector.type == pa.int64()
    assert vector.to_pylist() == []


def test_to_vector_with_empty_bitmaps_for_low_keys() -> None:
    # Keys without positions have empty bitmaps, such as key 0 when every position is at or above 2**32
    for bitmaps, expected in [
        ([BitMap(), BitMap([5])], [2**32 + 5]),
        ([BitMap(), BitMap(), BitMap([0, 7])], [2 * 2**32, 2 * 2**32 + 7]),
        ([BitMap([2]), BitMap(), BitMap([1])], [2, 2 * 2**32 + 1]),
        ([BitMap()], []),
        ([BitMap(), BitMap()], []),
    ]:
        vector = DeletionVector("data.parquet", bitmaps).to_vector()
        assert vector.type == pa.int64()
        assert vector.to_pylist() == expected


def test_map_bitvals() -> None:
    puffin = _open_file("64map32bitvals.bin")

    expected = [BitMap([0, 1, 2, 3, 4, 5, 6, 7, 8, 9])]
    actual = DeletionVector._deserialize_bitmap(puffin)

    assert expected == actual


def test_map_spread_vals() -> None:
    puffin = _open_file("64mapspreadvals.bin")

    expected = [
        BitMap([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]),
        BitMap([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]),
        BitMap([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]),
        BitMap([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]),
        BitMap([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]),
        BitMap([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]),
        BitMap([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]),
        BitMap([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]),
        BitMap([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]),
        BitMap([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]),
    ]
    actual = DeletionVector._deserialize_bitmap(puffin)

    assert expected == actual


def test_map_mixed_containers_with_key_gaps() -> None:
    array_bitmap = BitMap([1, 3, 5])
    bitset_bitmap = BitMap(range(0, 20_000, 2))
    run_bitmap = BitMap(range(100_000))
    multi_container_bitmap = BitMap([1, 65_537])
    bitmaps_by_key = {
        0: BitMap(),
        2: array_bitmap,
        3: bitset_bitmap,
        5: run_bitmap,
        6: multi_container_bitmap,
    }
    payload = len(bitmaps_by_key).to_bytes(8, byteorder="little") + b"".join(
        key.to_bytes(4, byteorder="little") + bitmap.serialize() for key, bitmap in bitmaps_by_key.items()
    )

    assert DeletionVector._deserialize_bitmap(payload) == [
        BitMap(),
        BitMap(),
        array_bitmap,
        bitset_bitmap,
        BitMap(),
        run_bitmap,
        multi_container_bitmap,
    ]


def test_map_deserialization_does_not_reserialize(monkeypatch: pytest.MonkeyPatch) -> None:
    class NonSerializingBitMap(BitMap):
        def serialize(self) -> bytes:
            raise AssertionError("Deletion vector deserialization must not serialize bitmaps")

    monkeypatch.setattr("pyiceberg.table.deletion_vector.BitMap", NonSerializingBitMap)

    assert DeletionVector._deserialize_bitmap(_bitmap_payload()) == [BitMap([1, 3, 5])]


def test_map_deserialization_passes_memoryview(monkeypatch: pytest.MonkeyPatch) -> None:
    buffers: list[object] = []

    class RecordingBitMap(BitMap):
        @classmethod
        def deserialize(cls, buff: bytes) -> BitMap:
            buffers.append(buff)
            return super().deserialize(buff)

    monkeypatch.setattr("pyiceberg.table.deletion_vector.BitMap", RecordingBitMap)
    bitmaps = [BitMap([1]), BitMap([2]), BitMap([3])]
    payload = len(bitmaps).to_bytes(8, byteorder="little") + b"".join(
        key.to_bytes(4, byteorder="little") + bitmap.serialize() for key, bitmap in enumerate(bitmaps)
    )

    assert DeletionVector._deserialize_bitmap(payload) == bitmaps
    assert buffers
    assert all(isinstance(buff, memoryview) for buff in buffers)


def test_map_declared_count_exceeds_payload() -> None:
    # A truncated payload that claims a large number of bitmaps must be rejected,
    # rather than driving the deserialization loop on data that is not there.
    puffin = (2**32).to_bytes(8, byteorder="little") + b"\x00\x00\x00\x00"

    with pytest.raises(ValueError, match="Payload declares 4294967296 bitmaps, but only holds 4 bytes"):
        _ = DeletionVector._deserialize_bitmap(puffin)


def test_map_high_vals() -> None:
    puffin = _open_file("64maphighvals.bin")

    with pytest.raises(ValueError, match="Key 4022190063 is too large, max 2147483647 to maintain compatibility with Java impl"):
        _ = DeletionVector._deserialize_bitmap(puffin)


@pytest.mark.parametrize(
    "positions",
    [
        [1, 2, 3],
        [0],
        [3, 1, 2, 1, 3],  # unordered with duplicates
        [0, 1, 5, (1 << 32) + 7, (2 << 32) + 4],  # spread across multiple bitmap keys
    ],
)
def test_serialize_bitmap_round_trips(positions: list[int]) -> None:
    dv = DeletionVector.from_positions("file.parquet", positions)

    serialized = DeletionVector._serialize_bitmap(dv._bitmaps)
    assert DeletionVector._serialize_bitmap(DeletionVector._deserialize_bitmap(serialized)) == serialized
    assert dv.to_vector().to_pylist() == sorted(set(positions))


def test_from_positions_rejects_negative() -> None:
    with pytest.raises(ValueError, match=f"Invalid position: -1, must be between 0 and {MAX_POSITION}"):
        DeletionVector.from_positions("file.parquet", [1, -1, 2])


def test_from_positions_rejects_out_of_range() -> None:
    too_large = MAX_POSITION + 1
    with pytest.raises(ValueError, match=f"Invalid position: {too_large}, must be between 0 and {MAX_POSITION}"):
        DeletionVector.from_positions("file.parquet", [1, too_large, 2])


def test_serialize_bitmap_run_optimizes_contiguous_run() -> None:
    # A long contiguous run serializes compactly thanks to run-length encoding and still round-trips.
    positions = list(range(100_000))
    dv = DeletionVector.from_positions("file.parquet", positions)

    serialized = DeletionVector._serialize_bitmap(dv._bitmaps)
    assert len(serialized) < 1_000  # ~16 KB without run optimization
    assert DeletionVector._deserialize_bitmap(serialized) == dv._bitmaps


def test_from_positions_rejects_empty() -> None:
    with pytest.raises(ValueError, match="Deletion vector must contain at least one position"):
        DeletionVector.from_positions("file.parquet", [])


def test_to_blob_metadata() -> None:
    blob = DeletionVector.from_positions("s3://bucket/file.parquet", [1, 2, 3, 3]).to_blob()

    assert blob.metadata.type == "deletion-vector-v1"
    assert blob.metadata.fields == [ROW_POSITION_FIELD_ID]
    assert blob.metadata.properties[PROPERTY_REFERENCED_DATA_FILE] == "s3://bucket/file.parquet"
    # duplicates collapse, so cardinality counts distinct positions
    assert blob.metadata.properties["cardinality"] == "3"
    # offset and length are placeholders until PuffinWriter assembles the file
    assert blob.metadata.offset == 0
    assert blob.metadata.length == 0
    # -1 marks the snapshot id and sequence number as inherited at commit time, matching Java's
    # BaseDVFileWriter.toBlob
    assert blob.metadata.snapshot_id == -1
    assert blob.metadata.sequence_number == -1


def test_to_blob_payload_layout() -> None:
    blob = DeletionVector.from_positions("file.parquet", [1, 2, 3]).to_blob()

    # Layout: length (4B big-endian) | DV magic (4B) | vector | CRC-32 (4B big-endian),
    # where the length and CRC-32 both cover the magic bytes plus the vector.
    length_prefix = int.from_bytes(blob.payload[0:4], "big")
    assert blob.payload[4:8] == DELETION_VECTOR_MAGIC
    vector = blob.payload[8 : 4 + length_prefix]
    assert length_prefix == len(DELETION_VECTOR_MAGIC) + len(vector)
    assert len(blob.payload) == 4 + length_prefix + 4
    assert DeletionVector._deserialize_bitmap(vector) == DeletionVector.from_positions("file.parquet", [1, 2, 3])._bitmaps

    # The reader tolerates a wrong checksum and wrong magic bytes, so assert the trailer here
    # instead of relying on the round-trip above to catch a change in what the CRC covers.
    assert int.from_bytes(blob.payload[-4:], "big") == zlib.crc32(DELETION_VECTOR_MAGIC + vector)

    # Vector framing: number of non-empty bitmaps (8B little-endian) then the first key (4B
    # little-endian). Positions 1..3 share key 0, so exactly one bitmap is written.
    assert int.from_bytes(vector[0:8], "little") == 1
    assert int.from_bytes(vector[8:12], "little") == 0
