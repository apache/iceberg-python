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
import random
from pathlib import Path

import pytest

from pyiceberg.table._mumbling import (
    _MAX_CARDINALITY,
    _MAX_CONTAINER_COUNT,
    MumblingBitmap,
    MutableMumblingBitmap,
    _decode_descriptors,
    _encode_descriptors,
)

FIXTURES = Path(__file__).parent / "mumbling"


def _header(cardinality: int, container_count: int) -> bytes:
    return bytes([1]) + cardinality.to_bytes(3, "little") + container_count.to_bytes(2, "little")


def _bitmap(cardinality: int, container_count: int, *parts: bytes) -> bytes:
    return _header(cardinality, container_count) + b"".join(parts)


def _assert_positions(data: bytes, expected: list[int]) -> None:
    bitmap = MumblingBitmap(data)
    container_count = int.from_bytes(data[4:6], "little")
    # check every position, plus one container past the end
    assert [pos for pos in range((container_count + 1) * 256) if bitmap.is_set(pos)] == expected
    assert list(bitmap) == expected


def _read_fixtures(name: str) -> list[list[str]]:
    lines = (FIXTURES / name).read_text().splitlines()
    return [line.split("\t") for line in lines if line and not line.startswith("#")]


def _parse_ints(csv: str) -> list[int]:
    return [int(value) for value in csv.split(",")]


def _mutable(positions: list[int]) -> MutableMumblingBitmap:
    bitmap = MutableMumblingBitmap()
    for pos in positions:
        bitmap.set(pos)
    return bitmap


def _assert_round_trip(bitmap: MutableMumblingBitmap, expected: list[int]) -> None:
    serialized = MumblingBitmap(bitmap.serialize())
    assert serialized.cardinality == len(expected)
    assert list(serialized) == expected


def test_pfor_spec_examples() -> None:
    examples = [
        (bytes([0x00, 0x00, 0x00]), [0] * 256),
        (bytes([0x00, 0x00, 0x05]), [5] * 51),
        (bytes([0x80, 0x02, 0x00, 0x04, 0x07, 0xFF, 0xFE]), [0, 0, 0, 0, 0xFF, 0, 0, 0xFE]),
        (bytes([0x02, 0x00, 0x06, 0x18]), [6, 7, 8]),
        (bytes([0x32, 0x01, 0x06, 0x09, 0x01, 0xE0]), [6, 34, 8, 7]),
    ]
    for encoded, expected in examples:
        assert _decode_descriptors(encoded, 0, len(expected)) == (expected, len(encoded))
        # the encoder may choose other bit widths than the examples
        encoded = _encode_descriptors(expected)
        assert _decode_descriptors(encoded, 0, len(expected)) == (expected, len(encoded))


def test_pfor_java_fixtures() -> None:
    rows = _read_fixtures("pfor-java-fixtures.tsv")
    assert len(rows) == 130
    for values, encoded in rows:
        expected = _parse_ints(values)
        assert _decode_descriptors(bytes.fromhex(encoded), 0, len(expected)) == (expected, len(encoded) // 2), values
        assert _encode_descriptors(expected).hex() == encoded, values


def test_bitmap_java_fixtures() -> None:
    rows = _read_fixtures("bitmap-java-fixtures.tsv")
    assert len(rows) == 6
    for encoded, positions in rows:
        data = bytes.fromhex(encoded)
        expected = _parse_ints(positions)
        assert MumblingBitmap(data).cardinality == len(expected)
        _assert_positions(data, expected)
        assert _mutable(expected).serialize().hex() == encoded

        for source in [MumblingBitmap(data), _mutable(expected)]:
            merged = MutableMumblingBitmap()
            merged.merge(source)
            assert merged.serialize().hex() == encoded


def test_sparse_container() -> None:
    data = _bitmap(3, 1, bytes([0x00, 0x00, 0x03]), bytes([0x00, 0x22, 0xFF]))
    assert MumblingBitmap(data).cardinality == 3
    _assert_positions(data, [0, 34, 255])


def test_dense_container_spec_examples() -> None:
    examples = [
        (bytes([0xFF] * 4 + [0x00] * 28), list(range(32))),
        (bytes([0xFF] * 4 + [0x80] + [0x00] * 27), list(range(33))),
        (bytes([0xFF] * 2 + [0x00] * 28 + [0xFF] * 2), list(range(16)) + list(range(240, 256))),
        (bytes([0xAA] * 32), list(range(0, 256, 2))),
    ]
    for container, expected in examples:
        _assert_positions(_bitmap(len(expected), 1, bytes([0x00, 0x00, 0x20]), container), expected)


def test_dense_descriptor_ignores_low_bits() -> None:
    _assert_positions(_bitmap(256, 1, bytes([0x08, 0x00, 0x00, 0x21]), bytes([0xFF] * 32)), list(range(256)))


def test_multiple_containers() -> None:
    # descriptors [2, 0, 32] packed with b1=8, then a sparse, an empty and a dense container
    dense = bytes([0x80] + [0x00] * 30 + [0x01])
    data = _bitmap(4, 3, bytes([0x08, 0x00, 0x00, 0x02, 0x00, 0x20]), bytes([0x07, 0x09]), dense)
    _assert_positions(data, [7, 9, 512, 767])


def test_empty_bitmap() -> None:
    bitmap = MumblingBitmap(_header(0, 0))
    assert bitmap.cardinality == 0
    assert not bitmap.is_set(0)
    assert list(bitmap) == []


def test_positions_outside_bitmap() -> None:
    bitmap = MumblingBitmap(_bitmap(1, 1, bytes([0x00, 0x00, 0x01]), bytes([0xFF])))
    assert bitmap.is_set(255)
    assert not bitmap.is_set(256)
    assert not bitmap.is_set(2**63)
    with pytest.raises(ValueError, match="Invalid bit position: -1 < 0"):
        bitmap.is_set(-1)


def test_trailing_bytes_ignored() -> None:
    _assert_positions(_bitmap(1, 1, bytes([0x00, 0x00, 0x01]), bytes([0x05]), bytes([0xAA, 0xBB])), [5])


def test_header_limits() -> None:
    assert MumblingBitmap(_header(_MAX_CARDINALITY, 0)).cardinality == _MAX_CARDINALITY
    MumblingBitmap(_bitmap(0, _MAX_CONTAINER_COUNT, bytes([0x00, 0x00, 0x00]) * (_MAX_CONTAINER_COUNT // 256)))

    with pytest.raises(ValueError, match="Invalid cardinality: 2097153"):
        MumblingBitmap(_header(_MAX_CARDINALITY + 1, 0))
    with pytest.raises(ValueError, match="Invalid container count: 8193"):
        MumblingBitmap(_header(0, _MAX_CONTAINER_COUNT + 1))


def test_unsupported_version() -> None:
    for version in [0, 2]:
        with pytest.raises(ValueError, match=f"Unsupported Mumbling bitmap version: {version}"):
            MumblingBitmap(bytes([version]) + _header(0, 0)[1:])


def test_invalid_descriptors() -> None:
    # the 2 most significant bits are reserved
    for descriptor in [0x40, 0x5F, 0x60, 0x80, 0xC0, 0xFF]:
        with pytest.raises(ValueError, match="is not sparse or dense"):
            MumblingBitmap(_bitmap(1, 1, bytes([0x00, 0x00, descriptor]), bytes(256)))

    # the base pushes the value past a byte: 1 + 0xFF = 256
    with pytest.raises(ValueError, match="256 is out of range"):
        MumblingBitmap(_bitmap(1, 1, bytes([0x01, 0x00, 0xFF, 0x80]), bytes(256)))


def test_invalid_chunk_headers() -> None:
    chunks = [
        (bytes([0x09, 0x00, 0x00, 0x00, 0x00]), "bit widths 9 and 0"),
        (bytes([0x91, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00]), "bit widths 1 and 9"),
        (bytes([0x84, 0x01, 0x00, 0x00, 0x00, 0x01]), "bit widths 4 and 8"),
        (bytes([0x08, 0x01, 0x00, 0x05, 0x00]), "1 exceptions with 8-bit values"),
        (bytes([0x01, 0x02, 0x00, 0x00, 0x00, 0x00]), "2 exceptions for 1 values"),
    ]
    for chunk, message in chunks:
        with pytest.raises(ValueError, match=message):
            MumblingBitmap(_bitmap(0, 1, chunk, bytes(32)))


def test_exception_offset_out_of_range() -> None:
    # b1=1, b2=0, one exception; offsets 1 and 5 are both past a 1-value chunk
    for exception_offset in [1, 5]:
        with pytest.raises(ValueError, match=f"exception offset {exception_offset} >= 1"):
            MumblingBitmap(_bitmap(0, 1, bytes([0x01, 0x01, 0x00, 0x00, exception_offset])))


def test_truncated() -> None:
    truncated = [
        (b"", "header needs 6 bytes, got 0"),
        (bytes([0x01, 0x00, 0x00, 0x00, 0x00]), "header needs 6 bytes, got 5"),
        (_header(0, 1), "chunk header at byte 6"),
        # second chunk header cut to 2 bytes
        (_bitmap(0, 257, bytes([0x01, 0x00, 0x00]), bytes(32), bytes([0x00, 0x00])), "chunk header at byte 41"),
        # primary array
        (_bitmap(0, 1, bytes([0x08, 0x00, 0x00])), "bit-packed section at byte 9"),
        # exception values
        (_bitmap(0, 1, bytes([0x11, 0x01, 0x00, 0x00, 0x00])), "bit-packed section at byte 11"),
        (_bitmap(3, 1, bytes([0x00, 0x00, 0x03]), bytes([0x00])), "containers end at byte 12, got 10"),
        (_bitmap(32, 1, bytes([0x00, 0x00, 0x20]), bytes(31)), "containers end at byte 41, got 40"),
    ]
    for data, message in truncated:
        with pytest.raises(ValueError, match=f"Truncated Mumbling bitmap: {message}"):
            MumblingBitmap(data)


def test_pfor_encode_round_trip() -> None:
    rng = random.Random(42)
    for count in [1, 7, 8, 255, 256, 257, 1000]:
        for high in [0, 1, 31, 32, 255]:
            values = [rng.randint(0, high) for _ in range(count)]
            encoded = _encode_descriptors(values)
            assert _decode_descriptors(encoded, 0, count) == (values, len(encoded)), (count, high)


def test_mutable_bitmap_empty() -> None:
    assert MutableMumblingBitmap().serialize() == _header(0, 0)


def test_mutable_bitmap_set() -> None:
    bitmap = MutableMumblingBitmap()
    assert bitmap.set(5)
    assert not bitmap.set(5)
    assert bitmap.set(_MAX_CARDINALITY - 1)
    _assert_round_trip(bitmap, [5, _MAX_CARDINALITY - 1])

    for pos in [-1, _MAX_CARDINALITY]:
        with pytest.raises(ValueError, match=f"Cannot set invalid bit position: {pos}"):
            bitmap.set(pos)


def test_mutable_bitmap_round_trip() -> None:
    rng = random.Random(42)
    cases = [
        list(range(1000)),
        # 31 positions stay sparse and 32 become dense
        [*range(31), *range(256, 288)],
        sorted(rng.sample(range(_MAX_CARDINALITY), 10_000)),
        sorted({base + offset for base in range(0, _MAX_CARDINALITY, 65_536) for offset in rng.sample(range(512), 100)}),
    ]
    for positions in cases:
        # set out of order
        shuffled = positions.copy()
        rng.shuffle(shuffled)
        _assert_round_trip(_mutable(shuffled), positions)


def test_mutable_bitmap_all_positions() -> None:
    data = _bitmap(
        _MAX_CARDINALITY, _MAX_CONTAINER_COUNT, bytes([0x00, 0x00, 0x20]) * 32, bytes([0xFF]) * (_MAX_CARDINALITY // 8)
    )
    bitmap = MutableMumblingBitmap()
    bitmap.merge(MumblingBitmap(data))
    assert bitmap.serialize() == data


def test_mutable_bitmap_merge() -> None:
    bitmap = _mutable([1, 300])
    # sparse into sparse, sparse containers that become dense and positions beyond the last container
    bitmap.merge(MumblingBitmap(_mutable([0, 1, *range(260, 291), 1000]).serialize()))
    expected = [0, 1, *range(260, 291), 300, 1000]
    _assert_round_trip(bitmap, expected)

    # dense into sparse, a shorter bitmap and an empty bitmap
    bitmap.merge(MumblingBitmap(_mutable(list(range(2, 40))).serialize()))
    bitmap.merge(MumblingBitmap(_header(0, 0)))
    expected = sorted({*expected, *range(2, 40)})
    _assert_round_trip(bitmap, expected)

    # mutable bitmaps, including itself and an empty bitmap
    bitmap.merge(_mutable([3, 500, 5000]))
    bitmap.merge(bitmap)
    bitmap.merge(MutableMumblingBitmap())
    _assert_round_trip(bitmap, sorted({*expected, 500, 5000}))


def test_mutable_bitmap_merge_ignores_trailing_empty_containers() -> None:
    bitmap = MutableMumblingBitmap()
    # descriptors [1, 0, 0]
    bitmap.merge(MumblingBitmap(_bitmap(1, 3, bytes([0x01, 0x00, 0x00, 0x80]), bytes([0x05]))))
    assert bitmap.serialize() == _bitmap(1, 1, bytes([0x00, 0x00, 0x01]), bytes([0x05]))


def test_mutable_bitmap_merge_dense_container_with_few_positions() -> None:
    # a dense container with only position 31 set
    data = _bitmap(1, 1, bytes([0x00, 0x00, 0x20]), bytes([0x00, 0x00, 0x00, 0x01]), bytes(28))

    bitmap = _mutable([0])
    with pytest.raises(ValueError, match="Cannot merge dense container 0 with fewer than 32 positions"):
        bitmap.merge(MumblingBitmap(data))
    _assert_round_trip(bitmap, [0])

    bitmap = _mutable(list(range(31)))
    bitmap.merge(MumblingBitmap(data))
    _assert_round_trip(bitmap, list(range(32)))
