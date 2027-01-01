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
"""Reader and writer for the Mumbling bitmap, the bounded-size bitmap format of format/mumbling-spec.md (version 1)."""

from collections.abc import Iterator

_VERSION = 1
_HEADER_SIZE = 6
_CHUNK_HEADER_SIZE = 3
_CHUNK_SIZE = 256
_CONTAINER_SIZE = 256
_DENSE_CONTAINER_BIT = 0x20
_RESERVED_TYPE_BITS = 0xC0
_DENSE_CONTAINER_SIZE = 32
_MAX_BIT_WIDTH = 8
_MAX_CONTAINER_COUNT = 8_192
_MAX_CARDINALITY = 2_097_152


class MumblingBitmap:
    """Read-only view of a Mumbling bitmap.

    The whole buffer is validated on construction. Sparse positions are trusted to be
    ascending and the header cardinality is not checked against the containers.
    """

    _data: bytes
    _cardinality: int
    # container i spans _data[_offsets[i]:_offsets[i + 1]]
    _offsets: list[int]

    def __init__(self, data: bytes) -> None:
        if len(data) < _HEADER_SIZE:
            raise ValueError(f"Truncated Mumbling bitmap: header needs {_HEADER_SIZE} bytes, got {len(data)}")
        if data[0] != _VERSION:
            raise ValueError(f"Unsupported Mumbling bitmap version: {data[0]}")

        cardinality = int.from_bytes(data[1:4], byteorder="little")
        container_count = int.from_bytes(data[4:6], byteorder="little")
        if container_count > _MAX_CONTAINER_COUNT:
            raise ValueError(f"Invalid container count: {container_count} (must be <= {_MAX_CONTAINER_COUNT})")
        if cardinality > _MAX_CARDINALITY:
            raise ValueError(f"Invalid cardinality: {cardinality} (must be <= {_MAX_CARDINALITY})")

        descriptors, bytes_read = _decode_descriptors(data, _HEADER_SIZE, container_count)
        offsets = [_HEADER_SIZE + bytes_read]
        for index, descriptor in enumerate(descriptors):
            if descriptor > 0xFF:
                raise ValueError(f"Invalid descriptor for container {index}: {descriptor} is out of range")
            if descriptor & _RESERVED_TYPE_BITS:
                raise ValueError(f"Invalid descriptor for container {index}: {descriptor} is not sparse or dense")
            # the spec says to ignore the low bits of a dense descriptor
            length = _DENSE_CONTAINER_SIZE if descriptor & _DENSE_CONTAINER_BIT else descriptor
            offsets.append(offsets[-1] + length)

        if offsets[-1] > len(data):
            raise ValueError(f"Truncated Mumbling bitmap: containers end at byte {offsets[-1]}, got {len(data)}")

        self._data = data
        self._cardinality = cardinality
        self._offsets = offsets

    @property
    def cardinality(self) -> int:
        """Return the number of set bits stored in the header."""
        return self._cardinality

    def is_set(self, pos: int) -> bool:
        """Return whether the bit at pos is set; positions past the last container are unset."""
        if pos < 0:
            raise ValueError(f"Invalid bit position: {pos} < 0")
        index = pos >> 8
        if index >= len(self._offsets) - 1:
            return False

        start, end = self._offsets[index], self._offsets[index + 1]
        pos_in_container = pos & 0xFF
        if end - start == _DENSE_CONTAINER_SIZE:
            # position 0 is the most significant bit of the first byte
            return (self._data[start + (pos_in_container >> 3)] >> (7 - (pos_in_container & 7))) & 1 == 1

        for stored in self._data[start:end]:
            if stored == pos_in_container:
                return True
            if stored > pos_in_container:
                return False
        return False

    def __iter__(self) -> Iterator[int]:
        """Return the set positions in ascending order."""
        for index in range(len(self._offsets) - 1):
            start, end = self._offsets[index], self._offsets[index + 1]
            base = index << 8
            if end - start == _DENSE_CONTAINER_SIZE:
                for byte_index, byte in enumerate(self._data[start:end]):
                    for bit in range(8):
                        if byte & (0x80 >> bit):
                            yield base + (byte_index << 3) + bit
            else:
                for stored in self._data[start:end]:
                    yield base + stored


class MutableMumblingBitmap:
    """Mumbling bitmap that positions can be set in, serialized to the same bytes as the Java writer.

    Containers with fewer than 32 positions are written sparse, the rest dense.
    """

    # container index to its 32-byte dense bit set; position 0 is the most significant bit of the first byte
    _containers: dict[int, bytearray]

    def __init__(self) -> None:
        self._containers = {}

    def set(self, pos: int) -> bool:
        """Set the bit at pos and return whether it was unset."""
        if not 0 <= pos < _MAX_CARDINALITY:
            raise ValueError(f"Cannot set invalid bit position: {pos} (must be in [0, {_MAX_CARDINALITY}))")
        container = self._container(pos >> 8)
        byte_index = (pos & 0xFF) >> 3
        bit = 0x80 >> (pos & 7)
        if container[byte_index] & bit:
            return False
        container[byte_index] |= bit
        return True

    def merge(self, bitmap: "MumblingBitmap | MutableMumblingBitmap") -> None:
        """Set every bit that is set in bitmap."""
        if isinstance(bitmap, MutableMumblingBitmap):
            for index, other in bitmap._containers.items():
                bits = int.from_bytes(other, byteorder="big")
                # an empty container adds no positions
                if bits:
                    container = self._container(index)
                    merged = int.from_bytes(container, byteorder="big") | bits
                    container[:] = merged.to_bytes(_DENSE_CONTAINER_SIZE, byteorder="big")
            return

        for index in range(len(bitmap._offsets) - 1):
            start, end = bitmap._offsets[index], bitmap._offsets[index + 1]
            if end - start == _DENSE_CONTAINER_SIZE:
                current = self._containers.get(index, bytes(_DENSE_CONTAINER_SIZE))
                merged = int.from_bytes(current, byteorder="big") | int.from_bytes(bitmap._data[start:end], byteorder="big")
                if merged.bit_count() < _DENSE_CONTAINER_SIZE:
                    raise ValueError(f"Cannot merge dense container {index} with fewer than {_DENSE_CONTAINER_SIZE} positions")
                self._container(index)[:] = merged.to_bytes(_DENSE_CONTAINER_SIZE, byteorder="big")
            elif start != end:
                container = self._container(index)
                for stored in bitmap._data[start:end]:
                    container[stored >> 3] |= 0x80 >> (stored & 7)

    def serialize(self) -> bytes:
        """Return the bitmap serialized in format version 1."""
        container_count = max(self._containers) + 1 if self._containers else 0
        descriptors = [0] * container_count
        containers = bytearray()
        cardinality = 0
        for index in sorted(self._containers):
            bits = int.from_bytes(self._containers[index], byteorder="big")
            count = bits.bit_count()
            cardinality += count
            if count >= _DENSE_CONTAINER_SIZE:
                descriptors[index] = _DENSE_CONTAINER_SIZE
                containers += self._containers[index]
            else:
                descriptors[index] = count
                while bits:
                    # the highest set bit is the lowest position
                    pos_in_container = _CONTAINER_SIZE - bits.bit_length()
                    containers.append(pos_in_container)
                    bits ^= 1 << (_CONTAINER_SIZE - 1 - pos_in_container)

        header = bytes([_VERSION]) + cardinality.to_bytes(3, byteorder="little") + container_count.to_bytes(2, byteorder="little")
        return header + _encode_descriptors(descriptors) + containers

    def _container(self, index: int) -> bytearray:
        container = self._containers.get(index)
        if container is None:
            container = self._containers[index] = bytearray(_DENSE_CONTAINER_SIZE)
        return container


def _decode_descriptors(data: bytes, offset: int, count: int) -> tuple[list[int], int]:
    """PFOR-decode count values starting at offset and return them with the bytes read."""
    values: list[int] = []
    bytes_read = 0
    while len(values) < count:
        chunk, chunk_bytes = _decode_chunk(data, offset + bytes_read, min(_CHUNK_SIZE, count - len(values)))
        values.extend(chunk)
        bytes_read += chunk_bytes
    return values, bytes_read


def _decode_chunk(data: bytes, offset: int, count: int) -> tuple[list[int], int]:
    """Decode one PFOR chunk of count values and return them with the bytes read."""
    if offset + _CHUNK_HEADER_SIZE > len(data):
        raise ValueError(f"Truncated Mumbling bitmap: chunk header at byte {offset}")

    b1 = data[offset] & 0x0F
    b2 = data[offset] >> 4
    exception_count = data[offset + 1]
    base = data[offset + 2]
    if b1 + b2 > _MAX_BIT_WIDTH:
        raise ValueError(f"Invalid PFOR chunk at byte {offset}: bit widths {b1} and {b2} sum to more than {_MAX_BIT_WIDTH}")
    if b1 == _MAX_BIT_WIDTH and exception_count > 0:
        raise ValueError(f"Invalid PFOR chunk at byte {offset}: {exception_count} exceptions with {b1}-bit values")
    if exception_count > count:
        raise ValueError(f"Invalid PFOR chunk at byte {offset}: {exception_count} exceptions for {count} values")

    bytes_read = _CHUNK_HEADER_SIZE
    values, size = _unpack_bits(data, offset + bytes_read, b1, count)
    bytes_read += size

    if exception_count > 0:
        exception_offsets, size = _unpack_bits(data, offset + bytes_read, 8, exception_count)
        bytes_read += size
        exception_values, size = _unpack_bits(data, offset + bytes_read, b2, exception_count)
        bytes_read += size
        for exception_offset, exception_value in zip(exception_offsets, exception_values, strict=True):
            if exception_offset >= count:
                raise ValueError(f"Invalid PFOR chunk at byte {offset}: exception offset {exception_offset} >= {count}")
            values[exception_offset] |= exception_value << b1

    return [value + base for value in values], bytes_read


def _unpack_bits(data: bytes, offset: int, width: int, count: int) -> tuple[list[int], int]:
    """Read count MSB-first values of width bits and return them with the bytes read."""
    if width == 0:
        return [0] * count, 0

    size = (count * width + 7) // 8
    if offset + size > len(data):
        raise ValueError(f"Truncated Mumbling bitmap: bit-packed section at byte {offset} needs {size} bytes")

    packed = int.from_bytes(data[offset : offset + size], byteorder="big")
    total_bits = size * 8
    mask = (1 << width) - 1
    return [(packed >> (total_bits - (i + 1) * width)) & mask for i in range(count)], size


def _encode_descriptors(values: list[int]) -> bytes:
    """PFOR-encode unsigned byte values."""
    out = bytearray()
    for start in range(0, len(values), _CHUNK_SIZE):
        out += _encode_chunk(values[start : start + _CHUNK_SIZE])
    return bytes(out)


def _encode_chunk(values: list[int]) -> bytes:
    """Encode one PFOR chunk of 1 to 256 values with the primary bit width that minimizes the size."""
    base = min(values)
    normalized = [value - base for value in values]
    max_width = max(normalized).bit_length()
    # exception_counts[width] is the number of values wider than width bits
    exception_counts = [sum(1 for value in normalized if value >> width) for width in range(max_width + 1)]

    def encoded_size(width: int) -> int:
        exceptions = exception_counts[width]
        return _bytes_for_bits(len(values) * width) + exceptions + _bytes_for_bits(exceptions * (max_width - width))

    # ties go to the larger width to reduce exceptions
    b1 = min(range(max_width + 1), key=lambda width: (encoded_size(width), -width))

    # 8-bit primary values store the original values with b2, e and m set to 0
    if b1 == _MAX_BIT_WIDTH:
        return bytes([_MAX_BIT_WIDTH, 0, 0]) + bytes(values)

    b2 = max_width - b1
    exception_count = exception_counts[b1]
    out = bytearray([(b2 << 4) | b1, exception_count, base])
    out += _pack_bits(normalized, b1)
    if exception_count > 0:
        exception_offsets = [i for i, value in enumerate(normalized) if value >> b1]
        out += bytes(exception_offsets)
        out += _pack_bits([normalized[i] >> b1 for i in exception_offsets], b2)
    return bytes(out)


def _pack_bits(values: list[int], width: int) -> bytes:
    """Pack the low width bits of values MSB-first, padded with zeros to a whole byte."""
    if width == 0:
        return b""

    packed = 0
    mask = (1 << width) - 1
    for value in values:
        packed = (packed << width) | (value & mask)
    size = _bytes_for_bits(len(values) * width)
    return (packed << (size * 8 - len(values) * width)).to_bytes(size, byteorder="big")


def _bytes_for_bits(bits: int) -> int:
    return (bits + 7) // 8
