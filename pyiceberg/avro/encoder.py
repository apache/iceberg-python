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
from collections.abc import Mapping
from typing import Any
from uuid import UUID

from pyiceberg.avro import STRUCT_DOUBLE, STRUCT_FLOAT
from pyiceberg.io import OutputStream
from pyiceberg.typedef import UTF8

_SINGLE_BYTES: tuple[bytes, ...] = tuple(bytes([i]) for i in range(128))


class BinaryEncoder:
    """Encodes Python physical types into bytes."""

    _output_stream: OutputStream

    def __init__(self, output_stream: OutputStream) -> None:
        self._output_stream = output_stream

    def write(self, b: bytes) -> None:
        self._output_stream.write(b)

    def write_boolean(self, boolean: bool) -> None:
        """Write a boolean as a single byte whose value is either 0 (false) or 1 (true).

        Args:
            boolean: The boolean to write.
        """
        self.write(b"\x01" if boolean else b"\x00")

    def write_int(self, integer: int) -> None:
        """Integer and long values are written using variable-length zig-zag coding."""
        datum = (integer << 1) ^ (integer >> 63)
        if (datum & ~0x7F) == 0:
            self.write(_SINGLE_BYTES[datum])
            return
        buf = bytearray()
        while (datum & ~0x7F) != 0:
            buf.append((datum & 0x7F) | 0x80)
            datum >>= 7
        buf.append(datum)
        self.write(bytes(buf))

    def write_int_int_map(self, val: Mapping[int, int]) -> None:
        """Encode a mapping of int/long keys to int/long values in a single buffered write."""
        n = len(val)
        if n == 0:
            self.write(_SINGLE_BYTES[0])
            return
        buf = bytearray()
        append = buf.append
        # Zig-zag varint encoding is inlined below to avoid per-element Python call overhead.
        datum = (n << 1) ^ (n >> 63)
        while (datum & ~0x7F) != 0:
            append((datum & 0x7F) | 0x80)
            datum >>= 7
        append(datum)
        for k, v in val.items():
            datum = (k << 1) ^ (k >> 63)
            while (datum & ~0x7F) != 0:
                append((datum & 0x7F) | 0x80)
                datum >>= 7
            append(datum)
            datum = (v << 1) ^ (v >> 63)
            while (datum & ~0x7F) != 0:
                append((datum & 0x7F) | 0x80)
                datum >>= 7
            append(datum)
        append(0)
        self.write(bytes(buf))

    def write_int_bytes_map(self, val: Mapping[int, bytes]) -> None:
        """Encode a mapping of int/long keys to bytes values in a single buffered write."""
        n = len(val)
        if n == 0:
            self.write(_SINGLE_BYTES[0])
            return
        buf = bytearray()
        append = buf.append
        extend = buf.extend
        datum = (n << 1) ^ (n >> 63)
        while (datum & ~0x7F) != 0:
            append((datum & 0x7F) | 0x80)
            datum >>= 7
        append(datum)
        for k, v in val.items():
            datum = (k << 1) ^ (k >> 63)
            while (datum & ~0x7F) != 0:
                append((datum & 0x7F) | 0x80)
                datum >>= 7
            append(datum)
            lv = len(v)
            datum = (lv << 1) ^ (lv >> 63)
            while (datum & ~0x7F) != 0:
                append((datum & 0x7F) | 0x80)
                datum >>= 7
            append(datum)
            extend(v)
        append(0)
        self.write(bytes(buf))

    def write_float(self, f: float) -> None:
        """Write a float as 4 bytes."""
        self.write(STRUCT_FLOAT.pack(f))

    def write_double(self, f: float) -> None:
        """Write a double as 8 bytes."""
        self.write(STRUCT_DOUBLE.pack(f))

    def write_bytes(self, b: bytes) -> None:
        """Bytes are encoded as a long followed by that many bytes of data."""
        self.write_int(len(b))
        self.write(b)

    def write_utf8(self, s: str) -> None:
        """Encode a string as a long followed by that many bytes of UTF-8 encoded character data."""
        self.write_bytes(s.encode(UTF8))

    def write_uuid(self, uuid: UUID) -> None:
        """Write UUID as a fixed[16].

        The uuid logical type represents a random generated universally unique identifier (UUID).
        An uuid logical type annotates an Avro string. The string has to conform with RFC-4122.
        """
        if len(uuid.bytes) != 16:
            raise ValueError(f"Expected UUID to have 16 bytes, got: len({uuid.bytes!r})")
        return self.write(uuid.bytes)

    def write_unknown(self, _: Any) -> None:
        """Nulls are written as 0 bytes in avro, so we do nothing."""
