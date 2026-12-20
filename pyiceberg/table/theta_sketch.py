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

import struct
from typing import TYPE_CHECKING

import mmh3

from pyiceberg.exceptions import NotInstalledError
from pyiceberg.table.puffin import PuffinBlobMetadata, PuffinFile

if TYPE_CHECKING:
    from datasketches import compact_theta_sketch  # ty: ignore[missing-module-member]

BLOB_TYPE_APACHE_DATASKETCHES_THETA_V1 = "apache-datasketches-theta-v1"
NDV_PROPERTY = "ndv"

# Defaults of the DataSketches library, used by the Java implementation
_NOMINAL_ENTRIES = 4096
_DEFAULT_UPDATE_SEED = 9001
_DEFAULT_SEED_HASH = 0x93CC
_MAX_THETA = (1 << 63) - 1

_SERIAL_VERSION = 3
_COMPACT_FAMILY_ID = 3
_FLAG_READ_ONLY = 1 << 1
_FLAG_EMPTY = 1 << 2
_FLAG_COMPACT = 1 << 3
_FLAG_ORDERED = 1 << 4


class ThetaSketchBuilder:
    """Build a compact Theta sketch from serialized values, matching the result of a DataSketches union."""

    _hashes: set[int]
    _theta: int

    def __init__(self) -> None:
        self._hashes = set()
        self._theta = _MAX_THETA

    def update(self, value: bytes) -> None:
        hash_value = mmh3.hash64(value, seed=_DEFAULT_UPDATE_SEED, signed=False)[0] >> 1
        if 0 < hash_value < self._theta:
            self._hashes.add(hash_value)
            if len(self._hashes) > 2 * _NOMINAL_ENTRIES:
                self._trim()

    def _trim(self) -> None:
        if len(self._hashes) > _NOMINAL_ENTRIES:
            retained = sorted(self._hashes)
            self._theta = retained[_NOMINAL_ENTRIES]
            self._hashes = set(retained[:_NOMINAL_ENTRIES])

    def estimate(self) -> float:
        self._trim()
        return len(self._hashes) / (self._theta / _MAX_THETA)

    def serialize(self) -> bytes:
        """Serialize to the DataSketches compact, ordered sketch format."""
        self._trim()
        hashes = sorted(self._hashes)
        estimation_mode = self._theta < _MAX_THETA
        empty = not hashes and not estimation_mode
        if estimation_mode:
            preamble_longs = 3
        elif empty or len(hashes) == 1:
            preamble_longs = 1
        else:
            preamble_longs = 2

        flags = _FLAG_READ_ONLY | _FLAG_COMPACT | _FLAG_ORDERED | (_FLAG_EMPTY if empty else 0)
        out = struct.pack("<BBBBBBH", preamble_longs, _SERIAL_VERSION, _COMPACT_FAMILY_ID, 0, 0, flags, _DEFAULT_SEED_HASH)
        if preamble_longs > 1:
            out += struct.pack("<Ii", len(hashes), 0)
        if estimation_mode:
            out += struct.pack("<q", self._theta)
        return out + struct.pack(f"<{len(hashes)}q", *hashes)


def _theta_sketch_from_blob(blob: PuffinBlobMetadata, payload: bytes) -> compact_theta_sketch:
    try:
        from datasketches import compact_theta_sketch  # ty: ignore[missing-module-member]
    except ImportError as exc:
        raise NotInstalledError("Theta sketch support not installed: pip install 'pyiceberg[datasketches]'") from exc

    try:
        return compact_theta_sketch.deserialize(payload)
    except IndexError as exc:
        raise ValueError(f"Invalid Theta sketch payload for fields {blob.fields}: {exc}") from exc


def theta_sketches_from_puffin_file(puffin_file: PuffinFile) -> dict[int, compact_theta_sketch]:
    """Read all Theta sketch blobs from a Puffin file.

    Args:
        puffin_file: The Puffin file to read.

    Returns:
        The sketch of each single-field `apache-datasketches-theta-v1` blob, keyed by field ID.
        Blobs referencing multiple fields are skipped.

    Raises:
        NotInstalledError: If the `datasketches` extra is not installed.
        ValueError: If a payload is truncated or malformed, or two blobs reference the same field.
    """
    sketches: dict[int, compact_theta_sketch] = {}
    for blob in puffin_file.footer.blobs:
        if blob.type != BLOB_TYPE_APACHE_DATASKETCHES_THETA_V1 or len(blob.fields) != 1:
            continue
        sketch = _theta_sketch_from_blob(blob, puffin_file.get_blob_payload(blob))
        field_id = blob.fields[0]
        if field_id in sketches:
            raise ValueError(f"Multiple Theta sketch blobs for field: {field_id}")
        sketches[field_id] = sketch
    return sketches
