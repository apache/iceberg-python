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
from os import path

import pytest
from pytest_mock import MockFixture

from pyiceberg.exceptions import NotInstalledError
from pyiceberg.table.puffin import MAGIC_BYTES, PuffinFile
from pyiceberg.table.theta_sketch import theta_sketches_from_puffin_file

pytest.importorskip("datasketches")

from datasketches import compact_theta_sketch, update_theta_sketch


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
    # Puffin layout: magic(4) + blobs + magic(4) + footer_json + footer_size(4) + flags(4) + magic(4)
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
    return MAGIC_BYTES + payload + MAGIC_BYTES + footer_json + footer_size_bytes + flags + MAGIC_BYTES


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
