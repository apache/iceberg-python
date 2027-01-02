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
import importlib
from os import path
from unittest.mock import patch

import pytest

from pyiceberg.avro.codecs import zstandard_codec
from pyiceberg.avro.codecs.zstandard_codec import ZStandardCodec
from pyiceberg.table.puffin import MAGIC_BYTES, PuffinFile
from pyiceberg.utils import _zstd


def _open_file(file: str) -> bytes:
    cur_dir = path.dirname(path.realpath(__file__))
    with open(f"{cur_dir}/puffin/{file}", "rb") as f:
        return f.read()


def test_read_empty_uncompressed() -> None:
    puffin_bytes = _open_file("v1/empty-puffin-uncompressed.bin")
    pf = PuffinFile(puffin_bytes)

    assert pf.footer.blobs == []
    assert pf.footer.properties == {}


def test_read_compressed_zstd() -> None:
    puffin_bytes = _open_file("v1/sample-metric-data-compressed-zstd.bin")
    pf = PuffinFile(puffin_bytes)

    assert pf.footer.properties == {"created-by": "Test 1234"}
    assert len(pf.footer.blobs) == 2

    blob1 = pf.footer.blobs[0]
    assert blob1.type == "some-blob"
    assert blob1.fields == [1]
    assert blob1.snapshot_id == 2
    assert blob1.sequence_number == 1
    assert blob1.compression_codec == "zstd"
    assert pf.get_blob_payload(blob1) == b"abcdefghi"

    blob2 = pf.footer.blobs[1]
    assert blob2.type == "some-other-blob"
    assert blob2.fields == [2]
    assert blob2.compression_codec == "zstd"
    assert pf.get_blob_payload(blob2) == (
        b"some blob \x00 binary data \xf0\x9f\xa4\xaf that is not very very very very very very long, is it?"
    )


def test_read_two_blobs_uncompressed() -> None:
    puffin_bytes = _open_file("v1/sample-metric-data-uncompressed.bin")
    pf = PuffinFile(puffin_bytes)

    assert pf.footer.properties == {"created-by": "Test 1234"}
    assert len(pf.footer.blobs) == 2

    blob1 = pf.footer.blobs[0]
    assert blob1.type == "some-blob"
    assert blob1.fields == [1]
    assert blob1.snapshot_id == 2
    assert blob1.sequence_number == 1
    assert blob1.compression_codec is None
    assert pf.get_blob_payload(blob1) == b"abcdefghi"

    blob2 = pf.footer.blobs[1]
    assert blob2.type == "some-other-blob"
    assert blob2.fields == [2]
    assert blob2.compression_codec is None
    assert pf.get_blob_payload(blob2) == (
        b"some blob \x00 binary data \xf0\x9f\xa4\xaf that is not very very very very very very long, is it?"
    )


def test_zstd_without_backend_raises_on_use() -> None:
    try:
        with patch.dict("sys.modules", {"compression": None, "compression.zstd": None, "zstandard": None}):
            importlib.reload(_zstd)
            importlib.reload(zstandard_codec)

            with pytest.raises(ImportError, match="Zstandard support not installed"):
                _zstd.compress(b"hello iceberg")

            with pytest.raises(ImportError, match="Zstandard support not installed"):
                _zstd.decompress(b"hello iceberg")

            with pytest.raises(ImportError, match="Zstandard support not installed"):
                ZStandardCodec.compress(b"hello iceberg")

            with pytest.raises(ImportError, match="Zstandard support not installed"):
                ZStandardCodec.decompress(b"hello iceberg")

            puffin_bytes = _open_file("v1/sample-metric-data-compressed-zstd.bin")
            pf = PuffinFile(puffin_bytes)
            with pytest.raises(ImportError, match="Zstandard support not installed"):
                pf.get_blob_payload(pf.footer.blobs[0])
    finally:
        importlib.reload(_zstd)
        importlib.reload(zstandard_codec)


def test_rejects_short_puffin_file() -> None:
    for data in (
        MAGIC_BYTES,
        MAGIC_BYTES + b"\x00" * 7 + MAGIC_BYTES,
        MAGIC_BYTES + b"\x00" * 8 + MAGIC_BYTES,
        MAGIC_BYTES + b"\x00" * 11 + MAGIC_BYTES,
    ):
        with pytest.raises(ValueError, match=f"Invalid Puffin file: expected at least 20 bytes, got {len(data)}"):
            PuffinFile(data)


def test_rejects_invalid_footer_payload_size() -> None:
    base = _open_file("v1/empty-puffin-uncompressed.bin")
    for bad_size in (-1, len(base) - 19):
        corrupted = base[:-12] + bad_size.to_bytes(4, byteorder="little", signed=True) + base[-8:]
        with pytest.raises(ValueError, match=f"Invalid Puffin footer payload size: {bad_size}"):
            PuffinFile(corrupted)


def test_rejects_missing_footer_start_magic() -> None:
    base = _open_file("v1/empty-puffin-uncompressed.bin")
    footer_payload_size = int.from_bytes(base[-12:-8], byteorder="little", signed=True)
    footer_start = len(base) - footer_payload_size - 16
    corrupted = base[:footer_start] + b"BAD!" + base[footer_start + 4 :]
    with pytest.raises(ValueError, match="Invalid Puffin file: missing footer start magic"):
        PuffinFile(corrupted)
