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
import pickle
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, cast
from unittest.mock import patch

import pyarrow as pa
import pytest

from pyiceberg.catalog import Catalog
from pyiceberg.io import (
    IO_MANIFEST_CACHE_ENABLED,
    IO_MANIFEST_CACHE_EXPIRATION_INTERVAL_MS,
    IO_MANIFEST_CACHE_MAX_CONTENT_LENGTH,
    IO_MANIFEST_CACHE_MAX_TOTAL_BYTES,
    FileIO,
)
from pyiceberg.io.fsspec import FsspecFileIO
from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.manifest import _open_metadata_file


def _count_reads(io: FileIO, location: str) -> int:
    """Open a file twice and return how often it was read from storage."""
    with patch.object(io, "new_input", side_effect=io.new_input) as new_input:
        for _ in range(2):
            with _open_metadata_file(io, location).open() as stream:
                assert stream.read() == b"1234"
    return new_input.call_count


@pytest.fixture
def metadata_file(tmp_path: Path) -> str:
    path = tmp_path / "manifest.avro"
    path.write_bytes(b"1234")
    return str(path)


def test_cache_disabled_by_default() -> None:
    assert PyArrowFileIO().read_cached is None


def test_cache_reads_file_once(metadata_file: str) -> None:
    assert _count_reads(PyArrowFileIO({IO_MANIFEST_CACHE_ENABLED: "true"}), metadata_file) == 1


def test_cache_skips_files_over_the_limits(metadata_file: str) -> None:
    for limit in (IO_MANIFEST_CACHE_MAX_CONTENT_LENGTH, IO_MANIFEST_CACHE_MAX_TOTAL_BYTES):
        io = PyArrowFileIO({IO_MANIFEST_CACHE_ENABLED: "true", limit: "3"})
        assert _count_reads(io, metadata_file) == 2, limit


def test_cache_expires_entries(metadata_file: str) -> None:
    io = PyArrowFileIO({IO_MANIFEST_CACHE_ENABLED: "true", IO_MANIFEST_CACHE_EXPIRATION_INTERVAL_MS: "1"})

    with patch.object(io, "new_input", side_effect=io.new_input) as new_input:
        _open_metadata_file(io, metadata_file)
        # Longer than the 15.6 ms steps of time.monotonic() on Windows before Python 3.13
        time.sleep(0.05)
        _open_metadata_file(io, metadata_file)

    assert new_input.call_count == 2


def test_cache_is_thread_safe(tmp_path: Path) -> None:
    locations = []
    for i in range(50):
        path = tmp_path / f"manifest-{i}.avro"
        path.write_bytes(b"1234")
        locations.append(str(path))

    # Too small for all files and short-lived, so entries are evicted and expire while other threads read them
    io = PyArrowFileIO(
        {
            IO_MANIFEST_CACHE_ENABLED: "true",
            IO_MANIFEST_CACHE_MAX_TOTAL_BYTES: "160",
            IO_MANIFEST_CACHE_MAX_CONTENT_LENGTH: "10",
            IO_MANIFEST_CACHE_EXPIRATION_INTERVAL_MS: "5",
        }
    )

    def read_through_cache() -> None:
        for i in range(4_000):
            with _open_metadata_file(io, locations[i % 50]).open() as stream:
                assert stream.read() == b"1234"

    switch_interval = sys.getswitchinterval()
    # Switch threads often, so the cache operations of the threads interleave
    sys.setswitchinterval(1e-6)
    try:
        with ThreadPoolExecutor(max_workers=3) as executor:
            futures = [executor.submit(read_through_cache) for _ in range(3)]
            for future in futures:
                future.result()
    finally:
        sys.setswitchinterval(switch_interval)


def test_cache_is_not_pickled(metadata_file: str) -> None:
    properties = {IO_MANIFEST_CACHE_ENABLED: "true"}
    for file_io in (PyArrowFileIO(properties), FsspecFileIO(properties)):
        assert _count_reads(file_io, metadata_file) == 1

        restored = pickle.loads(pickle.dumps(file_io))

        # The copy starts with an empty cache, so it reads the file once more
        assert _count_reads(restored, metadata_file) == 1


def test_manifest_list_is_read_once(catalog: Catalog) -> None:
    catalog.create_namespace("default")
    table = catalog.create_table("default.cached_manifest_list", schema=pa.schema([pa.field("x", pa.int64())]))
    table.append(pa.table({"x": [1, 2, 3]}))

    snapshot = table.current_snapshot()
    assert snapshot is not None

    io = PyArrowFileIO({IO_MANIFEST_CACHE_ENABLED: "true"})
    with patch.object(io, "new_input", side_effect=io.new_input) as new_input:
        snapshot.manifests(io)
        snapshot.manifests(io)

    assert new_input.call_count == 1


def test_manifest_entries_are_read_once(catalog: Catalog) -> None:
    catalog.create_namespace("default")
    table = catalog.create_table("default.cached_manifest", schema=pa.schema([pa.field("x", pa.int64())]))
    table.append(pa.table({"x": [1, 2, 3]}))

    snapshot = table.current_snapshot()
    assert snapshot is not None

    io = PyArrowFileIO({IO_MANIFEST_CACHE_ENABLED: "true"})
    manifest = snapshot.manifests(io)[0]

    with patch.object(io, "new_input", side_effect=io.new_input) as new_input:
        manifest.fetch_manifest_entry(io)
        manifest.fetch_manifest_entry(io)

    assert new_input.call_count == 1


def test_reads_are_not_cached_when_disabled(catalog: Catalog) -> None:
    catalog.create_namespace("default")
    table = catalog.create_table("default.uncached_manifest", schema=pa.schema([pa.field("x", pa.int64())]))
    table.append(pa.table({"x": [1, 2, 3]}))

    snapshot = table.current_snapshot()
    assert snapshot is not None

    io = PyArrowFileIO()
    with patch.object(io, "new_input", side_effect=io.new_input) as new_input:
        snapshot.manifests(io)
        snapshot.manifests(io)

    assert new_input.call_count == 2


class _PublicAttributesFileIO:
    """Forwards only the public attributes of a FileIO, like the wrapper Polars puts on the FileIO of a scan."""

    def __init__(self, io: FileIO) -> None:
        self._io = io

    def __getattr__(self, name: str) -> Any:
        if name.startswith("_"):
            raise AttributeError(name)
        return getattr(self._io, name)


@pytest.mark.parametrize("enabled, reads", [("false", 4), ("true", 2)])
def test_scan_is_planned_through_a_file_io_wrapper(catalog: Catalog, enabled: str, reads: int) -> None:
    catalog.create_namespace("default")
    table = catalog.create_table("default.wrapped_file_io", schema=pa.schema([pa.field("x", pa.int64())]))
    table.append(pa.table({"x": [1, 2, 3]}))

    # Planning twice reads the manifest list and the manifest twice each, or once each through the cache
    io = PyArrowFileIO({IO_MANIFEST_CACHE_ENABLED: enabled})
    scan = table.scan()
    scan.io = cast(FileIO, _PublicAttributesFileIO(io))
    with patch.object(io, "new_input", side_effect=io.new_input) as new_input:
        for _ in range(2):
            assert len(list(scan.plan_files())) == 1

    assert new_input.call_count == reads


def test_cache_properties_are_read_from_table_properties(catalog: Catalog) -> None:
    catalog.create_namespace("default")
    catalog.create_table(
        "default.cache_properties",
        schema=pa.schema([pa.field("x", pa.int64())]),
        # Enabled, but too small to keep the manifest list
        properties={IO_MANIFEST_CACHE_ENABLED: "true", IO_MANIFEST_CACHE_MAX_CONTENT_LENGTH: "1"},
    ).append(pa.table({"x": [1, 2, 3]}))

    table = catalog.load_table("default.cache_properties")
    snapshot = table.current_snapshot()
    assert snapshot is not None
    assert table.io.read_cached is not None

    with patch.object(table.io, "new_input", side_effect=table.io.new_input) as new_input:
        snapshot.manifests(table.io)
        snapshot.manifests(table.io)

    assert new_input.call_count == 2


@pytest.mark.parametrize("enabled", ["false", "0", ""])
def test_cache_stays_disabled_when_property_is_not_truthy(enabled: str) -> None:
    assert PyArrowFileIO({IO_MANIFEST_CACHE_ENABLED: enabled}).read_cached is None
