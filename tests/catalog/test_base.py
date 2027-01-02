#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing,
#  software distributed under the License is distributed on an
#  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
#  KIND, either express or implied.  See the License for the
#  specific language governing permissions and limitations
#  under the License.


import gc
import logging
import warnings
from collections.abc import Generator
from concurrent.futures import ThreadPoolExecutor
from pathlib import PosixPath
from unittest.mock import MagicMock

import pytest
from pytest_mock import MockerFixture

from pyiceberg.catalog import Catalog, MetastoreCatalog, _location_contains, delete_data_files, load_catalog
from pyiceberg.catalog.memory import InMemoryCatalog
from pyiceberg.io import WAREHOUSE
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, StringType


@pytest.fixture
def catalog(tmp_path: PosixPath) -> Generator[Catalog, None, None]:
    catalog = InMemoryCatalog("test.in_memory.catalog", **{WAREHOUSE: tmp_path.absolute().as_posix(), "test.key": "test.value"})
    yield catalog
    catalog.close()


def test_load_catalog_in_memory() -> None:
    with load_catalog("catalog", type="in-memory") as catalog:
        assert isinstance(catalog, InMemoryCatalog)


def test_load_catalog_impl_not_full_path() -> None:
    with pytest.raises(ValueError) as exc_info:
        load_catalog("catalog", **{"py-catalog-impl": "CustomCatalog"})

    assert "py-catalog-impl should be full path (module.CustomCatalog), got: CustomCatalog" in str(exc_info.value)


def test_load_catalog_impl_does_not_exist() -> None:
    with pytest.raises(ValueError) as exc_info:
        load_catalog("catalog", **{"py-catalog-impl": "pyiceberg.does.not.exist.Catalog"})

    assert "Could not initialize Catalog: pyiceberg.does.not.exist.Catalog" in str(exc_info.value)


class NotACatalog:
    def __init__(self, name: str, **properties: str) -> None:
        raise AssertionError("Should not be instantiated")


def test_load_catalog_impl_not_a_catalog() -> None:
    for impl in (f"{__name__}.NotACatalog", "os.path.join"):
        with pytest.raises(ValueError, match=f"py-catalog-impl should be a subclass of Catalog, got: {impl}"):
            load_catalog("catalog", **{"py-catalog-impl": impl})


def test_load_catalog_impl_from_config(mocker: MockerFixture) -> None:
    mock_env_config = mocker.MagicMock()
    mock_env_config.get_catalog_config.return_value = {
        "py-catalog-impl": "pyiceberg.catalog.memory.InMemoryCatalog",
        "test.key": "test.value",
    }
    mocker.patch("pyiceberg.catalog.get_env_config", return_value=mock_env_config)

    with load_catalog("catalog") as catalog:
        assert isinstance(catalog, InMemoryCatalog)
        assert catalog.properties["test.key"] == "test.value"


def test_load_catalog_has_type_and_impl() -> None:
    with pytest.raises(ValueError) as exc_info:
        load_catalog("catalog", **{"py-catalog-impl": "pyiceberg.does.not.exist.Catalog", "type": "sql"})

    assert (
        "Must not set both catalog type and py-catalog-impl configurations, "
        "but found type sql and py-catalog-impl pyiceberg.does.not.exist.Catalog" in str(exc_info.value)
    )


def test_catalog_repr(catalog: InMemoryCatalog) -> None:
    s = repr(catalog)
    assert s == "test.in_memory.catalog (<class 'pyiceberg.catalog.memory.InMemoryCatalog'>)"


class TestCatalogClose:
    """Test catalog close functionality."""

    def test_in_memory_catalog_close(self, catalog: InMemoryCatalog) -> None:
        """Test that InMemoryCatalog close method works."""
        # Should not raise any exception
        catalog.close()

    def test_in_memory_catalog_context_manager(self, catalog: InMemoryCatalog) -> None:
        """Test that InMemoryCatalog works as a context manager."""
        with InMemoryCatalog("test") as cat:
            assert cat.name == "test"
            # Create a namespace and table to test functionality
            cat.create_namespace("test_db")
            schema = Schema(NestedField(1, "name", StringType(), required=True))
            cat.create_table(("test_db", "test_table"), schema)

        # InMemoryCatalog inherits close from SqlCatalog, so engine should be disposed
        assert hasattr(cat, "engine")

    def test_in_memory_catalog_cross_thread_use_and_close(self, tmp_path: PosixPath, caplog: pytest.LogCaptureFixture) -> None:
        """An InMemoryCatalog created in a worker thread can be used and closed cleanly on the main thread."""
        gc.collect()

        def create_in_worker() -> InMemoryCatalog:
            cat = InMemoryCatalog("test", warehouse=tmp_path.absolute().as_posix())
            cat.create_namespace("ns")
            return cat

        with ThreadPoolExecutor(max_workers=1) as executor:
            catalog = executor.submit(create_in_worker).result()
            assert executor.submit(catalog.list_namespaces).result() == [("ns",)]

        assert catalog.list_namespaces() == [("ns",)]

        with warnings.catch_warnings(record=True) as caught_warnings:
            warnings.simplefilter("always", ResourceWarning)
            with caplog.at_level(logging.ERROR, logger="sqlalchemy.pool"):
                catalog.close()

            pool_errors = [
                (record.exc_info[0], str(record.exc_info[1]))
                for record in caplog.records
                if record.exc_info and record.exc_info[0] is not None and record.exc_info[1] is not None
            ]
            del catalog
            gc.collect()

        assert pool_errors == []
        assert [str(w.message) for w in caught_warnings] == []


class TestPurgeTableMissingManifests:
    """Regression tests for skipping already-deleted manifests/manifest lists during purge."""

    def test_delete_data_files_skips_missing_manifest(self, caplog: pytest.LogCaptureFixture) -> None:
        io = MagicMock()

        missing_manifest = MagicMock()
        missing_manifest.manifest_path = "s3://bucket/missing-manifest.avro"
        missing_manifest.fetch_manifest_entry.side_effect = FileNotFoundError("already removed")

        live_entry = MagicMock()
        live_entry.data_file.file_path = "s3://bucket/data-1.parquet"
        live_manifest = MagicMock()
        live_manifest.manifest_path = "s3://bucket/live-manifest.avro"
        live_manifest.fetch_manifest_entry.return_value = [live_entry]

        with caplog.at_level(logging.DEBUG, logger="pyiceberg.catalog"):
            delete_data_files(io, [missing_manifest, live_manifest])

        io.delete.assert_called_once_with("s3://bucket/data-1.parquet")
        assert "s3://bucket/missing-manifest.avro" in caplog.text

    def test_delete_data_files_propagates_non_file_not_found_error(self) -> None:
        io = MagicMock()
        denied_manifest = MagicMock()
        denied_manifest.manifest_path = "s3://bucket/denied-manifest.avro"
        denied_manifest.fetch_manifest_entry.side_effect = PermissionError("access denied")

        with pytest.raises(PermissionError, match="access denied"):
            delete_data_files(io, [denied_manifest])

    def test_purge_table_skips_missing_manifest_list_and_deletes_remaining_files(
        self, catalog: InMemoryCatalog, mocker: MockerFixture, caplog: pytest.LogCaptureFixture
    ) -> None:
        io = MagicMock()
        mocker.patch("pyiceberg.catalog.load_file_io", return_value=io)

        missing_snapshot = MagicMock()
        missing_snapshot.manifest_list = "s3://bucket/snap-missing.avro"
        missing_snapshot.manifests.side_effect = FileNotFoundError("manifest list gone")

        live_entry = MagicMock()
        live_entry.data_file.file_path = "s3://bucket/data-live.parquet"
        live_manifest = MagicMock()
        live_manifest.manifest_path = "s3://bucket/manifest-live.avro"
        live_manifest.fetch_manifest_entry.return_value = [live_entry]

        live_snapshot = MagicMock()
        live_snapshot.manifest_list = "s3://bucket/snap-live.avro"
        live_snapshot.manifests.return_value = [live_manifest]

        prev_log = MagicMock()
        prev_log.metadata_file = "s3://bucket/v1.metadata.json"

        table = MagicMock()
        table.metadata_location = "s3://bucket/v2.metadata.json"
        table.encryption_manager = None
        table.metadata.snapshots = [missing_snapshot, live_snapshot]
        table.metadata.metadata_log = [prev_log]
        table.metadata.properties = {}
        table.metadata.location = "s3://bucket"

        mocker.patch.object(catalog, "load_table", return_value=table)
        drop_mock = mocker.patch.object(catalog, "drop_table")

        with caplog.at_level(logging.DEBUG, logger="pyiceberg.catalog"):
            catalog.purge_table(("db", "tbl"))

        drop_mock.assert_called_once_with(("db", "tbl"))
        deleted_paths = {call.args[0] for call in io.delete.call_args_list}
        assert deleted_paths == {
            "s3://bucket/data-live.parquet",
            "s3://bucket/manifest-live.avro",
            "s3://bucket/snap-live.avro",
            "s3://bucket/v1.metadata.json",
            "s3://bucket/v2.metadata.json",
        }
        assert "s3://bucket/snap-missing.avro" not in deleted_paths
        assert "s3://bucket/snap-missing.avro" in caplog.text

    def test_purge_table_propagates_non_file_not_found_manifest_list_error(
        self, catalog: InMemoryCatalog, mocker: MockerFixture
    ) -> None:
        io = MagicMock()
        mocker.patch("pyiceberg.catalog.load_file_io", return_value=io)

        denied_snapshot = MagicMock()
        denied_snapshot.manifest_list = "s3://bucket/snap-denied.avro"
        denied_snapshot.manifests.side_effect = PermissionError("forbidden")

        table = MagicMock()
        table.metadata_location = "s3://bucket/v1.metadata.json"
        table.encryption_manager = None
        table.metadata.snapshots = [denied_snapshot]
        table.metadata.metadata_log = []

        mocker.patch.object(catalog, "load_table", return_value=table)
        mocker.patch.object(catalog, "drop_table")

        with pytest.raises(PermissionError, match="forbidden"):
            catalog.purge_table(("db", "tbl"))


@pytest.mark.parametrize(
    "file_name, version",
    [
        ("00001-6c97e413-d51b-4538-ac70-12fe2a85cb83.metadata.json", 1),
        ("00001-6c97e413-d51b-4538-ac70-12fe2a85cb83.gz.metadata.json", 1),
        ("00001-6c97e413-d51b-4538-ac70-12fe2a85cb83.metadata.json.gz", 1),
        ("v1.metadata.json", -1),
    ],
)
def test_parse_metadata_version(file_name: str, version: int) -> None:
    assert MetastoreCatalog._parse_metadata_version(f"s3://bucket/db/tb/metadata/{file_name}") == version


def test_location_contains() -> None:
    location = "s3://bucket/warehouse/db/events"
    cases = [
        (location, f"{location}/data/00000-0.parquet", True),
        (location, f"{location}/metadata/snap-1.avro", True),
        (f"{location}/", f"{location}/data/00000-0.parquet", True),
        (location, "s3a://bucket/warehouse/db/events/data/00000-0.parquet", True),
        (location, "S3://bucket/warehouse/db/events/data/00000-0.parquet", True),
        ("abfs://c@acct.dfs.core.windows.net/db/events", "abfss://c@acct.dfs.core.windows.net/db/events/data/0.parquet", True),
        ("gs://bucket/warehouse/db/events", "gcs://bucket/warehouse/db/events/data/0.parquet", True),
        (location, "gs://bucket/warehouse/db/events/data/00000-0.parquet", True),
        ("file:///w/db/events", "/w/db/events/data/0.parquet", True),
        ("/w/db/events", "file:///w/db/events/data/0.parquet", True),
        ("file:///C:/w/db/events", "C:/w/db/events/data/0.parquet", True),
        # A shared name prefix is not containment
        (location, "s3://bucket/warehouse/db/events-backup/data/00000-0.parquet", False),
        (location, "s3://bucket/warehouse/db/eventsX", False),
        (location, location, False),
        ("file:///w/db/events", "/w/db/events-backup/0.parquet", False),
        ("C:/w/db/events", "D:/w/db/events/data/0.parquet", False),
        (location, "s3://other-bucket/warehouse/db/events/data/00000-0.parquet", False),
        ("abfss://c@acct.dfs.core.windows.net/db/events", "abfss://c@other.dfs.core.windows.net/db/events/data/0.parquet", False),
        (location, "s3://bucket/warehouse/db/Events/data/00000-0.parquet", False),
        (location, "s3://bucket/warehouse/db/events/../payroll/data/0.parquet", False),
        (location, "s3://bucket/warehouse/db/events/./data/0.parquet", False),
        (location, "s3://bucket/warehouse/db/events%2Fdata/0.parquet", False),
        # "?" and "#" are part of the path, so they can't hide a ".." segment
        (location, f"{location}/a#b", True),
        ("/w/db/events", "/w/db/events/a#/../../x", False),
        ("file:///w/db/events", "file:///w/db/events/a?/../../x", False),
        ("", "/w/x", False),
    ]
    for root, path, contained in cases:
        assert _location_contains(root, path) is contained, (root, path)


def test_delete_data_files_warns_once_about_files_outside_table_location(caplog: pytest.LogCaptureFixture) -> None:
    io = MagicMock()
    entries = []
    for i in range(12):
        entry = MagicMock()
        entry.data_file.file_path = f"s3://bucket/elsewhere/data-{i}.parquet"
        entries.append(entry)
    inside_entry = MagicMock()
    inside_entry.data_file.file_path = "s3://bucket/db/tbl/data/inside.parquet"
    manifest = MagicMock()
    manifest.fetch_manifest_entry.return_value = [*entries, inside_entry]

    with caplog.at_level(logging.WARNING, logger="pyiceberg.catalog"):
        delete_data_files(io, [manifest], table_locations=["s3://bucket/db/tbl"])

    # Files outside the table location are still deleted
    assert io.delete.call_count == 13
    warnings = [
        record.getMessage()
        for record in caplog.records
        if record.name == "pyiceberg.catalog" and record.levelno == logging.WARNING
    ]
    assert len(warnings) == 1
    assert "12 data file(s) outside the table location(s) s3://bucket/db/tbl" in warnings[0]
    for i in range(12):
        assert f"s3://bucket/elsewhere/data-{i}.parquet" in warnings[0]
    assert "inside.parquet" not in warnings[0]
