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
# pylint:disable=redefined-outer-name


import gc
import logging
import warnings
from collections.abc import Generator
from concurrent.futures import ThreadPoolExecutor
from pathlib import PosixPath

import pytest
from pytest_mock import MockerFixture

from pyiceberg.catalog import Catalog, MetastoreCatalog, load_catalog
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


def test_load_catalog_impl_wrong_type() -> None:
    with pytest.raises(ValueError, match="py-catalog-impl should be a subclass of Catalog"):
        load_catalog("catalog", **{"py-catalog-impl": "pyiceberg.io.FileIO"})


def test_load_catalog_impl_does_not_exist() -> None:
    with pytest.raises(ValueError) as exc_info:
        load_catalog("catalog", **{"py-catalog-impl": "pyiceberg.does.not.exist.Catalog"})

    assert "Could not initialize Catalog: pyiceberg.does.not.exist.Catalog" in str(exc_info.value)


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
