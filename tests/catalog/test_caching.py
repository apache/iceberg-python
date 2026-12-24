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


from collections.abc import Generator
from pathlib import PosixPath

import pytest

from pyiceberg.catalog import load_catalog
from pyiceberg.catalog.caching import CachingCatalog
from pyiceberg.catalog.memory import InMemoryCatalog
from pyiceberg.exceptions import NoSuchTableError, TableAlreadyExistsError
from pyiceberg.io import WAREHOUSE
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, StringType


@pytest.fixture
def catalog(tmp_path: PosixPath) -> Generator[InMemoryCatalog, None, None]:
    catalog = InMemoryCatalog("test.in_memory.catalog", **{WAREHOUSE: tmp_path.absolute().as_posix()})
    yield catalog
    catalog.close()


TEST_SCHEMA = Schema(NestedField(1, "name", StringType(), required=False))


def test_load_catalog_with_cache() -> None:
    with load_catalog("catalog", type="in-memory") as catalog:
        assert isinstance(catalog, InMemoryCatalog)
    with load_catalog("catalog", type="in-memory", **{"cache-enabled": "true"}) as catalog:
        assert isinstance(catalog, CachingCatalog)
    with load_catalog("catalog", type="in-memory", **{"cache-enabled": "true", "cache.expiration-interval-ms": "0"}) as catalog:
        assert isinstance(catalog, InMemoryCatalog)


def test_caching_catalog_zero_expiration(catalog: InMemoryCatalog) -> None:
    with pytest.raises(ValueError, match=r"When cache\.expiration-interval-ms is set to 0, the catalog cache should be disabled"):
        CachingCatalog(catalog, expiration_interval_ms=0)


def test_caching_catalog_load_table(catalog: InMemoryCatalog) -> None:
    caching_catalog = CachingCatalog(catalog)
    catalog.create_namespace("db")
    catalog.create_table("db.tbl", TEST_SCHEMA)

    table = caching_catalog.load_table("db.tbl")
    assert caching_catalog.load_table(("db", "tbl")) is table
    assert caching_catalog.table_exists("db.tbl")

    # A commit outside of the cached instance is not visible until the entry is invalidated
    catalog.load_table("db.tbl").transaction().set_properties(key="value").commit_transaction()
    assert "key" not in caching_catalog.load_table("db.tbl").properties

    caching_catalog.invalidate_table("db.tbl")
    reloaded = caching_catalog.load_table("db.tbl")
    assert reloaded is not table
    assert reloaded.properties["key"] == "value"


def test_caching_catalog_commit_through_cached_table(catalog: InMemoryCatalog) -> None:
    caching_catalog = CachingCatalog(catalog)
    catalog.create_namespace("db")
    caching_catalog.create_table("db.tbl", TEST_SCHEMA)

    caching_catalog.load_table("db.tbl").transaction().set_properties(key="value").commit_transaction()
    assert caching_catalog.load_table("db.tbl").properties["key"] == "value"


def test_caching_catalog_expiration(catalog: InMemoryCatalog) -> None:
    now = [0.0]
    caching_catalog = CachingCatalog(catalog, expiration_interval_ms=1_000, timer=lambda: now[0])
    catalog.create_namespace("db")
    catalog.create_table("db.tbl", TEST_SCHEMA)

    table = caching_catalog.load_table("db.tbl")
    # An access resets the expiration
    now[0] = 0.9
    assert caching_catalog.load_table("db.tbl") is table
    now[0] = 1.8
    assert caching_catalog.load_table("db.tbl") is table

    now[0] = 2.9
    assert caching_catalog.load_table("db.tbl") is not table


def test_caching_catalog_case_sensitivity(catalog: InMemoryCatalog) -> None:
    catalog.create_namespace("db")
    catalog.create_table("db.tbl", TEST_SCHEMA)

    case_sensitive = CachingCatalog(catalog)
    with pytest.raises(NoSuchTableError):
        case_sensitive.load_table("DB.TBL")

    case_insensitive = CachingCatalog(catalog, case_sensitive=False)
    assert case_insensitive.load_table("DB.TBL") is case_insensitive.load_table("db.tbl")


def test_caching_catalog_create_table(catalog: InMemoryCatalog) -> None:
    caching_catalog = CachingCatalog(catalog)
    catalog.create_namespace("db")

    table = caching_catalog.create_table("db.tbl", TEST_SCHEMA)
    assert caching_catalog.load_table("db.tbl") is table
    with pytest.raises(TableAlreadyExistsError, match=r"Table already exists: db\.tbl"):
        caching_catalog.create_table("db.tbl", TEST_SCHEMA)
    assert caching_catalog.create_table_if_not_exists("db.tbl", TEST_SCHEMA) is table


def test_caching_catalog_invalidates_on_change(catalog: InMemoryCatalog) -> None:
    caching_catalog = CachingCatalog(catalog)
    catalog.create_namespace("db")

    caching_catalog.create_table("db.tbl", TEST_SCHEMA)
    caching_catalog.drop_table("db.tbl")
    assert not caching_catalog.table_exists("db.tbl")

    caching_catalog.create_table("db.tbl", TEST_SCHEMA)
    caching_catalog.purge_table("db.tbl")
    assert not caching_catalog.table_exists("db.tbl")

    metadata_location = caching_catalog.create_table("db.tbl", TEST_SCHEMA).metadata_location
    caching_catalog.rename_table("db.tbl", "db.renamed")
    assert not caching_catalog.table_exists("db.tbl")

    table = caching_catalog.load_table("db.renamed")
    # Drop through the wrapped catalog to keep the cached entry
    catalog.drop_table("db.renamed")
    caching_catalog.register_table("db.renamed", metadata_location)
    assert caching_catalog.load_table("db.renamed") is not table


def test_caching_catalog_invalidates_on_failed_drop(catalog: InMemoryCatalog) -> None:
    caching_catalog = CachingCatalog(catalog)
    catalog.create_namespace("db")
    catalog.create_table("db.tbl", TEST_SCHEMA)

    caching_catalog.load_table("db.tbl")
    catalog.drop_table("db.tbl")
    with pytest.raises(NoSuchTableError):
        caching_catalog.drop_table("db.tbl")
    assert not caching_catalog.table_exists("db.tbl")


def test_caching_catalog_rename_invalidates_target(catalog: InMemoryCatalog) -> None:
    caching_catalog = CachingCatalog(catalog)
    catalog.create_namespace("db")
    catalog.create_table("db.source", TEST_SCHEMA)
    catalog.create_table("db.target", TEST_SCHEMA)

    stale = caching_catalog.load_table("db.target")
    catalog.drop_table("db.target")
    renamed = caching_catalog.rename_table("db.source", "db.target")
    assert caching_catalog.load_table("db.target").metadata.table_uuid == renamed.metadata.table_uuid != stale.metadata.table_uuid
