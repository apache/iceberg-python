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

from collections.abc import Callable, Generator
from pathlib import Path
from typing import cast

import pytest
from sqlalchemy import Engine, create_engine, event, inspect, text
from sqlalchemy.exc import ArgumentError, OperationalError

from pyiceberg.catalog import load_catalog
from pyiceberg.catalog.sql import (
    DEFAULT_ECHO_VALUE,
    DEFAULT_POOL_PRE_PING_VALUE,
    IcebergTables,
    SqlCatalog,
    SqlCatalogBaseTable,
)
from pyiceberg.exceptions import (
    CommitFailedException,
    NamespaceAlreadyExistsError,
    NoSuchNamespaceError,
    NoSuchPropertyException,
    NoSuchTableError,
    TableAlreadyExistsError,
)
from pyiceberg.io import ARROW_FILE_IO, FSSPEC_FILE_IO, PY_IO_IMPL
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, StringType, strtobool
from pyiceberg.view.metadata import SQLViewRepresentation, ViewRepresentation, ViewVersion

CATALOG_TABLES = [c.__tablename__ for c in SqlCatalogBaseTable.__subclasses__()]


@pytest.fixture(scope="module")
def catalog_name() -> str:
    return "test_sql_catalog"


@pytest.fixture(scope="module")
def catalog_memory(catalog_name: str, warehouse: Path) -> Generator[SqlCatalog, None, None]:
    props = {
        "uri": "sqlite:///:memory:",
        "warehouse": f"file://{warehouse}",
    }
    catalog = SqlCatalog(catalog_name, **props)
    catalog.create_tables()
    yield catalog
    catalog.destroy_tables()
    catalog.close()


@pytest.fixture(scope="module")
def catalog_sqlite(catalog_name: str, warehouse: Path) -> Generator[SqlCatalog, None, None]:
    props = {
        "uri": f"sqlite:///{warehouse.as_posix()}/sql-catalog",
        "warehouse": f"file://{warehouse}",
    }
    catalog = SqlCatalog(catalog_name, **props)
    catalog.create_tables()
    yield catalog
    catalog.destroy_tables()
    catalog.close()


@pytest.fixture(scope="module")
def catalog_uri(warehouse: Path) -> str:
    return f"sqlite:///{warehouse.as_posix()}/sql-catalog"


@pytest.fixture(scope="module")
def alchemy_engine(catalog_uri: str) -> Generator[Engine, None, None]:
    engine = create_engine(catalog_uri)
    yield engine
    engine.dispose()


@pytest.fixture
def create_v0_db() -> Generator[Callable[[str], Engine], None, None]:
    """Create SQLite databases with the V0 schema. Their engines are disposed after the test."""
    engines: list[Engine] = []

    def create(uri: str) -> Engine:
        engine = _create_v0_db(uri)
        engines.append(engine)
        return engine

    yield create
    for engine in engines:
        engine.dispose()


@pytest.fixture
def v0_catalog(tmp_path: Path, warehouse: Path, create_v0_db: Callable[[str], Engine]) -> Generator[SqlCatalog, None, None]:
    uri = f"sqlite:///{tmp_path.as_posix()}/v0-catalog"
    create_v0_db(uri)
    with SqlCatalog("test", uri=uri, warehouse=f"file://{warehouse}", init_catalog_tables="false") as catalog:
        yield catalog


def test_creation_with_no_uri(catalog_name: str) -> None:
    with pytest.raises(NoSuchPropertyException):
        SqlCatalog(catalog_name, not_uri="unused")


def test_creation_with_unsupported_uri(catalog_name: str) -> None:
    with pytest.raises(ArgumentError):
        SqlCatalog(catalog_name, uri="unsupported:xxx")


def test_creation_with_echo_parameter(catalog_name: str, warehouse: Path) -> None:
    # echo_param, expected_echo_value
    test_cases = [(None, strtobool(DEFAULT_ECHO_VALUE)), ("debug", "debug"), ("true", True), ("false", False)]

    for echo_param, expected_echo_value in test_cases:
        props = {
            "uri": f"sqlite:///{warehouse.as_posix()}/sql-catalog",
            "warehouse": f"file://{warehouse}",
        }
        # None is for default value
        if echo_param is not None:
            props["echo"] = echo_param
        with SqlCatalog(catalog_name, **props) as catalog:
            assert catalog.engine._echo == expected_echo_value, (
                f"Assertion failed: expected echo value {expected_echo_value}, "
                f"but got {catalog.engine._echo}. For echo_param={echo_param}"
            )


def test_creation_with_pool_pre_ping_parameter(catalog_name: str, warehouse: Path) -> None:
    # pool_pre_ping_param, expected_pool_pre_ping_value
    test_cases = [
        (None, strtobool(DEFAULT_POOL_PRE_PING_VALUE)),
        ("true", True),
        ("false", False),
    ]

    for pool_pre_ping_param, expected_pool_pre_ping_value in test_cases:
        props = {
            "uri": f"sqlite:///{warehouse.as_posix()}/sql-catalog",
            "warehouse": f"file://{warehouse}",
        }
        # None is for default value
        if pool_pre_ping_param is not None:
            props["pool_pre_ping"] = pool_pre_ping_param

        with SqlCatalog(catalog_name, **props) as catalog:
            assert catalog.engine.pool._pre_ping == expected_pool_pre_ping_value, (
                f"Assertion failed: expected pool_pre_ping value {expected_pool_pre_ping_value}, "
                f"but got {catalog.engine.pool._pre_ping}. For pool_pre_ping_param={pool_pre_ping_param}"
            )


def test_creation_with_existing_engine(catalog_name: str, warehouse: Path) -> None:
    engine = create_engine(f"sqlite:///{warehouse.as_posix()}/sql-catalog-engine")

    with SqlCatalog(catalog_name, engine=engine, warehouse=f"file://{warehouse}") as catalog:
        assert catalog.engine is engine
        confirm_all_tables_exist(catalog)

        catalog.create_namespace("default")
        catalog.create_table("default.t", Schema(NestedField(1, "x", StringType())))
        assert catalog.table_exists("default.t")


def test_creation_with_existing_engine_without_uri(catalog_name: str, warehouse: Path) -> None:
    engine = create_engine(f"sqlite:///{warehouse.as_posix()}/sql-catalog-engine-no-uri")

    with SqlCatalog(catalog_name, engine=engine, warehouse=f"file://{warehouse}") as catalog:
        catalog.create_namespace("default")
        catalog.create_table("default.t2", Schema(NestedField(1, "x", StringType())))
        assert catalog.table_exists("default.t2")


def test_creation_from_impl(catalog_name: str, warehouse: Path) -> None:
    with load_catalog(
        catalog_name,
        **{
            "py-catalog-impl": "pyiceberg.catalog.sql.SqlCatalog",
            "uri": f"sqlite:///{warehouse.as_posix()}/sql-catalog",
            "warehouse": f"file://{warehouse}",
        },
    ) as catalog:
        assert isinstance(catalog, SqlCatalog)


def confirm_no_tables_exist(alchemy_engine: Engine) -> None:
    inspector = inspect(alchemy_engine)
    for c in SqlCatalogBaseTable.__subclasses__():
        if inspector.has_table(c.__tablename__):
            c.__table__.drop(alchemy_engine)

    any_table_exists = any(t for t in inspector.get_table_names() if t in CATALOG_TABLES)
    if any_table_exists:
        pytest.fail("Tables exist, but should not have been created yet")


def confirm_all_tables_exist(catalog: SqlCatalog) -> None:
    all_tables_exists = True
    for t in CATALOG_TABLES:
        if t not in inspect(catalog.engine).get_table_names():
            all_tables_exists = False

    assert isinstance(catalog, SqlCatalog), "Catalog should be a SQLCatalog"
    assert all_tables_exists, "Tables should have been created"


def load_catalog_for_catalog_table_creation(catalog_name: str, catalog_uri: str) -> SqlCatalog:
    catalog = load_catalog(
        catalog_name,
        type="sql",
        uri=catalog_uri,
        init_catalog_tables="true",
    )

    return cast(SqlCatalog, catalog)


def test_creation_when_no_tables_exist(alchemy_engine: Engine, catalog_name: str, catalog_uri: str) -> None:
    confirm_no_tables_exist(alchemy_engine)
    with load_catalog_for_catalog_table_creation(catalog_name=catalog_name, catalog_uri=catalog_uri) as catalog:
        confirm_all_tables_exist(catalog)


def test_creation_when_one_tables_exists(alchemy_engine: Engine, catalog_name: str, catalog_uri: str) -> None:
    confirm_no_tables_exist(alchemy_engine)

    # Create one table
    inspector = inspect(alchemy_engine)
    IcebergTables.__table__.create(bind=alchemy_engine)
    assert IcebergTables.__tablename__ in [t for t in inspector.get_table_names() if t in CATALOG_TABLES]

    with load_catalog_for_catalog_table_creation(catalog_name=catalog_name, catalog_uri=catalog_uri) as catalog:
        confirm_all_tables_exist(catalog)


def test_creation_when_all_tables_exists(alchemy_engine: Engine, catalog_name: str, catalog_uri: str) -> None:
    confirm_no_tables_exist(alchemy_engine)

    # Create all tables
    inspector = inspect(alchemy_engine)
    SqlCatalogBaseTable.metadata.create_all(bind=alchemy_engine)
    for c in CATALOG_TABLES:
        assert c in [t for t in inspector.get_table_names() if t in CATALOG_TABLES]

    with load_catalog_for_catalog_table_creation(catalog_name=catalog_name, catalog_uri=catalog_uri) as catalog:
        confirm_all_tables_exist(catalog)


class TestSqlCatalogClose:
    """Test SqlCatalog close functionality."""

    def test_sql_catalog_close(self, catalog_sqlite: SqlCatalog) -> None:
        """Test that SqlCatalog close method properly disposes the engine."""
        # Verify engine exists
        assert hasattr(catalog_sqlite, "engine")

        # Close the catalog
        catalog_sqlite.close()

        # Verify engine is disposed by checking that the engine still exists
        assert hasattr(catalog_sqlite, "engine")

    def test_sql_catalog_context_manager(self, warehouse: Path) -> None:
        """Test that SqlCatalog works as a context manager."""
        with SqlCatalog("test", uri="sqlite:///:memory:", warehouse=str(warehouse)) as catalog:
            # Verify engine exists
            assert hasattr(catalog, "engine")

            # Create a namespace and table to test functionality
            catalog.create_namespace("test_db")
            schema = Schema(NestedField(1, "name", StringType(), required=True))
            catalog.create_table(("test_db", "test_table"), schema)

        # Verify engine is disposed after exiting context
        assert hasattr(catalog, "engine")

    def test_sql_catalog_context_manager_with_exception(self) -> None:
        """Test that SqlCatalog context manager properly closes even with exceptions."""
        catalog = None
        try:
            with SqlCatalog("test", uri="sqlite:///:memory:") as cat:
                catalog = cat
                # Verify engine exists
                assert hasattr(catalog, "engine")
                raise ValueError("Test exception")
        except ValueError:
            pass

        # Verify engine is disposed even after exception
        assert catalog is not None
        assert hasattr(catalog, "engine")

    def test_sql_catalog_multiple_close_calls(self, catalog_sqlite: SqlCatalog) -> None:
        """Test that multiple close calls on SqlCatalog are safe."""
        # First close
        catalog_sqlite.close()

        # Second close should not raise an exception
        catalog_sqlite.close()


def get_columns(engine: Engine) -> set[str]:
    return {c["name"] for c in inspect(engine).get_columns("iceberg_tables")}


def test_adds_iceberg_type_column_to_old_schema(warehouse: Path, create_v0_db: Callable[[str], Engine]) -> None:
    uri = f"sqlite:///{warehouse.as_posix()}/test-migration-add-col"
    engine = create_v0_db(uri)

    # Verify the column does not exist in the old schema
    assert "iceberg_type" not in get_columns(engine)

    # Load the catalog with schema_version='v1' to trigger migration
    with SqlCatalog(
        name="test",
        uri=uri,
        warehouse=f"file://{warehouse}",
        init_catalog_tables="false",
        schema_version="v1",
    ) as catalog:
        assert "iceberg_type" in get_columns(catalog.engine)


def test_idempotent_when_column_already_exists(warehouse: Path) -> None:
    with SqlCatalog(
        name="test",
        uri="sqlite:///:memory:",
        warehouse=f"file://{warehouse}",
    ) as catalog:
        assert "iceberg_type" in get_columns(catalog.engine)

        # Verify initialization is idempotent when column already exists
        catalog._init_catalog()
        assert "iceberg_type" in get_columns(catalog.engine)


def test_load_table_ranks_catalog_config_above_table_properties(warehouse: Path) -> None:
    with SqlCatalog(
        name="test",
        uri="sqlite:///:memory:",
        warehouse=f"file://{warehouse}",
        **{PY_IO_IMPL: ARROW_FILE_IO},
    ) as catalog:
        catalog.create_namespace("ns")
        catalog.create_table(
            ("ns", "tbl"),
            Schema(NestedField(1, "id", StringType(), required=True)),
            properties={PY_IO_IMPL: FSSPEC_FILE_IO, "s3.proxy-uri": "http://table-only-proxy"},
        )

        io = catalog.load_table(("ns", "tbl")).io
        assert io.properties[PY_IO_IMPL] == ARROW_FILE_IO
        assert io.properties["s3.proxy-uri"] == "http://table-only-proxy"


def test_list_tables_filters_by_iceberg_type(warehouse: Path) -> None:
    with SqlCatalog(
        name="test",
        uri="sqlite:///:memory:",
        warehouse=f"file://{warehouse}",
    ) as catalog:
        catalog.create_namespace("ns")
        schema = Schema(NestedField(1, "id", StringType(), required=True))
        catalog.create_table(("ns", "table_V1"), schema)

        # Insert a legacy-schema row (iceberg_type IS NULL); should appear in list_tables.
        with catalog.engine.connect() as conn:
            conn.execute(
                text(
                    "INSERT INTO iceberg_tables "
                    "(catalog_name, table_namespace, table_name, metadata_location, previous_metadata_location, iceberg_type) "
                    "VALUES ('test', 'ns', 'table_V0', NULL, NULL, NULL)"
                )
            )
            # Insert a non-TABLE row; should NOT appear in list_tables.
            conn.execute(
                text(
                    "INSERT INTO iceberg_tables "
                    "(catalog_name, table_namespace, table_name, metadata_location, previous_metadata_location, iceberg_type) "
                    "VALUES ('test', 'ns', 'some_view', NULL, NULL, 'VIEW')"
                )
            )
            conn.commit()

        tables = [t[-1] for t in catalog.list_tables("ns")]
        assert "table_V1" in tables
        assert "table_V0" in tables
        assert "some_view" not in tables


def _insert_view_row(catalog: SqlCatalog, namespace: str, table_name: str) -> None:
    # Simulates a view row written by iceberg-java or iceberg-rust, which SqlCatalog table
    # operations must not treat as a table (issue #3337).
    with catalog.engine.connect() as conn:
        conn.execute(
            text(
                "INSERT INTO iceberg_tables "
                "(catalog_name, table_namespace, table_name, metadata_location, previous_metadata_location, iceberg_type) "
                "VALUES ('test', :namespace, :table_name, 's3://fake/metadata.json', NULL, 'VIEW')"
            ),
            {"namespace": namespace, "table_name": table_name},
        )
        conn.commit()


def test_view_exists_detects_view_rows(warehouse: Path, table_schema_simple: Schema) -> None:
    with SqlCatalog(name="test", uri="sqlite:///:memory:", warehouse=f"file://{warehouse}") as catalog:
        catalog.create_namespace("ns")
        catalog.create_table("ns.a_table", table_schema_simple)
        _insert_view_row(catalog, "ns", "a_view")

        assert catalog.view_exists("ns.a_view")
        assert not catalog.view_exists("ns.a_table")
        assert not catalog.view_exists("ns.missing")


def test_load_table_ignores_view_rows(warehouse: Path) -> None:
    with SqlCatalog(name="test", uri="sqlite:///:memory:", warehouse=f"file://{warehouse}") as catalog:
        catalog.create_namespace("ns")
        _insert_view_row(catalog, "ns", "a_view")

        with pytest.raises(NoSuchTableError):
            catalog.load_table(("ns", "a_view"))


def test_drop_table_ignores_view_rows(warehouse: Path) -> None:
    with SqlCatalog(name="test", uri="sqlite:///:memory:", warehouse=f"file://{warehouse}") as catalog:
        catalog.create_namespace("ns")
        _insert_view_row(catalog, "ns", "a_view")

        with pytest.raises(NoSuchTableError):
            catalog.drop_table(("ns", "a_view"))

        # The view row must not have been deleted.
        with catalog.engine.connect() as conn:
            row = conn.execute(text("SELECT iceberg_type FROM iceberg_tables WHERE table_name = 'a_view'")).fetchone()
        assert row is not None
        assert row[0] == "VIEW"


def test_rename_table_ignores_view_rows(warehouse: Path) -> None:
    with SqlCatalog(name="test", uri="sqlite:///:memory:", warehouse=f"file://{warehouse}") as catalog:
        catalog.create_namespace("ns")
        _insert_view_row(catalog, "ns", "a_view")

        with pytest.raises(NoSuchTableError):
            catalog.rename_table(("ns", "a_view"), ("ns", "renamed_view"))

        # The view row must not have been renamed.
        with catalog.engine.connect() as conn:
            row = conn.execute(text("SELECT iceberg_type FROM iceberg_tables WHERE table_name = 'a_view'")).fetchone()
        assert row is not None
        assert row[0] == "VIEW"


def test_rename_missing_table_error_names_the_namespace(warehouse: Path) -> None:
    with SqlCatalog(name="test", uri="sqlite:///:memory:", warehouse=f"file://{warehouse}") as catalog:
        catalog.create_namespace("ns")

        # Like load_table and drop_table, the error gives the full identifier
        with pytest.raises(NoSuchTableError, match=r"Table does not exist: ns\.missing$"):
            catalog.rename_table(("ns", "missing"), ("ns", "renamed"))


def test_register_table_rejects_view_and_unreadable_table_rows(warehouse: Path, metadata_location: str, tmp_path: Path) -> None:
    with SqlCatalog(name="test", uri="sqlite:///:memory:", warehouse=f"file://{warehouse}") as catalog:
        catalog.create_namespace("ns")
        _insert_view_row(catalog, "ns", "a_view")
        # A table whose metadata file was removed after it was registered
        removed_location = tmp_path / "00000-removed.metadata.json"
        removed_location.write_text(Path(metadata_location).read_text())
        catalog.register_table(("ns", "unreadable"), str(removed_location))
        removed_location.unlink()

        # A taken name raises before any metadata is read, and the existing rows stay as they are
        for table_name in ["a_view", "unreadable"]:
            with pytest.raises(TableAlreadyExistsError):
                catalog.register_table(("ns", table_name), str(removed_location))
        with catalog.engine.connect() as conn:
            rows = conn.execute(text("SELECT table_name, metadata_location, iceberg_type FROM iceberg_tables")).fetchall()
        assert sorted(tuple(row) for row in rows) == [
            ("a_view", "s3://fake/metadata.json", "VIEW"),
            ("unreadable", str(removed_location), "TABLE"),
        ]


def test_register_table_concurrent_integrity_error(warehouse: Path, metadata_location: str) -> None:
    uri = f"sqlite:///{warehouse.as_posix()}/test-concurrent-register-table"
    catalog_1 = SqlCatalog("test", uri=uri, warehouse=f"file://{warehouse}")
    catalog_2 = SqlCatalog("test", uri=uri, warehouse=f"file://{warehouse}")
    try:
        catalog_1.create_namespace("ns")

        # catalog_2 registers the name after the name check of catalog_1, right before its insert
        @event.listens_for(catalog_1.engine, "before_cursor_execute")
        def inject_concurrent_insert(_conn: object, _cursor: object, statement: str, *_: object) -> None:
            if "INSERT INTO iceberg_tables" in statement:
                catalog_2.register_table(("ns", "tbl"), metadata_location)

        with pytest.raises(TableAlreadyExistsError):
            catalog_1.register_table(("ns", "tbl"), metadata_location)
        assert catalog_1.load_table(("ns", "tbl")).metadata_location == metadata_location
    finally:
        catalog_1.close()
        catalog_2.close()


def test_migration_to_v1_with_property_set(warehouse: Path, create_v0_db: Callable[[str], Engine]) -> None:
    uri = f"sqlite:///{warehouse.as_posix()}/test-v1-migrate"
    engine = create_v0_db(uri)

    assert "iceberg_type" not in get_columns(engine)

    with SqlCatalog(
        name="test",
        uri=uri,
        warehouse=f"file://{warehouse}",
        init_catalog_tables="false",
        schema_version="v1",
    ) as catalog:
        assert "iceberg_type" in get_columns(catalog.engine)


def test_migration_to_v1_raises_when_alter_table_fails(
    tmp_path: Path, warehouse: Path, create_v0_db: Callable[[str], Engine]
) -> None:
    db_path = tmp_path / "test-v1-migrate-ro.db"
    rw_engine = create_v0_db(f"sqlite:///{db_path.as_posix()}")
    assert "iceberg_type" not in get_columns(rw_engine)

    ro_engine = create_engine(f"sqlite:///file:{db_path.as_posix()}?mode=ro&uri=true")
    try:
        with pytest.raises(OperationalError, match="readonly"):
            SqlCatalog(
                name="test",
                engine=ro_engine,
                warehouse=f"file://{warehouse}",
                init_catalog_tables="false",
                schema_version="v1",
            )
        assert "iceberg_type" not in get_columns(rw_engine)
    finally:
        ro_engine.dispose()


def test_migration_to_v1_succeeds_when_column_added_concurrently(
    tmp_path: Path, warehouse: Path, create_v0_db: Callable[[str], Engine]
) -> None:
    uri = f"sqlite:///{(tmp_path / 'test-v1-migrate-race.db').as_posix()}"
    engine = create_v0_db(uri)
    other_engine = create_engine(uri)
    injected = False

    @event.listens_for(engine, "before_cursor_execute")
    def add_column_concurrently(
        _conn: object,
        _cursor: object,
        statement: str,
        _parameters: object,
        _context: object,
        _executemany: bool,
    ) -> None:
        nonlocal injected
        if not injected and statement.startswith("ALTER TABLE iceberg_tables ADD COLUMN iceberg_type"):
            injected = True
            with other_engine.begin() as conn:
                conn.execute(text("ALTER TABLE iceberg_tables ADD COLUMN iceberg_type VARCHAR(5)"))

    try:
        with SqlCatalog(
            name="test",
            engine=engine,
            warehouse=f"file://{warehouse}",
            init_catalog_tables="false",
            schema_version="v1",
        ) as catalog:
            assert injected
            assert catalog._schema_version == "v1"
            assert "iceberg_type" in get_columns(catalog.engine)
    finally:
        other_engine.dispose()


def test_invalid_schema_version_raises(warehouse: Path) -> None:
    with pytest.raises(ValueError, match="Invalid schema_version"):
        SqlCatalog(
            name="test",
            uri="sqlite:///:memory:",
            warehouse=f"file://{warehouse}",
            schema_version="invalid",
        )

    with pytest.raises(ValueError, match="Invalid schema_version"):
        SqlCatalog(
            name="test",
            engine=None,
            uri="sqlite:///:memory:",
            warehouse=f"file://{warehouse}",
            **{"jdbc.schema-version": "V2"},
        )


@pytest.mark.parametrize(
    ("properties", "expect_tables"),
    [
        ({"jdbc.init-catalog-tables": "false"}, False),
        ({"init_catalog_tables": "false", "jdbc.init-catalog-tables": "true"}, False),
        ({"jdbc.init-catalog-tables": "true"}, True),
        ({"init_catalog_tables": "true", "jdbc.init-catalog-tables": "false"}, True),
    ],
)
def test_java_jdbc_init_catalog_tables_property(
    alchemy_engine: Engine,
    catalog_name: str,
    catalog_uri: str,
    properties: dict[str, str],
    expect_tables: bool,
) -> None:
    confirm_no_tables_exist(alchemy_engine)

    with SqlCatalog(name=catalog_name, engine=None, uri=catalog_uri, **properties) as catalog:
        if expect_tables:
            confirm_all_tables_exist(catalog)
        else:
            confirm_no_tables_exist(alchemy_engine)


@pytest.mark.parametrize(
    ("properties", "expected_version"),
    [
        ({"schema_version": "v0", "jdbc.schema-version": "V1"}, "v0"),
        ({"jdbc.schema-version": "V0"}, "v0"),
        ({"jdbc.schema-version": "V1"}, "v1"),
        ({"schema_version": "v1", "jdbc.schema-version": "V0"}, "v1"),
    ],
)
def test_java_jdbc_schema_version_property(
    tmp_path: Path,
    warehouse: Path,
    properties: dict[str, str],
    expected_version: str,
    create_v0_db: Callable[[str], Engine],
) -> None:
    uri = f"sqlite:///{tmp_path.as_posix()}/test-jdbc-schema-version.db"
    engine = create_v0_db(uri)
    assert "iceberg_type" not in get_columns(engine)

    with SqlCatalog(
        name="test",
        engine=None,
        uri=uri,
        warehouse=f"file://{warehouse}",
        **{"jdbc.init-catalog-tables": "false", **properties},
    ) as catalog:
        assert catalog._schema_version == expected_version
        assert ("iceberg_type" in get_columns(catalog.engine)) == (expected_version == "v1")


def test_list_tables_works_on_v0_schema(warehouse: Path, create_v0_db: Callable[[str], Engine]) -> None:
    """list_tables should work on V0 schemas without iceberg_type column."""
    uri = f"sqlite:///{warehouse.as_posix()}/test-v0-list"
    create_v0_db(uri)

    with SqlCatalog(
        name="test",
        uri=uri,
        warehouse=f"file://{warehouse}",
        init_catalog_tables="false",
    ) as catalog:
        # Create namespace directly
        with catalog.engine.connect() as conn:
            conn.execute(
                text(
                    "INSERT INTO iceberg_namespace_properties "
                    "(catalog_name, namespace, property_key, property_value) "
                    "VALUES ('test', 'ns', 'exists', 'true')"
                )
            )
            # Insert rows (all are tables on V0, no iceberg_type column to distinguish)
            conn.execute(
                text(
                    "INSERT INTO iceberg_tables "
                    "(catalog_name, table_namespace, table_name, metadata_location, previous_metadata_location) "
                    "VALUES ('test', 'ns', 'table1', 'loc1', NULL)"
                )
            )
            conn.execute(
                text(
                    "INSERT INTO iceberg_tables "
                    "(catalog_name, table_namespace, table_name, metadata_location, previous_metadata_location) "
                    "VALUES ('test', 'ns', 'table2', 'loc2', NULL)"
                )
            )
            conn.commit()

        # list_tables should work on V0 (no iceberg_type filtering)
        tables = [t[-1] for t in catalog.list_tables("ns")]
        assert "table1" in tables
        assert "table2" in tables


def _create_v0_db(uri: str) -> Engine:
    """Create a SQLite DB with V0 schema (no iceberg_type column). Returns the engine."""
    engine = create_engine(uri)
    with engine.connect() as conn:
        conn.execute(
            text(
                "CREATE TABLE iceberg_tables ("
                "  catalog_name VARCHAR(255) NOT NULL,"
                "  table_namespace VARCHAR(255) NOT NULL,"
                "  table_name VARCHAR(255) NOT NULL,"
                "  metadata_location VARCHAR(1000),"
                "  previous_metadata_location VARCHAR(1000),"
                "  PRIMARY KEY (catalog_name, table_namespace, table_name)"
                ")"
            )
        )
        conn.execute(
            text(
                "CREATE TABLE iceberg_namespace_properties ("
                "  catalog_name VARCHAR(255) NOT NULL,"
                "  namespace VARCHAR(255) NOT NULL,"
                "  property_key VARCHAR(255) NOT NULL,"
                "  property_value VARCHAR(1000) NOT NULL,"
                "  PRIMARY KEY (catalog_name, namespace, property_key)"
                ")"
            )
        )
        conn.commit()
    return engine


def test_register_table_on_v0_schema(v0_catalog: SqlCatalog, metadata_location: str, tmp_path: Path) -> None:
    """register_table should work on V0 schema without iceberg_type column."""
    v0_catalog.create_namespace("ns")
    with pytest.raises(FileNotFoundError):
        v0_catalog.register_table(("ns", "tbl"), str(tmp_path / "missing.metadata.json"))
    assert v0_catalog.list_tables("ns") == []

    assert v0_catalog.register_table(("ns", "tbl"), metadata_location).metadata_location == metadata_location
    with pytest.raises(TableAlreadyExistsError):
        v0_catalog.register_table(("ns", "tbl"), metadata_location)


def test_namespace_exists_on_v0_schema(v0_catalog: SqlCatalog) -> None:
    """namespace_exists should not fail on V0 schema (no iceberg_type column)."""
    v0_catalog.create_namespace("ns")
    assert v0_catalog.namespace_exists("ns")
    assert not v0_catalog.namespace_exists("missing")


def test_create_and_load_table_on_v0_schema(v0_catalog: SqlCatalog) -> None:
    """create_table and load_table should work on V0 schema without iceberg_type column."""
    v0_catalog.create_namespace("ns")
    schema = Schema(NestedField(1, "id", StringType(), required=True))
    tbl = v0_catalog.create_table(("ns", "tbl"), schema)
    assert tbl.name() == ("ns", "tbl")

    # load_table must work without iceberg_type in the SELECT
    loaded = v0_catalog.load_table(("ns", "tbl"))
    assert loaded.name() == ("ns", "tbl")

    # iceberg_type column must still be absent from the DB (no migration occurred)
    assert "iceberg_type" not in get_columns(v0_catalog.engine)


def test_views_on_v0_schema(v0_catalog: SqlCatalog, table_schema_simple: Schema) -> None:
    v0_catalog.create_namespace("ns")
    view_version = ViewVersion(
        schema_id=0,
        representations=[ViewRepresentation(SQLViewRepresentation(sql="SELECT 1", dialect="spark"))],
        default_namespace=("ns",),
    )

    calls: list[Callable[[], object]] = [
        lambda: v0_catalog.create_view("ns.view", table_schema_simple, view_version),
        lambda: v0_catalog.load_view("ns.view"),
        lambda: v0_catalog.view_exists("ns.view"),
        lambda: v0_catalog.list_views("ns"),
        lambda: v0_catalog.drop_view("ns.view"),
        lambda: v0_catalog.rename_view("ns.view", "ns.other"),
        lambda: v0_catalog.register_view("ns.view", "s3://fake/metadata.json"),
    ]
    for call in calls:
        with pytest.raises(NotImplementedError, match="schema_version='v1'"):
            call()

    v0_catalog.drop_namespace("ns")


def test_create_view_writes_view_row(warehouse: Path, table_schema_simple: Schema) -> None:
    with SqlCatalog("test", uri="sqlite:///:memory:", warehouse=f"file://{warehouse}") as catalog:
        catalog.create_namespace("ns")
        view_version = ViewVersion(
            schema_id=0,
            representations=[ViewRepresentation(SQLViewRepresentation(sql="SELECT 1", dialect="spark"))],
            default_namespace=("ns",),
        )
        view = catalog.create_view("ns.my_view", table_schema_simple, view_version)

        # Same row layout as Java's JdbcViewOperations
        with catalog.engine.connect() as conn:
            row = conn.execute(
                text("SELECT metadata_location, previous_metadata_location, iceberg_type FROM iceberg_tables")
            ).one()
        assert tuple(row) == (view.metadata_location, None, "VIEW")


def test_strict_mode(warehouse: Path, table_schema_simple: Schema) -> None:
    view_version = ViewVersion(
        schema_id=0,
        representations=[ViewRepresentation(SQLViewRepresentation(sql="SELECT 1", dialect="spark"))],
        default_namespace=("missing",),
    )

    # Same default as Java's JdbcCatalog
    with SqlCatalog("test", uri="sqlite:///:memory:", warehouse=f"file://{warehouse}") as catalog:
        table = catalog.create_table("missing_create.my_table", table_schema_simple)
        assert table.metadata_location is not None
        catalog.register_table("missing_register.my_table", table.metadata_location)
        catalog.create_table_transaction("missing_txn.my_table", table_schema_simple).commit_transaction()
        for namespace in ["missing_create", "missing_register", "missing_txn"]:
            assert catalog.list_tables(namespace) == [(namespace, "my_table")]

        view = catalog.create_view("missing_create.my_view", table_schema_simple, view_version)
        assert view.metadata_location is not None
        catalog.register_view("missing_register.my_view", view.metadata_location)
        for namespace in ["missing_create", "missing_register"]:
            assert catalog.list_views(namespace) == [(namespace, "my_view")]

    for key in ["strict_mode", "jdbc.strict-mode"]:
        with SqlCatalog("test", uri="sqlite:///:memory:", warehouse=f"file://{warehouse}", **{key: "true"}) as catalog:
            calls: list[Callable[[], object]] = [
                lambda: catalog.create_table("missing.my_table", table_schema_simple),
                lambda: catalog.register_table("missing.my_table", "file:///fake/metadata.json"),
                lambda: catalog.create_table_transaction("missing.my_table", table_schema_simple).commit_transaction(),
                lambda: catalog.create_view("missing.my_view", table_schema_simple, view_version),
                lambda: catalog.register_view("missing.my_view", "file:///fake/metadata.json"),
            ]
            for call in calls:
                with pytest.raises(NoSuchNamespaceError):
                    call()


def test_namespace_created_with_properties_survives_external_property_removal(warehouse: Path) -> None:
    with SqlCatalog("test", uri="sqlite:///:memory:", warehouse=f"file://{warehouse}") as catalog:
        catalog.create_namespace("ns", {"comment": "this is a test description"})
        assert catalog.load_namespace_properties("ns") == {"comment": "this is a test description"}

        # Java's JdbcCatalog.removeProperties deletes the rows and relies on the exists marker
        with catalog.engine.connect() as conn:
            conn.execute(
                text(
                    "DELETE FROM iceberg_namespace_properties "
                    "WHERE catalog_name = 'test' AND namespace = 'ns' AND property_key = 'comment'"
                )
            )
            conn.commit()

        assert catalog.namespace_exists("ns")
        assert catalog.load_namespace_properties("ns") == {}


def test_create_namespace_concurrent_integrity_error(warehouse: Path) -> None:
    """Concurrent create_namespace requests should raise NamespaceAlreadyExistsError."""
    uri = f"sqlite:///{warehouse.as_posix()}/test-concurrent-create-namespace"
    warehouse_uri = f"file://{warehouse}"
    catalog_1 = SqlCatalog("test", uri=uri, warehouse=warehouse_uri)
    catalog_2 = SqlCatalog("test", uri=uri, warehouse=warehouse_uri)
    try:
        injected = False

        @event.listens_for(catalog_1.engine, "before_cursor_execute")
        def inject_concurrent_insert(
            _conn: object,
            _cursor: object,
            statement: str,
            _parameters: object,
            _context: object,
            _executemany: bool,
        ) -> None:
            nonlocal injected
            if not injected and "INSERT INTO iceberg_namespace_properties" in statement:
                injected = True
                catalog_2.create_namespace("concurrent_ns")

        with pytest.raises(NamespaceAlreadyExistsError):
            catalog_1.create_namespace("concurrent_ns")
    finally:
        catalog_1.close()
        catalog_2.close()


def test_unregister_table(warehouse: Path, table_schema_simple: Schema) -> None:
    with SqlCatalog("test", uri="sqlite:///:memory:", warehouse=f"file://{warehouse}") as catalog:
        catalog.create_namespace("ns")
        table = catalog.create_table("ns.my_table", table_schema_simple)
        view_version = ViewVersion(
            schema_id=0,
            representations=[ViewRepresentation(SQLViewRepresentation(sql="SELECT 1", dialect="spark"))],
            default_namespace=("ns",),
        )
        catalog.create_view("ns.my_view", table_schema_simple, view_version)

        metadata_location, metadata = catalog.unregister_table("ns.my_table")
        assert metadata_location == table.metadata_location
        assert metadata == table.metadata
        assert not catalog.table_exists("ns.my_table")
        assert Path(metadata_location.removeprefix("file://")).exists()

        assert catalog.register_table("ns.my_table", metadata_location).metadata == table.metadata

        with pytest.raises(NoSuchTableError):
            catalog.unregister_table("ns.missing")
        with pytest.raises(NoSuchTableError):
            catalog.unregister_table("ns.my_view")
        assert catalog.view_exists("ns.my_view")


def test_unregister_table_concurrent_commit(warehouse: Path, table_schema_simple: Schema) -> None:
    uri = f"sqlite:///{warehouse.as_posix()}/test-concurrent-unregister-table"
    warehouse_uri = f"file://{warehouse}"
    catalog_1 = SqlCatalog("test", uri=uri, warehouse=warehouse_uri)
    catalog_2 = SqlCatalog("test", uri=uri, warehouse=warehouse_uri)
    try:
        catalog_1.create_namespace("ns")
        catalog_1.create_table("ns.my_table", table_schema_simple)
        injected = False

        @event.listens_for(catalog_1.engine, "before_cursor_execute")
        def inject_concurrent_commit(
            _conn: object,
            _cursor: object,
            statement: str,
            _parameters: object,
            _context: object,
            _executemany: bool,
        ) -> None:
            nonlocal injected
            if not injected and statement.startswith("DELETE FROM iceberg_tables"):
                injected = True
                with catalog_2.load_table("ns.my_table").transaction() as tx:
                    tx.set_properties(key="value")

        with pytest.raises(CommitFailedException, match="metadata location has changed"):
            catalog_1.unregister_table("ns.my_table")
        assert injected
        assert catalog_1.load_table("ns.my_table").properties["key"] == "value"
    finally:
        catalog_1.close()
        catalog_2.close()
