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

import logging
import uuid
from typing import (
    TYPE_CHECKING,
    Any,
    ClassVar,
    cast,
)

from sqlalchemy import (
    ColumnElement,
    CursorResult,
    Engine,
    String,
    create_engine,
    delete,
    func,
    insert,
    select,
    text,
    union,
    update,
)
from sqlalchemy.exc import IntegrityError, NoResultFound, OperationalError, ProgrammingError
from sqlalchemy.orm import (
    DeclarativeBase,
    Mapped,
    MappedAsDataclass,
    Session,
    mapped_column,
)
from typing_extensions import override

from pyiceberg.catalog import (
    METADATA,
    METADATA_LOCATION,
    URI,
    WAREHOUSE_LOCATION,
    Catalog,
    MetastoreCatalog,
    PropertiesUpdateSummary,
    delete_files,
)
from pyiceberg.exceptions import (
    CommitFailedException,
    NamespaceAlreadyExistsError,
    NamespaceNotEmptyError,
    NoSuchNamespaceError,
    NoSuchPropertyException,
    NoSuchTableError,
    NoSuchViewError,
    TableAlreadyExistsError,
    ViewAlreadyExistsError,
)
from pyiceberg.io import load_file_io
from pyiceberg.partitioning import UNPARTITIONED_PARTITION_SPEC, PartitionSpec
from pyiceberg.schema import Schema, assign_fresh_schema_ids
from pyiceberg.serializers import GZIP, FromInputFile, ToOutputFile
from pyiceberg.table import CommitTableResponse, Table, TableProperties
from pyiceberg.table.locations import load_location_provider
from pyiceberg.table.metadata import TableMetadata, new_table_metadata
from pyiceberg.table.sorting import UNSORTED_SORT_ORDER, SortOrder
from pyiceberg.table.update import (
    TableRequirement,
    TableUpdate,
)
from pyiceberg.typedef import EMPTY_DICT, Identifier, Properties, TableVersion
from pyiceberg.types import strtobool
from pyiceberg.utils.properties import get_first_property_value, property_as_bool
from pyiceberg.view import View
from pyiceberg.view.metadata import ViewHistoryEntry, ViewMetadata, ViewVersion

if TYPE_CHECKING:
    import pyarrow as pa

logger = logging.getLogger(__name__)

DEFAULT_ECHO_VALUE = "false"
DEFAULT_POOL_PRE_PING_VALUE = "false"
DEFAULT_INIT_CATALOG_TABLES = "true"
DEFAULT_STRICT_MODE = "false"
ICEBERG_TABLE_TYPE = "TABLE"
ICEBERG_VIEW_TYPE = "VIEW"
VIEW_NOT_SUPPORTED_MESSAGE = (
    "SqlCatalog is initialized without view support. To migrate the catalog schema and enable views, set schema_version='v1'"
)

SCHEMA_VERSION = "schema_version"
SCHEMA_VERSION_JAVA = "jdbc.schema-version"
INIT_CATALOG_TABLES = "init_catalog_tables"
INIT_CATALOG_TABLES_JAVA = "jdbc.init-catalog-tables"
# Check if namespace exists when creating a table or view
STRICT_MODE = "strict_mode"
STRICT_MODE_JAVA = "jdbc.strict-mode"


class SqlCatalogBaseTable(MappedAsDataclass, DeclarativeBase):
    pass


class IcebergTables(SqlCatalogBaseTable):
    __tablename__ = "iceberg_tables"

    catalog_name: Mapped[str] = mapped_column(String(255), nullable=False, primary_key=True)
    table_namespace: Mapped[str] = mapped_column(String(255), nullable=False, primary_key=True)
    table_name: Mapped[str] = mapped_column(String(255), nullable=False, primary_key=True)
    metadata_location: Mapped[str | None] = mapped_column(String(1000), nullable=True)
    previous_metadata_location: Mapped[str | None] = mapped_column(String(1000), nullable=True)
    iceberg_type: Mapped[str | None] = mapped_column(String(5), nullable=True, deferred=True, init=False, default=None)


class IcebergNamespaceProperties(SqlCatalogBaseTable):
    __tablename__ = "iceberg_namespace_properties"
    # Catalog minimum Namespace Properties
    NAMESPACE_MINIMAL_PROPERTIES: ClassVar[dict[str, str]] = {"exists": "true"}

    catalog_name: Mapped[str] = mapped_column(String(255), nullable=False, primary_key=True)
    namespace: Mapped[str] = mapped_column(String(255), nullable=False, primary_key=True)
    property_key: Mapped[str] = mapped_column(String(255), nullable=False, primary_key=True)
    property_value: Mapped[str] = mapped_column(String(1000), nullable=False)


class SqlCatalog(MetastoreCatalog):
    """Implementation of a SQL based catalog.

    In the `JDBCCatalog` implementation, a `Namespace` is composed of a list of strings separated by dots: `'ns1.ns2.ns3'`.
    And you can have as many levels as you want, but you need at least one.  The `SqlCatalog` honors the same convention.

    In the `JDBCCatalog` implementation, a `TableIdentifier` is composed of an optional `Namespace` and a table name.
    When a `Namespace` is present, the full name will be `'ns1.ns2.ns3.table'`.
    A valid `TableIdentifier` could be `'name'` (no namespace).
    The `SqlCatalog` has a different convention where a `TableIdentifier` requires a `Namespace`.
    """

    def __init__(self, name: str, engine: Engine | None = None, **properties: str):
        super().__init__(name, **properties)

        if engine is not None:
            self.engine = engine
        else:
            if not (uri_prop := self.properties.get(URI)):
                raise NoSuchPropertyException("SQL connection URI is required")

            echo_str = str(self.properties.get("echo", DEFAULT_ECHO_VALUE)).lower()
            echo = strtobool(echo_str) if echo_str != "debug" else "debug"
            pool_pre_ping = strtobool(self.properties.get("pool_pre_ping", DEFAULT_POOL_PRE_PING_VALUE))

            self.engine = create_engine(uri_prop, echo=echo, pool_pre_ping=pool_pre_ping)

        strict_mode_prop = get_first_property_value(self.properties, STRICT_MODE, STRICT_MODE_JAVA)
        self._strict_mode = strtobool(DEFAULT_STRICT_MODE if strict_mode_prop is None else str(strict_mode_prop))
        self._init_catalog()

    def _init_catalog(self) -> None:
        """Detect schema state, create tables if absent, and migrate V0 to V1 when requested.

        Rules:
            - New catalogs always get v1 schema with view support.
            - Existing v0 catalogs are not migrated unless schema_version='v1' is explicitly set.
        """
        # Get schema version from properties, ok if None
        raw_schema_version = get_first_property_value(self.properties, SCHEMA_VERSION, SCHEMA_VERSION_JAVA)
        schema_version_prop = "v0" if raw_schema_version is None else str(raw_schema_version).lower()
        if schema_version_prop not in ("v0", "v1"):
            raise ValueError(f"Invalid schema_version property: '{raw_schema_version}'. Must be 'v0' or 'v1'.")

        # Determine if catalog tables should be created if absent
        init_catalog_tables_prop = get_first_property_value(self.properties, INIT_CATALOG_TABLES, INIT_CATALOG_TABLES_JAVA)
        init_catalog_tables = strtobool(
            DEFAULT_INIT_CATALOG_TABLES if init_catalog_tables_prop is None else str(init_catalog_tables_prop)
        )

        with Session(self.engine) as session:
            # 1. Check if catalog tables exist; create if absent
            tables_absent = False
            for tbl in [IcebergTables, IcebergNamespaceProperties]:
                try:
                    session.execute(select(1).select_from(tbl))
                except (OperationalError, ProgrammingError):
                    session.rollback()
                    tables_absent = True
                    break
            # Tables are created with the v1 schema.
            if tables_absent:
                if init_catalog_tables:
                    self.create_tables()
                self._schema_version = "v1"
                return

            # 2. Tables exist at this point, so detect the schema version with a probe.
            probe_stmt = text("SELECT iceberg_type FROM iceberg_tables LIMIT 0")
            try:
                session.execute(probe_stmt)
                self._schema_version = "v1"
                return
            except (OperationalError, ProgrammingError):
                session.rollback()

            # 3. We only get here if tables exist and iceberg_type column is missing.
            if schema_version_prop == "v1":
                try:
                    stmt = text(f"ALTER TABLE {IcebergTables.__tablename__} ADD COLUMN iceberg_type VARCHAR(5)")
                    session.execute(stmt)
                    session.commit()
                except (OperationalError, ProgrammingError) as alter_error:
                    session.rollback()
                    # Another process may have added the column between the probe and ALTER TABLE.
                    try:
                        session.execute(probe_stmt)
                    except (OperationalError, ProgrammingError):
                        session.rollback()
                        raise alter_error from None
                self._schema_version = "v1"
            else:
                logger.warning(
                    "SqlCatalog detected a v0 schema (iceberg_type column missing). "
                    "The catalog will operate in v0 mode. To migrate, set schema_version='v1'."
                )
                self._schema_version = "v0"

    def create_tables(self) -> None:
        SqlCatalogBaseTable.metadata.create_all(self.engine)

    def destroy_tables(self) -> None:
        SqlCatalogBaseTable.metadata.drop_all(self.engine)

    def _create_table_row(
        self, namespace: str, table_name: str, metadata_location: str | None, iceberg_type: str = ICEBERG_TABLE_TYPE
    ) -> dict[str, Any]:
        row: dict[str, Any] = {
            "catalog_name": self.name,
            "table_namespace": namespace,
            "table_name": table_name,
            "metadata_location": metadata_location,
            "previous_metadata_location": None,
        }
        if self._schema_version == "v1":
            row["iceberg_type"] = iceberg_type
        return row

    def _iceberg_type_filter(self) -> ColumnElement[bool] | None:
        # Excludes non-table rows (e.g. views written by iceberg-java or iceberg-rust) from table
        # lookups. None on v0 schemas, where the iceberg_type column doesn't exist to filter on.
        if self._schema_version != "v1":
            return None
        return (IcebergTables.iceberg_type == ICEBERG_TABLE_TYPE) | (IcebergTables.iceberg_type.is_(None))

    def _convert_orm_to_iceberg(self, orm_table: IcebergTables) -> Table:
        # Check for expected properties.
        if not (metadata_location := orm_table.metadata_location):
            raise NoSuchTableError(f"Table property {METADATA_LOCATION} is missing")
        if not (table_namespace := orm_table.table_namespace):
            raise NoSuchTableError(f"Table property {IcebergTables.table_namespace} is missing")
        if not (table_name := orm_table.table_name):
            raise NoSuchTableError(f"Table property {IcebergTables.table_name} is missing")

        io = load_file_io(properties=self.properties, location=metadata_location)
        file = io.new_input(metadata_location)
        metadata = FromInputFile.table_metadata(file)
        return Table(
            identifier=(*Catalog.identifier_to_tuple(table_namespace), table_name),
            metadata=metadata,
            metadata_location=metadata_location,
            io=self._load_file_io(location=metadata_location, table_properties=metadata.properties),
            catalog=self,
        )

    @override
    def create_table(
        self,
        identifier: str | Identifier,
        schema: Schema | pa.Schema,
        location: str | None = None,
        partition_spec: PartitionSpec = UNPARTITIONED_PARTITION_SPEC,
        sort_order: SortOrder = UNSORTED_SORT_ORDER,
        properties: Properties = EMPTY_DICT,
    ) -> Table:
        """
        Create an Iceberg table.

        Args:
            identifier: Table identifier.
            schema: Table's schema.
            location: Location for the table. Optional Argument.
            partition_spec: PartitionSpec for the table.
            sort_order: SortOrder for the table.
            properties: Table properties that can be a string based dictionary.

        Returns:
            Table: the created table instance.

        Raises:
            AlreadyExistsError: If a table with the name already exists.
            ValueError: If the identifier is invalid, or no path is given to store metadata.

        """
        schema = self._convert_schema_if_needed(
            schema,
            cast(
                TableVersion,
                int(properties.get(TableProperties.FORMAT_VERSION, TableProperties.DEFAULT_FORMAT_VERSION)),
            ),
        )

        namespace_identifier = Catalog.namespace_from(identifier)
        table_name = Catalog.table_name_from(identifier)
        self._check_namespace_exists_in_strict_mode(namespace_identifier)
        self._check_table_does_not_exist(identifier)

        namespace = Catalog.namespace_to_string(namespace_identifier)
        location = self._resolve_table_location(location, namespace, table_name)
        location_provider = load_location_provider(table_location=location, table_properties=properties)
        metadata_location = location_provider.new_table_metadata_file_location()
        metadata = new_table_metadata(
            location=location, schema=schema, partition_spec=partition_spec, sort_order=sort_order, properties=properties
        )
        io = load_file_io(properties=self.properties, location=metadata_location)
        self._write_metadata(metadata, io, metadata_location)

        with Session(self.engine) as session:
            try:
                session.execute(insert(IcebergTables).values(**self._create_table_row(namespace, table_name, metadata_location)))
                session.commit()
            except IntegrityError as e:
                raise TableAlreadyExistsError(f"Table {namespace}.{table_name} already exists") from e

        return self.load_table(identifier=identifier)

    @override
    def register_table(self, identifier: str | Identifier, metadata_location: str, overwrite: bool = False) -> Table:
        """Register a new table using existing metadata.

        Args:
            identifier (Union[str, Identifier]): Table identifier for the table
            metadata_location (str): The location to the metadata
            overwrite (bool): Whether to overwrite the existing table, default False

        Returns:
            Table: The newly registered table

        Raises:
            TableAlreadyExistsError: If the table already exists
            NoSuchNamespaceError: If namespace does not exist in strict mode
            FileNotFoundError: If the metadata file does not exist
            ValidationError: If the file is not valid table metadata
            NotImplementedError: If overwrite is True
        """
        if overwrite:
            raise NotImplementedError("`overwrite` isn't supported")

        namespace_tuple = Catalog.namespace_from(identifier)
        namespace = Catalog.namespace_to_string(namespace_tuple)
        table_name = Catalog.table_name_from(identifier)
        self._check_namespace_exists_in_strict_mode(namespace)

        # Check the name, then read the metadata, then insert the row, so a failed read leaves no table behind
        with Session(self.engine) as session:
            if session.get(IcebergTables, (self.name, namespace, table_name)) is not None:
                raise TableAlreadyExistsError(f"Table {namespace}.{table_name} already exists")
        table = self._convert_orm_to_iceberg(
            IcebergTables(self.name, namespace, table_name, metadata_location, previous_metadata_location=None)
        )

        with Session(self.engine) as session:
            try:
                session.execute(insert(IcebergTables).values(**self._create_table_row(namespace, table_name, metadata_location)))
                session.commit()
            except IntegrityError as e:
                raise TableAlreadyExistsError(f"Table {namespace}.{table_name} already exists") from e

        return table

    @override
    def load_table(self, identifier: str | Identifier) -> Table:
        """Load the table's metadata and return the table instance.

        You can also use this method to check for table existence using 'try catalog.table() except NoSuchTableError'.
        Note: This method doesn't scan data stored in the table.

        Args:
            identifier (str | Identifier): Table identifier.

        Returns:
            Table: the table instance with its metadata.

        Raises:
            NoSuchTableError: If a table with the name does not exist.
        """
        namespace_tuple = Catalog.namespace_from(identifier)
        namespace = Catalog.namespace_to_string(namespace_tuple)
        table_name = Catalog.table_name_from(identifier)
        with Session(self.engine) as session:
            stmt = select(IcebergTables).where(
                IcebergTables.catalog_name == self.name,
                IcebergTables.table_namespace == namespace,
                IcebergTables.table_name == table_name,
            )
            if (type_filter := self._iceberg_type_filter()) is not None:
                stmt = stmt.where(type_filter)
            result = session.scalar(stmt)
        if result:
            return self._convert_orm_to_iceberg(result)
        raise NoSuchTableError(f"Table does not exist: {namespace}.{table_name}")

    @override
    def drop_table(self, identifier: str | Identifier) -> None:
        """Drop a table.

        Args:
            identifier (str | Identifier): Table identifier.

        Raises:
            NoSuchTableError: If a table with the name does not exist.
        """
        namespace_tuple = Catalog.namespace_from(identifier)
        namespace = Catalog.namespace_to_string(namespace_tuple)
        table_name = Catalog.table_name_from(identifier)
        type_filter = self._iceberg_type_filter()
        with Session(self.engine) as session:
            if self.engine.dialect.supports_sane_rowcount:
                stmt = delete(IcebergTables).where(
                    IcebergTables.catalog_name == self.name,
                    IcebergTables.table_namespace == namespace,
                    IcebergTables.table_name == table_name,
                )
                if type_filter is not None:
                    stmt = stmt.where(type_filter)
                res = cast(CursorResult[Any], session.execute(stmt))
                if res.rowcount < 1:
                    raise NoSuchTableError(f"Table does not exist: {namespace}.{table_name}")
            else:
                try:
                    query = (
                        session.query(IcebergTables)
                        .with_for_update(of=IcebergTables)
                        .filter(
                            IcebergTables.catalog_name == self.name,
                            IcebergTables.table_namespace == namespace,
                            IcebergTables.table_name == table_name,
                        )
                    )
                    if type_filter is not None:
                        query = query.filter(type_filter)
                    tbl = query.one()
                    session.delete(tbl)
                except NoResultFound as e:
                    raise NoSuchTableError(f"Table does not exist: {namespace}.{table_name}") from e
            session.commit()

    def unregister_table(self, identifier: str | Identifier) -> tuple[str, TableMetadata]:
        """Unregister a table from the catalog without removing data or metadata files.

        Args:
            identifier (str | Identifier): Table identifier.

        Returns:
            tuple[str, TableMetadata]: The last metadata location and corresponding table metadata.

        Raises:
            NoSuchTableError: If a table with the name does not exist.
            CommitFailedException: If the metadata location changed concurrently.
        """
        namespace = Catalog.namespace_to_string(Catalog.namespace_from(identifier))
        table_name = Catalog.table_name_from(identifier)
        table = self.load_table(identifier)
        filters = [
            IcebergTables.catalog_name == self.name,
            IcebergTables.table_namespace == namespace,
            IcebergTables.table_name == table_name,
            IcebergTables.metadata_location == table.metadata_location,
        ]
        if (type_filter := self._iceberg_type_filter()) is not None:
            filters.append(type_filter)
        error_message = f"Cannot unregister table {namespace}.{table_name}: metadata location has changed or table was dropped"
        with Session(self.engine) as session:
            if self.engine.dialect.supports_sane_rowcount:
                result = cast(CursorResult[Any], session.execute(delete(IcebergTables).where(*filters)))
                if result.rowcount < 1:
                    raise CommitFailedException(error_message)
            else:
                try:
                    row = session.query(IcebergTables).with_for_update(of=IcebergTables).filter(*filters).one()
                except NoResultFound as e:
                    raise CommitFailedException(error_message) from e
                session.delete(row)
            session.commit()
        return table.metadata_location, table.metadata

    @override
    def rename_table(self, from_identifier: str | Identifier, to_identifier: str | Identifier) -> Table:
        """Rename a fully classified table name.

        Args:
            from_identifier (str | Identifier): Existing table identifier.
            to_identifier (str | Identifier): New table identifier.

        Returns:
            Table: the updated table instance with its metadata.

        Raises:
            NoSuchTableError: If a table with the name does not exist.
            TableAlreadyExistsError: If a table with the new name already exist.
            NoSuchNamespaceError: If the target namespace does not exist.
        """
        from_namespace_tuple = Catalog.namespace_from(from_identifier)
        from_namespace = Catalog.namespace_to_string(from_namespace_tuple)
        from_table_name = Catalog.table_name_from(from_identifier)
        to_namespace_tuple = Catalog.namespace_from(to_identifier)
        to_namespace = Catalog.namespace_to_string(to_namespace_tuple)
        to_table_name = Catalog.table_name_from(to_identifier)
        if not self.namespace_exists(to_namespace):
            raise NoSuchNamespaceError(f"Namespace does not exist: {to_namespace}")
        type_filter = self._iceberg_type_filter()
        with Session(self.engine) as session:
            try:
                if self.engine.dialect.supports_sane_rowcount:
                    stmt = (
                        update(IcebergTables)
                        .where(
                            IcebergTables.catalog_name == self.name,
                            IcebergTables.table_namespace == from_namespace,
                            IcebergTables.table_name == from_table_name,
                        )
                        .values(table_namespace=to_namespace, table_name=to_table_name)
                    )
                    if type_filter is not None:
                        stmt = stmt.where(type_filter)
                    result = cast(CursorResult[Any], session.execute(stmt))
                    if result.rowcount < 1:
                        raise NoSuchTableError(f"Table does not exist: {from_namespace}.{from_table_name}")
                else:
                    try:
                        query = (
                            session.query(IcebergTables)
                            .with_for_update(of=IcebergTables)
                            .filter(
                                IcebergTables.catalog_name == self.name,
                                IcebergTables.table_namespace == from_namespace,
                                IcebergTables.table_name == from_table_name,
                            )
                        )
                        if type_filter is not None:
                            query = query.filter(type_filter)
                        tbl = query.one()
                        tbl.table_namespace = to_namespace
                        tbl.table_name = to_table_name
                    except NoResultFound as e:
                        raise NoSuchTableError(f"Table does not exist: {from_namespace}.{from_table_name}") from e
                session.commit()
            except IntegrityError as e:
                raise TableAlreadyExistsError(f"Table {to_namespace}.{to_table_name} already exists") from e
        return self.load_table(to_identifier)

    @override
    def commit_table(
        self, table: Table, requirements: tuple[TableRequirement, ...], updates: tuple[TableUpdate, ...]
    ) -> CommitTableResponse:
        """Commit updates to a table.

        Args:
            table (Table): The table to be updated.
            requirements: (Tuple[TableRequirement, ...]): Table requirements.
            updates: (Tuple[TableUpdate, ...]): Table updates.

        Returns:
            CommitTableResponse: The updated metadata.

        Raises:
            NoSuchTableError: If a table with the given identifier does not exist.
            CommitFailedException: Requirement not met, or a conflict with a concurrent commit.
        """
        table_identifier = table.name()
        namespace_tuple = Catalog.namespace_from(table_identifier)
        namespace = Catalog.namespace_to_string(namespace_tuple)
        table_name = Catalog.table_name_from(table_identifier)

        current_table: Table | None
        try:
            current_table = self.load_table(table_identifier)
        except NoSuchTableError:
            current_table = None
            self._check_namespace_exists_in_strict_mode(namespace)

        updated_staged_table = self._update_and_stage_table(current_table, table.name(), requirements, updates)
        if current_table and updated_staged_table.metadata == current_table.metadata:
            # no changes, do nothing
            return CommitTableResponse(metadata=current_table.metadata, metadata_location=current_table.metadata_location)
        self._write_metadata(
            metadata=updated_staged_table.metadata,
            io=updated_staged_table.io,
            metadata_path=updated_staged_table.metadata_location,
        )

        with Session(self.engine) as session:
            if current_table:
                # table exists, update it
                if self.engine.dialect.supports_sane_rowcount:
                    stmt = (
                        update(IcebergTables)
                        .where(
                            IcebergTables.catalog_name == self.name,
                            IcebergTables.table_namespace == namespace,
                            IcebergTables.table_name == table_name,
                            IcebergTables.metadata_location == current_table.metadata_location,
                        )
                        .values(
                            metadata_location=updated_staged_table.metadata_location,
                            previous_metadata_location=current_table.metadata_location,
                        )
                    )
                    result = cast(CursorResult[Any], session.execute(stmt))
                    if result.rowcount < 1:
                        raise CommitFailedException(f"Table has been updated by another process: {namespace}.{table_name}")
                else:
                    try:
                        tbl = (
                            session.query(IcebergTables)
                            .with_for_update(of=IcebergTables)
                            .filter(
                                IcebergTables.catalog_name == self.name,
                                IcebergTables.table_namespace == namespace,
                                IcebergTables.table_name == table_name,
                                IcebergTables.metadata_location == current_table.metadata_location,
                            )
                            .one()
                        )
                        tbl.metadata_location = updated_staged_table.metadata_location
                        tbl.previous_metadata_location = current_table.metadata_location
                    except NoResultFound as e:
                        raise CommitFailedException(f"Table has been updated by another process: {namespace}.{table_name}") from e
                session.commit()
            else:
                # table does not exist, create it
                try:
                    row = self._create_table_row(namespace, table_name, updated_staged_table.metadata_location)
                    session.execute(insert(IcebergTables).values(**row))
                    session.commit()
                except IntegrityError as e:
                    raise TableAlreadyExistsError(f"Table {namespace}.{table_name} already exists") from e

        return CommitTableResponse(
            metadata=updated_staged_table.metadata, metadata_location=updated_staged_table.metadata_location
        )

    @override
    def namespace_exists(self, namespace: str | Identifier) -> bool:
        namespace_tuple = Catalog.identifier_to_tuple(namespace)
        namespace_name = Catalog.namespace_to_string(namespace_tuple, NoSuchNamespaceError)
        namespace_starts_with = namespace_name.replace("!", "!!").replace("_", "!_").replace("%", "!%") + ".%"

        # LIKE keeps the lookup index-friendly but is case-insensitive on some backends (e.g. SQLite),
        # so the prefix is also compared with "=", which follows the same rules as the exact lookups
        prefix = f"{namespace_name}."
        with Session(self.engine) as session:
            stmt = (
                select(IcebergTables)
                .where(
                    IcebergTables.catalog_name == self.name,
                    (IcebergTables.table_namespace == namespace_name)
                    | (
                        IcebergTables.table_namespace.like(namespace_starts_with, escape="!")
                        & (func.substr(IcebergTables.table_namespace, 1, len(prefix)) == prefix)
                    ),
                )
                .limit(1)
            )
            result = session.execute(stmt).all()
            if result:
                return True
            stmt = (
                select(IcebergNamespaceProperties)
                .where(
                    IcebergNamespaceProperties.catalog_name == self.name,
                    (IcebergNamespaceProperties.namespace == namespace_name)
                    | (
                        IcebergNamespaceProperties.namespace.like(namespace_starts_with, escape="!")
                        & (func.substr(IcebergNamespaceProperties.namespace, 1, len(prefix)) == prefix)
                    ),
                )
                .limit(1)
            )
            result = session.execute(stmt).all()
            if result:
                return True
        return False

    def _check_namespace_exists_in_strict_mode(self, namespace: str | Identifier) -> None:
        if self._strict_mode and not self.namespace_exists(namespace):
            raise NoSuchNamespaceError(f"Namespace does not exist: {namespace}")

    @override
    def _get_default_warehouse_location(self, database_name: str, table_name: str) -> str:
        try:
            return super()._get_default_warehouse_location(database_name, table_name)
        except NoSuchNamespaceError:
            # Namespace can be missing when strict mode is disabled
            if warehouse_path := self.properties.get(WAREHOUSE_LOCATION):
                return f"{warehouse_path.rstrip('/')}/{database_name}/{table_name}"
            raise ValueError("No default path is set, please specify a location when creating a table") from None

    @staticmethod
    def _check_for_reserved_properties(properties: Properties) -> None:
        for reserved_key in IcebergNamespaceProperties.NAMESPACE_MINIMAL_PROPERTIES:
            if reserved_key in properties:
                raise ValueError(f"Cannot set reserved property: {reserved_key}")

    @override
    def create_namespace(self, namespace: str | Identifier, properties: Properties = EMPTY_DICT) -> None:
        """Create a namespace in the catalog.

        Args:
            namespace (str | Identifier): Namespace identifier.
            properties (Properties): A string dictionary of properties for the given namespace.

        Raises:
            NamespaceAlreadyExistsError: If a namespace with the given name already exists.
            ValueError: If properties set a reserved property.
        """
        if self.namespace_exists(namespace):
            raise NamespaceAlreadyExistsError(f"Namespace {namespace} already exists")

        self._check_for_reserved_properties(properties)
        create_properties = {**properties, **IcebergNamespaceProperties.NAMESPACE_MINIMAL_PROPERTIES}
        namespace_string = Catalog.namespace_to_string(namespace, NoSuchNamespaceError)
        with Session(self.engine) as session:
            try:
                for key, value in create_properties.items():
                    session.add(
                        IcebergNamespaceProperties(
                            catalog_name=self.name,
                            namespace=namespace_string,
                            property_key=key,
                            property_value=value,
                        )
                    )
                session.commit()
            except IntegrityError as e:
                if any(k is None or v is None for k, v in create_properties.items()):
                    raise
                raise NamespaceAlreadyExistsError(f"Namespace {namespace} already exists") from e

    @override
    def drop_namespace(self, namespace: str | Identifier) -> None:
        """Drop a namespace.

        Args:
            namespace (str | Identifier): Namespace identifier.

        Raises:
            NoSuchNamespaceError: If a namespace with the given name does not exist.
            NamespaceNotEmptyError: If the namespace is not empty.
        """
        if not self.namespace_exists(namespace):
            raise NoSuchNamespaceError(f"Namespace does not exist: {namespace}")

        namespace_str = Catalog.namespace_to_string(namespace)
        if child_namespaces := self.list_namespaces(namespace_str):
            raise NamespaceNotEmptyError(f"Namespace {namespace_str} is not empty. {len(child_namespaces)} namespaces exist.")

        if tables := self.list_tables(namespace):
            raise NamespaceNotEmptyError(f"Namespace {namespace_str} is not empty. {len(tables)} tables exist.")

        if self._schema_version == "v1" and (views := self.list_views(namespace)):
            raise NamespaceNotEmptyError(f"Namespace {namespace_str} is not empty. {len(views)} views exist.")

        with Session(self.engine) as session:
            session.execute(
                delete(IcebergNamespaceProperties).where(
                    IcebergNamespaceProperties.catalog_name == self.name,
                    IcebergNamespaceProperties.namespace == namespace_str,
                )
            )
            session.commit()

    @override
    def list_tables(self, namespace: str | Identifier) -> list[Identifier]:
        """List tables under the given namespace in the catalog.

        Args:
            namespace (str | Identifier): Namespace identifier to search.

        Returns:
            List[Identifier]: list of table identifiers.

        Raises:
            NoSuchNamespaceError: If a namespace with the given name does not exist.
        """
        if namespace and not self.namespace_exists(namespace):
            raise NoSuchNamespaceError(f"Namespace does not exist: {namespace}")

        namespace = Catalog.namespace_to_string(namespace)
        stmt = select(IcebergTables).where(
            IcebergTables.catalog_name == self.name,
            IcebergTables.table_namespace == namespace,
        )

        if (type_filter := self._iceberg_type_filter()) is not None:
            stmt = stmt.where(type_filter)

        with Session(self.engine) as session:
            result = session.scalars(stmt)
            return [(*Catalog.identifier_to_tuple(table.table_namespace), table.table_name) for table in result]

    @override
    def list_namespaces(self, namespace: str | Identifier = ()) -> list[Identifier]:
        """List namespaces from the given namespace. If not given, list top-level namespaces from the catalog.

        Args:
            namespace (str | Identifier): Namespace identifier to search.

        Returns:
            List[Identifier]: a List of namespace identifiers.

        Raises:
            NoSuchNamespaceError: If a namespace with the given name does not exist.
        """
        if namespace and not self.namespace_exists(namespace):
            raise NoSuchNamespaceError(f"Namespace does not exist: {namespace}")

        table_stmt = select(IcebergTables.table_namespace).where(IcebergTables.catalog_name == self.name)
        namespace_stmt = select(IcebergNamespaceProperties.namespace).where(IcebergNamespaceProperties.catalog_name == self.name)
        namespace_tuple = Catalog.identifier_to_tuple(namespace)
        if namespace:
            namespace_name = Catalog.namespace_to_string(namespace, NoSuchNamespaceError)
            namespace_tuple = Catalog.identifier_to_tuple(namespace_name)
            namespace_like = namespace_name + "%"
            table_stmt = table_stmt.where(IcebergTables.table_namespace.like(namespace_like))
            namespace_stmt = namespace_stmt.where(IcebergNamespaceProperties.namespace.like(namespace_like))
        stmt = union(
            table_stmt,
            namespace_stmt,
        )
        with Session(self.engine) as session:
            sub_namespaces_level_length = len(namespace_tuple) + 1

            return list(
                {  # only get distinct namespaces
                    ns[:sub_namespaces_level_length]  # truncate to the required level
                    for ns in {Catalog.identifier_to_tuple(ns) for ns in session.execute(stmt).scalars()}
                    if len(ns) >= sub_namespaces_level_length  # only get sub namespaces/children
                    and ns[: sub_namespaces_level_length - 1] == namespace_tuple
                    # exclude fuzzy matches when `namespace` contains `%` or `_`
                }
            )

    @override
    def load_namespace_properties(self, namespace: str | Identifier) -> Properties:
        """Get properties for a namespace.

        Args:
            namespace (str | Identifier): Namespace identifier.

        Returns:
            Properties: Properties for the given namespace.

        Raises:
            NoSuchNamespaceError: If a namespace with the given name does not exist.
        """
        namespace_str = Catalog.namespace_to_string(namespace)
        if not self.namespace_exists(namespace):
            raise NoSuchNamespaceError(f"Namespace {namespace_str} does not exists")

        stmt = select(IcebergNamespaceProperties).where(
            IcebergNamespaceProperties.catalog_name == self.name, IcebergNamespaceProperties.namespace == namespace_str
        )
        with Session(self.engine) as session:
            result = session.scalars(stmt)
            return {
                props.property_key: props.property_value
                for props in result
                if props.property_key not in IcebergNamespaceProperties.NAMESPACE_MINIMAL_PROPERTIES
            }

    @override
    def update_namespace_properties(
        self, namespace: str | Identifier, removals: set[str] | None = None, updates: Properties = EMPTY_DICT
    ) -> PropertiesUpdateSummary:
        """Remove provided property keys and update properties for a namespace.

        Args:
            namespace (str | Identifier): Namespace identifier.
            removals (Set[str]): Set of property keys that need to be removed. Optional Argument.
            updates (Properties): Properties to be updated for the given namespace.

        Raises:
            NoSuchNamespaceError: If a namespace with the given name does not exist.
            ValueError: If removals and updates have overlapping keys, or updates set a reserved property.
        """
        namespace_str = Catalog.namespace_to_string(namespace)
        if not self.namespace_exists(namespace):
            raise NoSuchNamespaceError(f"Namespace {namespace_str} does not exists")

        self._check_for_reserved_properties(updates)

        current_properties = self.load_namespace_properties(namespace=namespace)
        properties_update_summary, _ = self._get_updated_props_and_update_summary(
            current_properties=current_properties, removals=removals, updates=updates
        )

        with Session(self.engine) as session:
            if properties_update_summary.removed:
                delete_stmt = delete(IcebergNamespaceProperties).where(
                    IcebergNamespaceProperties.catalog_name == self.name,
                    IcebergNamespaceProperties.namespace == namespace_str,
                    IcebergNamespaceProperties.property_key.in_(properties_update_summary.removed),
                )
                session.execute(delete_stmt)

            if updates:
                # SQLAlchemy does not (yet) support engine agnostic UPSERT
                # https://docs.sqlalchemy.org/en/20/orm/queryguide/dml.html#orm-upsert-statements
                # This is not a problem since it runs in a single transaction
                delete_stmt = delete(IcebergNamespaceProperties).where(
                    IcebergNamespaceProperties.catalog_name == self.name,
                    IcebergNamespaceProperties.namespace == namespace_str,
                    IcebergNamespaceProperties.property_key.in_(set(updates.keys())),
                )
                session.execute(delete_stmt)
                insert_stmt_values = [
                    {
                        IcebergNamespaceProperties.catalog_name: self.name,
                        IcebergNamespaceProperties.namespace: namespace_str,
                        IcebergNamespaceProperties.property_key: property_key,
                        IcebergNamespaceProperties.property_value: property_value,
                    }
                    for property_key, property_value in updates.items()
                ]
                insert_stmt = insert(IcebergNamespaceProperties).values(insert_stmt_values)
                session.execute(insert_stmt)

            remaining_stmt = (
                select(IcebergNamespaceProperties)
                .where(
                    IcebergNamespaceProperties.catalog_name == self.name,
                    IcebergNamespaceProperties.namespace == namespace_str,
                )
                .limit(1)
            )
            if properties_update_summary.removed and not session.execute(remaining_stmt).all():
                # A namespace without tables only exists through its properties
                for key, value in IcebergNamespaceProperties.NAMESPACE_MINIMAL_PROPERTIES.items():
                    session.add(
                        IcebergNamespaceProperties(
                            catalog_name=self.name,
                            namespace=namespace_str,
                            property_key=key,
                            property_value=value,
                        )
                    )
            session.commit()
        return properties_update_summary

    def _check_view_support(self) -> None:
        if self._schema_version != "v1":
            raise NotImplementedError(VIEW_NOT_SUPPORTED_MESSAGE)

    def _view_row_filter(self, namespace: str, view_name: str) -> tuple[ColumnElement[bool], ...]:
        return (
            IcebergTables.catalog_name == self.name,
            IcebergTables.table_namespace == namespace,
            IcebergTables.table_name == view_name,
            IcebergTables.iceberg_type == ICEBERG_VIEW_TYPE,
        )

    def _insert_view_row(self, namespace: str, view_name: str, metadata_location: str) -> None:
        with Session(self.engine) as session:
            try:
                row = self._create_table_row(namespace, view_name, metadata_location, ICEBERG_VIEW_TYPE)
                session.execute(insert(IcebergTables).values(**row))
                session.commit()
            except IntegrityError as e:
                raise ViewAlreadyExistsError(f"View {namespace}.{view_name} already exists") from e

    @staticmethod
    def _new_view_metadata_location(metadata: ViewMetadata) -> str:
        # Unlike tables, views default to gzip, see Java's ViewProperties
        properties = {TableProperties.METADATA_COMPRESSION: GZIP, **metadata.properties}
        return load_location_provider(metadata.location, properties).new_table_metadata_file_location()

    @override
    def create_view(
        self,
        identifier: str | Identifier,
        schema: Schema | pa.Schema,
        view_version: ViewVersion,
        location: str | None = None,
        properties: Properties = EMPTY_DICT,
    ) -> View:
        self._check_view_support()
        namespace_identifier = Catalog.namespace_from(identifier)
        view_name = Catalog.table_name_from(identifier)
        self._check_namespace_exists_in_strict_mode(namespace_identifier)

        namespace = Catalog.namespace_to_string(namespace_identifier)
        if self.table_exists(identifier):
            raise TableAlreadyExistsError(f"Table with same name already exists: {namespace}.{view_name}")
        if self.view_exists(identifier):
            raise ViewAlreadyExistsError(f"View {namespace}.{view_name} already exists")

        view_version.validate_representations()

        fresh_schema = assign_fresh_schema_ids(self._convert_schema_if_needed(schema))
        version = view_version.model_copy(update={"version_id": 1, "schema_id": fresh_schema.schema_id})
        metadata = ViewMetadata(
            view_uuid=str(uuid.uuid4()),
            format_version=1,
            location=self._resolve_table_location(location, namespace, view_name),
            schemas=[fresh_schema],
            current_version_id=version.version_id,
            versions=[version],
            version_log=[ViewHistoryEntry(timestamp_ms=version.timestamp_ms, version_id=version.version_id)],
            properties=properties,
        )
        metadata_location = self._new_view_metadata_location(metadata)
        io = load_file_io(properties=self.properties, location=metadata_location)
        ToOutputFile.view_metadata(metadata, io.new_output(metadata_location), overwrite=True)

        self._insert_view_row(namespace, view_name, metadata_location)
        return View(
            identifier=(*namespace_identifier, view_name),
            metadata=metadata,
            metadata_location=metadata_location,
        )

    @override
    def replace_view(
        self,
        identifier: str | Identifier,
        schema: Schema | pa.Schema,
        view_version: ViewVersion,
        location: str | None = None,
        properties: Properties = EMPTY_DICT,
    ) -> View:
        raise NotImplementedError

    @override
    def list_views(self, namespace: str | Identifier) -> list[Identifier]:
        self._check_view_support()
        if namespace and not self.namespace_exists(namespace):
            raise NoSuchNamespaceError(f"Namespace does not exist: {namespace}")

        namespace = Catalog.namespace_to_string(namespace)
        stmt = select(IcebergTables).where(
            IcebergTables.catalog_name == self.name,
            IcebergTables.table_namespace == namespace,
            IcebergTables.iceberg_type == ICEBERG_VIEW_TYPE,
        )
        with Session(self.engine) as session:
            result = session.scalars(stmt)
            return [(*Catalog.identifier_to_tuple(view.table_namespace), view.table_name) for view in result]

    @override
    def view_exists(self, identifier: str | Identifier) -> bool:
        self._check_view_support()
        namespace = Catalog.namespace_to_string(Catalog.namespace_from(identifier))
        view_name = Catalog.table_name_from(identifier)
        stmt = select(IcebergTables.table_name).where(*self._view_row_filter(namespace, view_name)).limit(1)
        with Session(self.engine) as session:
            return session.scalar(stmt) is not None

    @override
    def register_view(self, identifier: str | Identifier, metadata_location: str) -> View:
        self._check_view_support()
        if not metadata_location:
            raise ValueError("Cannot register an empty metadata file location as a view")
        namespace_identifier = Catalog.namespace_from(identifier)
        namespace = Catalog.namespace_to_string(namespace_identifier)
        view_name = Catalog.table_name_from(identifier)
        self._check_namespace_exists_in_strict_mode(namespace)
        if self.view_exists(identifier):
            raise ViewAlreadyExistsError(f"View {namespace}.{view_name} already exists")
        if self.table_exists(identifier):
            raise TableAlreadyExistsError(f"Table with same name already exists: {namespace}.{view_name}")

        io = load_file_io(properties=self.properties, location=metadata_location)
        metadata = FromInputFile.view_metadata(io.new_input(metadata_location))

        self._insert_view_row(namespace, view_name, metadata_location)
        return View(
            identifier=(*namespace_identifier, view_name),
            metadata=metadata,
            metadata_location=metadata_location,
        )

    @override
    def drop_view(self, identifier: str | Identifier) -> None:
        self._check_view_support()
        namespace = Catalog.namespace_to_string(Catalog.namespace_from(identifier))
        view_name = Catalog.table_name_from(identifier)

        view: View | None = None
        try:
            view = self.load_view(identifier)
        except FileNotFoundError:
            logger.warning("Failed to load view metadata for view: %s.%s", namespace, view_name, exc_info=True)

        with Session(self.engine) as session:
            try:
                row = (
                    session.query(IcebergTables)
                    .with_for_update(of=IcebergTables)
                    .filter(*self._view_row_filter(namespace, view_name))
                    .one()
                )
            except NoResultFound as e:
                raise NoSuchViewError(f"View does not exist: {namespace}.{view_name}") from e
            session.delete(row)
            session.commit()

        # Same as Java's CatalogUtil.dropViewMetadata
        if (
            view is not None
            and view.metadata_location
            and property_as_bool(view.properties, TableProperties.GC_ENABLED, TableProperties.GC_ENABLED_DEFAULT)
        ):
            io = load_file_io(properties=self.properties, location=view.metadata_location)
            delete_files(io, {view.metadata_location}, METADATA)

    @override
    def load_view(self, identifier: str | Identifier) -> View:
        self._check_view_support()
        namespace_identifier = Catalog.namespace_from(identifier)
        namespace = Catalog.namespace_to_string(namespace_identifier)
        view_name = Catalog.table_name_from(identifier)
        with Session(self.engine) as session:
            metadata_location = session.scalar(
                select(IcebergTables.metadata_location).where(*self._view_row_filter(namespace, view_name))
            )
        if not metadata_location:
            raise NoSuchViewError(f"View does not exist: {namespace}.{view_name}")

        io = load_file_io(properties=self.properties, location=metadata_location)
        return View(
            identifier=(*namespace_identifier, view_name),
            metadata=FromInputFile.view_metadata(io.new_input(metadata_location)),
            metadata_location=metadata_location,
        )

    @override
    def rename_view(self, from_identifier: str | Identifier, to_identifier: str | Identifier) -> None:
        self._check_view_support()
        from_namespace = Catalog.namespace_to_string(Catalog.namespace_from(from_identifier))
        from_view_name = Catalog.table_name_from(from_identifier)
        to_namespace = Catalog.namespace_to_string(Catalog.namespace_from(to_identifier))
        to_view_name = Catalog.table_name_from(to_identifier)
        if (from_namespace, from_view_name) == (to_namespace, to_view_name):
            return

        if not self.namespace_exists(to_namespace):
            raise NoSuchNamespaceError(f"Namespace does not exist: {to_namespace}")
        if not self.view_exists(from_identifier):
            raise NoSuchViewError(f"View does not exist: {from_namespace}.{from_view_name}")
        if self.table_exists(to_identifier):
            raise ViewAlreadyExistsError(
                f"Cannot rename {from_namespace}.{from_view_name} to {to_namespace}.{to_view_name}. Table already exists"
            )
        if self.view_exists(to_identifier):
            raise ViewAlreadyExistsError(
                f"Cannot rename {from_namespace}.{from_view_name} to {to_namespace}.{to_view_name}. View already exists"
            )

        with Session(self.engine) as session:
            try:
                try:
                    row = (
                        session.query(IcebergTables)
                        .with_for_update(of=IcebergTables)
                        .filter(*self._view_row_filter(from_namespace, from_view_name))
                        .one()
                    )
                except NoResultFound as e:
                    raise NoSuchViewError(f"View does not exist: {from_namespace}.{from_view_name}") from e
                row.table_namespace = to_namespace
                row.table_name = to_view_name
                session.commit()
            except IntegrityError as e:
                raise ViewAlreadyExistsError(f"View {to_namespace}.{to_view_name} already exists") from e

    def close(self) -> None:
        """Close the catalog and release database connections.

        This method closes the SQLAlchemy engine and disposes of all connection pools.
        This ensures that any cached connections are properly closed, which is especially
        important for blobfuse scenarios where file handles need to be closed for
        data to be flushed to persistent storage.
        """
        if hasattr(self, "engine"):
            self.engine.dispose()
        super().close()
