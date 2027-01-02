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
from abc import ABC, abstractmethod
from collections.abc import Callable
from typing import (
    Any,
)
from uuid import UUID

from cachetools import cached
from rich.console import Console
from rich.table import Column
from rich.table import Table as RichTable
from rich.text import Text
from rich.tree import Tree

from pyiceberg.manifest import ManifestFile
from pyiceberg.partitioning import PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.table.metadata import TableMetadata
from pyiceberg.table.refs import SnapshotRefType
from pyiceberg.typedef import IcebergBaseModel, Identifier, Properties
from pyiceberg.view import View


def _file_path_reader(table: Table, history: bool) -> Callable[[ManifestFile], list[str]]:
    def paths(manifest: ManifestFile) -> list[str]:
        return [entry.data_file.file_path for entry in manifest.fetch_manifest_entry(table.io, discard_deleted=False)]

    if not history:
        return paths

    # A manifest can appear in many snapshots, and their manifest lists can assign it a different first_row_id
    return cached({}, key=lambda manifest: (manifest.manifest_path, manifest.first_row_id))(paths)


class Output(ABC):
    """Output interface for exporting."""

    @abstractmethod
    def exception(self, ex: Exception) -> None: ...

    @abstractmethod
    def identifiers(self, identifiers: list[Identifier]) -> None: ...

    @abstractmethod
    def describe_table(self, table: Table) -> None: ...

    @abstractmethod
    def describe_view(self, view: View) -> None: ...

    @abstractmethod
    def files(self, table: Table, history: bool) -> None: ...

    @abstractmethod
    def describe_properties(self, properties: Properties) -> None: ...

    @abstractmethod
    def text(self, response: str) -> None: ...

    @abstractmethod
    def schema(self, schema: Schema) -> None: ...

    @abstractmethod
    def spec(self, spec: PartitionSpec) -> None: ...

    @abstractmethod
    def uuid(self, uuid: UUID | None) -> None: ...

    @abstractmethod
    def version(self, version: str) -> None: ...

    @abstractmethod
    def describe_refs(self, refs: list[tuple[str, SnapshotRefType, dict[str, str]]]) -> None: ...


class ConsoleOutput(Output):
    """Writes to the console."""

    verbose: bool

    def __init__(self, **properties: Any) -> None:
        self.verbose = properties.get("verbose", False)

    def _table(self, columns: int = 2) -> RichTable:
        # Rich cuts off long values with an ellipsis by default, fold them onto the next line instead
        return RichTable.grid(*(Column(overflow="fold") for _ in range(columns)), padding=(0, 2))

    def _console(self, *, stderr: bool = False, soft_wrap: bool = False) -> Console:
        # Keys, names, paths and other values rendered here come from catalogs
        # and metadata. Markup and emoji codes stay off so bracket and colon text remains literal.
        return Console(markup=False, emoji=False, stderr=stderr, soft_wrap=soft_wrap)

    def exception(self, ex: Exception) -> None:
        if self.verbose:
            self._console(stderr=True).print_exception()
        else:
            self._console(stderr=True).print(ex)

    def identifiers(self, identifiers: list[Identifier]) -> None:
        self._console(soft_wrap=True).print("\n".join(".".join(identifier) for identifier in identifiers))

    def describe_table(self, table: Table) -> None:
        metadata = table.metadata
        table_properties = self._table()

        for key, value in metadata.properties.items():
            table_properties.add_row(key, value)

        schema_tree = Tree(f"Schema, id={table.metadata.current_schema_id}")
        for field in table.schema().fields:
            schema_tree.add(str(field))

        snapshot_tree = Tree("Snapshots")
        for snapshot in metadata.snapshots:
            snapshot_tree.add(f"Snapshot {snapshot.snapshot_id}, schema {snapshot.schema_id}: {snapshot.manifest_list}")

        output_table = self._table()
        output_table.add_row("Table format version", str(metadata.format_version))
        output_table.add_row("Metadata location", table.metadata_location)
        output_table.add_row("Table UUID", str(table.metadata.table_uuid))
        output_table.add_row("Last Updated", str(metadata.last_updated_ms))
        output_table.add_row("Partition spec", str(table.spec()))
        output_table.add_row("Sort order", str(table.sort_order()))
        output_table.add_row("Current schema", schema_tree)
        output_table.add_row("Current snapshot", str(table.current_snapshot()))
        output_table.add_row("Snapshots", snapshot_tree)
        output_table.add_row("Properties", table_properties)
        self._console().print(output_table)

    def describe_view(self, view: View) -> None:
        metadata = view.metadata
        view_properties = self._table()
        for key, value in metadata.properties.items():
            view_properties.add_row(key, value)

        schema_tree = Tree(f"Schema, id={view.current_version().schema_id}")
        for field in view.schema().fields:
            schema_tree.add(str(field))

        current_version = view.current_version()
        representations_tree = Tree("SQL representations")
        for repr in current_version.representations:
            representations_tree.add(Text(f"{repr.root.dialect}: {repr.root.sql}"))

        output_table = self._table()
        output_table.add_row("View format version", str(metadata.format_version))
        output_table.add_row("Metadata location", view.metadata_location)
        output_table.add_row("View UUID", str(metadata.view_uuid))
        output_table.add_row("Location", metadata.location)
        output_table.add_row("Current version", str(metadata.current_version_id))
        output_table.add_row("Current schema", schema_tree)
        output_table.add_row("SQL", representations_tree)
        output_table.add_row("Properties", view_properties)
        self._console().print(output_table)

    def files(self, table: Table, history: bool) -> None:
        if history:
            snapshots = table.metadata.snapshots
        elif snapshot := table.current_snapshot():
            snapshots = [snapshot]
        else:
            snapshots = []

        file_paths = _file_path_reader(table, history)
        snapshot_tree = Tree(f"Snapshots: {'.'.join(table.name())}")
        io = table.io
        encryption_manager = table.encryption_manager

        for snapshot in snapshots:
            list_tree = snapshot_tree.add(
                f"Snapshot {snapshot.snapshot_id}, schema {snapshot.schema_id}: {snapshot.manifest_list}"
            )

            manifest_list = snapshot.manifests(io, encryption_manager)
            for manifest in manifest_list:
                manifest_tree = list_tree.add(f"Manifest: {manifest.manifest_path}")
                for path in file_paths(manifest):
                    manifest_tree.add(f"Datafile: {path}")
        self._console().print(snapshot_tree)

    def describe_properties(self, properties: Properties) -> None:
        output_table = self._table()
        for k, v in properties.items():
            output_table.add_row(k, v)
        self._console().print(output_table)

    def text(self, response: str) -> None:
        self._console(soft_wrap=True).print(response)

    def schema(self, schema: Schema) -> None:
        output_table = self._table(columns=3)
        for field in schema.fields:
            output_table.add_row(field.name, str(field.field_type), field.doc or "")
        self._console().print(output_table)

    def spec(self, spec: PartitionSpec) -> None:
        self._console().print(str(spec))

    def uuid(self, uuid: UUID | None) -> None:
        self._console().print(str(uuid) if uuid else "missing")

    def version(self, version: str) -> None:
        self._console().print(version)

    def describe_refs(self, refs: list[tuple[str, SnapshotRefType, dict[str, str]]]) -> None:
        refs_table = RichTable(title="Snapshot Refs")
        for header in ("Ref", "Type", "Max ref age ms", "Min snapshots to keep", "Max snapshot age ms"):
            refs_table.add_column(header, overflow="fold")
        for name, type, ref_detail in refs:
            refs_table.add_row(
                name, type, ref_detail["max_ref_age_ms"], ref_detail["min_snapshots_to_keep"], ref_detail["max_snapshot_age_ms"]
            )
        self._console().print(refs_table)


class JsonOutput(Output):
    """Writes json to stdout."""

    verbose: bool

    def __init__(self, **properties: Any) -> None:
        self.verbose = properties.get("verbose", False)

    def _out(self, d: Any) -> None:
        print(json.dumps(d))

    def exception(self, ex: Exception) -> None:
        self._out({"type": ex.__class__.__name__, "message": str(ex)})

    def identifiers(self, identifiers: list[Identifier]) -> None:
        self._out([".".join(identifier) for identifier in identifiers])

    def describe_table(self, table: Table) -> None:
        class FauxTable(IcebergBaseModel):
            """Just to encode it using Pydantic."""

            identifier: Identifier
            metadata_location: str
            metadata: TableMetadata

        print(
            FauxTable(
                identifier=table.name(), metadata=table.metadata, metadata_location=table.metadata_location
            ).model_dump_json()
        )

    def describe_view(self, view: View) -> None:
        print(view.metadata.model_dump_json())

    def describe_properties(self, properties: Properties) -> None:
        self._out(properties)

    def text(self, response: str) -> None:
        print(json.dumps(response))

    def schema(self, schema: Schema) -> None:
        print(schema.model_dump_json())

    def files(self, table: Table, history: bool) -> None:
        if history:
            snapshots = table.metadata.snapshots
        else:
            snapshots = [current_snapshot] if (current_snapshot := table.current_snapshot()) else []

        io = table.io
        encryption_manager = table.encryption_manager
        file_paths = _file_path_reader(table, history)
        self._out(
            [
                {
                    "snapshot_id": snapshot.snapshot_id,
                    "schema_id": snapshot.schema_id,
                    "manifest_list": snapshot.manifest_list,
                    "manifests": [
                        {
                            "manifest_path": manifest.manifest_path,
                            "data_files": file_paths(manifest),
                        }
                        for manifest in snapshot.manifests(io, encryption_manager)
                    ],
                }
                for snapshot in snapshots
            ]
        )

    def spec(self, spec: PartitionSpec) -> None:
        print(spec.model_dump_json())

    def uuid(self, uuid: UUID | None) -> None:
        self._out({"uuid": str(uuid) if uuid else "missing"})

    def version(self, version: str) -> None:
        self._out({"version": version})

    def describe_refs(self, refs: list[tuple[str, SnapshotRefType, dict[str, str]]]) -> None:
        self._out([{"name": name, "type": ref_type, **detail} for name, ref_type, detail in refs])
