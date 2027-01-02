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
import json
import re
from typing import Any

import pytest
from pytest_mock import MockerFixture

from pyiceberg.catalog import Catalog
from pyiceberg.cli.output import ConsoleOutput, JsonOutput
from pyiceberg.manifest import ManifestFile, write_manifest_list
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.table.refs import SnapshotRefType
from pyiceberg.types import LongType, NestedField
from pyiceberg.view import View
from pyiceberg.view.metadata import ViewMetadata

# A closed Rich tag short enough to fit a Snapshot Refs cell. With markup enabled,
# Rich consumes the brackets and leaves "x".
_RICH_MARKUP = "[red]x[/]"


def test_json_describe_refs_emits_one_object_per_ref(capsys: pytest.CaptureFixture[str]) -> None:
    JsonOutput().describe_refs(
        [
            (
                "main",
                SnapshotRefType.BRANCH,
                {
                    "min_snapshots_to_keep": "1",
                    "max_snapshot_age_ms": "432000000",
                    "max_ref_age_ms": "forever",
                },
            )
        ]
    )

    assert json.loads(capsys.readouterr().out) == [
        {
            "name": "main",
            "type": "branch",
            "min_snapshots_to_keep": "1",
            "max_snapshot_age_ms": "432000000",
            "max_ref_age_ms": "forever",
        }
    ]


def test_files_history_reads_shared_manifest_once(
    catalog: Catalog, mocker: MockerFixture, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    import pyarrow as pa

    monkeypatch.setenv("COLUMNS", "20")
    catalog.create_namespace("default")
    table = catalog.create_table("default.t", Schema(NestedField(1, "x", LongType())))
    for value in (1, 2):
        table.append(pa.table({"x": [value]}))

    fetch = mocker.spy(ManifestFile, "fetch_manifest_entry")
    ConsoleOutput().files(table, history=True)
    # The narrow terminal splits the label, drop the line breaks and tree guides
    assert re.sub(r"[^\w:]", "", capsys.readouterr().out).count("Datafile:") == 3
    assert fetch.call_count == 2

    fetch.reset_mock()
    JsonOutput().files(table, history=True)
    snapshots = json.loads(capsys.readouterr().out)
    first, second = (snapshot["manifests"] for snapshot in snapshots)
    assert len(first) == 1
    assert len(second) == 2
    assert first[0] in second
    assert fetch.call_count == 2

    # Tables cannot be upgraded to v3 yet, so rewrite a manifest list as v3 to assign a first_row_id to each manifest
    snapshot = table.snapshots()[1]
    manifests = snapshot.manifests(table.io)
    with write_manifest_list(
        format_version=3,
        output_file=table.io.new_output(snapshot.manifest_list),
        snapshot_id=snapshot.snapshot_id,
        parent_snapshot_id=snapshot.parent_snapshot_id,
        sequence_number=snapshot.sequence_number,
        avro_compression="zstandard",
        first_row_id=0,
    ) as writer:
        writer.add_manifests(manifests)
    # The process-wide cache returns the same ManifestFile for a path, whatever its first_row_id
    mocker.patch("pyiceberg.manifest._manifest_cache._cache", None)

    fetch.reset_mock()
    JsonOutput().files(table, history=True)
    assert json.loads(capsys.readouterr().out) == snapshots
    assert [call.args[0].first_row_id for call in fetch.call_args_list] == [None, 0, 1]


def test_files_of_encrypted_table(table_v3_encrypted: Table, capsys: pytest.CaptureFixture[str]) -> None:
    ConsoleOutput().files(table_v3_encrypted, history=True)

    assert "Snapshot 1" in capsys.readouterr().out


def test_describe_properties_renders_rich_markup_literally(capsys: pytest.CaptureFixture[str]) -> None:
    ConsoleOutput().describe_properties({_RICH_MARKUP: _RICH_MARKUP})

    assert capsys.readouterr().out.count(_RICH_MARKUP) == 2


def test_describe_table_renders_rich_markup_literally(table_v1: Table, capsys: pytest.CaptureFixture[str]) -> None:
    snapshot = table_v1.metadata.snapshots[0].model_copy(update={"manifest_list": _RICH_MARKUP})
    table_v1.metadata = table_v1.metadata.model_copy(update={"properties": {"owner": _RICH_MARKUP}, "snapshots": [snapshot]})
    table_v1.metadata_location = _RICH_MARKUP

    ConsoleOutput().describe_table(table_v1)

    # Metadata location, the property value, and the snapshot manifest path in the tree.
    assert capsys.readouterr().out.count(_RICH_MARKUP) == 3


def test_describe_view_renders_rich_markup_literally(
    example_view_metadata_v1: dict[str, Any], capsys: pytest.CaptureFixture[str]
) -> None:
    metadata = ViewMetadata.model_validate(example_view_metadata_v1).model_copy(
        update={"location": _RICH_MARKUP, "properties": {"comment": _RICH_MARKUP}}
    )
    view = View(("default", "test_view"), metadata, metadata_location=_RICH_MARKUP)

    ConsoleOutput().describe_view(view)

    # Metadata location, view location, and the property value.
    assert capsys.readouterr().out.count(_RICH_MARKUP) == 3


def test_schema_renders_rich_markup_literally(capsys: pytest.CaptureFixture[str]) -> None:
    schema = Schema(NestedField(1, _RICH_MARKUP, LongType(), required=False, doc=_RICH_MARKUP))

    ConsoleOutput().schema(schema)

    assert capsys.readouterr().out.count(_RICH_MARKUP) == 2


def test_describe_refs_does_not_truncate_long_values(capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("COLUMNS", "80")
    ref_name = "a" * 100 + "_end"
    max_ref_age_ms = "1234567890" * 5

    ConsoleOutput().describe_refs(
        [
            (
                ref_name,
                SnapshotRefType.BRANCH,
                {
                    "min_snapshots_to_keep": "1",
                    "max_snapshot_age_ms": "432000000",
                    "max_ref_age_ms": max_ref_age_ms,
                },
            )
        ]
    )

    output = capsys.readouterr().out
    assert "…" not in output

    # Long values are folded over multiple lines, join the lines of each column again
    lines = output.splitlines()
    # Skip the header, its separator is drawn differently on legacy Windows terminals
    header_end = next(i for i, line in enumerate(lines) if line.startswith(("┡", "├")))
    rows = [line.split("│")[1:-1] for line in lines[header_end + 1 :] if line.startswith("│")]
    columns = ["".join(cell.strip() for cell in column) for column in zip(*rows, strict=True)]
    assert columns == [ref_name, "branch", max_ref_age_ms, "1", "432000000"]


def test_describe_refs_renders_rich_markup_literally(capsys: pytest.CaptureFixture[str]) -> None:
    ConsoleOutput().describe_refs(
        [
            (
                _RICH_MARKUP,
                SnapshotRefType.BRANCH,
                {
                    "min_snapshots_to_keep": "1",
                    "max_snapshot_age_ms": "2",
                    "max_ref_age_ms": _RICH_MARKUP,
                },
            )
        ]
    )

    assert capsys.readouterr().out.count(_RICH_MARKUP) == 2


def test_text_renders_rich_markup_literally(capsys: pytest.CaptureFixture[str]) -> None:
    ConsoleOutput().text(_RICH_MARKUP)

    assert _RICH_MARKUP in capsys.readouterr().out


def test_identifiers_render_rich_markup_literally(capsys: pytest.CaptureFixture[str]) -> None:
    ConsoleOutput().identifiers([(_RICH_MARKUP, "table")])

    assert f"{_RICH_MARKUP}.table" in capsys.readouterr().out
