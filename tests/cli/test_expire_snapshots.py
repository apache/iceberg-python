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
import time
from collections.abc import Generator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pytest
from click.testing import CliRunner
from pytest_mock import MockFixture

from pyiceberg.catalog.memory import InMemoryCatalog
from pyiceberg.cli.console import run
from pyiceberg.io import WAREHOUSE
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField

TEST_TABLE_NAMESPACE = "default"
TEST_TABLE_IDENTIFIER = ("default", "my_table")
TEST_TABLE_SCHEMA = Schema(
    NestedField(1, "x", LongType(), required=True),
    NestedField(2, "y", LongType(), doc="comment", required=True),
    NestedField(3, "z", LongType(), required=True),
)


@pytest.fixture(name="catalog")
def fixture_catalog(mocker: MockFixture, tmp_path: Path) -> Generator[InMemoryCatalog, None, None]:
    in_memory_catalog = InMemoryCatalog(
        "test.in_memory.catalog", **{WAREHOUSE: tmp_path.absolute().as_posix(), "test.key": "test.value"}
    )
    mocker.patch("pyiceberg.cli.console.load_catalog", return_value=in_memory_catalog)
    yield in_memory_catalog
    in_memory_catalog.close()


def test_expire_snapshots_by_id(catalog: InMemoryCatalog) -> None:
    catalog.create_namespace(TEST_TABLE_NAMESPACE)
    table = catalog.create_table(identifier=TEST_TABLE_IDENTIFIER, schema=TEST_TABLE_SCHEMA)
    arrow_table = pa.Table.from_pylist([{"x": 1, "y": 2, "z": 3}], schema=table.schema().as_arrow())

    snapshot_ids = []
    for _ in range(4):
        table.append(arrow_table)
        current = table.current_snapshot()
        assert current is not None
        snapshot_ids.append(current.snapshot_id)

    runner = CliRunner()
    result = runner.invoke(run, ["expire-snapshots", "default.my_table", "--snapshot-id", str(snapshot_ids[0])])
    assert result.exit_code == 0
    assert result.output == "Expired snapshots on default.my_table\n"

    reloaded = catalog.load_table(TEST_TABLE_IDENTIFIER)
    assert [s.snapshot_id for s in reloaded.metadata.snapshots] == snapshot_ids[1:]

    result = runner.invoke(
        run,
        [
            "--output=json",
            "expire-snapshots",
            "default.my_table",
            "--snapshot-id",
            str(snapshot_ids[1]),
            "--snapshot-id",
            str(snapshot_ids[2]),
        ],
    )
    assert result.exit_code == 0
    assert json.loads(result.output) == "Expired snapshots on default.my_table"

    reloaded = catalog.load_table(TEST_TABLE_IDENTIFIER)
    assert [s.snapshot_id for s in reloaded.metadata.snapshots] == [snapshot_ids[3]]


def test_expire_snapshots_older_than(catalog: InMemoryCatalog) -> None:
    catalog.create_namespace(TEST_TABLE_NAMESPACE)
    future_local = (datetime.now() + timedelta(days=1)).replace(microsecond=0)
    future_utc = (datetime.now(UTC) + timedelta(days=1)).replace(microsecond=0)
    formats = [
        future_local.isoformat(),
        future_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
        future_utc.isoformat(),
        future_local.strftime("%Y-%m-%d"),
    ]

    runner = CliRunner()
    for idx, older_than_arg in enumerate(formats):
        identifier = ("default", f"my_table_{idx}")
        table = catalog.create_table(identifier=identifier, schema=TEST_TABLE_SCHEMA)
        arrow_table = pa.Table.from_pylist([{"x": 1, "y": 2, "z": 3}], schema=table.schema().as_arrow())

        snapshot_ids = []
        for _ in range(3):
            table.append(arrow_table)
            current = table.current_snapshot()
            assert current is not None
            snapshot_ids.append(current.snapshot_id)

        table.manage_snapshots().create_tag(snapshot_ids[0], "keep_tag").commit()

        past_result = runner.invoke(run, ["expire-snapshots", f"default.my_table_{idx}", "--older-than", "2024-01-01T00:00:00Z"])
        assert past_result.exit_code == 0
        assert [s.snapshot_id for s in catalog.load_table(identifier).metadata.snapshots] == snapshot_ids

        result = runner.invoke(run, ["expire-snapshots", f"default.my_table_{idx}", "--older-than", older_than_arg])
        assert result.exit_code == 0
        assert result.output == f"Expired snapshots on default.my_table_{idx}\n"

        remaining = [s.snapshot_id for s in catalog.load_table(identifier).metadata.snapshots]
        assert remaining == [snapshot_ids[0], snapshot_ids[2]]


def test_expire_snapshots_by_id_and_older_than(catalog: InMemoryCatalog) -> None:
    catalog.create_namespace(TEST_TABLE_NAMESPACE)
    table = catalog.create_table(identifier=TEST_TABLE_IDENTIFIER, schema=TEST_TABLE_SCHEMA)
    arrow_table = pa.Table.from_pylist([{"x": 1, "y": 2, "z": 3}], schema=table.schema().as_arrow())

    table.append(arrow_table)
    snap_1 = table.current_snapshot()
    assert snap_1 is not None

    time.sleep(0.05)
    table.append(arrow_table)
    snap_2 = table.current_snapshot()
    assert snap_2 is not None
    assert snap_2.timestamp_ms > snap_1.timestamp_ms + 1

    snapshot_ids = [snap_1.snapshot_id, snap_2.snapshot_id]
    for _ in range(2):
        table.append(arrow_table)
        current = table.current_snapshot()
        assert current is not None
        snapshot_ids.append(current.snapshot_id)

    cutoff_ms = (snap_1.timestamp_ms + snap_2.timestamp_ms) // 2
    cutoff = datetime.fromtimestamp(cutoff_ms / 1000, tz=UTC).isoformat().replace("+00:00", "Z")
    runner = CliRunner()
    result = runner.invoke(
        run,
        [
            "expire-snapshots",
            "default.my_table",
            "--snapshot-id",
            str(snapshot_ids[2]),
            "--older-than",
            cutoff,
        ],
    )
    assert result.exit_code == 0
    assert result.output == "Expired snapshots on default.my_table\n"

    remaining = [s.snapshot_id for s in catalog.load_table(TEST_TABLE_IDENTIFIER).metadata.snapshots]
    assert remaining == [snapshot_ids[1], snapshot_ids[3]]


def test_expire_snapshots_errors(catalog: InMemoryCatalog) -> None:
    catalog.create_namespace(TEST_TABLE_NAMESPACE)
    table = catalog.create_table(identifier=TEST_TABLE_IDENTIFIER, schema=TEST_TABLE_SCHEMA)
    arrow_table = pa.Table.from_pylist([{"x": 1, "y": 2, "z": 3}], schema=table.schema().as_arrow())
    table.append(arrow_table)
    current = table.current_snapshot()
    assert current is not None

    runner = CliRunner()
    cases: list[tuple[list[str], int, str, str | None]] = [
        (
            ["expire-snapshots", "default.my_table"],
            1,
            "Must provide at least one of --snapshot-id or --older-than.",
            "UsageError",
        ),
        (
            ["expire-snapshots", "default.my_table", "--older-than", "not-a-timestamp"],
            2,
            "is not a valid ISO-8601 datetime.",
            None,
        ),
        (
            ["expire-snapshots", "default.doesnotexist", "--snapshot-id", "123"],
            1,
            "Table does not exist: default.doesnotexist",
            "NoSuchTableError",
        ),
        (
            ["expire-snapshots", "default.my_table", "--snapshot-id", str(current.snapshot_id)],
            1,
            f"Snapshot with ID {current.snapshot_id} is protected and cannot be expired.",
            "ValueError",
        ),
    ]

    for args, expected_code, expected_msg, expected_json_type in cases:
        result = runner.invoke(run, args)
        assert result.exit_code == expected_code
        assert expected_msg in " ".join(result.output.split())

        if expected_json_type is not None:
            json_result = runner.invoke(run, ["--output=json", *args])
            assert json_result.exit_code == expected_code
            payload = json.loads(json_result.output)
            assert payload["type"] == expected_json_type
            assert expected_msg in payload["message"]
