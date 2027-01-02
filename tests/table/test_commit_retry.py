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
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pyarrow.parquet as pq
import pytest
from pytest_mock import MockerFixture

import pyiceberg.table as table_module
from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import CommitFailedException, CommitStateUnknownException, ValidationException
from pyiceberg.expressions import EqualTo
from pyiceberg.schema import Schema
from pyiceberg.table import Table, TableProperties, Transaction
from pyiceberg.table.snapshots import IsolationLevel, Operation
from pyiceberg.typedef import Record
from pyiceberg.types import DoubleType, LongType, NestedField, StringType


def test_isolation_level_enum() -> None:
    assert IsolationLevel.SERIALIZABLE.value == "serializable"
    assert IsolationLevel.SNAPSHOT.value == "snapshot"
    assert IsolationLevel("serializable") is IsolationLevel.SERIALIZABLE
    assert IsolationLevel("snapshot") is IsolationLevel.SNAPSHOT


def test_commit_retry_table_properties() -> None:
    assert TableProperties.COMMIT_NUM_RETRIES == "commit.retry.num-retries"
    assert TableProperties.COMMIT_NUM_RETRIES_DEFAULT == 4
    assert TableProperties.COMMIT_MIN_RETRY_WAIT_MS == "commit.retry.min-wait-ms"
    assert TableProperties.COMMIT_MIN_RETRY_WAIT_MS_DEFAULT == 100
    assert TableProperties.COMMIT_MAX_RETRY_WAIT_MS == "commit.retry.max-wait-ms"
    assert TableProperties.COMMIT_MAX_RETRY_WAIT_MS_DEFAULT == 60000
    assert TableProperties.COMMIT_TOTAL_RETRY_TIME_MS == "commit.retry.total-timeout-ms"
    assert TableProperties.COMMIT_TOTAL_RETRY_TIME_MS_DEFAULT == 1800000


def test_isolation_level_table_properties() -> None:
    assert TableProperties.WRITE_DELETE_ISOLATION_LEVEL == "write.delete.isolation-level"
    assert TableProperties.WRITE_UPDATE_ISOLATION_LEVEL == "write.update.isolation-level"
    assert TableProperties.WRITE_ISOLATION_LEVEL_DEFAULT == "serializable"


def _test_schema() -> Schema:
    return Schema(NestedField(1, "x", LongType(), required=False))


def _data_file_paths(table: Table) -> set[str]:
    return {task.file.file_path for task in table.scan().plan_files()}


def test_commit_retry_on_commit_failed(catalog: Catalog) -> None:
    """Verify that CommitFailedException triggers retry for append operations."""
    catalog.create_namespace("default")
    schema = _test_schema()
    catalog.create_table("default.retry_test", schema=schema)

    import pyarrow as pa

    df = pa.table({"x": [1, 2, 3]})

    # Load two references to the same table to simulate concurrent access
    tbl1 = catalog.load_table("default.retry_test")
    tbl2 = catalog.load_table("default.retry_test")

    # First append succeeds
    tbl1.append(df)

    # Second append should succeed via retry (append vs append never conflicts)
    import pyiceberg.table as _table_module

    runtime_transaction = _table_module.Transaction
    original_rebuild = runtime_transaction._rebuild_snapshot_updates
    rebuild_count = 0

    def counting_rebuild(self_tx: Any) -> None:
        nonlocal rebuild_count
        rebuild_count += 1
        original_rebuild(self_tx)

    with patch.object(runtime_transaction, "_rebuild_snapshot_updates", counting_rebuild):
        tbl2.append(df)

    assert rebuild_count == 1, "Expected exactly one retry via _rebuild_snapshot_updates"

    # Both appends should be visible
    refreshed = catalog.load_table("default.retry_test")
    result = refreshed.scan().to_arrow()
    assert len(result) == 6


def test_concurrent_add_files_retry_rechecks_duplicate_paths(catalog: Catalog, tmp_path: Path) -> None:
    """A retried add_files call rejects a file committed concurrently."""
    catalog.create_namespace("default")
    catalog.create_table("default.add_files_retry_test", schema=_test_schema())

    import pyarrow as pa

    data_file = tmp_path / "data.parquet"
    pq.write_table(pa.table({"x": [1, 2]}), data_file)

    tbl1 = catalog.load_table("default.add_files_retry_test")
    tbl2 = catalog.load_table("default.add_files_retry_test")

    tbl1.add_files([str(data_file)])

    with pytest.raises(ValidationException, match="Cannot add files that are already referenced by table"):
        tbl2.add_files([str(data_file)])

    refreshed = catalog.load_table("default.add_files_retry_test")
    assert refreshed.scan().to_arrow()["x"].to_pylist() == [1, 2]


# The add_files tests use table_module.AddFilesResult and table_module.DuplicateFileMode, since
# tests/expressions/test_pyparsing_warning.py reloads pyiceberg.table, and instances of the old classes do not
# equal those of the new ones.
def _write_parquet(tmp_path: Path, name: str, values: list[int]) -> str:
    import pyarrow as pa

    path = tmp_path / name
    pq.write_table(pa.table({"x": pa.array(values, type=pa.int64())}), path)
    return str(path)


def test_add_files_returns_added_paths(catalog: Catalog, tmp_path: Path) -> None:
    catalog.create_namespace("default")
    a = _write_parquet(tmp_path, "a.parquet", [1])
    b = _write_parquet(tmp_path, "b.parquet", [2])

    for mode in table_module.DuplicateFileMode:
        table = catalog.create_table(f"default.add_files_result_{mode.value}", schema=_test_schema())
        result = table.add_files([a, b], duplicate_file_mode=mode)
        assert result == table_module.AddFilesResult(added_file_paths=[a, b], skipped_file_paths=[])
        assert _data_file_paths(table) == {a, b}


def test_add_files_skips_referenced_files(catalog: Catalog, tmp_path: Path) -> None:
    catalog.create_namespace("default")
    table = catalog.create_table("default.add_files_skip", schema=_test_schema())
    a = _write_parquet(tmp_path, "a.parquet", [1])
    b = _write_parquet(tmp_path, "b.parquet", [2])
    c = _write_parquet(tmp_path, "c.parquet", [3])

    table.add_files([b])
    result = table.add_files([a, b, c], duplicate_file_mode=table_module.DuplicateFileMode.SKIP)

    assert result == table_module.AddFilesResult(added_file_paths=[a, c], skipped_file_paths=[b])
    assert sorted(table.scan().to_arrow()["x"].to_pylist()) == [1, 2, 3]


def test_add_files_skip_without_remaining_files_does_not_commit(catalog: Catalog, tmp_path: Path) -> None:
    identifier = "default.add_files_skip_all"
    catalog.create_namespace("default")
    table = catalog.create_table(identifier, schema=_test_schema())
    a = _write_parquet(tmp_path, "a.parquet", [1])
    b = _write_parquet(tmp_path, "b.parquet", [2])

    metadata_location = table.metadata_location
    assert table.add_files([], duplicate_file_mode=table_module.DuplicateFileMode.SKIP) == table_module.AddFilesResult([], [])
    assert catalog.load_table(identifier).metadata_location == metadata_location

    table.add_files([a, b])
    metadata_location = table.metadata_location

    assert table.add_files([b, a], duplicate_file_mode=table_module.DuplicateFileMode.SKIP) == table_module.AddFilesResult(
        [], [b, a]
    )
    assert table.add_files([], duplicate_file_mode=table_module.DuplicateFileMode.SKIP) == table_module.AddFilesResult([], [])

    refreshed = catalog.load_table(identifier)
    assert refreshed.metadata_location == metadata_location
    assert len(refreshed.snapshots()) == 1


def test_add_files_skip_rejects_repeated_paths(catalog: Catalog, tmp_path: Path) -> None:
    catalog.create_namespace("default")
    table = catalog.create_table("default.add_files_skip_invalid", schema=_test_schema())
    a = _write_parquet(tmp_path, "a.parquet", [1])

    with pytest.raises(ValueError, match="File paths must be unique"):
        table.add_files([a, a], duplicate_file_mode=table_module.DuplicateFileMode.SKIP)

    assert len(table.snapshots()) == 0


def test_add_files_ignore_adds_referenced_files_again(catalog: Catalog, tmp_path: Path) -> None:
    catalog.create_namespace("default")
    table = catalog.create_table("default.add_files_ignore", schema=_test_schema())
    a = _write_parquet(tmp_path, "a.parquet", [1])

    table.add_files([a])
    result = table.add_files([a], duplicate_file_mode=table_module.DuplicateFileMode.IGNORE)

    assert result == table_module.AddFilesResult(added_file_paths=[a], skipped_file_paths=[])
    assert table.scan().to_arrow()["x"].to_pylist() == [1, 1]


def test_add_files_ignore_adds_files_referenced_during_retry(catalog: Catalog, tmp_path: Path) -> None:
    identifier = "default.add_files_ignore_retry"
    _create_seeded_table(catalog, identifier, tmp_path)
    a = _write_parquet(tmp_path, "a.parquet", [1])
    tbl1 = catalog.load_table(identifier)
    tbl2 = catalog.load_table(identifier)

    tbl1.add_files([a])
    result = tbl2.add_files([a], duplicate_file_mode=table_module.DuplicateFileMode.IGNORE)

    assert result == table_module.AddFilesResult(added_file_paths=[a], skipped_file_paths=[])
    assert sorted(catalog.load_table(identifier).scan().to_arrow()["x"].to_pylist()) == [0, 1, 1]


def test_add_files_check_duplicate_files_is_deprecated(catalog: Catalog, tmp_path: Path) -> None:
    catalog.create_namespace("default")
    table = catalog.create_table("default.add_files_check_deprecated", schema=_test_schema())
    a = _write_parquet(tmp_path, "a.parquet", [1])
    table.add_files([a])

    with (
        pytest.warns(DeprecationWarning, match="check_duplicate_files") as warned,
        pytest.raises(ValueError, match="Cannot add files that are already referenced by table"),
    ):
        table.add_files([a], check_duplicate_files=True)
    assert len(warned) == 1

    # Positional, as the released signature allows
    with pytest.warns(DeprecationWarning, match="check_duplicate_files"):
        table.add_files([a], {}, False, "main")
    assert table.scan().to_arrow()["x"].to_pylist() == [1, 1]


@pytest.mark.parametrize("check", [True, False])
def test_add_files_rejects_both_duplicate_parameters(catalog: Catalog, tmp_path: Path, check: bool) -> None:
    catalog.create_namespace("default")
    table = catalog.create_table("default.add_files_both", schema=_test_schema())
    a = _write_parquet(tmp_path, "a.parquet", [1])

    for mode in table_module.DuplicateFileMode:
        with pytest.raises(ValueError, match="Cannot set both check_duplicate_files and duplicate_file_mode"):
            table.add_files([a], check_duplicate_files=check, duplicate_file_mode=mode)

    assert len(table.snapshots()) == 0


def test_add_files_raises_on_referenced_files_by_default(catalog: Catalog, tmp_path: Path) -> None:
    catalog.create_namespace("default")
    table = catalog.create_table("default.add_files_default_raises", schema=_test_schema())
    a = _write_parquet(tmp_path, "a.parquet", [1])
    b = _write_parquet(tmp_path, "b.parquet", [2])

    table.add_files([a])
    with pytest.raises(ValueError, match="Cannot add files that are already referenced by table"):
        table.add_files([a, b])

    assert _data_file_paths(table) == {a}


def _create_seeded_table(catalog: Catalog, identifier: str, tmp_path: Path) -> str:
    """Create a table with one added file, so that it has a snapshot and a name mapping, and return the file path."""
    catalog.create_namespace("default")
    seed = _write_parquet(tmp_path, "seed.parquet", [0])
    catalog.create_table(identifier, schema=_test_schema()).add_files([seed])
    return seed


def test_add_files_skip_drops_files_referenced_during_retry(catalog: Catalog, tmp_path: Path) -> None:
    identifier = "default.add_files_skip_retry"
    seed = _create_seeded_table(catalog, identifier, tmp_path)
    a = _write_parquet(tmp_path, "a.parquet", [1])
    b = _write_parquet(tmp_path, "b.parquet", [2])
    c = _write_parquet(tmp_path, "c.parquet", [3])
    tbl1 = catalog.load_table(identifier)
    tbl2 = catalog.load_table(identifier)

    tbl1.add_files([b])
    result = tbl2.add_files([seed, a, b, c], duplicate_file_mode=table_module.DuplicateFileMode.SKIP)

    assert result == table_module.AddFilesResult(added_file_paths=[a, c], skipped_file_paths=[seed, b])
    refreshed = catalog.load_table(identifier)
    assert sorted(refreshed.scan().to_arrow()["x"].to_pylist()) == [0, 1, 2, 3]
    snapshot = refreshed.current_snapshot()
    assert snapshot is not None and snapshot.summary is not None
    assert snapshot.summary["added-data-files"] == "2"


def test_add_files_skip_checks_the_target_branch_during_retry(catalog: Catalog, tmp_path: Path) -> None:
    identifier = "default.add_files_skip_branch_retry"
    seed = _create_seeded_table(catalog, identifier, tmp_path)
    a = _write_parquet(tmp_path, "a.parquet", [1])
    b = _write_parquet(tmp_path, "b.parquet", [2])
    tbl1 = catalog.load_table(identifier)
    snapshot = tbl1.current_snapshot()
    assert snapshot is not None
    tbl1.manage_snapshots().create_branch(snapshot.snapshot_id, "b1").commit()
    tbl2 = catalog.load_table(identifier)

    tbl1.add_files([a], branch="b1")
    result = tbl2.add_files([a, b], branch="b1", duplicate_file_mode=table_module.DuplicateFileMode.SKIP)

    assert result == table_module.AddFilesResult(added_file_paths=[b], skipped_file_paths=[a])
    refreshed = catalog.load_table(identifier)
    assert sorted(refreshed.scan().use_ref("b1").to_arrow()["x"].to_pylist()) == [0, 1, 2]
    assert _data_file_paths(refreshed) == {seed}


def test_add_files_skip_without_remaining_files_during_retry(catalog: Catalog, tmp_path: Path) -> None:
    identifier = "default.add_files_skip_all_retry"
    _create_seeded_table(catalog, identifier, tmp_path)
    a = _write_parquet(tmp_path, "a.parquet", [1])
    tbl1 = catalog.load_table(identifier)
    tbl2 = catalog.load_table(identifier)

    tbl1.add_files([a])
    metadata_location = catalog.load_table(identifier).metadata_location

    deleted_paths: list[str] = []
    original_delete = tbl2.io.delete

    def tracking_delete(path: str) -> None:
        deleted_paths.append(path)
        original_delete(path)

    with (
        patch.object(tbl2.io, "delete", side_effect=tracking_delete),
        patch.object(catalog, "commit_table", side_effect=catalog.commit_table) as commit,
    ):
        result = tbl2.add_files([a], duplicate_file_mode=table_module.DuplicateFileMode.SKIP)

    assert result == table_module.AddFilesResult(added_file_paths=[], skipped_file_paths=[a])
    assert commit.call_count == 1
    refreshed = catalog.load_table(identifier)
    assert refreshed.metadata_location == metadata_location
    assert len(refreshed.snapshots()) == 2  # seed and tbl1
    # The manifest list and the manifest of the failed attempt
    assert len([p for p in deleted_paths if "snap-" in p]) == 1
    assert len([p for p in deleted_paths if "snap-" not in p]) == 1


def test_add_files_skip_without_remaining_files_during_retry_with_other_updates(catalog: Catalog, tmp_path: Path) -> None:
    identifier = "default.add_files_skip_all_retry_other_updates"
    catalog.create_namespace("default")
    catalog.create_table(identifier, schema=_test_schema())
    a = _write_parquet(tmp_path, "a.parquet", [1])
    tbl1 = catalog.load_table(identifier)
    tbl2 = catalog.load_table(identifier)

    tbl1.add_files([a])

    deleted_paths: list[str] = []
    original_delete = tbl2.io.delete

    def tracking_delete(path: str) -> None:
        deleted_paths.append(path)
        original_delete(path)

    # The name mapping staged by tbl2 keeps the retry from being empty
    with (
        patch.object(tbl2.io, "delete", side_effect=tracking_delete),
        patch.object(catalog, "commit_table", side_effect=catalog.commit_table) as commit,
    ):
        result = tbl2.add_files([a], duplicate_file_mode=table_module.DuplicateFileMode.SKIP)

    assert result == table_module.AddFilesResult(added_file_paths=[], skipped_file_paths=[a])
    assert commit.call_count == 2
    assert len(catalog.load_table(identifier).snapshots()) == 1
    assert len([p for p in deleted_paths if "snap-" in p]) == 1


def test_add_files_skip_updates_transaction_result_on_retry(catalog: Catalog, tmp_path: Path) -> None:
    identifier = "default.add_files_skip_tx_retry"
    _create_seeded_table(catalog, identifier, tmp_path)
    a = _write_parquet(tmp_path, "a.parquet", [1])
    b = _write_parquet(tmp_path, "b.parquet", [2])
    tbl1 = catalog.load_table(identifier)
    tbl2 = catalog.load_table(identifier)

    tx = tbl2.transaction()
    result = tx.add_files([a, b], duplicate_file_mode=table_module.DuplicateFileMode.SKIP)
    assert result == table_module.AddFilesResult(added_file_paths=[a, b], skipped_file_paths=[])

    tbl1.add_files([b])
    tx.commit_transaction()

    assert result == table_module.AddFilesResult(added_file_paths=[a], skipped_file_paths=[b])


def test_add_files_skip_reconsiders_files_on_every_retry(catalog: Catalog, tmp_path: Path) -> None:
    identifier = "default.add_files_skip_every_retry"
    seed = _create_seeded_table(catalog, identifier, tmp_path)
    a = _write_parquet(tmp_path, "a.parquet", [1])
    tbl1 = catalog.load_table(identifier)
    tbl2 = catalog.load_table(identifier)

    tx = tbl2.transaction()
    result = tx.add_files([a], duplicate_file_mode=table_module.DuplicateFileMode.SKIP)

    tbl1.add_files([a])
    tbl2.refresh()
    tx._rebuild_snapshot_updates()
    assert result == table_module.AddFilesResult(added_file_paths=[], skipped_file_paths=[a])

    tbl1.delete_files([a])
    tbl2.refresh()
    tx._rebuild_snapshot_updates()
    tx.commit_transaction()

    assert result == table_module.AddFilesResult(added_file_paths=[a], skipped_file_paths=[])
    assert _data_file_paths(catalog.load_table(identifier)) == {seed, a}


def test_add_files_skip_reports_landed_files_as_added(catalog: Catalog, tmp_path: Path) -> None:
    identifier = "default.add_files_skip_landed"
    _create_seeded_table(catalog, identifier, tmp_path)
    a = _write_parquet(tmp_path, "a.parquet", [1])
    tbl1 = catalog.load_table(identifier)

    with _commit_outcomes(catalog, "lost"):
        result = tbl1.add_files([a], duplicate_file_mode=table_module.DuplicateFileMode.SKIP)

    assert result == table_module.AddFilesResult(added_file_paths=[a], skipped_file_paths=[])
    assert len(catalog.load_table(identifier).snapshots()) == 2  # seed and a


def test_add_files_skip_sees_files_staged_in_the_same_transaction(catalog: Catalog, tmp_path: Path) -> None:
    identifier = "default.add_files_skip_same_tx"
    seed = _create_seeded_table(catalog, identifier, tmp_path)
    a = _write_parquet(tmp_path, "a.parquet", [1])
    b = _write_parquet(tmp_path, "b.parquet", [2])
    tbl1 = catalog.load_table(identifier)

    with tbl1.transaction() as tx:
        tx.add_files([a])
        result = tx.add_files([a, b], duplicate_file_mode=table_module.DuplicateFileMode.SKIP)

    assert result == table_module.AddFilesResult(added_file_paths=[b], skipped_file_paths=[a])
    assert _data_file_paths(tbl1) == {seed, a, b}


def test_no_retry_without_snapshot_producers(catalog: Catalog) -> None:
    """Verify that a transaction with no snapshot producers has an empty producer list."""
    catalog.create_namespace("default")
    schema = _test_schema()
    table = catalog.create_table("default.no_retry_test", schema=schema)

    tx = Transaction(table, autocommit=False)
    tx.set_properties({"key": "value"})

    # No snapshot producers registered
    assert len(tx._snapshot_producers) == 0


def test_rebuild_snapshot_updates_preserves_non_snapshot_updates(catalog: Catalog) -> None:
    """Verify that non-snapshot updates survive retry."""
    catalog.create_namespace("default")
    schema = _test_schema()
    catalog.create_table("default.rebuild_test", schema=schema)

    import pyarrow as pa

    df = pa.table({"x": [1]})

    tbl1 = catalog.load_table("default.rebuild_test")
    tbl2 = catalog.load_table("default.rebuild_test")

    # tbl1 commits first
    tbl1.append(df)

    # tbl2 does both property change and append in one transaction
    with tbl2.transaction() as tx:
        tx.set_properties({"test_key": "test_value"})
        tx.append(df)

    # Both the property and the data should be committed
    refreshed = catalog.load_table("default.rebuild_test")
    assert refreshed.metadata.properties.get("test_key") == "test_value"
    assert len(refreshed.scan().to_arrow()) == 2


def test_schema_evolution_and_append_survive_commit_retry(catalog: Catalog, mocker: MockerFixture) -> None:
    """Keep schema changes and all rows when an append needs a commit retry."""
    import pyarrow as pa

    catalog.create_namespace("default")
    table = catalog.create_table(
        "default.schema_retry",
        schema=Schema(
            NestedField(1, "id", LongType(), required=False),
            NestedField(2, "name", StringType(), required=False),
        ),
    )
    table.append(pa.table({"id": [1], "name": ["seed"]}))
    writer_a = catalog.load_table(table.name())
    writer_b = catalog.load_table(table.name())

    # Writer A adds a column and a row in the same transaction.
    transaction = writer_a.transaction()
    with transaction.update_schema() as update:
        update.add_column("category", StringType(), required=False)
    staged_schema = transaction.table_metadata.schema()
    category_id = staged_schema.find_field("category").field_id
    transaction.append(pa.table({"id": [2], "name": ["A"], "category": ["alpha"]}))

    # Writer B commits first, so Writer A must retry.
    writer_b.append(pa.table({"id": [3], "name": ["B"]}))
    b_snapshot = writer_b.current_snapshot()
    assert b_snapshot is not None

    rebuild = mocker.spy(type(transaction), "_rebuild_snapshot_updates")
    transaction.commit_transaction()
    rebuild.assert_called_once_with(transaction)

    refreshed = catalog.load_table(table.name())
    assert refreshed.schema() == staged_schema
    assert refreshed.metadata.current_schema_id == staged_schema.schema_id
    assert refreshed.schema().find_field("category").field_id == category_id
    assert len(refreshed.metadata.schemas) == 2

    expected_rows = [
        {"id": 1, "name": "seed", "category": None},
        {"id": 2, "name": "A", "category": "alpha"},
        {"id": 3, "name": "B", "category": None},
    ]
    assert refreshed.scan().to_arrow().sort_by("id").to_pylist() == expected_rows

    snapshot = refreshed.current_snapshot()
    assert snapshot is not None
    assert snapshot.parent_snapshot_id == b_snapshot.snapshot_id
    assert snapshot.schema_id == staged_schema.schema_id
    assert len(refreshed.metadata.snapshots) == 3

    assert writer_a.metadata == refreshed.metadata
    assert writer_a.scan().to_arrow().sort_by("id").to_pylist() == expected_rows


def test_refresh_for_retry_resets_producer_state(catalog: Catalog) -> None:
    """Verify that _refresh_for_retry resets the necessary fields."""
    catalog.create_namespace("default")
    schema = _test_schema()
    table = catalog.create_table("default.refresh_test", schema=schema)

    from pyiceberg.table.update.snapshot import _FastAppendFiles

    tx = Transaction(table, autocommit=False)
    producer = _FastAppendFiles(
        operation=Operation.APPEND,
        transaction=tx,
        io=table.io,
    )

    original_snapshot_id = producer._snapshot_id
    original_uuid = producer.commit_uuid

    producer._refresh_for_retry()

    # The snapshot id is kept stable across retries so it acts as an idempotency key.
    assert producer._snapshot_id == original_snapshot_id
    assert producer.commit_uuid != original_uuid
    # parent stays None for empty table
    assert producer._parent_snapshot_id is None


def test_concurrent_delete_delete_raises_validation_exception(catalog: Catalog) -> None:
    """Concurrent deletes on the same data should fail with ValidationException."""
    catalog.create_namespace("default")
    schema = _test_schema()
    catalog.create_table("default.del_del_test", schema=schema)

    import pyarrow as pa

    df = pa.table({"x": [1, 2, 3]})

    tbl = catalog.load_table("default.del_del_test")
    tbl.append(df)
    deleted_path = _data_file_paths(tbl).pop()

    tbl1 = catalog.load_table("default.del_del_test")
    tbl2 = catalog.load_table("default.del_del_test")

    tbl1.delete("x == 1")

    with pytest.raises(ValidationException) as exc_info:
        tbl2.delete("x == 1")

    # The message names the filter and the file that was deleted concurrently
    assert str(exc_info.value) == (
        f"Found conflicting deleted files that can contain records matching {EqualTo('x', 1)}: {[deleted_path]}"
    )


def test_concurrent_append_delete_raises_validation_exception(catalog: Catalog) -> None:
    """Delete after a concurrent append fails with ValidationException under serializable isolation."""
    catalog.create_namespace("default")
    schema = _test_schema()
    catalog.create_table("default.app_del_test", schema=schema)

    import pyarrow as pa

    df = pa.table({"x": [1, 2, 3]})

    tbl = catalog.load_table("default.app_del_test")
    tbl.append(df)

    tbl1 = catalog.load_table("default.app_del_test")
    tbl2 = catalog.load_table("default.app_del_test")

    tbl1.append(df)
    added_paths = _data_file_paths(tbl1) - _data_file_paths(tbl2)

    with pytest.raises(ValidationException) as exc_info:
        tbl2.delete("x == 1")

    # The message names the filter and the file that was appended concurrently
    assert str(exc_info.value) == (
        f"Found conflicting files that can contain records matching {EqualTo('x', 1)}: {sorted(added_paths)}"
    )


def test_concurrent_append_delete_files_retries_successfully(catalog: Catalog) -> None:
    """A path-based delete retries after an unrelated concurrent append."""
    import pyarrow as pa

    catalog.create_namespace("default")
    schema = _test_schema()
    catalog.create_table("default.app_del_files_test", schema=schema)

    tbl = catalog.load_table("default.app_del_files_test")
    tbl.append(pa.table({"x": [1, 2, 3]}))
    file_path = next(f["file_path"] for f in tbl.inspect.files().to_pylist() if f["record_count"] == 3)

    deleting = catalog.load_table("default.app_del_files_test")
    appending = catalog.load_table("default.app_del_files_test")

    appending.append(pa.table({"x": [4]}))
    deleting.delete_files([file_path])

    refreshed = catalog.load_table("default.app_del_files_test")
    assert refreshed.scan().to_arrow()["x"].to_pylist() == [4]


def test_concurrent_delete_of_target_files_raises_validation_exception(catalog: Catalog) -> None:
    """A path-based delete fails when a target file was removed concurrently."""
    import pyarrow as pa

    catalog.create_namespace("default")
    schema = _test_schema()
    catalog.create_table("default.del_del_files_test", schema=schema)

    tbl = catalog.load_table("default.del_del_files_test")
    tbl.append(pa.table({"x": [1, 2, 3]}))
    file_path = next(f["file_path"] for f in tbl.inspect.files().to_pylist() if f["record_count"] == 3)

    first = catalog.load_table("default.del_del_files_test")
    second = catalog.load_table("default.del_del_files_test")

    first.delete_files([file_path])

    with pytest.raises(ValidationException, match="concurrently deleted"):
        second.delete_files([file_path])


def test_concurrent_append_case_insensitive_delete_retries_successfully(catalog: Catalog) -> None:
    """A case-insensitive delete that does not conflict with a concurrent append retries and commits."""
    catalog.create_namespace("default")
    schema = Schema(NestedField(1, "Id", LongType(), required=False))
    catalog.create_table("default.app_del_case_test", schema=schema)

    import pyarrow as pa

    tbl = catalog.load_table("default.app_del_case_test")
    tbl.append(pa.table({"Id": [6, 7, 8]}))

    tbl1 = catalog.load_table("default.app_del_case_test")
    tbl2 = catalog.load_table("default.app_del_case_test")

    tbl1.append(pa.table({"Id": [0]}))
    tbl2.delete("id > 5", case_sensitive=False)

    refreshed = catalog.load_table("default.app_del_case_test")
    assert refreshed.scan().to_arrow()["Id"].to_pylist() == [0]


def test_concurrent_append_case_insensitive_delete_raises_validation_exception(catalog: Catalog) -> None:
    """A case-insensitive delete still detects a conflicting concurrent append."""
    catalog.create_namespace("default")
    schema = Schema(NestedField(1, "Id", LongType(), required=False))
    catalog.create_table("default.app_del_case_conflict_test", schema=schema)

    import pyarrow as pa

    tbl = catalog.load_table("default.app_del_case_conflict_test")
    tbl.append(pa.table({"Id": [6, 7, 8]}))

    tbl1 = catalog.load_table("default.app_del_case_conflict_test")
    tbl2 = catalog.load_table("default.app_del_case_conflict_test")

    tbl1.append(pa.table({"Id": [9]}))

    with pytest.raises(ValidationException):
        tbl2.delete("id > 5", case_sensitive=False)


def test_snapshot_isolation_case_insensitive_delete_after_concurrent_delete_retries_successfully(catalog: Catalog) -> None:
    """Under snapshot isolation, a case-insensitive delete retries after a non-conflicting concurrent delete."""
    catalog.create_namespace("default")
    schema = Schema(NestedField(1, "Id", LongType(), required=False))
    catalog.create_table("default.del_del_case_test", schema=schema, properties={"write.delete.isolation-level": "snapshot"})

    import pyarrow as pa

    tbl = catalog.load_table("default.del_del_case_test")
    tbl.append(pa.table({"Id": [0, 1, 2]}))
    tbl.append(pa.table({"Id": [6, 7, 8]}))

    tbl1 = catalog.load_table("default.del_del_case_test")
    tbl2 = catalog.load_table("default.del_del_case_test")

    # Rewrites the file holding Ids 0 to 2, which has no rows matching id > 5
    tbl1.delete("Id == 0")
    tbl2.delete("id > 5", case_sensitive=False)

    refreshed = catalog.load_table("default.del_del_case_test")
    assert refreshed.scan().to_arrow()["Id"].to_pylist() == [1, 2]


def test_snapshot_isolation_case_insensitive_delete_after_concurrent_delete_raises_validation_exception(
    catalog: Catalog,
) -> None:
    """Under snapshot isolation, a case-insensitive delete still detects a conflicting concurrent delete."""
    catalog.create_namespace("default")
    schema = Schema(NestedField(1, "Id", LongType(), required=False))
    catalog.create_table(
        "default.del_del_case_conflict_test", schema=schema, properties={"write.delete.isolation-level": "snapshot"}
    )

    import pyarrow as pa

    tbl = catalog.load_table("default.del_del_case_conflict_test")
    tbl.append(pa.table({"Id": [0, 1, 2]}))
    tbl.append(pa.table({"Id": [6, 7, 8]}))

    tbl1 = catalog.load_table("default.del_del_case_conflict_test")
    tbl2 = catalog.load_table("default.del_del_case_conflict_test")

    # Rewrites the file holding Ids 6 to 8, which the delete below also matches
    tbl1.delete("Id == 8")

    with pytest.raises(ValidationException):
        tbl2.delete("id > 5", case_sensitive=False)


def test_concurrent_delete_append_retries_successfully(catalog: Catalog) -> None:
    """Append after a concurrent delete should succeed via retry."""
    catalog.create_namespace("default")
    schema = _test_schema()
    catalog.create_table("default.del_app_test", schema=schema)

    import pyarrow as pa

    df = pa.table({"x": [1, 2, 3]})

    tbl = catalog.load_table("default.del_app_test")
    tbl.append(df)

    tbl1 = catalog.load_table("default.del_app_test")
    tbl2 = catalog.load_table("default.del_app_test")

    tbl1.delete("x == 1")

    import pyiceberg.table as _table_module

    runtime_transaction = _table_module.Transaction
    original_rebuild = runtime_transaction._rebuild_snapshot_updates
    rebuild_count = 0

    def counting_rebuild(self_tx: Any) -> None:
        nonlocal rebuild_count
        rebuild_count += 1
        original_rebuild(self_tx)

    with patch.object(runtime_transaction, "_rebuild_snapshot_updates", counting_rebuild):
        tbl2.append(df)

    assert rebuild_count == 1

    refreshed = catalog.load_table("default.del_app_test")
    result = refreshed.scan().to_arrow()
    # Original 3 rows, minus 1 deleted, plus 3 appended = 5
    assert len(result) == 5


def test_retried_append_records_the_spec_it_was_planned_with(catalog: Catalog) -> None:
    """A retried append keeps the partition spec of the files it planned, not the refreshed default."""
    catalog.create_namespace("default")

    import pyarrow as pa

    def row(x: int, p: int, q: int) -> pa.Table:
        return pa.table({"x": [x], "p": [p], "q": [q]})

    table = catalog.create_table("default.spec_retry_test", schema=row(1, 5, 50).schema)
    with table.update_spec() as update:
        update.add_identity("p")

    other = catalog.load_table("default.spec_retry_test")
    with other.update_spec() as update:
        update.remove_field("p")
        update.add_identity("q")
    other.append(row(2, 6, 60))

    table.append(row(3, 7, 70))

    refreshed = catalog.load_table("default.spec_retry_test")
    assert refreshed.scan(row_filter="q == 70").to_arrow()["x"].to_pylist() == [3]

    snapshot = refreshed.current_snapshot()
    assert snapshot is not None
    assert {manifest.partition_spec_id for manifest in snapshot.manifests(io=refreshed.io)} == {1, 2}


def test_retried_append_with_a_spec_that_has_more_fields(catalog: Catalog) -> None:
    """A retried append does not index the planned partitions with the refreshed spec's fields."""
    catalog.create_namespace("default")

    import pyarrow as pa

    def row(x: int, p: int, q: int) -> pa.Table:
        return pa.table({"x": [x], "p": [p], "q": [q]})

    table = catalog.create_table("default.spec_retry_more_fields_test", schema=row(1, 5, 50).schema)
    with table.update_spec() as update:
        update.add_identity("p")

    other = catalog.load_table("default.spec_retry_more_fields_test")
    with other.update_spec() as update:
        update.add_identity("q")
    other.append(row(2, 6, 60))

    table.append(row(3, 7, 70))

    refreshed = catalog.load_table("default.spec_retry_more_fields_test")
    assert sorted(refreshed.scan().to_arrow().to_pylist(), key=str) == [
        {"x": 2, "p": 6, "q": 60},
        {"x": 3, "p": 7, "q": 70},
    ]
    assert refreshed.scan(row_filter="p == 7").to_arrow()["x"].to_pylist() == [3]


def test_retry_exhaustion_raises_commit_failed(catalog: Catalog) -> None:
    """When retries are exhausted, CommitFailedException should be raised."""
    catalog.create_namespace("default")
    schema = _test_schema()
    catalog.create_table(
        "default.exhaust_test",
        schema=schema,
        properties={"commit.retry.num-retries": "0"},
    )

    import pyarrow as pa

    df = pa.table({"x": [1, 2, 3]})

    tbl1 = catalog.load_table("default.exhaust_test")
    tbl2 = catalog.load_table("default.exhaust_test")

    tbl1.append(df)

    with pytest.raises(CommitFailedException):
        tbl2.append(df)


def test_delete_files_refresh_clears_compute_deletes_cache(catalog: Catalog) -> None:
    """Verify that _refresh_for_retry clears the _compute_deletes cached property."""
    catalog.create_namespace("default")
    schema = _test_schema()
    table = catalog.create_table("default.cache_test", schema=schema)

    import pyarrow as pa

    df = pa.table({"x": [1, 2, 3]})
    table.append(df)
    table = catalog.load_table("default.cache_test")

    from pyiceberg.expressions import EqualTo
    from pyiceberg.table.update.snapshot import _DeleteFiles

    tx = Transaction(table, autocommit=False)
    producer = _DeleteFiles(
        operation=Operation.DELETE,
        transaction=tx,
        io=table.io,
    )
    producer.delete_by_predicate(EqualTo("x", 1))

    # Access _compute_deletes to populate the cache
    _ = producer._compute_deletes

    assert "_compute_deletes" in producer.__dict__

    producer._refresh_for_retry()

    assert "_compute_deletes" not in producer.__dict__


def test_concurrent_overwrite_overwrite_raises_validation_exception(catalog: Catalog) -> None:
    """Concurrent overwrites on the same data should fail with ValidationException."""
    catalog.create_namespace("default")
    schema = _test_schema()
    catalog.create_table("default.ow_ow_test", schema=schema)

    import pyarrow as pa

    df = pa.table({"x": [1, 2, 3]})

    tbl = catalog.load_table("default.ow_ow_test")
    tbl.append(df)

    tbl1 = catalog.load_table("default.ow_ow_test")
    tbl2 = catalog.load_table("default.ow_ow_test")

    tbl1.overwrite(pa.table({"x": [10, 20, 30]}), overwrite_filter="x > 0")
    with pytest.raises(ValidationException):
        tbl2.overwrite(pa.table({"x": [40, 50, 60]}), overwrite_filter="x > 0")


@pytest.mark.parametrize(
    ("concurrently_deleted_file", "expect_conflict", "expected_values"),
    [
        pytest.param("target", True, [1, 3], id="target-file"),
        pytest.param("same-partition", False, [1, 2], id="same-partition-file"),
        pytest.param("different-partition", False, [2, 3], id="different-partition-file"),
    ],
)
def test_file_overwrite_validates_concurrent_file_delete(
    catalog: Catalog,
    concurrently_deleted_file: str,
    expect_conflict: bool,
    expected_values: list[int],
) -> None:
    """A file replacement must fail only when its target file was concurrently deleted."""
    import pyarrow as pa

    from pyiceberg.io.pyarrow import _dataframe_to_data_files
    from pyiceberg.partitioning import PartitionField, PartitionSpec
    from pyiceberg.transforms import IdentityTransform

    catalog.create_namespace("default")
    schema = Schema(
        NestedField(1, "category", StringType(), required=False),
        NestedField(2, "value", LongType(), required=False),
    )
    spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="category"))
    identifier = "default.concurrent_file_delete"
    table = catalog.create_table(identifier, schema=schema, partition_spec=spec)
    table.append(pa.table({"category": ["a", "b"], "value": [0, 1]}))
    file_to_replace = next(task.file for task in table.scan().plan_files() if task.file.partition[0] == "a")
    table.append(pa.table({"category": ["a"], "value": [3]}))

    replacing_table = catalog.load_table(identifier)
    deleting_table = catalog.load_table(identifier)
    data_files = [task.file for task in deleting_table.scan().plan_files()]
    file_to_delete = {
        "target": file_to_replace,
        "same-partition": next(
            data_file for data_file in data_files if data_file.partition[0] == "a" and data_file != file_to_replace
        ),
        "different-partition": next(data_file for data_file in data_files if data_file.partition[0] == "b"),
    }[concurrently_deleted_file]

    replacement_file = next(
        iter(
            _dataframe_to_data_files(
                table_metadata=replacing_table.metadata,
                df=pa.table({"category": ["a"], "value": [2]}),
                io=replacing_table.io,
                write_uuid=uuid.uuid4(),
            )
        )
    )
    replacing_transaction = replacing_table.transaction()
    with replacing_transaction.update_snapshot().overwrite() as overwrite:
        overwrite.delete_data_file(file_to_replace)
        overwrite.append_data_file(replacement_file)

    with deleting_table.transaction() as deleting_transaction, deleting_transaction.update_snapshot().overwrite() as overwrite:
        overwrite.delete_data_file(file_to_delete)

    if expect_conflict:
        with pytest.raises(ValidationException, match="Data files were concurrently deleted"):
            replacing_transaction.commit_transaction()
    else:
        replacing_transaction.commit_transaction()

    result = catalog.load_table(identifier).scan().to_arrow()
    assert sorted(result["value"].to_pylist()) == expected_values


def commit_partition_position_delete(
    table: Table, partition: Record, file_path: str, pos: int, row: dict[str, Any] | None = None
) -> None:
    """PyIceberg cannot write delete files, so commit one without path bounds, as other engines write them.

    If ``row`` is given, it is stored as the deleted row, which gives the delete file bounds on the data columns.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq

    from pyiceberg.conversions import to_bytes
    from pyiceberg.manifest import DataFile, DataFileContent, FileFormat, ManifestContent, ManifestWriter, ManifestWriterV2
    from pyiceberg.partitioning import PartitionSpec
    from pyiceberg.table.update.snapshot import _OverwriteFiles

    class DeleteManifestWriter(ManifestWriterV2):
        def content(self) -> ManifestContent:
            return ManifestContent.DELETES

        @property
        def _meta(self) -> dict[str, str]:
            return {**super()._meta, "content": "deletes"}

    def new_delete_manifest_writer(producer: _OverwriteFiles, spec: PartitionSpec) -> ManifestWriter:
        return DeleteManifestWriter(
            spec, producer.schema(), producer.new_manifest_output(), producer._snapshot_id, producer._compression
        )

    columns: dict[str, list[Any]] = {"file_path": [file_path], "pos": [pos]}
    bounds = None
    if row is not None:
        columns["row"] = [row]
        bounds = {field.field_id: to_bytes(field.field_type, row[field.name]) for field in table.schema().fields}

    delete_path = table.location_provider().new_data_location(f"pos-delete-{uuid.uuid4()}.parquet")
    with table.io.new_output(delete_path).create() as output:
        pq.write_table(pa.table(columns), output)
    delete_file = DataFile.from_args(
        content=DataFileContent.POSITION_DELETES,
        file_path=delete_path,
        file_format=FileFormat.PARQUET,
        partition=partition,
        record_count=1,
        file_size_in_bytes=len(table.io.new_input(delete_path)),
        lower_bounds=bounds,
        upper_bounds=bounds,
        spec_id=table.spec().spec_id,
    )

    with (
        patch.object(_OverwriteFiles, "new_manifest_writer", new_delete_manifest_writer),
        table.transaction() as transaction,
        transaction.update_snapshot().overwrite() as overwrite,
    ):
        overwrite.append_data_file(delete_file)


def test_file_overwrite_validates_concurrent_position_delete_in_nan_partition(catalog: Catalog) -> None:
    """A file replacement in a NaN partition must fail when a delete for that file was committed concurrently."""
    import pyarrow as pa

    from pyiceberg.io.pyarrow import _dataframe_to_data_files
    from pyiceberg.partitioning import PartitionField, PartitionSpec
    from pyiceberg.transforms import IdentityTransform

    catalog.create_namespace("default")
    schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "value", DoubleType(), required=False),
    )
    spec = PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="value"))
    identifier = "default.concurrent_nan_position_delete"
    table = catalog.create_table(identifier, schema=schema, partition_spec=spec, properties={"format-version": "2"})
    rows = pa.table({"id": pa.array([1, 2], pa.int64()), "value": [float("nan"), float("nan")]})
    table.append(rows)
    file_to_replace = next(task.file for task in table.scan().plan_files())

    replacing_table = catalog.load_table(identifier)
    deleting_table = catalog.load_table(identifier)

    replacement_file = next(
        iter(
            _dataframe_to_data_files(
                table_metadata=replacing_table.metadata, df=rows, io=replacing_table.io, write_uuid=uuid.uuid4()
            )
        )
    )
    replacing_transaction = replacing_table.transaction()
    with replacing_transaction.update_snapshot().overwrite() as overwrite:
        overwrite.delete_data_file(file_to_replace)
        overwrite.append_data_file(replacement_file)

    commit_partition_position_delete(deleting_table, Record(float("nan")), file_to_replace.file_path, pos=0)

    with pytest.raises(ValidationException, match="found new delete for replace data file"):
        replacing_transaction.commit_transaction()

    assert catalog.load_table(identifier).scan().to_arrow()["id"].to_pylist() == [2]


def test_file_overwrite_validates_position_delete_followed_by_another_commit(catalog: Catalog) -> None:
    """A file replacement must fail on a concurrent delete for that file, also when it is not in the latest snapshot."""
    import pyarrow as pa

    from pyiceberg.io.pyarrow import _dataframe_to_data_files

    catalog.create_namespace("default")
    identifier = "default.position_delete_before_head"
    table = catalog.create_table(identifier, schema=_test_schema(), properties={"format-version": "2"})
    table.append(pa.table({"x": [1, 2]}))
    file_to_replace = next(task.file for task in table.scan().plan_files())
    table.append(pa.table({"x": [3, 4]}))

    replacing_table = catalog.load_table(identifier)
    commit_partition_position_delete(catalog.load_table(identifier), Record(), file_to_replace.file_path, pos=0)
    # Drops the other file, so the latest snapshot adds neither data files nor delete files
    catalog.load_table(identifier).delete("x >= 3")

    replacement = pa.table({"x": [1, 20]})
    with (
        pytest.raises(ValidationException, match="found new delete for replace data file"),
        replacing_table.transaction() as tx,
        tx.update_snapshot().overwrite() as overwrite,
    ):
        overwrite.delete_data_file(file_to_replace)
        for data_file in _dataframe_to_data_files(tx.table_metadata, replacement, replacing_table.io):
            overwrite.append_data_file(data_file)

    assert catalog.load_table(identifier).scan().to_arrow()["x"].to_pylist() == [2]


def test_partial_delete_validates_concurrent_delete_outside_the_filter(catalog: Catalog) -> None:
    """A retried partial delete must fail when a concurrent delete file applies to a rewritten file, whatever its bounds."""
    import pyarrow as pa

    catalog.create_namespace("default")
    schema = Schema(NestedField(1, "k", LongType(), required=False), NestedField(2, "v", StringType(), required=False))
    identifier = "default.concurrent_delete_outside_the_filter"
    table = catalog.create_table(identifier, schema=schema, properties={"format-version": "2"})
    table.append(pa.table({"k": [1, 2, 3], "v": ["a", "b", "c"]}))
    data_file = next(iter(table.scan().plan_files())).file

    deleting_table = catalog.load_table(identifier)

    # The delete file stores the deleted row (2, 'b'), so its bounds can't match k = 1.
    commit_partition_position_delete(table, Record(), data_file.file_path, pos=1, row={"k": 2, "v": "b"})

    with pytest.raises(ValidationException, match="found new delete for replace data file"):
        deleting_table.delete("k = 1")

    assert catalog.load_table(identifier).scan().to_arrow()["k"].to_pylist() == [1, 3]


def test_concurrent_overwrite_append_retries_successfully(catalog: Catalog) -> None:
    """Append after a concurrent overwrite should succeed via retry."""
    catalog.create_namespace("default")
    schema = _test_schema()
    catalog.create_table("default.ow_app_test", schema=schema)

    import pyarrow as pa

    df = pa.table({"x": [1, 2, 3]})

    tbl = catalog.load_table("default.ow_app_test")
    tbl.append(df)

    tbl1 = catalog.load_table("default.ow_app_test")
    tbl2 = catalog.load_table("default.ow_app_test")

    tbl1.overwrite(pa.table({"x": [10, 20, 30]}), overwrite_filter="x > 0")
    tbl2.append(pa.table({"x": [4, 5, 6]}))

    refreshed = catalog.load_table("default.ow_app_test")
    result = refreshed.scan().to_arrow()
    # overwrite replaced 3 rows with 3 new rows, then append added 3 more = 6
    assert len(result) == 6


def test_snapshot_isolation_allows_concurrent_append_delete(catalog: Catalog) -> None:
    """Under snapshot isolation, delete after a concurrent append should succeed via retry."""
    catalog.create_namespace("default")
    schema = _test_schema()
    catalog.create_table(
        "default.snapshot_iso_test",
        schema=schema,
        properties={"write.delete.isolation-level": "snapshot"},
    )

    import pyarrow as pa

    df = pa.table({"x": [1, 2, 3]})

    tbl = catalog.load_table("default.snapshot_iso_test")
    tbl.append(df)

    tbl1 = catalog.load_table("default.snapshot_iso_test")
    tbl2 = catalog.load_table("default.snapshot_iso_test")

    tbl1.append(df)

    # Under serializable this would raise ValidationException,
    # but under snapshot isolation _validate_added_data_files is skipped
    tbl2.delete("x == 1")

    refreshed = catalog.load_table("default.snapshot_iso_test")
    result = refreshed.scan().to_arrow()
    # Original 3, delete removes x==1 from original (1 row), append adds 3 = 5
    assert len(result) == 5


def test_uncommitted_manifests_tracked_correctly(catalog: Catalog) -> None:
    """Verify that uncommitted manifests are moved to _uncommitted_manifests on retry."""
    catalog.create_namespace("default")
    schema = _test_schema()
    catalog.create_table("default.manifest_track_test", schema=schema)

    import pyarrow as pa

    df = pa.table({"x": [1, 2, 3]})

    tbl = catalog.load_table("default.manifest_track_test")
    tbl.append(df)

    tbl1 = catalog.load_table("default.manifest_track_test")
    tbl2 = catalog.load_table("default.manifest_track_test")

    tbl1.append(df)

    import pyiceberg.table as _table_module2

    runtime_transaction2 = _table_module2.Transaction
    original_rebuild = runtime_transaction2._rebuild_snapshot_updates
    uncommitted_count_during_rebuild = 0

    def checking_rebuild(self_tx: Any) -> None:
        nonlocal uncommitted_count_during_rebuild
        original_rebuild(self_tx)
        for producer in self_tx._snapshot_producers:
            uncommitted_count_during_rebuild += len(producer._uncommitted_manifests)

    with patch.object(runtime_transaction2, "_rebuild_snapshot_updates", checking_rebuild):
        tbl2.append(df)

    # After rebuild, the first attempt's manifests should be in _uncommitted_manifests
    assert uncommitted_count_during_rebuild > 0


def test_concurrent_deletes_on_different_partitions_succeed(catalog: Catalog) -> None:
    """Concurrent deletes on different partitions should succeed via retry thanks to conflict detection filter."""
    from pyiceberg.partitioning import PartitionField, PartitionSpec
    from pyiceberg.transforms import IdentityTransform

    catalog.create_namespace("default")
    schema = Schema(
        NestedField(1, "category", StringType(), required=False),
        NestedField(2, "value", LongType(), required=False),
    )
    spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="category"))
    catalog.create_table("default.part_del_test", schema=schema, partition_spec=spec)

    import pyarrow as pa

    df = pa.table(
        {
            "category": ["a", "a", "b", "b"],
            "value": [1, 2, 3, 4],
        }
    )

    tbl = catalog.load_table("default.part_del_test")
    tbl.append(df)

    tbl1 = catalog.load_table("default.part_del_test")
    tbl2 = catalog.load_table("default.part_del_test")

    # Delete from different partitions should not conflict
    tbl1.delete("category == 'a'")
    tbl2.delete("category == 'b'")

    refreshed = catalog.load_table("default.part_del_test")
    result = refreshed.scan().to_arrow()
    assert len(result) == 0


def test_concurrent_partial_deletes_on_different_partitions_succeed(catalog: Catalog) -> None:
    """Concurrent partial deletes (CoW rewrite) on different partitions should succeed.

    This tests the auto-computed partition predicate from _build_delete_files_partition_predicate.
    """
    from pyiceberg.partitioning import PartitionField, PartitionSpec
    from pyiceberg.transforms import IdentityTransform

    catalog.create_namespace("default")
    schema = Schema(
        NestedField(1, "category", StringType(), required=False),
        NestedField(2, "value", LongType(), required=False),
    )
    spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="category"))
    catalog.create_table("default.part_partial_del_test", schema=schema, partition_spec=spec)

    import pyarrow as pa

    df = pa.table(
        {
            "category": ["a", "a", "b", "b"],
            "value": [1, 2, 3, 4],
        }
    )

    tbl = catalog.load_table("default.part_partial_del_test")
    tbl.append(df)

    tbl1 = catalog.load_table("default.part_partial_del_test")
    tbl2 = catalog.load_table("default.part_partial_del_test")

    # Partial delete: only value==1 in partition a, triggers CoW rewrite
    tbl1.delete("value == 1")
    # Partial delete: only value==3 in partition b, triggers CoW rewrite
    tbl2.delete("value == 3")

    refreshed = catalog.load_table("default.part_partial_del_test")
    result = refreshed.scan().to_arrow()
    # Original 4 rows, minus value==1 and value==3 = 2 rows remaining
    assert len(result) == 2


def test_overwrite_uses_update_isolation_level(catalog: Catalog) -> None:
    """Verify that overwrite() reads write.update.isolation-level, not write.delete.isolation-level."""
    catalog.create_namespace("default")
    schema = _test_schema()
    catalog.create_table(
        "default.update_iso_test",
        schema=schema,
        properties={
            "write.delete.isolation-level": "serializable",
            "write.update.isolation-level": "snapshot",
        },
    )

    import pyarrow as pa

    df = pa.table({"x": [1, 2, 3]})

    tbl = catalog.load_table("default.update_iso_test")
    tbl.append(df)

    tbl1 = catalog.load_table("default.update_iso_test")
    tbl2 = catalog.load_table("default.update_iso_test")

    tbl1.append(df)

    # Under write.delete.isolation-level=serializable this would raise ValidationException.
    # But overwrite() uses write.update.isolation-level=snapshot, so it succeeds.
    tbl2.overwrite(pa.table({"x": [10, 20, 30]}), overwrite_filter="x > 0")

    refreshed = catalog.load_table("default.update_iso_test")
    result = refreshed.scan().to_arrow()
    # overwrite() uses write.update.isolation-level=snapshot, so it does not raise on the concurrent
    # append. Under snapshot isolation that concurrent append (tbl1's rows) is preserved: the overwrite
    # only replaces the rows it saw and then adds 3 new rows, leaving 6 in total.
    assert len(result) == 6


def test_overwrite_with_serializable_update_isolation_raises(catalog: Catalog) -> None:
    """Verify that overwrite() raises ValidationException when write.update.isolation-level=serializable."""
    catalog.create_namespace("default")
    schema = _test_schema()
    catalog.create_table(
        "default.update_serial_test",
        schema=schema,
        properties={
            "write.update.isolation-level": "serializable",
        },
    )

    import pyarrow as pa

    df = pa.table({"x": [1, 2, 3]})

    tbl = catalog.load_table("default.update_serial_test")
    tbl.append(df)

    tbl1 = catalog.load_table("default.update_serial_test")
    tbl2 = catalog.load_table("default.update_serial_test")

    tbl1.append(df)

    with pytest.raises(ValidationException):
        tbl2.overwrite(pa.table({"x": [10, 20, 30]}), overwrite_filter="x > 0")


def test_clean_all_uncommitted_on_validation_exception(catalog: Catalog) -> None:
    """Verify that all manifests are cleaned up when commit aborts with ValidationException."""
    catalog.create_namespace("default")
    schema = _test_schema()
    catalog.create_table("default.clean_abort_test", schema=schema)

    import pyarrow as pa

    df = pa.table({"x": [1, 2, 3]})

    tbl = catalog.load_table("default.clean_abort_test")
    tbl.append(df)

    tbl1 = catalog.load_table("default.clean_abort_test")
    tbl2 = catalog.load_table("default.clean_abort_test")

    tbl1.delete("x == 1")

    from pyiceberg.table.update.snapshot import _SnapshotProducer

    captured_producers: list[Any] = []
    original_clean_all = _SnapshotProducer._clean_all_uncommitted

    def capturing_clean_all(self_producer: Any) -> None:
        captured_producers.append(self_producer)
        original_clean_all(self_producer)

    with patch.object(_SnapshotProducer, "_clean_all_uncommitted", capturing_clean_all), pytest.raises(ValidationException):
        tbl2.delete("x == 1")

    # _clean_all_uncommitted was called on abort
    assert len(captured_producers) > 0
    # All manifest lists should be cleared
    for producer in captured_producers:
        assert producer._written_manifests == []
        assert producer._uncommitted_manifests == []


def test_mixed_delete_overwrite_starts_from_catalog_snapshot(catalog: Catalog) -> None:
    """Mixed full-file and partial deletes should validate from the original table snapshot."""
    from pyiceberg.partitioning import PartitionField, PartitionSpec
    from pyiceberg.table.update.snapshot import _DeleteFiles, _OverwriteFiles
    from pyiceberg.transforms import IdentityTransform

    catalog.create_namespace("default")
    schema = Schema(
        NestedField(1, "category", StringType(), required=False),
        NestedField(2, "value", LongType(), required=False),
    )
    spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="category"))
    table = catalog.create_table("default.mixed_delete_start_snapshot", schema=schema, partition_spec=spec)

    import pyarrow as pa

    # Partition "a" has one row (will be fully deleted) and partition "b" has two rows (partial delete)
    table.append(pa.table({"category": ["a", "b", "b"], "value": [1, 2, 3]}))

    base_snapshot_id = table.metadata.current_snapshot_id

    tx = Transaction(table, autocommit=False)
    # "value == 1" deletes the entire file in partition "a" (full-file delete)
    # "value == 2" partially deletes from partition "b" (CoW rewrite)
    tx.delete("value <= 2")

    assert len(tx._snapshot_producers) == 2

    delete_producer = next(p for p in tx._snapshot_producers if isinstance(p, _DeleteFiles))
    overwrite_producer = next(p for p in tx._snapshot_producers if isinstance(p, _OverwriteFiles))

    assert delete_producer._starting_snapshot_id == base_snapshot_id
    assert overwrite_producer._starting_snapshot_id == base_snapshot_id


def test_validate_concurrency_skips_when_commit_window_is_empty(catalog: Catalog) -> None:
    """Validation should be skipped when CommitWindow.is_empty() is True (no concurrent commits)."""
    catalog.create_namespace("default")
    schema = _test_schema()
    table = catalog.create_table("default.missing_parent_test", schema=schema)

    import pyarrow as pa

    table.append(pa.table({"x": [1, 2, 3]}))

    from pyiceberg.table.update.snapshot import CommitWindow, _DeleteFiles

    tx = Transaction(table, autocommit=False)
    producer = _DeleteFiles(
        operation=Operation.DELETE,
        transaction=tx,
        io=table.io,
    )

    # CommitWindow where base == head means no concurrent commits occurred
    assert table.metadata.current_snapshot_id is not None
    current = table.metadata.snapshot_by_id(table.metadata.current_snapshot_id)
    assert current is not None
    producer._commit_window = CommitWindow(head=current, base_id=current.snapshot_id)

    # Should not raise (validation is skipped)
    producer._validate_concurrency()


def test_commit_window_keeps_missing_starting_snapshot_id(catalog: Catalog) -> None:
    """CommitWindow.resolve should record a starting snapshot the refreshed metadata does not expose."""
    catalog.create_namespace("default")
    schema = _test_schema()
    table = catalog.create_table("default.missing_starting_test", schema=schema)

    import pyarrow as pa

    table.append(pa.table({"x": [1, 2, 3]}))

    from pyiceberg.table.update.snapshot import CommitWindow

    window = CommitWindow.resolve(table.metadata, base_id=99999999, branch="main")

    assert window.base_id == 99999999
    assert window.head is not None
    assert not window.is_empty()


def _hiding_snapshots(rebuild: Any, hidden_ids: Callable[[Any], set[int]]) -> Any:
    def patched_rebuild(self_tx: Any) -> None:
        metadata = self_tx._table.metadata
        hidden = hidden_ids(self_tx)
        snapshots = [snapshot for snapshot in metadata.snapshots if snapshot.snapshot_id not in hidden]

        with patch.object(self_tx._table, "metadata", metadata.model_copy(update={"snapshots": snapshots})):
            rebuild(self_tx)

    return patched_rebuild


def _hiding_starting_snapshot(rebuild: Any) -> Any:
    """Hide only the starting snapshot, as a catalog that keeps older history but drops the base would."""

    def hidden_ids(self_tx: Any) -> set[int]:
        return {self_tx._snapshot_producers[0]._starting_snapshot_id}

    return _hiding_snapshots(rebuild, hidden_ids)


def _hiding_all_but_head(rebuild: Any) -> Any:
    """Expose only the current snapshot, as a catalog with no reachable history would."""

    def hidden_ids(self_tx: Any) -> set[int]:
        metadata = self_tx._table.metadata
        return {snapshot.snapshot_id for snapshot in metadata.snapshots if snapshot.snapshot_id != metadata.current_snapshot_id}

    return _hiding_snapshots(rebuild, hidden_ids)


def test_append_retry_without_starting_snapshot(catalog: Catalog) -> None:
    """An append retries on catalogs that only expose the current snapshot."""
    catalog.create_namespace("default")
    schema = _test_schema()
    catalog.create_table("default.hidden_history_append_test", schema=schema)

    import pyarrow as pa

    import pyiceberg.table as _table_module

    df = pa.table({"x": [1, 2, 3]})
    table = catalog.load_table("default.hidden_history_append_test")
    table.append(df)

    tbl1 = catalog.load_table("default.hidden_history_append_test")
    tbl2 = catalog.load_table("default.hidden_history_append_test")

    tbl1.append(df)

    runtime_transaction = _table_module.Transaction
    original_rebuild = runtime_transaction._rebuild_snapshot_updates

    with patch.object(runtime_transaction, "_rebuild_snapshot_updates", _hiding_all_but_head(original_rebuild)):
        tbl2.append(df)

    assert len(catalog.load_table("default.hidden_history_append_test").scan().to_arrow()) == 9


def test_delete_retry_without_starting_snapshot_succeeds(catalog: Catalog) -> None:
    """A delete retries when the history between the starting snapshot and the head is still reachable."""
    catalog.create_namespace("default")
    schema = _test_schema()
    catalog.create_table("default.hidden_history_delete_test", schema=schema)

    import pyarrow as pa

    import pyiceberg.table as _table_module

    df = pa.table({"x": [1, 2, 3]})
    other_df = pa.table({"x": [10, 20, 30]})
    table = catalog.load_table("default.hidden_history_delete_test")
    table.append(df)

    tbl1 = catalog.load_table("default.hidden_history_delete_test")
    tbl2 = catalog.load_table("default.hidden_history_delete_test")

    tbl1.append(other_df)

    runtime_transaction = _table_module.Transaction
    original_rebuild = runtime_transaction._rebuild_snapshot_updates

    with patch.object(runtime_transaction, "_rebuild_snapshot_updates", _hiding_starting_snapshot(original_rebuild)):
        tbl2.delete("x == 1")

    result = catalog.load_table("default.hidden_history_delete_test").scan().to_arrow()
    assert sorted(result.column("x").to_pylist()) == [2, 3, 10, 20, 30]


def test_delete_retry_with_missing_starting_snapshot_raises_on_conflict(catalog: Catalog) -> None:
    """A delete still detects a conflicting commit when the starting snapshot is hidden."""
    catalog.create_namespace("default")
    schema = _test_schema()
    catalog.create_table("default.hidden_history_delete_conflict_test", schema=schema)

    import pyarrow as pa

    import pyiceberg.table as _table_module

    df = pa.table({"x": [1, 2, 3]})
    table = catalog.load_table("default.hidden_history_delete_conflict_test")
    table.append(df)

    tbl1 = catalog.load_table("default.hidden_history_delete_conflict_test")
    tbl2 = catalog.load_table("default.hidden_history_delete_conflict_test")

    tbl1.delete("x == 1")

    runtime_transaction = _table_module.Transaction
    original_rebuild = runtime_transaction._rebuild_snapshot_updates

    with (
        patch.object(runtime_transaction, "_rebuild_snapshot_updates", _hiding_starting_snapshot(original_rebuild)),
        pytest.raises(ValidationException, match="Found conflicting deleted files that can contain records matching"),
    ):
        tbl2.delete("x == 1")


def test_delete_retry_without_history_raises_validation_exception(catalog: Catalog) -> None:
    """A delete cannot validate when two concurrent commits leave the history unresolvable."""
    catalog.create_namespace("default")
    schema = _test_schema()
    catalog.create_table("default.hidden_history_delete_unresolvable_test", schema=schema)

    import pyarrow as pa

    import pyiceberg.table as _table_module

    df = pa.table({"x": [1, 2, 3]})
    table = catalog.load_table("default.hidden_history_delete_unresolvable_test")
    table.append(df)

    tbl1 = catalog.load_table("default.hidden_history_delete_unresolvable_test")
    tbl2 = catalog.load_table("default.hidden_history_delete_unresolvable_test")
    tbl3 = catalog.load_table("default.hidden_history_delete_unresolvable_test")

    tbl1.append(df)
    tbl2.append(df)

    runtime_transaction = _table_module.Transaction
    original_rebuild = runtime_transaction._rebuild_snapshot_updates

    with (
        patch.object(runtime_transaction, "_rebuild_snapshot_updates", _hiding_all_but_head(original_rebuild)),
        pytest.raises(ValidationException, match="Cannot determine history between starting snapshot"),
    ):
        tbl3.delete("x == 1")


def test_mixed_delete_overwrite_retries_successfully(catalog: Catalog) -> None:
    """A mixed full-file + partial delete should succeed via retry, not raise ValidationException."""
    from pyiceberg.partitioning import PartitionField, PartitionSpec
    from pyiceberg.transforms import IdentityTransform

    catalog.create_namespace("default")
    schema = Schema(
        NestedField(1, "category", StringType(), required=False),
        NestedField(2, "value", LongType(), required=False),
    )
    spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="category"))
    catalog.create_table("default.mixed_retry_test", schema=schema, partition_spec=spec)

    import pyarrow as pa

    tbl = catalog.load_table("default.mixed_retry_test")

    # 3 partitions, one data file each: a->[1,2], b->[3,4], c->[5,6]
    tbl.append(pa.table({"category": ["a", "a", "b", "b", "c", "c"], "value": [1, 2, 3, 4, 5, 6]}))

    tbl1 = catalog.load_table("default.mixed_retry_test")
    tbl2 = catalog.load_table("default.mixed_retry_test")

    # Concurrent append to partition 'c' (commits first, advances the HEAD)
    tbl1.append(pa.table({"category": ["c"], "value": [7]}))

    # Mixed delete on tbl2 (stale snapshot):
    # partition 'a' is a partial rewrite (value==1 deleted, value==2 remains) -> _OverwriteFiles
    # partition 'b' is a full delete (category == 'b') -> _DeleteFiles
    # This should NOT conflict with the append to 'c', so retry should succeed.
    tbl2.delete("value == 1 or category == 'b'")

    result = catalog.load_table("default.mixed_retry_test").scan().to_arrow()
    assert sorted(result.column("value").to_pylist()) == [2, 5, 6, 7]


def test_manifest_list_cleanup_on_retry(catalog: Catalog) -> None:
    """Verify that manifest list files from failed retry attempts are cleaned up."""
    catalog.create_namespace("default")
    schema = _test_schema()
    catalog.create_table("default.manifest_list_cleanup_test", schema=schema)

    import pyarrow as pa

    df = pa.table({"x": [1, 2, 3]})

    # Seed the table so there's a branch HEAD to conflict with
    tbl = catalog.load_table("default.manifest_list_cleanup_test")
    tbl.append(df)

    # Two writers see the same snapshot
    tbl1 = catalog.load_table("default.manifest_list_cleanup_test")
    tbl2 = catalog.load_table("default.manifest_list_cleanup_test")

    # tbl1 commits first, advancing catalog HEAD
    tbl1.append(df)

    # Track deletes on tbl2
    deleted_paths: list[str] = []
    original_delete = tbl2.io.delete

    def tracking_delete(path: str) -> None:
        deleted_paths.append(path)
        original_delete(path)

    with patch.object(tbl2.io, "delete", side_effect=tracking_delete):
        tbl2.append(df)

    # At least one manifest list (snap-*.avro) from the failed attempt should be deleted
    manifest_list_deletes = [p for p in deleted_paths if "snap-" in p and p.endswith(".avro")]
    assert len(manifest_list_deletes) >= 1, (
        f"Expected at least one orphaned manifest list to be cleaned up. Deleted paths: {deleted_paths}"
    )

    # Sanity check: all data committed
    refreshed = catalog.load_table("default.manifest_list_cleanup_test")
    assert len(refreshed.scan().to_arrow()) == 9


def test_manifest_list_cleanup_on_abort(catalog: Catalog) -> None:
    """Verify that ALL manifest lists are cleaned up when a commit permanently fails."""
    catalog.create_namespace("default")
    schema = _test_schema()
    catalog.create_table("default.manifest_list_abort_test", schema=schema)

    import pyarrow as pa

    df = pa.table({"x": [1, 2, 3]})

    # Seed the table
    tbl = catalog.load_table("default.manifest_list_abort_test")
    tbl.append(df)

    # Two writers see the same snapshot
    tbl1 = catalog.load_table("default.manifest_list_abort_test")
    tbl2 = catalog.load_table("default.manifest_list_abort_test")

    # tbl1 deletes x==1, so tbl2's same delete will conflict
    tbl1.delete("x == 1")

    # Track deletes on tbl2
    deleted_paths: list[str] = []
    original_delete = tbl2.io.delete

    def tracking_delete(path: str) -> None:
        deleted_paths.append(path)
        original_delete(path)

    with patch.object(tbl2.io, "delete", side_effect=tracking_delete), pytest.raises(ValidationException):
        tbl2.delete("x == 1")

    # Manifest list files should be cleaned up on abort
    manifest_list_deletes = [p for p in deleted_paths if "snap-" in p and p.endswith(".avro")]
    assert len(manifest_list_deletes) >= 1, f"Expected manifest list cleanup on abort. Deleted paths: {deleted_paths}"


def test_commit_retry_on_non_main_branch(catalog: Catalog) -> None:
    """Verify that commit retry works correctly on a non-main branch."""
    catalog.create_namespace("default")
    schema = _test_schema()
    catalog.create_table("default.branch_retry_test", schema=schema)

    import pyarrow as pa

    df = pa.table({"x": [1, 2, 3]})

    # Seed the table and create a branch
    tbl = catalog.load_table("default.branch_retry_test")
    tbl.append(df)
    assert tbl.metadata.current_snapshot_id is not None
    tbl.manage_snapshots().create_branch(snapshot_id=tbl.metadata.current_snapshot_id, branch_name="test-branch").commit()

    # Two writers targeting the same branch
    tbl1 = catalog.load_table("default.branch_retry_test")
    tbl2 = catalog.load_table("default.branch_retry_test")

    # tbl1 appends to the branch first
    tbl1.append(df, branch="test-branch")

    # tbl2 appends to the same branch (stale ref), should retry and succeed
    import pyiceberg.table as _table_module

    runtime_transaction = _table_module.Transaction
    original_rebuild = runtime_transaction._rebuild_snapshot_updates
    rebuild_count = 0

    def counting_rebuild(self_tx: Any) -> None:
        nonlocal rebuild_count
        rebuild_count += 1
        original_rebuild(self_tx)

    with patch.object(runtime_transaction, "_rebuild_snapshot_updates", counting_rebuild):
        tbl2.append(df, branch="test-branch")

    assert rebuild_count == 1, "Expected exactly one retry on non-main branch"

    # Both branch appends should be visible when scanning the branch
    refreshed = catalog.load_table("default.branch_retry_test")
    branch_snapshot_id = refreshed.metadata.refs["test-branch"].snapshot_id
    result = refreshed.scan(snapshot_id=branch_snapshot_id).to_arrow()
    assert len(result) == 9


def test_commit_retry_delete_on_non_main_branch(catalog: Catalog) -> None:
    """Verify that delete with retry works correctly on a non-main branch."""
    catalog.create_namespace("default")
    schema = _test_schema()
    catalog.create_table(
        "default.branch_delete_retry_test",
        schema=schema,
        properties={"write.delete.isolation-level": "snapshot"},
    )

    import pyarrow as pa

    df = pa.table({"x": [1, 2, 3]})

    # Seed and create branch
    tbl = catalog.load_table("default.branch_delete_retry_test")
    tbl.append(df)
    assert tbl.metadata.current_snapshot_id is not None
    tbl.manage_snapshots().create_branch(snapshot_id=tbl.metadata.current_snapshot_id, branch_name="test-branch").commit()

    # Append more data to the branch
    tbl = catalog.load_table("default.branch_delete_retry_test")
    tbl.append(pa.table({"x": [4, 5, 6]}), branch="test-branch")

    # Two writers: one appends, one deletes on the same branch
    tbl1 = catalog.load_table("default.branch_delete_retry_test")
    tbl2 = catalog.load_table("default.branch_delete_retry_test")

    # tbl1 appends to branch (non-conflicting with delete on different data)
    tbl1.append(pa.table({"x": [7, 8, 9]}), branch="test-branch")

    # tbl2 deletes x==1 on branch. Should retry (stale ref) and succeed
    # because the concurrent append (x=7,8,9) does not conflict under snapshot isolation.
    tbl2.delete("x == 1", branch="test-branch")

    refreshed = catalog.load_table("default.branch_delete_retry_test")
    branch_snapshot_id = refreshed.metadata.refs["test-branch"].snapshot_id
    result = refreshed.scan(snapshot_id=branch_snapshot_id).to_arrow()
    # Original: 1,2,3,4,5,6 + append 7,8,9 - delete x==1 = 2,3,4,5,6,7,8,9
    assert sorted(result.column("x").to_pylist()) == [2, 3, 4, 5, 6, 7, 8, 9]


def test_commit_retry_after_commit_to_another_branch(catalog: Catalog) -> None:
    """A commit to another branch does not conflict, but it takes the sequence number that this writer planned to use."""
    import pyarrow as pa

    catalog.create_namespace("default")
    operations: list[tuple[str, Callable[[Table, str], None], list[int]]] = [
        ("append", lambda tbl, branch: tbl.append(pa.table({"x": [4]}), branch=branch), [1, 2, 3, 4]),
        ("delete", lambda tbl, branch: tbl.delete("x == 1", branch=branch), [2, 3]),
        ("overwrite", lambda tbl, branch: tbl.overwrite(pa.table({"x": [4]}), "x == 1", branch=branch), [2, 3, 4]),
    ]
    for operation, write, expected in operations:
        for branch, other_branch in (("main", "audit"), ("audit", "main")):
            identifier = f"default.{operation}_on_{branch}"
            tbl = catalog.create_table(
                identifier, _test_schema(), properties={"format-version": "2", TableProperties.COMMIT_MIN_RETRY_WAIT_MS: "1"}
            )
            tbl.append(pa.table({"x": [1, 2, 3]}))
            tbl.manage_snapshots().create_branch(snapshot_id=tbl.metadata.snapshots[-1].snapshot_id, branch_name="audit").commit()

            stale = catalog.load_table(identifier)
            tbl.append(pa.table({"x": [5]}), branch=other_branch)
            write(stale, branch)

            refreshed = catalog.load_table(identifier)
            assert sorted(refreshed.scan().use_ref(branch).to_arrow()["x"].to_pylist()) == expected
            assert sorted(refreshed.scan().use_ref(other_branch).to_arrow()["x"].to_pylist()) == [1, 2, 3, 5]
            sequence_numbers = [snapshot.sequence_number for snapshot in refreshed.metadata.snapshots]
            assert sequence_numbers == list(range(1, len(sequence_numbers) + 1))


def test_commit_to_another_branch_without_retries_cleans_up(catalog: Catalog) -> None:
    """Without retries left, a stale sequence number fails the commit and its files are deleted."""
    import pyarrow as pa

    catalog.create_namespace("default")
    tbl = catalog.create_table(
        "default.stale_sequence_number_cleanup",
        _test_schema(),
        properties={"format-version": "2", TableProperties.COMMIT_NUM_RETRIES: "0"},
    )
    tbl.append(pa.table({"x": [1]}))
    tbl.manage_snapshots().create_branch(snapshot_id=tbl.metadata.snapshots[-1].snapshot_id, branch_name="audit").commit()

    tx = catalog.load_table("default.stale_sequence_number_cleanup").transaction()
    tx.append(pa.table({"x": [2]}))
    staged = tx.table_metadata.current_snapshot()
    assert staged is not None
    staged_files = [staged.manifest_list, staged.manifests(tbl.io)[0].manifest_path]
    tbl.append(pa.table({"x": [3]}), branch="audit")

    with pytest.raises(CommitFailedException, match="older than last sequence number"):
        tx.commit_transaction()

    assert not any(tbl.io.new_input(path).exists() for path in staged_files)


def test_negative_num_retries_still_commits(catalog: Catalog) -> None:
    """A negative commit.retry.num-retries is clamped to 0, so one attempt still runs (matches Java).

    Without the clamp, range(num_retries + 1) becomes range(0), the commit is never attempted,
    the staged updates are cleared, and the call returns as a silent no-op.
    """
    import pyarrow as pa

    catalog.create_namespace("default")
    schema = Schema(NestedField(1, "x", LongType(), required=False))
    catalog.create_table(
        "default.negative_retries_test",
        schema=schema,
        properties={TableProperties.COMMIT_NUM_RETRIES: "-1"},
    )

    table = catalog.load_table("default.negative_retries_test")
    table.append(pa.table({"x": [1]}))

    assert catalog.load_table("default.negative_retries_test").scan().to_arrow().to_pylist() == [{"x": 1}]


def test_writer_that_started_on_an_empty_table_still_validates(catalog: Catalog) -> None:
    """A writer that started on an empty table must still validate against a concurrently-landed first snapshot.

    When the starting snapshot is None (empty table), the commit window must not be treated as empty
    if a head exists. Otherwise a concurrent first snapshot bypasses validation and its rows can be
    deleted with no error.
    """
    import pyarrow as pa

    catalog.create_namespace("default")
    schema = Schema(NestedField(1, "x", LongType(), required=False))
    catalog.create_table(
        "default.empty_start_validate",
        schema=schema,
        properties={
            TableProperties.COMMIT_MIN_RETRY_WAIT_MS: "1",
            TableProperties.COMMIT_MAX_RETRY_WAIT_MS: "2",
        },
    )

    stale = catalog.load_table("default.empty_start_validate")
    tx = stale.transaction()
    with pytest.warns(UserWarning, match="Delete operation did not match any records"):
        tx.overwrite(pa.table({"x": [2]}), overwrite_filter="x == 1")

    # The first ever snapshot lands concurrently, with a row matching the filter.
    catalog.load_table("default.empty_start_validate").append(pa.table({"x": [1]}))

    with pytest.raises(ValidationException):
        tx.commit_transaction()


def test_unknown_commit_outcome_keeps_the_committed_files(catalog: Catalog) -> None:
    """An exception with an unknown outcome must not delete files the committed snapshot may reference.

    The cleanup on the retry loop should only run for exceptions that guarantee the commit did not
    happen. A CommitStateUnknownException (e.g. a lost response after the catalog already committed)
    is re-raised without deleting, so the live snapshot's manifests stay intact.
    """
    import pyarrow as pa

    catalog.create_namespace("default")
    schema = Schema(NestedField(1, "x", LongType(), required=False))
    catalog.create_table("default.unknown_outcome", schema=schema)

    table = catalog.load_table("default.unknown_outcome")
    real_commit = catalog.commit_table

    def commit_then_lose_response(*args: Any, **kwargs: Any) -> Any:
        real_commit(*args, **kwargs)
        raise CommitStateUnknownException("response lost after the commit landed")

    with patch.object(catalog, "commit_table", side_effect=commit_then_lose_response), pytest.raises(CommitStateUnknownException):
        table.append(pa.table({"x": [1]}))

    # The commit landed, so the table must still be readable.
    assert catalog.load_table("default.unknown_outcome").scan().to_arrow().to_pylist() == [{"x": 1}]


def test_reusing_a_failed_transaction_cannot_publish_deleted_files(catalog: Catalog) -> None:
    """A transaction whose commit failed is invalidated, so reusing it cannot publish deleted files.

    On failure the retry loop deletes the written manifests. Reusing the transaction would otherwise
    re-stage updates that point at those deleted files, so the transaction refuses reuse instead.
    """
    import pyarrow as pa

    catalog.create_namespace("default")
    schema = Schema(NestedField(1, "x", LongType(), required=False))
    table = catalog.create_table("default.reuse_failed", schema=schema, properties={TableProperties.COMMIT_NUM_RETRIES: "0"})
    table.append(pa.table({"x": [1]}))

    tx = table.transaction()
    tx.append(pa.table({"x": [2]}))

    with (
        patch.object(catalog, "commit_table", side_effect=CommitFailedException("transient")),
        pytest.raises(CommitFailedException),
    ):
        tx.commit_transaction()

    # Reusing the failed transaction must not corrupt the table.
    with pytest.raises(RuntimeError):
        tx.commit_transaction()
    assert catalog.load_table("default.reuse_failed").scan().to_arrow().to_pylist() == [{"x": 1}]


def test_reusing_a_committed_transaction_does_not_damage_the_first_commit(catalog: Catalog) -> None:
    """Reusing a transaction after a successful commit must not replay the first commit's producers."""
    import pyarrow as pa

    catalog.create_namespace("default")
    schema = Schema(NestedField(1, "x", LongType(), required=False))
    table = catalog.create_table(
        "default.reuse_committed",
        schema=schema,
        properties={
            TableProperties.COMMIT_MIN_RETRY_WAIT_MS: "1",
            TableProperties.COMMIT_MAX_RETRY_WAIT_MS: "2",
        },
    )

    tx = table.transaction()
    tx.append(pa.table({"x": [1, 2, 3]}))
    tx.commit_transaction()

    tx.append(pa.table({"x": [10, 20]}))
    catalog.load_table("default.reuse_committed").append(pa.table({"x": [100]}))  # forces a retry

    tx.commit_transaction()

    rows = sorted(catalog.load_table("default.reuse_committed").scan().to_arrow()["x"].to_pylist())
    assert rows == [1, 2, 3, 10, 20, 100]


def test_snapshot_isolation_delete_does_not_remove_rows_it_never_saw(catalog: Catalog) -> None:
    """Under snapshot isolation, a retried delete must not drop concurrently added rows it never saw.

    The delete's planned file set is frozen at plan time, so replanning against a newer head on retry
    does not turn a concurrently added, matching file into a delete target.
    """
    import pyarrow as pa

    catalog.create_namespace("default")
    schema = Schema(NestedField(1, "x", LongType(), required=False))
    table = catalog.create_table(
        "default.snap_iso_delete",
        schema=schema,
        properties={
            TableProperties.WRITE_DELETE_ISOLATION_LEVEL: "snapshot",
            TableProperties.COMMIT_MIN_RETRY_WAIT_MS: "1",
            TableProperties.COMMIT_MAX_RETRY_WAIT_MS: "2",
        },
    )
    table.append(pa.table({"x": [0, 1]}))

    stale = catalog.load_table("default.snap_iso_delete")
    tx = stale.transaction()
    tx.delete("x == 1")

    # Lands after the delete was planned. The stale writer never saw this row.
    catalog.load_table("default.snap_iso_delete").append(pa.table({"x": [1]}))

    tx.commit_transaction()

    rows = sorted(catalog.load_table("default.snap_iso_delete").scan().to_arrow()["x"].to_pylist())
    assert rows == [0, 1]


def test_retried_delete_treats_a_concurrent_commit_atomically(catalog: Catalog) -> None:
    """A retried delete under snapshot isolation must treat a concurrent commit atomically."""
    import uuid

    import pyarrow as pa

    from pyiceberg.io.pyarrow import _dataframe_to_data_files

    catalog.create_namespace("default")
    schema = Schema(NestedField(1, "x", LongType(), required=False))
    table = catalog.create_table(
        "default.retried_delete_atomic",
        schema=schema,
        properties={
            TableProperties.WRITE_DELETE_ISOLATION_LEVEL: "snapshot",
            TableProperties.COMMIT_MIN_RETRY_WAIT_MS: "1",
            TableProperties.COMMIT_MAX_RETRY_WAIT_MS: "2",
        },
    )
    table.append(pa.table({"x": [0, 1]}))

    stale = catalog.load_table("default.retried_delete_atomic")
    tx = stale.transaction()
    tx.delete("x == 1")

    # One concurrent commit carrying two files: [1] wholly matches, [1, 5] partially.
    b = catalog.load_table("default.retried_delete_atomic")
    btx = b.transaction()
    with btx.update_snapshot().fast_append() as append:
        for df in (pa.table({"x": [1]}), pa.table({"x": [1, 5]})):
            for f in _dataframe_to_data_files(table_metadata=btx.table_metadata, io=b.io, write_uuid=uuid.uuid4(), df=df):
                append.append_data_file(f)
    btx.commit_transaction()

    tx.commit_transaction()

    final = sorted(catalog.load_table("default.retried_delete_atomic").scan().to_arrow()["x"].to_pylist())
    # The concurrent commit is atomic, so the delete may apply to all of it or none of it.
    assert final in ([0, 1, 1, 5], [0, 5]), f"half of the concurrent commit was deleted: {final}"


def test_commit_that_landed_but_was_reported_failed_is_not_committed_twice(catalog: Catalog) -> None:
    """A commit that landed but was reported as failed must not be committed a second time.

    The snapshot id is stable across attempts, so a landed commit can be found in the refreshed
    metadata on retry and is not repeated. Without this, the data would be committed twice and the
    post-success cleanup would delete manifests the first committed snapshot references.
    """
    import pyarrow as pa

    catalog.create_namespace("default")
    schema = Schema(NestedField(1, "x", LongType(), required=False))
    catalog.create_table(
        "default.landed_but_reported_failed",
        schema=schema,
        properties={
            TableProperties.COMMIT_MIN_RETRY_WAIT_MS: "1",
            TableProperties.COMMIT_MAX_RETRY_WAIT_MS: "2",
        },
    )

    table = catalog.load_table("default.landed_but_reported_failed")
    real_commit = catalog.commit_table
    calls: list[int] = []

    def commit_then_report_conflict(*args: Any, **kwargs: Any) -> Any:
        result = real_commit(*args, **kwargs)
        calls.append(1)
        if len(calls) == 1:
            raise CommitFailedException("transport layer retried; first response was lost")
        return result

    with patch.object(catalog, "commit_table", side_effect=commit_then_report_conflict):
        table.append(pa.table({"x": [1]}))

    assert catalog.load_table("default.landed_but_reported_failed").scan().to_arrow().to_pylist() == [{"x": 1}]


def test_delete_that_matched_nothing_at_staging_still_validates(catalog: Catalog) -> None:
    """A delete whose plan was empty at staging must still validate at commit time.

    An empty-plan delete stages no updates, so commit_transaction would return before the
    retry loop and validation. If a row matching the writer's own predicate lands between
    staging and commit, serializable isolation requires a ValidationException rather than
    a silent success that leaves the matching row in place.
    """
    import pyarrow as pa

    catalog.create_namespace("default")
    schema = _test_schema()
    catalog.create_table(
        "default.empty_plan_delete_test",
        schema=schema,
        properties={
            TableProperties.COMMIT_MIN_RETRY_WAIT_MS: "1",
            TableProperties.COMMIT_MAX_RETRY_WAIT_MS: "2",
        },
    )

    tx = catalog.load_table("default.empty_plan_delete_test").transaction()
    with pytest.warns(UserWarning, match="Delete operation did not match any records"):
        tx.delete("x > 45")

    # A row matching the writer's own predicate lands concurrently.
    catalog.load_table("default.empty_plan_delete_test").append(pa.table({"x": [50]}))

    with pytest.raises(ValidationException):
        tx.commit_transaction()

    # The concurrent row is intact.
    result = catalog.load_table("default.empty_plan_delete_test").scan().to_arrow()
    assert result["x"].to_pylist() == [50]


def test_delete_that_matched_nothing_without_concurrent_commit_succeeds(catalog: Catalog) -> None:
    """An empty-plan delete with no concurrent activity commits cleanly as a no-op."""
    import pyarrow as pa

    catalog.create_namespace("default")
    schema = _test_schema()
    catalog.create_table("default.empty_plan_noop_test", schema=schema)

    table = catalog.load_table("default.empty_plan_noop_test")
    table.append(pa.table({"x": [1]}))

    tx = catalog.load_table("default.empty_plan_noop_test").transaction()
    with pytest.warns(UserWarning, match="Delete operation did not match any records"):
        tx.delete("x > 45")
    tx.commit_transaction()

    result = catalog.load_table("default.empty_plan_noop_test").scan().to_arrow()
    assert result["x"].to_pylist() == [1]


def test_negative_wait_properties_do_not_mask_commit_failure(catalog: Catalog) -> None:
    """Negative wait properties are clamped so a retry does not die in time.sleep.

    Without the clamp, a negative min-wait raises ValueError from time.sleep mid-retry,
    masking the original CommitFailedException.
    """
    import pyarrow as pa

    catalog.create_namespace("default")
    schema = _test_schema()
    catalog.create_table(
        "default.negative_wait_test",
        schema=schema,
        properties={
            TableProperties.COMMIT_MIN_RETRY_WAIT_MS: "-100",
            TableProperties.COMMIT_MAX_RETRY_WAIT_MS: "-1",
        },
    )

    df = pa.table({"x": [1, 2, 3]})
    tbl1 = catalog.load_table("default.negative_wait_test")
    tbl2 = catalog.load_table("default.negative_wait_test")

    tbl1.append(df)
    # Succeeds via retry; a negative wait would raise ValueError from time.sleep instead.
    tbl2.append(df)

    result = catalog.load_table("default.negative_wait_test").scan().to_arrow()
    assert len(result) == 6


def _commit_outcomes(catalog: Catalog, *outcomes: str, after_lost: Callable[[], None] | None = None) -> Any:
    """Simulate a commit failing before ("conflict") or after ("lost") the catalog applied it.

    ``after_lost`` runs between a lost commit and its response, for example to make a concurrent commit.
    """
    real_commit = catalog.commit_table
    remaining = iter(outcomes)

    def commit(*args: Any, **kwargs: Any) -> Any:
        outcome = next(remaining, "ok")
        if outcome == "conflict":
            raise CommitFailedException("concurrent update")
        result = real_commit(*args, **kwargs)
        if outcome == "lost":
            if after_lost is not None:
                after_lost()
            raise CommitFailedException("response lost after the commit landed")
        return result

    return patch.object(catalog, "commit_table", side_effect=commit)


def _assert_single_readable_snapshot(catalog: Catalog, identifier: str, expected: list[dict[str, Any]]) -> None:
    table = catalog.load_table(identifier)
    assert len(table.snapshots()) == 1
    snapshot = table.current_snapshot()
    assert snapshot is not None
    assert table.io.new_input(snapshot.manifest_list).exists()
    assert table.scan().to_arrow().to_pylist() == expected


def test_lost_response_on_the_last_attempt_keeps_the_landed_snapshot(catalog: Catalog) -> None:
    """A commit that lands but reports failure on the last attempt is not cleaned up."""
    catalog.create_namespace("default")
    table = catalog.create_table(
        "default.lost_response_last_attempt",
        schema=_test_schema(),
        properties={TableProperties.COMMIT_NUM_RETRIES: "0"},
    )

    import pyarrow as pa

    with _commit_outcomes(catalog, "lost"):
        table.append(pa.table({"x": [1, 2, 3]}))

    _assert_single_readable_snapshot(catalog, "default.lost_response_last_attempt", [{"x": 1}, {"x": 2}, {"x": 3}])


def test_lost_response_on_the_final_retry_keeps_the_landed_snapshot(catalog: Catalog) -> None:
    """A landed retry is detected even when the retry budget is exhausted."""
    catalog.create_namespace("default")
    table = catalog.create_table(
        "default.lost_response_final_retry",
        schema=_test_schema(),
        properties={TableProperties.COMMIT_NUM_RETRIES: "1"},
    )

    import pyarrow as pa

    with _commit_outcomes(catalog, "conflict", "lost"):
        table.append(pa.table({"x": [1, 2, 3]}))

    _assert_single_readable_snapshot(catalog, "default.lost_response_final_retry", [{"x": 1}, {"x": 2}, {"x": 3}])


def test_lost_response_on_overwrite_of_an_empty_table_keeps_the_landed_snapshot(catalog: Catalog) -> None:
    """A producer that stages no snapshot must not make the landed-attempt check fail."""
    catalog.create_namespace("default")
    table = catalog.create_table("default.lost_response_empty_overwrite", schema=_test_schema())

    import pyarrow as pa

    with _commit_outcomes(catalog, "lost"), pytest.warns(UserWarning, match="Delete operation did not match any records"):
        table.overwrite(pa.table({"x": [1, 2, 3]}))

    _assert_single_readable_snapshot(catalog, "default.lost_response_empty_overwrite", [{"x": 1}, {"x": 2}, {"x": 3}])


def test_lost_response_on_empty_table_overwrite_before_any_retry_keeps_the_landed_snapshot(catalog: Catalog) -> None:
    """The landed attempt is detected before the retry budget is consulted."""
    catalog.create_namespace("default")
    table = catalog.create_table(
        "default.lost_response_empty_overwrite_no_retries",
        schema=_test_schema(),
        properties={TableProperties.COMMIT_NUM_RETRIES: "0"},
    )

    import pyarrow as pa

    with _commit_outcomes(catalog, "lost"), pytest.warns(UserWarning, match="Delete operation did not match any records"):
        table.overwrite(pa.table({"x": [1, 2, 3]}))

    _assert_single_readable_snapshot(catalog, "default.lost_response_empty_overwrite_no_retries", [{"x": 1}, {"x": 2}, {"x": 3}])


def test_lost_response_after_another_writer_expires_the_first_snapshot_keeps_the_landed_commit(catalog: Catalog) -> None:
    """A landed commit is detected even if another writer expired one of its snapshots before the check."""
    import pyarrow as pa

    catalog.create_namespace("default")
    identifier = "default.lost_response_first_snapshot_expired"
    table = catalog.create_table(identifier, schema=_test_schema(), properties={TableProperties.COMMIT_NUM_RETRIES: "0"})

    # Two appends add two snapshots, and once both are committed no ref points at the first
    txn = table.transaction()
    txn.append(pa.table({"x": [1]}))
    first_snapshot_id = txn.table_metadata.current_snapshot_id
    assert first_snapshot_id is not None
    txn.append(pa.table({"x": [2]}))

    def expire_first_snapshot() -> None:
        catalog.load_table(identifier).maintenance.expire_snapshots().by_id(first_snapshot_id).commit()

    with _commit_outcomes(catalog, "lost", after_lost=expire_first_snapshot):
        txn.commit_transaction()

    assert sorted(catalog.load_table(identifier).scan().to_arrow()["x"].to_pylist()) == [1, 2]


def test_lost_response_after_another_writer_expires_the_first_snapshot_is_not_committed_twice(catalog: Catalog) -> None:
    """With retries left, a landed commit whose first snapshot was expired is not committed again."""
    import pyarrow as pa

    catalog.create_namespace("default")
    identifier = "default.lost_response_first_snapshot_expired_with_retries"
    table = catalog.create_table(
        identifier,
        schema=_test_schema(),
        properties={
            TableProperties.COMMIT_NUM_RETRIES: "1",
            TableProperties.COMMIT_MIN_RETRY_WAIT_MS: "1",
            TableProperties.COMMIT_MAX_RETRY_WAIT_MS: "2",
        },
    )

    txn = table.transaction()
    txn.append(pa.table({"x": [1]}))
    first_snapshot_id = txn.table_metadata.current_snapshot_id
    assert first_snapshot_id is not None
    txn.append(pa.table({"x": [2]}))

    def expire_first_snapshot() -> None:
        catalog.load_table(identifier).maintenance.expire_snapshots().by_id(first_snapshot_id).commit()

    with _commit_outcomes(catalog, "lost", after_lost=expire_first_snapshot):
        txn.commit_transaction()

    assert sorted(catalog.load_table(identifier).scan().to_arrow()["x"].to_pylist()) == [1, 2]


def test_lost_response_after_another_writer_expires_the_last_snapshot_keeps_the_landed_commit(catalog: Catalog) -> None:
    """A landed commit is detected when only its first snapshot is left, after another writer commits on top."""
    import pyarrow as pa

    catalog.create_namespace("default")
    identifier = "default.lost_response_last_snapshot_expired"
    table = catalog.create_table(identifier, schema=_test_schema(), properties={TableProperties.COMMIT_NUM_RETRIES: "0"})

    txn = table.transaction()
    txn.append(pa.table({"x": [1]}))
    txn.append(pa.table({"x": [2]}))
    last_snapshot_id = txn.table_metadata.current_snapshot_id
    assert last_snapshot_id is not None

    # Once another writer commits on top, no ref points at the transaction's last snapshot either
    def append_on_top_and_expire_last_snapshot() -> None:
        other = catalog.load_table(identifier)
        other.append(pa.table({"x": [9]}))
        other.maintenance.expire_snapshots().by_id(last_snapshot_id).commit()

    with _commit_outcomes(catalog, "lost", after_lost=append_on_top_and_expire_last_snapshot):
        txn.commit_transaction()

    assert sorted(catalog.load_table(identifier).scan().to_arrow()["x"].to_pylist()) == [1, 2, 9]


def test_unreadable_commit_outcome_raises_commit_state_unknown(catalog: Catalog) -> None:
    """When the table cannot be refreshed, the outcome is unknown and no file is deleted."""
    catalog.create_namespace("default")
    table = catalog.create_table("default.unknown_commit_outcome", schema=_test_schema())

    import pyarrow as pa

    with (
        _commit_outcomes(catalog, "lost"),
        patch.object(Table, "refresh", side_effect=RuntimeError("catalog unavailable")),
        pytest.raises(CommitStateUnknownException),
    ):
        table.append(pa.table({"x": [1, 2, 3]}))


def test_transaction_writing_two_branches_detects_concurrent_change_to_either(catalog: Catalog) -> None:
    """A transaction writing two branches must assert the base snapshot of both refs.

    Writing the branch first used to drop the assertion for main, so a concurrent change to main was
    overwritten (rollback undone, or an append lost on v1) instead of being caught and retried.
    """
    import pyarrow as pa

    from pyiceberg.table import Table

    def rollback_main(table: Table, rollback_to: int) -> None:
        table.manage_snapshots().rollback_to_snapshot(rollback_to).commit()

    def append_to_main(table: Table, _: int) -> None:
        table.append(pa.table({"x": [4]}))

    catalog.create_namespace("default")
    for format_version in (1, 2):
        for concurrent_change, expected_main in ((rollback_main, [1, 3]), (append_to_main, [1, 2, 3, 4])):
            identifier = f"default.two_branches_v{format_version}_{concurrent_change.__name__}"
            tbl = catalog.create_table(
                identifier,
                schema=_test_schema(),
                properties={
                    "format-version": str(format_version),
                    TableProperties.COMMIT_MIN_RETRY_WAIT_MS: "1",
                    TableProperties.COMMIT_MAX_RETRY_WAIT_MS: "2",
                },
            )
            tbl.append(pa.table({"x": [1]}))
            first_snapshot_id = tbl.metadata.current_snapshot_id
            assert first_snapshot_id is not None
            tbl.append(pa.table({"x": [2]}))
            second_snapshot_id = tbl.metadata.current_snapshot_id
            assert second_snapshot_id is not None
            tbl.manage_snapshots().create_branch(snapshot_id=second_snapshot_id, branch_name="b").commit()

            # Lands after `tbl` was loaded, so the transaction below starts from a stale main.
            concurrent_change(catalog.load_table(identifier), first_snapshot_id)

            with tbl.transaction() as tx:
                tx.append(pa.table({"x": [3]}), branch="b")
                tx.append(pa.table({"x": [3]}))

            refreshed = catalog.load_table(identifier)
            assert sorted(refreshed.scan().to_arrow()["x"].to_pylist()) == expected_main, identifier
            assert sorted(refreshed.scan().use_ref("b").to_arrow()["x"].to_pylist()) == [1, 2, 3], identifier


def test_transaction_stages_one_ref_assertion_per_ref(catalog: Catalog) -> None:
    """Each ref written in a transaction keeps exactly one assertion, holding its base snapshot id."""
    import pyarrow as pa

    from pyiceberg.table.update import AssertRefSnapshotId

    catalog.create_namespace("default")
    tbl = catalog.create_table("default.ref_assertions", schema=_test_schema())
    tbl.append(pa.table({"x": [1]}))
    base_snapshot_id = tbl.metadata.current_snapshot_id
    assert base_snapshot_id is not None
    tbl.manage_snapshots().create_branch(snapshot_id=base_snapshot_id, branch_name="b").commit()

    tx = tbl.transaction()
    tx.append(pa.table({"x": [2]}), branch="b")
    tx.append(pa.table({"x": [3]}))
    # A second write to main asserts the snapshot staged above; only the base assertion must be kept.
    tx.append(pa.table({"x": [4]}))

    ref_assertions = {r.ref: r.snapshot_id for r in tx._requirements if isinstance(r, AssertRefSnapshotId)}
    assert ref_assertions == {"b": base_snapshot_id, "main": base_snapshot_id}
    assert len([r for r in tx._requirements if isinstance(r, AssertRefSnapshotId)]) == 2


def _table_with_branch(catalog: Catalog, identifier: str) -> Any:
    import pyarrow as pa

    tbl = catalog.create_table(
        identifier,
        schema=_test_schema(),
        properties={TableProperties.COMMIT_MIN_RETRY_WAIT_MS: "1", TableProperties.COMMIT_MAX_RETRY_WAIT_MS: "2"},
    )
    tbl.append(pa.table({"x": [0, 1]}))
    snapshot_id = tbl.metadata.current_snapshot_id
    assert snapshot_id is not None
    tbl.manage_snapshots().create_branch(snapshot_id=snapshot_id, branch_name="b").commit()
    return tbl


def test_retry_validates_each_branch_against_its_own_commits(catalog: Catalog) -> None:
    """A retried delete on a second branch is validated against that branch, not the first producer's branch."""
    import pyarrow as pa

    catalog.create_namespace("default")
    tx = _table_with_branch(catalog, "default.retry_window_per_branch").transaction()
    tx.append(pa.table({"x": [9]}))
    tx.delete("x == 1", branch="b")

    # A row matching the delete lands on b after the delete was planned; main is untouched.
    catalog.load_table("default.retry_window_per_branch").append(pa.table({"x": [1]}), branch="b")

    with pytest.raises(ValidationException):
        tx.commit_transaction()

    refreshed = catalog.load_table("default.retry_window_per_branch")
    assert sorted(refreshed.scan().use_ref("b").to_arrow()["x"].to_pylist()) == [0, 1, 1]
    assert sorted(refreshed.scan().to_arrow()["x"].to_pylist()) == [0, 1]


def test_empty_plan_validation_checks_each_branch_against_its_own_commits(catalog: Catalog) -> None:
    """Empty-plan deletes on two branches are each validated against their own branch."""
    import pyarrow as pa

    catalog.create_namespace("default")
    tx = _table_with_branch(catalog, "default.empty_plan_window_per_branch").transaction()
    with pytest.warns(UserWarning, match="Delete operation did not match any records"):
        tx.delete("x > 45")
    with pytest.warns(UserWarning, match="Delete operation did not match any records"):
        tx.delete("x > 45", branch="b")

    catalog.load_table("default.empty_plan_window_per_branch").append(pa.table({"x": [50]}), branch="b")

    with pytest.raises(ValidationException):
        tx.commit_transaction()


def test_retry_with_two_writes_to_one_branch_succeeds(catalog: Catalog) -> None:
    """The second write to a branch starts from a staged snapshot; its retry window must use the committed base."""
    import pyarrow as pa

    catalog.create_namespace("default")
    tx = _table_with_branch(catalog, "default.retry_two_writes_one_branch").transaction()
    tx.append(pa.table({"x": [9]}))
    tx.delete("x == 0")

    # Non-conflicting concurrent append to the same branch forces a retry.
    catalog.load_table("default.retry_two_writes_one_branch").append(pa.table({"x": [5]}))

    tx.commit_transaction()

    rows = sorted(catalog.load_table("default.retry_two_writes_one_branch").scan().to_arrow()["x"].to_pylist())
    assert rows == [1, 5, 9]
