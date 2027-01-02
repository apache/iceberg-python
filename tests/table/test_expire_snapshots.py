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
import threading
import time
from collections.abc import Generator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, Mock
from uuid import uuid4

import pyarrow as pa
import pytest

from pyiceberg.catalog.memory import InMemoryCatalog
from pyiceberg.catalog.noop import NoopCatalog
from pyiceberg.exceptions import CommitFailedException, ValidationException
from pyiceberg.io import load_file_io
from pyiceberg.schema import Schema
from pyiceberg.table import CommitTableResponse, Table
from pyiceberg.table.metadata import TableMetadataV2
from pyiceberg.table.refs import SnapshotRef, SnapshotRefType
from pyiceberg.table.statistics import PartitionStatisticsFile
from pyiceberg.table.update import (
    AssertCurrentSchemaId,
    AssertDefaultSpecId,
    AssertRefSnapshotId,
    RemovePartitionSpecsUpdate,
    RemoveSchemasUpdate,
    RemoveSnapshotsUpdate,
    SetPartitionStatisticsUpdate,
    update_table_metadata,
)
from pyiceberg.table.update.snapshot import ExpireSnapshots
from pyiceberg.types import LongType, NestedField, StringType

DAY_MS = 24 * 60 * 60 * 1000


def test_expire_snapshots_gc_disabled(table_v2: Table) -> None:
    table_v2.metadata = table_v2.metadata.model_copy(update={"properties": {"gc.enabled": "false"}})
    with pytest.raises(ValidationException, match="Cannot expire snapshots: GC is disabled"):
        table_v2.maintenance.expire_snapshots()


def test_cannot_expire_protected_head_snapshot(table_v2: Table) -> None:
    """Test that a HEAD (branch) snapshot cannot be expired."""
    head_snapshot = 3051729675574597004
    keep_snapshot = 3055729675574597004

    # Mock the catalog's commit_table method
    table_v2.catalog = MagicMock()
    # Simulate refs protecting HEAD_SNAPSHOT as a branch
    table_v2.metadata = table_v2.metadata.model_copy(
        update={
            "refs": {
                "main": MagicMock(snapshot_id=head_snapshot, snapshot_ref_type="branch"),
                "tag1": MagicMock(snapshot_id=keep_snapshot, snapshot_ref_type="tag"),
            }
        }
    )
    # Assert fixture data
    assert any(ref.snapshot_id == head_snapshot for ref in table_v2.metadata.refs.values())

    # Attempt to expire the HEAD snapshot and expect a ValueError
    with pytest.raises(ValueError, match=f"Snapshot with ID {head_snapshot} is protected and cannot be expired."):
        table_v2.maintenance.expire_snapshots().by_id(head_snapshot).commit()

    table_v2.catalog.commit_table.assert_not_called()


def test_cannot_expire_tagged_snapshot(table_v2: Table) -> None:
    """Test that a tagged snapshot cannot be expired."""
    tagged_snapshot = 3051729675574597004
    keep_snapshot = 3055729675574597004

    table_v2.catalog = MagicMock()
    # Simulate refs protecting TAGGED_SNAPSHOT as a tag
    table_v2.metadata = table_v2.metadata.model_copy(
        update={
            "refs": {
                "tag1": MagicMock(snapshot_id=tagged_snapshot, snapshot_ref_type="tag"),
                "main": MagicMock(snapshot_id=keep_snapshot, snapshot_ref_type="branch"),
            }
        }
    )
    assert any(ref.snapshot_id == tagged_snapshot for ref in table_v2.metadata.refs.values())

    with pytest.raises(ValueError, match=f"Snapshot with ID {tagged_snapshot} is protected and cannot be expired."):
        table_v2.maintenance.expire_snapshots().by_id(tagged_snapshot).commit()

    table_v2.catalog.commit_table.assert_not_called()


def test_expire_unprotected_snapshot(table_v2: Table) -> None:
    """Test that an unprotected snapshot can be expired."""
    expire_snapshot = 3051729675574597004
    keep_snapshot = 3055729675574597004

    mock_response = CommitTableResponse(
        metadata=table_v2.metadata.model_copy(update={"snapshots": [table_v2.metadata.snapshot_by_id(keep_snapshot)]}),
        metadata_location="mock://metadata/location",
        uuid=uuid4(),
    )
    table_v2.catalog = MagicMock()
    table_v2.catalog.commit_table.return_value = mock_response

    # Remove any refs that protect the snapshot to be expired
    table_v2.metadata = table_v2.metadata.model_copy(
        update={
            "refs": {
                "main": MagicMock(snapshot_id=keep_snapshot, snapshot_ref_type="branch"),
                "tag1": MagicMock(snapshot_id=keep_snapshot, snapshot_ref_type="tag"),
            }
        }
    )

    # Assert fixture data
    assert all(ref.snapshot_id != expire_snapshot for ref in table_v2.metadata.refs.values())

    # Expire the snapshot
    table_v2.maintenance.expire_snapshots().by_id(expire_snapshot).commit()

    table_v2.catalog.commit_table.assert_called_once()
    remaining_snapshots = table_v2.metadata.snapshots
    assert expire_snapshot not in remaining_snapshots
    assert len(table_v2.metadata.snapshots) == 1


def test_expire_nonexistent_snapshot_raises(table_v2: Table) -> None:
    """Test that trying to expire a non-existent snapshot raises an error."""
    nonexistent_snapshot = 9999999999999999999

    table_v2.catalog = MagicMock()
    table_v2.metadata = table_v2.metadata.model_copy(update={"refs": {}})

    with pytest.raises(ValueError, match=f"Snapshot with ID {nonexistent_snapshot} does not exist."):
        table_v2.maintenance.expire_snapshots().by_id(nonexistent_snapshot).commit()

    table_v2.catalog.commit_table.assert_not_called()


def test_expire_snapshots_by_timestamp_skips_protected(table_v2: Table) -> None:
    # Setup: two snapshots; both are old, but one is head/tag protected
    head_snapshot = 3051729675574597004
    tagged_snapshot = 3055729675574597004

    # Add snapshots to metadata for timestamp/protected test
    from types import SimpleNamespace

    table_v2.metadata = table_v2.metadata.model_copy(
        update={
            "current_snapshot_id": head_snapshot,
            "refs": {
                "main": SnapshotRef(snapshot_id=head_snapshot, snapshot_ref_type=SnapshotRefType.BRANCH),
                "mytag": SnapshotRef(snapshot_id=tagged_snapshot, snapshot_ref_type=SnapshotRefType.TAG),
            },
            "snapshots": [
                SimpleNamespace(snapshot_id=head_snapshot, timestamp_ms=1, parent_snapshot_id=None, sequence_number=0),
                SimpleNamespace(snapshot_id=tagged_snapshot, timestamp_ms=1, parent_snapshot_id=None, sequence_number=0),
            ],
        }
    )
    table_v2.catalog = MagicMock()

    # Attempt to expire all snapshots before a future timestamp (so both are candidates)
    future_datetime = datetime.now() + timedelta(days=1)

    # Mock the catalog's commit_table to return the current metadata (simulate no change)
    mock_response = CommitTableResponse(
        metadata=table_v2.metadata,  # protected snapshots remain
        metadata_location="mock://metadata/location",
        uuid=uuid4(),
    )
    table_v2.catalog.commit_table.return_value = mock_response

    table_v2.maintenance.expire_snapshots().older_than(future_datetime).commit()
    # Update metadata to reflect the commit (as in other tests)
    table_v2.metadata = mock_response.metadata

    # Both protected snapshots should remain
    remaining_ids = {s.snapshot_id for s in table_v2.metadata.snapshots}
    assert head_snapshot in remaining_ids
    assert tagged_snapshot in remaining_ids

    # No snapshots should have been expired (commit_table called, but with empty snapshot_ids)
    args, _ = table_v2.catalog.commit_table.call_args
    updates = args[2] if len(args) > 2 else ()
    # Find RemoveSnapshotsUpdate in updates
    remove_update = next((u for u in updates if getattr(u, "action", None) == "remove-snapshots"), None)
    assert remove_update is not None
    assert remove_update.snapshot_ids == []


def test_expire_snapshots_older_than_reads_naive_datetime_as_local_time(table_v2: Table, monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that older_than reads a naive datetime, as datetime.now() returns it, in the local time zone."""
    if not hasattr(time, "tzset"):
        pytest.skip("time.tzset is not available on Windows")
    expire_snapshot = 3051729675574597004
    keep_snapshot = 3055729675574597004
    expire_snapshot_ms = 1515100955770

    table_v2.metadata = table_v2.metadata.model_copy(
        update={"refs": {"main": SnapshotRef(snapshot_id=keep_snapshot, snapshot_ref_type=SnapshotRefType.BRANCH)}}
    )

    # A zone east of UTC, so reading local time as UTC moves the cutoff nine hours earlier
    monkeypatch.setenv("TZ", "Asia/Tokyo")
    time.tzset()
    try:
        local_snapshot_time = datetime.fromtimestamp(expire_snapshot_ms / 1000)
        for cutoff, expected in (
            (local_snapshot_time - timedelta(minutes=1), set()),
            (local_snapshot_time + timedelta(minutes=1), {expire_snapshot}),
        ):
            expire = table_v2.maintenance.expire_snapshots().older_than(cutoff)
            assert expire._snapshot_ids_to_expire == expected
    finally:
        monkeypatch.undo()
        time.tzset()


def _table_with_history(
    example_table_metadata_v2: dict[str, Any], refs: dict[str, dict[str, Any]], properties: dict[str, str]
) -> Table:
    """Create a table where main is 1 <- 2 <- 3 <- 4, snapshot 5 is a child of 2, and snapshot N was taken 5.5 - N days ago."""
    now_ms = int(datetime.now(UTC).timestamp() * 1000)
    parents = {1: None, 2: 1, 3: 2, 4: 3, 5: 2}
    snapshots = [
        {
            "snapshot-id": snapshot_id,
            **({"parent-snapshot-id": parent_id} if parent_id is not None else {}),
            "timestamp-ms": now_ms - (5 - snapshot_id) * DAY_MS - DAY_MS // 2,
            "sequence-number": snapshot_id,
            "summary": {"operation": "append"},
            "manifest-list": f"s3://a/b/{snapshot_id}.avro",
        }
        for snapshot_id, parent_id in parents.items()
    ]
    metadata = TableMetadataV2(
        **{
            **example_table_metadata_v2,
            "current-snapshot-id": 4,
            "last-sequence-number": 5,
            "snapshots": snapshots,
            "snapshot-log": [],
            "refs": {"main": {"snapshot-id": 4, "type": "branch"}, **refs},
            "properties": properties,
        }
    )
    return Table(
        identifier=("database", "table"),
        metadata=metadata,
        metadata_location=f"{metadata.location}/uuid.metadata.json",
        io=load_file_io(),
        catalog=NoopCatalog("noop"),
    )


@pytest.mark.parametrize(
    "refs, properties, expected",
    [
        # Without a policy, only the head of main is kept
        ({}, {}, {1, 2, 3, 5}),
        # A branch keeps its min-snapshots-to-keep most recent ancestors
        ({"main": {"snapshot-id": 4, "type": "branch", "min-snapshots-to-keep": 3}}, {}, {1, 5}),
        # and its ancestors newer than its max-snapshot-age-ms, here 3 days, even if older than the cutoff
        ({"main": {"snapshot-id": 4, "type": "branch", "max-snapshot-age-ms": 3 * DAY_MS}}, {}, {1, 2, 5}),
        # A branch without min-snapshots-to-keep keeps the number in the table property
        ({}, {"history.expire.min-snapshots-to-keep": "2"}, {1, 2, 5}),
        # which applies to every branch, here keeping 5 and 2 for branch b
        ({"b": {"snapshot-id": 5, "type": "branch"}}, {"history.expire.min-snapshots-to-keep": "2"}, {1}),
        # The branch's own setting takes precedence over the table property
        (
            {"main": {"snapshot-id": 4, "type": "branch", "min-snapshots-to-keep": 1}},
            {"history.expire.min-snapshots-to-keep": "3"},
            {1, 2, 3, 5},
        ),
        # Each branch keeps its own ancestors
        ({"b": {"snapshot-id": 5, "type": "branch", "min-snapshots-to-keep": 2}}, {}, {1, 3}),
        # A tag keeps only its own snapshot
        ({"t": {"snapshot-id": 2, "type": "tag"}}, {"history.expire.min-snapshots-to-keep": "2"}, {1, 5}),
    ],
)
def test_expire_snapshots_older_than_keeps_branch_retention(
    example_table_metadata_v2: dict[str, Any], refs: dict[str, dict[str, Any]], properties: dict[str, str], expected: set[int]
) -> None:
    table = _table_with_history(example_table_metadata_v2, refs, properties)

    expire = table.maintenance.expire_snapshots().older_than(datetime.now(UTC))

    assert expire._snapshot_ids_to_expire == expected


def test_expire_snapshots_older_than_keeps_snapshots_newer_than_cutoff(example_table_metadata_v2: dict[str, Any]) -> None:
    """A max-snapshot-age-ms shorter than the cutoff does not make older_than expire the snapshots newer than its cutoff."""
    refs = {"main": {"snapshot-id": 4, "type": "branch", "max-snapshot-age-ms": DAY_MS // 4}}
    table = _table_with_history(example_table_metadata_v2, refs, {})

    expire = table.maintenance.expire_snapshots().older_than(datetime.now(UTC) - timedelta(days=3))

    assert expire._snapshot_ids_to_expire == {1, 2}


def test_expire_snapshots_by_ids(table_v2: Table) -> None:
    """Test that multiple unprotected snapshots can be expired by IDs."""
    expire_snapshot_1 = 3051729675574597004
    expire_snapshot_2 = 3051729675574597005
    keep_snapshot = 3055729675574597004

    mock_response = CommitTableResponse(
        metadata=table_v2.metadata.model_copy(update={"snapshots": [table_v2.metadata.snapshot_by_id(keep_snapshot)]}),
        metadata_location="mock://metadata/location",
        uuid=uuid4(),
    )
    table_v2.catalog = MagicMock()
    table_v2.catalog.commit_table.return_value = mock_response

    # Remove any refs that protect the snapshots to be expired
    table_v2.metadata = table_v2.metadata.model_copy(
        update={
            "refs": {
                "main": MagicMock(snapshot_id=keep_snapshot, snapshot_ref_type="branch"),
                "tag1": MagicMock(snapshot_id=keep_snapshot, snapshot_ref_type="tag"),
            }
        }
    )

    # Add snapshots to metadata for multi-id test
    from types import SimpleNamespace

    table_v2.metadata = table_v2.metadata.model_copy(
        update={
            "refs": {
                "main": MagicMock(snapshot_id=keep_snapshot, snapshot_ref_type="branch"),
                "tag1": MagicMock(snapshot_id=keep_snapshot, snapshot_ref_type="tag"),
            },
            "snapshots": [
                SimpleNamespace(snapshot_id=expire_snapshot_1, timestamp_ms=1, parent_snapshot_id=None),
                SimpleNamespace(snapshot_id=expire_snapshot_2, timestamp_ms=1, parent_snapshot_id=None),
                SimpleNamespace(snapshot_id=keep_snapshot, timestamp_ms=2, parent_snapshot_id=None),
            ],
        }
    )

    # Assert fixture data
    assert all(ref.snapshot_id not in (expire_snapshot_1, expire_snapshot_2) for ref in table_v2.metadata.refs.values())

    # Expire the snapshots
    table_v2.maintenance.expire_snapshots().by_ids([expire_snapshot_1, expire_snapshot_2]).commit()

    table_v2.catalog.commit_table.assert_called_once()
    remaining_snapshots = table_v2.metadata.snapshots
    assert expire_snapshot_1 not in remaining_snapshots
    assert expire_snapshot_2 not in remaining_snapshots
    assert len(table_v2.metadata.snapshots) == 1


def test_thread_safety_fix() -> None:
    """Test that ExpireSnapshots instances have isolated state."""
    # Create two ExpireSnapshots instances
    expire1 = ExpireSnapshots(Mock(table_metadata=Mock(properties={})))
    expire2 = ExpireSnapshots(Mock(table_metadata=Mock(properties={})))

    # Verify they have separate snapshot sets (this was the bug!)
    # Before fix: both would have the same id (shared class attribute)
    # After fix: they should have different ids (separate instance attributes)
    assert id(expire1._snapshot_ids_to_expire) != id(expire2._snapshot_ids_to_expire), (
        "ExpireSnapshots instances are sharing the same snapshot set - thread safety bug still exists"
    )

    # Test that modifications to one don't affect the other
    expire1._snapshot_ids_to_expire.add(1001)
    expire2._snapshot_ids_to_expire.add(2001)

    # Verify no cross-contamination of snapshot IDs
    assert 2001 not in expire1._snapshot_ids_to_expire, "Snapshot IDs are leaking between instances"
    assert 1001 not in expire2._snapshot_ids_to_expire, "Snapshot IDs are leaking between instances"


def test_concurrent_operations() -> None:
    """Test concurrent operations with separate ExpireSnapshots instances."""
    results: dict[str, set[int]] = {"expire1_snapshots": set(), "expire2_snapshots": set()}

    def worker1() -> None:
        expire1 = ExpireSnapshots(Mock(table_metadata=Mock(properties={})))
        expire1._snapshot_ids_to_expire.update([1001, 1002, 1003])
        results["expire1_snapshots"] = expire1._snapshot_ids_to_expire.copy()

    def worker2() -> None:
        expire2 = ExpireSnapshots(Mock(table_metadata=Mock(properties={})))
        expire2._snapshot_ids_to_expire.update([2001, 2002, 2003])
        results["expire2_snapshots"] = expire2._snapshot_ids_to_expire.copy()

    # Run both workers concurrently
    thread1 = threading.Thread(target=worker1)
    thread2 = threading.Thread(target=worker2)

    thread1.start()
    thread2.start()

    thread1.join()
    thread2.join()

    # Check for cross-contamination
    expected_1 = {1001, 1002, 1003}
    expected_2 = {2001, 2002, 2003}

    assert results["expire1_snapshots"] == expected_1, "Worker 1 snapshots contaminated"
    assert results["expire2_snapshots"] == expected_2, "Worker 2 snapshots contaminated"


def test_update_remove_snapshots_with_statistics(table_v2_with_statistics: Table) -> None:
    """
    Test removing snapshots from a table that has statistics.

    This test exercises the code path where RemoveStatisticsUpdate is instantiated
    within the RemoveSnapshotsUpdate handler. Before the fix for #2558, this would
    fail with: TypeError: BaseModel.__init__() takes 1 positional argument but 2 were given
    """
    # The table has 2 snapshots with IDs: 3051729675574597004 and 3055729675574597004
    # Both snapshots have statistics associated with them
    remove_snapshot = 3051729675574597004
    keep_snapshot = 3055729675574597004

    # Verify fixture assumptions
    assert len(table_v2_with_statistics.metadata.snapshots) == 2
    assert len(table_v2_with_statistics.metadata.statistics) == 2
    assert any(stat.snapshot_id == remove_snapshot for stat in table_v2_with_statistics.metadata.statistics), (
        "Snapshot to remove should have statistics"
    )

    # This should trigger RemoveStatisticsUpdate instantiation for the removed snapshot
    update = RemoveSnapshotsUpdate(snapshot_ids=[remove_snapshot])
    new_metadata = update_table_metadata(table_v2_with_statistics.metadata, (update,))

    # Verify the snapshot was removed
    assert len(new_metadata.snapshots) == 1
    assert new_metadata.snapshots[0].snapshot_id == keep_snapshot

    # Verify the statistics for the removed snapshot were also removed
    assert len(new_metadata.statistics) == 1
    assert new_metadata.statistics[0].snapshot_id == keep_snapshot
    assert not any(stat.snapshot_id == remove_snapshot for stat in new_metadata.statistics), (
        "Statistics for removed snapshot should be gone"
    )


def test_update_remove_snapshots_with_partition_statistics(table_v2: Table) -> None:
    """Removing a snapshot also removes its partition statistics, as Iceberg Java does."""
    remove_snapshot = 3051729675574597004
    keep_snapshot = 3055729675574597004

    metadata = update_table_metadata(
        table_v2.metadata,
        tuple(
            SetPartitionStatisticsUpdate(
                partition_statistics=PartitionStatisticsFile(
                    snapshot_id=snapshot_id,
                    statistics_path=f"s3://bucket/warehouse/partition-stats-{snapshot_id}.parquet",
                    file_size_in_bytes=124,
                )
            )
            for snapshot_id in (remove_snapshot, keep_snapshot)
        ),
    )
    assert len(metadata.partition_statistics) == 2

    new_metadata = update_table_metadata(metadata, (RemoveSnapshotsUpdate(snapshot_ids=[remove_snapshot]),))

    assert [snapshot.snapshot_id for snapshot in new_metadata.snapshots] == [keep_snapshot]
    assert [stat.snapshot_id for stat in new_metadata.partition_statistics] == [keep_snapshot]


@pytest.fixture
def memory_catalog(tmp_path: Path) -> Generator[InMemoryCatalog, None, None]:
    catalog = InMemoryCatalog("test", warehouse=f"file://{tmp_path}")
    yield catalog
    catalog.close()


def _evolved_table(catalog: InMemoryCatalog, format_version: int = 2) -> Table:
    """Create a table whose old data used schema 0 and spec 0, and whose current snapshot only uses schema 1 and spec 1."""
    catalog.create_namespace("default")
    table = catalog.create_table(
        "default.evolved",
        schema=Schema(NestedField(1, "id", LongType(), required=False)),
        properties={"format-version": str(format_version)},
    )
    table.append(pa.table({"id": [1]}))
    with table.update_schema() as update:
        update.add_column("data", StringType())
    with table.update_spec() as update:
        update.add_identity("id")
    table.overwrite(pa.table({"id": [2], "data": ["b"]}))
    return table


def _spec_and_schema_ids(table: Table) -> tuple[list[int], list[int]]:
    return [spec.spec_id for spec in table.metadata.partition_specs], [schema.schema_id for schema in table.metadata.schemas]


def test_clean_expired_metadata_removes_unused_specs_and_schemas(memory_catalog: InMemoryCatalog) -> None:
    table = _evolved_table(memory_catalog)
    assert _spec_and_schema_ids(table) == ([0, 1], [0, 1])

    table.maintenance.expire_snapshots().older_than(datetime.now() + timedelta(seconds=1)).clean_expired_metadata().commit()

    table = table.catalog.load_table(table.name())
    assert len(table.metadata.snapshots) == 1
    assert _spec_and_schema_ids(table) == ([1], [1])
    assert table.scan().to_arrow().to_pylist() == [{"id": 2, "data": "b"}]


def test_expire_snapshots_keeps_specs_and_schemas_by_default(memory_catalog: InMemoryCatalog) -> None:
    table = _evolved_table(memory_catalog)

    table.maintenance.expire_snapshots().older_than(datetime.now() + timedelta(seconds=1)).commit()

    table = table.catalog.load_table(table.name())
    assert len(table.metadata.snapshots) == 1
    assert _spec_and_schema_ids(table) == ([0, 1], [0, 1])

    table.maintenance.expire_snapshots().clean_expired_metadata(False).commit()
    assert _spec_and_schema_ids(table.catalog.load_table(table.name())) == ([0, 1], [0, 1])


def test_clean_expired_metadata_keeps_specs_and_schemas_used_by_retained_snapshots(memory_catalog: InMemoryCatalog) -> None:
    table = _evolved_table(memory_catalog)
    first_snapshot_id = table.metadata.snapshots[0].snapshot_id

    for ref in ("branch", "tag"):
        with table.manage_snapshots() as manage:
            if ref == "branch":
                manage.create_branch(first_snapshot_id, "old")
            else:
                manage.create_tag(first_snapshot_id, "old")

        table.maintenance.expire_snapshots().older_than(datetime.now() + timedelta(seconds=1)).clean_expired_metadata().commit()

        assert [snapshot.snapshot_id for snapshot in table.metadata.snapshots] == [
            first_snapshot_id,
            table.metadata.current_snapshot_id,
        ]
        assert _spec_and_schema_ids(table) == ([0, 1], [0, 1]), ref

        # Nothing to remove, so no branch is asserted
        _, requirements = ExpireSnapshots(table.transaction()).clean_expired_metadata()._commit()
        assert requirements == ()

        with table.manage_snapshots() as manage:
            if ref == "branch":
                manage.remove_branch("old")
            else:
                manage.remove_tag("old")

    # Once the ref is gone the old snapshot, spec and schema can be removed
    table.maintenance.expire_snapshots().by_id(first_snapshot_id).clean_expired_metadata().commit()
    assert _spec_and_schema_ids(table) == ([1], [1])


def test_clean_expired_metadata_without_expiring_snapshots(memory_catalog: InMemoryCatalog) -> None:
    memory_catalog.create_namespace("default")
    table = memory_catalog.create_table("default.no_snapshots", schema=Schema(NestedField(1, "id", LongType(), required=False)))
    with table.update_schema() as update:
        update.add_column("data", StringType())
    with table.update_spec() as update:
        update.add_identity("id")

    table.maintenance.expire_snapshots().clean_expired_metadata().commit()

    # The current schema and the default spec are always kept
    assert _spec_and_schema_ids(table) == ([1], [1])
    assert table.metadata.current_schema_id == 1
    assert table.metadata.default_spec_id == 1


def test_clean_expired_metadata_keeps_all_schemas_when_a_snapshot_has_no_schema_id(memory_catalog: InMemoryCatalog) -> None:
    table = _evolved_table(memory_catalog, format_version=1)
    first_snapshot_id = table.metadata.snapshots[0].snapshot_id
    with table.manage_snapshots() as manage:
        manage.create_tag(first_snapshot_id, "old")

    # Snapshots may be written without a schema id
    table.metadata = table.metadata.model_copy(
        update={"snapshots": [snapshot.model_copy(update={"schema_id": None}) for snapshot in table.metadata.snapshots]}
    )

    expire = ExpireSnapshots(table.transaction()).older_than(datetime.now() + timedelta(seconds=1)).clean_expired_metadata()
    updates, _ = expire._commit()

    assert not any(isinstance(update, RemoveSchemasUpdate) for update in updates)


def test_clean_expired_metadata_requirements(memory_catalog: InMemoryCatalog) -> None:
    table = _evolved_table(memory_catalog)
    current_snapshot_id = table.metadata.current_snapshot_id
    assert current_snapshot_id is not None
    with table.manage_snapshots() as manage:
        manage.create_branch(current_snapshot_id, "dev")
        manage.create_tag(current_snapshot_id, "release")

    expire = ExpireSnapshots(table.transaction()).older_than(datetime.now() + timedelta(seconds=1)).clean_expired_metadata()
    updates, requirements = expire._commit()

    assert RemovePartitionSpecsUpdate(spec_ids=[0]) in updates
    assert RemoveSchemasUpdate(schema_ids=[0]) in updates
    # Like Java, the default spec, the current schema and every branch other than main must be unchanged
    assert set(requirements) == {
        AssertDefaultSpecId(default_spec_id=1),
        AssertCurrentSchemaId(current_schema_id=1),
        AssertRefSnapshotId(ref="dev", snapshot_id=current_snapshot_id),
    }

    # A concurrent commit to the branch could have used a removed spec, so the commit fails
    table.append(pa.table({"id": [3], "data": ["c"]}), branch="dev")
    with pytest.raises(CommitFailedException, match="branch dev has changed"):
        table.catalog.commit_table(table, requirements, updates)
