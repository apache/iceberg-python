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
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, Mock
from urllib.parse import urlparse
from urllib.request import url2pathname
from uuid import uuid4

import pyarrow as pa
import pytest

from pyiceberg.catalog.memory import InMemoryCatalog
from pyiceberg.catalog.noop import NoopCatalog
from pyiceberg.encryption.manager import EncryptionManager
from pyiceberg.encryption.stream import _encrypt_ags1
from pyiceberg.exceptions import CommitFailedException, CommitStateUnknownException, ValidationException
from pyiceberg.io import FileIO, InputFile, OutputFile, load_file_io
from pyiceberg.manifest import (
    DataFile,
    DataFileContent,
    FileFormat,
    ManifestContent,
    ManifestEntry,
    ManifestEntryStatus,
    ManifestFile,
    ManifestWriterV2,
)
from pyiceberg.schema import Schema
from pyiceberg.table import CommitTableResponse, Table, Transaction
from pyiceberg.table.metadata import TableMetadataV2, TableMetadataV3
from pyiceberg.table.refs import SnapshotRef, SnapshotRefType
from pyiceberg.table.snapshots import Snapshot
from pyiceberg.table.statistics import PartitionStatisticsFile, StatisticsFile
from pyiceberg.table.update import (
    RemoveSnapshotsUpdate,
    SetPartitionStatisticsUpdate,
    TableRequirement,
    TableUpdate,
    update_table_metadata,
)
from pyiceberg.table.update.snapshot import ExpireSnapshots
from pyiceberg.typedef import Record
from pyiceberg.types import LongType, NestedField
from tests.encryption.memory_kms import MemoryKeyManagementClient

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


@contextmanager
def _expiration_table(path: Path, appends_only: bool = False) -> Iterator[Table]:
    with InMemoryCatalog("expiration", warehouse=path.as_uri(), **{"py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO"}) as catalog:
        catalog.create_namespace("default")
        table = catalog.create_table("default.expiration", schema=Schema(NestedField(1, "x", LongType(), required=False)))
        table.append(pa.table({"x": [1]}))
        table.append(pa.table({"x": [2]}))
        if appends_only:
            table.append(pa.table({"x": [3]}))
        else:
            table.overwrite(pa.table({"x": [3]}))
        yield table


@pytest.fixture
def local_expiration_table(tmp_path: Path) -> Iterator[Table]:
    with _expiration_table(tmp_path) as table:
        yield table


def _exists(location: str) -> bool:
    return Path(url2pathname(urlparse(location).path)).exists()


def _snapshot_files(table: Table, snapshots: list[Snapshot]) -> set[str]:
    paths: set[str] = set()
    encryption_manager = table.encryption_manager
    for snapshot in snapshots:
        paths.add(snapshot.manifest_list)
        for manifest in snapshot.manifests(table.io, encryption_manager):
            paths.add(manifest.manifest_path)
            paths.update(entry.data_file.file_path for entry in manifest.fetch_manifest_entry(table.io, discard_deleted=False))
    return paths


def _ids(snapshots: list[Snapshot]) -> list[int]:
    return [snapshot.snapshot_id for snapshot in snapshots]


def _forbid_manifest_list_reads(monkeypatch: pytest.MonkeyPatch) -> None:
    # pytest.fail, not an assertion: the cleanup logs and swallows any Exception.
    monkeypatch.setattr(
        Snapshot, "manifests", lambda self, io, encryption_manager=None: pytest.fail("unexpected manifest list read")
    )


def _record_manifest_reads(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, bool]]:
    original_fetch = ManifestFile.fetch_manifest_entry
    reads: list[tuple[str, bool]] = []

    def record_read(self: ManifestFile, io: FileIO, discard_deleted: bool = True, **kwargs: Any) -> list[ManifestEntry]:
        reads.append((self.manifest_path, discard_deleted))
        return original_fetch(self, io, discard_deleted=discard_deleted, **kwargs)

    monkeypatch.setattr(ManifestFile, "fetch_manifest_entry", record_read)
    return reads


def _run_after_next_load(table: Table, monkeypatch: pytest.MonkeyPatch, change: Any) -> None:
    """Run `change` as another writer right after the expiration reloads the table metadata."""
    original_load_table = table.catalog.load_table
    calls: list[Any] = []

    def load_then_change(identifier: Any) -> Table:
        loaded = original_load_table(identifier)
        if not calls:
            calls.append(identifier)
            change(original_load_table(identifier))
        return loaded

    monkeypatch.setattr(table.catalog, "load_table", load_then_change)


def test_expiration_preserves_files_by_default(local_expiration_table: Table, monkeypatch: pytest.MonkeyPatch) -> None:
    table = local_expiration_table
    first, second, *_ = table.snapshots()
    paths = _snapshot_files(table, [first, second])
    _forbid_manifest_list_reads(monkeypatch)

    table.maintenance.expire_snapshots().by_id(first.snapshot_id).commit()
    table.maintenance.expire_snapshots().clean_expired_files().clean_expired_files(enabled=False).by_id(
        second.snapshot_id
    ).commit()

    assert len(table.snapshots()) == 2
    assert all(_exists(path) for path in paths)


def test_expiration_cleans_unreferenced_files(
    local_expiration_table: Table, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    table = local_expiration_table
    *expired, current = table.snapshots()
    paths = _snapshot_files(table, expired) - _snapshot_files(table, [current])
    metadata_location = table.metadata_location
    original_delete = table.io.delete
    attempted: list[str] = []

    def fail_first_delete(location: str | InputFile | OutputFile) -> None:
        attempted.append(location if isinstance(location, str) else location.location)
        if len(attempted) == 1:
            raise OSError("injected deletion failure")
        original_delete(location)

    monkeypatch.setattr(table.io, "delete", fail_first_delete)
    table.maintenance.expire_snapshots().clean_expired_files().by_ids(_ids(expired)).commit()

    assert _ids(table.snapshots()) == [current.snapshot_id]
    assert sorted(attempted) == sorted(paths)
    assert [path for path in paths if _exists(path)] == [attempted[0]]
    assert attempted[0] in caplog.text
    assert _exists(metadata_location)
    assert table.scan().to_arrow().to_pydict() == {"x": [3]}


def test_expiration_keeps_files_of_tagged_snapshot(local_expiration_table: Table, monkeypatch: pytest.MonkeyPatch) -> None:
    # The manifest shared with the tagged snapshot is read once, and only for its live entries.
    table = local_expiration_table
    first, tagged, deleted, _ = table.snapshots()
    table.manage_snapshots().create_tag(tagged.snapshot_id, "tagged").commit()
    shared = _snapshot_files(table, [first]) - {first.manifest_list}
    shared_manifests = {manifest.manifest_path for manifest in first.manifests(table.io)}
    reads = _record_manifest_reads(monkeypatch)

    table.maintenance.expire_snapshots().clean_expired_files().by_ids([first.snapshot_id, deleted.snapshot_id]).commit()

    assert not _exists(first.manifest_list)
    assert all(_exists(path) for path in shared)
    assert len(reads) == len(set(reads))
    assert all(discard_deleted for path, discard_deleted in reads if path in shared_manifests)
    assert sorted(table.scan(snapshot_id=tagged.snapshot_id).to_arrow().column("x").to_pylist()) == [1, 2]


def test_expiration_cleans_files_from_deleted_entries(local_expiration_table: Table) -> None:
    # Issue 2604: files listed only as DELETED entries in an expired manifest become unreferenced once it expires.
    table = local_expiration_table
    first, second, deleted, _ = table.snapshots()
    entries = [entry for manifest in deleted.manifests(table.io) for entry in manifest.fetch_manifest_entry(table.io, False)]
    assert entries and all(entry.status == ManifestEntryStatus.DELETED for entry in entries)
    table.maintenance.expire_snapshots().by_ids([first.snapshot_id, second.snapshot_id]).commit()

    table.maintenance.expire_snapshots().clean_expired_files().by_id(deleted.snapshot_id).commit()

    assert not any(_exists(entry.data_file.file_path) for entry in entries)


def test_expiration_on_append_only_table_reads_no_manifests(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    with _expiration_table(tmp_path, appends_only=True) as table:
        *expired, _ = table.snapshots()
        reads = _record_manifest_reads(monkeypatch)

        table.maintenance.expire_snapshots().clean_expired_files().by_ids(_ids(expired)).commit()

        assert reads == []
        assert not any(_exists(snapshot.manifest_list) for snapshot in expired)
        assert sorted(table.scan().to_arrow().column("x").to_pylist()) == [1, 2, 3]


class _DeleteManifestWriter(ManifestWriterV2):
    def content(self) -> ManifestContent:
        return ManifestContent.DELETES

    @property
    def _meta(self) -> dict[str, str]:
        return {**super()._meta, "content": "deletes"}


def _delete_file(table: Table, name: str) -> DataFile:
    # The cleanup only looks at manifest entries, so the file body does not need to be a valid delete file.
    path = f"{table.location()}/data/{name}"
    with table.io.new_output(path).create() as stream:
        stream.write(b"delete file")
    return DataFile.from_args(
        content=DataFileContent.POSITION_DELETES,
        file_path=path,
        file_format=FileFormat.PARQUET,
        partition=Record(),
        record_count=1,
        file_size_in_bytes=11,
    )


def _commit_delete_manifest(table: Table, added: DataFile, replaced: ManifestFile | None = None) -> ManifestFile:
    """Commit a snapshot with a delete manifest that adds `added` and marks the entries of `replaced` as deleted."""
    with table.transaction() as transaction, transaction.update_snapshot().fast_append() as append:
        writer = _DeleteManifestWriter(
            table.spec(), table.schema(), append.new_manifest_output(), append._snapshot_id, append._compression
        )
        with writer:
            writer.add(ManifestEntry.from_args(status=ManifestEntryStatus.ADDED, data_file=added))
            if replaced is not None:
                for entry in replaced.fetch_manifest_entry(table.io):
                    writer.delete(entry)
        manifest = writer.to_manifest_file()
        kept = [existing for existing in append._existing_manifests() if existing != replaced] + [manifest]
        append._existing_manifests = lambda: kept  # type: ignore[method-assign]
    return manifest


def test_expiration_cleans_delete_files(local_expiration_table: Table) -> None:
    table = local_expiration_table
    expired_deletes = _delete_file(table, "expired-deletes.parquet")
    retained_deletes = _delete_file(table, "retained-deletes.parquet")
    expired_manifest = _commit_delete_manifest(table, expired_deletes)
    retained_manifest = _commit_delete_manifest(table, retained_deletes, replaced=expired_manifest)
    *expired, _ = table.snapshots()

    table.maintenance.expire_snapshots().clean_expired_files().by_ids(_ids(expired)).commit()

    assert not _exists(expired_deletes.file_path)
    assert not _exists(expired_manifest.manifest_path)
    assert _exists(retained_deletes.file_path)
    assert _exists(retained_manifest.manifest_path)


def _add_statistics(table: Table, snapshot: Snapshot, path: str, partition: bool = False) -> None:
    if not _exists(path):
        with table.io.new_output(path).create() as stream:
            stream.write(b"statistics")
    if partition:
        table.update_partition_statistics().set_partition_statistics(snapshot.snapshot_id, path, 10).commit()
    else:
        statistics_file = StatisticsFile(
            snapshot_id=snapshot.snapshot_id,
            statistics_path=path,
            file_size_in_bytes=10,
            file_footer_size_in_bytes=4,
            blob_metadata=[],
        )
        table.update_statistics().set_statistics(statistics_file).commit()


def test_expiration_cleans_statistics_files(local_expiration_table: Table) -> None:
    # A statistics file of an expired snapshot is kept while the table metadata after the commit still lists its path.
    table = local_expiration_table
    first, second, deleted, current = table.snapshots()
    expired, expired_partition, shared, shared_with_partition = (
        f"{table.location()}/metadata/{name}.stats" for name in ("a", "b", "c", "d")
    )
    _add_statistics(table, first, expired)
    _add_statistics(table, first, expired_partition, partition=True)
    _add_statistics(table, second, shared)
    _add_statistics(table, current, shared)
    _add_statistics(table, deleted, shared_with_partition)
    _add_statistics(table, current, shared_with_partition, partition=True)

    table.maintenance.expire_snapshots().clean_expired_files().by_ids(_ids([first, second, deleted])).commit()

    assert not _exists(expired)
    assert not _exists(expired_partition)
    assert _exists(shared)
    assert _exists(shared_with_partition)


@pytest.mark.parametrize("error_type", [CommitFailedException, CommitStateUnknownException])
def test_expiration_does_not_delete_when_commit_fails(
    local_expiration_table: Table, monkeypatch: pytest.MonkeyPatch, error_type: type[Exception]
) -> None:
    table = local_expiration_table
    expired = table.snapshots()[:-1]
    paths = _snapshot_files(table, expired)
    monkeypatch.setattr("pyiceberg.table.Transaction.commit_transaction", Mock(side_effect=error_type("injected commit failure")))

    with pytest.raises(error_type, match="injected commit failure"):
        table.maintenance.expire_snapshots().clean_expired_files().by_ids(_ids(expired)).commit()

    assert all(_exists(path) for path in paths)


def test_expiration_stays_committed_when_retained_manifest_is_corrupt(
    local_expiration_table: Table, caplog: pytest.LogCaptureFixture
) -> None:
    table = local_expiration_table
    *expired, current = table.snapshots()
    paths = _snapshot_files(table, expired)
    (retained_manifest,) = current.manifests(table.io)
    with table.io.new_output(retained_manifest.manifest_path).create(overwrite=True) as stream:
        stream.write(b"truncated")

    table.maintenance.expire_snapshots().clean_expired_files().by_ids(_ids(expired)).commit()

    assert _ids(table.catalog.load_table(table.name()).snapshots()) == [current.snapshot_id]
    assert all(_exists(path) for path in paths)
    assert "Failed to clean up expired snapshot files" in caplog.text


def test_expiration_cleanup_requires_autocommit(local_expiration_table: Table) -> None:
    with pytest.raises(ValueError, match="autocommit"):
        ExpireSnapshots(Transaction(local_expiration_table)).clean_expired_files().commit()


def test_expiration_cleanup_with_no_selected_snapshots(local_expiration_table: Table, monkeypatch: pytest.MonkeyPatch) -> None:
    _forbid_manifest_list_reads(monkeypatch)
    local_expiration_table.maintenance.expire_snapshots().clean_expired_files().commit()
    assert len(local_expiration_table.snapshots()) == 4


def test_expiration_respects_gc_enabled_in_latest_metadata(local_expiration_table: Table) -> None:
    table = local_expiration_table
    expired = table.snapshots()[:-1]
    paths = _snapshot_files(table, table.snapshots())
    with table.catalog.load_table(table.name()).transaction() as transaction:
        transaction.set_properties({"gc.enabled": "false"})

    with pytest.raises(ValidationException, match="Cannot expire snapshots: GC is disabled"):
        table.maintenance.expire_snapshots().clean_expired_files().by_ids(_ids(expired)).commit()
    assert len(table.catalog.load_table(table.name()).snapshots()) == 4
    assert all(_exists(path) for path in paths)


@pytest.mark.parametrize("change", ["tag", "rollback", "tag_then_refresh"])
def test_expiration_cleanup_rejects_snapshot_referenced_in_latest_metadata(local_expiration_table: Table, change: str) -> None:
    # Without the check, the catalog drops a ref that another writer put on the snapshot, and its files are deleted.
    table = local_expiration_table
    first = table.snapshots()[0]
    paths = _snapshot_files(table, table.snapshots())
    expiration = table.maintenance.expire_snapshots().clean_expired_files().by_ids(_ids(table.snapshots()[:-1]))
    other_writer = table.catalog.load_table(table.name())
    if change == "rollback":
        other_writer.manage_snapshots().rollback_to_snapshot(first.snapshot_id).commit()
    else:
        other_writer.manage_snapshots().create_tag(first.snapshot_id, "keep").commit()
    if change == "tag_then_refresh":
        table.refresh()

    with pytest.raises(ValueError, match=rf"references in the latest table metadata: \[{first.snapshot_id}\]"):
        expiration.commit()

    assert len(table.catalog.load_table(table.name()).snapshots()) == 4
    assert all(_exists(path) for path in paths)


def test_expiration_cleanup_fails_when_ref_moves_after_reload(
    local_expiration_table: Table, monkeypatch: pytest.MonkeyPatch
) -> None:
    table = local_expiration_table
    first, retained, _, current = table.snapshots()
    table.manage_snapshots().create_tag(current.snapshot_id, "other").create_tag(retained.snapshot_id, "keep").commit()
    paths = _snapshot_files(table, table.snapshots())

    def move_tag(other_writer: Table) -> None:
        other_writer.manage_snapshots().remove_tag("keep").commit()
        other_writer.manage_snapshots().create_tag(first.snapshot_id, "keep").commit()

    _run_after_next_load(table, monkeypatch, move_tag)
    with pytest.raises(CommitFailedException, match="keep has changed"):
        table.maintenance.expire_snapshots().clean_expired_files().by_id(first.snapshot_id).commit()

    assert len(table.catalog.load_table(table.name()).snapshots()) == 4
    assert all(_exists(path) for path in paths)


def test_expiration_cleanup_allows_concurrent_append_to_main(
    local_expiration_table: Table, monkeypatch: pytest.MonkeyPatch
) -> None:
    table = local_expiration_table
    expired = table.snapshots()[:-1]
    _run_after_next_load(table, monkeypatch, lambda other_writer: other_writer.append(pa.table({"x": [4]})))

    table.maintenance.expire_snapshots().clean_expired_files().by_ids(_ids(expired)).commit()

    assert len(table.snapshots()) == 2
    assert sorted(table.scan().to_arrow().column("x").to_pylist()) == [3, 4]


def test_expiration_keeps_files_of_concurrently_committed_snapshots(local_expiration_table: Table) -> None:
    # The files to keep come from the metadata the commit returned, including snapshots and refs other writers committed.
    table = local_expiration_table
    *expired, _ = table.snapshots()
    (entry,) = [entry for manifest in expired[0].manifests(table.io) for entry in manifest.fetch_manifest_entry(table.io)]
    with (
        table.catalog.load_table(table.name()).transaction() as transaction,
        transaction.update_snapshot().fast_append() as append,
    ):
        append.append_data_file(entry.data_file)
    other_writer = table.catalog.load_table(table.name())
    other_writer.manage_snapshots().create_tag(other_writer.snapshots()[-1].snapshot_id, "other").commit()

    table.maintenance.expire_snapshots().clean_expired_files().by_ids(_ids(expired)).commit()

    assert _exists(entry.data_file.file_path)
    assert sorted(table.scan().to_arrow().column("x").to_pylist()) == [1, 3]


def _encrypted_expiration_table(
    table: Table, monkeypatch: pytest.MonkeyPatch
) -> tuple[Table, MemoryKeyManagementClient, Snapshot]:
    pre_snapshots = list(table.snapshots())
    pre_metadata_dict = table.metadata.model_dump(by_alias=True)
    table.append(pa.table({"x": [4]}))
    concurrent_snapshot = table.snapshots()[-1]

    kms = MemoryKeyManagementClient()
    kms.add_master_key("master-1")
    encryption_manager = EncryptionManager(kms, "master-1")

    def encrypt_snapshot(snapshot: Snapshot) -> Snapshot:
        manifest_list_path = Path(url2pathname(urlparse(snapshot.manifest_list).path))
        key_metadata = encryption_manager.generate_key_metadata()
        encrypted = _encrypt_ags1(manifest_list_path.read_bytes(), key_metadata)
        manifest_list_path.write_bytes(encrypted)
        key_id = encryption_manager.encrypt_manifest_list_key_metadata(replace(key_metadata, file_length=len(encrypted)))
        return snapshot.model_copy(update={"key_id": key_id})

    encrypted_snapshots = [encrypt_snapshot(snapshot) for snapshot in pre_snapshots]
    pre_keys = list(encryption_manager.encryption_keys)
    encrypted_concurrent = encrypt_snapshot(concurrent_snapshot)
    concurrent_key = next(k for k in encryption_manager.encryption_keys if k.key_id == encrypted_concurrent.key_id)

    pre_metadata_dict["format-version"] = 3
    pre_metadata_dict["next-row-id"] = 0
    pre_metadata_dict["properties"] = {**table.metadata.properties, "encryption.key-id": "master-1"}
    table.metadata = TableMetadataV3(**pre_metadata_dict).model_copy(
        update={"snapshots": encrypted_snapshots, "encryption_keys": pre_keys}
    )

    # Stub load/commit like a REST catalog that drops expired snapshot keys
    # and includes a concurrently committed encrypted snapshot with a new key.
    monkeypatch.setattr(table.catalog, "load_table", lambda _: table)

    def commit_table(
        _table: Table, requirements: tuple[TableRequirement, ...], updates: tuple[TableUpdate, ...]
    ) -> CommitTableResponse:
        for requirement in requirements:
            requirement.validate(table.metadata)
        updated = update_table_metadata(table.metadata, updates)
        kept_key_ids = {s.key_id for s in updated.snapshots}
        keys = [
            *(k for k in updated.encryption_keys if k.key_id in kept_key_ids or k.encrypted_by_id == "master-1"),
            concurrent_key,
        ]
        return CommitTableResponse(
            metadata=updated.model_copy(
                update={
                    "last_sequence_number": encrypted_concurrent.sequence_number,
                    "snapshots": [*updated.snapshots, encrypted_concurrent],
                    "current_snapshot_id": encrypted_concurrent.snapshot_id,
                    "refs": {
                        **updated.refs,
                        "main": updated.refs["main"].model_copy(update={"snapshot_id": encrypted_concurrent.snapshot_id}),
                    },
                    "encryption_keys": keys,
                }
            ),
            metadata_location=table.metadata_location,
        )

    monkeypatch.setattr(table.catalog, "commit_table", commit_table)
    return table, kms, encrypted_concurrent


def test_expiration_cleans_encrypted_table(local_expiration_table: Table, monkeypatch: pytest.MonkeyPatch) -> None:
    # Matches purge_table: missing KMS fails before changing metadata; cleanup decrypts expired and retained manifest lists.
    table, kms, concurrent = _encrypted_expiration_table(local_expiration_table, monkeypatch)
    *expired, current = table.snapshots()

    with pytest.raises(ValueError, match="no key management client was provided"):
        table.maintenance.expire_snapshots().clean_expired_files().by_ids(_ids(expired)).commit()
    assert len(table.snapshots()) == 4
    assert all(_exists(snapshot.manifest_list) for snapshot in table.snapshots())

    table._kms_client = kms
    expired_paths = _snapshot_files(table, expired) - _snapshot_files(table, [current])
    retained_paths = _snapshot_files(table, [current])
    assert expired_paths

    table.maintenance.expire_snapshots().clean_expired_files().by_ids(_ids(expired)).commit()

    assert _ids(table.snapshots()) == [current.snapshot_id, concurrent.snapshot_id]
    assert not any(_exists(path) for path in expired_paths)
    assert all(_exists(path) for path in retained_paths | _snapshot_files(table, [concurrent]))
    assert sorted(table.scan().to_arrow().column("x").to_pylist()) == [3, 4]


def test_expiration_skips_cleanup_when_gc_disabled_after_reload(
    local_expiration_table: Table, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    table = local_expiration_table
    *expired, current = table.snapshots()
    paths = _snapshot_files(table, table.snapshots())
    _forbid_manifest_list_reads(monkeypatch)

    def disable_gc(other_writer: Table) -> None:
        with other_writer.transaction() as transaction:
            transaction.set_properties({"gc.enabled": "false"})

    _run_after_next_load(table, monkeypatch, disable_gc)
    table.maintenance.expire_snapshots().clean_expired_files().by_ids(_ids(expired)).commit()

    assert _ids(table.snapshots()) == [current.snapshot_id]
    assert all(_exists(path) for path in paths)
    assert "gc.enabled is false" in caplog.text


def test_expiration_cleanup_uses_latest_metadata_for_stats_and_expired_snapshots(local_expiration_table: Table) -> None:
    table = local_expiration_table
    first, second, deleted, current = table.snapshots()
    second_only_paths = _snapshot_files(table, [second, deleted]) - _snapshot_files(table, [current])
    current_paths = _snapshot_files(table, [current])
    late_stats = f"{table.location()}/metadata/late.stats"
    late_partition_stats = f"{table.location()}/metadata/late-partition.stats"

    other_writer = table.catalog.load_table(table.name())
    _add_statistics(other_writer, second, late_stats)
    _add_statistics(other_writer, second, late_partition_stats, partition=True)
    other_writer.maintenance.expire_snapshots().clean_expired_files().by_id(first.snapshot_id).commit()
    assert not _exists(first.manifest_list)

    table.maintenance.expire_snapshots().clean_expired_files().by_ids(_ids([first, second, deleted])).commit()

    assert _ids(table.snapshots()) == [current.snapshot_id]
    assert not _exists(late_stats)
    assert not _exists(late_partition_stats)
    assert not any(_exists(path) for path in second_only_paths)
    assert all(_exists(path) for path in current_paths)


def test_expiration_cleanup_rejects_latest_encrypted_metadata_without_kms(
    local_expiration_table: Table, monkeypatch: pytest.MonkeyPatch
) -> None:
    table = local_expiration_table
    first = table.snapshots()[0]
    paths = _snapshot_files(table, table.snapshots())
    encrypted_metadata = TableMetadataV3(
        **{
            **table.metadata.model_dump(by_alias=True),
            "format-version": 3,
            "next-row-id": 0,
            "properties": {**table.metadata.properties, "encryption.key-id": "master-1"},
        }
    )
    monkeypatch.setattr(table.catalog, "load_table", lambda _: Mock(metadata=encrypted_metadata))

    with pytest.raises(ValueError, match="no key management client was provided"):
        table.maintenance.expire_snapshots().clean_expired_files().by_id(first.snapshot_id).commit()

    assert len(table.snapshots()) == 4
    assert all(_exists(path) for path in paths)


def test_expiration_keeps_shared_manifest_list(local_expiration_table: Table, monkeypatch: pytest.MonkeyPatch) -> None:
    table = local_expiration_table
    first, second, deleted, current = table.snapshots()
    original_commit = table.catalog.commit_table

    def commit_with_shared_manifest_list(
        target: Table, requirements: tuple[TableRequirement, ...], updates: tuple[TableUpdate, ...]
    ) -> CommitTableResponse:
        response = original_commit(target, requirements, updates)
        shared_snapshot = current.model_copy(
            update={"snapshot_id": current.snapshot_id + 1, "manifest_list": first.manifest_list}
        )
        return response.model_copy(
            update={
                "metadata": response.metadata.model_copy(update={"snapshots": [*response.metadata.snapshots, shared_snapshot]})
            }
        )

    monkeypatch.setattr(table.catalog, "commit_table", commit_with_shared_manifest_list)
    table.maintenance.expire_snapshots().clean_expired_files().by_ids(_ids([first, second, deleted])).commit()

    assert _exists(first.manifest_list)
    assert not _exists(second.manifest_list)
    assert not _exists(deleted.manifest_list)
