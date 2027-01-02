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
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pydantic import TypeAdapter, ValidationError
from requests_mock import Mocker

from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.catalog.rest.scan_planning import (
    CountMap,
    FetchScanTasksRequest,
    PlanCancelled,
    PlanCompleted,
    PlanningResponse,
    PlanSubmitted,
    PlanTableScanRequest,
    RESTContentFile,
    RESTDataFile,
    RESTDeleteFile,
    RESTEqualityDeleteFile,
    RESTFileScanTask,
    RESTPositionDeleteFile,
    ScanTasks,
    StorageCredential,
    ValueMap,
)
from pyiceberg.exceptions import ServerError
from pyiceberg.expressions import AlwaysTrue, EqualTo, Reference
from pyiceberg.io.pyarrow import schema_to_pyarrow
from pyiceberg.manifest import FileFormat
from pyiceberg.table import FileScanTask
from pyiceberg.typedef import Record

TEST_URI = "https://iceberg-test-catalog/"


@pytest.fixture
def rest_scan_catalog(requests_mock: Mocker) -> RestCatalog:
    requests_mock.get(
        f"{TEST_URI}v1/config",
        json={
            "defaults": {"scan-planning-mode": "server"},
            "overrides": {},
            "endpoints": [
                "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
                "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan",
                "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan/{plan-id}",
                "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan/{plan-id}",
                "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/tasks",
            ],
        },
        status_code=200,
    )

    return RestCatalog(
        "test",
        uri=TEST_URI,
        **{"scan-planning-mode": "server"},
    )


@pytest.fixture
def rest_client_planning_catalog(requests_mock: Mocker) -> RestCatalog:
    """A catalog that advertises the plan endpoints but leaves the mode at the client-side default."""
    requests_mock.get(
        f"{TEST_URI}v1/config",
        json={
            "defaults": {},
            "overrides": {},
            "endpoints": [
                "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
                "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan",
                "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan/{plan-id}",
                "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan/{plan-id}",
                "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/tasks",
            ],
        },
        status_code=200,
    )

    return RestCatalog("test", uri=TEST_URI)


def _rest_data_file(
    *,
    file_path: str = "s3://bucket/table/data/file.parquet",
    file_format: str = "parquet",
    file_size_in_bytes: int = 1024,
    record_count: int = 100,
) -> dict[str, Any]:
    return {
        "spec-id": 0,
        "content": "data",
        "file-path": file_path,
        "file-format": file_format,
        "file-size-in-bytes": file_size_in_bytes,
        "record-count": record_count,
    }


def _rest_position_delete_file(
    *,
    file_path: str = "s3://bucket/table/delete.parquet",
    file_format: str = "parquet",
    file_size_in_bytes: int = 256,
    record_count: int = 5,
    content_offset: int = 100,
    content_size_in_bytes: int = 200,
) -> dict[str, Any]:
    return {
        "spec-id": 0,
        "content": "position-deletes",
        "file-path": file_path,
        "file-format": file_format,
        "file-size-in-bytes": file_size_in_bytes,
        "record-count": record_count,
        "content-offset": content_offset,
        "content-size-in-bytes": content_size_in_bytes,
    }


def _rest_equality_delete_file(
    *,
    file_path: str = "s3://bucket/table/eq-delete.parquet",
    equality_ids: list[int],
    file_format: str = "parquet",
    file_size_in_bytes: int = 256,
    record_count: int = 5,
) -> dict[str, Any]:
    return {
        "spec-id": 0,
        "content": "equality-deletes",
        "file-path": file_path,
        "file-format": file_format,
        "file-size-in-bytes": file_size_in_bytes,
        "record-count": record_count,
        "equality-ids": equality_ids,
    }


def test_count_map_valid() -> None:
    cm = CountMap(keys=[1, 2, 3], values=[100, 200, 300])
    assert cm.to_dict() == {1: 100, 2: 200, 3: 300}


def test_count_map_empty() -> None:
    cm = CountMap()
    assert cm.to_dict() == {}


def test_count_map_length_mismatch() -> None:
    with pytest.raises(ValidationError) as exc_info:
        CountMap(keys=[1, 2, 3], values=[100, 200])
    assert "must have same length" in str(exc_info.value)


def test_value_map_mixed_types() -> None:
    vm = ValueMap(keys=[1, 2, 3], values=[True, 42, "val"])
    assert vm.to_dict() == {1: True, 2: 42, 3: "val"}


def test_data_file_parsing() -> None:
    data_file = _rest_data_file(file_path="s3://bucket/table/file.parquet")
    df = RESTDataFile.model_validate(data_file)
    assert df.content == "data"
    assert df.file_path == "s3://bucket/table/file.parquet"
    assert df.file_format == FileFormat.PARQUET


def test_data_file_with_stats() -> None:
    data_file = _rest_data_file()

    data_file_with_stats = {
        **data_file,
        "column-sizes": {"keys": [1, 2], "values": [500, 524]},
        "value-counts": {"keys": [1, 2], "values": [100, 100]},
    }
    df = RESTDataFile.model_validate(data_file_with_stats)
    assert df.column_sizes is not None
    assert df.column_sizes.to_dict() == {1: 500, 2: 524}


def test_position_delete_file() -> None:
    delete_file = _rest_position_delete_file(file_path="s3://bucket/table/delete.puffin", file_format="puffin")
    pdf = RESTPositionDeleteFile.model_validate(delete_file)
    assert pdf.content == "position-deletes"
    assert pdf.content_offset == 100
    assert pdf.content_size_in_bytes == 200


def test_equality_delete_file() -> None:
    delete_file = _rest_equality_delete_file(equality_ids=[1, 2])
    equality_delete = RESTEqualityDeleteFile.model_validate(delete_file)
    assert equality_delete.content == "equality-deletes"
    assert equality_delete.equality_ids == [1, 2]


def test_file_format_case_insensitive() -> None:
    for fmt in ["parquet", "PARQUET", "Parquet"]:
        data_file = _rest_data_file(file_format=fmt)
        df = RESTDataFile.model_validate(data_file)
        assert df.file_format == FileFormat.PARQUET


@pytest.mark.parametrize(
    "format_str,expected",
    [
        ("parquet", FileFormat.PARQUET),
        ("avro", FileFormat.AVRO),
        ("orc", FileFormat.ORC),
    ],
)
def test_file_formats(format_str: str, expected: FileFormat) -> None:
    data_file = _rest_data_file(file_format=format_str)
    df = RESTDataFile.model_validate(data_file)
    assert df.file_format == expected


def test_delete_file_discriminator_position() -> None:
    delete_file = _rest_position_delete_file()
    result = TypeAdapter(RESTDeleteFile).validate_python(delete_file)
    assert isinstance(result, RESTPositionDeleteFile)


def test_delete_file_discriminator_equality() -> None:
    delete_file = _rest_equality_delete_file(equality_ids=[1, 2])
    result = TypeAdapter(RESTDeleteFile).validate_python(delete_file)
    assert isinstance(result, RESTEqualityDeleteFile)


def test_basic_scan_task() -> None:
    data_file = _rest_data_file(file_path="s3://bucket/table/file.parquet")

    data = {"data-file": data_file}
    task = RESTFileScanTask.model_validate(data)
    assert task.data_file.file_path == "s3://bucket/table/file.parquet"
    assert task.delete_file_references == []
    assert task.residual_filter is None


def test_scan_task_with_delete_references() -> None:
    data_file = _rest_data_file()
    data = {
        "data-file": data_file,
        "delete-file-references": [0, 1, 2],
    }
    task = RESTFileScanTask.model_validate(data)
    assert task.delete_file_references == [0, 1, 2]


def test_scan_task_with_residual_filter_true() -> None:
    data_file = _rest_data_file()
    data = {
        "data-file": data_file,
        "residual-filter": True,
    }
    task = RESTFileScanTask.model_validate(data)
    assert isinstance(task.residual_filter, AlwaysTrue)


def test_empty_scan_tasks() -> None:
    data: dict[str, Any] = {
        "delete-files": [],
        "file-scan-tasks": [],
        "plan-tasks": [],
    }
    scan_tasks = ScanTasks.model_validate(data)
    assert len(scan_tasks.file_scan_tasks) == 0
    assert len(scan_tasks.delete_files) == 0
    assert len(scan_tasks.plan_tasks) == 0


def test_scan_tasks_with_files() -> None:
    data_file = _rest_data_file(file_path="s3://bucket/table/data.parquet")
    delete_file = _rest_position_delete_file()
    data = {
        "delete-files": [delete_file],
        "file-scan-tasks": [
            {
                "data-file": data_file,
                "delete-file-references": [0],
            }
        ],
        "plan-tasks": ["token-1", "token-2"],
    }
    scan_tasks = ScanTasks.model_validate(data)
    assert len(scan_tasks.delete_files) == 1
    assert len(scan_tasks.file_scan_tasks) == 1
    assert len(scan_tasks.plan_tasks) == 2


def test_invalid_delete_file_reference() -> None:
    data_file = _rest_data_file(file_path="s3://bucket/table/data.parquet")
    data = {
        "delete-files": [],
        "file-scan-tasks": [
            {
                "data-file": data_file,
                "delete-file-references": [0],
            }
        ],
        "plan-tasks": [],
    }
    with pytest.raises(ValidationError) as exc_info:
        ScanTasks.model_validate(data)
    assert "Invalid delete file reference" in str(exc_info.value)


def test_delete_files_require_file_scan_tasks() -> None:
    delete_file = _rest_position_delete_file()
    data = {
        "delete-files": [delete_file],
        "file-scan-tasks": [],
        "plan-tasks": [],
    }
    with pytest.raises(ValidationError) as exc_info:
        ScanTasks.model_validate(data)
    assert "deleteFiles should only be returned with fileScanTasks" in str(exc_info.value)


def test_minimal_request() -> None:
    request = PlanTableScanRequest()
    dumped = request.model_dump(by_alias=True, exclude_none=True)
    assert dumped == {"case-sensitive": True, "use-snapshot-schema": False}


def test_request_with_snapshot_id() -> None:
    request = PlanTableScanRequest(snapshot_id=12345)
    dumped = request.model_dump(by_alias=True, exclude_none=True)
    assert dumped["snapshot-id"] == 12345


def test_request_with_select_and_filter() -> None:
    request = PlanTableScanRequest(
        select=["id", "name"],
        filter=EqualTo(Reference("id"), 42),
    )
    dumped = request.model_dump(by_alias=True, exclude_none=True)
    assert dumped["select"] == ["id", "name"]
    assert "filter" in dumped


def test_incremental_scan_request() -> None:
    request = PlanTableScanRequest(
        start_snapshot_id=100,
        end_snapshot_id=200,
    )
    dumped = request.model_dump(by_alias=True, exclude_none=True)
    assert dumped["start-snapshot-id"] == 100
    assert dumped["end-snapshot-id"] == 200


def test_start_snapshot_requires_end_snapshot() -> None:
    with pytest.raises(ValidationError) as exc_info:
        PlanTableScanRequest(start_snapshot_id=100)
    assert "end-snapshot-id is required" in str(exc_info.value)


def test_snapshot_id_conflicts_with_start_snapshot() -> None:
    with pytest.raises(ValidationError) as exc_info:
        PlanTableScanRequest(snapshot_id=50, start_snapshot_id=100, end_snapshot_id=200)
    assert "Cannot specify both" in str(exc_info.value)


def test_end_snapshot_requires_start_snapshot() -> None:
    for end_snapshot_id in (0, 200):
        with pytest.raises(ValidationError, match="start-snapshot-id is required"):
            PlanTableScanRequest(end_snapshot_id=end_snapshot_id)
    with pytest.raises(ValidationError, match="start-snapshot-id is required"):
        PlanTableScanRequest.model_validate_json('{"end-snapshot-id": 200}')


def test_snapshot_id_conflicts_with_end_snapshot() -> None:
    for kwargs in (
        {"snapshot_id": 50, "end_snapshot_id": 200},
        {"snapshot_id": 0, "end_snapshot_id": 200},
        {"snapshot_id": 50, "start_snapshot_id": 100},
    ):
        with pytest.raises(ValidationError, match="Cannot specify both"):
            PlanTableScanRequest(**kwargs)
    with pytest.raises(ValidationError, match="Cannot specify both"):
        PlanTableScanRequest.model_validate_json('{"snapshot-id": 50, "end-snapshot-id": 200}')


def test_min_rows_requested_validation() -> None:
    assert PlanTableScanRequest(snapshot_id=0, min_rows_requested=0).model_dump(by_alias=True, exclude_none=True) == {
        "snapshot-id": 0,
        "case-sensitive": True,
        "use-snapshot-schema": False,
        "min-rows-requested": 0,
    }
    with pytest.raises(ValidationError, match="min-rows-requested must not be negative"):
        PlanTableScanRequest(min_rows_requested=-1)
    with pytest.raises(ValidationError, match="min-rows-requested must not be negative"):
        PlanTableScanRequest.model_validate_json('{"min-rows-requested": -1}')


def test_fetch_scan_tasks_request() -> None:
    request = FetchScanTasksRequest(plan_task="token-abc-123")
    dumped = request.model_dump(by_alias=True)
    assert dumped == {"plan-task": "token-abc-123"}


def test_completed_response() -> None:
    data = {
        "status": "completed",
        "plan-id": "plan-123",
        "delete-files": [],
        "file-scan-tasks": [],
        "plan-tasks": [],
    }
    result = TypeAdapter(PlanningResponse).validate_python(data)
    assert isinstance(result, PlanCompleted)
    assert result.plan_id == "plan-123"


def test_completed_response_without_plan_id() -> None:
    data = {
        "status": "completed",
        "delete-files": [],
        "file-scan-tasks": [],
        "plan-tasks": [],
    }
    result = TypeAdapter(PlanningResponse).validate_python(data)
    assert isinstance(result, PlanCompleted)
    assert result.plan_id is None


def test_completed_response_with_credentials() -> None:
    data = {
        "status": "completed",
        "delete-files": [],
        "file-scan-tasks": [],
        "plan-tasks": [],
        "storage-credentials": [
            {"prefix": "s3://bucket/", "config": {}},
        ],
    }
    result = TypeAdapter(PlanningResponse).validate_python(data)
    assert isinstance(result, PlanCompleted)
    assert len(result.storage_credentials) == 1


def test_completed_response_with_null_fields() -> None:
    # Like Java, an explicit null reads as an empty list
    data = {
        "status": "completed",
        "delete-files": None,
        "file-scan-tasks": [{"data-file": _rest_data_file(), "delete-file-references": None}],
        "plan-tasks": None,
        "storage-credentials": None,
    }
    result = TypeAdapter(PlanningResponse).validate_python(data)
    assert isinstance(result, PlanCompleted)
    assert result.delete_files == []
    assert result.file_scan_tasks[0].delete_file_references == []
    assert result.plan_tasks == []
    assert result.storage_credentials == []


def test_submitted_response() -> None:
    data = {
        "status": "submitted",
        "plan-id": "drus-plan",
    }
    result = TypeAdapter(PlanningResponse).validate_python(data)
    assert isinstance(result, PlanSubmitted)
    assert result.plan_id == "drus-plan"


def test_submitted_response_without_plan_id() -> None:
    data = {"status": "submitted"}
    result = TypeAdapter(PlanningResponse).validate_python(data)
    assert isinstance(result, PlanSubmitted)


def test_cancelled_response() -> None:
    data = {"status": "cancelled"}
    result = TypeAdapter(PlanningResponse).validate_python(data)
    assert isinstance(result, PlanCancelled)


def test_plan_scan_completed_single_batch(rest_scan_catalog: RestCatalog, requests_mock: Mocker) -> None:
    file_one = _rest_data_file(file_path="s3://bucket/tbl/data/file1.parquet")

    requests_mock.post(
        f"{TEST_URI}v1/namespaces/db/tables/tbl/plan",
        json={
            "status": "completed",
            "plan-id": "plan-123",
            "delete-files": [],
            "file-scan-tasks": [{"data-file": file_one}],
            "plan-tasks": [],
        },
        status_code=200,
    )

    request = PlanTableScanRequest()
    tasks = rest_scan_catalog.plan_scan(("db", "tbl"), request)

    assert len(tasks) == 1
    assert tasks[0].file.file_path == "s3://bucket/tbl/data/file1.parquet"
    assert tasks[0].residual == AlwaysTrue()


def test_plan_scan_with_pagination(rest_scan_catalog: RestCatalog, requests_mock: Mocker) -> None:
    file_one = _rest_data_file(file_path="s3://bucket/tbl/data/file1.parquet")
    file_two = _rest_data_file(file_path="s3://bucket/tbl/data/file2.parquet")

    requests_mock.post(
        f"{TEST_URI}v1/namespaces/db/tables/tbl/plan",
        json={
            "status": "completed",
            "plan-id": "plan-123",
            "delete-files": [],
            "file-scan-tasks": [{"data-file": file_one, "residual-filter": True}],
            "plan-tasks": ["token-batch-2"],
        },
        status_code=200,
    )

    requests_mock.post(
        f"{TEST_URI}v1/namespaces/db/tables/tbl/tasks",
        json={
            "delete-files": [],
            "file-scan-tasks": [{"data-file": file_two}],
            "plan-tasks": [],
        },
        status_code=200,
    )

    requests_mock.delete(f"{TEST_URI}v1/namespaces/db/tables/tbl/plan/plan-123", status_code=204)

    row_filter = EqualTo("x", 1)
    request = PlanTableScanRequest(filter=row_filter)

    tasks = rest_scan_catalog.plan_scan(("db", "tbl"), request)

    assert len(tasks) == 2
    assert tasks[0].file.file_path == "s3://bucket/tbl/data/file1.parquet"
    assert tasks[1].file.file_path == "s3://bucket/tbl/data/file2.parquet"
    assert tasks[0].residual == AlwaysTrue()
    assert tasks[1].residual == row_filter
    # The client cancels the plan once, after it fetches the last plan task.
    assert [(r.method, r.path) for r in requests_mock.request_history if r.path != "/v1/config"] == [
        ("POST", "/v1/namespaces/db/tables/tbl/plan"),
        ("POST", "/v1/namespaces/db/tables/tbl/tasks"),
        ("DELETE", "/v1/namespaces/db/tables/tbl/plan/plan-123"),
    ]


def test_plan_scan_with_delete_files(rest_scan_catalog: RestCatalog, requests_mock: Mocker) -> None:
    file_one = _rest_data_file(file_path="s3://bucket/tbl/data/file1.parquet")
    delete_file = _rest_position_delete_file()
    requests_mock.post(
        f"{TEST_URI}v1/namespaces/db/tables/tbl/plan",
        json={
            "status": "completed",
            "plan-id": "plan-123",
            "delete-files": [delete_file],
            "file-scan-tasks": [
                {
                    "data-file": file_one,
                    "delete-file-references": [0],
                }
            ],
            "plan-tasks": [],
        },
        status_code=200,
    )

    request = PlanTableScanRequest()
    tasks = rest_scan_catalog.plan_scan(("db", "tbl"), request)

    assert len(tasks) == 1
    assert tasks[0].file.file_path == "s3://bucket/tbl/data/file1.parquet"
    assert len(tasks[0].delete_files) == 1


@pytest.mark.parametrize("include_referenced_data_file", [True, False])
def test_plan_scan_with_shared_dv_file(
    rest_scan_catalog: RestCatalog, requests_mock: Mocker, include_referenced_data_file: bool
) -> None:
    data_files = [_rest_data_file(file_path=f"s3://bucket/data-{index}.parquet") for index in range(2)]
    delete_files = [
        {
            **_rest_position_delete_file(
                file_path="s3://bucket/deletes.bin", file_format="puffin", file_size_in_bytes=400, content_offset=offset
            ),
            **({"referenced-data-file": data_file["file-path"]} if include_referenced_data_file else {}),
        }
        for data_file, offset in zip(data_files, [0, 200], strict=True)
    ]
    requests_mock.post(
        f"{TEST_URI}v1/namespaces/db/tables/tbl/plan",
        json={
            "status": "completed",
            "delete-files": delete_files,
            "file-scan-tasks": [
                {"data-file": data_file, "delete-file-references": [index, index]} for index, data_file in enumerate(data_files)
            ],
        },
    )

    tasks = rest_scan_catalog.plan_scan(("db", "tbl"), PlanTableScanRequest())

    assert len(tasks) == 2
    assert all(len(task.delete_files) == 1 for task in tasks)
    deletes = [dv for task in tasks for dv in task.delete_files]
    assert len(deletes) == 2
    assert {(dv.referenced_data_file, dv.content_offset, dv.content_size_in_bytes) for dv in deletes} == {
        ("s3://bucket/data-0.parquet", 0, 200),
        ("s3://bucket/data-1.parquet", 200, 200),
    }


@pytest.mark.parametrize("first_row_id", [1000, None])
def test_rest_task_preserves_first_row_id(first_row_id: int | None) -> None:
    rest_data_file = {**_rest_data_file(), **({"first-row-id": first_row_id} if first_row_id is not None else {})}
    task = FileScanTask.from_rest_response(RESTFileScanTask.model_validate({"data-file": rest_data_file}), [])

    assert task.file.first_row_id == first_row_id


@pytest.mark.parametrize("missing_field", ["content-offset", "content-size-in-bytes"])
@pytest.mark.parametrize("include_referenced_data_file", [True, False])
def test_rest_task_preserves_partial_dv_reference(missing_field: str, include_referenced_data_file: bool) -> None:
    fields = {
        **_rest_position_delete_file(file_format="puffin", content_offset=0),
        **({"referenced-data-file": "s3://bucket/data.parquet"} if include_referenced_data_file else {}),
    }
    fields.pop(missing_field)
    task = FileScanTask.from_rest_response(
        RESTFileScanTask.model_validate(
            {"data-file": _rest_data_file(file_path="s3://bucket/data.parquet"), "delete-file-references": [0]}
        ),
        [RESTPositionDeleteFile.model_validate(fields)],
    )
    dv = next(iter(task.delete_files))

    assert dv.referenced_data_file == "s3://bucket/data.parquet"
    assert dv.content_offset == fields.get("content-offset")
    assert dv.content_size_in_bytes == fields.get("content-size-in-bytes")


@pytest.mark.parametrize("file_format", ["puffin", "parquet"])
def test_rest_task_preserves_whole_delete_file_reference(file_format: str) -> None:
    fields = _rest_position_delete_file(file_format=file_format)
    fields.pop("content-offset")
    fields.pop("content-size-in-bytes")
    task = FileScanTask.from_rest_response(
        RESTFileScanTask.model_validate({"data-file": _rest_data_file(), "delete-file-references": [0]}),
        [RESTPositionDeleteFile.model_validate(fields)],
    )
    dv = next(iter(task.delete_files))

    assert dv.referenced_data_file is None
    assert dv.content_offset is None
    assert dv.content_size_in_bytes is None


def test_plan_files_preserves_hex_bounds_and_key_metadata(
    rest_scan_catalog: RestCatalog, requests_mock: Mocker, example_table_metadata_v2: dict[str, Any]
) -> None:
    _mock_load_table(requests_mock, example_table_metadata_v2, {})
    uuid_hex = "00112233445566778899AABBCCDDEEFF"
    key_metadata_bytes = b"secret-encryption-key-data"
    delete_key_metadata_bytes = b"delete-encryption-key-data"

    rest_data_file = {
        **_rest_data_file(),
        "lower-bounds": {"keys": [1, 2], "values": ["01000000", uuid_hex]},
        "upper-bounds": {"keys": [1, 2], "values": ["02000000", uuid_hex]},
        "key-metadata": key_metadata_bytes.hex().upper(),
    }
    rest_delete_file = {
        "spec-id": 0,
        "content": "position-deletes",
        "file-path": "s3://bucket/tbl/deletes.parquet",
        "file-format": "parquet",
        "file-size-in-bytes": 1,
        "record-count": 1,
        "key-metadata": delete_key_metadata_bytes.hex().upper(),
    }

    requests_mock.post(
        f"{TEST_URI}v1/namespaces/db/tables/tbl/plan",
        json={
            "status": "completed",
            "plan-id": "plan-123",
            "delete-files": [rest_delete_file],
            "file-scan-tasks": [{"data-file": rest_data_file, "delete-file-references": [0]}],
            "plan-tasks": [],
        },
        status_code=200,
    )

    table = rest_scan_catalog.load_table(("db", "tbl"))
    tasks = list(table.scan().plan_files())

    assert len(tasks) == 1
    assert tasks[0].file.lower_bounds == {1: b"\x01\x00\x00\x00", 2: bytes.fromhex(uuid_hex)}
    assert tasks[0].file.upper_bounds == {1: b"\x02\x00\x00\x00", 2: bytes.fromhex(uuid_hex)}
    assert tasks[0].file.key_metadata == key_metadata_bytes
    assert [d.key_metadata for d in tasks[0].delete_files] == [delete_key_metadata_bytes]


def test_rest_data_file_model_validate_json_hex_bounds() -> None:
    payload = {
        **_rest_data_file(),
        "lower-bounds": {"keys": [1, 2], "values": ["01000000", "00112233445566778899AABBCCDDEEFF"]},
        "upper-bounds": {"keys": [1, 2], "values": ["02000000", "00112233445566778899AABBCCDDEEFF"]},
    }
    data_file = RESTDataFile.model_validate_json(json.dumps(payload))

    assert data_file.lower_bounds is not None
    assert data_file.upper_bounds is not None
    assert data_file.lower_bounds.to_dict() == {1: "01000000", 2: "00112233445566778899AABBCCDDEEFF"}
    assert data_file.upper_bounds.to_dict() == {1: "02000000", 2: "00112233445566778899AABBCCDDEEFF"}


def test_plan_scan_async_poll_completes(
    rest_scan_catalog: RestCatalog, requests_mock: Mocker, monkeypatch: pytest.MonkeyPatch
) -> None:
    file_one = _rest_data_file(file_path="s3://bucket/tbl/data/file1.parquet")
    monkeypatch.setattr("time.sleep", lambda _s: None)

    requests_mock.post(
        f"{TEST_URI}v1/namespaces/db/tables/tbl/plan",
        json={
            "status": "submitted",
            "plan-id": "plan-456",
        },
        status_code=200,
    )
    requests_mock.get(
        f"{TEST_URI}v1/namespaces/db/tables/tbl/plan/plan-456",
        [
            {"json": {"status": "submitted", "plan-id": "plan-456"}, "status_code": 200},
            {
                "json": {
                    "status": "completed",
                    "plan-id": "plan-456",
                    "delete-files": [],
                    "file-scan-tasks": [{"data-file": file_one}],
                    "plan-tasks": [],
                    "storage-credentials": [
                        {
                            "prefix": "s3://bucket/tbl/data",
                            "config": {
                                "s3.access-key-id": "plan-key",
                                "s3.secret-access-key": "plan-secret",
                            },
                        }
                    ],
                },
                "status_code": 200,
            },
        ],
    )

    request = PlanTableScanRequest()
    result = rest_scan_catalog._plan_scan_result(("db", "tbl"), request)

    assert len(result.tasks) == 1
    assert result.tasks[0].file.file_path == "s3://bucket/tbl/data/file1.parquet"
    assert result.plan_id == "plan-456"
    assert len(result.storage_credentials) == 1
    assert result.storage_credentials[0].config["s3.access-key-id"] == "plan-key"


def test_plan_storage_credentials_keep_scan_io_properties(rest_scan_catalog: RestCatalog) -> None:
    existing_properties = {"s3.endpoint": "https://minio:9000", "s3.access-key-id": "table-key"}
    storage_credentials = [
        StorageCredential(prefix="s3://bucket/tbl/data", config={"s3.access-key-id": "plan-key"}),
    ]

    plan_io = rest_scan_catalog._file_io_from_plan(
        existing_properties,
        storage_credentials,
        "s3://bucket/tbl/data/file1.parquet",
    )

    assert plan_io is not None
    # Plan credentials take precedence, but the load-time IO configuration is retained.
    assert plan_io.properties["s3.access-key-id"] == "plan-key"
    assert plan_io.properties["s3.endpoint"] == "https://minio:9000"


def test_plan_scan_async_timeout(rest_scan_catalog: RestCatalog, requests_mock: Mocker, monkeypatch: pytest.MonkeyPatch) -> None:
    from pyiceberg.exceptions import RemotePlanTimeoutError

    requests_mock.post(
        f"{TEST_URI}v1/namespaces/db/tables/tbl/plan",
        json={"status": "submitted", "plan-id": "plan-timeout"},
        status_code=200,
    )
    requests_mock.get(
        f"{TEST_URI}v1/namespaces/db/tables/tbl/plan/plan-timeout",
        json={"status": "submitted", "plan-id": "plan-timeout"},
        status_code=200,
    )
    requests_mock.delete(
        f"{TEST_URI}v1/namespaces/db/tables/tbl/plan/plan-timeout",
        status_code=204,
    )

    import pyiceberg.catalog.rest as rest_module

    monkeypatch.setitem(rest_scan_catalog.properties, "rest-scan-planning.poll-timeout-ms", "1")
    monkeypatch.setattr(rest_module, "REST_SCAN_PLANNING_POLL_MAX_RETRIES", 0)
    monkeypatch.setattr("time.sleep", lambda _s: None)

    request = PlanTableScanRequest()
    with pytest.raises(RemotePlanTimeoutError, match="plan-timeout"):
        rest_scan_catalog.plan_scan(("db", "tbl"), request)


def test_plan_scan_async_failed(rest_scan_catalog: RestCatalog, requests_mock: Mocker) -> None:
    requests_mock.post(
        f"{TEST_URI}v1/namespaces/db/tables/tbl/plan",
        json={"status": "submitted", "plan-id": "plan-fail"},
        status_code=200,
    )
    requests_mock.get(
        f"{TEST_URI}v1/namespaces/db/tables/tbl/plan/plan-fail",
        json={
            "status": "failed",
            "error": {"message": "planning blew up", "type": "PlanningError", "code": 500},
        },
        status_code=200,
    )
    requests_mock.delete(
        f"{TEST_URI}v1/namespaces/db/tables/tbl/plan/plan-fail",
        status_code=204,
    )

    request = PlanTableScanRequest()
    with pytest.raises(RuntimeError, match="planning blew up"):
        rest_scan_catalog.plan_scan(("db", "tbl"), request)


def test_plan_scan_async_cancelled(rest_scan_catalog: RestCatalog, requests_mock: Mocker) -> None:
    requests_mock.post(
        f"{TEST_URI}v1/namespaces/db/tables/tbl/plan",
        json={"status": "submitted", "plan-id": "plan-cancel"},
        status_code=200,
    )
    requests_mock.get(
        f"{TEST_URI}v1/namespaces/db/tables/tbl/plan/plan-cancel",
        json={"status": "cancelled"},
        status_code=200,
    )

    request = PlanTableScanRequest()
    with pytest.raises(RuntimeError, match="cancelled"):
        rest_scan_catalog.plan_scan(("db", "tbl"), request)


def test_plan_scan_cancels_plan_when_polling_fails(rest_scan_catalog: RestCatalog, requests_mock: Mocker) -> None:
    requests_mock.post(
        f"{TEST_URI}v1/namespaces/db/tables/tbl/plan",
        json={"status": "submitted", "plan-id": "plan-poll"},
        status_code=200,
    )
    requests_mock.get(
        f"{TEST_URI}v1/namespaces/db/tables/tbl/plan/plan-poll",
        json={"error": {"message": "plan store is down", "type": "ServerError", "code": 500}},
        status_code=500,
    )
    cancel_mock = requests_mock.delete(f"{TEST_URI}v1/namespaces/db/tables/tbl/plan/plan-poll", status_code=204)

    with pytest.raises(ServerError, match="plan store is down"):
        rest_scan_catalog.plan_scan(("db", "tbl"), PlanTableScanRequest())
    assert cancel_mock.call_count == 1


def test_plan_scan_cancels_plan_when_fetching_plan_tasks_fails(rest_scan_catalog: RestCatalog, requests_mock: Mocker) -> None:
    requests_mock.post(
        f"{TEST_URI}v1/namespaces/db/tables/tbl/plan",
        json={"status": "submitted", "plan-id": "plan-123"},
        status_code=200,
    )
    # The completed _fetch_planning_result response has no plan-id.
    requests_mock.get(
        f"{TEST_URI}v1/namespaces/db/tables/tbl/plan/plan-123",
        json={
            "status": "completed",
            "delete-files": [],
            "file-scan-tasks": [{"data-file": _rest_data_file()}],
            "plan-tasks": ["token-batch-2"],
        },
        status_code=200,
    )
    requests_mock.post(
        f"{TEST_URI}v1/namespaces/db/tables/tbl/tasks",
        json={"error": {"message": "task store is down", "type": "ServerError", "code": 500}},
        status_code=500,
    )
    cancel_mock = requests_mock.delete(f"{TEST_URI}v1/namespaces/db/tables/tbl/plan/plan-123", status_code=204)

    with pytest.raises(ServerError, match="task store is down"):
        rest_scan_catalog.plan_scan(("db", "tbl"), PlanTableScanRequest())
    assert cancel_mock.call_count == 1


def test_plan_scan_empty_result(rest_scan_catalog: RestCatalog, requests_mock: Mocker) -> None:
    requests_mock.post(
        f"{TEST_URI}v1/namespaces/db/tables/tbl/plan",
        json={
            "status": "completed",
            "plan-id": "plan-123",
            "delete-files": [],
            "file-scan-tasks": [],
            "plan-tasks": [],
        },
        status_code=200,
    )

    request = PlanTableScanRequest()
    tasks = rest_scan_catalog.plan_scan(("db", "tbl"), request)
    assert len(tasks) == 0


def test_plan_scan_cancelled(rest_scan_catalog: RestCatalog, requests_mock: Mocker) -> None:
    requests_mock.post(
        f"{TEST_URI}v1/namespaces/db/tables/tbl/plan",
        json={"status": "cancelled"},
        status_code=200,
    )

    request = PlanTableScanRequest()
    with pytest.raises(RuntimeError, match="Received status: cancelled"):
        rest_scan_catalog.plan_scan(("db", "tbl"), request)


def test_plan_scan_equality_deletes_not_supported(rest_scan_catalog: RestCatalog, requests_mock: Mocker) -> None:
    file_one = _rest_data_file(file_path="s3://bucket/tbl/data/file1.parquet")
    equality_delete = _rest_equality_delete_file(equality_ids=[1, 2])
    requests_mock.post(
        f"{TEST_URI}v1/namespaces/db/tables/tbl/plan",
        json={
            "status": "completed",
            "plan-id": "plan-123",
            "delete-files": [equality_delete],
            "file-scan-tasks": [
                {
                    "data-file": file_one,
                    "delete-file-references": [0],
                }
            ],
            "plan-tasks": [],
        },
        status_code=200,
    )

    request = PlanTableScanRequest()
    with pytest.raises(NotImplementedError, match="PyIceberg does not yet support equality deletes"):
        rest_scan_catalog.plan_scan(("db", "tbl"), request)


def _mock_load_table(requests_mock: Mocker, metadata: dict[str, Any], config: dict[str, str]) -> None:
    requests_mock.get(
        f"{TEST_URI}v1/namespaces/db/tables/tbl",
        json={
            "metadata-location": "s3://bucket/tbl/metadata/00000.metadata.json",
            "metadata": metadata,
            "config": config,
        },
        status_code=200,
    )


def test_scan_uses_server_side_planning_from_load_table_config(
    rest_client_planning_catalog: RestCatalog, requests_mock: Mocker, example_table_metadata_v2: dict[str, Any]
) -> None:
    _mock_load_table(requests_mock, example_table_metadata_v2, {"scan-planning-mode": "server"})
    plan_mock = requests_mock.post(
        f"{TEST_URI}v1/namespaces/db/tables/tbl/plan",
        json={
            "status": "completed",
            "plan-id": "plan-123",
            "delete-files": [],
            "file-scan-tasks": [{"data-file": _rest_data_file(file_path="s3://bucket/tbl/data/file1.parquet")}],
            "plan-tasks": [],
        },
        status_code=200,
    )

    table = rest_client_planning_catalog.load_table(("db", "tbl"))
    scan = table.scan()

    assert scan._should_use_server_side_planning() is True

    tasks = list(scan.plan_files())
    assert [task.file.file_path for task in tasks] == ["s3://bucket/tbl/data/file1.parquet"]
    assert plan_mock.call_count == 1


def test_scan_sends_limit_as_min_rows_requested_without_row_filter(
    rest_scan_catalog: RestCatalog, requests_mock: Mocker, example_table_metadata_v2: dict[str, Any]
) -> None:
    _mock_load_table(requests_mock, example_table_metadata_v2, {})
    plan_mock = requests_mock.post(
        f"{TEST_URI}v1/namespaces/db/tables/tbl/plan",
        json={"status": "completed", "plan-id": "plan-123", "delete-files": [], "file-scan-tasks": [], "plan-tasks": []},
        status_code=200,
    )
    table = rest_scan_catalog.load_table(("db", "tbl"))

    list(table.scan(limit=2).plan_files())
    assert plan_mock.last_request.json()["min-rows-requested"] == 2

    list(table.scan(row_filter="x != 1", limit=2).plan_files())
    assert "min-rows-requested" not in plan_mock.last_request.json()


@pytest.mark.parametrize("paginated", [False, True])
def test_count_applies_scan_filter_when_rest_residual_is_missing(
    rest_scan_catalog: RestCatalog,
    requests_mock: Mocker,
    example_table_metadata_v2: dict[str, Any],
    tmp_path: Path,
    paginated: bool,
) -> None:
    _mock_load_table(requests_mock, example_table_metadata_v2, {})
    table = rest_scan_catalog.load_table(("db", "tbl"))
    data_file = tmp_path / "file.parquet"
    pq.write_table(
        pa.table({"x": [1, 2, 1], "y": [4, 5, 6], "z": [7, 8, 9]}, schema=schema_to_pyarrow(table.schema())), data_file
    )
    file_task = {
        "data-file": _rest_data_file(file_path=str(data_file), file_size_in_bytes=data_file.stat().st_size, record_count=3)
    }

    requests_mock.post(
        f"{TEST_URI}v1/namespaces/db/tables/tbl/plan",
        json={
            "status": "completed",
            "plan-id": "plan-123",
            "delete-files": [],
            "file-scan-tasks": [] if paginated else [file_task],
            "plan-tasks": ["next"] if paginated else [],
        },
    )
    if paginated:
        requests_mock.post(
            f"{TEST_URI}v1/namespaces/db/tables/tbl/tasks",
            json={"delete-files": [], "file-scan-tasks": [file_task], "plan-tasks": []},
        )

    scan = table.scan(row_filter="x != 1")
    assert scan.to_arrow().num_rows == 1
    assert scan.count() == 1


def test_scan_keeps_client_side_planning_without_load_table_config(
    rest_client_planning_catalog: RestCatalog, requests_mock: Mocker, example_table_metadata_v2: dict[str, Any]
) -> None:
    _mock_load_table(requests_mock, example_table_metadata_v2, {})

    table = rest_client_planning_catalog.load_table(("db", "tbl"))

    assert table.scan()._should_use_server_side_planning() is False


def test_scan_load_table_config_overrides_catalog_property(
    rest_scan_catalog: RestCatalog, requests_mock: Mocker, example_table_metadata_v2: dict[str, Any]
) -> None:
    _mock_load_table(requests_mock, example_table_metadata_v2, {"scan-planning-mode": "client"})

    table = rest_scan_catalog.load_table(("db", "tbl"))

    assert table.scan()._should_use_server_side_planning() is False


def test_scan_load_table_override_survives_invalid_catalog_mode(
    requests_mock: Mocker, example_table_metadata_v2: dict[str, Any]
) -> None:
    requests_mock.get(
        f"{TEST_URI}v1/config",
        json={
            "defaults": {},
            "overrides": {},
            "endpoints": [
                "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
                "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan",
                "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan/{plan-id}",
                "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan/{plan-id}",
                "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/tasks",
            ],
        },
        status_code=200,
    )
    catalog = RestCatalog("test", uri=TEST_URI, **{"scan-planning-mode": "servr"})
    _mock_load_table(requests_mock, example_table_metadata_v2, {"scan-planning-mode": "server"})
    plan_mock = requests_mock.post(
        f"{TEST_URI}v1/namespaces/db/tables/tbl/plan",
        json={
            "status": "completed",
            "plan-id": "plan-123",
            "delete-files": [],
            "file-scan-tasks": [{"data-file": _rest_data_file(file_path="s3://bucket/tbl/data/file1.parquet")}],
            "plan-tasks": [],
        },
        status_code=200,
    )

    assert catalog.supports_server_side_planning() is False

    table = catalog.load_table(("db", "tbl"))
    scan = table.scan()
    assert scan._should_use_server_side_planning() is True
    assert [task.file.file_path for task in scan.plan_files()] == ["s3://bucket/tbl/data/file1.parquet"]
    assert plan_mock.call_count == 1


@pytest.mark.parametrize(
    "model,build_data",
    [
        (RESTDataFile, _rest_data_file),
        (RESTPositionDeleteFile, _rest_position_delete_file),
        (RESTEqualityDeleteFile, lambda: _rest_equality_delete_file(equality_ids=[1])),
    ],
    ids=["data", "position-deletes", "equality-deletes"],
)
@pytest.mark.parametrize("partition", [[None], [1, None, "a"]], ids=["all-null", "mixed"])
def test_content_files_with_null_partition_values(
    model: type[RESTContentFile], build_data: Callable[[], dict[str, Any]], partition: list[int | str | None]
) -> None:
    content_file = model.model_validate({**build_data(), "partition": partition})
    assert content_file.partition == partition
    assert content_file.model_dump(by_alias=True)["partition"] == partition


@pytest.mark.parametrize("partition", [[None], [1, None, "a"]])
def test_plan_scan_with_null_partition_values(
    rest_scan_catalog: RestCatalog, requests_mock: Mocker, partition: list[int | str | None]
) -> None:
    requests_mock.post(
        f"{TEST_URI}v1/namespaces/db/tables/tbl/plan",
        json={
            "status": "completed",
            "delete-files": [{**_rest_position_delete_file(), "partition": partition}],
            "file-scan-tasks": [{"data-file": {**_rest_data_file(), "partition": partition}, "delete-file-references": [0]}],
        },
    )

    tasks = rest_scan_catalog.plan_scan(("db", "tbl"), PlanTableScanRequest())

    assert len(tasks) == 1
    assert tasks[0].file.partition == Record(*partition)
    assert len(tasks[0].delete_files) == 1
    assert next(iter(tasks[0].delete_files)).partition == Record(*partition)
