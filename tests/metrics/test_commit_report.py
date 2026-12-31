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

import json
import logging

import pytest

from pyiceberg.metrics import (
    PY_METRICS_REPORTER_IMPL,
    CommitMetricsResult,
    CommitReport,
    CounterResult,
    LoggingMetricsReporter,
    MetricsReport,
    MetricsReporter,
    TimerResult,
    TimeUnit,
    Unit,
    load_metrics_reporter,
)
from pyiceberg.typedef import Properties


class _CustomMetricsReporter(MetricsReporter):
    def __init__(self) -> None:
        self.initialized_with: Properties | None = None
        self.reports: list[MetricsReport] = []
        self.closed = False

    def initialize(self, properties: Properties) -> None:
        self.initialized_with = dict(properties)

    def report(self, report: MetricsReport) -> None:
        self.reports.append(report)

    def close(self) -> None:
        self.closed = True


class _NotAMetricsReporter:
    def __init__(self) -> None:
        raise AssertionError("Non-MetricsReporter classes must not be instantiated")


def test_counter_and_timer_result_serialization() -> None:
    counter = CounterResult(unit=Unit.BYTES, value=1024)
    assert json.loads(counter.model_dump_json()) == {"unit": "bytes", "value": 1024}
    assert CounterResult.model_validate_json('{"unit":"bytes","value":1024}') == counter

    timer = TimerResult(count=1, time_unit=TimeUnit.NANOSECONDS, total_duration=12345)
    assert json.loads(timer.model_dump_json()) == {
        "count": 1,
        "time-unit": "nanoseconds",
        "total-duration": 12345,
    }
    assert TimerResult.model_validate_json('{"count":1,"time-unit":"nanoseconds","total-duration":12345}') == timer


def test_commit_metrics_result_from_snapshot_summary() -> None:
    summary = {
        "added-data-files": "3",
        "deleted-data-files": "1",
        "total-data-files": "10",
        "added-delete-files": "2",
        "added-equality-delete-files": "1",
        "added-position-delete-files": "1",
        "added-dvs": "1",
        "removed-delete-files": "1",
        "removed-equality-delete-files": "0",
        "removed-position-delete-files": "1",
        "removed-dvs": "0",
        "total-delete-files": "4",
        "added-records": "100",
        "deleted-records": "20",
        "total-records": "500",
        "added-files-size": "4096",
        "removed-files-size": "1024",
        "total-files-size": "20480",
        "added-position-deletes": "5",
        "removed-position-deletes": "2",
        "total-position-deletes": "15",
        "added-equality-deletes": "3",
        "removed-equality-deletes": "1",
        "total-equality-deletes": "7",
        "manifests-created": "2",
        "manifests-replaced": "1",
        "manifests-kept": "4",
        "manifest-entries-processed": "25",
    }

    result = CommitMetricsResult.from_snapshot_summary(summary, total_duration_ns=500_000_000, attempts=2)
    dumped = json.loads(result.model_dump_json())

    assert dumped == {
        "total-duration": {"count": 1, "time-unit": "nanoseconds", "total-duration": 500_000_000},
        "attempts": {"unit": "count", "value": 2},
        "added-data-files": {"unit": "count", "value": 3},
        "removed-data-files": {"unit": "count", "value": 1},
        "total-data-files": {"unit": "count", "value": 10},
        "added-delete-files": {"unit": "count", "value": 2},
        "added-equality-delete-files": {"unit": "count", "value": 1},
        "added-positional-delete-files": {"unit": "count", "value": 1},
        "added-dvs": {"unit": "count", "value": 1},
        "removed-delete-files": {"unit": "count", "value": 1},
        "removed-equality-delete-files": {"unit": "count", "value": 0},
        "removed-positional-delete-files": {"unit": "count", "value": 1},
        "removed-dvs": {"unit": "count", "value": 0},
        "total-delete-files": {"unit": "count", "value": 4},
        "added-records": {"unit": "count", "value": 100},
        "removed-records": {"unit": "count", "value": 20},
        "total-records": {"unit": "count", "value": 500},
        "added-files-size-bytes": {"unit": "bytes", "value": 4096},
        "removed-files-size-bytes": {"unit": "bytes", "value": 1024},
        "total-files-size-bytes": {"unit": "bytes", "value": 20480},
        "added-positional-deletes": {"unit": "count", "value": 5},
        "removed-positional-deletes": {"unit": "count", "value": 2},
        "total-positional-deletes": {"unit": "count", "value": 15},
        "added-equality-deletes": {"unit": "count", "value": 3},
        "removed-equality-deletes": {"unit": "count", "value": 1},
        "total-equality-deletes": {"unit": "count", "value": 7},
        "manifests-created": {"unit": "count", "value": 2},
        "manifests-replaced": {"unit": "count", "value": 1},
        "manifests-kept": {"unit": "count", "value": 4},
        "manifest-entries-processed": {"unit": "count", "value": 25},
    }
    assert CommitMetricsResult.model_validate_json(result.model_dump_json()) == result


def test_commit_metrics_result_ignores_invalid_summary_values() -> None:
    result = CommitMetricsResult.from_snapshot_summary({"added-data-files": "not-an-int"})
    assert result.added_data_files is None
    assert json.loads(result.model_dump_json()) == {}


def test_commit_report_round_trip() -> None:
    report = CommitReport(
        table_name="catalog.db.tbl",
        snapshot_id=23,
        sequence_number=4,
        operation="append",
        commit_metrics=CommitMetricsResult.from_snapshot_summary(
            {"added-data-files": "1", "added-records": "5", "added-files-size": "128"},
            total_duration_ns=42,
            attempts=1,
        ),
    )

    expected = {
        "table-name": "catalog.db.tbl",
        "snapshot-id": 23,
        "sequence-number": 4,
        "operation": "append",
        "metrics": {
            "total-duration": {"count": 1, "time-unit": "nanoseconds", "total-duration": 42},
            "attempts": {"unit": "count", "value": 1},
            "added-data-files": {"unit": "count", "value": 1},
            "added-records": {"unit": "count", "value": 5},
            "added-files-size-bytes": {"unit": "bytes", "value": 128},
        },
    }
    assert "metadata" not in report.model_dump()
    assert report.model_dump() == expected
    assert json.loads(report.model_dump_json()) == expected
    assert CommitReport.model_validate_json(report.model_dump_json()) == report


def test_logging_metrics_reporter_and_metadata(caplog: pytest.LogCaptureFixture) -> None:
    report = CommitReport(
        table_name="catalog.db.tbl",
        snapshot_id=99,
        sequence_number=1,
        operation="overwrite",
        commit_metrics=CommitMetricsResult(),
        metadata={"engine-name": "pyiceberg", "engine-version": "0.12.0"},
    )
    assert report.model_dump()["metadata"] == {"engine-name": "pyiceberg", "engine-version": "0.12.0"}
    assert json.loads(report.model_dump_json())["metadata"] == {"engine-name": "pyiceberg", "engine-version": "0.12.0"}

    logging_reporter = LoggingMetricsReporter()
    with caplog.at_level(logging.INFO, logger="pyiceberg.metrics"):
        logging_reporter.report(report)
    assert "Received metrics report:" in caplog.text
    assert "catalog.db.tbl" in caplog.text


def test_load_metrics_reporter_default() -> None:
    reporter = load_metrics_reporter()
    assert isinstance(reporter, LoggingMetricsReporter)


def test_load_metrics_reporter_custom_and_context_manager() -> None:
    props = {
        PY_METRICS_REPORTER_IMPL: f"{_CustomMetricsReporter.__module__}.{_CustomMetricsReporter.__name__}",
        "custom-option": "value",
    }
    reporter = load_metrics_reporter(props)
    assert isinstance(reporter, _CustomMetricsReporter)
    assert reporter.initialized_with == props
    assert not reporter.closed

    with reporter as entered:
        assert entered is reporter
    assert reporter.closed


def test_load_metrics_reporter_errors() -> None:
    with pytest.raises(ValueError, match="full path"):
        load_metrics_reporter({PY_METRICS_REPORTER_IMPL: "NotQualified"})

    with pytest.raises(ValueError, match="Could not initialize MetricsReporter"):
        load_metrics_reporter({PY_METRICS_REPORTER_IMPL: "nonexistent.module.Reporter"})

    with pytest.raises(ValueError, match="subclass of MetricsReporter"):
        load_metrics_reporter({PY_METRICS_REPORTER_IMPL: f"{_NotAMetricsReporter.__module__}.{_NotAMetricsReporter.__name__}"})
