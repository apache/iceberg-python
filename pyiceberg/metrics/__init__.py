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
import threading
from abc import ABC, abstractmethod
from collections.abc import Mapping
from enum import StrEnum
from typing import Any

from pydantic import Field

from pyiceberg.typedef import IcebergBaseModel

logger = logging.getLogger(__name__)

# Snapshot summary property keys (kept local so pyiceberg.metrics has no table imports).
_SUMMARY_ADDED_DATA_FILES = "added-data-files"
_SUMMARY_DELETED_DATA_FILES = "deleted-data-files"
_SUMMARY_TOTAL_DATA_FILES = "total-data-files"
_SUMMARY_ADDED_DELETE_FILES = "added-delete-files"
_SUMMARY_ADDED_EQ_DELETE_FILES = "added-equality-delete-files"
_SUMMARY_ADDED_POS_DELETE_FILES = "added-position-delete-files"
_SUMMARY_ADDED_DVS = "added-dvs"
_SUMMARY_REMOVED_DELETE_FILES = "removed-delete-files"
_SUMMARY_REMOVED_EQ_DELETE_FILES = "removed-equality-delete-files"
_SUMMARY_REMOVED_POS_DELETE_FILES = "removed-position-delete-files"
_SUMMARY_REMOVED_DVS = "removed-dvs"
_SUMMARY_TOTAL_DELETE_FILES = "total-delete-files"
_SUMMARY_ADDED_RECORDS = "added-records"
_SUMMARY_DELETED_RECORDS = "deleted-records"
_SUMMARY_TOTAL_RECORDS = "total-records"
_SUMMARY_ADDED_FILE_SIZE = "added-files-size"
_SUMMARY_REMOVED_FILE_SIZE = "removed-files-size"
_SUMMARY_TOTAL_FILE_SIZE = "total-files-size"
_SUMMARY_ADDED_POS_DELETES = "added-position-deletes"
_SUMMARY_REMOVED_POS_DELETES = "removed-position-deletes"
_SUMMARY_TOTAL_POS_DELETES = "total-position-deletes"
_SUMMARY_ADDED_EQ_DELETES = "added-equality-deletes"
_SUMMARY_REMOVED_EQ_DELETES = "removed-equality-deletes"
_SUMMARY_TOTAL_EQ_DELETES = "total-equality-deletes"
_SUMMARY_CREATED_MANIFESTS_COUNT = "manifests-created"
_SUMMARY_REPLACED_MANIFESTS_COUNT = "manifests-replaced"
_SUMMARY_KEPT_MANIFESTS_COUNT = "manifests-kept"
_SUMMARY_PROCESSED_MANIFEST_ENTRY_COUNT = "manifest-entries-processed"


class Unit(StrEnum):
    """Measurement unit for counter metrics."""

    UNDEFINED = "undefined"
    COUNT = "count"
    BYTES = "bytes"


class TimeUnit(StrEnum):
    """Time unit for timer metrics."""

    NANOSECONDS = "nanoseconds"
    MICROSECONDS = "microseconds"
    MILLISECONDS = "milliseconds"
    SECONDS = "seconds"
    MINUTES = "minutes"
    HOURS = "hours"
    DAYS = "days"


class CounterResult(IcebergBaseModel):
    """A serializable counter metric value."""

    unit: Unit = Field()
    value: int = Field()


class TimerResult(IcebergBaseModel):
    """A serializable timer metric value."""

    count: int = Field()
    time_unit: TimeUnit = Field(alias="time-unit")
    total_duration: int = Field(alias="total-duration")


class MetricsReport(IcebergBaseModel, ABC):
    """Base class for all Iceberg metrics reports."""


class CommitMetricsResult(IcebergBaseModel):
    """Serializable metrics for a table commit operation."""

    total_duration: TimerResult | None = Field(alias="total-duration", default=None)
    attempts: CounterResult | None = Field(alias="attempts", default=None)
    added_data_files: CounterResult | None = Field(alias="added-data-files", default=None)
    removed_data_files: CounterResult | None = Field(alias="removed-data-files", default=None)
    total_data_files: CounterResult | None = Field(alias="total-data-files", default=None)
    added_delete_files: CounterResult | None = Field(alias="added-delete-files", default=None)
    added_equality_delete_files: CounterResult | None = Field(alias="added-equality-delete-files", default=None)
    added_positional_delete_files: CounterResult | None = Field(alias="added-positional-delete-files", default=None)
    added_dvs: CounterResult | None = Field(alias="added-dvs", default=None)
    removed_delete_files: CounterResult | None = Field(alias="removed-delete-files", default=None)
    removed_equality_delete_files: CounterResult | None = Field(alias="removed-equality-delete-files", default=None)
    removed_positional_delete_files: CounterResult | None = Field(alias="removed-positional-delete-files", default=None)
    removed_dvs: CounterResult | None = Field(alias="removed-dvs", default=None)
    total_delete_files: CounterResult | None = Field(alias="total-delete-files", default=None)
    added_records: CounterResult | None = Field(alias="added-records", default=None)
    removed_records: CounterResult | None = Field(alias="removed-records", default=None)
    total_records: CounterResult | None = Field(alias="total-records", default=None)
    added_files_size_in_bytes: CounterResult | None = Field(alias="added-files-size-bytes", default=None)
    removed_files_size_in_bytes: CounterResult | None = Field(alias="removed-files-size-bytes", default=None)
    total_files_size_in_bytes: CounterResult | None = Field(alias="total-files-size-bytes", default=None)
    added_positional_deletes: CounterResult | None = Field(alias="added-positional-deletes", default=None)
    removed_positional_deletes: CounterResult | None = Field(alias="removed-positional-deletes", default=None)
    total_positional_deletes: CounterResult | None = Field(alias="total-positional-deletes", default=None)
    added_equality_deletes: CounterResult | None = Field(alias="added-equality-deletes", default=None)
    removed_equality_deletes: CounterResult | None = Field(alias="removed-equality-deletes", default=None)
    total_equality_deletes: CounterResult | None = Field(alias="total-equality-deletes", default=None)
    manifests_created: CounterResult | None = Field(alias="manifests-created", default=None)
    manifests_replaced: CounterResult | None = Field(alias="manifests-replaced", default=None)
    manifests_kept: CounterResult | None = Field(alias="manifests-kept", default=None)
    manifest_entries_processed: CounterResult | None = Field(alias="manifest-entries-processed", default=None)

    @staticmethod
    def _counter_from(
        snapshot_summary: Mapping[str, str],
        metric_name: str,
        unit: Unit = Unit.COUNT,
    ) -> CounterResult | None:
        raw_value = snapshot_summary.get(metric_name)
        if raw_value is None:
            return None
        try:
            return CounterResult(unit=unit, value=int(raw_value))
        except (TypeError, ValueError):
            return None

    @classmethod
    def from_snapshot_summary(
        cls,
        snapshot_summary: Mapping[str, str],
        total_duration_ns: int | None = None,
        attempts: int | None = None,
    ) -> CommitMetricsResult:
        """Build a CommitMetricsResult from a snapshot summary mapping and commit timing."""
        return cls(
            total_duration=(
                TimerResult(count=1, time_unit=TimeUnit.NANOSECONDS, total_duration=total_duration_ns)
                if total_duration_ns is not None
                else None
            ),
            attempts=CounterResult(unit=Unit.COUNT, value=attempts) if attempts is not None else None,
            added_data_files=cls._counter_from(snapshot_summary, _SUMMARY_ADDED_DATA_FILES),
            removed_data_files=cls._counter_from(snapshot_summary, _SUMMARY_DELETED_DATA_FILES),
            total_data_files=cls._counter_from(snapshot_summary, _SUMMARY_TOTAL_DATA_FILES),
            added_delete_files=cls._counter_from(snapshot_summary, _SUMMARY_ADDED_DELETE_FILES),
            added_equality_delete_files=cls._counter_from(snapshot_summary, _SUMMARY_ADDED_EQ_DELETE_FILES),
            added_positional_delete_files=cls._counter_from(snapshot_summary, _SUMMARY_ADDED_POS_DELETE_FILES),
            added_dvs=cls._counter_from(snapshot_summary, _SUMMARY_ADDED_DVS),
            removed_delete_files=cls._counter_from(snapshot_summary, _SUMMARY_REMOVED_DELETE_FILES),
            removed_equality_delete_files=cls._counter_from(snapshot_summary, _SUMMARY_REMOVED_EQ_DELETE_FILES),
            removed_positional_delete_files=cls._counter_from(snapshot_summary, _SUMMARY_REMOVED_POS_DELETE_FILES),
            removed_dvs=cls._counter_from(snapshot_summary, _SUMMARY_REMOVED_DVS),
            total_delete_files=cls._counter_from(snapshot_summary, _SUMMARY_TOTAL_DELETE_FILES),
            added_records=cls._counter_from(snapshot_summary, _SUMMARY_ADDED_RECORDS),
            removed_records=cls._counter_from(snapshot_summary, _SUMMARY_DELETED_RECORDS),
            total_records=cls._counter_from(snapshot_summary, _SUMMARY_TOTAL_RECORDS),
            added_files_size_in_bytes=cls._counter_from(snapshot_summary, _SUMMARY_ADDED_FILE_SIZE, Unit.BYTES),
            removed_files_size_in_bytes=cls._counter_from(snapshot_summary, _SUMMARY_REMOVED_FILE_SIZE, Unit.BYTES),
            total_files_size_in_bytes=cls._counter_from(snapshot_summary, _SUMMARY_TOTAL_FILE_SIZE, Unit.BYTES),
            added_positional_deletes=cls._counter_from(snapshot_summary, _SUMMARY_ADDED_POS_DELETES),
            removed_positional_deletes=cls._counter_from(snapshot_summary, _SUMMARY_REMOVED_POS_DELETES),
            total_positional_deletes=cls._counter_from(snapshot_summary, _SUMMARY_TOTAL_POS_DELETES),
            added_equality_deletes=cls._counter_from(snapshot_summary, _SUMMARY_ADDED_EQ_DELETES),
            removed_equality_deletes=cls._counter_from(snapshot_summary, _SUMMARY_REMOVED_EQ_DELETES),
            total_equality_deletes=cls._counter_from(snapshot_summary, _SUMMARY_TOTAL_EQ_DELETES),
            manifests_created=cls._counter_from(snapshot_summary, _SUMMARY_CREATED_MANIFESTS_COUNT),
            manifests_replaced=cls._counter_from(snapshot_summary, _SUMMARY_REPLACED_MANIFESTS_COUNT),
            manifests_kept=cls._counter_from(snapshot_summary, _SUMMARY_KEPT_MANIFESTS_COUNT),
            manifest_entries_processed=cls._counter_from(snapshot_summary, _SUMMARY_PROCESSED_MANIFEST_ENTRY_COUNT),
        )


class CommitReport(MetricsReport):
    """A commit report that contains all relevant metrics from a committed Snapshot."""

    table_name: str = Field(alias="table-name")
    snapshot_id: int = Field(alias="snapshot-id")
    sequence_number: int = Field(alias="sequence-number")
    operation: str = Field()
    commit_metrics: CommitMetricsResult = Field(alias="metrics")
    metadata: dict[str, str] = Field(default_factory=dict)

    def _exclude_empty_metadata(self, exclude: set[str] | None = None) -> set[str] | None:
        if not self.metadata:
            return (exclude or set()) | {"metadata"}
        return exclude

    def model_dump(
        self, exclude_none: bool = True, exclude: set[str] | None = None, by_alias: bool = True, **kwargs: Any
    ) -> dict[str, Any]:
        return super().model_dump(
            exclude_none=exclude_none,
            exclude=self._exclude_empty_metadata(exclude),
            by_alias=by_alias,
            **kwargs,
        )

    def model_dump_json(
        self, exclude_none: bool = True, exclude: set[str] | None = None, by_alias: bool = True, **kwargs: Any
    ) -> str:
        return super().model_dump_json(
            exclude_none=exclude_none,
            exclude=self._exclude_empty_metadata(exclude),
            by_alias=by_alias,
            **kwargs,
        )


class MetricsReporter(ABC):
    """Interface for reporting metrics emitted during Iceberg table operations."""

    @abstractmethod
    def report(self, report: MetricsReport) -> None:
        """Report a completed MetricsReport."""


class LoggingMetricsReporter(MetricsReporter):
    """Default MetricsReporter that logs reports via Python's logging framework."""

    def report(self, report: MetricsReport) -> None:
        logger.info("Received metrics report: %s", report)


class InMemoryMetricsReporter(MetricsReporter):
    """Thread-safe MetricsReporter that retains reports in memory."""

    def __init__(self) -> None:
        self._reports: list[MetricsReport] = []
        self._lock = threading.Lock()

    def report(self, report: MetricsReport) -> None:
        with self._lock:
            self._reports.append(report)

    @property
    def reports(self) -> list[MetricsReport]:
        """Return a copy of all collected metrics reports."""
        with self._lock:
            return list(self._reports)


__all__ = [
    "CommitMetricsResult",
    "CommitReport",
    "CounterResult",
    "InMemoryMetricsReporter",
    "LoggingMetricsReporter",
    "MetricsReport",
    "MetricsReporter",
    "TimeUnit",
    "TimerResult",
    "Unit",
]
