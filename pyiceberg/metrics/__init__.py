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

import importlib
import logging
from abc import ABC, abstractmethod
from collections.abc import Mapping
from enum import StrEnum
from types import TracebackType
from typing import Any, Self

from pydantic import Field, SerializerFunctionWrapHandler, model_serializer

from pyiceberg.typedef import EMPTY_DICT, IcebergBaseModel, Properties

logger = logging.getLogger(__name__)

PY_METRICS_REPORTER_IMPL = "py-metrics-reporter-impl"

# Snapshot summary keys not yet defined in pyiceberg.table.snapshots.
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
        from pyiceberg.table.snapshots import (
            ADDED_DATA_FILES,
            ADDED_DELETE_FILES,
            ADDED_DVS,
            ADDED_EQUALITY_DELETE_FILES,
            ADDED_EQUALITY_DELETES,
            ADDED_FILE_SIZE,
            ADDED_POSITION_DELETE_FILES,
            ADDED_POSITION_DELETES,
            ADDED_RECORDS,
            DELETED_DATA_FILES,
            DELETED_RECORDS,
            REMOVED_DELETE_FILES,
            REMOVED_DVS,
            REMOVED_EQUALITY_DELETE_FILES,
            REMOVED_EQUALITY_DELETES,
            REMOVED_FILE_SIZE,
            REMOVED_POSITION_DELETE_FILES,
            REMOVED_POSITION_DELETES,
            TOTAL_DATA_FILES,
            TOTAL_DELETE_FILES,
            TOTAL_EQUALITY_DELETES,
            TOTAL_FILE_SIZE,
            TOTAL_POSITION_DELETES,
            TOTAL_RECORDS,
        )

        return cls(
            total_duration=(
                TimerResult(count=1, time_unit=TimeUnit.NANOSECONDS, total_duration=total_duration_ns)
                if total_duration_ns is not None
                else None
            ),
            attempts=CounterResult(unit=Unit.COUNT, value=attempts) if attempts is not None else None,
            added_data_files=cls._counter_from(snapshot_summary, ADDED_DATA_FILES),
            removed_data_files=cls._counter_from(snapshot_summary, DELETED_DATA_FILES),
            total_data_files=cls._counter_from(snapshot_summary, TOTAL_DATA_FILES),
            added_delete_files=cls._counter_from(snapshot_summary, ADDED_DELETE_FILES),
            added_equality_delete_files=cls._counter_from(snapshot_summary, ADDED_EQUALITY_DELETE_FILES),
            added_positional_delete_files=cls._counter_from(snapshot_summary, ADDED_POSITION_DELETE_FILES),
            added_dvs=cls._counter_from(snapshot_summary, ADDED_DVS),
            removed_delete_files=cls._counter_from(snapshot_summary, REMOVED_DELETE_FILES),
            removed_equality_delete_files=cls._counter_from(snapshot_summary, REMOVED_EQUALITY_DELETE_FILES),
            removed_positional_delete_files=cls._counter_from(snapshot_summary, REMOVED_POSITION_DELETE_FILES),
            removed_dvs=cls._counter_from(snapshot_summary, REMOVED_DVS),
            total_delete_files=cls._counter_from(snapshot_summary, TOTAL_DELETE_FILES),
            added_records=cls._counter_from(snapshot_summary, ADDED_RECORDS),
            removed_records=cls._counter_from(snapshot_summary, DELETED_RECORDS),
            total_records=cls._counter_from(snapshot_summary, TOTAL_RECORDS),
            added_files_size_in_bytes=cls._counter_from(snapshot_summary, ADDED_FILE_SIZE, Unit.BYTES),
            removed_files_size_in_bytes=cls._counter_from(snapshot_summary, REMOVED_FILE_SIZE, Unit.BYTES),
            total_files_size_in_bytes=cls._counter_from(snapshot_summary, TOTAL_FILE_SIZE, Unit.BYTES),
            added_positional_deletes=cls._counter_from(snapshot_summary, ADDED_POSITION_DELETES),
            removed_positional_deletes=cls._counter_from(snapshot_summary, REMOVED_POSITION_DELETES),
            total_positional_deletes=cls._counter_from(snapshot_summary, TOTAL_POSITION_DELETES),
            added_equality_deletes=cls._counter_from(snapshot_summary, ADDED_EQUALITY_DELETES),
            removed_equality_deletes=cls._counter_from(snapshot_summary, REMOVED_EQUALITY_DELETES),
            total_equality_deletes=cls._counter_from(snapshot_summary, TOTAL_EQUALITY_DELETES),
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

    @model_serializer(mode="wrap")
    def serialize_model(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        """Leave out `metadata` when it is empty."""
        serialized: dict[str, Any] = handler(self)
        if not self.metadata:
            serialized.pop("metadata", None)
        return serialized


class MetricsReporter(ABC):
    """Interface for reporting metrics emitted during Iceberg table operations."""

    def initialize(self, properties: Properties) -> None:  # noqa: B027
        """Initialize the reporter with catalog properties.

        Custom implementations loaded via ``py-metrics-reporter-impl`` must provide a
        no-argument constructor; ``initialize`` is called immediately after construction.
        """

    @abstractmethod
    def report(self, report: MetricsReport) -> None:
        """Report a completed MetricsReport."""

    def close(self) -> None:  # noqa: B027
        """Release any resources held by the reporter."""

    def __enter__(self) -> Self:
        """Enter the context manager."""
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        """Exit the context manager and close the reporter."""
        self.close()


class LoggingMetricsReporter(MetricsReporter):
    """Default MetricsReporter that logs reports via Python's logging framework."""

    def report(self, report: MetricsReport) -> None:
        logger.info("Received metrics report: %s", report)


def _import_metrics_reporter(impl: str, properties: Properties) -> MetricsReporter:
    path_parts = impl.split(".")
    if len(path_parts) < 2:
        raise ValueError(f"{PY_METRICS_REPORTER_IMPL} should be full path (module.CustomMetricsReporter), got: {impl}")
    module_name, class_name = ".".join(path_parts[:-1]), path_parts[-1]
    try:
        module = importlib.import_module(module_name)
        cls = getattr(module, class_name)
    except (ModuleNotFoundError, AttributeError) as exc:
        raise ValueError(f"Could not initialize MetricsReporter: {impl}") from exc

    if not (isinstance(cls, type) and issubclass(cls, MetricsReporter)):
        raise ValueError(f"{PY_METRICS_REPORTER_IMPL} should be a subclass of MetricsReporter, got: {impl}")

    reporter = cls()
    reporter.initialize(properties)
    return reporter


def load_metrics_reporter(properties: Properties = EMPTY_DICT) -> MetricsReporter:
    """Load a MetricsReporter from catalog properties.

    If ``py-metrics-reporter-impl`` is set, dynamically imports and initializes that class.
    Otherwise defaults to :class:`LoggingMetricsReporter`.
    """
    if impl := properties.get(PY_METRICS_REPORTER_IMPL):
        reporter = _import_metrics_reporter(impl, properties)
        logger.info("Loaded MetricsReporter: %s", impl)
        return reporter

    return LoggingMetricsReporter()


__all__ = [
    "PY_METRICS_REPORTER_IMPL",
    "CommitMetricsResult",
    "CommitReport",
    "CounterResult",
    "LoggingMetricsReporter",
    "MetricsReport",
    "MetricsReporter",
    "TimeUnit",
    "TimerResult",
    "Unit",
    "load_metrics_reporter",
]
