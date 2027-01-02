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
from pathlib import Path

import pyarrow as pa
import pytest

from pyiceberg.catalog import Catalog
from pyiceberg.catalog.memory import InMemoryCatalog
from pyiceberg.catalog.noop import NoopCatalog
from pyiceberg.environment_context import EnvironmentContext
from pyiceberg.exceptions import CommitFailedException
from pyiceberg.expressions import EqualTo
from pyiceberg.metrics import (
    PY_METRICS_REPORTER_IMPL,
    CommitReport,
    LoggingMetricsReporter,
    MetricsReport,
    MetricsReporter,
    Unit,
)
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.typedef import Properties
from pyiceberg.types import LongType, NestedField, StringType


class _RecordingMetricsReporter(MetricsReporter):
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


class _ExplodingReporter(MetricsReporter):
    def report(self, report: MetricsReport) -> None:
        raise RuntimeError("metrics backend unavailable")

    def close(self) -> None:
        raise RuntimeError("metrics close failed")


def _sample_schema() -> Schema:
    return Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "name", StringType(), required=False),
    )


def _with_reporter(table: Table, reporter: MetricsReporter) -> Table:
    return Table(
        identifier=table.name(),
        metadata=table.metadata,
        metadata_location=table.metadata_location,
        io=table.io,
        catalog=table.catalog,
        config=table.config,
        metrics_reporter=reporter,
    )


def test_default_logging_reporter_logs_commit_report(catalog: Catalog, caplog: pytest.LogCaptureFixture) -> None:
    catalog.create_namespace("ns")
    table = catalog.create_table("ns.logged", schema=_sample_schema())
    assert isinstance(table.metrics_reporter, LoggingMetricsReporter)

    with caplog.at_level(logging.INFO, logger="pyiceberg.metrics"):
        table.append(pa.table({"id": [1, 2], "name": ["a", "b"]}))

    assert "Received metrics report:" in caplog.text
    assert f"{catalog.name}.ns.logged" in caplog.text


def test_commit_report_on_append_overwrite_and_delete(catalog: Catalog) -> None:
    catalog.create_namespace("ns")
    reporter = _RecordingMetricsReporter()
    table = _with_reporter(catalog.create_table("ns.tbl", schema=_sample_schema()), reporter)
    assert table.metrics_reporter is reporter
    assert reporter.reports == []

    # 1. Append
    table.append(pa.table({"id": [1, 2, 3], "name": ["a", "b", "c"]}))

    assert len(reporter.reports) == 1
    append_report = reporter.reports[0]
    assert isinstance(append_report, CommitReport)
    assert append_report.table_name == f"{catalog.name}.ns.tbl"
    assert append_report.operation == "append"
    assert append_report.snapshot_id == table.current_snapshot().snapshot_id  # type: ignore[union-attr]
    assert append_report.sequence_number == 1
    assert append_report.metadata == EnvironmentContext.get()

    metrics = append_report.commit_metrics
    assert metrics.attempts is not None and metrics.attempts.value == 1
    assert metrics.total_duration is not None and metrics.total_duration.count == 1
    assert metrics.total_duration.total_duration >= 0
    assert metrics.added_data_files is not None and metrics.added_data_files.value == 1
    assert metrics.total_data_files is not None and metrics.total_data_files.value == 1
    assert metrics.added_records is not None and metrics.added_records.value == 3
    assert metrics.total_records is not None and metrics.total_records.value == 3
    assert metrics.added_files_size_in_bytes is not None
    assert metrics.added_files_size_in_bytes.unit == Unit.BYTES
    assert metrics.added_files_size_in_bytes.value > 0

    # 2. Full overwrite drops the existing file (delete) and adds the new file (append)
    table.overwrite(pa.table({"id": [10, 20], "name": ["x", "y"]}))

    assert len(reporter.reports) == 3
    delete_phase, append_phase = reporter.reports[1], reporter.reports[2]
    assert isinstance(delete_phase, CommitReport)
    assert isinstance(append_phase, CommitReport)
    assert delete_phase.operation == "delete"
    assert delete_phase.commit_metrics.removed_records is not None
    assert delete_phase.commit_metrics.removed_records.value == 3
    assert append_phase.operation == "append"
    assert append_phase.commit_metrics.added_records is not None
    assert append_phase.commit_metrics.added_records.value == 2

    # 3. Partial delete rewrites file (overwrite), then deleting last row drops file (delete)
    table.delete(EqualTo("id", 10))
    partial_delete = reporter.reports[-1]
    assert isinstance(partial_delete, CommitReport)
    assert partial_delete.operation == "overwrite"
    assert partial_delete.commit_metrics.total_records is not None
    assert partial_delete.commit_metrics.total_records.value == 1

    table.delete(EqualTo("id", 20))
    full_delete = reporter.reports[-1]
    assert isinstance(full_delete, CommitReport)
    assert full_delete.operation == "delete"
    assert full_delete.commit_metrics.total_records is not None
    assert full_delete.commit_metrics.total_records.value == 0


def test_metadata_only_transaction_does_not_emit_commit_report(catalog: Catalog) -> None:
    catalog.create_namespace("ns")
    reporter = _RecordingMetricsReporter()
    table = _with_reporter(catalog.create_table("ns.meta_only", schema=_sample_schema()), reporter)

    with table.transaction() as tx:
        tx.set_properties({"custom.prop": "val"})

    assert reporter.reports == []


def test_multi_snapshot_transaction_emits_report_per_snapshot(catalog: Catalog) -> None:
    catalog.create_namespace("ns")
    reporter = _RecordingMetricsReporter()
    table = _with_reporter(catalog.create_table("ns.multi_tx", schema=_sample_schema()), reporter)

    with table.transaction() as tx:
        tx.append(pa.table({"id": [1], "name": ["a"]}))
        tx.append(pa.table({"id": [2], "name": ["b"]}))

    assert len(reporter.reports) == 2
    r1, r2 = reporter.reports
    assert isinstance(r1, CommitReport)
    assert isinstance(r2, CommitReport)
    assert r1.snapshot_id != r2.snapshot_id


def test_failed_commit_does_not_emit_commit_report(catalog: Catalog) -> None:
    catalog.create_namespace("ns")
    reporter = _RecordingMetricsReporter()
    table = catalog.create_table("ns.failing_commit", schema=_sample_schema(), properties={"commit.retry.num-retries": "0"})
    stale = _with_reporter(catalog.load_table("ns.failing_commit"), reporter)
    table.append(pa.table({"id": [1], "name": ["a"]}))

    with pytest.raises(CommitFailedException, match="branch main was created concurrently"):
        stale.append(pa.table({"id": [2], "name": ["b"]}))

    assert reporter.reports == []


def test_failing_reporter_does_not_fail_commit(catalog: Catalog, caplog: pytest.LogCaptureFixture) -> None:
    catalog.create_namespace("ns")
    table = _with_reporter(catalog.create_table("ns.exploding", schema=_sample_schema()), _ExplodingReporter())

    with caplog.at_level(logging.WARNING, logger="pyiceberg.table"):
        table.append(pa.table({"id": [1, 2], "name": ["a", "b"]}))

    assert table.current_snapshot() is not None
    assert "Failed to report commit metrics" in caplog.text
    assert "RuntimeError: metrics backend unavailable" in caplog.text


def test_full_table_name_formatting(table_v2: Table) -> None:
    cases = [
        ("my_catalog", ("ns", "tbl"), "my_catalog.ns.tbl"),
        ("thrift://host:9083", ("ns", "tbl"), "thrift://host:9083/ns.tbl"),
        ("thrift://host:9083/", ("ns", "tbl"), "thrift://host:9083/ns.tbl"),
        ("http://localhost:8181/catalog", ("a", "b", "tbl"), "http://localhost:8181/catalog/a.b.tbl"),
    ]
    for catalog_name, identifier, expected in cases:
        table = Table(
            identifier=identifier,
            metadata=table_v2.metadata,
            metadata_location=table_v2.metadata_location,
            io=table_v2.io,
            catalog=NoopCatalog(catalog_name),
        )
        assert table._full_table_name() == expected


def test_catalog_configured_metrics_reporter_end_to_end(tmp_path: Path) -> None:
    reporter_impl = f"{_RecordingMetricsReporter.__module__}.{_RecordingMetricsReporter.__name__}"
    with InMemoryCatalog(
        "configured_cat",
        warehouse=f"file://{tmp_path}",
        **{PY_METRICS_REPORTER_IMPL: reporter_impl, "reporter-tag": "prod"},
    ) as catalog:
        catalog.create_namespace("ns")
        table = catalog.create_table("ns.tbl", schema=_sample_schema())

        reporter = catalog.metrics_reporter()
        assert isinstance(reporter, _RecordingMetricsReporter)
        assert table.metrics_reporter is reporter
        assert reporter.initialized_with is not None
        assert reporter.initialized_with["reporter-tag"] == "prod"
        assert not reporter.closed

        table.append(pa.table({"id": [1, 2], "name": ["a", "b"]}))
        assert len(reporter.reports) == 1
        report = reporter.reports[0]
        assert isinstance(report, CommitReport)
        assert report.table_name == "configured_cat.ns.tbl"
        assert report.operation == "append"

        # Explicit Table reporter overrides the catalog's configured reporter
        override_reporter = _RecordingMetricsReporter()
        override_table = _with_reporter(table, override_reporter)
        assert override_table.metrics_reporter is override_reporter

    assert reporter.closed


def test_catalog_close_logs_reporter_close_error(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    reporter_impl = f"{_ExplodingReporter.__module__}.{_ExplodingReporter.__name__}"
    catalog = InMemoryCatalog(
        "exploding_close_cat",
        warehouse=f"file://{tmp_path}",
        **{PY_METRICS_REPORTER_IMPL: reporter_impl},
    )
    assert isinstance(catalog.metrics_reporter(), _ExplodingReporter)

    with caplog.at_level(logging.WARNING, logger="pyiceberg.catalog"):
        catalog.close()

    assert "Failed to close metrics reporter _ExplodingReporter" in caplog.text
    assert "RuntimeError: metrics close failed" in caplog.text


def test_catalog_close_does_not_instantiate_unused_reporter() -> None:
    catalog = NoopCatalog("lazy_cat", **{PY_METRICS_REPORTER_IMPL: "nonexistent.module.Reporter"})
    # Never accessed metrics_reporter(), so close() must not load or fail on it
    catalog.close()
