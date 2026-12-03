# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""Benchmark large IN predicates in metrics and manifest evaluators.

Run with:
    uv run pytest tests/benchmark/test_in_predicate_benchmark.py -v -s -m benchmark
"""

from __future__ import annotations

import statistics
import timeit
from collections.abc import Callable
from typing import Any

import pytest

import pyiceberg.table as table_module
from pyiceberg.conversions import to_bytes
from pyiceberg.expressions import In
from pyiceberg.expressions.visitors import _ManifestEvalVisitor
from pyiceberg.manifest import DataFile, FileFormat, ManifestContent, ManifestFile, PartitionFieldSummary
from pyiceberg.schema import Schema
from pyiceberg.table import ManifestGroupPlanner, Table
from pyiceberg.typedef import Record
from pyiceberg.types import LongType, NestedField
from pyiceberg.utils.concurrent import ExecutorFactory

NUM_FILES = 10_000
NUM_KEYS = 100_000
KEYS_PER_FILE = NUM_KEYS


def _data_file(file_number: int) -> DataFile:
    lower = file_number * KEYS_PER_FILE
    upper = lower + KEYS_PER_FILE - 1
    return DataFile.from_args(
        file_path=f"s3://bucket/data-{file_number}.parquet",
        file_format=FileFormat.PARQUET,
        partition=Record(),
        record_count=100,
        file_size_in_bytes=1,
        value_counts={1: 100},
        null_value_counts={1: 0},
        lower_bounds={1: to_bytes(LongType(), lower)},
        upper_bounds={1: to_bytes(LongType(), upper)},
    )


def _manifest_file(manifest_number: int) -> ManifestFile:
    lower = manifest_number * KEYS_PER_FILE
    upper = lower + KEYS_PER_FILE - 1
    return ManifestFile.from_args(
        manifest_path=f"s3://bucket/manifest-{manifest_number}.avro",
        manifest_length=1,
        partition_spec_id=0,
        content=ManifestContent.DATA,
        sequence_number=1,
        min_sequence_number=1,
        added_snapshot_id=1,
        partitions=[
            PartitionFieldSummary.from_args(
                contains_null=False,
                contains_nan=False,
                lower_bound=to_bytes(LongType(), lower),
                upper_bound=to_bytes(LongType(), upper),
            )
        ],
    )


class _SerialExecutor:
    def map(self, function: Callable[..., Any], *iterables: Any, **_kwargs: Any) -> Any:
        return map(function, *iterables)


def _keys_for_scenario(scenario: str) -> list[int]:
    if scenario == "single-file":
        start = (NUM_FILES // 2) * KEYS_PER_FILE
        return list(range(start, start + NUM_KEYS))
    keys_per_bucket = NUM_KEYS // NUM_FILES
    return [file_number * KEYS_PER_FILE + offset for file_number in range(NUM_FILES) for offset in range(keys_per_bucket)]


@pytest.mark.benchmark
@pytest.mark.parametrize(
    ("scenario", "expected_matches"),
    [("single-file", 1), ("all-files", NUM_FILES)],
)
def test_large_in_metrics_evaluator_benchmark(
    table_v2: Table,
    monkeypatch: pytest.MonkeyPatch,
    scenario: str,
    expected_matches: int,
) -> None:
    schema = Schema(
        NestedField(1, "id", LongType(), required=True),
        schema_id=table_v2.metadata.current_schema_id,
    )
    metadata = table_v2.metadata.model_copy(update={"schemas": [schema]})
    row_filter = In("id", _keys_for_scenario(scenario))
    data_files = [_data_file(file_number) for file_number in range(NUM_FILES)]
    manifest = _manifest_file(0)

    def open_manifest(
        _io: Any,
        _manifest: ManifestFile,
        partition_evaluator: Callable[[DataFile], bool],
        metrics_evaluator: Callable[[DataFile], bool],
    ) -> list[DataFile]:
        return [data_file for data_file in data_files if partition_evaluator(data_file) and metrics_evaluator(data_file)]

    monkeypatch.setattr(table_module, "_open_manifest", open_manifest)
    monkeypatch.setattr(ExecutorFactory, "get_or_create", staticmethod(lambda: _SerialExecutor()))

    def plan_files() -> int:
        planner = ManifestGroupPlanner(table_metadata=metadata, io=table_v2.io, row_filter=row_filter)
        monkeypatch.setattr(planner, "_build_manifest_evaluator", lambda _: lambda _: True)
        monkeypatch.setattr(planner, "_build_partition_evaluator", lambda _: lambda _: True)
        return sum(len(entries) for entries in planner.plan_manifest_entries([manifest]))

    assert plan_files() == expected_matches
    timings_ms = [timing * 1_000 for timing in timeit.repeat(plan_files, number=1, repeat=3)]
    print(
        f"InclusiveMetricsEvaluator planned {NUM_FILES:,} files with {NUM_KEYS:,} IN keys ({scenario}, "
        f"{expected_matches:,} matched) in {statistics.mean(timings_ms):.2f}ms (best: {min(timings_ms):.2f}ms)"
    )


@pytest.mark.benchmark
@pytest.mark.parametrize(
    ("scenario", "expected_matches"),
    [("single-file", 1), ("all-files", NUM_FILES)],
)
def test_large_in_manifest_evaluator_benchmark(scenario: str, expected_matches: int) -> None:
    partition_schema = Schema(NestedField(1, "id", LongType(), required=True))
    partition_filter = In("id", _keys_for_scenario(scenario))
    manifests = [_manifest_file(manifest_number) for manifest_number in range(NUM_FILES)]

    def evaluate_manifests() -> int:
        evaluator = _ManifestEvalVisitor(partition_schema, partition_filter, case_sensitive=True)
        return sum(1 for manifest in manifests if evaluator.eval(manifest))

    assert evaluate_manifests() == expected_matches
    timings_ms = [timing * 1_000 for timing in timeit.repeat(evaluate_manifests, number=1, repeat=3)]
    print(
        f"ManifestEvalVisitor evaluated {NUM_FILES:,} manifests with {NUM_KEYS:,} IN keys ({scenario}, "
        f"{expected_matches:,} matched) in {statistics.mean(timings_ms):.2f}ms (best: {min(timings_ms):.2f}ms)"
    )
