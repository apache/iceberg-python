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
# pylint: disable=protected-access,unused-argument,redefined-outer-name

import math
import tempfile
import uuid
from dataclasses import asdict, dataclass
from datetime import (
    date,
    datetime,
    time,
    timedelta,
    timezone,
)
from decimal import Decimal
from types import SimpleNamespace
from typing import (
    Any,
)

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pyiceberg.avro import (
    STRUCT_BOOL,
    STRUCT_DOUBLE,
    STRUCT_FLOAT,
    STRUCT_INT32,
    STRUCT_INT64,
)
from pyiceberg.expressions import EqualTo, GreaterThan, IsNull
from pyiceberg.expressions.visitors import _InclusiveMetricsEvaluator
from pyiceberg.io.pyarrow import (
    MetricModeTypes,
    MetricsMode,
    PyArrowStatisticsCollector,
    compute_statistics_plan,
    data_file_statistics_from_parquet_metadata,
    match_metrics_mode,
    parquet_path_to_id_mapping,
    schema_to_pyarrow,
)
from pyiceberg.manifest import DataFile, FileFormat
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema, pre_order_visit
from pyiceberg.table import TableProperties
from pyiceberg.table.metadata import (
    TableMetadata,
    TableMetadataUtil,
)
from pyiceberg.table.sorting import SortField, SortOrder
from pyiceberg.transforms import BucketTransform, DayTransform, IdentityTransform, TruncateTransform
from pyiceberg.typedef import Record
from pyiceberg.types import (
    BinaryType,
    BooleanType,
    FloatType,
    IntegerType,
    LongType,
    NestedField,
    StringType,
    TimestampType,
)
from pyiceberg.utils.datetime import date_to_days, datetime_to_micros, time_to_micros


@dataclass(frozen=True)
class TestStruct:
    __test__ = False
    x: int | None
    y: float | None


def construct_test_table(
    write_statistics: bool | list[str] = True,
) -> tuple[pq.FileMetaData, TableMetadata]:
    table_metadata = {
        "format-version": 2,
        "location": "s3://bucket/test/location",
        "last-column-id": 7,
        "current-schema-id": 0,
        "schemas": [
            {
                "type": "struct",
                "schema-id": 0,
                "fields": [
                    {"id": 1, "name": "strings", "required": False, "type": "string"},
                    {"id": 2, "name": "floats", "required": False, "type": "float"},
                    {
                        "id": 3,
                        "name": "list",
                        "required": False,
                        "type": {"type": "list", "element-id": 6, "element": "long", "element-required": False},
                    },
                    {
                        "id": 4,
                        "name": "maps",
                        "required": False,
                        "type": {
                            "type": "map",
                            "key-id": 7,
                            "key": "long",
                            "value-id": 8,
                            "value": "long",
                            "value-required": False,
                        },
                    },
                    {
                        "id": 5,
                        "name": "structs",
                        "required": False,
                        "type": {
                            "type": "struct",
                            "fields": [
                                {"id": 9, "name": "x", "required": False, "type": "long"},
                                {"id": 10, "name": "y", "required": False, "type": "float", "doc": "comment"},
                            ],
                        },
                    },
                ],
            },
        ],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "properties": {},
    }

    table_metadata = TableMetadataUtil.parse_obj(table_metadata)
    arrow_schema = schema_to_pyarrow(table_metadata.schemas[0])

    _strings = ["zzzzzzzzzzzzzzzzzzzz", "rrrrrrrrrrrrrrrrrrrr", None, "aaaaaaaaaaaaaaaaaaaa"]

    _floats = [3.14, math.nan, 1.69, 100]

    _list = [[1, 2, 3], [4, 5, 6], None, [7, 8, 9]]

    _maps: list[dict[int, int] | None] = [
        {1: 2, 3: 4},
        None,
        {5: 6},
        {},
    ]

    _structs = [
        asdict(TestStruct(1, 0.2)),
        asdict(TestStruct(None, -1.34)),
        None,
        asdict(TestStruct(54, None)),
    ]

    table = pa.Table.from_pydict(
        {
            "strings": _strings,
            "floats": _floats,
            "list": _list,
            "maps": _maps,
            "structs": _structs,
        },
        schema=arrow_schema,
    )
    metadata_collector: list[Any] = []

    with (
        pa.BufferOutputStream() as f,
        pq.ParquetWriter(f, table.schema, metadata_collector=metadata_collector, write_statistics=write_statistics) as writer,
    ):
        writer.write_table(table)

    return metadata_collector[0], table_metadata


def get_current_schema(
    table_metadata: TableMetadata,
) -> Schema:
    return next(filter(lambda s: s.schema_id == table_metadata.current_schema_id, table_metadata.schemas))


def test_record_count() -> None:
    metadata, table_metadata = construct_test_table()

    schema = get_current_schema(table_metadata)
    statistics = data_file_statistics_from_parquet_metadata(
        parquet_metadata=metadata,
        stats_columns=compute_statistics_plan(schema, table_metadata.properties),
        parquet_column_mapping=parquet_path_to_id_mapping(schema),
    )
    datafile = DataFile.from_args(**statistics.to_serialized_dict())
    assert datafile.record_count == 4


def test_value_counts() -> None:
    metadata, table_metadata = construct_test_table()

    schema = get_current_schema(table_metadata)
    statistics = data_file_statistics_from_parquet_metadata(
        parquet_metadata=metadata,
        stats_columns=compute_statistics_plan(schema, table_metadata.properties),
        parquet_column_mapping=parquet_path_to_id_mapping(schema),
    )
    datafile = DataFile.from_args(**statistics.to_serialized_dict())

    assert len(datafile.value_counts) == 7
    assert datafile.value_counts[1] == 4
    assert datafile.value_counts[2] == 4
    assert datafile.value_counts[6] == 10  # 3 lists with 3 items and a None value
    assert datafile.value_counts[7] == 5
    assert datafile.value_counts[8] == 5
    assert datafile.value_counts[9] == 4
    assert datafile.value_counts[10] == 4


def test_column_sizes() -> None:
    metadata, table_metadata = construct_test_table()

    schema = get_current_schema(table_metadata)
    statistics = data_file_statistics_from_parquet_metadata(
        parquet_metadata=metadata,
        stats_columns=compute_statistics_plan(schema, table_metadata.properties),
        parquet_column_mapping=parquet_path_to_id_mapping(schema),
    )
    datafile = DataFile.from_args(**statistics.to_serialized_dict())

    assert len(datafile.column_sizes) == 7
    # these values are an artifact of how the write_table encodes the columns
    assert datafile.column_sizes[1] > 0
    assert datafile.column_sizes[2] > 0
    assert datafile.column_sizes[6] > 0
    assert datafile.column_sizes[7] > 0
    assert datafile.column_sizes[8] > 0


def test_null_and_nan_counts() -> None:
    metadata, table_metadata = construct_test_table()

    schema = get_current_schema(table_metadata)
    statistics = data_file_statistics_from_parquet_metadata(
        parquet_metadata=metadata,
        stats_columns=compute_statistics_plan(schema, table_metadata.properties),
        parquet_column_mapping=parquet_path_to_id_mapping(schema),
    )
    datafile = DataFile.from_args(**statistics.to_serialized_dict())

    assert len(datafile.null_value_counts) == 7
    assert datafile.null_value_counts[1] == 1
    assert datafile.null_value_counts[2] == 0
    assert datafile.null_value_counts[6] == 1
    assert datafile.null_value_counts[7] == 2
    assert datafile.null_value_counts[8] == 2
    assert datafile.null_value_counts[9] == 2
    assert datafile.null_value_counts[10] == 2

    # #arrow does not include this in the statistics
    # assert len(datafile.nan_value_counts)  == 3
    # assert datafile.nan_value_counts[1]    == 0
    # assert datafile.nan_value_counts[2]    == 1
    # assert datafile.nan_value_counts[3]    == 0


@pytest.mark.parametrize("unknown_row_group", [0, 1])
@pytest.mark.parametrize("null_count_is_missing", [False, True])
def test_unknown_row_group_null_count_is_omitted(unknown_row_group: int, null_count_is_missing: bool) -> None:
    schema = Schema(NestedField(1, "value", StringType()))
    arrow_schema = schema_to_pyarrow(schema)
    table = pa.table({"value": ["present", None]}, schema=arrow_schema)
    metadata_collector: list[Any] = []

    with (
        pa.BufferOutputStream() as output,
        pq.ParquetWriter(output, table.schema, metadata_collector=metadata_collector) as writer,
    ):
        writer.write_table(table, row_group_size=1)

    metadata = metadata_collector[0]
    assert metadata.num_row_groups == 2
    assert metadata.row_group(0).column(0).statistics.null_count == 0
    assert metadata.row_group(1).column(0).statistics.null_count == 1
    assert table.column("value").null_count == 1

    row_groups: list[Any] = []
    for index in range(metadata.num_row_groups):
        column = metadata.row_group(index).column(0)
        column_metadata = SimpleNamespace(
            data_page_offset=column.data_page_offset,
            dictionary_page_offset=column.dictionary_page_offset,
            has_dictionary_page=column.has_dictionary_page,
            path_in_schema=column.path_in_schema,
            total_compressed_size=column.total_compressed_size,
            num_values=column.num_values,
            is_stats_set=column.is_stats_set,
            statistics=SimpleNamespace(
                has_null_count=index != unknown_row_group or null_count_is_missing,
                null_count=(None if index == unknown_row_group and null_count_is_missing else column.statistics.null_count),
            ),
        )
        row_groups.append(SimpleNamespace(column=lambda _index, column=column_metadata: column))
    metadata_view = SimpleNamespace(
        num_row_groups=metadata.num_row_groups,
        num_columns=metadata.num_columns,
        num_rows=metadata.num_rows,
        row_group=lambda index: row_groups[index],
    )

    statistics = data_file_statistics_from_parquet_metadata(
        parquet_metadata=metadata_view,
        stats_columns=compute_statistics_plan(schema, {"write.metadata.metrics.default": "counts"}),
        parquet_column_mapping=parquet_path_to_id_mapping(schema),
    )
    assert statistics.null_value_counts == {}

    data_file = DataFile.from_args(
        file_path="file.parquet",
        file_format=FileFormat.PARQUET,
        partition=Record(),
        file_size_in_bytes=metadata.serialized_size,
        **statistics.to_serialized_dict(),
    )
    assert _InclusiveMetricsEvaluator(schema, IsNull("value")).eval(data_file)


def test_bounds() -> None:
    metadata, table_metadata = construct_test_table()

    schema = get_current_schema(table_metadata)
    statistics = data_file_statistics_from_parquet_metadata(
        parquet_metadata=metadata,
        stats_columns=compute_statistics_plan(schema, table_metadata.properties),
        parquet_column_mapping=parquet_path_to_id_mapping(schema),
    )
    datafile = DataFile.from_args(**statistics.to_serialized_dict())

    assert set(datafile.lower_bounds) == {1, 2, 9, 10}
    assert datafile.lower_bounds[1].decode() == "aaaaaaaaaaaaaaaa"
    assert datafile.lower_bounds[2] == STRUCT_FLOAT.pack(1.69)

    assert set(datafile.upper_bounds) == {1, 2, 9, 10}
    assert datafile.upper_bounds[1].decode() == "zzzzzzzzzzzzzzz{"
    assert datafile.upper_bounds[2] == STRUCT_FLOAT.pack(100)


def test_metrics_mode_parsing() -> None:
    assert match_metrics_mode("none") == MetricsMode(MetricModeTypes.NONE)
    assert match_metrics_mode("nOnE") == MetricsMode(MetricModeTypes.NONE)
    assert match_metrics_mode("counts") == MetricsMode(MetricModeTypes.COUNTS)
    assert match_metrics_mode("Counts") == MetricsMode(MetricModeTypes.COUNTS)
    assert match_metrics_mode("full") == MetricsMode(MetricModeTypes.FULL)
    assert match_metrics_mode("FuLl") == MetricsMode(MetricModeTypes.FULL)
    assert match_metrics_mode(" FuLl") == MetricsMode(MetricModeTypes.FULL)

    assert match_metrics_mode("truncate(16)") == MetricsMode(MetricModeTypes.TRUNCATE, 16)
    assert match_metrics_mode("trUncatE(16)") == MetricsMode(MetricModeTypes.TRUNCATE, 16)
    assert match_metrics_mode("trUncatE(7)") == MetricsMode(MetricModeTypes.TRUNCATE, 7)
    assert match_metrics_mode("trUncatE(07)") == MetricsMode(MetricModeTypes.TRUNCATE, 7)

    with pytest.raises(ValueError) as exc_info:
        match_metrics_mode("trUncatE(-7)")
    assert "Malformed truncate: trUncatE(-7)" in str(exc_info.value)

    with pytest.raises(ValueError) as exc_info:
        match_metrics_mode("trUncatE(0)")
    assert "Truncation length must be larger than 0" in str(exc_info.value)


@pytest.fixture(scope="module")
def schema_with_sort_and_partition() -> tuple[Schema, SortOrder, PartitionSpec]:
    schema = Schema(
        NestedField(1, "id", LongType(), False),
        NestedField(2, "category", StringType(), False),
        NestedField(3, "name", StringType(), False),
        NestedField(4, "ts", TimestampType(), False),
    )
    sort_order = SortOrder(SortField(source_id=3))
    partition_spec = PartitionSpec(
        PartitionField(2, 1000, IdentityTransform(), "category"),
        PartitionField(4, 1001, DayTransform(), "ts_day"),
        PartitionField(1, 1002, BucketTransform(16), "id_bucket"),
        spec_id=0,
        schema=schema,
    )
    return schema, sort_order, partition_spec


def test_statistics_plan_promotes_sort_column(schema_with_sort_and_partition: tuple[Schema, SortOrder, PartitionSpec]) -> None:
    schema, sort_order, partition_spec = schema_with_sort_and_partition

    for default_mode in ["none", "counts"]:
        plan = compute_statistics_plan(
            schema, {"write.metadata.metrics.default": default_mode}, sort_order=sort_order, partition_spec=partition_spec
        )
        assert plan[3].mode == MetricsMode(MetricModeTypes.TRUNCATE, 16)

    # A configured mode that already includes bounds is kept as is
    plan = compute_statistics_plan(
        schema, {"write.metadata.metrics.default": "truncate(32)"}, sort_order=sort_order, partition_spec=partition_spec
    )
    assert plan[3].mode == MetricsMode(MetricModeTypes.TRUNCATE, 32)

    plan = compute_statistics_plan(
        schema, {"write.metadata.metrics.default": "full"}, sort_order=sort_order, partition_spec=partition_spec
    )
    assert plan[3].mode == MetricsMode(MetricModeTypes.FULL)


def test_statistics_plan_sort_promotion_yields_to_column_mode(
    schema_with_sort_and_partition: tuple[Schema, SortOrder, PartitionSpec],
) -> None:
    schema, sort_order, partition_spec = schema_with_sort_and_partition

    for column_mode in ["none", "counts"]:
        plan = compute_statistics_plan(
            schema,
            {"write.metadata.metrics.default": "none", "write.metadata.metrics.column.name": column_mode},
            sort_order=sort_order,
            partition_spec=partition_spec,
        )
        assert plan[3].mode == match_metrics_mode(column_mode)


def test_statistics_plan_sort_column_keeps_configured_truncate(
    schema_with_sort_and_partition: tuple[Schema, SortOrder, PartitionSpec],
) -> None:
    schema, sort_order, partition_spec = schema_with_sort_and_partition

    # An explicit column mode wins over the sort promotion, which would otherwise give truncate(16)
    plan = compute_statistics_plan(
        schema,
        {"write.metadata.metrics.default": "none", "write.metadata.metrics.column.name": "truncate(4)"},
        sort_order=sort_order,
        partition_spec=partition_spec,
    )
    assert plan[3].mode == MetricsMode(MetricModeTypes.TRUNCATE, 4)


def test_statistics_plan_promotes_partition_columns(
    schema_with_sort_and_partition: tuple[Schema, SortOrder, PartitionSpec],
) -> None:
    schema, sort_order, partition_spec = schema_with_sort_and_partition

    plan = compute_statistics_plan(
        schema, {"write.metadata.metrics.default": "none"}, sort_order=sort_order, partition_spec=partition_spec
    )
    # Identity and day transforms preserve order, so their source columns are forced to full
    assert plan[2].mode == MetricsMode(MetricModeTypes.FULL)
    assert plan[4].mode == MetricsMode(MetricModeTypes.FULL)
    # Bucket does not preserve order, so its source column is not promoted
    assert plan[1].mode == MetricsMode(MetricModeTypes.NONE)


def test_statistics_plan_partition_promotion_overrides_column_mode(
    schema_with_sort_and_partition: tuple[Schema, SortOrder, PartitionSpec],
) -> None:
    schema, sort_order, partition_spec = schema_with_sort_and_partition

    plan = compute_statistics_plan(
        schema,
        {"write.metadata.metrics.default": "none", "write.metadata.metrics.column.category": "none"},
        sort_order=sort_order,
        partition_spec=partition_spec,
    )
    assert plan[2].mode == MetricsMode(MetricModeTypes.FULL)


def test_statistics_plan_sort_and_partition_column_is_full() -> None:
    schema = Schema(
        NestedField(1, "id", LongType(), False),
        NestedField(2, "category", StringType(), False),
    )
    sort_order = SortOrder(SortField(source_id=2))
    partition_spec = PartitionSpec(
        PartitionField(2, 1000, IdentityTransform(), "category"),
        spec_id=0,
        schema=schema,
    )

    plan = compute_statistics_plan(
        schema, {"write.metadata.metrics.default": "none"}, sort_order=sort_order, partition_spec=partition_spec
    )
    # The column is both a sort column and the source of an order-preserving partition field;
    # the partition promotion is applied last and forces full metrics
    assert plan[2].mode == MetricsMode(MetricModeTypes.FULL)
    assert plan[1].mode == MetricsMode(MetricModeTypes.NONE)


def test_statistics_plan_promotes_truncate_partition_column() -> None:
    schema = Schema(
        NestedField(1, "id", LongType(), False),
        NestedField(2, "category", StringType(), False),
    )
    partition_spec = PartitionSpec(
        PartitionField(2, 1000, TruncateTransform(10), "category_trunc"),
        spec_id=0,
        schema=schema,
    )

    plan = compute_statistics_plan(schema, {"write.metadata.metrics.default": "none"}, partition_spec=partition_spec)
    assert plan[2].mode == MetricsMode(MetricModeTypes.FULL)
    assert plan[1].mode == MetricsMode(MetricModeTypes.NONE)


def test_statistics_plan_without_sort_order_and_spec_unchanged(
    schema_with_sort_and_partition: tuple[Schema, SortOrder, PartitionSpec],
) -> None:
    schema, _, _ = schema_with_sort_and_partition

    plan = compute_statistics_plan(schema, {"write.metadata.metrics.default": "none"})
    for field_id in [1, 2, 3, 4]:
        assert plan[field_id].mode == MetricsMode(MetricModeTypes.NONE)


def test_statistics_plan_bucket_sort_field_not_promoted() -> None:
    schema = Schema(
        NestedField(1, "id", LongType(), False),
        NestedField(2, "name", StringType(), False),
    )
    sort_order = SortOrder(SortField(source_id=1, transform=BucketTransform(16)))

    plan = compute_statistics_plan(schema, {"write.metadata.metrics.default": "none"}, sort_order=sort_order)
    assert plan[1].mode == MetricsMode(MetricModeTypes.NONE)


def test_promoted_columns_collect_bounds() -> None:
    table_metadata = TableMetadataUtil.parse_obj(
        {
            "format-version": 2,
            "location": "s3://bucket/test/location",
            "last-column-id": 3,
            "current-schema-id": 0,
            "schemas": [
                {
                    "type": "struct",
                    "schema-id": 0,
                    "fields": [
                        {"id": 1, "name": "id", "required": False, "type": "long"},
                        {"id": 2, "name": "category", "required": False, "type": "string"},
                        {"id": 3, "name": "name", "required": False, "type": "string"},
                    ],
                },
            ],
            "default-spec-id": 0,
            "partition-specs": [
                {
                    "spec-id": 0,
                    "fields": [
                        {"source-id": 2, "field-id": 1000, "name": "category", "transform": "identity"},
                        {"source-id": 1, "field-id": 1001, "name": "id_bucket", "transform": "bucket[16]"},
                    ],
                },
            ],
            "default-sort-order-id": 1,
            "sort-orders": [
                {
                    "order-id": 1,
                    "fields": [{"source-id": 3, "transform": "identity", "direction": "asc", "null-order": "nulls-last"}],
                },
            ],
            "properties": {"write.metadata.metrics.default": "none"},
        }
    )
    schema = table_metadata.schema()

    table = pa.Table.from_pydict(
        {
            "id": [1, 2, 3],
            "category": ["bbbbbbbbbbbbbbbbbbbb", "aaaaaaaaaaaaaaaaaaaa", "cccccccccccccccccccc"],
            "name": ["zzzzzzzzzzzzzzzzzzzz", "aaaaaaaaaaaaaaaaaaaa", "mmmmmmmmmmmmmmmmmmmm"],
        },
        schema=schema_to_pyarrow(schema),
    )
    metadata_collector: list[Any] = []
    with pa.BufferOutputStream() as f:
        with pq.ParquetWriter(f, table.schema, metadata_collector=metadata_collector) as writer:
            writer.write_table(table)

    statistics = data_file_statistics_from_parquet_metadata(
        parquet_metadata=metadata_collector[0],
        stats_columns=compute_statistics_plan(
            schema, table_metadata.properties, sort_order=table_metadata.sort_order(), partition_spec=table_metadata.spec()
        ),
        parquet_column_mapping=parquet_path_to_id_mapping(schema),
    )
    datafile = DataFile.from_args(**statistics.to_serialized_dict())

    # The identity partition column collects full bounds, the sort column truncated bounds,
    # and the bucket partition column collects no bounds at all
    assert datafile.lower_bounds[2].decode() == "aaaaaaaaaaaaaaaaaaaa"
    assert datafile.upper_bounds[2].decode() == "cccccccccccccccccccc"
    assert datafile.lower_bounds[3].decode() == "aaaaaaaaaaaaaaaa"
    assert datafile.upper_bounds[3].decode() == "zzzzzzzzzzzzzzz{"
    assert 1 not in datafile.lower_bounds
    assert 1 not in datafile.upper_bounds


def test_metrics_mode_none() -> None:
    metadata, table_metadata = construct_test_table()

    schema = get_current_schema(table_metadata)
    table_metadata.properties["write.metadata.metrics.default"] = "none"
    statistics = data_file_statistics_from_parquet_metadata(
        parquet_metadata=metadata,
        stats_columns=compute_statistics_plan(schema, table_metadata.properties),
        parquet_column_mapping=parquet_path_to_id_mapping(schema),
    )
    datafile = DataFile.from_args(**statistics.to_serialized_dict())

    assert len(datafile.value_counts) == 0
    assert len(datafile.null_value_counts) == 0
    assert len(datafile.nan_value_counts) == 0
    assert len(datafile.lower_bounds) == 0
    assert len(datafile.upper_bounds) == 0


def test_metrics_mode_counts() -> None:
    metadata, table_metadata = construct_test_table()

    schema = get_current_schema(table_metadata)
    table_metadata.properties["write.metadata.metrics.default"] = "counts"
    statistics = data_file_statistics_from_parquet_metadata(
        parquet_metadata=metadata,
        stats_columns=compute_statistics_plan(schema, table_metadata.properties),
        parquet_column_mapping=parquet_path_to_id_mapping(schema),
    )
    datafile = DataFile.from_args(**statistics.to_serialized_dict())

    assert len(datafile.value_counts) == 7
    assert len(datafile.null_value_counts) == 7
    assert len(datafile.nan_value_counts) == 0
    assert len(datafile.lower_bounds) == 0
    assert len(datafile.upper_bounds) == 0


def test_metrics_mode_full() -> None:
    metadata, table_metadata = construct_test_table()

    schema = get_current_schema(table_metadata)
    table_metadata.properties["write.metadata.metrics.default"] = "full"
    statistics = data_file_statistics_from_parquet_metadata(
        parquet_metadata=metadata,
        stats_columns=compute_statistics_plan(schema, table_metadata.properties),
        parquet_column_mapping=parquet_path_to_id_mapping(schema),
    )
    datafile = DataFile.from_args(**statistics.to_serialized_dict())

    assert len(datafile.value_counts) == 7
    assert len(datafile.null_value_counts) == 7
    assert len(datafile.nan_value_counts) == 0

    assert set(datafile.lower_bounds) == {1, 2, 9, 10}
    assert datafile.lower_bounds[1].decode() == "aaaaaaaaaaaaaaaaaaaa"
    assert datafile.lower_bounds[2] == STRUCT_FLOAT.pack(1.69)

    assert set(datafile.upper_bounds) == {1, 2, 9, 10}
    assert datafile.upper_bounds[1].decode() == "zzzzzzzzzzzzzzzzzzzz"
    assert datafile.upper_bounds[2] == STRUCT_FLOAT.pack(100)


def test_metrics_mode_non_default_trunc() -> None:
    metadata, table_metadata = construct_test_table()

    schema = get_current_schema(table_metadata)
    table_metadata.properties["write.metadata.metrics.default"] = "truncate(2)"
    statistics = data_file_statistics_from_parquet_metadata(
        parquet_metadata=metadata,
        stats_columns=compute_statistics_plan(schema, table_metadata.properties),
        parquet_column_mapping=parquet_path_to_id_mapping(schema),
    )
    datafile = DataFile.from_args(**statistics.to_serialized_dict())

    assert len(datafile.value_counts) == 7
    assert len(datafile.null_value_counts) == 7
    assert len(datafile.nan_value_counts) == 0

    assert set(datafile.lower_bounds) == {1, 2, 9, 10}
    assert datafile.lower_bounds[1].decode() == "aa"
    assert datafile.lower_bounds[2] == STRUCT_FLOAT.pack(1.69)

    assert set(datafile.upper_bounds) == {1, 2, 9, 10}
    assert datafile.upper_bounds[1].decode() == "z{"
    assert datafile.upper_bounds[2] == STRUCT_FLOAT.pack(100)


def test_column_metrics_mode() -> None:
    metadata, table_metadata = construct_test_table()

    schema = get_current_schema(table_metadata)
    table_metadata.properties["write.metadata.metrics.default"] = "truncate(2)"
    table_metadata.properties["write.metadata.metrics.column.strings"] = "none"
    statistics = data_file_statistics_from_parquet_metadata(
        parquet_metadata=metadata,
        stats_columns=compute_statistics_plan(schema, table_metadata.properties),
        parquet_column_mapping=parquet_path_to_id_mapping(schema),
    )
    datafile = DataFile.from_args(**statistics.to_serialized_dict())

    assert len(datafile.value_counts) == 6
    assert len(datafile.null_value_counts) == 6
    assert len(datafile.nan_value_counts) == 0

    assert set(datafile.lower_bounds) == {2, 9, 10}
    assert datafile.lower_bounds[2] == STRUCT_FLOAT.pack(1.69)
    assert 1 not in datafile.lower_bounds

    assert set(datafile.upper_bounds) == {2, 9, 10}
    assert datafile.upper_bounds[2] == STRUCT_FLOAT.pack(100)
    assert 1 not in datafile.upper_bounds


def test_metrics_max_inferred_column_defaults_limits_stats() -> None:
    schema = Schema(
        NestedField(1, "a", IntegerType(), required=False),
        NestedField(2, "b", IntegerType(), required=False),
        NestedField(3, "c", IntegerType(), required=False),
    )

    plan = compute_statistics_plan(schema, {TableProperties.METRICS_MAX_INFERRED_COLUMN_DEFAULTS: "2"})

    assert plan[1].mode == MetricsMode(MetricModeTypes.FULL)
    assert plan[2].mode == MetricsMode(MetricModeTypes.FULL)
    assert plan[3].mode == MetricsMode(MetricModeTypes.NONE)


def test_metrics_max_inferred_column_defaults_keeps_column_overrides() -> None:
    schema = Schema(
        NestedField(1, "a", IntegerType(), required=False),
        NestedField(2, "b", IntegerType(), required=False),
        NestedField(3, "c", IntegerType(), required=False),
    )

    plan = compute_statistics_plan(
        schema,
        {
            TableProperties.METRICS_MAX_INFERRED_COLUMN_DEFAULTS: "1",
            f"{TableProperties.METRICS_MODE_COLUMN_CONF_PREFIX}.c": "full",
        },
    )

    assert plan[1].mode == MetricsMode(MetricModeTypes.FULL)
    assert plan[2].mode == MetricsMode(MetricModeTypes.NONE)
    assert plan[3].mode == MetricsMode(MetricModeTypes.FULL)


def test_metrics_max_inferred_column_defaults_keeps_columns_without_metrics() -> None:
    arrow_schema = pa.schema([pa.field(f"c{i}", pa.int32()) for i in range(3)])
    table = pa.table({f"c{i}": pa.array([i], pa.int32()) for i in range(3)})
    metadata_collector: list[Any] = []

    with pa.BufferOutputStream() as f, pq.ParquetWriter(f, arrow_schema, metadata_collector=metadata_collector) as writer:
        writer.write_table(table)

    schema = Schema(
        NestedField(1, "c0", IntegerType(), required=False),
        NestedField(2, "c1", IntegerType(), required=False),
        NestedField(3, "c2", IntegerType(), required=False),
    )

    statistics = data_file_statistics_from_parquet_metadata(
        parquet_metadata=metadata_collector[0],
        stats_columns=compute_statistics_plan(schema, {TableProperties.METRICS_MAX_INFERRED_COLUMN_DEFAULTS: "2"}),
        parquet_column_mapping=parquet_path_to_id_mapping(schema),
    )

    assert statistics.value_counts == {1: 1, 2: 1}
    assert statistics.null_value_counts == {1: 0, 2: 0}
    assert set(statistics.column_sizes) == {1, 2, 3}
    assert set(statistics.column_aggregates) == {1, 2}


def test_configured_metrics_default_is_not_limited() -> None:
    schema = Schema(
        NestedField(1, "a", IntegerType(), required=False),
        NestedField(2, "b", IntegerType(), required=False),
        NestedField(3, "c", IntegerType(), required=False),
    )

    plan = compute_statistics_plan(
        schema,
        {
            TableProperties.DEFAULT_WRITE_METRICS_MODE: "counts",
            TableProperties.METRICS_MAX_INFERRED_COLUMN_DEFAULTS: "1",
        },
    )

    assert plan[1].mode == MetricsMode(MetricModeTypes.COUNTS)
    assert plan[2].mode == MetricsMode(MetricModeTypes.COUNTS)
    assert plan[3].mode == MetricsMode(MetricModeTypes.COUNTS)


def test_negative_metrics_max_inferred_column_defaults_falls_back() -> None:
    schema = Schema(
        NestedField(1, "a", IntegerType(), required=False),
        NestedField(2, "b", IntegerType(), required=False),
        NestedField(3, "c", IntegerType(), required=False),
    )

    plan = compute_statistics_plan(schema, {TableProperties.METRICS_MAX_INFERRED_COLUMN_DEFAULTS: "-1"})

    assert plan[1].mode == MetricsMode(MetricModeTypes.FULL)
    assert plan[2].mode == MetricsMode(MetricModeTypes.FULL)
    assert plan[3].mode == MetricsMode(MetricModeTypes.FULL)


def test_top_level_column_with_dot_collects_bounds() -> None:
    arrow_schema = pa.schema([pa.field("a.b", pa.string())])
    table = pa.table({"a.b": pa.array(["apple", "banana"])})
    metadata_collector: list[Any] = []

    with pa.BufferOutputStream() as f, pq.ParquetWriter(f, arrow_schema, metadata_collector=metadata_collector) as writer:
        writer.write_table(table)

    schema = Schema(NestedField(1, "a.b", StringType(), required=False))
    stats_columns = compute_statistics_plan(schema, {})

    assert stats_columns[1].mode == MetricsMode(MetricModeTypes.TRUNCATE, 16)

    statistics = data_file_statistics_from_parquet_metadata(
        parquet_metadata=metadata_collector[0],
        stats_columns=stats_columns,
        parquet_column_mapping=parquet_path_to_id_mapping(schema),
    )

    assert statistics.column_aggregates[1].current_min == "apple"
    assert statistics.column_aggregates[1].current_max == "banana"


def construct_test_table_primitive_types() -> tuple[pq.FileMetaData, TableMetadata]:
    table_metadata = {
        "format-version": 2,
        "location": "s3://bucket/test/location",
        "last-column-id": 7,
        "current-schema-id": 0,
        "schemas": [
            {
                "type": "struct",
                "schema-id": 0,
                "fields": [
                    {"id": 1, "name": "booleans", "required": False, "type": "boolean"},
                    {"id": 2, "name": "ints", "required": False, "type": "int"},
                    {"id": 3, "name": "longs", "required": False, "type": "long"},
                    {"id": 4, "name": "floats", "required": False, "type": "float"},
                    {"id": 5, "name": "doubles", "required": False, "type": "double"},
                    {"id": 6, "name": "dates", "required": False, "type": "date"},
                    {"id": 7, "name": "times", "required": False, "type": "time"},
                    {"id": 8, "name": "timestamps", "required": False, "type": "timestamp"},
                    {"id": 9, "name": "timestamptzs", "required": False, "type": "timestamptz"},
                    {"id": 10, "name": "strings", "required": False, "type": "string"},
                    {"id": 11, "name": "uuids", "required": False, "type": "uuid"},
                    {"id": 12, "name": "binaries", "required": False, "type": "binary"},
                    {"id": 13, "name": "decimal8", "required": False, "type": "decimal(5, 2)"},
                    {"id": 14, "name": "decimal16", "required": False, "type": "decimal(16, 6)"},
                    {"id": 15, "name": "decimal32", "required": False, "type": "decimal(19, 6)"},
                    {"id": 16, "name": "empty_decimal8", "required": False, "type": "decimal(5, 2)"},
                    {"id": 17, "name": "empty_decimal16", "required": False, "type": "decimal(16, 6)"},
                    {"id": 18, "name": "empty_decimal32", "required": False, "type": "decimal(19, 6)"},
                ],
            },
        ],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "properties": {},
    }

    table_metadata = TableMetadataUtil.parse_obj(table_metadata)
    arrow_schema = schema_to_pyarrow(table_metadata.schemas[0])
    tz = timezone(timedelta(seconds=19800))

    booleans = [True, False]
    ints = [23, 89]
    longs = [54, 2]
    floats = [454.1223, 24342.29]
    doubles = [8542.12, -43.9]
    dates = [date(2022, 1, 2), date(2023, 2, 4)]
    times = [time(17, 30, 34), time(13, 21, 4)]
    timestamps = [datetime(2022, 1, 2, 17, 30, 34, 399), datetime(2023, 2, 4, 13, 21, 4, 354)]
    timestamptzs = [datetime(2022, 1, 2, 17, 30, 34, 399, tz), datetime(2023, 2, 4, 13, 21, 4, 354, tz)]
    strings = ["hello", "world"]
    uuids = [uuid.uuid3(uuid.NAMESPACE_DNS, "foo").bytes, uuid.uuid3(uuid.NAMESPACE_DNS, "bar").bytes]
    binaries = [b"hello", b"world"]
    decimal8 = pa.array([Decimal("123.45"), Decimal("678.91")], pa.decimal128(8, 2))
    decimal16 = pa.array([Decimal("12345679.123456"), Decimal("67891234.678912")], pa.decimal128(16, 6))
    decimal32 = pa.array([Decimal("1234567890123.123456"), Decimal("9876543210703.654321")], pa.decimal128(19, 6))
    empty_decimal8 = pa.array([None, None], pa.decimal128(8, 2))
    empty_decimal16 = pa.array([None, None], pa.decimal128(16, 6))
    empty_decimal32 = pa.array([None, None], pa.decimal128(19, 6))

    table = pa.Table.from_pydict(
        {
            "booleans": booleans,
            "ints": ints,
            "longs": longs,
            "floats": floats,
            "doubles": doubles,
            "dates": dates,
            "times": times,
            "timestamps": timestamps,
            "timestamptzs": timestamptzs,
            "strings": strings,
            "uuids": uuids,
            "binaries": binaries,
            "decimal8": decimal8,
            "decimal16": decimal16,
            "decimal32": decimal32,
            "empty_decimal8": empty_decimal8,
            "empty_decimal16": empty_decimal16,
            "empty_decimal32": empty_decimal32,
        },
        schema=arrow_schema,
    )

    metadata_collector: list[Any] = []

    with (
        pa.BufferOutputStream() as f,
        pq.ParquetWriter(f, table.schema, metadata_collector=metadata_collector, store_decimal_as_integer=True) as writer,
    ):
        writer.write_table(table)

    return metadata_collector[0], table_metadata


def test_metrics_primitive_types() -> None:
    metadata, table_metadata = construct_test_table_primitive_types()

    schema = get_current_schema(table_metadata)
    table_metadata.properties["write.metadata.metrics.default"] = "truncate(2)"
    statistics = data_file_statistics_from_parquet_metadata(
        parquet_metadata=metadata,
        stats_columns=compute_statistics_plan(schema, table_metadata.properties),
        parquet_column_mapping=parquet_path_to_id_mapping(schema),
    )
    datafile = DataFile.from_args(**statistics.to_serialized_dict())

    assert len(datafile.value_counts) == 18
    assert len(datafile.null_value_counts) == 18
    assert datafile.null_value_counts[13] != datafile.value_counts[13]
    assert datafile.null_value_counts[14] != datafile.value_counts[14]
    assert datafile.null_value_counts[15] != datafile.value_counts[15]
    assert datafile.null_value_counts[16] == datafile.value_counts[16]
    assert datafile.null_value_counts[17] == datafile.value_counts[17]
    assert datafile.null_value_counts[18] == datafile.value_counts[18]
    assert len(datafile.nan_value_counts) == 0

    tz = timezone(timedelta(seconds=19800))

    assert len(datafile.lower_bounds) == 15
    assert datafile.lower_bounds[1] == STRUCT_BOOL.pack(False)
    assert datafile.lower_bounds[2] == STRUCT_INT32.pack(23)
    assert datafile.lower_bounds[3] == STRUCT_INT64.pack(2)
    assert datafile.lower_bounds[4] == STRUCT_FLOAT.pack(454.1223)
    assert datafile.lower_bounds[5] == STRUCT_DOUBLE.pack(-43.9)
    assert datafile.lower_bounds[6] == STRUCT_INT32.pack(date_to_days(date(2022, 1, 2)))
    assert datafile.lower_bounds[7] == STRUCT_INT64.pack(time_to_micros(time(13, 21, 4)))
    assert datafile.lower_bounds[8] == STRUCT_INT64.pack(datetime_to_micros(datetime(2022, 1, 2, 17, 30, 34, 399)))
    assert datafile.lower_bounds[9] == STRUCT_INT64.pack(datetime_to_micros(datetime(2022, 1, 2, 17, 30, 34, 399, tz)))
    assert datafile.lower_bounds[10] == b"he"
    assert datafile.lower_bounds[11] == uuid.uuid3(uuid.NAMESPACE_DNS, "foo").bytes
    assert datafile.lower_bounds[12] == b"he"
    assert datafile.lower_bounds[13][::-1].ljust(4, b"\x00") == STRUCT_INT32.pack(12345)
    assert datafile.lower_bounds[14][::-1].ljust(8, b"\x00") == STRUCT_INT64.pack(12345679123456)
    assert str(int.from_bytes(datafile.lower_bounds[15], byteorder="big", signed=True)).encode("utf-8") == b"1234567890123123456"
    assert not any(key in datafile.lower_bounds for key in [16, 17, 18])

    assert len(datafile.upper_bounds) == 15
    assert datafile.upper_bounds[1] == STRUCT_BOOL.pack(True)
    assert datafile.upper_bounds[2] == STRUCT_INT32.pack(89)
    assert datafile.upper_bounds[3] == STRUCT_INT64.pack(54)
    assert datafile.upper_bounds[4] == STRUCT_FLOAT.pack(24342.29)
    assert datafile.upper_bounds[5] == STRUCT_DOUBLE.pack(8542.12)
    assert datafile.upper_bounds[6] == STRUCT_INT32.pack(date_to_days(date(2023, 2, 4)))
    assert datafile.upper_bounds[7] == STRUCT_INT64.pack(time_to_micros(time(17, 30, 34)))
    assert datafile.upper_bounds[8] == STRUCT_INT64.pack(datetime_to_micros(datetime(2023, 2, 4, 13, 21, 4, 354)))
    assert datafile.upper_bounds[9] == STRUCT_INT64.pack(datetime_to_micros(datetime(2023, 2, 4, 13, 21, 4, 354, tz)))
    assert datafile.upper_bounds[10] == b"wp"
    assert datafile.upper_bounds[11] == uuid.uuid3(uuid.NAMESPACE_DNS, "bar").bytes
    assert datafile.upper_bounds[12] == b"wp"
    assert datafile.upper_bounds[13][::-1].ljust(4, b"\x00") == STRUCT_INT32.pack(67891)
    assert datafile.upper_bounds[14][::-1].ljust(8, b"\x00") == STRUCT_INT64.pack(67891234678912)
    assert str(int.from_bytes(datafile.upper_bounds[15], byteorder="big", signed=True)).encode("utf-8") == b"9876543210703654321"
    assert not any(key in datafile.upper_bounds for key in [16, 17, 18])


@pytest.mark.parametrize(
    "type_name, values, expected",
    [
        # The limits of Python's date and datetime, 0001-01-01 and 9999-12-31
        ("date", pa.array([date.min, date.max]), (date_to_days(date.min), date_to_days(date.max))),
        (
            "timestamp",
            pa.array([datetime.min, datetime.max], pa.timestamp("us")),
            (datetime_to_micros(datetime.min), datetime_to_micros(datetime.max)),
        ),
        # One day or microsecond past those limits
        (
            "date",
            pa.array([date_to_days(date.min) - 1, 0, date_to_days(date.max) + 1], pa.int32()).cast(pa.date32()),
            (date_to_days(date.min) - 1, date_to_days(date.max) + 1),
        ),
        (
            "timestamp",
            pa.array([datetime_to_micros(datetime.min) - 1, 0, datetime_to_micros(datetime.max) + 1], pa.int64()).cast(
                pa.timestamp("us")
            ),
            (datetime_to_micros(datetime.min) - 1, datetime_to_micros(datetime.max) + 1),
        ),
        (
            "timestamptz",
            pa.array([datetime_to_micros(datetime.min) - 1, 0, datetime_to_micros(datetime.max) + 1], pa.int64()).cast(
                pa.timestamp("us", tz="UTC")
            ),
            (datetime_to_micros(datetime.min) - 1, datetime_to_micros(datetime.max) + 1),
        ),
        # 0001-01-01T00:00:00+01:00 is in year 0 in UTC
        (
            "timestamptz",
            pa.array(["2024-01-01T00:00:00+00:00", "0001-01-01T00:00:00+01:00"]).cast(pa.timestamp("us", tz="UTC")),
            (datetime_to_micros(datetime.min) - 3_600_000_000, 1_704_067_200_000_000),
        ),
        # TIMESTAMP(MILLIS) files, which add_files accepts, get bounds in micros
        ("timestamp", pa.array([-1, 7], pa.int64()).cast(pa.timestamp("ms")), (-1_000, 7_000)),
        (
            "timestamp",
            pa.array([datetime_to_micros(datetime.min) // 1_000 - 1, 7], pa.int64()).cast(pa.timestamp("ms")),
            (datetime_to_micros(datetime.min) - 1_000, 7_000),
        ),
        # TIME(MILLIS) gets the same scaling
        ("time", pa.array([1_000, 2_000], pa.time32("ms")), (1_000_000, 2_000_000)),
        # Nanoseconds, which datetime cannot hold either
        ("timestamp_ns", pa.array([1, 1_500], pa.int64()).cast(pa.timestamp("ns")), (1, 1_500)),
        ("timestamptz_ns", pa.array([1, 1_500], pa.int64()).cast(pa.timestamp("ns", tz="UTC")), (1, 1_500)),
    ],
)
def test_temporal_bounds_outside_python_range(type_name: str, values: pa.Array, expected: tuple[int, int]) -> None:
    schema = Schema(NestedField(1, "value", type_name, required=False), NestedField(2, "no_stats", type_name, required=False))
    table = pa.table({"value": values, "no_stats": values})
    metadata_collector: list[Any] = []
    with (
        pa.BufferOutputStream() as f,
        pq.ParquetWriter(f, table.schema, metadata_collector=metadata_collector, write_statistics=["value"]) as writer,
    ):
        # One row group per value, so the min and max come from different row groups
        writer.write_table(table, row_group_size=1)

    statistics = data_file_statistics_from_parquet_metadata(
        parquet_metadata=metadata_collector[0],
        stats_columns=compute_statistics_plan(schema, {}),
        parquet_column_mapping=parquet_path_to_id_mapping(schema),
    )
    datafile = DataFile.from_args(**statistics.to_serialized_dict())

    # Dates are stored as 4-byte ints and timestamps as 8-byte longs
    pack = STRUCT_INT32.pack if type_name == "date" else STRUCT_INT64.pack
    assert datafile.lower_bounds == {1: pack(expected[0])}
    assert datafile.upper_bounds == {1: pack(expected[1])}


def construct_test_table_invalid_upper_bound() -> tuple[pq.FileMetaData, TableMetadata]:
    table_metadata = {
        "format-version": 2,
        "location": "s3://bucket/test/location",
        "last-column-id": 7,
        "current-schema-id": 0,
        "schemas": [
            {
                "type": "struct",
                "schema-id": 0,
                "fields": [
                    {"id": 1, "name": "valid_upper_binary", "required": False, "type": "binary"},
                    {"id": 2, "name": "invalid_upper_binary", "required": False, "type": "binary"},
                    {"id": 3, "name": "valid_upper_string", "required": False, "type": "string"},
                    {"id": 4, "name": "invalid_upper_string", "required": False, "type": "string"},
                ],
            },
        ],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "properties": {},
    }

    table_metadata = TableMetadataUtil.parse_obj(table_metadata)
    arrow_schema = schema_to_pyarrow(table_metadata.schemas[0])

    valid_binaries = [b"\x00\x00\x00", b"\xff\xfe\x00"]
    invalid_binaries = [b"\x00\x00\x00", b"\xff\xff\x00"]

    valid_strings = ["\x00\x00\x00", "".join([chr(0x10FFFF), chr(0x10FFFE), chr(0x0)])]
    invalid_strings = ["\x00\x00\x00", "".join([chr(0x10FFFF), chr(0x10FFFF), chr(0x0)])]

    table = pa.Table.from_pydict(
        {
            "valid_upper_binary": valid_binaries,
            "invalid_upper_binary": invalid_binaries,
            "valid_upper_string": valid_strings,
            "invalid_upper_string": invalid_strings,
        },
        schema=arrow_schema,
    )

    metadata_collector: list[Any] = []

    with pa.BufferOutputStream() as f, pq.ParquetWriter(f, table.schema, metadata_collector=metadata_collector) as writer:
        writer.write_table(table)

    return metadata_collector[0], table_metadata


def test_metrics_invalid_upper_bound() -> None:
    metadata, table_metadata = construct_test_table_invalid_upper_bound()

    schema = get_current_schema(table_metadata)
    table_metadata.properties["write.metadata.metrics.default"] = "truncate(2)"
    statistics = data_file_statistics_from_parquet_metadata(
        parquet_metadata=metadata,
        stats_columns=compute_statistics_plan(schema, table_metadata.properties),
        parquet_column_mapping=parquet_path_to_id_mapping(schema),
    )
    datafile = DataFile.from_args(**statistics.to_serialized_dict())

    assert len(datafile.value_counts) == 4
    assert len(datafile.null_value_counts) == 4
    assert len(datafile.nan_value_counts) == 0

    assert len(datafile.lower_bounds) == 4
    assert datafile.lower_bounds[1] == b"\x00\x00"
    assert datafile.lower_bounds[2] == b"\x00\x00"
    assert datafile.lower_bounds[3] == b"\x00\x00"
    assert datafile.lower_bounds[4] == b"\x00\x00"

    assert len(datafile.upper_bounds) == 2
    assert datafile.upper_bounds[1] == b"\xff\xff"
    assert datafile.upper_bounds[3] == "".join([chr(0x10FFFF), chr(0x10FFFF)]).encode()


def test_bounds_absent_when_a_row_group_with_values_has_no_min_max() -> None:
    table_metadata = TableMetadataUtil.parse_obj(
        {
            "format-version": 2,
            "location": "s3://bucket/test/location",
            "last-column-id": 2,
            "current-schema-id": 0,
            "schemas": [
                {
                    "type": "struct",
                    "schema-id": 0,
                    "fields": [
                        {"id": 1, "name": "long_value", "required": False, "type": "string"},
                        {"id": 2, "name": "null_group", "required": False, "type": "string"},
                    ],
                },
            ],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "properties": {},
        }
    )
    table = pa.Table.from_pydict(
        {"long_value": ["a", "b", "c", "z" * 5000], "null_group": [None, None, "b", "c"]},
        schema=schema_to_pyarrow(table_metadata.schemas[0]),
    )
    metadata_collector: list[Any] = []
    with pa.BufferOutputStream() as f, pq.ParquetWriter(f, table.schema, metadata_collector=metadata_collector) as writer:
        writer.write_table(table, row_group_size=2)
    metadata = metadata_collector[0]

    # Parquet writes no min/max for a row group holding a value over 4 KB
    assert [metadata.row_group(r).column(0).statistics.has_min_max for r in range(2)] == [True, False]

    schema = get_current_schema(table_metadata)
    statistics = data_file_statistics_from_parquet_metadata(
        parquet_metadata=metadata,
        stats_columns=compute_statistics_plan(schema, table_metadata.properties),
        parquet_column_mapping=parquet_path_to_id_mapping(schema),
    )
    datafile = DataFile.from_args(**statistics.to_serialized_dict())

    assert datafile.null_value_counts == {1: 0, 2: 2}
    assert datafile.lower_bounds == {2: b"b"}
    assert datafile.upper_bounds == {2: b"c"}


def test_offsets() -> None:
    metadata, table_metadata = construct_test_table()

    schema = get_current_schema(table_metadata)
    statistics = data_file_statistics_from_parquet_metadata(
        parquet_metadata=metadata,
        stats_columns=compute_statistics_plan(schema, table_metadata.properties),
        parquet_column_mapping=parquet_path_to_id_mapping(schema),
    )
    datafile = DataFile.from_args(**statistics.to_serialized_dict())

    assert datafile.split_offsets is not None
    assert len(datafile.split_offsets) == 1
    assert datafile.split_offsets[0] == 4


def test_write_and_read_stats_schema(table_schema_nested: Schema) -> None:
    tbl = pa.Table.from_pydict(
        {
            "foo": ["a", "b"],
            "bar": [1, 2],
            "baz": [False, True],
            "qux": [["a", "b"], ["c", "d"]],
            "quux": [[("a", (("aa", 1), ("ab", 2)))], [("b", (("ba", 3), ("bb", 4)))]],
            "location": [[(52.377956, 4.897070), (4.897070, -122.431297)], [(43.618881, -116.215019), (41.881832, -87.623177)]],
            "person": [("Fokko", 33), ("Max", 42)],  # Possible data quality issue
        },
        schema=schema_to_pyarrow(table_schema_nested),
    )
    stats_columns = pre_order_visit(table_schema_nested, PyArrowStatisticsCollector(table_schema_nested, {}))

    visited_paths = []

    def file_visitor(written_file: Any) -> None:
        visited_paths.append(written_file)

    with tempfile.TemporaryDirectory() as tmpdir:
        pq.write_to_dataset(tbl, tmpdir, file_visitor=file_visitor)

    assert visited_paths[0].metadata.num_columns == len(stats_columns)


def test_stats_types(table_schema_nested: Schema) -> None:
    stats_columns = pre_order_visit(table_schema_nested, PyArrowStatisticsCollector(table_schema_nested, {}))

    # the field-ids should be sorted
    assert all(stats_columns[i].field_id <= stats_columns[i + 1].field_id for i in range(len(stats_columns) - 1))
    assert [col.iceberg_type for col in stats_columns] == [
        StringType(),
        IntegerType(),
        BooleanType(),
        StringType(),
        StringType(),
        StringType(),
        IntegerType(),
        FloatType(),
        FloatType(),
        StringType(),
        IntegerType(),
    ]


def test_read_missing_statistics() -> None:
    # write statistics for only for "strings" column
    metadata, table_metadata = construct_test_table(write_statistics=["strings"])

    # expect only "strings" column to have statistics in metadata
    # and all other columns to have no statistics
    for r in range(metadata.num_row_groups):
        for pos in range(metadata.num_columns):
            if metadata.row_group(r).column(pos).path_in_schema == "strings":
                assert metadata.row_group(r).column(pos).is_stats_set is True
                assert metadata.row_group(r).column(pos).statistics is not None
            else:
                assert metadata.row_group(r).column(pos).is_stats_set is False
                assert metadata.row_group(r).column(pos).statistics is None

    schema = get_current_schema(table_metadata)
    statistics = data_file_statistics_from_parquet_metadata(
        parquet_metadata=metadata,
        stats_columns=compute_statistics_plan(schema, table_metadata.properties),
        parquet_column_mapping=parquet_path_to_id_mapping(schema),
    )

    datafile = DataFile.from_args(**statistics.to_serialized_dict())

    # expect only "strings" column values to be reflected in the
    # upper_bound, lower_bound and null_value_counts props of datafile
    string_col_idx = 1
    assert len(datafile.lower_bounds) == 1
    assert datafile.lower_bounds[string_col_idx].decode() == "aaaaaaaaaaaaaaaa"
    assert len(datafile.upper_bounds) == 1
    assert datafile.upper_bounds[string_col_idx].decode() == "zzzzzzzzzzzzzzz{"
    assert len(datafile.null_value_counts) == 1
    assert datafile.null_value_counts[string_col_idx] == 1


def test_truncated_binary_upper_bound_drops_trailing_max_bytes() -> None:
    schema = Schema(NestedField(1, "bin_col", BinaryType(), required=False))
    table = pa.Table.from_pydict(
        {"bin_col": [b"\x00\x01\x02", b"\x01\xff\x02"]},
        schema=schema_to_pyarrow(schema),
    )
    metadata_collector: list[Any] = []
    with pa.BufferOutputStream() as f, pq.ParquetWriter(f, table.schema, metadata_collector=metadata_collector) as writer:
        writer.write_table(table)

    properties = {TableProperties.DEFAULT_WRITE_METRICS_MODE: "truncate(2)"}
    statistics = data_file_statistics_from_parquet_metadata(
        parquet_metadata=metadata_collector[0],
        stats_columns=compute_statistics_plan(schema, properties),
        parquet_column_mapping=parquet_path_to_id_mapping(schema),
    )
    datafile = DataFile.from_args(**statistics.to_serialized_dict())

    assert datafile.lower_bounds == {1: b"\x00\x01"}
    assert datafile.upper_bounds == {1: b"\x02"}
    assert _InclusiveMetricsEvaluator(schema, EqualTo("bin_col", b"\x01\xff\x02")).eval(datafile) is True
    assert _InclusiveMetricsEvaluator(schema, EqualTo("bin_col", b"\x02\x00")).eval(datafile) is False
    assert _InclusiveMetricsEvaluator(schema, GreaterThan("bin_col", b"\x02")).eval(datafile) is False


# This is commented out for now because write_to_dataset drops the partition
# columns making it harder to calculate the mapping from the column index to
# datatype id
#
# def test_dataset() -> pa.Buffer:

#     table_metadata = {
#         "format-version": 2,
#         "location": "s3://bucket/test/location",
#         "last-column-id": 7,
#         "current-schema-id": 0,
#         "schemas": [
#             {
#                 "type": "struct",
#                 "schema-id": 0,
#                 "fields": [
#                     {"id": 1, "name": "ints", "required": False, "type": "long"},
#                     {"id": 2, "name": "even", "required": False, "type": "boolean"},
#                 ],
#             },
#         ],
#         "default-spec-id": 0,
#         "partition-specs": [{"spec-id": 0, "fields": []}],
#         "properties": {},
#     }

#     table_metadata = TableMetadataUtil.parse_obj(table_metadata)
#     schema = schema_to_pyarrow(table_metadata.schemas[0])

#     _ints = [0, 2, 4, 8, 1, 3, 5, 7]
#     parity = [True, True, True, True, False, False, False, False]

#     table = pa.Table.from_pydict({"ints": _ints, "even": parity}, schema=schema)

#     visited_paths = []

#     def file_visitor(written_file: Any) -> None:
#         visited_paths.append(written_file)

#     with TemporaryDirectory() as tmpdir:
#         pq.write_to_dataset(table, tmpdir, partition_cols=["even"], file_visitor=file_visitor)

#     even = None
#     odd = None

#     assert len(visited_paths) == 2

#     for written_file in visited_paths:
#         df = DataFile()

#         fill_parquet_file_metadata(df, written_file.metadata, written_file.size, table_metadata)

#         if "even=true" in written_file.path:
#             even = df

#         if "even=false" in written_file.path:
#             odd = df

#     assert even is not None
#     assert odd is not None

#     assert len(even.value_counts) == 1
#     assert even.value_counts[1] == 4
#     assert len(even.lower_bounds) == 1
#     assert even.lower_bounds[1] == STRUCT_INT64.pack(0)
#     assert len(even.upper_bounds) == 1
#     assert even.upper_bounds[1] == STRUCT_INT64.pack(8)

#     assert len(odd.value_counts) == 1
#     assert odd.value_counts[1] == 4
#     assert len(odd.lower_bounds) == 1
#     assert odd.lower_bounds[1] == STRUCT_INT64.pack(1)
#     assert len(odd.upper_bounds) == 1
#     assert odd.upper_bounds[1] == STRUCT_INT64.pack(7)
