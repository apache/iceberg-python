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

"""Parametrized format writer tests, modeled after Java's BaseFormatModelTests."""

from pathlib import Path
from unittest.mock import patch

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import pytest

from pyiceberg.io.fileformat import FileFormatFactory, FileFormatModel
from pyiceberg.io.pyarrow import ParquetFormatModel, PyArrowFileIO, schema_to_pyarrow
from pyiceberg.manifest import FileFormat
from pyiceberg.schema import Schema
from pyiceberg.table import TableProperties
from pyiceberg.types import DoubleType, FloatType, ListType, LongType, MapType, NestedField, StringType, StructType


@pytest.fixture(params=FileFormatFactory.available_formats(), ids=lambda f: f.name.lower())
def format_model(request: pytest.FixtureRequest) -> FileFormatModel:
    return FileFormatFactory.get(request.param)


def test_parquet_registered() -> None:
    """ParquetFormatModel is registered in the factory."""
    model = FileFormatFactory.get(FileFormat.PARQUET)
    assert model.format == FileFormat.PARQUET
    assert model.file_extension() == "parquet"


def test_round_trip(
    format_model: FileFormatModel, table_schema_simple: Schema, arrow_table_simple: pa.Table, tmp_path: Path
) -> None:
    """Write a table and read it back, to verify equality and record count."""
    file_path = str(tmp_path / f"test.{format_model.file_extension()}")
    writer = format_model.create_writer(PyArrowFileIO().new_output(file_path), table_schema_simple, {})
    writer.write(arrow_table_simple)
    statistics = writer.close()

    result = ds.dataset(file_path).to_table()
    assert result.equals(arrow_table_simple)
    assert statistics.record_count == 3


def test_null_handling(format_model: FileFormatModel, table_schema_simple: Schema, tmp_path: Path) -> None:
    """Nullable columns produce correct null_value_counts in statistics."""
    table = pa.table(
        {
            "foo": ["a", None, "c"],  # field_id=1, optional
            "bar": pa.array([1, 2, 3], type=pa.int32()),  # field_id=2, required
            "baz": [True, False, True],  # field_id=3, optional
        }
    )
    file_path = str(tmp_path / f"test.{format_model.file_extension()}")
    writer = format_model.create_writer(PyArrowFileIO().new_output(file_path), table_schema_simple, {})
    writer.write(table)
    stats = writer.close()
    assert stats.record_count == 3
    assert stats.null_value_counts.get(1) == 1


def test_nan_value_counts(format_model: FileFormatModel, tmp_path: Path) -> None:
    """Float and double columns produce nan_value_counts, including nested and empty counts."""
    nan = float("nan")
    schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "f", FloatType(), required=False),
        NestedField(3, "d", DoubleType(), required=False),
        NestedField(4, "no_nans", DoubleType(), required=False),
        NestedField(5, "s", StructType(NestedField(6, "x", DoubleType(), required=False)), required=False),
        NestedField(7, "l", ListType(element_id=8, element_type=DoubleType(), element_required=False), required=False),
        NestedField(
            9,
            "m",
            MapType(key_id=10, key_type=StringType(), value_id=11, value_type=DoubleType(), value_required=False),
            required=False,
        ),
    )
    table = pa.Table.from_pylist(
        [
            {"id": 1, "f": nan, "d": nan, "no_nans": 1.0, "s": {"x": nan}, "l": [nan, 1.0], "m": {"a": nan}},
            {"id": 2, "f": 1.0, "d": nan, "no_nans": None, "s": None, "l": None, "m": None},
            {"id": 3, "f": None, "d": 2.0, "no_nans": 2.0, "s": {"x": 1.0}, "l": [nan, nan], "m": {"b": 1.0, "c": nan}},
        ],
        schema=schema_to_pyarrow(schema),
    )
    file_path = str(tmp_path / f"test.{format_model.file_extension()}")
    writer = format_model.create_writer(PyArrowFileIO().new_output(file_path), schema, {})
    writer.write(table)
    writer.write(table.slice(0, 1))
    stats = writer.close()

    assert stats.nan_value_counts == {2: 2, 3: 3, 4: 0, 6: 2, 8: 4, 11: 3}


def test_nan_value_counts_skip_values_below_null_struct(format_model: FileFormatModel, tmp_path: Path) -> None:
    """A NaN value below a null struct is not written, so it is not counted."""
    nan = float("nan")
    schema = Schema(NestedField(1, "s", StructType(NestedField(2, "x", DoubleType(), required=False)), required=False))
    arrow_schema = schema_to_pyarrow(schema)
    struct = pa.StructArray.from_arrays(
        [pa.array([nan, 1.0])], fields=list(arrow_schema.field("s").type), mask=pa.array([True, False])
    )
    file_path = str(tmp_path / f"test.{format_model.file_extension()}")
    writer = format_model.create_writer(PyArrowFileIO().new_output(file_path), schema, {})
    writer.write(pa.Table.from_arrays([struct], schema=arrow_schema))
    stats = writer.close()

    assert stats.nan_value_counts == {2: 0}


def test_context_manager_caches_result(
    format_model: FileFormatModel, table_schema_simple: Schema, arrow_table_simple: pa.Table, tmp_path: Path
) -> None:
    """writer.result() returns cached statistics after context manager exit."""
    file_path = str(tmp_path / f"test.{format_model.file_extension()}")
    writer = format_model.create_writer(PyArrowFileIO().new_output(file_path), table_schema_simple, {})
    with writer:
        writer.write(arrow_table_simple)
    assert writer.result().record_count == 3


def test_close_is_idempotent(
    format_model: FileFormatModel, table_schema_simple: Schema, arrow_table_simple: pa.Table, tmp_path: Path
) -> None:
    """Calling close() twice returns the same cached statistics object."""
    file_path = str(tmp_path / f"test.{format_model.file_extension()}")
    writer = format_model.create_writer(PyArrowFileIO().new_output(file_path), table_schema_simple, {})
    writer.write(arrow_table_simple)
    stats1 = writer.close()
    stats2 = writer.close()
    assert stats1 is stats2


def test_close_without_write_raises(format_model: FileFormatModel, table_schema_simple: Schema, tmp_path: Path) -> None:
    """Closing a writer that was never written to raises ValueError."""
    file_path = str(tmp_path / f"test.{format_model.file_extension()}")
    writer = format_model.create_writer(PyArrowFileIO().new_output(file_path), table_schema_simple, {})
    with pytest.raises(ValueError, match="Cannot close a writer that was never written to"):
        writer.close()


def test_parquet_writer_closes_output_stream_on_construction_failure(
    table_schema_simple: Schema,
    arrow_table_simple: pa.Table,
    tmp_path: Path,
) -> None:
    """ParquetWriter construction failure inside write() closes the opened output stream."""
    from unittest.mock import patch

    from pyiceberg.io.pyarrow import ParquetFormatModel

    file_path = str(tmp_path / "test.parquet")
    writer = ParquetFormatModel().create_writer(PyArrowFileIO().new_output(file_path), table_schema_simple, {})

    with (
        patch("pyiceberg.io.pyarrow.pq.ParquetWriter", side_effect=RuntimeError("simulated failure")),
        pytest.raises(RuntimeError, match="simulated failure"),
    ):
        writer.write(arrow_table_simple)

    assert writer._writer is None
    assert writer._fos is None


def test_parquet_format_model_adds_field_id_metadata() -> None:
    """ParquetFormatModel.add_field_metadata writes the Parquet field-id key when requested."""
    from pyiceberg.io.pyarrow import PYARROW_PARQUET_FIELD_ID_KEY, ParquetFormatModel

    field = NestedField(field_id=1, name="x", field_type=LongType(), required=True)

    metadata: dict[bytes, bytes] = {}
    ParquetFormatModel().add_field_metadata(field, metadata, include_field_ids=True)
    assert metadata == {PYARROW_PARQUET_FIELD_ID_KEY: b"1"}

    metadata_no_ids: dict[bytes, bytes] = {}
    ParquetFormatModel().add_field_metadata(field, metadata_no_ids, include_field_ids=False)
    assert metadata_no_ids == {}


def test_parquet_writer_accumulates_nan_value_counts(tmp_path: Path) -> None:
    """NaN counts from multiple write() calls are added together."""
    schema = Schema(NestedField(field_id=1, name="d", field_type=DoubleType(), required=False))
    arrow_schema = schema_to_pyarrow(schema, include_field_ids=True)
    file_path = str(tmp_path / "test.parquet")
    writer = ParquetFormatModel().create_writer(PyArrowFileIO().new_output(file_path), schema, {})

    writer.write(pa.Table.from_arrays([pa.array([float("nan"), float("nan")], type=pa.float64())], schema=arrow_schema))
    writer.write(pa.Table.from_arrays([pa.array([1.0, None], type=pa.float64())], schema=arrow_schema))
    statistics = writer.close()

    assert dict(statistics.nan_value_counts) == {1: 2}


def test_parquet_writer_skips_nan_counts_for_none_metrics_mode(tmp_path: Path) -> None:
    """A column with metrics mode none does not report a NaN count."""
    schema = Schema(
        NestedField(field_id=1, name="f", field_type=FloatType(), required=False),
        NestedField(field_id=2, name="d", field_type=DoubleType(), required=False),
    )
    arrow_schema = schema_to_pyarrow(schema, include_field_ids=True)
    file_path = str(tmp_path / "test.parquet")
    writer = ParquetFormatModel().create_writer(
        PyArrowFileIO().new_output(file_path), schema, {"write.metadata.metrics.column.f": "none"}
    )

    writer.write(
        pa.Table.from_arrays(
            [
                pa.array([float("nan"), 1.0], type=pa.float32()),
                pa.array([float("nan"), 1.0], type=pa.float64()),
            ],
            schema=arrow_schema,
        )
    )
    statistics = writer.close()

    assert dict(statistics.nan_value_counts) == {2: 1}


def test_parquet_writer_default_none_metrics_mode_reports_no_nan_counts(tmp_path: Path) -> None:
    """With metrics mode none as the default, no column reports a NaN count."""
    schema = Schema(NestedField(field_id=1, name="d", field_type=DoubleType(), required=False))
    arrow_schema = schema_to_pyarrow(schema, include_field_ids=True)
    file_path = str(tmp_path / "test.parquet")
    writer = ParquetFormatModel().create_writer(
        PyArrowFileIO().new_output(file_path), schema, {"write.metadata.metrics.default": "none"}
    )

    writer.write(pa.Table.from_arrays([pa.array([float("nan"), 1.0], type=pa.float64())], schema=arrow_schema))
    statistics = writer.close()

    assert dict(statistics.nan_value_counts) == {}


def test_parquet_writer_writes_bloom_filters_for_enabled_columns(tmp_path: Path) -> None:
    """Only the columns named in write.parquet.bloom-filter-enabled.column.* get a bloom filter."""
    schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "data", StringType(), required=False),
    )
    table = pa.table({"id": [1, 2, 3], "data": ["a", "b", "c"]})
    prefix = TableProperties.PARQUET_BLOOM_FILTER_COLUMN_ENABLED_PREFIX
    properties = {f"{prefix}.data": "true", f"{prefix}.id": "false"}
    file_path = tmp_path / "bloom.parquet"

    writer = ParquetFormatModel().create_writer(PyArrowFileIO().new_output(str(file_path)), schema, properties)
    writer.write(table)
    writer.close()

    row_group = pq.ParquetFile(file_path).metadata.row_group(0)
    columns = {row_group.column(index).path_in_schema: row_group.column(index) for index in range(row_group.num_columns)}

    assert columns["data"].bloom_filter_offset is not None
    assert columns["id"].bloom_filter_offset is None


def test_parquet_writer_bloom_filters_require_supported_pyarrow_version(tmp_path: Path) -> None:
    """An older pyarrow gets a warning and no bloom filter instead of an unknown writer option."""
    schema = Schema(NestedField(1, "data", StringType(), required=False))
    table = pa.table({"data": ["a", "b"]})
    properties = {f"{TableProperties.PARQUET_BLOOM_FILTER_COLUMN_ENABLED_PREFIX}.data": "true"}
    file_path = tmp_path / "bloom.parquet"

    with patch("pyiceberg.io.pyarrow.pa.__version__", "24.0.0"), pytest.warns(UserWarning, match="requires pyarrow >= 25.0.0"):
        writer = ParquetFormatModel().create_writer(PyArrowFileIO().new_output(str(file_path)), schema, properties)
        writer.write(table)
        writer.close()

    row_group = pq.ParquetFile(file_path).metadata.row_group(0)
    assert row_group.column(0).bloom_filter_offset is None
