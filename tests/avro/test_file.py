#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing,
#  software distributed under the License is distributed on an
#  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
#  KIND, either express or implied.  See the License for the
#  specific language governing permissions and limitations
#  under the License.
import importlib
import inspect
from _decimal import Decimal
from datetime import datetime
from enum import Enum
from tempfile import TemporaryDirectory
from typing import Any
from unittest.mock import patch
from uuid import UUID

import pytest
from fastavro import block_reader, reader, writer

import pyiceberg.avro.file as avro
from pyiceberg.avro.codecs.deflate import DeflateCodec
from pyiceberg.avro.codecs.zstandard_codec import ZStandardCodec
from pyiceberg.avro.file import DEFAULT_SYNC_INTERVAL, AvroFileHeader
from pyiceberg.conversions import to_bytes
from pyiceberg.exceptions import ResolveError
from pyiceberg.expressions import EqualTo
from pyiceberg.expressions.visitors import manifest_evaluator
from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.manifest import (
    DATA_FILE_TYPE,
    DEFAULT_BLOCK_SIZE,
    MANIFEST_ENTRY_SCHEMAS,
    MANIFEST_LIST_FILE_SCHEMAS,
    MANIFEST_LIST_FILE_STRUCTS,
    DataFile,
    DataFileContent,
    FileFormat,
    ManifestContent,
    ManifestEntry,
    ManifestEntryStatus,
    ManifestFile,
    PartitionFieldSummary,
    data_file_with_partition,
    manifest_entry_schema_with_data_file,
    read_manifest_list,
    write_manifest,
    write_manifest_list,
)
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.typedef import FrozenDict, Record, StructProtocol, TableVersion
from pyiceberg.types import (
    BinaryType,
    BooleanType,
    DateType,
    DecimalType,
    DoubleType,
    FixedType,
    FloatType,
    IntegerType,
    ListType,
    LongType,
    MapType,
    NestedField,
    StringType,
    StructType,
    TimestampNanoType,
    TimestampType,
    TimestamptzNanoType,
    TimestamptzType,
    TimeType,
    UUIDType,
)
from pyiceberg.utils import _zstd
from pyiceberg.utils.schema_conversion import AvroSchemaConversion


def get_deflate_compressor() -> None:
    header = AvroFileHeader(bytes(0), {"avro.codec": "deflate"}, bytes(16))
    assert header.compression_codec() == DeflateCodec


def get_null_compressor() -> None:
    header = AvroFileHeader(bytes(0), {"avro.codec": "null"}, bytes(16))
    assert header.compression_codec() is None


def test_missing_codec_is_null() -> None:
    # the Avro specification: a file without avro.codec is uncompressed (iceberg-rust writes such manifests)
    header = AvroFileHeader(bytes(0), {}, bytes(16))
    assert header.compression_codec() is None


def test_unknown_codec() -> None:
    header = AvroFileHeader(bytes(0), {"avro.codec": "unknown"}, bytes(16))

    with pytest.raises(ValueError) as exc_info:
        header.compression_codec()

    assert "Unsupported codec: unknown" in str(exc_info.value)


def test_missing_schema() -> None:
    header = AvroFileHeader(bytes(0), {}, bytes(16))

    with pytest.raises(ValueError) as exc_info:
        header.get_schema()

    assert "No schema found in Avro file headers" in str(exc_info.value)


def test_get_schema_reuses_conversion_for_identical_schema_strings() -> None:
    schema_string = (
        '{"type": "record", "name": "manifest_entry", "fields": ['
        '{"name": "status", "type": "int", "field-id": 0}, '
        '{"name": "snapshot_id", "type": ["null", "long"], "default": null, "field-id": 1}]}'
    )
    other_schema_string = (
        '{"type": "record", "name": "manifest_entry", "fields": [{"name": "status", "type": "int", "field-id": 0}]}'
    )

    header = AvroFileHeader(bytes(0), {"avro.schema": schema_string}, bytes(16))
    same_schema_header = AvroFileHeader(bytes(0), {"avro.schema": schema_string}, bytes(16))
    other_schema_header = AvroFileHeader(bytes(0), {"avro.schema": other_schema_string}, bytes(16))

    assert header.get_schema() == Schema(
        NestedField(field_id=0, name="status", field_type=IntegerType(), required=True),
        NestedField(field_id=1, name="snapshot_id", field_type=LongType(), required=False),
    )
    assert header.get_schema() is same_schema_header.get_schema()
    assert other_schema_header.get_schema() is not header.get_schema()


# helper function to serialize our objects to dicts to enable
# direct comparison with the dicts returned by fastavro
def todict(obj: Any) -> Any:
    if isinstance(obj, dict):
        data = []
        for k, v in obj.items():
            data.append({"key": k, "value": v})
        return data
    elif isinstance(obj, Enum):
        return obj.value
    elif hasattr(obj, "__iter__") and not isinstance(obj, str) and not isinstance(obj, bytes):
        return [todict(v) for v in obj]
    elif isinstance(obj, Record):
        return {key: todict(value) for key, value in inspect.getmembers(obj) if not callable(value) and not key.startswith("_")}
    else:
        return obj


def test_write_manifest_entry_with_iceberg_read_with_fastavro_v1() -> None:
    data_file = DataFile.from_args(
        content=DataFileContent.DATA,
        file_path="s3://some-path/some-file.parquet",
        file_format=FileFormat.PARQUET,
        partition=Record(),
        record_count=131327,
        file_size_in_bytes=220669226,
        column_sizes={1: 220661854},
        value_counts={1: 131327},
        null_value_counts={1: 0},
        nan_value_counts={},
        lower_bounds={1: b"aaaaaaaaaaaaaaaa"},
        upper_bounds={1: b"zzzzzzzzzzzzzzzz"},
        key_metadata=b"\xde\xad\xbe\xef",
        split_offsets=[4, 133697593],
        equality_ids=[],
        sort_order_id=4,
    )
    entry = ManifestEntry.from_args(
        status=ManifestEntryStatus.ADDED,
        snapshot_id=8638475580105682862,
        sequence_number=0,
        file_sequence_number=0,
        data_file=data_file,
    )

    additional_metadata = {"foo": "bar"}

    with TemporaryDirectory() as tmpdir:
        tmp_avro_file = tmpdir + "/manifest_entry.avro"

        with avro.AvroOutputFile[ManifestEntry](
            output_file=PyArrowFileIO().new_output(tmp_avro_file),
            file_schema=MANIFEST_ENTRY_SCHEMAS[1],
            schema_name="manifest_entry",
            record_schema=MANIFEST_ENTRY_SCHEMAS[2],
            metadata=additional_metadata,
        ) as out:
            out.write_block([entry])

        with open(tmp_avro_file, "rb") as fo:
            r = reader(fo=fo)

            for k, v in additional_metadata.items():
                assert k in r.metadata
                assert v == r.metadata[k]

            it = iter(r)

            fa_entry = next(it)

        v2_entry = todict(entry)

        # These are not written in V1
        del v2_entry["sequence_number"]
        del v2_entry["file_sequence_number"]
        del v2_entry["data_file"]["content"]
        del v2_entry["data_file"]["equality_ids"]
        for field in ("first_row_id", "referenced_data_file", "content_offset", "content_size_in_bytes"):
            del v2_entry["data_file"][field]

        # Required in V1
        v2_entry["data_file"]["block_size_in_bytes"] = DEFAULT_BLOCK_SIZE

        assert v2_entry == fa_entry


def test_write_manifest_entry_with_iceberg_read_with_fastavro_v2() -> None:
    data_file = DataFile.from_args(
        content=DataFileContent.DATA,
        file_path="s3://some-path/some-file.parquet",
        file_format=FileFormat.PARQUET,
        partition=Record(),
        record_count=131327,
        file_size_in_bytes=220669226,
        column_sizes={1: 220661854},
        value_counts={1: 131327},
        null_value_counts={1: 0},
        nan_value_counts={},
        lower_bounds={1: b"aaaaaaaaaaaaaaaa"},
        upper_bounds={1: b"zzzzzzzzzzzzzzzz"},
        key_metadata=b"\xde\xad\xbe\xef",
        split_offsets=[4, 133697593],
        equality_ids=[],
        sort_order_id=4,
    )
    entry = ManifestEntry.from_args(
        status=ManifestEntryStatus.ADDED,
        snapshot_id=8638475580105682862,
        sequence_number=0,
        file_sequence_number=0,
        data_file=data_file,
    )

    additional_metadata = {"foo": "bar"}

    with TemporaryDirectory() as tmpdir:
        tmp_avro_file = tmpdir + "/manifest_entry.avro"

        with avro.AvroOutputFile[ManifestEntry](
            output_file=PyArrowFileIO().new_output(tmp_avro_file),
            file_schema=MANIFEST_ENTRY_SCHEMAS[2],
            record_schema=MANIFEST_ENTRY_SCHEMAS[3],
            schema_name="manifest_entry",
            metadata=additional_metadata,
        ) as out:
            out.write_block([entry])

        with open(tmp_avro_file, "rb") as fo:
            r = reader(fo=fo)

            for k, v in additional_metadata.items():
                assert k in r.metadata
                assert v == r.metadata[k]

            it = iter(r)

            fa_entry = next(it)

        v2_entry = todict(entry)
        for field in ("first_row_id", "content_offset", "content_size_in_bytes"):
            del v2_entry["data_file"][field]

        assert v2_entry == fa_entry


def test_write_v2_referenced_data_file_with_fastavro() -> None:
    referenced_data_file = "s3://some-path/data-file.parquet"
    entry = ManifestEntry.from_args(
        status=ManifestEntryStatus.ADDED,
        snapshot_id=25,
        data_file=DataFile.from_args(
            content=DataFileContent.POSITION_DELETES,
            file_path="s3://some-path/delete-file.parquet",
            file_format=FileFormat.PARQUET,
            partition=Record(),
            record_count=3,
            file_size_in_bytes=47,
            referenced_data_file=referenced_data_file,
        ),
    )

    with TemporaryDirectory() as tmpdir:
        tmp_avro_file = tmpdir + "/manifest_entry.avro"
        with avro.AvroOutputFile[ManifestEntry](
            output_file=PyArrowFileIO().new_output(tmp_avro_file),
            file_schema=MANIFEST_ENTRY_SCHEMAS[2],
            record_schema=MANIFEST_ENTRY_SCHEMAS[3],
            schema_name="manifest_entry",
        ) as out:
            out.write_block([entry])

        with open(tmp_avro_file, "rb") as fo:
            fa_entry = next(reader(fo))

        assert fa_entry["data_file"]["referenced_data_file"] == referenced_data_file


@pytest.mark.parametrize("format_version", [1, 2])
def test_write_manifest_entry_with_fastavro_read_with_iceberg(format_version: TableVersion) -> None:
    common_data_file_args = {
        "file_path": "s3://some-path/some-file.parquet",
        "file_format": FileFormat.PARQUET,
        "partition": Record(),
        "record_count": 131327,
        "file_size_in_bytes": 220669226,
        "column_sizes": {1: 220661854},
        "value_counts": {1: 131327},
        "null_value_counts": {1: 0},
        "nan_value_counts": {},
        "lower_bounds": {1: b"aaaaaaaaaaaaaaaa"},
        "upper_bounds": {1: b"zzzzzzzzzzzzzzzz"},
        "key_metadata": b"\xde\xad\xbe\xef",
        "split_offsets": [4, 133697593],
        "sort_order_id": 4,
        "spec_id": 3,
    }
    data_file = DataFile.from_args(content=DataFileContent.DATA, **common_data_file_args)  # type: ignore
    assert data_file.spec_id == 3

    entry = ManifestEntry.from_args(
        status=ManifestEntryStatus.ADDED,
        snapshot_id=8638475580105682862,
        data_file=data_file,
    )

    with TemporaryDirectory() as tmpdir:
        tmp_avro_file = tmpdir + "/manifest_entry.avro"

        schema = AvroSchemaConversion().iceberg_to_avro(MANIFEST_ENTRY_SCHEMAS[format_version], schema_name="manifest_entry")

        with open(tmp_avro_file, "wb") as out:
            writer(out, schema, [todict(entry)])

        # Read as V2
        with avro.AvroFile[ManifestEntry](
            input_file=PyArrowFileIO().new_input(tmp_avro_file),
            read_schema=MANIFEST_ENTRY_SCHEMAS[2],
            read_types={-1: ManifestEntry, 2: DataFile},
        ) as avro_reader:
            it = iter(avro_reader)
            avro_entry = next(it)

            assert entry == avro_entry

        # Read as the original version
        with avro.AvroFile[ManifestEntry](
            input_file=PyArrowFileIO().new_input(tmp_avro_file),
            read_schema=MANIFEST_ENTRY_SCHEMAS[format_version],
            read_types={-1: ManifestEntry, 2: DataFile},
        ) as avro_reader:
            it = iter(avro_reader)
            avro_entry = next(it)

            if format_version == 1:
                data_file_v1 = DataFile.from_args(
                    _table_format_version=format_version,
                    block_size_in_bytes=DEFAULT_BLOCK_SIZE,
                    **common_data_file_args,  # type: ignore
                )

                assert avro_entry == ManifestEntry.from_args(
                    status=1,
                    snapshot_id=8638475580105682862,
                    data_file=data_file_v1,
                    _table_format_version=format_version,
                )
            elif format_version == 2:
                assert entry == avro_entry
            else:
                raise ValueError(f"Unsupported version: {format_version}")


def test_read_manifest_entry_with_unknown_nested_fields() -> None:
    # Writers may add fields to data_file that the read schema does not know; they must be skipped by field ID
    read_schema = MANIFEST_ENTRY_SCHEMAS[2]
    data_file_fields = list(read_schema.find_field("data_file").field_type.fields)
    unknown_fields = [
        NestedField(1250, "unknown_map", MapType(1260, IntegerType(), 1270, BinaryType()), required=False),
        NestedField(1280, "unknown_list", ListType(1290, LongType()), required=False),
        NestedField(
            1300,
            "unknown_struct",
            StructType(NestedField(1310, "inner_map", MapType(1320, IntegerType(), 1330, StringType()), required=False)),
            required=False,
        ),
    ]
    # Place the unknown fields before known ones to check that the decoder skips their bytes
    pos = next(i for i, field in enumerate(data_file_fields) if field.name == "lower_bounds")
    file_data_file = StructType(*data_file_fields[:pos], *unknown_fields, *data_file_fields[pos:])
    file_schema = Schema(
        *[
            NestedField(field.field_id, field.name, file_data_file, required=field.required)
            if field.name == "data_file"
            else field
            for field in read_schema.fields
        ]
    )

    data_file = DataFile.from_args(
        content=DataFileContent.DATA,
        file_path="s3://some-path/some-file.parquet",
        file_format=FileFormat.PARQUET,
        partition=Record(),
        record_count=131327,
        file_size_in_bytes=220669226,
        lower_bounds={1: b"aaaaaaaaaaaaaaaa"},
        upper_bounds={1: b"zzzzzzzzzzzzzzzz"},
        sort_order_id=4,
    )
    entry = ManifestEntry.from_args(status=ManifestEntryStatus.ADDED, snapshot_id=8638475580105682862, data_file=data_file)

    record = todict(entry)
    record["data_file"]["unknown_map"] = todict({1: b"\x01\x02"})
    record["data_file"]["unknown_list"] = [1, 2, 3]
    record["data_file"]["unknown_struct"] = {"inner_map": todict({2: "value"})}

    with TemporaryDirectory() as tmpdir:
        tmp_avro_file = tmpdir + "/manifest_entry.avro"
        with open(tmp_avro_file, "wb") as out:
            writer(out, AvroSchemaConversion().iceberg_to_avro(file_schema, schema_name="manifest_entry"), [record])

        with avro.AvroFile[ManifestEntry](
            input_file=PyArrowFileIO().new_input(tmp_avro_file),
            read_schema=read_schema,
            read_types={-1: ManifestEntry, 2: DataFile},
        ) as avro_reader:
            assert list(avro_reader) == [entry]


@pytest.mark.parametrize("is_required", [True, False])
def test_all_primitive_types(is_required: bool) -> None:
    all_primitives_schema = Schema(
        NestedField(field_id=1, name="field_fixed", field_type=FixedType(16), required=is_required),
        NestedField(field_id=2, name="field_decimal", field_type=DecimalType(6, 2), required=is_required),
        NestedField(field_id=3, name="field_bool", field_type=BooleanType(), required=is_required),
        NestedField(field_id=4, name="field_int", field_type=IntegerType(), required=True),
        NestedField(field_id=5, name="field_long", field_type=LongType(), required=is_required),
        NestedField(field_id=6, name="field_float", field_type=FloatType(), required=is_required),
        NestedField(field_id=7, name="field_double", field_type=DoubleType(), required=is_required),
        NestedField(field_id=8, name="field_date", field_type=DateType(), required=is_required),
        NestedField(field_id=9, name="field_time", field_type=TimeType(), required=is_required),
        NestedField(field_id=10, name="field_timestamp", field_type=TimestampType(), required=is_required),
        NestedField(field_id=11, name="field_timestamptz", field_type=TimestamptzType(), required=is_required),
        NestedField(field_id=12, name="field_string", field_type=StringType(), required=is_required),
        NestedField(field_id=13, name="field_uuid", field_type=UUIDType(), required=is_required),
        schema_id=1,
    )

    class AllPrimitivesRecord(Record):
        @property
        def field_fixed(self) -> bytes:
            return self._data[0]

        @property
        def field_decimal(self) -> Decimal:
            return self._data[1]

        @property
        def field_bool(self) -> bool:
            return self._data[2]

        @property
        def field_int(self) -> int:
            return self._data[3]

        @property
        def field_long(self) -> int:
            return self._data[4]

        @property
        def field_float(self) -> float:
            return self._data[5]

        @property
        def field_double(self) -> float:
            return self._data[6]

        @property
        def field_date(self) -> datetime:
            return self._data[7]

        @property
        def field_time(self) -> datetime:
            return self._data[8]

        @property
        def field_timestamp(self) -> datetime:
            return self._data[9]

        @property
        def field_timestamptz(self) -> datetime:
            return self._data[10]

        @property
        def field_string(self) -> str:
            return self._data[11]

        @property
        def field_uuid(self) -> UUID:
            return self._data[12]

    record = AllPrimitivesRecord(
        b"\x124Vx\x124Vx\x124Vx\x124Vx",
        Decimal("123.45"),
        True,
        123,
        429496729622,
        123.22000122070312,
        429496729622.314,
        19052,
        69922000000,
        1677629965000000,
        1677629965000000,
        "this is a sentence",
        UUID("12345678-1234-5678-1234-567812345678"),
    )

    with TemporaryDirectory() as tmpdir:
        tmp_avro_file = tmpdir + "/all_primitives.avro"
        # write to disk
        with avro.AvroOutputFile[AllPrimitivesRecord](
            PyArrowFileIO().new_output(tmp_avro_file), all_primitives_schema, "all_primitives_schema"
        ) as out:
            out.write_block([record])

        # read from disk
        with avro.AvroFile[AllPrimitivesRecord](
            PyArrowFileIO().new_input(tmp_avro_file),
            all_primitives_schema,
            {-1: AllPrimitivesRecord},
        ) as avro_reader:
            it = iter(avro_reader)
            avro_entry = next(it)

        # read with fastavro
        with open(tmp_avro_file, "rb") as fo:
            r = reader(fo=fo)
            it_fastavro = iter(r)
            avro_entry_read_with_fastavro = list(next(it_fastavro).values())

    for idx, field in enumerate(all_primitives_schema.as_struct()):
        assert record[idx] == avro_entry[idx], f"Invalid {field}"
        assert record[idx] == avro_entry_read_with_fastavro[idx], f"Invalid {field} read with fastavro"


def test_timestamp_nanos_round_trip() -> None:
    schema = Schema(
        NestedField(field_id=1, name="ts_ns", field_type=TimestampNanoType(), required=True),
        NestedField(field_id=2, name="tstz_ns", field_type=TimestamptzNanoType(), required=False),
        schema_id=1,
    )
    records = [
        Record(1677629965123456789, 1677629965123456789),
        Record(-1, None),
    ]

    with TemporaryDirectory() as tmpdir:
        tmp_avro_file = tmpdir + "/timestamp_nanos.avro"
        with avro.AvroOutputFile[Record](PyArrowFileIO().new_output(tmp_avro_file), schema, "timestamp_nanos") as out:
            out.write_block(records)

        with avro.AvroFile[Record](
            PyArrowFileIO().new_input(tmp_avro_file),
            schema,
            {-1: Record},
        ) as avro_reader:
            assert avro_reader.schema == schema
            assert list(avro_reader) == records


@pytest.mark.parametrize("codec", ["null", "deflate", "bzip2", "snappy"])
def test_compression_codec_interop_with_fastavro(codec: str) -> None:
    schema = Schema(
        NestedField(field_id=1, name="id", field_type=LongType(), required=True),
        NestedField(field_id=2, name="data", field_type=StringType(), required=True),
        schema_id=1,
    )
    rows = [{"id": idx, "data": f"value-{idx}"} for idx in range(100)]
    records = [Record(row["id"], row["data"]) for row in rows]

    with TemporaryDirectory() as tmpdir:
        # fastavro frames each block as the Avro spec defines, e.g. snappy blocks end with a CRC32 of the uncompressed data
        fastavro_file = tmpdir + "/fastavro.avro"
        with open(fastavro_file, "wb") as out:
            writer(out, AvroSchemaConversion().iceberg_to_avro(schema, schema_name="compressed"), rows, codec=codec)

        with avro.AvroFile[Record](PyArrowFileIO().new_input(fastavro_file), schema, {-1: Record}) as avro_reader:
            assert list(avro_reader) == records

        iceberg_file = tmpdir + "/iceberg.avro"
        with avro.AvroOutputFile[Record](
            PyArrowFileIO().new_output(iceberg_file), schema, "compressed", metadata={"avro.codec": codec}
        ) as out:
            out.write_block(records)

        with open(iceberg_file, "rb") as fo:
            fastavro_reader = reader(fo)
            assert fastavro_reader.codec == codec
            assert list(fastavro_reader) == rows


def manifest_entry(index: int) -> ManifestEntry:
    return ManifestEntry.from_args(
        status=ManifestEntryStatus.ADDED,
        snapshot_id=8638475580105682862,
        sequence_number=0,
        file_sequence_number=0,
        data_file=DataFile.from_args(
            content=DataFileContent.DATA,
            file_path=f"s3://some-path/some-file-{index}.parquet",
            file_format=FileFormat.PARQUET,
            partition=Record(),
            record_count=131327,
            file_size_in_bytes=220669226,
        ),
    )


@pytest.mark.parametrize("sync_interval", [0, -1])
def test_avro_output_file_rejects_non_positive_sync_interval(sync_interval: int) -> None:
    with TemporaryDirectory() as tmpdir:
        with pytest.raises(ValueError, match="Sync interval must be positive"):
            avro.AvroOutputFile[ManifestEntry](
                output_file=PyArrowFileIO().new_output(tmpdir + "/manifest_entry.avro"),
                file_schema=MANIFEST_ENTRY_SCHEMAS[2],
                schema_name="manifest_entry",
                sync_interval=sync_interval,
            )


def test_avro_output_file_writes_no_block_without_records() -> None:
    with TemporaryDirectory() as tmpdir:
        tmp_avro_file = tmpdir + "/manifest_entry.avro"

        with avro.AvroOutputFile[ManifestEntry](
            output_file=PyArrowFileIO().new_output(tmp_avro_file),
            file_schema=MANIFEST_ENTRY_SCHEMAS[2],
            schema_name="manifest_entry",
        ):
            pass

        with open(tmp_avro_file, "rb") as fo:
            assert list(block_reader(fo)) == []


@pytest.mark.parametrize("sync_interval", [1, DEFAULT_SYNC_INTERVAL])
def test_avro_output_file_round_trips_across_blocks(sync_interval: int) -> None:
    entries = [manifest_entry(index) for index in range(10)]

    with TemporaryDirectory() as tmpdir:
        tmp_avro_file = tmpdir + "/manifest_entry.avro"

        with avro.AvroOutputFile[ManifestEntry](
            output_file=PyArrowFileIO().new_output(tmp_avro_file),
            file_schema=MANIFEST_ENTRY_SCHEMAS[2],
            schema_name="manifest_entry",
            sync_interval=sync_interval,
        ) as out:
            for entry in entries:
                out.write_block([entry])

        with open(tmp_avro_file, "rb") as fo:
            blocks = [block.num_records for block in block_reader(fo)]

        with avro.AvroFile[ManifestEntry](
            input_file=PyArrowFileIO().new_input(tmp_avro_file),
            read_schema=MANIFEST_ENTRY_SCHEMAS[2],
            read_types={-1: ManifestEntry, 2: DataFile},
        ) as avro_reader:
            read_entries = list(avro_reader)

    if sync_interval == 1:
        # A record that on its own reaches the sync interval is flushed as its own block
        assert blocks == [1] * len(entries)
    else:
        assert blocks == [len(entries)]
    assert [entry.data_file.file_path for entry in read_entries] == [entry.data_file.file_path for entry in entries]


def test_avro_output_file_tell_includes_buffered_records() -> None:
    with TemporaryDirectory() as tmpdir:
        with avro.AvroOutputFile[ManifestEntry](
            output_file=PyArrowFileIO().new_output(tmpdir + "/manifest_entry.avro"),
            file_schema=MANIFEST_ENTRY_SCHEMAS[2],
            schema_name="manifest_entry",
        ) as out:
            after_header = out.tell()
            out.write_block([manifest_entry(0)])

            assert out.tell() > after_header


def test_zstd_fallback_when_stdlib_missing() -> None:
    zstandard = pytest.importorskip("zstandard")

    try:
        with patch.dict("sys.modules", {"compression": None, "compression.zstd": None}):
            importlib.reload(_zstd)
            assert _zstd.ZstdError is zstandard.ZstdError
            data = b"hello iceberg" * 100
            assert _zstd.decompress(_zstd.compress(data)) == data
    finally:
        importlib.reload(_zstd)


def test_zstd_roundtrip() -> None:
    data = b"hello iceberg" * 100
    compressed, size = ZStandardCodec.compress(data)

    assert size == len(compressed)
    assert ZStandardCodec.decompress(compressed) == data
    assert _zstd.decompress(_zstd.compress(data)) == data


def test_zstd_decompress_truncated_frame() -> None:
    compressed, _ = ZStandardCodec.compress(b"hello iceberg" * 100)

    with pytest.raises(_zstd.ZstdError):
        ZStandardCodec.decompress(compressed[:-1])


def test_zstd_decompress_empty_input() -> None:
    with pytest.raises(_zstd.ZstdError):
        ZStandardCodec.decompress(b"")


def test_zstd_decompress_concatenated_frames() -> None:
    first, _ = ZStandardCodec.compress(b"first")
    second, _ = ZStandardCodec.compress(b"second")

    assert ZStandardCodec.decompress(first + second) == b"firstsecond"
    with pytest.raises(_zstd.ZstdError):
        ZStandardCodec.decompress(first + second[:-1])


def _sample_data_file(
    partition: Any = None,
    _table_format_version: TableVersion = 3,
    *,
    spec_id: int | None = None,
    struct: StructType | None = None,
    **extra: Any,
) -> DataFile:
    base: dict[str, Any] = {
        "file_path": "s3://bucket/data.parquet",
        "file_format": FileFormat.PARQUET,
        "partition": Record() if partition is None else partition,
        "record_count": 5,
        "file_size_in_bytes": 256,
        **({"content": DataFileContent.DATA} if _table_format_version >= 2 else {}),
    }
    args = base | extra
    if struct is not None:
        df = DataFile._bind(struct, **args)
        if spec_id is not None:
            df.spec_id = spec_id
        return df
    return DataFile.from_args(_table_format_version, spec_id=spec_id, **args)


_UNSET: Any = object()


def _sample_manifest_file(partitions: Any = _UNSET, _table_format_version: TableVersion = 3, **extra: Any) -> ManifestFile:
    base: dict[str, Any] = {
        "manifest_path": "s3://bucket/manifest.avro",
        "manifest_length": 123,
        "partition_spec_id": 1,
        "added_snapshot_id": 55,
        "added_files_count": 1,
        "existing_files_count": 0,
        "deleted_files_count": 0,
        "added_rows_count": 10,
        "existing_rows_count": 0,
        "deleted_rows_count": 0,
        "partitions": [] if partitions is _UNSET else partitions,
    }
    if _table_format_version >= 2:
        base |= {"content": ManifestContent.DATA, "sequence_number": 4, "min_sequence_number": 2}
    return ManifestFile.from_args(_table_format_version, **(base | extra))


def _write_read_avro(
    io: PyArrowFileIO, path: str, file_schema: Schema, schema_name: str, objs: list[Any], **read_kw: Any
) -> list[Any]:
    with avro.AvroOutputFile[Any](io.new_output(path), file_schema, schema_name) as out:
        out.write_block(objs)
    with avro.AvroFile[Any](io.new_input(path), **read_kw) as avro_reader:
        return list(avro_reader)


_DF_KW: dict[str, Any] = {
    "read_types": {-1: ManifestEntry, 2: DataFile},
    "read_enums": {0: ManifestEntryStatus, 101: FileFormat, 134: DataFileContent},
}
_ML_KW: dict[str, Any] = {
    "read_types": {-1: ManifestFile, 508: PartitionFieldSummary},
    "read_enums": {517: ManifestContent},
}


def test_avro_output_file_infers_schema_from_v3_records_for_v1_and_v2() -> None:
    io = PyArrowFileIO()
    part_type = StructType(
        NestedField(1000, "p_int", IntegerType(), required=False), NestedField(1001, "p_str", StringType(), required=False)
    )
    spec = PartitionSpec(
        PartitionField(1, 1000, IdentityTransform(), "p_int"), PartitionField(2, 1001, IdentityTransform(), "p_str")
    )
    table_schema = Schema(NestedField(1, "p_int", IntegerType()), NestedField(2, "p_str", StringType()))
    with TemporaryDirectory() as tmpdir:
        df_v3 = _sample_data_file(
            content=DataFileContent.POSITION_DELETES, first_row_id=99, referenced_data_file="s3://b/d.parquet"
        )
        read_df = _write_read_avro(
            io,
            f"{tmpdir}/df_v2.avro",
            Schema(*DATA_FILE_TYPE[2].fields),
            "data_file",
            [df_v3],
            read_schema=Schema(*DATA_FILE_TYPE[3].fields),
            read_types={-1: DataFile},
            read_enums={101: FileFormat, 134: DataFileContent},
        )[0]
        assert (read_df.referenced_data_file, read_df.first_row_id) == ("s3://b/d.parquet", None)

        for version in (1, 2):
            entry_path = f"{tmpdir}/me_v{version}.avro"
            df_c = DataFileContent.POSITION_DELETES if version == 2 else DataFileContent.DATA
            entries = [
                ManifestEntry.from_args(
                    status=ManifestEntryStatus.ADDED,
                    snapshot_id=10,
                    sequence_number=2,
                    file_sequence_number=2,
                    data_file=_sample_data_file(content=df_c, file_path=p, partition=pt, referenced_data_file=ref),
                )
                for p, pt, ref in (
                    (f"s3://b/pos-{version}.parquet", Record(7, "alpha"), "s3://b/ref-1.parquet"),
                    (f"s3://b/b-{version}.parquet", Record._bind(part_type, p_int=8, p_str="beta"), "s3://b/ref-2.parquet"),
                )
            ]
            me_sch = manifest_entry_schema_with_data_file(version, data_file_with_partition(part_type, version))
            me_v3 = manifest_entry_schema_with_data_file(3, data_file_with_partition(part_type, 3))
            read_entries = _write_read_avro(io, entry_path, me_sch, "manifest_entry", entries, read_schema=me_v3, **_DF_KW)
            with avro.AvroFile[ManifestEntry](io.new_input(entry_path), read_schema=None, **_DF_KW) as unproj_r:
                unproj_entries = list(unproj_r)
            for got in (read_entries, unproj_entries):
                assert [(g.data_file.partition[0], g.data_file.partition[1]) for g in got] == [(7, "alpha"), (8, "beta")]
                expected_refs = ("s3://b/ref-1.parquet", "s3://b/ref-2.parquet") if version == 2 else (None, None)
                assert tuple(g.data_file.referenced_data_file for g in got) == expected_refs
            assert unproj_entries[0]._struct is not None and unproj_entries[0].data_file.partition._struct == part_type
            assert unproj_entries[0].sequence_number == (None if version == 1 else 2)

            ml_path = f"{tmpdir}/ml_v{version}.avro"
            s0 = PartitionFieldSummary.from_args(
                contains_null=False, contains_nan=False, lower_bound=b"\x01", upper_bound=b"\x05"
            )
            mf = _sample_manifest_file(
                manifest_path=f"s3://b/m-v{version}.avro",
                first_row_id=900,
                partitions=[s0, PartitionFieldSummary(True, False, None, None)],
            )
            read_mf = _write_read_avro(
                io,
                ml_path,
                MANIFEST_LIST_FILE_SCHEMAS[version],
                "manifest_file",
                [mf],
                read_schema=MANIFEST_LIST_FILE_SCHEMAS[3],
                **_ML_KW,
            )[0]
            with avro.AvroFile[ManifestFile](io.new_input(ml_path), read_schema=None, **_ML_KW) as unproj_ml:
                unproj_mf = next(iter(unproj_ml))
            assert unproj_mf._struct is not None and unproj_mf.sequence_number == (0 if version == 1 else 4)
            for got_mf in (read_mf, unproj_mf):
                assert (got_mf.manifest_path, got_mf.added_snapshot_id, got_mf.first_row_id) == (mf.manifest_path, 55, None)
                assert got_mf.partitions is not None and len(got_mf.partitions) == 2
                assert got_mf.partitions[0].lower_bound == b"\x01" and got_mf.partitions[1].contains_null is True
            assert unproj_mf.partitions is not None and unproj_mf.partitions[0]._struct is not None

            # Positional 15- and 16-field ManifestFile and 5-field ManifestEntry / 20-field DataFile work on v1 and v2
            pos_ml, pos_m = f"{tmpdir}/pos_ml_v{version}.avro", f"{tmpdir}/pos_m_v{version}.avro"
            s_pos = [PartitionFieldSummary(False, False, b"\x02", b"\x04")]
            mf_mid = (222, 1, ManifestContent.DATA, 4, 2, 55, 1, 0, 0, 10, 0, 0, s_pos)
            pos_mfs = [ManifestFile(f"s3://b/pos-ml-{version}-{len(t)}.avro", *mf_mid, *t) for t in ((None,), (None, 900))]
            with write_manifest_list(version, io.new_output(pos_ml), 55, None, 4 if version == 2 else None, "null") as ml_w:
                ml_w.add_manifests(pos_mfs)
            assert [(m.manifest_path, m.manifest_length) for m in read_manifest_list(io.new_input(pos_ml))] == [
                (m.manifest_path, 222) for m in pos_mfs
            ]
            pos_df = DataFile(
                DataFileContent.DATA, f"s3://b/p{version}.parquet", FileFormat.PARQUET, Record(7, "z"), 5, 256, *([None] * 14)
            )
            with write_manifest(version, spec, table_schema, io.new_output(pos_m), 55, "null") as m_writer:
                m_writer.add_entry(ManifestEntry(ManifestEntryStatus.ADDED, 55, 4, 4, pos_df))
            with avro.AvroFile[ManifestEntry](io.new_input(pos_m), **_DF_KW) as m_reader:
                got_pe = next(iter(m_reader))
            assert (got_pe.data_file.file_path, got_pe.data_file.partition[0], got_pe.data_file.partition[1]) == (
                pos_df.file_path,
                7,
                "z",
            )


def test_avro_output_file_rejects_incompatible_record_schemas() -> None:
    io = PyArrowFileIO()
    with TemporaryDirectory() as tmpdir:
        file_schema = Schema(NestedField(1, "val", IntegerType(), required=True))
        bad_prim = Record._bind(StructType(NestedField(1, "val", StringType(), required=True)), val="oops")
        with avro.AvroOutputFile[Record](io.new_output(f"{tmpdir}/bad_prim.avro"), file_schema, "bad_prim") as out:
            with pytest.raises(ResolveError):
                out.write_block([bad_prim])

        req_schema = Schema(NestedField(1, "a", IntegerType(), required=True), NestedField(2, "b", StringType(), required=True))
        missing_req = Record._bind(StructType(NestedField(1, "a", IntegerType(), required=True)), a=1)
        with avro.AvroOutputFile[Record](io.new_output(f"{tmpdir}/missing_req.avro"), req_schema, "missing_req") as out:
            with pytest.raises(ValueError, match="Field is required, and there is no write default"):
                out.write_block([missing_req])

        part_type = StructType(
            NestedField(1000, "p1", IntegerType(), required=False), NestedField(1001, "p2", StringType(), required=False)
        )
        with avro.AvroOutputFile[DataFile](
            io.new_output(f"{tmpdir}/bad_part.avro"), Schema(*data_file_with_partition(part_type, 2).fields), "data_file"
        ) as out:
            out.write_block([_sample_data_file(partition=Record(1, "ok"))])
            with pytest.raises(ResolveError, match="Record for field 'partition' has 1 fields, expected 2"):
                out.write_block([_sample_data_file(partition=Record(1))])

        elem_a = StructType(NestedField(11, "x", IntegerType(), required=True))
        elem_b = StructType(NestedField(11, "x", StringType(), required=True))
        rec_a, rec_b = Record._bind(elem_a, x=1), Record._bind(elem_b, x="two")
        list_t = ListType(12, element_type=StructType(), element_required=True)
        map_t = MapType(21, StringType(), 22, StructType(), value_required=True)
        kmap_t = MapType(31, StructType(), 32, IntegerType(), value_required=True)
        list_schema = Schema(NestedField(10, "items", list_t, required=True))
        map_schema = Schema(NestedField(20, "items", map_t, required=True))
        key_map_schema = Schema(NestedField(30, "items", kmap_t, required=True))
        for idx, (sch, val, msg) in enumerate(
            (
                (list_schema, [rec_a, rec_b], "Mixed record schemas in list field 'items'"),
                (map_schema, {"a": rec_a, "b": rec_b}, "Mixed record schemas in map field 'items'"),
                (key_map_schema, {rec_a: 1, rec_b: 2}, "Mixed record schemas in map keys of 'items'"),
                (list_schema, 123, "Expected sequence for list field 'items'"),
                (map_schema, 123, "Expected mapping for map field 'items'"),
            )
        ):
            with avro.AvroOutputFile[Record](io.new_output(f"{tmpdir}/bad_{idx}.avro"), sch, "mixed") as out:
                with pytest.raises(ResolveError, match=msg):
                    out.write_block([Record._bind(sch.as_struct(), items=val)])

        list_file_t = ListType(12, element_type=elem_a, element_required=True)
        list_file_schema = Schema(NestedField(10, "items", list_file_t, required=True))
        with avro.AvroOutputFile[Record](io.new_output(f"{tmpdir}/empty_after.avro"), list_file_schema, "items") as out:
            out.write_block([Record._bind(list_schema.as_struct(), items=[rec_a])])
            assert out._last_matcher is not None
            with pytest.raises(ValueError, match="Field is required, and there is no write default"):
                out.write_block([Record._bind(list_schema.as_struct(), items=[])])


def test_avro_output_file_writer_cache_resolves_reordered_nested_structs() -> None:
    io = PyArrowFileIO()
    part_ab = StructType(
        NestedField(1000, "p1", IntegerType(), required=False), NestedField(1001, "p2", StringType(), required=False)
    )
    part_ba = StructType(
        NestedField(1001, "p2", StringType(), required=False), NestedField(1000, "p1", IntegerType(), required=False)
    )
    file_schema = Schema(*data_file_with_partition(part_ab, 2).fields)
    df_ab = _sample_data_file(file_path="s3://bucket/ab.parquet", partition=Record._bind(part_ab, p1=10, p2="first"))
    df_ba = _sample_data_file(file_path="s3://bucket/ba.parquet", partition=Record._bind(part_ba, p2="second", p1=20))
    with TemporaryDirectory() as tmpdir:
        path = f"{tmpdir}/reordered_part.avro"
        with avro.AvroOutputFile[DataFile](io.new_output(path), file_schema, "data_file") as out:
            out.write_block([df_ab, df_ba])
            assert len({id(writer_obj) for writer_obj in out._writers.values()}) == 2
        with avro.AvroFile[DataFile](
            io.new_input(path), read_types={-1: DataFile}, read_enums={101: FileFormat, 134: DataFileContent}
        ) as reader_obj:
            assert [(r.partition[0], r.partition[1]) for r in reader_obj] == [(10, "first"), (20, "second")]

        # Map with reordered struct keys and FrozenDict after None resolves key fields accurately
        key_ab = StructType(NestedField(1, "a", IntegerType(), required=True), NestedField(2, "b", IntegerType(), required=True))
        key_ba = StructType(NestedField(2, "b", IntegerType(), required=True), NestedField(1, "a", IntegerType(), required=True))
        kmap_schema = Schema(NestedField(10, "m", MapType(11, key_ab, 12, IntegerType(), value_required=True), required=False))
        kmap_rows = [
            Record._bind(kmap_schema.as_struct(), m=None),
            Record._bind(kmap_schema.as_struct(), m=FrozenDict({Record._bind(key_ba, b=2, a=1): 10})),
            Record._bind(kmap_schema.as_struct(), m={Record._bind(key_ab, a=3, b=4): 20}),
        ]
        decoded_kmaps = _write_read_avro(io, f"{tmpdir}/kmap.avro", kmap_schema, "kmap", kmap_rows)
        assert [None if r[0] is None else {(k[0], k[1]): v for k, v in r[0].items()} for r in decoded_kmaps] == [
            None,
            {(1, 2): 10},
            {(3, 4): 20},
        ]

        # Cached None list field followed by a tuple of reordered PartitionFieldSummary preserves bounds
        reordered_summary = StructType(
            NestedField(509, "contains_null", BooleanType(), required=True),
            NestedField(518, "contains_nan", BooleanType(), required=False),
            NestedField(511, "upper_bound", BinaryType(), required=False),
            NestedField(510, "lower_bound", BinaryType(), required=False),
        )
        reordered_rec = PartitionFieldSummary._bind(
            reordered_summary, contains_null=False, contains_nan=False, upper_bound=b"\x09", lower_bound=b"\x01"
        )
        decoded_mfs = _write_read_avro(
            io,
            f"{tmpdir}/tuple_after_none.avro",
            MANIFEST_LIST_FILE_SCHEMAS[2],
            "manifest_file",
            [_sample_manifest_file(partitions=None), _sample_manifest_file(partitions=(reordered_rec,))],
            **_ML_KW,
        )
        assert decoded_mfs[0].partitions is None and decoded_mfs[1].partitions is not None
        assert (decoded_mfs[1].partitions[0].lower_bound, decoded_mfs[1].partitions[0].upper_bound) == (b"\x01", b"\x09")


class _UnsizedPartition(StructProtocol):
    def __init__(self, values: list[Any]) -> None:
        self._values = values

    def __getitem__(self, pos: int) -> Any:
        return self._values[pos]

    def __setitem__(self, pos: int, value: Any) -> None:
        self._values[pos] = value


class _SizedPartition(_UnsizedPartition):
    def __len__(self) -> int:
        return len(self._values)


def test_write_manifest_reordered_bound_partition_summary_and_eval() -> None:
    io = PyArrowFileIO()
    schema = Schema(NestedField(1, "a", IntegerType(), required=True), NestedField(2, "b", IntegerType(), required=True))
    spec = PartitionSpec(PartitionField(1, 1000, IdentityTransform(), "a"), PartitionField(2, 1001, IdentityTransform(), "b"))
    reordered = StructType(
        NestedField(1001, "b", IntegerType(), required=False), NestedField(1000, "a", IntegerType(), required=False)
    )
    reordered_df = data_file_with_partition(reordered, 2)
    cases = [
        ("bound_part", _sample_data_file(spec_id=spec.spec_id, partition=Record._bind(reordered, b=42, a=7))),
        ("bound_df_pos_part", _sample_data_file(spec_id=spec.spec_id, struct=reordered_df, partition=Record(42, 7))),
    ]
    with TemporaryDirectory() as tmpdir:
        for name, df in cases:
            m_path = f"{tmpdir}/{name}.avro"
            with write_manifest(2, spec, schema, io.new_output(m_path), 1, "null") as writer:
                writer.add(ManifestEntry.from_args(status=ManifestEntryStatus.ADDED, snapshot_id=1, data_file=df))
            mf = writer.to_manifest_file()
            with avro.AvroFile[ManifestEntry](io.new_input(m_path), **_DF_KW) as m_reader:
                got_part = next(iter(m_reader)).data_file.partition
            assert (got_part[0], got_part[1]) == (7, 42)
            assert mf.partitions is not None
            assert (mf.partitions[0].lower_bound, mf.partitions[1].lower_bound) == (
                to_bytes(IntegerType(), 7),
                to_bytes(IntegerType(), 42),
            )
            assert manifest_evaluator(spec, schema, EqualTo("a", 7))(mf) is True
            assert manifest_evaluator(spec, schema, EqualTo("a", 42))(mf) is False


def test_avro_output_file_positional_parent_and_struct_protocol_partitions() -> None:
    io = PyArrowFileIO()
    part_type = StructType(
        NestedField(1000, "a", IntegerType(), required=False), NestedField(1001, "b", IntegerType(), required=False)
    )
    entry_schema = manifest_entry_schema_with_data_file(2, data_file_with_partition(part_type, 2))
    df_schema = Schema(*data_file_with_partition(part_type, 2).fields)

    with TemporaryDirectory() as tmpdir:
        pos_entry = ManifestEntry(
            ManifestEntryStatus.ADDED,
            10,
            2,
            2,
            _sample_data_file(
                content=DataFileContent.POSITION_DELETES,
                partition=Record(7, 42),
                first_row_id=99,
                referenced_data_file="s3://b/ref.parquet",
            ),
        )
        assert pos_entry._struct is None
        got_entry = _write_read_avro(
            io,
            f"{tmpdir}/pos_parent.avro",
            entry_schema,
            "manifest_entry",
            [pos_entry],
            read_schema=manifest_entry_schema_with_data_file(3, data_file_with_partition(part_type, 3)),
            **_DF_KW,
        )[0]
        assert (got_entry.data_file.referenced_data_file, got_entry.data_file.first_row_id) == ("s3://b/ref.parquet", None)
        assert (got_entry.data_file.partition[0], got_entry.data_file.partition[1]) == (7, 42)

        custom_path = f"{tmpdir}/custom_part.avro"
        with avro.AvroOutputFile[DataFile](io.new_output(custom_path), df_schema, "data_file") as out:
            out.write_block([_sample_data_file(partition=_SizedPartition([7, 42]))])
            out.write_block([_sample_data_file(partition=_UnsizedPartition([8, 43]))])
            with pytest.raises(ResolveError, match="Record for field 'partition' has 1 fields, expected 2"):
                out.write_block([_sample_data_file(partition=_SizedPartition([7]))])
            with pytest.raises(ResolveError, match="Expected StructProtocol for field 'partition', got tuple"):
                out.write_block([_sample_data_file(partition=(7, 42))])
        with avro.AvroFile[DataFile](
            io.new_input(custom_path), read_types={-1: DataFile}, read_enums={101: FileFormat, 134: DataFileContent}
        ) as reader_obj:
            assert [(r.partition[0], r.partition[1]) for r in reader_obj] == [(7, 42), (8, 43)]

        s_mix = PartitionFieldSummary.from_args(contains_null=False, contains_nan=False, lower_bound=b"\x01", upper_bound=b"\x02")
        mixed_mf = _sample_manifest_file(partitions=[s_mix, PartitionFieldSummary(True, False, None, None)])
        with avro.AvroOutputFile[ManifestFile](
            io.new_output(f"{tmpdir}/mixed_coll.avro"), MANIFEST_LIST_FILE_SCHEMAS[2], "manifest_file"
        ) as out:
            out.write_block([mixed_mf for _ in range(10)])
            assert len(out._fast_matchers) == 0


def test_manifest_records_schema_aware_across_format_versions() -> None:
    summary = PartitionFieldSummary.from_args(contains_null=False, contains_nan=True, lower_bound=b"a", upper_bound=b"z")
    assert (summary.contains_null, summary.contains_nan, summary.lower_bound, summary.upper_bound) == (False, True, b"a", b"z")
    for version in (1, 2, 3):
        ref = "s3://b/target.parquet"
        df_ex: dict[str, Any] = {"content": DataFileContent.POSITION_DELETES, "referenced_data_file": ref} if version >= 2 else {}
        if version == 3:
            df_ex |= {"first_row_id": 100, "content_offset": 16, "content_size_in_bytes": 64}
        df = _sample_data_file(_table_format_version=version, sort_order_id=7, **df_ex)
        assert df._struct == DATA_FILE_TYPE[version]
        assert (df.content, df.referenced_data_file) == (
            DataFileContent.DATA if version == 1 else DataFileContent.POSITION_DELETES,
            None if version == 1 else ref,
        )
        assert (df.first_row_id, df.content_offset, df.content_size_in_bytes) == (
            (100, 16, 64) if version == 3 else (None, None, None)
        )
        entry = ManifestEntry.from_args(
            _table_format_version=version,
            status=ManifestEntryStatus.ADDED,
            snapshot_id=11,
            data_file=df,
            **({"sequence_number": 3, "file_sequence_number": 2} if version >= 2 else {}),
        )
        assert (entry.status, entry.snapshot_id, entry.data_file) == (ManifestEntryStatus.ADDED, 11, df)
        assert (entry.sequence_number, entry.file_sequence_number) == ((None, None) if version == 1 else (3, 2))
        mf_ex: dict[str, Any] = (
            {"content": ManifestContent.DELETES, "sequence_number": 4, "min_sequence_number": 2} if version >= 2 else {}
        )
        if version == 3:
            mf_ex["first_row_id"] = 500
        mf = _sample_manifest_file([summary], _table_format_version=version, **mf_ex)
        assert mf._struct == MANIFEST_LIST_FILE_STRUCTS[version]
        assert (mf.partitions, mf.content, mf.first_row_id) == (
            [summary],
            ManifestContent.DATA if version == 1 else ManifestContent.DELETES,
            500 if version == 3 else None,
        )
        assert (mf.sequence_number, mf.min_sequence_number) == ((0, 0) if version == 1 else (4, 2))
        for rec, cls_name, min_ver, fields_pair in (
            (df, "DataFile", 3, (("first_row_id", 142),)),
            (entry, "ManifestEntry", 2, (("sequence_number", 3), ("file_sequence_number", 4))),
            (mf, "ManifestFile", 2, (("sequence_number", 515), ("min_sequence_number", 516))),
        ):
            for idx, (attr, fid) in enumerate(fields_pair):
                if version < min_ver:
                    with pytest.raises(ValueError, match=f"Field id {fid} is not present in {cls_name} schema"):
                        setattr(rec, attr, 9)
                else:
                    setattr(rec, attr, 200 if cls_name == "DataFile" else 9 - idx)
                    assert getattr(rec, attr) == (200 if cls_name == "DataFile" else 9 - idx)
