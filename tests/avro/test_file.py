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
import zlib
from _decimal import Decimal
from datetime import datetime
from enum import Enum
from pathlib import Path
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
from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.manifest import (
    DATA_FILE_TYPE,
    DEFAULT_BLOCK_SIZE,
    DEFAULT_READ_VERSION,
    MANIFEST_ENTRY_SCHEMAS,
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
)
from pyiceberg.schema import Schema
from pyiceberg.typedef import Record, TableVersion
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
    UnknownType,
    UUIDType,
)
from pyiceberg.utils import _zstd
from pyiceberg.utils.schema_conversion import AvroSchemaConversion


def test_deflate_block_has_no_trailing_bytes() -> None:
    data = b"iceberg"
    block, size = DeflateCodec.compress(data)
    assert size == len(block)

    decoder = zlib.decompressobj(wbits=-zlib.MAX_WBITS)
    assert decoder.decompress(block) == data
    assert decoder.eof
    assert decoder.unused_data == b""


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


def test_reopen_avro_file(tmp_path: Path) -> None:
    path = str(tmp_path / "reopen.avro")
    schema = Schema(NestedField(1, "id", IntegerType(), required=True))
    io = PyArrowFileIO()
    records = [Record(1), Record(2)]
    with avro.AvroOutputFile[Record](io.new_output(path), schema, "t") as out:
        out.write_block(records)
    rows = avro.AvroFile[Record](io.new_input(path))
    with rows:
        assert next(rows) == records[0]
    with rows:
        assert list(rows) == records
    with rows:
        assert list(rows) == records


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


def test_empty_read_schema(tmp_path: Path) -> None:
    path = str(tmp_path / "projection.avro")
    schema = Schema(NestedField(1, "id", IntegerType(), required=True))
    io = PyArrowFileIO()
    with avro.AvroOutputFile[Record](io.new_output(path), schema, "t") as out:
        out.write_block([Record(1), Record(2)])
    with avro.AvroFile[Record](io.new_input(path), read_schema=Schema()) as rows:
        assert list(rows) == [Record(), Record()]
    with avro.AvroFile[Record](io.new_input(path)) as rows:
        assert list(rows) == [Record(1), Record(2)]


def test_read_avro_file_with_object_form_null_union() -> None:
    avro_schema = {
        "type": "record",
        "name": "object_null_union_record",
        "fields": [{"name": "opt_long", "type": [{"type": "null"}, "long"], "default": None, "field-id": 1}],
    }

    with TemporaryDirectory() as tmpdir:
        tmp_avro_file = tmpdir + "/object_null_union.avro"
        with open(tmp_avro_file, "wb") as out:
            writer(out, avro_schema, [{"opt_long": None}, {"opt_long": 7}])

        with avro.AvroFile[Record](
            input_file=PyArrowFileIO().new_input(tmp_avro_file),
            read_types={-1: Record},
        ) as avro_reader:
            assert avro_reader.schema == Schema(NestedField(field_id=1, name="opt_long", field_type=LongType(), required=False))
            assert list(avro_reader) == [Record(None), Record(7)]


def test_read_avro_file_with_plain_null_fields() -> None:
    # Java writes an optional field of the unknown type as a plain null, without a union branch
    avro_schema = {
        "type": "record",
        "name": "plain_null_record",
        "fields": [
            {"name": "unknown", "type": "null", "default": None, "field-id": 1},
            {"name": "unknown_obj", "type": {"type": "null"}, "default": None, "field-id": 2},
            {
                "name": "unknown_map",
                "type": {
                    "type": "array",
                    "logicalType": "map",
                    "items": {
                        "type": "record",
                        "name": "k4_v5",
                        "fields": [
                            {"name": "key", "type": "int", "field-id": 4},
                            {"name": "value", "type": "null", "field-id": 5},
                        ],
                    },
                },
                "field-id": 3,
            },
            {"name": "string_map", "type": {"type": "map", "values": "null", "key-id": 7, "value-id": 8}, "field-id": 6},
            {
                "name": "string_map_obj",
                "type": {"type": "map", "values": {"type": "null"}, "key-id": 10, "value-id": 11},
                "field-id": 9,
            },
            {"name": "opt_string", "type": ["null", "string"], "default": None, "field-id": 12},
            {"name": "req_long", "type": "long", "field-id": 13},
        ],
    }
    rows = [
        {
            "unknown": None,
            "unknown_obj": None,
            "unknown_map": [{"key": 1, "value": None}],
            "string_map": {"a": None},
            "string_map_obj": {"b": None},
            "opt_string": "a",
            "req_long": 1,
        },
        {
            "unknown": None,
            "unknown_obj": None,
            "unknown_map": [],
            "string_map": {},
            "string_map_obj": {},
            "opt_string": None,
            "req_long": 2,
        },
    ]

    with TemporaryDirectory() as tmpdir:
        tmp_avro_file = tmpdir + "/plain_null.avro"
        with open(tmp_avro_file, "wb") as out:
            writer(out, avro_schema, rows)

        with avro.AvroFile[Record](
            input_file=PyArrowFileIO().new_input(tmp_avro_file),
            read_types={-1: Record},
        ) as avro_reader:
            assert avro_reader.schema == Schema(
                NestedField(field_id=1, name="unknown", field_type=UnknownType(), required=False),
                NestedField(field_id=2, name="unknown_obj", field_type=UnknownType(), required=False),
                NestedField(
                    field_id=3,
                    name="unknown_map",
                    field_type=MapType(4, IntegerType(), 5, UnknownType(), value_required=False),
                    required=True,
                ),
                NestedField(
                    field_id=6,
                    name="string_map",
                    field_type=MapType(7, StringType(), 8, UnknownType(), value_required=False),
                    required=True,
                ),
                NestedField(
                    field_id=9,
                    name="string_map_obj",
                    field_type=MapType(10, StringType(), 11, UnknownType(), value_required=False),
                    required=True,
                ),
                NestedField(field_id=12, name="opt_string", field_type=StringType(), required=False),
                NestedField(field_id=13, name="req_long", field_type=LongType(), required=True),
            )
            # The fields after a plain null are read in place
            assert list(avro_reader) == [
                Record(None, None, {1: None}, {"a": None}, {"b": None}, "a", 1),
                Record(None, None, {}, {}, {}, None, 2),
            ]

        # PyIceberg writes an optional unknown field as ["null", "null"], which has a union branch
        null_union_file = tmpdir + "/null_union.avro"
        schema = Schema(
            NestedField(field_id=1, name="unknown", field_type=UnknownType(), required=False),
            NestedField(field_id=6, name="opt_string", field_type=StringType(), required=False),
        )
        with avro.AvroOutputFile[Record](PyArrowFileIO().new_output(null_union_file), schema, "null_union") as out_file:
            out_file.write_block([Record(None, "a"), Record(None, None)])

        with avro.AvroFile[Record](
            input_file=PyArrowFileIO().new_input(null_union_file),
            read_types={-1: Record},
        ) as avro_reader:
            assert avro_reader.schema == schema
            assert list(avro_reader) == [Record(None, "a"), Record(None, None)]


# helper function to serialize our objects to dicts to enable
# direct comparison with the dicts returned by fastavro
def todict(obj: Any) -> Any:
    if isinstance(obj, dict):
        data = []
        for k, v in obj.items():
            data.append({"key": k, "value": v})
        return data
    if isinstance(obj, Enum):
        return obj.value
    if hasattr(obj, "__iter__") and not isinstance(obj, str) and not isinstance(obj, bytes):
        return [todict(v) for v in obj]
    if isinstance(obj, Record):
        return {key: todict(value) for key, value in inspect.getmembers(obj) if not callable(value) and not key.startswith("_")}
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

        # Read with the v3 schema, matching fetch_manifest_entry
        with avro.AvroFile[ManifestEntry](
            input_file=PyArrowFileIO().new_input(tmp_avro_file),
            read_schema=MANIFEST_ENTRY_SCHEMAS[DEFAULT_READ_VERSION],
            read_types={-1: ManifestEntry, 2: DataFile},
        ) as avro_reader:
            it = iter(avro_reader)
            avro_entry = next(it)

            assert entry == avro_entry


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


def test_read_manifest_entry_with_plain_null_partition_field() -> None:
    # Java gives a partition field of a dropped source column the unknown type and writes it as a plain null
    partition_type = StructType(
        NestedField(field_id=1000, name="category", field_type=UnknownType(), required=False),
        NestedField(field_id=1001, name="region", field_type=StringType(), required=False),
    )
    avro_schema = AvroSchemaConversion().iceberg_to_avro(
        manifest_entry_schema_with_data_file(2, data_file_with_partition(partition_type, 2)), schema_name="manifest_entry"
    )
    assert isinstance(avro_schema, dict)
    avro_data_file = next(field for field in avro_schema["fields"] if field["name"] == "data_file")["type"]
    avro_partition = next(field for field in avro_data_file["fields"] if field["name"] == "partition")["type"]
    avro_partition["fields"][0]["type"] = "null"

    data_file = DataFile.from_args(
        content=DataFileContent.DATA,
        file_path="s3://some-path/some-file.parquet",
        file_format=FileFormat.PARQUET,
        partition=Record(None, "eu"),
        record_count=131327,
        file_size_in_bytes=220669226,
        lower_bounds={1: b"aaaaaaaaaaaaaaaa"},
        upper_bounds={1: b"zzzzzzzzzzzzzzzz"},
        sort_order_id=4,
        spec_id=0,
    )
    entry = ManifestEntry.from_args(status=ManifestEntryStatus.ADDED, snapshot_id=8638475580105682862, data_file=data_file)
    record = todict(entry)
    record["data_file"]["partition"] = {"category": None, "region": "eu"}

    with TemporaryDirectory() as tmpdir:
        tmp_avro_file = tmpdir + "/manifest_entry.avro"
        with open(tmp_avro_file, "wb") as out:
            writer(out, avro_schema, [record])

        manifest = ManifestFile.from_args(
            manifest_path=tmp_avro_file,
            manifest_length=0,
            partition_spec_id=0,
            added_snapshot_id=8638475580105682862,
            sequence_number=1,
            min_sequence_number=1,
        )
        [read_data_file] = [manifest_entry.data_file for manifest_entry in manifest.fetch_manifest_entry(PyArrowFileIO())]
        # The partition field after the plain null and the data file fields after the partition are read in place
        assert read_data_file.partition == Record(None, "eu")
        assert todict(read_data_file) == todict(data_file)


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


@pytest.mark.parametrize(
    "codec, avro_codec",
    [
        ("gzip", "deflate"),
        ("GZIP", "deflate"),
        ("zstd", "zstandard"),
        ("Zstd", "zstandard"),
        ("snappy", "snappy"),
        ("SNAPPY", "snappy"),
        ("uncompressed", "null"),
        ("UNCOMPRESSED", "null"),
    ],
)
def test_iceberg_codec_names(codec: str, avro_codec: str) -> None:
    """Like Java, the Iceberg codec names are matched case-insensitively."""
    schema = Schema(NestedField(field_id=1, name="id", field_type=LongType(), required=True), schema_id=1)
    records = [Record(idx) for idx in range(10)]

    with TemporaryDirectory() as tmpdir:
        iceberg_file = tmpdir + "/iceberg.avro"
        with avro.AvroOutputFile[Record](
            PyArrowFileIO().new_output(iceberg_file), schema, "compressed", metadata={"avro.codec": codec}
        ) as out:
            out.write_block(records)

        with open(iceberg_file, "rb") as fo:
            assert reader(fo).codec == avro_codec

        with avro.AvroFile[Record](PyArrowFileIO().new_input(iceberg_file), schema, {-1: Record}) as avro_reader:
            assert list(avro_reader) == records


@pytest.mark.parametrize("codec", ["DEFLATE", "Null", "BZIP2", "ZStandard"])
def test_avro_codec_names_stay_case_sensitive(tmp_path: Path, codec: str) -> None:
    """Like Java, only the Iceberg codec names are matched case-insensitively, not the Avro names."""
    schema = Schema(NestedField(field_id=1, name="id", field_type=LongType(), required=True), schema_id=1)

    with (
        pytest.raises(ValueError, match=f"Unsupported codec: {codec}"),
        avro.AvroOutputFile[Record](
            PyArrowFileIO().new_output(str(tmp_path / "iceberg.avro")), schema, "compressed", metadata={"avro.codec": codec}
        ) as out,
    ):
        out.write_block([Record(1)])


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
    with TemporaryDirectory() as tmpdir, pytest.raises(ValueError, match="Sync interval must be positive"):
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


def test_failed_record_write(tmp_path: Path) -> None:
    path = str(tmp_path / "records.avro")
    schema = Schema(NestedField(1, "id", IntegerType(), required=True), NestedField(2, "v", FixedType(1), required=True))
    io = PyArrowFileIO()
    with avro.AvroOutputFile[Record](io.new_output(path), schema, "t") as out:
        with pytest.raises(ValueError, match="Expected 1 bytes"):
            out.write_block([Record(1, b"a"), Record(2, b"bad")])
        out.write_block([Record(3, b"c")])
    with avro.AvroFile[Record](io.new_input(path)) as rows:
        assert list(rows) == [Record(1, b"a"), Record(3, b"c")]


def test_avro_output_file_tell_includes_buffered_records() -> None:
    with (
        TemporaryDirectory() as tmpdir,
        avro.AvroOutputFile[ManifestEntry](
            output_file=PyArrowFileIO().new_output(tmpdir + "/manifest_entry.avro"),
            file_schema=MANIFEST_ENTRY_SCHEMAS[2],
            schema_name="manifest_entry",
        ) as out,
    ):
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


def test_manifest_records_from_args_v3_layout_across_versions() -> None:
    ref = "s3://bucket/data.parquet"
    base_df: dict[str, Any] = {
        "file_path": "s3://bucket/deletes.parquet",
        "file_format": FileFormat.PARQUET,
        "partition": Record(),
        "record_count": 10,
        "file_size_in_bytes": 1024,
    }

    df_v1 = DataFile.from_args(_table_format_version=1, **base_df)
    assert (df_v1.content, df_v1.file_path, df_v1.referenced_data_file, df_v1.first_row_id) == (
        DataFileContent.DATA,
        "s3://bucket/deletes.parquet",
        None,
        None,
    )
    df_v2 = DataFile.from_args(
        _table_format_version=2,
        content=DataFileContent.POSITION_DELETES,
        referenced_data_file=ref,
        **base_df,
    )
    assert (df_v2.content, df_v2.referenced_data_file, df_v2.first_row_id) == (DataFileContent.POSITION_DELETES, ref, None)

    entry_v1 = ManifestEntry.from_args(
        _table_format_version=1,
        status=ManifestEntryStatus.ADDED,
        snapshot_id=1,
        data_file=df_v1,
    )
    assert (entry_v1.status, entry_v1.snapshot_id, entry_v1.sequence_number, entry_v1.data_file) == (
        ManifestEntryStatus.ADDED,
        1,
        None,
        df_v1,
    )

    summary = PartitionFieldSummary.from_args(contains_null=False, contains_nan=False, lower_bound=b"a", upper_bound=b"z")
    base_mf: dict[str, Any] = {
        "manifest_path": "s3://bucket/manifest.avro",
        "manifest_length": 512,
        "partition_spec_id": 0,
        "added_snapshot_id": 1,
        "added_files_count": 1,
        "existing_files_count": 0,
        "deleted_files_count": 0,
        "added_rows_count": 10,
        "existing_rows_count": 0,
        "deleted_rows_count": 0,
        "partitions": [summary],
    }
    mf_v1 = ManifestFile.from_args(_table_format_version=1, **base_mf)
    assert (mf_v1.content, mf_v1.sequence_number, mf_v1.min_sequence_number, mf_v1.first_row_id, mf_v1.partitions) == (
        ManifestContent.DATA,
        0,
        0,
        None,
        [summary],
    )
    mf_v2 = ManifestFile.from_args(
        _table_format_version=2, content=ManifestContent.DELETES, sequence_number=3, min_sequence_number=2, **base_mf
    )
    assert (mf_v2.content, mf_v2.sequence_number, mf_v2.min_sequence_number, mf_v2.first_row_id) == (
        ManifestContent.DELETES,
        3,
        2,
        None,
    )


def test_write_v2_data_file_referenced_data_file_via_resolver() -> None:
    io = PyArrowFileIO()
    ref = "s3://bucket/data.parquet"
    df_v2 = DataFile.from_args(
        _table_format_version=2,
        content=DataFileContent.POSITION_DELETES,
        file_path="s3://bucket/deletes-v2.parquet",
        file_format=FileFormat.PARQUET,
        partition=Record(),
        record_count=1,
        file_size_in_bytes=128,
        referenced_data_file=ref,
    )
    df_v3 = DataFile.from_args(
        content=DataFileContent.POSITION_DELETES,
        file_path="s3://bucket/deletes-v3.parquet",
        file_format=FileFormat.PARQUET,
        partition=Record(),
        record_count=1,
        file_size_in_bytes=128,
        first_row_id=99,
        referenced_data_file=ref,
    )

    with TemporaryDirectory() as tmpdir:
        out_path = f"{tmpdir}/v2_data_files.avro"
        with avro.AvroOutputFile[DataFile](
            io.new_output(out_path),
            file_schema=Schema(*DATA_FILE_TYPE[2].fields),
            record_schema=Schema(*DATA_FILE_TYPE[3].fields),
            schema_name="data_file",
        ) as out:
            out.write_block([df_v2, df_v3])

        with avro.AvroFile[DataFile](
            io.new_input(out_path),
            read_schema=Schema(*DATA_FILE_TYPE[3].fields),
            read_types={-1: DataFile},
            read_enums={101: FileFormat, 134: DataFileContent},
        ) as reader_obj:
            got = list(reader_obj)
        assert [(d.file_path, d.referenced_data_file, d.first_row_id) for d in got] == [
            ("s3://bucket/deletes-v2.parquet", ref, None),
            ("s3://bucket/deletes-v3.parquet", ref, None),
        ]


def test_write_optional_list_elements_and_map_values() -> None:
    list_field = NestedField(1, "numbers", ListType(2, LongType(), element_required=False), required=True)
    map_field = NestedField(3, "scores", MapType(4, StringType(), 5, LongType(), value_required=False), required=True)
    note_field = NestedField(6, "note", StringType(), required=False)
    file_schema = Schema(list_field, map_field, schema_id=1)

    record_schemas: list[tuple[Schema | None, Record]] = [
        (None, Record([1, None, 3], {"a": 7, "b": None})),
        (Schema(list_field, map_field, note_field), Record([1, None, 3], {"a": 7, "b": None}, "dropped")),
    ]
    for record_schema, record in record_schemas:
        with TemporaryDirectory() as tmpdir:
            path = f"{tmpdir}/optional.avro"
            with avro.AvroOutputFile[Record](
                PyArrowFileIO().new_output(path), file_schema, "optional", record_schema=record_schema
            ) as out:
                out.write_block([record])

            with avro.AvroFile[Record](PyArrowFileIO().new_input(path), file_schema, {-1: Record}) as avro_reader:
                assert avro_reader.header.get_schema() == file_schema
                assert list(avro_reader) == [Record([1, None, 3], {"a": 7, "b": None})]

            with open(path, "rb") as fo:
                assert list(reader(fo=fo)) == [
                    {"numbers": [1, None, 3], "scores": [{"key": "a", "value": 7}, {"key": "b", "value": None}]}
                ]


def test_write_optional_unknown_list_elements_and_map_values() -> None:
    list_field = NestedField(1, "unknowns", ListType(2, UnknownType(), element_required=False), required=True)
    map_field = NestedField(3, "scores", MapType(4, StringType(), 5, UnknownType(), value_required=False), required=True)
    count_field = NestedField(6, "count", LongType(), required=True)
    note_field = NestedField(7, "note", StringType(), required=False)
    file_schema = Schema(list_field, map_field, count_field, schema_id=1)

    record_schemas: list[tuple[Schema | None, Record]] = [
        (None, Record([None, None], {"a": None}, 7)),
        (Schema(list_field, map_field, count_field, note_field), Record([None, None], {"a": None}, 7, "dropped")),
    ]
    for record_schema, record in record_schemas:
        with TemporaryDirectory() as tmpdir:
            path = f"{tmpdir}/unknown.avro"
            with avro.AvroOutputFile[Record](
                PyArrowFileIO().new_output(path), file_schema, "unknown", record_schema=record_schema
            ) as out:
                out.write_block([record])

            with avro.AvroFile[Record](PyArrowFileIO().new_input(path), file_schema, {-1: Record}) as avro_reader:
                assert avro_reader.header.get_schema() == file_schema
                assert list(avro_reader) == [Record([None, None], {"a": None}, 7)]

            with open(path, "rb") as fo:
                assert list(reader(fo=fo)) == [{"unknowns": [None, None], "scores": [{"key": "a", "value": None}], "count": 7}]
