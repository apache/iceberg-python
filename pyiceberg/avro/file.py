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
# pylint: disable=W0621
"""Avro reader for reading Avro files."""

from __future__ import annotations

import io
import json
import os
from collections.abc import Callable, Collection, Iterable, Mapping, Sized
from dataclasses import dataclass
from enum import Enum
from functools import lru_cache
from types import TracebackType
from typing import (
    Any,
    Generic,
    TypeVar,
)

from pyiceberg.avro.codecs import AVRO_CODEC_KEY, CODEC_MAPPING_ICEBERG_TO_AVRO, KNOWN_CODECS
from pyiceberg.avro.codecs.codec import Codec
from pyiceberg.avro.decoder import BinaryDecoder, new_decoder
from pyiceberg.avro.encoder import BinaryEncoder
from pyiceberg.avro.reader import Reader
from pyiceberg.avro.resolver import construct_reader, construct_writer, resolve_reader, resolve_writer
from pyiceberg.avro.writer import Writer
from pyiceberg.exceptions import ResolveError
from pyiceberg.io import InputFile, OutputFile, OutputStream
from pyiceberg.schema import Schema
from pyiceberg.typedef import EMPTY_DICT, Record, StructProtocol, _field_id_positions
from pyiceberg.types import (
    FixedType,
    IcebergType,
    ListType,
    MapType,
    NestedField,
    StringType,
    StructType,
)
from pyiceberg.utils.schema_conversion import AvroSchemaConversion

VERSION = 1
MAGIC = bytes(b"Obj" + bytearray([VERSION]))
MAGIC_SIZE = len(MAGIC)
SYNC_SIZE = 16
# Approximate uncompressed bytes buffered per block, matching the default sync interval of the Avro
# Java writer that Iceberg Java uses (DataFileConstants.DEFAULT_SYNC_INTERVAL).
DEFAULT_SYNC_INTERVAL = 4000 * SYNC_SIZE
META_SCHEMA = StructType(
    NestedField(name="magic", field_id=100, field_type=FixedType(length=MAGIC_SIZE), required=True),
    NestedField(
        field_id=200,
        name="meta",
        field_type=MapType(key_id=201, key_type=StringType(), value_id=202, value_type=StringType(), value_required=True),
        required=True,
    ),
    NestedField(field_id=300, name="sync", field_type=FixedType(length=SYNC_SIZE), required=True),
)

_SCHEMA_KEY = "avro.schema"


@lru_cache(maxsize=32)
def _avro_schema_string_to_iceberg(avro_schema_string: str) -> Schema:
    return AvroSchemaConversion().avro_to_iceberg(json.loads(avro_schema_string))


class AvroFileHeader(Record):
    @property
    def magic(self) -> bytes:
        return self._data[0]

    @property
    def meta(self) -> dict[str, str]:
        return self._data[1]

    @property
    def sync(self) -> bytes:
        return self._data[2]

    def compression_codec(self) -> type[Codec] | None:
        """Get the file's compression codec algorithm from the file's metadata.

        In the case of a null codec, we return a None indicating that we
        don't need to compress/decompress. A file without the avro.codec
        entry is uncompressed: the Avro specification makes "null" the default.
        """
        codec_name = self.meta.get(AVRO_CODEC_KEY, "null")
        if codec_name not in KNOWN_CODECS:
            raise ValueError(f"Unsupported codec: {codec_name}")

        return KNOWN_CODECS[codec_name]  # type: ignore

    def get_schema(self) -> Schema:
        if _SCHEMA_KEY in self.meta:
            return _avro_schema_string_to_iceberg(self.meta[_SCHEMA_KEY])
        else:
            raise ValueError("No schema found in Avro file headers")


D = TypeVar("D", bound=StructProtocol)


@dataclass
class Block(Generic[D]):
    reader: Reader
    block_records: int
    block_decoder: BinaryDecoder
    position: int = 0

    def __iter__(self) -> Block[D]:
        """Return an iterator for the Block class."""
        return self

    def has_next(self) -> bool:
        return self.position < self.block_records

    def __next__(self) -> D:
        """Return the next item when iterating over the Block class."""
        if self.has_next():
            self.position += 1
            return self.reader.read(self.block_decoder)
        raise StopIteration


class AvroFile(Generic[D]):
    __slots__ = (
        "input_file",
        "read_schema",
        "read_types",
        "read_enums",
        "header",
        "schema",
        "reader",
        "decoder",
        "block",
    )
    input_file: InputFile
    read_schema: Schema | None
    read_types: dict[int, Callable[..., StructProtocol]]
    read_enums: dict[int, Callable[..., Enum]]
    header: AvroFileHeader
    schema: Schema
    reader: Reader

    decoder: BinaryDecoder
    block: Block[D] | None

    def __init__(
        self,
        input_file: InputFile,
        read_schema: Schema | None = None,
        read_types: dict[int, Callable[..., StructProtocol]] = EMPTY_DICT,
        read_enums: dict[int, Callable[..., Enum]] = EMPTY_DICT,
    ) -> None:
        self.input_file = input_file
        self.read_schema = read_schema
        self.read_types = read_types
        self.read_enums = read_enums
        self.block = None

    def __enter__(self) -> AvroFile[D]:
        """Generate a reader tree for the payload within an avro file.

        Return:
            A generator returning the AvroStructs.
        """
        with self.input_file.open() as f:
            self.decoder = new_decoder(f.read())
        self.header = self._read_header()
        self.schema = self.header.get_schema()
        if not self.read_schema:
            self.read_schema = self.schema

        self.reader = resolve_reader(self.schema, self.read_schema, self.read_types, self.read_enums)

        return self

    def __exit__(self, exctype: type[BaseException] | None, excinst: BaseException | None, exctb: TracebackType | None) -> None:
        """Perform cleanup when exiting the scope of a 'with' statement."""

    def __iter__(self) -> AvroFile[D]:
        """Return an iterator for the AvroFile class."""
        return self

    def _read_block(self) -> int:
        # If there is already a block, we'll have the sync bytes
        if self.block:
            sync_marker = self.decoder.read(SYNC_SIZE)
            if sync_marker != self.header.sync:
                raise ValueError(f"Expected sync bytes {self.header.sync!r}, but got {sync_marker!r}")
        block_records = self.decoder.read_int()

        block_bytes = self.decoder.read_bytes()
        if codec := self.header.compression_codec():
            block_bytes = codec.decompress(block_bytes)

        self.block = Block(reader=self.reader, block_records=block_records, block_decoder=new_decoder(block_bytes))
        return block_records

    def __next__(self) -> D:
        """Return the next item when iterating over the AvroFile class."""
        if self.block and self.block.has_next():
            return next(self.block)

        try:
            new_block = self._read_block()
        except EOFError as exc:
            raise StopIteration from exc

        if new_block > 0:
            return self.__next__()
        raise StopIteration

    def _read_header(self) -> AvroFileHeader:
        return construct_reader(META_SCHEMA, {-1: AvroFileHeader}).read(self.decoder)


def _is_list_value(value: Any) -> bool:
    return isinstance(value, (list, tuple)) or (
        isinstance(value, Collection) and not isinstance(value, (str, bytes, bytearray, Mapping, StructProtocol))
    )


def _infer_items_type(
    declared_item_type: IcebergType,
    items: Iterable[Any],
    file_item_type: IcebergType | None,
    label: str,
) -> IcebergType:
    inferred_type: IcebergType | None = None
    for item in items:
        if item is None:
            continue
        item_type = _infer_value_type(declared_item_type, item, file_item_type, label)
        if inferred_type is None:
            inferred_type = item_type
        elif item_type != inferred_type:
            raise ResolveError(f"Mixed record schemas in {label}")
    return declared_item_type if inferred_type is None else inferred_type


def _infer_value_type(
    declared_type: IcebergType,
    value: Any,
    file_type: IcebergType | None,
    field_name: str,
) -> IcebergType:
    if isinstance(declared_type, StructType):
        file_struct = file_type if isinstance(file_type, StructType) else None
        if isinstance(value, Record) and value._struct is not None:
            return _infer_struct_type(value, file_struct)
        if value is None:
            return file_struct if len(declared_type.fields) == 0 and file_struct is not None else declared_type
        if isinstance(value, StructProtocol):
            return _infer_positional_struct_type(value, declared_type, file_struct, field_name)
        raise ResolveError(f"Expected StructProtocol for field '{field_name}', got {type(value).__name__}")

    if isinstance(declared_type, ListType) and _has_nested_struct(declared_type.element_type):
        if value is None:
            return declared_type
        if not _is_list_value(value):
            raise ResolveError(f"Expected sequence for list field '{field_name}', got {type(value).__name__}")
        file_elem_type = file_type.element_type if isinstance(file_type, ListType) else None
        inferred_elem_type = _infer_items_type(declared_type.element_type, value, file_elem_type, f"list field '{field_name}'")
        if inferred_elem_type != declared_type.element_type:
            return ListType(
                element_id=declared_type.element_id,
                element_type=inferred_elem_type,
                element_required=declared_type.element_required,
            )
        return declared_type

    if isinstance(declared_type, MapType) and _has_nested_struct(declared_type):
        if value is None:
            return declared_type
        if not isinstance(value, Mapping):
            raise ResolveError(f"Expected mapping for map field '{field_name}', got {type(value).__name__}")
        inferred_key_type = declared_type.key_type
        if _has_nested_struct(declared_type.key_type):
            file_key_type = file_type.key_type if isinstance(file_type, MapType) else None
            inferred_key_type = _infer_items_type(
                declared_type.key_type, value.keys(), file_key_type, f"map keys of '{field_name}'"
            )
        inferred_val_type = declared_type.value_type
        if _has_nested_struct(declared_type.value_type):
            file_val_type = file_type.value_type if isinstance(file_type, MapType) else None
            inferred_val_type = _infer_items_type(
                declared_type.value_type, value.values(), file_val_type, f"map field '{field_name}'"
            )
        if inferred_key_type != declared_type.key_type or inferred_val_type != declared_type.value_type:
            return MapType(
                key_id=declared_type.key_id,
                key_type=inferred_key_type,
                value_id=declared_type.value_id,
                value_type=inferred_val_type,
                value_required=declared_type.value_required,
            )
        return declared_type

    return declared_type


def _infer_struct_fields(record: StructProtocol, base_struct: StructType, file_struct: StructType | None) -> StructType:
    file_positions = _field_id_positions(file_struct) if file_struct is not None else None
    updated_fields: list[NestedField] | None = None
    for pos, field in enumerate(base_struct.fields):
        if not _has_nested_struct(field.field_type):
            if updated_fields is not None:
                updated_fields.append(field)
            continue

        file_field_type: IcebergType | None = None
        if file_struct is not None and file_positions is not None:
            file_pos = file_positions.get(field.field_id)
            if file_pos is None:
                if updated_fields is not None:
                    updated_fields.append(field)
                continue
            file_field_type = file_struct.fields[file_pos].field_type

        field_val = record._data[pos] if isinstance(record, Record) else record[pos]
        inferred_type = _infer_value_type(field.field_type, field_val, file_field_type, field.name)
        if inferred_type != field.field_type:
            if updated_fields is None:
                updated_fields = list(base_struct.fields[:pos])
            updated_fields.append(
                NestedField(
                    field_id=field.field_id,
                    name=field.name,
                    field_type=inferred_type,
                    required=field.required,
                    doc=field.doc,
                    initial_default=field.initial_default,
                    write_default=field.write_default,
                )
            )
        elif updated_fields is not None:
            updated_fields.append(field)

    return base_struct if updated_fields is None else StructType(*updated_fields)


def _infer_struct_type(record: Record, file_struct: StructType | None) -> StructType:
    record_struct = record._struct
    if record_struct is None:
        raise ResolveError("Cannot infer schema for a Record without a bound StructType")
    if len(record._data) != len(record_struct.fields):
        raise ResolveError(f"Record has {len(record._data)} fields, expected {len(record_struct.fields)} for {record_struct}")
    return _infer_struct_fields(record, record_struct, file_struct)


def _positional_target_struct(
    value: StructProtocol,
    declared_type: StructType,
    file_struct: StructType | None,
) -> tuple[StructType, bool]:
    if len(declared_type.fields) == 0 and file_struct is not None:
        return file_struct, True
    if (
        file_struct is not None
        and isinstance(value, Sized)
        and len(value) < len(declared_type.fields)
        and all(f.field_id not in _field_id_positions(file_struct) for f in declared_type.fields[len(value) :])
    ):
        return StructType(*declared_type.fields[: len(value)]), True
    return declared_type, len(declared_type.fields) > 0


def _infer_positional_struct_type(
    value: StructProtocol,
    declared_type: StructType,
    file_struct: StructType | None,
    field_name: str | None,
) -> StructType:
    target_struct, check_len = _positional_target_struct(value, declared_type, file_struct)
    if check_len and isinstance(value, Sized) and len(value) != len(target_struct.fields):
        if field_name is not None:
            raise ResolveError(f"Record for field '{field_name}' has {len(value)} fields, expected {len(target_struct.fields)}")
        raise ResolveError(f"Record has {len(value)} fields, expected {len(target_struct.fields)} for {target_struct}")
    if not _has_nested_struct_fields(target_struct):
        return target_struct
    return _infer_struct_fields(value, target_struct, file_struct)


_MAX_FAST_MATCHERS = 8


@lru_cache(maxsize=256)
def _has_nested_struct(iceberg_type: IcebergType) -> bool:
    if isinstance(iceberg_type, StructType):
        return True
    if isinstance(iceberg_type, ListType):
        return _has_nested_struct(iceberg_type.element_type)
    if isinstance(iceberg_type, MapType):
        return _has_nested_struct(iceberg_type.key_type) or _has_nested_struct(iceberg_type.value_type)
    return False


@lru_cache(maxsize=256)
def _has_nested_struct_fields(struct: StructType) -> bool:
    return any(_has_nested_struct(field.field_type) for field in struct.fields)


def _match_none(value: Any) -> bool:
    return value is None


def _match_invalid(_: Any) -> bool:
    return False


def _match_any(_: Any) -> bool:
    return True


def _build_items_matcher(
    elem_type: IcebergType,
    items: Iterable[Any],
    file_elem_type: IcebergType | None,
) -> Callable[[Iterable[Any]], bool]:
    sample = next((item for item in items if item is not None), None)
    if sample is None:
        return lambda seq: all(item is None for item in seq)

    elem_matcher = _build_value_matcher(elem_type, sample, file_elem_type)

    def match_items(seq: Iterable[Any]) -> bool:
        has_value = False
        for item in seq:
            if item is not None:
                if not elem_matcher(item):
                    return False
                has_value = True
        return has_value

    return match_items


def _build_nested_checks(
    value: StructProtocol,
    base_struct: StructType,
    file_struct: StructType | None,
) -> tuple[tuple[int, Callable[[Any], bool]], ...]:
    if not _has_nested_struct_fields(base_struct):
        return ()
    file_positions = _field_id_positions(file_struct) if file_struct is not None else None
    checks: list[tuple[int, Callable[[Any], bool]]] = []
    for pos, field in enumerate(base_struct.fields):
        if not _has_nested_struct(field.field_type):
            continue
        file_field_type: IcebergType | None = None
        if file_struct is not None and file_positions is not None:
            file_pos = file_positions.get(field.field_id)
            if file_pos is None:
                continue
            file_field_type = file_struct.fields[file_pos].field_type
        field_val = value._data[pos] if isinstance(value, Record) else value[pos]
        checks.append((pos, _build_value_matcher(field.field_type, field_val, file_field_type)))
    return tuple(checks)


def _build_positional_matcher(
    value: StructProtocol,
    declared_type: StructType,
    file_struct: StructType | None,
) -> Callable[[Any], bool]:
    target_struct, check_len = _positional_target_struct(value, declared_type, file_struct)
    expected_len = len(target_struct.fields)
    checks = _build_nested_checks(value, target_struct, file_struct)

    if isinstance(value, Record):
        if not checks:

            def match_rec_leaf(v: Any) -> bool:
                return isinstance(v, Record) and v._struct is None and (not check_len or len(v._data) == expected_len)

            return match_rec_leaf

        if len(checks) == 1:
            pos0, child0 = checks[0]

            def match_rec_single(v: Any) -> bool:
                return (
                    isinstance(v, Record)
                    and v._struct is None
                    and (not check_len or len(v._data) == expected_len)
                    and child0(v._data[pos0])
                )

            return match_rec_single

        def match_rec_multi(v: Any) -> bool:
            if not isinstance(v, Record) or v._struct is not None or (check_len and len(v._data) != expected_len):
                return False
            data = v._data
            return all(child_matcher(data[check_pos]) for check_pos, child_matcher in checks)

        return match_rec_multi

    value_type = type(value)

    def match_custom(v: Any) -> bool:
        if type(v) is not value_type or (check_len and isinstance(v, Sized) and len(v) != expected_len):
            return False
        return all(child_matcher(v[check_pos]) for check_pos, child_matcher in checks)

    return match_custom


def _build_value_matcher(declared_type: IcebergType, value: Any, file_type: IcebergType | None) -> Callable[[Any], bool]:
    if isinstance(declared_type, StructType):
        file_sub = file_type if isinstance(file_type, StructType) else None
        if isinstance(value, Record) and value._struct is not None:
            return _build_record_matcher(value, file_sub)
        if value is None:
            return _match_none
        if isinstance(value, StructProtocol):
            return _build_positional_matcher(value, declared_type, file_sub)
        return _match_invalid

    if isinstance(declared_type, ListType) and _has_nested_struct(declared_type.element_type):
        if value is None:
            return _match_none
        if not _is_list_value(value):
            return _match_invalid
        file_elem_type = file_type.element_type if isinstance(file_type, ListType) else None
        items_matcher = _build_items_matcher(declared_type.element_type, value, file_elem_type)
        return lambda v: _is_list_value(v) and items_matcher(v)

    if isinstance(declared_type, MapType) and _has_nested_struct(declared_type):
        if value is None:
            return _match_none
        if not isinstance(value, Mapping):
            return _match_invalid
        key_matcher = (
            _build_items_matcher(
                declared_type.key_type,
                value.keys(),
                file_type.key_type if isinstance(file_type, MapType) else None,
            )
            if _has_nested_struct(declared_type.key_type)
            else None
        )
        val_matcher = (
            _build_items_matcher(
                declared_type.value_type,
                value.values(),
                file_type.value_type if isinstance(file_type, MapType) else None,
            )
            if _has_nested_struct(declared_type.value_type)
            else None
        )

        def match_map(v: Any) -> bool:
            if not isinstance(v, Mapping):
                return False
            if key_matcher is not None and not key_matcher(v.keys()):
                return False
            return val_matcher is None or val_matcher(v.values())

        return match_map

    return _match_any


def _build_record_matcher(record: Record, file_struct: StructType | None) -> Callable[[Any], bool]:
    record_struct = record._struct
    if record_struct is None:
        raise ResolveError("Cannot infer schema for a Record without a bound StructType")

    expected_len = len(record_struct.fields)
    checks = _build_nested_checks(record, record_struct, file_struct)

    if not checks:

        def match_leaf(obj: Any) -> bool:
            return isinstance(obj, Record) and obj._struct is record_struct and len(obj._data) == expected_len

        return match_leaf

    if len(checks) == 1:
        pos0, child0 = checks[0]

        def match_single(obj: Any) -> bool:
            return (
                isinstance(obj, Record)
                and obj._struct is record_struct
                and len(obj._data) == expected_len
                and child0(obj._data[pos0])
            )

        return match_single

    def match_multi(obj: Any) -> bool:
        if not isinstance(obj, Record) or obj._struct is not record_struct or len(obj._data) != expected_len:
            return False
        data = obj._data
        return all(child_matcher(data[check_pos]) for check_pos, child_matcher in checks)

    return match_multi


class AvroOutputFile(Generic[D]):
    output_file: OutputFile
    output_stream: OutputStream
    file_schema: Schema
    schema_name: str
    encoder: BinaryEncoder
    sync_bytes: bytes
    writer: Writer
    _default_struct: StructType
    _file_struct: StructType
    _writers: dict[StructType, Writer]
    _last_matcher: Callable[[Any], bool] | None
    _last_writer: Writer | None
    _fast_matchers: list[tuple[Callable[[Any], bool], Writer]]

    def __init__(
        self,
        output_file: OutputFile,
        file_schema: Schema,
        schema_name: str,
        record_schema: Schema | None = None,
        metadata: dict[str, str] = EMPTY_DICT,
        sync_interval: int = DEFAULT_SYNC_INTERVAL,
    ) -> None:
        self.output_file = output_file
        self.file_schema = file_schema
        self.schema_name = schema_name
        self.sync_bytes = os.urandom(SYNC_SIZE)
        self._file_struct = file_schema.as_struct()
        self._default_struct = self._file_struct if record_schema is None else record_schema.as_struct()
        self._writers = {}
        self._last_matcher = None
        self._last_writer = None
        self._fast_matchers = []
        self.writer = (
            construct_writer(file_schema=self.file_schema)
            if record_schema is None
            else resolve_writer(record_schema=record_schema, file_schema=self.file_schema)
        )
        self.metadata = metadata
        if sync_interval <= 0:
            raise ValueError(f"Sync interval must be positive: {sync_interval}")
        self.sync_interval = sync_interval
        self._block = io.BytesIO()
        self._block_encoder = BinaryEncoder(output_stream=self._block)
        self._block_records = 0

    def __enter__(self) -> AvroOutputFile[D]:
        """
        Open the file and writes the header.

        Returns:
            The file object to write records to
        """
        self.output_stream = self.output_file.create(overwrite=True)
        self.encoder = BinaryEncoder(self.output_stream)

        self._write_header()

        return self

    def __exit__(self, exctype: type[BaseException] | None, excinst: BaseException | None, exctb: TracebackType | None) -> None:
        """Perform cleanup when exiting the scope of a 'with' statement."""
        self._flush_block()
        self.output_stream.close()

    def _write_header(self) -> None:
        from pyiceberg.table import TableProperties

        codec_name = self.metadata.get(AVRO_CODEC_KEY, TableProperties.WRITE_AVRO_COMPRESSION_DEFAULT)
        if avro_codec_name := CODEC_MAPPING_ICEBERG_TO_AVRO.get(codec_name):
            codec_name = avro_codec_name

        json_schema = json.dumps(AvroSchemaConversion().iceberg_to_avro(self.file_schema, schema_name=self.schema_name))

        meta = {**self.metadata, _SCHEMA_KEY: json_schema, AVRO_CODEC_KEY: codec_name}
        header = AvroFileHeader(MAGIC, meta, self.sync_bytes)
        construct_writer(META_SCHEMA).write(self.encoder, header)

    def compression_codec(self) -> type[Codec] | None:
        """Get the file's compression codec algorithm from the file's metadata.

        In the case of a null codec, we return a None indicating that we
        don't need to compress/decompress.
        """
        from pyiceberg.table import TableProperties

        codec_name = self.metadata.get(AVRO_CODEC_KEY, TableProperties.WRITE_AVRO_COMPRESSION_DEFAULT)

        if avro_codec_name := CODEC_MAPPING_ICEBERG_TO_AVRO.get(codec_name):
            codec_name = avro_codec_name

        if codec_name not in KNOWN_CODECS:
            raise ValueError(f"Unsupported codec: {codec_name}")

        return KNOWN_CODECS[codec_name]  # type: ignore

    def _writer_for(self, obj: D) -> Writer:
        if (not isinstance(obj, Record) or obj._struct is None) and (
            not isinstance(obj, StructProtocol) or not _has_nested_struct_fields(self._default_struct)
        ):
            return self.writer

        if self._last_matcher is not None and self._last_writer is not None and self._last_matcher(obj):
            return self._last_writer

        for matcher, cached_writer in self._fast_matchers:
            if matcher is not self._last_matcher and matcher(obj):
                self._last_matcher = matcher
                self._last_writer = cached_writer
                return cached_writer

        if isinstance(obj, Record) and obj._struct is not None:
            effective_struct = _infer_struct_type(obj, self._file_struct)
        else:
            effective_struct = _infer_positional_struct_type(obj, self._default_struct, self._file_struct, None)

        writer = self._writers.get(effective_struct)
        if writer is None:
            writer = (
                self.writer
                if effective_struct == self._default_struct
                else resolve_writer(record_schema=Schema(*effective_struct.fields), file_schema=self.file_schema)
            )
            self._writers[effective_struct] = writer

        matcher = (
            _build_record_matcher(obj, self._file_struct)
            if isinstance(obj, Record) and obj._struct is not None
            else _build_positional_matcher(obj, self._default_struct, self._file_struct)
        )
        if matcher(obj):
            self._last_matcher = matcher
            self._last_writer = writer
            if len(self._fast_matchers) < _MAX_FAST_MATCHERS:
                self._fast_matchers.append((matcher, writer))
        return writer

    def write_block(self, objects: list[D]) -> None:
        for obj in objects:
            writer = (
                self._last_writer
                if self._last_matcher is not None and self._last_writer is not None and self._last_matcher(obj)
                else self._writer_for(obj)
            )
            writer.write(self._block_encoder, obj)
            self._block_records += 1
            if self._block.tell() >= self.sync_interval:
                self._flush_block()

    def _flush_block(self) -> None:
        if self._block_records == 0:
            return

        block_content = self._block.getvalue()
        self.encoder.write_int(self._block_records)

        if codec := self.compression_codec():
            content, content_length = codec.compress(block_content)
            self.encoder.write_int(content_length)
            self.encoder.write(content)
        else:
            self.encoder.write_int(len(block_content))
            self.encoder.write(block_content)

        self.encoder.write(self.sync_bytes)

        self._block.seek(0)
        self._block.truncate()
        self._block_records = 0

    def tell(self) -> int:
        return self.output_stream.tell() + self._block.tell()
