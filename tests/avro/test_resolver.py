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

import copy
import pickle
from collections.abc import Callable
from datetime import UTC, date, datetime
from io import BytesIO
from tempfile import TemporaryDirectory
from uuid import UUID

import pytest
from pydantic import Field

from pyiceberg.avro.decoder import BinaryDecoder, StreamingBinaryDecoder
from pyiceberg.avro.decoder_fast import CythonBinaryDecoder
from pyiceberg.avro.encoder import BinaryEncoder
from pyiceberg.avro.file import AvroFile
from pyiceberg.avro.reader import (
    DecimalReader,
    DefaultReader,
    DoubleReader,
    FloatReader,
    IntegerReader,
    MapReader,
    OptionReader,
    StringReader,
    StructReader,
)
from pyiceberg.avro.resolver import EnumReader, resolve_reader, resolve_writer
from pyiceberg.avro.writer import (
    BinaryWriter,
    DefaultWriter,
    DoubleWriter,
    IntegerWriter,
    ListWriter,
    MapWriter,
    OptionWriter,
    StringWriter,
    StructWriter,
)
from pyiceberg.exceptions import ResolveError
from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.manifest import MANIFEST_ENTRY_SCHEMAS, ManifestEntryStatus
from pyiceberg.schema import Schema
from pyiceberg.typedef import Record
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
    UUIDType,
)

AVAILABLE_DECODERS = [StreamingBinaryDecoder, CythonBinaryDecoder]


def test_resolver() -> None:
    write_schema = Schema(
        NestedField(1, "id", LongType()),
        NestedField(2, "data", StringType()),
        NestedField(
            3,
            "location",
            StructType(
                NestedField(4, "lat", DoubleType()),
                NestedField(5, "long", DoubleType()),
            ),
        ),
        NestedField(6, "preferences", MapType(7, StringType(), 8, StringType())),
        schema_id=1,
    )

    location_struct = StructType(
        NestedField(4, "lat", DoubleType()),
        NestedField(5, "long", DoubleType()),
    )
    read_schema = Schema(
        NestedField(
            3,
            "location",
            location_struct,
        ),
        NestedField(1, "id", LongType(), required=False),
        NestedField(6, "preferences", MapType(7, StringType(), 8, StringType())),
        schema_id=1,
    )
    read_tree = resolve_reader(write_schema, read_schema)

    assert read_tree == StructReader(
        (
            (1, OptionReader(option=IntegerReader())),
            (None, OptionReader(option=StringReader())),
            (
                0,
                OptionReader(
                    option=StructReader(
                        (
                            (0, OptionReader(option=DoubleReader())),
                            (1, OptionReader(option=DoubleReader())),
                        ),
                        Record,
                        location_struct,
                    ),
                ),
            ),
            (2, OptionReader(option=MapReader(StringReader(), StringReader()))),
        ),
        Record,
        read_schema.as_struct(),
    )


def test_resolver_new_required_field() -> None:
    write_schema = Schema(
        NestedField(1, "id", LongType()),
        schema_id=1,
    )
    read_schema = Schema(
        NestedField(1, "id", LongType()),
        NestedField(2, "data", StringType(), required=True),
        schema_id=1,
    )

    with pytest.raises(ResolveError) as exc_info:
        resolve_reader(write_schema, read_schema)

    assert "2: data: required string is non-optional, and not part of the file schema" in str(exc_info.value)


def test_resolver_invalid_evolution() -> None:
    write_schema = Schema(
        NestedField(1, "id", LongType()),
        schema_id=1,
    )
    read_schema = Schema(
        NestedField(1, "id", DoubleType()),
        schema_id=1,
    )

    with pytest.raises(ResolveError) as exc_info:
        resolve_reader(write_schema, read_schema)

    assert "Cannot promote long to double" in str(exc_info.value)


def test_resolver_change_type() -> None:
    write_schema = Schema(
        NestedField(1, "properties", ListType(2, StringType())),
        schema_id=1,
    )
    read_schema = Schema(
        NestedField(1, "properties", MapType(2, StringType(), 3, StringType())),
        schema_id=1,
    )

    with pytest.raises(ResolveError) as exc_info:
        resolve_reader(write_schema, read_schema)

    assert "File/read schema are not aligned for list, got map<string, string>" in str(exc_info.value)


def test_resolve_int_to_long() -> None:
    assert resolve_reader(IntegerType(), LongType()) == IntegerReader()


def test_fixed_as_uuid() -> None:
    value = UUID("12345678-1234-5678-9abc-def012345678")
    for decoder in AVAILABLE_DECODERS:
        assert resolve_reader(FixedType(16), UUIDType()).read(decoder(value.bytes)) == value
        assert resolve_reader(FixedType(16), FixedType(16)).read(decoder(value.bytes)) == value.bytes
    with pytest.raises(ResolveError):
        resolve_reader(FixedType(15), UUIDType())


def test_resolve_float_to_double() -> None:
    # We should still read floats, because it is encoded in 4 bytes
    assert resolve_reader(FloatType(), DoubleType()) == FloatReader()


def test_resolve_decimal_to_decimal() -> None:
    # DecimalType(P, S) to DecimalType(P2, S) where P2 > P
    assert resolve_reader(DecimalType(19, 10), DecimalType(22, 10)) == DecimalReader(19, 10)


def test_struct_not_aligned() -> None:
    with pytest.raises(ResolveError):
        assert resolve_reader(StructType(), StringType())


def test_map_not_aligned() -> None:
    with pytest.raises(ResolveError):
        assert resolve_reader(MapType(1, StringType(), 2, IntegerType()), StringType())


def test_primitive_not_aligned() -> None:
    with pytest.raises(ResolveError):
        assert resolve_reader(IntegerType(), MapType(1, StringType(), 2, IntegerType()))


def test_integer_not_aligned() -> None:
    with pytest.raises(ResolveError):
        assert resolve_reader(IntegerType(), StringType())


def test_float_not_aligned() -> None:
    with pytest.raises(ResolveError):
        assert resolve_reader(FloatType(), StringType())


def test_string_not_aligned() -> None:
    with pytest.raises(ResolveError):
        assert resolve_reader(StringType(), FloatType())


def test_binary_not_aligned() -> None:
    with pytest.raises(ResolveError):
        assert resolve_reader(BinaryType(), FloatType())


def test_decimal_not_aligned() -> None:
    with pytest.raises(ResolveError):
        assert resolve_reader(DecimalType(22, 19), StringType())


def test_resolve_decimal_to_decimal_reduce_precision() -> None:
    # DecimalType(P, S) to DecimalType(P2, S) where P2 > P
    with pytest.raises(ResolveError) as exc_info:
        _ = resolve_reader(DecimalType(19, 10), DecimalType(10, 10)) == DecimalReader(22, 10)

    assert "Cannot reduce precision from decimal(19, 10) to decimal(10, 10)" in str(exc_info.value)


def test_resolve_decimal_to_decimal_change_scale() -> None:
    # Changing the scale is not a valid promotion, even when the precision widens.
    # Allowing it would reinterpret the file's unscaled integers at the wrong scale.
    with pytest.raises(ResolveError) as exc_info:
        _ = resolve_reader(DecimalType(9, 2), DecimalType(18, 4))

    assert "Cannot reduce precision from decimal(9, 2) to decimal(18, 4)" in str(exc_info.value)


def test_column_assignment() -> None:
    int_schema = {
        "type": "record",
        "name": "ints",
        "fields": [
            {"name": "a", "type": "int", "field-id": 1},
            {"name": "b", "type": "int", "field-id": 2},
            {"name": "c", "type": "int", "field-id": 3},
        ],
    }

    from fastavro import parse_schema, writer

    parsed_schema = parse_schema(int_schema)

    int_records = [
        {
            "a": 1,
            "b": 2,
            "c": 3,
        }
    ]

    with TemporaryDirectory() as tmpdir:
        tmp_avro_file = tmpdir + "/manifest.avro"
        with open(tmp_avro_file, "wb") as out:
            writer(out, parsed_schema, int_records)

        class Ints(Record):
            c: int = Field()
            d: int | None = Field()

        ints_schema = Schema(
            NestedField(3, "c", IntegerType(), required=True),
            NestedField(4, "d", IntegerType(), required=False),
        )

        with AvroFile[Ints](PyArrowFileIO().new_input(tmp_avro_file), ints_schema, {-1: Ints}) as reader:
            records = list(reader)

    assert repr(records) == "[Ints[3, None]]"


def test_default_reader_round_trip() -> None:
    integer = DefaultReader(1)
    boolean = DefaultReader(True)
    assert integer is not boolean
    for reader in (integer, boolean):
        assert copy.copy(reader) is reader
        assert copy.deepcopy(reader) is reader
        assert pickle.loads(pickle.dumps(reader)) is reader
    assert type(integer.default_value) is int
    assert boolean.default_value is True


def test_initial_default_types() -> None:
    schema = Schema(
        NestedField(1, "id", IntegerType(), initial_default=1),
        NestedField(2, "flag", BooleanType(), initial_default=True),
    )
    row = resolve_reader(Schema(), schema).read(StreamingBinaryDecoder(b""))
    assert type(row[0]) is int
    assert row[0] == 1
    assert row[1] is True


def test_resolver_initial_value() -> None:
    write_schema = Schema(
        NestedField(1, "name", StringType()),
        schema_id=1,
    )
    read_schema = Schema(
        NestedField(2, "something", StringType(), required=False, initial_default="vo"),
        schema_id=2,
    )

    assert resolve_reader(write_schema, read_schema) == StructReader(
        (
            (None, OptionReader(option=StringReader())),  # The one we skip
            (0, DefaultReader("vo")),
        ),
        Record,
        read_schema.as_struct(),
    )


@pytest.mark.parametrize("decoder_class", AVAILABLE_DECODERS)
def test_resolver_temporal_initial_value_reads_like_stored_value(decoder_class: Callable[[bytes], BinaryDecoder]) -> None:
    """A defaulted date must read as the same internal value as a date stored in the file."""
    read_schema = Schema(
        NestedField(2, "d", DateType(), required=True, initial_default=date(2020, 1, 1)),
        schema_id=2,
    )
    stored = resolve_reader(Schema(NestedField(2, "d", DateType(), required=True), schema_id=1), read_schema)
    defaulted = resolve_reader(Schema(schema_id=1), read_schema)

    # 2020-01-01 is 18262 days after the epoch, zigzag and varint encoded as an Avro int
    assert stored.read(decoder_class(b"\xac\x9d\x02"))[0] == defaulted.read(decoder_class(b""))[0] == 18262


def test_resolve_writer() -> None:
    actual = resolve_writer(record_schema=MANIFEST_ENTRY_SCHEMAS[2], file_schema=MANIFEST_ENTRY_SCHEMAS[1])
    expected = StructWriter(
        (
            (0, IntegerWriter()),
            (1, IntegerWriter()),
            (
                4,
                StructWriter(
                    (
                        (1, StringWriter()),
                        (2, StringWriter()),
                        (3, StructWriter(())),
                        (4, IntegerWriter()),
                        (5, IntegerWriter()),
                        (None, DefaultWriter(writer=IntegerWriter(), value=67108864)),
                        (6, OptionWriter(option=MapWriter(key_writer=IntegerWriter(), value_writer=IntegerWriter()))),
                        (7, OptionWriter(option=MapWriter(key_writer=IntegerWriter(), value_writer=IntegerWriter()))),
                        (8, OptionWriter(option=MapWriter(key_writer=IntegerWriter(), value_writer=IntegerWriter()))),
                        (9, OptionWriter(option=MapWriter(key_writer=IntegerWriter(), value_writer=IntegerWriter()))),
                        (10, OptionWriter(option=MapWriter(key_writer=IntegerWriter(), value_writer=BinaryWriter()))),
                        (11, OptionWriter(option=MapWriter(key_writer=IntegerWriter(), value_writer=BinaryWriter()))),
                        (12, OptionWriter(option=BinaryWriter())),
                        (13, OptionWriter(option=ListWriter(element_writer=IntegerWriter()))),
                        (15, OptionWriter(option=IntegerWriter())),
                    )
                ),
            ),
        )
    )

    assert actual == expected


def test_resolve_writer_promotion() -> None:
    with pytest.raises(ResolveError) as exc_info:
        _ = resolve_writer(
            record_schema=Schema(NestedField(field_id=1, name="floating", type=DoubleType(), required=True)),
            file_schema=Schema(NestedField(field_id=1, name="floating", type=FloatType(), required=True)),
        )

    assert "Cannot promote double to float" in str(exc_info.value)


def test_writer_ordering() -> None:
    actual = resolve_writer(
        record_schema=Schema(
            NestedField(field_id=1, name="str", type=StringType(), required=True),
            NestedField(field_id=2, name="dbl", type=DoubleType(), required=True),
        ),
        file_schema=Schema(
            NestedField(field_id=2, name="dbl", type=DoubleType(), required=True),
            NestedField(field_id=1, name="str", type=StringType(), required=True),
        ),
    )

    expected = StructWriter(((1, DoubleWriter()), (0, StringWriter())))

    assert actual == expected


def test_writer_one_more_field() -> None:
    actual = resolve_writer(
        record_schema=Schema(
            NestedField(field_id=3, name="bool", type=BooleanType(), required=True),
            NestedField(field_id=1, name="str", type=StringType(), required=True),
            NestedField(field_id=2, name="dbl", type=DoubleType(), required=True),
        ),
        file_schema=Schema(
            NestedField(field_id=2, name="dbl", type=DoubleType(), required=True),
            NestedField(field_id=1, name="str", type=StringType(), required=True),
        ),
    )

    expected = StructWriter(((2, DoubleWriter()), (1, StringWriter())))

    assert actual == expected


def test_optional_write_default() -> None:
    schema = Schema(NestedField(1, "count", IntegerType(), required=False, write_default=0))
    output = BytesIO()
    encoder = BinaryEncoder(output)
    resolve_writer(Schema(), schema).write(encoder, Record())
    resolve_writer(schema, schema).write(encoder, Record(None))

    decoder = StreamingBinaryDecoder(output.getvalue())
    reader = resolve_reader(schema, schema)
    assert reader.read(decoder)[0] == 0
    assert reader.read(decoder)[0] is None


def test_optional_date_write_default() -> None:
    schema = Schema(NestedField(1, "day", DateType(), required=False, write_default=date(1970, 1, 2)))
    output = BytesIO()
    resolve_writer(Schema(), schema).write(BinaryEncoder(output), Record())
    assert resolve_reader(schema, schema).read(StreamingBinaryDecoder(output.getvalue()))[0] == 1


def test_optional_timestamp_write_defaults() -> None:
    local = datetime(1970, 1, 1, 0, 0, 1)
    utc = local.replace(tzinfo=UTC)
    schema = Schema(
        NestedField(1, "ts", TimestampType(), write_default=local),
        NestedField(2, "tz", TimestamptzType(), write_default=utc),
        NestedField(3, "ts_ns", TimestampNanoType(), write_default=local),
        NestedField(4, "tz_ns", TimestamptzNanoType(), write_default=utc),
        NestedField(5, "precise_ns", TimestampNanoType(), write_default=1_000_000_123),
    )
    output = BytesIO()
    resolve_writer(Schema(), schema).write(BinaryEncoder(output), Record())
    reader = resolve_reader(schema, schema)
    for decoder in AVAILABLE_DECODERS:
        row = reader.read(decoder(output.getvalue()))
        assert row == Record(1_000_000, 1_000_000, 1_000_000_000, 1_000_000_000, 1_000_000_123)


def test_writer_missing_optional_in_read_schema() -> None:
    actual = resolve_writer(
        record_schema=Schema(),
        file_schema=Schema(
            NestedField(field_id=1, name="str", type=StringType(), required=False),
        ),
    )

    expected = StructWriter(field_writers=((None, OptionWriter(option=StringWriter())),))

    assert actual == expected


@pytest.mark.parametrize("decoder_class", AVAILABLE_DECODERS)
def test_enum_reader_skip_advances_the_decoder(decoder_class: Callable[[bytes], BinaryDecoder]) -> None:
    """Skipping an enum field must consume its bytes, or the next field is read from them."""
    # Two ints, zigzag encoded: the enum's ordinal 1, then the next field's value 12.
    decoder = decoder_class(b"\x02\x18")
    reader = EnumReader(ManifestEntryStatus, IntegerReader())

    reader.skip(decoder)

    assert IntegerReader().read(decoder) == 12


@pytest.mark.parametrize("decoder_class", AVAILABLE_DECODERS)
def test_enum_reader_skip_matches_read(decoder_class: Callable[[bytes], BinaryDecoder]) -> None:
    """Reading and skipping must leave the decoder at the same position."""
    encoded = b"\x02\x18"
    reader = EnumReader(ManifestEntryStatus, IntegerReader())

    read_decoder = decoder_class(encoded)
    assert reader.read(read_decoder) == ManifestEntryStatus.ADDED

    skip_decoder = decoder_class(encoded)
    reader.skip(skip_decoder)

    assert IntegerReader().read(read_decoder) == IntegerReader().read(skip_decoder)
