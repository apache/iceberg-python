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
import json
import re

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pyiceberg.catalog import Catalog
from pyiceberg.expressions import (
    And,
    BooleanExpression,
    BoundEqualTo,
    BoundGreaterThan,
    BoundIsNaN,
    BoundIsNull,
    BoundReference,
    Not,
    Or,
)
from pyiceberg.expressions.literals import literal
from pyiceberg.io.pyarrow import (
    PYARROW_FIELD_DOC_KEY,
    PYARROW_PARQUET_FIELD_ID_KEY,
    UnsupportedPyArrowTypeException,
    _ConvertToArrowSchema,
    _ConvertToIceberg,
    _ConvertToIcebergWithoutIDs,
    _expression_to_complementary_pyarrow,
    _geoarrow_crs_to_iceberg,
    _has_any_field_ids,
    _HasIds,
    _NaNUnmentionedTermsCollector,
    _pyarrow_schema_ensure_large_types,
    _pyarrow_schema_ensure_small_types,
    _to_requested_schema,
    pyarrow_to_schema,
    schema_to_pyarrow,
    visit_pyarrow,
)
from pyiceberg.schema import Accessor, Schema, visit
from pyiceberg.table.name_mapping import MappedField, NameMapping
from pyiceberg.types import (
    BinaryType,
    BooleanType,
    DateType,
    DecimalType,
    DoubleType,
    FixedType,
    FloatType,
    GeographyType,
    GeometryType,
    IcebergType,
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


def test_pyarrow_binary_to_iceberg() -> None:
    length = 23
    pyarrow_type = pa.binary(length)
    converted_iceberg_type = visit_pyarrow(pyarrow_type, _ConvertToIceberg())
    assert converted_iceberg_type == FixedType(length)
    assert visit(converted_iceberg_type, _ConvertToArrowSchema()) == pyarrow_type


def test_pyarrow_decimal128_to_iceberg() -> None:
    precision = 26
    scale = 20
    pyarrow_type = pa.decimal128(precision, scale)
    converted_iceberg_type = visit_pyarrow(pyarrow_type, _ConvertToIceberg())
    assert converted_iceberg_type == DecimalType(precision, scale)
    assert visit(converted_iceberg_type, _ConvertToArrowSchema()) == pyarrow_type


def test_pyarrow_decimal256_to_iceberg() -> None:
    precision = 26
    scale = 20
    pyarrow_type = pa.decimal256(precision, scale)
    with pytest.raises(TypeError, match=re.escape("Unsupported type: decimal256(26, 20)")):
        visit_pyarrow(pyarrow_type, _ConvertToIceberg())


def test_pyarrow_boolean_to_iceberg() -> None:
    pyarrow_type = pa.bool_()
    converted_iceberg_type = visit_pyarrow(pyarrow_type, _ConvertToIceberg())
    assert converted_iceberg_type == BooleanType()
    assert visit(converted_iceberg_type, _ConvertToArrowSchema()) == pyarrow_type


def test_pyarrow_int8_to_iceberg() -> None:
    pyarrow_type = pa.int8()
    converted_iceberg_type = visit_pyarrow(pyarrow_type, _ConvertToIceberg())
    assert converted_iceberg_type == IntegerType()


def test_pyarrow_int16_to_iceberg() -> None:
    pyarrow_type = pa.int16()
    converted_iceberg_type = visit_pyarrow(pyarrow_type, _ConvertToIceberg())
    assert converted_iceberg_type == IntegerType()


def test_pyarrow_int32_to_iceberg() -> None:
    pyarrow_type = pa.int32()
    converted_iceberg_type = visit_pyarrow(pyarrow_type, _ConvertToIceberg())
    assert converted_iceberg_type == IntegerType()
    assert visit(converted_iceberg_type, _ConvertToArrowSchema()) == pyarrow_type


def test_pyarrow_int64_to_iceberg() -> None:
    pyarrow_type = pa.int64()
    converted_iceberg_type = visit_pyarrow(pyarrow_type, _ConvertToIceberg())
    assert converted_iceberg_type == LongType()
    assert visit(converted_iceberg_type, _ConvertToArrowSchema()) == pyarrow_type


def test_pyarrow_float16_to_iceberg() -> None:
    pyarrow_type = pa.float16()
    converted_iceberg_type = visit_pyarrow(pyarrow_type, _ConvertToIceberg())
    assert converted_iceberg_type == FloatType()


def test_pyarrow_float32_to_iceberg() -> None:
    pyarrow_type = pa.float32()
    converted_iceberg_type = visit_pyarrow(pyarrow_type, _ConvertToIceberg())
    assert converted_iceberg_type == FloatType()
    assert visit(converted_iceberg_type, _ConvertToArrowSchema()) == pyarrow_type


def test_pyarrow_float64_to_iceberg() -> None:
    pyarrow_type = pa.float64()
    converted_iceberg_type = visit_pyarrow(pyarrow_type, _ConvertToIceberg())
    assert converted_iceberg_type == DoubleType()
    assert visit(converted_iceberg_type, _ConvertToArrowSchema()) == pyarrow_type


def test_pyarrow_date32_to_iceberg() -> None:
    pyarrow_type = pa.date32()
    converted_iceberg_type = visit_pyarrow(pyarrow_type, _ConvertToIceberg())
    assert converted_iceberg_type == DateType()
    assert visit(converted_iceberg_type, _ConvertToArrowSchema()) == pyarrow_type


def test_pyarrow_date64_to_iceberg() -> None:
    pyarrow_type = pa.date64()
    with pytest.raises(TypeError, match=re.escape("Unsupported type: date64")):
        visit_pyarrow(pyarrow_type, _ConvertToIceberg())


def test_pyarrow_time32_to_iceberg() -> None:
    pyarrow_type = pa.time32("ms")
    with pytest.raises(TypeError, match=re.escape("Unsupported type: time32[ms]")):
        visit_pyarrow(pyarrow_type, _ConvertToIceberg())
    pyarrow_type = pa.time32("s")
    with pytest.raises(TypeError, match=re.escape("Unsupported type: time32[s]")):
        visit_pyarrow(pyarrow_type, _ConvertToIceberg())


def test_pyarrow_time64_us_to_iceberg() -> None:
    pyarrow_type = pa.time64("us")
    converted_iceberg_type = visit_pyarrow(pyarrow_type, _ConvertToIceberg())
    assert converted_iceberg_type == TimeType()
    assert visit(converted_iceberg_type, _ConvertToArrowSchema()) == pyarrow_type


def test_pyarrow_time64_ns_to_iceberg() -> None:
    pyarrow_type = pa.time64("ns")
    with pytest.raises(
        TypeError,
        match=re.escape(
            "Iceberg does not yet support 'ns' time precision. Use 'downcast-ns-timestamp-to-us-on-write' "
            "configuration property to automatically downcast 'ns' to 'us' on write."
        ),
    ):
        visit_pyarrow(pyarrow_type, _ConvertToIceberg())


def test_pyarrow_time64_ns_to_iceberg_downcast() -> None:
    pyarrow_type = pa.time64("ns")
    converted_iceberg_type = visit_pyarrow(pyarrow_type, _ConvertToIceberg(downcast_ns_timestamp_to_us=True))
    assert converted_iceberg_type == TimeType()
    # 'ns' time is downcast to 'us' precision
    assert visit(converted_iceberg_type, _ConvertToArrowSchema()) == pa.time64("us")


@pytest.mark.parametrize("precision", ["s", "ms", "us", "ns"])
def test_pyarrow_timestamp_to_iceberg(precision: str) -> None:
    pyarrow_type = pa.timestamp(unit=precision)
    converted_iceberg_type = visit_pyarrow(pyarrow_type, _ConvertToIceberg(downcast_ns_timestamp_to_us=True))
    assert converted_iceberg_type == TimestampType()
    # all timestamp types are converted to 'us' precision
    assert visit(converted_iceberg_type, _ConvertToArrowSchema()) == pa.timestamp(unit="us")


def test_pyarrow_timestamp_invalid_units() -> None:
    pyarrow_type = pa.timestamp(unit="ns")
    with pytest.raises(
        TypeError,
        match=re.escape(
            "Iceberg does not yet support 'ns' timestamp precision. Use 'downcast-ns-timestamp-to-us-on-write' "
            "configuration property to automatically downcast 'ns' to 'us' on write."
        ),
    ):
        visit_pyarrow(pyarrow_type, _ConvertToIceberg())


def test_pyarrow_timestamp_tz_to_iceberg() -> None:
    pyarrow_type = pa.timestamp(unit="us", tz="UTC")
    pyarrow_type_zero_offset = pa.timestamp(unit="us", tz="+00:00")
    converted_iceberg_type = visit_pyarrow(pyarrow_type, _ConvertToIceberg())
    converted_iceberg_type_zero_offset = visit_pyarrow(pyarrow_type_zero_offset, _ConvertToIceberg())
    assert converted_iceberg_type == TimestamptzType()
    assert converted_iceberg_type_zero_offset == TimestamptzType()
    assert visit(converted_iceberg_type, _ConvertToArrowSchema()) == pyarrow_type
    assert visit(converted_iceberg_type_zero_offset, _ConvertToArrowSchema()) == pyarrow_type


def test_pyarrow_timestamp_tz_invalid_units() -> None:
    pyarrow_type = pa.timestamp(unit="ns", tz="UTC")
    with pytest.raises(
        TypeError,
        match=re.escape(
            "Iceberg does not yet support 'ns' timestamp precision. Use 'downcast-ns-timestamp-to-us-on-write' "
            "configuration property to automatically downcast 'ns' to 'us' on write."
        ),
    ):
        visit_pyarrow(pyarrow_type, _ConvertToIceberg())


def test_pyarrow_timestamp_tz_invalid_tz() -> None:
    pyarrow_type = pa.timestamp(unit="us", tz="US/Pacific")
    with pytest.raises(TypeError, match=re.escape("Unsupported type: timestamp[us, tz=US/Pacific]")):
        visit_pyarrow(pyarrow_type, _ConvertToIceberg())


def test_pyarrow_timestamp_ns_tz_invalid_tz() -> None:
    pyarrow_type = pa.timestamp(unit="ns", tz="US/Pacific")
    with pytest.raises(TypeError, match=re.escape("Unsupported type: timestamp[ns, tz=US/Pacific]")):
        visit_pyarrow(pyarrow_type, _ConvertToIceberg(format_version=3))


def test_pyarrow_timestamp_ns_no_tz_accepted() -> None:
    pyarrow_type = pa.timestamp(unit="ns")
    converted = visit_pyarrow(pyarrow_type, _ConvertToIceberg(format_version=3))
    assert converted == TimestampNanoType()


@pytest.mark.parametrize("pyarrow_type", [pa.string(), pa.large_string(), pa.string_view()])
def test_pyarrow_string_to_iceberg(pyarrow_type: pa.DataType) -> None:
    converted_iceberg_type = visit_pyarrow(pyarrow_type, _ConvertToIceberg())
    assert converted_iceberg_type == StringType()
    assert visit(converted_iceberg_type, _ConvertToArrowSchema()) == pa.large_string()


@pytest.mark.parametrize("pyarrow_type", [pa.binary(), pa.large_binary(), pa.binary_view()])
def test_pyarrow_variable_binary_to_iceberg(pyarrow_type: pa.DataType) -> None:
    converted_iceberg_type = visit_pyarrow(pyarrow_type, _ConvertToIceberg())
    assert converted_iceberg_type == BinaryType()
    assert visit(converted_iceberg_type, _ConvertToArrowSchema()) == pa.large_binary()


def test_pyarrow_geoarrow_edges_to_iceberg() -> None:
    ga = pytest.importorskip("geoarrow.types")

    for edges in ("planar", "spherical", "vincenty", "thomas", "andoyer", "karney"):
        expected = GeometryType() if edges == "planar" else GeographyType(algorithm=edges)
        for type_spec in (ga.wkb, ga.large_wkb):
            arrow_type = type_spec(crs="OGC:CRS84", edge_type=edges).to_pyarrow()
            assert visit_pyarrow(arrow_type, _ConvertToIceberg(format_version=3)) == expected


def test_pyarrow_geoarrow_crs_to_iceberg() -> None:
    ga = pytest.importorskip("geoarrow.types")

    crs84 = ga.OGC_CRS84.to_json_dict()
    epsg4326 = ga.OGC_CRS84.to_json_dict()
    epsg4326["name"] = "WGS 84"
    epsg4326["id"] = {"authority": "EPSG", "code": 4326}
    epsg4326["coordinate_system"]["axis"].reverse()
    for crs, expected_crs in (
        (None, "srid:0"),
        ("OGC:CRS84", "OGC:CRS84"),
        ("ogc:crs84", "ogc:crs84"),
        ("EPSG:4326", "OGC:CRS84"),
        ("epsg:4326", "epsg:4326"),
        (" \tEPSG:4326\n", " \tEPSG:4326\n"),
        (crs84, "OGC:CRS84"),
        (epsg4326, "OGC:CRS84"),
        (json.dumps(epsg4326), "OGC:CRS84"),
        (ga.OGC_CRS84, "OGC:CRS84"),
        ("EPSG:3857", "EPSG:3857"),
        ({"id": {"authority": "EPSG", "code": 3857}}, "EPSG:3857"),
        ({"id": {"authority": "CUSTOM", "code": 1.5}}, "CUSTOM:1.5"),
        ({"id": {"authority": "CUSTOM", "code": ""}}, "CUSTOM:"),
        ("CUSTOM:" + "x" * 250, "CUSTOM:" + "x" * 250),
        ({"id": {"authority": "CUSTOM", "code": "x" * 250}}, "CUSTOM:" + "x" * 250),
    ):
        for edges in ("planar", "spherical"):
            arrow_type = ga.wkb(crs=crs, edge_type=edges).to_pyarrow()
            expected = GeometryType(expected_crs) if edges == "planar" else GeographyType(expected_crs, edges)
            assert visit_pyarrow(arrow_type, _ConvertToIceberg(format_version=3)) == expected


def test_pyarrow_geoarrow_crs_matches_parquet() -> None:
    ga = pytest.importorskip("geoarrow.types")

    for crs in ("OGC:CRS84", "EPSG:4326", "ogc:crs84", "epsg:4326", " EPSG:4326 ", "EPSG:3857", "srid:4326"):
        for edges in ("planar", "spherical"):
            arrow_type = ga.wkb(crs=crs, edge_type=edges).to_pyarrow()
            array = pa.ExtensionArray.from_storage(arrow_type, pa.array([], type=arrow_type.storage_type))
            sink = pa.BufferOutputStream()
            pq.write_table(pa.table({"geom": array}), sink)
            logical_type = pq.read_metadata(pa.BufferReader(sink.getvalue())).schema.column(0).logical_type
            if logical_type.type not in ("GEOMETRY", "GEOGRAPHY"):
                pytest.skip("PyArrow does not support geospatial Parquet logical types")
            parquet_crs = json.loads(logical_type.to_json()).get("crs", "OGC:CRS84")
            iceberg_type = visit_pyarrow(arrow_type, _ConvertToIceberg(format_version=3))
            assert isinstance(iceberg_type, (GeometryType, GeographyType))
            assert iceberg_type.crs == parquet_crs


def test_pyarrow_geoarrow_crs_without_authority_to_iceberg() -> None:
    ga = pytest.importorskip("geoarrow.types")

    crs = ga.OGC_CRS84.to_json_dict()
    del crs["id"]
    arrow_type = ga.wkb(crs=crs).to_pyarrow()
    with pytest.raises(ValueError, match="PROJJSON CRS must have an authority/code ID"):
        visit_pyarrow(arrow_type, _ConvertToIceberg(format_version=3))


def test_pyarrow_geoarrow_invalid_crs() -> None:
    ga = pytest.importorskip("geoarrow.types")

    for crs in ("", " \t\n"):
        for edges in ("planar", "spherical"):
            arrow_type = ga.wkb(crs=crs, edge_type=edges).to_pyarrow()
            with pytest.raises(ValueError, match="Geospatial CRS must be non-empty"):
                visit_pyarrow(arrow_type, _ConvertToIceberg(format_version=3))


def test_pyarrow_geoarrow_invalid_crs_id() -> None:
    ga = pytest.importorskip("geoarrow.types")

    crs_id: object
    for crs_id in (
        None,
        [],
        {"authority": "", "code": 4326},
        {"authority": 42, "code": 4326},
        {"authority": "EPSG"},
        {"authority": "EPSG", "code": None},
        {"authority": "EPSG", "code": True},
        {"authority": "EPSG", "code": False},
    ):
        arrow_type = ga.wkb(crs={"id": crs_id}).to_pyarrow()
        with pytest.raises(ValueError, match="PROJJSON CRS must have an authority/code ID"):
            visit_pyarrow(arrow_type, _ConvertToIceberg(format_version=3))


def test_geoarrow_crs_metadata_values() -> None:
    # GeoArrow constructors parse JSON strings before serializing extension metadata.
    for crs in ("{}", "[]", '{"name":"custom"}'):
        assert _geoarrow_crs_to_iceberg(crs) == crs
    invalid_crs: object
    for invalid_crs in (42, 1.5, True, []):
        with pytest.raises(ValueError, match="GeoArrow CRS must be a string, a PROJJSON object, or null"):
            _geoarrow_crs_to_iceberg(invalid_crs)


def test_pyarrow_geoarrow_schema_to_iceberg() -> None:
    ga = pytest.importorskip("geoarrow.types")

    schema = pa.schema(
        [
            pa.field("geometry", ga.wkb(crs=None).to_pyarrow()),
            pa.field("geography", ga.wkb(crs="EPSG:4326", edge_type="karney").to_pyarrow()),
        ]
    )
    converted = Catalog._convert_schema_if_needed(schema, format_version=3)
    assert converted.fields[0].field_type == GeometryType("srid:0")
    assert converted.fields[1].field_type == GeographyType("OGC:CRS84", "karney")

    expected = Schema(
        NestedField(1, "geometry", GeometryType("srid:0")),
        NestedField(2, "geography", GeographyType("OGC:CRS84", "karney")),
    )
    assert pyarrow_to_schema(schema, name_mapping=expected.name_mapping, format_version=3) == expected
    assert pyarrow_to_schema(schema_to_pyarrow(expected), format_version=3) == expected


def test_pyarrow_struct_to_iceberg() -> None:
    pyarrow_struct = pa.struct(
        [
            pa.field("foo", pa.string(), nullable=True, metadata={"PARQUET:field_id": "1", "doc": "foo doc"}),
            pa.field("bar", pa.int32(), nullable=False, metadata={"PARQUET:field_id": "2"}),
            pa.field("baz", pa.bool_(), nullable=True, metadata={"PARQUET:field_id": "3"}),
        ]
    )
    expected = StructType(
        NestedField(field_id=1, name="foo", field_type=StringType(), required=False, doc="foo doc"),
        NestedField(field_id=2, name="bar", field_type=IntegerType(), required=True),
        NestedField(field_id=3, name="baz", field_type=BooleanType(), required=False),
    )
    assert visit_pyarrow(pyarrow_struct, _ConvertToIceberg()) == expected


def test_pyarrow_list_to_iceberg() -> None:
    pyarrow_list = pa.list_(pa.field("element", pa.int32(), nullable=False, metadata={"PARQUET:field_id": "1"}))
    expected = ListType(
        element_id=1,
        element_type=IntegerType(),
        element_required=True,
    )
    assert visit_pyarrow(pyarrow_list, _ConvertToIceberg()) == expected


def test_pyarrow_large_list_to_iceberg() -> None:
    pyarrow_list = pa.large_list(pa.field("element", pa.int32(), nullable=False, metadata={"PARQUET:field_id": "1"}))
    expected = ListType(
        element_id=1,
        element_type=IntegerType(),
        element_required=True,
    )
    assert visit_pyarrow(pyarrow_list, _ConvertToIceberg()) == expected


def test_pyarrow_fixed_size_list_to_iceberg() -> None:
    pyarrow_list = pa.list_(pa.field("element", pa.int32(), nullable=False, metadata={"PARQUET:field_id": "1"}), 1)
    expected = ListType(
        element_id=1,
        element_type=IntegerType(),
        element_required=True,
    )
    assert visit_pyarrow(pyarrow_list, _ConvertToIceberg()) == expected


def test_pyarrow_map_to_iceberg() -> None:
    pyarrow_map = pa.map_(
        pa.field("key", pa.int32(), nullable=False, metadata={"PARQUET:field_id": "1"}),
        pa.field("value", pa.string(), nullable=False, metadata={"PARQUET:field_id": "2"}),
    )
    expected = MapType(
        key_id=1,
        key_type=IntegerType(),
        value_id=2,
        value_type=StringType(),
        value_required=True,
    )
    assert visit_pyarrow(pyarrow_map, _ConvertToIceberg()) == expected


@pytest.mark.parametrize(
    "value_type, expected_result",
    [
        (pa.string(), StringType()),
        (pa.int32(), IntegerType()),
        (pa.float64(), DoubleType()),
    ],
)
def test_pyarrow_dictionary_encoded_type_to_iceberg(value_type: pa.DataType, expected_result: IcebergType) -> None:
    pyarrow_dict = pa.dictionary(pa.int32(), value_type)
    assert visit_pyarrow(pyarrow_dict, _ConvertToIceberg()) == expected_result


def test_every_supported_pyarrow_primitive_type_maps_to_iceberg() -> None:
    """Every primitive Arrow type supported by the converter maps to the expected Iceberg type."""
    cases: list[tuple[pa.DataType, IcebergType]] = [
        (pa.bool_(), BooleanType()),
        (pa.int8(), IntegerType()),
        (pa.int16(), IntegerType()),
        (pa.int32(), IntegerType()),
        (pa.int64(), LongType()),
        (pa.uint8(), IntegerType()),
        (pa.uint16(), IntegerType()),
        (pa.uint32(), LongType()),
        (pa.uint64(), LongType()),
        (pa.float16(), FloatType()),
        (pa.float32(), FloatType()),
        (pa.float64(), DoubleType()),
        (pa.decimal128(38, 9), DecimalType(38, 9)),
        (pa.string(), StringType()),
        (pa.large_string(), StringType()),
        (pa.string_view(), StringType()),
        (pa.binary(), BinaryType()),
        (pa.large_binary(), BinaryType()),
        (pa.binary_view(), BinaryType()),
        (pa.binary(16), FixedType(16)),
        (pa.date32(), DateType()),
        (pa.time64("us"), TimeType()),
        (pa.timestamp("s"), TimestampType()),
        (pa.timestamp("ms"), TimestampType()),
        (pa.timestamp("us"), TimestampType()),
        (pa.timestamp("ns"), TimestampNanoType()),
        (pa.timestamp("us", tz="UTC"), TimestamptzType()),
        (pa.timestamp("ns", tz="UTC"), TimestamptzNanoType()),
        (pa.null(), UnknownType()),
        (pa.uuid(), UUIDType()),
    ]

    for pyarrow_type, expected in cases:
        assert visit_pyarrow(pyarrow_type, _ConvertToIceberg(format_version=3)) == expected, pyarrow_type


def test_every_unsupported_pyarrow_primitive_type_is_rejected() -> None:
    """Primitive Arrow types without an Iceberg equivalent raise instead of being coerced."""
    unsupported: list[pa.DataType] = [
        pa.decimal256(76, 9),
        pa.date64(),
        pa.time32("s"),
        pa.time32("ms"),
        pa.time64("ns"),
        pa.duration("us"),
    ]

    for pyarrow_type in unsupported:
        with pytest.raises(TypeError):
            visit_pyarrow(pyarrow_type, _ConvertToIceberg(format_version=3))


@pytest.mark.parametrize("doc", [None, "", "Column description"])
def test_field_docs_round_trip_through_pyarrow(doc: str | None) -> None:
    schema = Schema(NestedField(1, "col", LongType(), doc=doc))
    metadata = {PYARROW_PARQUET_FIELD_ID_KEY: b"1"}
    if doc is not None:
        metadata[PYARROW_FIELD_DOC_KEY] = doc.encode()
    arrow_schema = pa.schema([pa.field("col", pa.int64(), metadata=metadata)])

    assert schema_to_pyarrow(schema).equals(arrow_schema, check_metadata=True)
    assert pyarrow_to_schema(arrow_schema).find_field(1).doc == doc


def test_pyarrow_projection_preserves_empty_field_doc() -> None:
    schema = Schema(NestedField(1, "col", LongType(), doc=""))
    batch = pa.record_batch([[1]], names=["col"])

    projected = _to_requested_schema(schema, schema, batch)

    assert projected.schema.field("col").metadata == {PYARROW_FIELD_DOC_KEY: b""}


def test_every_iceberg_primitive_type_round_trips_through_pyarrow() -> None:
    """Every primitive Iceberg type maps to the expected Arrow type and back."""
    cases: list[tuple[IcebergType, pa.DataType]] = [
        (BooleanType(), pa.bool_()),
        (IntegerType(), pa.int32()),
        (LongType(), pa.int64()),
        (FloatType(), pa.float32()),
        (DoubleType(), pa.float64()),
        (DecimalType(38, 9), pa.decimal128(38, 9)),
        (DateType(), pa.date32()),
        (TimeType(), pa.time64("us")),
        (TimestampType(), pa.timestamp("us")),
        (TimestampNanoType(), pa.timestamp("ns")),
        (TimestamptzType(), pa.timestamp("us", tz="UTC")),
        (TimestamptzNanoType(), pa.timestamp("ns", tz="UTC")),
        (StringType(), pa.large_string()),
        (UUIDType(), pa.uuid()),
        (UnknownType(), pa.null()),
        (BinaryType(), pa.large_binary()),
        (FixedType(16), pa.binary(16)),
    ]

    for iceberg_type, expected in cases:
        pyarrow_type = visit(iceberg_type, _ConvertToArrowSchema())
        assert pyarrow_type == expected, iceberg_type
        assert visit_pyarrow(pyarrow_type, _ConvertToIceberg(format_version=3)) == iceberg_type, iceberg_type


def test_unsigned_32_bit_integers_map_to_long_in_nested_types_and_dictionaries() -> None:
    # The values of a dictionary are the data, its indices are not
    assert visit_pyarrow(pa.dictionary(pa.int8(), pa.uint32()), _ConvertToIceberg()) == LongType()
    assert visit_pyarrow(pa.dictionary(pa.uint32(), pa.string()), _ConvertToIceberg()) == StringType()

    nested = pa.schema(
        [
            pa.field("list", pa.list_(pa.uint32())),
            pa.field("large_list", pa.large_list(pa.uint32())),
            pa.field("fixed_size_list", pa.list_(pa.uint32(), 2)),
            pa.field("map", pa.map_(pa.uint32(), pa.uint16())),
            pa.field("struct", pa.struct([pa.field("u", pa.uint32())])),
        ]
    )
    assert visit_pyarrow(nested, _ConvertToIcebergWithoutIDs()) == Schema(
        NestedField(-1, "list", ListType(-1, LongType(), element_required=False), required=False),
        NestedField(-1, "large_list", ListType(-1, LongType(), element_required=False), required=False),
        NestedField(-1, "fixed_size_list", ListType(-1, LongType(), element_required=False), required=False),
        NestedField(-1, "map", MapType(-1, LongType(), -1, IntegerType(), value_required=False), required=False),
        NestedField(-1, "struct", StructType(NestedField(-1, "u", LongType(), required=False)), required=False),
    )


def test_round_schema_conversion_simple(table_schema_simple: Schema) -> None:
    actual = str(pyarrow_to_schema(schema_to_pyarrow(table_schema_simple)))
    expected = """table {
  1: foo: optional string
  2: bar: required int
  3: baz: optional boolean
}"""
    assert actual == expected


def test_round_schema_conversion_nested(table_schema_nested: Schema) -> None:
    actual = str(pyarrow_to_schema(schema_to_pyarrow(table_schema_nested)))
    expected = """table {
  1: foo: optional string
  2: bar: required int
  3: baz: optional boolean
  4: qux: required list<string>
  6: quux: required map<string, map<string, int>>
  11: location: required list<struct<13: latitude: optional float, 14: longitude: optional float>>
  15: person: optional struct<16: name: optional string, 17: age: required int>
}"""
    assert actual == expected


def test_round_schema_large_string() -> None:
    schema = pa.schema([pa.field("animals", pa.large_string())])
    actual = str(pyarrow_to_schema(schema, name_mapping=NameMapping([MappedField(field_id=1, names=["animals"])])))
    expected = """table {
  1: animals: optional string
}"""
    assert actual == expected


def test_simple_schema_has_missing_ids() -> None:
    schema = pa.schema(
        [
            pa.field("foo", pa.string(), nullable=False),
        ]
    )
    visitor = _HasIds()
    has_ids = visit_pyarrow(schema, visitor)
    assert not has_ids


def test_simple_schema_has_missing_ids_partial() -> None:
    schema = pa.schema(
        [
            pa.field("foo", pa.string(), nullable=False, metadata={"PARQUET:field_id": "1", "doc": "foo doc"}),
            pa.field("bar", pa.int32(), nullable=False),
        ]
    )
    visitor = _HasIds()
    has_ids = visit_pyarrow(schema, visitor)
    assert not has_ids


def test_pyarrow_to_schema_rejects_duplicate_explicit_ids_with_missing_ids() -> None:
    schema = pa.schema(
        [
            pa.field("a", pa.int64(), metadata={"PARQUET:field_id": "1"}),
            pa.field("b", pa.int64(), metadata={"PARQUET:field_id": "1"}),
            pa.field("c", pa.int64()),
        ]
    )
    name_mapping = NameMapping(
        [
            MappedField(field_id=1, names=["a"]),
            MappedField(field_id=2, names=["b"]),
            MappedField(field_id=3, names=["c"]),
        ]
    )

    with pytest.raises(ValueError, match="Invalid schema, multiple fields for id 1: a and b"):
        pyarrow_to_schema(schema, name_mapping=name_mapping)

    duplicate_schemas = [
        # Nested fields sharing an ID, with an untagged sibling
        (
            pa.schema(
                [
                    pa.field(
                        "s",
                        pa.struct(
                            [
                                pa.field("x", pa.int64(), metadata={"PARQUET:field_id": "2"}),
                                pa.field("y", pa.int64(), metadata={"PARQUET:field_id": "2"}),
                            ]
                        ),
                        metadata={"PARQUET:field_id": "1"},
                    ),
                    pa.field("c", pa.int64()),
                ]
            ),
            "multiple fields for id 2: s.x and s.y",
        ),
        # List element sharing the list field's ID, with an untagged sibling
        (
            pa.schema(
                [
                    pa.field(
                        "l",
                        pa.list_(pa.field("element", pa.int64(), metadata={"PARQUET:field_id": "1"})),
                        metadata={"PARQUET:field_id": "1"},
                    ),
                    pa.field("c", pa.int64()),
                ]
            ),
            "multiple fields for id 1: l.element and l",
        ),
        # Map key and value sharing an ID, with an untagged sibling
        (
            pa.schema(
                [
                    pa.field(
                        "m",
                        pa.map_(
                            pa.field("key", pa.string(), nullable=False, metadata={"PARQUET:field_id": "2"}),
                            pa.field("value", pa.int64(), metadata={"PARQUET:field_id": "2"}),
                        ),
                        metadata={"PARQUET:field_id": "1"},
                    ),
                    pa.field("c", pa.int64()),
                ]
            ),
            "multiple fields for id 2: m.key and m.value",
        ),
    ]
    for duplicate_schema, message in duplicate_schemas:
        with pytest.raises(ValueError, match=re.escape(message)):
            pyarrow_to_schema(duplicate_schema, name_mapping=name_mapping)

    # Repeated -1 is the unassigned marker, not a duplicate
    unassigned = pa.schema(
        [
            pa.field("a", pa.int64(), metadata={"PARQUET:field_id": "-1"}),
            pa.field("b", pa.int64(), metadata={"PARQUET:field_id": "-1"}),
            pa.field("c", pa.int64()),
        ]
    )
    assert [field.field_id for field in pyarrow_to_schema(unassigned, name_mapping=name_mapping).fields] == [1, 2, 3]


def test_nested_schema_has_missing_ids() -> None:
    schema = pa.schema(
        [
            pa.field("foo", pa.string(), nullable=False),
            pa.field(
                "quux",
                pa.map_(
                    pa.string(),
                    pa.map_(pa.string(), pa.int32()),
                ),
                nullable=False,
            ),
        ]
    )
    visitor = _HasIds()
    has_ids = visit_pyarrow(schema, visitor)
    assert not has_ids


def test_nested_schema_has_ids() -> None:
    schema = pa.schema(
        [
            pa.field("foo", pa.string(), nullable=False, metadata={"PARQUET:field_id": "1", "doc": "foo doc"}),
            pa.field(
                "quux",
                pa.map_(
                    pa.field("key", pa.string(), nullable=False, metadata={"PARQUET:field_id": "7"}),
                    pa.field(
                        "value",
                        pa.map_(
                            pa.field("key", pa.string(), nullable=False, metadata={"PARQUET:field_id": "9"}),
                            pa.field("value", pa.int32(), metadata={"PARQUET:field_id": "10"}),
                        ),
                        nullable=False,
                        metadata={"PARQUET:field_id": "8"},
                    ),
                ),
                nullable=False,
                metadata={"PARQUET:field_id": "6", "doc": "quux doc"},
            ),
        ]
    )
    visitor = _HasIds()
    has_ids = visit_pyarrow(schema, visitor)
    assert has_ids


def test_nested_schema_has_partial_missing_ids() -> None:
    schema = pa.schema(
        [
            pa.field("foo", pa.string(), nullable=False, metadata={"PARQUET:field_id": "1", "doc": "foo doc"}),
            pa.field(
                "quux",
                pa.map_(
                    pa.field("key", pa.string(), nullable=False, metadata={"PARQUET:field_id": "7"}),
                    pa.field(
                        "value",
                        pa.map_(pa.field("key", pa.string(), nullable=False), pa.field("value", pa.int32())),
                        nullable=False,
                    ),
                ),
                nullable=False,
                metadata={"PARQUET:field_id": "6", "doc": "quux doc"},
            ),
        ]
    )
    visitor = _HasIds()
    has_ids = visit_pyarrow(schema, visitor)
    assert not has_ids


def _id(field_id: int) -> dict[str, str]:
    return {"PARQUET:field_id": str(field_id)}


def test_pyarrow_to_schema_prunes_fields_without_ids() -> None:
    # A Databricks UniForm file may attach IDs only to data columns, leaving
    # row-tracking columns unannotated. Without pruning, the file falls back to
    # name mapping, which fails when physical names differ from the mapped names.
    file_schema = pa.schema(
        [
            pa.field("col-2b93b371", pa.string(), metadata=_id(1)),
            pa.field("_row-id-col-922d6355", pa.int64()),
        ]
    )
    expected = Schema(NestedField(1, "col-2b93b371", StringType(), required=False))
    name_mappings = [None, NameMapping([MappedField(field_id=1, names=["store_id"])])]
    for name_mapping in name_mappings:
        assert pyarrow_to_schema(file_schema, name_mapping, prune_fields_without_ids=True) == expected


def test_pyarrow_to_schema_partial_ids_without_pruning() -> None:
    # Without pruning (e.g. on write), partial IDs still fall back to the name mapping
    file_schema = pa.schema(
        [
            pa.field("foo", pa.string(), metadata=_id(1)),
            pa.field("bar", pa.int64()),
        ]
    )
    with pytest.raises(ValueError, match="Parquet file does not have field-ids"):
        pyarrow_to_schema(file_schema)


def test_pyarrow_to_schema_prunes_before_type_conversion() -> None:
    # time32[ms] is not supported, but the column has no ID so it is never read
    file_schema = pa.schema(
        [
            pa.field("foo", pa.string(), metadata=_id(1)),
            pa.field("bar", pa.time32("ms")),
        ]
    )
    expected = Schema(NestedField(1, "foo", StringType(), required=False))
    assert pyarrow_to_schema(file_schema, prune_fields_without_ids=True) == expected


def test_pyarrow_to_schema_reads_by_id_when_all_fields_pruned() -> None:
    # The only ID is on a list whose element has none, so every field is pruned. The file
    # still has field IDs, so it is read by ID (like with one more column with an ID) instead
    # of falling back to the name mapping.
    file_schema = pa.schema(
        [
            pa.field("foo", pa.list_(pa.field("element", pa.int32())), metadata=_id(1)),
            pa.field("bar", pa.string()),
        ]
    )
    name_mapping = NameMapping(
        [
            MappedField(field_id=1, names=["foo"], fields=[MappedField(field_id=3, names=["element"])]),
            MappedField(field_id=2, names=["bar"]),
        ]
    )
    assert pyarrow_to_schema(file_schema, name_mapping, prune_fields_without_ids=True) == Schema()


def test_pyarrow_to_schema_prunes_nested_fields_without_ids() -> None:
    schema = pa.schema(
        [
            pa.field("foo", pa.string(), nullable=False, metadata={"PARQUET:field_id": "1", "doc": "foo doc"}),
            pa.field(
                "quux",
                pa.map_(
                    pa.field("key", pa.string(), nullable=False, metadata=_id(7)),
                    pa.field(
                        "value",
                        pa.map_(pa.field("key", pa.string(), nullable=False), pa.field("value", pa.int32())),
                        nullable=False,
                    ),
                ),
                nullable=False,
                metadata={"PARQUET:field_id": "6", "doc": "quux doc"},
            ),
            pa.field(
                "person",
                pa.struct(
                    [
                        pa.field("name", pa.string(), metadata=_id(16)),
                        pa.field("age", pa.int32()),
                    ]
                ),
                metadata=_id(15),
            ),
        ]
    )
    actual = str(pyarrow_to_schema(schema, prune_fields_without_ids=True))
    expected = """table {
  1: foo: required string (foo doc)
  6: quux: required map<string, map<string, int>> (quux doc)
  15: person: optional struct<16: name: optional string>
}"""
    assert actual == expected


def test_pyarrow_to_schema_prunes_list_without_element_id() -> None:
    schema = pa.schema(
        [
            pa.field("foo", pa.string(), metadata=_id(1)),
            pa.field("no_element_id", pa.list_(pa.field("element", pa.int32())), metadata=_id(2)),
            pa.field("with_element_id", pa.list_(pa.field("element", pa.int32(), metadata=_id(4))), metadata=_id(3)),
        ]
    )
    expected = Schema(
        NestedField(1, "foo", StringType(), required=False),
        NestedField(3, "with_element_id", ListType(4, IntegerType(), element_required=False), required=False),
    )
    assert pyarrow_to_schema(schema, prune_fields_without_ids=True) == expected


@pytest.mark.parametrize(
    "key_metadata, value_metadata, expected_key_id, expected_value_id",
    [
        (None, _id(4), None, 4),  # value only; key gets a placeholder and is matched by position
        (_id(3), None, 3, None),  # key only; value gets a placeholder and is matched by position
    ],
)
def test_pyarrow_to_schema_keeps_map_when_only_key_or_value_has_id(
    key_metadata: dict[str, str] | None,
    value_metadata: dict[str, str] | None,
    expected_key_id: int | None,
    expected_value_id: int | None,
) -> None:
    schema = pa.schema(
        [
            pa.field("foo", pa.string(), metadata=_id(1)),
            pa.field(
                "partial_map",
                pa.map_(
                    pa.field("key", pa.string(), nullable=False, metadata=key_metadata),
                    pa.field("value", pa.int32(), metadata=value_metadata),
                ),
                metadata=_id(2),
            ),
            pa.field(
                "full_map",
                pa.map_(
                    pa.field("key", pa.string(), nullable=False, metadata=_id(6)),
                    pa.field("value", pa.int32(), metadata=_id(7)),
                ),
                metadata=_id(5),
            ),
        ]
    )
    result = pyarrow_to_schema(schema, prune_fields_without_ids=True)
    assert result.find_field(1) == NestedField(1, "foo", StringType(), required=False)
    partial_map = result.find_field(2)
    assert partial_map.name == "partial_map"
    assert isinstance(partial_map.field_type, MapType)
    if expected_key_id is not None:
        assert partial_map.field_type.key_id == expected_key_id
    else:
        assert partial_map.field_type.key_id < 0
    if expected_value_id is not None:
        assert partial_map.field_type.value_id == expected_value_id
    else:
        assert partial_map.field_type.value_id < 0
    assert partial_map.field_type.key_type == StringType()
    assert partial_map.field_type.value_type == IntegerType()
    assert result.find_field(5) == NestedField(
        5,
        "full_map",
        MapType(key_id=6, key_type=StringType(), value_id=7, value_type=IntegerType(), value_required=False),
        required=False,
    )


def test_pyarrow_to_schema_drops_map_when_struct_key_loses_fields() -> None:
    # A struct key with an ID on only some of its fields would lose fields when
    # pruned; dropping the map avoids null map keys that abort a filtered scan.
    schema = pa.schema(
        [
            pa.field(
                "foo",
                pa.map_(
                    pa.field(
                        "key",
                        pa.struct(
                            [
                                pa.field("x", pa.int32(), nullable=False, metadata=_id(5)),
                                pa.field("y", pa.string(), nullable=False),
                            ]
                        ),
                        nullable=False,
                        metadata=_id(3),
                    ),
                    pa.field("value", pa.int32()),
                ),
                metadata=_id(1),
            )
        ]
    )
    assert pyarrow_to_schema(schema, prune_fields_without_ids=True) == Schema()


def test_has_any_field_ids_detects_ids_only_on_nested_fields() -> None:
    # IDs only on nested fields; a top-level-only check would miss these.
    schema = pa.schema(
        [
            pa.field(
                "person",
                pa.struct(
                    [
                        pa.field("name", pa.string(), metadata=_id(2)),
                        pa.field("age", pa.int32()),
                    ]
                ),
            ),
            pa.field("extra", pa.string()),
        ]
    )
    assert _has_any_field_ids(schema)

    # Because a nested field has an ID, the file is read by ID rather than the name mapping.
    # The top-level fields themselves have no ID, so they are pruned.
    name_mapping = NameMapping(
        [
            MappedField(
                field_id=1,
                names=["person"],
                fields=[MappedField(field_id=2, names=["name"]), MappedField(field_id=3, names=["age"])],
            ),
            MappedField(field_id=4, names=["extra"]),
        ]
    )
    assert pyarrow_to_schema(schema, name_mapping, prune_fields_without_ids=True) == Schema()


def test_pyarrow_to_schema_without_any_ids_uses_name_mapping_when_pruning() -> None:
    schema = pa.schema([pa.field("foo", pa.string())])
    name_mapping = NameMapping([MappedField(field_id=1, names=["foo"])])
    expected = Schema(NestedField(1, "foo", StringType(), required=False))
    assert pyarrow_to_schema(schema, name_mapping, prune_fields_without_ids=True) == expected


def test_pyarrow_schema_to_schema_missing_ids_and_name_mapping(pyarrow_schema_simple_without_ids: pa.Schema) -> None:
    schema = pyarrow_schema_simple_without_ids
    with pytest.raises(ValueError) as exc_info:
        _ = pyarrow_to_schema(schema)
    assert (
        "Parquet file does not have field-ids and the Iceberg table does not have 'schema.name-mapping.default' defined"
        in str(exc_info.value)
    )


def test_simple_pyarrow_schema_to_schema_missing_ids_using_name_mapping(
    pyarrow_schema_simple_without_ids: pa.Schema, iceberg_schema_simple: Schema
) -> None:
    schema = pyarrow_schema_simple_without_ids
    name_mapping = NameMapping(
        [
            MappedField(field_id=1, names=["foo"]),
            MappedField(field_id=2, names=["bar"]),
            MappedField(field_id=3, names=["baz"]),
        ]
    )

    assert pyarrow_to_schema(schema, name_mapping) == iceberg_schema_simple


def test_simple_pyarrow_schema_to_schema_missing_ids_using_name_mapping_partial_exception(
    pyarrow_schema_simple_without_ids: pa.Schema,
) -> None:
    schema = pyarrow_schema_simple_without_ids
    name_mapping = NameMapping(
        [
            MappedField(field_id=1, names=["foo"]),
        ]
    )
    with pytest.raises(ValueError) as exc_info:
        _ = pyarrow_to_schema(schema, name_mapping)
    assert "Could not find field with name: bar" in str(exc_info.value)


def test_nested_pyarrow_schema_to_schema_missing_ids_using_name_mapping(
    pyarrow_schema_nested_without_ids: pa.Schema, iceberg_schema_nested: Schema
) -> None:
    schema = pyarrow_schema_nested_without_ids

    name_mapping = NameMapping(
        [
            MappedField(field_id=1, names=["foo"]),
            MappedField(field_id=2, names=["bar"]),
            MappedField(field_id=3, names=["baz"]),
            MappedField(field_id=4, names=["qux"], fields=[MappedField(field_id=5, names=["element"])]),
            MappedField(
                field_id=6,
                names=["quux"],
                fields=[
                    MappedField(field_id=7, names=["key"]),
                    MappedField(
                        field_id=8,
                        names=["value"],
                        fields=[
                            MappedField(field_id=9, names=["key"]),
                            MappedField(field_id=10, names=["value"]),
                        ],
                    ),
                ],
            ),
            MappedField(
                field_id=11,
                names=["location"],
                fields=[
                    MappedField(
                        field_id=12,
                        names=["element"],
                        fields=[
                            MappedField(field_id=13, names=["latitude"]),
                            MappedField(field_id=14, names=["longitude"]),
                        ],
                    )
                ],
            ),
            MappedField(
                field_id=15,
                names=["person"],
                fields=[
                    MappedField(field_id=16, names=["name"]),
                    MappedField(field_id=17, names=["age"]),
                ],
            ),
        ]
    )

    assert pyarrow_to_schema(schema, name_mapping) == iceberg_schema_nested


def test_pyarrow_schema_to_schema_missing_ids_using_name_mapping_nested_missing_id() -> None:
    schema = pa.schema(
        [
            pa.field("foo", pa.string(), nullable=False),
            pa.field(
                "quux",
                pa.map_(
                    pa.string(),
                    pa.map_(pa.string(), pa.int32()),
                ),
                nullable=False,
            ),
        ]
    )

    name_mapping = NameMapping(
        [
            MappedField(field_id=1, names=["foo"]),
            MappedField(
                field_id=6,
                names=["quux"],
                fields=[
                    MappedField(field_id=7, names=["key"]),
                    MappedField(
                        field_id=8,
                        names=["value"],
                        fields=[
                            MappedField(field_id=10, names=["value"]),
                        ],
                    ),
                ],
            ),
        ]
    )
    with pytest.raises(ValueError) as exc_info:
        _ = pyarrow_to_schema(schema, name_mapping)
    assert "Could not find field with name: quux.value.key" in str(exc_info.value)


def test_pyarrow_schema_to_schema_fresh_ids_simple_schema(
    pyarrow_schema_simple_without_ids: pa.Schema, iceberg_schema_simple_no_ids: Schema
) -> None:
    assert visit_pyarrow(pyarrow_schema_simple_without_ids, _ConvertToIcebergWithoutIDs()) == iceberg_schema_simple_no_ids


def test_pyarrow_schema_to_schema_fresh_ids_nested_schema(
    pyarrow_schema_nested_without_ids: pa.Schema, iceberg_schema_nested_no_ids: Schema
) -> None:
    assert visit_pyarrow(pyarrow_schema_nested_without_ids, _ConvertToIcebergWithoutIDs()) == iceberg_schema_nested_no_ids


def test_pyarrow_schema_ensure_large_types(pyarrow_schema_nested_without_ids: pa.Schema) -> None:
    expected_schema = pa.schema(
        [
            pa.field("foo", pa.large_string(), nullable=False),
            pa.field("bar", pa.int32(), nullable=False),
            pa.field("baz", pa.bool_(), nullable=True),
            pa.field("qux", pa.large_list(pa.large_string()), nullable=False),
            pa.field(
                "quux",
                pa.map_(
                    pa.large_string(),
                    pa.map_(pa.large_string(), pa.int32()),
                ),
                nullable=False,
            ),
            pa.field(
                "location",
                pa.large_list(
                    pa.struct(
                        [
                            pa.field("latitude", pa.float32(), nullable=False),
                            pa.field("longitude", pa.float32(), nullable=False),
                        ]
                    ),
                ),
                nullable=False,
            ),
            pa.field(
                "person",
                pa.struct(
                    [
                        pa.field("name", pa.large_string(), nullable=True),
                        pa.field("age", pa.int32(), nullable=False),
                    ]
                ),
                nullable=True,
            ),
        ]
    )
    assert _pyarrow_schema_ensure_large_types(pyarrow_schema_nested_without_ids) == expected_schema


def test_pyarrow_schema_unsupported_type() -> None:
    unsupported_field = pa.field("latitude", pa.decimal256(20, 26), nullable=False, metadata={"PARQUET:field_id": "2"})
    schema = pa.schema(
        [
            pa.field("foo", pa.string(), nullable=False, metadata={"PARQUET:field_id": "1"}),
            pa.field(
                "location",
                pa.large_list(
                    pa.field(
                        "item",
                        pa.struct(
                            [
                                unsupported_field,
                                pa.field("longitude", pa.float32(), nullable=False, metadata={"PARQUET:field_id": "3"}),
                            ]
                        ),
                        metadata={"PARQUET:field_id": "4"},
                    )
                ),
                nullable=False,
                metadata={"PARQUET:field_id": "5"},
            ),
        ],
        metadata={"PARQUET:field_id": "6"},
    )
    with pytest.raises(
        UnsupportedPyArrowTypeException, match=re.escape("Column 'latitude' has an unsupported type: decimal256(20, 26)")
    ) as exc_info:
        pyarrow_to_schema(schema)
    assert exc_info.value.field == unsupported_field
    exception_cause = exc_info.value.__cause__
    assert isinstance(exception_cause, TypeError)
    assert "Unsupported type: decimal256(20, 26)" in exception_cause.args[0]

    unsupported_field = pa.field(
        "quux",
        pa.map_(
            pa.field("key", pa.string(), nullable=False, metadata={"PARQUET:field_id": "2"}),
            pa.field(
                "value",
                pa.map_(
                    pa.field("key", pa.string(), nullable=False, metadata={"PARQUET:field_id": "5"}),
                    pa.field("value", pa.decimal256(2, 3), metadata={"PARQUET:field_id": "6"}),
                ),
                nullable=False,
                metadata={"PARQUET:field_id": "4"},
            ),
        ),
        nullable=False,
        metadata={"PARQUET:field_id": "3"},
    )
    schema = pa.schema(
        [
            pa.field("foo", pa.string(), nullable=False, metadata={"PARQUET:field_id": "1"}),
            unsupported_field,
        ]
    )
    with pytest.raises(
        UnsupportedPyArrowTypeException,
        match=re.escape("Column 'quux' has an unsupported type: map<string, map<string, decimal256(2, 3)>>"),
    ) as exc_info:
        pyarrow_to_schema(schema)
    assert exc_info.value.field == unsupported_field
    exception_cause = exc_info.value.__cause__
    assert isinstance(exception_cause, TypeError)
    assert "Unsupported type: decimal256(2, 3)" in exception_cause.args[0]

    unsupported_field = pa.field("foo", pa.timestamp(unit="ns"), nullable=False, metadata={"PARQUET:field_id": "1"})
    schema = pa.schema(
        [
            unsupported_field,
            pa.field("bar", pa.int32(), nullable=False, metadata={"PARQUET:field_id": "2"}),
        ]
    )
    with pytest.raises(
        UnsupportedPyArrowTypeException,
        match=re.escape("Column 'foo' has an unsupported type: timestamp[ns]"),
    ) as exc_info:
        pyarrow_to_schema(schema)
    assert exc_info.value.field == unsupported_field
    exception_cause = exc_info.value.__cause__
    assert isinstance(exception_cause, TypeError)
    assert "Iceberg does not yet support 'ns' timestamp precision" in exception_cause.args[0]


def test_pyarrow_schema_round_trip_ensure_large_types_and_then_small_types(pyarrow_schema_nested_without_ids: pa.Schema) -> None:
    schema_with_large_types = _pyarrow_schema_ensure_large_types(pyarrow_schema_nested_without_ids)
    assert _pyarrow_schema_ensure_small_types(schema_with_large_types) == pyarrow_schema_nested_without_ids


@pytest.fixture
def bound_reference_str() -> BoundReference:
    return BoundReference(
        field=NestedField(1, "string_field", StringType(), required=False), accessor=Accessor(position=0, inner=None)
    )


@pytest.fixture
def bound_reference_float() -> BoundReference:
    return BoundReference(
        field=NestedField(2, "float_field", FloatType(), required=False), accessor=Accessor(position=1, inner=None)
    )


@pytest.fixture
def bound_reference_double() -> BoundReference:
    return BoundReference(
        field=NestedField(3, "double_field", DoubleType(), required=False),
        accessor=Accessor(position=2, inner=None),
    )


@pytest.fixture
def bound_eq_str_field(bound_reference_str: BoundReference) -> BoundEqualTo:
    return BoundEqualTo(term=bound_reference_str, literal=literal("hello"))


@pytest.fixture
def bound_greater_than_float_field(bound_reference_float: BoundReference) -> BoundGreaterThan:
    return BoundGreaterThan(term=bound_reference_float, literal=literal(100))


@pytest.fixture
def bound_is_nan_float_field(bound_reference_float: BoundReference) -> BooleanExpression:
    return BoundIsNaN(bound_reference_float)


@pytest.fixture
def bound_eq_double_field(bound_reference_double: BoundReference) -> BoundEqualTo:
    return BoundEqualTo(term=bound_reference_double, literal=literal(False))


@pytest.fixture
def bound_is_null_double_field(bound_reference_double: BoundReference) -> BooleanExpression:
    return BoundIsNull(bound_reference_double)


def test_collect_nan_unmentioned_terms(
    bound_eq_str_field: BoundEqualTo,
    bound_is_nan_float_field: BooleanExpression,
    bound_is_null_double_field: BooleanExpression,
) -> None:
    bound_expr = And(
        Or(And(bound_eq_str_field, bound_is_nan_float_field), bound_is_null_double_field), Not(bound_is_nan_float_field)
    )
    collector = _NaNUnmentionedTermsCollector()
    collector.collect(bound_expr)
    # double_field only appears in is_null, which already decides its NaN rows
    assert {t.ref().field.name for t in collector.nan_unmentioned_bound_terms} == {
        "string_field",
    }
    assert {t.ref().field.name for t in collector.is_nan_or_not_bound_terms} == {"float_field"}


def test_collect_nan_unmentioned_terms_with_multiple_predicates_on_the_same_term(
    bound_eq_str_field: BoundEqualTo,
    bound_greater_than_float_field: BoundGreaterThan,
    bound_is_nan_float_field: BooleanExpression,
    bound_eq_double_field: BoundEqualTo,
    bound_is_null_double_field: BooleanExpression,
) -> None:
    """Test a single term appears multiple places in the expression tree"""
    bound_expr = And(
        Or(
            And(bound_eq_str_field, bound_greater_than_float_field),
            And(bound_is_nan_float_field, bound_eq_double_field),
            bound_greater_than_float_field,
        ),
        Not(bound_is_null_double_field),
    )
    collector = _NaNUnmentionedTermsCollector()
    collector.collect(bound_expr)
    assert {t.ref().field.name for t in collector.nan_unmentioned_bound_terms} == {
        "string_field",
        "double_field",
    }
    assert {t.ref().field.name for t in collector.is_nan_or_not_bound_terms} == {"float_field"}


def test_expression_to_complementary_pyarrow(
    bound_eq_str_field: BoundEqualTo,
    bound_greater_than_float_field: BoundGreaterThan,
    bound_is_nan_float_field: BooleanExpression,
    bound_eq_double_field: BoundEqualTo,
    bound_is_null_double_field: BooleanExpression,
) -> None:
    bound_expr = And(
        Or(
            And(bound_eq_str_field, bound_greater_than_float_field),
            And(bound_is_nan_float_field, bound_eq_double_field),
            bound_greater_than_float_field,
        ),
        Not(bound_is_null_double_field),
    )
    result = _expression_to_complementary_pyarrow(bound_expr)
    table = pa.table(
        {
            "id": pa.array([1, 2, 3, 4, 5], type=pa.int32()),
            "string_field": pa.array(["hello", "hello", "x", "x", None], type=pa.string()),
            "float_field": pa.array([200.0, 50.0, float("nan"), 200.0, None], type=pa.float32()),
            "double_field": pa.array([1.0, 1.0, 0.0, None, 1.0], type=pa.float64()),
        }
    )
    # The complement keeps exactly the rows where bound_expr is not true:
    # 1 matches (float_field > 100), 3 matches (is_nan(float_field) and double_field == 0),
    # 2 does not match, 4 does not match because double_field is null,
    # and 5 evaluates to null because string_field and float_field are null.
    assert table.filter(result)["id"].to_pylist() == [2, 4, 5]
