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
# pylint:disable=redefined-outer-name,eval-used
import json
from typing import Any

import pytest

from pyiceberg.exceptions import ValidationError
from pyiceberg.schema import Schema
from pyiceberg.table.metadata import TableMetadataUtil
from pyiceberg.table.sorting import (
    UNSORTED_SORT_ORDER,
    NullOrder,
    SortDirection,
    SortField,
    SortOrder,
)
from pyiceberg.transforms import BucketTransform, IdentityTransform, UnknownTransform, VoidTransform, YearTransform
from pyiceberg.types import IntegerType, NestedField, StructType


@pytest.fixture
def sort_order() -> SortOrder:
    return SortOrder(
        SortField(source_id=19, transform=IdentityTransform(), null_order=NullOrder.NULLS_FIRST),
        SortField(source_id=25, transform=BucketTransform(4), direction=SortDirection.DESC),
        SortField(source_id=22, transform=VoidTransform(), direction=SortDirection.ASC),
        order_id=22,
    )


def test_serialize_sort_order_default() -> None:
    assert (
        SortOrder(SortField(source_id=19)).model_dump_json()
        == '{"order-id":1,"fields":[{"source-id":19,"transform":"identity","direction":"asc","null-order":"nulls-first"}]}'
    )


def test_serialize_sort_order_unsorted() -> None:
    assert UNSORTED_SORT_ORDER.model_dump_json() == '{"order-id":0,"fields":[]}'


def test_serialize_sort_order(sort_order: SortOrder) -> None:
    expected = (
        '{"order-id":22,"fields":['
        '{"source-id":19,"transform":"identity","direction":"asc","null-order":"nulls-first"},'
        '{"source-id":25,"transform":"bucket[4]","direction":"desc","null-order":"nulls-last"},'
        '{"source-id":22,"transform":"void","direction":"asc","null-order":"nulls-first"}]}'
    )
    assert sort_order.model_dump_json() == expected


def test_deserialize_sort_order(sort_order: SortOrder) -> None:
    payload = (
        '{"order-id": 22, "fields": ['
        '{"source-id": 19, "transform": "identity", "direction": "asc", "null-order": "nulls-first"}, '
        '{"source-id": 25, "transform": "bucket[4]", "direction": "desc", "null-order": "nulls-last"}, '
        '{"source-id": 22, "transform": "void", "direction": "asc", "null-order": "nulls-first"}]}'
    )

    assert SortOrder.model_validate_json(payload) == sort_order


def test_sorting_schema(example_table_metadata_v2: dict[str, Any]) -> None:
    table_metadata = TableMetadataUtil.parse_raw(json.dumps(example_table_metadata_v2))

    assert table_metadata.sort_orders == [
        SortOrder(
            SortField(2, IdentityTransform(), SortDirection.ASC, null_order=NullOrder.NULLS_FIRST),
            SortField(
                3,
                BucketTransform(4),
                direction=SortDirection.DESC,
                null_order=NullOrder.NULLS_LAST,
            ),
            order_id=3,
        )
    ]


def test_sorting_to_string(sort_order: SortOrder) -> None:
    expected = """[
  19 ASC NULLS FIRST
  bucket[4](25) DESC NULLS LAST
  void(22) ASC NULLS FIRST
]"""
    assert str(sort_order) == expected


def test_sorting_to_repr(sort_order: SortOrder) -> None:
    expected = (
        "SortOrder("
        "SortField(source_id=19, transform=IdentityTransform(), "
        "direction=SortDirection.ASC, null_order=NullOrder.NULLS_FIRST), "
        "SortField(source_id=25, transform=BucketTransform(num_buckets=4), "
        "direction=SortDirection.DESC, null_order=NullOrder.NULLS_LAST), "
        "SortField(source_id=22, transform=VoidTransform(), "
        "direction=SortDirection.ASC, null_order=NullOrder.NULLS_FIRST), "
        "order_id=22)"
    )
    assert repr(sort_order) == expected


def test_unsorting_to_repr() -> None:
    expected = """SortOrder(order_id=0)"""
    assert repr(UNSORTED_SORT_ORDER) == expected


def test_sorting_repr(sort_order: SortOrder) -> None:
    """To make sure that the repr converts back to the original object"""
    assert sort_order == eval(repr(sort_order))


def test_serialize_sort_field_v2() -> None:
    expected = SortField(source_id=19, transform=IdentityTransform(), null_order=NullOrder.NULLS_FIRST)
    payload = '{"source-id":19,"transform":"identity","direction":"asc","null-order":"nulls-first"}'
    assert SortField.model_validate_json(payload) == expected


def test_serialize_sort_field_v3() -> None:
    expected = SortField(source_id=19, transform=IdentityTransform(), null_order=NullOrder.NULLS_FIRST)
    payload = '{"source-ids":[19],"transform":"identity","direction":"asc","null-order":"nulls-first"}'
    assert SortField.model_validate_json(payload) == expected


def test_deserialize_sort_field_str_direction() -> None:
    # A str direction gets the same default null order as the SortDirection member
    for direction, null_order in [(SortDirection.ASC, NullOrder.NULLS_FIRST), (SortDirection.DESC, NullOrder.NULLS_LAST)]:
        payload = {"source-id": 19, "transform": "identity", "direction": direction.value}
        expected = SortField(source_id=19, transform=IdentityTransform(), direction=direction, null_order=null_order)
        assert SortField.model_validate(payload) == expected


def test_deserialize_sort_field_null_or_empty_defaults() -> None:
    cases: tuple[tuple[dict[str, Any], SortDirection, NullOrder], ...] = (
        ({"source-id": 19, "direction": "asc", "null-order": None}, SortDirection.ASC, NullOrder.NULLS_FIRST),
        ({"source-id": 19, "direction": "desc", "null-order": None}, SortDirection.DESC, NullOrder.NULLS_LAST),
        ({"source-id": 19, "direction": None, "null-order": None}, SortDirection.ASC, NullOrder.NULLS_FIRST),
        ({"source-id": 19, "direction": "", "null-order": ""}, SortDirection.ASC, NullOrder.NULLS_FIRST),
    )
    for payload, expected_direction, expected_null_order in cases:
        field = SortField.model_validate(payload)
        assert field.direction == expected_direction
        assert field.null_order == expected_null_order


def test_deserialize_sort_field_empty_source_ids_rejected() -> None:
    payload = '{"source-ids":[],"transform":"identity","direction":"asc","null-order":"nulls-first"}'
    with pytest.raises(Exception, match="Empty source-ids is not allowed"):
        SortField.model_validate_json(payload)


def test_deserialize_sort_field_source_id_and_source_ids_rejected() -> None:
    payload = '{"source-id":5,"source-ids":[19,20],"transform":"bucket[4]","direction":"asc","null-order":"nulls-first"}'
    with pytest.raises(Exception, match="source-id and source-ids are mutually exclusive"):
        SortField.model_validate_json(payload)


def test_incompatible_source_column_not_found(sort_order: SortOrder) -> None:
    schema = Schema(NestedField(1, "foo", IntegerType()), NestedField(2, "bar", IntegerType()))

    with pytest.raises(ValidationError) as exc:
        sort_order.check_compatible(schema)

    assert "Cannot find source column for sort field: 19 ASC NULLS FIRST" in str(exc.value)


def test_incompatible_non_primitive_type() -> None:
    schema = Schema(NestedField(1, "foo", StructType()), NestedField(2, "bar", IntegerType()))

    sort_order = SortOrder(SortField(source_id=1, transform=IdentityTransform(), null_order=NullOrder.NULLS_FIRST))

    with pytest.raises(ValidationError) as exc:
        sort_order.check_compatible(schema)

    assert "Cannot sort by non-primitive source field: 1: foo: optional struct<>" in str(exc.value)


def test_compatible_unknown_transform() -> None:
    schema = Schema(NestedField(1, "foo", IntegerType()), NestedField(2, "bar", StructType(NestedField(3, "baz", IntegerType()))))

    # Like Java, a transform this version does not know is assumed valid for its source
    SortOrder(SortField(source_id=1, transform=UnknownTransform("zorder[3]"))).check_compatible(schema)

    # but the source must still exist and be primitive
    with pytest.raises(ValidationError, match="Cannot find source column for sort field"):
        SortOrder(SortField(source_id=9, transform=UnknownTransform("zorder[3]"))).check_compatible(schema)
    with pytest.raises(ValidationError, match="Cannot sort by non-primitive source field"):
        SortOrder(SortField(source_id=2, transform=UnknownTransform("zorder[3]"))).check_compatible(schema)


def test_incompatible_transform_source_type() -> None:
    schema = Schema(NestedField(1, "foo", IntegerType()), NestedField(2, "bar", IntegerType()))

    sort_order = SortOrder(
        SortField(source_id=1, transform=YearTransform(), null_order=NullOrder.NULLS_FIRST),
    )

    with pytest.raises(ValidationError) as exc:
        sort_order.check_compatible(schema)

    assert "Invalid source field foo with type int for transform: year" in str(exc.value)


def test_deserialize_sort_field_multi_arg() -> None:
    from pyiceberg.transforms import UnknownTransform

    payload = '{"source-ids":[19,20],"transform":"bucket[4]","direction":"asc","null-order":"nulls-first"}'
    field = SortField.model_validate_json(payload)

    # v3 readers must read tables with multi-argument transforms, treating them as unknown
    assert isinstance(field.transform, UnknownTransform)
    assert field.source_id == 19
    assert field.source_ids == [19, 20]

    serialized = json.loads(field.model_dump_json())
    assert serialized["source-ids"] == [19, 20]
    assert "source-id" not in serialized
    assert serialized["transform"] == "bucket[4]"

    assert str(field) == "bucket[4](19, 20) ASC NULLS FIRST"


def test_deserialize_sort_field_multi_arg_requires_transform() -> None:
    payload = '{"source-ids":[19,20],"direction":"asc","null-order":"nulls-first"}'
    with pytest.raises(Exception, match="Transform is required for a multi-argument field"):
        SortField.model_validate_json(payload)


def test_sort_field_transform_arguments() -> None:
    single = SortField(source_id=19, transform=BucketTransform(num_buckets=4), null_order=NullOrder.NULLS_FIRST)
    assert single.transform_arguments == [19]
    assert single.is_multi_argument is False

    multi = SortField.model_validate_json(
        '{"source-ids":[19,20],"transform":"bucket[4]","direction":"asc","null-order":"nulls-first"}'
    )
    assert multi.transform_arguments == [19, 20]
    assert multi.is_multi_argument is True
