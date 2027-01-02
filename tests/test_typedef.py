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
from datetime import date
from typing import Annotated

import pytest
from pydantic import Field, TypeAdapter
from pydantic import ValidationError as PydanticValidationError

from pyiceberg.exceptions import ValidationError
from pyiceberg.manifest import DataFile
from pyiceberg.typedef import FrozenDict, IcebergBaseModel, IdIn, KeyDefaultDict, Record, StringProperties
from pyiceberg.types import DateType, IntegerType, NestedField, StructType
from pyiceberg.utils.lazydict import LazyDict


def test_setitem_frozendict() -> None:
    d = FrozenDict(foo=1, bar=2)
    with pytest.raises(AttributeError):
        d["foo"] = 3


def test_update_frozendict() -> None:
    d = FrozenDict(foo=1, bar=2)
    with pytest.raises(AttributeError):
        d.update({"yes": 2})


def test_keydefaultdict() -> None:
    def one(_: int) -> int:
        return 1

    defaultdict = KeyDefaultDict(one)
    assert defaultdict[22] == 1


def test_record_named_args() -> None:
    r = Record(1, "a", True)

    assert r[0] == 1
    assert r[1] == "a"
    assert r[2] is True

    assert repr(r) == "Record[1, a, True]"


def test_record_bind_rejects_unknown_arguments() -> None:
    struct = StructType(NestedField(1, "known", IntegerType()))

    with pytest.raises(TypeError, match="Unexpected Record fields: unknown"):
        Record._bind(struct, known=1, unknown=2)


def test_record_bind_fills_temporal_initial_default_in_internal_form() -> None:
    struct = StructType(NestedField(1, "d", DateType(), initial_default=date(2020, 1, 1)))

    # Records hold the internal form, days since the epoch, as values read from a file do
    assert Record._bind(struct)[0] == 18262


def test_record_bind_rejects_non_schema_property() -> None:
    class RecordWithProperty(Record):
        @property
        def computed(self) -> int:
            return 1

    with pytest.raises(TypeError, match="Unexpected RecordWithProperty fields: computed"):
        RecordWithProperty._bind(StructType(), computed=1)


def test_record_equality_with_nan() -> None:
    assert Record(1, float("nan")) == Record(1, float("nan"))
    assert Record(Record(float("nan"))) == Record(Record(float("nan")))
    assert len({Record(float("nan")), Record(float("nan"))}) == 1

    assert Record(float("nan")) != Record(1.0)
    assert Record(1, float("nan")) != Record(2, float("nan"))


def test_record_equality_compares_nested_records_once() -> None:
    calls = 0

    class Leaf:
        def __init__(self, value: int) -> None:
            self.value = value

        def __eq__(self, other: object) -> bool:
            nonlocal calls
            calls += 1
            return isinstance(other, Leaf) and self.value == other.value

    depth = 20
    for suffix in [(), (float("nan"),)]:
        left, right = Record(Leaf(1)), Record(Leaf(2))
        for _ in range(depth - 1):
            left, right = Record(left, *suffix), Record(right, *suffix)

        calls = 0
        assert left != right
        assert calls <= depth, suffix


def test_model_dump_nested_exclude() -> None:
    class Inner(IcebergBaseModel):
        a: int = 1
        b: int = 2

    class Outer(IcebergBaseModel):
        inner: Inner = Inner()
        c: int = 3

    assert Outer().model_dump(exclude={"inner": {"a"}}) == {"inner": {"b": 2}, "c": 3}
    assert Outer().model_dump_json(exclude={"inner": {"a"}}) == '{"inner":{"b":2},"c":3}'
    assert Outer().model_dump(exclude={"inner": True}) == {"c": 3}
    assert Outer().model_dump(exclude={"inner"}) == {"c": 3}


def test_string_properties_field_type() -> None:
    class Model(IcebergBaseModel):
        properties: StringProperties = Field(default_factory=dict)

    m = Model.model_validate({"properties": {"flag": True, "count": 42, "name": "ok"}})
    assert m.properties == {"flag": "true", "count": "42", "name": "ok"}

    with pytest.raises(PydanticValidationError, match="None type is not a supported value in properties: bad"):
        Model.model_validate({"properties": {"bad": None}})


def test_id_in_validator() -> None:
    class Item(IcebergBaseModel):
        item_id: int

    class Container(IcebergBaseModel):
        items: list[Item] = Field(default_factory=list)
        selected_id: Annotated[int, IdIn("items", attr="item_id", allow=frozenset({0}))] = Field(default=0, validate_default=True)

    assert Container(items=[Item(item_id=1)], selected_id=1).selected_id == 1
    assert Container(items=[], selected_id=0).selected_id == 0

    with pytest.raises(ValidationError, match="selected_id 99 can't be found in items"):
        Container(items=[Item(item_id=1)], selected_id=99)

    with pytest.raises(PydanticValidationError, match=r"items\.0\.item_id"):
        Container.model_validate({"items": [{"item_id": "not-an-int"}], "selected_id": 1})

    # JSON validation path (pydantic 2.13.0 had info.data=None; 2.13.1 had info.field_name=None)
    assert Container.model_validate_json('{"items": [{"item_id": 1}], "selected_id": 1}').selected_id == 1
    with pytest.raises(ValidationError, match="selected_id 99 can't be found in items"):
        Container.model_validate_json('{"items": [{"item_id": 1}], "selected_id": 99}')

    # Standalone validation has info.data=None and should skip the sibling lookup rather than raising TypeError
    standalone = TypeAdapter(Annotated[int, IdIn("items", attr="item_id")])
    assert standalone.validate_python(99) == 99
    assert standalone.validate_json("99") == 99


def test_serialize_by_alias_default_and_override() -> None:
    class Model(IcebergBaseModel):
        field_id: int = Field(alias="field-id")

    m = Model(field_id=7)
    assert m.model_dump() == {"field-id": 7}
    assert m.model_dump(by_alias=False) == {"field_id": 7}


def test_record_signed_zero_and_hash_equality() -> None:
    from decimal import Decimal

    assert Record(0.0) != Record(-0.0)
    assert Record(0) != Record(-0.0)
    assert Record(-0.0) == Record(-0.0)
    assert hash(Record(-0.0)) == hash(Record(-0.0))
    assert len({Record(0.0), Record(-0.0)}) == 2
    assert Record(-1.0) != Record(-0.0)
    assert Record(float("nan")) != Record(-0.0)

    assert Record(1) == Record(1.0)
    assert hash(Record(1)) == hash(Record(1.0))
    assert len({Record(1), Record(1.0)}) == 1
    assert Record(1.0) in {Record(1)}

    assert Record(Decimal("1.0")) == Record(Decimal("1.00"))
    assert hash(Record(Decimal("1.0"))) == hash(Record(Decimal("1.00")))
    assert len({Record(Decimal("1.0")), Record(Decimal("1.00"))}) == 1
    assert Record(Decimal("1.00")) in {Record(Decimal("1.0"))}

    assert Record(Record(1), float("nan")) == Record(Record(1.0), float("nan"))
    assert hash(Record(Record(1), float("nan"))) == hash(Record(Record(1.0), float("nan")))


def test_record_signed_zero_in_containers() -> None:
    def containers(value: float) -> list[object]:
        return [[value], (value,), {value}, {"k": value}, {value: "v"}, {"k": [value]}, [{value: "v"}]]

    for zero, negative_zero in zip(containers(0.0), containers(-0.0), strict=True):
        assert Record(zero) != Record(negative_zero), zero
        assert len({Record(zero), Record(negative_zero)}) == 2, zero

    for number in ("0.0", "-0.0", "nan"):
        # Parse the number twice, because containers compare the same NaN object by identity
        for left, right in zip(containers(float(number)), containers(float(number)), strict=True):
            assert Record(left) == Record(right), left
            assert hash(Record(left)) == hash(Record(right)), left

    assert Record([1, {2: 3}]) == Record([1.0, {2.0: 3.0}])
    assert hash(Record([1, {2: 3}])) == hash(Record([1.0, {2.0: 3.0}]))
    assert Record([1]) != Record((1,))
    assert Record([1, 2]) != Record([2, 1])
    # Only hashing a record needs hashable values
    assert Record({"k": bytearray(b"v")}) == Record({"k": bytearray(b"v")})


def test_record_hash_with_lazy_dict() -> None:
    # Avro maps of ints are read as a LazyDict, which is a Mapping but not a dict
    left, right = Record(LazyDict([[1, 2, 3, 4]])), Record({3: 4, 1: 2})
    assert left == right
    assert hash(left) == hash(right)
    assert left != Record(LazyDict([[1, 2, 3, 5]]))

    # A nested DataFile is compared and hashed by its file path, whatever its statistics are
    left, right = (Record(DataFile.from_args(file_path="a", value_counts=LazyDict([[1, n]]))) for n in (1, 2))
    assert left == right
    assert hash(left) == hash(right)


def test_record_hash_with_unorderable_map_keys() -> None:
    for left, right in [
        (Record({-0.0: 1, 1.0: 2}), Record({1.0: 2, -0.0: 1})),
        (Record({float("nan"): 1, 1.0: 2}), Record({1.0: 2, float("nan"): 1})),
        (Record({"a": 1, 1: 2}), Record({1: 2, "a": 1})),
    ]:
        assert left == right
        assert hash(left) == hash(right)
