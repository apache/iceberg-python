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

import pytest

from pyiceberg.typedef import FrozenDict, KeyDefaultDict, Record
from pyiceberg.types import DateType, IntegerType, NestedField, StructType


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


def test_record_field_access_by_field_id_and_positional_fallback() -> None:
    struct = StructType(
        NestedField(20, "second", IntegerType()),
        NestedField(10, "first", IntegerType()),
    )
    bound = Record._bind(struct, first=1, second=2)

    assert bound._struct == struct
    assert bound._get_field(10, 0) == 1
    assert bound._get_field(20, 1) == 2
    assert bound._get_field(99, 0, default="missing") == "missing"

    bound._set_field(10, 0, 100)
    assert bound._data == [2, 100]

    with pytest.raises(ValueError, match="Field id 99 is not present in Record schema"):
        bound._set_field(99, 0, 123)

    positional = Record(10, 20)
    assert positional._struct is None
    assert positional._get_field(999, 1) == 20
    positional._set_field(999, 0, 11)
    assert positional._data == [11, 20]
