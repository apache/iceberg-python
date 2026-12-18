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

import pytest

from pyiceberg.utils.lazydict import LazyDict


def test_lazy_dict_ints() -> None:
    lazy_dict = LazyDict[int, int]([[1, 2], [3, 4]])
    assert lazy_dict[1] == 2
    assert lazy_dict[3] == 4


def test_lazy_dict_strings() -> None:
    lazy_dict = LazyDict[int, str]([[1, "red", 5, "banana"], [3, "blue"]])
    assert lazy_dict[1] == "red"
    assert lazy_dict[3] == "blue"
    assert lazy_dict[5] == "banana"


def test_lazy_dict_mapping_methods() -> None:
    lazy_dict = LazyDict[int, str]([[1, "a", 2, "b"], [2, "override", 3, "c"]])
    assert lazy_dict._dict is None
    assert lazy_dict.get(1) == "a"
    assert lazy_dict.get(2) == "override"
    assert lazy_dict.get(99) is None
    assert lazy_dict.get(99, "fallback") == "fallback"
    assert 1 in lazy_dict
    assert 99 not in lazy_dict
    assert len(lazy_dict) == 3
    assert list(lazy_dict) == [1, 2, 3]
    assert list(lazy_dict.keys()) == [1, 2, 3]
    assert list(lazy_dict.values()) == ["a", "override", "c"]
    assert list(lazy_dict.items()) == [(1, "a"), (2, "override"), (3, "c")]


def test_lazy_dict_empty_builds_once() -> None:
    class CountingLazyDict(LazyDict[int, int]):
        __slots__ = ("build_count",)

        def __init__(self, contents: list[list[int]]) -> None:
            super().__init__(contents)
            self.build_count = 0

        def _build_dict(self) -> dict[int, int]:
            self.build_count += 1
            return super()._build_dict()

    empty = CountingLazyDict([])
    assert empty.get(1) is None
    assert empty.get(1, -1) == -1
    assert 1 not in empty
    assert len(empty) == 0
    assert list(empty) == []
    assert list(empty.keys()) == []
    assert list(empty.values()) == []
    assert list(empty.items()) == []
    assert empty.__dict__() == {}
    assert empty.build_count == 1


def test_lazy_dict_odd_length_raises() -> None:
    lazy_dict = LazyDict[int, int]([[1, 2, 3]])
    with pytest.raises(ValueError):
        _ = lazy_dict[1]
    assert lazy_dict._dict is None

    # Failure on a later chunk must not leave partial state cached on _dict
    partial = LazyDict[int, int]([[1, 2], [3]])
    with pytest.raises(ValueError):
        _ = partial[1]
    assert partial._dict is None


def test_lazy_dict_wide_and_edge_cases() -> None:
    wide_data = tuple(range(2000))
    wide = LazyDict[int, int]([wide_data])
    assert wide._dict is None
    assert len(wide) == 1000
    assert wide[0] == 1
    assert wide[1998] == 1999
    assert wide.get(1999) is None

    # Duplicate keys within a single chunk and empty chunks
    dups = LazyDict[int, str]([[], [1, "a", 1, "b", 2, "c"], []])
    assert dict(dups) == {1: "b", 2: "c"}
