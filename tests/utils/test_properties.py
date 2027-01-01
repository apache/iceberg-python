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

from pyiceberg.utils.properties import (
    get_first_property_value,
    property_as_bool,
    property_as_float,
    property_as_int,
)


def test_property_as_int() -> None:
    properties = {
        "int": "42",
    }

    assert property_as_int(properties, "int") == 42
    assert property_as_int(properties, "missing", default=1) == 1
    assert property_as_int(properties, "missing") is None


def test_property_as_int_with_invalid_value() -> None:
    properties = {
        "some_int_prop": "invalid",
    }

    with pytest.raises(ValueError, match="Could not parse table property some_int_prop to an integer: invalid"):
        property_as_int(properties, "some_int_prop")


def test_property_as_float() -> None:
    properties = {
        "float": "42.0",
    }

    assert property_as_float(properties, "float", default=1.0) == 42.0
    assert property_as_float(properties, "missing", default=1.0) == 1.0
    assert property_as_float(properties, "missing") is None


def test_property_as_float_with_invalid_value() -> None:
    properties = {
        "some_float_prop": "invalid",
    }

    with pytest.raises(ValueError, match="Could not parse table property some_float_prop to a float: invalid"):
        property_as_float(properties, "some_float_prop")


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("True", True),
        ("False", False),
        (True, True),
        (False, False),
    ],
)
def test_property_as_bool(value: str | bool, expected: bool) -> None:
    properties = {
        "bool": value,
    }

    assert property_as_bool(properties, "bool", default=not expected) is expected
    assert property_as_bool(properties, "missing", default=False) is False
    assert property_as_bool(properties, "missing", default=True) is True


def test_property_as_bool_with_invalid_value() -> None:
    for value in ("invalid", "", "false", "FALSE", "0", "no"):
        assert property_as_bool({"some_bool_prop": value}, "some_bool_prop", True) is False
    for value in ("true", "TRUE", "True"):
        assert property_as_bool({"some_bool_prop": value}, "some_bool_prop", False) is True


def test_property_as_bool_warns_on_changed_parsing() -> None:
    for value in ("1", "yes", "on", "y", "t"):
        with pytest.warns(DeprecationWarning, match=f"Property some_bool_prop='{value}' is parsed as False, previously True"):
            assert property_as_bool({"some_bool_prop": value}, "some_bool_prop", True) is False


def test_get_first_property_value() -> None:
    properties = {
        "prop_1": "value_1",
        "prop_2": "value_2",
    }

    assert get_first_property_value(properties, "prop_2", "prop_1") == "value_2"
    assert get_first_property_value(properties, "missing", "prop_1") == "value_1"


def test_property_as_int_preserves_zero_and_treats_only_none_as_unset() -> None:
    for value in (0, "0"):
        assert property_as_int({"retries": value}, "retries", default=4) == 0
    assert property_as_int({"retries": None}, "retries", default=4) == 4
    for invalid in ("", False, 1.5):
        with pytest.raises(ValueError, match="Could not parse table property retries to an integer"):
            property_as_int({"retries": invalid}, "retries", default=4)


def test_property_as_float_preserves_zero_and_treats_only_none_as_unset() -> None:
    for value in (0.0, 0, "0.0"):
        assert property_as_float({"ratio": value}, "ratio", default=1.5) == 0.0
    assert property_as_float({"ratio": None}, "ratio", default=1.5) == 1.5
    for invalid in ("", False):
        with pytest.raises(ValueError, match="Could not parse table property ratio to a float"):
            property_as_float({"ratio": invalid}, "ratio", default=1.5)


def test_get_first_property_value_only_skips_none() -> None:
    for value in (0, 0.0, False, ""):
        assert get_first_property_value({"primary": value, "fallback": "fallback"}, "primary", "fallback") is value
    assert get_first_property_value({"primary": None, "fallback": "fallback"}, "primary", "fallback") == "fallback"
