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

from collections.abc import Mapping
from typing import (
    Any,
    overload,
)

from pyiceberg.typedef import Properties
from pyiceberg.types import strtobool
from pyiceberg.utils.deprecated import deprecation_message

HEADER_PREFIX = "header."


@overload
def property_as_int(properties: Mapping[str, Any], property_name: str, default: int) -> int: ...


@overload
def property_as_int(properties: Mapping[str, Any], property_name: str, default: int | None = None) -> int | None: ...


def property_as_int(
    properties: Mapping[str, Any],
    property_name: str,
    default: int | None = None,
) -> int | None:
    if (value := properties.get(property_name)) is not None:
        try:
            return int(str(value))
        except ValueError as e:
            raise ValueError(f"Could not parse table property {property_name} to an integer: {value}") from e
    else:
        return default


@overload
def property_as_float(properties: Mapping[str, Any], property_name: str, default: float) -> float: ...


@overload
def property_as_float(properties: Mapping[str, Any], property_name: str, default: float | None = None) -> float | None: ...


def property_as_float(
    properties: Mapping[str, Any],
    property_name: str,
    default: float | None = None,
) -> float | None:
    if (value := properties.get(property_name)) is not None:
        try:
            return float(str(value))
        except ValueError as e:
            raise ValueError(f"Could not parse table property {property_name} to a float: {value}") from e
    else:
        return default


def property_as_bool(
    properties: Properties,
    property_name: str,
    default: bool,
) -> bool:
    if (value := properties.get(property_name)) is not None:
        # Matches Java's Boolean.parseBoolean: only "true" (case-insensitive) is true
        result = str(value).lower() == "true"
        try:
            legacy_result = strtobool(str(value))
        except ValueError:
            legacy_result = result
        if legacy_result != result:
            deprecation_message(
                deprecated_in="0.12.0",
                removed_in="0.13.0",
                help_message=f"Property {property_name}={value!r} is parsed as {result}, previously {legacy_result}. "
                "Only 'true' (case-insensitive) is parsed as True",
            )
        return result
    return default


def get_first_property_value(
    properties: Properties,
    *property_names: str,
) -> Any | None:
    for property_name in property_names:
        if (property_value := properties.get(property_name)) is not None:
            return property_value
    return None


def get_header_properties(
    properties: Properties,
) -> Properties:
    header_prefix_len = len(HEADER_PREFIX)
    return {key[header_prefix_len:]: value for key, value in properties.items() if key.startswith(HEADER_PREFIX)}
