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
import json
import os
from collections.abc import Iterator
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from pyiceberg.conversions import from_json
from pyiceberg.transforms import parse_transform
from pyiceberg.types import (
    DateType,
    IcebergType,
    LongType,
    PrimitiveType,
    TimestampNanoType,
    TimestampType,
    TimestamptzNanoType,
    TimestamptzType,
    TimeType,
)
from pyiceberg.utils import datetime

pytestmark = pytest.mark.skipif("ICEBERG_VERIFICATION_DIR" not in os.environ, reason="ICEBERG_VERIFICATION_DIR is not set")


def _decode(field_type: PrimitiveType, value: Any) -> Any:
    """Decode fixture values to the native values used by bound transforms."""
    if value is None:
        return None
    if isinstance(field_type, LongType):
        return int(value)
    if isinstance(field_type, DateType):
        return datetime.date_str_to_days(value)
    if isinstance(field_type, TimeType):
        return datetime.time_str_to_micros(value)
    if isinstance(field_type, TimestampType):
        return datetime.timestamp_to_micros(value)
    if isinstance(field_type, TimestamptzType):
        return datetime.timestamptz_to_micros(value)
    if isinstance(field_type, TimestampNanoType):
        return datetime.timestamp_to_nanos(value)
    if isinstance(field_type, TimestamptzNanoType):
        return datetime.timestamptz_to_nanos(value)
    return from_json(field_type, value)


def _case_differences(label: str, case: dict[str, Any]) -> Iterator[str]:
    inputs, expected = case["input"], case["decoded"]
    source = IcebergType.model_validate(inputs["source_type"])
    assert isinstance(source, PrimitiveType)
    transform = parse_transform(inputs["transform"])
    assert transform.can_transform(source), f"Cannot apply {transform} to {source}"
    apply = transform.transform(source)
    result_type = transform.result_type(source)
    allowed_types = [IcebergType.model_validate(t) for t in expected["result_types"]]
    if result_type not in allowed_types:
        yield f"{label} result_type: {result_type}, expected one of {expected['result_types']}"
    # Void permits two result types, but its expected values are all null.
    expected_type = allowed_types[0]
    assert isinstance(expected_type, PrimitiveType)
    for i, (raw, target) in enumerate(zip(inputs["values"], expected["values"], strict=True)):
        actual = apply(_decode(source, raw))
        wanted = _decode(expected_type, target)
        # Decimal equality alone would accept a result with the wrong scale.
        if isinstance(actual, Decimal) and isinstance(wanted, Decimal):
            actual, wanted = actual.as_tuple(), wanted.as_tuple()
        if type(actual) is not type(wanted) or actual != wanted:
            yield f"{label} values[{i}]: {actual!r}, expected {wanted!r}"


@pytest.mark.parametrize("surface", ["bucket", "truncate", "identity", "void", "year", "month", "day", "hour"])
def test_partition_transforms(surface: str) -> None:
    path = Path(os.environ["ICEBERG_VERIFICATION_DIR"]) / "table-spec" / "partition-transforms" / surface / "cases.json"
    cases = json.loads(path.read_text())["cases"]
    assert cases, f"No cases in {surface}"
    differences = []
    for case in cases:
        label = f"{surface}/{case['id']}"
        try:
            differences.extend(_case_differences(label, case))
        except Exception as e:
            differences.append(f"{label} raised {e!r}")

    assert not differences, "\n".join(differences)
