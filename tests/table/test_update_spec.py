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

from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import CommitFailedException
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.transforms import IdentityTransform, YearTransform
from pyiceberg.types import LongType, NestedField, TimestampType


def _partitioned_table(catalog: Catalog, format_version: str) -> Table:
    schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "ts", TimestampType(), required=False),
    )
    catalog.create_namespace("default")
    table = catalog.create_table("default.t", schema=schema, properties={"format-version": format_version})
    table.update_spec().add_field("ts", YearTransform(), "yr").commit()
    return table


@pytest.mark.parametrize("format_version", ["1", "2"])
def test_stale_spec_cannot_reuse_partition_field_id(catalog: Catalog, format_version: str) -> None:
    table = _partitioned_table(catalog, format_version)
    update = table.update_spec().add_identity("id")
    table.update_spec().add_identity("ts").commit()

    with pytest.raises(CommitFailedException, match="last assigned partition id has changed"):
        update.commit()


@pytest.mark.parametrize("format_version", ["1", "2"])
def test_remove_and_readd_same_field_is_noop(catalog: Catalog, format_version: str) -> None:
    table = _partitioned_table(catalog, format_version)
    spec = table.spec()

    with table.update_spec() as update:
        update.remove_field("yr")
        update.add_field("ts", YearTransform(), "yr")

    assert table.spec() == spec
    assert table.spec().fields == (PartitionField(2, 1000, YearTransform(), "yr"),)
    assert len(table.specs()) == 2
    assert table.last_partition_id() == 1000


@pytest.mark.parametrize("format_version", ["1", "2"])
def test_remove_and_readd_field_without_name_is_noop(catalog: Catalog, format_version: str) -> None:
    table = _partitioned_table(catalog, format_version)
    spec = table.spec()

    with table.update_spec() as update:
        update.remove_field("yr")
        update.add_field("ts", YearTransform())

    assert table.spec() == spec
    assert table.last_partition_id() == 1000


@pytest.mark.parametrize("format_version", ["1", "2"])
def test_remove_and_readd_field_with_new_name_renames(catalog: Catalog, format_version: str) -> None:
    table = _partitioned_table(catalog, format_version)

    with table.update_spec() as update:
        update.remove_field("yr")
        update.add_field("ts", YearTransform(), "ts_year")

    assert table.spec() == PartitionSpec(PartitionField(2, 1000, YearTransform(), "ts_year"), spec_id=table.spec().spec_id)
    assert table.last_partition_id() == 1000


@pytest.mark.parametrize("format_version", ["1", "2"])
def test_readd_removed_field_with_name_of_added_field_fails(catalog: Catalog, format_version: str) -> None:
    table = _partitioned_table(catalog, format_version)

    update = table.update_spec()
    update.remove_field("yr")
    update.add_field("id", IdentityTransform(), "yr")
    with pytest.raises(ValueError, match="Already added partition field with name: yr"):
        update.add_field("ts", YearTransform(), "yr")
