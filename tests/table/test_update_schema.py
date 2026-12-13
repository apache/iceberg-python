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
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.table.update import AssertCurrentSchemaId, AssertLastAssignedFieldId
from pyiceberg.typedef import Identifier
from pyiceberg.types import IntegerType


def test_concurrent_add_column_after_add_and_drop(
    catalog: Catalog, table_schema_simple: Schema, random_table_identifier: Identifier
) -> None:
    namespace = Catalog.namespace_from(random_table_identifier)
    catalog.create_namespace(namespace)
    table_a = catalog.create_table(random_table_identifier, table_schema_simple)
    table_b = catalog.load_table(random_table_identifier)

    with table_a.update_schema() as update:
        update.add_column(path="b", field_type=IntegerType())
    with table_a.update_schema() as update:
        update.delete_column("b")

    # Dropping b makes schema 0 current again, so only the last assigned field id shows the change
    with pytest.raises(
        CommitFailedException, match="Requirement failed: last assigned field id has changed: expected 3, found 4"
    ):
        with table_b.update_schema() as update:
            update.add_column(path="c", field_type=IntegerType())

    # After refresh the last assigned field id is 4 (b), so c gets 5
    table_b.refresh()
    with table_b.update_schema() as update:
        update.add_column(path="c", field_type=IntegerType())
    assert table_b.schema().find_field("c").field_id == 5


def test_update_schema_assert_last_assigned_field_id_requirements(table_v2: Table) -> None:
    transaction = table_v2.transaction()
    transaction.update_schema().add_column(path="b", field_type=IntegerType()).commit()
    assert transaction._requirements == (
        AssertCurrentSchemaId(current_schema_id=1),
        AssertLastAssignedFieldId(last_assigned_field_id=3),
    )

    # A second schema addition in the same transaction keeps the initial base last_column_id
    transaction.update_schema().add_column(path="c", field_type=IntegerType()).commit()
    assert transaction._requirements == (
        AssertCurrentSchemaId(current_schema_id=1),
        AssertLastAssignedFieldId(last_assigned_field_id=3),
    )

    # Switching back to an existing schema does not add AssertLastAssignedFieldId
    revert_transaction = table_v2.transaction()
    revert_update = revert_transaction.update_schema()
    revert_update.set_identifier_fields()
    revert_update.delete_column("y").delete_column("z").commit()
    assert revert_transaction._requirements == (AssertCurrentSchemaId(current_schema_id=1),)
