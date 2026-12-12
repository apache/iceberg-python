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
import functools
import operator

import pyarrow as pa
from pyarrow import Table as pyarrow_table
from pyarrow import compute as pc

from pyiceberg.expressions import (
    AlwaysFalse,
    BooleanExpression,
    EqualTo,
    In,
    Or,
)
from pyiceberg.schema import Schema


def create_match_filter(df: pyarrow_table, join_cols: list[str]) -> BooleanExpression:
    unique_keys = df.select(join_cols).group_by(join_cols).aggregate([])

    if len(join_cols) == 1:
        return In(join_cols[0], unique_keys[0].to_pylist())
    else:
        filters = [
            functools.reduce(operator.and_, [EqualTo(col, row[col]) for col in join_cols]) for row in unique_keys.to_pylist()
        ]

        if len(filters) == 0:
            return AlwaysFalse()
        elif len(filters) == 1:
            return filters[0]
        else:
            return Or(*filters)


def has_duplicate_rows(df: pyarrow_table, join_cols: list[str]) -> bool:
    """Check for duplicate rows in a PyArrow table based on the join columns."""
    return len(df.select(join_cols).group_by(join_cols).aggregate([([], "count_all")]).filter(pc.field("count_all") > 1)) > 0


def _values_differ(
    source_values: pa.Array | pa.ChunkedArray, target_values: pa.Array | pa.ChunkedArray
) -> pa.Array | pa.ChunkedArray:
    """Return a mask of the positions where the values are not equal, treating two nulls as equal."""
    try:
        equal = pc.fill_null(pc.equal(source_values, target_values), False)
    except (pa.ArrowNotImplementedError, pa.ArrowInvalid, pa.ArrowTypeError):
        # PyArrow has no comparison kernel for nested types
        source_list = source_values.to_pylist()
        target_list = target_values.to_pylist()
        return pa.array(
            [source_value != target_value for source_value, target_value in zip(source_list, target_list, strict=True)],
            type=pa.bool_(),
        )

    both_null = pc.and_(pc.is_null(source_values), pc.is_null(target_values))
    return pc.invert(pc.or_(equal, both_null))


def _common_type(source_type: pa.DataType, target_type: pa.DataType) -> pa.DataType:
    """Return a type that can hold values from both columns without losing precision."""
    if source_type == target_type:
        return source_type
    unified = pa.unify_schemas(
        [pa.schema([pa.field("value", source_type)]), pa.schema([pa.field("value", target_type)])],
        promote_options="permissive",
    )
    return unified.field("value").type


def _field_id(field: pa.Field) -> int | None:
    """Return the Iceberg field id stored in the Arrow field metadata, if any."""
    for key in (b"PARQUET:field_id", b"iceberg.id"):
        if field.metadata and (value := field.metadata.get(key)) is not None:
            return int(value.decode())
    return None


def _align_to_schema(table: pa.Table, schema: pa.Schema, table_schema: Schema | None = None) -> pa.Table:
    """Align a table to a schema by name and field id, adding missing columns as nulls.

    Target columns are matched by name first, then by Iceberg field id when the names differ,
    for example after a rename. Primitive columns take the stored type so a wider or more
    specific stored value is not narrowed, while nested columns are unified so a newly added
    child does not look like a change.
    """
    target_fields_by_name = {field.name: field for field in table.schema}
    target_fields_by_id = {field_id: field for field in table.schema if (field_id := _field_id(field)) is not None}

    source_field_ids: dict[str, int] = {}
    if table_schema is not None:
        for field in schema:
            try:
                source_field_ids[field.name] = table_schema.find_field(field.name).field_id
            except ValueError:
                pass

    target_names: list[str | None] = []
    for field in schema:
        target_name = field.name if field.name in target_fields_by_name else None
        if target_name is None:
            field_id = source_field_ids.get(field.name)
            if field_id is not None and (target_field := target_fields_by_id.get(field_id)) is not None:
                target_name = target_field.name
        target_names.append(target_name)

    matched_names = {name for name in target_names if name is not None}
    matched_ids = {field_id for name in matched_names if (field_id := _field_id(target_fields_by_name[name])) is not None}
    missing_columns = [
        field.name for field in table.schema if field.name not in matched_names and _field_id(field) not in matched_ids
    ]
    if missing_columns:
        raise ValueError(f"Source is missing columns present in the table: {', '.join(missing_columns)}")

    fields = []
    columns = []
    for source_field, target_name in zip(schema, target_names, strict=True):
        if target_name is not None:
            target_field = target_fields_by_name[target_name]
            if pa.types.is_nested(target_field.type) or pa.types.is_nested(source_field.type):
                common_type = _common_type(target_field.type, source_field.type)
            else:
                common_type = target_field.type
            column = table.column(target_name)
            if column.type != common_type:
                column = column.cast(common_type)
            field = source_field.with_type(common_type)
        else:
            column = pa.nulls(len(table), type=source_field.type)
            field = source_field
        fields.append(field)
        columns.append(column)
    return pa.Table.from_arrays(columns, schema=pa.schema(fields))


def get_rows_to_update(
    source_table: pa.Table, target_table: pa.Table, join_cols: list[str], table_schema: Schema | None = None
) -> pa.Table:
    """
    Return a table with rows that need to be updated in the target table based on the join columns.

    The table is joined on the identifier columns, and then checked if there are any updated rows.
    Those are selected and everything is renamed correctly.
    """
    # Scans of files written before a column was added omit that column, and scans of a snapshot
    # taken before a rename can return the old name. Align the target to the source by name or
    # field id so every source column is compared and the join sees matching types.
    target_table = _align_to_schema(target_table, source_table.schema, table_schema)

    all_columns = set(source_table.column_names)
    join_cols_set = set(join_cols)

    non_key_cols = list(all_columns - join_cols_set)

    if has_duplicate_rows(target_table, join_cols):
        raise ValueError("Target table has duplicate rows, aborting upsert")

    if len(target_table) == 0:
        # When the target table is empty, there is nothing to update :)
        return source_table.schema.empty_table()

    # We need to compare non_key_cols without a join as PyArrow
    # 1. Cannot do a join when non-join columns have complex types
    # 2. Cannot compare columns with complex types
    # See: https://github.com/apache/arrow/issues/35785
    SOURCE_INDEX_COLUMN_NAME = "__source_index"
    TARGET_INDEX_COLUMN_NAME = "__target_index"

    if SOURCE_INDEX_COLUMN_NAME in join_cols or TARGET_INDEX_COLUMN_NAME in join_cols:
        raise ValueError(
            f"{SOURCE_INDEX_COLUMN_NAME} and {TARGET_INDEX_COLUMN_NAME} are reserved for joining "
            f"DataFrames, and cannot be used as column names"
        ) from None

    # Step 1: Prepare source index with join keys and a marker index
    source_index = (
        source_table.select(join_cols_set)
        .cast(target_table.select(join_cols_set).schema)
        .append_column(SOURCE_INDEX_COLUMN_NAME, pa.array(range(len(source_table))))
    )

    # Step 2: Prepare target index with join keys and a marker
    target_index = target_table.select(join_cols_set).append_column(TARGET_INDEX_COLUMN_NAME, pa.array(range(len(target_table))))

    # Step 3: Perform an inner join to find which rows from source exist in target
    matching_indices = source_index.join(target_index, keys=list(join_cols_set), join_type="inner")

    # Step 4: Compare the matched rows column by column
    source_indices = matching_indices[SOURCE_INDEX_COLUMN_NAME]
    target_indices = matching_indices[TARGET_INDEX_COLUMN_NAME]

    changed: pa.Array | pa.ChunkedArray | None = None
    for key in non_key_cols:
        source_values = source_table.column(key)
        target_values = target_table.column(key)
        if source_values.type != target_values.type:
            source_values = source_values.cast(target_values.type)
        column_changed = _values_differ(
            source_values.take(source_indices),
            target_values.take(target_indices),
        )
        changed = column_changed if changed is None else pc.or_(changed, column_changed)

    # Step 5: Take rows from source table using the indices and cast to target schema
    if changed is not None and pc.any(changed).as_py():
        return source_table.take(pc.filter(source_indices, changed))
    else:
        return source_table.schema.empty_table()
