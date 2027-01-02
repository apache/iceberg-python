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
import contextlib
import functools
import math
import operator
from typing import Any, cast

import pyarrow as pa
from pyarrow import compute as pc

from pyiceberg.expressions import (
    AlwaysFalse,
    BooleanExpression,
    EqualTo,
    In,
    IsNaN,
    IsNull,
    Or,
)
from pyiceberg.schema import Schema


def _is_nan(value: Any) -> bool:
    return isinstance(value, float) and math.isnan(value)


def _match_key(col: str, value: Any) -> BooleanExpression:
    if value is None:
        return IsNull(col)
    if _is_nan(value):
        return IsNaN(col)
    return EqualTo(col, value)


def _select_keys(df: pa.Table, join_cols: list[str]) -> pa.Table:
    """Select the join columns, with extension types such as ``arrow.uuid`` replaced by their storage types."""
    from pyiceberg.io.pyarrow import _ConvertToStorageTypes, visit_pyarrow

    keys = df.select(join_cols)
    # PyArrow has no group by or dictionary encode kernels for extension types
    return keys.cast(visit_pyarrow(keys.schema, _ConvertToStorageTypes()))


def create_match_filter(df: pa.Table, join_cols: list[str]) -> BooleanExpression:
    unique_keys = _select_keys(df, join_cols).group_by(join_cols).aggregate([])
    filters: list[BooleanExpression]

    if len(join_cols) == 1:
        values = unique_keys[0].to_pylist()
        filters = [IsNull(join_cols[0])] if None in values else []
        if any(_is_nan(v) for v in values):
            filters.append(IsNaN(join_cols[0]))
        if other_values := [v for v in values if v is not None and not _is_nan(v)]:
            filters.append(In(join_cols[0], other_values))
    else:
        filters = [
            functools.reduce(operator.and_, [_match_key(col, row[col]) for col in join_cols]) for row in unique_keys.to_pylist()
        ]

    if len(filters) == 0:
        return AlwaysFalse()
    if len(filters) == 1:
        return filters[0]
    return Or(*filters)


def _null_safe_join_keys(source: pa.Table, target: pa.Table, join_cols: list[str]) -> tuple[pa.Table, pa.Table]:
    """Replace the key columns by integer codes, so that a join matches null keys with each other."""
    source, target = _select_keys(source, join_cols), _select_keys(target, join_cols)
    source_keys: dict[str, pa.Array] = {}
    target_keys: dict[str, pa.Array] = {}
    for col in join_cols:
        combined = pa.concat_arrays([source[col].combine_chunks(), target[col].combine_chunks()])
        codes = cast(pa.DictionaryArray, pc.dictionary_encode(combined, null_encoding="encode")).indices
        source_keys[col] = codes.slice(0, len(source))
        target_keys[col] = codes.slice(len(source))
    return pa.table(source_keys), pa.table(target_keys)


def has_duplicate_rows(df: pa.Table, join_cols: list[str]) -> bool:
    """Check for duplicate rows in a PyArrow table based on the join columns."""
    keys = _select_keys(df, join_cols)
    return len(keys.group_by(join_cols).aggregate([([], "count_all")]).filter(pc.field("count_all") > 1)) > 0


def _values_differ(
    source_values: pa.Array | pa.ChunkedArray, target_values: pa.Array | pa.ChunkedArray
) -> pa.Array | pa.ChunkedArray:
    """Return a mask of the positions where the values are not equal, treating two nulls and two NaNs as equal."""
    try:
        equal = pc.fill_null(pc.equal(source_values, target_values), cast(Any, False))
    except (pa.ArrowNotImplementedError, pa.ArrowInvalid, pa.ArrowTypeError):
        # PyArrow has no comparison kernel for nested types
        source_list = source_values.to_pylist()
        target_list = target_values.to_pylist()
        return pa.array(
            [source_value != target_value for source_value, target_value in zip(source_list, target_list, strict=True)],
            type=pa.bool_(),
        )

    both_null = pc.and_(pc.is_null(source_values), pc.is_null(target_values))
    equal = pc.or_(equal, both_null)
    if pa.types.is_floating(source_values.type) and pa.types.is_floating(target_values.type):
        # NaN never equals NaN under pc.equal, but two NaNs in the same column hold the same value
        both_nan = pc.and_(
            pc.fill_null(cast(pa.Array | pa.ChunkedArray, pc.is_nan(source_values)), cast(Any, False)),
            pc.fill_null(cast(pa.Array | pa.ChunkedArray, pc.is_nan(target_values)), cast(Any, False)),
        )
        equal = pc.or_(cast(pa.Array | pa.ChunkedArray, equal), both_nan)
    return cast(pa.Array | pa.ChunkedArray, pc.invert(equal))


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
            with contextlib.suppress(ValueError):
                source_field_ids[field.name] = table_schema.find_field(field.name).field_id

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
        return source_table.slice(length=0)

    # We need to compare non_key_cols without a join as PyArrow
    # 1. Cannot do a join when non-join columns have complex types
    # 2. Cannot compare columns with complex types
    # See: https://github.com/apache/arrow/issues/35785
    source_index_column_name = "__source_index"
    target_index_column_name = "__target_index"

    if source_index_column_name in join_cols or target_index_column_name in join_cols:
        raise ValueError(
            f"{source_index_column_name} and {target_index_column_name} are reserved for joining "
            f"DataFrames, and cannot be used as column names"
        ) from None

    # Step 1: Prepare source index with join keys and a marker index
    # Cast to target table schema, so we can do the join
    # See: https://github.com/apache/arrow/issues/37542
    source_keys, target_keys = _null_safe_join_keys(
        source_table.cast(target_table.schema).select(join_cols_set), target_table.select(join_cols_set), list(join_cols_set)
    )
    source_index = source_keys.append_column(source_index_column_name, pa.array(range(len(source_table))))

    # Step 2: Prepare target index with join keys and a marker
    target_index = target_keys.append_column(target_index_column_name, pa.array(range(len(target_table))))

    # Step 3: Perform an inner join to find which rows from source exist in target
    matching_indices = source_index.join(target_index, keys=list(join_cols_set), join_type="inner")

    # Step 4: Compare the matched rows column by column
    source_indices = matching_indices[source_index_column_name]
    target_indices = matching_indices[target_index_column_name]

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
        changed = column_changed if changed is None else cast(pa.Array | pa.ChunkedArray, pc.or_(changed, column_changed))

    # Step 5: Take rows from source table using the indices and cast to target schema
    if changed is not None and pc.any(changed).as_py():
        return source_table.take(pc.filter(source_indices, changed))
    return source_table.slice(length=0)
