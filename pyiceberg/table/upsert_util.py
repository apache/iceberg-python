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
import math
from typing import Any, Literal, cast

import pyarrow as pa
from pyarrow import compute as pc

from pyiceberg.expressions import (
    AlwaysFalse,
    And,
    BooleanExpression,
    In,
    IsNaN,
    IsNull,
    Or,
)


def _is_nan(value: Any) -> bool:
    return isinstance(value, float) and math.isnan(value)


def _match_column(col: str, values: list[Any]) -> BooleanExpression:
    filters: list[BooleanExpression] = [IsNull(col)] if None in values else []
    if any(_is_nan(v) for v in values):
        filters.append(IsNaN(col))
    if other_values := [v for v in values if v is not None and not _is_nan(v)]:
        filters.append(In(col, other_values))

    if len(filters) == 0:
        return AlwaysFalse()
    if len(filters) == 1:
        return filters[0]
    return Or(*filters)


def create_match_filter(df: pa.Table, join_cols: list[str]) -> BooleanExpression:
    """Return a flat filter that matches the keys in the table.

    A composite key becomes one filter per key column. This can match rows whose key tuple is not
    present, so callers that need an exact match must follow up with :func:`select_keys` or
    :func:`exclude_keys`.
    """
    filters = [_match_column(col, df[col].unique().to_pylist()) for col in join_cols]
    return filters[0] if len(filters) == 1 else And(*filters)


def _null_safe_join_keys(source: pa.Table, target: pa.Table, join_cols: list[str]) -> tuple[pa.Table, pa.Table]:
    """Replace the key columns by integer codes, so that a join matches null keys with each other."""
    source_keys: dict[str, pa.Array] = {}
    target_keys: dict[str, pa.Array] = {}
    for col in join_cols:
        combined = pa.concat_arrays([source[col].combine_chunks(), target[col].combine_chunks()])
        codes = cast(pa.DictionaryArray, pc.dictionary_encode(combined, null_encoding="encode")).indices
        source_keys[col] = codes.slice(0, len(source))
        target_keys[col] = codes.slice(len(source))
    return pa.table(source_keys), pa.table(target_keys)


def _filter_by_keys(
    table: pa.Table, keys: pa.Table, join_cols: list[str], join_type: Literal["left semi", "left anti"]
) -> pa.Table:
    index_column = "__iceberg_upsert_index"
    if index_column in join_cols:
        raise ValueError(f"{index_column} is reserved for joining DataFrames, and cannot be used as a column name")

    # Cast the types only: a nullable key column can be compared with one that is not nullable
    key_types = pa.schema([pa.field(col, table.schema.field(col).type) for col in join_cols])
    table_keys, other_keys = _null_safe_join_keys(table.select(join_cols), keys.select(join_cols).cast(key_types), join_cols)
    indexed = table_keys.append_column(index_column, pa.array(range(len(table)), type=pa.int64()))
    remaining = indexed.join(other_keys, keys=join_cols, join_type=join_type)

    return table.take(remaining.sort_by(index_column)[index_column])


def select_keys(table: pa.Table, keys: pa.Table, join_cols: list[str]) -> pa.Table:
    """Return the rows of the table whose key tuple is present in the given keys."""
    return _filter_by_keys(table, keys, join_cols, "left semi")


def exclude_keys(table: pa.Table, keys: pa.Table, join_cols: list[str]) -> pa.Table:
    """Return the rows of the table whose key tuple is not present in the given keys."""
    return _filter_by_keys(table, keys, join_cols, "left anti")


def has_duplicate_rows(df: pa.Table, join_cols: list[str]) -> bool:
    """Check for duplicate rows in a PyArrow table based on the join columns."""
    return len(df.select(join_cols).group_by(join_cols).aggregate([([], "count_all")]).filter(pc.field("count_all") > 1)) > 0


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


def get_rows_to_update(source_table: pa.Table, target_table: pa.Table, join_cols: list[str]) -> pa.Table:
    """
    Return a table with rows that need to be updated in the target table based on the join columns.

    The table is joined on the identifier columns, and then checked if there are any updated rows.
    Those are selected and everything is renamed correctly.
    """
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
        column_changed = _values_differ(
            source_table.column(key).take(source_indices),
            target_table.column(key).take(target_indices),
        )
        changed = column_changed if changed is None else cast(pa.Array | pa.ChunkedArray, pc.or_(changed, column_changed))

    # Step 5: Take rows from source table using the indices and cast to target schema
    if changed is not None and pc.any(changed).as_py():
        return source_table.take(pc.filter(source_indices, changed))
    return source_table.slice(length=0)
