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
from collections.abc import Generator
from datetime import datetime
from math import isnan
from pathlib import PosixPath

import pyarrow as pa
import pytest
from datafusion import SessionContext

from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.expressions import AlwaysTrue, And, EqualTo, In, IsNaN, IsNull, Or, Reference
from pyiceberg.expressions.literals import LongLiteral
from pyiceberg.io.pyarrow import schema_to_pyarrow
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table, UpsertResult
from pyiceberg.table.snapshots import Operation
from pyiceberg.table.upsert_util import create_match_filter, get_rows_to_update
from pyiceberg.transforms import DayTransform
from pyiceberg.types import IntegerType, NestedField, StringType, StructType, TimestampType
from tests.catalog.test_base import InMemoryCatalog


@pytest.fixture
def catalog(tmp_path: PosixPath) -> Generator[InMemoryCatalog, None, None]:
    catalog = InMemoryCatalog("test.in_memory.catalog", warehouse=tmp_path.absolute().as_posix())
    catalog.create_namespace("default")
    yield catalog
    catalog.close()


def _drop_table(catalog: Catalog, identifier: str) -> None:
    with contextlib.suppress(NoSuchTableError):
        catalog.drop_table(identifier)


def show_iceberg_table(table: Table, ctx: SessionContext) -> None:
    import pyarrow.dataset as ds

    table_name = "target"
    if ctx.table_exist(table_name):
        ctx.deregister_table(table_name)
    ctx.register_dataset(table_name, ds.dataset(table.scan().to_arrow()))
    ctx.sql(f"SELECT * FROM {table_name} limit 5").show()


def show_df(df: pa.Table, ctx: SessionContext) -> None:
    import pyarrow.dataset as ds

    ctx.register_dataset("df", ds.dataset(df))
    ctx.sql("select * from df limit 10").show()


def gen_source_dataset(start_row: int, end_row: int, composite_key: bool, add_dup: bool, ctx: SessionContext) -> pa.Table:
    additional_columns = ", t.order_id + 1000 as order_line_id" if composite_key else ""

    dup_row = (
        f"""
        UNION ALL
        (
        SELECT t.order_id {additional_columns}
            , date '2021-01-01' as order_date, 'B' as order_type
        from t
        limit 1
        )
    """
        if add_dup
        else ""
    )

    sql = f"""
        with t as (SELECT unnest(range({start_row},{end_row + 1})) as order_id)
        SELECT t.order_id {additional_columns}
            , date '2021-01-01' as order_date, 'B' as order_type
        from t
        {dup_row}
    """

    return ctx.sql(sql).to_arrow_table()


def gen_target_iceberg_table(
    start_row: int, end_row: int, composite_key: bool, ctx: SessionContext, catalog: InMemoryCatalog, identifier: str
) -> Table:
    additional_columns = ", t.order_id + 1000 as order_line_id" if composite_key else ""

    df = ctx.sql(f"""
        with t as (SELECT unnest(range({start_row},{end_row + 1})) as order_id)
        SELECT t.order_id {additional_columns}
            , date '2021-01-01' as order_date, 'A' as order_type
        from t
    """).to_arrow_table()

    table = catalog.create_table(identifier, df.schema)

    table.append(df)

    return table


def assert_upsert_result(res: UpsertResult, expected_updated: int, expected_inserted: int) -> None:
    assert res.rows_updated == expected_updated, f"rows updated should be {expected_updated}, but got {res.rows_updated}"
    assert res.rows_inserted == expected_inserted, f"rows inserted should be {expected_inserted}, but got {res.rows_inserted}"


@pytest.mark.parametrize(
    (
        "join_cols, src_start_row, src_end_row, target_start_row, target_end_row, "
        "when_matched_update_all, when_not_matched_insert_all, expected_updated, expected_inserted"
    ),
    [
        (["order_id"], 1, 2, 2, 3, True, True, 1, 1),  # single row
        (["order_id"], 5001, 15000, 1, 10000, True, True, 5000, 5000),  # 10k rows
        (["order_id"], 501, 1500, 1, 1000, True, False, 500, 0),  # update only
        (["order_id"], 501, 1500, 1, 1000, False, True, 0, 500),  # insert only
    ],
)
def test_merge_rows(
    catalog: Catalog,
    join_cols: list[str],
    src_start_row: int,
    src_end_row: int,
    target_start_row: int,
    target_end_row: int,
    when_matched_update_all: bool,
    when_not_matched_insert_all: bool,
    expected_updated: int,
    expected_inserted: int,
) -> None:
    identifier = "default.test_merge_rows"
    _drop_table(catalog, identifier)

    ctx = SessionContext()

    source_df = gen_source_dataset(src_start_row, src_end_row, False, False, ctx)
    ice_table = gen_target_iceberg_table(target_start_row, target_end_row, False, ctx, catalog, identifier)
    res = ice_table.upsert(
        df=source_df,
        join_cols=join_cols,
        when_matched_update_all=when_matched_update_all,
        when_not_matched_insert_all=when_not_matched_insert_all,
    )

    assert_upsert_result(res, expected_updated, expected_inserted)


def test_merge_scenario_skip_upd_row(catalog: Catalog) -> None:
    """
    tests a single insert and update; skips a row that does not need to be updated
    """
    identifier = "default.test_merge_scenario_skip_upd_row"
    _drop_table(catalog, identifier)

    ctx = SessionContext()

    df = ctx.sql("""
        select 1 as order_id, date '2021-01-01' as order_date, 'A' as order_type
        union all
        select 2 as order_id, date '2021-01-01' as order_date, 'A' as order_type
    """).to_arrow_table()

    table = catalog.create_table(identifier, df.schema)

    table.append(df)

    source_df = ctx.sql("""
        select 1 as order_id, date '2021-01-01' as order_date, 'A' as order_type
        union all
        select 2 as order_id, date '2021-01-01' as order_date, 'B' as order_type
        union all
        select 3 as order_id, date '2021-01-01' as order_date, 'A' as order_type
    """).to_arrow_table()

    res = table.upsert(df=source_df, join_cols=["order_id"])

    expected_updated = 1
    expected_inserted = 1

    assert_upsert_result(res, expected_updated, expected_inserted)


def test_merge_scenario_date_as_key(catalog: Catalog) -> None:
    """
    tests a single insert and update; primary key is a date column
    """

    ctx = SessionContext()

    identifier = "default.test_merge_scenario_date_as_key"
    _drop_table(catalog, identifier)

    df = ctx.sql("""
        select date '2021-01-01' as order_date, 'A' as order_type
        union all
        select date '2021-01-02' as order_date, 'A' as order_type
    """).to_arrow_table()

    table = catalog.create_table(identifier, df.schema)

    table.append(df)

    source_df = ctx.sql("""
        select date '2021-01-01' as order_date, 'A' as order_type
        union all
        select date '2021-01-02' as order_date, 'B' as order_type
        union all
        select date '2021-01-03' as order_date, 'A' as order_type
    """).to_arrow_table()

    res = table.upsert(df=source_df, join_cols=["order_date"])

    expected_updated = 1
    expected_inserted = 1

    assert_upsert_result(res, expected_updated, expected_inserted)


def test_merge_scenario_string_as_key(catalog: Catalog) -> None:
    """
    tests a single insert and update; primary key is a string column
    """

    identifier = "default.test_merge_scenario_string_as_key"
    _drop_table(catalog, identifier)

    ctx = SessionContext()

    df = ctx.sql("""
        select 'abc' as order_id, 'A' as order_type
        union all
        select 'def' as order_id, 'A' as order_type
    """).to_arrow_table()

    table = catalog.create_table(identifier, df.schema)

    table.append(df)

    source_df = ctx.sql("""
        select 'abc' as order_id, 'A' as order_type
        union all
        select 'def' as order_id, 'B' as order_type
        union all
        select 'ghi' as order_id, 'A' as order_type
    """).to_arrow_table()

    res = table.upsert(df=source_df, join_cols=["order_id"])

    expected_updated = 1
    expected_inserted = 1

    assert_upsert_result(res, expected_updated, expected_inserted)


def test_merge_scenario_composite_key(catalog: Catalog) -> None:
    """
    tests merging 200 rows with a composite key
    """

    identifier = "default.test_merge_scenario_composite_key"
    _drop_table(catalog, identifier)

    ctx = SessionContext()

    table = gen_target_iceberg_table(1, 200, True, ctx, catalog, identifier)
    source_df = gen_source_dataset(101, 300, True, False, ctx)

    res = table.upsert(df=source_df, join_cols=["order_id", "order_line_id"])

    expected_updated = 100
    expected_inserted = 100

    assert_upsert_result(res, expected_updated, expected_inserted)


def test_merge_source_dups(catalog: Catalog) -> None:
    """
    tests duplicate rows in source
    """

    identifier = "default.test_merge_source_dups"
    _drop_table(catalog, identifier)

    ctx = SessionContext()

    table = gen_target_iceberg_table(1, 10, False, ctx, catalog, identifier)
    source_df = gen_source_dataset(5, 15, False, True, ctx)

    with pytest.raises(Exception, match=r"Duplicate rows found in source dataset based on the key columns. No upsert executed"):
        table.upsert(df=source_df, join_cols=["order_id"])


def test_key_cols_misaligned(catalog: Catalog) -> None:
    """
    tests join columns missing from one of the tables
    """

    identifier = "default.test_key_cols_misaligned"
    _drop_table(catalog, identifier)

    ctx = SessionContext()

    df = ctx.sql("select 1 as order_id, date '2021-01-01' as order_date, 'A' as order_type").to_arrow_table()

    table = catalog.create_table(identifier, df.schema)

    table.append(df)

    df_src = ctx.sql("select 1 as item_id, date '2021-05-01' as order_date, 'B' as order_type").to_arrow_table()

    with pytest.raises(Exception, match=r"""Field ".*" does not exist in schema"""):
        table.upsert(df=df_src, join_cols=["order_id"])


def test_upsert_with_identifier_fields(catalog: Catalog) -> None:
    identifier = "default.test_upsert_with_identifier_fields"
    _drop_table(catalog, identifier)

    schema = Schema(
        NestedField(1, "city", StringType(), required=True),
        NestedField(2, "population", IntegerType(), required=True),
        # Mark City as the identifier field, also known as the primary-key
        identifier_field_ids=[1],
    )

    tbl = catalog.create_table(identifier, schema=schema)

    arrow_schema = pa.schema(
        [
            pa.field("city", pa.string(), nullable=False),
            pa.field("population", pa.int32(), nullable=False),
        ]
    )

    # Write some data
    df = pa.Table.from_pylist(
        [
            {"city": "Amsterdam", "population": 921402},
            {"city": "San Francisco", "population": 808988},
            {"city": "Drachten", "population": 45019},
            {"city": "Paris", "population": 2103000},
        ],
        schema=arrow_schema,
    )
    tbl.append(df)

    df = pa.Table.from_pylist(
        [
            # Will be updated, the population has been updated
            {"city": "Drachten", "population": 45505},
            # New row, will be inserted
            {"city": "Berlin", "population": 3432000},
            # Ignored, already exists in the table
            {"city": "Paris", "population": 2103000},
        ],
        schema=arrow_schema,
    )
    upd = tbl.upsert(df)

    expected_operations = [Operation.APPEND, Operation.OVERWRITE, Operation.APPEND, Operation.APPEND]

    assert upd.rows_updated == 1
    assert upd.rows_inserted == 1

    assert [snap.summary.operation for snap in tbl.snapshots() if snap.summary is not None] == expected_operations

    # This should be a no-op
    upd = tbl.upsert(df)

    assert upd.rows_updated == 0
    assert upd.rows_inserted == 0

    assert [snap.summary.operation for snap in tbl.snapshots() if snap.summary is not None] == expected_operations


def test_upsert_into_empty_table(catalog: Catalog) -> None:
    identifier = "default.test_upsert_into_empty_table"
    _drop_table(catalog, identifier)

    schema = Schema(
        NestedField(1, "city", StringType(), required=True),
        NestedField(2, "inhabitants", IntegerType(), required=True),
        # Mark City as the identifier field, also known as the primary-key
        identifier_field_ids=[1],
    )

    tbl = catalog.create_table(identifier, schema=schema)

    arrow_schema = pa.schema(
        [
            pa.field("city", pa.string(), nullable=False),
            pa.field("inhabitants", pa.int32(), nullable=False),
        ]
    )

    # Write some data
    df = pa.Table.from_pylist(
        [
            {"city": "Amsterdam", "inhabitants": 921402},
            {"city": "San Francisco", "inhabitants": 808988},
            {"city": "Drachten", "inhabitants": 45019},
            {"city": "Paris", "inhabitants": 2103000},
        ],
        schema=arrow_schema,
    )
    upd = tbl.upsert(df)

    assert upd.rows_updated == 0
    assert upd.rows_inserted == 4


def test_create_match_filter_single_condition() -> None:
    """
    Test create_match_filter with a composite key where the source yields exactly one unique key.
    Expected: The function returns the single And condition directly.
    """

    data = [
        {"order_id": 101, "order_line_id": 1, "extra": "x"},
        {"order_id": 101, "order_line_id": 1, "extra": "x"},  # duplicate
    ]
    schema = pa.schema([pa.field("order_id", pa.int32()), pa.field("order_line_id", pa.int32()), pa.field("extra", pa.string())])
    table = pa.Table.from_pylist(data, schema=schema)
    expr = create_match_filter(table, ["order_id", "order_line_id"])
    assert expr == And(
        EqualTo(term=Reference(name="order_id"), literal=LongLiteral(101)),
        EqualTo(term=Reference(name="order_line_id"), literal=LongLiteral(1)),
    )


def test_upsert_with_duplicate_rows_in_table(catalog: Catalog) -> None:
    identifier = "default.test_upsert_with_duplicate_rows_in_table"

    _drop_table(catalog, identifier)
    schema = Schema(
        NestedField(1, "city", StringType(), required=True),
        NestedField(2, "inhabitants", IntegerType(), required=True),
        # Mark City as the identifier field, also known as the primary-key
        identifier_field_ids=[1],
    )

    tbl = catalog.create_table(identifier, schema=schema)

    arrow_schema = pa.schema(
        [
            pa.field("city", pa.string(), nullable=False),
            pa.field("inhabitants", pa.int32(), nullable=False),
        ]
    )

    # Write some data
    df = pa.Table.from_pylist(
        [
            {"city": "Drachten", "inhabitants": 45019},
            {"city": "Drachten", "inhabitants": 45019},
        ],
        schema=arrow_schema,
    )
    tbl.append(df)

    df = pa.Table.from_pylist(
        [
            # Will be updated, the inhabitants has been updated
            {"city": "Drachten", "inhabitants": 45505},
        ],
        schema=arrow_schema,
    )

    with pytest.raises(ValueError, match="Target table has duplicate rows, aborting upsert"):
        _ = tbl.upsert(df)


def test_upsert_without_identifier_fields(catalog: Catalog) -> None:
    identifier = "default.test_upsert_without_identifier_fields"
    _drop_table(catalog, identifier)

    schema = Schema(
        NestedField(1, "city", StringType(), required=True),
        NestedField(2, "population", IntegerType(), required=True),
        # No identifier field :o
        identifier_field_ids=[],
    )

    tbl = catalog.create_table(identifier, schema=schema)
    # Write some data
    df = pa.Table.from_pylist(
        [
            {"city": "Amsterdam", "population": 921402},
            {"city": "San Francisco", "population": 808988},
            {"city": "Drachten", "population": 45019},
            {"city": "Paris", "population": 2103000},
        ],
        schema=schema_to_pyarrow(schema),
    )

    with pytest.raises(
        ValueError, match=r"Join columns could not be found, please set identifier-field-ids or pass in explicitly."
    ):
        tbl.upsert(df)


def test_upsert_with_case_insensitive_join_cols(catalog: Catalog) -> None:
    identifier = "default.test_upsert_with_case_insensitive_join_cols"
    _drop_table(catalog, identifier)

    schema = pa.schema([("Id", pa.int64()), ("Name", pa.string())])
    table = catalog.create_table(identifier, schema)
    table.append(pa.Table.from_pylist([{"Id": 1, "Name": "a"}, {"Id": 2, "Name": "b"}], schema=schema))

    source = pa.Table.from_pylist([{"Id": 2, "Name": "B"}, {"Id": 3, "Name": "c"}], schema=schema)
    result = table.upsert(source, join_cols=["id"], case_sensitive=False)

    assert (result.rows_updated, result.rows_inserted) == (1, 1)
    assert sorted(table.scan().to_arrow().to_pylist(), key=lambda r: r["Id"]) == [
        {"Id": 1, "Name": "a"},
        {"Id": 2, "Name": "B"},
        {"Id": 3, "Name": "c"},
    ]

    # The duplicate check uses the resolved column as well
    duplicates = pa.Table.from_pylist([{"Id": 4, "Name": "d"}, {"Id": 4, "Name": "e"}], schema=schema)
    with pytest.raises(ValueError, match="Duplicate rows found in source dataset"):
        table.upsert(duplicates, join_cols=["ID"], case_sensitive=False)


def test_upsert_with_struct_field_as_non_join_key(catalog: Catalog) -> None:
    identifier = "default.test_upsert_struct_field_fails"
    _drop_table(catalog, identifier)

    schema = Schema(
        NestedField(1, "id", IntegerType(), required=True),
        NestedField(
            2,
            "nested_type",
            StructType(
                NestedField(3, "sub1", StringType(), required=True),
                NestedField(4, "sub2", StringType(), required=True),
            ),
            required=False,
        ),
        identifier_field_ids=[1],
    )

    tbl = catalog.create_table(identifier, schema=schema)

    arrow_schema = pa.schema(
        [
            pa.field("id", pa.int32(), nullable=False),
            pa.field(
                "nested_type",
                pa.struct(
                    [
                        pa.field("sub1", pa.large_string(), nullable=False),
                        pa.field("sub2", pa.large_string(), nullable=False),
                    ]
                ),
                nullable=True,
            ),
        ]
    )

    initial_data = pa.Table.from_pylist(
        [
            {
                "id": 1,
                "nested_type": {"sub1": "bla1", "sub2": "bla"},
            }
        ],
        schema=arrow_schema,
    )
    tbl.append(initial_data)

    update_data = pa.Table.from_pylist(
        [
            {
                "id": 2,
                "nested_type": {"sub1": "bla1", "sub2": "bla"},
            },
            {
                "id": 1,
                "nested_type": {"sub1": "bla1", "sub2": "bla2"},
            },
        ],
        schema=arrow_schema,
    )

    res = tbl.upsert(update_data, join_cols=["id"])

    expected_updated = 1
    expected_inserted = 1

    assert_upsert_result(res, expected_updated, expected_inserted)

    update_data = pa.Table.from_pylist(
        [
            {
                "id": 2,
                "nested_type": {"sub1": "bla1", "sub2": "bla"},
            },
            {
                "id": 1,
                "nested_type": {"sub1": "bla1", "sub2": "bla2"},
            },
        ],
        schema=arrow_schema,
    )

    res = tbl.upsert(update_data, join_cols=["id"])

    expected_updated = 0
    expected_inserted = 0

    assert_upsert_result(res, expected_updated, expected_inserted)


def test_upsert_unchanged_rows_with_nested_uuid(catalog: Catalog) -> None:
    uuids = pa.array([b"0123456789abcdef"], pa.binary(16)).cast(pa.uuid())
    data = pa.table({"id": pa.array([1], pa.int32()), "nested_type": pa.StructArray.from_arrays([uuids], names=["sub1"])})
    tbl = catalog.create_table("default.test_upsert_unchanged_rows_with_nested_uuid", schema=data.schema)
    tbl.append(data)

    upd = tbl.upsert(data, join_cols=["id"])
    assert upd.rows_updated == 0
    assert upd.rows_inserted == 0

    rows_to_update = get_rows_to_update(data, data.slice(length=0), join_cols=["id"])
    assert rows_to_update.num_rows == 0
    assert rows_to_update.schema == data.schema


def test_upsert_with_struct_field_as_join_key(catalog: Catalog) -> None:
    identifier = "default.test_upsert_with_struct_field_as_join_key"
    _drop_table(catalog, identifier)

    schema = Schema(
        NestedField(1, "id", IntegerType(), required=True),
        NestedField(
            2,
            "nested_type",
            StructType(
                NestedField(3, "sub1", StringType(), required=True),
                NestedField(4, "sub2", StringType(), required=True),
            ),
            required=False,
        ),
        identifier_field_ids=[1],
    )

    tbl = catalog.create_table(identifier, schema=schema)

    arrow_schema = pa.schema(
        [
            pa.field("id", pa.int32(), nullable=False),
            pa.field(
                "nested_type",
                pa.struct(
                    [
                        pa.field("sub1", pa.large_string(), nullable=False),
                        pa.field("sub2", pa.large_string(), nullable=False),
                    ]
                ),
                nullable=True,
            ),
        ]
    )

    initial_data = pa.Table.from_pylist(
        [
            {
                "id": 1,
                "nested_type": {"sub1": "bla1", "sub2": "bla"},
            }
        ],
        schema=arrow_schema,
    )
    tbl.append(initial_data)

    update_data = pa.Table.from_pylist(
        [
            {
                "id": 2,
                "nested_type": {"sub1": "bla1", "sub2": "bla"},
            },
            {
                "id": 1,
                "nested_type": {"sub1": "bla1", "sub2": "bla"},
            },
        ],
        schema=arrow_schema,
    )

    with pytest.raises(
        pa.lib.ArrowNotImplementedError, match="Keys of type struct<sub1: large_string not null, sub2: large_string not null>"
    ):
        _ = tbl.upsert(update_data, join_cols=["nested_type"])


def test_create_match_filter_null_keys() -> None:
    single = pa.table({"k": pa.array(["a", None], type=pa.string())})
    assert create_match_filter(single, ["k"]) == Or(IsNull("k"), In("k", ["a"]))
    assert create_match_filter(pa.table({"k": pa.array([None], type=pa.string())}), ["k"]) == IsNull("k")

    composite = pa.table({"k": pa.array([None], type=pa.string()), "j": [1]})
    assert create_match_filter(composite, ["k", "j"]) == And(IsNull("k"), EqualTo("j", 1))


def test_upsert_with_null_join_keys(catalog: Catalog) -> None:
    identifier = "default.test_upsert_with_null_join_keys"
    _drop_table(catalog, identifier)

    schema = pa.schema([("k", pa.string()), ("j", pa.int64()), ("v", pa.int64())])
    table = catalog.create_table(identifier, schema)
    table.append(pa.Table.from_pylist([{"k": "a", "j": None, "v": 1}, {"k": None, "j": 2, "v": 2}], schema=schema))

    def rows() -> list[dict[str, object]]:
        return sorted(table.scan().to_arrow().to_pylist(), key=lambda r: (str(r["k"]), str(r["j"])))

    # single join column: the null key matches and is updated
    result = table.upsert(pa.Table.from_pylist([{"k": None, "j": 2, "v": 9}], schema=schema), join_cols=["k"])
    assert (result.rows_updated, result.rows_inserted) == (1, 0)

    # composite key with a null part: unchanged row is skipped, new key is inserted
    result = table.upsert(
        pa.Table.from_pylist([{"k": "a", "j": None, "v": 1}, {"k": "b", "j": None, "v": 3}], schema=schema),
        join_cols=["k", "j"],
    )
    assert (result.rows_updated, result.rows_inserted) == (0, 1)

    # a new null key next to a matched key must still be inserted
    result = table.upsert(
        pa.Table.from_pylist([{"k": "a", "j": None, "v": 4}, {"k": None, "j": None, "v": 5}], schema=schema),
        join_cols=["k", "j"],
    )
    assert (result.rows_updated, result.rows_inserted) == (1, 1)
    assert rows() == [
        {"k": None, "j": 2, "v": 9},
        {"k": None, "j": None, "v": 5},
        {"k": "a", "j": None, "v": 4},
        {"k": "b", "j": None, "v": 3},
    ]


def test_create_match_filter_nan_keys() -> None:
    nan = float("nan")
    single = pa.table({"k": pa.array([1.5, nan, None, nan], type=pa.float64())})
    assert create_match_filter(single, ["k"]) == Or(IsNull("k"), IsNaN("k"), In("k", [1.5]))
    assert create_match_filter(pa.table({"k": pa.array([nan], type=pa.float32())}), ["k"]) == IsNaN("k")

    composite = pa.table({"k": pa.array([nan], type=pa.float64()), "j": [1]})
    assert create_match_filter(composite, ["k", "j"]) == And(IsNaN("k"), EqualTo("j", 1))


@pytest.mark.parametrize("join_cols", [["k"], ["k", "j"]])
def test_upsert_with_nan_join_keys(catalog: Catalog, join_cols: list[str]) -> None:
    identifier = "default.test_upsert_with_nan_join_keys"
    _drop_table(catalog, identifier)

    nan = float("nan")
    schema = pa.schema([("k", pa.float64()), ("j", pa.int64()), ("v", pa.int64())])
    table = catalog.create_table(identifier, schema)
    table.append(pa.Table.from_pylist([{"k": 1.5, "j": 1, "v": 1}], schema=schema))
    # a file of its own: Parquet min/max statistics leave out NaN, so PyArrow can skip a mixed
    # row group for is_nan (#4346); a file with only NaN has no min/max to skip on
    table.append(pa.Table.from_pylist([{"k": nan, "j": 1, "v": 2}], schema=schema))

    # the NaN key matches the existing NaN row and is updated, the new key is inserted
    result = table.upsert(
        pa.Table.from_pylist([{"k": nan, "j": 1, "v": 9}, {"k": 2.5, "j": 1, "v": 3}], schema=schema), join_cols=join_cols
    )
    assert (result.rows_updated, result.rows_inserted) == (1, 1)

    # an unchanged NaN row is neither updated nor inserted again
    result = table.upsert(pa.Table.from_pylist([{"k": nan, "j": 1, "v": 9}], schema=schema), join_cols=join_cols)
    assert (result.rows_updated, result.rows_inserted) == (0, 0)

    rows = sorted(table.scan().to_arrow().to_pylist(), key=lambda r: r["v"])
    assert [(r["k"], r["v"]) for r in rows if r["v"] != 9] == [(1.5, 1), (2.5, 3)]
    assert [r["v"] for r in rows if r["k"] != r["k"]] == [9]


def test_upsert_with_uuid_join_keys(catalog: Catalog) -> None:
    identifier = "default.test_upsert_with_uuid_join_keys"
    ids = [bytes([i]) * 16 for i in range(3)]
    uuid_schema = pa.schema([("k", pa.uuid()), ("j", pa.int64()), ("v", pa.int64())])
    binary_schema = pa.schema([("k", pa.binary(16)), ("j", pa.int64()), ("v", pa.int64())])

    # a frame can hold uuid values as arrow.uuid or as their 16 bytes
    for frame_schema in (uuid_schema, binary_schema):
        for join_cols in (["k"], ["k", "j"]):
            _drop_table(catalog, identifier)
            table = catalog.create_table(identifier, uuid_schema)
            table.append(
                pa.Table.from_pylist([{"k": ids[0], "j": 1, "v": 1}, {"k": ids[1], "j": 1, "v": 2}], schema=binary_schema).cast(
                    frame_schema
                )
            )

            # the first key is unchanged, the second is updated and the third is new
            source = pa.Table.from_pylist(
                [{"k": ids[0], "j": 1, "v": 1}, {"k": ids[1], "j": 1, "v": 9}, {"k": ids[2], "j": 1, "v": 3}],
                schema=binary_schema,
            ).cast(frame_schema)
            result = table.upsert(source, join_cols=join_cols)
            assert (result.rows_updated, result.rows_inserted) == (1, 1)

            rows = table.scan().to_arrow().sort_by("v")
            assert rows["k"].cast(pa.binary(16)).to_pylist() == [ids[0], ids[2], ids[1]]
            assert rows["v"].to_pylist() == [1, 3, 9]


def test_upsert_with_nulls(catalog: Catalog) -> None:
    identifier = "default.test_upsert_with_nulls"
    _drop_table(catalog, identifier)

    schema = pa.schema(
        [
            ("foo", pa.string()),
            ("bar", pa.int32()),
            ("baz", pa.bool_()),
        ]
    )

    # create table with null value
    table = catalog.create_table(identifier, schema)
    data_with_null = pa.Table.from_pylist(
        [
            {"foo": "apple", "bar": None, "baz": False},
            {"foo": "banana", "bar": None, "baz": False},
        ],
        schema=schema,
    )
    table.append(data_with_null)
    assert table.scan().to_arrow()["bar"].is_null()

    # upsert table with non-null value
    data_without_null = pa.Table.from_pylist(
        [
            {"foo": "apple", "bar": 7, "baz": False},
        ],
        schema=schema,
    )
    upd = table.upsert(data_without_null, join_cols=["foo"])
    assert upd.rows_updated == 1
    assert upd.rows_inserted == 0
    assert table.scan().to_arrow() == pa.Table.from_pylist(
        [
            {"foo": "apple", "bar": 7, "baz": False},
            {"foo": "banana", "bar": None, "baz": False},
        ],
        schema=schema,
    )


def test_upsert_on_table_partitioned_by_transform(catalog: Catalog) -> None:
    """Upsert has to rewrite the matched file on a table partitioned by a non-identity transform.

    The manifest pruning in the overwrite builds its predicate from the partition records of
    the deleted files. Those records hold already-transformed values, so referencing the source
    column would send them through the transform twice, prune away the only relevant manifest
    and leave the replaced row behind as a duplicate.
    """
    identifier = "default.test_upsert_on_table_partitioned_by_transform"
    _drop_table(catalog, identifier)

    schema = Schema(
        NestedField(1, "k", StringType(), required=False),
        NestedField(2, "v", IntegerType(), required=False),
        NestedField(3, "ts", TimestampType(), required=False),
    )
    spec = PartitionSpec(PartitionField(source_id=3, field_id=1000, transform=DayTransform(), name="ts_day"))
    table = catalog.create_table(identifier, schema, partition_spec=spec)

    arrow_schema = schema_to_pyarrow(schema)
    # A timestamp whose day ordinal is far from the value it would be read as if the
    # DayTransform were applied a second time.
    ts = datetime(2026, 1, 6, 12)

    def rows(pairs: list[tuple[str, int]]) -> pa.Table:
        return pa.Table.from_pylist([{"k": k, "v": v, "ts": ts} for k, v in pairs], schema=arrow_schema)

    table.append(rows([("a", 1), ("b", 1)]))

    res = table.upsert(rows([("a", 2)]), join_cols=["k"])
    assert_upsert_result(res, expected_updated=1, expected_inserted=0)

    arrow = table.scan().to_arrow()
    assert sorted(zip(arrow["k"].to_pylist(), arrow["v"].to_pylist(), strict=True)) == [("a", 2), ("b", 1)]


def test_transaction(catalog: Catalog) -> None:
    """Test the upsert within a Transaction. Make sure that if something fails the entire Transaction is
    rolled back."""
    identifier = "default.test_merge_source_dups"
    _drop_table(catalog, identifier)

    ctx = SessionContext()

    table = gen_target_iceberg_table(1, 10, False, ctx, catalog, identifier)
    df_before_transaction = table.scan().to_arrow()

    source_df = gen_source_dataset(5, 15, False, True, ctx)

    with (
        pytest.raises(Exception, match=r"Duplicate rows found in source dataset based on the key columns. No upsert executed"),
        table.transaction() as tx,
    ):
        tx.delete(delete_filter=AlwaysTrue())
        tx.upsert(df=source_df, join_cols=["order_id"])

    df = table.scan().to_arrow()

    assert df_before_transaction == df


def test_transaction_multiple_upserts(catalog: Catalog) -> None:
    identifier = "default.test_multi_upsert"
    _drop_table(catalog, identifier)

    schema = Schema(
        NestedField(1, "id", IntegerType(), required=True),
        NestedField(2, "name", StringType(), required=True),
        identifier_field_ids=[1],
    )

    tbl = catalog.create_table(identifier, schema=schema)

    # Define exact schema: required int32 and required string
    arrow_schema = pa.schema(
        [
            pa.field("id", pa.int32(), nullable=False),
            pa.field("name", pa.string(), nullable=False),
        ]
    )

    tbl.append(pa.Table.from_pylist([{"id": 1, "name": "Alice"}], schema=arrow_schema))

    df = pa.Table.from_pylist([{"id": 2, "name": "Bob"}, {"id": 1, "name": "Alicia"}], schema=arrow_schema)

    with tbl.transaction() as txn:
        txn.delete(delete_filter="id = 1")
        txn.append(df)

        # This should read the uncommitted changes
        txn.upsert(df, join_cols=["id"])

    result = tbl.scan().to_arrow().to_pylist()
    assert sorted(result, key=lambda x: x["id"]) == [
        {"id": 1, "name": "Alicia"},
        {"id": 2, "name": "Bob"},
    ]


def test_stage_only_upsert(catalog: Catalog) -> None:
    identifier = "default.test_stage_only_dynamic_partition_overwrite_files"
    _drop_table(catalog, identifier)

    schema = Schema(
        NestedField(1, "city", StringType(), required=True),
        NestedField(2, "inhabitants", IntegerType(), required=True),
        # Mark City as the identifier field, also known as the primary-key
        identifier_field_ids=[1],
    )

    tbl = catalog.create_table(identifier, schema=schema)

    arrow_schema = pa.schema(
        [
            pa.field("city", pa.string(), nullable=False),
            pa.field("inhabitants", pa.int32(), nullable=False),
        ]
    )

    # Write some data
    df = pa.Table.from_pylist(
        [
            {"city": "Amsterdam", "inhabitants": 921402},
            {"city": "San Francisco", "inhabitants": 808988},
            {"city": "Drachten", "inhabitants": 45019},
            {"city": "Paris", "inhabitants": 2103000},
        ],
        schema=arrow_schema,
    )

    tbl.append(df.slice(0, 1))
    current_snapshot = tbl.metadata.current_snapshot_id
    assert current_snapshot is not None

    original_count = len(tbl.scan().to_arrow())
    assert original_count == 1

    # write to staging snapshot
    upd = tbl.upsert(df, branch=None)
    assert upd.rows_updated == 0
    assert upd.rows_inserted == 3

    assert current_snapshot == tbl.metadata.current_snapshot_id
    assert len(tbl.scan().to_arrow()) == original_count
    snapshots = tbl.snapshots()
    assert len(snapshots) == 2

    # Write to main ref
    tbl.append(df.slice(1, 1))
    # Main ref has changed
    assert current_snapshot != tbl.metadata.current_snapshot_id
    assert len(tbl.scan().to_arrow()) == 2
    snapshots = tbl.snapshots()
    assert len(snapshots) == 3

    sorted_snapshots = sorted(tbl.snapshots(), key=lambda s: s.timestamp_ms)
    operations = [snapshot.summary.operation.value if snapshot.summary else None for snapshot in sorted_snapshots]
    parent_snapshot_id = [snapshot.parent_snapshot_id for snapshot in sorted_snapshots]
    assert operations == ["append", "append", "append"]
    # both subsequent parent id should be the first snapshot id
    assert parent_snapshot_id == [None, current_snapshot, current_snapshot]


def test_upsert_snapshot_properties(catalog: Catalog) -> None:
    """Test that snapshot_properties are applied to snapshots created by upsert."""
    identifier = "default.test_upsert_snapshot_properties"
    _drop_table(catalog, identifier)

    schema = Schema(
        NestedField(1, "city", StringType(), required=True),
        NestedField(2, "population", IntegerType(), required=True),
        identifier_field_ids=[1],
    )

    tbl = catalog.create_table(identifier, schema=schema)
    arrow_schema = pa.schema(
        [
            pa.field("city", pa.string(), nullable=False),
            pa.field("population", pa.int32(), nullable=False),
        ]
    )

    # Initial data
    df = pa.Table.from_pylist(
        [{"city": "Amsterdam", "population": 921402}],
        schema=arrow_schema,
    )
    tbl.append(df)
    initial_snapshot_count = len(list(tbl.snapshots()))

    # Upsert with snapshot_properties (both update and insert)
    df = pa.Table.from_pylist(
        [
            {"city": "Amsterdam", "population": 950000},  # Update
            {"city": "Berlin", "population": 3432000},  # Insert
        ],
        schema=arrow_schema,
    )
    result = tbl.upsert(df, snapshot_properties={"test_prop": "test_value"})

    assert result.rows_updated == 1
    assert result.rows_inserted == 1

    # Verify properties are on the snapshots created by upsert
    snapshots = list(tbl.snapshots())
    # Upsert should have created additional snapshots (overwrite + append)
    assert len(snapshots) > initial_snapshot_count

    # Check that all new snapshots have the snapshot_properties
    for snapshot in snapshots[initial_snapshot_count:]:
        assert snapshot.summary is not None
        assert snapshot.summary.additional_properties.get("test_prop") == "test_value"


def test_get_rows_to_update_returns_changed_rows() -> None:
    source = pa.table({"pk": [1, 2, 3], "value": [10, 20, 30]})
    target = pa.table({"pk": [1, 2, 3], "value": [10, 21, 30]})

    assert get_rows_to_update(source, target, ["pk"]).to_pydict() == {"pk": [2], "value": [20]}


def test_get_rows_to_update_returns_a_row_once() -> None:
    source = pa.table({"pk": [1], "a": [1], "b": [2]})
    target = pa.table({"pk": [1], "a": [9], "b": [9]})

    assert get_rows_to_update(source, target, ["pk"]).to_pydict() == {"pk": [1], "a": [1], "b": [2]}


def test_get_rows_to_update_treats_nulls_as_equal() -> None:
    source = pa.table({"pk": [1, 2], "value": pa.array([None, 1], type=pa.int64())})
    target = pa.table({"pk": [1, 2], "value": pa.array([None, 2], type=pa.int64())})

    assert get_rows_to_update(source, target, ["pk"]).to_pydict() == {"pk": [2], "value": [1]}


def test_get_rows_to_update_compares_nested_values() -> None:
    source = pa.table({"pk": [1, 2], "value": pa.array([{"a": 1}, {"a": 2}])})
    target = pa.table({"pk": [1, 2], "value": pa.array([{"a": 1}, {"a": 3}])})

    assert get_rows_to_update(source, target, ["pk"]).to_pydict() == {"pk": [2], "value": [{"a": 2}]}


def test_get_rows_to_update_treats_nans_as_equal() -> None:
    source = pa.table({"pk": [1, 2], "value": pa.array([float("nan"), 1.0], type=pa.float64())})
    target = pa.table({"pk": [1, 2], "value": pa.array([float("nan"), 2.0], type=pa.float64())})

    assert get_rows_to_update(source, target, ["pk"]).to_pydict() == {"pk": [2], "value": [1.0]}


def test_get_rows_to_update_detects_nan_transitions() -> None:
    source = pa.table(
        {"pk": [1, 2, 3, 4, 5], "value": pa.array([1.0, float("nan"), float("nan"), None, float("nan")], type=pa.float64())}
    )
    target = pa.table(
        {"pk": [1, 2, 3, 4, 5], "value": pa.array([float("nan"), 2.0, float("nan"), float("nan"), None], type=pa.float64())}
    )

    result = get_rows_to_update(source, target, ["pk"])

    assert result.column("pk").to_pylist() == [1, 2, 4, 5]
    values = result.column("value").to_pylist()
    assert values[0] == 1.0
    assert isnan(values[1])
    assert values[2] is None
    assert isnan(values[3])


def test_upsert_unchanged_frame_with_nan_row(catalog: Catalog) -> None:
    identifier = "default.test_upsert_unchanged_frame_with_nan_row"
    _drop_table(catalog, identifier)

    arrow_schema = pa.schema([pa.field("id", pa.int32(), nullable=False), pa.field("value", pa.float64())])
    df = pa.Table.from_pylist(
        [{"id": 1, "value": 1.0}, {"id": 2, "value": None}, {"id": 3, "value": float("nan")}],
        schema=arrow_schema,
    )
    tbl = catalog.create_table(identifier, arrow_schema)
    tbl.append(df)
    assert len(list(tbl.snapshots())) == 1


def test_get_rows_to_update_with_difference_cols() -> None:
    source = pa.table({"pk": [1, 2, 3], "version": [1, 2, 1], "payload": ["new_a", "new_b", "same_c"]})
    target = pa.table({"pk": [1, 2, 3], "version": [1, 1, 1], "payload": ["old_a", "old_b", "same_c"]})

    # Row 1 changed only in payload (untracked), row 2 changed in version (tracked), row 3 unchanged
    result = get_rows_to_update(source, target, ["pk"], difference_cols=["version"])
    assert result.to_pydict() == {"pk": [2], "version": [2], "payload": ["new_b"]}

    # Multiple difference columns: row returned once even when multiple tracked columns change
    source_multi = pa.table({"pk": [1, 2], "a": [10, 2], "b": [20, 3], "c": ["x", "y"]})
    target_multi = pa.table({"pk": [1, 2], "a": [1, 2], "b": [2, 3], "c": ["old_x", "old_y"]})
    assert get_rows_to_update(source_multi, target_multi, ["pk"], difference_cols=["a", "b"]).to_pydict() == {
        "pk": [1],
        "a": [10],
        "b": [20],
        "c": ["x"],
    }

    # Projected target table containing only join_cols and difference_cols
    projected_target = target.select(["pk", "version"])
    assert get_rows_to_update(source, projected_target, ["pk"], difference_cols=["version"]).to_pydict() == {
        "pk": [2],
        "version": [2],
        "payload": ["new_b"],
    }

    # Duplicate entries and overlapping join columns are handled when a non-join column remains
    assert get_rows_to_update(source, target, ["pk"], difference_cols=["pk", "version", "version"]).to_pydict() == {
        "pk": [2],
        "version": [2],
        "payload": ["new_b"],
    }

    # Null and NaN transitions in difference_cols
    nan = float("nan")
    source_nulls = pa.table(
        {
            "pk": [1, 2, 3, 4, 5, 6],
            "metric": pa.array([None, 1.0, None, nan, nan, 2.0], type=pa.float64()),
            "payload": ["a", "b", "c", "d", "e", "f"],
        }
    )
    target_nulls = pa.table(
        {
            "pk": [1, 2, 3, 4, 5, 6],
            "metric": pa.array([None, None, 1.0, nan, 2.0, nan], type=pa.float64()),
            "payload": ["old_a", "old_b", "old_c", "old_d", "old_e", "old_f"],
        }
    )
    null_result = get_rows_to_update(source_nulls, target_nulls, ["pk"], difference_cols=["metric"])
    assert sorted(null_result.column("pk").to_pylist()) == [2, 3, 5, 6]


def test_get_rows_to_update_difference_cols_validation() -> None:
    source = pa.table({"pk": [1], "a": [1], "b": [2]})
    target = pa.table({"pk": [1], "a": [2], "b": [2]})

    for bad_cols, pattern in [
        ([], "Difference columns cannot be empty"),
        (["missing"], "Difference columns not found in source table"),
        (["pk"], "Difference columns must contain at least one non-join column"),
    ]:
        with pytest.raises(ValueError, match=pattern):
            get_rows_to_update(source, target, ["pk"], difference_cols=bad_cols)

    target_missing_b = target.select(["pk", "a"])
    with pytest.raises(ValueError, match="Difference columns not found in target table"):
        get_rows_to_update(source, target_missing_b, ["pk"], difference_cols=["b"])


def test_upsert_with_difference_cols(catalog: Catalog) -> None:
    identifier = "default.test_upsert_with_difference_cols"
    _drop_table(catalog, identifier)

    schema = Schema(
        NestedField(1, "id", IntegerType(), required=True),
        NestedField(2, "version", IntegerType(), required=True),
        NestedField(3, "payload", StringType(), required=True),
        identifier_field_ids=[1],
    )
    tbl = catalog.create_table(identifier, schema=schema)
    arrow_schema = schema_to_pyarrow(schema)

    # Valid upsert into empty target table inserts all rows
    initial = pa.Table.from_pylist(
        [
            {"id": 1, "version": 1, "payload": "v1_old"},
            {"id": 2, "version": 1, "payload": "unchanged_version"},
            {"id": 3, "version": 1, "payload": "same"},
        ],
        schema=arrow_schema,
    )
    init_res = tbl.upsert(initial, difference_cols=["version"])
    assert_upsert_result(init_res, expected_updated=0, expected_inserted=3)

    source = pa.Table.from_pylist(
        [
            {"id": 1, "version": 2, "payload": "v2_new"},  # tracked column changed -> full row updated
            {"id": 2, "version": 1, "payload": "ignored_change"},  # only untracked column changed -> skipped
            {"id": 3, "version": 1, "payload": "same"},  # unchanged -> skipped
            {"id": 4, "version": 1, "payload": "inserted"},  # new row -> inserted
        ],
        schema=arrow_schema,
    )

    res = tbl.upsert(source, difference_cols=["version"])
    assert_upsert_result(res, expected_updated=1, expected_inserted=1)

    rows = sorted(tbl.scan().to_arrow().to_pylist(), key=lambda r: r["id"])
    assert rows == [
        {"id": 1, "version": 2, "payload": "v2_new"},
        {"id": 2, "version": 1, "payload": "unchanged_version"},
        {"id": 3, "version": 1, "payload": "same"},
        {"id": 4, "version": 1, "payload": "inserted"},
    ]

    # Empty source table is a no-op and does not create a new snapshot
    snapshot_count = len(list(tbl.snapshots()))
    empty_res = tbl.upsert(source.slice(0, 0), difference_cols=["version"])
    assert_upsert_result(empty_res, expected_updated=0, expected_inserted=0)
    assert len(list(tbl.snapshots())) == snapshot_count

    # Duplicate and overlapping join columns in difference_cols work through Table.upsert
    tx_source = pa.Table.from_pylist(
        [
            {"id": 2, "version": 1, "payload": "still_ignored"},
            {"id": 3, "version": 2, "payload": "updated_via_tx"},
            {"id": 5, "version": 1, "payload": "not_inserted_when_false"},
        ],
        schema=arrow_schema,
    )
    with tbl.transaction() as tx:
        tx_res = tx.upsert(
            tx_source,
            when_not_matched_insert_all=False,
            difference_cols=["id", "version", "version"],
        )
    assert_upsert_result(tx_res, expected_updated=1, expected_inserted=0)

    # Insert-only upsert with difference_cols inserts new rows and does not update matched rows
    insert_only_res = tbl.upsert(
        pa.Table.from_pylist(
            [
                {"id": 1, "version": 99, "payload": "not_updated"},
                {"id": 5, "version": 1, "payload": "inserted_only"},
            ],
            schema=arrow_schema,
        ),
        when_matched_update_all=False,
        when_not_matched_insert_all=True,
        difference_cols=["version"],
    )
    assert_upsert_result(insert_only_res, expected_updated=0, expected_inserted=1)

    rows = sorted(tbl.scan().to_arrow().to_pylist(), key=lambda r: r["id"])
    assert rows == [
        {"id": 1, "version": 2, "payload": "v2_new"},
        {"id": 2, "version": 1, "payload": "unchanged_version"},
        {"id": 3, "version": 2, "payload": "updated_via_tx"},
        {"id": 4, "version": 1, "payload": "inserted"},
        {"id": 5, "version": 1, "payload": "inserted_only"},
    ]


def test_upsert_with_difference_cols_nested_struct(catalog: Catalog) -> None:
    identifier = "default.test_upsert_with_difference_cols_nested"
    _drop_table(catalog, identifier)

    schema = Schema(
        NestedField(1, "id", IntegerType(), required=True),
        NestedField(2, "version", IntegerType(), required=True),
        NestedField(
            3,
            "nested_type",
            StructType(
                NestedField(4, "sub1", StringType(), required=True),
                NestedField(5, "sub2", StringType(), required=True),
            ),
            required=False,
        ),
        identifier_field_ids=[1],
    )
    tbl = catalog.create_table(identifier, schema=schema)
    arrow_schema = schema_to_pyarrow(schema)

    tbl.append(
        pa.Table.from_pylist(
            [{"id": 1, "version": 1, "nested_type": {"sub1": "a", "sub2": "b"}}],
            schema=arrow_schema,
        )
    )
    snapshot_count = len(list(tbl.snapshots()))

    # Nested struct changes, but tracked version stays the same -> no update and no new snapshot
    unchanged_version = pa.Table.from_pylist(
        [{"id": 1, "version": 1, "nested_type": {"sub1": "changed", "sub2": "b"}}],
        schema=arrow_schema,
    )
    res = tbl.upsert(unchanged_version, join_cols=["id"], difference_cols=["version"])
    assert_upsert_result(res, expected_updated=0, expected_inserted=0)
    assert len(list(tbl.snapshots())) == snapshot_count

    # Version changes -> full row including nested struct is updated
    bumped_version = pa.Table.from_pylist(
        [{"id": 1, "version": 2, "nested_type": {"sub1": "changed", "sub2": "c"}}],
        schema=arrow_schema,
    )
    res = tbl.upsert(bumped_version, join_cols=["id"], difference_cols=["version"])
    assert_upsert_result(res, expected_updated=1, expected_inserted=0)
    assert tbl.scan().to_arrow().to_pylist() == [{"id": 1, "version": 2, "nested_type": {"sub1": "changed", "sub2": "c"}}]

    # Top-level struct column can also be passed directly in difference_cols
    changed_struct_only = pa.Table.from_pylist(
        [{"id": 1, "version": 2, "nested_type": {"sub1": "updated_struct", "sub2": "c"}}],
        schema=arrow_schema,
    )
    res = tbl.upsert(changed_struct_only, join_cols=["id"], difference_cols=["nested_type"])
    assert_upsert_result(res, expected_updated=1, expected_inserted=0)
    assert tbl.scan().to_arrow().to_pylist() == [{"id": 1, "version": 2, "nested_type": {"sub1": "updated_struct", "sub2": "c"}}]


def test_upsert_with_case_insensitive_difference_cols(catalog: Catalog) -> None:
    identifier = "default.test_upsert_with_case_insensitive_difference_cols"
    _drop_table(catalog, identifier)

    schema = pa.schema([("Id", pa.int64()), ("Version", pa.int64()), ("Payload", pa.string())])
    tbl = catalog.create_table(identifier, schema)
    tbl.append(
        pa.Table.from_pylist(
            [{"Id": 1, "Version": 1, "Payload": "a"}, {"Id": 2, "Version": 1, "Payload": "b"}],
            schema=schema,
        )
    )

    source = pa.Table.from_pylist(
        [{"Id": 1, "Version": 1, "Payload": "ignored"}, {"Id": 2, "Version": 2, "Payload": "updated"}],
        schema=schema,
    )
    result = tbl.upsert(source, join_cols=["id"], difference_cols=["version", "VERSION"], case_sensitive=False)
    assert_upsert_result(result, expected_updated=1, expected_inserted=0)
    assert sorted(tbl.scan().to_arrow().to_pylist(), key=lambda r: r["Id"]) == [
        {"Id": 1, "Version": 1, "Payload": "a"},
        {"Id": 2, "Version": 2, "Payload": "updated"},
    ]

    with pytest.raises(ValueError, match="Could not find field with name version"):
        tbl.upsert(source, join_cols=["Id"], difference_cols=["version"], case_sensitive=True)


def test_upsert_with_difference_cols_partitioned_and_evolved_schema(catalog: Catalog) -> None:
    identifier = "default.test_upsert_with_difference_cols_partitioned"
    _drop_table(catalog, identifier)

    schema = Schema(
        NestedField(1, "k", StringType(), required=False),
        NestedField(2, "version", IntegerType(), required=False),
        NestedField(3, "ts", TimestampType(), required=False),
    )
    spec = PartitionSpec(PartitionField(source_id=3, field_id=1000, transform=DayTransform(), name="ts_day"))
    tbl = catalog.create_table(identifier, schema, partition_spec=spec)

    ts = datetime(2026, 1, 6, 12)
    tbl.append(
        pa.Table.from_pylist(
            [{"k": "a", "version": 1, "ts": ts}, {"k": "b", "version": 1, "ts": ts}],
            schema=schema_to_pyarrow(schema),
        )
    )

    # Partition column ts is outside join_cols and difference_cols
    res = tbl.upsert(
        pa.Table.from_pylist(
            [{"k": "a", "version": 2, "ts": ts}, {"k": "b", "version": 1, "ts": datetime(2026, 1, 7, 12)}],
            schema=schema_to_pyarrow(schema),
        ),
        join_cols=["k"],
        difference_cols=["version"],
    )
    assert_upsert_result(res, expected_updated=1, expected_inserted=0)
    rows_after_first = sorted(tbl.scan().to_arrow().to_pylist(), key=lambda r: r["k"])
    assert rows_after_first == [{"k": "a", "version": 2, "ts": ts}, {"k": "b", "version": 1, "ts": ts}]

    # Schema evolution: add a nullable column and track changes on it
    with tbl.update_schema() as update:
        update.add_column("note", StringType())

    evolved_arrow_schema = schema_to_pyarrow(tbl.schema())
    res = tbl.upsert(
        pa.Table.from_pylist(
            [
                {"k": "a", "version": 99, "ts": ts, "note": None},  # None -> None in note -> skipped
                {"k": "b", "version": 1, "ts": ts, "note": "updated"},  # None -> "updated" -> updated
            ],
            schema=evolved_arrow_schema,
        ),
        join_cols=["k"],
        difference_cols=["note"],
    )
    assert_upsert_result(res, expected_updated=1, expected_inserted=0)

    rows = sorted(tbl.scan().to_arrow().to_pylist(), key=lambda r: r["k"])
    assert [(r["k"], r["version"], r["note"]) for r in rows] == [("a", 2, None), ("b", 1, "updated")]


def test_upsert_with_invalid_difference_cols(catalog: Catalog) -> None:
    identifier = "default.test_upsert_with_invalid_difference_cols"
    _drop_table(catalog, identifier)

    schema = Schema(
        NestedField(1, "id", IntegerType(), required=True),
        NestedField(2, "version", IntegerType(), required=True),
        NestedField(
            3,
            "nested_type",
            StructType(NestedField(4, "sub1", StringType(), required=True)),
            required=False,
        ),
        identifier_field_ids=[1],
    )
    tbl = catalog.create_table(identifier, schema=schema)
    df = pa.Table.from_pylist(
        [{"id": 1, "version": 1, "nested_type": {"sub1": "a"}}],
        schema=schema_to_pyarrow(schema),
    )

    # Validation fails fast even when the target table is empty
    for bad_cols, case_sensitive, pattern in [
        ([], True, "Difference columns cannot be empty"),
        (["nonexistent"], True, "Could not find field with name nonexistent"),
        (["nonexistent"], False, "Could not find field with name nonexistent"),
        (["nested_type.sub1"], True, "Difference column 'nested_type.sub1' must be a top-level column"),
        (["nested_type.sub1"], False, "Difference column 'nested_type.sub1' must be a top-level column"),
        (["id"], True, "Difference columns must contain at least one non-join column"),
        (["ID"], False, "Difference columns must contain at least one non-join column"),
    ]:
        with pytest.raises(ValueError, match=pattern):
            tbl.upsert(df, join_cols=["id"], difference_cols=bad_cols, case_sensitive=case_sensitive)

    # Disabling both update and insert still raises the no-options error first
    with pytest.raises(ValueError, match="no upsert options selected"):
        tbl.upsert(
            df,
            join_cols=["id"],
            when_matched_update_all=False,
            when_not_matched_insert_all=False,
            difference_cols=[],
        )
    res = tbl.upsert(df, join_cols=["id"])

    assert_upsert_result(res, 0, 0)
    assert len(list(tbl.snapshots())) == 1


def test_get_rows_to_update_with_difference_cols() -> None:
    source = pa.table({"pk": [1, 2, 3], "version": [1, 2, 1], "payload": ["new_a", "new_b", "same_c"]})
    target = pa.table({"pk": [1, 2, 3], "version": [1, 1, 1], "payload": ["old_a", "old_b", "same_c"]})

    # Row 1 changed only in payload (untracked), row 2 changed in version (tracked), row 3 unchanged
    result = get_rows_to_update(source, target, ["pk"], difference_cols=["version"])
    assert result.to_pydict() == {"pk": [2], "version": [2], "payload": ["new_b"]}

    # Multiple difference columns: row returned once even when multiple tracked columns change
    source_multi = pa.table({"pk": [1, 2], "a": [10, 2], "b": [20, 3], "c": ["x", "y"]})
    target_multi = pa.table({"pk": [1, 2], "a": [1, 2], "b": [2, 3], "c": ["old_x", "old_y"]})
    assert get_rows_to_update(source_multi, target_multi, ["pk"], difference_cols=["a", "b"]).to_pydict() == {
        "pk": [1],
        "a": [10],
        "b": [20],
        "c": ["x"],
    }

    # Projected target table containing only join_cols and difference_cols
    projected_target = target.select(["pk", "version"])
    assert get_rows_to_update(source, projected_target, ["pk"], difference_cols=["version"]).to_pydict() == {
        "pk": [2],
        "version": [2],
        "payload": ["new_b"],
    }

    # Duplicate entries and overlapping join columns are handled when a non-join column remains
    assert get_rows_to_update(source, target, ["pk"], difference_cols=["pk", "version", "version"]).to_pydict() == {
        "pk": [2],
        "version": [2],
        "payload": ["new_b"],
    }

    # Null and NaN transitions in difference_cols
    nan = float("nan")
    source_nulls = pa.table(
        {
            "pk": [1, 2, 3, 4, 5, 6],
            "metric": pa.array([None, 1.0, None, nan, nan, 2.0], type=pa.float64()),
            "payload": ["a", "b", "c", "d", "e", "f"],
        }
    )
    target_nulls = pa.table(
        {
            "pk": [1, 2, 3, 4, 5, 6],
            "metric": pa.array([None, None, 1.0, nan, 2.0, nan], type=pa.float64()),
            "payload": ["old_a", "old_b", "old_c", "old_d", "old_e", "old_f"],
        }
    )
    null_result = get_rows_to_update(source_nulls, target_nulls, ["pk"], difference_cols=["metric"])
    assert sorted(null_result.column("pk").to_pylist()) == [2, 3, 5, 6]


def test_get_rows_to_update_difference_cols_validation() -> None:
    source = pa.table({"pk": [1], "a": [1], "b": [2]})
    target = pa.table({"pk": [1], "a": [2], "b": [2]})

    for bad_cols, pattern in [
        ([], "Difference columns cannot be empty"),
        (["missing"], "Difference columns not found in source table"),
        (["pk"], "Difference columns must contain at least one non-join column"),
    ]:
        with pytest.raises(ValueError, match=pattern):
            get_rows_to_update(source, target, ["pk"], difference_cols=bad_cols)

    target_missing_b = target.select(["pk", "a"])
    with pytest.raises(ValueError, match="Difference columns not found in target table"):
        get_rows_to_update(source, target_missing_b, ["pk"], difference_cols=["b"])


def test_upsert_with_difference_cols(catalog: Catalog) -> None:
    identifier = "default.test_upsert_with_difference_cols"
    _drop_table(catalog, identifier)

    schema = Schema(
        NestedField(1, "id", IntegerType(), required=True),
        NestedField(2, "version", IntegerType(), required=True),
        NestedField(3, "payload", StringType(), required=True),
        identifier_field_ids=[1],
    )
    tbl = catalog.create_table(identifier, schema=schema)
    arrow_schema = schema_to_pyarrow(schema)

    # Valid upsert into empty target table inserts all rows
    initial = pa.Table.from_pylist(
        [
            {"id": 1, "version": 1, "payload": "v1_old"},
            {"id": 2, "version": 1, "payload": "unchanged_version"},
            {"id": 3, "version": 1, "payload": "same"},
        ],
        schema=arrow_schema,
    )
    init_res = tbl.upsert(initial, difference_cols=["version"])
    assert_upsert_result(init_res, expected_updated=0, expected_inserted=3)

    source = pa.Table.from_pylist(
        [
            {"id": 1, "version": 2, "payload": "v2_new"},  # tracked column changed -> full row updated
            {"id": 2, "version": 1, "payload": "ignored_change"},  # only untracked column changed -> skipped
            {"id": 3, "version": 1, "payload": "same"},  # unchanged -> skipped
            {"id": 4, "version": 1, "payload": "inserted"},  # new row -> inserted
        ],
        schema=arrow_schema,
    )

    res = tbl.upsert(source, difference_cols=["version"])
    assert_upsert_result(res, expected_updated=1, expected_inserted=1)

    rows = sorted(tbl.scan().to_arrow().to_pylist(), key=lambda r: r["id"])
    assert rows == [
        {"id": 1, "version": 2, "payload": "v2_new"},
        {"id": 2, "version": 1, "payload": "unchanged_version"},
        {"id": 3, "version": 1, "payload": "same"},
        {"id": 4, "version": 1, "payload": "inserted"},
    ]

    # Empty source table is a no-op and does not create a new snapshot
    snapshot_count = len(list(tbl.snapshots()))
    empty_res = tbl.upsert(source.slice(0, 0), difference_cols=["version"])
    assert_upsert_result(empty_res, expected_updated=0, expected_inserted=0)
    assert len(list(tbl.snapshots())) == snapshot_count

    # Duplicate and overlapping join columns in difference_cols work through Table.upsert
    tx_source = pa.Table.from_pylist(
        [
            {"id": 2, "version": 1, "payload": "still_ignored"},
            {"id": 3, "version": 2, "payload": "updated_via_tx"},
            {"id": 5, "version": 1, "payload": "not_inserted_when_false"},
        ],
        schema=arrow_schema,
    )
    with tbl.transaction() as tx:
        tx_res = tx.upsert(
            tx_source,
            when_not_matched_insert_all=False,
            difference_cols=["id", "version", "version"],
        )
    assert_upsert_result(tx_res, expected_updated=1, expected_inserted=0)

    # Insert-only upsert with difference_cols inserts new rows and does not update matched rows
    insert_only_res = tbl.upsert(
        pa.Table.from_pylist(
            [
                {"id": 1, "version": 99, "payload": "not_updated"},
                {"id": 5, "version": 1, "payload": "inserted_only"},
            ],
            schema=arrow_schema,
        ),
        when_matched_update_all=False,
        when_not_matched_insert_all=True,
        difference_cols=["version"],
    )
    assert_upsert_result(insert_only_res, expected_updated=0, expected_inserted=1)

    rows = sorted(tbl.scan().to_arrow().to_pylist(), key=lambda r: r["id"])
    assert rows == [
        {"id": 1, "version": 2, "payload": "v2_new"},
        {"id": 2, "version": 1, "payload": "unchanged_version"},
        {"id": 3, "version": 2, "payload": "updated_via_tx"},
        {"id": 4, "version": 1, "payload": "inserted"},
        {"id": 5, "version": 1, "payload": "inserted_only"},
    ]


def test_upsert_with_difference_cols_nested_struct(catalog: Catalog) -> None:
    identifier = "default.test_upsert_with_difference_cols_nested"
    _drop_table(catalog, identifier)

    schema = Schema(
        NestedField(1, "id", IntegerType(), required=True),
        NestedField(2, "version", IntegerType(), required=True),
        NestedField(
            3,
            "nested_type",
            StructType(
                NestedField(4, "sub1", StringType(), required=True),
                NestedField(5, "sub2", StringType(), required=True),
            ),
            required=False,
        ),
        identifier_field_ids=[1],
    )
    tbl = catalog.create_table(identifier, schema=schema)
    arrow_schema = schema_to_pyarrow(schema)

    tbl.append(
        pa.Table.from_pylist(
            [{"id": 1, "version": 1, "nested_type": {"sub1": "a", "sub2": "b"}}],
            schema=arrow_schema,
        )
    )
    snapshot_count = len(list(tbl.snapshots()))

    # Nested struct changes, but tracked version stays the same -> no update and no new snapshot
    unchanged_version = pa.Table.from_pylist(
        [{"id": 1, "version": 1, "nested_type": {"sub1": "changed", "sub2": "b"}}],
        schema=arrow_schema,
    )
    res = tbl.upsert(unchanged_version, join_cols=["id"], difference_cols=["version"])
    assert_upsert_result(res, expected_updated=0, expected_inserted=0)
    assert len(list(tbl.snapshots())) == snapshot_count

    # Version changes -> full row including nested struct is updated
    bumped_version = pa.Table.from_pylist(
        [{"id": 1, "version": 2, "nested_type": {"sub1": "changed", "sub2": "c"}}],
        schema=arrow_schema,
    )
    res = tbl.upsert(bumped_version, join_cols=["id"], difference_cols=["version"])
    assert_upsert_result(res, expected_updated=1, expected_inserted=0)
    assert tbl.scan().to_arrow().to_pylist() == [{"id": 1, "version": 2, "nested_type": {"sub1": "changed", "sub2": "c"}}]

    # Top-level struct column can also be passed directly in difference_cols
    changed_struct_only = pa.Table.from_pylist(
        [{"id": 1, "version": 2, "nested_type": {"sub1": "updated_struct", "sub2": "c"}}],
        schema=arrow_schema,
    )
    res = tbl.upsert(changed_struct_only, join_cols=["id"], difference_cols=["nested_type"])
    assert_upsert_result(res, expected_updated=1, expected_inserted=0)
    assert tbl.scan().to_arrow().to_pylist() == [{"id": 1, "version": 2, "nested_type": {"sub1": "updated_struct", "sub2": "c"}}]


def test_upsert_with_case_insensitive_difference_cols(catalog: Catalog) -> None:
    identifier = "default.test_upsert_with_case_insensitive_difference_cols"
    _drop_table(catalog, identifier)

    schema = pa.schema([("Id", pa.int64()), ("Version", pa.int64()), ("Payload", pa.string())])
    tbl = catalog.create_table(identifier, schema)
    tbl.append(
        pa.Table.from_pylist(
            [{"Id": 1, "Version": 1, "Payload": "a"}, {"Id": 2, "Version": 1, "Payload": "b"}],
            schema=schema,
        )
    )

    source = pa.Table.from_pylist(
        [{"Id": 1, "Version": 1, "Payload": "ignored"}, {"Id": 2, "Version": 2, "Payload": "updated"}],
        schema=schema,
    )
    result = tbl.upsert(source, join_cols=["id"], difference_cols=["version", "VERSION"], case_sensitive=False)
    assert_upsert_result(result, expected_updated=1, expected_inserted=0)
    assert sorted(tbl.scan().to_arrow().to_pylist(), key=lambda r: r["Id"]) == [
        {"Id": 1, "Version": 1, "Payload": "a"},
        {"Id": 2, "Version": 2, "Payload": "updated"},
    ]

    with pytest.raises(ValueError, match="Could not find field with name version"):
        tbl.upsert(source, join_cols=["Id"], difference_cols=["version"], case_sensitive=True)


def test_upsert_with_difference_cols_partitioned_and_evolved_schema(catalog: Catalog) -> None:
    identifier = "default.test_upsert_with_difference_cols_partitioned"
    _drop_table(catalog, identifier)

    schema = Schema(
        NestedField(1, "k", StringType(), required=False),
        NestedField(2, "version", IntegerType(), required=False),
        NestedField(3, "ts", TimestampType(), required=False),
    )
    spec = PartitionSpec(PartitionField(source_id=3, field_id=1000, transform=DayTransform(), name="ts_day"))
    tbl = catalog.create_table(identifier, schema, partition_spec=spec)

    ts = datetime(2026, 1, 6, 12)
    tbl.append(
        pa.Table.from_pylist(
            [{"k": "a", "version": 1, "ts": ts}, {"k": "b", "version": 1, "ts": ts}],
            schema=schema_to_pyarrow(schema),
        )
    )

    # Partition column ts is outside join_cols and difference_cols
    res = tbl.upsert(
        pa.Table.from_pylist(
            [{"k": "a", "version": 2, "ts": ts}, {"k": "b", "version": 1, "ts": datetime(2026, 1, 7, 12)}],
            schema=schema_to_pyarrow(schema),
        ),
        join_cols=["k"],
        difference_cols=["version"],
    )
    assert_upsert_result(res, expected_updated=1, expected_inserted=0)
    rows_after_first = sorted(tbl.scan().to_arrow().to_pylist(), key=lambda r: r["k"])
    assert rows_after_first == [{"k": "a", "version": 2, "ts": ts}, {"k": "b", "version": 1, "ts": ts}]

    # Schema evolution: add a nullable column and track changes on it
    with tbl.update_schema() as update:
        update.add_column("note", StringType())

    evolved_arrow_schema = schema_to_pyarrow(tbl.schema())
    res = tbl.upsert(
        pa.Table.from_pylist(
            [
                {"k": "a", "version": 99, "ts": ts, "note": None},  # None -> None in note -> skipped
                {"k": "b", "version": 1, "ts": ts, "note": "updated"},  # None -> "updated" -> updated
            ],
            schema=evolved_arrow_schema,
        ),
        join_cols=["k"],
        difference_cols=["note"],
    )
    assert_upsert_result(res, expected_updated=1, expected_inserted=0)

    rows = sorted(tbl.scan().to_arrow().to_pylist(), key=lambda r: r["k"])
    assert [(r["k"], r["version"], r["note"]) for r in rows] == [("a", 2, None), ("b", 1, "updated")]


def test_upsert_with_invalid_difference_cols(catalog: Catalog) -> None:
    identifier = "default.test_upsert_with_invalid_difference_cols"
    _drop_table(catalog, identifier)

    schema = Schema(
        NestedField(1, "id", IntegerType(), required=True),
        NestedField(2, "version", IntegerType(), required=True),
        NestedField(
            3,
            "nested_type",
            StructType(NestedField(4, "sub1", StringType(), required=True)),
            required=False,
        ),
        identifier_field_ids=[1],
    )
    tbl = catalog.create_table(identifier, schema=schema)
    df = pa.Table.from_pylist(
        [{"id": 1, "version": 1, "nested_type": {"sub1": "a"}}],
        schema=schema_to_pyarrow(schema),
    )

    # Validation fails fast even when the target table is empty
    for bad_cols, case_sensitive, pattern in [
        ([], True, "Difference columns cannot be empty"),
        (["nonexistent"], True, "Could not find field with name nonexistent"),
        (["nonexistent"], False, "Could not find field with name nonexistent"),
        (["nested_type.sub1"], True, "Difference column 'nested_type.sub1' must be a top-level column"),
        (["nested_type.sub1"], False, "Difference column 'nested_type.sub1' must be a top-level column"),
        (["id"], True, "Difference columns must contain at least one non-join column"),
        (["ID"], False, "Difference columns must contain at least one non-join column"),
    ]:
        with pytest.raises(ValueError, match=pattern):
            tbl.upsert(df, join_cols=["id"], difference_cols=bad_cols, case_sensitive=case_sensitive)

    # Disabling both update and insert still raises the no-options error first
    with pytest.raises(ValueError, match="no upsert options selected"):
        tbl.upsert(
            df,
            join_cols=["id"],
            when_matched_update_all=False,
            when_not_matched_insert_all=False,
            difference_cols=[],
        )
