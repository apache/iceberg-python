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
# pylint:disable=redefined-outer-name

import math
import time
import uuid
from datetime import datetime, timedelta
from pathlib import PosixPath
from typing import Any, cast
from urllib.parse import urlparse

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from hive_metastore.ThriftHiveMetastore import Client
from hive_metastore.ttypes import GetTableRequest, LockRequest, LockResponse, LockState, UnlockRequest
from hive_metastore.ttypes import Table as HiveTable
from pyarrow.fs import S3FileSystem
from pydantic_core import ValidationError
from pyspark.sql import SparkSession
from pytest_lazy_fixtures import lf

from pyiceberg.catalog import Catalog
from pyiceberg.catalog.hive import HiveCatalog, _HiveClient
from pyiceberg.exceptions import CommitFailedException, NoSuchTableError
from pyiceberg.expressions import (
    And,
    EqualTo,
    GreaterThanOrEqual,
    IsNaN,
    LessThan,
    NotEqualTo,
    NotNaN,
    NotNull,
)
from pyiceberg.io.pyarrow import (
    pyarrow_to_schema,
)
from pyiceberg.manifest import DataFileContent
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.table.snapshots import Operation
from pyiceberg.typedef import TableVersion
from pyiceberg.types import (
    BinaryType,
    BooleanType,
    GeographyType,
    GeometryType,
    IntegerType,
    LongType,
    NestedField,
    StringType,
    TimestampType,
)
from pyiceberg.utils.concurrent import ExecutorFactory

DEFAULT_PROPERTIES = {"write.parquet.compression-codec": "zstd"}


TABLE_NAME = ("default", "t1")


def _get_hive_table(open_client: Client) -> HiveTable:
    database_name, table_name = TABLE_NAME
    return open_client.get_table_req(GetTableRequest(dbName=database_name, tblName=table_name)).table


def create_table(catalog: Catalog) -> Table:
    try:
        catalog.drop_table(TABLE_NAME)
    except NoSuchTableError:
        pass  # Just to make sure that the table doesn't exist

    schema = Schema(
        NestedField(field_id=1, name="str", field_type=StringType(), required=False),
        NestedField(field_id=2, name="int", field_type=IntegerType(), required=True),
        NestedField(field_id=3, name="bool", field_type=BooleanType(), required=False),
        NestedField(field_id=4, name="datetime", field_type=TimestampType(), required=False),
    )

    return catalog.create_table(identifier=TABLE_NAME, schema=schema)


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_table_properties(catalog: Catalog) -> None:
    table = create_table(catalog)

    assert table.properties == DEFAULT_PROPERTIES

    with table.transaction() as transaction:
        transaction.set_properties(abc="🤪")
    assert table.properties == dict(abc="🤪", **DEFAULT_PROPERTIES)

    with table.transaction() as transaction:
        transaction.remove_properties("abc")
    assert table.properties == DEFAULT_PROPERTIES

    table = table.transaction().set_properties(abc="def").commit_transaction()
    assert table.properties == dict(abc="def", **DEFAULT_PROPERTIES)

    table = table.transaction().remove_properties("abc").commit_transaction()
    assert table.properties == DEFAULT_PROPERTIES

    table = table.transaction().set_properties(abc=123).commit_transaction()
    # properties are stored as strings in the iceberg spec
    assert table.properties == dict(abc="123", **DEFAULT_PROPERTIES)

    with pytest.raises(ValidationError) as exc_info:
        table.transaction().set_properties(property_name=None).commit_transaction()
    assert "None type is not a supported value in properties: property_name" in str(exc_info.value)


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive")])
def test_hive_properties(catalog: Catalog) -> None:
    table = create_table(catalog)
    table.transaction().set_properties({"abc": "def", "p1": "123"}).commit_transaction()

    hive_client: _HiveClient = _HiveClient(catalog.properties["uri"])

    with hive_client as open_client:
        hive_table = _get_hive_table(open_client)
        assert hive_table.parameters.get("abc") == "def"
        assert hive_table.parameters.get("p1") == "123"
        assert hive_table.parameters.get("not_exist_parameter") is None

    table.transaction().remove_properties("abc").commit_transaction()

    with hive_client as open_client:
        hive_table = _get_hive_table(open_client)
        assert hive_table.parameters.get("abc") is None


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive")])
def test_hive_preserves_hms_specific_properties(catalog: Catalog) -> None:
    """Test that HMS-specific table properties are preserved during table commits.

    This verifies that HMS-specific properties that are not managed by Iceberg
    are preserved during commits, rather than being lost.

    Regression test for: https://github.com/apache/iceberg-python/issues/2926
    """
    table = create_table(catalog)
    hive_client: _HiveClient = _HiveClient(catalog.properties["uri"])
    with hive_client as open_client:
        hive_table = _get_hive_table(open_client)
        # Add HMS-specific properties that aren't managed by Iceberg
        assert hive_table.parameters is not None
        hive_table.parameters["table_category"] = "production"
        assert hive_table.parameters is not None
        hive_table.parameters["data_owner"] = "data_team"
        open_client.alter_table(TABLE_NAME[0], TABLE_NAME[1], hive_table)

    with hive_client as open_client:
        hive_table = _get_hive_table(open_client)
        assert hive_table.parameters.get("table_category") == "production"
        assert hive_table.parameters.get("data_owner") == "data_team"

    table.transaction().set_properties({"iceberg_property": "new_value"}).commit_transaction()

    # Verify that HMS-specific properties are STILL present after commit
    with hive_client as open_client:
        hive_table = _get_hive_table(open_client)
        # HMS-specific properties should be preserved
        assert hive_table.parameters.get("table_category") == "production", (
            "HMS property 'table_category' was lost during commit!"
        )
        assert hive_table.parameters.get("data_owner") == "data_team", "HMS property 'data_owner' was lost during commit!"
        # Iceberg properties should also be present
        assert hive_table.parameters.get("iceberg_property") == "new_value"


@pytest.mark.integration
def test_iceberg_property_deletion_not_restored_from_old_hms_state(session_catalog_hive: Catalog) -> None:
    """Test that deleted Iceberg properties are truly removed and not restored from old HMS state.

    When a property is removed through Iceberg, it should be deleted from HMS and not
    come back from the old HMS state during merge operations.
    """
    table = create_table(session_catalog_hive)
    hive_client: _HiveClient = _HiveClient(session_catalog_hive.properties["uri"])

    # Set multiple Iceberg properties
    table.transaction().set_properties({"prop_to_keep": "keep_value", "prop_to_delete": "delete_me"}).commit_transaction()

    # Verify both properties exist
    with hive_client as open_client:
        hive_table = _get_hive_table(open_client)
        assert hive_table.parameters.get("prop_to_keep") == "keep_value"
        assert hive_table.parameters.get("prop_to_delete") == "delete_me"

    # Delete one property through Iceberg
    table.transaction().remove_properties("prop_to_delete").commit_transaction()

    # Verify property is deleted from HMS
    with hive_client as open_client:
        hive_table = _get_hive_table(open_client)
        assert hive_table.parameters.get("prop_to_keep") == "keep_value"
        assert hive_table.parameters.get("prop_to_delete") is None, "Deleted property should not exist in HMS!"

    # Perform another Iceberg commit
    table.transaction().set_properties({"new_prop": "new_value"}).commit_transaction()

    # Ensure deleted property doesn't come back from old state
    with hive_client as open_client:
        hive_table = _get_hive_table(open_client)
        assert hive_table.parameters.get("prop_to_keep") == "keep_value"
        assert hive_table.parameters.get("new_prop") == "new_value"
        assert hive_table.parameters.get("prop_to_delete") is None, "Deleted property should NOT be restored from old HMS state!"


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive")])
def test_iceberg_metadata_is_source_of_truth(catalog: Catalog) -> None:
    """Test that Iceberg metadata is the source of truth for all Iceberg-managed properties.

    If an external tool sets an HMS property with the same name as an Iceberg-managed
    property, Iceberg's value should win during commits.
    """
    table = create_table(catalog)
    hive_client: _HiveClient = _HiveClient(catalog.properties["uri"])

    # Set an Iceberg property
    table.transaction().set_properties({"my_prop": "iceberg_value"}).commit_transaction()

    # External tool modifies the same property in HMS
    with hive_client as open_client:
        hive_table = _get_hive_table(open_client)
        assert hive_table.parameters is not None
        hive_table.parameters["my_prop"] = "hms_value"  # Conflicting value
        open_client.alter_table(TABLE_NAME[0], TABLE_NAME[1], hive_table)

    # Verify HMS has the external value
    with hive_client as open_client:
        hive_table = _get_hive_table(open_client)
        assert hive_table.parameters.get("my_prop") == "hms_value"

    # Perform another Iceberg commit
    table.transaction().set_properties({"another_prop": "test"}).commit_transaction()

    # Iceberg's value should take precedence
    with hive_client as open_client:
        hive_table = _get_hive_table(open_client)
        assert hive_table.parameters.get("my_prop") == "iceberg_value", (
            "Iceberg property value should take precedence over conflicting HMS value!"
        )
        assert hive_table.parameters.get("another_prop") == "test"


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive")])
def test_hive_critical_properties_always_from_iceberg(catalog: Catalog) -> None:
    """Test that critical properties (EXTERNAL, table_type, metadata_location) always come from Iceberg.

    These properties should never be carried over from old HMS state.
    """
    table = create_table(catalog)
    hive_client: _HiveClient = _HiveClient(catalog.properties["uri"])

    # Get original metadata_location
    with hive_client as open_client:
        hive_table = _get_hive_table(open_client)
        original_metadata_location = hive_table.parameters.get("metadata_location")
        assert original_metadata_location is not None
        assert hive_table.parameters.get("EXTERNAL") == "TRUE"
        assert hive_table.parameters.get("table_type") == "ICEBERG"

    # Try to tamper with critical properties via HMS
    with hive_client as open_client:
        hive_table = _get_hive_table(open_client)
        assert hive_table.parameters is not None
        hive_table.parameters["EXTERNAL"] = "FALSE"  # Try to change
        open_client.alter_table(TABLE_NAME[0], TABLE_NAME[1], hive_table)

    # Perform Iceberg commit
    table.transaction().set_properties({"test_prop": "value"}).commit_transaction()

    # Critical properties should be restored by Iceberg
    with hive_client as open_client:
        hive_table = _get_hive_table(open_client)
        assert hive_table.parameters.get("EXTERNAL") == "TRUE", "EXTERNAL should always be TRUE from Iceberg!"
        assert hive_table.parameters.get("table_type") == "ICEBERG", "table_type should always be ICEBERG!"
        # metadata_location should be updated (new metadata file)
        new_metadata_location = hive_table.parameters.get("metadata_location")
        assert new_metadata_location != original_metadata_location, "metadata_location should be updated!"


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive")])
def test_hive_native_properties_cannot_be_deleted_via_iceberg(catalog: Catalog) -> None:
    """Test that HMS-native properties (set outside Iceberg) cannot be deleted via Iceberg.

    HMS-native properties are not visible to Iceberg, so remove_properties leaves them in place.
    However, if you first SET an HMS property via Iceberg (making it tracked in Iceberg metadata),
    it can then be deleted via Iceberg.
    """
    table = create_table(catalog)
    hive_client: _HiveClient = _HiveClient(catalog.properties["uri"])

    # Set an HMS-native property directly (not through Iceberg)
    with hive_client as open_client:
        hive_table = _get_hive_table(open_client)
        assert hive_table.parameters is not None
        hive_table.parameters["hms_native_prop"] = "native_value"
        open_client.alter_table(TABLE_NAME[0], TABLE_NAME[1], hive_table)

    # Verify the HMS-native property exists in HMS
    with hive_client as open_client:
        hive_table = _get_hive_table(open_client)
        assert hive_table.parameters.get("hms_native_prop") == "native_value"

    # Refresh the Iceberg table to get the latest state
    table.refresh()

    # Verify the HMS-native property is NOT visible in Iceberg
    assert "hms_native_prop" not in table.properties

    # Removing the HMS-native property via Iceberg leaves it in place,
    # because the property is not tracked in Iceberg metadata (not visible to Iceberg)
    table.transaction().remove_properties("hms_native_prop").commit_transaction()

    # HMS-native property should still exist (cannot be deleted via Iceberg)
    with hive_client as open_client:
        hive_table = _get_hive_table(open_client)
        assert hive_table.parameters.get("hms_native_prop") == "native_value", (
            "HMS-native property should still exist since Iceberg doesn't track it!"
        )

    # Now SET the same property via Iceberg (this makes it tracked in Iceberg metadata)
    table.transaction().set_properties({"hms_native_prop": "iceberg_value"}).commit_transaction()

    # Verify it's updated in both places
    with hive_client as open_client:
        hive_table = _get_hive_table(open_client)
        assert hive_table.parameters.get("hms_native_prop") == "iceberg_value"

    # Now we CAN delete it via Iceberg (because it's now tracked in Iceberg metadata)
    table.transaction().remove_properties("hms_native_prop").commit_transaction()

    # Property should be deleted from HMS
    with hive_client as open_client:
        hive_table = _get_hive_table(open_client)
        assert hive_table.parameters.get("hms_native_prop") is None, (
            "Property should be deletable after being SET via Iceberg (making it tracked)!"
        )


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_table_properties_dict(catalog: Catalog) -> None:
    table = create_table(catalog)

    assert table.properties == DEFAULT_PROPERTIES

    with table.transaction() as transaction:
        transaction.set_properties({"abc": "🤪"})
    assert table.properties == dict({"abc": "🤪"}, **DEFAULT_PROPERTIES)

    with table.transaction() as transaction:
        transaction.remove_properties("abc")
    assert table.properties == DEFAULT_PROPERTIES

    table = table.transaction().set_properties({"abc": "def"}).commit_transaction()
    assert table.properties == dict({"abc": "def"}, **DEFAULT_PROPERTIES)

    table = table.transaction().remove_properties("abc").commit_transaction()
    assert table.properties == DEFAULT_PROPERTIES

    table = table.transaction().set_properties({"abc": 123}).commit_transaction()
    # properties are stored as strings in the iceberg spec
    assert table.properties == dict({"abc": "123"}, **DEFAULT_PROPERTIES)

    with pytest.raises(ValidationError) as exc_info:
        table.transaction().set_properties({"property_name": None}).commit_transaction()
    assert "None type is not a supported value in properties: property_name" in str(exc_info.value)


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_table_properties_error(catalog: Catalog) -> None:
    table = create_table(catalog)
    properties = {"abc": "def"}
    with pytest.raises(ValueError) as e:
        table.transaction().set_properties(properties, abc="def").commit_transaction()
    assert "Cannot pass both properties and kwargs" in str(e.value)


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_pyarrow_nan(catalog: Catalog) -> None:
    table_test_null_nan = catalog.load_table("default.test_null_nan")
    arrow_table = table_test_null_nan.scan(row_filter=IsNaN("col_numeric"), selected_fields=("idx", "col_numeric")).to_arrow()
    assert len(arrow_table) == 1
    assert arrow_table["idx"][0].as_py() == 1
    assert math.isnan(arrow_table["col_numeric"][0].as_py())


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_pyarrow_nan_rewritten(catalog: Catalog) -> None:
    table_test_null_nan_rewritten = catalog.load_table("default.test_null_nan_rewritten")
    arrow_table = table_test_null_nan_rewritten.scan(
        row_filter=IsNaN("col_numeric"), selected_fields=("idx", "col_numeric")
    ).to_arrow()
    assert len(arrow_table) == 1
    assert arrow_table["idx"][0].as_py() == 1
    assert math.isnan(arrow_table["col_numeric"][0].as_py())


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
@pytest.mark.skip(reason="Fixing issues with NaN's: https://github.com/apache/arrow/issues/34162")
def test_pyarrow_not_nan_count(catalog: Catalog) -> None:
    table_test_null_nan = catalog.load_table("default.test_null_nan")
    not_nan = table_test_null_nan.scan(row_filter=NotNaN("col_numeric"), selected_fields=("idx",)).to_arrow()
    assert len(not_nan) == 2


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_pyarrow_batches_nan(catalog: Catalog) -> None:
    table_test_null_nan = catalog.load_table("default.test_null_nan")
    arrow_batch_reader = table_test_null_nan.scan(
        row_filter=IsNaN("col_numeric"), selected_fields=("idx", "col_numeric")
    ).to_arrow_batch_reader()
    assert isinstance(arrow_batch_reader, pa.RecordBatchReader)
    arrow_table = arrow_batch_reader.read_all()
    assert len(arrow_table) == 1
    assert arrow_table["idx"][0].as_py() == 1
    assert math.isnan(arrow_table["col_numeric"][0].as_py())


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_pyarrow_batches_nan_rewritten(catalog: Catalog) -> None:
    table_test_null_nan_rewritten = catalog.load_table("default.test_null_nan_rewritten")
    arrow_batch_reader = table_test_null_nan_rewritten.scan(
        row_filter=IsNaN("col_numeric"), selected_fields=("idx", "col_numeric")
    ).to_arrow_batch_reader()
    assert isinstance(arrow_batch_reader, pa.RecordBatchReader)
    arrow_table = arrow_batch_reader.read_all()
    assert len(arrow_table) == 1
    assert arrow_table["idx"][0].as_py() == 1
    assert math.isnan(arrow_table["col_numeric"][0].as_py())


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
@pytest.mark.skip(reason="Fixing issues with NaN's: https://github.com/apache/arrow/issues/34162")
def test_pyarrow_batches_not_nan_count(catalog: Catalog) -> None:
    table_test_null_nan = catalog.load_table("default.test_null_nan")
    arrow_batch_reader = table_test_null_nan.scan(
        row_filter=NotNaN("col_numeric"), selected_fields=("idx",)
    ).to_arrow_batch_reader()
    assert isinstance(arrow_batch_reader, pa.RecordBatchReader)
    arrow_table = arrow_batch_reader.read_all()
    assert len(arrow_table) == 2


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_duckdb_nan(catalog: Catalog) -> None:
    table_test_null_nan_rewritten = catalog.load_table("default.test_null_nan_rewritten")
    con = table_test_null_nan_rewritten.scan().to_duckdb("table_test_null_nan")
    result = con.query("SELECT idx, col_numeric FROM table_test_null_nan WHERE isnan(col_numeric)").limit(1).fetchall()
    assert result[0][0] == 1
    assert math.isnan(result[0][1])


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_pyarrow_limit(catalog: Catalog) -> None:
    table_test_limit = catalog.load_table("default.test_limit")
    limited_result = table_test_limit.scan(selected_fields=("idx",), limit=1).to_arrow()
    assert len(limited_result) == 1

    empty_result = table_test_limit.scan(selected_fields=("idx",), limit=0).to_arrow()
    assert len(empty_result) == 0

    full_result = table_test_limit.scan(selected_fields=("idx",), limit=999).to_arrow()
    assert len(full_result) == 10

    # test `to_arrow_batch_reader`
    limited_result = table_test_limit.scan(selected_fields=("idx",), limit=1).to_arrow_batch_reader().read_all()
    assert len(limited_result) == 1

    empty_result = table_test_limit.scan(selected_fields=("idx",), limit=0).to_arrow_batch_reader().read_all()
    assert len(empty_result) == 0

    full_result = table_test_limit.scan(selected_fields=("idx",), limit=999).to_arrow_batch_reader().read_all()
    assert len(full_result) == 10


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_pyarrow_limit_with_multiple_files(catalog: Catalog) -> None:
    table_name = "default.test_pyarrow_limit_with_multiple_files"
    try:
        catalog.drop_table(table_name)
    except NoSuchTableError:
        pass
    reference_table = catalog.load_table("default.test_limit")
    data = reference_table.scan().to_arrow()
    table_test_limit = catalog.create_table(table_name, schema=reference_table.schema())

    n_files = 2
    for _ in range(n_files):
        table_test_limit.append(data)
    assert len(table_test_limit.inspect.files()) == n_files

    # test with multiple files
    limited_result = table_test_limit.scan(selected_fields=("idx",), limit=1).to_arrow()
    assert len(limited_result) == 1

    empty_result = table_test_limit.scan(selected_fields=("idx",), limit=0).to_arrow()
    assert len(empty_result) == 0

    full_result = table_test_limit.scan(selected_fields=("idx",), limit=999).to_arrow()
    assert len(full_result) == 10 * n_files

    # test `to_arrow_batch_reader`
    limited_result = table_test_limit.scan(selected_fields=("idx",), limit=1).to_arrow_batch_reader().read_all()
    assert len(limited_result) == 1

    empty_result = table_test_limit.scan(selected_fields=("idx",), limit=0).to_arrow_batch_reader().read_all()
    assert len(empty_result) == 0

    full_result = table_test_limit.scan(selected_fields=("idx",), limit=999).to_arrow_batch_reader().read_all()
    assert len(full_result) == 10 * n_files


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_daft_nan(catalog: Catalog) -> None:
    table_test_null_nan_rewritten = catalog.load_table("default.test_null_nan_rewritten")
    df = table_test_null_nan_rewritten.to_daft()
    assert df.count_rows() == 3
    assert math.isnan(df.to_pydict()["col_numeric"][0])


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_daft_nan_rewritten(catalog: Catalog) -> None:
    table_test_null_nan_rewritten = catalog.load_table("default.test_null_nan_rewritten")
    df = table_test_null_nan_rewritten.to_daft()
    df = df.where(df["col_numeric"].is_nan())
    df = df.select("idx", "col_numeric")
    assert df.count_rows() == 1
    assert df.to_pydict()["idx"][0] == 1
    assert math.isnan(df.to_pydict()["col_numeric"][0])


@pytest.mark.skip(reason="Bodo should not monekeypatch PyArrowFileIO, https://github.com/apache/iceberg-python/issues/2400")
@pytest.mark.integration
@pytest.mark.filterwarnings("ignore")
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_bodo_nan(catalog: Catalog, monkeypatch: pytest.MonkeyPatch) -> None:
    # Avoid local Mac issues (see https://github.com/apache/iceberg-python/issues/2225)
    monkeypatch.setenv("BODO_DATAFRAME_LIBRARY_RUN_PARALLEL", "0")
    monkeypatch.setenv("FI_PROVIDER", "tcp")

    table_test_null_nan_rewritten = catalog.load_table("default.test_null_nan_rewritten")
    df = table_test_null_nan_rewritten.to_bodo()
    assert len(df) == 3
    assert math.isnan(df.col_numeric.iloc[0])


@pytest.mark.integration
@pytest.mark.filterwarnings("ignore")
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_ray_nan(catalog: Catalog, ray_session: Any) -> None:
    table_test_null_nan_rewritten = catalog.load_table("default.test_null_nan_rewritten")
    ray_dataset = table_test_null_nan_rewritten.scan().to_ray()
    assert ray_dataset.count() == 3
    assert math.isnan(ray_dataset.take()[0]["col_numeric"])


@pytest.mark.integration
@pytest.mark.filterwarnings("ignore")
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_ray_nan_rewritten(catalog: Catalog, ray_session: Any) -> None:
    table_test_null_nan_rewritten = catalog.load_table("default.test_null_nan_rewritten")
    ray_dataset = table_test_null_nan_rewritten.scan(
        row_filter=IsNaN("col_numeric"), selected_fields=("idx", "col_numeric")
    ).to_ray()
    assert ray_dataset.count() == 1
    assert ray_dataset.take()[0]["idx"] == 1
    assert math.isnan(ray_dataset.take()[0]["col_numeric"])


@pytest.mark.integration
@pytest.mark.filterwarnings("ignore")
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
@pytest.mark.skip(reason="Fixing issues with NaN's: https://github.com/apache/arrow/issues/34162")
def test_ray_not_nan_count(catalog: Catalog, ray_session: Any) -> None:
    table_test_null_nan_rewritten = catalog.load_table("default.test_null_nan_rewritten")
    ray_dataset = table_test_null_nan_rewritten.scan(row_filter=NotNaN("col_numeric"), selected_fields=("idx",)).to_ray()
    assert ray_dataset.count() == 2


@pytest.mark.integration
@pytest.mark.filterwarnings("ignore")
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_ray_all_types(catalog: Catalog, ray_session: Any) -> None:
    from pandas.testing import assert_frame_equal

    table_test_all_types = catalog.load_table("default.test_all_types")
    ray_dataset = table_test_all_types.scan().to_ray()
    pandas_dataframe = table_test_all_types.scan().to_pandas()
    assert ray_dataset.count() == pandas_dataframe.shape[0]
    assert_frame_equal(pandas_dataframe, ray_dataset.to_pandas(), check_dtype=False)


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_pyarrow_to_iceberg_all_types(catalog: Catalog) -> None:
    table_test_all_types = catalog.load_table("default.test_all_types")
    fs = S3FileSystem(
        endpoint_override=catalog.properties["s3.endpoint"],
        access_key=catalog.properties["s3.access-key-id"],
        secret_key=catalog.properties["s3.secret-access-key"],
    )
    data_file_paths = [task.file.file_path for task in table_test_all_types.scan().plan_files()]
    for data_file_path in data_file_paths:
        uri = urlparse(data_file_path)
        with fs.open_input_file(f"{uri.netloc}{uri.path}") as fout:
            parquet_schema = pq.read_schema(fout)
            stored_iceberg_schema = Schema.model_validate_json(parquet_schema.metadata.get(b"iceberg.schema"))
            converted_iceberg_schema = pyarrow_to_schema(parquet_schema)
            assert converted_iceberg_schema == stored_iceberg_schema


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
@pytest.mark.parametrize("format_version", [2, 3])
def test_pyarrow_deletes(catalog: Catalog, format_version: int) -> None:
    # number, letter
    #  (1, 'a'),
    #  (2, 'b'),
    #  (3, 'c'),
    #  (4, 'd'),
    #  (5, 'e'),
    #  (6, 'f'),
    #  (7, 'g'),
    #  (8, 'h'),
    #  (9, 'i'), <- deleted
    #  (10, 'j'),
    #  (11, 'k'),
    #  (12, 'l')
    test_positional_mor_deletes = catalog.load_table(f"default.test_positional_mor_deletes_v{format_version}")
    if format_version == 2:
        assert len(test_positional_mor_deletes.inspect.delete_files()) > 0, "Table should produce position delete files"
    arrow_table = test_positional_mor_deletes.scan().to_arrow()
    assert arrow_table["number"].to_pylist() == [1, 2, 3, 4, 5, 6, 7, 8, 10, 11, 12]

    # Checking the filter
    arrow_table = test_positional_mor_deletes.scan(
        row_filter=And(GreaterThanOrEqual("letter", "e"), LessThan("letter", "k"))
    ).to_arrow()
    assert arrow_table["number"].to_pylist() == [5, 6, 7, 8, 10]

    # Testing the combination of a filter and a limit
    arrow_table = test_positional_mor_deletes.scan(
        row_filter=And(GreaterThanOrEqual("letter", "e"), LessThan("letter", "k")), limit=1
    ).to_arrow()
    assert arrow_table["number"].to_pylist() == [5]

    # Testing the slicing of indices
    arrow_table = test_positional_mor_deletes.scan(limit=3).to_arrow()
    assert arrow_table["number"].to_pylist() == [1, 2, 3]


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
@pytest.mark.parametrize("format_version", [2, 3])
def test_pyarrow_deletes_double(catalog: Catalog, format_version: int) -> None:
    # number, letter
    #  (1, 'a'),
    #  (2, 'b'),
    #  (3, 'c'),
    #  (4, 'd'),
    #  (5, 'e'),
    #  (6, 'f'), <- second delete
    #  (7, 'g'),
    #  (8, 'h'),
    #  (9, 'i'), <- first delete
    #  (10, 'j'),
    #  (11, 'k'),
    #  (12, 'l')
    test_positional_mor_double_deletes = catalog.load_table(f"default.test_positional_mor_double_deletes_v{format_version}")
    if format_version == 2:
        assert len(test_positional_mor_double_deletes.inspect.delete_files()) > 0, "Table should produce position delete files"
    arrow_table = test_positional_mor_double_deletes.scan().to_arrow()
    assert arrow_table["number"].to_pylist() == [1, 2, 3, 4, 5, 7, 8, 10, 11, 12]

    # Checking the filter
    arrow_table = test_positional_mor_double_deletes.scan(
        row_filter=And(GreaterThanOrEqual("letter", "e"), LessThan("letter", "k"))
    ).to_arrow()
    assert arrow_table["number"].to_pylist() == [5, 7, 8, 10]

    # Testing the combination of a filter and a limit
    arrow_table = test_positional_mor_double_deletes.scan(
        row_filter=And(GreaterThanOrEqual("letter", "e"), LessThan("letter", "k")), limit=1
    ).to_arrow()
    assert arrow_table["number"].to_pylist() == [5]

    # Testing the slicing of indices
    arrow_table = test_positional_mor_double_deletes.scan(limit=8).to_arrow()
    assert arrow_table["number"].to_pylist() == [1, 2, 3, 4, 5, 7, 8, 10]


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
@pytest.mark.parametrize("format_version", [2, 3])
def test_pyarrow_batches_deletes(catalog: Catalog, format_version: int) -> None:
    # number, letter
    #  (1, 'a'),
    #  (2, 'b'),
    #  (3, 'c'),
    #  (4, 'd'),
    #  (5, 'e'),
    #  (6, 'f'),
    #  (7, 'g'),
    #  (8, 'h'),
    #  (9, 'i'), <- deleted
    #  (10, 'j'),
    #  (11, 'k'),
    #  (12, 'l')
    test_positional_mor_deletes = catalog.load_table(f"default.test_positional_mor_deletes_v{format_version}")
    if format_version == 2:
        assert len(test_positional_mor_deletes.inspect.delete_files()) > 0, "Table should produce position delete files"
    arrow_table = test_positional_mor_deletes.scan().to_arrow_batch_reader().read_all()
    assert arrow_table["number"].to_pylist() == [1, 2, 3, 4, 5, 6, 7, 8, 10, 11, 12]

    # Checking the filter
    arrow_table = (
        test_positional_mor_deletes.scan(row_filter=And(GreaterThanOrEqual("letter", "e"), LessThan("letter", "k")))
        .to_arrow_batch_reader()
        .read_all()
    )
    assert arrow_table["number"].to_pylist() == [5, 6, 7, 8, 10]

    # Testing the combination of a filter and a limit
    arrow_table = (
        test_positional_mor_deletes.scan(row_filter=And(GreaterThanOrEqual("letter", "e"), LessThan("letter", "k")), limit=1)
        .to_arrow_batch_reader()
        .read_all()
    )
    assert arrow_table["number"].to_pylist() == [5]

    # Testing the slicing of indices
    arrow_table = test_positional_mor_deletes.scan(limit=3).to_arrow_batch_reader().read_all()
    assert arrow_table["number"].to_pylist() == [1, 2, 3]


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
@pytest.mark.parametrize("format_version", [2, 3])
def test_pyarrow_batches_deletes_double(catalog: Catalog, format_version: int) -> None:
    # number, letter
    #  (1, 'a'),
    #  (2, 'b'),
    #  (3, 'c'),
    #  (4, 'd'),
    #  (5, 'e'),
    #  (6, 'f'), <- second delete
    #  (7, 'g'),
    #  (8, 'h'),
    #  (9, 'i'), <- first delete
    #  (10, 'j'),
    #  (11, 'k'),
    #  (12, 'l')
    test_positional_mor_double_deletes = catalog.load_table(f"default.test_positional_mor_double_deletes_v{format_version}")
    if format_version == 2:
        assert len(test_positional_mor_double_deletes.inspect.delete_files()) > 0, "Table should produce position delete files"
    arrow_table = test_positional_mor_double_deletes.scan().to_arrow_batch_reader().read_all()
    assert arrow_table["number"].to_pylist() == [1, 2, 3, 4, 5, 7, 8, 10, 11, 12]

    # Checking the filter
    arrow_table = (
        test_positional_mor_double_deletes.scan(row_filter=And(GreaterThanOrEqual("letter", "e"), LessThan("letter", "k")))
        .to_arrow_batch_reader()
        .read_all()
    )
    assert arrow_table["number"].to_pylist() == [5, 7, 8, 10]

    # Testing the combination of a filter and a limit
    arrow_table = (
        test_positional_mor_double_deletes.scan(
            row_filter=And(GreaterThanOrEqual("letter", "e"), LessThan("letter", "k")), limit=1
        )
        .to_arrow_batch_reader()
        .read_all()
    )
    assert arrow_table["number"].to_pylist() == [5]

    # Testing the slicing of indices
    arrow_table = test_positional_mor_double_deletes.scan(limit=8).to_arrow_batch_reader().read_all()
    assert arrow_table["number"].to_pylist() == [1, 2, 3, 4, 5, 7, 8, 10]


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_partitioned_tables(catalog: Catalog) -> None:
    for table_name, predicate in [
        ("test_partitioned_by_identity", "ts >= '2023-03-05T00:00:00+00:00'"),
        ("test_partitioned_by_years", "dt >= '2023-03-05'"),
        ("test_partitioned_by_months", "dt >= '2023-03-05'"),
        ("test_partitioned_by_days", "ts >= '2023-03-05T00:00:00+00:00'"),
        ("test_partitioned_by_hours", "ts >= '2023-03-05T00:00:00+00:00'"),
        ("test_partitioned_by_truncate", "letter >= 'e'"),
        ("test_partitioned_by_bucket", "number >= '5'"),
    ]:
        table = catalog.load_table(f"default.{table_name}")
        arrow_table = table.scan(selected_fields=("number",), row_filter=predicate).to_arrow()
        assert set(arrow_table["number"].to_pylist()) == {5, 6, 7, 8, 9, 10, 11, 12}, f"Table {table_name}, predicate {predicate}"


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_unpartitioned_uuid_table(catalog: Catalog) -> None:
    unpartitioned_uuid = catalog.load_table("default.test_uuid_and_fixed_unpartitioned")
    arrow_table_eq = unpartitioned_uuid.scan(row_filter="uuid_col == '102cb62f-e6f8-4eb0-9973-d9b012ff0967'").to_arrow()
    assert arrow_table_eq["uuid_col"].to_pylist() == [uuid.UUID("102cb62f-e6f8-4eb0-9973-d9b012ff0967")]

    arrow_table_neq = unpartitioned_uuid.scan(
        row_filter="uuid_col != '102cb62f-e6f8-4eb0-9973-d9b012ff0967' and uuid_col != '639cccce-c9d2-494a-a78c-278ab234f024'"
    ).to_arrow()
    assert arrow_table_neq["uuid_col"].to_pylist() == [
        uuid.UUID("ec33e4b2-a834-4cc3-8c4a-a1d3bfc2f226"),
        uuid.UUID("c1b0d8e0-0b0e-4b1e-9b0a-0e0b0d0c0a0b"),
        uuid.UUID("923dae77-83d6-47cd-b4b0-d383e64ee57e"),
    ]


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_unpartitioned_fixed_table(catalog: Catalog) -> None:
    fixed_table = catalog.load_table("default.test_uuid_and_fixed_unpartitioned")
    arrow_table_eq = fixed_table.scan(row_filter=EqualTo("fixed_col", b"1234567890123456789012345")).to_arrow()
    assert arrow_table_eq["fixed_col"].to_pylist() == [b"1234567890123456789012345"]

    arrow_table_neq = fixed_table.scan(
        row_filter=And(
            NotEqualTo("fixed_col", b"1234567890123456789012345"), NotEqualTo("uuid_col", "c1b0d8e0-0b0e-4b1e-9b0a-0e0b0d0c0a0b")
        )
    ).to_arrow()
    assert arrow_table_neq["fixed_col"].to_pylist() == [
        b"1231231231231231231231231",
        b"12345678901234567ass12345",
        b"qweeqwwqq1231231231231111",
    ]


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
@pytest.mark.parametrize("format_version", [2, 3])
def test_scan_tag(catalog: Catalog, format_version: int) -> None:
    test_positional_mor_deletes = catalog.load_table(f"default.test_positional_mor_deletes_v{format_version}")
    arrow_table = test_positional_mor_deletes.scan().use_ref("tag_12").to_arrow()
    assert arrow_table["number"].to_pylist() == [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
@pytest.mark.parametrize("format_version", [2, 3])
def test_scan_branch(catalog: Catalog, format_version: int) -> None:
    test_positional_mor_deletes = catalog.load_table(f"default.test_positional_mor_deletes_v{format_version}")
    arrow_table = test_positional_mor_deletes.scan().use_ref("without_5").to_arrow()
    assert arrow_table["number"].to_pylist() == [1, 2, 3, 4, 6, 7, 8, 9, 10, 11, 12]


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_filter_on_new_column(catalog: Catalog) -> None:
    test_table_add_column = catalog.load_table("default.test_table_add_column")
    arrow_table = test_table_add_column.scan(row_filter="b == '2'").to_arrow()
    assert arrow_table["b"].to_pylist() == ["2"]

    arrow_table = test_table_add_column.scan(row_filter="b is not null").to_arrow()
    assert arrow_table["b"].to_pylist() == ["2"]

    arrow_table = test_table_add_column.scan(row_filter="b is null").to_arrow()
    assert arrow_table["b"].to_pylist() == [None]


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_filter_case_sensitive_by_default(catalog: Catalog) -> None:
    test_table_add_column = catalog.load_table("default.test_table_add_column")
    arrow_table = test_table_add_column.scan().to_arrow()
    assert "2" in arrow_table["b"].to_pylist()

    arrow_table = test_table_add_column.scan(row_filter="b == '2'").to_arrow()
    assert arrow_table["b"].to_pylist() == ["2"]

    with pytest.raises(ValueError) as e:
        _ = test_table_add_column.scan(row_filter="B == '2'").to_arrow()
    assert "Could not find field with name B" in str(e.value)


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_filter_case_sensitive(catalog: Catalog) -> None:
    test_table_add_column = catalog.load_table("default.test_table_add_column")
    arrow_table = test_table_add_column.scan().to_arrow()
    assert "2" in arrow_table["b"].to_pylist()

    arrow_table = test_table_add_column.scan(row_filter="b == '2'", case_sensitive=True).to_arrow()
    assert arrow_table["b"].to_pylist() == ["2"]

    with pytest.raises(ValueError) as e:
        _ = test_table_add_column.scan(row_filter="B == '2'", case_sensitive=True).to_arrow()
    assert "Could not find field with name B" in str(e.value)


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_filter_case_insensitive(catalog: Catalog) -> None:
    test_table_add_column = catalog.load_table("default.test_table_add_column")
    arrow_table = test_table_add_column.scan().to_arrow()
    assert "2" in arrow_table["b"].to_pylist()

    arrow_table = test_table_add_column.scan(row_filter="b == '2'", case_sensitive=False).to_arrow()
    assert arrow_table["b"].to_pylist() == ["2"]

    arrow_table = test_table_add_column.scan(row_filter="B == '2'", case_sensitive=False).to_arrow()
    assert arrow_table["b"].to_pylist() == ["2"]


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_filters_on_top_level_struct(catalog: Catalog) -> None:
    test_empty_struct = catalog.load_table("default.test_table_empty_list_and_map")

    arrow_table = test_empty_struct.scan().to_arrow()
    assert None in arrow_table["col_struct"].to_pylist()

    arrow_table = test_empty_struct.scan(row_filter=NotNull("col_struct")).to_arrow()
    assert arrow_table["col_struct"].to_pylist() == [{"test": 1}]

    arrow_table = test_empty_struct.scan(row_filter="col_struct is not null", case_sensitive=False).to_arrow()
    assert arrow_table["col_struct"].to_pylist() == [{"test": 1}]

    arrow_table = test_empty_struct.scan(row_filter="COL_STRUCT is null", case_sensitive=False).to_arrow()
    assert arrow_table["col_struct"].to_pylist() == [None]


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_upgrade_table_version(catalog: Catalog) -> None:
    table_test_table_version = catalog.load_table("default.test_table_version")

    assert table_test_table_version.format_version == 1

    with table_test_table_version.transaction() as transaction:
        transaction.upgrade_table_version(format_version=1)

    assert table_test_table_version.format_version == 1

    with table_test_table_version.transaction() as transaction:
        transaction.upgrade_table_version(format_version=2)

    assert table_test_table_version.format_version == 2

    with pytest.raises(ValueError) as e:  # type: ignore
        with table_test_table_version.transaction() as transaction:
            transaction.upgrade_table_version(format_version=1)
    assert "Cannot downgrade v2 table to v1" in str(e.value)

    with table_test_table_version.transaction() as transaction:
        transaction.upgrade_table_version(format_version=3)

    assert table_test_table_version.format_version == 3
    assert table_test_table_version.metadata.next_row_id == 0

    # the upgraded metadata must persist and reload from the catalog
    reloaded = catalog.load_table("default.test_table_version")
    assert reloaded.format_version == 3
    assert reloaded.metadata.next_row_id == 0

    with pytest.raises(ValueError) as e:
        with table_test_table_version.transaction() as transaction:
            transaction.upgrade_table_version(format_version=cast(TableVersion, 4))
    assert "Unsupported table format version: 4" in str(e.value)


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog")])
def test_upgrade_table_with_data_to_v3(catalog: Catalog, spark: SparkSession) -> None:
    identifier = "default.test_upgrade_table_with_data_to_v3"
    spark.sql(f"DROP TABLE IF EXISTS {identifier}")
    spark.sql(f"CREATE TABLE {identifier} (id int, data string) USING ICEBERG TBLPROPERTIES ('format-version'='2')")
    spark.sql(f"INSERT INTO {identifier} VALUES (1, 'a'), (2, 'b'), (3, 'c')")
    expected = sorted(tuple(row) for row in spark.table(identifier).collect())

    with catalog.load_table(identifier).transaction() as transaction:
        transaction.upgrade_table_version(format_version=3)

    table = catalog.load_table(identifier)
    assert table.format_version == 3
    assert sorted((row["id"], row["data"]) for row in table.scan().to_arrow().to_pylist()) == expected

    spark.sql(f"REFRESH TABLE {identifier}")
    properties = {row.key: row.value for row in spark.sql(f"SHOW TBLPROPERTIES {identifier}").collect()}
    assert properties["format-version"] == "3"
    assert sorted(tuple(row) for row in spark.table(identifier).collect()) == expected


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_sanitize_character(catalog: Catalog) -> None:
    table_test_table_sanitized_character = catalog.load_table("default.test_table_sanitized_character")
    arrow_table = table_test_table_sanitized_character.scan().to_arrow()
    assert len(arrow_table.schema.names) == 1
    assert len(table_test_table_sanitized_character.schema().fields) == 1
    assert arrow_table.schema.names[0] == table_test_table_sanitized_character.schema().fields[0].name


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_null_list_and_map(catalog: Catalog) -> None:
    table_test_empty_list_and_map = catalog.load_table("default.test_table_empty_list_and_map")
    arrow_table = table_test_empty_list_and_map.scan().to_arrow()
    assert arrow_table["col_list"].to_pylist() == [None, []]
    assert arrow_table["col_map"].to_pylist() == [None, []]
    assert arrow_table["col_list_with_struct"].to_pylist() == [None, [{"test": 1}]]


@pytest.mark.integration
def test_hive_locking(session_catalog_hive: HiveCatalog) -> None:
    table = create_table(session_catalog_hive)

    database_name: str
    table_name: str
    database_name, table_name = table.name()

    hive_client: _HiveClient = _HiveClient(session_catalog_hive.properties["uri"])
    blocking_lock_request: LockRequest = session_catalog_hive._create_lock_request(database_name, table_name)

    with hive_client as open_client:
        # Force a lock on the test table
        lock: LockResponse = open_client.lock(blocking_lock_request)
        assert lock.state == LockState.ACQUIRED
        try:
            with pytest.raises(CommitFailedException, match=r"(Failed to acquire lock for).*"):
                table.transaction().set_properties(lock="fail").commit_transaction()
        finally:
            open_client.unlock(UnlockRequest(lock.lockid))


@pytest.mark.integration
def test_hive_locking_with_retry(session_catalog_hive: HiveCatalog) -> None:
    table = create_table(session_catalog_hive)
    database_name: str
    table_name: str
    database_name, table_name = table.name()
    session_catalog_hive._lock_check_min_wait_time = 0.1
    session_catalog_hive._lock_check_max_wait_time = 0.5
    session_catalog_hive._lock_check_retries = 5

    hive_client: _HiveClient = _HiveClient(session_catalog_hive.properties["uri"])

    executor = ExecutorFactory.get_or_create()

    with hive_client as open_client:

        def another_task() -> None:
            lock: LockResponse = open_client.lock(session_catalog_hive._create_lock_request(database_name, table_name))
            time.sleep(1)
            open_client.unlock(UnlockRequest(lock.lockid))

        # test transaction commit with concurrent locking
        executor.submit(another_task)
        time.sleep(0.5)

        table.transaction().set_properties(lock="xxx").commit_transaction()
        assert table.properties.get("lock") == "xxx"


@pytest.mark.integration
def test_configure_row_group_batch_size(session_catalog: Catalog) -> None:
    from pyiceberg.table import TableProperties

    table_name = "default.test_small_row_groups"
    try:
        session_catalog.drop_table(table_name)
    except NoSuchTableError:
        pass  # Just to make sure that the table doesn't exist

    tbl = session_catalog.create_table(
        table_name,
        Schema(
            NestedField(1, "number", LongType()),
        ),
        properties={TableProperties.PARQUET_ROW_GROUP_LIMIT: "1"},
    )

    # Write 10 row groups, that should end up as 10 batches
    entries = 10
    tbl.append(
        pa.Table.from_pylist(
            [
                {
                    "number": number,
                }
                for number in range(entries)
            ],
        )
    )

    batches = list(tbl.scan().to_arrow_batch_reader())
    assert len(batches) == entries


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_table_scan_keep_types(catalog: Catalog) -> None:
    expected_schema = pa.schema(
        [
            pa.field("string", pa.string()),
            pa.field("string-to-binary", pa.large_binary()),
            pa.field("binary", pa.binary()),
            pa.field("list", pa.list_(pa.large_string())),
        ]
    )

    identifier = "default.test_table_scan_default_to_large_types"
    arrow_table = pa.Table.from_arrays(
        [
            pa.array(["a", "b", "c"]),
            pa.array(["a", "b", "c"]),
            pa.array([b"a", b"b", b"c"]),
            pa.array([["a", "b"], ["c", "d"], ["e", "f"]]),
        ],
        schema=expected_schema,
    )

    try:
        catalog.drop_table(identifier)
    except NoSuchTableError:
        pass

    tbl = catalog.create_table(
        identifier,
        schema=arrow_table.schema,
    )

    tbl.append(arrow_table)

    with tbl.update_schema(allow_incompatible_changes=True) as update_schema:
        update_schema.update_column("string-to-binary", BinaryType())

    result_table = tbl.scan().to_arrow()
    assert result_table.schema.equals(expected_schema)


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_empty_scan_ordered_str(catalog: Catalog) -> None:
    table_empty_scan_ordered_str = catalog.load_table("default.test_empty_scan_ordered_str")
    arrow_table = table_empty_scan_ordered_str.scan(EqualTo("id", "b")).to_arrow()
    assert len(arrow_table) == 0


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_table_scan_empty_table(catalog: Catalog) -> None:
    identifier = "default.test_table_scan_empty_table"
    arrow_table = pa.Table.from_arrays(
        [
            pa.array([]),
        ],
        schema=pa.schema([pa.field("colA", pa.string())]),
    )

    try:
        catalog.drop_table(identifier)
    except NoSuchTableError:
        pass

    tbl = catalog.create_table(
        identifier,
        schema=arrow_table.schema,
    )

    tbl.append(arrow_table)

    result_table = tbl.scan().to_arrow()

    assert len(result_table) == 0


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_read_from_s3_and_local_fs(catalog: Catalog, tmp_path: PosixPath) -> None:
    identifier = "default.test_read_from_s3_and_local_fs"
    schema = pa.schema([pa.field("colA", pa.string())])
    arrow_table = pa.Table.from_arrays([pa.array(["one"])], schema=schema)

    tmp_dir = tmp_path / "data"
    tmp_dir.mkdir()
    local_file = tmp_dir / "local_file.parquet"

    try:
        catalog.drop_table(identifier)
    except NoSuchTableError:
        pass
    tbl = catalog.create_table(identifier, schema=schema)

    # Append table to s3 endpoint
    tbl.append(arrow_table)

    # Append a local file
    pq.write_table(arrow_table, local_file)
    tbl.add_files([str(local_file)])

    result_table = tbl.scan().to_arrow()
    assert result_table["colA"].to_pylist() == ["one", "one"]


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_scan_with_datetime(catalog: Catalog) -> None:
    table = create_table(catalog)

    yesterday = datetime.now() - timedelta(days=1)
    table.append(
        pa.Table.from_pylist(
            [
                {
                    "str": "foo",
                    "int": 1,
                    "bool": True,
                    "datetime": yesterday,
                }
            ],
            schema=table.schema().as_arrow(),
        ),
    )

    df = table.scan(row_filter=GreaterThanOrEqual("datetime", yesterday)).to_pandas()
    assert len(df) == 1

    df = table.scan(row_filter=LessThan("datetime", yesterday)).to_pandas()
    assert len(df) == 0


@pytest.mark.integration
# TODO: For Hive we require writing V3
# @pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
@pytest.mark.parametrize("catalog", [lf("session_catalog")])
def test_initial_default(catalog: Catalog, spark: SparkSession) -> None:
    identifier = "default.test_initial_default"
    try:
        catalog.drop_table(identifier)
    except NoSuchTableError:
        pass

    one_column = pa.table([pa.nulls(10, pa.int32())], names=["some_field"])

    tbl = catalog.create_table(identifier, schema=one_column.schema, properties={"format-version": "2"})

    tbl.append(one_column)

    # Do the bump version through Spark, since PyIceberg does not support this (yet)
    spark.sql(f"ALTER TABLE {identifier} SET TBLPROPERTIES('format-version'='3')")
    tbl.refresh()

    with tbl.update_schema() as upd:
        upd.add_column("so_true", BooleanType(), required=False, default_value=True)

    result_table = tbl.scan().filter("so_true == True").to_arrow()

    assert len(result_table) == 10


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog")])
def test_read_geospatial_types_written_by_spark(catalog: Catalog, spark: SparkSession) -> None:
    pytest.importorskip("geoarrow.types")
    identifier = "default.test_read_geospatial_types_written_by_spark"
    geom_wkb = "01010000000000000000003e400000000000002440"  # POINT (30 10)
    geog_wkb = "01010000000000000000c051c00000000000004540"  # POINT (-71 42)
    geospatial_enabled = spark.conf.get("spark.sql.geospatial.enabled", "false")
    spark.conf.set("spark.sql.geospatial.enabled", "true")
    try:
        spark.sql("CREATE NAMESPACE IF NOT EXISTS default")
        spark.sql(f"DROP TABLE IF EXISTS {identifier}")
        spark.sql(
            f"CREATE TABLE {identifier} (id BIGINT, geom GEOMETRY(4326), geog GEOGRAPHY(4326)) "
            "USING iceberg TBLPROPERTIES ('format-version'='3')"
        )
        spark.sql(
            f"INSERT INTO {identifier} VALUES "
            f"(1, st_setsrid(st_geomfromwkb(X'{geom_wkb}'), 4326), st_setsrid(st_geogfromwkb(X'{geog_wkb}'), 4326)), "
            "(2, NULL, NULL)"
        )

        table = catalog.load_table(identifier)
        assert table.schema().find_type("geom") == GeometryType()
        assert table.schema().find_type("geog") == GeographyType()

        result = table.scan().to_arrow()
        assert sorted(result.to_pylist(), key=lambda row: row["id"]) == [
            {"id": 1, "geom": bytes.fromhex(geom_wkb), "geog": bytes.fromhex(geog_wkb)},
            {"id": 2, "geom": None, "geog": None},
        ]
        for name in ("geom", "geog"):
            arrow_type = result.schema.field(name).type
            assert isinstance(arrow_type, pa.ExtensionType)
            assert arrow_type.extension_name == "geoarrow.wkb"
        assert pyarrow_to_schema(result.schema, name_mapping=table.schema().name_mapping, format_version=3) == table.schema()
    finally:
        try:
            spark.sql(f"DROP TABLE IF EXISTS {identifier}")
        finally:
            spark.conf.set("spark.sql.geospatial.enabled", geospatial_enabled)


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog")])
def test_read_first_row_ids_written_by_spark(catalog: Catalog, spark: SparkSession) -> None:
    identifier = "default.test_read_first_row_ids_written_by_spark"
    spark.sql(f"DROP TABLE IF EXISTS {identifier}")
    spark.sql(
        f"""
        CREATE TABLE {identifier} (id int, data string)
        USING ICEBERG
        TBLPROPERTIES (
            'format-version'='3',
            'write.update.mode'='copy-on-write',
            'write.delete.mode'='merge-on-read'
        )
        """
    )
    spark.sql(f"INSERT INTO {identifier} SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 'a'), (2, 'b'), (3, 'c')")
    spark.sql(f"INSERT INTO {identifier} SELECT /*+ COALESCE(1) */ * FROM VALUES (4, 'd'), (5, 'e')")
    # Rewriting manifests stores explicit first row IDs on the existing data files
    spark.sql(f"CALL rest.system.rewrite_manifests('{identifier}')")
    # Copy-on-write rewrites the data file, and merge-on-read adds a deletion vector in a delete manifest
    spark.sql(f"UPDATE {identifier} SET data = 'x' WHERE id = 2")
    spark.sql(f"DELETE FROM {identifier} WHERE id = 5")
    spark.sql(f"INSERT INTO {identifier} SELECT /*+ COALESCE(1) */ * FROM VALUES (6, 'f'), (7, 'g')")

    expected = {
        (row.status, row.content, row.file_path): row.first_row_id
        for row in spark.sql(
            f"""
            SELECT status, data_file.content, data_file.file_path, data_file.first_row_id
            FROM {identifier}.entries
            """
        ).collect()
    }
    assert {content for _, content, _ in expected} == {DataFileContent.DATA, DataFileContent.POSITION_DELETES}

    table = catalog.load_table(identifier)
    snapshot = table.current_snapshot()
    assert snapshot is not None
    actual = {
        (entry.status, entry.data_file.content, entry.data_file.file_path): entry.data_file.first_row_id
        for manifest in snapshot.manifests(table.io)
        for entry in manifest.fetch_manifest_entry(table.io, discard_deleted=False)
    }
    assert actual == expected


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog")])
def test_read_row_lineage_written_by_spark(catalog: Catalog, spark: SparkSession) -> None:
    identifier = "default.test_read_row_lineage_written_by_spark"
    spark.sql(f"DROP TABLE IF EXISTS {identifier}")
    spark.sql(
        f"""
        CREATE TABLE {identifier} (id int, data string)
        USING ICEBERG
        TBLPROPERTIES (
            'format-version'='3',
            'write.update.mode'='copy-on-write',
            'write.delete.mode'='merge-on-read',
            'write.merge.mode'='merge-on-read'
        )
        """
    )
    spark.sql(f"INSERT INTO {identifier} SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')")
    spark.sql(f"INSERT INTO {identifier} SELECT /*+ COALESCE(1) */ * FROM VALUES (5, 'e'), (6, 'f')")
    # Copy-on-write rewrites the data file and stores the existing row IDs in it
    spark.sql(f"UPDATE {identifier} SET data = 'x' WHERE id = 2")
    # Merge-on-read adds deletion vectors, and new rows inherit their row IDs
    spark.sql(f"DELETE FROM {identifier} WHERE id = 3")
    spark.sql(
        f"""
        MERGE INTO {identifier} t
        USING (SELECT * FROM VALUES (5, 'y'), (7, 'g') AS s(id, data)) s
        ON t.id = s.id
        WHEN MATCHED THEN UPDATE SET t.data = s.data
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    spark.sql(f"CALL rest.system.rewrite_data_files(table => '{identifier}', options => map('rewrite-all', 'true'))")
    # Rows in a new file inherit row IDs from their position, so a filter must not drop rows before they are counted
    spark.sql(f"INSERT INTO {identifier} SELECT /*+ COALESCE(1) */ * FROM VALUES (8, 'h'), (9, 'i'), (10, 'j')")

    columns = ("id", "_row_id", "_last_updated_sequence_number")
    expected = sorted(tuple(row) for row in spark.sql(f"SELECT {', '.join(columns)} FROM {identifier}").collect())
    assert all(value is not None for row in expected for value in row)

    def rows(result: pa.Table) -> list[tuple[int, int, int]]:
        return sorted(zip(*(result[column].to_pylist() for column in columns), strict=True))

    table = catalog.load_table(identifier)
    assert rows(table.scan(selected_fields=columns).to_arrow()) == expected
    assert rows(table.scan(row_filter="id >= 9", selected_fields=columns).to_arrow()) == [row for row in expected if row[0] >= 9]


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_filter_after_arrow_scan(catalog: Catalog) -> None:
    identifier = "test_partitioned_by_hours"
    table = catalog.load_table(f"default.{identifier}")

    scan = table.scan()
    assert len(scan.to_arrow()) > 0

    scan = scan.filter("ts >= '2023-03-05T00:00:00+00:00'")
    assert len(scan.to_arrow()) > 0


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog")])
def test_scan_source_field_missing_in_spec(catalog: Catalog, spark: SparkSession) -> None:
    identifier = "default.test_dropped_field"
    spark.sql(f"DROP TABLE IF EXISTS {identifier}")
    spark.sql(f"CREATE TABLE {identifier} (foo int, bar int, jaz string) USING ICEBERG PARTITIONED BY (foo, bar)")
    spark.sql(
        f"INSERT INTO {identifier} (foo, bar, jaz) VALUES "
        f"(1, 1, 'dummy data'), (1, 2, 'dummy data again'), (2, 1, 'another partition')"
    )
    spark.sql(f"ALTER TABLE {identifier} DROP PARTITION FIELD foo")
    spark.sql(f"ALTER TABLE {identifier} DROP COLUMN  foo")

    table = catalog.load_table(identifier)
    assert len(list(table.scan().plan_files())) == 3


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_incremental_append_scan_append_only(catalog: Catalog) -> None:
    test_table = catalog.load_table("default.test_incremental_read")

    scan = test_table.incremental_append_scan(
        from_snapshot_id_exclusive=test_table.snapshots()[0].snapshot_id,
        to_snapshot_id_inclusive=test_table.snapshots()[2].snapshot_id,
    )

    # snapshots[1] adds 1 file (letter=b); snapshots[2] adds 2 files (letter=b, letter=c).
    assert len(list(scan.plan_files())) == 3
    assert sorted(scan.to_arrow()["number"].to_pylist()) == [2, 3, 4]

    # All read paths return the same rows.
    assert len(scan.to_arrow_batch_reader().read_all()) == 3
    assert len(scan.to_pandas()) == 3
    assert len(scan.to_polars()) == 3


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_incremental_append_scan_ignores_non_append_snapshots(catalog: Catalog) -> None:
    test_table = catalog.load_table("default.test_incremental_read")

    # snapshots[3] compacts and snapshots[4] deletes number=2 -- both non-append, both ignored.
    # number=2 was appended in snapshots[1], so it still appears despite the later delete.
    scan = test_table.incremental_append_scan(
        from_snapshot_id_exclusive=test_table.snapshots()[0].snapshot_id,
        to_snapshot_id_inclusive=test_table.snapshots()[4].snapshot_id,
    )
    assert len(list(scan.plan_files())) == 3
    assert sorted(scan.to_arrow()["number"].to_pylist()) == [2, 3, 4]


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_incremental_append_scan_does_not_double_count_compacted_files(catalog: Catalog) -> None:
    test_table = catalog.load_table("default.test_incremental_read")

    # snapshots[1] and [2] append the two letter='b' files (number=2 and number=4); snapshots[3]
    # compacts them into a single rewritten file. A scan spanning the compaction must read each
    # appended row exactly once -- the rewritten file (added by the compaction, not by an append)
    # must not be picked up on top of the originals.
    assert test_table.snapshots()[3].summary.operation == Operation.REPLACE  # type: ignore[union-attr]

    scan = test_table.incremental_append_scan(
        from_snapshot_id_exclusive=test_table.snapshots()[0].snapshot_id,
        to_snapshot_id_inclusive=test_table.snapshots()[3].snapshot_id,
    )
    assert len(list(scan.plan_files())) == 3
    assert sorted(scan.to_arrow()["number"].to_pylist()) == [2, 3, 4]


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_incremental_append_scan_empty_range(catalog: Catalog) -> None:
    test_table = catalog.load_table("default.test_incremental_read")

    # snapshots[3] is the only snapshot in the range and is a compaction (non-append); the scan
    # must return empty.
    scan = test_table.incremental_append_scan(
        from_snapshot_id_exclusive=test_table.snapshots()[2].snapshot_id,
        to_snapshot_id_inclusive=test_table.snapshots()[3].snapshot_id,
    )
    assert list(scan.plan_files()) == []
    result = scan.to_arrow()
    assert len(result) == 0
    # An empty result still carries the projected (current) schema.
    assert result.schema.names == ["number", "letter", "extra"]


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_incremental_append_scan_schema_evolution_within_range(catalog: Catalog) -> None:
    test_table = catalog.load_table("default.test_incremental_read")

    # snapshots[1..2] are on the original schema (number, letter); snapshots[5] is on the evolved
    # schema (number, letter, extra) after ALTER TABLE ADD COLUMN. The scan must project the older
    # rows onto the current schema (extra -> null) and pick up the new value for the newer row.
    scan = test_table.incremental_append_scan(
        from_snapshot_id_exclusive=test_table.snapshots()[0].snapshot_id,
        to_snapshot_id_inclusive=test_table.snapshots()[5].snapshot_id,
    )
    assert len(list(scan.plan_files())) == 4

    expected_schema = pa.schema([pa.field("number", pa.int32()), pa.field("letter", pa.string()), pa.field("extra", pa.int32())])
    result_table = scan.to_arrow()
    assert result_table.schema.equals(expected_schema)
    rows = zip(
        result_table["number"].to_pylist(),
        result_table["letter"].to_pylist(),
        result_table["extra"].to_pylist(),
        strict=True,
    )
    assert sorted(rows, key=lambda r: r[0]) == [(2, "b", None), (3, "c", None), (4, "b", None), (5, "d", 100)]


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_incremental_append_scan_partition_pruning(catalog: Catalog) -> None:
    test_table = catalog.load_table("default.test_incremental_read")

    # `letter=c` only appears in snapshots[2]. The manifest evaluator rejects snapshots[1]'s
    # manifest (letter=b only); the partition evaluator rejects the letter=b entry in
    # snapshots[2]'s manifest. One file remains.
    scan = test_table.incremental_append_scan(
        row_filter=EqualTo("letter", "c"),
        from_snapshot_id_exclusive=test_table.snapshots()[0].snapshot_id,
        to_snapshot_id_inclusive=test_table.snapshots()[2].snapshot_id,
    )
    assert len(list(scan.plan_files())) == 1
    assert scan.to_arrow()["number"].to_pylist() == [3]


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_incremental_append_scan_metrics_pruning(catalog: Catalog) -> None:
    test_table = catalog.load_table("default.test_incremental_read")

    # Non-partition predicate: the manifest/partition evaluators degenerate, leaving the per-file
    # metrics evaluator to prune. `number=99` matches no file's [min, max] stats for `number`.
    scan = test_table.incremental_append_scan(
        row_filter=EqualTo("number", 99),
        from_snapshot_id_exclusive=test_table.snapshots()[0].snapshot_id,
        to_snapshot_id_inclusive=test_table.snapshots()[2].snapshot_id,
    )
    assert len(list(scan.plan_files())) == 0
    assert len(scan.to_arrow()) == 0


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_incremental_append_scan_selected_fields(catalog: Catalog) -> None:
    test_table = catalog.load_table("default.test_incremental_read")

    scan = test_table.incremental_append_scan(
        selected_fields=("number",),
        from_snapshot_id_exclusive=test_table.snapshots()[0].snapshot_id,
        to_snapshot_id_inclusive=test_table.snapshots()[2].snapshot_id,
    )
    result_table = scan.to_arrow()
    assert result_table.schema.equals(pa.schema([pa.field("number", pa.int32())]))
    assert sorted(result_table["number"].to_pylist()) == [2, 3, 4]


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_incremental_append_scan_limit(catalog: Catalog) -> None:
    test_table = catalog.load_table("default.test_incremental_read")

    scan = test_table.incremental_append_scan(
        limit=2,
        from_snapshot_id_exclusive=test_table.snapshots()[0].snapshot_id,
        to_snapshot_id_inclusive=test_table.snapshots()[2].snapshot_id,
    )
    assert len(scan.to_arrow()) == 2


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_incremental_append_scan_throws_on_disconnected_snapshots(catalog: Catalog) -> None:
    # snapshots[6] is the REPLACE TABLE result, with no lineage back to snapshots[0].
    test_table = catalog.load_table("default.test_incremental_read")
    from_id = test_table.snapshots()[0].snapshot_id
    to_id = test_table.snapshots()[6].snapshot_id

    with pytest.raises(ValueError, match=f"Starting snapshot .exclusive. {from_id} is not a parent ancestor"):
        list(test_table.incremental_append_scan(from_snapshot_id_exclusive=from_id, to_snapshot_id_inclusive=to_id).plan_files())


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_incremental_append_scan_unset_from_scans_from_oldest_ancestor(catalog: Catalog) -> None:
    test_table = catalog.load_table("default.test_incremental_read")

    # With `from` unset, the scan starts from the oldest ancestor of `to` (inclusive), so it also
    # picks up snapshots[0]'s append (number=1) that an exclusive from=snapshots[0] would skip.
    scan = test_table.incremental_append_scan(to_snapshot_id_inclusive=test_table.snapshots()[2].snapshot_id)
    assert sorted(scan.to_arrow()["number"].to_pylist()) == [1, 2, 3, 4]


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_incremental_append_scan_inclusive_from(catalog: Catalog) -> None:
    test_table = catalog.load_table("default.test_incremental_read")

    # Inclusive from=snapshots[1] includes snapshots[1]'s append (number=2), unlike the exclusive
    # form which would start strictly after it (numbers [3, 4]).
    scan = test_table.incremental_append_scan(
        to_snapshot_id_inclusive=test_table.snapshots()[2].snapshot_id,
    ).from_snapshot_id_inclusive(test_table.snapshots()[1].snapshot_id)
    assert sorted(scan.to_arrow()["number"].to_pylist()) == [2, 3, 4]


@pytest.mark.integration
@pytest.mark.parametrize("catalog", [lf("session_catalog_hive"), lf("session_catalog")])
def test_incremental_append_scan_builder_chain(catalog: Catalog) -> None:
    test_table = catalog.load_table("default.test_incremental_read")

    # The builder chain is equivalent to setting the range at construction.
    scan = (
        test_table.incremental_append_scan()
        .from_snapshot_id_exclusive(test_table.snapshots()[0].snapshot_id)
        .to_snapshot_id_inclusive(test_table.snapshots()[2].snapshot_id)
    )
    assert sorted(scan.to_arrow()["number"].to_pylist()) == [2, 3, 4]
