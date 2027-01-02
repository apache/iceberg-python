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
from typing import Any

import pytest

from pyiceberg.partitioning import PartitionField, PartitionFieldValue, PartitionKey, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import TableProperties
from pyiceberg.table.locations import (
    LocationProvider,
    has_scheme,
    load_location_provider,
    relativize_location,
    resolve_location,
)
from pyiceberg.transforms import IdentityTransform
from pyiceberg.typedef import EMPTY_DICT, Properties
from pyiceberg.types import NestedField, StringType

PARTITION_FIELD = PartitionField(source_id=1, field_id=1002, transform=IdentityTransform(), name="string_field")
PARTITION_KEY = PartitionKey(
    field_values=[PartitionFieldValue(PARTITION_FIELD, "example_string")],
    partition_spec=PartitionSpec(PARTITION_FIELD),
    schema=Schema(NestedField(field_id=1, name="string_field", field_type=StringType(), required=False)),
)


class CustomLocationProvider(LocationProvider):
    def new_data_location(self, data_file_name: str, partition_key: PartitionKey | None = None) -> str:
        return f"custom_location_provider/{data_file_name}"


def test_simple_location_provider_no_partition() -> None:
    provider = load_location_provider(table_location="table_location", table_properties={"write.object-storage.enabled": "false"})

    assert provider.new_data_location("my_file") == "table_location/data/my_file"


def test_simple_location_provider_with_partition() -> None:
    provider = load_location_provider(table_location="table_location", table_properties={"write.object-storage.enabled": "false"})

    assert provider.new_data_location("my_file", PARTITION_KEY) == "table_location/data/string_field=example_string/my_file"


def test_custom_location_provider() -> None:
    qualified_name = CustomLocationProvider.__module__ + "." + CustomLocationProvider.__name__
    provider = load_location_provider(
        table_location="table_location", table_properties={"write.py-location-provider.impl": qualified_name}
    )

    assert provider.new_data_location("my_file") == "custom_location_provider/my_file"


def test_custom_location_provider_single_path() -> None:
    with pytest.raises(ValueError, match=r"write\.py-location-provider\.impl should be full path"):
        load_location_provider(table_location="table_location", table_properties={"write.py-location-provider.impl": "not_found"})


def test_custom_location_provider_not_found(caplog: Any) -> None:
    import logging

    caplog.set_level(logging.DEBUG)
    with pytest.raises(ValueError, match=r"Could not initialize LocationProvider"):
        load_location_provider(
            table_location="table_location", table_properties={"write.py-location-provider.impl": "module.not_found"}
        )
    assert "Could not initialize LocationProvider: module.not_found" in caplog.text
    assert "ModuleNotFoundError: No module named 'module'" in caplog.text


class NotALocationProvider:
    def __init__(self, table_location: str, table_properties: Properties) -> None:
        raise AssertionError("Should not be instantiated")


def test_custom_location_provider_not_a_location_provider() -> None:
    for impl in (f"{__name__}.NotALocationProvider", "os.path.join"):
        with pytest.raises(
            ValueError, match=rf"write\.py-location-provider\.impl should be a subclass of LocationProvider, got: {impl}"
        ):
            load_location_provider(table_location="table_location", table_properties={"write.py-location-provider.impl": impl})


def test_object_storage_no_partition() -> None:
    provider = load_location_provider(table_location="table_location", table_properties={"write.object-storage.enabled": "true"})

    location = provider.new_data_location("test.parquet")
    parts = location.split("/")

    assert len(parts) == 7
    assert parts[0] == "table_location"
    assert parts[1] == "data"
    assert parts[-1] == "test.parquet"

    # Entropy directories in the middle
    for dir_name in parts[2:-1]:
        assert dir_name
        assert all(c in "01" for c in dir_name)


def test_object_storage_with_partition() -> None:
    provider = load_location_provider(
        table_location="table_location",
        table_properties={"write.object-storage.enabled": "true"},
    )

    location = provider.new_data_location("test.parquet", PARTITION_KEY)

    # Partition values AND entropy included in the path. Entropy differs to that in the test below because the partition
    # key AND the data file name are used as the hash input. This matches Java behaviour; the hash below is what the
    # Java implementation produces for this input too.
    assert location == "table_location/data/0001/0010/1001/00000011/string_field=example_string/test.parquet"


# NB: We test here with None partition key too because disabling partitioned paths still replaces final / with - even in
# paths of un-partitioned files. This matches the behaviour of the Java implementation.
@pytest.mark.parametrize("partition_key", [PARTITION_KEY, None])
def test_object_storage_partitioned_paths_disabled(partition_key: PartitionKey | None) -> None:
    provider = load_location_provider(
        table_location="table_location",
        table_properties={
            "write.object-storage.enabled": "true",
            "write.object-storage.partitioned-paths": "false",
        },
    )

    location = provider.new_data_location("test.parquet", partition_key)

    # No partition values included in the path and last part of entropy is separated with "-"
    assert location == "table_location/data/0110/1010/0011/11101000-test.parquet"


@pytest.mark.parametrize(
    ["data_file_name", "expected_hash"],
    [
        ("a", "0101/0110/1001/10110010"),
        ("b", "1110/0111/1110/00000011"),
        ("c", "0010/1101/0110/01011111"),
        ("d", "1001/0001/0100/01110011"),
    ],
)
def test_hash_injection(data_file_name: str, expected_hash: str) -> None:
    provider = load_location_provider(table_location="table_location", table_properties={"write.object-storage.enabled": "true"})

    assert provider.new_data_location(data_file_name) == f"table_location/data/{expected_hash}/{data_file_name}"


def test_object_location_provider_write_data_path() -> None:
    provider = load_location_provider(
        table_location="s3://table-location/table",
        table_properties={
            "write.object-storage.enabled": "true",
            TableProperties.WRITE_DATA_PATH: "s3://table-location/custom/data/path",
        },
    )

    assert (
        provider.new_data_location("file.parquet")
        == "s3://table-location/custom/data/path/0010/1111/0101/11011101/table/file.parquet"
    )


@pytest.mark.parametrize(
    ["properties", "partition_key", "expected"],
    [
        ({}, None, "s3://shared/data/0010/1111/0101/11011101/db/tbl/file.parquet"),
        ({}, PARTITION_KEY, "s3://shared/data/0101/1100/1101/01001011/db/tbl/string_field=example_string/file.parquet"),
        # With partitioned paths disabled, the table context still separates the hash and the file name with "/"
        (
            {"write.object-storage.partitioned-paths": "false"},
            PARTITION_KEY,
            "s3://shared/data/0010/1111/0101/11011101/db/tbl/file.parquet",
        ),
    ],
)
def test_object_location_provider_shared_write_data_path(
    properties: dict[str, str], partition_key: PartitionKey | None, expected: str
) -> None:
    provider = load_location_provider(
        table_location="s3://warehouse/db/tbl",
        table_properties={
            "write.object-storage.enabled": "true",
            TableProperties.WRITE_DATA_PATH: "s3://shared/data/",
            **properties,
        },
    )

    assert provider.new_data_location("file.parquet", partition_key) == expected


@pytest.mark.parametrize(
    ["table_location", "context"],
    [
        ("s3://warehouse/db/tbl", "db/tbl"),
        # A table at the root of a bucket has no parent directory
        ("s3://warehouse/tbl", "tbl"),
        ("file:///warehouse/db/tbl", "db/tbl"),
        ("file:///tbl", "tbl"),
        ("file:/warehouse/db/tbl", "db/tbl"),
        ("hdfs://namenode:8020/warehouse/db/tbl/", "db/tbl"),
        # "#" and "?" are part of the path, not the start of a fragment or a query
        ("s3://warehouse/db/tbl#a", "db/tbl#a"),
        ("s3://warehouse/db#x/tbl", "db#x/tbl"),
        ("s3://warehouse/db/tbl?a", "db/tbl?a"),
        ("file:/warehouse/db?x/tbl", "db?x/tbl"),
    ],
)
def test_object_location_provider_path_context(table_location: str, context: str) -> None:
    provider = load_location_provider(
        table_location=table_location,
        table_properties={"write.object-storage.enabled": "true", TableProperties.WRITE_DATA_PATH: "s3://shared/data"},
    )

    assert provider.new_data_location("file.parquet") == f"s3://shared/data/0010/1111/0101/11011101/{context}/file.parquet"


def test_object_location_provider_write_data_path_within_table_location() -> None:
    provider = load_location_provider(
        table_location="s3://warehouse/db/tbl",
        table_properties={
            "write.object-storage.enabled": "true",
            TableProperties.WRITE_DATA_PATH: "s3://warehouse/db/tbl/custom",
        },
    )

    assert provider.new_data_location("file.parquet") == "s3://warehouse/db/tbl/custom/0010/1111/0101/11011101/file.parquet"


def test_object_location_provider_sibling_prefix_keeps_path_context() -> None:
    from pyiceberg.table.locations import ObjectStoreLocationProvider

    sibling = load_location_provider(
        table_location="s3://warehouse/db/tbl",
        table_properties={
            "write.object-storage.enabled": "true",
            TableProperties.WRITE_DATA_PATH: "s3://warehouse/db/tbl_shared",
        },
    )
    assert sibling.new_data_location("file.parquet") == "s3://warehouse/db/tbl_shared/0010/1111/0101/11011101/db/tbl/file.parquet"

    exact = ObjectStoreLocationProvider(
        table_location="s3://warehouse/db/tbl/",
        table_properties={TableProperties.WRITE_DATA_PATH: "s3://warehouse/db/tbl"},
    )
    assert exact.new_data_location("file.parquet") == "s3://warehouse/db/tbl/0010/1111/0101/11011101/file.parquet"


def test_object_location_provider_windows_table_location() -> None:
    for table_location in ("C:\\warehouse\\db\\tbl", "\\\\server\\share\\db\\tbl\\"):
        provider = load_location_provider(
            table_location=table_location,
            table_properties={"write.object-storage.enabled": "true", TableProperties.WRITE_DATA_PATH: "s3://shared/data"},
        )

        assert provider.new_data_location("file.parquet") == "s3://shared/data/0010/1111/0101/11011101/db/tbl/file.parquet"

    within = load_location_provider(
        table_location="C:\\warehouse\\db\\tbl",
        table_properties={
            "write.object-storage.enabled": "true",
            TableProperties.WRITE_DATA_PATH: "C:\\warehouse\\db\\tbl\\custom",
        },
    )
    assert within.new_data_location("file.parquet") == "C:\\warehouse\\db\\tbl\\custom/0010/1111/0101/11011101/file.parquet"


def test_simple_location_provider_write_data_path() -> None:
    provider = load_location_provider(
        table_location="table_location",
        table_properties={
            TableProperties.WRITE_DATA_PATH: "s3://table-location/custom/data/path",
            "write.object-storage.enabled": "false",
        },
    )

    assert provider.new_data_location("file.parquet") == "s3://table-location/custom/data/path/file.parquet"


def test_location_provider_metadata_default_location() -> None:
    provider = load_location_provider(table_location="table_location", table_properties=EMPTY_DICT)

    assert provider.new_metadata_location("manifest.avro") == "table_location/metadata/manifest.avro"


def test_location_provider_metadata_location_with_custom_path() -> None:
    provider = load_location_provider(
        table_location="table_location",
        table_properties={TableProperties.WRITE_METADATA_PATH: "s3://table-location/custom/path"},
    )

    assert provider.new_metadata_location("metadata.json") == "s3://table-location/custom/path/metadata.json"


def test_has_scheme() -> None:
    for location in ["s3://bucket/path", "file:/tmp/table", "file:///tmp/table", "git+ssh://host/repo", "a1.b-c:x", "S3:"]:
        assert has_scheme(location), location

    # RFC 3986 requires an ASCII letter first, and only ASCII letters, digits, "+", "-" and "." after it
    for location in [
        "",
        ":",
        "://host",
        "data/file.parquet",
        "/tmp/table",
        "3com://host",
        "+ssh://host",
        "αscheme://host",
        "a b:",
    ]:
        assert not has_scheme(location), location


def test_resolve_location() -> None:
    table_location = "s3://bucket/db/table"

    assert resolve_location(table_location, "data/00000-0.parquet") == "s3://bucket/db/table/data/00000-0.parquet"
    assert resolve_location(table_location, "s3://other/data/00000-0.parquet") == "s3://other/data/00000-0.parquet"
    assert resolve_location(table_location, "git+ssh://host/repo") == "git+ssh://host/repo"
    # invalid schemes are relative
    assert resolve_location(table_location, "3com://host") == "s3://bucket/db/table/3com://host"
    assert resolve_location(table_location, "αscheme://host/path") == "s3://bucket/db/table/αscheme://host/path"
    # the spec's duplicate separator examples
    assert resolve_location(f"{table_location}/", "data/00000-0.parquet") == "s3://bucket/db/table//data/00000-0.parquet"
    assert resolve_location(table_location, "/data/00000-0.parquet") == "s3://bucket/db/table//data/00000-0.parquet"


def test_relativize_location() -> None:
    table_location = "s3://bucket/db/table"

    assert relativize_location(table_location, "s3://bucket/db/table/data/00000-0.parquet") == "data/00000-0.parquet"
    assert relativize_location(table_location, "s3://bucket/db/table/") == ""
    # only one separator is stripped
    assert relativize_location(table_location, "s3://bucket/db/table//data/00000-0.parquet") == "/data/00000-0.parquet"
    for location in [
        table_location,
        "s3://bucket/db/table_other/data/00000-0.parquet",
        "s3://other/db/table/data/00000-0.parquet",
        "data/00000-0.parquet",
    ]:
        assert relativize_location(table_location, location) == location

    # a trailing separator on the table location prevents the match
    location = "s3://bucket/db/table/data/00000-0.parquet"
    assert relativize_location(f"{table_location}/", location) == location
    # mixed file scheme forms are not relativized
    assert relativize_location("file:/tmp/table", "file:///tmp/table/data/file.parquet") == "file:///tmp/table/data/file.parquet"
    assert relativize_location("file:///tmp/table", "file:/tmp/table/data/file.parquet") == "file:/tmp/table/data/file.parquet"


def test_relativize_resolve_round_trip() -> None:
    for table_location in ["s3://bucket/db/table", "file:///tmp/warehouse/table", "hdfs://namenode/warehouse/table"]:
        location = f"{table_location}/metadata/root-manifest.parquet"
        relative = relativize_location(table_location, location)
        assert relative == "metadata/root-manifest.parquet"
        assert resolve_location(table_location, relative) == location


def test_new_table_metadata_file_location_compression_codec() -> None:
    for codec, extension in [("none", ""), ("NONE", ""), ("gzip", ".gz"), ("GZIP", ".gz")]:
        provider = load_location_provider(
            table_location="table_location",
            table_properties={TableProperties.METADATA_COMPRESSION: codec},
        )

        location = provider.new_table_metadata_file_location(1)

        assert location.startswith("table_location/metadata/00001-")
        assert location.endswith(f"{extension}.metadata.json")
        # what remains after the version and the codec extension is exactly the uuid
        file_uuid = location.removeprefix("table_location/metadata/00001-").removesuffix(f"{extension}.metadata.json")
        assert len(file_uuid) == 36


def test_new_table_metadata_file_location_invalid_compression_codec() -> None:
    provider = load_location_provider(
        table_location="table_location",
        table_properties={TableProperties.METADATA_COMPRESSION: "snappy"},
    )

    with pytest.raises(ValueError, match=r"Invalid write\.metadata\.compression-codec: snappy, expected one of none, gzip"):
        provider.new_table_metadata_file_location()


def test_metadata_location_with_trailing_slash() -> None:
    provider = load_location_provider(
        table_location="table_location",
        table_properties={TableProperties.WRITE_METADATA_PATH: "s3://table-location/custom/path/"},
    )

    assert provider.new_metadata_location("metadata.json") == "s3://table-location/custom/path/metadata.json"
