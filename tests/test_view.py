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
from typing import Any
from uuid import UUID

import pytest
from pydantic import ValidationError

from pyiceberg.schema import Schema
from pyiceberg.view import View
from pyiceberg.view.metadata import SQLViewRepresentation, ViewHistoryEntry, ViewMetadata, ViewRepresentation, ViewVersion


@pytest.fixture
def view(example_view_metadata_v1: dict[str, Any]) -> View:
    metadata = ViewMetadata.model_validate(example_view_metadata_v1)
    return View(("default", "test_view"), metadata)


def test_view_schema(view: View) -> None:
    schema = view.schema()
    assert isinstance(schema, Schema)
    assert schema.schema_id == 1
    assert len(schema.fields) == 3
    assert schema.find_field("x") is not None
    assert schema.find_field("y") is not None
    assert schema.find_field("z") is not None


def test_view_schemas(view: View) -> None:
    schemas = view.schemas()
    assert isinstance(schemas, dict)
    assert len(schemas) == 1
    assert 1 in schemas
    assert isinstance(schemas[1], Schema)


def test_view_current_version(view: View) -> None:
    version = view.current_version()
    assert isinstance(version, ViewVersion)
    assert version.version_id == 1
    assert version.schema_id == 1


def test_view_versions(view: View) -> None:
    versions = view.versions
    assert len(versions) == 1
    assert isinstance(versions[0], ViewVersion)
    assert versions[0].version_id == 1


def test_view_version_by_id(view: View) -> None:
    version = view.version(1)
    assert isinstance(version, ViewVersion)
    assert version.version_id == 1
    assert version == view.current_version()


def test_view_history(view: View) -> None:
    history = view.history()
    assert len(history) == 1
    assert isinstance(history[0], ViewHistoryEntry)
    assert history[0].version_id == 1
    assert history[0].timestamp_ms == 1602638573874


def test_view_properties(view: View) -> None:
    assert view.properties == {"comment": "this is a test view"}


def test_view_config_defaults_to_empty(view: View) -> None:
    assert view.config == {}


def test_view_config(view: View) -> None:
    config = {"token": "view-token"}
    configured_view = View(view.name(), view.metadata, config=config)

    assert configured_view.config == config
    assert configured_view.properties == view.properties
    assert configured_view == view


def test_view_location(view: View) -> None:
    assert view.location() == "s3://bucket/test/location/test_view"


def test_view_uuid(view: View) -> None:
    assert view.uuid() == UUID("a20125c8-7284-442c-9aea-15fee620737c")


def test_view_sql_for_dialect(view: View) -> None:
    repr = view.sql_for("spark")
    assert isinstance(repr, SQLViewRepresentation)
    assert repr.dialect == "spark"
    assert repr.sql == "SELECT * FROM prod.db.table"


def test_view_sql_for_dialect_ignore_case(view: View) -> None:
    repr = view.sql_for("Spark")
    assert isinstance(repr, SQLViewRepresentation)
    assert repr.dialect == "spark"
    assert repr.sql == "SELECT * FROM prod.db.table"


def test_view_schemas_multiple(example_view_metadata_v1_multiple_versions: dict[str, Any]) -> None:
    view = View(("default", "test_view"), ViewMetadata.model_validate(example_view_metadata_v1_multiple_versions))
    schemas = view.schemas()
    assert len(schemas) == 2
    assert 1 in schemas
    assert 2 in schemas
    assert view.schema().schema_id == 2


def test_view_versions_multiple(example_view_metadata_v1_multiple_versions: dict[str, Any]) -> None:
    view = View(("default", "test_view"), ViewMetadata.model_validate(example_view_metadata_v1_multiple_versions))
    assert len(view.versions) == 2
    assert view.current_version().version_id == 2


def test_view_version_unknown_id(view: View) -> None:
    assert not view.version(999)


def test_view_sql_for_unknown_dialect(view: View) -> None:
    assert not view.sql_for("trino")


def test_sql_view_representation_default_type() -> None:
    rep = SQLViewRepresentation(sql="SELECT 1", dialect="spark")
    assert rep.type == "sql"
    assert rep.sql == "SELECT 1"
    assert rep.dialect == "spark"
    assert json.loads(rep.model_dump_json())["type"] == "sql"


def test_sql_view_representation_explicit_and_invalid_type() -> None:
    rep = SQLViewRepresentation(type="sql", sql="SELECT 1", dialect="spark")
    assert rep.type == "sql"

    with pytest.raises(ValidationError):
        SQLViewRepresentation.model_validate({"type": "other", "sql": "SELECT 1", "dialect": "spark"})


def test_view_version_with_default_sql_representation() -> None:
    rep = SQLViewRepresentation(sql="SELECT 1", dialect="spark")
    view_rep = ViewRepresentation(rep)
    version = ViewVersion(
        version_id=1,
        schema_id=1,
        representations=[view_rep],
        default_namespace=("default",),
    )
    assert version.representations[0].root.type == "sql"
    assert json.loads(version.model_dump_json())["representations"][0]["type"] == "sql"


def test_view_with_unknown_current_version(example_view_metadata_v1: dict[str, Any]) -> None:
    """Like Java, the metadata can be read, and accessing the current version fails."""
    metadata = ViewMetadata.model_validate({**example_view_metadata_v1, "current-version-id": 2})
    view = View(("default", "test_view"), metadata)
    with pytest.raises(ValueError, match=r"Cannot find current version 2 in view versions: \[1\]"):
        view.current_version()
    with pytest.raises(ValueError, match=r"Cannot find current version 2 in view versions: \[1\]"):
        view.schema()


def test_view_with_unknown_current_schema(example_view_metadata_v1: dict[str, Any]) -> None:
    """Like Java, the metadata can be read, and accessing the current schema fails."""
    version = {**example_view_metadata_v1["versions"][0], "schema-id": 2}
    metadata = ViewMetadata.model_validate({**example_view_metadata_v1, "versions": [version]})
    view = View(("default", "test_view"), metadata)
    assert view.current_version().schema_id == 2
    with pytest.raises(ValueError, match=r"Cannot find current schema with id 2 in schemas: \[1\]"):
        view.schema()


def test_view_metadata_with_multiple_queries_for_one_dialect(example_view_metadata_v1: dict[str, Any]) -> None:
    """Like Java, such metadata can be read, so that a replacement can repair it."""
    representations = [
        {"type": "sql", "sql": "SELECT 1", "dialect": "spark"},
        {"type": "sql", "sql": "SELECT 2", "dialect": "Spark"},
    ]
    version = {**example_view_metadata_v1["versions"][0], "representations": representations}
    metadata = ViewMetadata.model_validate({**example_view_metadata_v1, "versions": [version]})
    assert [representation.root.sql for representation in metadata.versions[0].representations] == ["SELECT 1", "SELECT 2"]


def test_view_with_current_schema_without_fields(example_view_metadata_v1: dict[str, Any]) -> None:
    """A schema without fields is falsy, and is still the current schema."""
    schema = {"type": "struct", "schema-id": 1, "fields": []}
    metadata = ViewMetadata.model_validate({**example_view_metadata_v1, "schemas": [schema]})
    view = View(("default", "test_view"), metadata)
    assert view.schema() == Schema(schema_id=1)


def test_view_version_validate_representations() -> None:
    representations = [
        ViewRepresentation(SQLViewRepresentation(sql="SELECT 1", dialect="spark")),
        ViewRepresentation(SQLViewRepresentation(sql="SELECT 2", dialect="Spark")),
    ]
    version = ViewVersion(version_id=1, schema_id=1, representations=representations, default_namespace=("default",))
    # Like Java, dialects are compared case-insensitively
    with pytest.raises(ValueError, match="Cannot add multiple queries for dialect spark"):
        version.validate_representations()

    ViewVersion(
        version_id=1, schema_id=1, representations=representations[:1], default_namespace=("default",)
    ).validate_representations()
