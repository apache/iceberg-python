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
from __future__ import annotations

import time
from typing import Literal

from pydantic import Field, RootModel, field_validator, model_validator

from pyiceberg.schema import Schema
from pyiceberg.typedef import IcebergBaseModel, Identifier, Properties
from pyiceberg.typedef import ViewVersion as ViewVersionLiteral
from pyiceberg.types import transform_dict_value_to_str


class SQLViewRepresentation(IcebergBaseModel):
    """Represents the SQL query that defines the view."""

    type: Literal["sql"] = Field(default="sql")
    """A string that indicates the type of representation. Must be `sql`"""
    sql: str = Field()
    """A string that contains the SQL text of the view definition."""
    dialect: str = Field()
    """The dialect of the SQL, e.g. `spark`, `trino`, `presto`."""


class ViewRepresentation(IcebergBaseModel, RootModel[SQLViewRepresentation]):
    pass


class ViewVersion(IcebergBaseModel):
    """A version of the view definition."""

    version_id: int = Field(alias="version-id", default=1)
    """ID for the version"""
    schema_id: int = Field(alias="schema-id")
    """ID of the schema for the view version"""
    timestamp_ms: int = Field(alias="timestamp-ms", default_factory=lambda: int(time.time() * 1000))
    """Timestamp when the version was created (ms from epoch)"""
    summary: dict[str, str] = Field(default_factory=dict)
    """A string to string map of summary metadata about the version"""
    representations: list[ViewRepresentation] = Field()
    """A list of representations for the view definition"""
    default_catalog: str | None = Field(alias="default-catalog", default=None)
    """Catalog name to use when a reference in the SELECT does not contain a catalog"""
    default_namespace: Identifier = Field(alias="default-namespace")
    """Namespace to use when a reference in the SELECT is a single identifier"""

    @model_validator(mode="after")
    def check_dialects(self) -> ViewVersion:
        """Like Java, a version holds at most one SQL representation per dialect, compared case-insensitively."""
        dialects: set[str] = set()
        for representation in self.representations:
            dialect = representation.root.dialect.lower()
            if dialect in dialects:
                raise ValueError(f"Invalid view version: Cannot add multiple queries for dialect {dialect}")
            dialects.add(dialect)
        return self


class ViewHistoryEntry(IcebergBaseModel):
    """A log entry of a view version change."""

    timestamp_ms: int = Field(alias="timestamp-ms")
    """Timestamp when the version was created (ms from epoch)"""
    version_id: int = Field(alias="version-id")
    """ID for the version"""


class ViewMetadata(IcebergBaseModel):
    """The metadata for a view."""

    view_uuid: str = Field(alias="view-uuid")
    """A UUID that identifies the view, generated when the view is created."""
    format_version: ViewVersionLiteral = Field(alias="format-version", ge=1, le=1)
    """An integer version number for the view format; must be 1"""
    location: str = Field()
    """The view's base location; used to create metadata file locations"""
    schemas: list[Schema] = Field()
    """A list of known schemas"""
    current_version_id: int = Field(alias="current-version-id")
    """ID of the current version of the view (version-id)"""
    versions: list[ViewVersion] = Field()
    """A list of known versions of the view"""
    version_log: list[ViewHistoryEntry] = Field(alias="version-log")
    """A list of version log entries"""
    properties: dict[str, str] = Field(default_factory=dict)
    """A string to string map of view properties"""

    @field_validator("properties", mode="before")
    def transform_properties_dict_value_to_str(cls, properties: Properties) -> dict[str, str]:
        return transform_dict_value_to_str(properties)

    @model_validator(mode="after")
    def check_current_version(self) -> ViewMetadata:
        """Like Java, the current version and its schema must be known."""
        version_ids = [version.version_id for version in self.versions]
        current_version = next((version for version in self.versions if version.version_id == self.current_version_id), None)
        if current_version is None:
            raise ValueError(f"Cannot find current version {self.current_version_id} in view versions: {version_ids}")
        schema_ids = [schema.schema_id for schema in self.schemas]
        if current_version.schema_id not in schema_ids:
            raise ValueError(f"Cannot find current schema with id {current_version.schema_id} in schemas: {schema_ids}")
        return self
