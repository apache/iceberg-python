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
"""UDF metadata, see https://iceberg.apache.org/udf-spec/."""

from __future__ import annotations

import uuid
from typing import Annotated, Any, Literal

from pydantic import BeforeValidator, Discriminator, Field, RootModel, Tag, model_serializer, model_validator

from pyiceberg.typedef import IcebergBaseModel, StringProperties
from pyiceberg.types import PrimitiveType, _parse_primitive_type

_STRUCT_FIELD_NAME_ESCAPES = str.maketrans({c: f"\\{c}" for c in "\\:,<>"})


def _parse_udf_primitive_type(v: Any) -> Any:
    if isinstance(v, str):
        if '"' in v or "'" in v:
            raise ValueError(f"UDF type must not contain quote characters: {v}")
        return _parse_primitive_type(v.strip())
    return v


def _udf_type_tag(v: Any) -> str | None:
    if isinstance(v, (str, PrimitiveType)):
        return "primitive"
    # Primitive types are only encoded as strings
    tag = v.get("type") if isinstance(v, dict) else getattr(v, "type", None)
    return tag if tag in ("list", "map", "struct") else None


def _lowercase(v: Any) -> Any:
    return v.lower() if isinstance(v, str) else v


def _udf_representation_tag(v: Any) -> str:
    representation_type = v.get("type") if isinstance(v, dict) else getattr(v, "type", None)
    return "sql" if _lowercase(representation_type) == "sql" else "unknown"


class UdfListType(IcebergBaseModel):
    """A list type of a UDF parameter or return type."""

    type: Literal["list"] = Field(default="list")
    element: UdfType = Field()
    """The element type"""

    def __str__(self) -> str:
        """Return the canonical form used in definition IDs."""
        return f"list<{self.element}>"


class UdfMapType(IcebergBaseModel):
    """A map type of a UDF parameter or return type."""

    type: Literal["map"] = Field(default="map")
    key: UdfType = Field()
    """The key type"""
    value: UdfType = Field()
    """The value type"""

    def __str__(self) -> str:
        """Return the canonical form used in definition IDs."""
        return f"map<{self.key},{self.value}>"


class UdfNestedField(IcebergBaseModel):
    """A field of a UDF struct type."""

    name: str = Field()
    """The field name"""
    type: UdfType = Field()
    """The field type"""


class UdfStructType(IcebergBaseModel):
    """A struct type of a UDF parameter or return type."""

    type: Literal["struct"] = Field(default="struct")
    fields: list[UdfNestedField] = Field()
    """The struct fields"""

    @model_validator(mode="after")
    def _validate(self) -> UdfStructType:
        names: set[str] = set()
        for field in self.fields:
            if not field.name:
                raise ValueError("Struct field name must not be empty")
            if field.name in names:
                raise ValueError(f"Duplicate struct field name: {field.name}")
            names.add(field.name)
        return self

    def __str__(self) -> str:
        """Return the canonical form used in definition IDs."""
        fields = ",".join(f"{field.name.translate(_STRUCT_FIELD_NAME_ESCAPES)}:{field.type}" for field in self.fields)
        return f"struct<{fields}>"


UdfType = Annotated[
    Annotated[PrimitiveType, BeforeValidator(_parse_udf_primitive_type), Tag("primitive")]
    | Annotated[UdfListType, Tag("list")]
    | Annotated[UdfMapType, Tag("map")]
    | Annotated[UdfStructType, Tag("struct")],
    Discriminator(_udf_type_tag),
]


class UdfParameter(IcebergBaseModel):
    """A parameter of a UDF definition."""

    name: str = Field()
    """The parameter name"""
    type: UdfType = Field()
    """The parameter type"""
    doc: str | None = Field(default=None)
    """Documentation of the parameter"""


class SQLUdfRepresentation(IcebergBaseModel):
    """The SQL body of a UDF definition version."""

    type: Annotated[Literal["sql"], BeforeValidator(_lowercase)] = Field(default="sql")
    """A string that indicates the type of representation. Must be `sql`"""
    dialect: str = Field()
    """The dialect of the SQL, e.g. `spark`, `trino`"""
    sql: str = Field()
    """The SQL expression or query of the function body"""


class UnknownUdfRepresentation(IcebergBaseModel):
    """A representation of an unsupported type, which is read but cannot be written."""

    type: Annotated[str, BeforeValidator(_lowercase)] = Field()
    """The representation type"""

    @model_serializer
    def _serialize(self) -> dict[str, Any]:
        raise NotImplementedError(f"Cannot serialize unsupported UDF representation: {self.type}")


class UdfRepresentation(
    IcebergBaseModel,
    RootModel[
        Annotated[
            Annotated[SQLUdfRepresentation, Tag("sql")] | Annotated[UnknownUdfRepresentation, Tag("unknown")],
            Discriminator(_udf_representation_tag),
        ]
    ],
):
    pass


class UdfDefinitionVersion(IcebergBaseModel):
    """A version of a UDF definition."""

    version_id: int = Field(alias="version-id", ge=0)
    """ID for the version"""
    representations: list[UdfRepresentation] = Field()
    """A list of representations of the function body"""
    deterministic: bool = Field(default=False)
    """Whether the function returns the same result for the same input"""
    on_null_input: Literal["return-null", "call"] = Field(alias="on-null-input", default="call")
    """Behavior when any input is null"""
    timestamp_ms: int = Field(alias="timestamp-ms", ge=0)
    """Timestamp when the version was created (ms from epoch)"""

    @model_validator(mode="after")
    def _validate(self) -> UdfDefinitionVersion:
        if not self.representations:
            raise ValueError(f"Invalid definition version {self.version_id}: no representations")
        dialects: set[str] = set()
        for representation in self.representations:
            if isinstance(representation.root, SQLUdfRepresentation):
                dialect = representation.root.dialect.lower()
                if dialect in dialects:
                    raise ValueError(
                        f"Invalid definition version {self.version_id}: multiple representations for dialect {dialect}"
                    )
                dialects.add(dialect)
        return self


def canonical_definition_id(parameters: list[UdfParameter]) -> str:
    """Return the definition ID derived from the ordered parameter types."""
    return ",".join(str(parameter.type) for parameter in parameters)


class UdfDefinition(IcebergBaseModel):
    """A UDF definition, identified by its parameter types."""

    definition_id: str = Field(alias="definition-id")
    """ID derived from the parameter types"""
    specific_name: str | None = Field(alias="specific-name", default=None)
    """An optional name that is unique across definitions"""
    parameters: list[UdfParameter] = Field()
    """The ordered list of parameters"""
    return_type: UdfType = Field(alias="return-type")
    """The return type"""
    return_nullable: bool = Field(alias="return-nullable", default=True)
    """Whether the return value may be null"""
    versions: list[UdfDefinitionVersion] = Field()
    """A list of known versions of the definition"""
    current_version_id: int = Field(alias="current-version-id", ge=0)
    """ID of the current version of the definition"""
    function_type: Literal["udf", "udtf"] = Field(alias="function-type")
    """Whether the function is a scalar (`udf`) or table (`udtf`) function"""
    doc: str | None = Field(default=None)
    """Documentation of the definition"""

    @model_validator(mode="after")
    def _validate(self) -> UdfDefinition:
        names: set[str] = set()
        for parameter in self.parameters:
            if not parameter.name:
                raise ValueError(f"Invalid definition {self.definition_id!r}: parameter name must not be empty")
            if parameter.name in names:
                raise ValueError(f"Invalid definition {self.definition_id!r}: duplicate parameter name {parameter.name}")
            names.add(parameter.name)

        # Whitespace in type strings must not affect type equality
        canonical_id = canonical_definition_id(self.parameters)
        if "".join(self.definition_id.split()) != "".join(canonical_id.split()):
            raise ValueError(f"Invalid definition {self.definition_id!r}: does not match parameter types {canonical_id!r}")

        if self.function_type == "udtf" and not (isinstance(self.return_type, UdfStructType) and self.return_type.fields):
            raise ValueError(f"Invalid definition {self.definition_id!r}: udtf must return a non-empty struct")

        if not self.versions:
            raise ValueError(f"Invalid definition {self.definition_id!r}: no versions")
        version_ids: set[int] = set()
        for version in self.versions:
            if version.version_id in version_ids:
                raise ValueError(f"Invalid definition {self.definition_id!r}: duplicate version-id {version.version_id}")
            version_ids.add(version.version_id)
        if self.current_version_id not in version_ids:
            raise ValueError(f"Invalid definition {self.definition_id!r}: unknown current-version-id {self.current_version_id}")
        return self

    def version(self, version_id: int) -> UdfDefinitionVersion | None:
        """Return the version with the given ID, or None if not found."""
        return next((version for version in self.versions if version.version_id == version_id), None)

    def current_version(self) -> UdfDefinitionVersion:
        """Return the current version."""
        return next(version for version in self.versions if version.version_id == self.current_version_id)


class UdfDefinitionVersionRef(IcebergBaseModel):
    """A reference to a version of a UDF definition."""

    definition_id: str = Field(alias="definition-id")
    """ID of the definition"""
    version_id: int = Field(alias="version-id", ge=0)
    """ID of the definition version"""


class UdfDefinitionLogEntry(IcebergBaseModel):
    """A log entry of the current definition versions at a point in time."""

    timestamp_ms: int = Field(alias="timestamp-ms", ge=0)
    """Timestamp when the change was made (ms from epoch)"""
    definition_versions: list[UdfDefinitionVersionRef] = Field(alias="definition-versions")
    """The current version of each definition"""

    @model_validator(mode="after")
    def _validate(self) -> UdfDefinitionLogEntry:
        if not self.definition_versions:
            raise ValueError(f"Invalid definition-log entry at {self.timestamp_ms}: no definition-versions")
        definition_ids: set[str] = set()
        for ref in self.definition_versions:
            if ref.definition_id in definition_ids:
                raise ValueError(
                    f"Invalid definition-log entry at {self.timestamp_ms}: duplicate definition-id {ref.definition_id!r}"
                )
            definition_ids.add(ref.definition_id)
        return self


class UdfMetadata(IcebergBaseModel):
    """The metadata for a UDF."""

    function_uuid: uuid.UUID = Field(alias="function-uuid")
    """A UUID that identifies the function, generated when the function is created."""
    format_version: Literal[1] = Field(alias="format-version")
    """An integer version number for the UDF format; must be 1"""
    definitions: list[UdfDefinition] = Field()
    """A list of function definitions"""
    definition_log: list[UdfDefinitionLogEntry] = Field(alias="definition-log")
    """A log of definition version changes"""
    location: str | None = Field(default=None)
    """The function's base location; used to create metadata file locations"""
    properties: StringProperties = Field(default_factory=dict)
    """A string to string map of function properties"""
    secure: bool = Field(default=False)
    """Whether the function is secure"""
    doc: str | None = Field(default=None)
    """Documentation of the function"""

    @model_validator(mode="after")
    def _validate(self) -> UdfMetadata:
        if not self.definitions:
            raise ValueError("Invalid UDF metadata: no definitions")
        definition_ids: set[str] = set()
        specific_names: set[str] = set()
        for definition in self.definitions:
            if definition.definition_id in definition_ids:
                raise ValueError(f"Invalid UDF metadata: duplicate definition-id {definition.definition_id!r}")
            definition_ids.add(definition.definition_id)
            if definition.specific_name is not None:
                if definition.specific_name in specific_names:
                    raise ValueError(f"Invalid UDF metadata: duplicate specific-name {definition.specific_name!r}")
                specific_names.add(definition.specific_name)
        return self

    def definition(self, definition_id: str) -> UdfDefinition | None:
        """Return the definition with the given ID, or None if not found."""
        return next((definition for definition in self.definitions if definition.definition_id == definition_id), None)
