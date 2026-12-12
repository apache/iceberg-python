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
"""
Contains everything around the name mapping.

More information can be found on here:
https://iceberg.apache.org/spec/#name-mapping-serialization
"""

from __future__ import annotations

import builtins
from abc import ABC, abstractmethod
from collections import ChainMap
from collections.abc import Iterator
from functools import cached_property, singledispatch
from typing import Any, Generic, TypeVar

from pydantic import Field, field_validator, model_serializer

from pyiceberg.schema import P, PartnerAccessor, Schema, SchemaVisitor, SchemaWithPartnerVisitor, visit, visit_with_partner
from pyiceberg.typedef import IcebergBaseModel, IcebergRootModel
from pyiceberg.types import IcebergType, ListType, MapType, NestedField, PrimitiveType, StructType


class MappedField(IcebergBaseModel):
    field_id: int | None = Field(alias="field-id", default=None)
    names: list[str] = Field(default_factory=list)
    fields: list[MappedField] = Field(default_factory=list)

    @field_validator("fields", mode="before")
    @classmethod
    def convert_null_to_empty_List(cls, v: Any) -> Any:
        return v or []

    @model_serializer
    def ser_model(self) -> dict[str, Any]:
        """Set custom serializer to leave out the field when it is empty."""
        serialized: dict[str, Any] = {"names": self.names}
        if self.field_id is not None:
            serialized["field-id"] = self.field_id
        if len(self.fields) > 0:
            serialized["fields"] = self.fields
        return serialized

    def __len__(self) -> int:
        """Return the number of fields."""
        return len(self.fields)

    def __str__(self) -> str:
        """Convert the mapped-field into a nicely formatted string."""
        # Otherwise the UTs fail because the order of the set can change
        fields_str = ", ".join([str(e) for e in self.fields]) or ""
        fields_str = " " + fields_str if fields_str else ""
        field_id = "?" if self.field_id is None else (str(self.field_id) or "?")
        return "([" + ", ".join(self.names) + "] -> " + field_id + fields_str + ")"


class NameMapping(IcebergRootModel[list[MappedField]]):
    root: list[MappedField]

    @cached_property
    def _field_by_name(self) -> dict[str, MappedField]:
        return visit_name_mapping(self, _IndexByName())

    def __len__(self) -> int:
        """Return the number of mappings."""
        return len(self.root)

    def __iter__(self) -> Iterator[MappedField]:
        """Iterate over the mapped fields."""
        return iter(self.root)

    def __str__(self) -> str:
        """Convert the name-mapping into a nicely formatted string."""
        if len(self.root) == 0:
            return "[]"
        else:
            return "[\n  " + "\n  ".join([str(e) for e in self.root]) + "\n]"


S = TypeVar("S")
T = TypeVar("T")


class NameMappingVisitor(Generic[S, T], ABC):
    @abstractmethod
    def mapping(self, nm: NameMapping, field_results: S) -> S:
        """Visit a NameMapping."""

    @abstractmethod
    def fields(self, struct: list[MappedField], field_results: list[T]) -> S:
        """Visit a List[MappedField]."""

    @abstractmethod
    def field(self, field: MappedField, field_result: S) -> T:
        """Visit a MappedField."""


class _IndexByName(NameMappingVisitor[dict[str, MappedField], dict[str, MappedField]]):
    def mapping(self, nm: NameMapping, field_results: dict[str, MappedField]) -> dict[str, MappedField]:
        return field_results

    def fields(self, struct: list[MappedField], field_results: list[dict[str, MappedField]]) -> dict[str, MappedField]:
        return dict(ChainMap(*field_results))

    def field(self, field: MappedField, field_result: dict[str, MappedField]) -> dict[str, MappedField]:
        result: dict[str, MappedField] = {
            f"{field_name}.{key}": result_field for key, result_field in field_result.items() for field_name in field.names
        }

        for name in field.names:
            result[name] = field

        return result


@singledispatch
def visit_name_mapping(obj: NameMapping | list[MappedField] | MappedField, visitor: NameMappingVisitor[S, T]) -> S:
    """Traverse the name mapping in post-order traversal."""
    raise NotImplementedError(f"Cannot visit non-type: {obj}")


@visit_name_mapping.register(NameMapping)
def _(obj: NameMapping, visitor: NameMappingVisitor[S, T]) -> S:
    return visitor.mapping(obj, visit_name_mapping(obj.root, visitor))


@visit_name_mapping.register(list)
def _(fields: list[MappedField], visitor: NameMappingVisitor[S, T]) -> S:
    results = [visitor.field(field, visit_name_mapping(field.fields, visitor)) for field in fields]
    return visitor.fields(fields, results)


def parse_mapping_from_json(mapping: str) -> NameMapping:
    return NameMapping.model_validate_json(mapping)


class _CreateMapping(SchemaVisitor[list[MappedField]]):
    def schema(self, schema: Schema, struct_result: builtins.list[MappedField]) -> builtins.list[MappedField]:
        return struct_result

    def struct(self, struct: StructType, field_results: builtins.list[builtins.list[MappedField]]) -> builtins.list[MappedField]:
        return [
            MappedField(field_id=field.field_id, names=[field.name], fields=result)
            for field, result in zip(struct.fields, field_results, strict=True)
        ]

    def field(self, field: NestedField, field_result: builtins.list[MappedField]) -> builtins.list[MappedField]:
        return field_result

    def list(self, list_type: ListType, element_result: builtins.list[MappedField]) -> builtins.list[MappedField]:
        return [MappedField(field_id=list_type.element_id, names=["element"], fields=element_result)]

    def map(
        self, map_type: MapType, key_result: builtins.list[MappedField], value_result: builtins.list[MappedField]
    ) -> builtins.list[MappedField]:
        return [
            MappedField(field_id=map_type.key_id, names=["key"], fields=key_result),
            MappedField(field_id=map_type.value_id, names=["value"], fields=value_result),
        ]

    def primitive(self, primitive: PrimitiveType) -> builtins.list[MappedField]:
        return []


class _UpdateMapping(NameMappingVisitor[list[MappedField], MappedField]):
    _updates: dict[int, NestedField]
    _adds: dict[int, list[NestedField]]
    _deletes: set[int]

    def __init__(self, updates: dict[int, NestedField], adds: dict[int, list[NestedField]], deletes: set[int]):
        self._updates = updates
        self._adds = adds
        self._deletes = deletes

    def _is_deleted(self, field: MappedField) -> bool:
        return field.field_id is not None and field.field_id in self._deletes

    def _check_names_not_reassigned(self, fields: list[MappedField], assignments: dict[str, int], operation: str) -> None:
        for field in fields:
            if self._is_deleted(field):
                continue
            for name in field.names:
                if (assigned_id := assignments.get(name)) is not None and assigned_id != field.field_id:
                    raise ValueError(f"Cannot {operation} '{name}': the name mapping already assigns it to another field")

    def _drop_reassigned_names(self, fields: list[MappedField], assignments: dict[str, int]) -> list[MappedField]:
        result: list[MappedField] = []
        for field in fields:
            if not self._is_deleted(field):
                result.append(field)
                continue

            names = [name for name in field.names if assignments.get(name) in (None, field.field_id)]
            if names:
                result.append(MappedField(field_id=field.field_id, names=names, fields=field.fields))

        return result

    def _add_new_fields(self, mapped_fields: list[MappedField], parent_id: int) -> list[MappedField]:
        if fields_to_add := self._adds.get(parent_id):
            assignments = {field.name: field.field_id for field in fields_to_add}
            self._check_names_not_reassigned(mapped_fields, assignments, "add column")

            new_fields = [
                MappedField(field_id=add.field_id, names=[add.name], fields=visit(add.field_type, _CreateMapping()))
                for add in fields_to_add
            ]
            return self._drop_reassigned_names(mapped_fields, assignments) + new_fields
        else:
            return mapped_fields

    def mapping(self, nm: NameMapping, field_results: list[MappedField]) -> list[MappedField]:
        return self._add_new_fields(field_results, -1)

    def fields(self, struct: list[MappedField], field_results: list[MappedField]) -> list[MappedField]:
        reassignments: dict[str, int] = {
            update.name: update.field_id
            for field in field_results
            if field.field_id is not None and (update := self._updates.get(field.field_id))
        }
        self._check_names_not_reassigned(field_results, reassignments, "rename column to")
        return self._drop_reassigned_names(field_results, reassignments)

    def field(self, field: MappedField, field_result: list[MappedField]) -> MappedField:
        if field.field_id is None:
            return field
        field_names = list(field.names)
        if (update := self._updates.get(field.field_id)) is not None and update.name not in field_names:
            field_names.append(update.name)

        return MappedField(field_id=field.field_id, names=field_names, fields=self._add_new_fields(field_result, field.field_id))


def create_mapping_from_schema(schema: Schema) -> NameMapping:
    return NameMapping(visit(schema, _CreateMapping()))


def update_mapping(
    mapping: NameMapping,
    updates: dict[int, NestedField],
    adds: dict[int, list[NestedField]],
    deletes: set[int] | None = None,
) -> NameMapping:
    return NameMapping(visit_name_mapping(mapping, _UpdateMapping(updates, adds, deletes or set())))


class NameMappingAccessor(PartnerAccessor[MappedField]):
    def schema_partner(self, partner: MappedField | None) -> MappedField | None:
        return partner

    def field_partner(
        self, partner_struct: list[MappedField] | MappedField | None, _: int, field_name: str
    ) -> MappedField | None:
        if partner_struct is not None:
            if isinstance(partner_struct, MappedField):
                partner_struct = partner_struct.fields

            for field in partner_struct:
                if field_name in field.names:
                    return field

        return None

    def list_element_partner(self, partner_list: MappedField | None) -> MappedField | None:
        if partner_list is not None:
            for field in partner_list.fields:
                if "element" in field.names:
                    return field
        return None

    def map_key_partner(self, partner_map: MappedField | None) -> MappedField | None:
        if partner_map is not None:
            for field in partner_map.fields:
                if "key" in field.names:
                    return field
        return None

    def map_value_partner(self, partner_map: MappedField | None) -> MappedField | None:
        if partner_map is not None:
            for field in partner_map.fields:
                if "value" in field.names:
                    return field
        return None


class NameMappingProjectionVisitor(SchemaWithPartnerVisitor[MappedField, IcebergType]):
    current_path: builtins.list[str]

    def __init__(self) -> None:
        # For keeping track where we are in case when a field cannot be found
        self.current_path = []

    def before_field(self, field: NestedField, field_partner: P | None) -> None:
        self.current_path.append(field.name)

    def after_field(self, field: NestedField, field_partner: P | None) -> None:
        self.current_path.pop()

    def before_list_element(self, element: NestedField, element_partner: P | None) -> None:
        self.current_path.append("element")

    def after_list_element(self, element: NestedField, element_partner: P | None) -> None:
        self.current_path.pop()

    def before_map_key(self, key: NestedField, key_partner: P | None) -> None:
        self.current_path.append("key")

    def after_map_key(self, key: NestedField, key_partner: P | None) -> None:
        self.current_path.pop()

    def before_map_value(self, value: NestedField, value_partner: P | None) -> None:
        self.current_path.append("value")

    def after_map_value(self, value: NestedField, value_partner: P | None) -> None:
        self.current_path.pop()

    def schema(self, schema: Schema, schema_partner: MappedField | None, struct_result: StructType) -> IcebergType:
        return Schema(*struct_result.fields, schema_id=schema.schema_id)

    def struct(
        self, struct: StructType, struct_partner: MappedField | None, field_results: builtins.list[NestedField]
    ) -> IcebergType:
        return StructType(*field_results)

    def field(self, field: NestedField, field_partner: MappedField | None, field_result: IcebergType) -> IcebergType:
        if field_partner is None or field_partner.field_id is None:
            raise ValueError(f"Field or field ID missing from NameMapping: {'.'.join(self.current_path)}")

        return NestedField(
            field_id=field_partner.field_id,
            name=field.name,
            field_type=field_result,
            required=field.required,
            doc=field.doc,
            initial_default=field.initial_default,
            write_default=field.write_default,
        )

    def list(self, list_type: ListType, list_partner: MappedField | None, element_result: IcebergType) -> IcebergType:
        if list_partner is None:
            raise ValueError(f"Could not find field with name: {'.'.join(self.current_path)}")

        element_id = next(field for field in list_partner.fields if "element" in field.names).field_id
        return ListType(element_id=element_id, element=element_result, element_required=list_type.element_required)

    def map(
        self, map_type: MapType, map_partner: MappedField | None, key_result: IcebergType, value_result: IcebergType
    ) -> IcebergType:
        if map_partner is None:
            raise ValueError(f"Could not find field with name: {'.'.join(self.current_path)}")

        key_id = next(field for field in map_partner.fields if "key" in field.names).field_id
        value_id = next(field for field in map_partner.fields if "value" in field.names).field_id
        return MapType(
            key_id=key_id,
            key_type=key_result,
            value_id=value_id,
            value_type=value_result,
            value_required=map_type.value_required,
        )

    def primitive(self, primitive: PrimitiveType, primitive_partner: MappedField | None) -> PrimitiveType:
        if primitive_partner is None:
            raise ValueError(f"Could not find field with name: {'.'.join(self.current_path)}")

        return primitive


def apply_name_mapping(schema_without_ids: Schema, name_mapping: NameMapping) -> Schema:
    return visit_with_partner(schema_without_ids, name_mapping, NameMappingProjectionVisitor(), NameMappingAccessor())  # type: ignore
