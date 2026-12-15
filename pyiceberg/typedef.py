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

import math
from abc import abstractmethod
from collections.abc import Callable
from datetime import date, datetime, time
from decimal import Decimal
from typing import (
    TYPE_CHECKING,
    Annotated,
    Any,
    Generic,
    Literal,
    Protocol,
    Self,
    TypeAlias,
    TypeVar,
    Union,
    runtime_checkable,
)
from uuid import UUID
from weakref import WeakKeyDictionary

from pydantic import BaseModel, BeforeValidator, ConfigDict, RootModel

if TYPE_CHECKING:
    from pyiceberg.expressions.literals import Literal as IcebergLiteral
    from pyiceberg.types import StructType

    LiteralValue = IcebergLiteral[Any]
else:
    # Use Any for runtime to avoid circular import - type checkers will use TYPE_CHECKING version
    LiteralValue = Any  # type: ignore[assignment,misc]


class FrozenDict(dict[Any, Any]):
    def __setitem__(self, instance: Any, value: Any) -> None:
        """Assign a value to a FrozenDict."""
        raise AttributeError("FrozenDict does not support assignment")

    def update(self, *args: Any, **kwargs: Any) -> None:
        raise AttributeError("FrozenDict does not support .update()")


UTF8 = "utf-8"

EMPTY_DICT = FrozenDict()

K = TypeVar("K")
V = TypeVar("V")


# from https://stackoverflow.com/questions/2912231/is-there-a-clever-way-to-pass-the-key-to-defaultdicts-default-factory
class KeyDefaultDict(dict[K, V]):
    def __init__(self, default_factory: Callable[[K], V]):
        super().__init__()
        self.default_factory = default_factory

    def __missing__(self, key: K) -> V:
        """Define behavior if you access a non-existent key in a KeyDefaultDict."""
        val = self.default_factory(key)
        self[key] = val
        return val


Identifier = tuple[str, ...]
"""A tuple of strings representing a table identifier.

Each string in the tuple represents a part of the table's unique path. For example,
a table in a namespace might be identified as:

    ("namespace", "table_name")

Examples:
    >>> identifier: Identifier = ("namespace", "table_name")
"""

Properties = dict[str, Any]
"""A dictionary type for properties in PyIceberg."""


RecursiveDict = dict[str, Union[str, "RecursiveDict"]]
"""A recursive dictionary type for nested structures in PyIceberg."""

# Represents the literal value
L = TypeVar("L", str, bool, int, float, bytes, UUID, Decimal, datetime, date, time, covariant=True)


@runtime_checkable
class StructProtocol(Protocol):  # pragma: no cover
    """A generic protocol used by accessors to get and set at positions of an object."""

    @abstractmethod
    def __getitem__(self, pos: int) -> Any:
        """Fetch a value from a StructProtocol."""

    @abstractmethod
    def __setitem__(self, pos: int, value: Any) -> None:
        """Assign a value to a StructProtocol."""


class ArrowStreamExportable(Protocol):  # pragma: no cover
    """Any object implementing the Arrow PyCapsule stream interface.

    Covers pa.Table, pa.RecordBatchReader, and third-party producers
    (polars, arro3, nanoarrow, ...) without depending on any of them.
    """

    @abstractmethod
    def __arrow_c_stream__(self, requested_schema: object | None = None) -> object:
        """Export the object as an Arrow C stream PyCapsule."""


class IcebergBaseModel(BaseModel):
    """
    This class extends the Pydantic BaseModel to set default values by overriding them.

    This is because we always want to set by_alias to True. In Python, the dash can't
    be used in variable names, and this is used throughout the Iceberg spec.

    The same goes for exclude_none, if a field is None we want to omit it from
    serialization, for example, the doc attribute on the NestedField object.
    Default non-null values will be serialized.

    This is recommended by Pydantic:
    https://pydantic-docs.helpmanual.io/usage/model_config/#change-behaviour-globally
    """

    model_config = ConfigDict(populate_by_name=True, frozen=True)

    def _exclude_private_properties(self, exclude: set[str] | None = None) -> set[str]:
        # A small trick to exclude private properties. Properties are serialized by pydantic,
        # regardless if they start with an underscore.
        # This will look at the dict, and find the fields and exclude them
        return set.union(
            {field for field in self.__dict__ if field.startswith("_") and not field == "__root__"}, exclude or set()
        )

    def model_dump(
        self, exclude_none: bool = True, exclude: set[str] | None = None, by_alias: bool = True, **kwargs: Any
    ) -> dict[str, Any]:
        return super().model_dump(
            exclude_none=exclude_none, exclude=self._exclude_private_properties(exclude), by_alias=by_alias, **kwargs
        )

    def model_dump_json(
        self, exclude_none: bool = True, exclude: set[str] | None = None, by_alias: bool = True, **kwargs: Any
    ) -> str:
        return super().model_dump_json(
            exclude_none=exclude_none, exclude=self._exclude_private_properties(exclude), by_alias=by_alias, **kwargs
        )


T = TypeVar("T")


def _empty_if_none(factory: Callable[[], Any]) -> BeforeValidator:
    return BeforeValidator(lambda v: factory() if v is None else v)


# A JSON null is read as an empty list / map, like Java's `hasNonNull`
NullableList = Annotated[list[T], _empty_if_none(list)]
NullableProperties = Annotated[Properties, _empty_if_none(dict)]


class IcebergRootModel(RootModel[T], Generic[T]):
    """
    This class extends the Pydantic BaseModel to set default values by overriding them.

    This is because we always want to set by_alias to True. In Python, the dash can't
    be used in variable names, and this is used throughout the Iceberg spec.

    The same goes for exclude_none, if a field is None we want to omit it from
    serialization, for example, the doc attribute on the NestedField object.
    Default non-null values will be serialized.

    This is recommended by Pydantic:
    https://pydantic-docs.helpmanual.io/usage/model_config/#change-behaviour-globally
    """

    model_config = ConfigDict(frozen=True)


def _is_nan(value: Any) -> bool:
    return isinstance(value, float) and math.isnan(value)


def _same_value(a: Any, b: Any) -> bool:
    return a is b or a == b or (_is_nan(a) and _is_nan(b))


_STRUCT_POSITIONS: WeakKeyDictionary[StructType, dict[int, int]] = WeakKeyDictionary()


def _field_id_positions(struct: StructType) -> dict[int, int]:
    positions = _STRUCT_POSITIONS.get(struct)
    if positions is None:
        positions = {field.field_id: pos for pos, field in enumerate(struct.fields)}
        _STRUCT_POSITIONS[struct] = positions
    return positions


def _bind_nested_struct(value: StructProtocol, field_id: int, *structs: StructType | None) -> StructProtocol:
    if isinstance(value, Record) and value._struct is not None:
        return value
    from pyiceberg.types import StructType

    for struct in structs:
        if struct is not None and (pos := _field_id_positions(struct).get(field_id)) is not None:
            if isinstance(child_type := struct.fields[pos].field_type, StructType) and child_type.fields:
                vals = value._data if isinstance(value, Record) else (value[i] for i in range(len(child_type.fields)))
                return Record(*vals, _struct=child_type)
    return value


class Record(StructProtocol):
    __slots__ = ("_data", "_struct", "_positions")
    _data: list[Any]
    _struct: StructType | None
    _positions: dict[int, int] | None

    @classmethod
    def _bind(cls, struct: StructType, **arguments: Any) -> Self:
        field_names = {field.name for field in struct.fields}
        if unknown_fields := arguments.keys() - field_names:
            raise TypeError(f"Unexpected {cls.__name__} fields: {', '.join(sorted(unknown_fields))}")
        return cls(
            *[arguments[field.name] if field.name in arguments else field.initial_default_value for field in struct.fields],
            _struct=struct,
        )

    def __init__(self, *data: Any, _struct: StructType | None = None) -> None:
        self._data = list(data)
        self._struct = None
        self._positions = None
        if _struct is not None:
            self._set_struct(_struct)

    def _set_struct(self, struct: StructType, positions: dict[int, int] | None = None) -> None:
        self._struct = struct
        self._positions = _field_id_positions(struct) if positions is None else positions

    def _field_struct(self, field_id: int) -> StructType | None:
        if self._struct is not None and self._positions is not None and (pos := self._positions.get(field_id)) is not None:
            from pyiceberg.types import StructType

            field_type = self._struct.fields[pos].field_type
            return field_type if isinstance(field_type, StructType) else None
        return None

    def _get_field(self, field_id: int, default_pos: int, default: Any = None) -> Any:
        if self._positions is None:
            return self._data[default_pos]
        pos = self._positions.get(field_id)
        if pos is None:
            return default
        return self._data[pos]

    def _set_field(self, field_id: int, default_pos: int, value: Any) -> None:
        if self._positions is None:
            self._data[default_pos] = value
            return
        pos = self._positions.get(field_id)
        if pos is None:
            raise ValueError(f"Field id {field_id} is not present in {self.__class__.__name__} schema")
        self._data[pos] = value

    def __setitem__(self, pos: int, value: Any) -> None:
        """Assign a value to a Record."""
        self._data[pos] = value

    def __getitem__(self, pos: int) -> Any:
        """Fetch a value from a Record."""
        return self._data[pos]

    def __eq__(self, other: Any) -> bool:
        """Compare records, treating NaN floats at the same position as equal."""
        if not isinstance(other, Record) or len(self._data) != len(other._data):
            return False
        return all(_same_value(a, b) for a, b in zip(self._data, other._data, strict=True))

    def __repr__(self) -> str:
        """Return the string representation of the Record class."""
        return f"{self.__class__.__name__}[{', '.join(str(v) for v in self._data)}]"

    def __len__(self) -> int:
        """Return the number of fields in the Record class."""
        return len(self._data)

    def __hash__(self) -> int:
        """Return hash value of the Record class."""
        return hash(str(self))


TableVersion: TypeAlias = Literal[1, 2, 3]
ViewVersion: TypeAlias = Literal[1]
