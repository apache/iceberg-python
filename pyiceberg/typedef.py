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
from collections.abc import Callable, Mapping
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

from pydantic import AfterValidator, BaseModel, BeforeValidator, ConfigDict, RootModel, ValidationInfo

from pyiceberg.exceptions import ValidationError

if TYPE_CHECKING:
    from pydantic.main import IncEx

    from pyiceberg.expressions.literals import Literal as IcebergLiteral
    from pyiceberg.types import StructType

    LiteralValue = IcebergLiteral[Any]
else:
    # Use Any for runtime to avoid circular import - type checkers will use TYPE_CHECKING version
    LiteralValue = Any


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


def transform_dict_value_to_str(d: dict[str, Any]) -> dict[str, str]:
    """Transform all values in the dictionary to string. Raise an error if any value is None."""
    result = {}
    for key, value in d.items():
        if value is None:
            raise ValueError(f"None type is not a supported value in properties: {key}")
        result[key] = str(value).lower() if isinstance(value, bool) else str(value)
    return result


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

    model_config = ConfigDict(
        validate_by_name=True,
        validate_by_alias=True,
        serialize_by_alias=True,
        frozen=True,
    )

    def _exclude_private_properties(self, exclude: IncEx | None = None) -> Any:
        # A small trick to exclude private properties. Properties are serialized by pydantic,
        # regardless if they start with an underscore.
        # This will look at the dict, and find the fields and exclude them
        private = {field for field in self.__dict__ if field.startswith("_") and field != "__root__"}
        if isinstance(exclude, Mapping):
            return {**exclude, **dict.fromkeys(private, True)}
        return private.union(exclude or set())

    def model_dump(
        self, exclude_none: bool = True, exclude: IncEx | None = None, by_alias: bool | None = None, **kwargs: Any
    ) -> dict[str, Any]:
        return super().model_dump(
            exclude_none=exclude_none, exclude=self._exclude_private_properties(exclude), by_alias=by_alias, **kwargs
        )

    def model_dump_json(
        self, exclude_none: bool = True, exclude: IncEx | None = None, by_alias: bool | None = None, **kwargs: Any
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
StringProperties = Annotated[dict[str, str], BeforeValidator(transform_dict_value_to_str)]
"""A string-to-string properties dict that coerces primitive values to strings and rejects None."""


def IdIn(  # noqa: N802
    collection: str,
    *,
    attr: str,
    allow: frozenset[int] = frozenset(),
    error_message: str | None = None,
) -> AfterValidator:
    """Validate that an integer ID exists in a previously validated sibling collection field."""

    def _validate(v: int, info: ValidationInfo) -> int:
        if v in allow or collection not in (info.data or {}):
            return v
        items = info.data[collection]
        if any(getattr(item, attr) == v for item in items):
            return v
        msg = (
            error_message.format(value=v, items=items)
            if error_message
            else f"{info.field_name} {v} can't be found in {collection}"
        )
        raise ValidationError(msg)

    return AfterValidator(_validate)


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

    model_config = ConfigDict(serialize_by_alias=True, frozen=True)


_NAN_SENTINEL = object()
_NEG_ZERO_SENTINEL = object()


class _HashableDict(dict[Any, Any]):
    """A map that compares like a dict, and only hashes its values when it is hashed itself."""

    def __hash__(self) -> int:
        """Return a hash of the entries, regardless of their order."""
        return hash(frozenset(self.items()))


def _same_value(a: Any, b: Any) -> bool:
    return a is b or _normalize_value(a) == _normalize_value(b)


def _normalize_value(value: Any) -> Any:
    """Return a hashable form of the value that compares floats like Java, also when nested: NaN == NaN and -0.0 != 0.0."""
    # Primitives other than floats compare as they are, so they can skip the slower Mapping check
    if value is None or isinstance(value, (str, int, bytes, Decimal, UUID)):
        return value
    if isinstance(value, float):
        if math.isnan(value):
            return _NAN_SENTINEL
        if value == 0.0 and math.copysign(1.0, value) < 0:
            return _NEG_ZERO_SENTINEL
        return value
    # Lists and tuples include their type, because [1] != (1,)
    if isinstance(value, list):
        return list, tuple(_normalize_value(v) for v in value)
    if isinstance(value, tuple):
        return tuple, tuple(_normalize_value(v) for v in value)
    if isinstance(value, (set, frozenset)):
        return frozenset(_normalize_value(v) for v in value)
    if isinstance(value, Mapping):
        return _HashableDict((_normalize_value(k), _normalize_value(v)) for k, v in value.items())
    return value


class Record(StructProtocol):
    __slots__ = ("_data",)
    _data: list[Any]

    @classmethod
    def _bind(cls, struct: StructType, **arguments: Any) -> Self:
        field_names = {field.name for field in struct.fields}
        if unknown_fields := arguments.keys() - field_names:
            raise TypeError(f"Unexpected {cls.__name__} fields: {', '.join(sorted(unknown_fields))}")
        return cls(*[arguments.get(field.name, field.initial_default_value) for field in struct.fields])

    def __init__(self, *data: Any) -> None:
        self._data = list(data)

    def __setitem__(self, pos: int, value: Any) -> None:
        """Assign a value to a Record."""
        self._data[pos] = value

    def __getitem__(self, pos: int) -> Any:
        """Fetch a value from a Record."""
        return self._data[pos]

    def __eq__(self, other: object) -> bool:
        """Compare records, where NaN equals NaN and -0.0 differs from 0.0, also inside nested values."""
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
        return hash(tuple(_normalize_value(v) for v in self._data))


TableVersion: TypeAlias = Literal[1, 2, 3]
ViewVersion: TypeAlias = Literal[1]
