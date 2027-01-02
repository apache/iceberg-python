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
"""Data types used in describing Iceberg schemas.

This module implements the data types described in the Iceberg specification for Iceberg schemas. To
describe an Iceberg table schema, these classes can be used in the construction of a StructType instance.

Example:
    >>> str(StructType(
    ...     NestedField(1, "required_field", StringType(), True),
    ...     NestedField(2, "optional_field", IntegerType())
    ... ))
    'struct<1: required_field: required string, 2: optional_field: optional int>'

Notes:
  - https://iceberg.apache.org/spec/#primitive-types
"""

from __future__ import annotations

import re
from functools import cached_property
from typing import (
    Annotated,
    Any,
    ClassVar,
    Literal,
)

from pydantic import (
    BeforeValidator,
    ConfigDict,
    Field,
    PrivateAttr,
    field_validator,
    model_serializer,
    model_validator,
)
from pydantic_core.core_schema import ValidationInfo, ValidatorFunctionWrapHandler

from pyiceberg.exceptions import ValidationError
from pyiceberg.typedef import (
    IcebergBaseModel,
    IcebergRootModel,
    L,
    TableVersion,
)
from pyiceberg.typedef import (
    transform_dict_value_to_str as transform_dict_value_to_str,
)
from pyiceberg.utils.singleton import Singleton

DECIMAL_REGEX = re.compile(r"decimal\(\s*(\d+)\s*,\s*(\d+)\s*\)")
FIXED_REGEX = re.compile(r"fixed\[\s*(\d+)\s*\]")

# Default CRS for geometry and geography types per Iceberg v3 spec
DEFAULT_GEOMETRY_CRS = "OGC:CRS84"
DEFAULT_GEOGRAPHY_CRS = "OGC:CRS84"
DEFAULT_GEOGRAPHY_ALGORITHM = "spherical"
_GEOGRAPHY_ALGORITHMS = ("spherical", "vincenty", "thomas", "andoyer", "karney")

# Accept Java's unquoted parameters and the existing quoted forms.
_GEOSPATIAL_PARAMETER = r"""('[^']+'|"[^"]+"|[^'",()\s][^'",()]*?)"""
GEOMETRY_REGEX = re.compile(rf"geometry\s*(?:\(\s*{_GEOSPATIAL_PARAMETER}\s*\))?", re.IGNORECASE)
GEOGRAPHY_REGEX = re.compile(
    rf"geography\s*(?:\(\s*{_GEOSPATIAL_PARAMETER}\s*(?:,\s*{_GEOSPATIAL_PARAMETER}\s*)?\))?", re.IGNORECASE
)


def _parse_decimal_type(decimal: Any) -> tuple[int, int]:
    if isinstance(decimal, str):
        matches = DECIMAL_REGEX.fullmatch(decimal)
        if matches:
            return int(matches.group(1)), int(matches.group(2))
        raise ValidationError(f"Could not parse {decimal} into a DecimalType")
    if isinstance(decimal, dict):
        return decimal["precision"], decimal["scale"]
    return decimal


def _check_present(v: dict[str, Any], key: str) -> None:
    # The constructors fill in defaults, so a missing key is only visible on the raw input
    if key not in v and key.replace("-", "_") not in v:
        raise ValueError(f"Cannot parse missing field: {key}")


def _check_fields_required_present(fields: Any) -> Any:
    if isinstance(fields, (list, tuple)):
        for field in fields:
            if isinstance(field, dict):
                _check_present(field, "required")
    return fields


def _parse_fixed_type(fixed: Any) -> int:
    if isinstance(fixed, str):
        matches = FIXED_REGEX.fullmatch(fixed)
        if matches:
            return int(matches.group(1))
        raise ValidationError(f"Could not match {fixed}, expected format fixed[22]")
    if isinstance(fixed, dict):
        return fixed["length"]
    return fixed


def _parse_geospatial_parameter(value: str | None, default: str) -> str:
    if value is None:
        return default
    return value[1:-1] if value.startswith(("'", '"')) else value.strip()


def _parse_geometry_type(geometry: Any) -> str:
    """Parse geometry type string and return CRS.

    Args:
        geometry: The geometry type specification (string or dict).

    Returns:
        The CRS string (defaults to DEFAULT_GEOMETRY_CRS if not specified).
    """
    if isinstance(geometry, str):
        match = GEOMETRY_REGEX.fullmatch(geometry.strip())
        if match:
            return _parse_geospatial_parameter(match.group(1), DEFAULT_GEOMETRY_CRS)
        raise ValidationError(f"Could not parse {geometry} into a GeometryType")
    if isinstance(geometry, dict):
        return geometry.get("crs", DEFAULT_GEOMETRY_CRS)
    return geometry


def _parse_geography_type(geography: Any) -> tuple[str, str]:
    """Parse geography type string and return (CRS, algorithm).

    Args:
        geography: The geography type specification (string or dict).

    Returns:
        Tuple of (CRS, algorithm) with defaults applied where not specified.
    """
    if isinstance(geography, str):
        match = GEOGRAPHY_REGEX.fullmatch(geography.strip())
        if match:
            crs = _parse_geospatial_parameter(match.group(1), DEFAULT_GEOGRAPHY_CRS)
            algorithm = _parse_geospatial_parameter(match.group(2), DEFAULT_GEOGRAPHY_ALGORITHM)
            return crs, algorithm
        raise ValidationError(f"Could not parse {geography} into a GeographyType")
    if isinstance(geography, dict):
        crs = geography.get("crs", DEFAULT_GEOGRAPHY_CRS)
        algorithm = geography.get("algorithm", DEFAULT_GEOGRAPHY_ALGORITHM)
        return crs, algorithm
    return geography


def strtobool(val: str) -> bool:
    """Convert a string representation of truth to true (1) or false (0).

    True values are 'y', 'yes', 't', 'true', 'on', and '1'; false values
    are 'n', 'no', 'f', 'false', 'off', and '0'.  Raises ValueError if
    'val' is anything else.
    """
    val = val.lower()
    if val in ("y", "yes", "t", "true", "on", "1"):
        return True
    if val in ("n", "no", "f", "false", "off", "0"):
        return False
    raise ValueError(f"Invalid truth value: {val!r}")


def _parse_primitive_type(v: str) -> PrimitiveType:
    if v == "boolean":
        return BooleanType()
    if v == "string":
        return StringType()
    if v == "int":
        return IntegerType()
    if v == "long":
        return LongType()
    if v == "float":
        return FloatType()
    if v == "double":
        return DoubleType()
    if v == "timestamp":
        return TimestampType()
    if v == "timestamptz":
        return TimestamptzType()
    if v == "timestamp_ns":
        return TimestampNanoType()
    if v == "timestamptz_ns":
        return TimestamptzNanoType()
    if v == "date":
        return DateType()
    if v == "time":
        return TimeType()
    if v == "uuid":
        return UUIDType()
    if v == "binary":
        return BinaryType()
    if v == "unknown":
        return UnknownType()
    if v.startswith("fixed"):
        return FixedType(_parse_fixed_type(v))
    if v.startswith("decimal"):
        precision, scale = _parse_decimal_type(v)
        return DecimalType(precision, scale)
    if v.lstrip().lower().startswith("geometry"):
        crs = _parse_geometry_type(v)
        return GeometryType(crs)
    if v.lstrip().lower().startswith("geography"):
        crs, algorithm = _parse_geography_type(v)
        return GeographyType(crs, algorithm)
    raise ValueError(f"Type not recognized: {v}")


def _parse_file_type(v: Any, field_id: int | None) -> Any:
    # A file derives its sub-field IDs from the ID of the field that holds it
    if isinstance(v, str) and v.lower() == "file":
        if field_id is None:
            raise ValueError("Cannot parse file type without an enclosing field ID")
        return FileType(field_id)
    return v


class IcebergType(IcebergBaseModel):
    """Base type for all Iceberg Types.

    Example:
        >>> str(IcebergType())
        'IcebergType()'
        >>> repr(IcebergType())
        'IcebergType()'
    """

    model_config = ConfigDict(polymorphic_serialization=True)

    @model_validator(mode="wrap")
    @classmethod
    def handle_primitive_type(cls, v: Any, handler: ValidatorFunctionWrapHandler) -> IcebergType:
        # Pydantic works mostly around dicts, and there seems to be something
        # by not serializing into a RootModel, might revisit this.
        if isinstance(v, str):
            # GeometryType/GeographyType inherit this validator, but their root values are
            # a CRS string (or CRS, algorithm tuple). If we try to parse those as type
            # strings here, we'd re-enter this validator (or raise) instead of letting
            # pydantic validate the raw root values.
            if cls.__name__ == "GeometryType" and not v.lstrip().lower().startswith("geometry"):
                return handler(v)
            if cls.__name__ == "GeographyType" and not v.lstrip().lower().startswith("geography"):
                return handler(v)
            if v.lower() == "file":
                raise ValidationError("Cannot parse file type without an enclosing field ID")

            return _parse_primitive_type(v)
        if isinstance(v, dict) and cls == IcebergType:
            complex_type = v.get("type")
            if complex_type == "list":
                _check_present(v, "element-required")
                return ListType(**v)
            if complex_type == "map":
                _check_present(v, "value-required")
                return MapType(**v)
            if complex_type == "struct":
                _check_present(v, "fields")
                return StructType(**v)
            return NestedField(**v)
        return handler(v)

    @property
    def is_primitive(self) -> bool:
        return isinstance(self, PrimitiveType)

    @property
    def is_struct(self) -> bool:
        return isinstance(self, StructType)

    def minimum_format_version(self) -> TableVersion:
        """Minimum Iceberg format version after which this type is supported."""
        return 1


# The keyword-only arguments of RootModel.model_dump are positional in IcebergBaseModel
class PrimitiveType(Singleton, IcebergRootModel[Any], IcebergType):  # ty: ignore[incompatible-method-override]
    """Base class for all Iceberg Primitive Types."""

    root: Any = Field()

    def __repr__(self) -> str:
        """Return the string representation of the PrimitiveType class."""
        return f"{type(self).__name__}()"

    def __str__(self) -> str:
        """Return the string representation of the PrimitiveType class."""
        return self.root


class FixedType(PrimitiveType):
    """A fixed data type in Iceberg.

    Example:
        >>> FixedType(8)
        FixedType(length=8)
        >>> FixedType(8) == FixedType(8)
        True
        >>> FixedType(19) == FixedType(25)
        False
    """

    root: int = Field()

    def __init__(self, length: int) -> None:
        super().__init__(root=length)

    @field_validator("root")
    @classmethod
    def check_length(cls, root: int) -> int:
        if root < 0:
            raise ValidationError(f"Fixed length must not be negative, got: {root}")
        return root

    @model_serializer
    def ser_model(self) -> str:
        return f"fixed[{self.root}]"

    def __len__(self) -> int:
        """Return the length of an instance of the FixedType class."""
        return self.root

    def __str__(self) -> str:
        """Return the string representation."""
        return f"fixed[{self.root}]"

    def __repr__(self) -> str:
        """Return the string representation of the FixedType class."""
        return f"FixedType(length={self.root})"

    def __getnewargs__(self) -> tuple[int]:
        """Pickle the FixedType class."""
        return (self.root,)


class DecimalType(PrimitiveType):
    """A decimal data type in Iceberg.

    Example:
        >>> DecimalType(32, 3)
        DecimalType(precision=32, scale=3)
        >>> DecimalType(8, 3) == DecimalType(8, 3)
        True
    """

    root: tuple[int, int]

    def __init__(self, precision: int, scale: int) -> None:
        super().__init__(root=(precision, scale))

    @model_validator(mode="after")
    def check_precision_and_scale(self) -> DecimalType:
        precision = getattr(self, "precision", None) or self.root[0]
        scale = getattr(self, "scale", None) or self.root[1]

        if not (1 <= precision <= 38):
            raise ValidationError(f"Decimal precision must be between 1 and 38 (inclusive), got: {precision}")
        if not (0 <= scale <= precision):
            raise ValidationError(f"Decimal scale must be between 0 and the precision {precision} (inclusive), got: {scale}")
        return self

    @model_serializer
    def ser_model(self) -> str:
        """Serialize the model to a string."""
        return f"decimal({self.precision}, {self.scale})"

    @property
    def precision(self) -> int:
        """Return the precision of the decimal."""
        return self.root[0]

    @property
    def scale(self) -> int:
        """Return the scale of the decimal."""
        return self.root[1]

    def __repr__(self) -> str:
        """Return the string representation of the DecimalType class."""
        return f"DecimalType(precision={self.precision}, scale={self.scale})"

    def __str__(self) -> str:
        """Return the string representation."""
        return f"decimal({self.precision}, {self.scale})"

    def __hash__(self) -> int:
        """Return the hash of the tuple."""
        return hash(self.root)

    def __getnewargs__(self) -> tuple[int, int]:
        """Pickle the DecimalType class."""
        return self.precision, self.scale

    def __eq__(self, other: object) -> bool:
        """Compare to root to another object."""
        return self.root == other.root if isinstance(other, DecimalType) else False


def _deserialize_default_value(v: Any, context: ValidationInfo) -> Any:
    if v is not None:
        from pyiceberg.conversions import from_json

        field_type = context.data.get("field_type")
        # The spec does not allow non-null defaults for these types
        if isinstance(field_type, (UnknownType, GeometryType, GeographyType, FileType)):
            raise ValueError(f"Invalid default value for {field_type}: {v!r} (must be null)")
        return from_json(field_type, v)
    return None


DefaultValue = Annotated[L, BeforeValidator(_deserialize_default_value)]


class NestedField(IcebergType):
    """Represents a field of a struct, a map key, a map value, or a list element.

    This is where field IDs, names, docs, and nullability are tracked.

    Example:
        >>> str(NestedField(
        ...     field_id=1,
        ...     name='foo',
        ...     field_type=FixedType(22),
        ...     required=False,
        ... ))
        '1: foo: optional fixed[22]'
        >>> str(NestedField(
        ...     field_id=2,
        ...     name='bar',
        ...     field_type=LongType(),
        ...     is_optional=False,
        ...     doc="Just a long"
        ... ))
        '2: bar: required long (Just a long)'
        >>> str(NestedField(
        ...     field_id=3,
        ...     name='baz',
        ...     field_type="string",
        ...     required=True,
        ...     doc="A string field"
        ... ))
        '3: baz: required string (A string field)'
    """

    field_id: int = Field(alias="id")
    name: str = Field()
    field_type: IcebergType = Field(alias="type")
    required: bool = Field(default=False)
    doc: str | None = Field(default=None, repr=False)
    initial_default: DefaultValue | None = Field(alias="initial-default", default=None, repr=True)
    write_default: DefaultValue | None = Field(alias="write-default", default=None, repr=True)
    # The initial-default as bound literals hold it: days or microseconds for temporal types
    _initial_default_value: Any = PrivateAttr()

    @field_validator("field_type", mode="before")
    def convert_field_type(cls, v: Any, info: ValidationInfo) -> IcebergType:
        """Convert string values into IcebergType instances."""
        v = _parse_file_type(v, info.data.get("field_id"))
        if isinstance(v, str):
            try:
                return _parse_primitive_type(v)
            except ValueError as e:
                raise ValueError(f"Unsupported field type: '{v}'") from e
        return v

    @model_validator(mode="after")
    def check_unknown_optional(self) -> NestedField:
        if self.required and isinstance(self.field_type, UnknownType):
            raise ValueError(f"Cannot create required field with unknown type: {self.name}")
        return self

    def __init__(
        self,
        field_id: int | None = None,
        name: str | None = None,
        field_type: IcebergType | str | None = None,
        required: bool = False,
        doc: str | None = None,
        initial_default: Any | None = None,
        write_default: L | None = None,
        **data: Any,
    ):
        # We need an init when we want to use positional arguments, but
        # need also to support the aliases.
        data["id"] = data.get("id", field_id)
        data["name"] = name
        data["type"] = data.get("type", field_type)
        data["required"] = required
        data["doc"] = doc
        data["initial-default"] = data.get("initial-default", initial_default)
        data["write-default"] = data.get("write-default", write_default)
        super().__init__(**data)
        self._initial_default_value = None
        if self.initial_default is not None:
            from pyiceberg.expressions.literals import TimestampNanoLiteral, literal

            default_literal = (
                TimestampNanoLiteral(self.initial_default)
                if isinstance(self.field_type, (TimestampNanoType, TimestamptzNanoType))
                else literal(self.initial_default)
            )
            self._initial_default_value = default_literal.to(self.field_type).value

    @property
    def initial_default_value(self) -> Any:
        """The initial-default as bound literals hold it: days or microseconds for temporal types."""
        return self._initial_default_value

    @model_serializer()
    def serialize_model(self) -> dict[str, Any]:
        from pyiceberg.conversions import to_json

        fields = {
            "id": self.field_id,
            "name": self.name,
            "type": self.field_type,
            "required": self.required,
        }

        if self.doc is not None:
            fields["doc"] = self.doc
        if self.initial_default is not None:
            fields["initial-default"] = to_json(self.field_type, self.initial_default)
        if self.write_default is not None:
            fields["write-default"] = to_json(self.field_type, self.write_default)

        return fields

    def __str__(self) -> str:
        """Return the string representation of the NestedField class."""
        doc = "" if not self.doc else f" ({self.doc})"
        req = "required" if self.required else "optional"
        return f"{self.field_id}: {self.name}: {req} {self.field_type}{doc}"

    def __repr__(self) -> str:
        """Return the string representation of the NestedField class."""
        parts = [
            f"field_id={self.field_id}",
            f"name={self.name!r}",
            f"field_type={self.field_type!r}",
            f"required={self.required}",
        ]
        if self.initial_default is not None:
            parts.append(f"initial_default={self.initial_default!r}")
        if self.write_default is not None:
            parts.append(f"write_default={self.write_default!r}")

        return f"NestedField({', '.join(parts)})"

    def __getnewargs__(self) -> tuple[int, str, IcebergType, bool, str | None]:
        """Pickle the NestedField class."""
        return (self.field_id, self.name, self.field_type, self.required, self.doc)

    @property
    def optional(self) -> bool:
        return not self.required


class StructType(IcebergType):
    """A struct type in Iceberg.

    Example:
        >>> str(StructType(
        ...     NestedField(1, "required_field", StringType(), True),
        ...     NestedField(2, "optional_field", IntegerType())
        ... ))
        'struct<1: required_field: optional string, 2: optional_field: optional int>'
    """

    type: Literal["struct"] = Field(default="struct")
    fields: tuple[NestedField, ...] = Field(default_factory=tuple)
    _hash: int = PrivateAttr()

    def __init__(self, *fields: NestedField, **data: Any):
        # In case we use positional arguments, instead of keyword args
        if fields:
            data["fields"] = fields
        super().__init__(**data)
        self._hash = hash(self.fields)

    @field_validator("fields", mode="before")
    @classmethod
    def check_required_present(cls, fields: Any) -> Any:
        return _check_fields_required_present(fields)

    def field(self, field_id: int) -> NestedField | None:
        for field in self.fields:
            if field.field_id == field_id:
                return field
        return None

    def field_by_name(self, name: str, case_sensitive: bool = True) -> NestedField | None:
        """Return the field with the given name, or None when there is no such field.

        Raises:
            ValueError: When case_sensitive is False and two fields have names that differ only by case.
        """
        if case_sensitive:
            for field in self.fields:
                if field.name == name:
                    return field
        else:
            # Index every field first, as Java's caseInsensitiveField does, so any lookup fails on a collision
            fields_by_lower_name: dict[str, NestedField] = {}
            for field in self.fields:
                lower_name = field.name.lower()
                if (existing := fields_by_lower_name.get(lower_name)) is not None:
                    raise ValueError(f"Cannot build lower case index: {existing.name} and {field.name} collide")
                fields_by_lower_name[lower_name] = field
            return fields_by_lower_name.get(name.lower())
        return None

    def __str__(self) -> str:
        """Return the string representation of the StructType class."""
        return f"struct<{', '.join(map(str, self.fields))}>"

    def __repr__(self) -> str:
        """Return the string representation of the StructType class."""
        return f"StructType(fields=({', '.join(map(repr, self.fields))},))"

    def __len__(self) -> int:
        """Return the length of an instance of the StructType class."""
        return len(self.fields)

    def __getnewargs__(self) -> tuple[NestedField, ...]:
        """Pickle the StructType class."""
        return self.fields

    def __hash__(self) -> int:
        """Use the cache hash value of the StructType class."""
        return self._hash

    def __eq__(self, other: object) -> bool:
        """Compare the object if it is equal to another object."""
        return self.fields == other.fields if isinstance(other, StructType) else False


class ListType(IcebergType):
    """A list type in Iceberg.

    Example:
        >>> ListType(element_id=3, element_type=StringType(), element_required=True)
        ListType(element_id=3, element_type=StringType(), element_required=True)
    """

    type: Literal["list"] = Field(default="list")
    element_id: int = Field(alias="element-id")
    element_type: IcebergType = Field(alias="element")
    element_required: bool = Field(alias="element-required", default=True)
    _element_field: NestedField = PrivateAttr()
    _hash: int = PrivateAttr()

    def __init__(
        self, element_id: int | None = None, element: IcebergType | None = None, element_required: bool = True, **data: Any
    ):
        data["element-id"] = data.get("element-id", element_id)
        data["element"] = element or data["element_type"]
        data["element-required"] = data.get("element-required", element_required)
        super().__init__(**data)
        self._hash = hash(self.__getnewargs__())

    @field_validator("element_type", mode="before")
    @classmethod
    def convert_element_type(cls, v: Any, info: ValidationInfo) -> Any:
        return _parse_file_type(v, info.data.get("element_id"))

    @cached_property
    def element_field(self) -> NestedField:
        return NestedField(
            name="element",
            field_id=self.element_id,
            field_type=self.element_type,
            required=self.element_required,
        )

    def __str__(self) -> str:
        """Return the string representation of the ListType class."""
        return f"list<{self.element_type}>"

    def __getnewargs__(self) -> tuple[int, IcebergType, bool]:
        """Pickle the ListType class."""
        return (self.element_id, self.element_type, self.element_required)

    def __hash__(self) -> int:
        """Use the cache hash value of the StructType class."""
        return self._hash

    def __eq__(self, other: object) -> bool:
        """Compare the list type to another list type."""
        return self.element_field == other.element_field if isinstance(other, ListType) else False


class MapType(IcebergType):
    """A map type in Iceberg.

    Example:
        >>> MapType(key_id=1, key_type=StringType(), value_id=2, value_type=IntegerType(), value_required=True)
        MapType(key_id=1, key_type=StringType(), value_id=2, value_type=IntegerType(), value_required=True)
    """

    type: Literal["map"] = Field(default="map")
    key_id: int = Field(alias="key-id")
    key_type: IcebergType = Field(alias="key")
    value_id: int = Field(alias="value-id")
    value_type: IcebergType = Field(alias="value")
    value_required: bool = Field(alias="value-required", default=True)
    _hash: int = PrivateAttr()

    def __init__(
        self,
        key_id: int | None = None,
        key_type: IcebergType | None = None,
        value_id: int | None = None,
        value_type: IcebergType | None = None,
        value_required: bool = True,
        **data: Any,
    ):
        data["key-id"] = data.get("key-id", key_id)
        data["key"] = data.get("key", key_type)
        data["value-id"] = data.get("value-id", value_id)
        data["value"] = data.get("value", value_type)
        data["value-required"] = data.get("value-required", value_required)
        super().__init__(**data)
        self._hash = hash(self.__getnewargs__())

    @field_validator("key_type", mode="before")
    @classmethod
    def convert_key_type(cls, v: Any, info: ValidationInfo) -> Any:
        return _parse_file_type(v, info.data.get("key_id"))

    @field_validator("value_type", mode="before")
    @classmethod
    def convert_value_type(cls, v: Any, info: ValidationInfo) -> Any:
        return _parse_file_type(v, info.data.get("value_id"))

    @cached_property
    def key_field(self) -> NestedField:
        return NestedField(
            name="key",
            field_id=self.key_id,
            field_type=self.key_type,
            required=True,
        )

    @cached_property
    def value_field(self) -> NestedField:
        return NestedField(
            name="value",
            field_id=self.value_id,
            field_type=self.value_type,
            required=self.value_required,
        )

    def __str__(self) -> str:
        """Return the string representation of the MapType class."""
        return f"map<{self.key_type}, {self.value_type}>"

    def __getnewargs__(self) -> tuple[int, IcebergType, int, IcebergType, bool]:
        """Pickle the MapType class."""
        return (self.key_id, self.key_type, self.value_id, self.value_type, self.value_required)

    def __hash__(self) -> int:
        """Return the hash of the MapType."""
        return self._hash

    def __eq__(self, other: object) -> bool:
        """Compare the MapType to another object."""
        return (
            self.key_field == other.key_field and self.value_field == other.value_field if isinstance(other, MapType) else False
        )


class FileType(IcebergType):
    """A file type in Iceberg (v4+), storing a binary value inline or as a reference to an external file.

    The sub-fields are implicit and use the IDs that follow `base_id`, the ID of the field that holds this type.

    Example:
        >>> FileType(5)
        FileType(base_id=5)
        >>> str(FileType(5))
        'file'
        >>> tuple(field.field_id for field in FileType(5).fields)
        (6, 7, 8, 9, 10, 11)
    """

    base_id: int = Field()

    def __init__(self, base_id: int) -> None:
        super().__init__(base_id=base_id)

    @model_serializer
    def ser_model(self) -> str:
        """Serialize the model to a string."""
        return "file"

    @cached_property
    def fields(self) -> tuple[NestedField, ...]:
        """Return the sub-fields."""
        return (
            NestedField(self.base_id + 1, "uri", StringType(), required=False),
            NestedField(self.base_id + 2, "offset", LongType(), required=False),
            NestedField(self.base_id + 3, "size", LongType(), required=False),
            NestedField(self.base_id + 4, "content_type", StringType(), required=False),
            NestedField(self.base_id + 5, "checksum", StringType(), required=False),
            NestedField(self.base_id + 6, "inline", BinaryType(), required=False),
        )

    def __str__(self) -> str:
        """Return the string representation."""
        return "file"

    def __repr__(self) -> str:
        """Return the string representation of the FileType class."""
        return f"FileType(base_id={self.base_id})"

    def __getnewargs__(self) -> tuple[int]:
        """Pickle the FileType class."""
        return (self.base_id,)

    def __hash__(self) -> int:
        """Return the hash of the base ID."""
        return hash((FileType, self.base_id))

    def __eq__(self, other: object) -> bool:
        """Compare to another object."""
        return self.base_id == other.base_id if isinstance(other, FileType) else False

    def minimum_format_version(self) -> TableVersion:
        """File type requires Iceberg format version 4."""
        return 4


class BooleanType(PrimitiveType):
    """A boolean data type in Iceberg can be represented using an instance of this class.

    Example:
        >>> column_foo = BooleanType()
        >>> isinstance(column_foo, BooleanType)
        True
        >>> column_foo
        BooleanType()
    """

    root: Literal["boolean"] = Field(default="boolean")


class IntegerType(PrimitiveType):
    """An Integer data type in Iceberg can be represented using an instance of this class.

    Integers in Iceberg are 32-bit signed and can be promoted to Longs.

    Example:
        >>> column_foo = IntegerType()
        >>> isinstance(column_foo, IntegerType)
        True

    Attributes:
        max (int): The maximum allowed value for Integers, inherited from the canonical Iceberg implementation
            in Java (returns `2147483647`)
        min (int): The minimum allowed value for Integers, inherited from the canonical Iceberg implementation
            in Java (returns `-2147483648`)
    """

    root: Literal["int"] = Field(default="int")

    max: ClassVar[int] = 2147483647
    min: ClassVar[int] = -2147483648


class LongType(PrimitiveType):
    """A Long data type in Iceberg can be represented using an instance of this class.

    Longs in Iceberg are 64-bit signed integers.

    Example:
        >>> column_foo = LongType()
        >>> isinstance(column_foo, LongType)
        True
        >>> column_foo
        LongType()
        >>> str(column_foo)
        'long'

    Attributes:
        max (int): The maximum allowed value for Longs, inherited from the canonical Iceberg implementation
            in Java. (returns `9223372036854775807`)
        min (int): The minimum allowed value for Longs, inherited from the canonical Iceberg implementation
            in Java (returns `-9223372036854775808`)
    """

    root: Literal["long"] = Field(default="long")

    max: ClassVar[int] = 9223372036854775807
    min: ClassVar[int] = -9223372036854775808


class FloatType(PrimitiveType):
    """A Float data type in Iceberg can be represented using an instance of this class.

    Floats in Iceberg are 32-bit IEEE 754 floating points and can be promoted to Doubles.

    Example:
        >>> column_foo = FloatType()
        >>> isinstance(column_foo, FloatType)
        True
        >>> column_foo
        FloatType()

    Attributes:
        max (float): The maximum allowed value for Floats, inherited from the canonical Iceberg implementation
            in Java. (returns `3.4028235e38`)
        min (float): The minimum allowed value for Floats, inherited from the canonical Iceberg implementation
            in Java (returns `-3.4028235e38`)
    """

    max: ClassVar[float] = 3.4028235e38
    min: ClassVar[float] = -3.4028235e38

    root: Literal["float"] = Field(default="float")


class DoubleType(PrimitiveType):
    """A Double data type in Iceberg can be represented using an instance of this class.

    Doubles in Iceberg are 64-bit IEEE 754 floating points.

    Example:
        >>> column_foo = DoubleType()
        >>> isinstance(column_foo, DoubleType)
        True
        >>> column_foo
        DoubleType()
    """

    root: Literal["double"] = Field(default="double")


class DateType(PrimitiveType):
    """A Date data type in Iceberg can be represented using an instance of this class.

    Dates in Iceberg are calendar dates without a timezone or time.

    Example:
        >>> column_foo = DateType()
        >>> isinstance(column_foo, DateType)
        True
        >>> column_foo
        DateType()
    """

    root: Literal["date"] = Field(default="date")


class TimeType(PrimitiveType):
    """A Time data type in Iceberg can be represented using an instance of this class.

    Times in Iceberg have microsecond precision and are a time of day without a date or timezone.

    Example:
        >>> column_foo = TimeType()
        >>> isinstance(column_foo, TimeType)
        True
        >>> column_foo
        TimeType()
    """

    root: Literal["time"] = Field(default="time")


class TimestampType(PrimitiveType):
    """A Timestamp data type in Iceberg can be represented using an instance of this class.

    Timestamps in Iceberg have microsecond precision and include a date and a time of day without a timezone.

    Example:
        >>> column_foo = TimestampType()
        >>> isinstance(column_foo, TimestampType)
        True
        >>> column_foo
        TimestampType()
    """

    root: Literal["timestamp"] = Field(default="timestamp")


class TimestamptzType(PrimitiveType):
    """A Timestamptz data type in Iceberg can be represented using an instance of this class.

    Timestamptzs in Iceberg are stored as UTC and include a date and a time of day with a timezone.

    Example:
        >>> column_foo = TimestamptzType()
        >>> isinstance(column_foo, TimestamptzType)
        True
        >>> column_foo
        TimestamptzType()
    """

    root: Literal["timestamptz"] = Field(default="timestamptz")


class TimestampNanoType(PrimitiveType):
    """A TimestampNano data type in Iceberg can be represented using an instance of this class.

    TimestampNanos in Iceberg have nanosecond precision and include a date and a time of day without a timezone.

    Example:
        >>> column_foo = TimestampNanoType()
        >>> isinstance(column_foo, TimestampNanoType)
        True
        >>> column_foo
        TimestampNanoType()
    """

    root: Literal["timestamp_ns"] = Field(default="timestamp_ns")

    def minimum_format_version(self) -> TableVersion:
        return 3


class TimestamptzNanoType(PrimitiveType):
    """A TimestamptzNano data type in Iceberg can be represented using an instance of this class.

    TimestamptzNanos in Iceberg are stored as UTC and include a date and a time of day with a timezone.

    Example:
        >>> column_foo = TimestamptzNanoType()
        >>> isinstance(column_foo, TimestamptzNanoType)
        True
        >>> column_foo
        TimestamptzNanoType()
    """

    root: Literal["timestamptz_ns"] = Field(default="timestamptz_ns")

    def minimum_format_version(self) -> TableVersion:
        return 3


class StringType(PrimitiveType):
    """A String data type in Iceberg can be represented using an instance of this class.

    Strings in Iceberg are arbitrary-length character sequences and are encoded with UTF-8.

    Example:
        >>> column_foo = StringType()
        >>> isinstance(column_foo, StringType)
        True
        >>> column_foo
        StringType()
    """

    root: Literal["string"] = Field(default="string")


class UUIDType(PrimitiveType):
    """A UUID data type in Iceberg can be represented using an instance of this class.

    UUIDs in Iceberg are universally unique identifiers.

    Example:
        >>> column_foo = UUIDType()
        >>> isinstance(column_foo, UUIDType)
        True
        >>> column_foo
        UUIDType()
    """

    root: Literal["uuid"] = Field(default="uuid")


class BinaryType(PrimitiveType):
    """A Binary data type in Iceberg can be represented using an instance of this class.

    Binaries in Iceberg are arbitrary-length byte arrays.

    Example:
        >>> column_foo = BinaryType()
        >>> isinstance(column_foo, BinaryType)
        True
        >>> column_foo
        BinaryType()
    """

    root: Literal["binary"] = Field(default="binary")


class UnknownType(PrimitiveType):
    """An unknown data type in Iceberg can be represented using an instance of this class.

    Unknowns in Iceberg are used to represent data types that are not known at the time of writing.

    Example:
        >>> column_foo = UnknownType()
        >>> isinstance(column_foo, UnknownType)
        True
        >>> column_foo
        UnknownType()
    """

    root: Literal["unknown"] = Field(default="unknown")

    def minimum_format_version(self) -> TableVersion:
        return 3


class GeometryType(PrimitiveType):
    """A geometry data type in Iceberg (v3+) for storing spatial geometries.

    Geometries are stored as WKB (Well-Known Binary) at runtime. The CRS (Coordinate Reference System)
    parameter specifies the spatial reference system for the geometry values.

    Example:
        >>> column_foo = GeometryType()
        >>> isinstance(column_foo, GeometryType)
        True
        >>> column_foo
        GeometryType()
        >>> column_foo.crs
        'OGC:CRS84'
        >>> GeometryType("EPSG:4326")
        GeometryType(crs='EPSG:4326')
        >>> str(GeometryType("EPSG:4326"))
        'geometry(EPSG:4326)'
    """

    root: str = Field(default=DEFAULT_GEOMETRY_CRS)

    def __init__(self, crs: str = DEFAULT_GEOMETRY_CRS) -> None:
        super().__init__(root=crs)

    @model_serializer
    def ser_model(self) -> str:
        """Serialize the model to a string."""
        return f"geometry({self.crs})"

    @property
    def crs(self) -> str:
        """Return the CRS (Coordinate Reference System) of the geometry."""
        return self.root

    def __repr__(self) -> str:
        """Return the string representation of the GeometryType class."""
        if self.crs == DEFAULT_GEOMETRY_CRS:
            return "GeometryType()"
        return f"GeometryType(crs={self.crs!r})"

    def __str__(self) -> str:
        """Return the string representation."""
        return f"geometry({self.crs})"

    def __hash__(self) -> int:
        """Return the hash of the CRS."""
        return hash(self.root)

    def __getnewargs__(self) -> tuple[str]:
        """Pickle the GeometryType class."""
        return (self.crs,)

    def __eq__(self, other: object) -> bool:
        """Compare to another object."""
        return self.root == other.root if isinstance(other, GeometryType) else False

    def minimum_format_version(self) -> TableVersion:
        """Geometry type requires Iceberg format version 3."""
        return 3


class GeographyType(PrimitiveType):
    """A geography data type in Iceberg (v3+) for storing spatial geographies.

    Geographies are stored as WKB (Well-Known Binary) at runtime. The CRS (Coordinate Reference System)
    and algorithm parameters specify the spatial reference system and the algorithm used for
    geographic calculations.

    Example:
        >>> column_foo = GeographyType()
        >>> isinstance(column_foo, GeographyType)
        True
        >>> column_foo
        GeographyType()
        >>> column_foo.crs
        'OGC:CRS84'
        >>> column_foo.algorithm
        'spherical'
        >>> GeographyType("EPSG:4326", "spherical")
        GeographyType(crs='EPSG:4326')
        >>> str(GeographyType("EPSG:4326", "spherical"))
        'geography(EPSG:4326, spherical)'
    """

    root: tuple[str, str] = Field(default=(DEFAULT_GEOGRAPHY_CRS, DEFAULT_GEOGRAPHY_ALGORITHM))

    def __init__(self, crs: str = DEFAULT_GEOGRAPHY_CRS, algorithm: str = DEFAULT_GEOGRAPHY_ALGORITHM) -> None:
        super().__init__(root=(crs, algorithm))

    @field_validator("root")
    @classmethod
    def check_algorithm(cls, root: tuple[str, str]) -> tuple[str, str]:
        crs, algorithm = root
        if algorithm.lower() not in _GEOGRAPHY_ALGORITHMS:
            raise ValidationError(f"Invalid edge interpolation algorithm: {algorithm}")
        return crs, algorithm.lower()

    @model_serializer
    def ser_model(self) -> str:
        """Serialize the model to a string."""
        return f"geography({self.crs}, {self.algorithm})"

    @property
    def crs(self) -> str:
        """Return the CRS (Coordinate Reference System) of the geography."""
        return self.root[0]

    @property
    def algorithm(self) -> str:
        """Return the algorithm used for geographic calculations."""
        return self.root[1]

    def __repr__(self) -> str:
        """Return the string representation of the GeographyType class."""
        if self.crs == DEFAULT_GEOGRAPHY_CRS and self.algorithm == DEFAULT_GEOGRAPHY_ALGORITHM:
            return "GeographyType()"
        if self.algorithm == DEFAULT_GEOGRAPHY_ALGORITHM:
            return f"GeographyType(crs={self.crs!r})"
        return f"GeographyType(crs={self.crs!r}, algorithm={self.algorithm!r})"

    def __str__(self) -> str:
        """Return the string representation."""
        return f"geography({self.crs}, {self.algorithm})"

    def __hash__(self) -> int:
        """Return the hash of the tuple."""
        return hash(self.root)

    def __getnewargs__(self) -> tuple[str, str]:
        """Pickle the GeographyType class."""
        return self.crs, self.algorithm

    def __eq__(self, other: object) -> bool:
        """Compare to another object."""
        return self.root == other.root if isinstance(other, GeographyType) else False

    def minimum_format_version(self) -> TableVersion:
        """Geography type requires Iceberg format version 3."""
        return 3
