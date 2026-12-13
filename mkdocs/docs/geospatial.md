# Geospatial Types

PyIceberg can read `geometry` and `geography` columns from Iceberg tables.

## Overview

Iceberg v3 introduces native support for spatial data types:

- **`geometry(C)`**: Represents geometric shapes in a coordinate reference system (CRS)
- **`geography(C, A)`**: Represents geographic shapes with CRS and calculation algorithm

Both types store values as WKB (Well-Known Binary) bytes.

## Requirements

- An existing Iceberg table in format version 3 or later that contains geospatial columns. Create and populate the table with an engine that supports geospatial writes, such as Spark with geospatial support enabled.
- The scan example requires PyArrow and GeoArrow support. Install them with `pip install "pyiceberg[pyarrow,geoarrow]"`.

## Usage

### Reading an Existing Table

This example assumes the [default catalog](configuration.md#catalogs) contains an Iceberg table named `db.spatial_table` with `location` and `boundary` columns.

```python
from pyiceberg.catalog import load_catalog

catalog = load_catalog("default")
table = catalog.load_table("db.spatial_table")
spatial_data = table.scan(selected_fields=("location", "boundary")).to_arrow()
print(spatial_data.schema)
```

With the GeoArrow extra installed, the returned PyArrow table represents the geospatial columns as `geoarrow.wkb` extension types. Without `geoarrow-types`, converting the table schema to Arrow gives `large_binary` for geospatial columns. Scanning geospatial Parquet columns in that configuration can raise `ResolveError`.

### Declaring Columns

```python
from pyiceberg.schema import Schema
from pyiceberg.types import GeographyType, GeometryType, IntegerType, NestedField

# Schema with geometry and geography columns
schema = Schema(
    NestedField(1, "id", IntegerType(), required=True),
    NestedField(2, "location", GeometryType(), required=True),
    NestedField(3, "boundary", GeographyType(), required=False),
)
```

### Type Parameters

#### GeometryType

```python
# Default CRS (OGC:CRS84)
GeometryType()

# Custom CRS
GeometryType("EPSG:4326")
```

#### GeographyType

```python
# Default CRS (OGC:CRS84) and algorithm (spherical)
GeographyType()

# Custom CRS
GeographyType("EPSG:4326")

# Custom CRS and algorithm
GeographyType("EPSG:4326", "vincenty")
```

### String Type Syntax

Types can also be specified as strings in schema definitions:

```python
# Using string type names
NestedField(1, "point", "geometry", required=True)
NestedField(2, "region", "geography", required=True)

# With parameters
NestedField(3, "location", "geometry('EPSG:4326')", required=True)
NestedField(4, "boundary", "geography('EPSG:4326', 'vincenty')", required=True)
```

## Data Representation

Values are represented as WKB (Well-Known Binary) bytes at runtime:

```python
# Example: Point(0, 0) in WKB format
point_wkb = bytes.fromhex("010100000000000000000000000000000000000000")
```

## Current Limitations

1. **WKB/WKT Conversion**: Converting between WKB bytes and WKT strings requires external libraries (like Shapely). Leave geospatial column defaults unset when using PyIceberg, since those defaults require WKT conversion.

2. **Spatial Predicates**: Spatial filtering (e.g., ST_Contains, ST_Intersects) is not yet supported for query pushdown.

3. **Bounds Metrics**: Geometry/geography columns do not currently contribute to data file bounds metrics.
