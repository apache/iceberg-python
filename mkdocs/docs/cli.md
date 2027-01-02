---
hide:
  - navigation
---

<!--
  - Licensed to the Apache Software Foundation (ASF) under one
  - or more contributor license agreements.  See the NOTICE file
  - distributed with this work for additional information
  - regarding copyright ownership.  The ASF licenses this file
  - to you under the Apache License, Version 2.0 (the
  - "License"); you may not use this file except in compliance
  - with the License.  You may obtain a copy of the License at
  -
  -   http://www.apache.org/licenses/LICENSE-2.0
  -
  - Unless required by applicable law or agreed to in writing,
  - software distributed under the License is distributed on an
  - "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  - KIND, either express or implied.  See the License for the
  - specific language governing permissions and limitations
  - under the License.
  -->

# Python CLI

Pyiceberg comes with a CLI that's available after installing the `pyiceberg` package.

You can pass the path to the Catalog using `--uri` and `--credential`. For REST catalogs, you can also set `--warehouse` to request a specific warehouse from the catalog service. It is still recommended to set up a `~/.pyiceberg.yaml` config as described in the [Catalog](configuration.md) section.

```sh
➜  pyiceberg --help
Usage: pyiceberg [OPTIONS] COMMAND [ARGS]...

Options:
  --version                       Show the version and exit.
  --catalog TEXT
  --verbose BOOLEAN
  --output [text|json]
  --log-level [debug|info|warning|error|critical]
                                  Set the logging level
  --ugi TEXT
  --uri TEXT
  --credential TEXT
  --warehouse TEXT
  --help                          Show this message and exit.

Commands:
  create            Operation to create a namespace.
  describe          Describe a namespace, a table, or a view.
  drop              Operations to drop a namespace or table.
  expire-snapshots  Expire snapshots on a table.
  files             Show file paths in the current snapshot's manifests.
  list              List tables or namespaces.
  list-refs         List all the refs in the provided table.
  list-views        List all views in a namespace.
  location          Return the location of the table.
  properties        Properties on tables/namespaces.
  rename            Rename a table.
  schema            Get the schema of the table.
  spec              Return the partition spec of the table.
  uuid              Return the UUID of the table.
  version           Print the installed pyiceberg package version.
```

The examples below use the default catalog. To use the named REST catalog from the [Python API configuration example](api.md#python-api), pass `--catalog rest` before the command.

```sh
➜  pyiceberg list
default
nyc
```

```sh
➜  pyiceberg list nyc
nyc.taxis
```

```sh
➜  pyiceberg describe nyc.taxis
Table format version  1
Metadata location     file:/.../nyc.db/taxis/metadata/00000-aa3a3eac-ea08-4255-b890-383a64a94e42.metadata.json
Table UUID            6cdfda33-bfa3-48a7-a09e-7abb462e3460
Last Updated          1661783158061
Partition spec        []
Sort order            []
Current schema        Schema, id=0
├── 1: VendorID: optional long
├── 2: tpep_pickup_datetime: optional timestamptz
├── 3: tpep_dropoff_datetime: optional timestamptz
├── 4: passenger_count: optional double
├── 5: trip_distance: optional double
├── 6: RatecodeID: optional double
├── 7: store_and_fwd_flag: optional string
├── 8: PULocationID: optional long
├── 9: DOLocationID: optional long
├── 10: payment_type: optional long
├── 11: fare_amount: optional double
├── 12: extra: optional double
├── 13: mta_tax: optional double
├── 14: tip_amount: optional double
├── 15: tolls_amount: optional double
├── 16: improvement_surcharge: optional double
├── 17: total_amount: optional double
├── 18: congestion_surcharge: optional double
└── 19: airport_fee: optional double
Current snapshot      Operation.APPEND: id=5937117119577207079, schema_id=0
Snapshots             Snapshots
└── Snapshot 5937117119577207079, schema 0: file:/.../nyc.db/taxis/metadata/snap-5937117119577207079-1-94656c4f-4c66-4600-a4ca-f30377300527.avro
Properties            owner                 root
write.format.default  parquet
```

For automation, use JSON output and a parser that preserves 64-bit integer values.
The output below is abbreviated and formatted for readability.

```sh
➜  pyiceberg --output json describe nyc.taxis
{
  "identifier": [
    "nyc",
    "taxis"
  ],
  "metadata_location": "file:/.../nyc.db/taxis/metadata/00000-aa3a3eac-ea08-4255-b890-383a64a94e42.metadata.json",
  "metadata": {
    "location": "file:/.../nyc.db/taxis",
    "table-uuid": "6cdfda33-bfa3-48a7-a09e-7abb462e3460",
    "last-updated-ms": 1661783158061,
    "last-column-id": 19,
    "schemas": [
      {
        "type": "struct",
        "fields": [
          {
            "id": 1,
            "name": "VendorID",
            "type": "long",
            "required": false
          },
...
          {
            "id": 19,
            "name": "airport_fee",
            "type": "double",
            "required": false
          }
        ],
        "schema-id": 0,
        "identifier-field-ids": []
      }
    ],
    "current-schema-id": 0,
    "partition-specs": [
      {
        "spec-id": 0,
        "fields": []
      }
    ],
    "default-spec-id": 0,
    "last-partition-id": 999,
    "properties": {
      "owner": "root",
      "write.format.default": "parquet"
    },
    "current-snapshot-id": 5937117119577207079,
    "snapshots": [
      {
        "snapshot-id": 5937117119577207079,
        "timestamp-ms": 1661783158061,
        "manifest-list": "file:/.../nyc.db/taxis/metadata/snap-5937117119577207079-1-94656c4f-4c66-4600-a4ca-f30377300527.avro",
        "summary": {
          "operation": "append",
          "spark.app.id": "local-1661783139151",
          "added-data-files": "1",
          "added-records": "2979431",
          "added-files-size": "46600777",
          "changed-partition-count": "1",
          "total-records": "2979431",
          "total-files-size": "46600777",
          "total-data-files": "1",
          "total-delete-files": "0",
          "total-position-deletes": "0",
          "total-equality-deletes": "0"
        },
        "schema-id": 0
      }
    ],
    "snapshot-log": [
      {
        "snapshot-id": "5937117119577207079",
        "timestamp-ms": 1661783158061
      }
    ],
    "metadata-log": [],
    "sort-orders": [
      {
        "order-id": 0,
        "fields": []
      }
    ],
    "default-sort-order-id": 0,
    "refs": {
      "main": {
        "snapshot-id": 5937117119577207079,
        "type": "branch"
      }
    },
    "format-version": 1,
    "schema": {
      "type": "struct",
      "fields": [
        {
          "id": 1,
          "name": "VendorID",
          "type": "long",
          "required": false
        },
...
        {
          "id": 19,
          "name": "airport_fee",
          "type": "double",
          "required": false
        }
      ],
      "schema-id": 0,
      "identifier-field-ids": []
    },
    "partition-spec": []
  }
}
```

You can also add, update or remove properties on tables or namespaces:

```sh
➜  pyiceberg properties set table nyc.taxis write.metadata.delete-after-commit.enabled true
Set write.metadata.delete-after-commit.enabled=true on nyc.taxis

➜  pyiceberg properties get table nyc.taxis
write.metadata.delete-after-commit.enabled  true

➜  pyiceberg properties remove table nyc.taxis write.metadata.delete-after-commit.enabled
Property write.metadata.delete-after-commit.enabled removed from nyc.taxis

➜  pyiceberg properties get table nyc.taxis write.metadata.delete-after-commit.enabled
Could not find property write.metadata.delete-after-commit.enabled on nyc.taxis
```

You can drop a table from the catalog:

```sh
➜  pyiceberg drop table nyc.taxis
Dropped table: nyc.taxis
```

To request purge for the underlying table files through the configured catalog, pass `--purge`:

```sh
➜  pyiceberg drop table nyc.taxis --purge
Dropped table: nyc.taxis (purge requested)
```

For catalogs that support views, you can also list, describe, and drop views:

```sh
➜  pyiceberg list-views nyc
nyc.taxi_trips

➜  pyiceberg describe --entity view nyc.taxi_trips
View format version  1
Metadata location    s3://warehouse/nyc/taxi_trips/metadata/00001-b3a9c6e2-6c1f-4e47-9d4f-2f9a1d0e5c7b.metadata.json
View UUID            fa6506c3-7681-40c8-86dc-e36561f83385
Location             s3://warehouse/nyc/taxi_trips
Current version      1
Current schema       Schema, id=1
                     ├── 1: VendorID: optional long
                     └── 2: trip_distance: optional double
SQL                  SQL representations
                     └── spark: SELECT VendorID, trip_distance FROM nyc.taxis
Properties           comment  Taxi trip distances

➜  pyiceberg drop view nyc.taxi_trips
Dropped view: nyc.taxi_trips
```

## Inspect snapshot files

By default, `files` shows the current snapshot, its manifests, and the file paths in each manifest.
Use `--history` to include every snapshot still in the table metadata. The same path can appear in multiple snapshots.

```sh
pyiceberg files nyc.taxis
pyiceberg --output json files --history nyc.taxis
```

Both text and JSON output include paths from manifest entries marked as deleted.
For example, after deleting all rows, you may still see the old file path in the current snapshot.
To list only live data files, use `table.inspect.data_files()` in the [Python API](api.md#files).

## Expire snapshots

Expire snapshots from table metadata by snapshot ID, by timestamp, or both (underlying data files are not deleted). `--older-than` skips branch heads and tagged snapshots; passing a protected snapshot ID to `--snapshot-id` raises an error. Timestamps without a timezone offset are interpreted as local time; include an offset or `Z` for UTC.

```sh
➜  pyiceberg expire-snapshots nyc.taxis --snapshot-id 5937117119577207079
Snapshot with ID 5937117119577207079 is protected and cannot be expired.
```

To expire older, unprotected snapshots by ID or by timestamp:

```sh
➜  pyiceberg expire-snapshots nyc.taxis --snapshot-id 1111111111111111111 --snapshot-id 2222222222222222222
Expired snapshots on nyc.taxis

➜  pyiceberg expire-snapshots nyc.taxis --older-than 2024-01-01T00:00:00Z
Expired snapshots on nyc.taxis
```
