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

# Configuration

## Setting Configuration Values

There are three ways to pass in configuration:

- Using the `.pyiceberg.yaml` configuration file (Recommended)
- Through environment variables
- By passing in credentials through the CLI or the Python API

The configuration file can be stored in either the directory specified by the `PYICEBERG_HOME` environment variable, the home directory, or current working directory (in this order).

To change the path searched for the `.pyiceberg.yaml`, you can overwrite the `PYICEBERG_HOME` environment variable.

Another option is through environment variables:

```sh
export PYICEBERG_CATALOG__DEFAULT__URI=thrift://localhost:9083
export PYICEBERG_CATALOG__DEFAULT__S3__ACCESS_KEY_ID=username
export PYICEBERG_CATALOG__DEFAULT__S3__SECRET_ACCESS_KEY=password
```

The environment variable picked up by Iceberg starts with `PYICEBERG_` and then follows the yaml structure below, where a double underscore `__` represents a nested field, and the underscore `_` is converted into a dash `-`.

For example, `PYICEBERG_CATALOG__DEFAULT__S3__ACCESS_KEY_ID`, sets `s3.access-key-id` on the `default` catalog. A catalog whose name has an underscore is configured the same way: `PYICEBERG_CATALOG__MY_CATALOG__URI` sets `uri` on `my_catalog`, unless the configuration file defines a catalog `my-catalog`.

## Manifest Caching

PyIceberg caches `ManifestFile` objects locally and uses an LRU policy to bound the cache size. By default, up to `128`
distinct manifest files are retained.

You can tune the `manifest-cache-size` configuration in `.pyiceberg.yaml`:

```yaml
manifest-cache-size: 256
```

Permitted values: any non-negative integer. Set the value to `0` to disable manifest caching entirely.

You can also set it with the `PYICEBERG_MANIFEST_CACHE_SIZE` environment variable:

```sh
export PYICEBERG_MANIFEST_CACHE_SIZE=256
```

The memory used by this cache depends on the size and number of distinct manifests your workload touches. Lower the value
if you want a tighter memory bound, or call `clear_manifest_cache()` to proactively release cached manifest metadata in
long-lived processes.

## Tables

Iceberg tables support table properties to configure table behavior.

### Write options

| Key                                      | Options                            | Default                    | Description                                                                                                                                          |
|------------------------------------------|------------------------------------|----------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------|
| `write.parquet.compression-codec`        | `{uncompressed,zstd,gzip,snappy,lz4,brotli}` | zstd                       | Sets the Parquet compression codec. PyArrow writes `LZ4_RAW` when `lz4` is selected.                                                                 |
| `write.parquet.compression-level`        | Integer                            | null                       | Parquet compression level for the codec. If not set, it is up to PyIceberg. Only used for `gzip`, `brotli` and `zstd`                                |
| `write.parquet.row-group-limit`          | Number of rows                     | 1048576                    | The upper bound of the number of entries within a single row group                                                                                   |
| `write.parquet.page-size-bytes`          | Size in bytes                      | 1MB                        | Set a target threshold for the approximate encoded size of data pages within a column chunk                                                          |
| `write.parquet.page-row-limit`           | Number of rows                     | 20000                      | Maximum number of rows per Parquet data page. Requires PyArrow 23.0 or later.                                                                          |
| `write.parquet.page-index-enabled`       | Boolean                            | True                       | Write Parquet column and offset indexes so readers can skip non-matching pages during predicate evaluation. Set to false to disable                     |
| `write.parquet.dict-size-bytes`          | Size in bytes                      | 2MB                        | Set the dictionary page size limit per row group                                                                                                     |
| `write.target-file-size-bytes`           | Size in bytes                      | 536870912 (512MB)          | Target size of generated data files. Measured in uncompressed in-memory Arrow bytes, so files on disk are typically smaller after compression         |
| `write.format.default`                   | `{parquet}`                        | parquet                    | File format for data files written by PyIceberg. Only Parquet is supported                                                                           |
| `write.delete.mode`                      | `{copy-on-write,merge-on-read}`    | copy-on-write              | PyIceberg uses copy-on-write. Setting `merge-on-read` emits a warning when `delete()`, `overwrite()`, or `dynamic_partition_overwrite()` performs a delete. |
| `write.manifest.compression-codec`       | `{uncompressed,gzip,zstd,snappy}`  | gzip                       | Compression codec for manifest files and manifest lists. For `snappy`, install with `pip install pyiceberg[snappy]`                                  |
| `write.avro.compression-codec`           | `{uncompressed,gzip,zstd,snappy}`  |                            | Compression codec for Avro data files (not written by PyIceberg). Falling back to it for manifests when `write.manifest.compression-codec` is unset is deprecated |
| `write.metadata.metrics.default`         | `{none,counts,truncate(N),full}`   | truncate(16)               | Default column metrics for data files: `none` records only column sizes, `counts` adds value and null counts, `full` adds lower/upper bounds, and `truncate(N)` truncates string and binary bounds to N characters or bytes. Applies to nested fields as well. Source columns of order-preserving sort fields collect bounds even with `none` or `counts`, unless they have a `write.metadata.metrics.column` override |
| `write.metadata.metrics.column.{column-name}` | `{none,counts,truncate(N),full}` | (value of `write.metadata.metrics.default`) | Overrides `write.metadata.metrics.default` for a single column. Use the dot-separated name for nested fields. Source columns of order-preserving partition fields always use `full` |
| `write.metadata.metrics.max-inferred-column-defaults` | Integer                 | 100                        | Maximum number of columns that get `write.metadata.metrics.default` when it is not configured explicitly. Further columns use `none` unless they have a `write.metadata.metrics.column` override. Source columns of order-preserving partition fields, and of order-preserving sort fields without such an override, collect bounds even past this limit |
| `write.summary.partition-limit`          | Integer                            | 0                          | Maximum number of changed partitions for which per-partition summaries are included in the snapshot summary. Above the limit, all per-partition summaries are omitted. Whenever partitions change, `changed-partition-count` is recorded regardless of this limit. The default of `0` disables per-partition summaries. |
| `write.metadata.previous-versions-max`   | Integer                            | 100                        | The max number of previous version metadata files to keep before deleting after commit.                                                              |
| `write.metadata.delete-after-commit.enabled` | Boolean                        | False                      | Whether to automatically delete old *tracked* metadata files after each table commit. It will retain a number of the most recent metadata files, which can be set using property `write.metadata.previous-versions-max`. |
| `write.metadata.compression-codec`       | `{none,gzip}`                      | none                       | Compression for the table metadata files that PyIceberg writes. `gzip` names new metadata files `*.gz.metadata.json` and gzips them. |
| `write.object-storage.enabled`           | Boolean                            | False                      | Enables the [`ObjectStoreLocationProvider`](configuration.md#object-store-location-provider) that adds a hash component to file paths. |
| `write.object-storage.partitioned-paths` | Boolean                            | True                       | Controls whether [partition values are included in file paths](configuration.md#partition-exclusion) when object storage is enabled                  |
| `write.py-location-provider.impl`        | String of form `module.ClassName`  | null                       | Optional, [custom `LocationProvider`](configuration.md#loading-a-custom-location-provider) implementation                                            |
| `write.data.path`                        | String pointing to location        | `{metadata.location}/data` | Sets the location under which data is written.                                                                                                       |
| `write.metadata.path`                    | String pointing to location        | `{metadata.location}/metadata` | Sets the location under which metadata is written.                                                                                                                                                                  |

### Table behavior options

| Key                                  | Options             | Default       | Description                                                 |
| ------------------------------------ | ------------------- | ------------- | ----------------------------------------------------------- |
| `commit.manifest.target-size-bytes`  | Size in bytes       | 8388608 (8MB) | Target size when merging manifest files                     |
| `commit.manifest.min-count-to-merge` | Number of manifests | 100           | Minimum number of manifests to accumulate before merging    |
| `commit.manifest-merge.enabled`      | Boolean             | True          | Controls whether to automatically merge manifests on writes |

<!-- prettier-ignore-start -->

!!! note "Append modes"
    PyIceberg defaults to [merge append](api.md#write-to-a-table) to keep manifest metadata compact. Set `commit.manifest-merge.enabled` to `False` on a table to use fast append, which writes less metadata during each commit but accumulates more manifests over time.

<!-- prettier-ignore-end -->

### Commit retry options

When a concurrent commit is detected, PyIceberg automatically retries the operation with exponential backoff. If the retry detects a real data conflict (e.g. concurrent deletes on the same partition), it raises `ValidationException` instead of retrying.

| Key                              | Options          | Default   | Description                                                        |
| -------------------------------- | ---------------- | --------- | ------------------------------------------------------------------ |
| `commit.retry.num-retries`       | Integer          | 4         | Maximum number of retry attempts after a commit conflict            |
| `commit.retry.min-wait-ms`      | Integer (ms)     | 100       | Minimum wait time before the first retry                            |
| `commit.retry.max-wait-ms`      | Integer (ms)     | 60000     | Maximum wait time between retries (caps exponential backoff)        |
| `commit.retry.total-timeout-ms` | Integer (ms)     | 1800000   | Total time allowed for all retry attempts before giving up          |

### Isolation level options

These properties control conflict detection behavior during concurrent writes.

| Key                              | Options                          | Default      | Description                                                                                     |
| -------------------------------- | -------------------------------- | ------------ | ----------------------------------------------------------------------------------------------- |
| `write.delete.isolation-level`   | `{serializable,snapshot}`        | serializable | Isolation level for delete operations. Under `serializable`, concurrent appends to affected partitions cause `ValidationException`. Under `snapshot`, only conflicting deletes are rejected. |
| `write.update.isolation-level`   | `{serializable,snapshot}`        | serializable | Isolation level for overwrite operations. Same semantics as `write.delete.isolation-level`.      |

### Scan options

PyIceberg reads these settings only from `table.scan(options={"key": "value"})`. Pass each value as a string.

| Key                            | Options          | Default | Description                                                                 |
| ------------------------------ | ---------------- | ------- | --------------------------------------------------------------------------- |
| `read.residual-cache.max-size` | Positive integer | 128     | Maximum number of residual filters cached during client-side scan planning. |

A residual filter is the part of the row filter that still needs to be evaluated against rows in a file after checking its partition.
The following scan allows up to `256` cached entries.

```python
scan = table.scan(
    row_filter="region = 'us-east-1' and amount > 100",
    options={"read.residual-cache.max-size": "256"},
)
```

## FileIO

Iceberg works with the concept of a FileIO which is a pluggable module for reading, writing, and deleting files. By default, PyIceberg will try to initialize the FileIO that's suitable for the scheme (`s3://`, `gs://`, etc.) and will use the first one that's installed.

- **s3**, **s3a**, **s3n**: `PyArrowFileIO`, `FsspecFileIO`
- **gs**: `PyArrowFileIO`
- **file**: `PyArrowFileIO`
- **hdfs**: `PyArrowFileIO`
- **abfs**, **abfss**: `FsspecFileIO`
- **oss**: `PyArrowFileIO`
- **cos**, **cosn**: `PyArrowFileIO`
- **hf**: `FsspecFileIO`

You can also set the FileIO explicitly:

| Key        | Example                          | Description                                                                                     |
| ---------- | -------------------------------- | ----------------------------------------------------------------------------------------------- |
| py-io-impl | pyiceberg.io.fsspec.FsspecFileIO | Sets the FileIO explicitly to an implementation, and will fail explicitly if it can't be loaded or isn't a subclass of `FileIO` |

For the FileIO there are several configuration options available:

### S3

<!-- markdown-link-check-disable -->

| Key                         | Example                    | Description                                                                                                                                                                                                                                                 |
|-----------------------------|----------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| s3.endpoint                 | <https://10.0.19.25/>      | Configure an alternative endpoint of the S3 service for the FileIO to access. This could be used to use S3FileIO with any s3-compatible object storage service that has a different endpoint, or access a private S3 endpoint in a virtual private cloud.               |
| s3.access-key-id            | admin                      | Configure the static access key id used to access the FileIO.                                                                                                                                                                                                           |
| s3.secret-access-key        | password                   | Configure the static secret access key used to access the FileIO.                                                                                                                                                                                                       |
| s3.session-token            | AQoDYXdzEJr...             | Configure the static session token used to access the FileIO.                                                                                                                                                                                                           |
| s3.profile-name             | default                    | Configure the AWS profile used to access the S3 FileIO (only supported by `FsspecFileIO` currently).                                                                                                                                                                    |
| s3.role-session-name        | session                    | An optional identifier for the assumed role session.                                                                                                                                                                                                                    |
| s3.role-arn                 | arn:aws:...                | AWS Role ARN. If provided instead of access_key and secret_key, temporary credentials will be fetched by assuming this role.                                                                                                                                            |
| s3.signer                   | bearer                     | Configure the signature version of the FileIO.                                                                                                                                                                                                                          |
| s3.signer.uri               | <http://my.signer:8080/s3> | Deprecated. Configure the remote signing URI if it differs from the catalog URI. Remote signing is only implemented for `FsspecFileIO`.                                                                                                                                 |
| s3.signer.endpoint          | v1/main/s3-sign            | Deprecated. Configure the remote signing endpoint. Remote signing is only implemented for `FsspecFileIO`.                                                                                                                                                               |
| signer.uri                  | <http://my.signer:8080/s3> | Deprecated. Configure the remote signing URI if it differs from the catalog URI. Remote signing is only implemented for `FsspecFileIO`.                                                                                                                                 |
| signer.endpoint             | v1/main/s3-sign            | Deprecated. Configure the remote signing endpoint, as a path relative to `signer.uri` or an absolute URI. Remote signing is only implemented for `FsspecFileIO`. The default is the signing endpoint of the table if the REST catalog lists it, else v1/aws/s3/sign.    |
| s3.region                   | us-west-2                  | Configure the default region used to initialize an `S3FileSystem`. `PyArrowFileIO` attempts to automatically tries to resolve the region if this isn't set (only supported for AWS S3 Buckets).                                                                         |
| s3.resolve-region           | False                      | Only supported for `PyArrowFileIO`, when enabled, it will always try to resolve the location of the bucket (only supported for AWS S3 Buckets).                                                                                                                         |
| s3.proxy-uri                | <http://my.proxy.com:8080> | Configure the proxy server to be used by the FileIO.                                                                                                                                                                                                                    |
| http-client.proxy-endpoint  | <http://my.proxy.com:8080> | Java-compatible alias for `s3.proxy-uri`.                                                                                                                                                                                                                               |
| s3.connect-timeout          | 60.0                       | Configure socket connection timeout, in seconds.                                                                                                                                                                                                                        |
| s3.request-timeout          | 60.0                       | Configure socket read timeouts on Windows and macOS, in seconds.                                                                                                                                                                                                        |
| http-client.type          | apache                     | Java-compatible HTTP client selection. Only controls which timeout keys are applied: `apache` (the default) or `urlconnection`.                                                                                                                                         |
| http-client.apache.connection-timeout-ms         | 60000 | Java-compatible alias for `s3.connect-timeout`, in milliseconds. Applied when `http-client.type` is `apache` (the default). |
| http-client.apache.socket-timeout-ms             | 60000 | Java-compatible alias for `s3.request-timeout`, in milliseconds. Applied when `http-client.type` is `apache` (the default). |
| http-client.urlconnection.connection-timeout-ms  | 60000 | Java-compatible alias for `s3.connect-timeout`, in milliseconds. Applied when `http-client.type` is `urlconnection`. |
| http-client.urlconnection.socket-timeout-ms      | 60000 | Java-compatible alias for `s3.request-timeout`, in milliseconds. Applied when `http-client.type` is `urlconnection`. |
| s3.force-virtual-addressing | False                      | Whether to use virtual addressing of buckets. If true, then virtual addressing is always enabled. If false, then virtual addressing is only enabled if endpoint_override is empty. This can be used for non-AWS backends that only support virtual hosted-style access. |
| s3.path-style-access        | False                      | When true, `FsspecFileIO` uses path-style access unless `s3.force-virtual-addressing` is true, and `PyArrowFileIO` uses it only with a custom `s3.endpoint`.                                                                                                         |
| s3.retry-strategy-impl      | None                       | Ability to set a custom S3 retry strategy. A full path to a class needs to be given that extends the [S3RetryStrategy](https://github.com/apache/arrow/blob/639201bfa412db26ce45e73851432018af6c945e/python/pyarrow/_s3fs.pyx#L110) base class.                         |
| s3.anonymous                | True                       | Configure whether to use anonymous connection. If False (default), uses key/secret if configured or boto's credential resolver.                                                                                                                                         |
| s3.server-side-encryption   | aws:kms                    | Configure server-side encryption (e.g. `AES256` or `aws:kms`). Only supported by `FsspecFileIO`.                                                                                                                                     |
| s3.sse-kms-key-id           | alias/my-key               | Configure the SSE-KMS key id (or ARN) for multipart uploads. Only supported by `FsspecFileIO`.                                                                                                                                                               |
| s3.sse.type                 | kms                        | Java-compatible server-side encryption type (`s3`, `kms`, `dsse-kms`, or `none`). Ignored with a warning by `PyArrowFileIO`. Only supported by `FsspecFileIO`.                                                                                                 |
| s3.sse.key                  | alias/my-key               | Java-compatible SSE-KMS key id (or ARN) used with `s3.sse.type=kms` or `dsse-kms`. Only supported by `FsspecFileIO`.                                                                                                                                          |
| s3.ssl.ca-cert              | /etc/ssl/certs/ca.pem      | Path to a CA certificate bundle used to verify TLS connections to the S3 endpoint. Only supported by `PyArrowFileIO`, and requires pyarrow 21.0.0 or later. |
| s3.allow-delayed-open       | True                       | Whether file-open methods may return before the object is actually opened. When enabled, writes of objects smaller than the multipart part size (10 MiB) are sent as a single `PutObject` request instead of a multipart upload (3 requests). Errors such as a missing bucket are then reported on write or close instead of on open. Only supported by `PyArrowFileIO`, and requires pyarrow 21.0.0 or later. |

<!-- markdown-link-check-enable-->

The `http-client.proxy-endpoint`, `http-client.type`, `http-client.*.connection-timeout-ms`, `http-client.*.socket-timeout-ms`, `s3.path-style-access`, and `s3.sse.*` keys are accepted for compatibility with Java configurations. When both a Java key and its native equivalent are set, the native key takes precedence. One exception: with `FsspecFileIO`, `s3.force-virtual-addressing=false` does not turn off the path-style access set by `s3.path-style-access=true`, since false only means virtual addressing is not forced. `http-client.type` selects which timeout keys are applied, matching Java.

Recent AWS SDKs, including botocore 1.36+ (used by `FsspecFileIO` through s3fs) and the AWS SDK for C++ bundled with recent PyArrow releases, add CRC-based integrity checksums to requests by default. Some S3-compatible object stores do not support these and reject writes, for example with `MissingContentLength` or `XAmzContentSHA256Mismatch`. In that case, set the following environment variables before creating the catalog, so that checksums are only sent and validated when an operation requires them:

```sh
export AWS_REQUEST_CHECKSUM_CALCULATION=when_required
export AWS_RESPONSE_CHECKSUM_VALIDATION=when_required
```

Tencent COS is S3-compatible and uses the same options with `PyArrowFileIO`. Use `cos://` or `cosn://` locations and set:

- `s3.endpoint` to the COS endpoint, for example `https://cos.ap-guangzhou.myqcloud.com`
- `s3.force-virtual-addressing` to `true`, since COS buckets created after January 2024 only accept virtual-hosted-style access
- `s3.region`, for example `ap-guangzhou`, since the automatic region lookup only works for AWS buckets

If COS rejects the default integrity checksums, set the environment variables described above.

### HDFS

<!-- markdown-link-check-disable -->

| Key                  | Example             | Description                                      |
| -------------------- | ------------------- | ------------------------------------------------ |
| hdfs.host            | namenode.example.com | HDFS hostname. Set the port with `hdfs.port`.     |
| hdfs.port            | 9000                | Configure the HDFS port to connect to.           |
| hdfs.user            | user                | Configure the HDFS username used for connection. |
| hdfs.kerberos_ticket | kerberos_ticket     | Configure the path to the Kerberos ticket cache. |

<!-- markdown-link-check-enable-->

### Azure Data lake

<!-- markdown-link-check-disable -->

| Key                               | Example                                                                                     | Description                                                                                                                                                                                                                                                                                                |
| --------------------------------- | ------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| adls.connection-string            | AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqF...;BlobEndpoint=<http://localhost/> | A [connection string](https://learn.microsoft.com/en-us/azure/storage/common/storage-configure-connection-string). This could be used to use FileIO with any adls-compatible object storage service that has a different endpoint (like [azurite](https://github.com/azure/azurite)).                      |
| `adls.connection-string.<host>`   | <https://account.dfs.core.windows.net>                                                      | The endpoint for the given host, matching Java. The key is the location host, for example `account.dfs.core.windows.net`. Only `https` endpoints without a path are supported, and `adls.connection-string` takes precedence when both are set.                                                            |
| adls.account-name                 | devstoreaccount1                                                                            | The account that you want to connect to                                                                                                                                                                                                                                                                    |
| adls.account-key                  | Eby8vdM02xNOcqF...                                                                          | The key to authentication against the account.                                                                                                                                                                                                                                                             |
| adls.auth.shared-key.account.name | devstoreaccount1                                                                            | Java-compatible alias for `adls.account-name`, used when `adls.account-name` is not set.                                                                                                                                                                                                                   |
| adls.auth.shared-key.account.key  | Eby8vdM02xNOcqF...                                                                          | Java-compatible alias for `adls.account-key`, used when `adls.account-key` is not set.                                                                                                                                                                                                                     |
| adls.sas-token                    | NuHOuuzdQN7VRM%2FOpOeqBlawRCA845IY05h9eu1Yte4%3D                                            | The shared access signature                                                                                                                                                                                                                                                                                |
| adls.tenant-id                    | ad667be4-b811-11ed-afa1-0242ac120002                                                        | The tenant-id                                                                                                                                                                                                                                                                                              |
| adls.client-id                    | ad667be4-b811-11ed-afa1-0242ac120002                                                        | The client-id                                                                                                                                                                                                                                                                                              |
| adls.client-secret                | oCA3R6P\*ka#oa1Sms2J74z...                                                                  | The client-secret                                                                                                                                                                                                                                                                                          |
| adls.account-host                 | accountname1.blob.core.windows.net                                                          | The storage account host. See [AzureBlobFileSystem](https://github.com/fsspec/adlfs/blob/adb9c53b74a0d420625b86dd00fbe615b43201d2/adlfs/spec.py#L125) for reference                                                                                                                                        |
| adls.blob-storage-authority       | .blob.core.windows.net                                                                      | The hostname[:port] of the Blob Service. Defaults to `.blob.core.windows.net`. Useful for connecting to a local emulator, like [azurite](https://github.com/azure/azurite). See [AzureFileSystem](https://arrow.apache.org/docs/python/filesystems.html#azure-storage-file-system) for reference           |
| adls.dfs-storage-authority        | .dfs.core.windows.net                                                                       | The hostname[:port] of the Data Lake Gen 2 Service. Defaults to `.dfs.core.windows.net`. Useful for connecting to a local emulator, like [azurite](https://github.com/azure/azurite). See [AzureFileSystem](https://arrow.apache.org/docs/python/filesystems.html#azure-storage-file-system) for reference |
| adls.blob-storage-scheme          | https                                                                                       | Either `http` or `https`. Defaults to `https`. Useful for connecting to a local emulator, like [azurite](https://github.com/azure/azurite). See [AzureFileSystem](https://arrow.apache.org/docs/python/filesystems.html#azure-storage-file-system) for reference                                           |
| adls.dfs-storage-scheme           | https                                                                                       | Either `http` or `https`. Defaults to `https`. Useful for connecting to a local emulator, like [azurite](https://github.com/azure/azurite). See [AzureFileSystem](https://arrow.apache.org/docs/python/filesystems.html#azure-storage-file-system) for reference                                           |
| adls.token                        | eyJ0eXAiOiJKV1QiLCJhbGci...                                                                 | Static access token for authenticating with ADLS. Used for OAuth2 flows.                                                                                                                                                                                                                                   |

<!-- markdown-link-check-enable-->

### Google Cloud Storage

<!-- markdown-link-check-disable -->

| Key                         | Example             | Description                                                                                                                                                                                                                                         |
| --------------------------- | ------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| gcs.project-id              | my-gcp-project      | Configure Google Cloud Project for GCS FileIO.                                                                                                                                                                                                      |
| gcs.oauth2.token            | ya29.dr.AfM...      | String representation of the access token used for temporary access.                                                                                                                                                                                |
| gcs.oauth2.token-expires-at | 1690971805918       | Configure expiration for credential generated with an access token. Milliseconds since epoch                                                                                                                                                        |
| gcs.access                  | read_only           | Configure client to have specific access. Must be one of 'read_only', 'read_write', or 'full_control'                                                                                                                                               |
| gcs.consistency             | md5                 | Configure the check method when writing files. Must be one of 'none', 'size', or 'md5'                                                                                                                                                              |
| gcs.cache-timeout           | 60                  | Configure the cache expiration time in seconds for object metadata cache                                                                                                                                                                            |
| gcs.requester-pays          | False               | Configure whether to use requester-pays requests                                                                                                                                                                                                    |
| gcs.user-project            | my-billing-project  | Configure the user project billed for requester-pays requests, used when `gcs.requester-pays` is not set explicitly.                                                                                                                                |
| gcs.session-kwargs          | {}                  | Configure a dict of parameters to pass on to aiohttp.ClientSession; can contain, for example, proxy settings.                                                                                                                                       |
| gcs.service.host            | <http://0.0.0.0:4443> | Configure an alternative endpoint for the GCS FileIO to access (format protocol://host:port) If not given, defaults to the value of environment variable "STORAGE_EMULATOR_HOST"; if that is not set either, will use the standard Google endpoint. |
| gcs.default-bucket-location | US                  | Configure the default location where buckets are created, like 'US' or 'EUROPE-WEST3'.                                                                                                                                                              |
| gcs.version-aware           | False               | Configure whether to support object versioning on the GCS bucket.                                                                                                                                                                                   |

<!-- markdown-link-check-enable-->

### Alibaba Cloud Object Storage Service (OSS)

<!-- markdown-link-check-disable -->

PyIceberg uses [S3FileSystem](https://arrow.apache.org/docs/python/generated/pyarrow.fs.S3FileSystem.html) class to connect to OSS bucket as the service is [compatible with S3 SDK](https://www.alibabacloud.com/help/en/oss/developer-reference/use-amazon-s3-sdks-to-access-oss) as long as the endpoint is addressed with virtual hosted style.

| Key                          | Example                                            | Description |
| ---------------------------- | -------------------------------------------------- | ----------- |
| s3.endpoint                  | <https://s3.oss-your-bucket-region.aliyuncs.com/>    | Configure an endpoint of the OSS service for the FileIO to access. Be sure to use S3 compatible endpoint as given in the example. |
| s3.access-key-id             | admin                                              | Configure the static access key id used to access the FileIO. |
| s3.secret-access-key         | password                                           | Configure the static secret access key used to access the FileIO. |
| s3.session-token             | AQoDYXdzEJr...                                     | Configure the static session token used to access the FileIO. |
| s3.force-virtual-addressing  | True                                               | Whether to use virtual addressing of buckets. This is set to `True` by default as OSS can only be accessed with virtual hosted style address. |
| s3.anonymous                 | True                                               | Configure whether to use anonymous connection. If False (default), uses key/secret if configured or standard AWS configuration methods. |

<!-- markdown-link-check-enable-->

### Tencent Cloud Object Storage (COS)

<!-- markdown-link-check-disable -->

Tencent Cloud Object Storage (COS) is S3-compatible and can be used with PyIceberg using the existing S3FileIO / PyArrowFileIO implementation.

| Key                  | Example                                  | Description |
| -------------------- | ---------------------------------------- | ----------- |
| s3.endpoint          | <https://cos.ap-guangzhou.myqcloud.com>    | Tencent COS S3-compatible endpoint |
| s3.access-key-id     | admin                                    | Access key for COS |
| s3.secret-access-key | password                                 | Secret key for COS |
| s3.session-token     | AQoDYXdzEJr...                           | Optional session token |

<!-- markdown-link-check-enable -->

### Hugging Face

<!-- markdown-link-check-disable -->

PyIceberg uses [`HfFileSystem`](https://huggingface.co/docs/huggingface_hub/guides/hf_file_system) (install with `pip install "pyiceberg[hf]"`) for `hf://` URIs, supporting both Hugging Face Datasets (`hf://datasets/<owner>/<dataset>/...`) and [Storage Buckets](https://huggingface.co/docs/hub/storage-buckets) (`hf://buckets/<owner>/<bucket>/...`).

| Key         | Example                  | Description                                                                                                       |
| ----------- | ------------------------ | ----------------------------------------------------------------------------------------------------------------- |
| hf.endpoint | <https://huggingface.co> | Configure the endpoint for Hugging Face                                                                           |
| hf.token    | hf_xxx                   | Hugging Face access token for repositories and Storage Buckets (optional if `HF_TOKEN` or `hf auth login` is set) |

For example, to use a Storage Bucket as an Iceberg warehouse with a local SQLite catalog, install both extras with `pip install "pyiceberg[hf,sql-sqlite]"`:

```py
from pyiceberg.catalog import load_catalog

catalog = load_catalog(
    "default",
    type="sql",
    uri="sqlite:///catalog.db",
    warehouse="hf://buckets/username/my-bucket/warehouse",
)
```

<!-- markdown-link-check-enable-->

## Location Providers

Apache Iceberg uses the concept of a `LocationProvider` to manage file paths for a table's data files. In PyIceberg, the
`LocationProvider` module is designed to be pluggable, allowing customization for specific use cases, and to additionally determine metadata file locations. The
`LocationProvider` for a table can be specified through table properties.

Both data file and metadata file locations can be customized by configuring the table properties [`write.data.path` and `write.metadata.path`](#write-options), respectively.

For more granular control, you can override the `LocationProvider`'s `new_data_location` and `new_metadata_location` methods to define custom logic for generating file paths. See [`Loading a Custom Location Provider`](configuration.md#loading-a-custom-location-provider).

PyIceberg defaults to the [`SimpleLocationProvider`](configuration.md#simple-location-provider) for managing file paths.

### Simple Location Provider

The `SimpleLocationProvider` provides paths prefixed by `{location}/data/`, where `location` comes from the [table metadata](https://iceberg.apache.org/spec/#table-metadata-fields). This can be overridden by setting [`write.data.path` table configuration](#write-options).

For example, a non-partitioned table might have a data file with location:

```txt
s3://bucket/ns/table/data/0000-0-5affc076-96a4-48f2-9cd2-d5efbc9f0c94-00001.parquet
```

When the table is partitioned, files under a given partition are grouped into a subdirectory, with that partition key
and value as the directory name - this is known as the *Hive-style* partition path format. For example, a table
partitioned over a string column `category` might have a data file with location:

```txt
s3://bucket/ns/table/data/category=orders/0000-0-5affc076-96a4-48f2-9cd2-d5efbc9f0c94-00001.parquet
```

### Object Store Location Provider

PyIceberg offers the `ObjectStoreLocationProvider`, and an optional [partition-exclusion](configuration.md#partition-exclusion)
optimization, designed for tables stored in object storage. For additional context and motivation concerning these configurations,
see their [documentation for Iceberg's Java implementation](https://iceberg.apache.org/docs/latest/aws/#object-store-file-layout).

When several files are stored under the same prefix, cloud object stores such as S3 often [throttle requests on prefixes](https://repost.aws/knowledge-center/http-5xx-errors-s3),
resulting in slowdowns. The `ObjectStoreLocationProvider` counteracts this by injecting deterministic hashes, in the form of binary directories,
into file paths, to distribute files across a larger number of object store prefixes.

Paths are prefixed by `{location}/data/`, where `location` comes from the [table metadata](https://iceberg.apache.org/spec/#table-metadata-fields), in a similar manner to the [`SimpleLocationProvider`](configuration.md#simple-location-provider). This can be overridden by setting [`write.data.path` table configuration](#write-options).

For example, a table partitioned over a string column `category` might have a data file with location: (note the additional binary directories)

```txt
s3://bucket/ns/table/data/0101/0110/1001/10110010/category=orders/0000-0-5affc076-96a4-48f2-9cd2-d5efbc9f0c94-00001.parquet
```

The `ObjectStoreLocationProvider` is enabled for a table by explicitly setting its `write.object-storage.enabled` table
property to `True`.

#### Partition Exclusion

When the `ObjectStoreLocationProvider` is used, the table property `write.object-storage.partitioned-paths`, which
defaults to `True`, can be set to `False` as an additional optimization for object stores. This omits partition keys and
values from data file paths *entirely* to further reduce key size. With it disabled, the same data file above would
instead be written to: (note the absence of `category=orders`)

```txt
s3://bucket/ns/table/data/1101/0100/1011/00111010-00000-0-5affc076-96a4-48f2-9cd2-d5efbc9f0c94-00001.parquet
```

#### Data Path Outside the Table Location

When `write.data.path` is outside the table location, for example a bucket shared by several tables, the names of the
table location's parent directory and of the table location follow the hash, as in the Java implementation, so that
the files of each table stay under their own prefix. For example, a table located at `s3://bucket/ns/table`, partitioned
over a string column `category`, with `write.data.path` set to `s3://data-bucket`, might have a data file with location:
(note `ns/table` after the binary directories)

```txt
s3://data-bucket/0101/0110/1001/10110010/ns/table/category=orders/00000-0-5affc076-96a4-48f2-9cd2-d5efbc9f0c94-00001.parquet
```

### Loading a Custom Location Provider

Similar to FileIO, a custom `LocationProvider` may be provided for a table by concretely subclassing the abstract base
class [`LocationProvider`](reference/pyiceberg/table/locations.md#pyiceberg.table.locations.LocationProvider).

The table property `write.py-location-provider.impl` should be set to the fully-qualified name of the custom
`LocationProvider` (i.e. `mymodule.MyLocationProvider`). Recall that a `LocationProvider` is configured per-table,
permitting different location provision for different tables. Note also that Iceberg's Java implementation uses a
different table property, `write.location-provider.impl`, for custom Java implementations.

An example, custom `LocationProvider` implementation is shown below.

```py
import uuid

class UUIDLocationProvider(LocationProvider):
    def __init__(self, table_location: str, table_properties: Properties):
        super().__init__(table_location, table_properties)

    def new_data_location(self, data_file_name: str, partition_key: Optional[PartitionKey] = None) -> str:
        # Can use any custom method to generate a file path given the partitioning information and file name
        prefix = f"{self.table_location}/{uuid.uuid4()}"
        return f"{prefix}/{partition_key.to_path()}/{data_file_name}" if partition_key else f"{prefix}/{data_file_name}"
```

## Catalogs

PyIceberg currently has native catalog type support for REST, SQL, Hive, Glue and DynamoDB.
Alternatively, you can also directly set the catalog implementation:

| Key             | Example                      | Description                                                                                      |
| --------------- | ---------------------------- | ------------------------------------------------------------------------------------------------ |
| type            | rest                         | Type of catalog, one of `rest`, `sql`, `hive`, `glue`, `dymamodb`. Default to `rest`             |
| py-catalog-impl | mypackage.mymodule.MyCatalog | Sets the catalog explicitly to an implementation, and will fail explicitly if it can't be loaded or isn't a subclass of `Catalog` |

### Metrics reporting

PyIceberg logs table commit reports by default. To use a custom reporter, set `py-metrics-reporter-impl` to the fully qualified Python class name in the catalog configuration.

```yaml
catalog:
  default:
    type: rest
    uri: http://rest-catalog/ws/
    py-metrics-reporter-impl: my_package.metrics.MyMetricsReporter
```

The class must subclass `pyiceberg.metrics.MetricsReporter`, provide a no-argument constructor, and implement `report(report)`. It can implement `initialize(properties)` to receive the catalog properties and `close()` to release resources when the catalog is closed.

### REST Catalog

```yaml
catalog:
  default:
    uri: http://rest-catalog/ws/
    credential: t-1234:secret

  default-mtls-secured-catalog:
    uri: https://rest-catalog/ws/
    ssl:
      client:
        cert: /absolute/path/to/client.crt
        key: /absolute/path/to/client.key
      cabundle: /absolute/path/to/cabundle.pem
```

`ssl.cabundle` takes precedence over the `REQUESTS_CA_BUNDLE` and `CURL_CA_BUNDLE` environment variables, which apply when it is not set.

<!-- markdown-link-check-disable -->

| Key                 | Example                          | Description                                                                                        |
| ------------------- | -------------------------------- | -------------------------------------------------------------------------------------------------- |
| uri                 | <https://rest-catalog/ws>        | URI identifying the REST Server                                                                    |
| warehouse           | myWarehouse                      | Warehouse location or identifier to request from the catalog service. May be used to determine server-side overrides, such as the warehouse location. |
| snapshot-loading-mode | refs                           | The snapshots to return in the body of the metadata. Setting the value to `all` would return the full set of snapshots currently valid for the table. Setting the value to `refs` would load all snapshots referenced by branches or tags. |
| `header.X-Iceberg-Access-Delegation` | `vended-credentials` | Signal to the server that the client supports delegated access via a comma-separated list of access mechanisms. The server may choose to supply access via any or none of the requested mechanisms. When using `vended-credentials`, the server provides temporary credentials to the client. When using `remote-signing`, the server signs requests on behalf of the client. (default: `vended-credentials`) |
| s3.remote-signing-enabled | false | Set to `false` to turn off S3 remote signing for this catalog, even when the server returns `s3.signer` in its config. Useful when the client already has its own S3 credentials. (default: `true`) |
| view-endpoints-supported | false                           | For backwards compatibility with older REST servers. Set to `true` if the server supports view endpoints but doesn't send the `endpoints` field in the ConfigResponse. |
| scan-planning-mode | client | When set to `server`, and the catalog advertises the plan-table-scan endpoint, `table.scan()` uses REST server-side scan planning. May be set by the client, returned by the catalog via `GET /v1/config` defaults/overrides, or returned per table in the `config` of the `loadTable` response. The `loadTable` value takes precedence over the catalog-level value, which lets a server request server-side planning only for specific tables. Async plans (`status=submitted`) are polled via `GET .../plan/{plan-id}` until terminal state (completed / failed / cancelled). |
| rest-scan-planning.poll-timeout-ms | 300000 | Maximum time to wait for an async scan plan to complete before failing (default: 5 minutes). |

When server-side planning returns `storage-credentials` on a completed plan, PyIceberg applies them to the scan-scoped FileIO (layered on top of the existing table/load-time IO properties) so planned data and delete files can be read using the creds vended by the server.

#### Retry and timeout

The REST Catalog uses `requests` with no retries and no timeout by default, so transient
5xx / network failures bubble up immediately and slow servers can hang the client indefinitely.
Set the `rest.client.*` catalog properties to opt in to a request timeout and a retry policy.
The property names mirror the Java REST client so a single catalog configuration can serve both.

```yaml
catalog:
  default:
    uri: http://rest-catalog/ws/
    rest.client.connection-timeout-ms: 5000  # connection timeout component in milliseconds
    rest.client.socket-timeout-ms: 60000     # read timeout component in milliseconds
    rest.client.max-retries: 5               # number of retry attempts on transient failures
    rest.client.retry-backoff-factor: 1.0    # exponential backoff between retries
```

| Key                                     | Example  | Description                                                                                                        |
| --------------------------------------- | -------- | ------------------------------------------------------------------------------------------------------------------ |
| rest.client.connection-timeout-ms       | 5000     | Connection timeout component in milliseconds. Must be positive.                                        |
| rest.client.socket-timeout-ms           | 60000    | Read timeout component in milliseconds. Must be positive.            |
| rest.client.max-retries                 | 5        | Number of retry attempts for transient failures. Must be non-negative.                                             |
| rest.client.retry-backoff-factor        | 1.0      | Backoff factor between retry attempts. Must be non-negative. See [`urllib3` Retry docs](https://urllib3.readthedocs.io/en/latest/reference/urllib3.util.html#urllib3.util.Retry) for the formula. |

PyIceberg adds the configured connection and socket timeout values and passes the sum to `requests`.
Requests uses that value for both the connection timeout and the time allowed between reads.
For example, the configuration above sets both timeouts to 65 seconds.

Retries are applied to idempotent methods
only (`GET`, `HEAD`, `OPTIONS`, `PUT`, `DELETE`) and to the transient HTTP status codes `429`, `500`,
`502`, `503`, `504`. Other failures are not retried.

When the server advertises `idempotency-key-lifetime` in its config response, mutating requests carry an
`Idempotency-Key` header and a `POST` that carries the key is retried as well, reusing the same key for
each retry. A `POST` without the key is not retried, except on `429`, or on `503` with a `Retry-After` header.
Retries of a keyed request stop once the next attempt would land after the advertised lifetime, since the
server may no longer recognize the key.

#### Headers in REST Catalog

To configure custom headers in REST Catalog, include them in the catalog properties with `header.<Header-Name>`. This
ensures that all HTTP requests to the REST service include the specified headers.

```yaml
catalog:
  default:
    uri: http://rest-catalog/ws/
    credential: t-1234:secret
    header.content-type: application/vnd.api+json
```

#### Authentication Options

##### Legacy OAuth2

Legacy OAuth2 Properties will be removed in PyIceberg 1.0 in place of pluggable AuthManager properties below

| Key                 | Example                          | Description                                                                                        |
| ------------------- | -------------------------------- | -------------------------------------------------------------------------------------------------- |
| oauth2-server-uri   | <https://auth-service/cc>        | Authentication URL to use for client credentials authentication (default: uri + 'v1/oauth/tokens') |
| token               | FEW23.DFSDF.FSDF                 | Bearer token value to use for `Authorization` header |
| credential          | client_id:client_secret          | Credential to use for OAuth2 credential flow when initializing the catalog                         |
| scope               | openid offline corpds:ds:profile | Desired scope of the requested security token (default : catalog)                                  |
| resource            | rest_catalog.iceberg.com         | URI for the target resource or service                                                             |
| audience            | rest_catalog                     | Logical name of target resource or service                                                         |

##### SigV4

| Key                 | Example                          | Description                                                                                        |
| ------------------- | -------------------------------- | -------------------------------------------------------------------------------------------------- |
| rest.sigv4-enabled  | true                             | Sign requests to the REST Server using AWS SigV4 protocol                                          |
| rest.signing-region | us-east-1                        | The region to use when SigV4 signing a request                                                     |
| rest.signing-name   | execute-api                      | The service signing name to use when SigV4 signing a request                                       |

##### Pluggable Authentication via AuthManager

The RESTCatalog supports pluggable authentication via the `auth` configuration block. This allows you to specify which how the access token will be fetched and managed for use with the HTTP requests to the RESTCatalog server. The authentication method is selected by setting the `auth.type` property, and additional configuration can be provided as needed for each method.

###### Supported Authentication Types

- `noop`: No authentication (no Authorization header sent).
- `basic`: HTTP Basic authentication.
- `oauth2`: OAuth2 client credentials flow.
- `custom`: Custom authentication manager (requires `auth.impl`).
- `google`: Google Authentication support
- `entra`: Microsoft Entra ID (Azure AD) authentication support

###### Configuration Properties

The `auth` block is structured as follows:

```yaml
catalog:
  default:
    type: rest
    uri: http://rest-catalog/ws/
    auth:
      type: <auth_type>
      <auth_type>:
        # Type-specific configuration
      impl: <custom_class_path>  # Only for custom auth
```

###### Property Reference

| Property         | Required | Description                                                                                     |
|------------------|----------|-------------------------------------------------------------------------------------------------|
| `auth.type`      | Yes      | The authentication type to use (`noop`, `basic`, `oauth2`, or `custom`).                       |
| `auth.impl`      | Conditionally | The fully qualified class path for a custom AuthManager. Required if `auth.type` is `custom`. |
| `auth.basic`     | If type is `basic` | Block containing `username` and `password` for HTTP Basic authentication.           |
| `auth.oauth2`    | If type is `oauth2` | Block containing OAuth2 configuration (see below).                                 |
| `auth.custom`    | If type is `custom` | Block containing configuration for the custom AuthManager.                          |
| `auth.google`    | If type is `google` | Block containing `credentials_path` to a service account file (if using). Will default to using Application Default Credentials. |
| `auth.entra`     | If type is `entra` | Block containing Entra ID configuration. Will default to using DefaultAzureCredential. |

###### Examples

No Authentication:

```yaml
auth:
  type: noop
```

Basic Authentication:

```yaml
auth:
  type: basic
  basic:
    username: myuser
    password: mypass
```

OAuth2 Authentication:

```yaml
auth:
  type: oauth2
  oauth2:
    client_id: my-client-id
    client_secret: my-client-secret
    token_url: https://auth.example.com/oauth/token
    scope: read
    refresh_margin: 60         # (optional) seconds before expiry to refresh
    expires_in: 3600           # (optional) fallback if server does not provide
```

Custom Authentication:

```yaml
auth:
  type: custom
  impl: mypackage.module.MyAuthManager
  custom:
    property1: value1
    property2: value2
```

###### Notes

- If `auth.type` is `custom`, you **must** specify `auth.impl` with the full class path to your custom AuthManager.
- If `auth.type` is not `custom`, specifying `auth.impl` is not allowed.
- The configuration block under each type (e.g., `basic`, `oauth2`, `custom`) is passed as keyword arguments to the corresponding AuthManager.

<!-- markdown-link-check-enable-->

#### Common Integrations & Examples

##### AWS Glue

```yaml
catalog:
  s3_tables_catalog:
    type: rest
    uri: https://glue.<region>.amazonaws.com/iceberg
    warehouse: <account-id>:s3tablescatalog/<table-bucket-name>
    rest.sigv4-enabled: true
    rest.signing-name: glue
    rest.signing-region: <region>
```

##### Unity Catalog

```yaml
catalog:
  unity_catalog:
    type: rest
    uri: https://<workspace-url>/api/2.1/unity-catalog/iceberg-rest
    warehouse: <uc-catalog-name>
    token: <databricks-pat-token>
```

##### R2 Data Catalog

```yaml
catalog:
  r2_catalog:
    type: rest
    uri: <r2-catalog-uri>
    warehouse: <r2-warehouse-name>
    token: <r2-token>
```

##### Lakekeeper

```yaml
catalog:
  lakekeeper_catalog:
    type: rest
    uri: <lakekeeper-catalog-uri>
    warehouse: <lakekeeper-warehouse-name>
    credential: <client-id>:<client-secret>
    oauth2-server-uri: http://localhost:30080/realms/<keycloak-realm-name>/protocol/openid-connect/token
    scope: lakekeeper
```

##### Apache Polaris

```yaml
catalog:
  polaris_catalog:
    type: rest
    uri: https://<account>.snowflakecomputing.com/polaris/api/catalog
    warehouse: <polaris-catalog-name>
    credential: <client-id>:<client-secret>
    header.X-Iceberg-Access-Delegation: vended-credentials
    scope: PRINCIPAL_ROLE:ALL
    token-refresh-enabled: true
    py-io-impl: pyiceberg.io.fsspec.FsspecFileIO
```

##### Apache Gravitino

```yaml
catalog:
  gravitino_catalog:
    type: rest
    uri: <gravitino-catalog-uri>
    header.X-Iceberg-Access-Delegation: vended-credentials
    auth:
      type: noop
```

##### GCP BigLake Metastore Catalog REST

```yaml
catalog:
  biglake_catalog:
    type: rest
    uri: https://biglake.googleapis.com/iceberg/v1/restcatalog
    warehouse: gs://<bucket-name>  # Use bq://projects/<gcp-project-id> for federation option (see docs)
    auth:
      type: google
    header.x-goog-user-project: <gcp-project-id>
    header.X-Iceberg-Access-Delegation: "" # For user-credentials authentication, set to empty string.
```

<!-- prettier-ignore-start -->

!!! Note "Metastore Authentication Models"
    If your BigLake Metastore catalog is configured for "user credentials" authentication instead of "vendor credentials", set the `header.X-Iceberg-Access-Delegation` header to an empty string as shown above.  Standard GCP Application Default Credentials (ADC) will be used to authenticate requests to the BigLake Metastore REST API.
    You can retrieve the configuration details for your BigLake Iceberg catalog at the [GCP Console BigLake Metastore page](https://console.cloud.google.com/biglake/metastore/catalogs). Select your catalog, then find the necessary parameters such as `uri`, `warehouse`, and authentication method (e.g. user-creds or vendor).

<!-- prettier-ignore-end -->

##### Microsoft OneLake Iceberg REST Catalog

See [OneLake table APIs for Iceberg](https://aka.ms/onelakeircdocs) for detailed documentation.

Using Entra ID authentication (recommended):

```yaml
catalog:
  onelake_catalog:
    type: rest
    uri: https://onelake.table.fabric.microsoft.com/iceberg
    warehouse: <fabric_workspace_id>/<fabric_data_item_id>
    auth:
      type: entra
    adls.account-name: onelake
    adls.account-host: onelake.blob.fabric.microsoft.com
```

Using static token:

```yaml
catalog:
  onelake_catalog:
    type: rest
    uri: https://onelake.table.fabric.microsoft.com/iceberg
    warehouse: <fabric_workspace_id>/<fabric_data_item_id> # Example : DB0CE1EE-B014-47D3-8F0C-9D64C39C0FC2/F470A1D2-6D6D-4C9D-8796-46286C80B7C0
    token: <token>
    adls.account-name: onelake
    adls.account-host: onelake.blob.fabric.microsoft.com
    adls.credential: <credential>
```

<!-- prettier-ignore-start -->

!!! Note "OneLake Authentication"
    Use the `entra` auth type for Entra ID (Azure AD) authentication via [DefaultAzureCredential](https://learn.microsoft.com/en-us/azure/developer/python/sdk/authentication/credential-chains?tabs=dac#defaultazurecredential-overview), which supports environment variables, managed identity, Azure CLI, and more. Install with `pip install pyiceberg[entra-auth]`.
<!-- prettier-ignore-end -->

### SQL Catalog

The SQL catalog requires a database for its backend. Install `pyiceberg[sql-postgres]` to use PostgreSQL with psycopg2, or `pyiceberg[sql-sqlite]` to use SQLite with Python's built-in `sqlite3` driver. Set the database connection using the `uri` property. The init_catalog_tables is optional and defaults to True. If it is set to False, the catalog tables will not be created when the SQLCatalog is initialized. The `strict_mode` (or `jdbc.strict-mode`) property is optional and defaults to False, matching Java's `JdbcCatalog`. If it is set to True, creating or registering a table or view fails when its namespace does not exist. See SQLAlchemy's [documentation for URL format](https://docs.sqlalchemy.org/en/20/core/engines.html#backend-specific-urls):

For PostgreSQL:

```yaml
catalog:
  default:
    type: sql
    uri: postgresql+psycopg2://username:password@localhost/mydatabase
    init_catalog_tables: false
```

In the case of SQLite:

<!-- prettier-ignore-start -->

!!! warning "Development only"
    SQLite is not built for concurrency, you should use this catalog for exploratory or development purposes.

<!-- prettier-ignore-end -->

```yaml
catalog:
  default:
    type: sql
    uri: sqlite:////tmp/pyiceberg.db
    init_catalog_tables: false
```

| Key           | Example                                                      | Default | Description                                                                                                                                                                                    |
| ------------- | ------------------------------------------------------------ | ------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| uri           | postgresql+psycopg2://username:password@localhost/mydatabase |         | SQLAlchemy backend URL for the catalog database (see [documentation for URL format](https://docs.sqlalchemy.org/en/20/core/engines.html#backend-specific-urls))                                |
| echo          | true                                                         | false   | SQLAlchemy engine [echo param](https://docs.sqlalchemy.org/en/20/core/engines.html#sqlalchemy.create_engine.params.echo) to log all statements to the default log handler                      |
| pool_pre_ping | true                                                         | false   | SQLAlchemy engine [pool_pre_ping param](https://docs.sqlalchemy.org/en/20/core/engines.html#sqlalchemy.create_engine.params.pool_pre_ping) to test connections for liveness upon each checkout |

### In Memory Catalog

The in-memory catalog is built on top of `SqlCatalog` and uses SQLite in-memory database for its backend.

It is useful for test, demo, and playground but not in production as it does not support concurrent access.

```yaml
catalog:
  default:
    type: in-memory
    warehouse: /tmp/pyiceberg/warehouse
```

| Key       | Example                  | Default                       | Description                                                          |
| --------- |--------------------------|-------------------------------|----------------------------------------------------------------------|
| warehouse | /tmp/pyiceberg/warehouse | file:///tmp/iceberg/warehouse | The directory where the in-memory catalog will store its data files. |

### Hive Catalog

```yaml
catalog:
  default:
    uri: thrift://localhost:9083
    s3.endpoint: http://localhost:9000
    s3.access-key-id: admin
    s3.secret-access-key: password
```

| Key                          | Example | Description                          |
|------------------------------| ------- | ------------------------------------ |
| hive.hive2-compatible        | true    | Set to `true` when using a Hive 2.x metastore |
| hive.kerberos-authentication | true    | Using authentication via Kerberos    |
| hive.kerberos-service-name   | hive    | Kerberos service name (default hive) |
| hive.kerberos-service-host   | hive-host | Kerberos service host (default URI host) |
| ugi                 | alice:staff                      | Hive user followed by optional colon-separated group names.                                        |

Hive 3 and newer need no extra configuration. When using a Hive 2.x metastore, set the compatibility flag:

```yaml
catalog:
  default:
...
    hive.hive2-compatible: true
```

### Glue Catalog

Your AWS credentials can be passed directly through the Python API.
Otherwise, please refer to
[How to configure AWS credentials](https://docs.aws.amazon.com/cli/latest/userguide/cli-chap-configure.html) to set your AWS account credentials locally.

```yaml
catalog:
  default:
    type: glue
    glue.access-key-id: <ACCESS_KEY_ID>
    glue.secret-access-key: <SECRET_ACCESS_KEY>
    glue.session-token: <SESSION_TOKEN>
    glue.region: <REGION_NAME>
    s3.endpoint: http://localhost:9000
    s3.access-key-id: admin
    s3.secret-access-key: password
```

```yaml
catalog:
  default:
    type: glue
    glue.profile-name: <PROFILE_NAME>
    glue.region: <REGION_NAME>
    s3.endpoint: http://localhost:9000
    s3.access-key-id: admin
    s3.secret-access-key: password
```

<!-- prettier-ignore-start -->

!!! Note "Client-specific Properties"
    `glue.*` properties are for Glue Catalog only. If you want to use the same credentials for both Glue Catalog and S3 FileIO, you can set the `client.*` properties. See the [Unified AWS Credentials](configuration.md#unified-aws-credentials) section for more details.

<!-- prettier-ignore-end -->

<!-- markdown-link-check-disable -->

| Key                    | Example                                | Description                                                                     |
|------------------------|----------------------------------------|---------------------------------------------------------------------------------|
| glue.id                | 111111111111                           | Configure the 12-digit ID of the Glue Catalog                                   |
| glue.skip-archive      | true                                   | Configure whether to skip the archival of older table versions. Default to true |
| glue.endpoint          | <https://glue.us-east-1.amazonaws.com> | Configure an alternative endpoint of the Glue service for GlueCatalog to access |
| glue.profile-name      | default                                | Configure the AWS profile used to access the Glue Catalog                       |
| glue.region            | us-east-1                              | Set the region of the Glue Catalog                                              |
| glue.access-key-id     | admin                                  | Configure the static access key id used to access the Glue Catalog              |
| glue.secret-access-key | password                               | Configure the static secret access key used to access the Glue Catalog          |
| glue.session-token     | AQoDYXdzEJr...                         | Configure the static session token used to access the Glue Catalog              |
| glue.role-arn          | arn:aws:...                            | AWS Role ARN. If provided, temporary credentials will be fetched by assuming this role before accessing the Glue Catalog |
| glue.role-session-name | session                                | An optional identifier for the assumed role session used to access the Glue Catalog |
| glue.max-retries       | 10                                     | Configure the maximum number of retries for the Glue service calls              |
| glue.retry-mode        | standard                               | Configure the retry mode for the Glue service. Default to standard.             |

<!-- markdown-link-check-enable-->

<!-- prettier-ignore-start -->

!!! warning "Removed Properties"
    The properties `profile_name`, `region_name`, `aws_access_key_id`, `aws_secret_access_key`, and `aws_session_token` were deprecated and removed in 0.8.0

<!-- prettier-ignore-end -->

<!-- prettier-ignore-start -->

!!! note "Table and namespace descriptions"
    Use the `comment` property to set the Glue description of a table or a namespace (Glue database), as in the Hive catalog. The legacy `Description` property is still accepted when writing, and loading namespace properties returns the description under `comment`.
    ```python
    catalog.create_namespace("sales", properties={"comment": "Sales data"})
    table = catalog.create_table("sales.orders", schema=schema, properties={"comment": "One row per order"})
    catalog.update_namespace_properties("sales", updates={"comment": "Sales and refunds"})
    with table.transaction() as tx:
        tx.set_properties(comment="One row per order line")
    ```

<!-- prettier-ignore-end -->

### DynamoDB Catalog

If you want to use AWS DynamoDB as the catalog, you can use the last two ways to configure the pyiceberg and refer
[How to configure AWS credentials](https://docs.aws.amazon.com/cli/latest/userguide/cli-chap-configure.html)
to set your AWS account credentials locally.
If you want to use the same credentials for both Dynamodb Catalog and S3 FileIO, you can set the [`client.*` properties](configuration.md#unified-aws-credentials).

```yaml
catalog:
  default:
    type: dynamodb
    table-name: iceberg
```

If you prefer to pass the credentials explicitly to the client instead of relying on environment variables,

```yaml
catalog:
  default:
    type: dynamodb
    table-name: iceberg
    dynamodb.access-key-id: <ACCESS_KEY_ID>
    dynamodb.secret-access-key: <SECRET_ACCESS_KEY>
    dynamodb.session-token: <SESSION_TOKEN>
    dynamodb.region: <REGION_NAME>
    s3.endpoint: http://localhost:9000
    s3.access-key-id: admin
    s3.secret-access-key: password
```

<!-- prettier-ignore-start -->

!!! Note "Client-specific Properties"
    `dynamodb.*` properties are for DynamoDB Catalog only. If you want to use the same credentials for both DynamoDB Catalog and S3 FileIO, you can set the `client.*` properties. See the [Unified AWS Credentials](configuration.md#unified-aws-credentials) section for more details.

<!-- prettier-ignore-end -->

<!-- markdown-link-check-disable -->

| Key                        | Example        | Description                                                                |
| -------------------------- | -------------- | -------------------------------------------------------------------------- |
| dynamodb.profile-name      | default        | Configure the static profile used to access the DynamoDB Catalog           |
| dynamodb.region            | us-east-1      | Set the region of the DynamoDB Catalog                                     |
| dynamodb.access-key-id     | admin          | Configure the static access key id used to access the DynamoDB Catalog     |
| dynamodb.secret-access-key | password       | Configure the static secret access key used to access the DynamoDB Catalog |
| dynamodb.session-token     | AQoDYXdzEJr... | Configure the static session token used to access the DynamoDB Catalog     |
| dynamodb.role-arn          | arn:aws:...    | AWS Role ARN. If provided, temporary credentials will be fetched by assuming this role before accessing the DynamoDB Catalog |
| dynamodb.role-session-name | session        | An optional identifier for the assumed role session used to access the DynamoDB Catalog |

<!-- markdown-link-check-enable-->

<!-- prettier-ignore-start -->

!!! warning "Removed Properties"
    The properties `profile_name`, `region_name`, `aws_access_key_id`, `aws_secret_access_key`, and `aws_session_token` were deprecated and removed in 0.8.0

<!-- prettier-ignore-end -->

### BigQuery Metastore Catalog

To use BigQuery Metastore as the catalog, install the extra with `pip install "pyiceberg[bigquery]"` and set the catalog `type` to `bigquery`:

```yaml
legacy-current-snapshot-id: true

catalog:
  default:
    type: bigquery
    gcp.bigquery.project-id: my-project
    gcp.bigquery.location: US
    warehouse: gs://my-bucket/warehouse  # Required to create namespaces
```

BigQuery requires `current-snapshot-id` to be present in the table metadata, so the catalog refuses to start unless `legacy-current-snapshot-id` is enabled. See [Backward Compatibility](configuration.md#backward-compatibility) for how to set it.

| Key                           | Example                            | Description                                                                                               |
| ----------------------------- | ---------------------------------- | --------------------------------------------------------------------------------------------------------- |
| gcp.bigquery.project-id       | my-project                         | The Google Cloud project that holds the BigQuery datasets. Required                                       |
| gcp.bigquery.location         | US                                 | The BigQuery location to use                                                                              |
| gcp.bigquery.credential-file  | /path/to/service-account.json      | Path to a service account key file                                                                        |
| gcp.bigquery.credentials-info | '{"type": "service_account", ...}' | The contents of a service account key, as a JSON string. Quote it in YAML so it isn't parsed as a mapping |

<!-- markdown-link-check-disable-next-line -->
Set at most one of `gcp.bigquery.credential-file` and `gcp.bigquery.credentials-info`. If neither is set, the client uses [Application Default Credentials](https://cloud.google.com/docs/authentication/application-default-credentials). When a table is created without a location, it is placed under `{warehouse}/{namespace}/{table}`.

### Custom Catalog Implementations

If you want to load any custom catalog implementation, you can set catalog configurations like the following:

```yaml
catalog:
  default:
    py-catalog-impl: mypackage.mymodule.MyCatalog
    custom-key1: value1
    custom-key2: value2
```

## Unified AWS Credentials

You can explicitly set the AWS credentials for both Glue/DynamoDB Catalog and S3 FileIO by configuring `client.*` properties. For example:

```yaml
catalog:
  default:
    type: glue
    client.access-key-id: <ACCESS_KEY_ID>
    client.secret-access-key: <SECRET_ACCESS_KEY>
    client.region: <REGION_NAME>
```

configures the AWS credentials for both Glue Catalog and S3 FileIO.

| Key                      | Example        | Description                                                                                                                            |
| ------------------------ | -------------- | -------------------------------------------------------------------------------------------------------------------------------------- |
| client.region            | us-east-1      | Set the region of both the Glue/DynamoDB Catalog and the S3 FileIO                                                                     |
| client.access-key-id     | admin          | Configure the static access key id used to access both the Glue/DynamoDB Catalog and the S3 FileIO                                     |
| client.secret-access-key | password       | Configure the static secret access key used to access both the Glue/DynamoDB Catalog and the S3 FileIO                                 |
| client.session-token     | AQoDYXdzEJr... | Configure the static session token used to access both the Glue/DynamoDB Catalog and the S3 FileIO                                     |
| client.profile-name      | default        | Configure the AWS profile used to access both the Glue/DynamoDB Catalog and the S3 FileIO (only supported by `FsspecFileIO` currently) |
| client.assume-role.arn          | arn:aws:...    | AWS Role ARN. If provided instead of access_key and secret_key, temporary credentials will be fetched by assuming this role before accessing both the Glue/DynamoDB Catalog and the S3 FileIO. |
| client.assume-role.session-name | session        | An optional identifier for the assumed role session used to access both the Glue/DynamoDB Catalog and the S3 FileIO. |
| client.role-arn                 | arn:aws:...    | Same as `client.assume-role.arn`, used when that key is not set. |
| client.role-session-name        | session        | Same as `client.assume-role.session-name`, used when that key is not set. |

<!-- prettier-ignore-start -->

!!! Note "Properties Priority"
    `client.*` properties will be overridden by service-specific properties if they are set. For example, if `client.region` is set to `us-west-1` and `s3.region` is set to `us-east-1`, the S3 FileIO will use `us-east-1` as the region.

<!-- prettier-ignore-end -->

## Concurrency

PyIceberg uses multiple threads to parallelize operations. The number of workers can be configured by supplying a `max-workers` entry in the configuration file, or by setting the `PYICEBERG_MAX_WORKERS` environment variable. The default value depends on the system hardware and Python version. See [the Python documentation](https://docs.python.org/3/library/concurrent.futures.html#threadpoolexecutor) for more details.

## Backward Compatibility

Previous versions of Java (`<1.4.0`) implementations incorrectly assume the optional attribute `current-snapshot-id` to be a required attribute in TableMetadata. This means that if `current-snapshot-id` is missing in the metadata file (e.g. on table creation), the application will throw an exception without being able to load the table. This assumption has been corrected in more recent Iceberg versions. However, it is possible to force PyIceberg to create a table with a metadata file that will be compatible with previous versions. This can be configured by setting the `legacy-current-snapshot-id` property as "True" in the configuration file, or by setting the `PYICEBERG_LEGACY_CURRENT_SNAPSHOT_ID` environment variable. Refer to the [PR discussion](https://github.com/apache/iceberg-python/pull/473) for more details on the issue

## Nanoseconds Support

PyIceberg currently only supports upto microsecond precision in its TimestampType. PyArrow timestamp types in 's' and 'ms' will be upcast automatically to 'us' precision timestamps on write. Timestamps in 'ns' precision can also be downcast automatically on write if desired. This can be configured by setting the `downcast-ns-timestamp-to-us-on-write` property as "True" in the configuration file, or by setting the `PYICEBERG_DOWNCAST_NS_TIMESTAMP_TO_US_ON_WRITE` environment variable. Refer to the [nanoseconds timestamp proposal document](https://docs.google.com/document/d/1bE1DcEGNzZAMiVJSZ0X1wElKLNkT9kRkk0hDlfkXzvU/edit#heading=h.ibflcctc9i1d) for more details on the long term roadmap for nanoseconds support
