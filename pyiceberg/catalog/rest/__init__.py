#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing,
#  software distributed under the License is distributed on an
#  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
#  KIND, either express or implied.  See the License for the
#  specific language governing permissions and limitations
#  under the License.
from __future__ import annotations

import logging
import os
import platform
import sys
import threading
import time
import uuid
from collections import deque
from collections.abc import Callable, Generator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import timedelta
from enum import Enum, StrEnum
from types import TracebackType
from typing import (
    TYPE_CHECKING,
    Any,
    Self,
    TypedDict,
    cast,
)
from urllib.parse import quote, unquote, urlencode

from cachetools import TTLCache
from pydantic import ConfigDict, Field, TypeAdapter, field_validator
from requests import HTTPError, PreparedRequest, Response, Session
from requests.adapters import DEFAULT_RETRIES, HTTPAdapter
from tenacity import RetryCallState, retry, retry_if_exception_type, stop_after_attempt
from typing_extensions import override
from urllib3.connectionpool import ConnectionPool
from urllib3.exceptions import MaxRetryError, ResponseError
from urllib3.util.retry import Retry

from pyiceberg import __version__
from pyiceberg.catalog import TOKEN, URI, WAREHOUSE_LOCATION, Catalog, PropertiesUpdateSummary
from pyiceberg.catalog.rest.auth import (
    AUTH_MANAGER,
    AuthManager,
    AuthManagerAdapter,
    AuthManagerFactory,
    LegacyOAuth2AuthManager,
)
from pyiceberg.catalog.rest.response import _error_type, _handle_non_200_response
from pyiceberg.catalog.rest.scan_planning import (
    FetchScanTasksRequest,
    PlanCancelled,
    PlanCompleted,
    PlanFailed,
    PlannedScanResult,
    PlanningResponse,
    PlanSubmitted,
    PlanTableScanRequest,
    ScanTasks,
    StorageCredential,
)
from pyiceberg.catalog.rest.sigv4 import (
    EMPTY_BODY_SHA256 as EMPTY_BODY_SHA256,
)
from pyiceberg.catalog.rest.sigv4 import (
    SIGV4_MAX_RETRIES as SIGV4_MAX_RETRIES,
)
from pyiceberg.catalog.rest.sigv4 import (
    SIGV4_MAX_RETRIES_DEFAULT as SIGV4_MAX_RETRIES_DEFAULT,
)
from pyiceberg.catalog.rest.sigv4 import (
    SIGV4_REGION as SIGV4_REGION,
)
from pyiceberg.catalog.rest.sigv4 import (
    SIGV4_SERVICE as SIGV4_SERVICE,
)
from pyiceberg.catalog.rest.sigv4 import (
    _init_sigv4,
)
from pyiceberg.exceptions import (
    AuthorizationExpiredError,
    CommitFailedException,
    CommitStateUnknownException,
    NamespaceAlreadyExistsError,
    NamespaceNotEmptyError,
    NoSuchIdentifierError,
    NoSuchNamespaceError,
    NoSuchPlanIdError,
    NoSuchPlanTaskError,
    NoSuchTableError,
    NoSuchViewError,
    RemotePlanTimeoutError,
    RESTError,
    TableAlreadyExistsError,
    UnauthorizedError,
    ViewAlreadyExistsError,
)
from pyiceberg.expressions import AlwaysTrue, BooleanExpression
from pyiceberg.io import (
    ADLS_SAS_TOKEN,
    ADLS_TOKEN,
    AWS_SESSION_TOKEN,
    GCS_TOKEN,
    REMOTE_SIGNING_CONFIG,
    REMOTE_SIGNING_ENDPOINT,
    S3_REMOTE_SIGNING_ENABLED,
    S3_SESSION_TOKEN,
    S3_SIGNER,
    FileIO,
    load_file_io,
)
from pyiceberg.partitioning import UNPARTITIONED_PARTITION_SPEC, PartitionSpec, assign_fresh_partition_spec_ids
from pyiceberg.schema import Schema, assign_fresh_schema_ids
from pyiceberg.table import (
    CommitTableRequest,
    CommitTableResponse,
    CreateTableTransaction,
    FileScanTask,
    StagedTable,
    Table,
    TableIdentifier,
    TableProperties,
)
from pyiceberg.table.labels import Labels
from pyiceberg.table.metadata import TableMetadata
from pyiceberg.table.sorting import UNSORTED_SORT_ORDER, SortOrder, assign_fresh_sort_order_ids
from pyiceberg.table.update import (
    AddSchemaUpdate,
    AddViewVersionUpdate,
    AssertViewUUID,
    SetCurrentViewVersionUpdate,
    SetLocationUpdate,
    SetPropertiesUpdate,
    TableRequirement,
    TableUpdate,
    ViewRequirement,
    ViewUpdate,
)
from pyiceberg.typedef import (
    EMPTY_DICT,
    UTF8,
    IcebergBaseModel,
    Identifier,
    NullableList,
    NullableProperties,
    Properties,
    StringProperties,
    TableVersion,
)
from pyiceberg.utils.deprecated import deprecation_message
from pyiceberg.utils.properties import (
    get_header_properties,
    property_as_bool,
    property_as_float,
    property_as_int,
)
from pyiceberg.view import View
from pyiceberg.view.metadata import ViewMetadata, ViewVersion

if TYPE_CHECKING:
    import pyarrow as pa
    from urllib3.response import BaseHTTPResponse

logger = logging.getLogger(__name__)


class HttpMethod(StrEnum):
    GET = "GET"
    HEAD = "HEAD"
    POST = "POST"
    DELETE = "DELETE"
    PUT = "PUT"
    CONNECT = "CONNECT"
    OPTIONS = "OPTIONS"
    TRACE = "TRACE"
    PATCH = "PATCH"


class Endpoint(IcebergBaseModel):
    model_config = ConfigDict(frozen=True)

    http_method: HttpMethod = Field()
    path: str = Field()

    @field_validator("path", mode="before")
    @classmethod
    def _validate_path(cls, raw_path: str) -> str:
        raw_path = raw_path.strip()
        if not raw_path:
            raise ValueError("Invalid path: empty")
        return raw_path

    def __str__(self) -> str:
        """Return the string representation of the Endpoint class."""
        return f"{self.http_method.value} {self.path}"

    @classmethod
    def from_string(cls, endpoint: str) -> Endpoint:
        elements = endpoint.strip().split(None, 1)
        if len(elements) != 2:
            raise ValueError(f"Invalid endpoint (must consist of two elements separated by a single space): {endpoint}")
        return cls(http_method=HttpMethod(elements[0].upper()), path=elements[1])


class Endpoints:
    get_config: str = "config"
    list_namespaces: str = "namespaces"
    create_namespace: str = "namespaces"
    load_namespace_metadata: str = "namespaces/{namespace}"
    drop_namespace: str = "namespaces/{namespace}"
    update_namespace_properties: str = "namespaces/{namespace}/properties"
    namespace_exists: str = "namespaces/{namespace}"
    list_tables: str = "namespaces/{namespace}/tables"
    create_table: str = "namespaces/{namespace}/tables"
    register_table: str = "namespaces/{namespace}/register"
    load_table: str = "namespaces/{namespace}/tables/{table}"
    load_credentials: str = "namespaces/{namespace}/tables/{table}/credentials"
    update_table: str = "namespaces/{namespace}/tables/{table}"
    drop_table: str = "namespaces/{namespace}/tables/{table}"
    unregister_table: str = "namespaces/{namespace}/tables/{table}/unregister"
    table_exists: str = "namespaces/{namespace}/tables/{table}"
    get_token: str = "oauth/tokens"
    rename_table: str = "tables/rename"
    list_views: str = "namespaces/{namespace}/views"
    load_view: str = "namespaces/{namespace}/views/{view}"
    create_view: str = "namespaces/{namespace}/views"
    update_view: str = "namespaces/{namespace}/views/{view}"
    register_view: str = "namespaces/{namespace}/register-view"
    drop_view: str = "namespaces/{namespace}/views/{view}"
    view_exists: str = "namespaces/{namespace}/views/{view}"
    rename_view: str = "views/rename"
    plan_table_scan: str = "namespaces/{namespace}/tables/{table}/plan"
    # Use plan_id (underscore) for str.format; Capability paths use {plan-id} to match the REST spec.
    fetch_planning_result: str = "namespaces/{namespace}/tables/{table}/plan/{plan_id}"
    cancel_planning: str = "namespaces/{namespace}/tables/{table}/plan/{plan_id}"
    fetch_scan_tasks: str = "namespaces/{namespace}/tables/{table}/tasks"
    remote_sign: str = "namespaces/{namespace}/tables/{table}/sign"


API_PREFIX = "/v1/{prefix}"


class Capability:
    V1_LIST_NAMESPACES = Endpoint(http_method=HttpMethod.GET, path=f"{API_PREFIX}/{Endpoints.list_namespaces}")
    V1_LOAD_NAMESPACE = Endpoint(http_method=HttpMethod.GET, path=f"{API_PREFIX}/{Endpoints.load_namespace_metadata}")
    V1_NAMESPACE_EXISTS = Endpoint(http_method=HttpMethod.HEAD, path=f"{API_PREFIX}/{Endpoints.namespace_exists}")
    V1_UPDATE_NAMESPACE = Endpoint(http_method=HttpMethod.POST, path=f"{API_PREFIX}/{Endpoints.update_namespace_properties}")
    V1_CREATE_NAMESPACE = Endpoint(http_method=HttpMethod.POST, path=f"{API_PREFIX}/{Endpoints.create_namespace}")
    V1_DELETE_NAMESPACE = Endpoint(http_method=HttpMethod.DELETE, path=f"{API_PREFIX}/{Endpoints.drop_namespace}")

    V1_LIST_TABLES = Endpoint(http_method=HttpMethod.GET, path=f"{API_PREFIX}/{Endpoints.list_tables}")
    V1_LOAD_TABLE = Endpoint(http_method=HttpMethod.GET, path=f"{API_PREFIX}/{Endpoints.load_table}")
    V1_TABLE_EXISTS = Endpoint(http_method=HttpMethod.HEAD, path=f"{API_PREFIX}/{Endpoints.table_exists}")
    V1_CREATE_TABLE = Endpoint(http_method=HttpMethod.POST, path=f"{API_PREFIX}/{Endpoints.create_table}")
    V1_UPDATE_TABLE = Endpoint(http_method=HttpMethod.POST, path=f"{API_PREFIX}/{Endpoints.update_table}")
    V1_DELETE_TABLE = Endpoint(http_method=HttpMethod.DELETE, path=f"{API_PREFIX}/{Endpoints.drop_table}")
    V1_RENAME_TABLE = Endpoint(http_method=HttpMethod.POST, path=f"{API_PREFIX}/{Endpoints.rename_table}")
    V1_REGISTER_TABLE = Endpoint(http_method=HttpMethod.POST, path=f"{API_PREFIX}/{Endpoints.register_table}")
    V1_UNREGISTER_TABLE = Endpoint(http_method=HttpMethod.POST, path=f"{API_PREFIX}/{Endpoints.unregister_table}")
    V1_LOAD_CREDENTIALS = Endpoint(http_method=HttpMethod.GET, path=f"{API_PREFIX}/{Endpoints.load_credentials}")

    V1_LIST_VIEWS = Endpoint(http_method=HttpMethod.GET, path=f"{API_PREFIX}/{Endpoints.list_views}")
    V1_LOAD_VIEW = Endpoint(http_method=HttpMethod.GET, path=f"{API_PREFIX}/{Endpoints.load_view}")
    V1_VIEW_EXISTS = Endpoint(http_method=HttpMethod.HEAD, path=f"{API_PREFIX}/{Endpoints.view_exists}")
    V1_CREATE_VIEW = Endpoint(http_method=HttpMethod.POST, path=f"{API_PREFIX}/{Endpoints.create_view}")
    V1_UPDATE_VIEW = Endpoint(http_method=HttpMethod.POST, path=f"{API_PREFIX}/{Endpoints.update_view}")
    V1_REGISTER_VIEW = Endpoint(http_method=HttpMethod.POST, path=f"{API_PREFIX}/{Endpoints.register_view}")
    V1_DELETE_VIEW = Endpoint(http_method=HttpMethod.DELETE, path=f"{API_PREFIX}/{Endpoints.drop_view}")
    V1_RENAME_VIEW = Endpoint(http_method=HttpMethod.POST, path=f"{API_PREFIX}/{Endpoints.rename_view}")
    V1_SUBMIT_TABLE_SCAN_PLAN = Endpoint(http_method=HttpMethod.POST, path=f"{API_PREFIX}/{Endpoints.plan_table_scan}")
    # Spec advertises {plan-id}; must match ConfigResponse endpoint strings from servers.
    V1_FETCH_TABLE_SCAN_PLAN = Endpoint(
        http_method=HttpMethod.GET, path=f"{API_PREFIX}/namespaces/{{namespace}}/tables/{{table}}/plan/{{plan-id}}"
    )
    V1_CANCEL_TABLE_SCAN_PLAN = Endpoint(
        http_method=HttpMethod.DELETE, path=f"{API_PREFIX}/namespaces/{{namespace}}/tables/{{table}}/plan/{{plan-id}}"
    )
    V1_TABLE_SCAN_PLAN_TASKS = Endpoint(http_method=HttpMethod.POST, path=f"{API_PREFIX}/{Endpoints.fetch_scan_tasks}")
    V1_TABLE_REMOTE_SIGN = Endpoint(http_method=HttpMethod.POST, path=f"{API_PREFIX}/{Endpoints.remote_sign}")


# Default endpoints for backwards compatibility with legacy servers that don't return endpoints
# in ConfigResponse. Only includes namespace and table endpoints.
DEFAULT_ENDPOINTS: frozenset[Endpoint] = frozenset(
    (
        Capability.V1_LIST_NAMESPACES,
        Capability.V1_LOAD_NAMESPACE,
        Capability.V1_CREATE_NAMESPACE,
        Capability.V1_UPDATE_NAMESPACE,
        Capability.V1_DELETE_NAMESPACE,
        Capability.V1_LIST_TABLES,
        Capability.V1_LOAD_TABLE,
        Capability.V1_CREATE_TABLE,
        Capability.V1_UPDATE_TABLE,
        Capability.V1_DELETE_TABLE,
        Capability.V1_RENAME_TABLE,
        Capability.V1_REGISTER_TABLE,
    )
)

# View endpoints conditionally added based on VIEW_ENDPOINTS_SUPPORTED property.
VIEW_ENDPOINTS: frozenset[Endpoint] = frozenset(
    (
        Capability.V1_LIST_VIEWS,
        Capability.V1_LOAD_VIEW,
        Capability.V1_CREATE_VIEW,
        Capability.V1_UPDATE_VIEW,
        Capability.V1_DELETE_VIEW,
        Capability.V1_RENAME_VIEW,
    )
)


class IdentifierKind(Enum):
    TABLE = "table"
    VIEW = "view"


class ScanPlanningMode(Enum):
    CLIENT = "client"
    SERVER = "server"


ACCESS_DELEGATION_DEFAULT = "vended-credentials"
AUTHORIZATION_HEADER = "Authorization"
BEARER_PREFIX = "Bearer"
CATALOG_SCOPE = "catalog"
CLIENT_ID = "client_id"
PREFIX = "prefix"
CLIENT_SECRET = "client_secret"
CLIENT_CREDENTIALS = "client_credentials"
CREDENTIAL = "credential"
GRANT_TYPE = "grant_type"
SCOPE = "scope"
AUDIENCE = "audience"
RESOURCE = "resource"
TOKEN_EXCHANGE = "urn:ietf:params:oauth:grant-type:token-exchange"
SEMICOLON = ":"
KEY = "key"
CERT = "cert"
CLIENT = "client"
CA_BUNDLE = "cabundle"
SSL = "ssl"
SIGV4 = "rest.sigv4-enabled"
REST_CLIENT_CONNECTION_TIMEOUT_MS = "rest.client.connection-timeout-ms"
REST_CLIENT_SOCKET_TIMEOUT_MS = "rest.client.socket-timeout-ms"
REST_CLIENT_MAX_RETRIES = "rest.client.max-retries"
REST_CLIENT_RETRY_BACKOFF_FACTOR = "rest.client.retry-backoff-factor"
# Hard-coded internally so users cannot misconfigure the retry policy
# (e.g. setting raise_on_status=False would swallow 4xx errors silently).
_CONNECTION_RETRY_STATUS_FORCELIST = (429, 500, 502, 503, 504)
_CONNECTION_RETRY_ALLOWED_METHODS = frozenset({"GET", "HEAD", "OPTIONS", "PUT", "DELETE"})
IDEMPOTENCY_KEY_HEADER = "Idempotency-Key"
OAUTH2_SERVER_URI = "oauth2-server-uri"
SNAPSHOT_LOADING_MODE = "snapshot-loading-mode"
REFERENCED_BY = "referenced-by"
REST_TABLE_CACHE_MAX_ENTRIES = "rest-table-cache.max-entries"
REST_TABLE_CACHE_MAX_ENTRIES_DEFAULT = 100
REST_TABLE_CACHE_EXPIRE_AFTER_WRITE_MS = "rest-table-cache.expire-after-write-ms"
REST_TABLE_CACHE_EXPIRE_AFTER_WRITE_MS_DEFAULT = 5 * 60 * 1000  # 5 minutes, matches Java
AUTH = "auth"
CUSTOM = "custom"
SCAN_PLANNING_MODE = "scan-planning-mode"
SCAN_PLANNING_MODE_DEFAULT = ScanPlanningMode.CLIENT.value
REST_SCAN_PLANNING_POLL_TIMEOUT_MS = "rest-scan-planning.poll-timeout-ms"
REST_SCAN_PLANNING_POLL_TIMEOUT_MS_DEFAULT = 5 * 60 * 1000  # 5 minutes, matches Java
REST_SCAN_PLANNING_POLL_MIN_SLEEP_MS = 1000
REST_SCAN_PLANNING_POLL_MAX_SLEEP_MS = 60 * 1000
REST_SCAN_PLANNING_POLL_SCALE_FACTOR = 2.0
REST_SCAN_PLANNING_POLL_MAX_RETRIES = 10
# for backwards compatibility with older REST servers where it can be assumed that a particular
# server supports view endpoints but doesn't send the "endpoints" field in the ConfigResponse
VIEW_ENDPOINTS_SUPPORTED = "view-endpoints-supported"
VIEW_ENDPOINTS_SUPPORTED_DEFAULT = False

PAGE_SIZE = "rest-page-size"

NAMESPACE_SEPARATOR_PROPERTY = "namespace-separator"
DEFAULT_NAMESPACE_SEPARATOR = b"\x1f".decode(UTF8)


def _parse_scan_planning_mode(properties: Properties, *, strict: bool = True) -> ScanPlanningMode | None:
    """Read the scan planning mode from a set of properties, returning None when it is not set.

    When ``strict`` is False, an unrecognized value is logged and treated as unset so a higher-priority
    source (for example a loadTable override) or the default mode can still decide.
    """
    if (mode := properties.get(SCAN_PLANNING_MODE)) is None:
        return None
    try:
        return ScanPlanningMode(str(mode).strip().lower())
    except ValueError as exc:
        if strict:
            raise ValueError(f"Invalid {SCAN_PLANNING_MODE}: {mode}") from exc
        logger.warning("Ignoring invalid %s=%r", SCAN_PLANNING_MODE, mode)
        return None


if sys.version_info >= (3, 14):
    from uuid import uuid7 as _uuid7
else:

    def _uuid7() -> uuid.UUID:
        value = (time.time_ns() // 1_000_000) << 80 | int.from_bytes(os.urandom(10))
        value = (value & ~(0xF << 76)) | (0x7 << 76)
        value = (value & ~(0x3 << 62)) | (0x2 << 62)
        return uuid.UUID(int=value)


def _is_short_lived_credential(key: str) -> bool:
    """Whether a loadTable config key carries a short-lived storage credential."""
    return key in (S3_SESSION_TOKEN, AWS_SESSION_TOKEN, GCS_TOKEN, ADLS_TOKEN, TOKEN) or key.startswith(ADLS_SAS_TOKEN)


class _RestTableCache:
    """Tables loaded with an `ETag`, reused when the server answers `304 Not Modified`, like Java's `RESTTableCache`.

    Loads that vend short-lived storage credentials are not cached, since a `304` cannot refresh them.
    """

    def __init__(self, max_entries: int, expire_after_write_ms: int) -> None:
        if max_entries < 0:
            raise ValueError(f"Invalid value for {REST_TABLE_CACHE_MAX_ENTRIES}: {max_entries} (must be non-negative)")
        if expire_after_write_ms <= 0:
            raise ValueError(
                f"Invalid value for {REST_TABLE_CACHE_EXPIRE_AFTER_WRITE_MS}: {expire_after_write_ms} (must be positive)"
            )
        self._settings = (max_entries, expire_after_write_ms)
        self._cache: TTLCache[Identifier, tuple[str, TableResponse]] | None = (
            TTLCache(maxsize=max_entries, ttl=expire_after_write_ms / 1000) if max_entries > 0 else None
        )
        self._lock = threading.Lock()

    def __reduce__(self) -> tuple[type[_RestTableCache], tuple[int, int]]:
        """Restore as an empty cache with the same settings."""
        return _RestTableCache, self._settings

    def get(self, identifier: Identifier) -> tuple[str, TableResponse] | None:
        if self._cache is None:
            return None
        with self._lock:
            return self._cache.get(identifier)

    def put(self, identifier: Identifier, etag: str | None, response: TableResponse) -> None:
        if self._cache is None:
            return
        vends_credentials = bool(response.storage_credentials) or any(map(_is_short_lived_credential, response.config))
        with self._lock:
            if etag and not vends_credentials:
                self._cache[identifier] = (etag, response)
            else:
                self._cache.pop(identifier, None)

    def invalidate(self, identifier: str | Identifier) -> None:
        if self._cache is None:
            return
        with self._lock:
            self._cache.pop(Catalog.identifier_to_tuple(identifier), None)


def _retry_hook(retry_state: RetryCallState) -> None:
    rest_catalog: RestCatalog = retry_state.args[0]
    rest_catalog._refresh_token()  # pylint: disable=protected-access


def _user_agent() -> str:
    """Return the User-Agent recommended by the REST catalog spec, for example `pyiceberg/0.11.0 (cpython 3.11.4)`."""
    return f"pyiceberg/{__version__} ({platform.python_implementation().lower()} {platform.python_version()})"


class _RetryArgs(TypedDict):
    retry: retry_if_exception_type
    stop: stop_after_attempt
    before_sleep: Callable[[RetryCallState], None]
    reraise: bool


_RETRY_ARGS: _RetryArgs = {
    "retry": retry_if_exception_type((AuthorizationExpiredError, UnauthorizedError)),
    "stop": stop_after_attempt(2),
    "before_sleep": _retry_hook,
    "reraise": True,
}


class RemoteSigningConfig(IcebergBaseModel):
    """Static settings that the remote signer sends with every request to the signing endpoint."""

    properties: dict[str, str] = Field(default_factory=dict)
    headers: dict[str, list[str]] = Field(default_factory=dict)


class TableResponse(IcebergBaseModel):
    metadata_location: str | None = Field(alias="metadata-location", default=None)
    metadata: TableMetadata
    config: NullableProperties = Field(default_factory=dict)
    storage_credentials: NullableList[StorageCredential] = Field(alias="storage-credentials", default_factory=list)
    labels: Labels = Field(default_factory=Labels)
    remote_signing_config: RemoteSigningConfig | None = Field(alias="remote-signing-config", default=None)


class LoadCredentialsResponse(IcebergBaseModel):
    storage_credentials: list[StorageCredential] = Field(alias="storage-credentials")


class ViewResponse(IcebergBaseModel):
    metadata_location: str = Field(..., alias="metadata-location")
    metadata: ViewMetadata
    config: NullableProperties = Field(default_factory=dict)
    labels: Labels = Field(default_factory=Labels)


class CreateTableRequest(IcebergBaseModel):
    name: str = Field()
    location: str | None = Field()
    table_schema: Schema = Field(alias="schema")
    partition_spec: PartitionSpec | None = Field(alias="partition-spec")
    write_order: SortOrder | None = Field(alias="write-order")
    stage_create: bool = Field(alias="stage-create", default=False)
    properties: StringProperties = Field(default_factory=dict)


class CreateViewRequest(IcebergBaseModel):
    name: str = Field()
    location: str | None = Field()
    view_schema: Schema = Field(alias="schema")
    view_version: ViewVersion = Field(alias="view-version")
    properties: StringProperties = Field(default_factory=dict)


class RegisterTableRequest(IcebergBaseModel):
    name: str
    metadata_location: str = Field(..., alias="metadata-location")
    overwrite: bool


class UnregisterTableResult(IcebergBaseModel):
    """Result of unregistering a table.

    Contains the last metadata location and table metadata at the time of unregistration.
    """

    metadata_location: str = Field(..., alias="metadata-location")
    metadata: TableMetadata


class RegisterViewRequest(IcebergBaseModel):
    name: str
    metadata_location: str = Field(..., alias="metadata-location")


class CommitViewRequest(IcebergBaseModel):
    identifier: TableIdentifier = Field()
    requirements: tuple[ViewRequirement, ...] = Field(default_factory=tuple)
    updates: tuple[ViewUpdate, ...] = Field(default_factory=tuple)


class ConfigResponse(IcebergBaseModel):
    defaults: NullableProperties = Field(default_factory=dict)
    overrides: NullableProperties = Field(default_factory=dict)
    endpoints: set[Endpoint] | None = Field(default=None)
    idempotency_key_lifetime: str | None = Field(alias="idempotency-key-lifetime", default=None)

    @field_validator("endpoints", mode="before")
    @classmethod
    def _parse_endpoints(cls, v: list[str] | None) -> set[Endpoint] | None:
        if v is None:
            return None
        return {Endpoint.from_string(s) for s in v}


class ListNamespaceResponse(IcebergBaseModel):
    namespaces: list[Identifier] = Field()
    next_page_token: str | None = Field(default=None, alias="next-page-token")


class NamespaceResponse(IcebergBaseModel):
    namespace: Identifier = Field()
    properties: NullableProperties = Field(default_factory=dict)


class UpdateNamespacePropertiesResponse(IcebergBaseModel):
    removed: list[str] = Field()
    updated: list[str] = Field()
    # optional and nullable in the REST spec; servers may omit it when nothing is missing
    missing: list[str] = Field(default_factory=list)

    @field_validator("missing", mode="before")
    def missing_null_to_empty(cls, missing: list[str] | None) -> list[str]:
        return missing if missing is not None else []


class ListTableResponseEntry(IcebergBaseModel):
    name: str = Field()
    namespace: Identifier = Field()


class ListViewResponseEntry(IcebergBaseModel):
    name: str = Field()
    namespace: Identifier = Field()


class ListTablesResponse(IcebergBaseModel):
    identifiers: list[ListTableResponseEntry] = Field()
    next_page_token: str | None = Field(default=None, alias="next-page-token")


class ListViewsResponse(IcebergBaseModel):
    identifiers: list[ListViewResponseEntry] = Field()
    next_page_token: str | None = Field(default=None, alias="next-page-token")


_PLANNING_RESPONSE_ADAPTER = TypeAdapter(PlanningResponse)


_TIMEDELTA_ADAPTER = TypeAdapter(timedelta)


@dataclass(frozen=True, slots=True)
class _RetryContext:
    has_idempotency_key: bool = False
    idempotency_key_deadline: float | None = None

    @classmethod
    def for_request(
        cls,
        request: PreparedRequest,
        idempotency_key_lifetime: timedelta | None,
    ) -> _RetryContext:
        has_idempotency_key = IDEMPOTENCY_KEY_HEADER in request.headers
        deadline = None
        if has_idempotency_key and idempotency_key_lifetime is not None:
            deadline = time.monotonic() + idempotency_key_lifetime.total_seconds()
        return cls(has_idempotency_key=has_idempotency_key, idempotency_key_deadline=deadline)


# Per-request retry context set by `_RetryTimeoutHTTPAdapter.send` and read by `_IdempotencyKeyLifetimeRetry`.
_RETRY_CONTEXT: ContextVar[_RetryContext | None] = ContextVar("_RETRY_CONTEXT", default=None)


@contextmanager
def _retry_context(ctx: _RetryContext | None) -> Generator[None, None, None]:
    token = _RETRY_CONTEXT.set(ctx)
    try:
        yield
    finally:
        _RETRY_CONTEXT.reset(token)


def _parse_idempotency_key_lifetime(lifetime: str | None) -> timedelta | None:
    """Parse the ISO-8601 `idempotency-key-lifetime` advertised by the server.

    Returns None (no bound) when the value is missing or malformed, following the Java client.
    A zero or negative lifetime is returned as zero, which disables retries of keyed requests.
    """
    if lifetime is None:
        return None
    try:
        parsed = _TIMEDELTA_ADAPTER.validate_python(lifetime)
    except ValueError:
        logger.warning("Ignoring malformed idempotency-key lifetime: %s", lifetime)
        return None
    return max(parsed, timedelta(0))


class _IdempotencyKeyLifetimeRetry(Retry):
    """Retry that only replays a POST when it carries an Idempotency-Key, and only within the key lifetime.

    POST joins the allowed methods session-wide when the server advertises a lifetime, but only a keyed POST is
    safe to replay, apart from 429 and 503 with Retry-After. The REST spec also says clients SHOULD NOT reuse an
    Idempotency-Key after the advertised lifetime, since the server may have forgotten the key and apply the
    mutation again. Mirrors the Java client's `ExponentialHttpRequestRetryStrategy`. Connect errors still retry,
    since the request never reached the server.
    """

    def _is_method_retryable(self, method: str) -> bool:
        ctx = _RETRY_CONTEXT.get()
        if method.upper() == "POST" and ctx is not None and not ctx.has_idempotency_key:
            return False
        return super()._is_method_retryable(method)

    def increment(
        self,
        method: str | None = None,
        url: str | None = None,
        response: BaseHTTPResponse | None = None,
        error: Exception | None = None,
        _pool: ConnectionPool | None = None,
        _stacktrace: TracebackType | None = None,
    ) -> Self:
        new_retry = super().increment(method, url, response=response, error=error, _pool=_pool, _stacktrace=_stacktrace)
        ctx = _RETRY_CONTEXT.get()
        deadline = ctx.idempotency_key_deadline if ctx is not None else None
        if deadline is not None and time.monotonic() + new_retry._max_sleep(response) >= deadline:
            # Same as running out of retries: urllib3 returns the last response (raise_on_status=False)
            # so `_handle_non_200_response` raises the typed error, or re-raises the connection error.
            reason = error or ResponseError(f"next retry would exceed the {IDEMPOTENCY_KEY_HEADER} lifetime")
            raise MaxRetryError(cast(ConnectionPool, _pool), url, reason) from reason
        return new_retry

    def is_retry(self, method: str, status_code: int, has_retry_after: bool = False) -> bool:
        if super().is_retry(method, status_code, has_retry_after=has_retry_after):
            return True
        # Mirror Java's ExponentialHttpRequestRetryStrategy: non-idempotent methods (such as an unkeyed POST)
        # still retry on 429, or on 503 when a Retry-After header is present.
        return bool(self.total) and (status_code == 429 or (status_code == 503 and has_retry_after))

    def _max_sleep(self, response: BaseHTTPResponse | None) -> float:
        """Upper bound of what `Retry.sleep` will wait before the next attempt."""
        if self.respect_retry_after_header and response is not None and (retry_after := self.get_retry_after(response)):
            return retry_after
        # No jitter is configured, so this is exactly what the next backoff will be.
        return self.get_backoff_time()


class _RetryTimeoutHTTPAdapter(HTTPAdapter):
    """HTTPAdapter that applies a default per-request timeout.

    requests does not provide a way to set a default timeout on a Session;
    without this adapter, every call would have to thread `timeout=` through.
    The adapter applies `self._timeout` whenever a per-call timeout is not set.
    """

    # HTTPAdapter pickles only the attributes listed in `__attrs__`.
    __attrs__ = [*HTTPAdapter.__attrs__, "_timeout", "_idempotency_key_lifetime"]  # noqa: RUF012

    def __init__(
        self,
        timeout: float | None = None,
        max_retries: Retry | int = DEFAULT_RETRIES,
        idempotency_key_lifetime: timedelta | None = None,
    ) -> None:
        self._timeout = timeout
        self._idempotency_key_lifetime = idempotency_key_lifetime
        super().__init__(max_retries=max_retries)

    def send(
        self,
        request: PreparedRequest,
        stream: bool = False,
        timeout: float | tuple[float | None, float | None] | None = None,
        verify: bool | str = True,
        cert: bytes | str | tuple[bytes | str, bytes | str] | None = None,
        proxies: Mapping[str, str] | None = None,
    ) -> Response:
        if timeout is None:
            timeout = self._timeout
        with _retry_context(_RetryContext.for_request(request, self._idempotency_key_lifetime)):
            return super().send(
                request,
                stream=stream,
                timeout=cast(float | tuple[float, float] | tuple[float, None] | None, timeout),
                verify=verify,
                cert=cast(str | tuple[str, str] | None, cert),
                proxies=cast(dict[str, str] | None, proxies),
            )


def _create_connection_adapter(
    properties: Properties, retry_post: bool = False, idempotency_key_lifetime: timedelta | None = None
) -> _RetryTimeoutHTTPAdapter | None:
    """Build a connection adapter from the optional `rest.client.*` properties.

    Returns None when no connection properties are supplied, leaving the default
    Session behavior unchanged. POST requests are retried only when `retry_post` is set.
    Retries of requests carrying an Idempotency-Key stop before `idempotency_key_lifetime` elapses.
    Raises ValueError on invalid input.
    """
    connection_timeout_ms = property_as_int(properties, REST_CLIENT_CONNECTION_TIMEOUT_MS)
    if connection_timeout_ms is not None and connection_timeout_ms <= 0:
        raise ValueError(f"`{REST_CLIENT_CONNECTION_TIMEOUT_MS}` must be a positive number, got: {connection_timeout_ms}")

    socket_timeout_ms = property_as_int(properties, REST_CLIENT_SOCKET_TIMEOUT_MS)
    if socket_timeout_ms is not None and socket_timeout_ms <= 0:
        raise ValueError(f"`{REST_CLIENT_SOCKET_TIMEOUT_MS}` must be a positive number, got: {socket_timeout_ms}")

    retries = property_as_int(properties, REST_CLIENT_MAX_RETRIES)
    if retries is not None and retries < 0:
        raise ValueError(f"`{REST_CLIENT_MAX_RETRIES}` must be non-negative, got: {retries}")

    backoff_factor = property_as_float(properties, REST_CLIENT_RETRY_BACKOFF_FACTOR)
    if backoff_factor is not None and backoff_factor < 0:
        raise ValueError(f"`{REST_CLIENT_RETRY_BACKOFF_FACTOR}` must be non-negative, got: {backoff_factor}")

    if all(value is None for value in (connection_timeout_ms, socket_timeout_ms, retries, backoff_factor)):
        return None

    # requests uses a single timeout and cannot split connect vs socket, so follow the Java client
    # and sum the two (milliseconds), converted to fractional seconds.
    timeout: float | None = None
    if connection_timeout_ms is not None or socket_timeout_ms is not None:
        timeout = ((connection_timeout_ms or 0) + (socket_timeout_ms or 0)) / 1000

    return _RetryTimeoutHTTPAdapter(
        timeout=timeout,
        idempotency_key_lifetime=idempotency_key_lifetime,
        max_retries=_IdempotencyKeyLifetimeRetry(
            # `retries` and `backoff_factor` fall back to a no-op Retry when unset, so a user can
            # configure only one without having to specify the rest of the policy.
            total=retries if retries is not None else DEFAULT_RETRIES,
            backoff_factor=backoff_factor if backoff_factor is not None else 0.0,
            status_forcelist=list(_CONNECTION_RETRY_STATUS_FORCELIST),
            allowed_methods=_CONNECTION_RETRY_ALLOWED_METHODS | {"POST"} if retry_post else _CONNECTION_RETRY_ALLOWED_METHODS,
            # Return the final response on retry exhaustion (instead of raising MaxRetryError)
            # so `_handle_non_200_response` can map the 5xx status to a typed exception
            # (ServiceUnavailableError, etc.). 4xx codes are not in status_forcelist and are
            # never retried, so they reach the same mapping unchanged.
            raise_on_status=False,
        ),
    )


def _apply_ssl_config(session: Session, ssl_config: dict[str, Any]) -> None:
    """Set the server CA bundle and the client certificate of the session from the `ssl` property."""
    if (ssl_ca_bundle := ssl_config.get(CA_BUNDLE)) is not None:
        session.verify = ssl_ca_bundle
    if ssl_client := ssl_config.get(CLIENT):
        if all(k in ssl_client for k in (CERT, KEY)):
            session.cert = (ssl_client[CERT], ssl_client[KEY])
        elif ssl_client_cert := ssl_client.get(CERT):
            session.cert = ssl_client_cert


class RestCatalog(Catalog):
    uri: str
    _session: Session
    _auth_manager: AuthManager | None
    _supported_endpoints: set[Endpoint]
    _namespace_separator: str
    _idempotency_enabled: bool = False
    _idempotency_key_lifetime: timedelta | None = None
    _table_cache: _RestTableCache

    def __init__(self, name: str, **properties: str):
        """Rest Catalog.

        You either need to provide a client_id and client_secret, or an already valid token.

        Args:
            name: Name to identify the catalog.
            properties: Properties that are passed along to the configuration.
        """
        super().__init__(name, **properties)
        self._auth_manager: AuthManager | None = None
        self.uri = properties[URI]
        self._fetch_config()
        self._session = self._create_session()
        self._table_cache = _RestTableCache(
            property_as_int(self.properties, REST_TABLE_CACHE_MAX_ENTRIES, REST_TABLE_CACHE_MAX_ENTRIES_DEFAULT),
            property_as_int(
                self.properties, REST_TABLE_CACHE_EXPIRE_AFTER_WRITE_MS, REST_TABLE_CACHE_EXPIRE_AFTER_WRITE_MS_DEFAULT
            ),
        )

    def _create_token_session(self) -> Session:
        """Create an unauthenticated Session sharing the catalog's HTTP adapter, SSL, and User-Agent settings."""
        session = Session()
        if (connection_adapter := _create_connection_adapter(self.properties)) is not None:
            session.mount("http://", connection_adapter)
            session.mount("https://", connection_adapter)
        session.headers["User-Agent"] = _user_agent()
        if ssl_config := self.properties.get(SSL):
            _apply_ssl_config(session, ssl_config)
        return session

    def _create_session(self) -> Session:
        """Create a request session with provided catalog configuration."""
        session = Session()

        # Mount the retry/timeout adapter when `connection.*` properties are set.
        # SigV4's adapter mounted below at `self.uri` is a longer prefix and still wins for that host.
        if (
            connection_adapter := _create_connection_adapter(
                self.properties, self._idempotency_enabled, self._idempotency_key_lifetime
            )
        ) is not None:
            session.mount("http://", connection_adapter)
            session.mount("https://", connection_adapter)

        # Set HTTP headers
        self._config_headers(session)

        # Sets the client side and server side SSL cert verification, if provided as properties.
        if ssl_config := self.properties.get(SSL):
            _apply_ssl_config(session, ssl_config)

        if auth_config := self.properties.get(AUTH):
            auth_type = auth_config.get("type")
            if auth_type is None:
                raise ValueError("auth.type must be defined")
            auth_type_config = auth_config.get(auth_type, {})
            auth_impl = auth_config.get("impl")

            if auth_type == CUSTOM and not auth_impl:
                raise ValueError("auth.impl must be specified when using custom auth.type")

            if auth_type != CUSTOM and auth_impl:
                raise ValueError("auth.impl can only be specified when using custom auth.type")

            if auth_type == "oauth2" and "session" not in auth_type_config:
                auth_type_config = {**auth_type_config, "session": self._create_token_session()}

            self._auth_manager = AuthManagerFactory.create(auth_impl or auth_type, auth_type_config)
            session.auth = AuthManagerAdapter(self._auth_manager)
        else:
            self._auth_manager = self._create_legacy_oauth2_auth_manager(session)
            session.auth = AuthManagerAdapter(self._auth_manager)

        # Configure SigV4 Request Signing
        if property_as_bool(self.properties, SIGV4, False):
            _init_sigv4(session, self.uri, self.properties)

        return session

    @staticmethod
    def _resolve_storage_credentials(storage_credentials: list[StorageCredential], location: str | None) -> Properties:
        """Resolve the best-matching storage credential by longest prefix match.

        Mirrors the Java implementation in S3FileIO.clientForStoragePath() which iterates
        over storage credential prefixes and selects the one with the longest match.

        See: https://github.com/apache/iceberg/blob/main/aws/src/main/java/org/apache/iceberg/aws/s3/S3FileIO.java
        """
        if not storage_credentials or not location:
            return {}

        best_match: StorageCredential | None = None
        for cred in storage_credentials:
            if location.startswith(cred.prefix) and (best_match is None or len(cred.prefix) > len(best_match.prefix)):
                best_match = cred

        return best_match.config if best_match else {}

    def _load_file_io(
        self,
        properties: Properties = EMPTY_DICT,
        location: str | None = None,
        table_properties: Properties = EMPTY_DICT,
    ) -> FileIO:
        merged_properties = {**table_properties, **self.properties, **properties}
        # s3.remote-signing-enabled=false in the catalog config opts out of remote signing,
        # even when the server config or vended credentials set a signer.
        if not property_as_bool(self.properties, S3_REMOTE_SIGNING_ENABLED, True):
            merged_properties.pop(S3_SIGNER, None)
        if self._auth_manager:
            merged_properties[AUTH_MANAGER] = self._auth_manager
        return load_file_io(merged_properties, location)

    def _effective_scan_planning_mode(self, table_config: Properties) -> ScanPlanningMode:
        """Resolve the scan planning mode, where a loadTable override wins over the catalog property.

        An invalid catalog-level value is ignored (with a warning) so it cannot block a valid
        loadTable override or the default client-side mode. An invalid loadTable value still fails.
        """
        # Parse the table override first so a valid loadTable value is not blocked by a bad catalog property.
        table_mode = _parse_scan_planning_mode(table_config)
        catalog_mode = _parse_scan_planning_mode(self.properties, strict=False)

        if catalog_mode is not None and table_mode is not None and catalog_mode != table_mode:
            logger.warning(
                "Scan planning mode mismatch: client config=%s, server config=%s. Server config takes precedence.",
                catalog_mode.value,
                table_mode.value,
            )

        return table_mode or catalog_mode or ScanPlanningMode(SCAN_PLANNING_MODE_DEFAULT)

    @override
    def supports_server_side_planning(self, table_config: Properties = EMPTY_DICT) -> bool:
        """Check if server-side scan planning should be used, honoring a per-table loadTable override."""
        if Capability.V1_SUBMIT_TABLE_SCAN_PLAN not in self._supported_endpoints:
            return False
        return self._effective_scan_planning_mode(table_config) == ScanPlanningMode.SERVER

    @retry(**_RETRY_ARGS)
    def _plan_table_scan(self, identifier: str | Identifier, request: PlanTableScanRequest) -> PlanningResponse:
        """Submit a scan plan request to the REST server.

        Args:
            identifier: Table identifier.
            request: The scan plan request parameters.

        Returns:
            PlanningResponse the result of the scan plan request representing the status

        Raises:
            NoSuchTableError: If a table with the given identifier does not exist.
        """
        self._check_endpoint(Capability.V1_SUBMIT_TABLE_SCAN_PLAN)
        response = self._session.post(
            self.url(Endpoints.plan_table_scan, prefixed=True, **self._split_identifier_for_path(identifier)),
            data=request.model_dump_json(by_alias=True, exclude_none=True).encode(UTF8),
        )
        try:
            response.raise_for_status()
        except HTTPError as exc:
            _handle_non_200_response(exc, {404: NoSuchTableError})

        return _PLANNING_RESPONSE_ADAPTER.validate_json(response.text)

    @retry(**_RETRY_ARGS)
    def _fetch_scan_tasks(self, identifier: str | Identifier, plan_task: str) -> ScanTasks:
        """Fetch additional scan tasks using a plan task token.

        Args:
            identifier: Table identifier.
            plan_task: The plan task token from a previous response.

        Returns:
            ScanTasks containing file scan tasks and possibly more plan-task tokens.

        Raises:
            NoSuchPlanTaskError: If a plan task with the given identifier or task does not exist.
        """
        self._check_endpoint(Capability.V1_TABLE_SCAN_PLAN_TASKS)
        request = FetchScanTasksRequest(plan_task=plan_task)
        response = self._session.post(
            self.url(Endpoints.fetch_scan_tasks, prefixed=True, **self._split_identifier_for_path(identifier)),
            data=request.model_dump_json(by_alias=True).encode(UTF8),
        )
        try:
            response.raise_for_status()
        except HTTPError as exc:
            _handle_non_200_response(exc, {404: NoSuchPlanTaskError})

        return ScanTasks.model_validate_json(response.text)

    @retry(**_RETRY_ARGS)
    def _fetch_planning_result(self, identifier: str | Identifier, plan_id: str) -> PlanningResponse:
        """Fetch the result of an async scan plan by plan-id.

        Args:
            identifier: Table identifier.
            plan_id: Plan id returned from a submitted planTableScan response.

        Returns:
            PlanningResponse with the current plan status.

        Raises:
            NoSuchPlanIdError: If the plan-id does not exist.
            NoSuchTableError: If the table does not exist.
        """
        self._check_endpoint(Capability.V1_FETCH_TABLE_SCAN_PLAN)
        response = self._session.get(
            self.url(
                Endpoints.fetch_planning_result,
                prefixed=True,
                plan_id=quote(plan_id, safe=""),
                **self._split_identifier_for_path(identifier),
            ),
        )
        try:
            response.raise_for_status()
        except HTTPError as exc:
            _handle_non_200_response(exc, {404: NoSuchPlanIdError})

        return _PLANNING_RESPONSE_ADAPTER.validate_json(response.text)

    def _cancel_planning(self, identifier: str | Identifier, plan_id: str) -> bool:
        """Best-effort cancel of an async scan plan.

        Returns:
            True if the cancel request was accepted, False otherwise.
        """
        if Capability.V1_CANCEL_TABLE_SCAN_PLAN not in self._supported_endpoints:
            return False

        try:
            response = self._session.delete(
                self.url(
                    Endpoints.cancel_planning,
                    prefixed=True,
                    plan_id=quote(plan_id, safe=""),
                    **self._split_identifier_for_path(identifier),
                ),
            )
            response.raise_for_status()
            return True
        except Exception:
            # Plan may have already completed, failed, or been cancelled.
            return False

    def _poll_until_completed(self, identifier: str | Identifier, plan_id: str) -> PlanCompleted:
        """Poll fetchPlanningResult until the plan completes or times out.

        Uses exponential backoff matching Java RESTTableScan defaults.
        """
        max_wait_ms = property_as_int(
            self.properties,
            REST_SCAN_PLANNING_POLL_TIMEOUT_MS,
            REST_SCAN_PLANNING_POLL_TIMEOUT_MS_DEFAULT,
        )
        if max_wait_ms is None or max_wait_ms <= 0:
            raise ValueError(f"Invalid value for {REST_SCAN_PLANNING_POLL_TIMEOUT_MS}: {max_wait_ms} (must be positive)")

        sleep_ms = float(REST_SCAN_PLANNING_POLL_MIN_SLEEP_MS)
        start = time.monotonic()
        retries = 0

        while True:
            try:
                response = self._fetch_planning_result(identifier, plan_id)
            except Exception:
                # Release the plan, which may still be running on the server.
                self._cancel_planning(identifier, plan_id)
                raise

            if isinstance(response, PlanCompleted):
                return response

            if isinstance(response, PlanFailed):
                error_msg = response.error.message if response.error else "unknown error"
                self._cancel_planning(identifier, plan_id)
                raise RuntimeError(f"Remote scan planning failed for planId: {plan_id}: {error_msg}")

            if isinstance(response, PlanCancelled):
                raise RuntimeError(f"Remote scan planning cancelled for planId: {plan_id}")

            if not isinstance(response, PlanSubmitted):
                self._cancel_planning(identifier, plan_id)
                raise RuntimeError(f"Invalid planStatus for planId: {plan_id}: {type(response).__name__}")

            elapsed_ms = (time.monotonic() - start) * 1000
            if retries >= REST_SCAN_PLANNING_POLL_MAX_RETRIES or elapsed_ms >= max_wait_ms:
                self._cancel_planning(identifier, plan_id)
                raise RemotePlanTimeoutError(
                    f"Remote scan planning for planId: {plan_id} did not complete within configured limits "
                    f"(timeout={max_wait_ms} ms, maxRetries={REST_SCAN_PLANNING_POLL_MAX_RETRIES})"
                )

            time.sleep(sleep_ms / 1000.0)
            sleep_ms = min(sleep_ms * REST_SCAN_PLANNING_POLL_SCALE_FACTOR, REST_SCAN_PLANNING_POLL_MAX_SLEEP_MS)
            retries += 1

    def _expand_plan_tasks(
        self, identifier: str | Identifier, response: PlanCompleted, fallback_residual: BooleanExpression
    ) -> list[FileScanTask]:
        """Expand a completed plan response into FileScanTask objects, including pagination."""
        # Collect tasks from initial response
        tasks: list[FileScanTask] = [
            FileScanTask.from_rest_response(task, response.delete_files, fallback_residual=fallback_residual)
            for task in response.file_scan_tasks
        ]

        # Fetch and collect from additional batches
        pending_tasks = deque(response.plan_tasks)
        while pending_tasks:
            plan_task = pending_tasks.popleft()
            batch = self._fetch_scan_tasks(identifier, plan_task)
            tasks.extend(
                FileScanTask.from_rest_response(task, batch.delete_files, fallback_residual=fallback_residual)
                for task in batch.file_scan_tasks
            )
            pending_tasks.extend(batch.plan_tasks)

        return tasks

    def _plan_scan_result(self, identifier: str | Identifier, request: PlanTableScanRequest) -> PlannedScanResult:
        """Plan a table scan and return tasks with optional plan storage credentials.

        Handles the full scan planning lifecycle including async polling and pagination.
        """
        response = self._plan_table_scan(identifier, request)

        if isinstance(response, PlanFailed):
            error_msg = response.error.message if response.error else "unknown error"
            raise RuntimeError(f"Received status: failed: {error_msg}")

        if isinstance(response, PlanCancelled):
            raise RuntimeError("Received status: cancelled")

        # The _fetch_planning_result response has no plan-id, so keep the one from the submit response.
        plan_id = response.plan_id
        if isinstance(response, PlanSubmitted):
            if not plan_id:
                raise ValueError("Async scan planning submitted without plan-id")
            response = self._poll_until_completed(identifier, plan_id)

        if not isinstance(response, PlanCompleted):
            raise RuntimeError(f"Invalid planStatus for response: {type(response).__name__}")

        try:
            tasks = self._expand_plan_tasks(identifier, response, request.filter or AlwaysTrue())
        finally:
            # Release the plan on the server after the tasks are fetched or the fetch fails, as Java does.
            if plan_id:
                self._cancel_planning(identifier, plan_id)
        return PlannedScanResult(
            tasks=tasks,
            storage_credentials=response.storage_credentials,
            plan_id=response.plan_id,
        )

    def plan_scan(self, identifier: str | Identifier, request: PlanTableScanRequest) -> list[FileScanTask]:
        """Plan a table scan and return FileScanTasks.

        Handles the full scan planning lifecycle including async polling and pagination.

        Args:
            identifier: Table identifier.
            request: The scan plan request parameters.

        Returns:
            List of FileScanTask objects ready for execution.

        Raises:
            RuntimeError: If planning fails, is cancelled, or returns unexpected response.
            RemotePlanTimeoutError: If async planning does not complete in time.
            ValueError: If a submitted plan is missing plan-id.
        """
        return self._plan_scan_result(identifier, request).tasks

    def _file_io_from_plan(
        self,
        existing_properties: Properties,
        storage_credentials: list[StorageCredential],
        location: str | None = None,
    ) -> FileIO | None:
        """Build a scan-scoped FileIO from plan storage credentials.

        Layers resolved plan credentials on top of the existing scan FileIO properties so
        load-time settings (for example custom S3 endpoints) are retained.
        """
        if not storage_credentials:
            return None

        resolve_location = location
        if resolve_location is None and storage_credentials[0].prefix:
            resolve_location = storage_credentials[0].prefix

        credential_config = self._resolve_storage_credentials(storage_credentials, resolve_location)
        if not credential_config and resolve_location is None:
            credential_config = dict(storage_credentials[0].config)

        if not credential_config:
            return None

        return self._load_file_io({**existing_properties, **credential_config}, resolve_location)

    def _create_legacy_oauth2_auth_manager(self, session: Session) -> AuthManager:
        """Create the LegacyOAuth2AuthManager by fetching required properties.

        This will be removed in PyIceberg 1.0
        """
        client_credentials = self.properties.get(CREDENTIAL)
        # We want to call `self.auth_url` only when we are using CREDENTIAL
        # with the legacy OAUTH2 flow as it will raise a DeprecationWarning
        auth_url = self.auth_url if client_credentials is not None else None

        auth_config = {
            "session": session,
            "auth_url": auth_url,
            "credential": client_credentials,
            "initial_token": self.properties.get(TOKEN),
            "optional_oauth_params": self._extract_optional_oauth_params(),
        }

        return AuthManagerFactory.create("legacyoauth2", auth_config)

    def _check_valid_namespace_identifier(self, identifier: str | Identifier) -> Identifier:
        """Check if the identifier has at least one element."""
        identifier_tuple = Catalog.identifier_to_tuple(identifier)
        if len(identifier_tuple) < 1:
            raise NoSuchNamespaceError(f"Empty namespace identifier: {identifier}")
        return identifier_tuple

    def url(self, endpoint: str, prefixed: bool = True, **kwargs: Any) -> str:
        """Construct the endpoint.

        Args:
            endpoint: Resource identifier that points to the REST catalog.
            prefixed: If the prefix return by the config needs to be appended.

        Returns:
            The base url of the rest catalog.
        """
        url = self.uri
        url = url + "v1/" if url.endswith("/") else url + "/v1/"

        if prefixed:
            url += self.properties.get(PREFIX, "")
            url = url if url.endswith("/") else url + "/"

        return url + endpoint.format(**kwargs)

    def _check_endpoint(self, endpoint: Endpoint) -> None:
        """Check if an endpoint is supported by the server.

        Args:
            endpoint: The endpoint to check against the set of supported endpoints

        Raises:
            NotImplementedError: If the endpoint is not supported.
        """
        if endpoint not in self._supported_endpoints:
            raise NotImplementedError(f"Server does not support endpoint: {endpoint}")

    @property
    def auth_url(self) -> str:
        self._warn_oauth_tokens_deprecation()

        if url := self.properties.get(OAUTH2_SERVER_URI):
            return url
        return self.url(Endpoints.get_token, prefixed=False)

    def _warn_oauth_tokens_deprecation(self) -> None:
        has_oauth_server_uri = OAUTH2_SERVER_URI in self.properties
        has_credential = CREDENTIAL in self.properties
        has_init_token = TOKEN in self.properties
        has_sigv4_enabled = property_as_bool(self.properties, SIGV4, False)

        if not has_oauth_server_uri and (has_init_token or has_credential) and not has_sigv4_enabled:
            deprecation_message(
                deprecated_in="0.8.0",
                removed_in="1.0.0",
                help_message="Iceberg REST client is missing the OAuth2 server URI "
                f"configuration and defaults to {self.uri}{Endpoints.get_token}. "
                "This automatic fallback will be removed in a future Iceberg release."
                f"It is recommended to configure the OAuth2 endpoint using the '{OAUTH2_SERVER_URI}'"
                "property to be prepared. This warning will disappear if the OAuth2"
                "endpoint is explicitly configured. See https://github.com/apache/iceberg/issues/10537",
            )

    def _extract_optional_oauth_params(self) -> dict[str, str]:
        optional_oauth_param = {SCOPE: self.properties.get(SCOPE) or CATALOG_SCOPE}
        set_of_optional_params = {AUDIENCE, RESOURCE}
        for param in set_of_optional_params:
            if param_value := self.properties.get(param):
                optional_oauth_param[param] = param_value

        return optional_oauth_param

    def _encode_namespace_path(self, namespace: Identifier) -> str:
        """
        Encode a namespace for use as a path parameter in a URL.

        Each part of the namespace is URL-encoded using `urllib.parse.quote`
        (ensuring characters like '/' are encoded) and then joined by the
        configured namespace separator.
        """
        return self._namespace_separator.join(quote(part, safe="") for part in namespace)

    def _fetch_config(self) -> None:
        params = {}
        if warehouse_location := self.properties.get(WAREHOUSE_LOCATION):
            params[WAREHOUSE_LOCATION] = warehouse_location

        try:
            with self._create_session() as session:
                response = session.get(self.url(Endpoints.get_config, prefixed=False), params=params)
        finally:
            self._close_auth_manager()
            self._auth_manager = None
        try:
            response.raise_for_status()
        except HTTPError as exc:
            _handle_non_200_response(exc, {})
        config_response = ConfigResponse.model_validate_json(response.text)

        config = config_response.defaults
        config.update(self.properties)
        config.update(config_response.overrides)
        self.properties = config

        # Update URI based on overrides
        self.uri = config[URI]

        self._idempotency_enabled = config_response.idempotency_key_lifetime is not None
        self._idempotency_key_lifetime = _parse_idempotency_key_lifetime(config_response.idempotency_key_lifetime)

        # Determine supported endpoints
        endpoints = config_response.endpoints
        if endpoints:
            self._supported_endpoints = set(endpoints)
        else:
            # Use default endpoints for legacy servers that don't return endpoints
            self._supported_endpoints = set(DEFAULT_ENDPOINTS)
            # Conditionally add view endpoints based on config
            if property_as_bool(self.properties, VIEW_ENDPOINTS_SUPPORTED, VIEW_ENDPOINTS_SUPPORTED_DEFAULT):
                self._supported_endpoints.update(VIEW_ENDPOINTS)

        separator_from_properties = self.properties.get(NAMESPACE_SEPARATOR_PROPERTY, DEFAULT_NAMESPACE_SEPARATOR)
        if not separator_from_properties:
            raise ValueError("Namespace separator cannot be an empty string")
        self._namespace_separator = unquote(separator_from_properties)

    def _mutation_headers(self) -> dict[str, str]:
        return {IDEMPOTENCY_KEY_HEADER: str(_uuid7())} if self._idempotency_enabled else {}

    def _identifier_to_validated_tuple(self, identifier: str | Identifier) -> Identifier:
        identifier_tuple = self.identifier_to_tuple(identifier)
        if len(identifier_tuple) <= 1:
            raise NoSuchIdentifierError(f"Missing namespace or invalid identifier: {'.'.join(identifier_tuple)}")
        return identifier_tuple

    def _encode_referenced_by(self, referenced_by: Sequence[str | Identifier]) -> str:
        """Encode a view chain, outermost view first, as the percent-encoded `referenced-by` value."""
        separator = quote(self._namespace_separator, safe="")
        return ",".join(
            separator.join(quote(part, safe="") for part in self._identifier_to_validated_tuple(view)) for view in referenced_by
        )

    def _read_params(self, params: dict[str, str], referenced_by: Sequence[str | Identifier] | None) -> dict[str, str] | str:
        if not referenced_by:
            return params
        # Pass a query string so requests keeps the pre-encoded value and its separating commas intact
        return "&".join(filter(None, [urlencode(params), f"{REFERENCED_BY}={self._encode_referenced_by(referenced_by)}"]))

    def _split_identifier_for_path(
        self, identifier: str | Identifier | TableIdentifier, kind: IdentifierKind = IdentifierKind.TABLE
    ) -> Properties:
        if isinstance(identifier, TableIdentifier):
            return {
                "namespace": self._encode_namespace_path(tuple(identifier.namespace.root)),
                kind.value: quote(identifier.name, safe=""),
            }
        identifier_tuple = self._identifier_to_validated_tuple(identifier)

        # Use quote to ensure that '/' aren't treated as path separators.
        return {
            "namespace": self._encode_namespace_path(identifier_tuple[:-1]),
            kind.value: quote(identifier_tuple[-1], safe=""),
        }

    def _split_identifier_for_json(self, identifier: str | Identifier) -> dict[str, Identifier | str]:
        identifier_tuple = self._identifier_to_validated_tuple(identifier)
        return {"namespace": identifier_tuple[:-1], "name": identifier_tuple[-1]}

    def _response_to_table(
        self,
        identifier_tuple: tuple[str, ...],
        table_response: TableResponse,
        referenced_by: Sequence[Identifier] | None = None,
    ) -> Table:
        # Per Iceberg spec: storage-credentials take precedence over config
        credential_config = self._resolve_storage_credentials(
            table_response.storage_credentials, table_response.metadata_location
        )
        return Table(
            identifier=identifier_tuple,
            metadata_location=table_response.metadata_location,  # type: ignore
            metadata=table_response.metadata,
            io=self._load_file_io(
                {
                    **table_response.config,
                    **credential_config,
                    **self._remote_signing_properties(identifier_tuple, table_response),
                },
                table_response.metadata_location,
                table_properties=table_response.metadata.properties,
            ),
            catalog=self,
            config=table_response.config,
            labels=table_response.labels,
            referenced_by=referenced_by,
        )

    def _response_to_staged_table(self, identifier_tuple: tuple[str, ...], table_response: TableResponse) -> StagedTable:
        # Per Iceberg spec: storage-credentials take precedence over config
        credential_location = table_response.metadata_location or f"{table_response.metadata.location.rstrip('/')}/"
        credential_config = self._resolve_storage_credentials(table_response.storage_credentials, credential_location)
        return StagedTable(
            identifier=identifier_tuple,
            metadata_location=table_response.metadata_location,  # type: ignore
            metadata=table_response.metadata,
            io=self._load_file_io(
                {
                    **table_response.config,
                    **credential_config,
                    **self._remote_signing_properties(identifier_tuple, table_response),
                },
                table_response.metadata_location,
                table_properties=table_response.metadata.properties,
            ),
            catalog=self,
        )

    def _remote_signing_properties(self, identifier_tuple: tuple[str, ...], table_response: TableResponse) -> Properties:
        """Return the FileIO properties for the remote signer of a table."""
        properties: Properties = {}
        # Java always sets the signing endpoint of the table. PyIceberg sets it only when the server lists it,
        # so that a server that serves only the deprecated default endpoint keeps working.
        if Capability.V1_TABLE_REMOTE_SIGN in self._supported_endpoints:
            # The signer resolves this path against the catalog URI, so it has no leading slash.
            path = "v1/"
            if prefix := self.properties.get(PREFIX):
                path += prefix if prefix.endswith("/") else f"{prefix}/"
            properties[REMOTE_SIGNING_ENDPOINT] = path + Endpoints.remote_sign.format(
                **self._split_identifier_for_path(identifier_tuple)
            )
        if (config := table_response.remote_signing_config) and (config.properties or config.headers):
            properties[REMOTE_SIGNING_CONFIG] = config.model_dump_json()
        return properties

    def _response_to_view(self, identifier_tuple: tuple[str, ...], view_response: ViewResponse) -> View:
        return View(
            identifier=identifier_tuple,
            metadata=view_response.metadata,
            config=view_response.config,
            metadata_location=view_response.metadata_location,
        )

    def _refresh_token(self) -> None:
        # Reactive token refresh is atypical - we should proactively refresh tokens in a separate thread
        # instead of retrying on Auth Exceptions. Keeping refresh behavior for the LegacyOAuth2AuthManager
        # for backward compatibility
        auth = self._session.auth
        if isinstance(auth, AuthManagerAdapter) and isinstance(auth.auth_manager, LegacyOAuth2AuthManager):
            auth.auth_manager._refresh_token()

    def _config_headers(self, session: Session) -> None:
        header_properties = get_header_properties(self.properties)
        session.headers.update(header_properties)
        session.headers["Content-type"] = "application/json"
        session.headers["User-Agent"] = _user_agent()
        session.headers["X-Client-Version"] = f"PyIceberg {__version__}"
        session.headers.setdefault("X-Iceberg-Access-Delegation", ACCESS_DELEGATION_DEFAULT)

    def _create_table(
        self,
        identifier: str | Identifier,
        schema: Schema | pa.Schema,
        location: str | None = None,
        partition_spec: PartitionSpec = UNPARTITIONED_PARTITION_SPEC,
        sort_order: SortOrder = UNSORTED_SORT_ORDER,
        properties: Properties = EMPTY_DICT,
        stage_create: bool = False,
    ) -> TableResponse:
        self._check_endpoint(Capability.V1_CREATE_TABLE)
        iceberg_schema = self._convert_schema_if_needed(
            schema,
            cast(
                TableVersion,
                int(properties.get(TableProperties.FORMAT_VERSION, TableProperties.DEFAULT_FORMAT_VERSION)),
            ),
        )
        fresh_schema = assign_fresh_schema_ids(iceberg_schema)
        fresh_partition_spec = assign_fresh_partition_spec_ids(partition_spec, iceberg_schema, fresh_schema)
        fresh_sort_order = assign_fresh_sort_order_ids(sort_order, iceberg_schema, fresh_schema)

        namespace_and_table = self._split_identifier_for_path(identifier)
        if location:
            location = location.rstrip("/")
        request = CreateTableRequest(
            name=self._identifier_to_validated_tuple(identifier)[-1],
            location=location,
            table_schema=fresh_schema,
            partition_spec=fresh_partition_spec,
            write_order=fresh_sort_order,
            stage_create=stage_create,
            properties=properties,
        )
        serialized_json = request.model_dump_json().encode(UTF8)
        response = self._session.post(
            self.url(Endpoints.create_table, namespace=namespace_and_table["namespace"]),
            data=serialized_json,
            headers=self._mutation_headers(),
        )
        try:
            response.raise_for_status()
        except HTTPError as exc:
            _handle_non_200_response(exc, {409: TableAlreadyExistsError, 404: NoSuchNamespaceError})
        return TableResponse.model_validate_json(response.text)

    @override
    @retry(**_RETRY_ARGS)
    def create_table(
        self,
        identifier: str | Identifier,
        schema: Schema | pa.Schema,
        location: str | None = None,
        partition_spec: PartitionSpec = UNPARTITIONED_PARTITION_SPEC,
        sort_order: SortOrder = UNSORTED_SORT_ORDER,
        properties: Properties = EMPTY_DICT,
    ) -> Table:
        table_response = self._create_table(
            identifier=identifier,
            schema=schema,
            location=location,
            partition_spec=partition_spec,
            sort_order=sort_order,
            properties=properties,
            stage_create=False,
        )
        return self._response_to_table(self.identifier_to_tuple(identifier), table_response)

    @override
    @retry(**_RETRY_ARGS)
    def create_table_transaction(
        self,
        identifier: str | Identifier,
        schema: Schema | pa.Schema,
        location: str | None = None,
        partition_spec: PartitionSpec = UNPARTITIONED_PARTITION_SPEC,
        sort_order: SortOrder = UNSORTED_SORT_ORDER,
        properties: Properties = EMPTY_DICT,
    ) -> CreateTableTransaction:
        table_response = self._create_table(
            identifier=identifier,
            schema=schema,
            location=location,
            partition_spec=partition_spec,
            sort_order=sort_order,
            properties=properties,
            stage_create=True,
        )
        staged_table = self._response_to_staged_table(self.identifier_to_tuple(identifier), table_response)
        return CreateTableTransaction(staged_table)

    @override
    @retry(**_RETRY_ARGS)
    def create_view(
        self,
        identifier: str | Identifier,
        schema: Schema | pa.Schema,
        view_version: ViewVersion,
        location: str | None = None,
        properties: Properties = EMPTY_DICT,
    ) -> View:
        self._check_endpoint(Capability.V1_CREATE_VIEW)
        view_version.validate_representations()
        iceberg_schema = self._convert_schema_if_needed(schema)
        fresh_schema = assign_fresh_schema_ids(iceberg_schema)

        namespace_and_view = self._split_identifier_for_path(identifier, IdentifierKind.VIEW)
        if location:
            location = location.rstrip("/")

        request = CreateViewRequest(
            name=self._identifier_to_validated_tuple(identifier)[-1],
            location=location,
            view_schema=fresh_schema,
            view_version=view_version,
            properties=properties,
        )

        serialized_json = request.model_dump_json().encode(UTF8)
        response = self._session.post(
            self.url(Endpoints.create_view, namespace=namespace_and_view["namespace"]),
            data=serialized_json,
            headers=self._mutation_headers(),
        )

        try:
            response.raise_for_status()
        except HTTPError as exc:
            _handle_non_200_response(exc, {404: NoSuchNamespaceError, 409: ViewAlreadyExistsError})

        view_response = ViewResponse.model_validate_json(response.text)
        return self._response_to_view(self.identifier_to_tuple(identifier), view_response)

    @override
    @retry(**_RETRY_ARGS)
    def replace_view(
        self,
        identifier: str | Identifier,
        schema: Schema | pa.Schema,
        view_version: ViewVersion,
        location: str | None = None,
        properties: Properties = EMPTY_DICT,
    ) -> View:
        self._check_endpoint(Capability.V1_UPDATE_VIEW)
        iceberg_schema = self._convert_schema_if_needed(schema)

        namespace_and_view = self._split_identifier_for_path(identifier, IdentifierKind.VIEW)
        if self.table_exists(identifier):
            raise TableAlreadyExistsError(f"Table with same name already exists: {identifier}")

        current_view = self.load_view(identifier)

        if location:
            location = location.rstrip("/")

        # Check if schema already exists in view metadata by comparing structure
        schema_id = None
        for existing_schema in current_view.metadata.schemas:
            if existing_schema == iceberg_schema:
                schema_id = existing_schema.schema_id
                break

        updates: list[ViewUpdate] = []
        if schema_id is None:
            # Schema not found, add new schema with next schema_id
            next_schema_id = max((s.schema_id for s in current_view.metadata.schemas), default=0) + 1
            schema_to_add = iceberg_schema.model_copy(update={"schema_id": next_schema_id})
            updates.append(AddSchemaUpdate(schema_=schema_to_add))
            schema_id = next_schema_id

        next_version_id = max((v.version_id for v in current_view.metadata.versions), default=0) + 1
        fresh_view_version = view_version.model_copy(update={"version_id": next_version_id, "schema_id": schema_id})
        updates.append(AddViewVersionUpdate(view_version=fresh_view_version))
        # -1 refers to the last added version
        updates.append(SetCurrentViewVersionUpdate(view_version_id=-1))
        if location:
            updates.append(SetLocationUpdate(location=location))
        if properties:
            updates.append(SetPropertiesUpdate(updates=properties))

        requirements: tuple[ViewRequirement, ...] = (AssertViewUUID(uuid=current_view.metadata.view_uuid),)

        identifier = current_view.name()
        view_identifier = TableIdentifier(namespace=identifier[:-1], name=identifier[-1])
        request = CommitViewRequest(identifier=view_identifier, requirements=requirements, updates=tuple(updates))

        serialized_json = request.model_dump_json().encode(UTF8)
        response = self._session.post(
            self.url(Endpoints.update_view, **namespace_and_view),
            data=serialized_json,
            headers=self._mutation_headers(),
        )

        try:
            response.raise_for_status()
        except HTTPError as exc:
            _handle_non_200_response(
                exc,
                {
                    404: NoSuchViewError,
                    409: CommitFailedException,
                    500: CommitStateUnknownException,
                    502: CommitStateUnknownException,
                    503: CommitStateUnknownException,
                    504: CommitStateUnknownException,
                },
            )

        view_response = ViewResponse.model_validate_json(response.text)
        return self._response_to_view(self.identifier_to_tuple(identifier), view_response)

    @retry(**_RETRY_ARGS)
    @override
    def register_table(self, identifier: str | Identifier, metadata_location: str, overwrite: bool = False) -> Table:
        """Register a new table using existing metadata.

        Args:
            identifier (Union[str, Identifier]): Table identifier for the table
            metadata_location (str): The location to the metadata
            overwrite (bool): Whether to overwrite the existing table, default False

        Returns:
            Table: The newly registered table

        Raises:
            TableAlreadyExistsError: If the table already exists
            NoSuchNamespaceError: If the namespace does not exist
        """
        self._check_endpoint(Capability.V1_REGISTER_TABLE)
        namespace_and_table = self._split_identifier_for_path(identifier)
        request = RegisterTableRequest(
            name=self._identifier_to_validated_tuple(identifier)[-1],
            metadata_location=metadata_location,
            overwrite=overwrite,
        )
        serialized_json = request.model_dump_json().encode(UTF8)
        self._table_cache.invalidate(identifier)
        response = self._session.post(
            self.url(Endpoints.register_table, namespace=namespace_and_table["namespace"]),
            data=serialized_json,
            headers=self._mutation_headers(),
        )
        try:
            response.raise_for_status()
        except HTTPError as exc:
            error_handler: dict[int, type[Exception]] = {409: TableAlreadyExistsError}
            # A 404 can also mean that the metadata file does not exist
            if _error_type(exc) == "NoSuchNamespaceException":
                error_handler[404] = NoSuchNamespaceError
            _handle_non_200_response(exc, error_handler)

        table_response = TableResponse.model_validate_json(response.text)
        return self._response_to_table(self.identifier_to_tuple(identifier), table_response)

    @retry(**_RETRY_ARGS)
    def unregister_table(self, identifier: str | Identifier) -> tuple[str, TableMetadata]:
        """Unregister a table from the catalog without removing data or metadata files.

        Args:
            identifier (Union[str, Identifier]): Table identifier for the table

        Returns:
            tuple[str, TableMetadata]: The last metadata location and corresponding table metadata

        Raises:
            NoSuchTableError: If the table does not exist
        """
        self._check_endpoint(Capability.V1_UNREGISTER_TABLE)
        namespace_and_table = self._split_identifier_for_path(identifier)
        response = self._session.post(
            self.url(Endpoints.unregister_table, prefixed=True, **namespace_and_table),
            headers=self._mutation_headers(),
        )
        try:
            response.raise_for_status()
        except HTTPError as exc:
            _handle_non_200_response(exc, {404: NoSuchTableError})

        result = UnregisterTableResult.model_validate_json(response.content)
        return (result.metadata_location, result.metadata)

    @retry(**_RETRY_ARGS)
    @override
    def list_tables(self, namespace: str | Identifier) -> list[Identifier]:
        self._check_endpoint(Capability.V1_LIST_TABLES)
        namespace_tuple = self._check_valid_namespace_identifier(namespace)
        namespace_concat = self._encode_namespace_path(namespace_tuple)
        url = self.url(Endpoints.list_tables, namespace=namespace_concat)

        params: dict[str, str] = {}
        page_size = property_as_int(self.properties, PAGE_SIZE, None)
        if page_size is not None:
            if page_size <= 0:
                raise ValueError(f"{PAGE_SIZE} must be a positive integer")
            params["pageSize"] = str(page_size)

        tables: list[Identifier] = []
        page_token: str = ""

        while True:
            params["pageToken"] = page_token
            response = self._session.get(url, params=params)
            try:
                response.raise_for_status()
            except HTTPError as exc:
                _handle_non_200_response(exc, {404: NoSuchNamespaceError})

            parsed = ListTablesResponse.model_validate_json(response.text)
            tables.extend([(*table.namespace, table.name) for table in parsed.identifiers])

            if not parsed.next_page_token:
                break
            page_token = parsed.next_page_token

        return tables

    @retry(**_RETRY_ARGS)
    @override
    def load_table(self, identifier: str | Identifier, *, referenced_by: Sequence[str | Identifier] | None = None) -> Table:
        """Load the table.

        Args:
            identifier (str | Identifier): Table identifier.
            referenced_by (Sequence[str | Identifier] | None): Chain of views, outermost first, through which the
                table is loaded. Sent as the `referenced-by` query parameter.

        Returns:
            Table: the table instance with its metadata.

        Raises:
            NoSuchTableError: If a table with the name does not exist.
        """
        self._check_endpoint(Capability.V1_LOAD_TABLE)
        params: dict[str, str] = {}
        if mode := self.properties.get(SNAPSHOT_LOADING_MODE):
            if mode in {"all", "refs"}:
                params["snapshots"] = mode
            else:
                raise ValueError("Invalid snapshot-loading-mode: {}")

        validated_referenced_by = (
            tuple(self._identifier_to_validated_tuple(view) for view in referenced_by) if referenced_by else None
        )
        identifier_tuple = self.identifier_to_tuple(identifier)
        cached = self._table_cache.get(identifier_tuple)
        response = self._session.get(
            self.url(Endpoints.load_table, prefixed=True, **self._split_identifier_for_path(identifier)),
            params=self._read_params(params, validated_referenced_by),
            headers={"If-None-Match": cached[0]} if cached else None,
        )
        if response.status_code == 304:
            if cached is None:
                raise RESTError("Received 304 Not Modified for a table load without If-None-Match")
            return self._response_to_table(identifier_tuple, cached[1], referenced_by=validated_referenced_by)
        try:
            response.raise_for_status()
        except HTTPError as exc:
            if response.status_code == 404:
                self._table_cache.invalidate(identifier_tuple)
            _handle_non_200_response(exc, {404: NoSuchTableError})

        table_response = TableResponse.model_validate_json(response.text)
        self._table_cache.put(identifier_tuple, response.headers.get("ETag"), table_response)
        return self._response_to_table(identifier_tuple, table_response, referenced_by=validated_referenced_by)

    @retry(**_RETRY_ARGS)
    def _load_credentials(
        self,
        identifier: str | Identifier,
        referenced_by: Sequence[str | Identifier] | None = None,
    ) -> LoadCredentialsResponse:
        """Load raw vended storage credentials for a table."""
        self._check_endpoint(Capability.V1_LOAD_CREDENTIALS)
        response = self._session.get(
            self.url(Endpoints.load_credentials, prefixed=True, **self._split_identifier_for_path(identifier)),
            params=self._read_params({}, referenced_by),
        )
        try:
            response.raise_for_status()
        except HTTPError as exc:
            _handle_non_200_response(exc, {404: NoSuchTableError})

        return LoadCredentialsResponse.model_validate_json(response.text)

    def load_credentials(
        self,
        identifier: str | Identifier,
        location: str,
        *,
        referenced_by: Sequence[str | Identifier] | None = None,
    ) -> Properties:
        """Load vended storage credentials and return the best match for a location."""
        credentials_response = self._load_credentials(identifier, referenced_by)
        return self._resolve_storage_credentials(credentials_response.storage_credentials, location)

    @retry(**_RETRY_ARGS)
    @override
    def drop_table(self, identifier: str | Identifier, purge_requested: bool = False) -> None:
        self._check_endpoint(Capability.V1_DELETE_TABLE)
        self._table_cache.invalidate(identifier)
        response = self._session.delete(
            self.url(Endpoints.drop_table, prefixed=True, **self._split_identifier_for_path(identifier)),
            params={"purgeRequested": "true" if purge_requested else "false"},
            headers=self._mutation_headers(),
        )
        try:
            response.raise_for_status()
        except HTTPError as exc:
            _handle_non_200_response(exc, {404: NoSuchTableError})

    @retry(**_RETRY_ARGS)
    @override
    def purge_table(self, identifier: str | Identifier) -> None:
        self.drop_table(identifier=identifier, purge_requested=True)

    @retry(**_RETRY_ARGS)
    @override
    def rename_table(self, from_identifier: str | Identifier, to_identifier: str | Identifier) -> Table:
        self._check_endpoint(Capability.V1_RENAME_TABLE)
        payload = {
            "source": self._split_identifier_for_json(from_identifier),
            "destination": self._split_identifier_for_json(to_identifier),
        }

        # Ensure that namespaces exist on source and destination.
        source_namespace = self._split_identifier_for_json(from_identifier)["namespace"]
        if not self.namespace_exists(source_namespace):
            raise NoSuchNamespaceError(f"Source namespace does not exist: {source_namespace}")

        destination_namespace = self._split_identifier_for_json(to_identifier)["namespace"]
        if not self.namespace_exists(destination_namespace):
            raise NoSuchNamespaceError(f"Destination namespace does not exist: {destination_namespace}")

        self._table_cache.invalidate(from_identifier)
        response = self._session.post(self.url(Endpoints.rename_table), json=payload, headers=self._mutation_headers())
        try:
            response.raise_for_status()
        except HTTPError as exc:
            _handle_non_200_response(exc, {404: NoSuchTableError, 409: TableAlreadyExistsError})

        return self.load_table(to_identifier)

    @retry(**_RETRY_ARGS)
    @override
    def list_views(self, namespace: str | Identifier) -> list[Identifier]:
        if Capability.V1_LIST_VIEWS not in self._supported_endpoints:
            return []
        namespace_tuple = self._check_valid_namespace_identifier(namespace)
        namespace_concat = self._encode_namespace_path(namespace_tuple)
        url = self.url(Endpoints.list_views, namespace=namespace_concat)

        params: dict[str, str] = {}
        page_size = property_as_int(self.properties, PAGE_SIZE, None)
        if page_size is not None:
            if page_size <= 0:
                raise ValueError(f"{PAGE_SIZE} must be a positive integer")
            params["pageSize"] = str(page_size)

        views: list[Identifier] = []
        page_token: str = ""

        while True:
            params["pageToken"] = page_token

            response = self._session.get(url, params=params)
            try:
                response.raise_for_status()
            except HTTPError as exc:
                _handle_non_200_response(exc, {404: NoSuchNamespaceError})

            parsed = ListViewsResponse.model_validate_json(response.text)
            views.extend([(*view.namespace, view.name) for view in parsed.identifiers])

            if not parsed.next_page_token:
                break
            page_token = parsed.next_page_token

        return views

    @retry(**_RETRY_ARGS)
    @override
    def load_view(self, identifier: str | Identifier, *, referenced_by: Sequence[str | Identifier] | None = None) -> View:
        """Load the view.

        Args:
            identifier (str | Identifier): View identifier.
            referenced_by (Sequence[str | Identifier] | None): Chain of views, outermost first, through which the
                view is loaded. Sent as the `referenced-by` query parameter.

        Returns:
            View: the view instance with its metadata.

        Raises:
            NoSuchViewError: If a view with the name does not exist.
        """
        self._check_endpoint(Capability.V1_LOAD_VIEW)
        response = self._session.get(
            self.url(Endpoints.load_view, prefixed=True, **self._split_identifier_for_path(identifier, IdentifierKind.VIEW)),
            params=self._read_params({}, referenced_by),
        )
        try:
            response.raise_for_status()
        except HTTPError as exc:
            _handle_non_200_response(exc, {404: NoSuchViewError})

        view_response = ViewResponse.model_validate_json(response.text)
        return self._response_to_view(self.identifier_to_tuple(identifier), view_response)

    @retry(**_RETRY_ARGS)
    @override
    def commit_table(
        self, table: Table, requirements: tuple[TableRequirement, ...], updates: tuple[TableUpdate, ...]
    ) -> CommitTableResponse:
        """Commit updates to a table.

        Args:
            table (Table): The table to be updated.
            requirements: (Tuple[TableRequirement, ...]): Table requirements.
            updates: (Tuple[TableUpdate, ...]): Table updates.

        Returns:
            CommitTableResponse: The updated metadata.

        Raises:
            NoSuchTableError: If a table with the given identifier does not exist.
            CommitFailedException: Requirement not met, or a conflict with a concurrent commit.
            CommitStateUnknownException: Failed due to an internal exception on the side of the catalog.
        """
        self._check_endpoint(Capability.V1_UPDATE_TABLE)
        identifier = table.name()
        table_identifier = TableIdentifier(namespace=identifier[:-1], name=identifier[-1])
        table_request = CommitTableRequest(identifier=table_identifier, requirements=requirements, updates=updates)

        headers = self._mutation_headers()
        # A table token is request-local only. Session.auth still wins, so this
        # does not replace basic, google, or custom AuthManagers. A table-scoped
        # session, matching Java's OAuth2Manager.tableSession, is a follow-up.
        if table_token := table.config.get(TOKEN):
            headers[AUTHORIZATION_HEADER] = f"{BEARER_PREFIX} {table_token}"

        self._table_cache.invalidate(identifier)
        response = self._session.post(
            self.url(Endpoints.update_table, prefixed=True, **self._split_identifier_for_path(table_request.identifier)),
            data=table_request.model_dump_json().encode(UTF8),
            headers=headers,
        )
        try:
            response.raise_for_status()
        except HTTPError as exc:
            _handle_non_200_response(
                exc,
                {
                    404: NoSuchTableError,
                    409: CommitFailedException,
                    500: CommitStateUnknownException,
                    502: CommitStateUnknownException,
                    503: CommitStateUnknownException,
                    504: CommitStateUnknownException,
                },
            )
        return CommitTableResponse.model_validate_json(response.text)

    @retry(**_RETRY_ARGS)
    @override
    def create_namespace(self, namespace: str | Identifier, properties: Properties = EMPTY_DICT) -> None:
        self._check_endpoint(Capability.V1_CREATE_NAMESPACE)
        namespace_tuple = self._check_valid_namespace_identifier(namespace)
        payload = {"namespace": namespace_tuple, "properties": properties}
        response = self._session.post(self.url(Endpoints.create_namespace), json=payload, headers=self._mutation_headers())
        try:
            response.raise_for_status()
        except HTTPError as exc:
            _handle_non_200_response(exc, {409: NamespaceAlreadyExistsError})

    @retry(**_RETRY_ARGS)
    @override
    def drop_namespace(self, namespace: str | Identifier) -> None:
        self._check_endpoint(Capability.V1_DELETE_NAMESPACE)
        namespace_tuple = self._check_valid_namespace_identifier(namespace)
        namespace = self._encode_namespace_path(namespace_tuple)
        response = self._session.delete(self.url(Endpoints.drop_namespace, namespace=namespace), headers=self._mutation_headers())
        try:
            response.raise_for_status()
        except HTTPError as exc:
            _handle_non_200_response(exc, {404: NoSuchNamespaceError, 409: NamespaceNotEmptyError})

    @retry(**_RETRY_ARGS)
    @override
    def list_namespaces(self, namespace: str | Identifier = ()) -> list[Identifier]:
        self._check_endpoint(Capability.V1_LIST_NAMESPACES)
        namespace_tuple = self.identifier_to_tuple(namespace)

        params: dict[str, str] = {}
        page_size = property_as_int(self.properties, PAGE_SIZE, None)
        if page_size is not None:
            if page_size <= 0:
                raise ValueError(f"{PAGE_SIZE} must be a positive integer")
            params["pageSize"] = str(page_size)

        namespaces: list[Identifier] = []
        page_token: str = ""

        while True:
            if namespace_tuple:
                # Query parameters are URL-encoded by requests, so the parts must not be quoted here as well
                params["parent"] = self._namespace_separator.join(namespace_tuple)
            params["pageToken"] = page_token
            response = self._session.get(self.url(Endpoints.list_namespaces), params=params)

            try:
                response.raise_for_status()
            except HTTPError as exc:
                _handle_non_200_response(exc, {404: NoSuchNamespaceError})

            parsed = ListNamespaceResponse.model_validate_json(response.text)
            namespaces.extend(parsed.namespaces)

            if not parsed.next_page_token:
                break
            page_token = parsed.next_page_token

        return namespaces

    @retry(**_RETRY_ARGS)
    @override
    def load_namespace_properties(self, namespace: str | Identifier) -> Properties:
        self._check_endpoint(Capability.V1_LOAD_NAMESPACE)
        namespace_tuple = self._check_valid_namespace_identifier(namespace)
        namespace = self._encode_namespace_path(namespace_tuple)
        response = self._session.get(self.url(Endpoints.load_namespace_metadata, namespace=namespace))
        try:
            response.raise_for_status()
        except HTTPError as exc:
            _handle_non_200_response(exc, {404: NoSuchNamespaceError})

        return NamespaceResponse.model_validate_json(response.text).properties

    @retry(**_RETRY_ARGS)
    @override
    def update_namespace_properties(
        self, namespace: str | Identifier, removals: set[str] | None = None, updates: Properties = EMPTY_DICT
    ) -> PropertiesUpdateSummary:
        self._check_endpoint(Capability.V1_UPDATE_NAMESPACE)
        namespace_tuple = self._check_valid_namespace_identifier(namespace)
        namespace = self._encode_namespace_path(namespace_tuple)
        payload = {"removals": list(removals or []), "updates": updates}
        response = self._session.post(
            self.url(Endpoints.update_namespace_properties, namespace=namespace), json=payload, headers=self._mutation_headers()
        )
        try:
            response.raise_for_status()
        except HTTPError as exc:
            _handle_non_200_response(exc, {404: NoSuchNamespaceError})
        parsed_response = UpdateNamespacePropertiesResponse.model_validate_json(response.text)
        return PropertiesUpdateSummary(
            removed=parsed_response.removed,
            updated=parsed_response.updated,
            missing=parsed_response.missing,
        )

    @retry(**_RETRY_ARGS)
    @override
    def namespace_exists(self, namespace: str | Identifier) -> bool:
        namespace_tuple = self._check_valid_namespace_identifier(namespace)
        namespace = self._encode_namespace_path(namespace_tuple)

        # fallback in order to work with older rest catalog implementations
        if Capability.V1_NAMESPACE_EXISTS not in self._supported_endpoints:
            try:
                self.load_namespace_properties(namespace_tuple)
                return True
            except NoSuchNamespaceError:
                return False

        response = self._session.head(self.url(Endpoints.namespace_exists, namespace=namespace))

        if response.status_code == 404:
            return False
        if response.status_code in (200, 204):
            return True

        try:
            response.raise_for_status()
        except HTTPError as exc:
            _handle_non_200_response(exc, {})

        return False

    @retry(**_RETRY_ARGS)
    @override
    def table_exists(self, identifier: str | Identifier) -> bool:
        """Check if a table exists.

        Args:
            identifier (str | Identifier): Table identifier.

        Returns:
            bool: True if the table exists, False otherwise.
        """
        # fallback in order to work with older rest catalog implementations
        if Capability.V1_TABLE_EXISTS not in self._supported_endpoints:
            try:
                self.load_table(identifier)
                return True
            except NoSuchTableError:
                return False

        response = self._session.head(
            self.url(Endpoints.load_table, prefixed=True, **self._split_identifier_for_path(identifier))
        )

        if response.status_code == 404:
            return False
        if response.status_code in (200, 204):
            return True

        try:
            response.raise_for_status()
        except HTTPError as exc:
            _handle_non_200_response(exc, {})

        return False

    @retry(**_RETRY_ARGS)
    @override
    def view_exists(self, identifier: str | Identifier) -> bool:
        """Check if a view exists.

        Args:
            identifier (str | Identifier): View identifier.

        Returns:
            bool: True if the view exists, False otherwise.
        """
        # fallback in order to work with older rest catalog implementations
        if Capability.V1_VIEW_EXISTS not in self._supported_endpoints:
            try:
                self.load_view(identifier)
                return True
            except NoSuchViewError:
                return False

        response = self._session.head(
            self.url(Endpoints.view_exists, prefixed=True, **self._split_identifier_for_path(identifier, IdentifierKind.VIEW)),
        )
        if response.status_code == 404:
            return False
        if response.status_code in [200, 204]:
            return True

        try:
            response.raise_for_status()
        except HTTPError as exc:
            _handle_non_200_response(exc, {})

        return False

    @retry(**_RETRY_ARGS)
    @override
    def register_view(self, identifier: str | Identifier, metadata_location: str) -> View:
        self._check_endpoint(Capability.V1_REGISTER_VIEW)
        namespace_and_view = self._split_identifier_for_path(identifier, IdentifierKind.VIEW)
        identifier_tuple = self._identifier_to_validated_tuple(identifier)
        if self.table_exists(identifier):
            raise TableAlreadyExistsError(f"Table {'.'.join(identifier_tuple)} already exists")

        request = RegisterViewRequest(name=identifier_tuple[-1], metadata_location=metadata_location)
        serialized_json = request.model_dump_json().encode(UTF8)
        response = self._session.post(
            self.url(Endpoints.register_view, namespace=namespace_and_view["namespace"]),
            data=serialized_json,
            headers=self._mutation_headers(),
        )
        try:
            response.raise_for_status()
        except HTTPError as exc:
            error_handler: dict[int, type[Exception]] = {409: ViewAlreadyExistsError}
            # A 404 can also mean that the metadata file does not exist
            if _error_type(exc) == "NoSuchNamespaceException":
                error_handler[404] = NoSuchNamespaceError
            _handle_non_200_response(exc, error_handler)

        view_response = ViewResponse.model_validate_json(response.text)
        return self._response_to_view(self.identifier_to_tuple(identifier), view_response)

    @retry(**_RETRY_ARGS)
    @override
    def drop_view(self, identifier: str | Identifier) -> None:
        self._check_endpoint(Capability.V1_DELETE_VIEW)
        response = self._session.delete(
            self.url(Endpoints.drop_view, prefixed=True, **self._split_identifier_for_path(identifier, IdentifierKind.VIEW)),
            headers=self._mutation_headers(),
        )
        try:
            response.raise_for_status()
        except HTTPError as exc:
            _handle_non_200_response(exc, {404: NoSuchViewError})

    @retry(**_RETRY_ARGS)
    @override
    def rename_view(self, from_identifier: str | Identifier, to_identifier: str | Identifier) -> None:
        self._check_endpoint(Capability.V1_RENAME_VIEW)
        source = self._split_identifier_for_json(from_identifier)
        destination = self._split_identifier_for_json(to_identifier)

        # Ensure that namespaces exist on source and destination.
        source_namespace = source["namespace"]
        if not self.namespace_exists(source_namespace):
            raise NoSuchNamespaceError(f"Source namespace does not exist: {source_namespace}")

        destination_namespace = destination["namespace"]
        if not self.namespace_exists(destination_namespace):
            raise NoSuchNamespaceError(f"Destination namespace does not exist: {destination_namespace}")

        payload = {"source": source, "destination": destination}
        response = self._session.post(self.url(Endpoints.rename_view), json=payload, headers=self._mutation_headers())
        try:
            response.raise_for_status()
        except HTTPError as exc:
            _handle_non_200_response(exc, {404: NoSuchViewError, 409: ViewAlreadyExistsError})

    def _close_auth_manager(self) -> None:
        if callable(close := getattr(self._auth_manager, "close", None)):
            close()

    def close(self) -> None:
        """Close the catalog and release Session connection adapters.

        This method closes mounted HttpAdapters' pooled connections and any active Proxy pooled connections.
        """
        self._session.close()
        self._close_auth_manager()
