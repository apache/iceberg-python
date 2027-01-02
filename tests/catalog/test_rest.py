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

import base64
import hashlib
import json
import os
import pickle
import platform
import time
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import timedelta
from typing import Any, cast
from unittest import mock
from urllib.parse import parse_qs, quote, urlsplit

import pytest
from pydantic import ValidationError
from requests import Request
from requests.adapters import HTTPAdapter
from requests.exceptions import ConnectionError, HTTPError
from requests.utils import DEFAULT_CA_BUNDLE_PATH
from requests_mock import Mocker

import pyiceberg
from pyiceberg.catalog import TOKEN, PropertiesUpdateSummary, load_catalog
from pyiceberg.catalog.rest import (
    DEFAULT_ENDPOINTS,
    EMPTY_BODY_SHA256,
    IDEMPOTENCY_KEY_HEADER,
    OAUTH2_SERVER_URI,
    PAGE_SIZE,
    REST_AUTH_BASIC_PASSWORD,
    REST_AUTH_BASIC_USERNAME,
    REST_AUTH_TYPE,
    REST_CLIENT_CONNECTION_TIMEOUT_MS,
    REST_CLIENT_MAX_RETRIES,
    REST_CLIENT_RETRY_BACKOFF_FACTOR,
    REST_CLIENT_SOCKET_TIMEOUT_MS,
    SIGV4_MAX_RETRIES,
    SIGV4_MAX_RETRIES_DEFAULT,
    SNAPSHOT_LOADING_MODE,
    Capability,
    ConfigResponse,
    Endpoint,
    HttpMethod,
    RestCatalog,
    ScanPlanningMode,
    TableResponse,
    ViewResponse,
    _parse_idempotency_key_lifetime,
    _RetryTimeoutHTTPAdapter,
)
from pyiceberg.catalog.rest.auth import BasicAuthManager, GoogleAuthManager, LegacyOAuth2AuthManager, NoopAuthManager
from pyiceberg.exceptions import (
    AuthorizationExpiredError,
    CommitFailedException,
    CommitStateUnknownException,
    NamespaceAlreadyExistsError,
    NamespaceNotEmptyError,
    NoSuchIdentifierError,
    NoSuchNamespaceError,
    NoSuchTableError,
    NoSuchViewError,
    OAuthError,
    RESTError,
    ServerError,
    ServiceUnavailableError,
    TableAlreadyExistsError,
    ViewAlreadyExistsError,
)
from pyiceberg.io import ARROW_FILE_IO, FSSPEC_FILE_IO, PY_IO_IMPL, load_file_io
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.table.labels import FieldLabel, Labels
from pyiceberg.table.metadata import TableMetadataV1
from pyiceberg.table.sorting import SortField, SortOrder
from pyiceberg.transforms import IdentityTransform, TruncateTransform
from pyiceberg.typedef import Identifier, RecursiveDict
from pyiceberg.types import IntegerType, NestedField, StringType, StructType
from pyiceberg.utils.config import Config
from pyiceberg.view import View
from pyiceberg.view.metadata import ViewMetadata, ViewVersion

TEST_URI = "https://iceberg-test-catalog/"
TEST_CREDENTIALS = "client:secret_with:colon"
TEST_OAUTH2_SERVER_URI = "https://auth-endpoint/"
TEST_TOKEN = "some_jwt_token"
TEST_SCOPE = "openid_offline_corpds_ds_profile"
TEST_AUDIENCE = "test_audience"
TEST_RESOURCE = "test_resource"

TEST_HEADERS = {
    "Content-type": "application/json",
    "User-Agent": f"pyiceberg/{pyiceberg.__version__} ({platform.python_implementation().lower()} {platform.python_version()})",
    "Authorization": f"Bearer {TEST_TOKEN}",
    "X-Iceberg-Access-Delegation": "vended-credentials",
}
OAUTH_TEST_HEADERS = {
    "Content-type": "application/x-www-form-urlencoded",
}

TEST_SUPPORTED_ENDPOINTS = [
    Capability.V1_LIST_NAMESPACES,
    Capability.V1_LOAD_NAMESPACE,
    Capability.V1_NAMESPACE_EXISTS,
    Capability.V1_UPDATE_NAMESPACE,
    Capability.V1_CREATE_NAMESPACE,
    Capability.V1_DELETE_NAMESPACE,
    Capability.V1_LIST_TABLES,
    Capability.V1_LOAD_TABLE,
    Capability.V1_TABLE_EXISTS,
    Capability.V1_CREATE_TABLE,
    Capability.V1_UPDATE_TABLE,
    Capability.V1_DELETE_TABLE,
    Capability.V1_RENAME_TABLE,
    Capability.V1_REGISTER_TABLE,
    Capability.V1_UNREGISTER_TABLE,
    Capability.V1_LOAD_CREDENTIALS,
    Capability.V1_LIST_VIEWS,
    Capability.V1_LOAD_VIEW,
    Capability.V1_VIEW_EXISTS,
    Capability.V1_CREATE_VIEW,
    Capability.V1_UPDATE_VIEW,
    Capability.V1_REGISTER_VIEW,
    Capability.V1_DELETE_VIEW,
    Capability.V1_RENAME_VIEW,
    Capability.V1_SUBMIT_TABLE_SCAN_PLAN,
    Capability.V1_TABLE_SCAN_PLAN_TASKS,
]


@pytest.fixture
def example_table_metadata_with_snapshot_v1_rest_json(example_table_metadata_with_snapshot_v1: dict[str, Any]) -> dict[str, Any]:
    return {
        "metadata-location": "s3://warehouse/database/table/metadata/00001-5f2f8166-244c-4eae-ac36-384ecdec81fc.gz.metadata.json",
        "metadata": example_table_metadata_with_snapshot_v1,
        "config": {
            "client.factory": "io.tabular.iceberg.catalog.TabularAwsClientFactory",
            "region": "us-west-2",
        },
    }


@pytest.fixture
def example_table_metadata_with_no_location(example_table_metadata_with_snapshot_v1: dict[str, Any]) -> dict[str, Any]:
    return {
        "metadata": example_table_metadata_with_snapshot_v1,
        "config": {
            "client.factory": "io.tabular.iceberg.catalog.TabularAwsClientFactory",
            "region": "us-west-2",
        },
    }


@pytest.fixture
def example_table_metadata_no_snapshot_v1_rest_json(example_table_metadata_no_snapshot_v1: dict[str, Any]) -> dict[str, Any]:
    return {
        "metadata-location": "s3://warehouse/database/table/metadata.json",
        "metadata": example_table_metadata_no_snapshot_v1,
        "config": {
            "client.factory": "io.tabular.iceberg.catalog.TabularAwsClientFactory",
            "region": "us-west-2",
        },
    }


@pytest.fixture
def example_view_metadata_rest_json(example_view_metadata_v1: dict[str, Any]) -> dict[str, Any]:
    return {
        "metadata-location": "s3://warehouse/database/table/metadata/00001-5f2f8166-244c-4eae-ac36-384ecdec81fc.gz.metadata.json",
        "metadata": example_view_metadata_v1,
        "config": {
            "client.factory": "io.tabular.iceberg.catalog.TabularAwsClientFactory",
            "region": "us-west-2",
        },
    }


@pytest.fixture
def rest_mock(requests_mock: Mocker) -> Mocker:
    """Takes the default requests_mock and adds the config endpoint to it

    This endpoint is called when initializing the rest catalog
    """
    requests_mock.get(
        f"{TEST_URI}v1/config",
        json={"defaults": {}, "overrides": {}, "endpoints": [str(endpoint) for endpoint in TEST_SUPPORTED_ENDPOINTS]},
        status_code=200,
    )
    return requests_mock


def test_no_uri_supplied() -> None:
    with pytest.raises(KeyError):
        RestCatalog("production")


@pytest.mark.filterwarnings(
    "ignore:Deprecated in 0.8.0, will be removed in 1.0.0. "
    "Iceberg REST client is missing the OAuth2 server URI:DeprecationWarning"
)
def test_token_200(rest_mock: Mocker) -> None:
    rest_mock.post(
        f"{TEST_URI}v1/oauth/tokens",
        json={
            "access_token": TEST_TOKEN,
            "token_type": "Bearer",
            "expires_in": 86400,
            "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
            "scope": "openid offline",
            "refresh_token": "refresh_token",
        },
        status_code=200,
        request_headers=OAUTH_TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, credential=TEST_CREDENTIALS)
    prepared = catalog._session.prepare_request(Request("GET", TEST_URI))
    assert prepared.headers["Authorization"] == f"Bearer {TEST_TOKEN}"


@pytest.mark.filterwarnings(
    "ignore:Deprecated in 0.8.0, will be removed in 1.0.0. "
    "Iceberg REST client is missing the OAuth2 server URI:DeprecationWarning"
)
def test_token_200_without_optional_fields(rest_mock: Mocker) -> None:
    rest_mock.post(
        f"{TEST_URI}v1/oauth/tokens",
        json={
            "access_token": TEST_TOKEN,
            "token_type": "Bearer",
        },
        status_code=200,
        request_headers=OAUTH_TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, credential=TEST_CREDENTIALS)
    prepared = catalog._session.prepare_request(Request("GET", TEST_URI))
    assert prepared.headers["Authorization"] == f"Bearer {TEST_TOKEN}"


@pytest.mark.filterwarnings(
    "ignore:Deprecated in 0.8.0, will be removed in 1.0.0. "
    "Iceberg REST client is missing the OAuth2 server URI:DeprecationWarning"
)
def test_token_with_optional_oauth_params(rest_mock: Mocker) -> None:
    mock_request = rest_mock.post(
        f"{TEST_URI}v1/oauth/tokens",
        json={
            "access_token": TEST_TOKEN,
            "token_type": "Bearer",
            "expires_in": 86400,
            "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
        },
        status_code=200,
        request_headers=OAUTH_TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, credential=TEST_CREDENTIALS, audience=TEST_AUDIENCE, resource=TEST_RESOURCE)
    prepared = catalog._session.prepare_request(Request("GET", TEST_URI))
    assert prepared.headers["Authorization"] == f"Bearer {TEST_TOKEN}"
    assert TEST_AUDIENCE in mock_request.last_request.text
    assert TEST_RESOURCE in mock_request.last_request.text


@pytest.mark.filterwarnings(
    "ignore:Deprecated in 0.8.0, will be removed in 1.0.0. "
    "Iceberg REST client is missing the OAuth2 server URI:DeprecationWarning"
)
def test_token_with_optional_oauth_params_as_empty(rest_mock: Mocker) -> None:
    mock_request = rest_mock.post(
        f"{TEST_URI}v1/oauth/tokens",
        json={
            "access_token": TEST_TOKEN,
            "token_type": "Bearer",
            "expires_in": 86400,
            "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
        },
        status_code=200,
        request_headers=OAUTH_TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, credential=TEST_CREDENTIALS, audience="", resource="")
    prepared = catalog._session.prepare_request(Request("GET", TEST_URI))
    assert prepared.headers["Authorization"] == f"Bearer {TEST_TOKEN}"
    assert TEST_AUDIENCE not in mock_request.last_request.text
    assert TEST_RESOURCE not in mock_request.last_request.text


@pytest.mark.filterwarnings(
    "ignore:Deprecated in 0.8.0, will be removed in 1.0.0. "
    "Iceberg REST client is missing the OAuth2 server URI:DeprecationWarning"
)
def test_token_with_default_scope(rest_mock: Mocker) -> None:
    mock_request = rest_mock.post(
        f"{TEST_URI}v1/oauth/tokens",
        json={
            "access_token": TEST_TOKEN,
            "token_type": "Bearer",
            "expires_in": 86400,
            "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
        },
        status_code=200,
        request_headers=OAUTH_TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, credential=TEST_CREDENTIALS)
    prepared = catalog._session.prepare_request(Request("GET", TEST_URI))
    assert prepared.headers["Authorization"] == f"Bearer {TEST_TOKEN}"
    assert "catalog" in mock_request.last_request.text


@pytest.mark.filterwarnings(
    "ignore:Deprecated in 0.8.0, will be removed in 1.0.0. "
    "Iceberg REST client is missing the OAuth2 server URI:DeprecationWarning"
)
def test_token_with_custom_scope(rest_mock: Mocker) -> None:
    mock_request = rest_mock.post(
        f"{TEST_URI}v1/oauth/tokens",
        json={
            "access_token": TEST_TOKEN,
            "token_type": "Bearer",
            "expires_in": 86400,
            "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
        },
        status_code=200,
        request_headers=OAUTH_TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, credential=TEST_CREDENTIALS, scope=TEST_SCOPE)
    prepared = catalog._session.prepare_request(Request("GET", TEST_URI))
    assert prepared.headers["Authorization"] == f"Bearer {TEST_TOKEN}"
    assert TEST_SCOPE in mock_request.last_request.text


@pytest.mark.filterwarnings(
    "ignore:Deprecated in 0.8.0, will be removed in 1.0.0. "
    "Iceberg REST client is missing the OAuth2 server URI:DeprecationWarning"
)
def test_token_200_w_oauth2_server_uri(rest_mock: Mocker) -> None:
    rest_mock.post(
        TEST_OAUTH2_SERVER_URI,
        json={
            "access_token": TEST_TOKEN,
            "token_type": "Bearer",
            "expires_in": 86400,
            "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
        },
        status_code=200,
        request_headers=OAUTH_TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, credential=TEST_CREDENTIALS, **{OAUTH2_SERVER_URI: TEST_OAUTH2_SERVER_URI})
    prepared = catalog._session.prepare_request(Request("GET", TEST_URI))
    assert prepared.headers["Authorization"] == f"Bearer {TEST_TOKEN}"


@pytest.mark.filterwarnings(
    "ignore:Deprecated in 0.8.0, will be removed in 1.0.0. "
    "Iceberg REST client is missing the OAuth2 server URI:DeprecationWarning"
)
def test_config_200(requests_mock: Mocker) -> None:
    requests_mock.get(
        f"{TEST_URI}v1/config",
        json={"defaults": {}, "overrides": {}},
        status_code=200,
    )
    requests_mock.post(
        f"{TEST_URI}v1/oauth/tokens",
        json={
            "access_token": TEST_TOKEN,
            "token_type": "Bearer",
            "expires_in": 86400,
            "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
        },
        status_code=200,
        request_headers=OAUTH_TEST_HEADERS,
    )
    RestCatalog("rest", uri=TEST_URI, credential=TEST_CREDENTIALS, warehouse="s3://some-bucket")

    assert requests_mock.called
    # The token is fetched for the config request, and again for the catalog session
    assert requests_mock.call_count == 3

    history = requests_mock.request_history
    assert history[1].method == "GET"
    assert history[1].url == "https://iceberg-test-catalog/v1/config?warehouse=s3%3A%2F%2Fsome-bucket"


def test_properties_sets_headers(requests_mock: Mocker) -> None:
    requests_mock.get(
        f"{TEST_URI}v1/config",
        json={"defaults": {}, "overrides": {}},
        status_code=200,
    )

    catalog = RestCatalog(
        "rest",
        uri=TEST_URI,
        warehouse="s3://some-bucket",
        **{"header.Content-Type": "application/vnd.api+json", "header.Customized-Header": "some/value"},
    )

    assert catalog._session.headers.get("Content-type") == "application/json", (
        "Expected 'Content-Type' default header not to be overwritten"
    )
    assert requests_mock.last_request.headers["Content-type"] == "application/json", (
        "Config request did not include expected 'Content-Type' header"
    )

    assert catalog._session.headers.get("Customized-Header") == "some/value", (
        "Expected 'Customized-Header' header to be 'some/value'"
    )
    assert requests_mock.last_request.headers["Customized-Header"] == "some/value", (
        "Config request did not include expected 'Customized-Header' header"
    )


def test_config_sets_headers(requests_mock: Mocker) -> None:
    namespace = "leden"
    requests_mock.get(
        f"{TEST_URI}v1/config",
        json={
            "defaults": {"header.Content-Type": "application/vnd.api+json", "header.Customized-Header": "some/value"},
            "overrides": {},
        },
        status_code=200,
    )
    requests_mock.post(f"{TEST_URI}v1/namespaces", json={"namespace": [namespace], "properties": {}}, status_code=200)
    catalog = RestCatalog("rest", uri=TEST_URI, warehouse="s3://some-bucket")
    catalog.create_namespace(namespace)

    assert catalog._session.headers.get("Content-type") == "application/json", (
        "Expected 'Content-Type' default header not to be overwritten"
    )
    assert requests_mock.last_request.headers["Content-type"] == "application/json", (
        "Create namespace request did not include expected 'Content-Type' header"
    )

    assert catalog._session.headers.get("Customized-Header") == "some/value", (
        "Expected 'Customized-Header' header to be 'some/value'"
    )
    assert requests_mock.last_request.headers["Customized-Header"] == "some/value", (
        "Create namespace request did not include expected 'Customized-Header' header"
    )


@pytest.mark.parametrize(
    "properties, expected_header",
    [
        pytest.param({}, None, id="no-auth"),
        pytest.param({"header.Authorization": "Basic dXNlcjpwYXNzd29yZA=="}, "Basic dXNlcjpwYXNzd29yZA==", id="header"),
        pytest.param({"header.authorization": f"Bearer {TEST_TOKEN}"}, f"Bearer {TEST_TOKEN}", id="lower-case-header"),
    ],
)
def test_authorization_header_without_token(rest_mock: Mocker, properties: dict[str, str], expected_header: str | None) -> None:
    rest_mock.get(f"{TEST_URI}v1/namespaces", json={"namespaces": []}, status_code=200)

    RestCatalog("rest", uri=TEST_URI, **properties).list_namespaces()

    assert [request.headers.get("Authorization") for request in rest_mock.request_history] == [expected_header, expected_header]


@pytest.mark.filterwarnings(
    "ignore:Deprecated in 0.8.0, will be removed in 1.0.0. "
    "Iceberg REST client is missing the OAuth2 server URI:DeprecationWarning"
)
def test_token_400(rest_mock: Mocker) -> None:
    rest_mock.post(
        f"{TEST_URI}v1/oauth/tokens",
        json={"error": "invalid_client", "error_description": "Credentials for key invalid_key do not match"},
        status_code=400,
        request_headers=OAUTH_TEST_HEADERS,
    )

    with pytest.raises(OAuthError) as e:
        RestCatalog("rest", uri=TEST_URI, credential=TEST_CREDENTIALS)
    assert str(e.value) == "invalid_client: Credentials for key invalid_key do not match"


@pytest.mark.filterwarnings(
    "ignore:Deprecated in 0.8.0, will be removed in 1.0.0. "
    "Iceberg REST client is missing the OAuth2 server URI:DeprecationWarning"
)
def test_token_401(rest_mock: Mocker) -> None:
    message = "invalid_client"
    rest_mock.post(
        f"{TEST_URI}v1/oauth/tokens",
        json={"error": "invalid_client", "error_description": "Unknown or invalid client"},
        status_code=401,
        request_headers=OAUTH_TEST_HEADERS,
    )

    with pytest.raises(OAuthError) as e:
        RestCatalog("rest", uri=TEST_URI, credential=TEST_CREDENTIALS)
    assert message in str(e.value)


def test_list_tables_200(rest_mock: Mocker) -> None:
    namespace = "examples"
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/{namespace}/tables",
        json={"identifiers": [{"namespace": ["examples"], "name": "fooshare"}]},
        status_code=200,
        request_headers=TEST_HEADERS,
    )

    assert RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).list_tables(namespace) == [("examples", "fooshare")]
    assert rest_mock.last_request.qs == {"pagetoken": [""]}


def test_list_tables_paginated_200(rest_mock: Mocker) -> None:
    namespace = "examples"
    # First page with next-page-token
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/{namespace}/tables",
        json={
            "identifiers": [
                {"namespace": ["examples"], "name": "table1"},
                {"namespace": ["examples"], "name": "table2"},
            ],
            "next-page-token": "page2token",
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    # Second page with next-page-token
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/{namespace}/tables?pageToken=page2token",
        json={
            "identifiers": [
                {"namespace": ["examples"], "name": "table3"},
            ],
            "next-page-token": "page3token",
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    # Third page without next-page-token (last page)
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/{namespace}/tables?pageToken=page3token",
        json={
            "identifiers": [
                {"namespace": ["examples"], "name": "table4"},
            ],
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )

    result = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).list_tables(namespace)
    assert result == [
        ("examples", "table1"),
        ("examples", "table2"),
        ("examples", "table3"),
        ("examples", "table4"),
    ]


def test_list_tables_paginated_200_none_next_page_token(rest_mock: Mocker) -> None:
    namespace = "examples"
    # First page with next-page-token
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/{namespace}/tables",
        json={
            "identifiers": [
                {"namespace": ["examples"], "name": "table1"},
                {"namespace": ["examples"], "name": "table2"},
            ],
            "next-page-token": "page2token",
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    # The last page with NONE next-page-token
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/{namespace}/tables?pageToken=page2token",
        json={
            "identifiers": [
                {"namespace": ["examples"], "name": "table3"},
            ],
            "next-page-token": None,
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )

    result = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).list_tables(namespace)
    assert result == [
        ("examples", "table1"),
        ("examples", "table2"),
        ("examples", "table3"),
    ]


def test_list_tables_page_size(rest_mock: Mocker) -> None:
    namespace = "examples"
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/{namespace}/tables",
        json={
            "identifiers": [
                {"namespace": ["examples"], "name": "table1"},
                {"namespace": ["examples"], "name": "table2"},
            ],
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )

    result = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN, **{PAGE_SIZE: "100"}).list_tables(namespace)
    assert rest_mock.last_request.url == f"{TEST_URI}v1/namespaces/examples/tables?pageSize=100&pageToken="

    assert result == [
        ("examples", "table1"),
        ("examples", "table2"),
    ]


@pytest.mark.parametrize(
    "list_method, path, first_page, second_page, expected",
    [
        pytest.param(
            "list_tables",
            "v1/namespaces/examples/tables",
            {"identifiers": [{"namespace": ["examples"], "name": "table1"}], "next-page-token": "page2token"},
            {"identifiers": [{"namespace": ["examples"], "name": "table2"}]},
            [("examples", "table1"), ("examples", "table2")],
            id="tables",
        ),
        pytest.param(
            "list_views",
            "v1/namespaces/examples/views",
            {"identifiers": [{"namespace": ["examples"], "name": "view1"}], "next-page-token": "page2token"},
            {"identifiers": [{"namespace": ["examples"], "name": "view2"}]},
            [("examples", "view1"), ("examples", "view2")],
            id="views",
        ),
        pytest.param(
            "list_namespaces",
            "v1/namespaces",
            {"namespaces": [["ns1"]], "next-page-token": "page2token"},
            {"namespaces": [["ns2"]]},
            [("ns1",), ("ns2",)],
            id="namespaces",
        ),
    ],
)
def test_list_page_size_paginated(
    rest_mock: Mocker,
    list_method: str,
    path: str,
    first_page: dict[str, Any],
    second_page: dict[str, Any],
    expected: list[Identifier],
) -> None:
    rest_mock.get(
        f"{TEST_URI}{path}?pageSize=1&pageToken=",
        complete_qs=True,
        json=first_page,
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    rest_mock.get(
        f"{TEST_URI}{path}?pageSize=1&pageToken=page2token",
        complete_qs=True,
        json=second_page,
        status_code=200,
        request_headers=TEST_HEADERS,
    )

    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN, **{PAGE_SIZE: "1"})
    result = catalog.list_namespaces() if list_method == "list_namespaces" else getattr(catalog, list_method)("examples")
    assert result == expected


def test_list_tables_200_sigv4(rest_mock: Mocker) -> None:
    namespace = "examples"
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/{namespace}/tables",
        json={"identifiers": [{"namespace": ["examples"], "name": "fooshare"}]},
        status_code=200,
        request_headers=TEST_HEADERS,
    )

    assert RestCatalog("rest", **{"uri": TEST_URI, "token": TEST_TOKEN, "rest.sigv4-enabled": "true"}).list_tables(namespace) == [
        ("examples", "fooshare")
    ]
    assert rest_mock.called


def test_sigv4_sign_request_without_body(rest_mock: Mocker) -> None:
    existing_token = "existing_token"

    catalog = RestCatalog(
        "rest",
        **{
            "uri": TEST_URI,
            "token": existing_token,
            "rest.sigv4-enabled": "true",
            "rest.signing-region": "us-west-2",
            "client.access-key-id": "id",
            "client.secret-access-key": "secret",
        },
    )

    prepared = catalog._session.prepare_request(Request("GET", f"{TEST_URI}v1/config"))
    adapter = catalog._session.adapters[catalog.uri]
    assert isinstance(adapter, HTTPAdapter)
    adapter.add_headers(prepared)

    assert prepared.headers["Authorization"].startswith("AWS4-HMAC-SHA256")
    assert prepared.headers["Original-Authorization"] == f"Bearer {existing_token}"
    assert prepared.headers["x-amz-content-sha256"] == EMPTY_BODY_SHA256


def test_sigv4_sign_request_with_body(rest_mock: Mocker) -> None:
    existing_token = "existing_token"

    catalog = RestCatalog(
        "rest",
        **{
            "uri": TEST_URI,
            "token": existing_token,
            "rest.sigv4-enabled": "true",
            "rest.signing-region": "us-west-2",
            "client.access-key-id": "id",
            "client.secret-access-key": "secret",
        },
    )

    prepared = catalog._session.prepare_request(
        Request(
            "POST",
            f"{TEST_URI}v1/namespaces",
            data={"namespace": "asdfasd"},
        )
    )
    adapter = catalog._session.adapters[catalog.uri]
    assert isinstance(adapter, HTTPAdapter)
    adapter.add_headers(prepared)

    assert prepared.headers["Authorization"].startswith("AWS4-HMAC-SHA256")
    assert prepared.headers["Original-Authorization"] == f"Bearer {existing_token}"
    assert isinstance(prepared.body, str)
    assert prepared.headers["x-amz-content-sha256"] == hashlib.sha256(prepared.body.encode("utf-8")).hexdigest()


@pytest.mark.parametrize(
    "properties, expected_header",
    [
        pytest.param({}, None, id="no-auth"),
        pytest.param({"header.Authorization": "Basic dXNlcjpwYXNzd29yZA=="}, "Basic dXNlcjpwYXNzd29yZA==", id="header"),
    ],
)
def test_sigv4_sign_request_without_token(rest_mock: Mocker, properties: dict[str, str], expected_header: str | None) -> None:
    catalog = RestCatalog(
        "rest",
        **{
            "uri": TEST_URI,
            "rest.sigv4-enabled": "true",
            "rest.signing-region": "us-west-2",
            "client.access-key-id": "id",
            "client.secret-access-key": "secret",
            **properties,
        },
    )

    prepared = catalog._session.prepare_request(Request("GET", f"{TEST_URI}v1/config"))
    adapter = catalog._session.adapters[catalog.uri]
    assert isinstance(adapter, HTTPAdapter)
    adapter.add_headers(prepared)

    assert prepared.headers["Authorization"].startswith("AWS4-HMAC-SHA256")
    assert prepared.headers.get("Original-Authorization") == expected_header


@pytest.mark.parametrize(
    "request_kwargs",
    [
        pytest.param({"json": {"namespace": ["ns"]}}, id="bytes-body"),
        pytest.param({"data": {"namespace": "ns"}}, id="str-body"),
        pytest.param({}, id="empty-body"),
    ],
)
def test_sigv4_content_sha256_header_is_the_signed_payload_hash(rest_mock: Mocker, request_kwargs: dict[str, Any]) -> None:
    from botocore.auth import SigV4Auth
    from botocore.credentials import Credentials

    catalog = RestCatalog(
        "rest",
        **{
            "uri": TEST_URI,
            "token": TEST_TOKEN,
            "rest.sigv4-enabled": "true",
            "rest.signing-region": "us-west-2",
            "client.access-key-id": "id",
            "client.secret-access-key": "secret",
        },
    )

    prepared = catalog._session.prepare_request(Request("POST", f"{TEST_URI}v1/namespaces", **request_kwargs))
    adapter = catalog._session.adapters[catalog.uri]
    assert isinstance(adapter, HTTPAdapter)
    with mock.patch("botocore.auth.SigV4Auth.add_auth", autospec=True) as add_auth:
        adapter.add_headers(prepared)

    # The header must equal the SHA256 botocore computes from the body, which is the
    # payload hash in the canonical request that gets signed.
    signed_request = add_auth.call_args.args[1]
    signer = SigV4Auth(Credentials("id", "secret"), "execute-api", "us-west-2")
    content_sha256 = prepared.headers["x-amz-content-sha256"]
    assert content_sha256 == signer.payload(signed_request)
    assert signer.canonical_request(signed_request).splitlines()[-1] == content_sha256


def test_sigv4_sign_request_keeps_blank_query_params(rest_mock: Mocker) -> None:
    from botocore.auth import SigV4Auth
    from botocore.credentials import Credentials

    catalog = RestCatalog(
        "rest",
        **{
            "uri": TEST_URI,
            "token": TEST_TOKEN,
            "rest.sigv4-enabled": "true",
            "rest.signing-region": "us-west-2",
            "client.access-key-id": "id",
            "client.secret-access-key": "secret",
        },
    )

    prepared = catalog._session.prepare_request(
        Request("GET", f"{TEST_URI}v1/namespaces", params={"pageSize": "1", "pageToken": ""})
    )
    adapter = catalog._session.adapters[catalog.uri]
    assert isinstance(adapter, HTTPAdapter)
    with mock.patch("botocore.auth.SigV4Auth.add_auth", autospec=True) as add_auth:
        adapter.add_headers(prepared)

    signed_request = add_auth.call_args.args[1]
    canonical_query_string = SigV4Auth(Credentials("id", "secret"), "execute-api", "us-west-2").canonical_query_string(
        signed_request
    )
    assert canonical_query_string == "pageSize=1&pageToken="


def test_sigv4_adapter_default_retry_config(rest_mock: Mocker) -> None:
    catalog = RestCatalog(
        "rest",
        **{
            "uri": TEST_URI,
            "token": TEST_TOKEN,
            "rest.sigv4-enabled": "true",
            "rest.signing-region": "us-west-2",
            "client.access-key-id": "id",
            "client.secret-access-key": "secret",
        },
    )

    adapter = catalog._session.adapters[catalog.uri]
    assert isinstance(adapter, HTTPAdapter)
    assert adapter.max_retries.total == SIGV4_MAX_RETRIES_DEFAULT


def test_sigv4_adapter_override_retry_config(rest_mock: Mocker) -> None:
    catalog = RestCatalog(
        "rest",
        **{
            "uri": TEST_URI,
            "token": TEST_TOKEN,
            "rest.sigv4-enabled": "true",
            "rest.signing-region": "us-west-2",
            "client.access-key-id": "id",
            "client.secret-access-key": "secret",
            SIGV4_MAX_RETRIES: "3",
        },
    )

    adapter = catalog._session.adapters[catalog.uri]
    assert isinstance(adapter, HTTPAdapter)
    assert adapter.max_retries.total == 3


def test_sigv4_uses_client_profile_name(rest_mock: Mocker) -> None:
    with mock.patch("boto3.Session") as mock_session:
        RestCatalog(
            "rest",
            **{
                "uri": TEST_URI,
                "token": TEST_TOKEN,
                "rest.sigv4-enabled": "true",
                "rest.signing-region": "us-west-2",
                "client.profile-name": "rest-profile",
            },
        )

    mock_session.assert_called_with(
        profile_name="rest-profile",
        region_name=None,
        botocore_session=None,
        aws_access_key_id=None,
        aws_secret_access_key=None,
        aws_session_token=None,
    )


def test_list_tables_404(rest_mock: Mocker) -> None:
    namespace = "examples"
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/{namespace}/tables",
        json={
            "error": {
                "message": "Namespace does not exist: personal in warehouse 8bcb0838-50fc-472d-9ddb-8feb89ef5f1e",
                "type": "NoSuchNamespaceException",
                "code": 404,
            }
        },
        status_code=404,
        request_headers=TEST_HEADERS,
    )
    with pytest.raises(NoSuchNamespaceError) as e:
        RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).list_tables(namespace)
    assert "Namespace does not exist" in str(e.value)


def test_list_views_200(rest_mock: Mocker) -> None:
    namespace = "examples"
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/{namespace}/views",
        json={"identifiers": [{"namespace": ["examples"], "name": "fooshare"}]},
        status_code=200,
        request_headers=TEST_HEADERS,
    )

    assert RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).list_views(namespace) == [("examples", "fooshare")]
    assert rest_mock.last_request.qs == {"pagetoken": [""]}


def test_list_views_paginated_200(rest_mock: Mocker) -> None:
    namespace = "examples"
    # First page with next-page-token
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/{namespace}/views",
        json={
            "identifiers": [
                {"namespace": ["examples"], "name": "view1"},
                {"namespace": ["examples"], "name": "view2"},
            ],
            "next-page-token": "page2token",
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    # Second page with next-page-token
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/{namespace}/views?pageToken=page2token",
        json={
            "identifiers": [
                {"namespace": ["examples"], "name": "view3"},
            ],
            "next-page-token": "page3token",
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    # Third page without next-page-token (last page)
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/{namespace}/views?pageToken=page3token",
        json={
            "identifiers": [
                {"namespace": ["examples"], "name": "view4"},
            ],
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )

    result = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).list_views(namespace)
    assert result == [
        ("examples", "view1"),
        ("examples", "view2"),
        ("examples", "view3"),
        ("examples", "view4"),
    ]


def test_list_views_paginated_200_none_next_page_token(rest_mock: Mocker) -> None:
    namespace = "examples"
    # First page with next-page-token
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/{namespace}/views",
        json={
            "identifiers": [
                {"namespace": ["examples"], "name": "view1"},
                {"namespace": ["examples"], "name": "view2"},
            ],
            "next-page-token": "page2token",
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    # The last page with NONE next-page-token
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/{namespace}/views?pageToken=page2token",
        json={
            "identifiers": [
                {"namespace": ["examples"], "name": "view3"},
            ],
            "next-page-token": None,
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )

    result = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).list_views(namespace)
    assert result == [
        ("examples", "view1"),
        ("examples", "view2"),
        ("examples", "view3"),
    ]


def test_list_views_page_size(rest_mock: Mocker) -> None:
    namespace = "examples"
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/{namespace}/views",
        json={
            "identifiers": [
                {"namespace": ["examples"], "name": "view1"},
                {"namespace": ["examples"], "name": "view2"},
            ],
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )

    result = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN, **{PAGE_SIZE: "100"}).list_views(namespace)
    assert rest_mock.last_request.url == f"{TEST_URI}v1/namespaces/examples/views?pageSize=100&pageToken="

    assert result == [
        ("examples", "view1"),
        ("examples", "view2"),
    ]


def test_list_views_invalid_page_size(rest_mock: Mocker) -> None:
    namespace = "examples"
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/{namespace}/views",
        json={
            "identifiers": [
                {"namespace": ["examples"], "name": "view1"},
                {"namespace": ["examples"], "name": "view2"},
            ],
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )

    with pytest.raises(ValueError) as e:
        RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN, **{PAGE_SIZE: "0"}).list_views(namespace)
    assert str(e.value) == "rest-page-size must be a positive integer"


def test_list_views_200_sigv4(rest_mock: Mocker) -> None:
    namespace = "examples"
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/{namespace}/views",
        json={"identifiers": [{"namespace": ["examples"], "name": "fooshare"}]},
        status_code=200,
        request_headers=TEST_HEADERS,
    )

    assert RestCatalog("rest", **{"uri": TEST_URI, "token": TEST_TOKEN, "rest.sigv4-enabled": "true"}).list_views(namespace) == [
        ("examples", "fooshare")
    ]
    assert rest_mock.called


def test_list_views_404(rest_mock: Mocker) -> None:
    namespace = "examples"
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/{namespace}/views",
        json={
            "error": {
                "message": "Namespace does not exist: personal in warehouse 8bcb0838-50fc-472d-9ddb-8feb89ef5f1e",
                "type": "NoSuchNamespaceException",
                "code": 404,
            }
        },
        status_code=404,
        request_headers=TEST_HEADERS,
    )
    with pytest.raises(NoSuchNamespaceError) as e:
        RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).list_views(namespace)
    assert "Namespace does not exist" in str(e.value)


def test_view_exists_204(rest_mock: Mocker) -> None:
    namespace = "examples"
    view = "some_view"
    rest_mock.head(
        f"{TEST_URI}v1/namespaces/{namespace}/views/{view}",
        status_code=204,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    assert catalog.view_exists((namespace, view))


def test_view_exists_404(rest_mock: Mocker) -> None:
    namespace = "examples"
    view = "some_view"
    rest_mock.head(
        f"{TEST_URI}v1/namespaces/{namespace}/views/{view}",
        status_code=404,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    assert not catalog.view_exists((namespace, view))


def test_view_exists_multilevel_namespace_404(rest_mock: Mocker) -> None:
    multilevel_namespace = "core.examples.some_namespace"
    view = "some_view"
    rest_mock.head(
        f"{TEST_URI}v1/namespaces/{multilevel_namespace}/views/{view}",
        status_code=404,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    assert not catalog.view_exists((multilevel_namespace, view))


def test_view_exists_fallback_200(requests_mock: Mocker, example_view_metadata_rest_json: dict[str, Any]) -> None:
    requests_mock.get(
        f"{TEST_URI}v1/config",
        json={"defaults": {}, "overrides": {}, "endpoints": [str(Capability.V1_LOAD_VIEW)]},
        status_code=200,
    )
    requests_mock.get(
        f"{TEST_URI}v1/namespaces/fokko/views/view",
        json=example_view_metadata_rest_json,
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    assert catalog.view_exists(("fokko", "view"))


def test_view_exists_fallback_200_legacy_server(requests_mock: Mocker, example_view_metadata_rest_json: dict[str, Any]) -> None:
    requests_mock.get(
        f"{TEST_URI}v1/config",
        json={"defaults": {"view-endpoints-supported": "true"}, "overrides": {}},
        status_code=200,
    )
    requests_mock.get(
        f"{TEST_URI}v1/namespaces/fokko/views/view",
        json=example_view_metadata_rest_json,
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    assert catalog.view_exists(("fokko", "view"))


def test_view_exists_fallback_404(requests_mock: Mocker) -> None:
    requests_mock.get(
        f"{TEST_URI}v1/config",
        json={"defaults": {}, "overrides": {}, "endpoints": [str(Capability.V1_LOAD_VIEW)]},
        status_code=200,
    )
    requests_mock.get(
        f"{TEST_URI}v1/namespaces/fokko/views/view",
        status_code=404,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    assert not catalog.view_exists(("fokko", "view"))


def test_list_namespaces_200(rest_mock: Mocker) -> None:
    rest_mock.get(
        f"{TEST_URI}v1/namespaces",
        json={"namespaces": [["default"], ["examples"], ["fokko"], ["system"]]},
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    assert RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).list_namespaces() == [
        ("default",),
        ("examples",),
        ("fokko",),
        ("system",),
    ]
    assert rest_mock.last_request.qs == {"pagetoken": [""]}


def test_list_namespace_with_parent_200(rest_mock: Mocker) -> None:
    rest_mock.get(
        f"{TEST_URI}v1/namespaces?parent=accounting",
        json={"namespaces": [["accounting", "tax"]]},
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    assert RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).list_namespaces(("accounting",)) == [
        ("accounting", "tax"),
    ]


@pytest.mark.parametrize(
    "parent",
    [
        ("accounting",),
        ("accounting", "tax"),
        ("my namespace",),
        ("dept/finance", "tax"),
        ("100%",),
        ("\u65e5\u672c",),
    ],
)
def test_list_namespace_with_parent_is_encoded_once(rest_mock: Mocker, parent: tuple[str, ...]) -> None:
    rest_mock.get(
        f"{TEST_URI}v1/namespaces",
        json={"namespaces": [[*parent, "child"]]},
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    assert RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).list_namespaces(parent) == [(*parent, "child")]
    query = parse_qs(urlsplit(rest_mock.last_request.url).query)
    assert query["parent"] == ["\x1f".join(parent)]


def test_list_namespace_with_parent_custom_separator(rest_mock: Mocker) -> None:
    rest_mock.get(
        f"{TEST_URI}v1/namespaces",
        json={"namespaces": [["my namespace", "tax", "child"]]},
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN, **{"namespace-separator": "."})
    assert catalog.list_namespaces(("my namespace", "tax")) == [("my namespace", "tax", "child")]
    query = parse_qs(urlsplit(rest_mock.last_request.url).query)
    assert query["parent"] == ["my namespace.tax"]


def test_list_namespaces_paginated_200(rest_mock: Mocker) -> None:
    # First page with next-page-token
    rest_mock.get(
        f"{TEST_URI}v1/namespaces",
        json={
            "namespaces": [["ns1"], ["ns2"]],
            "next-page-token": "page2token",
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    # Second page with next-page-token
    rest_mock.get(
        f"{TEST_URI}v1/namespaces?pageToken=page2token",
        json={
            "namespaces": [["ns3"], ["ns4"]],
            "next-page-token": "page3token",
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    # Third page without next-page-token (last page)
    rest_mock.get(
        f"{TEST_URI}v1/namespaces?pageToken=page3token",
        json={
            "namespaces": [["ns5"]],
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )

    result = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).list_namespaces()
    assert result == [
        ("ns1",),
        ("ns2",),
        ("ns3",),
        ("ns4",),
        ("ns5",),
    ]


def test_list_namespaces_with_parent_paginated_200(rest_mock: Mocker) -> None:
    # First page
    rest_mock.get(
        f"{TEST_URI}v1/namespaces?parent=accounting",
        json={
            "namespaces": [["accounting", "tax"]],
            "next-page-token": "page2",
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    # Second page (last)
    rest_mock.get(
        f"{TEST_URI}v1/namespaces?parent=accounting&pageToken=page2",
        json={
            "namespaces": [["accounting", "payroll"]],
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )

    result = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).list_namespaces(("accounting",))
    assert result == [
        ("accounting", "tax"),
        ("accounting", "payroll"),
    ]


def test_list_namespaces_paginated_200_none_next_page_token(rest_mock: Mocker) -> None:
    # First page with next-page-token
    rest_mock.get(
        f"{TEST_URI}v1/namespaces",
        json={
            "namespaces": [["ns1"], ["ns2"]],
            "next-page-token": "page2token",
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    # The last page with None next-page-token
    rest_mock.get(
        f"{TEST_URI}v1/namespaces?pageToken=page2token",
        json={
            "namespaces": [["ns3"]],
            "next-page-token": None,
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )

    result = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).list_namespaces()
    assert result == [
        ("ns1",),
        ("ns2",),
        ("ns3",),
    ]


def test_list_namespaces_page_size(rest_mock: Mocker) -> None:
    rest_mock.get(
        f"{TEST_URI}v1/namespaces",
        json={
            "namespaces": [["ns1"], ["ns2"]],
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )

    result = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN, **{PAGE_SIZE: "100"}).list_namespaces()
    assert rest_mock.last_request.url == f"{TEST_URI}v1/namespaces?pageSize=100&pageToken="

    assert result == [
        ("ns1",),
        ("ns2",),
    ]


def test_list_namespace_with_parent_404(rest_mock: Mocker) -> None:
    rest_mock.get(
        f"{TEST_URI}v1/namespaces?parent=some_namespace",
        json={
            "error": {
                "message": "Namespace provided in the `parent` query parameter is not found",
                "type": "NoSuchNamespaceException",
                "code": 404,
            }
        },
        status_code=404,
        request_headers=TEST_HEADERS,
    )

    with pytest.raises(NoSuchNamespaceError):
        RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).list_namespaces(("some_namespace",))


@pytest.mark.filterwarnings(
    "ignore:Deprecated in 0.8.0, will be removed in 1.0.0. "
    "Iceberg REST client is missing the OAuth2 server URI:DeprecationWarning"
)
@pytest.mark.parametrize("status_code", [401, 419])
def test_list_namespaces_token_expired_success_on_retries(rest_mock: Mocker, status_code: int) -> None:
    new_token = "new_jwt_token"
    new_header = dict(TEST_HEADERS)
    new_header["Authorization"] = f"Bearer {new_token}"

    namespaces = rest_mock.register_uri(
        "GET",
        f"{TEST_URI}v1/namespaces",
        [
            {
                "status_code": status_code,
                "json": {
                    "error": {
                        "message": "Authorization expired.",
                        "type": "AuthorizationExpiredError",
                        "code": status_code,
                    }
                },
                "headers": TEST_HEADERS,
            },
            {
                "status_code": 200,
                "json": {"namespaces": [["default"], ["examples"], ["fokko"], ["system"]]},
                "headers": new_header,
            },
            {
                "status_code": 200,
                "json": {"namespaces": [["default"], ["examples"], ["fokko"], ["system"]]},
                "headers": new_header,
            },
        ],
    )
    tokens = rest_mock.post(
        f"{TEST_URI}v1/oauth/tokens",
        json={
            "access_token": new_token,
            "token_type": "Bearer",
            "expires_in": 86400,
            "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
        },
        status_code=200,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN, credential=TEST_CREDENTIALS)
    # LegacyOAuth2AuthManager is created twice through `_create_session()`
    # which results in the token being refreshed twice when the RestCatalog is initialized.
    assert tokens.call_count == 2

    assert catalog.list_namespaces() == [
        ("default",),
        ("examples",),
        ("fokko",),
        ("system",),
    ]
    assert namespaces.call_count == 2
    assert tokens.call_count == 3

    assert catalog.list_namespaces() == [
        ("default",),
        ("examples",),
        ("fokko",),
        ("system",),
    ]
    assert namespaces.call_count == 3
    assert tokens.call_count == 3


def test_create_namespace_200(rest_mock: Mocker) -> None:
    namespace = "leden"
    rest_mock.post(
        f"{TEST_URI}v1/namespaces",
        json={"namespace": [namespace], "properties": {}},
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).create_namespace(namespace)


def test_create_namespace_if_exists_409(rest_mock: Mocker) -> None:
    namespace = "examples"
    rest_mock.post(
        f"{TEST_URI}v1/namespaces",
        json={
            "error": {
                "message": "Namespace already exists: fokko in warehouse 8bcb0838-50fc-472d-9ddb-8feb89ef5f1e",
                "type": "AlreadyExistsException",
                "code": 409,
            }
        },
        status_code=409,
        request_headers=TEST_HEADERS,
    )

    RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).create_namespace_if_not_exists(namespace)


def test_create_namespace_409(rest_mock: Mocker) -> None:
    namespace = "examples"
    rest_mock.post(
        f"{TEST_URI}v1/namespaces",
        json={
            "error": {
                "message": "Namespace already exists: fokko in warehouse 8bcb0838-50fc-472d-9ddb-8feb89ef5f1e",
                "type": "AlreadyExistsException",
                "code": 409,
            }
        },
        status_code=409,
        request_headers=TEST_HEADERS,
    )
    with pytest.raises(NamespaceAlreadyExistsError) as e:
        RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).create_namespace(namespace)
    assert "Namespace already exists" in str(e.value)


def test_drop_namespace_404(rest_mock: Mocker) -> None:
    namespace = "examples"
    rest_mock.delete(
        f"{TEST_URI}v1/namespaces/{namespace}",
        json={
            "error": {
                "message": "Namespace does not exist: leden in warehouse 8bcb0838-50fc-472d-9ddb-8feb89ef5f1e",
                "type": "NoSuchNamespaceException",
                "code": 404,
            }
        },
        status_code=404,
        request_headers=TEST_HEADERS,
    )
    with pytest.raises(NoSuchNamespaceError) as e:
        RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).drop_namespace(namespace)
    assert "Namespace does not exist" in str(e.value)


def test_drop_namespace_409(rest_mock: Mocker) -> None:
    namespace = "examples"
    rest_mock.delete(
        f"{TEST_URI}v1/namespaces/{namespace}",
        json={
            "error": {
                "message": "Namespace is not empty: leden in warehouse 8bcb0838-50fc-472d-9ddb-8feb89ef5f1e",
                "type": "NamespaceNotEmptyError",
                "code": 409,
            }
        },
        status_code=409,
        request_headers=TEST_HEADERS,
    )
    with pytest.raises(NamespaceNotEmptyError) as e:
        RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).drop_namespace(namespace)
    assert "Namespace is not empty" in str(e.value)


def test_load_namespace_properties_200(rest_mock: Mocker) -> None:
    namespace = "leden"
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/{namespace}",
        json={"namespace": ["fokko"], "properties": {"prop": "yes"}},
        status_code=204,
        request_headers=TEST_HEADERS,
    )
    assert RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).load_namespace_properties(namespace) == {"prop": "yes"}


def test_load_namespace_properties_200_without_properties(rest_mock: Mocker) -> None:
    namespace = "leden"
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/{namespace}",
        json={"namespace": ["leden"]},
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    assert RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).load_namespace_properties(namespace) == {}


def test_load_namespace_properties_200_with_null_properties(rest_mock: Mocker) -> None:
    namespace = "leden"
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/{namespace}",
        json={"namespace": ["leden"], "properties": None},
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    assert RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).load_namespace_properties(namespace) == {}


def test_load_namespace_properties_200_with_empty_properties(rest_mock: Mocker) -> None:
    namespace = "leden"
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/{namespace}",
        json={"namespace": ["leden"], "properties": {}},
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    assert RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).load_namespace_properties(namespace) == {}


def test_load_namespace_properties_404(rest_mock: Mocker) -> None:
    namespace = "leden"
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/{namespace}",
        json={
            "error": {
                "message": "Namespace does not exist: fokko22 in warehouse 8bcb0838-50fc-472d-9ddb-8feb89ef5f1e",
                "type": "NoSuchNamespaceException",
                "code": 404,
            }
        },
        status_code=404,
        request_headers=TEST_HEADERS,
    )
    with pytest.raises(NoSuchNamespaceError) as e:
        RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).load_namespace_properties(namespace)
    assert "Namespace does not exist" in str(e.value)


def test_update_namespace_properties_200(rest_mock: Mocker) -> None:
    rest_mock.post(
        f"{TEST_URI}v1/namespaces/fokko/properties",
        json={"removed": [], "updated": ["prop"], "missing": ["abc"]},
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    response = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).update_namespace_properties(
        ("fokko",), {"abc"}, {"prop": "yes"}
    )

    assert response == PropertiesUpdateSummary(removed=[], updated=["prop"], missing=["abc"])


@pytest.mark.parametrize(
    "response_json",
    [
        {"removed": ["a", "b"], "updated": []},
        {"removed": ["a", "b"], "updated": [], "missing": None},
    ],
)
def test_update_namespace_properties_200_without_missing(rest_mock: Mocker, response_json: dict[str, Any]) -> None:
    rest_mock.post(
        f"{TEST_URI}v1/namespaces/fokko/properties",
        json=response_json,
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    response = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).update_namespace_properties(("fokko",), {"a", "b"})

    assert response == PropertiesUpdateSummary(removed=["a", "b"], updated=[], missing=[])


def test_namespace_exists_200(rest_mock: Mocker) -> None:
    rest_mock.head(
        f"{TEST_URI}v1/namespaces/fokko",
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)

    assert catalog.namespace_exists("fokko")


def test_namespace_exists_204(rest_mock: Mocker) -> None:
    rest_mock.head(
        f"{TEST_URI}v1/namespaces/fokko",
        status_code=204,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)

    assert catalog.namespace_exists("fokko")


def test_namespace_exists_404(rest_mock: Mocker) -> None:
    rest_mock.head(
        f"{TEST_URI}v1/namespaces/fokko",
        status_code=404,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)

    assert not catalog.namespace_exists("fokko")


def test_namespace_exists_500(rest_mock: Mocker) -> None:
    rest_mock.head(
        f"{TEST_URI}v1/namespaces/fokko",
        status_code=500,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)

    with pytest.raises(ServerError):
        catalog.namespace_exists("fokko")


def test_update_namespace_properties_404(rest_mock: Mocker) -> None:
    rest_mock.post(
        f"{TEST_URI}v1/namespaces/fokko/properties",
        json={
            "error": {
                "message": "Namespace does not exist: does_not_exists in warehouse 8bcb0838-50fc-472d-9ddb-8feb89ef5f1e",
                "type": "NoSuchNamespaceException",
                "code": 404,
            }
        },
        status_code=404,
        request_headers=TEST_HEADERS,
    )
    with pytest.raises(NoSuchNamespaceError) as e:
        RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).update_namespace_properties(("fokko",), {"abc"}, {"prop": "yes"})
    assert "Namespace does not exist" in str(e.value)


def test_load_table_200(rest_mock: Mocker, example_table_metadata_with_snapshot_v1_rest_json: dict[str, Any]) -> None:
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/fokko/tables/table",
        json=example_table_metadata_with_snapshot_v1_rest_json,
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    actual = catalog.load_table(("fokko", "table"))
    expected = Table(
        identifier=("fokko", "table"),
        metadata_location=example_table_metadata_with_snapshot_v1_rest_json["metadata-location"],
        metadata=TableMetadataV1(**example_table_metadata_with_snapshot_v1_rest_json["metadata"]),
        io=load_file_io(),
        catalog=catalog,
    )
    # First compare the dicts
    assert actual.metadata.model_dump() == expected.metadata.model_dump()
    assert actual == expected


def test_load_table_200_loading_mode(
    rest_mock: Mocker, example_table_metadata_with_snapshot_v1_rest_json: dict[str, Any]
) -> None:
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/fokko/tables/table?snapshots=refs",
        json=example_table_metadata_with_snapshot_v1_rest_json,
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN, **{SNAPSHOT_LOADING_MODE: "refs"})
    actual = catalog.load_table(("fokko", "table"))
    expected = Table(
        identifier=("fokko", "table"),
        metadata_location=example_table_metadata_with_snapshot_v1_rest_json["metadata-location"],
        metadata=TableMetadataV1(**example_table_metadata_with_snapshot_v1_rest_json["metadata"]),
        io=load_file_io(),
        catalog=catalog,
    )
    # First compare the dicts
    assert actual.metadata.model_dump() == expected.metadata.model_dump()
    assert actual == expected


def test_load_table_referenced_by(rest_mock: Mocker, example_table_metadata_with_snapshot_v1_rest_json: dict[str, Any]) -> None:
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/fokko/tables/table",
        json=example_table_metadata_with_snapshot_v1_rest_json,
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    chain = [("outer_ns", "outer_view"), ("prod", "analytics", "inner_view")]
    for separator, encoded_separator in [("%1F", "%1F"), ("\x1f", "%1F"), (".", "."), ("#", "%23")]:
        catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN, **{"namespace-separator": separator})
        catalog.load_table(("fokko", "table"), referenced_by=chain)
        expected = f"outer_ns{encoded_separator}outer_view,prod{encoded_separator}analytics{encoded_separator}inner_view"
        assert urlsplit(rest_mock.last_request.url).query == f"referenced-by={expected}"

    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN, **{SNAPSHOT_LOADING_MODE: "refs"})
    for referenced_by, expected in [
        (["ns with spaces.view/name"], "ns%20with%20spaces%1Fview%2Fname"),
        ([("ns", "view,name")], "ns%1Fview%2Cname"),
        ([("a+b", "c*d")], "a%2Bb%1Fc%2Ad"),
    ]:
        catalog.load_table(("fokko", "table"), referenced_by=referenced_by)
        assert urlsplit(rest_mock.last_request.url).query == f"snapshots=refs&referenced-by={expected}"

    catalog.load_table(("fokko", "table"), referenced_by=[])
    assert urlsplit(rest_mock.last_request.url).query == "snapshots=refs"

    with pytest.raises(NoSuchIdentifierError):
        catalog.load_table(("fokko", "table"), referenced_by=["view"])


def test_refresh_table_resends_referenced_by(
    rest_mock: Mocker, example_table_metadata_with_snapshot_v1_rest_json: dict[str, Any]
) -> None:
    updated_metadata = {
        **example_table_metadata_with_snapshot_v1_rest_json,
        "metadata-location": "s3://warehouse/database/table/metadata/00002.metadata.json",
    }
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/fokko/tables/table",
        [
            {"json": example_table_metadata_with_snapshot_v1_rest_json, "status_code": 200},
            {"json": updated_metadata, "status_code": 200},
            {"json": updated_metadata, "status_code": 200},
            {"json": example_table_metadata_with_snapshot_v1_rest_json, "status_code": 200},
            {"json": updated_metadata, "status_code": 200},
        ],
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN, **{SNAPSHOT_LOADING_MODE: "refs"})
    chain: list[str | Identifier] = ["outer_ns.outer_view", ("prod", "analytics", "inner,view")]
    expected_query = "snapshots=refs&referenced-by=outer_ns%1Fouter_view,prod%1Fanalytics%1Finner%2Cview"

    table = catalog.load_table(("fokko", "table"), referenced_by=chain)
    assert urlsplit(rest_mock.last_request.url).query == expected_query

    # Mutating the caller's list after load_table must not affect subsequent refreshes
    chain.append("extra_ns.extra_view")

    table.refresh()
    assert urlsplit(rest_mock.last_request.url).query == expected_query
    assert table.metadata_location == "s3://warehouse/database/table/metadata/00002.metadata.json"

    # A second refresh still resends the chain
    table.refresh()
    assert urlsplit(rest_mock.last_request.url).query == expected_query

    # Tables loaded without referenced_by (or with an empty chain) do not send referenced-by on refresh
    plain_table = catalog.load_table(("fokko", "table"), referenced_by=[])
    assert urlsplit(rest_mock.last_request.url).query == "snapshots=refs"
    plain_table.refresh()
    assert urlsplit(rest_mock.last_request.url).query == "snapshots=refs"


def test_load_table_honor_access_delegation(
    rest_mock: Mocker, example_table_metadata_with_snapshot_v1_rest_json: dict[str, Any]
) -> None:
    test_headers_with_remote_signing = {**TEST_HEADERS, "X-Iceberg-Access-Delegation": "remote-signing"}
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/fokko/tables/table",
        json=example_table_metadata_with_snapshot_v1_rest_json,
        status_code=200,
        request_headers=test_headers_with_remote_signing,
    )
    # catalog = RestCatalog("rest", **{"uri": TEST_URI, "token": TEST_TOKEN, "access-delegation": "remote-signing"})
    catalog = RestCatalog(
        "rest",
        **{
            "uri": TEST_URI,
            "token": TEST_TOKEN,
            "header.X-Iceberg-Access-Delegation": "remote-signing",
        },
    )
    actual = catalog.load_table(("fokko", "table"))
    expected = Table(
        identifier=("fokko", "table"),
        metadata_location=example_table_metadata_with_snapshot_v1_rest_json["metadata-location"],
        metadata=TableMetadataV1(**example_table_metadata_with_snapshot_v1_rest_json["metadata"]),
        io=load_file_io(),
        catalog=catalog,
    )
    # First compare the dicts
    assert actual.metadata.model_dump() == expected.metadata.model_dump()
    assert actual == expected


def test_load_table_from_self_identifier_200(
    rest_mock: Mocker, example_table_metadata_with_snapshot_v1_rest_json: dict[str, Any]
) -> None:
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/pdames/tables/table",
        json=example_table_metadata_with_snapshot_v1_rest_json,
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    table = catalog.load_table(("pdames", "table"))
    actual = catalog.load_table(table.name())
    expected = Table(
        identifier=("pdames", "table"),
        metadata_location=example_table_metadata_with_snapshot_v1_rest_json["metadata-location"],
        metadata=TableMetadataV1(**example_table_metadata_with_snapshot_v1_rest_json["metadata"]),
        io=load_file_io(),
        catalog=catalog,
    )
    assert actual.metadata.model_dump() == expected.metadata.model_dump()
    assert actual == expected


def test_load_table_404(rest_mock: Mocker) -> None:
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/fokko/tables/does_not_exists",
        json={
            "error": {
                "message": "Table does not exist: examples.does_not_exists in warehouse 8bcb0838-50fc-472d-9ddb-8feb89ef5f1e",
                "type": "NoSuchNamespaceErrorException",
                "code": 404,
            }
        },
        status_code=404,
        request_headers=TEST_HEADERS,
    )

    with pytest.raises(NoSuchTableError) as e:
        RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).load_table(("fokko", "does_not_exists"))
    assert "Table does not exist" in str(e.value)


def test_table_exists_200(rest_mock: Mocker) -> None:
    rest_mock.head(
        f"{TEST_URI}v1/namespaces/fokko/tables/table",
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    assert catalog.table_exists(("fokko", "table"))


def test_table_exists_204(rest_mock: Mocker) -> None:
    rest_mock.head(
        f"{TEST_URI}v1/namespaces/fokko/tables/table",
        status_code=204,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    assert catalog.table_exists(("fokko", "table"))


def test_table_exists_404(rest_mock: Mocker) -> None:
    rest_mock.head(
        f"{TEST_URI}v1/namespaces/fokko/tables/table",
        status_code=404,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    assert not catalog.table_exists(("fokko", "table"))


def test_table_exists_500(rest_mock: Mocker) -> None:
    rest_mock.head(
        f"{TEST_URI}v1/namespaces/fokko/tables/table",
        status_code=500,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)

    with pytest.raises(ServerError):
        catalog.table_exists(("fokko", "table"))


def test_drop_table_404(rest_mock: Mocker) -> None:
    rest_mock.delete(
        f"{TEST_URI}v1/namespaces/fokko/tables/does_not_exists",
        json={
            "error": {
                "message": "Table does not exist: fokko.does_not_exists in warehouse 8bcb0838-50fc-472d-9ddb-8feb89ef5f1e",
                "type": "NoSuchNamespaceErrorException",
                "code": 404,
            }
        },
        status_code=404,
        request_headers=TEST_HEADERS,
    )

    with pytest.raises(NoSuchTableError) as e:
        RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).drop_table(("fokko", "does_not_exists"))
    assert "Table does not exist" in str(e.value)


def test_create_table_200(
    rest_mock: Mocker, table_schema_simple: Schema, example_table_metadata_no_snapshot_v1_rest_json: dict[str, Any]
) -> None:
    rest_mock.post(
        f"{TEST_URI}v1/namespaces/fokko/tables",
        json=example_table_metadata_no_snapshot_v1_rest_json,
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    actual = catalog.create_table(
        identifier=("fokko", "fokko2"),
        schema=table_schema_simple,
        location=None,
        partition_spec=PartitionSpec(
            PartitionField(source_id=1, field_id=1000, transform=TruncateTransform(width=3), name="id"), spec_id=1
        ),
        sort_order=SortOrder(SortField(source_id=2, transform=IdentityTransform())),
        properties={"owner": "fokko"},
    )
    expected = Table(
        identifier=("fokko", "fokko2"),
        metadata_location=example_table_metadata_no_snapshot_v1_rest_json["metadata-location"],
        metadata=TableMetadataV1(**example_table_metadata_no_snapshot_v1_rest_json["metadata"]),
        io=load_file_io(),
        catalog=catalog,
    )
    assert actual == expected


def test_create_table_preserves_schema_defaults(rest_mock: Mocker, example_table_metadata_v3: dict[str, Any]) -> None:
    rest_mock.post(
        f"{TEST_URI}v1/namespaces/fokko/tables",
        json={
            "metadata-location": "file:///warehouse/jobs/metadata/v1.metadata.json",
            "metadata": example_table_metadata_v3,
        },
        request_headers=TEST_HEADERS,
    )
    retries = NestedField(42, "retries", IntegerType(), initial_default=1, write_default=0)
    schema = Schema(NestedField(41, "config", StructType(retries)))
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)

    catalog.create_table(("fokko", "jobs"), schema, properties={"format-version": "3"})

    assert rest_mock.last_request is not None
    field = rest_mock.last_request.json()["schema"]["fields"][0]["type"]["fields"][0]
    assert field == {"id": 2, "name": "retries", "type": "int", "required": False, "initial-default": 1, "write-default": 0}


def test_create_table_with_given_location_removes_trailing_slash_200(
    rest_mock: Mocker, table_schema_simple: Schema, example_table_metadata_no_snapshot_v1_rest_json: dict[str, Any]
) -> None:
    rest_mock.post(
        f"{TEST_URI}v1/namespaces/fokko/tables",
        json=example_table_metadata_no_snapshot_v1_rest_json,
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    location = "s3://warehouse/database/table-custom-location"
    catalog.create_table(
        identifier=("fokko", "fokko2"),
        schema=table_schema_simple,
        location=f"{location}/",
        partition_spec=PartitionSpec(
            PartitionField(source_id=1, field_id=1000, transform=TruncateTransform(width=3), name="id"), spec_id=1
        ),
        sort_order=SortOrder(SortField(source_id=2, transform=IdentityTransform())),
        properties={"owner": "fokko"},
    )
    assert rest_mock.last_request
    assert rest_mock.last_request.json()["location"] == location


def test_create_staged_table_200(
    rest_mock: Mocker,
    table_schema_simple: Schema,
    example_table_metadata_with_no_location: dict[str, Any],
    example_table_metadata_no_snapshot_v1_rest_json: dict[str, Any],
) -> None:
    expected_table_uuid = example_table_metadata_with_no_location["metadata"]["table-uuid"]
    example_table_metadata_no_snapshot_v1_rest_json["metadata"]["table-uuid"] = expected_table_uuid

    rest_mock.post(
        f"{TEST_URI}v1/namespaces/fokko/tables",
        json=example_table_metadata_with_no_location,
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    rest_mock.post(
        f"{TEST_URI}v1/namespaces/fokko/tables/fokko2",
        json=example_table_metadata_no_snapshot_v1_rest_json,
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    identifier = ("fokko", "fokko2")
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    txn = catalog.create_table_transaction(
        identifier=identifier,
        schema=table_schema_simple,
        location=None,
        partition_spec=PartitionSpec(
            PartitionField(source_id=1, field_id=1000, transform=TruncateTransform(width=3), name="id"), spec_id=1
        ),
        sort_order=SortOrder(SortField(source_id=2, transform=IdentityTransform())),
        properties={"owner": "fokko"},
    )
    txn.commit_transaction()

    actual_response = rest_mock.last_request.json()
    expected = {
        "identifier": {"namespace": ["fokko"], "name": "fokko2"},
        "requirements": [{"type": "assert-create"}],
        "updates": [
            {"action": "assign-uuid", "uuid": "b55d9dda-6561-423a-8bfc-787980ce421f"},
            {"action": "upgrade-format-version", "format-version": 1},
            {
                "action": "add-schema",
                "schema": {
                    "type": "struct",
                    "fields": [
                        {"id": 1, "name": "id", "type": "int", "required": False},
                        {"id": 2, "name": "data", "type": "string", "required": False},
                    ],
                    "schema-id": 0,
                    "identifier-field-ids": [],
                },
            },
            {"action": "set-current-schema", "schema-id": -1},
            {"action": "add-spec", "spec": {"spec-id": 0, "fields": []}},
            {"action": "set-default-spec", "spec-id": -1},
            {"action": "add-sort-order", "sort-order": {"order-id": 0, "fields": []}},
            {"action": "set-default-sort-order", "sort-order-id": -1},
            {"action": "set-location", "location": "s3://warehouse/database/table"},
            {"action": "set-properties", "updates": {"owner": "bryan", "write.metadata.compression-codec": "gzip"}},
        ],
    }
    assert actual_response == expected


def test_create_staged_table_with_storage_credentials(
    rest_mock: Mocker,
    table_schema_simple: Schema,
    example_table_metadata_no_snapshot_v1: dict[str, Any],
) -> None:
    table_location = "gs://bucket/ns/t"
    rest_mock.post(
        f"{TEST_URI}v1/namespaces/fokko/tables",
        json={
            "metadata": {**example_table_metadata_no_snapshot_v1, "location": table_location},
            "config": {},
            "storage-credentials": [
                {
                    "prefix": f"{table_location}/",
                    "config": {"gcs.oauth2.token": "vended"},
                }
            ],
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    txn = catalog.create_table_transaction(identifier=("fokko", "fokko2"), schema=table_schema_simple)

    assert txn._table.io.properties["gcs.oauth2.token"] == "vended"


def test_load_table_passes_the_remote_signing_properties_to_file_io(
    rest_mock: Mocker, example_table_metadata_with_snapshot_v1_rest_json: dict[str, Any]
) -> None:
    remote_signing_config = {"properties": {"key": "value"}, "headers": {"X-Custom-Header": ["a", "b"]}}
    rest_mock.get(
        f"{TEST_URI}v1/prefix/namespaces/fokko/tables/table",
        json={**example_table_metadata_with_snapshot_v1_rest_json, "remote-signing-config": remote_signing_config},
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    endpoints = [str(endpoint) for endpoint in TEST_SUPPORTED_ENDPOINTS]
    cases = [
        ([*endpoints, str(Capability.V1_TABLE_REMOTE_SIGN)], "v1/prefix/namespaces/fokko/tables/table/sign"),
        # A server that does not list the signing endpoint of the table gets no endpoint property,
        # so the signer keeps the deprecated default endpoint.
        (endpoints, None),
    ]

    for supported_endpoints, expected_endpoint in cases:
        rest_mock.get(f"{TEST_URI}v1/config", json={"defaults": {}, "overrides": {}, "endpoints": supported_endpoints})
        catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN, prefix="prefix")
        table = catalog.load_table(("fokko", "table"))

        assert table.io.properties.get("rest.remote-signing.endpoint") == expected_endpoint
        assert json.loads(table.io.properties["rest.remote-signing.config"]) == remote_signing_config


def test_create_staged_table_passes_the_remote_signing_endpoint_to_file_io(
    rest_mock: Mocker,
    table_schema_simple: Schema,
    example_table_metadata_no_snapshot_v1: dict[str, Any],
) -> None:
    endpoints = [str(endpoint) for endpoint in [*TEST_SUPPORTED_ENDPOINTS, Capability.V1_TABLE_REMOTE_SIGN]]
    rest_mock.get(f"{TEST_URI}v1/config", json={"defaults": {}, "overrides": {}, "endpoints": endpoints})
    rest_mock.post(
        f"{TEST_URI}v1/namespaces/fokko/tables",
        json={"metadata": example_table_metadata_no_snapshot_v1, "config": {}},
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    txn = catalog.create_table_transaction(identifier=("fokko", "fokko2"), schema=table_schema_simple)

    assert txn._table.io.properties["rest.remote-signing.endpoint"] == "v1/namespaces/fokko/tables/fokko2/sign"
    # The response has no remote signing config, so the FileIO gets none.
    assert "rest.remote-signing.config" not in txn._table.io.properties


def test_create_table_409(rest_mock: Mocker, table_schema_simple: Schema) -> None:
    rest_mock.post(
        f"{TEST_URI}v1/namespaces/fokko/tables",
        json={
            "error": {
                "message": "Table already exists: fokko.already_exists in warehouse 8bcb0838-50fc-472d-9ddb-8feb89ef5f1e",
                "type": "AlreadyExistsException",
                "code": 409,
            }
        },
        status_code=409,
        request_headers=TEST_HEADERS,
    )

    with pytest.raises(TableAlreadyExistsError) as e:
        RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).create_table(
            identifier=("fokko", "fokko2"),
            schema=table_schema_simple,
            location=None,
            partition_spec=PartitionSpec(
                PartitionField(source_id=1, field_id=1000, transform=TruncateTransform(width=3), name="id")
            ),
            sort_order=SortOrder(SortField(source_id=2, transform=IdentityTransform())),
            properties={"owner": "fokko"},
        )
    assert "Table already exists" in str(e.value)


def test_register_table_404(rest_mock: Mocker) -> None:
    rest_mock.post(
        f"{TEST_URI}v1/namespaces/fokko/register",
        json={
            "error": {
                "message": "Namespace does not exist: fokko in warehouse 8bcb0838-50fc-472d-9ddb-8feb89ef5f1e",
                "type": "NoSuchNamespaceException",
                "code": 404,
            }
        },
        status_code=404,
        request_headers=TEST_HEADERS,
    )

    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    with pytest.raises(NoSuchNamespaceError) as e:
        catalog.register_table(
            identifier=("fokko", "registered_table"), metadata_location="s3://warehouse/database/table/metadata.json"
        )
    assert "Namespace does not exist" in str(e.value)


def test_register_table_404_metadata_file_not_found(rest_mock: Mocker) -> None:
    rest_mock.post(
        f"{TEST_URI}v1/namespaces/fokko/register",
        json={
            "error": {
                "message": "Location does not exist: s3://warehouse/database/table/metadata.json",
                "type": "NotFoundException",
                "code": 404,
            }
        },
        status_code=404,
        request_headers=TEST_HEADERS,
    )

    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    with pytest.raises(RESTError, match="NotFoundException: Location does not exist"):
        catalog.register_table(
            identifier=("fokko", "registered_table"), metadata_location="s3://warehouse/database/table/metadata.json"
        )


def test_create_view_200(rest_mock: Mocker, table_schema_simple: Schema, example_view_metadata_rest_json: dict[str, Any]) -> None:
    rest_mock.post(
        f"{TEST_URI}v1/namespaces/fokko/views",
        json=example_view_metadata_rest_json,
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    actual = catalog.create_view(
        identifier=("fokko", "fokko2"),
        schema=table_schema_simple,
        view_version=ViewVersion(
            schema_id=1,
            summary={"engine-name": "spark", "engineVersion": "3.3"},
            representations=[
                {
                    "type": "sql",
                    "sql": "SELECT * FROM prod.db.table",
                    "dialect": "spark",
                }
            ],
            default_namespace=["default"],
        ),
        location=None,
        properties={"owner": "fokko"},
    )
    expected = View(
        identifier=("fokko", "fokko2"),
        metadata=ViewMetadata(**example_view_metadata_rest_json["metadata"]),
        metadata_location=example_view_metadata_rest_json["metadata-location"],
    )
    assert actual == expected
    assert actual.config == example_view_metadata_rest_json["config"]


def test_create_view_name_is_not_encoded_in_body(
    rest_mock: Mocker, table_schema_simple: Schema, example_view_metadata_rest_json: dict[str, Any]
) -> None:
    rest_mock.post(
        f"{TEST_URI}v1/namespaces/fokko/views",
        json=example_view_metadata_rest_json,
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    view_version = ViewVersion(
        schema_id=1,
        summary={"engine-name": "spark", "engineVersion": "3.3"},
        representations=[{"type": "sql", "sql": "SELECT 1", "dialect": "spark"}],
        default_namespace=["default"],
    )
    for view_name in ["my view", "dept/view", "100%", "\u65e5\u672c"]:
        catalog.create_view(identifier=("fokko", view_name), schema=table_schema_simple, view_version=view_version)
        assert rest_mock.last_request.json()["name"] == view_name


def test_create_view_with_multiple_queries_for_one_dialect(rest_mock: Mocker, table_schema_simple: Schema) -> None:
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    view_version = ViewVersion(
        schema_id=1,
        representations=[
            {"type": "sql", "sql": "SELECT 1", "dialect": "spark"},
            {"type": "sql", "sql": "SELECT 2", "dialect": "SPARK"},
        ],
        default_namespace=["default"],
    )
    with pytest.raises(ValueError, match="Cannot add multiple queries for dialect spark"):
        catalog.create_view(identifier=("fokko", "fokko2"), schema=table_schema_simple, view_version=view_version)
    assert not any(request.method == "POST" for request in rest_mock.request_history)


def test_create_view_without_query(rest_mock: Mocker, table_schema_simple: Schema) -> None:
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    view_version = ViewVersion(schema_id=1, representations=[], default_namespace=["default"])
    with pytest.raises(ValueError, match="Cannot create view without specifying a query"):
        catalog.create_view(identifier=("fokko", "fokko2"), schema=table_schema_simple, view_version=view_version)
    assert not any(request.method == "POST" for request in rest_mock.request_history)


def test_create_view_409(
    rest_mock: Mocker,
    table_schema_simple: Schema,
) -> None:
    rest_mock.post(
        f"{TEST_URI}v1/namespaces/fokko/views",
        json={
            "error": {
                "message": "View already exists: fokko.already_exists in warehouse 8bcb0838-50fc-472d-9ddb-8feb89ef5f1e",
                "type": "AlreadyExistsException",
                "code": 409,
            }
        },
        status_code=409,
        request_headers=TEST_HEADERS,
    )

    with pytest.raises(ViewAlreadyExistsError) as e:
        RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).create_view(
            identifier=("fokko", "fokko2"),
            schema=table_schema_simple,
            view_version=ViewVersion(
                schema_id=1,
                summary={"engine-name": "spark", "engineVersion": "3.3"},
                representations=[{"type": "sql", "sql": "SELECT 1", "dialect": "spark"}],
                default_namespace=[],
            ),
            location=None,
            properties={"owner": "fokko"},
        )
    assert "View already exists" in str(e.value)


def test_register_view_404(rest_mock: Mocker) -> None:
    rest_mock.head(
        f"{TEST_URI}v1/namespaces/fokko/tables/registered_view",
        status_code=404,
        request_headers=TEST_HEADERS,
    )
    rest_mock.post(
        f"{TEST_URI}v1/namespaces/fokko/register-view",
        json={
            "error": {
                "message": "Namespace does not exist: fokko in warehouse 8bcb0838-50fc-472d-9ddb-8feb89ef5f1e",
                "type": "NoSuchNamespaceException",
                "code": 404,
            }
        },
        status_code=404,
        request_headers=TEST_HEADERS,
    )

    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    with pytest.raises(NoSuchNamespaceError) as e:
        catalog.register_view(
            identifier=("fokko", "registered_view"), metadata_location="s3://warehouse/database/view/metadata.json"
        )
    assert "Namespace does not exist" in str(e.value)


def test_register_view_404_metadata_file_not_found(rest_mock: Mocker) -> None:
    rest_mock.head(
        f"{TEST_URI}v1/namespaces/fokko/tables/registered_view",
        status_code=404,
        request_headers=TEST_HEADERS,
    )
    rest_mock.post(
        f"{TEST_URI}v1/namespaces/fokko/register-view",
        json={
            "error": {
                "message": "Location does not exist: s3://warehouse/database/view/metadata.json",
                "type": "NotFoundException",
                "code": 404,
            }
        },
        status_code=404,
        request_headers=TEST_HEADERS,
    )

    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    with pytest.raises(RESTError, match="NotFoundException: Location does not exist"):
        catalog.register_view(
            identifier=("fokko", "registered_view"), metadata_location="s3://warehouse/database/view/metadata.json"
        )


def test_create_view_404(
    rest_mock: Mocker,
    table_schema_simple: Schema,
) -> None:
    rest_mock.post(
        f"{TEST_URI}v1/namespaces/fokko/views",
        json={
            "error": {
                "message": "Namespace does not exist: fokko in warehouse 8bcb0838-50fc-472d-9ddb-8feb89ef5f1e",
                "type": "NoSuchNamespaceException",
                "code": 404,
            }
        },
        status_code=404,
        request_headers=TEST_HEADERS,
    )

    with pytest.raises(NoSuchNamespaceError) as e:
        RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).create_view(
            identifier=("fokko", "fokko2"),
            schema=table_schema_simple,
            view_version=ViewVersion(
                schema_id=1,
                summary={"engine-name": "spark", "engineVersion": "3.3"},
                representations=[{"type": "sql", "sql": "SELECT 1", "dialect": "spark"}],
                default_namespace=[],
            ),
            location=None,
            properties={"owner": "fokko"},
        )
    assert "Namespace does not exist" in str(e.value)


def test_load_view_200(rest_mock: Mocker, example_view_metadata_rest_json: dict[str, Any]) -> None:
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/fokko/views/view",
        json=example_view_metadata_rest_json,
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    actual = catalog.load_view(("fokko", "view"))
    expected = View(
        identifier=("fokko", "view"),
        metadata=ViewMetadata(**example_view_metadata_rest_json["metadata"]),
        metadata_location=example_view_metadata_rest_json["metadata-location"],
    )
    assert actual == expected
    assert actual.config == example_view_metadata_rest_json["config"]


def test_load_view_referenced_by(rest_mock: Mocker, example_view_metadata_rest_json: dict[str, Any]) -> None:
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/fokko/views/view",
        json=example_view_metadata_rest_json,
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    cases: list[tuple[str, list[Identifier], str]] = [
        ("%1F", [("prod", "analytics", "quarterly_view")], "prod%1Fanalytics%1Fquarterly_view"),
        (".", [("prod", "analytics", "quarterly_view"), ("ns", "inner_view")], "prod.analytics.quarterly_view,ns.inner_view"),
        ("%1F", [("ns", "view,name")], "ns%1Fview%2Cname"),
    ]
    for separator, referenced_by, expected in cases:
        catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN, **{"namespace-separator": separator})
        catalog.load_view(("fokko", "view"), referenced_by=referenced_by)
        assert urlsplit(rest_mock.last_request.url).query == f"referenced-by={expected}"


def test_load_view_missing_metadata_location(rest_mock: Mocker, example_view_metadata_rest_json: dict[str, Any]) -> None:
    response = {k: v for k, v in example_view_metadata_rest_json.items() if k != "metadata-location"}
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/fokko/views/view",
        json=response,
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    with pytest.raises(ValidationError, match="metadata-location"):
        catalog.load_view(("fokko", "view"))


def test_load_view_404(rest_mock: Mocker) -> None:
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/fokko/views/non_existent_view",
        json={
            "error": {
                "message": "View does not exist: examples.non_existent_view in warehouse 8bcb0838-50fc-472d-9ddb-8feb89ef5f1e",
                "type": "NoSuchViewException",
                "code": 404,
            }
        },
        status_code=404,
        request_headers=TEST_HEADERS,
    )

    with pytest.raises(NoSuchViewError) as e:
        RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).load_view(("fokko", "non_existent_view"))
    assert "View does not exist" in str(e.value)


def test_create_table_if_not_exists_200(
    rest_mock: Mocker, table_schema_simple: Schema, example_table_metadata_no_snapshot_v1_rest_json: dict[str, Any]
) -> None:
    def json_callback() -> Callable[[Any, Any], dict[str, Any]]:
        call_count = 0

        def callback(request: Any, context: Any) -> dict[str, Any]:
            nonlocal call_count
            call_count += 1

            if call_count == 1:
                context.status_code = 200
                return example_table_metadata_no_snapshot_v1_rest_json
            context.status_code = 409
            return {
                "error": {
                    "message": "Table already exists: fokko.already_exists in warehouse 8bcb0838-50fc-472d-9ddb-8feb89ef5f1e",
                    "type": "AlreadyExistsException",
                    "code": 409,
                }
            }

        return callback

    rest_mock.post(
        f"{TEST_URI}v1/namespaces/fokko/tables",
        json=json_callback(),
        request_headers=TEST_HEADERS,
    )
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/fokko/tables/fokko2",
        json=example_table_metadata_no_snapshot_v1_rest_json,
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    table1 = catalog.create_table(
        identifier=("fokko", "fokko2"),
        schema=table_schema_simple,
        location=None,
        partition_spec=PartitionSpec(
            PartitionField(source_id=1, field_id=1000, transform=TruncateTransform(width=3), name="id"), spec_id=1
        ),
        sort_order=SortOrder(SortField(source_id=2, transform=IdentityTransform())),
        properties={"owner": "fokko"},
    )
    table2 = catalog.create_table_if_not_exists(
        identifier=("fokko", "fokko2"),
        schema=table_schema_simple,
        location=None,
        partition_spec=PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=TruncateTransform(width=3), name="id")),
        sort_order=SortOrder(SortField(source_id=2, transform=IdentityTransform())),
        properties={"owner": "fokko"},
    )
    assert table1 == table2


def test_create_table_419(rest_mock: Mocker, table_schema_simple: Schema) -> None:
    rest_mock.post(
        f"{TEST_URI}v1/namespaces/fokko/tables",
        json={
            "error": {
                "message": "Authorization expired.",
                "type": "AuthorizationExpiredError",
                "code": 419,
            }
        },
        status_code=419,
        request_headers=TEST_HEADERS,
    )

    with pytest.raises(AuthorizationExpiredError) as e:
        RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).create_table(
            identifier=("fokko", "fokko2"),
            schema=table_schema_simple,
            location=None,
            partition_spec=PartitionSpec(
                PartitionField(source_id=1, field_id=1000, transform=TruncateTransform(width=3), name="id")
            ),
            sort_order=SortOrder(SortField(source_id=2, transform=IdentityTransform())),
            properties={"owner": "fokko"},
        )
    assert "Authorization expired" in str(e.value)
    assert rest_mock.call_count == 3


def test_register_table_200(
    rest_mock: Mocker, table_schema_simple: Schema, example_table_metadata_no_snapshot_v1_rest_json: dict[str, Any]
) -> None:
    rest_mock.post(
        f"{TEST_URI}v1/namespaces/default/register",
        json=example_table_metadata_no_snapshot_v1_rest_json,
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    actual = catalog.register_table(
        identifier=("default", "registered_table"), metadata_location="s3://warehouse/database/table/metadata.json"
    )
    expected = Table(
        identifier=("default", "registered_table"),
        metadata_location=example_table_metadata_no_snapshot_v1_rest_json["metadata-location"],
        metadata=TableMetadataV1(**example_table_metadata_no_snapshot_v1_rest_json["metadata"]),
        io=load_file_io(),
        catalog=catalog,
    )
    assert actual.metadata.model_dump() == expected.metadata.model_dump()
    assert actual.metadata_location == expected.metadata_location
    assert actual.name() == expected.name()


def test_register_table_409(rest_mock: Mocker, table_schema_simple: Schema) -> None:
    rest_mock.post(
        f"{TEST_URI}v1/namespaces/default/register",
        json={
            "error": {
                "message": "Table already exists: fokko.fokko2 in warehouse 8bcb0838-50fc-472d-9ddb-8feb89ef5f1e",
                "type": "AlreadyExistsException",
                "code": 409,
            }
        },
        status_code=409,
        request_headers=TEST_HEADERS,
    )

    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    with pytest.raises(TableAlreadyExistsError) as e:
        catalog.register_table(
            identifier=("default", "registered_table"), metadata_location="s3://warehouse/database/table/metadata.json"
        )
    assert "Table already exists" in str(e.value)


def test_register_table_overwrite(
    rest_mock: Mocker, table_schema_simple: Schema, example_table_metadata_no_snapshot_v1_rest_json: dict[str, Any]
) -> None:
    rest_mock.post(
        f"{TEST_URI}v1/namespaces/default/register",
        json=example_table_metadata_no_snapshot_v1_rest_json,
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    actual = catalog.register_table(
        identifier=("default", "registered_table"),
        metadata_location="s3://warehouse/database/table/metadata.json",
        overwrite=True,
    )
    expected = Table(
        identifier=("default", "registered_table"),
        metadata_location=example_table_metadata_no_snapshot_v1_rest_json["metadata-location"],
        metadata=TableMetadataV1(**example_table_metadata_no_snapshot_v1_rest_json["metadata"]),
        io=load_file_io(),
        catalog=catalog,
    )
    assert actual.metadata.model_dump() == expected.metadata.model_dump()
    assert actual.metadata_location == expected.metadata_location
    assert actual.name() == expected.name()


def test_unregister_table_200(
    rest_mock: Mocker, table_schema_simple: Schema, example_table_metadata_no_snapshot_v1_rest_json: dict[str, Any]
) -> None:
    unregister_response = {
        "metadata-location": "s3://warehouse/database/table/metadata.json",
        "metadata": example_table_metadata_no_snapshot_v1_rest_json["metadata"],
    }
    rest_mock.post(
        f"{TEST_URI}v1/namespaces/default/tables/my_table/unregister",
        json=unregister_response,
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    metadata_location, metadata = catalog.unregister_table(identifier=("default", "my_table"))

    assert metadata_location == "s3://warehouse/database/table/metadata.json"
    assert metadata.model_dump() == TableMetadataV1(**example_table_metadata_no_snapshot_v1_rest_json["metadata"]).model_dump()


def test_unregister_table_404(rest_mock: Mocker) -> None:
    rest_mock.post(
        f"{TEST_URI}v1/namespaces/default/tables/does_not_exist/unregister",
        json={
            "error": {
                "message": "Table does not exist: default.does_not_exist",
                "type": "NoSuchTableException",
                "code": 404,
            }
        },
        status_code=404,
        request_headers=TEST_HEADERS,
    )

    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    with pytest.raises(NoSuchTableError) as e:
        catalog.unregister_table(identifier=("default", "does_not_exist"))
    assert "Table does not exist" in str(e.value)


def test_delete_namespace_204(rest_mock: Mocker) -> None:
    namespace = "example"
    rest_mock.delete(
        f"{TEST_URI}v1/namespaces/{namespace}",
        json={},
        status_code=204,
        request_headers=TEST_HEADERS,
    )
    RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).drop_namespace(namespace)


def test_delete_table_204(rest_mock: Mocker) -> None:
    rest_mock.delete(
        f"{TEST_URI}v1/namespaces/example/tables/fokko",
        json={},
        status_code=204,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)

    catalog.drop_table(("example", "fokko"))
    assert rest_mock.last_request.url == f"{TEST_URI}v1/namespaces/example/tables/fokko?purgeRequested=false"

    catalog.drop_table(("example", "fokko"), purge_requested=True)
    assert rest_mock.last_request.url == f"{TEST_URI}v1/namespaces/example/tables/fokko?purgeRequested=true"


def test_purge_table_204(rest_mock: Mocker) -> None:
    rest_mock.delete(
        f"{TEST_URI}v1/namespaces/example/tables/fokko",
        json={},
        status_code=204,
        request_headers=TEST_HEADERS,
    )
    RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).purge_table(("example", "fokko"))
    assert rest_mock.last_request.url == f"{TEST_URI}v1/namespaces/example/tables/fokko?purgeRequested=true"


def test_delete_table_from_self_identifier_204(
    rest_mock: Mocker, example_table_metadata_with_snapshot_v1_rest_json: dict[str, Any]
) -> None:
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/pdames/tables/table",
        json=example_table_metadata_with_snapshot_v1_rest_json,
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    table = catalog.load_table(("pdames", "table"))
    rest_mock.delete(
        f"{TEST_URI}v1/namespaces/pdames/tables/table",
        json={},
        status_code=204,
        request_headers=TEST_HEADERS,
    )
    catalog.drop_table(table.name())


def test_rename_table_200(rest_mock: Mocker, example_table_metadata_with_snapshot_v1_rest_json: dict[str, Any]) -> None:
    rest_mock.post(
        f"{TEST_URI}v1/tables/rename",
        json={
            "source": {"namespace": ("pdames",), "name": "source"},
            "destination": {"namespace": ("pdames",), "name": "destination"},
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/pdames/tables/destination",
        json=example_table_metadata_with_snapshot_v1_rest_json,
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    rest_mock.head(
        f"{TEST_URI}v1/namespaces/pdames",
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    from_identifier = ("pdames", "source")
    to_identifier = ("pdames", "destination")
    actual = catalog.rename_table(from_identifier, to_identifier)
    expected = Table(
        identifier=("pdames", "destination"),
        metadata_location=example_table_metadata_with_snapshot_v1_rest_json["metadata-location"],
        metadata=TableMetadataV1(**example_table_metadata_with_snapshot_v1_rest_json["metadata"]),
        io=load_file_io(),
        catalog=catalog,
    )
    assert actual.metadata.model_dump() == expected.metadata.model_dump()
    assert actual == expected


def test_rename_table_from_self_identifier_200(
    rest_mock: Mocker, example_table_metadata_with_snapshot_v1_rest_json: dict[str, Any]
) -> None:
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/pdames/tables/source",
        json=example_table_metadata_with_snapshot_v1_rest_json,
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    from_identifier = ("pdames", "source")
    to_identifier = ("pdames", "destination")
    table = catalog.load_table(from_identifier)
    rest_mock.post(
        f"{TEST_URI}v1/tables/rename",
        json={
            "source": {"namespace": ("pdames",), "name": "source"},
            "destination": {"namespace": ("pdames",), "name": "destination"},
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/pdames/tables/destination",
        json=example_table_metadata_with_snapshot_v1_rest_json,
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    rest_mock.head(
        f"{TEST_URI}v1/namespaces/pdames",
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    actual = catalog.rename_table(table.name(), to_identifier)
    expected = Table(
        identifier=("pdames", "destination"),
        metadata_location=example_table_metadata_with_snapshot_v1_rest_json["metadata-location"],
        metadata=TableMetadataV1(**example_table_metadata_with_snapshot_v1_rest_json["metadata"]),
        io=load_file_io(),
        catalog=catalog,
    )
    assert actual.metadata.model_dump() == expected.metadata.model_dump()
    assert actual == expected


def test_rename_table_source_namespace_does_not_exist(rest_mock: Mocker) -> None:
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    from_identifier = ("invalid", "source")
    to_identifier = ("pdames", "destination")

    rest_mock.head(
        f"{TEST_URI}v1/namespaces/invalid",
        status_code=404,
        request_headers=TEST_HEADERS,
    )
    rest_mock.head(
        f"{TEST_URI}v1/namespaces/pdames",
        status_code=200,
        request_headers=TEST_HEADERS,
    )

    with pytest.raises(NoSuchNamespaceError) as e:
        catalog.rename_table(from_identifier, to_identifier)
    assert "Source namespace does not exist" in str(e.value)


def test_rename_table_destination_namespace_does_not_exist(rest_mock: Mocker) -> None:
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    from_identifier = ("pdames", "source")
    to_identifier = ("invalid", "destination")

    rest_mock.head(
        f"{TEST_URI}v1/namespaces/pdames",
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    rest_mock.head(
        f"{TEST_URI}v1/namespaces/invalid",
        status_code=404,
        request_headers=TEST_HEADERS,
    )

    with pytest.raises(NoSuchNamespaceError) as e:
        catalog.rename_table(from_identifier, to_identifier)
    assert "Destination namespace does not exist" in str(e.value)


def test_delete_table_404(rest_mock: Mocker) -> None:
    rest_mock.delete(
        f"{TEST_URI}v1/namespaces/example/tables/fokko",
        json={
            "error": {
                "message": "Table does not exist: fokko.fokko2 in warehouse 8bcb0838-50fc-472d-9ddb-8feb89ef5f1e",
                "type": "NoSuchTableException",
                "code": 404,
            }
        },
        status_code=404,
        request_headers=TEST_HEADERS,
    )
    with pytest.raises(NoSuchTableError) as e:
        RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).drop_table(("example", "fokko"))
    assert "Table does not exist" in str(e.value)


def test_create_table_missing_namespace(rest_mock: Mocker, table_schema_simple: Schema) -> None:
    table = "table"
    with pytest.raises(NoSuchIdentifierError) as e:
        # Missing namespace
        RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).create_table(table, table_schema_simple)
    assert f"Missing namespace or invalid identifier: {table}" in str(e.value)


def test_load_table_invalid_namespace(rest_mock: Mocker) -> None:
    table = "table"
    with pytest.raises(NoSuchIdentifierError) as e:
        # Missing namespace
        RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).load_table(table)
    assert f"Missing namespace or invalid identifier: {table}" in str(e.value)


def test_drop_table_invalid_namespace(rest_mock: Mocker) -> None:
    table = "table"
    with pytest.raises(NoSuchIdentifierError) as e:
        # Missing namespace
        RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).drop_table(table)
    assert f"Missing namespace or invalid identifier: {table}" in str(e.value)


def test_purge_table_invalid_namespace(rest_mock: Mocker) -> None:
    table = "table"
    with pytest.raises(NoSuchIdentifierError) as e:
        # Missing namespace
        RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).purge_table(table)
    assert f"Missing namespace or invalid identifier: {table}" in str(e.value)


def test_create_namespace_invalid_namespace(rest_mock: Mocker) -> None:
    with pytest.raises(NoSuchNamespaceError) as e:
        # Missing namespace
        RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).create_namespace(())
    assert "Empty namespace identifier" in str(e.value)


def test_drop_namespace_invalid_namespace(rest_mock: Mocker) -> None:
    with pytest.raises(NoSuchNamespaceError) as e:
        # Missing namespace
        RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).drop_namespace(())
    assert "Empty namespace identifier" in str(e.value)


def test_load_namespace_properties_invalid_namespace(rest_mock: Mocker) -> None:
    with pytest.raises(NoSuchNamespaceError) as e:
        # Missing namespace
        RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).load_namespace_properties(())
    assert "Empty namespace identifier" in str(e.value)


def test_update_namespace_properties_invalid_namespace(rest_mock: Mocker) -> None:
    with pytest.raises(NoSuchNamespaceError) as e:
        # Missing namespace
        RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).update_namespace_properties(())
    assert "Empty namespace identifier" in str(e.value)


def test_with_disabled_ssl_ca_bundle(rest_mock: Mocker) -> None:
    # Given
    catalog_properties = {
        "uri": TEST_URI,
        "token": TEST_TOKEN,
        "ssl": {
            "cabundle": False,
        },
    }
    catalog = RestCatalog("rest", **catalog_properties)  # type: ignore
    assert catalog._session.verify is False


def test_request_session_with_ssl_ca_bundle(monkeypatch: pytest.MonkeyPatch) -> None:
    # Given
    catalog_properties = {
        "uri": TEST_URI,
        "token": TEST_TOKEN,
        "ssl": {
            "cabundle": "path_to_ca_bundle",
        },
    }
    with pytest.raises(OSError) as e:
        monkeypatch.setenv("REQUESTS_CA_BUNDLE", "path_to_environment_ca_bundle")
        # Missing namespace
        RestCatalog("rest", **catalog_properties)  # type: ignore
    assert "Could not find a suitable TLS CA certificate bundle, invalid path: path_to_ca_bundle" in str(e.value)


@pytest.mark.parametrize(
    "ssl_config, verify",
    [
        pytest.param({"cabundle": "/catalog.pem"}, "/catalog.pem", id="path"),
        pytest.param({"cabundle": True}, DEFAULT_CA_BUNDLE_PATH, id="true"),
        pytest.param({"cabundle": False}, False, id="false"),
        # The environment applies when the CA bundle is empty or not set
        pytest.param({"cabundle": ""}, "/environment.pem", id="empty"),
        pytest.param({}, "/environment.pem", id="not-set"),
    ],
)
def test_ssl_ca_bundle_takes_precedence_over_environment(
    rest_mock: Mocker, monkeypatch: pytest.MonkeyPatch, ssl_config: dict[str, str | bool], verify: str | bool
) -> None:
    monkeypatch.setenv("REQUESTS_CA_BUNDLE", "/environment.pem")
    monkeypatch.setenv("CURL_CA_BUNDLE", "/environment.pem")

    RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN, ssl=ssl_config)  # type: ignore[arg-type]

    assert rest_mock.last_request.verify == verify


def test_request_session_with_ssl_client_cert() -> None:
    # Given
    catalog_properties = {
        "uri": TEST_URI,
        "token": TEST_TOKEN,
        "ssl": {
            "client": {
                "cert": "path_to_client_cert",
                "key": "path_to_client_key",
            }
        },
    }
    with pytest.raises(OSError) as e:
        # Missing namespace
        RestCatalog("rest", **catalog_properties)  # type: ignore
    assert "Could not find the TLS certificate file, invalid path: path_to_client_cert" in str(e.value)


def test_session_without_connection_config_uses_default_adapter(rest_mock: Mocker) -> None:
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    for adapter in catalog._session.adapters.values():
        assert not isinstance(adapter, _RetryTimeoutHTTPAdapter)


def test_session_with_connection_timeout_and_retries(rest_mock: Mocker) -> None:
    catalog_properties = {
        "uri": TEST_URI,
        "token": TEST_TOKEN,
        REST_CLIENT_CONNECTION_TIMEOUT_MS: "5000",
        REST_CLIENT_SOCKET_TIMEOUT_MS: "60000",
        REST_CLIENT_MAX_RETRIES: "5",
        REST_CLIENT_RETRY_BACKOFF_FACTOR: "1.0",
    }
    catalog = RestCatalog("rest", **catalog_properties)

    https_adapter = catalog._session.adapters["https://"]
    http_adapter = catalog._session.adapters["http://"]
    assert isinstance(https_adapter, _RetryTimeoutHTTPAdapter)
    assert https_adapter is http_adapter
    assert https_adapter._timeout == 65  # (5000 + 60000) ms in seconds
    assert https_adapter.max_retries.total == 5
    assert https_adapter.max_retries.backoff_factor == 1.0
    # Internal retry policy: transient codes and idempotent methods only.
    assert https_adapter.max_retries.status_forcelist == [429, 500, 502, 503, 504]
    allowed_methods = https_adapter.max_retries.allowed_methods or frozenset()
    assert set(allowed_methods) == {"GET", "HEAD", "OPTIONS", "PUT", "DELETE"}


def test_session_with_connection_timeout_only(rest_mock: Mocker) -> None:
    catalog_properties = {
        "uri": TEST_URI,
        "token": TEST_TOKEN,
        REST_CLIENT_CONNECTION_TIMEOUT_MS: "5000",
    }
    catalog = RestCatalog("rest", **catalog_properties)
    adapter = catalog._session.adapters["https://"]
    assert isinstance(adapter, _RetryTimeoutHTTPAdapter)
    assert adapter._timeout == 5  # 5000 ms in seconds
    # Default retry policy (total=0) is a no-op when only a timeout is configured.
    assert adapter.max_retries.total == 0


def test_session_with_socket_timeout_only(rest_mock: Mocker) -> None:
    catalog_properties = {
        "uri": TEST_URI,
        "token": TEST_TOKEN,
        REST_CLIENT_SOCKET_TIMEOUT_MS: "60000",
    }
    catalog = RestCatalog("rest", **catalog_properties)
    adapter = catalog._session.adapters["https://"]
    assert isinstance(adapter, _RetryTimeoutHTTPAdapter)
    assert adapter._timeout == 60  # 60000 ms in seconds
    assert adapter.max_retries.total == 0


@contextmanager
def _local_rest_server_503_then_200(
    num_failures: int = 0,
    idempotency_key_lifetime: str | None = None,
    retry_after: str | None = None,
    *,
    failure_status: int = 503,
    token_failures: int = 0,
    token_failure_status: int = 503,
    token_retry_after: str | None = None,
    drop_connection: bool = False,
) -> Iterator[dict[str, Any]]:
    """Stand up a loopback HTTP server that returns failures before 200 for `/v1/namespaces` and `/oauth/tokens`.

    Used in place of `requests_mock`, which replaces the HTTPAdapter and would bypass the retry logic.

    Yields a dict with `port`, `namespace_calls`, `idempotency_keys`, `token_calls`, and `user_agents` keys.
    """
    import json
    import threading
    from http.server import BaseHTTPRequestHandler, HTTPServer

    state: dict[str, Any] = {"namespace_calls": 0, "idempotency_keys": [], "token_calls": 0, "user_agents": []}
    config: dict[str, Any] = {
        "defaults": {},
        "overrides": {},
        "endpoints": [str(endpoint) for endpoint in TEST_SUPPORTED_ENDPOINTS],
    }
    if idempotency_key_lifetime is not None:
        config["idempotency-key-lifetime"] = idempotency_key_lifetime
    config_body = json.dumps(config).encode()
    token_body = json.dumps({"access_token": "retried_token", "expires_in": 3600}).encode()

    class _Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            self.rfile.read(int(self.headers.get("Content-Length", 0)))
            path = urlsplit(self.path).path
            if path.endswith("/oauth/tokens"):
                state["token_calls"] += 1
                state["user_agents"].append(self.headers.get("User-Agent"))
                if state["token_calls"] <= token_failures:
                    headers = {"Retry-After": token_retry_after} if token_retry_after is not None else {}
                    self._respond(token_failure_status, b"", headers)
                else:
                    self._respond(200, token_body)
            else:
                self.do_GET()

        def do_GET(self) -> None:
            path = urlsplit(self.path).path
            if path.endswith("/v1/config"):
                self._respond(200, config_body)
            elif path.endswith("/v1/namespaces"):
                state["namespace_calls"] += 1
                state["idempotency_keys"].append(self.headers.get(IDEMPOTENCY_KEY_HEADER))
                if state["namespace_calls"] <= num_failures:
                    if drop_connection:
                        self.close_connection = True
                        return
                    self._respond(failure_status, b"", {"Retry-After": retry_after} if retry_after is not None else {})
                else:
                    self._respond(200, json.dumps({"namespaces": [["foo"]]}).encode())
            else:
                self._respond(404, b"")

        def _respond(self, status: int, body: bytes, headers: dict[str, str] | None = None) -> None:
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            for name, value in (headers or {}).items():
                self.send_header(name, value)
            self.end_headers()
            if body:
                self.wfile.write(body)

        def log_message(self, format: str, *args: Any) -> None:  # silence default access logs
            pass

    server = HTTPServer(("127.0.0.1", 0), _Handler)
    state["port"] = server.server_address[1]
    server_thread = threading.Thread(target=server.serve_forever, daemon=True)
    server_thread.start()
    try:
        yield state
    finally:
        server.shutdown()
        server.server_close()


def test_session_retries_on_transient_5xx_then_succeeds() -> None:
    """The catalog should retry on transient 5xx and succeed once the server stabilizes."""
    with _local_rest_server_503_then_200(num_failures=3) as server:
        catalog = RestCatalog(
            "rest",
            **{
                "uri": f"http://127.0.0.1:{server['port']}/",
                "token": TEST_TOKEN,
                # backoff-factor=0 keeps the test fast; retries=3 covers three 503s + the eventual 200.
                REST_CLIENT_MAX_RETRIES: "3",
                REST_CLIENT_RETRY_BACKOFF_FACTOR: "0",
            },
        )
        assert catalog.list_namespaces() == [("foo",)]
        assert server["namespace_calls"] == 4


def test_session_exhausted_retries_surfaces_typed_exception() -> None:
    """When retries are exhausted, the typed exception from `_handle_non_200_response` should be raised
    (e.g. `ServiceUnavailableError` for 503), not the urllib3 `MaxRetryError` / `RetryError`."""
    # `num_failures` greater than `retries + 1` guarantees the server never returns success.
    with _local_rest_server_503_then_200(num_failures=100) as server:
        catalog = RestCatalog(
            "rest",
            **{
                "uri": f"http://127.0.0.1:{server['port']}/",
                "token": TEST_TOKEN,
                REST_CLIENT_MAX_RETRIES: "2",
                REST_CLIENT_RETRY_BACKOFF_FACTOR: "0",
            },
        )
        with pytest.raises(ServiceUnavailableError):
            catalog.list_namespaces()
        # retries=2 means 1 initial attempt + 2 retries = 3 calls
        assert server["namespace_calls"] == 3


def test_session_timeout_keeps_fractional_seconds() -> None:
    with _local_rest_server_503_then_200(num_failures=0) as server:
        for timeouts, expected_timeout in (
            ({REST_CLIENT_CONNECTION_TIMEOUT_MS: "500"}, 0.5),
            ({REST_CLIENT_CONNECTION_TIMEOUT_MS: "1500", REST_CLIENT_SOCKET_TIMEOUT_MS: "250"}, 1.75),
        ):
            catalog = RestCatalog(
                "rest",
                **{
                    "uri": f"http://127.0.0.1:{server['port']}/",
                    "token": TEST_TOKEN,
                    **timeouts,
                },
            )
            adapter = catalog._session.adapters["http://"]
            assert isinstance(adapter, _RetryTimeoutHTTPAdapter)
            assert adapter._timeout == expected_timeout
            assert catalog.list_namespaces() == [("foo",)]


def test_session_timeout_survives_pickle_round_trip() -> None:
    with _local_rest_server_503_then_200(num_failures=0, idempotency_key_lifetime="PT30M") as server:
        catalog = RestCatalog(
            "rest",
            **{
                "uri": f"http://127.0.0.1:{server['port']}/",
                "token": TEST_TOKEN,
                REST_CLIENT_CONNECTION_TIMEOUT_MS: "5000",
            },
        )
        unpickled = pickle.loads(pickle.dumps(catalog))

        assert unpickled.list_namespaces() == [("foo",)]
        adapter = unpickled._session.adapters["http://"]
        assert isinstance(adapter, _RetryTimeoutHTTPAdapter)
        assert adapter._timeout == 5
        assert adapter._idempotency_key_lifetime == timedelta(minutes=30)


def test_session_retries_keyed_post_with_the_same_key() -> None:
    with _local_rest_server_503_then_200(num_failures=1, idempotency_key_lifetime="PT30M") as server:
        catalog = RestCatalog(
            "rest",
            **{
                "uri": f"http://127.0.0.1:{server['port']}/",
                "token": TEST_TOKEN,
                REST_CLIENT_MAX_RETRIES: "1",
                REST_CLIENT_RETRY_BACKOFF_FACTOR: "0",
            },
        )
        catalog.create_namespace("foo")

        key = server["idempotency_keys"][0]
        assert key is not None
        assert server["idempotency_keys"] == [key, key]


def test_session_does_not_retry_keyed_post_past_the_key_lifetime() -> None:
    # Retry-After (60s) is longer than the advertised lifetime (PT30S), so the retry would reuse an expired key.
    with _local_rest_server_503_then_200(num_failures=1, idempotency_key_lifetime="PT30S", retry_after="60") as server:
        catalog = RestCatalog(
            "rest",
            **{
                "uri": f"http://127.0.0.1:{server['port']}/",
                "token": TEST_TOKEN,
                REST_CLIENT_MAX_RETRIES: "3",
                REST_CLIENT_RETRY_BACKOFF_FACTOR: "0",
            },
        )
        with pytest.raises(ServiceUnavailableError):
            catalog.create_namespace("foo")
        assert server["namespace_calls"] == 1


def test_session_does_not_retry_keyed_post_past_the_key_lifetime_due_to_backoff() -> None:
    # urllib3 retries the first failure immediately; the backoff before the second retry (20s) alone
    # exceeds the advertised lifetime (PT5S).
    with _local_rest_server_503_then_200(num_failures=2, idempotency_key_lifetime="PT5S") as server:
        catalog = RestCatalog(
            "rest",
            **{
                "uri": f"http://127.0.0.1:{server['port']}/",
                "token": TEST_TOKEN,
                REST_CLIENT_MAX_RETRIES: "3",
                REST_CLIENT_RETRY_BACKOFF_FACTOR: "10",
            },
        )
        with pytest.raises(ServiceUnavailableError):
            catalog.create_namespace("foo")
        assert server["namespace_calls"] == 2


def test_session_counts_time_already_spent_toward_the_key_lifetime() -> None:
    # Each Retry-After (4s) alone fits in the lifetime (PT10S), but after two of them (8s) the third would not.
    # A fake clock stands in for the real one so the test does not wait out the sleeps.
    clock = {"now": 1000.0}

    def fake_sleep(seconds: float) -> None:
        clock["now"] += seconds

    fake_time = mock.Mock(wraps=time)
    fake_time.monotonic.side_effect = lambda: clock["now"]
    fake_time.sleep.side_effect = fake_sleep

    with (
        _local_rest_server_503_then_200(num_failures=3, idempotency_key_lifetime="PT10S", retry_after="4") as server,
        mock.patch("pyiceberg.catalog.rest.time", fake_time),
        mock.patch("urllib3.util.retry.time", fake_time),
    ):
        catalog = RestCatalog(
            "rest",
            **{
                "uri": f"http://127.0.0.1:{server['port']}/",
                "token": TEST_TOKEN,
                REST_CLIENT_MAX_RETRIES: "3",
                REST_CLIENT_RETRY_BACKOFF_FACTOR: "0",
            },
        )
        with pytest.raises(ServiceUnavailableError):
            catalog.create_namespace("foo")
        assert server["namespace_calls"] == 3


def test_session_retries_keyed_post_within_the_key_lifetime_with_retry_after() -> None:
    with _local_rest_server_503_then_200(num_failures=1, idempotency_key_lifetime="PT30M", retry_after="0") as server:
        catalog = RestCatalog(
            "rest",
            **{
                "uri": f"http://127.0.0.1:{server['port']}/",
                "token": TEST_TOKEN,
                REST_CLIENT_MAX_RETRIES: "1",
                REST_CLIENT_RETRY_BACKOFF_FACTOR: "0",
            },
        )
        catalog.create_namespace("foo")
        assert server["namespace_calls"] == 2


def test_session_never_retries_keyed_post_with_non_positive_key_lifetime() -> None:
    for lifetime in ("PT0S", "-PT5M"):
        with _local_rest_server_503_then_200(num_failures=1, idempotency_key_lifetime=lifetime) as server:
            catalog = RestCatalog(
                "rest",
                **{
                    "uri": f"http://127.0.0.1:{server['port']}/",
                    "token": TEST_TOKEN,
                    REST_CLIENT_MAX_RETRIES: "3",
                    REST_CLIENT_RETRY_BACKOFF_FACTOR: "0",
                },
            )
            with pytest.raises(ServiceUnavailableError):
                catalog.create_namespace("foo")
            assert server["namespace_calls"] == 1, lifetime
            # The key is still sent, only the retry is skipped.
            assert server["idempotency_keys"][0] is not None


def test_session_does_not_retry_unkeyed_post() -> None:
    # POST joins the retry allowed methods when a lifetime is advertised, but a POST
    # without an Idempotency-Key is not safe to replay, so it must not be retried.
    with _local_rest_server_503_then_200(num_failures=1, idempotency_key_lifetime="PT30M") as server:
        catalog = RestCatalog(
            "rest",
            **{
                "uri": f"http://127.0.0.1:{server['port']}/",
                "token": TEST_TOKEN,
                REST_CLIENT_MAX_RETRIES: "3",
                REST_CLIENT_RETRY_BACKOFF_FACTOR: "0",
            },
        )
        response = catalog._session.post(f"http://127.0.0.1:{server['port']}/v1/namespaces", json={})
        assert response.status_code == 503
        assert server["namespace_calls"] == 1
        assert server["idempotency_keys"] == [None]


def test_session_does_not_retry_unkeyed_post_on_read_error() -> None:
    # Same as above, but the server drops the connection instead of responding.
    # The request may have been processed, so it must not be sent again.
    with _local_rest_server_503_then_200(num_failures=1, idempotency_key_lifetime="PT30M", drop_connection=True) as server:
        catalog = RestCatalog(
            "rest",
            **{
                "uri": f"http://127.0.0.1:{server['port']}/",
                "token": TEST_TOKEN,
                REST_CLIENT_MAX_RETRIES: "3",
                REST_CLIENT_RETRY_BACKOFF_FACTOR: "0",
            },
        )
        with pytest.raises(ConnectionError):
            catalog._session.post(f"http://127.0.0.1:{server['port']}/v1/namespaces", json={})
        assert server["namespace_calls"] == 1
        assert server["idempotency_keys"] == [None]


def test_session_retries_unkeyed_post_on_429_and_503_with_retry_after_when_lifetime_advertised() -> None:
    # Java parity: even with a lifetime advertised, an unkeyed POST still retries when
    # the server says it was not processed, on 429 or on 503 with Retry-After.
    for failure_status, retry_after in ((429, None), (503, "0")):
        with _local_rest_server_503_then_200(
            num_failures=1,
            idempotency_key_lifetime="PT30M",
            failure_status=failure_status,
            retry_after=retry_after,
        ) as server:
            catalog = RestCatalog(
                "rest",
                **{
                    "uri": f"http://127.0.0.1:{server['port']}/",
                    "token": TEST_TOKEN,
                    REST_CLIENT_MAX_RETRIES: "3",
                    REST_CLIENT_RETRY_BACKOFF_FACTOR: "0",
                },
            )
            response = catalog._session.post(f"http://127.0.0.1:{server['port']}/v1/namespaces", json={})
            assert response.status_code == 200
            assert server["namespace_calls"] == 2
            assert server["idempotency_keys"] == [None, None]


def test_session_key_lifetime_does_not_bound_unkeyed_requests() -> None:
    # GETs carry no Idempotency-Key, so they are retried as before even though the lifetime is zero.
    with _local_rest_server_503_then_200(num_failures=1, idempotency_key_lifetime="PT0S") as server:
        catalog = RestCatalog(
            "rest",
            **{
                "uri": f"http://127.0.0.1:{server['port']}/",
                "token": TEST_TOKEN,
                REST_CLIENT_MAX_RETRIES: "1",
                REST_CLIENT_RETRY_BACKOFF_FACTOR: "0",
            },
        )
        assert catalog.list_namespaces() == [("foo",)]
        assert server["namespace_calls"] == 2


def test_session_retries_keyed_post_with_malformed_key_lifetime(caplog: pytest.LogCaptureFixture) -> None:
    with _local_rest_server_503_then_200(num_failures=1, idempotency_key_lifetime="not-a-duration") as server:
        catalog = RestCatalog(
            "rest",
            **{
                "uri": f"http://127.0.0.1:{server['port']}/",
                "token": TEST_TOKEN,
                REST_CLIENT_MAX_RETRIES: "1",
                REST_CLIENT_RETRY_BACKOFF_FACTOR: "0",
            },
        )
        catalog.create_namespace("foo")

        key = server["idempotency_keys"][0]
        assert key is not None
        assert server["idempotency_keys"] == [key, key]
    assert "Ignoring malformed idempotency-key lifetime: not-a-duration" in caplog.text


def test_session_retries_unkeyed_post_on_429_and_503_with_retry_after() -> None:
    for failure_status, retry_after in ((429, None), (503, "0")):
        with _local_rest_server_503_then_200(num_failures=1, failure_status=failure_status, retry_after=retry_after) as server:
            catalog = RestCatalog(
                "rest",
                **{
                    "uri": f"http://127.0.0.1:{server['port']}/",
                    "token": TEST_TOKEN,
                    REST_CLIENT_MAX_RETRIES: "1",
                    REST_CLIENT_RETRY_BACKOFF_FACTOR: "0",
                },
            )
            catalog.create_namespace("foo")
            assert server["namespace_calls"] == 2
            assert server["idempotency_keys"] == [None, None]


def test_session_does_not_retry_unkeyed_post_on_503_without_retry_after() -> None:
    with _local_rest_server_503_then_200(num_failures=1) as server:
        catalog = RestCatalog(
            "rest",
            **{
                "uri": f"http://127.0.0.1:{server['port']}/",
                "token": TEST_TOKEN,
                REST_CLIENT_MAX_RETRIES: "1",
                REST_CLIENT_RETRY_BACKOFF_FACTOR: "0",
            },
        )
        with pytest.raises(ServiceUnavailableError):
            catalog.create_namespace("foo")
        assert server["namespace_calls"] == 1
        assert server["idempotency_keys"] == [None]


def test_parse_idempotency_key_lifetime() -> None:
    assert _parse_idempotency_key_lifetime(None) is None
    assert _parse_idempotency_key_lifetime("PT30M") == timedelta(minutes=30)
    assert _parse_idempotency_key_lifetime("P1DT2H") == timedelta(days=1, hours=2)
    assert _parse_idempotency_key_lifetime("PT0S") == timedelta(0)
    assert _parse_idempotency_key_lifetime("-PT5M") == timedelta(0)
    assert _parse_idempotency_key_lifetime("garbage") is None


def test_mutations_send_idempotency_key_when_advertised(requests_mock: Mocker) -> None:
    requests_mock.get(f"{TEST_URI}v1/config", json={"defaults": {}, "overrides": {}, "idempotency-key-lifetime": "PT30M"})
    requests_mock.post(f"{TEST_URI}v1/namespaces", json={"namespace": ["foo"], "properties": {}})
    requests_mock.get(f"{TEST_URI}v1/namespaces", json={"namespaces": []})
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)

    catalog.create_namespace("foo")
    catalog.create_namespace("foo")
    catalog.list_namespaces()

    first, second, listed = (request.headers.get(IDEMPOTENCY_KEY_HEADER) for request in requests_mock.request_history[1:])
    assert uuid.UUID(first).version == 7
    assert first != second
    assert listed is None


def test_mutations_omit_idempotency_key_when_not_advertised(rest_mock: Mocker) -> None:
    rest_mock.post(f"{TEST_URI}v1/namespaces", json={"namespace": ["foo"], "properties": {}})

    RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).create_namespace("foo")

    assert IDEMPOTENCY_KEY_HEADER not in rest_mock.last_request.headers


def test_session_with_invalid_connection_timeout_raises(rest_mock: Mocker) -> None:
    catalog_properties = {
        "uri": TEST_URI,
        "token": TEST_TOKEN,
        REST_CLIENT_CONNECTION_TIMEOUT_MS: "-1",
    }
    with pytest.raises(ValueError, match=r"`rest.client.connection-timeout-ms` must be a positive number"):
        RestCatalog("rest", **catalog_properties)


def test_session_with_invalid_socket_timeout_raises(rest_mock: Mocker) -> None:
    catalog_properties = {
        "uri": TEST_URI,
        "token": TEST_TOKEN,
        REST_CLIENT_SOCKET_TIMEOUT_MS: "0",
    }
    with pytest.raises(ValueError, match=r"`rest.client.socket-timeout-ms` must be a positive number"):
        RestCatalog("rest", **catalog_properties)


def test_session_with_invalid_connection_retries_raises(rest_mock: Mocker) -> None:
    catalog_properties = {
        "uri": TEST_URI,
        "token": TEST_TOKEN,
        REST_CLIENT_MAX_RETRIES: "-1",
    }
    with pytest.raises(ValueError, match=r"`rest.client.max-retries` must be non-negative"):
        RestCatalog("rest", **catalog_properties)


def test_rest_catalog_with_basic_auth_type(rest_mock: Mocker) -> None:
    # Given
    rest_mock.get(
        f"{TEST_URI}v1/config",
        json={"defaults": {}, "overrides": {}},
        status_code=200,
    )
    # Given
    catalog_properties = {
        "uri": TEST_URI,
        "auth": {
            "type": "basic",
            "basic": {
                "username": "one",
                "password": "two",
            },
        },
    }
    catalog = RestCatalog("rest", **catalog_properties)  # type: ignore
    assert catalog.uri == TEST_URI

    encoded_user_pass = base64.b64encode(b"one:two").decode()
    expected_auth_header = f"Basic {encoded_user_pass}"
    assert rest_mock.last_request.headers["Authorization"] == expected_auth_header


def test_rest_catalog_with_custom_auth_type() -> None:
    # Given
    catalog_properties = {
        "uri": TEST_URI,
        "auth": {
            "type": "custom",
            "impl": "dummy.nonexistent.package",
            "custom": {
                "property1": "one",
                "property2": "two",
            },
        },
    }
    with pytest.raises(ValueError) as e:
        # Missing namespace
        RestCatalog("rest", **catalog_properties)  # type: ignore
    assert "Could not load AuthManager class for 'dummy.nonexistent.package'" in str(e.value)


def test_rest_catalog_with_custom_basic_auth_type(rest_mock: Mocker) -> None:
    # Given
    catalog_properties = {
        "uri": TEST_URI,
        "auth": {
            "type": "custom",
            "impl": "pyiceberg.catalog.rest.auth.BasicAuthManager",
            "custom": {
                "username": "one",
                "password": "two",
            },
        },
    }
    rest_mock.get(
        f"{TEST_URI}v1/config",
        json={"defaults": {}, "overrides": {}},
        status_code=200,
    )
    catalog = RestCatalog("rest", **catalog_properties)  # type: ignore
    assert catalog.uri == TEST_URI

    encoded_user_pass = base64.b64encode(b"one:two").decode()
    expected_auth_header = f"Basic {encoded_user_pass}"
    assert rest_mock.last_request.headers["Authorization"] == expected_auth_header


def test_rest_catalog_with_custom_auth_type_no_impl() -> None:
    # Given
    catalog_properties = {
        "uri": TEST_URI,
        "auth": {
            "type": "custom",
            "custom": {
                "property1": "one",
                "property2": "two",
            },
        },
    }
    with pytest.raises(ValueError) as e:
        # Missing namespace
        RestCatalog("rest", **catalog_properties)  # type: ignore
    assert "auth.impl must be specified when using custom auth.type" in str(e.value)


def test_rest_catalog_with_non_custom_auth_type_impl() -> None:
    # Given
    catalog_properties = {
        "uri": TEST_URI,
        "auth": {
            "type": "basic",
            "impl": "basic.package",
            "basic": {
                "username": "one",
                "password": "two",
            },
        },
    }
    with pytest.raises(ValueError) as e:
        # Missing namespace
        RestCatalog("rest", **catalog_properties)  # type: ignore
    assert "auth.impl can only be specified when using custom auth.type" in str(e.value)


def test_rest_catalog_with_unsupported_auth_type() -> None:
    # Given
    catalog_properties = {
        "uri": TEST_URI,
        "auth": {
            "type": "unsupported",
            "unsupported": {
                "property1": "one",
                "property2": "two",
            },
        },
    }
    with pytest.raises(ValueError) as e:
        # Missing namespace
        RestCatalog("rest", **catalog_properties)  # type: ignore
    assert "Could not load AuthManager class for 'unsupported'" in str(e.value)


def test_rest_catalog_with_oauth2_auth_type(requests_mock: Mocker) -> None:
    requests_mock.post(
        f"{TEST_URI}oauth2/token",
        json={
            "access_token": "MTQ0NjJkZmQ5OTM2NDE1ZTZjNGZmZjI3",
            "token_type": "Bearer",
            "expires_in": 3600,
            "refresh_token": "IwOGYzYTlmM2YxOTQ5MGE3YmNmMDFkNTVk",
            "scope": "read",
        },
        status_code=200,
    )
    requests_mock.get(
        f"{TEST_URI}v1/config",
        json={"defaults": {}, "overrides": {}},
        status_code=200,
    )
    # Given
    catalog_properties = {
        "uri": TEST_URI,
        "auth": {
            "type": "oauth2",
            "oauth2": {
                "client_id": "some_client_id",
                "client_secret": "some_client_secret",
                "token_url": f"{TEST_URI}oauth2/token",
                "scope": "read",
            },
        },
    }
    catalog = RestCatalog("rest", **catalog_properties)  # type: ignore
    assert catalog.uri == TEST_URI


def test_rest_catalog_oauth2_non_200_token_response(requests_mock: Mocker) -> None:
    requests_mock.post(
        f"{TEST_URI}oauth2/token",
        json={"error": "invalid_client"},
        status_code=401,
    )
    catalog_properties = {
        "uri": TEST_URI,
        "auth": {
            "type": "oauth2",
            "oauth2": {
                "client_id": "bad_client_id",
                "client_secret": "bad_client_secret",
                "token_url": f"{TEST_URI}oauth2/token",
                "scope": "read",
            },
        },
    }

    with pytest.raises(HTTPError):
        RestCatalog("rest", **catalog_properties)  # type: ignore


def test_rest_catalog_with_nested_none_auth_type(rest_mock: Mocker) -> None:
    rest_mock.get(
        f"{TEST_URI}v1/config",
        json={"defaults": {}, "overrides": {}},
        status_code=200,
    )
    catalog_properties = {
        "uri": TEST_URI,
        "auth": {"type": "none"},
    }
    catalog = RestCatalog("rest", **catalog_properties)  # type: ignore
    assert isinstance(catalog._auth_manager, NoopAuthManager)
    assert "Authorization" not in rest_mock.last_request.headers


@pytest.mark.parametrize("auth_type", ["none", "NONE", " None "])
def test_rest_catalog_with_rest_auth_type_none(rest_mock: Mocker, auth_type: str) -> None:
    rest_mock.get(
        f"{TEST_URI}v1/config",
        json={"defaults": {}, "overrides": {}},
        status_code=200,
    )
    catalog = RestCatalog(
        "rest",
        **{
            "uri": TEST_URI,
            REST_AUTH_TYPE: auth_type,
            "token": TEST_TOKEN,
        },
    )
    assert isinstance(catalog._auth_manager, NoopAuthManager)
    assert "Authorization" not in rest_mock.last_request.headers


@pytest.mark.parametrize("auth_type", ["basic", "BASIC"])
def test_rest_catalog_with_rest_auth_type_basic(rest_mock: Mocker, auth_type: str) -> None:
    rest_mock.get(
        f"{TEST_URI}v1/config",
        json={"defaults": {}, "overrides": {}},
        status_code=200,
    )
    catalog = RestCatalog(
        "rest",
        **{
            "uri": TEST_URI,
            REST_AUTH_TYPE: auth_type,
            REST_AUTH_BASIC_USERNAME: "one",
            REST_AUTH_BASIC_PASSWORD: "two",
        },
    )
    assert isinstance(catalog._auth_manager, BasicAuthManager)
    encoded_user_pass = base64.b64encode(b"one:two").decode()
    assert rest_mock.last_request.headers["Authorization"] == f"Basic {encoded_user_pass}"


@pytest.mark.parametrize(
    "extra_properties",
    [
        pytest.param({}, id="missing-both"),
        pytest.param({REST_AUTH_BASIC_USERNAME: "one"}, id="missing-password"),
        pytest.param({REST_AUTH_BASIC_PASSWORD: "two"}, id="missing-username"),
        pytest.param({REST_AUTH_BASIC_USERNAME: "", REST_AUTH_BASIC_PASSWORD: "two"}, id="empty-username"),
        pytest.param({REST_AUTH_BASIC_USERNAME: "one", REST_AUTH_BASIC_PASSWORD: ""}, id="empty-password"),
    ],
)
def test_rest_catalog_with_rest_auth_type_basic_missing_credentials(extra_properties: dict[str, str]) -> None:
    with pytest.raises(
        ValueError,
        match=f"Both '{REST_AUTH_BASIC_USERNAME}' and '{REST_AUTH_BASIC_PASSWORD}' must be specified",
    ):
        RestCatalog(
            "rest",
            **{
                "uri": TEST_URI,
                REST_AUTH_TYPE: "basic",
                **extra_properties,
            },
        )


def test_rest_catalog_with_rest_auth_type_oauth2_token(rest_mock: Mocker) -> None:
    rest_mock.get(
        f"{TEST_URI}v1/config",
        json={"defaults": {}, "overrides": {}},
        status_code=200,
    )
    catalog = RestCatalog(
        "rest",
        **{
            "uri": TEST_URI,
            REST_AUTH_TYPE: "oauth2",
            "token": TEST_TOKEN,
        },
    )
    assert isinstance(catalog._auth_manager, LegacyOAuth2AuthManager)
    assert rest_mock.last_request.headers["Authorization"] == f"Bearer {TEST_TOKEN}"


def test_rest_catalog_with_rest_auth_type_oauth2_credential(requests_mock: Mocker) -> None:
    requests_mock.post(
        TEST_OAUTH2_SERVER_URI,
        json={"access_token": TEST_TOKEN, "token_type": "Bearer"},
        status_code=200,
    )
    requests_mock.get(
        f"{TEST_URI}v1/config",
        json={"defaults": {}, "overrides": {}},
        status_code=200,
    )
    catalog = RestCatalog(
        "rest",
        **{
            "uri": TEST_URI,
            REST_AUTH_TYPE: "oauth2",
            "credential": TEST_CREDENTIALS,
            OAUTH2_SERVER_URI: TEST_OAUTH2_SERVER_URI,
        },
    )
    assert isinstance(catalog._auth_manager, LegacyOAuth2AuthManager)
    assert catalog._auth_manager.auth_header() == f"Bearer {TEST_TOKEN}"
    config_requests = [req for req in requests_mock.request_history if req.url == f"{TEST_URI}v1/config"]
    assert len(config_requests) == 1
    assert config_requests[0].headers["Authorization"] == f"Bearer {TEST_TOKEN}"


@mock.patch("google.auth.transport.requests.Request")
@mock.patch("google.auth.default")
def test_rest_catalog_with_rest_auth_type_google(
    mock_google_auth_default: mock.MagicMock, mock_google_request: mock.MagicMock, rest_mock: Mocker
) -> None:
    mock_credentials = mock.MagicMock()
    mock_credentials.valid = True
    mock_credentials.token = "google_token"
    mock_google_auth_default.return_value = (mock_credentials, "test_project")
    rest_mock.get(
        f"{TEST_URI}v1/config",
        json={"defaults": {}, "overrides": {}},
        status_code=200,
    )

    catalog = RestCatalog(
        "rest",
        **{
            "uri": TEST_URI,
            REST_AUTH_TYPE: "google",
        },
    )
    assert isinstance(catalog._auth_manager, GoogleAuthManager)
    assert rest_mock.last_request.headers["Authorization"] == "Bearer google_token"


@pytest.mark.parametrize(
    "extra_properties",
    [
        pytest.param({REST_AUTH_TYPE: "sigv4"}, id="lowercase"),
        pytest.param({REST_AUTH_TYPE: "SIGV4"}, id="uppercase"),
        pytest.param({REST_AUTH_TYPE: "sigv4", "rest.sigv4-enabled": ""}, id="empty-sigv4-enabled-fallback"),
    ],
)
def test_rest_catalog_with_rest_auth_type_sigv4(rest_mock: Mocker, extra_properties: dict[str, str]) -> None:
    catalog = RestCatalog(
        "rest",
        **{
            "uri": TEST_URI,
            "rest.signing-region": "us-west-2",
            "client.access-key-id": "id",
            "client.secret-access-key": "secret",
            **extra_properties,
        },
    )
    assert isinstance(catalog._auth_manager, NoopAuthManager)
    prepared = catalog._session.prepare_request(Request("GET", f"{TEST_URI}v1/config"))
    adapter = catalog._session.adapters[catalog.uri]
    assert isinstance(adapter, HTTPAdapter)
    adapter.add_headers(prepared)

    assert prepared.headers["Authorization"].startswith("AWS4-HMAC-SHA256")
    assert "Original-Authorization" not in prepared.headers


def test_rest_catalog_sigv4_enabled_false_takes_precedence_over_rest_auth_type(rest_mock: Mocker) -> None:
    rest_mock.get(
        f"{TEST_URI}v1/config",
        json={"defaults": {}, "overrides": {}},
        status_code=200,
    )
    catalog = RestCatalog(
        "rest",
        **{
            "uri": TEST_URI,
            "rest.sigv4-enabled": "false",
            REST_AUTH_TYPE: "sigv4",
        },
    )
    assert isinstance(catalog._auth_manager, NoopAuthManager)
    assert catalog.uri not in catalog._session.adapters


@pytest.mark.parametrize(
    "java_properties",
    [
        pytest.param(
            {
                REST_AUTH_TYPE: "basic",
                REST_AUTH_BASIC_USERNAME: "java_user",
                REST_AUTH_BASIC_PASSWORD: "java_pass",
            },
            id="basic-overrides-java-basic",
        ),
        pytest.param(
            {
                REST_AUTH_TYPE: "sigv4",
            },
            id="basic-overrides-java-sigv4",
        ),
    ],
)
def test_rest_catalog_native_auth_takes_precedence_over_rest_auth_type(
    rest_mock: Mocker, java_properties: dict[str, str]
) -> None:
    rest_mock.get(
        f"{TEST_URI}v1/config",
        json={"defaults": {}, "overrides": {}},
        status_code=200,
    )
    catalog_properties = {
        "uri": TEST_URI,
        "auth": {
            "type": "basic",
            "basic": {
                "username": "py_user",
                "password": "py_pass",
            },
        },
        **java_properties,
    }
    catalog = RestCatalog("rest", **catalog_properties)  # type: ignore
    assert isinstance(catalog._auth_manager, BasicAuthManager)
    encoded_user_pass = base64.b64encode(b"py_user:py_pass").decode()
    assert rest_mock.last_request.headers["Authorization"] == f"Basic {encoded_user_pass}"
    assert catalog.uri not in catalog._session.adapters


@pytest.mark.parametrize("auth_type", ["", "   "])
def test_rest_catalog_empty_rest_auth_type_falls_back_to_legacy_oauth2(rest_mock: Mocker, auth_type: str) -> None:
    rest_mock.get(
        f"{TEST_URI}v1/config",
        json={"defaults": {}, "overrides": {}},
        status_code=200,
    )
    catalog = RestCatalog(
        "rest",
        **{
            "uri": TEST_URI,
            REST_AUTH_TYPE: auth_type,
            "token": TEST_TOKEN,
        },
    )
    assert isinstance(catalog._auth_manager, LegacyOAuth2AuthManager)
    assert rest_mock.last_request.headers["Authorization"] == f"Bearer {TEST_TOKEN}"


def test_rest_catalog_with_unsupported_rest_auth_type() -> None:
    with pytest.raises(ValueError, match="Unsupported rest.auth.type: 'unsupported'"):
        RestCatalog(
            "rest",
            **{
                "uri": TEST_URI,
                REST_AUTH_TYPE: "unsupported",
            },
        )


EXAMPLE_ENV = {"PYICEBERG_CATALOG__PRODUCTION__URI": TEST_URI}


@mock.patch.dict(os.environ, EXAMPLE_ENV)
@mock.patch("pyiceberg.catalog.Config.get_catalog_config")
def test_catalog_from_environment_variables(catalog_config_mock: mock.Mock, rest_mock: Mocker) -> None:
    env_config: RecursiveDict = Config._from_environment_variables({})
    catalog_config_mock.return_value = cast(RecursiveDict, env_config.get("catalog")).get("production")
    catalog = cast(RestCatalog, load_catalog("production"))
    assert catalog.uri == TEST_URI


@mock.patch.dict(os.environ, EXAMPLE_ENV)
@mock.patch("pyiceberg.catalog.Config.get_catalog_config")
def test_catalog_from_environment_variables_override(catalog_config_mock: mock.Mock, rest_mock: Mocker) -> None:
    rest_mock.get(
        "https://other-service.io/api/v1/config",
        json={"defaults": {}, "overrides": {}},
        status_code=200,
    )
    env_config: RecursiveDict = Config._from_environment_variables({})

    catalog_config_mock.return_value = cast(RecursiveDict, env_config.get("catalog")).get("production")
    catalog = cast(RestCatalog, load_catalog("production", uri="https://other-service.io/api"))
    assert catalog.uri == "https://other-service.io/api"


def test_catalog_from_environment_variables_with_underscore_in_name(rest_mock: Mocker, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PYICEBERG_CATALOG__MY_CATALOG__URI", TEST_URI)
    with mock.patch.object(Config, "_from_configuration_files", return_value=None):
        config = Config()
        _ = config.config
        monkeypatch.setattr("pyiceberg.catalog.get_env_config", lambda: config)
    catalog = cast(RestCatalog, load_catalog("my_catalog"))
    assert catalog.name == "my_catalog"
    assert catalog.uri == TEST_URI


def test_catalog_from_parameters_empty_env(rest_mock: Mocker) -> None:
    rest_mock.get(
        "https://other-service.io/api/v1/config",
        json={"defaults": {}, "overrides": {}},
        status_code=200,
    )

    catalog = cast(RestCatalog, load_catalog("production", uri="https://other-service.io/api"))
    assert catalog.uri == "https://other-service.io/api"


def test_table_identifier_in_commit_table_request(
    rest_mock: Mocker, table_schema_simple: Schema, example_table_metadata_v2: dict[str, Any]
) -> None:
    metadata_location = "s3://some_bucket/metadata.json"
    rest_mock.post(
        url=f"{TEST_URI}v1/namespaces/namespace/tables/table_name",
        json={
            "metadata": example_table_metadata_v2,
            "metadata-location": metadata_location,
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("catalog_name", uri=TEST_URI, token=TEST_TOKEN)
    table = Table(
        identifier=("namespace", "table_name"),
        metadata=None,  # type: ignore
        metadata_location=metadata_location,
        io=None,  # type: ignore
        catalog=catalog,
    )
    catalog.commit_table(table, (), ())
    assert (
        rest_mock.last_request.text
        == """{"identifier":{"namespace":["namespace"],"name":"table_name"},"requirements":[],"updates":[]}"""
    )


def test_commit_table_does_not_mutate_session_headers(rest_mock: Mocker, example_table_metadata_v2: dict[str, Any]) -> None:
    metadata_location = "s3://some_bucket/metadata.json"
    table_token = "table-scoped-token"
    rest_mock.post(
        url=f"{TEST_URI}v1/namespaces/namespace/tables/table_name",
        json={
            "metadata": example_table_metadata_v2,
            "metadata-location": metadata_location,
        },
        status_code=200,
    )
    catalog = RestCatalog("catalog_name", uri=TEST_URI, token=TEST_TOKEN)
    session_auth = catalog._session.headers.get("Authorization")
    table = Table(
        identifier=("namespace", "table_name"),
        metadata=None,  # type: ignore
        metadata_location=metadata_location,
        io=None,  # type: ignore
        catalog=catalog,
        config={TOKEN: table_token},
    )

    catalog.commit_table(table, (), ())

    assert catalog._session.headers.get("Authorization") == session_auth
    # The catalog AuthManager still authenticates the commit. The table token
    # must not replace it.
    assert rest_mock.last_request.headers["Authorization"] == f"Bearer {TEST_TOKEN}"


def test_commit_table_error_mapping(rest_mock: Mocker) -> None:
    catalog = RestCatalog("catalog_name", uri=TEST_URI, token=TEST_TOKEN)
    table = Table(
        identifier=("namespace", "table_name"),
        metadata=None,  # type: ignore
        metadata_location="s3://some_bucket/metadata.json",
        io=None,  # type: ignore
        catalog=catalog,
    )
    for status_code, error_type, expected_exception in [
        (404, "NoSuchTableException", NoSuchTableError),
        (409, "CommitFailedException", CommitFailedException),
        (500, "ServiceFailureException", CommitStateUnknownException),
        (502, "BadGatewayException", CommitStateUnknownException),
        (503, "ServiceUnavailableException", CommitStateUnknownException),
        (504, "GatewayTimeoutException", CommitStateUnknownException),
    ]:
        rest_mock.post(
            url=f"{TEST_URI}v1/namespaces/namespace/tables/table_name",
            json={"error": {"message": "Commit error", "type": error_type, "code": status_code}},
            status_code=status_code,
            request_headers=TEST_HEADERS,
        )
        with pytest.raises(expected_exception, match="Commit error"):
            catalog.commit_table(table, (), ())


def test_register_view_200(rest_mock: Mocker, example_view_metadata_rest_json: dict[str, Any]) -> None:
    rest_mock.head(
        f"{TEST_URI}v1/namespaces/default/tables/registered_view",
        status_code=404,
        request_headers=TEST_HEADERS,
    )
    rest_mock.post(
        f"{TEST_URI}v1/namespaces/default/register-view",
        json=example_view_metadata_rest_json,
        status_code=200,
        request_headers=TEST_HEADERS,
    )

    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    actual = catalog.register_view(
        identifier=("default", "registered_view"), metadata_location="s3://warehouse/database/view/metadata.json"
    )
    expected = View(
        identifier=("default", "registered_view"),
        metadata=ViewMetadata(**example_view_metadata_rest_json["metadata"]),
        metadata_location=example_view_metadata_rest_json["metadata-location"],
    )
    assert actual == expected
    assert actual.config == example_view_metadata_rest_json["config"]


def test_register_view_name_is_not_encoded_in_body(rest_mock: Mocker, example_view_metadata_rest_json: dict[str, Any]) -> None:
    rest_mock.post(
        f"{TEST_URI}v1/namespaces/default/register-view",
        json=example_view_metadata_rest_json,
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    for view_name in ["my view", "dept/view", "100%", "\u65e5\u672c"]:
        rest_mock.head(
            f"{TEST_URI}v1/namespaces/default/tables/{quote(view_name, safe='')}",
            status_code=404,
            request_headers=TEST_HEADERS,
        )
        catalog.register_view(identifier=("default", view_name), metadata_location="s3://warehouse/database/view/metadata.json")
        assert rest_mock.last_request.json()["name"] == view_name


def test_register_view_409_view(rest_mock: Mocker) -> None:
    rest_mock.head(
        f"{TEST_URI}v1/namespaces/default/tables/registered_view",
        status_code=404,
        request_headers=TEST_HEADERS,
    )
    rest_mock.post(
        f"{TEST_URI}v1/namespaces/default/register-view",
        json={
            "error": {
                "message": "View already exists: default.view in warehouse 8bcb0838-50fc-472d-9ddb-8feb89ef5f1e",
                "type": "AlreadyExistsException",
                "code": 409,
            }
        },
        status_code=409,
        request_headers=TEST_HEADERS,
    )

    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    with pytest.raises(ViewAlreadyExistsError) as e:
        catalog.register_view(
            identifier=("default", "registered_view"), metadata_location="s3://warehouse/database/view/metadata.json"
        )
    assert "View already exists" in str(e.value)


def test_register_view_409_table(rest_mock: Mocker) -> None:
    rest_mock.head(
        f"{TEST_URI}v1/namespaces/default/tables/registered_view",
        status_code=200,
        request_headers=TEST_HEADERS,
    )

    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    with pytest.raises(TableAlreadyExistsError) as e:
        catalog.register_view(
            identifier=("default", "registered_view"), metadata_location="s3://warehouse/database/view/metadata.json"
        )
    assert "Table default.registered_view already exists" in str(e.value)


def test_drop_view_invalid_namespace(rest_mock: Mocker) -> None:
    view = "view"
    with pytest.raises(NoSuchIdentifierError) as e:
        # Missing namespace
        RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).drop_view(view)

    assert f"Missing namespace or invalid identifier: {view}" in str(e.value)


def test_drop_view_404(rest_mock: Mocker) -> None:
    rest_mock.delete(
        f"{TEST_URI}v1/namespaces/some_namespace/views/does_not_exists",
        json={
            "error": {
                "message": "The given view does not exist",
                "type": "NoSuchViewException",
                "code": 404,
            }
        },
        status_code=404,
        request_headers=TEST_HEADERS,
    )

    with pytest.raises(NoSuchViewError) as e:
        RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).drop_view(("some_namespace", "does_not_exists"))
    assert "The given view does not exist" in str(e.value)


def test_drop_view_204(rest_mock: Mocker) -> None:
    rest_mock.delete(
        f"{TEST_URI}v1/namespaces/some_namespace/views/some_view",
        json={},
        status_code=204,
        request_headers=TEST_HEADERS,
    )
    RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).drop_view(("some_namespace", "some_view"))


def test_rename_view_204(rest_mock: Mocker) -> None:
    from_identifier = ("some_namespace", "old_view")
    to_identifier = ("some_namespace", "new_view")
    rest_mock.head(
        f"{TEST_URI}v1/namespaces/some_namespace",
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    rest_mock.post(
        f"{TEST_URI}v1/views/rename",
        json={
            "source": {"namespace": ["some_namespace"], "name": "old_view"},
            "destination": {"namespace": ["some_namespace"], "name": "new_view"},
        },
        status_code=204,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    catalog.rename_view(from_identifier, to_identifier)
    assert (
        rest_mock.last_request.text == """{"source": {"namespace": ["some_namespace"], "name": "old_view"}, """
        """"destination": {"namespace": ["some_namespace"], "name": "new_view"}}"""
    )


def test_rename_view_404(rest_mock: Mocker) -> None:
    from_identifier = ("some_namespace", "non_existent_view")
    to_identifier = ("some_namespace", "new_view")
    rest_mock.head(
        f"{TEST_URI}v1/namespaces/some_namespace",
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    rest_mock.post(
        f"{TEST_URI}v1/views/rename",
        json={
            "error": {
                "message": "View does not exist: some_namespace.non_existent_view",
                "type": "NoSuchViewException",
                "code": 404,
            }
        },
        status_code=404,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    with pytest.raises(NoSuchViewError) as exc_info:
        catalog.rename_view(from_identifier, to_identifier)
    assert "View does not exist: some_namespace.non_existent_view" in str(exc_info.value)


def test_rename_view_409(rest_mock: Mocker) -> None:
    from_identifier = ("some_namespace", "old_view")
    to_identifier = ("some_namespace", "existing_view")
    rest_mock.head(
        f"{TEST_URI}v1/namespaces/some_namespace",
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    rest_mock.post(
        f"{TEST_URI}v1/views/rename",
        json={
            "error": {
                "message": "View already exists: some_namespace.existing_view",
                "type": "ViewAlreadyExistsException",
                "code": 409,
            }
        },
        status_code=409,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    with pytest.raises(ViewAlreadyExistsError) as exc_info:
        catalog.rename_view(from_identifier, to_identifier)
    assert "View already exists: some_namespace.existing_view" in str(exc_info.value)


def test_rename_view_source_namespace_does_not_exist(rest_mock: Mocker) -> None:
    from_identifier = ("non_existent_namespace", "old_view")
    to_identifier = ("some_namespace", "new_view")

    rest_mock.head(
        f"{TEST_URI}v1/namespaces/non_existent_namespace",
        status_code=404,
        request_headers=TEST_HEADERS,
    )
    rest_mock.head(
        f"{TEST_URI}v1/namespaces/some_namespace",
        status_code=200,
        request_headers=TEST_HEADERS,
    )

    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    with pytest.raises(NoSuchNamespaceError) as exc_info:
        catalog.rename_view(from_identifier, to_identifier)
    assert "Source namespace does not exist: ('non_existent_namespace',)" in str(exc_info.value)


def test_rename_view_destination_namespace_does_not_exist(rest_mock: Mocker) -> None:
    from_identifier = ("some_namespace", "old_view")
    to_identifier = ("non_existent_namespace", "new_view")

    rest_mock.head(
        f"{TEST_URI}v1/namespaces/some_namespace",
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    rest_mock.head(
        f"{TEST_URI}v1/namespaces/non_existent_namespace",
        status_code=404,
        request_headers=TEST_HEADERS,
    )

    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    with pytest.raises(NoSuchNamespaceError) as exc_info:
        catalog.rename_view(from_identifier, to_identifier)
    assert "Destination namespace does not exist: ('non_existent_namespace',)" in str(exc_info.value)


@mock.patch("google.auth.transport.requests.Request")
@mock.patch("google.auth.load_credentials_from_file")
def test_rest_catalog_with_google_credentials_path(
    mock_load_creds: mock.MagicMock, mock_google_request: mock.MagicMock, rest_mock: Mocker
) -> None:
    mock_credentials = mock.MagicMock()
    mock_credentials.valid = False
    mock_credentials.token = "file_token"
    mock_load_creds.return_value = (mock_credentials, "test_project_file")

    # Given
    rest_mock.get(
        f"{TEST_URI}v1/config",
        json={"defaults": {}, "overrides": {}},
        status_code=200,
    )
    # Given
    catalog_properties = {
        "uri": TEST_URI,
        "auth": {
            "type": "google",
            "google": {
                "credentials_path": "/fake/path.json",
            },
        },
    }
    catalog = RestCatalog("rest", **catalog_properties)  # type: ignore
    assert catalog.uri == TEST_URI

    expected_auth_header = "Bearer file_token"
    assert rest_mock.last_request.headers["Authorization"] == expected_auth_header

    mock_load_creds.assert_called_with("/fake/path.json", scopes=None)
    mock_credentials.refresh.assert_called_once_with(mock_google_request.return_value)
    history = rest_mock.request_history
    assert len(history) == 1
    actual_headers = history[0].headers
    assert actual_headers["Authorization"] == expected_auth_header


def test_custom_namespace_separator(rest_mock: Mocker) -> None:
    custom_separator = "-"
    namespace_part1 = "some"
    namespace_part2 = "namespace"
    # The expected URL path segment should use the literal custom_separator
    expected_url_path_segment = f"{namespace_part1}{custom_separator}{namespace_part2}"

    rest_mock.get(
        f"{TEST_URI}v1/config",
        json={"defaults": {}, "overrides": {}},
        status_code=200,
    )
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/{expected_url_path_segment}",
        json={"namespace": [namespace_part1, namespace_part2], "properties": {"prop": "yes"}},
        status_code=200,
        request_headers=TEST_HEADERS,
    )

    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN, **{"namespace-separator": custom_separator})
    catalog.load_namespace_properties((namespace_part1, namespace_part2))

    assert rest_mock.last_request.url == f"{TEST_URI}v1/namespaces/{expected_url_path_segment}"


@pytest.mark.filterwarnings(
    "ignore:Deprecated in 0.8.0, will be removed in 1.0.0. "
    "Iceberg REST client is missing the OAuth2 server URI:DeprecationWarning"
)
def test_auth_header(rest_mock: Mocker) -> None:
    mock_request = rest_mock.post(
        f"{TEST_URI}v1/oauth/tokens",
        json={
            "access_token": TEST_TOKEN,
            "token_type": "Bearer",
            "expires_in": 86400,
            "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
            "scope": "openid offline",
            "refresh_token": "refresh_token",
        },
        status_code=200,
        request_headers={**OAUTH_TEST_HEADERS, "Custom": "Value"},
    )

    RestCatalog("rest", uri=TEST_URI, credential=TEST_CREDENTIALS, audience="", resource="", **{"header.Custom": "Value"})
    assert (
        mock_request.last_request.text
        == "grant_type=client_credentials&client_id=client&client_secret=secret_with%3Acolon&scope=catalog"
    )


def test_user_agent_header(rest_mock: Mocker, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("pyiceberg.catalog.rest.__version__", "0.11.0")
    for implementation, python_version, expected in [
        ("CPython", "3.11.4", "pyiceberg/0.11.0 (cpython 3.11.4)"),
        ("PyPy", "3.10.16", "pyiceberg/0.11.0 (pypy 3.10.16)"),
    ]:
        monkeypatch.setattr(platform, "python_implementation", lambda implementation=implementation: implementation)
        monkeypatch.setattr(platform, "python_version", lambda python_version=python_version: python_version)
        catalog = RestCatalog("rest", uri=TEST_URI, warehouse="s3://some-bucket")
        assert catalog._session.headers["User-Agent"] == expected


def test_client_version_header(rest_mock: Mocker) -> None:
    catalog = RestCatalog("rest", uri=TEST_URI, warehouse="s3://some-bucket")
    assert catalog._session.headers.get("X-Client-Version") == f"PyIceberg {pyiceberg.__version__}"
    assert rest_mock.last_request.headers["X-Client-Version"] == f"PyIceberg {pyiceberg.__version__}"


class TestRestCatalogClose:
    """Tests RestCatalog close functionality"""

    EXPECTED_ADAPTERS = 2
    EXPECTED_ADAPTERS_SIGV4 = 3

    def test_catalog_close(self, rest_mock: Mocker) -> None:
        rest_mock.get(
            f"{TEST_URI}v1/config",
            json={"defaults": {}, "overrides": {}},
            status_code=200,
        )

        catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
        catalog.close()
        # Verify session still exists after close the session pooled connections
        assert hasattr(catalog, "_session")
        assert len(catalog._session.adapters) == self.EXPECTED_ADAPTERS
        # Second close should not raise any exception
        catalog.close()

    def test_rest_catalog_metrics_reporter_from_config_and_close(self, rest_mock: Mocker) -> None:
        from pyiceberg.metrics import PY_METRICS_REPORTER_IMPL
        from tests.table.test_commit_metrics import _RecordingMetricsReporter

        reporter_impl = f"{_RecordingMetricsReporter.__module__}.{_RecordingMetricsReporter.__name__}"
        rest_mock.get(
            f"{TEST_URI}v1/config",
            json={"defaults": {PY_METRICS_REPORTER_IMPL: reporter_impl}, "overrides": {}},
            status_code=200,
        )

        with RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN) as catalog:
            reporter = catalog.metrics_reporter()
            assert isinstance(reporter, _RecordingMetricsReporter)
            assert not reporter.closed

        assert reporter.closed

    def test_rest_catalog_close_sigv4(self, rest_mock: Mocker) -> None:
        catalog = None
        rest_mock.get(
            f"{TEST_URI}v1/config",
            json={"defaults": {}, "overrides": {}},
            status_code=200,
        )

        catalog = RestCatalog("rest", **{"uri": TEST_URI, "token": TEST_TOKEN, "rest.sigv4-enabled": "true"})
        catalog.close()
        assert hasattr(catalog, "_session")
        assert len(catalog._session.adapters) == self.EXPECTED_ADAPTERS_SIGV4

    def test_rest_catalog_context_manager_with_exception(self, rest_mock: Mocker) -> None:
        """Test RestCatalog context manager properly closes with exceptions."""
        catalog = None
        rest_mock.get(
            f"{TEST_URI}v1/config",
            json={"defaults": {}, "overrides": {}},
            status_code=200,
        )

        try:
            with RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN) as cat:
                catalog = cat
                raise ValueError("Test exception")
        except ValueError:
            pass

        assert catalog is not None and hasattr(catalog, "_session")
        assert len(catalog._session.adapters) == self.EXPECTED_ADAPTERS

    def test_rest_catalog_context_manager_with_exception_sigv4(self, rest_mock: Mocker) -> None:
        """Test RestCatalog context manager properly closes with exceptions."""
        catalog = None
        rest_mock.get(
            f"{TEST_URI}v1/config",
            json={"defaults": {}, "overrides": {}},
            status_code=200,
        )

        try:
            with RestCatalog("rest", **{"uri": TEST_URI, "token": TEST_TOKEN, "rest.sigv4-enabled": "true"}) as cat:
                catalog = cat
                raise ValueError("Test exception")
        except ValueError:
            pass

        assert catalog is not None and hasattr(catalog, "_session")
        assert len(catalog._session.adapters) == self.EXPECTED_ADAPTERS_SIGV4

    def test_server_side_planning_disabled_by_default(self, rest_mock: Mocker) -> None:
        catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)

        assert catalog.supports_server_side_planning() is False

    def test_server_side_planning_enabled_by_property(self, rest_mock: Mocker) -> None:
        catalog = RestCatalog(
            "rest",
            uri=TEST_URI,
            token=TEST_TOKEN,
            **{"scan-planning-mode": ScanPlanningMode.SERVER.value},
        )

        assert catalog.supports_server_side_planning() is True

    def test_server_side_planning_disabled_when_endpoint_unsupported(self, requests_mock: Mocker) -> None:
        # config endpoint does not populate endpoint falling back to default
        requests_mock.get(
            f"{TEST_URI}v1/config",
            json={"defaults": {}, "overrides": {}},
            status_code=200,
        )
        catalog = RestCatalog(
            "rest",
            uri=TEST_URI,
            token=TEST_TOKEN,
            **{"scan-planning-mode": ScanPlanningMode.SERVER.value},
        )

        assert catalog.supports_server_side_planning() is False

    def test_server_side_planning_explicitly_disabled(self, rest_mock: Mocker) -> None:
        catalog = RestCatalog(
            "rest",
            uri=TEST_URI,
            token=TEST_TOKEN,
            **{"scan-planning-mode": ScanPlanningMode.CLIENT.value},
        )

        assert catalog.supports_server_side_planning() is False

    def test_server_side_planning_enabled_from_server_config(self, rest_mock: Mocker) -> None:
        rest_mock.get(
            f"{TEST_URI}v1/config",
            json={
                "defaults": {"scan-planning-mode": "server"},
                "overrides": {},
                "endpoints": ["POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan"],
            },
            status_code=200,
        )
        catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)

        assert catalog.supports_server_side_planning() is True

    def test_server_side_planning_enabled_by_table_config(self, rest_mock: Mocker) -> None:
        catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)

        assert catalog.supports_server_side_planning() is False
        assert catalog.supports_server_side_planning({"scan-planning-mode": ScanPlanningMode.SERVER.value}) is True

    def test_server_side_planning_table_config_overrides_catalog_property(self, rest_mock: Mocker) -> None:
        catalog = RestCatalog(
            "rest",
            uri=TEST_URI,
            token=TEST_TOKEN,
            **{"scan-planning-mode": ScanPlanningMode.SERVER.value},
        )

        assert catalog.supports_server_side_planning({"scan-planning-mode": ScanPlanningMode.CLIENT.value}) is False

    def test_server_side_planning_table_config_ignored_when_endpoint_unsupported(self, requests_mock: Mocker) -> None:
        requests_mock.get(
            f"{TEST_URI}v1/config",
            json={"defaults": {}, "overrides": {}},
            status_code=200,
        )
        catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)

        assert catalog.supports_server_side_planning({"scan-planning-mode": ScanPlanningMode.SERVER.value}) is False

    def test_server_side_planning_invalid_mode(self, rest_mock: Mocker) -> None:
        catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)

        with pytest.raises(ValueError, match="Invalid scan-planning-mode: remote"):
            catalog.supports_server_side_planning({"scan-planning-mode": "remote"})

    def test_server_side_planning_invalid_catalog_mode_falls_back_to_default(self, rest_mock: Mocker) -> None:
        catalog = RestCatalog(
            "rest",
            uri=TEST_URI,
            token=TEST_TOKEN,
            **{"scan-planning-mode": "servr"},
        )

        # Bad catalog config is ignored; default remains client-side planning.
        assert catalog.supports_server_side_planning() is False

    def test_server_side_planning_table_override_survives_invalid_catalog_mode(self, rest_mock: Mocker) -> None:
        catalog = RestCatalog(
            "rest",
            uri=TEST_URI,
            token=TEST_TOKEN,
            **{"scan-planning-mode": "servr"},
        )

        assert catalog.supports_server_side_planning({"scan-planning-mode": ScanPlanningMode.SERVER.value}) is True
        assert catalog.supports_server_side_planning({"scan-planning-mode": ScanPlanningMode.CLIENT.value}) is False

    def test_supported_endpoint(self, requests_mock: Mocker) -> None:
        requests_mock.get(
            f"{TEST_URI}v1/config",
            json={
                "defaults": {},
                "overrides": {},
                "endpoints": ["GET /v1/{prefix}/namespaces", "GET /v1/{prefix}/namespaces/{namespace}/tables"],
            },
            status_code=200,
        )
        catalog = RestCatalog("rest", uri=TEST_URI, token="token")

        # Should not raise since these endpoints are in the supported set
        catalog._check_endpoint(Capability.V1_LIST_NAMESPACES)
        catalog._check_endpoint(Capability.V1_LIST_TABLES)

    def test_unsupported_endpoint(self, requests_mock: Mocker) -> None:
        requests_mock.get(
            f"{TEST_URI}v1/config",
            json={
                "defaults": {},
                "overrides": {},
                "endpoints": ["GET /v1/{prefix}/namespaces"],
            },
            status_code=200,
        )
        catalog = RestCatalog("rest", uri=TEST_URI, token="token")

        with pytest.raises(NotImplementedError, match="Server does not support endpoint"):
            catalog._check_endpoint(Capability.V1_LIST_TABLES)

    def test_config_returns_invalid_endpoint(self, requests_mock: Mocker) -> None:
        requests_mock.get(
            f"{TEST_URI}v1/config",
            json={
                "defaults": {},
                "overrides": {},
                "endpoints": ["INVALID_ENDPOINT"],
            },
            status_code=200,
        )

        with pytest.raises(ValueError, match="Invalid endpoint"):
            RestCatalog("rest", uri=TEST_URI, token="token")

    def test_default_endpoints_used_when_none_returned(self, requests_mock: Mocker) -> None:
        requests_mock.get(
            f"{TEST_URI}v1/config",
            json={"defaults": {}, "overrides": {}},
            status_code=200,
        )
        catalog = RestCatalog("rest", uri=TEST_URI, token="token")

        # Should not raise for default endpoints
        for endpoint in DEFAULT_ENDPOINTS:
            catalog._check_endpoint(endpoint)

    def test_view_endpoints_not_included_by_default(self, requests_mock: Mocker) -> None:
        requests_mock.get(
            f"{TEST_URI}v1/config",
            json={"defaults": {}, "overrides": {}},
            status_code=200,
        )
        catalog = RestCatalog("rest", uri=TEST_URI, token="token")

        with pytest.raises(NotImplementedError, match="Server does not support endpoint"):
            catalog._check_endpoint(Capability.V1_LIST_VIEWS)

    def test_view_endpoints_enabled_with_config(self, requests_mock: Mocker) -> None:
        requests_mock.get(
            f"{TEST_URI}v1/config",
            json={"defaults": {}, "overrides": {}},
            status_code=200,
        )
        catalog = RestCatalog(
            "rest",
            uri=TEST_URI,
            token="token",
            **{"view-endpoints-supported": "true"},
        )

        # View endpoints should be supported when enabled
        catalog._check_endpoint(Capability.V1_LIST_VIEWS)
        catalog._check_endpoint(Capability.V1_DELETE_VIEW)
        catalog._check_endpoint(Capability.V1_RENAME_VIEW)


def test_table_uuid_check_on_commit(rest_mock: Mocker, example_table_metadata_v2: dict[str, Any]) -> None:
    """Test that UUID mismatch is detected on commit response (matches Java RESTTableOperations behavior)."""
    original_uuid = "9c12d441-03fe-4693-9a96-a0705ddf69c1"
    different_uuid = "550e8400-e29b-41d4-a716-446655440000"
    metadata_location = "s3://warehouse/database/table/metadata.json"

    rest_mock.get(
        f"{TEST_URI}v1/namespaces/namespace/tables/table_name",
        json={
            "metadata-location": metadata_location,
            "metadata": example_table_metadata_v2,
            "config": {},
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )

    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    table = catalog.load_table(("namespace", "table_name"))

    assert str(table.metadata.table_uuid) == original_uuid

    metadata_with_different_uuid = {**example_table_metadata_v2, "table-uuid": different_uuid}

    rest_mock.post(
        f"{TEST_URI}v1/namespaces/namespace/tables/table_name",
        json={
            "metadata-location": metadata_location,
            "metadata": metadata_with_different_uuid,
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )

    with pytest.raises(ValueError) as exc_info:
        table.update_schema().add_column("new_col", StringType()).commit()

    assert "Table UUID does not match" in str(exc_info.value)
    assert f"current={original_uuid}" in str(exc_info.value)
    assert f"refreshed={different_uuid}" in str(exc_info.value)


def test_table_refresh_updates_config(rest_mock: Mocker, example_table_metadata_v2: dict[str, Any]) -> None:
    metadata_location = "s3://warehouse/database/table/metadata.json"

    rest_mock.get(
        f"{TEST_URI}v1/namespaces/namespace/tables/table_name",
        json={
            "metadata-location": metadata_location,
            "metadata": example_table_metadata_v2,
            "config": {"original-key": "original-value"},
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )

    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    table = catalog.load_table(("namespace", "table_name"))
    assert table.config == {"original-key": "original-value"}

    rest_mock.get(
        f"{TEST_URI}v1/namespaces/namespace/tables/table_name",
        json={
            "metadata-location": metadata_location,
            "metadata": example_table_metadata_v2,
            "config": {"updated-key": "updated-value"},
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )

    table.refresh()
    assert table.config == {"updated-key": "updated-value"}


def test_table_uuid_check_on_refresh(rest_mock: Mocker, example_table_metadata_v2: dict[str, Any]) -> None:
    original_uuid = "9c12d441-03fe-4693-9a96-a0705ddf69c1"
    different_uuid = "550e8400-e29b-41d4-a716-446655440000"
    metadata_location = "s3://warehouse/database/table/metadata.json"

    rest_mock.get(
        f"{TEST_URI}v1/namespaces/namespace/tables/table_name",
        json={
            "metadata-location": metadata_location,
            "metadata": example_table_metadata_v2,
            "config": {},
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )

    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    table = catalog.load_table(("namespace", "table_name"))

    assert str(table.metadata.table_uuid) == original_uuid

    metadata_with_different_uuid = {**example_table_metadata_v2, "table-uuid": different_uuid}

    rest_mock.get(
        f"{TEST_URI}v1/namespaces/namespace/tables/table_name",
        json={
            "metadata-location": metadata_location,
            "metadata": metadata_with_different_uuid,
            "config": {},
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )

    with pytest.raises(ValueError) as exc_info:
        table.refresh()

    assert "Table UUID does not match" in str(exc_info.value)
    assert f"current={original_uuid}" in str(exc_info.value)
    assert f"refreshed={different_uuid}" in str(exc_info.value)


def test_endpoint_parsing_from_string_with_valid_http_method() -> None:
    test_cases = [
        ("GET /v1/resource", HttpMethod.GET, "/v1/resource"),
        ("HEAD /v1/resource", HttpMethod.HEAD, "/v1/resource"),
        ("POST /v1/resource", HttpMethod.POST, "/v1/resource"),
        ("DELETE /v1/resource", HttpMethod.DELETE, "/v1/resource"),
        ("PUT /v1/resource", HttpMethod.PUT, "/v1/resource"),
        ("CONNECT /v1/resource", HttpMethod.CONNECT, "/v1/resource"),
        ("OPTIONS /v1/resource", HttpMethod.OPTIONS, "/v1/resource"),
        ("TRACE /v1/resource", HttpMethod.TRACE, "/v1/resource"),
        ("PATCH /v1/resource", HttpMethod.PATCH, "/v1/resource"),
    ]

    for raw_string, http_method, path in test_cases:
        endpoint = Endpoint.from_string(raw_string)
        assert endpoint.http_method == http_method
        assert endpoint.path == path


def test_endpoint_parsing_from_string_with_invalid_http_method() -> None:
    with pytest.raises(ValueError, match="not a valid HttpMethod"):
        Endpoint.from_string("INVALID /v1/resource")


def test_resolve_storage_credentials_longest_prefix_wins() -> None:
    from pyiceberg.catalog.rest.scan_planning import StorageCredential

    credentials = [
        StorageCredential(prefix="s3://warehouse/", config={"s3.access-key-id": "short-prefix-key"}),
        StorageCredential(prefix="s3://warehouse/database/table", config={"s3.access-key-id": "long-prefix-key"}),
    ]
    result = RestCatalog._resolve_storage_credentials(credentials, "s3://warehouse/database/table/metadata/00001.json")
    assert result == {"s3.access-key-id": "long-prefix-key"}


def test_resolve_storage_credentials_no_match() -> None:
    from pyiceberg.catalog.rest.scan_planning import StorageCredential

    credentials = [
        StorageCredential(prefix="s3://other-bucket/", config={"s3.access-key-id": "no-match"}),
    ]
    result = RestCatalog._resolve_storage_credentials(credentials, "s3://warehouse/database/table/metadata/00001.json")
    assert result == {}


def test_resolve_storage_credentials_empty() -> None:
    assert RestCatalog._resolve_storage_credentials([], "s3://warehouse/foo") == {}
    assert RestCatalog._resolve_storage_credentials([], None) == {}


def test_load_table_with_storage_credentials(rest_mock: Mocker, example_table_metadata_with_snapshot_v1: dict[str, Any]) -> None:
    metadata_location = "s3://warehouse/database/table/metadata/00001.metadata.json"
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/fokko/tables/table",
        json={
            "metadata-location": metadata_location,
            "metadata": example_table_metadata_with_snapshot_v1,
            "config": {
                "s3.access-key-id": "from-config",
                "s3.secret-access-key": "from-config-secret",
            },
            "storage-credentials": [
                {
                    "prefix": "s3://warehouse/database/table",
                    "config": {
                        "s3.access-key-id": "vended-key",
                        "s3.secret-access-key": "vended-secret",
                        "s3.session-token": "vended-token",
                    },
                }
            ],
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    table = catalog.load_table(("fokko", "table"))

    # Storage credentials should override config values
    assert table.io.properties["s3.access-key-id"] == "vended-key"
    assert table.io.properties["s3.secret-access-key"] == "vended-secret"
    assert table.io.properties["s3.session-token"] == "vended-token"


def test_load_table_catalog_config_outranks_table_properties(
    rest_mock: Mocker, example_table_metadata_with_snapshot_v1: dict[str, Any]
) -> None:
    metadata_location = "s3://warehouse/database/table/metadata/00001.metadata.json"
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/fokko/tables/table",
        json={
            "metadata-location": metadata_location,
            "metadata": {
                **example_table_metadata_with_snapshot_v1,
                "properties": {PY_IO_IMPL: FSSPEC_FILE_IO, "s3.proxy-uri": "http://table-only-proxy"},
            },
            "config": {"s3.region": "from-config"},
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN, **{PY_IO_IMPL: ARROW_FILE_IO, "s3.region": "from-catalog"})
    table = catalog.load_table(("fokko", "table"))

    assert table.io.properties[PY_IO_IMPL] == ARROW_FILE_IO
    # Server config and a key the catalog leaves unset keep working.
    assert table.io.properties["s3.region"] == "from-config"
    assert table.io.properties["s3.proxy-uri"] == "http://table-only-proxy"


def test_load_table_remote_signing_disabled_in_catalog_config(
    rest_mock: Mocker, example_table_metadata_with_snapshot_v1: dict[str, Any]
) -> None:
    metadata_location = "s3://warehouse/database/table/metadata/00001.metadata.json"
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/fokko/tables/table",
        json={
            "metadata-location": metadata_location,
            "metadata": example_table_metadata_with_snapshot_v1,
            "config": {"s3.signer": "S3V4RestSigner", "s3.signer.uri": "http://signer"},
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN, **{"s3.remote-signing-enabled": "false"})
    table = catalog.load_table(("fokko", "table"))

    assert "s3.signer" not in table.io.properties


@pytest.mark.parametrize("catalog_properties", [{}, {"s3.remote-signing-enabled": "true"}])
def test_load_table_server_signer_kept_unless_disabled(
    rest_mock: Mocker, example_table_metadata_with_snapshot_v1: dict[str, Any], catalog_properties: dict[str, str]
) -> None:
    metadata_location = "s3://warehouse/database/table/metadata/00001.metadata.json"
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/fokko/tables/table",
        json={
            "metadata-location": metadata_location,
            "metadata": example_table_metadata_with_snapshot_v1,
            "config": {"s3.signer": "S3V4RestSigner", "s3.signer.uri": "http://signer"},
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN, **catalog_properties)
    table = catalog.load_table(("fokko", "table"))

    assert table.io.properties["s3.signer"] == "S3V4RestSigner"


def test_load_credentials_with_longest_prefix(rest_mock: Mocker) -> None:
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/fokko/tables/table/credentials",
        json={
            "storage-credentials": [
                {
                    "prefix": "s3://warehouse/database/",
                    "config": {"s3.access-key-id": "short-prefix-key"},
                },
                {
                    "prefix": "s3://warehouse/database/table",
                    "config": {
                        "s3.access-key-id": "long-prefix-key",
                        "s3.secret-access-key": "long-prefix-secret",
                    },
                },
            ],
        },
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)

    credentials = catalog.load_credentials(
        ("fokko", "table"),
        "s3://warehouse/database/table/data/file.parquet",
    )

    assert credentials == {"s3.access-key-id": "long-prefix-key", "s3.secret-access-key": "long-prefix-secret"}
    assert rest_mock.last_request.url == f"{TEST_URI}v1/namespaces/fokko/tables/table/credentials"


def test_load_credentials_referenced_by(rest_mock: Mocker) -> None:
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/fokko/tables/table/credentials",
        json={"storage-credentials": []},
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    cases: list[tuple[str, list[Identifier], str]] = [
        ("%1F", [("ns", "view")], "ns%1Fview"),
        (".", [("prod", "analytics", "quarterly_view"), ("ns", "inner_view")], "prod.analytics.quarterly_view,ns.inner_view"),
        ("%1F", [("ns", "view,name")], "ns%1Fview%2Cname"),
    ]
    for separator, referenced_by, expected in cases:
        catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN, **{"namespace-separator": separator})
        catalog.load_credentials(("fokko", "table"), "s3://warehouse/table", referenced_by=referenced_by)
        assert urlsplit(rest_mock.last_request.url).query == f"referenced-by={expected}"


def test_load_table_without_storage_credentials(
    rest_mock: Mocker, example_table_metadata_with_snapshot_v1_rest_json: dict[str, Any]
) -> None:
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/fokko/tables/table",
        json=example_table_metadata_with_snapshot_v1_rest_json,
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    actual = catalog.load_table(("fokko", "table"))
    expected = Table(
        identifier=("fokko", "table"),
        metadata_location=example_table_metadata_with_snapshot_v1_rest_json["metadata-location"],
        metadata=TableMetadataV1(**example_table_metadata_with_snapshot_v1_rest_json["metadata"]),
        io=load_file_io(),
        catalog=catalog,
    )
    assert actual.metadata.model_dump() == expected.metadata.model_dump()
    assert actual == expected


def test_load_responses_parse_labels(
    example_table_metadata_with_snapshot_v1_rest_json: dict[str, Any], example_view_metadata_rest_json: dict[str, Any]
) -> None:
    labels_json = {"object-labels": {"owner": "team-a"}, "fields": [{"field-id": 1, "labels": {"classification": "pii"}}]}
    expected = Labels(object_labels={"owner": "team-a"}, fields=[FieldLabel(field_id=1, labels={"classification": "pii"})])
    cases: list[tuple[type[TableResponse | ViewResponse], dict[str, Any]]] = [
        (TableResponse, example_table_metadata_with_snapshot_v1_rest_json),
        (ViewResponse, example_view_metadata_rest_json),
    ]
    # Like Java, a null or non-object value reads as empty labels.
    invalid_values: list[Any] = [None, "oops", [], 1, True]
    for response_type, payload in cases:
        assert response_type.model_validate({**payload, "labels": labels_json}).labels == expected
        assert response_type.model_validate(payload).labels == Labels()
        for invalid in invalid_values:
            assert response_type.model_validate({**payload, "labels": invalid}).labels == Labels()


def test_load_responses_with_null_config_and_storage_credentials(
    example_table_metadata_with_snapshot_v1_rest_json: dict[str, Any], example_view_metadata_rest_json: dict[str, Any]
) -> None:
    # Like Java, an explicit null config reads as an empty config
    table_response = TableResponse.model_validate(
        {**example_table_metadata_with_snapshot_v1_rest_json, "config": None, "storage-credentials": None}
    )
    assert table_response.config == {}
    assert table_response.storage_credentials == []

    view_response = ViewResponse.model_validate({**example_view_metadata_rest_json, "config": None})
    assert view_response.config == {}


def test_config_response_with_null_defaults_and_overrides() -> None:
    config_response = ConfigResponse.model_validate({"defaults": None, "overrides": None})
    assert config_response.defaults == {}
    assert config_response.overrides == {}


def test_catalog_with_null_config_defaults_and_overrides(rest_mock: Mocker) -> None:
    rest_mock.get(f"{TEST_URI}v1/config", json={"defaults": None, "overrides": None}, status_code=200)
    assert RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN).uri == TEST_URI


def test_table_labels_from_rest_responses(
    rest_mock: Mocker, example_table_metadata_with_snapshot_v1_rest_json: dict[str, Any], table_schema_simple: Schema
) -> None:
    response = {
        **example_table_metadata_with_snapshot_v1_rest_json,
        "labels": {"object-labels": {"owner": "team-a"}, "fields": [{"field-id": 1, "labels": {"classification": "pii"}}]},
    }
    rest_mock.get(f"{TEST_URI}v1/namespaces/fokko/tables/table", json=response, status_code=200, request_headers=TEST_HEADERS)
    rest_mock.post(f"{TEST_URI}v1/namespaces/fokko/tables", json=response, status_code=200, request_headers=TEST_HEADERS)
    rest_mock.post(f"{TEST_URI}v1/namespaces/fokko/register", json=response, status_code=200, request_headers=TEST_HEADERS)
    catalog = RestCatalog("rest", uri=TEST_URI, token=TEST_TOKEN)
    expected = Labels(object_labels={"owner": "team-a"}, fields=[FieldLabel(field_id=1, labels={"classification": "pii"})])

    table = catalog.load_table(("fokko", "table"))
    created = catalog.create_table(("fokko", "table"), schema=table_schema_simple)
    registered = catalog.register_table(("fokko", "table"), metadata_location="s3://warehouse/database/table/metadata.json")
    for actual in (table, created, registered):
        assert actual.labels == expected

    # A pickled table keeps its labels. Java does not serialize them, because BaseTable.labels is transient.
    assert pickle.loads(pickle.dumps(table)).labels == expected

    # Labels are not table state, so equality ignores them and refresh() keeps the labels from the first load.
    assert table == Table(
        identifier=("fokko", "table"),
        metadata_location=example_table_metadata_with_snapshot_v1_rest_json["metadata-location"],
        metadata=TableMetadataV1(**example_table_metadata_with_snapshot_v1_rest_json["metadata"]),
        io=load_file_io(),
        catalog=catalog,
    )
    rest_mock.get(
        f"{TEST_URI}v1/namespaces/fokko/tables/table",
        json={**example_table_metadata_with_snapshot_v1_rest_json, "labels": {"object-labels": {"owner": "team-b"}}},
        status_code=200,
        request_headers=TEST_HEADERS,
    )
    table.refresh()
    assert table.labels == expected
