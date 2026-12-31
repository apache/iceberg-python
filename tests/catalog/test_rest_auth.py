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

import base64
import json
import pickle
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
import requests
from pydantic import ValidationError
from requests_mock import Mocker

from pyiceberg.catalog.rest import (
    REST_CLIENT_CONNECTION_TIMEOUT_MS,
    REST_CLIENT_MAX_RETRIES,
    REST_CLIENT_RETRY_BACKOFF_FACTOR,
    REST_CLIENT_SOCKET_TIMEOUT_MS,
    RestCatalog,
    _RetryTimeoutHTTPAdapter,
    _user_agent,
)
from pyiceberg.catalog.rest.auth import (
    AuthManagerAdapter,
    BasicAuthManager,
    EntraAuthManager,
    GoogleAuthManager,
    LegacyOAuth2AuthManager,
    NoopAuthManager,
    OAuth2AuthManager,
    OAuth2TokenProvider,
)
from pyiceberg.exceptions import ForbiddenError, OAuthError, ServerError, ServiceUnavailableError
from tests.catalog.test_rest import _local_rest_server_503_then_200

TEST_URI = "https://iceberg-test-catalog/"
GOOGLE_CREDS_URI = "https://oauth2.googleapis.com/token"


@pytest.fixture
def rest_mock(requests_mock: Mocker) -> Mocker:
    requests_mock.get(
        TEST_URI,
        json={},
        status_code=200,
    )
    return requests_mock


@pytest.fixture
def google_mock(requests_mock: Mocker) -> Mocker:
    requests_mock.post(GOOGLE_CREDS_URI, json={"access_token": "aaaabbb"}, status_code=200)
    requests_mock.get(
        TEST_URI,
        json={},
        status_code=200,
    )
    return requests_mock


@pytest.fixture
def google_default_credentials(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    credentials_path = tmp_path / "credentials.json"
    credentials_path.write_text(
        json.dumps(
            {
                "type": "authorized_user",
                "client_id": "client",
                "client_secret": "secret",
                "refresh_token": "refresh",
                "token_uri": GOOGLE_CREDS_URI,
            }
        )
    )
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", str(credentials_path))


def test_noop_auth_header(rest_mock: Mocker) -> None:
    auth_manager = NoopAuthManager()
    session = requests.Session()
    session.auth = AuthManagerAdapter(auth_manager)

    session.get(TEST_URI)
    history = rest_mock.request_history
    assert len(history) == 1
    actual_headers = history[0].headers
    assert "Authorization" not in actual_headers


def test_basic_auth_header(rest_mock: Mocker) -> None:
    username = "testuser"
    password = "testpassword"
    expected_token = base64.b64encode(f"{username}:{password}".encode()).decode()
    expected_header = f"Basic {expected_token}"

    auth_manager = BasicAuthManager(username=username, password=password)
    session = requests.Session()
    session.auth = AuthManagerAdapter(auth_manager)

    session.get(TEST_URI)
    history = rest_mock.request_history
    assert len(history) == 1
    actual_headers = history[0].headers
    assert actual_headers["Authorization"] == expected_header


def test_legacy_oauth2_auth_header(rest_mock: Mocker) -> None:
    session = requests.Session()
    session.auth = AuthManagerAdapter(LegacyOAuth2AuthManager(session=session))
    session.get(TEST_URI)

    session.auth = AuthManagerAdapter(LegacyOAuth2AuthManager(session=session, initial_token="some_token"))
    session.get(TEST_URI)

    history = rest_mock.request_history
    assert len(history) == 2
    assert "Authorization" not in history[0].headers
    assert history[1].headers["Authorization"] == "Bearer some_token"


@patch("google.auth.transport.requests.Request")
@patch("google.auth.default")
def test_google_auth_manager_default_credentials(
    mock_google_auth_default: MagicMock, mock_google_request: MagicMock, rest_mock: Mocker
) -> None:
    """Test GoogleAuthManager with default application credentials."""
    mock_credentials = MagicMock()
    mock_credentials.valid = False
    mock_credentials.token = "test_token"
    mock_google_auth_default.return_value = (mock_credentials, "test_project")

    auth_manager = GoogleAuthManager()
    session = requests.Session()
    session.auth = AuthManagerAdapter(auth_manager)
    session.get(TEST_URI)

    mock_google_auth_default.assert_called_once_with(scopes=None)
    mock_credentials.refresh.assert_called_once_with(mock_google_request.return_value)
    history = rest_mock.request_history
    assert len(history) == 1
    actual_headers = history[0].headers
    assert actual_headers["Authorization"] == "Bearer test_token"


@patch("google.auth.transport.requests.Request")
@patch("google.auth.load_credentials_from_file")
def test_google_auth_manager_with_credentials_file(
    mock_load_creds: MagicMock, mock_google_request: MagicMock, rest_mock: Mocker
) -> None:
    """Test GoogleAuthManager with a credentials file path."""
    mock_credentials = MagicMock()
    mock_credentials.valid = False
    mock_credentials.token = "file_token"
    mock_load_creds.return_value = (mock_credentials, "test_project_file")

    auth_manager = GoogleAuthManager(credentials_path="/fake/path.json")
    session = requests.Session()
    session.auth = AuthManagerAdapter(auth_manager)
    session.get(TEST_URI)

    mock_load_creds.assert_called_once_with("/fake/path.json", scopes=None)
    mock_credentials.refresh.assert_called_once_with(mock_google_request.return_value)
    history = rest_mock.request_history
    assert len(history) == 1
    actual_headers = history[0].headers
    assert actual_headers["Authorization"] == "Bearer file_token"


@patch("google.auth.transport.requests.Request")
@patch("google.auth.load_credentials_from_file")
def test_google_auth_manager_with_credentials_file_and_scopes(
    mock_load_creds: MagicMock, mock_google_request: MagicMock, rest_mock: Mocker
) -> None:
    """Test GoogleAuthManager with a credentials file path and scopes."""
    mock_credentials = MagicMock()
    mock_credentials.valid = False
    mock_credentials.token = "scoped_token"
    mock_load_creds.return_value = (mock_credentials, "test_project_scoped")
    scopes = ["https://www.googleapis.com/auth/bigquery"]

    auth_manager = GoogleAuthManager(credentials_path="/fake/path.json", scopes=scopes)
    session = requests.Session()
    session.auth = AuthManagerAdapter(auth_manager)
    session.get(TEST_URI)

    mock_load_creds.assert_called_once_with("/fake/path.json", scopes=scopes)
    mock_credentials.refresh.assert_called_once_with(mock_google_request.return_value)
    history = rest_mock.request_history
    assert len(history) == 1
    actual_headers = history[0].headers
    assert actual_headers["Authorization"] == "Bearer scoped_token"


def test_google_auth_manager_reuses_valid_token(google_mock: Mocker, google_default_credentials: None) -> None:
    session = requests.Session()
    session.auth = AuthManagerAdapter(GoogleAuthManager())
    for _ in range(3):
        session.get(TEST_URI)

    history = google_mock.request_history
    assert [request.url for request in history].count(GOOGLE_CREDS_URI) == 1
    assert [request.headers["Authorization"] for request in history if request.url == TEST_URI] == ["Bearer aaaabbb"] * 3


def test_google_auth_manager_refreshes_expiring_token(google_mock: Mocker, google_default_credentials: None) -> None:
    # A token that expires within google-auth's refresh threshold is not valid
    google_mock.post(GOOGLE_CREDS_URI, json={"access_token": "aaaabbb", "expires_in": 60}, status_code=200)
    session = requests.Session()
    session.auth = AuthManagerAdapter(GoogleAuthManager())
    for _ in range(3):
        session.get(TEST_URI)

    assert [request.url for request in google_mock.request_history].count(GOOGLE_CREDS_URI) == 3


def test_google_auth_manager_import_error() -> None:
    """Test GoogleAuthManager raises ImportError if google-auth is not installed."""
    with (
        patch.dict("sys.modules", {"google.auth": None, "google.auth.transport.requests": None}),
        pytest.raises(ImportError, match=r"Google Auth libraries not found. Please install 'google-auth'."),
    ):
        GoogleAuthManager()


@patch("azure.identity.DefaultAzureCredential")
def test_entra_auth_manager_default_credential(mock_default_cred: MagicMock, rest_mock: Mocker) -> None:
    """Test EntraAuthManager with DefaultAzureCredential."""
    mock_credential_instance = MagicMock()
    mock_token = MagicMock()
    mock_token.token = "entra_default_token"
    mock_token.expires_on = 9999999999  # Far future timestamp
    mock_credential_instance.get_token.return_value = mock_token
    mock_default_cred.return_value = mock_credential_instance

    auth_manager = EntraAuthManager()
    session = requests.Session()
    session.auth = AuthManagerAdapter(auth_manager)
    session.get(TEST_URI)

    mock_default_cred.assert_called_once_with()
    mock_credential_instance.get_token.assert_called_once_with("https://storage.azure.com/.default")
    history = rest_mock.request_history
    assert len(history) == 1
    actual_headers = history[0].headers
    assert actual_headers["Authorization"] == "Bearer entra_default_token"


@patch("azure.identity.DefaultAzureCredential")
def test_entra_auth_manager_with_managed_identity_client_id(mock_default_cred: MagicMock, rest_mock: Mocker) -> None:
    """Test EntraAuthManager with managed_identity_client_id passed to DefaultAzureCredential."""
    mock_credential_instance = MagicMock()
    mock_token = MagicMock()
    mock_token.token = "entra_mi_token"
    mock_token.expires_on = 9999999999
    mock_credential_instance.get_token.return_value = mock_token
    mock_default_cred.return_value = mock_credential_instance

    auth_manager = EntraAuthManager(managed_identity_client_id="user-assigned-client-id")
    session = requests.Session()
    session.auth = AuthManagerAdapter(auth_manager)
    session.get(TEST_URI)

    mock_default_cred.assert_called_once_with(managed_identity_client_id="user-assigned-client-id")
    mock_credential_instance.get_token.assert_called_once_with("https://storage.azure.com/.default")
    history = rest_mock.request_history
    assert len(history) == 1
    actual_headers = history[0].headers
    assert actual_headers["Authorization"] == "Bearer entra_mi_token"


@patch("azure.identity.DefaultAzureCredential")
def test_entra_auth_manager_custom_scopes(mock_default_cred: MagicMock, rest_mock: Mocker) -> None:
    """Test EntraAuthManager with custom scopes."""
    mock_credential_instance = MagicMock()
    mock_token = MagicMock()
    mock_token.token = "entra_custom_scope_token"
    mock_token.expires_on = 9999999999
    mock_credential_instance.get_token.return_value = mock_token
    mock_default_cred.return_value = mock_credential_instance

    custom_scopes = ["https://datalake.azure.net/.default", "https://storage.azure.com/.default"]
    auth_manager = EntraAuthManager(scopes=custom_scopes)
    session = requests.Session()
    session.auth = AuthManagerAdapter(auth_manager)
    session.get(TEST_URI)

    mock_default_cred.assert_called_once_with()
    mock_credential_instance.get_token.assert_called_once_with(*custom_scopes)
    history = rest_mock.request_history
    assert len(history) == 1
    actual_headers = history[0].headers
    assert actual_headers["Authorization"] == "Bearer entra_custom_scope_token"


def test_entra_auth_manager_import_error() -> None:
    """Test EntraAuthManager raises ImportError if azure-identity is not installed."""
    with (
        patch.dict("sys.modules", {"azure.identity": None}),
        pytest.raises(ImportError, match="Azure Identity library not found"),
    ):
        EntraAuthManager()


@patch("azure.identity.DefaultAzureCredential")
def test_entra_auth_manager_token_failure(mock_default_cred: MagicMock, rest_mock: Mocker) -> None:
    """Test EntraAuthManager raises exception when token acquisition fails."""
    mock_credential_instance = MagicMock()
    mock_credential_instance.get_token.side_effect = Exception("Failed to acquire token")
    mock_default_cred.return_value = mock_credential_instance

    auth_manager = EntraAuthManager()
    session = requests.Session()
    session.auth = AuthManagerAdapter(auth_manager)

    with pytest.raises(Exception, match="Failed to acquire token"):
        session.get(TEST_URI)

    # Verify no requests were made with a blank/missing auth header
    history = rest_mock.request_history
    assert len(history) == 0


def test_oauth2_token_provider_uses_ssl_settings(requests_mock: Mocker) -> None:
    token_url = f"{TEST_URI}v1/oauth/tokens"
    requests_mock.post(token_url, json={"access_token": "token", "token_type": "Bearer", "expires_in": 3600})
    provider = OAuth2TokenProvider(
        client_id="client", client_secret="secret", token_url=token_url, verify="/ca.pem", cert=("/cert.pem", "/key.pem")
    )

    provider.get_token()

    assert requests_mock.last_request.verify == "/ca.pem"
    assert requests_mock.last_request.cert == ("/cert.pem", "/key.pem")


def test_rest_catalog_passes_ssl_settings_to_oauth2_token_request(rest_mock: Mocker) -> None:
    token_url = f"{TEST_URI}v1/oauth/tokens"
    rest_mock.get(f"{TEST_URI}v1/config", json={"defaults": {}, "overrides": {}})
    rest_mock.post(token_url, json={"access_token": "token", "token_type": "Bearer", "expires_in": 3600})
    catalog = RestCatalog(
        "rest",
        uri=TEST_URI,
        ssl={"cabundle": "/ca.pem", "client": {"cert": "/cert.pem", "key": "/key.pem"}},  # type: ignore[arg-type]
        auth={"type": "oauth2", "oauth2": {"client_id": "client", "client_secret": "secret", "token_url": token_url}},  # type: ignore[arg-type]
    )

    assert catalog._session.auth.auth_manager.auth_header() == "Bearer token"  # type: ignore[union-attr]

    assert rest_mock.last_request.verify == "/ca.pem"
    assert rest_mock.last_request.cert == ("/cert.pem", "/key.pem")


def test_oauth2_token_provider_pickle_round_trip(requests_mock: Mocker) -> None:
    token_url = f"{TEST_URI}v1/oauth/tokens"
    requests_mock.post(
        token_url,
        [
            {"json": {"access_token": "first", "token_type": "Bearer", "expires_in": 3600}},
            {"json": {"access_token": "second", "token_type": "Bearer", "expires_in": 3600}},
        ],
    )
    session = requests.Session()
    session.verify = "/ca.pem"
    session.cert = ("/cert.pem", "/key.pem")
    session.headers["User-Agent"] = _user_agent()
    adapter = _RetryTimeoutHTTPAdapter(timeout=15.0)
    session.mount("https://", adapter)

    provider = OAuth2TokenProvider(client_id="client", client_secret="secret", token_url=token_url, session=session)
    assert provider.get_token() == "first"

    unpickled = pickle.loads(pickle.dumps(provider))

    # The cached token is not carried over, since its expiry is relative to the original process' clock,
    # while the configured session (SSL, headers, adapter timeout) survives unpickling.
    assert unpickled.get_token() == "second"
    assert unpickled.client_id == "client"
    assert unpickled._session is not None
    assert isinstance(unpickled._session.adapters["https://"], _RetryTimeoutHTTPAdapter)
    assert unpickled._session.adapters["https://"]._timeout == 15.0
    assert requests_mock.last_request.verify == "/ca.pem"
    assert requests_mock.last_request.cert == ("/cert.pem", "/key.pem")
    assert requests_mock.last_request.headers["User-Agent"] == _user_agent()


def test_oauth2_auth_manager_uses_provided_session_and_closes(requests_mock: Mocker) -> None:
    token_url = f"{TEST_URI}v1/oauth/tokens"
    requests_mock.post(token_url, json={"access_token": "token", "token_type": "Bearer", "expires_in": 3600})
    session = requests.Session()
    session.verify = "/ca.pem"
    session.cert = ("/cert.pem", "/key.pem")
    session.headers["User-Agent"] = _user_agent()

    manager = OAuth2AuthManager(client_id="client", client_secret="secret", token_url=token_url, session=session)
    assert manager.auth_header() == "Bearer token"
    assert manager.token_provider._session is session
    assert requests_mock.last_request.verify == "/ca.pem"
    assert requests_mock.last_request.cert == ("/cert.pem", "/key.pem")
    assert requests_mock.last_request.headers["User-Agent"] == _user_agent()

    with patch.object(session, "close", wraps=session.close) as mock_close:
        manager.close()
        manager.close()
        assert mock_close.call_count == 2


def test_rest_catalog_oauth2_session_retries_matching_java() -> None:
    # Java's ExponentialHttpRequestRetryStrategy retries unkeyed POST on 429, or 503 with Retry-After.
    for status_code, retry_after in [(429, None), (503, "0")]:
        with _local_rest_server_503_then_200(
            token_failures=1, token_failure_status=status_code, token_retry_after=retry_after
        ) as server:
            uri = f"http://127.0.0.1:{server['port']}/"
            oauth2_config = {"client_id": "client", "client_secret": "secret", "token_url": f"{uri}oauth/tokens"}
            catalog = RestCatalog(
                "rest",
                **{
                    "uri": uri,
                    "auth": {"type": "oauth2", "oauth2": oauth2_config},  # type: ignore[arg-type]
                    REST_CLIENT_CONNECTION_TIMEOUT_MS: "5000",
                    REST_CLIENT_SOCKET_TIMEOUT_MS: "60000",
                    REST_CLIENT_MAX_RETRIES: "2",
                    REST_CLIENT_RETRY_BACKOFF_FACTOR: "0",
                },
            )
            try:
                # Caller's original config dict must not be mutated
                assert set(oauth2_config.keys()) == {"client_id", "client_secret", "token_url"}
                assert isinstance(catalog._auth_manager, OAuth2AuthManager)
                token_session = catalog._auth_manager.token_provider._session
                assert token_session is not None
                assert token_session.auth is None
                adapter = token_session.adapters["http://"]
                assert isinstance(adapter, _RetryTimeoutHTTPAdapter)
                assert adapter._timeout == 65.0
                assert adapter.max_retries.total == 2
                assert catalog._auth_manager.auth_header() == "Bearer retried_token"
            finally:
                catalog.close()

            # 2 calls during _fetch_config (failure then 200) + 1 call for the catalog session
            assert server["token_calls"] == 3
            assert server["user_agents"] == [_user_agent()] * 3


def test_rest_catalog_oauth2_does_not_retry_non_retryable_post_statuses() -> None:
    # Unkeyed POST must not retry on bare 503 (without Retry-After) or 500, matching Java.
    for status_code, expected_error in ((500, ServerError), (503, ServiceUnavailableError)):
        with _local_rest_server_503_then_200(token_failures=1, token_failure_status=status_code) as server:
            uri = f"http://127.0.0.1:{server['port']}/"
            oauth2_config = {"client_id": "client", "client_secret": "secret", "token_url": f"{uri}oauth/tokens"}
            with pytest.raises(expected_error):
                RestCatalog(
                    "rest",
                    **{
                        "uri": uri,
                        "auth": {"type": "oauth2", "oauth2": oauth2_config},  # type: ignore[arg-type]
                        REST_CLIENT_MAX_RETRIES: "2",
                        REST_CLIENT_RETRY_BACKOFF_FACTOR: "0",
                    },
                )
            assert server["token_calls"] == 1


def test_oauth2_token_provider_validates_token_response(requests_mock: Mocker) -> None:
    token_url = f"{TEST_URI}v1/oauth/tokens"

    for token_type in ("Bearer", "bearer", "BEARER", "N_A", "n_a"):
        requests_mock.post(token_url, json={"access_token": "tok", "token_type": token_type, "expires_in": 3600})
        provider = OAuth2TokenProvider(client_id="client", client_secret="secret", token_url=token_url)
        assert provider.get_token() == "tok"

    # Client-configured expires_in is used when omitted or null, while expires_in=0 is honored as-is.
    for body in (
        {"access_token": "tok", "token_type": "Bearer"},
        {"access_token": "tok", "token_type": "Bearer", "expires_in": None},
    ):
        requests_mock.post(token_url, json=body)
        provider = OAuth2TokenProvider(client_id="client", client_secret="secret", token_url=token_url, expires_in=120)
        assert provider.get_token() == "tok"

    requests_mock.post(
        token_url,
        [
            {"json": {"access_token": "first", "token_type": "Bearer", "expires_in": 0}},
            {"json": {"access_token": "second", "token_type": "Bearer", "expires_in": 3600}},
        ],
    )
    provider = OAuth2TokenProvider(
        client_id="client", client_secret="secret", token_url=token_url, expires_in=3600, refresh_margin=0
    )
    assert provider.get_token() == "first"
    assert provider.get_token() == "second"

    for bad_token_type in ("mac", "Basic", ""):
        requests_mock.post(token_url, json={"access_token": "tok", "token_type": bad_token_type, "expires_in": 3600})
        provider = OAuth2TokenProvider(client_id="client", client_secret="secret", token_url=token_url)
        with pytest.raises(ValueError, match="Unsupported token type"):
            provider.get_token()

    for bad_body in (
        {"token_type": "Bearer", "expires_in": 3600},
        {"access_token": "tok", "expires_in": 3600},
    ):
        requests_mock.post(token_url, json=bad_body)
        provider = OAuth2TokenProvider(client_id="client", client_secret="secret", token_url=token_url)
        with pytest.raises(ValidationError):
            provider.get_token()

    requests_mock.post(token_url, text="not-json")
    provider = OAuth2TokenProvider(client_id="client", client_secret="secret", token_url=token_url)
    with pytest.raises(ValidationError):
        provider.get_token()


def test_oauth2_token_provider_maps_error_responses(requests_mock: Mocker) -> None:
    token_url = f"{TEST_URI}v1/oauth/tokens"

    for status_code, body, expected_error, expected_match in (
        (
            400,
            json.dumps({"error": "invalid_scope", "error_description": "Unknown scope", "error_uri": "https://example.com/help"}),
            OAuthError,
            r"invalid_scope: Unknown scope \(https://example.com/help\)",
        ),
        (
            401,
            json.dumps({"error": "invalid_client", "error_description": "Bad credentials"}),
            OAuthError,
            "invalid_client: Bad credentials",
        ),
        (401, "", OAuthError, "OAuthError: RestError: Unauthorized"),
        (
            403,
            json.dumps({"error": "unauthorized_client", "error_description": "Client not allowed"}),
            ForbiddenError,
            r"^unauthorized_client: Client not allowed$",
        ),
        (403, "", ForbiddenError, "ForbiddenError: RestError: Forbidden"),
        (
            500,
            json.dumps({"error": "server_error", "error_description": "Token backend failure"}),
            ServerError,
            r"^server_error: Token backend failure$",
        ),
        (500, "", ServerError, "ServerError: RestError: Internal Server Error"),
        (
            503,
            json.dumps({"error": "invalid_scope", "error_description": "Scope unavailable"}),
            ServiceUnavailableError,
            r"^invalid_scope: Scope unavailable$",
        ),
        (503, "", ServiceUnavailableError, "ServiceUnavailableError: RestError: Service Unavailable"),
    ):
        requests_mock.post(token_url, text=body, status_code=status_code)
        provider = OAuth2TokenProvider(client_id="client", client_secret="secret", token_url=token_url)
        with pytest.raises(expected_error, match=expected_match):
            provider.get_token()


def test_legacy_oauth2_accepts_non_bearer_token_type(requests_mock: Mocker) -> None:
    token_url = f"{TEST_URI}v1/oauth/tokens"
    requests_mock.post(token_url, json={"access_token": "legacy_tok", "token_type": "mac"})
    session = requests.Session()
    manager = LegacyOAuth2AuthManager(session=session, auth_url=token_url, credential="client:secret")
    assert manager.auth_header() == "Bearer legacy_tok"


class _AuthHeaderOnlyManager:
    """Custom auth manager implementing only auth_header() without subclassing AuthManager."""

    def auth_header(self) -> str:
        return "Bearer custom-token"


def test_rest_catalog_with_custom_auth_manager_without_close(rest_mock: Mocker) -> None:
    rest_mock.get(f"{TEST_URI}v1/config", json={"defaults": {}, "overrides": {}})
    catalog = RestCatalog(
        "rest",
        uri=TEST_URI,
        auth={
            "type": "custom",
            "impl": f"{__name__}._AuthHeaderOnlyManager",
            "custom": {},
        },  # type: ignore[arg-type]
    )

    assert rest_mock.last_request.headers["Authorization"] == "Bearer custom-token"
    catalog.close()
