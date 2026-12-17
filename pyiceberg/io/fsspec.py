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
"""FileIO implementation for reading and writing table files that uses fsspec compatible filesystems."""

import abc
import errno
import json
import logging
import os
import threading
from collections.abc import Callable
from functools import lru_cache, partial
from types import TracebackType
from typing import (
    TYPE_CHECKING,
    Any,
)
from urllib.parse import ParseResult, urlparse

import requests
from fsspec import AbstractFileSystem
from fsspec.implementations.local import LocalFileSystem
from requests import HTTPError
from typing_extensions import override

from pyiceberg.catalog import TOKEN, URI
from pyiceberg.catalog.rest import RemoteSigningConfig, _user_agent
from pyiceberg.catalog.rest.auth import AUTH_MANAGER
from pyiceberg.exceptions import SignError
from pyiceberg.io import (
    ADLS_ACCOUNT_HOST,
    ADLS_ACCOUNT_KEY,
    ADLS_ACCOUNT_NAME,
    ADLS_ANON,
    ADLS_CLIENT_ID,
    ADLS_CLIENT_SECRET,
    ADLS_CONNECTION_STRING,
    ADLS_CREDENTIAL,
    ADLS_SAS_TOKEN,
    ADLS_SHARED_KEY_ACCOUNT_KEY,
    ADLS_SHARED_KEY_ACCOUNT_NAME,
    ADLS_TENANT_ID,
    ADLS_TOKEN,
    AWS_ACCESS_KEY_ID,
    AWS_PROFILE_NAME,
    AWS_REGION,
    AWS_SECRET_ACCESS_KEY,
    AWS_SESSION_TOKEN,
    GCS_ACCESS,
    GCS_CACHE_TIMEOUT,
    GCS_CONSISTENCY,
    GCS_DEFAULT_LOCATION,
    GCS_PROJECT_ID,
    GCS_REQUESTER_PAYS,
    GCS_SERVICE_HOST,
    GCS_SESSION_KWARGS,
    GCS_TOKEN,
    GCS_TOKEN_EXPIRES_AT_MS,
    GCS_VERSION_AWARE,
    HF_ENDPOINT,
    HF_TOKEN,
    REMOTE_SIGNING_CONFIG,
    REMOTE_SIGNING_ENDPOINT,
    S3_ACCESS_KEY_ID,
    S3_ANONYMOUS,
    S3_CONNECT_TIMEOUT,
    S3_ENDPOINT,
    S3_FORCE_VIRTUAL_ADDRESSING,
    S3_PROFILE_NAME,
    S3_PROXY_URI,
    S3_REGION,
    S3_REQUEST_TIMEOUT,
    S3_SECRET_ACCESS_KEY,
    S3_SERVER_SIDE_ENCRYPTION,
    S3_SESSION_TOKEN,
    S3_SIGNER,
    S3_SIGNER_ENDPOINT,
    S3_SIGNER_ENDPOINT_DEFAULT,
    S3_SIGNER_URI,
    S3_SSE_KMS_KEY_ID,
    SIGNER_ENDPOINT,
    SIGNER_URI,
    FileIO,
    InputFile,
    InputStream,
    OutputFile,
    OutputStream,
    _is_local_path,
    _resolve_s3_properties,
)
from pyiceberg.typedef import Properties
from pyiceberg.types import strtobool
from pyiceberg.utils.datetime import millis_to_datetime
from pyiceberg.utils.deprecated import deprecation_message
from pyiceberg.utils.properties import get_first_property_value, get_header_properties, property_as_bool

logger = logging.getLogger(__name__)

if TYPE_CHECKING:
    from botocore.awsrequest import AWSRequest


class S3RequestSigner(abc.ABC):
    """Abstract base class for S3 request signers."""

    properties: Properties

    def __init__(self, properties: Properties) -> None:
        self.properties = properties

    @abc.abstractmethod
    def __call__(self, request: "AWSRequest", **_: Any) -> None:
        pass


class S3V4RestSigner(S3RequestSigner):
    """An S3 request signer that uses an external REST signing service to sign requests."""

    _session: requests.Session
    _signer_url: str
    _remote_signing_config: RemoteSigningConfig

    def __init__(self, properties: Properties) -> None:
        super().__init__(properties)
        self._session = requests.Session()

        base_uri = self._deprecated_signer_property(
            (S3_SIGNER_URI, SIGNER_URI), "Remove it, so that the signer uses the catalog URI."
        )
        if base_uri is None:
            base_uri = self.properties.get(URI)
        if base_uri is None:
            raise ValueError(f"S3 signer service URI is required. Set {URI}.")

        endpoint = self._deprecated_signer_property(
            (S3_SIGNER_ENDPOINT, SIGNER_ENDPOINT), "Remove it, so that the signer uses the signing endpoint of the table."
        )
        if endpoint is None:
            endpoint = self.properties.get(REMOTE_SIGNING_ENDPOINT)
        if endpoint is None:
            deprecation_message(
                deprecated_in="0.13.0",
                removed_in="0.14.0",
                help_message=(
                    f"The S3 signer endpoint is not set, so the signer uses the deprecated default {S3_SIGNER_ENDPOINT_DEFAULT}."
                ),
            )
            endpoint = S3_SIGNER_ENDPOINT_DEFAULT

        self._signer_url = _resolve_endpoint(base_uri, endpoint)

        config = self.properties.get(REMOTE_SIGNING_CONFIG)
        self._remote_signing_config = RemoteSigningConfig.model_validate_json(config) if config else RemoteSigningConfig()

    def _deprecated_signer_property(self, keys: tuple[str, ...], help_message: str) -> str | None:
        """Return the first deprecated signer property that is set."""
        for key in keys:
            if key in self.properties:
                deprecation_message(
                    deprecated_in="0.13.0",
                    removed_in="0.14.0",
                    help_message=f"The property {key} is deprecated. {help_message}",
                )
                return self.properties[key]
        return None

    def __call__(self, request: "AWSRequest", operation_name: str | None = None, **_: Any) -> None:
        signer_headers: dict[str, str] = {}

        auth_header: str | None = None
        if auth_manager := self.properties.get(AUTH_MANAGER):
            auth_header = auth_manager.auth_header()
        elif token := self.properties.get(TOKEN):
            auth_header = f"Bearer {token}"

        if auth_header:
            signer_headers["Authorization"] = auth_header

        signer_headers.update(get_header_properties(self.properties))
        signer_headers["User-Agent"] = _user_agent()
        # The headers from the catalog take precedence, as in the Java implementation.
        signer_headers.update({key: ", ".join(values) for key, values in self._remote_signing_config.headers.items()})

        signer_body = {
            "method": request.method,
            "region": request.context["client_region"],
            "uri": request.url,
            "headers": {key: [val] for key, val in request.headers.items()},
            "provider": "s3",
        }
        if self._remote_signing_config.properties:
            signer_body["properties"] = self._remote_signing_config.properties
        # The signing service needs the DeleteObjects body to authorize the keys being deleted
        if operation_name == "DeleteObjects":
            signer_body["body"] = request.body.decode("utf-8")

        response = self._session.post(self._signer_url, headers=signer_headers, json=signer_body)
        try:
            response.raise_for_status()
            response_json = response.json()
        except HTTPError as e:
            raise SignError(f"Failed to sign request {response.status_code}: {signer_body}") from e

        for key, value in response_json["headers"].items():
            # Replace instead of append, so a header the request already has is not sent twice
            del request.headers[key]
            request.headers.add_header(key, ", ".join(value))

        request.url = response_json["uri"]


def _resolve_endpoint(base_uri: str, endpoint: str) -> str:
    """Resolve an endpoint that is either an absolute URI or a path relative to the base URI."""
    endpoint = endpoint.strip()
    if endpoint.startswith(("http://", "https://")):
        return endpoint
    return f"{base_uri.rstrip('/')}/{endpoint.lstrip('/')}"


SIGNERS: dict[str, type[S3RequestSigner]] = {"S3V4RestSigner": S3V4RestSigner}


def _file(_: Properties) -> LocalFileSystem:
    return LocalFileSystem(auto_mkdir=True)


def _s3(properties: Properties) -> AbstractFileSystem:
    from s3fs import S3FileSystem

    client_kwargs = {
        "endpoint_url": properties.get(S3_ENDPOINT),
        "aws_access_key_id": get_first_property_value(properties, S3_ACCESS_KEY_ID, AWS_ACCESS_KEY_ID),
        "aws_secret_access_key": get_first_property_value(properties, S3_SECRET_ACCESS_KEY, AWS_SECRET_ACCESS_KEY),
        "aws_session_token": get_first_property_value(properties, S3_SESSION_TOKEN, AWS_SESSION_TOKEN),
        "region_name": get_first_property_value(properties, S3_REGION, AWS_REGION),
    }
    config_kwargs = {}
    s3_additional_kwargs = {}
    register_events: dict[str, Callable[[AWSRequest], None]] = {}

    if signer := properties.get(S3_SIGNER):
        logger.info("Loading signer %s", signer)
        if signer_cls := SIGNERS.get(signer):
            signer = signer_cls(properties)
            register_events["before-sign.s3"] = signer

            # Disable the AWS Signer
            from botocore import UNSIGNED

            config_kwargs["signature_version"] = UNSIGNED
        else:
            raise ValueError(f"Signer not available: {signer}")

    if proxy_uri := properties.get(S3_PROXY_URI):
        config_kwargs["proxies"] = {"http": proxy_uri, "https": proxy_uri}

    if connect_timeout := properties.get(S3_CONNECT_TIMEOUT):
        config_kwargs["connect_timeout"] = float(connect_timeout)

    if request_timeout := properties.get(S3_REQUEST_TIMEOUT):
        config_kwargs["read_timeout"] = float(request_timeout)

    if property_as_bool(properties, S3_FORCE_VIRTUAL_ADDRESSING, False):
        config_kwargs["s3"] = {"addressing_style": "virtual"}

    if s3_anonymous := properties.get(S3_ANONYMOUS):
        anon = strtobool(s3_anonymous)
    else:
        anon = False

    if server_side_encryption := properties.get(S3_SERVER_SIDE_ENCRYPTION):
        s3_additional_kwargs["ServerSideEncryption"] = server_side_encryption

    if sse_kms_key_id := properties.get(S3_SSE_KMS_KEY_ID):
        s3_additional_kwargs["SSEKMSKeyId"] = sse_kms_key_id

    s3_fs_kwargs = {
        "anon": anon,
        "client_kwargs": client_kwargs,
        "config_kwargs": config_kwargs,
    }

    session_kwargs: dict[str, Any] = {}
    if profile_name := get_first_property_value(properties, S3_PROFILE_NAME, AWS_PROFILE_NAME):
        s3_fs_kwargs["profile"] = profile_name
        session_kwargs["profile"] = profile_name

    if s3_additional_kwargs:
        s3_fs_kwargs["s3_additional_kwargs"] = s3_additional_kwargs

    if register_events:
        from aiobotocore.session import AioSession

        # Register the signer on a session that only this filesystem uses. s3fs caches and shares
        # the client between threads, and unregistering the signer on a shared client leaves a
        # window in which a request is sent unsigned.
        session = AioSession(**session_kwargs)
        event_emitter = session.get_component("event_emitter")
        for event_name, event_function in register_events.items():
            event_emitter.register_last(event_name, event_function, unique_id=1925)
        s3_fs_kwargs["session"] = session

    return S3FileSystem(**s3_fs_kwargs)


def _gs(properties: Properties, *, refresh_managed: bool = False) -> AbstractFileSystem:
    # https://gcsfs.readthedocs.io/en/latest/api.html#gcsfs.core.GCSFileSystem
    from gcsfs import GCSFileSystem
    from google.oauth2.credentials import Credentials

    token = properties.get(GCS_TOKEN)
    if (
        isinstance(token, str)
        and token
        and (expires_at := properties.get(GCS_TOKEN_EXPIRES_AT_MS))
        and token not in {"anon", "cloud", "cache", "google_default", "browser"}
        and not os.path.isfile(token)
    ):
        # FileIO renews provider-managed tokens; an SDK expiry would trigger OAuth refresh instead.
        expiry = None if refresh_managed else millis_to_datetime(int(expires_at))
        token = Credentials(token=token, expiry=expiry)

    return GCSFileSystem(
        project=properties.get(GCS_PROJECT_ID),
        access=properties.get(GCS_ACCESS, "full_control"),
        token=token,
        consistency=properties.get(GCS_CONSISTENCY, "none"),
        cache_timeout=properties.get(GCS_CACHE_TIMEOUT),
        requester_pays=property_as_bool(properties, GCS_REQUESTER_PAYS, False),
        session_kwargs=json.loads(properties.get(GCS_SESSION_KWARGS, "{}")),
        endpoint_url=properties.get(GCS_SERVICE_HOST),
        default_location=properties.get(GCS_DEFAULT_LOCATION),
        version_aware=property_as_bool(properties, GCS_VERSION_AWARE, False),
    )


def _adls(properties: Properties, hostname: str | None = None) -> AbstractFileSystem:
    # https://fsspec.github.io/adlfs/api/

    from adlfs import AzureBlobFileSystem
    from azure.core.credentials import AccessToken
    from azure.core.credentials_async import AsyncTokenCredential

    account_name = get_first_property_value(properties, ADLS_ACCOUNT_NAME, ADLS_SHARED_KEY_ACCOUNT_NAME)
    sas_token = properties.get(ADLS_SAS_TOKEN)

    for key, per_account_sas_token in {
        key.replace(f"{ADLS_SAS_TOKEN}.", ""): value for key, value in properties.items() if key.startswith(f"{ADLS_SAS_TOKEN}.")
    }.items():
        if account_name is None:
            account_name = key.split(".")[0]
        if sas_token is None:
            sas_token = per_account_sas_token

    # Fallback: extract account_name from URI hostname (e.g. "account.dfs.core.windows.net" -> "account")
    if hostname and account_name is None:
        account_name = hostname.split(".")[0]

    class StaticTokenCredential(AsyncTokenCredential):
        _DEFAULT_EXPIRY_SECONDS = 3600

        def __init__(self, token_string: str) -> None:
            self._token = token_string

        async def get_token(self, *scopes: str, **kwargs: Any) -> AccessToken:
            import time

            # Set expiration 1 hour from now
            expires_on = int(time.time()) + self._DEFAULT_EXPIRY_SECONDS
            return AccessToken(self._token, expires_on)

        async def close(self) -> None:
            pass

        async def __aexit__(
            self,
            exc_type: type[BaseException] | None = None,
            exc_value: BaseException | None = None,
            traceback: TracebackType | None = None,
        ) -> None:
            pass

    if token := properties.get(ADLS_TOKEN):
        credential = StaticTokenCredential(token)
    else:
        credential = properties.get(ADLS_CREDENTIAL)  # type: ignore

    # adlfs resolves DefaultAzureCredential only when anon is False, and treats any other
    # non-None value as truthy, so a string from the config has to be parsed first.
    adls_anon: bool | None = None
    if properties.get(ADLS_ANON) not in (None, ""):
        adls_anon = property_as_bool(properties, ADLS_ANON, False)

    return AzureBlobFileSystem(
        connection_string=properties.get(ADLS_CONNECTION_STRING),
        credential=credential,
        account_name=account_name,
        account_key=get_first_property_value(properties, ADLS_ACCOUNT_KEY, ADLS_SHARED_KEY_ACCOUNT_KEY),
        sas_token=sas_token,
        tenant_id=properties.get(ADLS_TENANT_ID),
        client_id=properties.get(ADLS_CLIENT_ID),
        client_secret=properties.get(ADLS_CLIENT_SECRET),
        account_host=properties.get(ADLS_ACCOUNT_HOST),
        anon=adls_anon,
    )


def _hf(properties: Properties) -> AbstractFileSystem:
    from huggingface_hub import HfFileSystem

    return HfFileSystem(
        endpoint=properties.get(HF_ENDPOINT),
        token=properties.get(HF_TOKEN),
    )


SCHEME_TO_FS: dict[str, Callable[..., AbstractFileSystem]] = {
    "": _file,
    "file": _file,
    "s3": _s3,
    "s3a": _s3,
    "s3n": _s3,
    "abfs": _adls,
    "abfss": _adls,
    "wasb": _adls,
    "wasbs": _adls,
    "gs": _gs,
    "gcs": _gs,
    "hf": _hf,
}

_ADLS_SCHEMES = frozenset({"abfs", "abfss", "wasb", "wasbs"})


class FsspecInputFile(InputFile):
    """An input file implementation for the FsspecFileIO.

    Args:
        location (str): A URI to a file location.
        fs (AbstractFileSystem): An fsspec filesystem instance.
    """

    def __init__(self, location: str, fs: AbstractFileSystem, fs_resolver: Callable[[], AbstractFileSystem] | None = None):
        self._fs = fs
        self._fs_resolver = fs_resolver
        super().__init__(location=location)

    @override
    def __len__(self) -> int:
        """Return the total length of the file, in bytes."""
        object_info = self._current_filesystem().info(self.location)
        if "Size" in object_info:
            return object_info["Size"]
        elif "size" in object_info:
            return object_info["size"]
        raise RuntimeError(f"Cannot retrieve object info: {self.location}")

    @override
    def exists(self) -> bool:
        """Check whether the location exists."""
        return self._current_filesystem().lexists(self.location)

    @override
    def open(self, seekable: bool = True) -> InputStream:
        """Create an input stream for reading the contents of the file.

        Args:
            seekable: If the stream should support seek, or if it is consumed sequential.

        Returns:
            OpenFile: An fsspec compliant file-like object.

        Raises:
            FileNotFoundError: If the file does not exist.
        """
        try:
            return self._current_filesystem().open(self.location, "rb")
        except FileNotFoundError as e:
            # To have a consistent error handling experience, make sure exception contains missing file location.
            raise e if e.filename else FileNotFoundError(errno.ENOENT, os.strerror(errno.ENOENT), self.location) from e

    def _current_filesystem(self) -> AbstractFileSystem:
        return self._fs_resolver() if self._fs_resolver is not None else self._fs


class FsspecOutputFile(OutputFile):
    """An output file implementation for the FsspecFileIO.

    Args:
        location (str): A URI to a file location.
        fs (AbstractFileSystem): An fsspec filesystem instance.
    """

    def __init__(self, location: str, fs: AbstractFileSystem, fs_resolver: Callable[[], AbstractFileSystem] | None = None):
        self._fs = fs
        self._fs_resolver = fs_resolver
        super().__init__(location=location)

    @override
    def __len__(self) -> int:
        """Return the total length of the file, in bytes."""
        object_info = self._current_filesystem().info(self.location)
        if "Size" in object_info:
            return object_info["Size"]
        elif "size" in object_info:
            return object_info["size"]
        raise RuntimeError(f"Cannot retrieve object info: {self.location}")

    @override
    def exists(self) -> bool:
        """Check whether the location exists."""
        return self._current_filesystem().lexists(self.location)

    @override
    def create(self, overwrite: bool = False) -> OutputStream:
        """Create an output stream for reading the contents of the file.

        Args:
            overwrite (bool): Whether to overwrite the file if it already exists.

        Returns:
            OpenFile: An fsspec compliant file-like object.

        Raises:
            FileExistsError: If the file already exists at the location and overwrite is set to False.

        Note:
            If overwrite is set to False, a check is first performed to verify that the file does not exist.
            This is not thread-safe and a possibility does exist that the file can be created by a concurrent
            process after the existence check yet before the output stream is created. In such a case, the default
            behavior will truncate the contents of the existing file when opening the output stream.
        """
        if not overwrite and self.exists():
            raise FileExistsError(f"Cannot create file, file already exists: {self.location}")
        return self._current_filesystem().open(self.location, "wb")

    def _current_filesystem(self) -> AbstractFileSystem:
        return self._fs_resolver() if self._fs_resolver is not None else self._fs

    @override
    def to_input_file(self) -> FsspecInputFile:
        """Return a new FsspecInputFile for the location at `self.location`."""
        return FsspecInputFile(location=self.location, fs=self._fs, fs_resolver=self._fs_resolver)


class FsspecFileIO(FileIO):
    """A FileIO implementation that uses fsspec."""

    _transient_attrs = (*FileIO._transient_attrs, "_thread_locals")

    def __init__(self, properties: Properties):
        self._scheme_to_fs: dict[str, Callable[..., AbstractFileSystem]] = dict(SCHEME_TO_FS)
        super().__init__(properties=_resolve_s3_properties(properties))

    def _init_transient(self) -> None:
        super()._init_transient()
        self._thread_locals = threading.local()

    @override
    def new_input(self, location: str) -> FsspecInputFile:
        """Get an FsspecInputFile instance to read bytes from the file at the given location.

        Args:
            location (str): A URI or a path to a local file.

        Returns:
            FsspecInputFile: An FsspecInputFile instance for the given location.
        """
        uri = urlparse(location)
        fs = self._get_fs_from_uri(uri, location)
        return FsspecInputFile(
            location=location,
            fs=fs,
            fs_resolver=partial(self._get_fs_from_uri, uri, location) if self._credentials_provider else None,
        )

    @override
    def new_output(self, location: str) -> FsspecOutputFile:
        """Get an FsspecOutputFile instance to write bytes to the file at the given location.

        Args:
            location (str): A URI or a path to a local file.

        Returns:
            FsspecOutputFile: An FsspecOutputFile instance for the given location.
        """
        uri = urlparse(location)
        fs = self._get_fs_from_uri(uri, location)
        return FsspecOutputFile(
            location=location,
            fs=fs,
            fs_resolver=partial(self._get_fs_from_uri, uri, location) if self._credentials_provider else None,
        )

    @override
    def delete(self, location: str | InputFile | OutputFile) -> None:
        """Delete the file at the given location.

        Args:
            location (Union[str, InputFile, OutputFile]): The URI to the file--if an InputFile instance or an
                OutputFile instance is provided, the location attribute for that instance is used as the location
                to delete.
        """
        if isinstance(location, (InputFile, OutputFile)):
            str_location = location.location  # Use InputFile or OutputFile location
        else:
            str_location = location

        uri = urlparse(str_location)
        fs = self._get_fs_from_uri(uri, str_location)
        fs.rm(str_location)

    def _get_fs_from_uri(self, uri: "ParseResult", location: str = "") -> AbstractFileSystem:
        """Get a filesystem from a parsed URI, using hostname for ADLS account resolution.

        When a credentials provider is attached, its resolved (and possibly refreshed) credential
        properties are folded into the cache key so rotated credentials build a new filesystem.
        """
        if _is_local_path(location):
            return self.get_fs("file")

        creds_key: frozenset[tuple[str, str]] = frozenset()
        if provider := self._credentials_provider:
            creds_key = frozenset(provider.properties_for(location).items())

        if uri.scheme in _ADLS_SCHEMES:
            return self.get_fs(uri.scheme, uri.hostname, creds_key)
        return self.get_fs(uri.scheme, None, creds_key)

    def get_fs(
        self, scheme: str, hostname: str | None = None, creds_key: frozenset[tuple[str, str]] = frozenset()
    ) -> AbstractFileSystem:
        """Get a filesystem for a specific scheme, cached per thread."""
        if not hasattr(self._thread_locals, "get_fs_cached"):
            self._thread_locals.get_fs_cached = lru_cache(self._get_fs)

        return self._thread_locals.get_fs_cached(scheme, hostname, creds_key)

    def _get_fs(
        self, scheme: str, hostname: str | None = None, creds_key: frozenset[tuple[str, str]] = frozenset()
    ) -> AbstractFileSystem:
        """Get a filesystem for a specific scheme."""
        if scheme not in self._scheme_to_fs:
            raise ValueError(f"No registered filesystem for scheme: {scheme}")

        baseline = self._credentials_properties if self._credentials_provider is not None else self.properties
        credential_properties = dict(creds_key)
        properties = {**baseline, **credential_properties}

        if scheme in _ADLS_SCHEMES:
            return _adls(properties, hostname)

        factory = self._scheme_to_fs[scheme]
        if factory is _gs:
            has_vended_token = GCS_TOKEN in credential_properties
            has_vended_expiry = GCS_TOKEN_EXPIRES_AT_MS in credential_properties
            if has_vended_token and not has_vended_expiry and credential_properties[GCS_TOKEN] != baseline.get(GCS_TOKEN):
                properties.pop(GCS_TOKEN_EXPIRES_AT_MS, None)
            refresh_managed = self._credentials_provider is not None and has_vended_token and has_vended_expiry
            return _gs(properties, refresh_managed=refresh_managed)

        if factory is _s3 and self._credentials_provider is not None:
            properties = _resolve_s3_properties(properties)
        return factory(properties)
