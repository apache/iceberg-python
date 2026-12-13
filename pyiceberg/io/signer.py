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

import abc
from typing import TYPE_CHECKING, Any

import requests
from requests import HTTPError

from pyiceberg.catalog import TOKEN, URI
from pyiceberg.catalog.rest import RemoteSigningConfig, _user_agent
from pyiceberg.catalog.rest.auth import AUTH_MANAGER
from pyiceberg.exceptions import SignError
from pyiceberg.io import (
    REMOTE_SIGNING_CONFIG,
    REMOTE_SIGNING_ENDPOINT,
    S3_SIGNER,
    S3_SIGNER_ENDPOINT,
    S3_SIGNER_ENDPOINT_DEFAULT,
    S3_SIGNER_URI,
    SIGNER_ENDPOINT,
    SIGNER_URI,
)
from pyiceberg.typedef import Properties
from pyiceberg.utils.deprecated import deprecation_message
from pyiceberg.utils.properties import get_header_properties

if TYPE_CHECKING:
    from botocore.awsrequest import AWSRequest


class S3RequestSigner(abc.ABC):
    """Abstract base class for S3 request signers."""

    properties: Properties

    def __init__(self, properties: Properties) -> None:
        self.properties = properties

    @abc.abstractmethod
    def __call__(self, request: AWSRequest, **_: Any) -> None:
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

    def __call__(self, request: AWSRequest, operation_name: str | None = None, **_: Any) -> None:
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


def create_s3_request_signer(properties: Properties) -> S3RequestSigner:
    """Create the configured S3 request signer.

    Args:
        properties: Catalog and FileIO properties.

    Returns:
        The configured signer instance.

    Raises:
        ValueError: If the configured signer is not available.
    """
    signer = properties.get(S3_SIGNER)
    if signer is not None:
        if signer_cls := SIGNERS.get(str(signer)):
            return signer_cls(properties)
    raise ValueError(f"Signer not available: {signer}")
