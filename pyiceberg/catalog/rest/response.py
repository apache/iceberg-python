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
from http import HTTPStatus
from json import JSONDecodeError

from pydantic import Field, ValidationError, ValidationInfo, field_validator
from requests import HTTPError

from pyiceberg.exceptions import (
    AuthorizationExpiredError,
    BadRequestError,
    ForbiddenError,
    OAuthError,
    RESTError,
    ServerError,
    ServiceUnavailableError,
    TooManyRequestsError,
    UnauthorizedError,
)
from pyiceberg.typedef import IcebergBaseModel


class TokenResponse(IcebergBaseModel):
    access_token: str = Field()
    token_type: str = Field()
    expires_in: int | None = Field(default=None)
    issued_token_type: str | None = Field(default=None)
    refresh_token: str | None = Field(default=None)
    scope: str | None = Field(default=None)

    @field_validator("token_type")
    @classmethod
    def validate_token_type(cls, value: str, info: ValidationInfo) -> str:
        # Mirror Java's OAuthTokenResponse.validate() and RFC 6749 section 7.1 (case-insensitive token_type).
        # Opt-in via validation context so LegacyOAuth2AuthManager keeps accepting non-bearer token_type values.
        if info.context and info.context.get("validate_token_type") and value.lower() not in {"bearer", "n_a"}:
            raise ValueError(f'Unsupported token type: {value} (must be "bearer" or "N_A")')
        return value


class ErrorResponseMessage(IcebergBaseModel):
    message: str = Field()
    type: str = Field()
    code: int = Field()


class ErrorResponse(IcebergBaseModel):
    error: ErrorResponseMessage = Field()


class OAuthErrorResponse(IcebergBaseModel):
    error: str
    error_description: str | None = None
    error_uri: str | None = None


def _error_type(exc: HTTPError) -> str | None:
    """Return the error type from the response body, or None if the body is not a valid error response."""
    if exc.response is None:
        return None
    try:
        return ErrorResponse.model_validate_json(exc.response.text).error.type
    except ValidationError:
        return None


def _handle_non_200_response(
    exc: HTTPError,
    error_handler: dict[int, type[Exception]],
    *,
    is_oauth: bool = False,
) -> None:
    exception: type[Exception]

    if exc.response is None:
        raise ValueError("Did not receive a response")

    code = exc.response.status_code
    if code in error_handler:
        exception = error_handler[code]
    elif code == 400:
        exception = BadRequestError
    elif code == 401:
        exception = UnauthorizedError
    elif code == 403:
        exception = ForbiddenError
    elif code == 422:
        exception = RESTError
    elif code == 419:
        exception = AuthorizationExpiredError
    elif code == 429:
        exception = TooManyRequestsError
    elif code == 501:
        exception = NotImplementedError
    elif code == 503:
        exception = ServiceUnavailableError
    elif 500 <= code < 600:
        exception = ServerError
    else:
        exception = RESTError

    try:
        if not exc.response.text:
            try:
                phrase = HTTPStatus(code).phrase
            except ValueError:
                phrase = exc.response.reason or f"HTTP {code}"
            response = f"{exception.__name__}: RestError: {phrase}"
        elif is_oauth or exception == OAuthError:
            # The OAuthErrorResponse has a different format
            error = OAuthErrorResponse.model_validate_json(exc.response.text)
            response = str(error.error)
            if description := error.error_description:
                response += f": {description}"
            if uri := error.error_uri:
                response += f" ({uri})"
        else:
            error = ErrorResponse.model_validate_json(exc.response.text).error
            response = f"{error.type}: {error.message}"
    except JSONDecodeError:
        # In the case we don't have a proper response
        response = f"RESTError {exc.response.status_code}: Could not decode json payload: {exc.response.text}"
    except ValidationError as e:
        # In the case we don't have a proper response
        errs = ", ".join(err["msg"] for err in e.errors())
        response = f"RESTError {exc.response.status_code}: Received unexpected JSON Payload: {exc.response.text}, errors: {errs}"

    raise exception(response) from exc
