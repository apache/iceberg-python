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

from collections.abc import Mapping
from typing import cast

from requests import PreparedRequest, Response
from requests.adapters import DEFAULT_RETRIES, HTTPAdapter
from urllib3.util.retry import Retry


class _RetryTimeoutHTTPAdapter(HTTPAdapter):
    """HTTPAdapter that applies a default per-request timeout.

    requests does not provide a way to set a default timeout on a Session;
    without this adapter, every call would have to thread `timeout=` through.
    The adapter applies `self._timeout` whenever a per-call timeout is not set.
    """

    def __init__(self, timeout: float | None = None, max_retries: Retry | int = DEFAULT_RETRIES) -> None:
        self._timeout = timeout
        super().__init__(max_retries=max_retries)

    def send(
        self,
        request: PreparedRequest,
        stream: bool = False,
        timeout: None | float | tuple[float | None, float | None] = None,
        verify: bool | str = True,
        cert: None | bytes | str | tuple[bytes | str, bytes | str] = None,
        proxies: Mapping[str, str] | None = None,
    ) -> Response:
        if timeout is None:
            timeout = self._timeout
        return super().send(
            request,
            stream=stream,
            timeout=cast(float | tuple[float, float] | tuple[float, None] | None, timeout),
            verify=verify,
            cert=cast(str | tuple[str, str] | None, cert),
            proxies=cast(dict[str, str] | None, proxies),
        )
