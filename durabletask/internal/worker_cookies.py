# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

from collections.abc import Iterable
from http.cookiejar import CookieJar
from http.client import HTTPMessage
from io import BytesIO
from urllib.parse import urlsplit
from urllib.request import Request
from urllib.response import addinfourl

from durabletask.grpc_options import GrpcChannelOptions
from durabletask.internal.shared import grpc_target

_MAX_COOKIE_COUNT = 8
_MAX_COOKIE_HEADER_BYTES = 4096


def worker_service_url(target: str, secure: bool, options: GrpcChannelOptions | None = None) -> str | None:
    """Return the HTTP origin and service path for a known gRPC authority."""
    if options and any(key in ('grpc.default_authority', 'grpc.ssl_target_name_override') for key, _ in options.raw_options):
        return None  # The channel authority can differ from the configured target.
    target, secure = grpc_target(target, secure)
    if target.startswith("dns:///"):
        target = target[len("dns:///"):]
    if not target or any(c in target for c in "/@?#") or any(c.isspace() for c in target):
        # A Unix socket or custom resolver need not have a known HTTP authority.
        return None
    try:
        authority = urlsplit('//' + target)
        if not authority.hostname or (authority.port is None and target.endswith(':')):
            return None
    except ValueError:
        return None  # Not a host with an optional numeric port.
    return f"{'https' if secure else 'http'}://{target}/TaskHubSidecarService/"


class StreamCookies:
    """Cookies issued on one GetWorkItems response, used only by that stream's settlements."""

    def __init__(self, service_url: str, jar: CookieJar):
        self._service_url = service_url
        self._jar = jar

    @classmethod
    def from_metadata(cls, service_url: str, metadata: Iterable[tuple[str, str | bytes]]) -> 'StreamCookies | None':
        headers = HTTPMessage()
        for key, value in metadata:
            if key == 'set-cookie' and isinstance(value, str) and value.isascii() and value.isprintable():
                headers.add_header('Set-Cookie', value)
        if not headers:
            return None
        request = Request(service_url + 'GetWorkItems')
        jar = CookieJar()
        with addinfourl(BytesIO(), headers, request.full_url) as response:
            # CookieJar only needs response.info(), which urllib's response provides.
            jar.extract_cookies(response, request)  # pyright: ignore[reportArgumentType]
        return cls(service_url, jar) if len(jar) else None

    def header_for(self, method: str) -> str | None:
        request = Request(self._service_url + method)
        self._jar.add_cookie_header(request)
        header = request.get_header('Cookie')
        if header is None:
            return None
        if len(header.split('; ')) > _MAX_COOKIE_COUNT:
            return None
        if len(header.encode('ascii')) > _MAX_COOKIE_HEADER_BYTES:
            return None
        return header
