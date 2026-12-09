# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

import urllib.request
from collections.abc import Callable, Iterable, Sequence
from email.message import Message
from http.cookiejar import CookieJar
from typing import Any, cast

import grpc

from durabletask.grpc_options import GrpcChannelOptions
from durabletask.internal import shared
from durabletask.internal.grpc_interceptor import (
    _ClientCallDetails,  # pyright: ignore[reportPrivateUsage]
)

_COOKIE = "cookie"
_SET_COOKIE = "set-cookie"
# Targets that are not a host name, so there is no cookie domain to match.
_NON_HOST_SCHEMES = ("ipv4", "ipv6", "unix", "unix-abstract", "vsock", "xds")


class _Response:
    """Minimal response object that ``CookieJar.extract_cookies`` can read."""

    def __init__(self, set_cookie: str):
        self._headers = Message()
        self._headers[_SET_COOKIE] = set_cookie

    def info(self) -> Message:
        return self._headers


def _authority(target: str, options: Iterable[tuple[str, Any]]) -> str | None:
    """The host:port the server sees, or None when there is no host to scope cookies to."""
    for name, value in options:
        if name == "grpc.default_authority" and isinstance(value, str) and value:
            return value

    if target.partition(":")[0] in _NON_HOST_SCHEMES:
        return None
    if target.startswith("dns:"):
        target = target[len("dns:"):]
        if target.startswith("//"):
            target = target[2:].partition("/")[2]
    return target or None


class WorkerCookieInterceptor(grpc.UnaryUnaryClientInterceptor, grpc.UnaryStreamClientInterceptor):
    """Replays the cookies a backend sets, the way an HTTP client does.

    Hosting layers such as the App Service front end pin a caller to one backend
    node with a cookie. gRPC does not keep cookies, so without this the worker's
    long-lived stream and its unary Complete/Abandon calls can land on different
    nodes. One jar is kept per worker and shared by every channel it creates, so
    it survives reconnects. The jar is only ever applied to the single target this
    interceptor was built for, so its cookies cannot reach another host.
    """

    def __init__(self, authority: str, secure: bool):
        self._base_url = f"{'https' if secure else 'http'}://{authority}"
        self._jar = CookieJar()

    def _add_cookie(
            self,
            details: grpc.ClientCallDetails) -> tuple[grpc.ClientCallDetails, bool]:
        """Return the call details with the jar's cookie, and whether the jar applies."""
        metadata = cast(Sequence[tuple[str, Any]] | None, details.metadata)

        # shortcut: caller-supplied cookie metadata wins and the jar is neither read
        # nor updated for that call instead of merging by name; revisit if a caller
        # needs both.
        if any(key.lower() == _COOKIE for key, _ in metadata or ()):
            return details, False

        request = urllib.request.Request(self._base_url + str(details.method))
        self._jar.add_cookie_header(request)
        cookie = request.get_header("Cookie")
        if cookie:
            details = _ClientCallDetails(
                details.method, details.timeout,
                [*(metadata or ()), (_COOKIE, cookie)],
                details.credentials, details.wait_for_ready, details.compression)
        return details, True

    def _learn(self, method: str, call: Any) -> None:
        # A call that failed inside an interceptor has no metadata to read.
        metadata = [*(call.initial_metadata() or ()), *(call.trailing_metadata() or ())]
        request = urllib.request.Request(self._base_url + method)
        # One header at a time, in wire order, so a later delete beats an earlier set.
        for key, value in metadata:
            if key.lower() == _SET_COOKIE and isinstance(value, str):
                self._jar.extract_cookies(cast(Any, _Response(value)), request)

    def intercept_unary_unary(
            self,
            continuation: Callable[[grpc.ClientCallDetails, Any], Any],
            client_call_details: grpc.ClientCallDetails,
            request: Any) -> Any:
        details, use_jar = self._add_cookie(client_call_details)
        call = continuation(details, request)
        # shortcut: only calls that already finished are learned from, which is
        # every blocking call the worker makes. Reading metadata of a pending call
        # from grpc's callback thread can hang, so future() calls are skipped.
        if use_jar and call.done():
            self._learn(str(client_call_details.method), call)
        return call

    def intercept_unary_stream(
            self,
            continuation: Callable[[grpc.ClientCallDetails, Any], Any],
            client_call_details: grpc.ClientCallDetails,
            request: Any) -> Any:
        # shortcut: a stream sends the jar's cookie but does not learn from its own
        # responses. The Hello call before it seeds the jar and every unary call
        # after it refreshes the jar; revisit if a backend first sets a cookie on a stream.
        details, _ = self._add_cookie(client_call_details)
        return continuation(details, request)


def create_cookie_interceptor(
        host_address: str | None,
        secure_channel: bool,
        channel_options: GrpcChannelOptions | None) -> WorkerCookieInterceptor | None:
    target, secure = shared.resolve_target(host_address, secure_channel)
    authority = _authority(target, channel_options.raw_options if channel_options else ())
    return WorkerCookieInterceptor(authority, secure) if authority else None
