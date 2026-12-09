# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

import urllib.request
from collections.abc import AsyncIterator, Callable, Iterable
from email.message import Message
from http.cookiejar import CookieJar
from typing import Any, cast

import grpc
import grpc.aio

from durabletask.grpc_options import GrpcChannelOptions
from durabletask.internal import shared
from durabletask.internal.grpc_interceptor import (
    _AsyncClientCallDetails,  # pyright: ignore[reportPrivateUsage]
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


class _Cookies:
    """The cookies a worker or client keeps for its backend, like an HTTP client would.

    Hosting layers such as the App Service front end pin a caller to one backend
    node with a cookie. gRPC does not keep cookies, so without this a worker's
    long-lived stream and its unary Complete/Abandon calls, or a client's unary
    calls, can land on different nodes. One jar is kept per worker or client and
    shared by every channel it creates, so it survives reconnects. The jar is only
    ever applied to the single target it was built for, so its cookies cannot
    reach another host.
    """

    def __init__(self, authority: str, secure: bool):
        self._base_url = f"{'https' if secure else 'http'}://{authority}"
        self._jar = CookieJar()

    def _request(self, method: str | bytes) -> urllib.request.Request:
        # A sync channel gives the method as str, an aio channel as bytes.
        path = method.decode() if isinstance(method, bytes) else method
        return urllib.request.Request(self._base_url + path)

    def prepare(self, method: str | bytes, metadata: Any) -> tuple[Any, bool]:
        """Return the call metadata with the jar's cookie, and whether the jar applies."""
        # shortcut: caller-supplied cookie metadata wins and the jar is neither read
        # nor updated for that call instead of merging by name; revisit if a caller
        # needs both.
        if any(key.lower() == _COOKIE for key, _ in metadata or ()):
            return metadata, False

        request = self._request(method)
        self._jar.add_cookie_header(request)
        cookie = request.get_header("Cookie")
        return ([*(metadata or ()), (_COOKIE, cookie)] if cookie else metadata), True

    def learn(self, method: str | bytes, metadata: Iterable[tuple[str, Any]] | None) -> None:
        # A call that failed inside an interceptor has no metadata to read.
        request = self._request(method)
        # One header at a time, in wire order, so a later delete beats an earlier set.
        for key, value in metadata or ():
            if key.lower() == _SET_COOKIE and isinstance(value, str):
                self._jar.extract_cookies(cast(Any, _Response(value)), request)


class _LearningStream:
    """A streaming call that feeds the jar with the cookies the server sets on it.

    Headers are learned with the first message, so a cookie that only the stream
    carries is replayed while the stream is still open. Trailers are learned when
    the stream ends, however it ends.
    """

    def __init__(self, call: Any, learn: Callable[[Any], None]):
        self._call = call
        self._learn = learn
        self._headers_done = False
        self._finished = False

    def __getattr__(self, name: str) -> Any:
        # cancel(), done(), add_done_callback() and the rest go to the real call.
        return getattr(self._call, name)

    def __iter__(self) -> "_LearningStream":
        return self

    def __next__(self) -> Any:
        try:
            item = next(self._call)
        except (StopIteration, grpc.RpcError):
            self._finish()
            raise
        self._learn_headers()
        return item

    def _learn_headers(self) -> None:
        # The first message always follows the headers, so this never blocks.
        if not self._headers_done:
            self._headers_done = True
            self._learn(self._call.initial_metadata())

    def _finish(self) -> None:
        if not self._finished:
            self._finished = True
            self._learn_headers()
            self._learn(self._call.trailing_metadata())


class CookieInterceptor(grpc.UnaryUnaryClientInterceptor, grpc.UnaryStreamClientInterceptor):
    """Gives the calls of a sync channel the cookies the backend set."""

    def __init__(self, authority: str, secure: bool):
        self._cookies = _Cookies(authority, secure)

    def _prepare(
            self,
            details: grpc.ClientCallDetails) -> tuple[grpc.ClientCallDetails, bool]:
        metadata, use_jar = self._cookies.prepare(details.method, details.metadata)
        if metadata is not details.metadata:
            details = _ClientCallDetails(
                details.method, details.timeout, metadata,
                details.credentials, details.wait_for_ready, details.compression)
        return details, use_jar

    def intercept_unary_unary(
            self,
            continuation: Callable[[grpc.ClientCallDetails, Any], Any],
            client_call_details: grpc.ClientCallDetails,
            request: Any) -> Any:
        details, use_jar = self._prepare(client_call_details)
        call = continuation(details, request)
        # shortcut: only calls that already finished are learned from, which is
        # every blocking call the SDK makes. Reading metadata of a pending call
        # from grpc's callback thread can hang, so future() calls are skipped.
        if use_jar and call.done():
            self._cookies.learn(details.method, call.initial_metadata())
            self._cookies.learn(details.method, call.trailing_metadata())
        return call

    def intercept_unary_stream(
            self,
            continuation: Callable[[grpc.ClientCallDetails, Any], Any],
            client_call_details: grpc.ClientCallDetails,
            request: Any) -> Any:
        details, use_jar = self._prepare(client_call_details)
        call = continuation(details, request)
        if not use_jar:
            return call
        return _LearningStream(call, lambda metadata: self._cookies.learn(details.method, metadata))


class _AsyncCookieInterceptor:
    """What the unary and the stream interceptors of an aio channel have in common.

    An aio channel registers an interceptor under only the first call type it
    matches, so each call type needs its own class. Both share one jar.
    """

    def __init__(self, cookies: _Cookies):
        self._cookies = cookies

    def _prepare(
            self,
            details: grpc.aio.ClientCallDetails) -> tuple[grpc.aio.ClientCallDetails, bool]:
        metadata, use_jar = self._cookies.prepare(details.method, details.metadata)
        if metadata is not details.metadata:
            details = _AsyncClientCallDetails(
                details.method, details.timeout, metadata,
                details.credentials, details.wait_for_ready)
        return details, use_jar


class _AsyncUnaryCookieInterceptor(_AsyncCookieInterceptor, grpc.aio.UnaryUnaryClientInterceptor):
    async def intercept_unary_unary(
            self,
            continuation: Callable[[grpc.aio.ClientCallDetails, Any], Any],
            client_call_details: grpc.aio.ClientCallDetails,
            request: Any) -> Any:
        details, use_jar = self._prepare(client_call_details)
        call = await continuation(details, request)
        if use_jar:
            # The metadata is only there once the call has finished. A failed call
            # still carries cookies, and its caller gets the error when it awaits.
            try:
                await call
            except grpc.aio.AioRpcError:
                pass
            self._cookies.learn(details.method, await call.initial_metadata())
            self._cookies.learn(details.method, await call.trailing_metadata())
        return call


class _AsyncStreamCookieInterceptor(_AsyncCookieInterceptor, grpc.aio.UnaryStreamClientInterceptor):
    async def intercept_unary_stream(
            self,
            continuation: Callable[[grpc.aio.ClientCallDetails, Any], Any],
            client_call_details: grpc.aio.ClientCallDetails,
            request: Any) -> Any:
        details, use_jar = self._prepare(client_call_details)
        call = await continuation(details, request)
        return self._learn_from(call, details.method) if use_jar else call

    async def _learn_from(self, call: Any, method: bytes | str) -> AsyncIterator[Any]:
        try:
            async for message in call:
                yield message
        finally:
            # shortcut: only a stream that ran to its end is learned from, because
            # reading the metadata of an unfinished aio call can wait forever;
            # revisit if a stream's own cookie matters before it ends.
            if call.done():
                self._cookies.learn(method, await call.initial_metadata())
                self._cookies.learn(method, await call.trailing_metadata())


def _cookie_authority(
        host_address: str | None,
        secure_channel: bool,
        channel_options: GrpcChannelOptions | None) -> tuple[str, bool] | None:
    target, secure = shared.resolve_target(host_address, secure_channel)
    authority = _authority(target, channel_options.raw_options if channel_options else ())
    return (authority, secure) if authority else None


def create_cookie_interceptor(
        host_address: str | None,
        secure_channel: bool,
        channel_options: GrpcChannelOptions | None) -> CookieInterceptor | None:
    """The interceptor for a sync channel, or None when the target has no host to scope cookies to."""
    scope = _cookie_authority(host_address, secure_channel, channel_options)
    return CookieInterceptor(*scope) if scope else None


def create_async_cookie_interceptors(
        host_address: str | None,
        secure_channel: bool,
        channel_options: GrpcChannelOptions | None) -> list[shared.AsyncClientInterceptor]:
    """The interceptors for an aio channel, empty when the target has no host to scope cookies to."""
    scope = _cookie_authority(host_address, secure_channel, channel_options)
    if scope is None:
        return []
    cookies = _Cookies(*scope)
    return [_AsyncUnaryCookieInterceptor(cookies), _AsyncStreamCookieInterceptor(cookies)]
