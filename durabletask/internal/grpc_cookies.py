# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

import asyncio
import itertools
import logging
import urllib.request
from collections import deque
from collections.abc import AsyncIterator, Callable, Iterable, Sequence
from email.message import Message
from http.cookiejar import Cookie, CookieJar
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
_LOGGER = logging.getLogger(__name__)
# Targets that are not a host name, so there is no cookie domain to match.
_NON_HOST_SCHEMES = ("ipv4", "ipv6", "unix", "unix-abstract", "vsock", "xds")
# The limits of .NET's CookieContainer: 20 cookies per host and 4096 bytes per cookie, so a backend
# that keeps setting new cookies cannot grow the jar without bound.
_MAX_COOKIES = 20
_MAX_COOKIE_SIZE = 4096
# Budget the combined Cookie value, leaving room for other metadata under a typical 8 KiB limit.
_MAX_COOKIE_HEADER_SIZE = 4096
_AGE = "durabletask-age"


class _Response:
    """Minimal response object that ``CookieJar.extract_cookies`` can read."""

    def __init__(self, set_cookie: str):
        self._headers = Message()
        self._headers[_SET_COOKIE] = set_cookie

    def info(self) -> Message:
        return self._headers


def _authority(target: str, options: Sequence[tuple[str, Any]]) -> str | None:
    """The host:port the server sees, or None when there is no host to scope cookies to."""
    # gRPC uses the first duplicate and uses the target-name override as the
    # default authority even on plaintext channels.
    for option in ("grpc.default_authority", "grpc.ssl_target_name_override"):
        for name, value in options:
            if name == option and isinstance(value, (str, bytes)) and value:
                try:
                    return value.decode() if isinstance(value, bytes) else value
                except UnicodeDecodeError:
                    # The wire authority is not a hostname we can scope cookies to.
                    return None

    if target.partition(":")[0] in _NON_HOST_SCHEMES:
        return None
    if target.startswith("dns:"):
        target = target[len("dns:"):]
        if target.startswith("//"):
            target = target[2:].partition("/")[2]
    return target or None


class _BoundedJar(CookieJar):
    """A cookie jar that ignores a cookie over _MAX_COOKIE_SIZE and drops the oldest over _MAX_COOKIES."""

    _cookies: dict[str, dict[str, dict[str, Cookie]]]

    def __init__(self) -> None:
        super().__init__()
        self._sets = itertools.count()

    def clear(self, domain: str | None = None, path: str | None = None, name: str | None = None) -> None:
        # CookieJar also uses clear() for server deletions and expired cookies.
        super().clear(domain, path, name)
        if domain is not None and path is not None:
            if name is not None and not self._cookies[domain][path]:
                super().clear(domain, path)
            if not self._cookies[domain]:
                super().clear(domain)

    def set_cookie(self, cookie: Cookie) -> None:
        if len(cookie.name) + len(cookie.value or "") > _MAX_COOKIE_SIZE:
            return
        # The jar iterates by domain, path and name, not by age, so a cookie carries its own age.
        cookie.set_nonstandard_attr(_AGE, str(next(self._sets)))
        super().set_cookie(cookie)
        cookies = list(self)
        if len(cookies) > _MAX_COOKIES:
            oldest = min(cookies, key=lambda c: int(c.get_nonstandard_attr(_AGE, "0")))
            self.clear(oldest.domain, oldest.path, oldest.name)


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

    def __init__(self, authority: str, secure: bool, logger: logging.Logger):
        self._base_url = f"{'https' if secure else 'http'}://{authority}"
        self._jar = _BoundedJar()
        self._logger = logger

    def _request(self, method: str | bytes) -> urllib.request.Request:
        # A sync channel gives the method as str, an aio channel as bytes.
        path = method.decode() if isinstance(method, bytes) else method
        return urllib.request.Request(self._base_url + path)

    def prepare(self, method: str | bytes, metadata: Any) -> Any:
        """Return the call metadata with the jar's cookies added."""
        request = self._request(method)
        self._jar.add_cookie_header(request)
        cookie = request.get_header("Cookie")
        if not cookie:
            return metadata

        # Caller fields win by name and are never changed. Charge each field and the "; "
        # that would follow it in the combined Cookie value if we appended any jar cookies.
        remaining = _MAX_COOKIE_HEADER_SIZE
        caller_names: set[str] = set()
        for key, value in metadata or ():
            if key.lower() not in (_COOKIE, b"cookie") or not isinstance(value, (str, bytes)):
                continue
            remaining -= (len(value.encode()) if isinstance(value, str) else len(value)) + 2
            if isinstance(value, bytes):
                try:
                    value = value.decode("ascii")
                except UnicodeDecodeError:
                    continue
            caller_names.update(pair.partition("=")[0].strip() for pair in value.split(";"))

        added: list[str] = []
        skipped = 0
        for pair in cookie.split("; "):
            if pair.partition("=")[0] in caller_names:
                continue
            size = len(pair.encode()) + (2 if added else 0)
            if size > remaining:
                skipped += 1
                continue
            added.append(pair)
            remaining -= size
        if skipped:
            self._logger.warning("Skipped %d learned cookie pairs to avoid exceeding the %d-byte Cookie value limit.",
                                 skipped, _MAX_COOKIE_HEADER_SIZE)
        return [*(metadata or ()), (_COOKIE, "; ".join(added))] if added else metadata

    def learn(self, method: str | bytes, metadata: Iterable[tuple[str, Any]] | None) -> None:
        # A call that failed inside an interceptor has no metadata to read.
        # shortcut: gRPC retries run below the interceptors, so the cookies of an attempt that
        # was retried are not seen, only those of the last attempt; revisit if a backend sets
        # a cookie on a failed attempt that matters.
        request = self._request(method)
        # One header at a time, in wire order, so a later delete beats an earlier set.
        for key, value in metadata or ():
            if key.lower() == _SET_COOKIE and isinstance(value, str):
                self._jar.extract_cookies(cast(Any, _Response(value)), request)


# Virtual subclasses keep the abstract methods from shadowing __getattr__.
@grpc.Call.register
@grpc.Future.register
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
        return getattr(self._call, name)

    def add_done_callback(self, callback: Callable[["_LearningStream"], None]) -> None:
        def completed(_: object) -> None:
            callback(self)

        self._call.add_done_callback(completed)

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

    # The older spelling of next(), so a caller of stream.next() feeds the jar too.
    next = __next__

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

    def __init__(self, authority: str, secure: bool, logger: logging.Logger = _LOGGER):
        self._cookies = _Cookies(authority, secure, logger)

    def _prepare(self, details: grpc.ClientCallDetails) -> grpc.ClientCallDetails:
        metadata = self._cookies.prepare(details.method, details.metadata)
        if metadata is not details.metadata:
            details = _ClientCallDetails(
                details.method, details.timeout, metadata,
                details.credentials, details.wait_for_ready, details.compression)
        return details

    def intercept_unary_unary(
            self,
            continuation: Callable[[grpc.ClientCallDetails, Any], Any],
            client_call_details: grpc.ClientCallDetails,
            request: Any) -> Any:
        details = self._prepare(client_call_details)
        call = continuation(details, request)
        # shortcut: only calls that already finished are learned from, which is
        # every blocking call the SDK makes. Reading metadata of a pending call
        # from grpc's callback thread can hang, so future() calls are skipped.
        if call.done():
            self._cookies.learn(details.method, call.initial_metadata())
            self._cookies.learn(details.method, call.trailing_metadata())
        return call

    def intercept_unary_stream(
            self,
            continuation: Callable[[grpc.ClientCallDetails, Any], Any],
            client_call_details: grpc.ClientCallDetails,
            request: Any) -> Any:
        details = self._prepare(client_call_details)
        call = continuation(details, request)
        return _LearningStream(call, lambda metadata: self._cookies.learn(details.method, metadata))


class _AsyncCookies(_Cookies):
    """Learn unary metadata in completion order without holding up live calls."""

    def __init__(self, authority: str, secure: bool, logger: logging.Logger):
        super().__init__(authority, secure, logger)
        self._completed: deque[tuple[str | bytes, grpc.aio.Call]] = deque()
        self._update: asyncio.Task[None] | None = None

    def unary_done(self, method: str | bytes, call: grpc.aio.Call) -> None:
        self._completed.append((method, call))
        if self._update is None or self._update.done():
            self._update = asyncio.create_task(self._learn_completed())
            self._update.add_done_callback(self._update_done)

    def _update_done(self, update: asyncio.Task[None]) -> None:
        if self._update is update:
            self._update = None
        if not update.cancelled() and (error := update.exception()) is not None:
            self._logger.error("Could not learn cookies from a completed gRPC call.", exc_info=error)

    async def _learn_completed(self) -> None:
        while self._completed:
            method, call = self._completed.popleft()
            self.learn(method, await call.initial_metadata())
            self.learn(method, await call.trailing_metadata())

    async def prepare_async(self, method: str | bytes, metadata: Any) -> Any:
        # A caller can issue its next RPC as soon as the previous status arrives.
        # Wait only for metadata from *completed* calls, never for a long poll.
        if self._update is not None:
            await asyncio.shield(self._update)
        return self.prepare(method, metadata)


class _AsyncCookieInterceptor:
    """What the unary and the stream interceptors of an aio channel have in common.

    An aio channel registers an interceptor under only the first call type it
    matches, so each call type needs its own class. Both share one jar.
    """

    def __init__(self, cookies: _AsyncCookies):
        self._cookies = cookies

    async def _prepare(self, details: grpc.aio.ClientCallDetails) -> grpc.aio.ClientCallDetails:
        metadata = await self._cookies.prepare_async(details.method, details.metadata)
        if metadata is not details.metadata:
            details = _AsyncClientCallDetails(
                details.method, details.timeout, metadata,
                details.credentials, details.wait_for_ready)
        return details


# grpc.aio distinguishes real calls from replacement iterators by isinstance.
@grpc.aio.UnaryStreamCall.register
class _AsyncLearningStream:
    def __init__(self, call: grpc.aio.UnaryStreamCall[Any, Any], learn: Callable[[grpc.aio.Metadata], None]):
        self._call = call
        self._learn = learn
        self._headers_done = False
        self._trailers_done = False
        self._iterator: AsyncIterator[Any] | None = None

    def __getattr__(self, name: str) -> Any:
        return getattr(self._call, name)

    def add_done_callback(self, callback: Callable[["_AsyncLearningStream"], None]) -> None:
        self._call.add_done_callback(lambda _: callback(self))

    async def initial_metadata(self) -> grpc.aio.Metadata:
        headers = await self._call.initial_metadata()
        if not self._headers_done:
            self._learn(headers)
            self._headers_done = True
        return headers

    async def trailing_metadata(self) -> grpc.aio.Metadata:
        trailers = await self._call.trailing_metadata()
        if not self._headers_done:
            await self.initial_metadata()
        if not self._trailers_done:
            self._learn(trailers)
            self._trailers_done = True
        return trailers

    async def _finish_if_done(self) -> None:
        if self._call.done() and not self._trailers_done:
            await self.trailing_metadata()

    async def read(self) -> Any:
        try:
            item = await self._call.read()
        except (grpc.aio.AioRpcError, asyncio.CancelledError):
            await self._finish_if_done()
            raise
        if item is grpc.aio.EOF:  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]
            await self._finish_if_done()
        elif not self._headers_done:
            await self.initial_metadata()
        return item

    def __aiter__(self) -> AsyncIterator[Any]:
        if self._iterator is None:
            self._iterator = self._messages(aiter(self._call))
        return self._iterator

    async def _messages(self, messages: AsyncIterator[Any]) -> AsyncIterator[Any]:
        try:
            async for message in messages:
                if not self._headers_done:
                    await self.initial_metadata()
                yield message
        finally:
            await self._finish_if_done()


class _AsyncUnaryCookieInterceptor(_AsyncCookieInterceptor, grpc.aio.UnaryUnaryClientInterceptor):
    async def intercept_unary_unary(
            self,
            continuation: Callable[[grpc.aio.ClientCallDetails, Any], Any],
            client_call_details: grpc.aio.ClientCallDetails,
            request: Any) -> Any:
        details = await self._prepare(client_call_details)
        call: grpc.aio.UnaryUnaryCall[Any, Any] = await continuation(details, request)
        call.add_done_callback(lambda completed: self._cookies.unary_done(details.method, completed))
        return call


class _AsyncStreamCookieInterceptor(_AsyncCookieInterceptor, grpc.aio.UnaryStreamClientInterceptor):
    async def intercept_unary_stream(
            self,
            continuation: Callable[[grpc.aio.ClientCallDetails, Any], Any],
            client_call_details: grpc.aio.ClientCallDetails,
            request: Any) -> Any:
        details = await self._prepare(client_call_details)
        call = await continuation(details, request)
        return _AsyncLearningStream(call, lambda metadata: self._cookies.learn(details.method, metadata))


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
        channel_options: GrpcChannelOptions | None,
        logger: logging.Logger = _LOGGER) -> CookieInterceptor | None:
    """The interceptor for a sync channel, or None when the target has no host to scope cookies to."""
    scope = _cookie_authority(host_address, secure_channel, channel_options)
    return CookieInterceptor(*scope, logger=logger) if scope else None


def create_async_cookie_interceptors(
        host_address: str | None,
        secure_channel: bool,
        channel_options: GrpcChannelOptions | None,
        logger: logging.Logger = _LOGGER) -> list[shared.AsyncClientInterceptor]:
    """The interceptors for an aio channel, empty when the target has no host to scope cookies to."""
    scope = _cookie_authority(host_address, secure_channel, channel_options)
    if scope is None:
        return []
    cookies = _AsyncCookies(*scope, logger=logger)
    return [_AsyncUnaryCookieInterceptor(cookies), _AsyncStreamCookieInterceptor(cookies)]
