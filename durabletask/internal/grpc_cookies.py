# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

import urllib.request
from collections.abc import Callable, Iterable, Sequence
from email.message import Message
from http.cookiejar import CookieJar
from typing import Any, cast

import grpc

from durabletask.internal.grpc_interceptor import (
    _ClientCallDetails,  # pyright: ignore[reportPrivateUsage]
)

_COOKIE = "cookie"
_SET_COOKIE = "set-cookie"


class _Response:
    """Minimal response object that ``CookieJar.extract_cookies`` can read."""

    def __init__(self, metadata: Iterable[tuple[str, Any]]):
        self._headers = Message()
        for key, value in metadata:
            if key.lower() == _SET_COOKIE and isinstance(value, str):
                self._headers[_SET_COOKIE] = value

    def info(self) -> Message:
        return self._headers


class WorkerCookieInterceptor(grpc.UnaryUnaryClientInterceptor, grpc.UnaryStreamClientInterceptor):
    """Replays the cookies a backend sets, the way an HTTP client does.

    Hosting layers such as the App Service front end pin a caller to one backend
    node with a cookie. gRPC does not keep cookies, so without this the worker's
    long-lived stream and its unary Complete/Abandon calls can land on different
    nodes. One jar is kept per worker and shared by every channel it creates, so
    it survives reconnects. The jar is only ever applied to the single target this
    interceptor was built for, so its cookies cannot reach another host.
    """

    def __init__(self, target: str, secure: bool):
        self._base_url = f"{'https' if secure else 'http'}://{target}"
        self._jar = CookieJar()

    def _intercept(
            self,
            continuation: Callable[[grpc.ClientCallDetails, Any], Any],
            details: grpc.ClientCallDetails,
            request: Any) -> Any:
        url = self._base_url + str(details.method)
        metadata = cast(Sequence[tuple[str, Any]] | None, details.metadata)

        # shortcut: caller-supplied cookie metadata wins and the jar is skipped
        # for that call instead of merging by name; revisit if a caller needs both.
        if not any(key.lower() == _COOKIE for key, _ in metadata or ()):
            cookie_request = urllib.request.Request(url)
            self._jar.add_cookie_header(cookie_request)
            cookie = cookie_request.get_header("Cookie")
            if cookie:
                details = _ClientCallDetails(
                    details.method, details.timeout,
                    [*(metadata or ()), (_COOKIE, cookie)],
                    details.credentials, details.wait_for_ready, details.compression)

        call = continuation(details, request)
        # shortcut: a streaming call's own cookies are learned when it ends, so
        # the first stream relies on the cookie from the Hello call before it.
        # Completed unary calls run the callback inline.
        add_done_callback = getattr(call, "add_done_callback", None)
        if add_done_callback is not None:
            add_done_callback(lambda done: self._learn(url, done))  # pyright: ignore[reportUnknownLambdaType]
        return call

    def _learn(self, url: str, call: Any) -> None:
        # A call that failed inside an interceptor has no metadata to read.
        initial = call.initial_metadata() or ()
        trailing = call.trailing_metadata() or ()
        self._jar.extract_cookies(
            cast(Any, _Response([*initial, *trailing])), urllib.request.Request(url))

    def intercept_unary_unary(
            self,
            continuation: Callable[[grpc.ClientCallDetails, Any], Any],
            client_call_details: grpc.ClientCallDetails,
            request: Any) -> Any:
        return self._intercept(continuation, client_call_details, request)

    def intercept_unary_stream(
            self,
            continuation: Callable[[grpc.ClientCallDetails, Any], Any],
            client_call_details: grpc.ClientCallDetails,
            request: Any) -> Any:
        return self._intercept(continuation, client_call_details, request)
