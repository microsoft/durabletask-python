# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

import asyncio
import logging
import random
import threading
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from functools import partial
from typing import Any, Self

import grpc
import grpc.aio

# Fully qualified sidecar RPC method paths (as exposed by the gRPC client call
# details) that legitimately block on the server until an instance reaches a
# terminal state. ``DEADLINE_EXCEEDED`` on these is the caller's chosen timeout
# expiring rather than a transport failure, so we do not treat it as one.
LONG_POLL_METHODS = {
    "/TaskHubSidecarService/WaitForInstanceStart",
    "/TaskHubSidecarService/WaitForInstanceCompletion",
}

# Cap the attempt number fed into ``2 ** attempt`` to keep the jitter calculation
# bounded for callers that retry indefinitely; once we hit the cap, the upper
# bound is fully governed by ``cap_seconds``.
_MAX_JITTER_ATTEMPT_EXPONENT = 30


def get_full_jitter_delay_seconds(
        attempt: int,
        *,
        base_seconds: float,
        cap_seconds: float,
) -> float:
    capped_attempt = min(attempt, _MAX_JITTER_ATTEMPT_EXPONENT)
    upper_bound = min(cap_seconds, base_seconds * (2 ** capped_attempt))
    return random.random() * upper_bound


@dataclass(slots=True, kw_only=True)
class FailureTracker:
    """Counts consecutive transport failures with thread-safe mutation.

    The sync ``TaskHubGrpcClient`` is commonly invoked from multiple worker
    threads, so ``record_failure``/``record_success`` need a lock to keep the
    increment-and-compare atomic. The async client only mutates this from a
    single event loop, but the extra lock has negligible cost on that path.
    """

    threshold: int
    consecutive_failures: int = 0
    _lock: threading.Lock = field(
        default_factory=threading.Lock, init=False, repr=False, compare=False
    )

    def record_failure(self) -> bool:
        if self.threshold <= 0:
            return False
        with self._lock:
            self.consecutive_failures += 1
            return self.consecutive_failures >= self.threshold

    def record_success(self) -> None:
        with self._lock:
            self.consecutive_failures = 0


def is_long_poll_deadline(method: str | bytes, status_code: grpc.StatusCode | None) -> bool:
    """Identify caller-selected long-poll deadlines, which are neutral outcomes."""
    if status_code != grpc.StatusCode.DEADLINE_EXCEEDED:
        return False
    if isinstance(method, bytes):  # grpc.aio supplies the encoded path.
        method = method.decode()
    return method in LONG_POLL_METHODS


def is_client_transport_failure(method: str | bytes, status_code: grpc.StatusCode) -> bool:
    """Classify a unary RPC failure.

    ``method`` is the fully qualified gRPC method path (e.g.
    ``/TaskHubSidecarService/WaitForInstanceStart``) so that long-poll RPCs can
    be looked up against :data:`LONG_POLL_METHODS` directly.
    """
    if status_code == grpc.StatusCode.UNAVAILABLE:
        return True
    if status_code == grpc.StatusCode.DEADLINE_EXCEEDED:
        return not is_long_poll_deadline(method, status_code)
    return False


def is_worker_transport_failure(status_code: grpc.StatusCode) -> bool:
    return status_code in {
        grpc.StatusCode.UNAVAILABLE,
        grpc.StatusCode.DEADLINE_EXCEEDED,
    }


class ClientResiliencyInterceptor(grpc.UnaryUnaryClientInterceptor):
    """Tracks unary call outcomes and triggers channel recreation.

    Centralising the resiliency logic here means the client itself does not
    need to wrap every stub call: any unary RPC sent through the intercepted
    channel automatically participates in failure tracking and channel
    recreation, including future RPCs that are added to the service stub.

    The ``on_recreate`` callback is invoked **fire-and-forget** by the owning
    client (it schedules the actual recreate on a daemon thread / asyncio
    task), so this interceptor never blocks the calling thread or event loop
    on DNS, TLS handshake, or any other channel construction work. The
    triggering call's original error propagates to the caller without added
    latency; subsequent calls benefit from the recreated channel.
    """

    def __init__(
            self,
            failure_tracker: FailureTracker,
            on_recreate: Callable[[Self], None],
    ):
        self._failure_tracker = failure_tracker
        self._on_recreate = on_recreate

    def intercept_unary_unary(
            self,
            continuation: Callable[[grpc.ClientCallDetails, Any], Any],
            client_call_details: grpc.ClientCallDetails,
            request: Any) -> Any:
        response = continuation(client_call_details, request)
        error = response.exception()
        self._record_outcome(client_call_details.method, error)
        return response

    def _record_outcome(self, method: str, error: BaseException | None) -> None:
        if error is None:
            self._failure_tracker.record_success()
            return
        status_code = getattr(error, "code", lambda: None)()
        if is_long_poll_deadline(method, status_code):
            return
        if status_code is not None and is_client_transport_failure(method, status_code):
            if self._failure_tracker.record_failure():
                self._on_recreate(self)
        else:
            self._failure_tracker.record_success()


class AsyncClientResiliencyInterceptor(grpc.aio.UnaryUnaryClientInterceptor):
    """Async counterpart of :class:`ClientResiliencyInterceptor`.

    The ``on_recreate`` callback is a *synchronous* function (it schedules an
    ``asyncio.Task`` for the actual recreate); this keeps the original RPC
    error free of any extra latency from DNS / TLS handshake / lock waits and
    guarantees the caller sees its original ``AioRpcError`` rather than an
    exception that happened during recreate scheduling.

    Non-``AioRpcError`` exceptions from the continuation reset the counter (matching the
    sync interceptor's policy, where ``.exception()`` returning a non-RpcError
    falls through to ``record_success``). ``CancelledError`` and other
    non-``Exception`` ``BaseException`` subclasses propagate without bookkeeping,
    which is the correct asyncio convention.
    """

    def __init__(
            self,
            threshold: int,
            on_recreate: Callable[[Self], None],
            logger: logging.Logger,
    ):
        self._failure_tracker = FailureTracker(threshold=threshold)
        self._on_recreate = on_recreate
        self._logger = logger
        self._outcomes: deque[tuple[str | bytes, grpc.aio.UnaryUnaryCall[Any, Any] | grpc.StatusCode]] = deque()
        self._observer: asyncio.Task[None] | None = None

    async def intercept_unary_unary(
            self,
            continuation: Callable[[grpc.aio.ClientCallDetails, Any], Any],
            client_call_details: grpc.aio.ClientCallDetails,
            request: Any) -> Any:
        if self._failure_tracker.threshold == 0:
            return await continuation(client_call_details, request)
        method = client_call_details.method
        try:
            call: grpc.aio.UnaryUnaryCall[Any, Any] = await continuation(client_call_details, request)
        except grpc.aio.AioRpcError as exc:
            self._enqueue_outcome(method, exc.code())
            raise
        except Exception:
            self._enqueue_outcome(method, grpc.StatusCode.UNKNOWN)
            raise

        # A caller interceptor may return a materialized response. gRPC wraps
        # it in an already-done call that doesn't implement add_done_callback.
        if call.done():
            self._enqueue_outcome(method, call)
        else:
            call.add_done_callback(partial(self._enqueue_outcome, method))
        return call

    def _enqueue_outcome(self, method: str | bytes, outcome: grpc.aio.UnaryUnaryCall[Any, Any] | grpc.StatusCode) -> None:
        # Reading a completed call's status is async. Process it in completion
        # order, so an interceptor that raises immediately can't overtake it.
        self._outcomes.append((method, outcome))
        if self._observer is None or self._observer.done():
            self._observer = asyncio.create_task(self._observe_completed())
            self._observer.add_done_callback(self._observer_done)

    def _observer_done(self, observer: asyncio.Task[None]) -> None:
        if self._observer is observer:
            self._observer = None
        if not observer.cancelled() and (error := observer.exception()) is not None:
            self._logger.error("Could not record a completed gRPC call", exc_info=error)

    async def _observe_completed(self) -> None:
        while self._outcomes:
            method, outcome = self._outcomes.popleft()
            if isinstance(outcome, grpc.StatusCode):
                status = outcome
            else:
                try:
                    status = await outcome.code()
                    if status is grpc.StatusCode.CANCELLED:
                        # Only awaiting the finished call distinguishes local
                        # cancellation from a peer's CANCELLED response.
                        await outcome
                except grpc.aio.AioRpcError as exc:
                    status = exc.code()
                except asyncio.CancelledError:
                    if (observer := asyncio.current_task()) is not None and observer.cancelling():
                        raise
                    continue
                except Exception:
                    self._logger.exception("Could not read the status of a completed gRPC call")
                    continue
            if is_long_poll_deadline(method, status):
                continue
            if is_client_transport_failure(method, status):
                if self._failure_tracker.record_failure():
                    self._on_recreate(self)
            else:
                self._failure_tracker.record_success()
