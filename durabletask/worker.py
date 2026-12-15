# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

import asyncio
import contextvars
import inspect
import itertools
import json
import logging
import os
import queue
import time
from collections.abc import Callable, Coroutine, Generator, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from threading import Condition, Event, Lock, Thread
from types import CoroutineType, GeneratorType
from enum import Enum
from functools import partial
from typing import Any, Self, TypeVar, cast, overload
import uuid
from packaging.version import InvalidVersion, parse

import grpc
from google.protobuf import empty_pb2

from durabletask.grpc_options import (
    GrpcChannelOptions,
    GrpcWorkerResiliencyOptions,
)
from durabletask.exception_properties import ExceptionPropertiesProvider
from durabletask.entities.entity_operation_failed_exception import EntityOperationFailedException
from durabletask.internal import helpers
from durabletask.internal.entity_state_shim import StateShim
from durabletask.internal.helpers import new_timestamp
from durabletask.entities import DurableEntity, EntityLock, EntityInstanceId, EntityContext
from durabletask.internal.json_encode_output_exception import JsonEncodeOutputException
from durabletask.internal.orchestration_entity_context import OrchestrationEntityContext
import durabletask.internal.helpers as ph
import durabletask.internal.exceptions as pe
import durabletask.internal.orchestrator_service_pb2 as pb
import durabletask.internal.orchestrator_service_pb2_grpc as stubs
import durabletask.internal.shared as shared
import durabletask.internal.tracing as tracing
import durabletask.internal.type_discovery as type_discovery
from durabletask.internal.grpc_resiliency import (
    FailureTracker,
    get_full_jitter_delay_seconds,
    is_worker_transport_failure,
)
from durabletask.payload import helpers as payload_helpers
from durabletask import task
from durabletask.internal.grpc_cookies import create_cookie_interceptor
from durabletask.internal.grpc_interceptor import DefaultClientInterceptorImpl
from durabletask.internal.asyncio_loop import DurableEventLoop
from durabletask.payload.store import PayloadStore
from durabletask.serialization import DataConverter, JsonDataConverter

TInput = TypeVar("TInput")
TOutput = TypeVar("TOutput")
T = TypeVar("T")
DATETIME_STRING_FORMAT = '%Y-%m-%dT%H:%M:%S.%fZ'
DEFAULT_MAXIMUM_TIMER_INTERVAL = timedelta(days=3)
_STREAM_CLOSED_SENTINEL = object()
_SETTLEMENT_DRAIN_SECONDS = 30.0
_WorkItem = tuple[Callable[..., Any], Callable[..., Any], tuple[Any, ...], dict[str, Any]]


class ConcurrencyOptions:
    """Configuration options for controlling concurrency of different work item types and the thread pool size.

    This class provides fine-grained control over concurrent processing limits for
    activities, orchestrations and the thread pool size.
    """

    def __init__(
            self,
            maximum_concurrent_activity_work_items: int | None = None,
            maximum_concurrent_orchestration_work_items: int | None = None,
            maximum_concurrent_entity_work_items: int | None = None,
            maximum_thread_pool_workers: int | None = None,
    ):
        """Initialize concurrency options.

        Args:
            maximum_concurrent_activity_work_items: Maximum number of activity work items
                that can be processed concurrently. Defaults to 100 * processor_count.
            maximum_concurrent_orchestration_work_items: Maximum number of orchestration work items
                that can be processed concurrently. Defaults to 100 * processor_count.
            maximum_thread_pool_workers: Maximum number of thread pool workers to use.
        """
        processor_count = os.cpu_count() or 1
        default_concurrency = 100 * processor_count
        # see https://docs.python.org/3/library/concurrent.futures.html
        default_max_workers = processor_count + 4

        self.maximum_concurrent_activity_work_items = (
            maximum_concurrent_activity_work_items
            if maximum_concurrent_activity_work_items is not None
            else default_concurrency
        )

        self.maximum_concurrent_orchestration_work_items = (
            maximum_concurrent_orchestration_work_items
            if maximum_concurrent_orchestration_work_items is not None
            else default_concurrency
        )

        self.maximum_concurrent_entity_work_items = (
            maximum_concurrent_entity_work_items
            if maximum_concurrent_entity_work_items is not None
            else default_concurrency
        )

        self.maximum_thread_pool_workers = (
            maximum_thread_pool_workers
            if maximum_thread_pool_workers is not None
            else default_max_workers
        )


class VersionMatchStrategy(Enum):
    """Enumeration for version matching strategies."""

    NONE = 1
    STRICT = 2
    CURRENT_OR_OLDER = 3


class VersionFailureStrategy(Enum):
    """Enumeration for version failure strategies."""

    REJECT = 1
    FAIL = 2


class _WorkItemStreamOutcome(Enum):
    SHUTDOWN = "shutdown"
    GRACEFUL_CLOSE_BEFORE_FIRST_MESSAGE = "graceful_close_before_first_message"
    GRACEFUL_CLOSE_AFTER_MESSAGE = "graceful_close_after_message"
    SILENT_DISCONNECT = "silent_disconnect"


class _WorkItemStreamRecovery:
    """Settlement and drain state for one GetWorkItems call, never its replacement."""

    def __init__(self, inbox: queue.Queue[Any], consecutive_failures: int):
        self._inbox: queue.Queue[Any] | None = inbox
        self.stop_reading = Event()
        self.consecutive_failures = consecutive_failures
        self.reconnect_attempt = 0
        self._condition = Condition()
        self._running = 0
        self._retired = False
        self._drain_deadline: float | None = None

    @property
    def draining(self) -> bool:
        with self._condition:
            return self._drain_deadline is not None

    def try_start(self) -> bool:
        with self._condition:
            if self.stop_reading.is_set():
                return False
            self._running += 1
            return True

    def finish_item(self) -> None:
        with self._condition:
            self._running -= 1
            if self._running == 0 and self._drain_deadline is not None:
                self._condition.notify()

    def drain(self) -> bool:
        with self._condition:
            assert self._drain_deadline is not None
            remaining = max(0.0, self._drain_deadline - time.monotonic())
            drained = self._condition.wait_for(lambda: self._running == 0, remaining)
            self._retired = True
            return drained

    def request(self) -> None:
        with self._condition:
            if self._inbox is not None:
                # Keep this reconnect's delay even if a sibling settles during
                # the drain and resets the backoff for the next stream.
                self.consecutive_failures += 1
                self.reconnect_attempt = self.consecutive_failures
                self._drain_deadline = time.monotonic() + _SETTLEMENT_DRAIN_SECONDS
                self.stop_reading.set()
                self._inbox.put(_STREAM_CLOSED_SENTINEL)  # Wake a blocked dispatcher.
                self._inbox = None

    def on_silent_disconnect(self) -> None:
        with self._condition:
            if not self.stop_reading.is_set():
                self.stop_reading.set()
                self._retired = True
                self._inbox = None  # A late settlement failure cannot start a drain.

    def settle(self, rpc: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        try:
            result = rpc(*args, **kwargs)
        except BaseException:
            # Even NOT_FOUND can come from hub routing/access checks rather
            # than a stale delivery token. Do not infer ownership loss from it.
            self.request()
            raise
        if self.consecutive_failures:
            with self._condition:
                if not self._retired:
                    self.consecutive_failures = 0
        return result


def _receive_work_item(inbox: queue.Queue[Any], timeout: float | None, owner: _WorkItemStreamRecovery | None) -> Any:
    try:
        return inbox.get(timeout=timeout)
    except queue.Empty:
        # Arbitrate at expiry, before handing control back to the dispatcher.
        # This timer bounds the inbox wait, not the blocking gRPC read.
        if owner is not None:
            owner.on_silent_disconnect()
        raise


class _SettlementTrackingStub:
    """Observe the six settlement RPCs on this stream without changing dispatch handler signatures."""

    def __init__(self, stub: Any, owner: _WorkItemStreamRecovery):
        self._stub = stub
        self.CompleteOrchestratorTask = partial(owner.settle, stub.CompleteOrchestratorTask)
        self.CompleteActivityTask = partial(owner.settle, stub.CompleteActivityTask)
        self.CompleteEntityTask = partial(owner.settle, stub.CompleteEntityTask)
        self.AbandonTaskOrchestratorWorkItem = partial(owner.settle, stub.AbandonTaskOrchestratorWorkItem)
        self.AbandonTaskActivityWorkItem = partial(owner.settle, stub.AbandonTaskActivityWorkItem)
        self.AbandonTaskEntityWorkItem = partial(owner.settle, stub.AbandonTaskEntityWorkItem)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._stub, name)


@dataclass
class _TrackedChannelState:
    channel: Any
    ref_count: int = 0
    close_when_released: bool = False


class _InFlightChannelTracker:
    def __init__(self):
        self._lock = Lock()
        # Keyed on the channel itself; gRPC channels are hashable by identity
        # and we keep a strong reference via _TrackedChannelState so reuse-after-
        # GC isn't a concern. Using the channel directly (instead of ``id()``)
        # makes the invariant local to this class rather than something a
        # reader has to verify by tracing _TrackedChannelState lifetimes.
        self._states: dict[Any, _TrackedChannelState] = {}

    def acquire(self, channel: Any):
        with self._lock:
            state = self._states.get(channel)
            if state is None:
                state = _TrackedChannelState(channel=channel)
                self._states[channel] = state
            state.ref_count += 1

        released = False

        def release() -> None:
            nonlocal released
            if released:
                return
            released = True

            channel_to_close = None
            with self._lock:
                state = self._states.get(channel)
                if state is None:
                    return

                state.ref_count -= 1
                if state.ref_count == 0:
                    if state.close_when_released:
                        channel_to_close = state.channel
                    del self._states[channel]

            if channel_to_close is not None:
                self._close_channel(channel_to_close)

        return release

    def retire(self, channel: Any) -> None:
        channel_to_close = None
        with self._lock:
            state = self._states.get(channel)
            if state is None:
                channel_to_close = channel
            else:
                state.close_when_released = True

        if channel_to_close is not None:
            self._close_channel(channel_to_close)

    @staticmethod
    def _close_channel(channel: Any) -> None:
        try:
            channel.close()
        except Exception:
            logging.debug("Ignoring channel close failure during worker cleanup.", exc_info=True)


class VersioningOptions:
    """Configuration options for orchestrator and activity versioning.

    This class provides options to control how versioning is handled for orchestrators
    and activities, including whether to use the default version and how to compare versions.
    """

    version: str | None = None
    default_version: str | None = None
    match_strategy: VersionMatchStrategy | None = None
    failure_strategy: VersionFailureStrategy | None = None

    def __init__(self, version: str | None = None,
                 default_version: str | None = None,
                 match_strategy: VersionMatchStrategy | None = None,
                 failure_strategy: VersionFailureStrategy | None = None
                 ):
        """Initialize versioning options.

        Args:
            version: The version of orchestrations that the worker can work on.
            default_version: The default version that will be used for starting new sub-orchestrations.
            match_strategy: The versioning strategy for the Durable Task worker.
            failure_strategy: The versioning failure strategy for the Durable Task worker.
        """
        self.version = version
        self.default_version = default_version
        self.match_strategy = match_strategy
        self.failure_strategy = failure_strategy


# Sentinel object used to distinguish "auto-generate filters" from "clear filters (None)".
_AUTO_GENERATE_FILTERS = object()


@dataclass(frozen=True)
class OrchestrationWorkItemFilter:
    """Specifies a filter for orchestration work items."""

    name: str
    """The name of the orchestration to filter."""
    versions: list[str] = field(default_factory=list[str])
    """Optional list of versions to filter."""


@dataclass(frozen=True)
class ActivityWorkItemFilter:
    """Specifies a filter for activity work items."""

    name: str
    """The name of the activity to filter."""
    versions: list[str] = field(default_factory=list[str])
    """Optional list of versions to filter."""


@dataclass(frozen=True)
class EntityWorkItemFilter:
    """Specifies a filter for entity work items.

    The name is normalized to lowercase to match entity registration
    and instance ID conventions.
    """

    name: str
    """The name of the entity to filter."""

    def __post_init__(self):
        EntityInstanceId.validate_entity_name(self.name)
        object.__setattr__(self, 'name', self.name.lower())


@dataclass(frozen=True)
class WorkItemFilters:
    """Work item filters for a Durable Task Worker.

    These filters are passed to the backend and only work items matching the
    filters will be processed by the worker. If no filters are provided, the
    worker will process all work items.

    By default, no filters are applied. Call
    :meth:`TaskHubGrpcWorker.use_work_item_filters` to enable filtering.
    """

    orchestrations: list[OrchestrationWorkItemFilter] = field(default_factory=list[OrchestrationWorkItemFilter])
    """List of orchestration filters."""
    activities: list[ActivityWorkItemFilter] = field(default_factory=list[ActivityWorkItemFilter])
    """List of activity filters."""
    entities: list[EntityWorkItemFilter] = field(default_factory=list[EntityWorkItemFilter])
    """List of entity filters."""

    @classmethod
    def _from_registry(cls, registry: '_Registry') -> 'WorkItemFilters':
        """Auto-generate work item filters from the task registry."""
        versions: list[str] = []
        v = registry.versioning
        if v and v.match_strategy == VersionMatchStrategy.STRICT and v.version:
            versions = [v.version]

        orchestrations = [
            OrchestrationWorkItemFilter(name=name, versions=list(versions))
            for name in registry.orchestrators
        ]
        activities = [
            ActivityWorkItemFilter(name=name, versions=list(versions))
            for name in registry.activities
        ]
        entities = [
            EntityWorkItemFilter(name=name)
            for name in registry.entities
        ]
        return cls(
            orchestrations=orchestrations,
            activities=activities,
            entities=entities,
        )

    def _to_grpc(self) -> pb.WorkItemFilters:
        """Convert to a gRPC WorkItemFilters message."""
        grpc_filters = pb.WorkItemFilters()
        for f in self.orchestrations:
            grpc_filters.orchestrations.append(
                pb.OrchestrationFilter(name=f.name, versions=f.versions)
            )
        for f in self.activities:
            grpc_filters.activities.append(
                pb.ActivityFilter(name=f.name, versions=f.versions)
            )
        for f in self.entities:
            grpc_filters.entities.append(
                pb.EntityFilter(name=f.name)
            )
        return grpc_filters


class _Registry:
    orchestrators: dict[str, task.Orchestrator[Any, Any]]
    activities: dict[str, task.Activity[Any, Any]]
    entities: dict[str, task.Entity[Any, Any]]
    versioning: VersioningOptions | None = None

    def __init__(self):
        self.orchestrators = {}
        self._orchestrator_kinds: dict[str, tuple[task.Orchestrator[Any, Any], bool]] = {}
        self.activities = {}
        self.entities = {}

    def add_orchestrator(self, fn: task.Orchestrator[TInput, TOutput]) -> str:
        if fn is None:
            raise ValueError("An orchestrator function argument is required.")

        name = task.get_name(fn)
        self.add_named_orchestrator(name, fn)
        return name

    def add_named_orchestrator(self, name: str, fn: task.Orchestrator[TInput, TOutput]) -> None:
        if not name:
            raise ValueError("A non-empty orchestrator name is required.")
        if name in self.orchestrators:
            raise ValueError(f"A '{name}' orchestrator already exists.")

        # Classify once so wrapper problems surface at registration, not dispatch.
        is_async = shared.is_async_callable(fn)
        self.orchestrators[name] = fn
        self._orchestrator_kinds[name] = (fn, is_async)

    def get_orchestrator(self, name: str) -> task.Orchestrator[Any, Any] | None:
        return self.orchestrators.get(name)

    def is_async_orchestrator(self, name: str, fn: task.Orchestrator[Any, Any]) -> bool:
        kind = self._orchestrator_kinds.get(name)
        if kind is not None and kind[0] is fn:
            return kind[1]
        return shared.is_async_callable(fn)

    def add_activity(self, fn: task.Activity[TInput, TOutput]) -> str:
        if fn is None:
            raise ValueError("An activity function argument is required.")

        name = task.get_name(fn)
        self.add_named_activity(name, fn)
        return name

    def add_named_activity(self, name: str, fn: task.Activity[TInput, TOutput]) -> None:
        if not name:
            raise ValueError("A non-empty activity name is required.")
        if name in self.activities:
            raise ValueError(f"A '{name}' activity already exists.")

        self.activities[name] = fn

    def get_activity(self, name: str) -> task.Activity[Any, Any] | None:
        return self.activities.get(name)

    def add_entity(self, fn: task.Entity[Any, Any], name: str | None = None) -> str:
        if fn is None:
            raise ValueError("An entity function argument is required.")

        if name is None:
            name = task.get_entity_name(fn)

        self.add_named_entity(name, fn)
        return name

    def add_named_entity(self, name: str, fn: task.Entity[Any, Any]) -> None:
        name = name.lower()
        EntityInstanceId.validate_entity_name(name)
        if name in self.entities:
            raise ValueError(f"A '{name}' entity already exists.")

        self.entities[name] = fn

    def get_entity(self, name: str) -> task.Entity[Any, Any] | None:
        return self.entities.get(name)


class OrchestratorNotRegisteredError(ValueError):
    """Raised when attempting to start an orchestration that is not registered"""

    pass


class ActivityNotRegisteredError(ValueError):
    """Raised when attempting to call an activity that is not registered"""

    pass


class EntityNotRegisteredError(ValueError):
    """Raised when attempting to call an entity that is not registered"""

    pass


class TaskHubGrpcWorker:
    """A gRPC-based worker for processing durable task orchestrations and activities.

    This worker connects to a Durable Task backend service via gRPC to receive and process
    work items including orchestration functions and activity functions. It provides
    concurrent execution capabilities with configurable limits and automatic retry handling.

    The worker manages the complete lifecycle:
    - Registers orchestrator and activity functions
    - Connects to the gRPC backend service
    - Receives work items and executes them concurrently
    - Handles failures, retries, and state management
    - Provides logging and monitoring capabilities

    Args:
        host_address (str | None, optional): The gRPC endpoint address of the backend service.
            Defaults to the value from environment variables or localhost.
        metadata (list[tuple[str, str]] | None, optional): gRPC metadata to include with
            requests. Used for authentication and routing. Defaults to None.
        log_handler (logging.Handler | None, optional): Deprecated custom logging
            handler for worker logs. Use ``logger`` instead.
        log_formatter (logging.Formatter | None, optional): Deprecated custom log
            formatter. Use ``logger`` instead.
        logger (logging.Logger | None, optional): Caller-configured logger for
            worker logs. It cannot be combined with ``log_handler`` or
            ``log_formatter``; doing so raises ``ValueError``.
        secure_channel (bool, optional): Whether to use a secure gRPC channel (TLS).
            Defaults to False.
        channel (grpc.Channel | None, optional): Pre-configured gRPC channel to use.
            If set, host address, secure_channel, interceptors, and channel_options
            are ignored when creating connections.
        interceptors (Sequence[shared.ClientInterceptor] | None, optional): Custom gRPC
            interceptors to apply to the channel. Defaults to None.
        channel_options (GrpcChannelOptions | None, optional): Extra low-level gRPC
            channel configuration including retry/service config options.
        resiliency_options (GrpcWorkerResiliencyOptions | None, optional): Worker-side
            gRPC resiliency settings retained for reconnect handling.
        concurrency_options (ConcurrencyOptions | None, optional): Configuration for
            controlling worker concurrency limits. If None, default settings are used.
        exception_properties_provider (ExceptionPropertiesProvider | None, optional):
            Extracts portable custom properties from exceptions reported by this worker.
        emit_trace_spans (bool, optional): Whether the worker emits Durable Task
            lifecycle spans. Set to ``False`` when the host owns those spans; the
            worker will still make inbound trace context current during user-code
            execution. Defaults to ``True``.

    Attributes:
        concurrency_options (ConcurrencyOptions): The current concurrency configuration.

    Example:
        Basic worker setup:

        >>> from durabletask.worker import TaskHubGrpcWorker, ConcurrencyOptions
        >>>
        >>> # Create worker with custom concurrency settings
        >>> concurrency = ConcurrencyOptions(
        ...     maximum_concurrent_activity_work_items=50,
        ...     maximum_concurrent_orchestration_work_items=20
        ... )
        >>> worker = TaskHubGrpcWorker(
        ...     host_address="localhost:4001",
        ...     concurrency_options=concurrency
        ... )
        >>>
        >>> # Register functions
        >>> @worker.add_orchestrator
        ... def my_orchestrator(context, input):
        ...     result = yield context.call_activity("my_activity", input="hello")
        ...     return result
        >>>
        >>> @worker.add_activity
        ... def my_activity(context, input):
        ...     return f"Processed: {input}"
        >>>
        >>> # Start the worker
        >>> worker.start()
        >>> # ... worker runs in background thread
        >>> worker.stop()

        Using as context manager:

        >>> with TaskHubGrpcWorker() as worker:
        ...     worker.add_orchestrator(my_orchestrator)
        ...     worker.add_activity(my_activity)
        ...     worker.start()
        ...     # Worker automatically stops when exiting context

    Raises:
        RuntimeError: If attempting to add orchestrators/activities while the worker is running,
            or if starting a worker that is already running.
        OrchestratorNotRegisteredError: If an orchestration work item references an
            unregistered orchestrator function.
        ActivityNotRegisteredError: If an activity work item references an unregistered
            activity function.
    """

    _response_stream: Any | None = None
    _interceptors: list[shared.ClientInterceptor] | None = None
    _default_reconnect_on_unconfirmed_outcome = False

    def __init__(
            self,
            *,
            host_address: str | None = None,
            metadata: list[tuple[str, str]] | None = None,
            log_handler: logging.Handler | None = None,
            log_formatter: logging.Formatter | None = None,
            logger: logging.Logger | None = None,
            channel: grpc.Channel | None = None,
            secure_channel: bool = False,
            interceptors: Sequence[shared.ClientInterceptor] | None = None,
            channel_options: GrpcChannelOptions | None = None,
            resiliency_options: GrpcWorkerResiliencyOptions | None = None,
            concurrency_options: ConcurrencyOptions | None = None,
            maximum_timer_interval: timedelta | None = DEFAULT_MAXIMUM_TIMER_INTERVAL,
            payload_store: PayloadStore | None = None,
            data_converter: DataConverter | None = None,
            exception_properties_provider: ExceptionPropertiesProvider | None = None,
            emit_trace_spans: bool = True,
    ):
        self._registry = _Registry()
        # Shared by every entity batch this worker processes so that reflected
        # entity method signatures are computed once instead of per operation.
        self._entity_method_cache = _EntityMethodSignatureCache()
        self._host_address = (
            host_address if host_address else shared.get_default_host_address()
        )
        self._logger = shared.get_logger("worker", log_handler, log_formatter, logger)
        self._shutdown = Event()
        self._is_running = False
        self._channel = channel
        self._data_converter = data_converter if data_converter is not None else JsonDataConverter()
        # The SDK owns (and may recreate) the gRPC channel only when the caller
        # did not provide one. Mirrors ``TaskHubGrpcClient._owns_channel`` so
        # both files use the same name for the same concept.
        self._owns_channel = channel is None
        self._secure_channel = secure_channel
        self._payload_store = payload_store
        self._exception_properties_provider = exception_properties_provider
        self._emit_trace_spans = emit_trace_spans
        self._channel_options = channel_options
        self._resiliency_options = (
            resiliency_options
            if resiliency_options is not None
            else GrpcWorkerResiliencyOptions()
        )

        # Use provided concurrency options or create default ones
        self._concurrency_options = (
            concurrency_options
            if concurrency_options is not None
            else ConcurrencyOptions()
        )

        # Determine the interceptors to use
        if interceptors is not None:
            self._interceptors = list(interceptors)
            if metadata:
                self._interceptors.append(DefaultClientInterceptorImpl(metadata))
        elif metadata:
            self._interceptors = [DefaultClientInterceptorImpl(metadata)]
        else:
            self._interceptors = None
        # What the SDK builds its own channels with: the caller's interceptors
        # plus one cookie jar per worker, shared by every channel it creates.
        # The jar goes last so it also sees the caller's metadata, and it is
        # never given to a caller-provided channel.
        self._channel_interceptors: list[shared.ClientInterceptor] = list(self._interceptors or [])
        if self._owns_channel:
            cookies = create_cookie_interceptor(self._host_address, secure_channel, self._channel_options, self._logger)
            if cookies is not None:
                self._channel_interceptors.append(cookies)

        self._async_worker_manager = _AsyncWorkerManager(self._concurrency_options, self._logger)
        self._async_activity_loop = _AsyncActivityLoop()
        self._maximum_timer_interval = maximum_timer_interval
        self._work_item_filters: WorkItemFilters | None = None
        self._auto_generate_work_item_filters: bool = False
        self._runLoop: Thread | None = None
        # Extra worker capabilities advertised to the backend in
        # GetWorkItemsRequest (in addition to ones derived from worker state such
        # as LARGE_PAYLOADS). A feature-enablement helper like
        # TaskHubGrpcWorker.configure_scheduled_tasks registers its own here.
        self._capabilities: set[int] = set()

    @property
    def concurrency_options(self) -> ConcurrencyOptions:
        """Get the current concurrency options for this worker."""
        return self._concurrency_options

    @property
    def maximum_timer_interval(self) -> timedelta | None:
        """Get the configured maximum timer interval for long timer chunking."""
        return self._maximum_timer_interval

    @property
    def emit_trace_spans(self) -> bool:
        """Return whether this worker emits Durable Task lifecycle spans."""
        return self._emit_trace_spans

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: object) -> None:
        self.stop()

    def _classify_stream_outcome(
            self,
            *,
            saw_message: bool,
            timed_out: bool,
    ) -> _WorkItemStreamOutcome:
        if timed_out:
            return _WorkItemStreamOutcome.SILENT_DISCONNECT
        if saw_message:
            return _WorkItemStreamOutcome.GRACEFUL_CLOSE_AFTER_MESSAGE
        return _WorkItemStreamOutcome.GRACEFUL_CLOSE_BEFORE_FIRST_MESSAGE

    def _should_count_worker_failure(
            self,
            status_code: grpc.StatusCode,
    ) -> bool:
        return is_worker_transport_failure(status_code)

    def add_orchestrator(self, fn: task.Orchestrator[TInput, TOutput]) -> str:
        """Registers an orchestrator function with the worker."""
        if self._is_running:
            raise RuntimeError(
                "Orchestrators cannot be added while the worker is running."
            )
        return self._registry.add_orchestrator(fn)

    def add_activity(self, fn: task.Activity[Any, Any]) -> str:
        """Registers an activity function with the worker."""
        if self._is_running:
            raise RuntimeError(
                "Activities cannot be added while the worker is running."
            )
        return self._registry.add_activity(fn)

    def add_entity(self, fn: task.Entity[Any, Any], name: str | None = None) -> str:
        """Registers an entity function with the worker."""
        if self._is_running:
            raise RuntimeError(
                "Entities cannot be added while the worker is running."
            )
        return self._registry.add_entity(fn, name)

    def add_capability(self, capability: int) -> None:
        """Advertise a worker capability to the backend in ``GetWorkItemsRequest``.

        Most users do not call this directly; feature-enablement helpers such as
        :meth:`TaskHubGrpcWorker.configure_scheduled_tasks` use it to advertise
        the capabilities (``pb.WORKER_CAPABILITY_*``) their feature relies on.
        """
        if self._is_running:
            raise RuntimeError(
                "Capabilities cannot be added while the worker is running."
            )
        self._capabilities.add(capability)

    def configure_scheduled_tasks(self) -> None:
        """Enable scheduled tasks support on this worker.

        Registers the schedule entity and operation orchestrator and advertises
        the scheduled-tasks capability to the backend. Call this before starting
        the worker. Schedules are then managed from the client via
        :class:`durabletask.scheduled.ScheduledTaskClient`.
        """
        if self._is_running:
            raise RuntimeError(
                "Scheduled tasks cannot be configured while the worker is running."
            )
        # Imported lazily to avoid a circular import: durabletask.scheduled
        # imports from durabletask.worker.
        from durabletask.scheduled.orchestrator import (
            execute_schedule_operation_orchestrator,
        )
        from durabletask.scheduled.schedule_entity import ENTITY_NAME, Schedule

        self.add_entity(Schedule, ENTITY_NAME)
        self.add_orchestrator(execute_schedule_operation_orchestrator)
        self.add_capability(pb.WORKER_CAPABILITY_SCHEDULED_TASKS)

    def use_versioning(self, version: VersioningOptions) -> None:
        """Initializes versioning options for sub-orchestrators and activities."""
        if self._is_running:
            raise RuntimeError("Cannot set default version while the worker is running.")
        self._registry.versioning = version

    @overload
    def use_work_item_filters(self) -> None:
        ...

    @overload
    def use_work_item_filters(self, filters: WorkItemFilters) -> None:
        ...

    @overload
    def use_work_item_filters(self, filters: None) -> None:
        ...

    def use_work_item_filters(
        self,
        filters: WorkItemFilters | None | object = _AUTO_GENERATE_FILTERS,
    ) -> None:
        """Configures work item filters for the worker.

        Work item filters tell the backend which orchestrations, activities,
        and entities this worker can handle. When enabled, only matching work
        items are dispatched to this worker.

        By default no filters are applied and the worker processes all work
        items. Calling this method enables filtering.

        Args:
            filters: The filters to apply. If omitted (default), filters are
                auto-generated from registered orchestrations, activities, and
                entities at :meth:`start` time. Pass a :class:`WorkItemFilters`
                instance to provide explicit filters. Pass ``None`` to clear
                any previously configured filters.
        """
        if self._is_running:
            raise RuntimeError(
                "Work item filters cannot be changed while the worker is running."
            )
        if filters is _AUTO_GENERATE_FILTERS:
            self._auto_generate_work_item_filters = True
            self._work_item_filters = None
        elif filters is None:
            self._auto_generate_work_item_filters = False
            self._work_item_filters = None
        elif isinstance(filters, WorkItemFilters):
            self._auto_generate_work_item_filters = False
            self._work_item_filters = filters
        else:
            raise TypeError(
                "filters must be a WorkItemFilters instance, None, or omitted."
            )

    def start(self):
        """Starts the worker on a background thread and begins listening for work items."""
        if self._is_running:
            raise RuntimeError("The worker is already running.")

        # Auto-generate work item filters from registry if opted in
        if self._auto_generate_work_item_filters:
            self._work_item_filters = WorkItemFilters._from_registry(self._registry)  # pyright: ignore[reportPrivateUsage]

        self._shutdown.clear()

        def run_loop() -> None:
            asyncio.run(self._async_run_loop())

        self._logger.info(f"Starting gRPC worker that connects to {self._host_address}")
        self._runLoop = Thread(target=run_loop)
        self._runLoop.start()
        self._is_running = True

    async def _async_run_loop(self) -> None:
        self._async_worker_manager.prepare_for_run()
        worker_task = asyncio.create_task(self._async_worker_manager.run())
        current_channel: grpc.Channel | None = self._channel
        current_stub: Any | None = None
        current_reader_thread: Thread | None = None
        conn_retry_count = 0
        recover_settlements = self._resiliency_options.reconnect_on_unconfirmed_outcome
        if recover_settlements is None:
            recover_settlements = self._default_reconnect_on_unconfirmed_outcome
        recovery: _WorkItemStreamRecovery | None = None
        failure_tracker = FailureTracker(
            threshold=self._resiliency_options.channel_recreate_failure_threshold,
        )
        in_flight_channel_tracker = _InFlightChannelTracker()

        def get_reconnect_delay_seconds(attempt: int) -> float:
            return get_full_jitter_delay_seconds(
                attempt,
                base_seconds=self._resiliency_options.reconnect_backoff_base_seconds,
                cap_seconds=self._resiliency_options.reconnect_backoff_cap_seconds,
            )

        def create_fresh_connection() -> None:
            nonlocal current_channel, current_stub, conn_retry_count
            current_stub = None
            try:
                if current_channel is None:
                    current_channel = shared.get_grpc_channel(
                        self._host_address,
                        self._secure_channel,
                        self._channel_interceptors,
                        channel_options=self._channel_options,
                    )
                current_stub = stubs.TaskHubSidecarServiceStub(current_channel)
                hello_timeout = self._resiliency_options.hello_timeout_seconds
                current_stub.Hello(empty_pb2.Empty(), timeout=hello_timeout)
                conn_retry_count = 0
                self._logger.info(f"Created fresh connection to {self._host_address}")
            except Exception as e:
                self._logger.warning(f"Failed to create connection: {e}")
                current_stub = None
                raise

        def wrap_with_release(
                handler: Callable[..., Any],
                release: Callable[[], None],
                owner: _WorkItemStreamRecovery | None,
                hand_off_on_error: bool = False,
        ) -> Callable[..., Any]:
            @contextmanager
            def admission() -> Generator[bool, None, None]:
                # Check when the handler starts, not at queue submission: a
                # saturated pool can start it after its stream drains.
                if owner is not None and not owner.try_start():
                    release()
                    yield False
                    return
                release_on_exit = True
                try:
                    yield True
                except Exception:
                    # Keep the channel available for the manager's abandonment
                    # handler. It too must pass admission before using the token.
                    release_on_exit = not hand_off_on_error
                    raise
                finally:
                    if owner is not None:
                        owner.finish_item()
                    if release_on_exit:
                        release()

            if inspect.iscoroutinefunction(handler):
                # Keep coroutine handlers recognizable as such, so the worker
                # manager awaits them instead of calling them from the thread pool.
                async def wrapped_async(*args: Any, **kwargs: Any) -> Any:
                    with admission() as admitted:
                        if admitted:
                            return await handler(*args, **kwargs)

                return wrapped_async

            def wrapped(*args: Any, **kwargs: Any) -> Any:
                with admission() as admitted:
                    if admitted:
                        return handler(*args, **kwargs)

            return wrapped

        def submit_work_item(
                submit_func: Callable[..., None],
                handler: Callable[..., Any],
                cancellation_handler: Callable[..., Any],
                request: Any,
                stub: Any,
                completion_token: Any,
                channel: grpc.Channel,
        ) -> None:
            release = in_flight_channel_tracker.acquire(channel)
            try:
                submit_func(
                    wrap_with_release(handler, release, recovery, hand_off_on_error=True),
                    wrap_with_release(cancellation_handler, release, recovery),
                    request,
                    stub,
                    completion_token,
                )
            except Exception:
                release()
                raise

        def invalidate_connection(
                *,
                recreate_channel: bool = False,
                close_channel: bool = False,
        ):
            nonlocal current_channel, current_stub, current_reader_thread
            # Cancel the response stream first to signal the reader thread to stop
            if self._response_stream is not None:
                try:
                    self._response_stream.cancel()
                except Exception:
                    pass
                self._response_stream = None

            # Wait for the reader thread to finish
            if current_reader_thread is not None:
                try:
                    current_reader_thread.join(timeout=2)
                    if current_reader_thread.is_alive():
                        self._logger.warning("Stream reader thread did not shut down gracefully")
                except Exception:
                    pass
                current_reader_thread = None

            if (
                    current_channel is not None
                    and self._owns_channel
                    and (recreate_channel or close_channel)
            ):
                in_flight_channel_tracker.retire(current_channel)
                current_channel = None
            current_stub = None

        def should_invalidate_connection(rpc_error: grpc.RpcError) -> bool:
            error_code = rpc_error.code()  # type: ignore
            connection_level_errors = {
                grpc.StatusCode.UNAVAILABLE,
                grpc.StatusCode.DEADLINE_EXCEEDED,
                grpc.StatusCode.CANCELLED,
                grpc.StatusCode.UNAUTHENTICATED,
                grpc.StatusCode.ABORTED,
            }
            return error_code in connection_level_errors

        while not self._shutdown.is_set():
            if current_stub is None:
                try:
                    create_fresh_connection()
                except Exception as ex:
                    recreate_channel = False
                    if isinstance(ex, grpc.RpcError):
                        error_code = ex.code()  # type: ignore
                        if self._should_count_worker_failure(error_code):
                            recreate_channel = (
                                failure_tracker.record_failure()
                                and self._owns_channel
                            )
                    invalidate_connection(recreate_channel=recreate_channel)
                    conn_retry_count += 1
                    delay = get_reconnect_delay_seconds(conn_retry_count)
                    self._logger.warning(
                        f"Connection failed, retrying in {delay:.2f} seconds (attempt {conn_retry_count})"
                    )
                    if self._shutdown.wait(delay):
                        break
                    continue
            try:
                assert current_stub is not None
                assert current_channel is not None
                stub = current_stub
                channel = current_channel
                capabilities: list[Any] = []
                if self._payload_store is not None:
                    capabilities.append(pb.WORKER_CAPABILITY_LARGE_PAYLOADS)
                capabilities.extend(sorted(self._capabilities))
                get_work_items_request = pb.GetWorkItemsRequest(
                    maxConcurrentOrchestrationWorkItems=self._concurrency_options.maximum_concurrent_orchestration_work_items,
                    maxConcurrentActivityWorkItems=self._concurrency_options.maximum_concurrent_activity_work_items,
                    capabilities=capabilities,
                )
                if self._work_item_filters is not None:
                    get_work_items_request.workItemFilters.CopyFrom(
                        self._work_item_filters._to_grpc()  # pyright: ignore[reportPrivateUsage]
                    )
                response_stream = stub.GetWorkItems(get_work_items_request)
                self._response_stream = response_stream
                self._logger.info(
                    f"Successfully connected to {self._host_address}. Waiting for work items..."
                )

                # Use a thread to read from the blocking gRPC stream and forward to asyncio
                work_item_queue: queue.Queue[Any] = queue.Queue()
                execute_orchestrator = self._execute_orchestrator
                cancel_orchestrator = self._cancel_orchestrator
                if recover_settlements:
                    recovery = _WorkItemStreamRecovery(work_item_queue, recovery.consecutive_failures if recovery else 0)
                    stub = _SettlementTrackingStub(stub, recovery)
                else:
                    execute_orchestrator = partial(execute_orchestrator, _on_outcome_uncertain=response_stream.cancel)
                    cancel_orchestrator = partial(cancel_orchestrator, _on_outcome_uncertain=response_stream.cancel)
                saw_message = False

                def stream_reader(response_stream: Any, inbox: queue.Queue[Any],
                                  owner: _WorkItemStreamRecovery | None) -> None:
                    try:
                        items = iter(response_stream)
                        while owner is None or not owner.stop_reading.is_set():
                            try:
                                work_item = next(items)
                            except StopIteration:
                                break
                            inbox.put(work_item)
                        inbox.put(_STREAM_CLOSED_SENTINEL)
                    except Exception as e:
                        inbox.put(e)

                current_reader_thread = Thread(
                    target=stream_reader, args=(response_stream, work_item_queue, recovery), daemon=True)
                current_reader_thread.start()
                loop = asyncio.get_running_loop()
                queue_timeout = (
                    self._resiliency_options.silent_disconnect_timeout_seconds or None
                )
                receive = partial(_receive_work_item, work_item_queue, queue_timeout, recovery)
                stream_outcome = None
                while not self._shutdown.is_set():
                    try:
                        work_item = await loop.run_in_executor(None, receive)
                    except queue.Empty:
                        stream_outcome = self._classify_stream_outcome(
                            saw_message=saw_message,
                            timed_out=True,
                        )
                        break

                    if recovery is not None and recovery.stop_reading.is_set():
                        # Prefetched but undispatched deliveries remain with the
                        # scheduler. Do not start new handlers while draining.
                        break
                    if work_item is _STREAM_CLOSED_SENTINEL:
                        stream_outcome = self._classify_stream_outcome(
                            saw_message=saw_message,
                            timed_out=False,
                        )
                        break

                    try:
                        if isinstance(work_item, Exception):
                            raise work_item

                        saw_message = True
                        request_type = work_item.WhichOneof("request")
                        self._logger.debug(f'Received "{request_type}" work item')
                        if work_item.HasField("healthPing"):
                            failure_tracker.record_success()
                            continue

                        failure_tracker.record_success()
                        if work_item.HasField("orchestratorRequest"):
                            submit_work_item(
                                self._async_worker_manager.submit_orchestration,
                                execute_orchestrator,
                                cancel_orchestrator,
                                work_item.orchestratorRequest,
                                stub,
                                work_item.completionToken,
                                channel,
                            )
                        elif work_item.HasField("activityRequest"):
                            submit_work_item(
                                self._async_worker_manager.submit_activity,
                                self._get_activity_handler(work_item.activityRequest),
                                self._cancel_activity,
                                work_item.activityRequest,
                                stub,
                                work_item.completionToken,
                                channel,
                            )
                        elif work_item.HasField("entityRequest"):
                            submit_work_item(
                                self._async_worker_manager.submit_entity_batch,
                                self._execute_entity_batch,
                                self._cancel_entity_batch,
                                work_item.entityRequest,
                                stub,
                                work_item.completionToken,
                                channel,
                            )
                        elif work_item.HasField("entityRequestV2"):
                            submit_work_item(
                                self._async_worker_manager.submit_entity_batch,
                                self._execute_entity_batch,
                                self._cancel_entity_batch,
                                work_item.entityRequestV2,
                                stub,
                                work_item.completionToken,
                                channel,
                            )
                        else:
                            self._logger.warning(
                                f"Unexpected work item type: {request_type}"
                            )
                    except Exception as e:
                        self._logger.warning(f"Error in work item stream: {e}")
                        raise

                if self._shutdown.is_set():
                    break
                if recovery is not None and recovery.draining:
                    self._logger.warning("Draining the work-item stream after an unconfirmed settlement")
                    drained = await asyncio.to_thread(recovery.drain)
                    if self._shutdown.is_set():
                        break
                    if not drained:
                        self._logger.warning("Work-item stream drain timed out; running work may be redelivered")
                    invalidate_connection()
                    delay = get_reconnect_delay_seconds(recovery.reconnect_attempt)
                    if await asyncio.to_thread(self._shutdown.wait, delay):
                        break
                    continue
                if stream_outcome is _WorkItemStreamOutcome.GRACEFUL_CLOSE_BEFORE_FIRST_MESSAGE:
                    self._logger.info(
                        "Work item stream closed before receiving the first message"
                    )
                    invalidate_connection(close_channel=True)
                    continue
                if stream_outcome is _WorkItemStreamOutcome.GRACEFUL_CLOSE_AFTER_MESSAGE:
                    self._logger.info("Work item stream closed after receiving messages")
                    invalidate_connection(close_channel=True)
                    continue
                if stream_outcome is _WorkItemStreamOutcome.SILENT_DISCONNECT:
                    self._logger.warning(
                        f"Timed out waiting for work items from {self._host_address}"
                    )
                    recreate_channel = (
                        failure_tracker.record_failure()
                        and self._owns_channel
                    )
                    invalidate_connection(recreate_channel=recreate_channel)
                    conn_retry_count += 1
                    delay = get_reconnect_delay_seconds(conn_retry_count)
                    if self._shutdown.wait(delay):
                        break
                    continue
            except grpc.RpcError as rpc_error:
                should_invalidate = should_invalidate_connection(rpc_error)
                error_code = rpc_error.code()  # type: ignore
                recreate_channel = False
                if should_invalidate and self._should_count_worker_failure(error_code):
                    recreate_channel = (
                        failure_tracker.record_failure()
                        and self._owns_channel
                    )
                if should_invalidate:
                    invalidate_connection(recreate_channel=recreate_channel)
                error_details = str(rpc_error)

                if error_code == grpc.StatusCode.CANCELLED and self._shutdown.is_set():
                    self._logger.info(f"Disconnected from {self._host_address}")
                    break
                elif error_code == grpc.StatusCode.UNAVAILABLE:
                    # Check if this is a connection timeout scenario
                    if "Timeout occurred" in error_details or "Failed to connect to remote host" in error_details:
                        self._logger.warning(
                            f"Connection timeout to {self._host_address}: {error_details} - will retry with fresh connection"
                        )
                    else:
                        self._logger.warning(
                            f"The sidecar at address {self._host_address} is unavailable: {error_details} - will continue retrying"
                        )
                elif should_invalidate:
                    self._logger.warning(
                        f"Connection-level gRPC error ({error_code}): {rpc_error} - resetting connection"
                    )
                else:
                    self._logger.warning(
                        f"Application-level gRPC error ({error_code}): {rpc_error}"
                    )
                conn_retry_count += 1
                delay = get_reconnect_delay_seconds(conn_retry_count)
                if self._shutdown.wait(delay):
                    break
            except Exception as ex:
                invalidate_connection(close_channel=True)
                self._logger.warning(f"Unexpected error: {ex}")
                conn_retry_count += 1
                delay = get_reconnect_delay_seconds(conn_retry_count)
                if self._shutdown.wait(delay):
                    break
        invalidate_connection(close_channel=True)
        self._logger.info("No longer listening for work items")
        self._async_worker_manager.shutdown()
        try:
            await worker_task
        finally:
            self._async_activity_loop.stop()

    def stop(self):
        """Stops the worker and waits for any pending work items to complete."""
        if not self._is_running:
            return

        self._logger.info("Stopping gRPC worker...")
        self._shutdown.set()
        if self._response_stream is not None:
            self._response_stream.cancel()
        if self._runLoop is not None:
            self._runLoop.join(timeout=30)
            if self._runLoop.is_alive():
                self._logger.info(
                    "Waiting for pending work items to finish before completing shutdown..."
                )
                self._runLoop.join()
        self._async_worker_manager.shutdown()
        self._logger.info("Worker shutdown completed")
        self._is_running = False

    def _execute_orchestrator(
            self,
            req: pb.OrchestratorRequest,
            stub: Any,
            completionToken: Any,
            *,
            _on_outcome_uncertain: Callable[[], Any] | None = None,
    ) -> None:
        outcome_attempted = False
        try:
            try:
                res = self._get_orchestrator_response(req, completionToken)
            except pe.AbandonOrchestrationError:
                outcome_attempted = True
                self._cancel_orchestrator(req, stub, completionToken)
                return

            outcome_attempted = True
            stub.CompleteOrchestratorTask(res)
        except BaseException as error:
            recovery_error: BaseException | None = None
            outcome_uncertain = outcome_attempted
            self._logger.error(
                f"Orchestrator dispatch for '{req.instanceId}' exited without a confirmed outcome.",
                exc_info=True,
            )
            if not outcome_attempted:
                try:
                    self._cancel_orchestrator(req, stub, completionToken)
                except BaseException as abandonment_error:
                    recovery_error = abandonment_error
                    outcome_uncertain = True
            # A failed RPC may already have been accepted. Do not retry it or
            # send a conflicting outcome; release ownership through its stream.
            if outcome_uncertain and _on_outcome_uncertain is not None:
                try:
                    self._reset_orchestrator_stream(req.instanceId, _on_outcome_uncertain)
                except BaseException as reset_error:
                    if recovery_error is None or (
                        isinstance(recovery_error, Exception) and not isinstance(reset_error, Exception)
                    ):
                        recovery_error = reset_error
            if not isinstance(error, Exception):
                raise
            if recovery_error is not None and not isinstance(recovery_error, Exception):
                raise recovery_error

    def _reset_orchestrator_stream(self, instance_id: str, reset: Callable[[], Any]) -> None:
        self._logger.error(
            f"Resetting the owning work-item stream for '{instance_id}' after an uncertain outcome."
        )
        try:
            reset()
        except BaseException:
            self._logger.error(
                f"Failed to reset the owning work-item stream for '{instance_id}'.",
                exc_info=True,
            )
            raise

    def _get_orchestrator_response(
            self,
            req: pb.OrchestratorRequest,
            completionToken: Any,
    ) -> pb.OrchestratorResponse:
        instance_id = req.instanceId

        # De-externalize any large-payload tokens in the incoming request
        if self._payload_store is not None:
            payload_helpers.deexternalize_payloads(req, self._payload_store)

        # Extract parent trace context from executionStarted event.
        # Chain the two event lists lazily so that long histories are not
        # copied just to locate the first executionStarted event.
        parent_trace_ctx = None
        orchestration_name = "<unknown>"
        for e in itertools.chain(req.pastEvents, req.newEvents):
            if e.HasField("executionStarted"):
                orchestration_name = e.executionStarted.name
                if e.executionStarted.HasField("parentTraceContext"):
                    parent_trace_ctx = e.executionStarted.parentTraceContext
                break

        # Determine the orchestration start time: reuse persisted value
        # from a prior dispatch, or capture a new one.
        if (req.HasField("orchestrationTraceContext") and req.orchestrationTraceContext.HasField("spanStartTime")):
            start_time_ns = req.orchestrationTraceContext.spanStartTime.ToNanoseconds()
        else:
            start_time_ns = time.time_ns()

        # Extract persisted orchestration span ID from a prior dispatch
        persisted_orch_span_id = None
        if (req.HasField("orchestrationTraceContext") and req.orchestrationTraceContext.HasField("spanID") and req.orchestrationTraceContext.spanID.value):
            persisted_orch_span_id = req.orchestrationTraceContext.spanID.value

        result: ExecutionResults | None = None
        try:
            executor = _OrchestrationExecutor(
                self._registry, self._logger,
                persisted_orch_span_id=persisted_orch_span_id,
                maximum_timer_interval=self.maximum_timer_interval,
                data_converter=self._data_converter,
                exception_properties_provider=self._exception_properties_provider)
            with tracing.suppress_span_emission(not self._emit_trace_spans):
                with tracing.use_trace_context(
                        parent_trace_ctx if not self._emit_trace_spans else None):
                    result = executor.execute(
                        instance_id, req.pastEvents, req.newEvents)

            # Include the span ID in the orchestration trace context
            # so it persists across dispatches.
            orch_span_id = None
            if result._orchestration_trace_context:  # pyright: ignore[reportPrivateUsage]
                orch_span_id = result._orchestration_trace_context.spanID  # pyright: ignore[reportPrivateUsage]
            orch_trace_ctx = (
                tracing.build_orchestration_trace_context(
                    start_time_ns, span_id=orch_span_id)
                if self._emit_trace_spans
                else None
            )

            res = pb.OrchestratorResponse(
                instanceId=instance_id,
                actions=result.actions,
                customStatus=ph.get_string_value(result.encoded_custom_status),
                completionToken=completionToken,
                orchestrationTraceContext=(
                    orch_trace_ctx if orch_trace_ctx
                    else req.orchestrationTraceContext
                ),
            )
        except pe.AbandonOrchestrationError:
            raise
        except Exception as ex:
            # Unhandled error — emit a failed span
            if self._emit_trace_spans:
                tracing.emit_orchestration_span(
                    orchestration_name,
                    instance_id,
                    start_time_ns,
                    is_failed=True,
                    failure_details=ex,
                    parent_trace_context=parent_trace_ctx,
                )
            self._logger.exception(
                f"An error occurred while trying to execute instance '{instance_id}': {ex}"
            )
            failure_details = ph.new_failure_details(
                ex, self._exception_properties_provider, self._logger)
            actions = [
                ph.new_complete_orchestration_action(
                    -1, pb.ORCHESTRATION_STATUS_FAILED, "", failure_details
                )
            ]
            res = pb.OrchestratorResponse(
                instanceId=instance_id,
                actions=actions,
                completionToken=completionToken,
            )

        # Externalize before attempting the completion RPC.
        try:
            if self._payload_store is not None:
                payload_helpers.externalize_payloads(
                    res, self._payload_store, instance_id=instance_id,
                )
        except (pe.PayloadSizeExceededError, pe.PayloadValidationError) as ex:
            self._logger.warning(
                f"Orchestration '{instance_id}' failed payload validation: {ex}"
            )
            # Use the original actions, not a partially externalized response.
            original = result if result is not None else ExecutionResults(list(res.actions), None)
            failed = original.as_failed(pb.TaskFailureDetails(
                errorType=ph.get_qualified_name(type(ex)),
                errorMessage=str(ex)[:1024],
                isNonRetriable=True,
            ))
            res.ClearField("actions")
            res.actions.extend(failed.actions)
            res.ClearField("customStatus")
            # Keep this fallback inline: it must not need the failing store.

        if result is not None and self._emit_trace_spans:
            for action in res.actions:
                if action.HasField("completeOrchestration"):
                    completion = action.completeOrchestration
                    tracing.emit_orchestration_span(
                        orchestration_name,
                        instance_id,
                        start_time_ns,
                        completion.orchestrationStatus == pb.ORCHESTRATION_STATUS_FAILED,
                        failure_details=completion.failureDetails if completion.HasField("failureDetails") else None,
                        parent_trace_context=parent_trace_ctx,
                        orchestration_trace_context=result._orchestration_trace_context,  # pyright: ignore[reportPrivateUsage]
                    )
        return res

    def _cancel_orchestrator(
            self,
            req: pb.OrchestratorRequest,
            stub: Any,
            completionToken: Any,
            *,
            _on_outcome_uncertain: Callable[[], Any] | None = None,
    ) -> None:
        try:
            stub.AbandonTaskOrchestratorWorkItem(
                pb.AbandonOrchestrationTaskRequest(
                    completionToken=completionToken
                )
            )
        except BaseException as error:
            self._logger.error(
                f"Failed to abandon orchestrator dispatch for '{req.instanceId}'.",
                exc_info=True,
            )
            if _on_outcome_uncertain is not None:
                try:
                    self._reset_orchestrator_stream(req.instanceId, _on_outcome_uncertain)
                except BaseException as reset_error:
                    if isinstance(error, Exception) and not isinstance(reset_error, Exception):
                        raise
            raise
        self._logger.info(f"Cancelled orchestration task for invocation ID: {req.instanceId}")

    def _on_activity_execution_started(self, req: pb.ActivityRequest) -> None:
        pass

    def _on_activity_execution_completed(self, req: pb.ActivityRequest) -> None:
        pass

    def _execute_activity(
            self,
            req: pb.ActivityRequest,
            stub: Any,
            completionToken: Any,
    ) -> None:
        instance_id = req.orchestrationInstance.instanceId
        self._on_activity_execution_started(req)
        try:
            # De-externalize any large-payload tokens in the incoming request
            if self._payload_store is not None:
                payload_helpers.deexternalize_payloads(req, self._payload_store)
            try:
                executor = _ActivityExecutor(self._registry, self._logger, self._data_converter)
                with self._start_activity_span(req) as span:
                    try:
                        result = executor.execute(
                            instance_id, req.name, req.taskId, req.input.value
                        )
                    except Exception as ex:
                        tracing.set_span_error(span, ex)
                        raise
                res = self._new_activity_response(req, completionToken, result)
            except Exception as ex:
                res = self._new_activity_failure_response(req, completionToken, ex)

            self._complete_activity_task(req, stub, res)
        finally:
            self._on_activity_execution_completed(req)

    async def _execute_activity_async(
            self,
            req: pb.ActivityRequest,
            stub: Any,
            completionToken: Any,
    ) -> None:
        """Executes an ``async def`` activity on the worker's async activity loop.

        The activity runs on an event loop of its own rather than the loop that
        receives work items, so reconnecting to the sidecar does not stall it and
        a slow activity does not stall dispatch. If this call is cancelled, the
        activity is cancelled too, and this call returns only once the activity
        has handed its work item back, so the channel outlives every RPC made
        on behalf of the work item.
        """
        activity = self._async_activity_loop.start(
            self._run_async_activity(req, stub, completionToken)
        )
        try:
            await asyncio.shield(activity.done)
        except asyncio.CancelledError:
            activity.cancel()
            await _wait_until_done(activity.done)
            raise

    async def _run_async_activity(
            self,
            req: pb.ActivityRequest,
            stub: Any,
            completionToken: Any,
    ) -> None:
        """Runs an ``async def`` activity and reports its outcome to the sidecar.

        Only the activity itself runs on the event loop. Payload conversion, the
        payload store and the sidecar RPCs block, so they run in the worker's
        thread pool, which ``maximum_thread_pool_workers`` bounds.
        """
        self._on_activity_execution_started(req)
        try:
            try:
                res = await self._produce_async_activity_response(req, completionToken)
            except asyncio.CancelledError:
                # The worker is cancelling the activity: hand the work item back
                # so that the backend can redeliver it.
                await _wait_until_done(
                    self._run_blocking(self._cancel_activity, req, stub, completionToken)
                )
                raise
            # Once the completion RPC has started, it can't be withdrawn: if a
            # cancellation arrives meanwhile, wait for the RPC rather than also
            # abandoning the work item.
            delivery = self._run_blocking(self._complete_activity_task, req, stub, res)
            await _wait_until_done(delivery)
            if _is_being_cancelled():
                if delivery.exception() is not None:
                    # The RPC was never attempted, and the manager doesn't
                    # abandon cancelled work items: hand it back here.
                    await _wait_until_done(
                        self._run_blocking(self._cancel_activity, req, stub, completionToken)
                    )
                raise asyncio.CancelledError()
            delivery.result()  # Raises if the manager must abandon the work item.
        finally:
            self._on_activity_execution_completed(req)

    async def _produce_async_activity_response(
            self,
            req: pb.ActivityRequest,
            completionToken: Any,
    ) -> pb.ActivityResponse:
        instance_id = req.orchestrationInstance.instanceId
        # De-externalize any large-payload tokens in the incoming request
        if self._payload_store is not None:
            await self._run_blocking(
                payload_helpers.deexternalize_payloads, req, self._payload_store
            )
        executor = _ActivityExecutor(self._registry, self._logger, self._data_converter)
        try:
            with self._start_activity_span(req) as span:
                try:
                    fn, ctx, activity_input = await self._run_blocking(
                        executor.prepare, instance_id, req.name, req.taskId, req.input.value
                    )
                    activity_output = await fn(ctx, activity_input)
                    result = await self._run_blocking(
                        executor.serialize_output, instance_id, req.name, req.taskId,
                        activity_output,
                    )
                except Exception as ex:
                    tracing.set_span_error(span, ex)
                    raise
            return self._new_activity_response(req, completionToken, result)
        except asyncio.CancelledError as ex:
            if _is_being_cancelled():
                raise
            # The activity's own code raised CancelledError, for example by
            # awaiting a cancelled future: report it as the activity's failure.
            return self._new_activity_failure_response(req, completionToken, ex)
        except Exception as ex:
            return self._new_activity_failure_response(req, completionToken, ex)

    def _run_blocking(self, fn: Callable[..., T], *args: Any) -> asyncio.Future[T]:
        """Runs ``fn`` in the worker's thread pool, in the caller's context."""
        context = contextvars.copy_context()
        return asyncio.get_running_loop().run_in_executor(
            self._async_worker_manager.thread_pool, partial(context.run, fn, *args)
        )

    def _get_activity_handler(self, req: pb.ActivityRequest) -> Callable[..., Any]:
        """Returns the handler that executes the activity named by the request."""
        fn = self._registry.get_activity(req.name)
        if fn is not None and inspect.iscoroutinefunction(fn):
            return self._execute_activity_async
        return self._execute_activity

    @contextmanager
    def _start_activity_span(self, req: pb.ActivityRequest):
        with tracing.suppress_span_emission(not self._emit_trace_spans):
            with tracing.start_span(
                tracing.create_span_name("activity", req.name),
                trace_context=req.parentTraceContext,
                kind=tracing.SpanKind.SERVER,
                attributes={
                    tracing.ATTR_TASK_TYPE: "activity",
                    tracing.ATTR_TASK_INSTANCE_ID: req.orchestrationInstance.instanceId,
                    tracing.ATTR_TASK_NAME: req.name,
                    tracing.ATTR_TASK_TASK_ID: str(req.taskId),
                },
            ) as span:
                yield span

    def _new_activity_response(
            self,
            req: pb.ActivityRequest,
            completionToken: Any,
            result: str | None,
    ) -> pb.ActivityResponse:
        return pb.ActivityResponse(
            instanceId=req.orchestrationInstance.instanceId,
            taskId=req.taskId,
            result=ph.get_string_value(result),
            completionToken=completionToken,
        )

    def _new_activity_failure_response(
            self,
            req: pb.ActivityRequest,
            completionToken: Any,
            ex: BaseException,
    ) -> pb.ActivityResponse:
        return pb.ActivityResponse(
            instanceId=req.orchestrationInstance.instanceId,
            taskId=req.taskId,
            failureDetails=ph.new_failure_details(
                ex, self._exception_properties_provider, self._logger),
            completionToken=completionToken,
        )

    def _complete_activity_task(
            self,
            req: pb.ActivityRequest,
            stub: Any,
            res: pb.ActivityResponse,
    ) -> None:
        instance_id = req.orchestrationInstance.instanceId
        completion_attempted = False
        try:
            # Externalize any large payloads in the response
            try:
                if self._payload_store is not None:
                    payload_helpers.externalize_payloads(
                        res, self._payload_store, instance_id=instance_id,
                    )
            except (pe.PayloadSizeExceededError, pe.PayloadValidationError) as ex:
                self._logger.warning(
                    f"Activity '{req.name}#{req.taskId}' of orchestration '{instance_id}' "
                    f"failed payload validation: {ex}"
                )
                res = pb.ActivityResponse(
                    instanceId=instance_id,
                    taskId=req.taskId,
                    completionToken=res.completionToken,
                    failureDetails=pb.TaskFailureDetails(
                        errorType=ph.get_qualified_name(type(ex)),
                        errorMessage=str(ex)[:1024],
                        isNonRetriable=True,
                    ),
                )
            completion_attempted = True
            stub.CompleteActivityTask(res)
        except Exception as ex:
            if not completion_attempted and isinstance(stub, _SettlementTrackingStub):
                raise  # No RPC attempted: the manager can safely abandon.
            self._logger.exception(
                f"Failed to deliver activity response for '{req.name}#{req.taskId}' of orchestration ID '{instance_id}' to sidecar: {ex}"
            )

    def _cancel_activity(
            self,
            req: pb.ActivityRequest,
            stub: Any,
            completionToken: Any,
    ) -> None:
        stub.AbandonTaskActivityWorkItem(
            pb.AbandonActivityTaskRequest(
                completionToken=completionToken
            )
        )
        self._logger.info(f"Cancelled activity task for task ID: {req.taskId} on orchestration ID: {req.orchestrationInstance.instanceId}")

    def _execute_entity_batch(
            self,
            req: pb.EntityBatchRequest | pb.EntityRequest,
            stub: Any,
            completionToken: Any,
    ) -> pb.EntityBatchResult:
        operation_infos: list[pb.OperationInfo] = []
        if isinstance(req, pb.EntityRequest):
            req, operation_infos = helpers.convert_to_entity_batch_request(req)

        original_state = req.entityState.value if req.HasField("entityState") else None
        # De-externalize any large-payload tokens in the incoming request
        if self._payload_store is not None:
            payload_helpers.deexternalize_payloads(req, self._payload_store)

        entity_state = StateShim(
            req.entityState.value if req.entityState.value else None,
            self._data_converter,
            is_serialized=True)

        instance_id = req.instanceId
        try:
            entity_instance_id = EntityInstanceId.parse(instance_id)
        except ValueError:
            raise RuntimeError(f"Invalid entity instance ID '{instance_id}' in entity operation request.")

        results: list[pb.OperationResult] = []
        # A single executor serves the whole batch and shares the worker's
        # bounded signature cache, so entity method reflection is not repeated
        # for every operation.
        executor = _EntityExecutor(
            self._registry,
            self._logger,
            self._data_converter,
            entity_method_cache=self._entity_method_cache,
        )
        for operation in req.operations:
            start_time = datetime.now(UTC)

            operation_result = None

            # Get the trace context for this operation, if available
            op_trace_ctx = operation.traceContext if operation.HasField("traceContext") else None

            with tracing.suppress_span_emission(not self._emit_trace_spans):
                with tracing.start_span(
                    tracing.create_span_name("entity", f"{entity_instance_id.entity}:{operation.operation}"),
                    trace_context=op_trace_ctx,
                    kind=tracing.SpanKind.SERVER,
                    attributes={
                        tracing.ATTR_TASK_TYPE: "entity",
                        tracing.ATTR_TASK_INSTANCE_ID: instance_id,
                        tracing.ATTR_TASK_NAME: entity_instance_id.entity,
                        "durabletask.entity.operation": operation.operation,
                    },
                ) as span:
                    try:
                        entity_result = executor.execute(
                            instance_id, entity_instance_id, operation.operation, entity_state, operation.input.value
                        )

                        entity_result = ph.get_string_value_or_empty(entity_result)
                        operation_result = pb.OperationResult(success=pb.OperationResultSuccess(
                            result=entity_result,
                            startTimeUtc=new_timestamp(start_time),
                            endTimeUtc=new_timestamp(datetime.now(UTC))
                        ))
                        results.append(operation_result)

                        entity_state.commit()
                    except Exception as ex:
                        tracing.set_span_error(span, ex)
                        self._logger.exception(ex)
                        operation_result = pb.OperationResult(failure=pb.OperationResultFailure(
                            failureDetails=ph.new_failure_details(
                                ex, self._exception_properties_provider, self._logger),
                            startTimeUtc=new_timestamp(start_time),
                            endTimeUtc=new_timestamp(datetime.now(UTC))
                        ))
                        results.append(operation_result)

                        entity_state.rollback()

        batch_result = pb.EntityBatchResult(
            results=results,
            actions=entity_state.get_operation_actions(),
            entityState=helpers.get_string_value(entity_state.encode_state()),
            failureDetails=None,
            completionToken=completionToken,
            operationInfos=operation_infos,
        )

        completion_attempted = False
        try:
            # Externalize any large payloads in the response
            try:
                if self._payload_store is not None:
                    payload_helpers.externalize_payloads(
                        batch_result, self._payload_store, instance_id=instance_id,
                    )
            except (pe.PayloadSizeExceededError, pe.PayloadValidationError) as ex:
                self._logger.warning(
                    f"Entity '{instance_id}' failed payload validation: {ex}"
                )
                failure_details = pb.TaskFailureDetails(
                    errorType=ph.get_qualified_name(type(ex)),
                    errorMessage=str(ex)[:1024],
                    isNonRetriable=True,
                )
                # Discard this batch's state/actions and any partial externalization.
                # A batch-level failure would cause the operations to be redelivered.
                failed_results = [
                    pb.OperationResult(failure=pb.OperationResultFailure(
                        failureDetails=failure_details,
                        startTimeUtc=result.success.startTimeUtc,
                        endTimeUtc=result.success.endTimeUtc,
                    )) if result.HasField("success") else result
                    for result in results
                ]
                batch_result = pb.EntityBatchResult(
                    results=failed_results,
                    entityState=ph.get_string_value(original_state),
                    completionToken=completionToken,
                    operationInfos=operation_infos,
                )
            completion_attempted = True
            stub.CompleteEntityTask(batch_result)
        except Exception as ex:
            if not completion_attempted and isinstance(stub, _SettlementTrackingStub):
                raise
            self._logger.exception(
                f"Failed to deliver entity response for '{entity_instance_id}' of orchestration ID '{instance_id}' to sidecar: {ex}")

        # TODO: Reset context

        return batch_result

    def _cancel_entity_batch(
            self,
            req: pb.EntityBatchRequest | pb.EntityRequest,
            stub: Any,
            completionToken: Any,
    ) -> None:
        stub.AbandonTaskEntityWorkItem(
            pb.AbandonEntityTaskRequest(
                completionToken=completionToken
            )
        )
        self._logger.info(f"Cancelled entity batch task for instance ID: {req.instanceId}")


class _RuntimeOrchestrationContext(task.OrchestrationContext):
    _generator: Generator[task.Task[Any], Any, Any] | None
    _previous_task: task.Task[Any] | None

    def __init__(self,
                 instance_id: str,
                 registry: _Registry,
                 data_converter: DataConverter,
                 maximum_timer_interval: timedelta | None = DEFAULT_MAXIMUM_TIMER_INTERVAL,
                 exception_properties_provider: ExceptionPropertiesProvider | None = None,
                 logger: logging.Logger | None = None,
                 ):
        self._generator = None
        self._is_replaying = True
        self._is_complete = False
        self._result = None
        self._pending_actions: dict[int, pb.OrchestratorAction] = {}
        self._pending_tasks: dict[int, task.CompletableTask[Any]] = {}
        # Maps entity ID to task ID
        self._entity_task_id_map: dict[str, tuple[EntityInstanceId, str, int]] = {}
        self._entity_lock_task_id_map: dict[str, tuple[EntityInstanceId, int]] = {}
        # Maps criticalSectionId to task ID
        self._entity_lock_id_map: dict[str, int] = {}
        self._sequence_number = 0
        self._new_uuid_counter = 0
        self._current_utc_datetime = datetime(1000, 1, 1)
        self._instance_id = instance_id
        self._registry = registry
        self._entity_context = OrchestrationEntityContext(instance_id)
        self._version: str | None = None
        self._parent_instance_id: str | None = None
        self._completion_status: pb.OrchestrationStatus | None = None
        # Keep arrival indexes separate from task IDs and retain raw payloads.
        self._received_events: dict[str, list[tuple[int, str | None]]] = {}
        self._received_event_sequence = 0
        self._pending_events: dict[str, list[task.CancellableTask[Any]]] = {}
        self._new_input: Any | None = None
        self._new_version: str | None = None
        self._save_events = False
        self._encoded_custom_status: str | None = None
        self._parent_trace_context: pb.TraceContext | None = None
        self._orchestration_trace_context: pb.TraceContext | None = None
        self._maximum_timer_interval = maximum_timer_interval
        self._data_converter = data_converter
        self._exception_properties_provider = exception_properties_provider
        self._logger = logger
        self._async_loop: DurableEventLoop | None = None
        self._async_context: task.AsyncOrchestrationContext | None = None
        self._async_cleanup = False

    def run(self, orchestrator: Generator[task.Task[Any], Any, Any] | Coroutine[Any, Any, Any]) -> None:
        if isinstance(orchestrator, Coroutine):
            self._async_loop = DurableEventLoop(
                self, is_complete=lambda: self._is_complete, logger=self._logger)
            self._async_loop.start(orchestrator)
            return
        self._generator = orchestrator
        self._set_next_task(orchestrator.send(None))

    def close(self) -> None:
        if self._async_loop is not None or self._async_context is not None:
            self._async_cleanup = True
            loop = self._async_loop
            if loop is None:
                # The orchestrator returned no coroutine; a loop still provides
                # the cleanup boundary for operations it created.
                loop = DurableEventLoop(self, is_complete=lambda: self._is_complete, logger=self._logger)
            async_context = self._async_context
            loop.close(
                async_context._close_unstarted_operations  # pyright: ignore[reportPrivateUsage]
                if async_context is not None else None)
        elif self._generator is not None:
            self._generator.close()

    def _set_next_task(self, next_task: Any) -> None:
        if not isinstance(next_task, task.Task):
            raise TypeError(
                "The orchestrator generator yielded a non-Task object. "
                "Generator orchestrators must yield durabletask.Task objects. "
                "Use async def and await for asyncio composition."
            )
        self._previous_task = next_task

    def resume(self) -> None:
        if self._async_loop is not None:
            self._async_loop.resume()
            return
        if self._generator is None:
            # This is never expected unless maybe there's an issue with the history
            raise TypeError(
                "The orchestrator is not initialized! Was the orchestration history corrupted?"
            )

        # We can resume the generator only if the previous task
        # has reached a completed state. The only time this won't be the
        # case is if the user yielded on a WhenAll task and there are still
        # outstanding child tasks that need to be completed.
        while self._previous_task is not None and self._previous_task.is_complete:
            next_task: Any = None
            if self._previous_task.is_failed:
                # Raise the failure as an exception to the generator.
                # The orchestrator can then either handle the exception or allow it to fail the orchestration.
                next_task = self._generator.throw(self._previous_task.get_exception())
            else:
                # Resume the generator with the previous result.
                # This will either return a Task or raise StopIteration if it's done.
                next_task = self._generator.send(self._previous_task.get_result())

            self._set_next_task(next_task)

    def set_complete(
            self,
            result: Any,
            status: pb.OrchestrationStatus,
            is_result_encoded: bool = False,
    ):
        if self._is_complete:
            return

        # If the user code returned without yielding the entity unlock, do that now
        if self._entity_context.is_inside_critical_section:
            self._exit_critical_section()

        # This is probably a bug - an orchestrator may complete with some actions remaining that the user still
        # wants to execute - for example, signaling an entity. So we shouldn't clear the pending actions here.
        # self._pending_actions.clear()  # Cancel any pending actions

        # Block reentrant terminal transitions from serialization callbacks,
        # but leave failure conversion available if no completion was built.
        self._is_complete = True
        try:
            result_json: str | None = None
            if result is not None:
                try:
                    result_json = result if is_result_encoded else self._data_converter.serialize(result)
                except StopIteration as ex:
                    # This is a serialization failure, not generator completion.
                    self._is_complete = False
                    self.set_failed(ex)
                    return
                except (ValueError, TypeError):
                    self._is_complete = False
                    self.set_failed(JsonEncodeOutputException(result))
                    return
            action = ph.new_complete_orchestration_action(
                self.next_sequence_number(), status, result_json
            )
            self._pending_actions[action.id] = action
        except BaseException:
            self._is_complete = False
            raise
        self._result = result
        self._completion_status = status

    def set_failed(self, ex: BaseException | pb.TaskFailureDetails):
        if self._is_complete:
            return

        # If the user code crashed inside a critical section, or did not exit it, do that now
        if self._entity_context.is_inside_critical_section:
            self._exit_critical_section()

        self._is_complete = True
        # We also cannot cancel the pending actions in the failure case - if the user code had released an entity
        # lock, we *must* send that action to the sidecar.
        # self._pending_actions.clear()  # Cancel any pending actions
        self._completion_status = pb.ORCHESTRATION_STATUS_FAILED

        if isinstance(ex, task.TaskFailedError):
            failure_details = ph.new_failure_details(
                ex, self._exception_properties_provider, self._logger)
            failure_details.innerFailure.CopyFrom(
                ex._failure_details)  # pyright: ignore[reportPrivateUsage]
        elif isinstance(ex, BaseException):
            failure_details = ph.new_failure_details(
                ex, self._exception_properties_provider, self._logger)
        else:
            failure_details = ex

        action = ph.new_complete_orchestration_action(
            self.next_sequence_number(),
            pb.ORCHESTRATION_STATUS_FAILED,
            None,
            failure_details,
        )
        self._pending_actions[action.id] = action

    def set_continued_as_new(self, new_input: Any, save_events: bool,
                             new_version: str | None = None):
        if self._is_complete:
            return

        # If the user code called continue_as_new while holding an entity lock, unlock it now
        if self._entity_context.is_inside_critical_section:
            self._exit_critical_section()

        self._is_complete = True
        # We also cannot cancel the pending actions in the continue as new case - if the user code had released an
        # entity lock, we *must* send that action to the sidecar.
        # self._pending_actions.clear()  # Cancel any pending actions
        self._completion_status = pb.ORCHESTRATION_STATUS_CONTINUED_AS_NEW
        self._new_input = new_input
        self._new_version = new_version
        self._save_events = save_events

    def get_actions(self) -> list[pb.OrchestratorAction]:
        current_actions = list(self._pending_actions.values())
        if self._completion_status == pb.ORCHESTRATION_STATUS_CONTINUED_AS_NEW:
            # When continuing-as-new, we only return a single completion action.
            carryover_events: list[pb.HistoryEvent] | None = None
            if self._save_events:
                carryover_events = []
                # We need to save the current set of pending events so that they can be
                # replayed when the new instance starts.
                buffered_events = sorted(
                    (index, event_name, value)
                    for event_name, values in self._received_events.items()
                    for index, value in values
                )
                for _, event_name, event_value in buffered_events:
                    # Carry over raw JSON payloads (or None) without re-encoding.
                    carryover_events.append(
                        ph.new_event_raised_event(event_name, event_value)
                    )
            action = ph.new_complete_orchestration_action(
                self.next_sequence_number(),
                pb.ORCHESTRATION_STATUS_CONTINUED_AS_NEW,
                result=self._data_converter.serialize(self._new_input),
                failure_details=None,
                carryover_events=carryover_events,
                new_version=self._new_version,
            )
            # We must return the existing tasks as well, to capture entity unlocks
            current_actions.append(action)
        return current_actions

    def next_sequence_number(self) -> int:
        self._check_durable_work_allowed()
        self._sequence_number += 1
        return self._sequence_number

    def _check_durable_work_allowed(self) -> None:
        """Reject durable scheduling, event waits, and event consumption during async teardown."""
        if self._async_cleanup:
            raise RuntimeError("Dispatch cleanup cannot schedule durable work; use normal orchestrator control flow.")

    @property
    def instance_id(self) -> str:
        return self._instance_id

    @property
    def version(self) -> str | None:
        return self._version

    @property
    def parent_instance_id(self) -> str | None:
        return self._parent_instance_id

    @property
    def current_utc_datetime(self) -> datetime:
        return self._current_utc_datetime

    @current_utc_datetime.setter
    def current_utc_datetime(self, value: datetime):
        self._current_utc_datetime = value

    @property
    def is_replaying(self) -> bool:
        return self._is_replaying

    def set_custom_status(self, custom_status: Any) -> None:
        self._encoded_custom_status = (
            self._data_converter.serialize(custom_status) if custom_status is not None else None
        )

    def create_timer(self, fire_at: datetime | timedelta) -> task.TimerTask:
        return self.create_timer_internal(fire_at)

    def create_timer_internal(
            self,
            fire_at: datetime | timedelta,
            retryable_task: task.RetryableTask[Any] | None = None,
    ) -> task.TimerTask:
        id = self.next_sequence_number()
        if isinstance(fire_at, timedelta):
            final_fire_at = self.current_utc_datetime + fire_at
        else:
            final_fire_at = fire_at

        # Normalize timezone-aware datetimes to naive UTC so they can be safely
        # compared against and combined with the orchestration's naive UTC clock.
        # A datetime is only truly aware when utcoffset() returns a value; a
        # tzinfo whose utcoffset() is None is still naive and must be left as-is
        # (calling astimezone() on it would raise ValueError).
        if final_fire_at.utcoffset() is not None:
            final_fire_at = final_fire_at.astimezone(UTC).replace(tzinfo=None)

        next_fire_at: datetime = final_fire_at

        if (
            self._maximum_timer_interval is not None
            and self._maximum_timer_interval > timedelta(0)
            and self.current_utc_datetime + self._maximum_timer_interval < final_fire_at
        ):
            timer_task = task.TimerTask(final_fire_at, self._maximum_timer_interval)
            next_fire_at = timer_task._get_next_fire_at(self.current_utc_datetime)  # pyright: ignore[reportPrivateUsage]
        else:
            timer_task = task.TimerTask()

        action = ph.new_create_timer_action(id, next_fire_at)
        self._pending_actions[id] = action

        def _cancel_timer() -> None:
            self._pending_actions.pop(id, None)
            self._pending_tasks.pop(id, None)

        timer_task.set_cancel_handler(_cancel_timer)
        if retryable_task is not None:
            timer_task.set_retryable_parent(retryable_task)
        self._pending_tasks[id] = timer_task
        return timer_task

    @overload
    def call_activity(
            self,
            activity: task.Activity[TInput, TOutput] | str,
            *,
            input: TInput | None = ...,
            retry_policy: task.RetryPolicy | None = ...,
            tags: dict[str, str] | None = ...,
            return_type: type[T],
    ) -> task.CompletableTask[T]:
        ...

    @overload
    def call_activity(
            self,
            activity: task.AsyncActivity[TInput, TOutput],
            *,
            input: TInput | None = ...,
            retry_policy: task.RetryPolicy | None = ...,
            tags: dict[str, str] | None = ...,
            return_type: None = ...,
    ) -> task.CompletableTask[TOutput]:
        ...

    @overload
    def call_activity(
            self,
            activity: task.Activity[TInput, TOutput] | str,
            *,
            input: TInput | None = ...,
            retry_policy: task.RetryPolicy | None = ...,
            tags: dict[str, str] | None = ...,
            return_type: None = ...,
    ) -> task.CompletableTask[TOutput]:
        ...

    def call_activity(
            self,
            activity: task.Activity[TInput, TOutput] | str,
            *,
            input: TInput | None = None,
            retry_policy: task.RetryPolicy | None = None,
            tags: dict[str, str] | None = None,
            return_type: type | None = None,
    ) -> task.CompletableTask[Any]:
        id = self.next_sequence_number()

        # An explicit return_type takes precedence; otherwise, when an activity
        # function reference is supplied, discover its return annotation. The
        # converter decides how a coercion failure is handled (the default is
        # best-effort).
        if return_type is None and not isinstance(activity, str):
            return_type = type_discovery.activity_output_type(activity, self._data_converter)

        self.call_activity_function_helper(
            id, activity, input=input, retry_policy=retry_policy, is_sub_orch=False, tags=tags,
            return_type=return_type,
        )
        return self._pending_tasks.get(id, task.CompletableTask[Any]())

    @overload
    def call_entity(
            self,
            entity: EntityInstanceId,
            operation: str,
            input: Any = ...,
            *,
            return_type: type[T],
    ) -> task.CompletableTask[T]:
        ...

    @overload
    def call_entity(
            self,
            entity: EntityInstanceId,
            operation: str,
            input: Any = ...,
            *,
            return_type: None = ...,
    ) -> task.CompletableTask[Any]:
        ...

    def call_entity(
            self,
            entity: EntityInstanceId,
            operation: str,
            input: Any = None,
            *,
            return_type: type | None = None,
    ) -> task.CompletableTask[Any]:
        id = self.next_sequence_number()

        self.call_entity_function_helper(
            id, entity, operation, input=input, return_type=return_type
        )

        return self._pending_tasks.get(id, task.CompletableTask[Any]())

    def signal_entity(
            self,
            entity_id: EntityInstanceId,
            operation_name: str,
            input: Any = None,
            signal_time: datetime | None = None
    ) -> None:
        id = self.next_sequence_number()

        self.signal_entity_function_helper(
            id, entity_id, operation_name, input, signal_time
        )

    def lock_entities(self, entities: list[EntityInstanceId]) -> task.CompletableTask[EntityLock]:
        id = self.next_sequence_number()

        self.lock_entities_function_helper(
            id, entities
        )
        return cast(task.CompletableTask[EntityLock], self._pending_tasks.get(id, task.CompletableTask[EntityLock]()))

    @overload
    def call_sub_orchestrator(
            self,
            orchestrator: task.Orchestrator[TInput, TOutput] | str,
            *,
            input: TInput | None = ...,
            instance_id: str | None = ...,
            retry_policy: task.RetryPolicy | None = ...,
            version: str | None = ...,
            return_type: type[T],
    ) -> task.CompletableTask[T]:
        ...

    @overload
    def call_sub_orchestrator(
            self,
            orchestrator: task.Orchestrator[TInput, TOutput] | str,
            *,
            input: TInput | None = ...,
            instance_id: str | None = ...,
            retry_policy: task.RetryPolicy | None = ...,
            version: str | None = ...,
            return_type: None = ...,
    ) -> task.CompletableTask[TOutput]:
        ...

    def call_sub_orchestrator(
            self,
            orchestrator: task.Orchestrator[TInput, TOutput] | str,
            *,
            input: TInput | None = None,
            instance_id: str | None = None,
            retry_policy: task.RetryPolicy | None = None,
            version: str | None = None,
            return_type: type | None = None,
    ) -> task.CompletableTask[Any]:
        id = self.next_sequence_number()
        if isinstance(orchestrator, str):
            orchestrator_name = orchestrator
        else:
            orchestrator_name = task.get_name(orchestrator)
        default_version = self._registry.versioning.default_version if self._registry.versioning else None
        orchestrator_version = version if version else default_version
        self.call_activity_function_helper(
            id,
            orchestrator_name,
            input=input,
            retry_policy=retry_policy,
            is_sub_orch=True,
            instance_id=instance_id,
            version=orchestrator_version,
            return_type=return_type,
        )
        return self._pending_tasks.get(id, task.CompletableTask[Any]())

    def call_activity_function_helper(
            self,
            id: int | None,
            activity_function: task.Activity[TInput, TOutput] | str,
            *,
            input: TInput | None = None,
            retry_policy: task.RetryPolicy | None = None,
            tags: dict[str, str] | None = None,
            is_sub_orch: bool = False,
            instance_id: str | None = None,
            fn_task: task.CompletableTask[TOutput] | None = None,
            version: str | None = None,
            return_type: type | None = None,
    ):
        if id is None:
            id = self.next_sequence_number()

        if fn_task is None:
            encoded_input = self._data_converter.serialize(input)
        else:
            # Here, we don't need to convert the input to JSON because it is already converted.
            # We just need to take string representation of it.
            encoded_input = str(input)
        if not is_sub_orch:
            name = (
                activity_function
                if isinstance(activity_function, str)
                else task.get_name(activity_function)
            )
            # Generate a trace context for the deferred CLIENT span.
            # The actual span is emitted later with proper timestamps
            # when the taskCompleted/taskFailed event arrives.
            orch_ctx = self._orchestration_trace_context or self._parent_trace_context
            parent_ctx = orch_ctx
            if not self._is_replaying:
                client_ctx = tracing.generate_client_trace_context(
                    parent_trace_context=orch_ctx)
                if client_ctx is not None:
                    parent_ctx = client_ctx
            action = ph.new_schedule_task_action(
                id, name, encoded_input, tags,
                parent_trace_context=parent_ctx)
        else:
            if instance_id is None:
                # Create a deteministic instance ID based on the parent instance ID
                instance_id = f"{self.instance_id}:{id:04x}"
            if not isinstance(activity_function, str):
                raise ValueError("Orchestrator function name must be a string")
            # Generate a trace context for the deferred CLIENT span.
            # The actual span is emitted later with proper timestamps
            # when the sub-orchestration completes or fails.
            orch_ctx = self._orchestration_trace_context or self._parent_trace_context
            parent_ctx = orch_ctx
            if not self._is_replaying:
                client_ctx = tracing.generate_client_trace_context(
                    parent_trace_context=orch_ctx)
                if client_ctx is not None:
                    parent_ctx = client_ctx
            action = ph.new_create_sub_orchestration_action(
                id, activity_function, instance_id, encoded_input, version,
                parent_trace_context=parent_ctx
            )
        self._pending_actions[id] = action

        if fn_task is None:
            if retry_policy is None:
                fn_task = task.CompletableTask[TOutput](expected_type=return_type)
            else:
                fn_task = task.RetryableTask[TOutput](
                    retry_policy=retry_policy,
                    action=action,
                    start_time=self.current_utc_datetime,
                    is_sub_orch=is_sub_orch,
                    expected_type=return_type,
                )
        self._pending_tasks[id] = fn_task

    def call_entity_function_helper(
            self,
            id: int | None,
            entity_id: EntityInstanceId,
            operation: str,
            *,
            input: Any = None,
            return_type: type | None = None,
    ) -> None:
        if id is None:
            id = self.next_sequence_number()

        transition_valid, error_message = self._entity_context.validate_operation_transition(entity_id, False)
        if not transition_valid:
            raise RuntimeError(error_message)

        encoded_input = self._data_converter.serialize(input)
        action = ph.new_call_entity_action(id, self.instance_id, entity_id, operation, encoded_input, self.new_uuid())
        self._pending_actions[id] = action

        fn_task = task.CompletableTask[Any](expected_type=return_type)
        self._pending_tasks[id] = fn_task

    def signal_entity_function_helper(
            self,
            id: int | None,
            entity_id: EntityInstanceId,
            operation: str,
            input: Any = None,
            signal_time: datetime | None = None
    ) -> None:
        if id is None:
            id = self.next_sequence_number()

        transition_valid, error_message = self._entity_context.validate_operation_transition(entity_id, True)

        if not transition_valid:
            raise RuntimeError(error_message)

        encoded_input = self._data_converter.serialize(input)

        action = ph.new_signal_entity_action(id, entity_id, operation, encoded_input, self.new_uuid(), signal_time)
        self._pending_actions[id] = action

    def lock_entities_function_helper(self, id: int | None, entities: list[EntityInstanceId]) -> None:
        if id is None:
            id = self.next_sequence_number()

        transition_valid, error_message = self._entity_context.validate_acquire_transition()
        if not transition_valid:
            raise RuntimeError(error_message)

        critical_section_id = self.new_uuid()

        request, target = self._entity_context.emit_acquire_message(critical_section_id, entities)

        if not request or not target:
            raise RuntimeError("Failed to create entity lock request.")

        action = ph.new_lock_entities_action(id, request)
        self._pending_actions[id] = action

        fn_task = task.CompletableTask[EntityLock]()
        self._pending_tasks[id] = fn_task

    def _exit_critical_section(self) -> None:
        if not self._entity_context.is_inside_critical_section:
            # Possible if the user calls continue_as_new inside the lock - in the success case, we will call
            # _exit_critical_section both from the EntityLock and the continue_as_new logic. We must keep both calls in
            # case the user code crashes after calling continue_as_new but before the EntityLock object is exited.
            return
        if self._async_cleanup:
            # Lock disposal during local teardown is not a durable release; the
            # pre-teardown response already carries any release this dispatch owns.
            return
        for entity_unlock_message in self._entity_context.emit_lock_release_messages():
            task_id = self.next_sequence_number()
            action = pb.OrchestratorAction(id=task_id, sendEntityMessage=entity_unlock_message)
            self._pending_actions[task_id] = action

    @overload
    def wait_for_external_event(self, name: str, *,
                                data_type: type[T]) -> task.CancellableTask[T]:
        ...

    @overload
    def wait_for_external_event(self, name: str, *,
                                data_type: None = ...) -> task.CancellableTask[Any]:
        ...

    def wait_for_external_event(self, name: str, *,
                                data_type: type | None = None) -> task.CancellableTask[Any]:
        # Check to see if this event has already been received, in which case we
        # can return it immediately. Otherwise, record out intent to receive an
        # event with the given name so that we can resume the generator when it
        # arrives. If there are multiple events with the same name, we return
        # them in the order they were received.
        # Teardown must neither consume a buffered event nor register a new wait.
        self._check_durable_work_allowed()
        external_event_task: task.CancellableTask[Any] = task.CancellableTask(expected_type=data_type)
        event_name = name.casefold()
        event_list = self._received_events.get(event_name, None)
        if event_list:
            _, event_data = event_list.pop(0)
            if not event_list:
                del self._received_events[event_name]
            external_event_task.complete(self._data_converter.deserialize(event_data, data_type))
        else:
            task_list = self._pending_events.get(event_name, None)
            if not task_list:
                task_list = []
                self._pending_events[event_name] = task_list
            task_list.append(external_event_task)

            def _cancel_wait() -> None:
                waiting_tasks = self._pending_events.get(event_name)
                if waiting_tasks is None:
                    return
                try:
                    waiting_tasks.remove(external_event_task)
                except ValueError:
                    return
                if not waiting_tasks:
                    del self._pending_events[event_name]

            external_event_task.set_cancel_handler(_cancel_wait)
        return external_event_task

    def send_event(self, instance_id: str, event_name: str, *,
                   data: Any | None = None) -> None:
        if not instance_id or not instance_id.strip():
            raise ValueError("instance_id cannot be empty")
        if instance_id.startswith("@"):
            raise ValueError(
                "Instance IDs starting with '@' are reserved for entities; "
                "use signal_entity() to send an entity operation."
            )
        if not event_name or not event_name.strip():
            raise ValueError("event_name cannot be empty")

        id = self.next_sequence_number()
        action = ph.new_send_event_action(
            id,
            instance_id,
            event_name,
            self._data_converter.serialize(data),
        )
        self._pending_actions[id] = action

        if not self._is_replaying:
            tracing.emit_event_raised_span(
                event_name,
                self.instance_id,
                target_instance_id=instance_id,
                parent_trace_context=(
                    self._orchestration_trace_context
                    or self._parent_trace_context
                ),
            )

    def continue_as_new(self, new_input: Any, *, save_events: bool = False,
                        new_version: str | None = None) -> None:
        if self._is_complete:
            return

        self.set_continued_as_new(new_input, save_events, new_version)

    def new_uuid(self) -> str:
        NAMESPACE_UUID: str = "9e952958-5e33-4daf-827f-2fa12937b875"

        uuid_name_value = \
            f"{self._instance_id}" \
            f"_{self.current_utc_datetime.strftime(DATETIME_STRING_FORMAT)}" \
            f"_{self._new_uuid_counter}"
        self._new_uuid_counter += 1
        namespace_uuid = uuid.uuid5(uuid.NAMESPACE_OID, NAMESPACE_UUID)
        return str(uuid.uuid5(namespace_uuid, uuid_name_value))


class ExecutionResults:
    actions: list[pb.OrchestratorAction]
    encoded_custom_status: str | None
    _orchestration_trace_context: pb.TraceContext | None
    entity_lock_releases: list[pb.SendEntityMessageAction]

    def __init__(
            self, actions: list[pb.OrchestratorAction], encoded_custom_status: str | None,
            orchestration_trace_context: pb.TraceContext | None = None,
            entity_lock_releases: list[pb.SendEntityMessageAction] | None = None,
    ):
        self.actions = actions
        self.encoded_custom_status = encoded_custom_status
        self._orchestration_trace_context = orchestration_trace_context
        self.entity_lock_releases = entity_lock_releases if entity_lock_releases is not None else []

    def as_failed(self, failure_details: pb.TaskFailureDetails) -> "ExecutionResults":
        actions = [
            action for action in self.actions
            if action.HasField("sendEntityMessage") and action.sendEntityMessage.HasField("entityUnlockSent")
        ]
        next_id = max((action.id for action in self.actions), default=-1) + 1
        for message in self.entity_lock_releases:
            actions.append(pb.OrchestratorAction(id=next_id, sendEntityMessage=message))
            next_id += 1
        actions.append(ph.new_complete_orchestration_action(
            next_id, pb.ORCHESTRATION_STATUS_FAILED, None, failure_details))
        return ExecutionResults(
            actions, None, orchestration_trace_context=self._orchestration_trace_context)


class _OrchestrationExecutor:
    _generator: task.Orchestrator[Any, Any] | None = None

    def __init__(
        self,
        registry: _Registry,
        logger: logging.Logger,
        data_converter: DataConverter,
        persisted_orch_span_id: str | None = None,
        maximum_timer_interval: timedelta | None = DEFAULT_MAXIMUM_TIMER_INTERVAL,
        exception_properties_provider: ExceptionPropertiesProvider | None = None,
    ):
        self._registry = registry
        self._logger = logger
        self._data_converter = data_converter
        self._maximum_timer_interval = maximum_timer_interval
        self._exception_properties_provider = exception_properties_provider
        self._is_suspended = False
        self._suspended_events: list[pb.HistoryEvent] = []
        self._persisted_orch_span_id = persisted_orch_span_id
        # Maps timer_id -> (fire_at, created_time_ns)
        self._timer_fire_at: dict[int, tuple[datetime, int | None]] = {}
        # Maps task_id -> (task_type, name, instance_id, scheduled_ns,
        #                  client_trace_ctx, version)
        # Used to reconstruct CLIENT spans with proper timestamps.
        self._task_scheduled_info: dict[
            int, tuple[str, str, str, int | None, pb.TraceContext, str | None]
        ] = {}

    def execute(
            self,
            instance_id: str,
            old_events: Sequence[pb.HistoryEvent],
            new_events: Sequence[pb.HistoryEvent],
    ) -> ExecutionResults:
        # Only the first executionStarted event is needed, so stop at the
        # first match instead of materializing every matching event.
        orchestration_name = next(
            (e.executionStarted.name for e in old_events if e.HasField("executionStarted")),
            "<unknown>",
        )
        self._orchestration_name = orchestration_name

        self._logger.debug(
            f"{instance_id}: Beginning replay for orchestrator {orchestration_name}..."
        )

        if not new_events:
            raise task.OrchestrationStateError(
                "The new history event list must have at least one event in it."
            )

        # Check for rewind BEFORE replay.  A rewind is indicated by an
        # executionRewound event in new_events.  We look for an
        # executionCompleted event in the committed history (old_events)
        # to decide whether to rewind or replay:
        # 1. executionCompleted IS present → the orchestration reached a
        #    terminal state (e.g. failed).  This is a *new* rewind that
        #    the worker must short-circuit by building clean history.
        # 2. executionCompleted is NOT present → the backend already
        #    processed the RewindOrchestrationAction and removed
        #    executionCompleted from the committed history. Here the
        #    executionRewound event in new_events acts as a "jump-start":
        #    it wakes the orchestration so that normal replay re-emits
        #    scheduleTask actions for the removed activities, causing the
        #    previously-failed work to rerun. No further rewrite is needed,
        #    so we fall through to the normal replay path below.
        has_rewind_in_new = any(
            e.HasField("executionRewound") for e in new_events
        )
        if has_rewind_in_new and any(e.HasField("executionCompleted") for e in old_events):
            # The orchestration completed (with failure) and needs
            # rewinding — short-circuit to build clean history.
            return self._build_rewind_result(
                instance_id, orchestration_name, old_events, new_events)

        ctx = _RuntimeOrchestrationContext(
            instance_id,
            self._registry,
            maximum_timer_interval=self._maximum_timer_interval,
            data_converter=self._data_converter,
            exception_properties_provider=self._exception_properties_provider,
            logger=self._logger,
        )
        result: ExecutionResults | None = None
        dispatch_exited = False
        unexpected_failure = False
        try:
            try:
                # Rebuild local state by replaying old history into the orchestrator function
                self._logger.debug(
                    f"{instance_id}: Rebuilding local state with {len(old_events)} history event..."
                )
                ctx._is_replaying = True  # pyright: ignore[reportPrivateUsage]
                for old_event in old_events:
                    self.process_event(ctx, old_event)

                # Get new actions by executing newly received events into the orchestrator function
                if self._logger.level <= logging.DEBUG:
                    summary = _get_new_event_summary(new_events)
                    self._logger.debug(
                        f"{instance_id}: Processing {len(new_events)} new event(s): {summary}"
                    )
                ctx._is_replaying = False  # pyright: ignore[reportPrivateUsage]
                for new_event in new_events:
                    self.process_event(ctx, new_event)

            except pe.VersionFailureException as ex:
                if self._registry.versioning and self._registry.versioning.failure_strategy == VersionFailureStrategy.FAIL:
                    if ex.error_details:
                        ctx.set_failed(ex.error_details)
                    else:
                        ctx.set_failed(ex)
                elif self._registry.versioning and self._registry.versioning.failure_strategy == VersionFailureStrategy.REJECT:
                    raise pe.AbandonOrchestrationError

            except Exception as ex:
                # Unhandled exceptions fail the orchestration
                self._logger.debug(f"{instance_id}: Orchestration {orchestration_name} failed")
                ctx.set_failed(ex)

            except BaseException as ex:
                if pe.is_control_flow_exception(ex):
                    raise
                self._logger.error(
                    f"{instance_id}: Orchestrator {orchestration_name} exited unexpectedly.",
                    exc_info=True,
                )
                unexpected_failure = not ctx._is_complete  # pyright: ignore[reportPrivateUsage]
                ctx.set_failed(ex)

            if not ctx._is_complete:  # pyright: ignore[reportPrivateUsage]
                task_count = len(ctx._pending_tasks)  # pyright: ignore[reportPrivateUsage]
                event_count = len(ctx._pending_events)  # pyright: ignore[reportPrivateUsage]
                self._logger.info(
                    f"{instance_id}: Orchestrator {orchestration_name} yielded with {task_count} task(s) "
                    f"and {event_count} event(s) outstanding."
                )
            elif (
                    ctx._completion_status and ctx._completion_status is not pb.ORCHESTRATION_STATUS_CONTINUED_AS_NEW  # pyright: ignore[reportPrivateUsage]
            ):
                completion_status_str = ph.get_orchestration_status_str(
                    ctx._completion_status  # pyright: ignore[reportPrivateUsage]
                )
                self._logger.info(
                    f"{instance_id}: Orchestration {orchestration_name} completed with status: {completion_status_str}"
                )

            actions = ctx.get_actions()
            if self._logger.level <= logging.DEBUG:
                self._logger.debug(
                    f"{instance_id}: Returning {len(actions)} action(s): {_get_action_summary(actions)}"
                )
            result = ExecutionResults(
                actions=actions, encoded_custom_status=ctx._encoded_custom_status,  # pyright: ignore[reportPrivateUsage]
                orchestration_trace_context=ctx._orchestration_trace_context,  # pyright: ignore[reportPrivateUsage]
                # Snapshot before orchestrator teardown can exit a critical section.
                entity_lock_releases=list(ctx._entity_context.get_lock_release_messages()),  # pyright: ignore[reportPrivateUsage]
            )
            if unexpected_failure and result.entity_lock_releases:
                failure_details = next(
                    action.completeOrchestration.failureDetails for action in result.actions
                    if action.HasField("completeOrchestration")
                    and action.completeOrchestration.orchestrationStatus == pb.ORCHESTRATION_STATUS_FAILED
                )
                result = result.as_failed(failure_details)
        except BaseException:
            dispatch_exited = True
            raise
        finally:
            # Close after building the response, so the orchestrator's finally
            # blocks do not change the actions or custom status we return.
            try:
                ctx.close()
            except (Exception, asyncio.CancelledError):
                cleanup_name = next(
                    (e.executionStarted.name for e in new_events if e.HasField("executionStarted")),
                    orchestration_name,
                )
                self._logger.warning(
                    f"{instance_id}: Failed to close orchestrator {cleanup_name}.",
                    exc_info=True,
                )
            except BaseException as ex:
                self._logger.error(
                    f"{instance_id}: Orchestrator {orchestration_name} teardown exited unexpectedly.",
                    exc_info=True,
                )
                if not dispatch_exited:
                    if pe.is_control_flow_exception(ex) or result is None:
                        raise
                    # Keep an existing failure rather than mask its cause.
                    if not any(
                        action.HasField("completeOrchestration")
                        and action.completeOrchestration.orchestrationStatus == pb.ORCHESTRATION_STATUS_FAILED
                        for action in result.actions
                    ):
                        result = result.as_failed(ph.new_failure_details(
                            ex, self._exception_properties_provider, self._logger))
        assert result is not None
        return result

    def _build_rewind_result(
            self,
            instance_id: str,
            orchestration_name: str,
            old_events: Sequence[pb.HistoryEvent],
            new_events: Sequence[pb.HistoryEvent],
    ) -> ExecutionResults:
        """Build an ``ExecutionResults`` containing a ``RewindOrchestrationAction``.

        When the worker detects an ``executionRewound`` event in the new
        events (that does not yet appear in the committed history) it
        rewrites the history by removing failed task results
        (``taskFailed``) and failed sub-orchestration results
        (``subOrchestrationInstanceFailed``).  The ``executionRewound``
        event is kept so the backend knows why the rewind happened and
        so it remains in the history for audit purposes.

        For failed activities, the corresponding ``taskScheduled`` event
        is also removed so that the SDK will re-generate a
        ``scheduleTask`` action during the next replay, causing the
        backend to re-dispatch the activity.

        For failed sub-orchestrations, the ``subOrchestrationInstanceCreated``
        event is kept so the backend can identify which sub-orchestration
        instances to recursively rewind.

        Known limitation (shared with the Core/.NET rewind): timer events
        (``timerCreated`` / ``timerFired``) emitted between retry attempts
        of an activity scheduled with a ``RetryPolicy`` are not removed.
        On the next replay the regenerated ``scheduleTask`` action may not
        line up with those retained timer events, which can surface as a
        non-determinism mismatch. Rewinding an activity that used a retry
        policy is therefore not currently supported.

        WARNING!!!:
        If any changes are made to how this method modifies the orchestration's history, then corresponding changes *must*
        be made in the backend implementations that rely on this method for executing a rewind.
        """
        self._logger.info(
            f"{instance_id}: Orchestration {orchestration_name} is being rewound"
        )

        if len(new_events) != 2 or not new_events[1].HasField("executionRewound"):
            raise ValueError(
                "When rewinding an orchestration, the new events list must contain exactly two events: orchestratorStarted and the executionRewound event."
            )

        rewind_event: pb.ExecutionRewoundEvent = new_events[1].executionRewound

        # Generate a new execution ID for the rewound execution.
        new_execution_id = uuid.uuid4().hex

        # First pass: collect the task-scheduled IDs that correspond to
        # failed activities so we can remove the matching taskScheduled
        # events in the second pass.  Both arguments are sequences, so each
        # pass chains them lazily (old events first, then new events)
        # instead of copying the whole history into a combined list.
        failed_task_ids: set[int] = set()
        for event in itertools.chain(old_events, new_events):
            if event.HasField("taskFailed"):
                failed_task_ids.add(event.taskFailed.taskScheduledId)

        # Second pass: build the clean history.
        clean_history: list[pb.HistoryEvent] = []
        for event in itertools.chain(old_events, new_events):
            if event.HasField("taskFailed"):
                continue
            if event.HasField("taskScheduled") and event.eventId in failed_task_ids:
                continue
            if event.HasField("subOrchestrationInstanceFailed"):
                continue
            if event.HasField("executionCompleted"):
                continue

            # Modify the executionStarted event: assign a fresh
            # execution ID and, for sub-orchestrations, update the
            # parent's execution ID so it matches the parent's new run.
            if event.HasField("executionStarted"):
                event_copy = pb.HistoryEvent()
                event_copy.CopyFrom(event)
                event_copy.executionStarted.orchestrationInstance.executionId.CopyFrom(
                    ph.get_string_value_or_empty(new_execution_id))
                # Only update the parent's execution ID when this is
                # actually a sub-orchestration (its executionStarted has a
                # parentInstance). Writing through parentInstance for a
                # top-level orchestration would materialize an empty one.
                if (rewind_event.HasField("parentExecutionId")
                        and rewind_event.parentExecutionId.value
                        and event_copy.executionStarted.HasField("parentInstance")):
                    event_copy.executionStarted.parentInstance.orchestrationInstance.executionId.CopyFrom(
                        rewind_event.parentExecutionId)
                clean_history.append(event_copy)
                continue

            clean_history.append(event)

        rewind_action = pb.RewindOrchestrationAction(newHistory=clean_history)
        action = pb.OrchestratorAction(
            id=-1,
            rewindOrchestration=rewind_action,
        )
        return ExecutionResults(actions=[action], encoded_custom_status=None)

    def process_event(
            self, ctx: _RuntimeOrchestrationContext, event: pb.HistoryEvent
    ) -> None:
        if self._is_suspended and _is_suspendable(event):
            # We are suspended, so we need to buffer this event until we are resumed
            self._suspended_events.append(event)
            return

        try:
            if event.HasField("orchestratorStarted"):
                ctx.current_utc_datetime = event.timestamp.ToDatetime()
            elif event.HasField("executionStarted"):
                fn = self._registry.get_orchestrator(event.executionStarted.name)
                if fn is None:
                    raise OrchestratorNotRegisteredError(
                        f"A '{event.executionStarted.name}' orchestrator was not registered."
                    )

                if event.executionStarted.HasField("version"):
                    ctx._version = event.executionStarted.version.value  # pyright: ignore[reportPrivateUsage]

                # Store the parent orchestration instance ID (set for
                # sub-orchestrations; absent for top-level orchestrations)
                if (
                        event.executionStarted.HasField("parentInstance")
                        and event.executionStarted.parentInstance.HasField("orchestrationInstance")
                ):
                    ctx._parent_instance_id = (  # pyright: ignore[reportPrivateUsage]
                        event.executionStarted.parentInstance.orchestrationInstance.instanceId
                    )

                # Store the parent trace context for propagation to child tasks
                if event.executionStarted.HasField("parentTraceContext"):
                    ctx._parent_trace_context = event.executionStarted.parentTraceContext  # pyright: ignore[reportPrivateUsage]
                    # Reuse a persisted span ID from a prior dispatch so
                    # activities/timers/sub-orchestrations across all
                    # dispatches share the same parent.  On the first
                    # dispatch, generate a new random span ID.
                    if self._persisted_orch_span_id:
                        ctx._orchestration_trace_context = tracing.reconstruct_trace_context(  # pyright: ignore[reportPrivateUsage]
                            ctx._parent_trace_context,  # pyright: ignore[reportPrivateUsage]
                            self._persisted_orch_span_id)
                    else:
                        ctx._orchestration_trace_context = tracing.generate_client_trace_context(  # pyright: ignore[reportPrivateUsage]
                            parent_trace_context=ctx._parent_trace_context)  # pyright: ignore[reportPrivateUsage]

                if self._registry.versioning:
                    version_failure = self.evaluate_orchestration_versioning(
                        self._registry.versioning,
                        ctx.version
                    )
                    if version_failure:
                        self._logger.warning(
                            f"Orchestration version did not meet worker versioning requirements. "
                            f"Error action = '{self._registry.versioning.failure_strategy}'. "
                            f"Version error = '{version_failure}'"
                        )
                        raise pe.VersionFailureException(version_failure)

                # deserialize the input, if any
                input = None
                if (
                        event.executionStarted.HasField("input") and event.executionStarted.input.value != ""
                ):
                    input_type = type_discovery.orchestrator_input_type(fn, self._data_converter)
                    input = self._data_converter.deserialize(
                        event.executionStarted.input.value, input_type)

                is_async = self._registry.is_async_orchestrator(event.executionStarted.name, fn)
                if is_async:
                    async_fn = cast(task.AsyncOrchestrator[Any, Any], fn)
                    async_ctx = task.AsyncOrchestrationContext(ctx)
                    ctx._async_context = async_ctx  # pyright: ignore[reportPrivateUsage]
                    result = async_fn(async_ctx, input)
                else:
                    sync_fn = cast(task.SyncOrchestrator[Any, Any], fn)
                    result = sync_fn(ctx, input)

                if isinstance(result, CoroutineType) and not is_async:
                    result.close()
                    raise TypeError(
                        "A synchronous orchestrator returned a coroutine. Declare the orchestrator, "
                        "or the decorator wrapper around it, with 'async def'. On Python 3.12+, a "
                        "synchronous wrapper can instead be marked with inspect.markcoroutinefunction()."
                    )
                if is_async and not isinstance(result, CoroutineType):
                    if isinstance(result, GeneratorType):
                        result.close()
                    raise TypeError(
                        "An async orchestrator must return a coroutine. A callable classified as "
                        "async, such as a wrapper marked with inspect.markcoroutinefunction(), must "
                        "return the coroutine of the orchestrator it wraps."
                    )
                if isinstance(result, (GeneratorType, CoroutineType)):
                    # Both protocols suspend on durable tasks and finish with StopIteration.
                    ctx.run(cast(Generator[task.Task[Any], Any, Any] | Coroutine[Any, Any, Any], result))
                elif inspect.isasyncgen(result):
                    raise TypeError(
                        "Async generator orchestrators are not supported. "
                        "Use async def with await, not yield."
                    )
                else:
                    # This is an orchestrator that doesn't schedule any tasks
                    ctx.set_complete(result, pb.ORCHESTRATION_STATUS_COMPLETED)
            elif event.HasField("timerCreated"):
                # This history event confirms that the timer was successfully scheduled.
                # Remove the timerCreated event from the pending action list so we don't schedule it again.
                timer_id = event.eventId
                action = ctx._pending_actions.pop(timer_id, None)  # pyright: ignore[reportPrivateUsage]
                if not action:
                    raise _get_non_determinism_error(
                        timer_id, task.get_name(ctx.create_timer)
                    )
                elif not action.HasField("createTimer"):
                    expected_method_name = task.get_name(ctx.create_timer)
                    raise _get_wrong_action_type_error(
                        timer_id, expected_method_name, action
                    )
                # Track timer fire_at and creation timestamp for span emission
                if action.createTimer.HasField("fireAt"):
                    created_ns = (event.timestamp.ToNanoseconds()
                                  if event.HasField("timestamp") else None)
                    self._timer_fire_at[timer_id] = (
                        action.createTimer.fireAt.ToDatetime(), created_ns,
                    )
            elif event.HasField("timerFired"):
                timer_id = event.timerFired.timerId
                timer_task = ctx._pending_tasks.pop(timer_id, None)  # pyright: ignore[reportPrivateUsage]
                if not timer_task:
                    # Unexpected event for unknown timer; log and skip.
                    if not ctx.is_replaying:
                        self._logger.warning(
                            f"{ctx.instance_id}: Ignoring unexpected timerFired event with ID = {timer_id}."
                        )
                    return
                if not isinstance(timer_task, task.TimerTask):
                    if not ctx._is_replaying:  # pyright: ignore[reportPrivateUsage]
                        self._logger.warning(
                            f"{ctx.instance_id}: Ignoring timerFired event with non-timer task ID = {timer_id}."
                        )
                    return
                # Emit timer span with backdated start time (skip during replay)
                if not ctx.is_replaying:
                    timer_info = self._timer_fire_at.get(timer_id)
                    if timer_info is not None:
                        fire_at, created_ns = timer_info
                        tracing.emit_timer_span(
                            self._orchestration_name, ctx.instance_id,
                            timer_id, fire_at,
                            scheduled_time_ns=created_ns,
                            parent_trace_context=ctx._orchestration_trace_context or ctx._parent_trace_context,  # pyright: ignore[reportPrivateUsage]
                        )
                # A prior event in this batch may have ended the orchestration.
                # Do not schedule another chunk, retry work, or resume user code.
                if ctx._is_complete:  # pyright: ignore[reportPrivateUsage]
                    return
                next_fire_at = timer_task._handle_timer_fired(event.timerFired.fireAt.ToDatetime())  # pyright: ignore[reportPrivateUsage]
                if next_fire_at is not None:
                    id = ctx.next_sequence_number()
                    new_action = ph.new_create_timer_action(id, next_fire_at)
                    ctx._pending_tasks[id] = timer_task  # pyright: ignore[reportPrivateUsage]
                    ctx._pending_actions[id] = new_action  # pyright: ignore[reportPrivateUsage]

                    def _cancel_timer() -> None:
                        ctx._pending_actions.pop(id, None)  # pyright: ignore[reportPrivateUsage]
                        ctx._pending_tasks.pop(id, None)  # pyright: ignore[reportPrivateUsage]

                    timer_task.set_cancel_handler(_cancel_timer)
                else:
                    if timer_task._retryable_parent is not None:  # pyright: ignore[reportPrivateUsage]
                        activity_action = timer_task._retryable_parent._action  # pyright: ignore[reportPrivateUsage]

                        if not timer_task._retryable_parent._is_sub_orch:  # pyright: ignore[reportPrivateUsage]
                            cur_task = activity_action.scheduleTask
                            instance_id = None
                            tags = dict(cur_task.tags)
                        else:
                            cur_task = activity_action.createSubOrchestration
                            instance_id = cur_task.instanceId
                            tags = None
                        ctx.call_activity_function_helper(
                            id=activity_action.id,
                            activity_function=cur_task.name,
                            input=cur_task.input.value,
                            retry_policy=timer_task._retryable_parent._retry_policy,  # pyright: ignore[reportPrivateUsage]
                            tags=tags,
                            is_sub_orch=timer_task._retryable_parent._is_sub_orch,  # pyright: ignore[reportPrivateUsage]
                            instance_id=instance_id,
                            fn_task=timer_task._retryable_parent,  # pyright: ignore[reportPrivateUsage]
                        )
                    else:
                        ctx.resume()
            elif event.HasField("taskScheduled"):
                # This history event confirms that the activity execution was successfully scheduled.
                # Remove the taskScheduled event from the pending action list so we don't schedule it again.
                task_id = event.eventId
                action = ctx._pending_actions.pop(task_id, None)  # pyright: ignore[reportPrivateUsage]
                activity_task = ctx._pending_tasks.get(task_id, None)  # pyright: ignore[reportPrivateUsage]
                if not action:
                    raise _get_non_determinism_error(
                        task_id, task.get_name(ctx.call_activity)
                    )
                elif not action.HasField("scheduleTask"):
                    expected_method_name = task.get_name(ctx.call_activity)
                    raise _get_wrong_action_type_error(
                        task_id, expected_method_name, action
                    )
                elif action.scheduleTask.name != event.taskScheduled.name:
                    raise _get_wrong_action_name_error(
                        task_id,
                        method_name=task.get_name(ctx.call_activity),
                        expected_task_name=event.taskScheduled.name,
                        actual_task_name=action.scheduleTask.name,
                    )
                # Store info for deferred CLIENT span reconstruction
                ts_evt = event.taskScheduled
                if ts_evt.HasField("parentTraceContext") and ts_evt.parentTraceContext.traceParent:
                    sched_ns = event.timestamp.ToNanoseconds() if event.HasField("timestamp") else None
                    ver_str = ts_evt.version.value if ts_evt.HasField("version") else None
                    self._task_scheduled_info[task_id] = (
                        "activity", ts_evt.name, ctx.instance_id,
                        sched_ns, ts_evt.parentTraceContext, ver_str,
                    )
            elif event.HasField("taskCompleted"):
                # This history event contains the result of a completed activity task.
                task_id = event.taskCompleted.taskScheduledId
                activity_task = ctx._pending_tasks.pop(task_id, None)  # pyright: ignore[reportPrivateUsage]
                if not activity_task:
                    # Unexpected completion for unknown task; log and skip.
                    if not ctx.is_replaying:
                        self._logger.warning(
                            f"{ctx.instance_id}: Ignoring unexpected taskCompleted event with ID = {task_id}."
                        )
                    return
                # Emit deferred CLIENT span with proper timestamps
                if not ctx.is_replaying:
                    info = self._task_scheduled_info.pop(task_id, None)
                    if info is not None:
                        t_type, t_name, t_iid, s_ns, c_ctx, t_ver = info
                        e_ns = event.timestamp.ToNanoseconds() if event.HasField("timestamp") else None
                        tracing.emit_client_span(
                            t_type, t_name, t_iid, task_id,
                            client_trace_context=c_ctx,
                            parent_trace_context=ctx._orchestration_trace_context or ctx._parent_trace_context,  # pyright: ignore[reportPrivateUsage]
                            start_time_ns=s_ns, end_time_ns=e_ns,
                            version=t_ver,
                        )
                result = None
                if not ph.is_empty(event.taskCompleted.result):
                    result = self._data_converter.deserialize(
                        event.taskCompleted.result.value, activity_task._expected_type  # pyright: ignore[reportPrivateUsage]
                    )
                activity_task.complete(result)
                ctx.resume()
            elif event.HasField("taskFailed"):
                task_id = event.taskFailed.taskScheduledId
                activity_task = ctx._pending_tasks.pop(task_id, None)  # pyright: ignore[reportPrivateUsage]
                if not activity_task:
                    # Unexpected failure for unknown task; log and skip.
                    if not ctx.is_replaying:
                        self._logger.warning(
                            f"{ctx.instance_id}: Ignoring unexpected taskFailed event with ID = {task_id}."
                        )
                    return

                # Emit deferred CLIENT span with error status
                if not ctx.is_replaying:
                    info = self._task_scheduled_info.pop(task_id, None)
                    if info is not None:
                        t_type, t_name, t_iid, s_ns, c_ctx, t_ver = info
                        e_ns = event.timestamp.ToNanoseconds() if event.HasField("timestamp") else None
                        tracing.emit_client_span(
                            t_type, t_name, t_iid, task_id,
                            client_trace_context=c_ctx,
                            parent_trace_context=ctx._orchestration_trace_context or ctx._parent_trace_context,  # pyright: ignore[reportPrivateUsage]
                            start_time_ns=s_ns, end_time_ns=e_ns,
                            is_error=True,
                            error_message=str(event.taskFailed.failureDetails.errorMessage),
                            version=t_ver,
                        )

                activity_task_obj = cast(object, activity_task)
                if isinstance(activity_task_obj, task.RetryableTask):
                    retryable_activity_task = cast(task.RetryableTask[Any], activity_task_obj)
                    next_delay = (
                        None if event.taskFailed.failureDetails.isNonRetriable
                        else retryable_activity_task.compute_next_delay(ctx.current_utc_datetime)
                    )
                    if next_delay is None:
                        retryable_activity_task.fail(
                            f"{ctx.instance_id}: Activity task #{task_id} failed: {event.taskFailed.failureDetails.errorMessage}",
                            event.taskFailed.failureDetails,
                        )
                        ctx.resume()
                    else:
                        retryable_activity_task.increment_attempt_count()
                        ctx.create_timer_internal(next_delay, retryable_activity_task)
                elif isinstance(activity_task_obj, task.CompletableTask):
                    completable_activity_task = cast(task.CompletableTask[Any], activity_task_obj)
                    completable_activity_task.fail(
                        f"{ctx.instance_id}: Activity task #{task_id} failed: {event.taskFailed.failureDetails.errorMessage}",
                        event.taskFailed.failureDetails,
                    )
                    ctx.resume()
                else:
                    raise TypeError("Unexpected task type")
            elif event.HasField("subOrchestrationInstanceCreated"):
                # This history event confirms that the sub-orchestration execution was successfully scheduled.
                # Remove the subOrchestrationInstanceCreated event from the pending action list so we don't schedule it again.
                task_id = event.eventId
                action = ctx._pending_actions.pop(task_id, None)  # pyright: ignore[reportPrivateUsage]
                if not action:
                    raise _get_non_determinism_error(
                        task_id, task.get_name(ctx.call_sub_orchestrator)
                    )
                elif not action.HasField("createSubOrchestration"):
                    expected_method_name = task.get_name(ctx.call_sub_orchestrator)
                    raise _get_wrong_action_type_error(
                        task_id, expected_method_name, action
                    )
                elif (
                        action.createSubOrchestration.name != event.subOrchestrationInstanceCreated.name
                ):
                    raise _get_wrong_action_name_error(
                        task_id,
                        method_name=task.get_name(ctx.call_sub_orchestrator),
                        expected_task_name=event.subOrchestrationInstanceCreated.name,
                        actual_task_name=action.createSubOrchestration.name,
                    )
                # Store info for deferred CLIENT span reconstruction
                sub_evt = event.subOrchestrationInstanceCreated
                if sub_evt.HasField("parentTraceContext") and sub_evt.parentTraceContext.traceParent:
                    sched_ns = event.timestamp.ToNanoseconds() if event.HasField("timestamp") else None
                    ver_str = sub_evt.version.value if sub_evt.HasField("version") else None
                    self._task_scheduled_info[task_id] = (
                        "orchestration", sub_evt.name, sub_evt.instanceId,
                        sched_ns, sub_evt.parentTraceContext, ver_str,
                    )
            elif event.HasField("subOrchestrationInstanceCompleted"):
                task_id = event.subOrchestrationInstanceCompleted.taskScheduledId
                sub_orch_task = ctx._pending_tasks.pop(task_id, None)  # pyright: ignore[reportPrivateUsage]
                if not sub_orch_task:
                    # Unexpected completion for unknown sub-orchestration; log and skip.
                    if not ctx.is_replaying:
                        self._logger.warning(
                            f"{ctx.instance_id}: Ignoring unexpected subOrchestrationInstanceCompleted event with ID = {task_id}."
                        )
                    return
                # Emit deferred CLIENT span with proper timestamps
                if not ctx.is_replaying:
                    info = self._task_scheduled_info.pop(task_id, None)
                    if info is not None:
                        t_type, t_name, t_iid, s_ns, c_ctx, t_ver = info
                        e_ns = event.timestamp.ToNanoseconds() if event.HasField("timestamp") else None
                        tracing.emit_client_span(
                            t_type, t_name, t_iid, task_id,
                            client_trace_context=c_ctx,
                            parent_trace_context=ctx._orchestration_trace_context or ctx._parent_trace_context,  # pyright: ignore[reportPrivateUsage]
                            start_time_ns=s_ns, end_time_ns=e_ns,
                            version=t_ver,
                        )
                result = None
                if not ph.is_empty(event.subOrchestrationInstanceCompleted.result):
                    result = self._data_converter.deserialize(
                        event.subOrchestrationInstanceCompleted.result.value,
                        sub_orch_task._expected_type,  # pyright: ignore[reportPrivateUsage]
                    )
                sub_orch_task.complete(result)
                ctx.resume()
            elif event.HasField("subOrchestrationInstanceFailed"):
                failedEvent = event.subOrchestrationInstanceFailed
                task_id = failedEvent.taskScheduledId
                sub_orch_task = ctx._pending_tasks.pop(task_id, None)  # pyright: ignore[reportPrivateUsage]
                if not sub_orch_task:
                    # Unexpected failure for unknown sub-orchestration; log and skip.
                    if not ctx.is_replaying:
                        self._logger.warning(
                            f"{ctx.instance_id}: Ignoring unexpected subOrchestrationInstanceFailed event with ID = {task_id}."
                        )
                    return
                # Emit deferred CLIENT span with error status
                if not ctx.is_replaying:
                    info = self._task_scheduled_info.pop(task_id, None)
                    if info is not None:
                        t_type, t_name, t_iid, s_ns, c_ctx, t_ver = info
                        e_ns = event.timestamp.ToNanoseconds() if event.HasField("timestamp") else None
                        tracing.emit_client_span(
                            t_type, t_name, t_iid, task_id,
                            client_trace_context=c_ctx,
                            parent_trace_context=ctx._orchestration_trace_context or ctx._parent_trace_context,  # pyright: ignore[reportPrivateUsage]
                            start_time_ns=s_ns, end_time_ns=e_ns,
                            is_error=True,
                            error_message=str(failedEvent.failureDetails.errorMessage),
                            version=t_ver,
                        )
                sub_orch_task_obj = cast(object, sub_orch_task)
                if isinstance(sub_orch_task_obj, task.RetryableTask):
                    retryable_sub_orch_task = cast(task.RetryableTask[Any], sub_orch_task_obj)
                    next_delay = (
                        None if failedEvent.failureDetails.isNonRetriable
                        else retryable_sub_orch_task.compute_next_delay(ctx.current_utc_datetime)
                    )
                    if next_delay is None:
                        retryable_sub_orch_task.fail(
                            f"Sub-orchestration task #{task_id} failed: {failedEvent.failureDetails.errorMessage}",
                            failedEvent.failureDetails,
                        )
                        ctx.resume()
                    else:
                        retryable_sub_orch_task.increment_attempt_count()
                        ctx.create_timer_internal(next_delay, retryable_sub_orch_task)
                elif isinstance(sub_orch_task_obj, task.CompletableTask):
                    completable_sub_orch_task = cast(task.CompletableTask[Any], sub_orch_task_obj)
                    completable_sub_orch_task.fail(
                        f"Sub-orchestration task #{task_id} failed: {failedEvent.failureDetails.errorMessage}",
                        failedEvent.failureDetails,
                    )
                    ctx.resume()
                else:
                    raise TypeError("Unexpected sub-orchestration task type")
            elif event.HasField("eventRaised"):
                if event.eventRaised.name in ctx._entity_task_id_map:  # pyright: ignore[reportPrivateUsage]
                    entity_id, operation, task_id = ctx._entity_task_id_map.pop(event.eventRaised.name, (None, None, None))  # pyright: ignore[reportPrivateUsage]
                    self._handle_entity_event_raised(ctx, event, entity_id, task_id, False, operation)
                elif event.eventRaised.name in ctx._entity_lock_task_id_map:  # pyright: ignore[reportPrivateUsage]
                    entity_id, task_id = ctx._entity_lock_task_id_map.pop(event.eventRaised.name, (None, None))  # pyright: ignore[reportPrivateUsage]
                    self._handle_entity_event_raised(ctx, event, entity_id, task_id, True)
                else:
                    # event names are case-insensitive
                    event_name = event.eventRaised.name.casefold()
                    if not ctx.is_replaying:
                        self._logger.info(f"{ctx.instance_id} Event raised: {event_name}")
                    task_list = ctx._pending_events.get(event_name, None)  # pyright: ignore[reportPrivateUsage]
                    decoded_result: Any | None = None
                    # Completed executions leave abandoned waits behind. Buffer
                    # trailing events instead, so continue-as-new can carry them over.
                    if task_list and not ctx._is_complete:  # pyright: ignore[reportPrivateUsage]
                        event_task = task_list.pop(0)
                        if not ph.is_empty(event.eventRaised.input):
                            decoded_result = self._data_converter.deserialize(
                                event.eventRaised.input.value, event_task._expected_type  # pyright: ignore[reportPrivateUsage]
                            )
                        event_task.complete(decoded_result)
                        if not task_list:
                            del ctx._pending_events[event_name]  # pyright: ignore[reportPrivateUsage]
                        ctx.resume()
                    else:
                        # Buffer the raw event payload (the JSON string). It is
                        # deserialized -- with the waiter's expected type, if any
                        # -- when ``wait_for_external_event`` later consumes it,
                        # so buffered and non-buffered events flow through the
                        # same converter path.
                        event_list = ctx._received_events.get(event_name, None)  # pyright: ignore[reportPrivateUsage]
                        if not event_list:
                            event_list = []
                            ctx._received_events[event_name] = event_list  # pyright: ignore[reportPrivateUsage]
                        buffered_payload: str | None = None
                        if not ph.is_empty(event.eventRaised.input):
                            buffered_payload = event.eventRaised.input.value
                        event_list.append((ctx._received_event_sequence, buffered_payload))  # pyright: ignore[reportPrivateUsage]
                        ctx._received_event_sequence += 1  # pyright: ignore[reportPrivateUsage]
                        if not ctx.is_replaying:
                            self._logger.info(
                                f"{ctx.instance_id}: Event '{event_name}' has been buffered as there are no active tasks waiting for it."
                            )
            elif event.HasField("executionSuspended"):
                if not self._is_suspended and not ctx.is_replaying:
                    self._logger.info(f"{ctx.instance_id}: Execution suspended.")
                self._is_suspended = True
            elif event.HasField("executionResumed") and self._is_suspended:
                if not ctx.is_replaying:
                    self._logger.info(f"{ctx.instance_id}: Resuming execution.")
                self._is_suspended = False
                for e in self._suspended_events:
                    self.process_event(ctx, e)
                self._suspended_events = []
            elif event.HasField("executionTerminated"):
                if not ctx.is_replaying:
                    self._logger.info(f"{ctx.instance_id}: Execution terminating.")
                encoded_output = (
                    event.executionTerminated.input.value
                    if not ph.is_empty(event.executionTerminated.input)
                    else None
                )
                ctx.set_complete(
                    encoded_output,
                    pb.ORCHESTRATION_STATUS_TERMINATED,
                    is_result_encoded=True,
                )
            elif event.HasField("entityOperationCalled"):
                # This history event confirms that the entity operation was successfully scheduled.
                # Remove the entityOperationCalled event from the pending action list so we don't schedule it again
                entity_call_id = event.eventId
                action = ctx._pending_actions.pop(entity_call_id, None)  # pyright: ignore[reportPrivateUsage]
                entity_task = ctx._pending_tasks.get(entity_call_id, None)  # pyright: ignore[reportPrivateUsage]
                if not action:
                    raise _get_non_determinism_error(
                        entity_call_id, task.get_name(ctx.call_entity)
                    )
                elif not action.HasField("sendEntityMessage") or not action.sendEntityMessage.HasField("entityOperationCalled"):
                    expected_method_name = task.get_name(ctx.call_entity)
                    raise _get_wrong_action_type_error(
                        entity_call_id, expected_method_name, action
                    )
                try:
                    entity_id = EntityInstanceId.parse(event.entityOperationCalled.targetInstanceId.value)
                    operation = event.entityOperationCalled.operation
                except ValueError:
                    raise RuntimeError(f"Could not parse entity ID from targetInstanceId '{event.entityOperationCalled.targetInstanceId.value}'")
                ctx._entity_task_id_map[event.entityOperationCalled.requestId] = (entity_id, operation, entity_call_id)  # pyright: ignore[reportPrivateUsage]
            elif event.HasField("entityOperationSignaled"):
                # This history event confirms that the entity signal was successfully scheduled.
                # Remove the entityOperationSignaled event from the pending action list so we don't schedule it
                entity_signal_id = event.eventId
                action = ctx._pending_actions.pop(entity_signal_id, None)  # pyright: ignore[reportPrivateUsage]
                if not action:
                    raise _get_non_determinism_error(
                        entity_signal_id, task.get_name(ctx.signal_entity)
                    )
                elif not action.HasField("sendEntityMessage") or not action.sendEntityMessage.HasField("entityOperationSignaled"):
                    expected_method_name = task.get_name(ctx.signal_entity)
                    raise _get_wrong_action_type_error(
                        entity_signal_id, expected_method_name, action
                    )
            elif event.HasField("entityLockRequested"):
                section_id = event.entityLockRequested.criticalSectionId
                task_id = event.eventId
                action = ctx._pending_actions.pop(task_id, None)  # pyright: ignore[reportPrivateUsage]
                entity_task = ctx._pending_tasks.get(task_id, None)  # pyright: ignore[reportPrivateUsage]
                if not action:
                    raise _get_non_determinism_error(
                        task_id, task.get_name(ctx.lock_entities)
                    )
                elif not action.HasField("sendEntityMessage") or not action.sendEntityMessage.HasField("entityLockRequested"):
                    expected_method_name = task.get_name(ctx.lock_entities)
                    raise _get_wrong_action_type_error(
                        task_id, expected_method_name, action
                    )
                ctx._entity_lock_id_map[section_id] = task_id  # pyright: ignore[reportPrivateUsage]
            elif event.HasField("entityUnlockSent"):
                # Remove the unlock tasks as they have already been processed
                tasks_to_remove: list[int] = []
                for task_id, action in ctx._pending_actions.items():  # pyright: ignore[reportPrivateUsage]
                    if action.HasField("sendEntityMessage") and action.sendEntityMessage.HasField("entityUnlockSent"):
                        if action.sendEntityMessage.entityUnlockSent.criticalSectionId == event.entityUnlockSent.criticalSectionId:
                            tasks_to_remove.append(task_id)
                for task_to_remove in tasks_to_remove:
                    ctx._pending_actions.pop(task_to_remove, None)  # pyright: ignore[reportPrivateUsage]
            elif event.HasField("entityLockGranted"):
                section_id = event.entityLockGranted.criticalSectionId
                task_id = ctx._entity_lock_id_map.pop(section_id, None)  # pyright: ignore[reportPrivateUsage]
                if not task_id:
                    # Unexpected lock grant for unknown section; log and skip.
                    if not ctx.is_replaying:
                        self._logger.warning(
                            f"{ctx.instance_id}: Ignoring unexpected entityLockGranted event for criticalSectionId '{section_id}'."
                        )
                    return
                entity_task = ctx._pending_tasks.pop(task_id, None)  # pyright: ignore[reportPrivateUsage]
                if not entity_task:
                    if not ctx.is_replaying:
                        self._logger.warning(
                            f"{ctx.instance_id}: Ignoring unexpected entityLockGranted event for criticalSectionId '{section_id}'."
                        )
                    return
                ctx._entity_context.complete_acquire(section_id)  # pyright: ignore[reportPrivateUsage]
                entity_task.complete(EntityLock(ctx))
                ctx.resume()
            elif event.HasField("entityOperationCompleted"):
                request_id = event.entityOperationCompleted.requestId
                entity_id, operation, task_id = ctx._entity_task_id_map.pop(request_id, (None, None, None))  # pyright: ignore[reportPrivateUsage]
                if not entity_id:
                    raise RuntimeError(f"Could not parse entity ID from request ID '{request_id}'")
                if not task_id:
                    raise RuntimeError(f"Could not find matching task ID for entity operation with request ID '{request_id}'")
                entity_task = ctx._pending_tasks.pop(task_id, None)  # pyright: ignore[reportPrivateUsage]
                if not entity_task:
                    if not ctx.is_replaying:
                        self._logger.warning(
                            f"{ctx.instance_id}: Ignoring unexpected entityOperationCompleted event with request ID = {request_id}."
                        )
                    return
                result = None
                if not ph.is_empty(event.entityOperationCompleted.output):
                    result = self._data_converter.deserialize(
                        event.entityOperationCompleted.output.value,
                        entity_task._expected_type,  # pyright: ignore[reportPrivateUsage]
                    )
                ctx._entity_context.recover_lock_after_call(entity_id)  # pyright: ignore[reportPrivateUsage]
                entity_task.complete(result)
                ctx.resume()
            elif event.HasField("entityOperationFailed"):
                request_id = event.entityOperationFailed.requestId
                entity_id, operation, task_id = ctx._entity_task_id_map.pop(request_id, (None, None, None))  # pyright: ignore[reportPrivateUsage]
                if not entity_id:
                    raise RuntimeError(f"Could not parse entity ID from request ID '{request_id}'")
                if operation is None:
                    raise RuntimeError(f"Could not parse operation name from request ID '{request_id}'")
                if not task_id:
                    raise RuntimeError(f"Could not find matching task ID for entity operation with request ID '{request_id}'")
                entity_task = ctx._pending_tasks.pop(task_id, None)  # pyright: ignore[reportPrivateUsage]
                if not entity_task:
                    if not ctx.is_replaying:
                        self._logger.warning(
                            f"{ctx.instance_id}: Ignoring unexpected entityOperationFailed event with request ID = {request_id}."
                        )
                    return
                failure = EntityOperationFailedException(
                    entity_id,
                    operation,
                    event.entityOperationFailed.failureDetails
                )
                ctx._entity_context.recover_lock_after_call(entity_id)  # pyright: ignore[reportPrivateUsage]
                entity_task.fail(str(failure), failure)
                ctx.resume()
            elif event.HasField("orchestratorCompleted"):
                # Bookend event for each replay batch — no action needed.
                pass
            elif event.HasField("executionCompleted"):
                # Terminal marker event — in practice, this never appears during replay.
                pass
            elif event.HasField("executionRewound"):
                # Informational event added when an orchestration is rewound. No action needed.
                pass
            elif event.HasField("genericEvent"):
                # Informational history event with no execution semantics (for
                # example, the marker the Durable Functions extension appends
                # when rewinding an orchestration). Ignored during replay,
                # matching the .NET worker.
                pass
            elif event.HasField("eventSent"):
                action = ctx._pending_actions.pop(event.eventId, None)  # pyright: ignore[reportPrivateUsage]
                if not action:
                    raise _get_non_determinism_error(
                        event.eventId, task.get_name(ctx.send_event)
                    )
                if action.HasField("sendEntityMessage"):
                    # Durable Functions translates entity messages to the
                    # legacy EventSent shape. Preserve the entity bookkeeping
                    # that reconstructs calls and lock requests on replay.
                    entity_message = action.sendEntityMessage
                    entity_target = None
                    if entity_message.HasField("entityOperationCalled"):
                        entity_target = entity_message.entityOperationCalled.targetInstanceId.value
                    elif entity_message.HasField("entityOperationSignaled"):
                        entity_target = entity_message.entityOperationSignaled.targetInstanceId.value
                    elif entity_message.HasField("entityLockRequested"):
                        lock_request = entity_message.entityLockRequested
                        if 0 <= lock_request.position < len(lock_request.lockSet):
                            entity_target = lock_request.lockSet[lock_request.position]
                    elif entity_message.HasField("entityUnlockSent"):
                        entity_target = entity_message.entityUnlockSent.targetInstanceId.value

                    if entity_target != event.eventSent.instanceId:
                        raise _get_wrong_action_type_error(
                            event.eventId,
                            task.get_name(ctx.send_event),
                            action,
                        )

                    if entity_message.HasField("entityOperationCalled"):
                        entity_id, event_id = self._parse_entity_event_sent_input(event)
                        ctx._entity_task_id_map[event_id] = (entity_id, entity_message.entityOperationCalled.operation, event.eventId)  # pyright: ignore[reportPrivateUsage]
                    elif entity_message.HasField("entityLockRequested"):
                        entity_id, event_id = self._parse_entity_event_sent_input(event)
                        ctx._entity_lock_task_id_map[event_id] = (entity_id, event.eventId)  # pyright: ignore[reportPrivateUsage]
                elif not action.HasField("sendEvent"):
                    raise _get_wrong_action_type_error(
                        event.eventId,
                        task.get_name(ctx.send_event),
                        action,
                    )
                elif (
                        action.sendEvent.instance.instanceId
                        != event.eventSent.instanceId
                ):
                    # Python intentionally validates the target during replay,
                    # unlike DurableTask.Core, to avoid silently suppressing
                    # delivery when orchestration code changes the target.
                    raise _get_wrong_action_target_error(
                        event.eventId,
                        method_name=task.get_name(ctx.send_event),
                        expected_instance_id=event.eventSent.instanceId,
                        actual_instance_id=action.sendEvent.instance.instanceId,
                    )
                elif (
                        action.sendEvent.name.casefold()
                        != event.eventSent.name.casefold()
                ):
                    raise _get_wrong_action_name_error(
                        event.eventId,
                        method_name=task.get_name(ctx.send_event),
                        expected_task_name=event.eventSent.name,
                        actual_task_name=action.sendEvent.name,
                    )
            else:
                eventType = event.WhichOneof("eventType")
                raise task.OrchestrationStateError(
                    f"Don't know how to handle event of type '{eventType}'"
                )
        except StopIteration as generatorStopped:
            # The orchestrator generator function completed
            ctx.set_complete(generatorStopped.value, pb.ORCHESTRATION_STATUS_COMPLETED)

    def _parse_entity_event_sent_input(self, event: pb.HistoryEvent) -> tuple[EntityInstanceId, str]:
        try:
            entity_id = EntityInstanceId.parse(event.eventSent.instanceId)
        except ValueError:
            raise RuntimeError(f"Could not parse entity ID from instanceId '{event.eventSent.instanceId}'")
        try:
            event_id = json.loads(event.eventSent.input.value)["id"]
        except (json.JSONDecodeError, KeyError, TypeError) as ex:
            raise RuntimeError(f"Could not parse event ID from eventSent input '{event.eventSent.input.value}'") from ex
        return entity_id, event_id

    def _handle_entity_event_raised(self,
                                    ctx: _RuntimeOrchestrationContext,
                                    event: pb.HistoryEvent,
                                    entity_id: EntityInstanceId | None,
                                    task_id: int | None,
                                    is_lock_event: bool,
                                    operation: str | None = None):
        # This eventRaised represents the result of an entity operation after being translated to the old
        # entity protocol by the Durable WebJobs extension
        if entity_id is None:
            raise RuntimeError(f"Could not retrieve entity ID for entity-related eventRaised with ID '{event.eventId}'")
        if task_id is None:
            raise RuntimeError(f"Could not retrieve task ID for entity-related eventRaised with ID '{event.eventId}'")
        entity_task = ctx._pending_tasks.pop(task_id, None)  # pyright: ignore[reportPrivateUsage]
        if not entity_task:
            raise RuntimeError(f"Could not retrieve entity task for entity-related eventRaised with ID '{event.eventId}'")
        response: dict[str, Any] | None = None
        if not ph.is_empty(event.eventRaised.input):
            response = self._data_converter.deserialize(event.eventRaised.input.value)

        # For entity operation calls (lock acquisitions never fail this way), the legacy WebJobs
        # "old protocol" ResponseMessage signals a failed operation via the presence of an
        # "exceptionType" marker (or a structured "failureDetails" object). The human-readable
        # message lives in the *serialized* "result" field -- "exceptionType" is only the exception
        # type name, not the message -- so deserialize "result" to recover it, matching
        # azure-functions-durable-python / -js. Propagate as a task failure so an awaiting
        # call_entity raises, like the current entity protocol and the .NET SDK.
        if not is_lock_event and isinstance(response, dict) and ph.is_entity_error_response(response):
            raw_result = response.get("result")
            error_content = (
                self._data_converter.deserialize(raw_result) if isinstance(raw_result, str) else raw_result
            )
            failure_details = ph.entity_response_failure_details(response, error_content)
            failure = EntityOperationFailedException(entity_id, operation or "", failure_details)
            ctx._entity_context.recover_lock_after_call(entity_id)  # pyright: ignore[reportPrivateUsage]
            entity_task.fail(str(failure), failure)
            ctx.resume()
            return

        result = None
        if response is not None and not is_lock_event:
            # The legacy protocol wraps the result as {"result": <serialized>},
            # where the value is a serialized JSON string (like the new protocol's
            # entityOperationCompleted.output). Deserialize it -- not coerce -- so
            # the value is fully parsed and the expected type applied; coercing
            # would skip JSON parsing and leave it double-encoded (e.g. '"done"').
            # Skipped for lock-granted events: those carry no operation result
            # (the payload's "result" is empty), and the lock branch below
            # ignores ``result`` entirely, so deserializing it would only raise.
            result = self._data_converter.deserialize(
                response["result"],
                entity_task._expected_type,  # pyright: ignore[reportPrivateUsage]
            )
        if is_lock_event:
            ctx._entity_context.complete_acquire(event.eventRaised.name)  # pyright: ignore[reportPrivateUsage]
            entity_task.complete(EntityLock(ctx))
        else:
            ctx._entity_context.recover_lock_after_call(entity_id)  # pyright: ignore[reportPrivateUsage]
            entity_task.complete(result)
        ctx.resume()

    def evaluate_orchestration_versioning(self, versioning: VersioningOptions | None, orchestration_version: str | None) -> pb.TaskFailureDetails | None:
        if versioning is None:
            return None
        version_comparison = self.compare_versions(orchestration_version, versioning.version)
        if versioning.match_strategy == VersionMatchStrategy.NONE:
            return None
        elif versioning.match_strategy == VersionMatchStrategy.STRICT:
            if version_comparison != 0:
                return pb.TaskFailureDetails(
                    errorType="VersionMismatch",
                    errorMessage=f"The orchestration version '{orchestration_version}' does not match the worker version '{versioning.version}'.",
                    isNonRetriable=True,
                )
        elif versioning.match_strategy == VersionMatchStrategy.CURRENT_OR_OLDER:
            if version_comparison > 0:
                return pb.TaskFailureDetails(
                    errorType="VersionMismatch",
                    errorMessage=f"The orchestration version '{orchestration_version}' is greater than the worker version '{versioning.version}'.",
                    isNonRetriable=True,
                )
        else:
            # If there is a type of versioning we don't understand, it is better to treat it as a versioning failure.
            return pb.TaskFailureDetails(
                errorType="VersionMismatch",
                errorMessage=f"The version match strategy '{versioning.match_strategy}' is unknown.",
                isNonRetriable=True,
            )

    def compare_versions(self, source_version: str | None, default_version: str | None) -> int:
        if not source_version and not default_version:
            return 0
        if not source_version:
            return -1
        if not default_version:
            return 1
        try:
            source_version_parsed = parse(source_version)
            default_version_parsed = parse(default_version)
            return (source_version_parsed > default_version_parsed) - (source_version_parsed < default_version_parsed)
        except InvalidVersion:
            return (source_version > default_version) - (source_version < default_version)


def _is_being_cancelled() -> bool:
    """Returns True if the current task has been asked to cancel.

    Tells a cancellation of the task apart from a CancelledError that merely
    propagates from code it awaits, such as a cancelled future.
    """
    current = asyncio.current_task()
    return current is not None and current.cancelling() > 0


async def _wait_until_done(future: asyncio.Future[Any]) -> None:
    """Waits for ``future`` to finish, even if the caller is cancelled meanwhile.

    Used where the work behind ``future`` can't be interrupted, such as an RPC
    running in a thread. This function never cancels ``future``, and it leaves
    the outcome to whoever else observes it: exceptions are not raised here.
    """
    while not future.done():
        try:
            await asyncio.wait({future})
        except asyncio.CancelledError:
            continue
    if not future.cancelled():
        # Mark the exception as retrieved; callers that care check the future.
        future.exception()


@dataclass
class _AsyncActivityHandle:
    """An activity running on the async activity loop, seen from another loop."""
    done: asyncio.Future[Any]
    cancel: Callable[[], None]


class _AsyncActivityLoop:
    """Runs ``async def`` activities on an event loop in a dedicated thread.

    The worker's own event loop receives work items and reconnects to the
    sidecar, which involves blocking calls. Running activities on a separate
    loop keeps those calls from stalling activities, and keeps an activity that
    blocks its loop from stalling the dispatch of other work items.

    The loop starts with the first activity and stops with :meth:`stop`.
    """

    def __init__(self):
        self._lock = Lock()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: Thread | None = None

    def start(self, coro: Any) -> _AsyncActivityHandle:
        """Starts ``coro`` on the activity loop.

        Must be called from a running event loop. The returned handle's
        ``done`` future belongs to that loop and completes once ``coro`` has
        finished, including after ``cancel()``.
        """
        caller_loop = asyncio.get_running_loop()
        done: asyncio.Future[Any] = caller_loop.create_future()
        activity_loop = self._get_loop()
        task: asyncio.Task[Any] | None = None

        def resolve(finished: asyncio.Task[Any]) -> None:
            if done.done():
                return
            if finished.cancelled():
                done.cancel()
            elif finished.exception() is not None:
                done.set_exception(cast(BaseException, finished.exception()))
            else:
                done.set_result(finished.result())

        def run() -> None:
            nonlocal task
            task = activity_loop.create_task(coro)
            task.add_done_callback(
                lambda finished: caller_loop.call_soon_threadsafe(resolve, finished)
            )

        def cancel_on_activity_loop() -> None:
            # Callbacks run in the order they were scheduled, so ``run`` has
            # already created the task.
            assert task is not None
            task.cancel()

        def cancel() -> None:
            activity_loop.call_soon_threadsafe(cancel_on_activity_loop)

        activity_loop.call_soon_threadsafe(run)
        return _AsyncActivityHandle(done=done, cancel=cancel)

    def stop(self) -> None:
        """Stops the loop once its pending callbacks have run, and waits for its thread."""
        with self._lock:
            loop, thread = self._loop, self._thread
            self._loop = self._thread = None
        if loop is not None and thread is not None:
            loop.call_soon_threadsafe(loop.stop)
            thread.join()

    def _get_loop(self) -> asyncio.AbstractEventLoop:
        with self._lock:
            if self._loop is None:
                loop = asyncio.new_event_loop()
                thread = Thread(
                    target=self._run_loop,
                    args=(loop,),
                    name="DurableTask-async-activities",
                    daemon=True,
                )
                thread.start()
                self._loop, self._thread = loop, thread
            return self._loop

    @staticmethod
    def _run_loop(loop: asyncio.AbstractEventLoop) -> None:
        asyncio.set_event_loop(loop)
        try:
            loop.run_forever()
        finally:
            try:
                loop.run_until_complete(loop.shutdown_asyncgens())
                loop.run_until_complete(loop.shutdown_default_executor())
            finally:
                loop.close()


class _ActivityExecutor:
    def __init__(self, registry: _Registry, logger: logging.Logger,
                 data_converter: DataConverter):
        self._registry = registry
        self._logger = logger
        self._data_converter = data_converter

    def execute(
            self,
            orchestration_id: str,
            name: str,
            task_id: int,
            encoded_input: str | None,
    ) -> str | None:
        """Executes an activity function and returns the serialized result, if any."""
        fn, ctx, activity_input = self.prepare(orchestration_id, name, task_id, encoded_input)

        # Execute the activity function
        activity_output = fn(ctx, activity_input)
        if inspect.iscoroutine(activity_output):
            # A coroutine can't be serialized; it usually means an async
            # function the worker didn't recognize as one, e.g. behind a
            # synchronous decorator.
            activity_output.close()
            raise TypeError(
                f"Activity '{name}' returned a coroutine from a synchronous call. "
                "Register an 'async def' function so the worker awaits it."
            )

        return self.serialize_output(orchestration_id, name, task_id, activity_output)

    def prepare(
            self,
            orchestration_id: str,
            name: str,
            task_id: int,
            encoded_input: str | None,
    ) -> tuple[task.Activity[Any, Any], task.ActivityContext, Any]:
        """Looks up an activity and deserializes its input, ready to call it."""
        self._logger.debug(
            f"{orchestration_id}/{task_id}: Executing activity '{name}'..."
        )
        fn = self._registry.get_activity(name)
        if not fn:
            raise ActivityNotRegisteredError(
                f"Activity function named '{name}' was not registered!"
            )

        input_type = type_discovery.activity_input_type(fn, self._data_converter) if encoded_input else None
        activity_input = self._data_converter.deserialize(encoded_input, input_type)
        ctx = task.ActivityContext(orchestration_id, task_id)
        return fn, ctx, activity_input

    def serialize_output(
            self,
            orchestration_id: str,
            name: str,
            task_id: int,
            activity_output: Any,
    ) -> str | None:
        """Serializes an activity's result."""
        encoded_output = self._data_converter.serialize(activity_output)
        chars = len(encoded_output) if encoded_output else 0
        self._logger.debug(
            f"{orchestration_id}/{task_id}: Activity '{name}' completed successfully with {chars} char(s) of encoded output."
        )
        return encoded_output


class _EntityMethodSignatureCache:
    """Bounded, thread-safe cache of reflected entity method signatures.

    Dispatching an operation on a class-based entity requires knowing whether
    the target method declares a required parameter, which is answered with an
    ``inspect.signature()`` call. The answer depends only on the entity type
    and the operation name, so it is cached here and shared across entity
    batches (and therefore across the worker threads that process them
    concurrently).

    The cache is bounded because entity types and operation names originate
    from user code and are unbounded in principle; once the limit is reached
    the oldest entries are evicted instead of growing without limit.
    """

    DEFAULT_MAX_SIZE = 1024

    def __init__(self, max_size: int = DEFAULT_MAX_SIZE):
        self._max_size = max(1, max_size)
        self._lock = Lock()
        self._entries: dict[tuple[type, str], bool] = {}

    def get(self, key: tuple[type, str]) -> bool | None:
        """Returns the cached result for ``key``, or ``None`` when not cached."""
        return self._entries.get(key)

    def __setitem__(self, key: tuple[type, str], value: bool) -> None:
        with self._lock:
            self._entries[key] = value
            # Dicts preserve insertion order, so the first key is the oldest.
            while len(self._entries) > self._max_size:
                self._entries.pop(next(iter(self._entries)), None)

    def __contains__(self, key: object) -> bool:
        return key in self._entries

    def __len__(self) -> int:
        return len(self._entries)


class _EntityExecutor:
    def __init__(self, registry: _Registry, logger: logging.Logger,
                 data_converter: DataConverter,
                 entity_method_cache: _EntityMethodSignatureCache | None = None):
        self._registry = registry
        self._logger = logger
        self._data_converter = data_converter
        # When the caller supplies a cache (the worker does), reflected entity
        # method signatures are shared with it and therefore survive beyond the
        # lifetime of this executor.
        self._entity_method_cache: _EntityMethodSignatureCache = (
            entity_method_cache
            if entity_method_cache is not None
            else _EntityMethodSignatureCache()
        )

    def execute(
            self,
            orchestration_id: str,
            entity_id: EntityInstanceId,
            operation: str,
            state: StateShim,
            encoded_input: str | None,
    ) -> str | None:
        """Executes an entity function and returns the serialized result, if any."""
        self._logger.debug(
            f"{orchestration_id}: Executing entity '{entity_id}'..."
        )
        fn = self._registry.get_entity(entity_id.entity)
        if not fn:
            raise EntityNotRegisteredError(
                f"Entity function named '{entity_id.entity}' was not registered!"
            )

        input_type = type_discovery.entity_input_type(fn, operation, self._data_converter) if encoded_input else None
        entity_input = self._data_converter.deserialize(encoded_input, input_type)
        ctx = EntityContext(orchestration_id, operation, state, entity_id, self._data_converter)

        if isinstance(fn, type) and issubclass(fn, DurableEntity):
            entity_instance = fn()
            if not hasattr(entity_instance, operation):
                raise AttributeError(f"Entity '{entity_id}' does not have operation '{operation}'")
            method = getattr(entity_instance, operation)
            if not callable(method):
                raise TypeError(f"Entity operation '{operation}' is not callable")
            # Execute the entity method
            entity_instance._initialize_entity_context(ctx)  # pyright: ignore[reportPrivateUsage]
            cache_key = (type(entity_instance), operation)
            has_required_param = self._entity_method_cache.get(cache_key)
            if has_required_param is None:
                sig = inspect.signature(method)
                has_required_param = any(
                    p.default == inspect.Parameter.empty
                    for p in sig.parameters.values()
                    if p.kind not in (inspect.Parameter.VAR_POSITIONAL,
                                      inspect.Parameter.VAR_KEYWORD)
                )
                self._entity_method_cache[cache_key] = has_required_param
            if has_required_param or entity_input is not None:
                entity_output = method(entity_input)
            else:
                entity_output = method()
        else:
            # Execute the entity function
            entity_output = fn(ctx, entity_input)

        encoded_output = self._data_converter.serialize(entity_output)
        chars = len(encoded_output) if encoded_output else 0
        self._logger.debug(
            f"{orchestration_id}: Entity '{entity_id}' completed successfully with {chars} char(s) of encoded output."
        )
        return encoded_output


def _get_non_determinism_error(
        task_id: int, action_name: str
) -> task.NonDeterminismError:
    return task.NonDeterminismError(
        f"A previous execution called {action_name} with ID={task_id}, but the current "
        f"execution doesn't have this action with this ID. This problem occurs when either "
        f"the orchestration has non-deterministic logic or if the code was changed after an "
        f"instance of this orchestration already started running."
    )


def _get_wrong_action_type_error(
        task_id: int, expected_method_name: str, action: pb.OrchestratorAction
) -> task.NonDeterminismError:
    unexpected_method_name = _get_method_name_for_action(action)
    return task.NonDeterminismError(
        f"Failed to restore orchestration state due to a history mismatch: A previous execution called "
        f"{expected_method_name} with ID={task_id}, but the current execution is instead trying to call "
        f"{unexpected_method_name} as part of rebuilding it's history. This kind of mismatch can happen if an "
        f"orchestration has non-deterministic logic or if the code was changed after an instance of this "
        f"orchestration already started running."
    )


def _get_wrong_action_name_error(
        task_id: int, method_name: str, expected_task_name: str, actual_task_name: str
) -> task.NonDeterminismError:
    return task.NonDeterminismError(
        f"Failed to restore orchestration state due to a history mismatch: A previous execution called "
        f"{method_name} with name='{expected_task_name}' and sequence number {task_id}, but the current "
        f"execution is instead trying to call {actual_task_name} as part of rebuilding it's history. "
        f"This kind of mismatch can happen if an orchestration has non-deterministic logic or if the code "
        f"was changed after an instance of this orchestration already started running."
    )


def _get_wrong_action_target_error(
        task_id: int,
        method_name: str,
        expected_instance_id: str,
        actual_instance_id: str,
) -> task.NonDeterminismError:
    return task.NonDeterminismError(
        f"Failed to restore orchestration state due to a history mismatch: A previous execution called "
        f"{method_name} with target instance ID='{expected_instance_id}' and sequence number {task_id}, but the "
        f"current execution is instead targeting instance ID='{actual_instance_id}' as part of rebuilding its "
        f"history. This kind of mismatch can happen if an orchestration has non-deterministic logic or if the "
        f"code was changed after an instance of this orchestration already started running."
    )


def _get_method_name_for_action(action: pb.OrchestratorAction) -> str:
    action_type = action.WhichOneof("orchestratorActionType")
    match action_type:
        case "scheduleTask":
            return task.get_name(task.OrchestrationContext.call_activity)
        case "createTimer":
            return task.get_name(task.OrchestrationContext.create_timer)
        case "createSubOrchestration":
            return task.get_name(task.OrchestrationContext.call_sub_orchestrator)
        case "sendEvent":
            return task.get_name(task.OrchestrationContext.send_event)
        case "sendEntityMessage":
            entity_message = action.sendEntityMessage
            if entity_message.HasField("entityOperationCalled"):
                return task.get_name(task.OrchestrationContext.call_entity)
            if entity_message.HasField("entityOperationSignaled"):
                return task.get_name(task.OrchestrationContext.signal_entity)
            if (
                    entity_message.HasField("entityLockRequested")
                    or entity_message.HasField("entityUnlockSent")
            ):
                return task.get_name(task.OrchestrationContext.lock_entities)
            raise NotImplementedError(
                "SendEntityMessage action type not supported!")
        case _:
            raise NotImplementedError(f"Action type '{action_type}' not supported!")


def _get_new_event_summary(new_events: Sequence[pb.HistoryEvent]) -> str:
    """Returns a summary of the new events that can be used for logging."""
    if not new_events:
        return "[]"
    elif len(new_events) == 1:
        return f"[{new_events[0].WhichOneof('eventType')}]"
    else:
        counts: dict[str, int] = {}
        for event in new_events:
            event_type = event.WhichOneof("eventType")
            counts[event_type] = counts.get(event_type, 0) + 1
        return f"[{', '.join(f'{name}={count}' for name, count in counts.items())}]"


def _get_action_summary(new_actions: Sequence[pb.OrchestratorAction]) -> str:
    """Returns a summary of the new actions that can be used for logging."""
    if not new_actions:
        return "[]"
    elif len(new_actions) == 1:
        return f"[{new_actions[0].WhichOneof('orchestratorActionType')}]"
    else:
        counts: dict[str, int] = {}
        for action in new_actions:
            action_type = action.WhichOneof("orchestratorActionType")
            counts[action_type] = counts.get(action_type, 0) + 1
        return f"[{', '.join(f'{name}={count}' for name, count in counts.items())}]"


def _is_suspendable(event: pb.HistoryEvent) -> bool:
    """Returns true if the event is one that can be suspended and resumed."""
    return event.WhichOneof("eventType") not in [
        "executionResumed",
        "executionTerminated",
    ]


class _AsyncWorkerManager:
    def __init__(self, concurrency_options: ConcurrencyOptions, logger: logging.Logger):
        self.concurrency_options = concurrency_options
        self._logger = logger

        self.activity_semaphore: asyncio.Semaphore | None = None
        self.orchestration_semaphore: asyncio.Semaphore | None = None
        self.entity_semaphore: asyncio.Semaphore | None = None
        # Don't create queues here - defer until we have an event loop
        self.activity_queue: asyncio.Queue[_WorkItem] | None = None
        self.orchestration_queue: asyncio.Queue[_WorkItem] | None = None
        self.entity_batch_queue: asyncio.Queue[_WorkItem] | None = None
        self._queue_event_loop: asyncio.AbstractEventLoop | None = None
        # Store work items when no event loop is available
        self._pending_activity_work: list[_WorkItem] = []
        self._pending_orchestration_work: list[_WorkItem] = []
        self._pending_entity_batch_work: list[_WorkItem] = []
        self.thread_pool = self._create_thread_pool()
        self._pool_is_shutdown = False
        self._shutdown = False

    def _create_thread_pool(self) -> ThreadPoolExecutor:
        return ThreadPoolExecutor(
            max_workers=self.concurrency_options.maximum_thread_pool_workers,
            thread_name_prefix="DurableTask",
        )

    def _ensure_thread_pool(self) -> None:
        # Track the pool's shutdown state explicitly instead of reading
        # ``ThreadPoolExecutor._shutdown`` (which is a CPython implementation
        # detail and not part of ``concurrent.futures``'s public API).
        if self._pool_is_shutdown:
            self.thread_pool = self._create_thread_pool()
            self._pool_is_shutdown = False

    def prepare_for_run(self) -> None:
        self._shutdown = False
        self._ensure_thread_pool()

    def _ensure_queues_for_current_loop(self) -> None:
        """Ensure queues are bound to the current event loop."""
        try:
            current_loop = asyncio.get_running_loop()
        except RuntimeError:
            # No event loop running, can't create queues
            return

        # Check if queues are already properly set up for current loop
        if self._queue_event_loop is current_loop:
            if self.activity_queue is not None and self.orchestration_queue is not None and self.entity_batch_queue is not None:
                # Queues are already bound to the current loop and exist
                return

        # Need to recreate queues for the current event loop
        # First, preserve any existing work items
        existing_activity_items: list[_WorkItem] = []
        existing_orchestration_items: list[_WorkItem] = []
        existing_entity_batch_items: list[_WorkItem] = []

        if self.activity_queue is not None:
            try:
                while not self.activity_queue.empty():
                    existing_activity_items.append(self.activity_queue.get_nowait())
            except Exception:
                pass

        if self.orchestration_queue is not None:
            try:
                while not self.orchestration_queue.empty():
                    existing_orchestration_items.append(
                        self.orchestration_queue.get_nowait()
                    )
            except Exception:
                pass

        if self.entity_batch_queue is not None:
            try:
                while not self.entity_batch_queue.empty():
                    existing_entity_batch_items.append(
                        self.entity_batch_queue.get_nowait()
                    )
            except Exception:
                pass

        # Create fresh queues for the current event loop
        self.activity_queue = asyncio.Queue()
        self.orchestration_queue = asyncio.Queue()
        self.entity_batch_queue = asyncio.Queue()
        self._queue_event_loop = current_loop

        # Restore the work items to the new queues
        for item in existing_activity_items:
            self.activity_queue.put_nowait(item)
        for item in existing_orchestration_items:
            self.orchestration_queue.put_nowait(item)
        for item in existing_entity_batch_items:
            self.entity_batch_queue.put_nowait(item)

        # Move pending work items to the queues
        for item in self._pending_activity_work:
            self.activity_queue.put_nowait(item)
        for item in self._pending_orchestration_work:
            self.orchestration_queue.put_nowait(item)
        for item in self._pending_entity_batch_work:
            self.entity_batch_queue.put_nowait(item)

        # Clear the pending work lists
        self._pending_activity_work.clear()
        self._pending_orchestration_work.clear()
        self._pending_entity_batch_work.clear()

    async def run(self) -> None:
        self._ensure_thread_pool()

        # Ensure queues are properly bound to the current event loop
        self._ensure_queues_for_current_loop()

        # Create semaphores in the current event loop
        self.activity_semaphore = asyncio.Semaphore(
            self.concurrency_options.maximum_concurrent_activity_work_items
        )
        self.orchestration_semaphore = asyncio.Semaphore(
            self.concurrency_options.maximum_concurrent_orchestration_work_items
        )
        self.entity_semaphore = asyncio.Semaphore(
            self.concurrency_options.maximum_concurrent_entity_work_items
        )

        # Start background consumers for each work type
        try:
            if self.activity_queue is not None and self.orchestration_queue is not None \
                    and self.entity_batch_queue is not None:
                await asyncio.gather(
                    self._consume_queue(self.activity_queue, self.activity_semaphore),
                    self._consume_queue(
                        self.orchestration_queue, self.orchestration_semaphore
                    ),
                    self._consume_queue(
                        self.entity_batch_queue, self.entity_semaphore
                    )
                )
        except Exception as queue_exception:
            self._logger.error(f"Shutting down worker - Uncaught error in worker manager: {queue_exception}")
            while self.activity_queue is not None and not self.activity_queue.empty():
                try:
                    _func, cancellation_func, args, kwargs = self.activity_queue.get_nowait()
                    await self._run_func(cancellation_func, *args, **kwargs)
                    self._logger.error(f"Activity work item args: {args}, kwargs: {kwargs}")
                except asyncio.QueueEmpty:
                    # Queue was empty, no cancellation needed
                    pass
                except Exception as cancellation_exception:
                    self._logger.error(f"Uncaught error while cancelling activity work item: {cancellation_exception}")
            while self.orchestration_queue is not None and not self.orchestration_queue.empty():
                try:
                    _func, cancellation_func, args, kwargs = self.orchestration_queue.get_nowait()
                    await self._run_func(cancellation_func, *args, **kwargs)
                    self._logger.error(f"Orchestration work item args: {args}, kwargs: {kwargs}")
                except asyncio.QueueEmpty:
                    # Queue was empty, no cancellation needed
                    pass
                except Exception as cancellation_exception:
                    self._logger.error(f"Uncaught error while cancelling orchestration work item: {cancellation_exception}")
            while self.entity_batch_queue is not None and not self.entity_batch_queue.empty():
                try:
                    _func, cancellation_func, args, kwargs = self.entity_batch_queue.get_nowait()
                    await self._run_func(cancellation_func, *args, **kwargs)
                    self._logger.error(f"Entity batch work item args: {args}, kwargs: {kwargs}")
                except asyncio.QueueEmpty:
                    # Queue was empty, no cancellation needed
                    pass
                except Exception as cancellation_exception:
                    self._logger.error(f"Uncaught error while cancelling entity batch work item: {cancellation_exception}")
            self.shutdown()
        finally:
            if not self._pool_is_shutdown:
                self.thread_pool.shutdown(wait=True)
                self._pool_is_shutdown = True

    async def _consume_queue(self, queue: asyncio.Queue[_WorkItem], semaphore: asyncio.Semaphore) -> None:
        # Set of running tasks. Completed tasks remove themselves through a done
        # callback so that this loop never has to scan the whole set.
        running_tasks: set[asyncio.Task[Any]] = set()

        while True:
            # Exit if shutdown is set and the queue is empty and no tasks are running
            if self._shutdown and queue.empty() and not running_tasks:
                break

            # Reserve concurrency capacity *before* dequeuing a work item so that
            # the number of allocated tasks stays bounded by the configured
            # concurrency limit instead of growing with the queue depth. The
            # permit is handed off to the task created below, which releases it
            # once the work item has been processed.
            await semaphore.acquire()
            permit_owned = True
            try:
                try:
                    work = await asyncio.wait_for(queue.get(), timeout=1.0)
                except TimeoutError:
                    continue

                func, cancellation_func, args, kwargs = work
                # Create a concurrent task for processing
                task = asyncio.create_task(
                    self._process_work_item(semaphore, queue, func, cancellation_func, args, kwargs)
                )
                permit_owned = False
                running_tasks.add(task)
                task.add_done_callback(running_tasks.discard)
            finally:
                if permit_owned:
                    semaphore.release()

    async def _process_work_item(
            self, semaphore: asyncio.Semaphore, queue: asyncio.Queue[_WorkItem],
            func: Callable[..., Any], cancellation_func: Callable[..., Any],
            args: tuple[Any, ...], kwargs: dict[str, Any]
    ) -> None:
        # The semaphore permit is acquired by ``_consume_queue`` before this task
        # is created and is released here once the work item is done.
        try:
            await self._run_func(func, *args, **kwargs)
        except Exception as work_exception:
            self._logger.error(f"Uncaught error while processing work item, item will be abandoned: {work_exception}")
            try:
                await self._run_func(cancellation_func, *args, **kwargs)
            except Exception:
                self._logger.exception("Could not confirm work-item abandonment")
        finally:
            try:
                queue.task_done()
            finally:
                semaphore.release()

    async def _run_func(self, func: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        if inspect.iscoroutinefunction(func):
            return await func(*args, **kwargs)
        else:
            loop = asyncio.get_running_loop()
            self._ensure_thread_pool()
            return await loop.run_in_executor(
                self.thread_pool, lambda: func(*args, **kwargs)
            )

    def submit_activity(
            self, func: Callable[..., Any], cancellation_func: Callable[..., Any],
            *args: Any, **kwargs: Any
    ) -> None:
        if self._shutdown:
            raise RuntimeError("Cannot submit new work items after shutdown has been initiated.")
        work_item = (func, cancellation_func, args, kwargs)
        self._ensure_queues_for_current_loop()
        if self.activity_queue is not None:
            self.activity_queue.put_nowait(work_item)
        else:
            # No event loop running, store in pending list
            self._pending_activity_work.append(work_item)

    def submit_orchestration(
            self, func: Callable[..., Any], cancellation_func: Callable[..., Any],
            *args: Any, **kwargs: Any
    ) -> None:
        if self._shutdown:
            raise RuntimeError("Cannot submit new work items after shutdown has been initiated.")
        work_item = (func, cancellation_func, args, kwargs)
        self._ensure_queues_for_current_loop()
        if self.orchestration_queue is not None:
            self.orchestration_queue.put_nowait(work_item)
        else:
            # No event loop running, store in pending list
            self._pending_orchestration_work.append(work_item)

    def submit_entity_batch(
            self, func: Callable[..., Any], cancellation_func: Callable[..., Any],
            *args: Any, **kwargs: Any
    ) -> None:
        if self._shutdown:
            raise RuntimeError("Cannot submit new work items after shutdown has been initiated.")
        work_item = (func, cancellation_func, args, kwargs)
        self._ensure_queues_for_current_loop()
        if self.entity_batch_queue is not None:
            self.entity_batch_queue.put_nowait(work_item)
        else:
            # No event loop running, store in pending list
            self._pending_entity_batch_work.append(work_item)

    def shutdown(self) -> None:
        self._shutdown = True

    async def reset_for_new_run(self) -> None:
        """Reset the manager state for a new run."""
        self.prepare_for_run()
        # Clear any existing queues - they'll be recreated when needed
        if self.activity_queue is not None:
            # Clear existing queue by creating a new one
            # This ensures no items from previous runs remain
            try:
                while not self.activity_queue.empty():
                    _func, cancellation_func, args, kwargs = self.activity_queue.get_nowait()
                    await self._run_func(cancellation_func, *args, **kwargs)
            except Exception as reset_exception:
                self._logger.warning(f"Error while clearing activity queue during reset: {reset_exception}")
        if self.orchestration_queue is not None:
            try:
                while not self.orchestration_queue.empty():
                    _func, cancellation_func, args, kwargs = self.orchestration_queue.get_nowait()
                    await self._run_func(cancellation_func, *args, **kwargs)
            except Exception as reset_exception:
                self._logger.warning(f"Error while clearing orchestration queue during reset: {reset_exception}")
        if self.entity_batch_queue is not None:
            try:
                while not self.entity_batch_queue.empty():
                    _func, cancellation_func, args, kwargs = self.entity_batch_queue.get_nowait()
                    await self._run_func(cancellation_func, *args, **kwargs)
            except Exception as reset_exception:
                self._logger.warning(f"Error while clearing entity queue during reset: {reset_exception}")
        # Clear pending work lists
        self._pending_activity_work.clear()
        self._pending_orchestration_work.clear()
        self._pending_entity_batch_work.clear()


# Export public API
__all__ = ["ConcurrencyOptions", "TaskHubGrpcWorker"]
