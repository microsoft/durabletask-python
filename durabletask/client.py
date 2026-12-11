# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

import asyncio
import logging
import threading
import time
import uuid
from collections.abc import Generator, Iterable, Sequence
from contextlib import contextmanager
from contextvars import Context
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import Enum
from typing import Any, Generic, Protocol, Self, TypeVar, cast, overload

import grpc
import grpc.aio
from google.protobuf import wrappers_pb2

import durabletask.history as history
from durabletask.entities import EntityInstanceId
from durabletask.entities.entity_metadata import EntityMetadata
from durabletask.grpc_options import (
    GrpcChannelOptions,
    GrpcClientResiliencyOptions,
)
import durabletask.internal.helpers as helpers
import durabletask.internal.history_helpers as history_helpers
import durabletask.internal.orchestrator_service_pb2 as pb
import durabletask.internal.orchestrator_service_pb2_grpc as stubs
import durabletask.internal.shared as shared
import durabletask.internal.tracing as tracing
from durabletask import task
from durabletask.internal.grpc_cookies import (
    create_async_cookie_interceptors,
    create_cookie_interceptor,
)
from durabletask.internal.grpc_resiliency import (
    AsyncClientResiliencyInterceptor,
    ClientResiliencyInterceptor,
    FailureTracker,
)
from durabletask.internal.client_helpers import (
    build_query_entities_req,
    build_query_instances_req,
    build_purge_by_filter_req,
    build_raise_event_req,
    build_schedule_new_orchestration_req,
    build_signal_entity_req,
    build_terminate_req,
    check_continuation_token,
    log_completion_state,
    prepare_async_interceptors,
    prepare_sync_interceptors,
)
from durabletask.payload import helpers as payload_helpers
from durabletask.payload.store import PayloadStore
from durabletask.serialization import DEFAULT_DATA_CONVERTER, DataConverter, JsonDataConverter

TInput = TypeVar('TInput')
TOutput = TypeVar('TOutput')
TItem = TypeVar('TItem')
T = TypeVar('T')


class OrchestrationStatus(Enum):
    """The status of an orchestration instance."""
    RUNNING = pb.ORCHESTRATION_STATUS_RUNNING
    COMPLETED = pb.ORCHESTRATION_STATUS_COMPLETED
    FAILED = pb.ORCHESTRATION_STATUS_FAILED
    CANCELED = pb.ORCHESTRATION_STATUS_CANCELED
    TERMINATED = pb.ORCHESTRATION_STATUS_TERMINATED
    CONTINUED_AS_NEW = pb.ORCHESTRATION_STATUS_CONTINUED_AS_NEW
    PENDING = pb.ORCHESTRATION_STATUS_PENDING
    SUSPENDED = pb.ORCHESTRATION_STATUS_SUSPENDED

    def __str__(self) -> str:
        return cast(str, helpers.get_orchestration_status_str(self.value))


@dataclass
class OrchestrationIdReusePolicy:
    """Control duplicate instance IDs when scheduling an orchestration.

    ``dedupe_statuses`` lists existing-instance statuses that must not be
    replaced. Other stable statuses permit replacement if supported by the
    backend. ``None`` preserves backend defaults; an empty sequence permits
    replacement in every stable status. ``CONTINUED_AS_NEW`` is a transition,
    not a configurable instance status.

    This policy does not provide an atomic no-op/ignore action. Replacement
    behavior and support are determined by the backend.
    """

    dedupe_statuses: Sequence[OrchestrationStatus] | None = None


@dataclass
class OrchestrationState:
    instance_id: str
    name: str
    runtime_status: OrchestrationStatus
    created_at: datetime
    last_updated_at: datetime
    serialized_input: str | None
    serialized_output: str | None
    serialized_custom_status: str | None
    failure_details: task.FailureDetails | None
    # Converter used by the typed accessors below. Defaults to the SDK's JSON
    # converter; the client populates it with its own converter so custom
    # serialization applies on the read side too. Excluded from equality/repr so
    # two states with equal payloads remain equal regardless of converter.
    _data_converter: DataConverter = field(
        default=DEFAULT_DATA_CONVERTER, compare=False, repr=False)

    @overload
    def get_input(self, expected_type: type[T]) -> T | None:
        ...

    @overload
    def get_input(self, expected_type: None = ...) -> Any:
        ...

    def get_input(self, expected_type: type | None = None) -> Any:
        """Deserialize the orchestration's input.

        Parameters
        ----------
        expected_type : type | None
            Optional type used to reconstruct the input. When provided, the
            payload is coerced to this type (dataclasses are constructed from
            their dict payloads, types exposing a ``from_json()`` classmethod
            are reconstructed via that hook) and the return value is typed as
            ``expected_type | None``. When omitted, the raw deserialized JSON is
            returned.

        Returns
        -------
        Any
            The deserialized input, or None if there is no input.
        """
        if self.serialized_input is None:
            return None
        return self._data_converter.deserialize(self.serialized_input, expected_type)

    @overload
    def get_output(self, expected_type: type[T]) -> T | None:
        ...

    @overload
    def get_output(self, expected_type: None = ...) -> Any:
        ...

    def get_output(self, expected_type: type | None = None) -> Any:
        """Deserialize the orchestration's output.

        Parameters
        ----------
        expected_type : type | None
            Optional type used to reconstruct the output. When provided, the
            payload is coerced to this type (dataclasses are constructed from
            their dict payloads, types exposing a ``from_json()`` classmethod
            are reconstructed via that hook) and the return value is typed as
            ``expected_type | None``. When omitted, the raw deserialized JSON is
            returned.

        Returns
        -------
        Any
            The deserialized output, or None if there is no output.
        """
        if self.serialized_output is None:
            return None
        return self._data_converter.deserialize(self.serialized_output, expected_type)

    @overload
    def get_custom_status(self, expected_type: type[T]) -> T | None:
        ...

    @overload
    def get_custom_status(self, expected_type: None = ...) -> Any:
        ...

    def get_custom_status(self, expected_type: type | None = None) -> Any:
        """Deserialize the orchestration's custom status.

        Parameters
        ----------
        expected_type : type | None
            Optional type used to reconstruct the custom status. When provided,
            the payload is coerced to this type (dataclasses are constructed
            from their dict payloads, types exposing a ``from_json()``
            classmethod are reconstructed via that hook) and the return value is
            typed as ``expected_type | None``. When omitted, the raw
            deserialized JSON is returned.

        Returns
        -------
        Any
            The deserialized custom status, or None if there is no custom status.
        """
        if self.serialized_custom_status is None:
            return None
        return self._data_converter.deserialize(self.serialized_custom_status, expected_type)

    def raise_if_failed(self):
        if self.failure_details is not None:
            raise OrchestrationFailedError(
                f"Orchestration '{self.instance_id}' failed: {self.failure_details.message}",
                self.failure_details)


@dataclass
class OrchestrationQuery:
    created_time_from: datetime | None = None
    created_time_to: datetime | None = None
    runtime_status: list[OrchestrationStatus] | None = None
    # Some backends don't respond well with max_instance_count = None, so we use the integer limit for non-paginated
    # results instead.
    max_instance_count: int | None = (1 << 31) - 1
    fetch_inputs_and_outputs: bool = False
    instance_id_prefix: str | None = None
    task_hub_names: list[str] | None = None


@dataclass
class EntityQuery:
    instance_id_starts_with: str | None = None
    last_modified_from: datetime | None = None
    last_modified_to: datetime | None = None
    include_state: bool = True
    include_transient: bool = False
    page_size: int | None = None


@dataclass
class PurgeInstancesResult:
    """The outcome of a purge operation.

    ``is_complete`` is ``None`` when the backend does not report whether the
    purge completed, ``False`` when the operation stopped before completion,
    and ``True`` when it completed.
    """

    deleted_instance_count: int
    is_complete: bool | None


@dataclass
class Page(Generic[TItem]):
    items: list[TItem]
    continuation_token: str | None


@dataclass
class CleanEntityStorageResult:
    empty_entities_removed: int
    orphaned_locks_released: int


class OrchestrationFailedError(Exception):
    def __init__(self, message: str, failure_details: task.FailureDetails):
        super().__init__(message)
        self._failure_details = failure_details

    @property
    def failure_details(self):
        return self._failure_details


def new_orchestration_state(
        instance_id: str, res: pb.GetInstanceResponse,
        data_converter: DataConverter | None = None) -> OrchestrationState | None:
    if not res.exists:
        return None

    state = res.orchestrationState

    new_state = parse_orchestration_state(state, data_converter)
    new_state.instance_id = instance_id  # Override instance_id with the one from the request, to match old behavior
    return new_state


def parse_orchestration_state(
        state: pb.OrchestrationState,
        data_converter: DataConverter | None = None) -> OrchestrationState:
    failure_details = None
    if state.failureDetails.errorMessage != '' or state.failureDetails.errorType != '':
        failure_details = helpers.failure_details_from_protobuf(state.failureDetails)

    return OrchestrationState(
        state.instanceId,
        state.name,
        OrchestrationStatus(state.orchestrationStatus),
        state.createdTimestamp.ToDatetime(),
        state.lastUpdatedTimestamp.ToDatetime(),
        state.input.value if not helpers.is_empty(state.input) else None,
        state.output.value if not helpers.is_empty(state.output) else None,
        state.customStatus.value if not helpers.is_empty(state.customStatus) else None,
        failure_details,
        data_converter if data_converter is not None else DEFAULT_DATA_CONVERTER)


def new_purge_instances_result(response: pb.PurgeInstancesResponse) -> PurgeInstancesResult:
    """Build a purge result while preserving the completion field's presence."""
    is_complete = response.isComplete.value if response.HasField("isComplete") else None
    return PurgeInstancesResult(response.deletedInstanceCount, is_complete)


# Grace period before a retired synchronous client channel is force-closed.
_RETIRED_CHANNEL_CLOSE_DELAY_SECONDS = 30.0


class _SyncTaskHubSidecarServiceStub(Protocol):
    def StartInstance(self, request: pb.CreateInstanceRequest) -> pb.CreateInstanceResponse:
        ...

    def GetInstance(self, request: pb.GetInstanceRequest) -> pb.GetInstanceResponse:
        ...

    def StreamInstanceHistory(self, request: pb.StreamInstanceHistoryRequest) -> Iterable[pb.HistoryChunk]:
        ...

    def ListInstanceIds(self, request: pb.ListInstanceIdsRequest) -> pb.ListInstanceIdsResponse:
        ...

    def QueryInstances(self, request: pb.QueryInstancesRequest) -> pb.QueryInstancesResponse:
        ...

    def WaitForInstanceStart(
            self,
            request: pb.GetInstanceRequest,
            *,
            timeout: float | None = None) -> pb.GetInstanceResponse:
        ...

    def WaitForInstanceCompletion(
            self,
            request: pb.GetInstanceRequest,
            *,
            timeout: float | None = None) -> pb.GetInstanceResponse:
        ...

    def RaiseEvent(self, request: pb.RaiseEventRequest) -> pb.RaiseEventResponse:
        ...

    def TerminateInstance(self, request: pb.TerminateRequest) -> pb.TerminateResponse:
        ...

    def SuspendInstance(self, request: pb.SuspendRequest) -> pb.SuspendResponse:
        ...

    def ResumeInstance(self, request: pb.ResumeRequest) -> pb.ResumeResponse:
        ...

    def RewindInstance(self, request: pb.RewindInstanceRequest) -> pb.RewindInstanceResponse:
        ...

    def RestartInstance(self, request: pb.RestartInstanceRequest) -> pb.RestartInstanceResponse:
        ...

    def PurgeInstances(self, request: pb.PurgeInstancesRequest) -> pb.PurgeInstancesResponse:
        ...

    def SignalEntity(self, request: pb.SignalEntityRequest) -> pb.SignalEntityResponse:
        ...

    def GetEntity(self, request: pb.GetEntityRequest) -> pb.GetEntityResponse:
        ...

    def QueryEntities(self, request: pb.QueryEntitiesRequest) -> pb.QueryEntitiesResponse:
        ...

    def CleanEntityStorage(self, request: pb.CleanEntityStorageRequest) -> pb.CleanEntityStorageResponse:
        ...


class _AsyncTaskHubSidecarServiceStub(Protocol):
    async def StartInstance(self, request: pb.CreateInstanceRequest) -> pb.CreateInstanceResponse:
        ...

    async def GetInstance(self, request: pb.GetInstanceRequest) -> pb.GetInstanceResponse:
        ...

    def StreamInstanceHistory(
            self, request: pb.StreamInstanceHistoryRequest,
    ) -> grpc.aio.UnaryStreamCall[pb.StreamInstanceHistoryRequest, pb.HistoryChunk]:
        ...

    async def ListInstanceIds(self, request: pb.ListInstanceIdsRequest) -> pb.ListInstanceIdsResponse:
        ...

    async def QueryInstances(self, request: pb.QueryInstancesRequest) -> pb.QueryInstancesResponse:
        ...

    async def WaitForInstanceStart(
            self,
            request: pb.GetInstanceRequest,
            *,
            timeout: float | None = None) -> pb.GetInstanceResponse:
        ...

    async def WaitForInstanceCompletion(
            self,
            request: pb.GetInstanceRequest,
            *,
            timeout: float | None = None) -> pb.GetInstanceResponse:
        ...

    async def RaiseEvent(self, request: pb.RaiseEventRequest) -> pb.RaiseEventResponse:
        ...

    async def TerminateInstance(self, request: pb.TerminateRequest) -> pb.TerminateResponse:
        ...

    async def SuspendInstance(self, request: pb.SuspendRequest) -> pb.SuspendResponse:
        ...

    async def ResumeInstance(self, request: pb.ResumeRequest) -> pb.ResumeResponse:
        ...

    async def RewindInstance(self, request: pb.RewindInstanceRequest) -> pb.RewindInstanceResponse:
        ...

    async def RestartInstance(self, request: pb.RestartInstanceRequest) -> pb.RestartInstanceResponse:
        ...

    async def PurgeInstances(self, request: pb.PurgeInstancesRequest) -> pb.PurgeInstancesResponse:
        ...

    async def SignalEntity(self, request: pb.SignalEntityRequest) -> pb.SignalEntityResponse:
        ...

    async def GetEntity(self, request: pb.GetEntityRequest) -> pb.GetEntityResponse:
        ...

    async def QueryEntities(self, request: pb.QueryEntitiesRequest) -> pb.QueryEntitiesResponse:
        ...

    async def CleanEntityStorage(self, request: pb.CleanEntityStorageRequest) -> pb.CleanEntityStorageResponse:
        ...


class TaskHubGrpcClient:
    def __init__(self, *,
                 host_address: str | None = None,
                 metadata: list[tuple[str, str]] | None = None,
                 log_handler: logging.Handler | None = None,
                 log_formatter: logging.Formatter | None = None,
                 logger: logging.Logger | None = None,
                 channel: grpc.Channel | None = None,
                 secure_channel: bool = False,
                 interceptors: Sequence[shared.ClientInterceptor] | None = None,
                 channel_options: GrpcChannelOptions | None = None,
                 resiliency_options: GrpcClientResiliencyOptions | None = None,
                 default_version: str | None = None,
                 payload_store: PayloadStore | None = None,
                 data_converter: DataConverter | None = None,
                 emit_trace_spans: bool = True):

        self._logger = shared.get_logger("client", log_handler, log_formatter, logger)
        self._owns_channel = channel is None
        self._data_converter = data_converter if data_converter is not None else JsonDataConverter()
        self._host_address = (
            host_address if host_address else shared.get_default_host_address()
        )
        self._secure_channel = secure_channel
        self._channel_options = channel_options
        self._resiliency_options = (
            resiliency_options
            if resiliency_options is not None
            else GrpcClientResiliencyOptions()
        )
        # Resiliency state must be initialised BEFORE the interceptor is
        # constructed because the interceptor receives a bound reference to
        # ``self._schedule_recreate``; any failure handled during construction
        # of the underlying channel could otherwise observe a half-built
        # client.
        self._closing = False
        self._last_recreate_time = 0.0
        self._recreate_lock = threading.Lock()
        self._retired_channels: dict[grpc.Channel, threading.Timer] = {}
        self._recreate_thread_lock = threading.Lock()
        self._recreate_thread: threading.Thread | None = None
        # Test seam: set after each fire-and-forget recreate attempt finishes
        # (whether it actually recreated the channel or short-circuited on
        # close / cooldown). Lets tests synchronise without polling and lets
        # ``close()`` wait deterministically for an in-flight recreate.
        self._recreate_done_event = threading.Event()
        self._client_failure_tracker = FailureTracker(
            threshold=self._resiliency_options.channel_recreate_failure_threshold,
        )
        self._resiliency_interceptor = ClientResiliencyInterceptor(
            self._client_failure_tracker,
            self._schedule_recreate,
        )
        resolved_interceptors = (
            prepare_sync_interceptors(metadata, interceptors) if channel is None else interceptors
        )
        # Defensive copy so the caller cannot later mutate the list we hold and
        # break the resiliency wiring on a subsequent channel recreate.
        user_interceptors = (
            list(resolved_interceptors)
            if resolved_interceptors is not None
            else None
        )
        self._interceptors = self._compose_interceptors(user_interceptors)
        # What the SDK builds its own channels with: the interceptors above plus
        # one cookie jar per client, shared by every channel it creates. The jar
        # goes last so it also sees the metadata the others add, and it is never
        # given to a caller-provided channel.
        self._channel_interceptors: list[shared.ClientInterceptor] = list(self._interceptors)
        if channel is None:
            cookies = create_cookie_interceptor(self._host_address, secure_channel, channel_options, self._logger)
            if cookies is not None:
                self._channel_interceptors.append(cookies)
            channel = shared.get_grpc_channel(
                host_address=self._host_address,
                secure_channel=secure_channel,
                interceptors=self._channel_interceptors,
                channel_options=channel_options,
            )
        # For caller-owned channels we deliberately do not wrap with the
        # resiliency interceptor: the caller controls the channel lifetime and
        # we never recreate it, so failure tracking against it would have no
        # observable effect. Callers wanting resiliency on a custom channel
        # can prepend the interceptor themselves via grpc.intercept_channel.
        self._channel = channel
        self._stub = cast(_SyncTaskHubSidecarServiceStub, stubs.TaskHubSidecarServiceStub(channel))
        self.default_version = default_version
        self._payload_store = payload_store
        self._emit_trace_spans = emit_trace_spans

    @property
    def emit_trace_spans(self) -> bool:
        """Return whether this client emits Durable Task lifecycle spans."""
        return self._emit_trace_spans

    def _compose_interceptors(
            self,
            user_interceptors: list[shared.ClientInterceptor] | None,
    ) -> list[shared.ClientInterceptor]:
        """Prepend the resiliency interceptor so user interceptors run after it.

        The resiliency interceptor wraps the underlying continuation, so it
        observes every unary call regardless of any user-supplied interceptors.
        """
        composed: list[shared.ClientInterceptor] = [self._resiliency_interceptor]
        if user_interceptors:
            composed.extend(user_interceptors)
        return composed

    def _schedule_recreate(self) -> None:
        """Spawn a daemon thread that recreates the channel fire-and-forget.

        Called from the resiliency interceptor on the caller's thread when a
        unary RPC fails with a transport error. The interceptor returns to its
        caller as soon as this method returns, so the failing RPC's original
        error propagates without being delayed by DNS, TLS handshake, or
        contention on ``_recreate_lock``.

        Single-flight under ``_recreate_thread_lock``: if a recreate thread is
        still alive, the new trigger is dropped. The in-flight recreate will
        pick up the latest channel state on completion; the cooldown inside
        ``_maybe_recreate_channel`` further prevents thrash. ``thread.start()``
        is called under the lock so a follow-up caller's ``is_alive()`` check
        observes the running state rather than racing the start.
        """
        try:
            if self._closing:
                return
            with self._recreate_thread_lock:
                existing = self._recreate_thread
                if existing is not None and existing.is_alive():
                    return
                self._recreate_done_event.clear()
                thread = threading.Thread(
                    target=self._run_recreate,
                    name="durabletask-client-recreate",
                    daemon=True,
                )
                self._recreate_thread = thread
                thread.start()
        except Exception:
            self._logger.exception("Failed to schedule channel recreate")

    def _run_recreate(self) -> None:
        try:
            self._maybe_recreate_channel()
        except Exception:
            self._logger.exception("Channel recreate failed")
        finally:
            self._recreate_done_event.set()

    def _maybe_recreate_channel(self) -> None:
        if not self._owns_channel or self._closing:
            return
        with self._recreate_lock:
            if self._closing:
                return
            now = time.monotonic()
            if now - self._last_recreate_time < self._resiliency_options.min_recreate_interval_seconds:
                return
            old_channel = self._channel
            self._channel = shared.get_grpc_channel(
                host_address=self._host_address,
                secure_channel=self._secure_channel,
                interceptors=self._channel_interceptors,
                channel_options=self._channel_options,
            )
            self._stub = cast(_SyncTaskHubSidecarServiceStub, stubs.TaskHubSidecarServiceStub(self._channel))
            self._last_recreate_time = now
            self._client_failure_tracker.record_success()
            close_timer = threading.Timer(
                _RETIRED_CHANNEL_CLOSE_DELAY_SECONDS,
                self._close_retired_channel,
                args=(old_channel,),
            )
            close_timer.daemon = True
            self._retired_channels[old_channel] = close_timer
            close_timer.start()

    def _close_retired_channel(self, channel: grpc.Channel) -> None:
        with self._recreate_lock:
            close_timer = self._retired_channels.pop(channel, None)
            if close_timer is None:
                return
        channel.close()

    def close(self) -> None:
        """Closes the underlying gRPC channel.

        Only closes channels created internally. If a pre-configured channel
        was passed via the ``channel`` constructor parameter, this method is
        a no-op — the caller retains ownership and is responsible for closing
        it.
        """
        if self._owns_channel:
            # Signal early so any in-flight recreate thread bails out of
            # ``_maybe_recreate_channel`` before we tear the channel down.
            self._closing = True
            with self._recreate_thread_lock:
                recreate_thread = self._recreate_thread
            if recreate_thread is not None and recreate_thread.is_alive():
                recreate_thread.join(timeout=5.0)
            with self._recreate_lock:
                retired_channels = list(self._retired_channels.items())
                self._retired_channels.clear()
                current_channel = self._channel
            for retired_channel, close_timer in retired_channels:
                close_timer.cancel()
                retired_channel.close()
            current_channel.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def schedule_new_orchestration(self, orchestrator: task.Orchestrator[TInput, TOutput] | str, *,
                                   input: TInput | None = None,
                                   instance_id: str | None = None,
                                   start_at: datetime | None = None,
                                   reuse_id_policy: OrchestrationIdReusePolicy | pb.OrchestrationIdReusePolicy | None = None,
                                   tags: dict[str, str] | None = None,
                                   version: str | None = None) -> str:
        """Schedule a new orchestration instance for execution.

        If instance_id is not specified, a random UUID hex string is generated upfront
        and shared across both the OpenTelemetry producer span and the CreateInstanceRequest.

        ``reuse_id_policy`` controls which existing-instance statuses reject
        duplicate IDs. Omission preserves backend defaults. Existing protobuf
        policies remain supported and retain their replaceable-status semantics.
        Invalid public policy statuses raise ``ValueError`` before sending the request.
        """
        name = orchestrator if isinstance(orchestrator, str) else task.get_name(orchestrator)
        resolved_instance_id = instance_id if instance_id else uuid.uuid4().hex
        resolved_version = version if version else self.default_version

        with tracing.suppress_span_emission(not self._emit_trace_spans):
            with tracing.start_create_orchestration_span(
                name, resolved_instance_id, version=resolved_version,
            ):
                req = build_schedule_new_orchestration_req(
                    orchestrator, input=input, instance_id=resolved_instance_id, start_at=start_at,
                    reuse_id_policy=reuse_id_policy, tags=tags,
                    version=resolved_version,
                    data_converter=self._data_converter)

                # Inject the active PRODUCER span context, or the ambient context
                # when lifecycle span emission is disabled.
                parent_trace_ctx = tracing.get_current_trace_context()
                if parent_trace_ctx is not None:
                    req.parentTraceContext.CopyFrom(parent_trace_ctx)

                self._logger.info(f"Starting new '{req.name}' instance with ID = '{req.instanceId}'.")
                # Externalize any large payloads in the request
                if self._payload_store is not None:
                    payload_helpers.externalize_payloads(
                        req, self._payload_store, instance_id=req.instanceId,
                    )
                res: pb.CreateInstanceResponse = self._stub.StartInstance(req)
                return res.instanceId

    def get_orchestration_state(self, instance_id: str, *, fetch_payloads: bool = True) -> OrchestrationState | None:
        req = pb.GetInstanceRequest(instanceId=instance_id, getInputsAndOutputs=fetch_payloads)
        res: pb.GetInstanceResponse = self._stub.GetInstance(req)
        # De-externalize any large-payload tokens in the response
        if self._payload_store is not None and res.exists:
            payload_helpers.deexternalize_payloads(res, self._payload_store)
        return new_orchestration_state(req.instanceId, res, self._data_converter)

    def get_orchestration_history(self,
                                  instance_id: str, *,
                                  execution_id: str | None = None,
                                  for_work_item_processing: bool = False) -> list[history.HistoryEvent]:
        req = pb.StreamInstanceHistoryRequest(
            instanceId=instance_id,
            executionId=helpers.get_string_value(execution_id),
            forWorkItemProcessing=for_work_item_processing,
        )
        self._logger.info(f"Retrieving history for instance '{instance_id}'.")
        stream = self._stub.StreamInstanceHistory(req)
        return history_helpers.collect_history_events(stream, self._payload_store)

    def list_instance_ids(self,
                          runtime_status: list[OrchestrationStatus] | None = None,
                          completed_time_from: datetime | None = None,
                          completed_time_to: datetime | None = None,
                          page_size: int | None = None,
                          continuation_token: str | None = None) -> Page[str]:
        req = pb.ListInstanceIdsRequest(
            runtimeStatus=[status.value for status in runtime_status] if runtime_status else [],
            completedTimeFrom=helpers.new_timestamp(completed_time_from) if completed_time_from else None,
            completedTimeTo=helpers.new_timestamp(completed_time_to) if completed_time_to else None,
            pageSize=page_size or 0,
            lastInstanceKey=helpers.get_string_value(continuation_token),
        )
        self._logger.info(
            "Listing terminal instance IDs with filters: "
            f"runtime_status={[str(status) for status in runtime_status] if runtime_status else None}, "
            f"completed_time_from={completed_time_from}, "
            f"completed_time_to={completed_time_to}, "
            f"page_size={page_size}, "
            f"continuation_token={continuation_token}"
        )
        resp: pb.ListInstanceIdsResponse = self._stub.ListInstanceIds(req)
        next_token = resp.lastInstanceKey.value if resp.HasField("lastInstanceKey") else None
        return Page(items=list(resp.instanceIds), continuation_token=next_token)

    def get_all_orchestration_states(self,
                                     orchestration_query: OrchestrationQuery | None = None
                                     ) -> list[OrchestrationState]:
        if orchestration_query is None:
            orchestration_query = OrchestrationQuery()
        _continuation_token: wrappers_pb2.StringValue | None = None

        self._logger.info(f"Querying orchestration instances with query: {orchestration_query}")

        states: list[OrchestrationState] = []

        while True:
            req = build_query_instances_req(orchestration_query, _continuation_token)
            resp: pb.QueryInstancesResponse = self._stub.QueryInstances(req)
            if self._payload_store is not None:
                payload_helpers.deexternalize_payloads(resp, self._payload_store)
            states += [parse_orchestration_state(res, self._data_converter) for res in resp.orchestrationState]
            if check_continuation_token(resp.continuationToken, _continuation_token, self._logger):
                _continuation_token = resp.continuationToken
            else:
                break

        return states

    def wait_for_orchestration_start(self, instance_id: str, *,
                                     fetch_payloads: bool = False,
                                     timeout: float = 60) -> OrchestrationState | None:
        req = pb.GetInstanceRequest(instanceId=instance_id, getInputsAndOutputs=fetch_payloads)
        try:
            self._logger.info(f"Waiting up to {timeout}s for instance '{instance_id}' to start.")
            res: pb.GetInstanceResponse = self._stub.WaitForInstanceStart(
                req,
                timeout=timeout,
            )
            if self._payload_store is not None and res.exists:
                payload_helpers.deexternalize_payloads(res, self._payload_store)
            return new_orchestration_state(req.instanceId, res, self._data_converter)
        except grpc.RpcError as rpc_error:
            if rpc_error.code() == grpc.StatusCode.DEADLINE_EXCEEDED:  # type: ignore
                # Replace gRPC error with the built-in TimeoutError
                raise TimeoutError("Timed-out waiting for the orchestration to start")
            else:
                raise

    def wait_for_orchestration_completion(self, instance_id: str, *,
                                          fetch_payloads: bool = True,
                                          timeout: float = 60) -> OrchestrationState | None:
        req = pb.GetInstanceRequest(instanceId=instance_id, getInputsAndOutputs=fetch_payloads)
        try:
            self._logger.info(f"Waiting {timeout}s for instance '{instance_id}' to complete.")
            res: pb.GetInstanceResponse = self._stub.WaitForInstanceCompletion(
                req,
                timeout=timeout,
            )
            if self._payload_store is not None and res.exists:
                payload_helpers.deexternalize_payloads(res, self._payload_store)
            state = new_orchestration_state(req.instanceId, res, self._data_converter)
            log_completion_state(self._logger, instance_id, state)
            return state
        except grpc.RpcError as rpc_error:
            if rpc_error.code() == grpc.StatusCode.DEADLINE_EXCEEDED:  # type: ignore
                raise TimeoutError("Timed-out waiting for the orchestration to complete")
            else:
                raise

    def raise_orchestration_event(self, instance_id: str, event_name: str, *,
                                  data: Any | None = None) -> None:
        with tracing.suppress_span_emission(not self._emit_trace_spans):
            with tracing.start_raise_event_span(event_name, instance_id):
                req = build_raise_event_req(instance_id, event_name, data, self._data_converter)
                self._logger.info(f"Raising event '{event_name}' for instance '{instance_id}'.")
                if self._payload_store is not None:
                    payload_helpers.externalize_payloads(
                        req, self._payload_store, instance_id=instance_id,
                    )
                self._stub.RaiseEvent(req)

    def terminate_orchestration(self, instance_id: str, *,
                                output: Any | None = None,
                                recursive: bool = True) -> None:
        req = build_terminate_req(instance_id, output, recursive, self._data_converter)

        self._logger.info(f"Terminating instance '{instance_id}'.")
        if self._payload_store is not None:
            payload_helpers.externalize_payloads(
                req, self._payload_store, instance_id=instance_id,
            )
        self._stub.TerminateInstance(req)

    def suspend_orchestration(self, instance_id: str, *,
                              reason: str | None = None) -> None:
        req = pb.SuspendRequest(
            instanceId=instance_id,
            reason=helpers.get_string_value(reason),
        )
        self._logger.info(f"Suspending instance '{instance_id}'.")
        self._stub.SuspendInstance(req)

    def resume_orchestration(self, instance_id: str, *,
                             reason: str | None = None) -> None:
        req = pb.ResumeRequest(
            instanceId=instance_id,
            reason=helpers.get_string_value(reason),
        )
        self._logger.info(f"Resuming instance '{instance_id}'.")
        self._stub.ResumeInstance(req)

    def rewind_orchestration(self, instance_id: str, *,
                             reason: str | None = None) -> None:
        """Rewinds a failed orchestration instance to its last known good state.

        Rewind removes failed task and sub-orchestration results from the
        orchestration history and replays the orchestration from the last
        successful checkpoint.  Activities that previously succeeded are
        not re-executed; only failed work is retried.

        Args:
            instance_id: The ID of the orchestration instance to rewind.
            reason: An optional reason string describing why the orchestration is being rewound.
        """
        req = pb.RewindInstanceRequest(
            instanceId=instance_id,
            reason=helpers.get_string_value(reason))

        self._logger.info(f"Rewinding instance '{instance_id}'.")
        self._stub.RewindInstance(req)

    def restart_orchestration(self, instance_id: str, *,
                              restart_with_new_instance_id: bool = False) -> str:
        """Restarts an existing orchestration instance.

        Args:
            instance_id: The ID of the orchestration instance to restart.
            restart_with_new_instance_id: If True, the restarted orchestration will use a new instance ID.
                If False (default), the restarted orchestration will reuse the same instance ID.

        Returns:
            The instance ID of the restarted orchestration.
        """
        req = pb.RestartInstanceRequest(
            instanceId=instance_id,
            restartWithNewInstanceId=restart_with_new_instance_id)

        self._logger.info(f"Restarting instance '{instance_id}'.")
        res: pb.RestartInstanceResponse = self._stub.RestartInstance(req)
        return res.instanceId

    def purge_orchestration(self, instance_id: str, recursive: bool = True) -> PurgeInstancesResult:
        req = pb.PurgeInstancesRequest(instanceId=instance_id, recursive=recursive, isOrchestration=True)
        self._logger.info(f"Purging instance '{instance_id}'.")
        resp: pb.PurgeInstancesResponse = self._stub.PurgeInstances(req)
        return new_purge_instances_result(resp)

    def purge_orchestrations_by(self,
                                created_time_from: datetime | None = None,
                                created_time_to: datetime | None = None,
                                runtime_status: list[OrchestrationStatus] | None = None,
                                recursive: bool = False,
                                timeout: timedelta | None = None) -> PurgeInstancesResult:
        self._logger.info("Purging orchestrations by filter: "
                          f"created_time_from={created_time_from}, "
                          f"created_time_to={created_time_to}, "
                          f"runtime_status={[str(status) for status in runtime_status] if runtime_status else None}, "
                          f"recursive={recursive}, "
                          f"timeout={timeout}")
        req = build_purge_by_filter_req(created_time_from, created_time_to, runtime_status, recursive, timeout)
        resp: pb.PurgeInstancesResponse = self._stub.PurgeInstances(req)
        return new_purge_instances_result(resp)

    def signal_entity(self,
                      entity_instance_id: EntityInstanceId,
                      operation_name: str,
                      input: Any | None = None,
                      signal_time: datetime | None = None) -> None:
        req = build_signal_entity_req(
            entity_instance_id, operation_name, input, signal_time, self._data_converter)
        self._logger.info(f"Signaling entity '{entity_instance_id}' operation '{operation_name}'.")
        if self._payload_store is not None:
            payload_helpers.externalize_payloads(
                req, self._payload_store, instance_id=str(entity_instance_id),
            )
        self._stub.SignalEntity(req)  # TODO: Cancellation timeout?

    def get_entity(self,
                   entity_instance_id: EntityInstanceId,
                   include_state: bool = True
                   ) -> EntityMetadata | None:
        req = pb.GetEntityRequest(instanceId=str(entity_instance_id), includeState=include_state)
        self._logger.info(f"Getting entity '{entity_instance_id}'.")
        res: pb.GetEntityResponse = self._stub.GetEntity(req)
        if not res.exists:
            return None
        if self._payload_store is not None:
            payload_helpers.deexternalize_payloads(res, self._payload_store)
        return EntityMetadata.from_entity_metadata(res.entity, include_state, self._data_converter)

    def get_all_entities(self,
                         entity_query: EntityQuery | None = None) -> list[EntityMetadata]:
        if entity_query is None:
            entity_query = EntityQuery()
        _continuation_token: wrappers_pb2.StringValue | None = None

        self._logger.info(f"Retrieving entities by filter: {entity_query}")

        entities: list[EntityMetadata] = []

        while True:
            query_request = build_query_entities_req(entity_query, _continuation_token)
            resp: pb.QueryEntitiesResponse = self._stub.QueryEntities(query_request)
            if self._payload_store is not None:
                payload_helpers.deexternalize_payloads(resp, self._payload_store)
            entities += [EntityMetadata.from_entity_metadata(entity, query_request.query.includeState, self._data_converter) for entity in resp.entities]
            if check_continuation_token(resp.continuationToken, _continuation_token, self._logger):
                _continuation_token = resp.continuationToken
            else:
                break
        return entities

    def clean_entity_storage(self,
                             remove_empty_entities: bool = True,
                             release_orphaned_locks: bool = True
                             ) -> CleanEntityStorageResult:
        self._logger.info("Cleaning entity storage")

        empty_entities_removed = 0
        orphaned_locks_released = 0
        _continuation_token: wrappers_pb2.StringValue | None = None

        while True:
            req = pb.CleanEntityStorageRequest(
                removeEmptyEntities=remove_empty_entities,
                releaseOrphanedLocks=release_orphaned_locks,
                continuationToken=_continuation_token
            )
            resp: pb.CleanEntityStorageResponse = self._stub.CleanEntityStorage(req)
            empty_entities_removed += resp.emptyEntitiesRemoved
            orphaned_locks_released += resp.orphanedLocksReleased

            if check_continuation_token(resp.continuationToken, _continuation_token, self._logger):
                _continuation_token = resp.continuationToken
            else:
                break

        return CleanEntityStorageResult(empty_entities_removed, orphaned_locks_released)


@dataclass(slots=True)
class _AsyncChannelUsage:
    calls: int = 0
    drained: asyncio.Event | None = None

    async def wait_for_idle(self) -> None:
        if self.calls:
            self.drained = asyncio.Event()
            await self.drained.wait()


class AsyncTaskHubGrpcClient:
    """Async version of TaskHubGrpcClient using grpc.aio for asyncio-based applications."""

    def __init__(self, *,
                 host_address: str | None = None,
                 metadata: list[tuple[str, str]] | None = None,
                 log_handler: logging.Handler | None = None,
                 log_formatter: logging.Formatter | None = None,
                 logger: logging.Logger | None = None,
                 channel: grpc.aio.Channel | None = None,
                 secure_channel: bool = False,
                 interceptors: Sequence[shared.AsyncClientInterceptor] | None = None,
                 channel_options: GrpcChannelOptions | None = None,
                 resiliency_options: GrpcClientResiliencyOptions | None = None,
                 default_version: str | None = None,
                 payload_store: PayloadStore | None = None,
                 data_converter: DataConverter | None = None,
                 emit_trace_spans: bool = True):

        self._logger = shared.get_logger("async_client", log_handler, log_formatter, logger)
        self._owns_channel = channel is None
        self._data_converter = data_converter if data_converter is not None else JsonDataConverter()
        self._host_address = (
            host_address if host_address else shared.get_default_host_address()
        )
        self._secure_channel = secure_channel
        self._channel_options = channel_options
        self._resiliency_options = (
            resiliency_options
            if resiliency_options is not None
            else GrpcClientResiliencyOptions()
        )
        self._closing = False
        self._recreate_lock = asyncio.Lock()
        self._last_recreate_time: float | None = None
        self._retired_channels: list[grpc.aio.Channel] = []
        self._active_streams: set[grpc.aio.Call] = set()
        self._retired_channel_close_tasks: set[asyncio.Task[None]] = set()
        self._recreate_task: asyncio.Task[None] | None = None
        # Test seam: set after each fire-and-forget recreate attempt finishes
        # (whether it actually recreated the channel or short-circuited on
        # close / cooldown). Lets tests synchronise without polling and lets
        # ``close()`` await an in-flight recreate deterministically.
        self._recreate_done_event = asyncio.Event()
        self._resiliency_interceptor: AsyncClientResiliencyInterceptor | None = None
        self._channel_usage = _AsyncChannelUsage()
        resolved_interceptors = (
            prepare_async_interceptors(metadata, interceptors) if channel is None else interceptors
        )
        # User interceptors and the cookie jar survive channel replacement;
        # the outer resiliency interceptor and its failure streak do not.
        self._channel_interceptors = list(resolved_interceptors or ())
        if channel is None:
            self._channel_interceptors.extend(
                create_async_cookie_interceptors(self._host_address, secure_channel, channel_options, self._logger))
        # Caller-owned channels cannot be retroactively wrapped with our
        # interceptor (``grpc.aio`` exposes no public equivalent of
        # ``grpc.intercept_channel``). We document this in :meth:`__init__` and
        # leave the failure-tracking opt-out implicit: callers wanting full
        # resiliency should let us create the channel.
        self._channel = channel
        self._stub = (
            cast(_AsyncTaskHubSidecarServiceStub, stubs.TaskHubSidecarServiceStub(channel))
            if channel is not None
            else None
        )
        self.default_version = default_version
        self._payload_store = payload_store
        self._emit_trace_spans = emit_trace_spans

    @property
    def emit_trace_spans(self) -> bool:
        """Return whether this client emits Durable Task lifecycle spans."""
        return self._emit_trace_spans

    def _get_stub(self) -> _AsyncTaskHubSidecarServiceStub:
        """Create the SDK-owned channel on the event loop that first uses it."""
        if self._closing:
            raise RuntimeError("The client is closed")
        if self._stub is None:
            return self._install_channel()
        return self._stub

    def _install_channel(self) -> _AsyncTaskHubSidecarServiceStub:
        interceptor = AsyncClientResiliencyInterceptor(
            self._resiliency_options.channel_recreate_failure_threshold, self._schedule_recreate, self._logger)
        channel = shared.get_async_grpc_channel(
            host_address=self._host_address,
            secure_channel=self._secure_channel,
            interceptors=[interceptor, *self._channel_interceptors],
            channel_options=self._channel_options,
        )
        stub = cast(_AsyncTaskHubSidecarServiceStub, stubs.TaskHubSidecarServiceStub(channel))
        self._channel = channel
        self._stub = stub
        self._channel_usage = _AsyncChannelUsage()
        self._resiliency_interceptor = interceptor
        return stub

    @contextmanager
    def _use_stub(self) -> Generator[_AsyncTaskHubSidecarServiceStub, None, None]:
        # Take ownership before a caller interceptor can suspend, and keep it
        # through the response (including the last read of a history stream).
        stub = self._get_stub()
        usage = self._channel_usage
        usage.calls += 1
        try:
            yield stub
        finally:
            usage.calls -= 1
            if not usage.calls and usage.drained is not None:
                usage.drained.set()

    async def close(self) -> None:
        """Closes the underlying gRPC channel.

        Only closes channels created internally. If a pre-configured channel
        was passed via the ``channel`` constructor parameter, this method is
        a no-op — the caller retains ownership and is responsible for closing
        it.
        """
        if self._owns_channel:
            # Signal early so any in-flight recreate task bails out of
            # ``_maybe_recreate_channel`` before we tear the channel down.
            self._closing = True
            # Older grpc.aio versions miss streaming calls between reads when
            # closing a channel. Cancel them explicitly on shutdown, not rotation.
            for stream in self._active_streams:
                stream.cancel()
            recreate_task = self._recreate_task
            if recreate_task is not None and not recreate_task.done():
                try:
                    await recreate_task
                except Exception:
                    # Already logged by ``_run_recreate``; suppressing here
                    # ensures close() always tears down cleanly.
                    pass
            async with self._recreate_lock:
                retired_channels = list(self._retired_channels)
                self._retired_channels.clear()
                close_tasks = list(self._retired_channel_close_tasks)
                self._retired_channel_close_tasks.clear()
            for close_task in close_tasks:
                close_task.cancel()
            if close_tasks:
                await asyncio.gather(*close_tasks, return_exceptions=True)
            for retired_channel in retired_channels:
                await retired_channel.close()
            channel = self._channel
            if channel is not None:
                await channel.close()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *args: object) -> None:
        await self.close()

    def _schedule_recreate(self, source: AsyncClientResiliencyInterceptor) -> None:
        """Schedule a fire-and-forget channel recreate on the event loop.

        Called from the resiliency interceptor when a unary RPC fails with a
        transport error. Single-flight: if ``_recreate_task`` is still
        pending, the trigger is dropped — the in-flight recreate will pick up
        the latest channel state on completion. asyncio is single-threaded
        so ``done()`` is race-free; no extra lock is required.
        """
        try:
            if self._closing or source is not self._resiliency_interceptor:
                return
            existing = self._recreate_task
            if existing is not None and not existing.done():
                return
            self._recreate_done_event.clear()
            # Channel housekeeping can outlive the triggering request, including
            # while an unrelated long poll is draining. Don't retain its context.
            self._recreate_task = asyncio.create_task(self._run_recreate(), context=Context())
        except Exception:
            self._logger.exception("Failed to schedule channel recreate")

    async def _run_recreate(self) -> None:
        try:
            await self._maybe_recreate_channel()
        except Exception:
            self._logger.exception("Channel recreate failed")
        finally:
            self._recreate_done_event.set()

    async def _maybe_recreate_channel(self) -> None:
        if not self._owns_channel or self._closing:
            return
        async with self._recreate_lock:
            if self._closing:
                return
            now = time.monotonic()
            if (self._last_recreate_time is not None
                    and now - self._last_recreate_time < self._resiliency_options.min_recreate_interval_seconds):
                return
            old_channel = self._channel
            if old_channel is None:
                return
            old_usage = self._channel_usage
            self._install_channel()
            self._last_recreate_time = now
            self._retired_channels.append(old_channel)
            close_task = asyncio.create_task(self._close_retired_channel(old_channel, old_usage))
            self._retired_channel_close_tasks.add(close_task)
            close_task.add_done_callback(self._retired_channel_close_tasks.discard)

    async def _close_retired_channel(self, channel: grpc.aio.Channel, usage: _AsyncChannelUsage) -> None:
        try:
            await usage.wait_for_idle()
            await channel.close()
        finally:
            async with self._recreate_lock:
                if channel in self._retired_channels:
                    self._retired_channels.remove(channel)

    async def schedule_new_orchestration(self, orchestrator: task.Orchestrator[TInput, TOutput] | str, *,
                                         input: TInput | None = None,
                                         instance_id: str | None = None,
                                         start_at: datetime | None = None,
                                         reuse_id_policy: OrchestrationIdReusePolicy | pb.OrchestrationIdReusePolicy | None = None,
                                         tags: dict[str, str] | None = None,
                                         version: str | None = None) -> str:
        """Schedule a new orchestration instance for execution asynchronously.

        If instance_id is not specified, a random UUID hex string is generated upfront
        and shared across both the OpenTelemetry producer span and the CreateInstanceRequest.

        ``reuse_id_policy`` controls which existing-instance statuses reject
        duplicate IDs. Omission preserves backend defaults. Existing protobuf
        policies remain supported and retain their replaceable-status semantics.
        Invalid public policy statuses raise ``ValueError`` before sending the request.
        """
        name = orchestrator if isinstance(orchestrator, str) else task.get_name(orchestrator)
        resolved_instance_id = instance_id if instance_id else uuid.uuid4().hex
        resolved_version = version if version else self.default_version

        with tracing.suppress_span_emission(not self._emit_trace_spans):
            with tracing.start_create_orchestration_span(
                name, resolved_instance_id, version=resolved_version,
            ):
                req = build_schedule_new_orchestration_req(
                    orchestrator, input=input, instance_id=resolved_instance_id, start_at=start_at,
                    reuse_id_policy=reuse_id_policy, tags=tags,
                    version=resolved_version,
                    data_converter=self._data_converter)

                parent_trace_ctx = tracing.get_current_trace_context()
                if parent_trace_ctx is not None:
                    req.parentTraceContext.CopyFrom(parent_trace_ctx)

                self._logger.info(f"Starting new '{req.name}' instance with ID = '{req.instanceId}'.")
                # Externalize any large payloads in the request
                if self._payload_store is not None:
                    await payload_helpers.externalize_payloads_async(
                        req, self._payload_store, instance_id=req.instanceId,
                    )
                with self._use_stub() as stub:
                    res: pb.CreateInstanceResponse = await stub.StartInstance(req)
                return res.instanceId

    async def get_orchestration_state(self, instance_id: str, *,
                                      fetch_payloads: bool = True) -> OrchestrationState | None:
        req = pb.GetInstanceRequest(instanceId=instance_id, getInputsAndOutputs=fetch_payloads)
        with self._use_stub() as stub:
            res: pb.GetInstanceResponse = await stub.GetInstance(req)
        if self._payload_store is not None and res.exists:
            await payload_helpers.deexternalize_payloads_async(res, self._payload_store)
        return new_orchestration_state(req.instanceId, res, self._data_converter)

    async def get_orchestration_history(self,
                                        instance_id: str, *,
                                        execution_id: str | None = None,
                                        for_work_item_processing: bool = False) -> list[history.HistoryEvent]:
        req = pb.StreamInstanceHistoryRequest(
            instanceId=instance_id,
            executionId=helpers.get_string_value(execution_id),
            forWorkItemProcessing=for_work_item_processing,
        )
        self._logger.info(f"Retrieving history for instance '{instance_id}'.")
        with self._use_stub() as stub:
            stream = stub.StreamInstanceHistory(req)
            if self._owns_channel:
                self._active_streams.add(stream)
            try:
                return await history_helpers.collect_history_events_async(stream, self._payload_store)
            finally:
                if self._owns_channel:
                    self._active_streams.discard(stream)

    async def list_instance_ids(self,
                                runtime_status: list[OrchestrationStatus] | None = None,
                                completed_time_from: datetime | None = None,
                                completed_time_to: datetime | None = None,
                                page_size: int | None = None,
                                continuation_token: str | None = None) -> Page[str]:
        req = pb.ListInstanceIdsRequest(
            runtimeStatus=[status.value for status in runtime_status] if runtime_status else [],
            completedTimeFrom=helpers.new_timestamp(completed_time_from) if completed_time_from else None,
            completedTimeTo=helpers.new_timestamp(completed_time_to) if completed_time_to else None,
            pageSize=page_size or 0,
            lastInstanceKey=helpers.get_string_value(continuation_token),
        )
        self._logger.info(
            "Listing terminal instance IDs with filters: "
            f"runtime_status={[str(status) for status in runtime_status] if runtime_status else None}, "
            f"completed_time_from={completed_time_from}, "
            f"completed_time_to={completed_time_to}, "
            f"page_size={page_size}, "
            f"continuation_token={continuation_token}"
        )
        with self._use_stub() as stub:
            resp: pb.ListInstanceIdsResponse = await stub.ListInstanceIds(req)
        next_token = resp.lastInstanceKey.value if resp.HasField("lastInstanceKey") else None
        return Page(items=list(resp.instanceIds), continuation_token=next_token)

    async def get_all_orchestration_states(self,
                                           orchestration_query: OrchestrationQuery | None = None
                                           ) -> list[OrchestrationState]:
        if orchestration_query is None:
            orchestration_query = OrchestrationQuery()
        _continuation_token: wrappers_pb2.StringValue | None = None

        self._logger.info(f"Querying orchestration instances with query: {orchestration_query}")

        states: list[OrchestrationState] = []

        while True:
            req = build_query_instances_req(orchestration_query, _continuation_token)
            with self._use_stub() as stub:
                resp: pb.QueryInstancesResponse = await stub.QueryInstances(req)
            if self._payload_store is not None:
                await payload_helpers.deexternalize_payloads_async(resp, self._payload_store)
            states += [parse_orchestration_state(res, self._data_converter) for res in resp.orchestrationState]
            if check_continuation_token(resp.continuationToken, _continuation_token, self._logger):
                _continuation_token = resp.continuationToken
            else:
                break

        return states

    async def wait_for_orchestration_start(self, instance_id: str, *,
                                           fetch_payloads: bool = False,
                                           timeout: float = 60) -> OrchestrationState | None:
        req = pb.GetInstanceRequest(instanceId=instance_id, getInputsAndOutputs=fetch_payloads)
        try:
            self._logger.info(f"Waiting up to {timeout}s for instance '{instance_id}' to start.")
            with self._use_stub() as stub:
                res: pb.GetInstanceResponse = await stub.WaitForInstanceStart(req, timeout=timeout)
            if self._payload_store is not None and res.exists:
                await payload_helpers.deexternalize_payloads_async(res, self._payload_store)
            return new_orchestration_state(req.instanceId, res, self._data_converter)
        except grpc.aio.AioRpcError as rpc_error:
            if rpc_error.code() == grpc.StatusCode.DEADLINE_EXCEEDED:
                raise TimeoutError("Timed-out waiting for the orchestration to start")
            else:
                raise

    async def wait_for_orchestration_completion(self, instance_id: str, *,
                                                fetch_payloads: bool = True,
                                                timeout: float = 60) -> OrchestrationState | None:
        req = pb.GetInstanceRequest(instanceId=instance_id, getInputsAndOutputs=fetch_payloads)
        try:
            self._logger.info(f"Waiting {timeout}s for instance '{instance_id}' to complete.")
            with self._use_stub() as stub:
                res: pb.GetInstanceResponse = await stub.WaitForInstanceCompletion(req, timeout=timeout)
            if self._payload_store is not None and res.exists:
                await payload_helpers.deexternalize_payloads_async(res, self._payload_store)
            state = new_orchestration_state(req.instanceId, res, self._data_converter)
            log_completion_state(self._logger, instance_id, state)
            return state
        except grpc.aio.AioRpcError as rpc_error:
            if rpc_error.code() == grpc.StatusCode.DEADLINE_EXCEEDED:
                raise TimeoutError("Timed-out waiting for the orchestration to complete")
            else:
                raise

    async def raise_orchestration_event(self, instance_id: str, event_name: str, *,
                                        data: Any | None = None) -> None:
        with tracing.suppress_span_emission(not self._emit_trace_spans):
            with tracing.start_raise_event_span(event_name, instance_id):
                req = build_raise_event_req(instance_id, event_name, data, self._data_converter)
                self._logger.info(f"Raising event '{event_name}' for instance '{instance_id}'.")
                if self._payload_store is not None:
                    await payload_helpers.externalize_payloads_async(
                        req, self._payload_store, instance_id=instance_id,
                    )
                with self._use_stub() as stub:
                    await stub.RaiseEvent(req)

    async def terminate_orchestration(self, instance_id: str, *,
                                      output: Any | None = None,
                                      recursive: bool = True) -> None:
        req = build_terminate_req(instance_id, output, recursive, self._data_converter)

        self._logger.info(f"Terminating instance '{instance_id}'.")
        if self._payload_store is not None:
            await payload_helpers.externalize_payloads_async(
                req, self._payload_store, instance_id=instance_id,
            )
        with self._use_stub() as stub:
            await stub.TerminateInstance(req)

    async def suspend_orchestration(self, instance_id: str, *,
                                    reason: str | None = None) -> None:
        req = pb.SuspendRequest(
            instanceId=instance_id,
            reason=helpers.get_string_value(reason),
        )
        self._logger.info(f"Suspending instance '{instance_id}'.")
        with self._use_stub() as stub:
            await stub.SuspendInstance(req)

    async def resume_orchestration(self, instance_id: str, *,
                                   reason: str | None = None) -> None:
        req = pb.ResumeRequest(
            instanceId=instance_id,
            reason=helpers.get_string_value(reason),
        )
        self._logger.info(f"Resuming instance '{instance_id}'.")
        with self._use_stub() as stub:
            await stub.ResumeInstance(req)

    async def rewind_orchestration(self, instance_id: str, *,
                                   reason: str | None = None) -> None:
        """Rewinds a failed orchestration instance to its last known good state.

        Rewind removes failed task and sub-orchestration results from the
        orchestration history and replays the orchestration from the last
        successful checkpoint.  Activities that previously succeeded are
        not re-executed; only failed work is retried.

        Args:
            instance_id: The ID of the orchestration instance to rewind.
            reason: An optional reason string describing why the orchestration is being rewound.
        """
        req = pb.RewindInstanceRequest(
            instanceId=instance_id,
            reason=helpers.get_string_value(reason))

        self._logger.info(f"Rewinding instance '{instance_id}'.")
        with self._use_stub() as stub:
            await stub.RewindInstance(req)

    async def restart_orchestration(self, instance_id: str, *,
                                    restart_with_new_instance_id: bool = False) -> str:
        """Restarts an existing orchestration instance.

        Args:
            instance_id: The ID of the orchestration instance to restart.
            restart_with_new_instance_id: If True, the restarted orchestration will use a new instance ID.
                If False (default), the restarted orchestration will reuse the same instance ID.

        Returns:
            The instance ID of the restarted orchestration.
        """
        req = pb.RestartInstanceRequest(
            instanceId=instance_id,
            restartWithNewInstanceId=restart_with_new_instance_id)

        self._logger.info(f"Restarting instance '{instance_id}'.")
        with self._use_stub() as stub:
            res: pb.RestartInstanceResponse = await stub.RestartInstance(req)
        return res.instanceId

    async def purge_orchestration(self, instance_id: str, recursive: bool = True) -> PurgeInstancesResult:
        req = pb.PurgeInstancesRequest(instanceId=instance_id, recursive=recursive, isOrchestration=True)
        self._logger.info(f"Purging instance '{instance_id}'.")
        with self._use_stub() as stub:
            resp: pb.PurgeInstancesResponse = await stub.PurgeInstances(req)
        return new_purge_instances_result(resp)

    async def purge_orchestrations_by(self,
                                      created_time_from: datetime | None = None,
                                      created_time_to: datetime | None = None,
                                      runtime_status: list[OrchestrationStatus] | None = None,
                                      recursive: bool = False,
                                      timeout: timedelta | None = None) -> PurgeInstancesResult:
        self._logger.info("Purging orchestrations by filter: "
                          f"created_time_from={created_time_from}, "
                          f"created_time_to={created_time_to}, "
                          f"runtime_status={[str(status) for status in runtime_status] if runtime_status else None}, "
                          f"recursive={recursive}, "
                          f"timeout={timeout}")
        req = build_purge_by_filter_req(created_time_from, created_time_to, runtime_status, recursive, timeout)
        with self._use_stub() as stub:
            resp: pb.PurgeInstancesResponse = await stub.PurgeInstances(req)
        return new_purge_instances_result(resp)

    async def signal_entity(self,
                            entity_instance_id: EntityInstanceId,
                            operation_name: str,
                            input: Any | None = None,
                            signal_time: datetime | None = None) -> None:
        req = build_signal_entity_req(
            entity_instance_id, operation_name, input, signal_time, self._data_converter)
        self._logger.info(f"Signaling entity '{entity_instance_id}' operation '{operation_name}'.")
        if self._payload_store is not None:
            await payload_helpers.externalize_payloads_async(
                req, self._payload_store, instance_id=str(entity_instance_id),
            )
        with self._use_stub() as stub:
            await stub.SignalEntity(req)

    async def get_entity(self,
                         entity_instance_id: EntityInstanceId,
                         include_state: bool = True
                         ) -> EntityMetadata | None:
        req = pb.GetEntityRequest(instanceId=str(entity_instance_id), includeState=include_state)
        self._logger.info(f"Getting entity '{entity_instance_id}'.")
        with self._use_stub() as stub:
            res: pb.GetEntityResponse = await stub.GetEntity(req)
        if not res.exists:
            return None
        if self._payload_store is not None:
            await payload_helpers.deexternalize_payloads_async(res, self._payload_store)
        return EntityMetadata.from_entity_metadata(res.entity, include_state, self._data_converter)

    async def get_all_entities(self,
                               entity_query: EntityQuery | None = None) -> list[EntityMetadata]:
        if entity_query is None:
            entity_query = EntityQuery()
        _continuation_token: wrappers_pb2.StringValue | None = None

        self._logger.info(f"Retrieving entities by filter: {entity_query}")

        entities: list[EntityMetadata] = []

        while True:
            query_request = build_query_entities_req(entity_query, _continuation_token)
            with self._use_stub() as stub:
                resp: pb.QueryEntitiesResponse = await stub.QueryEntities(query_request)
            if self._payload_store is not None:
                await payload_helpers.deexternalize_payloads_async(resp, self._payload_store)
            entities += [EntityMetadata.from_entity_metadata(entity, query_request.query.includeState, self._data_converter) for entity in resp.entities]
            if check_continuation_token(resp.continuationToken, _continuation_token, self._logger):
                _continuation_token = resp.continuationToken
            else:
                break
        return entities

    async def clean_entity_storage(self,
                                   remove_empty_entities: bool = True,
                                   release_orphaned_locks: bool = True
                                   ) -> CleanEntityStorageResult:
        self._logger.info("Cleaning entity storage")

        empty_entities_removed = 0
        orphaned_locks_released = 0
        _continuation_token: wrappers_pb2.StringValue | None = None

        while True:
            req = pb.CleanEntityStorageRequest(
                removeEmptyEntities=remove_empty_entities,
                releaseOrphanedLocks=release_orphaned_locks,
                continuationToken=_continuation_token
            )
            with self._use_stub() as stub:
                resp: pb.CleanEntityStorageResponse = await stub.CleanEntityStorage(req)
            empty_entities_removed += resp.emptyEntitiesRemoved
            orphaned_locks_released += resp.orphanedLocksReleased

            if check_continuation_token(resp.continuationToken, _continuation_token, self._logger):
                _continuation_token = resp.continuationToken
            else:
                break

        return CleanEntityStorageResult(empty_entities_removed, orphaned_locks_released)
