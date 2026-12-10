# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""
In-memory backend for durable orchestrations suitable for testing.

This backend stores all orchestration state in memory and processes
work items synchronously within the same process. It is designed for
unit testing and integration testing scenarios where a sidecar process
or external storage is not desired.
"""

import bisect
import logging
import threading
import time
import uuid
from collections import deque
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TypeAlias, cast

import grpc
from concurrent import futures
from google.protobuf import empty_pb2, timestamp_pb2, wrappers_pb2

import durabletask.internal.orchestrator_service_pb2 as pb
import durabletask.internal.orchestrator_service_pb2_grpc as stubs
import durabletask.internal.helpers as helpers
from durabletask.entities.entity_instance_id import EntityInstanceId


_FilterMap: TypeAlias = dict[str, frozenset[str]]
_WorkItemFilter: TypeAlias = _FilterMap | None


def _new_history_event_list() -> list[pb.HistoryEvent]:
    return []


@dataclass
class OrchestrationInstance:
    """Internal orchestration instance state stored by the in-memory backend."""
    instance_id: str
    name: str
    status: pb.OrchestrationStatus
    version: str | None = None
    input: str | None = None
    output: str | None = None
    custom_status: str | None = None
    created_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    last_updated_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    completed_at: datetime | None = None
    failure_details: pb.TaskFailureDetails | None = None
    history: list[pb.HistoryEvent] = field(default_factory=_new_history_event_list)
    pending_events: list[pb.HistoryEvent] = field(default_factory=_new_history_event_list)
    dispatched_events: list[pb.HistoryEvent] = field(default_factory=_new_history_event_list)
    completion_token: int = 0
    tags: dict[str, str] | None = None
    execution_identity: object = field(default_factory=object)


@dataclass
class ActivityWorkItem:
    """Activity work item that needs to be executed."""
    instance_id: str
    name: str
    task_id: int
    input: str | None
    completion_token: int
    version: str | None = None


@dataclass(eq=False)
class PendingLockRequest:
    """An orchestration lock request shared by the entity queues in its lock set."""
    critical_section_id: str
    parent_instance_id: str
    parent_execution_identity: object
    lock_set: list[str]


def _new_entity_work_list() -> list[pb.HistoryEvent | PendingLockRequest]:
    return []


@dataclass
class EntityState:
    """Internal entity state stored by the in-memory backend."""
    instance_id: str
    serialized_state: str | None = None
    last_modified_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    lock: PendingLockRequest | None = None
    pending_work: list[pb.HistoryEvent | PendingLockRequest] = field(default_factory=_new_entity_work_list)
    dispatched_operations: list[pb.HistoryEvent] = field(default_factory=_new_history_event_list)
    completion_token: int = 0

    @property
    def locked_by(self) -> str | None:
        return self.lock.parent_instance_id if self.lock else None

    @property
    def backlog_size(self) -> int:
        return sum(isinstance(item, pb.HistoryEvent) for item in self.pending_work)


@dataclass
class EntityWorkItem:
    """Entity work item that needs to be executed."""
    instance_id: str
    entity_state: str | None
    operations: list[pb.HistoryEvent]
    completion_token: int


@dataclass
class StateWaiter:
    """Promise resolver for waiting on orchestration state changes."""
    predicate: Callable[[OrchestrationInstance], bool]
    event: threading.Event = field(default_factory=threading.Event)
    result: OrchestrationInstance | None = None


_DEFAULT_PAGE_SIZE = 100
_TOKEN_SEP = '|'


class InMemoryOrchestrationBackend(stubs.TaskHubSidecarServiceServicer):
    """
    In-memory backend for durable orchestrations suitable for testing.

    This backend stores all orchestration state in memory and processes
    work items synchronously within the same process. It is designed for
    unit testing and integration testing scenarios where a sidecar process
    or external storage is not desired.

    Thread-safety: All state mutations are performed with locks to ensure
    thread-safe operations. The backend uses queues to manage work items
    for orchestrations and activities.
    """

    def __init__(self, max_history_size: int = 10000, port: int = 50051):
        """
        Creates a new in-memory backend.

        Args:
            max_history_size: Maximum number of history events per orchestration (default 10000)
            port: Port to listen on for gRPC connections (default 50051)
        """
        self._lock = threading.RLock()
        self._instances: dict[str, OrchestrationInstance] = {}
        self._orchestration_queue: deque[str] = deque()
        self._orchestration_queue_set: set[str] = set()
        self._activity_queue: deque[ActivityWorkItem] = deque()
        self._entities: dict[str, EntityState] = {}
        self._entity_queue: deque[str] = deque()
        self._entity_queue_set: set[str] = set()
        self._entity_in_flight: set[str] = set()
        self._pending_lock_requests: list[PendingLockRequest] = []
        self._orchestration_in_flight: set[str] = set()
        self._state_waiters: dict[str, list[StateWaiter]] = {}
        self._next_completion_token: int = 1
        self._max_history_size = max_history_size
        self._port = port
        self._server: grpc.Server | None = None
        self._logger = logging.getLogger(__name__)
        self._shutdown_event = threading.Event()
        self._work_available = threading.Event()
        # Monotonic lifecycle counter, bumped on every stop()/reset(). Background
        # timers (e.g. delayed entity signals) capture it when scheduled and bail
        # if it has changed by the time they fire, so a timer created before a
        # stop/reset cannot mutate a subsequently-restarted or cleared backend.
        # Unlike ``_shutdown_event`` (which reset() clears to allow restart), this
        # only ever moves forward, so it reliably invalidates stale timers.
        self._generation = 0

    def start(self) -> str:
        """
        Starts the gRPC server on the configured port.

        Returns:
            The address the server is listening on (e.g., "localhost:50051")
        """
        self._shutdown_event.clear()
        server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
        self._server = server
        add_servicer = cast(
            Callable[[InMemoryOrchestrationBackend, grpc.Server], None],
            stubs.add_TaskHubSidecarServiceServicer_to_server,  # pyright: ignore[reportUnknownMemberType]
        )
        add_servicer(self, server)
        server.add_insecure_port(f'[::]:{self._port}')
        server.start()
        self._logger.info(f"In-memory backend started on port {self._port}")
        return f"localhost:{self._port}"

    def stop(self, grace: float | None = None):
        """
        Stops the gRPC server.

        Args:
            grace: Grace period in seconds for graceful shutdown
        """
        self._shutdown_event.set()
        self._work_available.set()  # Unblock GetWorkItems loops
        self._generation += 1
        if self._server:
            stop_future = self._server.stop(grace)
            stop_future.wait()
            self._server = None
            self._logger.info("In-memory backend stopped")

    def reset(self):
        """Resets the backend, clearing all state."""
        with self._lock:
            self._instances.clear()
            self._orchestration_queue.clear()
            self._orchestration_queue_set.clear()
            self._activity_queue.clear()
            self._entities.clear()
            self._entity_queue.clear()
            self._entity_queue_set.clear()
            self._entity_in_flight.clear()
            self._pending_lock_requests.clear()
            self._orchestration_in_flight.clear()
            for waiters in self._state_waiters.values():
                for waiter in waiters:
                    waiter.event.set()
            self._state_waiters.clear()
            self._shutdown_event.clear()
            self._work_available.clear()
            self._generation += 1

    # gRPC Service Methods

    def Hello(self, request: empty_pb2.Empty, context: grpc.ServicerContext) -> empty_pb2.Empty:
        """Sends a hello request to the sidecar service."""
        return empty_pb2.Empty()

    def StartInstance(self, request: pb.CreateInstanceRequest, context: grpc.ServicerContext) -> pb.CreateInstanceResponse:
        """Starts a new orchestration instance."""
        instance_id = request.instanceId if request.instanceId else uuid.uuid4().hex

        with self._lock:
            existing = self._instances.get(instance_id)
            if existing is not None:
                policy = request.orchestrationIdReusePolicy
                replaceable = list(policy.replaceableStatus) if policy else []

                if replaceable:
                    # If the existing status is in the replaceable list,
                    # we can replace the instance
                    if existing.status in replaceable:
                        # Remove existing to allow re-creation
                        del self._instances[instance_id]
                        self._orchestration_queue_set.discard(instance_id)
                    else:
                        # Status not replaceable - reject
                        context.abort(
                            grpc.StatusCode.ALREADY_EXISTS,
                            f"Orchestration instance '{instance_id}' already exists "
                            f"with non-replaceable status")
                        return pb.CreateInstanceResponse(instanceId=instance_id)
                else:
                    context.abort(
                        grpc.StatusCode.ALREADY_EXISTS,
                        f"Orchestration instance '{instance_id}' already exists")
                    return pb.CreateInstanceResponse(instanceId=instance_id)

            now = datetime.now(UTC)
            start_time = request.scheduledStartTimestamp.ToDatetime(tzinfo=UTC) \
                if request.HasField("scheduledStartTimestamp") else now

            version = request.version.value if request.HasField("version") else None
            instance = OrchestrationInstance(
                instance_id=instance_id,
                name=request.name,
                status=pb.ORCHESTRATION_STATUS_PENDING,
                version=version,
                input=request.input.value if request.input else None,
                created_at=now,
                last_updated_at=now,
                completed_at=None,
                completion_token=self._next_completion_token,
                tags=dict(request.tags) if request.tags else None,
            )
            self._next_completion_token += 1

            # Add initial events to start the orchestration.
            # orchestratorStarted bookends each replay batch and is
            # always the very first event, followed by executionStarted.
            execution_started = helpers.new_execution_started_event(
                request.name, instance_id,
                request.input.value if request.input else None,
                dict(request.tags) if request.tags else None,
                version=version,
            )
            orchestrator_started = helpers.new_orchestrator_started_event(start_time)

            instance.pending_events.append(orchestrator_started)
            instance.pending_events.append(execution_started)

            self._instances[instance_id] = instance
            self._enqueue_orchestration(instance_id)
            if existing is not None:
                self._try_grant_pending_locks()

            self._logger.info(f"Created orchestration instance '{instance_id}' for '{request.name}'")

        return pb.CreateInstanceResponse(instanceId=instance_id)

    def GetInstance(self, request: pb.GetInstanceRequest, context: grpc.ServicerContext) -> pb.GetInstanceResponse:
        """Gets the status of an existing orchestration instance."""
        with self._lock:
            instance = self._instances.get(request.instanceId)
            if not instance:
                return pb.GetInstanceResponse(exists=False)

            return self._build_instance_response(instance, request.getInputsAndOutputs)

    def WaitForInstanceStart(self, request: pb.GetInstanceRequest, context: grpc.ServicerContext) -> pb.GetInstanceResponse:
        """Waits for an orchestration instance to reach a running or completion state."""
        def predicate(inst: OrchestrationInstance) -> bool:
            return inst.status != pb.ORCHESTRATION_STATUS_PENDING

        instance = self._wait_for_state(request.instanceId, predicate, timeout=context.time_remaining())

        if not instance:
            with self._lock:
                if request.instanceId in self._instances:
                    context.abort(grpc.StatusCode.DEADLINE_EXCEEDED,
                                  f"Timed out waiting for instance '{request.instanceId}' to start")
            return pb.GetInstanceResponse(exists=False)

        return self._build_instance_response(instance, request.getInputsAndOutputs)

    def WaitForInstanceCompletion(self, request: pb.GetInstanceRequest, context: grpc.ServicerContext) -> pb.GetInstanceResponse:
        """Waits for an orchestration instance to reach a completion state."""
        instance = self._wait_for_state(
            request.instanceId,
            self._is_terminal_status_check,
            timeout=context.time_remaining()
        )

        if not instance:
            with self._lock:
                if request.instanceId in self._instances:
                    context.abort(grpc.StatusCode.DEADLINE_EXCEEDED,
                                  f"Timed out waiting for instance '{request.instanceId}' to complete")
            return pb.GetInstanceResponse(exists=False)

        return self._build_instance_response(instance, request.getInputsAndOutputs)

    def RaiseEvent(self, request: pb.RaiseEventRequest, context: grpc.ServicerContext) -> pb.RaiseEventResponse:
        """Raises an event to a running orchestration instance."""
        with self._lock:
            instance = self._instances.get(request.instanceId)
            if not instance:
                context.abort(grpc.StatusCode.NOT_FOUND,
                              f"Orchestration instance '{request.instanceId}' not found")
                return pb.RaiseEventResponse()

            event = helpers.new_event_raised_event(
                request.name,
                request.input.value if request.input else None
            )
            instance.pending_events.append(event)
            instance.last_updated_at = datetime.now(UTC)

            # Don't dispatch work for suspended or terminal orchestrations;
            # suspended events will be delivered when the orchestration is
            # resumed, and terminal orchestrations can't process new events.
            not_terminal = not self._is_terminal_status(instance.status)
            not_suspended = instance.status != pb.ORCHESTRATION_STATUS_SUSPENDED
            if not_terminal and not_suspended:
                self._enqueue_orchestration(instance.instance_id)

        self._logger.info(f"Raised event '{request.name}' for instance '{request.instanceId}'")
        return pb.RaiseEventResponse()

    def TerminateInstance(self, request: pb.TerminateRequest, context: grpc.ServicerContext) -> pb.TerminateResponse:
        """Terminates a running orchestration instance."""
        with self._lock:
            self._terminate_instance_internal(
                request.instanceId,
                request.output.value if request.output else None,
                request.recursive
            )

        return pb.TerminateResponse()

    def SuspendInstance(self, request: pb.SuspendRequest, context: grpc.ServicerContext) -> pb.SuspendResponse:
        """Suspends a running orchestration instance."""
        with self._lock:
            instance = self._instances.get(request.instanceId)
            if not instance:
                context.abort(grpc.StatusCode.NOT_FOUND,
                              f"Orchestration instance '{request.instanceId}' not found")
                return pb.SuspendResponse()

            if instance.status == pb.ORCHESTRATION_STATUS_SUSPENDED:
                return pb.SuspendResponse()

            event = helpers.new_suspend_event(
                encoded_input=request.reason.value if request.HasField("reason") else None
            )
            instance.pending_events.append(event)
            instance.last_updated_at = datetime.now(UTC)
            self._enqueue_orchestration(instance.instance_id)

        self._logger.info(f"Suspended instance '{request.instanceId}'")
        return pb.SuspendResponse()

    def ResumeInstance(self, request: pb.ResumeRequest, context: grpc.ServicerContext) -> pb.ResumeResponse:
        """Resumes a suspended orchestration instance."""
        with self._lock:
            instance = self._instances.get(request.instanceId)
            if not instance:
                context.abort(grpc.StatusCode.NOT_FOUND,
                              f"Orchestration instance '{request.instanceId}' not found")
                return pb.ResumeResponse()

            event = helpers.new_resume_event(
                encoded_input=request.reason.value if request.HasField("reason") else None
            )
            instance.pending_events.append(event)
            instance.last_updated_at = datetime.now(UTC)
            self._enqueue_orchestration(instance.instance_id)

        self._logger.info(f"Resumed instance '{request.instanceId}'")
        return pb.ResumeResponse()

    def PurgeInstances(self, request: pb.PurgeInstancesRequest, context: grpc.ServicerContext) -> pb.PurgeInstancesResponse:
        """Purges orchestration instances from the store."""
        purged_count = 0

        with self._lock:
            instance_id = request.instanceId
            if instance_id:
                # Single instance purge
                instance = self._instances.get(instance_id)
                if instance and self._is_terminal_status(instance.status):
                    del self._instances[instance_id]
                    self._state_waiters.pop(instance_id, None)
                    purged_count = 1
            elif request.HasField("purgeInstanceFilter"):
                # Filter-based purge
                pf = request.purgeInstanceFilter
                to_purge: list[str] = []
                for iid, inst in self._instances.items():
                    if not self._is_terminal_status(inst.status):
                        continue
                    if pf.runtimeStatus and inst.status not in pf.runtimeStatus:
                        continue
                    if pf.HasField("createdTimeFrom") and inst.created_at < pf.createdTimeFrom.ToDatetime(UTC):
                        continue
                    if pf.HasField("createdTimeTo") and inst.created_at >= pf.createdTimeTo.ToDatetime(UTC):
                        continue
                    to_purge.append(iid)
                for iid in to_purge:
                    del self._instances[iid]
                    self._state_waiters.pop(iid, None)
                purged_count = len(to_purge)

        self._logger.info(f"Purged {purged_count} instance(s)")
        return pb.PurgeInstancesResponse(
            deletedInstanceCount=purged_count,
            isComplete=wrappers_pb2.BoolValue(value=True),
        )

    def RestartInstance(self, request: pb.RestartInstanceRequest, context: grpc.ServicerContext) -> pb.RestartInstanceResponse:
        """Restarts a completed orchestration instance."""
        with self._lock:
            instance = self._instances.get(request.instanceId)
            if not instance:
                context.abort(
                    grpc.StatusCode.NOT_FOUND,
                    f"Orchestration instance '{request.instanceId}' not found")
                return pb.RestartInstanceResponse()

            if not self._is_terminal_status(instance.status):
                context.abort(
                    grpc.StatusCode.FAILED_PRECONDITION,
                    f"Orchestration instance '{request.instanceId}' is not in a terminal state")
                return pb.RestartInstanceResponse()

            name = instance.name
            original_input = instance.input
            version = instance.version

            if request.restartWithNewInstanceId:
                new_instance_id = uuid.uuid4().hex
            else:
                new_instance_id = request.instanceId
                # Remove the old instance so we can recreate it
                del self._instances[request.instanceId]
                self._orchestration_queue_set.discard(request.instanceId)
                self._state_waiters.pop(request.instanceId, None)

            self._create_instance_internal(
                new_instance_id, name, original_input, version=version)

        self._logger.info(
            f"Restarted instance '{request.instanceId}' as '{new_instance_id}'")
        return pb.RestartInstanceResponse(instanceId=new_instance_id)

    def ListInstanceIds(self, request: pb.ListInstanceIdsRequest, context: grpc.ServicerContext) -> pb.ListInstanceIdsResponse:
        """Lists terminal orchestration instance IDs with completion-time pagination."""
        with self._lock:
            matching: list[OrchestrationInstance] = []
            for instance in self._instances.values():
                if not self._is_terminal_status(instance.status):
                    continue
                if request.runtimeStatus and instance.status not in request.runtimeStatus:
                    continue
                if instance.completed_at is None:
                    continue
                if request.HasField("completedTimeFrom") and instance.completed_at < request.completedTimeFrom.ToDatetime(UTC):
                    continue
                if request.HasField("completedTimeTo") and instance.completed_at >= request.completedTimeTo.ToDatetime(UTC):
                    continue
                matching.append(instance)

            matching.sort(key=lambda i: (i.completed_at, i.instance_id))
            sort_keys: list[tuple[datetime, str]] = [
                (cast(datetime, i.completed_at), i.instance_id) for i in matching
            ]

            start_index = 0
            if request.HasField("lastInstanceKey") and request.lastInstanceKey.value:
                token = request.lastInstanceKey.value
                sep_idx = token.index(_TOKEN_SEP)
                token_ts = datetime.fromisoformat(token[:sep_idx]).replace(tzinfo=UTC)
                token_id = token[sep_idx + 1:]
                # bisect_right positions us just after the cursor entry
                start_index = bisect.bisect_right(sort_keys, (token_ts, token_id))

            page_size = request.pageSize if request.pageSize > 0 else _DEFAULT_PAGE_SIZE
            page = matching[start_index:start_index + page_size]
            next_token = None
            if start_index + page_size < len(matching) and page:
                last = page[-1]
                last_completed_at = cast(datetime, last.completed_at)
                encoded = f"{last_completed_at.isoformat()}{_TOKEN_SEP}{last.instance_id}"
                next_token = wrappers_pb2.StringValue(value=encoded)

        return pb.ListInstanceIdsResponse(
            instanceIds=[instance.instance_id for instance in page],
            lastInstanceKey=next_token,
        )

    @staticmethod
    def _parse_work_item_filters(request: pb.GetWorkItemsRequest) -> tuple[_WorkItemFilter, _WorkItemFilter, _WorkItemFilter]:
        """Extract filters from the request.

        Returns a tuple of three values, one per work-item category.  Each
        value is either ``None`` (no filtering -- dispatch everything) or a
        ``dict`` mapping a task name to a ``frozenset`` of accepted versions
        (empty frozenset means *any* version of that name is accepted).
        An empty ``dict`` means the worker opted into filtering for that
        category but listed no names, so *nothing* should match.
        """
        if not request.HasField("workItemFilters"):
            return None, None, None
        wf = request.workItemFilters

        def _build_filter(filters: Iterable[pb.OrchestrationFilter | pb.ActivityFilter]) -> _FilterMap:
            result: dict[str, frozenset[str]] = {}
            for f in filters:
                versions = frozenset[str](f.versions) if f.versions else frozenset[str]()
                existing = result.get(f.name, frozenset[str]())
                result[f.name] = existing | versions
            return result

        orch_filter = _build_filter(wf.orchestrations)
        activity_filter = _build_filter(wf.activities)
        entity_filter: _FilterMap = {f.name: frozenset[str]() for f in wf.entities}
        return orch_filter, activity_filter, entity_filter

    @staticmethod
    def _matches_filter(name: str, version: str | None,
                        filt: dict[str, frozenset[str]] | None) -> bool:
        """Check whether a work item matches the parsed filter.

        *filt* is ``None`` when the worker did not opt into filtering
        (everything matches).  Otherwise it is a dict mapping accepted
        names to a frozenset of accepted versions.  An empty frozenset
        means any version of that name is accepted.
        """
        if filt is None:
            return True
        accepted_versions = filt.get(name)
        if accepted_versions is None:
            return False
        if not accepted_versions:
            return True  # empty set -- any version
        return (version or "") in accepted_versions

    def GetWorkItems(self, request: pb.GetWorkItemsRequest, context: grpc.ServicerContext) -> Iterator[pb.WorkItem]:
        """Streams work items to the worker (orchestration and activity work items)."""
        self._logger.info("Worker connected and requesting work items")
        orch_filter, activity_filter, entity_filter = self._parse_work_item_filters(request)

        try:
            while context.is_active() and not self._shutdown_event.is_set():
                work_item = None

                with self._lock:
                    # Check for orchestration work
                    skipped_orchs: list[str] = []
                    while self._orchestration_queue:
                        instance_id = self._orchestration_queue.popleft()
                        self._orchestration_queue_set.discard(instance_id)
                        instance = self._instances.get(instance_id)

                        if not instance or not instance.pending_events:
                            continue

                        # Skip if orchestration doesn't match filters
                        if not self._matches_filter(
                                instance.name, instance.version, orch_filter):
                            skipped_orchs.append(instance_id)
                            continue

                        if instance_id in self._orchestration_in_flight:
                            # Already being processed — re-add to queue
                            skipped_orchs.append(instance_id)
                            break

                        # Move pending events to dispatched_events
                        instance.dispatched_events = list(instance.pending_events)
                        instance.pending_events.clear()

                        # Add OrchestratorStarted for re-dispatches so that
                        # ctx.current_utc_datetime advances correctly, unless
                        # the pending batch already begins with one (e.g. a
                        # post-rewind replay supplies its own).
                        if instance.history and not (
                                instance.dispatched_events
                                and instance.dispatched_events[0].HasField("orchestratorStarted")):
                            now = datetime.now(UTC)
                            orch_started = helpers.new_orchestrator_started_event(now)
                            instance.dispatched_events.insert(0, orch_started)

                        self._orchestration_in_flight.add(instance_id)

                        # Create orchestrator work item
                        work_item = pb.WorkItem(
                            completionToken=str(instance.completion_token),
                            orchestratorRequest=pb.OrchestratorRequest(
                                instanceId=instance.instance_id,
                                pastEvents=list(instance.history),
                                newEvents=list(instance.dispatched_events),
                            )
                        )
                        break

                    # Re-queue skipped orchestrations for other workers
                    for s in skipped_orchs:
                        if s not in self._orchestration_queue_set:
                            self._orchestration_queue.append(s)
                            self._orchestration_queue_set.add(s)

                    # Check for activity work
                    if not work_item and self._activity_queue:
                        # Scan for the first matching activity
                        skipped: list[ActivityWorkItem] = []
                        matched_activity: ActivityWorkItem | None = None
                        while self._activity_queue:
                            candidate = self._activity_queue.popleft()
                            if not self._matches_filter(
                                    candidate.name, candidate.version,
                                    activity_filter):
                                skipped.append(candidate)
                                continue
                            matched_activity = candidate
                            break
                        # Put back non-matching items
                        for s in skipped:
                            self._activity_queue.append(s)

                        if matched_activity is not None:
                            work_item = pb.WorkItem(
                                completionToken=str(matched_activity.completion_token),
                                activityRequest=pb.ActivityRequest(
                                    name=matched_activity.name,
                                    taskId=matched_activity.task_id,
                                    input=wrappers_pb2.StringValue(value=matched_activity.input) if matched_activity.input else None,
                                    orchestrationInstance=pb.OrchestrationInstance(instanceId=matched_activity.instance_id)
                                )
                            )

                    # Check for entity work
                    if not work_item:
                        skipped_entities: list[str] = []
                        while self._entity_queue:
                            entity_id = self._entity_queue.popleft()
                            self._entity_queue_set.discard(entity_id)
                            entity = self._entities.get(entity_id)

                            if entity and entity.pending_work:
                                # Skip if entity name doesn't match filters
                                if entity_filter is not None:
                                    try:
                                        parsed = EntityInstanceId.parse(entity_id)
                                        if not self._matches_filter(
                                                parsed.entity, None,
                                                entity_filter):
                                            skipped_entities.append(entity_id)
                                            continue
                                    except ValueError:
                                        self._logger.warning(
                                            f"Cannot parse entity ID '{entity_id}' "
                                            f"for filter matching; skipping")
                                        skipped_entities.append(entity_id)
                                        continue

                                # Skip if this entity is already being processed
                                if entity_id in self._entity_in_flight:
                                    continue

                                operations = self._take_entity_operations(entity)
                                if not operations:
                                    continue
                                self._entity_in_flight.add(entity_id)
                                entity.dispatched_operations = operations

                                # Use V2 EntityRequest format so the worker
                                # can properly build operation_infos
                                work_item = pb.WorkItem(
                                    completionToken=str(entity.completion_token),
                                    entityRequestV2=pb.EntityRequest(
                                        instanceId=entity.instance_id,
                                        entityState=wrappers_pb2.StringValue(
                                            value=entity.serialized_state
                                        ) if entity.serialized_state else None,
                                        operationRequests=operations,
                                    ),
                                )
                                break

                        # Re-queue skipped entities for other workers
                        for s in skipped_entities:
                            if s not in self._entity_queue_set:
                                self._entity_queue.append(s)
                                self._entity_queue_set.add(s)

                if work_item:
                    yield work_item
                else:
                    # Wait for work to become available (with timeout for shutdown checks)
                    self._work_available.wait(timeout=0.1)
                    self._work_available.clear()

        except Exception:
            self._logger.exception("Error in GetWorkItems stream")

    def CompleteOrchestratorTask(self, request: pb.OrchestratorResponse, context: grpc.ServicerContext) -> pb.CompleteTaskResponse:
        """Completes an orchestration execution with the given actions."""
        with self._lock:
            instance = self._instances.get(request.instanceId)
            if not instance:
                self._logger.warning(f"Instance '{request.instanceId}' not found for completion")
                self._orchestration_in_flight.discard(request.instanceId)
                return pb.CompleteTaskResponse()

            if str(instance.completion_token) != request.completionToken:
                self._logger.warning(
                    f"Stale completion for instance '{request.instanceId}' - ignoring"
                )
                self._orchestration_in_flight.discard(request.instanceId)
                return pb.CompleteTaskResponse()

            # Check history size limit
            projected_size = len(instance.history) + len(instance.dispatched_events)
            if projected_size > self._max_history_size:
                self._orchestration_in_flight.discard(request.instanceId)
                context.abort(
                    grpc.StatusCode.RESOURCE_EXHAUSTED,
                    f"Orchestration '{request.instanceId}' would exceed maximum history size"
                )
                return pb.CompleteTaskResponse()

            # Move dispatched events to history
            new_events = list(instance.dispatched_events)
            instance.history.extend(new_events)
            instance.dispatched_events.clear()
            instance.last_updated_at = datetime.now(UTC)

            if request.customStatus:
                instance.custom_status = request.customStatus.value

            # Transition to RUNNING once processed for the first time
            if instance.status == pb.ORCHESTRATION_STATUS_PENDING:
                instance.status = pb.ORCHESTRATION_STATUS_RUNNING

            # Check for suspend/resume events and update status
            for evt in new_events:
                if evt.HasField("executionSuspended"):
                    instance.status = pb.ORCHESTRATION_STATUS_SUSPENDED
                elif evt.HasField("executionResumed"):
                    instance.status = pb.ORCHESTRATION_STATUS_RUNNING

            # Process actions — wrapped in try/except to ensure the
            # orchestration is never left permanently stuck in the
            # in-flight set when an action handler raises.
            try:
                for action in request.actions:
                    self._process_action(instance, action)
            except Exception as e:
                self._logger.error(
                    f"Error processing actions for instance "
                    f"'{request.instanceId}': {e}")
                # Mark the orchestration as failed so it doesn't stay
                # in a running/pending state with no way to make progress.
                if not self._is_terminal_status(instance.status):
                    instance.status = pb.ORCHESTRATION_STATUS_FAILED
                    instance.failure_details = pb.TaskFailureDetails(
                        errorType=helpers.get_qualified_name(type(e)),
                        errorMessage=str(e),
                        isNonRetriable=True,
                    )

            # Update completion token for next execution
            instance.completion_token = self._next_completion_token
            self._next_completion_token += 1

            # Bookend the replay with orchestratorCompleted.
            # Skip for continue-as-new (status is PENDING after reset).
            if instance.status != pb.ORCHESTRATION_STATUS_PENDING:
                instance.history.append(helpers.new_orchestrator_completed_event())

                # executionCompleted is the very last event when the
                # orchestration reaches a terminal state.
                if self._is_terminal_status(instance.status):
                    self._try_grant_pending_locks()
                    instance.history.append(
                        helpers.new_execution_completed_event(
                            instance.status,
                            instance.output,
                            instance.failure_details,
                        )
                    )
                    # Events that arrive during the final in-flight dispatch
                    # cannot be processed after the instance becomes terminal.
                    instance.pending_events.clear()
                    self._orchestration_queue_set.discard(request.instanceId)

            # Remove from in-flight before notifying or re-enqueuing
            self._orchestration_in_flight.discard(request.instanceId)

            # Notify waiters
            self._notify_waiters(request.instanceId)

            # Re-enqueue if new events arrived while the orchestration was
            # in-flight (between dispatch and completion)
            not_terminal = not self._is_terminal_status(instance.status)
            not_suspended = instance.status != pb.ORCHESTRATION_STATUS_SUSPENDED
            if instance.pending_events and not_terminal and not_suspended:
                self._enqueue_orchestration(request.instanceId)

        return pb.CompleteTaskResponse()

    def CompleteActivityTask(self, request: pb.ActivityResponse, context: grpc.ServicerContext) -> pb.CompleteTaskResponse:
        """Completes an activity execution."""
        with self._lock:
            instance = self._instances.get(request.instanceId)
            if not instance:
                self._logger.warning(f"Instance '{request.instanceId}' not found for activity completion")
                return pb.CompleteTaskResponse()

            if request.failureDetails and request.failureDetails.errorMessage:
                # Activity failed
                event = pb.HistoryEvent(
                    eventId=-1,
                    timestamp=timestamp_pb2.Timestamp(),
                    taskFailed=pb.TaskFailedEvent(
                        taskScheduledId=request.taskId,
                        failureDetails=request.failureDetails
                    )
                )
            else:
                # Activity succeeded
                event = pb.HistoryEvent(
                    eventId=-1,
                    timestamp=timestamp_pb2.Timestamp(),
                    taskCompleted=pb.TaskCompletedEvent(
                        taskScheduledId=request.taskId,
                        result=request.result
                    )
                )

            instance.pending_events.append(event)
            instance.last_updated_at = datetime.now(UTC)
            self._enqueue_orchestration(request.instanceId)

        return pb.CompleteTaskResponse()

    def CompleteEntityTask(self, request: pb.EntityBatchResult, context: grpc.ServicerContext) -> pb.CompleteTaskResponse:
        """Completes an entity batch execution."""
        with self._lock:
            # Find entity by completion token
            entity = None
            for e in self._entities.values():
                if str(e.completion_token) == request.completionToken:
                    entity = e
                    break

            if not entity:
                self._logger.warning(
                    f"No entity found for completion token '{request.completionToken}'"
                )
                return pb.CompleteTaskResponse()

            # Update entity state
            if request.entityState and request.entityState.value:
                entity.serialized_state = request.entityState.value
            else:
                entity.serialized_state = None
            entity.last_modified_at = datetime.now(UTC)
            entity.dispatched_operations.clear()

            # Update completion token for next batch
            entity.completion_token = self._next_completion_token
            self._next_completion_token += 1

            # Clear the in-flight flag
            self._entity_in_flight.discard(entity.instance_id)

            # Deliver operation results to calling orchestrations.
            # Each delivery is individually guarded so that one failure
            # does not prevent subsequent results from being delivered.
            for i, op_info in enumerate(request.operationInfos):
                try:
                    dest = op_info.responseDestination
                    if dest and dest.instanceId:
                        parent_instance_id = op_info.responseDestination.instanceId
                        parent_instance = self._instances.get(parent_instance_id)
                        if parent_instance:
                            result = request.results[i] if i < len(request.results) else None
                            if result and result.HasField("success"):
                                event = pb.HistoryEvent(
                                    eventId=-1,
                                    timestamp=timestamp_pb2.Timestamp(),
                                    entityOperationCompleted=pb.EntityOperationCompletedEvent(
                                        requestId=op_info.requestId,
                                        output=result.success.result,
                                    )
                                )
                            elif result and result.HasField("failure"):
                                event = pb.HistoryEvent(
                                    eventId=-1,
                                    timestamp=timestamp_pb2.Timestamp(),
                                    entityOperationFailed=pb.EntityOperationFailedEvent(
                                        requestId=op_info.requestId,
                                        failureDetails=result.failure.failureDetails,
                                    )
                                )
                            else:
                                continue

                            parent_instance.pending_events.append(event)
                            parent_instance.last_updated_at = datetime.now(UTC)
                            self._enqueue_orchestration(parent_instance_id)
                except Exception:
                    self._logger.exception(
                        f"Error delivering entity result for operation {i}")

            # Process side-effect actions (signals to other entities, new orchestrations).
            # Each action is individually guarded for the same reason.
            for action in request.actions:
                try:
                    if action.HasField("sendSignal"):
                        signal = action.sendSignal
                        scheduled_time = (
                            signal.scheduledTime.ToDatetime(tzinfo=UTC)
                            if signal.HasField("scheduledTime") else None
                        )
                        self._signal_entity_internal(
                            signal.instanceId, signal.name,
                            signal.input.value if signal.input else None,
                            scheduled_time=scheduled_time,
                        )
                    elif action.HasField("startNewOrchestration"):
                        start_orch = action.startNewOrchestration
                        orch_input = start_orch.input.value if start_orch.input else None
                        orch_version = start_orch.version.value \
                            if start_orch.HasField("version") else None
                        instance_id = start_orch.instanceId or uuid.uuid4().hex
                        self._create_instance_internal(
                            instance_id, start_orch.name, orch_input,
                            version=orch_version,
                        )
                except Exception:
                    self._logger.exception(
                        "Error processing entity side-effect action")

            # If the entity has more pending operations, re-enqueue
            if entity.pending_work:
                self._enqueue_entity(entity.instance_id)

            self._try_grant_pending_locks()

        return pb.CompleteTaskResponse()

    def SignalEntity(self, request: pb.SignalEntityRequest, context: grpc.ServicerContext) -> pb.SignalEntityResponse:
        """Signals an entity, queueing an operation for processing."""
        scheduled_time = (
            request.scheduledTime.ToDatetime(tzinfo=UTC)
            if request.HasField("scheduledTime") else None
        )
        with self._lock:
            entity_id = request.instanceId

            # Create a signaled operation event
            event = pb.HistoryEvent(
                eventId=-1,
                timestamp=timestamp_pb2.Timestamp(),
                entityOperationSignaled=pb.EntityOperationSignaledEvent(
                    requestId=request.requestId,
                    operation=request.name,
                    input=request.input if request.input else None,
                    targetInstanceId=wrappers_pb2.StringValue(value=entity_id),
                )
            )
            if scheduled_time is not None and scheduled_time > datetime.now(UTC):
                self._get_or_create_entity(entity_id)
                self._schedule_delayed_entity_operation(entity_id, event, scheduled_time)
            else:
                self._queue_entity_operation(entity_id, event)

        self._logger.info(f"Signaled entity '{entity_id}' operation '{request.name}'")
        return pb.SignalEntityResponse()

    def GetEntity(self, request: pb.GetEntityRequest, context: grpc.ServicerContext) -> pb.GetEntityResponse:
        """Gets entity state."""
        with self._lock:
            entity = self._entities.get(request.instanceId)
            if not entity:
                return pb.GetEntityResponse(exists=False)

            last_modified_ts = timestamp_pb2.Timestamp()
            last_modified_ts.FromDatetime(entity.last_modified_at)

            metadata = pb.EntityMetadata(
                instanceId=entity.instance_id,
                lastModifiedTime=last_modified_ts,
                backlogQueueSize=entity.backlog_size,
                lockedBy=wrappers_pb2.StringValue(value=entity.locked_by) if entity.locked_by else None,
                serializedState=wrappers_pb2.StringValue(
                    value=entity.serialized_state) if request.includeState and entity.serialized_state else None,
            )

            return pb.GetEntityResponse(exists=True, entity=metadata)

    def QueryInstances(self, request: pb.QueryInstancesRequest, context: grpc.ServicerContext) -> pb.QueryInstancesResponse:
        """Query orchestration instances with filtering support."""
        with self._lock:
            query = request.query
            start_index = 0
            if query.HasField("continuationToken") and query.continuationToken.value:
                try:
                    start_index = int(query.continuationToken.value)
                except ValueError:
                    start_index = 0

            matching: list[OrchestrationInstance] = []
            for instance in self._instances.values():
                # Filter by runtime status
                if query.runtimeStatus and instance.status not in query.runtimeStatus:
                    continue
                # Filter by created time range
                if query.HasField("createdTimeFrom") and instance.created_at < query.createdTimeFrom.ToDatetime(UTC):
                    continue
                if query.HasField("createdTimeTo") and instance.created_at >= query.createdTimeTo.ToDatetime(UTC):
                    continue
                # Filter by instance ID prefix
                if query.HasField("instanceIdPrefix") and query.instanceIdPrefix.value:
                    if not instance.instance_id.startswith(query.instanceIdPrefix.value):
                        continue
                matching.append(instance)

            # Sort by created time for deterministic pagination
            matching.sort(key=lambda i: i.created_at)

            # Apply pagination
            page_size = query.maxInstanceCount if query.maxInstanceCount > 0 else len(matching)
            page = matching[start_index:start_index + page_size]

            states: list[pb.OrchestrationState] = []
            for inst in page:
                created_ts = timestamp_pb2.Timestamp()
                created_ts.FromDatetime(inst.created_at)
                updated_ts = timestamp_pb2.Timestamp()
                updated_ts.FromDatetime(inst.last_updated_at)

                include = query.fetchInputsAndOutputs
                state = pb.OrchestrationState(
                    instanceId=inst.instance_id,
                    name=inst.name,
                    orchestrationStatus=inst.status,
                    createdTimestamp=created_ts,
                    lastUpdatedTimestamp=updated_ts,
                    input=wrappers_pb2.StringValue(value=inst.input) if include and inst.input else None,
                    output=wrappers_pb2.StringValue(value=inst.output) if include and inst.output else None,
                    customStatus=wrappers_pb2.StringValue(
                        value=inst.custom_status) if inst.custom_status else None,
                    failureDetails=inst.failure_details if inst.failure_details else None,
                )
                states.append(state)

            # Compute continuation token
            next_index = start_index + page_size
            continuation_token = None
            if next_index < len(matching):
                continuation_token = wrappers_pb2.StringValue(value=str(next_index))

        return pb.QueryInstancesResponse(
            orchestrationState=states,
            continuationToken=continuation_token,
        )

    def QueryEntities(self, request: pb.QueryEntitiesRequest, context: grpc.ServicerContext) -> pb.QueryEntitiesResponse:
        """Query entities with filtering support."""
        with self._lock:
            query = request.query
            start_index = 0
            if query.HasField("continuationToken") and query.continuationToken.value:
                try:
                    start_index = int(query.continuationToken.value)
                except ValueError:
                    start_index = 0

            matching: list[EntityState] = []
            for entity in self._entities.values():
                # Filter by instance ID prefix
                if query.HasField("instanceIdStartsWith") and query.instanceIdStartsWith.value:
                    if not entity.instance_id.startswith(query.instanceIdStartsWith.value):
                        continue
                # Filter by last modified time range
                if query.HasField("lastModifiedFrom") and entity.last_modified_at < query.lastModifiedFrom.ToDatetime(UTC):
                    continue
                if query.HasField("lastModifiedTo") and entity.last_modified_at >= query.lastModifiedTo.ToDatetime(UTC):
                    continue
                # Filter transient (entities with pending operations)
                if not query.includeTransient and entity.backlog_size:
                    continue
                matching.append(entity)

            # Sort by instance_id for deterministic pagination
            matching.sort(key=lambda e: e.instance_id)

            # Apply pagination
            page_size = query.pageSize.value if query.HasField("pageSize") and query.pageSize.value > 0 else len(matching)
            page = matching[start_index:start_index + page_size]

            entities: list[pb.EntityMetadata] = []
            for ent in page:
                last_modified_ts = timestamp_pb2.Timestamp()
                last_modified_ts.FromDatetime(ent.last_modified_at)

                metadata = pb.EntityMetadata(
                    instanceId=ent.instance_id,
                    lastModifiedTime=last_modified_ts,
                    backlogQueueSize=ent.backlog_size,
                    lockedBy=wrappers_pb2.StringValue(value=ent.locked_by) if ent.locked_by else None,
                    serializedState=wrappers_pb2.StringValue(
                        value=ent.serialized_state
                    ) if query.includeState and ent.serialized_state else None,
                )
                entities.append(metadata)

            # Compute continuation token
            next_index = start_index + page_size
            continuation_token = None
            if next_index < len(matching):
                continuation_token = wrappers_pb2.StringValue(value=str(next_index))

        return pb.QueryEntitiesResponse(
            entities=entities,
            continuationToken=continuation_token,
        )

    def CleanEntityStorage(self, request: pb.CleanEntityStorageRequest, context: grpc.ServicerContext) -> pb.CleanEntityStorageResponse:
        """Clean entity storage: remove empty entities and release orphaned locks."""
        empty_removed = 0
        locks_released = 0

        with self._lock:
            if request.releaseOrphanedLocks:
                for ent in self._entities.values():
                    if ent.lock is not None and self._active_orchestration(ent.lock.parent_instance_id) is None:
                        self._release_entity_lock(ent)
                        locks_released += 1
                self._try_grant_pending_locks()

            if request.removeEmptyEntities:
                to_remove = [
                    eid for eid, ent in self._entities.items()
                    if ent.serialized_state is None and not ent.pending_work
                    and ent.lock is None and eid not in self._entity_in_flight
                ]
                for eid in to_remove:
                    del self._entities[eid]
                    self._entity_queue_set.discard(eid)
                empty_removed = len(to_remove)

        return pb.CleanEntityStorageResponse(
            emptyEntitiesRemoved=empty_removed,
            orphanedLocksReleased=locks_released,
        )

    def StreamInstanceHistory(self, request: pb.StreamInstanceHistoryRequest, context: grpc.ServicerContext) -> Iterator[pb.HistoryChunk]:
        """Streams orchestration history for an instance."""
        with self._lock:
            instance = self._instances.get(request.instanceId)
            if instance is None:
                context.abort(grpc.StatusCode.NOT_FOUND,
                              f"Orchestration instance '{request.instanceId}' not found")
                return
            history = [self._clone_history_event(event) for event in instance.history]

        chunk_size = 100
        for offset in range(0, len(history), chunk_size):
            yield pb.HistoryChunk(events=history[offset:offset + chunk_size])

    def CreateTaskHub(self, request: pb.CreateTaskHubRequest, context: grpc.ServicerContext) -> pb.CreateTaskHubResponse:
        """Creates task hub resources (no-op for in-memory)."""
        return pb.CreateTaskHubResponse()

    def DeleteTaskHub(self, request: pb.DeleteTaskHubRequest, context: grpc.ServicerContext) -> pb.DeleteTaskHubResponse:
        """Deletes task hub resources (no-op for in-memory)."""
        return pb.DeleteTaskHubResponse()

    def RewindInstance(self, request: pb.RewindInstanceRequest, context: grpc.ServicerContext) -> pb.RewindInstanceResponse:
        """Rewinds a failed orchestration instance.

        The backend validates the instance is in a failed state, appends
        an ``ExecutionRewoundEvent`` to the pending events, resets the
        instance status to RUNNING, and re-enqueues the orchestration
        so the worker can replay it and produce a
        ``RewindOrchestrationAction`` with the corrected history.
        """
        with self._lock:
            instance = self._instances.get(request.instanceId)
            if not instance:
                context.abort(
                    grpc.StatusCode.NOT_FOUND,
                    f"Orchestration instance '{request.instanceId}' not found")
                return pb.RewindInstanceResponse()

            if instance.status != pb.ORCHESTRATION_STATUS_FAILED:
                context.abort(
                    grpc.StatusCode.FAILED_PRECONDITION,
                    f"Orchestration instance '{request.instanceId}' is not in a failed state")
                return pb.RewindInstanceResponse()

            reason = request.reason.value if request.HasField("reason") else None
            self._prepare_rewind(instance, reason)

        self._logger.info(f"Rewound instance '{request.instanceId}'")
        return pb.RewindInstanceResponse()

    def AbandonTaskActivityWorkItem(self, request: pb.AbandonActivityTaskRequest, context: grpc.ServicerContext) -> pb.AbandonActivityTaskResponse:
        """Abandons an activity work item."""
        return pb.AbandonActivityTaskResponse()

    def AbandonTaskOrchestratorWorkItem(self, request: pb.AbandonOrchestrationTaskRequest, context: grpc.ServicerContext) -> pb.AbandonOrchestrationTaskResponse:
        """Abandons an orchestration work item, restoring it for re-processing."""
        with self._lock:
            for instance_id in list(self._orchestration_in_flight):
                instance = self._instances.get(instance_id)
                if instance and str(instance.completion_token) == request.completionToken:
                    # Move dispatched events back to pending so they will
                    # be re-sent on the next dispatch cycle.
                    instance.pending_events = list(instance.dispatched_events) + list(instance.pending_events)
                    instance.dispatched_events.clear()
                    self._orchestration_in_flight.discard(instance_id)
                    self._enqueue_orchestration(instance_id)
                    self._logger.info(
                        f"Abandoned orchestration work item for '{instance_id}'")
                    break
        return pb.AbandonOrchestrationTaskResponse()

    def AbandonTaskEntityWorkItem(self, request: pb.AbandonEntityTaskRequest, context: grpc.ServicerContext) -> pb.AbandonEntityTaskResponse:
        """Abandons an entity work item, restoring it for re-processing."""
        with self._lock:
            for entity in self._entities.values():
                if str(entity.completion_token) == request.completionToken:
                    # Restore dispatched operations back to pending.
                    entity.pending_work[:0] = entity.dispatched_operations
                    entity.dispatched_operations.clear()
                    self._entity_in_flight.discard(entity.instance_id)
                    self._enqueue_entity(entity.instance_id)
                    self._logger.info(
                        f"Abandoned entity work item for '{entity.instance_id}'")
                    break
        return pb.AbandonEntityTaskResponse()

    # Internal helper methods

    def _enqueue_orchestration(self, instance_id: str):
        """Enqueues an orchestration for processing."""
        if instance_id not in self._orchestration_queue_set:
            self._orchestration_queue.append(instance_id)
            self._orchestration_queue_set.add(instance_id)
            self._work_available.set()

    def _is_terminal_status(self, status: pb.OrchestrationStatus) -> bool:
        """Checks if a status is terminal."""
        return status in (
            pb.ORCHESTRATION_STATUS_COMPLETED,
            pb.ORCHESTRATION_STATUS_FAILED,
            pb.ORCHESTRATION_STATUS_TERMINATED
        )

    def _is_terminal_status_check(self, instance: OrchestrationInstance) -> bool:
        """Predicate to check if instance is in terminal status."""
        return self._is_terminal_status(instance.status)

    def _create_instance_internal(self, instance_id: str, name: str,
                                  encoded_input: str | None = None,
                                  version: str | None = None):
        """Creates a new instance directly in internal state (no gRPC context needed)."""
        existing = self._instances.get(instance_id)
        if existing:
            if self._is_terminal_status(existing.status):
                # Allow recreation of terminated instances (e.g., retry)
                del self._instances[instance_id]
                self._orchestration_queue_set.discard(instance_id)
            else:
                raise ValueError(f"Orchestration instance '{instance_id}' already exists")

        now = datetime.now(UTC)
        instance = OrchestrationInstance(
            instance_id=instance_id,
            name=name,
            status=pb.ORCHESTRATION_STATUS_PENDING,
            version=version,
            input=encoded_input,
            created_at=now,
            last_updated_at=now,
            completed_at=None,
            completion_token=self._next_completion_token,
        )
        self._next_completion_token += 1

        execution_started = helpers.new_execution_started_event(
            name, instance_id, encoded_input, version=version)
        orchestrator_started = helpers.new_orchestrator_started_event(now)
        instance.pending_events.append(orchestrator_started)
        instance.pending_events.append(execution_started)

        self._instances[instance_id] = instance
        self._enqueue_orchestration(instance_id)

    def _raise_event_internal(self, instance_id: str, event_name: str,
                              event_data: str | None = None):
        """Raises an event directly in internal state (no gRPC context needed)."""
        instance = self._instances.get(instance_id)
        if not instance:
            raise ValueError(f"Orchestration instance '{instance_id}' not found")
        if self._is_terminal_status(instance.status):
            return

        event = helpers.new_event_raised_event(event_name, event_data)
        instance.pending_events.append(event)
        instance.last_updated_at = datetime.now(UTC)
        self._enqueue_orchestration(instance.instance_id)

    def _terminate_instance_internal(self, instance_id: str, output: str | None,
                                     recursive: bool = False):
        """Internal method to terminate an instance."""
        if recursive:
            self._logger.warning(
                "Recursive termination is not supported in the in-memory backend")

        instance = self._instances.get(instance_id)
        if not instance:
            return

        if self._is_terminal_status(instance.status):
            return  # Already terminated

        event = helpers.new_terminated_event(encoded_output=output)
        instance.pending_events.append(event)
        instance.last_updated_at = datetime.now(UTC)
        self._enqueue_orchestration(instance.instance_id)

        self._logger.info(f"Terminated instance '{instance_id}'")

    def _build_instance_response(self, instance: OrchestrationInstance,
                                 include_payloads: bool) -> pb.GetInstanceResponse:
        """Builds a GetInstanceResponse from an instance."""
        created_ts = timestamp_pb2.Timestamp()
        created_ts.FromDatetime(instance.created_at)

        updated_ts = timestamp_pb2.Timestamp()
        updated_ts.FromDatetime(instance.last_updated_at)

        state = pb.OrchestrationState(
            instanceId=instance.instance_id,
            name=instance.name,
            orchestrationStatus=instance.status,
            createdTimestamp=created_ts,
            lastUpdatedTimestamp=updated_ts,
            completedTimestamp=helpers.new_timestamp(instance.completed_at) if instance.completed_at else None,
            input=wrappers_pb2.StringValue(value=instance.input) if include_payloads and instance.input else None,
            output=wrappers_pb2.StringValue(value=instance.output) if include_payloads and instance.output else None,
            customStatus=wrappers_pb2.StringValue(value=instance.custom_status) if instance.custom_status else None,
            failureDetails=instance.failure_details if instance.failure_details else None,
        )

        return pb.GetInstanceResponse(exists=True, orchestrationState=state)

    def _wait_for_state(self, instance_id: str,
                        predicate: Callable[[OrchestrationInstance], bool],
                        timeout: float | None) -> OrchestrationInstance | None:
        """Waits for an orchestration to reach a state matching the predicate."""
        with self._lock:
            instance = self._instances.get(instance_id)
            if instance and predicate(instance):
                return instance

            waiter = StateWaiter(predicate=predicate)
            if instance_id not in self._state_waiters:
                self._state_waiters[instance_id] = []
            self._state_waiters[instance_id].append(waiter)

        # Wait outside the lock
        wait_result = waiter.event.wait(timeout=timeout if timeout else 30.0)

        if wait_result:
            return waiter.result
        else:
            # Timeout - remove waiter
            with self._lock:
                waiters = self._state_waiters.get(instance_id)
                if waiters and waiter in waiters:
                    waiters.remove(waiter)
                    if not waiters:
                        self._state_waiters.pop(instance_id, None)
            return None

    def _notify_waiters(self, instance_id: str):
        """Notifies all waiters for an instance."""
        instance = self._instances.get(instance_id)
        waiters = self._state_waiters.get(instance_id)

        if not waiters or not instance:
            return

        # Find and notify matching waiters
        matching_waiters = [w for w in waiters if w.predicate(instance)]
        for waiter in matching_waiters:
            waiter.result = instance
            waiter.event.set()

        # Remove notified waiters
        remaining = [w for w in waiters if w not in matching_waiters]
        if remaining:
            self._state_waiters[instance_id] = remaining
        else:
            self._state_waiters.pop(instance_id, None)

    def _process_action(self, instance: OrchestrationInstance, action: pb.OrchestratorAction):
        """Processes an orchestrator action."""
        if action.HasField("completeOrchestration"):
            self._process_complete_orchestration_action(instance, action.completeOrchestration)
        elif action.HasField("scheduleTask"):
            self._process_schedule_task_action(instance, action)
        elif action.HasField("createTimer"):
            self._process_create_timer_action(instance, action)
        elif action.HasField("createSubOrchestration"):
            self._process_create_sub_orchestration_action(instance, action)
        elif action.HasField("sendEvent"):
            self._process_send_event_action(instance, action)
        elif action.HasField("sendEntityMessage"):
            self._process_send_entity_message_action(instance, action)
        elif action.HasField("rewindOrchestration"):
            self._process_rewind_orchestration_action(instance, action.rewindOrchestration)

    def _process_complete_orchestration_action(self, instance: OrchestrationInstance,
                                               complete_action: pb.CompleteOrchestrationAction):
        """Processes a complete orchestration action."""
        status = complete_action.orchestrationStatus
        instance.status = status
        instance.output = complete_action.result.value if complete_action.result else None
        # NOTE: a protobuf singular message field is always truthy, so
        # ``if complete_action.failureDetails`` would set failure_details
        # even for successful completions. Use HasField for a correct
        # presence check so failure_details is None unless the
        # orchestration actually failed.
        instance.failure_details = (
            complete_action.failureDetails
            if complete_action.HasField("failureDetails")
            else None
        )
        instance.completed_at = datetime.now(UTC) if self._is_terminal_status(status) else None

        if status == pb.ORCHESTRATION_STATUS_CONTINUED_AS_NEW:
            # Handle continue-as-new
            new_input = complete_action.result.value if complete_action.result else None
            carryover_events = list(complete_action.carryoverEvents)

            # Update version if a new version was specified
            new_version = complete_action.newVersion.value \
                if complete_action.HasField("newVersion") else instance.version

            # Reset instance state
            instance.history.clear()
            instance.execution_identity = object()
            instance.input = new_input
            instance.version = new_version
            instance.output = None
            instance.failure_details = None
            instance.status = pb.ORCHESTRATION_STATUS_PENDING
            instance.completed_at = None

            # Save any events that arrived during the in-flight dispatch so
            # they can be appended AFTER the new execution started events.
            new_arrivals = list(instance.pending_events)
            instance.pending_events.clear()

            # Build the new pending events in the correct order:
            # OrchestratorStarted, ExecutionStarted, carryover, new arrivals
            now = datetime.now(UTC)
            execution_started = helpers.new_execution_started_event(
                instance.name, instance.instance_id, new_input,
                version=new_version,
            )
            orchestrator_started = helpers.new_orchestrator_started_event(now)
            instance.pending_events.append(orchestrator_started)
            instance.pending_events.append(execution_started)
            instance.pending_events.extend(carryover_events)
            instance.pending_events.extend(new_arrivals)

            self._enqueue_orchestration(instance.instance_id)
            self._try_grant_pending_locks()

    @staticmethod
    def _clone_history_event(event: pb.HistoryEvent) -> pb.HistoryEvent:
        cloned_event: pb.HistoryEvent = pb.HistoryEvent()
        cloned_event.CopyFrom(event)
        return cloned_event

    def _process_schedule_task_action(self, instance: OrchestrationInstance,
                                      action: pb.OrchestratorAction):
        """Processes a schedule task action."""
        schedule_task = action.scheduleTask
        task_id = action.id
        task_name = schedule_task.name
        input_value = schedule_task.input.value if schedule_task.input else None

        # Add TaskScheduled event to history
        event = helpers.new_task_scheduled_event(task_id, task_name, input_value)
        instance.history.append(event)

        # Mark instance as running
        if instance.status == pb.ORCHESTRATION_STATUS_PENDING:
            instance.status = pb.ORCHESTRATION_STATUS_RUNNING

        # Queue activity for execution
        task_version = schedule_task.version.value \
            if schedule_task.HasField("version") else None
        self._activity_queue.append(ActivityWorkItem(
            instance_id=instance.instance_id,
            name=task_name,
            task_id=task_id,
            input=input_value,
            completion_token=instance.completion_token,
            version=task_version,
        ))
        self._work_available.set()

    def _process_create_timer_action(self, instance: OrchestrationInstance,
                                     action: pb.OrchestratorAction):
        """Processes a create timer action."""
        create_timer = action.createTimer
        timer_id = action.id
        fire_at = create_timer.fireAt.ToDatetime(tzinfo=UTC)

        # Add TimerCreated event to history
        timer_created_event = helpers.new_timer_created_event(timer_id, fire_at)
        instance.history.append(timer_created_event)

        # Mark instance as running
        if instance.status == pb.ORCHESTRATION_STATUS_PENDING:
            instance.status = pb.ORCHESTRATION_STATUS_RUNNING

        # Schedule timer firing
        now = datetime.now(UTC)
        delay = max(0, (fire_at - now).total_seconds())

        def fire_timer() -> None:
            time.sleep(delay)
            with self._lock:
                current_instance = self._instances.get(instance.instance_id)
                if current_instance and not self._is_terminal_status(current_instance.status):
                    timer_fired_event = helpers.new_timer_fired_event(timer_id, fire_at)
                    current_instance.pending_events.append(timer_fired_event)
                    current_instance.last_updated_at = datetime.now(UTC)
                    self._enqueue_orchestration(instance.instance_id)

        timer_thread = threading.Thread(target=fire_timer, daemon=True)
        timer_thread.start()

    def _process_create_sub_orchestration_action(self, instance: OrchestrationInstance,
                                                 action: pb.OrchestratorAction):
        """Processes a create sub-orchestration action."""
        create_sub_orch = action.createSubOrchestration
        task_id = action.id
        name = create_sub_orch.name
        sub_instance_id = create_sub_orch.instanceId
        input_value = create_sub_orch.input.value if create_sub_orch.input else None
        version = create_sub_orch.version.value \
            if create_sub_orch.HasField("version") else None

        # Add SubOrchestrationInstanceCreated event to history
        event = helpers.new_sub_orchestration_created_event(
            task_id, name, sub_instance_id, input_value, version=version)
        instance.history.append(event)

        # Mark instance as running
        if instance.status == pb.ORCHESTRATION_STATUS_PENDING:
            instance.status = pb.ORCHESTRATION_STATUS_RUNNING

        # Create the sub-orchestration directly via internal state
        try:
            self._create_instance_internal(
                sub_instance_id, name, input_value, version=version)

            # Watch for sub-orchestration completion
            self._watch_sub_orchestration(instance.instance_id, sub_instance_id, task_id)
        except Exception as ex:
            # Sub-orchestration creation failed
            failure_event = helpers.new_sub_orchestration_failed_event(task_id, ex)
            instance.pending_events.append(failure_event)
            self._enqueue_orchestration(instance.instance_id)

    def _watch_sub_orchestration(self, parent_instance_id: str, sub_instance_id: str, task_id: int):
        """Watches a sub-orchestration for completion and delivers the result to the parent."""
        def watch() -> None:
            # Wait for sub-orchestration to complete
            sub_instance = self._wait_for_state(
                sub_instance_id,
                self._is_terminal_status_check,
                timeout=None  # No timeout
            )

            with self._lock:
                parent_instance = self._instances.get(parent_instance_id)

                if not sub_instance or not parent_instance:
                    return

                # If parent already terminated, don't deliver the completion event
                if self._is_terminal_status(parent_instance.status):
                    return

                # Deliver the sub-orchestration completion/failure event to parent
                if sub_instance.status == pb.ORCHESTRATION_STATUS_COMPLETED:
                    event = helpers.new_sub_orchestration_completed_event(task_id, sub_instance.output)
                else:
                    error_msg = (sub_instance.failure_details.errorMessage
                                 if sub_instance.failure_details else "Sub-orchestration failed")
                    event = helpers.new_sub_orchestration_failed_event(task_id, Exception(error_msg))

                parent_instance.pending_events.append(event)
                parent_instance.last_updated_at = datetime.now(UTC)
                self._enqueue_orchestration(parent_instance_id)

        watcher_thread = threading.Thread(target=watch, daemon=True)
        watcher_thread.start()

    def _process_send_event_action(
            self,
            source_instance: OrchestrationInstance,
            action: pb.OrchestratorAction):
        """Processes a send event action."""
        send_event = action.sendEvent
        target_instance_id = (
            send_event.instance.instanceId
            if send_event.HasField("instance")
            else None
        )
        event_name = send_event.name
        event_data = (
            send_event.data.value
            if send_event.HasField("data")
            else None
        )

        source_instance.history.append(helpers.new_event_sent_event(
            action.id,
            target_instance_id or "",
            event_data,
            name=event_name,
        ))

        if target_instance_id:
            try:
                self._raise_event_internal(target_instance_id, event_name, event_data)
            except ValueError:
                # Target instance may not exist - ignore
                pass

    def _process_send_entity_message_action(self, instance: OrchestrationInstance,
                                            action: pb.OrchestratorAction):
        """Processes a send entity message action from an orchestrator."""
        msg = action.sendEntityMessage
        action_id = action.id

        if msg.HasField("entityOperationSignaled"):
            signaled = msg.entityOperationSignaled
            target_id = signaled.targetInstanceId.value if signaled.targetInstanceId else None

            # Add confirmation event to orchestration history
            history_event = pb.HistoryEvent(
                eventId=action_id,
                timestamp=timestamp_pb2.Timestamp(),
                entityOperationSignaled=signaled,
            )
            instance.history.append(history_event)

            if target_id:
                operation_event = pb.HistoryEvent(
                    eventId=-1,
                    timestamp=timestamp_pb2.Timestamp(),
                    entityOperationSignaled=signaled,
                )
                scheduled_time = (
                    signaled.scheduledTime.ToDatetime(tzinfo=UTC)
                    if signaled.HasField("scheduledTime") else None
                )
                if scheduled_time is not None and scheduled_time > datetime.now(UTC):
                    self._schedule_delayed_entity_operation(target_id, operation_event, scheduled_time)
                else:
                    self._queue_entity_operation(target_id, operation_event)

        elif msg.HasField("entityOperationCalled"):
            called = msg.entityOperationCalled
            target_id = called.targetInstanceId.value if called.targetInstanceId else None

            # Add confirmation event to orchestration history
            history_event = pb.HistoryEvent(
                eventId=action_id,
                timestamp=timestamp_pb2.Timestamp(),
                entityOperationCalled=called,
            )
            instance.history.append(history_event)

            # Mark instance as running
            if instance.status == pb.ORCHESTRATION_STATUS_PENDING:
                instance.status = pb.ORCHESTRATION_STATUS_RUNNING

            if target_id:
                self._queue_entity_operation(target_id, pb.HistoryEvent(
                    eventId=-1,
                    timestamp=timestamp_pb2.Timestamp(),
                    entityOperationCalled=called,
                ))

        elif msg.HasField("entityLockRequested"):
            lock_req = msg.entityLockRequested
            parent_id = lock_req.parentInstanceId.value if lock_req.parentInstanceId else None

            # Add confirmation event to orchestration history
            history_event = pb.HistoryEvent(
                eventId=action_id,
                timestamp=timestamp_pb2.Timestamp(),
                entityLockRequested=lock_req,
            )
            instance.history.append(history_event)

            # Mark instance as running
            if instance.status == pb.ORCHESTRATION_STATUS_PENDING:
                instance.status = pb.ORCHESTRATION_STATUS_RUNNING

            if parent_id:
                pending = PendingLockRequest(
                    critical_section_id=lock_req.criticalSectionId,
                    parent_instance_id=parent_id,
                    parent_execution_identity=instance.execution_identity,
                    lock_set=list(dict.fromkeys(lock_req.lockSet)),
                )
                self._try_grant_lock(pending)

        elif msg.HasField("entityUnlockSent"):
            unlock = msg.entityUnlockSent
            target_id = unlock.targetInstanceId.value if unlock.targetInstanceId else None

            # Add confirmation event to orchestration history
            history_event = pb.HistoryEvent(
                eventId=action_id,
                timestamp=timestamp_pb2.Timestamp(),
                entityUnlockSent=unlock,
            )
            instance.history.append(history_event)

            def matches(lock: PendingLockRequest) -> bool:
                return (lock.parent_instance_id == unlock.parentInstanceId.value
                        and lock.critical_section_id == unlock.criticalSectionId)

            for pending in self._pending_lock_requests[:]:
                if pending.parent_execution_identity is instance.execution_identity and matches(pending):
                    self._pending_lock_requests.remove(pending)
                    self._remove_lock_markers(pending)

            entity = self._entities.get(target_id) if target_id else None
            if entity and entity.lock and matches(entity.lock):
                self._release_entity_lock(entity)

            self._try_grant_pending_locks()

    def _take_entity_operations(self, entity: EntityState) -> list[pb.HistoryEvent]:
        operations: list[pb.HistoryEvent] = []
        deferred: list[pb.HistoryEvent | PendingLockRequest] = []
        lock = entity.lock
        before_lock_request = True
        owner_is_active = lock is not None and self._active_orchestration(lock.parent_instance_id) is not None
        # Unlocked entities process only the prefix before the next request;
        # a current owner's calls can bypass both markers and deferred work.
        for item in entity.pending_work:
            if isinstance(item, PendingLockRequest):
                before_lock_request = False
                deferred.append(item)
            elif ((lock is None and before_lock_request)
                    or (owner_is_active and item.HasField("entityOperationCalled")
                        and item.entityOperationCalled.parentInstanceId.value == entity.locked_by)):
                operations.append(item)
            else:
                deferred.append(item)
        entity.pending_work = deferred
        return operations

    def _release_entity_lock(self, entity: EntityState):
        entity.lock = None
        if entity.pending_work:
            self._enqueue_entity(entity.instance_id)

    def _active_orchestration(self, instance_id: str) -> OrchestrationInstance | None:
        instance = self._instances.get(instance_id)
        if instance is not None and not self._is_terminal_status(instance.status):
            return instance
        return None

    def _can_grant_lock(self, pending: PendingLockRequest) -> bool:
        """Checks if all entities in the lock set are available for locking."""
        for entity_id in pending.lock_set:
            entity = self._entities[entity_id]
            if entity_id in self._entity_in_flight:
                return False
            if entity.lock is not None:
                # A re-request must be able to pass work already deferred by its own lock.
                if entity.locked_by != pending.parent_instance_id:
                    return False
            elif entity.pending_work[0] is not pending:
                return False
        return True

    def _grant_lock(self, pending: PendingLockRequest):
        """Grants a lock to entities and notifies the parent orchestration.

        Assumes lock availability has already been verified via _can_grant_lock.
        """
        for entity_id in pending.lock_set:
            entity = self._entities[entity_id]
            entity.pending_work.remove(pending)
            entity.lock = pending

        parent = self._instances.get(pending.parent_instance_id)
        if parent:
            grant_event = pb.HistoryEvent(
                eventId=-1,
                timestamp=timestamp_pb2.Timestamp(),
                entityLockGranted=pb.EntityLockGrantedEvent(
                    criticalSectionId=pending.critical_section_id,
                ),
            )
            parent.pending_events.append(grant_event)
            parent.last_updated_at = datetime.now(UTC)
            self._enqueue_orchestration(pending.parent_instance_id)

    def _remove_lock_markers(self, pending: PendingLockRequest):
        for entity_id in pending.lock_set:
            entity = self._entities[entity_id]
            entity.pending_work.remove(pending)
            if entity.pending_work:
                self._enqueue_entity(entity_id)

    def _try_grant_lock(self, pending: PendingLockRequest) -> bool:
        for entity_id in pending.lock_set:
            self._get_or_create_entity(entity_id).pending_work.append(pending)
        if not self._can_grant_lock(pending):
            self._pending_lock_requests.append(pending)
            return False
        self._grant_lock(pending)
        return True

    def _try_grant_pending_locks(self):
        """Attempts to grant any pending lock requests that can now be fulfilled."""
        still_pending: list[PendingLockRequest] = []
        for pending in self._pending_lock_requests:
            parent = self._active_orchestration(pending.parent_instance_id)
            if parent is None or parent.execution_identity is not pending.parent_execution_identity:
                self._remove_lock_markers(pending)
            elif self._can_grant_lock(pending):
                self._grant_lock(pending)
            else:
                still_pending.append(pending)
        self._pending_lock_requests = still_pending

    def _get_or_create_entity(self, entity_id: str) -> EntityState:
        entity = self._entities.get(entity_id)
        if not entity:
            entity = EntityState(
                instance_id=entity_id,
                completion_token=self._next_completion_token,
            )
            self._next_completion_token += 1
            self._entities[entity_id] = entity

        return entity

    def _queue_entity_operation(self, entity_id: str, event: pb.HistoryEvent):
        """Queues an operation event for an entity."""
        self._get_or_create_entity(entity_id).pending_work.append(event)
        self._enqueue_entity(entity_id)

    def _signal_entity_internal(self, entity_id: str, operation: str,
                                input_value: str | None = None,
                                scheduled_time: datetime | None = None):
        """Internal method to signal an entity (from entity side-effect actions).

        If ``scheduled_time`` is set and in the future, the operation is delayed
        until that time (mirroring delayed-signal delivery on a real backend).
        """
        event = pb.HistoryEvent(
            eventId=-1,
            timestamp=timestamp_pb2.Timestamp(),
            entityOperationSignaled=pb.EntityOperationSignaledEvent(
                requestId=uuid.uuid4().hex,
                operation=operation,
                input=wrappers_pb2.StringValue(value=input_value) if input_value else None,
                targetInstanceId=wrappers_pb2.StringValue(value=entity_id),
            )
        )
        if scheduled_time is not None and scheduled_time > datetime.now(UTC):
            self._schedule_delayed_entity_operation(entity_id, event, scheduled_time)
        else:
            self._queue_entity_operation(entity_id, event)

    def _schedule_delayed_entity_operation(self, entity_id: str, event: pb.HistoryEvent,
                                           fire_at: datetime):
        """Schedules an entity operation to be enqueued at a future time.

        Uses a background timer thread, mirroring the timer-firing mechanism used
        for orchestration timers, so that delayed entity signals are honored by the
        in-memory backend.
        """
        delay = max(0.0, (fire_at - datetime.now(UTC)).total_seconds())
        # Capture the lifecycle generation so a timer outliving a stop()/reset()
        # does not enqueue into a restarted or cleared backend.
        scheduled_generation = self._generation

        def fire() -> None:
            time.sleep(delay)
            with self._lock:
                if self._shutdown_event.is_set() or self._generation != scheduled_generation:
                    return
                self._queue_entity_operation(entity_id, event)

        timer_thread = threading.Thread(target=fire, daemon=True)
        timer_thread.start()

    def _prepare_rewind(self, instance: OrchestrationInstance,
                        reason: str | None = None):
        """Prepares an orchestration instance for rewind.

        Appends an ``ExecutionRewoundEvent`` to the pending events, resets
        the instance status to RUNNING, and re-enqueues it so the worker
        can replay it. The actual history rewriting is done by the SDK
        worker when it processes the rewind event.

        Args:
            instance: The orchestration instance to rewind.
            reason: Optional reason string for the rewind.

        Note:
            Must be called while holding ``self._lock``.
        """
        # Reset instance state so it can be re-processed.
        instance.status = pb.ORCHESTRATION_STATUS_RUNNING
        instance.output = None
        instance.failure_details = None
        instance.last_updated_at = datetime.now(UTC)

        # Clear any stale dispatched events.
        instance.dispatched_events.clear()

        # Add the ExecutionRewound event as a new pending event. Stamp it
        # with the current time (rather than the default epoch) so the
        # audit event carries a meaningful timestamp, consistent with
        # other backend-generated events.
        rewind_timestamp = timestamp_pb2.Timestamp()
        rewind_timestamp.FromDatetime(datetime.now(UTC))
        rewind_event = pb.HistoryEvent(
            eventId=-1,
            timestamp=rewind_timestamp,
            executionRewound=pb.ExecutionRewoundEvent(
                reason=wrappers_pb2.StringValue(value=reason) if reason else None,
            ),
        )
        instance.pending_events.append(rewind_event)

        # Refresh the completion token and enqueue.
        instance.completion_token = self._next_completion_token
        self._next_completion_token += 1
        self._orchestration_in_flight.discard(instance.instance_id)
        self._enqueue_orchestration(instance.instance_id)

    def _process_rewind_orchestration_action(
            self, instance: OrchestrationInstance,
            rewind_action: pb.RewindOrchestrationAction):
        """Processes a RewindOrchestrationAction returned by the SDK.

        The action contains a ``newHistory`` field with the rewritten
        history computed by the SDK (failed tasks and sub-orchestration
        failures removed).  The backend replaces the instance's history
        with this new history, recursively rewinds any failed
        sub-orchestrations, and re-enqueues the orchestration.
        """
        new_history = list(rewind_action.newHistory)

        # Replace history with the rewritten version.
        instance.history = new_history
        instance.status = pb.ORCHESTRATION_STATUS_RUNNING
        instance.output = None
        instance.failure_details = None
        instance.last_updated_at = datetime.now(UTC)

        # Identify sub-orchestrations that were created but did not
        # complete successfully — they need to be recursively rewound.
        completed_sub_orch_task_ids: set[int] = set()
        created_sub_orch_events: dict[int, pb.HistoryEvent] = {}
        for event in new_history:
            if event.HasField("subOrchestrationInstanceCreated"):
                created_sub_orch_events[event.eventId] = event
            elif event.HasField("subOrchestrationInstanceCompleted"):
                completed_sub_orch_task_ids.add(
                    event.subOrchestrationInstanceCompleted.taskScheduledId)

        # Extract the rewind reason from the last ExecutionRewound event.
        reason: str | None = None
        for event in reversed(new_history):
            if event.HasField("executionRewound"):
                if event.executionRewound.HasField("reason"):
                    reason = event.executionRewound.reason.value
                break

        # Recursively rewind failed sub-orchestrations.  If the sub was
        # purged (no longer in _instances), re-create it from the
        # subOrchestrationInstanceCreated event so it runs fresh.
        for task_id, event in created_sub_orch_events.items():
            if task_id not in completed_sub_orch_task_ids:
                sub_info = event.subOrchestrationInstanceCreated
                sub_instance_id = sub_info.instanceId
                sub_instance = self._instances.get(sub_instance_id)
                if sub_instance is None:
                    # Sub-orchestration was purged — re-create it.
                    sub_name = sub_info.name
                    sub_input = sub_info.input.value if sub_info.HasField("input") else None
                    sub_version = sub_info.version.value if sub_info.HasField("version") else None
                    self._create_instance_internal(
                        sub_instance_id, sub_name, sub_input, version=sub_version)
                elif sub_instance.status == pb.ORCHESTRATION_STATUS_FAILED:
                    self._prepare_rewind(sub_instance, reason)
                self._watch_sub_orchestration(
                    instance.instance_id, sub_instance_id, task_id)

        # Re-enqueue so the orchestration replays with the clean history.
        # The executionRewound event is already present in the clean
        # history (it was kept by the SDK's rewind rewrite), so it must
        # NOT be re-sent as a pending event — doing so would duplicate it
        # in the instance history once the dispatched events are
        # committed. A lone orchestratorStarted is enough to make the
        # instance dispatchable for the post-rewind replay; the worker
        # replays normally because executionCompleted is no longer in the
        # history.
        instance.pending_events.clear()
        instance.dispatched_events.clear()
        instance.pending_events.append(
            helpers.new_orchestrator_started_event(datetime.now(UTC)))
        instance.completion_token = self._next_completion_token
        self._next_completion_token += 1
        self._orchestration_in_flight.discard(instance.instance_id)
        self._enqueue_orchestration(instance.instance_id)

    def _enqueue_entity(self, entity_id: str):
        """Enqueues an entity for processing."""
        if entity_id not in self._entity_queue_set:
            self._entity_queue.append(entity_id)
            self._entity_queue_set.add(entity_id)
            self._work_available.set()


def create_test_backend(port: int = 50051, max_history_size: int = 10000) -> InMemoryOrchestrationBackend:
    """
    Factory function to create and start an in-memory backend for testing.

    Args:
        port: Port to listen on for gRPC connections (default 50051)
        max_history_size: Maximum number of history events per orchestration (default 10000)

    Returns:
        A started InMemoryOrchestrationBackend instance

    Example:
        ```python
        import pytest
        from durabletask.testing.in_memory_backend import create_test_backend
        from durabletask.client import TaskHubGrpcClient
        from durabletask.worker import TaskHubGrpcWorker

        @pytest.fixture
        def backend():
            backend = create_test_backend(port=50051)
            yield backend
            backend.stop()
            backend.reset()

        def test_orchestration(backend):
            # Create client connected to the test backend
            client = TaskHubGrpcClient(host_address="localhost:50051")

            # Create worker connected to the test backend
            worker = TaskHubGrpcWorker(host_address="localhost:50051")

            # Register orchestrators and activities
            @worker.orchestrator()
            def my_orchestrator(ctx):
                result = yield ctx.call_activity(my_activity, input="hello")
                return result

            @worker.activity()
            def my_activity(ctx, input: str):
                return f"processed: {input}"

            # Start the worker
            worker.start()

            try:
                # Schedule and wait for orchestration
                instance_id = client.schedule_new_orchestration(my_orchestrator, input=None)
                state = client.wait_for_orchestration_completion(instance_id, timeout=10)

                assert state.runtime_status == OrchestrationStatus.COMPLETED
                # Add more assertions...
            finally:
                worker.stop()
        ```
    """
    backend = InMemoryOrchestrationBackend(max_history_size=max_history_size, port=port)
    backend.start()
    return backend
