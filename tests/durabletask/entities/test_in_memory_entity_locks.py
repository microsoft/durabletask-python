# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

from unittest.mock import Mock

import grpc
import pytest

from durabletask.entities import EntityInstanceId
from durabletask.internal import helpers
from durabletask.internal import orchestrator_service_pb2 as pb
from durabletask.testing.in_memory_backend import InMemoryOrchestrationBackend


ENTITY = EntityInstanceId("counter", "test")
ENTITY_ID = str(ENTITY)


@pytest.fixture
def backend() -> InMemoryOrchestrationBackend:
    return InMemoryOrchestrationBackend()


def _dispatch(backend: InMemoryOrchestrationBackend) -> pb.WorkItem | None:
    context = Mock(spec=grpc.ServicerContext)
    context.is_active.side_effect = [True, False]
    return next(backend.GetWorkItems(pb.GetWorkItemsRequest(), context), None)


def _start(backend: InMemoryOrchestrationBackend, instance_id: str, *, replace: bool = False) -> pb.WorkItem:
    backend.StartInstance(pb.CreateInstanceRequest(
        instanceId=instance_id, name="test",
        orchestrationIdReusePolicy=pb.OrchestrationIdReusePolicy(
            replaceableStatus=[pb.ORCHESTRATION_STATUS_TERMINATED],
        ) if replace else None,
    ), Mock())
    item = _dispatch(backend)
    assert item is not None and item.orchestratorRequest.instanceId == instance_id
    return item


def _respond(backend: InMemoryOrchestrationBackend, item: pb.WorkItem, *actions: pb.OrchestratorAction):
    backend.CompleteOrchestratorTask(pb.OrchestratorResponse(
        instanceId=item.orchestratorRequest.instanceId, completionToken=item.completionToken, actions=actions,
    ), Mock())


def _lock_action(instance_id: str, action_id: int = 0, *, section: str | None = None,
                 lock_set: tuple[str, ...] = (ENTITY_ID,)) -> pb.OrchestratorAction:
    return pb.OrchestratorAction(
        id=action_id,
        sendEntityMessage=pb.SendEntityMessageAction(entityLockRequested=pb.EntityLockRequestedEvent(
            criticalSectionId=section or f"{instance_id}-section",
            parentInstanceId=helpers.get_string_value(instance_id),
            lockSet=lock_set,
        )),
    )


def _unlock_action(instance_id: str, action_id: int, *, section: str | None = None) -> pb.OrchestratorAction:
    return pb.OrchestratorAction(
        id=action_id,
        sendEntityMessage=pb.SendEntityMessageAction(entityUnlockSent=pb.EntityUnlockSentEvent(
            criticalSectionId=section or f"{instance_id}-section",
            parentInstanceId=helpers.get_string_value(instance_id),
            targetInstanceId=helpers.get_string_value(ENTITY_ID),
        )),
    )


def _request_lock(backend: InMemoryOrchestrationBackend, instance_id: str):
    _respond(backend, _start(backend, instance_id), _lock_action(instance_id))


def _receive_grant(backend: InMemoryOrchestrationBackend, instance_id: str, *, section: str | None = None) -> pb.WorkItem:
    item = _dispatch(backend)
    assert item is not None and item.orchestratorRequest.instanceId == instance_id
    assert any(event.entityLockGranted.criticalSectionId == (section or f"{instance_id}-section")
               for event in item.orchestratorRequest.newEvents)
    return item


def test_locked_entity_dispatches_only_owner_calls_until_unlock(backend: InMemoryOrchestrationBackend):
    _request_lock(backend, "owner")
    owner = _receive_grant(backend, "owner")
    backend.SignalEntity(pb.SignalEntityRequest(instanceId=ENTITY_ID, name="first"), Mock())
    _respond(backend, _start(backend, "other"),
             helpers.new_call_entity_action(0, "other", ENTITY, "second", None, "other-call"))
    backend.SignalEntity(pb.SignalEntityRequest(instanceId=ENTITY_ID, name="third"), Mock())
    assert _dispatch(backend) is None

    _respond(backend, owner, helpers.new_call_entity_action(1, "owner", ENTITY, "inside", None, "owner-call"))
    batch = _dispatch(backend)
    assert batch is not None
    operations = batch.entityRequestV2.operationRequests
    assert [op.entityOperationCalled.requestId for op in operations] == ["owner-call"]
    _, operation_infos = helpers.convert_to_entity_batch_request(batch.entityRequestV2)
    backend.CompleteEntityTask(pb.EntityBatchResult(
        completionToken=batch.completionToken, operationInfos=operation_infos,
        results=[pb.OperationResult(success=pb.OperationResultSuccess())],
    ), Mock())
    owner = _dispatch(backend)
    assert owner is not None and owner.orchestratorRequest.instanceId == "owner"
    assert _dispatch(backend) is None

    _respond(backend, owner, _unlock_action("owner", 2))
    batch = _dispatch(backend)
    assert batch is not None
    assert [op.entityOperationSignaled.operation or op.entityOperationCalled.operation
            for op in batch.entityRequestV2.operationRequests] == ["first", "second", "third"]


@pytest.mark.parametrize("waiting_lock", [False, True])
def test_cleanup_preserves_live_locks_and_unblocks_work_after_orphan_cleanup(
        backend: InMemoryOrchestrationBackend, waiting_lock: bool):
    _request_lock(backend, "owner")
    owner = _receive_grant(backend, "owner")
    cleanup = pb.CleanEntityStorageRequest(removeEmptyEntities=True, releaseOrphanedLocks=True)
    assert backend.CleanEntityStorage(cleanup, Mock()) == pb.CleanEntityStorageResponse()
    assert backend.GetEntity(pb.GetEntityRequest(instanceId=ENTITY_ID), Mock()).entity.lockedBy.value == "owner"

    if waiting_lock:
        _request_lock(backend, "next-owner")
    backend.SignalEntity(pb.SignalEntityRequest(instanceId=ENTITY_ID, name="deferred"), Mock())
    assert _dispatch(backend) is None
    _respond(backend, owner, pb.OrchestratorAction(
        id=1, completeOrchestration=pb.CompleteOrchestrationAction(
            orchestrationStatus=pb.ORCHESTRATION_STATUS_TERMINATED,
        ),
    ))
    assert backend.CleanEntityStorage(cleanup, Mock()).orphanedLocksReleased == 1
    if waiting_lock:
        _receive_grant(backend, "next-owner")
        assert _dispatch(backend) is None
    else:
        batch = _dispatch(backend)
        assert batch is not None
        assert [op.entityOperationSignaled.operation
                for op in batch.entityRequestV2.operationRequests] == ["deferred"]


@pytest.mark.parametrize("abandon", [False, True])
def test_lock_grant_waits_for_in_flight_entity_batch(backend: InMemoryOrchestrationBackend, abandon: bool):
    backend.SignalEntity(pb.SignalEntityRequest(instanceId=ENTITY_ID, name="already-running"), Mock())
    batch = _dispatch(backend)
    assert batch is not None and batch.entityRequestV2.instanceId == ENTITY_ID
    _request_lock(backend, "owner")
    assert _dispatch(backend) is None

    if abandon:
        backend.AbandonTaskEntityWorkItem(pb.AbandonEntityTaskRequest(completionToken=batch.completionToken), Mock())
        batch = _dispatch(backend)
        assert batch is not None
        assert [op.entityOperationSignaled.operation
                for op in batch.entityRequestV2.operationRequests] == ["already-running"]
        assert _dispatch(backend) is None

    backend.CompleteEntityTask(pb.EntityBatchResult(completionToken=batch.completionToken), Mock())
    _receive_grant(backend, "owner")


def test_entity_lock_preserves_its_position_between_signals(backend: InMemoryOrchestrationBackend):
    owner = _start(backend, "owner")
    _respond(backend, owner, helpers.new_signal_entity_action(0, ENTITY, "set", "1", "before"), _lock_action("owner", 1))
    backend.SignalEntity(pb.SignalEntityRequest(instanceId=ENTITY_ID, name="later"), Mock())
    batch = _dispatch(backend)
    assert batch is not None
    assert [op.entityOperationSignaled.operation for op in batch.entityRequestV2.operationRequests] == ["set"]
    assert _dispatch(backend) is None
    backend.CompleteEntityTask(pb.EntityBatchResult(
        completionToken=batch.completionToken, entityState=helpers.get_string_value("1"),
    ), Mock())

    owner = _receive_grant(backend, "owner")
    _respond(backend, owner, helpers.new_call_entity_action(2, "owner", ENTITY, "get", None, "read"))
    batch = _dispatch(backend)
    assert batch is not None and batch.entityRequestV2.entityState.value == "1"
    assert [op.entityOperationCalled.operation for op in batch.entityRequestV2.operationRequests] == ["get"]


def test_unlock_before_grant_does_not_cancel_pending_request(backend: InMemoryOrchestrationBackend):
    backend.SignalEntity(pb.SignalEntityRequest(instanceId=ENTITY_ID, name="in-flight"), Mock())
    batch = _dispatch(backend)
    assert batch is not None and batch.entityRequestV2.instanceId == ENTITY_ID
    _request_lock(backend, "owner")
    backend.RaiseEvent(pb.RaiseEventRequest(instanceId="owner", name="continue"), Mock())
    owner = _dispatch(backend)
    assert owner is not None and owner.orchestratorRequest.instanceId == "owner"
    _respond(backend, owner, _unlock_action("owner", 1), pb.OrchestratorAction(
        id=2, completeOrchestration=pb.CompleteOrchestrationAction(
            orchestrationStatus=pb.ORCHESTRATION_STATUS_CONTINUED_AS_NEW,
        ),
    ))
    backend.CompleteEntityTask(pb.EntityBatchResult(completionToken=batch.completionToken), Mock())

    owner = _receive_grant(backend, "owner")
    _respond(backend, owner, _lock_action("owner", section="replacement"))
    _receive_grant(backend, "owner", section="replacement")


def test_pending_lock_request_can_be_granted_to_replacement(backend: InMemoryOrchestrationBackend):
    backend.SignalEntity(pb.SignalEntityRequest(instanceId=ENTITY_ID, name="in-flight"), Mock())
    batch = _dispatch(backend)
    assert batch is not None and batch.entityRequestV2.instanceId == ENTITY_ID
    _request_lock(backend, "owner")
    backend.RaiseEvent(pb.RaiseEventRequest(instanceId="owner", name="stop"), Mock())
    owner = _dispatch(backend)
    assert owner is not None and owner.orchestratorRequest.instanceId == "owner"
    _respond(backend, owner, pb.OrchestratorAction(
        id=1, completeOrchestration=pb.CompleteOrchestrationAction(
            orchestrationStatus=pb.ORCHESTRATION_STATUS_TERMINATED,
        ),
    ))

    backend.SignalEntity(pb.SignalEntityRequest(instanceId=ENTITY_ID, name="first-deferred"), Mock())
    _respond(backend, _start(backend, "owner", replace=True),
             helpers.new_call_entity_action(0, "owner", ENTITY, "increment", None, "first"),
             helpers.new_signal_entity_action(1, ENTITY, "second-deferred", None, "signal"),
             helpers.new_call_entity_action(2, "owner", ENTITY, "increment", None, "second"))
    backend.CompleteEntityTask(pb.EntityBatchResult(completionToken=batch.completionToken), Mock())
    owner = _receive_grant(backend, "owner")
    batch = _dispatch(backend)
    assert batch is not None
    assert [op.entityOperationCalled.requestId for op in batch.entityRequestV2.operationRequests] == ["first", "second"]
    _respond(backend, owner, _unlock_action("owner", 3))
    backend.CompleteEntityTask(pb.EntityBatchResult(completionToken=batch.completionToken), Mock())
    batch = _dispatch(backend)
    assert batch is not None
    assert [op.entityOperationSignaled.operation
            for op in batch.entityRequestV2.operationRequests] == ["first-deferred", "second-deferred"]


@pytest.mark.parametrize("state", [None, "42"])
def test_entity_backlog_counts_waiting_lock_requests(backend: InMemoryOrchestrationBackend, state: str | None):
    if state is not None:
        backend.SignalEntity(pb.SignalEntityRequest(instanceId=ENTITY_ID, name="set"), Mock())
        batch = _dispatch(backend)
        assert batch is not None
        backend.CompleteEntityTask(pb.EntityBatchResult(
            completionToken=batch.completionToken, entityState=helpers.get_string_value(state),
        ), Mock())

    _request_lock(backend, "owner")
    owner = _receive_grant(backend, "owner")
    _request_lock(backend, "waiter")

    lookup = pb.GetEntityRequest(instanceId=ENTITY_ID)
    listing = pb.QueryEntitiesRequest(query=pb.EntityQuery(includeTransient=True))
    assert backend.GetEntity(lookup, Mock()).entity.backlogQueueSize == 1
    assert [entity.backlogQueueSize for entity in backend.QueryEntities(listing, Mock()).entities] == [1]
    default_listing = pb.QueryEntitiesRequest(query=pb.EntityQuery(includeState=True))
    entities = backend.QueryEntities(default_listing, Mock()).entities
    assert [(entity.serializedState.value, entity.backlogQueueSize) for entity in entities] == (
        [(state, 1)] if state is not None else []
    )

    _respond(backend, owner, _unlock_action("owner", 1))
    _receive_grant(backend, "waiter")
    assert backend.GetEntity(lookup, Mock()).entity.backlogQueueSize == 0
    assert [entity.backlogQueueSize for entity in backend.QueryEntities(listing, Mock()).entities] == [0]


def test_multi_entity_request_waits_at_first_blocked_entity(backend: InMemoryOrchestrationBackend):
    other_entity = str(EntityInstanceId("counter", "test-b"))
    _request_lock(backend, "owner")
    owner = _receive_grant(backend, "owner")
    _respond(backend, _start(backend, "waiter"), _lock_action("waiter", lock_set=(ENTITY_ID, other_entity)))

    backend.SignalEntity(pb.SignalEntityRequest(instanceId=other_entity, name="run"), Mock())
    batch = _dispatch(backend)
    assert batch is not None and batch.entityRequestV2.instanceId == other_entity
    _respond(backend, owner, _unlock_action("owner", 1))
    assert backend.GetEntity(pb.GetEntityRequest(instanceId=ENTITY_ID), Mock()).entity.lockedBy.value == "waiter"
    assert _dispatch(backend) is None

    backend.CompleteEntityTask(pb.EntityBatchResult(completionToken=batch.completionToken), Mock())
    _receive_grant(backend, "waiter")


def test_accepted_owner_call_dispatches_after_owner_completes(backend: InMemoryOrchestrationBackend):
    _request_lock(backend, "owner")
    owner = _receive_grant(backend, "owner")
    backend.SignalEntity(pb.SignalEntityRequest(instanceId=ENTITY_ID, name="deferred"), Mock())
    _respond(backend, owner,
             helpers.new_call_entity_action(1, "owner", ENTITY, "increment", None, "owner-call"),
             pb.OrchestratorAction(id=2, completeOrchestration=pb.CompleteOrchestrationAction(
                 orchestrationStatus=pb.ORCHESTRATION_STATUS_COMPLETED,
             )))

    batch = _dispatch(backend)
    assert batch is not None
    assert [op.entityOperationCalled.requestId for op in batch.entityRequestV2.operationRequests] == ["owner-call"]
    _, operation_infos = helpers.convert_to_entity_batch_request(batch.entityRequestV2)
    backend.CompleteEntityTask(pb.EntityBatchResult(
        completionToken=batch.completionToken, operationInfos=operation_infos,
        results=[pb.OperationResult(success=pb.OperationResultSuccess())],
    ), Mock())
    assert _dispatch(backend) is None


def test_deferred_signals_do_not_wake_entity_worker(backend: InMemoryOrchestrationBackend, monkeypatch: pytest.MonkeyPatch):
    _request_lock(backend, "owner")
    owner = _receive_grant(backend, "owner")
    enqueue = Mock(wraps=backend._enqueue_entity)  # pyright: ignore[reportPrivateUsage]
    monkeypatch.setattr(backend, "_enqueue_entity", enqueue)
    for _ in range(10):
        backend.SignalEntity(pb.SignalEntityRequest(instanceId=ENTITY_ID, name="deferred"), Mock())
    enqueue.assert_not_called()

    _respond(backend, owner, helpers.new_call_entity_action(1, "owner", ENTITY, "get", None, "owner-call"))
    enqueue.assert_called_once_with(ENTITY_ID)
    batch = _dispatch(backend)
    assert batch is not None
    assert [op.entityOperationCalled.requestId for op in batch.entityRequestV2.operationRequests] == ["owner-call"]
    assert backend.GetEntity(pb.GetEntityRequest(instanceId=ENTITY_ID), Mock()).entity.backlogQueueSize == 10


def test_replacement_reacquires_instance_lock_without_releasing_deferred_work(backend: InMemoryOrchestrationBackend):
    _request_lock(backend, "owner")
    owner = _receive_grant(backend, "owner")
    _respond(backend, owner, pb.OrchestratorAction(
        id=1, completeOrchestration=pb.CompleteOrchestrationAction(
            orchestrationStatus=pb.ORCHESTRATION_STATUS_TERMINATED,
        ),
    ))
    replacement = _start(backend, "owner", replace=True)
    result = backend.CleanEntityStorage(pb.CleanEntityStorageRequest(releaseOrphanedLocks=True), Mock())
    assert result.orphanedLocksReleased == 0
    assert backend.GetEntity(pb.GetEntityRequest(instanceId=ENTITY_ID), Mock()).entity.lockedBy.value == "owner"

    backend.SignalEntity(pb.SignalEntityRequest(instanceId=ENTITY_ID, name="deferred"), Mock())
    _request_lock(backend, "other")
    assert _dispatch(backend) is None

    _respond(backend, replacement, _lock_action("owner", section="replacement"))
    replacement = _receive_grant(backend, "owner", section="replacement")
    # A late unlock from the old section still matches the owning instance ID.
    _respond(backend, replacement, _unlock_action("owner", 1))
    batch = _dispatch(backend)
    assert batch is not None
    assert [op.entityOperationSignaled.operation for op in batch.entityRequestV2.operationRequests] == ["deferred"]
    backend.CompleteEntityTask(pb.EntityBatchResult(completionToken=batch.completionToken), Mock())
    _receive_grant(backend, "other")
