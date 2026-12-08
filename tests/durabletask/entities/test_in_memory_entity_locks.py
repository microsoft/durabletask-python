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


def _start(backend: InMemoryOrchestrationBackend, instance_id: str) -> pb.WorkItem:
    backend.StartInstance(pb.CreateInstanceRequest(instanceId=instance_id, name="test"), Mock())
    item = _dispatch(backend)
    assert item is not None and item.orchestratorRequest.instanceId == instance_id
    return item


def _respond(backend: InMemoryOrchestrationBackend, item: pb.WorkItem, *actions: pb.OrchestratorAction):
    backend.CompleteOrchestratorTask(pb.OrchestratorResponse(
        instanceId=item.orchestratorRequest.instanceId, completionToken=item.completionToken, actions=actions,
    ), Mock())


def _request_lock(backend: InMemoryOrchestrationBackend, instance_id: str):
    _respond(backend, _start(backend, instance_id), pb.OrchestratorAction(
        sendEntityMessage=pb.SendEntityMessageAction(entityLockRequested=pb.EntityLockRequestedEvent(
            criticalSectionId=f"{instance_id}-section",
            parentInstanceId=helpers.get_string_value(instance_id),
            lockSet=[ENTITY_ID],
        )),
    ))


def _receive_grant(backend: InMemoryOrchestrationBackend, instance_id: str) -> pb.WorkItem:
    item = _dispatch(backend)
    assert item is not None and item.orchestratorRequest.instanceId == instance_id
    assert any(event.entityLockGranted.criticalSectionId == f"{instance_id}-section"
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

    _respond(backend, owner, pb.OrchestratorAction(
        id=2,
        sendEntityMessage=pb.SendEntityMessageAction(entityUnlockSent=pb.EntityUnlockSentEvent(
            criticalSectionId="owner-section",
            parentInstanceId=helpers.get_string_value("owner"),
            targetInstanceId=helpers.get_string_value(ENTITY_ID),
        )),
    ))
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


def test_lock_grant_waits_for_in_flight_entity_batch(backend: InMemoryOrchestrationBackend):
    backend.SignalEntity(pb.SignalEntityRequest(instanceId=ENTITY_ID, name="already-running"), Mock())
    batch = _dispatch(backend)
    assert batch is not None and batch.entityRequestV2.instanceId == ENTITY_ID
    _request_lock(backend, "owner")
    assert _dispatch(backend) is None

    backend.CompleteEntityTask(pb.EntityBatchResult(completionToken=batch.completionToken), Mock())
    _receive_grant(backend, "owner")
