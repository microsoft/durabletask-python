# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

from unittest.mock import AsyncMock, Mock, patch
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from typing import Any

import grpc
import pytest
from google.protobuf import empty_pb2

from durabletask import task
from durabletask.client import OrchestrationIdReusePolicy, OrchestrationStatus
from durabletask.internal import helpers
from durabletask.internal import orchestrator_service_pb2 as pb
from durabletask.internal import orchestrator_service_pb2_grpc as stubs
from durabletask.azuremanaged.client import (
    AsyncDurableTaskSchedulerClient,
    DurableTaskSchedulerClient,
)
from durabletask.azuremanaged.worker import DurableTaskSchedulerWorker
from durabletask.grpc_options import (
    GrpcClientResiliencyOptions,
    GrpcWorkerResiliencyOptions,
)


@pytest.mark.asyncio
@pytest.mark.parametrize("use_async", [False, True])
async def test_dts_client_accepts_public_reuse_policy(use_async):
    stub = Mock()
    response = pb.CreateInstanceResponse(instanceId="instance")
    stub.StartInstance = AsyncMock(return_value=response) if use_async else Mock(return_value=response)
    policy = OrchestrationIdReusePolicy(dedupe_statuses=[OrchestrationStatus.RUNNING])
    kwargs = dict(host_address="localhost:4001", taskhub="hub",
                  token_credential=None, channel=Mock())

    with patch("durabletask.client.stubs.TaskHubSidecarServiceStub", return_value=stub):
        if use_async:
            async with AsyncDurableTaskSchedulerClient(**kwargs) as client:
                assert await client.schedule_new_orchestration(
                    "orchestrator", instance_id="instance", reuse_id_policy=policy) == "instance"
        else:
            with DurableTaskSchedulerClient(**kwargs) as client:
                assert client.schedule_new_orchestration(
                    "orchestrator", instance_id="instance", reuse_id_policy=policy) == "instance"

    request = stub.StartInstance.call_args.args[0]
    assert request.HasField("orchestrationIdReusePolicy")
    assert list(request.orchestrationIdReusePolicy.replaceableStatus) == [
        pb.ORCHESTRATION_STATUS_COMPLETED, pb.ORCHESTRATION_STATUS_FAILED,
        pb.ORCHESTRATION_STATUS_CANCELED, pb.ORCHESTRATION_STATUS_TERMINATED,
        pb.ORCHESTRATION_STATUS_PENDING, pb.ORCHESTRATION_STATUS_SUSPENDED,
    ]


def test_dts_client_passes_resiliency_options_to_base_client():
    resiliency = GrpcClientResiliencyOptions()
    with patch("durabletask.azuremanaged.client.TaskHubGrpcClient.__init__", return_value=None) as mock_init:
        DurableTaskSchedulerClient(
            host_address="localhost:4001",
            taskhub="hub",
            token_credential=None,
            resiliency_options=resiliency,
        )
    assert mock_init.call_args.kwargs["resiliency_options"] is resiliency


def test_dts_worker_passes_resiliency_options_to_base_worker():
    resiliency = GrpcWorkerResiliencyOptions()
    with patch("durabletask.azuremanaged.worker.TaskHubGrpcWorker.__init__", return_value=None) as mock_init:
        DurableTaskSchedulerWorker(
            host_address="localhost:4001",
            taskhub="hub",
            token_credential=None,
            resiliency_options=resiliency,
        )
    assert mock_init.call_args.kwargs["resiliency_options"] is resiliency


@pytest.mark.parametrize(("operation", "status", "rejections"), [
    ("complete", grpc.StatusCode.UNAVAILABLE, 1),
    ("complete", grpc.StatusCode.RESOURCE_EXHAUSTED, 3),
    ("abandon", grpc.StatusCode.UNAVAILABLE, 3),
    ("abandon", grpc.StatusCode.OK, 3),
    ("abandon", grpc.StatusCode.NOT_FOUND, 1),
    ("complete", grpc.StatusCode.NOT_FOUND, 1),
])
def test_dts_recovers_activity_on_live_stream(monkeypatch, operation, status, rejections):
    retry_on_same_stream = Event()
    completed = Event()
    streams = []
    tokens = []
    effects = []
    completions = []
    abandonments = []

    def delivery():
        tokens.append(f"delivery-{len(tokens) + 1}")
        return pb.WorkItem(completionToken=tokens[-1], activityRequest=pb.ActivityRequest(
            name="work", orchestrationInstance=pb.OrchestrationInstance(instanceId="instance")))

    class Sidecar(stubs.TaskHubSidecarServiceServicer):
        def Hello(self, request, context):
            return empty_pb2.Empty()

        def GetWorkItems(self, request, context):
            closed = Event()
            context.add_callback(closed.set)
            # A rejected settlement, including a hub-level NOT_FOUND, hasn't
            # released this delivery. Only disconnect or accepted abandon does.
            if streams and not streams[-1].wait(3):
                context.abort(grpc.StatusCode.FAILED_PRECONDITION, "previous stream still owns delivery")
            streams.append(closed)
            yield delivery()
            while not closed.wait(0.01):
                yield pb.WorkItem(healthPing=pb.HealthPing())
                if retry_on_same_stream.is_set():
                    retry_on_same_stream.clear()
                    yield delivery()

        def CompleteActivityTask(self, request, context):
            completions.append(request)
            if len(request.result.value) > 64:
                context.abort(status, "completion not accepted")
            completed.set()
            return empty_pb2.Empty()

        def AbandonTaskActivityWorkItem(self, request, context):
            abandonments.append(request.completionToken)
            if status != grpc.StatusCode.OK:
                context.abort(status, "abandonment not accepted")
            retry_on_same_stream.set()
            return empty_pb2.Empty()

    def work(ctx, _):
        effects.append(ctx.orchestration_id)
        # Simulate correcting the result after observing repeated redelivery.
        return "x" * 100 if len(effects) <= rejections else "done"

    def fail_upload_of_large_result(response, *args, **kwargs):
        if len(response.result.value) > 64:
            raise OSError("upload unavailable")

    with ThreadPoolExecutor(max_workers=4) as pool:
        server = grpc.server(pool)
        stubs.add_TaskHubSidecarServiceServicer_to_server(Sidecar(), server)
        port = server.add_insecure_port("localhost:0")
        server.start()
        try:
            with DurableTaskSchedulerWorker(
                host_address=f"localhost:{port}", taskhub="hub", token_credential=None, secure_channel=False,
                payload_store=Mock() if operation == "abandon" else None,
                resiliency_options=GrpcWorkerResiliencyOptions(
                    silent_disconnect_timeout_seconds=0, reconnect_backoff_base_seconds=0.01),
            ) as worker:
                worker.add_activity(work)
                if operation == "abandon":
                    monkeypatch.setattr("durabletask.worker.payload_helpers.externalize_payloads", fail_upload_of_large_result)
                worker.start()
                assert completed.wait(5), "worker left an unsettled activity on a live stream"
        finally:
            server.stop(0).wait()

    assert effects == ["instance"] * (rejections + 1)
    assert len(streams) == (1 if status == grpc.StatusCode.OK else rejections + 1)
    assert [r.completionToken for r in completions] == (tokens if operation == "complete" else tokens[-1:])
    assert completions[-1].result.value == '"done"'
    assert abandonments == (tokens[:-1] if operation == "abandon" else [])


def test_dts_worker_completes_unexpected_teardown_failure():
    class TeardownExit(BaseException):
        pass

    def orchestrator(ctx: task.OrchestrationContext, _: Any):
        try:
            yield ctx.call_activity("work")
        finally:
            raise TeardownExit("deterministic teardown failure")

    with DurableTaskSchedulerWorker(
            host_address="localhost:4001", taskhub="hub", token_credential=None) as worker:
        name = worker.add_orchestrator(orchestrator)
        request = pb.OrchestratorRequest(instanceId="instance", newEvents=[
            helpers.new_orchestrator_started_event(),
            helpers.new_execution_started_event(name, "instance"),
        ])
        stub = Mock()
        worker._execute_orchestrator(request, stub, "original-token")

    stub.CompleteOrchestratorTask.assert_called_once()
    stub.AbandonTaskOrchestratorWorkItem.assert_not_called()
    response = stub.CompleteOrchestratorTask.call_args.args[0]
    assert response.completionToken == "original-token"
    assert response.actions[0].completeOrchestration.orchestrationStatus == pb.ORCHESTRATION_STATUS_FAILED
    assert response.actions[0].completeOrchestration.failureDetails.errorMessage == "deterministic teardown failure"


def test_dts_worker_preserves_grouped_failure_diagnostics():
    def orchestrator(ctx: task.OrchestrationContext, _: Any):
        error = ValueError("nested failure")
        error.add_note("nested note")
        raise ExceptionGroup("activity group", [error, RuntimeError("other failure")])

    with DurableTaskSchedulerWorker(
            host_address="localhost:4001", taskhub="hub", token_credential=None) as worker:
        name = worker.add_orchestrator(orchestrator)
        request = pb.OrchestratorRequest(instanceId="instance", newEvents=[
            helpers.new_orchestrator_started_event(),
            helpers.new_execution_started_event(name, "instance"),
        ])
        stub = Mock()
        worker._execute_orchestrator(request, stub, "original-token")

    stub.CompleteOrchestratorTask.assert_called_once()
    stub.AbandonTaskOrchestratorWorkItem.assert_not_called()
    completion = stub.CompleteOrchestratorTask.call_args.args[0].actions[0].completeOrchestration
    assert completion.orchestrationStatus == pb.ORCHESTRATION_STATUS_FAILED
    assert completion.failureDetails.errorType == "builtins.ExceptionGroup"
    assert "ValueError: nested failure" in completion.failureDetails.stackTrace.value
    assert "RuntimeError: other failure" in completion.failureDetails.stackTrace.value
    assert "nested note" in completion.failureDetails.stackTrace.value


def test_dts_worker_passes_exception_properties_provider_to_base_worker():
    class PropertiesProvider:
        def get_exception_properties(self, exception: Exception) -> Mapping[str, Any] | None:
            return None

    provider = PropertiesProvider()
    with patch("durabletask.azuremanaged.worker.TaskHubGrpcWorker.__init__", return_value=None) as mock_init:
        DurableTaskSchedulerWorker(
            host_address="localhost:4001",
            taskhub="hub",
            token_credential=None,
            exception_properties_provider=provider,
        )
    assert mock_init.call_args.kwargs["exception_properties_provider"] is provider


def test_async_dts_client_passes_resiliency_options_to_base_client():
    resiliency = GrpcClientResiliencyOptions()
    with patch(
            "durabletask.azuremanaged.client.AsyncTaskHubGrpcClient.__init__",
            return_value=None,
    ) as mock_init:
        AsyncDurableTaskSchedulerClient(
            host_address="localhost:4001",
            taskhub="hub",
            token_credential=None,
            resiliency_options=resiliency,
        )
    assert mock_init.call_args.kwargs["resiliency_options"] is resiliency


@pytest.mark.parametrize("version", ["v1", "v2"])
@pytest.mark.parametrize("container", ["durabletask-payloads", "other-container"])
@pytest.mark.parametrize("account_wide", [False, True])
def test_dts_worker_resolves_blob_payloads_within_scope(version, container, account_wide):
    pytest.importorskip("azure.storage.blob")
    from durabletask.extensions.azure_blob_payloads import BlobPayloadStore, BlobPayloadStoreOptions

    reference = (f"blob:v1:{container}:blob" if version == "v1"
                 else f"blob:v2:https://example.blob.core.windows.net/{container}/blob")
    stream = Mock()
    stream.readall.return_value = b'"resolved payload"'
    seen = []

    def echo(ctx, value):
        seen.append(value)
        return value

    with BlobPayloadStore(BlobPayloadStoreOptions(
            account_url="https://example.blob.core.windows.net", enable_compression=False,
            allow_all_containers_in_configured_account=account_wide)) as store:
        with DurableTaskSchedulerWorker(
                host_address="localhost:4001", taskhub="hub",
                token_credential=None, payload_store=store) as worker:
            name = worker.add_orchestrator(echo)
            request = pb.OrchestratorRequest(instanceId="instance", newEvents=[
                helpers.new_orchestrator_started_event(),
                helpers.new_execution_started_event(name, "instance", reference),
            ])
            stub = Mock()
            with patch("azure.storage.blob.BlobClient.download_blob", return_value=stream) as download:
                worker._execute_orchestrator(request, stub, "token")

    if container == "durabletask-payloads" or account_wide:
        download.assert_called_once_with(decompress=False)
        assert seen == ["resolved payload"]
        stub.AbandonTaskOrchestratorWorkItem.assert_not_called()
        response = stub.CompleteOrchestratorTask.call_args.args[0]
        assert response.actions[0].completeOrchestration.result.value == '"resolved payload"'
    else:
        download.assert_not_called()
        assert not seen
        stub.CompleteOrchestratorTask.assert_not_called()
        stub.AbandonTaskOrchestratorWorkItem.assert_called_once()


@pytest.mark.parametrize("instance_id", [".", "folder/../child"])
def test_dts_worker_completes_invalid_blob_upload_path(instance_id):
    pytest.importorskip("azure.storage.blob")
    from durabletask.extensions.azure_blob_payloads import BlobPayloadStore, BlobPayloadStoreOptions

    seen = []

    def echo(ctx, value):
        seen.append(value)
        return "x" * 1024

    with BlobPayloadStore(BlobPayloadStoreOptions(
            account_url="https://example.blob.core.windows.net", threshold_bytes=100)) as store:
        with DurableTaskSchedulerWorker(
                host_address="localhost:4001", taskhub="hub",
                token_credential=None, payload_store=store) as worker:
            name = worker.add_orchestrator(echo)
            request = pb.OrchestratorRequest(instanceId=instance_id, newEvents=[
                helpers.new_orchestrator_started_event(),
                helpers.new_execution_started_event(name, instance_id, '"small"'),
            ])
            stub = Mock()
            with patch("azure.core.pipeline.transport.RequestsTransport.send") as send:
                worker._execute_orchestrator(request, stub, "token")

    assert seen == ["small"]
    send.assert_not_called()
    stub.AbandonTaskOrchestratorWorkItem.assert_not_called()
    stub.CompleteOrchestratorTask.assert_called_once()
    response = stub.CompleteOrchestratorTask.call_args.args[0]
    assert response.completionToken == "token"
    completion = response.actions[-1].completeOrchestration
    assert completion.orchestrationStatus == pb.ORCHESTRATION_STATUS_FAILED
    assert not completion.HasField("result")
    assert completion.failureDetails.isNonRetriable
    assert completion.failureDetails.errorType == "durabletask.internal.exceptions.PayloadValidationError"
