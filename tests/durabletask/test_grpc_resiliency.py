# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

import asyncio
import gc
import weakref
from contextvars import ContextVar
from unittest.mock import MagicMock, Mock

import grpc
import pytest

from durabletask.client import AsyncTaskHubGrpcClient
from durabletask.grpc_options import (
    GrpcClientResiliencyOptions,
    GrpcWorkerResiliencyOptions,
)
from durabletask.internal import orchestrator_service_pb2 as pb
from durabletask.internal import orchestrator_service_pb2_grpc as stubs
from durabletask.internal.grpc_resiliency import (
    ClientResiliencyInterceptor,
    FailureTracker,
    get_full_jitter_delay_seconds,
    is_client_transport_failure,
    is_worker_transport_failure,
)


def test_worker_resiliency_defaults_are_enabled():
    options = GrpcWorkerResiliencyOptions()

    assert options.hello_timeout_seconds == 30.0
    assert options.silent_disconnect_timeout_seconds == 120.0
    assert options.channel_recreate_failure_threshold == 5
    assert options.reconnect_backoff_base_seconds == 1.0
    assert options.reconnect_backoff_cap_seconds == 30.0


def test_worker_resiliency_allows_disabling_timeout_and_threshold():
    options = GrpcWorkerResiliencyOptions(
        silent_disconnect_timeout_seconds=0.0,
        channel_recreate_failure_threshold=0,
    )

    assert options.silent_disconnect_timeout_seconds == 0.0
    assert options.channel_recreate_failure_threshold == 0


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"hello_timeout_seconds": 0.0}, "hello_timeout_seconds must be > 0"),
        (
            {"silent_disconnect_timeout_seconds": -1.0},
            "silent_disconnect_timeout_seconds must be >= 0",
        ),
        (
            {"channel_recreate_failure_threshold": -1},
            "channel_recreate_failure_threshold must be >= 0",
        ),
        (
            {"reconnect_backoff_base_seconds": 0.0},
            "reconnect_backoff_base_seconds must be > 0",
        ),
        (
            {"reconnect_backoff_cap_seconds": 0.0},
            "reconnect_backoff_cap_seconds must be > 0",
        ),
        (
            {
                "reconnect_backoff_base_seconds": 5.0,
                "reconnect_backoff_cap_seconds": 1.0,
            },
            "reconnect_backoff_cap_seconds must be >= "
            "reconnect_backoff_base_seconds",
        ),
    ],
)
def test_worker_resiliency_rejects_invalid_values(kwargs, message):
    with pytest.raises(ValueError, match=message):
        GrpcWorkerResiliencyOptions(**kwargs)


def test_client_resiliency_defaults_are_enabled():
    options = GrpcClientResiliencyOptions()

    assert options.channel_recreate_failure_threshold == 5
    assert options.min_recreate_interval_seconds == 30.0


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        (
            {"channel_recreate_failure_threshold": -1},
            "channel_recreate_failure_threshold must be >= 0",
        ),
        (
            {"min_recreate_interval_seconds": -1.0},
            "min_recreate_interval_seconds must be >= 0",
        ),
    ],
)
def test_client_resiliency_rejects_invalid_values(kwargs, message):
    with pytest.raises(ValueError, match=message):
        GrpcClientResiliencyOptions(**kwargs)


def test_full_jitter_delay_is_capped(monkeypatch):
    monkeypatch.setattr(
        "durabletask.internal.grpc_resiliency.random.random",
        lambda: 1.0,
    )

    delay = get_full_jitter_delay_seconds(
        10,
        base_seconds=1.0,
        cap_seconds=30.0,
    )

    assert delay == 30.0


def test_full_jitter_delay_large_attempt_is_still_capped(monkeypatch):
    monkeypatch.setattr(
        "durabletask.internal.grpc_resiliency.random.random",
        lambda: 1.0,
    )

    delay = get_full_jitter_delay_seconds(
        1_000,
        base_seconds=1.0,
        cap_seconds=30.0,
    )

    assert delay == 30.0


def test_failure_tracker_trips_at_threshold():
    tracker = FailureTracker(threshold=3)

    assert tracker.record_failure() is False
    assert tracker.record_failure() is False
    assert tracker.record_failure() is True

    tracker.record_success()

    assert tracker.consecutive_failures == 0


def test_failure_tracker_threshold_zero_never_trips():
    tracker = FailureTracker(threshold=0)

    assert tracker.record_failure() is False
    assert tracker.record_failure() is False
    assert tracker.record_failure() is False
    assert tracker.consecutive_failures == 0


def test_failure_tracker_record_failure_is_thread_safe():
    import threading

    tracker = FailureTracker(threshold=10_000)
    iterations = 500
    workers = 8

    def increment() -> None:
        for _ in range(iterations):
            tracker.record_failure()

    threads = [threading.Thread(target=increment) for _ in range(workers)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert tracker.consecutive_failures == iterations * workers


@pytest.mark.parametrize(
    "method_name",
    [
        "/TaskHubSidecarService/WaitForInstanceStart",
        "/TaskHubSidecarService/WaitForInstanceCompletion",
    ],
)
def test_client_transport_failure_ignores_long_poll_deadlines(method_name):
    assert (
        is_client_transport_failure(
            method_name,
            grpc.StatusCode.DEADLINE_EXCEEDED,
        )
        is False
    )
    assert (
        is_client_transport_failure(
            "/TaskHubSidecarService/StartInstance",
            grpc.StatusCode.DEADLINE_EXCEEDED,
        )
        is True
    )
    assert (
        is_client_transport_failure(
            "/TaskHubSidecarService/GetInstance",
            grpc.StatusCode.UNAVAILABLE,
        )
        is True
    )


def test_worker_transport_failure_filters_application_errors():
    assert is_worker_transport_failure(grpc.StatusCode.UNAVAILABLE) is True
    assert is_worker_transport_failure(grpc.StatusCode.DEADLINE_EXCEEDED) is True
    assert is_worker_transport_failure(grpc.StatusCode.UNAUTHENTICATED) is False
    assert is_worker_transport_failure(grpc.StatusCode.NOT_FOUND) is False


@pytest.fixture
async def async_sidecar():
    started, release = asyncio.Event(), asyncio.Event()

    class Sidecar(stubs.TaskHubSidecarServiceServicer):
        async def GetInstance(self, request, context):
            status = request.instanceId
            if status.startswith("held-"):
                started.set()
                await release.wait()
                status = status.removeprefix("held-")
            if status != "OK":
                await context.abort(grpc.StatusCode[status], status)
            return pb.GetInstanceResponse(exists=False)

        WaitForInstanceStart = WaitForInstanceCompletion = GetInstance

        async def StreamInstanceHistory(self, request, context):
            yield pb.HistoryChunk()
            started.set()
            await release.wait()
            yield pb.HistoryChunk()

    server = grpc.aio.server()
    stubs.add_TaskHubSidecarServiceServicer_to_server(Sidecar(), server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    try:
        yield f"127.0.0.1:{port}", started, release
    finally:
        release.set()
        await server.stop(None)


async def _get_failure(client, status):
    with pytest.raises(grpc.aio.AioRpcError) as error:
        await client.get_orchestration_state(status.name)
    assert error.value.code() is status
    assert error.value.details() == status.name


@pytest.mark.parametrize("reset", ["success", "application_error", "peer_cancel"])
async def test_async_channel_recreated_only_after_consecutive_transport_failures(async_sidecar, reset):
    address, _, _ = async_sidecar
    options = GrpcClientResiliencyOptions(channel_recreate_failure_threshold=2, min_recreate_interval_seconds=0)
    async with AsyncTaskHubGrpcClient(host_address=address, resiliency_options=options) as client:
        await _get_failure(client, grpc.StatusCode.UNAVAILABLE)
        first_channel = client._channel
        if reset == "success":
            assert await client.get_orchestration_state("OK") is None
        else:
            await _get_failure(client, grpc.StatusCode.INVALID_ARGUMENT if reset == "application_error"
                               else grpc.StatusCode.CANCELLED)

        await _get_failure(client, grpc.StatusCode.DEADLINE_EXCEEDED)
        assert client._recreate_task is None
        await _get_failure(client, grpc.StatusCode.UNAVAILABLE)
        await asyncio.wait_for(client._recreate_done_event.wait(), timeout=5)
        assert client._channel is not first_channel
        assert await client.get_orchestration_state("OK") is None


@pytest.mark.parametrize("wait_method", ["wait_for_orchestration_start", "wait_for_orchestration_completion"])
async def test_async_long_poll_deadline_preserves_failure_streak(async_sidecar, wait_method):
    address, _, _ = async_sidecar
    options = GrpcClientResiliencyOptions(channel_recreate_failure_threshold=2, min_recreate_interval_seconds=0)
    async with AsyncTaskHubGrpcClient(host_address=address, resiliency_options=options) as client:
        original = client._channel
        wait = getattr(client, wait_method)
        for _ in range(3):
            with pytest.raises(TimeoutError):
                await wait("DEADLINE_EXCEEDED")
        assert client._recreate_task is None
        await _get_failure(client, grpc.StatusCode.UNAVAILABLE)
        with pytest.raises(TimeoutError):
            await wait("DEADLINE_EXCEEDED")
        assert client._recreate_task is None
        await _get_failure(client, grpc.StatusCode.UNAVAILABLE)
        await asyncio.wait_for(client._recreate_done_event.wait(), timeout=5)
        assert client._channel is not original


async def test_async_immediate_interceptor_failure_does_not_overtake_completed_success(async_sidecar):
    class CallerInterceptor(grpc.aio.UnaryUnaryClientInterceptor):
        async def intercept_unary_unary(self, continuation, client_call_details, request):
            if request.instanceId == "cached":
                return pb.GetInstanceResponse(exists=False)
            if request.instanceId == "rejected":
                raise grpc.aio.AioRpcError(grpc.StatusCode.UNAVAILABLE, grpc.aio.Metadata(), grpc.aio.Metadata())
            return await continuation(client_call_details, request)

    address, _, _ = async_sidecar
    options = GrpcClientResiliencyOptions(channel_recreate_failure_threshold=2, min_recreate_interval_seconds=0)
    async with AsyncTaskHubGrpcClient(
            host_address=address, resiliency_options=options, interceptors=[CallerInterceptor()]) as client:
        await _get_failure(client, grpc.StatusCode.UNAVAILABLE)
        cached, rejected = await asyncio.gather(
            client.get_orchestration_state("cached"), client.get_orchestration_state("rejected"),
            return_exceptions=True)
        assert cached is None
        assert isinstance(rejected, grpc.aio.AioRpcError) and rejected.code() is grpc.StatusCode.UNAVAILABLE
        assert client._recreate_task is None
        await _get_failure(client, grpc.StatusCode.UNAVAILABLE)
        await asyncio.wait_for(client._recreate_done_event.wait(), timeout=5)


async def test_async_unawaited_call_triggers_recovery_and_replacement_obeys_cooldown(async_sidecar, monkeypatch):
    address, _, _ = async_sidecar
    options = GrpcClientResiliencyOptions(channel_recreate_failure_threshold=1)
    # The minimum interval is between replacements, not from the clock's epoch.
    monkeypatch.setattr("durabletask.client.time", Mock(monotonic=lambda: 1.0))
    async with AsyncTaskHubGrpcClient(host_address=address, resiliency_options=options) as client:
        call = client._get_stub().GetInstance(pb.GetInstanceRequest(instanceId="UNAVAILABLE"))
        original = client._channel
        await asyncio.wait_for(client._recreate_done_event.wait(), timeout=5)
        with pytest.raises(grpc.aio.AioRpcError) as error:
            await call
        assert error.value.code() is grpc.StatusCode.UNAVAILABLE
        replacement = client._channel
        assert replacement is not original
        client._recreate_done_event.clear()
        await _get_failure(client, grpc.StatusCode.UNAVAILABLE)
        await asyncio.wait_for(client._recreate_done_event.wait(), timeout=5)
        assert client._channel is replacement


async def test_async_pending_then_locally_cancelled_long_poll_preserves_failure_streak(async_sidecar):
    address, started, _ = async_sidecar
    options = GrpcClientResiliencyOptions(channel_recreate_failure_threshold=2, min_recreate_interval_seconds=0)
    async with AsyncTaskHubGrpcClient(host_address=address, resiliency_options=options) as client:
        await _get_failure(client, grpc.StatusCode.UNAVAILABLE)
        wait = asyncio.create_task(client.wait_for_orchestration_completion("held-OK"))
        await asyncio.wait_for(started.wait(), timeout=5)
        wait.cancel()
        with pytest.raises(asyncio.CancelledError):
            await wait
        assert client._recreate_task is None
        await _get_failure(client, grpc.StatusCode.UNAVAILABLE)
        await asyncio.wait_for(client._recreate_done_event.wait(), timeout=5)


@pytest.mark.parametrize("operation", ["long_poll", "history", "before_dispatch"])
@pytest.mark.parametrize("shutdown", [False, True], ids=["drain", "close"])
async def test_async_channel_retirement_preserves_active_calls_until_explicit_close(
        async_sidecar, monkeypatch, operation, shutdown):
    address, started, release = async_sidecar
    options = GrpcClientResiliencyOptions(channel_recreate_failure_threshold=1)

    class HoldBeforeDispatch(grpc.aio.UnaryUnaryClientInterceptor):
        async def intercept_unary_unary(self, continuation, client_call_details, request):
            if request.instanceId == "before_dispatch":
                started.set()
                await release.wait()
                request.instanceId = "OK"
            return await continuation(client_call_details, request)

    async with AsyncTaskHubGrpcClient(
            host_address=address, resiliency_options=options, interceptors=[HoldBeforeDispatch()]) as client:
        if operation == "history":
            pending = asyncio.create_task(client.get_orchestration_history("instance"))
        else:
            instance = "before_dispatch" if operation == "before_dispatch" else "held-OK"
            pending = asyncio.create_task(client.wait_for_orchestration_completion(instance, timeout=90))
        await asyncio.wait_for(started.wait(), timeout=5)
        old = client._channel
        close_old = Mock(wraps=old.close)
        monkeypatch.setattr(old, "close", close_old)
        await _get_failure(client, grpc.StatusCode.UNAVAILABLE)
        await asyncio.wait_for(client._recreate_done_event.wait(), timeout=5)
        assert client._channel is not old
        assert await client.get_orchestration_state("OK") is None
        close_old.assert_not_called()

        if shutdown:
            await asyncio.wait_for(client.close(), timeout=5)
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(pending, timeout=5)
        else:
            retiring = list(client._retired_channel_close_tasks)
            release.set()
            assert await asyncio.wait_for(pending, timeout=5) == ([] if operation == "history" else None)
            await asyncio.wait_for(asyncio.gather(*retiring), timeout=5)
        close_old.assert_called_once()


@pytest.mark.parametrize("recreate", [False, True])
async def test_idle_async_client_releases_request_context(async_sidecar, recreate):
    class RequestState:
        pass

    address, _, _ = async_sidecar
    request_context = ContextVar("request_context")
    options = GrpcClientResiliencyOptions(channel_recreate_failure_threshold=1)
    async with AsyncTaskHubGrpcClient(host_address=address, resiliency_options=options) as client:
        state = RequestState()
        reference = weakref.ref(state)
        token = request_context.set(state)
        try:
            if recreate:
                await _get_failure(client, grpc.StatusCode.UNAVAILABLE)
                await asyncio.wait_for(client._recreate_done_event.wait(), timeout=5)
            else:
                assert await client.get_orchestration_state("OK") is None
        finally:
            request_context.reset(token)
        del state
        # Allow completion callbacks to run before checking the idle client.
        for _ in range(3):
            await asyncio.sleep(0)
        gc.collect()
        assert reference() is None


@pytest.mark.parametrize("late_status", ["OK", "UNAVAILABLE"])
async def test_async_retired_channel_outcome_does_not_change_replacement_streak(async_sidecar, late_status):
    address, started, release = async_sidecar
    options = GrpcClientResiliencyOptions(channel_recreate_failure_threshold=2, min_recreate_interval_seconds=0)
    async with AsyncTaskHubGrpcClient(host_address=address, resiliency_options=options) as client:
        late = asyncio.create_task(client.get_orchestration_state(f"held-{late_status}"))
        await asyncio.wait_for(started.wait(), timeout=5)
        await _get_failure(client, grpc.StatusCode.UNAVAILABLE)
        await _get_failure(client, grpc.StatusCode.UNAVAILABLE)
        await asyncio.wait_for(client._recreate_done_event.wait(), timeout=5)
        replacement = client._channel
        first_recreation = client._recreate_task

        await _get_failure(client, grpc.StatusCode.UNAVAILABLE)
        release.set()
        if late_status == "OK":
            assert await late is None
        else:
            with pytest.raises(grpc.aio.AioRpcError) as error:
                await late
            assert error.value.code() is grpc.StatusCode.UNAVAILABLE
        assert client._recreate_task is first_recreation
        client._recreate_done_event.clear()
        await _get_failure(client, grpc.StatusCode.UNAVAILABLE)
        await asyncio.wait_for(client._recreate_done_event.wait(), timeout=5)
        assert client._channel is not replacement


def test_sync_resiliency_interceptor_passes_self_to_on_recreate():
    tracker = FailureTracker(threshold=1)
    sources: list[ClientResiliencyInterceptor] = []
    interceptor = ClientResiliencyInterceptor(tracker, sources.append)

    class _FakeRpcError(grpc.RpcError):
        def code(self) -> grpc.StatusCode:
            return grpc.StatusCode.UNAVAILABLE

    class _ErrorCall:
        def exception(self) -> grpc.RpcError:
            return _FakeRpcError()

    details = MagicMock(method="/TaskHubSidecarService/GetInstance")
    interceptor.intercept_unary_unary(lambda _d, _r: _ErrorCall(), details, object())

    assert sources == [interceptor]
