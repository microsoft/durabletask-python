# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

import asyncio
import logging
from concurrent.futures import ThreadPoolExecutor
from threading import Event, Thread, Timer
from unittest.mock import MagicMock

import grpc
import pytest
from google.protobuf import empty_pb2

from durabletask.grpc_options import GrpcChannelOptions, GrpcRetryPolicyOptions, GrpcWorkerResiliencyOptions
from durabletask.internal import orchestrator_service_pb2 as pb
from durabletask.internal import orchestrator_service_pb2_grpc as rpc
from durabletask.internal.worker_cookies import StreamCookies, worker_service_url
from durabletask.worker import (
    _AsyncWorkerManager,
    ConcurrencyOptions,
    TaskHubGrpcWorker,
    _WorkItemStreamOutcome,
)


class FakeRpcError(grpc.RpcError):
    def __init__(self, status_code: grpc.StatusCode, details: str):
        super().__init__()
        self._status_code = status_code
        self._details = details

    def code(self):
        return self._status_code

    def details(self):
        return self._details

    def __str__(self):
        return self._details


def _cancel_after_shutdown(worker):
    def cancel(*_args, **_kwargs):
        worker._shutdown.set()
        raise FakeRpcError(grpc.StatusCode.CANCELLED, "stop")

    return cancel


class FakeResponseStream:
    def __init__(self, items=(), error: grpc.RpcError | None = None):
        self._items = list(items)
        self._error = error
        self.cancelled = False

    def __iter__(self):
        yield from self._items
        if self._error is not None:
            raise self._error

    def cancel(self):
        self.cancelled = True


class BlockingResponseStream:
    def __init__(self):
        self._cancel_event = Event()
        self.cancelled = False

    def __iter__(self):
        if not self._cancel_event.wait(timeout=0.5):
            raise AssertionError("response stream was not cancelled")
        return
        yield

    def cancel(self):
        self.cancelled = True
        self._cancel_event.set()


class PingingStream:
    def __init__(self, items):
        self.items = items
        self.closed = Event()

    def __iter__(self):
        yield from self.items
        while not self.closed.wait(0.01):
            yield pb.WorkItem(healthPing=pb.HealthPing())

    def cancel(self):
        self.closed.set()


class DummyWorkerManager:
    def __init__(self):
        self._shutdown_event = asyncio.Event()
        self.submissions: list[tuple[str, tuple]] = []

    def prepare_for_run(self):
        self._shutdown_event = asyncio.Event()

    async def run(self):
        await self._shutdown_event.wait()

    def submit_orchestration(self, *args):
        self.submissions.append(("orchestrator", args))

    def submit_activity(self, *args):
        self.submissions.append(("activity", args))

    def submit_entity_batch(self, *args):
        self.submissions.append(("entity", args))

    def shutdown(self):
        self._shutdown_event.set()


def _complete_activity_request(req, stub, completion_token):
    stub.CompleteActivityTask(
        pb.ActivityResponse(
            instanceId=req.orchestrationInstance.instanceId,
            taskId=req.taskId,
            completionToken=completion_token,
        )
    )


def _make_activity_work_item(
    task_id: int = 1,
    completion_token: str = "token",
    instance_id: str = "instance-id",
) -> pb.WorkItem:
    return pb.WorkItem(
        activityRequest=pb.ActivityRequest(
            name="test_activity",
            taskId=task_id,
            orchestrationInstance=pb.OrchestrationInstance(instanceId=instance_id),
        ),
        completionToken=completion_token,
    )


def test_secure_stream_cookies_respect_the_channel_target():
    url = worker_service_url('grpcs://dns:///worker.example:443', False)
    assert url is not None
    cookies = StreamCookies.from_metadata(url, [
        ('set-cookie', 'route=one; Domain=worker.example; Secure'),
        ('set-cookie', 'other=two; Domain=other.example; Secure'),
    ])
    assert cookies is not None and cookies.header_for('CompleteActivityTask') == 'route=one'
    assert worker_service_url('unix:///tmp/worker.sock', True) is None
    options = GrpcChannelOptions(raw_options=[('grpc.default_authority', 'other.example')])
    assert worker_service_url('worker.example', True, options) is None
    options = GrpcChannelOptions(raw_options=[('grpc.ssl_target_name_override', 'other.example')])
    assert worker_service_url('worker.example', True, options) is None


def test_stream_cookies_enforce_header_limits():
    url = 'http://worker.example/TaskHubSidecarService/'
    eight_cookies = StreamCookies.from_metadata(url, [
        ('set-cookie', f'cookie{index}=value; Path=/') for index in range(8)
    ])
    assert eight_cookies is not None
    eight_header = eight_cookies.header_for('CompleteActivityTask')
    assert eight_header is not None and len(eight_header.split('; ')) == 8

    nine_cookies = StreamCookies.from_metadata(url, [
        ('set-cookie', f'cookie{index}=value; Path=/') for index in range(9)
    ])
    assert nine_cookies is not None
    assert nine_cookies.header_for('CompleteActivityTask') is None

    max_size_cookie = StreamCookies.from_metadata(url, [
        ('set-cookie', f'route={"x" * 4090}; Path=/')
    ])
    assert max_size_cookie is not None
    max_size_header = max_size_cookie.header_for('CompleteActivityTask')
    assert max_size_header is not None and len(max_size_header.encode('ascii')) == 4096

    oversized_cookie = StreamCookies.from_metadata(url, [
        ('set-cookie', f'route={"x" * 4091}; Path=/')
    ])
    assert oversized_cookie is not None
    assert oversized_cookie.header_for('CompleteActivityTask') is None


@pytest.mark.parametrize("recover", [True, False])
@pytest.mark.parametrize("custom_interceptor", [True, False])
def test_settlements_return_their_own_stream_cookies_after_reconnect(monkeypatch, recover, custom_interceptor):
    observations = {}
    completion_attempts = {}
    abandon_attempts = {}
    streams = []
    fresh_settled, both_settled, stop = Event(), Event(), Event()

    class NoOpUnaryInterceptor(grpc.UnaryUnaryClientInterceptor):
        def intercept_unary_unary(self, continuation, client_call_details, request):
            return continuation(client_call_details, request)

    class Sidecar(rpc.TaskHubSidecarServiceServicer):
        def Hello(self, request, context):
            assert 'cookie' not in dict(context.invocation_metadata())
            return empty_pb2.Empty()

        def GetWorkItems(self, request, context):
            assert 'cookie' not in dict(context.invocation_metadata())
            token = 'old' if not streams else 'new'
            streams.append(token)
            if token == 'old':
                context.send_initial_metadata((
                    ('set-cookie', 'route=old; Path=/; HttpOnly'),
                    ('set-cookie', 'unrelated=other; Path=/elsewhere'),
                    ('set-cookie', 'private=value; Secure'),
                    ('set-cookie', 'expired=value; Max-Age=0'),
                ))
            yield _make_activity_work_item(completion_token=token)
            if token == 'new':
                stop.wait(5)

        def record(self, token, context):
            metadata = dict(context.invocation_metadata())
            observations[token] = (metadata.get('cookie'), metadata.get('x-worker'))
            (fresh_settled if token == 'new' else both_settled).set()

        def CompleteActivityTask(self, request, context):
            metadata = dict(context.invocation_metadata())
            completion_attempts.setdefault(request.completionToken, []).append(metadata.get('cookie'))
            if request.completionToken == 'new' and len(completion_attempts['new']) == 1:
                context.abort(grpc.StatusCode.UNAVAILABLE, 'retry completion')
            self.record(request.completionToken, context)
            return pb.CompleteTaskResponse()

        def AbandonTaskActivityWorkItem(self, request, context):
            metadata = dict(context.invocation_metadata())
            abandon_attempts.setdefault(request.completionToken, []).append(metadata.get('cookie'))
            if request.completionToken == 'old' and len(abandon_attempts['old']) == 1:
                context.abort(grpc.StatusCode.UNAVAILABLE, 'retry abandon')
            self.record(request.completionToken, context)
            return pb.AbandonActivityTaskResponse()

    with ThreadPoolExecutor(max_workers=4) as pool:
        server = grpc.server(pool)
        rpc.add_TaskHubSidecarServiceServicer_to_server(Sidecar(), server)
        port = server.add_insecure_port('127.0.0.1:0')
        server.start()
        worker = TaskHubGrpcWorker(host_address=f'127.0.0.1:{port}', metadata=[('x-worker', 'sample')],
                                   resiliency_options=GrpcWorkerResiliencyOptions(reconnect_on_unconfirmed_outcome=recover),
                                   channel_options=GrpcChannelOptions(retry_policy=GrpcRetryPolicyOptions(
                                       max_attempts=2, initial_backoff_seconds=0.01, max_backoff_seconds=0.01,
                                       retryable_status_codes=['UNAVAILABLE'])),
                                   interceptors=[NoOpUnaryInterceptor()] if custom_interceptor else None)

        def settle(req, stub, token):
            if token == 'old':
                assert fresh_settled.wait(5)
                worker._cancel_activity(req, stub, token)
            else:
                _complete_activity_request(req, stub, token)

        monkeypatch.setattr(worker, '_execute_activity', settle)
        try:
            worker.start()
            assert both_settled.wait(8)
            old_cookie = None if custom_interceptor else 'route=old'
            assert observations == {
                'new': (None, 'sample'),
                'old': (old_cookie, 'sample'),
            }
            assert completion_attempts == {
                'new': [None, None],
            }
            assert abandon_attempts == {'old': [old_cookie, old_cookie]}
        finally:
            worker.stop()
            stop.set()
            server.stop(0).wait()


async def _wait_for_condition(predicate, *, timeout: float = 2.0):
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not predicate():
        if loop.time() >= deadline:
            raise AssertionError("condition was not met before timeout")
        await asyncio.sleep(0.01)


@pytest.mark.asyncio
async def test_async_worker_manager_honors_shutdown_requested_before_run():
    manager = _AsyncWorkerManager(
        ConcurrencyOptions(maximum_thread_pool_workers=1),
        MagicMock(),
    )

    manager.shutdown()
    await asyncio.wait_for(manager.run(), timeout=1.0)


@pytest.mark.asyncio
async def test_async_worker_manager_recreates_thread_pool_after_run():
    manager = _AsyncWorkerManager(
        ConcurrencyOptions(maximum_thread_pool_workers=1),
        MagicMock(),
    )

    original_pool = manager.thread_pool

    manager.shutdown()
    await asyncio.wait_for(manager.run(), timeout=1.0)

    assert manager._pool_is_shutdown is True

    manager.prepare_for_run()

    assert manager._pool_is_shutdown is False
    assert manager.thread_pool is not original_pool


def test_worker_start_clears_prior_shutdown_request():
    worker = TaskHubGrpcWorker()
    worker._shutdown.set()
    run_started = Event()

    async def fake_run_loop():
        run_started.set()

    worker._async_run_loop = fake_run_loop
    worker.start()
    worker._runLoop.join(timeout=1.0)

    assert run_started.is_set() is True
    assert worker._shutdown.is_set() is False

    worker.stop()


def test_worker_start_closes_background_event_loop():
    worker = TaskHubGrpcWorker()
    event_loops = []

    async def fake_run_loop():
        event_loops.append(asyncio.get_running_loop())

    worker._async_run_loop = fake_run_loop
    worker.start()
    worker._runLoop.join(timeout=1.0)

    assert len(event_loops) == 1
    assert event_loops[0].is_closed() is True

    worker.stop()


def test_worker_classifies_graceful_close_before_first_message():
    worker = TaskHubGrpcWorker(
        resiliency_options=GrpcWorkerResiliencyOptions(silent_disconnect_timeout_seconds=5.0)
    )
    outcome = worker._classify_stream_outcome(
        saw_message=False,
        timed_out=False,
    )
    assert outcome is _WorkItemStreamOutcome.GRACEFUL_CLOSE_BEFORE_FIRST_MESSAGE


def test_worker_classifies_graceful_close_after_message():
    worker = TaskHubGrpcWorker()
    outcome = worker._classify_stream_outcome(
        saw_message=True,
        timed_out=False,
    )
    assert outcome is _WorkItemStreamOutcome.GRACEFUL_CLOSE_AFTER_MESSAGE


def test_worker_classifies_silent_disconnect():
    worker = TaskHubGrpcWorker(
        resiliency_options=GrpcWorkerResiliencyOptions(silent_disconnect_timeout_seconds=5.0)
    )
    outcome = worker._classify_stream_outcome(
        saw_message=False,
        timed_out=True,
    )
    assert outcome is _WorkItemStreamOutcome.SILENT_DISCONNECT


def test_worker_counts_only_transport_failures_for_recreation():
    worker = TaskHubGrpcWorker(
        resiliency_options=GrpcWorkerResiliencyOptions(channel_recreate_failure_threshold=2)
    )
    assert worker._should_count_worker_failure(grpc.StatusCode.UNAVAILABLE) is True
    assert worker._should_count_worker_failure(grpc.StatusCode.UNAUTHENTICATED) is False


def test_worker_does_not_recreate_caller_owned_channel():
    worker = TaskHubGrpcWorker(channel=MagicMock())
    assert worker._owns_channel is False


@pytest.mark.asyncio
async def test_worker_applies_configured_hello_timeout(monkeypatch):
    worker = TaskHubGrpcWorker(
        resiliency_options=GrpcWorkerResiliencyOptions(hello_timeout_seconds=12.5)
    )
    worker._async_worker_manager = DummyWorkerManager()
    monkeypatch.setattr(worker._shutdown, "wait", lambda timeout: False)

    stub = MagicMock()
    stub.GetWorkItems.side_effect = _cancel_after_shutdown(worker)

    monkeypatch.setattr("durabletask.worker.shared.get_grpc_channel", lambda *args, **kwargs: MagicMock())
    monkeypatch.setattr("durabletask.worker.stubs.TaskHubSidecarServiceStub", lambda channel: stub)

    await worker._async_run_loop()

    assert stub.Hello.call_args.kwargs["timeout"] == 12.5


@pytest.mark.asyncio
async def test_worker_reconnects_after_peer_cancelled_stream(monkeypatch):
    worker = TaskHubGrpcWorker(channel=MagicMock())
    worker._async_worker_manager = DummyWorkerManager()
    monkeypatch.setattr(worker._shutdown, "wait", lambda timeout: False)

    first_stub = MagicMock()
    first_stub.GetWorkItems.side_effect = FakeRpcError(
        grpc.StatusCode.CANCELLED,
        "peer reset",
    )
    second_stub = MagicMock()
    second_stub.GetWorkItems.side_effect = _cancel_after_shutdown(worker)
    stub_factory = MagicMock(side_effect=[first_stub, second_stub])

    monkeypatch.setattr(
        "durabletask.worker.stubs.TaskHubSidecarServiceStub",
        stub_factory,
    )

    await worker._async_run_loop()

    first_stub.GetWorkItems.assert_called_once()
    second_stub.GetWorkItems.assert_called_once()


@pytest.mark.asyncio
async def test_worker_does_not_recreate_sdk_owned_channel_for_non_transport_setup_errors(monkeypatch):
    worker = TaskHubGrpcWorker(
        resiliency_options=GrpcWorkerResiliencyOptions(channel_recreate_failure_threshold=2)
    )
    worker._async_worker_manager = DummyWorkerManager()
    monkeypatch.setattr(worker._shutdown, "wait", lambda timeout: False)

    created_channels = []

    def get_grpc_channel(*args, **kwargs):
        channel = MagicMock(name=f"channel-{len(created_channels) + 1}")
        created_channels.append(channel)
        return channel

    first_stub = MagicMock()
    first_stub.Hello.side_effect = RuntimeError("boom")

    second_stub = MagicMock()
    second_stub.GetWorkItems.side_effect = _cancel_after_shutdown(worker)

    stubs = [first_stub, second_stub]

    monkeypatch.setattr("durabletask.worker.shared.get_grpc_channel", get_grpc_channel)
    monkeypatch.setattr(
        "durabletask.worker.stubs.TaskHubSidecarServiceStub",
        lambda channel: stubs.pop(0),
    )

    await worker._async_run_loop()

    assert len(created_channels) == 1


@pytest.mark.asyncio
async def test_worker_recreates_sdk_owned_channel_after_transport_failure_threshold(monkeypatch):
    worker = TaskHubGrpcWorker(
        resiliency_options=GrpcWorkerResiliencyOptions(channel_recreate_failure_threshold=2)
    )
    worker._async_worker_manager = DummyWorkerManager()
    monkeypatch.setattr(worker._shutdown, "wait", lambda timeout: False)

    created_channels = []

    def get_grpc_channel(*args, **kwargs):
        channel = MagicMock(name=f"channel-{len(created_channels) + 1}")
        created_channels.append(channel)
        return channel

    stubs = [
        MagicMock(GetWorkItems=MagicMock(return_value=FakeResponseStream(error=FakeRpcError(
            grpc.StatusCode.UNAVAILABLE,
            "first transport failure",
        )))),
        MagicMock(GetWorkItems=MagicMock(return_value=FakeResponseStream(error=FakeRpcError(
            grpc.StatusCode.UNAVAILABLE,
            "second transport failure",
        )))),
        MagicMock(GetWorkItems=MagicMock(side_effect=_cancel_after_shutdown(worker))),
    ]
    stub_channels = []

    def create_stub(channel):
        stub_channels.append(channel)
        return stubs.pop(0)

    monkeypatch.setattr("durabletask.worker.shared.get_grpc_channel", get_grpc_channel)
    monkeypatch.setattr("durabletask.worker.stubs.TaskHubSidecarServiceStub", create_stub)

    await worker._async_run_loop()

    assert len(created_channels) == 2
    assert stub_channels[0] is created_channels[0]
    assert stub_channels[1] is created_channels[0]
    assert stub_channels[2] is created_channels[1]
    created_channels[0].close.assert_called_once()
    created_channels[1].close.assert_called_once()


@pytest.mark.asyncio
async def test_worker_recreates_sdk_owned_channel_after_silent_disconnect(monkeypatch):
    worker = TaskHubGrpcWorker(
        resiliency_options=GrpcWorkerResiliencyOptions(
            channel_recreate_failure_threshold=1,
            silent_disconnect_timeout_seconds=0.01,
        )
    )
    worker._async_worker_manager = DummyWorkerManager()

    wait_calls = []

    def shutdown_wait(timeout):
        wait_calls.append(timeout)
        return False

    monkeypatch.setattr(worker._shutdown, "wait", shutdown_wait)

    delay_calls = []

    def fake_delay(attempt, *, base_seconds, cap_seconds):
        delay_calls.append((attempt, base_seconds, cap_seconds))
        return 0.25

    created_channels = []

    def get_grpc_channel(*args, **kwargs):
        channel = MagicMock(name=f"channel-{len(created_channels) + 1}")
        created_channels.append(channel)
        return channel

    blocking_stream = BlockingResponseStream()
    stub_channels = []
    stubs = [
        MagicMock(GetWorkItems=MagicMock(return_value=blocking_stream)),
        MagicMock(GetWorkItems=MagicMock(side_effect=_cancel_after_shutdown(worker))),
    ]

    def create_stub(channel):
        stub_channels.append(channel)
        return stubs.pop(0)

    monkeypatch.setattr("durabletask.worker.get_full_jitter_delay_seconds", fake_delay)
    monkeypatch.setattr("durabletask.worker.shared.get_grpc_channel", get_grpc_channel)
    monkeypatch.setattr("durabletask.worker.stubs.TaskHubSidecarServiceStub", create_stub)

    await worker._async_run_loop()

    assert blocking_stream.cancelled is True
    assert delay_calls == [(1, 1.0, 30.0)]
    assert wait_calls == [0.25]
    assert len(created_channels) == 2
    assert stub_channels == created_channels
    created_channels[0].close.assert_called_once()
    created_channels[1].close.assert_called_once()


@pytest.mark.asyncio
async def test_worker_closes_sdk_owned_channel_on_graceful_stream_reset(monkeypatch):
    worker = TaskHubGrpcWorker()
    worker._async_worker_manager = DummyWorkerManager()
    monkeypatch.setattr(worker._shutdown, "wait", lambda timeout: False)

    created_channels = []

    def get_grpc_channel(*args, **kwargs):
        channel = MagicMock(name=f"channel-{len(created_channels) + 1}")
        created_channels.append(channel)
        return channel

    stub_channels = []
    stubs = [
        MagicMock(GetWorkItems=MagicMock(return_value=FakeResponseStream())),
        MagicMock(GetWorkItems=MagicMock(side_effect=_cancel_after_shutdown(worker))),
    ]

    def create_stub(channel):
        stub_channels.append(channel)
        return stubs.pop(0)

    monkeypatch.setattr("durabletask.worker.shared.get_grpc_channel", get_grpc_channel)
    monkeypatch.setattr("durabletask.worker.stubs.TaskHubSidecarServiceStub", create_stub)

    await worker._async_run_loop()

    assert len(created_channels) == 2
    assert stub_channels == created_channels
    created_channels[0].close.assert_called_once()
    created_channels[1].close.assert_called_once()


@pytest.mark.asyncio
async def test_worker_defers_sdk_owned_channel_close_until_inflight_completion_finishes(monkeypatch):
    worker = TaskHubGrpcWorker()
    worker_manager = DummyWorkerManager()
    worker._async_worker_manager = worker_manager
    worker._execute_activity = _complete_activity_request
    monkeypatch.setattr(worker._shutdown, "wait", lambda timeout: False)

    created_channels = []

    def get_grpc_channel(*args, **kwargs):
        channel = MagicMock(name=f"channel-{len(created_channels) + 1}")
        created_channels.append(channel)
        return channel

    completed_responses = []
    first_stub = MagicMock()
    first_stub.GetWorkItems.return_value = FakeResponseStream(items=[_make_activity_work_item()])

    def complete_activity(response):
        assert created_channels[0].close.call_count == 0
        completed_responses.append(response)

    first_stub.CompleteActivityTask.side_effect = complete_activity

    second_stub = MagicMock()
    second_stub.GetWorkItems.side_effect = _cancel_after_shutdown(worker)

    stubs = [first_stub, second_stub]
    stub_channels = []

    def create_stub(channel):
        stub_channels.append(channel)
        return stubs.pop(0)

    monkeypatch.setattr("durabletask.worker.shared.get_grpc_channel", get_grpc_channel)
    monkeypatch.setattr("durabletask.worker.stubs.TaskHubSidecarServiceStub", create_stub)

    await worker._async_run_loop()

    assert len(worker_manager.submissions) == 1
    assert len(created_channels) == 2
    assert stub_channels == created_channels
    created_channels[0].close.assert_not_called()
    created_channels[1].close.assert_called_once()

    _, submission = worker_manager.submissions[0]
    func, _, req, stub, completion_token = submission
    func(req, stub, completion_token)

    assert len(completed_responses) == 1
    assert completed_responses[0].completionToken == "token"
    created_channels[0].close.assert_called_once()


@pytest.mark.asyncio
async def test_worker_releases_inflight_channel_when_activity_handler_raises(monkeypatch):
    worker = TaskHubGrpcWorker()
    worker_manager = DummyWorkerManager()
    worker._async_worker_manager = worker_manager
    monkeypatch.setattr(worker._shutdown, "wait", lambda timeout: False)

    def fail_activity(req, stub, completion_token):
        raise RuntimeError("boom")

    worker._execute_activity = fail_activity

    created_channels = []

    def get_grpc_channel(*args, **kwargs):
        channel = MagicMock(name=f"channel-{len(created_channels) + 1}")
        created_channels.append(channel)
        return channel

    first_stub = MagicMock()
    first_stub.GetWorkItems.return_value = FakeResponseStream(items=[_make_activity_work_item()])

    second_stub = MagicMock()
    second_stub.GetWorkItems.side_effect = _cancel_after_shutdown(worker)

    stubs = [first_stub, second_stub]

    def create_stub(channel):
        return stubs.pop(0)

    monkeypatch.setattr("durabletask.worker.shared.get_grpc_channel", get_grpc_channel)
    monkeypatch.setattr("durabletask.worker.stubs.TaskHubSidecarServiceStub", create_stub)

    await worker._async_run_loop()

    assert len(worker_manager.submissions) == 1
    created_channels[0].close.assert_not_called()

    _, submission = worker_manager.submissions[0]
    func, _, req, stub, completion_token = submission
    with pytest.raises(RuntimeError, match="boom"):
        func(req, stub, completion_token)

    created_channels[0].close.assert_called_once()
    created_channels[1].close.assert_called_once()


@pytest.mark.asyncio
async def test_worker_shutdown_drains_real_manager_work_before_closing_retired_sdk_channel(monkeypatch):
    worker = TaskHubGrpcWorker(
        concurrency_options=ConcurrencyOptions(
            maximum_concurrent_activity_work_items=1,
            maximum_thread_pool_workers=1,
        )
    )
    worker._execute_activity = _complete_activity_request
    monkeypatch.setattr(worker._shutdown, "wait", lambda timeout: False)

    created_channels = []

    def get_grpc_channel(*args, **kwargs):
        channel = MagicMock(name=f"channel-{len(created_channels) + 1}")
        created_channels.append(channel)
        return channel

    allow_first_completion = Event()
    first_completion_started = Event()
    completed_task_ids = []
    first_stub = MagicMock()
    first_stub.GetWorkItems.return_value = FakeResponseStream(items=[
        _make_activity_work_item(task_id=1, completion_token="token-1"),
        _make_activity_work_item(task_id=2, completion_token="token-2"),
    ])

    def complete_activity(response):
        completed_task_ids.append(response.taskId)
        if response.taskId == 1:
            first_completion_started.set()
            Timer(0.2, allow_first_completion.set).start()
            assert allow_first_completion.wait(timeout=5.0)
        elif response.taskId == 2:
            assert created_channels[0].close.call_count == 0

    first_stub.CompleteActivityTask.side_effect = complete_activity

    second_stub = MagicMock()
    second_stub.GetWorkItems.side_effect = _cancel_after_shutdown(worker)

    stubs = [first_stub, second_stub]
    stub_channels = []

    def create_stub(channel):
        stub_channels.append(channel)
        return stubs.pop(0)

    monkeypatch.setattr("durabletask.worker.shared.get_grpc_channel", get_grpc_channel)
    monkeypatch.setattr("durabletask.worker.stubs.TaskHubSidecarServiceStub", create_stub)

    run_task = asyncio.create_task(worker._async_run_loop())
    await asyncio.wait_for(run_task, timeout=2.0)

    assert first_completion_started.is_set() is True
    assert len(created_channels) == 2
    assert stub_channels == created_channels
    assert completed_task_ids == [1, 2]
    created_channels[0].close.assert_called_once()
    created_channels[1].close.assert_called_once()


@pytest.mark.asyncio
async def test_worker_shutdown_runs_real_manager_cancellation_wrapper_before_closing_retired_sdk_channel(monkeypatch):
    worker = TaskHubGrpcWorker(
        concurrency_options=ConcurrencyOptions(
            maximum_concurrent_activity_work_items=1,
            maximum_thread_pool_workers=1,
        )
    )
    monkeypatch.setattr(worker._shutdown, "wait", lambda timeout: False)

    created_channels = []

    def get_grpc_channel(*args, **kwargs):
        channel = MagicMock(name=f"channel-{len(created_channels) + 1}")
        created_channels.append(channel)
        return channel

    allow_first_completion = Event()
    first_completion_started = Event()
    completed_task_ids = []
    cancelled_task_ids = []

    def execute_activity(req, stub, completion_token):
        if req.taskId == 1:
            _complete_activity_request(req, stub, completion_token)
        else:
            raise RuntimeError("boom")

    def cancel_activity(req, stub, completion_token):
        cancelled_task_ids.append(req.taskId)
        assert created_channels[0].close.call_count == 0

    worker._execute_activity = execute_activity
    worker._cancel_activity = cancel_activity

    first_stub = MagicMock()
    first_stub.GetWorkItems.return_value = FakeResponseStream(items=[
        _make_activity_work_item(task_id=1, completion_token="token-1"),
        _make_activity_work_item(task_id=2, completion_token="token-2"),
    ])

    def complete_activity(response):
        completed_task_ids.append(response.taskId)
        Timer(0.2, allow_first_completion.set).start()
        first_completion_started.set()
        assert allow_first_completion.wait(timeout=5.0)

    first_stub.CompleteActivityTask.side_effect = complete_activity

    second_stub = MagicMock()
    second_stub.GetWorkItems.side_effect = _cancel_after_shutdown(worker)

    stubs = [first_stub, second_stub]
    stub_channels = []

    def create_stub(channel):
        stub_channels.append(channel)
        return stubs.pop(0)

    monkeypatch.setattr("durabletask.worker.shared.get_grpc_channel", get_grpc_channel)
    monkeypatch.setattr("durabletask.worker.stubs.TaskHubSidecarServiceStub", create_stub)

    run_task = asyncio.create_task(worker._async_run_loop())
    await asyncio.wait_for(run_task, timeout=2.0)

    assert first_completion_started.is_set() is True
    assert len(created_channels) == 2
    assert stub_channels == created_channels
    assert completed_task_ids == [1]
    assert cancelled_task_ids == [2]
    created_channels[0].close.assert_called_once()
    created_channels[1].close.assert_called_once()


@pytest.mark.asyncio
async def test_worker_never_closes_caller_owned_channel_after_graceful_reset(monkeypatch):
    provided_channel = MagicMock(name="provided-channel")
    worker = TaskHubGrpcWorker(channel=provided_channel)
    worker_manager = DummyWorkerManager()
    worker._async_worker_manager = worker_manager
    worker._execute_activity = _complete_activity_request
    monkeypatch.setattr(worker._shutdown, "wait", lambda timeout: False)

    completed_responses = []
    first_stub = MagicMock()
    first_stub.GetWorkItems.return_value = FakeResponseStream(items=[_make_activity_work_item()])

    def complete_activity(response):
        assert provided_channel.close.call_count == 0
        completed_responses.append(response)

    first_stub.CompleteActivityTask.side_effect = complete_activity

    second_stub = MagicMock()
    second_stub.GetWorkItems.side_effect = _cancel_after_shutdown(worker)

    stubs = [first_stub, second_stub]
    stub_channels = []

    def create_stub(channel):
        stub_channels.append(channel)
        return stubs.pop(0)

    monkeypatch.setattr(
        "durabletask.worker.shared.get_grpc_channel",
        lambda *args, **kwargs: pytest.fail(
            "SDK channel factory should not run for caller-owned channels"
        ),
    )
    monkeypatch.setattr("durabletask.worker.stubs.TaskHubSidecarServiceStub", create_stub)

    await worker._async_run_loop()

    assert len(worker_manager.submissions) == 1
    assert stub_channels == [provided_channel, provided_channel]
    provided_channel.close.assert_not_called()

    _, submission = worker_manager.submissions[0]
    func, _, req, stub, completion_token = submission
    func(req, stub, completion_token)

    assert len(completed_responses) == 1
    assert completed_responses[0].completionToken == "token"
    provided_channel.close.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["complete", "abandon"])
async def test_orchestrator_uncertain_outcome_resets_only_originating_stream(monkeypatch, operation):
    channel = MagicMock()
    worker = TaskHubGrpcWorker(channel=channel)
    manager = DummyWorkerManager()
    worker._async_worker_manager = manager
    monkeypatch.setattr(worker._shutdown, "wait", lambda timeout: False)

    first_stream = FakeResponseStream(items=[pb.WorkItem(
        orchestratorRequest=pb.OrchestratorRequest(instanceId="instance-id"),
        completionToken="original-token",
    )])
    next_stream = FakeResponseStream()
    first_stub = MagicMock()
    first_stub.GetWorkItems.return_value = first_stream
    first_stub.CompleteOrchestratorTask.side_effect = RuntimeError("completion outcome unknown")
    first_stub.AbandonTaskOrchestratorWorkItem.side_effect = RuntimeError("abandonment outcome unknown")
    next_stub = MagicMock()
    next_stub.GetWorkItems.return_value = next_stream
    stop_stub = MagicMock()
    stop_stub.GetWorkItems.side_effect = _cancel_after_shutdown(worker)
    stubs = [first_stub, next_stub, stop_stub]
    monkeypatch.setattr("durabletask.worker.stubs.TaskHubSidecarServiceStub", lambda _: stubs.pop(0))
    await worker._async_run_loop()

    assert len(manager.submissions) == 1
    first_stream.cancelled = False
    next_stream.cancelled = False
    worker._response_stream = next_stream
    _, submission = manager.submissions[0]
    handler, cancel, request, original_stub, token = submission
    if operation == "complete":
        handler(request, original_stub, token)
        first_stub.CompleteOrchestratorTask.assert_called_once()
        assert first_stub.CompleteOrchestratorTask.call_args.args[0].completionToken == "original-token"
        first_stub.AbandonTaskOrchestratorWorkItem.assert_not_called()
    else:
        with pytest.raises(RuntimeError, match="abandonment outcome unknown"):
            cancel(request, original_stub, token)
        first_stub.CompleteOrchestratorTask.assert_not_called()
        first_stub.AbandonTaskOrchestratorWorkItem.assert_called_once()
        assert first_stub.AbandonTaskOrchestratorWorkItem.call_args.args[0].completionToken == "original-token"
    assert first_stream.cancelled
    assert not next_stream.cancelled
    channel.close.assert_not_called()


@pytest.mark.asyncio
async def test_orchestrator_delivery_failure_reconnects_live_work_item_stream(monkeypatch):
    worker = TaskHubGrpcWorker(
        channel=MagicMock(),
        concurrency_options=ConcurrencyOptions(
            maximum_concurrent_orchestration_work_items=1,
            maximum_thread_pool_workers=1,
        ),
    )
    monkeypatch.setattr(worker._shutdown, "wait", lambda timeout: False)
    cancelled = Event()

    class LiveStream:
        def __iter__(self):
            yield pb.WorkItem(
                orchestratorRequest=pb.OrchestratorRequest(instanceId="instance-id"),
                completionToken="original-token",
            )
            assert cancelled.wait(timeout=5), "orphaned dispatch left its stream open"

        def cancel(self):
            cancelled.set()

    first_stub = MagicMock()
    first_stub.GetWorkItems.return_value = LiveStream()
    first_stub.CompleteOrchestratorTask.side_effect = RuntimeError("completion outcome unknown")
    next_stub = MagicMock()
    next_stub.GetWorkItems.side_effect = _cancel_after_shutdown(worker)
    stubs = [first_stub, next_stub]
    monkeypatch.setattr("durabletask.worker.stubs.TaskHubSidecarServiceStub", lambda _: stubs.pop(0))

    await asyncio.wait_for(worker._async_run_loop(), timeout=5)

    assert cancelled.is_set()
    first_stub.CompleteOrchestratorTask.assert_called_once()
    first_stub.AbandonTaskOrchestratorWorkItem.assert_not_called()
    next_stub.GetWorkItems.assert_called_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("expire", [False, True])
async def test_settlement_reconnect_drains_siblings_once_and_ignores_late_failures(monkeypatch, caplog, expire):
    worker = TaskHubGrpcWorker(channel=MagicMock(), logger=logging.getLogger(__name__),
                               resiliency_options=GrpcWorkerResiliencyOptions(reconnect_on_unconfirmed_outcome=True))
    sibling_started = Event()
    release_sibling = Event()
    late_failure = Event()
    fresh_completion = Event()
    both_entities_settling = Event()
    first = PingingStream([
        _make_activity_work_item(),
        pb.WorkItem(entityRequest=pb.EntityBatchRequest(instanceId="@e@one"), completionToken="one"),
        pb.WorkItem(entityRequestV2=pb.EntityRequest(instanceId="@e@two"), completionToken="two"),
    ])

    def replacement_items():
        assert late_failure.wait(5)
        yield _make_activity_work_item(task_id=2, completion_token="fresh")

    replacement = PingingStream(replacement_items())
    stub = MagicMock()
    stub.GetWorkItems.side_effect = [first, replacement]
    monkeypatch.setattr("durabletask.worker.stubs.TaskHubSidecarServiceStub", lambda _: stub)
    monkeypatch.setattr("durabletask.worker.get_full_jitter_delay_seconds", lambda *a, **kw: 0)
    if expire:
        monkeypatch.setattr("durabletask.worker._SETTLEMENT_DRAIN_SECONDS", 0.05)

    def settle_activity(response):
        if response.completionToken == "fresh":
            fresh_completion.set()
            return
        sibling_started.set()
        assert release_sibling.wait(5)
        raise FakeRpcError(grpc.StatusCode.UNAVAILABLE, "activity completion unconfirmed")

    def settle_entity(_):
        if stub.CompleteEntityTask.call_count == 2:
            both_entities_settling.set()
        assert both_entities_settling.wait(5) and sibling_started.wait(5)
        raise FakeRpcError(grpc.StatusCode.UNAVAILABLE, "entity completion unconfirmed")

    stub.CompleteActivityTask.side_effect = settle_activity
    stub.CompleteEntityTask.side_effect = settle_entity
    monkeypatch.setattr(worker, "_on_activity_execution_completed",
                        lambda req: late_failure.set() if req.taskId == 1 else None)
    with worker:
        worker.start()
        try:
            await _wait_for_condition(both_entities_settling.is_set)
            if expire:
                await _wait_for_condition(lambda: worker._response_stream is replacement)
            else:
                # The dispatcher has begun draining; the sibling is still pending.
                await _wait_for_condition(lambda: "Draining the work-item stream" in caplog.text)
                assert not first.closed.is_set()
        finally:
            release_sibling.set()
        await _wait_for_condition(fresh_completion.is_set)
        assert not replacement.closed.is_set()

    assert stub.GetWorkItems.call_count == 2
    assert {c.args[0].completionToken for c in stub.CompleteEntityTask.call_args_list} == {"one", "two"}
    stub.AbandonTaskEntityWorkItem.assert_not_called()
    stub.AbandonTaskActivityWorkItem.assert_not_called()


@pytest.mark.parametrize("confirm_during_drain", [False, True])
def test_settlement_reconnect_backoff_resets_on_settlement_not_health_ping(monkeypatch, confirm_during_drain):
    worker = TaskHubGrpcWorker(channel=MagicMock(), resiliency_options=GrpcWorkerResiliencyOptions(
        reconnect_on_unconfirmed_outcome=True))
    confirmed = Event()
    healthy_started = Event()
    failure_observed = Event()
    late_started = Event()
    release_late = Event()
    late_finished = Event()
    attempts = []
    stub = MagicMock()
    ping = pb.WorkItem(healthPing=pb.HealthPing())
    failing = _make_activity_work_item()

    def second_stream():
        # A success arriving from the retired first stream must not clear
        # the replacement's backoff, even if its RPC really was accepted.
        release_late.set()
        assert late_finished.wait(5)
        yield ping
        yield failing

    streams = [
        PingingStream([ping, _make_activity_work_item(99, "late"), failing]),
        PingingStream(second_stream()),
        PingingStream([ping, _make_activity_work_item(3, "healthy"),
                       _make_activity_work_item(4, "racing-failure")]),
        PingingStream([ping, failing]),
    ]

    def complete(response):
        if response.completionToken == "late":
            late_started.set()
            assert release_late.wait(5)
            return
        if response.completionToken == "healthy":
            healthy_started.set()
            if confirm_during_drain:
                assert failure_observed.wait(5)
            return
        assert late_started.wait(5)
        if response.completionToken == "racing-failure":
            assert (healthy_started if confirm_during_drain else confirmed).wait(5)
        raise FakeRpcError(grpc.StatusCode.UNAVAILABLE, "unconfirmed completion")

    def get_stream(_):
        if len(streams) == 2:
            # Only the first stream needs to time out on its surviving handler.
            monkeypatch.setattr("durabletask.worker._SETTLEMENT_DRAIN_SECONDS", 5)
        if streams:
            return streams.pop(0)
        return _cancel_after_shutdown(worker)()

    def backoff(attempt, **_):
        attempts.append(attempt)
        return 0

    stub.GetWorkItems.side_effect = get_stream
    stub.CompleteActivityTask.side_effect = complete
    monkeypatch.setattr("durabletask.worker.stubs.TaskHubSidecarServiceStub", lambda _: stub)
    monkeypatch.setattr("durabletask.worker.get_full_jitter_delay_seconds", backoff)
    monkeypatch.setattr("durabletask.worker._SETTLEMENT_DRAIN_SECONDS", 0.05)

    def finished(req):
        if req.taskId == 99:
            late_finished.set()
        elif req.taskId == 3:
            confirmed.set()
        elif req.taskId == 4:
            failure_observed.set()

    monkeypatch.setattr(worker, "_on_activity_execution_completed", finished)

    with worker:
        worker.start()
        assert worker._shutdown.wait(5), "did not reconnect after repeated settlement failures"

    assert confirmed.is_set()
    assert attempts == ([1, 2, 3, 1] if confirm_during_drain else [1, 2, 1, 2])


@pytest.mark.parametrize("winner", ["heartbeat", "settlement", "shutdown-during-drain"])
def test_heartbeat_and_settlement_arbitrate_before_cancelling_transport(monkeypatch, winner):
    heartbeat = 0.15
    worker = TaskHubGrpcWorker(channel=MagicMock(), resiliency_options=GrpcWorkerResiliencyOptions(
        reconnect_on_unconfirmed_outcome=True, silent_disconnect_timeout_seconds=heartbeat))
    sibling_running = Event()
    allow_sibling = Event()
    failure_running = Event()
    fail = Event()
    failure_finished = Event()
    read_pending = Event()
    return_delivery = Event()
    delivery_returned = Event()
    read_again = Event()
    closed = Event()
    replacement_opened = Event()

    class Stream:
        def __iter__(self):
            yield _make_activity_work_item(1, "sibling")
            yield _make_activity_work_item(2, "failure")
            while not (sibling_running.is_set() and failure_running.is_set()):
                if closed.wait(0.01):
                    return
                yield pb.WorkItem(healthPing=pb.HealthPing())
            read_pending.set()
            if winner != "heartbeat":
                fail.set()
            assert return_delivery.wait(5)
            if not closed.is_set():
                delivery_returned.set()
                yield _make_activity_work_item(3, "not-admitted")
                read_again.set()
                assert closed.wait(5)

        def cancel(self):
            closed.set()
            return_delivery.set()

    def complete(response):
        if response.completionToken == "sibling":
            sibling_running.set()
            assert allow_sibling.wait(5)
        elif response.completionToken == "failure":
            failure_running.set()
            assert fail.wait(5)
            raise FakeRpcError(grpc.StatusCode.UNAVAILABLE, "settlement failed")

    def streams():
        yield Stream()
        replacement_opened.set()
        yield PingingStream([])

    classify = worker._classify_stream_outcome

    def classify_after_failure(*, saw_message, timed_out):
        if timed_out and winner == "heartbeat":
            # Deliver the settlement failure after expiry but before the
            # dispatcher acts on it. It must not delay transport cancellation.
            fail.set()
            assert failure_finished.wait(5)
        return classify(saw_message=saw_message, timed_out=timed_out)

    stub = MagicMock()
    stub.GetWorkItems.side_effect = streams()
    stub.CompleteActivityTask.side_effect = complete
    monkeypatch.setattr(worker, "_classify_stream_outcome", classify_after_failure)
    monkeypatch.setattr(worker, "_on_activity_execution_completed",
                        lambda req: failure_finished.set() if req.taskId == 2 else None)
    monkeypatch.setattr("durabletask.worker.stubs.TaskHubSidecarServiceStub", lambda _: stub)
    monkeypatch.setattr("durabletask.worker.get_full_jitter_delay_seconds", lambda *a, **kw: 0)

    stop_thread = None
    with worker:
        worker.start()
        try:
            assert read_pending.wait(5)
            if winner == "heartbeat":
                assert replacement_opened.wait(3), "silent stream waited for the still-running sibling"
                assert closed.is_set()
            else:
                assert failure_finished.wait(5)
                assert not closed.wait(heartbeat * 2), "heartbeat cancelled the pending transport read"
                if winner == "settlement":
                    return_delivery.set()
                    assert delivery_returned.wait(5)
                    allow_sibling.set()
                    assert replacement_opened.wait(3)
                    assert not read_again.is_set()
                else:
                    # stop() must cancel the transport before waiting for handlers.
                    stop_thread = Thread(target=worker.stop)
                    stop_thread.start()
                    assert closed.wait(3)
        finally:
            fail.set()
            allow_sibling.set()
            return_delivery.set()
            if stop_thread is not None:
                stop_thread.join(timeout=5)
                assert not stop_thread.is_alive()

    assert stub.GetWorkItems.call_count == (1 if winner == "shutdown-during-drain" else 2)
    assert {call.args[0].completionToken for call in stub.CompleteActivityTask.call_args_list} == {"sibling", "failure"}


def test_saturated_executor_does_not_start_queued_delivery_on_retired_stream(monkeypatch):
    channel = MagicMock()
    worker = TaskHubGrpcWorker(
        concurrency_options=ConcurrencyOptions(maximum_thread_pool_workers=1),
        resiliency_options=GrpcWorkerResiliencyOptions(reconnect_on_unconfirmed_outcome=True))
    queued = Event()
    reconnected = Event()
    completed = Event()
    executions = []

    def test_activity(ctx, _):
        executions.append(ctx.task_id)
        return "done"

    worker.add_activity(test_activity)
    manager = worker._async_worker_manager
    submit = manager.submit_activity

    def submit_activity(handler, cancel, req, stub, token):
        submit(handler, cancel, req, stub, token)
        if token == "queued":
            queued.set()

    def hold_executor(req):
        if req.taskId == 1:
            assert reconnected.wait(5)

    first = PingingStream([
        _make_activity_work_item(1, "failed"), _make_activity_work_item(2, "queued")])
    replacement = PingingStream([_make_activity_work_item(2, "fresh")])
    stub = MagicMock()

    def get_stream(_):
        if first.closed.is_set():
            reconnected.set()
            return replacement
        return first

    def complete(response):
        if response.completionToken == "failed":
            assert queued.wait(5)
            raise FakeRpcError(grpc.StatusCode.UNAVAILABLE, "completion unconfirmed")
        if response.completionToken == "fresh":
            completed.set()

    stub.GetWorkItems.side_effect = get_stream
    stub.CompleteActivityTask.side_effect = complete
    monkeypatch.setattr(manager, "submit_activity", submit_activity)
    monkeypatch.setattr(worker, "_on_activity_execution_completed", hold_executor)
    monkeypatch.setattr("durabletask.worker.shared.get_grpc_channel", lambda *a, **kw: channel)
    monkeypatch.setattr("durabletask.worker.stubs.TaskHubSidecarServiceStub", lambda _: stub)
    monkeypatch.setattr("durabletask.worker._SETTLEMENT_DRAIN_SECONDS", 0.05)
    monkeypatch.setattr("durabletask.worker.get_full_jitter_delay_seconds", lambda *a, **kw: 0)

    with worker:
        worker.start()
        assert completed.wait(5)

    assert executions == [1, 2]
    assert [c.args[0].completionToken for c in stub.CompleteActivityTask.call_args_list] == ["failed", "fresh"]
    stub.AbandonTaskActivityWorkItem.assert_not_called()
    channel.close.assert_called_once()


def test_generic_worker_keeps_stream_after_unconfirmed_activity_completion(monkeypatch):
    worker = TaskHubGrpcWorker(channel=MagicMock())
    first_finished = Event()
    second_completed = Event()

    def deliveries():
        yield _make_activity_work_item()
        assert first_finished.wait(5)
        yield _make_activity_work_item(task_id=2, completion_token="unrelated")

    def complete(response):
        if response.taskId == 1:
            raise FakeRpcError(grpc.StatusCode.UNAVAILABLE, "completion unconfirmed")
        second_completed.set()

    stream = PingingStream(deliveries())
    stub = MagicMock()
    stub.GetWorkItems.return_value = stream
    stub.CompleteActivityTask.side_effect = complete
    monkeypatch.setattr("durabletask.worker.stubs.TaskHubSidecarServiceStub", lambda _: stub)
    monkeypatch.setattr(worker, "_on_activity_execution_completed", lambda _: first_finished.set())

    with worker:
        worker.start()
        assert second_completed.wait(5)
        assert not stream.closed.is_set()
        stub.GetWorkItems.assert_called_once()
        stub.AbandonTaskActivityWorkItem.assert_not_called()


@pytest.mark.asyncio
async def test_worker_uses_reconnect_backoff_helper_after_connection_failure(monkeypatch):
    worker = TaskHubGrpcWorker(
        resiliency_options=GrpcWorkerResiliencyOptions(
            reconnect_backoff_base_seconds=1.5,
            reconnect_backoff_cap_seconds=9.0,
        )
    )
    worker._async_worker_manager = DummyWorkerManager()

    wait_calls = []

    def shutdown_wait(timeout):
        wait_calls.append(timeout)
        return False

    monkeypatch.setattr(worker._shutdown, "wait", shutdown_wait)

    delay_calls = []

    def fake_delay(attempt, *, base_seconds, cap_seconds):
        delay_calls.append((attempt, base_seconds, cap_seconds))
        return 0.75

    channel = MagicMock(name="channel-1")
    stub_channels = []
    first_stub = MagicMock()
    first_stub.Hello.side_effect = FakeRpcError(
        grpc.StatusCode.UNAVAILABLE,
        "connect failed",
    )
    second_stub = MagicMock()
    second_stub.GetWorkItems.side_effect = _cancel_after_shutdown(worker)
    stubs = [first_stub, second_stub]

    def create_stub(current_channel):
        stub_channels.append(current_channel)
        return stubs.pop(0)

    monkeypatch.setattr("durabletask.worker.get_full_jitter_delay_seconds", fake_delay)
    monkeypatch.setattr("durabletask.worker.shared.get_grpc_channel", lambda *args, **kwargs: channel)
    monkeypatch.setattr("durabletask.worker.stubs.TaskHubSidecarServiceStub", create_stub)

    await worker._async_run_loop()

    assert delay_calls == [(1, 1.5, 9.0)]
    assert wait_calls == [0.75]
    assert stub_channels == [channel, channel]
    channel.close.assert_called_once()


@pytest.mark.asyncio
async def test_worker_never_replaces_caller_owned_channel_during_transport_failures(monkeypatch):
    provided_channel = MagicMock(name="provided-channel")
    worker = TaskHubGrpcWorker(
        channel=provided_channel,
        resiliency_options=GrpcWorkerResiliencyOptions(channel_recreate_failure_threshold=1),
    )
    worker._async_worker_manager = DummyWorkerManager()
    monkeypatch.setattr(worker._shutdown, "wait", lambda timeout: False)

    stub_channels = []
    stubs = [
        MagicMock(GetWorkItems=MagicMock(return_value=FakeResponseStream(error=FakeRpcError(
            grpc.StatusCode.UNAVAILABLE,
            "transport failure",
        )))),
        MagicMock(GetWorkItems=MagicMock(side_effect=_cancel_after_shutdown(worker))),
    ]

    def create_stub(channel):
        stub_channels.append(channel)
        return stubs.pop(0)

    monkeypatch.setattr(
        "durabletask.worker.shared.get_grpc_channel",
        lambda *args, **kwargs: pytest.fail("SDK channel factory should not run for caller-owned channels"),
    )
    monkeypatch.setattr("durabletask.worker.stubs.TaskHubSidecarServiceStub", create_stub)

    await worker._async_run_loop()

    assert stub_channels == [provided_channel, provided_channel]
    provided_channel.close.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("work_item", "expected_submissions"),
    [
        (pb.WorkItem(healthPing=pb.HealthPing()), 0),
        (_make_activity_work_item(), 1),
    ],
)
async def test_worker_received_messages_reset_failure_tracker(monkeypatch, work_item, expected_submissions):
    worker = TaskHubGrpcWorker(
        resiliency_options=GrpcWorkerResiliencyOptions(
            channel_recreate_failure_threshold=2,
            silent_disconnect_timeout_seconds=5.0,
        )
    )
    worker_manager = DummyWorkerManager()
    worker._async_worker_manager = worker_manager
    monkeypatch.setattr(worker._shutdown, "wait", lambda timeout: False)

    created_channels = []

    def get_grpc_channel(*args, **kwargs):
        channel = MagicMock(name=f"channel-{len(created_channels) + 1}")
        created_channels.append(channel)
        return channel

    stubs = [
        MagicMock(GetWorkItems=MagicMock(return_value=FakeResponseStream(error=FakeRpcError(
            grpc.StatusCode.UNAVAILABLE,
            "first transport failure",
        )))),
        MagicMock(GetWorkItems=MagicMock(return_value=FakeResponseStream(
            items=[work_item],
            error=FakeRpcError(grpc.StatusCode.UNAVAILABLE, "second transport failure"),
        ))),
        MagicMock(GetWorkItems=MagicMock(side_effect=_cancel_after_shutdown(worker))),
    ]

    monkeypatch.setattr("durabletask.worker.shared.get_grpc_channel", get_grpc_channel)
    monkeypatch.setattr(
        "durabletask.worker.stubs.TaskHubSidecarServiceStub",
        lambda channel: stubs.pop(0),
    )

    await worker._async_run_loop()

    assert len(created_channels) == 1
    assert len(worker_manager.submissions) == expected_submissions
