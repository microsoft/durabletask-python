# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Tests for how the worker runs ``async def`` activities: on an event loop of
their own, with blocking calls in the worker's thread pool, and with an explicit
outcome when they are cancelled."""

import asyncio
import json
import queue
import threading
from collections.abc import Iterator
from typing import Any
from unittest.mock import MagicMock

import pytest
from google.protobuf import wrappers_pb2

import durabletask.internal.orchestrator_service_pb2 as pb
from durabletask.serialization import JsonDataConverter
from durabletask.worker import (
    ConcurrencyOptions,
    TaskHubGrpcWorker,
    _SettlementTrackingStub,
    _WorkItemStreamRecovery,
)

TIMEOUT = 5.0


class RecordingStub:
    """Records completions and abandonments, optionally blocking completions until released."""

    def __init__(self, block_completions: bool = False):
        self.completed: list[pb.ActivityResponse] = []
        self.abandoned: list[pb.AbandonActivityTaskRequest] = []
        self.completion_threads: list[str] = []
        self.completion_started = threading.Event()
        self.allow_completion = threading.Event()
        if not block_completions:
            self.allow_completion.set()

    def CompleteActivityTask(self, response: pb.ActivityResponse) -> None:
        self.completion_threads.append(threading.current_thread().name)
        self.completion_started.set()
        assert self.allow_completion.wait(TIMEOUT)
        self.completed.append(response)

    def AbandonTaskActivityWorkItem(self, request: pb.AbandonActivityTaskRequest) -> None:
        self.abandoned.append(request)


@pytest.fixture
def make_worker() -> Iterator[Any]:
    workers: list[TaskHubGrpcWorker] = []

    def make(**kwargs: Any) -> TaskHubGrpcWorker:
        worker = TaskHubGrpcWorker(**kwargs)
        workers.append(worker)
        return worker

    yield make
    for worker in workers:
        worker._async_activity_loop.stop()


def _activity_request(name: str, value: Any = None) -> pb.ActivityRequest:
    return pb.ActivityRequest(
        name=name,
        taskId=1,
        orchestrationInstance=pb.OrchestrationInstance(instanceId="instance-1"),
        input=wrappers_pb2.StringValue(value=json.dumps(value)),
    )


def _activity_loop(worker: TaskHubGrpcWorker) -> asyncio.AbstractEventLoop:
    return worker._async_activity_loop._get_loop()


def test_async_activity_runs_while_dispatch_loop_is_blocked(make_worker):
    """The activity doesn't need the worker's loop, so a blocking reconnect can't stall it."""
    async def fetch(_ctx, value):
        await asyncio.sleep(0.01)  # needs a running loop to resume
        return value

    worker = make_worker()
    worker.add_activity(fetch)
    stub = RecordingStub()

    async def run():
        execution = asyncio.create_task(
            worker._execute_activity_async(_activity_request("fetch", "hello"), stub, "token")
        )
        await asyncio.sleep(0)  # let the activity start
        # Block this loop, as a synchronous reconnect would. The activity must
        # still finish and report its result meanwhile.
        assert stub.completion_started.wait(TIMEOUT)
        await execution

    asyncio.run(run())

    assert [r.result.value for r in stub.completed] == [json.dumps("hello")]


def test_cancelled_error_raised_by_activity_is_reported_as_failure(make_worker):
    """A CancelledError from the activity's own code fails the activity; the worker isn't cancelled."""
    async def awaits_cancelled_future(_ctx, _value):
        future = asyncio.get_running_loop().create_future()
        future.cancel()
        await future

    worker = make_worker()
    worker.add_activity(awaits_cancelled_future)
    stub = RecordingStub()

    asyncio.run(worker._execute_activity_async(
        _activity_request("awaits_cancelled_future"), stub, "token"))

    assert stub.abandoned == []
    assert len(stub.completed) == 1
    assert stub.completed[0].failureDetails.errorType == "asyncio.exceptions.CancelledError"


def test_cancelled_async_activity_abandons_its_work_item(make_worker):
    """Cancelling a running activity hands its work item back, then propagates the cancellation."""
    started = threading.Event()
    stopped = threading.Event()

    async def waits_forever(_ctx, _value):
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            stopped.set()

    worker = make_worker()
    worker.add_activity(waits_forever)
    stub = RecordingStub()

    async def run():
        execution = asyncio.create_task(
            worker._execute_activity_async(_activity_request("waits_forever"), stub, "token")
        )
        await asyncio.to_thread(started.wait, TIMEOUT)
        execution.cancel()
        with pytest.raises(asyncio.CancelledError):
            await execution
        # The call returns only once the work item has been handed back.
        assert stopped.is_set()
        assert [r.completionToken for r in stub.abandoned] == ["token"]

    asyncio.run(run())

    assert stub.completed == []


def test_cancellation_during_completion_waits_for_it_and_does_not_abandon(make_worker):
    """A completion already sent can't be withdrawn: wait for it instead of also abandoning."""
    async def echo(_ctx, value):
        return value

    worker = make_worker()
    worker.add_activity(echo)
    stub = RecordingStub(block_completions=True)

    async def run():
        execution = asyncio.create_task(
            worker._execute_activity_async(_activity_request("echo", "hello"), stub, "token")
        )
        await asyncio.to_thread(stub.completion_started.wait, TIMEOUT)
        execution.cancel()
        await asyncio.sleep(0.05)
        assert not execution.done()  # still waiting for the completion RPC
        stub.allow_completion.set()
        with pytest.raises(asyncio.CancelledError):
            await execution

    asyncio.run(run())

    assert [r.result.value for r in stub.completed] == [json.dumps("hello")]
    assert stub.abandoned == []


def _track_settlements(stub: Any) -> tuple[_SettlementTrackingStub, _WorkItemStreamRecovery]:
    """Wraps ``stub`` like a worker that reconnects on unconfirmed outcomes does."""
    recovery = _WorkItemStreamRecovery(queue.Queue(), 0)
    return _SettlementTrackingStub(stub, recovery), recovery


def test_undelivered_result_is_raised_for_the_manager_to_abandon(make_worker, monkeypatch):
    """If the completion RPC was never attempted, the manager must get to abandon the work item."""
    async def echo(_ctx, value):
        return value

    worker = make_worker()
    worker.add_activity(echo)
    worker._payload_store = MagicMock()
    monkeypatch.setattr("durabletask.worker.payload_helpers.deexternalize_payloads", MagicMock())
    monkeypatch.setattr("durabletask.worker.payload_helpers.externalize_payloads",
                        MagicMock(side_effect=RuntimeError("upload failed")))
    stub = MagicMock()
    tracked, recovery = _track_settlements(stub)

    with pytest.raises(RuntimeError, match="upload failed"):
        asyncio.run(worker._execute_activity_async(_activity_request("echo", "hello"), tracked, "token"))

    stub.CompleteActivityTask.assert_not_called()
    stub.AbandonTaskActivityWorkItem.assert_not_called()  # left to the manager
    assert not recovery.draining


def test_cancellation_while_delivery_fails_before_the_rpc_abandons(make_worker, monkeypatch):
    """The manager doesn't abandon cancelled work items, so the activity's runner does."""
    async def echo(_ctx, value):
        return value

    uploading = threading.Event()
    fail_upload = threading.Event()

    def externalize(*_args: Any, **_kwargs: Any) -> None:
        uploading.set()
        assert fail_upload.wait(TIMEOUT)
        raise RuntimeError("upload failed")

    worker = make_worker()
    worker.add_activity(echo)
    worker._payload_store = MagicMock()
    monkeypatch.setattr("durabletask.worker.payload_helpers.deexternalize_payloads", MagicMock())
    monkeypatch.setattr("durabletask.worker.payload_helpers.externalize_payloads", externalize)
    stub = MagicMock()
    tracked, _ = _track_settlements(stub)

    async def run():
        execution = asyncio.create_task(
            worker._execute_activity_async(_activity_request("echo", "hello"), tracked, "token"))
        assert await asyncio.to_thread(uploading.wait, TIMEOUT)
        execution.cancel()
        await asyncio.sleep(0.05)
        fail_upload.set()
        with pytest.raises(asyncio.CancelledError):
            await execution

    asyncio.run(run())

    stub.CompleteActivityTask.assert_not_called()
    stub.AbandonTaskActivityWorkItem.assert_called_once()


def test_unconfirmed_completion_requests_stream_recovery_without_abandoning(make_worker):
    """Once attempted, a failed completion may have been accepted: reconnect, don't abandon."""
    async def echo(_ctx, value):
        return value

    worker = make_worker()
    worker.add_activity(echo)
    stub = MagicMock()
    stub.CompleteActivityTask.side_effect = RuntimeError("response lost")
    tracked, recovery = _track_settlements(stub)

    asyncio.run(worker._execute_activity_async(_activity_request("echo", "hello"), tracked, "token"))

    stub.AbandonTaskActivityWorkItem.assert_not_called()
    assert recovery.draining


def test_blocking_calls_are_bounded_by_the_worker_thread_pool(make_worker):
    """Completions run in the worker's thread pool, not in an event loop's default executor."""
    async def echo(_ctx, value):
        return value

    worker = make_worker(concurrency_options=ConcurrencyOptions(maximum_thread_pool_workers=1))
    worker.add_activity(echo)
    stub = RecordingStub(block_completions=True)

    async def run():
        executions = [
            asyncio.create_task(
                worker._execute_activity_async(_activity_request("echo", i), stub, "token"))
            for i in range(8)
        ]
        await asyncio.to_thread(stub.completion_started.wait, TIMEOUT)
        await asyncio.sleep(0.05)
        # The pool's single thread is busy: the other completions wait for it...
        assert len(stub.completion_threads) == 1
        # ...while the default executors stay free: this loop's, which receives
        # work items, and the activity loop's, which resolves host names.
        assert await asyncio.wait_for(
            asyncio.get_running_loop().run_in_executor(None, lambda: "free"), TIMEOUT
        ) == "free"
        lookup = asyncio.run_coroutine_threadsafe(
            _activity_loop(worker).getaddrinfo("localhost", 80), _activity_loop(worker))
        assert await asyncio.wait_for(asyncio.wrap_future(lookup), TIMEOUT)
        stub.allow_completion.set()
        await asyncio.gather(*executions)

    asyncio.run(run())

    assert len(stub.completed) == 8
    assert all(name.startswith("DurableTask") for name in stub.completion_threads)


class _BlockingConverter(JsonDataConverter):
    """Serializes on the calling thread, blocking until released."""

    def __init__(self):
        super().__init__()
        self.serialize_started = threading.Event()
        self.allow_serialize = threading.Event()
        self.threads: list[str] = []

    def deserialize(self, data, target_type=None):
        self.threads.append(threading.current_thread().name)
        return super().deserialize(data, target_type)

    def serialize(self, obj):
        self.threads.append(threading.current_thread().name)
        if obj == "result":
            self.serialize_started.set()
            assert self.allow_serialize.wait(TIMEOUT)
        return super().serialize(obj)


def test_payload_conversion_runs_off_the_activity_loop(make_worker):
    """A slow conversion of one activity's payload doesn't stall the loop other activities run on."""
    async def produce(_ctx, _value):
        return "result"

    converter = _BlockingConverter()
    worker = make_worker(data_converter=converter)
    worker.add_activity(produce)
    stub = RecordingStub()

    async def run():
        execution = asyncio.create_task(
            worker._execute_activity_async(_activity_request("produce", "input"), stub, "token")
        )
        await asyncio.to_thread(converter.serialize_started.wait, TIMEOUT)
        # The result is being serialized: the activity loop must still respond.
        probe = asyncio.run_coroutine_threadsafe(asyncio.sleep(0), _activity_loop(worker))
        await asyncio.wait_for(asyncio.wrap_future(probe), TIMEOUT)
        converter.allow_serialize.set()
        await execution

    asyncio.run(run())

    assert [r.result.value for r in stub.completed] == [json.dumps("result")]
    assert converter.threads and all(name.startswith("DurableTask") for name in converter.threads)


def test_activity_loop_restarts_after_stop(make_worker):
    """The loop stops with the worker's run and starts again with the next activity."""
    async def echo(_ctx, value):
        return value

    worker = make_worker()
    worker.add_activity(echo)
    stub = RecordingStub()

    asyncio.run(worker._execute_activity_async(_activity_request("echo", "first"), stub, "token"))
    worker._async_activity_loop.stop()
    asyncio.run(worker._execute_activity_async(_activity_request("echo", "second"), stub, "token"))

    assert [r.result.value for r in stub.completed] == [json.dumps("first"), json.dumps("second")]
