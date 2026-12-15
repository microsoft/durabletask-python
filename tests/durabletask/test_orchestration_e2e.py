# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

import asyncio
import json
import threading
import time
from datetime import timedelta
import uuid

import pytest

from durabletask import client, task, worker
import durabletask.history as history
from durabletask.testing import create_test_backend

from tests.durabletask._port_utils import find_free_port

PORT = find_free_port()
HOST = f"localhost:{PORT}"


@pytest.fixture(autouse=True)
def backend():
    """Create an in-memory backend for testing."""
    b = create_test_backend(port=PORT)
    yield b
    b.stop()
    b.reset()


def test_empty_orchestration():

    invoked = False

    def empty_orchestrator(ctx: task.OrchestrationContext, _):
        nonlocal invoked  # don't do this in a real app!
        invoked = True

    with worker.TaskHubGrpcWorker(host_address=HOST) as w:
        w.add_orchestrator(empty_orchestrator)
        w.start()

        with client.TaskHubGrpcClient(host_address=HOST) as c:
            id = c.schedule_new_orchestration(empty_orchestrator, tags={'Tagged': 'true'})
            state = c.wait_for_orchestration_completion(id, timeout=30)

    assert invoked
    assert state is not None
    assert state.name == task.get_name(empty_orchestrator)
    assert state.instance_id == id
    assert state.failure_details is None
    assert state.runtime_status == client.OrchestrationStatus.COMPLETED
    assert state.serialized_input is None
    assert state.serialized_output is None
    assert state.serialized_custom_status is None


def test_activity_sequence():

    def plus_one(_: task.ActivityContext, input: int) -> int:
        return input + 1

    def sequence(ctx: task.OrchestrationContext, start_val: int):
        numbers = [start_val]
        current = start_val
        for _ in range(10):
            current = yield ctx.call_activity(plus_one, input=current, tags={'Activity': 'PlusOne'})
            numbers.append(current)
        return numbers

    with worker.TaskHubGrpcWorker(host_address=HOST) as w:
        w.add_orchestrator(sequence)
        w.add_activity(plus_one)
        w.start()

        with client.TaskHubGrpcClient(host_address=HOST) as task_hub_client:
            id = task_hub_client.schedule_new_orchestration(sequence, input=1, tags={'Orchestration': 'Sequence'})
            state = task_hub_client.wait_for_orchestration_completion(
                id, timeout=30)

    assert state is not None
    assert state.name == task.get_name(sequence)
    assert state.instance_id == id
    assert state.runtime_status == client.OrchestrationStatus.COMPLETED
    assert state.failure_details is None
    assert state.serialized_input == json.dumps(1)
    assert state.serialized_output == json.dumps([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11])
    assert state.serialized_custom_status is None


@pytest.mark.parametrize("pattern, expected, invocations", [
    ("shared", [["A", "B"], ["A", "C"]], ["A", "B", "C"]),
    ("duplicate", ["V", "V"], ["V"]),
    ("precompleted_duplicate", ["V", "V"], ["V"]),
    ("distinct", ["A", "B", "C"], ["A", "B", "C"]),
    ("nested_disjoint", [["A", "B"], ["C"]], ["A", "B", "C"]),
])
def test_task_composition_executes_each_activity_once(pattern, expected, invocations):
    calls: list[str] = []
    lock = threading.Lock()

    def echo(_: task.ActivityContext, value: str) -> str:
        with lock:
            calls.append(value)
        return value

    def orchestrator(ctx: task.OrchestrationContext, _):
        if pattern in ("duplicate", "precompleted_duplicate"):
            work = ctx.call_activity(echo, input="V")
            if pattern == "precompleted_duplicate":
                yield work
            return (yield task.when_all([work, work]))

        a = ctx.call_activity(echo, input="A")
        b = ctx.call_activity(echo, input="B")
        c = ctx.call_activity(echo, input="C")
        if pattern == "shared":
            left = task.when_all([a, b])
            right = task.when_all([a, c])
            return (yield task.when_all([left, right]))
        if pattern == "nested_disjoint":
            return (yield task.when_all([task.when_all([a, b]), task.when_all([c])]))
        return (yield task.when_all([a, b, c]))

    with worker.TaskHubGrpcWorker(host_address=HOST) as w:
        w.add_orchestrator(orchestrator)
        w.add_activity(echo)
        w.start()
        with client.TaskHubGrpcClient(host_address=HOST) as c:
            instance_id = c.schedule_new_orchestration(orchestrator)
            state = c.wait_for_orchestration_completion(instance_id, timeout=10)
            committed_history = c.get_orchestration_history(instance_id)

    assert state is not None
    assert state.runtime_status == client.OrchestrationStatus.COMPLETED
    assert state.serialized_output == json.dumps(expected)
    assert sorted(calls) == invocations
    assert sum(isinstance(event, history.TaskScheduledEvent)
               for event in committed_history) == len(invocations)
    assert sum(isinstance(event, history.TaskCompletedEvent)
               for event in committed_history) == len(invocations)


def test_activity_error_handling():

    def throw(_: task.ActivityContext, input: int) -> int:
        raise RuntimeError("Kah-BOOOOM!!!")

    compensation_counter = 0

    def increment_counter(ctx, _):
        nonlocal compensation_counter
        compensation_counter += 1

    def orchestrator(ctx: task.OrchestrationContext, input: int):
        error_msg = ""
        try:
            yield ctx.call_activity(throw, input=input)
        except task.TaskFailedError as e:
            error_msg = e.details.message

            # compensating actions
            yield ctx.call_activity(increment_counter)
            yield ctx.call_activity(increment_counter)

        return error_msg

    with worker.TaskHubGrpcWorker(host_address=HOST) as w:
        w.add_orchestrator(orchestrator)
        w.add_activity(throw)
        w.add_activity(increment_counter)
        w.start()

        with client.TaskHubGrpcClient(host_address=HOST) as task_hub_client:
            id = task_hub_client.schedule_new_orchestration(orchestrator, input=1)
            state = task_hub_client.wait_for_orchestration_completion(id, timeout=30)

    assert state is not None
    assert state.name == task.get_name(orchestrator)
    assert state.instance_id == id
    assert state.runtime_status == client.OrchestrationStatus.COMPLETED
    assert state.serialized_output == json.dumps("Kah-BOOOOM!!!")
    assert state.failure_details is None
    assert state.serialized_custom_status is None
    assert compensation_counter == 2


def test_async_activity_sequence():

    async def plus_one(_: task.ActivityContext, input: int) -> int:
        await asyncio.sleep(0)
        return input + 1

    def sequence(ctx: task.OrchestrationContext, start_val: int):
        numbers = [start_val]
        current = start_val
        for _ in range(10):
            current = yield ctx.call_activity(plus_one, input=current)
            numbers.append(current)
        return numbers

    with worker.TaskHubGrpcWorker(host_address=HOST) as w:
        w.add_orchestrator(sequence)
        w.add_activity(plus_one)
        w.start()

        with client.TaskHubGrpcClient(host_address=HOST) as task_hub_client:
            id = task_hub_client.schedule_new_orchestration(sequence, input=1)
            state = task_hub_client.wait_for_orchestration_completion(
                id, timeout=30)

    assert state is not None
    assert state.runtime_status == client.OrchestrationStatus.COMPLETED
    assert state.failure_details is None
    assert state.serialized_output == json.dumps([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11])


def test_async_activity_error_handling():

    async def throw(_: task.ActivityContext, input: int) -> int:
        await asyncio.sleep(0)
        raise RuntimeError("Kah-BOOOOM!!!")

    def orchestrator(ctx: task.OrchestrationContext, input: int):
        try:
            yield ctx.call_activity(throw, input=input)
        except task.TaskFailedError as e:
            return e.details.message

    with worker.TaskHubGrpcWorker(host_address=HOST) as w:
        w.add_orchestrator(orchestrator)
        w.add_activity(throw)
        w.start()

        with client.TaskHubGrpcClient(host_address=HOST) as task_hub_client:
            id = task_hub_client.schedule_new_orchestration(orchestrator, input=1)
            state = task_hub_client.wait_for_orchestration_completion(id, timeout=30)

    assert state is not None
    assert state.runtime_status == client.OrchestrationStatus.COMPLETED
    assert state.serialized_output == json.dumps("Kah-BOOOOM!!!")


def test_async_orchestrator_fans_out_async_activities():

    async def double(_: task.ActivityContext, input: int) -> int:
        await asyncio.sleep(0)
        return input * 2

    async def fan_out(ctx: task.AsyncOrchestrationContext, count: int) -> list[int]:
        return await asyncio.gather(*(ctx.call_activity(double, input=i) for i in range(count)))

    with worker.TaskHubGrpcWorker(host_address=HOST) as w:
        w.add_orchestrator(fan_out)
        w.add_activity(double)
        w.start()

        with client.TaskHubGrpcClient(host_address=HOST) as task_hub_client:
            id = task_hub_client.schedule_new_orchestration(fan_out, input=5)
            state = task_hub_client.wait_for_orchestration_completion(id, timeout=30)

    assert state is not None
    assert state.runtime_status == client.OrchestrationStatus.COMPLETED
    assert state.failure_details is None
    assert state.serialized_output == json.dumps([0, 2, 4, 6, 8])


def test_async_activities_do_not_occupy_thread_pool():
    """Async activities run concurrently on one event loop, even with a single pool thread."""
    activity_count = 5
    # Every activity must be in flight at once to pass the barrier: run one after the other on
    # the single pool thread, the first would wait for the others until its timeout.
    all_in_flight = asyncio.Barrier(activity_count)
    activity_threads: set[int] = set()

    async def wait_for_the_others(_: task.ActivityContext, _input) -> None:
        activity_threads.add(threading.get_ident())
        await asyncio.wait_for(all_in_flight.wait(), timeout=10)

    def fan_out(ctx: task.OrchestrationContext, _):
        yield task.when_all([ctx.call_activity(wait_for_the_others) for _ in range(activity_count)])

    options = worker.ConcurrencyOptions(
        maximum_concurrent_activity_work_items=activity_count,
        maximum_thread_pool_workers=1,
    )
    with worker.TaskHubGrpcWorker(host_address=HOST, concurrency_options=options) as w:
        w.add_orchestrator(fan_out)
        w.add_activity(wait_for_the_others)
        w.start()

        with client.TaskHubGrpcClient(host_address=HOST) as task_hub_client:
            id = task_hub_client.schedule_new_orchestration(fan_out)
            state = task_hub_client.wait_for_orchestration_completion(id, timeout=30)

    assert state is not None
    assert state.runtime_status == client.OrchestrationStatus.COMPLETED
    assert state.failure_details is None
    assert len(activity_threads) == 1


def test_get_orchestration_history():

    def plus_one(_: task.ActivityContext, input: int) -> int:
        return input + 1

    def simple(ctx: task.OrchestrationContext, value: int):
        result = yield ctx.call_activity(plus_one, input=value)
        return result

    with worker.TaskHubGrpcWorker(host_address=HOST) as w:
        w.add_orchestrator(simple)
        w.add_activity(plus_one)
        w.start()

        with client.TaskHubGrpcClient(host_address=HOST) as task_hub_client:
            instance_id = task_hub_client.schedule_new_orchestration(simple, input=1)
            state = task_hub_client.wait_for_orchestration_completion(instance_id, timeout=30)
            events = task_hub_client.get_orchestration_history(instance_id)

    assert state is not None
    assert len(events) > 0
    assert any(isinstance(event, history.ExecutionStartedEvent) for event in events)
    assert any(isinstance(event, history.TaskScheduledEvent) for event in events)
    assert any(isinstance(event, history.TaskCompletedEvent) for event in events)


def test_sub_orchestration_fan_out():
    threadLock = threading.Lock()
    activity_counter = 0

    def increment(ctx, _):
        with threadLock:
            nonlocal activity_counter
            activity_counter += 1

    def orchestrator_child(ctx: task.OrchestrationContext, activity_count: int):
        for _ in range(activity_count):
            yield ctx.call_activity(increment)

    def parent_orchestrator(ctx: task.OrchestrationContext, count: int):
        # Fan out to multiple sub-orchestrations
        tasks = []
        for _ in range(count):
            tasks.append(ctx.call_sub_orchestrator(
                orchestrator_child, input=3))
        # Wait for all sub-orchestrations to complete
        yield task.when_all(tasks)

    with worker.TaskHubGrpcWorker(host_address=HOST) as w:
        w.add_activity(increment)
        w.add_orchestrator(orchestrator_child)
        w.add_orchestrator(parent_orchestrator)
        w.start()

        with client.TaskHubGrpcClient(host_address=HOST) as task_hub_client:
            id = task_hub_client.schedule_new_orchestration(parent_orchestrator, input=10)
            state = task_hub_client.wait_for_orchestration_completion(id, timeout=30)

    assert state is not None
    assert state.runtime_status == client.OrchestrationStatus.COMPLETED
    assert state.failure_details is None
    assert activity_counter == 30


def test_sub_orchestrator_by_name():
    sub_orchestrator_counter = 0

    def orchestrator_child(ctx: task.OrchestrationContext, _):
        nonlocal sub_orchestrator_counter
        sub_orchestrator_counter += 1

    def parent_orchestrator(ctx: task.OrchestrationContext, _):
        yield ctx.call_sub_orchestrator("orchestrator_child")

    with worker.TaskHubGrpcWorker(host_address=HOST) as w:
        w.add_orchestrator(orchestrator_child)
        w.add_orchestrator(parent_orchestrator)
        w.start()

        with client.TaskHubGrpcClient(host_address=HOST) as task_hub_client:
            id = task_hub_client.schedule_new_orchestration(parent_orchestrator, input=None)
            state = task_hub_client.wait_for_orchestration_completion(id, timeout=30)

    assert state is not None
    assert state.runtime_status == client.OrchestrationStatus.COMPLETED
    assert state.failure_details is None
    assert sub_orchestrator_counter == 1


def test_wait_for_multiple_external_events():
    def orchestrator(ctx: task.OrchestrationContext, _):
        a = yield ctx.wait_for_external_event('A')
        b = yield ctx.wait_for_external_event('B')
        c = yield ctx.wait_for_external_event('C')
        return [a, b, c]

    with worker.TaskHubGrpcWorker(host_address=HOST) as w:
        w.add_orchestrator(orchestrator)
        w.start()

        # Start the orchestration and immediately raise events to it.
        with client.TaskHubGrpcClient(host_address=HOST) as task_hub_client:
            id = task_hub_client.schedule_new_orchestration(orchestrator)
            task_hub_client.raise_orchestration_event(id, 'A', data='a')
            task_hub_client.raise_orchestration_event(id, 'B', data='b')
            task_hub_client.raise_orchestration_event(id, 'C', data='c')
            state = task_hub_client.wait_for_orchestration_completion(id, timeout=30)

    assert state is not None
    assert state.runtime_status == client.OrchestrationStatus.COMPLETED
    assert state.serialized_output == json.dumps(['a', 'b', 'c'])


@pytest.mark.parametrize("raise_event", [True, False])
def test_wait_for_external_event_timeout(raise_event: bool):
    def orchestrator(ctx: task.OrchestrationContext, _):
        approval: task.Task[bool] = ctx.wait_for_external_event('Approval')
        timeout = ctx.create_timer(timedelta(seconds=3))
        winner = yield task.when_any([approval, timeout])
        if winner == approval:
            return "approved"
        else:
            return "timed out"

    with worker.TaskHubGrpcWorker(host_address=HOST) as w:
        w.add_orchestrator(orchestrator)
        w.start()

        # Start the orchestration and immediately raise events to it.
        with client.TaskHubGrpcClient(host_address=HOST) as task_hub_client:
            id = task_hub_client.schedule_new_orchestration(orchestrator)
            if raise_event:
                task_hub_client.raise_orchestration_event(id, 'Approval')
            state = task_hub_client.wait_for_orchestration_completion(id, timeout=30)

    assert state is not None
    assert state.runtime_status == client.OrchestrationStatus.COMPLETED
    if raise_event:
        assert state.serialized_output == json.dumps("approved")
    else:
        assert state.serialized_output == json.dumps("timed out")


def test_suspend_and_resume_preserves_reasons_in_history():
    def orchestrator(ctx: task.OrchestrationContext, _):
        result = yield ctx.wait_for_external_event("my_event")
        return result

    with worker.TaskHubGrpcWorker(host_address=HOST) as w:
        w.add_orchestrator(orchestrator)
        w.start()

        with client.TaskHubGrpcClient(host_address=HOST) as task_hub_client:
            id = task_hub_client.schedule_new_orchestration(orchestrator)
            state = task_hub_client.wait_for_orchestration_start(id, timeout=30)
            assert state is not None

            # Suspend the orchestration and wait for it to go into the SUSPENDED state
            task_hub_client.suspend_orchestration(id, reason="maintenance")
            deadline = time.time() + 10
            while state.runtime_status == client.OrchestrationStatus.RUNNING:
                assert time.time() < deadline, "Timed out waiting for SUSPENDED status"
                time.sleep(0.1)
                state = task_hub_client.get_orchestration_state(id)
                assert state is not None
            assert state.runtime_status == client.OrchestrationStatus.SUSPENDED

            # Raise an event to the orchestration and confirm that it does NOT complete
            task_hub_client.raise_orchestration_event(id, "my_event", data=42)
            try:
                task_hub_client.wait_for_orchestration_completion(id, timeout=3)
                assert False, "Orchestration should not have completed"
            except TimeoutError:
                pass

            # Resume the orchestration and wait for it to complete
            task_hub_client.resume_orchestration(id, reason="maintenance complete")
            state = task_hub_client.wait_for_orchestration_completion(id, timeout=30)
            events = task_hub_client.get_orchestration_history(id)
            assert state is not None
            assert state.runtime_status == client.OrchestrationStatus.COMPLETED
            assert state.serialized_output == json.dumps(42)
            suspended_event = next(
                event for event in events if isinstance(event, history.ExecutionSuspendedEvent))
            resumed_event = next(
                event for event in events if isinstance(event, history.ExecutionResumedEvent))
            assert suspended_event.input == "maintenance"
            assert resumed_event.input == "maintenance complete"


def test_terminate():
    def orchestrator(ctx: task.OrchestrationContext, _):
        result = yield ctx.wait_for_external_event("my_event")
        return result

    with worker.TaskHubGrpcWorker(host_address=HOST) as w:
        w.add_orchestrator(orchestrator)
        w.start()

        with client.TaskHubGrpcClient(host_address=HOST) as task_hub_client:
            id = task_hub_client.schedule_new_orchestration(orchestrator)
            state = task_hub_client.wait_for_orchestration_start(id, timeout=30)
            assert state is not None
            assert state.runtime_status == client.OrchestrationStatus.RUNNING

            task_hub_client.terminate_orchestration(id, output="some reason for termination")
            state = task_hub_client.wait_for_orchestration_completion(id, timeout=30)
            assert state is not None
            assert state.runtime_status == client.OrchestrationStatus.TERMINATED
            assert state.serialized_output == json.dumps("some reason for termination")


def test_terminate_recursive():
    def root(ctx: task.OrchestrationContext, _):
        result = yield ctx.call_sub_orchestrator(child)
        return result

    def child(ctx: task.OrchestrationContext, _):
        result = yield ctx.wait_for_external_event("my_event")
        return result

    with worker.TaskHubGrpcWorker(host_address=HOST) as w:
        w.add_orchestrator(root)
        w.add_orchestrator(child)
        w.start()

        with client.TaskHubGrpcClient(host_address=HOST) as task_hub_client:
            id = task_hub_client.schedule_new_orchestration(root)
            state = task_hub_client.wait_for_orchestration_start(id, timeout=30)
            assert state is not None
            assert state.runtime_status == client.OrchestrationStatus.RUNNING

            # Terminate root orchestration(recursive set to True by default)
            task_hub_client.terminate_orchestration(id, output="some reason for termination")
            state = task_hub_client.wait_for_orchestration_completion(id, timeout=30)
            assert state is not None
            assert state.runtime_status == client.OrchestrationStatus.TERMINATED

            # Verify that child orchestration is also terminated
            task_hub_client.wait_for_orchestration_completion(id, timeout=30)
            assert state is not None
            assert state.runtime_status == client.OrchestrationStatus.TERMINATED

            task_hub_client.purge_orchestration(id)
            state = task_hub_client.get_orchestration_state(id)
            assert state is None


def test_restart_with_same_instance_id():
    def orchestrator(ctx: task.OrchestrationContext, _):
        result = yield ctx.call_activity(say_hello, input="World")
        return result

    def say_hello(ctx: task.ActivityContext, input: str):
        return f"Hello, {input}!"

    # Start a worker, which will connect to the sidecar in a background thread
    with worker.TaskHubGrpcWorker(host_address=HOST) as w:
        w.add_orchestrator(orchestrator)
        w.add_activity(say_hello)
        w.start()

        with client.TaskHubGrpcClient(host_address=HOST) as task_hub_client:
            id = task_hub_client.schedule_new_orchestration(orchestrator)
            state = task_hub_client.wait_for_orchestration_completion(id, timeout=30)
            assert state is not None
            assert state.runtime_status == client.OrchestrationStatus.COMPLETED
            assert state.serialized_output == json.dumps("Hello, World!")

            # Restart the orchestration with the same instance ID
            restarted_id = task_hub_client.restart_orchestration(id)
            assert restarted_id == id

            state = task_hub_client.wait_for_orchestration_completion(restarted_id, timeout=30)
            assert state is not None
            assert state.runtime_status == client.OrchestrationStatus.COMPLETED
            assert state.serialized_output == json.dumps("Hello, World!")


def test_restart_with_new_instance_id():
    def orchestrator(ctx: task.OrchestrationContext, _):
        result = yield ctx.call_activity(say_hello, input="World")
        return result

    def say_hello(ctx: task.ActivityContext, input: str):
        return f"Hello, {input}!"

    # Start a worker, which will connect to the sidecar in a background thread
    with worker.TaskHubGrpcWorker(host_address=HOST) as w:
        w.add_orchestrator(orchestrator)
        w.add_activity(say_hello)
        w.start()

        with client.TaskHubGrpcClient(host_address=HOST) as task_hub_client:
            id = task_hub_client.schedule_new_orchestration(orchestrator)
            state = task_hub_client.wait_for_orchestration_completion(id, timeout=30)
            assert state is not None
            assert state.runtime_status == client.OrchestrationStatus.COMPLETED

            # Restart the orchestration with a new instance ID
            restarted_id = task_hub_client.restart_orchestration(id, restart_with_new_instance_id=True)
            assert restarted_id != id

            state = task_hub_client.wait_for_orchestration_completion(restarted_id, timeout=30)
            assert state is not None
            assert state.runtime_status == client.OrchestrationStatus.COMPLETED
            assert state.serialized_output == json.dumps("Hello, World!")


def test_continue_as_new():
    all_results = []

    def orchestrator(ctx: task.OrchestrationContext, input: int):
        result = yield ctx.wait_for_external_event("my_event")
        if not ctx.is_replaying:
            # NOTE: Real orchestrations should never interact with nonlocal variables like this.
            nonlocal all_results  # noqa: F824
            all_results.append(result)

        if len(all_results) <= 4:
            ctx.continue_as_new(max(all_results), save_events=True)
        else:
            return all_results

    with worker.TaskHubGrpcWorker(host_address=HOST) as w:
        w.add_orchestrator(orchestrator)
        w.start()

        with client.TaskHubGrpcClient(host_address=HOST) as task_hub_client:
            id = task_hub_client.schedule_new_orchestration(orchestrator, input=0)
            task_hub_client.raise_orchestration_event(id, "my_event", data=1)
            task_hub_client.raise_orchestration_event(id, "my_event", data=2)
            task_hub_client.raise_orchestration_event(id, "my_event", data=3)
            task_hub_client.raise_orchestration_event(id, "my_event", data=4)
            task_hub_client.raise_orchestration_event(id, "my_event", data=5)

            state = task_hub_client.wait_for_orchestration_completion(id, timeout=30)
            assert state is not None
            assert state.runtime_status == client.OrchestrationStatus.COMPLETED
            assert state.serialized_output == json.dumps(all_results)
            assert state.serialized_input == json.dumps(4)
            assert all_results == [1, 2, 3, 4, 5]


def test_retry_policies():
    # This test verifies that the retry policies are working as expected.
    # It does this by creating an orchestration that calls a sub-orchestrator,
    # which in turn calls an activity that always fails.
    # In this test, the retry policies are added, and the orchestration
    # should still fail. But, number of times the sub-orchestrator and activity
    # is called should increase as per the retry policies.

    child_orch_counter = 0
    throw_activity_counter = 0

    # Second setup: With retry policies
    retry_policy = task.RetryPolicy(
        first_retry_interval=timedelta(seconds=1),
        max_number_of_attempts=3,
        backoff_coefficient=1,
        max_retry_interval=timedelta(seconds=10),
        retry_timeout=timedelta(seconds=30))

    def parent_orchestrator_with_retry(ctx: task.OrchestrationContext, _):
        yield ctx.call_sub_orchestrator(child_orchestrator_with_retry, retry_policy=retry_policy)

    def child_orchestrator_with_retry(ctx: task.OrchestrationContext, _):
        nonlocal child_orch_counter
        if not ctx.is_replaying:
            # NOTE: Real orchestrations should never interact with nonlocal variables like this.
            # This is done only for testing purposes.
            child_orch_counter += 1
        yield ctx.call_activity(throw_activity_with_retry, retry_policy=retry_policy)

    def throw_activity_with_retry(ctx: task.ActivityContext, _):
        nonlocal throw_activity_counter
        throw_activity_counter += 1
        raise RuntimeError("Kah-BOOOOM!!!")

    with worker.TaskHubGrpcWorker(host_address=HOST) as w:
        w.add_orchestrator(parent_orchestrator_with_retry)
        w.add_orchestrator(child_orchestrator_with_retry)
        w.add_activity(throw_activity_with_retry)
        w.start()

        with client.TaskHubGrpcClient(host_address=HOST) as task_hub_client:
            id = task_hub_client.schedule_new_orchestration(parent_orchestrator_with_retry)
            state = task_hub_client.wait_for_orchestration_completion(id, timeout=30)
            assert state is not None
            assert state.runtime_status == client.OrchestrationStatus.FAILED
            assert state.failure_details is not None
            assert state.failure_details.error_type == "durabletask.task.TaskFailedError"
            assert state.failure_details.message.startswith("Sub-orchestration task #1 failed:")
            assert state.failure_details.message.endswith("Activity task #1 failed: Kah-BOOOOM!!!")
            assert state.failure_details.stack_trace is not None
            assert throw_activity_counter == 9
            assert child_orch_counter == 3


def test_retry_timeout():
    # Failures at 0, 1, 3, and 7 seconds schedule retries; the fifth attempt
    # at 15 seconds exhausts the 14-second timeout, not the 10-attempt limit.
    throw_activity_counter = 0
    retry_policy = task.RetryPolicy(
        first_retry_interval=timedelta(seconds=1),
        max_number_of_attempts=10,
        backoff_coefficient=2,
        max_retry_interval=timedelta(seconds=10),
        retry_timeout=timedelta(seconds=14))

    def mock_orchestrator(ctx: task.OrchestrationContext, _):
        yield ctx.call_activity(throw_activity, retry_policy=retry_policy)

    def throw_activity(ctx: task.ActivityContext, _):
        nonlocal throw_activity_counter
        throw_activity_counter += 1
        raise RuntimeError("Kah-BOOOOM!!!")

    with worker.TaskHubGrpcWorker(host_address=HOST) as w:
        w.add_orchestrator(mock_orchestrator)
        w.add_activity(throw_activity)
        w.start()

        with client.TaskHubGrpcClient(host_address=HOST) as task_hub_client:
            id = task_hub_client.schedule_new_orchestration(mock_orchestrator)
            state = task_hub_client.wait_for_orchestration_completion(id, timeout=30)
            assert state is not None
            assert state.runtime_status == client.OrchestrationStatus.FAILED
            assert state.failure_details is not None
            assert state.failure_details.error_type == "durabletask.task.TaskFailedError"
            assert state.failure_details.message.endswith("Activity task #1 failed: Kah-BOOOOM!!!")
            assert state.failure_details.stack_trace is not None
            assert throw_activity_counter == 5


def test_custom_status():

    def empty_orchestrator(ctx: task.OrchestrationContext, _):
        ctx.set_custom_status("foobaz")

    with worker.TaskHubGrpcWorker(host_address=HOST) as w:
        w.add_orchestrator(empty_orchestrator)
        w.start()

        with client.TaskHubGrpcClient(host_address=HOST) as c:
            id = c.schedule_new_orchestration(empty_orchestrator)
            state = c.wait_for_orchestration_completion(id, timeout=30)

    assert state is not None
    assert state.name == task.get_name(empty_orchestrator)
    assert state.instance_id == id
    assert state.failure_details is None
    assert state.runtime_status == client.OrchestrationStatus.COMPLETED
    assert state.serialized_input is None
    assert state.serialized_output is None
    assert state.serialized_custom_status == "\"foobaz\""


def test_new_uuid():
    def noop(_: task.ActivityContext, _1):
        pass

    def empty_orchestrator(ctx: task.OrchestrationContext, _):
        # Assert that two new_uuid calls return different values
        results = [ctx.new_uuid(), ctx.new_uuid()]
        yield ctx.call_activity("noop")
        # Assert that new_uuid still returns a unique value after replay
        results.append(ctx.new_uuid())
        return results

    with worker.TaskHubGrpcWorker(host_address=HOST) as w:
        w.add_orchestrator(empty_orchestrator)
        w.add_activity(noop)
        w.start()

        with client.TaskHubGrpcClient(host_address=HOST) as c:
            id = c.schedule_new_orchestration(empty_orchestrator)
            state = c.wait_for_orchestration_completion(id, timeout=30)

    assert state is not None
    assert state.name == task.get_name(empty_orchestrator)
    assert state.instance_id == id
    assert state.failure_details is None
    assert state.runtime_status == client.OrchestrationStatus.COMPLETED
    results = json.loads(state.serialized_output or "\"\"")
    assert isinstance(results, list) and len(results) == 3
    assert uuid.UUID(results[0]) != uuid.UUID(results[1])
    assert uuid.UUID(results[0]) != uuid.UUID(results[2])
    assert uuid.UUID(results[1]) != uuid.UUID(results[2])


@pytest.mark.parametrize("raise_event", [True, False])
def test_when_any_cancels_timer_when_event_wins(raise_event: bool):
    """Verify that the losing timer in a when_any race can be explicitly
    cancelled without causing errors or affecting the orchestration result."""

    def orchestrator(ctx: task.OrchestrationContext, _):
        approval: task.Task[bool] = ctx.wait_for_external_event('Approval')
        timeout = ctx.create_timer(timedelta(seconds=3))
        winner = yield task.when_any([approval, timeout])
        if winner == approval:
            # Explicitly cancel the timer so it does not linger
            timeout.cancel()
            return "approved"
        else:
            return "timed out"

    with worker.TaskHubGrpcWorker(host_address=HOST) as w:
        w.add_orchestrator(orchestrator)
        w.start()

        with client.TaskHubGrpcClient(host_address=HOST) as task_hub_client:
            id = task_hub_client.schedule_new_orchestration(orchestrator)
            if raise_event:
                task_hub_client.raise_orchestration_event(id, 'Approval')
            state = task_hub_client.wait_for_orchestration_completion(id, timeout=30)

    assert state is not None
    assert state.runtime_status == client.OrchestrationStatus.COMPLETED
    assert state.failure_details is None
    if raise_event:
        assert state.serialized_output == json.dumps("approved")
    else:
        assert state.serialized_output == json.dumps("timed out")


def test_orchestration_sends_event_to_another_orchestration():
    event_payload = {
        "approved": True,
        "approver": "Ada",
    }

    def receiver(ctx: task.OrchestrationContext, _):
        first = yield ctx.wait_for_external_event("Approval")
        second = yield ctx.wait_for_external_event("Approval")
        return [first, second]

    def sender(ctx: task.OrchestrationContext, target_instance_id: str):
        ctx.send_event(
            target_instance_id,
            "Approval",
            data=event_payload,
        )
        # Force a replay after the event is persisted. The EventSent history
        # must remove the action so the target does not receive a duplicate.
        yield ctx.create_timer(timedelta(milliseconds=50))
        return "sent"

    with worker.TaskHubGrpcWorker(host_address=HOST) as w:
        w.add_orchestrator(receiver)
        w.add_orchestrator(sender)
        w.start()

        with client.TaskHubGrpcClient(host_address=HOST) as task_hub_client:
            receiver_id = task_hub_client.schedule_new_orchestration(receiver)
            receiver_state = task_hub_client.wait_for_orchestration_start(
                receiver_id, timeout=30)
            assert receiver_state is not None

            sender_id = task_hub_client.schedule_new_orchestration(
                sender, input=receiver_id)
            sender_state = task_hub_client.wait_for_orchestration_completion(
                sender_id, timeout=30)
            task_hub_client.raise_orchestration_event(
                receiver_id, "Approval", data="client")
            receiver_state = task_hub_client.wait_for_orchestration_completion(
                receiver_id, timeout=30)

    assert sender_state is not None
    assert sender_state.runtime_status == client.OrchestrationStatus.COMPLETED
    assert sender_state.serialized_output == json.dumps("sent")
    assert receiver_state is not None
    assert receiver_state.runtime_status == client.OrchestrationStatus.COMPLETED
    assert receiver_state.serialized_output == json.dumps(
        [event_payload, "client"])


def test_orchestration_send_event_drops_undeliverable_events():
    receiver_invocations = 0
    sender_invocations = 0

    def receiver(ctx: task.OrchestrationContext, _):
        nonlocal receiver_invocations
        receiver_invocations += 1
        return "completed"

    def sender(ctx: task.OrchestrationContext, target_instance_id: str):
        nonlocal sender_invocations
        sender_invocations += 1
        ctx.send_event(target_instance_id, "Ignored")
        ctx.send_event("missing-instance", "Ignored")
        ctx.send_event(ctx.instance_id, "Ignored")

    with worker.TaskHubGrpcWorker(host_address=HOST) as w:
        w.add_orchestrator(receiver)
        w.add_orchestrator(sender)
        w.start()

        with client.TaskHubGrpcClient(host_address=HOST) as task_hub_client:
            receiver_id = task_hub_client.schedule_new_orchestration(receiver)
            receiver_state = task_hub_client.wait_for_orchestration_completion(
                receiver_id, timeout=30)
            sender_id = task_hub_client.schedule_new_orchestration(
                sender, input=receiver_id)
            sender_state = task_hub_client.wait_for_orchestration_completion(
                sender_id, timeout=30)

    assert receiver_state is not None
    assert receiver_state.runtime_status == client.OrchestrationStatus.COMPLETED
    assert sender_state is not None
    assert sender_state.runtime_status == client.OrchestrationStatus.COMPLETED
    assert receiver_invocations == 1
    assert sender_invocations == 1


@pytest.mark.parametrize("winning_event", ["Approve", "Reject"])
def test_when_any_cancels_competing_external_event(winning_event: str):
    """Verify that the losing external-event task in a when_any race is
    explicitly cancelled, preventing it from consuming a late-arriving event
    and leaving the orchestration in a clean state."""

    def orchestrator(ctx: task.OrchestrationContext, _):
        approve: task.Task = ctx.wait_for_external_event('Approve')
        reject: task.Task = ctx.wait_for_external_event('Reject')
        winner = yield task.when_any([approve, reject])
        if winner == approve:
            reject.cancel()
            return "approved"
        else:
            approve.cancel()
            return "rejected"

    with worker.TaskHubGrpcWorker(host_address=HOST) as w:
        w.add_orchestrator(orchestrator)
        w.start()

        with client.TaskHubGrpcClient(host_address=HOST) as task_hub_client:
            id = task_hub_client.schedule_new_orchestration(orchestrator)
            task_hub_client.raise_orchestration_event(id, winning_event)
            state = task_hub_client.wait_for_orchestration_completion(id, timeout=30)

    assert state is not None
    assert state.runtime_status == client.OrchestrationStatus.COMPLETED
    assert state.failure_details is None
    expected = "approved" if winning_event == "Approve" else "rejected"
    assert state.serialized_output == json.dumps(expected)


def test_long_timer_chunking():
    """Verify that a timer longer than maximum_timer_interval is broken into
    intermediate chunks and that the orchestration completes correctly.

    The worker is configured with a 2-second maximum_timer_interval.  The
    orchestrator requests a 5-second timer, which requires 3 chunks
    (0→2s, 2→4s, 4→5s).  Each chunk causes a full orchestrator replay, so
    the orchestrator function is invoked once for the initial scheduling and
    once more for each timerFired event — 4 invocations in total.  Asserting
    invocation_count >= 4 confirms that intermediate chunks actually fired
    rather than the timer being scheduled as a single unit.
    """

    invocation_count = 0

    def orchestrator(ctx: task.OrchestrationContext, _):
        nonlocal invocation_count
        invocation_count += 1
        yield ctx.create_timer(timedelta(seconds=5))
        return "done"

    with worker.TaskHubGrpcWorker(
        host_address=HOST,
        maximum_timer_interval=timedelta(seconds=2),
    ) as w:
        w.add_orchestrator(orchestrator)
        w.start()

        with client.TaskHubGrpcClient(host_address=HOST) as task_hub_client:
            id = task_hub_client.schedule_new_orchestration(orchestrator)
            state = task_hub_client.wait_for_orchestration_completion(id, timeout=30)

    assert state is not None
    assert state.runtime_status == client.OrchestrationStatus.COMPLETED
    assert state.failure_details is None
    assert state.serialized_output == json.dumps("done")
    # 3 chunks (0→2s, 2→4s, 4→5s) produce 4 total orchestrator invocations
    # (initial scheduling + one replay per timerFired).  >= 4 proves that at
    # least two intermediate chunk timers fired rather than one direct timer.
    assert invocation_count >= 4
