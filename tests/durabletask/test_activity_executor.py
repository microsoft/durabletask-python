# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

import json
import logging
import warnings
from dataclasses import dataclass
from typing import Any

import pytest

from durabletask import task, worker
from durabletask.serialization import JsonDataConverter

logging.basicConfig(
    format='%(asctime)s.%(msecs)03d %(name)s %(levelname)s: %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S',
    level=logging.DEBUG)
TEST_LOGGER = logging.getLogger("tests")
TEST_INSTANCE_ID = 'abc123'
TEST_TASK_ID = 42


def test_activity_inputs():
    """Validates activity function input population"""
    def test_activity(ctx: task.ActivityContext, test_input: Any):
        # return all activity inputs back as the output
        return test_input, ctx.orchestration_id, ctx.task_id

    activity_input = "Hello, 世界!"
    executor, name = _get_activity_executor(test_activity)
    result = executor.execute(TEST_INSTANCE_ID, name, TEST_TASK_ID, json.dumps(activity_input))
    assert result is not None

    result_input, result_orchestration_id, result_task_id = json.loads(result)
    assert activity_input == result_input
    assert TEST_INSTANCE_ID == result_orchestration_id
    assert TEST_TASK_ID == result_task_id


def test_activity_not_registered():

    def test_activity(ctx: task.ActivityContext, _):
        pass  # not used

    executor, _ = _get_activity_executor(test_activity)

    caught_exception: Exception | None = None
    try:
        executor.execute(TEST_INSTANCE_ID, "Bogus", TEST_TASK_ID, None)
    except Exception as ex:
        caught_exception = ex

    assert type(caught_exception) is worker.ActivityNotRegisteredError
    assert "Bogus" in str(caught_exception)


def test_sync_execute_rejects_coroutine_result():
    """A sync call that returns a coroutine fails with a clear error instead of a serialization error"""
    async def test_activity(ctx: task.ActivityContext, _):
        return "never"

    def wrapper(ctx: task.ActivityContext, test_input: Any):
        return test_activity(ctx, test_input)

    executor, name = _get_activity_executor(wrapper)
    with warnings.catch_warnings():
        warnings.simplefilter("error", RuntimeWarning)  # the coroutine is closed, not leaked
        with pytest.raises(TypeError, match="async def"):
            executor.execute(TEST_INSTANCE_ID, name, TEST_TASK_ID, None)


@dataclass
class _AwaitableResult:
    value: int

    def __await__(self):
        yield
        return self.value


def test_sync_activity_keeps_serializable_awaitable_result():
    """An awaitable that is plain data is serialized like any other result, as before"""
    def test_activity(ctx: task.ActivityContext, _):
        return _AwaitableResult(7)

    executor, name = _get_activity_executor(test_activity)
    result = executor.execute(TEST_INSTANCE_ID, name, TEST_TASK_ID, None)
    assert result is not None
    assert json.loads(result) == {"value": 7}


def _get_activity_executor(fn: task.Activity) -> tuple[worker._ActivityExecutor, str]:
    registry = worker._Registry()
    name = registry.add_activity(fn)
    executor = worker._ActivityExecutor(registry, TEST_LOGGER, JsonDataConverter())
    return executor, name
