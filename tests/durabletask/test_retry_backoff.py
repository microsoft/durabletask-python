# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

from datetime import datetime, timedelta
from typing import Any

import pytest

from durabletask import task
from durabletask.internal import orchestrator_service_pb2 as pb

START = datetime(2020, 1, 1)


def _delay_at_attempt(policy: task.RetryPolicy, attempt: int) -> timedelta | None:
    retry = task.RetryableTask[Any](policy, pb.OrchestratorAction(), START, is_sub_orch=False)
    for _ in range(attempt - 1):
        retry.increment_attempt_count()
    return retry.compute_next_delay(START)


@pytest.mark.parametrize(("coefficient", "attempt"), [(2.0, 1100), (1e200, 3)])
@pytest.mark.parametrize("cap", [
    timedelta(milliseconds=1),
    timedelta(0),
    timedelta(days=100000, microseconds=1),
    timedelta.max,
])
def test_capped_backoff_does_not_overflow(coefficient: float, attempt: int, cap: timedelta) -> None:
    policy = task.RetryPolicy(
        first_retry_interval=timedelta(milliseconds=1),
        max_number_of_attempts=attempt + 1,
        backoff_coefficient=coefficient,
        max_retry_interval=cap,
    )

    assert _delay_at_attempt(policy, attempt) == cap


@pytest.mark.parametrize("cap", [timedelta(seconds=30), timedelta(hours=1)])
def test_unconvertible_coefficient_keeps_first_interval_then_caps(cap: timedelta) -> None:
    policy = task.RetryPolicy(
        first_retry_interval=timedelta(seconds=1),
        max_number_of_attempts=5,
        backoff_coefficient=10 ** 400,
        max_retry_interval=cap,
    )

    assert _delay_at_attempt(policy, 1) == timedelta(seconds=1)
    assert _delay_at_attempt(policy, 2) == cap


def test_zero_first_interval_with_overflowing_backoff_is_zero() -> None:
    policy = task.RetryPolicy(
        first_retry_interval=timedelta(0),
        max_number_of_attempts=5,
        backoff_coefficient=1e200,
    )

    assert _delay_at_attempt(policy, 3) == timedelta(0)
