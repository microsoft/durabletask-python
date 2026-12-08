# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""End-to-end distributed tracing validation using an OTEL collector."""

import time
from typing import Any

import pytest

from ._harness import FunctionApp, OtelCollector

pytestmark = pytest.mark.functions_e2e


def _attribute_value(span: dict[str, Any], key: str) -> str | None:
    for attribute in span.get("attributes", []):
        if attribute.get("key") == key:
            return attribute.get("value", {}).get("stringValue")
    return None


def test_user_span_correlates_to_host_without_worker_lifecycle_duplicates(
        tracing_app: tuple[FunctionApp, OtelCollector]) -> None:
    app, collector = tracing_app
    instance_id = app.start_orchestration("correlated_orchestrator")
    status = app.wait_for_completion(instance_id)
    assert status["runtimeStatus"] == "COMPLETED"

    deadline = time.time() + 30
    spans: list[dict[str, Any]] = []
    user_spans: list[dict[str, Any]] = []
    starter_spans: list[dict[str, Any]] = []
    parent_spans: list[dict[str, Any]] = []
    while time.time() < deadline:
        spans = collector.get_spans()
        user_spans = [
            span for span in spans
            if span.get("name") == "user-orchestrator"
            and _attribute_value(span, "test.instance_id") == instance_id
        ]
        starter_spans = [
            span for span in spans
            if span.get("name") == "user-starter"
            and _attribute_value(span, "test.instance_id") == instance_id
        ]
        if user_spans:
            user_span = user_spans[0]
            parent_spans = [
                span for span in spans
                if span.get("traceId") == user_span.get("traceId")
                and span.get("spanId") == user_span.get("parentSpanId")
            ]
            if starter_spans and parent_spans:
                break
        time.sleep(0.5)

    assert len(user_spans) == 1, collector.get_logs()
    user_span = user_spans[0]
    summary = [
        (
            span.get("name"),
            span.get("scopeName"),
            _attribute_value(span["resource"], "service.name"),
            span.get("traceId"),
            span.get("spanId"),
            span.get("parentSpanId"),
        )
        for span in spans
    ]
    assert len(starter_spans) == 1, summary
    assert starter_spans[0].get("traceId") == user_span.get("traceId"), summary
    assert len(parent_spans) == 1, summary
    worker_service = _attribute_value(user_span["resource"], "service.name")
    assert worker_service == "durable-functions-python-worker", summary
    parent_service = _attribute_value(parent_spans[0]["resource"], "service.name")
    assert parent_service != worker_service, summary
    assert parent_spans[0].get("spanId") != starter_spans[0].get("spanId"), summary

    python_lifecycle_spans = [
        span for span in spans
        if span.get("traceId") == user_span.get("traceId")
        if span.get("scopeName") == "Microsoft.DurableTask"
        if _attribute_value(span["resource"], "service.name") == worker_service
    ]
    assert python_lifecycle_spans == [], summary
