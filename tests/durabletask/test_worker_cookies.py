# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

import threading
from concurrent import futures
from unittest.mock import MagicMock

import grpc
import pytest
from google.protobuf import empty_pb2

from durabletask.internal import orchestrator_service_pb2 as pb
from durabletask.internal import orchestrator_service_pb2_grpc as stubs
from durabletask.grpc_options import GrpcChannelOptions
from durabletask.internal.grpc_cookies import WorkerCookieInterceptor, create_cookie_interceptor
from durabletask.worker import TaskHubGrpcWorker

SET_COOKIE = "set-cookie"


class RecordingServicer(stubs.TaskHubSidecarServiceServicer):
    """Sets a cookie on Hello and records the cookie each call arrives with."""

    def __init__(self, hello_cookies: list[str]):
        self.hello_cookies = hello_cookies
        self.seen: dict[str, list[str | None]] = {}
        self.completed = threading.Event()
        self.stop_stream = threading.Event()
        self.fail_completions = False
        self.abort_stream = False

    def _record(self, name: str, context: grpc.ServicerContext) -> None:
        cookie = dict(context.invocation_metadata()).get("cookie")
        self.seen.setdefault(name, []).append(cookie)  # type: ignore[arg-type]

    def Hello(self, request, context):
        self._record("Hello", context)
        context.send_initial_metadata([(SET_COOKIE, c) for c in self.hello_cookies])
        return empty_pb2.Empty()

    def GetWorkItems(self, request, context):
        self._record("GetWorkItems", context)
        if self.abort_stream:
            context.set_trailing_metadata([(SET_COOKIE, "ARRAffinity=node-b; Path=/")])
            context.abort(grpc.StatusCode.UNAVAILABLE, "boom")
        yield pb.WorkItem(
            activityRequest=pb.ActivityRequest(
                name="say_hello",
                taskId=1,
                orchestrationInstance=pb.OrchestrationInstance(instanceId="instance"),
            ),
            completionToken="token",
        )
        self.stop_stream.wait(timeout=10)

    def CompleteActivityTask(self, request, context):
        self._record("CompleteActivityTask", context)
        if self.fail_completions:
            context.set_trailing_metadata([(SET_COOKIE, "ARRAffinity=node-b; Path=/")])
            context.abort(grpc.StatusCode.UNAVAILABLE, "boom")
        self.completed.set()
        return pb.CompleteTaskResponse()

    def AbandonTaskActivityWorkItem(self, request, context):
        self._record("Abandon", context)
        return pb.AbandonActivityTaskResponse()


@pytest.fixture
def server_factory():
    servers: list[tuple[grpc.Server, RecordingServicer]] = []

    def start(hello_cookies: list[str]) -> tuple[str, RecordingServicer]:
        servicer = RecordingServicer(hello_cookies)
        server = grpc.server(futures.ThreadPoolExecutor(max_workers=8))
        stubs.add_TaskHubSidecarServiceServicer_to_server(servicer, server)
        port = server.add_insecure_port("127.0.0.1:0")
        server.start()
        servers.append((server, servicer))
        return f"127.0.0.1:{port}", servicer

    yield start
    for server, servicer in servers:
        servicer.stop_stream.set()
        server.stop(grace=None)


def _channel(address: str, interceptor: WorkerCookieInterceptor) -> grpc.Channel:
    return grpc.intercept_channel(grpc.insecure_channel(address), interceptor)


def test_worker_replays_hello_cookie_on_stream_and_completion(server_factory):
    address, servicer = server_factory(["ARRAffinity=node-a; Path=/; HttpOnly"])
    worker = TaskHubGrpcWorker(host_address=address)

    def say_hello(ctx, _):
        return "hi"

    worker.add_activity(say_hello)

    worker.start()
    try:
        assert servicer.completed.wait(timeout=10)
    finally:
        servicer.stop_stream.set()
        worker.stop()

    assert servicer.seen["Hello"] == [None]
    assert servicer.seen["GetWorkItems"] == ["ARRAffinity=node-a"]
    assert servicer.seen["CompleteActivityTask"] == ["ARRAffinity=node-a"]


def test_cookie_survives_a_new_channel(server_factory):
    address, servicer = server_factory(["ARRAffinity=node-a; Path=/"])
    interceptor = WorkerCookieInterceptor(address, secure=False)

    first = _channel(address, interceptor)
    stubs.TaskHubSidecarServiceStub(first).Hello(empty_pb2.Empty())
    first.close()

    second = _channel(address, interceptor)
    stubs.TaskHubSidecarServiceStub(second).Hello(empty_pb2.Empty())
    second.close()

    assert servicer.seen["Hello"] == [None, "ARRAffinity=node-a"]


def test_cookie_set_on_a_failed_call_is_learned(server_factory):
    address, servicer = server_factory([])

    servicer.fail_completions = True
    stub_channel = _channel(address, WorkerCookieInterceptor(address, secure=False))
    stub = stubs.TaskHubSidecarServiceStub(stub_channel)

    with pytest.raises(grpc.RpcError):
        stub.CompleteActivityTask(pb.ActivityResponse())
    stub.AbandonTaskActivityWorkItem(pb.AbandonActivityTaskRequest())
    stub_channel.close()

    assert servicer.seen["Abandon"] == ["ARRAffinity=node-b"]


def test_later_delete_in_the_same_response_wins(server_factory):
    address, servicer = server_factory(["ARRAffinity=node-a; Path=/", "ARRAffinity=; Path=/; Max-Age=0"])
    stub_channel = _channel(address, WorkerCookieInterceptor(address, secure=False))
    stub = stubs.TaskHubSidecarServiceStub(stub_channel)

    stub.Hello(empty_pb2.Empty())
    stub.Hello(empty_pb2.Empty())
    stub_channel.close()

    assert servicer.seen["Hello"] == [None, None]


def test_expired_cookie_is_removed(server_factory):
    address, servicer = server_factory(["ARRAffinity=node-a; Path=/"])
    stub_channel = _channel(address, WorkerCookieInterceptor(address, secure=False))
    stub = stubs.TaskHubSidecarServiceStub(stub_channel)

    stub.Hello(empty_pb2.Empty())
    servicer.hello_cookies = ["ARRAffinity=; Path=/; Max-Age=0"]
    stub.Hello(empty_pb2.Empty())
    stub.Hello(empty_pb2.Empty())
    stub_channel.close()

    assert servicer.seen["Hello"] == [None, "ARRAffinity=node-a", None]


def test_secure_cookie_is_not_sent_over_plaintext(server_factory):
    address, servicer = server_factory(["ARRAffinity=node-a; Path=/; Secure"])
    stub_channel = _channel(address, WorkerCookieInterceptor(address, secure=False))
    stub = stubs.TaskHubSidecarServiceStub(stub_channel)

    stub.Hello(empty_pb2.Empty())
    stub.Hello(empty_pb2.Empty())
    stub_channel.close()

    assert servicer.seen["Hello"] == [None, None]


def test_caller_cookie_metadata_wins(server_factory):
    address, servicer = server_factory(["ARRAffinity=node-a; Path=/"])
    stub_channel = _channel(address, WorkerCookieInterceptor(address, secure=False))
    stub = stubs.TaskHubSidecarServiceStub(stub_channel)

    stub.Hello(empty_pb2.Empty())
    stub.Hello(empty_pb2.Empty(), metadata=(("cookie", "custom=1"),))
    stub_channel.close()

    assert servicer.seen["Hello"] == [None, "custom=1"]


def test_call_with_caller_cookie_does_not_change_the_jar(server_factory):
    address, servicer = server_factory(["ARRAffinity=node-a; Path=/"])
    stub_channel = _channel(address, WorkerCookieInterceptor(address, secure=False))
    stub = stubs.TaskHubSidecarServiceStub(stub_channel)

    stub.Hello(empty_pb2.Empty())
    servicer.hello_cookies = ["ARRAffinity=node-b; Path=/"]
    stub.Hello(empty_pb2.Empty(), metadata=(("cookie", "custom=1"),))
    stub.Hello(empty_pb2.Empty())
    stub_channel.close()

    assert servicer.seen["Hello"] == [None, "custom=1", "ARRAffinity=node-a"]


def test_stream_that_aborts_does_not_block_the_channel(server_factory):
    address, servicer = server_factory([])
    servicer.abort_stream = True
    stub_channel = _channel(address, WorkerCookieInterceptor(address, secure=False))
    stub = stubs.TaskHubSidecarServiceStub(stub_channel)

    def read_stream() -> None:
        with pytest.raises(grpc.RpcError):
            list(stub.GetWorkItems(pb.GetWorkItemsRequest()))
        stub_channel.close()

    reader = threading.Thread(target=read_stream, daemon=True)
    reader.start()
    reader.join(timeout=10)

    assert not reader.is_alive()


@pytest.mark.parametrize("target, options, expected", [
    ("example.azurewebsites.net:443", [], "example.azurewebsites.net:443"),
    ("dns:///example.azurewebsites.net:443", [], "example.azurewebsites.net:443"),
    ("dns://8.8.8.8/example.azurewebsites.net:443", [], "example.azurewebsites.net:443"),
    ("localhost:4001", [("grpc.default_authority", "site.azurewebsites.net")], "site.azurewebsites.net"),
    ("ipv4:127.0.0.1:4001", [], None),
    ("unix:/tmp/worker.sock", [], None),
])
def test_cookie_authority_follows_the_dial_target(target, options, expected):
    interceptor = create_cookie_interceptor(
        target, True, GrpcChannelOptions(raw_options=options))

    if expected is None:
        assert interceptor is None
    else:
        assert interceptor is not None
        assert interceptor._base_url == f"https://{expected}"  # pyright: ignore[reportPrivateUsage]


def test_workers_do_not_share_a_cookie_jar(server_factory):
    address, _ = server_factory([])
    first = TaskHubGrpcWorker(host_address=address)
    second = TaskHubGrpcWorker(host_address=address)

    assert first._channel_interceptors[-1] is not second._channel_interceptors[-1]  # pyright: ignore[reportPrivateUsage]


def test_caller_provided_channel_gets_no_cookie_jar():
    worker = TaskHubGrpcWorker(channel=MagicMock())

    assert not any(
        isinstance(i, WorkerCookieInterceptor)
        for i in worker._channel_interceptors)  # pyright: ignore[reportPrivateUsage]
