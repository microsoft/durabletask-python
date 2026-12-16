# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

import asyncio
import threading
from concurrent import futures
from unittest.mock import MagicMock

import grpc
import grpc.aio
import pytest
from google.protobuf import empty_pb2

from durabletask.client import AsyncTaskHubGrpcClient, TaskHubGrpcClient
from durabletask.internal import orchestrator_service_pb2 as pb
from durabletask.internal import orchestrator_service_pb2_grpc as stubs
from durabletask.grpc_options import GrpcChannelOptions, GrpcClientResiliencyOptions
from durabletask.internal.grpc_cookies import (
    CookieInterceptor,
    create_async_cookie_interceptors,
    create_cookie_interceptor,
)
from durabletask.worker import TaskHubGrpcWorker

SET_COOKIE = "set-cookie"


class RecordingServicer(stubs.TaskHubSidecarServiceServicer):
    """Sets cookies on Hello, GetInstance and the work stream, and records the cookie each call arrives with."""

    def __init__(self, hello_cookies: list[str]):
        self.hello_cookies = hello_cookies
        self.stream_cookies: list[str] = []
        self.history_trailers: list[str] = []
        self.seen: dict[str, list[str | None]] = {}
        self.completed = threading.Event()
        self.wait_started = threading.Event()
        self.stop_stream = threading.Event()
        self.fail_completions = False
        self.abort_stream = False

    def _record(self, name: str, context: grpc.ServicerContext) -> None:
        # An HTTP server joins repeated cookie headers with "; ", so do the same.
        cookies = [value for key, value in context.invocation_metadata() if key == "cookie"]
        self.seen.setdefault(name, []).append("; ".join(cookies) or None)  # type: ignore[arg-type]

    def Hello(self, request, context):
        self._record("Hello", context)
        context.send_initial_metadata([(SET_COOKIE, c) for c in self.hello_cookies])
        return empty_pb2.Empty()

    def GetInstance(self, request, context):
        self._record("GetInstance", context)
        context.send_initial_metadata([(SET_COOKIE, c) for c in self.hello_cookies])
        return pb.GetInstanceResponse(exists=False)

    def WaitForInstanceCompletion(self, request, context):
        finished = threading.Event()
        context.add_callback(finished.set)
        self.wait_started.set()
        finished.wait(timeout=5)
        return pb.GetInstanceResponse(exists=False)

    def GetWorkItems(self, request, context):
        self._record("GetWorkItems", context)
        if self.abort_stream:
            context.set_trailing_metadata([(SET_COOKIE, "ARRAffinity=node-b; Path=/")])
            context.abort(grpc.StatusCode.UNAVAILABLE, "boom")
        if self.stream_cookies:
            context.send_initial_metadata([(SET_COOKIE, c) for c in self.stream_cookies])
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

    def StreamInstanceHistory(self, request, context):
        self._record("StreamInstanceHistory", context)
        context.send_initial_metadata([(SET_COOKIE, c) for c in self.stream_cookies])
        yield pb.HistoryChunk()
        context.set_trailing_metadata([(SET_COOKIE, c) for c in self.history_trailers])
        if self.abort_stream:
            context.abort(grpc.StatusCode.UNAVAILABLE, "history failed")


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


def _channel(address: str, interceptor: CookieInterceptor) -> grpc.Channel:
    return grpc.intercept_channel(grpc.insecure_channel(address), interceptor)


def _aio_channel(address: str) -> grpc.aio.Channel:
    return grpc.aio.insecure_channel(
        address, interceptors=create_async_cookie_interceptors(address, False, None))


def _run_worker_until_completed(address: str, servicer: RecordingServicer) -> None:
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


def test_worker_replays_hello_cookie_on_stream_and_completion(server_factory):
    address, servicer = server_factory(["ARRAffinity=node-a; Path=/; HttpOnly"])

    _run_worker_until_completed(address, servicer)

    assert servicer.seen["Hello"] == [None]
    assert servicer.seen["GetWorkItems"] == ["ARRAffinity=node-a"]
    assert servicer.seen["CompleteActivityTask"] == ["ARRAffinity=node-a"]


def test_worker_replays_a_cookie_that_only_the_work_stream_set(server_factory):
    address, servicer = server_factory([])
    servicer.stream_cookies = ["ARRAffinity=node-s; Path=/"]

    _run_worker_until_completed(address, servicer)

    assert servicer.seen["CompleteActivityTask"] == ["ARRAffinity=node-s"]


def test_cookie_survives_a_new_channel(server_factory):
    address, servicer = server_factory(["ARRAffinity=node-a; Path=/"])
    interceptor = CookieInterceptor(address, secure=False)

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
    stub_channel = _channel(address, CookieInterceptor(address, secure=False))
    stub = stubs.TaskHubSidecarServiceStub(stub_channel)

    with pytest.raises(grpc.RpcError):
        stub.CompleteActivityTask(pb.ActivityResponse())
    stub.AbandonTaskActivityWorkItem(pb.AbandonActivityTaskRequest())
    stub_channel.close()

    assert servicer.seen["Abandon"] == ["ARRAffinity=node-b"]


def test_later_delete_in_the_same_response_wins(server_factory):
    address, servicer = server_factory(["ARRAffinity=node-a; Path=/", "ARRAffinity=; Path=/; Max-Age=0"])
    stub_channel = _channel(address, CookieInterceptor(address, secure=False))
    stub = stubs.TaskHubSidecarServiceStub(stub_channel)

    stub.Hello(empty_pb2.Empty())
    stub.Hello(empty_pb2.Empty())
    stub_channel.close()

    assert servicer.seen["Hello"] == [None, None]


def test_expired_cookie_is_removed(server_factory):
    address, servicer = server_factory(["ARRAffinity=node-a; Path=/"])
    stub_channel = _channel(address, CookieInterceptor(address, secure=False))
    stub = stubs.TaskHubSidecarServiceStub(stub_channel)

    stub.Hello(empty_pb2.Empty())
    servicer.hello_cookies = ["ARRAffinity=; Path=/; Max-Age=0"]
    stub.Hello(empty_pb2.Empty())
    stub.Hello(empty_pb2.Empty())
    stub_channel.close()

    assert servicer.seen["Hello"] == [None, "ARRAffinity=node-a", None]


def test_secure_cookie_is_not_sent_over_plaintext(server_factory):
    address, servicer = server_factory(["ARRAffinity=node-a; Path=/; Secure"])
    stub_channel = _channel(address, CookieInterceptor(address, secure=False))
    stub = stubs.TaskHubSidecarServiceStub(stub_channel)

    stub.Hello(empty_pb2.Empty())
    stub.Hello(empty_pb2.Empty())
    stub_channel.close()

    assert servicer.seen["Hello"] == [None, None]


def test_caller_cookie_wins_by_name_and_the_jar_adds_the_others(server_factory):
    address, servicer = server_factory(["ARRAffinity=node-a; Path=/", "other=1; Path=/"])
    stub_channel = _channel(address, CookieInterceptor(address, secure=False))
    stub = stubs.TaskHubSidecarServiceStub(stub_channel)

    stub.Hello(empty_pb2.Empty())
    stub.Hello(empty_pb2.Empty(), metadata=(("cookie", "ARRAffinity=pinned"),))
    stub_channel.close()

    assert servicer.seen["Hello"] == [None, "ARRAffinity=pinned; other=1"]


def test_ascii_byte_caller_cookie_wins_by_name():
    interceptor = CookieInterceptor("127.0.0.1:1234", secure=False)
    method = "/TaskHubSidecarService/Hello"
    interceptor._cookies.learn(  # pyright: ignore[reportPrivateUsage]
        method,
        [
            ("set-cookie", "ARRAffinity=node-a; Path=/"),
            ("set-cookie", "other=1; Path=/"),
        ],
    )
    caller_metadata = (("cookie", b"ARRAffinity=pinned"),)

    prepared = interceptor._cookies.prepare(  # pyright: ignore[reportPrivateUsage]
        method, caller_metadata
    )

    assert prepared == [*caller_metadata, ("cookie", "other=1")]


def test_a_call_with_its_own_cookie_still_teaches_the_jar(server_factory):
    address, servicer = server_factory(["ARRAffinity=node-a; Path=/"])
    stub_channel = _channel(address, CookieInterceptor(address, secure=False))
    stub = stubs.TaskHubSidecarServiceStub(stub_channel)

    stub.Hello(empty_pb2.Empty())
    servicer.hello_cookies = ["ARRAffinity=node-b; Path=/"]
    stub.Hello(empty_pb2.Empty(), metadata=(("cookie", "ARRAffinity=pinned"),))
    stub.Hello(empty_pb2.Empty())
    stub_channel.close()

    assert servicer.seen["Hello"] == [None, "ARRAffinity=pinned", "ARRAffinity=node-b"]


def test_the_jar_ignores_a_cookie_over_4096_bytes_and_keeps_at_most_20(server_factory):
    # The big cookie comes last, so only the size check keeps it out, not the cap.
    cookies = [f"c{i:02}=v; Path=/" for i in range(21)] + ["big=" + "a" * 4094 + "; Path=/"]
    address, servicer = server_factory(cookies)
    stub_channel = _channel(address, CookieInterceptor(address, secure=False))
    stub = stubs.TaskHubSidecarServiceStub(stub_channel)

    stub.Hello(empty_pb2.Empty())
    stub.Hello(empty_pb2.Empty())
    stub_channel.close()

    sent = servicer.seen["Hello"][1]
    assert sent is not None
    assert set(sent.split("; ")) == {f"c{i:02}=v" for i in range(1, 21)}


def test_cookie_path_and_domain_buckets_are_bounded_through_churn(monkeypatch):
    cookies = CookieInterceptor("site.example.test", secure=True)._cookies
    jar = cookies._jar
    clock = MagicMock()
    monkeypatch.setattr("http.cookiejar.time", clock)
    clock.time.return_value = 100

    for i in range(300):
        scope = "Domain=example.test; Max-Age=5" if i % 2 else ""
        cookies.learn("/rpc", [(SET_COOKIE, f"pin=node; Path=/p{i}; {scope}")])

    assert len(jar) == sum(map(len, jar._cookies.values())) == 20
    for i in range(280, 300, 2):
        cookies.learn("/rpc", [(SET_COOKIE, f"pin=; Path=/p{i}; Max-Age=0")])
    assert set(jar._cookies) == {".example.test"}
    assert len(jar) == len(jar._cookies[".example.test"]) == 10

    clock.time.return_value += 6
    assert cookies.prepare("/p299", None) is None
    assert jar._cookies == {}


@pytest.mark.parametrize("extra_byte", [0, 1], ids=["exact-limit", "one-byte-over"])
def test_cookie_budget_keeps_only_whole_learned_pairs_that_fit(server_factory, extra_byte):
    first = "a=" + "x" * 2045
    second = "b=" + "y" * (2045 + extra_byte)
    assert len(f"{first}; {second}") == 4096 + extra_byte
    address, servicer = server_factory([f"{pair}; Path=/" for pair in (first, second, "c=1")])

    with _channel(address, CookieInterceptor(address, secure=False)) as channel:
        stub = stubs.TaskHubSidecarServiceStub(channel)
        stub.Hello(empty_pb2.Empty())
        stub.Hello(empty_pb2.Empty())

    # If the second pair doesn't fit, the smaller third pair still can.
    assert servicer.seen["Hello"] == [None, f"{first}; {second if not extra_byte else 'c=1'}"]


@pytest.mark.parametrize("extra_bytes", [0, 1, 100], ids=["exact-limit", "one-byte-over", "caller-alone-over"])
def test_caller_cookie_fields_share_the_budget_and_are_never_trimmed(extra_bytes, caplog):
    jar = CookieInterceptor("localhost:4001", secure=False)._cookies  # pyright: ignore[reportPrivateUsage]
    method = "/TaskHubSidecarService/Hello"
    jar.learn(method, [(SET_COOKIE, "pin=backend; Path=/"), (SET_COOKIE, "id=7; Path=/")])
    # Both caller fields are sent and count, even though their names are the same.
    padding = "x" * (4096 - len("pin=; pin=user; id=7") + extra_bytes)
    caller = (("cookie", f"pin={padding}"), (b"cookie", b"pin=user"), ("x-custom", "untouched"))

    prepared = jar.prepare(method, caller)

    if extra_bytes:
        assert prepared is caller
        assert len(caplog.records) == 1
        assert "cookie" in caplog.text
        assert padding not in caplog.text and "id=7" not in caplog.text
    else:
        assert prepared == [*caller, ("cookie", "id=7")]
        assert not caplog.records


@pytest.mark.parametrize("read", [next, lambda stream: stream.next()], ids=["next()", ".next()"])
def test_caller_interceptor_gets_a_cancellable_grpc_call_that_learns_stream_cookies(server_factory, read):
    call_checks: list[tuple[bool, bool]] = []

    class CallerInterceptor(grpc.UnaryStreamClientInterceptor):
        def intercept_unary_stream(self, continuation, client_call_details, request):
            call = continuation(client_call_details, request)
            call_checks.append((isinstance(call, grpc.Call), isinstance(call, grpc.Future)))
            return call

    address, servicer = server_factory([])
    servicer.stream_cookies = ["ARRAffinity=node-s; Path=/"]
    with grpc.intercept_channel(
            grpc.insecure_channel(address), CallerInterceptor(), CookieInterceptor(address, secure=False)) as channel:
        stub = stubs.TaskHubSidecarServiceStub(channel)
        stream = stub.GetWorkItems(pb.GetWorkItemsRequest(), timeout=10)
        assert call_checks == [(True, True)]
        read(stream)
        stub.AbandonTaskActivityWorkItem(pb.AbandonActivityTaskRequest())
        stream.cancel()
        assert stream.code() is grpc.StatusCode.CANCELLED

    assert servicer.seen["GetWorkItems"] == [None]
    assert servicer.seen["Abandon"] == ["ARRAffinity=node-s"]


def test_stream_that_aborts_does_not_block_the_channel(server_factory):
    address, servicer = server_factory([])
    servicer.abort_stream = True
    stub_channel = _channel(address, CookieInterceptor(address, secure=False))
    stub = stubs.TaskHubSidecarServiceStub(stub_channel)

    def read_stream() -> None:
        with pytest.raises(grpc.RpcError):
            list(stub.GetWorkItems(pb.GetWorkItemsRequest()))
        stub.AbandonTaskActivityWorkItem(pb.AbandonActivityTaskRequest())
        stub_channel.close()

    reader = threading.Thread(target=read_stream, daemon=True)
    reader.start()
    reader.join(timeout=10)

    assert not reader.is_alive()
    assert servicer.seen["Abandon"] == ["ARRAffinity=node-b"]


def test_stream_done_callbacks_receive_the_registered_future(server_factory):
    address, servicer = server_factory([])
    callbacks = []
    notified = threading.Event()

    def completed(stream):
        callbacks.append(stream)
        notified.set()

    with _channel(address, CookieInterceptor(address, secure=False)) as channel:
        stream = stubs.TaskHubSidecarServiceStub(channel).GetWorkItems(pb.GetWorkItemsRequest(), timeout=5)
        next(stream)
        stream.add_done_callback(completed)
        servicer.stop_stream.set()
        assert list(stream) == []
        assert notified.wait(timeout=5)
        stream.add_done_callback(completed)
        assert len(callbacks) == 2 and all(seen is stream for seen in callbacks)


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
        assert interceptor._cookies._base_url == f"https://{expected}"  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize("options", [
    [("grpc.default_authority", b"site.example.test")],
    [("grpc.ssl_target_name_override", "site.example.test")],
    [("grpc.ssl_target_name_override", "other.example.test"), ("grpc.default_authority", "site.example.test")],
    [("grpc.default_authority", "site.example.test"), ("grpc.default_authority", "other.example.test")],
    [("grpc.ssl_target_name_override", "site.example.test"), ("grpc.ssl_target_name_override", "other.example.test")],
])
def test_domain_cookies_replay_only_for_the_effective_authority(server_factory, options):
    address, servicer = server_factory([
        "pin=node; Domain=site.example.test; Path=/",
        "wrong=node; Domain=other.example.test; Path=/",
    ])
    with TaskHubGrpcClient(host_address=address, channel_options=GrpcChannelOptions(raw_options=options)) as client:
        client.get_orchestration_state("instance")
        client.get_orchestration_state("instance")

    assert servicer.seen["GetInstance"] == [None, "pin=node"]


def test_workers_do_not_share_a_cookie_jar(server_factory):
    address, _ = server_factory([])
    first = TaskHubGrpcWorker(host_address=address)
    second = TaskHubGrpcWorker(host_address=address)

    assert first._channel_interceptors[-1] is not second._channel_interceptors[-1]  # pyright: ignore[reportPrivateUsage]


def test_caller_provided_channel_gets_no_cookie_jar():
    worker = TaskHubGrpcWorker(channel=MagicMock())
    client = TaskHubGrpcClient(channel=MagicMock())

    for interceptors in (worker._channel_interceptors, client._channel_interceptors):  # pyright: ignore[reportPrivateUsage]
        assert not any(isinstance(i, CookieInterceptor) for i in interceptors)


def test_client_replays_the_cookie_it_learned(server_factory):
    address, servicer = server_factory(["ARRAffinity=node-a; Path=/"])

    with TaskHubGrpcClient(host_address=address) as client:
        client.get_orchestration_state("instance")
        client.get_orchestration_state("instance")

    assert servicer.seen["GetInstance"] == [None, "ARRAffinity=node-a"]


def test_client_cookie_survives_a_channel_recreation(server_factory):
    address, servicer = server_factory(["ARRAffinity=node-a; Path=/"])
    client = TaskHubGrpcClient(
        host_address=address,
        resiliency_options=GrpcClientResiliencyOptions(min_recreate_interval_seconds=0))

    client.get_orchestration_state("instance")
    client._maybe_recreate_channel()  # pyright: ignore[reportPrivateUsage]
    client.get_orchestration_state("instance")
    client.close()

    assert servicer.seen["GetInstance"] == [None, "ARRAffinity=node-a"]


async def test_async_client_replays_the_cookie_it_learned(server_factory):
    address, servicer = server_factory(["ARRAffinity=node-a; Path=/"])

    async with AsyncTaskHubGrpcClient(host_address=address) as client:
        await client.get_orchestration_state("instance")
        await client.get_orchestration_state("instance")

    assert servicer.seen["GetInstance"] == [None, "ARRAffinity=node-a"]


def test_client_learns_a_cookie_from_the_history_stream(server_factory):
    address, servicer = server_factory([])
    servicer.stream_cookies = ["ARRAffinity=node-s; Path=/"]

    with TaskHubGrpcClient(host_address=address) as client:
        client.get_orchestration_history("instance")
        client.get_orchestration_state("instance")

    assert servicer.seen["GetInstance"] == ["ARRAffinity=node-s"]


async def test_async_client_learns_a_cookie_from_the_history_stream(server_factory):
    address, servicer = server_factory([])
    servicer.stream_cookies = ["ARRAffinity=node-s; Path=/"]

    async with AsyncTaskHubGrpcClient(host_address=address) as client:
        await client.get_orchestration_history("instance")
        await client.get_orchestration_state("instance")

    assert servicer.seen["GetInstance"] == ["ARRAffinity=node-s"]


@pytest.mark.parametrize("abort", [False, True], ids=["eof", "error"])
async def test_async_history_interceptor_can_read_messages_and_learn_trailers(server_factory, abort):
    address, servicer = server_factory([])
    servicer.stream_cookies = ["pin=headers; Path=/"]
    servicer.history_trailers = ["pin=trailers; Path=/"]
    servicer.abort_stream = abort

    class ReadHistory(grpc.aio.UnaryStreamClientInterceptor):
        async def intercept_unary_stream(self, continuation, client_call_details, request):
            call = await continuation(client_call_details, request)
            assert isinstance(call, grpc.aio.UnaryStreamCall)

            async def messages():
                chunk = await call.read()
                assert isinstance(chunk, pb.HistoryChunk)
                await client.get_orchestration_state("instance")
                yield chunk
                assert await call.read() is grpc.aio.EOF

            return messages()

    async with AsyncTaskHubGrpcClient(host_address=address, interceptors=[ReadHistory()]) as client:
        if abort:
            with pytest.raises(grpc.aio.AioRpcError) as error:
                await client.get_orchestration_history("instance")
            assert error.value.code() is grpc.StatusCode.UNAVAILABLE
        else:
            assert await client.get_orchestration_history("instance") == []
        await client.get_orchestration_state("instance")

    assert servicer.seen["GetInstance"] == ["pin=headers", "pin=trailers"]


async def test_async_unary_interceptor_can_cancel_a_pending_long_poll(server_factory):
    class CancelWait(grpc.aio.UnaryUnaryClientInterceptor):
        async def intercept_unary_unary(self, continuation, client_call_details, request):
            call = await continuation(client_call_details, request)
            assert isinstance(call, grpc.aio.UnaryUnaryCall)
            assert await asyncio.to_thread(servicer.wait_started.wait, 2)
            assert not call.done()
            assert call.cancel()
            assert await call.code() is grpc.StatusCode.CANCELLED
            return call

    address, servicer = server_factory([])
    async with AsyncTaskHubGrpcClient(host_address=address, interceptors=[CancelWait()]) as client:
        with pytest.raises(asyncio.CancelledError):
            await client.wait_for_orchestration_completion("instance", timeout=3)


async def test_completed_unary_teaches_the_next_call_even_before_its_response_is_awaited(server_factory):
    class RepeatAfterStatus(grpc.aio.UnaryUnaryClientInterceptor):
        async def intercept_unary_unary(self, continuation, client_call_details, request):
            first = await continuation(client_call_details, request)
            assert await first.code() is grpc.StatusCode.OK
            return await continuation(client_call_details, request)

    address, servicer = server_factory(["pin=node; Path=/"])
    async with AsyncTaskHubGrpcClient(host_address=address, interceptors=[RepeatAfterStatus()]) as client:
        await client.get_orchestration_state("instance")

    assert servicer.seen["GetInstance"] == [None, "pin=node"]


async def test_async_cookie_set_on_a_failed_call_is_learned(server_factory):
    address, servicer = server_factory([])
    servicer.fail_completions = True
    channel = _aio_channel(address)
    stub = stubs.TaskHubSidecarServiceStub(channel)

    with pytest.raises(grpc.aio.AioRpcError):
        await stub.CompleteActivityTask(pb.ActivityResponse())
    await stub.AbandonTaskActivityWorkItem(pb.AbandonActivityTaskRequest())
    await channel.close()

    assert servicer.seen["Abandon"] == ["ARRAffinity=node-b"]


async def test_async_cookie_set_on_a_stream_is_learned_when_it_ends(server_factory):
    address, servicer = server_factory([])
    servicer.stream_cookies = ["ARRAffinity=node-s; Path=/"]
    servicer.stop_stream.set()
    channel = _aio_channel(address)
    stub = stubs.TaskHubSidecarServiceStub(channel)

    async for _ in stub.GetWorkItems(pb.GetWorkItemsRequest()):
        pass
    await stub.AbandonTaskActivityWorkItem(pb.AbandonActivityTaskRequest())
    await channel.close()

    assert servicer.seen["Abandon"] == ["ARRAffinity=node-s"]


async def test_async_stream_cookie_is_learned_with_the_first_message_and_not_again_at_the_end(server_factory):
    address, servicer = server_factory([])
    servicer.stream_cookies = ["ARRAffinity=node-s; Path=/"]
    channel = _aio_channel(address)
    stub = stubs.TaskHubSidecarServiceStub(channel)

    messages = aiter(stub.GetWorkItems(pb.GetWorkItemsRequest()))
    await anext(messages)
    # The stream is still open, and a newer cookie from another call must survive its end.
    servicer.hello_cookies = ["ARRAffinity=node-u; Path=/"]
    await stub.GetInstance(pb.GetInstanceRequest(instanceId="instance"))
    servicer.stop_stream.set()
    async for _ in messages:
        pass
    await stub.GetInstance(pb.GetInstanceRequest(instanceId="instance"))
    await channel.close()

    assert servicer.seen["GetInstance"] == ["ARRAffinity=node-s", "ARRAffinity=node-u"]
