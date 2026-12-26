# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

import asyncio
import inspect
import json
import threading
import grpc
import pytest
from collections import namedtuple
from datetime import UTC, datetime
from unittest.mock import ANY, AsyncMock, MagicMock, Mock, call, patch

from google.protobuf import wrappers_pb2

import durabletask.history as history
import durabletask.internal.orchestrator_service_pb2 as pb
from durabletask.client import (
    AsyncTaskHubGrpcClient,
    OrchestrationIdReusePolicy,
    OrchestrationStatus,
    TaskHubGrpcClient,
)
from durabletask.grpc_options import (
    GrpcChannelOptions,
    GrpcClientResiliencyOptions,
    GrpcRetryPolicyOptions,
    GrpcWorkerResiliencyOptions,
)
from durabletask.payload.store import LargePayloadStorageOptions, PayloadStore
from durabletask.worker import TaskHubGrpcWorker

from durabletask.internal.grpc_cookies import (
    CookieInterceptor,
    _AsyncStreamCookieInterceptor,  # pyright: ignore[reportPrivateUsage]
    _AsyncUnaryCookieInterceptor,  # pyright: ignore[reportPrivateUsage]
)
from durabletask.internal.grpc_interceptor import (
    DefaultAsyncClientInterceptorImpl,
    DefaultClientInterceptorImpl,
)
from durabletask.internal.shared import (
    get_async_grpc_channel,
    get_default_host_address,
    get_grpc_channel,
)

HOST_ADDRESS = 'localhost:50051'
METADATA = [('key1', 'value1'), ('key2', 'value2')]
INTERCEPTORS = [DefaultClientInterceptorImpl(METADATA)]


@pytest.mark.asyncio
@pytest.mark.parametrize("use_async", [False, True])
@pytest.mark.parametrize("policy, expected_statuses", [
    (None, None),
    (OrchestrationIdReusePolicy(), None),
    (OrchestrationIdReusePolicy(dedupe_statuses=[]), [
        pb.ORCHESTRATION_STATUS_RUNNING, pb.ORCHESTRATION_STATUS_COMPLETED,
        pb.ORCHESTRATION_STATUS_FAILED, pb.ORCHESTRATION_STATUS_CANCELED,
        pb.ORCHESTRATION_STATUS_TERMINATED, pb.ORCHESTRATION_STATUS_PENDING,
        pb.ORCHESTRATION_STATUS_SUSPENDED,
    ]),
    (OrchestrationIdReusePolicy(dedupe_statuses=(
        OrchestrationStatus.RUNNING, OrchestrationStatus.PENDING,
        OrchestrationStatus.SUSPENDED, OrchestrationStatus.TERMINATED,
        OrchestrationStatus.RUNNING,
    )), [
        pb.ORCHESTRATION_STATUS_COMPLETED, pb.ORCHESTRATION_STATUS_FAILED,
        pb.ORCHESTRATION_STATUS_CANCELED,
    ]),
    (OrchestrationIdReusePolicy(dedupe_statuses=[
        OrchestrationStatus.RUNNING, OrchestrationStatus.COMPLETED,
        OrchestrationStatus.FAILED, OrchestrationStatus.CANCELED,
        OrchestrationStatus.TERMINATED, OrchestrationStatus.PENDING,
        OrchestrationStatus.SUSPENDED,
    ]), []),
    (pb.OrchestrationIdReusePolicy(), []),
    (pb.OrchestrationIdReusePolicy(replaceableStatus=[pb.ORCHESTRATION_STATUS_FAILED]),
     [pb.ORCHESTRATION_STATUS_FAILED]),
])
async def test_schedule_new_orchestration_reuse_policy(use_async, policy, expected_statuses):
    stub = MagicMock()
    response = pb.CreateInstanceResponse(instanceId="instance")
    stub.StartInstance = AsyncMock(return_value=response) if use_async else MagicMock(return_value=response)

    with patch('durabletask.client.stubs.TaskHubSidecarServiceStub', return_value=stub):
        if use_async:
            async with AsyncTaskHubGrpcClient(channel=MagicMock()) as client:
                result = await client.schedule_new_orchestration(
                    "orchestrator", instance_id="instance", reuse_id_policy=policy)
        else:
            with TaskHubGrpcClient(channel=MagicMock()) as client:
                result = client.schedule_new_orchestration(
                    "orchestrator", instance_id="instance", reuse_id_policy=policy)

    assert result == "instance"
    stub.StartInstance.assert_called_once()
    request = stub.StartInstance.call_args.args[0]
    assert request.HasField("orchestrationIdReusePolicy") == (expected_statuses is not None)
    if expected_statuses is not None:
        assert list(request.orchestrationIdReusePolicy.replaceableStatus) == expected_statuses
    stub.GetInstance.assert_not_called()
    stub.TerminateInstance.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("use_async", [False, True])
@pytest.mark.parametrize("status", [
    OrchestrationStatus.CONTINUED_AS_NEW, "Running", pb.ORCHESTRATION_STATUS_RUNNING,
])
async def test_schedule_new_orchestration_rejects_invalid_dedupe_status(use_async, status):
    stub = MagicMock()
    policy = OrchestrationIdReusePolicy(dedupe_statuses=[status])

    with patch('durabletask.client.stubs.TaskHubSidecarServiceStub', return_value=stub):
        with pytest.raises(ValueError, match="Invalid orchestration dedupe status"):
            if use_async:
                async with AsyncTaskHubGrpcClient(channel=MagicMock()) as client:
                    await client.schedule_new_orchestration("orchestrator", reuse_id_policy=policy)
            else:
                with TaskHubGrpcClient(channel=MagicMock()) as client:
                    client.schedule_new_orchestration("orchestrator", reuse_id_policy=policy)

    stub.StartInstance.assert_not_called()


class FakeRpcError(grpc.RpcError):
    def __init__(self, status_code: grpc.StatusCode):
        super().__init__()
        self._status_code = status_code

    def code(self):
        return self._status_code


def make_aio_rpc_error(status_code: grpc.StatusCode) -> grpc.aio.AioRpcError:
    return grpc.aio.AioRpcError(
        status_code,
        grpc.aio.Metadata(),
        grpc.aio.Metadata(),
    )


# ----- Test helpers for the gRPC resiliency interceptor -----
#
# In production the resiliency interceptor is wired into the channel via
# ``grpc.intercept_channel`` (sync) or by passing ``interceptors=`` to
# ``grpc.aio.{secure,insecure}_channel`` (async). Tests in this file mock the
# underlying stub class (``stubs.TaskHubSidecarServiceStub``) with
# ``MagicMock`` instances so they can configure ``side_effect``s and assert
# call counts without standing up a real gRPC server. Those mocks bypass the
# real channel/interceptor wiring, so failure tracking and channel-recreate
# triggering need a small test-only shim that mimics the interceptor pipeline.


_TEST_SERVICE_PREFIX = "/TaskHubSidecarService"


class _SimpleCallDetails(
        namedtuple(
            "_SimpleCallDetails",
            ["method", "timeout", "metadata", "credentials", "wait_for_ready", "compression"],
        )):
    """Minimal stand-in for ``grpc.ClientCallDetails`` used by interceptor tests."""
    pass


class _SimulatedSyncCall:
    """Mimics a sync gRPC unary Call-Future enough for the resiliency interceptor.

    The interceptor inspects ``.exception()`` to learn the call outcome. We
    eagerly evaluate the wrapped mock the first time either ``exception()`` or
    ``result()`` is called and cache the result.
    """

    def __init__(self, method, request, timeout):
        self._method = method
        self._request = request
        self._timeout = timeout
        self._evaluated = False
        self._result = None
        self._error = None

    def _evaluate(self):
        if self._evaluated:
            return
        try:
            if self._timeout is None:
                self._result = self._method(self._request)
            else:
                self._result = self._method(self._request, timeout=self._timeout)
        except grpc.RpcError as rpc_error:
            self._error = rpc_error
        self._evaluated = True

    def exception(self):
        self._evaluate()
        return self._error

    def result(self):
        self._evaluate()
        if self._error is not None:
            raise self._error
        return self._result


class _ResilientSyncTestStub:
    """Wraps a ``MagicMock`` stub so calls flow through the sync interceptor."""

    def __init__(self, mock_stub, interceptor):
        self._stub = mock_stub
        self._interceptor = interceptor

    def __getattr__(self, name):
        method = getattr(self._stub, name)
        method_path = f"{_TEST_SERVICE_PREFIX}/{name}"
        interceptor = self._interceptor

        def wrapped(request, *, timeout=None):
            details = _SimpleCallDetails(
                method=method_path,
                timeout=timeout,
                metadata=None,
                credentials=None,
                wait_for_ready=False,
                compression=None,
            )
            call = interceptor.intercept_unary_unary(
                lambda d, r: _SimulatedSyncCall(method, r, timeout),
                details,
                request,
            )
            return call.result()

        return wrapped


class _SimulatedAsyncCall(asyncio.Task):
    async def code(self):
        try:
            await self
        except grpc.aio.AioRpcError as exc:
            return exc.code()
        return grpc.StatusCode.OK


class _ResilientAsyncTestStub:
    """Wraps a ``MagicMock`` stub so calls flow through the async interceptor."""

    def __init__(self, mock_stub, interceptor):
        self._stub = mock_stub
        self._interceptor = interceptor

    def __getattr__(self, name):
        method = getattr(self._stub, name)
        method_path = f"{_TEST_SERVICE_PREFIX}/{name}".encode()
        interceptor = self._interceptor

        async def wrapped(request, *, timeout=None):
            details = _SimpleCallDetails(
                method=method_path,
                timeout=timeout,
                metadata=None,
                credentials=None,
                wait_for_ready=False,
                compression=None,
            )

            async def continuation(d, r):
                return _SimulatedAsyncCall(method(r) if timeout is None else method(r, timeout=timeout))

            call = await interceptor.intercept_unary_unary(continuation, details, request)
            return await call

        return wrapped


def install_resilient_test_stubs(client):
    """Route the client's mocked stub through its resiliency interceptor.

    Tests in this module patch ``stubs.TaskHubSidecarServiceStub`` to return
    ``MagicMock`` stubs whose method calls bypass gRPC's real channel
    interception pipeline. This helper wraps the current stub in a thin
    interceptor-aware shim, and re-wraps after each ``_maybe_recreate_channel``
    call so newly created stubs continue to participate in failure tracking.

    The interceptor's ``_on_recreate`` callback is intentionally left alone:
    it is the client's ``_schedule_recreate`` (fire-and-forget). Synchronous
    tests that chain recreates must observe completion via
    ``await_sync_recreate``; waiting on ``client._recreate_done_event`` alone
    is not sufficient (see that helper's docstring).
    """
    is_async = inspect.iscoroutinefunction(client._maybe_recreate_channel)
    wrapper_cls = _ResilientAsyncTestStub if is_async else _ResilientSyncTestStub

    def wrap_if_needed():
        if is_async:
            client._get_stub()
        if not isinstance(client._stub, wrapper_cls):
            client._stub = wrapper_cls(client._stub, client._resiliency_interceptor)

    wrap_if_needed()

    original_recreate = client._maybe_recreate_channel

    if is_async:
        async def wrapped_recreate():
            await original_recreate()
            wrap_if_needed()
    else:
        def wrapped_recreate(*args, **kwargs):
            original_recreate(*args, **kwargs)
            wrap_if_needed()

    client._maybe_recreate_channel = wrapped_recreate


def await_sync_recreate(client: TaskHubGrpcClient, timeout: float = 5.0) -> None:
    """Block until the synchronous client's recreate thread has fully exited.

    ``_recreate_done_event`` is set by ``_run_recreate`` from *inside* the
    recreate thread, so the event is signalled while that thread is still
    alive. ``_schedule_recreate`` single-flights on ``is_alive()``, so a
    trigger issued in that window is dropped *before* it reaches
    ``_recreate_done_event.clear()`` -- leaving the event set from the
    previous recreate. A later ``wait()`` would then return immediately off
    that stale signal, and assertions about the next recreate would fail.

    Tests that chain recreates must therefore wait on the same condition the
    single-flight guard reads. Joining the thread makes ``is_alive()``
    deterministically ``False`` before the next trigger is issued.
    """
    assert client._recreate_done_event.wait(timeout=timeout)
    recreate_thread = client._recreate_thread
    if recreate_thread is not None:
        recreate_thread.join(timeout=timeout)
        assert not recreate_thread.is_alive()


class FakePayloadStore(PayloadStore):
    TOKEN_PREFIX = 'fake://'

    def __init__(self):
        self._options = LargePayloadStorageOptions(threshold_bytes=1, max_stored_payload_bytes=1024 * 1024)
        self._blobs: dict[str, bytes] = {}
        self._counter = 0

    @property
    def options(self) -> LargePayloadStorageOptions:
        return self._options

    def upload(self, payload: bytes, *, instance_id=None) -> str:
        self._counter += 1
        token = f'{self.TOKEN_PREFIX}{self._counter}'
        self._blobs[token] = payload
        return token

    def download(self, token: str) -> bytes:
        return self._blobs[token]

    def is_known_token(self, value: str) -> bool:
        return value.startswith(self.TOKEN_PREFIX)

    async def upload_async(self, payload: bytes, *, instance_id=None) -> str:
        return self.upload(payload, instance_id=instance_id)

    async def download_async(self, token: str) -> bytes:
        return self.download(token)


# ==== Sync channel tests ====


def test_get_grpc_channel_insecure():
    with patch('grpc.insecure_channel') as mock_channel:
        get_grpc_channel(HOST_ADDRESS, False, interceptors=INTERCEPTORS)
        mock_channel.assert_called_once_with(HOST_ADDRESS)


def test_get_grpc_channel_secure():
    with patch('grpc.secure_channel') as mock_channel, patch(
            'grpc.ssl_channel_credentials') as mock_credentials:
        get_grpc_channel(HOST_ADDRESS, True, interceptors=INTERCEPTORS)
        mock_channel.assert_called_once_with(HOST_ADDRESS, mock_credentials.return_value)


def test_get_grpc_channel_with_channel_options():
    options = GrpcChannelOptions(max_receive_message_length=1234)
    with patch('grpc.insecure_channel') as mock_channel:
        get_grpc_channel(HOST_ADDRESS, False, channel_options=options)
        mock_channel.assert_called_once_with(
            HOST_ADDRESS,
            options=[('grpc.max_receive_message_length', 1234)],
        )


def test_get_grpc_channel_with_retry_policy_service_config():
    retry = GrpcRetryPolicyOptions(max_attempts=5, retryable_status_codes=['UNAVAILABLE'])
    options = GrpcChannelOptions(retry_policy=retry)
    with patch('grpc.insecure_channel') as mock_channel:
        get_grpc_channel(HOST_ADDRESS, False, channel_options=options)
        _, kwargs = mock_channel.call_args
        channel_options = kwargs['options']
        assert ('grpc.enable_retries', 1) in channel_options
        service_config_value = next(
            option[1] for option in channel_options if option[0] == 'grpc.service_config'
        )
        service_config = json.loads(service_config_value)
        retry_policy = service_config['methodConfig'][0]['retryPolicy']
        assert retry_policy['maxAttempts'] == 5
        assert retry_policy['retryableStatusCodes'] == ['UNAVAILABLE']


def test_retry_policy_format_duration_raises_on_zero():
    with pytest.raises(ValueError, match="rounds to zero"):
        GrpcRetryPolicyOptions(
            max_attempts=2,
            initial_backoff_seconds=1e-15,
            max_backoff_seconds=1e-15,
        )


def test_get_grpc_channel_default_host_address():
    with patch('grpc.insecure_channel') as mock_channel:
        get_grpc_channel(None, False, interceptors=INTERCEPTORS)
        mock_channel.assert_called_once_with(get_default_host_address())


def test_get_grpc_channel_with_metadata():
    with patch('grpc.insecure_channel') as mock_channel, patch(
            'grpc.intercept_channel') as mock_intercept_channel:
        get_grpc_channel(HOST_ADDRESS, False, interceptors=INTERCEPTORS)
        mock_channel.assert_called_once_with(HOST_ADDRESS)
        mock_intercept_channel.assert_called_once()

        # Capture and check the arguments passed to intercept_channel()
        args, kwargs = mock_intercept_channel.call_args
        assert args[0] == mock_channel.return_value
        assert isinstance(args[1], DefaultClientInterceptorImpl)
        assert args[1]._metadata == METADATA


def test_grpc_channel_with_host_name_protocol_stripping():
    with patch('grpc.insecure_channel') as mock_insecure_channel, patch(
            'grpc.secure_channel') as mock_secure_channel:

        host_name = "myserver.com:1234"

        prefix = "grpc://"
        get_grpc_channel(prefix + host_name, interceptors=INTERCEPTORS)
        mock_insecure_channel.assert_called_once_with(host_name)
        mock_insecure_channel.reset_mock()

        prefix = "http://"
        get_grpc_channel(prefix + host_name, interceptors=INTERCEPTORS)
        mock_insecure_channel.assert_called_once_with(host_name)
        mock_insecure_channel.reset_mock()

        prefix = "HTTP://"
        get_grpc_channel(prefix + host_name, interceptors=INTERCEPTORS)
        mock_insecure_channel.assert_called_once_with(host_name)
        mock_insecure_channel.reset_mock()

        prefix = "GRPC://"
        get_grpc_channel(prefix + host_name, interceptors=INTERCEPTORS)
        mock_insecure_channel.assert_called_once_with(host_name)
        mock_insecure_channel.reset_mock()

        prefix = ""
        get_grpc_channel(prefix + host_name, interceptors=INTERCEPTORS)
        mock_insecure_channel.assert_called_once_with(host_name)
        mock_insecure_channel.reset_mock()

        prefix = "grpcs://"
        get_grpc_channel(prefix + host_name, interceptors=INTERCEPTORS)
        mock_secure_channel.assert_called_once_with(host_name, ANY)
        mock_secure_channel.reset_mock()

        prefix = "https://"
        get_grpc_channel(prefix + host_name, interceptors=INTERCEPTORS)
        mock_secure_channel.assert_called_once_with(host_name, ANY)
        mock_secure_channel.reset_mock()

        prefix = "HTTPS://"
        get_grpc_channel(prefix + host_name, interceptors=INTERCEPTORS)
        mock_secure_channel.assert_called_once_with(host_name, ANY)
        mock_secure_channel.reset_mock()

        prefix = "GRPCS://"
        get_grpc_channel(prefix + host_name, interceptors=INTERCEPTORS)
        mock_secure_channel.assert_called_once_with(host_name, ANY)
        mock_secure_channel.reset_mock()

        prefix = ""
        get_grpc_channel(prefix + host_name, True, interceptors=INTERCEPTORS)
        mock_secure_channel.assert_called_once_with(host_name, ANY)
        mock_secure_channel.reset_mock()


# ==== Async channel tests ====


def test_get_async_grpc_channel_insecure():
    with patch('grpc.aio.insecure_channel') as mock_channel:
        get_async_grpc_channel(HOST_ADDRESS, False)
        mock_channel.assert_called_once_with(HOST_ADDRESS, interceptors=None)


def test_get_async_grpc_channel_secure():
    with patch('grpc.aio.secure_channel') as mock_channel, patch(
            'grpc.ssl_channel_credentials') as mock_credentials:
        get_async_grpc_channel(HOST_ADDRESS, True)
        mock_channel.assert_called_once_with(
            HOST_ADDRESS, mock_credentials.return_value, interceptors=None)


def test_get_async_grpc_channel_default_host_address():
    with patch('grpc.aio.insecure_channel') as mock_channel:
        get_async_grpc_channel(None, False)
        mock_channel.assert_called_once_with(get_default_host_address(), interceptors=None)


def test_get_async_grpc_channel_with_interceptors():
    async_interceptors = [DefaultAsyncClientInterceptorImpl(METADATA)]
    with patch('grpc.aio.insecure_channel') as mock_channel:
        get_async_grpc_channel(HOST_ADDRESS, False, interceptors=async_interceptors)
        mock_channel.assert_called_once_with(HOST_ADDRESS, interceptors=async_interceptors)


def test_get_async_grpc_channel_with_channel_options():
    options = GrpcChannelOptions(max_send_message_length=4321)
    with patch('grpc.aio.insecure_channel') as mock_channel:
        get_async_grpc_channel(HOST_ADDRESS, False, channel_options=options)
        mock_channel.assert_called_once_with(
            HOST_ADDRESS,
            interceptors=None,
            options=[('grpc.max_send_message_length', 4321)],
        )


def test_async_grpc_channel_protocol_stripping():
    with patch('grpc.aio.insecure_channel') as mock_insecure, patch(
            'grpc.aio.secure_channel') as mock_secure:
        host_name = "myserver.com:1234"

        get_async_grpc_channel("http://" + host_name)
        mock_insecure.assert_called_once_with(host_name, interceptors=None)
        mock_insecure.reset_mock()

        get_async_grpc_channel("grpc://" + host_name)
        mock_insecure.assert_called_once_with(host_name, interceptors=None)
        mock_insecure.reset_mock()

        get_async_grpc_channel("https://" + host_name)
        mock_secure.assert_called_once_with(host_name, ANY, interceptors=None)
        mock_secure.reset_mock()

        get_async_grpc_channel("grpcs://" + host_name)
        mock_secure.assert_called_once_with(host_name, ANY, interceptors=None)
        mock_secure.reset_mock()


# ==== Async client construction tests ====


@pytest.mark.asyncio
async def test_async_client_creates_with_defaults():
    with patch('grpc.aio.insecure_channel') as mock_channel:
        mock_channel.return_value = MagicMock()
        client = AsyncTaskHubGrpcClient()
        client._get_stub()
        mock_channel.assert_called_once()
        args, kwargs = mock_channel.call_args
        assert args == (get_default_host_address(),)
        interceptors = kwargs['interceptors']
        # Resiliency first; the cookie interceptors (one per call arity) are innermost.
        assert interceptors[0] is client._resiliency_interceptor
        assert [type(i) for i in interceptors[1:]] == [
            _AsyncUnaryCookieInterceptor, _AsyncStreamCookieInterceptor]


@pytest.mark.asyncio
async def test_async_client_creates_with_metadata():
    with patch('grpc.aio.insecure_channel') as mock_channel:
        mock_channel.return_value = MagicMock()
        client = AsyncTaskHubGrpcClient(
            host_address=HOST_ADDRESS, metadata=METADATA)
        client._get_stub()
        mock_channel.assert_called_once()
        args, kwargs = mock_channel.call_args
        assert args[0] == HOST_ADDRESS
        interceptors = kwargs.get('interceptors')
        assert interceptors is not None
        # Resiliency interceptor is prepended, followed by the metadata interceptor
        # and then the cookie interceptors, which stay innermost.
        assert len(interceptors) == 4
        assert interceptors[0] is client._resiliency_interceptor
        assert isinstance(interceptors[1], DefaultAsyncClientInterceptorImpl)
        assert [type(i) for i in interceptors[2:]] == [
            _AsyncUnaryCookieInterceptor, _AsyncStreamCookieInterceptor]


def test_async_client_defers_channel_until_async_use():
    asyncio.run(asyncio.sleep(0))
    channel = MagicMock()
    channel.close = AsyncMock()
    stub = MagicMock()
    stub.GetInstance = AsyncMock(return_value=MagicMock(exists=False))

    with patch(
            'durabletask.client.shared.get_async_grpc_channel',
            return_value=channel,
    ) as mock_get_channel, patch(
            'durabletask.client.stubs.TaskHubSidecarServiceStub',
            return_value=stub,
    ):
        client = AsyncTaskHubGrpcClient()
        mock_get_channel.assert_not_called()

        async def use_client() -> None:
            assert await client.get_orchestration_state("abc") is None
            await client.close()

        asyncio.run(use_client())

    mock_get_channel.assert_called_once()
    channel.close.assert_awaited_once()


def test_client_uses_provided_channel_directly():
    provided_channel = MagicMock()
    with patch('durabletask.internal.shared.get_grpc_channel') as mock_get_channel:
        client = TaskHubGrpcClient(channel=provided_channel, host_address=HOST_ADDRESS)
        assert client._channel is provided_channel
        mock_get_channel.assert_not_called()


def test_async_client_uses_provided_channel_directly():
    provided_channel = MagicMock()
    with patch('durabletask.internal.shared.get_async_grpc_channel') as mock_get_channel:
        client = AsyncTaskHubGrpcClient(channel=provided_channel, host_address=HOST_ADDRESS)
        assert client._channel is provided_channel
        mock_get_channel.assert_not_called()


def test_client_stores_resiliency_options_for_recreation():
    resiliency = GrpcClientResiliencyOptions(channel_recreate_failure_threshold=7)
    channel_options = GrpcChannelOptions(max_receive_message_length=1234)
    interceptors = [DefaultClientInterceptorImpl(METADATA)]
    with (
        patch("durabletask.client.shared.get_grpc_channel", return_value=MagicMock()) as mock_get_channel,
        patch("durabletask.client.stubs.TaskHubSidecarServiceStub", return_value=MagicMock()),
    ):
        client = TaskHubGrpcClient(
            host_address="localhost:4001",
            secure_channel=True,
            interceptors=interceptors,
            channel_options=channel_options,
            resiliency_options=resiliency,
        )
    assert client._resiliency_options is resiliency
    assert client._host_address == "localhost:4001"
    assert client._secure_channel is True
    assert client._channel_options is channel_options
    # The resiliency interceptor is prepended per channel; user interceptors and
    # the shared cookie jar follow.
    channel_interceptors = mock_get_channel.call_args.kwargs["interceptors"]
    assert len(channel_interceptors) == 3
    assert channel_interceptors[:2] == [client._resiliency_interceptor, *interceptors]
    assert isinstance(channel_interceptors[2], CookieInterceptor)


def test_sync_client_recreates_sdk_owned_channel_with_original_transport_inputs():
    first_channel = MagicMock(name="first-channel")
    second_channel = MagicMock(name="second-channel")
    first_stub = MagicMock()
    second_stub = MagicMock()
    second_stub.GetInstance.return_value = MagicMock(exists=False)
    host_address = "localhost:4001"
    interceptors = [DefaultClientInterceptorImpl(METADATA)]
    channel_options = GrpcChannelOptions(max_receive_message_length=1234)

    rpc_error = FakeRpcError(grpc.StatusCode.UNAVAILABLE)
    first_stub.GetInstance.side_effect = rpc_error

    timer = MagicMock()

    with (
        patch(
            "durabletask.client.shared.get_grpc_channel",
            side_effect=[first_channel, second_channel],
        ) as mock_get_channel,
        patch(
            "durabletask.client.stubs.TaskHubSidecarServiceStub",
            side_effect=[first_stub, second_stub],
        ),
        patch("threading.Timer", return_value=timer) as mock_timer,
    ):
        client = TaskHubGrpcClient(
            host_address=host_address,
            secure_channel=True,
            interceptors=interceptors,
            channel_options=channel_options,
            resiliency_options=GrpcClientResiliencyOptions(
                channel_recreate_failure_threshold=1,
                min_recreate_interval_seconds=0.0,
            ),
        )
        install_resilient_test_stubs(client)
        first_interceptor = client._resiliency_interceptor
        with pytest.raises(FakeRpcError):
            client.get_orchestration_state("abc")
        # Fire-and-forget recreate runs on a daemon thread; wait for it to
        # complete before issuing the call that should see the new channel.
        assert client._recreate_done_event.wait(timeout=5.0)
        client.get_orchestration_state("abc")

    # The cookie interceptor goes last and the same one is reused on recreation,
    # so the jar survives a new channel, while the resiliency interceptor is
    # fresh per channel.
    cookies = client._channel_interceptors[-1]
    assert isinstance(cookies, CookieInterceptor)
    assert first_interceptor is not client._resiliency_interceptor
    assert mock_get_channel.call_args_list == [
        call(
            host_address=host_address,
            secure_channel=True,
            interceptors=[observer, *interceptors, cookies],
            channel_options=channel_options,
        )
        for observer in (first_interceptor, client._resiliency_interceptor)
    ]
    assert client._channel is second_channel
    mock_timer.assert_called_once()
    timer_call = mock_timer.call_args
    assert timer_call.args[0] == 30.0
    assert timer_call.args[1].__self__ is client
    assert timer_call.args[1].__func__ is TaskHubGrpcClient._close_retired_channel
    assert timer_call.kwargs == {"args": (first_channel,)}
    assert timer.daemon is True
    timer.start.assert_called_once_with()


def test_sync_client_close_closes_retired_channels_immediately():
    first_channel = MagicMock(name="first-channel")
    second_channel = MagicMock(name="second-channel")
    first_stub = MagicMock()
    first_stub.GetInstance.side_effect = FakeRpcError(grpc.StatusCode.UNAVAILABLE)
    second_stub = MagicMock()
    second_stub.GetInstance.return_value = MagicMock(exists=False)
    close_timer = MagicMock(name="close-timer")

    with (
        patch(
            "durabletask.client.shared.get_grpc_channel",
            side_effect=[first_channel, second_channel],
        ),
        patch(
            "durabletask.client.stubs.TaskHubSidecarServiceStub",
            side_effect=[first_stub, second_stub],
        ),
        patch("threading.Timer", return_value=close_timer),
    ):
        client = TaskHubGrpcClient(
            resiliency_options=GrpcClientResiliencyOptions(
                channel_recreate_failure_threshold=1,
                min_recreate_interval_seconds=0.0,
            )
        )
        install_resilient_test_stubs(client)
        with pytest.raises(FakeRpcError):
            client.get_orchestration_state("abc")

        client.close()

    close_timer.cancel.assert_called_once_with()
    first_channel.close.assert_called_once_with()
    second_channel.close.assert_called_once_with()
    assert client._retired_channels == {}


def test_sync_client_close_closes_all_retired_sdk_channels_immediately():
    first_channel = MagicMock(name="first-channel")
    second_channel = MagicMock(name="second-channel")
    third_channel = MagicMock(name="third-channel")
    first_stub = MagicMock()
    first_stub.GetInstance.side_effect = FakeRpcError(grpc.StatusCode.UNAVAILABLE)
    second_stub = MagicMock()
    second_stub.GetInstance.side_effect = FakeRpcError(grpc.StatusCode.UNAVAILABLE)
    third_stub = MagicMock()
    timer1 = MagicMock(name="close-timer-1")
    timer2 = MagicMock(name="close-timer-2")

    with (
        patch(
            "durabletask.client.shared.get_grpc_channel",
            side_effect=[first_channel, second_channel, third_channel],
        ),
        patch(
            "durabletask.client.stubs.TaskHubSidecarServiceStub",
            side_effect=[first_stub, second_stub, third_stub],
        ),
        patch("threading.Timer", side_effect=[timer1, timer2]),
    ):
        client = TaskHubGrpcClient(
            resiliency_options=GrpcClientResiliencyOptions(
                channel_recreate_failure_threshold=1,
                min_recreate_interval_seconds=0.0,
            )
        )
        install_resilient_test_stubs(client)
        with pytest.raises(FakeRpcError):
            client.get_orchestration_state("abc")
        # Wait for the first fire-and-forget recreate to complete so the
        # single-flight guard in _schedule_recreate does not drop the second
        # trigger.
        await_sync_recreate(client)
        with pytest.raises(FakeRpcError):
            client.get_orchestration_state("abc")
        await_sync_recreate(client)

        client.close()

    timer1.cancel.assert_called_once_with()
    timer2.cancel.assert_called_once_with()
    first_channel.close.assert_called_once_with()
    second_channel.close.assert_called_once_with()
    third_channel.close.assert_called_once_with()
    assert client._retired_channels == {}


@pytest.mark.parametrize(
    ("stub_method_name", "client_method_name"),
    [
        ("WaitForInstanceStart", "wait_for_orchestration_start"),
        ("WaitForInstanceCompletion", "wait_for_orchestration_completion"),
    ],
)
def test_sync_client_preserves_failure_tracking_after_long_poll_deadline(
        stub_method_name: str,
        client_method_name: str,
):
    stub = MagicMock()
    stub.GetInstance.side_effect = [
        FakeRpcError(grpc.StatusCode.UNAVAILABLE),
        FakeRpcError(grpc.StatusCode.UNAVAILABLE),
        MagicMock(exists=False),
        FakeRpcError(grpc.StatusCode.DEADLINE_EXCEEDED),
        FakeRpcError(grpc.StatusCode.UNAVAILABLE),
    ]
    getattr(stub, stub_method_name).side_effect = FakeRpcError(grpc.StatusCode.DEADLINE_EXCEEDED)
    channel = MagicMock()

    with (
        patch("durabletask.client.shared.get_grpc_channel", return_value=channel),
        patch("durabletask.client.stubs.TaskHubSidecarServiceStub", return_value=stub),
    ):
        with TaskHubGrpcClient(
                resiliency_options=GrpcClientResiliencyOptions(channel_recreate_failure_threshold=2)
        ) as client:
            install_resilient_test_stubs(client)
            on_recreate = Mock()
            client._resiliency_interceptor._on_recreate = on_recreate
            wait = getattr(client, client_method_name)
            for _ in range(3):
                with pytest.raises(TimeoutError):
                    wait("abc")
            assert client._client_failure_tracker.consecutive_failures == 0
            on_recreate.assert_not_called()
            with pytest.raises(FakeRpcError):
                client.get_orchestration_state("abc")
            with pytest.raises(TimeoutError):
                wait("abc")
            assert client._client_failure_tracker.consecutive_failures == 1
            on_recreate.assert_not_called()
            with pytest.raises(FakeRpcError):
                client.get_orchestration_state("abc")
            on_recreate.assert_called_once_with(client._resiliency_interceptor)

            assert client.get_orchestration_state("abc") is None
            assert client._client_failure_tracker.consecutive_failures == 0
            on_recreate.reset_mock()
            with pytest.raises(FakeRpcError):
                client.get_orchestration_state("abc")
            assert client._client_failure_tracker.consecutive_failures == 1
            on_recreate.assert_not_called()
            with pytest.raises(FakeRpcError):
                client.get_orchestration_state("abc")
            on_recreate.assert_called_once_with(client._resiliency_interceptor)


def test_sync_client_does_not_recreate_caller_owned_channel():
    provided_channel = MagicMock(name="provided-channel")
    stub = MagicMock()
    stub.GetInstance.side_effect = FakeRpcError(grpc.StatusCode.UNAVAILABLE)

    with (
        patch("durabletask.client.shared.get_grpc_channel") as mock_get_channel,
        patch(
            "durabletask.client.stubs.TaskHubSidecarServiceStub", return_value=stub
        ) as mock_stub,
        patch("threading.Timer") as mock_timer,
    ):
        client = TaskHubGrpcClient(
            channel=provided_channel,
            resiliency_options=GrpcClientResiliencyOptions(channel_recreate_failure_threshold=1),
        )
        # Note: caller-owned channels are intentionally NOT wrapped with the
        # resiliency interceptor (the channel is never recreated, so failure
        # tracking against it would have no observable effect). The mocked
        # stub therefore raises directly without triggering the interceptor.
        with pytest.raises(FakeRpcError):
            client.get_orchestration_state("abc")
        with pytest.raises(FakeRpcError):
            client.get_orchestration_state("abc")
        client.close()

    assert client._channel is provided_channel
    mock_get_channel.assert_not_called()
    mock_stub.assert_called_once_with(provided_channel)
    mock_timer.assert_not_called()
    provided_channel.close.assert_not_called()


def test_sync_client_context_manager_returns_self_and_calls_close():
    with (
        patch("durabletask.client.shared.get_grpc_channel", return_value=MagicMock()),
        patch("durabletask.client.stubs.TaskHubSidecarServiceStub", return_value=MagicMock()),
    ):
        client = TaskHubGrpcClient(host_address=HOST_ADDRESS)
        with patch.object(client, "close", wraps=client.close) as spy_close:
            with client as entered:
                assert entered is client
            spy_close.assert_called_once_with()


def test_sync_client_context_manager_closes_sdk_owned_channel():
    channel = MagicMock(name="sdk-owned-channel")
    with (
        patch("durabletask.client.shared.get_grpc_channel", return_value=channel),
        patch("durabletask.client.stubs.TaskHubSidecarServiceStub", return_value=MagicMock()),
    ):
        with TaskHubGrpcClient(host_address=HOST_ADDRESS) as client:
            assert client._closing is False
            assert client._owns_channel is True

    assert client._closing is True
    channel.close.assert_called_once_with()


def test_sync_client_context_manager_preserves_caller_owned_channel():
    provided_channel = MagicMock(name="caller-owned-channel")
    with patch("durabletask.client.stubs.TaskHubSidecarServiceStub", return_value=MagicMock()):
        with TaskHubGrpcClient(
                channel=provided_channel, host_address=HOST_ADDRESS) as client:
            assert client._channel is provided_channel
            assert client._owns_channel is False

    # close() is a no-op for caller-owned channels: the caller retains
    # ownership and is responsible for closing the channel themselves.
    provided_channel.close.assert_not_called()
    assert client._closing is False


def test_sync_client_context_manager_propagates_exception_and_calls_close():
    channel = MagicMock(name="sdk-owned-channel")
    with (
        patch("durabletask.client.shared.get_grpc_channel", return_value=channel),
        patch("durabletask.client.stubs.TaskHubSidecarServiceStub", return_value=MagicMock()),
    ):
        client = TaskHubGrpcClient(host_address=HOST_ADDRESS)
        raised = False
        try:
            with client:
                raise RuntimeError("boom")
        except RuntimeError as exc:
            raised = True
            assert str(exc) == "boom"
        assert raised, "RuntimeError raised inside the with block must propagate"

    assert client._closing is True
    channel.close.assert_called_once_with()


def test_sync_client_context_manager_cleans_up_resiliency_state():
    """Regression: exiting the ``with`` block tears down resiliency state
    introduced by PR #135 (retired channels + recreate thread).
    """
    first_channel = MagicMock(name="first-channel")
    second_channel = MagicMock(name="second-channel")
    first_stub = MagicMock()
    first_stub.GetInstance.side_effect = FakeRpcError(grpc.StatusCode.UNAVAILABLE)
    second_stub = MagicMock()
    second_stub.GetInstance.return_value = MagicMock(exists=False)
    close_timer = MagicMock(name="close-timer")

    with (
        patch(
            "durabletask.client.shared.get_grpc_channel",
            side_effect=[first_channel, second_channel],
        ),
        patch(
            "durabletask.client.stubs.TaskHubSidecarServiceStub",
            side_effect=[first_stub, second_stub],
        ),
        patch("threading.Timer", return_value=close_timer),
    ):
        with TaskHubGrpcClient(
                resiliency_options=GrpcClientResiliencyOptions(
                    channel_recreate_failure_threshold=1,
                    min_recreate_interval_seconds=0.0,
                )) as client:
            install_resilient_test_stubs(client)
            with pytest.raises(FakeRpcError):
                client.get_orchestration_state("abc")
            # Wait for the fire-and-forget recreate to finish so the retired
            # channel + timer are registered before the context manager exits.
            assert client._recreate_done_event.wait(timeout=5.0)

    assert client._closing is True
    close_timer.cancel.assert_called_once_with()
    first_channel.close.assert_called_once_with()
    second_channel.close.assert_called_once_with()
    assert client._retired_channels == {}
    # The recreate thread (if any) must have been joined during __exit__.
    recreate_thread = client._recreate_thread
    if recreate_thread is not None:
        assert not recreate_thread.is_alive()


def test_sync_client_supports_context_manager_reentry_after_use():
    """``with`` is idempotent against repeated ``close()`` calls."""
    channel = MagicMock(name="sdk-owned-channel")
    with (
        patch("durabletask.client.shared.get_grpc_channel", return_value=channel),
        patch("durabletask.client.stubs.TaskHubSidecarServiceStub", return_value=MagicMock()),
    ):
        client = TaskHubGrpcClient(host_address=HOST_ADDRESS)
        with client:
            pass
        # Calling close() again after the context manager has already torn
        # down the channel must not raise (mirrors how ``AsyncTaskHubGrpcClient``
        # tolerates explicit close-after-aexit during shutdown sequences).
        client.close()

    assert channel.close.call_count >= 1


def test_sync_client_recreate_cooldown_prevents_immediate_repeated_recreation():
    first_channel = MagicMock(name="first-channel")
    second_channel = MagicMock(name="second-channel")
    third_channel = MagicMock(name="third-channel")
    first_stub = MagicMock()
    second_stub = MagicMock()
    third_stub = MagicMock()
    first_stub.GetInstance.side_effect = FakeRpcError(grpc.StatusCode.UNAVAILABLE)
    second_stub.GetInstance.side_effect = [
        FakeRpcError(grpc.StatusCode.UNAVAILABLE),
        FakeRpcError(grpc.StatusCode.UNAVAILABLE),
    ]
    timer1 = MagicMock(name="close-timer-1")
    timer2 = MagicMock(name="close-timer-2")

    with (
        patch(
            "durabletask.client.shared.get_grpc_channel",
            side_effect=[first_channel, second_channel, third_channel],
        ) as mock_get_channel,
        patch(
            "durabletask.client.stubs.TaskHubSidecarServiceStub",
            side_effect=[first_stub, second_stub, third_stub],
        ),
        patch(
            "durabletask.client.time.monotonic",
            side_effect=[100.0, 100.0, 101.0, 131.0, 131.0],
        ),
        patch("threading.Timer", side_effect=[timer1, timer2]) as mock_timer,
    ):
        client = TaskHubGrpcClient(
            host_address=HOST_ADDRESS,
            resiliency_options=GrpcClientResiliencyOptions(
                channel_recreate_failure_threshold=1,
                min_recreate_interval_seconds=30.0,
            ),
        )
        install_resilient_test_stubs(client)
        first_interceptor = client._resiliency_interceptor
        with pytest.raises(FakeRpcError):
            client.get_orchestration_state("abc")
        # Wait for the fire-and-forget recreate to complete before asserting
        # the channel was swapped.
        await_sync_recreate(client)
        assert client._channel is second_channel
        second_interceptor = client._resiliency_interceptor
        assert second_interceptor is not first_interceptor
        assert mock_get_channel.call_count == 2

        with pytest.raises(FakeRpcError):
            client.get_orchestration_state("abc")
        # Cooldown should fire-and-forget but exit without recreating; wait
        # for the no-op recreate to complete so the assertion is deterministic.
        await_sync_recreate(client)
        assert client._channel is second_channel
        assert mock_get_channel.call_count == 2

        with pytest.raises(FakeRpcError):
            client.get_orchestration_state("abc")
        await_sync_recreate(client)
        assert client._channel is third_channel

    cookies = client._channel_interceptors[-1]
    assert isinstance(cookies, CookieInterceptor)
    assert client._resiliency_interceptor is not second_interceptor
    assert mock_get_channel.call_args_list == [
        call(
            host_address=HOST_ADDRESS,
            secure_channel=False,
            interceptors=[observer, cookies],
            channel_options=None,
        )
        for observer in (first_interceptor, second_interceptor, client._resiliency_interceptor)
    ]
    assert mock_timer.call_count == 2
    first_timer_call, second_timer_call = mock_timer.call_args_list
    assert first_timer_call.args[0] == 30.0
    assert first_timer_call.args[1].__self__ is client
    assert first_timer_call.args[1].__func__ is TaskHubGrpcClient._close_retired_channel
    assert first_timer_call.kwargs == {"args": (first_channel,)}
    assert second_timer_call.args[0] == 30.0
    assert second_timer_call.args[1].__self__ is client
    assert second_timer_call.args[1].__func__ is TaskHubGrpcClient._close_retired_channel
    assert second_timer_call.kwargs == {"args": (second_channel,)}
    assert timer1.daemon is True
    assert timer2.daemon is True
    timer1.start.assert_called_once_with()
    timer2.start.assert_called_once_with()


def test_sync_client_resets_failure_tracking_after_success():
    stub = MagicMock()
    stub.GetInstance.side_effect = [
        FakeRpcError(grpc.StatusCode.UNAVAILABLE),
        MagicMock(exists=False),
    ]

    with (
        patch("durabletask.client.shared.get_grpc_channel", return_value=MagicMock()),
        patch("durabletask.client.stubs.TaskHubSidecarServiceStub", return_value=stub),
    ):
        client = TaskHubGrpcClient(
            resiliency_options=GrpcClientResiliencyOptions(channel_recreate_failure_threshold=2)
        )
        install_resilient_test_stubs(client)
        with pytest.raises(FakeRpcError):
            client.get_orchestration_state("abc")
        assert client.get_orchestration_state("abc") is None
        assert client._client_failure_tracker.consecutive_failures == 0


def test_sync_client_resets_failure_tracking_after_application_error():
    stub = MagicMock()
    stub.GetInstance.side_effect = [
        FakeRpcError(grpc.StatusCode.UNAVAILABLE),
        FakeRpcError(grpc.StatusCode.INVALID_ARGUMENT),
    ]

    with (
        patch("durabletask.client.shared.get_grpc_channel", return_value=MagicMock()),
        patch("durabletask.client.stubs.TaskHubSidecarServiceStub", return_value=stub),
    ):
        client = TaskHubGrpcClient(
            resiliency_options=GrpcClientResiliencyOptions(channel_recreate_failure_threshold=2)
        )
        install_resilient_test_stubs(client)
        with pytest.raises(FakeRpcError):
            client.get_orchestration_state("abc")
        with pytest.raises(FakeRpcError):
            client.get_orchestration_state("abc")
        assert client._client_failure_tracker.consecutive_failures == 0


def test_sync_client_ignores_late_success_from_retired_channel():
    first_channel = MagicMock(name="first-channel")
    second_channel = MagicMock(name="second-channel")
    third_channel = MagicMock(name="third-channel")
    first_stub = MagicMock()
    second_stub = MagicMock()
    third_stub = MagicMock()

    call1_started = threading.Event()
    call1_release = threading.Event()
    first_calls = 0
    first_calls_lock = threading.Lock()

    def first_get_instance(_request):
        nonlocal first_calls
        with first_calls_lock:
            first_calls += 1
            call_num = first_calls
        if call_num == 1:
            call1_started.set()
            assert call1_release.wait(timeout=5.0)
            return MagicMock(exists=False)
        raise FakeRpcError(grpc.StatusCode.UNAVAILABLE)

    first_stub.GetInstance.side_effect = first_get_instance
    second_stub.GetInstance.side_effect = [
        FakeRpcError(grpc.StatusCode.UNAVAILABLE),
        FakeRpcError(grpc.StatusCode.UNAVAILABLE),
    ]

    with (
        patch(
            "durabletask.client.shared.get_grpc_channel",
            side_effect=[first_channel, second_channel, third_channel],
        ),
        patch(
            "durabletask.client.stubs.TaskHubSidecarServiceStub",
            side_effect=[first_stub, second_stub, third_stub],
        ),
        patch("threading.Timer", side_effect=[MagicMock(), MagicMock()]),
    ):
        client = TaskHubGrpcClient(
            resiliency_options=GrpcClientResiliencyOptions(
                channel_recreate_failure_threshold=2,
                min_recreate_interval_seconds=0.0,
            )
        )
        install_resilient_test_stubs(client)

        errors: list[BaseException] = []
        results: list[object] = []

        def run_overlapping_call():
            try:
                results.append(client.get_orchestration_state("late-ok"))
            except BaseException as exc:  # pragma: no cover - diagnostic capture
                errors.append(exc)

        thread = threading.Thread(target=run_overlapping_call)
        thread.start()
        assert call1_started.wait(timeout=5.0)

        for _ in range(2):
            with pytest.raises(FakeRpcError):
                client.get_orchestration_state("abc")
        await_sync_recreate(client)
        assert client._channel is second_channel

        with pytest.raises(FakeRpcError):
            client.get_orchestration_state("abc")
        assert client._channel is second_channel

        # Finishing the retired channel's call must not clear the new channel's streak.
        call1_release.set()
        thread.join(timeout=5.0)
        assert not thread.is_alive()
        assert not errors
        assert results == [None]
        assert client._client_failure_tracker.consecutive_failures == 1

        with pytest.raises(FakeRpcError):
            client.get_orchestration_state("abc")
        await_sync_recreate(client)
        assert client._channel is third_channel
        client.close()


def test_sync_client_ignores_late_failure_from_retired_channel():
    first_channel = MagicMock(name="first-channel")
    second_channel = MagicMock(name="second-channel")
    third_channel = MagicMock(name="third-channel")
    first_stub = MagicMock()
    second_stub = MagicMock()
    third_stub = MagicMock()

    call1_started = threading.Event()
    call1_release = threading.Event()
    first_calls = 0
    first_calls_lock = threading.Lock()

    def first_get_instance(_request):
        nonlocal first_calls
        with first_calls_lock:
            first_calls += 1
            call_num = first_calls
        if call_num == 1:
            call1_started.set()
            assert call1_release.wait(timeout=5.0)
        raise FakeRpcError(grpc.StatusCode.UNAVAILABLE)

    first_stub.GetInstance.side_effect = first_get_instance
    second_stub.GetInstance.side_effect = FakeRpcError(grpc.StatusCode.UNAVAILABLE)

    with (
        patch(
            "durabletask.client.shared.get_grpc_channel",
            side_effect=[first_channel, second_channel, third_channel],
        ) as mock_get_channel,
        patch(
            "durabletask.client.stubs.TaskHubSidecarServiceStub",
            side_effect=[first_stub, second_stub, third_stub],
        ),
        patch("threading.Timer", return_value=MagicMock()),
    ):
        client = TaskHubGrpcClient(
            resiliency_options=GrpcClientResiliencyOptions(
                channel_recreate_failure_threshold=2,
                min_recreate_interval_seconds=0.0,
            )
        )
        install_resilient_test_stubs(client)

        errors: list[BaseException] = []

        def run_overlapping_call():
            try:
                client.get_orchestration_state("late-fail")
            except BaseException as exc:
                errors.append(exc)

        thread = threading.Thread(target=run_overlapping_call)
        thread.start()
        assert call1_started.wait(timeout=5.0)

        for _ in range(2):
            with pytest.raises(FakeRpcError):
                client.get_orchestration_state("abc")
        await_sync_recreate(client)
        assert client._channel is second_channel

        with pytest.raises(FakeRpcError):
            client.get_orchestration_state("abc")
        assert client._client_failure_tracker.consecutive_failures == 1

        # Late failure from the retired channel must neither advance nor trigger recreate.
        call1_release.set()
        thread.join(timeout=5.0)
        assert not thread.is_alive()
        assert len(errors) == 1 and isinstance(errors[0], FakeRpcError)
        if client._recreate_thread is not None:
            client._recreate_thread.join(timeout=5.0)
        assert mock_get_channel.call_count == 2
        assert client._channel is second_channel
        assert client._client_failure_tracker.consecutive_failures == 1
        client.close()


def test_sync_client_ignores_late_threshold_crossing_from_retired_channel():
    first_channel = MagicMock(name="first-channel")
    second_channel = MagicMock(name="second-channel")
    third_channel = MagicMock(name="third-channel")
    first_stub = MagicMock()
    second_stub = MagicMock()
    third_stub = MagicMock()

    call1_started = threading.Event()
    call1_release = threading.Event()
    first_calls = 0
    first_calls_lock = threading.Lock()

    def first_get_instance(_request):
        nonlocal first_calls
        with first_calls_lock:
            first_calls += 1
            call_num = first_calls
        if call_num == 1:
            call1_started.set()
            assert call1_release.wait(timeout=5.0)
        raise FakeRpcError(grpc.StatusCode.UNAVAILABLE)

    first_stub.GetInstance.side_effect = first_get_instance

    with (
        patch(
            "durabletask.client.shared.get_grpc_channel",
            side_effect=[first_channel, second_channel, third_channel],
        ) as mock_get_channel,
        patch(
            "durabletask.client.stubs.TaskHubSidecarServiceStub",
            side_effect=[first_stub, second_stub, third_stub],
        ),
        patch("threading.Timer", return_value=MagicMock()),
    ):
        client = TaskHubGrpcClient(
            resiliency_options=GrpcClientResiliencyOptions(
                channel_recreate_failure_threshold=1,
                min_recreate_interval_seconds=0.0,
            )
        )
        install_resilient_test_stubs(client)

        errors: list[BaseException] = []

        def run_overlapping_call():
            try:
                client.get_orchestration_state("late-threshold")
            except BaseException as exc:
                errors.append(exc)

        thread = threading.Thread(target=run_overlapping_call)
        thread.start()
        assert call1_started.wait(timeout=5.0)

        with pytest.raises(FakeRpcError):
            client.get_orchestration_state("abc")
        await_sync_recreate(client)
        assert client._channel is second_channel

        call1_release.set()
        thread.join(timeout=5.0)
        assert not thread.is_alive()
        assert len(errors) == 1 and isinstance(errors[0], FakeRpcError)
        if client._recreate_thread is not None:
            client._recreate_thread.join(timeout=5.0)
        assert mock_get_channel.call_count == 2
        assert client._channel is second_channel
        client.close()


def test_sync_client_recreates_on_first_failure_when_monotonic_clock_near_zero():
    first_channel = MagicMock(name="first-channel")
    second_channel = MagicMock(name="second-channel")
    third_channel = MagicMock(name="third-channel")
    first_stub = MagicMock()
    second_stub = MagicMock()
    third_stub = MagicMock()
    first_stub.GetInstance.side_effect = FakeRpcError(grpc.StatusCode.UNAVAILABLE)
    second_stub.GetInstance.side_effect = [
        FakeRpcError(grpc.StatusCode.UNAVAILABLE),
        FakeRpcError(grpc.StatusCode.UNAVAILABLE),
    ]

    with (
        patch(
            "durabletask.client.shared.get_grpc_channel",
            side_effect=[first_channel, second_channel, third_channel],
        ) as mock_get_channel,
        patch(
            "durabletask.client.stubs.TaskHubSidecarServiceStub",
            side_effect=[first_stub, second_stub, third_stub],
        ),
        patch(
            "durabletask.client.time.monotonic",
            side_effect=[0.5, 0.5, 1.0, 31.0, 31.0],
        ),
        patch("threading.Timer", side_effect=[MagicMock(), MagicMock()]),
    ):
        client = TaskHubGrpcClient(
            resiliency_options=GrpcClientResiliencyOptions(
                channel_recreate_failure_threshold=1,
                min_recreate_interval_seconds=30.0,
            )
        )
        install_resilient_test_stubs(client)

        with pytest.raises(FakeRpcError):
            client.get_orchestration_state("abc")
        await_sync_recreate(client)
        assert client._channel is second_channel
        assert mock_get_channel.call_count == 2

        with pytest.raises(FakeRpcError):
            client.get_orchestration_state("abc")
        await_sync_recreate(client)
        assert client._channel is second_channel
        assert mock_get_channel.call_count == 2

        with pytest.raises(FakeRpcError):
            client.get_orchestration_state("abc")
        await_sync_recreate(client)
        assert client._channel is third_channel
        assert mock_get_channel.call_count == 3
        client.close()


def test_sync_client_recreate_cooldown_starts_after_channel_install_completes():
    first_channel = MagicMock(name="first-channel")
    second_channel = MagicMock(name="second-channel")
    third_channel = MagicMock(name="third-channel")
    first_stub = MagicMock()
    second_stub = MagicMock()
    third_stub = MagicMock()
    first_stub.GetInstance.side_effect = FakeRpcError(grpc.StatusCode.UNAVAILABLE)
    second_stub.GetInstance.side_effect = [
        FakeRpcError(grpc.StatusCode.UNAVAILABLE),
        FakeRpcError(grpc.StatusCode.UNAVAILABLE),
        FakeRpcError(grpc.StatusCode.UNAVAILABLE),
    ]

    clock = 0.5
    channel_calls = 0

    def get_channel_side_effect(**_kwargs):
        nonlocal clock, channel_calls
        channel_calls += 1
        if channel_calls == 1:
            return first_channel
        if channel_calls == 2:
            clock = 20.5
            return second_channel
        return third_channel

    with (
        patch(
            "durabletask.client.shared.get_grpc_channel",
            side_effect=get_channel_side_effect,
        ) as mock_get_channel,
        patch(
            "durabletask.client.stubs.TaskHubSidecarServiceStub",
            side_effect=[first_stub, second_stub, third_stub],
        ),
        patch("durabletask.client.time.monotonic", side_effect=lambda: clock),
        patch("threading.Timer", side_effect=[MagicMock(), MagicMock()]),
    ):
        client = TaskHubGrpcClient(
            resiliency_options=GrpcClientResiliencyOptions(
                channel_recreate_failure_threshold=1,
                min_recreate_interval_seconds=30.0,
            )
        )
        install_resilient_test_stubs(client)

        with pytest.raises(FakeRpcError):
            client.get_orchestration_state("abc")
        await_sync_recreate(client)
        assert client._channel is second_channel
        assert mock_get_channel.call_count == 2

        clock = 31.0
        with pytest.raises(FakeRpcError):
            client.get_orchestration_state("abc")
        await_sync_recreate(client)
        assert client._channel is second_channel
        assert mock_get_channel.call_count == 2

        clock = 50.4
        with pytest.raises(FakeRpcError):
            client.get_orchestration_state("abc")
        await_sync_recreate(client)
        assert client._channel is second_channel
        assert mock_get_channel.call_count == 2

        clock = 50.5
        with pytest.raises(FakeRpcError):
            client.get_orchestration_state("abc")
        await_sync_recreate(client)
        assert client._channel is third_channel
        assert mock_get_channel.call_count == 3
        client.close()


def test_sync_client_single_flight_and_stale_interceptor_isolation():
    first_channel = MagicMock(name="first-channel")
    second_channel = MagicMock(name="second-channel")
    third_channel = MagicMock(name="third-channel")
    first_stub = MagicMock()
    second_stub = MagicMock()
    third_stub = MagicMock()
    first_stub.GetInstance.side_effect = FakeRpcError(grpc.StatusCode.UNAVAILABLE)
    second_stub.GetInstance.side_effect = FakeRpcError(grpc.StatusCode.UNAVAILABLE)

    recreate_started = threading.Event()
    allow_recreate = threading.Event()
    channel_calls = 0

    def get_channel_side_effect(**_kwargs):
        nonlocal channel_calls
        channel_calls += 1
        if channel_calls == 1:
            return first_channel
        if channel_calls == 2:
            recreate_started.set()
            assert allow_recreate.wait(timeout=5.0)
            return second_channel
        return third_channel

    with (
        patch(
            "durabletask.client.shared.get_grpc_channel",
            side_effect=get_channel_side_effect,
        ) as mock_get_channel,
        patch(
            "durabletask.client.stubs.TaskHubSidecarServiceStub",
            side_effect=[first_stub, second_stub, third_stub],
        ),
        patch("threading.Timer", side_effect=[MagicMock(), MagicMock()]),
    ):
        client = TaskHubGrpcClient(
            resiliency_options=GrpcClientResiliencyOptions(
                channel_recreate_failure_threshold=1,
                min_recreate_interval_seconds=0.0,
            )
        )
        install_resilient_test_stubs(client)
        first_interceptor = client._resiliency_interceptor
        assert first_interceptor is not None

        # First failure starts the recreate thread; block it before swapping.
        with pytest.raises(FakeRpcError):
            client.get_orchestration_state("trigger")
        assert recreate_started.wait(timeout=5.0)
        in_flight_thread = client._recreate_thread
        assert in_flight_thread is not None and in_flight_thread.is_alive()

        # Concurrent failures on the old channel while recreate is in flight must
        # single-flight onto the existing recreate thread.
        barrier = threading.Barrier(4)
        worker_errors: list[BaseException] = []

        def fail_concurrently():
            try:
                barrier.wait(timeout=5.0)
                client.get_orchestration_state("concurrent")
            except FakeRpcError:
                pass
            except BaseException as exc:  # pragma: no cover - diagnostic capture
                worker_errors.append(exc)

        threads = [threading.Thread(target=fail_concurrently) for _ in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=5.0)
            assert not thread.is_alive()
        assert not worker_errors
        assert client._recreate_thread is in_flight_thread
        assert in_flight_thread.is_alive()

        allow_recreate.set()
        await_sync_recreate(client)
        assert client._channel is second_channel
        assert mock_get_channel.call_count == 2

        # Direct stale-source recreate schedules (as if a thread raced past
        # interceptor dispatch before channel swap) must also be ignored.
        client._schedule_recreate(first_interceptor)
        client._maybe_recreate_channel(first_interceptor)
        assert client._channel is second_channel
        assert mock_get_channel.call_count == 2
        client.close()


@pytest.mark.asyncio
async def test_async_client_recreates_sdk_owned_channel_with_original_transport_inputs():
    rpc_error = make_aio_rpc_error(grpc.StatusCode.UNAVAILABLE)
    first_channel = MagicMock(name="first-channel")
    first_channel.close = AsyncMock()
    second_channel = MagicMock(name="second-channel")
    second_channel.close = AsyncMock()
    first_stub = MagicMock()
    first_stub.GetInstance = AsyncMock(side_effect=rpc_error)
    second_stub = MagicMock()
    second_stub.GetInstance = AsyncMock(return_value=MagicMock(exists=False))
    host_address = "localhost:4001"
    interceptors = [DefaultAsyncClientInterceptorImpl(METADATA)]
    channel_options = GrpcChannelOptions(max_send_message_length=4321)

    with patch(
            "durabletask.client.shared.get_async_grpc_channel",
            side_effect=[first_channel, second_channel],
    ) as mock_get_channel, patch(
            "durabletask.client.stubs.TaskHubSidecarServiceStub", side_effect=[first_stub, second_stub]
    ):
        client = AsyncTaskHubGrpcClient(
            host_address=host_address,
            secure_channel=True,
            interceptors=interceptors,
            channel_options=channel_options,
            resiliency_options=GrpcClientResiliencyOptions(
                channel_recreate_failure_threshold=1,
                min_recreate_interval_seconds=0.0,
            ),
        )
        install_resilient_test_stubs(client)
        first_interceptor = client._resiliency_interceptor
        try:
            with pytest.raises(grpc.aio.AioRpcError):
                await client.get_orchestration_state("abc")
            # Fire-and-forget recreate runs as an asyncio task; await its
            # completion before issuing the call that should see the new
            # channel.
            await asyncio.wait_for(client._recreate_done_event.wait(), timeout=5.0)
            await client.get_orchestration_state("abc")
        finally:
            await client.close()

    cookies = client._channel_interceptors[-2:]
    assert [type(i) for i in cookies] == [_AsyncUnaryCookieInterceptor, _AsyncStreamCookieInterceptor]
    assert first_interceptor is not client._resiliency_interceptor
    assert mock_get_channel.call_args_list == [
        call(host_address=host_address, secure_channel=True, interceptors=[observer, *interceptors, *cookies],
             channel_options=channel_options)
        for observer in (first_interceptor, client._resiliency_interceptor)
    ]


@pytest.mark.asyncio
async def test_async_client_close_closes_retired_channels_immediately():
    rpc_error = make_aio_rpc_error(grpc.StatusCode.UNAVAILABLE)
    first_channel = MagicMock(name="first-channel")
    first_channel.close = AsyncMock()
    second_channel = MagicMock(name="second-channel")
    second_channel.close = AsyncMock()
    first_stub = MagicMock()
    first_stub.GetInstance = AsyncMock(side_effect=rpc_error)
    second_stub = MagicMock()
    second_stub.GetInstance = AsyncMock(return_value=MagicMock(exists=False))
    cleanup_started = asyncio.Event()
    release_cleanup = asyncio.Event()

    async def blocked_close_retired_channel(self, channel, usage):
        cleanup_started.set()
        await release_cleanup.wait()
        await channel.close()

    with (
        patch(
            "durabletask.client.shared.get_async_grpc_channel",
            side_effect=[first_channel, second_channel],
        ),
        patch(
            "durabletask.client.stubs.TaskHubSidecarServiceStub",
            side_effect=[first_stub, second_stub],
        ),
        patch.object(
            AsyncTaskHubGrpcClient,
            "_close_retired_channel",
            new=blocked_close_retired_channel,
        ),
    ):
        client = AsyncTaskHubGrpcClient(
            resiliency_options=GrpcClientResiliencyOptions(
                channel_recreate_failure_threshold=1,
                min_recreate_interval_seconds=0.0,
            )
        )
        install_resilient_test_stubs(client)
        with pytest.raises(grpc.aio.AioRpcError):
            await client.get_orchestration_state("abc")
        await cleanup_started.wait()

        try:
            await client.close()
            first_channel.close.assert_awaited_once()
            second_channel.close.assert_awaited_once()
        finally:
            release_cleanup.set()
            await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_async_client_does_not_recreate_caller_owned_channel():
    provided_channel = MagicMock(name="provided-channel")
    stub = MagicMock()
    stub.GetInstance = AsyncMock(side_effect=make_aio_rpc_error(grpc.StatusCode.UNAVAILABLE))

    with patch("durabletask.client.shared.get_async_grpc_channel") as mock_get_channel, patch(
            "durabletask.client.stubs.TaskHubSidecarServiceStub", return_value=stub
    ):
        client = AsyncTaskHubGrpcClient(
            channel=provided_channel,
            resiliency_options=GrpcClientResiliencyOptions(channel_recreate_failure_threshold=1),
        )
        # Caller-owned channels intentionally bypass the resiliency interceptor
        # (we never recreate them).
        with pytest.raises(grpc.aio.AioRpcError):
            await client.get_orchestration_state("abc")
        with pytest.raises(grpc.aio.AioRpcError):
            await client.get_orchestration_state("abc")

    assert client._channel is provided_channel
    mock_get_channel.assert_not_called()


@pytest.mark.asyncio
async def test_async_client_close_prevents_channel_recreation_race():
    first_channel = MagicMock(name="first-channel")
    first_channel.close = AsyncMock()
    second_channel = MagicMock(name="second-channel")
    second_channel.close = AsyncMock()
    first_stub = MagicMock()
    first_stub.GetInstance = AsyncMock(side_effect=make_aio_rpc_error(grpc.StatusCode.UNAVAILABLE))
    second_stub = MagicMock()
    second_stub.GetInstance = AsyncMock(return_value=MagicMock(exists=False))

    with patch(
            "durabletask.client.shared.get_async_grpc_channel",
            side_effect=[first_channel, second_channel],
    ) as mock_get_channel, patch(
            "durabletask.client.stubs.TaskHubSidecarServiceStub", side_effect=[first_stub, second_stub]
    ):
        client = AsyncTaskHubGrpcClient(
            resiliency_options=GrpcClientResiliencyOptions(
                channel_recreate_failure_threshold=1,
                min_recreate_interval_seconds=0.0,
            )
        )
        install_resilient_test_stubs(client)
        await client._recreate_lock.acquire()
        try:
            rpc_task = asyncio.create_task(client.get_orchestration_state("abc"))
            while first_stub.GetInstance.await_count == 0:
                await asyncio.sleep(0)
            close_task = asyncio.create_task(client.close())
            await asyncio.sleep(0)
        finally:
            client._recreate_lock.release()

        with pytest.raises(grpc.aio.AioRpcError):
            _ = await rpc_task
        _ = await close_task

    assert mock_get_channel.call_count == 1
    first_channel.close.assert_awaited_once()
    second_channel.close.assert_not_awaited()


def test_worker_stores_resiliency_options():
    resiliency = GrpcWorkerResiliencyOptions(channel_recreate_failure_threshold=9)
    worker = TaskHubGrpcWorker(resiliency_options=resiliency)
    assert worker._resiliency_options is resiliency


def test_suspend_resume_orchestration_includes_optional_reason():
    stub = MagicMock()

    with patch('durabletask.client.shared.get_grpc_channel', return_value=MagicMock()), patch(
            'durabletask.client.stubs.TaskHubSidecarServiceStub', return_value=stub):
        client = TaskHubGrpcClient()
        client.suspend_orchestration('suspended', reason='maintenance')
        client.resume_orchestration('resumed')

    suspend_request = stub.SuspendInstance.call_args.args[0]
    assert suspend_request.instanceId == 'suspended'
    assert suspend_request.reason.value == 'maintenance'
    resume_request = stub.ResumeInstance.call_args.args[0]
    assert resume_request.instanceId == 'resumed'
    assert not resume_request.HasField('reason')


@pytest.mark.asyncio
async def test_async_suspend_resume_orchestration_includes_optional_reason():
    stub = MagicMock()
    stub.SuspendInstance = AsyncMock()
    stub.ResumeInstance = AsyncMock()

    with patch('durabletask.client.shared.get_async_grpc_channel', return_value=MagicMock()), patch(
            'durabletask.client.stubs.TaskHubSidecarServiceStub', return_value=stub):
        client = AsyncTaskHubGrpcClient()
        await client.suspend_orchestration('suspended')
        await client.resume_orchestration('resumed', reason='maintenance complete')

    suspend_request = stub.SuspendInstance.call_args.args[0]
    assert suspend_request.instanceId == 'suspended'
    assert not suspend_request.HasField('reason')
    resume_request = stub.ResumeInstance.call_args.args[0]
    assert resume_request.instanceId == 'resumed'
    assert resume_request.reason.value == 'maintenance complete'


def test_get_orchestration_history_aggregates_chunks_and_deexternalizes_payloads():
    store = FakePayloadStore()
    token = store.upload(b'history payload')
    stream = [
        pb.HistoryChunk(events=[
            pb.HistoryEvent(
                eventId=1,
                taskCompleted=pb.TaskCompletedEvent(
                    taskScheduledId=42,
                    result=wrappers_pb2.StringValue(value=token),
                ),
            )
        ]),
        pb.HistoryChunk(events=[pb.HistoryEvent(eventId=2, executionCompleted=pb.ExecutionCompletedEvent())]),
    ]

    stub = MagicMock()
    stub.StreamInstanceHistory.return_value = stream

    with patch('durabletask.client.shared.get_grpc_channel', return_value=MagicMock()), patch(
            'durabletask.client.stubs.TaskHubSidecarServiceStub', return_value=stub):
        history_client = TaskHubGrpcClient(payload_store=store)
        events = history_client.get_orchestration_history('abc')

    assert [event.event_id for event in events] == [1, 2]
    assert isinstance(events[0], history.TaskCompletedEvent)
    assert events[0].result == 'history payload'
    req = stub.StreamInstanceHistory.call_args.args[0]
    assert req.instanceId == 'abc'


def test_list_instance_ids_returns_page():
    stub = MagicMock()
    stub.ListInstanceIds.return_value = pb.ListInstanceIdsResponse(
        instanceIds=['a', 'b'],
        lastInstanceKey=wrappers_pb2.StringValue(value='b'),
    )

    with patch('durabletask.client.shared.get_grpc_channel', return_value=MagicMock()), patch(
            'durabletask.client.stubs.TaskHubSidecarServiceStub', return_value=stub):
        history_client = TaskHubGrpcClient()
        page = history_client.list_instance_ids(
            runtime_status=[OrchestrationStatus.COMPLETED],
            completed_time_from=datetime(2025, 1, 1, tzinfo=UTC),
            page_size=2,
            continuation_token='prev',
        )

    assert page.items == ['a', 'b']
    assert page.continuation_token == 'b'
    req = stub.ListInstanceIds.call_args.args[0]
    assert list(req.runtimeStatus) == [pb.ORCHESTRATION_STATUS_COMPLETED]
    assert req.pageSize == 2
    assert req.lastInstanceKey.value == 'prev'


@pytest.mark.asyncio
async def test_async_get_orchestration_history_aggregates_chunks_and_deexternalizes_payloads():
    store = FakePayloadStore()
    token = store.upload(b'async history payload')

    async def stream():
        yield pb.HistoryChunk(events=[
            pb.HistoryEvent(
                eventId=3,
                taskCompleted=pb.TaskCompletedEvent(
                    taskScheduledId=43,
                    result=wrappers_pb2.StringValue(value=token),
                ),
            )
        ])

    stub = MagicMock()
    stub.StreamInstanceHistory.return_value = stream()

    with patch('durabletask.client.shared.get_async_grpc_channel', return_value=MagicMock()), patch(
            'durabletask.client.stubs.TaskHubSidecarServiceStub', return_value=stub):
        history_client = AsyncTaskHubGrpcClient(payload_store=store)
        events = await history_client.get_orchestration_history('async-abc')

    assert [event.event_id for event in events] == [3]
    assert isinstance(events[0], history.TaskCompletedEvent)
    assert events[0].result == 'async history payload'


@pytest.mark.asyncio
async def test_async_list_instance_ids_returns_page():
    stub = MagicMock()
    stub.ListInstanceIds = AsyncMock(return_value=pb.ListInstanceIdsResponse(
        instanceIds=['one'],
        lastInstanceKey=wrappers_pb2.StringValue(value='one'),
    ))

    with patch('durabletask.client.shared.get_async_grpc_channel', return_value=MagicMock()), patch(
            'durabletask.client.stubs.TaskHubSidecarServiceStub', return_value=stub):
        history_client = AsyncTaskHubGrpcClient()
        page = await history_client.list_instance_ids(page_size=1)

    assert page.items == ['one']
    assert page.continuation_token == 'one'
