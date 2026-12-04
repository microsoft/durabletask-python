# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

import logging
import os
import socket
import uuid
from collections.abc import Sequence

import grpc
from azure.core.credentials import TokenCredential

from durabletask.azuremanaged.internal.durabletask_grpc_interceptor import \
    DTSDefaultClientInterceptorImpl
from durabletask.grpc_options import (
    GrpcChannelOptions,
    GrpcWorkerResiliencyOptions,
)
from durabletask.exception_properties import ExceptionPropertiesProvider
import durabletask.internal.shared as shared
from durabletask.payload.store import PayloadStore
from durabletask.serialization import DataConverter
from durabletask.worker import (
    ConcurrencyOptions,
    TaskHubGrpcWorker,
)


# Worker class used for Durable Task Scheduler (DTS)
class DurableTaskSchedulerWorker(TaskHubGrpcWorker):
    """A worker implementation for Azure Durable Task Scheduler (DTS).

    This class extends TaskHubGrpcWorker to provide integration with Azure's
    Durable Task Scheduler service. It handles authentication via Azure credentials
    and configures the necessary gRPC interceptors for DTS communication.

    Args:
        host_address (str): The gRPC endpoint address of the DTS service.
        taskhub (str): The name of the task hub. Cannot be empty.
        token_credential (TokenCredential | None): Azure credential for authentication.
            If None, anonymous authentication will be used.
        resource_id (str | None, optional): Token audience override. If None or empty,
            defaults to ``https://durabletask.azure.us`` when ``REGION_NAME`` starts
            with ``usgov`` or ``usdod`` (case-insensitive), or ``https://durabletask.io``
            otherwise. Surrounding whitespace, trailing slashes, and an existing
            ``/.default`` suffix are removed before requesting the ``/.default`` scope.
            Does not configure the service endpoint or the credential's authority.
        secure_channel (bool, optional): Whether to use a secure gRPC channel (TLS).
            Defaults to True.
        resiliency_options (GrpcWorkerResiliencyOptions | None, optional): Worker-side
            gRPC resiliency settings forwarded to the base worker.
        concurrency_options (ConcurrencyOptions | None, optional): Configuration
            for controlling worker concurrency limits. If None, default concurrency
            settings will be used.
        payload_store (PayloadStore | None, optional): A payload store for
            externalizing large payloads. If None, payloads are sent inline.
        log_handler (logging.Handler | None, optional): Deprecated custom logging
            handler for worker logs. Use ``logger`` instead.
        log_formatter (logging.Formatter | None, optional): Deprecated custom log
            formatter. Use ``logger`` instead.
        logger (logging.Logger | None, optional): Caller-configured logger for
            worker logs. It cannot be combined with ``log_handler`` or
            ``log_formatter``; doing so raises ``ValueError``.
        exception_properties_provider (ExceptionPropertiesProvider | None, optional):
            Extracts portable custom properties from exceptions reported by this worker.

    Raises:
        ValueError: If taskhub is empty or None.
        ValueError: If resource_id becomes empty after normalization.

    Example:
        >>> from azure.identity import DefaultAzureCredential
        >>> from durabletask.azuremanaged import DurableTaskSchedulerWorker
        >>> from durabletask.worker import ConcurrencyOptions
        >>>
        >>> credential = DefaultAzureCredential()
        >>> concurrency = ConcurrencyOptions(max_concurrent_activities=10)
        >>> worker = DurableTaskSchedulerWorker(
        ...     host_address="my-dts-service.azure.com:443",
        ...     taskhub="my-task-hub",
        ...     token_credential=credential,
        ...     concurrency_options=concurrency
        ... )

    Note:
        This worker automatically configures DTS-specific gRPC interceptors
        for authentication and task hub routing. The parent class metadata
        parameter is set to None since authentication is handled by the
        DTS interceptor.
    """

    _default_reconnect_on_unconfirmed_outcome = True

    def __init__(self, *,
                 host_address: str,
                 taskhub: str,
                 token_credential: TokenCredential | None,
                 resource_id: str | None = None,
                 channel: grpc.Channel | None = None,
                 secure_channel: bool = True,
                 interceptors: Sequence[shared.ClientInterceptor] | None = None,
                 channel_options: GrpcChannelOptions | None = None,
                 resiliency_options: GrpcWorkerResiliencyOptions | None = None,
                 concurrency_options: ConcurrencyOptions | None = None,
                 payload_store: PayloadStore | None = None,
                 data_converter: DataConverter | None = None,
                 log_handler: logging.Handler | None = None,
                 log_formatter: logging.Formatter | None = None,
                 logger: logging.Logger | None = None,
                 exception_properties_provider: ExceptionPropertiesProvider | None = None):

        if not taskhub:
            raise ValueError("The taskhub value cannot be empty.")

        worker_id = f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4()}"
        resolved_interceptors: list[shared.ClientInterceptor] = (
            list(interceptors) if interceptors is not None else []
        )
        resolved_interceptors.append(
            DTSDefaultClientInterceptorImpl(
                token_credential, taskhub, worker_id=worker_id, resource_id=resource_id)
        )

        # We pass in None for the metadata so we don't construct an additional interceptor in the parent class
        # Since the parent class doesn't use anything metadata for anything else, we can set it as None
        super().__init__(
            host_address=host_address,
            channel=channel,
            secure_channel=secure_channel,
            metadata=None,
            log_handler=log_handler,
            log_formatter=log_formatter,
            logger=logger,
            interceptors=resolved_interceptors,
            channel_options=channel_options,
            resiliency_options=resiliency_options,
            concurrency_options=concurrency_options,
            # DTS natively supports long timers so chunking is unnecessary
            maximum_timer_interval=None,
            payload_store=payload_store,
            data_converter=data_converter,
            exception_properties_provider=exception_properties_provider,
        )
