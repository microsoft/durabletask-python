# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

import inspect
import logging
import warnings
from collections.abc import Sequence
from functools import partial
from typing import Any, TypeAlias, cast

import grpc
import grpc.aio

# Backwards-compatibility shims. The JSON codec moved into
# ``durabletask.serialization`` and its functions are now private; the supported
# surface is the pluggable ``DataConverter`` (and the default
# ``JsonDataConverter``). These thin wrappers keep older imports from
# ``durabletask.internal.shared`` working while steering callers to the new API.
# They deliberately reach into the now-private serialization mechanism.
from durabletask import serialization as _serialization
from durabletask.grpc_options import GrpcChannelOptions

# Legacy marker constant, re-exported for backwards compatibility.
AUTO_SERIALIZED = _serialization._AUTO_SERIALIZED  # pyright: ignore[reportPrivateUsage]

_SERIALIZATION_DEPRECATION = (
    "durabletask.internal.shared.{name} is deprecated and will be removed in a "
    "future release. Use a durabletask.serialization.DataConverter (e.g. the "
    "default JsonDataConverter) instead."
)


def to_json(obj: Any) -> str:
    """Deprecated. Use a ``durabletask.serialization.DataConverter`` instead."""
    warnings.warn(
        _SERIALIZATION_DEPRECATION.format(name="to_json"),
        DeprecationWarning,
        stacklevel=2,
    )
    return _serialization._to_json(obj)  # pyright: ignore[reportPrivateUsage]


def from_json(json_str: str | bytes | bytearray, expected_type: type | None = None) -> Any:
    """Deprecated. Use a ``durabletask.serialization.DataConverter`` instead.

    This legacy shim does not thread a ``DataConverter`` into reconstruction, so
    a converter-aware ``from_json(cls, value, converter)`` hook is invoked
    without the converter (its single-argument form). Call
    ``JsonDataConverter().deserialize(...)`` to get the converter-aware path.
    """
    warnings.warn(
        _SERIALIZATION_DEPRECATION.format(name="from_json"),
        DeprecationWarning,
        stacklevel=2,
    )
    return _serialization._from_json(json_str, expected_type)  # pyright: ignore[reportPrivateUsage]


ClientInterceptor: TypeAlias = (
    grpc.UnaryUnaryClientInterceptor
    | grpc.UnaryStreamClientInterceptor
    | grpc.StreamUnaryClientInterceptor
    | grpc.StreamStreamClientInterceptor
)

AsyncClientInterceptor: TypeAlias = (
    grpc.aio.UnaryUnaryClientInterceptor
    | grpc.aio.UnaryStreamClientInterceptor
    | grpc.aio.StreamUnaryClientInterceptor
    | grpc.aio.StreamStreamClientInterceptor
)

SECURE_PROTOCOLS = ["https://", "grpcs://"]
INSECURE_PROTOCOLS = ["http://", "grpc://"]


_MISSING = object()


def _classify_own_code(node: Any) -> tuple[bool | None, Any]:
    """Return ``(kind, delegate)`` for the code that runs when *node* is called.

    ``kind`` is ``True`` (async), ``False`` (synchronous), or ``None`` when the
    node's own code cannot be inspected. ``delegate`` is the callable that
    determines its behavior instead, such as a partial's ``func`` or the
    ``__call__`` resolved on an instance's type.
    """
    if inspect.iscoroutinefunction(node):
        return True, None
    if inspect.ismethod(node):
        return None, node.__func__
    if inspect.isfunction(node):
        # A plain ``def`` runs its own code even when it copies an async
        # function's ``functools.wraps`` metadata, so it is synchronous.
        return False, None
    if isinstance(node, partial):
        return None, node.func
    if inspect.isbuiltin(node) or inspect.ismethodwrapper(node):
        return None, None
    # Python looks up ``__call__`` on the type, ignoring instance attributes.
    call: Any = next(
        (vars(klass)["__call__"] for klass in type(node).__mro__ if "__call__" in vars(klass)),
        None,
    )
    if call is None:
        return None, None
    call_type: type[object] = type(cast(object, call))
    get = getattr(call_type, "__get__", None)
    if get is not None:
        call = get(call, node, type(node))
    return None, call


def is_async_callable(fn: Any) -> bool:
    """Classify an orchestrator callable as async (``True``) or synchronous.

    The code that runs when the callable is invoked decides: coroutine
    functions are async, and any other Python function (including a generator
    function) is synchronous, even when ``functools.wraps`` copied an async
    function's metadata onto it. Partials, bound methods, and callable
    instances are resolved through ``func``, ``__func__``, and the type's
    ``__call__``. Only a callable whose own code cannot be inspected falls back
    to the function named by its ``__wrapped__`` attribute.
    """
    # Only nodes on the active traversal path can form a cycle. Values keep
    # temporary bound methods alive so their IDs are not reused on the path.
    ancestors: dict[int, Any] = {}
    # Each frame holds a node and its pending ``__wrapped__`` fallback.
    frames: list[list[Any]] = []
    node: Any = fn
    while True:
        if node is not None:
            identity = id(node)
            if identity in ancestors:
                raise ValueError("wrapper loop when classifying async callable")
            kind, delegate = _classify_own_code(node)
            if kind is not None:
                return kind
            ancestors[identity] = node
            frames.append([node, getattr(node, "__wrapped__", _MISSING)])
            node = delegate
            continue
        # The current branch is inconclusive: try the nearest pending fallback.
        while frames:
            frame = frames[-1]
            fallback = frame[1]
            if fallback is not _MISSING:
                frame[1] = _MISSING
                node = fallback
                break
            frames.pop()
            del ancestors[id(frame[0])]
        else:
            return False


def _get_legacy_logging_warning_stacklevel() -> int:
    stacklevel = 1
    frame = inspect.currentframe()
    if frame is not None:
        frame = frame.f_back

    while frame is not None:
        module_name = frame.f_globals.get("__name__", "")
        if module_name != "durabletask" and not module_name.startswith("durabletask."):
            break
        stacklevel += 1
        frame = frame.f_back

    return stacklevel


def get_default_host_address() -> str:
    return "localhost:4001"


def get_grpc_channel(
        host_address: str | None,
        secure_channel: bool = False,
        interceptors: Sequence[ClientInterceptor] | None = None,
        channel_options: GrpcChannelOptions | None = None) -> grpc.Channel:

    if host_address is None:
        host_address = get_default_host_address()

    for protocol in SECURE_PROTOCOLS:
        if host_address.lower().startswith(protocol):
            secure_channel = True
            # remove the protocol from the host name
            host_address = host_address[len(protocol):]
            break

    for protocol in INSECURE_PROTOCOLS:
        if host_address.lower().startswith(protocol):
            secure_channel = False
            # remove the protocol from the host name
            host_address = host_address[len(protocol):]
            break

    # Create the base channel
    options = channel_options.to_grpc_options() if channel_options is not None else None
    if secure_channel:
        if options is None:
            channel = grpc.secure_channel(host_address, grpc.ssl_channel_credentials())
        else:
            channel = grpc.secure_channel(
                host_address,
                grpc.ssl_channel_credentials(),
                options=options,
            )
    else:
        if options is None:
            channel = grpc.insecure_channel(host_address)
        else:
            channel = grpc.insecure_channel(host_address, options=options)

    # Apply interceptors ONLY if they exist
    if interceptors:
        channel = grpc.intercept_channel(channel, *interceptors)
    return channel


def get_async_grpc_channel(
        host_address: str | None,
        secure_channel: bool = False,
        interceptors: Sequence[AsyncClientInterceptor] | None = None,
        channel_options: GrpcChannelOptions | None = None) -> grpc.aio.Channel:

    if host_address is None:
        host_address = get_default_host_address()

    for protocol in SECURE_PROTOCOLS:
        if host_address.lower().startswith(protocol):
            secure_channel = True
            host_address = host_address[len(protocol):]
            break

    for protocol in INSECURE_PROTOCOLS:
        if host_address.lower().startswith(protocol):
            secure_channel = False
            host_address = host_address[len(protocol):]
            break

    options = channel_options.to_grpc_options() if channel_options is not None else None

    if secure_channel:
        if options is None:
            channel = grpc.aio.secure_channel(
                host_address,
                grpc.ssl_channel_credentials(),
                interceptors=interceptors,
            )
        else:
            channel = grpc.aio.secure_channel(
                host_address,
                grpc.ssl_channel_credentials(),
                interceptors=interceptors,
                options=options,
            )
    else:
        if options is None:
            channel = grpc.aio.insecure_channel(
                host_address,
                interceptors=interceptors,
            )
        else:
            channel = grpc.aio.insecure_channel(
                host_address,
                interceptors=interceptors,
                options=options,
            )

    return channel


def get_logger(
        name_suffix: str,
        log_handler: logging.Handler | None = None,
        log_formatter: logging.Formatter | None = None,
        logger: logging.Logger | None = None) -> logging.Logger:
    if logger is not None:
        if log_handler is not None or log_formatter is not None:
            raise ValueError(
                "'logger' cannot be combined with 'log_handler' or 'log_formatter'.")
        return logger

    if log_handler is not None or log_formatter is not None:
        warnings.warn(
            "'log_handler' and 'log_formatter' are deprecated and will be removed "
            "in a future major release. Configure and pass a 'logger' instead.",
            DeprecationWarning,
            stacklevel=_get_legacy_logging_warning_stacklevel(),
        )

    logger = logging.Logger(f"durabletask-{name_suffix}")

    # Add a default log handler if none is provided
    if log_handler is None:
        log_handler = logging.StreamHandler()
        log_handler.setLevel(logging.INFO)
    logger.handlers.append(log_handler)

    # Set a default log formatter to our handler if none is provided
    if log_formatter is None:
        log_formatter = logging.Formatter(
            fmt="%(asctime)s.%(msecs)03d %(name)s %(levelname)s: %(message)s",
            datefmt='%Y-%m-%d %H:%M:%S')
    log_handler.setFormatter(log_formatter)
    return logger
