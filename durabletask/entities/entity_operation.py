# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

from typing import Any, TypeVar

TOperation = TypeVar("TOperation")

ENTITY_OPERATION_ATTRIBUTE = "__durable_entity_operation__"


def entity_operation(fn: TOperation) -> TOperation:
    """Explicitly expose a ``DurableEntity`` method as an entity operation.

    Public methods that a subclass adds are operations without this decorator.
    It is only needed for methods that are otherwise not callable as operations:
    those whose name starts with an underscore, and overrides of methods defined
    by ``DurableEntity`` itself, such as ``get_state``. ``delete`` is always an
    operation.

    The decorator applies to the decorated definition only. An override in a
    further subclass must be decorated again to remain an operation.

    Parameters
    ----------
    fn : TOperation
        The method to expose.

    Returns
    -------
    TOperation
        The same method, marked as an entity operation.

    Raises
    ------
    TypeError
        If the decorated object is not a method.
    """
    # staticmethod and classmethod objects are unwrapped by attribute access, so
    # the marker has to be on the underlying function.
    target: Any = getattr(fn, "__func__", fn)
    if not callable(target):
        raise TypeError("entity_operation can only be applied to methods")
    setattr(target, ENTITY_OPERATION_ATTRIBUTE, True)
    return fn
