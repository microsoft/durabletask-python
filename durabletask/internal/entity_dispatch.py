# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Rules for which class-based entity methods may be invoked as operations."""

import functools
from typing import Any

from durabletask.entities.durable_entity import DurableEntity
from durabletask.entities.entity_instance_id import EntityInstanceId
from durabletask.entities.entity_operation import ENTITY_OPERATION_ATTRIBUTE

_RESERVED_NAMES = frozenset(
    name for cls in DurableEntity.__mro__ for name in vars(cls)
) - {"delete"}


def _is_method(entity: type[DurableEntity], name: str) -> bool:
    # Read the class dictionaries directly: normal attribute access would run
    # descriptors and would also find attributes of the metaclass, such as mro.
    for cls in entity.__mro__:
        if name in vars(cls):
            attribute = vars(cls)[name]
            break
    else:
        return False
    if isinstance(attribute, (staticmethod, classmethod, functools.partialmethod,
                              functools.singledispatchmethod)):
        return True
    # Functions and the wrappers that decorators produce bind through __get__.
    # Nested classes and callable objects stored on the class do not.
    return (
        callable(attribute)
        and not isinstance(attribute, type)
        and hasattr(type(attribute), "__get__")
    )


def ensure_operation_allowed(
        entity: Any,
        entity_id: EntityInstanceId,
        operation: str,
) -> None:
    """Raise ``AttributeError`` if ``operation`` is not an operation of ``entity``.

    Function-based entities handle every operation name themselves, so they are
    not restricted. The lookup is on the class so that rejecting a name never
    constructs the entity or runs a property getter.
    """
    if not (isinstance(entity, type) and issubclass(entity, DurableEntity)):
        return
    restricted = operation.startswith("_") or operation in _RESERVED_NAMES
    if not restricted and _is_method(entity, operation):
        return
    if getattr(getattr(entity, operation, None), ENTITY_OPERATION_ATTRIBUTE, False) is True:
        return
    if restricted:
        reason = (
            "Names that start with an underscore or are defined by DurableEntity are only "
            "available as operations when the method is decorated with @entity_operation."
        )
    else:
        reason = "Only methods defined on the entity class are available as operations."
    raise AttributeError(f"Entity '{entity_id}' does not have operation '{operation}'. {reason}")
