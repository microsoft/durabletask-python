# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Rules for which class-based entity methods may be invoked as operations."""

from typing import Any

from durabletask.entities.durable_entity import DurableEntity
from durabletask.entities.entity_instance_id import EntityInstanceId
from durabletask.entities.entity_operation import ENTITY_OPERATION_ATTRIBUTE

_RESERVED_NAMES = frozenset(
    name for cls in DurableEntity.__mro__ for name in vars(cls)
) - {"delete"}


def ensure_operation_allowed(
        entity: Any,
        entity_id: EntityInstanceId,
        operation: str,
) -> None:
    """Raise ``AttributeError`` if ``operation`` names a non-operation method.

    Function-based entities handle every operation name themselves, so they are
    not restricted. This does not check that the operation exists. The lookup is
    on the class so that rejecting a name never constructs the entity or runs a
    property getter.
    """
    if not (isinstance(entity, type) and issubclass(entity, DurableEntity)):
        return
    if not operation.startswith("_") and operation not in _RESERVED_NAMES:
        return
    if getattr(getattr(entity, operation, None), ENTITY_OPERATION_ATTRIBUTE, False) is True:
        return
    raise AttributeError(
        f"Entity '{entity_id}' does not have operation '{operation}'. Names that start with "
        f"an underscore or are defined by DurableEntity are only available as operations when "
        f"the method is decorated with @entity_operation."
    )
