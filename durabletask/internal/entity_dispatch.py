# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Rules for which class-based entity methods may be invoked as operations."""

from typing import Any

from durabletask.entities.durable_entity import DurableEntity
from durabletask.entities.entity_instance_id import EntityInstanceId
from durabletask.entities.entity_operation import EntityOperationMethod, is_method_definition

_RESERVED_NAMES = frozenset(
    name for cls in DurableEntity.__mro__ for name in vars(cls)
) - {"delete"}


def _get_class_attribute(entity: type[DurableEntity], name: str) -> Any:
    # Read the class dictionaries directly: normal attribute access would run
    # descriptors and would also find attributes of the metaclass, such as mro.
    for cls in entity.__mro__:
        if name in vars(cls):
            return vars(cls)[name]
    return None


def ensure_operation_allowed(
        entity: Any,
        entity_id: EntityInstanceId,
        operation: str,
) -> None:
    """Raise ``AttributeError`` if ``operation`` is not an operation of ``entity``.

    Function-based entities handle every operation name themselves, so they are
    not restricted. The lookup is on the class so that rejecting a name never
    constructs the entity or runs a property getter.

    This decides which names callers may use, not which object runs: an entity
    may still wrap or replace one of its operations on the instance.
    """
    if not (isinstance(entity, type) and issubclass(entity, DurableEntity)):
        return
    attribute = _get_class_attribute(entity, operation)
    restricted = operation.startswith("_") or operation in _RESERVED_NAMES
    if restricted:
        if isinstance(attribute, EntityOperationMethod):
            return
        reason = (
            "Names that start with an underscore or are defined by DurableEntity are only "
            "available as operations when the method is decorated with @entity_operation."
        )
    else:
        if is_method_definition(attribute):
            return
        reason = "Only methods defined on the entity class are available as operations."
    raise AttributeError(f"Entity '{entity_id}' does not have operation '{operation}'. {reason}")
