# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

import functools
from typing import Any, TypeVar, cast

TOperation = TypeVar("TOperation")


def is_method_definition(attribute: Any) -> bool:
    """Return whether a raw class attribute is a method, without binding it."""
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


class EntityOperationMethod:
    """A method declaration that is explicitly exposed as an entity operation.

    The opt-in is this object's type rather than an attribute of the function.
    The function can be shared with other classes, and ``functools.wraps``
    copies function attributes to unrelated wrappers.
    """

    def __init__(self, method: Any) -> None:
        self._method = method
        # Merging the method's __dict__ could overwrite _method.
        functools.update_wrapper(cast(Any, self), method, updated=())

    def __getattr__(self, name: str) -> Any:
        # Supports helpers used in the class body, such as
        # singledispatchmethod.register.
        if name.startswith("_"):
            raise AttributeError(f"{type(self).__name__!r} object has no attribute {name!r}")
        return getattr(self._method, name)

    @property
    def __isabstractmethod__(self) -> bool:
        return getattr(self._method, "__isabstractmethod__", False)

    def __set_name__(self, owner: type, name: str) -> None:
        set_name = getattr(self._method, "__set_name__", None)
        if set_name is not None:
            set_name(owner, name)

    def __get__(self, instance: Any, owner: type | None = None) -> Any:
        return self._method.__get__(instance, owner)

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        return self._method(*args, **kwargs)


def entity_operation(fn: TOperation) -> TOperation:
    """Explicitly expose a ``DurableEntity`` method as an entity operation.

    Public methods that a subclass adds are operations without this decorator.
    It is only needed for methods that are otherwise not callable as operations:
    those whose name starts with an underscore, and overrides of methods defined
    by ``DurableEntity`` itself, such as ``get_state``. ``delete`` is always an
    operation.

    The decorator applies to the decorated definition only. An override in a
    further subclass must be decorated again to remain an operation. When
    combined with other decorators, including ``staticmethod`` and
    ``classmethod``, this must be the outermost one.

    Parameters
    ----------
    fn : TOperation
        The method to expose.

    Returns
    -------
    TOperation
        The method, marked as an entity operation.

    Raises
    ------
    TypeError
        If the decorated object is not a method.
    """
    if not is_method_definition(fn):
        raise TypeError("entity_operation can only be applied to methods")
    return cast(TOperation, EntityOperationMethod(fn))
