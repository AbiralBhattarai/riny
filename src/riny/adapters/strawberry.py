"""Strawberry GraphQL integration: validate what subscriptions yield.

Strawberry's graphql-ws handler owns the socket's receive loop, so resolvers must not read
raw frames from it. Validate the outgoing values instead, and use ``validate_stream`` on
external raw-frame sources (pub/sub channels) the resolver consumes.
"""

from __future__ import annotations

import functools
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any, Literal, TypeVar

from ..backends import select_backend
from ..errors import OutgoingValidationError, SchemaValidationError
from ..policy import logger
from ..stream import close_generator

F = TypeVar("F", bound=Callable[..., AsyncIterator[Any]])
OnInvalidYield = Callable[[OutgoingValidationError, Any], Awaitable[None]]


def validated_subscription(
    schema: Any,
    *,
    on_error: Literal["raise", "drop"] = "raise",
    on_invalid: OnInvalidYield | None = None,
) -> Callable[[F], F]:
    """Validate every value an async-generator resolver yields; yield the validated value.

    Strawberry objects, and lists of them, are validated by their attributes and yielded
    unchanged, so GraphQL still sees the type the resolver declares. If ``schema`` is a
    discriminated union, that type needs the tag field too.

    Place it *below* ``@strawberry.subscription``. ``on_error="raise"`` raises
    OutgoingValidationError (ending the subscription); ``"drop"`` skips the value. Either way,
    ``on_invalid(err, value)`` is awaited first.
    """
    if on_error not in ("raise", "drop"):
        raise ValueError(f'on_error must be "raise" or "drop", got {on_error!r}')
    backend = select_backend(schema)

    def decorator(fn: F) -> F:
        @functools.wraps(fn)
        async def wrapper(*args: Any, **kwargs: Any) -> AsyncIterator[Any]:
            source = fn(*args, **kwargs)
            try:
                async for item in source:
                    is_strawberry = _is_strawberry(item)
                    try:
                        validated = backend.validate_python(item, from_attributes=is_strawberry)
                    except SchemaValidationError as e:
                        err = OutgoingValidationError(e.message, e.errors)
                        if on_invalid is not None:
                            try:
                                await on_invalid(err, item)
                            except Exception:
                                logger.exception("on_invalid hook failed")
                        if on_error == "raise":
                            raise err from e
                        continue
                    yield item if is_strawberry else validated
            finally:
                await close_generator(source)

        return wrapper  # type: ignore[return-value]

    return decorator


def _is_strawberry(item: Any) -> bool:
    if isinstance(item, (list, tuple)):
        return any(map(_is_strawberry, item))
    return hasattr(type(item), "__strawberry_definition__")
