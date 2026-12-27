"""validate_stream: turn any supported socket (or raw-frame async iterable) into typed models."""

from __future__ import annotations

import functools
import inspect
from collections.abc import AsyncGenerator, AsyncIterable, AsyncIterator
from typing import Any, Protocol, TypeVar, overload

from .contract import DEFAULT_MAX_FRAME_BYTES, FrameType, WebSocketContract, validated_frame
from .errors import WebSocketContractError
from .policy import (
    ErrorFormatter,
    ErrorPolicy,
    Frame,
    OnInvalid,
    apply_policy,
    default_error_formatter,
)

T = TypeVar("T")


class Transport(Protocol):
    can_reply: bool
    closed_errors: tuple[type[BaseException], ...]
    """What ``send``/``close`` raise once the peer is gone."""

    async def receive(self) -> Frame | None:
        """Next text/binary frame, or None once the connection is closed."""
        ...

    async def send(self, frame: Frame) -> None: ...

    async def close(self, code: int, reason: str) -> None: ...


class IterableTransport:
    """Any async iterable of raw frames (pub/sub channel, queue reader...). Cannot reply."""

    can_reply = False
    closed_errors: tuple[type[BaseException], ...] = ()

    def __init__(self, source: AsyncIterable[Frame]) -> None:
        self.it = source.__aiter__()

    async def receive(self) -> Frame | None:
        try:
            return await anext(self.it)
        except StopAsyncIteration:
            return None

    async def send(self, frame: Frame) -> None:
        raise RuntimeError("An async iterable source cannot send frames")

    async def close(self, code: int, reason: str) -> None:
        raise RuntimeError("An async iterable source cannot be closed")


def resolve_transport(source: Any) -> Transport:
    """Pick a transport by duck typing, so no framework is a hard dependency."""
    if hasattr(source, "scope") and hasattr(source, "send_text"):
        from .adapters.starlette import StarletteTransport

        return StarletteTransport(source)
    if hasattr(source, "send_str"):
        from .adapters.aiohttp import AiohttpTransport

        return AiohttpTransport(source)
    # Sync objects (websockets.sync, multiprocessing.Connection) also have a recv().
    if inspect.iscoroutinefunction(getattr(source, "recv", None)):
        from .adapters.websockets import WebsocketsTransport

        return WebsocketsTransport(source)
    if hasattr(source, "__aiter__"):
        return IterableTransport(source)
    raise TypeError(f"Unsupported WebSocket source: {type(source).__name__}")


@overload
def validate_stream(
    source: Any,
    schema: type[T],
    *,
    on_error: ErrorPolicy | str = ...,
    on_invalid: OnInvalid | None = ...,
    error_formatter: ErrorFormatter = ...,
    max_invalid_frames: int | None = ...,
    frame_type: FrameType | None = ...,
    max_frame_bytes: int | None = ...,
) -> AsyncGenerator[T, None]: ...


@overload
def validate_stream(
    source: Any,
    *,
    contract: WebSocketContract[T],
    on_error: ErrorPolicy | str = ...,
    on_invalid: OnInvalid | None = ...,
    error_formatter: ErrorFormatter = ...,
    max_invalid_frames: int | None = ...,
) -> AsyncGenerator[T, None]: ...


@overload
def validate_stream(
    source: Any,
    schema: Any = ...,
    *,
    contract: WebSocketContract[Any] | None = ...,
    on_error: ErrorPolicy | str = ...,
    on_invalid: OnInvalid | None = ...,
    error_formatter: ErrorFormatter = ...,
    max_invalid_frames: int | None = ...,
    frame_type: FrameType | None = ...,
    max_frame_bytes: int | None = ...,
) -> AsyncGenerator[Any, None]: ...


def validate_stream(
    source: Any,
    schema: Any = None,
    *,
    contract: WebSocketContract[Any] | None = None,
    on_error: ErrorPolicy | str = ErrorPolicy.ERROR_ENVELOPE,
    on_invalid: OnInvalid | None = None,
    error_formatter: ErrorFormatter = default_error_formatter,
    max_invalid_frames: int | None = None,
    frame_type: FrameType | None = None,
    max_frame_bytes: int | None = None,
) -> AsyncGenerator[Any, None]:
    """Yield validated models from ``source`` until it closes.

    ``source`` may be a Starlette/FastAPI ``WebSocket`` (already accepted), a ``websockets``
    connection, an aiohttp ``WebSocketResponse``/``ClientWebSocketResponse``, or any async
    iterable of ``str``/``bytes`` frames. Pass either ``schema`` (with optional ``frame_type``
    and ``max_frame_bytes``) or a prebuilt ``contract``.

    Invalid frames are never yielded: ``on_error`` decides what happens to them. For each one,
    ``on_invalid(err, frame)`` is awaited. ``error_formatter(err)`` returns the envelope as a dict.

    More than ``max_invalid_frames`` invalid frames close the connection with code 1008,
    whatever the policy. If ``source`` is an async generator, it is closed with the stream.
    """
    if contract is None:
        if schema is None:
            raise TypeError("validate_stream() needs a schema or a contract")
        contract = _contract_for(
            schema,
            frame_type if frame_type is not None else "any",
            max_frame_bytes if max_frame_bytes is not None else DEFAULT_MAX_FRAME_BYTES,
        )
    elif not (schema is None and frame_type is None and max_frame_bytes is None):
        raise TypeError("Set schema, frame_type and max_frame_bytes on the contract, not both")
    return _ValidatedStream(
        resolve_transport(source),
        contract,
        ErrorPolicy(on_error),
        on_invalid,
        error_formatter,
        max_invalid_frames,
    )


class _ValidatedStream(AsyncGenerator[Any, None]):
    """What ``validate_stream`` returns.

    Not an actual async generator: a timeout around ``anext()`` would end one for good.
    """

    def __init__(
        self,
        transport: Transport,
        contract: WebSocketContract[Any],
        policy: ErrorPolicy,
        on_invalid: OnInvalid | None,
        error_formatter: ErrorFormatter,
        max_invalid_frames: int | None,
    ) -> None:
        self.transport = transport
        self.contract = contract
        self.policy = policy
        self.on_invalid = on_invalid
        self.error_formatter = error_formatter
        self.max_invalid_frames = max_invalid_frames
        self.invalid_frames = 0
        self.done = False

    async def asend(self, value: None) -> Any:
        try:
            while not self.done:
                frame = await self.transport.receive()
                if frame is None:
                    break
                try:
                    return self.contract.validate_incoming(frame)
                except WebSocketContractError as err:
                    await self._reject(err, frame)
        except Exception:
            await self.aclose()
            raise
        await self.aclose()
        raise StopAsyncIteration

    async def _reject(self, err: WebSocketContractError, frame: Frame) -> None:
        self.invalid_frames += 1
        over_limit = (
            self.max_invalid_frames is not None and self.invalid_frames > self.max_invalid_frames
        )
        # Set before awaiting, so that a timeout in here can't keep the stream going.
        self.done = over_limit or self.policy is ErrorPolicy.CLOSE
        replies = self.transport.can_reply
        await apply_policy(
            err,
            frame,
            self.policy,
            over_limit=over_limit,
            on_invalid=self.on_invalid,
            error_formatter=self.error_formatter,
            send_text=self._send_text if replies else None,
            close=self.transport.close if replies else None,
            closed_errors=self.transport.closed_errors,
        )

    async def _send_text(self, text: str) -> None:
        await self.transport.send(self.contract.to_frame(text))

    async def athrow(self, typ: Any, val: Any = None, tb: Any = None) -> Any:
        await self.aclose()
        raise typ if val is None else val

    async def aclose(self) -> None:
        self.done = True
        if isinstance(self.transport, IterableTransport):
            await close_generator(self.transport.it)


async def close_generator(it: AsyncIterator[Any]) -> None:
    """Run an async generator's cleanup now, not at garbage collection. No-op for others."""
    if isinstance(it, AsyncGenerator):
        await it.aclose()


async def send_model(source: Any, contract: WebSocketContract[Any], obj: Any) -> None:
    """Validate ``obj`` against the contract's outgoing schema and send it.

    Sent as a text frame, or a binary one if the contract's ``frame_type`` is ``"binary"``.
    Raises OutgoingValidationError (nothing is sent) if ``obj`` does not match.
    """
    frame = contract.to_frame(contract.validate_outgoing(obj))
    token = validated_frame.set((contract, frame))
    try:
        await resolve_transport(source).send(frame)
    finally:
        validated_frame.reset(token)


def _contract_for(
    schema: Any, frame_type: FrameType, max_frame_bytes: int
) -> WebSocketContract[Any]:
    # Reuse compiled validators across connections that pass the same schema.
    try:
        # A | B == B | A, but member order affects validation: the repr tells them apart.
        return _cached_contract(schema, repr(schema), frame_type, max_frame_bytes)
    except TypeError:  # unhashable schema
        return WebSocketContract(schema, frame_type=frame_type, max_frame_bytes=max_frame_bytes)


@functools.lru_cache(maxsize=128)
def _cached_contract(
    schema: Any, _schema_repr: str, frame_type: FrameType, max_frame_bytes: int
) -> WebSocketContract[Any]:
    return WebSocketContract(schema, frame_type=frame_type, max_frame_bytes=max_frame_bytes)
