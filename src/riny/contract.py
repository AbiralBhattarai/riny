"""WebSocketContract: pre-compiled incoming/outgoing validators for one socket protocol."""

from __future__ import annotations

from contextvars import ContextVar
from typing import Any, Generic, Literal, TypeVar, overload

from .backends import Backend, select_backend
from .errors import (
    FrameTooLargeError,
    OutgoingValidationError,
    SchemaValidationError,
    UnsupportedFrameError,
    WebSocketContractError,
)
from .policy import Frame

FrameType = Literal["any", "text", "binary"]
DEFAULT_MAX_FRAME_BYTES = 1_048_576

T = TypeVar("T")

# The frame send_model() is sending and the contract it already matched. Lets RinyMiddleware skip
# its own check, which reads the frame back and so refuses e.g. a ``serialization_alias``.
validated_frame: ContextVar[tuple[WebSocketContract[Any], Frame] | None] = ContextVar(
    "riny.validated_frame", default=None
)


class WebSocketContract(Generic[T]):
    """Compile once, share across connections.

    ``incoming`` / ``outgoing`` may be a Pydantic model, any type ``TypeAdapter`` accepts
    (e.g. an ``Annotated[Union[...], Field(discriminator="type")]``), or a ``msgspec.Struct``.

    ``frame_type`` limits incoming frames to ``"text"`` or ``"binary"``; with ``"binary"``, riny
    sends binary frames too. Frames over ``max_frame_bytes`` are rejected without being parsed.

    Generic over the incoming type. It is inferred for a plain class; for a union, annotate
    it: ``contract: WebSocketContract[RoomEvent] = WebSocketContract(RoomEvent)``.
    """

    @overload
    def __init__(
        self,
        incoming: type[T],
        outgoing: Any = None,
        *,
        frame_type: FrameType = "any",
        max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES,
    ) -> None: ...

    @overload
    def __init__(
        self,
        incoming: Any,
        outgoing: Any = None,
        *,
        frame_type: FrameType = "any",
        max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES,
    ) -> None: ...

    def __init__(
        self,
        incoming: Any,
        outgoing: Any = None,
        *,
        frame_type: FrameType = "any",
        max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES,
    ) -> None:
        if not isinstance(max_frame_bytes, int):
            raise TypeError(f"max_frame_bytes must be an int, got {max_frame_bytes!r}")
        self.incoming: Backend = select_backend(incoming)
        self.outgoing: Backend | None = select_backend(outgoing) if outgoing is not None else None
        self.frame_type = frame_type
        self.max_frame_bytes = max_frame_bytes

    def validate_incoming(self, frame: Frame) -> T:
        """Validate a raw JSON frame; return the model or raise a WebSocketContractError."""
        if isinstance(frame, (bytearray, memoryview)):
            frame = bytes(frame)
        if self.frame_type == "text" and not isinstance(frame, str):
            raise UnsupportedFrameError("Expected a text frame, got binary")
        if self.frame_type == "binary" and not isinstance(frame, bytes):
            raise UnsupportedFrameError("Expected a binary frame, got text")
        if _byte_length(frame, self.max_frame_bytes) > self.max_frame_bytes:
            raise FrameTooLargeError(f"Frame exceeds {self.max_frame_bytes} bytes")
        model: T = self.incoming.decode(frame)
        return model

    def validate_outgoing(self, obj: Any) -> str:
        """Validate a model or plain object against the outgoing schema; return JSON text.

        Raises OutgoingValidationError if it does not match.
        """
        if self.outgoing is None:
            raise RuntimeError("This contract has no outgoing schema")
        try:
            return self.outgoing.encode(self.outgoing.validate_python(obj)).decode()
        except SchemaValidationError as e:
            raise OutgoingValidationError(e.message, e.errors) from e

    def check_outgoing_frame(self, frame: Frame) -> None:
        """Check an already-serialized outgoing JSON frame against the outgoing schema.

        Raises OutgoingValidationError if it does not match.
        """
        if self.outgoing is None:
            raise RuntimeError("This contract has no outgoing schema")
        try:
            self.outgoing.decode(frame)
        except WebSocketContractError as e:
            raise OutgoingValidationError(e.message, e.errors) from e

    def to_frame(self, text: str) -> Frame:
        """``text`` as the frame type this contract's peer accepts."""
        return text.encode() if self.frame_type == "binary" else text


def _byte_length(frame: Frame, limit: int) -> int:
    if isinstance(frame, bytes):
        return len(frame)
    if len(frame) * 4 <= limit:  # UTF-8 is at most 4 bytes/char: skip encoding small frames
        return len(frame)
    return len(frame.encode())
