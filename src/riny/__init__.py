"""riny: lightweight, framework-agnostic schema validation for async WebSockets."""

from .adapters.starlette import RinyMiddleware, receive_model, stream_dependency
from .adapters.strawberry import validated_subscription
from .contract import WebSocketContract
from .errors import (
    FrameTooLargeError,
    InvalidJSONError,
    OutgoingValidationError,
    SchemaValidationError,
    UnsupportedFrameError,
    WebSocketContractError,
)
from .policy import ErrorPolicy, default_error_formatter
from .stream import send_model, validate_stream

__version__ = "0.1.0"

__all__ = [
    "ErrorPolicy",
    "FrameTooLargeError",
    "InvalidJSONError",
    "OutgoingValidationError",
    "RinyMiddleware",
    "SchemaValidationError",
    "UnsupportedFrameError",
    "WebSocketContract",
    "WebSocketContractError",
    "default_error_formatter",
    "receive_model",
    "send_model",
    "stream_dependency",
    "validate_stream",
    "validated_subscription",
]
