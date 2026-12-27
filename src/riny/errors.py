"""Error hierarchy. Each incoming-frame error knows its envelope code and RFC 6455 close code."""

from __future__ import annotations

from typing import Any, ClassVar


class WebSocketContractError(Exception):
    """Base class for all riny errors.

    ``code`` identifies the error in envelopes; ``close_code`` is the matching RFC 6455 code.
    ``errors`` holds the details of a JSON or schema error, as dicts with ``loc``, ``msg`` and
    ``type``.
    """

    code: ClassVar[str] = "contract_error"
    close_code: ClassVar[int] = 1008  # Policy Violation

    def __init__(self, message: str, errors: list[dict[str, Any]] | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.errors: list[dict[str, Any]] = errors or []


class InvalidJSONError(WebSocketContractError):
    """The frame is not well-formed JSON."""

    code = "invalid_json"
    close_code = 1007  # Invalid Frame Payload Data


class SchemaValidationError(WebSocketContractError):
    """The frame is valid JSON but does not match the schema."""

    code = "validation_error"
    close_code = 1008  # Policy Violation


class UnsupportedFrameError(WebSocketContractError):
    """A text frame arrived where binary was required, or vice versa."""

    code = "unsupported_frame"
    close_code = 1003  # Unsupported Data


class FrameTooLargeError(WebSocketContractError):
    """The frame exceeds the contract's ``max_frame_bytes``."""

    code = "frame_too_large"
    close_code = 1009  # Message Too Big


class OutgoingValidationError(WebSocketContractError):
    """A server-side outgoing message does not match the schema. Raised, never sent."""

    code = "outgoing_validation_error"
    close_code = 1011  # Internal Error: the server's fault, not the client's
