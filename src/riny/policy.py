"""Failure policies and error-frame formatting."""

from __future__ import annotations

import enum
import json
import logging
from collections.abc import Awaitable, Callable
from typing import Any

from .errors import WebSocketContractError

logger = logging.getLogger("riny")

Frame = str | bytes
OnInvalid = Callable[[WebSocketContractError, Frame], Awaitable[None]]
ErrorFormatter = Callable[[WebSocketContractError], dict[str, Any]]

MAX_CLOSE_REASON_BYTES = 123  # RFC 6455 §5.5: control frame payload ≤ 125, minus 2-byte code

# Bounds on the default envelope: error details contain client-chosen keys and values, and
# one small frame can produce thousands of errors.
MAX_ENVELOPE_ERRORS = 10
MAX_LOC_PARTS = 16
MAX_LOC_PART_CHARS = 64
MAX_MSG_CHARS = 200


class ErrorPolicy(str, enum.Enum):
    """What to do with an invalid incoming frame."""

    ERROR_ENVELOPE = "error_envelope"  # send a JSON error frame, keep the socket open
    DROP = "drop"  # skip the frame silently (on_invalid hook still fires)
    CLOSE = "close"  # close the socket with the matching RFC 6455 code


def default_error_formatter(err: WebSocketContractError) -> dict[str, Any]:
    """The default error envelope. Caps the number and length of the error details."""
    envelope: dict[str, Any] = {
        "type": "error",
        "code": err.code,
        "message": err.message,
        "errors": [_bounded(e) for e in err.errors[:MAX_ENVELOPE_ERRORS]],
    }
    if len(err.errors) > MAX_ENVELOPE_ERRORS:
        envelope["truncated"] = True
    return envelope


def _bounded(error: dict[str, Any]) -> dict[str, Any]:
    loc = [
        part[:MAX_LOC_PART_CHARS] if isinstance(part, str) else part
        for part in error["loc"][:MAX_LOC_PARTS]
    ]
    return {"loc": loc, "msg": error["msg"][:MAX_MSG_CHARS], "type": error["type"]}


def close_reason(err: WebSocketContractError) -> str:
    encoded = err.message.encode()[:MAX_CLOSE_REASON_BYTES]
    return encoded.decode(errors="ignore")  # don't split a multi-byte character


async def apply_policy(
    err: WebSocketContractError,
    frame: Frame,
    policy: ErrorPolicy,
    *,
    over_limit: bool,
    on_invalid: OnInvalid | None,
    error_formatter: ErrorFormatter,
    send_text: Callable[[str], Awaitable[None]] | None,
    close: Callable[[int, str], Awaitable[None]] | None,
    closed_errors: tuple[type[BaseException], ...],
) -> None:
    """Handle one invalid frame.

    ``over_limit`` means the connection used up its ``max_invalid_frames``: it is closed
    whatever the policy. If the transport cannot reply (``send_text``/``close`` is None),
    ERROR_ENVELOPE degrades to DROP and CLOSE does nothing.
    ``closed_errors`` are what the transport raises when the peer is already gone.
    """
    try:
        if on_invalid is not None:
            await on_invalid(err, frame)
    except Exception:  # an observer must not disable the policy or kill the stream
        logger.exception("on_invalid hook failed")
    finally:  # also when a timeout cancels a slow hook
        try:
            if policy is ErrorPolicy.CLOSE:
                if close is not None:
                    await close(err.close_code, close_reason(err))
            elif over_limit:
                if close is not None:
                    await close(1008, "Too many invalid frames")
            elif policy is ErrorPolicy.ERROR_ENVELOPE and send_text is not None:
                await send_text(json.dumps(error_formatter(err)))
        except closed_errors:
            pass  # nobody left to tell; receive() reports the disconnect
