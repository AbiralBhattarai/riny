"""Starlette / FastAPI integration: a pure-ASGI gatekeeper middleware and helpers.

No Starlette import at module load: the middleware speaks raw ASGI.
"""

from __future__ import annotations

import re
from collections.abc import AsyncIterator, Awaitable, Callable, MutableMapping
from typing import Any, TypeVar, overload

from ..contract import WebSocketContract, validated_frame
from ..errors import WebSocketContractError
from ..policy import (
    ErrorFormatter,
    ErrorPolicy,
    Frame,
    OnInvalid,
    apply_policy,
    default_error_formatter,
)

Message = MutableMapping[str, Any]
Receive = Callable[[], Awaitable[Message]]
Send = Callable[[Message], Awaitable[None]]
ASGIApp = Callable[[MutableMapping[str, Any], Receive, Send], Awaitable[None]]

MODEL_KEY = "riny.model"

T = TypeVar("T")


class StarletteTransport:
    can_reply = True

    def __init__(self, ws: Any) -> None:
        from starlette.websockets import WebSocketDisconnect

        self.ws = ws
        self.closed_errors: tuple[type[BaseException], ...] = (WebSocketDisconnect, OSError)

    async def receive(self) -> Frame | None:
        message = await self.ws.receive()
        if message["type"] == "websocket.disconnect":
            return None
        if message["type"] != "websocket.receive":
            raise RuntimeError("validate_stream() needs an accepted WebSocket: call accept() first")
        return _frame_of(message)

    async def send(self, frame: Frame) -> None:
        self._check_open()
        if isinstance(frame, str):
            await self.ws.send_text(frame)
        else:
            await self.ws.send_bytes(frame)

    async def close(self, code: int, reason: str) -> None:
        self._check_open()
        await self.ws.close(code, reason)

    def _check_open(self) -> None:
        # Starlette raises a bare RuntimeError for any send after a close or a failed send.
        from starlette.websockets import WebSocketDisconnect, WebSocketState

        if self.ws.application_state is WebSocketState.DISCONNECTED:
            raise WebSocketDisconnect(1006)


class RinyMiddleware:
    """Validate frames on matching WebSocket paths before the endpoint sees them.

    Valid frames reach the endpoint unchanged, plus the parsed model under
    ``message["riny.model"]`` (read it with :func:`receive_model`). Invalid frames are
    handled by ``on_error`` and never reach the endpoint. More than ``max_invalid_frames``
    of them close the connection with code 1008, whatever the policy. ``on_invalid`` and
    ``error_formatter`` work as in ``validate_stream``.

    ``routes`` maps paths to schemas or contracts. Like Starlette's own routes, paths are
    relative to where the app is mounted and may be templates (``"/ws/{room}"``). Sockets on
    paths that match no route pass through **unvalidated**.

    If a route's ``WebSocketContract`` has an ``outgoing`` schema, every frame the endpoint
    sends is checked too, except those ``send_model`` already checked against the same
    contract; a mismatch raises OutgoingValidationError in the endpoint and the frame is not sent.

    Once the middleware has closed a socket, the endpoint's next receive reports the
    disconnect, its ``close()`` is a no-op, and its sends raise OSError as the ASGI spec
    requires (recent Starlette versions turn that into ``WebSocketDisconnect``).
    """

    def __init__(
        self,
        app: ASGIApp,
        routes: dict[str, Any],
        *,
        on_error: ErrorPolicy | str = ErrorPolicy.ERROR_ENVELOPE,
        on_invalid: OnInvalid | None = None,
        error_formatter: ErrorFormatter = default_error_formatter,
        max_invalid_frames: int | None = None,
    ) -> None:
        self.app = app
        self.contracts: dict[str, WebSocketContract[Any]] = {}
        self.templates: list[tuple[re.Pattern[str], WebSocketContract[Any]]] = []
        for path, c in routes.items():
            if not path.startswith("/"):
                raise ValueError(f"Route paths must start with '/': {path!r}")
            contract = c if isinstance(c, WebSocketContract) else WebSocketContract(c)
            if "{" in path:
                from starlette.routing import compile_path

                self.templates.append((compile_path(path)[0], contract))
            else:
                self.contracts[path] = contract
        self.on_error = ErrorPolicy(on_error)
        self.on_invalid = on_invalid
        self.error_formatter = error_formatter
        self.max_invalid_frames = max_invalid_frames

    def _contract_at(self, path: str) -> WebSocketContract[Any] | None:
        path = path.removesuffix("\n")  # Starlette before 1.11.1 routes "/ws\n" to "/ws"
        if path in self.contracts:
            return self.contracts[path]
        return next((c for pattern, c in self.templates if pattern.match(path)), None)

    async def __call__(self, scope: MutableMapping[str, Any], receive: Receive, send: Send) -> None:
        contract = self._contract_at(_route_path(scope)) if scope["type"] == "websocket" else None
        if contract is None:
            await self.app(scope, receive, send)
            return

        closed_code: int | None = None  # set once we close the socket
        endpoint_closed = False
        invalid_frames = 0

        async def send_text(text: str) -> None:
            if endpoint_closed:
                return
            frame = contract.to_frame(text)
            key = "text" if isinstance(frame, str) else "bytes"
            await send({"type": "websocket.send", key: frame})

        async def close(code: int, reason: str) -> None:
            nonlocal closed_code
            if endpoint_closed:
                return
            closed_code = code
            await send({"type": "websocket.close", "code": code, "reason": reason})

        async def guarded_receive() -> Message:
            nonlocal invalid_frames
            while True:
                if closed_code is not None:
                    return {"type": "websocket.disconnect", "code": closed_code}
                message = await receive()
                if message["type"] != "websocket.receive":
                    return message
                frame = _frame_of(message)
                try:
                    model = contract.validate_incoming(frame)
                except WebSocketContractError as err:
                    invalid_frames += 1
                    await apply_policy(
                        err,
                        frame,
                        self.on_error,
                        over_limit=(
                            self.max_invalid_frames is not None
                            and invalid_frames > self.max_invalid_frames
                        ),
                        on_invalid=self.on_invalid,
                        error_formatter=self.error_formatter,
                        send_text=send_text,
                        close=close,
                        closed_errors=(OSError,),
                    )
                    continue  # if we closed, the next iteration reports the disconnect
                return {**message, MODEL_KEY: model}

        async def guarded_send(message: Message) -> None:
            # Only the endpoint's messages come through here; our own envelopes/closes use `send`.
            nonlocal endpoint_closed
            if closed_code is not None:
                if message["type"] == "websocket.close":
                    return
                raise OSError(f"RinyMiddleware closed this WebSocket with code {closed_code}")
            if message["type"] == "websocket.close":
                endpoint_closed = True
            if contract.outgoing is not None and message["type"] == "websocket.send":
                frame = _frame_of(message)
                checked_by, checked = validated_frame.get() or (None, None)
                if checked_by is not contract or checked is not frame:
                    contract.check_outgoing_frame(frame)
            await send(message)

        await self.app(scope, guarded_receive, guarded_send)


async def receive_model(websocket: Any) -> Any:
    """Receive the next frame's validated model. Requires :class:`RinyMiddleware` on the route.

    Raises ``starlette.websockets.WebSocketDisconnect`` when the client disconnects.
    """
    from starlette.websockets import WebSocketDisconnect

    message = await websocket.receive()
    if message["type"] == "websocket.disconnect":
        raise WebSocketDisconnect(message.get("code", 1000), message.get("reason"))
    if MODEL_KEY not in message:
        raise RuntimeError(
            "receive_model() found no validated model: add RinyMiddleware for this path, "
            "or use validate_stream() instead"
        )
    return message[MODEL_KEY]


@overload
def stream_dependency(schema: type[T], **kwargs: Any) -> Callable[..., AsyncIterator[T]]: ...


@overload
def stream_dependency(schema: Any = ..., **kwargs: Any) -> Callable[..., AsyncIterator[Any]]: ...


def stream_dependency(schema: Any = None, **kwargs: Any) -> Callable[..., AsyncIterator[Any]]:
    """FastAPI dependency yielding a ``validate_stream`` iterator bound to the endpoint's socket.

    Takes the same arguments as ``validate_stream``, except ``source``.

    Accept the socket before iterating::

        @app.websocket("/ws")
        async def ws(websocket: WebSocket, events=Depends(stream_dependency(RoomEvent))):
            await websocket.accept()
            async for event in events: ...
    """
    from starlette.websockets import WebSocket

    from ..stream import validate_stream

    async def no_frames() -> AsyncIterator[Any]:
        return
        yield

    validate_stream(no_frames(), schema, **kwargs)  # fail now, not on the first connection

    def dependency(websocket: WebSocket) -> AsyncIterator[Any]:
        return validate_stream(websocket, schema, **kwargs)

    # Postponed annotations would leave "WebSocket" as an unresolvable string for FastAPI.
    dependency.__annotations__["websocket"] = WebSocket
    return dependency


def _route_path(scope: MutableMapping[str, Any]) -> str:
    """The path relative to where the app is mounted, as Starlette's router computes it."""
    if "route_path" in scope:  # Starlette 0.33 and 0.34
        return str(scope["route_path"])
    path: str = scope["path"]
    root = scope.get("root_path", "")
    if root and (path == root or path.startswith(root + "/")):
        return path[len(root) :]
    return path


def _frame_of(message: Message) -> Frame:
    text = message.get("text")
    if text is not None:
        return str(text)
    return bytes(message.get("bytes") or b"")
