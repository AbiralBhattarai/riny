"""Transport for aiohttp ``WebSocketResponse`` (server) and ``ClientWebSocketResponse``."""

from __future__ import annotations

from typing import Any

from aiohttp import WSMsgType

from ..policy import Frame, logger

_CLOSED = (WSMsgType.CLOSE, WSMsgType.CLOSING, WSMsgType.CLOSED)


class AiohttpTransport:
    can_reply = True
    closed_errors: tuple[type[BaseException], ...] = (ConnectionResetError,)

    def __init__(self, ws: Any) -> None:
        self.ws = ws

    async def receive(self) -> Frame | None:
        while True:
            msg = await self.ws.receive()
            if msg.type in (WSMsgType.TEXT, WSMsgType.BINARY):
                data: Frame = msg.data
                if msg.type is WSMsgType.TEXT and isinstance(data, bytes):  # decode_text=False
                    try:
                        return data.decode()
                    except UnicodeDecodeError:  # not valid JSON either: let validation reject it
                        return data
                return data
            if msg.type is WSMsgType.ERROR:  # e.g. protocol error, or over max_msg_size
                logger.warning("aiohttp WebSocket failed: %r", msg.data)
                return None
            if msg.type in _CLOSED:
                return None
            # PING/PONG: aiohttp answers pings itself; keep reading.

    async def send(self, frame: Frame) -> None:
        if isinstance(frame, str):
            await self.ws.send_str(frame)
        else:
            await self.ws.send_bytes(frame)

    async def close(self, code: int, reason: str) -> None:
        await self.ws.close(code=code, message=reason.encode())
