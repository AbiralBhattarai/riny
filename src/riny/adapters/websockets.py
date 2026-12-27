"""Transport for the ``websockets`` library (asyncio and legacy connection objects)."""

from __future__ import annotations

from typing import Any

from websockets.exceptions import ConnectionClosed

from ..policy import Frame


class WebsocketsTransport:
    can_reply = True
    closed_errors: tuple[type[BaseException], ...] = (ConnectionClosed,)

    def __init__(self, conn: Any) -> None:
        self.conn = conn

    async def receive(self) -> Frame | None:
        try:
            frame: Frame = await self.conn.recv()
        except ConnectionClosed:
            return None
        return frame

    async def send(self, frame: Frame) -> None:
        await self.conn.send(frame)

    async def close(self, code: int, reason: str) -> None:
        await self.conn.close(code, reason)
