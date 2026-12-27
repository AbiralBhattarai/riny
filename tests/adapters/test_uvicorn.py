"""End to end on a real ASGI server."""

import asyncio
import contextlib
import json
import logging

import pytest
import uvicorn
from starlette.applications import Starlette
from starlette.routing import WebSocketRoute
from starlette.websockets import WebSocketDisconnect
from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, InvalidStatus

from riny import RinyMiddleware, WebSocketContract, receive_model, send_model, validate_stream

from ..models import BAD_JSON, CHAT, MISSING_FIELD, RoomEvent

contract = WebSocketContract(RoomEvent, outgoing=RoomEvent)
ended = []


async def stream(ws):
    await ws.accept()
    async for event in validate_stream(ws, contract=contract):
        await send_model(ws, contract, event)
    ended.append("stream")


async def guarded(ws):
    await ws.accept()
    with contextlib.suppress(WebSocketDisconnect):
        while True:
            await send_model(ws, contract, await receive_model(ws))


async def raw(ws):
    await ws.accept()
    with contextlib.suppress(WebSocketDisconnect):
        while True:
            await ws.send_text("raw " + await ws.receive_text())


@pytest.fixture
async def url():
    app = Starlette(
        routes=[
            WebSocketRoute("/stream", stream),
            WebSocketRoute("/guarded", guarded),
            WebSocketRoute("/raw", raw),
        ]
    )
    app.add_middleware(
        RinyMiddleware,
        routes={"/guarded": contract, "/raw": contract},
        on_error="close",
    )
    server = uvicorn.Server(uvicorn.Config(app, port=0, log_config=None, lifespan="off"))
    task = asyncio.create_task(server.serve())
    while not server.started:
        await asyncio.sleep(0.01)
    yield f"ws://127.0.0.1:{server.servers[0].sockets[0].getsockname()[1]}"
    server.should_exit = True
    await task


async def test_stream(url):
    async with connect(f"{url}/stream") as ws:
        await ws.send(MISSING_FIELD)
        assert json.loads(await ws.recv())["code"] == "validation_error"
        await ws.send(CHAT)
        assert json.loads(await ws.recv()) == json.loads(CHAT)


async def test_middleware_close(url):
    async with connect(f"{url}/guarded") as ws:
        await ws.send(CHAT)
        assert json.loads(await ws.recv()) == json.loads(CHAT)
        await ws.send(BAD_JSON)
        with pytest.raises(ConnectionClosed) as exc:
            await ws.recv()
        assert exc.value.rcvd.code == 1007


async def test_newline_does_not_bypass_the_middleware(url):
    with contextlib.suppress(InvalidStatus):  # recent Starlette versions refuse the path
        async with connect(f"{url}/raw%0A") as ws:
            await ws.send(BAD_JSON)
            with pytest.raises(ConnectionClosed) as exc:
                await ws.recv()
            assert exc.value.rcvd.code == 1007


async def test_client_leaving_after_bad_frames(url, caplog):
    ended.clear()
    with caplog.at_level(logging.ERROR):
        for _ in range(5):
            async with connect(f"{url}/stream") as ws:
                for _ in range(5):
                    await ws.send(BAD_JSON)
        for _ in range(500):
            if len(ended) == 5:
                break
            await asyncio.sleep(0.01)
    assert len(ended) == 5
    assert caplog.text == ""
