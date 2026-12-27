import asyncio

import pytest
from fastapi import Depends, FastAPI, WebSocket
from starlette.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from riny import (
    ErrorPolicy,
    OutgoingValidationError,
    RinyMiddleware,
    WebSocketContract,
    receive_model,
    stream_dependency,
    validate_stream,
)

from ..models import BAD_JSON, CHAT, MISSING_FIELD, PRESENCE, RoomEvent


def middleware_app(policy):
    app = FastAPI()
    app.add_middleware(RinyMiddleware, routes={"/ws/rooms": RoomEvent}, on_error=policy)

    @app.websocket("/ws/rooms")
    async def rooms(ws: WebSocket):
        await ws.accept()
        try:
            while True:
                event = await receive_model(ws)
                await ws.send_json({"echo": event.type})
        except WebSocketDisconnect:
            pass

    @app.websocket("/ws/raw")
    async def raw(ws: WebSocket):
        await ws.accept()
        await ws.send_text(await ws.receive_text())
        await ws.close()

    return app


def test_middleware_envelope_then_model():
    with TestClient(middleware_app(ErrorPolicy.ERROR_ENVELOPE)).websocket_connect(
        "/ws/rooms"
    ) as ws:
        ws.send_text(MISSING_FIELD)
        assert ws.receive_json()["code"] == "validation_error"
        ws.send_bytes(BAD_JSON.encode())
        assert ws.receive_json()["code"] == "invalid_json"
        ws.send_text(CHAT)
        assert ws.receive_json() == {"echo": "chat"}
        ws.send_bytes(PRESENCE.encode())
        assert ws.receive_json() == {"echo": "presence"}


def test_middleware_drop():
    with TestClient(middleware_app(ErrorPolicy.DROP)).websocket_connect("/ws/rooms") as ws:
        ws.send_text(BAD_JSON)
        ws.send_text(CHAT)
        assert ws.receive_json() == {"echo": "chat"}


@pytest.mark.parametrize(("frame", "code"), [(BAD_JSON, 1007), (MISSING_FIELD, 1008)])
def test_middleware_close(frame, code):
    with TestClient(middleware_app(ErrorPolicy.CLOSE)).websocket_connect("/ws/rooms") as ws:
        ws.send_text(frame)
        with pytest.raises(WebSocketDisconnect) as exc:
            ws.receive_json()
        assert exc.value.code == code


def test_unmatched_path_untouched():
    with TestClient(middleware_app(ErrorPolicy.CLOSE)).websocket_connect("/ws/raw") as ws:
        ws.send_text("not json at all")
        assert ws.receive_text() == "not json at all"


def test_receive_model_without_middleware_errors():
    app = FastAPI()

    @app.websocket("/ws")
    async def endpoint(ws: WebSocket):
        await ws.accept()
        try:
            await receive_model(ws)
        except RuntimeError as e:
            await ws.send_text(str(e))
        await ws.close()

    with TestClient(app).websocket_connect("/ws") as ws:
        ws.send_text(CHAT)
        assert "RinyMiddleware" in ws.receive_text()


def test_validate_stream_in_endpoint_and_dependency():
    app = FastAPI()

    @app.websocket("/plain")
    async def plain(ws: WebSocket):
        await ws.accept()
        async for event in validate_stream(ws, RoomEvent, on_error=ErrorPolicy.CLOSE):
            await ws.send_json({"echo": event.type})

    @app.websocket("/dep")
    async def dep(ws: WebSocket, events=Depends(stream_dependency(RoomEvent))):
        await ws.accept()
        async for event in events:
            await ws.send_json({"echo": event.type})

    client = TestClient(app)
    with client.websocket_connect("/plain") as ws:
        ws.send_text(PRESENCE)
        assert ws.receive_json() == {"echo": "presence"}
        ws.send_text(BAD_JSON)
        with pytest.raises(WebSocketDisconnect) as exc:
            ws.receive_json()
        assert exc.value.code == 1007
    with client.websocket_connect("/dep") as ws:
        ws.send_text(MISSING_FIELD)
        assert ws.receive_json()["code"] == "validation_error"
        ws.send_text(CHAT)
        assert ws.receive_json() == {"echo": "chat"}


def two_way_app():
    app = FastAPI()
    contract = WebSocketContract(incoming=RoomEvent, outgoing=RoomEvent)
    app.add_middleware(RinyMiddleware, routes={"/ws": contract})

    @app.websocket("/ws")
    async def endpoint(ws: WebSocket):
        await ws.accept()

        async def pusher():
            for i in range(3):  # server-initiated frames, sent while the endpoint receives
                await ws.send_text(f'{{"type": "presence", "user_id": "s{i}", "status": "on"}}')
                await asyncio.sleep(0)

        push = asyncio.create_task(pusher())
        try:
            while True:
                event = await receive_model(ws)
                try:
                    await ws.send_json({"type": "chat"})  # violates outgoing schema
                except OutgoingValidationError:
                    await ws.send_text(event.model_dump_json())
        except WebSocketDisconnect:
            push.cancel()

    return app


def test_middleware_two_way_with_concurrent_push():
    with TestClient(two_way_app()).websocket_connect("/ws") as ws:
        ws.send_text(CHAT)
        ws.send_text(MISSING_FIELD)  # riny's own envelope is not checked against outgoing
        got = [ws.receive_json() for _ in range(5)]
    pushed = sorted(m["user_id"] for m in got if m["type"] == "presence")
    assert pushed == ["s0", "s1", "s2"]
    assert {"type": "chat", "room": "lobby", "text": "hi"} in got
    assert any(m["type"] == "error" and m["code"] == "validation_error" for m in got)
    assert not any(m == {"type": "chat"} for m in got)


def test_stream_dependency_mistakes_raise_at_creation():
    with pytest.raises(TypeError, match="schema or a contract"):
        stream_dependency()
    with pytest.raises(TypeError, match="on_eror"):
        stream_dependency(RoomEvent, on_eror="drop")
