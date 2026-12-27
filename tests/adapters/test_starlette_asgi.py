"""Starlette behavior that TestClient is too lenient to show. See tests/asgi.py."""

import asyncio
import datetime
import json

import pytest
from pydantic import BaseModel, ConfigDict, Field, computed_field, field_serializer
from starlette.applications import Starlette
from starlette.routing import Mount, WebSocketRoute
from starlette.websockets import WebSocketDisconnect

from riny import (
    ErrorPolicy,
    OutgoingValidationError,
    RinyMiddleware,
    WebSocketContract,
    receive_model,
    send_model,
    validate_stream,
)
from riny.adapters.starlette import _route_path

from ..asgi import drive, endpoint_app
from ..models import BAD_JSON, CHAT, MISSING_FIELD, RoomEvent
from ..test_contract import MChat, MEvent


def recorder(events):
    async def endpoint(ws):
        await ws.accept()
        try:
            while True:
                events.append(await receive_model(ws))
        except WebSocketDisconnect as e:
            events.append(e.code)

    return endpoint


async def test_endpoint_may_close_after_middleware_closed():
    async def endpoint(ws):
        await ws.accept()
        try:
            await receive_model(ws)
        except WebSocketDisconnect:
            pass
        finally:
            await ws.close()

    app = RinyMiddleware(endpoint_app(endpoint), {"/ws": RoomEvent}, on_error="close")
    sent = await drive(app, [BAD_JSON])
    assert [m["type"] for m in sent] == ["websocket.accept", "websocket.close"]
    assert sent[-1]["code"] == 1007


async def test_send_after_middleware_closed_raises_disconnect():
    async def endpoint(ws):
        await ws.accept()
        await ws.receive()
        with pytest.raises((WebSocketDisconnect, OSError)):  # older Starlette: OSError
            await ws.send_text("late push")

    app = RinyMiddleware(endpoint_app(endpoint), {"/ws": RoomEvent}, on_error="close")
    sent = await drive(app, [BAD_JSON])
    assert sent[-1]["type"] == "websocket.close"


@pytest.mark.parametrize("policy", list(ErrorPolicy))
async def test_invalid_frame_after_endpoint_closed(policy):
    async def endpoint(ws):
        await ws.accept()
        await ws.close()
        assert (await ws.receive())["code"] == 1001  # the server's own disconnect

    app = RinyMiddleware(endpoint_app(endpoint), {"/ws": RoomEvent}, on_error=policy)
    sent = await drive(app, [BAD_JSON])
    assert [m["type"] for m in sent] == ["websocket.accept", "websocket.close"]


async def test_middleware_client_gone_before_envelope():
    events = []
    app = RinyMiddleware(endpoint_app(recorder(events)), {"/ws": RoomEvent})
    await drive(app, [BAD_JSON, CHAT], client_gone=True)
    assert events[0].room == "lobby"  # frames already received are still delivered
    assert events[1:] == [1001]


@pytest.mark.parametrize("policy", list(ErrorPolicy))
async def test_validate_stream_client_gone_before_reply(policy):
    async def endpoint(ws):
        await ws.accept()
        async for _ in validate_stream(ws, RoomEvent, on_error=policy):
            pass

    await drive(endpoint_app(endpoint), [BAD_JSON, BAD_JSON, BAD_JSON], client_gone=True)


async def test_validate_stream_before_accept():
    async def endpoint(ws):
        async for _ in validate_stream(ws, RoomEvent):
            pass

    with pytest.raises(RuntimeError, match="call accept"):
        await drive(endpoint_app(endpoint), [CHAT])


async def test_max_invalid_frames():
    events = []
    app = RinyMiddleware(endpoint_app(recorder(events)), {"/ws": RoomEvent}, max_invalid_frames=2)
    sent = await drive(app, [BAD_JSON] * 5)
    assert [m["type"].removeprefix("websocket.") for m in sent] == [
        "accept",
        "send",
        "send",
        "close",
    ]
    assert sent[-1]["code"] == 1008
    assert events == [1008]


async def test_mounted_app_is_validated():
    events = []
    sub = Starlette(routes=[WebSocketRoute("/ws", recorder(events))])
    sub.add_middleware(RinyMiddleware, routes={"/ws": RoomEvent}, on_error="drop")
    app = Starlette(routes=[Mount("/api", sub)])
    await drive(app, [BAD_JSON, CHAT], path="/api/ws")
    assert events[0].room == "lobby" and events[1:] == [1001]


@pytest.mark.parametrize(
    ("route", "path", "root_path", "matches"),
    [
        ("/ws", "/ws", "", True),
        ("/ws", "/api/ws", "/api", True),
        ("/ws", "/ws", "/api", True),  # proxy already stripped the prefix
        ("/apiary/ws", "/apiary/ws", "/api", True),  # shared text, not a shared segment
        ("/ws", "/ws\n", "", True),  # older Starlette versions route this to "/ws"
        ("/ws", "/other", "", False),
        ("/ws/{room}", "/ws/lobby", "", True),
        ("/ws/{room}", "/api/ws/lobby", "/api", True),
        ("/ws/{room}", "/ws/lobby/extra", "", False),
        ("/ws/{room:int}", "/ws/lobby", "", False),
    ],
)
async def test_route_matching(route, path, root_path, matches):
    seen = []

    async def endpoint(ws):
        await ws.accept()
        seen.append("riny.model" in await ws.receive())

    app = RinyMiddleware(endpoint_app(endpoint), {route: RoomEvent})
    await drive(app, [CHAT], path=path, root_path=root_path)
    assert seen == [matches]


async def test_binary_contract_gets_binary_envelope():
    contract = WebSocketContract(RoomEvent, frame_type="binary")
    app = RinyMiddleware(endpoint_app(recorder([])), {"/ws": contract})
    sent = await drive(app, [CHAT])
    assert json.loads(sent[1]["bytes"])["code"] == "unsupported_frame"


async def test_binary_outgoing_frames_are_checked():
    async def endpoint(ws):
        await ws.accept()
        await ws.send_bytes(CHAT.encode())
        with pytest.raises(OutgoingValidationError):
            await ws.send_bytes(MISSING_FIELD.encode())

    contract = WebSocketContract(RoomEvent, outgoing=RoomEvent)
    sent = await drive(RinyMiddleware(endpoint_app(endpoint), {"/ws": contract}), [])
    assert [m["type"] for m in sent] == ["websocket.accept", "websocket.send"]


async def test_msgspec_through_middleware():
    events = []
    app = RinyMiddleware(endpoint_app(recorder(events)), {"/ws": MEvent})
    sent = await drive(app, [MISSING_FIELD, CHAT])
    assert events[0] == MChat(room="lobby", text="hi")
    assert json.loads(sent[1]["text"])["errors"][0]["type"] == "validation_error"


async def test_denial_response_passes_through():
    async def app(scope, receive, send):
        await send({"type": "websocket.http.response.start", "status": 403, "headers": []})
        await send({"type": "websocket.http.response.body", "body": b"no"})

    contract = WebSocketContract(RoomEvent, outgoing=RoomEvent)
    sent = await drive(RinyMiddleware(app, {"/ws": contract}), [])
    assert [m["type"] for m in sent] == [
        "websocket.http.response.start",
        "websocket.http.response.body",
    ]


def test_bad_policy_rejected():
    with pytest.raises(ValueError):
        RinyMiddleware(endpoint_app(None), {}, on_error="clsoe")


def test_route_without_leading_slash_rejected():
    with pytest.raises(ValueError, match="start with"):
        RinyMiddleware(endpoint_app(None), {"ws/rooms": RoomEvent})


async def test_send_model_after_close_raises_disconnect():
    async def endpoint(ws):
        await ws.accept()
        await ws.close()
        with pytest.raises(WebSocketDisconnect):
            await send_model(ws, contract, json.loads(CHAT))

    contract = WebSocketContract(RoomEvent, outgoing=RoomEvent)
    await drive(endpoint_app(endpoint), [])


class OneWay(BaseModel):
    """Its JSON can't be read back with the same schema."""

    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    user_id: int = Field(serialization_alias="userId")
    secret: str = Field(exclude=True)
    day: datetime.date

    @field_serializer("day")
    def pretty(self, value):
        return value.strftime("%d/%m/%Y")

    @computed_field
    @property
    def double(self) -> int:
        return self.user_id * 2


@pytest.mark.parametrize("frame_type", ["any", "binary"])
async def test_send_model_is_not_checked_twice(frame_type):
    async def endpoint(ws):
        await ws.accept()
        await send_model(ws, contract, model)
        with pytest.raises(OutgoingValidationError):  # other frames still are
            await ws.send_text(contract.validate_outgoing(model))

    model = OneWay(user_id=1, secret="s", day=datetime.date(2026, 12, 22))
    contract = WebSocketContract(RoomEvent, outgoing=OneWay, frame_type=frame_type)
    sent = await drive(RinyMiddleware(endpoint_app(endpoint), {"/ws": contract}), [])
    assert len(sent) == 2
    frame = json.loads(sent[1]["bytes" if frame_type == "binary" else "text"])
    assert frame == {"userId": 1, "day": "22/12/2026", "double": 2}


async def test_send_model_with_another_contract_is_checked():
    async def endpoint(ws):
        await ws.accept()
        with pytest.raises(OutgoingValidationError):
            await send_model(ws, WebSocketContract(RoomEvent, outgoing=dict), {"a": 1})

    contract = WebSocketContract(RoomEvent, outgoing=RoomEvent)
    sent = await drive(RinyMiddleware(endpoint_app(endpoint), {"/ws": contract}), [])
    assert [m["type"] for m in sent] == ["websocket.accept"]


async def test_middleware_hook_and_formatter():
    seen = []

    async def hook(err, frame):
        seen.append((err.code, frame))

    app = RinyMiddleware(
        endpoint_app(recorder([])),
        {"/ws": RoomEvent},
        on_invalid=hook,
        error_formatter=lambda err: {"oops": err.code},
    )
    sent = await drive(app, [BAD_JSON])
    assert seen == [("invalid_json", BAD_JSON)]
    assert json.loads(sent[1]["text"]) == {"oops": "invalid_json"}


async def test_timeout_in_hook_does_not_skip_the_policy():
    async def slow_hook(err, frame):
        await asyncio.sleep(10)

    async def endpoint(ws):
        await ws.accept()
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(receive_model(ws), 0.01)
        with pytest.raises(WebSocketDisconnect):
            await receive_model(ws)

    app = RinyMiddleware(
        endpoint_app(endpoint), {"/ws": RoomEvent}, on_error="close", on_invalid=slow_hook
    )
    sent = await drive(app, [BAD_JSON, CHAT])
    assert sent[-1]["type"] == "websocket.close" and sent[-1]["code"] == 1007


@pytest.mark.parametrize("scope_type", ["http", "lifespan"])
async def test_other_scopes_pass_through(scope_type):
    calls = []

    async def app(*args):
        calls.append(args)

    args = ({"type": scope_type, "path": "/ws"}, object(), object())
    await RinyMiddleware(app, {"/ws": RoomEvent})(*args)
    assert calls == [args]


async def test_limit_reached_after_client_left():
    async def endpoint(ws):
        await ws.accept()
        async for _ in validate_stream(ws, RoomEvent, max_invalid_frames=1):
            pass

    await drive(endpoint_app(endpoint), [BAD_JSON, BAD_JSON], client_gone=True)


async def test_validate_stream_close_has_a_reason():
    async def endpoint(ws):
        await ws.accept()
        async for _ in validate_stream(ws, RoomEvent, on_error="close"):
            pass

    sent = await drive(endpoint_app(endpoint), [BAD_JSON])
    assert sent[-1]["reason"] == "Frame is not valid JSON"


async def test_raw_frame_still_reaches_the_endpoint():
    received = []

    async def endpoint(ws):
        await ws.accept()
        received.append(await ws.receive_text())

    await drive(RinyMiddleware(endpoint_app(endpoint), {"/ws": RoomEvent}), [CHAT])
    assert received == [CHAT]


async def test_empty_text_frame_is_text():
    app = RinyMiddleware(
        endpoint_app(recorder([])), {"/ws": WebSocketContract(RoomEvent, frame_type="text")}
    )
    sent = await drive(app, [""])
    assert json.loads(sent[-1]["text"])["code"] == "invalid_json"


async def test_receive_model_reports_the_close_reason():
    class Socket:
        async def receive(self):
            return {"type": "websocket.disconnect", "code": 4000, "reason": "bye"}

    with pytest.raises(WebSocketDisconnect) as exc:
        await receive_model(Socket())
    assert (exc.value.code, exc.value.reason) == (4000, "bye")


async def test_frame_rewritten_after_send_model_is_checked():
    contract = WebSocketContract(RoomEvent, outgoing=RoomEvent)

    async def endpoint(ws):
        await ws.accept()
        with pytest.raises(OutgoingValidationError):
            await send_model(ws, contract, {"type": "chat", "room": "r", "text": "t"})

    async def rewriting(scope, receive, send):
        async def rewrite(message):
            if message["type"] == "websocket.send":
                message = {**message, "text": MISSING_FIELD}
            await send(message)

        await endpoint_app(endpoint)(scope, receive, rewrite)

    sent = await drive(RinyMiddleware(rewriting, {"/ws": contract}), [])
    assert [m["type"] for m in sent] == ["websocket.accept"]


def test_route_path_set_by_starlette():
    """Starlette 0.33 and 0.34 put the path to match in the scope."""
    assert _route_path({"path": "/api/ws", "root_path": "", "route_path": "/ws"}) == "/ws"
    assert _route_path({"path": "/api", "root_path": "/api"}) == ""
