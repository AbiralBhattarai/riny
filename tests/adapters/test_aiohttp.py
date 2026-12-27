import json
import logging

from aiohttp import WSCloseCode, WSMessage, WSMsgType, web

from riny import ErrorPolicy, WebSocketContract, send_model, validate_stream

from ..models import BAD_JSON, CHAT, MISSING_FIELD, RoomEvent

contract = WebSocketContract(RoomEvent, outgoing=RoomEvent)


def make_app(policy):
    async def handler(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        async for event in validate_stream(ws, contract=contract, on_error=policy):
            await send_model(ws, contract, event)
        return ws

    app = web.Application()
    app.router.add_get("/ws", handler)
    return app


async def test_server_envelope(aiohttp_client):
    client = await aiohttp_client(make_app(ErrorPolicy.ERROR_ENVELOPE))
    ws = await client.ws_connect("/ws")
    await ws.send_str(MISSING_FIELD)
    assert (await ws.receive_json())["code"] == "validation_error"
    await ws.send_bytes(CHAT.encode())
    assert (await ws.receive_json())["room"] == "lobby"
    await ws.close()


async def test_server_close(aiohttp_client):
    client = await aiohttp_client(make_app(ErrorPolicy.CLOSE))
    ws = await client.ws_connect("/ws")
    await ws.send_str(BAD_JSON)
    await ws.receive()  # close frame
    assert ws.close_code == 1007 != WSCloseCode.OK


async def test_client_side_stream(aiohttp_client):
    async def server(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.send_str(BAD_JSON)
        await ws.send_str(CHAT)
        await ws.close()
        return ws

    app = web.Application()
    app.router.add_get("/ws", server)
    client = await aiohttp_client(app)
    ws = await client.ws_connect("/ws")
    events = [e async for e in validate_stream(ws, RoomEvent, on_error=ErrorPolicy.DROP)]
    assert [e.room for e in events] == ["lobby"]


async def test_binary_contract_sends_binary(aiohttp_client):
    binary = WebSocketContract(RoomEvent, outgoing=RoomEvent, frame_type="binary")

    async def handler(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        async for event in validate_stream(ws, contract=binary):
            await send_model(ws, binary, event)
        return ws

    app = web.Application()
    app.router.add_get("/ws", handler)
    ws = await (await aiohttp_client(app)).ws_connect("/ws")
    await ws.send_bytes(CHAT.encode())
    assert json.loads(await ws.receive_bytes())["room"] == "lobby"
    await ws.close()


async def test_transport_error_is_logged(aiohttp_client, caplog):
    async def handler(request):
        ws = web.WebSocketResponse(max_msg_size=10)
        await ws.prepare(request)
        async for _ in validate_stream(ws, contract=contract):
            pass
        return ws

    app = web.Application()
    app.router.add_get("/ws", handler)
    ws = await (await aiohttp_client(app)).ws_connect("/ws")
    with caplog.at_level(logging.WARNING, logger="riny"):
        await ws.send_str(CHAT)
        await ws.receive()  # close frame
        assert ws.close_code == 1009
        await ws.close()
    assert "aiohttp WebSocket failed" in caplog.text


async def test_text_frames_as_bytes():
    """What aiohttp delivers with ``decode_text=False``."""

    class Socket:
        messages = [
            WSMessage(WSMsgType.TEXT, CHAT.encode(), None),
            WSMessage(WSMsgType.TEXT, b'"\xff"', None),
            WSMessage(WSMsgType.CLOSED, None, None),
        ]

        async def receive(self):
            return self.messages.pop(0)

        async def send_str(self, data):
            replies.append(json.loads(data)["code"])

    replies = []
    text = WebSocketContract(RoomEvent, frame_type="text")
    assert len([e async for e in validate_stream(Socket(), contract=text)]) == 1
    assert replies == ["unsupported_frame"]


async def test_ping_close_reason_and_client_gone():
    class Socket:
        closed = None

        def __init__(self, *messages):
            self.messages = [WSMessage(*m, None) for m in messages]

        async def receive(self):
            return self.messages.pop(0)

        async def send_str(self, data):
            raise ConnectionResetError

        async def close(self, *, code, message):
            self.closed = (code, message)

    end = (WSMsgType.CLOSED, None)
    ws = Socket((WSMsgType.PING, b""), (WSMsgType.TEXT, BAD_JSON), (WSMsgType.TEXT, CHAT), end)
    assert len([e async for e in validate_stream(ws, RoomEvent)]) == 1

    ws = Socket((WSMsgType.TEXT, BAD_JSON), end)
    assert [e async for e in validate_stream(ws, RoomEvent, on_error="close")] == []
    assert ws.closed == (1007, b"Frame is not valid JSON")
