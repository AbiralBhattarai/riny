import asyncio
import json

import pytest
from websockets.asyncio.client import connect
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

from riny import (
    ErrorPolicy,
    OutgoingValidationError,
    WebSocketContract,
    send_model,
    validate_stream,
)

from ..models import BAD_JSON, CHAT, MISSING_FIELD, RoomEvent

contract = WebSocketContract(RoomEvent, outgoing=RoomEvent)


def echo_handler(policy):
    async def handler(conn):
        async for event in validate_stream(conn, contract=contract, on_error=policy):
            await send_model(conn, contract, event)

    return handler


async def run(policy, *frames):
    async with serve(echo_handler(policy), "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        async with connect(f"ws://127.0.0.1:{port}") as client:
            for frame in frames:
                await client.send(frame)
            replies = []
            try:
                for _ in frames:
                    replies.append(json.loads(await client.recv()))
            except ConnectionClosed:
                pass
            return replies, client


async def test_envelope_policy_keeps_socket_open():
    replies, client = await run(ErrorPolicy.ERROR_ENVELOPE, MISSING_FIELD, BAD_JSON, CHAT)
    assert [r.get("code") for r in replies[:2]] == ["validation_error", "invalid_json"]
    assert replies[0]["type"] == "error" and replies[0]["errors"][0]["loc"] == ["chat", "text"]
    assert replies[2] == {"type": "chat", "room": "lobby", "text": "hi"}


async def test_drop_policy():
    async with serve(echo_handler(ErrorPolicy.DROP), "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        async with connect(f"ws://127.0.0.1:{port}") as client:
            await client.send(BAD_JSON)
            await client.send(CHAT)
            assert json.loads(await client.recv())["room"] == "lobby"


@pytest.mark.parametrize(("frame", "code"), [(BAD_JSON, 1007), (MISSING_FIELD, 1008)])
async def test_close_policy_uses_rfc6455_codes(frame, code):
    replies, client = await run(ErrorPolicy.CLOSE, frame)
    assert replies == []
    assert client.protocol.close_code == code
    assert client.protocol.close_reason


async def test_send_model_rejects_invalid_outgoing():
    class FakeConn:
        async def recv(self): ...
        async def send(self, data):
            raise AssertionError("must not send")

    with pytest.raises(OutgoingValidationError):
        await send_model(FakeConn(), contract, {"type": "chat"})


async def test_concurrent_push_and_receive():
    async def handler(conn):
        async def pusher():
            for i in range(3):
                await send_model(
                    conn, contract, {"type": "presence", "user_id": f"s{i}", "status": "on"}
                )
                await asyncio.sleep(0)

        push = asyncio.create_task(pusher())
        async for event in validate_stream(conn, contract=contract):
            await send_model(conn, contract, event)
        push.cancel()

    async with serve(handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        async with connect(f"ws://127.0.0.1:{port}") as client:
            await client.send(CHAT)
            await client.send(BAD_JSON)
            got = [json.loads(await client.recv()) for _ in range(5)]
    assert sorted(m["user_id"] for m in got if m["type"] == "presence") == ["s0", "s1", "s2"]
    assert {"type": "chat", "room": "lobby", "text": "hi"} in got
    assert any(m.get("code") == "invalid_json" for m in got)


async def test_client_gone_before_envelope_ends_cleanly():
    client_closed = asyncio.Event()
    outcome = asyncio.get_running_loop().create_future()

    async def handler(conn):
        await client_closed.wait()
        try:
            outcome.set_result([e async for e in validate_stream(conn, contract=contract)])
        except BaseException as e:
            outcome.set_exception(e)

    async with serve(handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        async with connect(f"ws://127.0.0.1:{port}") as client:
            await client.send(BAD_JSON)
        client_closed.set()
        assert await asyncio.wait_for(outcome, 5) == []


async def test_binary_contract_round_trip():
    binary = WebSocketContract(RoomEvent, outgoing=RoomEvent, frame_type="binary")

    async def handler(conn):
        async for event in validate_stream(conn, contract=binary):
            await send_model(conn, binary, event)

    async with serve(handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        async with connect(f"ws://127.0.0.1:{port}") as client:
            await client.send(CHAT)  # text: rejected, with a binary envelope
            await client.send(CHAT.encode())
            envelope, echo = await client.recv(), await client.recv()
    assert isinstance(envelope, bytes) and json.loads(envelope)["code"] == "unsupported_frame"
    assert binary.validate_incoming(echo).room == "lobby"


async def test_oversized_frame_and_custom_formatter():
    async def handler(conn):
        stream = validate_stream(
            conn, RoomEvent, max_frame_bytes=100, error_formatter=lambda err: {"oops": err.code}
        )
        async for _ in stream:
            pass

    async with serve(handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        async with connect(f"ws://127.0.0.1:{port}") as client:
            await client.send("x" * 101)
            assert json.loads(await client.recv()) == {"oops": "frame_too_large"}
