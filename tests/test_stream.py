import asyncio
import contextlib
import logging
from typing import Annotated

import pytest
from pydantic import Field

import riny
from riny import ErrorPolicy, WebSocketContract, validate_stream
from riny.stream import _contract_for, resolve_transport

from .models import BAD_JSON, CHAT, MISSING_FIELD, PRESENCE, ChatMessage, PresenceUpdate, RoomEvent


async def frames(*items):
    for item in items:
        yield item


async def collect(it):
    return [x async for x in it]


@pytest.mark.parametrize("policy", ["error_envelope", "drop"])
async def test_iterable_source_drops_invalid_and_calls_hook(policy):
    seen = []

    async def hook(err, frame):
        seen.append((type(err).__name__, frame))

    source = frames(CHAT, BAD_JSON, MISSING_FIELD, PRESENCE)
    out = await collect(validate_stream(source, RoomEvent, on_error=policy, on_invalid=hook))
    assert [type(m) for m in out] == [ChatMessage, PresenceUpdate]
    assert seen == [("InvalidJSONError", BAD_JSON), ("SchemaValidationError", MISSING_FIELD)]


async def test_iterable_source_close_policy_ends_stream():
    out = await collect(
        validate_stream(frames(CHAT, BAD_JSON, PRESENCE), RoomEvent, on_error=ErrorPolicy.CLOSE)
    )
    assert [type(m) for m in out] == [ChatMessage]


async def test_requires_schema_or_contract():
    with pytest.raises(TypeError):
        await collect(validate_stream(frames(CHAT)))


def test_unsupported_source():
    with pytest.raises(TypeError):
        resolve_transport(object())


def test_contract_cache_reuses_compiled_validators():
    assert _contract_for(RoomEvent, "any", 100) is _contract_for(RoomEvent, "any", 100)
    assert _contract_for(RoomEvent, "text", 100) is not _contract_for(RoomEvent, "any", 100)


def test_contract_cache_respects_union_order():
    int_first, float_first = int | float, float | int
    assert int_first == float_first
    a, b = _contract_for(int_first, "any", 100), _contract_for(float_first, "any", 100)
    assert a is not b
    assert _contract_for(int_first, "any", 100) is a


def test_unhashable_schema_is_compiled_uncached():
    schema = Annotated[int, Field(json_schema_extra={}), []]
    with pytest.raises(TypeError):
        hash(schema)
    assert _contract_for(schema, "any", 100).validate_incoming("1") == 1


def test_public_names_exist():
    assert all(hasattr(riny, name) for name in riny.__all__)
    assert riny.__version__


def test_bad_arguments_raise_at_call():
    contract = WebSocketContract(RoomEvent)
    with pytest.raises(TypeError):
        validate_stream(frames(CHAT))
    with pytest.raises(TypeError):
        validate_stream(frames(CHAT), RoomEvent, contract=contract)
    with pytest.raises(TypeError):
        validate_stream(frames(CHAT), contract=contract, max_frame_bytes=10)
    with pytest.raises(ValueError):
        validate_stream(frames(CHAT), RoomEvent, on_error="clsoe")


def test_sync_recv_is_not_a_websocket():
    class SyncConnection:
        def recv(self): ...

    with pytest.raises(TypeError, match="SyncConnection"):
        resolve_transport(SyncConnection())


async def test_string_policy():
    out = await collect(validate_stream(frames(CHAT, BAD_JSON, CHAT), RoomEvent, on_error="close"))
    assert len(out) == 1


async def test_failing_hook_does_not_break_the_stream(caplog):
    async def hook(err, frame):
        raise ValueError("hook bug")

    with caplog.at_level(logging.ERROR, logger="riny"):
        out = await collect(validate_stream(frames(BAD_JSON, CHAT), RoomEvent, on_invalid=hook))
    assert len(out) == 1
    assert "on_invalid hook failed" in caplog.text


async def test_max_invalid_frames_ends_the_stream():
    source = frames(BAD_JSON, CHAT, BAD_JSON, CHAT, BAD_JSON, CHAT)
    out = await collect(validate_stream(source, RoomEvent, on_error="drop", max_invalid_frames=2))
    assert len(out) == 2


async def test_source_generator_is_closed():
    log = []

    async def source():
        try:
            yield CHAT
            yield BAD_JSON
            yield CHAT
        finally:
            log.append("closed")

    await collect(validate_stream(source(), RoomEvent, on_error="close"))
    assert log == ["closed"]

    async with contextlib.aclosing(validate_stream(source(), RoomEvent)) as events:
        async for _ in events:
            break
    assert log == ["closed", "closed"]


class QueueSource:
    """Raw frames from a queue: unlike an async generator, it survives a cancelled read."""

    def __init__(self):
        self.queue = asyncio.Queue()

    def __aiter__(self):
        return self

    async def __anext__(self):
        return await self.queue.get()


async def test_timeout_does_not_end_the_stream():
    source = QueueSource()
    events = validate_stream(source, RoomEvent)
    for _ in range(2):
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(anext(events), 0.01)
    source.queue.put_nowait(CHAT)
    assert (await anext(events)).room == "lobby"


async def test_timeout_in_hook_does_not_skip_the_policy():
    async def slow_hook(err, frame):
        await asyncio.sleep(10)

    source = QueueSource()
    events = validate_stream(source, RoomEvent, on_error="close", on_invalid=slow_hook)
    source.queue.put_nowait(BAD_JSON)
    source.queue.put_nowait(CHAT)
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(anext(events), 0.01)
    assert await collect(events) == []


async def test_stream_stays_ended():
    events = validate_stream(frames(BAD_JSON), RoomEvent, error_formatter=None)
    assert await collect(events) == []
    with pytest.raises(StopAsyncIteration):
        await anext(events)

    events = validate_stream(frames(CHAT, CHAT), RoomEvent)
    await anext(events)
    with pytest.raises(ValueError, match="stop"):
        await events.athrow(ValueError("stop"))
    assert await collect(events) == []


async def test_failing_source_ends_the_stream():
    class Failing(QueueSource):
        async def __anext__(self):
            raise ConnectionError("lost")

    events = validate_stream(Failing(), RoomEvent)
    with pytest.raises(ConnectionError):
        await anext(events)
    assert await collect(events) == []


async def test_frame_type_and_limit_options():
    source = frames(CHAT, CHAT.encode(), CHAT.encode() + b" " * 60)
    out = await collect(validate_stream(source, RoomEvent, frame_type="binary", max_frame_bytes=60))
    assert len(out) == 1
