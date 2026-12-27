"""riny's pre-compiled path vs the typical hand-rolled receive-loop code.

Run: uv run pytest benchmarks --benchmark-only
"""

import json

import msgspec
from pydantic import TypeAdapter

from riny import WebSocketContract
from tests.models import ChatMessage, PresenceUpdate, RoomEvent

FRAME = b'{"type": "chat", "room": "lobby", "text": "' + b"x" * 200 + b'"}'


def naive(frame: bytes):
    # json.loads + manual dispatch + model_validate, as in most hand-written loops.
    data = json.loads(frame)
    if data.get("type") == "chat":
        return ChatMessage.model_validate(data)
    return PresenceUpdate.model_validate(data)


def naive_adapter_per_frame(frame: bytes):
    # Rebuilding the validator per frame: the worst case riny's cache avoids.
    return TypeAdapter(RoomEvent).validate_json(frame)


class MChat(msgspec.Struct, tag_field="type", tag="chat"):
    room: str
    text: str


class MPresence(msgspec.Struct, tag_field="type", tag="presence"):
    user_id: str
    status: str


pydantic_contract = WebSocketContract(RoomEvent)
msgspec_contract = WebSocketContract(MChat | MPresence)


def test_naive_json_loads(benchmark):
    assert benchmark(naive, FRAME).room == "lobby"


def test_naive_adapter_per_frame(benchmark):
    assert benchmark(naive_adapter_per_frame, FRAME).room == "lobby"


def test_riny_pydantic(benchmark):
    assert benchmark(pydantic_contract.validate_incoming, FRAME).room == "lobby"


def test_riny_msgspec(benchmark):
    assert benchmark(msgspec_contract.validate_incoming, FRAME).room == "lobby"
