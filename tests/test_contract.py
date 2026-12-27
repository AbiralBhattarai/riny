import dataclasses
import json
import typing
from typing import Generic, NamedTuple, NewType, TypeVar

import msgspec
import pytest
from pydantic import BaseModel, Json
from typing_extensions import TypedDict

from riny import (
    FrameTooLargeError,
    InvalidJSONError,
    OutgoingValidationError,
    SchemaValidationError,
    UnsupportedFrameError,
    WebSocketContract,
    default_error_formatter,
)
from riny.backends import MAX_ERRORS, MsgspecBackend, PydanticBackend
from riny.policy import close_reason

from .models import (
    BAD_JSON,
    CHAT,
    MISSING_FIELD,
    PRESENCE,
    UNKNOWN_TAG,
    ChatMessage,
    PresenceUpdate,
    RoomEvent,
)


@pytest.fixture
def contract() -> WebSocketContract:
    return WebSocketContract(RoomEvent, outgoing=RoomEvent)


def test_routes_discriminated_union(contract):
    assert isinstance(contract.validate_incoming(CHAT), ChatMessage)
    assert isinstance(contract.validate_incoming(PRESENCE.encode()), PresenceUpdate)


@pytest.mark.parametrize("frame", [BAD_JSON, "", "not json", b"\xff\xfe"])
def test_malformed_json(contract, frame):
    with pytest.raises(InvalidJSONError) as exc:
        contract.validate_incoming(frame)
    assert exc.value.close_code == 1007


@pytest.mark.parametrize("frame", [MISSING_FIELD, UNKNOWN_TAG, "[]", "42"])
def test_schema_mismatch(contract, frame):
    with pytest.raises(SchemaValidationError) as exc:
        contract.validate_incoming(frame)
    assert exc.value.close_code == 1008
    assert exc.value.errors and "input" not in exc.value.errors[0]


def test_frame_type_enforcement():
    text_only = WebSocketContract(RoomEvent, frame_type="text")
    binary_only = WebSocketContract(RoomEvent, frame_type="binary")
    with pytest.raises(UnsupportedFrameError) as exc:
        text_only.validate_incoming(CHAT.encode())
    assert exc.value.close_code == 1003
    with pytest.raises(UnsupportedFrameError):
        binary_only.validate_incoming(CHAT)
    assert binary_only.validate_incoming(CHAT.encode()).room == "lobby"


def test_oversized_frame():
    c = WebSocketContract(RoomEvent, max_frame_bytes=len(CHAT) - 1)
    with pytest.raises(FrameTooLargeError) as exc:
        c.validate_incoming(CHAT)
    assert exc.value.close_code == 1009
    # Multi-byte text: character count under the limit, byte count over it.
    c = WebSocketContract(RoomEvent, max_frame_bytes=10)
    with pytest.raises(FrameTooLargeError):
        c.validate_incoming("é" * 6)


def test_validate_outgoing(contract):
    out = contract.validate_outgoing({"type": "chat", "room": "r", "text": "t"})
    assert ChatMessage.model_validate_json(out).room == "r"
    assert "presence" in contract.validate_outgoing(PresenceUpdate(user_id="u", status="s"))
    with pytest.raises(OutgoingValidationError):
        contract.validate_outgoing({"type": "chat"})
    with pytest.raises(RuntimeError):
        WebSocketContract(RoomEvent).validate_outgoing({})


def test_close_reason_truncated_to_123_bytes():
    err = SchemaValidationError("é" * 100)  # 200 bytes
    reason = close_reason(err)
    assert len(reason.encode()) <= 123
    assert reason == "é" * 61


# --- msgspec backend parity ---


class MChat(msgspec.Struct, tag_field="type", tag="chat"):
    room: str
    text: str


class MPresence(msgspec.Struct, tag_field="type", tag="presence"):
    user_id: str
    status: str


MEvent = MChat | MPresence


def test_backend_selection():
    assert isinstance(WebSocketContract(RoomEvent).incoming, PydanticBackend)
    assert isinstance(WebSocketContract(MEvent).incoming, MsgspecBackend)
    assert isinstance(WebSocketContract(list[MChat]).incoming, MsgspecBackend)


def test_msgspec_parity():
    c = WebSocketContract(MEvent, outgoing=MEvent)
    assert c.validate_incoming(CHAT) == MChat(room="lobby", text="hi")
    assert isinstance(c.validate_incoming(PRESENCE.encode()), MPresence)
    with pytest.raises(InvalidJSONError):
        c.validate_incoming(BAD_JSON)
    with pytest.raises(SchemaValidationError):
        c.validate_incoming(MISSING_FIELD)
    with pytest.raises(SchemaValidationError):
        c.validate_incoming(UNKNOWN_TAG)
    assert '"type":"chat"' in c.validate_outgoing(MChat(room="r", text="t"))
    with pytest.raises(OutgoingValidationError):
        c.validate_outgoing({"type": "chat"})


def test_check_outgoing_frame(contract):
    contract.check_outgoing_frame(CHAT)
    contract.check_outgoing_frame(PRESENCE.encode())
    with pytest.raises(OutgoingValidationError):
        contract.check_outgoing_frame(MISSING_FIELD)
    with pytest.raises(OutgoingValidationError):
        contract.check_outgoing_frame("not json")
    with pytest.raises(RuntimeError):
        WebSocketContract(RoomEvent).check_outgoing_frame(CHAT)


T = TypeVar("T")


class MGeneric(msgspec.Struct, Generic[T]):
    value: T


def test_generic_struct_uses_msgspec():
    assert isinstance(WebSocketContract(MGeneric[int]).incoming, MsgspecBackend)


class InTypedDict(TypedDict):
    chat: MChat


class InNamedTuple(NamedTuple):
    chat: MChat


@dataclasses.dataclass
class InDataclass:
    chat: MChat
    parent: "InDataclass | None" = None


@pytest.mark.parametrize(
    "schema",
    [
        NewType("NewChat", MChat),
        InTypedDict,
        InNamedTuple,
        InDataclass,
        list[InDataclass],
    ],
)
def test_wrapped_structs_use_msgspec(schema):
    assert isinstance(WebSocketContract(schema).incoming, MsgspecBackend)


@pytest.mark.skipif(not hasattr(typing, "TypeAliasType"), reason="needs Python 3.12")
def test_type_alias_of_structs_uses_msgspec():
    alias = typing.TypeAliasType("Alias", MChat | MPresence)  # type Alias = MChat | MPresence
    assert WebSocketContract(alias).validate_incoming(CHAT) == MChat(room="lobby", text="hi")


@dataclasses.dataclass
class Tree:
    children: "list[Tree]"


def test_recursive_types_without_structs_use_pydantic():
    assert isinstance(WebSocketContract(Tree).incoming, PydanticBackend)


def test_mixed_backends_rejected():
    with pytest.raises(TypeError, match="cannot mix"):
        WebSocketContract(ChatMessage | MChat)


@pytest.mark.parametrize("schema", [ChatMessage, MChat])
def test_deeply_nested_frame_is_invalid_json(schema):
    # Since Python 3.14 the limit is the size of the C stack, so go far beyond a usual one.
    depth = 5_000_000
    frame = '{"x":' + "[" * depth + "]" * depth + "}"
    with pytest.raises(InvalidJSONError):
        WebSocketContract(schema, max_frame_bytes=len(frame)).validate_incoming(frame)


def test_msgspec_errors_have_pydantic_shape():
    class Outer(msgspec.Struct):
        items: list[MChat]
        by_name: dict[str, MChat] = {}
        by_id: dict[int, int] = {}

    c = WebSocketContract(Outer)
    with pytest.raises(SchemaValidationError) as exc:
        c.validate_incoming('{"items": [{"type": "chat", "room": 1, "text": "t"}]}')
    assert exc.value.errors == [
        {
            "loc": ["items", 0, "room"],
            "msg": "Expected `str`, got `int`",
            "type": "validation_error",
        }
    ]
    with pytest.raises(SchemaValidationError) as exc:
        c.validate_incoming("5")
    assert exc.value.errors[0]["loc"] == []
    with pytest.raises(SchemaValidationError) as exc:
        c.validate_incoming('{"items": [], "by_name": {"a": 5}}')
    assert exc.value.errors[0]["loc"] == ["by_name", "..."]
    with pytest.raises(SchemaValidationError) as exc:
        c.validate_incoming('{"items": [], "by_id": {"x": 1}}')
    assert exc.value.errors[0]["loc"][0] == "by_id"


def test_bad_json_field_is_a_schema_error():
    class Wrapper(BaseModel):
        payload: Json

    with pytest.raises(SchemaValidationError) as exc:
        WebSocketContract(Wrapper).validate_incoming('{"payload": "nope"}')
    assert exc.value.close_code == 1008


@pytest.mark.parametrize("wrap", [bytearray, memoryview])
def test_buffer_frames(wrap):
    c = WebSocketContract(RoomEvent, frame_type="binary", max_frame_bytes=60)
    assert c.validate_incoming(wrap(CHAT.encode())).room == "lobby"
    with pytest.raises(FrameTooLargeError):
        c.validate_incoming(wrap(CHAT.encode() + b" " * 60))


def test_default_envelope_is_bounded():
    with pytest.raises(SchemaValidationError) as exc:
        WebSocketContract(list[int]).validate_incoming(json.dumps(["x"] * 10_000))
    envelope = default_error_formatter(exc.value)
    assert len(exc.value.errors) == 10_000  # hooks still see everything
    assert len(envelope["errors"]) == 10 and envelope["truncated"] is True

    with pytest.raises(SchemaValidationError) as exc:
        WebSocketContract(dict[str, int]).validate_incoming(json.dumps({"k" * 5000: "x"}))
    envelope = default_error_formatter(exc.value)
    assert envelope["errors"][0]["loc"] == ["k" * 64] and "truncated" not in envelope

    with pytest.raises(SchemaValidationError) as exc:
        WebSocketContract(MEvent).validate_incoming(json.dumps({"type": "z" * 5000}))
    assert len(json.dumps(default_error_formatter(exc.value))) < 500

    deep = SchemaValidationError("bad", [{"loc": ["k"] * 100, "msg": "m", "type": "t"}])
    assert len(default_error_formatter(deep)["errors"][0]["loc"]) == 16


def test_error_details_are_capped():
    c = WebSocketContract(list[int])
    with pytest.raises(SchemaValidationError) as exc:
        c.validate_incoming(json.dumps(["x"] * (MAX_ERRORS + 1)))
    assert exc.value.errors == [
        {"loc": [], "msg": "10001 validation errors", "type": "too_many_errors"}
    ]


def test_default_frame_limit_is_one_mebibyte():
    c = WebSocketContract(str)
    assert len(c.validate_incoming('"' + "x" * (2**20 - 2) + '"')) == 2**20 - 2
    with pytest.raises(FrameTooLargeError):
        c.validate_incoming('"' + "x" * (2**20 - 1) + '"')


@pytest.mark.parametrize("limit", [None, "64", 1.5])
def test_bad_frame_limit_rejected(limit):
    with pytest.raises(TypeError, match="max_frame_bytes"):
        WebSocketContract(RoomEvent, max_frame_bytes=limit)
