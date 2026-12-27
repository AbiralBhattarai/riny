from collections.abc import AsyncGenerator

import pytest
import strawberry
from pydantic import BaseModel, Field

from riny import ErrorPolicy, OutgoingValidationError, validate_stream, validated_subscription

from ..models import BAD_JSON, CHAT, PRESENCE, ChatMessage, PresenceUpdate, RoomEvent
from ..test_contract import MChat


@strawberry.type
class Event:
    type: str
    room: str
    text: str


@strawberry.type
class User:
    user_id: str


class Aliased(BaseModel):
    user_id: str = Field(alias="userId")


async def feed(*frames):
    for f in frames:
        yield f


@strawberry.type
class Query:
    ok: bool = True


@strawberry.type
class Subscription:
    @strawberry.subscription
    @validated_subscription(ChatMessage, on_error="drop")
    async def chats(self) -> AsyncGenerator[Event, None]:
        yield {"room": "lobby", "text": "hi"}
        yield {"room": "lobby"}  # invalid: dropped
        yield {"room": "b", "text": "bye"}

    @strawberry.subscription
    @validated_subscription(ChatMessage)
    async def strict(self) -> AsyncGenerator[Event, None]:
        yield {"room": "lobby"}

    @strawberry.subscription
    @validated_subscription(ChatMessage, on_error="drop")
    async def objects(self) -> AsyncGenerator[Event, None]:
        yield Event(type="chat", room="lobby", text="hi")
        yield Event(type="chat", room=None, text="hi")  # invalid: dropped

    @strawberry.subscription
    @validated_subscription(list[ChatMessage], on_error="drop")
    async def batches(self) -> AsyncGenerator[list[Event], None]:
        yield [Event(type="chat", room="a", text="hi"), Event(type="chat", room="b", text="hi")]
        yield [Event(type="chat", room=None, text="hi")]  # invalid: dropped

    @strawberry.subscription
    @validated_subscription(Aliased)
    async def aliased(self) -> AsyncGenerator[User, None]:
        yield User(user_id="u1")

    @strawberry.subscription
    async def room_events(self) -> AsyncGenerator[str, None]:
        # A raw-frame source the resolver consumes, e.g. a pub/sub channel.
        source = feed(CHAT, BAD_JSON, PRESENCE)
        async for event in validate_stream(source, RoomEvent, on_error=ErrorPolicy.DROP):
            match event:
                case ChatMessage(room=room, text=text):
                    yield f"Message in {room}: {text}"
                case PresenceUpdate(user_id=uid, status=status):
                    yield f"User {uid} is now {status}"


schema = strawberry.Schema(query=Query, subscription=Subscription)


async def results(query):
    out = []
    async for r in await schema.subscribe(query):
        out.append(r)
    return out


async def test_validated_subscription_drops_invalid_yields():
    rs = await results("subscription { chats { room text } }")
    assert [r.data for r in rs] == [
        {"chats": {"room": "lobby", "text": "hi"}},
        {"chats": {"room": "b", "text": "bye"}},
    ]


async def test_validated_subscription_raise():
    try:
        errors = (await results("subscription { strict { room } }"))[-1].errors
    except OutgoingValidationError as e:  # older Strawberry versions raise it
        errors = [e]
    assert errors and "validation" in errors[0].message.lower()


async def test_validate_stream_over_external_source():
    rs = await results("subscription { roomEvents }")
    assert [r.data["roomEvents"] for r in rs] == ["Message in lobby: hi", "User u1 is now online"]


async def test_strawberry_objects_are_validated():
    rs = await results("subscription { objects { room text } }")
    assert [r.data for r in rs] == [{"objects": {"room": "lobby", "text": "hi"}}]


async def test_strawberry_object_yielded_unchanged():
    event = Event(type="chat", room="lobby", text="hi")

    @validated_subscription(ChatMessage)
    async def resolver():
        yield event

    assert [e async for e in resolver()] == [event]


async def test_resolver_cleanup_runs():
    log = []

    @validated_subscription(ChatMessage)
    async def resolver(*items):
        try:
            for item in items:
                yield item
        finally:
            log.append("closed")

    good = {"room": "a", "text": "b"}
    unsubscribed = resolver(good, good)
    await anext(unsubscribed)
    await unsubscribed.aclose()
    assert log == ["closed"]

    with pytest.raises(OutgoingValidationError):
        await anext(resolver({}, good))
    assert log == ["closed", "closed"]


def test_bad_on_error_rejected():
    with pytest.raises(ValueError):
        validated_subscription(ChatMessage, on_error="rais")


async def test_failing_hook_does_not_replace_the_error(caplog):
    async def hook(err, item):
        raise RuntimeError("hook bug")

    @validated_subscription(ChatMessage, on_invalid=hook)
    async def resolver():
        yield {}

    with pytest.raises(OutgoingValidationError):
        await anext(resolver())
    assert "on_invalid hook failed" in caplog.text


async def test_lists_of_strawberry_objects_are_validated():
    rs = await results("subscription { batches { room } }")
    assert [r.data for r in rs] == [{"batches": [{"room": "a"}, {"room": "b"}]}]


async def test_strawberry_object_with_aliased_model():
    rs = await results("subscription { aliased { userId } }")
    assert [r.data for r in rs] == [{"aliased": {"userId": "u1"}}]


async def test_msgspec_schema():
    @validated_subscription(MChat, on_error="drop")
    async def resolver():
        yield Event(type="chat", room="lobby", text="hi")
        yield Event(type="chat", room=5, text="hi")  # invalid: dropped

    assert [e.room async for e in resolver()] == ["lobby"]
