"""Outgoing guarantees: what is sent always matches the outgoing schema."""

import collections
import dataclasses
import datetime
import json
import math
from typing import Any, NamedTuple

import msgspec
import pytest
from pydantic import (
    Base64Bytes,
    BaseModel,
    ConfigDict,
    Field,
    Json,
    RootModel,
    computed_field,
    field_serializer,
    field_validator,
)

from riny import OutgoingValidationError, WebSocketContract

from .models import ChatMessage, RoomEvent
from .test_contract import MChat, MEvent


class Item(BaseModel):
    qty: int = Field(ge=0)


class Order(BaseModel):
    user_id: str = Field(alias="userId")
    note: str = Field("internal", exclude=True)
    items: list[Item] = []
    by_name: dict[str, Item] = {}


class Items(RootModel[list[Item]]):
    pass


@dataclasses.dataclass
class Point:
    x: int


class Pair(NamedTuple):
    first: Item


class Bag(list):
    pass


class HashableItem(Item):
    __hash__ = object.__hash__


class Reading(BaseModel):
    value: float | None


def outgoing(schema):
    return WebSocketContract(schema, outgoing=schema)


def test_aliases_round_trip():
    c = outgoing(Order)
    for obj in ({"userId": "u"}, Order(userId="u")):
        out = c.validate_outgoing(obj)
        assert json.loads(out)["userId"] == "u"
        c.check_outgoing_frame(out)


def test_valid_instances_pass():
    order = Order(userId="u", items=[Item(qty=1)], by_name={"a": Item(qty=2)})
    assert json.loads(outgoing(Order).validate_outgoing(order)) == {
        "userId": "u",
        "items": [{"qty": 1}],
        "by_name": {"a": {"qty": 2}},
    }
    assert outgoing(Items).validate_outgoing(Items([Item(qty=1)])) == '[{"qty":1}]'
    assert outgoing(Point).validate_outgoing(Point(1)) == '{"x":1}'


def mutated(model, **changes):
    for name, value in changes.items():
        setattr(model, name, value)
    return model


BAD_ITEM = Item.model_construct(qty=-1)


@pytest.mark.parametrize(
    ("schema", "obj"),
    [
        (RoomEvent, mutated(ChatMessage(room="r", text="t"), room=None)),
        (RoomEvent, ChatMessage.model_construct(room="r")),
        (Item, BAD_ITEM),
        (Order, mutated(Order(userId="u"), user_id=5)),
        (Order, mutated(Order(userId="u"), items=[BAD_ITEM])),
        (Order, mutated(Order(userId="u"), by_name={"a": BAD_ITEM})),
        (Order, {"userId": "u", "items": [BAD_ITEM]}),
        (list[Item], [BAD_ITEM]),
        (Items, Items.model_construct([BAD_ITEM])),
        (list[Item], Bag([BAD_ITEM])),
        (Pair, Pair(BAD_ITEM)),
        (set[HashableItem], {HashableItem.model_construct(qty=-1)}),
        (collections.deque[Item], collections.deque([BAD_ITEM])),
        (dict[str, Item], collections.defaultdict(Item, a=BAD_ITEM)),
        (collections.OrderedDict[str, Item], collections.OrderedDict(a=BAD_ITEM)),
        (Point, Point("nope")),
        (MEvent, mutated(MChat(room="r", text="t"), room=5)),
    ],
)
def test_invalid_instances_rejected(schema, obj):
    with pytest.raises(OutgoingValidationError):
        outgoing(schema).validate_outgoing(obj)


def test_unserializable_rejected():
    c = outgoing(ChatMessage)
    with pytest.raises(OutgoingValidationError):
        c.validate_outgoing({"room": "\ud800", "text": "t"})
    with pytest.raises(OutgoingValidationError):
        outgoing(MEvent).validate_outgoing(MChat(room="\ud800", text="t"))


def test_non_finite_floats_rejected():
    c = outgoing(Reading)
    assert c.validate_outgoing({"value": None}) == '{"value":null}'
    for value in (float("nan"), float("inf")):
        with pytest.raises(OutgoingValidationError):
            c.validate_outgoing({"value": value})

    class MReading(msgspec.Struct):
        value: float

    with pytest.raises(OutgoingValidationError):
        outgoing(MReading).validate_outgoing(MReading(float("nan")))


def test_to_frame():
    assert WebSocketContract(RoomEvent).to_frame("x") == "x"
    assert WebSocketContract(RoomEvent, frame_type="binary").to_frame("x") == b"x"


class Image(BaseModel):
    data: Base64Bytes
    size: int = Field(1, ge=0)


class Wrapped(BaseModel):
    payload: Json[Any]


class Price(BaseModel):
    cents: int

    @field_validator("cents")
    @classmethod
    def from_dollars(cls, value):
        return value * 100


class Counter(BaseModel):
    n: int
    _seen: int = 0

    def model_post_init(self, context):
        self.n += 1

    @computed_field
    @property
    def seen(self) -> int:
        return self._seen


@dataclasses.dataclass
class Doubled:
    n: int

    def __post_init__(self):
        self.n *= 2


@pytest.mark.parametrize(
    ("obj", "expected"),
    [
        (Image(data=b"aGVsbG8="), {"data": "aGVsbG8=", "size": 1}),
        (Image(data=b"ZGF0YTEyMzQ="), {"data": "ZGF0YTEyMzQ=", "size": 1}),  # decodes twice
        (Wrapped(payload='{"a": 1}'), {"payload": {"a": 1}}),
        (Price(cents=1), {"cents": 100}),
        (mutated(Counter(n=1), _seen=7), {"n": 2, "seen": 7}),
        (Doubled(1), {"n": 2}),
    ],
)
def test_instances_are_sent_as_they_are(obj, expected):
    """Validators that transform their input don't run a second time."""
    assert json.loads(outgoing(type(obj)).validate_outgoing(obj)) == expected
    nested = outgoing(list[type(obj)]).validate_outgoing([obj])
    assert json.loads(nested) == [expected]


def test_changed_instance_with_one_way_validator_rejected():
    image = mutated(Image(data=b"aGVsbG8="), size=-1)
    with pytest.raises(OutgoingValidationError):
        outgoing(Image).validate_outgoing(image)


class Untyped(BaseModel):
    model_config = ConfigDict(extra="allow")

    value: Any = None
    items: list = []


class NanAsNull(BaseModel):
    value: float

    @field_serializer("value", when_used="json")
    def nan_as_null(self, value):
        return None if math.isnan(value) else value


@pytest.mark.parametrize("field", ["value", "items", "extra"])
def test_non_finite_floats_rejected_in_untyped_fields(field):
    c = outgoing(Untyped)
    assert json.loads(c.validate_outgoing({field: [None, 1.5]}))[field] == [None, 1.5]
    with pytest.raises(OutgoingValidationError):
        c.validate_outgoing({field: [math.nan]})


def test_nan_serialized_as_null_on_purpose():
    assert outgoing(NanAsNull).validate_outgoing({"value": math.nan}) == '{"value":null}'


def test_untyped_bytes_next_to_null():
    class Blob(BaseModel):
        model_config = ConfigDict(ser_json_bytes="base64")

        data: Any
        note: str | None = None

    assert outgoing(Blob).validate_outgoing(Blob(data=b"\xff")) == '{"data":"_w==","note":null}'


def test_aliased_instances_with_one_way_fields():
    class Upload(BaseModel):
        blob: Base64Bytes = Field(alias="data")

    class Day(BaseModel):
        date: datetime.date = Field(alias="on")

        @field_serializer("date")
        def slashes(self, value):
            return value.strftime("%d/%m/%Y")

    out = json.loads(outgoing(Upload).validate_outgoing(Upload(data="aGk=")))
    assert out["data"].strip() == "aGk="
    day = Day(on=datetime.date(2026, 12, 22))
    assert outgoing(Day).validate_outgoing(day) == '{"on":"22/12/2026"}'


def test_invalid_model_in_an_extra_field_rejected():
    class Open(BaseModel, extra="allow"):
        pass

    with pytest.raises(OutgoingValidationError):
        outgoing(Open).validate_outgoing(Open(item=BAD_ITEM))


def test_dataclass_with_a_missing_attribute_rejected():
    point = Point(1)
    del point.x
    with pytest.raises(OutgoingValidationError):
        outgoing(Point).validate_outgoing(point)


def test_dataclass_pydantic_cannot_model():
    class Opaque:
        pass

    @dataclasses.dataclass
    class Holder:
        value: Opaque | None = None

    assert outgoing(dict[str, Any]).validate_outgoing({"a": Holder()}) == '{"a":{"value":null}}'
