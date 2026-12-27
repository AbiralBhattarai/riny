from typing import Annotated, Literal

from pydantic import BaseModel, Field


class ChatMessage(BaseModel):
    type: Literal["chat"] = "chat"
    room: str
    text: str


class PresenceUpdate(BaseModel):
    type: Literal["presence"] = "presence"
    user_id: str
    status: str


RoomEvent = Annotated[ChatMessage | PresenceUpdate, Field(discriminator="type")]

CHAT = '{"type": "chat", "room": "lobby", "text": "hi"}'
PRESENCE = '{"type": "presence", "user_id": "u1", "status": "online"}'
MISSING_FIELD = '{"type": "chat", "room": "lobby"}'
UNKNOWN_TAG = '{"type": "nope"}'
BAD_JSON = '{"type": "chat", "room":'
