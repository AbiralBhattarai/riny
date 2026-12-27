# riny { .hidden-title }

![riny](assets/wordmark-light.svg#only-light){ .wordmark }
![riny](assets/wordmark-dark.svg#only-dark){ .wordmark }

**Typed, validated WebSocket messages for async Python.**
{ .tagline }

FastAPI validates your HTTP bodies. On a WebSocket you get a raw string, and parsing, dispatching,
error replies and close codes are up to you. riny does that part: declare your messages once, and
your handler only ever sees valid, typed models.

```python
async for event in validate_stream(ws, RoomEvent):
    match event:
        case ChatMessage(room=room, text=text):
            ...
        case PresenceUpdate(user_id=user_id):
            ...
```

```bash
pip install riny
```

[Get started](#getting-started){ .md-button .md-button--primary }
[API reference](#api-reference){ .md-button }

## Why riny

- **One API, several frameworks:** [FastAPI and Starlette](#fastapi-and-starlette),
  [websockets](#websockets), [aiohttp](#aiohttp) and
  [Strawberry GraphQL](#strawberry-graphql).
- **You choose what happens to bad frames:** reply with an error, skip them, or
  [close the socket](#handling-invalid-frames).
- **Checks both directions:** catch your server's own malformed messages
  [before they go out](#sending-messages).
- **Fast:** validators are compiled once and read the raw frame directly. That is about
  [twice as fast](#benchmarks) as `json.loads` plus `model_validate`, and msgspec is supported if
  you need more.
- **Small and typed:** Pydantic is the only required dependency, and riny ships its type hints.

Requires Python 3.10+. riny is in alpha, so the API may still change.

## Getting started

### Install

```bash
pip install riny
```

It works with the frameworks you already have installed. To install a supported version of one along
with riny, name it as an extra, such as `pip install "riny[fastapi]"`:

| Extra | Installs |
|---|---|
| `fastapi` | FastAPI 0.100+ |
| `starlette` | Starlette 0.27+ |
| `websockets` | websockets 13+ |
| `aiohttp` | aiohttp 3.9+ |
| `strawberry` | Strawberry GraphQL 0.220+ |
| `msgspec` | msgspec 0.18+, an optional faster backend |
| `all` | All of the above |

### Quick start

```bash
pip install "riny[fastapi]" uvicorn websockets
```

Save this as `main.py`:

```python
from typing import Annotated, Literal

from fastapi import FastAPI, WebSocket
from pydantic import BaseModel, Field

from riny import validate_stream


class ChatMessage(BaseModel):
    type: Literal["chat"] = "chat"
    room: str
    text: str


class PresenceUpdate(BaseModel):
    type: Literal["presence"] = "presence"
    user_id: str
    status: str


RoomEvent = Annotated[ChatMessage | PresenceUpdate, Field(discriminator="type")]

app = FastAPI()


@app.websocket("/ws")
async def rooms(ws: WebSocket):
    await ws.accept()
    async for event in validate_stream(ws, RoomEvent):
        match event:
            case ChatMessage(room=room, text=text):
                await ws.send_text(f"{room}: {text}")
            case PresenceUpdate(user_id=user_id, status=status):
                await ws.send_text(f"{user_id} is {status}")
```

Start it with `uvicorn main:app`, then connect from another terminal with
`python -m websockets ws://localhost:8000/ws` and type some messages:

```text
> {"type": "chat", "room": "lobby", "text": "hi"}
< lobby: hi
> {"type": "chat", "room": "lobby"}
< {"type": "error", "code": "validation_error", "message": "Frame failed schema validation", "errors": [{"loc": ["chat", "text"], "msg": "Field required", "type": "missing"}]}
> {"type": "presence", "user_id": "ada", "status": "online"}
< ada is online
```

The bad message never reached your code, the client was told what was wrong, and the connection
stayed open. The loop ends by itself when the client disconnects.

The examples in the other sections reuse these models.

## Frameworks

### FastAPI and Starlette

There are three ways to use riny here. Start with `validate_stream`:

| Use | When |
|---|---|
| [`validate_stream`](#validate_stream) | You are writing the endpoint and want typed messages |
| [`stream_dependency`](#stream_dependency) | You want the same as a FastAPI dependency |
| [`RinyMiddleware`](#rinymiddleware) | You want to protect existing endpoints without changing them |

#### validate_stream

Iterate over the socket in the endpoint. Call `accept()` before you iterate:

```python
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from riny import validate_stream

app = FastAPI()

@app.websocket("/ws/stream")
async def rooms_stream(ws: WebSocket):
    await ws.accept()
    try:
        async for event in validate_stream(ws, RoomEvent):
            await ws.send_text(f"got a {event.type} event")
    except WebSocketDisconnect:
        pass  # the client left while you were replying
```

When the loop ends by itself the socket is already closed, so don't close it again. If you `break`
out, close it yourself.

If the client leaves while you are replying, the send raises `WebSocketDisconnect` (`OSError` on
older Starlette versions). Catch it, or the server logs a traceback.

#### stream_dependency

This does the same as a FastAPI dependency. It takes the same arguments as
`validate_stream`, apart from the socket:

```python
from fastapi import Depends
from riny import stream_dependency

@app.websocket("/ws/dependency")
async def rooms_dependency(ws: WebSocket, events=Depends(stream_dependency(RoomEvent))):
    await ws.accept()
    async for event in events:
        ...
```

#### RinyMiddleware

The middleware adds validation to existing endpoints without changing them. Invalid frames
never reach the endpoint, and `receive_text()` and `receive_json()` work as before. To get the parsed
model instead, use `receive_model`:

```python
from fastapi import WebSocketDisconnect
from riny import RinyMiddleware, receive_model

app.add_middleware(RinyMiddleware, routes={"/ws/rooms/{room}": RoomEvent}, on_error="close")

@app.websocket("/ws/rooms/{room}")
async def guarded_room(ws: WebSocket, room: str):
    await ws.accept()
    try:
        while True:
            event = await receive_model(ws)
            ...
    except WebSocketDisconnect:
        pass  # the client left, or the middleware closed the socket
```

!!! warning
    Sockets on paths that match no entry in `routes` are **not validated**. Paths are matched the way
    Starlette does it: relative to where the app is mounted, with templates such as `"/ws/{room}"`.

After the middleware closes a socket, the endpoint's own `close()` does nothing, and its sends raise
`WebSocketDisconnect` (`OSError` on older Starlette versions).

### websockets

```python
import asyncio
from websockets.asyncio.server import serve
from riny import validate_stream

async def handler(conn):
    async for event in validate_stream(conn, RoomEvent):
        await conn.send(f"got a {event.type} event")

async def main():
    async with serve(handler, "localhost", 8765) as server:
        await server.serve_forever()

if __name__ == "__main__":
    asyncio.run(main())
```

Use the library's asyncio API, as above. Its sync connections are not supported.

### aiohttp

```python
from aiohttp import web
from riny import validate_stream

async def handler(request):
    ws = web.WebSocketResponse()
    await ws.prepare(request)
    async for event in validate_stream(ws, RoomEvent):
        await ws.send_str(f"got a {event.type} event")
    return ws

app = web.Application()
app.add_routes([web.get("/ws", handler)])
```

### Strawberry GraphQL

Strawberry reads the socket itself, so a resolver must **not** read raw frames from
`info.context["websocket"]`: the two readers would take frames from each other. Use riny to check
what your subscription yields:

```python
from collections.abc import AsyncGenerator

import strawberry
from riny import validated_subscription

@strawberry.type
class Chat:
    room: str
    text: str

@strawberry.type
class Subscription:
    @strawberry.subscription
    @validated_subscription(ChatMessage)  # goes below @strawberry.subscription
    async def chats(self) -> AsyncGenerator[Chat, None]:
        yield Chat(room="lobby", text="hi")
```

An invalid value raises `OutgoingValidationError` and ends the subscription. Pass `on_error="drop"`
to skip it instead. `on_invalid` is an async function called with `(err, value)` in both cases.

Strawberry objects, and lists of them, are checked by their attributes and yielded unchanged. Dicts
and models are yielded as the validated model. If the schema is a union such as `RoomEvent`, the
Strawberry type needs the tag field too (`type: str = "chat"`).

If the subscription reads raw frames from a queue or pub/sub channel, validate those with
[`validate_stream`](#queues-and-pubsub).

### Clients

`validate_stream` and `send_model` also work with the client connections of websockets
(`connect(...)`) and aiohttp (`session.ws_connect(...)`):

```python
from websockets.asyncio.client import connect
from riny import validate_stream

async def listen():
    async with connect("ws://localhost:8765") as conn:
        async for event in validate_stream(conn, RoomEvent, on_error="drop"):
            print(event)
```

Without `on_error="drop"`, riny sends its error replies to the server, which may not expect them.

### Queues and pub/sub

The source can be any async iterable of `str` or `bytes` frames:

```python
import contextlib
from riny import validate_stream

async def consume(channel):
    async with contextlib.aclosing(validate_stream(channel, RoomEvent)) as events:
        async for event in events:
            ...
```

Such a source can't reply, so the default policy skips bad frames, and `"close"` ends the stream.
`aclosing` matters if you `break` out early: it closes an async generator source right away. If the
loop runs to the end, riny does that for you.

## Sending messages

Give a `WebSocketContract` an `outgoing` schema, and `send_model` checks each message before it
sends it:

```python
from riny import WebSocketContract, send_model, validate_stream

contract = WebSocketContract(incoming=RoomEvent, outgoing=RoomEvent)

async def echo(ws):
    async for event in validate_stream(ws, contract=contract):
        await send_model(ws, contract, event)
```

If a message doesn't match, `send_model` raises `OutgoingValidationError` and nothing is sent: that
is a bug in the server, not in the client. It works with every supported socket, server or client,
and writes field aliases.

### In the middleware

Use the contract as the route's value, such as
`routes={"/ws/rooms": contract}`. It then also checks what the endpoint sends with `send_text`,
`send_json` and so on. riny's own error replies are exempt.

### From other tasks

You can send while `validate_stream` is receiving:

```python
import asyncio

async def handler(conn):
    async def push():
        async for message in broadcast():
            await send_model(conn, contract, message)

    task = asyncio.create_task(push())
    try:
        async for event in validate_stream(conn, contract=contract):
            ...
    finally:
        task.cancel()
```

Only one reader is allowed, so don't call the socket's own receive methods while you iterate.

## Handling invalid frames

### Policies

`on_error` sets what happens to an invalid frame. Use the enum or its string value:

| `on_error` | What happens |
|---|---|
| `ErrorPolicy.ERROR_ENVELOPE`, `"error_envelope"` (default) | Send a JSON error and keep the socket open |
| `ErrorPolicy.DROP`, `"drop"` | Skip the frame without telling the client |
| `ErrorPolicy.CLOSE`, `"close"` | Close the socket with the code for that error |

### Hooks and limits

`validate_stream`, `stream_dependency` and `RinyMiddleware` also take these options:

| Option | What it does |
|---|---|
| `on_invalid` | Async function called with `(err, frame)` for every invalid frame, under any policy. Use it for logging and metrics. If it raises, the exception is logged and the policy still applies. |
| `max_invalid_frames` | How many invalid frames to allow per connection. One more closes the socket with code 1008, under any policy. No limit by default. |
| `error_formatter` | Function that takes `err` and returns your own error reply as a dict. To extend the default one, start from `default_error_formatter(err)`. |

```python
from riny import validate_stream

async def log_invalid(err, frame):
    print(f"rejected a frame: {err.code} {err.errors}")

async def strict(ws):
    async for event in validate_stream(
        ws, RoomEvent, on_invalid=log_invalid, max_invalid_frames=5
    ):
        ...
```

### Errors

`err` is one of these, all subclasses of `WebSocketContractError`:

| Problem | Exception | `err.code` | `err.close_code` |
|---|---|---|---|
| Malformed JSON | `InvalidJSONError` | `invalid_json` | 1007 |
| Doesn't match the schema | `SchemaValidationError` | `validation_error` | 1008 |
| Text instead of binary, or the reverse | `UnsupportedFrameError` | `unsupported_frame` | 1003 |
| Larger than `max_frame_bytes` | `FrameTooLargeError` | `frame_too_large` | 1009 |

`err.message` is a short summary. For JSON and schema errors, `err.errors` lists the details as dicts
with `loc`, `msg` and `type`. It is empty for the other two.

## Contracts

A `WebSocketContract` holds the schemas and limits of one socket:

```python
from riny import WebSocketContract

contract = WebSocketContract(
    incoming=RoomEvent,
    outgoing=RoomEvent,      # optional
    frame_type="text",       # "any" (default), "text" or "binary"
    max_frame_bytes=64_000,  # default: 1 MiB
)
```

Pass it to `validate_stream` as `contract=`, or use it as a route in `RinyMiddleware`. If you don't
need `outgoing`, you can pass the schema, `frame_type` and `max_frame_bytes` straight to
`validate_stream`. With `frame_type="binary"`, riny also replies in binary frames.

Define schemas at module level. An `Annotated[...]` written inside a handler is a new schema each
time, and is compiled again on every call.

### Without a socket

A contract also works on its own, in tests or with a framework riny doesn't support:

```python
raw = '{"type": "chat", "room": "lobby", "text": "hi"}'

event = contract.validate_incoming(raw)   # the model, or raises a WebSocketContractError
text = contract.validate_outgoing(event)  # JSON text, or raises OutgoingValidationError
contract.check_outgoing_frame(text)       # the same check for text that is already JSON
```

### Type checking

With a plain model class, events are typed: `validate_stream(ws, ChatMessage)` yields `ChatMessage`.
Type checkers can't infer a union, so annotate the contract:

```python
contract: WebSocketContract[RoomEvent] = WebSocketContract(RoomEvent)
```

`receive_model` returns `Any`.

### msgspec

Pass `msgspec.Struct` types instead of Pydantic models, and riny switches to msgspec:

```python
import msgspec

class Join(msgspec.Struct, tag_field="type", tag="join"):
    room: str

class Leave(msgspec.Struct, tag_field="type", tag="leave"):
    room: str

membership = WebSocketContract(Join | Leave)
```

A union can't mix Structs and Pydantic models. msgspec stops at the first problem in a frame, so
`err.errors` has one entry.

## Production

### Before you deploy

**Limit frame sizes in the server too.** riny checks `max_frame_bytes` after the whole frame has
arrived. To bound memory, also set the server's own limit: uvicorn `--ws-max-size` (default 16 MiB),
websockets `max_size` (1 MiB) or aiohttp `max_msg_size` (4 MiB).

**Lower `max_frame_bytes` if untrusted clients can send lists.** A 1 MiB frame can hold hundreds of
thousands of invalid items. Pydantic then blocks the event loop for about 40 ms with `list[int]`, or
up to about 450 ms with a list of a four-way union.

**Cap the size of your own error replies.** The default one lists at most 10 errors, then adds
`"truncated": true`, and shortens long values. A custom `error_formatter` gets all of `err.errors`,
and a 30 KB frame can cause 10,000 of them. Above that, the list is a single `too_many_errors` entry.

**Use uvicorn 0.27 or later.** Older versions raise errors of their own when a client disconnects,
and neither Starlette nor riny catches them.

**Avoid `"close"` and `max_invalid_frames` on Daphne.** It only accepts close codes 1000 and
3000–4999, so the connection ends with 1011 and the endpoint gets an exception.

**Watch the `riny` logger.** It reports `on_invalid` hooks that raise, and aiohttp connections that
end in an error, such as a frame over `max_msg_size`.

### Finer points

- **Timeouts:** you can put one on a single read, such as `asyncio.wait_for(anext(stream), 30)`, and
  keep using the stream. `receive_model` allows this too. The exception is a stream whose source is
  an async generator: a timeout ends both.
- **Model instances are checked again when sent,** so one that became invalid after you created it
  is caught. This is only a check, and the original object is what gets sent: an `int` field changed
  to `"5"` passes and sends `"5"`.
- **Custom validators run again** on the values they produced. If they reject those, riny checks the
  model's JSON form, and refuses the model only if that fails too.
- **Schemas that can't read their own output,** for example with a `serialization_alias` or a
  required `exclude=True` field, fail the middleware's outgoing check. Send those with `send_model`
  and the route's own contract.
- **NaN and infinity** don't exist in JSON, so outgoing objects that contain them are rejected, with
  two exceptions. msgspec writes them as `null`, so a `float | None` field sends `null`. Pydantic
  accepts `NaN` and `Infinity` in raw JSON, which covers incoming frames and frames the middleware
  checks. To reject those in float fields, set `allow_inf_nan=False` in the model's config.

## API reference

Everything here is imported from `riny`.

::: riny.validate_stream

::: riny.stream_dependency

::: riny.RinyMiddleware

::: riny.receive_model

::: riny.send_model

::: riny.validated_subscription

::: riny.WebSocketContract

::: riny.ErrorPolicy

::: riny.default_error_formatter

::: riny.WebSocketContractError

::: riny.InvalidJSONError

::: riny.SchemaValidationError

::: riny.UnsupportedFrameError

::: riny.FrameTooLargeError

::: riny.OutgoingValidationError

## Benchmarks

Time to validate one 245-byte frame, compared with hand-written code:

| Approach | Median | Relative |
|---|---|---|
| riny with msgspec | 0.46 µs | 4.5× faster |
| riny with Pydantic | 1.0 µs | 2× faster |
| `json.loads` + `model_validate` | 2.1 µs | 1× |
| New `TypeAdapter` for every frame | 60 µs | 29× slower |

Measured on Apple Silicon with CPython 3.12. Your times will differ, so run it yourself:

```bash
uv run pytest benchmarks --benchmark-only
```
