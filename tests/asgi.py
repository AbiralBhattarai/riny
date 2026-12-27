"""A strict ASGI WebSocket server stand-in.

Unlike Starlette's TestClient, and like uvicorn, it rejects any message sent after a close.
"""

from starlette.websockets import WebSocket


def endpoint_app(endpoint):
    async def app(scope, receive, send):
        await endpoint(WebSocket(scope, receive, send))

    return app


async def drive(app, frames, *, path="/ws", root_path="", client_gone=False):
    """Run ``app`` over ``frames``, then disconnect. Returns the messages it sent."""
    incoming = [{"type": "websocket.connect"}]
    for frame in frames:
        incoming.append(
            {"type": "websocket.receive", "text" if isinstance(frame, str) else "bytes": frame}
        )
    incoming.append({"type": "websocket.disconnect", "code": 1001})
    sent = []

    async def receive():
        return incoming.pop(0)

    async def send(message):
        if any(m["type"] == "websocket.close" for m in sent):
            raise RuntimeError(f"Unexpected ASGI message {message['type']!r} after websocket.close")
        if client_gone and message["type"] != "websocket.accept":
            raise OSError("client disconnected")
        sent.append(message)

    scope = {
        "type": "websocket",
        "path": path,
        "root_path": root_path,
        "headers": [],
        "query_string": b"",
        "subprotocols": [],
    }
    await app(scope, receive, send)
    return sent
