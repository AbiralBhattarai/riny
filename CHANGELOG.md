# Changelog

## 0.1.2 (2026-12-28)

- Add the logo to the README. No code changes.

## 0.1.1 (2026-12-27)

- Add links to the homepage, issues and changelog on PyPI. No code changes.

## 0.1.0 (2026-12-27)

First release.

- `validate_stream`: typed, validated messages from Starlette/FastAPI, websockets and aiohttp
  sockets, or from any async iterable of raw frames.
- `RinyMiddleware` and `receive_model`: validate frames before a Starlette/FastAPI endpoint sees
  them, including mounted apps and templated paths.
- `stream_dependency`: the same stream as a FastAPI dependency.
- `validated_subscription`: validate what Strawberry subscriptions yield.
- `WebSocketContract` and `send_model`: incoming and outgoing schemas, frame type and size limits.
  Outgoing model instances are validated again before they are sent.
- Error policies `ERROR_ENVELOPE`, `DROP` and `CLOSE`, with size-capped error envelopes, an
  `on_invalid` hook and an optional `max_invalid_frames` limit.
- Pydantic (2.11+) and msgspec backends.
