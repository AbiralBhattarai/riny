"""Validation backends. Each compiles its validator once, at construction."""

from __future__ import annotations

import dataclasses
import functools
import json
import re
from collections import deque
from collections.abc import Mapping
from typing import Any, Protocol, get_args, get_origin, get_type_hints

from pydantic import BaseModel, RootModel, TypeAdapter, ValidationError
from pydantic.errors import PydanticUndefinedAnnotation, PydanticUserError
from pydantic_core import CoreConfig, PydanticSerializationError, SchemaSerializer

from .errors import InvalidJSONError, SchemaValidationError

MAX_ERRORS = 10_000  # listing more than this can block the event loop for seconds


class Backend(Protocol):
    def decode(self, data: str | bytes) -> Any:
        """Parse and validate a raw JSON frame. Raises InvalidJSONError / SchemaValidationError."""
        ...

    def validate_python(self, obj: Any, *, from_attributes: bool = False) -> Any:
        """Validate an in-memory object. Raises SchemaValidationError.

        Existing model instances are re-validated, not trusted. ``from_attributes`` also
        accepts arbitrary objects, reading fields from their attributes by name.
        """
        ...

    def encode(self, obj: Any) -> bytes:
        """Serialize a validated object to JSON bytes. Raises SchemaValidationError."""
        ...


class PydanticBackend:
    def __init__(self, schema: Any) -> None:
        self.adapter: TypeAdapter[Any] = TypeAdapter(schema)

    def decode(self, data: str | bytes) -> Any:
        try:
            return self.adapter.validate_json(data)
        except ValidationError as e:
            errors = _jsonable(e)
            # A json_invalid with a loc is a bad ``pydantic.Json`` field in a well-formed frame.
            if any(err["type"] == "json_invalid" and not err["loc"] for err in errors):
                raise InvalidJSONError("Frame is not valid JSON", errors) from e
            raise SchemaValidationError("Frame failed schema validation", errors) from e

    def validate_python(self, obj: Any, *, from_attributes: bool = False) -> Any:
        try:
            if not from_attributes:
                _check_instances(obj)
            return self.adapter.validate_python(
                obj, from_attributes=from_attributes or None, by_name=from_attributes or None
            )
        except ValidationError as e:
            raise SchemaValidationError("Object failed schema validation", _jsonable(e)) from e

    def encode(self, obj: Any) -> bytes:
        try:
            data = self.adapter.dump_json(obj, by_alias=True)
            if b"null" in data:  # Pydantic writes NaN/Infinity as null: reject them instead
                kept = self._nan_serializer.to_python(obj, mode="json", warnings=False)
                json.dumps(kept, allow_nan=False)
        except (PydanticSerializationError, ValueError) as e:
            raise SchemaValidationError(
                "Object is not JSON serializable", [_error(str(e), "not_serializable")]
            ) from e
        return data

    @functools.cached_property
    def _nan_serializer(self) -> SchemaSerializer:
        """Keeps NaN in untyped fields, unlike the adapter's own. Its output is never sent."""
        # base64 can write any bytes: this must not refuse what the adapter could write.
        config = CoreConfig(ser_json_inf_nan="constants", ser_json_bytes="base64")
        return SchemaSerializer(self.adapter.core_schema, config)


class MsgspecBackend:
    def __init__(self, schema: Any) -> None:
        import msgspec

        self._msgspec = msgspec
        self._schema = schema
        self._decoder = msgspec.json.Decoder(schema)
        self._encoder = msgspec.json.Encoder()

    def decode(self, data: str | bytes) -> Any:
        ms = self._msgspec
        try:
            return self._decoder.decode(data)
        except ms.ValidationError as e:  # subclass of DecodeError, so check it first
            raise SchemaValidationError(
                "Frame failed schema validation", [_msgspec_error(e, "validation_error")]
            ) from e
        except (ms.DecodeError, RecursionError) as e:  # RecursionError: hostile deep nesting
            raise InvalidJSONError(
                "Frame is not valid JSON", [_msgspec_error(e, "json_invalid")]
            ) from e

    def validate_python(self, obj: Any, *, from_attributes: bool = False) -> Any:
        ms = self._msgspec
        try:
            converted = ms.convert(obj, self._schema, from_attributes=from_attributes)
            # convert() trusts existing Structs, so check what would actually be sent.
            self._decoder.decode(self.encode(converted))
        except ms.ValidationError as e:
            raise SchemaValidationError(
                "Object failed schema validation", [_msgspec_error(e, "validation_error")]
            ) from e
        return converted

    def encode(self, obj: Any) -> bytes:
        try:
            return self._encoder.encode(obj)
        except (self._msgspec.MsgspecError, TypeError, ValueError, RecursionError) as e:
            raise SchemaValidationError(
                "Object is not JSON serializable", [_error(str(e), "not_serializable")]
            ) from e


def select_backend(schema: Any) -> Backend:
    """msgspec if the schema involves a ``msgspec.Struct``, otherwise Pydantic."""
    try:
        import msgspec
    except ImportError:
        return PydanticBackend(schema)
    if not _involves(schema, msgspec.Struct):
        return PydanticBackend(schema)
    if _involves(schema, BaseModel):
        raise TypeError("A schema cannot mix msgspec.Struct and pydantic.BaseModel types")
    return MsgspecBackend(schema)


def _involves(tp: Any, base: type, seen: list[Any] | None = None) -> bool:
    seen = [] if seen is None else seen
    if any(tp is s for s in seen):  # already searched, e.g. a recursive type
        return False
    seen.append(tp)
    origin = get_origin(tp)
    if any(isinstance(t, type) and issubclass(t, base) for t in (tp, origin)):
        return True
    parts = list(get_args(tp))
    for t in (tp, origin):
        parts += [getattr(t, a) for a in ("__value__", "__supertype__") if hasattr(t, a)]
        # Dataclasses, typed dicts and named tuples: both backends look inside these.
        if any(hasattr(t, a) for a in ("__dataclass_fields__", "__total__", "_fields")):
            try:
                parts += get_type_hints(t).values()
            except (NameError, TypeError):  # unresolvable: the backend reports it better
                pass
    return any(_involves(part, base, seen) for part in parts)


def _check_instances(obj: Any) -> None:
    """Raise ValidationError if any model/dataclass instance in ``obj`` is no longer valid.

    Pydantic trusts existing instances, so one mutated (or built with ``model_construct``)
    into an invalid state would otherwise pass. The rebuilt copies are discarded: validators
    that transform their input have already run on the original.
    """
    if isinstance(obj, RootModel):
        _check_instances(obj.root)
        _check_instance(type(obj), obj, obj.root)
    elif isinstance(obj, BaseModel):
        state = obj.__dict__
        values = {name: state[name] for name in type(obj).model_fields if name in state}
        values.update(obj.__pydantic_extra__ or {})
        _check_instances(values)
        _check_instance(type(obj), obj, values)
    elif dataclasses.is_dataclass(obj) and not isinstance(obj, type):
        fields = [f.name for f in dataclasses.fields(obj) if f.init and hasattr(obj, f.name)]
        values = {name: getattr(obj, name) for name in fields}
        _check_instances(values)
        _check_instance(type(obj), obj, values)
    elif isinstance(obj, Mapping):
        for value in obj.values():
            _check_instances(value)
    elif isinstance(obj, (list, tuple, set, frozenset, deque)):
        for value in obj:
            _check_instances(value)


def _check_instance(cls: type, obj: Any, values: Any) -> None:
    adapter = _instance_adapter(cls)
    if adapter is None:
        return
    try:
        adapter.validate_python(values, by_alias=False, by_name=True)
    except ValidationError:
        # Base64Bytes, Json... can't read their own output back: check the JSON form instead.
        try:
            data = adapter.dump_json(obj, by_alias=False, round_trip=True, warnings=False)
        except (PydanticSerializationError, ValueError):
            data = b""
        if not data:
            raise
        adapter.validate_json(data, by_alias=False, by_name=True)


@functools.lru_cache(maxsize=128)
def _instance_adapter(cls: type) -> TypeAdapter[Any] | None:
    try:
        return TypeAdapter(cls)
    except (PydanticUserError, PydanticUndefinedAnnotation):  # not a type Pydantic can model
        return None


def _error(msg: str, type_: str, loc: list[int | str] | None = None) -> dict[str, Any]:
    return {"loc": loc or [], "msg": msg, "type": type_}


def _jsonable(e: ValidationError) -> list[dict[str, Any]]:
    if e.error_count() > MAX_ERRORS:
        return [_error(f"{e.error_count()} validation errors", "too_many_errors")]
    # Drop "input": it can be the whole (possibly huge, possibly bytes) frame.
    errors = e.errors(include_url=False, include_context=False, include_input=False)
    return [_error(err["msg"], err["type"], list(err["loc"])) for err in errors]


_MSGSPEC_PATH = re.compile(r" - at (?:`key` in )?`\$([^`]*)`$")
_MSGSPEC_PATH_PART = re.compile(r"\[(\d+|\.\.\.)\]|\.([^.\[]+)")


def _msgspec_error(e: Exception, type_: str) -> dict[str, Any]:
    """Split msgspec's "<message> - at `$.a[0].b`" into the same shape as a Pydantic error."""
    msg = str(e)
    path = _MSGSPEC_PATH.search(msg)
    if path is None:
        return _error(msg, type_)
    loc: list[int | str] = [
        int(index) if index.isdigit() else index or name
        for index, name in _MSGSPEC_PATH_PART.findall(path[1])
    ]
    return _error(msg[: path.start()], type_, loc)
