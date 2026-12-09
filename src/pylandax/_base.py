from __future__ import annotations

import json
import types
import typing
from functools import cache
from typing import Any

from pydantic import BaseModel, ConfigDict, model_validator


class LandaxModel(BaseModel):
    # Landax adds fields between spec releases; keep them rather than failing.
    model_config = ConfigDict(extra="allow", defer_build=True)

    @model_validator(mode="before")
    @classmethod
    def _tolerate_spec_drift(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        kinds = _field_kinds(cls)
        fixed = None
        for key, value in data.items():
            kind = kinds.get(key)
            if kind is None or value is None:
                continue
            new = _coerce(kind, value)
            if new is not value:
                fixed = fixed if fixed is not None else dict(data)
                fixed[key] = new
        return data if fixed is None else fixed

    def __repr_args__(self):
        return [(k, v) for k, v in super().__repr_args__() if v is not None]


def _coerce(kind: str, value: Any) -> Any:
    # The API returns these shapes where the spec promises otherwise.
    if kind == "str" and not isinstance(value, str):
        if isinstance(value, (dict, list, bool)):
            return json.dumps(value, ensure_ascii=False)
        return str(value)
    if kind == "list" and value == "":
        return []
    if kind == "dict" and value in ("", []):
        return {}
    if kind == "model" and value in ("", []):
        return None
    return value


@cache
def _field_kinds(cls: type[LandaxModel]) -> dict[str, str]:
    kinds = {}
    for name, field in cls.model_fields.items():
        kind = _kind(field.annotation)
        if kind:
            kinds[name] = kind
    return kinds


def _kind(annotation: Any) -> str | None:
    if (
        isinstance(annotation, (types.UnionType,))
        or typing.get_origin(annotation) is typing.Union
    ):
        options = [a for a in typing.get_args(annotation) if a is not type(None)]
        return _kind(options[0]) if len(options) == 1 else None
    origin = typing.get_origin(annotation) or annotation
    if origin is str:
        return "str"
    if origin is list:
        return "list"
    if origin is dict:
        return "dict"
    if isinstance(origin, type) and issubclass(origin, LandaxModel):
        return "model"
    return None


class Projection(LandaxModel):
    """Base for the shape you want back from a query; pass the class as `select=`."""

    model_config = ConfigDict(extra="ignore")
