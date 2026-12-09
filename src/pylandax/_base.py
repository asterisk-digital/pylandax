from __future__ import annotations

import json
import types
import typing
from functools import cache
from typing import Any, Self

from pydantic import BaseModel, ConfigDict, PrivateAttr, ValidationInfo, model_validator


FROM_LANDAX = {"from_landax": True}


class LandaxModel(BaseModel):
    # Landax adds fields between spec releases; keep them rather than failing.
    model_config = ConfigDict(extra="allow", defer_build=True, validate_assignment=True)
    # What Landax sent, so update() can send only the fields changed since.
    _landax_data: Any = PrivateAttr(default=None)

    @classmethod
    def from_landax(cls, data: Any) -> Self:
        """Validate a record Landax returned, tolerating where it contradicts the spec."""
        record = cls.model_validate(data, context=FROM_LANDAX)
        record._landax_data = data
        return record

    @model_validator(mode="before")
    @classmethod
    def _tolerate_spec_drift(cls, data: Any, info: ValidationInfo) -> Any:
        if not isinstance(data, dict):
            return data
        if not (info.context or {}).get("from_landax"):
            # Responses keep unknown fields, but a model built in code with one is a typo.
            # Assignment re-validates the whole model, extras from Landax included.
            assigning = info.field_name is not None and set(data) >= set(
                cls.model_fields
            )
            if not assigning and (unknown := sorted(set(data) - _known_names(cls))):
                raise ValueError(
                    f"{cls.__name__} has no field {', '.join(map(repr, unknown))}"
                )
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
    # Nested models are validated inside their parent before being built themselves,
    # and until then their annotations are unresolved forward references.
    if not cls.__pydantic_complete__:
        cls.model_rebuild()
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


@cache
def _known_names(cls: type[LandaxModel]) -> frozenset[str]:
    fields = cls.model_fields
    return frozenset(fields) | {f.alias for f in fields.values() if f.alias}
