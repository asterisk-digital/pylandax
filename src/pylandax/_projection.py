from __future__ import annotations

import difflib
import types
import typing
from functools import cache
from typing import Any

from . import models
from ._base import LandaxModel


@cache
def compile_projection(
    projection: type[LandaxModel], source: type[LandaxModel]
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """The `select` and `expand` paths that fetch exactly the fields `projection` declares."""
    select: list[str] = []
    expand: list[str] = []
    _walk(projection, source, "", select, expand)
    return tuple(select), tuple(expand)


def related_model(source: type[LandaxModel], relation: str) -> type[LandaxModel] | None:
    _built(source)
    field = source.model_fields.get(relation)
    target = model_in(field.annotation) if field else None
    return read_model(target) if target else None


def read_model(model: type[LandaxModel]) -> type[LandaxModel]:
    return getattr(models, f"{model.__name__}WithRelations", model)


def relations(source: type[LandaxModel]) -> set[str]:
    base = getattr(models, source.__name__.removesuffix("WithRelations"), None)
    if base is None or base is source:
        return set()
    return set(source.model_fields) - set(base.model_fields)


def model_in(annotation: Any) -> type[LandaxModel] | None:
    """The LandaxModel inside `X | None`, `list[X]` and similar, if any."""
    if isinstance(annotation, type) and issubclass(annotation, LandaxModel):
        return annotation
    if isinstance(annotation, types.UnionType) or typing.get_origin(annotation) in (
        typing.Union,
        list,
        typing.Annotated,
    ):
        for arg in typing.get_args(annotation):
            found = model_in(arg)
            if found:
                return found
    return None


def _walk(
    projection: type[LandaxModel],
    source: type[LandaxModel],
    prefix: str,
    select: list[str],
    expand: list[str],
) -> None:
    _built(projection)
    _built(source)
    linked = relations(source)
    for name, field in projection.model_fields.items():
        api = field.alias or name
        if api not in source.model_fields:
            close = difflib.get_close_matches(api, list(source.model_fields), n=1)
            hint = f"; did you mean {close[0]!r}?" if close else ""
            owner = source.__name__.removesuffix("WithRelations")
            raise ValueError(
                f"{projection.__name__}.{name}: {owner} has no field {api!r}{hint}"
            )
        path = prefix + api
        if api not in linked:
            select.append(path)
            continue
        expand.append(path)
        target = model_in(source.model_fields[api].annotation)
        nested = model_in(field.annotation)
        if target is None or nested is None or nested.__module__ == models.__name__:
            select.append(f"{path}/*")
        else:
            _walk(nested, read_model(target), path + "/", select, expand)


def _built(model: type[LandaxModel]) -> None:
    if not model.__pydantic_complete__:
        model.model_rebuild()
