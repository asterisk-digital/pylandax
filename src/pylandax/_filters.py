from __future__ import annotations

import datetime as dt
from collections.abc import Set
from decimal import Decimal
from enum import Enum
from string.templatelib import Interpolation, Template
from typing import Any
from uuid import UUID

type Filter = str | Template


def render(where: Filter) -> str:
    """Render a filter; values interpolated into a t-string become quoted Landax literals."""
    if isinstance(where, str):
        return where
    parts = []
    for part in where:
        if isinstance(part, Interpolation):
            parts.append(_interpolation(part))
        else:
            parts.append(part)
    return "".join(parts)


def _interpolation(part: Interpolation) -> str:
    # A conversion or format spec means the caller formats the value; insert it verbatim.
    if part.conversion or part.format_spec:
        value = part.value
        if part.conversion == "r":
            value = repr(value)
        elif part.conversion == "s":
            value = str(value)
        elif part.conversion == "a":
            value = ascii(value)
        return format(value, part.format_spec)
    return literal(part.value)


def literal(value: Any) -> str:
    """A Python value as a Landax filter literal, e.g. "O'Brien" -> 'O''Brien'."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, Enum):
        return literal(value.value)
    if isinstance(value, (int, float, Decimal)):
        return str(value)
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, dt.datetime):
        if value.tzinfo is None:
            raise ValueError(
                f"naive datetime {value} in filter; use an aware one, e.g. datetime.now(UTC)"
            )
        return value.isoformat()
    if isinstance(value, dt.date):
        return value.isoformat()
    if isinstance(value, (list, tuple, Set)):
        return "(" + ",".join(literal(v) for v in value) + ")"
    raise TypeError(f"cannot use {type(value).__name__} in a Landax filter")
