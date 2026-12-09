from __future__ import annotations

import datetime as dt
from collections.abc import Iterable, Mapping
from decimal import Decimal
from enum import Enum
from string.templatelib import Interpolation, Template
from typing import Any
from uuid import UUID

# Only t-strings: an f-string would splice values in unquoted.
type Filter = Template


def render(where: Filter) -> str:
    """Render a t-string filter; interpolated values become quoted Landax literals."""
    if not isinstance(where, Template):
        raise TypeError(
            f'where= takes a t-string, e.g. t"Subject eq {{name}}", not {type(where).__name__}'
        )
    parts = []
    for part in where:
        if isinstance(part, Interpolation):
            parts.append(_interpolation(part))
        else:
            parts.append(part)
    return "".join(parts)


def _interpolation(part: Interpolation) -> str:
    if part.conversion:
        raise ValueError(
            f"!{part.conversion} in a filter doesn't quote for Landax; drop it to get a quoted literal"
        )
    if part.format_spec:
        if isinstance(part.value, str):
            raise ValueError(
                "format specs on strings skip quoting; pass the string as-is"
            )
        # The caller chose the exact text, e.g. {day:%d.%m.%Y}.
        return format(part.value, part.format_spec)
    return literal(part.value)


def literal(value: Any) -> str:
    """A Python value as a Landax filter literal, e.g. "O'Brien" -> 'O''Brien'."""
    if value is None:
        return "null"
    if isinstance(value, Template):
        return render(value)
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
    if isinstance(value, Iterable) and not isinstance(value, (bytes, Mapping)):
        return "(" + ",".join(literal(v) for v in value) + ")"
    raise TypeError(f"cannot use {type(value).__name__} in a Landax filter")
