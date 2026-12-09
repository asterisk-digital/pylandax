import datetime as dt
from enum import Enum
from uuid import UUID

import pytest

from pylandax._filters import render


class Status(Enum):
    OPEN = 3


def test_plain_strings_are_rejected():
    with pytest.raises(TypeError, match="t-string"):
        render("IsClosed eq false")  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("O'Brien", "'O''Brien'"),
        (True, "true"),
        (None, "null"),
        (42, "42"),
        (1.5, "1.5"),
        (Status.OPEN, "3"),
        (
            UUID("8ceb46df-4d5a-5440-8491-c6d93f7960ee"),
            "8ceb46df-4d5a-5440-8491-c6d93f7960ee",
        ),
        (dt.date(2026, 1, 2), "2026-01-02"),
        (dt.datetime(2026, 1, 2, 3, 4, 5, tzinfo=dt.UTC), "2026-01-02T03:04:05+00:00"),
        (["a", "b'c"], "('a','b''c')"),
        ((1, 2), "(1,2)"),
        ([], "()"),
    ],
)
def test_interpolated_values_become_literals(value, expected):
    assert render(t"X eq {value}") == f"X eq {expected}"


def test_format_spec_inserts_the_formatted_value_verbatim():
    day = dt.date(2026, 1, 2)
    assert render(t"Tag1 eq '{day:%d.%m.%Y}'") == "Tag1 eq '02.01.2026'"


def test_naive_datetimes_are_rejected():
    with pytest.raises(ValueError, match="naive datetime"):
        render(t"ChangedDateTime gt {dt.datetime(2026, 1, 1)}")


def test_unsupported_types_are_rejected():
    with pytest.raises(TypeError, match="object"):
        render(t"X eq {object()}")


def test_conversions_and_string_format_specs_are_rejected():
    name = "O'Brien"
    with pytest.raises(ValueError, match="!r"):
        render(t"A eq {name!r}")
    with pytest.raises(ValueError, match="format specs on strings"):
        render(t"A eq {name:>10}")


def test_templates_compose_and_iterables_become_lists():
    inner = t"A eq {'x'}"
    assert (
        render(t"({inner}) and B in {(i for i in [1, 2])}")
        == "(A eq 'x') and B in (1,2)"
    )
