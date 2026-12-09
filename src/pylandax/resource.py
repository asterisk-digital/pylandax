from __future__ import annotations

import builtins
from collections.abc import Iterator, Mapping, Sequence
from typing import TYPE_CHECKING, Any, overload

from . import models
from ._base import LandaxModel
from ._filters import Filter, render
from .exceptions import LandaxNotFoundError

if TYPE_CHECKING:
    from .client import Client

type Fields = str | Sequence[str]


def _join(value: Fields | None) -> str | None:
    if value is None or isinstance(value, str):
        return value
    return ",".join(value)


def query(
    *,
    where: Filter | None = None,
    select: Fields | None = None,
    expand: Fields | None = None,
    order_by: str | None = None,
    top: int | None = None,
    skip: int | None = None,
    with_id: bool = False,
    **extra: Any,
) -> dict[str, Any]:
    if with_id and select is not None:
        select = _with_id(select)
    params = {
        "filter": render(where) if where is not None else None,
        "select": _join(select),
        "expand": _join(expand),
        "orderBy": order_by,
        "top": top,
        "skip": skip,
        **extra,
    }
    return {k: v for k, v in params.items() if v is not None}


def _with_id(select: Fields) -> builtins.list[str]:
    fields = [
        f.strip() for f in (select.split(",") if isinstance(select, str) else select)
    ]
    return fields if "Id" in fields or "*" in fields else ["Id", *fields]


def _has_id(model: type[LandaxModel] | None) -> bool:
    field = model.model_fields.get("Id") if model else None
    return field is not None and field.is_required()


def _model_for(data_model: str | None) -> type[LandaxModel] | None:
    if not data_model:
        return None
    return getattr(models, f"{data_model}WithRelations", None) or getattr(
        models, data_model, None
    )


def _dump(item: LandaxModel | Mapping[str, Any]) -> dict[str, Any]:
    if isinstance(item, LandaxModel):
        return item.model_dump(mode="json", exclude_unset=True)
    return dict(item)


class Resource[M: LandaxModel, R: LandaxModel]:
    """One Landax resource, e.g. Incidents. `M` is the writable model, `R` the model returned by reads."""

    def __init__(
        self, client: Client, path: str, model: type[M], read_model: type[R]
    ) -> None:
        self.client = client
        self.path = path
        self.model = model
        self.read_model = read_model

    def __repr__(self) -> str:
        return f"<Resource {self.path}>"

    def iter(
        self,
        *,
        where: Filter | None = None,
        select: Fields | None = None,
        expand: Fields | None = None,
        order_by: str | None = None,
        top: int | None = None,
        skip: int | None = None,
    ) -> Iterator[R]:
        """Yield matching records, fetching pages as needed. Stops after `top` records."""
        params = query(
            where=where,
            select=select,
            expand=expand,
            order_by=order_by,
            top=top,
            skip=skip,
            with_id=_has_id(self.read_model),
        )
        for row in self._rows(self.path, params, limit=top):
            yield self.read_model.model_validate(row)

    def list(
        self,
        *,
        where: Filter | None = None,
        select: Fields | None = None,
        expand: Fields | None = None,
        order_by: str | None = None,
        top: int | None = None,
        skip: int | None = None,
    ) -> builtins.list[R]:
        """All matching records, e.g. `client.incidents.list(where=t"IsClosed eq {False}", select=["Subject"])`."""
        return list(
            self.iter(
                where=where,
                select=select,
                expand=expand,
                order_by=order_by,
                top=top,
                skip=skip,
            )
        )

    def first(
        self,
        *,
        where: Filter | None = None,
        select: Fields | None = None,
        expand: Fields | None = None,
        order_by: str | None = None,
    ) -> R | None:
        return next(
            self.iter(
                where=where, select=select, expand=expand, order_by=order_by, top=1
            ),
            None,
        )

    def count(self, *, where: Filter | None = None) -> int:
        params = query(where=where, select="Id", top=1, inlineCount="allpages")
        return self.client.http.request("GET", self.path, params=params).json()["count"]

    def get(
        self,
        entity_id: int,
        *,
        select: Fields | None = None,
        expand: Fields | None = None,
    ) -> R | None:
        """One record by id, or None if it doesn't exist."""
        try:
            response = self.client.http.request(
                "GET",
                f"{self.path}({entity_id})",
                params=query(
                    select=select, expand=expand, with_id=_has_id(self.read_model)
                ),
            )
        except LandaxNotFoundError:
            return None
        return self.read_model.model_validate(response.json())

    def create(self, item: M | Mapping[str, Any]) -> R:
        """Create a record from a model or a dict of fields; returns the stored record."""
        response = self.client.http.request("POST", self.path, json=_dump(item))
        return self.read_model.model_validate(response.json())

    def update(self, entity_id: int, changes: M | Mapping[str, Any]) -> R | None:
        """Update a record. Only fields set on the model (or present in the dict) are sent."""
        response = self.client.http.request(
            "PUT", f"{self.path}({entity_id})", json=_dump(changes)
        )
        if response.status_code == 204 or not response.content:
            return None
        return self.read_model.model_validate(response.json())

    def delete(self, entity_id: int) -> None:
        self.client.http.request("DELETE", f"{self.path}({entity_id})")

    @overload
    def related[T: LandaxModel](
        self,
        entity_id: int,
        relation: str,
        *,
        where: Filter | None = None,
        of: type[T],
        select: Fields | None = None,
        expand: Fields | None = None,
        order_by: str | None = None,
        top: int | None = None,
    ) -> builtins.list[T]: ...

    @overload
    def related(
        self,
        entity_id: int,
        relation: str,
        *,
        where: Filter | None = None,
        of: None = None,
        select: Fields | None = None,
        expand: Fields | None = None,
        order_by: str | None = None,
        top: int | None = None,
    ) -> builtins.list[LandaxModel]: ...

    def related(
        self,
        entity_id: int,
        relation: str,
        *,
        where: Filter | None = None,
        of: type[LandaxModel] | None = None,
        select: Fields | None = None,
        expand: Fields | None = None,
        order_by: str | None = None,
        top: int | None = None,
    ) -> builtins.list[Any]:
        """Records linked through a relation, e.g. `client.customers.related(1, "ContactPersons", of=ContactPerson)`.

        Without `of`, records are typed from the model name Landax reports.
        """
        params = query(
            where=where,
            select=select,
            expand=expand,
            order_by=order_by,
            top=top,
            with_id=of is None or _has_id(of),
        )
        path = f"{self.path}({entity_id})/{relation}"
        return list(self._rows(path, params, limit=top, model=of, typed=of is None))

    def action(
        self,
        name: str,
        method: str = "GET",
        entity_id: int | None = None,
        **kwargs: Any,
    ) -> Any:
        """Call a custom endpoint, e.g. `action("GetApproximateCountOfRecords")`. Returns `value` from JSON responses."""
        path = (
            f"{self.path}({entity_id})/{name}"
            if entity_id is not None
            else f"{self.path}/{name}"
        )
        response = self.client.http.request(method, path, **kwargs)
        if "json" not in response.headers.get("Content-Type", ""):
            return response.content
        body = response.json()
        return body.get("value", body) if isinstance(body, dict) else body

    def _rows(
        self,
        path: str,
        params: dict[str, Any],
        limit: int | None = None,
        model: type[LandaxModel] | None = None,
        typed: bool = False,
    ) -> Iterator[Any]:
        yielded = 0
        response = self.client.http.request("GET", path, params=params)
        while True:
            body = response.json()
            rows = body.get("value") or []
            row_model = model
            if typed:
                row_model = _model_for(body.get("dataModel")) or LandaxModel
            for row in rows:
                if limit is not None and yielded >= limit:
                    return
                yield row_model.model_validate(row) if row_model else row
                yielded += 1
            if not rows:
                return
            if body.get("nextLink"):
                response = self.client.http.request("GET", body["nextLink"])
            elif body.get("hasMore"):
                # Linked-document endpoints page by offset instead of nextLink.
                offset = body.get("skip", 0) + len(rows)
                response = self.client.http.request(
                    "GET",
                    path,
                    params={
                        **params,
                        "skip": offset,
                        "top": body.get("top", len(rows)),
                    },
                )
            else:
                return


class LinkedDocumentsResource[M: LandaxModel, R: LandaxModel](Resource[M, R]):
    """A resource whose records can have documents linked to them."""

    def linked_documents(
        self, entity_id: int
    ) -> builtins.list[models.GetLinkedDocumentsResponse]:
        """Documents linked to a record, e.g. `client.incidents.linked_documents(42)`."""
        return [
            models.GetLinkedDocumentsResponse.model_validate(row)
            for row in self._rows(f"{self.path}({entity_id})/Documents", {})
        ]
