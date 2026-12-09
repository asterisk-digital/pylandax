from __future__ import annotations

import builtins
from collections.abc import Iterator, Mapping
from typing import TYPE_CHECKING, Any, overload

from . import models
from ._base import LandaxModel
from ._filters import Filter, render
from ._projection import compile_projection, related_model
from .exceptions import LandaxNotFoundError

if TYPE_CHECKING:
    from .client import Client


def _params(
    source: type[LandaxModel],
    *,
    where: Filter | None = None,
    select: type[LandaxModel] | None = None,
    order_by: str | None = None,
    top: int | None = None,
    skip: int | None = None,
) -> dict[str, Any]:
    params: dict[str, Any] = {
        "filter": render(where) if where is not None else None,
        "orderBy": order_by,
        "top": top,
        "skip": skip,
    }
    if select is not None:
        fields, expand = compile_projection(select, source)
        params["select"] = ",".join(fields)
        params["expand"] = ",".join(expand) or None
    return {k: v for k, v in params.items() if v is not None}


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


class Resource[M: LandaxModel, R: LandaxModel, Rel: str = str]:
    """One Landax resource, e.g. Incidents.

    `M` is the writable model, `R` the full record returned by reads and `Rel` the relation names.
    Pass a `Projection` subclass as `select=` to fetch only the fields (and relations) it declares.
    """

    def __init__(
        self, client: Client, path: str, model: type[M], read_model: type[R]
    ) -> None:
        self.client = client
        self.path = path
        self.model = model
        self.read_model = read_model

    def __repr__(self) -> str:
        return f"<Resource {self.path}>"

    @overload
    def iter(
        self,
        *,
        where: Filter | None = None,
        select: None = None,
        order_by: str | None = None,
        top: int | None = None,
        skip: int | None = None,
    ) -> Iterator[R]: ...

    @overload
    def iter[P: LandaxModel](
        self,
        *,
        where: Filter | None = None,
        select: type[P],
        order_by: str | None = None,
        top: int | None = None,
        skip: int | None = None,
    ) -> Iterator[P]: ...

    def iter(
        self,
        *,
        where: Filter | None = None,
        select: type[LandaxModel] | None = None,
        order_by: str | None = None,
        top: int | None = None,
        skip: int | None = None,
    ) -> Iterator[Any]:
        """Yield matching records, fetching pages as needed. Stops after `top` records."""
        params = _params(
            self.read_model,
            where=where,
            select=select,
            order_by=order_by,
            top=top,
            skip=skip,
        )
        model = select or self.read_model
        for row in self._rows(self.path, params, limit=top):
            yield model.model_validate(row)

    @overload
    def list(
        self,
        *,
        where: Filter | None = None,
        select: None = None,
        order_by: str | None = None,
        top: int | None = None,
        skip: int | None = None,
    ) -> builtins.list[R]: ...

    @overload
    def list[P: LandaxModel](
        self,
        *,
        where: Filter | None = None,
        select: type[P],
        order_by: str | None = None,
        top: int | None = None,
        skip: int | None = None,
    ) -> builtins.list[P]: ...

    def list(
        self,
        *,
        where: Filter | None = None,
        select: type[LandaxModel] | None = None,
        order_by: str | None = None,
        top: int | None = None,
        skip: int | None = None,
    ) -> builtins.list[Any]:
        """All matching records, e.g. `client.incidents.list(where="IsClosed eq false", select=OpenIncident)`."""
        return list(
            self.iter(where=where, select=select, order_by=order_by, top=top, skip=skip)
        )

    @overload
    def first(
        self,
        *,
        where: Filter | None = None,
        select: None = None,
        order_by: str | None = None,
    ) -> R | None: ...

    @overload
    def first[P: LandaxModel](
        self,
        *,
        where: Filter | None = None,
        select: type[P],
        order_by: str | None = None,
    ) -> P | None: ...

    def first(
        self,
        *,
        where: Filter | None = None,
        select: type[LandaxModel] | None = None,
        order_by: str | None = None,
    ) -> Any:
        return next(
            self.iter(where=where, select=select, order_by=order_by, top=1), None
        )

    def count(self, *, where: Filter | None = None) -> int:
        params = _params(self.read_model, where=where, top=1)
        params.update(select="Id", inlineCount="allpages")
        return self.client.http.request("GET", self.path, params=params).json()["count"]

    @overload
    def get(self, entity_id: int, *, select: None = None) -> R | None: ...

    @overload
    def get[P: LandaxModel](self, entity_id: int, *, select: type[P]) -> P | None: ...

    def get(self, entity_id: int, *, select: type[LandaxModel] | None = None) -> Any:
        """One record by id, or None if it doesn't exist."""
        try:
            response = self.client.http.request(
                "GET",
                f"{self.path}({entity_id})",
                params=_params(self.read_model, select=select),
            )
        except LandaxNotFoundError:
            return None
        return (select or self.read_model).model_validate(response.json())

    def create(self, item: M | Mapping[str, Any]) -> R:
        """Create a record from a model or a dict of fields; returns the stored record."""
        response = self.client.http.request("POST", self.path, json=_dump(item))
        return self.read_model.model_validate(response.json())

    def update(self, entity_id: int, changes: M | Mapping[str, Any]) -> None:
        """Update a record. Only fields set on the model (or present in the dict) are sent; Landax keeps the rest."""
        self.client.http.request(
            "PUT", f"{self.path}({entity_id})", json=_dump(changes)
        )

    def delete(self, entity_id: int) -> None:
        self.client.http.request("DELETE", f"{self.path}({entity_id})")

    @overload
    def related(
        self,
        entity_id: int,
        relation: Rel,
        *,
        where: Filter | None = None,
        select: None = None,
        order_by: str | None = None,
        top: int | None = None,
    ) -> builtins.list[LandaxModel]: ...

    @overload
    def related[P: LandaxModel](
        self,
        entity_id: int,
        relation: Rel,
        *,
        where: Filter | None = None,
        select: type[P],
        order_by: str | None = None,
        top: int | None = None,
    ) -> builtins.list[P]: ...

    def related(
        self,
        entity_id: int,
        relation: Rel,
        *,
        where: Filter | None = None,
        select: type[LandaxModel] | None = None,
        order_by: str | None = None,
        top: int | None = None,
    ) -> builtins.list[Any]:
        """Records linked through a relation, e.g. `client.customers.related(1, "ContactPersons", select=Person)`.

        Without `select`, records are typed from the model name Landax reports.
        """
        source = related_model(self.read_model, relation)
        if select is not None and source is None:
            raise ValueError(f"{self.path} has no relation {relation!r}")
        params = _params(
            source or self.read_model,
            where=where,
            select=select,
            order_by=order_by,
            top=top,
        )
        path = f"{self.path}({entity_id})/{relation}"
        return list(
            self._rows(path, params, limit=top, model=select, typed=select is None)
        )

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


class LinkedDocumentsResource[M: LandaxModel, R: LandaxModel, Rel: str = str](
    Resource[M, R, Rel]
):
    """A resource whose records can have documents linked to them."""

    def linked_documents(self, entity_id: int) -> builtins.list[models.LinkedDocument]:
        """Documents linked to a record, e.g. `client.incidents.linked_documents(42)`."""
        return [
            models.LinkedDocument.model_validate(row)
            for row in self._rows(f"{self.path}({entity_id})/Documents", {})
        ]
