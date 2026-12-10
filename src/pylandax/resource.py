from __future__ import annotations

import builtins
import datetime as dt
from collections.abc import Iterator, Mapping
from typing import TYPE_CHECKING, Any, overload

from pydantic import ValidationError

from . import models
from ._base import LandaxModel, Projection
from ._filters import Filter, render
from ._projection import compile_projection, related_model
from .exceptions import LandaxNotFoundError, LandaxValidationError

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


def _record_model(data_model: str | None) -> type[LandaxModel] | None:
    if not data_model:
        return None
    return getattr(models, f"{data_model}Record", None) or getattr(
        models, data_model, None
    )


def _validate[T: LandaxModel](model: type[T], data: Any) -> T:
    try:
        return model.from_landax(data)
    except ValidationError as e:
        record_id = data.get("Id") if isinstance(data, dict) else None
        which = f" {record_id}" if record_id is not None else ""
        raise LandaxValidationError(
            f"{model.__name__}{which} doesn't match what Landax returned: {e}"
        ) from e


def _payload(
    write_model: type[LandaxModel], item: LandaxModel | Mapping[str, Any]
) -> dict[str, Any]:
    if not isinstance(item, LandaxModel):
        item = write_model(**item)
    writable = set(write_model.model_fields) - {"Id"}
    if item._landax_data is None:
        keys = writable & item.model_fields_set
    else:
        # A record read from Landax: send only what changed since.
        before = type(item).from_landax(item._landax_data).model_dump(include=writable)
        now = item.model_dump(include=writable)
        keys = {k for k in writable if now.get(k) != before.get(k)}
    _reject_naive(item.model_dump(include=keys))
    return item.model_dump(mode="json", include=keys)


def _reject_naive(value: Any) -> None:
    if isinstance(value, dt.datetime) and value.tzinfo is None:
        raise ValueError(
            f"naive datetime {value} in payload; use an aware one, e.g. datetime.now(UTC)"
        )
    if isinstance(value, dict):
        for v in value.values():
            _reject_naive(v)
    elif isinstance(value, list):
        for v in value:
            _reject_naive(v)


class Resource[M: LandaxModel, R: LandaxModel, Rel: str = str]:
    """One Landax resource, e.g. Incidents.

    `M` is the writable model, `R` the record returned by reads and `Rel` the relation names.
    Pass a `Projection` subclass as `select=` to fetch only the fields (and relations) it declares.
    """

    def __init__(
        self, client: Client, path: str, model: type[M], read_model: type[R]
    ) -> None:
        self.client = client
        self.path = path
        self.model = model
        self.read_model = read_model
        # Projections are checked against the model including its relations.
        self._source: type[LandaxModel] = getattr(
            models, f"{model.__name__}WithRelations", read_model
        )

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
    def iter[P: Projection](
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
        select: type[Projection] | None = None,
        order_by: str | None = None,
        top: int | None = None,
        skip: int | None = None,
    ) -> Iterator[Any]:
        """Yield matching records, fetching pages as needed. Stops after `top` records."""
        params = _params(
            self._source,
            where=where,
            select=select,
            order_by=order_by,
            top=top,
            skip=skip,
        )
        return self._rows(self.path, params, limit=top, model=select or self.read_model)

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
    def list[P: Projection](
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
        select: type[Projection] | None = None,
        order_by: str | None = None,
        top: int | None = None,
        skip: int | None = None,
    ) -> builtins.list[Any]:
        """All matching records, e.g. `client.incidents.list(where=t"IsClosed eq false", select=OpenIncident)`."""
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
    def first[P: Projection](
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
        select: type[Projection] | None = None,
        order_by: str | None = None,
    ) -> Any:
        return next(
            self.iter(where=where, select=select, order_by=order_by, top=1), None
        )

    def count(self, *, where: Filter | None = None) -> int:
        params = _params(self._source, where=where, top=1)
        params["inlineCount"] = "allpages"
        if "Id" in self._source.model_fields:
            params["select"] = "Id"
        response = self.client.http.request("GET", self.path, params=params)
        return self.client.http.json(response)["count"]

    @overload
    def get(self, entity_id: int, *, select: None = None) -> R | None: ...

    @overload
    def get[P: Projection](self, entity_id: int, *, select: type[P]) -> P | None: ...

    def get(self, entity_id: int, *, select: type[Projection] | None = None) -> Any:
        """One record by id, or None if Landax reports it doesn't exist."""
        params = _params(self._source, select=select)
        try:
            response = self.client.http.request(
                "GET", f"{self.path}({entity_id})", params=params
            )
        except LandaxNotFoundError:
            return None
        return _validate(select or self.read_model, self.client.http.json(response))

    def create(self, item: M | Mapping[str, Any]) -> R:
        """Create a record from a model or a dict of fields; returns the stored record."""
        response = self.client.http.request(
            "POST", self.path, json=_payload(self.model, item)
        )
        return _validate(self.read_model, self.client.http.json(response))

    def update(self, entity_id: int, changes: M | Mapping[str, Any]) -> None:
        """Update a record; Landax keeps every field not sent.

        Sends the fields set on a new model or present in a dict. For a record read from
        Landax, sends only the fields changed since it was read.
        """
        payload = _payload(self.model, changes)
        if payload:
            self.client.http.request("PUT", f"{self.path}({entity_id})", json=payload)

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
    def related[P: Projection](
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
        select: type[Projection] | None = None,
        order_by: str | None = None,
        top: int | None = None,
    ) -> builtins.list[Any]:
        """Records linked through a relation, e.g. `client.customers.related(1, "ContactPersons", select=Person)`.

        Without `select`, records are typed from the model name Landax reports.
        """
        source = related_model(self._source, relation)
        if select is not None and source is None:
            raise ValueError(f"{self.path} has no relation {relation!r}")
        params = _params(
            source or self._source,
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
        body = self.client.http.json(response)
        return body.get("value", body) if isinstance(body, dict) else body

    def _rows(
        self,
        path: str,
        params: dict[str, Any],
        limit: int | None = None,
        model: type[LandaxModel] | None = None,
        typed: bool = False,
    ) -> Iterator[Any]:
        http = self.client.http
        yielded = 0
        response = http.request("GET", path, params=params)
        while True:
            body = http.json(response)
            rows = body.get("value") or []
            row_model = model
            if typed:
                row_model = _record_model(body.get("dataModel")) or LandaxModel
            for row in rows:
                if limit is not None and yielded >= limit:
                    return
                yield _validate(row_model, row) if row_model else row
                yielded += 1
            if not rows or (limit is not None and yielded >= limit):
                return
            if body.get("nextLink"):
                response = http.request("GET", body["nextLink"])
            elif body.get("hasMore"):
                # Linked-document endpoints page by offset instead of nextLink.
                offset = body.get("skip", 0) + len(rows)
                response = http.request(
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
        return list(
            self._rows(
                f"{self.path}({entity_id})/Documents", {}, model=models.LinkedDocument
            )
        )
