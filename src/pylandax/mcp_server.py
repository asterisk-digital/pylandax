"""Read-only MCP server for Landax: `pylandax-mcp` (stdio), configured like `Client.from_env`."""

from __future__ import annotations

import difflib
import functools
import threading
import types
import typing
from collections.abc import Callable
from string.templatelib import Template
from typing import Annotated, Any

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations
from pydantic import Field

from ._base import LandaxModel
from ._projection import _built, model_in, related_model, relations
from .client import Client
from .exceptions import LandaxError, LandaxNotFoundError
from .resource import Resource

MAX_TOP = 500

INSTRUCTIONS = """\
Read-only access to Landax (HSEQ system: incidents, projects, coworkers, documents, ...).
Start with list_resources, then describe_resource for fields and relations before querying.
Filters use Landax's OData-like syntax on field names, e.g.
  IsClosed eq false and IncidentDateTime gt 2026-01-01T00:00:00Z
  contains(Subject,'leak') or StatusId in (1,2,3) or DepartmentId eq null
Strings are single-quoted ('' escapes a quote). select takes field paths; a path through a
relation (Status/Text) expands it, and a bare relation (Status) returns all its fields."""

READ_ONLY = ToolAnnotations(readOnlyHint=True, openWorldHint=True)

Where = Annotated[
    str | None, Field(description='Filter, e.g. "IsClosed eq false and Id gt 100"')
]
Select = Annotated[
    list[str] | None,
    Field(
        description='Field paths, e.g. ["Id", "Subject", "Status/Text"]; omit for every plain field'
    ),
]
OrderBy = Annotated[str | None, Field(description='e.g. "IncidentDateTime desc"')]
Top = Annotated[int, Field(ge=1, le=MAX_TOP)]


def build_server(client: Client) -> MCPServer:
    resources = {r.path: r for r in vars(client).values() if isinstance(r, Resource)}
    by_model = {r.model.__name__: r.path for r in resources.values()}
    lock = threading.Lock()
    server = MCPServer("landax", instructions=INSTRUCTIONS)

    def tool[F: Callable[..., Any]](fn: F) -> F:
        @functools.wraps(fn)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            # requests.Session isn't thread-safe and sync tools run in worker threads.
            with lock:
                try:
                    return fn(*args, **kwargs)
                except (LandaxError, ValueError) as e:
                    raise ToolError(str(e)) from e

        server.tool(annotations=READ_ONLY)(wrapper)
        return fn

    def resource(name: str) -> Resource:
        if name in resources:
            return resources[name]
        folded = {k.lower(): r for k, r in resources.items()} | {
            k.lower(): r for k, r in vars(client).items() if isinstance(r, Resource)
        }
        if found := folded.get(name.lower()):
            return found
        close = difflib.get_close_matches(name, list(resources), n=3)
        hint = f"; did you mean {', '.join(close)}?" if close else ""
        raise ToolError(f"no resource {name!r}{hint} (see list_resources)")

    def compile_select(
        source: type[LandaxModel], paths: list[str] | None
    ) -> dict[str, str]:
        if not paths:
            return {}
        select: list[str] = []
        expand: list[str] = []
        for path in paths:
            parts = path.strip("/").removesuffix("/*").split("/")
            model = source
            for i, part in enumerate(parts):
                prefix = "/".join(parts[: i + 1])
                last = i == len(parts) - 1
                _built(model)
                if part not in model.model_fields:
                    close = difflib.get_close_matches(
                        part, list(model.model_fields), n=1
                    )
                    hint = f"; did you mean {close[0]!r}?" if close else ""
                    owner = model.__name__.removesuffix("WithRelations")
                    raise ToolError(f"{path}: {owner} has no field {part!r}{hint}")
                if part not in relations(model):
                    if not last:
                        raise ToolError(f"{path}: {prefix} is not a relation")
                    select.append(prefix)
                    continue
                if prefix not in expand:
                    expand.append(prefix)
                target = related_model(model, part)
                if last or target is None:
                    select.append(prefix + "/*")
                    break
                model = target
        params = {"select": ",".join(select)}
        if expand:
            params["expand"] = ",".join(expand)
        return params

    def query_params(
        source: type[LandaxModel],
        where: str | None,
        select: list[str] | None,
        order_by: str | None,
    ) -> dict[str, str]:
        params = compile_select(source, select)
        if where:
            params["filter"] = where
        if order_by:
            params["orderBy"] = order_by
        return params

    def rows(
        r: Resource, path: str, params: dict[str, Any], top: int
    ) -> dict[str, Any]:
        found = list(r._rows(path, {**params, "top": top + 1}, limit=top + 1))
        return {"rows": found[:top], "more": len(found) > top}

    @tool
    def list_resources(
        search: Annotated[
            str | None, Field(description="Case-insensitive substring of the name")
        ] = None,
    ) -> dict[str, str]:
        """Landax resources (tables) by name, with a one-line description."""
        return {
            path: (r.model.__doc__ or "").split(". ")[0].strip()
            for path, r in sorted(resources.items())
            if not search or search.lower() in path.lower()
        }

    @tool
    def describe_resource(resource_name: str) -> dict[str, Any]:
        """Fields with their types, and relations with the resource each points to."""
        r = resource(resource_name)
        source = r._source
        _built(source)
        linked = relations(source)
        fields = {
            n: _type_name(f.annotation)
            for n, f in source.model_fields.items()
            if n not in linked
        }
        rels = {}
        for n in sorted(linked):
            annotation = source.model_fields[n].annotation
            target = model_in(annotation)
            model_name = target.__name__ if target else "?"
            rels[n] = {
                "model": model_name,
                "resource": by_model.get(model_name),
                "many": _is_list(annotation),
            }
        return {
            "resource": r.path,
            "description": r.model.__doc__ or "",
            "fields": fields,
            "relations": rels,
        }

    @tool
    def query(
        resource_name: str,
        where: Where = None,
        select: Select = None,
        order_by: OrderBy = None,
        top: Top = 50,
        skip: Annotated[int, Field(ge=0)] = 0,
    ) -> dict[str, Any]:
        """Records of a resource. `more` is true when another page exists (use skip)."""
        r = resource(resource_name)
        params = query_params(r._source, where, select, order_by)
        if skip:
            params["skip"] = skip
        return rows(r, r.path, params, top)

    @tool
    def count(resource_name: str, where: Where = None) -> int:
        """Number of records matching a filter."""
        r = resource(resource_name)
        return r.count(where=Template(where) if where else None)

    @tool
    def get(resource_name: str, record_id: int, select: Select = None) -> dict:
        """One record by id."""
        r = resource(resource_name)
        params = compile_select(r._source, select)
        try:
            response = client.http.request(
                "GET", f"{r.path}({record_id})", params=params
            )
        except LandaxNotFoundError:
            raise ToolError(f"{r.path} has no record {record_id}") from None
        return client.http.json(response)

    @tool
    def related(
        resource_name: str,
        record_id: int,
        relation: Annotated[
            str, Field(description="A relation from describe_resource")
        ],
        where: Where = None,
        select: Select = None,
        order_by: OrderBy = None,
        top: Top = 50,
    ) -> dict[str, Any]:
        """Records linked to one record through a relation, e.g. an incident's Documents."""
        r = resource(resource_name)
        _built(r._source)
        if relation not in relations(r._source):
            close = difflib.get_close_matches(relation, relations(r._source), n=1)
            hint = f"; did you mean {close[0]!r}?" if close else ""
            raise ToolError(f"{r.path} has no relation {relation!r}{hint}")
        target = related_model(r._source, relation) or r._source
        params = query_params(target, where, select, order_by)
        return rows(r, f"{r.path}({record_id})/{relation}", params, top)

    return server


def _is_list(annotation: Any) -> bool:
    if typing.get_origin(annotation) is list:
        return True
    return any(_is_list(a) for a in typing.get_args(annotation))


def _type_name(annotation: Any) -> str:
    if isinstance(annotation, types.UnionType) or typing.get_origin(annotation) in (
        typing.Union,
        typing.Annotated,
    ):
        args = [a for a in typing.get_args(annotation) if a is not type(None)]
        if typing.get_origin(annotation) is typing.Annotated:
            args = args[:1]
        return " | ".join(_type_name(a) for a in args)
    if typing.get_origin(annotation) is list:
        return f"list[{', '.join(_type_name(a) for a in typing.get_args(annotation))}]"
    if typing.get_origin(annotation) is typing.Literal:
        return " | ".join(repr(a) for a in typing.get_args(annotation))
    return getattr(annotation, "__name__", str(annotation))


def main() -> None:
    build_server(Client.from_env()).run()
