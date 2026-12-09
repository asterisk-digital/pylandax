# CLAUDE.md

## What is this?

pylandax is a Python client library for the Landax API. Multiple internal projects at Asterisk depend on it as a library (installed via git+ssh from GitHub).

## Project direction

v1 is a typed client for the **v32 REST API** only. Dependent projects will be ported to it; the old v20 dict client is gone (see git history before v1). Ergonomics and accurate types come first.

## Package layout

```
src/pylandax/
  client.py      # Client: resources as attributes, from_env
  http.py        # Http (client.http): auth, token refresh, retries, host check, raw requests
  resource.py    # Resource[Model, ReadModel, Relation]: list/iter/first/count/get/create/update/delete/related/action
  _projection.py # compiles a Projection (select=) into Landax select/expand paths
  documents.py   # DocumentsResource: content download/upload, linked uploads
  _filters.py    # t-string where= filters rendered with quoted Landax literals
  _base.py       # LandaxModel: extra fields kept, coerces shapes where the API contradicts the spec
  models.py      # generated
  _resources.py  # generated
```

`models.py` and `_resources.py` come from `scripts/generate_models.py` (OpenAPI spec plus relations missing from it, taken from OData `$metadata`). Never edit them by hand; fix the generator or `TYPE_OVERRIDES` in it.

## Commands

- `uv sync --group dev`: install/sync dependencies including dev tools
- `uv run tox`: run tests (py314)
- `uv run ruff check .`: lint
- `uv run ruff format .`: format
- `uv run python <script>`: run any script
- `uv run scripts/generate_models.py`: regenerate models from `docs/`
- `op run --env-file=env.tpl -- uv run scripts/smoke_test.py`: validate models against live data

## API documentation

Landax exposes two different APIs. Files for each are prefixed `odata_` or `rest_`; `docs/` is gitignored.

- **OData** (`https://euroskilt.landax.no/odata/vNN`): OData v4 service. Schema at `odata/vNN/$metadata`.
- **REST** (`https://euroskilt.landax.no/api/vNN`): Landax's own API with non-`$` query params (`select`, `filter`, `nextLink`). Swagger UI at `api/vNN/swagger`, which loads `api/vNN/openapi.json` (v32+ only, v20 returns 404).

The structure page `odata/vNN` (requires login) documents the **REST** API despite its URL: every endpoint on it is under `/api/vNN`.

Fetch all of it (`env.tpl` injects the euroskilt credentials from 1Password into the process only), then convert the structure page to markdown:

```
op run --env-file=env.tpl -- uv run scripts/fetch_api_docs.py v32 v20
uv run scripts/rest_structure_to_markdown.py docs/rest_structure_v32.html docs/rest_structure_v20.html --openapi docs/rest_openapi_v32.json
```

This writes `docs/rest_vNN/`; start from `index.md`. About 40 return types per version are already truncated in Landax's own page; they're marked "truncated by Landax", with the OpenAPI type alongside when it adds information.

## Key conventions

- Uses **uv** for package management. Never use pip.
- Python >=3.14 (pinned to 3.14 in `.python-version`; t-string filters need it).
- **euroskilt.landax.no is production: read-only.** Only GETs (and the token POST). Write behaviour must be tested elsewhere.

## Naming conventions

- **Model fields use the API's PascalCase names exactly** (`Id`, `Subject`, `IncidentDateTime`). When a field is named like its type (`DocumentType: DocumentType`), the generator annotates it with a private alias (`_DocumentType`) so the field keeps its API name.
- **Resource attributes are snake_case** of the API path (`client.absence_injuries` for `AbsenceInjuries`); methods are snake_case.
- **Never shadow Python built-ins** in parameter names: `where` instead of `filter`, `entity_id` instead of `id`.
- **Updates use HTTP PUT** and send only the fields set on the model or present in the dict. Landax merges (verified on Allergens 2026-12-09: omitted fields are kept, response is 204 with no body; PATCH behaves the same but isn't in the spec).
- **Reads without `select=` return `XRecord`** (every field, `Id: int`, no relations); with `select=Projection` they return exactly that projection. `select` takes only projection classes, there is no separate `expand=`, and `XWithRelations` exists only for compiling projections.
- **`where=` takes t-strings only**; plain strings raise, so f-strings can't splice unquoted values.
- **Landax data goes through `Model.from_landax()`**, which keeps extras and tolerates spec drift. Models built in code are strict: unknown fields and wrong types raise.
