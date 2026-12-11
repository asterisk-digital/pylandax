# pylandax

Typed Python client for the [Landax REST API](https://euroskilt.landax.no/api/v32/swagger) (v32), with Pydantic models generated from Landax's OpenAPI spec. Requires Python 3.14.

## Usage

```
"pylandax @ git+ssh://git@github.com/asterisk-digital/pylandax.git@main"
```

```python
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pylandax
from pylandax import Projection
from pylandax.models import Incident


class StatusName(Projection):
    Text: str | None


class OpenIncident(Projection):
    Id: int
    Subject: str
    IncidentDateTime: datetime
    Status: StatusName | None  # a relation: expanded automatically


client = pylandax.Client.from_env()  # LANDAX_URL, _USERNAME, _PASSWORD, _CLIENT_ID, _CLIENT_SECRET

since = datetime.now(UTC) - timedelta(days=7)
rows = client.incidents.list(where=t"IsClosed eq false and IncidentDateTime gt {since}", select=OpenIncident)
incident = client.incidents.get(42)  # IncidentRecord (every field, no relations), or None
total = client.incidents.count(where=t"IsClosed eq false")

created = client.incidents.create(Incident(Subject="Equipment failure"))
client.incidents.update(created.Id, {"IsClosed": True})  # only sent fields change

client.documents.upload_linked(Path("photo.jpg"), model=Incident, record_id=created.Id)
pdf = client.documents.content(10, as_pdf=True)  # None while Landax renders it
```

Every resource is an attribute (`client.coworkers`, `client.projects`, ...). A `Projection` passed as `select=` fetches exactly its fields, expands its relations and is checked against the model before any request. `where=` takes t-strings only, and interpolated values are quoted for you. `update` sends only the fields you set, or for a record you read, the fields you changed. Every failure raises a `LandaxError` (`LandaxAuthError`, `LandaxNotFoundError`, `LandaxConnectionError`, `LandaxValidationError`); tokens refresh, and rate limits and server errors on safe requests retry automatically.

[`examples/`](examples) has fuller scripts based on how Asterisk projects use Landax. Porting from v0: [PORTING.md](PORTING.md).

## MCP server

`pylandax-mcp` is a read-only [MCP](https://modelcontextprotocol.io) server over the same API: agents can list resources, read their fields and relations, and query, count, get and follow relations. It reads the same `LANDAX_*` variables as `Client.from_env()`.

```
claude mcp add landax -- uvx --from "pylandax[mcp] @ git+ssh://git@github.com/asterisk-digital/pylandax.git@main" pylandax-mcp
```

## Development

```
uv run tox
op run --env-file=env.tpl -- uv run scripts/fetch_api_docs.py v32 && uv run scripts/generate_models.py
```

The second line refreshes the spec and regenerates `models.py` and `_resources.py`; `scripts/smoke_test.py` then validates them against live data (read-only).
