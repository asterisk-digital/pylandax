# pylandax

Typed Python client for the [Landax REST API](https://euroskilt.landax.no/api/v32/swagger) (v32), with Pydantic models generated from Landax's OpenAPI spec.

## Usage

```
"pylandax @ git+ssh://git@github.com/asterisk-digital/pylandax.git@main"
```

```python
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pylandax
from pylandax.models import Incident

client = pylandax.Client.from_env()  # LANDAX_URL, _USERNAME, _PASSWORD, _CLIENT_ID, _CLIENT_SECRET

open_incidents = client.incidents.list(where="IsClosed eq false", select=["Subject"], top=50)
event_ids, since = ["SD-1", "SD-2"], datetime.now(UTC) - timedelta(days=7)
recent = client.incidents.list(where=t"Tag11 in {event_ids} and IncidentDateTime gt {since}")
incident = client.incidents.get(42, expand="Status")  # IncidentWithRelations | None
total = client.incidents.count(where="IsClosed eq false")

created = client.incidents.create(Incident(Subject="Equipment failure"))
client.incidents.update(created.Id, {"IsClosed": True})

client.documents.upload_linked(Path("photo.jpg"), model=Incident, record_id=created.Id)
pdf = client.documents.content(10, as_pdf=True)  # None while Landax renders it
```

Every resource is an attribute (`client.coworkers`, `client.projects`, ...) and records read from Landax always include `Id`. Filters use Landax's OData-style syntax; values interpolated into a t-string are quoted for you (`'O''Brien'`, `('a','b')`, ISO datetimes), while a format spec (`{d:%d.%m.%Y}`) inserts the value as formatted. Failed requests raise `LandaxError` (or `LandaxAuthError`, `LandaxNotFoundError`); tokens refresh and rate limits retry automatically.

[`examples/`](examples) has fuller scripts based on how Asterisk projects use Landax: ERP customer sync, incident sync with image uploads, project status rules and document export.

## Development

```
uv run tox
op run --env-file=env.tpl -- uv run scripts/fetch_api_docs.py v32 && uv run scripts/generate_models.py
```

The second line refreshes the spec and regenerates `models.py` and `_resources.py`; `scripts/smoke_test.py` then validates them against live data (read-only).
