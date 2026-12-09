# Porting from pylandax v0 to v1

v1 talks to the Landax v32 REST API with typed models; v0 talked to v20 (or v28) with dicts. Requires Python 3.14.

## Setup

```toml
requires-python = ">=3.14"
dependencies = ["pylandax @ git+ssh://git@github.com/asterisk-digital/pylandax.git@<commit>"]
```

```python
# v0
client = pylandax.Client(os.environ["LANDAX_URL"], {"username": ..., "password": ..., "client_id": ..., "client_secret": ...}, "v20")
# v1: reads LANDAX_URL, LANDAX_USERNAME, LANDAX_PASSWORD, LANDAX_CLIENT_ID, LANDAX_CLIENT_SECRET
client = pylandax.Client.from_env()
```

`LANDAX_URL` may stay a bare host. The token refreshes itself, so long-running services can keep one client.

## Method mapping

| v0 | v1 |
|---|---|
| `get_all_data("Incidents", params, select=[...])` | `client.incidents.list(where=..., select=Projection)` |
| `get_single_data("Incidents", id, params)` | `client.incidents.get(id, select=Projection)` |
| `post_data("Incidents", data)` | `client.incidents.create(Incident(...) or dict)` |
| `patch_data("Incidents", id, diff)` | `client.incidents.update(id, diff)` |
| `delete_data("Incidents", id)` | `client.incidents.delete(id)` |
| `get_all_data(f"Customers({id})/ContactPersons")` | `client.customers.related(id, "ContactPersons", select=...)` |
| `get_linked_documents("Incidents", id)`, `get_model_documents(...)` | `client.incidents.linked_documents(id)` |
| `get_documents(folder_id)` | `client.documents.list(where=t"FolderId eq {folder_id}")` |
| `upload_linked_document(data, name, folder_id, "INCIDENTS", id)` | `client.documents.upload_linked(data, name, model=Incident, record_id=id, folder_id=...)` |
| `upload_document(data, name, folder_id, options)` | `client.documents.upload(data, name, folder_id=..., document=options)` |
| `get_document_content(id, as_pdf=True)` | `client.documents.content(id, as_pdf=True)` (bytes, not BytesIO) |
| `push_document_content(data, id)` | `client.documents.push_content(id, data)` |
| `custom_request(path, method, data)` | `client.<resource>.action(name, method, json=data)` or `client.http.request(...)` |
| `list_to_dict(rows, "Number")` | `{row.Number: row for row in rows}` |

Resources are attributes in snake_case of the v32 path: `"customers"`, `"Project"` and `"contactpersons"` become `client.customers`, `client.projects`, `client.contact_persons`.

## Queries

```python
# v0
params = {"$filter": f"contains(TagTypeIds,{tag}) and Tag11 in ({','.join(quoted)})", "$select": "Id,Tag11"}
rows = client.get_all_data("Incidents", params)

# v1
class SyncedIncident(Projection):
    Id: int
    Tag11: str

rows = client.incidents.list(where=t"contains(TagTypeIds,{tag}) and Tag11 in {event_ids}", select=SyncedIncident)
```

- Filter syntax is unchanged, but `where=` takes only t-strings: `where=t"IsClosed eq false"`. Interpolated values are quoted (`'O''Brien'`, `('a','b')`, ISO dates); timezone-naive datetimes are rejected. An f-string raises, which is the point: it would splice values in unquoted.
- `$select`/`$expand` become a `Projection`: declare the fields you need, relations included, and get exactly those back, typed. Field-name typos raise before the request. Without `select=` you get an `XRecord` (every field, no relations); relations come only through projections.
- `$top`/`$skip` become `top=`/`skip=`; paging is automatic and stops at `top`.

## Errors

v0 returned `requests.Response` and callers checked `status_code`. v1 returns models, and every failure is a `LandaxError` (with `status_code`, `code`, `request_id`): `LandaxAuthError`, `LandaxNotFoundError`, `LandaxConnectionError` when Landax can't be reached, `LandaxValidationError` when a record doesn't fit its projection. `get` returns `None` only when Landax says the record doesn't exist. Rate limits, and server errors and dropped connections on reads, updates and deletes, are retried. Delete the status-code checks.

## Writes

- `update` sends only the fields you pass (or, for a record you read and modified, the fields you changed) and Landax keeps the rest, like v0's PATCH. It returns `None`.
- `create` returns the stored record with `Id`.
- Payloads accept a model or a dict, checked against the model: unknown fields and wrong types raise before sending.

## v20 names that changed in v32

| v20 | v32 |
|---|---|
| `contacts` (suppliers) | `client.suppliers` |
| `Participant.TargetContactId` | `TargetSupplierId` |
| `FullName` written on customers and suppliers | read-only, computed from `FirstName` and `LastName`: write those |

When a field is missing, `pylandax.models.<Model>.model_fields` lists what v32 has, and a projection typo suggests the closest name.
