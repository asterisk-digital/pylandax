# Criticism

Adversarial review of the v1 API at `acca5a2` (2026-12-09), from reading the code and probing it with mocked HTTP. Nothing here was tested against live Landax.

## Fix before porting

1. **Read-modify-write sends the whole record back.** `update(id, row)` type-checks for a fetched row because the read model subclasses the write model, and `_dump` uses `exclude_unset`, which is everything on a fetched row. The PUT body then carries `Id`, expanded relations, `Permission` and unknown extras. (`resource.py:47`, `resource.py:208`)
2. **Write models accept anything at runtime.** `extra="allow"` and the drift coercion apply to models users construct, not just API responses. (`_base.py:14`, `_base.py:37`)
   - `Incident(Subjct="x")` dumps as `{'Subjct': 'x'}` and goes to Landax.
   - `Incident(Subject={"a": 1})` becomes the string `'{"a": 1}'`.
   - Assigning `IsClosed = "banana"` after construction serialises as-is.
   - Naive datetimes are sent on writes, though filters reject them.
3. **`get()` turns every 404 into `None`.** An HTML 404 from IIS or a proxy returns `None`, the same as "record doesn't exist". A sync job reads that as "missing, so create it". Only a Landax JSON error should count as missing. (`resource.py:199`)
4. **The token endpoint has no resilience and mislabels failures.** A 503 on login raises `LandaxAuthError` and is never retried. A long-running service will hit this on a refresh and treat a blip as bad credentials. (`http.py:45`)

## Error contract leaks

PORTING.md says v1 raises `LandaxError`. These raise something else:

- **Network failures:** `requests.ConnectionError` and `requests.Timeout` escape raw, both after retries are exhausted and immediately on POST.
- **Non-JSON 200s:** an HTML maintenance page raises `requests.JSONDecodeError`.
- **Row validation:** one row with `Subject: null` against a projection declaring `Subject: str` raises a pydantic `ValidationError` and loses the whole `list()`. Projection field types are never checked against the source model, only names, so `Tag11: str` in `examples/incident_sync.py` fails this way on any null.
- **`Retry-After` as an HTTP date:** crashes with `ValueError`. (`http.py:100`)
- **`Retry-After: 3600`:** sleeps the full hour, with no cap.

## API traps

- **`{name!r}` in a filter looks like quoting but isn't.** It renders `Name eq "O'Brien"` (Python repr, wrong escaping). Conversions and format specs on `str` values should be rejected. (`_filters.py:29`)
- **`where: str` accepts f-strings.** The old injection-prone pattern still type-checks and nothing can detect it.
- **Empty `in` lists render `Tag11 in ()`.** Probably a server error, when the caller wanted "no rows". Raise or short-circuit.
- **Filters can't be composed.** Interpolating a `Template` into a t-string raises `TypeError`; generators raise too.
- **`count()` hardcodes `select=Id`.** Seven resources have no `Id` field: `surveys` (keyed on `SurveyId`), `survey_definitions`, `imports`, `import_rows`, `permissions`, `cell_configurations`, `compliance_requirement_texts`. (`resource.py:182`)
- **The bearer token goes to any absolute URL.** A `nextLink` pointing at another host receives the `Authorization` header. Check the host against `base_url`. (`http.py:64`)
- **`iter()` validates lazily.** A projection typo or naive datetime raises on the first `next()`, not at the call.
- **`top` equal to the page size costs an extra request.** `_rows` follows `nextLink` before checking the limit. (`resource.py:306`)
- **`select=` is bound to `LandaxModel`, not `Projection`.** `select=models.IncidentWithRelations` type-checks and expands every relation with `/*`.

## Unverified, needs one live check each

- **Relations on plain reads.** Reads without `select=` send no `expand`, so every relation field on `XWithRelations` is probably `None`, indistinguishable from "has no status". If so, the read type overpromises.
- **`ModelName` for linked uploads.** v0 passed `"INCIDENTS"`; v1 sends `"Incident"` from the class name. The spec only says `string`. This is a write, so it can't be tested on euroskilt. (`documents.py:114`)
- **`create()` response shape.** It requires `Id` in the POST response and raises `ValidationError` after the record already exists if it is absent. The spec says 201 returns `Incident`, so this is probably fine.

## Minor

- No `close()` or context manager on `Client`.
- `related()` has no `skip` and no iterator form.
- Error messages include the full URL, so filter values end up in logs.
- Six timeouts at the 120 s default means a GET can hang for about 12 minutes before raising.
