import json
from urllib.parse import parse_qs, urlparse

import pytest
import requests
import responses
from pydantic import ValidationError

import pylandax
from datetime import datetime

from pylandax import Projection
from pylandax.models import Allergen, Incident, IncidentRecord, IncidentStatus

BASE = "https://test.landax.no"
API = f"{BASE}/api/v32"
TOKEN_URL = f"{BASE}/authenticate/token?grant_type=password"


@pytest.fixture
def mocked():
    with responses.RequestsMock() as rsps:
        rsps.post(TOKEN_URL, json={"access_token": "t1", "expires_in": 86400})
        yield rsps


@pytest.fixture
def client():
    return pylandax.Client(BASE, "user", "pass", "id", "secret")


def params(call) -> dict[str, str]:
    return {k: v[0] for k, v in parse_qs(urlparse(call.request.url).query).items()}


def test_from_env_reports_missing_variables(monkeypatch):
    monkeypatch.setenv("LANDAX_URL", BASE)
    for name in ["USERNAME", "PASSWORD", "CLIENT_ID", "CLIENT_SECRET"]:
        monkeypatch.delenv(f"LANDAX_{name}", raising=False)
    with pytest.raises(pylandax.LandaxError, match="LANDAX_USERNAME"):
        pylandax.Client.from_env()


def test_authenticates_lazily_and_sends_bearer_token(mocked, client):
    assert len(mocked.calls) == 0
    mocked.get(f"{API}/Incidents(1)", json={"Id": 1})
    client.incidents.get(1)
    assert mocked.calls[1].request.headers["Authorization"] == "Bearer t1"


def test_reauthenticates_once_on_401(mocked, client):
    mocked.get(f"{API}/Incidents(1)", status=401)
    mocked.get(f"{API}/Incidents(1)", json={"Id": 1})
    assert client.incidents.get(1).Id == 1
    assert sum(c.request.url == TOKEN_URL for c in mocked.calls) == 2


def test_failed_login_raises_auth_error(client):
    with responses.RequestsMock() as rsps:
        rsps.post(TOKEN_URL, status=400, json={"error": "invalid_grant"})
        with pytest.raises(pylandax.LandaxAuthError):
            client.incidents.get(1)


def test_retries_rate_limited_requests(mocked, client, monkeypatch):
    sleeps = []
    monkeypatch.setattr("pylandax.http.time.sleep", sleeps.append)
    mocked.get(f"{API}/Incidents(1)", status=429, headers={"Retry-After": "3"})
    mocked.get(f"{API}/Incidents(1)", json={"Id": 1})
    assert client.incidents.get(1).Id == 1
    assert sleeps == [3.0]


def test_errors_carry_landax_code_and_request_id(mocked, client):
    error = {
        "error": {
            "code": "PARSE_ERR",
            "message": "bad filter",
            "innererror": {"context": {"requestId": "r1"}},
        }
    }
    mocked.get(f"{API}/Incidents", status=400, json=error)
    with pytest.raises(pylandax.LandaxError) as info:
        client.incidents.list(where=t"Subject eqq 'x'")
    assert (info.value.status_code, info.value.code, info.value.request_id) == (
        400,
        "PARSE_ERR",
        "r1",
    )


def test_get_returns_none_when_missing(mocked, client):
    mocked.get(f"{API}/Incidents(9)", status=404, json={"error": {"code": "NOT_FOUND"}})
    assert client.incidents.get(9) is None


def test_list_follows_next_link_and_stops_at_top(mocked, client):
    mocked.get(
        f"{API}/Incidents",
        json={"value": [{"Id": 1}, {"Id": 2}], "nextLink": f"{API}/Incidents?$skip=2"},
    )
    mocked.get(
        f"{API}/Incidents",
        json={"value": [{"Id": 3}, {"Id": 4}], "nextLink": f"{API}/Incidents?$skip=4"},
    )
    assert [r.Id for r in client.incidents.list(top=3)] == [1, 2, 3]
    assert len(mocked.calls) == 3


def test_list_reads_every_page(mocked, client):
    mocked.get(
        f"{API}/Incidents",
        json={"value": [{"Id": 1}], "nextLink": f"{API}/Incidents?$skip=1"},
    )
    mocked.get(f"{API}/Incidents", json={"value": [{"Id": 2}]})
    assert [r.Id for r in client.incidents.list()] == [1, 2]


def test_count_and_first(mocked, client):
    mocked.get(f"{API}/Incidents", json={"count": 42, "value": [{"Id": 1}]})
    assert client.incidents.count(where=t"IsClosed eq false") == 42
    assert params(mocked.calls[1])["inlineCount"] == "allpages"
    mocked.get(f"{API}/Incidents", json={"value": []})
    assert client.incidents.first(where=t"Id eq 0") is None


def test_create_sends_only_set_fields(mocked, client):
    mocked.post(f"{API}/Incidents", status=201, json={"Id": 7, "Subject": "Leak"})
    created = client.incidents.create(Incident(Subject="Leak", Description=None))
    assert json.loads(mocked.calls[1].request.body) == {
        "Subject": "Leak",
        "Description": None,
    }
    assert isinstance(created, Incident) and created.Id == 7


def test_update_accepts_a_dict_of_changes(mocked, client):
    mocked.put(f"{API}/Incidents(7)", status=204)
    assert client.incidents.update(7, {"IsClosed": True}) is None
    assert json.loads(mocked.calls[1].request.body) == {"IsClosed": True}


def test_delete(mocked, client):
    mocked.delete(f"{API}/Incidents(7)", status=204)
    client.incidents.delete(7)
    assert mocked.calls[1].request.method == "DELETE"


def test_related_records_are_typed_from_data_model(mocked, client):
    mocked.get(
        f"{API}/Customers(1)/ContactPersons",
        json={"dataModel": "ContactPerson", "value": [{"Id": 5}]},
    )
    (person,) = client.customers.related(1, "ContactPersons")
    assert type(person).__name__ == "ContactPersonRecord"


def test_linked_documents_page_by_offset(mocked, client):
    url = f"{API}/Incidents(1)/Documents"
    mocked.get(
        url, json={"value": [{"DocumentId": 1}], "skip": 0, "top": 1, "hasMore": True}
    )
    mocked.get(
        url, json={"value": [{"DocumentId": 2}], "skip": 1, "top": 1, "hasMore": False}
    )
    docs = client.incidents.linked_documents(1)
    assert [d.DocumentId for d in docs] == [1, 2]
    assert type(docs[0]).__name__ == "LinkedDocument"
    assert params(mocked.calls[2])["skip"] == "1"


def test_document_content_is_none_while_processing(mocked, client):
    mocked.get(f"{API}/Documents/GetContent", status=202)
    assert client.documents.content(3, as_pdf=True) is None
    mocked.get(f"{API}/Documents/GetContent", body=b"%PDF")
    assert client.documents.content(3) == b"%PDF"


def test_upload_linked_sends_multipart_document(mocked, client):
    mocked.post(
        f"{API}/Documents/CreateDocumentWithLink",
        json={"value": {"DocumentId": 9, "DocumentLinkId": 10}},
    )
    result = client.documents.upload_linked(
        b"img", "a.jpg", model=IncidentRecord, record_id=42
    )
    body = mocked.calls[1].request.body
    assert (
        b'"ModelName": "Incident"' in body
        and b'"RecordId": 42' in body
        and b'filename="a.jpg"' in body
    )
    assert result.DocumentLinkId == 10


def test_upload_linked_rejects_models_without_documents(client):
    with pytest.raises(ValueError, match="Allergen"):
        client.documents.upload_linked(b"x", "a.txt", model=Allergen, record_id=1)  # pyright: ignore[reportArgumentType]


def test_upload_requires_filename_for_raw_bytes(client):
    with pytest.raises(ValueError, match="filename"):
        client.documents.upload(b"data")


def test_query_arguments_are_keyword_only(client):
    with pytest.raises(TypeError):
        client.incidents.list("IsClosed eq false")  # type: ignore[misc]


def test_linked_documents_only_where_landax_supports_them(client):
    assert hasattr(client.incidents, "linked_documents")
    assert not hasattr(client.tags, "linked_documents")


def test_raw_requests_go_through_http(mocked, client):
    mocked.get(f"{API}/Incidents/GetApproximateCountOfRecords", json={"value": 5})
    assert client.http.request(
        "GET", "Incidents/GetApproximateCountOfRecords"
    ).json() == {"value": 5}
    assert not hasattr(client, "request") and not hasattr(client, "authenticate")


def test_t_string_filters_are_quoted(mocked, client):
    mocked.get(f"{API}/Incidents", json={"value": []})
    name = "O'Brien"
    client.incidents.list(where=t"Subject eq {name} and Tag11 in {['1', '2']}")
    assert (
        params(mocked.calls[1])["filter"]
        == "Subject eq 'O''Brien' and Tag11 in ('1','2')"
    )


def test_from_env_builds_a_client(monkeypatch):
    for name, value in [
        ("URL", BASE),
        ("USERNAME", "u"),
        ("PASSWORD", "p"),
        ("CLIENT_ID", "i"),
        ("CLIENT_SECRET", "s"),
    ]:
        monkeypatch.setenv(f"LANDAX_{name}", value)
    assert pylandax.Client.from_env(timeout=5).http.timeout == 5


def test_refreshes_an_expired_token(mocked, client, monkeypatch):
    now = [1000.0]
    monkeypatch.setattr("pylandax.http.time.monotonic", lambda: now[0])
    mocked.get(f"{API}/Incidents(1)", json={"Id": 1})
    client.incidents.get(1)
    now[0] += 86400
    client.incidents.get(1)
    assert sum(c.request.url == TOKEN_URL for c in mocked.calls) == 2


def test_gives_up_after_max_retries(mocked, client, monkeypatch):
    monkeypatch.setattr("pylandax.http.time.sleep", lambda _: None)
    client.http.max_retries = 2
    for _ in range(3):
        mocked.get(
            f"{API}/Incidents(1)", status=429, json={"error": {"code": "RATE_LIMITED"}}
        )
    with pytest.raises(pylandax.LandaxError) as info:
        client.incidents.get(1)
    assert info.value.code == "RATE_LIMITED"


def test_forbidden_is_an_auth_error(mocked, client):
    mocked.get(
        f"{API}/Incidents(1)", status=403, json={"error": {"code": "NOT_AUTHORIZED"}}
    )
    with pytest.raises(pylandax.LandaxAuthError):
        client.incidents.get(1)


def test_non_json_errors_keep_the_body(mocked, client):
    mocked.post(f"{API}/Incidents", status=502, body="Bad gateway")
    with pytest.raises(pylandax.LandaxError, match="Bad gateway") as info:
        client.incidents.create({"Subject": "x"})
    assert info.value.code is None


def test_iter_fetches_pages_lazily(mocked, client):
    mocked.get(
        f"{API}/Incidents",
        json={"value": [{"Id": 1}], "nextLink": f"{API}/Incidents?$skip=1"},
    )
    rows = client.incidents.iter()
    assert next(rows).Id == 1
    assert len(mocked.calls) == 2


def test_action_returns_json_value_or_bytes(mocked, client):
    mocked.get(f"{API}/Incidents/GetApproximateCountOfRecords", json={"value": 11})
    mocked.get(f"{API}/Incidents(3)/Pdf", body=b"%PDF", content_type="application/pdf")
    assert client.incidents.action("GetApproximateCountOfRecords") == 11
    assert client.incidents.action("Pdf", entity_id=3) == b"%PDF"


def test_upload_reads_paths_and_file_objects(mocked, client, tmp_path):
    path = tmp_path / "report.pdf"
    path.write_bytes(b"pdf")
    mocked.post(f"{API}/Documents/CreateDocument", json={"value": {"DocumentId": 1}})
    mocked.post(f"{API}/Documents/CreateDocument", json={"value": {"DocumentId": 2}})
    assert client.documents.upload(path, folder_id=12).DocumentId == 1
    with path.open("rb") as file:
        assert (
            client.documents.upload(file, document={"Description": "x"}).DocumentId == 2
        )
    first, second = mocked.calls[1].request.body, mocked.calls[2].request.body
    assert b'filename="report.pdf"' in first and b'"FolderId": 12' in first
    assert b'filename="report.pdf"' in second and b'"Description": "x"' in second


def test_push_content_posts_raw_bytes(mocked, client):
    mocked.post(f"{API}/Documents/PushContent", json={"value": True})
    client.documents.push_content(4, b"new")
    assert mocked.calls[1].request.body == b"new"
    assert params(mocked.calls[1]) == {"documentid": "4", "encode": "raw"}


@pytest.fixture
def no_sleep(monkeypatch):
    sleeps = []
    monkeypatch.setattr("pylandax.http.time.sleep", sleeps.append)
    return sleeps


def test_retries_server_errors_on_reads(mocked, client, no_sleep):
    mocked.get(f"{API}/Incidents(1)", status=500)
    mocked.get(f"{API}/Incidents(1)", status=503)
    mocked.get(f"{API}/Incidents(1)", json={"Id": 1})
    assert client.incidents.get(1).Id == 1
    assert no_sleep == [1, 2]


def test_retries_server_errors_on_updates_and_deletes(mocked, client, no_sleep):
    mocked.put(f"{API}/Incidents(1)", status=502)
    mocked.put(f"{API}/Incidents(1)", status=204)
    mocked.delete(f"{API}/Incidents(1)", status=500)
    mocked.delete(f"{API}/Incidents(1)", status=204)
    client.incidents.update(1, {"IsClosed": True})
    client.incidents.delete(1)
    assert len(no_sleep) == 2


def test_does_not_retry_server_errors_on_create(mocked, client, no_sleep):
    mocked.post(f"{API}/Incidents", status=500)
    with pytest.raises(pylandax.LandaxError):
        client.incidents.create({"Subject": "x"})
    assert no_sleep == []


def test_retries_dropped_connections_on_reads(mocked, client, no_sleep):
    mocked.get(f"{API}/Incidents(1)", body=requests.ConnectionError("reset"))
    mocked.get(f"{API}/Incidents(1)", json={"Id": 1})
    assert client.incidents.get(1).Id == 1
    assert no_sleep == [1]


def test_dropped_connection_on_create_is_raised(mocked, client, no_sleep):
    mocked.post(f"{API}/Incidents", body=requests.ConnectionError("reset"))
    with pytest.raises(pylandax.LandaxConnectionError):
        client.incidents.create({"Subject": "x"})
    assert no_sleep == []


class StatusName(Projection):
    Text: str | None


class OpenIncident(Projection):
    Id: int
    Subject: str
    IncidentDateTime: datetime
    Status: StatusName | None


def test_list_without_select_returns_full_records(mocked, client):
    mocked.get(f"{API}/Incidents", json={"value": [{"Id": 1, "Subject": "x"}]})
    (row,) = client.incidents.list(where=t"IsClosed eq false", order_by="Id desc")
    assert params(mocked.calls[1]) == {
        "filter": "IsClosed eq false",
        "orderBy": "Id desc",
    }
    assert isinstance(row, IncidentRecord)


def test_projection_selects_its_fields_and_expands_its_relations(mocked, client):
    row = {
        "Id": 1,
        "Subject": "Leak",
        "IncidentDateTime": "2026-12-09T05:05:55Z",
        "Status": {"Text": "Open"},
    }
    mocked.get(f"{API}/Incidents", json={"value": [row]})
    (inc,) = client.incidents.list(select=OpenIncident)
    assert params(mocked.calls[1]) == {
        "select": "Id,Subject,IncidentDateTime,Status/Text",
        "expand": "Status",
    }
    assert type(inc) is OpenIncident
    assert inc.Status is not None and inc.Status.Text == "Open"
    assert not hasattr(inc, "Description")


def test_projection_with_a_full_model_relation_selects_all_of_it(mocked, client):
    class WithStatus(Projection):
        Id: int
        Status: IncidentStatus | None

    mocked.get(
        f"{API}/Incidents(1)", json={"Id": 1, "Status": {"Id": 2, "Text": "Open"}}
    )
    inc = client.incidents.get(1, select=WithStatus)
    assert params(mocked.calls[1]) == {"select": "Id,Status/*", "expand": "Status"}
    assert inc is not None and inc.Status is not None and inc.Status.Id == 2


def test_projection_typos_fail_before_any_request(client):
    class Typo(Projection):
        Subjet: str

    with (
        responses.RequestsMock(),
        pytest.raises(ValueError, match="did you mean 'Subject'"),
    ):
        client.incidents.list(select=Typo)


def test_related_with_projection(mocked, client):
    class Person(Projection):
        Id: int
        FirstName: str | None

    mocked.get(
        f"{API}/Customers(1)/ContactPersons",
        json={"value": [{"Id": 5, "FirstName": "Kari"}]},
    )
    (person,) = client.customers.related(1, "ContactPersons", select=Person)
    assert type(person) is Person and person.FirstName == "Kari"
    assert params(mocked.calls[1])["select"] == "Id,FirstName"


def test_related_rejects_unknown_relations_with_projection(client):
    class Person(Projection):
        Id: int

    with pytest.raises(ValueError, match="no relation"):
        client.customers.related(1, "Nope", select=Person)  # pyright: ignore[reportArgumentType]


def test_bare_host_gets_https():
    client = pylandax.Client("test.landax.no", "u", "p", "i", "s")
    assert client.http.api_url == "https://test.landax.no/api/v32/"


def test_update_of_a_read_record_sends_only_changed_fields(mocked, client):
    mocked.get(
        f"{API}/Incidents(1)",
        json={
            "Id": 1,
            "Subject": "x",
            "Cause": "c",
            "Permission": {"CanEdit": True},
            "Unknown": 5,
        },
    )
    mocked.put(f"{API}/Incidents(1)", status=204)
    row = client.incidents.get(1)
    assert row is not None
    row.Subject = "y"
    client.incidents.update(row.Id, row)
    assert json.loads(mocked.calls[-1].request.body) == {"Subject": "y"}


def test_update_without_changes_sends_nothing(mocked, client):
    mocked.get(f"{API}/Incidents(1)", json={"Id": 1, "Subject": "x"})
    row = client.incidents.get(1)
    assert row is not None
    client.incidents.update(row.Id, row)
    assert [c.request.method for c in mocked.calls] == ["POST", "GET"]


def test_update_rejects_unknown_fields_and_naive_datetimes(client):
    with pytest.raises(ValidationError, match="no field 'Subjct'"):
        client.incidents.update(1, {"Subjct": "x"})
    with pytest.raises(ValueError, match="naive datetime"):
        client.incidents.update(1, Incident(IncidentDateTime=datetime(2026, 1, 1)))


def test_a_non_landax_404_is_an_error_not_missing(mocked, client):
    mocked.get(f"{API}/Incidents(1)", status=404, body="<html>IIS</html>")
    with pytest.raises(pylandax.LandaxError) as info:
        client.incidents.get(1)
    assert not isinstance(info.value, pylandax.LandaxNotFoundError)


def test_login_retries_server_errors(client, no_sleep):
    with responses.RequestsMock() as rsps:
        rsps.post(TOKEN_URL, status=503)
        rsps.post(TOKEN_URL, json={"access_token": "t", "expires_in": 86400})
        rsps.get(f"{API}/Incidents(1)", json={"Id": 1})
        assert client.incidents.get(1).Id == 1


def test_login_server_errors_are_not_auth_errors(client, no_sleep):
    client.http.max_retries = 0
    with responses.RequestsMock() as rsps:
        rsps.post(TOKEN_URL, status=503)
        with pytest.raises(pylandax.LandaxError) as info:
            client.incidents.get(1)
    assert not isinstance(info.value, pylandax.LandaxAuthError)


def test_html_instead_of_json_is_a_landax_error(mocked, client):
    mocked.get(f"{API}/Incidents(1)", body="<html>maintenance</html>")
    with pytest.raises(pylandax.LandaxError, match="without JSON"):
        client.incidents.get(1)


def test_connection_failures_after_retries_are_landax_errors(mocked, client, no_sleep):
    client.http.max_retries = 1
    for _ in range(2):
        mocked.get(f"{API}/Incidents(1)", body=requests.ConnectionError("reset"))
    with pytest.raises(pylandax.LandaxConnectionError):
        client.incidents.get(1)


def test_retry_after_dates_are_parsed_and_waits_capped(mocked, client, no_sleep):
    mocked.get(
        f"{API}/Incidents(1)",
        status=429,
        headers={"Retry-After": "Wed, 21 Oct 2015 07:28:00 GMT"},
    )
    mocked.get(f"{API}/Incidents(1)", status=429, headers={"Retry-After": "3600"})
    mocked.get(f"{API}/Incidents(1)", json={"Id": 1})
    client.incidents.get(1)
    assert no_sleep == [0.0, 60.0]


def test_credentials_never_go_to_another_host(mocked, client):
    mocked.get(
        f"{API}/Incidents",
        json={"value": [{"Id": 1}], "nextLink": "https://evil.example/x"},
    )
    with pytest.raises(pylandax.LandaxError, match="evil.example"):
        client.incidents.list()


def test_iter_checks_projections_when_called(client):
    class Typo(Projection):
        Subjet: str

    with pytest.raises(ValueError, match="Subjet"):
        client.incidents.iter(select=Typo)


def test_top_equal_to_page_size_needs_one_request(mocked, client):
    mocked.get(
        f"{API}/Incidents",
        json={"value": [{"Id": 1}, {"Id": 2}], "nextLink": f"{API}/Incidents?$skip=2"},
    )
    assert len(client.incidents.list(top=2)) == 2
    assert len(mocked.calls) == 2


def test_count_skips_id_for_models_without_it(mocked, client):
    mocked.get(f"{API}/Surveys", json={"count": 3, "value": []})
    assert client.surveys.count() == 3
    assert "select" not in params(mocked.calls[1])


def test_bad_rows_raise_a_landax_validation_error_naming_the_record(mocked, client):
    mocked.get(
        f"{API}/Incidents",
        json={
            "value": [
                {"Id": 7, "Subject": None, "IncidentDateTime": "2026-01-01T00:00:00Z"}
            ]
        },
    )
    with pytest.raises(pylandax.LandaxValidationError, match="OpenIncident 7"):
        client.incidents.list(select=OpenIncident)


def test_error_messages_leave_out_the_query(mocked, client):
    mocked.get(
        f"{API}/Incidents",
        status=400,
        json={"error": {"code": "PARSE_ERR", "message": "bad"}},
    )
    secret = "O'Brien"
    with pytest.raises(pylandax.LandaxError) as info:
        client.incidents.list(where=t"Subject eq {secret}")
    assert "Brien" not in str(info.value)


def test_client_is_a_context_manager(monkeypatch):
    closed = []
    with pylandax.Client(BASE, "u", "p", "i", "s") as client:
        monkeypatch.setattr(client.http.session, "close", lambda: closed.append(True))
    assert closed == [True]
