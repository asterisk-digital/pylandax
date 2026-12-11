import asyncio
import json
from urllib.parse import parse_qs, urlparse

import pytest
import responses
from mcp.server.mcpserver.exceptions import ToolError

import pylandax
from pylandax.mcp_server import build_server

BASE = "https://test.landax.no"
API = f"{BASE}/api/v32"
TOKEN_URL = f"{BASE}/authenticate/token?grant_type=password"


@pytest.fixture
def mocked():
    with responses.RequestsMock() as rsps:
        rsps.post(TOKEN_URL, json={"access_token": "t1", "expires_in": 86400})
        yield rsps


@pytest.fixture
def server():
    return build_server(pylandax.Client(BASE, "user", "pass", "id", "secret"))


def call(server, name, **args):
    try:
        result = asyncio.run(server.call_tool(name, args))
    except ToolError as e:
        return str(e)
    return json.loads(result.content[0].text)


def query_of(rsps, index=-1):
    return {
        k: v[0]
        for k, v in parse_qs(urlparse(rsps.calls[index].request.url).query).items()
    }


def test_tools_are_read_only(server):
    tools = asyncio.run(server.list_tools())
    assert {t.name for t in tools} == {
        "list_resources",
        "describe_resource",
        "query",
        "count",
        "get",
        "related",
    }
    assert all(t.annotations.read_only_hint for t in tools)


def test_list_resources_filters_by_name(server):
    found = call(server, "list_resources", search="incidentstat")
    assert list(found) == ["IncidentStatuses"]


def test_describe_resource_accepts_attribute_name(server):
    described = call(server, "describe_resource", resource_name="incidents")
    assert described["resource"] == "Incidents"
    assert described["fields"]["Subject"] == "str"
    assert "Status" not in described["fields"]
    assert described["relations"]["Status"]["resource"] == "IncidentStatuses"
    assert described["relations"]["Documents"]["many"] is True


def test_unknown_resource_suggests(server):
    assert "did you mean Incidents" in call(
        server, "describe_resource", resource_name="Incidentz"
    )


def test_query_compiles_select_and_reports_more(server, mocked):
    mocked.get(f"{API}/Incidents", json={"value": [{"Id": 1}, {"Id": 2}, {"Id": 3}]})
    result = call(
        server,
        "query",
        resource_name="Incidents",
        where="IsClosed eq false",
        select=["Id", "Status/Text", "Department"],
        order_by="Id desc",
        top=2,
    )
    assert result == {"rows": [{"Id": 1}, {"Id": 2}], "more": True}
    assert query_of(mocked) == {
        "filter": "IsClosed eq false",
        "select": "Id,Status/Text,Department/*",
        "expand": "Status,Department",
        "orderBy": "Id desc",
        "top": "3",
    }


def test_query_rejects_unknown_field_before_request(server, mocked):
    mocked.assert_all_requests_are_fired = False
    message = call(server, "query", resource_name="Incidents", select=["Subjct"])
    assert "did you mean 'Subject'" in message
    assert len(mocked.calls) == 0


def test_count(server, mocked):
    mocked.get(f"{API}/Incidents", json={"value": [], "count": 7})
    assert (
        call(server, "count", resource_name="Incidents", where="IsClosed eq true") == 7
    )
    assert query_of(mocked)["filter"] == "IsClosed eq true"


def test_get_missing_record_is_a_tool_error(server, mocked):
    mocked.get(
        f"{API}/Incidents(9)",
        status=404,
        json={"error": {"code": "NOT_FOUND"}},
    )
    assert "no record 9" in call(server, "get", resource_name="Incidents", record_id=9)


def test_related_checks_relation_and_selects_on_target(server, mocked):
    assert "did you mean 'Documents'" in call(
        server, "related", resource_name="Incidents", record_id=1, relation="Document"
    )
    mocked.get(f"{API}/Incidents(1)/Documents", json={"value": [{"Id": 5}]})
    result = call(
        server,
        "related",
        resource_name="Incidents",
        record_id=1,
        relation="Documents",
        top=10,
    )
    assert result == {"rows": [{"Id": 5}], "more": False}


def test_landax_errors_reach_the_agent(server, mocked):
    mocked.get(
        f"{API}/Incidents",
        status=400,
        json={"error": {"message": "Unknown operator eqq"}},
    )
    message = call(server, "query", resource_name="Incidents", where="Subject eqq 'x'")
    assert "eqq" in message
