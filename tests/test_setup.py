"""setup.* registry ids: compact JSON reads of a tenant's setup."""

import asyncio
import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from app import setup, tools
from app.client import KylasAPIError
from app.tools import build_payload, execute_request, list_tool


def _client_returning(data):
    """Patch get_client/handle_api_response in app.setup so a call yields `data`."""
    client = MagicMock()
    client.get = AsyncMock(return_value=MagicMock())
    ctx = MagicMock()
    ctx.__aenter__ = AsyncMock(return_value=client)
    ctx.__aexit__ = AsyncMock(return_value=False)
    return (
        patch("app.setup.get_client", return_value=ctx),
        patch("app.setup.handle_api_response", new=AsyncMock(return_value=data)),
        client,
    )


LEAD_FIELDS = [
    {"id": 1, "name": "firstName", "displayName": "First Name", "type": "TEXT_FIELD",
     "standard": True, "required": True},
    {"id": 77, "name": "cfCourse", "displayName": "Course", "type": "PICK_LIST",
     "standard": False, "picklist": {"values": [
         {"id": 5, "name": "MBA", "displayName": "MBA"},
         {"id": 6, "name": "OLD", "displayName": "Old", "disabled": True},
     ]}},
]


def _fields_answer(fields):
    """Patch the one Kylas call setup.fields makes (through app.fields) to answer `fields`."""
    return patch("app.fields._call", new=AsyncMock(return_value=fields))


@pytest.mark.asyncio
async def test_fields_are_compact_with_custom_ids_and_enabled_options():
    with _fields_answer(LEAD_FIELDS) as call:
        result = json.loads(await execute_request("setup.fields", {"entity": "Lead"}))

    call.assert_awaited_once_with("GET", "/v1/entities/lead/fields", "List lead fields")
    assert result["ok"] is True
    assert result["data"] == {
        "entity": "lead",
        "count": 2,
        "customCount": 1,
        "fields": [
            {"name": "firstName", "label": "First Name", "type": "TEXT_FIELD",
             "standard": True, "required": True},
            {"name": "cfCourse", "label": "Course", "type": "PICK_LIST", "standard": False,
             "required": False, "id": 77, "options": [{"id": 5, "name": "MBA", "label": "MBA"}]},
        ],
    }


def test_deal_and_product_picklists_are_read_from_their_own_keys():
    deal = {"name": "cfStage", "type": "PICK_LIST", "standard": False, "id": 9,
            "picklist": {"picklistValues": [{"id": 1, "name": "A", "displayName": "A"}]}}
    product = {"name": "category", "type": "PICK_LIST", "standard": True,
               "pickLists": [{"id": 2, "name": "COURSE", "displayName": "Course"}]}

    assert setup.compact_field(deal)["options"] == [{"id": 1, "name": "A", "label": "A"}]
    assert setup.compact_field(product)["options"] == [{"id": 2, "name": "COURSE", "label": "Course"}]


ON_AND_OFF = [
    {"id": 3, "name": "name", "displayName": "Name", "type": "TEXT_FIELD", "standard": True, "active": True},
    {"id": 4, "name": "cfOld", "displayName": "Old", "type": "TEXT_FIELD", "standard": False, "active": False},
]


@pytest.mark.asyncio
@pytest.mark.parametrize("entity,key,path", [
    ("product", "product", "/v1/products/fields"),
    ("deal", "deal", "/v1/deals/fields"),
    ("company", "company", "/v1/companies/fields"),
    ("task", "task", "/v1/entities/task/fields"),
    ("contact", "contact", "/v1/entities/contact/fields"),
    ("meeting", "meeting", "/v1/meetings/fields"),
    ("call logs", "call_log", "/v1/call-logs/fields"),
    ("Quotations", "quotation", "/v1/quotations/fields"),
])
async def test_each_entity_is_read_from_its_own_service_active_only(entity, key, path):
    with _fields_answer(ON_AND_OFF) as call:
        result = json.loads(await execute_request("setup.fields", {"entity": entity}))

    assert call.await_args.args[:2] == ("GET", path)
    assert result["data"]["entity"] == key
    assert [f["name"] for f in result["data"]["fields"]] == ["name"]
    assert "active" not in result["data"]["fields"][0]


@pytest.mark.asyncio
async def test_include_inactive_adds_turned_off_fields_with_their_state():
    quotation_status = {"id": 9, "name": "status", "displayName": "Status", "type": "PICK_LIST", "standard": True,
                        "active": True, "picklist": {"picklistValues": [{"id": 1, "name": "DRAFT",
                                                                         "displayName": "Draft"}]}}
    with _fields_answer([*ON_AND_OFF, quotation_status]):
        result = json.loads(await execute_request(
            "setup.fields", {"entity": "quotation", "include_inactive": True}))

    assert result["data"]["count"] == 3 and result["data"]["customCount"] == 1
    assert [(f["name"], f["active"]) for f in result["data"]["fields"]] == [
        ("name", True), ("cfOld", False), ("status", True)]
    assert result["data"]["fields"][2]["options"] == [{"id": 1, "name": "DRAFT", "label": "Draft"}]


@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [{}, {"entity": "invoice"}, {"entity": "lead", "include_inactive": "yes"}])
async def test_fields_without_a_supported_entity_is_a_bad_payload(payload):
    with _fields_answer(LEAD_FIELDS) as call:
        result = json.loads(await execute_request("setup.fields", payload))

    assert result["ok"] is False
    assert result["error"]["code"] == "BAD_PAYLOAD"
    call.assert_not_awaited()


def test_setup_ids_are_listed_and_read_only():
    listed = {r["id"] for r in json.loads(list_tool(bucket="setup"))["results"]}

    assert listed == {"setup.fields", "setup.usage", "setup.profiles", "setup.profile_details", "setup.reports",
                      "setup.marketplace_apps", "setup.installed_apps", "setup.snapshot"}
    assert all(tools._REGISTRY[i]["intent"] in tools._READ_ONLY_INTENTS for i in listed)


@pytest.mark.asyncio
async def test_build_payload_shows_the_hidden_tools_schema():
    result = json.loads(await build_payload("setup.fields"))

    assert result["schema"]["properties"]["entity"]["type"] == "string"
    assert "call_log" in result["schema"]["properties"]["entity"]["enum"]
    assert result["schema"]["properties"]["include_inactive"] == {"default": False, "type": "boolean"}
    assert result["schema"]["required"] == ["entity"]


def test_setup_tools_are_not_advertised():
    advertised = {tools._plain_component_name(k) for k in tools.mcp.local_provider._components}

    assert "setup_fields" not in advertised


def _client_returning_pages(*pages):
    """Patch app.setup so successive lookup calls return each page in turn."""
    client = MagicMock()
    client.get = AsyncMock(return_value=MagicMock())
    ctx = MagicMock()
    ctx.__aenter__ = AsyncMock(return_value=client)
    ctx.__aexit__ = AsyncMock(return_value=False)
    return (
        patch("app.setup.get_client", return_value=ctx),
        patch("app.setup.handle_api_response", new=AsyncMock(side_effect=list(pages))),
        client,
    )


@pytest.mark.asyncio
async def test_lists_page_until_done_and_cap_at_max(monkeypatch):
    monkeypatch.setattr(setup, "_LOOKUP_PAGE_SIZE", 2)
    monkeypatch.setattr(setup, "_LOOKUP_MAX_ITEMS", 3)
    page = lambda ids: {"content": [{"id": i, "name": f"R{i}"} for i in ids],
                        "totalElements": 5, "totalPages": 3}
    get_client, handle, client = _client_returning_pages(page([1, 2]), page([3, 4]))
    with get_client, handle:
        result = json.loads(await execute_request("setup.reports", {}))

    assert [r["id"] for r in result["data"]["reports"]] == [1, 2, 3]
    assert result["data"]["truncated"] is True and result["data"]["total"] == 5
    assert client.get.await_count == 2


@pytest.mark.asyncio
async def test_usage_lists_each_limit_with_what_is_left():
    get_client, handle, client = _client_returning({
        "planName": "elevate",
        "plan": {"id": "elevate", "name": "Elevate"},
        "users": {"used": 1.0, "total": 3.0},
        "customFields": {"used": 30.0, "total": 25.0},
        "workflows": {"used": 0.0, "total": None},
        "customFieldCounts": [{"entity": "LEAD", "count": 3.0}, {"entity": "DEAL", "count": 1.0}],
        "updatedAt": "2026-12-07T10:00:00Z",
    })
    with get_client, handle:
        result = json.loads(await execute_request("setup.usage", {}))

    client.get.assert_awaited_once_with("/v1/tenants/usage")
    assert result["data"] == {
        "planName": "elevate",
        "limits": {
            "users": {"used": 1.0, "total": 3.0, "remaining": 2.0},
            "customFields": {"used": 30.0, "total": 25.0, "remaining": 0},
            "workflows": {"used": 0.0, "total": None, "remaining": None},
        },
        "customFieldsByEntity": {"lead": 3.0, "deal": 1.0},
    }


@pytest.mark.asyncio
async def test_profiles_are_listed_from_the_profile_page():
    get_client, handle, client = _client_returning_pages({"content": [
        {"id": 1, "name": "Admin", "description": "x", "systemDefault": True, "activeUsers": 1},
        {"id": 2, "name": "Counsellor", "systemDefault": False, "activeUsers": 0},
    ], "totalElements": 2, "totalPages": 1})
    with get_client, handle:
        result = json.loads(await execute_request("setup.profiles", {}))

    assert client.get.await_args.args[0] == "/v1/profiles"
    assert "q" not in client.get.await_args.kwargs["params"]
    assert result["data"]["profiles"] == [
        {"id": 1, "name": "Admin", "systemDefault": True, "activeUsers": 1},
        {"id": 2, "name": "Counsellor", "systemDefault": False, "activeUsers": 0},
    ]


@pytest.mark.asyncio
async def test_profile_details_lists_only_allowed_actions():
    get_client, handle, client = _client_returning({
        "id": 2, "name": "Restricted", "systemCreated": True,
        "permission": [
            {"id": 9, "name": "lead", "displayName": "Lead",
             "actions": {"read": True, "write": True, "delete": False, "readAll": False}},
            {"id": 10, "name": "deal", "displayName": "Deal", "actions": {"read": False}},
        ],
    })
    with get_client, handle:
        result = json.loads(await execute_request("setup.profile_details", {"profile_id": "2"}))

    client.get.assert_awaited_once_with("/v1/profiles/2/permissions")
    assert result["data"] == {"id": 2, "name": "Restricted", "systemCreated": True, "permissions": [
        {"name": "lead", "label": "Lead", "actions": ["read", "write"]},
        {"name": "deal", "label": "Deal", "actions": []},
    ]}


@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [{}, {"profile_id": "admin"}])
async def test_profile_details_without_a_numeric_id_is_a_bad_payload(payload):
    result = json.loads(await execute_request("setup.profile_details", payload))

    assert result["ok"] is False and result["error"]["code"] == "BAD_PAYLOAD"


@pytest.mark.asyncio
async def test_reports_keep_the_system_default_flag():
    get_client, handle, client = _client_returning_pages({"content": [
        {"id": 5, "name": "Leads by Source", "reportType": "LEAD", "category": "STANDARD",
         "chartType": "PIE", "systemDefault": True, "createdBy": {"id": 1}},
        {"id": 6, "name": "Leads by Course", "reportType": "LEAD", "systemDefault": False},
    ], "totalElements": 2, "totalPages": 1})
    with get_client, handle:
        result = json.loads(await execute_request("setup.reports", {}))

    assert client.get.await_args.args[0] == "/v1/reports/search"
    assert result["data"]["reports"] == [
        {"id": 5, "name": "Leads by Source", "entity": "lead", "category": "STANDARD",
         "chartType": "PIE", "systemDefault": True},
        {"id": 6, "name": "Leads by Course", "entity": "lead", "category": None,
         "chartType": None, "systemDefault": False},
    ]


@pytest.mark.asyncio
async def test_marketplace_apps_are_looked_up_by_name():
    get_client, handle, client = _client_returning([{"id": "a-1", "name": "Kylas WhatsApp Business"}])
    with get_client, handle:
        result = json.loads(await execute_request("setup.marketplace_apps", {"query": " WhatsApp "}))

    assert client.get.await_args.args[0] == "/v1/marketplace/public/apps/lookup"
    assert client.get.await_args.kwargs["params"] == {"q": "name:WhatsApp"}
    assert result["data"] == {"query": "WhatsApp", "count": 1,
                              "apps": [{"id": "a-1", "name": "Kylas WhatsApp Business"}]}


@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [{}, {"query": "  "}])
async def test_marketplace_apps_without_a_query_is_a_bad_payload(payload):
    result = json.loads(await execute_request("setup.marketplace_apps", payload))

    assert result["ok"] is False and result["error"]["code"] == "BAD_PAYLOAD"


@pytest.mark.asyncio
async def test_installed_apps_keep_app_id_and_enabled():
    get_client, handle, client = _client_returning_pages({"content": [
        {"id": 7, "appId": "a-1", "name": "Kylas WhatsApp Business", "enabled": True, "clientId": "x"},
        {"id": 8, "appId": "a-2", "name": "IndiaMART", "enabled": False},
    ], "totalElements": 2, "totalPages": 1})
    with get_client, handle:
        result = json.loads(await execute_request("setup.installed_apps", {}))

    assert client.get.await_args.args[0] == "/v1/marketplace/installed-apps"
    assert result["data"]["apps"] == [
        {"appId": "a-1", "name": "Kylas WhatsApp Business", "enabled": True},
        {"appId": "a-2", "name": "IndiaMART", "enabled": False},
    ]


@pytest.mark.asyncio
async def test_snapshot_returns_each_section_as_asked():
    fields = AsyncMock(return_value={"entity": "lead"})
    with patch.dict(setup._SNAPSHOT_SECTIONS, {"usage": AsyncMock(return_value={"planName": "elevate"}),
                                               "teams": AsyncMock(return_value={"count": 0})}), \
         patch.dict(setup._SNAPSHOT_SECTIONS_WITH_ARG, {"fields": fields}):
        result = json.loads(await execute_request(
            "setup.snapshot", {"sections": ["usage", "fields:lead", "teams", "usage"]}))

    assert result["ok"] is True
    assert result["data"] == {"usage": {"planName": "elevate"}, "fields:lead": {"entity": "lead"},
                              "teams": {"count": 0}}
    fields.assert_awaited_once_with("lead")


@pytest.mark.asyncio
async def test_a_failing_or_unknown_section_does_not_fail_the_others():
    refused = AsyncMock(side_effect=KylasAPIError("Team lookup failed: 403", 403, ""))
    with patch.dict(setup._SNAPSHOT_SECTIONS, {"usage": AsyncMock(return_value={"planName": "elevate"}),
                                               "teams": refused}):
        result = json.loads(await execute_request(
            "setup.snapshot", {"sections": ["usage", "teams", "invoices", "fields"]}))

    data = result["data"]
    assert result["ok"] is True and data["usage"] == {"planName": "elevate"}
    assert data["teams"] == {"error": {"code": "403", "message": "Team lookup failed: 403"}}
    assert data["invoices"]["error"]["code"] == "BAD_SECTION"
    assert data["fields"]["error"]["code"] == "BAD_SECTION"   # fields needs an entity


@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [{}, {"sections": []}, {"sections": "usage"}])
async def test_snapshot_without_a_list_of_sections_is_a_bad_payload(payload):
    result = json.loads(await execute_request("setup.snapshot", payload))

    assert result["ok"] is False and result["error"]["code"] == "BAD_PAYLOAD"


@pytest.mark.asyncio
async def test_snapshot_reads_at_most_the_concurrency_limit_at_once(monkeypatch):
    monkeypatch.setattr(setup, "_SNAPSHOT_CONCURRENCY", 2)
    running, peak = 0, 0

    async def slow_read(*_):
        nonlocal running, peak
        running += 1
        peak = max(peak, running)
        await asyncio.sleep(0.01)
        running -= 1
        return {"ok": True}

    names = ["usage", "products", "teams", "users", "profiles"]
    with patch.dict(setup._SNAPSHOT_SECTIONS, {n: slow_read for n in names}):
        data = await setup.setup_snapshot_logic(names)

    assert peak == 2
    assert data == {n: {"ok": True} for n in names}


@pytest.mark.asyncio
async def test_a_rate_limited_section_is_retried_once(monkeypatch):
    monkeypatch.setattr(setup, "_RATE_LIMIT_WAIT_SECONDS", 0)
    teams = AsyncMock(side_effect=[KylasAPIError("Rate limit hit (429). Wait 30 seconds", 429, ""), {"count": 1}])
    with patch.dict(setup._SNAPSHOT_SECTIONS, {"teams": teams}):
        data = await setup.setup_snapshot_logic(["teams"])

    assert data == {"teams": {"count": 1}}
    assert teams.await_count == 2


@pytest.mark.asyncio
async def test_a_section_still_rate_limited_after_the_retry_is_an_error(monkeypatch):
    monkeypatch.setattr(setup, "_RATE_LIMIT_WAIT_SECONDS", 0)
    limited = KylasAPIError("Rate limit hit (429). Wait 30 seconds", 429, "")
    teams = AsyncMock(side_effect=[limited, limited])
    with patch.dict(setup._SNAPSHOT_SECTIONS, {"teams": teams, "usage": AsyncMock(return_value={"planName": "x"})}):
        data = await setup.setup_snapshot_logic(["teams", "usage"])

    assert data["teams"] == {"error": {"code": "429", "message": "Rate limited by Kylas; try this section again later."}}
    assert data["usage"] == {"planName": "x"}
    assert teams.await_count == 2


@pytest.mark.asyncio
async def test_other_kylas_errors_are_not_retried(monkeypatch):
    monkeypatch.setattr(setup, "_RATE_LIMIT_WAIT_SECONDS", 0)
    teams = AsyncMock(side_effect=KylasAPIError("Team lookup failed: 500", 500, ""))
    with patch.dict(setup._SNAPSHOT_SECTIONS, {"teams": teams}):
        data = await setup.setup_snapshot_logic(["teams"])

    assert data["teams"]["error"]["code"] == "500"
    assert teams.await_count == 1


@pytest.mark.asyncio
async def test_lookup_sections_reuse_the_existing_lookups():
    with patch("app.setup.lookup_products_logic", new=AsyncMock(return_value="products text")) as products, \
         patch("app.setup.lookup_teams_logic", new=AsyncMock(return_value="teams text")) as teams, \
         patch("app.setup.lookup_users_logic", new=AsyncMock(return_value="users text")) as users, \
         patch("app.setup.lookup_pipelines_logic", new=AsyncMock(return_value="pipelines text")) as pipelines, \
         patch("app.setup.get_pipeline_details_logic", new=AsyncMock(return_value="details text")) as details:
        data = await setup.setup_snapshot_logic(
            ["products", "teams", "users", "pipelines:deal", "pipeline_details:12"])

    assert data == {"products": "products text", "teams": "teams text", "users": "users text",
                    "pipelines:deal": "pipelines text", "pipeline_details:12": "details text"}
    products.assert_awaited_once_with("name:")
    teams.assert_awaited_once_with()
    users.assert_awaited_once_with("name:", fetch_all_pages=True)
    pipelines.assert_awaited_once_with(entity_type="DEAL")
    details.assert_awaited_once_with("12")
