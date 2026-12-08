"""setup.* registry ids: compact JSON reads of a tenant's setup."""

import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from app import setup, tools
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


@pytest.mark.asyncio
async def test_fields_are_compact_with_custom_ids_and_enabled_options():
    with patch.dict(setup.SETUP_FIELD_FETCHERS, {"lead": AsyncMock(return_value=LEAD_FIELDS)}):
        result = json.loads(await execute_request("setup.fields", {"entity": "Lead"}))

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


@pytest.mark.asyncio
async def test_product_fields_come_from_the_product_service():
    get_client, handle, client = _client_returning([
        {"id": 3, "name": "name", "displayName": "Name", "type": "TEXT_FIELD", "standard": True, "active": True},
        {"id": 4, "name": "cfOld", "displayName": "Old", "type": "TEXT_FIELD", "standard": False, "active": False},
    ])
    with get_client, handle:
        result = json.loads(await execute_request("setup.fields", {"entity": "product"}))

    client.get.assert_awaited_once_with("/v1/products/fields")
    assert [f["name"] for f in result["data"]["fields"]] == ["name"]


@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [{}, {"entity": "invoice"}])
async def test_fields_without_a_supported_entity_is_a_bad_payload(payload):
    result = json.loads(await execute_request("setup.fields", payload))

    assert result["ok"] is False
    assert result["error"]["code"] == "BAD_PAYLOAD"


def test_setup_ids_are_listed_and_read_only():
    listed = {r["id"] for r in json.loads(list_tool(bucket="setup"))["results"]}

    assert listed == {"setup.fields", "setup.usage", "setup.profiles", "setup.profile_details", "setup.reports"}
    assert all(tools._REGISTRY[i]["intent"] in tools._READ_ONLY_INTENTS for i in listed)


@pytest.mark.asyncio
async def test_build_payload_shows_the_hidden_tools_schema():
    result = json.loads(await build_payload("setup.fields"))

    assert result["schema"]["properties"]["entity"]["type"] == "string"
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
