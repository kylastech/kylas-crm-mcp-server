"""setup.* registry ids: compact JSON reads of a tenant's setup for onboarding."""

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


def test_plain_text_strips_markup_and_entities():
    assert setup.plain_text("<h1>Studentss</h1>bb") == "Studentss bb"
    assert setup.plain_text("Fees &amp; Dues") == "Fees & Dues"
    assert setup.plain_text(None) == ""


@pytest.mark.asyncio
async def test_labels_are_plain_text_keyed_by_lower_case_entity():
    get_client, handle, _ = _client_returning({
        "LEAD": {"displayName": "Prospect", "displayNamePlural": "<h1>Students</h1>"},
        "DEAL": {"displayName": "", "displayNamePlural": None},
    })
    with get_client, handle:
        result = json.loads(await execute_request("setup.labels", {}))

    assert result["ok"] is True
    assert result["data"] == {
        "lead": {"singular": "Prospect", "plural": "Students"},
        "deal": {"singular": "Deal", "plural": "Deal"},
    }


@pytest.mark.asyncio
async def test_labels_failure_is_an_error_not_empty_labels():
    get_client, _, _ = _client_returning(None)
    refused = AsyncMock(side_effect=KylasAPIError("Fetch entity labels failed: 401", 401, ""))
    with get_client, patch("app.setup.handle_api_response", new=refused):
        result = json.loads(await execute_request("setup.labels", {}))

    assert result["ok"] is False
    assert result["error"]["code"] == "401"


LEAD_FIELDS = [
    {"id": 1, "name": "firstName", "displayName": "First Name", "type": "TEXT_FIELD",
     "standard": True, "required": True},
    {"id": 77, "name": "cfCourse", "displayName": "<b>Course</b>", "type": "PICK_LIST",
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

    assert listed == {"setup.labels", "setup.fields"}
    assert all(tools._REGISTRY[i]["intent"] in tools._READ_ONLY_INTENTS for i in listed)


@pytest.mark.asyncio
async def test_build_payload_shows_the_hidden_tools_schema():
    result = json.loads(await build_payload("setup.fields"))

    assert result["schema"]["properties"]["entity"]["type"] == "string"
    assert result["schema"]["required"] == ["entity"]


def test_setup_tools_are_not_advertised():
    advertised = {tools._plain_component_name(k) for k in tools.mcp.local_provider._components}

    assert "setup_fields" not in advertised and "setup_labels" not in advertised
