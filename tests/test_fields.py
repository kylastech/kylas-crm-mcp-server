"""field.create, field.update and field.set_active: request paths and bodies
per entity, duplicate labels, the field form's rules checked before calling
Kylas, and the wiring through list_tool / build_payload / execute_request."""

import json
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest

from app.fields import (
    AlreadyExistsError,
    create_field_logic,
    set_field_active_logic,
    update_field_logic,
)
from app import tools
from app.resource_links import links_for
from app.tools import build_payload, execute_request, list_tool


def _kylas(routes):
    """Patch app.fields.get_client with a fake Kylas answering routes
    {(METHOD, path): (status, body)}; body None is an empty response.
    Returns (patcher, calls) where calls lists (METHOD, path, json body)."""
    calls = []

    def answer(method):
        def send(path, json=None):
            calls.append((method, path, json))
            status, body = routes[(method, path)]
            content = b"" if body is None else _dumps(body)
            return httpx.Response(status, content=content,
                                  request=httpx.Request(method, f"https://api.kylas.io{path}"))
        return send

    client = MagicMock()
    for method in ("GET", "POST", "PUT"):
        setattr(client, method.lower(), AsyncMock(side_effect=answer(method)))
    ctx = MagicMock()
    ctx.__aenter__ = AsyncMock(return_value=client)
    ctx.__aexit__ = AsyncMock(return_value=False)
    return patch("app.fields.get_client", return_value=ctx), calls


def _dumps(body):
    return json.dumps(body).encode()


LEAD_FIELDS = [
    {"id": 1, "name": "source", "displayName": "Source", "type": "PICK_LIST", "standard": True, "active": True},
    {"id": 55, "name": "cfBudget", "displayName": "Budget  Range", "type": "PICK_LIST",
     "standard": False, "active": True},
    {"id": 56, "name": "cfOldNotes", "displayName": "Old Notes", "type": "TEXT_FIELD",
     "standard": False, "active": False},
]


# --- field.create -------------------------------------------------------------------

@pytest.mark.asyncio
async def test_create_sends_the_lead_body():
    created = {"id": 101, "displayName": "Visit Type", "type": "PICK_LIST", "filterable": True, "active": True,
               "pickLists": [{"id": 9, "name": "SITE", "displayName": "Site"},
                             {"id": 10, "name": "OFFICE", "displayName": "Office"}]}
    patcher, calls = _kylas({
        ("GET", "/v1/entities/lead/fields"): (200, LEAD_FIELDS),
        ("POST", "/v1/entities/lead/fields"): (200, created),
    })
    with patcher:
        result = await create_field_logic({
            "entity": "Leads", "label": "  Visit   Type ", "field_type": "pick_list",
            "options": ["Site", "Office", "site", " "], "filterable": "true",
        })

    assert calls[1] == ("POST", "/v1/entities/lead/fields", {
        "displayName": "Visit Type", "description": None, "type": "PICK_LIST", "required": False,
        "sortable": False, "filterable": True, "standard": False, "important": False,
        "pickLists": [{"id": None, "name": None, "displayName": "Site"},
                      {"id": None, "name": None, "displayName": "Office"}],
    })
    assert result == {
        "entity": "lead", "id": 101, "label": "Visit Type", "type": "PICK_LIST", "standard": False,
        "required": False, "filterable": True, "sortable": False, "active": True,
        "options": ["Site", "Office"], "skipped_options": ["site"],
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("label", ["budget range", "CFBUDGET", "Old Notes"])
async def test_create_answers_already_exists_for_a_taken_label_or_name(label):
    patcher, calls = _kylas({("GET", "/v1/entities/lead/fields"): (200, LEAD_FIELDS)})
    with patcher, pytest.raises(AlreadyExistsError) as caught:
        await create_field_logic({"entity": "lead", "label": label, "field_type": "TEXT_FIELD"})

    assert caught.value.existing["id"] in (55, 56)
    assert [c[0] for c in calls] == ["GET"]


@pytest.mark.asyncio
@pytest.mark.parametrize("entity, path, extra", [
    ("product", "/v1/products/fields", {"visibleOnDeal": False, "visibleOnQuotation": False, "regex": None}),
    ("call log", "/v1/call-logs/fields", {}),
    ("meetings", "/v1/meetings/fields", {}),
    ("quotes", "/v1/quotations/fields", {}),
    ("task", "/v1/entities/task/fields", {"regex": None}),
    ("companies", "/v1/companies/fields", {"regex": None}),
])
async def test_create_uses_each_entitys_own_path_and_body(entity, path, extra):
    patcher, calls = _kylas({
        ("GET", path): (200, []),
        ("POST", path): (201, {"id": 7, "name": "cfGstNumber", "displayName": "GST Number", "type": "TEXT_FIELD"}),
    })
    with patcher:
        result = await create_field_logic({"entity": entity, "label": "GST Number", "field_type": "TEXT_FIELD",
                                           "sortable": True})

    body = calls[1][2]
    assert {k: body[k] for k in extra} == extra
    assert ("regex" in body) == ("regex" in extra)
    assert "important" not in body
    assert body["sortable"] is True
    assert result["name"] == "cfGstNumber"


@pytest.mark.asyncio
async def test_create_sets_lengths_a_regex_lookup_and_product_visibility():
    patcher, calls = _kylas({
        ("GET", "/v1/entities/lead/fields"): (200, []),
        ("POST", "/v1/entities/lead/fields"): (200, {"id": 8}),
        ("GET", "/v1/products/fields"): (200, []),
        ("POST", "/v1/products/fields"): (200, {"id": 9}),
    })
    with patcher:
        await create_field_logic({"entity": "lead", "label": "PAN", "field_type": "TEXT_FIELD", "regex": "pan card"})
        await create_field_logic({"entity": "lead", "label": "Notes", "field_type": "PARAGRAPH_TEXT",
                                  "min_length": 10, "max_length": "2000"})
        await create_field_logic({"entity": "lead", "label": "Referrer", "field_type": "LOOK_UP",
                                  "lookup_entity": "contact"})
        await create_field_logic({"entity": "product", "label": "Grade", "field_type": "NUMBER",
                                  "visible_on_deal": True, "max_length": 5})

    posts = [c[2] for c in calls if c[0] == "POST"]
    assert (posts[0]["regex"], posts[0]["min"], posts[0]["max"]) == ("^[A-Z]{5}[0-9]{4}[A-Z]{1}$", 10, 10)
    assert (posts[1]["min"], posts[1]["max"]) == (10, 2000)
    assert posts[2]["lookupForEntity"] == "CONTACT"
    assert (posts[3]["required"], posts[3]["visibleOnDeal"], posts[3]["visibleOnQuotation"], posts[3]["max"]) == (
        False, True, False, 5)


@pytest.mark.asyncio
async def test_create_a_quotation_picklist():
    patcher, calls = _kylas({
        ("GET", "/v1/quotations/fields"): (200, []),
        ("POST", "/v1/quotations/fields"): (201, {"id": 4, "type": "PICK_LIST",
                                                   "pickLists": [{"id": 1, "displayName": "Net 30"}]}),
    })
    with patcher:
        result = await create_field_logic({"entity": "quotation", "label": "Payment Terms", "field_type": "PICK_LIST",
                                           "options": ["Net 30"], "filterable": True})

    assert (calls[1][2]["required"], calls[1][2]["filterable"]) == (False, True)
    assert result["options"] == ["Net 30"]


@pytest.mark.asyncio
@pytest.mark.parametrize("payload, message", [
    ({"entity": "invoice", "label": "A", "field_type": "URL"}, "entity must be one of lead, contact"),
    ({"entity": "lead", "label": "Tier"}, r"field_type is missing\. Ask the user which type of lead field"),
    ({"entity": "lead", "label": "", "field_type": "URL"}, "label is required"),
    ({"entity": "lead", "label": "x" * 51, "field_type": "URL"}, "at most 50 characters; got 51"),
    ({"entity": "lead", "label": "Owner's pick", "field_type": "URL"}, "must not contain quotes"),
    ({"entity": "task", "label": "Tags", "field_type": "MULTI_PICKLIST"}, "field_type for a task field must be one of"),
    ({"entity": "quotation", "label": "Doc", "field_type": "FILE"}, "field_type for a quotation field must be one of"),
    ({"entity": "deal", "label": "Ref", "field_type": "LOOK_UP"}, "field_type for a deal field must be one of"),
    ({"entity": "lead", "label": "Tier", "field_type": "PICK_LIST"}, "options is required for a PICK_LIST field"),
    ({"entity": "lead", "label": "Tier", "field_type": "PICK_LIST", "options": "Gold"}, "options must be a list"),
    ({"entity": "lead", "label": "Tier", "field_type": "PICK_LIST", "options": ["--"]}, "needs at least one letter"),
    ({"entity": "lead", "label": "Note", "field_type": "URL", "options": ["A"]}, "options are only for PICK_LIST"),
    ({"entity": "lead", "label": "Ref", "field_type": "LOOK_UP"}, "lookup_entity must be one of COMPANY, CONTACT"),
    ({"entity": "lead", "label": "Site", "field_type": "URL", "filterable": True}, "filterable cannot be set"),
    ({"entity": "lead", "label": "Hot", "field_type": "CHECKBOX", "sortable": True}, "sortable cannot be set"),
    ({"entity": "task", "label": "Grade", "field_type": "PICK_LIST", "options": ["A"], "sortable": True},
     "sortable cannot be set for 'Grade' \\(PICK_LIST\\) on task"),
    ({"entity": "meeting", "label": "Ref", "field_type": "TEXT_FIELD", "max_length": 20}, "min_length and max_length are only"),
    ({"entity": "lead", "label": "Ref", "field_type": "NUMBER", "regex": "EMAIL"}, "regex is only for custom TEXT_FIELD"),
    ({"entity": "lead", "label": "Ref", "field_type": "TEXT_FIELD", "regex": "aadhaar"}, "regex must be one of NONE, PAN_CARD"),
    ({"entity": "lead", "label": "PAN", "field_type": "TEXT_FIELD", "regex": "PAN_CARD", "max_length": 12},
     "the PAN_CARD regex fixes the length at 10 to 10"),
    ({"entity": "lead", "label": "Ref", "field_type": "TEXT_FIELD", "max_length": 300}, "must be at most 255; got 300"),
    ({"entity": "lead", "label": "Ref", "field_type": "NUMBER", "max_length": 0}, "max_length must be more than 0"),
    ({"entity": "lead", "label": "Ref", "field_type": "TEXT_FIELD", "min_length": 9, "max_length": 5},
     r"min_length \(9\) must not be more than max_length \(5\)"),
    ({"entity": "lead", "label": "Ref", "field_type": "TEXT_FIELD", "min_length": -1}, "whole number, 0 or more"),
    ({"entity": "lead", "label": "Ref", "field_type": "TEXT_FIELD", "visible_on_deal": True},
     "visible_on_deal is only for custom product fields"),
    ({"entity": "company", "label": "PAN", "field_type": "TEXT_FIELD", "regex": "PAN_CARD"},
     "Kylas saves a company field's regex only when the field is changed"),
])
async def test_create_refuses_what_the_field_form_would_refuse_before_calling_kylas(payload, message):
    patcher, calls = _kylas({})
    with patcher, pytest.raises(ValueError, match=message):
        await create_field_logic(payload)
    assert calls == []


# --- field.update -------------------------------------------------------------------

COMPANY_FIELDS = [{"id": 7, "name": "cfSegment", "displayName": "Segment", "type": "PICK_LIST",
                   "standard": False, "active": True}]
COMPANY_DETAIL = {"fieldConfig": None, "field": {
    "id": 7, "name": "cfSegment", "displayName": "Segment", "type": "PICK_LIST", "standard": False,
    "active": True, "required": False, "sortable": True, "filterable": True, "description": "Market segment",
    "important": True, "isUnique": False,
    "picklist": {"id": 3, "picklistValues": [
        {"id": 31, "name": "SMB", "displayName": "SMB", "disabled": False},
        {"id": 32, "name": "RETAIL", "displayName": "Retail", "disabled": True},
    ]},
}}


@pytest.mark.asyncio
async def test_update_sends_every_existing_option_back_with_the_new_ones():
    updated = {**COMPANY_DETAIL["field"], "sortable": False, "picklist": {"picklistValues": [
        {"id": 31, "displayName": "SMB"}, {"id": 32, "displayName": "Retail", "disabled": True},
        {"id": 33, "displayName": "Enterprise"}]}}
    patcher, calls = _kylas({
        ("GET", "/v1/companies/fields"): (200, COMPANY_FIELDS),
        ("GET", "/v1/companies/fields/7"): (200, COMPANY_DETAIL),
        ("PUT", "/v1/companies/fields/7"): (200, updated),
    })
    with patcher:
        result = await update_field_logic({"entity": "company", "field": "segment", "sortable": False,
                                           "add_options": ["Enterprise", "retail", "smb"]})

    assert calls[2] == ("PUT", "/v1/companies/fields/7", {
        "displayName": "Segment", "description": "Market segment", "type": "PICK_LIST", "standard": False,
        "required": False, "sortable": False, "filterable": True, "name": "cfSegment", "isUnique": False,
        "maskConfiguration": {"enabled": False, "profileIds": []},
        "pickLists": [{"id": 31, "name": "SMB", "displayName": "SMB"},
                      {"id": 32, "name": "RETAIL", "displayName": "Retail"},
                      {"id": None, "name": None, "displayName": "Enterprise"}],
    })
    assert result["options"] == ["SMB", "Enterprise"]
    assert result["added_options"] == ["Enterprise"]
    assert result["skipped_options"] == ["retail", "smb"]


LEAD_GST = {"id": 60, "name": "cfGst", "displayName": "GST", "type": "TEXT_FIELD", "standard": False,
            "active": True, "required": True, "important": True, "min": 5, "max": 15, "regex": None,
            "colorConfiguration": [{"color": "red"}], "maskConfiguration": {"enabled": True, "profileIds": [4]}}


@pytest.mark.asyncio
async def test_update_keeps_a_lead_fields_other_settings():
    patcher, calls = _kylas({
        ("GET", "/v1/entities/lead/fields"): (200, [LEAD_GST]),
        ("GET", "/v1/fields/60"): (200, {"field": LEAD_GST, "fieldConfig": None}),
        ("PUT", "/v1/entities/lead/fields/60"): (200, {"id": 60, "displayName": "GSTIN", "type": "TEXT_FIELD",
                                                       "active": True}),
    })
    with patcher:
        result = await update_field_logic({"entity": "lead", "field": "cfGst", "new_label": "GSTIN",
                                           "max_length": 20})

    body = calls[2][2]
    assert (body["displayName"], body["min"], body["max"], body["regex"]) == ("GSTIN", 5, 20, None)
    assert (body["required"], body["important"]) == (True, True)
    assert body["colorConfiguration"] == [{"color": "red"}]
    assert body["maskConfiguration"] == {"enabled": True, "profileIds": [4]}
    assert result["name"] == "cfGst"


@pytest.mark.asyncio
async def test_update_to_a_fixed_length_regex_sets_its_lengths_and_then_locks_them():
    pan = {**LEAD_GST, "regex": "^[A-Z]{5}[0-9]{4}[A-Z]{1}$", "min": 10, "max": 10}
    patcher, calls = _kylas({
        ("GET", "/v1/entities/lead/fields"): (200, [LEAD_GST]),
        ("GET", "/v1/fields/60"): (200, {"field": LEAD_GST}),
        ("PUT", "/v1/entities/lead/fields/60"): (200, pan),
    })
    with patcher:
        await update_field_logic({"entity": "lead", "field": "GST", "regex": "PAN_CARD"})
    assert (calls[2][2]["regex"], calls[2][2]["min"], calls[2][2]["max"]) == ("^[A-Z]{5}[0-9]{4}[A-Z]{1}$", 10, 10)

    patcher, _ = _kylas({
        ("GET", "/v1/entities/lead/fields"): (200, [pan]),
        ("GET", "/v1/fields/60"): (200, {"field": pan}),
    })
    with patcher, pytest.raises(ValueError, match="the PAN_CARD regex fixes the length"):
        await update_field_logic({"entity": "lead", "field": "GST", "max_length": 12})


@pytest.mark.asyncio
async def test_update_of_a_standard_deal_field_sends_no_length_settings():
    field = {"id": 2, "name": "estimatedValue", "displayName": "Value", "type": "NUMBER", "standard": True,
             "active": True, "filterable": False, "min": 1, "max": 15}
    patcher, calls = _kylas({
        ("GET", "/v1/deals/fields"): (200, [field]),
        ("GET", "/v1/deals/fields/2"): (200, {"field": field, "fieldConfig": None}),
        ("PUT", "/v1/deals/fields/2"): (200, {**field, "filterable": True}),
    })
    with patcher:
        await update_field_logic({"entity": "deal", "field": "Value", "filterable": True})

    body = calls[2][2]
    assert "min" not in body and "max" not in body and "important" not in body and "regex" not in body
    assert body["filterable"] is True


@pytest.mark.asyncio
async def test_update_of_a_standard_lead_picklist_keeps_it_standard_in_the_answer():
    source = {"id": 1, "name": "source", "displayName": "Source", "type": "PICK_LIST", "standard": True,
              "active": True, "picklist": {"values": [{"id": 5, "name": "WEB", "displayName": "Web"}]}}
    patcher, calls = _kylas({
        ("GET", "/v1/entities/lead/fields"): (200, [source]),
        ("GET", "/v1/fields/1"): (200, {"field": {k: v for k, v in source.items() if k != "name"}}),
        # sd-config's update answer has no name and no standard
        ("PUT", "/v1/entities/lead/fields/1"): (200, {"id": 1, "displayName": "Source", "type": "PICK_LIST",
                                                      "pickLists": [{"id": 5, "displayName": "Web"},
                                                                    {"id": 6, "displayName": "Walk-in"}]}),
    })
    with patcher:
        result = await update_field_logic({"entity": "lead", "field": "Source", "add_options": ["Walk-in"]})

    assert calls[2][2]["pickLists"] == [{"id": 5, "name": "WEB", "displayName": "Web"},
                                        {"id": None, "name": None, "displayName": "Walk-in"}]
    assert "min" not in calls[2][2] and "regex" not in calls[2][2]
    assert (result["name"], result["standard"], result["options"]) == ("source", True, ["Web", "Walk-in"])


@pytest.mark.asyncio
async def test_update_with_the_regex_it_already_has_writes_nothing():
    pan = {**LEAD_GST, "regex": "^[A-Z]{5}[0-9]{4}[A-Z]{1}$", "min": 10, "max": 10}
    patcher, calls = _kylas({
        ("GET", "/v1/entities/lead/fields"): (200, [pan]),
        ("GET", "/v1/fields/60"): (200, {"field": pan}),
    })
    with patcher:
        result = await update_field_logic({"entity": "lead", "field": "GST", "regex": "pan_card"})

    assert [c[0] for c in calls] == ["GET", "GET"]
    assert result["added_options"] == []


@pytest.mark.asyncio
async def test_update_with_nothing_different_from_kylas_writes_nothing():
    patcher, calls = _kylas({
        ("GET", "/v1/companies/fields"): (200, COMPANY_FIELDS),
        ("GET", "/v1/companies/fields/7"): (200, COMPANY_DETAIL),
    })
    with patcher:
        result = await update_field_logic({"entity": "company", "field": "Segment", "add_options": ["SMB"],
                                           "filterable": True})

    assert [c[0] for c in calls] == ["GET", "GET"]
    assert result["added_options"] == [] and result["skipped_options"] == ["SMB"]


@pytest.mark.asyncio
@pytest.mark.parametrize("entity, path, field, payload, message", [
    ("meeting", "/v1/meetings/fields/3",
     {"id": 3, "name": "title", "displayName": "Title", "type": "TEXT_FIELD", "standard": True, "active": True},
     {"filterable": True}, "filterable cannot be set for 'Title'"),
    ("quotation", "/v1/quotations/fields/3",
     {"id": 3, "name": "units", "displayName": "Units", "type": "PICK_LIST", "standard": True, "active": True},
     {"add_options": ["Box"]}, "Kylas does not take new options on this picklist"),
    ("company", "/v1/companies/fields/3",
     {"id": 3, "name": "industry", "displayName": "Industry", "type": "PICK_LIST", "standard": True, "active": True},
     {"add_options": ["Space"]}, "Kylas does not take new options"),
    ("lead", "/v1/fields/3",
     {"id": 3, "name": "country", "displayName": "Country", "type": "PICK_LIST", "standard": True, "active": True,
      "picklist": {"name": "COUNTRY", "systemDefault": True, "values": []}},
     {"add_options": ["Atlantis"]}, "Kylas does not take new options"),
    ("lead", "/v1/fields/3",
     {"id": 3, "name": "cfGst", "displayName": "GST", "type": "TEXT_FIELD", "standard": False, "active": True},
     {"add_options": ["A"]}, "add_options is only for picklist fields; this one is TEXT_FIELD"),
    ("product", "/v1/products/fields/3",
     {"id": 3, "name": "cfSize", "displayName": "Size", "type": "PICK_LIST", "standard": False, "active": True},
     {"sortable": True}, "sortable cannot be set for 'Size'"),
])
async def test_update_refuses_settings_the_field_form_locks(entity, path, field, payload, message):
    from app.fields import _ENTITIES
    patcher, calls = _kylas({
        ("GET", _ENTITIES[entity]["fields"]): (200, [field]),
        ("GET", path): (200, {"field": field, "fieldConfig": None}),
    })
    with patcher, pytest.raises(ValueError, match=message):
        await update_field_logic({"entity": entity, "field": field["displayName"], **payload})
    assert all(c[0] == "GET" for c in calls)


@pytest.mark.asyncio
@pytest.mark.parametrize("payload, message", [
    ({"entity": "lead", "field": "Source"}, "Nothing to change: give at least one of new_label"),
    ({"entity": "lead", "field": "Nope", "filterable": True}, "No lead field labelled or named 'Nope'. Fields: Budget  Range, Old Notes, Source"),
    ({"entity": "lead", "field": "Old Notes", "filterable": True}, "'Old Notes' is turned off; turn it on with field.set_active"),
    ({"entity": "lead", "field": "Source", "new_label": "budget range"}, "Another lead field is already labelled"),
])
async def test_update_refuses_bad_requests_before_writing(payload, message):
    patcher, calls = _kylas({("GET", "/v1/entities/lead/fields"): (200, LEAD_FIELDS)})
    with patcher, pytest.raises(ValueError, match=message):
        await update_field_logic(payload)
    assert all(c[0] == "GET" for c in calls)


# --- field.set_active ---------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize("entity, fields_path, status_path", [
    ("lead", "/v1/entities/lead/fields", "/v1/entities/55/deactivate-lead-field"),
    ("contact", "/v1/entities/contact/fields", "/v1/entities/55/deactivate-contact-field"),
    ("task", "/v1/entities/task/fields", "/v1/entities/tasks/55/deactivate"),
    ("deal", "/v1/deals/fields", "/v1/deals/55/deactivate"),
    ("company", "/v1/companies/fields", "/v1/companies/55/deactivate"),
    ("product", "/v1/products/fields", "/v1/products/fields/55/deactivate"),
    ("meeting", "/v1/meetings/fields", "/v1/meetings/fields/55/deactivate"),
    ("call_log", "/v1/call-logs/fields", "/v1/call-logs/fields/55/deactivate"),
    ("quotation", "/v1/quotations/fields", "/v1/quotations/fields/55/deactivate"),
])
async def test_set_active_uses_each_entitys_status_path(entity, fields_path, status_path):
    patcher, calls = _kylas({
        ("GET", fields_path): (200, LEAD_FIELDS),
        ("PUT", status_path): (200, None),
    })
    with patcher:
        result = await set_field_active_logic({"entity": entity, "field": "Budget Range", "active": False})

    assert calls[1] == ("PUT", status_path, None)
    assert (result["active"], result["required"], result["filterable"], result["changed"]) == (
        False, False, False, True)


@pytest.mark.asyncio
async def test_set_active_turns_a_field_on_and_skips_one_already_in_that_state():
    patcher, calls = _kylas({
        ("GET", "/v1/entities/lead/fields"): (200, LEAD_FIELDS),
        ("PUT", "/v1/entities/56/activate-lead-field"): (200, None),
    })
    with patcher:
        turned_on = await set_field_active_logic({"entity": "lead", "field": "old notes", "active": "true"})
        already = await set_field_active_logic({"entity": "lead", "field": "Budget Range", "active": True})

    assert turned_on["changed"] is True and turned_on["active"] is True
    assert already["changed"] is False
    assert [c[1] for c in calls if c[0] == "PUT"] == ["/v1/entities/56/activate-lead-field"]


@pytest.mark.asyncio
async def test_set_active_refuses_standard_fields_and_a_missing_flag():
    patcher, _ = _kylas({("GET", "/v1/entities/lead/fields"): (200, LEAD_FIELDS)})
    with patcher:
        with pytest.raises(ValueError, match="'Source' is a standard field"):
            await set_field_active_logic({"entity": "lead", "field": "Source", "active": False})
        with pytest.raises(ValueError, match="active is required"):
            await set_field_active_logic({"entity": "lead", "field": "Source"})


# --- through the generic tools --------------------------------------------------------

def test_list_tool_shows_the_field_ids():
    results = json.loads(list_tool(bucket="field"))["results"]
    assert {(r["id"], r["intent"]) for r in results} == {
        ("field.create", "create"), ("field.update", "update"), ("field.set_active", "set_active")}


@pytest.mark.asyncio
async def test_build_payload_gives_each_field_id_its_own_schema():
    create = json.loads(await build_payload("field.create"))
    update = json.loads(await build_payload("field.update"))
    active = json.loads(await build_payload("field.set_active"))

    assert create["schema"]["required"] == ["entity", "label", "field_type"]
    assert {"regex", "min_length", "max_length", "visible_on_deal"} <= set(create["schema"]["properties"])
    assert "important" not in create["schema"]["properties"]
    assert "required" not in create["schema"]["properties"] and "required" not in update["schema"]["properties"]
    assert "quotation" in create["schema"]["properties"]["entity"]["enum"]
    assert "LOOK_UP" in create["schema"]["properties"]["field_type"]["enum"]
    assert "options" in create["schema"]["properties"]
    assert update["schema"]["required"] == ["entity", "field"]
    assert "add_options" in update["schema"]["properties"]
    assert active["schema"]["required"] == ["entity", "field", "active"]
    assert create["read_only"] is False and active["read_only"] is False


@pytest.mark.asyncio
async def test_execute_request_returns_the_created_field():
    patcher, _ = _kylas({
        ("GET", "/v1/deals/fields"): (200, []),
        ("POST", "/v1/deals/fields"): (200, {"id": 5, "name": "cfLossNote", "displayName": "Loss Note",
                                              "type": "PARAGRAPH_TEXT", "active": True}),
    })
    with patcher:
        result = json.loads(await execute_request("field.create", {
            "entity": "deal", "label": "Loss Note", "field_type": "PARAGRAPH_TEXT"}))

    assert result["ok"] is True
    assert result["data"]["id"] == 5 and result["data"]["name"] == "cfLossNote"


@pytest.mark.asyncio
async def test_execute_request_answers_already_exists_with_the_existing_field():
    patcher, _ = _kylas({("GET", "/v1/entities/lead/fields"): (200, LEAD_FIELDS)})
    with patcher:
        result = json.loads(await execute_request("field.create", {
            "entity": "lead", "label": "Budget Range", "field_type": "PICK_LIST", "options": ["A"]}))

    assert result["ok"] is False
    assert result["error"]["code"] == "ALREADY_EXISTS"
    assert result["error"]["existing"] == {"id": 55, "name": "cfBudget", "label": "Budget  Range",
                                           "type": "PICK_LIST", "standard": False, "active": True}


@pytest.mark.asyncio
async def test_execute_request_passes_a_kylas_refusal_through_with_its_body():
    patcher, _ = _kylas({
        ("GET", "/v1/deals/fields"): (200, []),
        ("POST", "/v1/deals/fields"): (400, {"code": "01001018", "message": "Uhoh! field name already exists"}),
    })
    with patcher:
        result = json.loads(await execute_request("field.create", {
            "entity": "deal", "label": "Loss Note", "field_type": "URL"}))

    assert result["ok"] is False
    assert result["error"]["code"] == "400"
    assert "01001018" in json.dumps(result["error"])


@pytest.mark.asyncio
async def test_execute_request_reports_a_bad_payload():
    result = json.loads(await execute_request("field.set_active", {"entity": "lead", "field": "X", "active": "maybe"}))

    assert result["error"]["code"] == "BAD_PAYLOAD"
    assert "active must be true or false" in result["error"]["message"]


def test_every_field_id_has_its_registry_entry_and_schema():
    for endpoint_id in tools._SETUP_WRITE_ROUTERS:
        assert endpoint_id in tools._REGISTRY
        assert tools._REGISTRY_ID_TO_META_TOOL[endpoint_id] in tools._ORIGINAL_TOOL_PARAMETERS


@pytest.mark.parametrize("endpoint_id", ["field.create", "field.update"])
def test_a_field_gets_no_record_link(endpoint_id):
    text = json.dumps({"ok": True, "status": 200, "data": {"id": 101, "name": "cfBudget", "label": "Budget"}})
    assert links_for(endpoint_id, tools._REGISTRY[endpoint_id], {"entity": "lead"}, text) == []
