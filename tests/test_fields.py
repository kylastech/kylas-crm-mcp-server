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
    for method in ("GET", "POST", "PUT", "DELETE"):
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
            "entity": " Lead ", "label": "  Visit   Type ", "field_type": "pick_list",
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
    ("product", "/v1/products/fields", {"visibleOnDeal": False, "visibleOnQuotation": False}),
    ("call_log", "/v1/call-logs/fields", {}),
    ("meeting", "/v1/meetings/fields", {}),
    ("quotation", "/v1/quotations/fields", {}),
    ("task", "/v1/entities/task/fields", {}),
    ("company", "/v1/companies/fields", {}),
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
    assert "regex" not in body and "min" not in body
    assert "important" not in body
    assert body["sortable"] is True
    assert result["name"] == "cfGstNumber"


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
    ({"entity": "leads", "label": "A", "field_type": "URL"}, "entity must be one of lead, contact.*got 'leads'"),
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
    ({"entity": "lead", "label": "Ref", "field_type": "LOOK_UP"}, "field_type for a lead field must be one of"),
    ({"entity": "lead", "label": "Site", "field_type": "URL", "filterable": True}, "filterable cannot be set"),
    ({"entity": "lead", "label": "Hot", "field_type": "CHECKBOX", "sortable": True}, "sortable cannot be set"),
    ({"entity": "task", "label": "Grade", "field_type": "PICK_LIST", "options": ["A"], "sortable": True},
     "sortable cannot be set for 'Grade' \\(PICK_LIST\\) on task"),
    ({"entity": "lead", "label": "Ref", "field_type": "TEXT_FIELD", "description": "x" * 2551},
     "description must be at most 2550 characters"),
    ({"entity": "lead", "label": "PAN", "field_type": "TEXT_FIELD", "regex": "PAN_CARD"},
     "field.create does not set regex; it takes only entity, label, field_type"),
    ({"entity": "lead", "label": "Ref", "field_type": "TEXT_FIELD", "min_length": 2, "max_length": 20},
     "field.create does not set max_length, min_length"),
    ({"entity": "product", "label": "Grade", "field_type": "NUMBER", "visible_on_deal": True},
     "field.create does not set visible_on_deal"),
    ({"entity": "lead", "label": "Ref", "field_type": "LOOK_UP", "lookup_entity": "CONTACT"},
     "field.create does not set lookup_entity"),
    ({"entity": "lead", "label": "Ref", "field_type": "TEXT_FIELD", "required": True},
     "field.create does not set required"),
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

    # The field as read, with sortable changed, the options as pickLists and masking off.
    assert calls[2] == ("PUT", "/v1/companies/fields/7", {
        **COMPANY_DETAIL["field"], "sortable": False,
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
                                           "description": "Tax number"})

    body = calls[2][2]
    assert (body["displayName"], body["description"]) == ("GSTIN", "Tax number")
    assert (body["min"], body["max"], body["regex"]) == (5, 15, None)  # sent back as they were
    assert (body["required"], body["important"]) == (True, True)
    assert body["colorConfiguration"] == [{"color": "red"}]
    assert body["maskConfiguration"] == {"enabled": True, "profileIds": [4]}
    assert result["name"] == "cfGst"


@pytest.mark.asyncio
@pytest.mark.parametrize("extra", [{"regex": "PAN_CARD"}, {"max_length": 12}, {"visible_on_quotation": True},
                                   {"required": True}])
async def test_update_refuses_settings_it_does_not_take_before_calling_kylas(extra):
    patcher, calls = _kylas({})
    with patcher, pytest.raises(ValueError, match=f"field.update does not set {next(iter(extra))}"):
        await update_field_logic({"entity": "lead", "field": "GST", "new_label": "GSTIN", **extra})
    assert calls == []


@pytest.mark.asyncio
async def test_update_sends_the_field_back_as_read_with_only_the_change():
    read = {**LEAD_GST, "futureSetting": {"mode": "strict"}, "lookupForEntity": None, "createdAt": "2026-01-01",
            "updatedBy": 4, "recordActions": {"update": True}, "picklist": None}
    patcher, calls = _kylas({
        ("GET", "/v1/entities/lead/fields"): (200, [LEAD_GST]),
        ("GET", "/v1/fields/60"): (200, {"field": read, "fieldConfig": {"x": 1}}),
        ("PUT", "/v1/entities/lead/fields/60"): (200, read),
    })
    with patcher:
        await update_field_logic({"entity": "lead", "field": "GST", "description": "Tax number"})

    body = calls[2][2]
    assert body == {**read, "description": "Tax number", "pickLists": None}
    assert body["futureSetting"] == {"mode": "strict"}  # a key we do not know goes back unchanged


@pytest.mark.asyncio
async def test_a_product_update_takes_the_options_from_the_field_read_not_the_list():
    listed = {"id": 5, "name": "cfGrade", "displayName": "Grade", "type": "PICK_LIST", "standard": False,
              "active": True, "pickLists": [{"id": 1, "name": "A", "displayName": "A"}]}
    read = {**{k: v for k, v in listed.items() if k != "pickLists"},
            "picklist": {"id": 2, "name": "GRADE", "values": [
                {"id": 1, "name": "A", "displayName": "A", "disabled": False},
                {"id": 3, "name": "OLD", "displayName": "Old", "disabled": True}]}}
    patcher, calls = _kylas({
        ("GET", "/v1/products/fields"): (200, [listed]),
        ("GET", "/v1/products/fields/5"): (200, {"fieldConfig": None, "field": read}),
        ("PUT", "/v1/products/fields/5"): (200, {**listed, "pickLists": [
            {"id": 1, "displayName": "A"}, {"id": 3, "displayName": "Old", "disabled": True},
            {"id": 4, "displayName": "B"}]}),
    })
    with patcher:
        result = await update_field_logic({"entity": "product", "field": "Grade", "add_options": ["B", "old"]})

    assert calls[2][2]["pickLists"] == [{"id": 1, "name": "A", "displayName": "A"},
                                        {"id": 3, "name": "OLD", "displayName": "Old"},
                                        {"id": None, "name": None, "displayName": "B"}]
    assert result["options"] == ["A", "B"]  # from the update answer; turned-off "Old" not listed
    assert result["skipped_options"] == ["old"]


@pytest.mark.asyncio
@pytest.mark.parametrize("entity, detail_path", [("meeting", "/v1/meetings/fields/8"),
                                                 ("call_log", "/v1/call-logs/fields/8"),
                                                 ("quotation", "/v1/quotations/fields/8")])
async def test_rails_entities_read_options_from_picklist_values_without_a_wrapper(entity, detail_path):
    from app.fields import _ENTITIES
    field = {"id": 8, "name": "cfStage", "displayName": "Stage", "type": "PICK_LIST", "standard": False,
             "active": True, "picklist": {"id": 2, "displayName": "Stage", "picklistValues": [
                 {"id": 21, "name": "NEW", "displayName": "New", "systemDefault": False, "disabled": False}]}}
    patcher, calls = _kylas({
        ("GET", _ENTITIES[entity]["fields"]): (200, [field]),
        ("GET", detail_path): (200, field),
        ("PUT", _ENTITIES[entity]["update"].format(id=8)): (200, field),
    })
    with patcher:
        await update_field_logic({"entity": entity, "field": "Stage", "add_options": ["Won"]})

    assert calls[2][2]["pickLists"] == [{"id": 21, "name": "NEW", "displayName": "New"},
                                        {"id": None, "name": None, "displayName": "Won"}]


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
@pytest.mark.parametrize("entity, field, payload", [
    ("deal", {"id": 3, "name": "price", "displayName": "Price", "type": "NUMBER", "standard": True}, {"filterable": True}),
    ("company", {"id": 3, "name": "address", "displayName": "Address", "type": "TEXT_FIELD", "standard": True},
     {"sortable": True}),
    ("quotation", {"id": 3, "name": "totalAmount", "displayName": "Total", "type": "NUMBER", "standard": True},
     {"sortable": True}),
    ("lead", {"id": 3, "name": "country", "displayName": "Country", "type": "PICK_LIST", "standard": True,
              "picklist": {"name": "COUNTRY", "systemDefault": True, "values": []}}, {"add_options": ["Atlantis"]}),
])
async def test_standard_fields_the_tool_does_not_lock_are_left_to_kylas(entity, field, payload):
    from app.fields import _ENTITIES
    field = {**field, "active": True}
    detail = _ENTITIES[entity]["detail"].format(id=3)
    patcher, calls = _kylas({
        ("GET", _ENTITIES[entity]["fields"]): (200, [field]),
        ("GET", detail): (200, {"field": field}),
        ("PUT", _ENTITIES[entity]["update"].format(id=3)): (200, field),
    })
    with patcher:
        await update_field_logic({"entity": entity, "field": field["displayName"], **payload})
    assert [c[0] for c in calls] == ["GET", "GET", "PUT"]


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


# --- field.update: renaming, turning on or off and deleting options ------------------------

def _stage_field(**extra):
    """A custom picklist with options on (New, Lost, Gone) and off (Old)."""
    return {"id": 8, "name": "cfStage", "displayName": "Stage", "type": "PICK_LIST", "standard": False,
            "active": True, **extra,
            "picklist": {"id": 2, "values": [
                {"id": 21, "name": "NEW", "displayName": "New", "disabled": False},
                {"id": 22, "name": "OLD", "displayName": "Old", "disabled": True},
                {"id": 23, "name": "LOST", "displayName": "Lost", "disabled": False},
                {"id": 24, "name": "GONE", "displayName": "Gone", "disabled": False}]}}


# (rename path, status path without the action, delete path), as Kylas's field page calls them.
_OPTION_CALLS = {
    "lead": ("/v1/picklist-values/{v}", "/v1/picklist-values/{v}/{a}?entityType=LEAD",
             "/v1/leads/picklists/cfStage?id={v}&value={n}"),
    "contact": ("/v1/picklist-values/{v}", "/v1/picklist-values/{v}/{a}?entityType=CONTACT",
                "/v1/contacts/picklists/cfStage?id={v}&value={n}"),
    "task": ("/v1/picklist-values/{v}", "/v1/picklist-values/{v}/{a}?entityType=TASK",
             "/v1/tasks/picklists/cfStage?id={v}&value={n}"),
    "deal": ("/v1/deals/picklists/picklist-values/{v}", "/v1/deals/picklists/picklist-values/{v}/{a}",
             "/v1/deals/picklists/cfStage/picklist-values/{v}"),
    "company": ("/v1/companies/picklists/cfStage/picklist-values/{v}",
                "/v1/companies/picklists/cfStage/picklist-values/{v}/{a}",
                "/v1/companies/picklists/cfStage/picklist-values/{v}"),
    "product": ("/v1/products/picklists/picklist-values/{v}", "/v1/products/picklists/2/picklist-values/{v}/{a}",
                "/v1/products/picklists/2/picklist-values/{v}"),
    "meeting": ("/v1/meetings/picklist/2/picklist-value/{v}", "/v1/meetings/picklist/2/picklist-value/{v}/{a}",
                "/v1/meetings/picklist/2/picklist-value/{v}"),
    "call_log": ("/v1/call-logs/picklist/2/picklist-value/{v}", "/v1/call-logs/picklist/2/picklist-value/{v}/{a}",
                 "/v1/call-logs/picklist/2/picklist-value/{v}"),
    "quotation": ("/v1/quotations/picklist/2/picklist-value/{v}",
                  "/v1/quotations/picklist/2/picklist-value/{v}/{a}",
                  "/v1/quotations/picklist/2/picklist-value/{v}"),
}


def _stage_routes(entity, field, more=None):
    from app.fields import _ENTITIES
    return {("GET", _ENTITIES[entity]["fields"]): (200, [field]),
            ("GET", _ENTITIES[entity]["detail"].format(id=8)): (200, field), **(more or {})}


@pytest.mark.asyncio
@pytest.mark.parametrize("entity", list(_OPTION_CALLS))
async def test_option_changes_use_each_options_own_call_in_order(entity):
    rename, status, delete = _OPTION_CALLS[entity]
    field = _stage_field()
    patcher, calls = _kylas(_stage_routes(
        entity, field,
        {("PUT", rename.format(v=21)): (200, {"id": 21}),
           ("PUT", status.format(v=22, a="enable")): (200, True),
           ("PUT", status.format(v=23, a="disable")): (200, True),
           ("DELETE", delete.format(v=24, n="GONE")): (200, None)}))
    with patcher:
        result = await update_field_logic({
            "entity": entity, "field": "Stage", "rename_options": [{"from": "new", "to": "Fresh"}],
            "enable_options": ["Old"], "disable_options": ["lost"], "delete_options": ["Gone"]})

    rename_body = ({"id": 21, "name": "Fresh"} if entity in ("deal", "company") else
                   {"id": 21, "name": "NEW", "displayName": "Fresh", "disabled": False})
    assert calls[2:] == [("PUT", rename.format(v=21), rename_body),
                         ("PUT", status.format(v=22, a="enable"), None),
                         ("PUT", status.format(v=23, a="disable"), None),
                         ("DELETE", delete.format(v=24, n="GONE"), None)]  # no field save: nothing else changed
    assert result["options"] == ["Fresh", "Old"]
    assert result["renamed_options"] == [{"from": "New", "to": "Fresh"}]
    assert (result["enabled_options"], result["disabled_options"], result["deleted_options"]) == (
        ["Old"], ["Lost"], ["Gone"])
    assert result["added_options"] == []


@pytest.mark.asyncio
async def test_option_changes_run_after_the_field_is_saved():
    field = _stage_field(sortable=False)
    saved = {**field, "filterable": True, "picklist": {"id": 2, "values": [
        *field["picklist"]["values"], {"id": 25, "name": "WON", "displayName": "Won", "disabled": False}]}}
    patcher, calls = _kylas(_stage_routes(
        "deal", field,
        {("PUT", "/v1/deals/fields/8"): (200, saved),
           ("PUT", "/v1/deals/picklists/picklist-values/21"): (200, {"id": 21})}))
    with patcher:
        result = await update_field_logic({"entity": "deal", "field": "Stage", "filterable": True,
                                           "add_options": ["Won"],
                                           "rename_options": [{"from": "New", "to": "Fresh"}]})

    assert [(c[0], c[1]) for c in calls[2:]] == [("PUT", "/v1/deals/fields/8"),
                                                 ("PUT", "/v1/deals/picklists/picklist-values/21")]
    # The save sends the option back as read; the rename after it changes it.
    assert calls[2][2]["pickLists"][0] == {"id": 21, "name": "NEW", "displayName": "New"}
    assert result["options"] == ["Fresh", "Lost", "Gone", "Won"]
    assert result["added_options"] == ["Won"] and result["filterable"] is True


@pytest.mark.asyncio
async def test_lead_option_delete_sends_the_option_name_encoded():
    field = _stage_field()
    field["picklist"]["values"][3]["name"] = "GONE & DONE"
    patcher, calls = _kylas(_stage_routes(
        "lead", field, {("DELETE", "/v1/leads/picklists/cfStage?id=24&value=GONE%20%26%20DONE"): (200, None)}))
    with patcher:
        await update_field_logic({"entity": "lead", "field": "Stage", "delete_options": ["Gone"]})
    assert calls[2][:2] == ("DELETE", "/v1/leads/picklists/cfStage?id=24&value=GONE%20%26%20DONE")


@pytest.mark.asyncio
@pytest.mark.parametrize("field, payload, message", [
    (_stage_field(standard=True), {"disable_options": ["New"]},
     "'Stage' is a standard field; options can be renamed, turned on or off, or deleted only on custom fields"),
    ({**_stage_field(), "type": "TEXT_FIELD", "picklist": None}, {"delete_options": ["New"]},
     "only for picklist fields; 'Stage' is TEXT_FIELD"),
    (_stage_field(), {"delete_options": ["Maybe"]},
     "delete_options: 'Stage' has no option 'Maybe'. Its options: New, Old (off), Lost, Gone"),
    (_stage_field(), {"rename_options": [{"from": "New", "to": "lost"}]},
     "rename_options: 'Stage' already has an option 'lost'"),
    (_stage_field(), {"rename_options": [{"from": "New", "to": "Fresh"}], "delete_options": ["new"]},
     "'new' is in both rename_options and delete_options"),
    (_stage_field(), {"add_options": ["Fresh"], "rename_options": [{"from": "New", "to": "Fresh"}]},
     "'Fresh' is in both add_options and rename_options"),
    (_stage_field(), {"rename_options": [{"from": "New"}]}, "rename_options must be a list of"),
    (_stage_field(), {"disable_options": ["New", "Lost"], "delete_options": ["Gone"]},
     "At least one option of 'Stage' must stay on"),
])
async def test_option_changes_are_checked_before_anything_is_sent(field, payload, message):
    patcher, calls = _kylas(_stage_routes("deal", field))
    with patcher, pytest.raises(ValueError) as error:
        await update_field_logic({"entity": "deal", "field": "Stage", **payload})
    assert message in str(error.value)
    assert [c[0] for c in calls] == ["GET", "GET"]


@pytest.mark.asyncio
async def test_a_new_option_lets_the_last_one_on_be_turned_off():
    field = _stage_field()
    saved = {**field, "picklist": {"id": 2, "values": [
        *field["picklist"]["values"], {"id": 25, "name": "WON", "displayName": "Won", "disabled": False}]}}
    routes = {("PUT", "/v1/deals/fields/8"): (200, saved)}
    routes.update({("PUT", f"/v1/deals/picklists/picklist-values/{v}/disable"): (200, True) for v in (21, 23, 24)})
    patcher, calls = _kylas(_stage_routes("deal", field, routes))
    with patcher:
        result = await update_field_logic({"entity": "deal", "field": "Stage", "add_options": ["Won"],
                                           "disable_options": ["New", "Lost", "Gone"]})
    assert result["options"] == ["Won"]


@pytest.mark.asyncio
async def test_options_already_as_asked_are_skipped_without_a_call():
    field = _stage_field()
    field["picklist"]["values"][0]["displayName"] = "Fresh"  # renamed by an earlier run
    patcher, calls = _kylas(_stage_routes("deal", field))
    with patcher:
        result = await update_field_logic({
            "entity": "deal", "field": "Stage", "rename_options": [{"from": "New", "to": "Fresh"}],
            "enable_options": ["Lost"], "disable_options": ["Old"]})
    assert [c[0] for c in calls] == ["GET", "GET"]
    assert result["skipped_options"] == ["New", "Lost", "Old"]
    assert "renamed_options" not in result and result["options"] == ["Fresh", "Lost", "Gone"]


@pytest.mark.asyncio
async def test_a_failed_option_call_says_what_was_already_done():
    from app.client import KylasAPIError
    field = _stage_field()
    refusal = {"code": "011007", "message": "Picklist value is associated with deals"}
    patcher, calls = _kylas(_stage_routes(
        "deal", field,
        {("PUT", "/v1/deals/fields/8"): (200, field),
           ("PUT", "/v1/deals/picklists/picklist-values/21"): (200, {"id": 21}),
           ("DELETE", "/v1/deals/picklists/cfStage/picklist-values/24"): (400, refusal)}))
    with patcher, pytest.raises(KylasAPIError) as error:
        await update_field_logic({"entity": "deal", "field": "Stage", "description": "Deal stage",
                                  "rename_options": [{"from": "New", "to": "Fresh"}],
                                  "delete_options": ["Gone", "Lost"]})

    assert error.value.status_code == 400 and json.loads(error.value.response_body) == refusal
    assert error.value.message == (
        "Could not delete option 'Gone': Delete deal option failed: 400. Already done: the field's other "
        "changes were saved; renamed 'New' to 'Fresh'. Not tried: delete 'Lost'.")
    assert calls[-1][0] == "DELETE" and len(calls) == 5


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
    assert set(create["schema"]["properties"]) == {"entity", "label", "field_type", "options", "description",
                                                   "filterable", "sortable"}
    assert "quotation" in create["schema"]["properties"]["entity"]["enum"]
    assert "LOOK_UP" not in create["schema"]["properties"]["field_type"]["enum"]
    assert update["schema"]["required"] == ["entity", "field"]
    assert set(update["schema"]["properties"]) == {"entity", "field", "new_label", "description", "filterable",
                                                   "sortable", "add_options", "rename_options", "enable_options",
                                                   "disable_options", "delete_options"}
    assert update["schema"]["$defs"]["OptionRename"]["required"] == ["from", "to"]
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
