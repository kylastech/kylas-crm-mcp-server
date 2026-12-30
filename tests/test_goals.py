"""goal.*: the tenant's choices listed and taken by field or label, targets by user email or id or
by product name or id, report filters checked and written as a goal keeps them, duplicates, the
whole goal sent back on update, turning on and off, the checks made before any write, and the
wiring through list_tool / build_payload / execute_request."""

import json
from contextlib import contextmanager
from unittest.mock import AsyncMock, patch

import pytest

from app import tools
from app.config_write import AlreadyExistsError
from app.goals import (create_goal_logic, goal_options_logic, search_goals_logic, set_goal_active_logic,
                       update_goal_logic)
from app.resource_links import links_for
from app.tools import build_payload, execute_request, list_tool
from tests.fake_kylas import fake_kylas

GOALS_SEARCH = "/v1/reports/goals/search?page=0&size=50&sort=name,asc"
USERS_SEARCH = "/v1/users/search?page=0&size=50&sort=firstName,asc"
PRODUCTS_SEARCH = "/v1/products/search?page=0&size=30"
ME = {"id": 21, "firstName": "Abhi", "lastName": "K", "timezone": "Asia/Kolkata"}

METRICS = [{"type": "COUNT", "field": "id", "header": "Id"},
           {"type": "SUM", "field": "requirementBudget", "header": "Budget"}]


def _dimension(id_, header, kind="LOOK_UP", entity="USER", active=True):
    return {"id": id_, "header": header, "fieldType": kind, "active": active, "filterable": True,
            "lookup": {"entity": entity, "lookupUrl": "/users/lookup"}, "supportedMetrics": METRICS,
            "requiredFilters": []}


def _filter(id_, header, kind, **more):
    return {"id": id_, "header": header, "fieldType": kind, "active": True, "filterable": True, **more}


SOURCE = _filter("source", "Source", "PICK_LIST", isInternal=False, picklist={"picklistValues": [
    {"id": 11, "name": "GOOGLE", "displayName": "Google"}, {"id": 12, "name": "WEBSITE", "displayName": "Website"}]})
FREQUENCIES = [{"name": name, "displayName": name.title()}
               for name in ("DAILY", "WEEKLY", "MONTHLY", "QUARTERLY", "ANNUALLY")]
LEAD_CONFIG = {"entity": "lead", "frequencies": FREQUENCIES, "dimensions": [
    _dimension("ownerId", "Owner"), _dimension("createdBy", "Created By"),
    _dimension("source", "Source", kind="PICK_LIST"), _dimension("updatedBy", "Updated By", active=False),
], "filters": [_filter("createdAt", "Created At", "DATETIME_PICKER"),
               _filter("convertedAt", "Converted At", "DATETIME_PICKER"), SOURCE]}
DEAL_CONFIG = {"entity": "deal", "frequencies": FREQUENCIES,
               "filters": [_filter("createdAt", "Created At", "DATETIME_PICKER")],
               "dimensions": [_dimension("products", "Products", entity="PRODUCT")]}

ASHA = {"id": 31, "firstName": "Asha", "lastName": "Rao", "email": "asha@example.com"}
RAVI = {"id": 32, "firstName": "Ravi", "lastName": "Shah", "email": "ravi@example.com"}

# As Kylas reads a goal.
GOAL = {"id": 5, "name": "Monthly new leads", "description": None, "entityType": "LEAD", "value": 70.0,
        "dimension": {"field": "ownerId", "header": "Owner", "format": None, "fieldType": "LOOK_UP",
                      "lookupEntity": "USER", "primaryField": None, "property": None},
        "metric": {"field": "id", "header": "Number of Leads", "type": "COUNT", "fieldType": "ID"},
        "frequency": {"type": "MONTHLY", "start": None, "end": None, "header": "Monthly"},
        "dateRange": {"operator": "current_month", "field": "createdAt", "header": "Created At", "type": "date",
                      "value": None, "fieldType": "DATETIME_PICKER", "primaryField": None, "property": None},
        "filters": [], "owners": [{"id": 21, "name": "Abhi K"}], "showOthersProgress": True, "active": True,
        "fieldValues": [
            {"fieldName": "ownerId", "fieldType": "LOOK_UP", "fieldValueId": 31, "fieldValueName": "Asha Rao",
             "value": 40.0, "lookupEntity": "USER"},
            {"fieldName": "ownerId", "fieldType": "LOOK_UP", "fieldValueId": 32, "fieldValueName": "Ravi Shah",
             "value": 30.0, "lookupEntity": "USER"}],
        "defaultReportId": 900}
LISTED = {"content": [GOAL, {**GOAL, "id": 6, "name": "Weekly calls", "entityType": "CALL", "active": False}],
          "totalElements": 2, "totalPages": 1}
SUMMARY = {"id": 5, "name": "Monthly new leads", "entity": "lead", "dimension": "Owner", "metric": "Number of Leads",
           "frequency": "MONTHLY", "total": 70.0, "active": True}


@contextmanager
def _kylas(routes=None):
    patcher, calls = fake_kylas({
        ("GET", "/v1/reports/goals/config/leads"): (200, LEAD_CONFIG),
        ("GET", "/v1/reports/goals/config/deals"): (200, DEAL_CONFIG),
        ("POST", GOALS_SEARCH): (200, LISTED),
        ("GET", "/v1/reports/goals/5"): (200, GOAL),
        ("GET", "/v1/reports/goals/99"): (404, {"errorCode": "01701004", "message": "Goal not found"}),
        ("POST", "/v1/reports/goals"): (200, {"id": 9, "name": "x", "defaultReportId": 901}),
        ("PUT", "/v1/reports/goals/5"): (200, GOAL),
        ("PUT", "/v1/reports/goals/5/deactivate"): (200, False),
        ("PUT", "/v1/reports/goals/6/activate"): (200, True),
        ("POST", USERS_SEARCH): (200, {"content": [ASHA, RAVI]}),
        ("GET", "/v1/users/21"): (200, ME),
        ("GET", "/v1/users/31"): (200, ASHA),
        ("GET", "/v1/users/32"): (200, RAVI),
        ("POST", PRODUCTS_SEARCH): (200, {"content": [{"id": 71, "name": "Gold Plan"}], "totalPages": 1}),
        ("GET", "/v1/products/71"): (200, {"id": 71, "name": "Gold Plan", "isActive": True}),
        **(routes or {}),
    })
    with patcher, patch("app.goals._fetch_current_user", AsyncMock(return_value=ME)), \
            patch("app.goals._fetch_tenant_currency", AsyncMock(return_value="INR")), \
            patch("app.goals._fetch_entity_labels", AsyncMock(return_value={"LEAD": {"displayNamePlural": "Leads"}})):
        yield calls


def _writes(calls):
    return [(method, path, body) for method, path, body in calls
            if method == "PUT" or (method == "POST" and "/search?" not in path)]


def _payload(**change):
    return {"name": "New leads per owner", "entity": "lead", "dimension": "Owner",
            "metric": {"type": "count", "field": "id"}, "frequency": "Monthly",
            "targets": [{"user": "Asha@Example.com", "value": 40}, {"user": 32, "value": 30.5}], **change}


# --- goal.options / goal.search ----------------------------------------------------------

@pytest.mark.asyncio
async def test_options_list_the_dimensions_with_targets_their_metrics_dates_and_filters():
    with _kylas() as calls:
        result = await goal_options_logic({"entity": "Leads"})
    assert calls == [("GET", "/v1/reports/goals/config/leads", None)]
    assert result["entity"] == "lead"
    assert result["dimensions"] == [
        {"field": field, "label": label, "targets": "users", "metrics": [
            {"type": "COUNT", "field": "id", "label": "Number of Leads"},
            {"type": "SUM", "field": "requirementBudget", "label": "Sum of Budget"}]}
        for field, label in (("ownerId", "Owner"), ("createdBy", "Created By"))]
    assert result["date_fields"] == [{"field": "createdAt", "label": "Created At"},
                                     {"field": "convertedAt", "label": "Converted At"}]
    assert result["frequencies"] == ["DAILY", "WEEKLY", "MONTHLY", "QUARTERLY", "ANNUALLY"]
    assert any(line.startswith("  • 'source' Source [PICK_LIST]") for line in result["filters"])
    assert any("Google (11, 'GOOGLE')" in line for line in result["filters"])


@pytest.mark.asyncio
async def test_options_write_a_count_of_calls_as_kylas_form_does():
    config = {**LEAD_CONFIG, "entity": "call", "dimensions": [_dimension("ownerId", "Owner")]}
    with _kylas({("GET", "/v1/reports/goals/config/calls"): (200, config)}) as calls:
        result = await goal_options_logic({"entity": "call_log"})
    assert calls[0][1] == "/v1/reports/goals/config/calls"
    assert result["dimensions"][0]["metrics"][0]["label"] == "Number of Call logs"


@pytest.mark.asyncio
async def test_options_refuse_an_entity_without_goals():
    with _kylas(), pytest.raises(ValueError, match="entity must be one of lead, deal, meeting, call"):
        await goal_options_logic({"entity": "contact"})


@pytest.mark.asyncio
async def test_search_sends_each_filter_and_lists_goals_on_and_off():
    with _kylas() as calls:
        result = await search_goals_logic({"text": " new ", "entity": "lead", "active": "false"})
    assert [(r["field"], r["operator"], r["type"], r["value"]) for r in calls[0][2]["jsonRules"]] == [
        ("name", "contains", "string", "new"), ("entityType", "equal", "string", "LEAD"),
        ("active", "equal", "boolean", False)]
    assert [(method, path) for method, path, _ in calls] == [("POST", GOALS_SEARCH)]
    assert result == {"count": 2, "total": 2, "page": 0, "total_pages": 1, "goals": [
        SUMMARY, {**SUMMARY, "id": 6, "name": "Weekly calls", "entity": "call", "active": False}]}


# --- goal.create -------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_create_sends_the_goal_as_kylas_form_does_with_the_caller_as_owner():
    with _kylas() as calls:
        result = await create_goal_logic(_payload())
    assert _writes(calls) == [("POST", "/v1/reports/goals", {
        "name": "New leads per owner", "description": None, "entityType": "LEAD", "value": 70.5,
        "dimensions": [{"field": "ownerId", "header": "Owner", "fieldType": "LOOK_UP", "lookupEntity": "USER",
                        "format": None}],
        "metrics": [{"type": "COUNT", "field": "id", "fieldType": "ID", "header": "Number of Leads"}],
        "frequency": {"type": "MONTHLY", "start": None, "end": None, "header": "Monthly"},
        "dateRange": {"field": "createdAt", "fieldType": "DATETIME_PICKER", "header": "Created At", "type": "date"},
        "filters": [],
        "fieldValues": [
            {"fieldName": "ownerId", "fieldType": "LOOK_UP", "lookupEntity": "USER", "fieldValueId": 31,
             "fieldValueName": "Asha Rao", "value": 40.0},
            {"fieldName": "ownerId", "fieldType": "LOOK_UP", "lookupEntity": "USER", "fieldValueId": 32,
             "fieldValueName": "Ravi Shah", "value": 30.5}],
        "owners": [{"id": 21, "name": "Abhi K"}], "showOthersProgress": True})]
    assert result == {"id": 9, "name": "New leads per owner", "entity": "lead", "total": 70.5, "active": True,
                      "report_id": 901}


@pytest.mark.asyncio
async def test_create_writes_report_filters_as_a_goal_keeps_them():
    with _kylas() as calls:
        await create_goal_logic(_payload(
            date_field="Converted At", owners=[], show_others_progress=False, metric={"type": "SUM", "field": "Budget"},
            filters=[{"field": "source", "operator": "in", "value": ["Google", "website"]},
                     {"field": "createdAt", "operator": "last_n_days", "value": 30}]))
    sent = _writes(calls)[0][2]
    assert sent["dateRange"]["field"] == "convertedAt" and sent["owners"] == [] and sent["showOthersProgress"] is False
    assert sent["metrics"] == [{"type": "SUM", "field": "requirementBudget", "fieldType": "REQUIREMENTBUDGET",
                                "header": "Sum of Budget"}]
    assert sent["filters"] == [
        {"operator": "in", "field": "source", "header": "Source", "type": "long", "value": [11, 12],
         "fieldType": "PICK_LIST", "primaryField": None, "property": None},
        {"operator": "last_n_days", "field": "createdAt", "header": "Created At", "type": "date", "value": 30,
         "fieldType": "DATETIME_PICKER", "primaryField": None, "property": None}]


@pytest.mark.asyncio
async def test_create_reads_the_caller_once_for_owner_and_filter_dates():
    with _kylas(), patch("app.goals._fetch_current_user", AsyncMock(return_value=ME)) as me:
        await create_goal_logic(_payload(filters=[{"field": "convertedAt", "operator": "today"}]))
    assert me.await_count == 1


@pytest.mark.asyncio
async def test_create_takes_product_targets_by_name():
    with _kylas() as calls:
        await create_goal_logic(_payload(entity="deal", dimension="products",
                                         targets=[{"product": "gold plan", "value": 5}]))
    sent = _writes(calls)[0][2]
    assert sent["fieldValues"] == [{"fieldName": "products", "fieldType": "LOOK_UP", "lookupEntity": "PRODUCT",
                                    "fieldValueId": 71, "fieldValueName": "Gold Plan", "value": 5.0}]
    assert sent["metrics"][0]["header"] == "Number of Deals" and sent["value"] == 5.0


@pytest.mark.asyncio
async def test_create_answers_already_exists_for_a_name_in_use_case_ignored():
    with _kylas() as calls, pytest.raises(AlreadyExistsError) as error:
        await create_goal_logic(_payload(name="MONTHLY new LEADS"))
    assert error.value.existing == SUMMARY
    assert [rule for _, path, body in calls if path == GOALS_SEARCH for rule in body["jsonRules"]] == [
        {"id": "name", "field": "name", "type": "string", "input": "string", "operator": "equal",
         "value": "MONTHLY new LEADS"}]
    assert _writes(calls) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("change, message", [
    ({"name": "No"}, "name must be 3 to 255 characters"),
    ({"entity": "task"}, "entity must be one of lead, deal, meeting, call"),
    ({"dimension": "Source"}, "dimension: 'Source' is not one of this entity's. Options: ownerId (Owner), "
                              "createdBy (Created By)"),
    ({"dimension": "Updated By"}, "dimension: 'Updated By' is not one of this entity's"),
    ({"metric": {"type": "AVERAGE", "field": "id"}}, "metric: AVERAGE id is not one ownerId takes. Options: COUNT id"),
    ({"metric": "count"}, "metric is required: {type, field} that ownerId takes"),
    ({"frequency": "Hourly"}, "frequency: 'Hourly' is not one of this entity's. Options: DAILY (Daily)"),
    ({"frequency": None}, "frequency is required"),
    ({"date_field": "updatedAt"}, "date_field: 'updatedAt' is not one of this entity's"),
    ({"targets": []}, "targets is required: a list of {user, value}"),
    ({"targets": [{"user": "asha@example.com", "value": 0}]}, "targets[0].value must be a number above 0"),
    ({"targets": [{"user": "asha@example.com", "value": "lots"}]}, "targets[0].value must be a number above 0"),
    ({"targets": [{"product": "Gold Plan", "value": 3}]}, "targets[0] takes user and value"),
    ({"targets": [{"user": "asha@example.com", "value": 1}, {"user": 31, "value": 2}]},
     "targets: Asha Rao is given twice"),
    ({"targets": [{"user": "Asha Rao", "value": 1}]}, "is not an email or a user id"),
    ({"filters": [{"field": "createdAt", "operator": "between", "value": ["2026-01-01", "2026-01-31"],
                   "from": "09:00"}]}, "filters[0] takes field, operator and value"),
    ({"date_field": "createdAt", "filters": [{"field": "createdAt", "operator": "today"}]},
     "this field is already the date_field field"),
    ({"filters": [{"field": "source", "operator": "in", "value": ["Fax"]}]},
     "'Fax' is not an option of 'source'. Options: Google, Website"),
    ({"show_others_progress": "maybe"}, "show_others_progress must be true or false"),
    ({"report": 3}, "goal.create does not set report"),
])
async def test_create_checks_before_any_write(change, message):
    with _kylas() as calls, pytest.raises(ValueError) as error:
        await create_goal_logic(_payload(**change))
    assert message in str(error.value)
    assert _writes(calls) == []


@pytest.mark.asyncio
async def test_create_names_an_email_nobody_has():
    with _kylas({("POST", USERS_SEARCH): (200, {"content": [ASHA]})}) as calls, \
            pytest.raises(ValueError, match="targets: no user has the email ravi@example.com"):
        await create_goal_logic(_payload(targets=[{"user": "asha@example.com", "value": 1},
                                                  {"user": "ravi@example.com", "value": 1}]))
    assert _writes(calls) == []


# --- goal.update -------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_update_sends_the_goal_as_read_with_the_changes():
    with _kylas() as calls:
        result = await update_goal_logic({"goal": "monthly new leads", "new_name": "Monthly leads",
                                          "targets": [{"user": "ravi@example.com", "value": 45}]})
    sent = {key: value for key, value in GOAL.items() if key not in (
        "dimension", "metric", "active", "defaultReportId")}
    assert _writes(calls) == [("PUT", "/v1/reports/goals/5", {
        **sent, "name": "Monthly leads", "value": 45.0, "dimensions": [GOAL["dimension"]],
        "metrics": [GOAL["metric"]],
        "fieldValues": [{"fieldName": "ownerId", "fieldType": "LOOK_UP", "lookupEntity": "USER", "fieldValueId": 32,
                         "fieldValueName": "Ravi Shah", "value": 45.0}]})]
    assert result == SUMMARY


@pytest.mark.asyncio
async def test_update_changes_the_metric_frequency_date_and_filters_and_clears_owners():
    with _kylas() as calls:
        await update_goal_logic({"goal": "5", "metric": {"type": "SUM", "field": "requirementBudget"},
                                 "frequency": "QUARTERLY", "date_field": "convertedAt", "owners": [],
                                 "filters": [{"field": "source", "operator": "equal", "value": "Google"}]})
    sent = _writes(calls)[0][2]
    assert sent["metrics"][0]["header"] == "Sum of Budget"
    assert sent["frequency"] == {"type": "QUARTERLY", "start": None, "end": None, "header": "Quarterly"}
    assert sent["dateRange"] == {"field": "convertedAt", "fieldType": "DATETIME_PICKER", "header": "Converted At",
                                 "type": "date"}
    assert sent["owners"] == [] and sent["filters"][0]["value"] == 11 and sent["fieldValues"] == GOAL["fieldValues"]


@pytest.mark.asyncio
async def test_update_that_changes_nothing_sends_nothing():
    with _kylas() as calls:
        result = await update_goal_logic({"goal": "Monthly new leads", "frequency": "Monthly",
                                          "owners": ["21"], "show_others_progress": True})
    assert _writes(calls) == [] and result == SUMMARY


@pytest.mark.asyncio
async def test_update_reads_the_options_only_for_a_new_choice():
    with _kylas() as calls:
        await update_goal_logic({"goal": "Monthly new leads", "new_name": "Monthly leads",
                                 "targets": [{"user": 31, "value": 5}]})
    assert "/v1/reports/goals/config/leads" not in [path for _, path, _ in calls]
    assert _writes(calls)[0][2]["fieldValues"][0]["fieldName"] == "ownerId"


@pytest.mark.asyncio
@pytest.mark.parametrize("payload, message", [
    ({"goal": "Monthly new leads"}, "Nothing to change"),
    ({"goal": "Monthly new leads", "entity": "deal"}, "goal.update does not set entity"),
    ({"goal": "Weekly calls", "new_name": "Calls"}, "Goal 'Weekly calls' is off"),
    ({"goal": "Monthly new leads", "new_name": "weekly CALLS"}, "Another goal is already named 'Weekly calls'"),
    ({"goal": "Monthly new leads", "dimension": "createdBy"}, "targets is required with a new dimension"),
    ({"goal": "Missing", "new_name": "x y z"}, "goal: no goal named 'Missing' (goal.search finds them)"),
    ({"goal": "99", "new_name": "x y z"}, "goal: no goal named '99' or with that id"),
])
async def test_update_checks_before_any_write(payload, message):
    with _kylas() as calls, pytest.raises(ValueError) as error:
        await update_goal_logic(payload)
    assert message in str(error.value)
    assert _writes(calls) == []


# --- goal.set_active ---------------------------------------------------------------------

@pytest.mark.asyncio
async def test_set_active_turns_a_goal_off_and_on():
    with _kylas() as calls:
        off = await set_goal_active_logic({"goal": "Monthly new leads", "active": False})
        on = await set_goal_active_logic({"goal": "Weekly calls", "active": "true"})
    assert [(method, path) for method, path, _ in _writes(calls)] == [
        ("PUT", "/v1/reports/goals/5/deactivate"), ("PUT", "/v1/reports/goals/6/activate")]
    assert off["active"] is False and on["active"] is True


@pytest.mark.asyncio
async def test_set_active_leaves_a_goal_already_so():
    with _kylas() as calls:
        result = await set_goal_active_logic({"goal": "Monthly new leads", "active": True})
    assert _writes(calls) == [] and result == SUMMARY


# --- wiring ------------------------------------------------------------------------------

def test_list_tool_shows_the_goal_ids():
    results = json.loads(list_tool(bucket="goal"))["results"]
    assert {(r["id"], r["intent"]) for r in results} == {
        ("goal.options", "options"), ("goal.search", "search"), ("goal.create", "create"),
        ("goal.update", "update"), ("goal.set_active", "set_active")}


@pytest.mark.asyncio
async def test_build_payload_gives_each_goal_id_its_own_schema():
    options = json.loads(await build_payload("goal.options"))
    create = json.loads(await build_payload("goal.create"))
    update = json.loads(await build_payload("goal.update"))["schema"]
    search = json.loads(await build_payload("goal.search"))
    active = json.loads(await build_payload("goal.set_active"))["schema"]
    assert options["read_only"] is True and options["schema"]["required"] == ["entity"]
    assert search["read_only"] is True and not search["schema"].get("required")
    assert create["read_only"] is False
    assert create["schema"]["required"] == ["name", "entity", "dimension", "metric", "frequency", "targets"]
    assert update["required"] == ["goal"] and "entity" not in update["properties"]
    assert active["required"] == ["goal", "active"]


@pytest.mark.asyncio
async def test_execute_request_answers_already_exists_with_the_existing_goal():
    with _kylas():
        result = json.loads(await execute_request("goal.create", _payload(name="Monthly new leads")))
    assert result["ok"] is False and result["error"]["code"] == "ALREADY_EXISTS"
    assert result["error"]["existing"]["id"] == 5


@pytest.mark.parametrize("endpoint_id", ["goal.options", "goal.search", "goal.create", "goal.update",
                                         "goal.set_active"])
def test_a_goal_gets_no_record_link_and_has_its_schema(endpoint_id):
    text = json.dumps({"ok": True, "status": 200, "data": {"id": 5, "name": "Monthly new leads"}})
    assert links_for(endpoint_id, tools._REGISTRY[endpoint_id], {}, text) == []
    assert tools._REGISTRY_ID_TO_META_TOOL[endpoint_id] in tools._ORIGINAL_TOOL_PARAMETERS
