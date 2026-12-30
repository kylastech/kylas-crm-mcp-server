"""smart_list.*: the paths of each entity (tasks in sd-productivity), filters checked as <entity>.search
checks them with picklist labels taken, the default and asked columns, the whole list sent back on
update with what is not changed kept, Kylas's own lists left alone, duplicates (visible or another
user's), the checks made before any write, and the wiring through list_tool / build_payload /
execute_request."""

import json
from contextlib import contextmanager
from unittest.mock import AsyncMock, patch

import pytest

from app import smart_lists, tools
from app.config_write import AlreadyExistsError
from app.resource_links import links_for
from app.smart_lists import create_smart_list_logic, search_smart_lists_logic, update_smart_list_logic
from app.tools import build_payload, execute_request, list_tool
from tests.fake_kylas import fake_kylas

LEAD_SEARCH = "/v1/search-lists/fetch/lead?sort=name,asc&page=0&size=50"
TASK_SEARCH = "/v1/tasks/search-lists/search?sort=name,asc&page=0&size=50"

SOURCE = {"name": "source", "type": "PICK_LIST", "filterable": True, "standard": True, "active": True,
          "picklist": {"values": [{"id": 11, "name": "WEBSITE", "displayName": "Website"},
                                  {"id": 12, "name": "GOOGLE", "displayName": "Google"}]}}
FIELDS = {
    "lead": [
        {"name": "createdAt", "type": "DATETIME_PICKER", "filterable": True, "standard": True},
        SOURCE,
        {"name": "ownerId", "type": "LOOK_UP", "filterable": True, "standard": True},
        {"name": "cfBudget", "type": "NUMBER", "filterable": True, "standard": False},
        {"name": "notes", "type": "TEXT_AREA", "filterable": False, "standard": True},
    ],
    "contact": [{"name": "firstName", "type": "TEXT_FIELD", "filterable": True, "standard": True}],
    "deal": [{"name": "dealSource", "type": "PICK_LIST", "filterable": True, "standard": True,
              "picklist": {"picklistValues": [{"id": 3, "name": "REFERRAL", "displayName": "Referral"}]}}],
    "company": [{"name": "name", "type": "TEXT_FIELD", "filterable": True, "standard": True}],
    "task": [{"name": "status", "type": "PICK_LIST", "filterable": True, "standard": True,
              "picklist": {"values": [{"id": 1, "name": "OPEN", "displayName": "Open"}]}}],
}

LAYOUT = {"defaultConfig": {"fields": ["firstName", "lastName", "ownerId", "secret"]},
          "pageConfig": {"tableConfig": {"columns": [
              {"id": "firstName", "header": "First Name"}, {"id": "lastName", "header": "Last Name"},
              {"id": "ownerId", "header": "Owner"}, {"id": "secret", "header": "Secret", "isAccessible": False},
              {"id": "createdAt", "header": "Created At"}]}}}

HOT_RULE = {"condition": "AND", "valid": True, "rules": [
    {"id": "source", "field": "source", "type": "long", "operator": "equal", "value": 11, "relatedFieldIds": None}]}
LISTED = {"content": [
    {"id": 5, "name": "All leads", "systemDefault": True, "searchRequest": {"fields": ["id"], "jsonRule": None}},
    {"id": 7, "name": "Hot leads", "description": "From the website",
     "searchRequest": {"fields": ["firstName", "id"], "jsonRule": HOT_RULE}},
], "totalElements": 2, "totalPages": 1}
TASKS = {"content": [{"id": 9, "name": "My open tasks", "description": None,
                      "searchRequest": {"fields": ["name", "id"], "jsonRule": None}}],
         "totalElements": 1, "totalPages": 1}


@contextmanager
def _kylas(routes=None):
    patcher, calls = fake_kylas({
        ("POST", LEAD_SEARCH): (200, LISTED),
        ("POST", TASK_SEARCH): (200, TASKS),
        ("GET", "/v1/leads/layout/list"): (200, LAYOUT),
        ("GET", "/v1/ui/layouts/list/task"): (200, {"defaultConfig": {"fields": ["name"]},
                                                     "pageConfig": {"tableConfig": {"columns": [{"id": "name"}]}}}),
        ("GET", "/v1/search-lists/lead/99"): (400, {"code": "003005", "message": "Search list does not exists"}),
        ("POST", "/v1/search-lists/lead"): (200, {"id": 21, "name": "Website leads"}),
        ("PUT", "/v1/search-lists/lead/7"): (200, {"id": 7, "name": "Hot leads"}),
        ("POST", "/v1/tasks/search-lists"): (200, {"id": 22, "name": "Open tasks"}),
        ("PUT", "/v1/tasks/search-lists/9"): (200, {"id": 9, "name": "Open tasks"}),
        **(routes or {}),
    })
    fetchers = {entity: (*paths[:3], AsyncMock(return_value=FIELDS[entity]))
                for entity, paths in smart_lists._ENTITIES.items()}
    user = AsyncMock(return_value={"timezone": "Asia/Kolkata"})
    with patcher, patch.dict(smart_lists._ENTITIES, fetchers), patch("app.entities._fetch_current_user", user):
        yield calls


def _writes(calls):
    return [(method, path, body) for method, path, body in calls
            if method == "PUT" or (method == "POST" and "?" not in path)]


# --- smart_list.search -------------------------------------------------------------------

@pytest.mark.asyncio
async def test_search_finds_by_name_or_description_as_the_list_picker_does():
    with _kylas() as calls:
        result = await search_smart_lists_logic({"entity": "Lead", "text": "hot"})
    assert calls == [("POST", LEAD_SEARCH, {"jsonRule": {"condition": "AND", "valid": True, "rules": [
        {"id": "multi_field", "field": "multi_field", "type": "multi_field", "operator": "multi_field",
         "value": "hot"}]}})]
    assert result["total"] == 2 and result["smart_lists"] == [
        {"id": 5, "name": "All leads", "entity": "lead", "filters": [], "kylas_own": True},
        {"id": 7, "name": "Hot leads", "entity": "lead", "description": "From the website",
         "filters": [{"field": "source", "operator": "equal", "value": 11}]}]


@pytest.mark.asyncio
async def test_search_without_text_lists_every_one_and_tasks_use_their_own_service():
    with _kylas() as calls:
        result = await search_smart_lists_logic({"entity": "task"})
    assert calls == [("POST", TASK_SEARCH, {"jsonRule": None})]
    assert result["smart_lists"][0]["name"] == "My open tasks"


@pytest.mark.asyncio
async def test_an_entity_without_smart_lists_here_is_refused_naming_those_with():
    with _kylas() as calls, pytest.raises(ValueError, match="lead, contact, deal, company, task; got 'email'"):
        await search_smart_lists_logic({"entity": "email"})
    assert calls == []


# --- smart_list.create -------------------------------------------------------------------

@pytest.mark.asyncio
async def test_create_saves_filters_as_the_filter_panel_does_with_the_default_columns():
    with _kylas() as calls:
        result = await create_smart_list_logic({
            "entity": "lead", "name": "  Website   leads ", "description": "New this month",
            "filters": [{"field": "createdAt", "operator": "current_month"},
                        {"field": "source", "operator": "in", "value": ["website", "GOOGLE"]}]})
    (_, path, body), = _writes(calls)
    assert path == "/v1/search-lists/lead"
    assert body == {"name": "Website leads", "description": "New this month", "searchRequest": {
        # the default columns the user can see ("secret" is not), id among them
        "fields": ["firstName", "lastName", "ownerId", "id"],
        "jsonRule": {"condition": "AND", "valid": True, "rules": [
            {"operator": "current_month", "id": "createdAt", "field": "createdAt", "type": "date", "value": None,
             "relatedFieldIds": None, "timeZone": "Asia/Kolkata"},
            {"operator": "in", "id": "source", "field": "source", "type": "long", "value": [11, 12],
             "relatedFieldIds": None}]}}}
    assert result == {"id": 21, "name": "Website leads", "entity": "lead", "description": "New this month",
                      "filters": [{"field": "createdAt", "operator": "current_month", "value": None},
                                  {"field": "source", "operator": "in", "value": [11, 12]}]}


@pytest.mark.asyncio
async def test_create_without_filters_lists_every_record():
    with _kylas() as calls:
        await create_smart_list_logic({"entity": "lead", "name": "Everything"})
    (_, _, body), = _writes(calls)
    assert body["searchRequest"]["jsonRule"] is None and body["description"] is None


@pytest.mark.asyncio
async def test_create_takes_columns_by_header_or_name_in_order():
    with _kylas() as calls:
        await create_smart_list_logic({"entity": "lead", "name": "Owners", "columns": ["Owner", "firstname", "id"]})
    (_, _, body), = _writes(calls)
    assert body["searchRequest"]["fields"] == ["ownerId", "firstName", "id"]


@pytest.mark.asyncio
async def test_a_column_the_list_does_not_have_is_refused_naming_those_it_has():
    with _kylas() as calls, pytest.raises(ValueError, match="no column 'Budget'. Options: First Name, Last Name"):
        await create_smart_list_logic({"entity": "lead", "name": "Owners", "columns": ["Budget"]})
    assert _writes(calls) == []


@pytest.mark.asyncio
async def test_a_custom_field_filters_on_its_custom_path():
    with _kylas() as calls:
        await create_smart_list_logic({"entity": "lead", "name": "Big budgets",
                                       "filters": [{"field": "cfBudget", "operator": "greater", "value": "5000"}]})
    (_, _, body), = _writes(calls)
    assert body["searchRequest"]["jsonRule"]["rules"] == [
        {"operator": "greater", "id": "cfBudget", "field": "customFieldValues.cfBudget", "type": "double",
         "value": 5000.0, "relatedFieldIds": None}]


@pytest.mark.asyncio
async def test_a_field_search_cannot_filter_on_is_refused_pointing_to_the_entity_search():
    with _kylas() as calls, pytest.raises(ValueError, match=r"'notes' is not filterable.*lead\.search"):
        await create_smart_list_logic({"entity": "lead", "name": "Notes",
                                       "filters": [{"field": "notes", "operator": "contains", "value": "x"}]})
    assert _writes(calls) == []


@pytest.mark.asyncio
async def test_an_operator_the_field_type_does_not_take_is_refused():
    with _kylas() as calls, pytest.raises(ValueError, match="operator 'contains' not allowed for field 'createdAt'"):
        await create_smart_list_logic({"entity": "lead", "name": "Created",
                                       "filters": [{"field": "createdAt", "operator": "contains", "value": "x"}]})
    assert _writes(calls) == []


@pytest.mark.asyncio
async def test_a_picklist_value_the_field_does_not_have_is_refused_naming_its_options():
    with _kylas() as calls, pytest.raises(ValueError, match="'Fax' is not an option.*Website=11, Google=12"):
        await create_smart_list_logic({"entity": "lead", "name": "Fax",
                                       "filters": [{"field": "source", "operator": "equal", "value": "Fax"}]})
    assert _writes(calls) == []


@pytest.mark.asyncio
async def test_filters_that_are_not_a_list_of_filters_are_refused():
    with _kylas() as calls, pytest.raises(ValueError, match="filters must be a list"):
        await create_smart_list_logic({"entity": "lead", "name": "Bad", "filters": {"field": "source"}})
    assert _writes(calls) == []


@pytest.mark.asyncio
async def test_each_entity_takes_its_own_search_checks():
    # a contact's search takes its associated deals; a deal's picklist takes the option by label
    contact = smart_lists._options("contact", [{"field": "associatedDeals", "operator": "in", "value": [4]}],
                                   FIELDS["contact"])
    with _kylas():
        rule, error = await smart_lists.search_rule(
            "contact", contact, smart_lists.filterable_fields("contact", FIELDS["contact"]))
        deal = await smart_lists._rule("deal", [{"field": "dealSource", "operator": "equal", "value": "Referral"}])
    assert error is None and rule["rules"][0]["field"] == "associatedDeals"
    assert deal["rules"][0]["value"] == "REFERRAL"  # dealSource takes the internal name


@pytest.mark.asyncio
async def test_create_for_tasks_goes_to_the_task_service():
    with _kylas() as calls:
        await create_smart_list_logic({"entity": "task", "name": "Open tasks",
                                       "filters": [{"field": "status", "operator": "equal", "value": "Open"}]})
    (_, path, body), = _writes(calls)
    assert path == "/v1/tasks/search-lists"
    assert body["searchRequest"]["fields"] == ["name", "id"]
    assert body["searchRequest"]["jsonRule"]["rules"][0]["value"] == 1


@pytest.mark.asyncio
async def test_create_answers_already_exists_for_a_name_the_caller_sees():
    with _kylas() as calls, pytest.raises(AlreadyExistsError) as raised:
        await create_smart_list_logic({"entity": "lead", "name": "hot LEADS"})
    assert raised.value.existing["id"] == 7
    assert _writes(calls) == []


@pytest.mark.asyncio
async def test_create_answers_already_exists_for_another_users_list():
    taken = {("POST", "/v1/search-lists/lead"): (400, {"code": "003004", "message": "Search list ... exists"})}
    with _kylas(taken), pytest.raises(AlreadyExistsError, match="Another user's lead smart list is already named"):
        await create_smart_list_logic({"entity": "lead", "name": "Secret list"})


@pytest.mark.asyncio
@pytest.mark.parametrize("payload, message", [
    ({"entity": "lead", "name": ""}, "name must be 1 to 255"),
    ({"entity": "lead", "name": "x" * 256}, "name must be 1 to 255"),
    ({"entity": "lead", "name": "Ok", "description": "d" * 2551}, "description must be at most 2550"),
    ({"entity": "lead", "name": "Ok", "sort": "name"}, "does not set sort"),
])
async def test_create_checks_before_any_call(payload, message):
    with _kylas() as calls, pytest.raises(ValueError, match=message):
        await create_smart_list_logic(payload)
    assert calls == []


# --- smart_list.update -------------------------------------------------------------------

@pytest.mark.asyncio
async def test_update_replaces_the_filters_and_keeps_the_rest():
    with _kylas() as calls:
        result = await update_smart_list_logic({
            "entity": "lead", "smart_list": "Hot leads",
            "filters": [{"field": "source", "operator": "equal", "value": "Google"}]})
    (method, path, body), = _writes(calls)
    assert (method, path) == ("PUT", "/v1/search-lists/lead/7")
    assert body == {"name": "Hot leads", "description": "From the website", "searchRequest": {
        "fields": ["firstName", "id"], "jsonRule": {"condition": "AND", "valid": True, "rules": [
            {"operator": "equal", "id": "source", "field": "source", "type": "long", "value": 12,
             "relatedFieldIds": None}]}}}
    assert result["id"] == 7


@pytest.mark.asyncio
async def test_update_sends_a_task_list_whole_as_its_service_needs():
    with _kylas() as calls:
        await update_smart_list_logic({"entity": "task", "smart_list": "My open tasks", "new_name": "Open tasks"})
    (_, path, body), = _writes(calls)
    assert path == "/v1/tasks/search-lists/9"
    assert body == {"name": "Open tasks", "description": None,
                    "searchRequest": {"fields": ["name", "id"], "jsonRule": None}}


@pytest.mark.asyncio
async def test_update_changes_columns_and_keeps_the_filters():
    with _kylas({("GET", "/v1/search-lists/lead/7"): (200, LISTED["content"][1])}) as calls:
        await update_smart_list_logic({"entity": "lead", "smart_list": "7", "columns": ["Owner"]})
    (_, _, body), = _writes(calls)
    assert body["searchRequest"] == {"fields": ["ownerId", "id"], "jsonRule": HOT_RULE}


@pytest.mark.asyncio
async def test_update_with_empty_filters_clears_them_and_empty_description_clears_it():
    with _kylas() as calls:
        await update_smart_list_logic({"entity": "lead", "smart_list": "Hot leads", "filters": [], "description": ""})
    (_, _, body), = _writes(calls)
    assert body["description"] == "" and body["searchRequest"]["jsonRule"] is None


@pytest.mark.asyncio
async def test_update_sends_nothing_when_nothing_differs():
    with _kylas() as calls:
        result = await update_smart_list_logic({
            "entity": "lead", "smart_list": "hot LEADS", "new_name": "Hot leads", "description": "From the website"})
    assert _writes(calls) == [] and result["id"] == 7


@pytest.mark.asyncio
async def test_update_saves_a_change_of_case_in_the_name():
    with _kylas() as calls:
        await update_smart_list_logic({"entity": "lead", "smart_list": "Hot leads", "new_name": "HOT leads"})
    assert [body["name"] for _, _, body in _writes(calls)] == ["HOT leads"]


@pytest.mark.asyncio
async def test_update_saves_a_new_value_on_the_same_field_and_a_new_column_order():
    with _kylas() as calls:
        await update_smart_list_logic({"entity": "lead", "smart_list": "Hot leads", "columns": ["id", "First Name"]})
        await update_smart_list_logic({"entity": "lead", "smart_list": "Hot leads",
                                       "filters": [{"field": "source", "operator": "equal", "value": 12}]})
    assert [body["searchRequest"] for _, _, body in _writes(calls)] == [
        {"fields": ["id", "firstName"], "jsonRule": HOT_RULE},
        {"fields": ["firstName", "id"], "jsonRule": {**HOT_RULE, "rules": [{**HOT_RULE["rules"][0], "value": 12}]}}]


@pytest.mark.asyncio
async def test_update_leaves_kylas_own_lists_alone():
    with _kylas() as calls, pytest.raises(ValueError, match="'All leads' is one of Kylas's own lead lists"):
        await update_smart_list_logic({"entity": "lead", "smart_list": "All leads", "new_name": "Every lead"})
    assert _writes(calls) == []


@pytest.mark.asyncio
async def test_update_refuses_a_name_another_list_has():
    with _kylas() as calls, pytest.raises(ValueError, match="Another lead smart list is already named 'All leads'"):
        await update_smart_list_logic({"entity": "lead", "smart_list": "Hot leads", "new_name": "all leads"})
    assert _writes(calls) == []


@pytest.mark.asyncio
async def test_update_refuses_a_name_another_users_list_has():
    taken = {("PUT", "/v1/search-lists/lead/7"): (400, {"code": "003004", "message": "exists"})}
    with _kylas(taken), pytest.raises(ValueError, match="Another user's lead smart list is already named 'Secret'"):
        await update_smart_list_logic({"entity": "lead", "smart_list": "Hot leads", "new_name": "Secret"})


@pytest.mark.asyncio
async def test_an_id_nobody_has_is_refused_naming_it():
    with _kylas(), pytest.raises(ValueError, match="no lead smart list named '99' or with that id"):
        await update_smart_list_logic({"entity": "lead", "smart_list": "99", "new_name": "x"})


@pytest.mark.asyncio
async def test_update_with_nothing_to_change_is_refused_before_any_call():
    with _kylas() as calls, pytest.raises(ValueError, match="Nothing to change"):
        await update_smart_list_logic({"entity": "lead", "smart_list": "Hot leads"})
    assert calls == []


# --- wiring ------------------------------------------------------------------------------

def test_list_tool_shows_the_smart_list_ids():
    results = json.loads(list_tool(bucket="smart_list"))["results"]
    assert {(r["id"], r["intent"]) for r in results} == {
        ("smart_list.search", "search"), ("smart_list.create", "create"), ("smart_list.update", "update")}


@pytest.mark.asyncio
async def test_build_payload_gives_each_smart_list_id_its_own_schema():
    search = json.loads(await build_payload("smart_list.search"))
    create = json.loads(await build_payload("smart_list.create"))
    update = json.loads(await build_payload("smart_list.update"))["schema"]
    assert search["read_only"] is True and search["schema"]["required"] == ["entity"]
    assert create["read_only"] is False and create["schema"]["required"] == ["entity", "name"]
    assert set(create["schema"]["properties"]) == {"entity", "name", "description", "filters", "columns"}
    assert update["required"] == ["entity", "smart_list"]
    assert set(update["properties"]) == {"entity", "smart_list", "new_name", "description", "filters", "columns"}


@pytest.mark.asyncio
async def test_execute_request_answers_already_exists_with_the_existing_list():
    with _kylas():
        result = json.loads(await execute_request("smart_list.create", {"entity": "lead", "name": "Hot leads"}))
    assert result["ok"] is False and result["error"]["code"] == "ALREADY_EXISTS"
    assert result["error"]["existing"]["id"] == 7


@pytest.mark.asyncio
async def test_execute_request_answers_a_bad_filter_as_bad_payload():
    with _kylas():
        result = json.loads(await execute_request("smart_list.create", {
            "entity": "lead", "name": "x", "filters": [{"field": "notes", "operator": "contains", "value": "x"}]}))
    assert result["ok"] is False and result["error"]["code"] == "BAD_PAYLOAD"


@pytest.mark.parametrize("endpoint_id", ["smart_list.search", "smart_list.create", "smart_list.update"])
def test_a_smart_list_gets_no_record_link_and_has_its_schema(endpoint_id):
    text = json.dumps({"ok": True, "status": 200, "data": {"id": 7, "name": "Hot leads"}})
    assert links_for(endpoint_id, tools._REGISTRY[endpoint_id], {}, text) == []
    assert tools._REGISTRY_ID_TO_META_TOOL[endpoint_id] in tools._ORIGINAL_TOOL_PARAMETERS
