"""team.create, team.update and team.set_active: members found by email or id,
the bodies sent, members only ever added, the checks made before any write,
duplicates, turning on and off, and the wiring through list_tool /
build_payload / execute_request."""

import json

import httpx
import pytest

from app import tools
from app.client import KylasAPIError
from app.config_write import AlreadyExistsError
from app.resource_links import links_for
from app.teams import create_team_logic, find_users, search_teams_logic, set_team_active_logic, update_team_logic
from app.tools import build_payload, execute_request, list_tool
from tests.fake_kylas import fake_kylas

TEAMS = "/v1/teams?page=0&size=50"
SEARCH = "/v1/users/search?page=0&size=50&sort=firstName,asc"
TEAM_SEARCH = "/v1/teams/search?page=0&size=50&sort=name,asc"

LISTED = {"content": [
    {"id": 3, "name": "North Sales", "description": "North", "active": True, "userCount": 1},
    {"id": 4, "name": "Old Team", "active": False, "userCount": 0},
    {"id": 5, "name": "Empty", "active": True, "userCount": 0},
], "totalPages": 1}

NORTH = {"id": 3, "name": "North Sales", "description": "North", "active": True, "ownerId": 7, "userCount": 1,
         "users": [{"id": 21, "firstName": "Asha", "lastName": "Rao", "email": "asha@example.com", "active": True}]}

USERS = {"content": [
    {"id": 21, "name": "Asha Rao", "email": "asha@example.com", "active": True},
    {"id": 22, "name": "Ravi Kumar", "email": "Ravi@Example.com", "active": True},
]}


def _kylas(routes=None):
    return fake_kylas({
        ("GET", TEAMS): (200, LISTED),
        ("GET", "/v1/users/99"): (404, {"code": "000001", "message": "User not found"}),
        ("POST", SEARCH): (200, USERS),
        ("GET", "/v1/users/30"): (200, {"id": 30, "name": "Dev Shah", "email": "dev@example.com"}),
        ("POST", "/v1/teams"): (200, {"id": 9, "name": "West", "description": "West zone", "active": True}),
        ("PUT", "/v1/teams/9/users"): (200, {"id": 9}),
        ("GET", "/v1/teams/3"): (200, NORTH),
        ("GET", "/v1/teams/4"): (200, {"id": 4, "name": "Old Team", "active": False, "users": []}),
        ("PUT", "/v1/teams/3"): (200, {"id": 3, "name": "North Region", "description": "North", "active": True}),
        ("PUT", "/v1/teams/3/users"): (200, {"id": 3}),
        ("POST", "/v1/teams/5/deactivate"): (200, {"id": 5, "name": "Empty", "active": False}),
        ("POST", "/v1/teams/4/activate"): (200, {"id": 4, "name": "Old Team", "active": True}),
        **(routes or {}),
    })


def _writes(calls):
    return [(method, path, body) for method, path, body in calls
            if method == "PUT" or (method == "POST" and "/search?" not in path)]


# --- team.create -------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_several_emails_are_one_search_with_one_in_rule():
    patcher, calls = _kylas()
    with patcher:
        found = await find_users(["asha@example.com", "RAVI@example.com"], "members")
    searches = [body for method, path, body in calls if path == SEARCH]
    assert [rule["value"] for body in searches for rule in body["jsonRule"]["rules"]] == [
        "asha@example.com,ravi@example.com"]
    assert sorted(user["id"] for user in found) == [21, 22]


@pytest.mark.asyncio
async def test_create_finds_members_by_email_and_id_and_adds_them():
    patcher, calls = _kylas()
    with patcher:
        result = await create_team_logic({"name": " West ", "description": "West zone",
                                          "members": ["ravi@example.com", 30, "RAVI@example.com"]})

    assert _writes(calls) == [("POST", "/v1/teams", {"name": "West", "description": "West zone"}),
                              ("PUT", "/v1/teams/9/users", {"ids": [22, 30]})]
    search = next(body for method, path, body in calls if path == SEARCH)
    assert [(rule["operator"], rule["value"]) for rule in search["jsonRule"]["rules"]] == [("in", "ravi@example.com")]
    assert result == {"id": 9, "name": "West", "description": "West zone", "active": True, "members": [
        {"id": 22, "name": "Ravi Kumar", "email": "Ravi@Example.com"},
        {"id": 30, "name": "Dev Shah", "email": "dev@example.com"}]}


@pytest.mark.asyncio
async def test_create_answers_already_exists_case_ignored():
    patcher, calls = _kylas()
    with patcher, pytest.raises(AlreadyExistsError) as error:
        await create_team_logic({"name": "north  sales"})
    assert error.value.existing == {"id": 3, "name": "North Sales", "active": True}
    assert _writes(calls) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("payload, message", [
    ({"name": " "}, "name must be 1 to 255 characters"),
    ({"name": "West", "description": "d" * 2551}, "description must be 1 to 2550 characters"),
    ({"name": "West", "members": "ravi@example.com"}, "members takes a list of emails or user ids"),
    ({"name": "West", "members": ["Ravi Kumar"]},
     "members: 'Ravi Kumar' is not an email or a user id (user.search finds them by name)"),
    ({"name": "West", "members": ["nobody@example.com"]}, "members: no user has the email nobody@example.com"),
    ({"name": "West", "members": ["ravi@"]}, "members must be an email address"),
    ({"name": "West", "members": [99]}, "members: no user has the id 99"),
    ({"name": "West", "active": False}, "team.create does not set active"),
])
async def test_create_checks_before_any_write(payload, message):
    patcher, calls = _kylas()
    with patcher, pytest.raises(ValueError) as error:
        await create_team_logic(payload)
    assert message in str(error.value)
    assert _writes(calls) == []


@pytest.mark.asyncio
async def test_a_failed_member_add_says_the_team_was_created():
    patcher, _ = _kylas({("PUT", "/v1/teams/9/users"): (400, {"code": "01601", "message": "assignment failed"})})
    with patcher, pytest.raises(KylasAPIError) as error:
        await create_team_logic({"name": "West", "members": ["ravi@example.com"]})
    assert "Team 'West' was created (id 9), but adding its members failed" in error.value.message
    assert error.value.status_code == 400


@pytest.mark.asyncio
async def test_no_answer_from_kylas_says_a_change_may_have_been_made():
    patcher, _ = _kylas({("POST", "/v1/teams"): httpx.ReadTimeout("")})
    with patcher:
        result = json.loads(await execute_request("team.create", {"name": "West"}))
    assert result["ok"] is False and result["error"]["code"] == "KYLAS_ERROR"
    assert result["error"]["message"] == ("Create team failed: Kylas did not answer (ReadTimeout). If this was a "
                                          "change, it may have been made: check before trying again.")


# --- team.update -------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_update_renames_and_sends_the_rest_back_as_read():
    patcher, calls = _kylas()
    with patcher:
        result = await update_team_logic({"team": "north sales", "new_name": "North Region"})
    assert _writes(calls) == [("PUT", "/v1/teams/3", {**NORTH, "name": "North Region"})]
    assert result["name"] == "North Region" and result["members"][0]["email"] == "asha@example.com"


@pytest.mark.asyncio
async def test_update_adds_only_new_members():
    patcher, calls = _kylas()
    with patcher:
        result = await update_team_logic({"team": "3", "add_members": ["asha@example.com", "ravi@example.com"]})
    assert _writes(calls) == [("PUT", "/v1/teams/3/users", {"ids": [22]})]
    assert [m["id"] for m in result["members"]] == [21, 22]


@pytest.mark.asyncio
async def test_a_failed_member_add_after_a_rename_says_the_rename_was_saved():
    patcher, _ = _kylas({("PUT", "/v1/teams/3/users"): (400, {"code": "01601", "message": "assignment failed"})})
    with patcher, pytest.raises(KylasAPIError) as error:
        await update_team_logic({"team": "North Sales", "new_name": "North Region", "add_members": [30]})
    assert "Team 'North Region' was saved (id 3), but adding its members failed" in error.value.message


@pytest.mark.asyncio
async def test_a_failed_member_add_alone_is_kylas_own_error():
    patcher, _ = _kylas({("PUT", "/v1/teams/3/users"): (400, {"code": "01601", "message": "assignment failed"})})
    with patcher, pytest.raises(KylasAPIError) as error:
        await update_team_logic({"team": "North Sales", "add_members": [30]})
    assert error.value.message == "Add team members failed: 400"


@pytest.mark.asyncio
async def test_update_that_changes_nothing_sends_nothing():
    patcher, calls = _kylas()
    with patcher:
        result = await update_team_logic({"team": "North Sales", "description": "North",
                                          "add_members": ["asha@example.com"]})
    assert _writes(calls) == []
    assert result["description"] == "North"


@pytest.mark.asyncio
@pytest.mark.parametrize("payload, message", [
    ({"team": "North Sales"}, "Nothing to change: give at least one of new_name, description, add_members"),
    ({"team": "South", "description": "x"}, "team: no team named 'South'. Teams: North Sales, Empty"),
    ({"team": "North Sales", "new_name": "empty"}, "Another team is already named 'Empty' (id 5)"),
    ({"team": "Old Team", "add_members": ["ravi@example.com"]},
     "Team 'Old Team' is turned off; turn it on with team.set_active before adding members"),
])
async def test_update_checks_before_any_write(payload, message):
    patcher, calls = _kylas()
    with patcher, pytest.raises(ValueError) as error:
        await update_team_logic(payload)
    assert message in str(error.value)
    assert _writes(calls) == []


# --- team.search -------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_search_finds_teams_by_name_and_state_with_their_member_counts():
    patcher, calls = _kylas({("POST", TEAM_SEARCH): (200, {**LISTED, "totalElements": 3})})
    with patcher:
        result = await search_teams_logic({"text": " north ", "active": "true"})
    assert calls == [("POST", TEAM_SEARCH, {"jsonRule": {"condition": "AND", "valid": True, "rules": [
        {"id": "name", "field": "name", "type": "string", "input": "string", "operator": "contains", "value": "north"},
        {"id": "active", "field": "active", "type": "boolean", "input": "boolean", "operator": "equal",
         "value": True}]}})]
    assert result == {"count": 3, "total": 3, "page": 0, "total_pages": 1, "teams": [
        {"id": 3, "name": "North Sales", "description": "North", "active": True, "member_count": 1},
        {"id": 4, "name": "Old Team", "active": False, "member_count": 0},
        {"id": 5, "name": "Empty", "active": True, "member_count": 0}]}


@pytest.mark.asyncio
async def test_search_without_filters_lists_every_team_page_by_page():
    path = "/v1/teams/search?page=2&size=50&sort=name,asc"
    patcher, calls = _kylas({("POST", path): (200, {"content": [], "totalElements": 103, "totalPages": 3})})
    with patcher:
        result = await search_teams_logic({"page": 2})
    assert calls == [("POST", path, {"jsonRule": None})]
    assert result == {"count": 0, "total": 103, "page": 2, "total_pages": 3, "teams": []}


@pytest.mark.asyncio
@pytest.mark.parametrize("payload, message", [
    ({"page": -1}, "page must be a whole number from 0"),
    ({"page": "next"}, "page must be a whole number from 0"),
    ({"active": "maybe"}, "active must be true or false"),
    ({"text": " "}, "text must be 1 to 255 characters"),
    ({"members": "x"}, "team.search does not set members"),
])
async def test_search_checks_before_any_call(payload, message):
    patcher, calls = _kylas()
    with patcher, pytest.raises(ValueError) as error:
        await search_teams_logic(payload)
    assert message in str(error.value)
    assert calls == []


# --- team.set_active ---------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize("payload, write", [
    ({"team": "Empty", "active": False}, ("POST", "/v1/teams/5/deactivate", None)),
    ({"team": "old team", "active": "true"}, ("POST", "/v1/teams/4/activate", None)),
])
async def test_set_active_turns_a_team_on_or_off(payload, write):
    patcher, calls = _kylas()
    with patcher:
        result = await set_team_active_logic(payload)
    assert _writes(calls) == [write]
    assert result["active"] is (write[1].endswith("/activate"))


@pytest.mark.asyncio
async def test_set_active_leaves_a_team_already_so():
    patcher, calls = _kylas()
    with patcher:
        result = await set_team_active_logic({"team": "North Sales", "active": True})
    assert _writes(calls) == [] and result["active"] is True


@pytest.mark.asyncio
@pytest.mark.parametrize("payload, message", [
    ({"team": "North Sales", "active": False},
     "Team 'North Sales' has 1 user(s); Kylas turns off only a team with none. Take them out with user.update"),
    ({"team": "Empty"}, "active is required"),
])
async def test_set_active_checks_before_any_write(payload, message):
    patcher, calls = _kylas()
    with patcher, pytest.raises(ValueError) as error:
        await set_team_active_logic(payload)
    assert message in str(error.value)
    assert _writes(calls) == []


# --- through the generic tools ------------------------------------------------------------

def test_list_tool_shows_the_team_ids():
    results = json.loads(list_tool(bucket="team"))["results"]
    assert {(r["id"], r["intent"]) for r in results} == {
        ("team.search", "search"), ("team.create", "create"), ("team.update", "update"),
        ("team.set_active", "set_active")}


@pytest.mark.asyncio
async def test_build_payload_gives_each_team_id_its_own_schema():
    create = json.loads(await build_payload("team.create"))["schema"]
    update = json.loads(await build_payload("team.update"))["schema"]
    active = json.loads(await build_payload("team.set_active"))["schema"]
    search = json.loads(await build_payload("team.search"))["schema"]
    assert set(search["properties"]) == {"text", "active", "page"} and not search.get("required")
    assert create["required"] == ["name"]
    assert set(update["properties"]) == {"team", "new_name", "description", "add_members"}
    assert active["required"] == ["team", "active"]


@pytest.mark.asyncio
async def test_execute_request_answers_already_exists_with_the_existing_team():
    patcher, _ = _kylas()
    with patcher:
        result = json.loads(await execute_request("team.create", {"name": "North Sales"}))
    assert result["ok"] is False and result["error"]["code"] == "ALREADY_EXISTS"
    assert result["error"]["existing"]["id"] == 3


@pytest.mark.asyncio
async def test_execute_request_sends_team_search_to_the_team_search_not_a_record_search():
    patcher, calls = _kylas({("POST", TEAM_SEARCH): (200, LISTED)})
    with patcher:
        result = json.loads(await execute_request("team.search", {"text": "north"}))
    assert result["ok"] is True and result["data"]["teams"][0]["member_count"] == 1
    assert [path for _, path, _ in calls] == [TEAM_SEARCH]


@pytest.mark.parametrize("endpoint_id", ["team.search", "team.create", "team.update", "team.set_active"])
def test_a_team_gets_no_record_link_and_has_its_schema(endpoint_id):
    text = json.dumps({"ok": True, "status": 200, "data": {"id": 3, "name": "North Sales"}})
    assert links_for(endpoint_id, tools._REGISTRY[endpoint_id], {}, text) == []
    assert tools._REGISTRY_ID_TO_META_TOOL[endpoint_id] in tools._ORIGINAL_TOOL_PARAMETERS
