"""user.invite, user.update, user.set_active and user.resend_invite: names and
codes resolved, the tenant's own settings as defaults, the user sent back as
read, the checks made before any write, duplicates, and the wiring through
list_tool / build_payload / execute_request."""

import json

import pytest

from app import tools
from app.client import KylasAPIError
from app.config_write import AlreadyExistsError
from app.resource_links import links_for
from app.tools import build_payload, execute_request, list_tool
from app.users import (invite_user_logic, resend_invite_logic, search_users_logic, set_user_active_logic,
                       update_user_logic)
from tests.fake_kylas import fake_kylas

SEARCH = "/v1/users/search?page=0&size=50&sort=firstName,asc"
DATE = "MMM D, YYYY [at] h:mm a"

PROFILES = {"content": [{"id": 2, "name": "Admin", "systemDefault": True}, {"id": 9, "name": "Sales Rep"}],
            "totalPages": 1}
TEAMS = {"content": [{"id": 3, "name": "North Sales", "active": True}, {"id": 4, "name": "Old Team", "active": False},
                     {"id": 6, "name": "Key Accounts", "active": True}], "totalPages": 1}
TENANT = {"timezone": "Asia/Calcutta", "dateFormat": DATE, "language": "EN", "currency": "INR", "country": "IN"}
STANDARD = {
    "TIMEZONE": [{"name": "Asia/Calcutta", "displayName": "(GMT+05:30) India"},
                 {"name": "America/New_York", "displayName": "(GMT-05:00) Eastern Time"}],
    "DATE_FORMAT": [{"name": DATE, "displayName": "Dec 24, 2026 at 9:00 am"}],
    "LANG": [{"name": "EN", "displayName": "English"}],
    "CURRENCY": [{"name": "INR", "displayName": "India Rupees"},
                 {"name": "USD", "displayName": "United States Dollars"},
                 {"name": "EUR", "displayName": "Euro", "disabled": True}],
    "COUNTRY": [{"name": "IN", "displayName": "India"}, {"name": "US", "displayName": "United States"}],
}

ASHA = {"id": 21, "name": "Asha Rao", "firstName": "Asha", "lastName": "Rao", "email": "asha@example.com",
        "active": True, "emailVerified": True, "profileId": 9, "designation": "AE", "title": None,
        "department": None, "signature": None, "timezone": "Asia/Calcutta", "dateFormat": DATE, "language": "EN",
        "currency": "INR", "country": "IN", "numberFormat": "INDIAN_NUMBER_FORMAT", "shift": {"id": 1, "name": "Day"},
        "importedBy": None, "customFieldValues": {"cfBadge": "A1"}, "locked": False, "newKylasKey": "kept",
        "phoneNumbers": [{"type": "MOBILE", "code": "IN", "value": "9876543210", "dialCode": "+91", "primary": True},
                         {"type": "WORK", "code": "IN", "value": "2240000000", "dialCode": "+91", "primary": False}],
        "teams": [{"id": 3, "name": "North Sales"}], "reportingManagers": [{"id": 22, "name": "Ravi Kumar"}]}
RAVI = {"id": 22, "name": "Ravi Kumar", "email": "ravi@example.com", "active": True, "emailVerified": True}
MEERA = {"id": 23, "name": "Meera Iyer", "email": "meera@example.com", "active": False, "emailVerified": False}

AS_READ = {**ASHA, "teams": [3]}  # every key as read (an unknown one too); teams as ids


def _kylas(routes=None, tenant=TENANT):
    return fake_kylas({
        ("POST", SEARCH): (200, {"content": [ASHA, RAVI, MEERA]}),
        ("GET", "/v1/users/21"): (200, ASHA),
        ("GET", "/v1/users/22"): (200, RAVI),
        ("GET", "/v1/profiles?page=0&size=50"): (200, PROFILES),
        ("GET", "/v1/teams?page=0&size=50"): (200, TEAMS),
        ("GET", "/v1/tenants"): (200, tenant),
        ("GET", "/v1/picklists/standard"): (200, STANDARD),
        ("POST", "/v1/users/invite"): (200, {"id": 40, "name": "Dev Shah", "email": "dev@example.com", "active": True,
                                             "emailVerified": False, "profileId": 9,
                                             "teams": [{"id": 3, "name": "North Sales"}]}),
        ("PUT", "/v1/users/21"): (200, ASHA),
        ("PUT", "/v1/users/21/deactivate"): (200, {**ASHA, "active": False}),
        ("PUT", "/v1/users/23/activate"): (200, {**MEERA, "active": True}),
        ("PUT", "/v1/users/23/resend-registration-token"): (200, None),
        **(routes or {}),
    })


def _writes(calls):
    return [(method, path, body) for method, path, body in calls
            if method == "PUT" or (method == "POST" and "/search?" not in path)]


# --- user.search -------------------------------------------------------------------------

def _rule(field, operator, value, kind):
    return {"id": field, "field": field, "type": kind, "input": kind, "operator": operator, "value": value}


@pytest.mark.asyncio
async def test_search_turns_every_filter_into_one_anded_rule():
    patcher, calls = _kylas({("POST", SEARCH): (200, {"content": [ASHA], "totalElements": 1, "totalPages": 1})})
    with patcher:
        result = await search_users_logic({
            "text": " asha  rao ", "emails": ["Asha@Example.com", "asha@example.com"], "profile": "sales rep",
            "team": "north sales", "reporting_manager": 22, "active": True, "invite_accepted": "false"})

    search = [body for method, path, body in calls if path == SEARCH]
    assert search == [{"jsonRule": {"condition": "AND", "valid": True, "rules": [
        _rule("multi_field", "multi_field", "asha rao", "multi_field"),
        _rule("email", "in", "asha@example.com", "string"),
        _rule("profileId", "equal", 9, "long"), _rule("teams", "equal", 3, "long"),
        _rule("reportingManagers", "equal", 22, "long"), _rule("active", "equal", True, "boolean"),
        _rule("emailVerified", "equal", False, "boolean")]}}]
    assert result == {"count": 1, "total": 1, "page": 0, "total_pages": 1, "users": [{
        "id": 21, "name": "Asha Rao", "email": "asha@example.com", "active": True, "invite_accepted": True,
        "profile": "Sales Rep", "teams": ["North Sales"], "reporting_managers": ["Ravi Kumar"], "phone": "9876543210",
        "designation": "AE"}]}


@pytest.mark.asyncio
async def test_search_without_filters_lists_every_user_page_by_page():
    path = "/v1/users/search?page=1&size=50&sort=firstName,asc"
    patcher, calls = _kylas({("POST", path): (200, {"content": [RAVI, MEERA], "totalElements": 52, "totalPages": 2})})
    with patcher:
        result = await search_users_logic({"page": 1})
    assert [(url, body) for method, url, body in calls if method == "POST"] == [(path, {"jsonRule": None})]
    assert (result["count"], result["total"], result["page"], result["total_pages"]) == (2, 52, 1, 2)
    assert [user["name"] for user in result["users"]] == ["Ravi Kumar", "Meera Iyer"]


@pytest.mark.asyncio
@pytest.mark.parametrize("payload, message", [
    ({"emails": "asha@example.com"}, "emails takes a list of email addresses"),
    ({"emails": ["asha"]}, "emails must be an email address"),
    ({"profile": "Manager"}, "No profile named 'Manager'"),
    ({"team": "South"}, "team: no team named 'South'"),
    ({"reporting_manager": "x@example.com"}, "reporting_manager: no user has the email x@example.com"),
    ({"invite_accepted": "no"}, "invite_accepted must be true or false"),
    ({"page": 1.5}, "page must be a whole number from 0"),
    ({"timezone": "Asia/Calcutta"}, "user.search does not set timezone"),
])
async def test_search_checks_before_searching(payload, message):
    patcher, calls = _kylas({("POST", SEARCH): (200, {"content": []})})
    with patcher, pytest.raises(ValueError) as error:
        await search_users_logic(payload)
    assert message in str(error.value)
    searches = [body["jsonRule"] for _, path, body in calls if path == SEARCH]
    assert all(rule and [r["field"] for r in rule["rules"]] == ["email"] for rule in searches)  # only finding a manager


# --- user.invite -------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_invite_resolves_names_and_takes_the_tenants_own_settings():
    patcher, calls = _kylas()
    with patcher:
        result = await invite_user_logic({
            "email": " Dev@Example.com ", "first_name": "Dev", "last_name": " Shah ", "profile": "sales rep",
            "phone": "98765 43210", "teams": ["north sales"], "reporting_managers": ["ravi@example.com"],
            "designation": "AE"})

    assert _writes(calls) == [("POST", "/v1/users/invite", {
        "email": "dev@example.com", "firstName": "Dev", "lastName": "Shah", "designation": "AE", "profileId": 9,
        "timezone": "Asia/Calcutta", "dateFormat": DATE, "language": "EN", "currency": "INR", "country": "IN",
        "phoneNumbers": [{"type": "MOBILE", "code": "IN", "value": "9876543210", "primary": True}],
        "teams": [3], "reportingManagers": [{"id": 22, "name": "Ravi Kumar"}]})]
    assert result == {"id": 40, "name": "Dev Shah", "email": "dev@example.com", "active": True,
                      "invite_accepted": False, "profile": "Sales Rep", "teams": ["North Sales"]}


@pytest.mark.asyncio
async def test_invite_takes_settings_by_code_or_label():
    patcher, calls = _kylas()
    with patcher:
        await invite_user_logic({"email": "dev@example.com", "first_name": "Dev", "last_name": "Shah",
                                 "profile": "Sales Rep", "timezone": "(GMT-05:00) Eastern Time", "currency": "usd",
                                 "country": "United States"})
    body = _writes(calls)[0][2]
    assert (body["timezone"], body["currency"], body["country"]) == ("America/New_York", "USD", "US")
    assert body["phoneNumbers"] == [] and "teams" not in body


@pytest.mark.asyncio
async def test_invite_without_any_country_sets_the_number_format():
    patcher, calls = _kylas(tenant={"timezone": "Asia/Calcutta", "dateFormat": DATE})
    with patcher:
        await invite_user_logic({"email": "dev@example.com", "first_name": "Dev", "last_name": "Shah",
                                 "profile": "Sales Rep"})
    assert _writes(calls)[0][2]["numberFormat"] == "INTERNATIONAL_NUMBER_FORMAT"


@pytest.mark.asyncio
async def test_invite_answers_already_exists_for_an_email_in_use():
    patcher, calls = _kylas()
    with patcher, pytest.raises(AlreadyExistsError) as error:
        await invite_user_logic({"email": "ASHA@example.com", "first_name": "Asha", "last_name": "Rao",
                                 "profile": "Sales Rep"})
    assert error.value.existing == {"id": 21, "name": "Asha Rao", "email": "asha@example.com", "active": True}
    assert _writes(calls) == []


INVITE = {"email": "dev@example.com", "first_name": "Dev", "last_name": "Shah", "profile": "Sales Rep"}


@pytest.mark.asyncio
@pytest.mark.parametrize("change, message", [
    ({"profile": None}, "profile is required"),
    ({"email": "dev"}, "email must be an email address"),
    ({"first_name": ""}, "first_name must be 1 to 255 characters"),
    ({"profile": "Manager"}, "No profile named 'Manager'. setup.profiles lists the profiles."),
    ({"teams": ["Old Team"]}, "teams: 'Old Team' is turned off; turn it on with team.set_active first"),
    ({"teams": ["South"]}, "teams: no team named 'South'. Teams: North Sales, Key Accounts"),
    ({"reporting_managers": ["meera@example.com"]}, "reporting_managers: 'Meera Iyer' is turned off"),
    ({"reporting_managers": ["x@example.com"]}, "reporting_managers: no user has the email x@example.com"),
    ({"phone": "12345"}, "phone: '12345' is not a valid phone number in IN"),
    ({"currency": "EUR"}, "currency: 'EUR' is turned off. Options: INR (India Rupees), USD (United States Dollars)"),
    ({"timezone": "Mars"}, "timezone: 'Mars' is not an option"),
    ({"password": "x"}, "user.invite does not set password"),
])
async def test_invite_checks_before_any_write(change, message):
    patcher, calls = _kylas()
    with patcher, pytest.raises(ValueError) as error:
        await invite_user_logic({**INVITE, **change})
    assert message in str(error.value)
    assert _writes(calls) == []


# --- user.update -------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_update_sends_the_user_back_as_read_with_only_the_change():
    patcher, calls = _kylas()
    with patcher:
        result = await update_user_logic({"user": "asha@example.com", "designation": "Senior AE"})
    assert _writes(calls) == [("PUT", "/v1/users/21", {**AS_READ, "designation": "Senior AE"})]
    assert result["profile"] == "Sales Rep" and result["teams"] == ["North Sales"]


@pytest.mark.asyncio
async def test_update_by_id_replaces_teams_managers_and_the_main_number():
    patcher, calls = _kylas()
    with patcher:
        await update_user_logic({"user": 21, "teams": ["Key Accounts", "north sales"], "reporting_managers": [],
                                 "phone": "+91 91234 56789", "title": ""})
    body = _writes(calls)[0][2]
    assert body["teams"] == [6, 3] and body["reportingManagers"] == [] and body["title"] is None
    assert body["phoneNumbers"] == [{"type": "MOBILE", "code": "IN", "value": "9123456789", "primary": True},
                                    ASHA["phoneNumbers"][1]]


@pytest.mark.asyncio
async def test_update_that_changes_nothing_sends_nothing():
    patcher, calls = _kylas()
    with patcher:
        result = await update_user_logic({"user": "asha@example.com", "designation": "AE", "teams": ["North Sales"],
                                          "currency": "INR"})
    assert _writes(calls) == []
    assert result["designation"] == "AE"


@pytest.mark.asyncio
@pytest.mark.parametrize("payload, message", [
    ({"user": "asha@example.com"}, "Nothing to change"),
    ({"user": "asha@example.com", "reporting_managers": ["asha@example.com"]},
     "reporting_managers: a user cannot report to themselves"),
    ({"user": "asha@example.com", "phone": ""}, "phone cannot be emptied"),
    ({"user": "nobody@example.com", "title": "x"}, "user: no user has the email nobody@example.com"),
    ({"user": "Asha", "title": "x"}, "user: 'Asha' is not an email or a user id (user.search finds them by name)"),
    ({"user": "asha@example.com", "email": "new@example.com"}, "user.update does not set email"),
])
async def test_update_checks_before_any_write(payload, message):
    patcher, calls = _kylas()
    with patcher, pytest.raises(ValueError) as error:
        await update_user_logic(payload)
    assert message in str(error.value)
    assert _writes(calls) == []


# --- user.set_active / user.resend_invite -----------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize("payload, write, active", [
    ({"user": "asha@example.com", "active": False}, ("PUT", "/v1/users/21/deactivate", None), False),
    ({"user": "meera@example.com", "active": True}, ("PUT", "/v1/users/23/activate", None), True),
])
async def test_set_active_turns_a_user_on_or_off(payload, write, active):
    patcher, calls = _kylas()
    with patcher:
        result = await set_user_active_logic(payload)
    assert _writes(calls) == [write] and result["active"] is active


@pytest.mark.asyncio
async def test_set_active_leaves_a_user_already_so():
    patcher, calls = _kylas()
    with patcher:
        result = await set_user_active_logic({"user": "asha@example.com", "active": True})
    assert _writes(calls) == [] and result["active"] is True


@pytest.mark.asyncio
async def test_kylass_refusal_to_turn_off_a_reporting_manager_passes_through():
    refusal = {"code": "01601110", "message": "cannot deactivate a reporting manager"}
    patcher, _ = _kylas({("PUT", "/v1/users/21/deactivate"): (400, refusal)})
    with patcher, pytest.raises(KylasAPIError) as error:
        await set_user_active_logic({"user": "asha@example.com", "active": False})
    assert error.value.status_code == 400 and json.loads(error.value.response_body) == refusal


@pytest.mark.asyncio
async def test_resend_invite_emails_a_user_who_has_not_accepted():
    patcher, calls = _kylas()
    with patcher:
        result = await resend_invite_logic({"user": "meera@example.com"})
    assert _writes(calls) == [("PUT", "/v1/users/23/resend-registration-token", None)]
    assert result["invite_resent"] is True and result["invite_accepted"] is False


@pytest.mark.asyncio
async def test_resend_invite_refuses_a_user_who_has_accepted():
    patcher, calls = _kylas()
    with patcher, pytest.raises(ValueError) as error:
        await resend_invite_logic({"user": "asha@example.com"})
    assert "asha@example.com has already accepted the invite" in str(error.value)
    assert _writes(calls) == []


# --- through the generic tools ------------------------------------------------------------

def test_list_tool_shows_the_user_ids():
    results = json.loads(list_tool(bucket="user"))["results"]
    assert {(r["id"], r["intent"]) for r in results} == {
        ("user.search", "search"), ("user.invite", "invite"), ("user.update", "update"),
        ("user.set_active", "set_active"), ("user.resend_invite", "resend_invite")}


@pytest.mark.asyncio
async def test_build_payload_gives_each_user_id_its_own_schema():
    invite = json.loads(await build_payload("user.invite"))["schema"]
    update = json.loads(await build_payload("user.update"))["schema"]
    assert invite["required"] == ["email", "first_name", "last_name", "profile"]
    assert update["required"] == ["user"] and "email" not in update["properties"]
    search = json.loads(await build_payload("user.search"))["schema"]
    assert set(search["properties"]) == {"text", "emails", "profile", "team", "reporting_manager", "active",
                                         "invite_accepted", "page"} and not search.get("required")


@pytest.mark.asyncio
async def test_execute_request_answers_already_exists_with_the_existing_user():
    patcher, _ = _kylas()
    with patcher:
        result = json.loads(await execute_request("user.invite", {**INVITE, "email": "asha@example.com"}))
    assert result["ok"] is False and result["error"]["code"] == "ALREADY_EXISTS"
    assert result["error"]["existing"]["id"] == 21


@pytest.mark.asyncio
async def test_execute_request_sends_user_search_to_the_user_search_not_a_record_search():
    patcher, calls = _kylas()
    with patcher:
        result = json.loads(await execute_request("user.search", {"team": "Key Accounts"}))
    assert result["ok"] is True and result["data"]["count"] == 3
    assert ("POST", SEARCH) in [(method, path) for method, path, _ in calls]


@pytest.mark.parametrize("endpoint_id", ["user.search", "user.invite", "user.update", "user.set_active",
                                         "user.resend_invite"])
def test_a_user_gets_no_record_link_and_has_its_schema(endpoint_id):
    text = json.dumps({"ok": True, "status": 200, "data": {"id": 21, "name": "Asha Rao"}})
    assert links_for(endpoint_id, tools._REGISTRY[endpoint_id], {}, text) == []
    assert tools._REGISTRY_ID_TO_META_TOOL[endpoint_id] in tools._ORIGINAL_TOOL_PARAMETERS
