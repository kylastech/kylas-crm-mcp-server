"""profile.create and profile.update: permissions and actions resolved from
the plan's catalogue, every plan permission sent, the actions an action needs,
plan products turned on and off, duplicates, the profile sent back as read,
and the wiring through list_tool / build_payload / execute_request."""

import json

import pytest

from app import tools
from app.client import KylasAPIError
from app.config_write import AlreadyExistsError
from app.profiles import create_profile_logic, update_profile_logic
from app.resource_links import links_for
from app.tools import build_payload, execute_request, list_tool
from tests.fake_kylas import fake_kylas

LIST = "/v1/profiles?page=0&size=50"
CATALOGUE_PATH = "/v1/plans/products"


def _permission(pid, name, label, *offered):
    return {"id": pid, "name": name, "displayName": label, "description": label,
            "actions": {key: key in offered for key in ("read", "write", "update", "delete", "readAll", "updateAll",
                                                        "quotation")}}


CATALOGUE = [
    {"id": 1, "name": "Sales", "modules": [
        {"id": 10, "name": "Lead Management", "permissions": [
            _permission(12, "lead", "Lead", "read", "write", "update", "delete", "readAll", "updateAll")]},
        {"id": 11, "name": "User Management", "permissions": [
            _permission(4, "user", "User", "read", "write"), _permission(5, "team", "Team", "read", "write")]},
        {"id": 13, "name": "Configuration Management", "permissions": [
            _permission(20, "searchList", "Smart List", "read", "write")]},
    ], "requiredPermissions": [
        {"permissionId": 12, "action": "write", "requiredPermissions": [
            {"permissionId": 12, "action": "read"}, {"permissionId": 4, "action": "read"},
            {"permissionId": 5, "action": "read"}]},
        {"permissionId": 12, "action": "readAll", "requiredPermissions": [
            {"permissionId": 12, "action": "read"}, {"permissionId": 99, "action": "read"}]},  # 99: not in the plan
    ]},
    {"id": 2, "name": "Workflow Automation", "modules": [
        {"id": 30, "name": "Workflow Automation", "permissions": [
            _permission(40, "workflow", "Workflow", "write", "readAll")]},
    ], "requiredPermissions": []},
]

PROFILES = {"content": [{"id": 2, "name": "Admin", "systemDefault": True},
                        {"id": 9, "name": "Sales Rep", "systemDefault": False}], "totalPages": 1}

READ = {"id": 9, "name": "Sales Rep", "description": "Field team", "active": True, "systemCreated": False,
        "permission": [
            {"id": 12, "name": "lead", "actions": {"read": True, "write": True, "update": True, "delete": False,
                                                   "readAll": False, "quotation": True}},  # quotation: not offered
            {"id": 4, "name": "user", "actions": {"read": True}},
            {"id": 5, "name": "team", "actions": {"read": True}},
            {"id": 77, "name": "legacy", "actions": {"read": True}},  # no longer in the plan
        ],
        "productProfileStatus": [{"productId": 1, "status": True}, {"productId": 2, "status": False}]}

HELD = {12: {"read": True, "write": True, "update": True, "delete": False, "readAll": False, "updateAll": False},
        4: {"read": True, "write": False}, 5: {"read": True, "write": False}, 20: {"read": False, "write": False}}


def _kylas(routes=None, profiles=PROFILES):
    return fake_kylas({
        ("GET", LIST): (200, profiles),
        ("GET", CATALOGUE_PATH): (200, CATALOGUE),
        ("POST", "/v1/profiles"): (200, {"id": 31, "name": "Field Rep"}),
        ("GET", "/v1/profiles/9/permissions"): (200, READ),
        ("GET", "/v1/profiles/2/permissions"): (200, {"id": 2, "name": "Admin", "systemCreated": True}),
        ("PUT", "/v1/profiles/9"): (200, {"id": 9, "name": "Sales Rep"}),
        **(routes or {}),
    })


def _writes(calls):
    return [(method, path) for method, path, _ in calls if method in ("POST", "PUT")]


def _sent(calls, method):
    return next(body for m, _, body in calls if m == method)


def _actions(granted):
    return [{"permissionId": pid, "action": action} for pid, action in granted.items()]


# --- profile.create ----------------------------------------------------------------------

@pytest.mark.asyncio
async def test_create_sends_every_plan_permission_with_only_the_asked_actions():
    patcher, calls = _kylas()
    with patcher:
        result = await create_profile_logic({"name": " Field  Rep ", "description": "Door to door", "permissions": {
            "lead": ["Read", "create"], "User": ["read"], "team": ["Read"]}})

    assert _sent(calls, "POST") == {
        "name": "Field Rep", "description": "Door to door",
        "productProfileStatus": [{"productId": 1, "status": True}],  # Workflow Automation: left out, as the form does
        "permissionAction": _actions({**HELD, 12: {**HELD[12], "update": False}}),
    }
    assert result == {"id": 31, "name": "Field Rep", "description": "Door to door", "permissions": [
        {"name": "lead", "label": "Lead", "actions": ["read", "write"]},
        {"name": "user", "label": "User", "actions": ["read"]},
        {"name": "team", "label": "Team", "actions": ["read"]},
    ]}


@pytest.mark.asyncio
async def test_create_takes_labels_and_internal_names_in_any_spacing():
    patcher, calls = _kylas()
    with patcher:
        result = await create_profile_logic({"name": "Viewers", "permissions": {
            "smart list": ["Create", "READ"], "LEAD": ["view all", "Read", "read"], "Team": []}})
    sent = {item["permissionId"]: item["action"] for item in _sent(calls, "POST")["permissionAction"]}
    assert sent[20] == {"read": True, "write": True}
    assert sent[12] == {"read": True, "write": False, "update": False, "delete": False, "readAll": True,
                        "updateAll": False}
    assert [p["actions"] for p in result["permissions"]] == [["read", "readAll"], ["read", "write"]]


@pytest.mark.asyncio
async def test_create_with_no_permissions_turns_the_plan_product_off():
    patcher, calls = _kylas()
    with patcher:
        result = await create_profile_logic({"name": "No Access", "permissions": {}})
    body = _sent(calls, "POST")
    assert body["productProfileStatus"] == [{"productId": 1, "status": False}]
    assert all(not any(item["action"].values()) for item in body["permissionAction"])
    assert result == {"id": 31, "name": "No Access", "permissions": []}


@pytest.mark.asyncio
async def test_create_answers_already_exists_case_ignored():
    patcher, calls = _kylas()
    with patcher, pytest.raises(AlreadyExistsError) as error:
        await create_profile_logic({"name": "sales  rep", "permissions": {"Lead": ["Read"]}})
    assert error.value.existing == {"id": 9, "name": "Sales Rep"}
    assert _writes(calls) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("payload, message", [
    ({"name": " ", "permissions": {}}, "name must be 1 to 255 characters"),
    ({"name": "x" * 256, "permissions": {}}, "name must be 1 to 255 characters"),
    ({"name": "Rep", "description": "d" * 2551, "permissions": {}}, "description must be 1 to 2550 characters"),
    ({"name": "Rep"}, "permissions is required"),
    ({"name": "Rep", "permissions": {}, "active": False}, "profile.create does not set active"),
    ({"name": "Rep", "permissions": ["Lead"]}, "permissions takes {permission: [actions]}"),
    ({"name": "Rep", "permissions": {"Leads": ["Read"]}},
     "'Leads' is not a permission of the tenant's plan. Permissions: Lead, User, Team, Smart List"),
    ({"name": "Rep", "permissions": {"Lead": "Read"}}, "permissions 'Lead' takes a list of actions"),
    ({"name": "Rep", "permissions": {"Lead": ["Quotation"]}},
     "permissions 'Lead': 'Quotation' is not one of its actions. "
     "Its actions: Read, Create, Update, Delete, View All, Modify All"),
    ({"name": "Rep", "permissions": {"Lead": ["Read"], "lead": ["Update"]}}, "permissions names 'Lead' twice"),
    ({"name": "Rep", "permissions": {"Workflow": ["Create"]}},
     "'Workflow' belongs to the Workflow Automation plan product, which Kylas's profile form leaves out of a new "
     "profile: create the profile without it, then add it with profile.update"),
    ({"name": "Rep", "permissions": {"Lead": ["Create", "View All"]}},
     "Kylas needs more permissions for these: Create on Lead needs Read on Lead, Read on Team, Read on User; "
     "View All on Lead needs Read on Lead. Ask the user whether to add them"),
])
async def test_create_checks_everything_before_any_write(payload, message):
    patcher, calls = _kylas()
    with patcher, pytest.raises(ValueError) as error:
        await create_profile_logic(payload)
    assert message in str(error.value)
    assert _writes(calls) == []


# --- profile.update ----------------------------------------------------------------------

@pytest.mark.asyncio
async def test_update_sends_every_plan_permission_back_with_only_the_changes():
    patcher, calls = _kylas()
    with patcher:
        result = await update_profile_logic({"profile": "sales rep", "permissions": {"Smart List": ["Read"]}})

    assert _writes(calls) == [("PUT", "/v1/profiles/9")]
    assert _sent(calls, "PUT") == {
        "name": "Sales Rep", "description": "Field team", "active": True,
        "productProfileStatus": [{"productId": 1, "status": True}, {"productId": 2, "status": False}],
        # as read, kept to what the plan offers (lead quotation, legacy dropped), Smart List changed
        "permissionAction": _actions({**HELD, 20: {"read": True, "write": False},
                                      40: {"write": False, "readAll": False}}),
    }
    assert result["permissions"][-1] == {"name": "searchList", "label": "Smart List", "actions": ["read"]}


@pytest.mark.asyncio
async def test_update_by_id_renames_and_turns_on_the_product_whose_permission_it_grants():
    patcher, calls = _kylas()
    with patcher:
        result = await update_profile_logic({"profile": 9, "new_name": "Field Rep", "permissions": {
            "Workflow": ["Create"]}})
    body = _sent(calls, "PUT")
    assert body["name"] == "Field Rep"
    assert body["productProfileStatus"] == [{"productId": 1, "status": True}, {"productId": 2, "status": True}]
    assert result["name"] == "Field Rep" and result["permissions"][-1]["actions"] == ["write"]


@pytest.mark.asyncio
async def test_update_removing_every_permission_of_a_product_turns_it_off_and_empties_the_description():
    patcher, calls = _kylas()
    with patcher:
        result = await update_profile_logic({"profile": "Sales Rep", "description": "", "permissions": {
            "Lead": [], "User": [], "Team": []}})
    body = _sent(calls, "PUT")
    assert body["description"] is None
    assert body["productProfileStatus"] == [{"productId": 1, "status": False}, {"productId": 2, "status": False}]
    assert result == {"id": 9, "name": "Sales Rep", "permissions": []}


@pytest.mark.asyncio
async def test_update_that_changes_nothing_sends_nothing():
    patcher, calls = _kylas()
    with patcher:
        result = await update_profile_logic({"profile": "Sales Rep", "new_name": "Sales Rep",
                                             "description": "Field team",
                                             "permissions": {"Lead": ["Read", "Create", "Update"]}})
    assert _writes(calls) == []
    assert result["permissions"][0] == {"name": "lead", "label": "Lead", "actions": ["read", "write", "update"]}


@pytest.mark.asyncio
@pytest.mark.parametrize("payload, message", [
    ({"profile": "Sales Rep"}, "Nothing to change: give at least one of new_name, description, permissions"),
    ({"profile": " ", "description": "x"}, "profile is required"),
    ({"profile": "Nobody", "description": "x"}, "No profile named 'Nobody'. setup.profiles lists the profiles."),
    ({"profile": "Admin", "description": "x"},
     "'Admin' is a system profile, which Kylas does not let anyone change"),
    ({"profile": "Sales Rep", "new_name": "admin"}, "Another profile is already named 'Admin' (id 2)"),
    ({"profile": "Sales Rep", "permissions": {"User": []}}, "Create on Lead needs Read on User"),
    ({"profile": "Sales Rep", "new_name": ""}, "new_name must be 1 to 255 characters"),
])
async def test_update_checks_before_any_write(payload, message):
    patcher, calls = _kylas()
    with patcher, pytest.raises(ValueError) as error:
        await update_profile_logic(payload)
    assert message in str(error.value)
    assert _writes(calls) == []


@pytest.mark.asyncio
async def test_update_asks_for_the_id_when_two_profiles_share_a_name():
    profiles = {"content": [{"id": 9, "name": "Sales Rep"}, {"id": 10, "name": "sales rep"}], "totalPages": 1}
    patcher, _ = _kylas(profiles=profiles)
    with patcher, pytest.raises(ValueError) as error:
        await update_profile_logic({"profile": "Sales Rep", "description": "x"})
    assert str(error.value) == "2 profiles are named 'Sales Rep' (ids 9, 10): give the id as profile."


@pytest.mark.asyncio
async def test_finding_a_profile_reads_every_page():
    second = "/v1/profiles?page=1&size=50"
    patcher, _ = _kylas({("GET", second): (200, {"content": [{"id": 9, "name": "Sales Rep"}], "totalPages": 2})},
                        profiles={"content": [{"id": 2, "name": "Admin"}], "totalPages": 2})
    with patcher:
        result = await update_profile_logic({"profile": "Sales Rep", "description": "Inside team"})
    assert result["description"] == "Inside team"


@pytest.mark.asyncio
async def test_kylass_refusal_passes_through():
    refusal = {"code": "01601005", "message": "Insufficient privileges"}
    patcher, _ = _kylas({("PUT", "/v1/profiles/9"): (401, refusal)})
    with patcher, pytest.raises(KylasAPIError) as error:
        await update_profile_logic({"profile": "Sales Rep", "description": "x"})
    assert error.value.status_code == 401 and json.loads(error.value.response_body) == refusal


# --- through the generic tools ------------------------------------------------------------

def test_list_tool_shows_the_profile_ids():
    results = json.loads(list_tool(bucket="profile"))["results"]
    assert {(r["id"], r["intent"]) for r in results} == {("profile.create", "create"), ("profile.update", "update")}


@pytest.mark.asyncio
async def test_build_payload_gives_each_profile_id_its_own_schema():
    create = json.loads(await build_payload("profile.create"))["schema"]
    update = json.loads(await build_payload("profile.update"))["schema"]

    assert create["required"] == ["name", "permissions"]
    assert update["required"] == ["profile"]
    assert set(update["properties"]) == {"profile", "new_name", "description", "permissions"}


@pytest.mark.asyncio
async def test_execute_request_answers_already_exists_with_the_existing_profile():
    patcher, _ = _kylas()
    with patcher:
        result = json.loads(await execute_request("profile.create", {"name": "Sales Rep", "permissions": {}}))
    assert result["ok"] is False and result["error"]["code"] == "ALREADY_EXISTS"
    assert result["error"]["existing"] == {"id": 9, "name": "Sales Rep"}


@pytest.mark.asyncio
async def test_execute_request_returns_the_created_profile():
    patcher, _ = _kylas()
    with patcher:
        result = json.loads(await execute_request("profile.create", {"name": "Field Rep", "permissions": {
            "Smart List": ["Read"]}}))
    assert result["ok"] is True and result["data"]["id"] == 31


@pytest.mark.parametrize("endpoint_id", ["profile.create", "profile.update"])
def test_a_profile_gets_no_record_link_and_has_its_schema(endpoint_id):
    text = json.dumps({"ok": True, "status": 200, "data": {"id": 9, "name": "Sales Rep"}})
    assert links_for(endpoint_id, tools._REGISTRY[endpoint_id], {}, text) == []
    assert tools._REGISTRY_ID_TO_META_TOOL[endpoint_id] in tools._ORIGINAL_TOOL_PARAMETERS
