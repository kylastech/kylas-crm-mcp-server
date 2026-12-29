"""Create and change profiles, the permission sets users get (/v1/profiles).

A profile grants actions (Read, Create, View All, ...) on the permissions of
the tenant's plan (Lead, Deal, Smart List, ...). The plan's catalogue (sd-iam
GET /v1/plans/products) says which permissions there are, which actions each
offers and which actions need others; sd-iam refuses a profile that grants
an action without the ones it needs. The catalogue groups permissions into
plan products (Sales, ...), each turned on or off for a profile.

Kylas's profile form saves the whole profile, and sd-iam drops every
permission a save leaves out. So a create sends every plan permission, and
an update reads the profile and sends every plan permission back with only
the asked changes, as the form does. A plan product is turned on when the
profile gets any of its permissions and off when it has none; an update
touches only the products whose permissions it changes.

Checked before Kylas is called, as the profile form and sd-iam do: name 1-255
characters, description up to 2550, permissions and actions the plan
offers, every action an action needs (the answer lists what is missing; it
does not add it), no change to a system profile. Kylas refuses two profiles
with one name; profile.create answers ALREADY_EXISTS, case ignored.

The *_logic functions take execute_request's payload and return a compact
dict; errors are raised as in app.fields.
"""
import asyncio
import json
import re
from typing import Any, Dict, List, Optional, Set

from app.config_write import WRITE_HINTS, AlreadyExistsError, call, clearable, norm, only, text
from app.server import mcp

_PROFILES = "/v1/profiles"
_CATALOGUE = "/v1/plans/products"
_PAGE = 50  # the most a Kylas list returns per page

_NAME = (1, 255)
_DESCRIPTION = (1, 2550)
_SETTINGS = ("description", "permissions")

# The plan product the profile form leaves out of a new profile
_LEFT_OUT_OF_NEW = "Workflow Automation"

_ACTIONS = {
    "read": "Read", "write": "Create", "update": "Update", "delete": "Delete", "call": "Call", "email": "Email",
    "sms": "SMS", "task": "Task", "note": "Note", "meeting": "Meeting", "document": "Document",
    "readAll": "View All", "updateAll": "Modify All", "deleteAll": "Delete All", "quotation": "Quotation",
    "reshare": "Reshare", "reassign": "Reassign",
}

Granted = Dict[Any, Set[str]]  # permission id -> the action keys it grants


def _squash(value: Any) -> str:
    """For matching names: case, spaces, _, - and & ignored ("Smart List" is searchList)."""
    return re.sub(r"[\s_\-&]+", "", str(value or "")).casefold()


def _action_label(key: str) -> str:
    return _ACTIONS.get(key, key)


# --- the plan's catalogue ----------------------------------------------------------------

def _catalogue(data: Any, new: bool) -> Dict[str, Any]:
    """The plan's permissions by id {id, name, label, offered (action keys), products}, what each
    (permission, action) needs, and the plan products a save sends, each with its permission ids."""
    permissions: Dict[Any, Dict[str, Any]] = {}
    needs: Dict[tuple, Set[tuple]] = {}
    products: List[Dict[str, Any]] = []
    for product in data if isinstance(data, list) else []:
        if not isinstance(product, dict):
            continue
        ids = []
        for module in product.get("modules") or []:
            for item in (module or {}).get("permissions") or []:
                entry = permissions.setdefault(item.get("id"), {
                    "id": item.get("id"), "name": item.get("name"),
                    "label": item.get("displayName") or item.get("name"),
                    "offered": [key for key, on in (item.get("actions") or {}).items() if on is True],
                    "products": [],
                })
                entry["products"].append(product.get("name"))
                ids.append(item.get("id"))
        for item in product.get("requiredPermissions") or []:
            needs.setdefault((item.get("permissionId"), item.get("action")), set()).update(
                (need.get("permissionId"), need.get("action")) for need in item.get("requiredPermissions") or [])
        if not (new and product.get("name") == _LEFT_OUT_OF_NEW):
            products.append({"id": product.get("id"), "permissions": ids})
    sent = list(dict.fromkeys(pid for product in products for pid in product["permissions"]))
    if not sent:
        raise ValueError("Kylas lists no plan permissions for this tenant, so no profile can be set")
    return {"permissions": permissions, "needs": needs, "products": products, "sent": sent}


def _permission(catalogue: Dict[str, Any], wanted: Any) -> Dict[str, Any]:
    """The plan permission named wanted (label, internal name or id)."""
    permissions, sent = catalogue["permissions"], catalogue["sent"]
    found = next((p for p in permissions.values()
                  if _squash(wanted) and _squash(wanted) in (_squash(p["name"]), _squash(p["label"]))
                  or str(p["id"]) == str(wanted).strip()), None)
    if found is None:
        labels = ", ".join(permissions[pid]["label"] for pid in sent)
        raise ValueError(f"permissions: {wanted!r} is not a permission of the tenant's plan. Permissions: {labels}")
    if found["id"] not in sent:
        raise ValueError(f"permissions: {found['label']!r} belongs to the {', '.join(found['products'])} plan "
                         "product, which Kylas's profile form leaves out of a new profile: create the profile "
                         "without it, then add it with profile.update")
    return found


def _actions(permission: Dict[str, Any], wanted: Any) -> Set[str]:
    """The action keys named in wanted (labels or keys), each one the permission offers."""
    key = f"permissions {permission['label']!r}"
    if not isinstance(wanted, (list, tuple)):
        raise ValueError(f"{key} takes a list of actions, such as [\"Read\", \"Create\"] ([] removes its access); "
                         f"got {wanted!r}")
    keys = set()
    for action in wanted:
        found = next((k for k in permission["offered"] if _squash(action) in (_squash(k), _squash(_action_label(k)))),
                     None)
        if found is None:
            offered = ", ".join(_action_label(k) for k in permission["offered"]) or "none"
            raise ValueError(f"{key}: {action!r} is not one of its actions. Its actions: {offered}")
        keys.add(found)
    return keys


def _asked(value: Any, catalogue: Dict[str, Any]) -> Granted:
    if not isinstance(value, dict):
        raise ValueError("permissions takes {permission: [actions]}, such as {\"Lead\": [\"Read\", \"Create\"]}; "
                         f"got {value!r}")
    asked: Granted = {}
    for wanted, actions in value.items():
        permission = _permission(catalogue, wanted)
        if permission["id"] in asked:
            raise ValueError(f"permissions names {permission['label']!r} twice")
        asked[permission["id"]] = _actions(permission, actions)
    return asked


def _lacking(granted: Granted, catalogue: Dict[str, Any]) -> List[str]:
    """Each granted action whose needed actions (in the plan) are not granted, with what it needs."""
    permissions, needs, sent = catalogue["permissions"], catalogue["needs"], set(catalogue["sent"])
    lines = []
    for pid in catalogue["sent"]:
        for key in permissions[pid]["offered"]:
            if key not in granted.get(pid, ()):
                continue
            missing = sorted(f"{_action_label(need_key)} on {permissions[need_id]['label']}"
                             for need_id, need_key in needs.get((pid, key), ())
                             if need_id in sent and need_key in permissions[need_id]["offered"]
                             and need_key not in granted.get(need_id, ()))
            if missing:
                lines.append(f"{_action_label(key)} on {permissions[pid]['label']} needs {', '.join(missing)}")
    return lines


def _check_needs(granted: Granted, catalogue: Dict[str, Any]) -> None:
    lacking = _lacking(granted, catalogue)
    if lacking:
        raise ValueError(f"Kylas needs more permissions for these: {'; '.join(lacking)}. Ask the user whether to "
                         "add them to permissions, or leave out what needs them.")


# --- reading Kylas -----------------------------------------------------------------------

async def list_profiles() -> List[Dict[str, Any]]:
    """Every profile, system ones included."""
    found: List[Dict[str, Any]] = []
    page = 0
    while True:
        data = await call("GET", f"{_PROFILES}?page={page}&size={_PAGE}", "List profiles") or {}
        found += [profile for profile in data.get("content") or [] if isinstance(profile, dict)]
        page += 1
        if page >= int(data.get("totalPages") or 0):
            return found


def profile_named(profiles: List[Dict[str, Any]], wanted: Any) -> Any:
    """The id of the one profile named wanted (case and spacing ignored)."""
    matches = [profile for profile in profiles if norm(profile.get("name")) == norm(wanted)]
    if not matches:
        raise ValueError(f"No profile named {wanted!r}. setup.profiles lists the profiles.")
    if len(matches) > 1:
        ids = ", ".join(str(profile.get("id")) for profile in matches)
        raise ValueError(f"{len(matches)} profiles are named {wanted!r} (ids {ids}): give the id as profile.")
    return matches[0].get("id")


def _held(profile: Dict[str, Any], catalogue: Dict[str, Any]) -> Granted:
    """What the profile grants, kept to what the plan offers (the form drops the rest)."""
    permissions, sent = catalogue["permissions"], set(catalogue["sent"])
    held: Granted = {}
    for item in profile.get("permission") or []:
        if isinstance(item, dict) and item.get("id") in sent:
            actions = item.get("actions") or item.get("action") or {}
            held[item["id"]] = {key for key in permissions[item["id"]]["offered"] if actions.get(key) is True}
    return held


# --- the body sent and the answer --------------------------------------------------------

def _statuses(catalogue: Dict[str, Any], granted: Granted, changed: Optional[Set[Any]] = None,
              profile: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
    """Each plan product on when the profile grants any of its permissions; on an update, a product
    none of whose permissions changed keeps the status it has."""
    current = {status.get("productId"): status.get("status")
               for status in (profile or {}).get("productProfileStatus") or [] if isinstance(status, dict)}
    statuses = []
    for product in catalogue["products"]:
        on = any(granted.get(pid) for pid in product["permissions"])
        if changed is not None and not changed.intersection(product["permissions"]) \
                and isinstance(current.get(product["id"]), bool):
            on = current[product["id"]]
        statuses.append({"productId": product["id"], "status": on})
    return statuses


def _permission_actions(catalogue: Dict[str, Any], granted: Granted) -> List[Dict[str, Any]]:
    """Every plan permission with each action it offers set, as the profile form sends them."""
    permissions = catalogue["permissions"]
    return [{"permissionId": pid, "action": {key: key in granted.get(pid, ()) for key in permissions[pid]["offered"]}}
            for pid in catalogue["sent"]]


def _summary(profile_id: Any, name: Any, description: Any, granted: Granted,
             catalogue: Dict[str, Any]) -> Dict[str, Any]:
    permissions = catalogue["permissions"]
    summary = {"id": profile_id, "name": name, "description": description, "permissions": [
        {"name": permissions[pid]["name"], "label": permissions[pid]["label"],
         "actions": [key for key in permissions[pid]["offered"] if key in granted[pid]]}
        for pid in catalogue["sent"] if granted.get(pid)]}
    return {key: value for key, value in summary.items() if value is not None}


# --- profile.create / profile.update -------------------------------------------------------

async def create_profile_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    only(payload, ("name", *_SETTINGS), "profile.create")
    name = text(payload.get("name"), "name", _NAME)
    description = clearable(payload["description"], "description", _DESCRIPTION) \
        if payload.get("description") is not None else None
    if payload.get("permissions") is None:
        raise ValueError("permissions is required: {permission: [actions]}; {} makes a profile with no access")

    profiles, data = await asyncio.gather(list_profiles(), call("GET", _CATALOGUE, "Read the plan's permissions"))
    taken = next((profile for profile in profiles if norm(profile.get("name")) == norm(name)), None)
    if taken:
        raise AlreadyExistsError(
            f"A profile named {taken.get('name')!r} already exists (id {taken.get('id')}). "
            "Use it, or change it with profile.update.",
            {"id": taken.get("id"), "name": taken.get("name")},
        )
    catalogue = _catalogue(data, new=True)
    granted = _asked(payload["permissions"], catalogue)
    _check_needs(granted, catalogue)

    created = await call("POST", _PROFILES, "Create profile", {
        "name": name, "description": description, "productProfileStatus": _statuses(catalogue, granted),
        "permissionAction": _permission_actions(catalogue, granted),
    })
    return _summary(created.get("id") if isinstance(created, dict) else None, name, description, granted, catalogue)


async def update_profile_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    only(payload, ("profile", "new_name", *_SETTINGS), "profile.update")
    if all(payload.get(key) is None for key in ("new_name", *_SETTINGS)):
        raise ValueError(f"Nothing to change: give at least one of new_name, {', '.join(_SETTINGS)}")
    new_name = text(payload["new_name"], "new_name", _NAME) if payload.get("new_name") is not None else None
    new_description = clearable(payload["description"], "description", _DESCRIPTION) \
        if payload.get("description") is not None else None
    wanted = payload.get("profile")
    if isinstance(wanted, bool) or not norm(wanted):
        raise ValueError("profile is required: the profile's name or id")

    by_id = isinstance(wanted, int) or str(wanted).strip().isdigit()
    profiles = await list_profiles() if new_name is not None or not by_id else []
    profile_id = int(wanted) if by_id else profile_named(profiles, wanted)
    profile, data = await asyncio.gather(call("GET", f"{_PROFILES}/{profile_id}/permissions", "Read profile"),
                                         call("GET", _CATALOGUE, "Read the plan's permissions"))
    profile = profile if isinstance(profile, dict) else {}
    name = profile.get("name")
    if profile.get("systemCreated") or profile.get("isSystemCreated"):
        raise ValueError(f"{name!r} is a system profile, which Kylas does not let anyone change; "
                         "create a new profile with profile.create instead")
    if new_name and norm(new_name) != norm(name):
        clash = next((p for p in profiles if norm(p.get("name")) == norm(new_name) and p.get("id") != profile_id),
                     None)
        if clash:
            raise ValueError(f"Another profile is already named {clash.get('name')!r} (id {clash.get('id')})")

    catalogue = _catalogue(data, new=False)
    held = _held(profile, catalogue)
    asked = _asked(payload["permissions"], catalogue) if payload.get("permissions") is not None else {}
    granted = {**held, **asked}
    changed = {pid for pid, keys in asked.items() if keys != held.get(pid, set())}
    _check_needs(granted, catalogue)
    description = new_description if payload.get("description") is not None else profile.get("description")
    saved_name = new_name or name

    if saved_name == name and description == profile.get("description") and not changed:
        return _summary(profile_id, name, description, held, catalogue)  # nothing differs: no write
    body = {"name": saved_name, "description": description}
    if isinstance(profile.get("active"), bool):
        body["active"] = profile["active"]
    body["productProfileStatus"] = _statuses(catalogue, granted, changed, profile)
    body["permissionAction"] = _permission_actions(catalogue, granted)
    await call("PUT", f"{_PROFILES}/{profile_id}", "Update profile", body)
    return _summary(profile_id, saved_name, description, granted, catalogue)


# ---------------------------------------------------------------------------
# Hidden tools: their parameters are the profile.* input schemas
# ---------------------------------------------------------------------------

@mcp.tool(annotations=WRITE_HINTS)
async def create_profile(
    name: str,
    permissions: Dict[str, List[str]],
    description: Optional[str] = None,
) -> str:
    """Create a profile: what its users may do. See the profile.create usage notes."""
    return json.dumps(await create_profile_logic(
        {"name": name, "permissions": permissions, "description": description}))


@mcp.tool(annotations={**WRITE_HINTS, "destructiveHint": True, "idempotentHint": True})
async def update_profile(
    profile: str,
    new_name: Optional[str] = None,
    description: Optional[str] = None,
    permissions: Optional[Dict[str, List[str]]] = None,
) -> str:
    """Change a profile's name, description or permissions. See the profile.update usage notes."""
    return json.dumps(await update_profile_logic(
        {"profile": profile, "new_name": new_name, "description": description, "permissions": permissions}))
