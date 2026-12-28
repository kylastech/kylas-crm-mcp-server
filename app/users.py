"""Find users, invite them, change them, turn them on or off, resend the invite (/v1/users).

A user search (POST /v1/users/search) takes text (part of a name or email,
as the Users list's search box), emails, a profile, a team, a reporting
manager, on/off and whether the invite was accepted; sd-iam ANDs them.

The fields are those of the caller's user form: sd-config's create (or, for
an update, edit) user layout (GET /v1/ui/layouts/{CREATE|EDIT}/USER), as
Kylas's user form shows it, each field with its options. email, profile,
phone, teams and reporting managers have inputs of their own; first and last
name, designation, department and the user's settings (timezone, date
format, language, currency, country) have named inputs; any other field on
the form (salutation, number format, or one Kylas adds) goes in "fields" by
its label or internal name, so a field Kylas adds needs no change here. Each
value is checked by its field's type (app.form_fields).

An invite (POST /v1/users/invite) emails the person a link to set a password
and takes a paid seat. Settings not given start as the tenant's own, as
Kylas's user form does; a number format not given follows the country, as
sd-iam sets it.

A user update (PUT /v1/users/{id}) replaces the user's teams and reporting
managers with what it is sent, so the user is read and sent back as read
with only the asked changes; teams and reporting_managers take the full list
after the change. That is also how a user leaves a team. The email is not
changed here.

Names in: the profile and teams by name; reporting managers, and the user
itself, by email or id (user.search finds them by name); options by code or
label. Checked before Kylas is called, as the user form and sd-iam do: the
fields the form requires (given, and not emptied), an email nobody has, a
phone number valid for its country, teams that are on, reporting managers
who are on and not the user.

The *_logic functions take execute_request's payload and return a compact
dict; errors are raised as in app.fields.
"""
import asyncio
import json
from typing import Any, Dict, List, Optional

import phonenumbers

from app.config_write import (READ_HINTS, WRITE_HINTS, AlreadyExistsError, call, flag, listing, norm, only,
                               page_number, text, unchanged)
from app.form_fields import Form, check_kept, check_required, take, values
from app.profiles import list_profiles, profile_named
from app.server import mcp
from app.teams import email_address, emails_rule, find_users, list_teams, rule, team_named, user_name, user_search

_USERS = "/v1/users"
_TENANT = "/v1/tenants"
_LAYOUT = "/v1/ui/layouts/{mode}/USER"

_TEXT = (1, 255)

# email, profile, phone, teams and reporting managers have inputs of their own; the default form's other
# fields have named inputs, set by type like any field in "fields".
_FORM = Form("user form", own={"email": "email", "profileId": "profile", "phoneNumbers": "phone", "teams": "teams",
                               "reportingManagers": "reporting_managers"},
             named={"first_name": "firstName", "last_name": "lastName", "designation": "designation",
                    "department": "department", "timezone": "timezone", "date_format": "dateFormat",
                    "language": "language", "currency": "currency", "country": "country"})
_CHANGES = (*_FORM.named, "profile", "phone", "teams", "reporting_managers", "fields")


# --- the caller's user form --------------------------------------------------------------

def _form_field(item: Dict[str, Any]) -> Dict[str, Any]:
    """A user layout field in app.form_fields's shape. Kylas's user settings (timezone, date format,
    language, currency, country, number format) are internal picklists the form sends by code; other
    options go by id (salutation). Other internal fields (availability status, imported by) are
    Kylas's own, and read-only ones (signature, field sales executive) are not set from the form."""
    internal = bool(item.get("internal"))
    return {**item, "name": item.get("internalName"), "max": item.get("length"),
            "fixed": bool(item.get("readOnly")) or (internal and item.get("type") != "PICK_LIST"),
            "sends": "code" if internal else "id"}


def _layout_fields(items: Any) -> List[Dict[str, Any]]:
    """Every field of a layout, its sections walked in order."""
    found: List[Dict[str, Any]] = []
    for item in items if isinstance(items, list) else []:
        if isinstance(item, dict):
            if item.get("type") == "FIELD" and isinstance(item.get("item"), dict):
                found.append(_form_field(item["item"]))
            found += _layout_fields(item.get("layoutItems"))
    return found


async def _form(mode: str) -> List[Dict[str, Any]]:
    """The caller's user form: sd-config's user layout for mode, CREATE or EDIT."""
    layout = await call("GET", _LAYOUT.format(mode=mode), "Read the user form")
    return _layout_fields(layout.get("layoutItems") if isinstance(layout, dict) else None)


# --- inputs of their own -------------------------------------------------------------------

def _phone(value: Any, country: Any) -> Dict[str, Any]:
    """The number in Kylas's shape, as the form sends it, checked as sd-iam does (libphonenumber, valid
    for its country)."""
    raw = str(value or "").strip()
    try:
        number = phonenumbers.parse(raw, str(country or "").upper() or None)
    except phonenumbers.NumberParseException:
        number = None
    if number is None or not phonenumbers.is_valid_number(number):
        where = "" if raw.startswith("+") else f" in {country}" if country else ""
        raise ValueError(f"phone: {raw!r} is not a valid phone number{where}; give it with its country code, "
                         "such as +91 98765 43210")
    return {"type": "MOBILE", "code": phonenumbers.region_code_for_number(number),
            "value": phonenumbers.national_significant_number(number), "dialCode": f"+{number.country_code}",
            "primary": True}


def _main_number(numbers: Any, given: Any, country: Any) -> List[Dict[str, Any]]:
    """The user's numbers with the main one replaced by given (kept as read when it is the same)."""
    new = _phone(given, country)
    numbers = [number for number in numbers or [] if isinstance(number, dict)]
    main = next((i for i, number in enumerate(numbers) if number.get("primary")), 0)
    if numbers and (numbers[main].get("code"), numbers[main].get("value")) == (new["code"], new["value"]):
        return numbers
    return [new, *(number for i, number in enumerate(numbers) if i != main)]


def _managers(users: List[Dict[str, Any]], user_id: Any = None) -> List[Dict[str, Any]]:
    managers = []
    for user in users:
        name = user_name(user)
        if user.get("id") == user_id:
            raise ValueError("reporting_managers: a user cannot report to themselves")
        if user.get("active") is False:
            raise ValueError(f"reporting_managers: {name!r} is turned off; Kylas takes only users who are on")
        managers.append({"id": user.get("id"), "name": name})
    return managers


def _teams(wanted: Any, teams: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """{id, name} of each team named wanted, as sd-iam takes teams."""
    if not isinstance(wanted, (list, tuple)):
        raise ValueError(f"teams takes a list of team names; got {wanted!r}")
    picked: Dict[Any, Dict[str, Any]] = {}
    for name in wanted:
        team = team_named(teams, name, "teams")
        if team.get("active") is False:
            raise ValueError(f"teams: {team.get('name')!r} is turned off; turn it on with team.set_active first")
        picked.setdefault(team.get("id"), {"id": team.get("id"), "name": team.get("name")})
    return list(picked.values())


async def _own(payload: Dict[str, Any], body: Dict[str, Any], profiles: List[Dict[str, Any]],
               teams: List[Dict[str, Any]], user_id: Any = None) -> None:
    """profile, phone, teams and reporting_managers on body, as sd-iam takes them."""
    if payload.get("profile") is not None:
        body["profileId"] = profile_named(profiles, payload["profile"])
    if payload.get("phone") is not None:
        body["phoneNumbers"] = _main_number(body.get("phoneNumbers"), payload["phone"], body.get("country"))
    if payload.get("teams") is not None:
        body["teams"] = _teams(payload["teams"], teams)
    if payload.get("reporting_managers") is not None:
        body["reportingManagers"] = _managers(
            await find_users(payload["reporting_managers"], "reporting_managers"), user_id)


# --- answers -----------------------------------------------------------------------------

def _summary(user: Dict[str, Any], profiles: Optional[List[Dict[str, Any]]] = None,
             fields: Optional[List[Dict[str, Any]]] = None) -> Dict[str, Any]:
    """The user as an answer gives them; with the form's fields, its other fields with a value, by label."""
    profile = next((p.get("name") for p in profiles or [] if p.get("id") == user.get("profileId")), None)
    phone = next((p.get("value") for p in user.get("phoneNumbers") or [] if isinstance(p, dict) and p.get("primary")),
                 None)
    summary = {
        "id": user.get("id"), "name": user_name(user),
        "email": user.get("email"), "active": user.get("active", True) is not False,
        "invite_accepted": user.get("emailVerified"), "profile": profile or user.get("profileId"),
        "teams": [team.get("name") for team in user.get("teams") or [] if isinstance(team, dict)],
        "reporting_managers": [m.get("name") for m in user.get("reportingManagers") or [] if isinstance(m, dict)],
        "phone": phone, "fields": values(user, fields, _FORM) if fields else None,
    }
    return {key: value for key, value in summary.items() if value not in (None, [], {})}


async def _user(wanted: Any) -> Dict[str, Any]:
    if isinstance(wanted, bool) or not norm(wanted):
        raise ValueError("user is required: the user's email or id (user.search finds them by name)")
    return (await find_users([wanted], "user"))[0]


def _no_rows() -> Any:
    """Stands in for a list read that is not needed, inside asyncio.gather."""
    return asyncio.sleep(0, result=[])


# --- user.search -------------------------------------------------------------------------

async def search_users_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    """One page (50, by first name) of the users matching every filter given."""
    only(payload, ("text", "emails", "profile", "team", "reporting_manager", "active", "invite_accepted", "page"),
         "user.search")
    page = page_number(payload)
    active, accepted = flag(payload, "active"), flag(payload, "invite_accepted")
    rules = []
    if payload.get("text") is not None:
        rules.append(rule("multi_field", "multi_field", text(payload["text"], "text", _TEXT), "multi_field"))
    if payload.get("emails") is not None:
        if not isinstance(payload["emails"], (list, tuple)) or not payload["emails"]:
            raise ValueError(f"emails takes a list of email addresses; got {payload['emails']!r}")
        rules.append(emails_rule(list(dict.fromkeys(email_address(value, "emails") for value in payload["emails"]))))

    profiles, teams, managers = await asyncio.gather(
        list_profiles(), list_teams() if payload.get("team") is not None else _no_rows(),
        find_users([payload["reporting_manager"]], "reporting_manager")
        if payload.get("reporting_manager") is not None else _no_rows())
    if payload.get("profile") is not None:
        rules.append(rule("profileId", "equal", profile_named(profiles, payload["profile"]), "long"))
    if payload.get("team") is not None:
        rules.append(rule("teams", "equal", team_named(teams, payload["team"], "team").get("id"), "long"))
    if managers:
        rules.append(rule("reportingManagers", "equal", managers[0].get("id"), "long"))
    if active is not None:
        rules.append(rule("active", "equal", active, "boolean"))
    if accepted is not None:
        rules.append(rule("emailVerified", "equal", accepted, "boolean"))

    data = await user_search(rules, page)
    users = [_summary(user, profiles) for user in data.get("content") or [] if isinstance(user, dict)]
    return listing("users", users, data, page)


# --- user.invite / user.update / user.set_active / user.resend_invite --------------------------

async def invite_user_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    only(payload, ("email", *_CHANGES), "user.invite")
    address = email_address(payload.get("email"), "email")
    existing, form, profiles, teams, tenant = await asyncio.gather(
        user_search([emails_rule([address])], operation="Find user by email"), _form("CREATE"), list_profiles(),
        list_teams() if payload.get("teams") is not None else _no_rows(), call("GET", _TENANT, "Read tenant settings"))
    user = next((user for user in existing.get("content") or []
                 if isinstance(user, dict) and str(user.get("email") or "").casefold() == address), None)
    if user:
        raise AlreadyExistsError(
            f"{user.get('email')} is already a user (id {user.get('id')}). Change them with user.update.",
            {"id": user.get("id"), "name": user.get("name"), "email": user.get("email"),
             "active": user.get("active", True) is not False},
        )

    # Kylas's user settings start as the tenant's own, as the form's do.
    tenant = tenant if isinstance(tenant, dict) else {}
    body: Dict[str, Any] = {"email": address, **{
        field["name"]: tenant[field["name"]] for field in form
        if field.get("sends") == "code" and field.get("type") == "PICK_LIST" and tenant.get(field["name"]) is not None}}
    take(payload, body, form, _FORM)
    if not body.get("numberFormat"):  # as sd-iam sets it, which fails when there is no country
        body["numberFormat"] = "INDIAN_NUMBER_FORMAT" if body.get("country") == "IN" else "INTERNATIONAL_NUMBER_FORMAT"
    await _own(payload, body, profiles, teams)
    check_required(body, form, _FORM, "invite the user in Kylas")
    body.setdefault("phoneNumbers", [])  # sd-iam takes no user without the list

    invited = await call("POST", f"{_USERS}/invite", "Invite user", body)
    return _summary(invited if isinstance(invited, dict) and invited.get("id") else body, profiles, form)


async def update_user_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    only(payload, ("user", *_CHANGES), "user.update")
    if all(payload.get(key) is None for key in _CHANGES):
        raise ValueError(f"Nothing to change: give at least one of {', '.join(_CHANGES)}")
    if payload.get("phone") == "":
        raise ValueError("phone cannot be emptied: Kylas keeps at least one number for a user")

    user, form, profiles, teams = await asyncio.gather(
        _user(payload.get("user")), _form("EDIT"), list_profiles(),
        list_teams() if payload.get("teams") is not None else _no_rows())
    body = dict(user)  # as read: sd-iam ignores the read-only keys, and takes teams and managers as {id, name}
    check_kept(take(payload, body, form, _FORM), form, _FORM)
    await _own(payload, body, profiles, teams, user.get("id"))

    if unchanged(body, user):
        return _summary(user, profiles, form)  # nothing differs from what Kylas has: no write
    saved = await call("PUT", f"{_USERS}/{user.get('id')}", "Update user", body)
    return _summary(saved if isinstance(saved, dict) and saved.get("id") else body, profiles, form)


async def set_user_active_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    only(payload, ("user", "active"), "user.set_active")
    active = flag(payload, "active")
    if active is None:
        raise ValueError("active is required: true turns the user on, false turns them off")
    user = await _user(payload.get("user"))
    if (user.get("active", True) is not False) == active:
        return _summary(user)  # already so: no call
    saved = await call("PUT", f"{_USERS}/{user.get('id')}/{'activate' if active else 'deactivate'}",
                       f"Turn user {'on' if active else 'off'}")
    return _summary(saved if isinstance(saved, dict) and saved.get("id") else {**user, "active": active})


async def resend_invite_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    only(payload, ("user",), "user.resend_invite")
    user = await _user(payload.get("user"))
    if user.get("emailVerified"):
        raise ValueError(f"{user.get('email')} has already accepted the invite; there is nothing to resend")
    await call("PUT", f"{_USERS}/{user.get('id')}/resend-registration-token", "Resend the invite")
    return {**_summary(user), "invite_resent": True}


# ---------------------------------------------------------------------------
# Hidden tools: their parameters are the user.* input schemas
# ---------------------------------------------------------------------------

@mcp.tool(annotations=READ_HINTS)
async def search_users(
    text: Optional[str] = None,
    emails: Optional[List[str]] = None,
    profile: Optional[str] = None,
    team: Optional[str] = None,
    reporting_manager: Optional[str] = None,
    active: Optional[bool] = None,
    invite_accepted: Optional[bool] = None,
    page: int = 0,
) -> str:
    """Find users by name or email, profile, team, manager, on/off or invite state. See the user.search usage notes."""
    return json.dumps(await search_users_logic({
        "text": text, "emails": emails, "profile": profile, "team": team, "reporting_manager": reporting_manager,
        "active": active, "invite_accepted": invite_accepted, "page": page,
    }))


@mcp.tool(annotations={**WRITE_HINTS, "destructiveHint": True})
async def invite_user(
    email: str,
    first_name: str,
    last_name: str,
    profile: str,
    phone: Optional[str] = None,
    teams: Optional[List[str]] = None,
    reporting_managers: Optional[List[str]] = None,
    designation: Optional[str] = None,
    department: Optional[str] = None,
    timezone: Optional[str] = None,
    date_format: Optional[str] = None,
    language: Optional[str] = None,
    currency: Optional[str] = None,
    country: Optional[str] = None,
    fields: Optional[Dict[str, Any]] = None,
) -> str:
    """Invite a user: Kylas emails them and they take a seat. See the user.invite usage notes."""
    return json.dumps(await invite_user_logic({
        "email": email, "first_name": first_name, "last_name": last_name, "profile": profile, "phone": phone,
        "teams": teams, "reporting_managers": reporting_managers, "designation": designation,
        "department": department, "timezone": timezone, "date_format": date_format, "language": language,
        "currency": currency, "country": country, "fields": fields,
    }))


@mcp.tool(annotations={**WRITE_HINTS, "destructiveHint": True, "idempotentHint": True})
async def update_user(
    user: str,
    first_name: Optional[str] = None,
    last_name: Optional[str] = None,
    profile: Optional[str] = None,
    phone: Optional[str] = None,
    teams: Optional[List[str]] = None,
    reporting_managers: Optional[List[str]] = None,
    designation: Optional[str] = None,
    department: Optional[str] = None,
    timezone: Optional[str] = None,
    date_format: Optional[str] = None,
    language: Optional[str] = None,
    currency: Optional[str] = None,
    country: Optional[str] = None,
    fields: Optional[Dict[str, Any]] = None,
) -> str:
    """Change a user. See the user.update usage notes."""
    return json.dumps(await update_user_logic({
        "user": user, "first_name": first_name, "last_name": last_name, "profile": profile, "phone": phone,
        "teams": teams, "reporting_managers": reporting_managers, "designation": designation,
        "department": department, "timezone": timezone, "date_format": date_format, "language": language,
        "currency": currency, "country": country, "fields": fields,
    }))


@mcp.tool(annotations={**WRITE_HINTS, "destructiveHint": True, "idempotentHint": True})
async def set_user_active(user: str, active: bool) -> str:
    """Turn a user on or off. See the user.set_active usage notes."""
    return json.dumps(await set_user_active_logic({"user": user, "active": active}))


@mcp.tool(annotations={**WRITE_HINTS, "destructiveHint": True})
async def resend_user_invite(user: str) -> str:
    """Email a user their invite again. See the user.resend_invite usage notes."""
    return json.dumps(await resend_invite_logic({"user": user}))
