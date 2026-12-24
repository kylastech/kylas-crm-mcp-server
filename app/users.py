"""Find users, invite them, change them, turn them on or off, resend the invite (/v1/users).

A user search (POST /v1/users/search) takes text (part of a name or email,
as the Users list's search box), emails, a profile, a team, a reporting
manager, on/off and whether the invite was accepted; sd-iam ANDs them.

An invite (POST /v1/users/invite) emails the person a link to set a password
and takes a paid seat. Kylas needs a profile, timezone, date format and the
rest of a user's settings; what is not given is the tenant's own (timezone,
date format, language, currency, country), as Kylas's user form starts with.

A user update (PUT /v1/users/{id}) replaces the user's teams and reporting
managers with what it is sent, so the user is read and sent back as read
with only the asked changes; teams and reporting_managers take the full list
after the change. That is also how a user leaves a team. The email is not
changed here.

Names in: the profile and teams by name; reporting managers, and the user
itself, by email or id (user.search finds them by name); timezone, date
format, language, currency and country by code or label. Checked before
Kylas is called, as the user form and sd-iam do: names 1-255 characters, an
email nobody has, a phone number valid for its country, teams that are on,
reporting managers who are on and not the user, settings Kylas lists.

The *_logic functions take execute_request's payload and return a compact
dict; errors are raised as in app.fields.
"""
import asyncio
import json
from typing import Any, Dict, List, Optional

import phonenumbers

from app.config_write import (READ_HINTS, WRITE_HINTS, AlreadyExistsError, call, choices, clearable, flag, listing,
                               norm, only, page_number, standard_picklists, text)
from app.profiles import list_profiles, profile_named
from app.server import mcp
from app.teams import email_address, emails_rule, find_users, list_teams, rule, team_named, user_search

_USERS = "/v1/users"
_TENANT = "/v1/tenants"

_NAME = (1, 255)

# input -> (Kylas key, sd-config standard picklist); the tenant's own value when an invite leaves it out
_SETTINGS = {"timezone": ("timezone", "TIMEZONE"), "date_format": ("dateFormat", "DATE_FORMAT"),
             "language": ("language", "LANG"), "currency": ("currency", "CURRENCY"),
             "country": ("country", "COUNTRY")}
_TEXTS = ("designation", "department", "title")  # same key in Kylas; "" empties them
_CHANGES = ("first_name", "last_name", "profile", "phone", "teams", "reporting_managers", *_TEXTS, *_SETTINGS)


def _code(options: List[Dict[str, Any]], wanted: Any, key: str, kept: Any = None) -> str:
    """The code (name) of the option named wanted by code or label; a turned-off one only if kept."""
    found = next((option for option in options
                  if norm(wanted) in (norm(option.get("name")), norm(option.get("displayName")))), None)
    if found is not None and (not found.get("disabled") or found.get("name") == kept):
        return found["name"]
    on = [f"{option.get('name')} ({option.get('displayName')})" if option.get("displayName") != option.get("name")
          else str(option.get("name")) for option in options if not option.get("disabled")]
    raise ValueError(f"{key}: {wanted!r} {'is turned off' if found else 'is not an option'}. {choices(wanted, on)}")


def _phone(value: Any, country: Any) -> Dict[str, Any]:
    """The number in Kylas's shape, checked as sd-iam does (libphonenumber, valid for its country)."""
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
            "value": phonenumbers.national_significant_number(number), "primary": True}


def _managers(users: List[Dict[str, Any]], user_id: Any = None) -> List[Dict[str, Any]]:
    managers = []
    for user in users:
        name = user.get("name") or " ".join(filter(None, (user.get("firstName"), user.get("lastName"))))
        if user.get("id") == user_id:
            raise ValueError("reporting_managers: a user cannot report to themselves")
        if user.get("active") is False:
            raise ValueError(f"reporting_managers: {name!r} is turned off; Kylas takes only users who are on")
        managers.append({"id": user.get("id"), "name": name})
    return managers


def _teams(wanted: Any, teams: List[Dict[str, Any]]) -> List[Any]:
    if not isinstance(wanted, (list, tuple)):
        raise ValueError(f"teams takes a list of team names; got {wanted!r}")
    ids = []
    for name in wanted:
        team = team_named(teams, name, "teams")
        if team.get("active") is False:
            raise ValueError(f"teams: {team.get('name')!r} is turned off; turn it on with team.set_active first")
        ids.append(team.get("id"))
    return list(dict.fromkeys(ids))


def _summary(user: Dict[str, Any], profiles: Optional[List[Dict[str, Any]]] = None,
             settings: bool = True) -> Dict[str, Any]:
    profile = next((p.get("name") for p in profiles or [] if p.get("id") == user.get("profileId")), None)
    phone = next((p.get("value") for p in user.get("phoneNumbers") or [] if isinstance(p, dict) and p.get("primary")),
                 None)
    summary = {
        "id": user.get("id"), "name": user.get("name") or f"{user.get('firstName')} {user.get('lastName')}",
        "email": user.get("email"), "active": user.get("active", True) is not False,
        "invite_accepted": user.get("emailVerified"), "profile": profile or user.get("profileId"),
        "teams": [team.get("name") for team in user.get("teams") or [] if isinstance(team, dict)],
        "reporting_managers": [m.get("name") for m in user.get("reportingManagers") or [] if isinstance(m, dict)],
        "phone": phone, **{key: user.get(key) for key in _TEXTS},
        **{key: user.get(sent) for key, (sent, _) in _SETTINGS.items() if settings},
    }
    return {key: value for key, value in summary.items() if value not in (None, [])}


async def _user(wanted: Any) -> Dict[str, Any]:
    if isinstance(wanted, bool) or not norm(wanted):
        raise ValueError("user is required: the user's email or id (user.search finds them by name)")
    return (await find_users([wanted], "user"))[0]


async def _settings(payload: Dict[str, Any], body: Dict[str, Any], current: Dict[str, Any]) -> None:
    """Each setting given, as Kylas's code, into body; a turned-off one only if the user already has it."""
    asked = [key for key in _SETTINGS if payload.get(key) is not None]
    if not asked:
        return
    picklists = await standard_picklists()
    for key in asked:
        sent, picklist = _SETTINGS[key]
        options = [option for option in picklists.get(picklist) or [] if isinstance(option, dict)]
        body[sent] = _code(options, payload[key], key, kept=current.get(sent))


# --- user.search -------------------------------------------------------------------------

async def search_users_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    """One page (50, by first name) of the users matching every filter given."""
    only(payload, ("text", "emails", "profile", "team", "reporting_manager", "active", "invite_accepted", "page"),
         "user.search")
    page = page_number(payload)
    active, accepted = flag(payload, "active"), flag(payload, "invite_accepted")
    rules = []
    if payload.get("text") is not None:
        rules.append(rule("multi_field", "multi_field", text(payload["text"], "text", _NAME), "multi_field"))
    if payload.get("emails") is not None:
        if not isinstance(payload["emails"], (list, tuple)) or not payload["emails"]:
            raise ValueError(f"emails takes a list of email addresses; got {payload['emails']!r}")
        rules.append(emails_rule(list(dict.fromkeys(email_address(value, "emails") for value in payload["emails"]))))

    profiles, teams, managers = await asyncio.gather(
        list_profiles(), list_teams() if payload.get("team") is not None else asyncio.sleep(0, result=[]),
        find_users([payload["reporting_manager"]], "reporting_manager")
        if payload.get("reporting_manager") is not None else asyncio.sleep(0, result=[]))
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
    users = [_summary(user, profiles, settings=False) for user in data.get("content") or [] if isinstance(user, dict)]
    return listing("users", users, data, page)


# --- user.invite / user.update / user.set_active / user.resend_invite --------------------------

async def invite_user_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    only(payload, ("email", *_CHANGES), "user.invite")
    address = email_address(payload.get("email"), "email")
    body: Dict[str, Any] = {"email": address, "firstName": text(payload.get("first_name"), "first_name", _NAME),
                            "lastName": text(payload.get("last_name"), "last_name", _NAME)}
    for key in _TEXTS:
        if payload.get(key) is not None:
            body[key] = clearable(payload[key], key, _NAME)
    if payload.get("profile") is None:
        raise ValueError("profile is required: the profile's name (setup.profiles lists them)")

    existing, profiles, teams, tenant = await asyncio.gather(
        user_search([emails_rule([address])], operation="Find user by email"), list_profiles(),
        list_teams() if payload.get("teams") is not None else asyncio.sleep(0, result=[]),
        call("GET", _TENANT, "Read tenant settings"))
    user = next((user for user in existing.get("content") or []
                 if isinstance(user, dict) and str(user.get("email") or "").casefold() == address), None)
    if user:
        raise AlreadyExistsError(
            f"{user.get('email')} is already a user (id {user.get('id')}). Change them with user.update.",
            {"id": user.get("id"), "name": user.get("name"), "email": user.get("email"),
             "active": user.get("active", True) is not False},
        )
    body["profileId"] = profile_named(profiles, payload["profile"])
    tenant = tenant if isinstance(tenant, dict) else {}
    body.update({sent: tenant.get(sent) for sent, _ in _SETTINGS.values() if tenant.get(sent) is not None})
    await _settings(payload, body, {})
    if not body.get("country"):
        body["numberFormat"] = "INTERNATIONAL_NUMBER_FORMAT"  # sd-iam picks it from the country, which is unset
    body["phoneNumbers"] = [_phone(payload["phone"], body.get("country"))] if payload.get("phone") else []
    if payload.get("teams") is not None:
        body["teams"] = _teams(payload["teams"], teams)
    if payload.get("reporting_managers") is not None:
        body["reportingManagers"] = _managers(await find_users(payload["reporting_managers"], "reporting_managers"))

    invited = await call("POST", f"{_USERS}/invite", "Invite user", body)
    return _summary(invited if isinstance(invited, dict) and invited.get("id") else body, profiles)


async def update_user_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    only(payload, ("user", *_CHANGES), "user.update")
    if all(payload.get(key) is None for key in _CHANGES):
        raise ValueError(f"Nothing to change: give at least one of {', '.join(_CHANGES)}")
    if payload.get("phone") == "":
        raise ValueError("phone cannot be emptied: Kylas keeps at least one number for a user")
    changes: Dict[str, Any] = {}
    for key, sent in (("first_name", "firstName"), ("last_name", "lastName")):
        if payload.get(key) is not None:
            changes[sent] = text(payload[key], key, _NAME)
    for key in _TEXTS:
        if payload.get(key) is not None:
            changes[key] = clearable(payload[key], key, _NAME)

    user, profiles, teams = await asyncio.gather(
        _user(payload.get("user")), list_profiles(),
        list_teams() if payload.get("teams") is not None else asyncio.sleep(0, result=[]))
    # The user as read; sd-iam ignores the read-only keys. Only teams changes shape: read as {id, name}, sent as ids.
    body = {**user, "teams": [team.get("id") for team in user.get("teams") or [] if isinstance(team, dict)]}
    before = json.dumps(body, sort_keys=True, default=str)

    body.update(changes)
    if payload.get("profile") is not None:
        body["profileId"] = profile_named(profiles, payload["profile"])
    await _settings(payload, body, user)
    if payload.get("phone") is not None:
        numbers = [number for number in body.get("phoneNumbers") or [] if isinstance(number, dict)]
        primary = next((i for i, number in enumerate(numbers) if number.get("primary")), 0)
        others = [number for i, number in enumerate(numbers) if i != primary]
        body["phoneNumbers"] = [_phone(payload["phone"], body.get("country")), *others]  # the main number replaced
    if payload.get("teams") is not None:
        body["teams"] = _teams(payload["teams"], teams)
    if payload.get("reporting_managers") is not None:
        body["reportingManagers"] = _managers(
            await find_users(payload["reporting_managers"], "reporting_managers"), user.get("id"))

    if json.dumps(body, sort_keys=True, default=str) == before:
        return _summary(user, profiles)  # nothing differs from what Kylas has: no write
    saved = await call("PUT", f"{_USERS}/{user.get('id')}", "Update user", body)
    return _summary(saved if isinstance(saved, dict) and saved.get("id") else {**user, **body}, profiles)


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
    title: Optional[str] = None,
    timezone: Optional[str] = None,
    date_format: Optional[str] = None,
    language: Optional[str] = None,
    currency: Optional[str] = None,
    country: Optional[str] = None,
) -> str:
    """Invite a user: Kylas emails them and they take a seat. See the user.invite usage notes."""
    return json.dumps(await invite_user_logic({
        "email": email, "first_name": first_name, "last_name": last_name, "profile": profile, "phone": phone,
        "teams": teams, "reporting_managers": reporting_managers, "designation": designation,
        "department": department, "title": title, "timezone": timezone, "date_format": date_format,
        "language": language, "currency": currency, "country": country,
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
    title: Optional[str] = None,
    timezone: Optional[str] = None,
    date_format: Optional[str] = None,
    language: Optional[str] = None,
    currency: Optional[str] = None,
    country: Optional[str] = None,
) -> str:
    """Change a user. See the user.update usage notes."""
    return json.dumps(await update_user_logic({
        "user": user, "first_name": first_name, "last_name": last_name, "profile": profile, "phone": phone,
        "teams": teams, "reporting_managers": reporting_managers, "designation": designation,
        "department": department, "title": title, "timezone": timezone, "date_format": date_format,
        "language": language, "currency": currency, "country": country,
    }))


@mcp.tool(annotations={**WRITE_HINTS, "destructiveHint": True, "idempotentHint": True})
async def set_user_active(user: str, active: bool) -> str:
    """Turn a user on or off. See the user.set_active usage notes."""
    return json.dumps(await set_user_active_logic({"user": user, "active": active}))


@mcp.tool(annotations={**WRITE_HINTS, "destructiveHint": True})
async def resend_user_invite(user: str) -> str:
    """Email a user their invite again. See the user.resend_invite usage notes."""
    return json.dumps(await resend_invite_logic({"user": user}))
