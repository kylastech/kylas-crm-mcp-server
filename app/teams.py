"""Find teams, create them, change them, add members, turn them on or off (/v1/teams).

Kylas's members call (PUT /v1/teams/{id}/users) only adds users to a team, as
the Assign Users page does; a user leaves a team when that user's own teams
change (user.update). A team can be turned off only once it has no users,
and members can be added only to a team that is on.

Members are given by email or user id (user.search finds them by name);
the server finds them with one user search. Checked before Kylas is called:
name 1-255 characters, description up to 2550, members that exist, no
second team with the name (Kylas refuses it too; team.create answers
ALREADY_EXISTS, case ignored).

Users are found here (sd-iam's user search), not in app.users, because both
team and user tools need them and app.users builds on this module.

The *_logic functions take execute_request's payload and return a compact
dict; errors are raised as in app.fields.
"""
import asyncio
import json
import re
from typing import Any, Dict, List, Optional

from app.client import KylasAPIError
from app.config_write import (READ_HINTS, WRITE_HINTS, AlreadyExistsError, call, clearable, flag, listing, norm,
                               only, page_number, partial, read, text, unchanged)
from app.server import mcp

_TEAMS = "/v1/teams"
_USERS = "/v1/users"
_PAGE = 50  # the most a Kylas list returns per page

_NAME = (1, 255)
_DESCRIPTION = (1, 2550)
_EMAIL = re.compile(r'(([^<>()\[\]\\.,;:\s@"]+(\.[^<>()\[\]\\.,;:\s@"]+)*)|(".+"))@'
                    r'((\[[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}\])|(([a-zA-Z\-0-9]+\.)+[a-zA-Z]{2,}))')


# --- users, by email or id ---------------------------------------------------------------

def user_name(user: Dict[str, Any]) -> str:
    """A user's full name: the one Kylas gives, or first and last name (a team's users have no "name")."""
    return user.get("name") or " ".join(filter(None, (user.get("firstName"), user.get("lastName"))))


def _person(user: Dict[str, Any]) -> Dict[str, Any]:
    return {"id": user.get("id"), "name": user_name(user), "email": user.get("email")}


def email_address(value: Any, key: str) -> str:
    """An email address the UI's email check passes, trimmed, as Kylas compares them (case ignored)."""
    result = str(value or "").strip()
    if not _EMAIL.fullmatch(result) or len(result) > _NAME[1]:
        raise ValueError(f"{key} must be an email address of up to {_NAME[1]} characters; got {value!r}")
    return result.casefold()


def rule(field: str, operator: str, value: Any, kind: str) -> Dict[str, Any]:
    """One jsonRule rule of a Kylas search, as the UI writes them."""
    return {"id": field, "field": field, "type": kind, "input": kind, "operator": operator, "value": value}


def emails_rule(emails: List[str]) -> Dict[str, Any]:
    """Users with any of these emails: one "in" rule, whose comma-joined string sd-iam splits and
    compares case-insensitively ("equal" would compare with LIKE, where _ and % are wildcards)."""
    return rule("email", "in", ",".join(emails), "string")


def _query(rules: List[Dict[str, Any]]) -> Dict[str, Any]:
    """A search body matching every rule; no rules, everything."""
    return {"jsonRule": {"condition": "AND", "valid": True, "rules": rules} if rules else None}


async def user_search(rules: List[Dict[str, Any]], page: int = 0, operation: str = "Search users") -> Dict[str, Any]:
    """One page (50, by first name) of sd-iam's user search: the users, on and off, matching every
    rule. sd-iam ANDs the rules whatever the condition says. Each user comes as GET /v1/users/{id}."""
    data = await call("POST", f"{_USERS}/search?page={page}&size={_PAGE}&sort=firstName,asc", operation,
                      _query(rules))
    return data if isinstance(data, dict) else {}


async def find_users(wanted: Any, key: str) -> List[Dict[str, Any]]:
    """The users given by email or id, as Kylas reads them (repeats dropped).
    An email nobody has is refused; so is anything that is neither."""
    if not isinstance(wanted, (list, tuple)):
        raise ValueError(f"{key} takes a list of emails or user ids; got {wanted!r}")
    ids, emails = [], []
    for value in wanted:
        if isinstance(value, int) and not isinstance(value, bool) or str(value).strip().isdigit():
            ids.append(int(value))
        elif "@" in str(value):
            emails.append(email_address(value, key))
        else:
            raise ValueError(f"{key}: {value!r} is not an email or a user id (user.search finds them by name)")
    unique = list(dict.fromkeys(emails))
    by_email: Dict[str, Dict[str, Any]] = {}
    for start in range(0, len(unique), _PAGE):
        found = await user_search([emails_rule(unique[start:start + _PAGE])], operation="Find users by email")
        by_email.update({str(user.get("email") or "").casefold(): user
                         for user in found.get("content") or [] if isinstance(user, dict)})
    missing = [address for address in unique if address not in by_email]
    if missing:
        raise ValueError(f"{key}: no user has the email {', '.join(missing)}")
    unique_ids = list(dict.fromkeys(ids))
    by_id = await asyncio.gather(*(read(f"{_USERS}/{user_id}", "Read user", f"{key}: no user has the id {user_id}")
                                   for user_id in unique_ids))
    users = [by_email[address] for address in unique] + [
        user if user.get("id") else {"id": user_id} for user_id, user in zip(unique_ids, by_id)]
    return list({user.get("id"): user for user in users}.values())


# --- teams -------------------------------------------------------------------------------

async def list_teams() -> List[Dict[str, Any]]:
    """Every team, on and off."""
    found: List[Dict[str, Any]] = []
    page = 0
    while True:
        data = await call("GET", f"{_TEAMS}?page={page}&size={_PAGE}", "List teams") or {}
        found += [team for team in data.get("content") or [] if isinstance(team, dict)]
        page += 1
        if page >= int(data.get("totalPages") or 0):
            return found


def team_named(teams: List[Dict[str, Any]], wanted: Any, key: str) -> Dict[str, Any]:
    """The one team named wanted (case and spacing ignored), or with id wanted."""
    if isinstance(wanted, bool) or not norm(wanted):
        raise ValueError(f"{key} takes a team's name or id")
    matches = [team for team in teams if norm(team.get("name")) == norm(wanted)] \
        or [team for team in teams if str(team.get("id")) == str(wanted).strip()]
    if not matches:
        names = ", ".join(str(team.get("name")) for team in teams if team.get("active") is not False)
        raise ValueError(f"{key}: no team named {wanted!r}. Teams: {names or 'none'}")
    if len(matches) > 1:
        ids = ", ".join(str(team.get("id")) for team in matches)
        raise ValueError(f"{key}: {len(matches)} teams are named {wanted!r} (ids {ids}): give the id")
    return matches[0]


def _summary(team: Dict[str, Any], members: Optional[List[Dict[str, Any]]] = None) -> Dict[str, Any]:
    summary = {"id": team.get("id"), "name": team.get("name"), "description": team.get("description"),
               "active": team.get("active", True) is not False}
    if members is not None:
        summary["members"] = [_person(user) for user in members]
    return {key: value for key, value in summary.items() if value is not None}


def _members(team: Dict[str, Any]) -> List[Dict[str, Any]]:
    return [user for user in team.get("users") or [] if isinstance(user, dict)]


# --- team.search -------------------------------------------------------------------------

async def search_teams_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    """One page (50, by name) of sd-iam's team search; each team with its member count."""
    only(payload, ("text", "active", "page"), "team.search")
    page = page_number(payload)
    active = flag(payload, "active")
    rules = []
    if payload.get("text") is not None:
        rules.append(rule("name", "contains", text(payload["text"], "text", _NAME), "string"))
    if active is not None:
        rules.append(rule("active", "equal", active, "boolean"))
    data = await call("POST", f"{_TEAMS}/search?page={page}&size={_PAGE}&sort=name,asc", "Search teams",
                      _query(rules))
    data = data if isinstance(data, dict) else {}
    teams = [{**_summary(team), "member_count": team.get("userCount") or 0}
             for team in data.get("content") or [] if isinstance(team, dict)]
    return listing("teams", teams, data, page)


# --- team.create / team.update / team.set_active -------------------------------------------

async def create_team_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    only(payload, ("name", "description", "members"), "team.create")
    name = text(payload.get("name"), "name", _NAME)
    description = clearable(payload["description"], "description", _DESCRIPTION) \
        if payload.get("description") is not None else None

    taken = next((team for team in await list_teams() if norm(team.get("name")) == norm(name)), None)
    if taken:
        raise AlreadyExistsError(
            f"A team named {taken.get('name')!r} already exists (id {taken.get('id')}). "
            "Use it, or change it with team.update.",
            {"id": taken.get("id"), "name": taken.get("name"), "active": taken.get("active", True) is not False},
        )
    members = await find_users(payload["members"], "members") if payload.get("members") is not None else []

    team = await call("POST", _TEAMS, "Create team", {"name": name, "description": description})
    team = team if isinstance(team, dict) else {}
    if members:
        try:
            await call("PUT", f"{_TEAMS}/{team.get('id')}/users", "Add team members",
                       {"ids": [user.get("id") for user in members]})
        except KylasAPIError as error:
            raise partial(error, f"Team {name!r} was created (id {team.get('id')})", "adding its members",
                          "Add them with team.update add_members.") from error
    return _summary(team, members)


async def update_team_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    only(payload, ("team", "new_name", "description", "add_members"), "team.update")
    if all(payload.get(key) is None for key in ("new_name", "description", "add_members")):
        raise ValueError("Nothing to change: give at least one of new_name, description, add_members")
    new_name = text(payload["new_name"], "new_name", _NAME) if payload.get("new_name") is not None else None
    new_description = clearable(payload["description"], "description", _DESCRIPTION) \
        if payload.get("description") is not None else None

    teams = await list_teams()
    team_id = team_named(teams, payload.get("team"), "team").get("id")
    if new_name:
        clash = next((t for t in teams if norm(t.get("name")) == norm(new_name) and t.get("id") != team_id), None)
        if clash:
            raise ValueError(f"Another team is already named {clash.get('name')!r} (id {clash.get('id')})")
    team = await call("GET", f"{_TEAMS}/{team_id}", "Read team")
    team = team if isinstance(team, dict) else {"id": team_id}
    members = _members(team)
    added = []
    if payload.get("add_members") is not None:
        present = {user.get("id") for user in members}
        added = [user for user in await find_users(payload["add_members"], "add_members")
                 if user.get("id") not in present]
        if added and team.get("active") is False:
            raise ValueError(f"Team {team.get('name')!r} is turned off; turn it on with team.set_active "
                             "before adding members")

    body = {**team, "name": new_name or team.get("name")}  # as read: sd-iam takes what it changes, ignores the rest
    if payload.get("description") is not None:
        body["description"] = new_description
    saving = not unchanged(body, team)
    if saving:
        saved = await call("PUT", f"{_TEAMS}/{team_id}", "Update team", body)
        team = {**team, **(saved if isinstance(saved, dict) else body)}
    if added:
        try:
            await call("PUT", f"{_TEAMS}/{team_id}/users", "Add team members",
                       {"ids": [user.get("id") for user in added]})
        except KylasAPIError as error:
            if not saving:
                raise
            raise partial(error, f"Team {team.get('name')!r} was saved (id {team_id})", "adding its members",
                          "Add them with team.update add_members.") from error
    return _summary(team, members + added)


async def set_team_active_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    only(payload, ("team", "active"), "team.set_active")
    active = flag(payload, "active")
    if active is None:
        raise ValueError("active is required: true turns the team on, false turns it off")
    team = team_named(await list_teams(), payload.get("team"), "team")
    if (team.get("active", True) is not False) == active:
        return _summary(team)  # already so: no call
    if not active and team.get("userCount"):
        raise ValueError(f"Team {team.get('name')!r} has {team['userCount']} user(s); Kylas turns off only a team "
                         "with none. Take them out with user.update (their teams) first.")
    saved = await call("POST", f"{_TEAMS}/{team.get('id')}/{'activate' if active else 'deactivate'}",
                       f"Turn team {'on' if active else 'off'}")
    return _summary(saved if isinstance(saved, dict) and saved.get("id") else {**team, "active": active})


# ---------------------------------------------------------------------------
# Hidden tools: their parameters are the team.* input schemas
# ---------------------------------------------------------------------------

@mcp.tool(annotations=READ_HINTS)
async def search_teams(text: Optional[str] = None, active: Optional[bool] = None, page: int = 0) -> str:
    """Find teams by name, on or off. See the team.search usage notes."""
    return json.dumps(await search_teams_logic({"text": text, "active": active, "page": page}))


@mcp.tool(annotations=WRITE_HINTS)
async def create_team(name: str, description: Optional[str] = None, members: Optional[List[str]] = None) -> str:
    """Create a team. See the team.create usage notes."""
    return json.dumps(await create_team_logic({"name": name, "description": description, "members": members}))


@mcp.tool(annotations={**WRITE_HINTS, "destructiveHint": True, "idempotentHint": True})
async def update_team(team: str, new_name: Optional[str] = None, description: Optional[str] = None,
                      add_members: Optional[List[str]] = None) -> str:
    """Rename a team, change its description or add members. See the team.update usage notes."""
    return json.dumps(await update_team_logic(
        {"team": team, "new_name": new_name, "description": description, "add_members": add_members}))


@mcp.tool(annotations={**WRITE_HINTS, "destructiveHint": True, "idempotentHint": True})
async def set_team_active(team: str, active: bool) -> str:
    """Turn a team on or off. See the team.set_active usage notes."""
    return json.dumps(await set_team_active_logic({"team": team, "active": active}))
