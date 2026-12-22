"""Read-only reads of a tenant's setup (configuration, not records).

Every *_logic function here returns a compact dict (never formatted text):
execute_request puts it as-is under "data", so a program can read it without
parsing. Kylas errors are left to raise KylasAPIError, which execute_request
turns into its usual {"ok": false, "error": ...} envelope.

The setup_* tools at the bottom are never advertised (_finalize_tool_surface
hides them); they exist so build_payload can reuse their inputSchema for the
matching setup.* registry ids, the same way the _meta lookups work.
"""

import asyncio
import json
from typing import Any, Dict, List, Optional

from app.client import KylasAPIError, get_client, handle_api_response
from app.config import logger
from app.entities import (
    get_pipeline_details_logic,
    lookup_pipelines_logic,
    lookup_products_logic,
    lookup_teams_logic,
    lookup_users_logic,
)
from app.fields import FieldEntity, entity_fields
from app.server import mcp


# ---------------------------------------------------------------------------
# setup.fields
# ---------------------------------------------------------------------------

_PICKLIST_TYPES = {"PICK_LIST", "MULTI_PICKLIST"}


def _picklist_values(field: Dict[str, Any]) -> List[Dict[str, Any]]:
    """The option list, wherever this entity's API puts it: leads use
    picklist.values; deals, companies, meetings, call logs and quotations
    picklist.picklistValues; products pickLists."""
    picklist = field.get("picklist") or {}
    values = picklist.get("values") or picklist.get("picklistValues") or field.get("pickLists") or []
    return [v for v in values if isinstance(v, dict)]


def compact_field(field: Dict[str, Any], with_active: bool = False) -> Dict[str, Any]:
    """One field as the few facts a planner needs; with_active adds whether it is on."""
    standard = bool(field.get("standard", False))
    out: Dict[str, Any] = {
        "name": field.get("name", ""),
        "label": field.get("displayName") or field.get("label") or field.get("name"),
        "type": field.get("type", "UNKNOWN"),
        "standard": standard,
        "required": bool(field.get("required", False)),
    }
    if with_active:
        out["active"] = bool(field.get("active", True))
    if not standard and field.get("id") is not None:
        out["id"] = field["id"]
    if out["type"] in _PICKLIST_TYPES:
        out["options"] = [
            {"id": v.get("id"), "name": v.get("name"), "label": v.get("displayName") or v.get("name")}
            for v in _picklist_values(field)
            if not v.get("disabled", False)
        ]
    return out


async def setup_fields_logic(entity: Any, include_inactive: Any = False) -> Dict[str, Any]:
    if not isinstance(include_inactive, bool):
        raise ValueError(f"include_inactive must be true or false, got {include_inactive!r}")
    key, listed = await entity_fields(entity)
    fields = [compact_field(f, include_inactive) for f in listed if include_inactive or f.get("active", True)]
    return {
        "entity": key,
        "count": len(fields),
        "customCount": sum(1 for f in fields if not f["standard"]),
        "fields": fields,
    }


# ---------------------------------------------------------------------------
# Paging helper for Kylas list endpoints
# ---------------------------------------------------------------------------

_LOOKUP_PAGE_SIZE = 50       # the most a Kylas list returns per page
_LOOKUP_MAX_ITEMS = 200      # stop paging here; "truncated" tells the caller


async def _page_all(path: str, label: str, params: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """Every raw item of a paged Kylas list (Spring Page or plain array), as
    {"total", "truncated", "items"}, paging up to _LOOKUP_MAX_ITEMS."""
    items: List[Dict[str, Any]] = []
    total = 0
    page = 0
    async with get_client() as client:
        while True:
            response = await client.get(path, params={
                **(params or {}), "page": page, "size": _LOOKUP_PAGE_SIZE})
            data = await handle_api_response(response, label)
            if isinstance(data, list):
                chunk, total, pages = data, len(data), 1
            else:
                data = data or {}
                chunk = data.get("content", data.get("data", [])) or []
                total = data.get("totalElements", data.get("total", len(items) + len(chunk)))
                pages = data.get("totalPages", 1)
            items.extend(i for i in chunk if isinstance(i, dict))
            if page >= pages - 1 or len(chunk) < _LOOKUP_PAGE_SIZE or len(items) >= _LOOKUP_MAX_ITEMS:
                break
            page += 1
    items = items[:_LOOKUP_MAX_ITEMS]
    return {"total": total, "truncated": total > len(items), "items": items}


# ---------------------------------------------------------------------------
# setup.usage
# ---------------------------------------------------------------------------

async def setup_usage_logic() -> Dict[str, Any]:
    """Plan usage (IAM GET /v1/tenants/usage): every {used, total} limit the plan
    reports, with what is left, plus custom fields used per entity."""
    async with get_client() as client:
        response = await client.get("/v1/tenants/usage")
        data = await handle_api_response(response, "Fetch plan usage") or {}
    limits: Dict[str, Dict[str, Any]] = {}
    for key, value in data.items():
        if isinstance(value, dict) and "used" in value and "total" in value:
            used, total = value.get("used"), value.get("total")
            remaining = max(total - used, 0) if isinstance(used, (int, float)) and isinstance(total, (int, float)) else None
            limits[key] = {"used": used, "total": total, "remaining": remaining}
    custom_fields_by_entity = {
        str(c.get("entity")).lower(): c.get("count")
        for c in data.get("customFieldCounts") or [] if isinstance(c, dict) and c.get("entity")
    }
    plan = data.get("plan") if isinstance(data.get("plan"), dict) else {}
    return {
        "planName": data.get("planName") or plan.get("name"),
        "limits": limits,
        "customFieldsByEntity": custom_fields_by_entity,
    }


# ---------------------------------------------------------------------------
# setup.profiles, setup.profile_details
# ---------------------------------------------------------------------------

async def setup_profiles_logic() -> Dict[str, Any]:
    found = await _page_all("/v1/profiles", "Profile list")
    profiles = [{"id": p.get("id"), "name": p.get("name"), "systemDefault": bool(p.get("systemDefault", False)),
                 "activeUsers": p.get("activeUsers")} for p in found["items"]]
    return {"count": len(profiles), "total": found["total"], "truncated": found["truncated"], "profiles": profiles}


async def setup_profile_details_logic(profile_id: Any) -> Dict[str, Any]:
    """One profile's permission set (IAM GET /v1/profiles/{id}/permissions); each
    permission lists only the actions it allows."""
    profile_id = int(profile_id)
    async with get_client() as client:
        response = await client.get(f"/v1/profiles/{profile_id}/permissions")
        data = await handle_api_response(response, "Fetch profile permissions") or {}
    permissions = []
    for p in data.get("permission") or []:
        if not isinstance(p, dict):
            continue
        actions = p.get("actions") or p.get("action") or {}
        permissions.append({
            "name": p.get("name"),
            "label": p.get("displayName") or p.get("name"),
            "actions": [a for a, allowed in actions.items() if allowed is True],
        })
    return {
        "id": data.get("id", profile_id),
        "name": data.get("name"),
        "systemCreated": bool(data.get("systemCreated", data.get("isSystemCreated", False))),
        "permissions": permissions,
    }


# ---------------------------------------------------------------------------
# setup.reports
# ---------------------------------------------------------------------------

async def setup_reports_logic() -> Dict[str, Any]:
    """Every report (sd-report GET /v1/reports/search); systemDefault marks the
    reports Kylas creates for a new tenant."""
    found = await _page_all("/v1/reports/search", "Report list")
    reports = [{
        "id": r.get("id"),
        "name": r.get("name"),
        "entity": str(r.get("reportType") or "").lower() or None,
        "category": r.get("category"),
        "chartType": r.get("chartType"),
        "systemDefault": bool(r.get("systemDefault", False)),
    } for r in found["items"]]
    return {"count": len(reports), "total": found["total"], "truncated": found["truncated"], "reports": reports}


# ---------------------------------------------------------------------------
# setup.marketplace_apps, setup.installed_apps
# ---------------------------------------------------------------------------

async def setup_marketplace_apps_logic(query: str) -> Dict[str, Any]:
    """Marketplace apps whose name contains `query` (GET
    /v1/marketplace/public/apps/lookup). App ids differ per environment, so
    look an app up by name rather than keeping its id."""
    q = str(query or "").strip()
    if not q:
        raise ValueError("query is required: part of the app's name, e.g. \"WhatsApp\"")
    async with get_client() as client:
        response = await client.get("/v1/marketplace/public/apps/lookup", params={"q": f"name:{q}"})
        data = await handle_api_response(response, "Marketplace app lookup") or []
    if isinstance(data, dict):
        data = data.get("content", data.get("data", []))
    apps = [{"id": a.get("id"), "name": a.get("name")} for a in data if isinstance(a, dict)]
    return {"query": q, "count": len(apps), "apps": apps}


async def setup_installed_apps_logic() -> Dict[str, Any]:
    """Apps the current user has installed (GET /v1/marketplace/installed-apps)."""
    found = await _page_all("/v1/marketplace/installed-apps", "Installed app list")
    apps = [{"appId": a.get("appId"), "name": a.get("name"), "enabled": bool(a.get("enabled", False))}
            for a in found["items"]]
    return {"count": len(apps), "total": found["total"], "truncated": found["truncated"], "apps": apps}


# ---------------------------------------------------------------------------
# setup.snapshot
# ---------------------------------------------------------------------------

async def _products_text() -> str:
    return await lookup_products_logic("name:")


async def _teams_text() -> str:
    return await lookup_teams_logic()


async def _users_text() -> str:
    return await lookup_users_logic("name:", fetch_all_pages=True)


async def _pipelines_text(entity: str) -> str:
    return await lookup_pipelines_logic(entity_type=entity.strip().upper())


async def _pipeline_details_text(pipeline_id: str) -> str:
    return await get_pipeline_details_logic(pipeline_id)


# Sections without an argument, and those written "<name>:<argument>".
# products, teams, users, pipelines and pipeline_details reuse the existing
# product/team/user/pipeline lookups, so their section holds that lookup's
# text rather than a JSON object.
_SNAPSHOT_SECTIONS = {
    "usage": setup_usage_logic,
    "products": _products_text,
    "teams": _teams_text,
    "users": _users_text,
    "profiles": setup_profiles_logic,
    "reports": setup_reports_logic,
    "installed_apps": setup_installed_apps_logic,
}
_SNAPSHOT_SECTIONS_WITH_ARG = {
    "fields": setup_fields_logic,
    "pipelines": _pipelines_text,
    "pipeline_details": _pipeline_details_text,
    "profile_details": setup_profile_details_logic,
}


def _snapshot_call(section: str):
    """The coroutine that reads one section; ValueError for a name it doesn't know."""
    name, _, arg = section.partition(":")
    name, arg = name.strip().lower(), arg.strip()
    if name in _SNAPSHOT_SECTIONS and not arg:
        return _SNAPSHOT_SECTIONS[name]()
    if name in _SNAPSHOT_SECTIONS_WITH_ARG and arg:
        return _SNAPSHOT_SECTIONS_WITH_ARG[name](arg)
    known = sorted(_SNAPSHOT_SECTIONS) + [f"{n}:<arg>" for n in sorted(_SNAPSHOT_SECTIONS_WITH_ARG)]
    raise ValueError(f"unknown section {section!r}; known: {known}")


def _section_error(exc: BaseException) -> Dict[str, Any]:
    if isinstance(exc, KylasAPIError):
        return {"error": {"code": str(exc.status_code or "KYLAS_ERROR"), "message": exc.message}}
    if isinstance(exc, (ValueError, KeyError, TypeError)):
        return {"error": {"code": "BAD_SECTION", "message": f"{type(exc).__name__}: {exc}"}}
    return {"error": {"code": "INTERNAL_ERROR", "message": str(exc)}}


# At most this many sections read Kylas at once. Calls made with a user's token
# share the gateway's per-tenant rate limit with that user's own browser, so a
# snapshot must not fire every section (and each one's own paging) together.
_SNAPSHOT_CONCURRENCY = 4
# How long to wait before retrying a section the gateway refused with 429. The
# gateway asks for 1 second (X-Rate-Limit-Retry-After: 1).
_RATE_LIMIT_WAIT_SECONDS = 1.0


async def _read_once_retrying_429(section: str) -> Dict[str, Any]:
    """Read a section; if Kylas answers 429, wait and try exactly once more."""
    try:
        return await _snapshot_call(section)
    except KylasAPIError as exc:
        if exc.status_code != 429:
            raise
    await asyncio.sleep(_RATE_LIMIT_WAIT_SECONDS)
    try:
        return await _snapshot_call(section)
    except KylasAPIError as exc:
        if exc.status_code == 429:
            raise KylasAPIError("Rate limited by Kylas; try this section again later.", 429, exc.response_body)
        raise


async def _read_section(section: str, limit: asyncio.Semaphore) -> Dict[str, Any]:
    async with limit:
        try:
            return await _read_once_retrying_429(section)
        except Exception as exc:  # noqa: BLE001 - one section's failure must not fail the others
            if not isinstance(exc, (KylasAPIError, ValueError, KeyError, TypeError)):
                logger.exception("setup.snapshot section %s", section)
            return _section_error(exc)


async def setup_snapshot_logic(sections: Any) -> Dict[str, Any]:
    """Several setup reads in one call, run in parallel (at most
    _SNAPSHOT_CONCURRENCY at a time; a 429 is retried once). Keyed by section
    as given; a section that fails holds {"error": {"code", "message"}} and
    the others are unaffected."""
    if not isinstance(sections, list) or not sections or not all(isinstance(s, str) for s in sections):
        raise ValueError('sections must be a non-empty list of names, e.g. ["usage", "fields:lead"]')
    wanted = list(dict.fromkeys(s.strip() for s in sections if s.strip()))
    limit = asyncio.Semaphore(_SNAPSHOT_CONCURRENCY)
    results = await asyncio.gather(*(_read_section(s, limit) for s in wanted))
    return dict(zip(wanted, results))


# ---------------------------------------------------------------------------
# Hidden tools: input schemas for build_payload (see module docstring)
# ---------------------------------------------------------------------------

@mcp.tool(annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True})
async def setup_fields(entity: FieldEntity, include_inactive: bool = False) -> str:
    """
    Compact list of an entity's fields with picklist options: active ones, or
    all of them with include_inactive.
    """
    return json.dumps(await setup_fields_logic(entity, include_inactive))


@mcp.tool(annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True})
async def setup_usage() -> str:
    """Plan usage: used, total and remaining per limit, and custom fields per entity."""
    return json.dumps(await setup_usage_logic())


@mcp.tool(annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True})
async def setup_profiles() -> str:
    """Every profile's id, name, systemDefault flag and active user count."""
    return json.dumps(await setup_profiles_logic())


@mcp.tool(annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True})
async def setup_profile_details(profile_id: int) -> str:
    """
    One profile's permissions, each with the actions it allows.
    profile_id: the profile's id (from setup.profiles).
    """
    return json.dumps(await setup_profile_details_logic(profile_id))


@mcp.tool(annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True})
async def setup_reports() -> str:
    """Every report's id, name, entity, category, chart type and systemDefault flag."""
    return json.dumps(await setup_reports_logic())


@mcp.tool(annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True})
async def setup_marketplace_apps(query: str) -> str:
    """
    Marketplace apps whose name contains the query, with their ids.
    query: part of the app's name, e.g. "WhatsApp".
    """
    return json.dumps(await setup_marketplace_apps_logic(query))


@mcp.tool(annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True})
async def setup_installed_apps() -> str:
    """Apps the current user has installed, with whether each is enabled."""
    return json.dumps(await setup_installed_apps_logic())


@mcp.tool(annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True})
async def setup_snapshot(sections: List[str]) -> str:
    """
    Several setup reads in one call; each section fails on its own.
    sections: e.g. ["usage", "fields:lead", "pipelines:deal", "teams",
      "profile_details:2"]. Without an argument: usage, products, teams,
      users, profiles, reports, installed_apps. With one: fields:<entity>,
      pipelines:<lead|deal>, pipeline_details:<pipeline id>,
      profile_details:<profile id>.
    """
    return json.dumps(await setup_snapshot_logic(sections))
