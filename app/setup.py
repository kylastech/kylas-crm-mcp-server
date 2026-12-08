"""Read-only reads of a tenant's setup (configuration, not records).

Every *_logic function here returns a compact dict (never formatted text):
execute_request puts it as-is under "data", so a program can read it without
parsing. Kylas errors are left to raise KylasAPIError, which execute_request
turns into its usual {"ok": false, "error": ...} envelope.

The setup_* tools at the bottom are never advertised (_finalize_tool_surface
hides them); they exist so build_payload can reuse their inputSchema for the
matching setup.* registry ids, the same way the _meta lookups work.
"""

import json
from typing import Any, Dict, List, Optional

from app.client import get_client, handle_api_response
from app.entities import (
    _fetch_company_fields,
    _fetch_contact_fields,
    _fetch_deal_fields,
    _fetch_lead_fields,
    _fetch_task_fields,
)
from app.server import mcp


# ---------------------------------------------------------------------------
# setup.fields
# ---------------------------------------------------------------------------

async def _fetch_product_fields() -> List[Dict[str, Any]]:
    """Product field metadata (sd-product GET /v1/products/fields), active only."""
    async with get_client() as client:
        response = await client.get("/v1/products/fields")
        data = await handle_api_response(response, "Fetch product fields")
    if isinstance(data, dict):
        data = data.get("data", data.get("content", []))
    return [f for f in (data or []) if isinstance(f, dict) and f.get("active", True)]


SETUP_FIELD_FETCHERS = {
    "lead": _fetch_lead_fields,
    "deal": _fetch_deal_fields,
    "contact": _fetch_contact_fields,
    "company": _fetch_company_fields,
    "task": _fetch_task_fields,
    "product": _fetch_product_fields,
}

_PICKLIST_TYPES = {"PICK_LIST", "MULTI_PICKLIST"}


def _picklist_values(field: Dict[str, Any]) -> List[Dict[str, Any]]:
    """The option list, wherever this entity's API puts it: leads use
    picklist.values, deals picklist.picklistValues, products pickLists."""
    picklist = field.get("picklist") or {}
    values = picklist.get("values") or picklist.get("picklistValues") or field.get("pickLists") or []
    return [v for v in values if isinstance(v, dict)]


def compact_field(field: Dict[str, Any]) -> Dict[str, Any]:
    """One field as the few facts a planner needs."""
    standard = bool(field.get("standard", False))
    out: Dict[str, Any] = {
        "name": field.get("name", ""),
        "label": field.get("displayName") or field.get("label") or field.get("name"),
        "type": field.get("type", "UNKNOWN"),
        "standard": standard,
        "required": bool(field.get("required", False)),
    }
    if not standard and field.get("id") is not None:
        out["id"] = field["id"]
    if out["type"] in _PICKLIST_TYPES:
        out["options"] = [
            {"id": v.get("id"), "name": v.get("name"), "label": v.get("displayName") or v.get("name")}
            for v in _picklist_values(field)
            if not v.get("disabled", False)
        ]
    return out


async def setup_fields_logic(entity: str) -> Dict[str, Any]:
    key = (entity or "").strip().lower()
    fetch = SETUP_FIELD_FETCHERS.get(key)
    if fetch is None:
        raise ValueError(f"entity must be one of {sorted(SETUP_FIELD_FETCHERS)}, got {entity!r}")
    fields = [compact_field(f) for f in await fetch()]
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
# Hidden tools: input schemas for build_payload (see module docstring)
# ---------------------------------------------------------------------------

@mcp.tool(annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True})
async def setup_fields(entity: str) -> str:
    """
    Compact list of an entity's active fields with picklist options.
    entity: lead, deal, contact, company, task or product.
    """
    return json.dumps(await setup_fields_logic(entity))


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
