"""Per-entity logic and tools: lead, contact, task, deal, company, meeting, call log, quotation, notes, lookups."""

import asyncio
import html as html_lib
import json
import re
from typing import Annotated, Any, Dict, List, Literal, Optional, Tuple, Union

from pydantic import BaseModel, Field

from app.config import DEFAULT_TIMEZONE, logger
from app.server import mcp
from app.client import KylasAPIError, _reset_api_call_count, get_client, handle_api_response
from app.references import resolve_references
from app.helpers import (
    compact_text,
    OPERATOR_MAPPING,
    OPERATOR_SYMBOL_MAP,
    PICKLIST_FIELDS_USE_INTERNAL_NAME,
    _build_search_json_rule,
    _convert_date_value_to_utc,
    _epoch_to_iso_utc,
    _fetch_entity_labels,
    _format_field,
    _get_filterable_fields_map,
    _is_stage_lock_error,
    _normalize_field_values,
    _rule_type_for_value,
    _threshold_iso_days_ago,
    parse_datetime_to_utc_iso,
)

# ---------------------------------------------------------------------------
# Tool 1: Get Lead Field Instructions (call FIRST)
# ---------------------------------------------------------------------------

async def _fetch_lead_fields() -> List[Dict[str, Any]]:
    """Fetch lead field metadata from Kylas API. Returns list of field dicts."""
    async with get_client() as client:
        response = await client.get(
            "/v1/entities/lead/fields",
            params={"entityType": "lead", "custom-only": "false", "page": 0, "size": 100}
        )
        data = await handle_api_response(response, "Fetch lead fields")
        if isinstance(data, list):
            fields = data
        elif isinstance(data, dict):
            fields = data.get("data", data.get("content", []))
        else:
            fields = []
        return [f for f in fields if f.get("active", True)]


async def _get_custom_field_id_to_name() -> Dict[str, str]:
    """Return mapping of custom field ID (string) -> internal name (e.g. cfLeadCheck)."""
    fields = await _fetch_lead_fields()
    custom = [f for f in fields if not f.get("standard", False)]
    return {str(f["id"]): (f.get("name") or str(f["id"])) for f in custom if f.get("id") is not None}



async def get_lead_field_instructions_logic(
    fields_meta: Optional[List[Dict[str, Any]]] = None,
    requested_picklists: Optional[set] = None,
) -> str:
    fields = fields_meta if fields_meta is not None else await _fetch_lead_fields()
    standard = [f for f in fields if f.get("standard", False)]
    custom = [f for f in fields if not f.get("standard", False)]
    large_fields = {n.lower() for n in _BUCKET_PICKLIST_RULES.get("lead", {}).get("large", set())}
    internal_name_fields = _BUCKET_PICKLIST_RULES.get("lead", {}).get("internal_name", set())
    lines = [
        "=" * 60,
        "KYLAS CRM - LEAD FIELDS CHEAT SHEET",
        "=" * 60,
        "",
        "## STANDARD FIELDS",
        "-" * 40,
    ]
    for f in standard:
        lines.extend(_format_field(f, include_filterable=True, large_fields=large_fields, requested_picklists=requested_picklists, internal_name_fields=internal_name_fields))
    if custom:
        lines.extend(["", "## CUSTOM FIELDS", "-" * 40])
        for f in custom:
            lines.extend(_format_field(f, include_filterable=True, large_fields=large_fields, requested_picklists=requested_picklists, internal_name_fields=internal_name_fields))
    lines.extend(["", "=" * 60, "END OF CHEAT SHEET", "=" * 60])
    return "\n".join(lines)


@mcp.tool(annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True})
async def get_entity_labels() -> str:
    """
    This tenant's custom entity names mapped to the standard types (e.g.
    "animals" for contacts). CALL ONCE per session, before any other tool, then
    map any custom name the user uses to its standard type in every tool call.
    """
    labels = await _fetch_entity_labels()
    if not labels:
        return "No custom entity labels configured for this tenant. Standard names apply: lead, contact, deal, task, company, meeting, call_log."
    lines = ["# Entity Label Mapping — Custom Names for This Tenant\n"]
    lines.append("When the user says one of the custom names below, use the corresponding STANDARD TYPE in all tool calls.\n")
    for entity_type in sorted(labels.keys()):
        label_data = labels[entity_type]
        display_name = label_data.get("displayName", entity_type)
        display_plural = label_data.get("displayNamePlural", entity_type)
        std_type = entity_type.lower()
        lines.append(f'- User says "{display_name}" or "{display_plural}" → use standard type: "{std_type}"')
    lines.append('\n**Example:** User says "get animals" → map "animals" to "contact" → use "contact.search" (list_tool -> build_payload -> execute_request)')
    lines.append('**Example:** User says "show cars" → map "cars" to "deal" → use "deal.search" (list_tool -> build_payload -> execute_request)')
    return "\n".join(lines)


@mcp.resource(
    "kylas://entity-labels",
    name="Entity Label Mapping",
    description=(
        "Tenant-specific entity name mapping. Read this to resolve custom entity names to standard CRM types. "
        "Example: 'animals' may map to 'contact', 'cars' may map to 'deal'. "
        "Always read this resource when the user refers to an entity by an unfamiliar name."
    ),
    mime_type="text/plain",
)
async def entity_labels_resource() -> str:
    """Serve current entity label mapping as a readable resource."""
    labels = await _fetch_entity_labels()
    if not labels:
        return "No custom entity labels. Standard names apply: lead, contact, deal, task, company, meeting, call_log."
    lines = ["# Entity Label Mapping — Tenant-Specific Custom Names", ""]
    lines.append("When the user says a custom name, use the STANDARD TYPE (right of →) in all tool calls.")
    lines.append("")
    for entity_type in sorted(labels.keys()):
        label_data = labels[entity_type]
        display_name = label_data.get("displayName", entity_type)
        display_plural = label_data.get("displayNamePlural", entity_type)
        std_type = entity_type.lower()
        lines.append(f'- "{display_name}" / "{display_plural}" → "{std_type}"')
    lines.extend([
        "",
        "Examples:",
        '  User says "get animals" → standard type is "contact" → use "contact.search" (list_tool -> build_payload -> execute_request)',
        '  User says "show cars"   → standard type is "deal"    → use "deal.search" (list_tool -> build_payload -> execute_request)',
    ])
    return "\n".join(lines)


@mcp.tool()
async def get_lead_field_instructions() -> str:
    """
    Get all lead fields for the current tenant. CALL THIS FIRST before creating a lead.
    Returns a cheat sheet with API names (standard fields), Field IDs (custom fields), and Picklist Option IDs.
    Use this to build field_values for create_lead based on what the user wants—do not use static fields.
    """
    try:
        _reset_api_call_count()
        logger.info("Fetching lead field instructions")
        result = await get_lead_field_instructions_logic()
        return result
    except KylasAPIError as e:
        return f"Error: {e.message}"
    except Exception as e:
        logger.exception("get_lead_field_instructions")
        return f"Unexpected error: {str(e)}"


# ---------------------------------------------------------------------------
# Tool 1b: Get current user (timezone, recordActions, etc.) – for date/datetime handling
# ---------------------------------------------------------------------------

def _today_in(tz: str) -> str:
    """Today's date where the user is, e.g. "Tuesday, 3 Nov 2026"; UTC when the
    timezone is unknown."""
    from datetime import datetime
    from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
    try:
        now = datetime.now(ZoneInfo(tz))
    except (ZoneInfoNotFoundError, ValueError):
        now = datetime.now(ZoneInfo("UTC"))
    return f"{now:%A}, {now.day} {now:%b %Y}"


async def _fetch_current_user() -> Dict[str, Any]:
    """Fetch current user from GET /users/me. Returns full user object (timezone, name, etc.)."""
    async with get_client() as client:
        response = await client.get("/v1/users/me")
        return await handle_api_response(response, "Fetch current user")


@mcp.tool(annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True})
async def get_current_user() -> str:
    """
    The current user's profile (GET /users/me): id, name, IANA timezone and
    today's date. MANDATORY: call ONCE per session, before any other tool,
    alongside get_entity_labels(); reuse the result, call again only if it is
    no longer visible.
    - Showing a date: every timestamp is UTC — convert to this timezone and name
      it ("11 Sep 2026, 1:30 AM (Asia/Kolkata)"); never a raw UTC value or epoch.
    - Filters (*.search, *.search_idle): pass this timezone as timeZone and keep
      the user's date as-is — do NOT convert filter values to UTC; the server does.
    - Create/update: turn a datetime in the user's words into UTC with
      datetime.parse_to_utc {local_datetime, timezone} (via execute_request),
      and put the returned UTC ISO string in the payload.
    - "me" as owner/createdBy ("assign to me"): use this id directly — don't
      look yourself up with user.lookup.
    """
    try:
        _reset_api_call_count()
        logger.info("Fetching current user (users/me)")
        user = await _fetch_current_user()
        user_id = user.get("id")
        tz = user.get("timezone") or "UTC"
        name = user.get("name") or f"{user.get('firstName', '')} {user.get('lastName', '')}".strip() or "—"
        lines = [
            "=" * 50,
            "CURRENT USER (GET /users/me)",
            "=" * 50,
            f"ID: {user_id}",
            f"Name: {name}",
            f"Timezone: {tz}",
            # Day precision on purpose: "last 50 days" needs today, and a value
            # that changes only once a day keeps a client's cached prompt intact.
            f"Today: {_today_in(tz)} ({tz})",
            "",
            "",
            "Use this timezone and date for:",
            "  - Relative dates (\"last 50 days\", \"this month\"): count from Today above.",
            "  - Date/datetime filters in *.search: pass timeZone in each date filter; do not convert filter values to UTC.",
            "  - Datetime fields in *.create/*.update: convert the user's local datetime with datetime.parse_to_utc, then send the UTC ISO value.",
            f"Use this ID ({user_id}) directly for ownerId/createdBy when the action refers to the current user — no need for a separate user.lookup call.",
        ]
        return compact_text("\n".join(lines))
    except KylasAPIError as e:
        return f"Error: {e.message}"
    except Exception as e:
        logger.exception("get_current_user")
        return f"Unexpected error: {str(e)}"


# ---------------------------------------------------------------------------
# Tool 2: Lookup Users (for createdBy, updatedBy, ownerId, importedBy, convertedBy filters)
# ---------------------------------------------------------------------------

async def lookup_users_logic(
    query: str, page: int = 0, size: int = 50, fetch_all_pages: bool = False
) -> str:
    """
    Call GET /users/lookup?q=<query> and return a formatted list of users (id, name).
    Use this when the user asks for leads by "created by X", "owner is Y", etc., to resolve X/Y to a user ID.
    If fetch_all_pages is True, request all pages and return all users in one response (cap at 500).
    """
    if not query or not str(query).strip():
        return "Error: query cannot be empty. Provide a name or search term (e.g. 'last' or 'firstName:last'), or use query 'name:' with return_all=True to list all users."
    q = str(query).strip()
    page_size = min(size, 50)
    content: List[Dict[str, Any]] = []
    total = 0
    total_pages = 1
    current_page = page
    max_users = 500 if fetch_all_pages else page_size

    async with get_client() as client:
        while True:
            response = await client.get(
                "/v1/users/lookup",
                params={"q": q, "page": current_page, "size": page_size},
            )
            data = await handle_api_response(response, "User lookup")
            chunk = data.get("content", data.get("data", []))
            total = data.get("totalElements", data.get("total", len(chunk) + len(content)))
            total_pages = data.get("totalPages", 1)
            content.extend(chunk)
            if not fetch_all_pages or current_page >= total_pages - 1 or len(content) >= max_users or len(chunk) < page_size:
                break
            current_page += 1

    if not content:
        return f"No users found matching '{q}'."
    if fetch_all_pages:
        header = f"Found {len(content)} user(s)" + (f" matching '{q}'" if q != "name:" else "") + f" (total {total}, all returned in one list)"
    else:
        header = f"Found {len(content)} user(s) matching '{q}' (total {total}, page {page + 1} of {total_pages})"
    lines = [header, "-" * 50]
    for u in content:
        uid = u.get("id", "?")
        name = u.get("name", "—")
        lines.append(f"  • ID: {uid}  |  Name: {name}")
    lines.append("-" * 50)
    if len(content) > 1 and not fetch_all_pages:
        lines.append("More than one user matched. Ask the user which one they mean, then use that ID in search_leads (e.g. filter createdBy / ownerId equal to that ID).")
    elif len(content) == 1:
        lines.append(f"Use user ID {content[0].get('id')} in search_leads when filtering by created by / owner / etc.")
    return "\n".join(lines)


@mcp.tool()
async def lookup_users(
    query: str = "name:",
    page: int = 0,
    size: int = 50,
    return_all: bool = False,
) -> str:
    """
    Look up users by name, or list all users in the system.
    - Use return_all=True (with query "name:" or empty) to fetch all users in one response (all pages combined).
    - For name search: query in field:value form (e.g. "firstName:last", "name:Last"). If one user is found, use that ID in search_leads; if multiple, ask which one.
    query: Search string (e.g. "firstName:last", "name:Last"). Use "name:" or leave default to list all when return_all=True.
    page: 0-based page (default 0). Ignored when return_all=True.
    size: Page size, max 50 (default 50). Used per page when return_all=True.
    return_all: If True, fetch all pages and return every user in one response (cap 500).
    """
    try:
        _reset_api_call_count()
        q = (query or "name:").strip() or "name:"
        logger.info("User lookup: q=%s return_all=%s", q, return_all)
        return await lookup_users_logic(q, page, size, fetch_all_pages=return_all)
    except KylasAPIError as e:
        return f"Error: {e.message}"
    except Exception as e:
        logger.exception("lookup_users")
        return f"Unexpected error: {str(e)}"


# ---------------------------------------------------------------------------
# Tool 3b: Lookup Products (for products filter on leads)
# ---------------------------------------------------------------------------

async def lookup_products_logic(query: str, page: int = 0, size: int = 50) -> str:
    """
    Call GET /products/lookup?q=<query> and return a formatted list of products (id, name).
    Use this when the user asks for leads by product name (e.g. "leads with product X") to resolve X to a product ID.
    """
    if not query or not str(query).strip():
        return "Error: query cannot be empty. Provide a product name or search term (e.g. 'name:Widget' or 'Widget')."
    q = str(query).strip()
    # If user passed plain text, treat as product name for API (name:value form)
    if ":" not in q:
        q = f"name:{q}"
    async with get_client() as client:
        response = await client.get(
            "/v1/products/lookup",
            params={"q": q, "page": page, "size": min(size, 50)},
        )
        data = await handle_api_response(response, "Product lookup")
    content = data.get("content", data.get("data", []))
    total = data.get("totalElements", data.get("total", len(content)))
    total_pages = data.get("totalPages", 1)
    if not content:
        return f"No products found matching '{q}'."
    lines = [f"Found {len(content)} product(s) matching '{q}' (total {total}, page {page + 1} of {total_pages})", "-" * 50]
    for p in content:
        pid = p.get("id", "?")
        name = p.get("name", p.get("displayName", "—"))
        lines.append(f"  • ID: {pid}  |  Name: {name}")
    lines.append("-" * 50)
    if total > 1:
        lines.append("More than one product matched. Ask the user which one they mean, then use that ID in search_entity (e.g. filter products equal to that ID).")
    else:
        lines.append(f"Use product ID {content[0].get('id')} in search_entity when filtering by product (e.g. {{\"field\": \"products\", \"operator\": \"equal\", \"value\": <id>}}). Works for both leads and deals.")
    return "\n".join(lines)


@mcp.tool()
async def lookup_products(query: str, page: int = 0, size: int = 50) -> str:
    """
    Look up products by name. Use this BEFORE filtering leads or deals by product when the user gives a product name.
    - If one product is found, use that product's ID in search_entity for leads or deals (e.g. {"field": "products", "operator": "equal", "value": <id>}).
    - If multiple products are found, ask the user which product they mean (list the options), then use the chosen product's ID.
    query: Search string. Use "name:<product_name>" (e.g. "name:Widget") or just the product name (e.g. "Widget"); the server will send name:value to the API.
    page: 0-based page (default 0).
    size: Max 50 (default 50).
    """
    try:
        _reset_api_call_count()
        logger.info("Product lookup: q=%s", query)
        return await lookup_products_logic(query, page, size)
    except KylasAPIError as e:
        return f"Error: {e.message}"
    except Exception as e:
        logger.exception("lookup_products")
        return f"Unexpected error: {str(e)}"


# ---------------------------------------------------------------------------
# Tool 3b-2: Name lookups used by report filters (teams, campaigns, campaign
# activities). Same lookup URLs the Kylas
# web app's report builder calls; output format matches lookup_products.
# ---------------------------------------------------------------------------

async def _name_lookup_logic(path: str, label: str, query: str = "", page: int = 0, size: int = 50) -> str:
    """GET <path>?q=name:<query> and list each match as "ID | Name". An empty query lists everything."""
    q = str(query or "").strip()
    if ":" not in q:
        q = f"name:{q}"
    async with get_client() as client:
        response = await client.get(path, params={"q": q, "page": page, "size": min(size, 50)})
        data = await handle_api_response(response, f"{label} lookup")
    content = data if isinstance(data, list) else (data or {}).get("content", (data or {}).get("data", []))
    total = len(content) if isinstance(data, list) else data.get("totalElements", data.get("total", len(content)))
    total_pages = 1 if isinstance(data, list) else data.get("totalPages", 1)
    if not content:
        return f"No {label.lower()}s found matching '{q}'."
    lines = [f"Found {len(content)} {label.lower()}(s) matching '{q}' (total {total}, page {page + 1} of {total_pages})", "-" * 50]
    for item in content:
        lines.append(f"  • ID: {item.get('id', '?')}  |  Name: {item.get('name', item.get('displayName', '—'))}")
    lines.append("-" * 50)
    if len(content) > 1:
        lines.append(f"More than one {label.lower()} matched. Ask the user which one they mean if it isn't obvious; never guess an ID.")
    return "\n".join(lines)


async def lookup_teams_logic(query: str = "", page: int = 0, size: int = 50) -> str:
    """GET /v1/teams/lookup?q=name:<query> — team ids for team ("…Fields") report filters."""
    return await _name_lookup_logic("/v1/teams/lookup", "Team", query, page, size)


async def lookup_campaigns_logic(query: str = "", page: int = 0, size: int = 50) -> str:
    """GET /v1/campaigns/lookup?q=name:<query> — campaign ids for the campaignActivities report filter."""
    return await _name_lookup_logic("/v1/campaigns/lookup", "Campaign", query, page, size)


async def get_campaign_activities_logic(campaign_id: int) -> str:
    """GET /v1/campaigns/{id} -> activities[] — activity ids for the `activities` report filter
    (same call the web app's report builder makes once a campaign is chosen)."""
    async with get_client() as client:
        response = await client.get(f"/v1/campaigns/{int(campaign_id)}")
        data = await handle_api_response(response, "Fetch campaign details")
    activities = (data or {}).get("activities") or []
    name = (data or {}).get("name", "—")
    if not activities:
        return f"Campaign {campaign_id} ({name}) has no activities."
    lines = [f"Campaign {campaign_id} ({name}) — {len(activities)} activity(ies)", "-" * 50]
    for a in activities:
        lines.append(f"  • ID: {a.get('id', '?')}  |  Name: {a.get('name', '—')}")
    lines.append("-" * 50)
    return "\n".join(lines)




async def _run_lookup(name: str, coro) -> str:
    try:
        _reset_api_call_count()
        return await coro
    except KylasAPIError as e:
        return f"Error: {e.message}"
    except Exception as e:
        logger.exception(name)
        return f"Unexpected error: {str(e)}"


@mcp.tool()
async def lookup_teams(query: str = "", page: int = 0, size: int = 50) -> str:
    """
    Look up teams by name (for team "…Fields" report filters such as ownerFields).
    query: team name or part of it; leave empty to list all teams.
    page: 0-based page (default 0). size: max 50 (default 50).
    """
    return await _run_lookup("lookup_teams", lookup_teams_logic(query, page, size))


@mcp.tool()
async def lookup_campaigns(query: str = "", page: int = 0, size: int = 50) -> str:
    """
    Look up campaigns by name (for the campaignActivities report filter).
    query: campaign name or part of it; leave empty to list all campaigns.
    page: 0-based page (default 0). size: max 50 (default 50).
    """
    return await _run_lookup("lookup_campaigns", lookup_campaigns_logic(query, page, size))


@mcp.tool()
async def get_campaign_activities(campaign_id: int) -> str:
    """
    List the activities of one campaign (for the `activities` report filter).
    campaign_id: the campaign's ID — resolve it with campaign.lookup first.
    """
    return await _run_lookup("get_campaign_activities", get_campaign_activities_logic(campaign_id))




_GOAL_ENTITY_TYPES = ("LEAD", "DEAL", "MEETING", "CALL")


async def lookup_goals_logic(entity_type: str = "") -> str:
    """GET /v1/reports/goals[?entityType=] — active goals the user can read, as "ID | Name" rows."""
    params = {}
    if entity_type:
        et = str(entity_type).strip().upper()
        if et not in _GOAL_ENTITY_TYPES:
            return f"Error: goals exist only for {', '.join(_GOAL_ENTITY_TYPES)} — got '{entity_type}'."
        params["entityType"] = et
    async with get_client() as client:
        response = await client.get("/v1/reports/goals", params=params)
        data = await handle_api_response(response, "Goal lookup")
    goals = data if isinstance(data, list) else (data or {}).get("content", [])
    if not goals:
        return "No active goals found" + (f" for {params['entityType']}." if params else ".")
    lines = [f"Found {len(goals)} goal(s)" + (f" for {params['entityType']}" if params else ""), "-" * 50]
    for g in goals:
        lines.append(f"  • ID: {g.get('id', '?')}  |  Name: {g.get('name', '—')}")
    lines.append("-" * 50)
    lines.append("Call goal.details with the chosen ID to see its entity, metric, owners and frequency.")
    return "\n".join(lines)


async def get_goal_details_raw(goal_id: int) -> Dict[str, Any]:
    """GET /v1/reports/goals/{id} — the full goal (entityType, dimension, metric, frequency, dateRange, filters, ...)."""
    async with get_client() as client:
        response = await client.get(f"/v1/reports/goals/{int(goal_id)}")
        return await handle_api_response(response, "Fetch goal details")


async def get_goal_details_logic(goal_id: int) -> str:
    g = await get_goal_details_raw(goal_id)
    dim, metric, freq = g.get("dimension") or {}, g.get("metric") or {}, g.get("frequency") or {}
    dr = g.get("dateRange") or {}
    lines = [
        f"Goal {g.get('id')}: {g.get('name')}  ({'active' if g.get('active') else 'INACTIVE — reports on it fail'})",
        f"  Entity: {str(g.get('entityType') or '').lower()}   Target (total): {g.get('value')}",
        f"  Metric: {metric.get('type')} {metric.get('field')} ({metric.get('header')})",
        f"  Grouped by: {dim.get('field')} ({dim.get('header')})",
        f"  Frequency: {freq.get('header') or freq.get('type')}",
        f"  Date field: {dr.get('field')} ({dr.get('header')}), default range {dr.get('operator')}",
        f"  Goal filters (locked): {len(g.get('filters') or [])}",
    ]
    targets = g.get("fieldValues") or []
    if targets:
        lines.append("  Targets:")
        for t in targets:
            lines.append(f"    • {t.get('fieldValueName')} (ID {t.get('fieldValueId')}): {t.get('value')}")
    lines.append("Use report.create / report.preview with category GOALS_VS_ACHIEVEMENT and goal_id "
                 f"{g.get('id')} (entity {str(g.get('entityType') or '').lower()}).")
    return "\n".join(lines)


@mcp.tool()
async def lookup_goals(entity_type: str = "") -> str:
    """
    List active goals (for Goal vs Achievement reports).
    entity_type: optional — LEAD, DEAL, MEETING or CALL to list only goals on that entity.
    """
    return await _run_lookup("lookup_goals", lookup_goals_logic(entity_type))


@mcp.tool()
async def get_goal_details(goal_id: int) -> str:
    """
    Show one goal: entity, metric, grouping, frequency, date field, targets per person.
    goal_id: the goal's ID from goal.lookup.
    """
    return await _run_lookup("get_goal_details", get_goal_details_logic(goal_id))


# ---------------------------------------------------------------------------
# Tool 3c: Lookup Pipelines (for pipeline + stage filters on leads)
# ---------------------------------------------------------------------------

async def lookup_pipelines_logic(
    query: str = "",
    entity_type: str = "LEAD",
    page: int = 0,
    size: int = 50,
) -> str:
    """
    Call GET /pipelines/lookup?entityType=<entity_type>&q=<query> and return a formatted list of pipelines (id, name).
    Use when the user asks for leads by stage (e.g. open/closed/won) but pipeline is not specified; then ask user to select a pipeline.
    """
    q = str(query).strip() if query else ""
    if ":" not in q and q:
        q = f"name:{q}"
    # Empty q: some APIs return all pipelines when q=name:
    if not q:
        q = "name:"
    async with get_client() as client:
        response = await client.get(
            "/v1/pipelines/lookup",
            params={"entityType": entity_type, "q": q, "page": page, "size": min(size, 50)},
        )
        data = await handle_api_response(response, "Pipeline lookup")
    content = data.get("content", data.get("data", []))
    total = data.get("totalElements", data.get("total", len(content)))
    total_pages = data.get("totalPages", 1)
    if not content:
        return f"No pipelines found for entity {entity_type}" + (f" matching '{q}'." if q else ".")
    lines = [
        f"Found {len(content)} pipeline(s) (entityType={entity_type}, total {total}, page {page + 1} of {total_pages})",
        "-" * 50,
    ]
    for p in content:
        pid = p.get("id", "?")
        name = p.get("name", p.get("displayName", "—"))
        lines.append(f"  • ID: {pid}  |  Name: {name}")
    lines.append("-" * 50)
    lines.append("Ask the user to confirm which pipeline to use (list id and name). Do NOT resolve pipeline.details until the user has confirmed. After confirmation, resolve pipeline.details (list_tool -> build_payload -> execute_request; not a standalone tool) with that pipeline ID only, then search or update with pipeline + pipelineStage filters.")
    return "\n".join(lines)


@mcp.tool()
async def lookup_pipelines(
    query: str = "",
    entity_type: str = "LEAD",
    page: int = 0,
    size: int = 50,
) -> str:
    """
    Look up pipelines by name for leads or deals. Use when the user asks for items by stage but does not specify which pipeline.

    **For Leads:** lookup_pipelines(query="", entity_type="LEAD")
    **For Deals:** lookup_pipelines(query="", entity_type="DEAL")

    Workflow:
    - Call this first; do NOT call get_pipeline_stages until after the user confirms the pipeline.
    - Present the pipeline(s) (id and name) and ask the user which pipeline they mean. If only one pipeline is found, still ask for confirmation.
    - Only after the user confirms, call get_pipeline_stages with that pipeline ID to get stages, then search_leads or update_deal/update_lead.

    query: Search string. Use "name:<pipeline_name>" or just the pipeline name; empty string returns all pipelines for the entity.
    entity_type: Entity type - "LEAD" (default) or "DEAL".
    page: 0-based page (default 0).
    size: Max 50 (default 50).
    """
    try:
        _reset_api_call_count()
        logger.info("Pipeline lookup: entityType=%s q=%s", entity_type, query)
        return await lookup_pipelines_logic(query, entity_type, page, size)
    except KylasAPIError as e:
        return f"Error: {e.message}"
    except Exception as e:
        logger.exception("lookup_pipelines")
        return f"Unexpected error: {str(e)}"


async def get_pipeline_stages_logic(pipeline_id: int) -> str:
    """
    Call POST /pipelines/summary with jsonRule filtering by pipeline id(s). Returns pipeline name and list of stages (id, name, forecastingType).
    Use after the user has selected a pipeline; then map user intent (open/closed/won/lost) to stage id(s) and call search_leads.
    """
    payload = {
        "jsonRule": {
            "condition": "AND",
            "rules": [{"operator": "in", "id": "id", "field": "id", "type": "long", "value": [pipeline_id]}],
            "valid": True,
        }
    }
    async with get_client() as client:
        response = await client.post("/v1/pipelines/summary", json=payload)
        data = await handle_api_response(response, "Pipeline summary")
    # Response is array of {id, name, stages: [{id, name, position, forecastingType}]}
    pipelines = data if isinstance(data, list) else data.get("content", data.get("data", []))
    if not pipelines:
        return f"No pipeline found with ID {pipeline_id}."
    lines = []
    for pl in pipelines:
        pl_id = pl.get("id", "?")
        pl_name = pl.get("name", "—")
        lines.append(f"Pipeline: {pl_name} (ID: {pl_id})")
        stages = pl.get("stages", [])
        if not stages:
            lines.append("  (no stages)")
        else:
            for s in stages:
                sid = s.get("id", "?")
                sname = s.get("name", "—")
                ftype = s.get("forecastingType", "")
                lines.append(f"  • Stage ID: {sid}  |  Name: {sname}  |  forecastingType: {ftype}")
        lines.append("")
    lines.append("Map user intent to stage: 'open' → OPEN; 'won' → CLOSED_WON; 'lost' → CLOSED_LOST; 'closed unqualified' → CLOSED_UNQUALIFIED. If multiple stages match (e.g. several OPEN stages), ask the user which stage they mean, then use that stage ID in search_leads with pipeline and pipelineStage filters.")
    return "\n".join(lines).strip()


@mcp.tool()
async def get_pipeline_stages(pipeline_id: int) -> str:
    """
    Get stages for a pipeline. Call this only after the user has confirmed which pipeline to use (from lookup_pipelines). Do not call before pipeline confirmation.
    Returns pipeline name and list of stages for that pipeline only, with id, name, and forecastingType (OPEN, CLOSED_WON, CLOSED_LOST, CLOSED_UNQUALIFIED).
    Use the stage IDs in search_leads: filters [{"field": "pipeline", "operator": "equal", "value": pipeline_id}, {"field": "pipelineStage", "operator": "equal", "value": stage_id}].
    If the user said "open leads" or "closed leads" and more than one stage has the same forecastingType, ask which stage they mean.
    pipeline_id: The pipeline ID (from lookup_pipelines).
    """
    try:
        pipeline_id = int(pipeline_id)
    except (TypeError, ValueError):
        return "Error: pipeline_id must be a number."
    try:
        _reset_api_call_count()
        logger.info("Pipeline stages: pipeline_id=%s", pipeline_id)
        return await get_pipeline_stages_logic(pipeline_id)
    except KylasAPIError as e:
        return f"Error: {e.message}"
    except Exception as e:
        logger.exception("get_pipeline_stages")
        return f"Unexpected error: {str(e)}"


# ---------------------------------------------------------------------------
# Tool 3d: Get pipeline details (GET /pipelines/{id}) – stages + lost/unqualified reasons
# ---------------------------------------------------------------------------

async def get_pipeline_details_logic(pipeline_id: int) -> str:
    """
    Call GET /pipelines/{id}. Returns pipeline name, stages (id, name, forecastingType),
    sequentialStageFlow flag, unqualifiedReasons (for Closed Unqualified), and lostReasons (for Closed Lost).
    Use when moving a lead to Closed Lost or Closed Unqualified: get reasons, ask the user to pick one,
    then update_lead with pipelineStageReason set to that exact string.
    """
    pipeline_id = int(pipeline_id)
    data = await _get_pipeline_details_raw(pipeline_id)
    name = data.get("name", "—")
    sequential = data.get("sequentialStageFlow", False)
    lines = [
        f"Pipeline: {name} (ID: {pipeline_id})",
        f"Sequential Stage Flow: {'YES — stages must be moved one at a time in order' if sequential else 'NO — any stage can be targeted directly'}",
        "",
        "Stages (ordered by position):",
    ]
    for s in sorted(data.get("stages", []), key=lambda x: x.get("position", 0)):
        sid = s.get("id", "?")
        sname = s.get("name", "—")
        ftype = s.get("forecastingType", "")
        pos = s.get("position", "?")
        lines.append(f"  • Position {pos} | Stage ID: {sid}  |  Name: {sname}  |  forecastingType: {ftype}")
    unq = data.get("unqualifiedReasons") or []
    lost = data.get("lostReasons") or []
    lines.extend([
        "",
        "Closed Unqualified reasons (use exact string as pipelineStageReason when moving to Closed Unqualified):",
    ])
    if unq:
        for r in unq:
            lines.append(f"  • \"{r}\"")
    else:
        lines.append("  (none configured)")
    lines.extend([
        "",
        "Closed Lost reasons (use exact string as pipelineStageReason when moving to Closed Lost):",
    ])
    if lost:
        for r in lost:
            lines.append(f"  • \"{r}\"")
    else:
        lines.append("  (none configured)")
    lines.append("")
    lines.append("When updating a lead or deal to Closed Lost or Closed Unqualified, ask the user to pick one reason from the list above, then resolve lead.update or deal.update (list_tool -> build_payload -> execute_request; not a standalone tool) with pipelineStageReason set to that exact string.")
    return "\n".join(lines)


@mcp.tool()
async def get_pipeline_details(pipeline_id: int) -> str:
    """
    Get full pipeline details by ID (GET /pipelines/{id}): stages plus unqualifiedReasons and lostReasons.
    Call this when moving a lead to Closed Lost or Closed Unqualified. Present the relevant reasons list to the user,
    ask them to pick one, then call update_lead with pipelineStageReason set to that exact string (e.g. "No followup", "Booked with competitor").
    pipeline_id: The pipeline ID (from the lead's current pipeline or from lookup_pipelines).
    """
    try:
        pipeline_id = int(pipeline_id)
    except (TypeError, ValueError):
        return "Error: pipeline_id must be a number."
    try:
        _reset_api_call_count()
        logger.info("Pipeline details: pipeline_id=%s", pipeline_id)
        return await get_pipeline_details_logic(pipeline_id)
    except KylasAPIError as e:
        return f"Error: {e.message}"
    except Exception as e:
        logger.exception("get_pipeline_details")
        return f"Unexpected error: {str(e)}"



@mcp.tool()
def parse_datetime_to_utc_iso_tool(local_datetime: str, timezone: str) -> str:
    """
    Parse a datetime string in the user's timezone and return UTC ISO string for the Kylas API.
    Call get_current_user first to get the user's timezone. Use the returned string in create_lead field_values for date/datetime fields.
    Example: user says "create lead with follow-up 11th Feb 2026 at 7:30 AM" → get_current_user → timezone Asia/Calcutta → parse_datetime_to_utc_iso_tool("11 Feb 2026 7:30 AM", "Asia/Calcutta") → use result in field_values.
    local_datetime: Datetime as the user said it (e.g. "11 Feb 2026 7:30 AM", "11th Feb 2026 at 7:30 am").
    timezone: IANA timezone from get_current_user (e.g. Asia/Calcutta).
    """
    try:
        return parse_datetime_to_utc_iso(local_datetime, timezone)
    except Exception as e:
        return f"Error: {e}"


async def _get_pipeline_details_raw(pipeline_id: int) -> Dict[str, Any]:
    """Fetch raw pipeline details dict from GET /pipelines/{id}."""
    async with get_client() as client:
        response = await client.get(f"/v1/pipelines/{int(pipeline_id)}")
        return await handle_api_response(response, "Get pipeline details")


async def _advance_deal_to_stage_sequentially(
    deal_id: int,
    stages: list,
    current_stage_id: int,
    target_stage_id: int,
    base_deal: Dict[str, Any],
) -> Dict[str, Any]:
    """
    Move deal through pipeline stages one step at a time (required when sequentialStageFlow=true).
    stages: list of stage dicts ordered by position (each has id, forecastingType).
    Advances from current_stage_id → target_stage_id inclusive, returning the final deal state.
    """
    stage_ids = [s["id"] for s in stages]
    if current_stage_id not in stage_ids:
        raise KylasAPIError(f"Current stage {current_stage_id} not found in pipeline stages.")
    if target_stage_id not in stage_ids:
        raise KylasAPIError(f"Target stage {target_stage_id} not found in pipeline stages.")

    current_idx = stage_ids.index(current_stage_id)
    target_idx = stage_ids.index(target_stage_id)

    if target_idx <= current_idx:
        raise KylasAPIError(
            f"Target stage (position {target_idx + 1}) must be after current stage (position {current_idx + 1}) "
            "for sequential advancement."
        )

    result = base_deal
    async with get_client() as client:
        for idx in range(current_idx + 1, target_idx + 1):
            stage = stages[idx]
            stage_id = stage["id"]
            merged = dict(result)
            if isinstance(merged.get("pipeline"), dict):
                merged["pipeline"] = dict(merged["pipeline"])
                merged["pipeline"]["stage"] = dict(merged["pipeline"].get("stage") or {})
                merged["pipeline"]["stage"]["id"] = stage_id
                forecast_type = stage.get("forecastingType")
                if forecast_type:
                    merged["forecastingType"] = forecast_type
            response = await client.put(f"/v1/deals/{deal_id}", json=merged)
            result = await handle_api_response(response, f"Advance deal {deal_id} to stage {stage_id}")
            logger.info("Deal %s advanced to stage %s (%s)", deal_id, stage_id, stage.get("name", ""))

    return result



async def create_lead_logic(field_values: Dict[str, Any]) -> Dict[str, Any]:
    """Create a lead with the given dynamic field_values (Kylas API payload shape)."""
    fv = dict(field_values)
    # Resolve custom field IDs to internal names so customFieldValues uses names, not IDs
    has_custom_by_id = any(str(k).isdigit() for k in fv if k != "customFieldValues")
    id_to_name = await _get_custom_field_id_to_name() if has_custom_by_id else {}
    payload = _normalize_field_values(fv, custom_field_id_to_name=id_to_name)
    payload = await resolve_references("lead", payload, _fetch_lead_fields)
    if not payload:
        raise KylasAPIError("field_values cannot be empty")
    logger.info("📝 Creating lead with fields: %s", list(payload.keys()))
    async with get_client() as client:
        response = await client.post("/v1/leads", json=payload)
        result = await handle_api_response(response, "Create lead")
        logger.info("✅ Lead created with ID: %s", result.get("id"))
        return result


# ---------------------------------------------------------------------------
# Tool 4b: Update Lead (PUT /leads/{id})
# ---------------------------------------------------------------------------

async def update_lead_logic(lead_id: int, field_values: Dict[str, Any]) -> Dict[str, Any]:
    """GET the lead first, merge field_values into it, then PUT the full body. No partial update."""
    lead_id = int(lead_id)
    fv = dict(field_values)
    if not fv:
        raise KylasAPIError("field_values cannot be empty for update.")
    has_custom_by_id = any(str(k).isdigit() for k in fv if k != "customFieldValues")
    id_to_name = await _get_custom_field_id_to_name() if has_custom_by_id else {}
    payload = _normalize_field_values(fv, custom_field_id_to_name=id_to_name)
    payload = await resolve_references("lead", payload, _fetch_lead_fields)
    if not payload:
        raise KylasAPIError("field_values produced an empty payload.")
    logger.info("🔄 Updating lead %s with fields: %s", lead_id, list(payload.keys()))
    async with get_client() as client:
        get_response = await client.get(f"/v1/leads/{lead_id}")
        existing = await handle_api_response(get_response, "Get lead")
        merged = dict(existing)
        for key, value in payload.items():
            if key == "customFieldValues" and isinstance(value, dict):
                merged["customFieldValues"] = {**(merged.get("customFieldValues") or {}), **value}
            elif key == "pipelineStage" and isinstance(value, (int, str)):
                # Special handling: pipelineStage should update the existing pipeline's stage ID
                # Also update forecastingType to match the stage's forecastingType
                stage_id = int(value)
                if isinstance(merged.get("pipeline"), dict):
                    pipeline_id = merged["pipeline"].get("id")
                    if not isinstance(merged["pipeline"].get("stage"), dict):
                        merged["pipeline"]["stage"] = {}
                    merged["pipeline"]["stage"]["id"] = stage_id

                    # Fetch pipeline details to get the correct forecastingType for this stage
                    try:
                        if pipeline_id:
                            pipeline_details = await get_pipeline_details_logic(pipeline_id)
                            # Find the stage in the pipeline details and get its forecastingType
                            if isinstance(pipeline_details, dict):
                                stages = pipeline_details.get("stages", [])
                                for stage in stages:
                                    if stage.get("id") == stage_id:
                                        forecast_type = stage.get("forecastingType")
                                        if forecast_type:
                                            merged["forecastingType"] = forecast_type
                                        break
                    except Exception as e:
                        logger.warning("Could not fetch forecastingType for stage %s: %s", stage_id, e)
                        # Continue without updating forecastingType; user can pass it explicitly if needed
                else:
                    # If no existing pipeline, we can't update stage
                    logger.warning("Trying to set pipelineStage but lead has no pipeline object")
                    raise KylasAPIError("Lead has no pipeline; cannot set stage. Use move_lead_to_stage instead.")
            else:
                merged[key] = value
        response = await client.put(f"/v1/leads/{lead_id}", json=merged)
        result = await handle_api_response(response, "Update lead")
        logger.info("✅ Lead %s updated", lead_id)
        return result


# ---------------------------------------------------------------------------
# Tool 4c: Get lead by ID (full details)
# ---------------------------------------------------------------------------

async def get_lead_logic(lead_id: int) -> Dict[str, Any]:
    """Fetch a single lead by ID (GET /leads/{id}). Returns full lead object."""
    lead_id = int(lead_id)
    async with get_client() as client:
        response = await client.get(f"/v1/leads/{lead_id}")
        return await handle_api_response(response, "Get lead")


def _format_lead_for_display(lead: Dict[str, Any]) -> str:
    """Format a lead object into a readable multi-line string."""
    lines = ["=" * 60, "LEAD DETAILS", "=" * 60]
    lines.append(f"ID: {lead.get('id', '—')}")
    lines.append(f"First Name: {lead.get('firstName', '—')}")
    lines.append(f"Last Name: {lead.get('lastName', '—')}")
    lines.append(f"Company Name: {lead.get('companyName') or '—'}")
    # Emails
    emails = lead.get("emails") or []
    if emails:
        for e in emails:
            val = e.get("value", "")
            typ = e.get("type", "")
            prim = " (primary)" if e.get("primary") else ""
            lines.append(f"Email ({typ}): {val}{prim}")
    else:
        lines.append("Email: —")
    # Phones
    phones = lead.get("phoneNumbers") or []
    if phones:
        for p in phones:
            code = p.get("code", "")
            val = p.get("value", "")
            typ = p.get("type", "")
            prim = " (primary)" if p.get("primary") else ""
            lines.append(f"Phone ({typ}): +{code} {val}{prim}")
    else:
        lines.append("Phone: —")
    # Pipeline / Stage
    pipeline = lead.get("pipeline") or {}
    if isinstance(pipeline, dict):
        pl_name = pipeline.get("name", "—")
        stage = pipeline.get("stage") or {}
        stage_name = stage.get("name", "—") if isinstance(stage, dict) else "—"
        lines.append(f"Pipeline: {pl_name}")
        lines.append(f"Stage: {stage_name}")
    else:
        lines.append(f"Pipeline: {pipeline}")
    lines.append(f"Pipeline Stage Reason: {lead.get('pipelineStageReason') or '—'}")
    lines.append(f"Owner ID: {lead.get('ownerId', '—')}")
    lines.append(f"Created At: {_epoch_to_iso_utc(lead.get('createdAt', '—'))}")
    lines.append(f"Updated At: {_epoch_to_iso_utc(lead.get('updatedAt', '—'))}")
    # Custom fields
    custom = lead.get("customFieldValues") or {}
    if custom:
        lines.append("")
        lines.append("Custom fields:")
        for k, v in custom.items():
            lines.append(f"  {k}: {v}")
    # Other common fields
    for key in ("address", "city", "state", "zipcode", "country", "salutation", "leadSource", "companyWebsite", "facebook", "twitter", "linkedIn"):
        val = lead.get(key)
        if val is not None and val != "":
            lines.append(f"{key}: {val}")
    lines.append("=" * 60)
    return "\n".join(lines)


@mcp.tool()
async def get_lead(lead_id: int) -> str:
    """
    Get full details of a lead by ID (GET /leads/{id}). Use when the user asks for complete lead info, lead details, or to view a specific lead.
    lead_id: The lead ID (e.g. from search_leads or search_leads_by_term results).
    """
    try:
        _reset_api_call_count()
        lead = await get_lead_logic(lead_id)
        return _format_lead_for_display(lead)
    except KylasAPIError as e:
        return f"✗ Failed to get lead: {e.message}\n  Details: {e.response_body}"
    except Exception as e:
        logger.exception("get_lead")
        return f"✗ Unexpected error: {str(e)}"


# ---------------------------------------------------------------------------
# Tool 5: Search / Filter Leads
# ---------------------------------------------------------------------------

def _extract_primary_email(emails: Any) -> str:
    if not emails or not isinstance(emails, list):
        return "-"
    for e in emails:
        if e and e.get("primary"):
            return e.get("value", "-")
    return emails[0].get("value", "-") if emails and emails[0] else "-"


def _extract_primary_phone(phones: Any) -> str:
    if not phones or not isinstance(phones, list):
        return "-"
    for p in phones:
        if p and p.get("primary"):
            return f"{p.get('code', '')} {p.get('value', '')}".strip() or "-"
    if phones and phones[0]:
        return f"{phones[0].get('code', '')} {phones[0].get('value', '')}".strip() or "-"
    return "-"


async def search_leads_logic(
    filters: List[Dict[str, Any]],
    page: int = 0,
    size: int = 20,
    sort: Optional[str] = "createdAt,desc",
) -> str:
    """Search leads with jsonRule; only filterable fields allowed. Uses current user timezone for date/datetime filters when timeZone is not provided."""
    fields_list = await _fetch_lead_fields()
    filterable_map = _get_filterable_fields_map(fields_list)
    if not filterable_map:
        return "No filterable lead fields found for this tenant."
    default_tz = None
    date_field_types = {"DATETIME_PICKER", "DATE", "DATE_PICKER"}
    for f in filters:
        fn = f.get("field")
        if fn and fn in filterable_map and filterable_map[fn].get("type") in date_field_types and not f.get("timeZone"):
            try:
                user = await _fetch_current_user()
                default_tz = user.get("timezone") or DEFAULT_TIMEZONE
            except Exception:
                default_tz = DEFAULT_TIMEZONE
            break
    json_rule, err = _build_search_json_rule(
        filters, filterable_map, default_timezone=default_tz,
        internal_name_fields=_BUCKET_PICKLIST_RULES.get("lead", {}).get("internal_name", set()),
    )
    if err:
        return f"Invalid filters: {err}"
    payload = {
        "fields": ["id", "firstName", "lastName", "emails", "phoneNumbers", "ownerId", "companyName", "createdAt"],
        "jsonRule": json_rule,
    }
    params = {"page": page, "size": min(size, 100)}
    if sort:
        params["sort"] = sort
    logger.info("Searching leads with %d filter(s)", len(filters))
    async with get_client() as client:
        response = await client.post("/v1/search/lead", params=params, json=payload)
        data = await handle_api_response(response, "Search leads")
    results = data.get("content", data.get("data", []))
    total = data.get("totalElements", data.get("total", len(results)))
    total_pages = data.get("totalPages", 1)
    if not results:
        return f"No leads found matching the filters. (Total in DB: {total})"
    lines = [f"Found {len(results)} lead(s) (page {page + 1} of {total_pages}, total {total})", "-" * 60]
    for lead in results:
        lid = lead.get("id", "?")
        fn = lead.get("firstName") or ""
        ln = lead.get("lastName") or ""
        name = f"{fn} {ln}".strip() or "—"
        email = _extract_primary_email(lead.get("emails"))
        phone = _extract_primary_phone(lead.get("phoneNumbers"))
        lines.append(f"• ID: {lid} | Name: {name} | Email: {email} | Phone: {phone}")
    lines.append("-" * 60)
    return "\n".join(lines)


async def search_leads(
    filters: List[Dict[str, Any]],
    page: int = 0,
    size: int = 20,
    sort: Optional[str] = "createdAt,desc",
) -> str:
    """
    Search/filter leads. Only fields marked [FILTERABLE] in get_lead_field_instructions can be used.
    Call get_lead_field_instructions first to get filterable fields and their types.

    filters: List of filter objects. Each must have:
      - field (str): Field internal/API name (e.g. firstName, country, source, createdAt).
      - operator (str): One of the allowed operators for that field type (e.g. equal, contains, greater).
      - value: Value to compare. For PICK_LIST/MULTI_PICKLIST use Option ID (number), except
        requirementCurrency, companyBusinessType, country, timezone, companyIndustry — use internal name (string).
        For date/datetime (incl. custom e.g. cfDateField): value null for today/is_null/is_not_null; single ISO string
        for greater/greater_or_equal/less/less_or_equal e.g. "2026-02-02T18:30:00.000Z"; for between use [startISO, endISO].
      - timeZone (str, optional): For date/datetime filters only; default from server or env.
      - type (str, optional): Field type from cheat sheet. If omitted, inferred from schema.
    For user look-up fields (createdBy, updatedBy, convertedBy, ownerId, importedBy): value must be user ID (number). Call lookup_users first.
    For the products field: value must be product ID (number). Call lookup_products first; if multiple matches, ask which product, then use that ID here.
    For pipeline / pipelineStage (e.g. open leads, closed leads): call lookup_pipelines first, ask the user to confirm which pipeline, then call get_pipeline_stages for that pipeline only; if stage is ambiguous ask which stage, then use pipeline + pipelineStage filters here.
    page: 0-based page (default 0).
    size: Page size, max 100 (default 20).
    sort: Sort e.g. "createdAt,desc" (default).

    Operators by type (examples): TEXT_FIELD: equal, contains, is_empty. NUMBER: equal, greater, between, is_null. PICK_LIST: equal, in, is_null. DATETIME_PICKER: today, yesterday, between, is_not_null, greater, less, current_week, etc.
    """
    try:
        _reset_api_call_count()
        if not filters:
            return "Error: filters list cannot be empty. Provide at least one filter with field, operator, and value."
        return await search_leads_logic(filters, page, size, sort)
    except KylasAPIError as e:
        return f"✗ Search failed: {e.message}\n  Details: {e.response_body}"
    except Exception as e:
        logger.exception("search_leads")
        return f"✗ Unexpected error: {str(e)}"


# ---------------------------------------------------------------------------
# Tool 5b: Search leads by term (multi-field search)
# ---------------------------------------------------------------------------

def _multi_field_json_rule(search_term: str) -> Dict[str, Any]:
    """Build jsonRule for POST /search/lead multi-field search (search across firstName, lastName, companyName, etc.)."""
    return {
        "rules": [
            {
                "id": "multi_field",
                "field": "multi_field",
                "type": "multi_field",
                "input": "multi_field",
                "operator": "multi_field",
                "value": search_term.strip(),
            }
        ],
        "condition": "AND",
        "valid": True,
    }


# ---------------------------------------------------------------------------
# Tool 6: Search idle / stagnant leads (no activity for N days)
# ---------------------------------------------------------------------------

async def search_idle_leads_logic(
    days: int,
    time_zone: Optional[str] = None,
    page: int = 0,
    size: int = 20,
    sort: Optional[str] = "createdAt,desc",
) -> str:
    """
    Find leads with no activity for at least `days` days.
    Uses last-activity = max(updatedAt, latestActivityCreatedAt); a lead is idle when both
    updatedAt and latestActivityCreatedAt are on or before (now - days).
    If time_zone is not provided, uses current user's timezone from GET /users/me.
    """
    if time_zone:
        tz = time_zone
    else:
        try:
            user = await _fetch_current_user()
            tz = user.get("timezone") or DEFAULT_TIMEZONE
        except Exception:
            tz = DEFAULT_TIMEZONE
    threshold_iso = _threshold_iso_days_ago(days, tz)
    base = {"operator": "less_or_equal", "value": threshold_iso, "timeZone": tz}
    fields_list = await _fetch_lead_fields()
    filterable_map = _get_filterable_fields_map(fields_list)
    filters = []
    for name in ("updatedAt", "latestActivityCreatedAt"):
        if name in filterable_map:
            filters.append({"field": name, **base})
    if not filters:
        return "Error: Neither 'updatedAt' nor 'latestActivityCreatedAt' is filterable for this tenant. Check build_payload(\"lead.search\")'s tenant_filterable_fields."
    return await search_leads_logic(filters, page=page, size=size, sort=sort)


# ---------------------------------------------------------------------------
# Contact Entity Support (similar to Lead but no pipeline/stage)
# ---------------------------------------------------------------------------

async def _fetch_contact_fields() -> List[Dict[str, Any]]:
    """Fetch contact field metadata from Kylas API."""
    async with get_client() as client:
        response = await client.get(
            "/v1/entities/contact/fields",
            params={"entityType": "contact", "custom-only": "false", "page": 0, "size": 100}
        )
        data = await handle_api_response(response, "Fetch contact fields")
        if isinstance(data, list):
            fields = data
        else:
            fields = data.get("data", data.get("content", []))
        return [f for f in fields if f.get("active", True)]


async def _get_custom_contact_field_id_to_name() -> Dict[str, str]:
    """Return mapping of custom contact field ID -> internal name."""
    fields = await _fetch_contact_fields()
    custom = [f for f in fields if not f.get("standard", False)]
    return {str(f["id"]): (f.get("name") or str(f["id"])) for f in custom if f.get("id") is not None}


async def create_contact_logic(field_values: Dict[str, Any]) -> Dict[str, Any]:
    """Create a contact with the given dynamic field_values."""
    fv = dict(field_values)
    has_custom_by_id = any(str(k).isdigit() for k in fv if k != "customFieldValues")
    id_to_name = await _get_custom_contact_field_id_to_name() if has_custom_by_id else {}
    payload = _normalize_field_values(fv, custom_field_id_to_name=id_to_name)
    payload = await resolve_references("contact", payload, _fetch_contact_fields)
    if not payload:
        raise KylasAPIError("field_values cannot be empty")
    logger.info("Creating contact with fields: %s", list(payload.keys()))
    async with get_client() as client:
        response = await client.post("/v1/contacts", json=payload)
        result = await handle_api_response(response, "Create contact")
        logger.info("Contact created with ID: %s", result.get("id"))
        return result


async def update_contact_logic(contact_id: int, field_values: Dict[str, Any]) -> Dict[str, Any]:
    """GET the contact first, merge field_values into it, then PUT the full body."""
    contact_id = int(contact_id)
    fv = dict(field_values)
    if not fv:
        raise KylasAPIError("field_values cannot be empty for update.")
    has_custom_by_id = any(str(k).isdigit() for k in fv if k != "customFieldValues")
    id_to_name = await _get_custom_contact_field_id_to_name() if has_custom_by_id else {}
    payload = _normalize_field_values(fv, custom_field_id_to_name=id_to_name)
    payload = await resolve_references("contact", payload, _fetch_contact_fields)
    if not payload:
        raise KylasAPIError("field_values produced an empty payload.")
    logger.info("Updating contact %s with fields: %s", contact_id, list(payload.keys()))
    async with get_client() as client:
        get_response = await client.get(f"/v1/contacts/{contact_id}")
        existing = await handle_api_response(get_response, "Get contact")
        merged = dict(existing)
        for key, value in payload.items():
            if key == "customFieldValues" and isinstance(value, dict):
                merged["customFieldValues"] = {**(merged.get("customFieldValues") or {}), **value}
            else:
                merged[key] = value
        response = await client.put(f"/v1/contacts/{contact_id}", json=merged)
        result = await handle_api_response(response, "Update contact")
        logger.info("Contact %s updated", contact_id)
        return result


def _format_contact_for_display(contact: Dict[str, Any]) -> str:
    """Format a contact object into a readable multi-line string."""
    lines = ["=" * 60, "CONTACT DETAILS", "=" * 60]
    lines.append(f"ID: {contact.get('id', '—')}")
    lines.append(f"First Name: {contact.get('firstName', '—')}")
    lines.append(f"Last Name: {contact.get('lastName', '—')}")
    lines.append(f"Department: {contact.get('department') or '—'}")
    lines.append(f"Designation: {contact.get('designation') or '—'}")
    lines.append(f"Company: {contact.get('company') or '—'}")
    # Emails
    emails = contact.get("emails") or []
    if emails:
        for e in emails:
            val = e.get("value", "")
            typ = e.get("type", "")
            prim = " (primary)" if e.get("primary") else ""
            lines.append(f"Email ({typ}): {val}{prim}")
    else:
        lines.append("Email: —")
    # Phones
    phones = contact.get("phoneNumbers") or []
    if phones:
        for p in phones:
            code = p.get("code", "")
            val = p.get("value", "")
            typ = p.get("type", "")
            prim = " (primary)" if p.get("primary") else ""
            lines.append(f"Phone ({typ}): +{code} {val}{prim}")
    else:
        lines.append("Phone: —")
    lines.append(f"Owner ID: {contact.get('ownerId', '—')}")
    lines.append(f"Created At: {_epoch_to_iso_utc(contact.get('createdAt', '—'))}")
    lines.append(f"Updated At: {_epoch_to_iso_utc(contact.get('updatedAt', '—'))}")
    ad = contact.get("associatedDeals") or []
    if ad:
        lines.append(f"Associated deal IDs: {ad}")
    # Custom fields
    custom = contact.get("customFieldValues") or {}
    if custom:
        lines.append("")
        lines.append("Custom fields:")
        for k, v in custom.items():
            lines.append(f"  {k}: {v}")
    lines.append("=" * 60)
    return "\n".join(lines)


async def get_contact_field_instructions_logic(
    fields_meta: Optional[List[Dict[str, Any]]] = None,
    requested_picklists: Optional[set] = None,
) -> str:
    fields = fields_meta if fields_meta is not None else await _fetch_contact_fields()
    large_fields = {n.lower() for n in _BUCKET_PICKLIST_RULES.get("contact", {}).get("large", set())}
    internal_name_fields = _BUCKET_PICKLIST_RULES.get("contact", {}).get("internal_name", set())
    lines = ["# Contact Field Reference", ""]
    for field in fields:
        lines.extend(_format_field(field, include_filterable=True, large_fields=large_fields, requested_picklists=requested_picklists, internal_name_fields=internal_name_fields))
    return "\n".join(lines)


@mcp.tool()
async def get_contact_field_instructions() -> str:
    """
    Get contact field reference (API names, Field IDs, picklist options).
    ALWAYS call this FIRST before creating or updating a contact.
    """
    try:
        _reset_api_call_count()
        return await get_contact_field_instructions_logic()
    except KylasAPIError as e:
        return f"✗ Failed to fetch fields: {e.message}"
    except Exception as e:
        logger.exception("get_contact_field_instructions")
        return f"✗ Unexpected error: {str(e)}"




async def get_contact_logic(contact_id: int) -> Dict[str, Any]:
    """Fetch a single contact by ID (GET /contacts/{id}). Returns full contact object."""
    contact_id = int(contact_id)
    async with get_client() as client:
        response = await client.get(f"/v1/contacts/{contact_id}")
        return await handle_api_response(response, "Get contact")


@mcp.tool()
async def get_contact(contact_id: int) -> str:
    """Get full details of a contact by ID."""
    try:
        _reset_api_call_count()
        contact = await get_contact_logic(contact_id)
        return _format_contact_for_display(contact)
    except KylasAPIError as e:
        return f"✗ Failed to get contact: {e.message}\n  Details: {e.response_body}"
    except Exception as e:
        logger.exception("get_contact")
        return f"✗ Unexpected error: {str(e)}"


async def search_contacts_logic(
    filters: List[Dict[str, Any]],
    page: int = 0,
    size: int = 20,
    sort: Optional[str] = "createdAt,desc",
) -> str:
    """Search contacts with jsonRule; only filterable fields allowed."""
    fields_list = await _fetch_contact_fields()
    filterable_map = _get_filterable_fields_map(fields_list)
    # Add associated entity fields which are filterable but may not be marked as such in schema
    for associated_field in ["associatedLeads", "associatedDeals", "associatedCompanies"]:
        if associated_field not in filterable_map:
            filterable_map[associated_field] = {"type": "LOOK_UP", "standard": True}
    if not filterable_map:
        return "No filterable contact fields found for this tenant."
    default_tz = None
    date_field_types = {"DATETIME_PICKER", "DATE", "DATE_PICKER"}
    for f in filters:
        fn = f.get("field")
        if fn and fn in filterable_map and filterable_map[fn].get("type") in date_field_types and not f.get("timeZone"):
            try:
                user = await _fetch_current_user()
                default_tz = user.get("timezone") or DEFAULT_TIMEZONE
            except Exception:
                default_tz = DEFAULT_TIMEZONE
            break
    json_rule, err = _build_search_json_rule(
        filters, filterable_map, default_timezone=default_tz,
        internal_name_fields=_BUCKET_PICKLIST_RULES.get("contact", {}).get("internal_name", set()),
    )
    if err:
        return f"Invalid filters: {err}"
    payload = {
        "fields": ["id", "firstName", "lastName", "emails", "phoneNumbers", "ownerId", "department", "designation", "createdAt"],
        "jsonRule": json_rule,
    }
    params = {"page": page, "size": min(size, 100)}
    if sort:
        params["sort"] = sort
    logger.info("Searching contacts with %d filter(s)", len(filters))
    async with get_client() as client:
        response = await client.post("/v1/search/contact", params=params, json=payload)
        data = await handle_api_response(response, "Search contacts")
    results = data.get("content", data.get("data", []))
    total = data.get("totalElements", data.get("total", len(results)))
    total_pages = data.get("totalPages", 1)
    if not results:
        return f"No contacts found matching the filters. (Total in DB: {total})"
    lines = [f"Found {len(results)} contact(s) (page {page + 1} of {total_pages}, total {total})", "-" * 60]
    for contact in results:
        cid = contact.get("id", "?")
        fn = contact.get("firstName") or ""
        ln = contact.get("lastName") or ""
        name = f"{fn} {ln}".strip() or "—"
        email = _extract_primary_email(contact.get("emails"))
        phone = _extract_primary_phone(contact.get("phoneNumbers"))
        lines.append(f"• ID: {cid} | Name: {name} | Email: {email} | Phone: {phone}")
    lines.append("-" * 60)
    return "\n".join(lines)


async def search_contacts(
    filters: List[Dict[str, Any]],
    page: int = 0,
    size: int = 20,
    sort: Optional[str] = "createdAt,desc",
) -> str:
    """
    Search/filter contacts by criteria. Only fields marked [FILTERABLE] can be used.
    Call get_contact_field_instructions first to see filterable fields and their types.
    Same filter format as search_leads (no pipeline/stage filters for contacts).

    Additional filterable fields (always available):
    - associatedLeads (long): Filter by lead IDs associated with contacts
    - associatedDeals (long): Filter by deal IDs associated with contacts
    - associatedCompanies (long): Filter by company IDs associated with contacts
    Use operators: equal, is_null, is_not_null
    """
    try:
        _reset_api_call_count()
        if not filters:
            return "Error: filters list cannot be empty. Provide at least one filter."
        return await search_contacts_logic(filters, page, size, sort)
    except KylasAPIError as e:
        return f"✗ Search failed: {e.message}\n  Details: {e.response_body}"
    except Exception as e:
        logger.exception("search_contacts")
        return f"✗ Unexpected error: {str(e)}"


# ---------------------------------------------------------------------------
# Task Entity Support (same as Contact/Lead but task-specific fields)
# ---------------------------------------------------------------------------

# Task entity relationship lookup functions
async def lookup_leads_for_task(search_term: str = "") -> Dict[str, Any]:
    """Look up leads to associate with a task. Returns top 10 leads matching the search term."""
    query = f"firstName:{search_term}" if search_term else "firstName:"
    async with get_client() as client:
        response = await client.get(
            "/v1/search/lead/lookup",
            params={"converted": "false", "q": query}
        )
        return await handle_api_response(response, "Lookup leads for task")


async def lookup_contacts_for_task(search_term: str = "") -> Dict[str, Any]:
    """Look up contacts to associate with a task. Returns top 10 contacts matching the search term."""
    query = f"name:{search_term}" if search_term else "name:"
    payload = {"deal": [], "idToExclude": [], "company": []}
    async with get_client() as client:
        response = await client.post(
            "/v1/search/contact/associated-with-entity",
            params={"view": "task", "q": query},
            json=payload
        )
        return await handle_api_response(response, "Lookup contacts for task")


async def lookup_deals_for_task(search_term: str = "") -> Dict[str, Any]:
    """Look up deals to associate with a task. Returns top 10 deals matching the search term."""
    query = f"name:{search_term}" if search_term else "name:"
    payload = {"contact": [], "idToExclude": [], "company": []}
    async with get_client() as client:
        response = await client.post(
            "/v1/search/deal/associated-with-entity",
            params={"view": "task", "q": query},
            json=payload
        )
        return await handle_api_response(response, "Lookup deals for task")


async def lookup_companies_for_task(search_term: str = "") -> Dict[str, Any]:
    """Look up companies to associate with a task. Returns top 10 companies matching the search term."""
    query = f"name:{search_term}" if search_term else "name:"
    payload = {"deal": [], "idToExclude": [], "contact": []}
    async with get_client() as client:
        response = await client.post(
            "/v1/search/company/associated-with-entity",
            params={"view": "task", "q": query},
            json=payload
        )
        return await handle_api_response(response, "Lookup companies for task")


TASK_PICKLIST_FIELDS_USE_INTERNAL_NAME = {"reminder"}


async def _fetch_task_fields() -> List[Dict[str, Any]]:
    """Fetch task field metadata from Kylas API."""
    async with get_client() as client:
        response = await client.get(
            "/v1/entities/task/fields",
            params={"entityType": "task", "custom-only": "false", "page": 0, "size": 100}
        )
        data = await handle_api_response(response, "Fetch task fields")
        if isinstance(data, list):
            fields = data
        else:
            fields = data.get("data", data.get("content", []))
        return [f for f in fields if f.get("active", True)]


async def _get_custom_task_field_id_to_name() -> Dict[str, str]:
    """Return mapping of custom task field ID -> internal name."""
    fields = await _fetch_task_fields()
    custom = [f for f in fields if not f.get("standard", False)]
    return {str(f["id"]): (f.get("name") or str(f["id"])) for f in custom if f.get("id") is not None}


async def create_task_logic(field_values: Dict[str, Any]) -> Dict[str, Any]:
    """Create a task with the given dynamic field_values."""
    fv = dict(field_values)
    has_custom_by_id = any(str(k).isdigit() for k in fv if k != "customFieldValues")
    id_to_name = await _get_custom_task_field_id_to_name() if has_custom_by_id else {}
    payload = _normalize_field_values(fv, custom_field_id_to_name=id_to_name)
    if not payload:
        raise KylasAPIError("field_values cannot be empty")
    # Kylas takes picklist option ids (status 38256, not "OPEN"); map names/labels here.
    payload = await resolve_references("task", payload, _fetch_task_fields)
    logger.info("Creating task with fields: %s", list(payload.keys()))
    async with get_client() as client:
        response = await client.post("/v1/tasks", json=payload)
        result = await handle_api_response(response, "Create task")
        logger.info("Task created with ID: %s", result.get("id"))
        return result


async def update_task_logic(task_id: int, field_values: Dict[str, Any]) -> Dict[str, Any]:
    """GET the task first, merge field_values into it, then PUT the full body."""
    task_id = int(task_id)
    fv = dict(field_values)
    if not fv:
        raise KylasAPIError("field_values cannot be empty for update.")
    has_custom_by_id = any(str(k).isdigit() for k in fv if k != "customFieldValues")
    id_to_name = await _get_custom_task_field_id_to_name() if has_custom_by_id else {}
    payload = _normalize_field_values(fv, custom_field_id_to_name=id_to_name)
    if not payload:
        raise KylasAPIError("field_values produced an empty payload.")
    payload = await resolve_references("task", payload, _fetch_task_fields)
    logger.info("Updating task %s with fields: %s", task_id, list(payload.keys()))
    async with get_client() as client:
        get_response = await client.get(f"/v1/tasks/{task_id}")
        existing = await handle_api_response(get_response, "Get task")
        merged = dict(existing)
        for key, value in payload.items():
            if key == "customFieldValues" and isinstance(value, dict):
                merged["customFieldValues"] = {**(merged.get("customFieldValues") or {}), **value}
            else:
                merged[key] = value
        response = await client.put(f"/v1/tasks/{task_id}", json=merged)
        result = await handle_api_response(response, "Update task")
        logger.info("Task %s updated", task_id)
        return result


def _format_task_for_display(task: Dict[str, Any]) -> str:
    """Format a task object into a readable multi-line string."""
    lines = ["=" * 60, "TASK DETAILS", "=" * 60]
    lines.append(f"ID: {task.get('id', '—')}")
    lines.append(f"Name: {task.get('name', '—')}")
    lines.append(f"Description: {task.get('description') or '—'}")
    lines.append(f"Status: {task.get('status') or '—'}")
    lines.append(f"Priority: {task.get('priority') or '—'}")
    lines.append(f"Due Date: {_epoch_to_iso_utc(task.get('dueDate')) or '—'}")
    lines.append(f"Assigned To: {task.get('assignedTo') or '—'}")
    lines.append(f"Reminder: {task.get('reminder') or '—'}")
    lines.append(f"Created At: {_epoch_to_iso_utc(task.get('createdAt', '—'))}")
    lines.append(f"Updated At: {_epoch_to_iso_utc(task.get('updatedAt', '—'))}")
    # Custom fields
    custom = task.get("customFieldValues") or {}
    if custom:
        lines.append("")
        lines.append("Custom fields:")
        for k, v in custom.items():
            lines.append(f"  {k}: {v}")
    lines.append("=" * 60)
    return "\n".join(lines)


async def get_task_field_instructions_logic(
    fields_meta: Optional[List[Dict[str, Any]]] = None,
    requested_picklists: Optional[set] = None,
) -> str:
    fields = fields_meta if fields_meta is not None else await _fetch_task_fields()
    large_fields = {n.lower() for n in _BUCKET_PICKLIST_RULES.get("task", {}).get("large", set())}
    internal_name_fields = _BUCKET_PICKLIST_RULES.get("task", {}).get("internal_name", set())
    lines = ["# Task Field Reference", ""]
    for field in fields:
        lines.extend(_format_field(field, include_filterable=True, large_fields=large_fields, requested_picklists=requested_picklists, internal_name_fields=internal_name_fields))
    return "\n".join(lines)


@mcp.tool()
async def get_task_field_instructions() -> str:
    """
    Get task field reference (API names, Field IDs, picklist options).
    ALWAYS call this FIRST before creating or updating a task.
    """
    try:
        _reset_api_call_count()
        return await get_task_field_instructions_logic()
    except KylasAPIError as e:
        return f"✗ Failed to fetch fields: {e.message}"
    except Exception as e:
        logger.exception("get_task_field_instructions")
        return f"✗ Unexpected error: {str(e)}"



async def get_task_logic(task_id: int) -> Dict[str, Any]:
    """Fetch a single task by ID (GET /tasks/{id}). Returns full task object.

    Extracted from the real, registered get_task tool below (which used to
    inline this GET directly, unlike get_lead/get_contact/get_meeting/
    get_deal/get_company, which already had their own _logic helper) so the
    generic get_entity_logic dispatch in main.py has a real function to call
    for entity_type "task" — same reasoning as every other *_logic split in
    this file: exactly one real implementation, not two.
    """
    task_id = int(task_id)
    async with get_client() as client:
        response = await client.get(f"/v1/tasks/{task_id}")
        return await handle_api_response(response, "Get task")


@mcp.tool()
async def get_task(task_id: int) -> str:
    """Get full details of a task by ID."""
    try:
        _reset_api_call_count()
        task = await get_task_logic(task_id)
        return _format_task_for_display(task)
    except KylasAPIError as e:
        return f"✗ Failed to get task: {e.message}\n  Details: {e.response_body}"
    except Exception as e:
        logger.exception("get_task")
        return f"✗ Unexpected error: {str(e)}"


async def search_tasks_logic(
    filters: List[Dict[str, Any]],
    page: int = 0,
    size: int = 20,
    sort: Optional[str] = "createdAt,desc",
) -> str:
    """Search tasks with jsonRule; only filterable fields allowed."""
    fields_list = await _fetch_task_fields()
    filterable_map = _get_filterable_fields_map(fields_list)
    # Add associated entity fields which are filterable but may not be marked as such in schema
    for associated_field in ["associatedLeads", "associatedContacts", "associatedDeals", "associatedCompanies"]:
        if associated_field not in filterable_map:
            filterable_map[associated_field] = {"type": "LOOK_UP", "standard": True}
    if not filterable_map:
        return "No filterable task fields found for this tenant."
    default_tz = None
    date_field_types = {"DATETIME_PICKER", "DATE", "DATE_PICKER"}
    for f in filters:
        fn = f.get("field")
        if fn and fn in filterable_map and filterable_map[fn].get("type") in date_field_types and not f.get("timeZone"):
            try:
                user = await _fetch_current_user()
                default_tz = user.get("timezone") or DEFAULT_TIMEZONE
            except Exception:
                default_tz = DEFAULT_TIMEZONE
            break
    json_rule, err = _build_search_json_rule(
        filters, filterable_map, default_timezone=default_tz,
        internal_name_fields=_BUCKET_PICKLIST_RULES.get("task", {}).get("internal_name", set()),
    )
    if err:
        return f"Invalid filters: {err}"
    payload = {
        "fields": ["id", "name", "status", "priority", "dueDate", "assignedTo", "relation", "createdAt"],
        "jsonRule": json_rule,
    }
    params = {"page": page, "size": min(size, 100)}
    if sort:
        params["sort"] = sort
    logger.info("Searching tasks with %d filter(s): jsonRule=%s", len(filters), json_rule)
    async with get_client() as client:
        response = await client.post("/v1/tasks/search", params=params, json=payload)
        data = await handle_api_response(response, "Search tasks")
    results = data.get("content", data.get("data", []))
    total = data.get("totalElements", data.get("total", len(results)))
    total_pages = data.get("totalPages", 1)
    if not results:
        filter_summary = "; ".join([f"{f.get('field')}={f.get('value')}" for f in filters])
        return f"No tasks found matching filters: {filter_summary}. (Total tasks in DB: {total})"
    lines = [f"Found {len(results)} task(s) (page {page + 1} of {total_pages}, total {total})", "-" * 60]
    for task in results:
        tid = task.get("id", "?")
        name = task.get("name", "—")
        status = task.get("status", "—")
        priority = task.get("priority", "—")
        due_date = _epoch_to_iso_utc(task.get("dueDate", "—"))
        lines.append(f"• ID: {tid} | Name: {name} | Status: {status} | Priority: {priority} | Due: {due_date}")
    lines.append("-" * 60)
    return "\n".join(lines)


@mcp.tool()
async def search_tasks(
    filters: List[Dict[str, Any]],
    page: int = 0,
    size: int = 20,
    sort: Optional[str] = "createdAt,desc",
) -> str:
    """
    Search/filter tasks by criteria. Only fields marked [FILTERABLE] can be used.
    Call get_task_field_instructions first to see filterable fields and their types.
    Same filter format as search_leads/search_contacts (no pipeline filters for tasks).

    Additional filterable fields (always available):
    - associatedLeads (long): Filter by lead IDs associated with tasks
    - associatedContacts (long): Filter by contact IDs associated with tasks
    - associatedDeals (long): Filter by deal IDs associated with tasks
    - associatedCompanies (long): Filter by company IDs associated with tasks
    Use operators: equal, is_null, is_not_null
    """
    try:
        _reset_api_call_count()
        if not filters:
            return "Error: filters list cannot be empty. Provide at least one filter."
        return await search_tasks_logic(filters, page, size, sort)
    except KylasAPIError as e:
        return f"✗ Search failed: {e.message}\n  Details: {e.response_body}"
    except Exception as e:
        logger.exception("search_tasks")
        return f"✗ Unexpected error: {str(e)}"


@mcp.tool()
async def lookup_entity_for_task(entity_type: str, search_term: str = "") -> str:
    """
    Look up a lead, contact, deal, or company to associate with a task.
    Use this BEFORE create_entity or update_entity (task) when the user specifies an entity by name.

    entity_type: "lead", "contact", "deal", or "company" (use internal type, not tenant display name)
    search_term: optional name to filter results (e.g. "John", "Acme")

    Returns top matching entities with IDs. Use the returned id in task's "relation" field:
    {"targetEntityId": <id>, "targetEntityType": "<LEAD|CONTACT|DEAL|COMPANY>", "targetEntityName": "<name>"}
    """
    try:
        _reset_api_call_count()
        etype = entity_type.lower().strip()

        labels = await _fetch_entity_labels()
        lead_label = labels.get("lead", {}).get("displayName", "Lead")
        contact_label = labels.get("contact", {}).get("displayName", "Contact")
        deal_label = labels.get("deal", {}).get("displayName", "Deal")
        company_label = labels.get("company", {}).get("displayName", "Company")

        if etype == "lead":
            result = await lookup_leads_for_task(search_term)
            items = result if isinstance(result, list) else result.get("data", result.get("content", []))
            if not items:
                return f"No {lead_label}s found matching '{search_term}'."
            lines = [f"Found {len(items)} {lead_label}(s) matching '{search_term}':", "-" * 60]
            for item in items[:10]:
                lines.append(
                    f"• ID: {item.get('id', '?')} | Name: {item.get('firstName', '—')} {item.get('lastName', '')} | Company: {item.get('companyName', '—')}"
                )
        elif etype == "contact":
            result = await lookup_contacts_for_task(search_term)
            items = result if isinstance(result, list) else result.get("data", result.get("content", []))
            if not items:
                return f"No {contact_label}s found matching '{search_term}'."
            lines = [f"Found {len(items)} {contact_label}(s) matching '{search_term}':", "-" * 60]
            for item in items[:10]:
                email = item.get("emails", [{}])[0].get("value", "—") if item.get("emails") else "—"
                lines.append(f"• ID: {item.get('id', '?')} | Name: {item.get('name', '—')} | Email: {email}")
        elif etype == "deal":
            result = await lookup_deals_for_task(search_term)
            items = result if isinstance(result, list) else result.get("data", result.get("content", []))
            if not items:
                return f"No {deal_label}s found matching '{search_term}'."
            lines = [f"Found {len(items)} {deal_label}(s) matching '{search_term}':", "-" * 60]
            for item in items[:10]:
                lines.append(f"• ID: {item.get('id', '?')} | Name: {item.get('name', '—')} | Value: {item.get('value', '—')}")
        elif etype == "company":
            result = await lookup_companies_for_task(search_term)
            items = result if isinstance(result, list) else result.get("data", result.get("content", []))
            if not items:
                return f"No {company_label}s found matching '{search_term}'."
            lines = [f"Found {len(items)} {company_label}(s) matching '{search_term}':", "-" * 60]
            for item in items[:10]:
                lines.append(f"• ID: {item.get('id', '?')} | Name: {item.get('name', '—')} | Industry: {item.get('industry', '—')}")
        else:
            valid = f"{lead_label} (lead), {contact_label} (contact), {deal_label} (deal), {company_label} (company)"
            return f"✗ Unknown entity_type '{entity_type}'. Valid types: {valid}"

        lines.append("-" * 60)
        return "\n".join(lines)
    except KylasAPIError as e:
        return f"✗ Lookup failed: {e.message}\n  Details: {e.response_body}"
    except Exception as e:
        logger.exception("lookup_entity_for_task")
        return f"✗ Unexpected error: {str(e)}"


async def _fetch_raw_tasks_for_relation(
    relation_field: str,
    filterable_map: Dict[str, Any],
    size: int,
    sort: Optional[str],
) -> List[Dict[str, Any]]:
    """Fetch tasks where the given relation field is not null. Returns raw task list."""
    json_rule, err = _build_search_json_rule(
        [{"field": relation_field, "operator": "is_not_null", "value": None}],
        filterable_map,
        internal_name_fields=_BUCKET_PICKLIST_RULES.get("task", {}).get("internal_name", set()),
    )
    if err:
        logger.warning("_fetch_raw_tasks_for_relation(%s): rule error: %s", relation_field, err)
        return []
    payload = {
        "fields": ["id", "name", "status", "priority", "dueDate", "assignedTo", "relation", "createdAt"],
        "jsonRule": json_rule,
    }
    params: Dict[str, Any] = {"page": 0, "size": min(size, 100)}
    if sort:
        params["sort"] = sort
    async with get_client() as client:
        response = await client.post("/v1/tasks/search", params=params, json=payload)
        data = await handle_api_response(response, f"Search tasks ({relation_field} is_not_null)")
    return data.get("content", data.get("data", []))


async def _search_tasks_with_any_relation_logic(
    page: int = 0,
    size: int = 20,
    sort: Optional[str] = "createdAt,desc",
) -> str:
    """
    Find tasks that have at least one relation present.
    Makes 4 concurrent API calls (one per association field with is_not_null) and unions results by ID.
    After merging, re-sorts the full list so pagination is consistent regardless of sub-query order.
    """
    fields_list = await _fetch_task_fields()
    filterable_map = _get_filterable_fields_map(fields_list)
    for f in ["associatedLeads", "associatedContacts", "associatedDeals", "associatedCompanies"]:
        if f not in filterable_map:
            filterable_map[f] = {"type": "LOOK_UP", "standard": True}

    # Fetch more than needed per sub-query to account for cross-relation overlap after dedup
    fetch_size = min(max(size * 4, 50), 100)

    raw_results = await asyncio.gather(
        _fetch_raw_tasks_for_relation("associatedLeads", filterable_map, fetch_size, sort),
        _fetch_raw_tasks_for_relation("associatedContacts", filterable_map, fetch_size, sort),
        _fetch_raw_tasks_for_relation("associatedDeals", filterable_map, fetch_size, sort),
        _fetch_raw_tasks_for_relation("associatedCompanies", filterable_map, fetch_size, sort),
        return_exceptions=True,
    )

    seen_ids: set = set()
    all_tasks: List[Dict[str, Any]] = []
    for result in raw_results:
        if isinstance(result, Exception):
            logger.warning("Relation search partial failure: %s", result)
            continue
        for task in result:
            tid = task.get("id")
            if tid and tid not in seen_ids:
                seen_ids.add(tid)
                all_tasks.append(task)

    if not all_tasks:
        return "No tasks with any relation found."

    # Re-sort merged list so page boundaries are deterministic
    sort_field, _, sort_dir = (sort or "createdAt,desc").partition(",")
    reverse = sort_dir.strip().lower() != "asc"
    all_tasks.sort(key=lambda t: (t.get(sort_field) or ""), reverse=reverse)

    start = page * size
    paginated = all_tasks[start:start + size]
    if not paginated:
        return f"No tasks on page {page + 1} (total found: {len(all_tasks)})."

    labels = await _fetch_entity_labels()
    lead_label = labels.get("lead", {}).get("displayName", "Lead")
    contact_label = labels.get("contact", {}).get("displayName", "Contact")
    deal_label = labels.get("deal", {}).get("displayName", "Deal")
    company_label = labels.get("company", {}).get("displayName", "Company")
    entity_type_label_map = {
        "LEAD": lead_label,
        "CONTACT": contact_label,
        "DEAL": deal_label,
        "COMPANY": company_label,
    }

    lines = [
        f"Found {len(all_tasks)} task(s) with relation(s) (showing {len(paginated)}, page {page + 1})",
        "-" * 60,
    ]
    for task in paginated:
        tid = task.get("id", "?")
        name = task.get("name", "—")
        status = task.get("status", "—")
        priority = task.get("priority", "—")
        due = _epoch_to_iso_utc(task.get("dueDate", "—"))
        relation = task.get("relation") or []
        rel_parts = []
        for r in relation:
            etype = r.get("targetEntityType", "")
            ename = r.get("targetEntityName", "")
            eid = r.get("targetEntityId", "")
            elabel = entity_type_label_map.get(etype, etype)
            rel_parts.append(f"{elabel}: {ename} (ID: {eid})")
        rel_str = " | ".join(rel_parts) if rel_parts else "—"
        lines.append(f"• ID: {tid} | {name} | {status} | {priority} | Due: {due}")
        if rel_str != "—":
            lines.append(f"  Relations: {rel_str}")
    lines.append("-" * 60)
    return "\n".join(lines)


@mcp.tool()
async def search_tasks_with_any_relation(
    page: int = 0,
    size: int = 20,
    sort: Optional[str] = "createdAt,desc",
) -> str:
    """
    Find tasks that have at least one relation present (linked to a lead, contact, deal, or company).

    The API cannot filter across multiple association fields in a single request. This tool makes
    4 parallel calls (associatedLeads is_not_null, associatedContacts is_not_null,
    associatedDeals is_not_null, associatedCompanies is_not_null) and returns a unified,
    deduplicated list sorted by the requested field.

    Default sort is createdAt,desc (most recently created first).
    Other useful sorts: dueDate,asc, dueDate,desc, createdAt,asc.

    Use this when the user asks for tasks that "have a relation", "are linked to an entity",
    or "have an associated lead/contact/deal/company" without specifying a particular entity ID.

    Each result shows task details and its relation(s) using tenant-specific display names.
    """
    try:
        _reset_api_call_count()
        return await _search_tasks_with_any_relation_logic(page, size, sort)
    except KylasAPIError as e:
        return f"✗ Search failed: {e.message}\n  Details: {e.response_body}"
    except Exception as e:
        logger.exception("search_tasks_with_any_relation")
        return f"✗ Unexpected error: {str(e)}"


# ===========================================================================
# DEAL TOOLS
# ===========================================================================

# Picklist fields that use internal name (string) in search; all others use Option ID (long)
DEAL_PICKLIST_FIELDS_USE_INTERNAL_NAME = {"currency", "country", "dealSource"}

# Picklist fields that use internal name (string) in company search
COMPANY_PICKLIST_FIELDS_USE_INTERNAL_NAME = {"country"}

# ---------------------------------------------------------------------------
# Deal field metadata helpers
# ---------------------------------------------------------------------------

async def _fetch_deal_fields() -> List[Dict[str, Any]]:
    """Fetch deal field metadata from Kylas API. Returns list of field dicts."""
    async with get_client() as client:
        response = await client.get(
            "/v1/deals/fields",
            params={"page": 0, "size": 100}
        )
        data = await handle_api_response(response, "Fetch deal fields")
        if isinstance(data, list):
            fields = data
        elif isinstance(data, dict):
            fields = data.get("data", data.get("content", []))
        else:
            fields = []
        return [f for f in fields if f.get("active", True)]


async def _get_deal_custom_field_id_to_name() -> Dict[str, str]:
    """Return mapping of custom field ID (string) -> internal name (e.g. cfDealStatus)."""
    fields = await _fetch_deal_fields()
    custom = [f for f in fields if not f.get("standard", False)]
    return {str(f["id"]): (f.get("name") or str(f["id"])) for f in custom if f.get("id") is not None}


async def get_deal_field_instructions_logic(
    fields_meta: Optional[List[Dict[str, Any]]] = None,
    requested_picklists: Optional[set] = None,
) -> str:
    fields = fields_meta if fields_meta is not None else await _fetch_deal_fields()
    standard = [f for f in fields if f.get("standard", False)]
    custom = [f for f in fields if not f.get("standard", False)]
    large_fields = {n.lower() for n in _BUCKET_PICKLIST_RULES.get("deal", {}).get("large", set())}
    internal_name_fields = _BUCKET_PICKLIST_RULES.get("deal", {}).get("internal_name", set())
    lines = [
        "=" * 60,
        "KYLAS CRM - DEAL FIELDS CHEAT SHEET",
        "=" * 60,
        "",
        "## STANDARD FIELDS",
        "-" * 40,
    ]
    for f in standard:
        lines.extend(_format_field(f, include_filterable=True, large_fields=large_fields, requested_picklists=requested_picklists, internal_name_fields=internal_name_fields))
    if custom:
        lines.extend(["", "## CUSTOM FIELDS", "-" * 40])
        for f in custom:
            lines.extend(_format_field(f, include_filterable=True, large_fields=large_fields, requested_picklists=requested_picklists, internal_name_fields=internal_name_fields))
    lines.extend(["", "=" * 60, "END OF CHEAT SHEET", "=" * 60])
    return "\n".join(lines)


@mcp.tool()
async def get_deal_field_instructions() -> str:
    """
    Get all deal fields for the current tenant. CALL THIS FIRST before creating or updating a deal.
    Returns a cheat sheet with API names (standard fields), Field IDs (custom fields), and Picklist Option IDs.
    Use this to build field_values for create_deal based on what the user wants—do not use static fields.
    """
    try:
        _reset_api_call_count()
        logger.info("Fetching deal field instructions")
        result = await get_deal_field_instructions_logic()
        return result
    except KylasAPIError as e:
        return f"Error: {e.message}"
    except Exception as e:
        logger.exception("get_deal_field_instructions")
        return f"Unexpected error: {str(e)}"


# ---------------------------------------------------------------------------
# Deal search rule builder (with deal-specific picklist fields)
# ---------------------------------------------------------------------------

def _build_deal_search_json_rule(
    filters: List[Dict[str, Any]],
    filterable_map: Dict[str, Dict[str, Any]],
    default_timezone: Optional[str] = None,
) -> Tuple[Dict[str, Any], Optional[str]]:
    """
    Build jsonRule for POST /search/deal. Returns (jsonRule, error_message).
    Same as lead version but uses DEAL_PICKLIST_FIELDS_USE_INTERNAL_NAME.
    """
    tz_for_date = default_timezone or DEFAULT_TIMEZONE
    rules = []
    for i, f in enumerate(filters):
        field_name = f.get("field")
        operator = (f.get("operator") or "equal").strip().lower().replace(" ", "_")
        operator = OPERATOR_SYMBOL_MAP.get(operator, operator)
        value = f.get("value")
        field_type_key = (f.get("type") or "TEXT_FIELD").strip().upper().replace(" ", "_")

        if not field_name:
            return {}, f"Filter #{i + 1}: missing 'field'."
        if field_name not in filterable_map:
            return {}, f"Filter #{i + 1}: field '{field_name}' is not filterable or not found. Use only a field listed as [FILTERABLE] in build_payload(\"deal.search\")'s tenant_filterable_fields."
        meta = filterable_map[field_name]
        api_type = meta.get("type", "TEXT_FIELD")
        allowed = OPERATOR_MAPPING.get(api_type) or OPERATOR_MAPPING.get("TEXT_FIELD", [])
        if operator not in allowed:
            return {}, f"Filter #{i + 1}: operator '{operator}' not allowed for field '{field_name}' (type {api_type}). Allowed: {', '.join(allowed)}."

        # Deal-specific picklist handling: use DEAL_PICKLIST_FIELDS_USE_INTERNAL_NAME instead of PICKLIST_FIELDS_USE_INTERNAL_NAME
        if api_type in ("PICK_LIST", "MULTI_PICKLIST"):
            rule_type = "string" if field_name in DEAL_PICKLIST_FIELDS_USE_INTERNAL_NAME else "long"
        else:
            rule_type = _rule_type_for_value(api_type, field_name, value)
        if rule_type in ("long", "double") and value is not None and not isinstance(value, (int, float)):
            try:
                value = float(value) if rule_type == "double" else int(value)
            except (TypeError, ValueError):
                value = value
        # Date/datetime fields: convert date values from user's timezone to UTC
        # e.g. "11th Aug 00:00" in Asia/Calcutta → "10th Aug 18:30" UTC
        if rule_type == "date" and value is not None:
            filter_tz = f.get("timeZone") or tz_for_date
            value = _convert_date_value_to_utc(value, filter_tz)

        is_custom = not meta.get("standard", True)
        rule_field = f"customFieldValues.{field_name}" if is_custom else field_name

        rule = {
            "operator": operator,
            "id": field_name,
            "field": rule_field,
            "type": rule_type,
            "value": value,
            "relatedFieldIds": None,
        }
        if field_name == "pipeline":
            rule["dependentFieldIds"] = ["pipelineStage", "pipelineStageReason"]
        elif field_name == "pipelineStage":
            rule["relatedFieldIds"] = ["pipeline"]
        if rule_type == "date":
            rule["timeZone"] = f.get("timeZone") or tz_for_date
        rules.append(rule)

    return {"rules": rules, "condition": "AND", "valid": True}, None


# ---------------------------------------------------------------------------
# Deal create/update/get logic
# ---------------------------------------------------------------------------

def _normalize_deal_payload(payload: Dict[str, Any], existing: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """
    Apply deal-specific field normalization on top of generic _normalize_field_values output.
    - ownedBy: int → {"id": int}
    - estimatedValue / actualValue / value: number → {"currencyId": <id>, "value": number}
      (currencyId taken from existing deal if available)
    """
    _MONETARY_FIELDS = ("estimatedValue", "actualValue", "value")

    if "ownedBy" in payload and isinstance(payload["ownedBy"], (int, float)) and not isinstance(payload["ownedBy"], bool):
        payload["ownedBy"] = {"id": int(payload["ownedBy"])}

    for field in _MONETARY_FIELDS:
        if field not in payload:
            continue
        v = payload[field]
        if isinstance(v, (int, float)) and not isinstance(v, bool):
            # Try to get currencyId from existing deal object for this field
            currency_id = None
            if existing and isinstance(existing.get(field), dict):
                currency_id = existing[field].get("currencyId")
            if currency_id:
                payload[field] = {"currencyId": currency_id, "value": v}
            else:
                # Can't wrap without a currencyId — leave as-is; system instructions tell Claude to pass full object
                logger.warning("Deal field '%s' is a plain number but no currencyId available; sending as-is.", field)
    return payload


async def create_deal_logic(field_values: Dict[str, Any]) -> Dict[str, Any]:
    """Create a deal with the given dynamic field_values (Kylas API payload shape).
    If the target pipeline has sequentialStageFlow=true and the target stage is not the first stage,
    the deal is automatically created in the first stage then advanced sequentially to the target stage.
    """
    fv = dict(field_values)
    has_custom_by_id = any(str(k).isdigit() for k in fv if k != "customFieldValues")
    id_to_name = await _get_deal_custom_field_id_to_name() if has_custom_by_id else {}
    payload = _normalize_field_values(fv, custom_field_id_to_name=id_to_name)
    payload = _normalize_deal_payload(payload)
    payload = await resolve_references("deal", payload, _fetch_deal_fields)
    if not payload:
        raise KylasAPIError("field_values cannot be empty")

    # Extract pipeline/stage info for potential stage-lock fallback
    target_stage_id: Optional[int] = None
    pipeline_id_for_lock: Optional[int] = None
    if isinstance(payload.get("pipeline"), dict):
        pipeline_id_for_lock = payload["pipeline"].get("id")
        stage = payload["pipeline"].get("stage")
        if isinstance(stage, dict):
            target_stage_id = stage.get("id")

    logger.info("Creating deal with fields: %s", list(payload.keys()))
    async with get_client() as client:
        try:
            response = await client.post("/v1/deals", json=payload)
            result = await handle_api_response(response, "Create deal")
            logger.info("Deal created with ID: %s", result.get("id"))
            return result
        except KylasAPIError as e:
            if not _is_stage_lock_error(e) or target_stage_id is None or pipeline_id_for_lock is None:
                raise

    # Stage lock hit — create in first stage then advance sequentially
    logger.info(
        "Stage lock on pipeline %s; creating deal in first stage then advancing to stage %s",
        pipeline_id_for_lock, target_stage_id,
    )
    pipeline_data = await _get_pipeline_details_raw(pipeline_id_for_lock)
    stages = sorted(pipeline_data.get("stages", []), key=lambda s: s.get("position", 0))
    if not stages:
        raise KylasAPIError("Pipeline has no stages; cannot create deal.")

    first_stage = stages[0]
    first_stage_id = first_stage["id"]

    if first_stage_id == target_stage_id:
        # Already targeting stage 1 but got lock error — unexpected, re-raise
        raise KylasAPIError(
            "Sequential stage lock error even when targeting the first stage. "
            "Check pipeline configuration."
        )

    # Build payload with first stage
    first_payload = dict(payload)
    first_payload["pipeline"] = dict(first_payload["pipeline"])
    first_payload["pipeline"]["stage"] = {"id": first_stage_id}
    first_payload["forecastingType"] = first_stage.get("forecastingType", first_payload.get("forecastingType"))

    async with get_client() as client:
        response = await client.post("/v1/deals", json=first_payload)
        deal = await handle_api_response(response, "Create deal (first stage)")

    deal_id = deal["id"]
    logger.info("Deal %s created in first stage %s; advancing to target stage %s", deal_id, first_stage_id, target_stage_id)

    return await _advance_deal_to_stage_sequentially(deal_id, stages, first_stage_id, target_stage_id, deal)


async def update_deal_logic(deal_id: int, field_values: Dict[str, Any]) -> Dict[str, Any]:
    """GET the deal first, merge field_values into it, then PUT the full body. No partial update."""
    deal_id = int(deal_id)
    fv = dict(field_values)
    if not fv:
        raise KylasAPIError("field_values cannot be empty for update.")
    has_custom_by_id = any(str(k).isdigit() for k in fv if k != "customFieldValues")
    id_to_name = await _get_deal_custom_field_id_to_name() if has_custom_by_id else {}
    payload = _normalize_field_values(fv, custom_field_id_to_name=id_to_name)
    if not payload:
        raise KylasAPIError("field_values produced an empty payload.")
    logger.info("Updating deal %s with fields: %s", deal_id, list(payload.keys()))
    async with get_client() as client:
        get_response = await client.get(f"/v1/deals/{deal_id}")
        existing = await handle_api_response(get_response, "Get deal")
        payload = _normalize_deal_payload(payload, existing=existing)
        payload = await resolve_references("deal", payload, _fetch_deal_fields)
        merged = dict(existing)
        for key, value in payload.items():
            if key == "customFieldValues" and isinstance(value, dict):
                merged["customFieldValues"] = {**(merged.get("customFieldValues") or {}), **value}
            elif key in ["contacts", "associatedContacts"] and isinstance(value, list):
                # Handle contact associations: merge with existing associatedContacts
                new_contacts = []
                for contact in value:
                    if isinstance(contact, dict):
                        # Contact object with id and possibly name
                        contact_id = contact.get("id")
                        contact_name = contact.get("name")
                        if contact_id:
                            # If no name provided, fetch it from the API
                            if not contact_name:
                                try:
                                    contact_details = await get_contact_logic(contact_id)
                                    contact_name = f"{contact_details.get('firstName', '')} {contact_details.get('lastName', '')}".strip()
                                except Exception as e:
                                    logger.warning(f"Could not fetch contact {contact_id} details: {e}")
                                    contact_name = f"Contact {contact_id}"
                            new_contacts.append({"id": contact_id, "name": contact_name})
                    elif isinstance(contact, (int, str)):
                        # Just an ID, fetch the contact
                        try:
                            contact_id = int(contact)
                            contact_details = await get_contact_logic(contact_id)
                            contact_name = f"{contact_details.get('firstName', '')} {contact_details.get('lastName', '')}".strip()
                            new_contacts.append({"id": contact_id, "name": contact_name})
                        except Exception as e:
                            logger.warning(f"Could not fetch contact {contact}: {e}")

                # Merge with existing associatedContacts (avoid duplicates by ID)
                existing_contacts = merged.get("associatedContacts", []) or []
                existing_ids = {c.get("id") for c in existing_contacts if isinstance(c, dict)}
                for contact in new_contacts:
                    if contact.get("id") not in existing_ids:
                        existing_contacts.append(contact)
                merged["associatedContacts"] = existing_contacts
            elif key == "products" and isinstance(value, list):
                # Handle products: merge with existing products on the deal
                new_products = []
                for product in value:
                    if isinstance(product, dict) and product.get("id"):
                        # Build product object with defaults for missing fields
                        prod = {
                            "id": product["id"],
                            "name": product.get("name", ""),
                            "quantity": product.get("quantity", 1),
                            "discount": product.get("discount", {"value": 0, "type": "PERCENTAGE"}),
                            "price": product.get("price", {}),
                            "units": product.get("units"),
                            "category": product.get("category"),
                            "hsnSacCode": product.get("hsnSacCode"),
                            "countryOfOrigin": product.get("countryOfOrigin"),
                            "customFieldValues": product.get("customFieldValues", {}),
                        }
                        new_products.append(prod)
                    elif isinstance(product, (int, str)):
                        # Just a product ID — add with quantity 1
                        try:
                            prod_id = int(product)
                            new_products.append({
                                "id": prod_id,
                                "name": "",
                                "quantity": 1,
                                "discount": {"value": 0, "type": "PERCENTAGE"},
                                "price": {},
                                "units": None,
                                "category": None,
                                "hsnSacCode": None,
                                "countryOfOrigin": None,
                                "customFieldValues": {},
                            })
                        except (TypeError, ValueError):
                            logger.warning(f"Invalid product ID: {product}")

                # Merge with existing products (avoid duplicates by ID)
                existing_products = merged.get("products", []) or []
                existing_product_ids = {p.get("id") for p in existing_products if isinstance(p, dict)}
                for prod in new_products:
                    if prod.get("id") not in existing_product_ids:
                        existing_products.append(prod)
                merged["products"] = existing_products
            elif key == "pipelineStage" and isinstance(value, (int, str)):
                # Special handling: pipelineStage should update the existing pipeline's stage ID
                # Also update forecastingType to match the stage's forecastingType
                stage_id = int(value)
                if isinstance(merged.get("pipeline"), dict):
                    pipeline_id = merged["pipeline"].get("id")
                    if not isinstance(merged["pipeline"].get("stage"), dict):
                        merged["pipeline"]["stage"] = {}
                    merged["pipeline"]["stage"]["id"] = stage_id

                    # Fetch pipeline details to get the correct forecastingType for this stage
                    try:
                        if pipeline_id:
                            pipeline_data = await _get_pipeline_details_raw(pipeline_id)
                            for stage in pipeline_data.get("stages", []):
                                if stage.get("id") == stage_id:
                                    forecast_type = stage.get("forecastingType")
                                    if forecast_type:
                                        merged["forecastingType"] = forecast_type
                                    break
                    except Exception as e:
                        logger.warning("Could not fetch forecastingType for stage %s: %s", stage_id, e)
                else:
                    logger.warning("Trying to set pipelineStage but deal has no pipeline object")
                    raise KylasAPIError("Deal has no pipeline; cannot set stage.")
            else:
                merged[key] = value

        # Capture stage-move info before PUT for sequential fallback
        update_target_stage_id: Optional[int] = None
        current_stage_id_for_lock: Optional[int] = None
        pipeline_id_for_lock: Optional[int] = None
        if "pipelineStage" in payload:
            update_target_stage_id = int(payload["pipelineStage"])
            if isinstance(existing.get("pipeline"), dict):
                pipeline_id_for_lock = existing["pipeline"].get("id")
                existing_stage = existing["pipeline"].get("stage")
                if isinstance(existing_stage, dict):
                    current_stage_id_for_lock = existing_stage.get("id")

        try:
            response = await client.put(f"/v1/deals/{deal_id}", json=merged)
            result = await handle_api_response(response, "Update deal")
            logger.info("Deal %s updated", deal_id)
            return result
        except KylasAPIError as e:
            if (
                not _is_stage_lock_error(e)
                or update_target_stage_id is None
                or current_stage_id_for_lock is None
                or pipeline_id_for_lock is None
            ):
                raise

        # Stage lock hit during update — advance sequentially
        logger.info(
            "Stage lock on pipeline %s; advancing deal %s from stage %s to stage %s sequentially",
            pipeline_id_for_lock, deal_id, current_stage_id_for_lock, update_target_stage_id,
        )
        pipeline_data = await _get_pipeline_details_raw(pipeline_id_for_lock)
        stages = sorted(pipeline_data.get("stages", []), key=lambda s: s.get("position", 0))
        return await _advance_deal_to_stage_sequentially(
            deal_id, stages, current_stage_id_for_lock, update_target_stage_id, existing
        )


async def get_deal_logic(deal_id: int) -> Dict[str, Any]:
    """Fetch a single deal by ID (GET /deals/{id}). Returns full deal object."""
    deal_id = int(deal_id)
    async with get_client() as client:
        response = await client.get(f"/v1/deals/{deal_id}")
        return await handle_api_response(response, "Get deal")


def _format_deal_for_display(deal: Dict[str, Any]) -> str:
    """Format a deal object into a readable multi-line string."""
    lines = ["=" * 60, "DEAL DETAILS", "=" * 60]
    lines.append(f"ID: {deal.get('id', '—')}")
    lines.append(f"Name: {deal.get('name', '—')}")
    lines.append(f"Value: {deal.get('value', '—')}")
    lines.append(f"Currency: {deal.get('currency', '—')}")
    lines.append(f"Closing Date: {_epoch_to_iso_utc(deal.get('closingDate', '—'))}")
    # Emails
    emails = deal.get("emails") or []
    if emails:
        for e in emails:
            val = e.get("value", "")
            typ = e.get("type", "")
            prim = " (primary)" if e.get("primary") else ""
            lines.append(f"Email ({typ}): {val}{prim}")
    else:
        lines.append("Email: —")
    # Phones
    phones = deal.get("phoneNumbers") or []
    if phones:
        for p in phones:
            code = p.get("code", "")
            val = p.get("value", "")
            typ = p.get("type", "")
            prim = " (primary)" if p.get("primary") else ""
            lines.append(f"Phone ({typ}): +{code} {val}{prim}")
    else:
        lines.append("Phone: —")
    # Pipeline / Stage
    pipeline = deal.get("pipeline") or {}
    if isinstance(pipeline, dict):
        pl_name = pipeline.get("name", "—")
        stage = pipeline.get("stage") or {}
        stage_name = stage.get("name", "—") if isinstance(stage, dict) else "—"
        lines.append(f"Pipeline: {pl_name}")
        lines.append(f"Stage: {stage_name}")
    else:
        lines.append(f"Pipeline: {pipeline}")
    lines.append(f"Owner ID: {deal.get('ownerId', '—')}")
    lines.append(f"Created At: {_epoch_to_iso_utc(deal.get('createdAt', '—'))}")
    lines.append(f"Updated At: {_epoch_to_iso_utc(deal.get('updatedAt', '—'))}")
    # Products
    products = deal.get("products") or []
    lines.append("")
    if products:
        lines.append(f"Products ({len(products)}):")
        products_total = 0.0
        has_all_totals = True
        for prod in products:
            prod_name = prod.get("name") or prod.get("displayName") or f"ID:{prod.get('id', '?')}"
            qty = prod.get("quantity")
            price_obj = prod.get("price") or {}
            unit_price = price_obj.get("value")
            disc_obj = prod.get("discount") or {}
            disc_val = disc_obj.get("value")
            disc_type = disc_obj.get("type", "")
            # Build display parts
            qty_str = str(qty) if qty is not None else "?"
            price_str = str(unit_price) if unit_price is not None else "?"
            disc_str = f"{disc_val}{'%' if disc_type == 'PERCENTAGE' else ''}" if disc_val is not None else "—"
            # Compute line total
            line_total = None
            if qty is not None and unit_price is not None:
                try:
                    q, p = float(qty), float(unit_price)
                    if disc_val is not None:
                        d = float(disc_val)
                        if disc_type == "PERCENTAGE":
                            line_total = q * p * (1 - d / 100)
                        else:
                            line_total = q * p - d
                    else:
                        line_total = q * p
                    products_total += line_total
                except (TypeError, ValueError):
                    has_all_totals = False
            else:
                has_all_totals = False
            line_total_str = f"{line_total:,.2f}" if line_total is not None else "?"
            lines.append(f"  • {prod_name:<20} qty: {qty_str:<5} unit: {price_str:<10} discount: {disc_str:<10} line total: {line_total_str}")
        if has_all_totals and products:
            lines.append(f"  {'─' * 55}")
            lines.append(f"  Products Total: {products_total:,.2f}")
    else:
        lines.append("Products: —")
    # Custom fields
    custom = deal.get("customFieldValues") or {}
    if custom:
        lines.append("")
        lines.append("Custom fields:")
        for k, v in custom.items():
            lines.append(f"  {k}: {v}")
    lines.append("=" * 60)
    return "\n".join(lines)


@mcp.tool()
async def get_deal(deal_id: int) -> str:
    """
    Get full details of a deal by ID (GET /deals/{id}). Use when the user asks for complete deal info.
    deal_id: The deal ID (e.g. from search_deals or search_deals_by_term results).
    """
    try:
        _reset_api_call_count()
        deal = await get_deal_logic(deal_id)
        return _format_deal_for_display(deal)
    except KylasAPIError as e:
        return f"✗ Failed to get deal: {e.message}\n  Details: {e.response_body}"
    except Exception as e:
        logger.exception("get_deal")
        return f"✗ Unexpected error: {str(e)}"


# ---------------------------------------------------------------------------
# Deal search logic
# ---------------------------------------------------------------------------

def _extract_primary_deal_value(value: Any) -> str:
    """Extract deal value for display."""
    if value is None:
        return "-"
    return str(value)


async def search_deals_logic(
    filters: List[Dict[str, Any]],
    page: int = 0,
    size: int = 20,
    sort: Optional[str] = "createdAt,desc",
) -> str:
    """Search deals with jsonRule; only filterable fields allowed. Uses current user timezone for date/datetime filters."""
    fields_list = await _fetch_deal_fields()
    filterable_map = _get_filterable_fields_map(fields_list)
    if not filterable_map:
        return "No filterable deal fields found for this tenant."
    default_tz = None
    date_field_types = {"DATETIME_PICKER", "DATE", "DATE_PICKER"}
    for f in filters:
        fn = f.get("field")
        if fn and fn in filterable_map and filterable_map[fn].get("type") in date_field_types and not f.get("timeZone"):
            try:
                user = await _fetch_current_user()
                default_tz = user.get("timezone") or DEFAULT_TIMEZONE
            except Exception:
                default_tz = DEFAULT_TIMEZONE
            break
    json_rule, err = _build_deal_search_json_rule(filters, filterable_map, default_timezone=default_tz)
    if err:
        return f"Invalid filters: {err}"
    payload = {
        "fields": ["id", "name", "value", "currency", "closingDate", "ownedBy", "createdAt", "actualValue", "estimatedValue", "associatedContacts", "associatedLeads", "associatedCompanies", "products"],
        "jsonRule": json_rule,
    }
    params = {"page": page, "size": min(size, 100)}
    if sort:
        params["sort"] = sort
    logger.info("Searching deals with %d filter(s)", len(filters))
    async with get_client() as client:
        response = await client.post("/v1/search/deal", params=params, json=payload)
        data = await handle_api_response(response, "Search deals")
    results = data.get("content", data.get("data", []))
    total = data.get("totalElements", data.get("total", len(results)))
    total_pages = data.get("totalPages", 1)
    if not results:
        return f"No deals found matching the filters. (Total in DB: {total})"
    lines = [f"Found {len(results)} deal(s) (page {page + 1} of {total_pages}, total {total})", "-" * 60]
    for deal in results:
        did = deal.get("id", "?")
        name = deal.get("name", "—")
        value = _extract_primary_deal_value(deal.get("value"))
        actual_val = _extract_primary_deal_value(deal.get("actualValue"))
        estimated_val = _extract_primary_deal_value(deal.get("estimatedValue"))
        owner_obj = deal.get("ownedBy", {})
        owner_name = owner_obj.get("name", "—") if isinstance(owner_obj, dict) else "—"
        associated_contacts = deal.get("associatedContacts") or []
        associated_contacts_str = ", ".join(str(cid) for cid in associated_contacts) if associated_contacts else "—"
        products = deal.get("products") or []
        if products:
            prod_names = [p.get("name") or p.get("displayName") or f"ID:{p.get('id','?')}" for p in products]
            products_str = ", ".join(prod_names[:3]) + (" ..." if len(prod_names) > 3 else "")
        else:
            products_str = "—"
        lines.append(f"• ID: {did} | Name: {name} | Owner: {owner_name} | Value: {value} | Products: {products_str} | Contacts: {associated_contacts_str}")
    lines.append("-" * 60)
    return "\n".join(lines)


async def search_deals(
    filters: List[Dict[str, Any]],
    page: int = 0,
    size: int = 20,
    sort: Optional[str] = "createdAt,desc",
) -> str:
    """
    Search/filter deals by specific field criteria. Use this to:
    - Get ALL deals: filters=[{"field":"id","operator":"is_not_null"}]
    - Get deals by field criteria (e.g., value > 50000, status = "Won")
    - Filter by any [FILTERABLE] field from get_deal_field_instructions

    DO NOT use this for keyword/text searches - use search_deals_by_term instead.
    Call get_deal_field_instructions first to get filterable fields and their types.

    **Returned fields include associated entities:**
    - associatedContacts (array of contact IDs)
    - associatedLeads (array of lead IDs)
    - associatedCompanies (array of company IDs)
    These are real IDs that can be used directly in subsequent searches without needing to look them up separately.

    filters: List of filter objects. Each must have:
      - field (str): Field internal/API name (e.g. name, value, dealSource, createdAt).
      - operator (str): One of the allowed operators for that field type (e.g. equal, contains, greater).
      - value: Value to compare. For PICK_LIST/MULTI_PICKLIST use Option ID (number), except
        currency, country, dealSource — use internal name (string).
      - timeZone (str, optional): For date/datetime filters only.
      - type (str, optional): Field type from cheat sheet.
    page: 0-based page (default 0).
    size: Page size, max 100 (default 20).
    sort: Sort e.g. "createdAt,desc" (default).
    """
    try:
        _reset_api_call_count()
        if not filters:
            return "Error: filters list cannot be empty. Provide at least one filter with field, operator, and value."
        return await search_deals_logic(filters, page, size, sort)
    except KylasAPIError as e:
        return f"✗ Search failed: {e.message}\n  Details: {e.response_body}"
    except Exception as e:
        logger.exception("search_deals")
        return f"✗ Unexpected error: {str(e)}"


async def search_deals_by_term_logic(
    search_term: str,
    page: int = 0,
    size: int = 20,
    sort: Optional[str] = "updatedAt,desc",
) -> str:
    """Search deals by a single term across multiple fields via POST /search/deal with multi_field jsonRule."""
    term = (search_term or "").strip()
    if not term:
        return "Error: search_term cannot be empty."
    json_rule = _multi_field_json_rule(term)
    payload = {
        "fields": ["id", "name", "value", "currency", "closingDate", "ownedBy", "createdAt", "actualValue", "estimatedValue"],
        "jsonRule": json_rule,
    }
    params = {"page": page, "size": min(size, 100)}
    if sort:
        params["sort"] = sort
    logger.info("Searching deals by term: %r", term)
    async with get_client() as client:
        response = await client.post("/v1/search/deal", params=params, json=payload)
        data = await handle_api_response(response, "Search deals by term")
    results = data.get("content", data.get("data", []))
    total = data.get("totalElements", data.get("total", len(results)))
    total_pages = data.get("totalPages", 1)
    if not results:
        return f"No deals found matching '{term}'. (Total in DB: {total})"
    lines = [f"Found {len(results)} deal(s) for '{term}' (page {page + 1} of {total_pages}, total {total})", "-" * 60]
    for deal in results:
        did = deal.get("id", "?")
        name = deal.get("name", "—")
        value = _extract_primary_deal_value(deal.get("value"))
        actual_val = _extract_primary_deal_value(deal.get("actualValue"))
        estimated_val = _extract_primary_deal_value(deal.get("estimatedValue"))
        owner_obj = deal.get("ownedBy", {})
        owner_name = owner_obj.get("name", "—") if isinstance(owner_obj, dict) else "—"
        lines.append(f"• ID: {did} | Name: {name} | Owner: {owner_name} | Value: {value} | Actual: {actual_val} | Estimated: {estimated_val}")
    lines.append("-" * 60)
    return "\n".join(lines)


async def search_idle_deals_logic(
    days: int,
    time_zone: Optional[str] = None,
    page: int = 0,
    size: int = 20,
    sort: Optional[str] = "createdAt,desc",
) -> str:
    """
    Find deals with no activity for at least `days` days.
    Uses last-activity = max(updatedAt, latestActivityCreatedAt).
    If time_zone is not provided, uses current user's timezone.
    """
    if time_zone:
        tz = time_zone
    else:
        try:
            user = await _fetch_current_user()
            tz = user.get("timezone") or DEFAULT_TIMEZONE
        except Exception:
            tz = DEFAULT_TIMEZONE
    threshold_iso = _threshold_iso_days_ago(days, tz)
    base = {"operator": "less_or_equal", "value": threshold_iso, "timeZone": tz}
    fields_list = await _fetch_deal_fields()
    filterable_map = _get_filterable_fields_map(fields_list)
    filters = []
    for name in ("updatedAt", "latestActivityCreatedAt"):
        if name in filterable_map:
            filters.append({"field": name, **base})
    if not filters:
        return "Error: Neither 'updatedAt' nor 'latestActivityCreatedAt' is filterable for this tenant. Check build_payload(\"deal.search\")'s tenant_filterable_fields."
    return await search_deals_logic(filters, page=page, size=size, sort=sort)


# ===========================================================================
# COMPANY ENTITY
# ===========================================================================

# ---------------------------------------------------------------------------
# Company idle search helper
# ---------------------------------------------------------------------------

async def search_idle_companies_logic(
    days: int,
    time_zone: Optional[str] = None,
    page: int = 0,
    size: int = 20,
    sort: Optional[str] = "createdAt,desc",
) -> str:
    """
    Find companies with no activity for at least `days` days.
    Uses last-activity = max(updatedAt, latestActivityCreatedAt).
    If time_zone is not provided, uses current user's timezone.
    """
    if time_zone:
        tz = time_zone
    else:
        try:
            user = await _fetch_current_user()
            tz = user.get("timezone") or DEFAULT_TIMEZONE
        except Exception:
            tz = DEFAULT_TIMEZONE
    threshold_iso = _threshold_iso_days_ago(days, tz)
    base = {"operator": "less_or_equal", "value": threshold_iso, "timeZone": tz}
    fields_list = await _fetch_company_fields()
    filterable_map = _get_filterable_fields_map(fields_list)
    filters = []
    for name in ("updatedAt", "latestActivityCreatedAt"):
        if name in filterable_map:
            filters.append({"field": name, **base})
    if not filters:
        return "Error: Neither 'updatedAt' nor 'latestActivityCreatedAt' is filterable for this tenant. Check build_payload(\"company.search\")'s tenant_filterable_fields."
    return await search_companies_logic(filters, page=page, size=size, sort=sort)


# ---------------------------------------------------------------------------
# Company field metadata helpers
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# Company field metadata helpers
# ---------------------------------------------------------------------------

async def _fetch_company_fields() -> List[Dict[str, Any]]:
    """Fetch company field metadata from Kylas API. Returns list of field dicts."""
    async with get_client() as client:
        response = await client.get(
            "/v1/companies/fields",
            params={"page": 0, "size": 100}
        )
        data = await handle_api_response(response, "Fetch company fields")
        if isinstance(data, list):
            fields = data
        elif isinstance(data, dict):
            fields = data.get("data", data.get("content", []))
        else:
            fields = []
        return [f for f in fields if f.get("active", True)]


async def _get_company_custom_field_id_to_name() -> Dict[str, str]:
    """Return mapping of custom field ID (string) -> internal name."""
    fields = await _fetch_company_fields()
    custom = [f for f in fields if not f.get("standard", False)]
    return {str(f["id"]): (f.get("name") or str(f["id"])) for f in custom if f.get("id") is not None}


async def get_company_field_instructions_logic(
    fields_meta: Optional[List[Dict[str, Any]]] = None,
    requested_picklists: Optional[set] = None,
) -> str:
    fields = fields_meta if fields_meta is not None else await _fetch_company_fields()
    standard = [f for f in fields if f.get("standard", False)]
    custom = [f for f in fields if not f.get("standard", False)]
    large_fields = {n.lower() for n in _BUCKET_PICKLIST_RULES.get("company", {}).get("large", set())}
    internal_name_fields = _BUCKET_PICKLIST_RULES.get("company", {}).get("internal_name", set())
    lines = [
        "=" * 60,
        "KYLAS CRM - COMPANY FIELDS CHEAT SHEET",
        "=" * 60,
        "",
        "## STANDARD FIELDS",
        "-" * 40,
    ]
    for f in standard:
        lines.extend(_format_field(f, include_filterable=True, large_fields=large_fields, requested_picklists=requested_picklists, internal_name_fields=internal_name_fields))
    if custom:
        lines.extend(["", "## CUSTOM FIELDS", "-" * 40])
        for f in custom:
            lines.extend(_format_field(f, include_filterable=True, large_fields=large_fields, requested_picklists=requested_picklists, internal_name_fields=internal_name_fields))
    lines.extend(["", "=" * 60, "END OF CHEAT SHEET", "=" * 60])
    return "\n".join(lines)


@mcp.tool()
async def get_company_field_instructions() -> str:
    """
    Get all company fields for the current tenant. CALL THIS FIRST before creating or updating a company.
    Returns a cheat sheet with API names (standard fields), Field IDs (custom fields), and Picklist Option IDs.
    Use this to build field_values for create_company based on what the user wants—do not use static fields.
    """
    try:
        _reset_api_call_count()
        logger.info("Fetching company field instructions")
        result = await get_company_field_instructions_logic()
        return result
    except KylasAPIError as e:
        return f"Error: {e.message}"
    except Exception as e:
        logger.exception("get_company_field_instructions")
        return f"Unexpected error: {str(e)}"


# ---------------------------------------------------------------------------
# Company search rule builder
# ---------------------------------------------------------------------------

def _build_company_search_json_rule(
    filters: List[Dict[str, Any]],
    filterable_map: Dict[str, Dict[str, Any]],
    default_timezone: Optional[str] = None,
) -> Tuple[Dict[str, Any], Optional[str]]:
    """
    Build jsonRule for POST /search/company. Returns (jsonRule, error_message).
    Uses COMPANY_PICKLIST_FIELDS_USE_INTERNAL_NAME for picklist rule_type.
    """
    tz_for_date = default_timezone or DEFAULT_TIMEZONE
    rules = []
    for i, f in enumerate(filters):
        field_name = f.get("field")
        operator = (f.get("operator") or "equal").strip().lower().replace(" ", "_")
        operator = OPERATOR_SYMBOL_MAP.get(operator, operator)
        value = f.get("value")
        field_type_key = (f.get("type") or "TEXT_FIELD").strip().upper().replace(" ", "_")

        if not field_name:
            return {}, f"Filter #{i + 1}: missing 'field'."
        if field_name not in filterable_map:
            return {}, f"Filter #{i + 1}: field '{field_name}' is not filterable or not found. Use only a field listed as [FILTERABLE] in build_payload(\"company.search\")'s tenant_filterable_fields."
        meta = filterable_map[field_name]
        api_type = meta.get("type", "TEXT_FIELD")
        allowed = OPERATOR_MAPPING.get(api_type) or OPERATOR_MAPPING.get("TEXT_FIELD", [])
        if operator not in allowed:
            return {}, f"Filter #{i + 1}: operator '{operator}' not allowed for field '{field_name}' (type {api_type}). Allowed: {', '.join(allowed)}."

        # Company-specific picklist handling
        if api_type in ("PICK_LIST", "MULTI_PICKLIST"):
            rule_type = "string" if field_name in COMPANY_PICKLIST_FIELDS_USE_INTERNAL_NAME else "long"
        else:
            rule_type = _rule_type_for_value(api_type, field_name, value)
        if rule_type in ("long", "double") and value is not None and not isinstance(value, (int, float)):
            try:
                value = float(value) if rule_type == "double" else int(value)
            except (TypeError, ValueError):
                value = value
        # Date/datetime fields: convert date values from user's timezone to UTC
        # e.g. "11th Aug 00:00" in Asia/Calcutta → "10th Aug 18:30" UTC
        if rule_type == "date" and value is not None:
            filter_tz = f.get("timeZone") or tz_for_date
            value = _convert_date_value_to_utc(value, filter_tz)

        is_custom = not meta.get("standard", True)
        rule_field = f"customFieldValues.{field_name}" if is_custom else field_name

        rule = {
            "operator": operator,
            "id": field_name,
            "field": rule_field,
            "type": rule_type,
            "value": value,
            "relatedFieldIds": None,
        }
        if rule_type == "date":
            rule["timeZone"] = f.get("timeZone") or tz_for_date
        rules.append(rule)

    return {"rules": rules, "condition": "AND", "valid": True}, None


# ---------------------------------------------------------------------------
# Company create/update/get logic
# ---------------------------------------------------------------------------

async def create_company_logic(field_values: Dict[str, Any]) -> Dict[str, Any]:
    """Create a company with the given dynamic field_values."""
    fv = dict(field_values)
    has_custom_by_id = any(str(k).isdigit() for k in fv if k != "customFieldValues")
    id_to_name = await _get_company_custom_field_id_to_name() if has_custom_by_id else {}
    payload = _normalize_field_values(fv, custom_field_id_to_name=id_to_name)
    payload = await resolve_references("company", payload, _fetch_company_fields)
    if not payload:
        raise KylasAPIError("field_values cannot be empty")
    logger.info("Creating company with fields: %s", list(payload.keys()))
    async with get_client() as client:
        response = await client.post("/v1/companies", json=payload)
        result = await handle_api_response(response, "Create company")
        logger.info("Company created with ID: %s", result.get("id"))
        return result


async def update_company_logic(company_id: int, field_values: Dict[str, Any]) -> Dict[str, Any]:
    """GET the company first, merge field_values into it, then PUT the full body. No partial update."""
    company_id = int(company_id)
    fv = dict(field_values)
    if not fv:
        raise KylasAPIError("field_values cannot be empty for update.")
    has_custom_by_id = any(str(k).isdigit() for k in fv if k != "customFieldValues")
    id_to_name = await _get_company_custom_field_id_to_name() if has_custom_by_id else {}
    payload = _normalize_field_values(fv, custom_field_id_to_name=id_to_name)
    payload = await resolve_references("company", payload, _fetch_company_fields)
    if not payload:
        raise KylasAPIError("field_values produced an empty payload.")
    logger.info("Updating company %s with fields: %s", company_id, list(payload.keys()))
    async with get_client() as client:
        get_response = await client.get(f"/v1/companies/{company_id}")
        existing = await handle_api_response(get_response, "Get company")
        merged = dict(existing)
        for key, value in payload.items():
            if key == "customFieldValues" and isinstance(value, dict):
                merged["customFieldValues"] = {**(merged.get("customFieldValues") or {}), **value}
            else:
                merged[key] = value
        response = await client.put(f"/v1/companies/{company_id}", json=merged)
        result = await handle_api_response(response, "Update company")
        logger.info("Company %s updated", company_id)
        return result


async def get_company_logic(company_id: int) -> Dict[str, Any]:
    """Fetch a single company by ID (GET /companies/{id}). Returns full company object."""
    company_id = int(company_id)
    async with get_client() as client:
        response = await client.get(f"/v1/companies/{company_id}")
        return await handle_api_response(response, "Get company")


def _format_company_for_display(company: Dict[str, Any]) -> str:
    """Format a company object into a readable multi-line string."""
    lines = ["=" * 60, "COMPANY DETAILS", "=" * 60]
    lines.append(f"ID: {company.get('id', '—')}")
    lines.append(f"Name: {company.get('name', '—')}")
    lines.append(f"Website: {company.get('website', '—')}")
    # Emails
    emails = company.get("emails") or []
    if emails:
        for e in emails:
            val = e.get("value", "")
            typ = e.get("type", "")
            prim = " (primary)" if e.get("primary") else ""
            lines.append(f"Email ({typ}): {val}{prim}")
    else:
        lines.append("Email: —")
    # Phones
    phones = company.get("phoneNumbers") or []
    if phones:
        for p in phones:
            code = p.get("code", "")
            val = p.get("value", "")
            typ = p.get("type", "")
            prim = " (primary)" if p.get("primary") else ""
            lines.append(f"Phone ({typ}): +{code} {val}{prim}")
    else:
        lines.append("Phone: —")
    lines.append(f"Owner ID: {company.get('ownerId', '—')}")
    lines.append(f"Created At: {_epoch_to_iso_utc(company.get('createdAt', '—'))}")
    lines.append(f"Updated At: {_epoch_to_iso_utc(company.get('updatedAt', '—'))}")
    # Custom fields
    custom = company.get("customFieldValues") or {}
    if custom:
        lines.append("")
        lines.append("Custom fields:")
        for k, v in custom.items():
            lines.append(f"  {k}: {v}")
    lines.append("=" * 60)
    return "\n".join(lines)


@mcp.tool()
async def get_company(company_id: int) -> str:
    """
    Get full details of a company by ID (GET /companies/{id}). Use when the user asks for complete company info.
    company_id: The company ID (e.g. from search_companies or search_companies_by_term results).
    """
    try:
        _reset_api_call_count()
        company = await get_company_logic(company_id)
        return _format_company_for_display(company)
    except KylasAPIError as e:
        return f"✗ Failed to get company: {e.message}\n  Details: {e.response_body}"
    except Exception as e:
        logger.exception("get_company")
        return f"✗ Unexpected error: {str(e)}"


# ---------------------------------------------------------------------------
# Company search logic
# ---------------------------------------------------------------------------

async def search_companies_logic(
    filters: List[Dict[str, Any]],
    page: int = 0,
    size: int = 20,
    sort: Optional[str] = "createdAt,desc",
) -> str:
    """Search companies with jsonRule; only filterable fields allowed."""
    fields_list = await _fetch_company_fields()
    filterable_map = _get_filterable_fields_map(fields_list)
    if not filterable_map:
        return "No filterable company fields found for this tenant."
    default_tz = None
    date_field_types = {"DATETIME_PICKER", "DATE", "DATE_PICKER"}
    for f in filters:
        fn = f.get("field")
        if fn and fn in filterable_map and filterable_map[fn].get("type") in date_field_types and not f.get("timeZone"):
            try:
                user = await _fetch_current_user()
                default_tz = user.get("timezone") or DEFAULT_TIMEZONE
            except Exception:
                default_tz = DEFAULT_TIMEZONE
            break
    json_rule, err = _build_company_search_json_rule(filters, filterable_map, default_timezone=default_tz)
    if err:
        return f"Invalid filters: {err}"
    payload = {
        "fields": ["id", "name", "website", "emails", "phoneNumbers", "ownerId", "createdAt"],
        "jsonRule": json_rule,
    }
    params = {"page": page, "size": min(size, 100)}
    if sort:
        params["sort"] = sort
    logger.info("Searching companies with %d filter(s)", len(filters))
    async with get_client() as client:
        response = await client.post("/v1/search/company", params=params, json=payload)
        data = await handle_api_response(response, "Search companies")
    results = data.get("content", data.get("data", []))
    total = data.get("totalElements", data.get("total", len(results)))
    total_pages = data.get("totalPages", 1)
    if not results:
        return f"No companies found matching the filters. (Total in DB: {total})"
    lines = [f"Found {len(results)} company(ies) (page {page + 1} of {total_pages}, total {total})", "-" * 60]
    for company in results:
        cid = company.get("id", "?")
        name = company.get("name", "—")
        website = company.get("website", "—") or "—"
        email = _extract_primary_email(company.get("emails"))
        phone = _extract_primary_phone(company.get("phoneNumbers"))
        lines.append(f"• ID: {cid} | Name: {name} | Website: {website} | Email: {email} | Phone: {phone}")
    lines.append("-" * 60)
    return "\n".join(lines)


# ===========================================================================
# MEETING ENTITY
# ===========================================================================

# ---------------------------------------------------------------------------
# Meeting field metadata helpers
# ---------------------------------------------------------------------------

MEETING_PICKLIST_FIELDS_USE_INTERNAL_NAME = {"status", "medium"}

async def _fetch_meeting_fields() -> List[Dict[str, Any]]:
    """Fetch meeting field metadata from Kylas API. Returns list of field dicts."""
    async with get_client() as client:
        response = await client.get(
            "/v1/meetings/fields",
            params={"custom-only": "false", "page": 0, "size": 100}
        )
        data = await handle_api_response(response, "Fetch meeting fields")
        if isinstance(data, list):
            fields = data
        elif isinstance(data, dict):
            fields = data.get("data", data.get("content", []))
        else:
            fields = []
        return [f for f in fields if f.get("active", True)]


async def _get_meeting_custom_field_id_to_name() -> Dict[str, str]:
    """Return mapping of custom field ID (string) -> internal name."""
    fields = await _fetch_meeting_fields()
    custom = [f for f in fields if not f.get("standard", False)]
    return {str(f["id"]): (f.get("name") or str(f["id"])) for f in custom if f.get("id") is not None}


def _format_meeting_field(
    field: Dict[str, Any],
    large_fields: Optional[set] = None,
    requested_picklists: Optional[set] = None,
) -> List[str]:
    """Format a single meeting field for the cheat sheet."""
    lines = []
    name = field.get("name", "")
    display = field.get("displayName", name)
    field_type = field.get("type", "TEXT_FIELD")
    is_required = field.get("required", False)
    filterable = field.get("filterable", False)
    is_internal = field.get("internal", False)
    is_standard = field.get("standard", True)

    identifier = (f"API name: {name}" if is_standard
                  else f"{name} (customFieldValues; field id {field.get('id', '?')})")
    required_marker = " *REQUIRED*" if is_required else ""
    filterable_marker = " [FILTERABLE]" if filterable else ""
    internal_marker = " (internal)" if is_internal else ""

    lines.append(f"  '{display}' ({identifier}) - Type: {field_type}{required_marker}{filterable_marker}{internal_marker}")

    if field_type in ["ENTITY_PICKLIST", "PICK_LIST", "MULTI_PICKLIST"]:
        picklist = field.get("picklist") or {}
        values = picklist.get("picklistValues") or picklist.get("values", [])
        if values and field_type != "PICK_LIST":
            if name.strip().lower() in (large_fields or set()) and name.strip().lower() not in (requested_picklists or set()):
                # Oversized picklist (e.g. timezone) — build_payload's
                # tenant_fields_reference is this SAME text (it calls this
                # function directly), so there is only one omission rule to
                # keep in sync, driven by the shared _BUCKET_PICKLIST_RULES table.
                lines.append(f"  └─ {len(values)} options omitted to keep this reference compact.")
                lines.append(f"     Call build_payload(id, fields=[\"{name}\"]) to get them. Do NOT guess an option id or name.")
            else:
                # For ENTITY_PICKLIST like status/medium, show internal names
                lines.append("  └─ Options (use internal name):")
                for val in values:
                    if not isinstance(val, dict):
                        continue
                    val_label = val.get("displayName") or val.get("name") or "Unknown"
                    val_name = val.get("name", "")
                    lines.append(f"     • {val_label} (name: '{val_name}')")
    return lines


async def get_meeting_field_instructions_logic(
    fields_meta: Optional[List[Dict[str, Any]]] = None,
    requested_picklists: Optional[set] = None,
) -> str:
    fields = fields_meta if fields_meta is not None else await _fetch_meeting_fields()
    standard = [f for f in fields if f.get("standard", False)]
    custom = [f for f in fields if not f.get("standard", False)]
    large_fields = {n.lower() for n in _BUCKET_PICKLIST_RULES.get("meeting", {}).get("large", set())}
    lines = [
        "=" * 60,
        "KYLAS CRM - MEETING FIELDS CHEAT SHEET",
        "=" * 60,
        "",
        "## STANDARD FIELDS",
        "-" * 40,
    ]
    for f in standard:
        lines.extend(_format_meeting_field(f, large_fields=large_fields, requested_picklists=requested_picklists))
    if custom:
        lines.extend(["", "## CUSTOM FIELDS", "-" * 40])
        for f in custom:
            lines.extend(_format_meeting_field(f, large_fields=large_fields, requested_picklists=requested_picklists))
    lines.extend([
        "",
        "## CREATE MEETING PAYLOAD FORMAT",
        "-" * 40,
        "Required fields: title, from, to, participants (at least one user)",
        "",
        "participants: [{\"id\": <user_id>, \"entity\": \"user\"}]",
        "  - Use lookup_users for users only; use lookup_meeting_related_entity with entity_type='invitee' to resolve users/leads/contacts/external for meetings",
        "  - RULES: Leads/contacts must have a valid email to be an invitee. Deals CANNOT be invitees. If user asks for a deal as invitee, omit it and inform them.",
        "organizer / invitee by name: call lookup_meeting_related_entity with entity_type='invitee' first, then use the matching id + entity",
        "",
        "relatedTo: [{\"id\": <entity_id>, \"entity\": \"lead|contact|deal|company\"}]",
        "  - Links meeting to leads, contacts, deals, or companies",
        "Meeting search: associatedLeads, associatedContacts, associatedDeals, associatedCompanies — is_null / is_not_null or equal <id> (type long). Resolve ids via lookup_meeting_related_entity first.",
        "",
        "timezone: {\"id\": <tz_picklist_id>, \"name\": \"Asia/Calcutta\"}",
        "  - Use timezone picklist ID from field instructions above",
        "",
        "from/to: UTC ISO datetime strings (e.g. \"2024-01-15T08:00:00.000Z\")",
        "  - Convert user's local time to UTC using parse_datetime_to_utc_iso_tool",
        "",
        "allDay: true/false (default false)",
        "",
        "=" * 60,
        "END OF CHEAT SHEET",
        "=" * 60,
    ])
    return "\n".join(lines)


@mcp.tool()
async def get_meeting_field_instructions() -> str:
    """
    Get all meeting fields for the current tenant. CALL THIS FIRST before creating or updating a meeting.
    Returns a cheat sheet with API names, picklist options, and required fields.
    """
    try:
        _reset_api_call_count()
        logger.info("Fetching meeting field instructions")
        result = await get_meeting_field_instructions_logic()
        return result
    except KylasAPIError as e:
        return f"Error: {e.message}"
    except Exception as e:
        logger.exception("get_meeting_field_instructions")
        return f"Unexpected error: {str(e)}"


# ---------------------------------------------------------------------------
# Meeting invitee / organizer lookup (users, leads, contacts, external)
# ---------------------------------------------------------------------------

def _primary_email_from_invitee_row(row: Dict[str, Any]) -> str:
    emails = row.get("emails") or []
    if not emails:
        return "—"
    for e in emails:
        if isinstance(e, dict) and e.get("primary"):
            return str(e.get("value") or "—")
    first = emails[0]
    if isinstance(first, dict):
        return str(first.get("value") or "—")
    return "—"


async def lookup_meeting_invitees_logic(query: str) -> str:
    """
    GET /search/meeting-invitee/lookup?q=<query>
    Returns users, leads, contacts, and external invitees (id, name, entity).
    """
    q = (query or "").strip()
    if not q:
        return (
            "Error: query cannot be empty. Examples: "
            "'key:' for a broad list, 'name:Akshay' if the API supports field:value, "
            "or a partial name string."
        )
    logger.info("Meeting invitee lookup: q=%s", q)
    async with get_client() as client:
        response = await client.get(
            "/v1/search/meeting-invitee/lookup",
            params={"q": q},
        )
        data = await handle_api_response(response, "Meeting invitee lookup")
    if isinstance(data, list):
        rows = data
    elif isinstance(data, dict):
        rows = data.get("content", data.get("data", []))
    else:
        rows = []
    if not rows:
        return f"No meeting invitees found matching '{q}'."
    lines = [
        f"Found {len(rows)} invitee(s) matching '{q}'",
        "-" * 60,
        "Use id + entity when adding participants or resolving organizer (organizer is usually entity=user).",
        "-" * 60,
    ]
    for row in rows:
        if not isinstance(row, dict):
            continue
        rid = row.get("id", "?")
        name = row.get("name", "—")
        entity = row.get("entity", "—")
        email = _primary_email_from_invitee_row(row)
        lines.append(f"  • ID: {rid}  |  Entity: {entity}  |  Name: {name}  |  Email: {email}")
    lines.append("-" * 60)
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Meeting related-entity lookup (resolve IDs before meetings/search filters)
# ---------------------------------------------------------------------------

def _meeting_lookup_rows_from_response(data: Any) -> List[Dict[str, Any]]:
    if isinstance(data, list):
        return [r for r in data if isinstance(r, dict)]
    if isinstance(data, dict):
        inner = data.get("content", data.get("data", []))
        if isinstance(inner, list):
            return [r for r in inner if isinstance(r, dict)]
    return []


def _format_meeting_entity_lookup_result(label: str, q: str, rows: List[Dict[str, Any]]) -> str:
    if not rows:
        return f"No {label} found matching lookup query '{q}'."
    lines = [
        f"Found {len(rows)} {label} matching '{q}' (use id in search_meetings filter associatedLeads / associatedContacts / associatedDeals / associatedCompanies)",
        "-" * 60,
    ]
    for row in rows:
        rid = row.get("id", "?")
        name = row.get("name") or row.get("displayName") or "—"
        extra = _primary_email_from_invitee_row(row)
        if extra != "—":
            lines.append(f"  • ID: {rid}  |  Name: {name}  |  Email: {extra}")
        else:
            lines.append(f"  • ID: {rid}  |  Name: {name}")
    lines.append("-" * 60)
    return "\n".join(lines)


async def lookup_leads_for_meeting_logic(query: str) -> str:
    """GET /search/lead/lookup?q= — meeting context (same as Kylas web)."""
    q = (query or "firstName:").strip() or "firstName:"
    logger.info("Meeting lead lookup: q=%s", q)
    async with get_client() as client:
        response = await client.get("/v1/search/lead/lookup", params={"q": q})
        data = await handle_api_response(response, "Lookup leads for meeting")
    rows = _meeting_lookup_rows_from_response(data)
    return _format_meeting_entity_lookup_result("lead(s)", q, rows)


async def lookup_contacts_for_meeting_logic(query: str) -> str:
    """GET /search/contact/lookup?q= — meeting context."""
    q = (query or "firstName:").strip() or "firstName:"
    logger.info("Meeting contact lookup: q=%s", q)
    async with get_client() as client:
        response = await client.get("/v1/search/contact/lookup", params={"q": q})
        data = await handle_api_response(response, "Lookup contacts for meeting")
    rows = _meeting_lookup_rows_from_response(data)
    return _format_meeting_entity_lookup_result("contact(s)", q, rows)


async def lookup_deals_for_meeting_logic(query: str) -> str:
    """GET /search/deal/lookup?q= — meeting context."""
    q = (query or "name:").strip() or "name:"
    logger.info("Meeting deal lookup: q=%s", q)
    async with get_client() as client:
        response = await client.get("/v1/search/deal/lookup", params={"q": q})
        data = await handle_api_response(response, "Lookup deals for meeting")
    rows = _meeting_lookup_rows_from_response(data)
    return _format_meeting_entity_lookup_result("deal(s)", q, rows)


async def lookup_companies_for_meeting_logic(query: str) -> str:
    """GET /companies/lookup?view=meeting&q= — meeting context."""
    q = (query or "comp:").strip() or "comp:"
    logger.info("Meeting company lookup: q=%s", q)
    async with get_client() as client:
        response = await client.get("/v1/companies/lookup", params={"view": "meeting", "q": q})
        data = await handle_api_response(response, "Lookup companies for meeting")
    rows = _meeting_lookup_rows_from_response(data)
    return _format_meeting_entity_lookup_result("compan(y/ies)", q, rows)


# ---------------------------------------------------------------------------
# Meeting search rule builder
# ---------------------------------------------------------------------------

# POST /meetings/search supports these fields even when GET /meetings/fields omits them from metadata.
_MEETING_SEARCH_SYNTHETIC_FILTERABLE: Dict[str, Dict[str, Any]] = {
    "associatedLeads": {"type": "LOOK_UP", "standard": True},
    "associatedContacts": {"type": "LOOK_UP", "standard": True},
    "associatedDeals": {"type": "LOOK_UP", "standard": True},
    "associatedCompanies": {"type": "LOOK_UP", "standard": True},
    "participants": {"type": "PARTICIPANTS_LOOKUP", "standard": True},
}


def _build_meeting_search_json_rule(
    filters: List[Dict[str, Any]],
    filterable_map: Dict[str, Dict[str, Any]],
    default_timezone: Optional[str] = None,
) -> Tuple[Dict[str, Any], Optional[str]]:
    """
    Build jsonRule for POST /meetings/search. Returns (jsonRule, error_message).
    Uses MEETING_PICKLIST_FIELDS_USE_INTERNAL_NAME for picklist rule_type.
    """
    tz_for_date = default_timezone or DEFAULT_TIMEZONE
    rules = []
    for i, f in enumerate(filters):
        field_name = f.get("field")
        if field_name == "scheduledAt":
            field_name = "from"
        operator = (f.get("operator") or "equal").strip().lower().replace(" ", "_")
        operator = OPERATOR_SYMBOL_MAP.get(operator, operator)
        value = f.get("value")

        if not field_name:
            return {}, f"Filter #{i + 1}: missing 'field'."
        if field_name in _MEETING_SEARCH_SYNTHETIC_FILTERABLE:
            meta = dict(_MEETING_SEARCH_SYNTHETIC_FILTERABLE[field_name])
        elif field_name in filterable_map:
            meta = filterable_map[field_name]
        else:
            return {}, (
                f"Filter #{i + 1}: field '{field_name}' is not filterable or not found. "
                "Use a field listed as [FILTERABLE] in build_payload(\"meeting.search\")'s tenant_filterable_fields, "
                "or synthetic meeting fields: "
                "associatedLeads, associatedContacts, associatedDeals, associatedCompanies (LOOK_UP; equal / is_null / is_not_null)."
            )
        api_type = meta.get("type", "TEXT_FIELD")
        allowed = OPERATOR_MAPPING.get(api_type) or OPERATOR_MAPPING.get("TEXT_FIELD", [])
        if operator not in allowed:
            return {}, f"Filter #{i + 1}: operator '{operator}' not allowed for field '{field_name}' (type {api_type}). Allowed: {', '.join(allowed)}."

        # Meeting-specific picklist handling
        if api_type in ("PICK_LIST", "MULTI_PICKLIST", "ENTITY_PICKLIST"):
            rule_type = "string" if field_name in MEETING_PICKLIST_FIELDS_USE_INTERNAL_NAME else "long"
        else:
            rule_type = _rule_type_for_value(api_type, field_name, value)
        if rule_type in ("long", "double") and value is not None and not isinstance(value, (int, float)):
            try:
                value = float(value) if rule_type == "double" else int(value)
            except (TypeError, ValueError):
                value = value
        # Date/datetime fields: convert date values from user's timezone to UTC
        # e.g. "11th Aug 00:00" in Asia/Calcutta → "10th Aug 18:30" UTC
        if rule_type == "date" and value is not None:
            filter_tz = f.get("timeZone") or tz_for_date
            value = _convert_date_value_to_utc(value, filter_tz)

        is_custom = not meta.get("standard", True)
        rule_field = f"customFieldValues.{field_name}" if is_custom else field_name

        rule = {
            "operator": operator,
            "id": field_name,
            "field": rule_field,
            "type": rule_type,
            "value": value,
            "relatedFieldIds": None,
        }
        if rule_type == "date":
            rule["timeZone"] = f.get("timeZone") or tz_for_date
        rules.append(rule)

    return {"rules": rules, "condition": "AND", "valid": True}, None


# ---------------------------------------------------------------------------
# Meeting create/update/get logic
# ---------------------------------------------------------------------------

async def create_meeting_logic(field_values: Dict[str, Any]) -> Dict[str, Any]:
    """Create a meeting with the given field_values."""
    payload = dict(field_values)
    payload = await resolve_references("meeting", payload, _fetch_meeting_fields)
    if not payload:
        raise KylasAPIError("field_values cannot be empty")
    # Ensure required fields
    if not payload.get("title"):
        raise KylasAPIError("title is required for creating a meeting")
    if not payload.get("from"):
        raise KylasAPIError("'from' datetime is required for creating a meeting")
    if not payload.get("to"):
        raise KylasAPIError("'to' datetime is required for creating a meeting")
    if not payload.get("participants"):
        raise KylasAPIError("participants is required (at least one user). Use [{\"id\": <user_id>, \"entity\": \"user\"}]")
        
    # Strip deals from participants
    if "participants" in payload and isinstance(payload["participants"], list):
        filtered_participants = [p for p in payload["participants"] if p.get("entity") != "deal"]
        if not filtered_participants:
            raise KylasAPIError("participants is required and cannot be a deal. Deals cannot be invitees.")
        payload["participants"] = filtered_participants

    logger.info("Creating meeting: %s", payload.get("title", ""))
    async with get_client() as client:
        response = await client.post("/v1/meetings", json=payload)
        result = await handle_api_response(response, "Create meeting")
        logger.info("Meeting created with ID: %s", result.get("id"))
        return result


async def update_meeting_logic(meeting_id: int, field_values: Dict[str, Any]) -> Dict[str, Any]:
    """GET the meeting first, merge field_values into it, then PUT the full body."""
    meeting_id = int(meeting_id)
    fv = dict(field_values)
    fv = await resolve_references("meeting", fv, _fetch_meeting_fields)
    if not fv:
        raise KylasAPIError("field_values cannot be empty for update.")
    logger.info("Updating meeting %s with fields: %s", meeting_id, list(fv.keys()))
    async with get_client() as client:
        get_response = await client.get(f"/v1/meetings/{meeting_id}")
        existing = await handle_api_response(get_response, "Get meeting")
        merged = dict(existing)
        for key, value in fv.items():
            if key == "participants" and isinstance(value, list):
                # Merge participants, avoid duplicates by (id, entity)
                existing_participants = merged.get("participants", []) or []
                existing_keys = {(p.get("id"), p.get("entity")) for p in existing_participants if isinstance(p, dict)}
                for p in value:
                    if isinstance(p, dict) and p.get("entity") != "deal" and (p.get("id"), p.get("entity")) not in existing_keys:
                        existing_participants.append(p)
                merged["participants"] = existing_participants
            elif key == "relatedTo" and isinstance(value, list):
                # Merge relatedTo, avoid duplicates by (id, entity)
                existing_related = merged.get("relatedTo", []) or []
                existing_keys = {(r.get("id"), r.get("entity")) for r in existing_related if isinstance(r, dict)}
                for r in value:
                    if isinstance(r, dict) and (r.get("id"), r.get("entity")) not in existing_keys:
                        existing_related.append(r)
                merged["relatedTo"] = existing_related
            elif key == "customFieldValues" and isinstance(value, dict):
                merged["customFieldValues"] = {**(merged.get("customFieldValues") or {}), **value}
            else:
                merged[key] = value
        response = await client.put(f"/v1/meetings/{meeting_id}", json=merged)
        result = await handle_api_response(response, "Update meeting")
        logger.info("Meeting %s updated", meeting_id)
        return result


async def get_meeting_logic(meeting_id: int) -> Dict[str, Any]:
    """Fetch a single meeting by ID (GET /meetings/{id})."""
    meeting_id = int(meeting_id)
    async with get_client() as client:
        response = await client.get(f"/v1/meetings/{meeting_id}")
        return await handle_api_response(response, "Get meeting")


def _format_meeting_for_display(meeting: Dict[str, Any]) -> str:
    """Format a meeting object into a readable multi-line string."""
    lines = ["=" * 60, "MEETING DETAILS", "=" * 60]
    lines.append(f"ID: {meeting.get('id', '—')}")
    lines.append(f"Title: {meeting.get('title', '—')}")
    lines.append(f"Status: {meeting.get('status', '—')}")
    lines.append(f"From: {_epoch_to_iso_utc(meeting.get('from', '—'))}")
    lines.append(f"To: {_epoch_to_iso_utc(meeting.get('to', '—'))}")
    lines.append(f"All Day: {meeting.get('allDay', False)}")
    lines.append(f"Location: {meeting.get('location', '—')}")
    lines.append(f"Description: {meeting.get('description', '—')}")
    # Medium
    medium = meeting.get("medium")
    if isinstance(medium, dict):
        lines.append(f"Medium: {medium.get('displayName', medium.get('name', '—'))}")
    elif medium:
        lines.append(f"Medium: {medium}")
    # Provider Link
    provider_link = meeting.get("providerLink")
    if provider_link:
        lines.append(f"Joining Link: {provider_link}")
    # Timezone
    tz = meeting.get("timezone") or {}
    if isinstance(tz, dict):
        lines.append(f"Timezone: {tz.get('name', '—')}")
    # Owner
    owner = meeting.get("owner") or {}
    if isinstance(owner, dict):
        lines.append(f"Owner: {owner.get('name', '—')} (ID: {owner.get('id', '—')})")
    # Participants
    participants = meeting.get("participants") or []
    if participants:
        lines.append("Participants:")
        for p in participants:
            if isinstance(p, dict):
                pname = p.get("name", "—")
                pemail = p.get("email", "")
                pentity = p.get("entity", "")
                rsvp = p.get("rsvpResponse", "—")
                lines.append(f"  • {pname} ({pentity}) - {pemail} [RSVP: {rsvp}]")
    # Related To
    related = meeting.get("relatedTo") or []
    if related:
        lines.append("Related To:")
        for r in related:
            if isinstance(r, dict):
                rname = r.get("name", "—")
                rentity = r.get("entity", "")
                rid = r.get("id", "—")
                lines.append(f"  • {rname} ({rentity}, ID: {rid})")
    # Metadata
    lines.append(f"Created By: {(meeting.get('createdBy') or {}).get('name', '—')}")
    lines.append(f"Created At: {_epoch_to_iso_utc(meeting.get('createdAt', '—'))}")
    lines.append(f"Updated At: {_epoch_to_iso_utc(meeting.get('updatedAt', '—'))}")
    # Custom fields
    custom = meeting.get("customFieldValues") or {}
    if custom:
        lines.append("")
        lines.append("Custom fields:")
        for k, v in custom.items():
            lines.append(f"  {k}: {v}")
    lines.append("=" * 60)
    return "\n".join(lines)


@mcp.tool()
async def get_meeting(meeting_id: int) -> str:
    """
    Get full details of a meeting by ID (GET /meetings/{id}).
    meeting_id: The meeting ID.
    """
    try:
        _reset_api_call_count()
        meeting = await get_meeting_logic(meeting_id)
        return _format_meeting_for_display(meeting)
    except KylasAPIError as e:
        return f"✗ Failed to get meeting: {e.message}\n  Details: {e.response_body}"
    except Exception as e:
        logger.exception("get_meeting")
        return f"✗ Unexpected error: {str(e)}"


# ---------------------------------------------------------------------------
# Meeting cancel and delete
# ---------------------------------------------------------------------------

@mcp.tool()
async def cancel_meeting(meeting_id: int) -> str:
    """
    Cancel a scheduled meeting. Changes the meeting status to 'cancelled'.
    meeting_id: The meeting ID to cancel.
    """
    try:
        _reset_api_call_count()
        meeting_id = int(meeting_id)
        logger.info("Cancelling meeting %s", meeting_id)
        async with get_client() as client:
            # First get the meeting, then POST to cancel
            get_response = await client.get(f"/v1/meetings/{meeting_id}")
            existing = await handle_api_response(get_response, "Get meeting")
            response = await client.post(f"/v1/meetings/{meeting_id}/cancel", json=existing)
            await handle_api_response(response, "Cancel meeting")
            return f"✓ Meeting {meeting_id} cancelled successfully."
    except KylasAPIError as e:
        return f"✗ Failed to cancel meeting: {e.message}\n  Details: {e.response_body}"
    except Exception as e:
        logger.exception("cancel_meeting")
        return f"✗ Unexpected error: {str(e)}"


@mcp.tool()
async def delete_meeting(meeting_id: int) -> str:
    """
    Permanently delete a meeting. This action cannot be undone.
    meeting_id: The meeting ID to delete.
    """
    try:
        _reset_api_call_count()
        meeting_id = int(meeting_id)
        logger.info("Deleting meeting %s", meeting_id)
        async with get_client() as client:
            response = await client.delete(f"/v1/meetings/{meeting_id}")
            await handle_api_response(response, "Delete meeting")
            return f"✓ Meeting {meeting_id} deleted successfully."
    except KylasAPIError as e:
        return f"✗ Failed to delete meeting: {e.message}\n  Details: {e.response_body}"
    except Exception as e:
        logger.exception("delete_meeting")
        return f"✗ Unexpected error: {str(e)}"


# ---------------------------------------------------------------------------
# Meeting search logic
# ---------------------------------------------------------------------------

# Unfiltered list matches Kylas web: POST /meetings/search with empty rules (not jsonRule null).
_MEETING_SEARCH_JSON_RULE_ALL: Dict[str, Any] = {"condition": "AND", "rules": [], "valid": True}

# Meetings API only supports a limited set of sortable fields (e.g. 'from', 'createdAt').
# LLMs and the generic search dispatcher often send unsupported sort fields like
# 'updatedAt' or 'scheduledAt', causing 422 errors. This map normalizes them.
_MEETING_SORT_FIELD_ALIASES: Dict[str, str] = {
    "scheduledAt": "from",
    "updatedAt": "from",
    "startTime": "from",
    "startDate": "from",
}


def _normalize_meeting_sort(sort: Optional[str]) -> str:
    """Normalize meeting sort parameter: map unsupported fields to valid ones."""
    if not sort or not isinstance(sort, str):
        return "from,desc"
    parts = sort.split(",", 1)
    field = parts[0].strip()
    direction = parts[1].strip() if len(parts) > 1 else "desc"
    field = _MEETING_SORT_FIELD_ALIASES.get(field, field)
    return f"{field},{direction}"


def _meetings_search_api_page(page_zero_based: int) -> int:
    """POST /meetings/search uses 1-based page; tools stay 0-based."""
    return int(page_zero_based) + 1


def _format_meeting_summary_line(m: Dict[str, Any]) -> str:
    """Format a meeting object into a concise 1-line summary including owner, organizer, and conductor details."""
    mid = m.get("id", "?")
    title = m.get("title", "—")
    status = m.get("status", "—")
    from_dt = _epoch_to_iso_utc(m.get("from", "—"))
    to_dt = _epoch_to_iso_utc(m.get("to", "—"))
    location = m.get("location") or "—"
    
    # Extract owner
    owner_val = m.get("owner")
    owner_name = "—"
    if isinstance(owner_val, dict):
        owner_name = owner_val.get("name") or str(owner_val.get("id", "—"))
    elif owner_val:
        owner_name = str(owner_val)
        
    # Extract organizer
    organizer_val = m.get("organizer")
    org_name = "—"
    if isinstance(organizer_val, dict):
        org_name = organizer_val.get("name") or organizer_val.get("email") or str(organizer_val.get("id", "—"))
    elif organizer_val:
        org_name = str(organizer_val)
        
    # Extract conductedBy
    conducted_val = m.get("conductedBy")
    conducted_name = "—"
    if isinstance(conducted_val, dict):
        conducted_name = conducted_val.get("name") or str(conducted_val.get("id", "—"))
    elif conducted_val:
        conducted_name = str(conducted_val)
        
    return f"• ID: {mid} | Title: {title} | Status: {status} | From: {from_dt} | To: {to_dt} | Location: {location} | Owner: {owner_name} | Organizer: {org_name} | Conducted By: {conducted_name}"


async def search_meetings_logic(
    filters: List[Dict[str, Any]],
    page: int = 0,
    size: int = 20,
    sort: Optional[str] = "from,desc",
) -> str:
    """Search meetings with jsonRule; only filterable fields allowed."""
    fields_list = await _fetch_meeting_fields()
    filterable_map = _get_filterable_fields_map(fields_list)
    if not filterable_map:
        return "No filterable meeting fields found for this tenant."
    default_tz = None
    date_field_types = {"DATETIME_PICKER", "DATE", "DATE_PICKER"}
    for f in filters:
        fn = f.get("field")
        if fn and fn in filterable_map and filterable_map[fn].get("type") in date_field_types and not f.get("timeZone"):
            try:
                user = await _fetch_current_user()
                default_tz = user.get("timezone") or DEFAULT_TIMEZONE
            except Exception:
                default_tz = DEFAULT_TIMEZONE
            break
    json_rule, err = _build_meeting_search_json_rule(filters, filterable_map, default_timezone=default_tz)
    if err:
        return f"Invalid filters: {err}"
    payload = {"jsonRule": json_rule}
    sort = _normalize_meeting_sort(sort)
    params = {"page": _meetings_search_api_page(page), "size": min(size, 500), "sort": sort}
    logger.info("Searching meetings with %d filter(s)", len(filters))
    async with get_client() as client:
        response = await client.post("/v1/meetings/search", params=params, json=payload)
        data = await handle_api_response(response, "Search meetings")
    results = data.get("content", data.get("data", []))
    total = data.get("totalElements", data.get("total", len(results)))
    total_pages = data.get("totalPages", 1)
    if not results:
        return f"No meetings found matching the filters. (Total in DB: {total})"
    lines = [f"Found {len(results)} meeting(s) (page {page + 1} of {total_pages}, total {total})", "-" * 60]
    for m in results:
        lines.append(_format_meeting_summary_line(m))
    lines.append("-" * 60)
    return "\n".join(lines)


@mcp.tool()
async def lookup_meeting_related_entity(entity_type: str, query: str = "") -> str:
    """
    Look up related entities or invitees for meeting association / search filters.
    
    Call this FIRST when the user wants meetings linked to a specific entity or person by name.
    
    entity_type (str): One of "lead", "contact", "deal", "company", or "invitee".
      - For lead/contact/deal/company, use the returned ID with search_meetings on field:
        associatedLeads, associatedContacts, associatedDeals, associatedCompanies.
      - For invitee, use the FULL RETURNED OBJECT (e.g., {"id": 123, "entity": "lead", "name": "...", "emails": [...]})
        with search_meetings on the `participants` field with operator `in`.
    
    query (str): Lookup search string (e.g., "firstName:John" or "comp:Acme"). Leave empty for default.
    """
    try:
        _reset_api_call_count()
        entity_type = entity_type.strip().lower()
        if entity_type == "lead":
            return await lookup_leads_for_meeting_logic(query or "firstName:")
        elif entity_type == "contact":
            return await lookup_contacts_for_meeting_logic(query or "firstName:")
        elif entity_type == "deal":
            return await lookup_deals_for_meeting_logic(query or "name:")
        elif entity_type == "company":
            return await lookup_companies_for_meeting_logic(query or "comp:")
        elif entity_type == "invitee":
            return await lookup_meeting_invitees_logic(query)
        else:
            return f"Error: Unsupported entity_type '{entity_type}'. Must be lead, contact, deal, company, or invitee."
    except KylasAPIError as e:
        return f"Error: {e.message}\n  Details: {e.response_body}"
    except Exception as e:
        logger.exception("lookup_meeting_related_entity")
        return f"Unexpected error: {str(e)}"

async def search_meetings(
    filters: List[Dict[str, Any]],
    page: int = 0,
    size: int = 20,
    sort: Optional[str] = "from,desc",
) -> str:
    """
    Search/filter meetings. Use [FILTERABLE] from get_meeting_field_instructions, plus synthetic fields:
    associatedLeads, associatedContacts, associatedDeals, associatedCompanies (long; equal / is_null / is_not_null),
    and participants (participants_lookup; in / not_in).
    
    Resolve entity ids or participant objects with lookup_meeting_related_entity before filtering.
    For `participants`, value MUST be a list containing the full participant object from lookup_meeting_related_entity.

    filters: List of filter objects. Each must have:
      - field (str): e.g. title, status, from, owner, associatedLeads, participants.
      - operator (str): e.g. equal, contains, in.
      - value: For status use internal name. For associated* equal, numeric id. For participants, list of full objects.
      - timeZone (str, optional): For date/datetime filters.
    page: 0-based page (default 0).
    size: Page size, max 500 (default 20).
    sort: Sort e.g. "from,desc" (default).
    """
    try:
        _reset_api_call_count()
        if not filters:
            return "Error: filters list cannot be empty."
        return await search_meetings_logic(filters, page, size, sort)
    except KylasAPIError as e:
        return f"✗ Search failed: {e.message}\n  Details: {e.response_body}"
    except Exception as e:
        logger.exception("search_meetings")
        return f"✗ Unexpected error: {str(e)}"


# ===========================================================================
# CALL LOG ENTITY
# ===========================================================================

# ---------------------------------------------------------------------------
# Call Log field metadata helpers
# ---------------------------------------------------------------------------

CALL_LOG_PICKLIST_FIELDS_USE_INTERNAL_NAME = {"outcome", "callType", "overallSentiment", "callDisposition", "customerEmotion"}


async def _fetch_call_log_fields() -> List[Dict[str, Any]]:
    """Fetch call log field metadata from Kylas API."""
    async with get_client() as client:
        response = await client.get(
            "/v1/call-logs/fields",
            params={"custom-only": "false", "page": 0, "size": 100}
        )
        data = await handle_api_response(response, "Fetch call log fields")
        if isinstance(data, list):
            fields = data
        elif isinstance(data, dict):
            fields = data.get("data", data.get("content", []))
        else:
            fields = []
        return [f for f in fields if f.get("active", True)]


async def get_call_log_field_instructions_logic(
    fields_meta: Optional[List[Dict[str, Any]]] = None,
    requested_picklists: Optional[set] = None,
) -> str:
    fields = fields_meta if fields_meta is not None else await _fetch_call_log_fields()
    standard = [f for f in fields if f.get("standard", False)]
    custom = [f for f in fields if not f.get("standard", False)]
    large_fields = {n.lower() for n in _BUCKET_PICKLIST_RULES.get("call_log", {}).get("large", set())}
    lines = [
        "=" * 60,
        "KYLAS CRM - CALL LOG FIELDS CHEAT SHEET",
        "=" * 60,
        "",
        "## STANDARD FIELDS",
        "-" * 40,
    ]
    for f in standard:
        lines.extend(_format_meeting_field(f, large_fields=large_fields, requested_picklists=requested_picklists))
    if custom:
        lines.extend(["", "## CUSTOM FIELDS", "-" * 40])
        for f in custom:
            lines.extend(_format_meeting_field(f, large_fields=large_fields, requested_picklists=requested_picklists))
    lines.extend([
        "",
        "## CREATE CALL LOG PAYLOAD FORMAT",
        "-" * 40,
        "Required: outcome, startTime, phoneNumber, callType",
        "",
        "outcome: 'connected', 'rejected', 'busy', 'no_answer', 'missed_call', 'in_progress'",
        "callType: 'incoming' or 'outgoing'",
        "startTime: UTC ISO datetime (e.g. '2024-01-15T08:00:00.000Z')",
        "phoneNumber: phone number string (e.g. '9618488578')",
        "duration: call duration in seconds (e.g. 420)",
        "",
        "relatedTo: {\"id\": <entity_id>, \"entity\": \"lead|contact|deal\", \"phoneNumber\": \"...\"}",
        "  - Links call log to a lead, contact, or deal",
        "",
        "associatedTo (optional, for deal calls): [{\"id\": <contact_id>, \"entity\": \"contact\", \"phoneNumber\": \"...\"}]",
        "  - Associate a contact when logging a call on a deal",
        "",
        "notes (optional): [{\"description\": \"Note text\"}]",
        "",
        "callRecording (optional): {\"url\": \"https://...\", \"fileName\": \"call.mp3\", \"data\": \"\"}",
        "",
        "=" * 60,
        "END OF CHEAT SHEET",
        "=" * 60,
    ])
    return "\n".join(lines)


@mcp.tool()
async def get_call_log_field_instructions() -> str:
    """
    Get all call log fields for the current tenant. CALL THIS FIRST before creating a call log.
    Returns a cheat sheet with field names, outcome/callType options, and payload format.
    """
    try:
        _reset_api_call_count()
        logger.info("Fetching call log field instructions")
        result = await get_call_log_field_instructions_logic()
        return result
    except KylasAPIError as e:
        return f"Error: {e.message}"
    except Exception as e:
        logger.exception("get_call_log_field_instructions")
        return f"Unexpected error: {str(e)}"


# ---------------------------------------------------------------------------
# Call Log create/update/get logic
# ---------------------------------------------------------------------------

async def create_call_log_logic(field_values: Dict[str, Any]) -> Dict[str, Any]:
    """Create a call log with the given field_values."""
    payload = dict(field_values)
    payload = await resolve_references("call_log", payload, _fetch_call_log_fields)
    if not payload:
        raise KylasAPIError("field_values cannot be empty")
    if not payload.get("outcome"):
        raise KylasAPIError("outcome is required (e.g. 'connected', 'rejected', 'busy', 'no_answer', 'missed_call')")
    if not payload.get("startTime"):
        raise KylasAPIError("startTime is required (UTC ISO datetime)")
    if not payload.get("phoneNumber"):
        raise KylasAPIError("phoneNumber is required")
    if not payload.get("callType"):
        raise KylasAPIError("callType is required ('incoming' or 'outgoing')")
    if not payload.get("relatedTo"):
        raise KylasAPIError("relatedTo is required — specify which entity this call is for: {\"id\": <id>, \"entity\": \"lead|contact|deal\", \"phoneNumber\": \"...\"}")

    # sd-call reads the number from relatedTo only (a top-level phoneNumber is
    # dropped, and the create fails 422 02003001), so carry it over when missing.
    related = payload["relatedTo"]
    for item in related if isinstance(related, list) else [related]:
        if isinstance(item, dict) and not item.get("phoneNumber") and not item.get("phoneId"):
            item["phoneNumber"] = payload["phoneNumber"]

    first = related[0] if isinstance(related, list) and related else related
    logger.info("Creating call log: %s on %s", payload.get("callType"),
                first.get("entity", "?") if isinstance(first, dict) else "?")
    async with get_client() as client:
        response = await client.post("/v1/call-logs/", json=payload)
        result = await handle_api_response(response, "Create call log")
        logger.info("Call log created with ID: %s", result.get("id"))
        return result


async def update_call_log_logic(call_log_id: int, field_values: Dict[str, Any]) -> Dict[str, Any]:
    """Update a call log via PUT (full replace)."""
    call_log_id = int(call_log_id)
    fv = dict(field_values)
    fv = await resolve_references("call_log", fv, _fetch_call_log_fields)
    if not fv:
        raise KylasAPIError("field_values cannot be empty for update.")
    logger.info("Updating call log %s", call_log_id)
    async with get_client() as client:
        response = await client.put(f"/v1/call-logs/{call_log_id}", json=fv)
        result = await handle_api_response(response, "Update call log")
        logger.info("Call log %s updated", call_log_id)
        return result


def _format_call_log_for_display(log: Dict[str, Any]) -> str:
    """Format a call log object into a readable multi-line string."""
    lines = ["=" * 60, "CALL LOG DETAILS", "=" * 60]
    lines.append(f"ID: {log.get('id', '—')}")
    lines.append(f"Call Type: {log.get('callType', '—')}")
    lines.append(f"Outcome: {log.get('outcome', '—')}")
    lines.append(f"Phone Number: {log.get('phoneNumber', '—')}")
    lines.append(f"Start Time: {_epoch_to_iso_utc(log.get('startTime', '—'))}")
    lines.append(f"Duration: {log.get('duration', '—')} seconds")
    # Related To
    related = log.get("relatedTo") or {}
    if isinstance(related, dict):
        lines.append(f"Related To: {related.get('name', '—')} ({related.get('entity', '—')}, ID: {related.get('id', '—')})")
    # Associated To
    associated = log.get("associatedTo") or []
    if associated:
        lines.append("Associated To:")
        for a in associated:
            if isinstance(a, dict):
                lines.append(f"  • {a.get('name', '—')} ({a.get('entity', '—')}, ID: {a.get('id', '—')})")
    # Notes
    notes = log.get("notes") or []
    if notes:
        lines.append("Notes:")
        for n in notes:
            if isinstance(n, dict):
                lines.append(f"  • {n.get('description', '—')}")
    # Call Recording
    recording = log.get("callRecording") or {}
    if isinstance(recording, dict) and recording.get("url"):
        lines.append(f"Recording: {recording.get('fileName', '—')} — {recording.get('url', '—')}")
    # Call Summary & Sentiment
    summary = log.get("callSummary")
    if summary:
        lines.append(f"Call Summary: {summary}")
    sentiment = log.get("overallSentiment")
    if sentiment:
        lines.append(f"Overall Sentiment: {sentiment}")
    disposition = log.get("callDisposition")
    if disposition:
        lines.append(f"Call Disposition: {disposition}")
    # Metadata
    owner = log.get("owner") or {}
    if isinstance(owner, dict):
        lines.append(f"Logged By: {owner.get('name', '—')} (ID: {owner.get('id', '—')})")
    lines.append(f"Created At: {_epoch_to_iso_utc(log.get('createdAt', '—'))}")
    lines.append(f"Updated At: {_epoch_to_iso_utc(log.get('updatedAt', '—'))}")
    lines.append("=" * 60)
    return "\n".join(lines)


@mcp.tool()
async def get_call_logs(entity_id: int, entity_type: str, page: int = 0, size: int = 20) -> str:
    """
    Get call logs for a specific lead, contact, or deal. Includes associated entity details.

    entity_id: The ID of the lead, contact, or deal.
    entity_type: "lead", "contact", or "deal".
    page: 0-based page (default 0).
    size: Page size, max 100 (default 20).
    """
    try:
        _reset_api_call_count()
        entity_type_lower = entity_type.strip().lower()
        if entity_type_lower not in ["lead", "contact", "deal"]:
            return f"✗ Invalid entity type: '{entity_type}'. Must be one of: lead, contact, deal"
        entity_id = int(entity_id)
        logger.info("Fetching call logs for %s %s", entity_type_lower, entity_id)

        # Fetch entity details to provide context
        entity_details_str = ""
        try:
            if entity_type_lower == "lead":
                entity = await get_lead_logic(entity_id)
                entity_details_str = _format_lead_for_display(entity)
            elif entity_type_lower == "contact":
                entity = await get_contact_logic(entity_id)
                entity_details_str = _format_contact_for_display(entity)
            elif entity_type_lower == "deal":
                entity = await get_deal_logic(entity_id)
                entity_details_str = _format_deal_for_display(entity)
        except Exception as e:
            logger.warning("Failed to fetch %s details for ID %s: %s", entity_type_lower, entity_id, str(e))

        # GET /v1/call-logs ignores relatedToId/relatedToType (sd-call's
        # GetAllCallLogs reads neither) and lists every call log the user can
        # see; the search's related_to rule is what the Kylas app filters by.
        json_rule = {"condition": "AND", "rules": [{
            "id": "related_to", "field": "related_to", "type": "related_lookup",
            "operator": "equal", "value": {"entity": entity_type_lower, "id": entity_id},
        }]}
        async with get_client() as client:
            response = await client.post(
                "/v1/call-logs/search",
                params={"page": _call_logs_search_api_page(page), "size": min(size, 100),
                        "sort": "createdAt,desc"},
                json={"jsonRule": json_rule},
            )
            data = await handle_api_response(response, "Get call logs")

        # Handle paginated response
        if isinstance(data, dict):
            results = data.get("content", data.get("data", []))
            total = data.get("totalElements", data.get("total", len(results)))
            total_pages = data.get("totalPages", 1)
        elif isinstance(data, list):
            results = data
            total = len(results)
            total_pages = 1
        else:
            results = []
            total = 0
            total_pages = 1

        if not results:
            return f"No call logs found for {entity_type_lower} {entity_id}."

        lines = []
        # Include entity details if available
        if entity_details_str:
            lines.append("=" * 60)
            lines.append("ENTITY DETAILS")
            lines.append("=" * 60)
            lines.extend(entity_details_str.split("\n"))
            lines.append("")

        lines.append("=" * 60)
        lines.append("CALL LOGS")
        lines.append("=" * 60)
        lines.append(f"Found {len(results)} call log(s) (total {total})")
        lines.append("")
        for log in results:
            lines.append(_format_call_log_for_display(log))
            lines.append("")
        return "\n".join(lines)
    except KylasAPIError as e:
        return f"✗ Failed to get call logs: {e.message}\n  Details: {e.response_body}"
    except Exception as e:
        logger.exception("get_call_logs")
        return f"✗ Unexpected error: {str(e)}"


# ---------------------------------------------------------------------------
# Call Log search logic
# ---------------------------------------------------------------------------

def _call_logs_search_api_page(page_zero_based: int) -> int:
    """POST /call-logs/search expects 1-based page (matches Kylas web app); tools stay 0-based."""
    return int(page_zero_based) + 1


def _build_call_log_search_json_rule(
    filters: List[Dict[str, Any]],
    filterable_map: Dict[str, Dict[str, Any]],
    default_timezone: Optional[str] = None,
) -> Tuple[Dict[str, Any], Optional[str]]:
    """
    Build jsonRule for POST /call-logs/search. Returns (jsonRule, error_message).
    Uses CALL_LOG_PICKLIST_FIELDS_USE_INTERNAL_NAME for picklist rule_type.
    """
    tz_for_date = default_timezone or DEFAULT_TIMEZONE
    rules = []
    for i, f in enumerate(filters):
        field_name = f.get("field")
        operator = (f.get("operator") or "equal").strip().lower().replace(" ", "_")
        operator = OPERATOR_SYMBOL_MAP.get(operator, operator)
        value = f.get("value")

        if not field_name:
            return {}, f"Filter #{i + 1}: missing 'field'."
        if field_name not in filterable_map:
            return {}, f"Filter #{i + 1}: field '{field_name}' is not filterable or not found. Use only a field listed as [FILTERABLE] in build_payload(\"call_log.search\")'s tenant_filterable_fields."
        meta = filterable_map[field_name]
        api_type = meta.get("type", "TEXT_FIELD")
        allowed = OPERATOR_MAPPING.get(api_type) or OPERATOR_MAPPING.get("TEXT_FIELD", [])
        if operator not in allowed:
            return {}, f"Filter #{i + 1}: operator '{operator}' not allowed for field '{field_name}' (type {api_type}). Allowed: {', '.join(allowed)}."

        # Call log picklist handling
        if api_type in ("PICK_LIST", "MULTI_PICKLIST", "ENTITY_PICKLIST"):
            rule_type = "string" if field_name in CALL_LOG_PICKLIST_FIELDS_USE_INTERNAL_NAME else "long"
        else:
            rule_type = _rule_type_for_value(api_type, field_name, value)
        if rule_type in ("long", "double") and value is not None and not isinstance(value, (int, float)):
            try:
                value = float(value) if rule_type == "double" else int(value)
            except (TypeError, ValueError):
                value = value
        # Date/datetime fields: convert date values from user's timezone to UTC
        # e.g. "11th Aug 00:00" in Asia/Calcutta → "10th Aug 18:30" UTC
        if rule_type == "date" and value is not None:
            filter_tz = f.get("timeZone") or tz_for_date
            value = _convert_date_value_to_utc(value, filter_tz)

        is_custom = not meta.get("standard", True)
        rule_field = f"customFieldValues.{field_name}" if is_custom else field_name

        rule = {
            "operator": operator,
            "id": field_name,
            "field": rule_field,
            "type": rule_type,
            "value": value,
            "relatedFieldIds": None,
        }
        if rule_type == "date":
            rule["timeZone"] = f.get("timeZone") or tz_for_date
        rules.append(rule)

    return {"rules": rules, "condition": "AND", "valid": True}, None


def _extract_call_log_data(log: Dict[str, Any]) -> dict:
    """Extract data from a call log record."""
    lid = str(log.get("id", "?"))
    call_type = log.get("callType", "—")
    outcome = log.get("outcome", "—")
    phone = log.get("phoneNumber", "—")
    start = _epoch_to_iso_utc(log.get("startTime", "—"))
    duration = log.get("duration", "—")

    # Extract sentiment: overallSentiment + customerEmotion (first one)
    overall_sentiment = log.get("overallSentiment", "—")
    customer_emotions = log.get("customerEmotion") or []
    emotion_name = "—"
    if isinstance(customer_emotions, list) and len(customer_emotions) > 0:
        emotion = customer_emotions[0]
        if isinstance(emotion, dict):
            emotion_name = emotion.get("name", "—")
    sentiment = f"{overall_sentiment}/{emotion_name}" if overall_sentiment != "—" else emotion_name

    # Extract entity info from relatedTo (it's an array)
    related_list = log.get("relatedTo") or []
    related_name = "—"
    if isinstance(related_list, list) and len(related_list) > 0:
        related = related_list[0]
        if isinstance(related, dict):
            name = related.get("name", "—")
            entity = related.get("entity", "—")
            eid = related.get("id", "?")
            related_name = f"{name} ({entity}#{eid})"

    return {
        "ID": lid,
        "Type": call_type,
        "Outcome": outcome,
        "Sentiment": sentiment,
        "Phone": phone,
        "Start Time": start,
        "Duration": duration,
        "Related To": related_name,
    }


def _format_call_logs_table(logs: List[Dict[str, Any]]) -> str:
    """Format call logs as a table."""
    if not logs:
        return "No call logs found."

    # Extract data for all logs
    rows = [_extract_call_log_data(log) for log in logs]

    # Get column headers
    headers = ["ID", "Type", "Outcome", "Sentiment", "Phone", "Start Time", "Duration", "Related To"]

    # Calculate column widths
    col_widths = {h: len(h) for h in headers}
    for row in rows:
        for h in headers:
            col_widths[h] = max(col_widths[h], len(str(row.get(h, "—"))))

    # Build table
    lines = []

    # Header
    header_line = " | ".join(f"{h:<{col_widths[h]}}" for h in headers)
    lines.append(header_line)
    lines.append("-" * len(header_line))

    # Rows
    for row in rows:
        row_line = " | ".join(f"{str(row.get(h, '—')):<{col_widths[h]}}" for h in headers)
        lines.append(row_line)

    return "\n".join(lines)


async def search_call_logs_logic(
    filters: List[Dict[str, Any]],
    page: int = 0,
    size: int = 20,
    sort: Optional[str] = "createdAt,desc",
) -> str:
    """Search call logs with jsonRule via POST /call-logs/search."""
    fields_list = await _fetch_call_log_fields()
    filterable_map = _get_filterable_fields_map(fields_list)
    if not filterable_map:
        return "No filterable call log fields found for this tenant."
    default_tz = None
    date_field_types = {"DATETIME_PICKER", "DATE", "DATE_PICKER"}
    for f in filters:
        fn = f.get("field")
        if fn and fn in filterable_map and filterable_map[fn].get("type") in date_field_types and not f.get("timeZone"):
            try:
                user = await _fetch_current_user()
                default_tz = user.get("timezone") or DEFAULT_TIMEZONE
            except Exception:
                default_tz = DEFAULT_TIMEZONE
            break
    json_rule, err = _build_call_log_search_json_rule(filters, filterable_map, default_timezone=default_tz)
    if err:
        return f"Invalid filters: {err}"
    payload = {"jsonRule": json_rule}
    params = {"page": _call_logs_search_api_page(page), "size": min(size, 100)}
    if sort:
        params["sort"] = sort
    logger.info("Searching call logs with %d filter(s)", len(filters))
    async with get_client() as client:
        response = await client.post("/v1/call-logs/search", params=params, json=payload)
        data = await handle_api_response(response, "Search call logs")
    results = data.get("content", data.get("data", []))
    total = data.get("totalElements", data.get("total", len(results)))
    total_pages = data.get("totalPages", 1)
    if not results:
        return f"No call logs found matching the filters. (Total in DB: {total})"
    lines = [f"Found {len(results)} call log(s) (page {page + 1} of {total_pages}, total {total})", ""]
    for log in results:
        lines.append(_format_call_log_for_display(log))
        lines.append("")
    lines.append("💡 HINT: For call logs showing 'Related: contact#123' or 'lead#456', resolve:")
    lines.append("  • call_log.by_entity (list_tool -> build_payload -> execute_request; not a standalone tool) with {entity_id: 123, entity_type: 'contact'} to see full contact details with their call logs")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# NOTES: Add notes to Lead, Contact, Deal, Company, Meeting, Call Log
# ---------------------------------------------------------------------------

async def create_note_logic(field_values: Dict[str, Any]) -> Dict[str, Any]:
    """
    Add a note to a Lead, Contact, Deal, Company, Meeting, Call Log, or Task.
    Expects field_values with:
      - entity_type: str ("LEAD", "CONTACT", "DEAL", "COMPANY", "MEETING", "CALL_LOG", "TASK")
      - entity_id: int
      - note_text: str (or description)
    """
    raw_entity_type = field_values.get("entity_type")
    entity_type_upper = (raw_entity_type or "").strip().upper()
    valid_types = ["LEAD", "CONTACT", "DEAL", "COMPANY", "MEETING", "CALL_LOG", "TASK"]
    if entity_type_upper not in valid_types:
        raise ValueError(f"Invalid entity_type: '{raw_entity_type}'. Must be one of: {', '.join(valid_types)}")

    try:
        entity_id = int(field_values["entity_id"])
    except (KeyError, TypeError, ValueError) as e:
        raise ValueError("entity_id must be a valid integer.") from e

    note_text = field_values.get("note_text") or field_values.get("description") or ""
    if not isinstance(note_text, str) or not note_text.strip():
        raise ValueError("note_text cannot be empty.")

    description = f"<div>{note_text}</div>"
    payload = {
        "sourceEntity": {
            "description": description,
            "mentions": None,
        },
        "targetEntityId": str(entity_id),
        "targetEntityType": entity_type_upper,
    }

    logger.info("Adding note to %s %s", entity_type_upper, entity_id)
    async with get_client() as client:
        response = await client.post("/v1/notes/relation", json=payload)
        result = await handle_api_response(response, "Add note")
        logger.info("Note added to %s %s", entity_type_upper, entity_id)
        if isinstance(result, dict):
            return result
        return {
            "success": True,
            "entityType": entity_type_upper,
            "entityId": entity_id,
            "note": note_text,
        }


@mcp.tool()
async def add_note(entity_type: str, entity_id: int, note_text: str) -> str:
    """
    Add a note to a Lead, Contact, Deal, Company, Meeting, Call Log, or Task.

    entity_type: The entity type ("LEAD", "CONTACT", "DEAL", "COMPANY", "MEETING", "CALL_LOG", or "TASK").
    entity_id: The ID of the entity (e.g. lead ID, contact ID, deal ID, company ID, meeting ID, call log ID, task ID).
    note_text: The note text to add (supports basic HTML formatting).

    Returns the note details if successful.
    """
    try:
        _reset_api_call_count()
        await create_note_logic({"entity_type": entity_type, "entity_id": entity_id, "note_text": note_text})
        entity_type_upper = (entity_type or "").upper().strip()
        return (
            f"✓ Note added successfully to {entity_type_upper} {entity_id}.\n"
            f"  Note: {note_text[:100]}..."
        )
    except ValueError as e:
        return f"✗ {str(e)}"
    except KylasAPIError as e:
        return f"✗ Failed to add note: {e.message}\n  Details: {e.response_body}"
    except Exception as e:
        logger.exception("add_note")
        return f"✗ Unexpected error: {str(e)}"


# ---------------------------------------------------------------------------
# NOTES: one generic search over every place Kylas stores notes (SD-32496)
#
# Contracts verified against the code of sd-productivity #616 (6c31d77), sd-call #467
# (33151be) and sd-meetings #644 (8154bf8); they release together. EVERY endpoint
# needs at least one rule (empty -> 400/422), so "no filter" sends createdAt is_not_null.
# One note.search call = ONE endpoint below (no fan-out; "all" = the client calls per type).
#   lead/deal/contact/company -> productivity POST /v1/notes/search/{entity}        page from 0
#       entityId (in/equal) optional; createdBy, ownerId, createdAt
#   task/meeting/call_log by id -> productivity POST /v1/notes/search/{entity}      page from 0
#       entityId REQUIRED and the ONLY rule allowed (author/date rules -> 400 007041);
#       meeting/call_log there only hold notes added via /v1/notes/relation
#   task     -> productivity POST /v1/notes/tasks/related/search                   page from 0
#   call_log -> sd-call     POST /v1/call-logs/notes/related/search                 page from 1
#   meeting  -> sd-meetings POST /v1/meetings/notes/related/search                  page from 1
#       entityType + entityId (equal) optional parent LEAD/DEAL/CONTACT/COMPANY, both or neither;
#       createdBy, createdAt (NO ownerId); sort createdAt,desc|asc only; size 1..100
# Rules we send (the subset every endpoint accepts), ANDed:
#   createdBy / ownerId (long)  equal, not_equal, in, not_in, is_null, is_not_null
#                               in/not_in MUST be a JSON array (all three reject a comma string now)
#   createdAt (date)  greater, greater_or_equal, less, less_or_equal, between, not_between,
#                     is_null, is_not_null - full ISO with offset (Ruby also takes equal; productivity doesn't)
# Only productivity knows relative dates, so the server resolves them here (same
# rules as productivity's RollingDateFilter) and every store gets absolute ranges.
# ---------------------------------------------------------------------------

_NOTE_PARENT_TYPES = ("lead", "deal", "contact", "company")
_NOTE_TYPES = _NOTE_PARENT_TYPES + ("task", "meeting", "call_log")
_NOTE_RELATED_PATHS = {"task": ("/v1/notes/tasks/related/search", 0),
                       "call_log": ("/v1/call-logs/notes/related/search", 1),
                       "meeting": ("/v1/meetings/notes/related/search", 1)}
_NOTE_MAX_SIZE = 100
_NOTE_DEFAULT_SIZE = 10
_NOTE_MAX_TEXT = 2000
_NOTE_USER_OPERATORS = ("equal", "not_equal", "in", "not_in", "is_null", "is_not_null")  # createdBy, ownerId
_NOTE_CREATED_AT_OPERATORS = ("greater", "greater_or_equal", "less", "less_or_equal",
                              "between", "not_between", "is_null", "is_not_null")
_NOTE_RELATIVE_DATE_OPERATORS = (
    "today", "yesterday", "tomorrow", "last_seven_days", "last_fifteen_days", "last_thirty_days",
    "next_seven_days", "next_fifteen_days", "next_thirty_days", "current_week", "last_week", "next_week",
    "current_month", "last_month", "next_month", "current_quarter", "last_quarter", "next_quarter",
    "current_year", "last_year", "next_year", "week_to_date", "month_to_date", "quarter_to_date",
    "year_to_date", "before_current_date_and_time", "after_current_date_and_time", "last_n_days", "next_n_days",
)
_NOTE_NO_VALUE = ("is_null", "is_not_null")
_NOTE_MATCH_ALL = {"id": "createdAt", "field": "createdAt", "type": "date", "operator": "is_not_null", "value": None}
_NOTE_ALIASES = {"call": "call_log", "calls": "call_log", "call_logs": "call_log", "calllog": "call_log",
                 "meetings": "meeting", "tasks": "task", "leads": "lead", "contacts": "contact",
                 "deals": "deal", "companies": "company"}


class _NotesUnavailable(Exception):
    """This Kylas environment does not have that store's search route yet (404 on the route)."""


def _note_kind(value: Any, allowed: Tuple[str, ...], name: str) -> str:
    raw = str(value or "").strip().lower().replace("-", "_").replace(" ", "_")
    kind = _NOTE_ALIASES.get(raw, raw)
    if kind not in allowed:
        raise ValueError(f"Invalid {name}: '{value}'. Must be one of: {', '.join(allowed)}")
    return kind


def _note_html_to_text(value: Any) -> str:
    """Notes are stored as HTML (<div>..</div>); return readable plain text."""
    if not isinstance(value, str):
        return "" if value is None else str(value)
    text = re.sub(r"(?i)<br\s*/?>|</(div|p|li|h[1-6])>", "\n", value)
    text = re.sub(r"(?i)<li[^>]*>", "• ", text)
    text = html_lib.unescape(re.sub(r"<[^>]+>", "", text))
    lines = [ln.strip() for ln in text.replace("\xa0", " ").splitlines()]
    return "\n".join(ln for ln in lines if ln)


def _normalize_note(note: Dict[str, Any], id_names: Dict[str, Any]) -> Dict[str, Any]:
    """A note from any store, in one compact shape: {id, text, by:{id,name}, at, on}."""
    author = note.get("createdBy")
    if isinstance(author, dict):  # sd-call / sd-meetings embed the author
        by = {"id": author.get("id"), "name": author.get("name")}
    else:  # sd-productivity sends the id and names it in metaData.idNameStore
        by = {"id": author, "name": id_names.get(str(author))}
    # "{{USER_33}}" is how a mention is stored; the note carries the names.
    mentioned = {str(m.get("id")): m.get("name") for m in (note.get("mentions") or []) if isinstance(m, dict)}
    text = re.sub(r"\{\{USER_(\d+)\}\}", lambda m: "@" + (mentioned.get(m.group(1)) or f"user {m.group(1)}"),
                  _note_html_to_text(note.get("description")))
    out = {"id": note.get("id"), "text": text, "by": by, "at": _epoch_to_iso_utc(note.get("createdAt"))}
    if len(text) > _NOTE_MAX_TEXT:
        out["text"], out["truncated"] = text[:_NOTE_MAX_TEXT] + "…", True
    on = next((note.get(k) for k in ("callId", "meetingId", "entityId", "sourceEntityId") if note.get(k) is not None), None)
    if on is not None:
        out["on"] = on  # the record / call log / meeting / task id the note is written on
    return out


def _note_zone(time_zone: str):
    from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
    try:
        return ZoneInfo(time_zone)
    except (ZoneInfoNotFoundError, ValueError):
        raise ValueError(f"Invalid time_zone: '{time_zone}'. Use the IANA name from get_current_user.")


def _note_iso(dt) -> str:
    from zoneinfo import ZoneInfo
    dt = dt.astimezone(ZoneInfo("UTC"))
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def _note_utc(value: Any, time_zone: str, end: bool) -> str:
    """A date ("2026-11-01": the whole day in time_zone) or ISO datetime -> UTC ISO."""
    from datetime import datetime, time as dtime
    tz = _note_zone(time_zone)
    text = str(value).strip()
    try:
        if re.fullmatch(r"\d{4}-\d{2}-\d{2}", text):
            day = datetime.strptime(text, "%Y-%m-%d").date()
            dt = datetime.combine(day, dtime(23, 59, 59, 999000) if end else dtime(0, 0), tzinfo=tz)
        else:
            dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=tz)
    except ValueError:
        raise ValueError(f"Invalid date '{value}': use YYYY-MM-DD or an ISO datetime.")
    return _note_iso(dt)


def _note_relative(operator: str, days: Any, time_zone: str, now=None) -> Tuple[str, Any]:
    """
    A relative createdAt operator -> (absolute operator, value), the way
    sd-productivity's RollingDateFilter resolves it (weeks start on Monday;
    "last N days" ends yesterday, "next N days" starts tomorrow).
    """
    import calendar
    from datetime import datetime, timedelta
    tz = _note_zone(time_zone)
    now = (now or datetime.now(tz)).astimezone(tz)
    if operator == "before_current_date_and_time":
        return "less", _note_iso(now)
    if operator == "after_current_date_and_time":
        return "greater", _note_iso(now)
    day0 = now.replace(hour=0, minute=0, second=0, microsecond=0)
    end_of = lambda d: d.replace(hour=23, minute=59, second=59, microsecond=999000)

    def month_start(year: int, month: int):
        while month < 1:
            month, year = month + 12, year - 1
        while month > 12:
            month, year = month - 12, year + 1
        return day0.replace(year=year, month=month, day=1)

    def month_end(year: int, month: int):
        first = month_start(year, month)
        return end_of(first.replace(day=calendar.monthrange(first.year, first.month)[1]))

    monday = day0 - timedelta(days=day0.weekday())
    q_first = (day0.month - 1) // 3 * 3 + 1
    rolling = {"seven": 7, "fifteen": 15, "thirty": 30}
    if operator in ("last_n_days", "next_n_days"):
        try:
            n = int(days)
        except (TypeError, ValueError):
            raise ValueError(f"createdAt {operator} needs the number of days (1-364) as value.")
        if not 0 < n < 365:
            raise ValueError(f"createdAt {operator} takes 1-364 days.")
        operator = operator.replace("_n_", f"_{n}_")
    m = re.fullmatch(r"(last|next)_(\w+?)_days", operator)
    if m:
        n = rolling.get(m.group(2)) or (int(m.group(2)) if m.group(2).isdigit() else 0)
        if not 0 < n < 365:
            raise ValueError(f"Relative date '{operator}': the number of days must be 1-364.")
        start, end = ((day0 - timedelta(days=n), end_of(day0 - timedelta(days=1))) if m.group(1) == "last"
                      else (day0 + timedelta(days=1), end_of(day0 + timedelta(days=n))))
    elif operator in ("today", "yesterday", "tomorrow"):
        d = day0 + timedelta(days={"today": 0, "yesterday": -1, "tomorrow": 1}[operator])
        start, end = d, end_of(d)
    elif operator.endswith("_week"):
        shift = {"current": 0, "last": -7, "next": 7}[operator.split("_")[0]]
        start = monday + timedelta(days=shift)
        end = end_of(start + timedelta(days=6))
    elif operator.endswith("_month"):
        shift = {"current": 0, "last": -1, "next": 1}[operator.split("_")[0]]
        start, end = month_start(day0.year, day0.month + shift), month_end(day0.year, day0.month + shift)
    elif operator.endswith("_quarter"):
        shift = {"current": 0, "last": -3, "next": 3}[operator.split("_")[0]]
        start, end = month_start(day0.year, q_first + shift), month_end(day0.year, q_first + shift + 2)
    elif operator.endswith("_year"):
        year = day0.year + {"current": 0, "last": -1, "next": 1}[operator.split("_")[0]]
        start, end = day0.replace(year=year, month=1, day=1), end_of(day0.replace(year=year, month=12, day=31))
    elif operator.endswith("_to_date"):
        start = {"week": monday, "month": day0.replace(day=1), "quarter": month_start(day0.year, q_first),
                 "year": day0.replace(month=1, day=1)}[operator.split("_")[0]]
        end = end_of(day0)
    else:
        raise ValueError(f"Unknown relative date '{operator}'.")
    return "between", [_note_iso(start), _note_iso(end)]


def _note_user_ids(value: Any, field: str = "createdBy") -> List[int]:
    items = value if isinstance(value, list) else str(value).split(",")
    try:
        ids = [int(str(v).strip()) for v in items if str(v).strip()]
    except ValueError:
        ids = []
    if not ids or any(i <= 0 for i in ids):
        raise ValueError(f"{field} needs user ids (resolve names via user.lookup).")
    return ids


def _note_ids(value: Any, name: str) -> List[int]:
    items = value if isinstance(value, list) else [value]
    try:
        ids = [int(v) for v in items if v not in (None, "")]
    except (TypeError, ValueError):
        ids = []
    if not ids or any(i <= 0 for i in ids):
        raise ValueError(f"{name} must be a positive integer or a list of them.")
    return ids


def _note_rules(payload: Dict[str, Any], time_zone: str) -> List[Dict[str, Any]]:
    """createdBy/ownerId/createdAt rules from the shortcuts and "filters", relative dates resolved.
    in/not_in always go out as a JSON array: every note search rejects any other shape."""
    rules: List[Dict[str, Any]] = []

    def user_rule(field: str, operator: str, value: Any) -> Dict[str, Any]:
        if operator not in _NOTE_USER_OPERATORS:
            raise ValueError(f"{field} operator '{operator}' is not supported. Use one of: "
                             f"{', '.join(_NOTE_USER_OPERATORS)}.")
        if operator in _NOTE_NO_VALUE:
            value = None
        else:
            value = _note_user_ids(value, field)
            if operator in ("equal", "not_equal"):
                if len(value) != 1:
                    raise ValueError(f"{field} {operator} takes one user id; use in / not_in for several.")
                value = value[0]
        return {"id": field, "field": field, "type": "long", "operator": operator, "value": value}

    def created_at_rule(operator: str, value: Any) -> Dict[str, Any]:
        if operator in _NOTE_RELATIVE_DATE_OPERATORS or re.fullmatch(r"(last|next)_\d+_days", operator):
            operator, value = _note_relative(operator, value, time_zone)
        elif operator not in _NOTE_CREATED_AT_OPERATORS:
            raise ValueError(f"createdAt operator '{operator}' is not supported. Use one of: "
                             f"{', '.join(_NOTE_CREATED_AT_OPERATORS)}, or a relative one (today, "
                             f"current_week, last_n_days, ...).")
        elif operator in _NOTE_NO_VALUE:
            value = None
        elif operator in ("between", "not_between"):
            if not isinstance(value, list) or len(value) != 2:
                raise ValueError(f"createdAt {operator} needs [from, to].")
            value = [_note_utc(value[0], time_zone, end=False), _note_utc(value[1], time_zone, end=True)]
        else:
            value = _note_utc(value, time_zone, end=operator in ("greater", "less_or_equal"))
        return {"id": "createdAt", "field": "createdAt", "type": "date", "operator": operator, "value": value}

    for key, field in (("created_by", "createdBy"), ("owner", "ownerId")):
        if payload.get(key) not in (None, "", []):
            ids = _note_user_ids(payload[key], field)
            rules.append(user_rule(field, "equal" if len(ids) == 1 else "in", ids))
    start, end, period = payload.get("created_from"), payload.get("created_to"), payload.get("date_range")
    if period and (start or end):
        raise ValueError("Send date_range or created_from/created_to, not both.")
    if period:
        rules.append(created_at_rule(str(period).strip().lower(), None))
    elif start and end:
        rules.append(created_at_rule("between", [start, end]))
    elif start:
        rules.append(created_at_rule("greater_or_equal", start))
    elif end:
        rules.append(created_at_rule("less_or_equal", end))

    for f in payload.get("filters") or []:
        if not isinstance(f, dict):
            raise ValueError("Each filter is {field, operator, value}.")
        field = str(f.get("field") or "").strip()
        operator = str(f.get("operator") or "").strip().lower()
        if field in ("createdBy", "ownerId"):
            rules.append(user_rule(field, operator, f.get("value")))
        elif field == "createdAt":
            rules.append(created_at_rule(operator, f.get("value")))
        else:
            raise ValueError(f"Filter field '{field}' is not supported; only createdBy, ownerId and createdAt. "
                             f"For a record use entity_type + entity_id.")
    return rules


def _note_plan(entity_type: Optional[str], ids: Optional[List[int]],
               written_on: List[str]) -> Dict[str, Tuple[str, int, List[Dict[str, Any]]]]:
    """store -> (path, first page, record rules). The one place that knows the routing."""
    def rule(field: str, rtype: str, operator: str, value: Any) -> Dict[str, Any]:
        return {"id": field, "field": field, "type": rtype, "operator": operator, "value": value}

    plan: Dict[str, Tuple[str, int, List[Dict[str, Any]]]] = {}
    one = ids[0] if ids and len(ids) == 1 else None
    for store in written_on:
        if store in _NOTE_PARENT_TYPES:  # notes written on the record itself
            rules = [rule("entityId", "long", "in", ids)] if store == entity_type and ids else []
            plan[store] = (f"/v1/notes/search/{store}", 0, rules)
        elif entity_type == store and ids:  # one task/meeting/call: only productivity filters by its id
            plan[store] = (f"/v1/notes/search/{store}", 0, [rule("entityId", "long", "in", ids)])
        else:  # task/meeting/call notes, optionally of one lead/deal/contact/company
            rules = ([rule("entityType", "string", "equal", entity_type.upper()), rule("entityId", "long", "equal", one)]
                     if entity_type in _NOTE_PARENT_TYPES and one else [])
            path, base = _NOTE_RELATED_PATHS[store]
            plan[store] = (path, base, rules)
    return plan


async def _search_note_store(client: Any, store: str, path: str, base: int, rules: List[Dict[str, Any]],
                             page: int, size: int, sort: str) -> Dict[str, Any]:
    if not rules:
        rules = [_NOTE_MATCH_ALL]  # every note search rejects an empty rule list
    response = await client.post(path, params={"page": page + base, "size": size, "sort": sort},
                                 json={"jsonRule": {"condition": "AND", "valid": True, "rules": rules}})
    if response.status_code == 404:
        raise _NotesUnavailable(f"{store} note search is not available in this Kylas environment yet.")
    result = await handle_api_response(response, f"Search {store} notes")
    result = result if isinstance(result, dict) else {}
    id_names = ((result.get("metaData") or {}).get("idNameStore") or {}).get("createdBy") or {}
    notes = [_normalize_note(n, id_names) for n in (result.get("content") or []) if isinstance(n, dict)]
    total_pages = result.get("totalPages") or 0
    return {"total": result.get("totalElements", len(notes)), "hasMore": page + 1 < total_pages, "notes": notes}


async def search_notes_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    """
    Search ONE note type per call (one backend endpoint; "all" is never fanned out here).
      written_on: the note type - lead, deal, contact, company, task, meeting or call_log.
        Defaults to entity_type. Several types = several calls, made by the client.
      entity_type + entity_id: the record. With written_on = entity_type: the record's own
        notes (one id or a list). With ONE lead/deal/contact/company id and written_on
        task/meeting/call_log: the notes on that record's linked tasks/meetings/calls.
      created_by, created_from/created_to or date_range, filters: author and date rules.
      time_zone, sort (desc|asc), page (0-based), size (1..100, default 10).
    Neither entity_type nor written_on -> {needs_scope}: nothing is called, the client asks.
    """
    entity_type, entity_id = payload.get("entity_type"), payload.get("entity_id")
    ids: Optional[List[int]] = None
    if entity_type not in (None, ""):
        entity_type = _note_kind(entity_type, _NOTE_TYPES, "entity_type")
        if entity_id not in (None, "", []):
            ids = _note_ids(entity_id, "entity_id")
    elif entity_id not in (None, "", []):
        raise ValueError("entity_id needs entity_type.")
    else:
        entity_type = None

    raw_on = payload.get("written_on")
    if isinstance(raw_on, list) and len(raw_on) == 1:
        raw_on = raw_on[0]
    if isinstance(raw_on, list) or (isinstance(raw_on, str) and ("," in raw_on or raw_on.strip().lower() == "all")):
        raise ValueError("One note type per call. For several types (or all), call note.search once per type: "
                         + ", ".join(_NOTE_TYPES) + ".")
    store = _note_kind(raw_on, _NOTE_TYPES, "written_on") if raw_on not in (None, "") else entity_type
    if store and entity_type and store != entity_type:
        if entity_type not in _NOTE_PARENT_TYPES or store not in ("task", "meeting", "call_log"):
            raise ValueError(f"written_on {store} does not apply to entity_type {entity_type}. Linked notes: "
                             f"lead/deal/contact/company + ONE id with written_on task, meeting or call_log.")
        if not ids or len(ids) != 1:
            raise ValueError(f"Linked {store} notes need ONE {entity_type} id (entity_id).")

    time_zone = payload.get("time_zone") or DEFAULT_TIMEZONE
    rules = _note_rules(payload, time_zone)
    page = int(payload.get("page") or 0)
    size = int(payload.get("size") or _NOTE_DEFAULT_SIZE)
    if page < 0:
        raise ValueError("page is 0-based and cannot be negative.")
    if not 1 <= size <= _NOTE_MAX_SIZE:
        raise ValueError(f"size must be between 1 and {_NOTE_MAX_SIZE}.")
    direction = str(payload.get("sort") or "desc").strip().lower()
    if direction not in ("desc", "asc"):
        raise ValueError("sort is 'desc' (newest first) or 'asc'.")
    if rules and store == entity_type and entity_type in ("task", "meeting", "call_log") and ids:
        raise ValueError(f"Author/date filters can't be combined with a {entity_type} id (Kylas rejects them). "
                         f"Drop created_by/dates/filters: one {entity_type.replace('_', ' ')}'s notes are few.")
    if store and store not in _NOTE_PARENT_TYPES and any(r["field"] == "ownerId" for r in rules):
        raise ValueError(f"owner (ownerId) can only filter lead, deal, contact and company notes, not {store} "
                         f"notes; use created_by (the author) there.")
    if store is None:  # valid, but nothing says which notes: no call on a guess, the client asks the user
        return {"needs_scope": True,
                "ask_user": "Which notes: on leads, deals, contacts, companies, tasks, meetings or call logs?",
                "options": list(_NOTE_TYPES),
                "then": "call again with written_on: <type>. If the user wants all, call once per type "
                        "and say how many each returned."}

    path, base, record_rules = _note_plan(entity_type, ids, [store])[store]
    logger.info("Note search: store=%s record=%s:%s rules=%s", store, entity_type, ids,
                [f"{r['field']} {r['operator']}" for r in rules])
    async with get_client() as client:
        try:
            found = await _search_note_store(client, store, path, base, record_rules + rules, page, size,
                                             f"createdAt,{direction}")
        except _NotesUnavailable as e:
            raise ValueError(str(e))

    result: Dict[str, Any] = {"type": store}
    if entity_type:
        result["entity"] = {"type": entity_type, "id": ids[0] if ids and len(ids) == 1 else ids}
    if rules:
        result["filters"] = [{k: r[k] for k in ("field", "operator", "value")} for r in rules]
    result.update(page=page, total=found["total"], hasMore=found["hasMore"], notes=found["notes"])
    if store == entity_type and entity_type in ("meeting", "call_log") and ids:
        result["scope_note"] = (f"By {entity_type} id only notes added through the API are searchable; notes typed "
                                f"in the {entity_type.replace('_', ' ')} screen are found via its lead/deal/contact/"
                                f"company (written_on {entity_type}) or by author/date.")
    return result


NoteType = Literal["lead", "deal", "contact", "company", "task", "meeting", "call_log"]
NoteDateRange = Union[
    Literal["today", "yesterday", "tomorrow", "current_week", "last_week", "next_week", "current_month",
            "last_month", "next_month", "current_quarter", "last_quarter", "next_quarter", "current_year",
            "last_year", "next_year", "week_to_date", "month_to_date", "quarter_to_date", "year_to_date",
            "last_seven_days", "last_fifteen_days", "last_thirty_days", "next_seven_days", "next_fifteen_days",
            "next_thirty_days", "before_current_date_and_time", "after_current_date_and_time"],
    Annotated[str, Field(pattern=r"^(last|next)_\d{1,3}_days$", description="N = 1..364")],
]
UserIds = Union[Annotated[int, Field(gt=0)], List[Annotated[int, Field(gt=0)]]]


class NoteFilter(BaseModel):
    """One rule. in/not_in take an array; is_null/is_not_null no value; between/not_between [from, to]."""
    field: Literal["createdBy", "ownerId", "createdAt"]
    operator: Literal["equal", "not_equal", "in", "not_in", "is_null", "is_not_null",  # createdBy, ownerId
                      "greater", "greater_or_equal", "less", "less_or_equal", "between", "not_between",  # createdAt
                      "last_n_days", "next_n_days"]  # createdAt, value = N; or any date_range name
    value: Any = None


@mcp.tool()
async def search_notes(
    written_on: Optional[NoteType] = None,
    entity_type: Optional[NoteType] = None,
    entity_id: Optional[UserIds] = None,
    created_by: Optional[UserIds] = None,
    owner: Optional[UserIds] = None,
    created_from: Optional[str] = None,
    created_to: Optional[str] = None,
    date_range: Optional[NoteDateRange] = None,
    filters: Optional[List[NoteFilter]] = None,
    time_zone: Optional[str] = None,
    sort: Literal["desc", "asc"] = "desc",
    page: Annotated[int, Field(ge=0)] = 0,
    size: Annotated[int, Field(ge=1, le=_NOTE_MAX_SIZE)] = _NOTE_DEFAULT_SIZE,
) -> str:
    """
    Search ONE type of notes in Kylas, by record, author and date. For several types
    (or "all"), call once per type. Without written_on/entity_type, ask the user which.

    written_on: lead, deal, contact, company, task, meeting or call_log. Default: entity_type.
    entity_type + entity_id: the record. With ONE lead/deal/contact/company id and
      written_on task/meeting/call_log: notes on that record's linked tasks/meetings/calls.
    created_by: author user ID or list of IDs.
    owner: note owner user ID or list (lead/deal/contact/company notes only).
    created_from / created_to: YYYY-MM-DD (whole day in time_zone) or ISO datetime.
    date_range: instead of from/to - today, yesterday, current_week, last_week,
      current_month, last_month, last_7_days, last_30_days, last_<N>_days, ...
    filters: other rules, [{field: "createdBy"|"ownerId"|"createdAt", operator, value}].
    time_zone: the user's IANA timezone, from get_current_user.
    sort: "desc" (newest first) or "asc". page: 0-based. size: 1-100 (default 10).
    """
    try:
        _reset_api_call_count()
        return json.dumps(await search_notes_logic({
            "entity_type": entity_type, "entity_id": entity_id, "written_on": written_on,
            "created_by": created_by, "owner": owner, "created_from": created_from, "created_to": created_to,
            "date_range": date_range, "time_zone": time_zone,
            "filters": [f.model_dump() if isinstance(f, BaseModel) else f for f in filters or []],
            "sort": sort, "page": page, "size": size,
        }))
    except ValueError as e:
        return f"✗ {str(e)}"
    except KylasAPIError as e:
        return f"✗ Failed to search notes: {e.message}\n  Details: {e.response_body}"
    except Exception as e:
        logger.exception("search_notes")
        return f"✗ Unexpected error: {str(e)}"


# ---------------------------------------------------------------------------
# By-Term Search Logic Functions
# ---------------------------------------------------------------------------

async def search_leads_by_term_logic(
    search_term: str,
    page: int = 0,
    size: int = 20,
    sort: Optional[str] = "updatedAt,desc",
) -> str:
    """Search leads by a single term across multiple fields via POST /search/lead with multi_field jsonRule."""
    term = (search_term or "").strip()
    if not term:
        return "Error: search_term cannot be empty."
    json_rule = _multi_field_json_rule(term)
    payload = {
        "fields": ["id", "firstName", "lastName", "emails", "phoneNumbers", "ownerId", "companyName", "createdAt"],
        "jsonRule": json_rule,
    }
    params = {"page": page, "size": min(size, 100)}
    if sort:
        params["sort"] = sort
    logger.info("Searching leads by term: %r", term)
    async with get_client() as client:
        response = await client.post("/v1/search/lead", params=params, json=payload)
        data = await handle_api_response(response, "Search leads by term")
    results = data.get("content", data.get("data", []))
    total = data.get("totalElements", data.get("total", len(results)))
    total_pages = data.get("totalPages", 1)
    if not results:
        return f"No leads found matching '{term}'. (Total in DB: {total})"
    lines = [f"Found {len(results)} lead(s) for '{term}' (page {page + 1} of {total_pages}, total {total})", "-" * 60]
    for lead in results:
        lid = lead.get("id", "?")
        fn = lead.get("firstName") or ""
        ln = lead.get("lastName") or ""
        name = f"{fn} {ln}".strip() or "—"
        email = _extract_primary_email(lead.get("emails"))
        phone = _extract_primary_phone(lead.get("phoneNumbers"))
        lines.append(f"• ID: {lid} | Name: {name} | Email: {email} | Phone: {phone}")
    lines.append("-" * 60)
    return "\n".join(lines)


async def search_contacts_by_term_logic(
    search_term: str,
    page: int = 0,
    size: int = 20,
    sort: Optional[str] = "updatedAt,desc",
) -> str:
    """Search contacts by a single term across multiple fields via POST /search/contact with multi_field jsonRule."""
    term = (search_term or "").strip()
    if not term:
        return "Error: search_term cannot be empty."
    json_rule = _multi_field_json_rule(term)
    payload = {
        "fields": ["id", "firstName", "lastName", "emails", "phoneNumbers", "ownerId", "department", "designation", "createdAt"],
        "jsonRule": json_rule,
    }
    params = {"page": page, "size": min(size, 100)}
    if sort:
        params["sort"] = sort
    logger.info("Searching contacts by term: %r", term)
    async with get_client() as client:
        response = await client.post("/v1/search/contact", params=params, json=payload)
        data = await handle_api_response(response, "Search contacts by term")
    results = data.get("content", data.get("data", []))
    total = data.get("totalElements", data.get("total", len(results)))
    total_pages = data.get("totalPages", 1)
    if not results:
        return f"No contacts found matching '{term}'. (Total in DB: {total})"
    lines = [f"Found {len(results)} contact(s) for '{term}' (page {page + 1} of {total_pages}, total {total})", "-" * 60]
    for contact in results:
        cid = contact.get("id", "?")
        fn = contact.get("firstName") or ""
        ln = contact.get("lastName") or ""
        name = f"{fn} {ln}".strip() or "—"
        email = _extract_primary_email(contact.get("emails"))
        phone = _extract_primary_phone(contact.get("phoneNumbers"))
        lines.append(f"• ID: {cid} | Name: {name} | Email: {email} | Phone: {phone}")
    lines.append("-" * 60)
    return "\n".join(lines)


async def search_tasks_by_term_logic(
    search_term: str,
    page: int = 0,
    size: int = 20,
    sort: Optional[str] = "updatedAt,desc",
) -> str:
    """Search tasks by a single term across multiple fields via POST /tasks/search with multi_field jsonRule."""
    term = (search_term or "").strip()
    if not term:
        return "Error: search_term cannot be empty."
    json_rule = _multi_field_json_rule(term)
    payload = {
        "fields": ["id", "name", "status", "priority", "dueDate", "assignedTo", "relation", "createdAt"],
        "jsonRule": json_rule,
    }
    params = {"page": page, "size": min(size, 100)}
    if sort:
        params["sort"] = sort
    logger.info("Searching tasks by term: %r", term)
    async with get_client() as client:
        response = await client.post("/v1/tasks/search", params=params, json=payload)
        data = await handle_api_response(response, "Search tasks by term")
    results = data.get("content", data.get("data", []))
    total = data.get("totalElements", data.get("total", len(results)))
    total_pages = data.get("totalPages", 1)
    if not results:
        return f"No tasks found matching '{term}'. (Total in DB: {total})"
    lines = [f"Found {len(results)} task(s) for '{term}' (page {page + 1} of {total_pages}, total {total})", "-" * 60]
    for task in results:
        tid = task.get("id", "?")
        name = task.get("name", "—")
        status = task.get("status", "—")
        priority = task.get("priority", "—")
        due_date = _epoch_to_iso_utc(task.get("dueDate", "—"))
        lines.append(f"• ID: {tid} | Name: {name} | Status: {status} | Priority: {priority} | Due: {due_date}")
    lines.append("-" * 60)
    return "\n".join(lines)


async def search_companies_by_term_logic(
    search_term: str,
    page: int = 0,
    size: int = 20,
    sort: Optional[str] = "updatedAt,desc",
) -> str:
    """Search companies by a single term across multiple fields via POST /search/company with multi_field jsonRule."""
    term = (search_term or "").strip()
    if not term:
        return "Error: search_term cannot be empty."
    json_rule = _multi_field_json_rule(term)
    payload = {
        "fields": ["id", "name", "website", "emails", "phoneNumbers", "ownerId", "createdAt"],
        "jsonRule": json_rule,
    }
    params = {"page": page, "size": min(size, 100)}
    if sort:
        params["sort"] = sort
    logger.info("Searching companies by term: %r", term)
    async with get_client() as client:
        response = await client.post("/v1/search/company", params=params, json=payload)
        data = await handle_api_response(response, "Search companies by term")
    results = data.get("content", data.get("data", []))
    total = data.get("totalElements", data.get("total", len(results)))
    total_pages = data.get("totalPages", 1)
    if not results:
        return f"No companies found matching '{term}'. (Total in DB: {total})"
    lines = [f"Found {len(results)} company/ies for '{term}' (page {page + 1} of {total_pages}, total {total})", "-" * 60]
    for company in results:
        cid = company.get("id", "?")
        name = company.get("name", "—")
        website = company.get("website", "—") or "—"
        email = _extract_primary_email(company.get("emails"))
        phone = _extract_primary_phone(company.get("phoneNumbers"))
        lines.append(f"• ID: {cid} | Name: {name} | Website: {website} | Email: {email} | Phone: {phone}")
    lines.append("-" * 60)
    return "\n".join(lines)


async def search_meetings_by_term_logic(
    search_term: str,
    page: int = 0,
    size: int = 20,
    sort: Optional[str] = "from,desc",
) -> str:
    """Search meetings by title field only (meetings API does not support multi_field search)."""
    term = (search_term or "").strip()
    if not term:
        return "Error: search_term cannot be empty."
    json_rule = {
        "rules": [
            {
                "id": "title",
                "field": "title",
                "type": "string",
                "input": "text",
                "operator": "contains",
                "value": term,
            }
        ],
        "condition": "AND",
        "valid": True,
    }
    payload = {"jsonRule": json_rule}
    sort = _normalize_meeting_sort(sort)
    params = {"page": _meetings_search_api_page(page), "size": min(size, 500), "sort": sort}
    logger.info("Searching meetings by term (title only): %r", term)
    async with get_client() as client:
        response = await client.post("/v1/meetings/search", params=params, json=payload)
        data = await handle_api_response(response, "Search meetings by term")
    results = data.get("content", data.get("data", []))
    total = data.get("totalElements", data.get("total", len(results)))
    total_pages = data.get("totalPages", 1)
    if not results:
        return f"No meetings found matching '{term}' in title. (Total in DB: {total})"
    lines = [f"Found {len(results)} meeting(s) with title matching '{term}' (page {page + 1} of {total_pages}, total {total})", "-" * 60]
    for m in results:
        lines.append(_format_meeting_summary_line(m))
    lines.append("-" * 60)
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Quotation field instructions / get / search logic
# ---------------------------------------------------------------------------

async def _fetch_quotation_fields() -> List[Dict[str, Any]]:
    """Fetch quotation field metadata (GET /quotations/fields). Returns list of active field dicts."""
    async with get_client() as client:
        response = await client.get("/v1/quotations/fields", params={"page": 0, "size": 100})
        data = await handle_api_response(response, "Fetch quotation fields")
        if isinstance(data, list):
            fields = data
        elif isinstance(data, dict):
            fields = data.get("data", data.get("content", []))
        else:
            fields = []
        return [f for f in fields if f.get("active", True)]



async def get_quotation_field_instructions_logic(
    fields_meta: Optional[List[Dict[str, Any]]] = None,
    requested_picklists: Optional[set] = None,
) -> str:
    fields = fields_meta if fields_meta is not None else await _fetch_quotation_fields()
    standard = [f for f in fields if f.get("standard", False)]
    custom = [f for f in fields if not f.get("standard", False)]
    large_fields = {n.lower() for n in _BUCKET_PICKLIST_RULES.get("quotation", {}).get("large", set())}
    lines = [
        "=" * 60,
        "KYLAS CRM - QUOTATION FIELDS CHEAT SHEET",
        "=" * 60,
        "",
        "## STANDARD FIELDS",
        "-" * 40,
    ]
    for f in standard:
        lines.extend(_format_field(f, include_filterable=True, large_fields=large_fields, requested_picklists=requested_picklists))
    if custom:
        lines.extend(["", "## CUSTOM FIELDS", "-" * 40])
        for f in custom:
            lines.extend(_format_field(f, include_filterable=True, large_fields=large_fields, requested_picklists=requested_picklists))
    lines.extend(["", "=" * 60, "END OF CHEAT SHEET", "=" * 60])
    return "\n".join(lines)


@mcp.tool()
async def get_quotation_field_instructions() -> str:
    """
    Get all quotation fields for the current tenant. CALL THIS FIRST before searching or filtering quotations.
    Returns a cheat sheet with API names (standard fields), Field IDs (custom fields), Picklist Option IDs,
    and which fields are [FILTERABLE] for search_entity("quotation", ...).
    """
    try:
        _reset_api_call_count()
        logger.info("Fetching quotation field instructions")
        return await get_quotation_field_instructions_logic()
    except KylasAPIError as e:
        return f"Error: {e.message}"
    except Exception as e:
        logger.exception("get_quotation_field_instructions")
        return f"Unexpected error: {str(e)}"


def _format_quotation_for_display(q: Dict[str, Any]) -> str:
    """Format a quotation object into a readable multi-line string."""
    def _name_of(obj: Any) -> str:
        if isinstance(obj, dict):
            return obj.get("name") or (str(obj.get("id")) if obj.get("id") is not None else "—")
        return str(obj) if obj is not None else "—"

    lines = ["=" * 60, "QUOTATION DETAILS", "=" * 60]
    lines.append(f"ID: {q.get('id', '—')}")
    lines.append(f"Quotation Number: {q.get('quotationNumber', '—')}")
    lines.append(f"Summary: {q.get('summary', '—')}")
    status = q.get("status")
    lines.append(f"Status: {_name_of(status)}")

    def _money(v: Any) -> Any:
        return v.get("value") if isinstance(v, dict) else (v if v is not None else "—")

    lines.append(f"Sub Total: {_money(q.get('subTotal'))}")
    lines.append(f"Grand Total: {_money(q.get('grandTotal'))}")
    lines.append(f"Valid Till: {_epoch_to_iso_utc(q.get('validTill', '—'))}")
    lines.append(f"Owner: {_name_of(q.get('owner'))}")
    lines.append(f"Associated Deal: {_name_of(q.get('associatedDeal'))}")
    lines.append(f"Associated Company: {_name_of(q.get('associatedCompany'))}")
    contacts = q.get("associatedContacts") or []
    if contacts:
        lines.append("Associated Contacts: " + ", ".join(_name_of(c) for c in contacts))
    lines.append(f"Created At: {_epoch_to_iso_utc(q.get('createdAt', '—'))}")
    lines.append(f"Updated At: {_epoch_to_iso_utc(q.get('updatedAt', '—'))}")
    # Products
    products = q.get("products") or []
    lines.append("")
    if products:
        lines.append(f"Products ({len(products)}):")
        for prod in products:
            prod_name = prod.get("name") or f"ID:{prod.get('id', '?')}"
            qty = prod.get("quantity", "?")
            price_obj = prod.get("price") or {}
            unit_price = price_obj.get("value") if isinstance(price_obj, dict) else price_obj
            total = prod.get("totalAmount")
            total_val = total.get("value") if isinstance(total, dict) else total
            lines.append(f"  • {prod_name:<24} qty: {qty}  unit: {unit_price}  total: {total_val}")
    else:
        lines.append("Products: —")
    # Custom fields
    custom = q.get("customFieldValues") or {}
    if custom:
        lines.append("")
        lines.append("Custom fields:")
        for k, v in custom.items():
            lines.append(f"  {k}: {v}")
    lines.append("=" * 60)
    return "\n".join(lines)


async def get_quotation_logic(quotation_id: int) -> Dict[str, Any]:
    """Fetch a single quotation by ID (GET /quotations/{id})."""
    quotation_id = int(quotation_id)
    async with get_client() as client:
        response = await client.get(f"/v1/quotations/{quotation_id}")
        return await handle_api_response(response, "Get quotation")


@mcp.tool()
async def get_quotation(quotation_id: int) -> str:
    """
    Get full details of a quotation by ID (GET /quotations/{id}). Use when the user asks for complete
    quotation info (products, totals, associated deal/company/contacts).
    quotation_id: The quotation ID (e.g. from search_entity("quotation", ...) results).
    """
    try:
        _reset_api_call_count()
        q = await get_quotation_logic(quotation_id)
        return _format_quotation_for_display(q)
    except KylasAPIError as e:
        return f"✗ Failed to get quotation: {e.message}\n  Details: {e.response_body}"
    except Exception as e:
        logger.exception("get_quotation")
        return f"✗ Unexpected error: {str(e)}"


async def search_quotations_logic(
    filters: List[Dict[str, Any]],
    page: int = 0,
    size: int = 20,
    sort: Optional[str] = "updatedAt,desc",
) -> str:
    """Search quotations with jsonRule (POST /quotations/search); only filterable fields allowed."""
    fields_list = await _fetch_quotation_fields()
    filterable_map = _get_filterable_fields_map(fields_list)
    if not filterable_map:
        return "No filterable quotation fields found for this tenant."
    sortable = {f.get("name") for f in fields_list if f.get("sortable") and f.get("name")}

    default_tz = None
    date_field_types = {"DATETIME_PICKER", "DATE", "DATE_PICKER"}
    for f in filters:
        fn = f.get("field")
        if fn and fn in filterable_map and filterable_map[fn].get("type") in date_field_types and not f.get("timeZone"):
            try:
                user = await _fetch_current_user()
                default_tz = user.get("timezone") or DEFAULT_TIMEZONE
            except Exception:
                default_tz = DEFAULT_TIMEZONE
            break

    json_rule, err = _build_search_json_rule(
        filters, filterable_map, default_timezone=default_tz,
        internal_name_fields=_BUCKET_PICKLIST_RULES.get("quotation", {}).get("internal_name", set()),
    )
    if err:
        return f"Invalid filters: {err}"
    payload = {"jsonRule": json_rule}
    params: Dict[str, Any] = {"page": page, "size": min(size, 100)}
    # Only pass sort if the field is sortable; otherwise let the server apply its default.
    if sort:
        sort_by = sort.split(",")[0].strip()
        if sort_by in sortable:
            params["sort"] = sort
    logger.info("Searching quotations with %d filter(s)", len(filters))
    async with get_client() as client:
        response = await client.post("/v1/quotations/search", params=params, json=payload)
        data = await handle_api_response(response, "Search quotations")
    results = data.get("content", data.get("data", [])) if isinstance(data, dict) else []
    total = data.get("totalElements", data.get("total", len(results))) if isinstance(data, dict) else len(results)
    total_pages = data.get("totalPages", 1) if isinstance(data, dict) else 1
    if not results:
        return f"No quotations found matching the filters. (Total in DB: {total})"
    lines = [f"Found {len(results)} quotation(s) (page {page + 1} of {total_pages}, total {total})", "-" * 60]
    for q in results:
        qid = q.get("id", "?")
        number = q.get("quotationNumber", "—")
        summary = q.get("summary", "—")
        status = q.get("status")
        status_str = status.get("name", "—") if isinstance(status, dict) else (status or "—")
        gt = q.get("grandTotal")
        grand_total = gt.get("value") if isinstance(gt, dict) else (gt if gt is not None else "—")
        deal = q.get("associatedDeal")
        deal_str = deal.get("name", deal.get("id", "—")) if isinstance(deal, dict) else "—"
        lines.append(
            f"• ID: {qid} | No: {number} | Summary: {summary} | Status: {status_str} | Grand Total: {grand_total} | Deal: {deal_str}"
        )
    lines.append("-" * 60)
    return "\n".join(lines)


async def search_quotations_by_term_logic(
    search_term: str,
    page: int = 0,
    size: int = 20,
    sort: Optional[str] = "updatedAt,desc",
) -> str:
    """
    Search quotations by a free-text term across summary, quotation number, and the associated
    deal / company / contact / product names (POST /quotations/search with a multi_field jsonRule).
    """
    term = (search_term or "").strip()
    if not term:
        return "Error: search_term cannot be empty."
    # Determine sortable fields so we only pass a valid sort (server rejects non-sortable sorts).
    fields_list = await _fetch_quotation_fields()
    sortable = {f.get("name") for f in fields_list if f.get("sortable") and f.get("name")}
    payload = {"jsonRule": _multi_field_json_rule(term)}
    params: Dict[str, Any] = {"page": page, "size": min(size, 100)}
    if sort and sort.split(",")[0].strip() in sortable:
        params["sort"] = sort
    logger.info("Searching quotations by term: %r", term)
    async with get_client() as client:
        response = await client.post("/v1/quotations/search", params=params, json=payload)
        data = await handle_api_response(response, "Search quotations by term")
    results = data.get("content", data.get("data", [])) if isinstance(data, dict) else []
    total = data.get("totalElements", data.get("total", len(results))) if isinstance(data, dict) else len(results)
    total_pages = data.get("totalPages", 1) if isinstance(data, dict) else 1
    if not results:
        return f"No quotations found for '{term}'. (Total in DB: {total})"
    lines = [f"Found {len(results)} quotation(s) for '{term}' (page {page + 1} of {total_pages}, total {total})", "-" * 60]
    for q in results:
        qid = q.get("id", "?")
        number = q.get("quotationNumber", "—")
        summary = q.get("summary", "—")
        status = q.get("status")
        status_str = status.get("name", "—") if isinstance(status, dict) else (status or "—")
        gt = q.get("grandTotal")
        grand_total = gt.get("value") if isinstance(gt, dict) else (gt if gt is not None else "—")
        deal = q.get("associatedDeal")
        deal_str = deal.get("name", deal.get("id", "—")) if isinstance(deal, dict) else "—"
        lines.append(
            f"• ID: {qid} | No: {number} | Summary: {summary} | Status: {status_str} | Grand Total: {grand_total} | Deal: {deal_str}"
        )
    lines.append("-" * 60)
    return "\n".join(lines)


async def search_idle_quotations_logic(
    days: int,
    time_zone: Optional[str] = None,
    page: int = 0,
    size: int = 20,
    sort: Optional[str] = "updatedAt,desc",
) -> str:
    """
    Find quotations with no update for at least `days` days (updatedAt on or before now - days).
    Quotations have no activity feed, so idleness is based on updatedAt only.
    If time_zone is not provided, uses the current user's timezone.
    """
    if time_zone:
        tz = time_zone
    else:
        try:
            user = await _fetch_current_user()
            tz = user.get("timezone") or DEFAULT_TIMEZONE
        except Exception:
            tz = DEFAULT_TIMEZONE
    threshold_iso = _threshold_iso_days_ago(days, tz)
    fields_list = await _fetch_quotation_fields()
    filterable_map = _get_filterable_fields_map(fields_list)
    base = {"operator": "less_or_equal", "value": threshold_iso, "timeZone": tz}
    filters = []
    for name in ("updatedAt", "latestActivityCreatedAt"):
        if name in filterable_map:
            filters.append({"field": name, **base})
    if not filters:
        return "Error: 'updatedAt' is not filterable for quotations in this tenant. Check build_payload(\"quotation.search\")'s tenant_filterable_fields."
    return await search_quotations_logic(filters, page=page, size=size, sort=sort)



_LARGE_COMPANY_PICKLISTS = {
    "country", "companycountry",
    "companyindustry", "industry",
    "companybusinesstype", "businesstype",
}
_BUCKET_PICKLIST_RULES: Dict[str, Dict[str, set]] = {
    "lead": {
        "large": {"timezone", "requirementcurrency"} | _LARGE_COMPANY_PICKLISTS,
        "internal_name": PICKLIST_FIELDS_USE_INTERNAL_NAME,
    },
    "contact": {
        "large": {"timezone", "requirementcurrency"} | _LARGE_COMPANY_PICKLISTS,
        "internal_name": PICKLIST_FIELDS_USE_INTERNAL_NAME,
    },
    "company": {
        "large": {"timezone"} | _LARGE_COMPANY_PICKLISTS,
        "internal_name": COMPANY_PICKLIST_FIELDS_USE_INTERNAL_NAME,
    },
    "meeting": {
        "large": {"timezone"},
        "internal_name": MEETING_PICKLIST_FIELDS_USE_INTERNAL_NAME,
    },
    "deal": {
        "large": set(),
        "internal_name": DEAL_PICKLIST_FIELDS_USE_INTERNAL_NAME,
    },
    "task": {
        "large": set(),
        "internal_name": TASK_PICKLIST_FIELDS_USE_INTERNAL_NAME,
    },
    "call_log": {
        "large": set(),
        "internal_name": CALL_LOG_PICKLIST_FIELDS_USE_INTERNAL_NAME,
    },
    # quotation has no create/update entry in the registry, so this row never
    # feeds a create/update tenant_fields_reference — listed only for completeness.
    "quotation": {
        "large": set(),
        "internal_name": set(),
    },
}
