"""Generic entity tools, the YAML registry tools (list_tool/build_payload/execute_request) and tool-surface finalization."""

import inspect
import json
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import yaml
from fastmcp.tools.tool import ToolResult
from mcp.types import TextContent

from app import resource_links
from app.config import logger
from app.server import mcp
from app.client import KylasAPIError, _reset_api_call_count
from app.helpers import OPERATOR_MAPPING, _build_search_json_rule, compact_text
from app.reports import REPORT_PREVIEW_SCHEMA, create_report_logic, preview_report_logic
from app.setup import (
    setup_fields_logic,
    setup_installed_apps_logic,
    setup_marketplace_apps_logic,
    setup_profile_details_logic,
    setup_profiles_logic,
    setup_reports_logic,
    setup_snapshot_logic,
    setup_usage_logic,
)
from app.config_write import AlreadyExistsError
from app.email_templates import (create_email_template_logic, email_template_variables_logic,
                                 search_email_templates_logic, set_email_template_active_logic,
                                 update_email_template_logic)
from app.smart_lists import create_smart_list_logic, search_smart_lists_logic, update_smart_list_logic
from app.fields import create_field_logic, set_field_active_logic, update_field_logic
from app.goals import (create_goal_logic, goal_options_logic, search_goals_logic, set_goal_active_logic,
                       update_goal_logic)
from app.pipelines import create_pipeline_logic, set_pipeline_active_logic, update_pipeline_logic
from app.products import create_product_logic, update_product_logic
from app.profiles import create_profile_logic, update_profile_logic
from app.teams import create_team_logic, search_teams_logic, set_team_active_logic, update_team_logic
from app.users import (invite_user_logic, resend_invite_logic, search_users_logic, set_user_active_logic,
                       update_user_logic)
from app.entities import (
    _build_call_log_search_json_rule,
    _build_company_search_json_rule,
    _build_deal_search_json_rule,
    _build_meeting_search_json_rule,
    _fetch_call_log_fields,
    _fetch_company_fields,
    _fetch_contact_fields,
    _fetch_deal_fields,
    _fetch_lead_fields,
    _fetch_meeting_fields,
    _fetch_quotation_fields,
    _fetch_task_fields,
    cancel_meeting,
    create_call_log_logic,
    create_company_logic,
    create_contact_logic,
    create_deal_logic,
    create_lead_logic,
    create_meeting_logic,
    create_note_logic,
    create_task_logic,
    delete_meeting,
    get_call_log_field_instructions_logic,
    get_call_logs,
    get_company_field_instructions_logic,
    get_company_logic,
    get_contact_field_instructions_logic,
    get_contact_logic,
    get_deal_field_instructions_logic,
    get_deal_logic,
    get_lead_field_instructions_logic,
    get_lead_logic,
    get_meeting_field_instructions_logic,
    get_meeting_logic,
    get_pipeline_details_logic,
    get_quotation_field_instructions_logic,
    get_quotation_logic,
    get_task_field_instructions_logic,
    get_task_logic,
    lookup_entity_for_task,
    lookup_meeting_related_entity,
    lookup_pipelines_logic,
    lookup_products_logic,
    lookup_teams_logic,
    lookup_campaigns_logic,
    get_campaign_activities_logic,
    lookup_goals_logic,
    get_goal_details_logic,
    lookup_users_logic,
    parse_datetime_to_utc_iso_tool,
    search_call_logs_logic,
    search_companies_by_term_logic,
    search_companies_logic,
    search_contacts_by_term_logic,
    search_contacts_logic,
    search_deals_by_term_logic,
    search_deals_logic,
    search_idle_companies_logic,
    search_idle_deals_logic,
    search_idle_leads_logic,
    search_idle_quotations_logic,
    search_leads_by_term_logic,
    search_leads_logic,
    search_meetings_by_term_logic,
    search_meetings_logic,
    search_quotations_by_term_logic,
    search_quotations_logic,
    search_tasks_by_term_logic,
    search_tasks_logic,
    search_tasks_with_any_relation,
    update_call_log_logic,
    update_company_logic,
    update_contact_logic,
    update_deal_logic,
    update_lead_logic,
    update_meeting_logic,
    update_task_logic,
)

# ---------------------------------------------------------------------------
# Entity Configuration Dictionary for Generic Search Tool Dispatch
# ---------------------------------------------------------------------------

_ENTITY_CONFIG = {
    "lead": {
        "get_fn": get_lead_logic,
        "search_fn": search_leads_logic,
        "by_term_fn": search_leads_by_term_logic,
        "idle_fn": search_idle_leads_logic,
        "search_fields": ["id", "firstName", "lastName", "emails", "phoneNumbers", "ownerId", "companyName", "createdAt"],
        "search_endpoint": "/search/lead",
        "search_page_offset": 0,
        "search_rule_builder": _build_search_json_rule,
        "normalize": True,
        "field_fmt": "standard",
    },
    "contact": {
        "get_fn": get_contact_logic,
        "search_fn": search_contacts_logic,
        "by_term_fn": search_contacts_by_term_logic,
        "idle_fn": None,
        "search_fields": ["id", "firstName", "lastName", "emails", "phoneNumbers", "ownerId", "department", "designation", "createdAt"],
        "search_endpoint": "/search/contact",
        "search_page_offset": 0,
        "search_rule_builder": _build_search_json_rule,
        "normalize": True,
        "field_fmt": "standard",
    },
    "task": {
        "get_fn": get_task_logic,
        "search_fn": search_tasks_logic,
        "by_term_fn": search_tasks_by_term_logic,
        "idle_fn": None,
        "search_fields": ["id", "name", "status", "priority", "dueDate", "assignedTo", "relation", "createdAt"],
        "search_endpoint": "/tasks/search",
        "search_page_offset": 0,
        "search_rule_builder": _build_search_json_rule,
        "normalize": True,
        "field_fmt": "standard",
    },
    "deal": {
        "get_fn": get_deal_logic,
        "search_fn": search_deals_logic,
        "by_term_fn": search_deals_by_term_logic,
        "idle_fn": search_idle_deals_logic,
        "search_fields": ["id", "name", "value", "currency", "closingDate", "ownerId", "createdAt", "actualValue", "estimatedValue"],
        "search_endpoint": "/search/deal",
        "search_page_offset": 0,
        "search_rule_builder": _build_deal_search_json_rule,
        "normalize": True,
        "field_fmt": "standard",
    },
    "company": {
        "get_fn": get_company_logic,
        "search_fn": search_companies_logic,
        "by_term_fn": search_companies_by_term_logic,
        "idle_fn": search_idle_companies_logic,
        "search_fields": ["id", "name", "website", "emails", "phoneNumbers", "ownerId", "createdAt"],
        "search_endpoint": "/search/company",
        "search_page_offset": 0,
        "search_rule_builder": _build_company_search_json_rule,
        "normalize": True,
        "field_fmt": "standard",
    },
    "meeting": {
        "get_fn": get_meeting_logic,
        "search_fn": search_meetings_logic,
        "by_term_fn": search_meetings_by_term_logic,
        "idle_fn": None,
        "search_fields": None,
        "search_endpoint": "/meetings/search",
        "search_page_offset": 0,
        "search_rule_builder": _build_meeting_search_json_rule,
        "normalize": False,
        "field_fmt": "meeting",
    },
    "call_log": {
        "search_fn": search_call_logs_logic,
        "by_term_fn": None,
        "idle_fn": None,
        "search_fields": None,
        "search_endpoint": "/call-logs/search",
        "search_page_offset": 0,
        "search_rule_builder": _build_call_log_search_json_rule,
        "normalize": False,
        "field_fmt": "meeting",
    },
    "quotation": {
        "get_fn": get_quotation_logic,
        "search_fn": search_quotations_logic,
        "by_term_fn": search_quotations_by_term_logic,
        "idle_fn": search_idle_quotations_logic,
        "search_fields": ["id", "quotationNumber", "summary", "status", "grandTotal", "associatedDeal", "updatedAt"],
        "search_endpoint": "/quotations/search",
        "search_page_offset": 0,
        "search_rule_builder": _build_search_json_rule,
        "normalize": True,
        "field_fmt": "standard",
    },
}


# ---------------------------------------------------------------------------
# CRUD Config for generic create/update/get tools
# ---------------------------------------------------------------------------

_ENTITY_CRUD_CONFIG: Dict[str, Dict[str, Any]] = {
    "lead": {
        "create_fn": create_lead_logic,
        "update_fn": update_lead_logic,
        "name_fn": lambda r: (f"{r.get('firstName', '')} {r.get('lastName', '')}".strip() or "Lead"),
    },
    "contact": {
        "create_fn": create_contact_logic,
        "update_fn": update_contact_logic,
        "name_fn": lambda r: (f"{r.get('firstName', '')} {r.get('lastName', '')}".strip() or "Contact"),
    },
    "deal": {
        "create_fn": create_deal_logic,
        "update_fn": update_deal_logic,
        "name_fn": lambda r: r.get("name", "Deal"),
    },
    "task": {
        "create_fn": create_task_logic,
        "update_fn": update_task_logic,
        "name_fn": lambda r: r.get("name", "Task"),
    },
    "company": {
        "create_fn": create_company_logic,
        "update_fn": update_company_logic,
        "name_fn": lambda r: r.get("name", "Company"),
    },
    "meeting": {
        "create_fn": create_meeting_logic,
        "update_fn": update_meeting_logic,
        "name_fn": lambda r: r.get("title", "Meeting"),
    },
    "call_log": {
        "create_fn": create_call_log_logic,
        "update_fn": update_call_log_logic,
        "name_fn": lambda r: f"{r.get('callType', '')} / {r.get('outcome', '')}",
    },
    "report": {
        "create_fn": create_report_logic,
        "name_fn": lambda r: r.get("name", "Report"),
    },
    "note": {
        "create_fn": create_note_logic,
        "name_fn": lambda r: f"Note for {r.get('targetEntityType', '')} {r.get('targetEntityId', '')}",
    },
}


# ---------------------------------------------------------------------------
# Generic Get Router
#
# Mirrors search_entity_logic's shape (entity_type -> _ENTITY_CONFIG lookup ->
# real per-entity function), added so execute_request has a single generic
# router to call for "get" intents too, the same pattern as search/create/
# update. Scoped to whichever buckets have a "get_fn" wired in _ENTITY_CONFIG
# (currently lead, contact) — add one line there to extend to more buckets.
#
# Deliberately does NOT swallow exceptions into a formatted string the way
# search_entity_logic/search_entity_by_term_logic/search_idle_entities_logic
# do — get_lead_logic/get_contact_logic themselves already raise on failure
# rather than returning an error string, so this stays a thin,
# exception-propagating pass-through to match them, and to give
# execute_request a real signal to build its ok/error envelope from.
# ---------------------------------------------------------------------------

async def get_entity_logic(entity_type: str, entity_id: int) -> Any:
    cfg = _ENTITY_CONFIG.get(entity_type)
    if not cfg:
        raise ValueError(f"Unknown entity_type '{entity_type}'. Valid: {', '.join(_ENTITY_CONFIG.keys())}")
    get_fn = cfg.get("get_fn")
    if not get_fn:
        raise ValueError(f"Entity type '{entity_type}' does not support get.")
    return await get_fn(entity_id)


# ---------------------------------------------------------------------------
# Generic Search Tool
# ---------------------------------------------------------------------------

async def search_entity_logic(
    entity_type: str,
    filters: List[Dict[str, Any]],
    page: int = 0,
    size: int = 20,
    sort: Optional[str] = "createdAt,desc",
) -> str:
    """Logic for generic entity search."""
    # Validate entity_type
    cfg = _ENTITY_CONFIG.get(entity_type)
    if not cfg:
        valid_types = ", ".join(_ENTITY_CONFIG.keys())
        return f"Unknown entity_type '{entity_type}'. Valid: {valid_types}"

    # Check if entity has a search function
    search_fn = cfg.get("search_fn")
    if not search_fn:
        return f"Entity type '{entity_type}' does not support search."

    # Validate filters for entities that require them
    if entity_type not in ("meeting", "call_log"):
        if not filters:
            return "Error: filters cannot be empty for this entity type. Provide at least one filter."

    # Handle pagination offset (meeting/call_log are 1-based)
    page_offset = cfg.get("search_page_offset", 0)
    api_page = page + page_offset

    # Call the entity-specific search logic
    try:
        result = await search_fn(filters, page=api_page, size=size, sort=sort)
        return result
    except KylasAPIError as e:
        # Kylas's own reason (e.g. which sort or filter it refused), not just
        # "<operation> failed: 422".
        detail = f"\n  Details: {e.response_body}" if e.response_body else ""
        return f"Error searching {entity_type}: {e.message}{detail}"
    except Exception as e:
        return f"Error searching {entity_type}: {str(e)}"


@mcp.tool()
async def search_entity(
    entity_type: str,
    filters: List[Dict[str, Any]],
    page: int = 0,
    size: int = 20,
    sort: Optional[str] = "createdAt,desc",
) -> str:
    """
    Search/filter any entity type (lead, contact, task, deal, company, meeting, call_log).
    Use this tool instead of entity-specific search tools.

    Valid entity_type values: lead, contact, task, deal, company, meeting, call_log, quotation

    filters: List of filter objects. Each must have:
      - field (str): Field internal/API name (e.g. firstName, country, source, createdAt).
      - operator (str): One of the allowed operators for that field type.
      - value: Value to compare (type depends on field type).
      - timeZone (str, optional): For date/datetime filters.
      - type (str, optional): Field type. If omitted, inferred from schema.

    For lead/contact/task/deal/company: Filters are REQUIRED (non-empty).
    For meeting/call_log: Filters are OPTIONAL (empty = all records).

    page: 0-based page for lead/contact/task/deal/company; 1-based for meeting/call_log (default 0).
    size: Page size, max 100 (max 500 for meeting/call_log) (default 20).
    sort: Sort e.g. "createdAt,desc" (default).

    Task association examples (replaces search_tasks_for_* tools):
      - search_entity("task", [{"field": "associatedLeads", "operator": "equal", "value": lead_id}])
      - search_entity("task", [{"field": "associatedContacts", "operator": "equal", "value": contact_id}])
      - search_entity("task", [{"field": "associatedDeals", "operator": "equal", "value": deal_id}])
      - search_entity("task", [{"field": "associatedCompanies", "operator": "equal", "value": company_id}])

    Meeting owner/organizer examples (DO NOT use search_entity_by_term):
      - search_entity("meeting", [{"field": "owner", "operator": "equal", "value": user_id}])
      - search_entity("meeting", [{"field": "organizer", "operator": "equal", "value": user_id}])
    """
    return await search_entity_logic(entity_type, filters, page, size, sort)


async def search_entity_by_term_logic(
    entity_type: str,
    search_term: str,
    page: int = 0,
    size: int = 20,
    sort: Optional[str] = "updatedAt,desc",
) -> str:
    """Logic for generic entity search by term."""
    # Validate entity_type
    cfg = _ENTITY_CONFIG.get(entity_type)
    if not cfg:
        valid_types = ", ".join([k for k, v in _ENTITY_CONFIG.items() if v.get("by_term_fn")])
        return f"Unknown entity_type '{entity_type}'. Valid: {valid_types}"

    # Check if entity supports by_term search
    by_term_fn = cfg.get("by_term_fn")
    if not by_term_fn:
        return f"Entity type '{entity_type}' does not support search by term."

    # Handle pagination offset (meeting is 1-based)
    page_offset = cfg.get("search_page_offset", 0)
    api_page = page + page_offset

    # Call the entity-specific by_term logic
    try:
        _reset_api_call_count()
        result = await by_term_fn(search_term, page=api_page, size=size, sort=sort)
        return result
    except KylasAPIError as e:
        return f"✗ Search failed: {e.message}\n  Details: {e.response_body}"
    except Exception as e:
        logger.exception("search_entity_by_term_logic")
        return f"✗ Unexpected error: {str(e)}"


@mcp.tool()
async def search_entity_by_term(
    entity_type: str,
    search_term: str,
    page: int = 0,
    size: int = 20,
    sort: Optional[str] = "updatedAt,desc",
) -> str:
    """
    Search/filter any entity type by a free-text search term (lead, contact, task, deal, company, meeting).
    Use this tool ONLY when the user provides a specific search term (e.g. a name, email, or keyword).

    ⚠️ NEVER use this tool with wildcard characters ("*"), empty strings, or blank terms.
    ⚠️ NEVER use this tool when the user asks for "all" records (e.g. "show all leads", "list all contacts").
       → For "all" / "list" queries, use `search_entity` with a date filter (e.g. updatedAt >= last 90 days).

    Valid entity_type values: lead, contact, task, deal, company, meeting, quotation

    search_term: A specific term to search across fields (e.g. "John", "acme@corp.com", "Acme Inc").
      - For meeting: searches 'title' field only. ⚠️ DO NOT use this tool to search/filter meetings by owner or organizer name; instead, look up their user ID and call `search_entity` with an `owner` or `organizer` filter.
      - For quotation: searches summary, quotation number, and the associated deal / company / contact / product names.
      - For others: multi-field search (first name, last name, email, phone, etc.).

    page: 0-based page for lead/contact/task/deal/company; 1-based for meeting (default 0).
    size: Page size, max 100 (max 500 for meeting) (default 20).
    sort: Sort e.g. "updatedAt,desc" (default).
    """
    return await search_entity_by_term_logic(entity_type, search_term, page, size, sort)


async def search_idle_entities_logic(
    entity_type: str,
    days: int,
    time_zone: Optional[str] = None,
    page: int = 0,
    size: int = 20,
    sort: Optional[str] = "createdAt,desc",
) -> str:
    """Logic for searching idle entities."""
    # Validate entity_type
    cfg = _ENTITY_CONFIG.get(entity_type)
    if not cfg:
        valid_types = "lead, deal, company"
        return f"Unknown entity_type '{entity_type}'. Valid: {valid_types}"

    # Check if entity supports idle search
    idle_fn = cfg.get("idle_fn")
    if not idle_fn:
        return f"Entity type '{entity_type}' does not support idle entity search. Valid types: lead, deal, company"

    # Handle pagination offset
    page_offset = cfg.get("search_page_offset", 0)
    api_page = page + page_offset

    # Call the entity-specific idle logic
    try:
        _reset_api_call_count()
        result = await idle_fn(days, time_zone=time_zone, page=api_page, size=size, sort=sort)
        return result
    except KylasAPIError as e:
        return f"✗ Search idle entities failed: {e.message}\n  Details: {e.response_body}"
    except Exception as e:
        logger.exception("search_idle_entities_logic")
        return f"✗ Unexpected error: {str(e)}"


@mcp.tool()
async def search_idle_entities(
    entity_type: str,
    days: int,
    time_zone: Optional[str] = None,
    page: int = 0,
    size: int = 20,
    sort: Optional[str] = "createdAt,desc",
) -> str:
    """
    Search entities that have been idle (no recent activity) for N days.
    Use this tool to find stale or neglected records.

    Valid entity_type values: lead, deal, company, quotation
    (quotation has no activity feed, so idleness is based on updatedAt only.)

    days: Number of days of inactivity (e.g., 30 = last updated >30 days ago).
    time_zone: Timezone for date calculation (optional; defaults to current user's timezone or server default).
    page: 0-based page (default 0).
    size: Page size, max 100 (default 20).
    sort: Sort e.g. "createdAt,desc" (default).
    """
    return await search_idle_entities_logic(entity_type, days, time_zone, page, size, sort)


# ---------------------------------------------------------------------------
# Generic CRUD Tools
# ---------------------------------------------------------------------------
#
# create_entity_logic/update_entity_logic are the actual dispatch logic that
# used to live only inline inside the create_entity/update_entity tool
# bodies below. Extracted so execute_request can call the SAME dispatch
# (bucket -> _ENTITY_CRUD_CONFIG -> real create_fn/update_fn) directly and
# get the raw created/updated record back, instead of going through the
# tool's own "✓ ... created successfully" string formatting. The tools below
# now call these too, so there is exactly one real implementation of this
# dispatch, not two. Raises ValueError on an unknown entity_type (the tools'
# own "✗ Unknown entity_type" message, as an exception instead of a string)
# so a real caller needing an ok/fail signal — execute_request — gets one,
# without the tools' user-facing string format changing at all.
# ---------------------------------------------------------------------------

async def create_entity_logic(entity_type: str, field_values: Dict[str, Any]) -> Dict[str, Any]:
    cfg = _ENTITY_CRUD_CONFIG.get(entity_type)
    if not cfg:
        valid = ", ".join(_ENTITY_CRUD_CONFIG.keys())
        raise ValueError(f"Unknown entity_type '{entity_type}'. Valid: {valid}")
    _reset_api_call_count()
    return await cfg["create_fn"](field_values)


async def update_entity_logic(entity_type: str, entity_id: int, field_values: Dict[str, Any]) -> Dict[str, Any]:
    cfg = _ENTITY_CRUD_CONFIG.get(entity_type)
    if not cfg:
        valid = ", ".join(_ENTITY_CRUD_CONFIG.keys())
        raise ValueError(f"Unknown entity_type '{entity_type}'. Valid: {valid}")
    _reset_api_call_count()
    return await cfg["update_fn"](entity_id, field_values)


@mcp.tool()
async def create_entity(entity_type: str, field_values: Dict[str, Any]) -> str:
    """
    Create any CRM entity. Use instead of entity-specific create tools.
    Call get_entity_field_instructions(entity_type) FIRST to get field names and IDs.

    Valid entity_type values: lead, contact, deal, task, company, meeting, call_log

    === PHONE & EMAIL RULES (apply to lead, contact, deal, company) ===
    Phone:
      - Shorthand: "phone": "9876543210" + "phone_country_code": "IN"  (2-letter code or dial prefix e.g. "+91")
      - Full array: "phoneNumbers": [{"value": "9876543210", "code": "IN", "type": "MOBILE", "primary": true}]
        Still include "phone_country_code" at top level even with full array.
      - REQUIRED: If the user gave a phone number but NO country/dial code, DO NOT call this tool — ask them first.
      - REQUIRED: If the user gave a phone number but NO phone type, DO NOT call this tool — ask them first: "Is this number MOBILE, WORK, HOME, or PERSONAL?"
      - Include "phone_type": "<TYPE>" at top level alongside "phone_country_code".
      - Phone types: MOBILE, WORK, HOME, PERSONAL. First entry is primary by default.
    Email:
      - Shorthand: "email": "user@example.com"  (becomes OFFICE, primary)
      - Full array: "emails": [{"value": "user@example.com", "type": "OFFICE", "primary": true}]
      - Email types: OFFICE, PERSONAL. Exactly one must be primary.

    === FIELD_VALUES FORMAT PER ENTITY TYPE ===

    lead / contact:
      {"firstName": "Jane", "lastName": "Doe",
       "email": "jane@example.com",
       "phone": "9876543210", "phone_country_code": "IN",
       "customFieldValues": {"cfLeadSource": "Web"},   ← internal names only
       "leadSource": <picklist_option_id>}              ← picklist = Option ID number

    deal:
      {"name": "Big Deal",
       "closingDate": "2026-06-30T00:00:00.000Z",       ← UTC ISO
       "estimatedValue": {"currencyId": 431, "value": 50000},  ← NEVER a plain number
       "ownedBy": {"id": <user_id>},
       "customFieldValues": {"cfDealStatus": "Active"}}

    task:
      {"name": "Follow up",
       "dueDate": "2026-05-01T18:29:59.999Z",           ← UTC ISO
       "assignedTo": <user_id>,
       "relation": [{"targetEntityId": <id>, "targetEntityType": "LEAD", "targetEntityName": "<name>"}],
       "customFieldValues": {"cfPriority": "High"}}

    company:
      {"name": "Acme Corp", "website": "https://acme.com",
       "email": "contact@acme.com",
       "phone": "9876543210", "phone_country_code": "IN",
       "customFieldValues": {"cfIndustry": "SaaS"}}

    meeting:
      {"title": "Demo Call",                             ← REQUIRED
       "from": "2026-05-10T08:00:00.000Z",              ← REQUIRED, UTC ISO
       "to":   "2026-05-10T08:30:00.000Z",              ← REQUIRED, UTC ISO
       "participants": [{"id": <user_id>, "entity": "user"}],  ← REQUIRED; NO deals
       "relatedTo": [{"id": <lead_id>, "entity": "lead"}],
       "timezone": {"id": 372, "name": "Asia/Calcutta"}}
      Use get_current_user + parse_datetime_to_utc_iso_tool to convert local time to UTC.

    call_log:
      {"outcome": "connected",                           ← REQUIRED: connected/rejected/busy/no_answer/missed_call/in_progress
       "callType": "outgoing",                           ← REQUIRED: incoming/outgoing
       "startTime": "2026-05-10T08:00:00.000Z",         ← REQUIRED, UTC ISO
       "phoneNumber": "9876543210",                      ← REQUIRED
       "relatedTo": {"id": <entity_id>, "entity": "lead", "phoneNumber": "9876543210"},  ← REQUIRED
       "duration": 120,                                  ← seconds, optional
       "notes": [{"description": "Discussed pricing"}]} ← optional
    """
    cfg = _ENTITY_CRUD_CONFIG.get(entity_type)
    try:
        result = await create_entity_logic(entity_type, field_values)
        entity_id = result.get("id", "?")
        name = cfg["name_fn"](result)
        label = entity_type.replace("_", " ").title()
        return f"✓ {label} created successfully.\n  ID: {entity_id}\n  Name: {name}"
    except ValueError as e:
        return f"✗ {e}"
    except KylasAPIError as e:
        return f"✗ Failed to create {entity_type}: {e.message}\n  Details: {e.response_body}"
    except Exception as e:
        logger.exception("create_entity")
        return f"✗ Unexpected error: {str(e)}"


@mcp.tool()
async def update_entity(entity_type: str, entity_id: int, field_values: Dict[str, Any]) -> str:
    """
    Update any CRM entity by type and ID. Use instead of entity-specific update tools.

    Valid entity_type values: lead, contact, deal, task, company, meeting, call_log

    entity_id: The ID of the entity to update (from search results or get_entity).
    field_values: Fields to update (same format as create_entity for that type).
      For most entities: fields are merged over the existing record (other fields unchanged).
      For call_log: full replace — include all required fields (outcome, startTime, phoneNumber, callType, relatedTo).

    Examples:
    lead:
      entity_type="lead", entity_id=123, field_values={"firstName": "Jane", "lastName": "Doe"}

    deal (change pipeline stage):
      entity_type="deal", entity_id=456, field_values={"pipelineStage": <stage_id>}

    deal (add contacts/products):
      entity_type="deal", entity_id=456,
      field_values={"associatedContacts": [{"id": 4942095, "name": "Alice"}],
                    "products": [{"id": 245208, "quantity": 2}]}

    meeting (merge participants):
      entity_type="meeting", entity_id=789,
      field_values={"participants": [{"id": <user_id>, "entity": "user"}]}

    call_log (full replace):
      entity_type="call_log", entity_id=321,
      field_values={"outcome": "connected", "callType": "outgoing",
                    "startTime": "2026-05-10T08:00:00.000Z",
                    "phoneNumber": "9876543210",
                    "relatedTo": {"id": <lead_id>, "entity": "lead", "phoneNumber": "9876543210"}}

    === PHONE & EMAIL RULES ===
    Phone updates: always include phone_country_code (e.g. "IN", "+91", "US") whenever
    phone or phoneNumbers is in field_values. Never assume a default country.
    """
    cfg = _ENTITY_CRUD_CONFIG.get(entity_type)
    try:
        result = await update_entity_logic(entity_type, entity_id, field_values)
        eid = result.get("id", entity_id)
        name = cfg["name_fn"](result)
        label = entity_type.replace("_", " ").title()
        return f"✓ {label} updated successfully.\n  ID: {eid}\n  Name: {name}"
    except ValueError as e:
        return f"✗ {e}"
    except KylasAPIError as e:
        return f"✗ Failed to update {entity_type}: {e.message}\n  Details: {e.response_body}"
    except Exception as e:
        logger.exception("update_entity")
        return f"✗ Unexpected error: {str(e)}"


# ---------------------------------------------------------------------------
# Generic Registry (list_tool / build_payload) — 3-tool architecture POC
#
# Step 1 of 3: registry + discovery + schema-detail only. No execute_request
# yet, no _meta bucket yet. Additive — does not touch or replace any of the
# 36 tools above. See TOOL_CONSOLIDATION_DESIGN.md and
# YAML_REGISTRY_SCHEMA_PLAN.md for the full design this validates.
# ---------------------------------------------------------------------------

_REGISTRY_DIR = Path(__file__).parent.parent / "registry"
_REGISTRY_REQUIRED_FIELDS = ["id", "bucket", "intent", "method", "path", "description"]


class RegistryError(Exception):
    """Raised when the YAML registry fails validation. Must prevent server startup."""


def _load_registry(registry_dir: Path = _REGISTRY_DIR) -> Tuple[Dict[str, Any], Dict[str, Dict[str, Any]]]:
    """
    Load and validate registry_dir/index.yaml + registry_dir/*.yaml (all files
    except index.yaml). Returns (index, entries) where entries is {id: entry_dict}.
    Raises RegistryError, naming the offending file/id, on any problem. Called at
    module import time (not lazily) — a broken registry must stop the server from
    starting at all, not fail on the first tool call.
    """
    index_path = registry_dir / "index.yaml"
    if not index_path.exists():
        raise RegistryError(f"Registry index not found: {index_path}")
    with open(index_path, "r", encoding="utf-8") as f:
        index = yaml.safe_load(f) or {}
    valid_buckets = set(index.get("buckets") or [])
    valid_intents = set(index.get("intents") or [])
    if not valid_buckets:
        raise RegistryError(f"{index_path}: 'buckets' must be a non-empty list.")
    if not valid_intents:
        raise RegistryError(f"{index_path}: 'intents' must be a non-empty list.")

    entries: Dict[str, Dict[str, Any]] = {}

    for yml_path in sorted(registry_dir.glob("*.yaml")):
        if yml_path.name == "index.yaml":
            continue
        with open(yml_path, "r", encoding="utf-8") as f:
            content = yaml.safe_load(f)
        if not isinstance(content, list):
            raise RegistryError(
                f"{yml_path}: expected a YAML list of entries, got {type(content).__name__}."
            )
        for i, entry in enumerate(content):
            if not isinstance(entry, dict):
                raise RegistryError(f"{yml_path}: entry #{i + 1} is not a mapping.")
            entry_id = entry.get("id")
            label = entry_id or f"entry #{i + 1} (no id)"
            missing = [f for f in _REGISTRY_REQUIRED_FIELDS if not entry.get(f)]
            if missing:
                raise RegistryError(
                    f"{yml_path}: '{label}' is missing required field(s): {', '.join(missing)}"
                )
            if entry_id in entries:
                raise RegistryError(
                    f"{yml_path}: duplicate id '{entry_id}' "
                    f"(already defined in {entries[entry_id]['_source_file']})"
                )
            if entry["bucket"] not in valid_buckets:
                raise RegistryError(
                    f"{yml_path}: '{entry_id}' has bucket '{entry['bucket']}' which is not in "
                    f"index.yaml's buckets list ({sorted(valid_buckets)})"
                )
            if entry["intent"] not in valid_intents:
                raise RegistryError(
                    f"{yml_path}: '{entry_id}' has intent '{entry['intent']}' which is not in "
                    f"index.yaml's intents list ({sorted(valid_intents)})"
                )
            entry = dict(entry)
            entry["_source_file"] = yml_path.name
            entries[entry_id] = entry

    if not entries:
        raise RegistryError(
            f"No registry entries found under {registry_dir} — refusing to start with an empty registry."
        )

    logger.info(
        "📋 Loaded %d registry entries from %s: %s",
        len(entries), registry_dir, sorted(entries.keys()),
    )
    return index, entries


# Loaded once at import time — see docstring above for why this isn't lazy.
_REGISTRY_INDEX, _REGISTRY = _load_registry()


@mcp.tool(annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True})
def list_tool(
    bucket: Optional[str] = None,
    intent: Optional[str] = None,
) -> str:
    """
    Step 1 of 3 (list_tool -> build_payload -> execute_request): find the
    endpoint id you need. Returns only {"results": [{id, bucket, intent,
    description}]} — never a schema (that is build_payload's job).

    bucket: lead, contact, deal, task, company, meeting, call_log, quotation,
      report, note, setup (tenant configuration reads), field (create and
      change fields) or _meta. Omit for every bucket.
    intent: get, search, search_by_term, search_idle, create, update, lookup,
      preview, cancel, delete or set_active. Omit for any.
    Not every bucket has every intent — call with bucket=... rather than
    assume an id exists.
    """
    results = []
    for entry in _REGISTRY.values():
        if bucket and entry["bucket"] != bucket:
            continue
        if intent and entry["intent"] != intent:
            continue
        results.append({
            "id": entry["id"],
            "bucket": entry["bucket"],
            "intent": entry["intent"],
            "description": entry.get("description", ""),
        })
    return json.dumps({"results": results}, indent=2)


# Maps a bucket name to the existing per-entity field-metadata fetcher it
# should use — same functions the original get_*_field_instructions tools
# already call (_fetch_lead_fields, _fetch_contact_fields, ...). Add one line
# per new bucket; nothing else about the fold/build_payload logic changes.
_BUCKET_FIELD_FETCHERS: Dict[str, Any] = {
    "lead": _fetch_lead_fields,
    "contact": _fetch_contact_fields,
    "meeting": _fetch_meeting_fields,
    "call_log": _fetch_call_log_fields,
    "deal": _fetch_deal_fields,
    "task": _fetch_task_fields,
    "company": _fetch_company_fields,
    "quotation": _fetch_quotation_fields,
}

# Maps a bucket to the SAME cheat-sheet builder the standalone
# get_<bucket>_field_instructions tool uses. _fold_field_metadata_into_schema calls this
# (passing the fields_meta it already fetched via _BUCKET_FIELD_FETCHERS above, plus
# build_payload's own "fields" hint as requested_picklists) instead of re-deriving its own,
# separate field-listing JSON — one formatting path for both surfaces, not two that can drift
# apart (see the "status"/ENTITY_PICKLIST omission this replaced).
_BUCKET_FIELD_INSTRUCTIONS_LOGIC: Dict[str, Any] = {
    "lead": get_lead_field_instructions_logic,
    "contact": get_contact_field_instructions_logic,
    "meeting": get_meeting_field_instructions_logic,
    "call_log": get_call_log_field_instructions_logic,
    "deal": get_deal_field_instructions_logic,
    "task": get_task_field_instructions_logic,
    "company": get_company_field_instructions_logic,
    "quotation": get_quotation_field_instructions_logic,
}

# Maps a bucket to the real, original get_* tool whose inputSchema
# build_payload copies verbatim for that bucket's ".get" entry. call_log has
# no entry here on purpose — there is no get-a-single-call-log-by-id tool in
# the old system (see registry/call_log.yaml's header comment), so it has no
# ".get" registry entry to need one.
_REGISTRY_BUCKET_TO_GET_TOOL: Dict[str, str] = {
    "lead": "get_lead",
    "contact": "get_contact",
    "meeting": "get_meeting",
    "deal": "get_deal",
    "task": "get_task",
    "company": "get_company",
    "quotation": "get_quotation",
}


def _lean_filter_field(f: Dict[str, Any]) -> Dict[str, Any]:
    """
    The two things a search filter needs that the cheat-sheet text
    (tenant_fields_reference) doesn't carry: the literal string
    _build_search_json_rule expects in a rule's "field" key (dotted
    "customFieldValues.<name>" for custom fields), and which operators are
    valid for this field's type. Deliberately lean — no options/
    uses_internal_name/required here, since the cheat-sheet text already
    covers picklist options (or the omission stub) and required-ness.
    """
    name = f.get("name")
    is_standard = f.get("standard", False)
    return {
        "name": name,
        "displayName": f.get("displayName"),
        "filter_field_path": name if is_standard else f"customFieldValues.{name}",
        "allowed_operators": OPERATOR_MAPPING.get(f.get("type")) or OPERATOR_MAPPING.get("TEXT_FIELD", []),
    }


def _filterable_fields_table(fields: List[Dict[str, Any]]) -> Dict[str, Any]:
    """The filterable fields as build_payload sends them: each type's operators
    once, then one "<filter field> | <label> | <type>" line per field. The
    per-field form (_lean_filter_field) repeated the same operator list on all
    ~70 fields of a search — most of a lead.search response."""
    operators: Dict[str, List[str]] = {}
    lines: List[str] = []
    for f in fields:
        lean = _lean_filter_field(f)
        kind = f.get("type") or "TEXT_FIELD"
        operators.setdefault(kind, lean["allowed_operators"])
        lines.append(f"{lean['filter_field_path']} | {lean['displayName']} | {kind}")
    return {"operators": operators, "fields": lines}


async def _fold_field_metadata_into_schema(
    base_schema: Dict[str, Any],
    fetch_fields_fn: Any,
    for_search: bool,
    requested_picklists: Optional[List[str]] = None,
    bucket: Optional[str] = None,
    for_update: bool = False,
) -> Dict[str, Any]:
    """
    Fetch this tenant's real field metadata for one bucket (via whichever
    existing _fetch_*_fields() function fetch_fields_fn is) and fold it into a
    COPY of base_schema — never mutates the registry's own dict. Bucket-
    agnostic on purpose: was hardcoded to lead only until "contact" was added;
    kept generic from here so a 3rd/4th bucket is just one more
    _BUCKET_FIELD_FETCHERS/_BUCKET_FIELD_INSTRUCTIONS_LOGIC entry, not a new
    copy of this function.

    The field LISTING itself (standard/custom fields, real picklist options
    or the large-picklist omission stub, *REQUIRED*/[FILTERABLE] markers) is
    no longer built here — it used to be a second, separate JSON rendering
    (_field_summary) that duplicated, and had drifted from, the cheat-sheet
    text the standalone get_<bucket>_field_instructions tool already builds
    via _format_field/_format_meeting_field (e.g. an ENTITY_PICKLIST like
    meeting's "status" got its options shown in the cheat sheet but not here,
    because _field_summary only recognised PICK_LIST/MULTI_PICKLIST). Instead
    this now calls that SAME builder (_BUCKET_FIELD_INSTRUCTIONS_LOGIC),
    passing it the already-fetched fields_meta (so this remains exactly one
    live fetch, same as before) and requested_picklists straight through, and
    embeds the resulting text as "tenant_fields_reference". One formatting
    path, used by both surfaces.

    requested_picklists: the caller's "which large picklists do I actually need"
    hint, straight from build_payload's own "fields" parameter. None or empty
    means "none of them" — the large picklists are then omitted from the
    cheat-sheet text, which is the common case and the whole point: an
    unremarkable lead.create's reference text stays small instead of dumping
    ~435 timezone options. Names are matched case-insensitively (see
    _format_field/_format_meeting_field). Names that aren't a large picklist
    on this bucket are ignored, not an error — every other field is rendered
    in full either way, so a wrong guess costs nothing. This applies to
    search too: build_payload("lead.search", fields=["country"]) inlines that
    picklist's options for filtering, exactly as it already did for
    create/update.

    for_search additionally adds "tenant_filterable_fields": a compact
    operators-per-type plus one-line-per-field table (via
    _filterable_fields_table) for filterable fields only — the one piece of
    machine-readable structure the cheat-sheet prose doesn't carry, and which
    execute_request's filter-building depends on.

    bucket: the entity bucket ("lead", "company", ...), used to pick that
    bucket's cheat-sheet builder from _BUCKET_FIELD_INSTRUCTIONS_LOGIC.
    Passing None (or an unrecognised bucket) means no builder is found, so no
    "tenant_fields_reference" is added — the safe failure mode, same as this
    function already does elsewhere for an unrecognised bucket.
    """
    schema = json.loads(json.dumps(base_schema))  # cheap deep copy, no extra dependency
    fields_meta = await fetch_fields_fn()

    # Non-strings are skipped rather than raising: this list comes straight
    # from a model's tool call, and a malformed hint should degrade to "no
    # hint", never fail the whole build_payload.
    requested_picklists_set = {
        n.strip().lower() for n in (requested_picklists or []) if isinstance(n, str)
    }

    instructions_fn = _BUCKET_FIELD_INSTRUCTIONS_LOGIC.get(bucket or "")
    if instructions_fn:
        schema["tenant_fields_reference"] = await instructions_fn(
            fields_meta=fields_meta, requested_picklists=requested_picklists_set,
        )

    if for_search:
        schema["tenant_filterable_fields"] = _filterable_fields_table(
            [f for f in fields_meta if f.get("filterable", False)])
        return schema

    # Override the static YAML's "required" guess with the REAL required-field
    # list from this tenant's live metadata (same `required` flag the original
    # get_*_field_instructions tools already read via _format_field) — a static
    # required list authored by hand can be, and was, simply wrong: e.g. this
    # registry originally hardcoded lead.create's required as
    # [firstName, lastName, email], but Kylas actually accepted a real create
    # with no email at all. Live data is the only real source of truth here.
    # An update merges into the stored record (GET + merge + PUT), so it needs
    # only the record's id — sending create's required fields again would
    # overwrite values that changed meanwhile.
    if for_update:
        return schema
    live_required = [f.get("name") for f in fields_meta if f.get("standard", False) and f.get("required", False)]
    if live_required:
        schema["required"] = live_required

    return schema


@mcp.tool(annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True})
async def build_payload(id: str, fields: Optional[List[str]] = None, entity: Optional[str] = None) -> str:
    """
    Step 2 of 3: everything about ONE endpoint id from list_tool — id,
    read_only, usage_notes (the endpoint's real field rules; read them),
    schema, example, fetched_live. It never validates your payload;
    execute_request does.

    For tenant-specific endpoints (fetched_live true) it adds:
      tenant_fields_reference - this tenant's real fields: *REQUIRED* /
        [FILTERABLE] markers and picklist option id/name/label. Use these
        option ids; never guess one.
      tenant_filterable_fields - search ids only: {"operators": {type: [...]},
        "fields": ["<filter field> | <label> | <type>", ...]}. Put the filter
        field verbatim in a filter's "field" (custom fields are
        "customFieldValues.<name>"), and take its operator ONLY from
        operators[<its type>] — anything else is rejected.
      live_fetch_error - the live fetch failed; the static parts are still right.
    A "resolve_via": "<other id>" on a schema field: get that value through
    <other id> first; never invent it.

    id: an endpoint id, e.g. "lead.create", "contact.search".
    fields: OPTIONAL — only the LARGE picklists whose options you need, which
      are otherwise omitted with a one-line stub: timezone, country /
      companyCountry, companyIndustry / industry, requirementCurrency,
      companyBusinessType / businessType. E.g. fields=["country"] when the user
      says "country India" (create, update or search). Every other field is
      always returned in full. Unknown names are ignored. deal, task and
      call_log have no large picklists.
    entity: REQUIRED for report ids (report.create, report.preview), ignored
      otherwise — the standard type: lead, deal, contact, company, task,
      meeting, call, email or quotation. "fields" works for report filters too.
    """
    entry = _REGISTRY.get(id)
    if not entry:
        return json.dumps({
            "ok": False,
            "error": f"Unknown endpoint id '{id}'. Call list_tool first to find a valid id.",
        })

    # Schema comes from the REAL original tool's own inputSchema
    # (get_lead/get_contact/search_entity/create_entity), never a
    # hand-authored one — see _real_get_schema/_real_search_schema/
    # _real_create_schema and the snapshot mechanism above.
    if id in _SETUP_ROUTERS:
        schema = _real_get_schema(_REGISTRY_ID_TO_META_TOOL[id])
    elif entry["intent"] == "get":
        original_get_tool = _REGISTRY_BUCKET_TO_GET_TOOL.get(entry["bucket"])
        schema = _real_get_schema(original_get_tool) if original_get_tool else (entry.get("schema") or {})
    elif entry["intent"] == "search":
        schema = _real_search_schema()
    elif entry["intent"] == "search_by_term":
        schema = _real_search_by_term_schema()
    elif entry["intent"] == "search_idle":
        schema = _real_idle_schema()
    elif entry["intent"] == "create":
        if entry["bucket"] == "note":
            schema = _real_get_schema("add_note")
        else:
            schema = _real_create_schema()
    elif entry["intent"] == "update":
        schema = _real_update_schema()
    elif entry["intent"] == "lookup":
        schema = _real_get_schema(_REGISTRY_ID_TO_META_TOOL.get(id, ""))
    elif entry["intent"] in ("cancel", "delete"):
        schema = _real_get_schema(_REGISTRY_ID_TO_META_TOOL.get(id, ""))
    elif entry["intent"] == "preview":
        schema = json.loads(json.dumps(REPORT_PREVIEW_SCHEMA))
    else:
        schema = entry.get("schema") or {}

    fetched_live = False
    live_fetch_error = None
    if entry.get("dynamic_fields"):
        if entry["bucket"] == "report":
            if not entity:
                return json.dumps({
                    "ok": False,
                    "error": (
                        f"'{id}' needs the entity argument. Call again as "
                        f"build_payload(\"{id}\", entity=\"<entity>\") — entity is the standard type of the "
                        "records the report is about, one of: lead, deal, contact, company, task, meeting, "
                        "call, email, quotation (e.g. \"leads by source\" -> entity=\"lead\")."
                    ),
                }, indent=2)
            try:
                from app.reports import build_report_reference
                ref = await build_report_reference(entity, fields)
                schema.update(ref)
                fetched_live = True
            except ValueError as e:
                return json.dumps({"ok": False, "error": str(e)}, indent=2)
            except KylasAPIError as e:
                # Without the live config there is no usable reference, so fail
                # outright instead of returning a schema the model can't build from.
                return json.dumps({
                    "ok": False,
                    "error": f"Could not load the report config for '{entity}': {e.message}. Retry build_payload.",
                }, indent=2)
            except Exception as e:
                logger.exception("build_payload(%s) report reference", id)
                return json.dumps({
                    "ok": False,
                    "error": f"Could not load the report config for '{entity}': {e}",
                }, indent=2)
        else:
            fetch_fields_fn = _BUCKET_FIELD_FETCHERS.get(entry["bucket"])
            if fetch_fields_fn is None:
                live_fetch_error = f"No field-metadata fetcher wired for bucket '{entry['bucket']}' yet."
            else:
                try:
                    schema = await _fold_field_metadata_into_schema(
                        schema, fetch_fields_fn,
                        for_search=(entry["intent"] == "search"),
                        requested_picklists=fields,
                        bucket=entry["bucket"],
                        for_update=(entry["intent"] == "update"),
                    )
                    fetched_live = True
                except KylasAPIError as e:
                    # Don't fail the whole call for this — method/path/usage_notes/example
                    # need no network access at all and are still genuinely useful on
                    # their own; only the live tenant field/picklist enrichment is missing.
                    live_fetch_error = e.message

    usage_notes = entry.get("usage_notes", "")
    create_entry = _REGISTRY.get(f"{entry['bucket']}.create") if entry["intent"] == "update" else None
    if create_entry and create_entry.get("usage_notes"):
        # Update notes say "the same rules as <bucket>.create apply"; a caller on
        # the update step never fetches those, so they are given here in full.
        usage_notes = (f"{usage_notes}\n\nRules from {create_entry['id']} for the fields you change "
                       f"here (its required fields and what to ask before creating are for a new record, "
                       f"not for this update):\n{create_entry['usage_notes']}")
    # method/path/dynamic_fields are not sent: execute_request knows how to
    # call the endpoint, and "fetched_live" already says whether live fields came.
    for key in ("tenant_fields_reference",):
        if isinstance(schema, dict) and isinstance(schema.get(key), str):
            schema[key] = compact_text(schema[key])
    result = {
        "id": entry["id"],
        # Whether execute_request on this id only reads (search, get, lookup,
        # preview) or changes the CRM (create, update, cancel, delete).
        "read_only": entry["intent"] in _READ_ONLY_INTENTS,
        "usage_notes": usage_notes,
        "schema": schema,
        "example": entry.get("example"),
        "fetched_live": fetched_live,
    }
    if live_fetch_error:
        result["live_fetch_error"] = (
            f"Could not fetch this tenant's live custom fields/picklist options: "
            f"{live_fetch_error}. The schema/usage_notes/example above are still the "
            f"real static shape — only the live tenant-specific enrichment is missing."
        )
    return json.dumps(result)


# ---------------------------------------------------------------------------
# execute_request — step 3. Routes purely by (bucket, intent) read straight
# off the registry entry into the SAME generic Python routers every other
# entity-agnostic tool already uses — get_entity_logic / search_entity_logic /
# search_entity_by_term_logic / search_idle_entities_logic / create_entity_logic
# / update_entity_logic — never a hardcoded per-id mapping, and never a
# reimplemented Kylas call. Adding a new bucket to the registry (e.g. "deal")
# needs a "get_fn"/"search_fn"/etc. entry in _ENTITY_CONFIG/_ENTITY_CRUD_CONFIG
# (if not already there) and nothing else here — no new Python per id.
#
# Known, deliberate asymmetry, not a bug: get_entity_logic/create_entity_logic/
# update_entity_logic return a raw dict (clean, structured "data"); the three
# search_*_logic routers return a pre-FORMATTED STRING (they already build
# "Found N lead(s)/contact(s)..." text themselves, same as the old
# search_leads/search_contacts tools did) — reused exactly as-is rather than
# changed, so every search/search_by_term/search_idle id's "data" is a
# display string, not a dict, unlike *.get/*.create/*.update. A related,
# still-open point: those same three search_*_logic routers catch their own
# KylasAPIError internally and return it as a "✗ ..." string rather than
# raising — execute_request's try/except below can't see that failure, so
# "ok" currently reads true even when the underlying search actually failed.
# Not fixed here; flagging it exactly where it now lives.
# ---------------------------------------------------------------------------

_SEARCH_INTENTS = ("search", "search_by_term", "search_idle")
# How the search routers' failure texts start (a result never does).
_SEARCH_ERROR_PREFIXES = ("Error", "✗", "Unexpected error", "Invalid filters",
                          "Unknown entity_type", "Entity type '")


async def execute_request(id: str, payload: Dict[str, Any]) -> str:
    """
    Step 3 of 3: perform the call for the payload built from build_payload,
    with the SAME id. Returns {"ok": true, "status": 200, "data": ...} or
    {"ok": false, "error": {"code", "message", "details"?, "hint"?}}.
    On failure read error.details FIRST — it is Kylas's own reason (duplicate
    value, required field, business rule); message is often only a status.
    error.code: UNKNOWN_ID (call list_tool), NOT_WIRED, BAD_PAYLOAD (missing or
    wrong-typed field), SEARCH_FAILED, else Kylas's HTTP status or KYLAS_ERROR.
    A create that finds one with the same name answers ALREADY_EXISTS, with
    error.existing (its id): use that one, do not create again.
    "data" differs per id: a record dict for get/create/update, a readable
    text for searches.

    id: an endpoint id, e.g. "lead.create".
    payload: built from THAT id's build_payload result, which must be visible
      to you (call build_payload first if it is not) — never one built for or
      copied from another id (lead.search and deal.search are not interchangeable).
    """
    entry = _REGISTRY.get(id)
    if not entry:
        return json.dumps({
            "ok": False,
            "error": {"code": "UNKNOWN_ID", "message": f"Unknown endpoint id '{id}'. Call list_tool first."},
        }, indent=2)

    bucket = entry["bucket"]
    intent = entry["intent"]
    payload = payload or {}

    try:
        setup_router = _SETUP_ROUTERS.get(id)
        if setup_router:
            result = await setup_router(payload)
        elif intent == "get":
            # The id-field name genuinely differs per bucket (lead_id vs
            # contact_id) — derived from the same real snapshot build_payload
            # already uses for this bucket's schema, not a second hardcoded map.
            original_get_tool = _REGISTRY_BUCKET_TO_GET_TOOL.get(bucket)
            id_field = (_ORIGINAL_TOOL_PARAMETERS.get(original_get_tool, {}).get("required") or ["entity_id"])[0]
            # Either name is accepted: "<bucket>_id" (this id's schema) or the
            # "entity_id" every update takes.
            record_id = payload.get(id_field, payload.get("entity_id"))
            if record_id is None:
                raise KeyError(f"{id_field} (or entity_id)")
            result = await get_entity_logic(bucket, record_id)
        elif intent == "search":
            result = await search_entity_logic(
                entity_type=bucket,
                filters=payload.get("filters", []),
                page=payload.get("page", 0),
                size=payload.get("size", 20),
                sort=payload.get("sort", "createdAt,desc"),
            )
        elif intent == "search_by_term":
            result = await search_entity_by_term_logic(
                entity_type=bucket,
                search_term=payload["search_term"],
                page=payload.get("page", 0),
                size=payload.get("size", 20),
                sort=payload.get("sort", "updatedAt,desc"),
            )
        elif intent == "search_idle":
            result = await search_idle_entities_logic(
                entity_type=bucket,
                days=payload["days"],
                time_zone=payload.get("time_zone"),
                page=payload.get("page", 0),
                size=payload.get("size", 20),
                sort=payload.get("sort", "createdAt,desc"),
            )
        elif intent == "create":
            result = await create_entity_logic(bucket, payload)
        elif intent == "update":
            update_payload = dict(payload)
            entity_id = update_payload.pop("entity_id", None)
            bucket_id = update_payload.pop(f"{bucket}_id", None)
            entity_id = entity_id if entity_id is not None else bucket_id
            if entity_id is None:
                raise KeyError(f"entity_id (or {bucket}_id)")
            result = await update_entity_logic(bucket, entity_id, update_payload)
        elif intent == "preview" and bucket == "report":
            result = await preview_report_logic(payload)
        elif intent in ("lookup", "cancel", "delete"):
            router = _META_LOOKUP_ROUTERS.get(id)
            if not router:
                return json.dumps({
                    "ok": False,
                    "error": {"code": "NOT_WIRED", "message": f"'{id}' has no execute_request router wired yet."},
                }, indent=2)
            result = await router(payload)
        else:
            return json.dumps({
                "ok": False,
                "error": {"code": "NOT_WIRED", "message": f"intent '{intent}' has no execute_request router yet."},
            }, indent=2)
        if intent in _SEARCH_INTENTS and isinstance(result, str) and result.startswith(_SEARCH_ERROR_PREFIXES):
            # The search routers report a failure as text instead of raising;
            # an "ok": true around it would read as a successful, empty search.
            return json.dumps({"ok": False, "error": {"code": "SEARCH_FAILED", "message": result}})
        result = compact_text(result) if isinstance(result, str) else result
        return json.dumps({"ok": True, "status": 200, "data": result}, default=str)
    except AlreadyExistsError as e:
        return json.dumps({"ok": False, "error": e.to_dict()}, indent=2, default=str)
    except KylasAPIError as e:
        error_obj = {"code": str(e.status_code or "KYLAS_ERROR"), "message": e.message}
        # e.response_body is Kylas's own raw error body (set by handle_api_response) —
        # previously dropped here entirely, leaving only a bare "<op> failed: <code>"
        # message with zero diagnostic value. Surface it as "details", parsed to a dict
        # when it's real JSON (the common case) so a caller can read e.g. details.code /
        # details.message directly, falling back to the raw string otherwise. Absent
        # (key omitted) when there's no response body at all — e.g. a connection/auth
        # failure that never reached Kylas.
        if e.response_body:
            try:
                error_obj["details"] = json.loads(e.response_body)
            except (json.JSONDecodeError, TypeError):
                error_obj["details"] = e.response_body
        details = error_obj.get("details")
        if isinstance(details, dict) and str(details.get("code")) == _KYLAS_INVALID_JSON:
            # Kylas says only "Invalid JSON", never which field: almost always a
            # value of the wrong type — a picklist sent as a name, not its option id.
            error_obj["hint"] = (
                "Kylas could not read a field's value. Most often a picklist field was sent as "
                f"a name instead of its option id, or a date is not ISO-8601 UTC. Call "
                f"build_payload(\"{id}\") and send the option ids it lists; do not resend the "
                "same payload.")
        return json.dumps({"ok": False, "error": error_obj}, indent=2)
    except (KeyError, ValueError, TypeError) as e:
        # Missing/malformed payload field (e.g. lead.get called without "lead_id") —
        # never let this surface as a raw traceback to the client.
        return json.dumps({
            "ok": False,
            "error": {"code": "BAD_PAYLOAD", "message": f"{type(e).__name__}: {e}"},
        }, indent=2)
    except Exception as e:
        logger.exception("execute_request(%s)", id)
        return json.dumps({
            "ok": False,
            "error": {"code": "INTERNAL_ERROR", "message": str(e)},
        }, indent=2)


# The MCP tool behind execute_request. The function above stays the plain
# JSON-string call every in-process caller and test uses; the tool answers
# with that same text (and the same {"result": text} structured content) and,
# after it, one resource_link per record the call created, changed or
# deleted, or per search it ran — MCP's own way for a tool to point at what
# it touched. A client that ignores links reads exactly what it did before.
_STRING_RESULT_SCHEMA = {"type": "object", "properties": {"result": {"type": "string"}},
                         "required": ["result"], "x-fastmcp-wrap-result": True}


@mcp.tool(name="execute_request", description=inspect.getdoc(execute_request),
          annotations={"readOnlyHint": False, "destructiveHint": True, "openWorldHint": True},
          output_schema=_STRING_RESULT_SCHEMA)
async def execute_request_tool(id: str, payload: Dict[str, Any]) -> ToolResult:
    """The `execute_request` MCP tool: its usual text, then its resource links.

    The text block comes first and is unchanged. Building links never fails
    the call, so a successful write is never reported as an error.
    """
    with resource_links.records_searches() as searches:
        text = await execute_request(id, payload)
    # The call has happened (a lead created): reading its links must never
    # turn that into a failed call a model would retry, creating it twice.
    links: List[Any] = []
    try:
        if resource_links.client_accepts_links():
            links = resource_links.links_for(id, _REGISTRY.get(id), payload, text, searches)
    except Exception:  # noqa: BLE001
        logger.warning("execute_request(%s): resource links could not be built", id, exc_info=True)
    return ToolResult(content=[TextContent(type="text", text=text), *links],
                      structured_content={"result": text})


# ---------------------------------------------------------------------------
# Registry tool surface — final, not a toggle
#
# The 3-tool registry (list_tool/build_payload/execute_request) is this
# server's only interface now. There used to be an MCP_TOOL_MODE env var
# that switched between this and a legacy 38-tool surface with its own
# always-visible per-entity instructions (SYSTEM_/DEAL_/COMPANY_/MEETING_/
# CALL_LOG_/QUOTATION_SYSTEM_INSTRUCTIONS) — that toggle, the env var, and
# every one of those instruction blocks have been deleted, not merely
# disabled. SYSTEM_INSTRUCTIONS (defined near the top of this file, passed
# to FastMCP(...) below) is the server's one and only instructions text.
# ---------------------------------------------------------------------------

# The tools kept advertised to a connecting client: the 3 core registry
# tools, plus exactly 2 standalone tools that deliberately do NOT go through
# the id-based flow:
#   - get_current_user: no bucket at all — it's about the calling user, not
#     any CRM entity. Needed to resolve the caller's own timezone before any
#     datetime conversion.
#   - get_entity_labels: MUST be called before any other tool, every
#     session (this tenant may have renamed CRM entities — e.g. "Lid"
#     instead of "Lead" — and every other tool/registry id only ever takes
#     the STANDARD type, never the tenant's custom display name). That
#     "call me first, unconditionally" contract is a stronger, session-level
#     precondition than what the registry's "lookup" intent models (an
#     on-demand resolution called when a specific field needs it) — see the
#     MANDATORY FIRST CALL section of SYSTEM_INSTRUCTIONS. Deliberately NOT
#     cached anywhere server-side and NOT folded into the registry as a
#     _meta lookup id — see _fetch_entity_labels's own docstring for why
#     (this server runs stateless_http; a process-wide cache leaked one
#     tenant's labels into another's requests, which is what motivated
#     pulling this back out to a live, always-fresh call).
#
# Every other former standalone tool has been folded into the registry
# instead, reached via list_tool -> build_payload -> execute_request rather
# than called directly:
#   - get_pipeline_details, lookup_meeting_related_entity,
#     lookup_entity_for_task, get_call_logs -> pipeline.details (_meta),
#     meeting.lookup_related, task.lookup_entity, call_log.by_entity
#   - lookup_users, lookup_products, lookup_pipelines -> user.lookup,
#     product.lookup, pipeline.lookup (all _meta)
#   - parse_datetime_to_utc_iso_tool -> datetime.parse_to_utc (_meta). Being
#     a pure conversion with no Kylas API call at all doesn't block this —
#     the router just calls the same Python function directly, same as
#     every other _meta/lookup router.
#   - search_tasks_with_any_relation -> task.search_any_relation. Its 4
#     parallel is_not_null calls still can't be expressed as one
#     task.search filter set, but that only ruled out modeling it as a
#     search.* variant — the lookup-intent router dispatch (same mechanism
#     task.lookup_entity already used) bypasses that limitation entirely.
# See _REGISTRY_ID_TO_META_TOOL / _META_LOOKUP_ROUTERS below for how each of
# these is actually dispatched — the underlying Python function for every
# one of them still exists in this file unchanged, just no longer
# separately advertised.
# Kylas's error code for a body it could not deserialize ("Invalid JSON").
_KYLAS_INVALID_JSON = "000004"

# Registry intents whose execute_request only reads.
_READ_ONLY_INTENTS = {"get", "search", "search_by_term", "search_idle", "lookup", "preview", "variables", "options"}

_REGISTRY_ONLY_TOOL_NAMES = {
    "list_tool", "build_payload", "execute_request",
    "get_current_user", "get_entity_labels",
}


def _plain_component_name(key: str) -> str:
    """
    FastMCP's internal `_components` dict keys aren't always plain function
    names — different versions have stored them as e.g. "build_payload" or
    "tool:build_payload@..." / "resource:<uri>@...". Strip any "<kind>:" prefix
    and any "@..." suffix so this keeps working across that difference (verified
    against fastmcp 3.4.7 here; requirements.txt pins 3.2.4 for the real deploy —
    don't assume they key it the same way without checking again if either changes).
    """
    name = key.split(":", 1)[1] if ":" in key else key
    return name.split("@", 1)[0] if "@" in name else name


# ---------------------------------------------------------------------------
# Snapshot the REAL, original tools' own inputSchema — captured HERE, before
# _finalize_tool_surface() below always removes them from what's advertised —
# so build_payload can literally reuse them instead of a hand-authored
# schema. get_lead/get_contact's real schemas are entity-specific and copied
# as-is. search_entity/create_entity's real schemas are what ACTUALLY backed
# every lead/contact search & create in the old system (standalone
# search_leads/create_lead never existed as registered tools) — their
# "filters"/"field_values" properties are copied as-is too; only their
# "entity_type" property is dropped per bucket entry, since a registry id
# like "lead.create" already fixes the entity type that "entity_type" would
# otherwise redundantly ask for.
# ---------------------------------------------------------------------------

_ORIGINAL_TOOL_PARAMETERS: Dict[str, Dict[str, Any]] = {}


def _snapshot_original_tool_parameters(tool_name: str) -> None:
    for key, component in mcp.local_provider._components.items():
        if _plain_component_name(key) == tool_name:
            _ORIGINAL_TOOL_PARAMETERS[tool_name] = component.parameters
            return


for _name in (
    "get_lead", "get_contact", "get_meeting", "get_deal", "get_task", "get_company", "get_quotation",
    "search_entity", "search_entity_by_term", "search_idle_entities",
    "create_entity", "update_entity",
    "lookup_users", "lookup_products", "lookup_pipelines",
    "get_pipeline_details", "lookup_meeting_related_entity",
    "lookup_entity_for_task", "get_call_logs",
    "parse_datetime_to_utc_iso_tool", "search_tasks_with_any_relation",
    "lookup_teams", "lookup_campaigns", "get_campaign_activities",
    "lookup_goals", "get_goal_details",
    "setup_fields",
    "setup_usage", "setup_profiles", "setup_profile_details", "setup_reports",
    "setup_marketplace_apps", "setup_installed_apps", "setup_snapshot",
    "create_field", "update_field", "set_field_active",
    "create_pipeline", "update_pipeline", "set_pipeline_active",
    "create_product", "update_product",
    "create_profile", "update_profile",
    "search_teams", "create_team", "update_team", "set_team_active",
    "search_users", "invite_user", "update_user", "set_user_active", "resend_user_invite",
    "list_email_template_variables", "search_email_templates", "create_email_template", "update_email_template",
    "set_email_template_active",
    "list_goal_options", "search_goals", "create_goal", "update_goal", "set_goal_active",
    "search_smart_lists", "create_smart_list", "update_smart_list",
    "add_note", "cancel_meeting", "delete_meeting",
):
    _snapshot_original_tool_parameters(_name)

# Maps a registry id in the bucket-less "_meta" group, or a bucket-scoped
# "lookup" entry (meeting.lookup_related, task.lookup_entity,
# call_log.by_entity), to the real old tool whose inputSchema build_payload
# copies verbatim for it (reuses _real_get_schema — that function just
# returns a snapshot verbatim, nothing lead/contact-specific about it
# despite the name).
_REGISTRY_ID_TO_META_TOOL: Dict[str, str] = {
    "user.lookup": "lookup_users",
    "product.lookup": "lookup_products",
    "pipeline.lookup": "lookup_pipelines",
    "pipeline.details": "get_pipeline_details",
    "meeting.lookup_related": "lookup_meeting_related_entity",
    "task.lookup_entity": "lookup_entity_for_task",
    "call_log.by_entity": "get_call_logs",
    "datetime.parse_to_utc": "parse_datetime_to_utc_iso_tool",
    "task.search_any_relation": "search_tasks_with_any_relation",
    "team.lookup": "lookup_teams",
    "campaign.lookup": "lookup_campaigns",
    "campaign.activities": "get_campaign_activities",
    "goal.lookup": "lookup_goals",
    "goal.details": "get_goal_details",
    "meeting.cancel": "cancel_meeting",
    "meeting.delete": "delete_meeting",
    "note.create": "add_note",
    "setup.fields": "setup_fields",
    "setup.usage": "setup_usage",
    "setup.profiles": "setup_profiles",
    "setup.profile_details": "setup_profile_details",
    "setup.reports": "setup_reports",
    "setup.marketplace_apps": "setup_marketplace_apps",
    "setup.installed_apps": "setup_installed_apps",
    "setup.snapshot": "setup_snapshot",
    "field.create": "create_field",
    "field.update": "update_field",
    "field.set_active": "set_field_active",
    "pipeline.create": "create_pipeline",
    "pipeline.update": "update_pipeline",
    "pipeline.set_active": "set_pipeline_active",
    "product.create": "create_product",
    "product.update": "update_product",
    "profile.create": "create_profile",
    "profile.update": "update_profile",
    "team.search": "search_teams",
    "team.create": "create_team",
    "team.update": "update_team",
    "team.set_active": "set_team_active",
    "user.search": "search_users",
    "user.invite": "invite_user",
    "user.update": "update_user",
    "user.set_active": "set_user_active",
    "user.resend_invite": "resend_user_invite",
    "email_template.variables": "list_email_template_variables",
    "email_template.search": "search_email_templates",
    "email_template.create": "create_email_template",
    "email_template.update": "update_email_template",
    "email_template.set_active": "set_email_template_active",
    "goal.options": "list_goal_options",
    "goal.search": "search_goals",
    "goal.create": "create_goal",
    "goal.update": "update_goal",
    "goal.set_active": "set_goal_active",
    "smart_list.search": "search_smart_lists",
    "smart_list.create": "create_smart_list",
    "smart_list.update": "update_smart_list",
}


async def _lookup_users_router(payload: Dict[str, Any]) -> str:
    # Real schema's public param is "return_all" (lookup_users tool's own
    # name for it) — translated here to "fetch_all_pages", the name
    # lookup_users_logic itself actually takes. Not a new rule, just naming
    # the same real thing the tool wrapper already renames internally.
    return await lookup_users_logic(
        query=payload.get("query", "name:"),
        page=payload.get("page", 0),
        size=payload.get("size", 50),
        fetch_all_pages=payload.get("return_all", False),
    )


def _name_lookup_router(logic_fn: Any) -> Any:
    # team/campaign lookups take the same
    # (query, page, size) as their real tools' schemas — one small factory.
    async def _router(payload: Dict[str, Any]) -> str:
        return await logic_fn(
            query=payload.get("query", ""),
            page=payload.get("page", 0),
            size=payload.get("size", 50),
        )
    return _router


async def _campaign_activities_router(payload: Dict[str, Any]) -> str:
    return await get_campaign_activities_logic(payload["campaign_id"])


async def _goal_lookup_router(payload: Dict[str, Any]) -> str:
    return await lookup_goals_logic(payload.get("entity_type", ""))


async def _goal_details_router(payload: Dict[str, Any]) -> str:
    return await get_goal_details_logic(payload["goal_id"])


async def _lookup_products_router(payload: Dict[str, Any]) -> str:
    # lookup_products_logic's own param names match the real lookup_products
    # tool's schema exactly — no renaming needed here, unlike users above.
    return await lookup_products_logic(
        query=payload.get("query", ""),
        page=payload.get("page", 0),
        size=payload.get("size", 50),
    )


async def _lookup_pipelines_router(payload: Dict[str, Any]) -> str:
    # Same — lookup_pipelines_logic's params (query/entity_type/page/size)
    # match the real lookup_pipelines tool's schema as-is.
    return await lookup_pipelines_logic(
        query=payload.get("query", ""),
        entity_type=payload.get("entity_type", "LEAD"),
        page=payload.get("page", 0),
        size=payload.get("size", 50),
    )


async def _pipeline_details_router(payload: Dict[str, Any]) -> str:
    # get_pipeline_details_logic raises KylasAPIError on failure (same as the
    # 3 routers above) — execute_request's own except blocks build the
    # {"ok": false, "error": {...}} envelope from that, nothing special here.
    return await get_pipeline_details_logic(payload["pipeline_id"])


async def _meeting_lookup_related_router(payload: Dict[str, Any]) -> str:
    # lookup_meeting_related_entity is called directly (the real, registered
    # tool itself, not a "_logic" helper) — same reuse-as-is principle as
    # every other router, just that this old tool's own dispatch body IS its
    # logic. It self-catches KylasAPIError and returns an "Error: ..." string
    # instead of raising, so a failure here surfaces as {"ok": true, "data":
    # "Error: ..."} rather than {"ok": false, ...} — the same known,
    # deliberate asymmetry already documented on the search_*_logic routers
    # execute_request calls for *.search/*.search_by_term/*.search_idle ids.
    return await lookup_meeting_related_entity(
        entity_type=payload["entity_type"],
        query=payload.get("query", ""),
    )


async def _task_lookup_entity_router(payload: Dict[str, Any]) -> str:
    # Same self-catching shape/caveat as _meeting_lookup_related_router above.
    return await lookup_entity_for_task(
        entity_type=payload["entity_type"],
        search_term=payload.get("search_term", ""),
    )


async def _call_log_by_entity_router(payload: Dict[str, Any]) -> str:
    # Same self-catching shape/caveat as _meeting_lookup_related_router above.
    return await get_call_logs(
        entity_id=payload["entity_id"],
        entity_type=payload["entity_type"],
        page=payload.get("page", 0),
        size=payload.get("size", 20),
    )


async def _datetime_parse_router(payload: Dict[str, Any]) -> str:
    # parse_datetime_to_utc_iso_tool is a plain sync function (no Kylas API
    # call at all — pure local conversion), unlike every other router here.
    # It self-catches its own parse errors and returns an "Error: ..."
    # string rather than raising, same asymmetry already documented on the
    # search_*_logic routers execute_request calls elsewhere.
    return parse_datetime_to_utc_iso_tool(
        local_datetime=payload["local_datetime"],
        timezone=payload["timezone"],
    )


async def _task_search_any_relation_router(payload: Dict[str, Any]) -> str:
    # search_tasks_with_any_relation self-catches KylasAPIError/Exception
    # and returns a "✗ ..." string rather than raising — same asymmetry
    # already documented on the search_*_logic routers above.
    return await search_tasks_with_any_relation(
        page=payload.get("page", 0),
        size=payload.get("size", 20),
        sort=payload.get("sort", "createdAt,desc"),
    )


async def _cancel_meeting_router(payload: Dict[str, Any]) -> str:
    return await cancel_meeting(meeting_id=payload["meeting_id"])


async def _delete_meeting_router(payload: Dict[str, Any]) -> str:
    return await delete_meeting(meeting_id=payload["meeting_id"])


# "_meta" entries (and the bucket-scoped lookups below) are NOT
# entity-CRUD-shaped like lead/contact — each one is its own standalone old
# tool with its own real signature, so (unlike get/search/create/update)
# there's no single generic _ENTITY_CONFIG-style router to reuse for
# "lookup" intents; the old system never had one either (lookup_users/
# lookup_products/lookup_pipelines/get_pipeline_details/
# lookup_meeting_related_entity/lookup_entity_for_task/get_call_logs/
# parse_datetime_to_utc_iso_tool/search_tasks_with_any_relation were always
# separate, unrelated tools). One small explicit map, one line per id, is
# the honest shape here — add a line per new "lookup" id, same as any other
# dict-based dispatch already in this file.
_META_LOOKUP_ROUTERS: Dict[str, Any] = {
    "user.lookup": _lookup_users_router,
    "product.lookup": _lookup_products_router,
    "pipeline.lookup": _lookup_pipelines_router,
    "pipeline.details": _pipeline_details_router,
    "meeting.lookup_related": _meeting_lookup_related_router,
    "task.lookup_entity": _task_lookup_entity_router,
    "call_log.by_entity": _call_log_by_entity_router,
    "datetime.parse_to_utc": _datetime_parse_router,
    "task.search_any_relation": _task_search_any_relation_router,
    "team.lookup": _name_lookup_router(lookup_teams_logic),
    "campaign.lookup": _name_lookup_router(lookup_campaigns_logic),
    "campaign.activities": _campaign_activities_router,
    "goal.lookup": _goal_lookup_router,
    "goal.details": _goal_details_router,
    "meeting.cancel": _cancel_meeting_router,
    "meeting.delete": _delete_meeting_router,
    # setup.* routers return a dict, so execute_request's "data" is JSON, not text.
    "setup.fields": lambda payload: setup_fields_logic(payload.get("entity"),
                                                       payload.get("include_inactive", False)),
    "setup.usage": lambda payload: setup_usage_logic(),
    "setup.profiles": lambda payload: setup_profiles_logic(),
    "setup.profile_details": lambda payload: setup_profile_details_logic(payload["profile_id"]),
    "setup.reports": lambda payload: setup_reports_logic(),
    "setup.marketplace_apps": lambda payload: setup_marketplace_apps_logic(payload["query"]),
    "setup.installed_apps": lambda payload: setup_installed_apps_logic(),
    "setup.snapshot": lambda payload: setup_snapshot_logic(payload["sections"]),
}

# Ids that find, create or change a tenant's setup (custom fields, teams,
# users, ...). Their "search"/"create"/"update" is not a record one, so
# execute_request checks this map before routing by intent, and build_payload
# takes the schema of the id's tool in _REGISTRY_ID_TO_META_TOOL. One line per id.
_SETUP_ROUTERS: Dict[str, Any] = {
    "field.create": create_field_logic,
    "field.update": update_field_logic,
    "field.set_active": set_field_active_logic,
    "pipeline.create": create_pipeline_logic,
    "pipeline.update": update_pipeline_logic,
    "pipeline.set_active": set_pipeline_active_logic,
    "product.create": create_product_logic,
    "product.update": update_product_logic,
    "profile.create": create_profile_logic,
    "profile.update": update_profile_logic,
    "team.search": search_teams_logic,
    "team.create": create_team_logic,
    "team.update": update_team_logic,
    "team.set_active": set_team_active_logic,
    "user.search": search_users_logic,
    "user.invite": invite_user_logic,
    "user.update": update_user_logic,
    "user.set_active": set_user_active_logic,
    "user.resend_invite": resend_invite_logic,
    "email_template.variables": email_template_variables_logic,
    "email_template.search": search_email_templates_logic,
    "email_template.create": create_email_template_logic,
    "email_template.update": update_email_template_logic,
    "email_template.set_active": set_email_template_active_logic,
    "goal.options": goal_options_logic,
    "goal.search": search_goals_logic,
    "goal.create": create_goal_logic,
    "goal.update": update_goal_logic,
    "goal.set_active": set_goal_active_logic,
    "smart_list.search": search_smart_lists_logic,
    "smart_list.create": create_smart_list_logic,
    "smart_list.update": update_smart_list_logic,
}


def _without_entity_type(schema: Dict[str, Any]) -> Dict[str, Any]:
    """Drop the "entity_type" property/requirement — redundant once a registry id fixes it."""
    props = schema.get("properties", {})
    props.pop("entity_type", None)
    schema["required"] = [f for f in schema.get("required", []) if f != "entity_type"]
    return schema


def _real_get_schema(tool_name: str) -> Dict[str, Any]:
    """get_lead/get_contact's real inputSchema, copied verbatim."""
    return json.loads(json.dumps(_ORIGINAL_TOOL_PARAMETERS.get(tool_name, {})))


def _real_search_schema() -> Dict[str, Any]:
    """
    search_entity's real inputSchema, with "entity_type" removed (redundant —
    the registry id already fixes it) and "page"/"size"/"sort" kept exactly
    as search_entity actually declares them, defaults included.
    """
    schema = json.loads(json.dumps(_ORIGINAL_TOOL_PARAMETERS.get("search_entity", {})))
    return _without_entity_type(schema)


def _real_search_by_term_schema() -> Dict[str, Any]:
    """search_entity_by_term's real inputSchema, "entity_type" removed."""
    schema = json.loads(json.dumps(_ORIGINAL_TOOL_PARAMETERS.get("search_entity_by_term", {})))
    return _without_entity_type(schema)


def _real_idle_schema() -> Dict[str, Any]:
    """search_idle_entities's real inputSchema, "entity_type" removed."""
    schema = json.loads(json.dumps(_ORIGINAL_TOOL_PARAMETERS.get("search_idle_entities", {})))
    return _without_entity_type(schema)


def _real_create_schema() -> Dict[str, Any]:
    """
    create_entity's real "field_values" property, unwrapped to the top level.
    The real create_entity schema is {entity_type, field_values: {type:
    object, additionalProperties: true}} — no field names anywhere; that
    open-object shape (never firstName/lastName/email) IS the real old
    system's schema, copied as-is. Unwrapped (not nested under
    "field_values") because that's how execute_request's payload for these
    ids actually is structured — a flat object, matching what
    create_lead_logic/create_contact_logic themselves take.
    """
    schema = json.loads(json.dumps(_ORIGINAL_TOOL_PARAMETERS.get("create_entity", {})))
    field_values_schema = schema.get("properties", {}).get("field_values", {"type": "object", "additionalProperties": True})
    return field_values_schema


def _real_update_schema() -> Dict[str, Any]:
    """
    update_entity's real inputSchema is {entity_type, entity_id, field_values:
    {type: object, additionalProperties: true}}. "entity_type" is dropped
    (redundant, same as elsewhere); "entity_id" is KEPT as its real name
    (not renamed to "lead_id") — a real naming inconsistency inherited
    as-is from the old system (get_lead's own real schema calls the same
    concept "lead_id"), not smoothed over here. "field_values" is unwrapped
    to the top level via additionalProperties, same reasoning as
    _real_create_schema — the payload here is flat, matching what
    update_lead_logic/update_contact_logic actually take (id + field dict).
    """
    schema = json.loads(json.dumps(_ORIGINAL_TOOL_PARAMETERS.get("update_entity", {})))
    schema = _without_entity_type(schema)
    props = schema.get("properties", {})
    props.pop("field_values", None)
    return {
        "type": "object",
        "properties": {"entity_id": props.get("entity_id", {"type": "integer"})},
        "required": ["entity_id"],
        "additionalProperties": True,
    }


def _finalize_tool_surface() -> None:
    """
    Unconditionally remove every registered tool/resource except
    _REGISTRY_ONLY_TOOL_NAMES from what gets advertised. Always runs now —
    there is no other mode to preserve. SYSTEM_INSTRUCTIONS itself already
    describes only this final surface (set once, at FastMCP construction
    time above); this function's only remaining job is trimming components.
    """
    components = mcp.local_provider._components
    removed = [k for k in components if _plain_component_name(k) not in _REGISTRY_ONLY_TOOL_NAMES]
    for k in removed:
        del components[k]
    logger.info(
        "Registry tool surface finalized — advertising only %s (%d component(s) hidden, %d remain)",
        sorted(_REGISTRY_ONLY_TOOL_NAMES), len(removed), len(components),
    )


_finalize_tool_surface()
