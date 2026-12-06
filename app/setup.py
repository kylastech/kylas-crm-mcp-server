"""Read-only reads of a tenant's setup, for the onboarding agent.

Every *_logic function here returns a compact dict (never formatted text):
execute_request puts it as-is under "data", so a program can read it without
parsing. Kylas errors are left to raise KylasAPIError, which execute_request
turns into its usual {"ok": false, "error": ...} envelope.

The setup_* tools at the bottom are never advertised (_finalize_tool_surface
hides them); they exist so build_payload can reuse their inputSchema for the
matching setup.* registry ids, the same way the _meta lookups work.
"""

import html
import json
import re
from typing import Any, Dict, List

from app.client import get_client, handle_api_response
from app.entities import (
    _fetch_company_fields,
    _fetch_contact_fields,
    _fetch_deal_fields,
    _fetch_lead_fields,
    _fetch_task_fields,
)
from app.server import mcp

_TAG = re.compile(r"<[^>]*>")
_SPACES = re.compile(r"\s+")


def plain_text(value: Any) -> str:
    """A tenant-entered label as plain text: tags removed, entities decoded,
    whitespace collapsed. Labels can hold HTML (e.g. "<h1>Students</h1>"), and
    they end up in prompts and UI copy, where markup must never pass through."""
    if value is None:
        return ""
    text = _TAG.sub(" ", str(value))
    return _SPACES.sub(" ", html.unescape(text)).strip()


# ---------------------------------------------------------------------------
# setup.labels
# ---------------------------------------------------------------------------

async def setup_labels_logic() -> Dict[str, Dict[str, str]]:
    """{"lead": {"singular": "Student", "plural": "Students"}, ...}.

    Calls the API itself instead of helpers._fetch_entity_labels, which
    returns {} on any failure: here a failure has to reach the caller as an
    error, not as "this tenant renamed nothing"."""
    async with get_client() as client:
        response = await client.get("/v1/entities/label")
        data = await handle_api_response(response, "Fetch entity labels")
    labels: Dict[str, Dict[str, str]] = {}
    for entity, names in (data or {}).items():
        if not isinstance(names, dict):
            continue
        labels[str(entity).lower()] = {
            "singular": plain_text(names.get("displayName")) or str(entity).title(),
            "plural": plain_text(names.get("displayNamePlural")) or str(entity).title(),
        }
    return labels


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
        "label": plain_text(field.get("displayName") or field.get("label") or field.get("name")),
        "type": field.get("type", "UNKNOWN"),
        "standard": standard,
        "required": bool(field.get("required", False)),
    }
    if not standard and field.get("id") is not None:
        out["id"] = field["id"]
    if out["type"] in _PICKLIST_TYPES:
        out["options"] = [
            {"id": v.get("id"), "name": v.get("name"), "label": plain_text(v.get("displayName") or v.get("name"))}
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
# Hidden tools: input schemas for build_payload (see module docstring)
# ---------------------------------------------------------------------------

@mcp.tool(annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True})
async def setup_labels() -> str:
    """This tenant's display names per entity, as plain text."""
    return json.dumps(await setup_labels_logic())


@mcp.tool(annotations={"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True})
async def setup_fields(entity: str) -> str:
    """
    Compact list of an entity's active fields with picklist options.
    entity: lead, deal, contact, company, task or product.
    """
    return json.dumps(await setup_fields_logic(entity))
