"""Smart lists: find them, create them, change them (/v1/search-lists, sd-search; a task's at
/v1/tasks/search-lists, sd-productivity).

A smart list is a saved list of one entity's records (lead, contact, deal, company or task): a name, a
description, its filters and its columns. Its name is unique among the entity's smart lists in the
whole tenant, other users' included. Kylas shows a smart list to the user who made it and to those who
may read every list, and its own lists (All leads, ...) to everyone; these tools do not change Kylas's
own lists, since a change reaches every user.

Filters are the ones <entity>.search takes, checked as it checks them (app.entities.search_rule), with
a picklist value given by its option's id, internal name or label; they are saved as Kylas's filter
panel saves them, so the list opens there with them. sd-search refuses a bad filter only as "invalid
search request" and sd-productivity not at all, so this check is the one that names what is wrong.

A new list has the entity's default list columns (its list layout's defaultConfig), as Kylas's list
page starts with, unless columns are given; id is always one. sd-search's update keeps what it is not
sent but replaces filters and columns together, and sd-productivity's takes the whole list, so an
update sends the list as read with the changes.

The *_logic functions take execute_request's payload and return a compact dict; errors are raised as
in app.fields.
"""
import asyncio
import json
from typing import Any, Dict, List, Optional

from app.client import KylasAPIError
from app.config_write import (READ_HINTS, WRITE_HINTS, AlreadyExistsError, call, choices, error_code, listing, norm,
                               only, page_number, read, text, unchanged)
from app.entities import (_BUCKET_PICKLIST_RULES, _fetch_company_fields, _fetch_contact_fields, _fetch_deal_fields,
                          _fetch_lead_fields, _fetch_task_fields, filterable_fields, search_rule)
from app.helpers import resolve_picklist_values
from app.server import mcp

# entity: its smart lists, their search, its list layout, its fields
_ENTITIES = {
    "lead": ("/v1/search-lists/lead", "/v1/search-lists/fetch/lead", "/v1/leads/layout/list", _fetch_lead_fields),
    "contact": ("/v1/search-lists/contact", "/v1/search-lists/fetch/contact", "/v1/contacts/layout/list",
                _fetch_contact_fields),
    "deal": ("/v1/search-lists/deal", "/v1/search-lists/fetch/deal", "/v1/deals/layout/list", _fetch_deal_fields),
    "company": ("/v1/search-lists/company", "/v1/search-lists/fetch/company", "/v1/companies/layout/list",
                _fetch_company_fields),
    "task": ("/v1/tasks/search-lists", "/v1/tasks/search-lists/search", "/v1/ui/layouts/list/task",
             _fetch_task_fields),
}
_NAME_TAKEN = ("003004", "007038")  # sd-search's, sd-productivity's


def _entity(value: Any) -> str:
    wanted = norm(value)
    if wanted not in _ENTITIES:
        raise ValueError(f"entity must be one of {', '.join(_ENTITIES)}; got {value!r}")
    return wanted


def _summary(entity: str, smart_list: Dict[str, Any]) -> Dict[str, Any]:
    rules = ((smart_list.get("searchRequest") or {}).get("jsonRule") or {}).get("rules") or []
    answer = {"id": smart_list.get("id"), "name": smart_list.get("name"), "entity": entity,
              "filters": [{"field": rule.get("id"), "operator": rule.get("operator"), "value": rule.get("value")}
                          for rule in rules if isinstance(rule, dict)]}
    if smart_list.get("description"):
        answer["description"] = smart_list["description"]
    if smart_list.get("systemDefault"):
        answer["kylas_own"] = True
    return answer


def _description(value: Any) -> str:
    """A description as written (trimmed); "" clears it."""
    result = str(value).strip()
    if len(result) > 2550:
        raise ValueError(f"description must be at most 2550 characters; got {len(result)}")
    return result


# --- filters and columns -----------------------------------------------------------------

def _options(entity: str, filters: List[Dict[str, Any]], fields: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """filters with each picklist value as the search takes it: its option's id (or, for the fields
    that take one, its internal name), given by id, internal name or label; one the field does not
    have is refused, naming its options."""
    picklists = {field.get("name"): field for field in fields
                 if field.get("type") in ("PICK_LIST", "MULTI_PICKLIST") and field.get("name")}
    resolved = []
    for rule in filters:
        field = picklists.get(rule.get("field"))
        if field is None or rule.get("value") in (None, "", []):
            resolved.append(rule)
            continue
        name = field["name"]
        values = resolve_picklist_values({name: rule["value"]}, fields, only={name},
                                         name_fields=_BUCKET_PICKLIST_RULES[entity]["internal_name"])
        resolved.append({**rule, "value": values[name]})
    return resolved


async def _rule(entity: str, filters: Any) -> Optional[Dict[str, Any]]:
    """filters as Kylas's jsonRule; none (an empty list) is no rule, the list showing every record."""
    if not isinstance(filters, list) or not all(isinstance(rule, dict) for rule in filters):
        raise ValueError("filters must be a list of {field, operator, value}")
    if not filters:
        return None
    fields = await _ENTITIES[entity][3]()
    rule, error = await search_rule(entity, _options(entity, filters, fields), filterable_fields(entity, fields))
    if error:
        raise ValueError(f"filters: {error} build_payload(\"{entity}.search\") lists the fields, their operators "
                         "and options.")
    return rule


async def _columns(entity: str, wanted: Any = None) -> List[str]:
    """The list's columns by id, id among them: those wanted, each by id or header, or the entity's
    default list columns."""
    if wanted is not None and (not isinstance(wanted, list) or not wanted
                               or not all(isinstance(column, str) for column in wanted)):
        raise ValueError("columns must be a non-empty list of field names or headers")
    layout = await call("GET", _ENTITIES[entity][2], "Read the list layout")
    columns = [column for column in ((layout.get("pageConfig") or {}).get("tableConfig") or {}).get("columns") or []
               if isinstance(column, dict) and column.get("id")]
    if wanted is None:  # as Kylas's list page: the default columns the user can see
        offered = {column["id"] for column in columns
                   if column.get("isAccessible", column.get("accessible")) is not False}
        ids = [field for field in (layout.get("defaultConfig") or {}).get("fields") or []
               if isinstance(field, str) and (not columns or field in offered)]
    else:
        by_name = {"id": "id"}  # every list has it, though the layout does not offer it
        for column in columns:
            by_name.setdefault(norm(column.get("header")), column["id"])
            by_name[norm(column["id"])] = column["id"]
        ids = []
        for name in wanted:
            if norm(name) not in by_name:
                raise ValueError(f"columns: the {entity} list has no column {name!r}. "
                                 f"{choices(name, [str(column.get('header')) for column in columns])}")
            ids.append(by_name[norm(name)])
    return list(dict.fromkeys(ids + ["id"]))


# --- finding smart lists -----------------------------------------------------------------

async def _search(entity: str, words: Optional[str], page: int) -> Dict[str, Any]:
    """One page (50, by name) of the entity's smart lists the caller can see, those whose name or
    description holds words if given, as Kylas's list picker finds them."""
    rule = None if words is None else {"condition": "AND", "valid": True, "rules": [
        {"id": "multi_field", "field": "multi_field", "type": "multi_field", "operator": "multi_field",
         "value": words}]}
    data = await call("POST", f"{_ENTITIES[entity][1]}?sort=name,asc&page={page}&size=50", "Search smart lists",
                      {"jsonRule": rule})
    return data if isinstance(data, dict) else {}


async def _named(entity: str, name: str) -> Optional[Dict[str, Any]]:
    """The entity's smart list with this name (case and spacing ignored) the caller can see."""
    found = await _search(entity, name, 0)
    return next((smart_list for smart_list in found.get("content") or []
                 if isinstance(smart_list, dict) and norm(smart_list.get("name")) == norm(name)), None)


async def _find(entity: str, wanted: Any, key: str) -> Dict[str, Any]:
    """The entity's smart list named wanted, or with id wanted."""
    if isinstance(wanted, bool) or not norm(wanted):
        raise ValueError(f"{key} takes a smart list's name or id")
    named = await _named(entity, " ".join(str(wanted).split()))
    if named:
        return named
    by_id = str(wanted).strip().isdigit()
    missing = (f"{key}: no {entity} smart list named {wanted!r}{' or with that id' if by_id else ''} "
               "(smart_list.search finds them)")
    if by_id:
        smart_list = await read(f"{_ENTITIES[entity][0]}/{str(wanted).strip()}", "Read smart list", missing,
                                ("003005", "007039"))  # sd-search's, sd-productivity's code for it
        if smart_list.get("id"):
            return smart_list
    raise ValueError(missing)


# --- smart_list.search / smart_list.create / smart_list.update ---------------------------

async def search_smart_lists_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    only(payload, ("entity", "text", "page"), "smart_list.search")
    entity = _entity(payload.get("entity"))
    page = page_number(payload)
    words = text(payload["text"], "text", (1, 255)) if payload.get("text") is not None else None
    data = await _search(entity, words, page)
    smart_lists = [_summary(entity, smart_list) for smart_list in data.get("content") or []
                   if isinstance(smart_list, dict)]
    return listing("smart_lists", smart_lists, data, page)


async def create_smart_list_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    only(payload, ("entity", "name", "description", "filters", "columns"), "smart_list.create")
    entity = _entity(payload.get("entity"))
    name = text(payload.get("name"), "name", (1, 255))
    description = _description(payload["description"]) if payload.get("description") is not None else None
    taken, rule, columns = await asyncio.gather(_named(entity, name), _rule(entity, payload.get("filters") or []),
                                                _columns(entity, payload.get("columns")))
    if taken:
        raise AlreadyExistsError(
            f"A {entity} smart list named {taken.get('name')!r} already exists (id {taken.get('id')}). Use it, or "
            "change it with smart_list.update.", _summary(entity, taken))
    body = {"name": name, "description": description or None, "searchRequest": {"fields": columns, "jsonRule": rule}}
    try:
        created = await call("POST", _ENTITIES[entity][0], "Create smart list", body)
    except KylasAPIError as error:
        if error_code(error) in _NAME_TAKEN:  # the name is taken by a list the caller cannot see
            raise AlreadyExistsError(f"Another user's {entity} smart list is already named {name!r}, one the "
                                     "caller cannot see: choose another name.", {"name": name}) from error
        raise
    # as sent, with what Kylas answers over it
    return _summary(entity, {**body, **(created if isinstance(created, dict) else {})})


async def update_smart_list_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    only(payload, ("entity", "smart_list", "new_name", "description", "filters", "columns"), "smart_list.update")
    entity = _entity(payload.get("entity"))
    if all(payload.get(key) is None for key in ("new_name", "description", "filters", "columns")):
        raise ValueError("Nothing to change: give at least one of new_name, description, filters, columns")
    new_name = text(payload["new_name"], "new_name", (1, 255)) if payload.get("new_name") is not None else None
    description = _description(payload["description"]) if payload.get("description") is not None else None
    found, clash, rule, columns = await asyncio.gather(  # a part not changed has nothing to read
        _find(entity, payload.get("smart_list"), "smart_list"),
        _named(entity, new_name) if new_name else asyncio.sleep(0),
        _rule(entity, payload["filters"]) if payload.get("filters") is not None else asyncio.sleep(0),
        _columns(entity, payload["columns"]) if payload.get("columns") is not None else asyncio.sleep(0))
    if found.get("systemDefault"):
        raise ValueError(f"{found.get('name')!r} is one of Kylas's own {entity} lists, which every user sees: these "
                         "tools do not change it. Create a smart list instead (smart_list.create).")
    if clash and clash.get("id") != found.get("id"):
        raise ValueError(f"Another {entity} smart list is already named {clash.get('name')!r} (id {clash.get('id')})")

    request = found.get("searchRequest") or {}
    saved = {"name": found.get("name"), "description": found.get("description"),
             "searchRequest": {"fields": request.get("fields"), "jsonRule": request.get("jsonRule")}}
    body = {"name": new_name or saved["name"],
            "description": saved["description"] if description is None else description,
            "searchRequest": {"fields": columns or saved["searchRequest"]["fields"],
                              "jsonRule": saved["searchRequest"]["jsonRule"] if payload.get("filters") is None
                              else rule}}
    # Filters and columns compare exactly (a rule's "id" is its field, not the rule; columns keep their order).
    if body["searchRequest"] == saved["searchRequest"] and unchanged(
            {"name": body["name"], "description": body["description"]},
            {"name": saved["name"], "description": saved["description"]}):
        return _summary(entity, found)  # nothing changes: no call
    try:
        updated = await call("PUT", f"{_ENTITIES[entity][0]}/{found.get('id')}", "Update smart list", body)
    except KylasAPIError as error:
        if new_name and error_code(error) in _NAME_TAKEN:  # the name is taken by a list the caller cannot see
            raise ValueError(f"Another user's {entity} smart list is already named {new_name!r}, one the caller "
                             "cannot see: choose another name") from error
        raise
    return _summary(entity, {**found, **body, **(updated if isinstance(updated, dict) else {})})


# ---------------------------------------------------------------------------
# Hidden tools: their parameters are the smart_list.* input schemas
# ---------------------------------------------------------------------------

@mcp.tool(annotations=READ_HINTS)
async def search_smart_lists(entity: str, text: Optional[str] = None, page: int = 0) -> str:
    """Find an entity's smart lists by name or description. See the smart_list.search usage notes."""
    return json.dumps(await search_smart_lists_logic({"entity": entity, "text": text, "page": page}))


@mcp.tool(annotations=WRITE_HINTS)
async def create_smart_list(entity: str, name: str, description: Optional[str] = None,
                            filters: Optional[List[Dict[str, Any]]] = None, columns: Optional[List[str]] = None) -> str:
    """Create a smart list. See the smart_list.create usage notes."""
    return json.dumps(await create_smart_list_logic(
        {"entity": entity, "name": name, "description": description, "filters": filters, "columns": columns}))


@mcp.tool(annotations={**WRITE_HINTS, "destructiveHint": True, "idempotentHint": True})
async def update_smart_list(entity: str, smart_list: str, new_name: Optional[str] = None,
                            description: Optional[str] = None, filters: Optional[List[Dict[str, Any]]] = None,
                            columns: Optional[List[str]] = None) -> str:
    """Rename a smart list or change its description, filters or columns. See the smart_list.update usage notes."""
    return json.dumps(await update_smart_list_logic(
        {"entity": entity, "smart_list": smart_list, "new_name": new_name, "description": description,
         "filters": filters, "columns": columns}))
