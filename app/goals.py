"""Goals: the choices a goal takes; find them, create them, change them, turn them on or off
(/v1/reports/goals, sd-report).

A goal is for one entity (lead, deal, meeting, call), fixed once it is created. It counts, adds up
or averages one metric of the records a date field puts in each period of its frequency (daily to
annually), with a target for each value of one dimension: each user of a user field (owner,
created by, meeting participants, ...) or, on deals, each product. Its total is the sum of the
targets. Every choice is the tenant's own (GET /v1/reports/goals/config/{entity}s, which Kylas's
goal form reads): goal.options lists them, and create and update take them by field or label,
users by email or id and products by name or id, refusing anything else with the options. Its
filters are a report's, checked by the same code (app.reports.filter_rules).

Kylas does not keep goal names unique, so a create answers ALREADY_EXISTS for a name in use (case
ignored). Kylas's update takes the whole goal, so an update reads it and sends it back with the
changes; like Kylas's goal page, it does not change a goal that is off.

The *_logic functions take execute_request's payload and return a compact dict; errors are raised
as in app.fields.
"""
import asyncio
import json
import math
from typing import Any, Dict, List, Optional, Tuple

from app.config import DEFAULT_TIMEZONE
from app.config_write import (READ_HINTS, WRITE_HINTS, AlreadyExistsError, call, choices, clearable, flag, listing,
                               norm, only, page_number, read, text, unchanged)
from app.entities import _fetch_current_user
from app.helpers import _fetch_entity_labels
from app.products import find_product
from app.reports import (_GOAL_ENTITIES, _fetch_tenant_currency, _format_report_filter, _usable, filter_rules,
                         metrics_for_dimension)
from app.server import mcp
from app.teams import find_users, rule, user_name

_GOALS = "/v1/reports/goals"
_NAME = (3, 255)
_CHANGES = ("new_name", "description", "dimension", "metric", "date_field", "frequency", "targets", "owners",
            "show_others_progress", "filters")


def _entity(value: Any) -> str:
    """lead, deal, meeting or call, as written in any case or the plural."""
    entity = str(value or "").strip().lower()
    entity = {"leads": "lead", "deals": "deal", "meetings": "meeting", "calls": "call", "call_log": "call",
              "call_logs": "call"}.get(entity, entity)
    if entity not in _GOAL_ENTITIES:
        raise ValueError(f"entity must be one of {', '.join(_GOAL_ENTITIES)}; got {value!r}")
    return entity


def _summary(goal: Dict[str, Any]) -> Dict[str, Any]:
    return {"id": goal.get("id"), "name": goal.get("name"), "entity": str(goal.get("entityType") or "").lower(),
            "dimension": (goal.get("dimension") or {}).get("header"),
            "metric": (goal.get("metric") or {}).get("header"),
            "frequency": (goal.get("frequency") or {}).get("type"), "total": goal.get("value"),
            "active": bool(goal.get("active"))}


# --- the tenant's choices ----------------------------------------------------------------

async def _config(entity: str) -> Dict[str, Any]:
    """The goal choices of entity: dimensions with their metrics, filters, frequencies."""
    data = await call("GET", f"{_GOALS}/config/{entity}s", "Read goal options")
    return data if isinstance(data, dict) else {}


def _dimensions(config: Dict[str, Any]) -> List[Dict[str, Any]]:
    """The dimensions a goal takes targets for: user fields and products, as Kylas's form offers
    values only for them."""
    return [dimension for dimension in config.get("dimensions") or [] if isinstance(dimension, dict)
            and dimension.get("active") and dimension.get("fieldType") in ("LOOK_UP", "MEETING_INVITEES")
            and metrics_for_dimension(dimension)]


def _target_kind(dimension: Dict[str, Any]) -> str:
    return "product" if dimension.get("id") == "products" else "user"  # sd-ui DimensionRelatedEntity


def _date_fields(config: Dict[str, Any]) -> List[Dict[str, Any]]:
    return [field for field in config.get("filters") or [] if isinstance(field, dict) and _usable(field)
            and field.get("fieldType") in ("DATE_PICKER", "DATETIME_PICKER")]


def _pick(items: List[Dict[str, Any]], wanted: Any, key: str) -> Dict[str, Any]:
    """The item whose id or header is wanted (case and spacing ignored)."""
    if wanted is None or isinstance(wanted, (bool, dict, list)) or not norm(wanted):
        raise ValueError(f"{key} is required: one of this entity's, by field or label")
    found = next((item for item in items if norm(wanted) in (norm(item.get("id")), norm(item.get("header")))), None)
    if found is None:
        names = [f"{item.get('id')} ({item.get('header')})" for item in items]
        raise ValueError(f"{key}: {wanted!r} is not one of this entity's. {choices(wanted, names)}")
    return found


def _frequency(config: Dict[str, Any], wanted: Any) -> Dict[str, Any]:
    """The frequency named wanted (DAILY or Daily, ...) as Kylas takes it."""
    frequencies = [{"id": item.get("name"), "header": item.get("displayName")}
                   for item in config.get("frequencies") or [] if isinstance(item, dict)]
    frequency = _pick(frequencies, wanted, "frequency")
    return {"type": frequency["id"], "start": None, "end": None, "header": frequency["header"]}


async def _plural(entity: str) -> str:
    """entity's plural as the tenant names it, else as Kylas's form writes it (calls: "Call logs")."""
    labels = (await _fetch_entity_labels()).get(entity.upper()) or {}
    return labels.get("displayNamePlural") or {"call": "Call logs"}.get(entity, f"{entity.title()}s")


def _metric_label(metric: Dict[str, Any], plural: str) -> str:
    """sd-ui getMetricLabelByFieldAndType: "Number of Leads", "Sum of Deal Value"."""
    kind = {"COUNT": "Number", "SUM": "Sum", "AVERAGE": "Average"}.get(str(metric.get("type")), metric.get("type"))
    counted = plural if metric.get("type") == "COUNT" and metric.get("field") == "id" else metric.get("header")
    return f"{kind} of {counted}"


def _metric(dimension: Dict[str, Any], wanted: Any) -> Dict[str, Any]:
    """The supported metric of dimension that wanted {type, field} names (field by id or label)."""
    metrics = metrics_for_dimension(dimension)
    named = [f"{metric.get('type')} {metric.get('field')} ({metric.get('header')})" for metric in metrics]
    if not isinstance(wanted, dict) or not wanted.get("type") or not wanted.get("field"):
        raise ValueError(f"metric is required: {{type, field}} that {dimension.get('id')} takes. {choices('', named)}")
    found = next((metric for metric in metrics if norm(metric.get("type")) == norm(wanted["type"])
                  and norm(wanted["field"]) in (norm(metric.get("field")), norm(metric.get("header")))), None)
    if found is None:
        asked = f"{wanted['type']} {wanted['field']}"
        raise ValueError(f"metric: {asked} is not one {dimension.get('id')} takes. {choices(asked, named)}")
    return found


# --- targets, owners, filters ------------------------------------------------------------

def _amount(value: Any, key: str) -> float:
    """A target: a number above 0, to 4 decimals as Kylas's form keeps it."""
    try:
        number = round(float(value), 4)
    except (TypeError, ValueError):
        number = 0.0
    if isinstance(value, bool) or not math.isfinite(number) or number <= 0:
        raise ValueError(f"{key} must be a number above 0; got {value!r}")
    return number


async def _targets(wanted: Any, dimension: Dict[str, Any]) -> List[Dict[str, Any]]:
    """targets [{user | product, value}] as Kylas's fieldValues for dimension: one for each user
    (by email or id) or product (by name or id)."""
    kind = _target_kind(dimension)
    if not isinstance(wanted, list) or not wanted:
        raise ValueError(f"targets is required: a list of {{{kind}, value}}, one for each {kind} of the goal")
    for i, target in enumerate(wanted):
        if not isinstance(target, dict) or target.get(kind) is None or set(target) - {kind, "value"}:
            raise ValueError(f"targets[{i}] takes {kind} and value; got {target!r}")
    values = [_amount(target.get("value"), f"targets[{i}].value") for i, target in enumerate(wanted)]
    if kind == "user":
        users = await find_users([target["user"] for target in wanted], "targets")
        by_key = {**{str(user.get("email") or "").casefold(): user for user in users},
                  **{str(user.get("id")): user for user in users}}
        found = [by_key[str(int(target["user"])) if str(target["user"]).strip().isdigit()
                        else str(target["user"]).strip().casefold()] for target in wanted]
        names = [user_name(user) for user in found]
    else:
        found = list(await asyncio.gather(*(find_product(target["product"]) for target in wanted)))
        names = [product.get("name") for product in found]
    ids = [item.get("id") for item in found]
    twice = next((name for name, item_id in zip(names, ids) if ids.count(item_id) > 1), None)
    if twice is not None:
        raise ValueError(f"targets: {twice} is given twice; each {kind} takes one target")
    return [{"fieldName": dimension.get("id"), "fieldType": dimension.get("fieldType"),
             "lookupEntity": (dimension.get("lookup") or {}).get("entity"), "fieldValueId": item_id,
             "fieldValueName": name, "value": value} for item_id, name, value in zip(ids, names, values)]


async def _owners(wanted: Any, me: Optional[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """The goal's owners (emails or ids) as Kylas keeps them; not given, the caller (me), as Kylas's form."""
    users = [me] if wanted is None else await find_users(wanted, "owners")
    return [{"id": user.get("id"), "name": user_name(user)} for user in users if isinstance(user, dict)]


async def _filters(entity: str, config: Dict[str, Any], specs: Any, date_field: Dict[str, Any],
                   me: Optional[Dict[str, Any]]) -> Tuple[List[Dict[str, Any]], List[str]]:
    """filters [{field, operator, value}] as Kylas keeps a goal's, checked as a report's, and the notes
    on what was added; dates in the caller's (me) timezone. A goal keeps no time of day: no from or to."""
    if not isinstance(specs, list):
        raise ValueError("filters must be a list of {field, operator, value}")
    for i, spec in enumerate(specs):
        if isinstance(spec, dict) and set(spec) - {"field", "operator", "value"}:
            raise ValueError(f"filters[{i}] takes field, operator and value; got {sorted(spec)}")
    if not specs:
        return [], []
    filters = [field for field in config.get("filters") or [] if isinstance(field, dict) and _usable(field)]
    notes: List[str] = []
    timezone = (me or {}).get("timezone") or DEFAULT_TIMEZONE
    rules = filter_rules(entity, filters, specs, date_field, "date_field", timezone, await _fetch_tenant_currency(),
                         notes)
    headers = {field.get("id"): field.get("header") for field in filters}
    return [{"operator": kept["operator"], "field": kept["field"], "header": headers.get(kept["field"]),
             "type": kept["type"], "value": kept["value"], "fieldType": kept["fieldInputType"],
             "primaryField": kept["primaryField"], "property": kept["property"]} for kept in rules], notes


def _dimension_body(dimension: Dict[str, Any]) -> Dict[str, Any]:
    return {"field": dimension.get("id"), "header": dimension.get("header"), "fieldType": dimension.get("fieldType"),
            "lookupEntity": (dimension.get("lookup") or {}).get("entity"), "format": None}


def _metric_body(metric: Dict[str, Any], plural: str) -> Dict[str, Any]:
    return {"type": metric.get("type"), "field": metric.get("field"), "fieldType": str(metric.get("field")).upper(),
            "header": _metric_label(metric, plural)}


def _date_range(field: Dict[str, Any]) -> Dict[str, Any]:
    """The date field as Kylas takes it; Kylas sets its range from the frequency."""
    return {"field": field.get("id"), "fieldType": field.get("fieldType"), "header": field.get("header"),
            "type": "date"}


# --- finding goals -----------------------------------------------------------------------

async def _search(rules: List[Dict[str, Any]], page: int) -> Dict[str, Any]:
    """One page (50, by name) of sd-report's goal search: the goals the caller can read."""
    data = await call("POST", f"{_GOALS}/search?page={page}&size=50&sort=name,asc", "Search goals",
                      {"jsonRules": rules})
    return data if isinstance(data, dict) else {}


async def _named(name: str) -> Optional[Dict[str, Any]]:
    """The goal with this name (case ignored, as Kylas's equal compares names), on or off."""
    found = await _search([rule("name", "equal", name, "string")], 0)
    return next((goal for goal in found.get("content") or []
                 if isinstance(goal, dict) and norm(goal.get("name")) == norm(name)), None)


async def _find(wanted: Any, key: str) -> Dict[str, Any]:
    """The goal named wanted, or with id wanted, as Kylas reads it."""
    if isinstance(wanted, bool) or not norm(wanted):
        raise ValueError(f"{key} takes a goal's name or id")
    named = await _named(str(wanted).strip())
    if named:
        return named
    by_id = str(wanted).strip().isdigit()
    missing = f"{key}: no goal named {wanted!r}{' or with that id' if by_id else ''} (goal.search finds them)"
    if by_id:
        goal = await read(f"{_GOALS}/{str(wanted).strip()}", "Read goal", missing)
        if goal.get("id"):
            return goal
    raise ValueError(missing)


# --- goal.options / goal.search ----------------------------------------------------------

async def goal_options_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    only(payload, ("entity", "fields"), "goal.options")
    entity = _entity(payload.get("entity"))
    fields = payload.get("fields") or []
    if not isinstance(fields, list):
        raise ValueError(f"fields takes a list of filter fields; got {fields!r}")
    requested = {str(name).strip().lower() for name in fields}
    config, currency, plural = await asyncio.gather(_config(entity), _fetch_tenant_currency(), _plural(entity))
    operator_sets: Dict[str, str] = {}
    filters: List[str] = []
    for field in config.get("filters") or []:
        if isinstance(field, dict) and _usable(field):
            filters += _format_report_filter(
                entity, field, requested, currency, operator_sets,
                fields_call='goal.options with entity "{entity}" and fields ["{field}"]',
                date_rules="none for most operators; [start, end] dates in the user's local time for between; "
                           "N (1-364) for last_n_days / next_n_days")
    return {
        "entity": entity,
        "dimensions": [{"field": dimension.get("id"), "label": dimension.get("header"),
                        "targets": f"{_target_kind(dimension)}s",
                        "metrics": [{"type": metric.get("type"), "field": metric.get("field"),
                                     "label": _metric_label(metric, plural)}
                                    for metric in metrics_for_dimension(dimension)]}
                       for dimension in _dimensions(config)],
        "date_fields": [{"field": field.get("id"), "label": field.get("header")} for field in _date_fields(config)],
        "frequencies": [frequency.get("name") for frequency in config.get("frequencies") or []],
        "operator_sets": {name: operators for operators, name in operator_sets.items()},
        "filters": filters,
    }


async def search_goals_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    only(payload, ("text", "entity", "active", "page"), "goal.search")
    page = page_number(payload)
    active = flag(payload, "active")
    rules: List[Dict[str, Any]] = []
    if payload.get("text") is not None:
        rules.append(rule("name", "contains", text(payload["text"], "text", (1, 255)), "string"))
    if payload.get("entity") is not None:
        rules.append(rule("entityType", "equal", _entity(payload["entity"]).upper(), "string"))
    if active is not None:
        rules.append(rule("active", "equal", active, "boolean"))
    data = await _search(rules, page)
    return listing("goals", [_summary(goal) for goal in data.get("content") or [] if isinstance(goal, dict)],
                   data, page)


# --- goal.create / goal.update / goal.set_active -----------------------------------------

async def create_goal_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    only(payload, ("name", "description", "entity", "dimension", "metric", "date_field", "frequency", "targets",
                   "owners", "show_others_progress", "filters"), "goal.create")
    name = text(payload.get("name"), "name", _NAME)
    description = clearable(payload["description"], "description", (1, 255)) \
        if payload.get("description") is not None else None
    entity = _entity(payload.get("entity"))
    show = flag(payload, "show_others_progress")
    taken, config, me = await asyncio.gather(_named(name), _config(entity), _fetch_current_user())
    if taken:
        raise AlreadyExistsError(f"A goal named {taken.get('name')!r} already exists (id {taken.get('id')}). "
                                 "Use it, or change it with goal.update.", _summary(taken))
    dimension = _pick(_dimensions(config), payload.get("dimension"), "dimension")
    metric = _metric(dimension, payload.get("metric"))
    date_field = _pick(_date_fields(config), payload.get("date_field") or "createdAt", "date_field")
    frequency = _frequency(config, payload.get("frequency"))
    targets, owners, (filters, notes), plural = await asyncio.gather(
        _targets(payload.get("targets"), dimension), _owners(payload.get("owners"), me),
        _filters(entity, config, payload.get("filters") or [], date_field, me), _plural(entity))
    body = {"name": name, "description": description, "entityType": entity.upper(),
            "value": round(sum(target["value"] for target in targets), 4),
            "dimensions": [_dimension_body(dimension)], "metrics": [_metric_body(metric, plural)],
            "frequency": frequency, "dateRange": _date_range(date_field), "filters": filters, "fieldValues": targets,
            "owners": owners, "showOthersProgress": True if show is None else show}
    created = await call("POST", _GOALS, "Create goal", body)
    created = created if isinstance(created, dict) else {}
    answer = {"id": created.get("id"), "name": name, "entity": entity, "total": body["value"], "active": True,
              "report_id": created.get("defaultReportId")}
    return {**answer, "notes": notes} if notes else answer


def _as_sent(goal: Dict[str, Any]) -> Dict[str, Any]:
    """The goal as Kylas's update takes it, from its read form."""
    return {"name": goal.get("name"), "description": goal.get("description"), "entityType": goal.get("entityType"),
            "value": goal.get("value"), "dimensions": [goal.get("dimension")], "metrics": [goal.get("metric")],
            "frequency": goal.get("frequency"), "dateRange": goal.get("dateRange"),
            "filters": goal.get("filters") or [],
            "fieldValues": goal.get("fieldValues") or [], "owners": goal.get("owners") or [],
            "showOthersProgress": goal.get("showOthersProgress")}


async def update_goal_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    only(payload, ("goal",) + _CHANGES, "goal.update")
    if all(payload.get(key) is None for key in _CHANGES):
        raise ValueError(f"Nothing to change: give at least one of {', '.join(_CHANGES)}")
    new_name = text(payload["new_name"], "new_name", _NAME) if payload.get("new_name") is not None else None
    show = flag(payload, "show_others_progress")
    goal = await _find(payload.get("goal"), "goal")
    if not goal.get("active"):
        raise ValueError(f"Goal {goal.get('name')!r} is off, and as in Kylas a goal that is off cannot be changed: "
                         "turn it on with goal.set_active first")
    entity = str(goal.get("entityType") or "").lower()
    choosing = any(payload.get(key) is not None
                   for key in ("dimension", "metric", "date_field", "frequency", "filters"))
    clash, config, me = await asyncio.gather(
        _named(new_name) if new_name else asyncio.sleep(0), _config(entity) if choosing else asyncio.sleep(0),
        _fetch_current_user() if payload.get("filters") is not None else asyncio.sleep(0))
    if clash and clash.get("id") != goal.get("id"):
        raise ValueError(f"Another goal is already named {clash.get('name')!r} (id {clash.get('id')})")

    # Kylas takes the whole goal on update: the goal as read, with the changes asked.
    sent = _as_sent(goal)
    body = dict(sent, name=new_name or sent["name"])
    if payload.get("description") is not None:
        body["description"] = clearable(payload["description"], "description", (1, 255))
    current = goal.get("dimension") or {}
    dimension = {"id": current.get("field"), "fieldType": current.get("fieldType"),
                 "lookup": {"entity": current.get("lookupEntity")}}  # the goal's own, for new targets
    if payload.get("dimension") is not None or payload.get("metric") is not None:
        dimension = _pick(_dimensions(config), payload.get("dimension") or current.get("field"), "dimension")
        if dimension.get("id") != current.get("field"):
            if payload.get("targets") is None:
                raise ValueError(f"targets is required with a new dimension: one for each {_target_kind(dimension)}")
            body["dimensions"] = [_dimension_body(dimension)]
        metric = goal.get("metric") or {}
        chosen = _metric(dimension, payload.get("metric") or {"type": metric.get("type"), "field": metric.get("field")})
        if (chosen.get("type"), chosen.get("field")) != (metric.get("type"), metric.get("field")):
            body["metrics"] = [_metric_body(chosen, await _plural(entity))]
    date_field = {"id": (goal.get("dateRange") or {}).get("field")}
    if payload.get("date_field") is not None:
        date_field = _pick(_date_fields(config), payload["date_field"], "date_field")
        if date_field.get("id") != (goal.get("dateRange") or {}).get("field"):
            body["dateRange"] = _date_range(date_field)
    if payload.get("frequency") is not None:
        frequency = _frequency(config, payload["frequency"])
        if frequency["type"] != (goal.get("frequency") or {}).get("type"):
            body["frequency"] = frequency
    if show is not None:
        body["showOthersProgress"] = show
    notes: List[str] = []
    targets, owners, filters = await asyncio.gather(
        _targets(payload["targets"], dimension) if payload.get("targets") is not None else asyncio.sleep(0),
        _owners(payload["owners"], me) if payload.get("owners") is not None else asyncio.sleep(0),
        _filters(entity, config, payload["filters"], date_field, me) if payload.get("filters") is not None
        else asyncio.sleep(0))
    if targets is not None:
        body["fieldValues"] = targets
        body["value"] = round(sum(target["value"] for target in targets), 4)
    if owners is not None:
        body["owners"] = owners
    if filters is not None:
        body["filters"], notes = filters
    elif any(kept.get("field") == date_field.get("id") for kept in body["filters"]):
        raise ValueError(f"date_field: the goal filters on {date_field.get('id')} already; give filters without it")
    if unchanged(body, sent):
        return _summary(goal)  # nothing changes: no call
    saved = await call("PUT", f"{_GOALS}/{goal.get('id')}", "Update goal", {"id": goal.get("id"), **body})
    answer = _summary(saved if isinstance(saved, dict) and saved.get("id") else goal)
    return {**answer, "notes": notes} if notes else answer


async def set_goal_active_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    only(payload, ("goal", "active"), "goal.set_active")
    active = flag(payload, "active")
    if active is None:
        raise ValueError("active is required: true turns the goal on, false turns it off")
    summary = _summary(await _find(payload.get("goal"), "goal"))
    if summary["active"] == active:
        return summary  # already so: no call
    await call("PUT", f"{_GOALS}/{summary['id']}/{'activate' if active else 'deactivate'}",
               f"Turn goal {'on' if active else 'off'}")
    summary["active"] = active
    return summary


# ---------------------------------------------------------------------------
# Hidden tools: their parameters are the goal.* input schemas
# ---------------------------------------------------------------------------

@mcp.tool(annotations=READ_HINTS)
async def list_goal_options(entity: str, fields: Optional[List[str]] = None) -> str:
    """The dimensions, metrics, date fields, frequencies and filters a goal of an entity takes.
    See the goal.options usage notes."""
    return json.dumps(await goal_options_logic({"entity": entity, "fields": fields}))


@mcp.tool(annotations=READ_HINTS)
async def search_goals(text: Optional[str] = None, entity: Optional[str] = None, active: Optional[bool] = None,
                       page: int = 0) -> str:
    """Find goals by name, entity, on or off. See the goal.search usage notes."""
    return json.dumps(await search_goals_logic({"text": text, "entity": entity, "active": active, "page": page}))


@mcp.tool(annotations=WRITE_HINTS)
async def create_goal(name: str, entity: str, dimension: str, metric: Dict[str, Any], frequency: str,
                      targets: List[Dict[str, Any]], description: Optional[str] = None,
                      date_field: Optional[str] = None, owners: Optional[List[str]] = None,
                      show_others_progress: Optional[bool] = None,
                      filters: Optional[List[Dict[str, Any]]] = None) -> str:
    """Create a goal. See the goal.create usage notes."""
    return json.dumps(await create_goal_logic(
        {"name": name, "description": description, "entity": entity, "dimension": dimension, "metric": metric,
         "date_field": date_field, "frequency": frequency, "targets": targets, "owners": owners,
         "show_others_progress": show_others_progress, "filters": filters}))


@mcp.tool(annotations={**WRITE_HINTS, "destructiveHint": True, "idempotentHint": True})
async def update_goal(goal: str, new_name: Optional[str] = None, description: Optional[str] = None,
                      dimension: Optional[str] = None, metric: Optional[Dict[str, Any]] = None,
                      date_field: Optional[str] = None, frequency: Optional[str] = None,
                      targets: Optional[List[Dict[str, Any]]] = None, owners: Optional[List[str]] = None,
                      show_others_progress: Optional[bool] = None,
                      filters: Optional[List[Dict[str, Any]]] = None) -> str:
    """Change a goal. See the goal.update usage notes."""
    return json.dumps(await update_goal_logic(
        {"goal": goal, "new_name": new_name, "description": description, "dimension": dimension, "metric": metric,
         "date_field": date_field, "frequency": frequency, "targets": targets, "owners": owners,
         "show_others_progress": show_others_progress, "filters": filters}))


@mcp.tool(annotations={**WRITE_HINTS, "destructiveHint": True, "idempotentHint": True})
async def set_goal_active(goal: str, active: bool) -> str:
    """Turn a goal on or off. See the goal.set_active usage notes."""
    return json.dumps(await set_goal_active_logic({"goal": goal, "active": active}))
