"""Create fields, change them, and turn custom fields on or off, on leads,
contacts, tasks, deals, companies, products, meetings, call logs and
quotations.

Each entity's fields live in a different Kylas service, so the paths differ
per entity (_ENTITIES). A field's label, description, picklist options,
filterable and sortable can be set, each checked against Kylas's own field
form: the types per entity, which fields may be filterable or sortable, and
which picklists take new options. An update reads the field and sends the
whole field back, everything else as it was: some services reset what the
body leaves out, and companies refuse an update that drops an existing
option. On a custom picklist, existing options can also be renamed, turned
on or off, or deleted; each goes through that option's own Kylas call
(_OPTION_PATHS), as Kylas's field page does: a rename there also renames
the option on the records that have it, and a delete is refused while a
record has it.

The *_logic functions take execute_request's payload and return a compact
dict. A create whose label is taken raises AlreadyExistsError; a bad payload
raises ValueError (BAD_PAYLOAD); a Kylas refusal raises KylasAPIError.
The tools at the bottom are never advertised; build_payload copies their
inputSchema for the field.* registry ids.
"""
import json
from typing import Any, Dict, List, Literal, Optional, Tuple
from urllib.parse import quote

from typing_extensions import TypedDict  # pydantic needs this one before Python 3.12

from app.client import KylasAPIError, get_client, handle_api_response
from app.server import mcp


class AlreadyExistsError(Exception):
    """A create found one with the same name; "existing" says which."""

    def __init__(self, message: str, existing: Dict[str, Any]):
        super().__init__(message)
        self.message = message
        self.existing = existing

    def to_dict(self) -> Dict[str, Any]:
        return {"code": "ALREADY_EXISTS", "message": self.message, "existing": self.existing}


# fields: list (GET) and create (POST); detail: GET; update: PUT;
# status: PUT with action "activate" or "deactivate".
_ENTITIES: Dict[str, Dict[str, str]] = {
    "lead": {
        "fields": "/v1/entities/lead/fields",
        "detail": "/v1/fields/{id}",
        "update": "/v1/entities/lead/fields/{id}",
        "status": "/v1/entities/{id}/{action}-lead-field",
    },
    "contact": {
        "fields": "/v1/entities/contact/fields",
        "detail": "/v1/fields/{id}",
        "update": "/v1/entities/contact/fields/{id}",
        "status": "/v1/entities/{id}/{action}-contact-field",
    },
    "task": {
        "fields": "/v1/entities/task/fields",
        "detail": "/v1/fields/{id}",
        "update": "/v1/entities/task/fields/{id}",
        "status": "/v1/entities/tasks/{id}/{action}",
    },
    "deal": {
        "fields": "/v1/deals/fields",
        "detail": "/v1/deals/fields/{id}",
        "update": "/v1/deals/fields/{id}",
        "status": "/v1/deals/{id}/{action}",
    },
    "company": {
        "fields": "/v1/companies/fields",
        "detail": "/v1/companies/fields/{id}",
        "update": "/v1/companies/fields/{id}",
        "status": "/v1/companies/{id}/{action}",
    },
    "product": {
        "fields": "/v1/products/fields",
        "detail": "/v1/products/fields/{id}",
        "update": "/v1/products/fields/{id}",
        "status": "/v1/products/fields/{id}/{action}",
    },
    "meeting": {
        "fields": "/v1/meetings/fields",
        "detail": "/v1/meetings/fields/{id}",
        "update": "/v1/meetings/fields/{id}",
        "status": "/v1/meetings/fields/{id}/{action}",
    },
    "call_log": {
        "fields": "/v1/call-logs/fields",
        "detail": "/v1/call-logs/fields/{id}",
        "update": "/v1/call-logs/fields/{id}",
        "status": "/v1/call-logs/fields/{id}/{action}",
    },
    "quotation": {
        "fields": "/v1/quotations/fields",
        "detail": "/v1/quotations/fields/{id}",
        "update": "/v1/quotations/fields/{id}",
        "status": "/v1/quotations/fields/{id}/{action}",
    },
}

# One existing option's calls, as Kylas's field page makes them: rename (PUT),
# status (PUT, action "enable" or "disable") and delete (DELETE). {v} is the
# option's id, {p} its picklist's id, {name} the field's name and {value} the
# option's name.
_OPTION_PATHS: Dict[str, Dict[str, str]] = {
    "lead": {
        "rename": "/v1/picklist-values/{v}",
        "status": "/v1/picklist-values/{v}/{action}?entityType=LEAD",
        "delete": "/v1/leads/picklists/{name}?id={v}&value={value}",
    },
    "contact": {
        "rename": "/v1/picklist-values/{v}",
        "status": "/v1/picklist-values/{v}/{action}?entityType=CONTACT",
        "delete": "/v1/contacts/picklists/{name}?id={v}&value={value}",
    },
    "task": {
        "rename": "/v1/picklist-values/{v}",
        "status": "/v1/picklist-values/{v}/{action}?entityType=TASK",
        "delete": "/v1/tasks/picklists/{name}?id={v}&value={value}",
    },
    "deal": {
        "rename": "/v1/deals/picklists/picklist-values/{v}",
        "status": "/v1/deals/picklists/picklist-values/{v}/{action}",
        "delete": "/v1/deals/picklists/{name}/picklist-values/{v}",
    },
    "company": {
        "rename": "/v1/companies/picklists/{name}/picklist-values/{v}",
        "status": "/v1/companies/picklists/{name}/picklist-values/{v}/{action}",
        "delete": "/v1/companies/picklists/{name}/picklist-values/{v}",
    },
    "product": {
        "rename": "/v1/products/picklists/picklist-values/{v}",
        "status": "/v1/products/picklists/{p}/picklist-values/{v}/{action}",
        "delete": "/v1/products/picklists/{p}/picklist-values/{v}",
    },
    "meeting": {
        "rename": "/v1/meetings/picklist/{p}/picklist-value/{v}",
        "status": "/v1/meetings/picklist/{p}/picklist-value/{v}/{action}",
        "delete": "/v1/meetings/picklist/{p}/picklist-value/{v}",
    },
    "call_log": {
        "rename": "/v1/call-logs/picklist/{p}/picklist-value/{v}",
        "status": "/v1/call-logs/picklist/{p}/picklist-value/{v}/{action}",
        "delete": "/v1/call-logs/picklist/{p}/picklist-value/{v}",
    },
    "quotation": {
        "rename": "/v1/quotations/picklist/{p}/picklist-value/{v}",
        "status": "/v1/quotations/picklist/{p}/picklist-value/{v}/{action}",
        "delete": "/v1/quotations/picklist/{p}/picklist-value/{v}",
    },
}
# deal and company take a new option label as "name"; the others as "displayName".
_RENAME_AS_NAME = ("deal", "company")

# The custom field types Kylas's field form offers, in plain words for asking.
_TYPES = {
    "TEXT_FIELD": "single-line text",
    "PARAGRAPH_TEXT": "multi-line text",
    "NUMBER": "number",
    "PICK_LIST": "one choice from a list",
    "MULTI_PICKLIST": "several choices from a list",
    "CHECKBOX": "yes/no checkbox",
    "DATE_PICKER": "date",
    "DATETIME_PICKER": "date and time",
    "URL": "web link",
    "FILE": "file upload",
}
_MULTI_AND_FILE_ENTITIES = ("lead", "contact", "deal", "company")
_PICKLIST_TYPES = ("PICK_LIST", "MULTI_PICKLIST")

# Where Kylas's field form (sd-ui FieldStepTwo) lets filterable and sortable be set.
_NOT_FILTERABLE_TYPES = ("PARAGRAPH_TEXT", "URL", "GPS_COORDINATES")
_SORTABLE_TYPES = ("PICK_LIST", "NUMBER", "DATE_PICKER", "TIME_PICKER", "DATETIME_PICKER",
                   "AUTO_INCREMENT", "TEXT_FIELD", "MONEY", "DISCOUNT")
_NO_SORTABLE_PICKLIST = ("task", "product", "meeting", "call_log", "quotation")

_MAX_LABEL = 50
_MAX_OPTION = 255
_MAX_NEW_OPTIONS = 100
_MAX_DESCRIPTION = 2550


def _norm(text: Any) -> str:
    return " ".join(str(text or "").split()).casefold()


def _entity(value: Any) -> str:
    key = str(value or "").strip().lower()
    if key not in _ENTITIES:
        raise ValueError(f"entity must be one of {', '.join(_ENTITIES)}; got {value!r}")
    return key


def _allowed_types(entity: str) -> List[str]:
    types = ["TEXT_FIELD", "PARAGRAPH_TEXT", "NUMBER", "PICK_LIST", "CHECKBOX", "DATE_PICKER",
             "DATETIME_PICKER", "URL"]
    if entity in _MULTI_AND_FILE_ENTITIES:
        types += ["MULTI_PICKLIST", "FILE"]
    return types


def _field_type(entity: str, value: Any) -> str:
    allowed = _allowed_types(entity)
    choices = "; ".join(f"{t} ({_TYPES[t]})" for t in allowed)
    if not str(value or "").strip():
        raise ValueError(f"field_type is missing. Ask the user which type of {entity} field they want, "
                         f"do not pick one: {choices}")
    field_type = str(value).strip().upper()
    if field_type not in allowed:
        raise ValueError(f"field_type for a {entity} field must be one of: {choices}; got {value!r}")
    return field_type


def _label(value: Any, key: str) -> str:
    text = " ".join(str(value or "").split())
    if not text:
        raise ValueError(f"{key} is required: the field name users see")
    if len(text) > _MAX_LABEL:
        raise ValueError(f"{key} must be at most {_MAX_LABEL} characters; got {len(text)}")
    if "'" in text or '"' in text:
        raise ValueError(f"{key} must not contain quotes; got {text!r}")
    return text


def _description(value: Any) -> Optional[str]:
    text = str(value).strip() if value is not None else ""
    if len(text) > _MAX_DESCRIPTION:
        raise ValueError(f"description must be at most {_MAX_DESCRIPTION} characters; got {len(text)}")
    return text or None


def _only(payload: Dict[str, Any], allowed: Tuple[str, ...], endpoint: str) -> None:
    """Refuse a setting this id does not take, rather than drop it unseen."""
    extra = sorted(key for key, value in payload.items() if key not in allowed and value is not None)
    if extra:
        raise ValueError(f"{endpoint} does not set {', '.join(extra)}; it takes only {', '.join(allowed)}")


def _flag(payload: Dict[str, Any], key: str) -> Optional[bool]:
    value = payload.get(key)
    if value is None or isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text in ("true", "false"):
        return text == "true"
    raise ValueError(f"{key} must be true or false; got {value!r}")


def _option_label(text: str) -> str:
    if len(text) > _MAX_OPTION:
        raise ValueError(f"option {text[:40]!r}... must be at most {_MAX_OPTION} characters")
    if not any(ch.isalnum() for ch in text):
        raise ValueError(f"option {text!r} needs at least one letter or digit")
    return text


def _labels(values: Any, key: str) -> List[str]:
    """Option labels as given, blanks dropped."""
    if values is None:
        return []
    if not isinstance(values, list):
        raise ValueError(f"{key} must be a list of option labels")
    return [text for text in (" ".join(str(value or "").split()) for value in values) if text]


def _new_options(values: Any, existing: List[str]) -> Tuple[List[str], List[str]]:
    """(labels to add, labels skipped because they are already there or repeated)."""
    seen = {_norm(label) for label in existing}
    added: List[str] = []
    skipped: List[str] = []
    for text in _labels(values, "options"):
        _option_label(text)
        key = _norm(text)
        if key in seen:
            skipped.append(text)
            continue
        seen.add(key)
        added.append(text)
    if len(added) > _MAX_NEW_OPTIONS:
        raise ValueError(f"at most {_MAX_NEW_OPTIONS} new options per call; got {len(added)}")
    return added, skipped


# --- what the field form lets a user set on a field ----------------------------------

def _filterable_lock(entity: str, field: Dict[str, Any]) -> bool:
    field_type, standard = field.get("type"), bool(field.get("standard"))
    return (field_type in _NOT_FILTERABLE_TYPES
            or (entity in ("meeting", "call_log") and standard)
            or (entity == "task" and field_type == "ENTITY_LOOKUP"))


def _sortable_lock(entity: str, field: Dict[str, Any]) -> bool:
    field_type, standard = field.get("type"), bool(field.get("standard"))
    return (field_type not in _SORTABLE_TYPES
            or (field_type == "PICK_LIST" and entity in _NO_SORTABLE_PICKLIST)
            or (entity in ("meeting", "call_log") and standard))


def _options_lock(entity: str, field: Dict[str, Any]) -> Optional[str]:
    field_type, name, standard = field.get("type"), field.get("name"), bool(field.get("standard"))
    if field_type not in _PICKLIST_TYPES:
        return f"add_options is only for picklist fields; this one is {field_type}"
    if ((entity == "lead" and name == "requirementCurrency")
            or (entity in ("deal", "quotation") and name == "units")
            or (entity == "deal" and name == "status")
            or (entity == "company" and standard and name not in ("numberOfEmployees", "businessType"))
            or (entity == "meeting" and standard)
            or (entity == "call_log" and standard and name != "callDisposition")
            or (entity == "quotation" and standard and name != "status")):
        return "Kylas does not take new options on this picklist"
    return None


def _settings(entity: str, field: Dict[str, Any], payload: Dict[str, Any]) -> Dict[str, Any]:
    """filterable/sortable from payload that differ from the field's own,
    checked against what the field form allows for it. field is the current
    field, or the new one ({"type", "standard": False}) on a create."""
    label = field.get("displayName") or field.get("name") or "this field"
    what = f"{label!r} ({field.get('type')}) on {entity}"
    out: Dict[str, Any] = {}

    for key, locked in (("filterable", _filterable_lock), ("sortable", _sortable_lock)):
        value = _flag(payload, key)
        if value is None or value == bool(field.get(key)):
            continue
        if locked(entity, field):
            raise ValueError(f"{key} cannot be {'set' if value else 'turned off'} for {what}")
        out[key] = value
    return out


# --- reading Kylas -----------------------------------------------------------------------

# Where each service puts a field's options. A field read has them under
# "picklist": "values" for lead, contact, task, deal and product;
# "picklistValues" for company, meeting, call_log and quotation. Field lists,
# create answers and some update answers use a flat "pickLists" instead. Each
# option is {id, name, displayName, disabled, ...}.
def _options(field: Dict[str, Any]) -> List[Dict[str, Any]]:
    """A field's options, turned-off ones included. Its "picklist" comes first:
    the field read's own options, even where a list entry merged into it also
    has a flat "pickLists" (products)."""
    picklist = field.get("picklist") or {}
    for values in (picklist.get("values"), picklist.get("picklistValues"), field.get("pickLists")):
        if values is not None:
            return [value for value in values if isinstance(value, dict)]
    return []


def _summary(entity: str, field: Dict[str, Any]) -> Dict[str, Any]:
    result = {
        "entity": entity,
        "id": field.get("id"),
        "name": field.get("name"),
        "label": field.get("displayName"),
        "type": field.get("type"),
        "standard": bool(field.get("standard")),
        "required": bool(field.get("required")),
        "filterable": bool(field.get("filterable")),
        "sortable": bool(field.get("sortable")),
        "active": field.get("active", True),
    }
    if field.get("type") in _PICKLIST_TYPES:
        result["options"] = [v.get("displayName") for v in _options(field) if not v.get("disabled")]
    return {key: value for key, value in result.items() if value is not None}


async def _call(method: str, path: str, operation: str, body: Optional[Dict[str, Any]] = None) -> Any:
    async with get_client() as client:
        send = getattr(client, method.lower())
        response = await (send(path) if body is None else send(path, json=body))
        if response.is_success and not response.content.strip():
            return {}  # activate/deactivate answer with an empty body
        return await handle_api_response(response, operation)


async def _list_fields(entity: str) -> List[Dict[str, Any]]:
    """Every field of the entity, standard and custom, on and off."""
    data = await _call("GET", _ENTITIES[entity]["fields"], f"List {entity} fields")
    if isinstance(data, dict):
        data = data.get("content", data.get("data", []))
    return [field for field in data or [] if isinstance(field, dict)]


async def entity_fields(entity: Any) -> Tuple[str, List[Dict[str, Any]]]:
    """The entity as named here (lead, call_log, ...) and every field it has,
    on and off. setup.fields reads through this, so it covers the same entities."""
    key = _entity(entity)
    return key, await _list_fields(key)


def _matching(fields: List[Dict[str, Any]], wanted: Any) -> List[Dict[str, Any]]:
    key = _norm(wanted)
    return [f for f in fields if key in (_norm(f.get("displayName")), _norm(f.get("name")))]


def _pick_field(entity: str, fields: List[Dict[str, Any]], wanted: Any) -> Dict[str, Any]:
    if not _norm(wanted):
        raise ValueError("field is required: the field's label or name")
    matches = _matching(fields, wanted)
    if len(matches) == 1:
        return matches[0]
    if not matches:
        labels = sorted({str(f.get("displayName") or f.get("name")) for f in fields})
        raise ValueError(f"No {entity} field labelled or named {wanted!r}. Fields: {', '.join(labels)}")
    found = ", ".join(f"{f.get('displayName')} (name {f.get('name')})" for f in matches)
    raise ValueError(f"{wanted!r} matches several {entity} fields: {found}. Pass the field's name instead.")


def _existing(entity: str, field: Dict[str, Any]) -> Dict[str, Any]:
    summary = _summary(entity, field)
    return {key: summary[key] for key in ("id", "name", "label", "type", "standard", "active") if key in summary}


# --- field.create / field.update / field.set_active ------------------------------------

_CREATE_KEYS = ("entity", "label", "field_type", "options", "description", "filterable", "sortable")


async def create_field_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    _only(payload, _CREATE_KEYS, "field.create")
    entity = _entity(payload.get("entity"))
    label = _label(payload.get("label"), "label")
    field_type = _field_type(entity, payload.get("field_type"))
    new_field = {"type": field_type, "standard": False, "displayName": label}
    body: Dict[str, Any] = {
        "displayName": label,
        "description": _description(payload.get("description")),
        "type": field_type,
        "required": False,
        "sortable": False,
        "filterable": False,
        "standard": False,
        "pickLists": None,
    }
    if entity in ("lead", "contact"):
        body["important"] = False
    if entity == "product":
        body.update({"visibleOnDeal": False, "visibleOnQuotation": False})
    body.update(_settings(entity, new_field, payload))

    skipped: List[str] = []
    if field_type in _PICKLIST_TYPES:
        added, skipped = _new_options(payload.get("options"), [])
        if not added:
            raise ValueError(f"options is required for a {field_type} field: a list of option labels")
        body["pickLists"] = [{"id": None, "name": None, "displayName": option} for option in added]
    elif payload.get("options"):
        raise ValueError("options are only for PICK_LIST and MULTI_PICKLIST fields")

    fields = await _list_fields(entity)
    taken = _matching(fields, label)
    if taken:
        raise AlreadyExistsError(
            f"A {entity} field labelled or named {label!r} already exists (id {taken[0].get('id')}). "
            "Use it, or change it with field.update.",
            _existing(entity, taken[0]),
        )
    created = await _call("POST", _ENTITIES[entity]["fields"], f"Create {entity} field", body)
    result = _summary(entity, created if isinstance(created, dict) else {})
    if skipped:
        result["skipped_options"] = skipped
    return result


# Not sent back for a standard field: sd-deal and sd-product refuse an update
# that sends min/max on one, and standard deal fields such as "name" carry them.
# If Kylas ever lets a standard field's length change, drop this.
_NOT_SENT_FOR_STANDARD = ("min", "max")


def _update_body(field: Dict[str, Any], changes: Dict[str, Any], new_options: List[str]) -> Dict[str, Any]:
    """The field as read, with only the changes applied. Every key Kylas
    returned goes back as it is (keys an update does not take are ignored by
    Kylas), so a key added to Kylas later is kept too. Kylas's update replaces
    the whole field, so anything left out would be reset."""
    body = dict(field)
    if field.get("standard"):
        for key in _NOT_SENT_FOR_STANDARD:
            body.pop(key, None)
    # Every existing option goes back with its id, turned-off ones included.
    body["pickLists"] = [
        {"id": value.get("id"), "name": value.get("name"), "displayName": value.get("displayName")}
        for value in _options(field)
    ] + [{"id": None, "name": None, "displayName": option} for option in new_options] \
        if field.get("type") in _PICKLIST_TYPES else None
    # Kylas's edit form sends these as empty rather than null.
    if not body.get("maskConfiguration"):
        body["maskConfiguration"] = {"enabled": False, "profileIds": []}
    if "colorConfiguration" in body and body["colorConfiguration"] is None:
        body["colorConfiguration"] = []
    body.update(changes)
    return body


# --- existing options: rename, turn on or off, delete (custom picklists only) ------------

_OPTION_KEYS = ("rename_options", "enable_options", "disable_options", "delete_options")
_RENAME_SHAPE = 'rename_options must be a list of {"from": "<current label>", "to": "<new label>"}'

# A step: (action, the option as read, its new label for a rename).
_Step = Tuple[str, Dict[str, Any], Optional[str]]


def _renames(values: Any) -> List[Tuple[str, str]]:
    if values is None:
        return []
    if not isinstance(values, list):
        raise ValueError(_RENAME_SHAPE)
    pairs = []
    for item in values:
        if not isinstance(item, dict) or not _norm(item.get("from")) or not _norm(item.get("to")):
            raise ValueError(f"{_RENAME_SHAPE}; got {item!r}")
        pairs.append((" ".join(str(item["from"]).split()), _option_label(" ".join(str(item["to"]).split()))))
    return pairs


def _option_steps(entity: str, field: Dict[str, Any], payload: Dict[str, Any],
                  added: List[str]) -> Tuple[List[_Step], List[str]]:
    """The option calls payload asks for, checked against the field's options
    before anything is sent, in the order they run: renames, then options
    turned on, turned off, deleted. Also returns the labels that need no
    change (already on, already off, already renamed)."""
    renames = _renames(payload.get("rename_options"))
    asked = {key: _labels(payload.get(key), key) for key in ("enable_options", "disable_options", "delete_options")}
    if not renames and not any(asked.values()):
        return [], []
    label = field.get("displayName") or field.get("name")
    if field.get("standard"):
        raise ValueError(f"{label!r} is a standard field; options can be renamed, turned on or off, "
                         "or deleted only on custom fields")
    if field.get("type") not in _PICKLIST_TYPES:
        raise ValueError(f"rename_options, enable_options, disable_options and delete_options are only for "
                         f"picklist fields; {label!r} is {field.get('type')}")
    needs_picklist_id = any("{p}" in path for path in _OPTION_PATHS[entity].values())
    if needs_picklist_id and not (field.get("picklist") or {}).get("id"):
        raise ValueError(f"Kylas did not return the picklist of {label!r}; read it with setup.fields and retry")

    options = _options(field)
    by_label = {_norm(option.get("displayName")): option for option in options}

    def find(text: str, key: str) -> Dict[str, Any]:
        option = by_label.get(_norm(text))
        if option is None:
            listed = ", ".join(f"{o.get('displayName')}{' (off)' if o.get('disabled') else ''}" for o in options)
            raise ValueError(f"{key}: {label!r} has no option {text!r}. Its options: {listed}")
        return option

    # Each option is named once across add_options and these, so no two
    # changes fight over it (rename X while deleting X, add a label a rename takes).
    named: Dict[str, str] = {}

    def claim(text: str, key: str) -> None:
        if _norm(text) in named:
            raise ValueError(f"{text!r} is in both {named[_norm(text)]} and {key}; name each option once")
        named[_norm(text)] = key

    for text in _labels(payload.get("add_options"), "add_options"):
        claim(text, "add_options")

    steps: List[_Step] = []
    skipped: List[str] = []
    for old, new in renames:
        claim(old, "rename_options")
        if _norm(new) != _norm(old):
            claim(new, "rename_options")
        if _norm(old) not in by_label and _norm(new) in by_label:
            skipped.append(old)  # renamed already, e.g. a re-run
            continue
        option = find(old, "rename_options")
        if new == option.get("displayName"):
            skipped.append(old)
            continue
        other = by_label.get(_norm(new))
        if other is not None and other is not option:
            raise ValueError(f"rename_options: {label!r} already has an option {new!r}")
        steps.append(("rename", option, new))
    for action, key, wants_off in (("enable", "enable_options", False), ("disable", "disable_options", True)):
        for text in asked[key]:
            claim(text, key)
            option = find(text, key)
            if bool(option.get("disabled")) == wants_off:
                skipped.append(text)
            else:
                steps.append((action, option, None))
    for text in asked["delete_options"]:
        claim(text, "delete_options")
        steps.append(("delete", find(text, "delete_options"), None))

    # Kylas's field page keeps at least one option on.
    off = {id(option) for action, option, _ in steps if action in ("disable", "delete")}
    on = {id(option) for action, option, _ in steps if action == "enable"}
    still_on = [o for o in options if (not o.get("disabled") or id(o) in on) and id(o) not in off]
    if not still_on and not added:
        raise ValueError(f"At least one option of {label!r} must stay on")
    return steps, skipped


_STEP_WORDS = {"rename": "renamed", "enable": "turned on", "disable": "turned off", "delete": "deleted"}


def _step_text(step: _Step) -> str:
    action, option, new = step
    old = option.get("displayName")
    return f"{old!r} to {new!r}" if action == "rename" else repr(old)


async def _run_option_steps(entity: str, field: Dict[str, Any], steps: List[_Step], saved: bool) -> None:
    """Make each option call in turn. If one fails, the error says which
    calls went through before it and which were not made."""
    paths = _OPTION_PATHS[entity]
    picklist_id = (field.get("picklist") or {}).get("id")
    for index, step in enumerate(steps):
        action, option, new = step
        where = {"v": option.get("id"), "p": picklist_id, "name": quote(str(field.get("name") or ""), safe=""),
                 "value": quote(str(option.get("name") or ""), safe="")}
        try:
            if action == "rename":
                body = ({"id": option.get("id"), "name": new} if entity in _RENAME_AS_NAME else
                        {"id": option.get("id"), "name": option.get("name"), "displayName": new,
                         "disabled": bool(option.get("disabled"))})
                await _call("PUT", paths["rename"].format(**where), f"Rename {entity} option", body)
            elif action == "delete":
                await _call("DELETE", paths["delete"].format(**where), f"Delete {entity} option")
            else:
                await _call("PUT", paths["status"].format(**where, action=action),
                            f"{action.capitalize()} {entity} option")
        except KylasAPIError as error:
            done = (["the field's other changes were saved"] if saved else []) + [
                f"{_STEP_WORDS[s[0]]} {_step_text(s)}" for s in steps[:index]]
            not_made = [f"{s[0]} {_step_text(s)}" for s in steps[index + 1:]]
            message = f"Could not {action} option {_step_text(step)}: {error.message}."
            if done:
                message += f" Already done: {'; '.join(done)}."
            if not_made:
                message += f" Not tried: {'; '.join(not_made)}."
            raise KylasAPIError(message, error.status_code, error.response_body) from error


def _after_steps(options: List[Dict[str, Any]], steps: List[_Step]) -> List[Dict[str, Any]]:
    """The options as they are once the steps went through (matched by id)."""
    change = {option.get("id"): (action, new) for action, option, new in steps}
    after = []
    for option in options:
        action, new = change.get(option.get("id"), (None, None))
        if action == "delete":
            continue
        option = dict(option)
        if action == "rename":
            option["displayName"] = new
        elif action in ("enable", "disable"):
            option["disabled"] = action == "disable"
        after.append(option)
    return after


_UPDATE_KEYS = ("new_label", "description", "filterable", "sortable", "add_options", *_OPTION_KEYS)


async def update_field_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    _only(payload, ("entity", "field", *_UPDATE_KEYS), "field.update")
    entity = _entity(payload.get("entity"))
    if all(payload.get(key) is None for key in _UPDATE_KEYS):
        raise ValueError(f"Nothing to change: give at least one of {', '.join(_UPDATE_KEYS)}")
    new_label = _label(payload["new_label"], "new_label") if payload.get("new_label") is not None else None
    description = _description(payload["description"]) if payload.get("description") is not None else None

    paths = _ENTITIES[entity]
    fields = await _list_fields(entity)
    listed = _pick_field(entity, fields, payload.get("field"))
    label = listed.get("displayName") or listed.get("name")
    if not listed.get("active", True):
        raise ValueError(f"{label!r} is turned off; turn it on with field.set_active before changing it")
    if new_label and any(f.get("id") != listed.get("id") for f in _matching(fields, new_label)):
        raise ValueError(f"Another {entity} field is already labelled or named {new_label!r}")

    detail = await _call("GET", paths["detail"].format(id=listed["id"]), f"Read {entity} field")
    # Some detail answers leave out keys the list has (name, standard).
    field = {**listed, **(detail.get("field", detail) if isinstance(detail, dict) else {})}
    changes = _settings(entity, field, payload)
    if new_label is not None:
        changes["displayName"] = new_label
    if description is not None:
        changes["description"] = description

    added: List[str] = []
    skipped: List[str] = []
    if payload.get("add_options"):
        reason = _options_lock(entity, field)
        if reason:
            raise ValueError(f"{reason} ({label!r})")
        added, skipped = _new_options(payload["add_options"], [v.get("displayName") for v in _options(field)])
    # Checked in full before the field is saved, so a bad option label sends nothing.
    steps, unchanged = _option_steps(entity, field, payload, added)
    skipped += unchanged

    # Nothing that differs from what Kylas has sends nothing: a re-run gets the same answer.
    now = field
    if changes or added:
        body = _update_body(field, changes, added)
        updated = await _call("PUT", paths["update"].format(id=listed["id"]), f"Update {entity} field", body)
        # Some update answers leave out name and standard: keep the field's own.
        # Their options, in whichever shape, replace the ones read before the update.
        answer = updated if isinstance(updated, dict) else {}
        before = {key: value for key, value in field.items()
                  if not ({"picklist", "pickLists"} & answer.keys() and key in ("picklist", "pickLists"))}
        now = {**before, **answer}
    # After the field is saved: the save sends every option back as read, so
    # it would undo a rename or delete made before it.
    await _run_option_steps(entity, field, steps, saved=bool(changes or added))
    if steps:
        now = {**now, "picklist": None, "pickLists": _after_steps(_options(now), steps)}

    result = _summary(entity, now)
    result["added_options"] = added
    for action, key in (("rename", "renamed_options"), ("enable", "enabled_options"),
                        ("disable", "disabled_options"), ("delete", "deleted_options")):
        done = [{"from": o.get("displayName"), "to": n} if a == "rename" else o.get("displayName")
                for a, o, n in steps if a == action]
        if done:
            result[key] = done
    if skipped:
        result["skipped_options"] = skipped
    return result


async def set_field_active_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    _only(payload, ("entity", "field", "active"), "field.set_active")
    entity = _entity(payload.get("entity"))
    active = _flag(payload, "active")
    if active is None:
        raise ValueError("active is required: true turns the field on, false turns it off")
    field = _pick_field(entity, await _list_fields(entity), payload.get("field"))
    label = field.get("displayName") or field.get("name")
    if field.get("standard"):
        raise ValueError(f"{label!r} is a standard field; only custom fields can be turned on or off")
    result = _summary(entity, field)
    if bool(field.get("active", True)) == active:
        return {**result, "changed": False}
    action = "activate" if active else "deactivate"
    await _call("PUT", _ENTITIES[entity]["status"].format(id=field["id"], action=action),
                f"{action.capitalize()} {entity} field")
    result["active"] = active
    if not active:
        # Kylas clears these when it turns a field off.
        result.update({"required": False, "filterable": False, "sortable": False})
    return {**result, "changed": True}


# ---------------------------------------------------------------------------
# Hidden tools: their parameters are the field.* input schemas
# ---------------------------------------------------------------------------

_WRITE = {"readOnlyHint": False, "destructiveHint": False, "idempotentHint": False, "openWorldHint": True}
FieldEntity = Literal["lead", "contact", "task", "deal", "company", "product", "meeting", "call_log", "quotation"]
_FieldType = Literal["TEXT_FIELD", "PARAGRAPH_TEXT", "NUMBER", "PICK_LIST", "MULTI_PICKLIST", "CHECKBOX",
                     "DATE_PICKER", "DATETIME_PICKER", "URL", "FILE"]
# "from" is a Python keyword, hence the functional form.
OptionRename = TypedDict("OptionRename", {"from": str, "to": str})


@mcp.tool(annotations=_WRITE)
async def create_field(
    entity: FieldEntity,
    label: str,
    field_type: _FieldType,
    options: Optional[List[str]] = None,
    description: Optional[str] = None,
    filterable: bool = False,
    sortable: bool = False,
) -> str:
    """Create a custom field. See the field.create usage notes."""
    return json.dumps(await create_field_logic({
        "entity": entity, "label": label, "field_type": field_type, "options": options,
        "description": description, "filterable": filterable, "sortable": sortable,
    }))


@mcp.tool(annotations={**_WRITE, "destructiveHint": True, "idempotentHint": True})
async def update_field(
    entity: FieldEntity,
    field: str,
    new_label: Optional[str] = None,
    description: Optional[str] = None,
    filterable: Optional[bool] = None,
    sortable: Optional[bool] = None,
    add_options: Optional[List[str]] = None,
    rename_options: Optional[List[OptionRename]] = None,
    enable_options: Optional[List[str]] = None,
    disable_options: Optional[List[str]] = None,
    delete_options: Optional[List[str]] = None,
) -> str:
    """Change a field. See the field.update usage notes."""
    return json.dumps(await update_field_logic({
        "entity": entity, "field": field, "new_label": new_label, "description": description,
        "filterable": filterable, "sortable": sortable, "add_options": add_options,
        "rename_options": rename_options, "enable_options": enable_options,
        "disable_options": disable_options, "delete_options": delete_options,
    }))


@mcp.tool(annotations={**_WRITE, "destructiveHint": True, "idempotentHint": True})
async def set_field_active(entity: FieldEntity, field: str, active: bool) -> str:
    """Turn a custom field on or off. See the field.set_active usage notes."""
    return json.dumps(await set_field_active_logic({"entity": entity, "field": field, "active": active}))
