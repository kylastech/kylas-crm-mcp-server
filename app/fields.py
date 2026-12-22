"""Create fields, change them, and turn custom fields on or off, on leads,
contacts, tasks, deals, companies, products, meetings, call logs and
quotations.

Each entity's fields live in a different Kylas service, so the paths differ
per entity (_ENTITIES). What can be set follows Kylas's own field form: the
types per entity, which fields may be filterable or sortable, where min/max
length applies, the regex choices, and which picklists take new
options. An update reads the field and sends the whole field back: some
services reset what the body leaves out, and companies refuse an update that
drops an existing option. Options are only ever added.

The *_logic functions take execute_request's payload and return a compact
dict. A create whose label is taken raises AlreadyExistsError; a bad payload
raises ValueError (BAD_PAYLOAD); a Kylas refusal raises KylasAPIError.
The tools at the bottom are never advertised; build_payload copies their
inputSchema for the field.* registry ids.
"""
import json
from typing import Any, Dict, List, Literal, Optional, Tuple

from app.client import get_client, handle_api_response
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

_ENTITY_ALIASES = {
    "leads": "lead", "contacts": "contact", "tasks": "task", "deals": "deal",
    "companies": "company", "products": "product", "meetings": "meeting",
    "quotations": "quotation", "quote": "quotation", "quotes": "quotation",
    "call": "call_log", "calls": "call_log", "call log": "call_log",
    "call logs": "call_log", "call-logs": "call_log", "call_logs": "call_log",
}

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
    "LOOK_UP": "link to a company or contact",
}
_MULTI_AND_FILE_ENTITIES = ("lead", "contact", "deal", "company")
_PICKLIST_TYPES = ("PICK_LIST", "MULTI_PICKLIST")
_LOOKUP_TARGETS = ("COMPANY", "CONTACT")

# Which settings the form shows or locks.
_NOT_FILTERABLE_TYPES = ("PARAGRAPH_TEXT", "URL", "GPS_COORDINATES")
_SORTABLE_TYPES = ("PICK_LIST", "NUMBER", "DATE_PICKER", "TIME_PICKER", "DATETIME_PICKER",
                   "AUTO_INCREMENT", "TEXT_FIELD", "MONEY", "DISCOUNT")
_NO_SORTABLE_PICKLIST = ("task", "product", "meeting", "call_log", "quotation")
_NO_LENGTH_ENTITIES = ("meeting", "call_log", "quotation")
_MAX_LENGTHS = {"TEXT_FIELD": 255, "NUMBER": 15, "PARAGRAPH_TEXT": 2550}
_DEAL_LOCKED = {"price", "quantity", "discount", "units", "paymentName", "amount", "dueDate",
                "status", "statusChangedAt", "partPayments"}
_COMPANY_LOCKED = {"address", "timezone"}
_QUOTATION_NOT_FILTERABLE = {"quantity", "price", "discount", "tax", "units", "totalAmount", "description",
                             "additionalInformation", "associatedDeal", "associatedCompany",
                             "associatedContacts", "approvalStateChangedAt"}
_QUOTATION_NOT_SORTABLE = {"quantity", "price", "discount", "tax", "totalAmount", "billingAddress", "billingCity",
                           "billingState", "billingCountry", "billingPinCode", "shippingAddress", "shippingCity",
                           "shippingState", "shippingCountry", "shippingPinCode", "updatedAt",
                           "approvalStateChangedAt"}
_READ_ONLY_PICKLISTS = {"COUNTRY", "CURRENCY", "DATE_FORMAT", "LANG", "MONEY_FORMAT", "NUMBER_FORMAT",
                        "TIMEZONE", "reminder"}
# The form's regex choices: (pattern, fixed min length, fixed max length).
_REGEXES: Dict[str, Tuple[str, Optional[int], Optional[int]]] = {
    "PAN_CARD": ("^[A-Z]{5}[0-9]{4}[A-Z]{1}$", 10, 10),
    "EMAIL": (r"^[\w.%+-]+@[\w.-]+\.[A-Za-z]{2,}$", None, None),
    "DRIVER_LICENCE": ("^[A-Za-z]{2}[- ]?[0-9]{2}[- ]?[0-9]{4}[- ]?[0-9]{7}$", 15, 18),
    "VOTING_CARD": ("^[A-Z]{3}[0-9]{7}$", 10, 10),
    "PASSPORT": ("^[A-Z][0-9]{7}$", 8, 8),
}
_MAX_LABEL = 50
_MAX_OPTION = 255
_MAX_NEW_OPTIONS = 100
_MAX_DESCRIPTION = 2550


def _norm(text: Any) -> str:
    return " ".join(str(text or "").split()).casefold()


def _entity(value: Any) -> str:
    key = " ".join(str(value or "").strip().lower().split())
    key = _ENTITY_ALIASES.get(key, key)
    if key not in _ENTITIES:
        raise ValueError(f"entity must be one of {', '.join(_ENTITIES)}; got {value!r}")
    return key


def _allowed_types(entity: str) -> List[str]:
    types = ["TEXT_FIELD", "PARAGRAPH_TEXT", "NUMBER", "PICK_LIST", "CHECKBOX", "DATE_PICKER",
             "DATETIME_PICKER", "URL"]
    if entity in _MULTI_AND_FILE_ENTITIES:
        types += ["MULTI_PICKLIST", "FILE"]
    if entity == "lead":
        types.append("LOOK_UP")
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


def _flag(payload: Dict[str, Any], key: str) -> Optional[bool]:
    value = payload.get(key)
    if value is None or isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text in ("true", "false"):
        return text == "true"
    raise ValueError(f"{key} must be true or false; got {value!r}")


def _length(payload: Dict[str, Any], key: str) -> Optional[int]:
    value = payload.get(key)
    if value is None:
        return None
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    if isinstance(value, str) and value.strip().isdigit():
        value = int(value.strip())
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{key} must be a whole number, 0 or more; got {value!r}")
    return value


def _regex(value: Any) -> Tuple[str, Optional[str], Optional[int], Optional[int]]:
    """(choice name, pattern, fixed min, fixed max); NONE clears the regex."""
    key = "_".join(str(value).strip().upper().split())
    if key in ("NONE", "NO_REGEX", ""):
        return "NONE", None, None, None
    if key not in _REGEXES:
        raise ValueError(f"regex must be one of NONE, {', '.join(_REGEXES)}; got {value!r}")
    return (key, *_REGEXES[key])


def _regex_choice(pattern: Any) -> Optional[str]:
    return next((name for name, (regex, _, _) in _REGEXES.items() if regex == pattern), None)


def _new_options(values: Any, existing: List[str]) -> Tuple[List[str], List[str]]:
    """(labels to add, labels skipped because they are already there or repeated)."""
    if values is None:
        return [], []
    if not isinstance(values, list):
        raise ValueError("options must be a list of option labels")
    seen = {_norm(label) for label in existing}
    added: List[str] = []
    skipped: List[str] = []
    for value in values:
        text = " ".join(str(value or "").split())
        if not text:
            continue
        if len(text) > _MAX_OPTION:
            raise ValueError(f"option {text[:40]!r}... must be at most {_MAX_OPTION} characters")
        if not any(ch.isalnum() for ch in text):
            raise ValueError(f"option {text!r} needs at least one letter or digit")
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
    field_type, name, standard = field.get("type"), field.get("name"), bool(field.get("standard"))
    return (field_type in _NOT_FILTERABLE_TYPES
            or (entity == "company" and name in _COMPANY_LOCKED)
            or (entity == "deal" and name in _DEAL_LOCKED)
            or (entity in ("meeting", "call_log") and standard)
            or (entity == "task" and field_type == "ENTITY_LOOKUP")
            or (entity == "quotation" and name in _QUOTATION_NOT_FILTERABLE))


def _sortable_lock(entity: str, field: Dict[str, Any]) -> bool:
    field_type, name, standard = field.get("type"), field.get("name"), bool(field.get("standard"))
    return (field_type not in _SORTABLE_TYPES
            or (field_type == "PICK_LIST" and entity in _NO_SORTABLE_PICKLIST)
            or (entity == "company" and name in _COMPANY_LOCKED)
            or (entity == "deal" and name in _DEAL_LOCKED)
            or (entity in ("meeting", "call_log") and standard)
            or (entity == "quotation" and name in _QUOTATION_NOT_SORTABLE))


def _length_supported(entity: str, field: Dict[str, Any]) -> bool:
    return (not field.get("standard") and field.get("type") in _MAX_LENGTHS
            and entity not in _NO_LENGTH_ENTITIES)


def _regex_supported(entity: str, field: Dict[str, Any]) -> bool:
    return not field.get("standard") and field.get("type") == "TEXT_FIELD" and entity not in _NO_LENGTH_ENTITIES


def _options_lock(entity: str, field: Dict[str, Any]) -> Optional[str]:
    field_type, name, standard = field.get("type"), field.get("name"), bool(field.get("standard"))
    picklist = field.get("picklist") or {}
    if field_type not in _PICKLIST_TYPES:
        return f"add_options is only for picklist fields; this one is {field_type}"
    if ((entity == "lead" and name == "requirementCurrency")
            or (entity in ("deal", "quotation") and name == "units")
            or (entity == "deal" and name == "status")
            or (entity == "company" and standard and name not in ("numberOfEmployees", "businessType"))
            or (picklist.get("systemDefault") and picklist.get("name") in _READ_ONLY_PICKLISTS)
            or (entity == "meeting" and standard)
            or (entity == "call_log" and standard and name != "callDisposition")
            or (entity == "quotation" and standard and name != "status")):
        return "Kylas does not take new options on this picklist"
    return None


def _settings(entity: str, field: Dict[str, Any], payload: Dict[str, Any]) -> Dict[str, Any]:
    """The Kylas body keys for the settings in payload, checked against what
    the field form allows for this field. field is the current field, or the
    new one ({"type", "standard": False}) on a create."""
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

    regex_given = payload.get("regex") is not None
    min_length, max_length = _length(payload, "min_length"), _length(payload, "max_length")
    if regex_given and not _regex_supported(entity, field):
        raise ValueError("regex is only for custom TEXT_FIELD fields, and not on meetings, call logs or quotations")
    if (min_length is not None or max_length is not None) and not _length_supported(entity, field):
        raise ValueError("min_length and max_length are only for custom TEXT_FIELD, NUMBER and PARAGRAPH_TEXT "
                         "fields, and not on meetings, call logs or quotations")
    if regex_given:
        choice, pattern, fixed_min, fixed_max = _regex(payload["regex"])
        if entity == "company" and not field.get("id") and pattern:
            raise ValueError("Kylas saves a company field's regex only when the field is changed: create the "
                             "field without regex, then call field.update with regex")
        out["regex"] = pattern
    else:
        choice = _regex_choice(field.get("regex"))
        fixed_min, fixed_max = _REGEXES[choice][1:] if choice else (None, None)
    if fixed_min is not None:
        if min_length is not None or max_length is not None:
            raise ValueError(f"the {choice} regex fixes the length at {fixed_min} to {fixed_max}; "
                             "leave min_length and max_length out")
        if regex_given:
            out["min"], out["max"] = fixed_min, fixed_max
    if min_length is not None or max_length is not None:
        limit = _MAX_LENGTHS[field["type"]]
        for key, value in (("min_length", min_length), ("max_length", max_length)):
            if value is not None and value > limit:
                raise ValueError(f"{key} for a {field['type']} field must be at most {limit}; got {value}")
        if max_length == 0:
            raise ValueError("max_length must be more than 0")
        low = min_length if min_length is not None else field.get("min")
        high = max_length if max_length is not None else field.get("max")
        if low is not None and high is not None and low > high:
            raise ValueError(f"min_length ({low}) must not be more than max_length ({high})")
        if min_length is not None:
            out["min"] = min_length
        if max_length is not None:
            out["max"] = max_length
    for key in ("regex", "min", "max"):
        if key in out and field.get("id") and out[key] == field.get(key):
            del out[key]  # already so in Kylas

    for key, body_key in (("visible_on_deal", "visibleOnDeal"), ("visible_on_quotation", "visibleOnQuotation")):
        value = _flag(payload, key)
        if value is None or value == bool(field.get(body_key)):
            continue
        if entity != "product" or field.get("standard"):
            raise ValueError(f"{key} is only for custom product fields")
        out[body_key] = value
    return out


# --- reading Kylas -----------------------------------------------------------------------

def _options(field: Dict[str, Any]) -> List[Dict[str, Any]]:
    """A field's picklist values, whichever shape its service uses."""
    picklist = field.get("picklist") or {}
    values = field.get("pickLists") or picklist.get("values") or picklist.get("picklistValues") or []
    return [value for value in values if isinstance(value, dict)]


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

async def create_field_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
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
    if _regex_supported(entity, new_field):
        body["regex"] = None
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
    if field_type == "LOOK_UP":
        target = str(payload.get("lookup_entity") or "").strip().upper()
        if target not in _LOOKUP_TARGETS:
            raise ValueError(f"lookup_entity must be one of {', '.join(_LOOKUP_TARGETS)} for a LOOK_UP field")
        body["lookupForEntity"] = target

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


def _update_body(entity: str, field: Dict[str, Any], changes: Dict[str, Any], new_options: List[str]) -> Dict[str, Any]:
    """The whole field as Kylas's own edit form sends it, with the changes applied."""
    field_type = field.get("type")
    body: Dict[str, Any] = {
        "displayName": field.get("displayName"),
        "description": field.get("description"),
        "type": field_type,
        "standard": bool(field.get("standard")),
        "required": bool(field.get("required")),
        "sortable": bool(field.get("sortable")),
        "filterable": bool(field.get("filterable")),
        "pickLists": None,
        "maskConfiguration": field.get("maskConfiguration") or {"enabled": False, "profileIds": []},
    }
    if field_type in _PICKLIST_TYPES:
        # Every existing option goes back, turned-off ones included.
        body["pickLists"] = [
            {"id": value.get("id"), "name": value.get("name"), "displayName": value.get("displayName")}
            for value in _options(field)
        ] + [{"id": None, "name": None, "displayName": option} for option in new_options]
    if _length_supported(entity, field):
        body["min"] = field.get("min")
        body["max"] = field.get("max")
    if _regex_supported(entity, field):
        body["regex"] = field.get("regex")
    if entity in ("lead", "contact", "task"):
        body["important"] = bool(field.get("important"))
    if entity in ("lead", "contact"):
        body["colorConfiguration"] = field.get("colorConfiguration") or []
    if entity == "company":
        body["name"] = field.get("name")
    if entity == "product":
        body["visibleOnDeal"] = bool(field.get("visibleOnDeal"))
        body["visibleOnQuotation"] = bool(field.get("visibleOnQuotation"))
    if entity in ("company", "product") and field.get("isUnique") is not None:
        body["isUnique"] = field["isUnique"]
    body.update(changes)
    return body


_UPDATE_KEYS = ("new_label", "description", "filterable", "sortable", "min_length", "max_length",
                "regex", "visible_on_deal", "visible_on_quotation", "add_options")


async def update_field_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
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
    if not changes and not added:
        # Nothing differs from what Kylas has: same answer as a re-run, no write.
        result = {**_summary(entity, field), "added_options": []}
        return {**result, "skipped_options": skipped} if skipped else result

    body = _update_body(entity, field, changes, added)
    updated = await _call("PUT", paths["update"].format(id=listed["id"]), f"Update {entity} field", body)
    # Some update answers leave out name and standard: keep the field's own.
    result = _summary(entity, {**field, **(updated if isinstance(updated, dict) else {})})
    result["added_options"] = added
    if skipped:
        result["skipped_options"] = skipped
    return result


async def set_field_active_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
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
                     "DATE_PICKER", "DATETIME_PICKER", "URL", "FILE", "LOOK_UP"]
_Regex = Literal["NONE", "PAN_CARD", "EMAIL", "DRIVER_LICENCE", "VOTING_CARD", "PASSPORT"]


@mcp.tool(annotations=_WRITE)
async def create_field(
    entity: FieldEntity,
    label: str,
    field_type: _FieldType,
    options: Optional[List[str]] = None,
    description: Optional[str] = None,
    filterable: bool = False,
    sortable: bool = False,
    min_length: Optional[int] = None,
    max_length: Optional[int] = None,
    regex: Optional[_Regex] = None,
    lookup_entity: Optional[Literal["COMPANY", "CONTACT"]] = None,
    visible_on_deal: bool = False,
    visible_on_quotation: bool = False,
) -> str:
    """Create a custom field. See the field.create usage notes."""
    return json.dumps(await create_field_logic({
        "entity": entity, "label": label, "field_type": field_type, "options": options,
        "description": description, "filterable": filterable, "sortable": sortable, "min_length": min_length, "max_length": max_length, "regex": regex, "lookup_entity": lookup_entity,
        "visible_on_deal": visible_on_deal, "visible_on_quotation": visible_on_quotation,
    }))


@mcp.tool(annotations={**_WRITE, "destructiveHint": True, "idempotentHint": True})
async def update_field(
    entity: FieldEntity,
    field: str,
    new_label: Optional[str] = None,
    description: Optional[str] = None,
    filterable: Optional[bool] = None,
    sortable: Optional[bool] = None,
    min_length: Optional[int] = None,
    max_length: Optional[int] = None,
    regex: Optional[_Regex] = None,
    visible_on_deal: Optional[bool] = None,
    visible_on_quotation: Optional[bool] = None,
    add_options: Optional[List[str]] = None,
) -> str:
    """Change a field. See the field.update usage notes."""
    return json.dumps(await update_field_logic({
        "entity": entity, "field": field, "new_label": new_label, "description": description,
        "filterable": filterable, "sortable": sortable, "min_length": min_length,
        "max_length": max_length, "regex": regex, "visible_on_deal": visible_on_deal,
        "visible_on_quotation": visible_on_quotation, "add_options": add_options,
    }))


@mcp.tool(annotations={**_WRITE, "destructiveHint": True, "idempotentHint": True})
async def set_field_active(entity: FieldEntity, field: str, active: bool) -> str:
    """Turn a custom field on or off. See the field.set_active usage notes."""
    return json.dumps(await set_field_active_logic({"entity": entity, "field": field, "active": active}))
