"""Kylas forms: a form's fields, and values for them checked by each field's type.

product.* and user.* save a record as Kylas's form does. They read the
caller's form and take each value by its field's label or internal name,
checked as the form and its service check it: text within the field's
lengths, a number, true or false, a date-time with its UTC offset, options
that are on (by label, internal name or id). A field Kylas, or the tenant,
adds to a form so needs no change in the tool.

Each tool reads its form into one shape, a dict per field: Kylas's keys
(name, displayName, type, required, active, standard, pickLists, min, max)
and two of its own:
  fixed  True when the form does not take a value for the field (Kylas sets
         it, or it is read-only there)
  sends  how an option goes to Kylas: "ref" ({id, name}; the default), "id",
         or "code" (the option's name)
"""
import math
from dataclasses import dataclass
from datetime import datetime
from difflib import get_close_matches
from typing import Any, Callable, Collection, Dict, List, Mapping, Optional, Set, Tuple, Union

from app.config_write import flag, norm
from app.fields import picklist_options

_LISTED = 30  # options an error lists in full; a longer list gives the closest few

_TEXT_TYPES = ("TEXT_FIELD", "PARAGRAPH_TEXT", "RICH_TEXT", "URL")
_DATE_TYPES = ("DATE_PICKER", "DATETIME_PICKER")
_FLAG_TYPES = ("CHECKBOX", "TOGGLE")
_PICKLIST_TYPES = ("PICK_LIST", "MULTI_PICKLIST")
_TYPES = (*_TEXT_TYPES, *_DATE_TYPES, *_FLAG_TYPES, "NUMBER", *_PICKLIST_TYPES)  # the types a value is taken for


@dataclass(frozen=True)
class Form:
    """A tool's form. name: as messages call it ("product form"). own: the fields the tool sets
    from inputs of its own, field name -> input. named: inputs set by type like any field, input ->
    field name. turn_on: how a turned-off field is turned on, when the tools can do it."""
    name: str
    own: Mapping[str, str]
    named: Mapping[str, str]
    turn_on: str = ""

    def input_for(self, field: Dict[str, Any]) -> Optional[str]:
        name = field.get("name")
        return self.own.get(name) or next((key for key, named in self.named.items() if named == name), None)


def _label(item: Dict[str, Any]) -> str:
    return str(item.get("displayName") or item.get("name"))


def _empty(value: Any) -> bool:
    return value is None or value == "" or value == [] or value == {}


# --- checking values ---------------------------------------------------------------------

def _choices(wanted: Any, names: List[str]) -> str:
    """The options an error offers: every one, or for a long list the few closest to wanted."""
    if len(names) > _LISTED:
        close = get_close_matches(str(wanted), names, n=5, cutoff=0.5)
        return f"Closest: {', '.join(close)}" if close else f"{len(names)} options; none is close"
    return f"Options: {', '.join(names) or 'none'}"


def number(value: Any, key: str) -> Union[int, float]:
    try:
        result = None if isinstance(value, bool) else float(str(value).strip())
    except ValueError:
        result = None
    if result is None or not math.isfinite(result):
        raise ValueError(f"{key} must be a number; got {value!r}")
    return int(result) if result.is_integer() else result


def _is_datetime(value: Any) -> bool:
    """An ISO 8601 date-time with its UTC offset, as Kylas parses it (OffsetDateTime)."""
    try:
        return datetime.fromisoformat(str(value).strip().replace("Z", "+00:00")).tzinfo is not None
    except ValueError:
        return False


def option(options: List[Dict[str, Any]], wanted: Any, key: str, kept: Collection[Any] = (),
           shown: Callable[[Dict[str, Any]], str] = _label) -> Dict[str, Any]:
    """The option named wanted (its label, internal name or id). A turned-off option is taken only
    when the record already has it (kept: ids or names). An error lists the options that are on,
    each as shown gives it."""
    found = next((item for item in options
                  if norm(wanted) in (norm(item.get("displayName")), norm(item.get("name")))
                  or str(item.get("id")) == str(wanted).strip()), None)
    if found is not None and (not found.get("disabled") or found.get("id") in kept or found.get("name") in kept):
        return found
    on = [shown(item) for item in options if not item.get("disabled")]
    raise ValueError(f"{key}: {wanted!r} {'is turned off' if found else 'is not an option'}. {_choices(wanted, on)}")


def _kept(current: Any) -> Set[Any]:
    """The options a record has now (ids or names), which stay allowed after being turned off."""
    items = current if isinstance(current, list) else [current]
    return {item.get("id") if isinstance(item, dict) else item for item in items if item is not None}


def _sent(field: Dict[str, Any], found: Dict[str, Any]) -> Any:
    sends = field.get("sends", "ref")
    if sends == "code":
        return found.get("name")
    if sends == "id":
        return found.get("id")
    return {"id": found.get("id"), "name": _label(found)}


def value(field: Dict[str, Any], given: Any, current: Any, key: str) -> Any:
    """given in the shape Kylas takes for the field's type; None, or [] for a multi-picklist, when
    given empties the field. current is the record's value now."""
    kind = field.get("type")
    if _empty(given) or (isinstance(given, str) and not given.strip()):
        return [] if kind == "MULTI_PICKLIST" else None
    if kind in _TEXT_TYPES:
        if isinstance(given, (bool, dict, list)):
            raise ValueError(f"{key} takes text; got {given!r}")
        result = str(given).strip()
        low, high = field.get("min") or 0, field.get("max") or 0
        if (low > 0 and len(result) < low) or (high > 0 and len(result) > high):
            rule = f"{low} to {high}" if low > 0 and high > 0 else f"at least {low}" if low > 0 else f"at most {high}"
            raise ValueError(f"{key} must be {rule} characters; got {len(result)}")
        return result
    if kind == "NUMBER":
        return number(given, key)
    if kind in _FLAG_TYPES:
        return flag({key: given}, key)
    if kind in _DATE_TYPES:
        if not _is_datetime(given):
            raise ValueError(f"{key} takes a date-time with its UTC offset, such as 2026-12-23T00:00:00Z "
                             f"(datetime.parse_to_utc gives one); got {given!r}")
        return str(given).strip()
    options, kept = picklist_options(field), _kept(current)
    if kind == "PICK_LIST":
        return _sent(field, option(options, given, key, kept))
    if not isinstance(given, (list, tuple)):  # MULTI_PICKLIST
        raise ValueError(f"{key} takes a list of option labels; got {given!r}")
    picked: Dict[Any, Any] = {}
    for wanted in given:
        found = option(options, wanted, key, kept)
        picked.setdefault(found.get("id"), _sent(field, found))
    return list(picked.values())


# --- the form's fields -------------------------------------------------------------------

def _takes(field: Dict[str, Any], form: Form) -> bool:
    """Whether "fields" takes a value for field."""
    return (field.get("active") is not False and not field.get("fixed") and field.get("type") in _TYPES
            and field.get("name") not in form.own)


def _settable(field: Dict[str, Any], key: str, form: Form) -> Dict[str, Any]:
    """field, when a value can be given for it here."""
    if field.get("active") is False:
        raise ValueError(f"{key}: {_label(field)!r} is turned off" + (f"; {form.turn_on}" if form.turn_on else ""))
    if field.get("fixed"):
        raise ValueError(f"{key}: {_label(field)!r} is read-only on the caller's {form.name}")
    if field.get("type") not in _TYPES:
        raise ValueError(f"{key}: {_label(field)!r} is a {field.get('type')} field, which these tools do not set")
    return field


def _field(fields: List[Dict[str, Any]], wanted: Any, form: Form) -> Dict[str, Any]:
    """The field on the form named wanted in "fields" (its label first, then its internal name)."""
    found = next((f for f in fields if norm(f.get("displayName")) == norm(wanted)), None) \
        or next((f for f in fields if norm(f.get("name")) == norm(wanted)), None)
    if found is None:
        labels = ", ".join(_label(f) for f in fields if _takes(f, form))
        raise ValueError(f"fields: the caller's {form.name} has no field {wanted!r}. Its fields: {labels or 'none'}")
    if found.get("name") in form.own:
        raise ValueError(f"fields: give {_label(found)!r} as the {form.own[found['name']]} input")
    return _settable(found, "fields", form)


def _held(record: Dict[str, Any], field: Dict[str, Any]) -> Any:
    """The record's value of field: standard fields on the record, custom ones in customFieldValues."""
    holder = record if field.get("standard") else record.get("customFieldValues") or {}
    return holder.get(field.get("name"))


def take(payload: Dict[str, Any], body: Dict[str, Any], fields: List[Dict[str, Any]],
         form: Form) -> List[Dict[str, Any]]:
    """Set the payload's named inputs and "fields" on body (Kylas's record shape), each by its
    field's type: standard fields on the record, custom ones in customFieldValues. Returns the
    fields it emptied."""
    by_name = {field.get("name"): field for field in fields}
    given: Dict[str, Tuple[Dict[str, Any], Any, str]] = {}  # field name -> (field, value, input key)
    for key, name in form.named.items():
        if payload.get(key) is not None:
            if name not in by_name:
                raise ValueError(f"{key}: the caller's {form.name} has no {name} field")
            given[name] = (_settable(by_name[name], key, form), payload[key], key)
    if payload.get("fields") is not None:
        if not isinstance(payload["fields"], dict):
            raise ValueError("fields must be an object: {field label: value}")
        for wanted, raw in payload["fields"].items():
            field = _field(fields, wanted, form)
            if field["name"] in given:
                raise ValueError(f"fields: {_label(field)!r} is given twice")
            given[field["name"]] = (field, raw, f"fields {_label(field)!r}")

    custom = dict(body.get("customFieldValues") or {})
    emptied = []
    for name, (field, raw, key) in given.items():
        holder = body if field.get("standard") else custom
        result = value(field, raw, holder.get(name), key)
        if _empty(result):
            emptied.append(field)
            if holder is custom:
                custom.pop(name, None)
                continue
        holder[name] = result
    if custom or "customFieldValues" in body:
        body["customFieldValues"] = custom
    return emptied


def _required(fields: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    return [field for field in fields
            if field.get("required") and field.get("active") is not False and not field.get("fixed")]


def check_required(body: Dict[str, Any], fields: List[Dict[str, Any]], form: Form, instead: str) -> None:
    """Raise when body, a new record, leaves out a field the caller's form requires. instead: what
    to do about a required field these tools cannot set."""
    missing = [field for field in _required(fields) if _empty(_held(body, field))]
    unsettable = [f"{_label(field)} ({field.get('type')})" for field in missing
                  if field.get("type") not in _TYPES and field.get("name") not in form.own]
    if unsettable:
        raise ValueError(f"The caller's {form.name} requires {', '.join(unsettable)}, which these tools cannot "
                         f"set: {instead}")
    if missing:
        asked = [f"{_label(field)} ({form.input_for(field)})" if form.input_for(field) else _label(field)
                 for field in missing]
        raise ValueError(f"The caller's {form.name} requires {', '.join(asked)}: ask the user for "
                         f"{'it' if len(asked) == 1 else 'them'}")


def check_kept(emptied: List[Dict[str, Any]], fields: List[Dict[str, Any]], form: Form) -> None:
    """Raise when an update empties a field the caller's form requires."""
    required = {field.get("name") for field in _required(fields)}
    cleared = [_label(field) for field in emptied if field.get("name") in required]
    if cleared:
        raise ValueError(f"The caller's {form.name} requires {', '.join(cleared)}: it cannot be emptied")


def _shown(field: Dict[str, Any], held_value: Any) -> Any:
    if isinstance(held_value, list):
        return [_shown(field, item) for item in held_value]
    if isinstance(held_value, dict):
        return held_value.get("name", held_value.get("id"))
    if field.get("sends") == "id" and field.get("type") in _PICKLIST_TYPES:
        found = next((item for item in picklist_options(field) if item.get("id") == held_value), None)
        return _label(found) if found else held_value
    return held_value


def values(record: Dict[str, Any], fields: List[Dict[str, Any]], form: Form) -> Dict[str, Any]:
    """The record's values of its form's fields, by label, as an answer shows them: options by
    label (or code), the tool's own inputs and read-only fields left out."""
    shown = {}
    for field in fields:
        held_value = _held(record, field)
        if field.get("type") in _TYPES and not field.get("fixed") and field.get("name") not in form.own \
                and not _empty(held_value):
            shown[_label(field)] = _shown(field, held_value)
    return shown
