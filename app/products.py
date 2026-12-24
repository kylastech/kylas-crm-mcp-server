"""Create and change products and services (/v1/products).

Kylas's product form saves the whole product: a create POSTs it, an update
PUTs it, and the PUT replaces the product (a unit or custom value left out is
cleared). So an update reads the product, applies only what was asked and
sends the rest back as read. Turning a product on or off is part of that
save (isActive), as on the form; Kylas refuses turning off a product that a
lead capture form offers.

The fields are those of the caller's product form: sd-product's create (or,
for an update, edit) layout for the caller's profile, as Kylas's form shows
it (GET /v1/products/layouts/fields). name, price with its currency, and
active have inputs of their own, and so do the default form's other fields
(description, category, units, hsn_sac_code, country_of_origin). Any other
field on the form, standard or custom, goes in "fields" by its label or
internal name, so a field Kylas or the tenant adds needs no change here.
Each value is checked by its field's type, as sd-product checks it: text
within the field's lengths, a number, true or false, a date-time with its
UTC offset, options that are on (by label, internal name or id). The
currency goes by code (INR) or name; a price given no currency takes the
tenant's own.

Also checked before Kylas is called: name 3-255 characters, price 0 or more,
the fields the form requires (given, and not emptied), no field that is
turned off or not on the form, a currency that is on. Kylas allows two
products with one name; product.create answers ALREADY_EXISTS instead.

The *_logic functions take execute_request's payload and return a compact
dict; errors are raised as in app.fields.
"""
import asyncio
import json
import math
from datetime import datetime
from typing import Any, Callable, Collection, Dict, List, Optional, Tuple, Union

from app.client import KylasAPIError
from app.config_write import (WRITE_HINTS, AlreadyExistsError, call, choices, flag, norm, only, partial,
                               standard_picklists, text)
from app.fields import picklist_options
from app.server import mcp

_PRODUCTS = "/v1/products"
_TENANT = "/v1/tenants"
_SEARCH_PAGE = 30  # sd-product's largest page

_NAME = (3, 255)

# Inputs for the default form's other fields: input -> Kylas field name. Any other field goes in "fields".
_NAMED = {"description": "description", "category": "category", "units": "units", "hsn_sac_code": "hsnSacCode",
          "country_of_origin": "countryOfOrigin"}
# Fields with inputs of their own (name / new_name, price, active), so not taken in "fields".
_OWN = ("name", "price", "isActive")
_SETTINGS = ("price", "currency", "active", *_NAMED, "fields")
# The field types a value is taken for, and how each is checked.
_TEXT_TYPES = ("TEXT_FIELD", "PARAGRAPH_TEXT", "RICH_TEXT", "URL")
_DATE_TYPES = ("DATE_PICKER", "DATETIME_PICKER")
_FLAG_TYPES = ("CHECKBOX", "TOGGLE")
_TYPES = (*_TEXT_TYPES, *_DATE_TYPES, *_FLAG_TYPES, "NUMBER", "PICK_LIST", "MULTI_PICKLIST")


# --- checking values ---------------------------------------------------------------------

def _number(value: Any, key: str) -> Union[int, float]:
    try:
        number = None if isinstance(value, bool) else float(str(value).strip())
    except ValueError:
        number = None
    if number is None or not math.isfinite(number):
        raise ValueError(f"{key} must be a number; got {value!r}")
    return int(number) if number.is_integer() else number


def _is_datetime(value: Any) -> bool:
    """An ISO 8601 date-time with its UTC offset, as sd-product parses it (OffsetDateTime)."""
    try:
        return datetime.fromisoformat(str(value).strip().replace("Z", "+00:00")).tzinfo is not None
    except ValueError:
        return False


def _ref(value: Any) -> Any:
    return value.get("id") if isinstance(value, dict) else value


def _label(option: Dict[str, Any]) -> str:
    return str(option.get("displayName") or option.get("name"))


def _currency(option: Dict[str, Any]) -> str:
    return f"{option.get('name')} ({option.get('displayName')})"


def _empty(value: Any) -> bool:
    return value is None or value == "" or value == [] or value == {}


def _option(options: List[Dict[str, Any]], wanted: Any, key: str, kept: Collection[Any] = (),
            shown: Callable[[Dict[str, Any]], str] = _label) -> Dict[str, Any]:
    """{id, name} of the option named wanted (its label, internal name or id).
    A turned-off option is taken only when it is already the product's (kept).
    An error lists the options that are on, each as shown gives it."""
    found = next((option for option in options
                  if norm(wanted) in (norm(option.get("displayName")), norm(option.get("name")))
                  or str(option.get("id")) == str(wanted).strip()), None)
    if found is not None and (not found.get("disabled") or found.get("id") in kept):
        return {"id": found["id"], "name": _label(found)}
    on = [shown(option) for option in options if not option.get("disabled")]
    raise ValueError(f"{key}: {wanted!r} {'is turned off' if found else 'is not an option'}. {choices(wanted, on)}")


def _value(field: Dict[str, Any], value: Any, current: Any, key: str) -> Any:
    """value in the shape sd-product takes for the field's type (Product.validateCustomFieldProperty);
    None, or [] for a multi-picklist, when value empties the field."""
    kind = field.get("type")
    if _empty(value) or (isinstance(value, str) and not value.strip()):
        return [] if kind == "MULTI_PICKLIST" else None
    if kind in _TEXT_TYPES:
        if isinstance(value, (bool, dict, list)):
            raise ValueError(f"{key} takes text; got {value!r}")
        result = str(value).strip()
        low, high = field.get("min") or 0, field.get("max") or 0
        if (low > 0 and len(result) < low) or (high > 0 and len(result) > high):
            rule = f"{low} to {high}" if low > 0 and high > 0 else f"at least {low}" if low > 0 else f"at most {high}"
            raise ValueError(f"{key} must be {rule} characters; got {len(result)}")
        return result
    if kind == "NUMBER":
        return _number(value, key)
    if kind in _FLAG_TYPES:
        return flag({key: value}, key)
    if kind in _DATE_TYPES:
        if not _is_datetime(value):
            raise ValueError(f"{key} takes a date-time with its UTC offset, such as 2026-12-23T00:00:00Z "
                             f"(datetime.parse_to_utc gives one); got {value!r}")
        return str(value).strip()
    if kind == "PICK_LIST":
        return _option(picklist_options(field), value, key, kept=(_ref(current),))
    if not isinstance(value, (list, tuple)):  # MULTI_PICKLIST
        raise ValueError(f"{key} takes a list of option labels; got {value!r}")
    kept = {_ref(option) for option in current or []}
    picked: Dict[Any, Dict[str, Any]] = {}
    for wanted in value:
        option = _option(picklist_options(field), wanted, key, kept)
        picked.setdefault(option["id"], option)
    return list(picked.values())


# --- the caller's product form ---------------------------------------------------------------

def _settable(field: Dict[str, Any], key: str) -> Dict[str, Any]:
    """field, when a value can be given for it here."""
    if field.get("active") is False:
        raise ValueError(f"{key}: {_label(field)!r} is turned off; turn it on with field.set_active first")
    if field.get("internal"):
        raise ValueError(f"{key}: {_label(field)!r} is set by Kylas itself")
    if field.get("type") not in _TYPES:
        raise ValueError(f"{key}: {_label(field)!r} is a {field.get('type')} field, which these tools do not set")
    return field


def _field(fields: List[Dict[str, Any]], wanted: Any) -> Dict[str, Any]:
    """The field on the form named wanted in "fields" (its label first, then its internal name)."""
    found = next((f for f in fields if norm(f.get("displayName")) == norm(wanted)), None) \
        or next((f for f in fields if norm(f.get("name")) == norm(wanted)), None)
    if found is None:
        labels = ", ".join(_label(f) for f in fields if f.get("active") is not False and not f.get("internal")
                           and f.get("type") in _TYPES and f.get("name") not in _OWN)
        raise ValueError(f"fields: the caller's product form has no field {wanted!r}. Its fields: {labels or 'none'}")
    if found.get("name") in _OWN:
        raise ValueError(f"fields: give {_label(found)!r} as its own input (name, new_name, price, active)")
    return _settable(found, "fields")


def _held(product: Dict[str, Any], field: Dict[str, Any]) -> Any:
    """The product's value of field: standard fields on the product, custom ones in customFieldValues."""
    holder = product if field.get("standard") else product.get("customFieldValues") or {}
    return holder.get(field.get("name"))


async def _context(view: str) -> Dict[str, Any]:
    """The caller's product form (sd-product's layout for view, create or edit) and the currencies."""
    fields, picklists = await asyncio.gather(
        call("GET", f"{_PRODUCTS}/layouts/fields?view={view}", "Read the product form"), standard_picklists())
    return {"fields": [field for field in fields if isinstance(field, dict)] if isinstance(fields, list) else [],
            "currencies": [c for c in picklists.get("CURRENCY") or [] if isinstance(c, dict)]}


# --- reading Kylas -----------------------------------------------------------------------

async def _named(name: str) -> List[Dict[str, Any]]:
    """Products, on and off, named name (case and spacing ignored)."""
    found: List[Dict[str, Any]] = []
    rule = {"rules": [{"operator": "contains", "field": "name", "type": "string", "value": name}]}
    page = 0
    while True:
        data = await call("POST", f"{_PRODUCTS}/search?page={page}&size={_SEARCH_PAGE}", "Search products", rule)
        found += [product for product in (data or {}).get("content", [])
                  if isinstance(product, dict) and norm(product.get("name")) == norm(name)]
        page += 1
        if page >= int((data or {}).get("totalPages") or 0):
            return found


async def _read(product_id: Any) -> Dict[str, Any]:
    data = await call("GET", f"{_PRODUCTS}/{product_id}", "Read product")
    return data if isinstance(data, dict) else {}


async def _find(wanted: Any) -> Dict[str, Any]:
    """The product named wanted, or with id wanted, as Kylas returns it."""
    if isinstance(wanted, bool) or not norm(wanted):
        raise ValueError("product is required: the product's name or id")
    if isinstance(wanted, int) or str(wanted).strip().isdigit():
        return await _read(int(wanted))
    matches = await _named(" ".join(str(wanted).split()))
    if not matches:
        raise ValueError(f"No product named {wanted!r}. Find it with product.lookup (products that are on) "
                         "or give its id as product.")
    if len(matches) > 1:
        ids = ", ".join(str(product.get("id")) for product in matches)
        raise ValueError(f"{len(matches)} products are named {wanted!r} (ids {ids}): give the id as product.")
    return await _read(matches[0].get("id"))


def _active(product: Dict[str, Any]) -> bool:
    return bool(product.get("isActive", product.get("active")))


def _brief(product: Dict[str, Any]) -> Dict[str, Any]:
    return {"id": product.get("id"), "name": product.get("name"), "active": _active(product)}


def _summary(product: Dict[str, Any], context: Dict[str, Any]) -> Dict[str, Any]:
    """The product as the answer gives it: the form's fields with a value, by label."""
    codes = {currency.get("id"): currency.get("name") for currency in context["currencies"]}
    price = product.get("price") or {}

    def named(value: Any) -> Any:
        return value.get("name") if isinstance(value, dict) else value

    values = {}
    for field in context["fields"]:
        value = _held(product, field)
        if field.get("type") in _TYPES and not field.get("internal") and field.get("name") not in _OWN \
                and not _empty(value):
            values[_label(field)] = [named(item) for item in value] if isinstance(value, list) else named(value)
    result = {**_brief(product), "price": price.get("value"),
              "currency": codes.get(price.get("currencyId"), price.get("currencyId")), "fields": values}
    return {key: value for key, value in result.items() if not _empty(value)}


# --- applying the payload ------------------------------------------------------------------

def _price(payload: Dict[str, Any], body: Dict[str, Any], context: Dict[str, Any],
           tenant_currency: Optional[str]) -> None:
    price = dict(body.get("price") or {})
    if payload.get("price") is not None:
        price["value"] = _number(payload["price"], "price")
        if price["value"] < 0:
            raise ValueError(f"price must be 0 or more; got {payload['price']!r}")
    code = payload.get("currency") or (None if price.get("currencyId") else tenant_currency)
    if code is not None:
        price["currencyId"] = _option(context["currencies"], code, "currency", kept=(price.get("currencyId"),),
                                      shown=_currency)["id"]
    if not price.get("currencyId"):
        raise ValueError("currency is required: the tenant has no currency of its own; give a code such as INR")
    body["price"] = price


def _apply(payload: Dict[str, Any], body: Dict[str, Any], context: Dict[str, Any],
           tenant_currency: Optional[str] = None) -> List[Dict[str, Any]]:
    """Set the payload on body (Kylas's product shape), each field by its type: standard ones on
    the product, custom ones in customFieldValues. Returns the fields it emptied."""
    if payload.get("price") is not None or payload.get("currency") is not None:
        _price(payload, body, context, tenant_currency)
    fields = context["fields"]
    by_name = {field.get("name"): field for field in fields}
    given: Dict[str, Tuple[Dict[str, Any], Any, str]] = {}  # field name -> (field, value, input key)
    for key, name in _NAMED.items():
        if payload.get(key) is not None:
            if name not in by_name:
                raise ValueError(f"{key}: the caller's product form has no {name} field")
            given[name] = (_settable(by_name[name], key), payload[key], key)
    if payload.get("fields") is not None:
        if not isinstance(payload["fields"], dict):
            raise ValueError("fields must be an object: {field label: value}")
        for wanted, value in payload["fields"].items():
            field = _field(fields, wanted)
            if field["name"] in given:
                raise ValueError(f"fields: {_label(field)!r} is given twice")
            given[field["name"]] = (field, value, f"fields {_label(field)!r}")

    custom = dict(body.get("customFieldValues") or {})
    emptied = []
    for name, (field, value, key) in given.items():
        holder = body if field.get("standard") else custom
        result = _value(field, value, holder.get(name), key)
        if _empty(result):
            emptied.append(field)
            if holder is custom:
                custom.pop(name, None)
                continue
        holder[name] = result
    body["customFieldValues"] = custom
    return emptied


def _required(context: Dict[str, Any]) -> List[Dict[str, Any]]:
    """The fields the caller's product form requires."""
    return [field for field in context["fields"]
            if field.get("required") and field.get("active") is not False and not field.get("internal")]


def _canon(value: Any) -> Any:
    """value as a save compares it: an option or other reference by its id, numbers as floats,
    lists in any order, "" as None."""
    if isinstance(value, dict):
        return value.get("id") if "id" in value else {key: _canon(item) for key, item in value.items()}
    if isinstance(value, list):
        return sorted((_canon(item) for item in value), key=repr)
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return float(value)
    return None if value == "" else value


def _saved_as(product: Dict[str, Any]) -> Dict[str, Any]:
    return {key: _canon(value) for key, value in product.items()}


# --- product.create / product.update -------------------------------------------------------

async def create_product_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    only(payload, ("name", *_SETTINGS), "product.create")
    name = text(payload.get("name"), "name", _NAME)
    if payload.get("price") is None:
        raise ValueError("price is required (0 is allowed)")
    active = flag(payload, "active") is not False

    taken = await _named(name)
    if taken:
        raise AlreadyExistsError(
            f"A product named {taken[0].get('name')!r} already exists (id {taken[0].get('id')}). "
            "Use it, or change it with product.update.",
            _brief(taken[0]),
        )
    context, tenant = await asyncio.gather(
        _context("create"),
        call("GET", _TENANT, "Read tenant settings") if payload.get("currency") is None else asyncio.sleep(0))
    body: Dict[str, Any] = {"name": name, "price": {}, "isActive": active, "customFieldValues": {}}
    _apply(payload, body, context, tenant.get("currency") if isinstance(tenant, dict) else None)
    missing = [field for field in _required(context) if _empty(_held(body, field))]
    unsettable = [f"{_label(field)} ({field.get('type')})" for field in missing if field.get("type") not in _TYPES]
    if unsettable:
        raise ValueError(f"The caller's product form requires {', '.join(unsettable)}, which these tools cannot "
                         "set: add the product in Kylas")
    if missing:
        labels = [_label(field) for field in missing]
        raise ValueError(f"The caller's product form requires {', '.join(labels)}: ask the user for "
                         f"{'it' if len(labels) == 1 else 'them'}")

    created = await call("POST", _PRODUCTS, "Create product", body)
    product_id = created.get("id") if isinstance(created, dict) else None
    try:
        product = await _read(product_id)
    except KylasAPIError as error:
        raise partial(error, f"Product {name!r} was created (id {product_id})", "reading it back",
                      "Read it with product.lookup.") from error
    return _summary(product, context)


async def update_product_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    only(payload, ("product", "new_name", *_SETTINGS), "product.update")
    if all(payload.get(key) is None for key in ("new_name", *_SETTINGS)):
        raise ValueError(f"Nothing to change: give at least one of new_name, {', '.join(_SETTINGS)}")
    new_name = text(payload["new_name"], "new_name", _NAME) if payload.get("new_name") is not None else None
    active = flag(payload, "active")

    product, context = await asyncio.gather(_find(payload.get("product")), _context("edit"))
    if new_name and norm(new_name) != norm(product.get("name")):
        others = [p for p in await _named(new_name) if p.get("id") != product.get("id")]
        if others:
            raise ValueError(f"Another product is already named {new_name!r} (id {others[0].get('id')})")
    body = dict(product)
    if new_name:
        body["name"] = new_name
    if active is not None:
        body["isActive"] = active
    emptied = _apply(payload, body, context)
    required = {field.get("name") for field in _required(context)}
    cleared = [_label(field) for field in emptied if field.get("name") in required]
    if cleared:
        raise ValueError(f"The caller's product form requires {', '.join(cleared)}: it cannot be emptied")

    if _saved_as(body) == _saved_as(product):
        return _summary(product, context)  # nothing differs from what Kylas has: no write
    saved = await call("PUT", f"{_PRODUCTS}/{product.get('id')}", "Update product", body)
    return _summary(saved if isinstance(saved, dict) and saved.get("id") else body, context)


# ---------------------------------------------------------------------------
# Hidden tools: their parameters are the product.* input schemas
# ---------------------------------------------------------------------------

@mcp.tool(annotations=WRITE_HINTS)
async def create_product(
    name: str,
    price: float,
    currency: Optional[str] = None,
    description: Optional[str] = None,
    active: bool = True,
    category: Optional[str] = None,
    units: Optional[List[str]] = None,
    hsn_sac_code: Optional[str] = None,
    country_of_origin: Optional[str] = None,
    fields: Optional[Dict[str, Any]] = None,
) -> str:
    """Create a product or service. See the product.create usage notes."""
    return json.dumps(await create_product_logic({
        "name": name, "price": price, "currency": currency, "description": description, "active": active,
        "category": category, "units": units, "hsn_sac_code": hsn_sac_code, "country_of_origin": country_of_origin,
        "fields": fields,
    }))


@mcp.tool(annotations={**WRITE_HINTS, "destructiveHint": True, "idempotentHint": True})
async def update_product(
    product: str,
    new_name: Optional[str] = None,
    price: Optional[float] = None,
    currency: Optional[str] = None,
    description: Optional[str] = None,
    active: Optional[bool] = None,
    category: Optional[str] = None,
    units: Optional[List[str]] = None,
    hsn_sac_code: Optional[str] = None,
    country_of_origin: Optional[str] = None,
    fields: Optional[Dict[str, Any]] = None,
) -> str:
    """Change a product or service. See the product.update usage notes."""
    return json.dumps(await update_product_logic({
        "product": product, "new_name": new_name, "price": price, "currency": currency, "description": description,
        "active": active, "category": category, "units": units, "hsn_sac_code": hsn_sac_code,
        "country_of_origin": country_of_origin, "fields": fields,
    }))
