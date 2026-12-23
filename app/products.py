"""Create and change products and services (/v1/products).

Kylas's product form saves the whole product: a create POSTs it, an update
PUTs it, and the PUT replaces the product (a unit or custom value left out is
cleared). So an update reads the product, applies only what was asked and
sends the rest back as read. Turning a product on or off is part of that
save (isActive), as on the form; Kylas refuses turning off a product that a
lead capture form offers.

The caller names things and the server finds their ids: the currency by code
(INR) or name, the country of origin by name, the category, units and custom
picklist options by label, custom fields by label or internal name. A price
given no currency takes the tenant's own.

Checked before Kylas is called, as the product form and sd-product do: name
3-255 characters, description 3-2550, HSN/SAC code 1-255, price 0 or more,
the fields the tenant's form requires, each custom value fitting its field
(type, length, an option that is on), no value for a turned-off field, a
currency that is on. Kylas allows two products with one name; product.create
answers ALREADY_EXISTS instead.

The *_logic functions take execute_request's payload and return a compact
dict; errors are raised as in app.fields.
"""
import asyncio
import json
import math
from datetime import datetime
from difflib import get_close_matches
from typing import Any, Callable, Collection, Dict, List, Optional, Union

from app.client import KylasAPIError
from app.config_write import WRITE_HINTS, AlreadyExistsError, call, clearable, flag, norm, only, partial, text
from app.fields import entity_fields, picklist_options
from app.server import mcp

_PRODUCTS = "/v1/products"
_STANDARD_PICKLISTS = "/v1/picklists/standard"  # sd-config: CURRENCY, COUNTRY, ...
_TENANT = "/v1/tenants"
_SEARCH_PAGE = 30  # sd-product's largest page

_NAME = (3, 255)
_DESCRIPTION = (3, 2550)
_HSN = (1, 255)

# The product's own fields these tools set: input key -> Kylas key.
_FORM_KEYS = {"name": "name", "price": "price", "description": "description", "hsn_sac_code": "hsnSacCode",
              "country_of_origin": "countryOfOrigin", "category": "category", "units": "units"}
_SETTINGS = ("price", "currency", "description", "active", "category", "units", "hsn_sac_code", "country_of_origin",
             "custom_fields")
# The custom field types Kylas's field form offers on products, and how a value is checked.
_TEXT_TYPES = ("TEXT_FIELD", "PARAGRAPH_TEXT", "URL")
_DATE_TYPES = ("DATE_PICKER", "DATETIME_PICKER")
_CUSTOM_TYPES = (*_TEXT_TYPES, *_DATE_TYPES, "NUMBER", "CHECKBOX", "PICK_LIST")
_LISTED = 30  # choices listed in full in an error; longer lists give the closest few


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
    if len(on) > _LISTED:
        close = get_close_matches(str(wanted), on, n=5, cutoff=0.5)
        choices = f"Closest: {', '.join(close)}" if close else f"{len(on)} options; none is close"
    else:
        choices = f"Options: {', '.join(on) or 'none'}"
    raise ValueError(f"{key}: {wanted!r} {'is turned off' if found else 'is not an option'}. {choices}")


def _custom_field(fields: List[Dict[str, Any]], wanted: Any) -> Dict[str, Any]:
    custom = [field for field in fields if not field.get("standard")]
    field = next((f for f in custom if norm(f.get("displayName")) == norm(wanted)), None) \
        or next((f for f in custom if norm(f.get("name")) == norm(wanted)), None)
    if field is None:
        labels = ", ".join(_label(f) for f in custom if f.get("active") is not False)
        raise ValueError(f"custom_fields: no custom product field {wanted!r}. Custom fields: {labels or 'none'}")
    if field.get("active") is False:
        raise ValueError(f"custom_fields: {_label(field)!r} is turned off; turn it on with field.set_active first")
    if field.get("type") not in _CUSTOM_TYPES:
        raise ValueError(f"custom_fields: {_label(field)!r} is a {field.get('type')} field, "
                         "which this tool does not set")
    return field


def _custom_value(field: Dict[str, Any], value: Any, current: Any) -> Any:
    """value in the shape sd-product checks for the field's type (Product.validateCustomFieldProperty)."""
    key, kind = f"custom_fields {_label(field)!r}", field["type"]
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
    if kind == "CHECKBOX":
        return flag({key: value}, key)
    if kind in _DATE_TYPES:
        if not _is_datetime(value):
            raise ValueError(f"{key} takes a date-time with its UTC offset, such as 2026-12-23T00:00:00Z "
                             f"(datetime.parse_to_utc gives one); got {value!r}")
        return str(value).strip()
    return _option(picklist_options(field), value, key, kept=(_ref(current),))  # PICK_LIST: {id, name}


def _empty(value: Any) -> bool:
    return value is None or value == "" or value == [] or value == {}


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


async def _context() -> Dict[str, Any]:
    """What resolving names and answering needs: the product fields and sd-config's standard picklists."""
    (_, fields), picklists = await asyncio.gather(
        entity_fields("product"), call("GET", _STANDARD_PICKLISTS, "Read currencies and countries"))
    return {"fields": fields, "picklists": picklists if isinstance(picklists, dict) else {}}


def _active(product: Dict[str, Any]) -> bool:
    return bool(product.get("isActive", product.get("active")))


def _brief(product: Dict[str, Any]) -> Dict[str, Any]:
    return {"id": product.get("id"), "name": product.get("name"), "active": _active(product)}


def _summary(product: Dict[str, Any], context: Dict[str, Any]) -> Dict[str, Any]:
    labels = {f.get("name"): _label(f) for f in context["fields"] if not f.get("standard")}
    codes = {c.get("id"): c.get("name") for c in context["picklists"].get("CURRENCY") or [] if isinstance(c, dict)}
    price = product.get("price") or {}

    def named(value: Any) -> Any:
        return value.get("name") if isinstance(value, dict) else value

    result = {
        **_brief(product),
        "price": price.get("value"), "currency": codes.get(price.get("currencyId"), price.get("currencyId")),
        "description": product.get("description"), "hsn_sac_code": product.get("hsnSacCode"),
        "country_of_origin": named(product.get("countryOfOrigin")), "category": named(product.get("category")),
        "units": [named(unit) for unit in product.get("units") or []],
        "custom_fields": {labels.get(key, key): named(value)
                          for key, value in (product.get("customFieldValues") or {}).items()},
    }
    return {key: value for key, value in result.items() if not _empty(value)}


# --- applying the payload ------------------------------------------------------------------

def _apply(payload: Dict[str, Any], body: Dict[str, Any], context: Dict[str, Any],
           tenant_currency: Optional[str] = None) -> List[str]:
    """Set the payload's settings on body (Kylas's product shape). Returns the
    Kylas keys of the fields it emptied."""
    emptied: List[str] = []
    fields = {field.get("name"): field for field in context["fields"]}
    picklists = context["picklists"]

    def put(key: str, value: Any) -> None:
        body[key] = value
        if _empty(value):
            emptied.append(key)

    if payload.get("price") is not None or payload.get("currency") is not None:
        price = dict(body.get("price") or {})
        if payload.get("price") is not None:
            price["value"] = _number(payload["price"], "price")
            if price["value"] < 0:
                raise ValueError(f"price must be 0 or more; got {payload['price']!r}")
        code = payload.get("currency") or (None if price.get("currencyId") else tenant_currency)
        if code is not None:
            price["currencyId"] = _option(picklists.get("CURRENCY") or [], code, "currency",
                                          kept=(price.get("currencyId"),), shown=_currency)["id"]
        if not price.get("currencyId"):
            raise ValueError("currency is required: the tenant has no currency of its own; give a code such as INR")
        body["price"] = price
    if payload.get("description") is not None:
        put("description", clearable(payload["description"], "description", _DESCRIPTION))
    if payload.get("hsn_sac_code") is not None:
        put("hsnSacCode", clearable(payload["hsn_sac_code"], "hsn_sac_code", _HSN))
    if payload.get("country_of_origin") is not None:
        wanted = str(payload["country_of_origin"]).strip()
        put("countryOfOrigin", _option(picklists.get("COUNTRY") or [], wanted, "country_of_origin",
                                       kept=(_ref(body.get("countryOfOrigin")),)) if wanted else None)
    if payload.get("category") is not None:
        wanted = str(payload["category"]).strip()
        put("category", _option(picklist_options(fields.get("category") or {}), wanted, "category",
                                kept=(_ref(body.get("category")),)) if wanted else None)
    if payload.get("units") is not None:
        if not isinstance(payload["units"], list):
            raise ValueError("units must be a list of unit labels")
        kept = {_ref(unit) for unit in body.get("units") or []}
        units: Dict[Any, Dict[str, Any]] = {}
        for wanted in payload["units"]:
            unit = _option(picklist_options(fields.get("units") or {}), wanted, "units", kept)
            units.setdefault(unit["id"], unit)
        put("units", list(units.values()))
    if payload.get("custom_fields") is not None:
        if not isinstance(payload["custom_fields"], dict):
            raise ValueError("custom_fields must be an object: {field label: value}")
        values = dict(body.get("customFieldValues") or {})
        seen = set()
        for wanted, value in payload["custom_fields"].items():
            field = _custom_field(context["fields"], wanted)
            name = field["name"]
            if name in seen:
                raise ValueError(f"custom_fields names {_label(field)!r} twice")
            seen.add(name)
            if value is None or (isinstance(value, str) and not value.strip()):
                values.pop(name, None)
                emptied.append(name)
            else:
                values[name] = _custom_value(field, value, values.get(name))
        body["customFieldValues"] = values
    return emptied


def _required(context: Dict[str, Any]) -> Dict[str, str]:
    """Kylas key -> label of each field the tenant's product form requires that these tools set."""
    settable = set(_FORM_KEYS.values())
    return {field["name"]: _label(field) for field in context["fields"]
            if field.get("required") and field.get("active") is not False and field.get("name")
            and (field["name"] in settable or not field.get("standard"))}


def _value(body: Dict[str, Any], key: str) -> Any:
    return body.get(key) if key in _FORM_KEYS.values() else (body.get("customFieldValues") or {}).get(key)


def _comparable(product: Dict[str, Any]) -> tuple:
    """What a save would change, to tell an update that changes nothing."""
    price = product.get("price") or {}
    return (product.get("name"), price.get("currencyId"), float(price.get("value") or 0),
            product.get("description") or None, _active(product), product.get("hsnSacCode") or None,
            _ref(product.get("countryOfOrigin")), _ref(product.get("category")),
            sorted(_ref(unit) for unit in product.get("units") or []),
            {key: _ref(value) for key, value in (product.get("customFieldValues") or {}).items()})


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
    context = await _context()
    tenant = None if payload.get("currency") is not None else await call("GET", _TENANT, "Read tenant settings")
    body: Dict[str, Any] = {"name": name, "price": {}, "description": None, "isActive": active, "hsnSacCode": None,
                            "countryOfOrigin": None, "category": None, "units": [], "customFieldValues": {}}
    _apply(payload, body, context, (tenant or {}).get("currency") if isinstance(tenant, dict) else None)
    missing = [label for key, label in _required(context).items() if _empty(_value(body, key))]
    if missing:
        raise ValueError(f"The tenant's product form requires {', '.join(missing)}: ask the user for "
                         f"{'it' if len(missing) == 1 else 'them'}")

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

    product = await _find(payload.get("product"))
    if new_name and norm(new_name) != norm(product.get("name")):
        others = [p for p in await _named(new_name) if p.get("id") != product.get("id")]
        if others:
            raise ValueError(f"Another product is already named {new_name!r} (id {others[0].get('id')})")
    context = await _context()
    body = dict(product)
    if new_name:
        body["name"] = new_name
    if active is not None:
        body["isActive"] = active
    emptied = _apply(payload, body, context)
    required = _required(context)
    cleared = [required[key] for key in emptied if key in required]
    if cleared:
        raise ValueError(f"The tenant's product form requires {', '.join(cleared)}: it cannot be emptied")

    if _comparable(body) == _comparable(product):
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
    custom_fields: Optional[Dict[str, Any]] = None,
) -> str:
    """Create a product or service. See the product.create usage notes."""
    return json.dumps(await create_product_logic({
        "name": name, "price": price, "currency": currency, "description": description, "active": active,
        "category": category, "units": units, "hsn_sac_code": hsn_sac_code, "country_of_origin": country_of_origin,
        "custom_fields": custom_fields,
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
    custom_fields: Optional[Dict[str, Any]] = None,
) -> str:
    """Change a product or service. See the product.update usage notes."""
    return json.dumps(await update_product_logic({
        "product": product, "new_name": new_name, "price": price, "currency": currency, "description": description,
        "active": active, "category": category, "units": units, "hsn_sac_code": hsn_sac_code,
        "country_of_origin": country_of_origin, "custom_fields": custom_fields,
    }))
