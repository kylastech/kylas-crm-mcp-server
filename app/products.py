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
from typing import Any, Dict, List, Optional

from app.client import KylasAPIError
from app.config_write import (WRITE_HINTS, AlreadyExistsError, call, flag, norm, only, partial, read, text,
                               unchanged)
from app.form_fields import Form, check_kept, check_required, number, option, take, values
from app.server import mcp

_PRODUCTS = "/v1/products"
_SEARCH_PAGE = 30  # sd-product's largest page

_NAME = (3, 255)

# name (and new_name), price and active have inputs of their own; the default form's other fields have
# named inputs, set by type like any field in "fields".
_FORM = Form("product form", own={"name": "name", "price": "price", "isActive": "active"},
             named={"description": "description", "category": "category", "units": "units",
                    "hsn_sac_code": "hsnSacCode", "country_of_origin": "countryOfOrigin"},
             turn_on="turn it on with field.set_active first")
_SETTINGS = ("price", "currency", "active", *_FORM.named, "fields")


def _currency(item: Dict[str, Any]) -> str:
    return f"{item.get('name')} ({item.get('displayName')})"


async def _context(view: str) -> Dict[str, Any]:
    """The caller's product form (sd-product's layout for view, create or edit; a field marked
    internal, such as created at, is Kylas's own) and the currencies (sd-config's standard
    picklist, which Kylas's UI loads at app start)."""
    fields, picklists = await asyncio.gather(
        call("GET", f"{_PRODUCTS}/layouts/fields?view={view}", "Read the product form"),
        call("GET", "/v1/picklists/standard", "Read standard picklists"))
    picklists = picklists if isinstance(picklists, dict) else {}
    return {"fields": [{**field, "fixed": bool(field.get("internal"))} for field in fields if isinstance(field, dict)]
            if isinstance(fields, list) else [],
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
    return await read(f"{_PRODUCTS}/{product_id}", "Read product", f"No product has the id {product_id}")


async def find_product(wanted: Any) -> Dict[str, Any]:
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
    result = {**_brief(product), "price": price.get("value"),
              "currency": codes.get(price.get("currencyId"), price.get("currencyId")),
              "fields": values(product, context["fields"], _FORM)}
    return {key: value for key, value in result.items() if value not in (None, {})}


# --- applying the payload ------------------------------------------------------------------

def _price(payload: Dict[str, Any], body: Dict[str, Any], context: Dict[str, Any],
           tenant_currency: Optional[str]) -> None:
    price = dict(body.get("price") or {})
    if payload.get("price") is not None:
        price["value"] = number(payload["price"], "price")
        if price["value"] < 0:
            raise ValueError(f"price must be 0 or more; got {payload['price']!r}")
    code = payload.get("currency") or (None if price.get("currencyId") else tenant_currency)
    if code is not None:
        price["currencyId"] = option(context["currencies"], code, "currency", kept=(price.get("currencyId"),),
                                     shown=_currency)["id"]
    if not price.get("currencyId"):
        raise ValueError("currency is required: the tenant has no currency of its own; give a code such as INR")
    body["price"] = price


def _apply(payload: Dict[str, Any], body: Dict[str, Any], context: Dict[str, Any],
           tenant_currency: Optional[str] = None) -> List[Dict[str, Any]]:
    """Set the payload on body (Kylas's product shape). Returns the fields it emptied."""
    if payload.get("price") is not None or payload.get("currency") is not None:
        _price(payload, body, context, tenant_currency)
    return take(payload, body, context["fields"], _FORM)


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
        call("GET", "/v1/tenants", "Read tenant settings") if payload.get("currency") is None else asyncio.sleep(0))
    body: Dict[str, Any] = {"name": name, "price": {}, "isActive": active, "customFieldValues": {}}
    _apply(payload, body, context, tenant.get("currency") if isinstance(tenant, dict) else None)
    check_required(body, context["fields"], _FORM, "add the product in Kylas")

    created = await call("POST", _PRODUCTS, "Create product", body)
    product_id = created.get("id") if isinstance(created, dict) else None
    try:
        product = await _read(product_id)
    except (KylasAPIError, ValueError) as error:
        raise partial(error, f"Product {name!r} was created (id {product_id})", "reading it back",
                      "Read it with product.lookup.") from error
    return _summary(product, context)


async def update_product_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    only(payload, ("product", "new_name", *_SETTINGS), "product.update")
    if all(payload.get(key) is None for key in ("new_name", *_SETTINGS)):
        raise ValueError(f"Nothing to change: give at least one of new_name, {', '.join(_SETTINGS)}")
    new_name = text(payload["new_name"], "new_name", _NAME) if payload.get("new_name") is not None else None
    active = flag(payload, "active")

    product, context = await asyncio.gather(find_product(payload.get("product")), _context("edit"))
    if new_name and norm(new_name) != norm(product.get("name")):
        others = [p for p in await _named(new_name) if p.get("id") != product.get("id")]
        if others:
            raise ValueError(f"Another product is already named {new_name!r} (id {others[0].get('id')})")
    body = dict(product)
    if new_name:
        body["name"] = new_name
    if active is not None:
        body["isActive"] = active
    check_kept(_apply(payload, body, context), context["fields"], _FORM)

    if unchanged(body, product):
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
