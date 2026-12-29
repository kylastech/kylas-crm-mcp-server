"""product.create and product.update: names resolved to Kylas's ids and
shapes, the body sent, the product form's rules checked before any write,
duplicates, the product sent back as read, and the wiring through list_tool /
build_payload / execute_request."""

import json

import pytest

from app import tools
from app.client import KylasAPIError
from app.config_write import AlreadyExistsError
from app.products import create_product_logic, update_product_logic
from app.resource_links import links_for
from app.tools import build_payload, execute_request, list_tool
from tests.fake_kylas import fake_kylas

SEARCH = "/v1/products/search?page=0&size=30"
CREATE_FORM = "/v1/products/layouts/fields?view=create"
EDIT_FORM = "/v1/products/layouts/fields?view=edit"


def _standard(name, label, kind, **more):
    return {"name": name, "displayName": label, "type": kind, "standard": True, "active": True, **more}


def _custom(name, label, kind, **more):
    return {"name": name, "displayName": label, "type": kind, "standard": False, "active": True, **more}


# The caller's product form: the default one, a standard field Kylas added later (brand), custom fields.
FIELDS = [
    _standard("name", "Name", "TEXT_FIELD", required=True, min=3, max=255),
    _standard("price", "Price", "MONEY", required=True),
    _standard("description", "Description", "RICH_TEXT", min=3, max=2550),
    _standard("hsnSacCode", "HSN Or SAC Code", "TEXT_FIELD", min=1, max=255),
    _standard("countryOfOrigin", "Country Of Origin", "PICK_LIST", pickLists=[
        {"id": 91, "name": "IN", "displayName": "India"}, {"id": 1, "name": "US", "displayName": "United States"}]),
    _standard("category", "Category", "PICK_LIST", pickLists=[
        {"id": 11, "name": "HARDWARE", "displayName": "Hardware", "disabled": False},
        {"id": 12, "name": "OLD", "displayName": "Old Stock", "disabled": True}]),
    _standard("units", "Units", "MULTI_PICKLIST", pickLists=[
        {"id": 21, "name": "PIECE", "displayName": "Piece"}, {"id": 22, "name": "BOX", "displayName": "Box"},
        {"id": 23, "name": "DOZEN", "displayName": "Dozen", "disabled": True}]),
    _standard("productImages", "Product Images", "IMAGE"),
    _standard("isActive", "Active", "TOGGLE", required=True),
    _standard("createdAt", "Created At", "DATETIME_PICKER", internal=True),
    _standard("brand", "Brand", "TEXT_FIELD", max=50),
    _custom("cfWarranty", "Warranty Years", "NUMBER"),
    _custom("cfGrade", "Grade", "PICK_LIST", pickLists=[{"id": 31, "name": "A", "displayName": "A"},
                                                        {"id": 32, "name": "B", "displayName": "B"}]),
    _custom("cfLaunch", "Launch Date", "DATE_PICKER"),
    _custom("cfSku", "SKU", "TEXT_FIELD", min=3, max=10),
    _custom("cfLegacy", "Legacy Code", "TEXT_FIELD", active=False),
    _custom("cfManual", "Manual", "FILE"),
]
STANDARD = {"CURRENCY": [{"id": 431, "name": "INR", "displayName": "India Rupees"},
                         {"id": 400, "name": "USD", "displayName": "United States Dollars"},
                         {"id": 401, "name": "EUR", "displayName": "Euro", "disabled": True}]}
READ = {
    "id": 7, "name": "Solar Panel", "price": {"currencyId": 431, "value": 18500.0}, "description": None,
    "active": True, "isActive": True, "hsnSacCode": "8541", "countryOfOrigin": {"id": 91, "name": "India"},
    "category": {"id": 11, "name": "Hardware"}, "units": [{"id": 21, "name": "Piece", "disabled": False}],
    "brand": "SunMax", "customFieldValues": {"cfWarranty": 10, "cfGrade": {"id": 31, "name": "A"}},
    "createdAt": "2026-12-01T10:00:00.000+0000", "productImages": [], "futureKey": {"kept": True},
}


def _found(*products, total_pages=1):
    return {"content": [{"id": p["id"], "name": p["name"], "isActive": p.get("isActive", True)} for p in products],
            "totalPages": total_pages}


def _kylas(routes=None, fields=FIELDS, found=()):
    return fake_kylas({
        ("POST", SEARCH): (200, _found(*found)),
        ("GET", CREATE_FORM): (200, fields),
        ("GET", EDIT_FORM): (200, fields),
        ("GET", "/v1/picklists/standard"): (200, STANDARD),
        ("GET", "/v1/tenants"): (200, {"currency": "INR"}),
        ("POST", "/v1/products"): (200, {"id": 7}),
        ("GET", "/v1/products/7"): (200, READ),
        ("GET", "/v1/products/99"): (404, {"errorCode": "022001", "message": "Product not found"}),
        ("PUT", "/v1/products/7"): (200, READ),
        **(routes or {}),
    })


def _writes(calls):
    return [(method, path) for method, path, _ in calls if method in ("PUT", "DELETE")
            or (method == "POST" and "/search" not in path)]


def _without(name):
    return [field for field in FIELDS if field["name"] != name]


def _with(names, **change):
    return [{**field, **change} if field["name"] in names else field for field in FIELDS]


# --- product.create ----------------------------------------------------------------------

@pytest.mark.asyncio
async def test_create_sets_every_field_of_the_form_by_its_type():
    patcher, calls = _kylas()
    with patcher:
        result = await create_product_logic({
            "name": " Solar   Panel ", "price": "18500", "currency": "inr", "description": "Mono PERC",
            "category": "hardware", "units": ["Piece", "box", "PIECE"], "hsn_sac_code": "8541",
            "country_of_origin": "india",
            "fields": {"Brand": " SunMax ", "Warranty Years": "10", "grade": "a",
                       "Launch Date": "2026-12-23T00:00:00Z"}})

    assert calls[0] == ("POST", SEARCH, {"rules": [{"operator": "contains", "field": "name", "type": "string",
                                                    "value": "Solar Panel"}]})
    assert ("GET", CREATE_FORM) in [c[:2] for c in calls]
    assert ("GET", "/v1/tenants") not in [c[:2] for c in calls]  # a currency was given
    body = next(c[2] for c in calls if c[:2] == ("POST", "/v1/products"))
    assert body == {
        "name": "Solar Panel", "price": {"value": 18500, "currencyId": 431}, "isActive": True,
        "description": "Mono PERC", "hsnSacCode": "8541", "countryOfOrigin": {"id": 91, "name": "India"},
        "category": {"id": 11, "name": "Hardware"}, "units": [{"id": 21, "name": "Piece"}, {"id": 22, "name": "Box"}],
        "brand": "SunMax",
        "customFieldValues": {"cfWarranty": 10, "cfGrade": {"id": 31, "name": "A"},
                              "cfLaunch": "2026-12-23T00:00:00Z"}}
    assert calls[-1][:2] == ("GET", "/v1/products/7")
    assert result == {"id": 7, "name": "Solar Panel", "active": True, "price": 18500.0, "currency": "INR",
                      "fields": {"HSN Or SAC Code": "8541", "Country Of Origin": "India", "Category": "Hardware",
                                 "Units": ["Piece"], "Brand": "SunMax", "Warranty Years": 10, "Grade": "A"}}


@pytest.mark.asyncio
async def test_create_without_a_currency_takes_the_tenants_own_and_sends_only_what_is_given():
    patcher, calls = _kylas()
    with patcher:
        await create_product_logic({"name": "Solar Panel", "price": 0, "active": "false"})

    body = next(c[2] for c in calls if c[:2] == ("POST", "/v1/products"))
    assert body == {"name": "Solar Panel", "price": {"value": 0, "currencyId": 431}, "isActive": False,
                    "customFieldValues": {}}


@pytest.mark.asyncio
async def test_create_answers_already_exists_from_any_page_turned_off_ones_included():
    patcher, calls = _kylas({
        ("POST", SEARCH): (200, _found({"id": 3, "name": "Solar Panel Mount"}, total_pages=2)),
        ("POST", "/v1/products/search?page=1&size=30"): (
            200, _found({"id": 4, "name": "solar  panel", "isActive": False}, total_pages=2)),
    })
    with patcher, pytest.raises(AlreadyExistsError) as caught:
        await create_product_logic({"name": "Solar Panel", "price": 10})

    assert caught.value.existing == {"id": 4, "name": "solar  panel", "active": False}
    assert [c[:2] for c in calls] == [("POST", SEARCH), ("POST", "/v1/products/search?page=1&size=30")]


ON_THE_FORM = ("Description, HSN Or SAC Code, Country Of Origin, Category, Units, Brand, Warranty Years, Grade, "
               "Launch Date, SKU")


@pytest.mark.asyncio
@pytest.mark.parametrize("change, message", [
    ({"price": None}, "price is required (0 is allowed)"),
    ({"name": "ab"}, "name must be 3 to 255 characters"),
    ({"owner": "me"}, "product.create does not set owner"),
    ({"price": -1}, "price must be 0 or more"),
    ({"price": "cheap"}, "price must be a number"),
    ({"price": True}, "price must be a number"),
    ({"currency": "EUR"}, "currency: 'EUR' is turned off. Options: INR (India Rupees), USD (United States Dollars)"),
    ({"currency": "GBP"}, "currency: 'GBP' is not an option"),
    ({"description": "ab"}, "description must be 3 to 2550 characters; got 2"),
    ({"category": "Software"}, "category: 'Software' is not an option. Options: Hardware"),
    ({"category": "old stock"}, "category: 'old stock' is turned off"),
    ({"units": ["Dozen"]}, "units: 'Dozen' is turned off"),
    ({"units": "Piece"}, "units takes a list of option labels"),
    ({"country_of_origin": "Atlantis"},
     "country_of_origin: 'Atlantis' is not an option. Options: India, United States"),
    ({"fields": ["SKU"]}, "fields must be an object"),
    ({"fields": {"Colour": "Red"}},
     f"fields: the caller's product form has no field 'Colour'. Its fields: {ON_THE_FORM}"),
    ({"fields": {"Legacy Code": "X1"}}, "'Legacy Code' is turned off; turn it on with field.set_active first"),
    ({"fields": {"Manual": "x"}}, "fields: 'Manual' is a FILE field, which these tools do not set"),
    ({"fields": {"Product Images": ["a.png"]}}, "'Product Images' is a IMAGE field"),
    ({"fields": {"Created At": "2026-12-23T00:00:00Z"}},
     "fields: 'Created At' is read-only on the caller's product form"),
    ({"fields": {"price": 5}}, "fields: give 'Price' as the price input"),
    ({"fields": {"Brand": "x" * 51}}, "fields 'Brand' must be at most 50 characters; got 51"),
    ({"fields": {"Warranty Years": "ten"}}, "fields 'Warranty Years' must be a number"),
    ({"fields": {"Launch Date": "2026-12-23"}}, "fields 'Launch Date' takes a date-time with its UTC offset"),
    ({"fields": {"SKU": "ab"}}, "fields 'SKU' must be 3 to 10 characters; got 2"),
    ({"fields": {"SKU": True}}, "fields 'SKU' takes text"),
    ({"fields": {"Grade": "Z"}}, "fields 'Grade': 'Z' is not an option. Options: A, B"),
    ({"fields": {"Grade": "A", "cfGrade": "B"}}, "fields: 'Grade' is given twice"),
    ({"category": "Hardware", "fields": {"Category": "Hardware"}}, "fields: 'Category' is given twice"),
])
async def test_create_checks_everything_before_any_write(change, message):
    patcher, calls = _kylas()
    with patcher, pytest.raises(ValueError) as error:
        await create_product_logic({"name": "Solar Panel", "price": 1, **change})
    assert message in str(error.value)
    assert _writes(calls) == []


@pytest.mark.asyncio
async def test_create_refuses_a_named_field_the_callers_form_does_not_have():
    patcher, calls = _kylas(fields=_without("hsnSacCode"))
    with patcher, pytest.raises(ValueError) as error:
        await create_product_logic({"name": "Solar Panel", "price": 1, "hsn_sac_code": "8541"})
    assert str(error.value) == "hsn_sac_code: the caller's product form has no hsnSacCode field"
    assert _writes(calls) == []


@pytest.mark.asyncio
async def test_create_names_the_fields_the_callers_form_requires():
    patcher, calls = _kylas(fields=_with(("category", "brand", "cfSku"), required=True))
    with patcher, pytest.raises(ValueError) as error:
        await create_product_logic({"name": "Solar Panel", "price": 1, "fields": {"Grade": "B"}})
    assert str(error.value) == ("The caller's product form requires Category (category), Brand, SKU: "
                                "ask the user for them")
    assert _writes(calls) == []


@pytest.mark.asyncio
async def test_create_says_when_the_form_requires_a_field_these_tools_cannot_set():
    patcher, calls = _kylas(fields=_with(("productImages",), required=True))
    with patcher, pytest.raises(ValueError) as error:
        await create_product_logic({"name": "Solar Panel", "price": 1})
    assert str(error.value) == ("The caller's product form requires Product Images (IMAGE), which these tools "
                                "cannot set: add the product in Kylas")
    assert _writes(calls) == []


@pytest.mark.asyncio
async def test_a_long_choice_list_gives_the_closest_names():
    countries = [{"id": n, "name": f"C{n}", "displayName": f"Country {n}"} for n in range(40)]
    form = [{**field, "pickLists": [*countries, {"id": 91, "name": "IN", "displayName": "India"}]}
            if field["name"] == "countryOfOrigin" else field for field in FIELDS]
    patcher, _ = _kylas(fields=form)
    with patcher, pytest.raises(ValueError) as error:
        await create_product_logic({"name": "Solar Panel", "price": 1, "country_of_origin": "Inida"})
    assert str(error.value) == "country_of_origin: 'Inida' is not an option. Closest: India"


@pytest.mark.asyncio
async def test_a_failed_read_back_says_the_product_was_created():
    patcher, _ = _kylas({("GET", "/v1/products/7"): (500, {"message": "down"})})
    with patcher, pytest.raises(KylasAPIError) as error:
        await create_product_logic({"name": "Solar Panel", "price": 1})
    assert error.value.message.startswith("Product 'Solar Panel' was created (id 7), but reading it back failed")
    assert error.value.status_code == 500


# --- product.update ----------------------------------------------------------------------

@pytest.mark.asyncio
async def test_update_sends_the_product_back_as_read_with_only_the_changes():
    patcher, calls = _kylas(found=[READ])
    with patcher:
        await update_product_logic({
            "product": "solar panel", "price": "17900", "active": False,
            "fields": {"Warranty Years": 12, "Grade": None}, "description": "Mono PERC"})

    assert {("POST", SEARCH), ("GET", EDIT_FORM), ("GET", "/v1/products/7")} <= {c[:2] for c in calls}
    body = calls[-1][2]
    assert calls[-1][:2] == ("PUT", "/v1/products/7")
    assert body == {**READ, "isActive": False, "price": {"currencyId": 431, "value": 17900},
                    "description": "Mono PERC", "customFieldValues": {"cfWarranty": 12}}


@pytest.mark.asyncio
async def test_update_by_id_replaces_units_and_keeps_a_turned_off_category_it_already_has():
    read = {**READ, "category": {"id": 12, "name": "Old Stock"}}
    patcher, calls = _kylas({("GET", "/v1/products/7"): (200, read)})
    with patcher:
        await update_product_logic({"product": "7", "units": ["Box"], "category": "Old Stock", "currency": "USD"})

    assert ("POST", SEARCH) not in [c[:2] for c in calls]
    body = calls[-1][2]
    assert body["units"] == [{"id": 22, "name": "Box"}]
    assert body["category"] == {"id": 12, "name": "Old Stock"}
    assert body["price"] == {"currencyId": 400, "value": 18500.0}


@pytest.mark.asyncio
async def test_update_empties_what_is_given_as_empty():
    patcher, calls = _kylas(found=[READ])
    with patcher:
        await update_product_logic({"product": "Solar Panel", "category": "", "units": [], "hsn_sac_code": " ",
                                    "country_of_origin": ""})
    body = calls[-1][2]
    assert body["category"] is None and body["units"] == [] and body["hsnSacCode"] is None
    assert body["countryOfOrigin"] is None


@pytest.mark.asyncio
async def test_a_field_kylas_adds_to_the_form_is_changed_with_no_code_for_it():
    patcher, calls = _kylas(found=[READ])
    with patcher:
        result = await update_product_logic({"product": "Solar Panel", "fields": {"brand": "SunMax Pro"}})
    assert calls[-1] == ("PUT", "/v1/products/7", {**READ, "brand": "SunMax Pro"})
    assert result["fields"]["Brand"] == "SunMax"  # as Kylas answered (the fake answers READ)


@pytest.mark.asyncio
async def test_update_that_changes_nothing_sends_nothing():
    patcher, calls = _kylas(found=[READ])
    with patcher:
        result = await update_product_logic({
            "product": "Solar Panel", "price": 18500, "category": "Hardware", "currency": "INR",
            "fields": {"Warranty Years": "10", "brand": "SunMax"}, "active": True, "new_name": " Solar  Panel"})

    assert _writes(calls) == []
    assert result["name"] == "Solar Panel" and result["price"] == 18500.0


@pytest.mark.asyncio
@pytest.mark.parametrize("found, payload, message", [
    ([READ, {**READ, "id": 8}], {"product": "Solar Panel", "price": 1},
     "2 products are named 'Solar Panel' (ids 7, 8): give the id as product."),
    ([], {"product": "Solar Panel", "price": 1}, "No product named 'Solar Panel'. Find it with product.lookup"),
    ([], {"product": "99", "price": 1}, "No product has the id 99"),
    ([READ], {"product": "Solar Panel", "fields": {"Legacy Code": None}}, "'Legacy Code' is turned off"),
    ([READ], {"product": "Solar Panel", "price": -5}, "price must be 0 or more"),
])
async def test_update_checks_before_any_write(found, payload, message):
    patcher, calls = _kylas(found=found)
    with patcher, pytest.raises(ValueError) as error:
        await update_product_logic(payload)
    assert message in str(error.value)
    assert _writes(calls) == []


@pytest.mark.asyncio
async def test_update_refuses_emptying_a_field_the_form_requires():
    patcher, calls = _kylas(fields=_with(("category", "cfGrade"), required=True), found=[READ])
    with patcher, pytest.raises(ValueError) as error:
        await update_product_logic({"product": "Solar Panel", "category": "", "fields": {"Grade": ""}})
    assert str(error.value) == "The caller's product form requires Category, Grade: it cannot be emptied"
    assert _writes(calls) == []


@pytest.mark.asyncio
async def test_update_refuses_a_name_another_product_has():
    patcher, calls = _kylas(found=[READ, {"id": 9, "name": "Solar Mount"}])
    with patcher, pytest.raises(ValueError) as error:
        await update_product_logic({"product": "7", "new_name": "solar mount"})
    assert str(error.value) == "Another product is already named 'solar mount' (id 9)"
    assert _writes(calls) == []


@pytest.mark.asyncio
async def test_update_needs_a_change():
    with pytest.raises(ValueError) as error:
        await update_product_logic({"product": "Solar Panel"})
    assert "Nothing to change" in str(error.value)


@pytest.mark.asyncio
async def test_turning_off_a_product_a_form_offers_passes_kylass_refusal_through():
    refusal = {"code": "016003", "message": "Product is associated with a form"}
    patcher, _ = _kylas({("PUT", "/v1/products/7"): (400, refusal)}, found=[READ])
    with patcher, pytest.raises(KylasAPIError) as error:
        await update_product_logic({"product": "Solar Panel", "active": False})
    assert error.value.status_code == 400 and json.loads(error.value.response_body) == refusal


# --- through the generic tools ------------------------------------------------------------

def test_list_tool_shows_the_product_ids():
    results = json.loads(list_tool(bucket="product"))["results"]
    assert {(r["id"], r["intent"]) for r in results} == {("product.create", "create"), ("product.update", "update")}


@pytest.mark.asyncio
async def test_build_payload_gives_each_product_id_its_own_schema():
    create = json.loads(await build_payload("product.create"))["schema"]
    update = json.loads(await build_payload("product.update"))["schema"]

    assert create["required"] == ["name", "price"]
    assert create["properties"]["active"]["default"] is True
    assert update["required"] == ["product"]
    assert set(update["properties"]) == {"product", "new_name", "price", "currency", "description", "active",
                                         "category", "units", "hsn_sac_code", "country_of_origin", "fields"}


@pytest.mark.asyncio
async def test_execute_request_answers_already_exists_with_the_existing_product():
    patcher, _ = _kylas(found=[READ])
    with patcher:
        result = json.loads(await execute_request("product.create", {"name": "Solar Panel", "price": 1}))
    assert result["ok"] is False and result["error"]["code"] == "ALREADY_EXISTS"
    assert result["error"]["existing"] == {"id": 7, "name": "Solar Panel", "active": True}


@pytest.mark.asyncio
async def test_execute_request_returns_the_created_product():
    patcher, _ = _kylas()
    with patcher:
        result = json.loads(await execute_request("product.create", {"name": "Solar Panel", "price": 18500}))
    assert result["ok"] is True and result["data"]["id"] == 7 and result["data"]["currency"] == "INR"


@pytest.mark.parametrize("endpoint_id", ["product.create", "product.update"])
def test_a_product_gets_no_record_link_and_has_its_schema(endpoint_id):
    text = json.dumps({"ok": True, "status": 200, "data": {"id": 7, "name": "Solar Panel"}})
    assert links_for(endpoint_id, tools._REGISTRY[endpoint_id], {}, text) == []
    assert tools._REGISTRY_ID_TO_META_TOOL[endpoint_id] in tools._ORIGINAL_TOOL_PARAMETERS
