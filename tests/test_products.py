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


def _custom(name, label, kind, **more):
    return {"name": name, "displayName": label, "type": kind, "standard": False, "active": True, **more}


FIELDS = [
    {"name": "name", "displayName": "Name", "type": "TEXT_FIELD", "standard": True, "required": True},
    {"name": "price", "displayName": "Price", "type": "MONEY", "standard": True, "required": True},
    {"name": "description", "displayName": "Description", "type": "PARAGRAPH_TEXT", "standard": True},
    {"name": "category", "displayName": "Category", "type": "PICK_LIST", "standard": True, "pickLists": [
        {"id": 11, "name": "HARDWARE", "displayName": "Hardware", "disabled": False},
        {"id": 12, "name": "OLD", "displayName": "Old Stock", "disabled": True}]},
    {"name": "units", "displayName": "Units", "type": "MULTI_PICKLIST", "standard": True, "pickLists": [
        {"id": 21, "name": "PIECE", "displayName": "Piece"}, {"id": 22, "name": "BOX", "displayName": "Box"},
        {"id": 23, "name": "DOZEN", "displayName": "Dozen", "disabled": True}]},
    {"name": "isActive", "displayName": "Active", "type": "TOGGLE", "standard": True},
    _custom("cfWarranty", "Warranty Years", "NUMBER"),
    _custom("cfGrade", "Grade", "PICK_LIST", pickLists=[{"id": 31, "name": "A", "displayName": "A"},
                                                        {"id": 32, "name": "B", "displayName": "B"}]),
    _custom("cfLaunch", "Launch Date", "DATE_PICKER"),
    _custom("cfSku", "SKU", "TEXT_FIELD", min=3, max=10),
    _custom("cfLegacy", "Legacy Code", "TEXT_FIELD", active=False),
    _custom("cfManual", "Manual", "FILE"),
]
STANDARD = {
    "CURRENCY": [{"id": 431, "name": "INR", "displayName": "India Rupees"},
                 {"id": 400, "name": "USD", "displayName": "United States Dollars"},
                 {"id": 401, "name": "EUR", "displayName": "Euro", "disabled": True}],
    "COUNTRY": [{"id": 91, "name": "IN", "displayName": "India"},
                {"id": 1, "name": "US", "displayName": "United States"}],
}
READ = {
    "id": 7, "name": "Solar Panel", "price": {"currencyId": 431, "value": 18500.0}, "description": None,
    "active": True, "isActive": True, "hsnSacCode": "8541", "countryOfOrigin": {"id": 91, "name": "India"},
    "category": {"id": 11, "name": "Hardware"}, "units": [{"id": 21, "name": "Piece", "disabled": False}],
    "customFieldValues": {"cfWarranty": 10, "cfGrade": {"id": 31, "name": "A"}},
    "createdAt": "2026-12-01T10:00:00.000+0000", "productImages": [], "futureKey": {"kept": True},
}


def _found(*products, total_pages=1):
    return {"content": [{"id": p["id"], "name": p["name"], "isActive": p.get("isActive", True)} for p in products],
            "totalPages": total_pages}


def _kylas(routes=None, fields=FIELDS, found=()):
    return fake_kylas({
        ("POST", SEARCH): (200, _found(*found)),
        ("GET", "/v1/products/fields"): (200, fields),
        ("GET", "/v1/picklists/standard"): (200, STANDARD),
        ("GET", "/v1/tenants"): (200, {"currency": "INR"}),
        ("POST", "/v1/products"): (200, {"id": 7}),
        ("GET", "/v1/products/7"): (200, READ),
        ("PUT", "/v1/products/7"): (200, READ),
        **(routes or {}),
    })


def _writes(calls):
    return [(method, path) for method, path, _ in calls if method in ("PUT", "DELETE")
            or (method == "POST" and "/search" not in path)]


# --- product.create ----------------------------------------------------------------------

@pytest.mark.asyncio
async def test_create_resolves_every_name_and_sends_the_product():
    patcher, calls = _kylas()
    with patcher:
        result = await create_product_logic({
            "name": " Solar   Panel ", "price": "18500", "currency": "inr", "description": "Mono PERC",
            "category": "hardware", "units": ["Piece", "box", "PIECE"], "hsn_sac_code": "8541",
            "country_of_origin": "india",
            "custom_fields": {"Warranty Years": "10", "grade": "a", "Launch Date": "2026-12-23T00:00:00Z"}})

    assert calls[0][:2] == ("POST", SEARCH)
    assert calls[0][2] == {"rules": [{"operator": "contains", "field": "name", "type": "string",
                                      "value": "Solar Panel"}]}
    assert ("GET", "/v1/tenants") not in [c[:2] for c in calls]  # a currency was given
    body = next(c[2] for c in calls if c[:2] == ("POST", "/v1/products"))
    assert body == {
        "name": "Solar Panel", "price": {"value": 18500, "currencyId": 431}, "description": "Mono PERC",
        "isActive": True, "hsnSacCode": "8541", "countryOfOrigin": {"id": 91, "name": "India"},
        "category": {"id": 11, "name": "Hardware"}, "units": [{"id": 21, "name": "Piece"}, {"id": 22, "name": "Box"}],
        "customFieldValues": {"cfWarranty": 10, "cfGrade": {"id": 31, "name": "A"},
                              "cfLaunch": "2026-12-23T00:00:00Z"}}
    assert calls[-1][:2] == ("GET", "/v1/products/7")
    assert result == {"id": 7, "name": "Solar Panel", "active": True, "price": 18500.0, "currency": "INR",
                      "hsn_sac_code": "8541", "country_of_origin": "India", "category": "Hardware",
                      "units": ["Piece"], "custom_fields": {"Warranty Years": 10, "Grade": "A"}}


@pytest.mark.asyncio
async def test_create_without_a_currency_takes_the_tenants_own():
    patcher, calls = _kylas()
    with patcher:
        await create_product_logic({"name": "Solar Panel", "price": 0, "active": "false"})

    body = next(c[2] for c in calls if c[:2] == ("POST", "/v1/products"))
    assert body["price"] == {"value": 0, "currencyId": 431} and body["isActive"] is False
    assert body["units"] == [] and body["customFieldValues"] == {} and body["category"] is None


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


@pytest.mark.asyncio
@pytest.mark.parametrize("payload, message", [
    ({"name": "Solar Panel"}, "price is required (0 is allowed)"),
    ({"name": "ab", "price": 1}, "name must be 3 to 255 characters"),
    ({"name": "Solar Panel", "price": 1, "owner": "me"}, "product.create does not set owner"),
    ({"name": "Solar Panel", "price": -1}, "price must be 0 or more"),
    ({"name": "Solar Panel", "price": "cheap"}, "price must be a number"),
    ({"name": "Solar Panel", "price": True}, "price must be a number"),
    ({"name": "Solar Panel", "price": 1, "currency": "EUR"},
     "currency: 'EUR' is turned off. Options: INR (India Rupees), USD (United States Dollars)"),
    ({"name": "Solar Panel", "price": 1, "currency": "GBP"}, "currency: 'GBP' is not an option"),
    ({"name": "Solar Panel", "price": 1, "description": "ab"}, "description must be 3 to 2550 characters"),
    ({"name": "Solar Panel", "price": 1, "category": "Software"},
     "category: 'Software' is not an option. Options: Hardware"),
    ({"name": "Solar Panel", "price": 1, "category": "old stock"}, "category: 'old stock' is turned off"),
    ({"name": "Solar Panel", "price": 1, "units": ["Dozen"]}, "units: 'Dozen' is turned off"),
    ({"name": "Solar Panel", "price": 1, "units": "Piece"}, "units must be a list of unit labels"),
    ({"name": "Solar Panel", "price": 1, "country_of_origin": "Atlantis"},
     "country_of_origin: 'Atlantis' is not an option. Options: India, United States"),
    ({"name": "Solar Panel", "price": 1, "custom_fields": ["SKU"]}, "custom_fields must be an object"),
    ({"name": "Solar Panel", "price": 1, "custom_fields": {"Colour": "Red"}},
     "custom_fields: no custom product field 'Colour'. Custom fields: Warranty Years, Grade, Launch Date, SKU, "
     "Manual"),
    ({"name": "Solar Panel", "price": 1, "custom_fields": {"Legacy Code": "X1"}},
     "'Legacy Code' is turned off; turn it on with field.set_active first"),
    ({"name": "Solar Panel", "price": 1, "custom_fields": {"Manual": "x"}}, "'Manual' is a FILE field"),
    ({"name": "Solar Panel", "price": 1, "custom_fields": {"Warranty Years": "ten"}},
     "custom_fields 'Warranty Years' must be a number"),
    ({"name": "Solar Panel", "price": 1, "custom_fields": {"Launch Date": "2026-12-23"}},
     "custom_fields 'Launch Date' takes a date-time with its UTC offset"),
    ({"name": "Solar Panel", "price": 1, "custom_fields": {"SKU": "ab"}},
     "custom_fields 'SKU' must be 3 to 10 characters; got 2"),
    ({"name": "Solar Panel", "price": 1, "custom_fields": {"SKU": True}}, "custom_fields 'SKU' takes text"),
    ({"name": "Solar Panel", "price": 1, "custom_fields": {"Grade": "Z"}},
     "custom_fields 'Grade': 'Z' is not an option. Options: A, B"),
    ({"name": "Solar Panel", "price": 1, "custom_fields": {"Grade": "A", "cfGrade": "B"}},
     "custom_fields names 'Grade' twice"),
])
async def test_create_checks_everything_before_any_write(payload, message):
    patcher, calls = _kylas()
    with patcher, pytest.raises(ValueError) as error:
        await create_product_logic(payload)
    assert message in str(error.value)
    assert _writes(calls) == []


@pytest.mark.asyncio
async def test_create_names_the_fields_the_tenants_form_requires():
    required = [{**f, "required": True} if f["name"] in ("category", "cfSku") else f for f in FIELDS]
    patcher, calls = _kylas(fields=required)
    with patcher, pytest.raises(ValueError) as error:
        await create_product_logic({"name": "Solar Panel", "price": 1, "custom_fields": {"Grade": "B"}})
    assert str(error.value) == "The tenant's product form requires Category, SKU: ask the user for them"
    assert _writes(calls) == []


@pytest.mark.asyncio
async def test_a_long_choice_list_gives_the_closest_names():
    countries = [{"id": n, "name": f"C{n}", "displayName": f"Country {n}"} for n in range(40)]
    patcher, _ = _kylas({("GET", "/v1/picklists/standard"): (200, {**STANDARD, "COUNTRY": [
        *countries, {"id": 91, "name": "IN", "displayName": "India"}]})})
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
            "custom_fields": {"Warranty Years": 12, "Grade": None}, "description": "Mono PERC"})

    assert [c[:2] for c in calls][:2] == [("POST", SEARCH), ("GET", "/v1/products/7")]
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
async def test_update_that_changes_nothing_sends_nothing():
    patcher, calls = _kylas(found=[READ])
    with patcher:
        result = await update_product_logic({
            "product": "Solar Panel", "price": 18500, "category": "Hardware", "currency": "INR",
            "custom_fields": {"Warranty Years": "10"}, "active": True, "new_name": " Solar  Panel"})

    assert _writes(calls) == []
    assert result["name"] == "Solar Panel" and result["price"] == 18500.0


@pytest.mark.asyncio
@pytest.mark.parametrize("found, payload, message", [
    ([READ, {**READ, "id": 8}], {"product": "Solar Panel", "price": 1},
     "2 products are named 'Solar Panel' (ids 7, 8): give the id as product."),
    ([], {"product": "Solar Panel", "price": 1}, "No product named 'Solar Panel'. Find it with product.lookup"),
    ([READ], {"product": "Solar Panel", "custom_fields": {"Legacy Code": None}}, "'Legacy Code' is turned off"),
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
    required = [{**f, "required": True} if f["name"] in ("category", "cfGrade") else f for f in FIELDS]
    patcher, calls = _kylas(fields=required, found=[READ])
    with patcher, pytest.raises(ValueError) as error:
        await update_product_logic({"product": "Solar Panel", "category": "", "custom_fields": {"Grade": ""}})
    assert str(error.value) == "The tenant's product form requires Category, Grade: it cannot be emptied"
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
                                         "category", "units", "hsn_sac_code", "country_of_origin", "custom_fields"}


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
