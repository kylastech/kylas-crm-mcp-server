"""email_template.*: variables checked and sent in Kylas's own form, plain text made HTML, HTML
rebuilt (the editor's own kept as given, anything richer as its HTML block, a whole document
unwrapped with its <style> put inline, markup that is not safe refused), the whole template sent
back on update (attachments kept), duplicates, turning on and off, the checks made before any
write, and the wiring through list_tool / build_payload / execute_request."""

import json

import pytest

from app import tools
from app.config_write import AlreadyExistsError
from app.email_templates import (create_email_template_logic, email_template_variables_logic,
                                 search_email_templates_logic, set_email_template_active_logic,
                                 update_email_template_logic)
from app.resource_links import links_for
from app.tools import build_payload, execute_request, list_tool
from tests.fake_kylas import fake_kylas

VARIABLES = "/v2/email-templates/variables?category=lead"
SEARCH = "/v1/email-templates/search?sort=name,asc&page=1&size=50"


def _variable(entity, internal, label, kind="TEXT_FIELD", active=True):
    return {"id": 1, "entity": entity, "internalName": internal, "displayName": label, "type": kind,
            "standard": True, "active": active}


LEAD_VARIABLES = {"variables": [
    _variable("tenant", "companyName", "Tenant - Company Name"),
    _variable("ownerId", "firstName", "Owner - First Name"),
    _variable("lead", "firstName", "Lead - First Name"),
    _variable("lead", "lastName", "Lead - Last Name"),
    _variable("lead", "cfRdNotes", "Lead - R&D Notes", "RICH_TEXT"),
    _variable("lead", "cfOld", "Lead - Old Field", active=False),
]}

LISTED = {"content": [
    {"id": 7, "name": "Welcome", "category": "lead", "status": "Active"},
    {"id": 8, "name": "Welcome back", "category": "lead", "status": "Inactive"},
], "page": {"no": 1, "size": 50}, "totalElements": 2, "totalPages": 1}

# As Kylas reads a template: its variables by display name.
WELCOME = {"id": 7, "name": "Welcome", "category": "lead", "status": "Active", "subject": "Hi {{Lead - First Name}}",
           "body": "<p>Hi {{Lead - First Name}, {if missing: there}},</p>",
           "attachments": [{"id": 31, "fileName": "brochure.pdf", "fileSize": 1024}]}


def _kylas(routes=None):
    return fake_kylas({
        ("GET", VARIABLES): (200, LEAD_VARIABLES),
        ("POST", SEARCH): (200, LISTED),
        ("GET", "/v1/email-templates/7"): (200, WELCOME),
        ("GET", "/v1/email-templates/99"): (404, {"errorCode": "01602001"}),
        ("POST", "/v1/email-templates"): (201, {"id": 12}),
        ("PUT", "/v1/email-templates/7"): (200, {**WELCOME, "name": "Welcome lead"}),
        ("GET", "/v1/workflows/email/7/list"): (200, ["Lead nurture"]),
        ("POST", "/v1/email-templates/7/deactivate"): (204, None),
        ("POST", "/v1/email-templates/8/activate"): (204, None),
        **(routes or {}),
    })


def _writes(calls):
    return [(method, path, body) for method, path, body in calls
            if method == "PUT" or (method == "POST" and "/search?" not in path)]


# --- email_template.variables / email_template.search ------------------------------------

@pytest.mark.asyncio
async def test_variables_come_written_ready_without_turned_off_fields():
    patcher, calls = _kylas()
    with patcher:
        result = await email_template_variables_logic({"category": "Lead"})
    assert result == {"category": "lead", "count": 5, "variables": [
        "{{Tenant - Company Name}}", "{{Owner - First Name}}", "{{Lead - First Name}}", "{{Lead - Last Name}}",
        "{{Lead - R&D Notes}}"], "not_in_subject": ["{{Lead - R&D Notes}}"]}
    assert calls == [("GET", VARIABLES, None)]


@pytest.mark.asyncio
async def test_a_category_is_taken_as_written_or_spaced():
    patcher, calls = _kylas({("GET", "/v2/email-templates/variables?category=call_log"): (200, {"variables": []})})
    with patcher:
        result = await email_template_variables_logic({"category": "Call Log"})
    assert result["category"] == "call_log" and calls[0][1].endswith("category=call_log")
    with pytest.raises(ValueError, match="category must be one of lead, contact, deal, call_log, meeting, task"):
        await email_template_variables_logic({"category": "account"})


@pytest.mark.asyncio
async def test_search_sends_each_filter_and_counts_pages_from_0():
    patcher, calls = _kylas()
    with patcher:
        result = await search_email_templates_logic({"text": " welcome ", "category": "lead", "active": "false"})
    assert calls == [("POST", SEARCH, {"jsonRule": {"rules": [
        {"field": "name", "operator": "begins_with", "value": "welcome"},
        {"field": "category", "operator": "equal", "value": "lead"},
        {"field": "active", "operator": "equal", "value": False}]}})]
    assert result == {"count": 2, "total": 2, "page": 0, "total_pages": 1, "templates": [
        {"id": 7, "name": "Welcome", "category": "lead", "active": True},
        {"id": 8, "name": "Welcome back", "category": "lead", "active": False}]}


@pytest.mark.asyncio
async def test_search_with_no_filter_lists_every_template():
    patcher, calls = _kylas({("POST", "/v1/email-templates/search?sort=name,asc&page=3&size=50"): (200, LISTED)})
    with patcher:
        await search_email_templates_logic({"page": 2})
    assert calls[0][2] == {"jsonRule": {"rules": []}}


# --- email_template.create ---------------------------------------------------------------

@pytest.mark.asyncio
async def test_create_sends_variables_in_kylas_form_and_plain_text_as_paragraphs():
    patcher, calls = _kylas()
    with patcher:
        result = await create_email_template_logic({
            "name": "  Fresh   lead ", "category": "lead", "subject": "Welcome to  {{Tenant - Company Name}}",
            "body": "Hi {{lead - first name}, {If Missing:  there }},\n\nThanks & welcome.\n"
                    "{{Owner - First Name}} will call."})
    assert _writes(calls) == [("POST", "/v1/email-templates", {
        "name": "Fresh lead", "category": "lead", "subject": "Welcome to {{tenant.companyName}}",
        "body": "<p>Hi {{lead.firstName}, {if missing: there}},</p>"
                "<p>Thanks &amp; welcome.<br>{{ownerId.firstName}} will call.</p>"})]
    assert result == {"id": 12, "name": "Fresh lead", "category": "lead", "active": True}


@pytest.mark.asyncio
async def test_create_keeps_the_editors_html_and_reads_a_variable_through_markup_and_entities():
    patcher, calls = _kylas()
    with patcher:
        await create_email_template_logic({
            "name": "Fresh", "category": "lead", "subject": "Hello {{lead.lastName}}",
            "body": "<p>{{Lead&nbsp;-&nbsp;First Name}} {{<b>Lead - R&amp;D Notes</b>}}</p><ul><li><a "
                    "href=\"https://kylas.io\">Site</a></li></ul>"})
    sent = _writes(calls)[0][2]
    assert sent["subject"] == "Hello {{lead.lastName}}"
    assert sent["body"] == ("<p>{{lead.firstName}} {{lead.cfRdNotes}}</p><ul><li><a href=\"https://kylas.io\">Site</a>"
                            "</li></ul>")


@pytest.mark.asyncio
async def test_create_answers_already_exists_for_a_name_in_use_case_ignored():
    patcher, calls = _kylas()
    with patcher, pytest.raises(AlreadyExistsError) as error:
        await create_email_template_logic({"name": "WELCOME", "category": "lead", "subject": "Hi", "body": "Hi"})
    assert error.value.existing == {"id": 7, "name": "Welcome", "category": "lead", "active": True}
    assert _writes(calls) == []


@pytest.mark.asyncio
async def test_create_answers_already_exists_for_a_name_the_caller_cannot_see():
    patcher, _ = _kylas({("POST", "/v1/email-templates"): (400, {"errorCode": "01603011"})})
    with patcher, pytest.raises(AlreadyExistsError) as error:
        await create_email_template_logic({"name": "Hidden", "category": "lead", "subject": "Hi", "body": "Hi"})
    assert error.value.existing == {"name": "Hidden"} and "cannot see" in error.value.message


@pytest.mark.asyncio
@pytest.mark.parametrize("change, message", [
    ({"body": "Hi {{Lead - Frist Name}}"}, "body: Kylas has no variable {{Lead - Frist Name}} for this category. "
                                           "Options: {{Tenant - Company Name}}, {{Owner - First Name}}"),
    ({"body": "{{Lead - Old Field}}"}, "body: {{Lead - Old Field}} is a field that is turned off"),
    ({"subject": "{{Lead - R&D Notes}}"}, "subject: {{Lead - R&D Notes}} is a rich text field, which a subject"),
    ({"body": "Dear {{Lead - Last Name}, {if missing: <Sir>}}"}, "goes in exactly as written: give plain text"),
    ({"body": "Dear {{Lead - Last Name}, {if missing: }}"}, "goes in exactly as written: give plain text"),
    ({"name": "W"}, "name must be 2 to 255 characters"),
    ({"category": "account"}, "category must be one of"),
    ({"subject": None}, "subject is required"),
    ({"body": "   "}, "body cannot be empty"),
    ({"attachments": [{"fileName": "a.pdf"}]}, "email_template.create does not set attachments"),
])
async def test_create_checks_before_any_write(change, message):
    payload = {"name": "Fresh", "category": "lead", "subject": "Hello", "body": "Hi", **change}
    patcher, calls = _kylas()
    with patcher, pytest.raises(ValueError) as error:
        await create_email_template_logic(payload)
    assert message in str(error.value)
    assert _writes(calls) == []


SAFE_EMAIL = ('<table role="presentation" width="100%" cellpadding="0" style="background:url(\'https://x.io/bg.png\');'
              'background-position:center"><tr><td align="left" style="color:#333">'
              '<h2>Hi {{lead.firstName}}</h2><a href="https://kylas.io" target="_blank">Site</a> '
              '<a href="mailto:sales@example.com">Mail</a> <a href="tel:+911234567890">Call</a>'
              '<img src="https://x.io/logo.png" alt="Logo" width="120"></td></tr></table><p>a &lt; b, 3 < 4</p>')


@pytest.mark.asyncio
async def test_create_saves_html_richer_than_the_editors_as_its_html_block():
    patcher, calls = _kylas()
    with patcher:
        await create_email_template_logic({"name": "Fresh", "category": "lead", "subject": "Hi", "body": SAFE_EMAIL})
    assert _writes(calls)[0][2]["body"] == ('<div class="raw-html-embed">' + SAFE_EMAIL.replace("3 < 4", "3 &lt; 4")
                                            + "</div>")


WHOLE_DOCUMENT = """<!DOCTYPE html>
<html><head><meta charset="UTF-8"><title>Welcome</title>
<link href="https://fonts.googleapis.com/css?family=Inter" rel="stylesheet">
<style>/* base */ body { font-family: Arial; color: #333 } .button { color: #fff; background: #06f }
@media (max-width: 600px) { p { font-size: 14px } }</style></head>
<body><!-- header --><h2>Welcome, {{Lead - First Name}}!</h2><p><a class="button" href="https://kylas.io">Book</a></p>
</body></html>"""


@pytest.mark.asyncio
async def test_create_unwraps_a_whole_document_and_puts_its_style_inline():
    patcher, calls = _kylas()
    with patcher:
        await create_email_template_logic({"name": "Fresh", "category": "lead", "subject": "Hi",
                                           "body": WHOLE_DOCUMENT})
    assert _writes(calls)[0][2]["body"] == (
        '<div class="raw-html-embed"><div style="font-family: Arial;color: #333"><h2>Welcome, {{lead.firstName}}!</h2>'
        '<p><a class="button" href="https://kylas.io" style="color: #fff;background: #06f;">Book</a></p></div></div>')


@pytest.mark.asyncio
async def test_create_closes_what_the_html_leaves_open_and_drops_what_it_closes_twice():
    patcher, calls = _kylas()
    with patcher:
        await create_email_template_logic({"name": "Fresh", "category": "lead", "subject": "Hi",
                                           "body": "</div><p>Hi <b>there</p></b></span><p>Bye"})
    assert _writes(calls)[0][2]["body"] == "<p>Hi <b>there</b></p><p>Bye</p>"


@pytest.mark.asyncio
@pytest.mark.parametrize("body, found", [
    ("<p>Hi</p><script>alert(1)</script>", "<script>"),
    ("<SCRIPT>alert(1)</SCRIPT>", "<script>"),
    ('<img src="https://x.io/a.png" onerror="alert(1)">', "onerror="),
    ('<a href=" jav&#x61;\tscript:alert(1)">x</a>', 'href=" jav'),
    ('<img src="data:image/png;base64,AAAA">', 'src="data:image/png'),
    ('<p style="width:expression(alert(1))">x</p>', 'style="width:expression'),
    ('<p style="background:url(javascript:alert(1))">x</p>', 'style="background:url(javascript'),
    ('<div style="position:fixed;top:0;left:0">x</div>', 'style="position:fixed'),
    ('<p style="color:\\72 ed">x</p>', "style="),
    ("<style>p{color:red} /* x */ p{behavior:url(x.htc)}</style><p>x</p>", '<style> with "p{color:red}  p{behavior'),
    ("<style>@import url(https://x.io/a.css);</style><p>x</p>", '<style> with "@import'),
    ("<head><script>alert(1)</script></head><body><p>x</p></body>", "<script>"),
    ('<body onload="alert(1)"><p>x</p></body>', "onload="),
    ("<div>" * 101 + "x", "tags nested more than 100 deep"),
    ("<iframe src='https://x.io'></iframe>", "<iframe>"),
    ("<svg/onload=alert(1)>", "<svg>"),
    ("<form><input name='q'></form>", "<form>, <input>"),
    ('<a href="https://x.io" id="y" data-toggle="modal">x</a>', "id=, data-toggle="),
    ("<p>x</p><script", "a tag left open at the end"),
])
async def test_create_refuses_markup_that_is_not_safe_before_any_write(body, found):
    patcher, calls = _kylas()
    with patcher, pytest.raises(ValueError) as error:
        await create_email_template_logic({"name": "Fresh", "category": "lead", "subject": "Hi", "body": body})
    assert str(error.value).startswith("body: a template may not have ") and found in str(error.value)
    assert _writes(calls) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("body, message", [
    ("<p>" + "x" * 100_000 + "</p>", "body: at most 100000 characters; got 100007"),
    ("<p>" + "&" * 60_000 + "</p>", "body: at most 100000 characters as saved (styles inline, text escaped); got"),
    ("<style>p{font-family:" + "a" * 4_000 + "}</style>" + "<p>x</p>" * 1_000,
     "body: at most 100000 characters as saved (styles inline, text escaped); got"),
    ("<style>p{font-family:" + "a" * 50_000 + "}</style>" + "<p>x</p>" * 200,
     "body: its <style> (50015 characters) is too big to copy into its 200 tags"),
    ("<html><head><title>Hi</title></head><body> </body></html>", "body: it has nothing inside <body>"),
])
async def test_create_refuses_a_body_too_big_for_an_email_or_with_nothing_in_it(body, message):
    patcher, calls = _kylas()
    with patcher, pytest.raises(ValueError) as error:
        await create_email_template_logic({"name": "Fresh", "category": "lead", "subject": "Hi", "body": body})
    assert message in str(error.value)
    assert _writes(calls) == []


# --- email_template.update ---------------------------------------------------------------

@pytest.mark.asyncio
async def test_update_sends_the_template_as_read_with_the_change_and_its_attachments():
    patcher, calls = _kylas()
    with patcher:
        result = await update_email_template_logic({"template": "welcome", "subject": "Hello {{Lead - Last Name}}"})
    assert _writes(calls) == [("PUT", "/v1/email-templates/7", {
        "name": "Welcome", "category": "lead", "subject": "Hello {{lead.lastName}}",
        "body": "<p>Hi {{lead.firstName}, {if missing: there}},</p>", "attachments": [{"id": 31}]})]
    assert result == {"id": 7, "name": "Welcome lead", "category": "lead", "active": True}


@pytest.mark.asyncio
async def test_update_sends_a_saved_body_back_as_kylas_keeps_it():
    made_in_kylas = {**WELCOME, "body": '<figure class="image"><img src="https://x.io/a.png"></figure>'}
    patcher, calls = _kylas({("GET", "/v1/email-templates/7"): (200, made_in_kylas)})
    with patcher:
        await update_email_template_logic({"template": "Welcome", "subject": "Hello"})
    assert _writes(calls)[0][2]["body"] == made_in_kylas["body"]


@pytest.mark.asyncio
async def test_update_finds_a_template_by_id_and_renames_it():
    patcher, calls = _kylas()
    with patcher:
        await update_email_template_logic({"template": "7", "new_name": "Welcome lead"})
    assert _writes(calls)[0][2]["name"] == "Welcome lead"
    assert [path for method, path, _ in calls if method == "GET"].count("/v1/email-templates/7") == 1


@pytest.mark.asyncio
async def test_update_that_changes_nothing_sends_nothing():
    patcher, calls = _kylas()
    with patcher:
        result = await update_email_template_logic({"template": "Welcome", "subject": "Hi {{lead - first name}}",
                                                    "new_name": "Welcome"})
    assert _writes(calls) == [] and result["id"] == 7


@pytest.mark.asyncio
@pytest.mark.parametrize("payload, message", [
    ({"template": "Welcome"}, "Nothing to change: give at least one of new_name, subject, body"),
    ({"template": "Nope", "subject": "Hi"}, "template: no email template named 'Nope' (email_template.search"),
    ({"template": "99", "subject": "Hi"}, "template: no email template named '99' or with that id"),
    ({"template": "Welcome", "new_name": "Welcome back"},
     "Another email template is already named 'Welcome back' (id 8)"),
    ({"template": "Welcome", "category": "deal"}, "email_template.update does not set category"),
])
async def test_update_checks_before_any_write(payload, message):
    patcher, calls = _kylas()
    with patcher, pytest.raises(ValueError) as error:
        await update_email_template_logic(payload)
    assert message in str(error.value)
    assert _writes(calls) == []


@pytest.mark.asyncio
async def test_update_to_a_name_kylas_says_another_user_has_is_refused_clearly():
    patcher, _ = _kylas({("PUT", "/v1/email-templates/7"): (400, {"errorCode": "01603011"})})
    with patcher, pytest.raises(ValueError) as error:
        await update_email_template_logic({"template": "Welcome", "new_name": "Welcome lead"})
    assert str(error.value) == ("Another user's email template is already named 'Welcome lead', one the caller "
                                "cannot see: choose another name")


@pytest.mark.asyncio
async def test_update_names_a_saved_variable_kylas_no_longer_has():
    gone = {**WELCOME, "body": "<p>{{lead.cfGone}}</p>"}
    patcher, calls = _kylas({("GET", "/v1/email-templates/7"): (200, gone)})
    with patcher, pytest.raises(ValueError) as error:
        await update_email_template_logic({"template": "Welcome", "subject": "Hello"})
    assert "body: Kylas has no variable {{lead.cfGone}}" in str(error.value)
    assert "It is in the template's saved body: give a body without it." in str(error.value)
    assert _writes(calls) == []


# --- email_template.set_active -----------------------------------------------------------

@pytest.mark.asyncio
async def test_turning_off_names_the_workflows_that_send_the_template():
    patcher, calls = _kylas()
    with patcher:
        result = await set_email_template_active_logic({"template": "Welcome", "active": False})
    assert [(method, path) for method, path, _ in calls] == [
        ("POST", SEARCH), ("GET", "/v1/workflows/email/7/list"), ("POST", "/v1/email-templates/7/deactivate")]
    assert result == {"id": 7, "name": "Welcome", "category": "lead", "active": False,
                      "used_by_workflows": ["Lead nurture"]}


@pytest.mark.asyncio
async def test_turning_on_reads_no_workflows():
    patcher, calls = _kylas()
    with patcher:
        result = await set_email_template_active_logic({"template": "Welcome back", "active": "true"})
    assert _writes(calls) == [("POST", "/v1/email-templates/8/activate", None)]
    assert result == {"id": 8, "name": "Welcome back", "category": "lead", "active": True}


@pytest.mark.asyncio
async def test_set_active_leaves_a_template_already_so():
    patcher, calls = _kylas()
    with patcher:
        result = await set_email_template_active_logic({"template": "Welcome", "active": True})
    assert _writes(calls) == [] and result["active"] is True
    with pytest.raises(ValueError, match="active is required"):
        await set_email_template_active_logic({"template": "Welcome"})


# --- through the generic tools ------------------------------------------------------------

def test_list_tool_shows_the_email_template_ids():
    results = json.loads(list_tool(bucket="email_template"))["results"]
    assert {(r["id"], r["intent"]) for r in results} == {
        ("email_template.variables", "variables"), ("email_template.search", "search"),
        ("email_template.create", "create"), ("email_template.update", "update"),
        ("email_template.set_active", "set_active")}


@pytest.mark.asyncio
async def test_build_payload_gives_each_email_template_id_its_own_schema():
    variables = json.loads(await build_payload("email_template.variables"))
    create = json.loads(await build_payload("email_template.create"))
    update = json.loads(await build_payload("email_template.update"))["schema"]
    search = json.loads(await build_payload("email_template.search"))["schema"]
    active = json.loads(await build_payload("email_template.set_active"))["schema"]
    assert variables["read_only"] is True and variables["schema"]["required"] == ["category"]
    assert create["read_only"] is False and create["schema"]["required"] == ["name", "category", "subject", "body"]
    assert set(update["properties"]) == {"template", "new_name", "subject", "body"}
    assert update["required"] == ["template"]
    assert set(search["properties"]) == {"text", "category", "active", "page"} and not search.get("required")
    assert active["required"] == ["template", "active"]


@pytest.mark.asyncio
async def test_execute_request_answers_already_exists_with_the_existing_template():
    patcher, _ = _kylas()
    with patcher:
        result = json.loads(await execute_request(
            "email_template.create", {"name": "Welcome", "category": "lead", "subject": "Hi", "body": "Hi"}))
    assert result["ok"] is False and result["error"]["code"] == "ALREADY_EXISTS"
    assert result["error"]["existing"]["id"] == 7


@pytest.mark.asyncio
async def test_execute_request_sends_email_template_search_to_the_template_search():
    patcher, calls = _kylas()
    with patcher:
        result = json.loads(await execute_request("email_template.search", {"category": "lead"}))
    assert result["ok"] is True and result["data"]["templates"][0]["name"] == "Welcome"
    assert [path for _, path, _ in calls] == [SEARCH]


@pytest.mark.parametrize("endpoint_id", ["email_template.variables", "email_template.search", "email_template.create",
                                         "email_template.update", "email_template.set_active"])
def test_an_email_template_gets_no_record_link_and_has_its_schema(endpoint_id):
    text = json.dumps({"ok": True, "status": 200, "data": {"id": 7, "name": "Welcome"}})
    assert links_for(endpoint_id, tools._REGISTRY[endpoint_id], {}, text) == []
    assert tools._REGISTRY_ID_TO_META_TOOL[endpoint_id] in tools._ORIGINAL_TOOL_PARAMETERS
