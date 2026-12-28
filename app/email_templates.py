"""Email templates: the variables they take; find them, create them, change them, turn them on or
off (/v1/email-templates, sd-emails).

A template is for one category (lead, contact, deal, call_log, meeting, task), fixed once it is
created, and has a name (unique in the tenant, case ignored), a subject and an HTML body. Subject
and body take the category's variables (GET /v2/email-templates/variables): {{Lead - First Name}},
or with the text put in when the record has no value, {{Lead - First Name}, {if missing: there}}.
Kylas checks every variable on save and keeps it as {{entity.internalName}}; one it does not have
refuses the whole save without saying which. So the server checks them first, naming one Kylas does
not have with the closest it does, and sends each in Kylas's own form, which no spelling of a label,
spacing or HTML inside it can break.

A body with no HTML tags is plain text: its paragraphs become <p> and its other line breaks <br>,
as the editor writes them. Kylas's update keeps only the attachments it is sent, so an update sends
the template's own back; these tools add none (Kylas's form uploads them as files).

The *_logic functions take execute_request's payload and return a compact dict; errors are raised
as in app.fields.
"""
import asyncio
import html
import json
import re
from typing import Any, Dict, List, Optional

from app.client import KylasAPIError
from app.config_write import (READ_HINTS, WRITE_HINTS, AlreadyExistsError, call, choices, flag, listing, norm,
                               only, page_number, text)
from app.server import mcp

_TEMPLATES = "/v1/email-templates"
_CATEGORIES = ("lead", "contact", "deal", "call_log", "meeting", "task")
_NAME = (2, 255)

# {{name}} or {{name}, {if missing: text}}, spaced as anyone types it
_VARIABLE = re.compile(r"\{\{([^{}]*)\}(?:\s*,\s*\{\s*if missing\s*:([^{}]*)\})?\}", re.IGNORECASE)
_TAG = re.compile(r"<[a-zA-Z!/][^>]*>")


def _category(value: Any) -> str:
    wanted = norm(value).replace(" ", "_")
    if wanted not in _CATEGORIES:
        raise ValueError(f"category must be one of {', '.join(_CATEGORIES)}; got {value!r}")
    return wanted


def _summary(template: Dict[str, Any]) -> Dict[str, Any]:
    return {"id": template.get("id"), "name": template.get("name"), "category": template.get("category"),
            "active": template.get("status") != "Inactive"}


# --- variables ---------------------------------------------------------------------------

async def _variables(category: str) -> List[Dict[str, Any]]:
    """The category's variables, on and off: the record's fields, the tenant's, and the user fields
    of each user on the record (its owner, who created it, ...)."""
    data = await call("GET", f"/v2/email-templates/variables?category={category}", "Read template variables")
    found = data.get("variables") if isinstance(data, dict) else None
    return [variable for variable in found or [] if isinstance(variable, dict)]


def _shown(variable: Dict[str, Any]) -> str:
    return "{{" + str(variable.get("displayName")) + "}}"


def _kylas_text(value: str, variables: List[Dict[str, Any]], key: str, given: bool, subject: bool = False) -> str:
    """value with each variable in Kylas's own form. One Kylas does not have is refused; so, in what
    the caller gives (given), are a turned-off field, a rich text one in the subject and a fallback
    that is empty or has < > (it goes in exactly as written)."""
    by_name: Dict[str, Dict[str, Any]] = {}
    for variable in variables:
        by_name[norm(variable.get("displayName"))] = variable
        by_name[norm(f"{variable.get('entity')}.{variable.get('internalName')}")] = variable

    def kylas_form(match: re.Match) -> str:
        wanted = " ".join(html.unescape(_TAG.sub("", match.group(1))).split())
        variable = by_name.get(norm(wanted))
        if variable is None:
            names = [_shown(v) for v in variables if v.get("active") is not False]
            saved = "" if given else f" It is in the template's saved {key}: give a {key} without it."
            raise ValueError(f"{key}: Kylas has no variable {{{{{wanted}}}}} for this category. "
                             f"{choices('{{' + wanted + '}}', names)}{saved}")
        if given and variable.get("active") is False:
            raise ValueError(f"{key}: {_shown(variable)} is a field that is turned off")
        if given and subject and variable.get("type") == "RICH_TEXT":
            raise ValueError(f"{key}: {_shown(variable)} is a rich text field, which a subject cannot show")
        name = f"{variable.get('entity')}.{variable.get('internalName')}"
        if match.group(2) is None:
            return "{{" + name + "}}"
        fallback = match.group(2).strip()
        if given and (not fallback or "<" in fallback or ">" in fallback):
            raise ValueError(f"{key}: the text after 'if missing:' in {_shown(variable)} goes in exactly as "
                             "written: give plain text, without < >")
        return "{{" + name + "}, {if missing: " + fallback + "}}"

    return _VARIABLE.sub(kylas_form, value)


def _html(body: str) -> str:
    """The body as HTML: as given when it has tags, else its paragraphs as the editor writes them."""
    if _TAG.search(body):
        return body
    return "".join("<p>" + "<br>".join(html.escape(line.strip(), quote=False) for line in paragraph.splitlines())
                   + "</p>" for paragraph in re.split(r"\n\s*\n", body))


def _texts(payload: Dict[str, Any], variables: List[Dict[str, Any]],
           template: Optional[Dict[str, Any]] = None) -> Dict[str, str]:
    """subject and body as Kylas takes them: as the caller gives them, checked, or the template's own."""
    texts: Dict[str, str] = {}
    for key in ("subject", "body"):
        if payload.get(key) is None:
            if template is None:
                raise ValueError(f"{key} is required")
            texts[key] = _kylas_text(str(template.get(key) or ""), variables, key, given=False)
            continue
        value = str(payload[key]).strip() if key == "body" else " ".join(str(payload[key]).split())
        if not value:
            raise ValueError(f"{key} cannot be empty")
        value = _kylas_text(value, variables, key, given=True, subject=key == "subject")
        texts[key] = _html(value) if key == "body" else value
    return texts


# --- finding templates -------------------------------------------------------------------

def _rule(field: str, operator: str, value: Any) -> Dict[str, Any]:
    return {"field": field, "operator": operator, "value": value}


async def _search(rules: List[Dict[str, Any]], page: int) -> Dict[str, Any]:
    """One page (50, by name) of sd-emails' template search, which counts pages from 1."""
    data = await call("POST", f"{_TEMPLATES}/search?sort=name,asc&page={page + 1}&size=50", "Search email templates",
                      {"jsonRule": {"rules": rules}})
    return data if isinstance(data, dict) else {}


async def _named(name: str) -> Optional[Dict[str, Any]]:
    """The template with this name (case and spacing ignored), on or off, as the search lists it."""
    found = await _search([_rule("name", "begins_with", name)], 0)
    return next((template for template in found.get("content") or []
                 if isinstance(template, dict) and norm(template.get("name")) == norm(name)), None)


async def _find(wanted: Any, key: str) -> Dict[str, Any]:
    """The template named wanted, or with id wanted."""
    if isinstance(wanted, bool) or not norm(wanted):
        raise ValueError(f"{key} takes an email template's name or id")
    named = await _named(" ".join(str(wanted).split()))
    if named:
        return named
    if str(wanted).strip().isdigit():
        template = await call("GET", f"{_TEMPLATES}/{str(wanted).strip()}", "Read email template")
        if isinstance(template, dict) and template.get("id"):
            return template
    raise ValueError(f"{key}: no email template named {wanted!r} (email_template.search finds them)")


def _code(error: KylasAPIError) -> Optional[str]:
    try:
        return str(json.loads(error.response_body or "").get("errorCode"))
    except (ValueError, AttributeError):
        return None


# --- email_template.variables / email_template.search ------------------------------------

async def email_template_variables_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    only(payload, ("category",), "email_template.variables")
    category = _category(payload.get("category"))
    on = [variable for variable in await _variables(category) if variable.get("active") is not False]
    answer: Dict[str, Any] = {"category": category, "count": len(on), "variables": [_shown(v) for v in on]}
    rich = [_shown(variable) for variable in on if variable.get("type") == "RICH_TEXT"]
    if rich:
        answer["not_in_subject"] = rich
    return answer


async def search_email_templates_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    only(payload, ("text", "category", "active", "page"), "email_template.search")
    page = page_number(payload)
    active = flag(payload, "active")
    rules: List[Dict[str, Any]] = []
    if payload.get("text") is not None:
        rules.append(_rule("name", "begins_with", text(payload["text"], "text", (1, 255))))
    if payload.get("category") is not None:
        rules.append(_rule("category", "equal", _category(payload["category"])))
    if active is not None:
        rules.append(_rule("active", "equal", active))
    data = await _search(rules, page)
    templates = [_summary(template) for template in data.get("content") or [] if isinstance(template, dict)]
    return listing("templates", templates, data, page)


# --- email_template.create / email_template.update / email_template.set_active -----------

async def create_email_template_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    only(payload, ("name", "category", "subject", "body"), "email_template.create")
    name = text(payload.get("name"), "name", _NAME)
    category = _category(payload.get("category"))
    taken, variables = await asyncio.gather(_named(name), _variables(category))
    if taken:
        raise AlreadyExistsError(
            f"An email template named {taken.get('name')!r} already exists (id {taken.get('id')}). "
            "Use it, or change it with email_template.update.", _summary(taken))
    body = {"name": name, "category": category, **_texts(payload, variables)}
    try:
        created = await call("POST", _TEMPLATES, "Create email template", body)
    except KylasAPIError as error:
        if _code(error) == "01603011":  # the name is taken by a template the caller cannot see
            raise AlreadyExistsError(f"Another user's email template is already named {name!r}, one the caller "
                                     "cannot see: choose another name.", {"name": name}) from error
        raise
    return {"id": created.get("id") if isinstance(created, dict) else None, "name": name, "category": category,
            "active": True}


async def update_email_template_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    only(payload, ("template", "new_name", "subject", "body"), "email_template.update")
    if all(payload.get(key) is None for key in ("new_name", "subject", "body")):
        raise ValueError("Nothing to change: give at least one of new_name, subject, body")
    new_name = text(payload["new_name"], "new_name", _NAME) if payload.get("new_name") is not None else None
    found = await _find(payload.get("template"), "template")
    read = asyncio.sleep(0, result=found) if "body" in found else \
        call("GET", f"{_TEMPLATES}/{found.get('id')}", "Read email template")  # found by id: read already
    template, clash = await asyncio.gather(read, _named(new_name) if new_name else asyncio.sleep(0))
    template = template if isinstance(template, dict) else found
    if clash and clash.get("id") != template.get("id"):
        raise ValueError(f"Another email template is already named {clash.get('name')!r} (id {clash.get('id')})")
    variables = await _variables(template.get("category"))

    # Kylas takes the whole template on update: name, category, subject and body, as read with the changes.
    body = {"name": new_name or template.get("name"), "category": template.get("category"),
            **_texts(payload, variables, template)}
    if body == {"name": template.get("name"), "category": template.get("category"),
                **_texts({}, variables, template)}:
        return _summary(template)  # nothing changes: no call
    body["attachments"] = [{"id": attachment["id"]} for attachment in template.get("attachments") or []
                           if isinstance(attachment, dict) and attachment.get("id")]  # Kylas deletes any not sent
    saved = await call("PUT", f"{_TEMPLATES}/{template.get('id')}", "Update email template", body)
    return _summary(saved if isinstance(saved, dict) and saved.get("id") else {**template, **body})


async def set_email_template_active_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    only(payload, ("template", "active"), "email_template.set_active")
    active = flag(payload, "active")
    if active is None:
        raise ValueError("active is required: true turns the template on, false turns it off")
    summary = _summary(await _find(payload.get("template"), "template"))
    if summary["active"] == active:
        return summary  # already so: no call
    # Kylas's page names the workflows that send the template before it is turned off.
    workflows = [] if active else await call("GET", f"/v1/workflows/email/{summary['id']}/list",
                                             "Read the workflows sending the template")
    await call("POST", f"{_TEMPLATES}/{summary['id']}/{'activate' if active else 'deactivate'}",
               f"Turn email template {'on' if active else 'off'}")
    summary["active"] = active
    if isinstance(workflows, list) and workflows:
        summary["used_by_workflows"] = [str(name) for name in workflows]
    return summary


# ---------------------------------------------------------------------------
# Hidden tools: their parameters are the email_template.* input schemas
# ---------------------------------------------------------------------------

@mcp.tool(annotations=READ_HINTS)
async def list_email_template_variables(category: str) -> str:
    """The variables an email template of a category can use. See the email_template.variables usage notes."""
    return json.dumps(await email_template_variables_logic({"category": category}))


@mcp.tool(annotations=READ_HINTS)
async def search_email_templates(text: Optional[str] = None, category: Optional[str] = None,
                                 active: Optional[bool] = None, page: int = 0) -> str:
    """Find email templates by name, category, on or off. See the email_template.search usage notes."""
    return json.dumps(await search_email_templates_logic(
        {"text": text, "category": category, "active": active, "page": page}))


@mcp.tool(annotations=WRITE_HINTS)
async def create_email_template(name: str, category: str, subject: str, body: str) -> str:
    """Create an email template. See the email_template.create usage notes."""
    return json.dumps(await create_email_template_logic(
        {"name": name, "category": category, "subject": subject, "body": body}))


@mcp.tool(annotations={**WRITE_HINTS, "destructiveHint": True, "idempotentHint": True})
async def update_email_template(template: str, new_name: Optional[str] = None, subject: Optional[str] = None,
                                body: Optional[str] = None) -> str:
    """Rename an email template or change its subject or body. See the email_template.update usage notes."""
    return json.dumps(await update_email_template_logic(
        {"template": template, "new_name": new_name, "subject": subject, "body": body}))


@mcp.tool(annotations={**WRITE_HINTS, "destructiveHint": True, "idempotentHint": True})
async def set_email_template_active(template: str, active: bool) -> str:
    """Turn an email template on or off. See the email_template.set_active usage notes."""
    return json.dumps(await set_email_template_active_logic({"template": template, "active": active}))
