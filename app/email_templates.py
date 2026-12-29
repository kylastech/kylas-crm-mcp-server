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
as the editor writes them. HTML is read and rebuilt from what was read, so what is saved is what was
checked. A whole document is fine: only what goes inside <body> is kept, with the <body>'s own style
(<head>, comments and declarations are dropped), and <style> rules are put inline, as the editor
does on save (a <style> left in would restyle the page a template is shown in). The markup must be
safe wherever Kylas shows a template: the tags and attributes Kylas's own template preview keeps,
links to http(s), mailto or tel, images from http(s), CSS that neither runs nor loads code nor
leaves the template's box, nesting at most 100 deep, at most 100000 characters. Anything else is
refused, naming it. Kylas's editor keeps only what it makes itself (paragraphs, h2-h4, bold,
italic, lists, links, images, plain tables); a body with more is saved as the editor's HTML block
(raw-html-embed), which the editor keeps as written and edits as HTML.

Kylas's update keeps only the attachments it is sent, so an update sends the template's own back;
these tools add none (Kylas's form uploads them as files).

The *_logic functions take execute_request's payload and return a compact dict; errors are raised
as in app.fields.
"""
import asyncio
import html
import json
import re
from html.parser import HTMLParser
from typing import Any, Dict, List, Optional

import css_inline

from app.client import KylasAPIError
from app.config_write import (READ_HINTS, WRITE_HINTS, AlreadyExistsError, call, choices, flag, listing, norm,
                               only, page_number, read, text)
from app.server import mcp

_TEMPLATES = "/v1/email-templates"
_CATEGORIES = ("lead", "contact", "deal", "call_log", "meeting", "task")
_NAME = (2, 255)
_INLINER = css_inline.CSSInliner(load_remote_stylesheets=False)  # never fetches a URL

# {{name}} or {{name}, {if missing: text}}, spaced as anyone types it
_VARIABLE = re.compile(r"\{\{([^{}]*)\}(?:\s*,\s*\{\s*if missing\s*:([^{}]*)\})?\}", re.IGNORECASE)
_TAG = re.compile(r"<[a-zA-Z!/][^<>]*>")  # [^<>]: each try stops at the next < (linear)

# What Kylas's own template preview keeps (sd-ui's email sanitizer) less <style>, with the editor's
# s, sub, sup: nothing that runs, frames, forms, event handlers.
_SAFE_TAGS = frozenset(("a", "b", "blockquote", "br", "code", "col", "colgroup", "div", "em", "font", "h1", "h2",
                        "h3", "h4", "h5", "h6", "hr", "i", "img", "li", "ol", "p", "pre", "s", "span", "strong",
                        "sub", "sup", "table", "tbody", "td", "tfoot", "th", "thead", "tr", "u", "ul"))
# CSS that runs code, loads it from elsewhere, hides from this check (escapes, comments) or lifts the
# template out of its box onto the page around it.
_UNSAFE_STYLE = re.compile(r"expression\s*\(|javascript:|behavior\s*:|-moz-binding|@import|\\|/\*"
                           r"|(?<![\w-])position\s*:|url\s*\((?!\s*['\"]?https?:)", re.IGNORECASE)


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


def _paragraphs(text: str) -> str:
    """Plain text as the editor writes it: its paragraphs as <p>, its other line breaks as <br>."""
    return "".join("<p>" + "<br>".join(html.escape(line.strip(), quote=False) for line in paragraph.splitlines())
                   + "</p>" for paragraph in re.split(r"\n\s*\n", text))


def _attribute(value: str) -> str:
    """value written inside "...": quotes ' left as typed."""
    return html.escape(value, quote=False).replace('"', "&quot;")


class _Body(HTMLParser):
    """Reads an HTML body and rebuilds, from what it read, what goes inside <body>: tags closed in
    order; <head>, <title>, <meta>, <link>, comments and declarations dropped; <style> rules kept
    apart (css). Notes the markup that is not safe to save (found: in order, once each) and whether
    any is beyond what Kylas's editor keeps (rich)."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.parts: List[str] = []
        self.found: Dict[str, None] = {}
        self.rich = False
        self.style = ""  # the <body>'s own
        self.css: List[str] = []
        self.tags = 0  # kept
        self.open: List[str] = []
        self._hidden = 0  # inside <head> or <title>: read, not kept
        self._in_style = False

    def _checked(self, attrs: List[Any]) -> Dict[str, str]:
        kept: Dict[str, str] = {}
        for name, value in attrs:
            value = value or ""
            schemes = ("http:", "https:", "mailto:", "tel:") if name == "href" else ("http:", "https:")
            if name not in {"align", "alt", "aria-label", "bgcolor", "border", "cellpadding", "cellspacing", "class",
                            "color", "colspan", "dir", "height", "href", "rel", "role", "rowspan", "src", "style",
                            "target", "title", "valign", "width"}:  # as Kylas's template preview, less id, data-*
                self.found[f"{name}="] = None
            elif name in ("href", "src") and not re.sub(r"[\x00-\x20]", "", value).lower().startswith(schemes):
                self.found[f'{name}="{value[:50]}"'] = None  # browsers skip spaces and controls in a scheme
            elif name == "style" and _UNSAFE_STYLE.search(value):
                self.found[f'style="{value[:50]}"'] = None
            kept.setdefault(name, value)  # as browsers do, the first of a repeated attribute
        return kept

    def handle_starttag(self, tag: str, attrs: List[Any]) -> None:
        if tag in ("html", "head", "title", "meta", "link"):
            self._hidden += tag in ("head", "title")
        elif tag == "body":
            self._hidden = 0
            self.style = self._checked(attrs).get("style", "")
        elif tag == "style":
            self._in_style = True
        elif tag not in _SAFE_TAGS:
            self.found[f"<{tag}>"] = None
        else:
            kept = self._checked(attrs)
            if self._hidden:
                return
            # Kylas's editor (CKEditor, no general HTML support) drops what it does not make itself when a
            # template is opened: a body with more is saved as its HTML block (raw-html-embed), kept as written.
            self.rich = (self.rich or any(name not in ("alt", "href", "rel", "src", "target") for name in kept)
                         or tag not in {"a", "b", "blockquote", "br", "em", "h2", "h3", "h4", "i", "img", "li", "ol",
                                        "p", "s", "strong", "sub", "sup", "table", "tbody", "td", "th", "thead",
                                        "tr", "u", "ul"})
            self.tags += 1
            if tag not in ("br", "col", "hr", "img"):  # the safe tags with no end tag
                self.open.append(tag)
                if len(self.open) > 100:
                    self.found["tags nested more than 100 deep"] = None
            self.parts.append(f"<{tag}" + "".join(f' {name}="{_attribute(value)}"' for name, value in kept.items())
                              + ">")

    def handle_endtag(self, tag: str) -> None:
        if tag in ("head", "title"):
            self._hidden = max(self._hidden - 1, 0)
        elif tag == "style":
            self._in_style = False
        elif tag not in _SAFE_TAGS and tag not in ("html", "body", "meta", "link"):
            self.found[f"<{tag}>"] = None
        elif not self._hidden and tag in self.open:  # closes it and any opened in it; else dropped
            while True:
                closed = self.open.pop()
                self.parts.append(f"</{closed}>")
                if closed == tag:
                    break

    def handle_data(self, data: str) -> None:
        if self._in_style:
            self.css.append(data)
        elif not self._hidden:
            self.parts.append(html.escape(data, quote=False))

    def html(self) -> str:
        """What was kept, with the tags still open closed."""
        return "".join(self.parts + [f"</{tag}>" for tag in reversed(self.open)]).strip()


def _read(value: str) -> _Body:
    """value read through to the end."""
    reader = _Body()
    reader.feed(value)
    reader.close()
    return reader


def _stylesheet(chunks: List[str]) -> str:
    """The <style> rules without their comments (found with str.find: linear, whatever the text)."""
    css, kept, start = "".join(chunks), [], 0
    while (opening := css.find("/*", start)) != -1:
        kept.append(css[start:opening])
        closing = css.find("*/", opening + 2)
        start = len(css) if closing == -1 else closing + 2
    return "".join(kept) + css[start:]


def _body(value: str) -> str:
    """The body as Kylas keeps it: plain text as paragraphs; HTML rebuilt from what is read, refused
    when any of it is not safe, <style> rules put inline (as Kylas's editor does on save), and saved
    as the editor's HTML block when the editor would not keep it."""
    if not _TAG.search(value):
        return _paragraphs(value)
    reader = _read(value)
    if re.search(r"<[a-zA-Z!/?]", value[value.rfind(">") + 1:]):  # a tag the body ends in before closing it
        reader.found["a tag left open at the end"] = None
    css = _stylesheet(reader.css)
    if unsafe := _UNSAFE_STYLE.search(css):
        reader.found[f'<style> with "{css[max(unsafe.start() - 20, 0):unsafe.end() + 20].strip()}"'] = None
    if reader.found:
        raise ValueError(f"body: a template may not have {', '.join(reader.found)}. Give the email's HTML (a whole "
                         "document is fine), with links to http(s), mailto or tel and images from http(s).")
    if css.strip():
        # Inlining copies a rule into each tag it matches: bounded before, so it cannot blow up.
        if len(css) * reader.tags > 5_000_000:
            raise ValueError(f"body: its <style> ({len(css)} characters) is too big to copy into its {reader.tags} "
                             "tags; give fewer rules, or style the tags inline")
        document = (f"<html><head><style>{css}</style></head><body style=\"{_attribute(reader.style)}\">"
                    f"{reader.html()}</body></html>")  # balanced and at most 100 deep, as css_inline needs
        try:
            reader = _read(_INLINER.inline(document))  # read again: what is saved is what was checked
        except css_inline.InlineError as error:
            raise ValueError(f"body: its <style> could not be put inline: {error}") from None
        if reader.found:
            raise ValueError(f"body: with its <style> inline it has {', '.join(reader.found)}")
    body = reader.html()
    if not body:
        raise ValueError("body: it has nothing inside <body>")
    if reader.style:
        body = f'<div style="{_attribute(reader.style)}">{body}</div>'
    if reader.style or reader.rich:
        body = f'<div class="raw-html-embed">{body}</div>'
    if len(body) > 100_000:
        raise ValueError(f"body: at most 100000 characters as saved (styles inline, text escaped); got {len(body)}")
    return body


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
        if len(value) > 100_000:  # before anything reads it; Gmail cuts longer emails off
            raise ValueError(f"{key}: at most 100000 characters; got {len(value)}")
        value = _kylas_text(value, variables, key, given=True, subject=key == "subject")
        texts[key] = _body(value) if key == "body" else value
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
    by_id = str(wanted).strip().isdigit()
    missing = (f"{key}: no email template named {wanted!r}{' or with that id' if by_id else ''} "
               "(email_template.search finds them)")
    if by_id:
        template = await read(f"{_TEMPLATES}/{str(wanted).strip()}", "Read email template", missing)
        if template.get("id"):
            return template
    raise ValueError(missing)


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
    reading = asyncio.sleep(0, result=found) if "body" in found else \
        call("GET", f"{_TEMPLATES}/{found.get('id')}", "Read email template")  # found by id: read already
    template, clash = await asyncio.gather(reading, _named(new_name) if new_name else asyncio.sleep(0))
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
    try:
        saved = await call("PUT", f"{_TEMPLATES}/{template.get('id')}", "Update email template", body)
    except KylasAPIError as error:
        if new_name and _code(error) == "01603011":  # the name is taken by a template the caller cannot see
            raise ValueError(f"Another user's email template is already named {new_name!r}, one the caller "
                             "cannot see: choose another name") from error
        raise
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
