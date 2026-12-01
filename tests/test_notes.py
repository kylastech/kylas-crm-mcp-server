"""note.search: one generic search over every note store (SD-32496 contracts)."""
import json
from datetime import datetime
from unittest.mock import AsyncMock, MagicMock, patch
from zoneinfo import ZoneInfo

import httpx
import pytest

from app.entities import _note_html_to_text, _note_relative, _note_utc, search_notes_logic
from app.tools import build_payload, execute_request

CALL = "/v1/call-logs/notes/related/search"
MEETING = "/v1/meetings/notes/related/search"
TASK = "/v1/notes/tasks/related/search"
TASK_BY_ID = "/v1/notes/search/task"
LEAD, DEAL, CONTACT, COMPANY = (f"/v1/notes/search/{t}" for t in ("lead", "deal", "contact", "company"))
MATCH_ALL = [{"id": "createdAt", "field": "createdAt", "type": "date", "operator": "is_not_null", "value": None}]


def _response(body, status=200):
    r = MagicMock()
    r.status_code = status
    r.json.return_value = body
    r.text = json.dumps(body)
    r.raise_for_status = MagicMock()
    if status >= 400:  # as httpx does
        r.raise_for_status.side_effect = httpx.HTTPStatusError("error", request=MagicMock(), response=r)
    return r


class FakeKylas:
    """Answers POSTs by path (a body, or an int status; unknown path = 404); records every call."""

    def __init__(self, routes):
        self.routes = routes
        self.calls = []
        self.client = AsyncMock()
        self.client.post.side_effect = self._answer
        self.client.get.side_effect = lambda path, **kw: pytest.fail(f"unexpected GET {path}")
        self.client.__aenter__.return_value = self.client
        self.client.__aexit__.return_value = None

    def _answer(self, path, **kw):
        self.calls.append((path, kw))
        body = self.routes.get(path)
        if body is None:
            return _response({"status": "NOT_FOUND"}, 404)
        if isinstance(body, int):
            return _response({"error": "x"}, body)
        return _response(body)

    def call(self, path):
        return next(kw for p, kw in self.calls if p == path)

    @property
    def paths(self):
        return sorted(p for p, _ in self.calls)


CALL_PAGE = {"content": [{"id": 7, "description": "<div>Call note</div>", "createdAt": "2026-11-23T05:20:40.478Z",
                          "createdBy": {"id": 21, "name": "Kireeti"}, "callId": 3,
                          "relations": [{"entityId": 3, "entityType": "CALL"}]}],
             "page": {"no": 1, "size": 10}, "totalElements": 16, "totalPages": 2}
MEETING_PAGE = {"content": [{"id": 8, "description": "<div>Meeting note</div>", "createdAt": "2026-11-20T07:39:10.081Z",
                             "createdBy": {"id": 33, "name": "Geeta"}, "meetingId": 4}],
                "totalElements": 1, "totalPages": 1}
TASK_PAGE = {"content": [{"id": 9, "description": "<div>Hi &amp; bye</div>", "createdAt": 1795073882853, "createdBy": 21,
                          "sourceEntity": "TASK", "sourceEntityId": 5, "entityId": 5, "mentions": []}],
             "metaData": {"idNameStore": {"createdBy": {"21": "Kireeti"}}}, "totalElements": 1, "totalPages": 1}
LEAD_PAGE = {"content": [{"id": 11, "description": "<p>Lead note</p>", "createdAt": 1795073882853, "createdBy": 33,
                          "ownerId": 33, "entityId": 42}],
             "metaData": {"idNameStore": {"createdBy": {"33": "Geeta"}}}, "totalElements": 1, "totalPages": 1}
EMPTY = {"content": [], "totalElements": 0, "totalPages": 0}
ALL = {CALL: CALL_PAGE, MEETING: MEETING_PAGE, TASK: TASK_PAGE, LEAD: LEAD_PAGE, DEAL: EMPTY, CONTACT: EMPTY,
       COMPANY: EMPTY}


async def _run(routes, payload):
    fake = FakeKylas(routes)
    with patch("app.entities.get_client", return_value=fake.client):
        result = await search_notes_logic(payload)
    return result, fake


def _rules(fake, path):
    return fake.call(path)["json"]["jsonRule"]["rules"]


def _r(field, rtype, operator, value):
    return {"id": field, "field": field, "type": rtype, "operator": operator, "value": value}


# --- routing -----------------------------------------------------------------

@pytest.mark.asyncio
async def test_one_call_one_endpoint_for_a_lead_and_each_linked_type():
    result, fake = await _run(ALL, {"entity_type": "lead", "entity_id": 42})
    assert fake.paths == [LEAD]  # its own notes only; linked types are separate calls
    assert _rules(fake, LEAD) == [_r("entityId", "long", "in", [42])]
    assert fake.call(LEAD)["params"] == {"page": 0, "size": 10, "sort": "createdAt,desc"}
    assert result == {"type": "lead", "entity": {"type": "lead", "id": 42}, "page": 0, "total": 1, "hasMore": False,
                      "notes": [{"id": 11, "text": "Lead note", "by": {"id": 33, "name": "Geeta"},
                                 "at": "2026-11-19T07:38:02.853Z", "on": 42}]}
    for store, path, base in (("task", TASK, 0), ("meeting", MEETING, 1), ("call_log", CALL, 1)):
        result, fake = await _run(ALL, {"entity_type": "lead", "entity_id": 42, "written_on": store})
        assert fake.paths == [path] and fake.call(path)["params"]["page"] == base
        assert _rules(fake, path) == [_r("entityType", "string", "equal", "LEAD"), _r("entityId", "long", "equal", 42)]
        assert result["type"] == store
    result, _ = await _run(ALL, {"entity_type": "lead", "entity_id": 42, "written_on": "call_log"})
    assert result["total"] == 16 and result["hasMore"] is True
    assert result["notes"] == [{"id": 7, "text": "Call note", "by": {"id": 21, "name": "Kireeti"},
                                "at": "2026-11-23T05:20:40.478Z", "on": 3}]


@pytest.mark.asyncio
async def test_nothing_scoped_calls_nothing_and_asks_the_user():
    for payload in ({}, {"created_by": 7, "date_range": "today"}):
        result, fake = await _run(ALL, payload)
        assert fake.calls == []
        assert result["needs_scope"] is True and result["options"] == list(
            ("lead", "deal", "contact", "company", "task", "meeting", "call_log"))


@pytest.mark.asyncio
@pytest.mark.parametrize("written_on", ["all", "ALL", ["lead", "deal"], "lead,deal"])
async def test_all_or_several_types_in_one_call_is_refused(written_on):
    fake = FakeKylas(ALL)
    with patch("app.entities.get_client", return_value=fake.client):
        with pytest.raises(ValueError, match="once per type"):
            await search_notes_logic({"written_on": written_on})
    assert fake.calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize("store,path", [("lead", LEAD), ("deal", DEAL), ("contact", CONTACT), ("company", COMPANY),
                                        ("task", TASK), ("meeting", MEETING), ("call_log", CALL)])
async def test_each_type_alone_never_sends_empty_rules(store, path):
    result, fake = await _run(ALL, {"written_on": [store]})
    assert fake.paths == [path]
    assert _rules(fake, path) == MATCH_ALL  # every note search rejects an empty rule list (400 / 422)
    assert result["type"] == store


@pytest.mark.asyncio
async def test_page_is_passed_in_each_service_base():
    result, fake = await _run(ALL, {"written_on": "call_log", "page": 1})
    assert fake.call(CALL)["params"]["page"] == 2
    assert {k: result[k] for k in ("type", "page", "total", "hasMore")} == \
        {"type": "call_log", "page": 1, "total": 16, "hasMore": False}  # page 1 of 2 is the last


@pytest.mark.asyncio
async def test_record_type_without_id_searches_that_type():
    _, fake = await _run(ALL, {"entity_type": "deal", "created_by": 7})
    assert fake.paths == [DEAL]
    assert _rules(fake, DEAL) == [_r("createdBy", "long", "equal", 7)]


@pytest.mark.asyncio
async def test_several_record_ids_search_only_their_own_notes():
    _, fake = await _run(ALL, {"entity_type": "contact", "entity_id": [15, 16]})
    assert fake.paths == [CONTACT]
    assert _rules(fake, CONTACT) == [_r("entityId", "long", "in", [15, 16])]
    with pytest.raises(ValueError, match="ONE contact id"):
        await search_notes_logic({"entity_type": "contact", "entity_id": [15, 16], "written_on": "task"})
    with pytest.raises(ValueError, match="ONE deal id"):
        await search_notes_logic({"entity_type": "deal", "written_on": "meeting"})


@pytest.mark.asyncio
async def test_task_ids():
    _, fake = await _run({TASK_BY_ID: TASK_PAGE}, {"entity_type": "task", "entity_id": [5, 6]})
    assert fake.paths == [TASK_BY_ID]
    assert _rules(fake, TASK_BY_ID) == [_r("entityId", "long", "in", [5, 6])]
    assert fake.call(TASK_BY_ID)["params"]["page"] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["task", "meeting", "call_log"])
async def test_filters_with_a_task_meeting_or_call_id_are_refused_before_calling(kind):
    # productivity /v1/notes/search/{task|meeting|call_log} allows only entityId/id rules (007041)
    fake = FakeKylas({})
    with patch("app.entities.get_client", return_value=fake.client):
        with pytest.raises(ValueError, match="can't be combined"):
            await search_notes_logic({"entity_type": kind, "entity_id": 5, "created_by": 7})
    assert fake.calls == []


@pytest.mark.asyncio
async def test_all_task_notes_use_the_related_task_search():
    _, fake = await _run(ALL, {"entity_type": "task", "date_range": "today"})
    assert fake.paths == [TASK]
    assert _rules(fake, TASK)[0]["field"] == "createdAt"


@pytest.mark.asyncio
async def test_one_meeting_uses_productivity_and_says_what_it_misses():
    result, fake = await _run({"/v1/notes/search/meeting": MEETING_PAGE}, {"entity_type": "meeting", "entity_id": 9})
    assert fake.paths == ["/v1/notes/search/meeting"]
    assert _rules(fake, "/v1/notes/search/meeting") == [_r("entityId", "long", "in", [9])]
    assert fake.call("/v1/notes/search/meeting")["params"]["page"] == 0
    assert "meeting screen" in result["scope_note"]


@pytest.mark.asyncio
async def test_all_meeting_notes_use_sd_meetings():
    _, fake = await _run(ALL, {"entity_type": "meeting", "created_by": 7})
    assert fake.paths == [MEETING]


# --- filters -----------------------------------------------------------------

@pytest.mark.asyncio
async def test_shortcuts_become_in_and_between_in_utc_on_every_store():
    expected = [_r("createdBy", "long", "in", [7, 9]),
                _r("createdAt", "date", "between", ["2026-10-31T18:30:00.000Z", "2026-11-26T18:29:59.999Z"])]
    for store, path in (("deal", DEAL), ("task", TASK), ("meeting", MEETING), ("call_log", CALL)):
        _, fake = await _run(ALL, {"entity_type": "deal", "entity_id": 77, "written_on": store, "created_by": [7, 9],
                                   "created_from": "2026-11-01", "created_to": "2026-11-26",
                                   "time_zone": "Asia/Kolkata"})
        assert _rules(fake, path)[-2:] == expected


@pytest.mark.asyncio
async def test_date_range_is_resolved_for_every_store_alike():
    rules = {}
    for store, path in (("lead", LEAD), ("task", TASK), ("meeting", MEETING), ("call_log", CALL)):
        _, fake = await _run(ALL, {"written_on": store, "date_range": "current_week", "time_zone": "UTC"})
        rules[path] = _rules(fake, path)
    assert all(len(r) == 1 and r[0]["operator"] == "between" for r in rules.values())
    assert len({json.dumps(r) for r in rules.values()}) == 1
    assert "timeZone" not in rules[CALL][0]


@pytest.mark.parametrize("flt,expected", [
    ({"field": "createdBy", "operator": "not_equal", "value": 7}, {"operator": "not_equal", "value": 7}),
    ({"field": "createdBy", "operator": "not_in", "value": [7, 9]}, {"operator": "not_in", "value": [7, 9]}),
    ({"field": "createdBy", "operator": "in", "value": "7, 9"}, {"operator": "in", "value": [7, 9]}),
    ({"field": "createdBy", "operator": "is_null"}, {"operator": "is_null", "value": None}),
    ({"field": "createdBy", "operator": "is_not_null"}, {"operator": "is_not_null", "value": None}),
    ({"field": "createdAt", "operator": "greater", "value": "2026-11-10T00:00:00Z"},
     {"operator": "greater", "value": "2026-11-10T00:00:00.000Z"}),
    ({"field": "createdAt", "operator": "greater", "value": "2026-11-10"},
     {"operator": "greater", "value": "2026-11-10T23:59:59.999Z"}),
    ({"field": "createdAt", "operator": "greater_or_equal", "value": "2026-11-10"},
     {"operator": "greater_or_equal", "value": "2026-11-10T00:00:00.000Z"}),
    ({"field": "createdAt", "operator": "less", "value": "2026-11-10"},
     {"operator": "less", "value": "2026-11-10T00:00:00.000Z"}),
    ({"field": "createdAt", "operator": "less_or_equal", "value": "2026-11-10"},
     {"operator": "less_or_equal", "value": "2026-11-10T23:59:59.999Z"}),
    ({"field": "createdAt", "operator": "not_between", "value": ["2026-11-01", "2026-11-02"]},
     {"operator": "not_between", "value": ["2026-11-01T00:00:00.000Z", "2026-11-02T23:59:59.999Z"]}),
    ({"field": "createdAt", "operator": "is_not_null"}, {"operator": "is_not_null", "value": None}),
])
@pytest.mark.asyncio
async def test_every_absolute_operator_passes_through(flt, expected):
    _, fake = await _run(ALL, {"written_on": "call_log", "filters": [flt], "time_zone": "UTC"})
    rule = _rules(fake, CALL)[0]
    assert {"operator": rule["operator"], "value": rule["value"]} == expected


NOW = datetime(2026, 2, 18, 15, 30, tzinfo=ZoneInfo("Asia/Kolkata"))  # a Wednesday in Q1


@pytest.mark.parametrize("operator,days,expected", [
    ("today", None, ["2026-02-17T18:30:00.000Z", "2026-02-18T18:29:59.999Z"]),
    ("yesterday", None, ["2026-02-16T18:30:00.000Z", "2026-02-17T18:29:59.999Z"]),
    ("last_seven_days", None, ["2026-02-10T18:30:00.000Z", "2026-02-17T18:29:59.999Z"]),
    ("last_7_days", None, ["2026-02-10T18:30:00.000Z", "2026-02-17T18:29:59.999Z"]),
    ("last_n_days", 10, ["2026-02-07T18:30:00.000Z", "2026-02-17T18:29:59.999Z"]),
    ("next_seven_days", None, ["2026-02-18T18:30:00.000Z", "2026-02-25T18:29:59.999Z"]),
    ("current_week", None, ["2026-02-15T18:30:00.000Z", "2026-02-22T18:29:59.999Z"]),
    ("last_week", None, ["2026-02-08T18:30:00.000Z", "2026-02-15T18:29:59.999Z"]),
    ("current_month", None, ["2026-01-31T18:30:00.000Z", "2026-02-28T18:29:59.999Z"]),
    ("last_month", None, ["2025-12-31T18:30:00.000Z", "2026-01-31T18:29:59.999Z"]),
    ("current_quarter", None, ["2025-12-31T18:30:00.000Z", "2026-03-31T18:29:59.999Z"]),
    ("last_quarter", None, ["2025-09-30T18:30:00.000Z", "2025-12-31T18:29:59.999Z"]),
    ("next_quarter", None, ["2026-03-31T18:30:00.000Z", "2026-06-30T18:29:59.999Z"]),
    ("last_year", None, ["2024-12-31T18:30:00.000Z", "2025-12-31T18:29:59.999Z"]),
    ("month_to_date", None, ["2026-01-31T18:30:00.000Z", "2026-02-18T18:29:59.999Z"]),
    ("week_to_date", None, ["2026-02-15T18:30:00.000Z", "2026-02-18T18:29:59.999Z"]),
])
def test_relative_dates_match_productivity(operator, days, expected):
    assert _note_relative(operator, days, "Asia/Kolkata", now=NOW) == ("between", expected)


def test_relative_now_operators():
    assert _note_relative("before_current_date_and_time", None, "Asia/Kolkata", now=NOW) == \
        ("less", "2026-02-18T10:00:00.000Z")
    assert _note_relative("after_current_date_and_time", None, "Asia/Kolkata", now=NOW)[0] == "greater"


@pytest.mark.asyncio
async def test_asc_sort_and_size():
    _, fake = await _run(ALL, {"entity_type": "task", "sort": "asc", "size": 100})
    assert fake.call(TASK)["params"]["sort"] == "createdAt,asc" and fake.call(TASK)["params"]["size"] == 100


# --- outcomes ----------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize("status", [403, 500])
async def test_backend_errors_are_raised_not_hidden(status):
    fake = FakeKylas({MEETING: status})
    with patch("app.entities.get_client", return_value=fake.client):
        out = json.loads(await execute_request("note.search", {"written_on": "meeting", "created_by": 7}))
    assert out["ok"] is False


@pytest.mark.asyncio
async def test_single_store_failure_is_ok_false():
    fake = FakeKylas({})
    with patch("app.entities.get_client", return_value=fake.client):
        out = json.loads(await execute_request("note.search", {"written_on": "meeting"}))
    assert out["ok"] is False and "not available" in out["error"]["message"]


@pytest.mark.parametrize("payload", [
    {"entity_id": 5},
    {"entity_type": "user", "entity_id": 1},
    {"entity_type": "lead", "entity_id": "x"},
    {"entity_type": "lead", "entity_id": -3},
    {"entity_type": "lead", "entity_id": 1, "written_on": "deal"},
    {"entity_type": "task", "entity_id": 1, "written_on": "call_log"},
    {"entity_type": "task", "written_on": "meeting"},
    {"written_on": "user"},
    {"created_by": "asha"},
    {"created_by": 1, "size": 500},
    {"created_by": 1, "page": -1},
    {"sort": "newest"},
    {"date_range": "someday"},
    {"date_range": "last_400_days"},
    {"date_range": "today", "created_from": "2026-11-01"},
    {"filters": [{"field": "description", "operator": "contains", "value": "x"}]},
    {"filters": [{"field": "createdBy", "operator": "contains", "value": 1}]},
    {"filters": [{"field": "createdBy", "operator": "equal", "value": [1, 2]}]},
    {"filters": [{"field": "createdAt", "operator": "between", "value": "2026-11-01"}]},
    {"filters": [{"field": "createdAt", "operator": "last_n_days", "value": 0}]},
    {"created_from": "yesterday"},
    {"created_from": "2026-11-01", "time_zone": "Mars/Base"},
])
@pytest.mark.asyncio
async def test_bad_payloads_are_explained(payload):
    with pytest.raises(ValueError):
        await search_notes_logic(payload)


@pytest.mark.asyncio
async def test_registry_wiring():
    built = json.loads(await build_payload("note.search"))
    assert built["read_only"] is True
    assert {"entity_type", "entity_id", "written_on", "created_by", "date_range", "filters", "sort"} <= \
        set(built["schema"]["properties"])
    out = json.loads(await execute_request("note.search", {"entity_id": 5}))
    assert out["ok"] is False and out["error"]["code"] == "BAD_PAYLOAD"


# --- note shape --------------------------------------------------------------

def test_text_and_dates():
    assert _note_html_to_text("<ul><li>a</li><li>b</li></ul><div>c<br>d</div>") == "• a\n• b\nc\nd"
    assert _note_utc("2026-11-26T10:00:00Z", "Asia/Kolkata", end=False) == "2026-11-26T10:00:00.000Z"
    assert _note_utc("2026-11-26", "UTC", end=True) == "2026-11-26T23:59:59.999Z"


@pytest.mark.asyncio
async def test_mentions_become_names_and_long_text_is_cut():
    page = {"content": [{"id": 1, "description": "<div>{{USER_33}} ping {{USER_9}}</div>", "createdBy": 21,
                         "mentions": [{"id": 33, "name": "Geeta"}]},
                        {"id": 2, "description": "x" * 5000, "createdBy": 21}], "totalElements": 2, "totalPages": 1}
    result, _ = await _run({TASK: page}, {"entity_type": "task"})
    first, second = result["notes"]
    assert first["text"] == "@Geeta ping @user 9"
    assert second["truncated"] is True and len(second["text"]) == 2001


# --- owner (ownerId) and the array rule for in / not_in ---------------------

@pytest.mark.asyncio
@pytest.mark.parametrize("store,path", [("lead", LEAD), ("deal", DEAL), ("contact", CONTACT), ("company", COMPANY)])
async def test_owner_filters_record_notes_with_an_array(store, path):
    _, fake = await _run(ALL, {"written_on": store, "owner": [7, 9], "created_by": 3})
    assert _rules(fake, path) == [_r("createdBy", "long", "equal", 3), _r("ownerId", "long", "in", [7, 9])]
    _, fake = await _run(ALL, {"entity_type": store, "entity_id": 42, "owner": 7})
    assert _rules(fake, path) == [_r("entityId", "long", "in", [42]), _r("ownerId", "long", "equal", 7)]
    _, fake = await _run(ALL, {"written_on": store, "filters": [{"field": "ownerId", "operator": "not_in",
                                                                "value": "7, 9"}]})
    assert _rules(fake, path) == [_r("ownerId", "long", "not_in", [7, 9])]  # a comma string goes out as an array


@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [
    {"written_on": "task", "owner": 7},
    {"written_on": "meeting", "owner": [7, 9]},
    {"entity_type": "deal", "entity_id": 5, "written_on": "call_log", "owner": 7},
    {"written_on": "task", "filters": [{"field": "ownerId", "operator": "is_not_null"}]},
])
async def test_owner_is_refused_where_kylas_does_not_support_it(payload):
    fake = FakeKylas(ALL)
    with patch("app.entities.get_client", return_value=fake.client):
        with pytest.raises(ValueError, match="owner"):
            await search_notes_logic(payload)
    assert fake.calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize("field", ["createdBy", "ownerId"])
@pytest.mark.parametrize("operator,value,sent", [
    ("in", [7], [7]), ("in", 7, [7]), ("in", "7,9", [7, 9]), ("not_in", [7, 9], [7, 9]),
    ("equal", "7", 7), ("not_equal", [7], 7), ("is_null", 5, None), ("is_not_null", None, None),
])
async def test_user_rules_have_the_shape_every_service_accepts(field, operator, value, sent):
    _, fake = await _run(ALL, {"written_on": "deal", "filters": [{"field": field, "operator": operator, "value": value}]})
    assert _rules(fake, DEAL) == [_r(field, "long", operator, sent)]


@pytest.mark.parametrize("payload", [
    {"written_on": "deal", "owner": "asha"},
    {"written_on": "deal", "owner": -1},
    {"written_on": "deal", "filters": [{"field": "ownerId", "operator": "equal", "value": [1, 2]}]},
    {"written_on": "deal", "filters": [{"field": "ownerId", "operator": "greater", "value": 1}]},
    {"written_on": "deal", "filters": [{"field": "ownerId", "operator": "in", "value": []}]},
])
@pytest.mark.asyncio
async def test_bad_owner_payloads_are_explained(payload):
    with pytest.raises(ValueError):
        await search_notes_logic(payload)


@pytest.mark.asyncio
async def test_schema_carries_the_enums():
    schema = json.loads(await build_payload("note.search"))["schema"]
    props = schema["properties"]
    kinds = ["lead", "deal", "contact", "company", "task", "meeting", "call_log"]
    assert props["written_on"]["anyOf"][0]["enum"] == kinds and props["entity_type"]["anyOf"][0]["enum"] == kinds
    assert props["sort"]["enum"] == ["desc", "asc"]
    assert (props["size"]["minimum"], props["size"]["maximum"], props["page"]["minimum"]) == (1, 100, 0)
    assert "owner" in props
    flt = schema["$defs"]["NoteFilter"]["properties"]
    assert flt["field"]["enum"] == ["createdBy", "ownerId", "createdAt"]
    assert {"in", "not_in", "between", "is_not_null"} <= set(flt["operator"]["enum"])
