"""pipeline.create, pipeline.update and pipeline.set_active: the Kylas calls
and bodies, the rules checked before calling Kylas, what a failed later step
says, and the wiring through list_tool / build_payload / execute_request."""

import json

import pytest

from app import tools
from app.client import KylasAPIError
from app.config_write import AlreadyExistsError
from app.pipelines import create_pipeline_logic, set_pipeline_active_logic, update_pipeline_logic
from app.resource_links import links_for
from app.tools import build_payload, execute_request, list_tool
from tests.fake_kylas import fake_kylas

DEAL_LIST = "/v1/pipelines?entityType=DEAL&page=0&size=100"


def _pipeline(name="Enterprise Sales", active=False, pid=9, opened=None):
    """A deal pipeline as Kylas returns it: open stages, then the closed ones."""
    opened = opened if opened is not None else [
        {"id": 91, "name": "Open", "description": "Just created", "forecastingType": "OPEN", "position": 1,
         "winLikelihood": 0}]
    closed = [
        {"id": 97, "name": "Won", "description": "Sold", "forecastingType": "CLOSED_WON", "winLikelihood": 100},
        {"id": 98, "name": "Closed Unqualified", "description": "No fit", "forecastingType": "CLOSED_UNQUALIFIED",
         "winLikelihood": 0},
        {"id": 99, "name": "Closed Lost", "description": "Lost", "forecastingType": "CLOSED_LOST",
         "winLikelihood": 0}]
    stages = [*opened, *({**stage, "position": len(opened) + n} for n, stage in enumerate(closed, 1))]
    return {"id": pid, "name": name, "entityType": "DEAL", "active": active, "sequentialStageFlow": False,
            "unqualifiedReasons": ["Not reachable", "Spam"], "lostReasons": ["Price", "Competitor"],
            "stages": stages}


def _page(*pipelines, total_pages=1):
    return {"content": list(pipelines), "totalPages": total_pages}


def _open(name, sid, position, win, description=None):
    stage = {"id": sid, "name": name, "forecastingType": "OPEN", "position": position, "winLikelihood": win}
    return {**stage, "description": description} if description else stage


ACTIVE = _pipeline(active=True, opened=[_open("Discovery", 81, 1, 10), _open("Demo", 82, 2, 40, "Demo done")])


# --- pipeline.create ---------------------------------------------------------------------

@pytest.mark.asyncio
async def test_create_makes_the_pipeline_saves_its_stages_and_reasons_then_turns_it_on():
    made = _pipeline()
    patcher, calls = fake_kylas({
        ("GET", DEAL_LIST): (200, _page()),
        ("POST", "/v1/pipelines"): (200, made),
        ("PUT", "/v1/pipelines/9"): (200, {**made, "name": "saved"}),
        ("POST", "/v1/pipelines/9/activate"): (200, {**made, "active": True}),
    })
    with patcher:
        await create_pipeline_logic({
            "entity": "deal", "name": " Enterprise   Sales ",
            "stages": [{"name": "Discovery", "win_likelihood": 10},
                       {"name": "open", "win_likelihood": "5"},
                       {"name": "Demo", "win_likelihood": 40, "description": "Demo done"}],
            "lost_reasons": ["Price too high", "price too high", "No budget"]})

    assert calls[1] == ("POST", "/v1/pipelines", {"entityType": "DEAL", "name": "Enterprise Sales"})
    body = calls[2][2]
    assert [(s["id"], s["name"], s["forecastingType"], s["position"], s["winLikelihood"]) for s in body["stages"]] == [
        (None, "Discovery", "OPEN", 1, 10),
        (91, "open", "OPEN", 2, 5),  # Kylas's own Open stage kept, under the given name
        (None, "Demo", "OPEN", 3, 40),
        (97, "Won", "CLOSED_WON", 4, 100),
        (98, "Closed Unqualified", "CLOSED_UNQUALIFIED", 5, 0),
        (99, "Closed Lost", "CLOSED_LOST", 6, 0)]
    assert body["stages"][1]["description"] == "Just created" and body["stages"][2]["description"] == "Demo done"
    assert body["lostReasons"] == ["Price too high", "No budget"]  # given: replace the defaults
    assert body["unqualifiedReasons"] == ["Not reachable", "Spam"]  # not given: Kylas's defaults stay
    assert body["sequentialStageFlow"] is False and body["entityType"] == "DEAL"  # as Kylas made it
    assert calls[3][:2] == ("POST", "/v1/pipelines/9/activate")


@pytest.mark.asyncio
async def test_create_answers_with_the_pipeline_and_the_repeated_reasons():
    made = _pipeline()
    patcher, _ = fake_kylas({
        ("GET", DEAL_LIST): (200, _page()),
        ("POST", "/v1/pipelines"): (200, made),
        ("PUT", "/v1/pipelines/9"): (200, {**made, "lostReasons": ["Price too high"]}),
        ("POST", "/v1/pipelines/9/activate"): (200, {**made, "active": True, "lostReasons": ["Price too high"]}),
    })
    with patcher:
        result = await create_pipeline_logic({"entity": "deal", "name": "Enterprise Sales",
                                              "lost_reasons": ["Price too high", "PRICE too high"]})

    assert result["active"] is True and result["id"] == 9 and result["entity"] == "deal"
    assert result["lost_reasons"] == ["Price too high"] and result["skipped_reasons"] == ["PRICE too high"]
    assert result["stages"][0] == {"id": 91, "name": "Open", "type": "OPEN", "win_likelihood": 0,
                                   "description": "Just created"}


@pytest.mark.asyncio
async def test_create_with_only_a_name_keeps_kylass_stages_and_skips_the_save():
    made = _pipeline()
    patcher, calls = fake_kylas({
        ("GET", DEAL_LIST): (200, _page()),
        ("POST", "/v1/pipelines"): (200, made),
        ("POST", "/v1/pipelines/9/activate"): (200, {**made, "active": True}),
    })
    with patcher:
        result = await create_pipeline_logic({"entity": "deal", "name": "Enterprise Sales"})

    assert [c[:2] for c in calls] == [("GET", DEAL_LIST), ("POST", "/v1/pipelines"),
                                      ("POST", "/v1/pipelines/9/activate")]
    assert [s["name"] for s in result["stages"]] == ["Open", "Won", "Closed Unqualified", "Closed Lost"]


@pytest.mark.asyncio
async def test_create_can_leave_the_pipeline_off():
    patcher, calls = fake_kylas({("GET", "/v1/pipelines?entityType=LEAD&page=0&size=100"): (200, _page()),
                                 ("POST", "/v1/pipelines"): (200, _pipeline())})
    with patcher:
        result = await create_pipeline_logic({"entity": "lead", "name": "Inbound", "activate": False})

    assert calls[1][2] == {"entityType": "LEAD", "name": "Inbound"} and len(calls) == 2
    assert result["active"] is False


@pytest.mark.asyncio
async def test_create_answers_already_exists_from_any_page_turned_off_ones_included():
    patcher, calls = fake_kylas({
        ("GET", DEAL_LIST): (200, _page(_pipeline("Other", pid=1), total_pages=2)),
        ("GET", "/v1/pipelines?entityType=DEAL&page=1&size=100"): (200, _page(_pipeline(pid=2), total_pages=2)),
    })
    with patcher, pytest.raises(AlreadyExistsError) as caught:
        await create_pipeline_logic({"entity": "deal", "name": "enterprise SALES"})

    assert caught.value.existing == {"entity": "deal", "id": 2, "name": "Enterprise Sales", "active": False}
    assert [c[0] for c in calls] == ["GET", "GET"]


@pytest.mark.asyncio
@pytest.mark.parametrize("payload, message", [
    ({"entity": "contact", "name": "Sales"}, "entity must be lead or deal"),
    ({"entity": "deal", "name": "AB"}, "name must be 3 to 255 characters"),
    ({"entity": "deal", "name": "Sales", "stages": []}, "stages, when given, needs at least one open stage"),
    ({"entity": "deal", "name": "Sales", "stages": [{"name": "Demo", "win_likelihood": 101}]},
     "stages win_likelihood must be a whole number from 0 to 100"),
    ({"entity": "deal", "name": "Sales", "stages": [{"name": "Demo", "win_likelihood": True}]},
     "stages win_likelihood must be a whole number from 0 to 100"),
    ({"entity": "deal", "name": "Sales", "stages": [{"name": "Demo"}]},
     "stages win_likelihood must be a whole number from 0 to 100"),
    ({"entity": "deal", "name": "Sales", "stages": [{"name": "Demo", "win_likelihood": 5, "type": "WON"}]},
     "stages does not set type"),
    ({"entity": "deal", "name": "Sales", "stages": [{"name": "Demo", "win_likelihood": 5, "description": "ab"}]},
     "stages description must be 3 to 2550 characters"),
    ({"entity": "deal", "name": "Sales", "stages": [{"name": "Demo", "win_likelihood": 5},
                                                    {"name": "demo", "win_likelihood": 9}]},
     "Two stages of 'Sales' would be named 'demo'"),
    ({"entity": "deal", "name": "Sales", "stages": [{"name": f"Stage {n}", "win_likelihood": 1} for n in range(38)]},
     "at most 37 open stages"),
    ({"entity": "deal", "name": "Sales", "lost_reasons": ["No"]}, "lost_reasons must be 3 to 255 characters"),
    ({"entity": "deal", "name": "Sales", "owner": "me"}, "pipeline.create does not set owner"),
])
async def test_create_checks_everything_before_calling_kylas(payload, message):
    patcher, calls = fake_kylas({})
    with patcher, pytest.raises(ValueError) as error:
        await create_pipeline_logic(payload)
    assert message in str(error.value)
    assert calls == []


@pytest.mark.asyncio
async def test_a_failed_save_after_the_create_says_the_pipeline_exists():
    refusal = {"code": "002099", "message": "Maximum stages"}
    patcher, calls = fake_kylas({
        ("GET", DEAL_LIST): (200, _page()),
        ("POST", "/v1/pipelines"): (200, _pipeline()),
        ("PUT", "/v1/pipelines/9"): (400, refusal),
    })
    with patcher, pytest.raises(KylasAPIError) as error:
        await create_pipeline_logic({"entity": "deal", "name": "Enterprise Sales",
                                     "stages": [{"name": "Demo", "win_likelihood": 40}]})

    assert error.value.status_code == 400 and json.loads(error.value.response_body) == refusal
    assert error.value.message == (
        "Pipeline 'Enterprise Sales' was created (id 9), turned off, but saving its stages and reasons failed: "
        "Update deal pipeline failed: 400. Change it with pipeline.update, then turn it on with "
        "pipeline.set_active.")
    assert calls[-1][0] == "PUT"  # not turned on


@pytest.mark.asyncio
async def test_an_open_stage_named_like_a_closed_one_is_refused_before_the_save():
    patcher, calls = fake_kylas({("GET", DEAL_LIST): (200, _page()), ("POST", "/v1/pipelines"): (200, _pipeline())})
    with patcher, pytest.raises(ValueError) as error:
        await create_pipeline_logic({"entity": "deal", "name": "Enterprise Sales",
                                     "stages": [{"name": "won", "win_likelihood": 90}]})

    assert str(error.value).startswith("Pipeline 'Enterprise Sales' was created (id 9), turned off, but saving")
    assert "Two stages of 'Enterprise Sales' would be named 'Won'" in str(error.value)
    assert [c[0] for c in calls] == ["GET", "POST"]


@pytest.mark.asyncio
async def test_a_failed_turn_on_after_the_create_says_so():
    patcher, _ = fake_kylas({
        ("GET", DEAL_LIST): (200, _page()),
        ("POST", "/v1/pipelines"): (200, _pipeline()),
        ("POST", "/v1/pipelines/9/activate"): (401, {"code": "000004"}),
    })
    with patcher, pytest.raises(KylasAPIError) as error:
        await create_pipeline_logic({"entity": "deal", "name": "Enterprise Sales"})
    assert error.value.message == ("Pipeline 'Enterprise Sales' was created (id 9), but turning it on failed: "
                                   "Activate deal pipeline failed: 401. Turn it on with pipeline.set_active.")


# --- pipeline.update ---------------------------------------------------------------------

def _update(pipeline, saved=None):
    return fake_kylas({("GET", DEAL_LIST): (200, _page(_pipeline("Other", pid=1), pipeline)),
                       ("PUT", f"/v1/pipelines/{pipeline['id']}"): (200, saved or pipeline)})


@pytest.mark.asyncio
async def test_update_sends_the_pipeline_back_as_read_with_only_the_changes():
    read = {**ACTIVE, "sequentialStageFlow": True, "futureSetting": {"x": 1}}
    patcher, calls = _update(read)
    with patcher:
        result = await update_pipeline_logic({
            "entity": "deal", "pipeline": "enterprise sales", "new_name": "Enterprise",
            "update_stages": [{"stage": "demo", "name": "Product Demo", "win_likelihood": 50, "description": ""},
                              {"stage": "Won", "name": "Closed Won", "win_likelihood": 100}],
            "add_stages": [{"name": "Proposal", "win_likelihood": 60, "description": "Proposal sent"}],
            "stage_order": ["Discovery", "Proposal", "product demo"],
            "add_lost_reasons": ["No budget", "price"]})

    body = calls[1][2]
    assert [(s["id"], s["name"], s["position"], s["winLikelihood"], s.get("description")) for s in body["stages"]] == [
        (81, "Discovery", 1, 10, None),
        (None, "Proposal", 2, 60, "Proposal sent"),
        (82, "Product Demo", 3, 50, None),
        (97, "Closed Won", 4, 100, "Sold"),
        (98, "Closed Unqualified", 5, 0, "No fit"),
        (99, "Closed Lost", 6, 0, "Lost")]
    assert body["name"] == "Enterprise" and body["sequentialStageFlow"] is True  # kept as read
    assert body["lostReasons"] == ["Price", "Competitor", "No budget"]
    assert body["unqualifiedReasons"] == ["Not reachable", "Spam"]
    assert body["futureSetting"] == {"x": 1} and body["active"] is True and body["entityType"] == "DEAL"
    assert result["skipped_reasons"] == ["price"]


@pytest.mark.asyncio
async def test_update_removes_stages_and_reasons_of_a_pipeline_that_is_off():
    patcher, calls = _update({**ACTIVE, "active": False})
    with patcher:
        await update_pipeline_logic({"entity": "deal", "pipeline": "Enterprise Sales", "remove_stages": ["Demo"],
                                     "remove_lost_reasons": ["price"], "add_unqualified_reasons": ["Duplicate"]})

    body = calls[1][2]
    assert [s["name"] for s in body["stages"]] == ["Discovery", "Won", "Closed Unqualified", "Closed Lost"]
    assert body["lostReasons"] == ["Competitor"]
    assert body["unqualifiedReasons"] == ["Not reachable", "Spam", "Duplicate"]


@pytest.mark.asyncio
async def test_update_that_changes_nothing_sends_nothing():
    patcher, calls = _update(ACTIVE)
    with patcher:
        result = await update_pipeline_logic({"entity": "deal", "pipeline": "Enterprise Sales",
                                              "update_stages": [{"stage": "Demo", "win_likelihood": 40}],
                                              "add_lost_reasons": ["PRICE"], "new_name": " Enterprise   Sales "})

    assert [c[0] for c in calls] == ["GET"]
    assert result["name"] == "Enterprise Sales" and result["skipped_reasons"] == ["PRICE"]


@pytest.mark.asyncio
@pytest.mark.parametrize("pipeline, payload, message", [
    (ACTIVE, {"remove_stages": ["Demo"]},
     "'Enterprise Sales' is on: Kylas does not let its stages be removed. Turn it off with pipeline.set_active"),
    (ACTIVE, {"remove_lost_reasons": ["Price"]}, "'Enterprise Sales' is on: Kylas does not let its lost reasons"),
    ({**ACTIVE, "active": False}, {"remove_stages": ["Won"]}, "'Won' is a closed stage; closed stages cannot be"),
    (ACTIVE, {"update_stages": [{"stage": "Closed Lost", "win_likelihood": 5}]},
     "'Closed Lost' is a closed stage; its win likelihood stays 0"),
    (ACTIVE, {"update_stages": [{"stage": "Pitch", "name": "X1y"}]},
     "update_stages: 'Enterprise Sales' has no stage 'Pitch'. Its stages: Discovery, Demo, Won, "
     "Closed Unqualified, Closed Lost"),
    ({**ACTIVE, "active": False}, {"update_stages": [{"stage": "Demo", "name": "Pitch"}], "remove_stages": ["demo"]},
     "'demo' is in both update_stages and remove_stages"),
    (ACTIVE, {"update_stages": [{"stage": "Demo", "name": "won"}]}, "Two stages of 'Enterprise Sales' would be named"),
    (ACTIVE, {"add_stages": [{"name": "Discovery", "win_likelihood": 5}]},
     "Two stages of 'Enterprise Sales' would be named 'Discovery'"),
    ({**ACTIVE, "active": False}, {"remove_stages": ["Demo", "Discovery"]},
     "'Enterprise Sales' needs at least one open stage"),
    (ACTIVE, {"stage_order": ["Demo"]}, "stage_order must name every open stage once, by its name after this "
                                        "change: Discovery, Demo"),
    ({**ACTIVE, "active": False}, {"remove_unqualified_reasons": ["Spam", "Not reachable"]},
     "'Enterprise Sales' needs at least one unqualified reason"),
    (ACTIVE, {"add_lost_reasons": ["Late"], "remove_lost_reasons": ["late"]},
     "A reason is in both add_lost_reasons and remove_lost_reasons"),
    ({**ACTIVE, "active": False}, {"remove_lost_reasons": ["Timing"]},
     "remove_lost_reasons: 'Enterprise Sales' has no lost reason 'Timing'. Its lost reasons: Price, Competitor"),
    (ACTIVE, {"new_name": "other"}, "Another deal pipeline is already named 'other'"),
])
async def test_update_checks_everything_before_calling_kylas(pipeline, payload, message):
    patcher, calls = _update(pipeline)
    with patcher, pytest.raises(ValueError) as error:
        await update_pipeline_logic({"entity": "deal", "pipeline": "Enterprise Sales", **payload})
    assert message in str(error.value)
    assert [c[0] for c in calls] == ["GET"]


@pytest.mark.asyncio
@pytest.mark.parametrize("payload, message", [
    ({"update_stages": [{"name": "Pitch"}]}, "update_stages: each change needs stage, the stage's current name"),
    ({"add_stages": [{"name": "Pitch", "win_likelihood": -1}]}, "add_stages win_likelihood must be a whole number"),
    ({"stage_order": "Demo"}, "stage_order must be a list of names"),
    ({"add_lost_reasons": ["ok"]}, "add_lost_reasons must be 3 to 255 characters"),
    ({"new_name": "Sales", "owner": 4}, "pipeline.update does not set owner"),
])
async def test_update_checks_its_inputs_before_reading_kylas(payload, message):
    patcher, calls = _update(ACTIVE)
    with patcher, pytest.raises(ValueError) as error:
        await update_pipeline_logic({"entity": "deal", "pipeline": "Enterprise Sales", **payload})
    assert message in str(error.value)
    assert calls == []


@pytest.mark.asyncio
async def test_update_names_the_pipelines_when_none_matches():
    patcher, _ = _update(ACTIVE)
    with patcher, pytest.raises(ValueError) as error:
        await update_pipeline_logic({"entity": "deal", "pipeline": "Retail", "new_name": "Shops"})
    assert str(error.value) == "No deal pipeline named 'Retail'. Pipelines: Other (off), Enterprise Sales"


@pytest.mark.asyncio
async def test_update_needs_a_change():
    with pytest.raises(ValueError) as error:
        await update_pipeline_logic({"entity": "deal", "pipeline": "Enterprise Sales"})
    assert "Nothing to change" in str(error.value)


# --- pipeline.set_active -----------------------------------------------------------------

@pytest.mark.asyncio
async def test_set_active_turns_the_pipeline_on():
    off = {**ACTIVE, "active": False}
    patcher, calls = fake_kylas({("GET", DEAL_LIST): (200, _page(off)),
                                 ("POST", "/v1/pipelines/9/activate"): (200, ACTIVE)})
    with patcher:
        result = await set_pipeline_active_logic({"entity": "deal", "pipeline": "Enterprise Sales", "active": True})
    assert calls[1][:2] == ("POST", "/v1/pipelines/9/activate")
    assert result["active"] is True and result["changed"] is True


@pytest.mark.asyncio
async def test_set_active_in_the_same_state_sends_nothing():
    patcher, calls = fake_kylas({("GET", DEAL_LIST): (200, _page(ACTIVE))})
    with patcher:
        result = await set_pipeline_active_logic({"entity": "deal", "pipeline": "Enterprise Sales", "active": "true"})
    assert len(calls) == 1 and result["changed"] is False


@pytest.mark.asyncio
async def test_turning_off_a_pipeline_records_use_passes_kylass_refusal_through():
    refusal = {"code": "002042", "message": "Pipeline is in use"}
    patcher, _ = fake_kylas({("GET", DEAL_LIST): (200, _page(ACTIVE)),
                             ("POST", "/v1/pipelines/9/deactivate"): (400, refusal)})
    with patcher, pytest.raises(KylasAPIError) as error:
        await set_pipeline_active_logic({"entity": "deal", "pipeline": "Enterprise Sales", "active": False})
    assert error.value.status_code == 400 and json.loads(error.value.response_body) == refusal


# --- through the generic tools ------------------------------------------------------------

def test_list_tool_shows_the_pipeline_ids():
    results = json.loads(list_tool(bucket="pipeline"))["results"]
    assert {(r["id"], r["intent"]) for r in results} == {
        ("pipeline.create", "create"), ("pipeline.update", "update"), ("pipeline.set_active", "set_active")}


@pytest.mark.asyncio
async def test_build_payload_gives_each_pipeline_id_its_own_schema():
    create = json.loads(await build_payload("pipeline.create"))["schema"]
    update = json.loads(await build_payload("pipeline.update"))["schema"]
    active = json.loads(await build_payload("pipeline.set_active"))["schema"]

    assert create["required"] == ["entity", "name"]
    assert create["properties"]["entity"]["enum"] == ["lead", "deal"]
    assert create["properties"]["activate"]["default"] is True
    assert create["$defs"]["NewStage"]["required"] == ["name", "win_likelihood"]
    assert update["required"] == ["entity", "pipeline"]
    assert update["$defs"]["StageChange"]["required"] == ["stage"]
    assert set(update["properties"]) == {"entity", "pipeline", "new_name", "add_stages",
                                         "update_stages", "remove_stages", "stage_order", "add_lost_reasons",
                                         "remove_lost_reasons", "add_unqualified_reasons",
                                         "remove_unqualified_reasons"}
    assert active["required"] == ["entity", "pipeline", "active"]


@pytest.mark.asyncio
async def test_execute_request_answers_already_exists_with_the_existing_pipeline():
    patcher, _ = fake_kylas({("GET", DEAL_LIST): (200, _page(ACTIVE))})
    with patcher:
        result = json.loads(await execute_request("pipeline.create", {"entity": "deal", "name": "Enterprise Sales"}))

    assert result["ok"] is False and result["error"]["code"] == "ALREADY_EXISTS"
    assert result["error"]["existing"] == {"entity": "deal", "id": 9, "name": "Enterprise Sales", "active": True}


@pytest.mark.asyncio
async def test_execute_request_returns_the_changed_pipeline():
    patcher, _ = _update(ACTIVE, saved={**ACTIVE, "name": "Enterprise"})
    with patcher:
        result = json.loads(await execute_request("pipeline.update", {
            "entity": "deal", "pipeline": "Enterprise Sales", "new_name": "Enterprise"}))
    assert result["ok"] is True and result["data"]["name"] == "Enterprise"


@pytest.mark.parametrize("endpoint_id", ["pipeline.create", "pipeline.update", "pipeline.set_active"])
def test_a_pipeline_gets_no_record_link_and_has_its_schema(endpoint_id):
    text = json.dumps({"ok": True, "status": 200, "data": {"id": 9, "name": "Enterprise Sales"}})
    assert links_for(endpoint_id, tools._REGISTRY[endpoint_id], {"entity": "deal"}, text) == []
    assert tools._REGISTRY_ID_TO_META_TOOL[endpoint_id] in tools._ORIGINAL_TOOL_PARAMETERS
