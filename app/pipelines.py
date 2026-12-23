"""Create lead and deal pipelines, change them, and turn them on or off
(sd-sales /v1/pipelines; both entities use the same endpoints).

Kylas creates a pipeline from its name only: turned off, with an Open stage,
the three closed stages (won, unqualified, lost) and default lost and
unqualified reasons. Stages and reasons are saved by a PUT that replaces
the whole pipeline (a stage left out is deleted, a setting left out such as
sequentialStageFlow is reset), so every write starts from the pipeline as
Kylas returned it, applies only what was asked, and sends the rest back as
read.

Checked before Kylas is called, as Kylas's pipeline form and sd-sales do
(PipelineStageValidator, PipelineService.updatePipeline): names and reasons
3-255 characters, stage descriptions 3-2550, win likelihood 0-100, at least
one open stage, at most 40 stages, no two stages or reasons alike. Open
stages come first, then the closed ones in their fixed order; a closed
stage keeps its type and win likelihood. Once a pipeline is on, Kylas
refuses removing its stages or reasons.

The *_logic functions take execute_request's payload and return a compact
dict; errors are raised as in app.fields.
"""
import json
from typing import Any, Dict, List, Literal, Optional, Tuple

from typing_extensions import NotRequired, TypedDict  # pydantic needs these before Python 3.12

from app.client import KylasAPIError
from app.config_write import WRITE_HINTS, AlreadyExistsError, call, flag, norm, only
from app.server import mcp

_ENTITY_TYPES = {"lead": "LEAD", "deal": "DEAL"}
_PIPELINES = "/v1/pipelines"
_PAGE_SIZE = 100

# Closed stages always come last, in this order (sd-sales PipelineStageValidator).
_CLOSED_TYPES = ("CLOSED_WON", "CLOSED_UNQUALIFIED", "CLOSED_LOST")
_MAX_STAGES = 40
_NAME = (3, 255)
_DESCRIPTION = (3, 2550)
_REASON = (3, 255)
# (the kind as the inputs name it, Kylas's key for that list)
_REASON_KINDS = (("lost", "lostReasons"), ("unqualified", "unqualifiedReasons"))

_NEW_STAGE_KEYS = ("name", "win_likelihood", "description")
_STAGE_CHANGE_KEYS = ("stage", "name", "win_likelihood", "description")


# --- checking the payload ----------------------------------------------------------------

def _entity(value: Any) -> str:
    key = str(value or "").strip().lower()
    if key not in _ENTITY_TYPES:
        raise ValueError(f"entity must be lead or deal; got {value!r}")
    return key


def _text(value: Any, key: str, limits: Tuple[int, int]) -> str:
    text = " ".join(str(value or "").split())
    low, high = limits
    if not low <= len(text) <= high:
        raise ValueError(f"{key} must be {low} to {high} characters; got {text[:60]!r}")
    return text


def _description(value: Any, key: str) -> Optional[str]:
    """A stage description; "" clears it (None)."""
    text = str(value).strip()
    if not text:
        return None
    low, high = _DESCRIPTION
    if not low <= len(text) <= high:
        raise ValueError(f"{key} must be {low} to {high} characters; got {len(text)}")
    return text


def _win(value: Any, key: str) -> int:
    try:
        number = None if isinstance(value, bool) else int(str(value).strip())
    except ValueError:
        number = None
    if number is None or not 0 <= number <= 100:
        raise ValueError(f"{key} must be a whole number from 0 to 100; got {value!r}")
    return number


def _items(values: Any, key: str, keys: Tuple[str, ...]) -> List[Dict[str, Any]]:
    if values is None:
        return []
    if not isinstance(values, list) or not all(isinstance(item, dict) for item in values):
        raise ValueError(f"{key} must be a list of objects with {', '.join(keys)}")
    for item in values:
        only(item, keys, key)
    return values


def _names(values: Any, key: str, limits: Optional[Tuple[int, int]] = None) -> List[str]:
    """A list of names; limits checks each as a new name would be."""
    if values is None:
        return []
    if not isinstance(values, list):
        raise ValueError(f"{key} must be a list of names")
    return [_text(value, key, limits) if limits else " ".join(str(value or "").split()) for value in values]


def _new_stage(item: Dict[str, Any], key: str) -> Dict[str, Any]:
    stage: Dict[str, Any] = {
        "id": None,
        "name": _text(item.get("name"), f"{key} name", _NAME),
        "forecastingType": "OPEN",
        "winLikelihood": _win(item.get("win_likelihood"), f"{key} win_likelihood"),
    }
    if item.get("description") is not None:
        stage["description"] = _description(item["description"], f"{key} description")
    return stage


# --- reading Kylas -----------------------------------------------------------------------

async def _pipelines(entity: str) -> List[Dict[str, Any]]:
    """Every pipeline of the entity, on and off (pipeline.lookup lists only
    the ones on), each with its stages and reasons."""
    found: List[Dict[str, Any]] = []
    page = 0
    while True:
        data = await call("GET", f"{_PIPELINES}?entityType={_ENTITY_TYPES[entity]}&page={page}&size={_PAGE_SIZE}",
                          f"List {entity} pipelines")
        if isinstance(data, list):
            return [p for p in data if isinstance(p, dict)]
        found += [p for p in (data or {}).get("content", []) if isinstance(p, dict)]
        page += 1
        if page >= int((data or {}).get("totalPages") or 0):
            return found


def _find(entity: str, pipelines: List[Dict[str, Any]], wanted: Any) -> Dict[str, Any]:
    if not norm(wanted):
        raise ValueError("pipeline is required: the pipeline's name")
    for pipeline in pipelines:  # Kylas keeps names unique per entity, case ignored
        if norm(pipeline.get("name")) == norm(wanted):
            return pipeline
    names = ", ".join(f"{p.get('name')}{'' if p.get('active') else ' (off)'}" for p in pipelines)
    raise ValueError(f"No {entity} pipeline named {wanted!r}. Pipelines: {names or 'none'}")


def _stages(pipeline: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Copies of the pipeline's stages in their order."""
    return [dict(stage) for stage in sorted(pipeline.get("stages") or [], key=lambda s: s.get("position") or 0)]


def _brief(entity: str, pipeline: Dict[str, Any]) -> Dict[str, Any]:
    return {"entity": entity, "id": pipeline.get("id"), "name": pipeline.get("name"),
            "active": bool(pipeline.get("active"))}


def _summary(entity: str, pipeline: Dict[str, Any]) -> Dict[str, Any]:
    stages = [{key: value for key, value in (("id", stage.get("id")), ("name", stage.get("name")),
                                             ("type", stage.get("forecastingType")),
                                             ("win_likelihood", stage.get("winLikelihood")),
                                             ("description", stage.get("description"))) if value is not None}
              for stage in _stages(pipeline)]
    return {**_brief(entity, pipeline), "stages": stages, "lost_reasons": list(pipeline.get("lostReasons") or []),
            "unqualified_reasons": list(pipeline.get("unqualifiedReasons") or [])}


# --- building the stages and reasons ------------------------------------------------------

def _arranged(opened: List[Dict[str, Any]], closed: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Open stages in their order, then the closed ones in Kylas's order, numbered from 1."""
    rank = {kind: index for index, kind in enumerate(_CLOSED_TYPES)}
    stages = [*opened, *sorted(closed, key=lambda stage: rank.get(stage.get("forecastingType"), -1))]
    for position, stage in enumerate(stages, 1):
        stage["position"] = position
    return stages


def _check_stages(stages: List[Dict[str, Any]], label: str) -> None:
    if not any(stage.get("forecastingType") == "OPEN" for stage in stages):
        raise ValueError(f"{label} needs at least one open stage")
    if len(stages) > _MAX_STAGES:
        raise ValueError(f"{label} can have at most {_MAX_STAGES} stages, closed ones included; "
                         f"this would make {len(stages)}")
    seen = set()
    for stage in stages:
        key = norm(stage.get("name"))
        if key in seen:
            raise ValueError(f"Two stages of {label} would be named {stage.get('name')!r}")
        seen.add(key)


def _reasons(current: List[str], add: List[str], remove: List[str], kind: str, label: str,
             active: bool) -> Tuple[List[str], List[str]]:
    """(the reasons after the change, added ones skipped because they are already there)."""
    if {norm(r) for r in add} & {norm(r) for r in remove}:
        raise ValueError(f"A reason is in both add_{kind}_reasons and remove_{kind}_reasons; name each once")
    if remove and active:
        raise ValueError(f"{label} is on: Kylas does not let its {kind} reasons be removed. Turn it off with "
                         "pipeline.set_active first (refused while records use it)")
    have = {norm(reason) for reason in current}
    missing = [reason for reason in remove if norm(reason) not in have]
    if missing:
        raise ValueError(f"remove_{kind}_reasons: {label} has no {kind} reason {missing[0]!r}. "
                         f"Its {kind} reasons: {', '.join(current)}")
    gone = {norm(reason) for reason in remove}
    after = [reason for reason in current if norm(reason) not in gone]
    kept = {norm(reason) for reason in after}
    skipped: List[str] = []
    for reason in add:
        if norm(reason) in kept:
            skipped.append(reason)
        else:
            after.append(reason)
            kept.add(norm(reason))
    if not after:
        raise ValueError(f"{label} needs at least one {kind} reason")
    return after, skipped


def _partial(error: Exception, done: str, step: str, fix: str) -> Exception:
    """The error of a later step of a create, saying what was already made."""
    message = f"{done}, but {step} failed: {getattr(error, 'message', error)}. {fix}"
    if isinstance(error, KylasAPIError):
        return KylasAPIError(message, error.status_code, error.response_body)
    return ValueError(message)


# --- pipeline.create / pipeline.update / pipeline.set_active -----------------------------

_CREATE_KEYS = ("entity", "name", "stages", "lost_reasons", "unqualified_reasons", "activate")


def _created_body(pipeline: Dict[str, Any], wanted: List[Dict[str, Any]],
                  reasons: Dict[str, List[str]]) -> Optional[Dict[str, Any]]:
    """The new pipeline as Kylas made it, with the given stages and reasons;
    None when neither was given."""
    if not wanted and not any(reasons.values()):
        return None
    stages = _stages(pipeline)
    opened = [stage for stage in stages if stage.get("forecastingType") == "OPEN"]
    closed = [stage for stage in stages if stage.get("forecastingType") != "OPEN"]
    if wanted:
        # A given stage named like one Kylas made (its "Open") keeps that stage, and its description.
        made = {norm(stage.get("name")): stage for stage in opened}
        opened = []
        for stage in wanted:
            kept = made.get(norm(stage["name"]), {})
            opened.append({**kept, **stage, "id": kept.get("id")})
    stages = _arranged(opened, closed)
    _check_stages(stages, repr(pipeline.get("name")))
    body = {**pipeline, "stages": stages}
    for kind, key in _REASON_KINDS:
        if reasons[kind]:
            body[key] = reasons[kind]
    return body


async def create_pipeline_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    only(payload, _CREATE_KEYS, "pipeline.create")
    entity = _entity(payload.get("entity"))
    name = _text(payload.get("name"), "name", _NAME)
    wanted = [_new_stage(item, "stages") for item in _items(payload.get("stages"), "stages", _NEW_STAGE_KEYS)]
    if payload.get("stages") is not None and not wanted:
        raise ValueError("stages, when given, needs at least one open stage")
    if len(wanted) > _MAX_STAGES - len(_CLOSED_TYPES):
        raise ValueError(f"at most {_MAX_STAGES - len(_CLOSED_TYPES)} open stages: a pipeline has at most "
                         f"{_MAX_STAGES} stages, the {len(_CLOSED_TYPES)} closed ones included")
    if wanted:
        _check_stages(wanted, repr(name))
    reasons: Dict[str, List[str]] = {}
    skipped: List[str] = []
    for kind, _ in _REASON_KINDS:
        given = _names(payload.get(f"{kind}_reasons"), f"{kind}_reasons", _REASON)
        reasons[kind], repeats = _reasons([], given, [], kind, repr(name), False) if given else ([], [])
        skipped += repeats
    activate = flag(payload, "activate") is not False

    taken = [p for p in await _pipelines(entity) if norm(p.get("name")) == norm(name)]
    if taken:
        raise AlreadyExistsError(
            f"A {entity} pipeline named {taken[0].get('name')!r} already exists (id {taken[0].get('id')}). "
            "Use it, or change it with pipeline.update.",
            _brief(entity, taken[0]),
        )
    created = await call("POST", _PIPELINES, f"Create {entity} pipeline",
                         {"entityType": _ENTITY_TYPES[entity], "name": name})
    pipeline = created if isinstance(created, dict) else {}
    made = f"Pipeline {name!r} was created (id {pipeline.get('id')})"
    try:
        body = _created_body(pipeline, wanted, reasons)
        if body is not None:
            saved = await call("PUT", f"{_PIPELINES}/{pipeline.get('id')}", f"Update {entity} pipeline", body)
            pipeline = saved if isinstance(saved, dict) and saved.get("id") else body
    except (ValueError, KylasAPIError) as error:
        raise _partial(error, f"{made}, turned off", "saving its stages and reasons",
                       "Change it with pipeline.update, then turn it on with pipeline.set_active.") from error
    if activate:
        try:
            answer = await call("POST", f"{_PIPELINES}/{pipeline.get('id')}/activate", f"Activate {entity} pipeline")
        except KylasAPIError as error:
            raise _partial(error, made, "turning it on", "Turn it on with pipeline.set_active.") from error
        pipeline = answer if isinstance(answer, dict) and answer.get("id") else {**pipeline, "active": True}
    result = _summary(entity, pipeline)
    return {**result, "skipped_reasons": skipped} if skipped else result


_UPDATE_KEYS = ("new_name", "add_stages", "update_stages", "remove_stages", "stage_order", "add_lost_reasons",
                "remove_lost_reasons", "add_unqualified_reasons", "remove_unqualified_reasons")


def _stage_edits(payload: Dict[str, Any]) -> Dict[str, List[Any]]:
    """update's stage inputs, checked before Kylas is called."""
    changes = _items(payload.get("update_stages"), "update_stages", _STAGE_CHANGE_KEYS)
    if any(not norm(change.get("stage")) for change in changes):
        raise ValueError("update_stages: each change needs stage, the stage's current name")
    return {
        "update": changes,
        "add": [_new_stage(item, "add_stages")
                for item in _items(payload.get("add_stages"), "add_stages", _NEW_STAGE_KEYS)],
        "remove": _names(payload.get("remove_stages"), "remove_stages"),
        "order": _names(payload.get("stage_order"), "stage_order"),
    }


def _edited_stages(pipeline: Dict[str, Any], edits: Dict[str, List[Any]], label: str) -> List[Dict[str, Any]]:
    """The pipeline's stages with the edits applied: changes, removals and
    additions, then the new order; closed stages stay last."""
    stages = _stages(pipeline)
    by_name = {norm(stage.get("name")): stage for stage in stages}
    named: Dict[str, str] = {}  # a stage is named once across update_stages and remove_stages

    def stage_named(text: Any, key: str) -> Dict[str, Any]:
        stage = by_name.get(norm(text))
        if stage is None:
            listed = ", ".join(str(s.get("name")) for s in stages)
            raise ValueError(f"{key}: {label} has no stage {text!r}. Its stages: {listed}")
        if norm(text) in named:
            raise ValueError(f"{text!r} is in both {named[norm(text)]} and {key}; name each stage once")
        named[norm(text)] = key
        return stage

    for change in edits["update"]:
        stage = stage_named(change["stage"], "update_stages")
        if change.get("name") is not None:
            stage["name"] = _text(change["name"], "update_stages name", _NAME)
        if change.get("description") is not None:
            stage["description"] = _description(change["description"], "update_stages description")
        if change.get("win_likelihood") is not None:
            win = _win(change["win_likelihood"], "update_stages win_likelihood")
            if stage.get("forecastingType") != "OPEN" and win != stage.get("winLikelihood"):
                raise ValueError(f"update_stages: {change['stage']!r} is a closed stage; "
                                 f"its win likelihood stays {stage.get('winLikelihood')}")
            stage["winLikelihood"] = win
    dropped = []
    for text in edits["remove"]:
        stage = stage_named(text, "remove_stages")
        if stage.get("forecastingType") != "OPEN":
            raise ValueError(f"remove_stages: {text!r} is a closed stage; closed stages cannot be removed")
        dropped.append(stage)
    if dropped and pipeline.get("active"):
        raise ValueError(f"{label} is on: Kylas does not let its stages be removed. Turn it off with "
                         "pipeline.set_active first (refused while records use it)")

    opened = [s for s in stages if s.get("forecastingType") == "OPEN" and not any(s is d for d in dropped)]
    opened += edits["add"]
    closed = [s for s in stages if s.get("forecastingType") != "OPEN"]
    _check_stages([*opened, *closed], label)  # before stage_order, which finds stages by name
    if edits["order"]:
        current = {norm(stage.get("name")): stage for stage in opened}
        if len(edits["order"]) != len(current) or {norm(name) for name in edits["order"]} != set(current):
            raise ValueError("stage_order must name every open stage once, by its name after this change: "
                             + ", ".join(str(stage.get("name")) for stage in opened))
        opened = [current[norm(name)] for name in edits["order"]]
    return _arranged(opened, closed)


async def update_pipeline_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    only(payload, ("entity", "pipeline", *_UPDATE_KEYS), "pipeline.update")
    entity = _entity(payload.get("entity"))
    if all(payload.get(key) is None for key in _UPDATE_KEYS):
        raise ValueError(f"Nothing to change: give at least one of {', '.join(_UPDATE_KEYS)}")
    new_name = _text(payload["new_name"], "new_name", _NAME) if payload.get("new_name") is not None else None
    edits = _stage_edits(payload)
    reasons = {kind: (_names(payload.get(f"add_{kind}_reasons"), f"add_{kind}_reasons", _REASON),
                      _names(payload.get(f"remove_{kind}_reasons"), f"remove_{kind}_reasons"))
               for kind, _ in _REASON_KINDS}

    pipelines = await _pipelines(entity)
    pipeline = _find(entity, pipelines, payload.get("pipeline"))
    label, active = repr(pipeline.get("name")), bool(pipeline.get("active"))
    if new_name and any(p.get("id") != pipeline.get("id") and norm(p.get("name")) == norm(new_name)
                        for p in pipelines):
        raise ValueError(f"Another {entity} pipeline is already named {new_name!r}")
    new_stages = _edited_stages(pipeline, edits, label)

    body = {**pipeline, "name": new_name or pipeline.get("name"), "stages": new_stages}
    skipped: List[str] = []
    for kind, key in _REASON_KINDS:
        add, remove = reasons[kind]
        body[key], repeats = _reasons(list(pipeline.get(key) or []), add, remove, kind, label, active)
        skipped += repeats

    if _summary(entity, body) == _summary(entity, pipeline):
        # Nothing differs from what Kylas has: same answer as a re-run, no write.
        result = _summary(entity, pipeline)
    else:
        saved = await call("PUT", f"{_PIPELINES}/{pipeline.get('id')}", f"Update {entity} pipeline", body)
        result = _summary(entity, saved if isinstance(saved, dict) and saved.get("id") else body)
    return {**result, "skipped_reasons": skipped} if skipped else result


async def set_pipeline_active_logic(payload: Dict[str, Any]) -> Dict[str, Any]:
    only(payload, ("entity", "pipeline", "active"), "pipeline.set_active")
    entity = _entity(payload.get("entity"))
    active = flag(payload, "active")
    if active is None:
        raise ValueError("active is required: true turns the pipeline on, false turns it off")
    pipeline = _find(entity, await _pipelines(entity), payload.get("pipeline"))
    if bool(pipeline.get("active")) == active:
        return {**_summary(entity, pipeline), "changed": False}
    action = "activate" if active else "deactivate"
    answer = await call("POST", f"{_PIPELINES}/{pipeline.get('id')}/{action}", f"{action.capitalize()} {entity} pipeline")
    now = answer if isinstance(answer, dict) and answer.get("id") else {**pipeline, "active": active}
    return {**_summary(entity, now), "changed": True}


# ---------------------------------------------------------------------------
# Hidden tools: their parameters are the pipeline.* input schemas
# ---------------------------------------------------------------------------

PipelineEntity = Literal["lead", "deal"]


class NewStage(TypedDict):
    name: str
    win_likelihood: int
    description: NotRequired[str]


class StageChange(TypedDict):
    stage: str
    name: NotRequired[str]
    win_likelihood: NotRequired[int]
    description: NotRequired[str]


@mcp.tool(annotations=WRITE_HINTS)
async def create_pipeline(
    entity: PipelineEntity,
    name: str,
    stages: Optional[List[NewStage]] = None,
    lost_reasons: Optional[List[str]] = None,
    unqualified_reasons: Optional[List[str]] = None,
    activate: bool = True,
) -> str:
    """Create a pipeline. See the pipeline.create usage notes."""
    return json.dumps(await create_pipeline_logic({
        "entity": entity, "name": name, "stages": stages, "lost_reasons": lost_reasons,
        "unqualified_reasons": unqualified_reasons, "activate": activate,
    }))


@mcp.tool(annotations={**WRITE_HINTS, "destructiveHint": True, "idempotentHint": True})
async def update_pipeline(
    entity: PipelineEntity,
    pipeline: str,
    new_name: Optional[str] = None,
    add_stages: Optional[List[NewStage]] = None,
    update_stages: Optional[List[StageChange]] = None,
    remove_stages: Optional[List[str]] = None,
    stage_order: Optional[List[str]] = None,
    add_lost_reasons: Optional[List[str]] = None,
    remove_lost_reasons: Optional[List[str]] = None,
    add_unqualified_reasons: Optional[List[str]] = None,
    remove_unqualified_reasons: Optional[List[str]] = None,
) -> str:
    """Change a pipeline. See the pipeline.update usage notes."""
    return json.dumps(await update_pipeline_logic({
        "entity": entity, "pipeline": pipeline, "new_name": new_name, "add_stages": add_stages,
        "update_stages": update_stages, "remove_stages": remove_stages, "stage_order": stage_order,
        "add_lost_reasons": add_lost_reasons,
        "remove_lost_reasons": remove_lost_reasons, "add_unqualified_reasons": add_unqualified_reasons,
        "remove_unqualified_reasons": remove_unqualified_reasons,
    }))


@mcp.tool(annotations={**WRITE_HINTS, "destructiveHint": True, "idempotentHint": True})
async def set_pipeline_active(entity: PipelineEntity, pipeline: str, active: bool) -> str:
    """Turn a pipeline on or off. See the pipeline.set_active usage notes."""
    return json.dumps(await set_pipeline_active_logic({"entity": entity, "pipeline": pipeline, "active": active}))
