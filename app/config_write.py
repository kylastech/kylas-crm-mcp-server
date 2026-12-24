"""What the tools that change a tenant's configuration (fields, pipelines,
products, profiles, teams, users) share: the Kylas call, the ALREADY_EXISTS
answer, and the payload checks each of them makes the same way."""
from difflib import get_close_matches
from typing import Any, Dict, List, Optional, Tuple

from app.client import KylasAPIError, get_client, handle_api_response


_LISTED = 30  # choices an error lists in full; a longer list gives the closest few

# MCP tool hints for a write that adds; an update or a turn on/off adds
# destructiveHint and idempotentHint.
WRITE_HINTS = {"readOnlyHint": False, "destructiveHint": False, "idempotentHint": False, "openWorldHint": True}
READ_HINTS = {"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True}


class AlreadyExistsError(Exception):
    """A create found one with the same name; "existing" says which."""

    def __init__(self, message: str, existing: Dict[str, Any]):
        super().__init__(message)
        self.message = message
        self.existing = existing

    def to_dict(self) -> Dict[str, Any]:
        return {"code": "ALREADY_EXISTS", "message": self.message, "existing": self.existing}


def norm(text: Any) -> str:
    """For comparing names: spacing collapsed, case ignored."""
    return " ".join(str(text or "").split()).casefold()


def only(payload: Dict[str, Any], allowed: Tuple[str, ...], endpoint: str) -> None:
    """Refuse a setting this id does not take, rather than drop it unseen."""
    extra = sorted(key for key, value in payload.items() if key not in allowed and value is not None)
    if extra:
        raise ValueError(f"{endpoint} does not set {', '.join(extra)}; it takes only {', '.join(allowed)}")


def text(value: Any, key: str, limits: Tuple[int, int]) -> str:
    """A name: spacing collapsed, its length within limits."""
    result = " ".join(str(value or "").split())
    low, high = limits
    if not low <= len(result) <= high:
        raise ValueError(f"{key} must be {low} to {high} characters; got {result[:60]!r}")
    return result


def clearable(value: Any, key: str, limits: Tuple[int, int]) -> Optional[str]:
    """A text kept as written (trimmed), its length within limits; "" clears it (None)."""
    result = str(value).strip()
    if not result:
        return None
    low, high = limits
    if not low <= len(result) <= high:
        raise ValueError(f"{key} must be {low} to {high} characters; got {len(result)}")
    return result


def choices(wanted: Any, names: List[str]) -> str:
    """The choices an error offers: every one, or for a long list the few closest to wanted."""
    if len(names) > _LISTED:
        close = get_close_matches(str(wanted), names, n=5, cutoff=0.5)
        return f"Closest: {', '.join(close)}" if close else f"{len(names)} options; none is close"
    return f"Options: {', '.join(names) or 'none'}"


def page_number(payload: Dict[str, Any]) -> int:
    """A search's page: 0-based, 0 when not given."""
    page = payload.get("page")
    if page is None:
        return 0
    if isinstance(page, bool) or not str(page).strip().isdigit():
        raise ValueError(f"page must be a whole number from 0; got {page!r}")
    return int(page)


def listing(key: str, rows: List[Dict[str, Any]], data: Dict[str, Any], page: int) -> Dict[str, Any]:
    """One page of a Kylas search, as a search tool answers: its rows under key, and where it is."""
    return {"count": len(rows), "total": data.get("totalElements", len(rows)), "page": page,
            "total_pages": data.get("totalPages", 1), key: rows}


def flag(payload: Dict[str, Any], key: str) -> Optional[bool]:
    value = payload.get(key)
    if value is None or isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text in ("true", "false"):
        return text == "true"
    raise ValueError(f"{key} must be true or false; got {value!r}")


def partial(error: Exception, done: str, step: str, fix: str) -> Exception:
    """The error of a later step of a write that already made something,
    saying what was made; a Kylas refusal keeps its status and body."""
    message = f"{done}, but {step} failed: {getattr(error, 'message', error)}. {fix}"
    if isinstance(error, KylasAPIError):
        return KylasAPIError(message, error.status_code, error.response_body)
    return ValueError(message)


async def standard_picklists() -> Dict[str, Any]:
    """sd-config's standard picklists by name (CURRENCY, COUNTRY, TIMEZONE, DATE_FORMAT, LANG, ...), each a
    list of {id, name (the code), displayName, disabled}. Kylas's UI loads them once at app start; a tool
    call has no such start, so each tool that needs them reads them here."""
    data = await call("GET", "/v1/picklists/standard", "Read standard picklists")
    return data if isinstance(data, dict) else {}


async def call(method: str, path: str, operation: str, body: Optional[Dict[str, Any]] = None) -> Any:
    """One Kylas call; an empty success body (activate, delete) answers {}."""
    async with get_client() as client:
        send = getattr(client, method.lower())
        response = await (send(path) if body is None else send(path, json=body))
        if response.is_success and not response.content.strip():
            return {}
        return await handle_api_response(response, operation)
