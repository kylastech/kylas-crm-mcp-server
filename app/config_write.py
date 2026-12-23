"""What the tools that change a tenant's configuration (fields, pipelines)
share: the Kylas call, the ALREADY_EXISTS answer, and the payload checks
each of them makes the same way."""
from typing import Any, Dict, Optional, Tuple

from app.client import get_client, handle_api_response


# MCP tool hints for a write that adds; an update or a turn on/off adds
# destructiveHint and idempotentHint.
WRITE_HINTS = {"readOnlyHint": False, "destructiveHint": False, "idempotentHint": False, "openWorldHint": True}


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


def flag(payload: Dict[str, Any], key: str) -> Optional[bool]:
    value = payload.get(key)
    if value is None or isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text in ("true", "false"):
        return text == "true"
    raise ValueError(f"{key} must be true or false; got {value!r}")


async def call(method: str, path: str, operation: str, body: Optional[Dict[str, Any]] = None) -> Any:
    """One Kylas call; an empty success body (activate, delete) answers {}."""
    async with get_client() as client:
        send = getattr(client, method.lower())
        response = await (send(path) if body is None else send(path, json=body))
        if response.is_success and not response.content.strip():
            return {}
        return await handle_api_response(response, operation)
