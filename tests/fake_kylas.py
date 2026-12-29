"""A fake Kylas for the configuration write tools (app.config_write.call)."""

import json
from unittest.mock import AsyncMock, MagicMock, patch

import httpx


def fake_kylas(routes):
    """Patch app.config_write.get_client with a fake Kylas answering routes
    {(METHOD, path): (status, body)}; body None is an empty response, and an
    exception instead of (status, body) is raised (Kylas not answering).
    Returns (patcher, calls) where calls lists (METHOD, path, json body)."""
    calls = []

    def answer(method):
        def send(path, json=None):
            calls.append((method, path, json))
            if isinstance(routes[(method, path)], Exception):
                raise routes[(method, path)]
            status, body = routes[(method, path)]
            content = b"" if body is None else _dumps(body)
            return httpx.Response(status, content=content,
                                  request=httpx.Request(method, f"https://api.kylas.io{path}"))
        return send

    client = MagicMock()
    for method in ("GET", "POST", "PUT", "DELETE"):
        setattr(client, method.lower(), AsyncMock(side_effect=answer(method)))
    ctx = MagicMock()
    ctx.__aenter__ = AsyncMock(return_value=client)
    ctx.__aexit__ = AsyncMock(return_value=False)
    return patch("app.config_write.get_client", return_value=ctx), calls


def _dumps(body):
    return json.dumps(body).encode()
