"""Carry the caller's Crucible credential from the HTTP request to the tree.

Tiled runs here without any authentication of its own. This ASGI middleware sits
in front of it, takes the caller's Crucible API key or access token from the
request, keeps it in a context variable for the length of the request, and removes
it from the request before Tiled sees it. (Left in place, Tiled's single-user mode
would compare it with its own single-user key and reject it.)

Accepted forms, all carrying a Crucible API key or Crucible access token:

    Authorization: Bearer <credential>    (what Crucible clients send)
    Authorization: Apikey <credential>    (what the Tiled Python client sends for api_key=...)
    ?api_key=<credential>                 (Tiled's browser/URL form)

Every Crucible API call made while serving the request uses this credential, so
Crucible decides what the caller can see. A request without one is served as an
anonymous caller, which sees what Crucible shows anonymous callers.
"""

from __future__ import annotations

import contextvars
from urllib.parse import parse_qsl, urlencode

credential_var: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "crucible_credential", default=None
)


# The request's path, so a node can tell whether it is what the request asks for or a
# step on the way: Tiled looks up every segment of a path in turn and does not say.
path_var: contextvars.ContextVar[str] = contextvars.ContextVar("crucible_request_path", default="")


def current_credential() -> str | None:
    return credential_var.get()


def is_request_target(segment: str) -> bool:
    """Whether segment is the last segment of the request's path (True when it is absent)."""
    parts = [p for p in path_var.get().split("/") if p]
    return segment not in parts or parts[-1] == segment


def _split_authorization(value: str) -> str | None:
    scheme, _, param = value.strip().partition(" ")
    if scheme.lower() in ("bearer", "apikey") and param.strip():
        return param.strip()
    return None


class CrucibleCredentialsMiddleware:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] not in ("http", "websocket"):
            return await self.app(scope, receive, send)

        credential = None
        headers = []
        for name, value in scope.get("headers", []):
            if name.lower() == b"authorization":
                credential = _split_authorization(value.decode("latin-1")) or credential
                continue  # never pass it on to Tiled
            headers.append((name, value))

        query_string = scope.get("query_string", b"")
        if b"api_key" in query_string:
            pairs = parse_qsl(query_string.decode("latin-1"), keep_blank_values=True)
            kept = []
            for key, value in pairs:
                if key == "api_key":
                    credential = credential or value or None
                else:
                    kept.append((key, value))
            query_string = urlencode(kept).encode("latin-1")

        scope = dict(scope, headers=headers, query_string=query_string)
        token = credential_var.set(credential)
        path_token = path_var.set(scope.get("path", ""))
        try:
            if scope["type"] == "http":
                await self.app(scope, receive, _private_responses(send))
            else:
                await self.app(scope, receive, send)
        finally:
            credential_var.reset(token)
            path_var.reset(path_token)


def _private_responses(send):
    """Mark every response as per-caller so no shared cache serves it to someone else.

    Tiled believes it is serving one anonymous audience, but what it returns depends
    on the caller's Crucible permissions.
    """

    async def wrapped(message):
        if message["type"] == "http.response.start":
            headers = [
                (k, v)
                for k, v in message.get("headers", [])
                if k.lower() not in (b"cache-control", b"vary")
            ]
            headers.append((b"cache-control", b"private, no-store"))
            headers.append((b"vary", b"Authorization"))
            message = dict(message, headers=headers)
        await send(message)

    return wrapped
