"""Security headers and request body size limit middleware (pure ASGI)."""

import json
from collections.abc import Awaitable, Callable, MutableMapping
from typing import Any

from src.core.config import get_settings

ASGIScope = MutableMapping[str, Any]
ASGIMessage = MutableMapping[str, Any]
ASGIReceive = Callable[[], Awaitable[ASGIMessage]]
ASGISend = Callable[[ASGIMessage], Awaitable[None]]
ASGIApp = Callable[[ASGIScope, ASGIReceive, ASGISend], Awaitable[None]]

DOCS_PATHS = frozenset({"/docs", "/redoc", "/openapi.json"})
UI_CSP = (
    "default-src 'self'; script-src 'unsafe-inline'; style-src 'unsafe-inline';"
    " frame-ancestors 'none'; base-uri 'self'"
)
API_CSP = "default-src 'none'; frame-ancestors 'none'"


class _BodyTooLarge(Exception):
    """Internal control-flow signal raised when streamed body exceeds the limit."""


def _security_headers(path: str) -> list[tuple[bytes, bytes]]:
    headers: list[tuple[bytes, bytes]] = [
        (b"x-content-type-options", b"nosniff"),
        (b"x-frame-options", b"DENY"),
        (b"referrer-policy", b"no-referrer"),
        (b"permissions-policy", b"geolocation=(), microphone=(), camera=()"),
    ]
    if path.startswith("/api/"):
        headers.append((b"cache-control", b"no-store"))
    if path == "/ui":
        headers.append((b"content-security-policy", UI_CSP.encode("latin1")))
    elif path not in DOCS_PATHS:
        headers.append((b"content-security-policy", API_CSP.encode("latin1")))
    return headers


class SecurityHeadersAndSizeMiddleware:
    """Enforces MAX_REQUEST_BODY_BYTES and injects defense-in-depth HTTP headers."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: ASGIScope, receive: ASGIReceive, send: ASGISend) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        path = str(scope.get("path", "/"))
        sec_headers = _security_headers(path)
        max_bytes = get_settings().max_request_body_bytes

        async def _send_413() -> None:
            body = json.dumps(
                {
                    "error": "payload_too_large",
                    "detail": "request body exceeds maximum allowed size",
                },
                separators=(",", ":"),
            ).encode("utf-8")
            await send(
                {
                    "type": "http.response.start",
                    "status": 413,
                    "headers": [
                        (b"content-type", b"application/json"),
                        (b"content-length", str(len(body)).encode("latin1")),
                        *sec_headers,
                    ],
                }
            )
            await send({"type": "http.response.body", "body": body})

        # Upfront Content-Length check
        for raw_key, raw_value in scope.get("headers", []):
            if raw_key.lower() == b"content-length":
                try:
                    if int(raw_value.decode("latin1").strip()) > max_bytes:
                        await _send_413()
                        return
                except ValueError:
                    pass
                break

        received = 0
        response_started = False

        async def receive_wrapper() -> ASGIMessage:
            nonlocal received
            message = await receive()
            if message["type"] == "http.request":
                chunk = message.get("body", b"")
                received += len(chunk)
                if received > max_bytes:
                    raise _BodyTooLarge
            return message

        async def send_wrapper(message: ASGIMessage) -> None:
            nonlocal response_started
            if message["type"] == "http.response.start":
                response_started = True
                headers = list(message.get("headers", []))
                existing = {k.lower() for k, _ in headers}
                for key, val in sec_headers:
                    if key.lower() not in existing:
                        headers.append((key, val))
                message["headers"] = headers
            await send(message)

        try:
            await self.app(scope, receive_wrapper, send_wrapper)
        except _BodyTooLarge:
            if not response_started:
                await _send_413()
