"""Per-client token-bucket rate limiter (pure ASGI middleware)."""

import hashlib
import json
import logging
import math
import threading
import time
from collections.abc import Awaitable, Callable, MutableMapping
from typing import Any

from src.core.config import get_settings
from src.core.observability import metrics
from src.core.redis_rate_limit import redis_rate_limiter

EXEMPT_PATHS = frozenset({"/health", "/metrics"})
MAX_BUCKETS = 10_000
_logger = logging.getLogger("ledger.rate_limit")


class TokenBucketLimiter:
    """Thread-safe in-memory token bucket rate limiter with bounded cardinality."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        # key -> (tokens, last_refill_epoch)
        self._buckets: dict[str, tuple[float, float]] = {}

    def reset(self) -> None:
        with self._lock:
            self._buckets.clear()

    def allow(
        self,
        key: str,
        *,
        rpm: int,
        burst: int,
        now: float | None = None,
    ) -> tuple[bool, int, int]:
        """Consume 1 token if available.

        Returns ``(allowed, remaining_tokens, reset_epoch_seconds)``.
        """
        current = time.time() if now is None else now
        refill_per_sec = max(rpm, 1) / 60.0
        capacity = float(max(burst, 1))

        with self._lock:
            if len(self._buckets) > MAX_BUCKETS:
                stale_before = current - 300.0
                self._buckets = {k: v for k, v in self._buckets.items() if v[1] >= stale_before}
                if len(self._buckets) > MAX_BUCKETS:
                    self._buckets.clear()

            tokens, last_ts = self._buckets.get(key, (capacity, current))
            elapsed = max(0.0, current - last_ts)
            tokens = min(capacity, tokens + elapsed * refill_per_sec)

            if tokens >= 1.0:
                tokens -= 1.0
                self._buckets[key] = (tokens, current)
                deficit = capacity - tokens
                reset_in = deficit / refill_per_sec if refill_per_sec > 0 else 0.0
                return True, int(tokens), int(math.ceil(current + reset_in))

            self._buckets[key] = (tokens, current)
            retry_in = (1.0 - tokens) / refill_per_sec if refill_per_sec > 0 else 1.0
            return False, 0, int(math.ceil(current + retry_in))


rate_limiter = TokenBucketLimiter()

ASGIScope = MutableMapping[str, Any]
ASGIMessage = MutableMapping[str, Any]
ASGIReceive = Callable[[], Awaitable[ASGIMessage]]
ASGISend = Callable[[ASGIMessage], Awaitable[None]]
ASGIApp = Callable[[ASGIScope, ASGIReceive, ASGISend], Awaitable[None]]


def _extract_client_key(scope: ASGIScope) -> str:
    auth_token = ""
    for raw_key, raw_value in scope.get("headers", []):
        lower = raw_key.lower()
        if lower == b"x-api-key":
            auth_token = raw_value.decode("latin1").strip()
            break
        if lower == b"authorization":
            value = raw_value.decode("latin1").strip()
            if value.lower().startswith("bearer "):
                auth_token = value[7:].strip()
                break
    if auth_token:
        digest = hashlib.sha256(auth_token.encode()).hexdigest()[:16]
        return f"key:{digest}"
    client = scope.get("client")
    host = client[0] if client else "unknown"
    return f"ip:{host}"


class RateLimitMiddleware:
    """Optional token-bucket rate-limiting middleware controlled by Settings."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: ASGIScope, receive: ASGIReceive, send: ASGISend) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        settings = get_settings()
        path = str(scope.get("path", "/"))
        if not settings.rate_limit_enabled or path in EXEMPT_PATHS:
            await self.app(scope, receive, send)
            return

        client_key = _extract_client_key(scope)
        if settings.rate_limit_backend.lower() == "redis":
            try:
                allowed, remaining, reset_epoch = await redis_rate_limiter.allow(
                    client_key,
                    rpm=settings.rate_limit_rpm,
                    burst=settings.rate_limit_burst,
                    redis_url=settings.redis_url,
                )
            except (OSError, TimeoutError, ValueError) as exc:
                _logger.warning(
                    "Redis rate limiter unavailable (%s: %s); falling back to memory",
                    type(exc).__name__,
                    exc,
                )
                metrics.inc_operation("rate_limit", "redis_fallback")
                allowed, remaining, reset_epoch = rate_limiter.allow(
                    client_key,
                    rpm=settings.rate_limit_rpm,
                    burst=settings.rate_limit_burst,
                )
        else:
            allowed, remaining, reset_epoch = rate_limiter.allow(
                client_key,
                rpm=settings.rate_limit_rpm,
                burst=settings.rate_limit_burst,
            )
        rate_headers = [
            (b"x-ratelimit-limit", str(settings.rate_limit_burst).encode("latin1")),
            (b"x-ratelimit-remaining", str(remaining).encode("latin1")),
            (b"x-ratelimit-reset", str(reset_epoch).encode("latin1")),
        ]

        if not allowed:
            metrics.inc_operation("rate_limit", "rejected")
            retry_after = max(1, reset_epoch - int(time.time()))
            body = json.dumps(
                {
                    "error": "rate_limit_exceeded",
                    "detail": "rate limit exceeded; retry later",
                },
                separators=(",", ":"),
            ).encode("utf-8")
            await send(
                {
                    "type": "http.response.start",
                    "status": 429,
                    "headers": [
                        (b"content-type", b"application/json"),
                        (b"content-length", str(len(body)).encode("latin1")),
                        (b"retry-after", str(retry_after).encode("latin1")),
                        *rate_headers,
                    ],
                }
            )
            await send({"type": "http.response.body", "body": body})
            return

        async def send_wrapper(message: ASGIMessage) -> None:
            if message["type"] == "http.response.start":
                headers = list(message.get("headers", []))
                headers.extend(rate_headers)
                message["headers"] = headers
            await send(message)

        await self.app(scope, receive, send_wrapper)
