"""Structured JSON logging, request correlation IDs, and Prometheus metrics."""

import json
import logging
import sys
import threading
import time
import uuid
from collections import defaultdict
from collections.abc import Awaitable, Callable, MutableMapping
from contextvars import ContextVar
from datetime import UTC, datetime
from typing import Any

from src.core.tracing import (
    format_traceparent,
    new_span_id,
    new_trace_id,
    parse_traceparent,
    schedule_span_export,
    span_id_var,
    trace_id_var,
)

request_id_var: ContextVar[str] = ContextVar("request_id", default="-")

HISTOGRAM_BUCKETS: tuple[float, ...] = (
    0.005,
    0.01,
    0.025,
    0.05,
    0.1,
    0.25,
    0.5,
    1.0,
    2.5,
    5.0,
)

_access_logger = logging.getLogger("ledger.access")


def configure_logging() -> None:
    """Configure a single-line JSON handler for access logs without duplicating handlers."""
    if _access_logger.handlers:
        return
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter("%(message)s"))
    _access_logger.addHandler(handler)
    _access_logger.setLevel(logging.INFO)
    _access_logger.propagate = False


def _escape_label(value: str) -> str:
    return value.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


class MetricsRegistry:
    """Zero-dependency thread-safe Prometheus text exposition registry."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._http_requests: dict[tuple[str, str, str], int] = defaultdict(int)
        self._http_duration_buckets: dict[tuple[str, str], list[int]] = defaultdict(
            lambda: [0] * (len(HISTOGRAM_BUCKETS) + 1)
        )
        self._http_duration_sum: dict[tuple[str, str], float] = defaultdict(float)
        self._http_duration_count: dict[tuple[str, str], int] = defaultdict(int)
        self._operations: dict[tuple[str, str], int] = defaultdict(int)

    def observe_http(
        self, method: str, path: str, status_code: int, duration_seconds: float
    ) -> None:
        status = str(status_code)
        route_key = (method, path)
        with self._lock:
            self._http_requests[(method, path, status)] += 1
            buckets = self._http_duration_buckets[route_key]
            for idx, upper in enumerate(HISTOGRAM_BUCKETS):
                if duration_seconds <= upper:
                    buckets[idx] += 1
            buckets[-1] += 1  # +Inf
            self._http_duration_sum[route_key] += duration_seconds
            self._http_duration_count[route_key] += 1

    def inc_operation(self, operation: str, status: str) -> None:
        with self._lock:
            self._operations[(operation, status)] += 1

    def render(self) -> str:
        lines: list[str] = []
        with self._lock:
            http_reqs = sorted(self._http_requests.items())
            duration_keys = sorted(self._http_duration_count.keys())
            duration_buckets = {k: list(self._http_duration_buckets[k]) for k in duration_keys}
            duration_sum = dict(self._http_duration_sum)
            duration_count = dict(self._http_duration_count)
            ops = sorted(self._operations.items())

        lines.append("# HELP ledger_http_requests_total Total HTTP requests handled.")
        lines.append("# TYPE ledger_http_requests_total counter")
        for (method, path, status), count in http_reqs:
            m, p, s = _escape_label(method), _escape_label(path), _escape_label(status)
            lines.append(
                f'ledger_http_requests_total{{method="{m}",path="{p}",status="{s}"}} {count}'
            )

        lines.append("# HELP ledger_http_request_duration_seconds HTTP request latency histogram.")
        lines.append("# TYPE ledger_http_request_duration_seconds histogram")
        metric = "ledger_http_request_duration_seconds"
        for method, path in duration_keys:
            m, p = _escape_label(method), _escape_label(path)
            buckets = duration_buckets[(method, path)]
            for idx, upper in enumerate(HISTOGRAM_BUCKETS):
                lines.append(
                    f'{metric}_bucket{{method="{m}",path="{p}",le="{upper}"}} {buckets[idx]}'
                )
            lines.append(f'{metric}_bucket{{method="{m}",path="{p}",le="+Inf"}} {buckets[-1]}')
            total_s = duration_sum[(method, path)]
            total_c = duration_count[(method, path)]
            lines.append(f'{metric}_sum{{method="{m}",path="{p}"}} {total_s:.6f}')
            lines.append(f'{metric}_count{{method="{m}",path="{p}"}} {total_c}')

        lines.append("# HELP ledger_operations_total Total domain ledger operations.")
        lines.append("# TYPE ledger_operations_total counter")
        for (operation, status), count in ops:
            op, st = _escape_label(operation), _escape_label(status)
            lines.append(f'ledger_operations_total{{operation="{op}",status="{st}"}} {count}')

        return "\n".join(lines) + "\n"


metrics = MetricsRegistry()

ASGIScope = MutableMapping[str, Any]
ASGIMessage = MutableMapping[str, Any]
ASGIReceive = Callable[[], Awaitable[ASGIMessage]]
ASGISend = Callable[[ASGIMessage], Awaitable[None]]
ASGIApp = Callable[[ASGIScope, ASGIReceive, ASGISend], Awaitable[None]]


class ObservabilityMiddleware:
    """Pure ASGI middleware for X-Request-ID, JSON access logs, and HTTP metrics."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: ASGIScope, receive: ASGIReceive, send: ASGISend) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        req_id = ""
        incoming_traceparent: str | None = None
        for raw_key, raw_value in scope.get("headers", []):
            lower = raw_key.lower()
            if lower == b"x-request-id":
                req_id = raw_value.decode("latin1").strip()[:128]
            elif lower == b"traceparent":
                incoming_traceparent = raw_value.decode("latin1").strip()
        if not req_id:
            req_id = str(uuid.uuid4())

        parsed_tp = parse_traceparent(incoming_traceparent)
        if parsed_tp is not None:
            trace_id, parent_span_id, trace_flags = parsed_tp
        else:
            trace_id = new_trace_id()
            parent_span_id = None
            trace_flags = "01"
        span_id = new_span_id()
        response_traceparent = format_traceparent(trace_id, span_id, trace_flags)

        token = request_id_var.set(req_id)
        trace_token = trace_id_var.set(trace_id)
        span_token = span_id_var.set(span_id)
        status_code = 500
        start = time.perf_counter()
        start_ns = time.time_ns()

        async def send_wrapper(message: ASGIMessage) -> None:
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = int(message["status"])
                headers = list(message.get("headers", []))
                headers.append((b"x-request-id", req_id.encode("latin1")))
                headers.append((b"traceparent", response_traceparent.encode("latin1")))
                message["headers"] = headers
            await send(message)

        try:
            await self.app(scope, receive, send_wrapper)
        finally:
            duration = time.perf_counter() - start
            end_ns = time.time_ns()
            request_id_var.reset(token)
            trace_id_var.reset(trace_token)
            span_id_var.reset(span_token)
            method = str(scope.get("method", "UNKNOWN"))
            route = scope.get("route")
            route_path = str(getattr(route, "path", scope.get("path", "/")))
            tenant_id = str(scope.get("ledger_tenant_id", "default"))
            metrics.observe_http(method, route_path, status_code, duration)
            payload = {
                "timestamp": datetime.now(UTC).isoformat(),
                "level": "INFO",
                "request_id": req_id,
                "trace_id": trace_id,
                "span_id": span_id,
                "tenant_id": tenant_id,
                "method": method,
                "path": route_path,
                "status_code": status_code,
                "duration_ms": round(duration * 1000, 3),
            }
            _access_logger.info(json.dumps(payload, separators=(",", ":")))
            schedule_span_export(
                trace_id=trace_id,
                span_id=span_id,
                parent_span_id=parent_span_id,
                name=f"{method} {route_path}",
                start_time_unix_nano=start_ns,
                end_time_unix_nano=end_ns,
                status_code=status_code,
                attributes={
                    "http.method": method,
                    "http.route": route_path,
                    "http.status_code": status_code,
                    "ledger.request_id": req_id,
                    "ledger.tenant_id": tenant_id,
                },
            )
