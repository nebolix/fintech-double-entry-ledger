"""W3C traceparent propagation and optional zero-dependency OTLP/HTTP JSON export."""

import asyncio
import logging
import re
import secrets
from collections.abc import Awaitable, Callable
from contextvars import ContextVar
from typing import Any

import httpx

from src.core.config import get_settings

_TRACEPARENT_RE = re.compile(r"^([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$")
_ZERO_TRACE_ID = "0" * 32
_ZERO_SPAN_ID = "0" * 16

trace_id_var: ContextVar[str] = ContextVar("trace_id", default="-")
span_id_var: ContextVar[str] = ContextVar("span_id", default="-")

SpanExporter = Callable[[dict[str, Any]], Awaitable[None]]

_custom_exporter: SpanExporter | None = None
_pending_tasks: set[asyncio.Task[None]] = set()
_logger = logging.getLogger("ledger.tracing")


def new_trace_id() -> str:
    return secrets.token_hex(16)


def new_span_id() -> str:
    return secrets.token_hex(8)


def parse_traceparent(header: str | None) -> tuple[str, str, str] | None:
    """Parse a W3C traceparent header into ``(trace_id, parent_span_id, trace_flags)``."""
    if not header:
        return None
    match = _TRACEPARENT_RE.match(header.strip().lower())
    if match is None:
        return None
    version, trace_id, parent_span_id, flags = match.groups()
    if version == "ff" or trace_id == _ZERO_TRACE_ID or parent_span_id == _ZERO_SPAN_ID:
        return None
    return trace_id, parent_span_id, flags


def format_traceparent(trace_id: str, span_id: str, trace_flags: str = "01") -> str:
    return f"00-{trace_id}-{span_id}-{trace_flags}"


def current_traceparent() -> str | None:
    tid = trace_id_var.get()
    sid = span_id_var.get()
    if len(tid) == 32 and len(sid) == 16 and tid != "-" and sid != "-":
        return format_traceparent(tid, sid, "01")
    return None


def set_span_exporter(exporter: SpanExporter | None) -> None:
    """Register (or clear) an in-process span exporter (used for tests)."""
    global _custom_exporter
    _custom_exporter = exporter


def has_active_exporter() -> bool:
    return _custom_exporter is not None or bool(get_settings().otel_exporter_otlp_endpoint)


def build_otlp_span_payload(
    *,
    service_name: str,
    trace_id: str,
    span_id: str,
    parent_span_id: str | None,
    name: str,
    start_time_unix_nano: int,
    end_time_unix_nano: int,
    status_code: int,
    attributes: dict[str, str | int],
) -> dict[str, Any]:
    """Build an OTLP/HTTP JSON ExportTraceServiceRequest payload for one span."""
    otlp_attrs = []
    for k, v in attributes.items():
        if isinstance(v, int):
            otlp_attrs.append({"key": k, "value": {"intValue": str(v)}})
        else:
            otlp_attrs.append({"key": k, "value": {"stringValue": v}})

    span: dict[str, Any] = {
        "traceId": trace_id,
        "spanId": span_id,
        "name": name,
        "kind": 2,  # SPAN_KIND_SERVER
        "startTimeUnixNano": str(start_time_unix_nano),
        "endTimeUnixNano": str(end_time_unix_nano),
        "attributes": otlp_attrs,
        "status": {"code": 2 if status_code >= 500 else 1},
    }
    if parent_span_id:
        span["parentSpanId"] = parent_span_id

    return {
        "resourceSpans": [
            {
                "resource": {
                    "attributes": [{"key": "service.name", "value": {"stringValue": service_name}}]
                },
                "scopeSpans": [
                    {
                        "scope": {"name": "fintech-double-entry-ledger"},
                        "spans": [span],
                    }
                ],
            }
        ]
    }


async def _export_payload(payload: dict[str, Any]) -> None:
    exporter = _custom_exporter
    try:
        if exporter is not None:
            await exporter(payload)
            return
        endpoint = get_settings().otel_exporter_otlp_endpoint
        if not endpoint:
            return
        target = endpoint.rstrip("/")
        if not target.endswith("/v1/traces"):
            target = f"{target}/v1/traces"
        async with httpx.AsyncClient(timeout=2.0) as client:
            await client.post(
                target,
                json=payload,
                headers={"Content-Type": "application/json"},
            )
    except Exception as exc:  # noqa: BLE001
        _logger.debug("OTLP span export failed: %s: %s", type(exc).__name__, exc)


def schedule_span_export(
    *,
    trace_id: str,
    span_id: str,
    parent_span_id: str | None,
    name: str,
    start_time_unix_nano: int,
    end_time_unix_nano: int,
    status_code: int,
    attributes: dict[str, str | int],
) -> None:
    """Schedule best-effort asynchronous span export without blocking the request."""
    if not has_active_exporter():
        return
    settings = get_settings()
    payload = build_otlp_span_payload(
        service_name=settings.otel_service_name,
        trace_id=trace_id,
        span_id=span_id,
        parent_span_id=parent_span_id,
        name=name,
        start_time_unix_nano=start_time_unix_nano,
        end_time_unix_nano=end_time_unix_nano,
        status_code=status_code,
        attributes=attributes,
    )
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return
    task = loop.create_task(_export_payload(payload))
    _pending_tasks.add(task)
    task.add_done_callback(_pending_tasks.discard)
