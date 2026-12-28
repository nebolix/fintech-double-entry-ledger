"""Graceful async background worker that drains transactional outbox events."""

import asyncio
import contextlib
import json
import logging
import signal
import sys
from datetime import UTC, datetime

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.core.config import get_settings
from src.core.database import SessionFactory, engine
from src.core.tracing import new_span_id, new_trace_id, span_id_var, trace_id_var
from src.services.outbox_service import WebhookSender, dispatch_pending_events

_worker_logger = logging.getLogger("ledger.worker")


def _configure_worker_logging() -> None:
    if _worker_logger.handlers:
        return
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter("%(message)s"))
    _worker_logger.addHandler(handler)
    _worker_logger.setLevel(logging.INFO)
    _worker_logger.propagate = False


def _log(level: str, event: str, **fields: object) -> None:
    payload = {
        "timestamp": datetime.now(UTC).isoformat(),
        "level": level,
        "component": "outbox_worker",
        "trace_id": trace_id_var.get(),
        "span_id": span_id_var.get(),
        "event": event,
        **fields,
    }
    _worker_logger.info(json.dumps(payload, separators=(",", ":")))


async def run_worker(
    stop_event: asyncio.Event | None = None,
    *,
    poll_interval: float | None = None,
    batch_size: int | None = None,
    session_factory: async_sessionmaker[AsyncSession] = SessionFactory,
    sender: WebhookSender | None = None,
    max_cycles: int | None = None,
) -> int:
    """Drain pending outbox events until ``stop_event`` is set or ``max_cycles`` elapses."""
    settings = get_settings()
    interval = poll_interval if poll_interval is not None else settings.outbox_poll_interval_seconds
    size = batch_size if batch_size is not None else settings.outbox_batch_size
    stop = stop_event if stop_event is not None else asyncio.Event()

    total_delivered = 0
    cycles = 0
    _log("INFO", "worker_started", poll_interval=interval, batch_size=size)

    while not stop.is_set():
        if max_cycles is not None and cycles >= max_cycles:
            break
        cycles += 1
        claimed = 0
        trace_token = trace_id_var.set(new_trace_id())
        span_token = span_id_var.set(new_span_id())
        try:
            async with session_factory() as session:
                summary = await dispatch_pending_events(session, batch_size=size, sender=sender)
            claimed = summary.claimed
            total_delivered += summary.delivered
            if claimed > 0:
                _log(
                    "INFO",
                    "batch_dispatched",
                    claimed=summary.claimed,
                    delivered=summary.delivered,
                    retried=summary.retried,
                    dead_lettered=summary.dead_lettered,
                )
        except Exception as exc:  # noqa: BLE001
            _log("ERROR", "dispatch_error", error=f"{type(exc).__name__}: {exc}")
        finally:
            trace_id_var.reset(trace_token)
            span_id_var.reset(span_token)

        if claimed == size:
            # Backlog likely remains; immediately claim the next batch.
            continue
        if max_cycles is not None and cycles >= max_cycles:
            break
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stop.wait(), timeout=interval)

    _log("INFO", "worker_stopped", cycles=cycles, total_delivered=total_delivered)
    return total_delivered


async def _serve() -> None:
    _configure_worker_logging()
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            signal.signal(sig, lambda _s, _f: loop.call_soon_threadsafe(stop_event.set))

    try:
        await run_worker(stop_event)
    finally:
        await engine.dispose()


def main() -> None:
    asyncio.run(_serve())


if __name__ == "__main__":
    main()
