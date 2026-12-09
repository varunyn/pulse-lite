"""The in-gateway scheduler: one stoppable timer thread running ticks with
zero outer-agent tokens. Started from `register(ctx)` inside a gateway
process and stopped by the host's unload callback."""
from __future__ import annotations

import dataclasses
import logging
import sys
import threading
from contextlib import nullcontext
from typing import Any, Dict, Optional

from . import engine, paths, runtime

logger = logging.getLogger(__name__)

STARTUP_DELAY_SECONDS = 60.0

_TICK_LOCK = threading.Lock()
_STOP: Optional[threading.Event] = None
_THREAD: Optional[threading.Thread] = None


def is_gateway_process(ctx: Any) -> bool:
    """True inside the long-lived Hermes gateway process."""
    manager = getattr(ctx, "_manager", None)
    if getattr(manager, "has_gateway_message_injector", False):
        return True
    return len(sys.argv) > 1 and "gateway" in sys.argv[1:3]


def _profile_scope():
    """The scheduler thread starts outside any turn's profile/credential scope."""
    try:
        from agent.runtime_scope import bind_profile_scope  # type: ignore
    except ImportError:
        return nullcontext()
    return bind_profile_scope(paths.home())


def run_once() -> Optional[Dict[str, Any]]:
    """One scheduled tick, or None when disabled, not ready, or still running."""
    ctx = runtime.CTX
    if ctx is None:
        return None
    manager = getattr(ctx, "_manager", None)
    if manager is not None and not getattr(manager, "has_gateway_message_injector", False):
        logger.debug("pulse-lite: gateway injector not ready yet; skipping scheduled tick")
        return None
    if not _TICK_LOCK.acquire(blocking=False):
        logger.debug("pulse-lite: previous scheduled tick still running; skipping")
        return None
    try:
        with _profile_scope():
            settings = runtime.settings()
            if not settings.enabled:
                return None
            # No outer agent turn exists to carry a Bot Chat handoff.
            settings = dataclasses.replace(settings, allow_bot_chat_fallback=False)
            result = engine.tick(settings, inject=runtime.injector(),
                                 push_send=runtime.push_sender(settings))
        status = result.get("status", "unknown")
        if status == "quiet":
            logger.debug("pulse-lite: scheduled tick -> quiet")
        else:
            logger.info("pulse-lite: scheduled tick -> %s (%s)", status, result.get("detail") or "")
        return result
    finally:
        _TICK_LOCK.release()


def _loop(stop: threading.Event, interval_seconds: float, startup_delay: float) -> None:
    if startup_delay > 0 and stop.wait(startup_delay):
        return
    while not stop.is_set():
        try:
            run_once()
        except Exception:  # noqa: BLE001 - keep the scheduler alive across transient errors
            logger.exception("pulse-lite: scheduled tick failed")
        if stop.wait(interval_seconds):
            break


def stop() -> None:
    global _STOP, _THREAD
    stop_event, thread = _STOP, _THREAD
    _STOP = _THREAD = None
    if stop_event is not None:
        stop_event.set()
    if thread is not None and thread is not threading.current_thread():
        thread.join(timeout=2.0)


def start(ctx: Any, *, startup_delay: float = STARTUP_DELAY_SECONDS) -> bool:
    """(Re)start the timer thread when enabled and inside a gateway process."""
    global _STOP, _THREAD
    stop()
    settings = runtime.settings()
    if not settings.scheduler_enabled or not is_gateway_process(ctx):
        return False
    stop_event = threading.Event()
    thread = threading.Thread(
        target=_loop,
        args=(stop_event, float(settings.scheduler_interval_minutes * 60), float(startup_delay)),
        name="pulse-lite-scheduler",
        daemon=True,
    )
    _STOP, _THREAD = stop_event, thread
    thread.start()
    logger.info("pulse-lite: started in-gateway scheduler (every %dm)", settings.scheduler_interval_minutes)
    return True
