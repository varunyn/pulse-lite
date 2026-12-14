"""Pulse-lite: organic, memory-grounded follow-up nudges for Hermes.

`on_session_end` queues ended sessions (cron runs excluded); a planner keeps
the user's ongoing situations (threads) and their possible next messages
(moves) current with one auxiliary call per session, and re-plans threads as
time passes. Inside a live gateway an in-process scheduler runs the tick on a
timer with zero outer-agent tokens, and a decision gate decides whether a due
move earns a message. The `pulselite_tick` / `pulselite_nudge`
tools and the `pulse-lite` CLI remain for manual runs and verification.

This module only wires the plugin into Hermes; see `core/` for the logic.
"""
from __future__ import annotations

import logging

from .core import commands, runtime, scheduler

logger = logging.getLogger(__name__)

_NUDGE_SCHEMA = {
    "name": "pulselite_nudge",
    "description": "Deliver one organic nudge into the home chat now. Composes it through the "
                   "decision gate and injects it; returns delivered / not_live / no_home / empty. "
                   "Never sends anywhere else.",
    "parameters": {"type": "object", "properties": {}, "required": []},
}

_TICK_SCHEMA = {
    "name": "pulselite_tick",
    "description": "Scheduled pulse-lite pass: scan up to `limit` sessions, apply delivery gates, "
                   "and inject into the home chat (or push to the phone when the home chat is "
                   "offline). If the result is not_live, the digest is available for Bot Chat "
                   "fallback. For all other results, including delivered, pushed and deferred, "
                   "reply with [SILENT]. Call once per run.",
    "parameters": {"type": "object",
                   "properties": {"limit": {"type": "integer", "default": 3}},
                   "required": []},
}


def register(ctx) -> None:
    runtime.CTX = ctx
    ctx.register_hook("on_session_end", runtime.on_session_end)
    ctx.register_hook("on_session_delete", runtime.on_session_delete)
    ctx.register_command("pulselite", handler=commands.slash,
                         description="Pulse-lite scanner and nudges (read-only until home is set)")
    ctx.register_tool(name="pulselite_nudge", toolset="pulse-lite", schema=_NUDGE_SCHEMA,
                      handler=commands.nudge_tool,
                      description="Deliver one organic nudge into the home chat")
    ctx.register_tool(name="pulselite_tick", toolset="pulse-lite", schema=_TICK_SCHEMA,
                      handler=commands.tick_tool,
                      description="Scheduled pulse-lite pass (scan + gates + inject)")
    try:
        ctx.register_cli_command(name="pulse-lite", help="Pulse-lite follow-up scanner and nudges",
                                 setup_fn=commands.setup_cli, handler_fn=commands.handle_cli)
    except AttributeError:  # older host: the slash command still works
        logger.info("pulse-lite: no register_cli_command on this host")
    if hasattr(ctx, "on_unload"):
        ctx.on_unload(scheduler.stop)
    scheduler.start(ctx)
