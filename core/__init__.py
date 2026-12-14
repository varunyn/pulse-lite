"""Pulse-lite runtime modules.

Each module owns one concern; the plugin entry point (`../__init__.py`) only
wires them into Hermes.

    config        plugin settings, parsed once per use from the host context
    clock         plugin timezone, quiet hours, day keys, local date parsing
    paths         Hermes home, data directory, config.yaml
    store         pulse-lite.db connection, schema and migrations
    hermes_state  read-only queries against Hermes' state.db
    llm           auxiliary-model calls and response text extraction
    transcripts   session export, rendering, and injected-nudge exclusion
    scan_queue    dirty-session queue (sessions waiting for the planner)
    planner       threads from ended sessions and time-based re-plans (one call each)
    threads       threads, moves, votes, dormancy: what pulse-lite knows and could say
    signals       memories (native, Hindsight, Mnemosyne), Vault and local
                  supporting context for the gate
    gate          decision gate over due moves (combined LLM gate or JEV + writer)
    pacing        daily caps, spontaneous-time jitter, retention
    ledger        tick outcome ledger, delivery states, funnel, verdicts
    host          gateway adapters: home chat, verified injection, phone push
    engine        the tick and manual-nudge pipelines
    runtime       the bound host context and per-call wiring
    scheduler     the in-gateway timer thread
    commands      slash command, CLI, and tool handlers
"""
