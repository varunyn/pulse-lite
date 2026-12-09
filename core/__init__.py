"""Pulse-lite runtime modules.

Each module owns one concern; the plugin entry point (`../__init__.py`) only
wires them into Hermes.

    config        plugin settings, parsed once per use from the host context
    clock         plugin timezone, quiet hours, day keys
    paths         Hermes home, data directory, config.yaml
    store         pulse-lite.db connection, schema and migrations
    hermes_state  read-only queries against Hermes' state.db
    llm           auxiliary-model calls and response text extraction
    transcripts   session export, rendering, and injected-nudge exclusion
    extraction    follow-up extraction from ended sessions (one call per scan)
    items         dirty queue, tracked items, feedback, home chat
    topics        topic matching, due dates, open-item eligibility
    signals       Mnemosyne, Vault, past-chat and local signal sources
    gate          decision gate (combined LLM gate or JEV + writer)
    pacing        daily caps, spontaneous-time jitter, retention
    ledger        tick outcome ledger, delivery states, funnel, verdicts
    host          gateway adapters: home-chat injection and phone push
    engine        the tick and manual-nudge pipelines
    runtime       the bound host context and per-call wiring
    scheduler     the in-gateway timer thread
    commands      slash command, CLI, and tool handlers
"""
