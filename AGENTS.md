# Agent Guide — `hermes-pulse-lite`

This document gives AI agents and future sessions the design intent, architecture, runtime contracts, and guardrails for `hermes-pulse-lite`.

## Purpose & Design Philosophy

`pulse-lite` exists to deliver **organic, memory-grounded proactivity** on a low token budget—inspired by serendipitous assistant nudges rather than heavyweight notification suites or rigid todo-list crons.

Key principles to preserve:
1. **Silence is a feature.** Most ticks should do nothing. Only interrupt when the decision gate clears `min_score` (default `7/10`) with a concrete reason *why now*.
2. **Organic voice, never checklist boilerplate.** Do not reintroduce numbered `[promise]`/`[commitment]` digests as the primary output. Messages should read like 1–3 natural sentences grounded in a real past chat, memory, or Vault note.
3. **Never block scanning on delivery caps.** `tick()` must drain up to `MAX_SCAN_PER_TICK` dirty sessions *before* returning `"capped"` for delivery, otherwise `dirty` grows unbounded on active days.
4. **Token budget.** Extraction uses one auxiliary call per session. With `jev_gate_enabled`, the gate batches candidate ratings into one JEV request and calls the auxiliary writer only for a qualifying candidate. The default gate combines both steps in one auxiliary call. Scheduled ticks use a single stoppable in-gateway timer thread (`register(ctx)` and `ctx.on_unload`) without an outer agent turn.


## Engineering principles

These must hold for every design and every change.

1. **Widest first.** Solve a problem at the widest scope it actually has.
   - The root cause, never the symptom.
   - The class of issues, not the one instance observed.
   - Structure before detail: detail built on structure that changes is
     wasted work.
2. **Minimal entropy.** The system holds no more parts, and no more ways of
   doing the same thing, than it needs.
   - Responsibilities that should have a single owner have a single owner,
     never competing or separately maintained implementations.
   - What can be a clean abstraction is built as one, with deliberate
     ownership, dependencies and surface area, and integrated so that it
     fully eliminates competing authorities.
   - Logic and data must earn their existence.
3. **Correct by construction.** States that should not be valid have no
   representation, in data, logical paths or errors.
   - Invariants live in the fundamental structure — types, ownership,
     logic and control flow. Layers of validation, guards or ceremony must
     not exist where the structure itself can forbid the state.
   - Paths believed impossible are eliminated by construction as far as
     possible. Where their existence is outside our control, they are
     treated as invariant violations (panic), never swept away or hidden.
4. **Strict upgrade.** Every change is equal or better on every axis it
   touches: correctness, performance, cleanliness.
   - Trade-offs are presumed avoidable until proven otherwise; most are an
     engineering problem not yet solved, not a choice with a downside.
   - The only exception is an exchange the change's stated requirements
     explicitly call for, which is rare.

## Runtime Contracts & Subtle Details

- **Profile home resolution (`scanner.home()`):** Derives `<HERMES_HOME>` from `Path(__file__).resolve()` first (`<home>/plugins/<name>` or `<home>/profiles/<p>/plugins/<name>`). Do not replace this with ambient `HERMES_HOME` or `get_hermes_home_override()` first, because CLI vs gateway processes can resolve different roots.
- **Cron self-scan exclusion:** `mark_dirty()` checks `state.db` (`sessions.source`) and skips `source == 'cron'` so `pulse-lite`'s own cron turns never queue themselves for scanning.
- **Error-safe dirty queue:** `export_messages()` returns `(messages, ok)` and `_parse_items()` returns `(items, parsed)`. On `ok=False` or `parsed=False`, `scan_session()` keeps the `dirty` row for retry instead of silently dropping it.
- **Cron tool contract (`pulselite_tick`):** Returns JSON with `status` in `delivered | pushed | not_live | empty | quiet | capped | no_home | deferred | error`. Note that `gated_silent` from `build_digest()` is mapped to `status: "empty"` in `tick()` so standard cron prompts reply `[SILENT]` without requiring prompt changes.
- **Push fallback (`push_send`):** When home injection is refused (no live session), `tick()` tries the optional `push_send` callable before the Bot Chat fallback/deferred path, reserving the fallback (`:fb`) daily slot first and releasing it if the send fails — exactly one fallback channel fires. `pushed` returns no `digest`, so cron callers reply `[SILENT]`. The sender in `__init__.py` goes through Hermes' outbound `push` platform (`send_message_tool(target="push")`); pulse-lite never talks to a push relay itself and never owns pairing/crypto — the mobile push plugin (connector or legacy) is the single owner. `push_send=None` (dry-run CLI) never sends. `push_configured()` mirrors the push plugins' resolution order (config `platforms.push` → env/`.env` → app `pairing.json`) and the https-or-loopback URL rule.
- **Data directory:** Runtime SQLite lives at `<home>/pulse-lite/pulse-lite.db` (outside the plugin code directory) and must never be committed.

## Development & Sync Workflow (Docker Deployments)

When developing inside a Dockerized Hermes deployment (where `./.hermes/` is bind-mounted into `/opt/data` and this repo sits at `./hermes-pulse-lite/`):
1. Edit files in `hermes-pulse-lite/` and commit to this Git repository.
2. Sync the 4 runtime plugin files (`plugin.yaml`, `__init__.py`, `scanner.py`, `serendipity.py`) to `.hermes/profiles/<profile>/plugins/pulse-lite/` (do **not** use a host symlink across the container mount boundary).
3. Syntax-check and run CLI tests inside the container as UID `1000`:
   ```bash
   python3 -m py_compile __init__.py scanner.py serendipity.py
   docker compose exec -T -u 1000 hermes hermes -p daily pulse-lite status --json
   docker compose exec -T -u 1000 hermes hermes -p daily pulse-lite digest --json
   ```
4. Restart `hermes` (`docker compose restart hermes`) when gateway-loaded plugin code changes.

## Keep This Repo Generic (No Env-Specific Integrations)

`hermes-pulse-lite` is a **shareable, public plugin repository**. Keep all committed code generic to standard Hermes deployments (ended sessions, `state.db`, Mnemosyne, and optional Markdown vault via `HERMES_VAULT_DIR`).

- **Do NOT commit environment-specific integrations** (such as custom host mounts like `/saved-places-data`, profile-specific cron schedules/prompts, or personal file paths/lists) into this repository.
- Put host-specific extensions only in the live deployment copy (`.hermes/profiles/<profile>/plugins/pulse-lite/`) and keep `hermes-pulse-lite/` clean for the broader audience.
