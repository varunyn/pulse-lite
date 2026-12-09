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

## Code Layout

`__init__.py` only registers hooks, tools and commands with Hermes. All logic
lives in `core/`, one owner per concern (see `core/__init__.py` for the map):
`config` (settings), `clock`/`paths`, `store` (schema + migrations),
`hermes_state` (read-only state.db), `llm`, `transcripts`, `extraction`,
`items`, `topics`, `signals`, `gate`, `pacing`, `ledger`, `host` (gateway
adapters), `engine` (tick + manual nudge), `runtime`, `scheduler`, `commands`.
Call and patch through the owning module (`clock.now()`,
`signals.gather_vault_signals(...)`), never a re-export. `dashboard.py` is a
standalone tool (page in `web/dashboard.html`), not part of the runtime.

## Runtime Contracts & Subtle Details

- **Profile home resolution (`paths.home()`):** Derives `<HERMES_HOME>` from the plugin directory's location first (`<home>/plugins/<name>` or `<home>/profiles/<p>/plugins/<name>`). Do not replace this with ambient `HERMES_HOME` or `get_hermes_home_override()` first, because CLI vs gateway processes can resolve different roots.
- **Settings (`config.Settings`):** The only parser of `plugins.entries.pulse-lite.settings`, read through `ctx.get_config`. Every `config_schema` option in `plugin.yaml` is a field with the same default; add new options in both places.
- **Schema (`store`):** `store.connect()` migrates an older database once, tracked by `PRAGMA user_version`. Add tables/columns only in `store.py` (new columns go in `_ADDED_COLUMNS`) and bump `SCHEMA_VERSION`.
- **Cron self-scan exclusion:** `items.mark_dirty()` checks `state.db` (`sessions.source`) and skips `source == 'cron'` so `pulse-lite`'s own cron turns never queue themselves for scanning.
- **Error-safe dirty queue:** `transcripts.export_messages()` returns `(messages, ok)` and `extraction.parse_scan_result()` returns `(items, resolved, parsed)`. A retryable failure (`extraction.RETRYABLE_STATUSES`) keeps the `dirty` row and backs it off (`items.retry_later`: doubling from 30 min to 12 h). `items.dirty_list()` returns only due rows, never-failed first, so a session that keeps failing can never starve fresh ones. A session with no row in `state.db` is final (`missing`) and leaves the queue without an export.
- **Cron tool contract (`pulselite_tick`):** Returns JSON with `status` in `delivered | pushed | not_live | empty | quiet | capped | no_home | deferred | error`. A held-back gate (`gated_silent`) is reported as `status: "empty"` so standard cron prompts reply `[SILENT]` without prompt changes. Sends carry an explicit `channel` (`home | push | fallback | unverified`), which the ledger records verbatim.
- **Delivery order (`engine._deliver`):** Home chat first (a verified, routed row in the transcript — `host.make_injector`). When the home chat is not live, the optional push sender, then the Bot Chat handoff (`not_live` + `digest`), else `deferred`. Each channel reserves its daily slot (`pacing.reserve`) before sending and releases it if the send is refused, so exactly one fallback channel fires and caps hold even when a send hangs. `pushed` returns no `digest`, so cron callers reply `[SILENT]`. Push goes through Hermes' outbound `push` platform (`host.push`); pulse-lite never talks to a push relay itself and never owns pairing/crypto. `push_send=None` (dry-run CLI) never sends. `host.push_configured()` mirrors the push plugins' resolution order (config `platforms.push` → env/`.env` → app `pairing.json`) and the https-or-loopback URL rule.
- **No wasted gate calls:** `engine` checks quiet hours, caps, the send window, the home chat and injector availability *before* composing, so a tick that cannot deliver never spends an auxiliary call.
- **Ledger:** `ledger.recorded()` records exactly one `tick_events` row per tick or manual nudge, including unexpected exceptions, and never raises into the caller.
- **Data directory:** Runtime SQLite lives at `<home>/pulse-lite/pulse-lite.db` (outside the plugin code directory) and must never be committed.

## Development & Sync Workflow (Docker Deployments)

When developing inside a Dockerized Hermes deployment (where `./.hermes/` is bind-mounted into `/opt/data` and this repo sits at `./hermes-pulse-lite/`):
1. Edit files in `hermes-pulse-lite/`, run `python3 -m unittest discover -s tests`, and commit to this Git repository.
2. Sync the runtime files (`plugin.yaml`, `__init__.py`, `core/`) to `.hermes/profiles/<profile>/plugins/pulse-lite/` (do **not** use a host symlink across the container mount boundary), keeping any deployment-local `local_signals.py`:
   ```bash
   rsync -a --delete --exclude __pycache__ --exclude local_signals.py \
     plugin.yaml __init__.py core ../.hermes/profiles/<profile>/plugins/pulse-lite/
   ```
3. Check the deployed copy inside the container as UID `1000`:
   ```bash
   docker compose exec -T -u 1000 hermes hermes -p daily pulse-lite status --json
   docker compose exec -T -u 1000 hermes hermes -p daily pulse-lite digest --json
   ```
4. Restart `hermes` (`docker compose restart hermes`) when gateway-loaded plugin code changes.

## Releases

Never tag or create releases by hand. A release is a `plugin.yaml` version bump
plus a matching, non-empty `## [x.y.z] - YYYY-MM-DD` section in `CHANGELOG.md`
in the same PR; `.github/workflows/release.yml` tags `v<version>` and publishes
the release on merge to `main`. Check a section locally with
`python3 .github/scripts/release_notes.py notes`.

## Keep This Repo Generic (No Env-Specific Integrations)

`hermes-pulse-lite` is a **shareable, public plugin repository**. Keep all committed code generic to standard Hermes deployments (ended sessions, `state.db`, Mnemosyne, and optional Markdown vault via `HERMES_VAULT_DIR`).

- **Do NOT commit environment-specific integrations** (such as custom host mounts like `/saved-places-data`, profile-specific cron schedules/prompts, or personal file paths/lists) into this repository.
- Put host-specific signal sources in a deployment-only `local_signals.py` next to the deployed `__init__.py` (see README, "Local signal sources") instead of patching plugin modules in the live copy; keep `hermes-pulse-lite/` clean for the broader audience.
