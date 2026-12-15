# Agent Guide — `hermes-pulse-lite`

This document gives AI agents and future sessions the design intent, architecture, runtime contracts, and guardrails for `hermes-pulse-lite`.

## Purpose & Design Philosophy

`pulse-lite` exists to deliver **organic, memory-grounded proactivity** on a low token budget: an assistant that keeps track of what is going on in the user's life and reaches out at the right moment, rather than a heavyweight notification suite or a rigid todo-list cron. The design is `docs/design/threads.md`.

Key principles to preserve:
1. **Silence is a feature.** Most ticks should do nothing. Only interrupt when the decision gate clears `min_score` (default `7/10`) with a concrete reason *why now*.
2. **Organic voice, never checklist boilerplate.** Do not reintroduce numbered `[promise]`/`[commitment]` digests as the primary output. Messages should read like 1–3 natural sentences that achieve one move for one thread, grounded in what the user actually said.
3. **No domain code.** Threads and moves are generic. Never add per-topic schemas, slot lists, or branches on what a thread is about; the planner decides what a situation needs. The four move kinds (`ask`, `offer`, `check_in`, `remind`) describe what a message does, never its subject, and every move is sendable from its thread's text alone (fresh information is an `offer` to look it up).
4. **Never block planning on delivery caps.** `tick()` must drain up to `MAX_SCAN_PER_TICK` dirty sessions and run one re-plan batch *before* returning `"capped"` for delivery, otherwise `dirty` and overdue reviews grow unbounded on active days.
5. **Token budget.** The planner uses one auxiliary call per scanned session and at most one batched re-plan call per tick (only when a thread's `review_at` has passed). With `jev_gate_enabled`, the gate batches candidate ratings into one JEV request and calls the auxiliary writer only for a qualifying candidate. The default gate combines both steps in one auxiliary call. Scheduled ticks use a single stoppable in-gateway timer thread (`register(ctx)` and `ctx.on_unload`) without an outer agent turn.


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
`hermes_state` (injection check on state.db), `llm`, `transcripts`, `scan_queue`,
`planner` (threads from sessions + re-plans), `threads` (threads, moves,
votes, dormancy), `signals` (gate context), `gate`, `pacing`, `ledger`,
`host` (home chat + gateway adapters), `engine` (tick + manual nudge),
`runtime`, `scheduler`, `commands`.
Call and patch through the owning module (`clock.now()`,
`signals.gather_vault_signals(...)`), never a re-export. `dashboard.py` is a
standalone tool (page in `web/dashboard.html`), not part of the runtime.

## Runtime Contracts & Subtle Details

- **Profile home resolution (`paths.home()`):** Derives `<HERMES_HOME>` from the plugin directory's location first (`<home>/plugins/<name>` or `<home>/profiles/<p>/plugins/<name>`). Do not replace this with ambient `HERMES_HOME` or `get_hermes_home_override()` first, because CLI vs gateway processes can resolve different roots.
- **Settings (`config.Settings`):** The only parser of `plugins.entries.pulse-lite.settings`, read through `ctx.get_config`. Every `config_schema` option in `plugin.yaml` is a field with the same default; add new options in both places.
- **Schema (`store`):** `store.connect()` migrates an older database once, tracked by `PRAGMA user_version`. Add tables/columns only in `store.py` (new columns go in `_ADDED_COLUMNS`) and bump `SCHEMA_VERSION`.
- **Deleted chats are forgotten (`on_session_delete`):** only `reason == "delete"` (the user deleted the chat) acts: `scan_queue.forget` drops its queue row and watermark, and `threads.forget_sessions` drops its evidence and every thread left with no source chat. Archives, retention prunes and compaction forget nothing.
- **Hermes surfaces:** pulse-lite requires Hermes >= 1.0.4 (`requires_hermes` in `plugin.yaml`), so it uses current Hermes seams directly, with no compatibility fallbacks. Transcripts and session existence are read in-process through Hermes' public read-only storage interface (`transcripts`: `persistence_assembly.open_persistence_reader`). Only the home-chat injection check queries `state.db` directly (`hermes_state`): it needs every session of a `session_key`, which that interface does not offer. Push status is the push plugin's own answer (`host.push_configured` via `gateway.platform_registry`); pushes run under Hermes' `mask_session_context`.
- **Cron self-scan exclusion:** `runtime.on_session_end` skips `platform == 'cron'` from the hook payload, so cron turns (including pulse-lite's own) never queue themselves for scanning.
- **Error-safe dirty queue:** `transcripts.export_messages()` returns `(messages, ok)` and `planner.parse_plan()` returns `(updates, parsed)`. A retryable failure (`planner.RETRYABLE_STATUSES`) keeps the `dirty` row and backs it off (`scan_queue.retry_later`: doubling from 30 min to 12 h). `scan_queue.dirty_list()` returns only due rows, never-failed first, so a session that keeps failing can never starve fresh ones. A session Hermes does not have (`transcripts.session_exists` is False) is final (`missing`) and leaves the queue without a read.
- **Plans are validated, then stored (`planner` → `threads`):** `parse_plan` is the only parser of model plans. A scan update must quote a transcript line and name an existing thread id or `null`; a re-plan update must name a thread being re-planned. `threads.apply` stores only `ThreadUpdate`s. Returning `moves` supersedes a thread's planned moves; sent moves are history and never change. A failed re-plan postpones those threads (`REPLAN_RETRY_SECONDS`), so a broken model never costs a call every tick.
- **Steps (`threads.apply`, `threads.set_step`):** a thread's `steps` checklist is planner-written, but ticks are one-way for plans: `apply` keeps every done step done (matched by text), so only the user's `set_step` can untick one. Ticks are not votes.
- **Due moves (`threads.due_moves`):** planned moves inside their window on active, unsnoozed threads, one per thread, and a thread messaged in the last `THREAD_GAP_HOURS` offers only a `remind` that became due after that message. How often a thread is touched is the planner's call (`not_before`, re-planned after every send); it aims moves at the next open step and keeps one due within `planner.NEXT_TOUCH_DAYS` for every active thread, light for slow goals, more often as a horizon nears. Signals are gate context only, never candidates. Memories come from the store chosen by `memory_source` (`auto` follows the profile's `memory.provider`: native MEMORY.md/USER.md, Hindsight or Mnemosyne); an external store is read together with the native files, which Hermes always keeps beside it (`signals.gather_memories` is the only dispatcher). Memories that came from cron runs or pulse-lite output are dropped at the source (`signals._from_automation`).
- **Cron tool contract (`pulselite_tick`):** Returns JSON with `status` in `delivered | pushed | not_live | empty | quiet | capped | no_home | deferred | error`. A held-back gate (`gated_silent`) is reported as `status: "empty"` so standard cron prompts reply `[SILENT]` without prompt changes. Sends carry an explicit `channel` (`home | push | fallback | unverified`), which the ledger records verbatim.
- **Delivery order (`engine._deliver`):** Home chat first (a verified, routed row in the transcript — `host.make_injector`). When the home chat is not live, the optional push sender, then the Bot Chat handoff (`not_live` + `digest`), else `deferred`. Each channel reserves its daily slot (`pacing.reserve`) before sending and releases it if the send is refused, so exactly one fallback channel fires and caps hold even when a send hangs. `pushed` returns no `digest`, so cron callers reply `[SILENT]`. Push goes through Hermes' outbound `push` platform (`host.push`); pulse-lite never talks to a push relay itself and never owns pairing/crypto. `push_send=None` (dry-run CLI) never sends. `host.push_configured()` mirrors the push plugins' resolution order (config `platforms.push` → env/`.env` → app `pairing.json`) and the https-or-loopback URL rule.
- **No wasted gate calls:** `engine` checks quiet hours, caps, the send window, the home chat and injector availability *before* composing, and the gate makes no call when no text move is due, so a tick that cannot deliver never spends an auxiliary call on the decision.
- **Reply outcomes (`threads.resolve_outcomes`):** Only a move delivered into the home chat stores a `session_key`, and only those are judged: `engaged` once a genuine user turn appears in that chat within `RESPONSE_WINDOW_HOURS` (`hermes_state.first_reply` skips every row with a `display_kind` except `steer`, and gateway admission ids), `ignored` once the window closes with Hermes' store readable. Judging runs in the tick's upkeep, before the re-plan. Outcomes are never rewritten.
- **Why now (`gate.WHY_NOW`):** Every decision carries `why_now`. `none` holds the send back whatever the score, and `deadline` requires a `remind` move or a dated horizon; do not fold timing back into the score.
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

`hermes-pulse-lite` is a **shareable, public plugin repository**. Keep all committed code generic to standard Hermes deployments (ended sessions, `state.db`, the memory stores behind `memory_source` — Hermes native memory, Hindsight, Mnemosyne — and optional Markdown vault via `HERMES_VAULT_DIR`).

- **Do NOT commit environment-specific integrations** (such as custom host mounts like `/saved-places-data`, profile-specific cron schedules/prompts, or personal file paths/lists) into this repository.
- Put host-specific signal sources in a deployment-only `local_signals.py` next to the deployed `__init__.py` (see README, "Local signal sources") instead of patching plugin modules in the live copy; keep `hermes-pulse-lite/` clean for the broader audience.
