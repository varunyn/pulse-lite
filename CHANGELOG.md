# Changelog

All notable changes to `hermes-pulse-lite` are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and versions follow `plugin.yaml`. `v0.1.0`, `v0.2.0`, `v0.4.0` and every release
from `v0.5.1` on are git tags; the intermediate `0.2.1`–`0.3.3` versions and
`0.5.0` were deployment milestones of the same codebase and are listed here so the history stays in one place. Releases
are published automatically from this file (see README, "Releasing").

## [0.6.0] - 2026-12-14

### Added
- Goals have a **title** and **steps**. The planner gives every thread a short title and a checklist of concrete steps (`{text, done}`, at most 8) and keeps both current on each scan and re-plan. Steps stay generic: the planner decides what a situation needs.
- Steps can be ticked and unticked on the dashboard's Goals tab (`threads.set_step`, dashboard action `step`). A plan never unticks a step: a step that is done stays done until the user unticks it. A tick is not a vote and does not touch the feedback history.
- `/pulselite threads` shows each thread's title and step progress.
- Dashboard **Goals** tab (now the default): each active thread as a card with its title, horizon countdown, steps with progress, open questions (`unknown`), settled facts (`known`, folded), and its next planned move; resting goals and recently cleared ones below.
- Dashboard **Feed** tab: what is coming up, then the messages that reached the user in the last 14 days and the goals that were cleared, newest first. Messages about threads that no longer exist (deleted chats) are left out.

### Changed
- Schema v7 adds `threads.title` and `threads.steps`. The upgrade sets `review_at` to now for every active thread, so the next tick re-plans them (one batched call per profile) and each gets a title and steps.
- Planner output grows by a title and up to 8 short steps per updated thread. The number of model calls is unchanged.
- **Closer, step-driven touches.** The planner aims each move at the thread's next open step and keeps a move due within 2 days (`planner.NEXT_TOUCH_DAYS`) for every active thread, light for slow ongoing goals. Before, slow goals could go about a week without a planned touch.
- **A gap replaces once a day.** A thread rests 4 hours after a message (`threads.THREAD_GAP_HOURS`) instead of until the next calendar day, so a useful follow-up can go out the same day. A `remind` that became due after the last message is still exempt. The daily cap (`max_nudges_per_day`) is unchanged.

## [0.5.1] - 2026-12-14

Pulse-lite now learns from how the user answers, and the gate must say why a
message cannot wait.

This is the first release of the thread planner: it also ships everything in
`0.5.0` in `CHANGELOG.md`, which was never released on its own.

### Added

- **Reply outcomes.** A move delivered into the home chat records that chat;
  each tick's upkeep then judges it `engaged` (the user typed a reply there
  within 12 hours) or `ignored` (the window closed without one). Only genuine
  user turns count: plugin notifications (including pulse-lite's own nudge),
  finished processes and delegations, and model switches are skipped. Moves
  sent by push or the Bot Chat handoff are never judged, and an unreadable
  `state.db` leaves a move waiting rather than judging it blind. Outcomes are
  judged before the tick's re-plan, which now explains what they mean.
- **Response profile.** Replies to the last 50 judged moves, by kind (`ask:
  replied 4 of 6`), go to the planner (scan and re-plan) and to both gates,
  which lean toward the kinds the user answers.
- **Engagement reporting.** `funnel` adds `responses` (engaged, ignored,
  pending, reply rate, split by move kind and by `why_now`); `status` adds
  `responses_7d` and the slash command says how many messages the user
  replied to this week; the dashboard shows a "Replied to" figure.

### Changed

- **The gate answers "why now?".** The combined gate returns a required
  `why_now`: `deadline` (a `remind` move or a dated horizon), `fresh_signal`,
  `natural_moment`, or `none`. `none` holds the send back whatever the score,
  and `deadline` is refused for a move with neither a reminder nor a dated
  horizon. A reply without a valid `why_now` is unusable. JEV derives it from
  the evidence it used and now rates moves that could wait as borderline.
  Each ledger row records the `why_now`.
- **Schema v6.** `moves` gains `session_key` and `replied_at`, `tick_events`
  gains `why_now`. Moves already delivered into the home chat are linked to
  it, so replies to them are judged too.

## [0.5.0] - 2026-12-14

Pulse-lite now tracks the user's ongoing situations instead of extracted
follow-up items. The design and rollout are in `docs/design/threads.md`.

### Changed

- **Memory source is selectable.** A new `memory_source` setting (`auto`,
  `native`, `hindsight`, `mnemosyne`, `none`) picks the store the gate reads
  supporting memories from; `auto` follows the profile's `memory.provider`.
  Hindsight is read from the profile's static bank (observations first,
  then `world` facts, never the agent's own `experience` facts) and Hermes native
  memory from `USER.md`/`MEMORY.md`. Mnemosyne reading is unchanged.
  `pulse-lite status --json` reports the resolved `memory_backend`.
- **Deleted chats are forgotten.** An `on_session_delete` hook (reason
  `delete`) drops the chat's queue row, scan watermark and evidence, and any
  thread that came only from it, with its moves and votes. Archived, pruned
  and compacted sessions keep their threads.
- **Threads and moves replace items.** The planner (`core/planner.py`,
  replacing `extraction`) keeps one thread per ongoing situation in the
  user's life: what is going on, what is known and still unknown, a horizon,
  and up to three moves (`ask`, `offer`, `check_in`, `remind`), each
  with a brief, a reason and a time window. Nothing is topic-specific; the
  model decides what each situation needs. Every scan change must quote the
  chat line it rests on, and an update names an existing thread instead of
  creating a near-duplicate.
- **Time-based re-planning.** Each thread carries a model-chosen `review_at`;
  a tick re-plans overdue threads in one batched call with their move
  history, so threads ripen, rest (`dormant`) or close as time passes.
  Sending a move brings the thread's review forward.
- **The gate decides over due moves.** One candidate per thread, at most one
  message per thread per day (a reminder due today is exempt), and Mnemosyne, Vault
  and local signals as supporting context only, never as candidates.
- **Commands.** `/pulselite threads`, `done|stop|snooze|liked|meh <thread>`;
  the CLI gains `threads`, `replan` and `stop` and drops `items`.
- **Dashboard.** A Threads tab (situation, unknowns, planned moves and why,
  sent moves) replaces Tracked items; actions operate on thread ids.
- **Modules.** `items` splits into `scan_queue` (dirty queue) and `host`
  (home chat); `threads` owns threads and moves; `topics` is removed with its
  token-matching heuristics.

### Fixed

- **Push fallback no longer borrows another chat's session.** A scheduled
  tick has no session context of its own, so Hermes' session lookups fell
  back to the process-wide `HERMES_SESSION_ID` left by the last agent start,
  and the push adapter filed the notification under that unrelated session
  instead of as a standalone delivery; such pushes could be accepted
  without reaching the phone. `host.push` now sends outside any session
  (`host._sessionless`), also when called inside an agent turn, and keeps
  the profile: it uses Hermes' own `mask_session_context()` (1.0.4+) and on
  older hosts binds every session variable but the profile empty.
- **Self-echo.** Mnemosyne memories written by cron runs or containing
  pulse-lite output are dropped before they reach the gate, so pulse-lite no
  longer quotes its own earlier messages back.
- **False progress claims.** Hermes' own "I will do X" lines are no longer
  sendable items, and the gate and writer must not claim work that was not
  done.
- **JEV held back strong moves.** The JEV path no longer requires a
  supporting signal for ratings of 8 or more; a move carries its own reason,
  and a signal is passed to the writer only when JEV is confident it applies.

### Migration

- Schema v4 converts open and delivered non-promise items into threads with
  no moves and an immediate review, so the first tick plans them. Hermes'
  promises are not carried over. `items` stays read-only for one release;
  `signals_seen` is dropped.

- **Every move can be sent.** Moves are written from their thread alone, so
  a need for fresh outside information (news, prices, weather) is planned as
  an `offer` to look it up. The earlier `inform` kind, which was planned but
  never sent, is gone: schema v5 supersedes planned `inform` moves, re-plans
  their threads on the next tick, and drops `moves.needs_tools`.

- **The planner owns the pace.** A thread is messaged at most once a day
  instead of resting 72 hours after every message, and the planner keeps a
  light next touch (a simple check-in) planned for active threads, more often
  as a horizon nears. On a trip two days out the 72-hour rule had silenced
  both trip threads until the day of departure.
- **Requires Hermes 1.0.4** (`requires_hermes`). Transcripts are read
  in-process through Hermes' storage interface instead of a
  `hermes sessions export` subprocess; cron sessions are recognised from the
  `on_session_end` payload; push status is the push plugin's own answer
  (`gateway.platform_registry`) instead of a copy of its configuration
  lookup; pushes use Hermes' `mask_session_context`. `on_session_delete` is
  declared in `provides_hooks` (`hermes plugins validate` failed without it).
- **Native memory with an external store.** With Hindsight or Mnemosyne, up
  to half of the gate's memories come from `USER.md`/`MEMORY.md`, which
  Hermes keeps beside the external store. Hindsight is not read when its
  plugin could pick another bank (`local` modes, bank templates, per-chat or
  extra recall banks).

### Not yet

- Tool moves (an `inform` kind that runs a tool-using home-chat turn) are
  deferred; see `docs/design/threads.md`.

## [0.4.0] - 2026-12-09

### Added

- **Mnemosyne profile scoping** (`359beaf`): serendipity signals fetched from
  the shared Mnemosyne store are now filtered to the current profile.
  Mnemosyne has no profile column; the origin profile is parsed from each
  memory's `session_id` (`hermes_agent:<profile>:...`), and memories from
  other profiles are dropped before they can become nudge candidates.
  `scope=global` and unknown-origin (legacy) memories are still included,
  and the SQLite fallback now selects `session_id` too. Previously a
  daily-origin memory repeatedly surfaced as a candidate in the hawaii
  profile.

- **Local dashboard** (`dashboard.py`): view each profile's tick outcomes,
  silence reasons, gate scores, and delivery limits, with tabs, search and
  filters for tracked items and recent activity. Manage tracked items
  and export per-tick verdicts as labeled eval data.
  The overview lists what needs attention first:
  - a closed or missing home chat, and where nudges go instead;
  - failed checks, and a disabled plugin or scheduler.

  The reading queue marks sessions that are missing from `state.db` or
  waiting to retry.

  A Today panel shows cap usage per channel, the next check-in with a
  countdown, the fallback channel, send and quiet hours, and the gate
  threshold, all read from the profile's real settings. The overview also
  has a 7-day sent-nudges chart, a reading queue with chat titles, and item
  lifecycle counts. Gate scores are ordered and dimmed below `min_score`.
  The page follows the OS light/dark theme or a manual toggle, keeps the last
  data with a "can't reach server" indicator when a refresh fails, pauses
  polling in background tabs, and supports the `/` (search) and `r`
  (refresh) shortcuts. Long texts can be expanded instead of being
  truncated.

### Changed

- `pulselite_nudge` no longer advertises a `limit` parameter (it was ignored).
- **Modular codebase**: `scanner.py` (2k lines), `serendipity.py` and the
  logic in `__init__.py` are replaced by a `core/` package with one owner per
  concern (`config`, `store`, `extraction`, `transcripts`, `items`, `topics`,
  `signals`, `gate`, `pacing`, `ledger`, `host`, `engine`, ...). The plugin
  entry point only registers hooks, tools and commands. Deployments now sync
  `plugin.yaml`, `__init__.py` and `core/`.
- **One delivery path**: the manual nudge (`pulselite_nudge`, `/pulselite
  nudge`) and the tick share the same compose and send bookkeeping instead of
  two implementations.
- **One settings parser** (`core/config.py`) for every `config_schema` option;
  `jev_gate_enabled` is read through the host config like every other option.
- **One schema owner** (`core/store.py`): migrations run once per database
  (`PRAGMA user_version`) instead of DDL and commits on every connection.
- **Dashboard**: the page moved to `web/dashboard.html`; the read model uses
  the plugin's own ledger aggregation instead of a second implementation.
- **Deployment-local signal sources**: an optional, uncommitted
  `local_signals.py` next to the deployed `__init__.py` feeds the gate, so
  host-specific context no longer requires patching plugin modules.

### Fixed

- **Scan queue starvation**: a queued session whose scan kept failing stayed
  at the head of the oldest-first queue, so every tick retried it and newer
  sessions were never read. This happened on the daily profile, where 17
  ended `local-*` sessions that Hermes never persisted blocked all
  extraction. Sessions absent from `state.db` now leave the queue as
  `missing` without an export. Other retryable failures back off, doubling
  from 30 min up to 12 h, and queue behind fresh sessions. A new end of
  that session resets the backoff (schema v3 adds `dirty.attempts` and
  `dirty.retry_at`).
- A dry-run `pulse-lite tick` no longer moves today's real send window when
  the gate holds back.
- A model reply that both resolved a tracked item and re-extracted it in the
  same scan reopened it as a fresh copy (dedupe ran after resolutions).
- A non-mapping `plugins`/`platforms` section in `config.yaml` crashed
  `pulse-lite status`; such sections now read as unset.
- Ticks no longer spend a decision-gate call when no home chat is set, or
  when there is no injector and Bot Chat fallback is off.
- Id-less Mnemosyne memories were keyed with Python's per-process salted
  `hash()`, so their 21-day cooldown never survived a restart; keys are now a
  stable digest.
- The `transcript_chars` setting was ignored; scans now honour it.
- `tick` dry runs ignored the configured `min_score` and other settings.
- The decision gate read model replies with a weaker text extractor than
  extraction (content-part lists were dropped); both now use `llm.text_of`.
- `close_item` / `snooze_item` read and update the item atomically.
- Delivery results carry an explicit `channel`; the ledger no longer infers
  "unverified" by comparing detail text.
- `/pulselite home` no longer mentions Telegram as the fallback.
- Incremental scans reconcile existing follow-ups when a later exchange
  in the same session completes or cancels them. Different reminders can
  share the same evidence wording.
- Dashboard actions report failed writes, and tick history distinguishes
  confirmed sends from fallback handoffs. Labeled events remain available
  for feedback export after routine pruning.
- JEV keeps suppressed candidates silent at every configured score threshold.

## [0.3.3] - 2026-12-08

### Fixed

- **Plain-text nudge injection**: injected reminders no longer carry the
  visible framing prefix (`[System proactive nudge from pulse-lite — …]`)
  that appeared in chat transcripts. Delivered nudges are instead recorded
  in a new `injected_nudges` table and excluded from later session scans by
  exact text; legacy prefixed messages in old transcripts are still
  recognised and excluded. (Commit `6e8042a`.)

## [0.3.2] - 2026-12-07

### Added

- **In-gateway scheduler**: when running inside a live Hermes gateway
  process, the plugin starts a background thread that runs `tick()` every
  `scheduler_interval_minutes` (default 20, configurable via
  `scheduler_enabled` / `scheduler_interval_minutes`), replacing the
  external every-20-minutes cron agent turns (~2–3M context tokens/day of
  mostly `[SILENT]` output). Hermes cron jobs for pulse-lite are therefore
  paused by design — resuming them would double-execute ticks.
- `allow_bot_chat_fallback` setting (default on in the generic plugin;
  set to `false` in the reference deployment so `not_live`/`deferred`
  ticks stay silent with no Bot Chat digest relay).

### Changed

- Scheduled ticks now run in-process with the live `_CTX.inject_message`
  injector, preserving home-chat delivery and phone push with zero outer
  agent turns.

## [0.3.1] - 2026-12-07

### Fixed

- Strict decision-gate reply validation: malformed JSON, string booleans,
  and invalid scores now fail closed to silence instead of falling back to
  a numbered digest.
- Scan completion is version-checked against the dirty row and commits
  items, scan metadata, and queue removal atomically, so overlapping ticks
  cannot double-insert items or lose a newer dirty row.
- Delivery quota is reserved before injection and released on explicit
  rejection (kept spent on unknown outcomes to avoid duplicate sends);
  fallback quota is enforced before any fallback digest is returned.

## [0.3.0] - 2026-12-07

### Added

- `pulse-lite tick --emit` mode for script-only (`no_agent`) cron jobs:
  real injector attempt when a host context exists, plugin config honoured,
  stdout carries only the fallback digest (empty stdout = silent).
- The spontaneous-jitter window now applies whether or not an injector is
  present (CLI/script-safe), instead of only when injecting was possible.

## [0.2.3] - 2026-12-07

### Added

- Status diagnostics: `pulse-lite status --json` now reports
  `injection_allowed` and `push_configured` for the profile, and
  `/pulselite` appends an explicit warning naming the missing setting when
  either is false. (Previously a missing
  `plugins.entries.pulse-lite.allow_gateway_injection` flag or missing
  mobile-push credentials failed silently for days.)

## [0.2.2] - 2026-12-07

### Added

- **Per-topic nudge cooldown** (default 7 days): items carry
  `last_nudged_at` (migrated in place, backfilled from `created_at` for
  already-delivered items), stamped on both the injected-delivered path
  and the fallback dispatch path.
- Gate candidate building dedupes to one candidate per topic and excludes
  themes nudged inside the cooldown window (word-overlap match), except
  items genuinely due today/overdue. The gate also receives
  `recently_nudged_topics` context so signal-based nudges avoid repeats.

## [0.2.1] - 2026-12-07

### Added

- Warmer decision-gate rubric in `GATE_PROMPT`: conversational check-ins on
  open curiosities/commitments/promises score 7, Vault×memory connections
  score 8–10, routine/suppressed noise stays at 1–5.
- Random-time spontaneous jitter in `tick()`: a per-day random window
  (08:30–20:30 local) gates evaluation at zero token cost, bumping
  60–150 minutes after each send/silence. Daily cap raised to 5 nudges
  with spaced windows.
- Langfuse eval case `gate_warm_checkin_curiosity`.

## [0.2.0] - 2026-12-08

### Added

- Short conversations are scanned: minimum threshold lowered to
  `MIN_SCAN_MESSAGES = 2` with a genuine-user-message check, so brief
  exchanges with commitments are no longer dropped as `too_short`
  (PR #2).
- Gateway injection permission diagnostics: a permission refusal is now
  distinguished from an offline home session (`permission_denied` status,
  `injection_allowed` in tick results), with the required
  `plugins.entries.pulse-lite.allow_gateway_injection: true` setting
  documented (PR #2).
- Synthetic nudge injections (and the assistant replies they trigger) are
  excluded when scanning transcripts so they are not re-extracted (PR #2;
  the visible framing used then was replaced by plain text in 0.3.3).

### Fixed

- Candidate filtering: single-word topics no longer collide in cooldown
  matching, snoozed/cooling topics cannot starve the candidate pool, topic
  identity has a single owner with symbol-aware tokenisation, and the
  candidate pool uses keyset paging (PR #3).

## [0.1.0] - 2026-12-07

### Added

- Initial public release of `hermes-pulse-lite`:
  - Session-end hook marking ended sessions dirty (cron's own runs
    excluded), one-auxiliary-call extraction of commitments, promises,
    watches, and curiosities with grounded evidence.
  - Serendipity engine: Mnemosyne memories, past-session topics, and
    Obsidian Vault signals paired with open items through a cheap
    decision gate that composes one natural, non-checklist nudge.
  - `tick()` scheduled pass with quiet hours (22:00–07:00), daily caps,
    home-chat injection with Bot Chat fallback, and item lifecycle
    (close/snooze/feedback votes).
  - Tools `pulselite_nudge` / `pulselite_tick`, `/pulselite` slash
    command, and `pulse-lite` CLI (`status`, `scan`, `items`, `home`,
    `digest`, `nudge-now`, `done`, `tick`).
  - Langfuse eval suite (`evals/`) for extraction and gate accuracy with
    deterministic graders and Bot-Chat-free trace logging.
