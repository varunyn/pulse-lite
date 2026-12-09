# Changelog

All notable changes to `hermes-pulse-lite` are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and versions follow `plugin.yaml`. `v0.1.0` and `v0.2.0` are git tags; the
intermediate `0.2.1`–`0.3.3` versions were deployment milestones of the same
codebase and are listed here so the history stays in one place.

## [Unreleased]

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
  silence reasons, gate scores, and delivery limits. Manage tracked items
  and export per-tick verdicts as labeled eval data.

### Fixed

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
