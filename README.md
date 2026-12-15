# hermes-pulse-lite

A **proactive, memory-grounded companion plugin** for [Hermes Agent](https://github.com/NousResearch/hermes-agent).

Most proactive agent plugins act like a todo-list cron job (`1. [promise] ...`). `pulse-lite` keeps track of what is going on in the user's life instead: the plans, goals, problems, events and interests that continue after a chat. For each one it works out what a well-timed message could do next: ask for a missing detail, offer to do work (including looking up fresh information), check in, or remind. A decision gate stays silent unless one of those messages genuinely helps right now.

Nothing in the plugin knows about any particular topic. Trips, health goals, a job search or a home project all use the same generic structure, and the model decides what each situation needs.

## How it works

![How pulse-lite works: ended chats are queued, a timed tick plans threads, a decision gate scores one due move, and delivery injects it into the home chat](docs/architecture/pulse-lite-overview.svg)

An interactive version, [`docs/architecture/pulse-lite-overview.html`](docs/architecture/pulse-lite-overview.html), works offline: download it and open it in a browser to see each component's explanation and links to its source lines. It is generated from [`pulse-lite-overview.architecture.json`](docs/architecture/pulse-lite-overview.architecture.json) with [Archify](https://github.com/tt-a1i/archify).

1. **Passive capture (`on_session_end`)**: queues ended non-cron sessions in a local SQLite database (`<HERMES_HOME>/pulse-lite/pulse-lite.db`). Deleting a chat (`on_session_delete`, reason `delete`) removes what pulse-lite learned from it: its quotes, and any thread that came only from it.
2. **Planner (`core/planner.py`)**: reads each queued transcript in-process through Hermes' storage interface and makes one auxiliary call (`call_llm(task="compression")`) that sees the new messages and the open threads. It returns new or changed **threads**. A thread is one ongoing situation, with:
   - `title`: a short name, as the user would call it;
   - `situation`: what is going on;
   - `steps`: a checklist (2–8) of what needs to happen for it to be done, by the user or by Hermes. A plan never unticks a step;
   - `known` / `unknown`: what is settled and what is still open;
   - `horizon`: a date or window, `ongoing`, or `none`;
   - `review_at`: when to look again even if nobody mentions it;
   - up to three **moves**: possible messages, each with a kind (`ask`, `offer`, `check_in`, `remind`), a brief, a reason, and a time window. Moves aim at the next open step.

   Every change must quote the chat line it rests on. Hermes saying "I'll do X" is never a move, and passing technical questions or finished work never become threads.
3. **Re-planning as time passes**: a tick re-plans, in one batched call, the threads whose `review_at` has passed. It sees each thread's move history and the current time, so a thread can ripen as its horizon gets closer, move on after an unanswered question, go dormant, or close.
4. **Decision gate (`core/gate.py`)**: candidates are the due moves, at most one per thread, and a thread rests 4 hours after a message (a reminder that became due since is the exception); how often a thread is touched is the planner's call, and it keeps a touch due within 2 days for every active thread. Dormant memories from the profile's memory store (Hermes **native** memory, **Hindsight** or **Mnemosyne**, see [Memory source](#memory-source)), recent **Obsidian Vault** notes and optional [local signals](#local-signal-sources) ride along as supporting context. One auxiliary call, or JEV plus a writer, returns `send: false` unless a move clears `min_score` (default `7/10`), and otherwise writes one natural, grounded message.
5. **Pacing**: never delivers during quiet hours (`22:00–07:00 America/Chicago`), sends at most `max_nudges_per_day` (default `5`) per channel, spaces sends via `spontaneous_jitter` (`08:30–20:30`), and keeps planning even after the day's cap is spent.

Every move is written from the thread alone. When a situation needs fresh outside information (news, prices, weather), the move is an `offer` to look it up; the home agent does that with its tools when the user says yes. See `docs/design/threads.md`.

## Installation

Requires Hermes `>= 1.0.4` (`requires_hermes` in `plugin.yaml`).

Copy the runtime files — `plugin.yaml`, `__init__.py` and the `core/` package — into your Hermes plugins folder (either root `<HERMES_HOME>/plugins/pulse-lite` or profile-specific `<HERMES_HOME>/profiles/<profile>/plugins/pulse-lite`):

```bash
mkdir -p ~/.hermes/plugins/pulse-lite
rsync -a --delete --exclude __pycache__ --exclude local_signals.py \
  plugin.yaml __init__.py core ~/.hermes/plugins/pulse-lite/
```

`--exclude local_signals.py` keeps a deployment-local signal source (below) in place across updates.

Enable `pulse-lite` in your profile's `config.yaml` under `plugins.enabled` and grant gateway injection permission so it can deliver nudges into your live home chat, then restart the Hermes gateway:

```yaml
plugins:
  enabled:
    - pulse-lite
  entries:
    pulse-lite:
      allow_gateway_injection: true
```

In the chat where you want proactive nudges delivered first, run:

```text
/pulselite home
```

### Scheduled pass (in-gateway by default)

When loaded inside a live Hermes gateway (`scheduler_enabled: true`, the default), `pulse-lite` runs its own lightweight background timer every `scheduler_interval_minutes` (default `20`) and calls `tick()` directly in-process with **zero outer-agent tokens**.

If you prefer an external cron job instead, set `scheduler_enabled: false` and create a cron job with `enabled_toolsets: ["pulse-lite"]` that calls `pulselite_tick` with `limit: 3`, forwarding `digest` verbatim only for `not_live` when Bot Chat fallback is enabled and replying `[SILENT]` otherwise.

## Configuration

Set `allow_gateway_injection: true` under `plugins.entries.pulse-lite` (required by Hermes for home-chat delivery) and configure plugin options under `plugins.entries.pulse-lite.settings`.

| Key | Default | Description |
| --- | --- | --- |
| `enabled` | `true` | Master switch for `on_session_end` dirty marking |
| `transcript_chars` | `24000` | Max tail characters read per session scan |
| `min_score` | `7` | Minimum decision-gate score (`1–10`, clamped). Both gates honor values below `7`. JEV's suppression rating never counts toward eligibility. |
| `max_nudges_per_day` | `5` | Max nudges per day per channel |
| `spontaneous_jitter` | `true` | Pick a random daily time window (`08:30–20:30`) before running the decision gate |
| `jev_gate_enabled` | `false` | Use the profile's installed `hermes-jev` plugin to choose a candidate. The existing auxiliary model writes only when JEV finds a candidate worth sending. |
| `serendipity_enabled` | `true` | Offer memories and Vault notes to the decision gate as supporting context |
| `memory_source` | `auto` | Memory store read for supporting context: `auto`, `native`, `hindsight`, `mnemosyne` or `none` (see [Memory source](#memory-source)) |
| `vault_path` | unset | Optional path to your Obsidian/Markdown vault directory. Unset or `null` probes `HERMES_VAULT_DIR`, `/vault`, and `./Hermes-Vault`. |
| `vault_include_paths` | unset | Optional allowlist of Vault-relative files/folders. Unset or `null` scans all non-hidden Markdown notes in the Vault; `[]` disables Vault signals; e.g. `["Projects/Hawaii"]` scopes signals to that folder. |
| `allow_bot_chat_fallback` | `true` | Set to `false` to keep scheduled nudges in the configured home chat. |
| `allow_push_fallback` | `true` | When the home chat has no live session, send the nudge to the phone via the Hermes `push` platform (mobile-app connector or legacy push plugin) before the Bot Chat fallback; no-op when push is not configured. |
| `scheduler_enabled` | `true` | Run an in-gateway background timer (zero outer-agent tokens) |
| `scheduler_interval_minutes` | `20` | Minutes between in-gateway scheduled ticks (`5–1440`) |

### Memory source

The gate reads up to six dormant memories (for dated stores, last mentioned at
least three days ago). `memory_source: auto` (the default) follows the profile's own
`memory.provider` in `config.yaml`. Hermes keeps the native files next to an
external provider, so with Hindsight or Mnemosyne up to half of the memories
come from `USER.md`/`MEMORY.md` and the rest from that store:

| Store | Selected by | What is read |
| --- | --- | --- |
| Hermes native | `native`, or `auto` with any other provider (or none) | Entries of the profile's `memories/USER.md`, then `MEMORY.md` (undated, in file order) |
| Hindsight | `hindsight`, or `auto` with `memory.provider: hindsight` | The newest valid observations (Hindsight's consolidated beliefs), then `world` facts, of the profile's static bank via `memories/list`; `experience` facts (the agent's own actions) are skipped |
| Mnemosyne | `mnemosyne`, or `auto` with `memory.provider: mnemosyne` | Important active memories of this profile, from the dashboard API with a SQLite fallback |

Hindsight's endpoint, bank and key are resolved the way the Hindsight plugin
does: `<profile>/hindsight/config.json` (`api_url`, `bank_id`, `apiKey`), then
`HINDSIGHT_API_URL`, `HINDSIGHT_BANK_ID` and `HINDSIGHT_API_KEY` from the
profile `.env` or environment. When the plugin's own resolution could choose
another bank or address (`local`/`local_embedded` modes, `bank_id_template`,
per-chat `chats` banks or `recall_additional_banks`), Hindsight is not read
rather than guessed. Memories written by cron runs or by pulse-lite itself are dropped
from every store. An unreachable store only removes this supporting context.

Environment variables (optional):
- `MNEMOSYNE_URL` (default `http://127.0.0.1:8765`)
- `HERMES_VAULT_DIR` (default `/vault`, also probes `./Hermes-Vault`)

## Commands & Tools

- **Slash command (`/pulselite`)**:
  - `/pulselite`: status (queue, scans, active threads, planned moves, home chat)
  - `/pulselite home`: bind the current chat as the primary delivery target
  - `/pulselite threads`: list active threads with their title, step progress and next move
  - `/pulselite digest`: dry-run the decision gate and print what it would say (or why it stayed quiet)
  - `/pulselite nudge-now` (or `nudge`): compose and inject into the home chat immediately
  - `/pulselite done <thread>`: close a thread as finished
  - `/pulselite stop <thread>`: close a thread; no more messages about it
  - `/pulselite snooze <thread> [days]`: snooze a thread (default 3 days)
  - `/pulselite liked <thread>` / `/pulselite meh <thread>`: steer future gate scoring
- **CLI**: `hermes [-p <profile>] pulse-lite status|scan|replan|threads|home|digest|nudge-now|done|stop|tick|funnel|feedback [--json]`
  - `snooze`, `liked` and `meh` are slash commands only.
  - `tick` is a dry run by default: it never sends and never counts toward caps. `tick --emit` runs a real pass for script-only cron jobs and prints only the Bot Chat fallback digest (empty output means silent).
- **Agent tools**: `pulselite_nudge`, `pulselite_tick`

### Diagnosing silent ticks (`funnel`)

Every `tick()` and manual nudge records one best-effort row in the `tick_events` ledger. It captures the outcome, delivery channel if applicable, gate score and reason, candidates considered, the thread and move sent, sessions scanned, and threads updated or re-planned. Regular events are retained for 30 days. Events with a verdict remain available for feedback export.

```bash
hermes pulse-lite funnel --hours 72 --json
```

`funnel` aggregates the window: totals by status, silence breakdowns by detail/reason for `empty`/`quiet`/`capped`/`gated_silent` outcomes, gate-score summary (count/min/max/last/histogram), delivered/pushed/not_live totals, and the 20 most recent events.

It also reports `responses`: how many messages delivered into the home chat the user replied to within 12 hours (`engaged`), left unanswered (`ignored`) or still has time to answer (`pending`), with the reply rate split by move kind and by the gate's `why_now`. The same outcomes, summed up by kind as a response profile, steer the planner and the gate. `status` shows the last seven days.

### Local signal sources

Host-specific context (a saved-places export, a reading list, a project tracker) plugs in without patching the plugin: put a `local_signals.py` next to the deployed `__init__.py` that defines

```python
def gather_signals(hermes_home: pathlib.Path, limit: int) -> list[dict]:
    ...  # each dict needs a unique "signal_key"; other keys are free-form context
```

Its signals reach the decision gate as supporting context (`supporting_signals`, also offered to JEV). Failures are logged and ignored. The file is deployment-only and never committed here.

## Code layout

The plugin entry point (`__init__.py`) only registers hooks, tools and commands. Logic lives in `core/`, one concern per module:

| Module | Owns |
| --- | --- |
| `config` | Plugin settings (`plugins.entries.pulse-lite.settings`), parsed in one place |
| `clock`, `paths` | Plugin timezone, quiet hours and local date parsing; Hermes home, data dir, config.yaml |
| `store` | `pulse-lite.db` connection, schema and migrations (`PRAGMA user_version`) |
| `hermes_state` | The home-chat injection check (read-only `state.db`); transcripts are read through Hermes' storage interface |
| `llm` | Auxiliary-model calls and response text extraction |
| `transcripts` | Session export, rendering, injected-nudge exclusion |
| `scan_queue` | Ended sessions waiting for the planner, with retry backoff |
| `planner` | Threads from ended sessions and time-based re-plans (one call each) |
| `threads` | Threads, moves, votes and dormancy: what pulse-lite knows and could say |
| `signals` | Memories (native, Hindsight, Mnemosyne), Vault and local supporting context for the gate |
| `gate` | Decision over due moves (combined gate or JEV + writer) |
| `pacing` | Daily caps, spontaneous send window, retention |
| `ledger` | Tick outcome ledger, delivery states, funnel, verdicts |
| `host` | Home chat, verified home-chat injection, phone push |
| `engine` | The tick and manual-nudge pipelines |
| `runtime`, `scheduler`, `commands` | Bound host context; in-gateway timer; slash/CLI/tool handlers |

Run the tests with `python3 -m unittest discover -s tests`.

## Dashboard

`dashboard.py` (page in `web/dashboard.html`) opens on **Goals**: each active thread as a card with its title, horizon, the planner's checklist of steps (tick or untick them there; a plan never unticks a step), open questions, and the next planned move, plus resting and recently cleared goals. **Feed** lists what is coming up and, newest first, the messages that reached the user in the last 14 days and the goals that were cleared; messages about a thread that no longer exists (a deleted chat) are left out. The other tabs show recent tick outcomes, gate scores, delivery limits, and each profile's threads with their unknowns, planned moves (and why), and sent moves. Done, Stop, Snooze, Meh, and Liked use the deployed plugin's own actions. Recent activity identifies confirmed sends and fallback handoffs. You can leave a verdict and optional note, then export labeled examples with `hermes pulse-lite feedback --json`.

```bash
python3 dashboard.py --home ~/.hermes --port 8799   # http://127.0.0.1:8799 (--host to change)
python3 dashboard.py --snapshot dash.html           # static page, data embedded
```

## Evals (with Langfuse)

`evals/` tests the three prompt-heavy stages — the planner scan (`core/planner.py` `SCAN_PROMPT`), the re-plan (`REPLAN_PROMPT`), and the decision gate (`core/gate.py`, combined and writer prompts) — and logs datasets, OTLP traces, and numeric scores (`pass`, `grounded`, `voice_clean`) to **Langfuse** (v4 `/api/public/otel/v1/traces`, `/api/public/scores`, `/api/public/datasets`):

- `evals/datasets/planner.json` — small talk and finished work (no threads), dated plans and relative dates, Hermes promises that are not moves, a goal missing details (one ask), updating and closing an existing thread, fresh information offered rather than sent, prompt-injection resilience, and evidence grounding (any update `parse_plan` drops fails the case).
- `evals/datasets/replan.json` — a passed horizon closes, an unanswered ask is not repeated, stale interest rests, an upcoming horizon gets a timely move.
- `evals/datasets/gate.json` — a move with a supporting signal, low-value silence, feedback-suppressed situations (`stop`/`meh`), due-today reminders, choosing the timely candidate, no false work claims, and injection in a signal.

Each case fixes its own `now`, so results do not depend on the run date. Run inside the Hermes container (or any environment with `agent.auxiliary_client`):

```bash
PYTHONPATH=/opt/hermes HERMES_HOME=/opt/data/profiles/daily \
  python3 evals/run_evals.py --run-name my-prompt-v1
```

Pass `--no-langfuse` for offline local runs, `--suite planner|replan|gate` to run one suite, `--case <id>` (repeatable) for single cases, `--trials <n>` to repeat each case, or `--env-file <path>` to load Langfuse credentials from a profile `.env`.

## Releasing

Releases are automated by `.github/workflows/release.yml`. To cut one:

1. In the PR, bump `version` in `plugin.yaml` and add a matching
   `## [x.y.z] - YYYY-MM-DD` section to `CHANGELOG.md`. CI fails if the
   section is missing or empty.
2. Merge to `main`. When `v<version>` is not tagged yet, the workflow runs the
   tests, creates the tag on the merge commit, and publishes a GitHub release
   whose notes are that changelog section. Pushes that keep the version
   unchanged do not release.

## License

MIT
