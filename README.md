# hermes-pulse-lite

An organic **serendipity and follow-up plugin** for [Hermes Agent](https://github.com/NousResearch/hermes-agent).

Most proactive agent plugins act like a todo-list cron job (`1. [promise] ...`). `pulse-lite` is built around a different idea: **high-bar, memory-grounded proactivity** powered by a cheap auxiliary model. It mines ended sessions for both follow-ups and *curiosities*, cross-pollinates them with dormant memories (Mnemosyne + past chats) and fresh local notes (Obsidian Vault), and stays silent unless a decision gate decides something is genuinely worth bringing up right now.

## How it works

1. **Passive capture (`on_session_end`)** — Marks ended non-cron sessions dirty in a local SQLite database (`<HERMES_HOME>/pulse-lite/pulse-lite.db`).
2. **Cheap extraction (`core/extraction.py`)** — Exports dirty transcripts via `hermes sessions export` and runs one `call_llm(task="compression")` call to extract:
   - `commitment` (user will do)
   - `promise` (Hermes will do)
   - `watch` (tell me when X changes)
   - `curiosity` (topics, books, tools, shows, or open questions the user cared about)
   along with a short `topic` tag and verbatim `evidence` quote. When the same session ends again, the scan reads new messages and checks whether they resolve any of the 20 most recent active follow-ups tracked for that session.
3. **Serendipity & decision gate (`core/signals.py`, `core/gate.py`)** — Combines open items with:
   - Dormant **Mnemosyne** memories (`MNEMOSYNE_URL` HTTP API or read-only `mnemosyne.db` fallback)
   - Older non-cron **session titles** from `state.db`
   - Recent **Obsidian Vault** signals (Markdown notes in your configured `vault_path`, optionally scoped with `vault_include_paths`)
   - Optional **deployment-local signals** (see [Local signal sources](#local-signal-sources))
   
   One auxiliary-LLM gate scores candidates on timeliness, novelty, and user feedback (`liked` / `meh` / `snooze`), returning `send: false` (silence) unless it clears `min_score` (default `7/10`, honoured as configured across `1–10` in both the combined gate and the optional JEV gate). When it does speak, it writes a single natural, grounded message.
4. **Quiet-hours & daily cap** — Never delivers during quiet hours (`22:00–07:00 America/Chicago`), enforces up to `max_nudges_per_day` (default `5`) nudges per day per channel (home chat and fallback) spaced via `spontaneous_jitter` (`08:30–20:30`), and still scans dirty sessions even after today's delivery cap is spent.

## Installation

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
| `serendipity_enabled` | `true` | Enable Mnemosyne + Vault + past-session cross-pollination |
| `vault_path` | unset | Optional path to your Obsidian/Markdown vault directory. Unset or `null` probes `HERMES_VAULT_DIR`, `/vault`, and `./Hermes-Vault`. |
| `vault_include_paths` | unset | Optional allowlist of Vault-relative files/folders. Unset or `null` scans all non-hidden Markdown notes in the Vault; `[]` disables Vault signals; e.g. `["Projects/Hawaii"]` scopes signals to that folder. |
| `allow_bot_chat_fallback` | `true` | Set to `false` to keep scheduled nudges in the configured home chat. |
| `allow_push_fallback` | `true` | When the home chat has no live session, send the nudge to the phone via the Hermes `push` platform (mobile-app connector or legacy push plugin) before the Bot Chat fallback; no-op when push is not configured. |
| `scheduler_enabled` | `true` | Run an in-gateway background timer (zero outer-agent tokens) |
| `scheduler_interval_minutes` | `20` | Minutes between in-gateway scheduled ticks (`5–1440`) |

Environment variables (optional):
- `MNEMOSYNE_URL` (default `http://127.0.0.1:8765`)
- `HERMES_VAULT_DIR` (default `/vault`, also probes `./Hermes-Vault`)
- `HERMES_CLI` (override path to `hermes` binary for `sessions export`)

## Commands & Tools

- **Slash command (`/pulselite`)**:
  - `/pulselite` — status (dirty queue, open items, scans, home chat)
  - `/pulselite home` — bind current chat as the primary delivery target
  - `/pulselite digest` — dry-run the decision gate and print what it would say (or why it stayed quiet)
  - `/pulselite nudge-now` — compose and inject into home chat immediately
  - `/pulselite done <id>` — close an item
  - `/pulselite snooze <id> [days]` — snooze an item (default 3 days)
  - `/pulselite liked [topic]` / `/pulselite meh [topic]` — steer future gate scoring
- **CLI**: `hermes [-p <profile>] pulse-lite status|scan|items|home|digest|nudge-now|done|tick|funnel|feedback [--json]`
- **Agent tools**: `pulselite_nudge`, `pulselite_tick`

### Diagnosing silent ticks (`funnel`)

Every `tick()` and manual nudge records one best-effort row in the `tick_events` ledger. It captures the outcome, delivery channel if applicable, gate score and reason, candidates considered, sessions scanned, and items found. Regular events are retained for 30 days. Events with a verdict remain available for feedback export.

```bash
hermes pulse-lite funnel --hours 72 --json
```

`funnel` aggregates the window: totals by status, silence breakdowns by detail/reason for `empty`/`quiet`/`capped`/`gated_silent` outcomes, gate-score summary (count/min/max/last/histogram), delivered/pushed/not_live totals, and the 20 most recent events.

### Local signal sources

Host-specific context (a saved-places export, a reading list, a project tracker) plugs in without patching the plugin: put a `local_signals.py` next to the deployed `__init__.py` that defines

```python
def gather_signals(hermes_home: pathlib.Path, limit: int) -> list[dict]:
    ...  # each dict needs a unique "signal_key"; other keys are free-form context
```

Its signals reach the decision gate as `local_signals` supporting context (and as JEV supporting signals). Failures are logged and ignored. The file is deployment-only and never committed here.

## Code layout

The plugin entry point (`__init__.py`) only registers hooks, tools and commands. Logic lives in `core/`, one concern per module:

| Module | Owns |
| --- | --- |
| `config` | Plugin settings (`plugins.entries.pulse-lite.settings`), parsed in one place |
| `clock`, `paths` | Plugin timezone and quiet hours; Hermes home, data dir, config.yaml |
| `store` | `pulse-lite.db` connection, schema and migrations (`PRAGMA user_version`) |
| `hermes_state` | Read-only queries against Hermes' `state.db` |
| `llm` | Auxiliary-model calls and response text extraction |
| `transcripts` | Session export, rendering, injected-nudge exclusion |
| `extraction` | Follow-up extraction and reconciliation (one call per scan) |
| `items` | Dirty queue, tracked items, feedback votes, home chat |
| `topics` | Topic matching, due dates, open-item eligibility |
| `signals` | Mnemosyne, past chats, Vault, local signal sources |
| `gate` | Candidate pool and decision (combined gate or JEV + writer) |
| `pacing` | Daily caps, spontaneous send window, retention |
| `ledger` | Tick outcome ledger, delivery states, funnel, verdicts |
| `host` | Gateway adapters: verified home-chat injection, phone push |
| `engine` | The tick and manual-nudge pipelines |
| `runtime`, `scheduler`, `commands` | Bound host context; in-gateway timer; slash/CLI/tool handlers |

Run the tests with `python3 -m unittest discover -s tests`.

## Dashboard

`dashboard.py` (page in `web/dashboard.html`) shows recent tick outcomes, gate scores, delivery limits, and tracked items from each profile's database. Done, Snooze, Meh, and Liked use the deployed plugin's own actions. Recent activity identifies confirmed sends and fallback handoffs. You can leave a verdict and optional note, then export labeled examples with `hermes pulse-lite feedback --json`.

```bash
python3 dashboard.py --home ~/.hermes --port 8799   # http://127.0.0.1:8799
python3 dashboard.py --snapshot dash.html           # static page, data embedded
```

## Evals (with Langfuse)

`evals/` tests both prompt-heavy stages (`core/extraction.py` `PROMPT` extraction and `core/gate.py` `GATE_PROMPT` decision gate + organic voice) and logs datasets, OTLP traces, and numeric scores (`pass`, `grounded`, `voice_clean`) to **Langfuse** (v4 `/api/public/otel/v1/traces`, `/api/public/scores`, `/api/public/datasets`):

- `evals/datasets/extraction.json` — small talk (0 items), explicit date commitment, unfinished promise vs finished work, `curiosity` seed, prompt-injection resilience, and verbatim evidence grounding.
- `evals/datasets/gate.json` — Vault × dormant-memory serendipity hit, low-signal silence, feedback-suppressed topic (`meh`/`snooze`), due-today commitment, and anti-boilerplate checks.

Run inside the Hermes container (or any environment with `agent.auxiliary_client`):

```bash
PYTHONPATH=/opt/hermes HERMES_HOME=/opt/data/profiles/daily \
  python3 evals/run_evals.py --run-name my-prompt-v1
```

Pass `--no-langfuse` for offline local runs, or `--suite extraction|gate` to run one suite.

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
