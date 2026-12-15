# Design: threads and moves

Status: v0.5.0 implemented (threads and text moves) · v0.5.1 implemented in part (engaged/ignored outcomes, response profile, gate `why_now`) · v0.5.2 planned · v0.6.0 implemented (goal titles and steps)

## Problem

Pulse-lite is a follow-up tracker. It extracts four kinds of item from past
chats (commitment, promise, watch, curiosity) and asks a gate whether any of
them is worth repeating back. That model cannot produce the proactivity users
expect from an assistant that pays attention:

- **No ongoing situations.** A chat about something still unfolding (a plan,
  a goal, a habit, a problem) yields nothing unless it contains an explicit
  obligation. Extraction deliberately drops the work in progress.
- **No sense of what is missing.** Nothing records what is known and what is
  still open, so pulse-lite can never ask the one question that would move a
  situation forward.
- **No time awareness beyond a literal due date.** Things become relevant as
  time passes, but a situation without an explicit date never ripens.
- **No fresh information.** The writer may use only the supplied text, so it
  can never bring in news, prices, weather, or anything else from outside.
- **Weak candidates.** On a production deployment over three days, the ledger
  showed 160 ticks and 6 sends, half of them test messages. The rest restated
  Hermes' own stale promises as if work were under way, or echoed a stored
  memory of pulse-lite's own output. The gate held back correctly because the
  pool contained nothing worth saying.

Lowering thresholds only sends more of the same. Silence is the right
behavior for a weak pool. The fix is a better pool.

## Goals

1. Proactivity across any topic, with no per-domain code, schemas, or
   slot lists. The model decides what matters for whatever the user talked
   about.
2. Messages that move a situation forward: ask for what is missing, offer to
   do work, bring in fresh information, check in, remind.
3. Timing that comes from the situation itself, not from fixed schedules.
4. Behavior that adapts to how the user responds.
5. Keep the existing principles. Silence is the default, the daily caps,
   quiet hours, and send window stay, and every send has a concrete reason.

## Non-goals

- Domain features (calendars, nutrition databases, booking integrations).
  Tools belong to Hermes. Pulse-lite decides when to use them and why.
- Acting without the user. Pulse-lite proposes. Work that changes anything
  happens in a conversation the user is part of.
- Cross-profile threads.

## Concepts

### Thread

A thread is one ongoing situation in the user's life that a well-timed
message could help with. The model writes every field in its own words.

| Field | Meaning |
| --- | --- |
| `title` | A short name for the thread, 2–6 words ("Hawaii trip"). Since v0.6.0. |
| `situation` | One or two sentences: what is going on. |
| `known` | Short list of facts already established in chat. |
| `unknown` | Short list of open details that would change what help is useful. |
| `steps` | The checklist of concrete things that need to happen, each `{text, done}` (at most 8). The planner writes and updates it, and the user can tick or untick a step from the dashboard. A plan never unticks a step: `threads.apply` keeps every done step done, and only the user's `set_step` clears one. Since v0.6.0. |
| `horizon` | A date or window when one exists (`YYYY-MM-DD`, `YYYY-MM-DD..YYYY-MM-DD`), or `ongoing`, or `none`. |
| `review_at` | When the planner wants to look at this thread again even if nothing is said. The model picks it. |
| `status` | `active`, `dormant`, or `closed` (with a closing reason). |
| `sessions` | The sessions it was built from (provenance). |

Only threads about the user's life, goals, plans, interests, or wellbeing
qualify. A passing technical question answered on the spot, work that was
finished in the chat, and Hermes' own task chatter are not threads.

### Move

A move is one possible message for a thread. The planner proposes 1–3 moves
per thread and replaces them on every re-plan.

| Field | Meaning |
| --- | --- |
| `kind` | `ask`, `offer`, `check_in`, or `remind`. |
| `brief` | What the message should achieve, in one sentence (not the final wording). |
| `why` | Why this would help, and why at this time. |
| `not_before` / `expires` | The window in which the move makes sense. |

The four kinds describe what a message does, never what it is about. They
cover every topic, and no code ever needs to branch on the topic. Every move
can be written from the thread alone: a message that needs fresh outside
information (news, prices, weather) is an `offer` to look it up, which the
home agent does with its tools once the user says yes.

| Kind | Purpose | Example shape |
| --- | --- | --- |
| `ask` | Fill an `unknown`. | "Roughly when are you thinking?" |
| `offer` | Suggest work Hermes could do. | "Want me to compare a few options?" |
| `check_in` | Ask how something went, or whether it is still happening. | "Did that end up working?" |
| `remind` | Surface something tied to a time. | "That's tomorrow." |

## Pipeline

```
session ends ─▶ dirty queue ─▶ planner (1 aux call) ─▶ threads + moves
                                    ▲                        │
            review_at reached ──────┘                        ▼
                                              tick: due moves ─▶ gate ─▶ deliver
                                                                         │
                         user reply in home chat ◀───────────────────────┘
                         (scanned like any session → planner updates thread)
```

### 1. Capture (unchanged)

`on_session_end` → `items.mark_dirty` → `dirty` queue with retry and backoff.
The cron exclusion stays. The planner additionally skips sessions that are
test or delivery probes (the gate and planner see `source` and title).

### 2. Planner (replaces extraction)

One auxiliary call per scanned session, the same budget as today. Input:

- the new messages since the last scan (existing watermark logic);
- a compact index of active threads: `id`, `situation`, `horizon`, the
  latest move kinds (about 30 tokens each, newest first, capped at
  `MAX_THREADS_IN_PROMPT`, default 40);
- the user's response profile (see step 6);
- the reference time.

Output (JSON):

```json
{
  "threads": [
    {
      "id": 12,                        // or null for a new thread
      "situation": "...",
      "known": ["..."], "unknown": ["..."],
      "horizon": "2027-03-14..2027-03-21",
      "review_at": "2027-01-20",
      "status": "active",
      "moves": [
        {"kind": "ask", "brief": "...", "why": "...",
         "not_before": "2026-12-11", "expires": "2026-12-25"}
      ],
      "evidence": "exact words from one line"
    }
  ]
}
```

Rules the prompt enforces:

- Update an existing thread rather than creating a near-duplicate. Thread
  identity is the planner's job, which deletes the token-matching heuristics
  in `topics.same_topic`.
- Only threads tied to the user's life (see Concepts). Never invent facts:
  `known` holds only what was said, and the planner never guesses dates.
- Hermes' own "I'll do X" lines are context for a thread, never a move. A
  move must be something the next message can actually deliver.
- Prefer at most one `ask` per thread at a time, choosing the unknown that
  most changes what help is useful.
- Close a thread when the chat shows it finished, was dropped, or the user
  declined help with it.

Parsing stays strict, with the same model as `parse_scan_result`: a thread
update with a non-integer or unknown `id` is dropped, `evidence` must quote a
transcript line, and an unparseable reply is a retryable `parse_error`.

### 3. Time-based re-plan

Threads change without new chat. A horizon gets closer, a move expires, an
`ask` goes unanswered. Rather than deterministic countdown rules, the planner
picks `review_at` itself. A tick that finds threads past `review_at` re-plans
them in **one batched call** (up to `REPLAN_BATCH`, default 8 threads; at most
one batch per tick, before delivery). The batch prompt gets each thread with
its move history and outcomes, plus the current time, and returns the same
thread schema.

Retention: a thread with `horizon: none` and no activity or re-plan output
for `DORMANT_AFTER_DAYS` (default 21) becomes `dormant`. Dormant threads stay
in the index at lower priority and can be revived by new chat.

### 4. Selection and gate

On a tick that passes quiet hours, caps, the send window, and home checks:

1. Candidates are **due moves**: `not_before <= now < expires`, thread
   `active`, the thread not messaged in the last `THREAD_GAP_HOURS` (4; keyed on
   thread id, so it needs no topic matching), and the move not snoozed. The planner owns the
   pace: `not_before` and the re-plan after every send decide when a thread
   is touched again.
2. Supporting context comes from the existing sources: recent Vault notes,
   dormant memories from the selected store (native, Hindsight or Mnemosyne), local signals, the response profile. They
   inform the decision and the message. They are **no longer standalone
   candidates**, which removes the echo-of-own-output failure. A memory
   that originated from a pulse-lite or cron turn is excluded at the source.
3. The existing gate (combined or JEV) rates the due moves. The rubric
   changes from "is this old item worth repeating" to "does this move help
   now, given the thread". The threshold, the silence default, and
   `recently_nudged` handling keep their meaning.

### 5. Delivery

Every move is a **text move**: the gate's writer produces 1–3 sentences
from the thread and the move. Delivery is unchanged: home chat, then push,
then Bot Chat, with the same caps and verification.

v0.5.0 planned a second kind of move and dropped it before release, so that
no planned move is undeliverable:

- **Tool moves** (`inform`, deferred): pulse-lite would inject a **brief**, not a finished
  message. A delivered nudge is already a user-role message in the home
  chat, which the home agent answers with a full turn that has its tools and
  the conversation's context. The brief states the thread, the move, the
  why, and the instruction to reply to the user in 1–3 sentences only if it
  finds something worth saying. The home agent does the research and writes
  the message. Pulse-lite never needs to know which tools exist.

An accepted `offer` needs no state machine. The user answers "yes" in the
home chat, and the home agent does the work in that conversation. The next
scan of the home chat updates the thread.

Tool moves would need a live home chat. When the home chat is not live,
a tool move would stay due and only text moves could use push. (A later version can
run tool moves as one-shot Hermes cron jobs delivered to push; see open
questions.)

### 6. Learning from responses

Today `transcripts.exclude_injected` drops injected nudges and the reply
turn before scanning, so pulse-lite never sees how the user reacted. The
planner needs that signal:

- The home-chat scan keeps injected nudges, rendered as
  `[pulse-lite move <id>: kind]` lines (still excluded as a source of new
  threads and evidence), so the planner can see the user's reply.
- Each sent move records an `outcome`: `engaged` (a user message in that
  session within `RESPONSE_WINDOW_HOURS`, default 12, that the planner
  judges a reply), `declined` ("not now", "stop asking"), or `ignored` (no
  user message in the window).
- A compact **response profile** is rebuilt from the last 50 outcomes by kind,
  plus explicit `/pulselite liked|meh|stop` votes, for example `ask:
  engaged 4/6; inform: ignored 3/3; declined: weekend check-ins`. Both the
  planner and the gate receive it. This replaces fixed rules about how often
  to ask.

### 7. Pacing and guardrails

Unchanged: quiet hours, `max_nudges_per_day`, the spontaneous window and
push-back, the one-ledger-row-per-tick rule, and reserve/release slots.

New:

- A thread rests `THREAD_GAP_HOURS` (4) after a message, unless a `remind`
  move became due after it. (A fixed 72-hour cooldown was dropped before
  release: it overrode the planner and silenced a trip two days out. The
  later once-a-day rule was replaced in 0.6.0: it held a same-day follow-up
  on a trip until the next day.)
- Every active thread keeps a move due within `NEXT_TOUCH_DAYS` (2), aimed
  at its next open step; slow goals get a light one.
- An unanswered `ask` is not re-asked. The re-plan sees the `ignored` outcome
  and chooses something else or lets the thread rest.
- `MAX_ACTIVE_THREADS` (default 60). Beyond that, the least recently active
  threads go dormant.

## Data model (schema v5; v7 adds `threads.title` and `threads.steps`)

New tables in `store.py`:

```sql
CREATE TABLE threads(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  situation TEXT NOT NULL,
  known TEXT NOT NULL DEFAULT '[]',      -- JSON list
  unknown TEXT NOT NULL DEFAULT '[]',    -- JSON list
  horizon TEXT NOT NULL DEFAULT 'none',
  review_at REAL,
  status TEXT NOT NULL DEFAULT 'active', -- active | dormant | closed
  closed_reason TEXT NOT NULL DEFAULT '',
  created_at REAL NOT NULL,
  updated_at REAL NOT NULL,
  last_nudged_at REAL
);
CREATE TABLE thread_sessions(
  thread_id INTEGER NOT NULL, session_id TEXT NOT NULL, evidence TEXT NOT NULL,
  PRIMARY KEY(thread_id, session_id)
);
CREATE TABLE moves(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  thread_id INTEGER NOT NULL,
  kind TEXT NOT NULL,                    -- ask | offer | check_in | remind
  brief TEXT NOT NULL, why TEXT NOT NULL,
  not_before REAL NOT NULL, expires REAL NOT NULL,
  state TEXT NOT NULL DEFAULT 'planned', -- planned | sent | superseded | expired
  sent_at REAL, outcome TEXT NOT NULL DEFAULT '', -- engaged | declined | ignored
  event_id INTEGER                       -- tick_events row that sent it
);
```

A re-plan marks a thread's `planned` moves `superseded` and inserts the new
ones in the same transaction. Sent moves are history and are never rewritten.

`tick_events` gains `thread_id` and `move_id` (through `_ADDED_COLUMNS`) and
keeps `item_ids` until the v0.6 cleanup. `feedback` gains `thread_id`.

### Migration from items

The v4 migration converts each `open`/`delivered` item into a thread
(`situation` = item text, `known` = [evidence], `review_at` = now) with no
moves, so the first tick re-plans it. `promise` items close as
`closed_reason='migrated: hermes promise'`, since they are no longer moves.
The `items` table stays read-only for one release so the dashboard's history
keeps working, then is dropped in v0.6.

## Module changes

| Module | Change |
| --- | --- |
| `extraction` | Becomes `planner`: session scan + batched re-plan, one prompt family, strict parsing. |
| `items` | Split: the dirty queue becomes `scan_queue`, the home chat moves to `host`, and a new `threads` module owns threads, moves and votes (outcomes and the response profile arrive in v0.5.1). |
| `topics` | Deleted: thread identity replaces `same_topic` and the topic cooldown. Local date parsing lives in `clock.parse_local`. |
| `gate` | Candidates are due moves. Signals become context only. (A brief mode for tool moves is deferred.) |
| `signals` | Excludes memories that originated from cron or pulse-lite turns. `gather_past_session_topics` and the `signals_seen` cooldown are deleted (the planner covers past chats). |
| `transcripts` | Renders injected nudges as move markers for the home-chat scan instead of dropping them. |
| `engine` | Tick: scan → re-plan batch → pacing → gate → deliver (text or brief). Records the move outcome window. |
| `ledger`, `dashboard` | Thread and move columns. A Threads view shows each thread's situation, unknowns, planned moves, and why. |
| `commands` | `/pulselite threads`, `/pulselite stop <thread>`, and `done`/`snooze` operating on threads. |

## Token budget

| Step | Today | Proposed |
| --- | --- | --- |
| Session scan | 1 aux call | 1 aux call (larger input: the thread index) |
| Re-plan | — | ≤ 1 batched aux call per tick, only when a `review_at` is past |
| Gate | 1 aux call (or JEV + writer) | Unchanged |
| Tool move (deferred) | — | 1 home-agent turn, only when an `inform` move clears the gate |

Until tool moves exist, fresh information costs nothing extra in pulse-lite:
an accepted `offer` runs in the user's own home-chat turn.

## Rollout

1. **v0.5.0 – threads and text moves.** Schema v5, planner, re-plan, gate on
   moves, text delivery, migration, dashboard Threads view. Every move is a
   text move; fresh information is offered, not sent. (Planning `inform`
   moves and holding them back was tried on a live deployment and dropped:
   a held move silently swallowed requests such as "tell me the weather
   before the trip". Schema v5 supersedes those moves and re-plans their
   threads.)
2. **v0.5.1 – responses.** Move markers in the home-chat scan, outcomes,
   response profile. *Shipped:* `engaged` / `ignored` outcomes judged
   deterministically from the home chat (a genuine user turn within
   `RESPONSE_WINDOW_HOURS`), the response profile for planner and gate, and a
   required `why_now` on every gate decision (`deadline`, `fresh_signal`,
   `natural_moment`, `none`; `none` holds the send). *Still open:* move markers
   in the home-chat scan and the planner-judged `declined` outcome, which need
   the scan to see the user's reply next to the nudge.
3. **v0.5.2 – tool moves (deferred).** Reintroduce `inform` with brief injection into the live home chat behind
   `tool_moves_enabled` (default `false` until it is verified on a live
   deployment).
4. **Later.** Tool moves when the home chat is not live (one-shot cron to
   push), if v0.5.2 proves useful.

Each step runs the regression suite and a live delivery test per affected
profile before it ships.

## Evaluation

- `funnel` reports candidates by move kind, sends by kind, and outcomes by
  kind. Success means the engaged rate goes up and the share of sends with a
  `not_worth_it` verdict stays low.
- A fixture set of anonymized transcripts covering varied situations
  (planning, ongoing habits, one-off questions that must not become threads,
  finished work, declined help) checks planner output shape and thread
  identity across sessions.
- Existing invariants keep their tests: silence default, caps, quiet hours,
  queue draining before delivery, one ledger row per tick.

## Open questions

1. **How a brief looks in the home chat.** Injected text is persisted as a
   user-role row. Before v0.5.2, verify how the brief is shown to the user
   (internal notification or a visible user message). If it is visible, keep
   it short and clearly labeled, or find a host-supported hidden instruction
   channel.
2. **Staying silent after a brief.** If the home agent finds nothing worth
   saying, it must be able to end without a visible reply. Verify that the
   host supports this for injected turns, or have the brief ask for a
   one-line "nothing new on X" reply and count it as low value.
3. **Thread index size.** 40 threads × ~30 tokens fits in every scan. If
   real deployments exceed that, preselect by recency plus embedding
   similarity to the new messages. Do this only after measuring.
4. **JEV rubric.** JEV levels describe item check-ins today. Move-kind
   wording needs a rubric revision and new calibration examples from
   `feedback --json`.
