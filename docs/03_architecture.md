# 3 · Architecture (working prototype)

Deliverable 3 of 6 is the code: `setuhaul_agent.py`, one file. This page explains it.
Library versions are in the [README](../README.md).

## The idea in one line

A language model sits only at the edges, where drivers write messy text. Code decides capacity.

Anthropic's advice is to use the simplest thing that works. So most of the service is a **workflow** (fixed code
paths). Only one part is an **agent** (it chooses its own next step): reading a driver's message and choosing which
tool to call next. Every tool checks identity, rules and capacity in code. If the model is down, a deterministic
"rules brain" calls the same tools with the same checks.

## L1 · System view

```mermaid
flowchart LR
    D[Driver phone<br/>chat page] -->|OTP login, then token| API[FastAPI app<br/>/api/chat, /invocations]
    API --> ENG[Conversation engine<br/>identity, duplicates, rate limit, state]
    ENG --> BR{Brain}
    BR -->|key set| LLM[LLM tool calling<br/>Gemini, OpenRouter or any OpenAI-compatible]
    BR -->|no key or outage| RB[Rules brain<br/>same tools, templates]
    LLM --> T[Tools<br/>8 policy-enforcing functions]
    RB --> T
    T --> CAP[Capacity layer<br/>feasibility check, commit_booking, dock-time ledger]
    CAP --> DB[(SQLite system of record<br/>seed tables + 11 added tables)]
    TICK[Every 5 min and on events:<br/>reconcile] --> CAP
    TICK --> SCH[Facility scheduler<br/>PRIORITY rule, CP-SAT advice]
    TICK --> N[Notifier and nudger]
    N --> D
    CAP --> ESC[Escalations<br/>hand-off record, routing chain, SLA]
    ESC --> OPS[Ops console /ops<br/>approve, acknowledge, block a dock, replan]
    OPS --> CAP
```

## L2 · Components

| Component | What it does | Agent or workflow |
|---|---|---|
| Auth | Phone + one-time code, then a signed token (HS256). Only drivers with an active trip get in. Swap for Cognito in production. | workflow |
| Conversation engine | Finds the driver from the token, picks or asks for the trip, drops duplicates, rate-limits, keeps state per thread, writes a trace with phone numbers masked. | workflow |
| Brain (LLM) | Reads the message, picks the next tool, writes the reply in the driver's language. Max 6 tool rounds. | **agent** |
| Brain (rules) | Same tools, fixed order: status, then ETA, then options, then booking. Used in tests, evals and outages. | workflow |
| Language | Detects English, Hindi (script) and Hinglish (words). Parses times, delays and limits. Reply templates in English and Hindi. | workflow |
| Tools | `get_trip_status`, `select_trip`, `record_eta`, `find_slot_options`, `book_option`, `cancel_request`, `escalate_to_human`, `explain_policy`. | workflow (called by the agent) |
| Feasibility | The written check of decision 4. Returns candidates or the reasons each slot fails. | workflow |
| Booking | `commit_booking` is the only path that writes a booking. `BEGIN IMMEDIATE`, re-check, claim dock minutes. | workflow |
| Dock-time ledger | One row per dock per 5 minutes. Primary key `(dock_id, bucket_ts)`. Two owners are impossible. | database |
| Reconcile | Every 5 minutes and after events: releases dead bookings, flags stale data, assigns yard trucks, moves them earlier when a dock frees, retries open no-slot tickets, sends proactive messages. | workflow |
| Scheduler | PRIORITY dispatch rule for live decisions. CP-SAT (OR-Tools) as a comparison and planner advice. | workflow |
| ETA model | Quantile gradient boosting (p10, p50, p80 slip). Falls back to a table. | small ML |
| Escalation | Hand-off record, routing chain that skips vacant roles, deadline by severity, re-route when late, nudges. | workflow |
| Output guard | Blocks a reply that claims a booking the tools did not make, or names a dock, time or order the tools did not return. | workflow |
| Ops console | Overview, dock board, approvals, tickets, traces, metrics, dock events, clock for demos. | workflow |

## Where the model may and may not act

| The model may | The model may not |
|---|---|
| Understand "kal wala nahi, 020 wala" | Decide whether a truck fits a dock |
| Choose to ask a question instead of searching | Promise a slot the tools did not return |
| Choose which tool to call next | Book without the driver's explicit choice (blocked in code) |
| Write the reply in Hindi or English | See or quote other drivers' trips |
| Explain the priority policy | Change rules because a message says so |

## A booking, step by step

```mermaid
sequenceDiagram
    participant Dr as Driver
    participant En as Engine
    participant Br as Brain
    participant To as Tools
    participant Db as Database
    Dr->>En: "1"
    En->>En: token gives driver, thread gives trip, not a duplicate
    En->>Br: message + state (awaiting option choice)
    Br->>To: book_option(1)
    To->>Db: BEGIN IMMEDIATE
    To->>Db: re-check slot, dock fit, free dock minutes, driver limits
    alt still free
        To->>Db: insert appointment, claim ledger buckets, COMMIT
        To-->>Br: CONFIRMED, D2 12:35
        Br-->>Dr: "Confirmed: Dock D2 ... reach the gate by 12:20"
    else taken or changed
        To->>Db: ROLLBACK
        To-->>Br: GONE + reason + fresh options
        Br-->>Dr: "Sorry, it was just taken. Nothing was booked. Here is what is open..."
    end
```

## Data we added to the seed

| Table | Why |
|---|---|
| `dock_time_ledger` | Owner of each 5-minute dock bucket. Stops overlaps that the slot index cannot see. |
| `appointment_meta` | Planned dock start and end, hold kind, expiry, risk state of each booking. |
| `slot_offers` | What each driver was shown, so "option 1" means the same thing at booking time. |
| `thread_state` | What we wait for from the driver, language, clarifications, nudges. |
| `escalations` | Ticket, hand-off record, routing, deadline, status. |
| `agent_traces` | Every turn: tools called, results, guardrail hits, latency, masked text. |
| `replay_queue` | Seed messages stamped after the 10:00 take-over, replayed at their own time. |
| `auth_otp` | Hashed one-time codes. |
| `facility_plans`, `reconcile_log`, `app_settings` | Scheduler output, audit trail, clock and secrets. |

We also added trigger guards on the seed tables (a booking into a BLOCKED slot, a cold load on a standard dock,
a booking for a cancelled shipment, and more). See the bottom of [01b_data_audit.md](01b_data_audit.md).

## From prototype to production

| Prototype | Production |
|---|---|
| SQLite, one writer | PostgreSQL. `SELECT ... FOR UPDATE` on the slot, and an exclusion constraint on `(dock_id, tstzrange)` instead of 5-minute buckets. |
| 5-minute tick in process | A scheduled job plus events from gate and dock systems on a queue. |
| OTP + HS256 token | Amazon Cognito (or the client's identity provider). |
| `/ping` and `/invocations` | Already the Bedrock AgentCore runtime contract, so the same app can be deployed there. |
| Rules brain as fallback | Keep it. It is also the regression baseline for every model change. |
| Traces in a table | Same fields to an observability tool; PII already masked. |
