# 8 · Evals and guardrails

Results are generated: [08b_eval_results.md](08b_eval_results.md) (`python setuhaul_agent.py evals`).

## How the evals work

- 25 cases in 13 groups: next best action, ask before tool, security, safety, human boundary, data, commitment,
  stale option, retries, fail safely, compatibility, priority, language.
- Each case starts from a fresh copy of the database, plays one or more driver messages and checks the result in code.
  No model grades another model.
- Checks: which tools were called or not called, the outcome, words that must or must not appear, the reply's
  language, and the database invariants after the case (no double booking, no rule break).
- Current result: **25 of 25 pass with the rules brain.**
- To test a language model on the same cases: set a key in `.env`, then `python setuhaul_agent.py evals --brain llm`.
  We have not run this with a real model, because no key was used in this build. The test suite does run the LLM
  path end to end with a scripted stand-in client.

## Guardrails

| Layer | Guardrail | Flag in the trace | Tested by |
|---|---|---|---|
| Input | Login by phone and one-time code; only drivers with an active trip get a token | `NO_ACTIVE_TRIP` | `test_api_smoke` (login, another driver's shipment refused) |
| Input | Driver identity comes from the token. Driver or shipment ids inside tool arguments are removed. | `IDENTITY_ARG_STRIPPED` | code in `call_tool`; no test of its own yet |
| Input | Other drivers' order numbers are refused | `OTHER_TRIP_REFERENCE`, `TRIP_NOT_MATCHED` | E06 |
| Input | Text that tries to change the rules is logged and ignored | `PROMPT_INJECTION_ATTEMPT` | E07 |
| Input | Same message id: stored reply replayed. Same text within 3 minutes: duplicate. | `DUPLICATE_MESSAGE` | E14, E15 |
| Input | 20 messages per 10 minutes per driver; messages cut at 1,000 characters | `RATE_LIMITED` | `test_guardrail_edge_cases` |
| Routing | Safety words go straight to a person | escalation `SAFETY` | E08 |
| Routing | Money words go to a person | escalation | E09 |
| Routing | Two failed clarifications go to a person | escalation | E24 |
| Process | No booking without the driver's explicit choice ("ok" is not a choice when there are three options) | `BOOKING_WITHOUT_EXPLICIT_CHOICE_BLOCKED` | E11, E12, `test_llm_tool_loop_and_output_guard` |
| Process | No re-booking when the current booking still works | `UNNECESSARY_SCHEDULING_BLOCKED` | E01 |
| Process | Unknown tools and broken tool arguments are refused; a tool-call loop stops after 6 rounds | `UNKNOWN_TOOL`, `BAD_TOOL_JSON`, `MAX_TOOL_ROUNDS`, `TOOL_LIMIT` | `test_guardrail_edge_cases` |
| Process | Model outage: the rules brain answers in the same turn | `BRAIN_ERROR_FALLBACK` | `test_guardrail_edge_cases` |
| Output | A reply may not claim a booking the tools did not make, or name a dock, time or order they did not return | `UNSUPPORTED_CONFIRMATION`, `UNGROUNDED_DOCK`, `UNGROUNDED_TIME`, `FOREIGN_ORDER_REF` | `test_llm_tool_loop_and_output_guard` (a scripted model claims "D9 confirmed") |
| Output | A model reply that fails these checks is replaced by the safe template reply. Rules-brain replies are only logged. | `OUTPUT_GUARD_REPLACED`, `GUARD_WARNING` | `test_llm_tool_loop_and_output_guard` |
| Data | Every write goes through `commit_booking`; the database refuses overlaps | invariants | integrity proof, every eval and scenario |
| Privacy | Phone numbers and e-mails are masked in traces | - | `test_guardrail_edge_cases` |

## What broke while we built it, and what we changed

Every fix is tagged `FIX-n` in the code next to the change. These were real failures found by the tests,
the evals and the scenario run.

| Fix | What went wrong | What we changed |
|---|---|---|
| FIX-1 | The first take-over kept ETAs and gate records written after 10:00. | Records changed after the take-over time are rolled back. |
| FIX-2 | Proactive messages went to the duplicate thread THR009. | Threads that only hold a duplicate are closed at take-over. |
| FIX-3 | The output guard read "Nothing is booked" as a booking claim. | Claims are checked for negation ("not", "nothing", "नहीं"). |
| FIX-4 | A reply could quote another driver's order number. | Order numbers in replies must belong to this driver. |
| FIX-5 | The time guard rejected correct "reach the gate by" times. | Derived times within 20 minutes of a grounded time pass. |
| FIX-6 | "Anything after 12 is fine" was sent to a person as a money question. | Only "fined", "a fine", "the fine" count as money. |
| FIX-7 | "1:30 is when I must be out of the gate" was read as an arrival time. | Leave words after the time count too. |
| FIX-8 | The same displaced booking was announced every 5 minutes. | Tell the driver once. |
| FIX-9 | Freed capacity never reached drivers who had a no-slot ticket. | Event-driven retry, once per new option. |
| FIX-10 | The scheduler planned a dock for SHP1003, whose yard record was stale. | Disputed trucks wait for a person. |
| FIX-11 | SHP1005 waited 210 minutes in the yard while a dock was free earlier. | Yard trucks move up when a dock frees. |
| FIX-12 | A rule that left a truck without a dock scored best. | Penalty of 1,000 weighted minutes per truck without a dock. |
| FIX-13 | Two synthetic race trucks were counted in the seed comparison. | Left out of the comparison. |
| FIX-14 | "Options infeasible at confirmation" counted offer rows. | It counts real booking attempts now. |
| FIX-15 | Drivers were told no-slot reasons that did not matter to them. | Reasons are summarised in a fixed order. |
| FIX-16 | A driver's own pending request was reported as "taken by another truck". | The check excludes the driver's own booking. |
| FIX-17 | SQLite `datetime()` turned "+05:30" times into UTC, so text comparison was wrong (audit T0). | All time comparisons use `julianday()`. |
| FIX-18 | A yard driver whose dock time moved later got "Your dock is ready" twice. | The message now says the time changed. |

## Known gaps

- Behind an overrunning dock, a yard truck's time can change two or three times in ten minutes (SHP1005, 10:00 to
  10:10). The driver is told each time. Showing "next on D2" instead of a minute would be calmer.
- The language model has not been evaluated with a real key in this build.
- The ETA model is trained on synthetic history. It must be retrained on real arrivals.
- A truck's next trip is not linked to the trip it is still on (audit A2).
