# 2 · Decision register

Deliverable 2 of 6. One answer, one reason and the evidence for each of the 13 decisions in the brief.
Times are from the scenario run on Tue 04 Aug 2026 ([04_scenario_run.md](04_scenario_run.md)).
E-numbers are eval cases ([08b_eval_results.md](08b_eval_results.md)).

## Understand

### 1 · What must we collect before showing useful options?

**Answer.** Only what the backend does not hold. At most three things:
1. **Which trip**, if the driver has more than one active trip today.
2. **The arrival time at the gate**, as a clock time. "Late by one hour" or "repair takes 2 hours" gets one question.
3. **The driver's own limits**, only if they state them ("must leave by 1:30", "anything after 7").

Everything else is looked up: load weight, reefer, priority, unload minutes, current booking, dock rules, slot state.
After two failed clarifications the case goes to a person.

**Reason.** Asking for a fact the backend holds wastes the driver's time. A missing arrival time or limit gives wrong options.

**Evidence (three chats and the fields asked).**

| Chat | Driver said | We asked for | Then |
|---|---|---|---|
| E03 | "I am late by one hour." | the arrival time it means ("reach around ...?") | no search until the answer |
| E04 | "Tyre puncture near Bagru, 90 minutes." | "Is that the repair time or your total delay?" | no search until the answer |
| 10:04 DRV004 | "020 wala. Kota se nikalne me late hoga." (after "late by 45 minutes" at 09:31) | confirmation of "about 6:45 PM?" | options at 10:05, booked at 10:05:30 |

### 2 · How does a conversation link to the right driver, shipment and appointment?

**Answer.** The driver comes from the login (phone + one-time code, then a signed token). Never from the message text.
The shipment comes from that driver's active trips today. One trip: linked. Several: we ask, and the driver may
answer with the last three digits of the order. A thread belongs to one driver and one shipment. The appointment is
the shipment's current active appointment. Order numbers of other drivers are never accepted or repeated (E06, FIX-4).

**Reason.** One driver can hold two shipments (audit A1). A wrong link re-books the wrong truck.

**Evidence: message-to-rows trace for the unclear case (DRV004).**

| Step | Row |
|---|---|
| 09:31 "I will be late by 45 minutes." | `chat_messages` MSG016, thread THR010. DRV004 has SHP1004 (in the yard) and SHP1020 (from Kota). |
| 10:04 "020 wala..." | tool `select_trip(ORD-260804-020)` → SHP1020. `record_eta(delay 45 min)` → asks to confirm 6:45 PM. |
| 10:05 "haan, 6:45 tak pahunch jaunga" | `eta_updates` ETA-D7FEA394: DRIVER_DECLARED, 18:45, HIGH. APT1020 (D2 18:00) cancelled: "driver ETA 18:45 cannot make D2 18:00 (check-in closes 18:30)". Three options shown. |
| 10:05:30 "1" | `book_option(1)` → APT-5A7FC90A, D1 19:00-20:00, dock time 19:15, CONFIRMED, `driver_exceptions` EXC010 RESOLVED. |

### 3 · How do we set the revised ETA and show how sure it is?

**Answer.** The ETA rule:
- A clock time ("11 baje tak", "ETA 6:30") is the arrival time.
- A delay ("45 minutes late") is added to the current plan, then confirmed with the driver.
- A repair time is not an arrival time. We ask whether "90 minutes" is the repair or the total delay.
- Every ETA is stored in `eta_updates` with its source and confidence.

How sure: a small model gives the likely slip as p10, p50 and p80 minutes (by source, confidence and reason).
New options are planned on p80, so we do not offer what the truck will probably miss. Existing bookings are judged
on p50, so we do not cancel a booking on pessimism. The driver sees "dock time ~12:35, please reach the gate by 12:20".
The model beats the lookup table on held-out data (pinball loss 16.5 vs 18.4 minutes, p80 coverage 0.79 vs 0.63,
see `eta_model_check.json`). It is trained on synthetic history, which we state openly.

**Evidence: the rule on two messages.**
- 10:01 DRV013 "Matlab 11 baje tak pahunch jaunga, pakka." → 11:00 declared. The D2 11:00-12:00 booking still works,
  so nothing changes. Reply in Hindi: confirmed D2, dock about 11:35, reach the gate by 11:20.
- 10:04 DRV004 "45 minutes late" on an 18:00 plan → asks "about 6:45 PM?" → yes → the 18:00 slot (check-in until 18:30)
  is released and three later options are shown.

## Decide

### 4 · What makes a slot feasible for this shipment?

**Answer.** One written check in code (`search_candidates`, repeated inside `commit_booking`):
1. The slot is at the shipment's destination and OPEN (not BLOCKED).
2. The dock fits the load: cold loads only on D5, over 25,000 kg only on D6, weight within the dock's limit.
3. The truck can be at the dock in time: ETA p80 + 10 min gate-to-dock, start inside the slot window.
4. The whole unload fits in free dock time (5-minute ledger), after trucks still unloading and after dock events.
5. The driver's limits hold: start after "earliest", gate-out (end + 10 min) before "latest".
6. Facility rules: a start after 21:00 needs a manager. Time kept for a higher-priority truck needs a planner.

**Reason.** Many rules apply at once. A slot can be free and still wrong for this truck.

**Evidence: the check on three shipments (all in the 10:00 take-over).**
- SHP1014, 21,000 kg: D1 rejected ("D1 takes up to 20,000 kg"). First fit D4 12:25.
- SHP1016, heavy trailer 31,000 kg: only D6 offered (12:35, 14:00, 15:30).
- SHP1015, frozen load: D5 18:00 blocked by maintenance; D5 17:00-18:00 ends before the truck can dock;
  D1 has no refrigeration. No feasible slot, so it is escalated.

### 5 · What does "available" mean while another driver is deciding?

**Answer.** Available means two things at the moment of the check: the dock time is free in the ledger, and it is
not kept for a higher-priority truck. Showing an option does not reserve it. Another driver can take it. When a
driver picks it, we check again inside one write transaction. If it is gone, the driver is told and gets fresh options.

State it needs: `slot_offers` (what each driver was shown, with a 10-minute life), `dock_time_ledger`
(owner of each 5-minute dock bucket), `appointments` and `appointment_meta` (status, planned start and end).

**Reason.** Two readers can see one slot. The database must decide, not the conversation.

**Evidence.** 16:00 race: both drivers saw D1 18:05 as option 1 and answered "1" within a second. One got it.
The other heard "Sorry, Dock D1 at 18:05 was just taken by another truck. Nothing was booked for you." and new options.

## Commit

### 6 · When does an option become a hold, request, reservation or confirmed booking?

| State | Stored as | Who moves it | Holds capacity? | What the driver sees |
|---|---|---|---|---|
| OPTION | `slot_offers` row | the agent, when it shows options | No. Re-checked at booking. | "Nothing is booked until you choose." |
| REQUEST (a reservation waiting for a person) | appointment `PENDING_CONFIRMATION` + `hold_kind` | code creates it; a manager, planner or third-party warehouse approves or rejects | Yes, for 30 min. Approver nudged at 15 min. | "Requested, not confirmed yet." |
| CONFIRMED | appointment `CONFIRMED` | code, inside the rules, at our own facilities | Yes | "Confirmed: Dock D2 ... reach the gate by ..." |
| Released | `CANCELLED` with a reason | code (no-show, ETA too late, rule break) or a person | No | what happened and the next options |

There are no driver holds while a driver decides. In a wave of delays, holds let the first readers block the
slots for everyone else. The schema allows a 5-minute driver hold if SetuHaul wants it later.

**Reason.** Showing is not reserving. Reserving is not confirming. Only CONFIRMED is a promise.

### 7 · How do we order simultaneous requests when capacity runs short?

**Answer.** The written policy: CRITICAL, then HIGH, NORMAL, LOW. Inside a level, the truck ready first. Then the
earlier request. A truck waiting in the yard moves up one level every 90 minutes, so a low-priority truck cannot wait forever.

In chat, the booking itself is first come, first served at the database. To keep the policy, options are plan-aware:
dock time the plan keeps for a higher-priority truck that still needs a dock is not offered as bookable to a
lower-priority truck ("3 nearby slots are kept for higher-priority trucks"). It can only be requested, with approval.

**Reason.** Fairness and service levels conflict. A written rule makes each decision explainable to a driver.

**Evidence: competing trucks, 10:06-10:09.** Four trucks wanted the 11:00-13:00 hours. DRV007 (high, heavy) got D6.
DRV014 (critical) got D4 12:25. DRV006 (high) got D1 12:00. DRV012 (normal, must leave by 13:30) found nothing
inside his limit and was escalated. Priority-policy violations in the run: 0.

Trade-off we found: on the 10:00 snapshot this rule leaves SHP1012 without a dock, while CP-SAT places it by
moving a high-priority truck 25 minutes later. See decision 8 and [07_scheduling_tool.md](07_scheduling_tool.md).

### 8 · Optional: when does the facility schedule recalculate, what is fixed, what is the objective?

**Answer.**
- **Recalculates** every 5 minutes and on events: gate check-in, unload end, dock block, ETA change, cancellation.
- **Fixed:** trucks on the dock, other trucks' confirmed bookings, dock events. A yard truck may be moved
  earlier when a dock frees up, because earlier is never worse for a driver who is already here.
- **Movable:** trucks with no valid booking. Pending requests only with a planner's approval.
- **Objective in plain words:** least waiting, weighted by priority (critical 8, high 4, normal 2, low 1). Leaving a
  truck without a dock costs as much as 1,000 weighted minutes. Changing a time we already told a driver costs 30.

**Evidence: one replay.** At 10:10 the overrunning truck on D2 finished. The scheduler moved yard truck SHP1005
from 12:35 to 10:20. That freed 12:35 on D2, which fits DRV012's limit. He had a no-slot ticket, so he was told at
10:10 and booked at 10:11:30. His ticket closed itself. The 10:00 comparison of five rules is in section 7 of the run.

### 9 · How do we handle stale options, cancellations, duplicate messages and retries?

| Case | Rule | Replayed case |
|---|---|---|
| Stale option | Re-check at booking. Refuse with the reason and fresh options. | 10:18 D1 blocked; 10:20 DRV001 "Book option 1" → "That option changed... Nothing was booked for you" + new options; 10:21 books D4. |
| Cancellation | Cancelled shipment: the driver is told not to travel. Freed time goes first to drivers with a no-slot ticket. | 10:12 DRV008 "Is my 4 PM slot still active?" → cancelled by dispatch, do not travel. |
| Duplicate message | Same message id: replay the stored reply, process nothing. Same text, new id, within 3 min: "already received". | 10:01:20 (same id) and 10:01:50 (new id). |
| Retry of a booking | Idempotency key: five identical requests make one booking. | Integrity proof section 4. |

## Fail safely

### 10 · What happens when no feasible slot exists?

**Answer.** We never invent a slot. The driver hears why, in plain words, who will call and by when, and not to come
in for unloading until a person confirms. A ticket is opened with a complete hand-off: driver, shipment, ETA,
limits, every option checked and why it failed, recommended actions, routing chain and deadline. Routing:
warehouse coordinator, then shift manager, then the ops desk. Vacant roles and contacts without e-mail are skipped
(audit A11). If nobody acknowledges in time (15 min for HIGH), it moves up the chain. Meanwhile the service keeps
checking. If capacity frees up, the driver gets it first and the ticket closes when he books.

**Evidence.** 16:24 DRV015 (frozen load): "I can't find any reefer (cold) dock time ... D5 18:00 is blocked
(Refrigeration power maintenance) ... I have passed this to the warehouse coordinator (ticket ESC-...); they will
contact you by 4:39 PM. Please do not come in for unloading until they confirm." The hand-off record is listed at the
end of the run, with four recommended actions. No-slot tickets with a complete hand-off: 2 of 2.

### 11 · What do we say when the preferred slot is not granted?

**Answer.** What happened, that nothing was booked, why in one clause, then the next best options.

- "Sorry, Dock D1 at 18:05 was just taken by another truck. Nothing was booked for you. Here is what is open right now: ..."
- "That option changed: no free dock time left in D1 13:00-14:00 for this truck. Nothing was booked for you. Here is what is open right now: ..."

### 12 · Which decisions need human approval or takeover?

| Trigger | Who | How we detect it |
|---|---|---|
| Accident, injury, fire, danger on the road | Ops desk, then shift manager, at once | safety words in any language (E08) |
| Penalties, detention, compensation, who pays | Warehouse coordinator | money words (FIX-6 narrowed "fine") |
| Driver asks for a person | Warehouse coordinator | E22 |
| No feasible slot | Coordinator, then shift manager, then ops desk | decision 10 |
| Unload start after 21:00 | Shift manager approves | facility rule RULE005 |
| Taking time kept for a higher-priority truck | Planner approves | plan-aware options |
| Moving another truck's pending request | Planner approves | CP-SAT + move |
| Gate record looks stale or contradicts the plan | Gate supervisor | stale yard check (SHP1003) |
| Booking at a third-party warehouse | That warehouse confirms | facility policy |
| Two failed clarifications | Coordinator | E24 |
| Driver silent after two reminders with no valid booking | Coordinator | nudges |
| Text that tries to change the agent's rules | Nobody acts on it; it is logged | E07 |

## Prove

### 13 · How do we prove the system did not double-book capacity?

**Answer.** A test that tries hard to double-book and fails. Ten threads, then ten separate processes, then ten
drivers through the chat, all for one slot at the same instant: one booking each time. Five retries with one key:
one booking. A 75-minute unload that spills into the next window: the next truck is pushed back, not overlapped.
160 random concurrent books, cancels and dock blocks: 0 invariant violations, 0 overlapping dock-time pairs.
The same invariants are checked at the end of every scenario run and every eval case.

**Why it holds.** Every booking goes through one function. It opens a write transaction before it reads, re-checks
everything, and the database refuses what code might miss: the seed's unique indexes, our triggers, and the ledger
whose primary key makes two owners of one dock bucket impossible. Full proof: [05_integrity_proof.md](05_integrity_proof.md).

## The database guide's design questions

| Guide question | Our answer |
|---|---|
| What to clarify before calling a scheduling tool? | Decision 1. |
| Should a displayed option reserve capacity? | No. Decision 5 and 6. |
| Two drivers choose the same slot at nearly the same time? | Decision 5 and 13. |
| Balance priority, arrival, waiting and commitments? | Decision 7 and 8. |
| When should a pending warehouse confirmation expire? | After 30 minutes. The approver is nudged at 15. When it expires, the driver is told and gets fresh options. A request that never left the outbox (APT1013A) is flagged at once. |
| What if no feasible compatible slot exists? | Decision 10. |
| Which actions need deterministic validation even if an LLM suggested them? | All of them that change state: linking a trip, recording an ETA, offering, booking, releasing, escalating. The model only chooses which tool to call. Tools check identity, rules and capacity in code, and a reply that claims a booking or a dock the tools did not return is blocked. |
