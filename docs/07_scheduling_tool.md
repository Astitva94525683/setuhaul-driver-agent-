# 7 · Optional: facility scheduling tool

The numbers are generated: [07b_scheduling_results.md](07b_scheduling_results.md)
(`python setuhaul_agent.py replan`). This page says what they mean.

## What the tool is

The agent handles one driver. The scheduler looks at one facility and all its trucks together. It reads only
structured data, never chat text. It returns a proposed sequence. The agent calls it as a tool; it never lets the
model invent a schedule.

| Business | Scheduling model |
|---|---|
| Truck or shipment | job |
| Dock | machine (D5 only for cold loads, D6 for over 25 t, weight limits) |
| Latest ETA (p80) + 10 min to the dock | release time |
| Gate-in | the truck is available now |
| Unload minutes | processing time |
| Slot window | the start must fall inside it |
| Truck already unloading, other trucks' confirmed bookings, dock events | fixed, cannot move |
| Priority | weight on waiting: critical 8, high 4, normal 2, low 1 |

## The objective in plain words

Less waiting, weighted by priority. A truck left without a dock counts as 1,000 weighted minutes of waiting.
Changing a time we already told a driver counts as 30. Lower is better.

## Five rules on the same 10:00 snapshot

Eight Jaipur trucks needed a decision at 10:00: two waiting in the yard whose booking broke, and six on the road
with no valid booking. Same jobs, same constraints.

| Rule | Objective | Weighted wait | Trucks left without a dock |
|---|---|---|---|
| First come, first served | 5,013 | 1,013 | 1 (SHP1015, no reefer time exists) |
| Earliest ready | 5,013 | 1,013 | 1 |
| Priority (our live rule) | 6,885 | 885 | 2 (SHP1015 and SHP1012) |
| CP-SAT (optimal for the objective) | 5,013 | 1,013 | 1 |
| CP-SAT, may move one unconfirmed request (needs a planner) | 4,891 | 831 | 1 |

## What we learned

1. **Priority protects high-priority loads best** (lowest weighted wait, 885) but it **strands SHP1012**, a normal
   truck that must leave by 13:30. The high-priority trucks take the hours it needs.
2. **CP-SAT places SHP1012** at D1 11:40 by starting SHP1006 (high) 25 minutes later. On this snapshot, plain first
   come, first served happens to find the same plan.
3. **Moving one unconfirmed request** (with a planner's approval) gives the best plan of all.
4. SHP1015 has no feasible slot under any rule. No algorithm fixes a reefer dock in maintenance. That is a person's call.

## Our choice and why

- **Live chat uses the priority rule.** Every answer can be explained to a driver in one sentence, and it never
  breaks the written policy.
- **CP-SAT runs as advice for the planner** at take-over and on demand from the ops console (`/api/ops/replan`).
  When it beats the live rule, the planner sees which truck it would delay and by how much, and decides.
- **Event-driven repair narrows the gap in practice.** In the scenario run SHP1012 was first escalated (10:09). At
  10:10 an unload ended, a yard truck moved up, and the freed 12:35 slot fit his limit. He was told at once and booked.

## Re-sequencing after a gate check-in or an ETA change

The brief asks to show a new sequence after an ETA update or a gate check-in. In the scenario run:

| Time | Event | What the scheduler did |
|---|---|---|
| 10:10 | SHP1002 finished on D2 (an overrun) | SHP1005 moved from 12:35 to 10:20 on D2. The freed time went to DRV012. |
| 11:20 | SHP1006 checked in at the gate | SHP1006 moved from 12:00 to 11:30 on D1. SHP1012 moved from D2 12:35 to D1 12:15. |
| 13:00 | SHP1017 checked in | SHP1017 moved from 13:25 to 13:10 on D3. |
| 10:05 | DRV004 confirmed arrival 18:45 (ETA update) | His 18:00 slot was released and three later options were offered. |

Each move was sent to the driver as a message ("Good news: a dock freed up...").

## Limits

- The model is solved per facility for the rest of the day. It does not plan across facilities.
- Unload times are the planned minutes. Real unloads vary.
- CP-SAT has a time limit, so very large days may get a good plan rather than the proven best one.
