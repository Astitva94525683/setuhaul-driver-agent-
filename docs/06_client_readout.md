# 6 · Client readout

For: Head of Operations and the Jaipur warehouse planner, SetuHaul Logistics.
Deliverable 6 of 6. Plain language. One page.

## What we built

A chat service for drivers who are running late. It works in English, Hindi and Hinglish. It reads the message,
checks your systems, and either keeps the booking, offers new dock times, books the one the driver picks, or hands
the case to your team with everything they need. It can never promise the same dock time to two trucks.

## How it decides (the policy)

1. **Only a confirmed booking is a promise.** Showing options reserves nothing. When a driver picks one, it is
   checked again at that moment. If someone else took it, the driver is told and gets fresh options.
2. **Code decides capacity, not the chatbot.** Dock fit (cold loads on D5, over 25 tonnes on D6, weight limits),
   check-in times, breakdowns and unloads that run over are all checked by rules you can read.
3. **Priority order:** critical, high, normal, low. Then the truck that is ready first. A truck waiting in the yard
   moves up one level every 90 minutes, so nobody waits forever.
4. **Your people decide:** safety, money (detention, penalties), cases with no feasible slot, unloading after
   21:00, using time kept for a higher-priority load, and any record that looks wrong.
5. **Drivers hear the truth.** If there is no slot, they hear why, who will call and by when, and not to come in yet.

## What it did on the 4 August data (switched on at 10:00)

- Found and fixed bookings that could not work: two trucks too heavy for their dock, two trucks that could no
  longer reach their slot in time. Each driver got a message and new options.
- Gave docks to the trucks already waiting in the yard, and moved them earlier when a dock freed up.
- Flagged a gate record that looked stale (SHP1003) and a booking request (APT1013A) whose e-mail never left the outbox.
- Escalated the frozen load SHP1015 at 10:00, six hours before the driver asked, because the reefer dock goes into
  maintenance at 18:00 and the truck cannot make the 17:00 window.
- In the scripted day: 11 conversations, 10 resolved, average 2.8 minutes from first message to a usable answer,
  0 double bookings, 0 priority-rule breaks.
- In the stress test, 10 drivers asked for one slot at the same instant, tested three ways (threads, separate
  processes, full chat). Always exactly one booking. 160 random bookings, cancels and dock blocks at once: no overlap.

## Limits you should know

- **ETAs are what drivers say.** There is no GPS. We plan new options on a cautious estimate, but a driver can
  still be wrong.
- **The ETA model learned from made-up history**, because the snapshot has one day. It must be retrained on your
  real arrivals before go-live.
- **Behind a dock that is running over, yard times can change two or three times in ten minutes** (SHP1005 at
  10:00-10:10). Every change is sent to the driver, but it is noisy. A better next step is to show "next on D2"
  instead of an exact minute until the dock is free.
- **The live rule can leave a normal-priority truck with a hard deadline without a dock** while higher-priority
  trucks take the hours it needs (SHP1012). The solver found a plan that fits it by making one high-priority truck
  wait 25 minutes more. That is a business choice, so we show it to the planner instead of doing it automatically.
- **A truck's next trip is not linked to its current one.** If a truck is still unloading here, a later trip with
  the same truck may show an ETA that is impossible (audit A2).
- **The language model was tested with a scripted stand-in.** All 25 behaviour tests pass with the rules engine.
  Before go-live, run the same tests with the model you choose.

## Open risks and what we suggest

| Risk | Suggestion |
|---|---|
| Stale or missing gate events make the plan wrong | Gate check-in and dock-out events sent in real time. Until then, the stale-record alert stays on. |
| The night shift coordinator post is vacant and one e-mail address fails | Fill the post or name a cover. Tickets go to the ops desk queue meanwhile. |
| Third-party warehouses confirm slowly | Requests expire after 30 minutes and the approver is reminded at 15. Agree a response time with each warehouse. |
| A wave of delays floods the coordinator | Spike mode is built in (six exceptions in 30 minutes at one site). Agree who joins the desk when it fires. |
| After-21:00 unloads need labour we cannot see | Share the night labour roster, so these can be offered with confidence. |

## Decisions we need from you

1. Is the priority order right for your customers, including the 90-minute ageing rule?
2. May the system confirm bookings on its own at Jaipur and Gurugram inside the rules? (Today: yes.)
3. Who approves after-21:00 starts and moves of another truck's pending request?
4. How long may a ticket wait before it goes to the shift manager? (Today: 15 minutes for high severity.)
