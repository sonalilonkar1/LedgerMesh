# LM-044 Member 3 (Shirisha): 5-minute presentation guide

**Section:** failure and recovery, duplicate and out-of-order messages, both balance races, and invariants. Sonali hands over to me, and I hand over to Deven.

**What I show:** only screenshots, in the order below, with no live commands. All of them come from **local** test runs on 7 December 2026 (Docker Compose, `LEDGERMESH_ENV=local`), not hosted staging. Full details for each scenario are in [LM-044-demo-script.md](LM-044-demo-script.md#46-failure-duplicates-reordering-races-and-invariants--shirisha-about-5-minutes).

**Before the talk:**
- Open the ten screenshots below in one image viewer (for example, Preview with all of them selected), in this order. Then I only press → to move on.
- Zoom so the highlighted lines are readable from the back of the room.

| # | Screenshot | Scenario | Time |
|---|---|---|---|
| 1 | [member3-etcd-failover.png](evidence/member3-etcd-failover.png) | 1. Failure and recovery | 0:00–1:00 |
| 2 | [member3-saga-duplicate-fault.png](evidence/member3-saga-duplicate-fault.png) | 2. Duplicate message | 1:00–1:30 |
| 3 | [member3-saga-duplicate-effect.png](evidence/member3-saga-duplicate-effect.png) | 2. Duplicate: one deduction | 1:30–1:45 |
| 4 | [member3-saga-reorder-fault.png](evidence/member3-saga-reorder-fault.png) | 3. Out-of-order messages | 1:45–2:15 |
| 5 | [member3-saga-reorder-effect.png](evidence/member3-saga-reorder-effect.png) | 3. Reorder: one reservation each | 2:15–2:30 |
| 6 | [member3-2pc-race-settings.png](evidence/member3-2pc-race-settings.png) | 4. 2PC race | 2:30–3:05 |
| 7 | [member3-2pc-race-wallet.png](evidence/member3-2pc-race-wallet.png) | 4. 2PC race: wallet paid once | 3:05–3:15 |
| 8 | [member3-saga-race-settings.png](evidence/member3-saga-race-settings.png) | 5. Saga race | 3:15–3:55 |
| 9 | [member3-invariants-per-run.png](evidence/member3-invariants-per-run.png) | 6. Invariants per run | 3:55–4:30 |
| 10 | [member3-invariants-live.png](evidence/member3-invariants-live.png) | 6. Live invariant check | 4:30–4:50 |
| — | (handoff) | Deven | 4:50–5:00 |

**Backup screenshots** (only if asked):
- `member3-saga-duplicate-summary.png`, `member3-saga-reorder-summary.png`, `member3-2pc-race-summary.png` and `member3-saga-race-summary.png` are the raw end-of-run output for each run;
- `member3-saga-race-wallet.png` is the wallet after the Saga race;
- `etcd-failover.png` is the earlier rehearsal of scenario 1.

---

## 1. Failure and recovery: screen 1 (about 60 s)

**Open:** `member3-etcd-failover.png`.

**Point to, top to bottom:**
- `fencing token 22`;
- `ABORT_DECIDED`;
- `leader=0, new redemption -> 503`;
- `fencing token 24`;
- `ABORTED once; Wallet agrees`;
- `COMMITTED under token 24`;
- `old token 22 -> 409`;
- `smoke test passed`.

**Say:**
> "I'll start with what happens when the Coordinator fails. We run two Coordinators, and etcd decides which one is the leader. The leader also gets a fencing token. Here the leader has token 22.
>
> In the middle of a 2PC transaction, the test cuts that leader off from etcd. The transaction is stuck in `ABORT_DECIDED`: decided, but not delivered. The old leader immediately stops accepting work and returns 503.
>
> The other Coordinator takes over with a higher token, 24. It reads the saved decision and finishes the stuck transaction exactly once, and the Wallet agrees. New redemptions commit under token 24. If the old leader tries to write with token 22, the Wallet rejects it with 409.
>
> So a failover never loses a decision, and a stale leader can't change any data."

**Transition:** "Next, what happens when Kafka delivers the same message twice."

## 2. Duplicate messages: screens 2 and 3 (about 45 s)

**Open:** `member3-saga-duplicate-fault.png`.

**Point to:**
- `"topic": "wallet.commands"`;
- the `captured` event `217a1be9-…` at offset 503;
- `replayed_event_ids` with the same `217a1be9-…`, at copy offset 504;
- `"copies_consumed": 1`;
- at the top: `COMPLETED: 82` and `Invariant violations: 0`.

**Say:**
> "Kafka guarantees at-least-once delivery, so duplicates are normal. In this Saga run with five users, our test harness took a real 'deduct points' command from the `wallet.commands` topic and published an exact copy, with the same event ID. The Wallet worker consumed the copy, as you can see here."

**→ Screen 3** (`member3-saga-duplicate-effect.png`). **Point to:** the single row, `deduct | 100 | applied`, with the same event ID.

> "But that transaction has exactly one deduction of 100 points, not two, because the Wallet remembers which event IDs it has already processed. All 82 redemptions completed, with zero invariant violations."

**Transition:** "Duplicates are one problem; messages arriving out of order is another."

## 3. Out-of-order messages: screens 4 and 5 (about 45 s)

**Open:** `member3-saga-reorder-fault.png`.

**Point to:**
- `captured`: offset 203 `f2e364d9-…`, then offset 204 `883a890e-…`;
- `replayed_event_ids`: `883a890e-…` first, then `f2e364d9-…`;
- `"copies_consumed": 2`.

**Say:**
> "Here we took two 'reserve inventory' commands from `catalog.commands`, from two different redemptions of the same reward, and delivered them again in reverse order: the newer one first. To be precise, we don't delay the original messages. We replay copies of already-delivered messages, in the wrong order. The Catalog worker consumed both."

**→ Screen 5** (`member3-saga-reorder-effect.png`). **Point to:** two rows, one per transaction, each `quantity 1, reserved`.

> "Each redemption still has exactly one reservation. All 82 completed, again with zero invariant violations."

**Transition:** "Now, what happens when many users fight over the same money."

## 4. 2PC balance race: screens 6 and 7 (about 45 s)

**Open:** `member3-2pc-race-settings.png`.

**Point to:**
- the setup: `mode: two_phase_commit`, `users: 20`, `user_id: user-carol`, `available_points: 150`, `max_successful_redemptions: 1`;
- the results: `final_outcomes: {'ABORTED': 739, 'COMMITTED': 1}`, `unresolved: {}`, `invariant_violations: 0`.

**Say:**
> "Twenty users all try at the same moment to spend from one wallet that has 150 points, enough for exactly one 100-point coffee. With 2PC, the Wallet's prepare step locks the balance and deducts inside a prepared transaction, so only one redemption can hold the points. Out of 740 attempts, exactly one committed and 739 aborted. Those aborts are the correct business answer: there weren't enough points. Nothing was left unresolved."

**→ Screen 7** (`member3-2pc-race-wallet.png`). **Point to:** `50`, and `deduct | applied | 1 | 100`.

> "The wallet went from 150 to 50: one deduction, and never negative."

**Transition:** "Same race, now with Saga."

## 5. Saga balance race: screen 8 (about 40 s)

**Open:** `member3-saga-race-settings.png`.

**Point to:**
- `mode: saga`, `users: 20`, `balance-race`;
- `final_outcomes: {'COMPLETED': 1, 'FAILED': 3160}`;
- `unresolved: {}`;
- `invariant_violations: 0`.

**Say:**
> "With Saga, every request is accepted immediately and processed through Kafka, so the same 20 users sent over 3,000 redemptions in 15 seconds. The Wallet worker deducts under a row lock, so again exactly one succeeded. Every other one was rejected for insufficient points and ended `FAILED`. Nothing had been taken from them, so no compensation was needed. Every redemption settled, the wallet again ends at 50, and there are zero violations.
>
> To be transparent: our first attempt didn't give the workers enough time to clear the backlog before the check, so the harness marked it invalid. We don't use that run. We reran it with a longer settle window, and that's this run."

**Transition:** "So how do we know all of this is really correct?"

## 6. Invariants: screens 9 and 10 (about 55 s)

**Open:** `member3-invariants-per-run.png`.

**Point to:** each of the four lines, with its fault or scenario, `unresolved: {}`, `invariant violations: 0` and `valid: True`.

**Say:**
> "After every run, an invariant checker looks across all four databases at once. It checks:
> - no negative balance and inventory within bounds;
> - no duplicate charges or reservations;
> - never two different final outcomes for one transaction;
> - every success has exactly one deduction and one reservation, and failures leave nothing behind;
> - no leaked 2PC prepared transactions, and nothing left unfinished.
>
> These are my four runs: duplicate, reorder, the 2PC race and the Saga race. All four have zero violations."

**→ Screen 10** (`member3-invariants-live.png`). **Point to:** `ledgermesh_invariant_check_up 1.0`, and every invariant at `0.0`.

> "The same checker also runs continuously and feeds Prometheus and Grafana. Here it's up, with every invariant at zero."

## Handoff to Deven (about 10 s)

> "So under failover, duplicates, reordering and heavy contention, both protocols stayed consistent, and we verify that rather than assume it. Deven will now connect this to the architecture, observability, security and the 2PC-versus-Saga trade-offs."

---

## If I'm asked

- **"Is this staging?"** No. These are local runs. We don't inject faults into the shared staging environment. The public demo earlier was on staging.
- **"Why so many aborts or failures?"** They're intentional. The race allows exactly one success, so every other redemption must be refused. Correctness is judged by the invariants and final states, not by the success rate.
- **"Does reorder delay the original message?"** No. It replays copies of two already-delivered messages in reverse order, after the originals.
- **"Why is the duplicate safe?"** Each worker records processed event IDs in its inbox in the same database transaction as the effect, and the database allows one operation of each kind per transaction.
- **"Why didn't the 2PC losers hang?"** A prepare that can't get the wallet lock in time votes NO, and the Coordinator aborts it (LM-057), so nothing waits forever.
