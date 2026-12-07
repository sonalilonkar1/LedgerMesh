# LM-044 Final Demonstration Script

**Primary deployment:** https://34-83-5-88.sslip.io
**Duration:** 10–15 minutes
**Primary interface:** public guest demo (`Try Demo` / `Start the demo`)
**Backup:** local rehearsal stack and saved evidence archive

## Speaking order

| Speaker | Responsibility |
|---|---|
| Shailen | Business problem, public landing page, and guest Saga flow |
| Sonali | Guest 2PC flow and 2PC/Saga comparison |
| Shirisha | Failure/recovery, duplicate/reorder/race evidence, and invariants |
| Deven | Architecture, observability, security, trade-offs, and closing |

## 1. Opening — Shailen

Open the public URL. Explain that LedgerMesh coordinates one reward redemption across independent Coordinator, Wallet, Catalog, and Audit Ledger services, each with its own database. The system supports both Two-Phase Commit and Saga coordination.

## 2. Public Saga demo — Shailen → Sonali

Click **Try Demo** or **Start the demo**. Do not use `user-alice` or `reward-coffee` in hosted staging; those are local seed identifiers and return 404 in staging.

Use the guest wallet to submit a redemption using **Saga** and show it reaching `COMPLETED`.

Explain that Saga commits local steps independently, uses Kafka-driven asynchronous progress, and compensates earlier steps when a later step fails.

## 3. Public 2PC demo — Sonali

From the guest demo, submit a redemption using **Two-Phase Commit** and show it reaching `COMMITTED`.

Explain:

```text
REQUESTED → PREPARING → COMMIT_DECIDED → COMMITTED
```

2PC makes one all-participant commit/abort decision, but prepared participants may hold locks while waiting.

## 4–6. Failure, duplicates, reordering, races and invariants — Shirisha (about 5 minutes)

All of Shirisha's evidence comes from **local** test runs on the Docker Compose stack (`LEDGERMESH_ENV=local`), not from hosted staging. Fault injection is never run against staging. During the presentation, only screenshots are shown, so no commands are run live.

Order: 1. failure and recovery → 2. duplicate messages → 3. out-of-order messages → 4. 2PC balance race → 5. Saga balance race → 6. invariants. Shirisha's own step-by-step walkthrough is in [LM-044-member3-presentation-guide.md](LM-044-member3-presentation-guide.md).

### Scenario 1 — Coordinator failure and recovery (etcd leadership and fencing)

![Coordinator failover with etcd](evidence/member3-etcd-failover.png)

**Evidence:** `evidence/member3-etcd-failover.png`, from a fresh local run of `make etcd-minority-smoke` (LM-040) on 7 December 2026. The earlier rehearsal capture, `evidence/etcd-failover.png` (tokens 44 → 46), shows the same result.

- **Purpose:** prove that when the active Coordinator is cut off, exactly one Coordinator stays in charge, an unfinished 2PC transaction is still finished correctly, and the old leader can no longer change data.
- **Failure simulated:**
  - two Coordinators compete for leadership through a three-node etcd cluster;
  - the test first cuts the Wallet off the network, so a 2PC `ABORT` decision is recorded but not delivered;
  - then it cuts the active Coordinator off from etcd (a minority partition).
- **How it works in our code:**
  - **Fencing token:** a Coordinator is leader only while it holds an etcd lease. Its fencing token is the etcd revision of its leadership key.
  - **Losing the lease:** a Coordinator that loses its lease stops accepting work (HTTP 503).
  - **Recovery:** the new leader's recovery loop reads the durable 2PC decision from the Coordinator database and delivers it.
  - **Rejecting the old token:** Wallet and Catalog record the highest token they have seen and reject anything older with `409 stale-fencing-token`.
- **What to point to in the screenshot:**

  | Line | Meaning |
  |---|---|
  | `leader is coordinator-follower with fencing token 22` | the first leader and its token |
  | `in-flight redemption 34f1e128-… is ABORT_DECIDED` | an unfinished 2PC transaction: decided, not yet delivered |
  | `isolated Coordinator …: leader=0, new redemption -> 503` | the old leader gave up leadership and refuses new work |
  | `coordinator is leader with fencing token 24` | the other Coordinator took over with a higher token |
  | `in-flight redemption ABORTED once; Wallet agrees` | the new leader finished the unfinished transaction, once |
  | `fresh redemption e5fa8945-… COMMITTED under token 24` | new work succeeds after the failover |
  | `old token 22 -> 409 stale-fencing-token` | the Wallet rejects the old leader's token |
  | `LM-040 minority-partition smoke test passed` | every assertion held |

- **Expected vs actual:** expected one leader at a time, the in-flight transaction finished exactly once, new work committed, and the old token rejected. Actual: all of these, and the test passed.
- **Command (not run during the talk):** `LEDGERMESH_ENV=local make etcd-minority-smoke`.
  - **Local only:** it recreates the local Coordinator, Wallet and Catalog containers, reseeds the local test data, and briefly disconnects containers from the local Docker network.
  - It refuses to run unless `LEDGERMESH_ENV` is `local` or `test`.
- **Say:** "Here we cut the active Coordinator off from etcd in the middle of a 2PC transaction. The old leader immediately stops accepting work and returns 503. The other Coordinator takes over with a higher fencing token, 24 instead of 22. It reads the decision that was already saved and finishes the stuck transaction exactly once, and new redemptions commit. If the old leader tries to act with token 22, the Wallet rejects it with 409, so a stale leader can never change balances."
- **Conclusion:** leadership moves safely, unfinished 2PC work is recovered from durable state, and fencing stops a stale leader from writing.

### Scenario 2 — Duplicate Saga messages

![Duplicate run summary](evidence/member3-saga-duplicate-summary.png)

![The duplicated Kafka message](evidence/member3-saga-duplicate-fault.png)

![Only one wallet deduction](evidence/member3-saga-duplicate-effect.png)

**Evidence:** local run `20261207T210313Z-saga-u5-f0445b` (7 December 2026), saved in `artifacts/load/20261207T210313Z-saga-u5-f0445b/`. The earlier rehearsal run `20261207T170747Z-saga-u5-426987` tested the same thing; its files are in the rehearsal archive.

- **Purpose:** prove that a Kafka message delivered twice does not apply its business effect twice.
- **Condition simulated:**
  - the test sends 5 concurrent users of Saga redemptions for 40 seconds, each waiting 2–3 seconds between redemptions, so the wallet never runs out;
  - 10 seconds in, it re-publishes one message already on `wallet.commands` (a "deduct points" command) as an exact copy;
  - the copy has the same bytes, event ID, transaction ID and key, which is what a producer retry or a replay would deliver.
- **How it works in our code:**
  - **Watching the topic:** the harness (`tests/load/events.py`) watches the topic with a temporary consumer outside any consumer group, so it never disturbs the workers.
  - **Publishing the copy:** it publishes the copy, then waits until the Wallet's consumer group has committed past it, which proves the worker read it.
  - **Ignoring it:** the Wallet's inbox records each processed `event_id`, so the copy is recognised as a duplicate and skipped. A database unique constraint on (transaction, operation) is a second guard.
- **What to point to:**

  | Screenshot | Point to | Meaning |
  |---|---|---|
  | `member3-saga-duplicate-summary.png` | `Final outcomes: {'COMPLETED': 82}`, `Unresolved after 30s: {}`, `Invariant violations: 0` and the run ID | every redemption finished and nothing is inconsistent |
  | `member3-saga-duplicate-fault.png` | `"topic": "wallet.commands"`; `captured` event `217a1be9-…` at offset 503; `replayed_event_ids` with the same `217a1be9-…`; copy at offset 504; `"consumer_group": "wallet-saga"`, `"copies_consumed": 1` | the same message was delivered a second time, and the Wallet worker consumed it |
  | `member3-saga-duplicate-effect.png` | one row: `deduct, 100, applied`, event `217a1be9-…` | the transaction `83350545-…` was charged once, not twice |

- **Expected vs actual:**
  - Expected: the copy is consumed, there is still one deduction, every transaction finishes, and there are no invariant violations.
  - Actual: `copies_consumed: 1`, one deduction row, 82 of 82 `COMPLETED`, and 0 invariant violations. The run was valid.
- **Commands (not run during the talk; local only):**
  - The test, which **resets the local databases** to the seed data:
    `LEDGERMESH_ENV=local uv run python -m tests.load.run --mode saga --users 5 --run-time 40s --think-time 2-3 --fault duplicate:wallet.commands@10s+15s`
  - Read-only checks: `grep '"inject"' artifacts/load/<run>/faults.jsonl | python3 -m json.tool` and a `select` on the local `wallet_operations` table.
  - It needs the three Saga workers running (`make run-coordinator-saga`, `run-wallet-saga`, `run-catalog-saga`).
- **Say:** "Kafka gives at-least-once delivery, so the same message can arrive twice. Here we took a real 'deduct points' command from the `wallet.commands` topic and published an exact copy, with the same event ID. The Wallet worker consumed the copy, but the transaction has only one deduction of 100 points, because the Wallet remembers which event IDs it has already processed. All 82 redemptions completed, and the invariant check found zero violations."
- **Conclusion:** duplicate delivery is harmless: each command takes effect exactly once.

### Scenario 3 — Out-of-order Saga messages

![Reorder run summary](evidence/member3-saga-reorder-summary.png)

![The two messages replayed newest first](evidence/member3-saga-reorder-fault.png)

![One reservation per redemption](evidence/member3-saga-reorder-effect.png)

**Evidence:** local run `20261207T210628Z-saga-u5-916abe` (7 December 2026), saved in `artifacts/load/20261207T210628Z-saga-u5-916abe/`. The earlier rehearsal run `20261207T171547Z-saga-u5-ae65ce` tested the same thing; its files are in the rehearsal archive.

- **Purpose:** prove that messages arriving in the wrong order do not corrupt inventory or apply a step twice.
- **Condition simulated:**
  - the test sends 5 concurrent users of Saga redemptions for 40 seconds, each waiting 2–3 seconds between redemptions;
  - 10 seconds in, it takes the first two messages on `catalog.commands` with the same key and publishes copies of them, **newest first**. Both are "reserve inventory" commands for the same reward, `reward-coffee`, from two different redemptions;
  - **Be precise:** the harness does *not* delay or hold back the original delivery. The originals were already delivered in order; the copies arrive afterwards, in reverse order. That is what a replay or a rebalance can deliver.
- **How it works in our code:**
  - **Watching the topic:** the harness (`tests/load/events.py`) watches the topic with a temporary consumer outside any consumer group.
  - **Publishing the pair:** it publishes the pair in reverse, then waits until the Catalog consumer group has committed past both copies.
  - **Ignoring them:** the Catalog's inbox recognises both event IDs as already processed and skips them. A unique constraint allows only one reservation per transaction.
- **What to point to:**

  | Screenshot | Point to | Meaning |
  |---|---|---|
  | `member3-saga-reorder-summary.png` | `Final outcomes: {'COMPLETED': 82}`, `Unresolved after 30s: {}`, `Invariant violations: 0` and the run ID | every redemption finished and nothing is inconsistent |
  | `member3-saga-reorder-fault.png` | `captured`: offset 203 `f2e364d9-…`, then offset 204 `883a890e-…`; `replayed_event_ids`: `883a890e-…` first, then `f2e364d9-…`; copies at offsets 205 and 206; `"consumer_group": "catalog-saga"`, `"copies_consumed": 2` | the two messages were delivered again in the reverse order, and the Catalog worker consumed both |
  | `member3-saga-reorder-effect.png` | two rows, one per transaction, each `quantity 1, reserved`, with the original event IDs | each redemption reserved one unit, once |

- **Expected vs actual:**
  - Expected: the reversed copies are consumed, there is still one reservation per redemption, every transaction finishes, and there are no invariant violations.
  - Actual: `copies_consumed: 2`, one reservation each, 82 of 82 `COMPLETED`, and 0 invariant violations. The run was valid.
- **Commands (not run during the talk; local only):**
  - The test, which **resets the local databases**:
    `LEDGERMESH_ENV=local uv run python -m tests.load.run --mode saga --users 5 --run-time 40s --think-time 2-3 --fault reorder:catalog.commands@10s+15s`
  - Read-only checks: `grep '"inject"' artifacts/load/<run>/faults.jsonl | python3 -m json.tool` and a `select` on the local `reservations` table.
- **Say:** "Next, out-of-order delivery. We took two 'reserve inventory' commands for the same reward from two different redemptions, which originally arrived at offsets 203 and 204, and delivered them again in reverse order: the newer one first. To be precise, we don't delay the original messages; we replay copies after them, in the wrong order. The Catalog worker consumed both copies, but each redemption still has exactly one reservation, because the Catalog has already recorded those event IDs. All 82 redemptions completed with zero invariant violations."
- **Conclusion:** reordered messages are recognised and cannot double-reserve inventory.

### Scenario 4 — 2PC balance race (20 concurrent users)

![2PC race run summary](evidence/member3-2pc-race-summary.png)

![2PC race settings and results](evidence/member3-2pc-race-settings.png)

![Shared wallet after the 2PC race](evidence/member3-2pc-race-wallet.png)

**Evidence:** local run `20261207T210908Z-two_phase_commit-u20-e95e31` (7 December 2026), saved in `artifacts/load/20261207T210908Z-two_phase_commit-u20-e95e31/`. The earlier rehearsal run `20261207T172357Z-two_phase_commit-u20-9f7eeb` tested the same thing; its files are in the rehearsal archive. The excluded attempt `20261207T172116Z-2pc-balance-race` is not used.

- **Purpose:** prove that when many 2PC redemptions compete for one balance at the same moment, the balance is never overspent and every transaction reaches a final state.
- **Condition simulated:** the `balance-race` scenario.
  - 20 concurrent virtual users, with almost no wait between requests, spend from **one** shared wallet for 15 seconds;
  - the wallet is `user-carol` with **150 points**, and the reward costs **100**, so only **one** redemption can ever succeed.
- **How it works in our code:**
  - **Prepare:** in 2PC the Wallet's *prepare* step deducts the points inside a PostgreSQL prepared transaction (`PREPARE TRANSACTION`), holding that wallet's row lock until the Coordinator decides.
  - **Losers vote NO:** a competing prepare either waits for the lock and then finds too few points, or times out waiting. Either way it votes NO, and the Coordinator aborts that redemption.
  - **Settling:** after the load, the harness polls every transaction until it is final, then runs the invariant checker over all four databases.
- **What to point to:**

  | Screenshot | Point to | Meaning |
  |---|---|---|
  | `member3-2pc-race-settings.png` | `mode: two_phase_commit`, `users: 20`, `scenario: balance-race`, `user_id: user-carol`, `available_points: 150`, `max_successful_redemptions: 1` | the setup: 20 users and one balance that pays for one coffee |
  | `member3-2pc-race-summary.png` / `-settings.png` | `accepted: 740`, `final_outcomes: {'ABORTED': 739, 'COMMITTED': 1}`, `unresolved: {}`, `Invariant violations: 0`, `valid: True` | exactly one commit, every other one aborted, and every transaction settled |
  | `member3-2pc-race-wallet.png` | `user-carol` has `50` points; one `deduct, applied, 1, 100` | the wallet paid once: 150 − 100 = 50, never negative |

- **Expected vs actual:**
  - Expected: at most one commit, every other redemption aborted, nothing left unresolved, no overspend, and no invariant violations.
  - Actual: 1 `COMMITTED`, 739 `ABORTED`, 0 unresolved, balance 50, and 0 invariant violations. The run was valid.
  - The 739 aborts are **expected business rejections** (not enough points), not system failures.
- **Commands (not run during the talk; local only):**
  - The race, which **resets the local databases**:
    `LEDGERMESH_ENV=local uv run python -m tests.load.run --mode two_phase_commit --scenario balance-race --run-time 15s`
  - Read-only checks: reading `artifacts/load/<run>/run.json`, and a `select` on the local `wallets` and `wallet_operations` tables.
- **Say:** "Now a race. Twenty users all try at the same time to spend from one wallet that has 150 points, enough for exactly one 100-point coffee. With 2PC, the Wallet's prepare step locks the balance and deducts inside a prepared transaction, so only one redemption can hold those points. Out of 740 attempts, exactly one committed and 739 aborted. Those aborts are the correct answer: there weren't enough points. Nothing was left unresolved, the wallet ends at 50, and the invariant check found zero violations."
- **Conclusion:** under heavy contention 2PC never overspends; the losers abort cleanly.

### Scenario 5 — Saga balance race (20 concurrent users)

![Saga race run summary](evidence/member3-saga-race-summary.png)

![Saga race settings and results](evidence/member3-saga-race-settings.png)

![Shared wallet after the Saga race](evidence/member3-saga-race-wallet.png)

**Evidence:** local run `20261207T211349Z-saga-u20-0af597` (7 December 2026), saved in `artifacts/load/20261207T211349Z-saga-u20-0af597/`. The earlier rehearsal run `20261207T172904Z-saga-u20-8c8ba6` tested the same thing; its files are in the rehearsal archive.

**Not used:** a first attempt today, `20261207T211135Z-saga-u20-6cba63`, was marked `RUN INVALID`.
- With the default 30-second settle window, about 1,800 of its 3,400 Saga redemptions were still in progress when the check ran (INV-07, "no redemption left non-terminal").
- They all finished shortly afterwards: 1 `COMPLETED`, the rest `FAILED`, and the balance stayed at 50.
- The valid run above uses a longer settle window (`--settle-timeout 3m`).

- **Purpose:** prove that the asynchronous Saga also never overspends one balance under heavy contention, and that every redemption still reaches a final state.
- **Condition simulated:** the same `balance-race` scenario as scenario 4.
  - 20 concurrent virtual users, with almost no wait, spend from the shared wallet `user-carol` (**150 points**) for 15 seconds;
  - the reward costs **100**, so only **one** redemption can succeed.
- **How it works in our code:**
  - **Workers:** redemptions are accepted immediately (HTTP 202) and driven through Kafka by the Saga workers.
  - **Deduction:** the Wallet worker deducts the points in a local database transaction that locks the wallet row.
  - **Rejection:** when the balance is too low, it replies `deduction_rejected` (`insufficient_points`), and the Coordinator ends that redemption `FAILED`. Nothing was taken, so nothing needs compensating.
  - **Settling:** the harness waits until every transaction is final, then runs the invariant checker.
- **What to point to:**

  | Screenshot | Point to | Meaning |
  |---|---|---|
  | `member3-saga-race-settings.png` | `mode: saga`, `users: 20`, `scenario: balance-race`, `user_id: user-carol`, `available_points: 150`, `max_successful_redemptions: 1` | the setup |
  | `member3-saga-race-summary.png` / `-settings.png` | `accepted: 3150, recovered_existing: 11, never_created: 3`; `final_outcomes: {'COMPLETED': 1, 'FAILED': 3160}`; `unresolved: {}`; `Invariant violations: 0`; `valid: True` | exactly one success; every other redemption failed for insufficient points; every one settled |
  | `member3-saga-race-wallet.png` | `user-carol | 50 | deduct | applied | 1 | 100` | the wallet paid exactly once and ends at 50 |

- **Expected vs actual:**
  - Expected: at most one `COMPLETED`, the rest rejected, nothing left in progress, no overspend, and no invariant violations.
  - Actual: 1 `COMPLETED`, 3,160 `FAILED`, **0 `COMPENSATED`** (none was needed), 0 unresolved, balance 50, and 0 invariant violations. The run was valid.
  - `recovered_existing: 11` are requests whose HTTP reply was lost under load but which the harness found in the Coordinator database. `never_created: 3` never reached the system, so they had no effect.
- **Commands (not run during the talk; local only):**
  - The race, which **resets the local databases**:
    `LEDGERMESH_ENV=local uv run python -m tests.load.run --mode saga --scenario balance-race --run-time 15s --settle-timeout 3m`
  - It needs the three Saga workers running.
  - Read-only checks: reading `run.json`, and a `select` on the local `wallets` and `wallet_operations` tables.
- **Say:** "Same race, now with Saga. The Saga accepts every request straight away and processes them through Kafka, so here 20 users sent over 3,000 redemptions in 15 seconds. The Wallet worker deducts under a row lock, so only one redemption got the points; every other one was rejected for insufficient points and ended `FAILED`. Nothing had been taken from them, so there was nothing to compensate. Every redemption reached a final state, the wallet ends at 50, and there are zero invariant violations. One honest note: our first attempt didn't give the workers enough time to work through the backlog before the check, so the harness marked it invalid. We reran it with a longer settle window, and that's the run you see."
- **Conclusion:** Saga absorbs the burst asynchronously and still never overspends; every loser fails cleanly.

### Scenario 6 — Invariant verification

![Live invariant check](evidence/member3-invariants-live.png)

![Invariant result of each fault run](evidence/member3-invariants-per-run.png)

**Evidence:** two kinds, kept apart on purpose.

- **Saved per-run results:** `member3-invariants-per-run.png` reads each run's saved `run.json`. Every test run ends with the full post-test invariant check, which the harness records in the run.
- **Fresh live check:** `member3-invariants-live.png` (7 December 2026, 13:36 PST) is the invariant exporter checking the current local databases. Each test run resets the databases, so this live check covers the data left by the last run, the Saga balance race.
- **Earlier rehearsal:** `evidence/invariant-check.png` is the Grafana panel captured during the earlier rehearsal (historical).

- **Purpose:** prove, by checking all four databases together, that none of the failures and races above left the system inconsistent.
- **What the checker verifies** (`tests/integration/invariants.py`, the same code for the tests and the live exporter):

  | Invariant | What it checks |
  |---|---|
  | INV-01 | no negative wallet balance |
  | INV-02 | inventory is within bounds |
  | INV-03 | no duplicate wallet or catalog effect for one transaction |
  | INV-04 | no transaction with two different terminal outcomes |
  | INV-05 | every successful redemption has exactly one deduction and one reservation |
  | INV-06 | every failed or compensated redemption has no leftover deduction or reservation |
  | `prepared_leak` | no leaked PostgreSQL prepared (2PC) transactions |
  | INV-07 | no redemption left unfinished after a test (post-test only, so it is not in the live exporter) |

- **How it works in our code:**
  - **Per run:** `tests.load.run` waits until every transaction has settled, then runs the checker over the four databases and records `invariant_violations` in `run.json`. A run with any violation or unresolved transaction is marked invalid.
  - **Live:** the exporter (`make metrics-invariants`) runs the same checker every 15 seconds and publishes it to Prometheus, where Grafana shows it.
- **What to point to:**

  | Screenshot | Point to | Meaning |
  |---|---|---|
  | `member3-invariants-live.png` | the date line; `ledgermesh_invariant_violations{invariant="INV-01"}` … `INV-06` and `prepared_leak` all `0.0`; `ledgermesh_invariant_check_up 1.0` | the live check ran successfully and found nothing wrong |
  | `member3-invariants-per-run.png` | one line per run: duplicate (`…f0445b`), reorder (`…916abe`), 2PC race (`…e95e31`) and Saga race (`…0af597`), each with `unresolved: {}`, `invariant violations: 0`, `valid: True` | every scenario's own post-test check passed |

- **Expected vs actual:**
  - Expected: zero violations, the checker up, and no unresolved or conflicting terminal transactions.
  - Actual: `check_up 1.0`, every invariant `0.0`, and all four runs with 0 violations and nothing unresolved.
  - The excluded runs (`20261207T165902Z-saga-duplicate`, `20261207T172116Z-2pc-balance-race` and today's `20261207T211135Z-saga-u20-6cba63`) are **not** part of this claim.
  - Scenario 1 (etcd) is checked by its own assertions: the transaction is `ABORTED` once, the Wallet agrees, and the old token is rejected.
- **Commands (not run during the talk; local and read-only):**
  - `LEDGERMESH_ENV=local make metrics-invariants`, left running, starts the exporter. It only runs `SELECT`s.
  - `curl -s http://localhost:9105/metrics | grep "^ledgermesh_invariant"` reads the live result.
  - The per-run line reads each run's `artifacts/load/<run>/run.json`.
- **Say:** "Finally, how do we know all of this is actually correct? After every test, an invariant checker looks across all four databases at once. It checks for negative balances, duplicate charges or reservations, two different final outcomes for one transaction, successful redemptions without exactly one deduction and one reservation, failed ones with leftover effects, leaked 2PC prepared transactions, and anything left unfinished. Here each of my four runs has zero violations and nothing unresolved. The live checker shows `check_up` 1, so it's running, with every invariant at zero."
- **Conclusion:** across failover, duplicates, reordering and both races, the system stayed consistent, and we verify that with a checker rather than assuming it.

**Handoff to Deven:** "Deven will now connect what we just saw to the architecture, observability, security and the 2PC-versus-Saga trade-offs."

The other committed evidence stays available for Deven's section: `evidence/jaeger-2pc-recovery-trace.png` (a distributed 2PC trace), `evidence/invariant-check.png` (the Grafana invariant panel from the rehearsal) and `evidence/etcd-failover.png` (the rehearsal failover run, tokens 44 → 46).

## 7. Architecture and design choices — Deven

Explain FastAPI services, per-service PostgreSQL, Kafka events, etcd leadership/fencing, 2PC, Saga compensation, OpenTelemetry/Jaeger, Prometheus, and Grafana.

The application and guest UI are public. Prometheus runs internally in staging; Jaeger and Grafana are local observability tools with captured evidence from rehearsed workflows.

## 8. Security and conclusion — Deven

Mention implemented controls: deployment credentials are secrets, idempotency keys prevent duplicate business effects, stale fencing tokens are rejected, and sensitive payloads are not exported in telemetry.

Conclude that 2PC favors immediate all-or-nothing decisions while Saga favors asynchronous completion and compensation.

## Local backup setup

Use this only if hosted staging is unavailable. Start each command in a separate terminal.

Terminal 1:

```bash
LEDGERMESH_ENV=local make infra-up
```

Terminal 2:

```bash
LEDGERMESH_ENV=local make run-coordinator
```

Terminal 3:

```bash
LEDGERMESH_ENV=local make run-wallet
```

Terminal 4:

```bash
LEDGERMESH_ENV=local make run-catalog
```

Terminal 5:

```bash
LEDGERMESH_ENV=local make run-ledger
```

Terminal 6:

```bash
LEDGERMESH_ENV=local make run-audit-consumer
```

Additional terminals for Saga workers:

```bash
LEDGERMESH_ENV=local make run-coordinator-saga
LEDGERMESH_ENV=local make run-wallet-saga
LEDGERMESH_ENV=local make run-catalog-saga
```

Run the invariant exporter in another terminal:

```bash
LEDGERMESH_ENV=local make metrics-invariants
```

Local observability URLs are Grafana `http://localhost:3000` and Jaeger `http://localhost:16686`.
