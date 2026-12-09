# Architecture overview and sequence diagrams (LM-043)

This page shows how LedgerMesh runs, as built. The rules it must follow are in
[ADR-001](ADR-001-ledgermesh-architecture-and-correctness.md). Where the code
does something different from what ADR-001 planned, the
[last section](#where-the-code-differs-from-adr-001) says so. Every diagram
was checked against the code on `main` and run on the local stack (see
[Checked on the local stack](#checked-on-the-local-stack)).

## Contents

- [Components](#components)
- [Redemption states](#redemption-states)
- [2PC: happy path](#2pc-happy-path)
- [2PC: abort](#2pc-abort)
- [2PC: recovery after a Coordinator crash](#2pc-recovery-after-a-coordinator-crash)
- [Saga: happy path](#saga-happy-path)
- [Saga: compensation](#saga-compensation)
- [Retries and dead letters](#retries-and-dead-letters)
- [Leadership and fencing](#leadership-and-fencing)
- [Where the code differs from ADR-001](#where-the-code-differs-from-adr-001)
- [Checked on the local stack](#checked-on-the-local-stack)

## Components

```mermaid
flowchart LR
  browser([Browser]) --> web[Web app<br/>services/web :8080]
  client([API client]) --> coord
  web --> coord[Coordinator API<br/>:8000]
  web --> wallet[Wallet API<br/>:8001]
  web --> catalog[Catalog API<br/>:8002]

  coord -- "2PC: HTTP prepare / commit / abort" --> wallet
  coord -- "2PC: HTTP quote, prepare / commit / abort" --> catalog
  coord --- etcd[(etcd x3<br/>leader lease)]

  subgraph kafka[Kafka]
    wc[[wallet.commands]]
    wr[[wallet.results]]
    cc[[catalog.commands]]
    cr[[catalog.results]]
    re[[redemption.events]]
  end

  csaga[Coordinator Saga worker<br/>+ outbox publisher]
  wsaga[Wallet Saga worker]
  ksaga[Catalog Saga worker]
  audit[Audit consumer]
  csaga --> wc
  csaga --> cc
  csaga --> re
  wc --> wsaga
  wsaga --> wr
  cc --> ksaga
  ksaga --> cr
  wr --> csaga
  cr --> csaga
  re --> audit
  audit --> auditdb[(audit_ledger DB)]

  coord --> coorddb[(coordinator DB)]
  csaga --> coorddb
  wallet --> walletdb[(wallet DB)]
  wsaga --> walletdb
  catalog --> catalogdb[(catalog DB)]
  ksaga --> catalogdb
  ledger[Audit Ledger API<br/>:8003] --> auditdb
  identity[Identity API<br/>:8005] --> identitydb[(identity DB)]
```

Arrows into a topic are publishes, through the sender's transactional outbox.
Arrows out of a topic are consumer groups.

- **One PostgreSQL per service.** No service reads another service's
  database. Each database runs with `max_prepared_transactions=100` so it can
  take part in 2PC (`infra/compose.yaml`).
- **API and worker are separate processes.** Each of Wallet, Catalog and the
  Coordinator has an HTTP API and a Saga worker that share one database. The
  Audit Ledger has an API and a Kafka consumer. Locally, the APIs run in
  Compose and the Wallet, Catalog and audit workers run on the host
  (`make run-wallet-saga`, `make run-catalog-saga`, `make run-audit-consumer`).
  The Coordinator is a special case. Leadership is on in Compose, so the
  Compose Coordinator API also runs the Coordinator Saga worker inside its own
  process while it is the leader (`services/coordinator/app/main.py`).
  `make run-coordinator-saga` starts a second, standalone one on the host,
  which the experiment harness expects because it reads its metrics on port
  9103. In Kubernetes every worker is its own container and leadership is
  off, so the Coordinator API does not run one. Staging has leadership on
  since LM-058: two Coordinators share an etcd lease, and the Saga worker runs
  inside whichever is leader, with no separate container.
- **The Coordinator Saga worker also publishes the Coordinator's outbox,** and
  that includes the 2PC audit events. If it isn't running, 2PC outcomes are
  still correct, but they don't reach the Audit Ledger until it starts
  (`services/coordinator/app/saga_worker.py`).
- **Identity is outside the redemption path.** It handles sign-in and sessions
  (LM-052, [authentication](../authentication.md)). The guest demo does not
  use it.
- **etcd decides which Coordinator is the leader** (LM-038). Local Compose
  uses a three-member etcd cluster. Staging runs two Coordinators over a
  single etcd node (LM-058). Kubernetes runs one Coordinator without it. See
  [Leadership and fencing](#leadership-and-fencing).

Ports, Kafka topics and every HTTP route are listed in the
[API and event reference](../api-and-events.md).

## Redemption states

`POST /v1/redemptions` returns `202` with `status: REQUESTED` in both modes.
Nothing else happens in that request. The workflow runs afterwards, in the
background.

```mermaid
stateDiagram-v2
  direction LR
  state "Two-Phase Commit" as tpc {
    [*] --> REQUESTED
    REQUESTED --> PREPARING
    PREPARING --> COMMIT_DECIDED: both voted YES
    PREPARING --> ABORT_DECIDED: a NO, error or timeout,<br/>or recovery (presumed abort)
    COMMIT_DECIDED --> COMMITTED: both acknowledged
    ABORT_DECIDED --> ABORTED: both acknowledged
  }
```

```mermaid
stateDiagram-v2
  direction LR
  state "Saga" as saga {
    [*] --> REQUESTED
    REQUESTED --> DEDUCTING_POINTS
    REQUESTED --> FAILED: reward not found / invalid quote
    DEDUCTING_POINTS --> POINTS_DEDUCTED
    DEDUCTING_POINTS --> FAILED: deduction rejected
    POINTS_DEDUCTED --> RESERVING_INVENTORY
    RESERVING_INVENTORY --> COMPLETED
    RESERVING_INVENTORY --> COMPENSATING: reservation rejected
    COMPENSATING --> COMPENSATING: release done / retry
    COMPENSATING --> COMPENSATED: points refunded
  }
```

- **Terminal states:** `COMMITTED` and `ABORTED` in 2PC; `COMPLETED`,
  `FAILED` and `COMPENSATED` in Saga. A terminal state never changes.
- **Allowed edges:** defined in `services/coordinator/app/repository.py`
  (`TRANSITIONS`). A database check constraint stops a 2PC row from entering a
  Saga state, and the reverse.
- **History:** every transition is a row in `redemption_transitions`. Read it
  with `GET /internal/v1/redemptions/{id}/transitions`, which works locally
  only, or with the operator token elsewhere.

## 2PC: happy path

```mermaid
sequenceDiagram
  autonumber
  participant C as Client
  participant CO as Coordinator
  participant CDB as coordinator DB
  participant W as Wallet
  participant K as Catalog
  participant KF as Kafka
  participant A as Audit consumer

  C->>CO: POST /v1/redemptions (Idempotency-Key, mode two_phase_commit)
  CO->>CDB: INSERT redemption REQUESTED + transition (one transaction)
  CO-->>C: 202 REQUESTED
  Note over CO: Started by the recovery loop (every 5 s),<br/>or locally by POST /internal/.../execute-2pc
  CO->>CDB: advisory lock on the transaction, REQUESTED → PREPARING
  CO->>K: GET /v1/rewards/{reward_id} (quote)
  CO->>CDB: store point_cost, reward_version, total_points
  CO->>W: POST /v1/transactions/{id}/prepare {user_id, points, fencing_token}
  W->>W: deduct with version check, then PREPARE TRANSACTION 'ledgermesh:wallet:{id}'
  W-->>CO: 200 {state: PREPARED}
  CO->>K: POST /v1/transactions/{id}/prepare {reward_id, quantity, expected_point_cost, ...}
  K->>K: reserve with version check, then PREPARE TRANSACTION 'ledgermesh:catalog:{id}'
  K-->>CO: 200 {state: PREPARED}
  CO->>CDB: PREPARING → COMMIT_DECIDED (decision is durable before anyone is told)
  CO->>W: POST /v1/transactions/{id}/commit (X-Fencing-Token)
  W->>W: COMMIT PREPARED
  CO->>K: POST /v1/transactions/{id}/commit (X-Fencing-Token)
  K->>K: COMMIT PREPARED
  CO->>CDB: COMMIT_DECIDED → COMMITTED + outbox row redemption.committed (one transaction)
  CO->>KF: outbox publisher sends redemption.committed
  KF->>A: redemption.events
  A->>A: append audit event (idempotent)
```

- **Order of calls.** The prepares run one after the other, Wallet first,
  then Catalog. Both votes are collected before the decision. Commits go in
  the same order (`services/coordinator/app/two_phase_commit.py`).
- **The decision is durable first.** `COMMIT_DECIDED` is committed to the
  Coordinator database before any participant hears COMMIT. A crash after
  that point always ends in COMMIT.
- **Locks across services.** Each participant holds its row changes inside a
  PostgreSQL prepared transaction from prepare until commit or abort. That is
  the time measured as "blocking seconds" in the experiments.
- **Who starts it.** `POST /v1/redemptions` only records the request. The
  Coordinator's recovery loop then picks up `REQUESTED` rows every
  `COORDINATOR_RECOVERY_INTERVAL_SECONDS` (5 s in Compose), so in staging a
  public 2PC redemption starts within about 5 s. Locally you can also start
  one straight away with `POST /internal/v1/redemptions/{id}/execute-2pc`.
- **Audit.** The only 2PC audit event is the terminal `redemption.committed`
  or `redemption.aborted`. It goes through the outbox, so an Audit Ledger
  outage never blocks or reverses the outcome.

Settings:

| Variable | Default |
|---|---|
| `COORDINATOR_HTTP_TIMEOUT_SECONDS` | 2 |
| `COORDINATOR_RECOVERY_ENABLED` | false in code, true in Compose, staging and Kubernetes |
| `COORDINATOR_RECOVERY_INTERVAL_SECONDS` | 5 |
| `WALLET_PREPARE_SLOTS` / `CATALOG_PREPARE_SLOTS` | 4 |
| `WALLET_PREPARE_LOCK_TIMEOUT_MS` / `CATALOG_PREPARE_LOCK_TIMEOUT_MS` | 5000 |

## 2PC: abort

```mermaid
sequenceDiagram
  autonumber
  participant CO as Coordinator
  participant CDB as coordinator DB
  participant W as Wallet
  participant K as Catalog

  CO->>W: prepare
  W-->>CO: 200 {state: ABORTED} (not enough points)
  CO->>K: prepare
  K-->>CO: 200 {state: PREPARED}
  CO->>CDB: PREPARING → ABORT_DECIDED
  CO->>W: abort
  W->>W: no prepared transaction: record ABORTED
  CO->>K: abort
  K->>K: ROLLBACK PREPARED
  CO->>CDB: ABORT_DECIDED → ABORTED + outbox row redemption.aborted
```

All of these count as a NO vote:

- a `200` with `state: ABORTED`. Causes: not enough points or stock, unknown
  reward, changed price, lost the optimistic race, or a lock timeout.
- any non-`200` response, including `409 stale-fencing-token`;
- a timeout or connection error;
- a failed quote.

If a commit or abort is not acknowledged, the transaction stays in
`COMMIT_DECIDED` or `ABORT_DECIDED`. The recovery loop then sends the same
decision again. Commit and abort are idempotent on the participants. An abort
that arrives before any prepare leaves an `ABORTED` record behind, so a late
prepare for that transaction votes NO.

## 2PC: recovery after a Coordinator crash

```mermaid
sequenceDiagram
  autonumber
  participant R as Recovery loop (leader only)
  participant CDB as coordinator DB
  participant P as Wallet and Catalog

  loop every COORDINATOR_RECOVERY_INTERVAL_SECONDS
    R->>CDB: 2PC rows in REQUESTED, PREPARING, COMMIT_DECIDED, ABORT_DECIDED (oldest 100)
    alt REQUESTED
      R->>P: run the normal workflow
    else PREPARING (crashed before deciding)
      R->>CDB: PREPARING → ABORT_DECIDED (presumed abort, prepares are never repeated)
      R->>P: abort
    else COMMIT_DECIDED / ABORT_DECIDED
      R->>P: send the stored decision again, with the current fencing token
    end
    R->>CDB: on both acknowledgements: terminal state + outbox audit row
  end
```

- `GET /internal/v1/2pc/in-doubt` lists the rows recovery will act on, with
  the action for each: `PRESUME_ABORT`, `RETRANSMIT_COMMIT` or
  `RETRANSMIT_ABORT`.
- `POST /internal/v1/2pc/recovery/run` runs one pass straight away.
- Participants never time out a prepared transaction on their own. It waits
  for the Coordinator's decision. The `Stuck2PCTransaction` alert fires when
  one is older than 120 s ([alert runbook](../runbooks/alerts.md#stuck2pctransaction)).

## Saga: happy path

```mermaid
sequenceDiagram
  autonumber
  participant C as Client
  participant CO as Coordinator API
  participant CS as Coordinator Saga worker
  participant KF as Kafka
  participant WS as Wallet Saga worker
  participant KS as Catalog Saga worker
  participant K as Catalog API

  C->>CO: POST /v1/redemptions (mode saga)
  CO-->>C: 202 REQUESTED
  CS->>CS: SagaStarter polls REQUESTED rows (every 0.5 s)
  CS->>K: GET /v1/rewards/{reward_id} (quote)
  CS->>CS: one transaction: REQUESTED → DEDUCTING_POINTS<br/>+ outbox: 2 × coordinator.transitioned, wallet.deduct_points (step 1)
  CS->>KF: wallet.commands: wallet.deduct_points
  KF->>WS: consume (inbox, idempotent)
  WS->>WS: one transaction: deduct + inbox row + outbox wallet.points_deducted
  WS->>KF: wallet.results: wallet.points_deducted
  KF->>CS: consume
  CS->>CS: DEDUCTING_POINTS → POINTS_DEDUCTED → RESERVING_INVENTORY<br/>+ outbox catalog.reserve_inventory (step 3)
  CS->>KF: catalog.commands: catalog.reserve_inventory
  KF->>KS: consume (inbox)
  KS->>KS: reserve + inbox row + outbox catalog.inventory_reserved
  KS->>KF: catalog.results: catalog.inventory_reserved
  KF->>CS: consume
  CS->>CS: RESERVING_INVENTORY → COMPLETED + outbox coordinator.transitioned
  CS->>KF: redemption.events (every transition)
```

- **Inbox and outbox.** Every consumer writes its business change, its inbox
  row and its outgoing events in one database transaction. Kafka delivers at
  least once. Duplicates are dropped by the inbox, and a business effect
  happens at most once.
- **Matching results to commands.** The Coordinator accepts a result only
  when its `causation_id` is the current command, its correlation ID,
  workflow step and aggregate match, and its fencing token equals the
  command's (`services/coordinator/app/saga.py`). A result for an older step, or for a finished saga, is ignored. Any other
  mismatched result goes to the dead-letter topic.
- **Partition keys.** Commands are keyed by the aggregate (`user_id` or
  `reward_id`), so commands for one wallet or one reward are applied in order.
  Results and `redemption.events` are keyed by `transaction_id`.
- **Audit.** Every Saga transition is published as a `coordinator.transitioned`
  event. The audit consumer applies them in `aggregate_version` order.

## Saga: compensation

```mermaid
sequenceDiagram
  autonumber
  participant CS as Coordinator Saga worker
  participant KF as Kafka
  participant WS as Wallet Saga worker
  participant KS as Catalog Saga worker

  Note over CS,KS: points already deducted (step 1)
  CS->>KF: catalog.reserve_inventory (step 3)
  KF->>KS: consume
  KS->>KF: catalog.reservation_rejected (insufficient_inventory)
  KF->>CS: consume
  CS->>CS: RESERVING_INVENTORY → COMPENSATING<br/>+ outbox wallet.refund_points (step 4)
  CS->>KF: wallet.commands: wallet.refund_points
  KF->>WS: consume
  WS->>WS: refund (or tombstone if nothing was deducted)
  WS->>KF: wallet.points_refunded
  KF->>CS: consume
  CS->>CS: COMPENSATING → COMPENSATED (terminal)
```

- **If the deduction itself is rejected** (not enough points, unknown wallet,
  stale fencing token), the saga goes straight to `FAILED`. Nothing was
  changed, so there is nothing to undo.
- **A rejected reservation leaves nothing to release.** It sends only a
  refund, never a release.
- **`catalog.release_inventory` is sent only by `begin_compensation`** with
  "reservation may exist". The workers never call that today. Only the tests
  do (see the [differences](#where-the-code-differs-from-adr-001)).
- **A compensation rejected because of a stale fencing token** is sent again
  under the current term, at most 5 times (`MAX_STALE_COMPENSATION_RETRIES`).
- **Any other rejected compensation** stays in `COMPENSATING` with no pending
  command, for an operator to resolve. The `SagaCompensationBacklog` alert
  covers it ([alert runbook](../runbooks/alerts.md#sagacompensationbacklog)).

## Retries and dead letters

Every main topic has a `<topic>.retry` topic and a `<topic>.dlq` topic
(`libs/messaging/src/ledgermesh_messaging/topics.py`, `retry.py`):

1. **Retry in place.** A handler that raises a transient error (a
   `TransientError`, a database `OperationalError`, or a timeout) is retried
   in the same process with backoff: 3 attempts, starting at 0.2 s.
2. **Retry topic.** The message is then republished to `<topic>.retry` with
   `lm-retry-count` and `lm-not-before-ms` headers. It is redelivered up to 5
   times, 5 s apart.
3. **Dead-letter topic.** After that it goes to `<topic>.dlq` with
   `lm-dlq-reason=retries_exhausted`. A `PermanentError` or an invalid
   envelope goes there straight away.

Kafka offsets are committed only after the database transaction commits.
Read a dead-letter topic with `uv run ledgermesh-dlq wallet.commands.dlq`.
Every setting can be changed with an `LM_RETRY_*` variable
([reference](../api-and-events.md#retry-and-dead-letter-settings)).

## Leadership and fencing

```mermaid
sequenceDiagram
  autonumber
  participant C1 as Coordinator A
  participant E as etcd
  participant P as Wallet / Catalog

  C1->>E: grant lease (TTL 9 s), create /ledgermesh/coordinator/leader if absent
  E-->>C1: created, create_revision = 42 (the fencing token)
  loop every 2 s
    C1->>E: refresh lease, check the key is still ours
  end
  C1->>E: linearizable read of the key before each new redemption
  C1->>P: prepare / commit / abort or Saga command with token 42
  P->>P: accept if 42 ≥ highest token seen, else reject as stale
```

- **Where leadership is checked.** Only the leader accepts
  `POST /v1/redemptions`, runs 2PC recovery and runs the Saga worker. The
  others answer `503` with `Retry-After: 2`.
- **The fencing token** is the leader key's etcd `create_revision`. Wallet
  and Catalog store the highest token they have seen and reject anything
  lower: a 2PC call gets `409`, and a Saga command gets a `*_rejected` result
  with reason `stale_fencing_token`.
- **Enabled in local Compose and staging** (`COORDINATOR_LEADERSHIP_ENABLED=true`).
  Local Compose has three etcd members. Staging has two Coordinators
  (`coordinator`, `coordinator-b`) and one etcd node, and Caddy routes to the
  leader (LM-058). Kubernetes runs one Coordinator with leadership off, so
  tokens are 0 there.
- **Details and the partition test:** [leadership](../leadership.md),
  [fencing](../fencing.md), and LM-040 `make etcd-minority-smoke`.

## Where the code differs from ADR-001

ADR-001 was written before the implementation. The code differs from it in
these places. The diagrams above follow the code.

| ADR-001 | The code |
|---|---|
| §3.1: 2PC is "synchronous REST" from the client | `POST /v1/redemptions` returns `202 REQUESTED`. The recovery loop (or locally `execute-2pc`) runs the protocol a moment later. Clients poll `GET /v1/redemptions/{id}`. |
| §3.1: the Coordinator uses participant `status` operations | Participants expose `GET /v1/transactions/{id}`, but the Coordinator never calls it. Recovery resends decisions instead. |
| §3.1: publish "outcome and recovery records" | Only the terminal 2PC outcome is audited. Recovery actions are not audited separately; the transition history in the Coordinator database shows them. That event's `fencing_token` is empty. |
| §6: participant states `ACTIVE`, `PREPARED → IN_DOUBT` | There is no `ACTIVE` state. `IN_DOUBT` is the row a participant writes *before* it prepares. A `PREPARED` transaction waits for the decision indefinitely. |
| §7: compensate on a timeout or unknown outcome, and retry until confirmed | There is no timeout detector. Compensation starts only when a reservation is rejected. Only a stale-fencing rejection is retried (at most 5 times); any other rejected compensation parks in `COMPENSATING` for an operator. `REQUESTED → FAILED` exists for an unknown reward, and the ADR diagram leaves it out. |
| §7: a future event waits for its predecessor | Only the Audit Ledger reorders Saga events. The Coordinator sends a result for a future step to the dead-letter topic. |
| §8.2: command consumers validate `causation_id` | Wallet and Catalog check the step number, the aggregate and an empty `aggregate_version`, not `causation_id`. Duplicates are still stopped by the inbox and the stored outcomes. |
| §12: a former leader cannot keep changing state | A participant rejects an old token only after it has seen a newer one, and writes to the Coordinator database are not fenced ([fencing](../fencing.md)). Leadership is off in staging and Kubernetes. |

The correctness invariants in §10 hold as written. The invariant checker
reports zero violations on every experiment trial
([LM-037 analysis](../experiments/lm037/analysis.md)).

## Checked on the local stack

On 2026-12-06, a fresh `make infra-up` with `LEDGERMESH_ENV=local make db-seed`,
the topics and the four workers produced these results:

| Run | Transitions | `user-alice` balance |
|---|---|---|
| 2PC `reward-coffee` | `REQUESTED → PREPARING → COMMIT_DECIDED → COMMITTED` | 10000 → 9900 |
| Saga `reward-coffee` | `REQUESTED → DEDUCTING_POINTS → POINTS_DEDUCTED → RESERVING_INVENTORY → COMPLETED` | 9900 → 9800 |
| Saga `reward-last-unit`, twice | first `… → COMPLETED`; second `… → RESERVING_INVENTORY → COMPENSATING → COMPENSATED` | 9800 → 9300 (−500 −500 +500) |
| 2PC before seeding | `REQUESTED → PREPARING → ABORT_DECIDED → ABORTED` (wallet not found) | no wallet yet |

After these runs, `make metrics-invariants` reported 0 for `INV-01` to
`INV-06` and `prepared_leak`.
