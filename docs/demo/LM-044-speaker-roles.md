# LM-044 speaker and operator roles

The demonstration has four team members. Each member owns one section and
should rehearse both the live steps and the corresponding backup evidence.

## Member 1 — Architecture and correctness

Responsibilities:

- Introduce LedgerMesh and the project objective.
- Explain service ownership: Coordinator, Wallet, Catalog, Audit Ledger, Kafka,
  PostgreSQL, and etcd.
- Explain the 2PC and Saga workflows.
- Explain idempotency, inbox/outbox processing, fencing tokens, and correctness
  invariants.
- Introduce the demo sequence and hand off to Member 2.

Opening points:

1. LedgerMesh is a distributed rewards-redemption system.
2. The same business operation can run through 2PC or Saga.
3. Each service owns its own database.
4. Correctness is evaluated separately from availability and business success.

## Member 2 — Normal processing operator

Responsibilities:

- Confirm that the local stack is healthy.
- Run the normal 2PC redemption.
- Show the `REQUESTED` to terminal transition.
- Run the normal Saga redemption.
- Show the asynchronous Saga state sequence.
- Display the transaction status, transition history, audit event, and trace.
- Hand off to Member 3 for fault scenarios.

Commands:

```bash
make infra-status
make infra-smoke
```

Expected results:

- 2PC reaches `COMMITTED`.
- Saga reaches its expected terminal state.
- The transaction ID and correlation ID are visible across logs and traces.

## Member 3 — Fault injection and recovery operator

Responsibilities:

- Demonstrate duplicate delivery.
- Demonstrate out-of-order delivery.
- Demonstrate competing redemptions/races.
- Run the Coordinator failover test.
- Explain the expected behavior before and after each fault.
- Stop the live demo if an invariant is violated or a transaction remains
  unresolved.
- Switch to backup evidence if live infrastructure fails.

Commands:

```bash
uv run pytest tests/db/test_saga_duplicate_delivery.py -q
uv run pytest tests/integration/test_2pc_competing.py -q
uv run pytest tests/integration/test_saga_competing.py -q
make etcd-minority-smoke
```

Expected evidence:

- Duplicate processing does not apply the business mutation twice.
- Out-of-order events do not create a conflicting terminal outcome.
- Competing requests preserve correctness invariants.
- The follower Coordinator recovers the in-flight transaction.
- A stale fencing token is rejected.

## Member 4 — Observability and results presenter

Responsibilities:

- Show structured logs using transaction and correlation IDs.
- Show Prometheus/Grafana metrics.
- Show the Jaeger trace across the redemption path.
- Show the Audit Ledger timeline.
- Present the LM-036/LM-037 comparison charts.
- Explain the measured 2PC versus Saga trade-offs.
- Discuss limitations and unexpected results.
- Close the presentation and answer questions.

Observability pages:

- Grafana: http://localhost:3000
- Prometheus: http://localhost:9090
- Jaeger: http://localhost:16686

Closing points:

- 2PC provides an explicit durable decision but can block while participants
  are prepared.
- Saga is asynchronous and may require compensation.
- Correctness must be considered separately from acceptance rate and business
  success rate.
- Contention results represent intentionally exhausted resources and are not
  direct latency comparisons.
- The measured conclusions are preliminary single-host results, not production
  capacity claims.

## Handoff order

1. Member 1 explains the architecture and correctness model.
2. Member 2 demonstrates normal 2PC and Saga processing.
3. Member 3 demonstrates faults, races, and recovery.
4. Member 4 presents observability, results, limitations, and conclusions.

## Backup responsibility

Each member must know the backup artifact for their section:

- Member 1: architecture diagrams and state-machine documentation.
- Member 2: happy-path screenshots and transaction responses.
- Member 3: saved fault-injection and failover command output.
- Member 4: Grafana, Jaeger, and LM-037 result screenshots.

Never include database passwords, authentication tokens, cookies, or other
secrets in screenshots, recordings, or committed artifacts.
