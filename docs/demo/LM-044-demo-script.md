# LM-044 final demonstration script

## Objective

Demonstrate normal 2PC and Saga processing, correctness under duplicate and
out-of-order delivery, contention behavior, Coordinator failover, recovery,
observability, and the measured LM-036/LM-037 comparison.

This is a scripted demo, not a capacity benchmark. Use the local stack for
repeatable fault injection and the hosted URL only for the guest happy path.

## Roles

| Role | Responsibility |
|---|---|
| Presenter | Explains architecture, protocol trade-offs, and conclusions. |
| Operator | Runs commands, records transaction IDs, and performs fault injection. |
| Observer | Watches Grafana/Prometheus/Jaeger, records timestamps, and switches to backup evidence if needed. |

## Before the demo

```bash
make infra-up
make infra-smoke
LEDGERMESH_ENV=local make db-seed
uv run ledgermesh-topics
make run-coordinator-saga
make run-wallet-saga
make run-catalog-saga
make run-audit-consumer
```

Open these pages:

- Web demo: http://localhost:8080
- Grafana: http://localhost:3000
- Prometheus: http://localhost:9090
- Jaeger: http://localhost:16686

The operator should also keep a terminal ready for:

```bash
make infra-status
make metrics-open
```

## Demonstration order

### 1. Architecture and normal 2PC

Explain that the Coordinator owns workflow state, Wallet owns points, Catalog
owns inventory, and Audit Ledger owns the append-only audit trail. Submit a
2PC redemption:

```bash
curl -s -X POST localhost:8000/v1/redemptions \
  -H 'Idempotency-Key: demo-2pc-1' \
  -H 'Content-Type: application/json' \
  -d '{"user_id":"user-alice","reward_id":"reward-coffee","quantity":1,"coordination_mode":"two_phase_commit"}'
```

Poll the returned transaction ID until `COMMITTED`, then show the Wallet
balance, audit timeline, Coordinator transitions, and Jaeger trace.

### 2. Normal Saga

Submit the same business request with a new idempotency key and
`"coordination_mode":"saga"`. Show the asynchronous state sequence and the
Saga worker terminals. Explain that Saga may compensate instead of holding a
prepared participant lock.

### 3. Duplicate delivery

Run the focused duplicate-delivery test and show that inbox/idempotency
records prevent a second business mutation:

```bash
uv run pytest tests/db/test_saga_duplicate_delivery.py -q
```

Point out the unchanged balance/inventory and the duplicate outcome in the
logs or audit records.

### 4. Out-of-order delivery

Use the LM-035 harness scenario for duplicate/reorder delivery. Save the run
directory and show that the final terminal outcome remains correct:

```bash
LEDGERMESH_ENV=local uv run python tests/load/run.py \
  --mode saga --scenario balance-race --users 5 --run-time 30s
```

If the exact fault command differs in the current branch, use the scenario
listed in `tests/load/README.md`; do not invent a new fault syntax during the
presentation.

### 5. Competing redemption/race

Run both focused race suites:

```bash
uv run pytest tests/integration/test_2pc_competing.py -q
uv run pytest tests/integration/test_saga_competing.py -q
```

Explain that correctness is separate from business success: intentionally
exhausted balance or stock may produce rejected business outcomes while the
invariant checker remains clean.

### 6. Failure and recovery

Run the controlled etcd minority failover demonstration:

```bash
make etcd-minority-smoke
```

Show the elected leader, isolated Coordinator, lease loss, follower takeover,
recovery of the in-flight transaction, and fencing rejection of the stale
Coordinator. Keep the command output as evidence.

### 7. Observability

Show the same transaction in:

- structured logs using `transaction_id` and `correlation_id`;
- Prometheus/Grafana metrics for throughput, latency, failures, leadership,
  and invariants;
- Jaeger spans crossing Coordinator, Wallet, Catalog, and Kafka paths;
- the audit timeline.

### 8. Results and conclusion

Show `docs/experiments/lm037/analysis.md` and explain the measured trade-offs:

- 2PC has explicit participant blocking and lower baseline latency in the
  measured baseline.
- Saga is asynchronous and may incur higher completion latency or
  compensation work.
- Contention results are resource-exhaustion scenarios, not direct
  apples-to-apples latency benchmarks.
- Correctness is reported separately from acceptance and business success.

## Stop condition

If any invariant is non-zero, a transaction remains unresolved, the leader is
ambiguous, or a service is unhealthy, stop the live demo and switch to the
backup evidence package. Do not reset data while investigating a correctness
failure.
