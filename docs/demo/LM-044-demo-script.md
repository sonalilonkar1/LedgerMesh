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

## 4. Failure and recovery — Shirisha

Use the saved etcd evidence unless a hosted fault has been specifically rehearsed and approved for live injection. Show leader takeover, stale-fencing-token rejection, in-flight reconciliation, and successful post-recovery work.

## 5. Duplicate, reorder, and race evidence — Shirisha

| Scenario | Valid retained run |
|---|---|
| Saga duplicate delivery | `20261207T170747Z-saga-u5-426987` |
| Saga out-of-order delivery | `20261207T171547Z-saga-u5-ae65ce` |
| 2PC balance race | `20261207T172357Z-two_phase_commit-u20-9f7eeb` |
| Saga balance race | `20261207T172904Z-saga-u20-8c8ba6` |

Contention intentionally exhausts shared balance/stock. Low business-success rates are expected business rejections; correctness is evaluated using invariant checks and terminal states.

## 6. Correctness and observability — Shirisha → Deven

Show the committed evidence:

- `docs/demo/evidence/invariant-check.png`
- `docs/demo/evidence/jaeger-2pc-recovery-trace.png`
- `docs/demo/evidence/etcd-failover.png`

Explain that correctness requires zero invariant violations, no conflicting terminal outcomes, and no unresolved transactions.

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
