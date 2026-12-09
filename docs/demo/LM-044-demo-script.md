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

Open https://34-83-5-88.sslip.io/lab and enter the lab access code (ask the
team; it is not in the repository). Run **Coordinator failover with fencing**.
Show that the follower Coordinator becomes leader with a larger fencing
token, the in-flight 2PC redemption still reaches a final state, a new
redemption commits under the new leader, and the Wallet rejects the old
leader's token with HTTP 409. The run takes up to 150 s, so start it before
you begin talking.

If the lab is unavailable, use the saved etcd evidence
(`docs/demo/evidence/etcd-failover.png`, `lab-5-coordinator-failover.png`).

## 5. Duplicate, reorder, and race scenarios — Shirisha

Run these from the same lab page, one at a time. The lab allows one run on
the whole site at a time and then waits 30 s, so plan about 2 minutes per
scenario or pre-record them.

| Lab scenario | Passes when |
|---|---|
| Saga: duplicate message | `COMPLETED`, points deducted exactly once |
| Saga: out-of-order messages | both `COMPLETED`, nothing moves backward |
| 2PC: balance race | exactly 1 `COMMITTED` of 20, balance ends at 400 |
| Saga: balance race | exactly 1 `COMPLETED` of 20, balance ends at 400 |

Each run ends `passed` only if a fresh invariant check that started after
the run found no violations. Point at that line on the page.

Backup evidence: the `lab-1` to `lab-4` screenshots in `docs/demo/evidence/`,
and the retained harness runs:

| Scenario | Valid retained run |
|---|---|
| Saga duplicate delivery | `20261207T170747Z-saga-u5-426987` |
| Saga out-of-order delivery | `20261207T171547Z-saga-u5-ae65ce` |
| 2PC balance race | `20261207T172357Z-two_phase_commit-u20-9f7eeb` |
| Saga balance race | `20261207T172904Z-saga-u20-8c8ba6` |

Contention intentionally exhausts shared balance/stock. Low business-success rates are expected business rejections; correctness is evaluated using invariant checks and terminal states.

## 6. Correctness and observability — Shirisha → Deven

From a lab run, click a transaction's trace link to open it in Jaeger
(`/jaeger/`, behind the team's viewer login). Then open Grafana
(`/grafana/`, same login) and show the `ledgermesh-comparison` dashboard.

Committed backup evidence:

- `docs/demo/evidence/invariant-check.png`
- `docs/demo/evidence/jaeger-2pc-recovery-trace.png`
- `docs/demo/evidence/lab-jaeger-2pc-race-trace.png`
- `docs/demo/evidence/etcd-failover.png`

Explain that correctness requires zero invariant violations, no conflicting terminal outcomes, and no unresolved transactions.

## 7. Architecture and design choices — Deven

Explain FastAPI services, per-service PostgreSQL, Kafka events, etcd leadership/fencing, 2PC, Saga compensation, OpenTelemetry/Jaeger, Prometheus, and Grafana.

The application, guest demo and failure lab are public (starting a lab run
needs the access code). Grafana, Jaeger and the sign-in demo inbox run on
staging behind one shared viewer login. Prometheus is internal only.

Optional: show passwordless sign-in at `/signin`, with the email arriving in
the Mailpit demo inbox at `/inbox/` ([sign-in demo runbook](../runbooks/signin-demo.md)).

## 8. Security and conclusion — Deven

Mention implemented controls: deployment credentials are secrets, idempotency keys prevent duplicate business effects, stale fencing tokens are rejected, and sensitive payloads are not exported in telemetry.

Conclude that 2PC favors immediate all-or-nothing decisions while Saga favors asynchronous completion and compensation.

## Local backup setup

Use this only if hosted staging is unavailable. `make infra-up` already runs
the four APIs, the web app, etcd, Jaeger, Prometheus and Grafana in Docker,
so do **not** also start `make run-coordinator`, `run-wallet`, `run-catalog`
or `run-ledger` on the host: ports 8000 to 8003 are taken.

Terminal 1:

```bash
make infra-up
make infra-smoke
LEDGERMESH_ENV=local make db-seed
uv run ledgermesh-topics          # once per fresh Kafka
```

Then one terminal each for the Saga workers, the audit consumer and the
invariant exporter:

```bash
make run-coordinator-saga
make run-wallet-saga
make run-catalog-saga
make run-audit-consumer
make metrics-invariants
```

Open http://localhost:8080 and click **Try Demo**. For the failure lab
locally, follow [web.md](../web.md#failure-scenario-lab-lm-058): it also
needs `--profile leadership-demo` and `make run-lab`.

Local observability URLs are Grafana `http://localhost:3000` and Jaeger `http://localhost:16686`.
