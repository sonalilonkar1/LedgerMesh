# LM-044 rehearsal checklist

## Environment

- [ ] `git status` is clean and the demo commit is recorded.
- [ ] Docker Desktop has enough CPU, memory, and disk.
- [ ] `make infra-up` completes successfully.
- [ ] `make infra-smoke` passes.
- [ ] Seed data is loaded.
- [ ] Kafka topics exist.
- [ ] All three Saga workers and the audit consumer are running.
- [ ] Grafana, Prometheus, and Jaeger open before presenting.

## Hosted staging

- [ ] The latest `Deploy staging` run on `main` passed, including the hosted smoke suite.
- [ ] https://34-83-5-88.sslip.io/demo: one 2PC redemption reaches `COMMITTED` and one Saga redemption reaches `COMPLETED`.
- [ ] The presenter has the lab access code and the Grafana/Jaeger viewer login.
- [ ] Each of the five `/lab` scenarios ends `passed` (allow for the 30 s cooldown between runs).
- [ ] A lab transaction's trace link opens in Jaeger.

## Scenarios

- [ ] Normal 2PC reaches `COMMITTED`.
- [ ] Normal Saga reaches `COMPLETED` or the intended compensation terminal state.
- [ ] Duplicate delivery does not apply a business mutation twice.
- [ ] Out-of-order delivery leaves one correct terminal outcome.
- [ ] Competing 2PC redemptions preserve invariants.
- [ ] Competing Saga redemptions preserve invariants.
- [ ] Coordinator failover passes `make etcd-minority-smoke`.
- [ ] A stale fencing token is rejected.
- [ ] Logs, metrics, traces, and audit records can be correlated by ID.

## Evidence

- [ ] Record the transaction ID and correlation ID for each live scenario.
- [ ] Save terminal status and transition history.
- [ ] Capture one Grafana/Prometheus view.
- [ ] Capture one Jaeger trace.
- [ ] Save the command output for each fault scenario.
- [ ] Verify invariant metrics are zero.
- [ ] Verify no transaction is left non-terminal.

## Recovery plan

- [ ] Keep `docs/demo/LM-044-backup-evidence.md` and screenshots available.
- [ ] If live infrastructure fails, state the failure honestly and switch to
  recorded evidence.
- [ ] Never run `infra-reset` during a correctness incident before saving IDs,
  logs, transitions, and audit data.
