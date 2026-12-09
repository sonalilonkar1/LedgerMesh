# Operations runbook: troubleshooting and recovery (LM-043)

Start here when something is wrong. This page lists each symptom with what to
check and how to fix it, and links to the detailed guide for that area.

| Area | Detailed guide |
|---|---|
| Alerts: what each one means and how to triage it | [alerts.md](alerts.md) |
| Hosted staging: deploy, rollback, logs, backup, disaster recovery | [deployment/staging.md](../deployment/staging.md) |
| Sign-in on staging and the demo inbox: how it works, demo script | [signin-demo.md](signin-demo.md) |
| Local Compose stack: ports, volumes, prepared transactions | [infra/README.md](../../infra/README.md) |
| Kubernetes (kind) | [infra/k8s/README.md](../../infra/k8s/README.md#troubleshooting) |
| How the protocols run, step by step | [architecture overview](../architecture/overview.md) |

Commands that change or delete data refuse to run unless
`LEDGERMESH_ENV=local` (or `test`) is set. Never bulk-clean anything in
staging.

## Contents

- [First look](#first-look)
- [Local stack does not start](#local-stack-does-not-start)
- [Redemptions do not finish](#redemptions-do-not-finish)
- [2PC: stuck prepared transactions](#2pc-stuck-prepared-transactions)
- [Saga: stuck compensation](#saga-stuck-compensation)
- [Dead-lettered messages](#dead-lettered-messages)
- [Leadership: the Coordinator answers 503](#leadership-the-coordinator-answers-503)
- [Invariant violation](#invariant-violation)
- [Audit events missing](#audit-events-missing)
- [Reset the local environment](#reset-the-local-environment)
- [Staging recovery](#staging-recovery)

## First look

Locally:

```bash
make infra-status                    # every container should be Up (healthy); Grafana and Jaeger have no health check
make infra-smoke                     # "LedgerMesh infrastructure smoke test passed."
curl -s localhost:8000/health        # {"status":"ok","service":"coordinator"}
docker compose -f infra/compose.yaml logs --tail 200 coordinator
```

Follow one redemption across every service. Logs are JSON and each line
carries `transaction_id` and `correlation_id` ([logging](../logging.md)):

```bash
docker compose -f infra/compose.yaml logs | grep <transaction_id>
curl -s localhost:8000/v1/redemptions/<transaction_id>
curl -s localhost:8000/internal/v1/redemptions/<transaction_id>/transitions   # local only
curl -s localhost:8003/v1/transactions/<transaction_id>/events                # audit timeline
```

Traces are in Jaeger at http://localhost:16686 ([tracing](../tracing.md)).
`make metrics-open` prints the Grafana and Prometheus links
([metrics](../metrics.md)).

On staging, Grafana is at https://34-83-5-88.sslip.io/grafana/ and Jaeger at
https://34-83-5-88.sslip.io/jaeger/. Both ask for the viewer login (user
`viewer`; ask the team for the password). Grafana opens read-only as a
Viewer, with traces under Explore, datasource Jaeger. The login is a bcrypt
hash in the Secret Manager secret `ledgermesh-staging-viewer-password-hash`;
create or rotate it as in [staging §18](../deployment/staging.md#18-grafana-and-jaeger).

## Local stack does not start

| Symptom | Cause and fix |
|---|---|
| `Ports are not available: … address already in use` | Another program holds the port. Find it with `lsof -nP -iTCP:<port> -sTCP:LISTEN`. Stop it, or move LedgerMesh with that port's variable, e.g. `WEB_PORT=18080 ALERTMANAGER_PORT=19093 make infra-up` ([ports](../api-and-events.md#ports)). Homebrew Kafka (9093) and ZooKeeper (8080) are common culprits. |
| `infra-smoke`: "Health check failed … Another application may be using port 8000" | Same as above. Pass the same port variable to `infra-smoke`. |
| Build fails with `input/output error` or `no space left on device` | Docker's disk is full. Run `docker system df`, then `docker builder prune -af`. If Docker reports I/O errors even after space is freed, reset Docker Desktop's data. Set a disk limit in Docker Desktop → Settings → Resources. |
| A database fails after changing `max_prepared_transactions` or init settings | `make infra-reset` (deletes local data), then `make infra-up` |
| `wallet not found` / every redemption `ABORTED` or `FAILED` on a fresh stack | No seed data. Run `LEDGERMESH_ENV=local make db-seed`. |
| `make db-seed` says "Refusing to seed" | Set `LEDGERMESH_ENV=local`. |
| A `make run-*` target refuses to start | It only runs with `LEDGERMESH_ENV` unset, `local` or `test` ([security](../security.md#ledgermesh_env)). |

## Redemptions do not finish

`POST /v1/redemptions` only records the request (`202 REQUESTED`). Something
else has to move it forward.

| Mode | Stays in | Check |
|---|---|---|
| 2PC | `REQUESTED` | Recovery picks it up every 5 s when `COORDINATOR_RECOVERY_ENABLED=true` (set in Compose). Look for errors in the Coordinator log. Locally you can run it now: `curl -X POST localhost:8000/internal/v1/redemptions/<id>/execute-2pc`. |
| 2PC | `COMMIT_DECIDED` / `ABORT_DECIDED` | A participant did not acknowledge. Check that Wallet and Catalog are healthy. Recovery resends the decision; `curl localhost:8000/internal/v1/2pc/in-doubt` lists what is pending. |
| Saga | `REQUESTED` | The Coordinator Saga worker is not running, or cannot reach Catalog for the quote. Start `make run-coordinator-saga`. |
| Saga | `DEDUCTING_POINTS` / `RESERVING_INVENTORY` | The Wallet or Catalog Saga worker is not running, or Kafka is down. Start `make run-wallet-saga` / `make run-catalog-saga`. Check lag (below). |
| Saga | `COMPENSATING` | See [Saga: stuck compensation](#saga-stuck-compensation). |

Saga workers exit at startup if the topics are missing. Until then, the
Compose Coordinator also logs `leader Saga worker stopped unexpectedly; it will
be restarted` every few seconds. Run `uv run ledgermesh-topics` once per fresh
Kafka.

Consumer-group lag:

```bash
docker compose -f infra/compose.yaml exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:19092 --describe --all-groups
```

## 2PC: stuck prepared transactions

A participant that has run `PREPARE TRANSACTION` holds its row locks until
the Coordinator sends COMMIT or ABORT. It never gives up on its own. Alert:
[`Stuck2PCTransaction`](alerts.md#stuck2pctransaction) (older than 120 s).

1. List them: `make db-prepared-list`. The GID is
   `ledgermesh:<wallet|catalog>:<transaction_id>`.
2. Check the Coordinator's decision with
   `curl -s localhost:8000/v1/redemptions/<transaction_id>`, then act on it:

   | Coordinator status | What to do |
   |---|---|
   | `COMMIT_DECIDED` or `ABORT_DECIDED` | Make sure the leader Coordinator is running and the participant is reachable. Recovery resends the decision. To force a pass now, run `curl -X POST localhost:8000/internal/v1/2pc/recovery/run`. |
   | `PREPARING` | Nothing. Recovery presumes abort and rolls the participants back. |
   | `COMMITTED` or `ABORTED`, but still prepared | A participant missed the final call, and recovery does not revisit finished rows. Resolve it by hand to match the Coordinator: open the participant's database (`docker compose -f infra/compose.yaml exec wallet-db psql -U wallet -d wallet`) and run `COMMIT PREPARED '<gid>'` or `ROLLBACK PREPARED '<gid>'`. |
3. **Local only, as a last resort:** stop the APIs and roll back every
   prepared transaction:

   ```bash
   docker compose -f infra/compose.yaml stop coordinator wallet catalog audit-ledger
   LEDGERMESH_ENV=local make db-prepared-clean
   ```

   Never do this in staging. It can contradict a durable COMMIT decision
   ([infra/README.md](../../infra/README.md#prepared-transaction-operations)).

## Saga: stuck compensation

Alert: [`SagaCompensationBacklog`](alerts.md#sagacompensationbacklog).

- **Normal compensation is quick.** A rejected reservation sends
  `wallet.refund_points`, and the saga ends `COMPENSATED` within seconds
  while the Wallet Saga worker runs.
- **A refund rejected for a stale fencing token** is sent again under the
  current term, at most 5 times.
- **Any other rejected compensation parks the saga.** It stays in
  `COMPENSATING` with no pending command. The transition history shows the
  rejection reason:

  ```bash
  curl -s localhost:8000/internal/v1/redemptions/<transaction_id>/transitions
  ```

  Fix the cause (for example a missing wallet). There is no operator
  endpoint to re-drive a parked compensation yet
  ([limitations](../limitations.md)).
- **No compensation should cost points.** Check the user's balance and the
  invariant exporter (below).

## Dead-lettered messages

Alert: [`DeadLetterGrowth`](alerts.md#deadlettergrowth).

```bash
uv run ledgermesh-dlq wallet.commands.dlq --limit 20      # also: wallet.results.dlq, catalog.*.dlq, redemption.events.dlq
```

Each message shows `lm-dlq-reason`:

| Reason | Meaning |
|---|---|
| `retries_exhausted` | A handler failed transiently 3 times in process and then 5 more times through `<topic>.retry`. The usual cause is a database or dependency outage. |
| `permanent_error` / `invalid_envelope` | The message can never succeed: bad schema, or a result that does not match the Coordinator's current command. |

There is no automatic replay. A dead-lettered command means that saga will
not move until an operator acts. Fix the cause before deciding what to do
with the saga.

## Leadership: the Coordinator answers 503

`POST /v1/redemptions` answers `503` with `Retry-After: 2` when this
Coordinator is not the etcd leader. This only happens where leadership is
enabled, which is local Compose.

```bash
make etcd-smoke                       # three healthy members, one cluster
docker compose -f infra/compose.yaml logs coordinator | grep -i leader
```

If etcd has lost quorum, no Coordinator can lead, by design. Restart the
etcd members with `docker compose -f infra/compose.yaml up -d etcd-1 etcd-2 etcd-3`.
Details are in [leadership](../leadership.md) and [fencing](../fencing.md).

## Invariant violation

Alert: [`InvariantViolation`](alerts.md#invariantviolation). The rules are
ADR-001 §10.

```bash
make metrics-invariants &             # serves :9105
curl -s localhost:9105/metrics | grep ledgermesh_invariant_violations
```

Every series should be `0.0`. A non-zero value is a correctness bug, not an
operational one:

1. Keep the data. Do not reset.
2. Record the affected transactions from the integration checker
   (`tests/integration/invariants.py`), and save their transitions and audit
   timelines.
3. Open an issue.

## Audit events missing

- **2PC.** The 2PC outcome event is in the Coordinator's outbox. It is
  published by the Coordinator Saga worker, which must be running
  (`make run-coordinator-saga` locally; in staging it runs inside the leader
  Coordinator, `coordinator` or `coordinator-b`, since LM-058).
- **Audit consumer.** It must be running (`make run-audit-consumer`). Its
  group lag is in the consumer-group listing above.
- **Saga events.** These are applied in version order. A missing event
  sends the later events of that redemption to the retry topic until it
  arrives.

The business outcome is never affected. The audit trail catches up once the
publisher and consumer run.

## Reset the local environment

| Command | Effect |
|---|---|
| `make infra-down` | Stops containers and keeps data |
| `LEDGERMESH_ENV=local make db-reset` | Migrates every service database down to empty and back up (deletes the data) |
| `LEDGERMESH_ENV=local make db-seed` | Loads the deterministic seed data ([database](../database.md#seed-data-and-a-clean-baseline-lm-006)) |
| `make infra-reset` | Deletes containers **and all local volumes** (databases, Kafka, etcd) |

After `make infra-reset`, run `make infra-up`, then
`LEDGERMESH_ENV=local make db-seed`, then `uv run ledgermesh-topics`.

## Staging recovery

Everything for staging is in [deployment/staging.md](../deployment/staging.md):

| Situation | Section |
|---|---|
| A deploy failed (read `failed_phase`) | [§4.3](../deployment/staging.md#43-when-a-deploy-fails) |
| Roll back to an earlier release | [§4.4](../deployment/staging.md#44-roll-back) |
| Logs, Kafka lag, dead letters, prepared transactions on the VM | [§7](../deployment/staging.md#7-inspect-logs-and-failures) |
| Snapshots, logical backup, data reset | [§8](../deployment/staging.md#8-backup-and-reset) |
| VM or disk lost | [§9](../deployment/staging.md#9-disaster-recovery) |
| Rotate a database password | [§10](../deployment/staging.md#10-secrets-and-rotation) |
| Open Grafana or Jaeger, or rotate their viewer login | [§18](../deployment/staging.md#18-grafana-and-jaeger) |
| Stop the VM to save cost, then start it again | [§6](../deployment/staging.md#6-stop-start-and-cost) |
| An alert email arrived | [alerts.md](alerts.md) |

The staging URL is https://34-83-5-88.sslip.io, with a health check at
`/health`. The hosted smoke suite runs after every deploy. Run it by hand
with `LEDGERMESH_HOSTED_BASE_URL=https://34-83-5-88.sslip.io make hosted-smoke`.
