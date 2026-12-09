# Alerting runbook (LM-053)

LedgerMesh evaluates alert rules in Prometheus and sends notifications by email through Alertmanager. This page says what each alert means, who owns it, how to triage it, and how to silence, test and recover the alerting system itself.

- Rules: [`infra/prometheus/alerts/ledgermesh.yml`](../../infra/prometheus/alerts/ledgermesh.yml) (shared by local and staging). Unit tests: [`infra/prometheus/tests/alerts_test.yml`](../../infra/prometheus/tests/alerts_test.yml), run by `make alerts-check` and CI. The deploy downloads only `infra/staging`, so staging runs mirrored copies of the rules and exporters under `infra/staging/monitoring/`; after editing an original, run `make staging-monitoring-sync` (a test fails when a copy is stale).
- Routing: [`infra/alertmanager/alertmanager.yml`](../../infra/alertmanager/alertmanager.yml) (local, mail goes to Mailpit) and [`infra/staging/alertmanager.yml.tmpl`](../../infra/staging/alertmanager.yml.tmpl) (staging, real SMTP relay).
- Signals that no service produces itself come from the operational exporter, [`infra/scripts/ops_exporter.py`](../../infra/scripts/ops_exporter.py): prepared-transaction age, Saga compensation backlog, Kafka consumer lag and dependency health. Correctness comes from the invariant exporter (LM-031/034).

## Contents

1. [Ownership](#ownership)
2. [Alert catalog](#alert-catalog)
3. [Where to look](#where-to-look)
4. [Triage by alert](#triage-by-alert)
5. [Routing, grouping and cooldowns](#routing-grouping-and-cooldowns)
6. [Silencing](#silencing)
7. [Alert delivery](#alert-delivery)
8. [Configure email delivery in staging](#configure-email-delivery-in-staging)
9. [Controlled failure test](#controlled-failure-test)
10. [Run it locally](#run-it-locally)
11. [Limitations](#limitations)

## Ownership

Every rule carries an `owner` label. These are proposed owners: confirm them with the team and update this table and the labels together.

| `owner` | Covers | Proposed person |
|---|---|---|
| `platform` | availability, dependencies, hosting, the alerting pipeline | Deven-0012 (LM-048/049/050) |
| `messaging` | Kafka lag, retries, dead letters | shirisha456 (LM-032/033/034) |
| `workflow` | 2PC, Saga, correctness invariants | shailensd, sonalilonkar1 (LM-031, LM-035) |

## Alert catalog

| Alert | Signal | Threshold and window | Severity | Owner |
|---|---|---|---|---|
| `ServiceDown` | Prometheus `up` for services and Saga workers | `up == 0` for 2 min | critical | platform |
| `HighServerErrorRate` | `ledgermesh_http_request_duration_seconds_count{status=~"5.."}` | over 5% of requests (and over 0.05 req/s) for 5 min | critical | platform |
| `DependencyDown` | `ledgermesh_dependency_up` (each Postgres, Kafka) | `== 0` for 1 min | critical | platform |
| `KafkaConsumerLagHigh` | `ledgermesh_kafka_consumer_lag` | over 500 for 5 min | warning | messaging |
| `KafkaConsumerLagCritical` | same | over 5000 for 10 min | critical | messaging |
| `RedemptionFailureSpike` | `ledgermesh_redemptions_total{outcome="FAILED"}` ratio | over 10% of terminal outcomes (and over 0.03/s) for 5 min | warning | workflow |
| `Stuck2PCTransaction` | `ledgermesh_2pc_oldest_prepared_age_seconds` | over 120 s for 1 min | critical | workflow |
| `SagaCompensationBacklog` | oldest `COMPENSATING` age, or their count | over 300 s, or over 20 redemptions, for 5 min | critical | workflow |
| `DeadLetterGrowth` | `increase(ledgermesh_dead_letters_total[10m])` | any increase | warning | messaging |
| `InvariantViolation` | `ledgermesh_invariant_violations` | over 0 for 1 min | critical | workflow |
| `InvariantCheckerDown` | `ledgermesh_invariant_check_up` | 0 or absent for 5 min | warning | workflow |
| `AlertDeliveryFailing` | `alertmanager_notifications_failed_total` | any failure for 5 min | warning | platform |
| `Watchdog` | always firing | none | none | platform |

`RedemptionFailureSpike` counts `FAILED` only. `ABORTED` and `COMPENSATED` are normal business rejections (not enough points, no stock) and would page the team for ordinary customer behaviour.

## Where to look

The alert email carries the environment, the service and a `dashboard_url`.

- **Local:** Grafana at `http://localhost:3000/d/ledgermesh-comparison` and Prometheus at `http://localhost:9090/alerts`. Mail arrives in Mailpit at `http://localhost:8025`.
- **Staging:** Grafana is at `https://34-83-5-88.sslip.io/grafana/d/ledgermesh-comparison` and traces at `https://34-83-5-88.sslip.io/jaeger/`, behind the viewer login ([staging §18](../deployment/staging.md#18-grafana-and-jaeger)). The alert links to this section because the Prometheus config does not know the site address. Prometheus has no published port; query it from the VM (over IAP SSH, see [staging §11](../deployment/staging.md#11-admin-access)):

  ```bash
  P="sudo docker compose -p ledgermesh-staging -f /opt/ledgermesh/staging/compose.yaml --env-file /etc/ledgermesh/staging.env"
  $P exec -T prometheus wget -qO- 'http://127.0.0.1:9090/api/v1/alerts'
  $P exec -T prometheus wget -qO- 'http://127.0.0.1:9090/api/v1/query?query=ledgermesh_dependency_up'
  ```

- **Container state and logs:** `bash infra/staging/stack.sh ps`, `logs <service>`, and `collect-logs out.tgz` (passwords redacted).
- **A transaction:** every alert about a redemption can be traced with `transaction_id` and `correlation_id` in the structured logs ([logging.md](../logging.md)) and in the Audit Ledger.

## Triage by alert

First, check whether the alert is real: is it still firing, and did several alerts start together? A `ServiceDown` suppresses the lag and error alerts of the same service, so start from the root cause.

### ServiceDown

A scrape target (an API or a Saga worker) has not answered for 2 minutes.

1. `stack.sh ps` (staging) or `docker compose ps`: is the container running, restarting or exited?
2. `stack.sh logs <service> --tail 200`: look for a crash, a failed migration or an out-of-memory kill.
3. Restart with `docker compose restart <service>` (staging: `stack.sh restart` restarts everything). If the cause was a bad deploy, roll back by redeploying the previous SHA (staging §4).
4. Recovery: the alert resolves when scrapes succeed again; the critical route sends a resolved email.

### HighServerErrorRate

More than 5% of requests to a service returned 5xx.

1. `stack.sh logs <service>` and filter by `"level": "ERROR"`.
2. Check `DependencyDown`: a database or Kafka outage causes most 5xx.
3. The `route` label on `ledgermesh_http_request_duration_seconds_count{status=~"5.."}` shows which endpoint.

### DependencyDown

The operational exporter cannot reach a database (`postgres-<service>`) or Kafka for a minute.

1. `stack.sh ps`: is the database or `kafka` container healthy?
2. For a database: `stack.sh logs <service>-db`. Check disk space (`df -h /var/lib/ledgermesh`) and `max_connections`.
3. For Kafka: `stack.sh logs kafka`. Brokers restart after a disk or memory problem.
4. Do not clear prepared transactions while the database recovers (see Stuck2PCTransaction).

### KafkaConsumerLag

A consumer group is behind on a topic. The `.retry` groups are excluded because they are delayed by design.

1. `ServiceDown` for the worker (`wallet-saga`, `catalog-saga`, `audit-consumer`, or both `coordinator` and `coordinator-b`, which run the Coordinator Saga worker in the leader) is the usual cause. Fix that first.
2. If the worker is up, it is slow or blocked: check its logs, the database it writes to and the dead-letter topics.
3. Lag drains once the consumer works again; the alert resolves by itself.

### RedemptionFailureSpike

More than 10% of finished redemptions ended `FAILED` (a system failure, not a business rejection).

1. Open the Redemptions panel (local) or query `ledgermesh_redemptions_total` by `mode` and `outcome`.
2. Read the `redemption_transitions` history of a recent `FAILED` row through the Audit Ledger or the Coordinator logs, using its `transaction_id`.
3. Common causes: a participant error, a fencing rejection after a leader change, or a dependency outage. Check `DependencyDown` and `ServiceDown`.

### Stuck2PCTransaction

A PostgreSQL `PREPARED` transaction is older than 2 minutes. It holds row locks until the Coordinator decides, so other redemptions on those rows block.

1. `stack.sh verify prepared-transactions` (staging) or `make db-prepared-list` (local) lists each gid, owner and age.
2. Check that the Coordinator is running and is the etcd leader (`ServiceDown`, [leadership.md](../leadership.md)). Its recovery loop (`COORDINATOR_RECOVERY_ENABLED`) resolves prepared transactions from its durable decision log.
3. **Never bulk roll back in staging or production.** Find the transaction in the Coordinator's `redemptions` table by its `transaction_id`, read its decision, then run the matching `COMMIT PREPARED '<gid>'` or `ROLLBACK PREPARED '<gid>'`. Bulk cleanup could contradict a durable commit decision. See [infra/README.md](../../infra/README.md).
4. Recovery: the alert resolves when `pg_prepared_xacts` is empty.

### SagaCompensationBacklog

Saga redemptions are stuck in `COMPENSATING`, or too many are compensating at once. Points or stock may be held.

1. Check the Coordinator Saga worker (it runs inside the leader, `coordinator` or `coordinator-b`: check both logs) and Kafka lag on `wallet.results` and `catalog.results`.
2. `ledgermesh_compensations_total{attempt="retry"}` rising means a participant keeps failing the compensation. Look at that participant's logs.
3. Inspect the dead-letter topics with `uv run ledgermesh-dlq <topic>` (see the messaging README).
4. After fixing the cause, the recovery loop retries compensation; the alert resolves when the backlog drains.

### DeadLetterGrowth

A message exhausted its retries or was invalid and now sits in a `.dlq` topic.

1. `ledgermesh_dead_letters_total` has `consumer` and `reason` labels: `invalid_envelope`, `permanent_error` or `retries_exhausted`.
2. Read the entry with the DLQ tool (`libs/messaging`, `ledgermesh-dlq`) and find the `transaction_id` and error text.
3. Fix the cause (a code bug, a bad payload) before replaying. Do not delete dead letters until the owner has seen them.

### InvariantViolation

The invariant checker found data that breaks a correctness rule (INV-01 to INV-06, or `prepared_leak`). Treat as an incident.

1. The `invariant` label names the rule; see [docs/metrics.md](../metrics.md) and `tests/integration/invariants.py` for what each checks.
2. Stop traffic if money or stock is wrong (`stack.sh` stops the stack; data is kept).
3. Use the Audit Ledger and `redemption_transitions` to find the affected `transaction_id`s. Do not edit rows by hand without the workflow owner.

### InvariantCheckerDown

No invariant results for 5 minutes, so `InvariantViolation` cannot fire. Restart `invariant-exporter` (staging) or `make metrics-invariants` (local) and read its log for a database connection error.

### Watchdog

An always-firing heartbeat that is routed to the watchdog address on a long interval. If the heartbeat email stops arriving, alert delivery is broken even though no alert says so: check [Alert delivery](#alert-delivery).

### AlertDeliveryFailing

Alertmanager failed to send notifications for 5 minutes, so other alerts may not reach anyone.

1. `alertmanager_notifications_failed_total{integration="email"}` has a `reason` label (`clientError`, `serverError`, `contextDeadlineExceeded`).
2. `stack.sh logs alertmanager` shows the SMTP error: wrong credentials, a blocked port or an unreachable relay.
3. Fix the relay settings ([below](#configure-email-delivery-in-staging)), redeploy, and confirm the alert clears.

## Routing, grouping and cooldowns

| Behaviour | Setting |
|---|---|
| Critical vs warning | `severity = critical` routes to `team-critical` (its own address); everything else to `team-warning` |
| Grouping | `group_by: [alertname, service, group, topic, environment]`; related alerts share one email |
| First notification | `group_wait` 30 s (10 s for critical), so a burst becomes one email |
| Updates | `group_interval` 5 min (1 min for critical, which is also how fast a resolved email follows recovery) |
| Cooldown | `repeat_interval` 4 h (1 h for critical) before an unresolved alert is sent again |
| Resolved emails | sent for critical alerts (`send_resolved: true`), not for warnings |
| Inhibition | a firing `ServiceDown` silences warning and critical alerts for the same `service`; a critical alert silences the warning version of itself |

Email subjects start with `[CRITICAL]` or `[WARNING]` and the environment, then the alert and service, for example `[CRITICAL][staging] ServiceDown wallet FIRING`. Bodies hold labels and annotations only: no tokens, passwords or user data.

## Silencing

Silence a known, accepted alert during planned work. A silence mutes notifications, not the alert itself, and it expires.

```bash
# staging, on the VM; for local, use: docker compose -f infra/compose.yaml exec alertmanager ...
P="sudo docker compose -p ledgermesh-staging -f /opt/ledgermesh/staging/compose.yaml --env-file /etc/ledgermesh/staging.env"
$P exec -T alertmanager amtool --alertmanager.url=http://127.0.0.1:9093 \
  silence add alertname=ServiceDown service=wallet --duration=1h \
  --author="$USER" --comment="planned wallet restart"
$P exec -T alertmanager amtool --alertmanager.url=http://127.0.0.1:9093 silence query
$P exec -T alertmanager amtool --alertmanager.url=http://127.0.0.1:9093 silence expire <id>
```

Give every silence a short duration and a comment. Never silence `InvariantViolation` or `AlertDeliveryFailing` to make noise stop.

## Alert delivery

Delivery failure is observable in three ways:

1. `AlertDeliveryFailing` fires when `alertmanager_notifications_failed_total` rises.
2. `Watchdog` always fires and is emailed on a long interval. A missing heartbeat means the pipeline is down.
3. `stack.sh verify alerting` (part of `verify all`, so it runs after every deploy) checks that Prometheus and Alertmanager are ready, the rules loaded, Prometheus is connected to Alertmanager and every scrape target is up. It only reads state, so a deploy sends no notification. It prints a `WARN` when no SMTP relay is configured.

`verify alerting` is the check LM-050 asked for: a quiet receiver health check that does not generate noisy notifications on every deploy.

## Configure email delivery in staging

Alertmanager needs an SMTP relay it can reach with TLS (port 587 with STARTTLS or 465). Use a sending-only credential from a transactional-mail provider, the same way as the identity service ([authentication.md](../authentication.md#email-provider-setup-staging)). Google Cloud blocks outbound port 25.

Non-secret settings are instance metadata; the password is a Secret Manager secret. Replace the placeholders:

```bash
PROJECT=ledgermesh-staging ZONE=us-west1-b VM=ledgermesh-staging
gcloud compute instances add-metadata "$VM" --zone "$ZONE" --project "$PROJECT" --metadata \
ledgermesh-alert-smtp-smarthost=smtp.example.com:587,\
ledgermesh-alert-smtp-username=<smtp-username>,\
ledgermesh-alert-email-from=<alerts@your-domain>,\
ledgermesh-alert-email-critical=<oncall@your-domain>,\
ledgermesh-alert-email-warning=<team@your-domain>

printf '%s' '<smtp-password>' | gcloud secrets create ledgermesh-staging-alert-smtp-password \
  --project "$PROJECT" --replication-policy=automatic --data-file=-
# Grant the VM service account secretAccessor on that secret (as for the database passwords).
```

Then redeploy (or `render-env.sh` followed by `stack.sh up`). All six values are required together: `render-env.sh` refuses a half-configured relay, and with none set Alertmanager renders a `blackhole` receiver and `verify alerting` warns.

Never commit the password, put it in a workflow file, or paste it into a ticket. It reaches Alertmanager only as a 0600 file next to the rendered config, and `collect-logs` redacts it.

Egress note: Alertmanager is the one container besides Caddy on a network with internet access, because it must reach the relay. The VM's `DOCKER-USER` rule still rejects its traffic to the GCE metadata server, and `stack.sh verify egress` checks that.

## Controlled failure test

[`infra/staging/alert-drill.sh`](../../infra/staging/alert-drill.sh) causes three real failures, waits for the alerts, reverses the failures and waits for the alerts to resolve:

| Failure | Alert |
|---|---|
| stop `wallet-saga` | `ServiceDown` |
| leave a `PREPARED` transaction in `wallet-db` | `Stuck2PCTransaction` (distributed workflow) |
| stop `audit-ledger-db` | `DependencyDown` |

It always restores the stack on exit, including on Ctrl-C, and refuses to start if one of the alerts is already firing.

```bash
# Staging, on the VM. Real critical emails are sent when delivery is configured.
DRILL_COMPOSE="docker compose -p ledgermesh-staging -f /opt/ledgermesh/staging/compose.yaml --env-file /etc/ledgermesh/staging.env" \
  sudo -E bash /opt/ledgermesh/staging/alert-drill.sh
```

Warn the team before running it on staging. A passing run ends with `PASS: ServiceDown Stuck2PCTransaction DependencyDown fired and resolved` and prints Alertmanager's email notification counters.

Result of the validation run against the staging stack (built from this change, run locally with no SMTP relay): `ServiceDown` fired after 149 s, `Stuck2PCTransaction` after about 1 minute more, `DependencyDown` immediately after, all three appeared in Alertmanager, and all resolved within about 45 s of recovery. Email delivery was verified separately against Mailpit in the local stack.

Delivery failure was also exercised: with the relay pointed at an address that does not resolve and `wallet-saga` stopped, critical notifications failed (`alertmanager_notifications_failed_total{integration="email",reason="other"}` rose, the password never appeared in the logs or the rendered config) and `AlertDeliveryFailing` fired about 8 minutes after the outage began (2 minutes for `ServiceDown` plus its own 5-minute window).

## Run it locally

```bash
make infra-up            # Compose stack, including Prometheus, Alertmanager and Mailpit
make metrics-invariants  # invariant exporter, port 9105
make metrics-ops         # operational exporter, port 9106
make alerts-check        # lint the rules and routing, run the rule unit tests (Docker)
```

Prometheus is at `http://localhost:9090/alerts`, Alertmanager at `http://localhost:9093`, and the emails in Mailpit at `http://localhost:8025`. The Saga workers run on the host in the local setup, so `ServiceDown` also fires for any worker you have not started.

## Limitations

- `AlertDeliveryFailing` itself is delivered over the channel that is failing, so it is visible in Prometheus and by the missing `Watchdog` heartbeat, not in the inbox. Check the heartbeat's arrival, or add a second channel, if that matters.
- Email is the only channel. A chat webhook would be another receiver in the same config.
- Alert emails link to [Where to look](#where-to-look), not straight to the staging Grafana, which is behind the viewer login.
- Prometheus keeps 7 days of data on the VM's data disk. It is not backed up beyond the disk's daily snapshot.
- One Alertmanager instance: if the VM is down, nothing is sent. An external uptime check on the public `/health` URL would cover that.
- The drill has not been run against the hosted VM: it needs the SMTP relay settings above and a heads-up to the team.
