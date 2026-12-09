# Known limitations and stretch status (LM-043)

This page says plainly what LedgerMesh does not do, and which planned extras
are finished. Each limitation links to the page that explains it in detail.
Status as of 2026-12-09.

## Delivery status

### Core scope (phases 1 to 6)

Every core issue is done: foundation (LM-001 to LM-006), core services
(LM-007 to LM-011), 2PC (LM-012 to LM-017), Saga (LM-018 to LM-025),
reliability (LM-026 to LM-031, and LM-045), and evaluation (LM-032 to LM-037). The 2PC versus Saga
results and analysis are in [experiments](experiments/README.md).

### Stretch goals (phase 7) and extras

| Issue | Goal | Status | Where |
|---|---|---|---|
| LM-038 | Three-member etcd cluster and leader lease | **Done.** Three members in local Compose; staging runs a single etcd node for its two Coordinators (LM-058). | [leadership](leadership.md) |
| LM-039 | Fencing tokens reject a stale Coordinator | **Done**, with the limit below | [fencing](fencing.md) |
| LM-040 | etcd minority partition and Coordinator failover | **Done** (`make etcd-minority-smoke`) | [leadership](leadership.md#lm-040-minority-partition-test) |
| LM-041 | Kubernetes manifests | **Done.** Verified on kind, single node. | [infra/k8s](../infra/k8s/README.md) |
| LM-046 to LM-050 | Contract CI, immutable images, hosted staging, auto-deploy and rollback, hosted smoke suite | **Done** | [staging runbook](deployment/staging.md) |
| LM-051 | Public landing page and guest demo | **Done** | [web](web.md) |
| LM-052 | Passwordless email sign-in | **Done.** Local Compose and staging (emails go to a Mailpit demo inbox, never to real mailboxes). | [authentication](authentication.md), [sign-in demo](runbooks/signin-demo.md) |
| LM-053 | Operational and workflow alerting | **Done** (#122); the staging email drill has not been run | [alerts](runbooks/alerts.md) |
| LM-058 | Failure scenario lab on staging (duplicate, reorder, 2PC and Saga balance races, Coordinator failover with fencing) | **Done** (#138, #139) | [web](web.md#failure-scenario-lab-lm-058) |
| LM-059 | Grafana and Jaeger on staging behind a viewer login | **Done** (#136) | [staging §18](deployment/staging.md#18-grafana-and-jaeger) |
| LM-055 | IBM Instana observability (extra credit) | **Not done.** The Instana free trial could not be provisioned: IBM showed a provisioning error. Tracing uses OpenTelemetry and Jaeger instead. | [tracing](tracing.md) |

### Delivery (phase 8)

| Issue | Deliverable | Status |
|---|---|---|
| LM-042 | Security configuration and safeguards | Done ([security](security.md)) |
| LM-043 | Technical documentation and runbook | Done |
| LM-044 | Demo script and presentation | Done ([demo script](demo/LM-044-demo-script.md)); video recording pending |
| LM-054 | IEEE-format report | Done ([report](../report/README.md), `make report`); team review before submission pending |

## Experiment limitations

From [the LM-037 analysis](experiments/lm037/analysis.md#exclusions-and-limitations):

- **Small scale.** 5 users (20 in contention), 30-second runs, 3 trials per
  cell, and one Docker host. The results compare behaviour; they do not
  measure capacity.
- **Saga participant failures were not tested.** The harness faults Docker
  Compose services, and the Saga workers run on the host. So
  `coordinator-kill`, `wallet-pause` and `catalog-stop` take away a 2PC
  participant but only the Saga HTTP API. Those rows are not a like-for-like
  comparison. Only `kafka-kill` hits both modes the same way.
- **Offered load differs in the contention scenarios.** Saga answers with a
  fast `202`, so the same closed-loop users send it 3 to 4 times as many
  requests. Its latency there is mostly queueing.
- **Retries never fired.** `retries` is 0 in every Saga cell, because no
  handler failed. The retry path is tested by unit and integration tests,
  not by the experiments.
- **Duplicate and reorder faults.** These show only that the outcome did not
  change. The harness does not count how many duplicates were dropped.

## Protocol and correctness limitations

Details and file references are in the
[architecture overview](architecture/overview.md#where-the-code-differs-from-adr-001).

- **2PC blocks while a participant is prepared.** A prepared participant
  holds its locks until the Coordinator's decision arrives. It never
  decides on its own. This is the classic 2PC trade-off, and the
  `Stuck2PCTransaction` alert watches for it.
- **2PC is not synchronous for the client.** `POST /v1/redemptions` returns
  `202`, and the recovery loop runs the protocol within about 5 s, so
  clients poll. Only local and test environments can run it immediately
  (`execute-2pc`).
- **Saga has no timeout detector.** A step that never gets a result stays in
  `DEDUCTING_POINTS` or `RESERVING_INVENTORY`. Nothing compensates it
  automatically.
- **A rejected compensation parks the saga in `COMPENSATING`.** This applies
  to any reason other than a stale fencing token. There is no operator
  endpoint to re-drive it. The `SagaCompensationBacklog` alert reports it.
- **Dead-lettered messages are not replayed automatically.** `ledgermesh-dlq`
  lists them, and an operator decides what to do.
- **Fencing is the standard downstream kind.** A participant rejects an old
  token only after it has seen a newer one. The Coordinator's own database
  writes are not fenced ([fencing](fencing.md)).
- **Leadership edge cases found in LM-040.** A reconnected Coordinator can
  block on dead database connections, and a cut-off leader's advisory lock
  lingers until PostgreSQL notices
  ([leadership](leadership.md#lm-040-minority-partition-test)).
- **One audit event was lost once in Kubernetes.** It happened after a Kafka
  pod restart, with an `OutOfOrderSequenceNumber` on the first send. It was
  not reproduced, and the business outcome was correct
  ([k8s limits](../infra/k8s/README.md#limits)).

## Environment limitations

| Topic | Limitation | Details |
|---|---|---|
| Leadership | Local Compose runs a three-member etcd cluster. Staging runs two Coordinators with leadership on, but over a single etcd node, so it shows failover between Coordinators, not etcd fault tolerance. Kubernetes runs one Coordinator with leadership off (token 0). | [overview](architecture/overview.md#leadership-and-fencing), [staging](deployment/staging.md) |
| Identity | Runs in local Compose and staging; Kubernetes does not deploy it. On staging its routes are reachable only through the web app, and its emails go to the Mailpit demo inbox. The guest demo does not need it. It does not use the shared safeguards (open `/docs`, no `/metrics`, no dev-password check). | [api-and-events](api-and-events.md#identity) |
| Staging availability | One VM in one zone. Deploys are not zero-downtime, and rollbacks never migrate down. The `sslip.io` DNS name is a third-party service. | [staging §16](deployment/staging.md#16-known-limitations) |
| Staging observability | Grafana and Jaeger run on staging behind one shared viewer login. Jaeger keeps traces in memory only (gone after a restart). There is no central log store. Alerts go by email only, and the email drill has not been run on the VM. | [alerts](runbooks/alerts.md#limitations) |
| Kubernetes | Single node and single replica, with no Ingress and no NetworkPolicy. Readiness checks only that the process is up. | [k8s limits](../infra/k8s/README.md#limits) |
| Security | Participant and service-to-service routes rely on network placement. Kafka is PLAINTEXT. The Compose databases publish host ports. | [security](security.md#known-limitations) |
| Guest demo | Guest sessions and rate limits live in the web app's memory (one process). The raw public API is not held to the demo's limits. | [web](web.md#guest-demo) |

## Documentation gaps

- `libs/contracts/openapi/coordinator.v1.yaml` still lists
  `POST /internal/v1/redemptions/{id}/transitions`, which the code does not
  have. Removing it is a contract change, so it needs its own PR
  ([reference](api-and-events.md#known-contract-gaps)).
- ADR-001 was not rewritten to match the code. The differences are listed in
  the [architecture overview](architecture/overview.md#where-the-code-differs-from-adr-001).
