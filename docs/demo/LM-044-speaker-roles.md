# LM-044 Speaker Roles

## Member 1 — Shailen

Shailen opens `https://34-83-5-88.sslip.io`, introduces the business problem, explains the independent Coordinator, Wallet, Catalog, and Audit Ledger services, and runs the public guest Saga redemption.

Handoff:

> Sonali will now demonstrate the same guest workflow using Two-Phase Commit and compare the two protocols.

## Member 2 — Sonali

Sonali runs the public guest 2PC redemption, shows the `COMMITTED` result, and explains `REQUESTED → PREPARING → COMMIT_DECIDED → COMMITTED`, prepared-lock blocking, Saga's asynchronous workflow, and compensation.

Handoff:

> Shirisha will now show failure recovery, duplicate and out-of-order delivery, contention, and correctness evidence.

## Member 3 — Shirisha

Shirisha presents the etcd failover evidence, retained duplicate and reorder runs, both 2PC and Saga balance-race runs, and the invariant-check result. Shirisha explains that contention intentionally exhausts shared resources and that correctness is judged by invariants and terminal states.

Handoff:

> Deven will close by connecting the observed behavior to the architecture, observability, security, and protocol trade-offs.

## Member 4 — Deven

Deven explains FastAPI, per-service PostgreSQL, Kafka, etcd leadership and fencing, 2PC, Saga compensation, OpenTelemetry, Prometheus, Grafana, and Jaeger. Deven discusses security hardening and gives the final 2PC-versus-Saga conclusion.

## Deployment clarification

The hosted application and guest demo are public at:

```text
https://34-83-5-88.sslip.io
```

The public guest UI and the failure lab (`/lab`) are the primary presentation path. Localhost is backup-only. Grafana (`/grafana/`) and Jaeger (`/jaeger/`) also run on staging behind the team's viewer login; the committed screenshots are backup evidence.

## Local backup responsibilities

If staging is unavailable, the operator starts `make infra-up` (which already runs the APIs), seeds the data, creates the Kafka topics, and starts the Saga workers, the audit consumer and `make metrics-invariants` in separate terminals, as in the [demo script](LM-044-demo-script.md#local-backup-setup). No foreground worker command should prevent the remaining services from starting.
