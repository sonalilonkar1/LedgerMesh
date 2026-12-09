# LedgerMesh documentation

Start with the [README quickstart](../README.md#quickstart). It takes a new
clone to a running stack and a finished 2PC and Saga redemption in about ten
minutes. Then use this index.

## Understand the system

| Page | What it covers |
|---|---|
| [Project proposal](../Project_Proposal.md) | Motivation, scope, planned experiments |
| [ADR-001: architecture and correctness](architecture/ADR-001-ledgermesh-architecture-and-correctness.md) | Service boundaries, state models, message rules, invariants INV-01 to INV-06 |
| [Architecture overview](architecture/overview.md) | Component diagram, state machines, and sequence diagrams for 2PC (happy path, abort, recovery), Saga (happy path, compensation), retries and leadership, as built; where the code differs from ADR-001 |
| [API and event reference](api-and-events.md) | Every route and port, the staging gateway allowlist, Kafka topics, the event envelope and types, retry settings |
| [Database guide](database.md) | Schemas, safety constraints, migrations, seed data, prepared transactions |
| [Leadership](leadership.md) and [fencing](fencing.md) | etcd leader lease (LM-038), fencing tokens (LM-039), minority partition test (LM-040) |
| [Web interface](web.md) | Landing page, guest demo, failure scenario lab (LM-058), sign-in pages, developer console |
| [Authentication](authentication.md) | Passwordless sign-in (LM-052) |

## Build, test and run

| Page | What it covers |
|---|---|
| [Local development](development.md) | Running services on the host, tests per service |
| [Local infrastructure](../infra/README.md) | Compose stack, ports, volumes, prepared-transaction operations |
| [Integration and invariant tests](../tests/README.md) | 2PC/Saga integration, competing redemptions, invariant checker |
| [Contracts](../libs/contracts/README.md) | OpenAPI and event schemas, compatibility checks |
| [Service images](../infra/IMAGES.md) | Immutable images on GHCR |
| [Kubernetes](../infra/k8s/README.md) | Running everything on kind (LM-041) |
| [Contributing](../CONTRIBUTING.md) | Branches, commits, reviews |

## Experiments

| Page | What it covers |
|---|---|
| [How to reproduce the experiments](experiments/README.md) | Harness, matrix, analysis: commands and expected output |
| [LM-036 results](experiments/lm036/README.md) | The published 48-trial result set |
| [LM-037 analysis](experiments/lm037/analysis.md) | Comparison table, charts, conclusions, recommendations |
| [Project report (PDF)](../report/ledgermesh-report.pdf) | The final IEEE-format report (LM-054); sources and build in [report/](../report/README.md) |

## Final demonstration

- [LM-044 demo script](demo/LM-044-demo-script.md)
- [LM-044 rehearsal checklist](demo/LM-044-rehearsal-checklist.md)
- [LM-044 speaker roles](demo/LM-044-speaker-roles.md)
- [LM-044 backup evidence](demo/LM-044-backup-evidence.md)
- Hosted failure lab: https://34-83-5-88.sslip.io/lab (starting a run needs the team's access code)

## Operate

| Page | What it covers |
|---|---|
| [Operations runbook](runbooks/README.md) | Troubleshooting and recovery, by symptom |
| [Alert runbook](runbooks/alerts.md) | Every alert: meaning, owner, triage, silencing, drill |
| [Sign-in demo runbook](runbooks/signin-demo.md) | Showing passwordless sign-in on staging with the demo inbox |
| [Hosted staging](deployment/staging.md) and [ADR-002](architecture/ADR-002-hosted-staging.md) | Provisioning, auto-deploy and rollback, two Coordinators with etcd, the failure lab, Grafana and Jaeger, logs, backup, disaster recovery, secrets |
| [Hosted smoke suite](../tests/hosted/README.md) | End-to-end checks of a deployed environment |
| [Security](security.md) | `LEDGERMESH_ENV`, route protection, scans |
| [Logging](logging.md), [metrics](metrics.md), [tracing](tracing.md) | Structured logs, Prometheus and Grafana, OpenTelemetry and Jaeger |

## Status

[Known limitations and stretch status](limitations.md): what is done, what is
not, and what LedgerMesh does not do.
