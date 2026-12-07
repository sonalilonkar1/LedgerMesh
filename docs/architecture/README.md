# Architecture documentation

Architecture decision records, service-boundary diagrams, state machines, and protocol decisions
belong in this directory.

Use sequential ADR names such as:

```text
ADR-001-ledgermesh-architecture-and-correctness.md
ADR-002-event-contract-versioning.md
```

## Records

- [ADR-001: Architecture Decisions and Correctness Invariants](ADR-001-ledgermesh-architecture-and-correctness.md)
- [ADR-002: Hosted staging environment](ADR-002-hosted-staging.md) (LM-048)

## Diagrams

- [Architecture overview and sequence diagrams](overview.md) (LM-043): components, state machines, 2PC and Saga flows, recovery and leadership as implemented, and where the code differs from ADR-001
