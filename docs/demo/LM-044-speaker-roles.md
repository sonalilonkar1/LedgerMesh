# LM-044 Speaker Roles

Replace the placeholders with the four team members' names before merging. Handoff order is Member 1 → Member 2 → Member 3 → Member 4.

| Handoff | Presenter | Responsibility | Evidence |
|---|---|---|---|
| 1 | Member 1 — [Name] | Architecture, correctness, and 2PC/Saga explanation | Architecture narrative |
| 2 | Member 2 — [Name] | Local startup, UI, normal 2PC, and normal Saga | Transaction IDs and terminal states |
| 3 | Member 3 — [Name] | Duplicate, reorder, 2PC race, Saga race, and etcd failover | Harness run IDs and logs |
| 4 | Member 4 — [Name] | Metrics, Jaeger, audit events, invariants, limitations, and backup evidence | Dashboards, trace, and evidence index |

## Member 1 — architecture and correctness

Explain the Coordinator, Wallet, Catalog, Audit Ledger, Kafka, PostgreSQL, etcd, and observability boundaries. Explain that business rejection is not automatically a correctness failure: correctness requires no invariant violations, no conflicting terminal outcomes, and no unresolved transaction after settlement.

Explain that 2PC provides a durable all-or-nothing decision but can block while participants are prepared. Saga is asynchronous and may compensate completed steps when a later step fails.

Handoff: “Member 2 will show the same redemption workflow operating normally in both coordination modes.”

## Member 2 — startup and normal operation

Keep the service terminals open and follow Sections 1, 3, and 4 of LM-044-demo-script.md. Show the local UI at http://localhost:8080, then a normal 2PC redemption and a normal Saga redemption with different idempotency keys. Show each transaction ID, terminal state, and transition history.

Do not run a resetting load scenario after creating these transactions. The default harness reset deletes database data.

Handoff: “Member 3 will introduce duplicate, reordered, concurrent, and failure conditions and verify that the system remains correct.”

## Member 3 — faults and contention

Use the module form consistently:

    LEDGERMESH_ENV=local uv run python -m tests.load.run

Demonstrate duplicate Saga result delivery, out-of-order Saga command delivery, balance-race in both two_phase_commit and saga modes with --users 20, and make etcd-minority-smoke.

Save every run under the evidence directory and record its run ID. After every scenario, wait for a fresh invariant result and require zero violations. Race scenarios intentionally compete for one balance/resource, so rejected business outcomes are expected; all work must still settle correctly.

Handoff: “Member 4 will verify the results through metrics, traces, audit events, and the correctness exporter.”

## Member 4 — observability and conclusions

Open Grafana at http://localhost:3000, Prometheus at http://localhost:9090, and Jaeger at http://localhost:16686. Show Coordinator metrics, the Jaeger trace, audit events, fresh ledgermesh_invariant_check_up 1.0, ledgermesh_invariant_violations 0.0, and saved run IDs.

Explain that fault injection is local, hosted staging is health-check-only until its UI route is fixed, contention latency is not an apples-to-apples comparison because 2PC and Saga create different offered loads, and the experiments are preliminary single-host measurements.

Close with the measured conclusion: 2PC is preferred when a durable coordinated decision and explicit blocking matter; Saga is preferred when asynchronous progress and compensation are acceptable. The choice depends on workload, correctness, and recovery behavior—not business-success rate alone.

## Final rehearsal

Run the exact final demo script before updating the PR:

    bash -n infra/scripts/etcd-minority-smoke.sh
    git diff --check
    make infra-smoke
    make metrics-invariants
    uv run pytest tests/integration/test_2pc_competing.py -q
    uv run pytest tests/integration/test_saga_competing.py -q
    make etcd-minority-smoke
