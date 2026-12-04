# LM-036 controlled 2PC versus Saga experiments

LM-036 runs the approved experiment matrix repeatedly and produces a comparable
CSV/JSON result set. It is intentionally a thin layer over the LM-035 harness:
each individual trial still performs the local reset, fault injection and
cleanup, settlement, and LM-031 invariant check.

## Prerequisites

LM-035 (#85) must be merged or checked out in the working tree because this
runner imports `tests.load.run`. LM-033 and LM-034 are also expected on `main`.

Start the stack before the matrix. Saga trials additionally need the topic
initializer and all three Saga workers:

```bash
make infra-up
uv run ledgermesh-topics
make run-coordinator-saga
make run-wallet-saga
make run-catalog-saga
```

Run the matrix from the repository root:

```bash
LEDGERMESH_ENV=local uv run python -m tests.experiments.run_matrix
```

The default matrix has three trials for every listed configuration and mode.
Edit `matrix.json` when the team approves a different fault set. Keep at least
three trials per configuration and list Kafka-only faults under `"modes":
["saga"]` unless the fault is applicable to both protocols.

Results are written below `artifacts/experiments/<UTC-run>/`:

- `results.csv`: one row per trial, suitable for the LM-037 analysis;
- `results.json`: detailed trial values and invariant results;
- `summary.json`: overall validity and invalid trials;
- each trial directory: the original LM-035 `run.json`, Locust CSVs, submissions,
  and fault timing records.

Metrics recorded per trial include successful throughput, accepted-request
availability, average end-to-end terminal latency, fault recovery time,
prepared-transaction blocking time, retry count, compensation count, terminal
outcomes, unresolved transactions, and invariant violations. Metrics are sampled
before and after each trial from the shared LM-034 Prometheus endpoints.

Every trial is invalid if the LM-035 run fails, a transaction remains unresolved,
or the invariant checker reports a violation. Do not manually edit a failed
result into a passing one; fix the environment or rerun the affected trial.
