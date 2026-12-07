# Experiments: how to reproduce them (LM-043)

LedgerMesh compares 2PC and Saga under the same load and faults. There are
three layers, and each one builds on the one before:

| Layer | Issue | What it does | Guide |
|---|---|---|---|
| Harness | LM-035 | One run: load, optional faults, settle, invariant check | [tests/load/README.md](../../tests/load/README.md) |
| Matrix | LM-036 | The fixed matrix, 3 trials per cell, aggregated to CSV and JSON | [tests/experiments/README.md](../../tests/experiments/README.md), results in [lm036/](lm036/README.md) |
| Analysis | LM-037 | Comparison table, charts, conclusions and limitations | [lm037/analysis.md](lm037/analysis.md) |

The published results are **preliminary**. They come from 5 users (20 in the
contention scenarios), 30-second runs and 3 trials per cell, all on one
Docker host. They compare how the two protocols behave. They are not a
capacity benchmark.

Each run below **resets the local databases**. That is why they all refuse
to run unless `LEDGERMESH_ENV=local` (or `test`) is set.

## 0. Prepare the stack

```bash
make infra-up
uv run ledgermesh-topics          # once per fresh Kafka
# each in its own terminal (Saga mode, and audit for every mode):
make run-coordinator-saga
make run-wallet-saga
make run-catalog-saga
make run-audit-consumer
```

`ledgermesh-topics` prints one line per topic, `created` or `ok` if it already
exists, for 15 topics. Each worker logs `Setting newly assigned partitions … for group <name>`
once it has joined Kafka.

The harness checks everything first, and stops and names anything missing:

- every API answers `/health`;
- Kafka is healthy;
- in Saga mode, every worker answers on its metrics port: 9101 Wallet,
  9102 Catalog, 9103 Coordinator.

## 1. One run (LM-035)

```bash
LEDGERMESH_ENV=local uv run python -m tests.load.run --mode two_phase_commit --users 5 --run-time 15s
LEDGERMESH_ENV=local uv run python -m tests.load.run --mode saga --users 5 --run-time 15s
```

Expected output: the Locust table, then a summary like this one. This is a
real 2PC run on 2026-12-06:

```text
Sent 148 redemption requests (two_phase_commit)
Run 20261207T014326Z-two_phase_commit-u5-0a356d
Results: artifacts/load/20261207T014326Z-two_phase_commit-u5-0a356d
Resetting databases to the seed data...
Waiting up to 30s for transactions to settle...

Workload: full_2pc_execution
Requests sent, by how creation ended: {'accepted': 146, 'never_created': 2}
Final outcomes: {'COMMITTED': 100, 'ABORTED': 46}
Unresolved after 30s: {}
Invariant violations: 0
Saved run 20261207T014326Z-two_phase_commit-u5-0a356d to artifacts/load/...
```

The Saga run from the same session ended like this:

```text
Workload: saga_via_workers
Requests sent, by how creation ended: {'accepted': 181}
Final outcomes: {'COMPLETED': 100, 'FAILED': 81}
Unresolved after 30s: {}
Invariant violations: 0
```

How to read it:

- **100 successes is the seed data's cap.** `user-alice` has 10,000 points
  and `reward-coffee` costs 100, with 100 in stock, so exactly 100
  redemptions can succeed. Every later request is a correct rejection: it
  ends `ABORTED` in 2PC, and `FAILED` in Saga, where the deduction is
  rejected first. To keep
  successes coming for longer, use `--think-time 1-2`.
- **What makes a run valid.** These three lines must read as shown:
  - `Unresolved … {}`
  - `Invariant violations: 0`
  - exit status `0`

  Exit status `2` means the run cannot be trusted. The reasons are in the
  run's `run.json`.
- **`never_created`** counts requests that never got a transaction ID, for
  example because the HTTP call itself failed.

Add faults with `--fault kind:target@start+length`, for example
`--fault kill:coordinator@10s+5s`. The kinds are listed in the
[harness guide](../../tests/load/README.md#faults).

## 2. The matrix (LM-036)

```bash
make experiment-matrix
# same as: LEDGERMESH_ENV=local uv run python -m tests.experiments.run_matrix
# one cell again:  ... run_matrix --only coordinator-kill
```

`tests/experiments/matrix.json` has 9 configurations. Seven run in both modes
and two in Saga only, which makes 16 cells × 3 trials = 48 runs. Allow
well over an hour, because each trial resets, loads for 30 s and then settles
(up to 180 s in the contention cells).

- Each trial prints `=== <configuration> / <mode> / trial N ===` and then
  the run summary above.
- At the end it prints `Saved LM-036 results to artifacts/experiments/<UTC run>`.
- That directory holds `results.csv`, `results.json`, `summary.json`,
  `manifest.json`, and the raw run directories.

Expected: every trial valid (`summary.json` reports how many were valid).
When a cell has an invalid trial, re-run that cell with `--only`. Then
combine the runs:

```bash
uv run python -m tests.experiments.consolidate \
  --base artifacts/experiments/<full run> --replace artifacts/experiments/<re-run> \
  --out docs/experiments/lm036 --artifacts-url <link to the uploaded raw runs>
```

Do not commit the raw run directories. Upload them and record the link. The
published set's raw archive is linked from [lm036/README.md](lm036/README.md)
and from `manifest.json`.

## 3. The analysis (LM-037)

```bash
uv run python -m tests.experiments.analyze_results \
  --results docs/experiments/lm036/results.json \
  --summary docs/experiments/lm036/summary.json \
  --manifest docs/experiments/lm036/manifest.json \
  --out docs/experiments/lm037
```

It prints nothing on success and rewrites `analysis.md`, `analysis.csv`,
`analysis.json` and the SVG charts.

Run on the committed LM-036 data, it reproduces the committed files exactly:
`git status docs/experiments` shows no change (checked on 2026-12-06).

## Headline results

From [lm037/analysis.md](lm037/analysis.md). Read that page for every cell
and for the reasons behind each comparison label.

| Measure (2PC vs Saga) | Result |
|---|---|
| Correctness | 48 of 48 trials valid, 0 invariant violations, every transaction terminal |
| Baseline latency | 0.10 s vs 0.76 s |
| Baseline successes/s | 3.05 vs 3.14 |
| Kafka outage latency | 0.12 s vs 7.92 s (2PC does not use Kafka on its critical path) |
| Last-unit race | Saga ran 73 compensations per trial and needed 64–73 s to settle, against 4–6 s for 2PC |

**The fault rows are limited.** The participant-fault rows
(`coordinator-kill`, `wallet-pause`, `catalog-stop`) take a 2PC participant
away. In Saga they take away only the HTTP API, because the harness does not
fault the Saga workers. So those rows are labelled `not_comparable_fault_target`.
Saga participant failures were not tested ([limitations](../limitations.md)).

## Other checks

| Command | What it checks | Expected |
|---|---|---|
| `make test-2pc-integration` | LM-017 2PC integration and blocking tests on real prepared transactions | pytest passes; JSON report in `artifacts/` |
| `make infra-smoke` | Every service and database is healthy, and prepared transactions are enabled | `LedgerMesh infrastructure smoke test passed.` |
| `make etcd-smoke` | Three etcd members, one cluster | passes |
| `make etcd-minority-smoke` | LM-040: isolate the leader Coordinator; it must stop accepting work | passes ([leadership](../leadership.md#lm-040-minority-partition-test)) |
| `make metrics-invariants` | Serves the invariant checker on `:9105` | `ledgermesh_invariant_violations{invariant="INV-01"…"prepared_leak"} 0.0` |
| `LEDGERMESH_HOSTED_BASE_URL=https://34-83-5-88.sslip.io make hosted-smoke` | LM-050 end-to-end checks against staging | all pass ([tests/hosted](../../tests/hosted/README.md)) |
