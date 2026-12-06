# LM-036 controlled 2PC versus Saga experiments

LM-036 runs a fixed experiment matrix repeatedly and produces comparable CSV and JSON results. It is a thin layer over the [LM-035 harness](../load/README.md): each trial still resets the local databases, injects and cleans up its faults, settles every redemption and runs the invariant checker. This runner adds repetition, metric snapshots and aggregation.

**These are preliminary results.** The committed matrix uses 5 virtual users, 30-second runs and 3 trials per cell, on one machine, with every service sharing one Docker host. It compares how the two protocols behave under the same load and faults. It is not a capacity or latency benchmark, and `summary.json` and `manifest.json` carry that label.

## Run it

Start the local stack and the Saga workers first (the LM-035 harness checks them and says what is missing):

```bash
make infra-up
uv run ledgermesh-topics
make run-coordinator-saga
make run-wallet-saga
make run-catalog-saga
make run-audit-consumer
```

```bash
LEDGERMESH_ENV=local uv run python -m tests.experiments.run_matrix \
  [--config tests/experiments/matrix.json] [--out artifacts/experiments] \
  [--only <configuration> ...] [--artifacts-url <durable link to the uploaded raw runs>]
```

`--only` runs just the named configurations, for example to re-run one cell; `manifest.json` then records `partial: true` and which configurations ran.

`LEDGERMESH_ENV=local` (or `test`) is required: every trial resets the databases, so the runner refuses to start without it, and the harness applies the same check to each trial.

The Saga workers' metrics ports come from the harness (`tests.load.run.saga_worker_ports()`), so a `<SERVICE>_METRICS_PORT` override such as `WALLET_METRICS_PORT=19101` applies here too.

## The matrix

`matrix.json` lists configurations. Each has a name, the modes it runs in, and optionally:

| Field | Meaning |
|---|---|
| `faults` | LM-035 faults (`kill:coordinator@10s+5s`). They act on Docker Compose services, which are the HTTP APIs; the Saga workers run on the host and are not faulted, so a Saga trial under `kill:coordinator`, `pause:wallet` or `stop:catalog` loses only the API (`kafka` is shared by both modes). Event faults (`duplicate:`, `reorder:`) are validated at load time and need `"modes": ["saga"]` only |
| `scenario` | an LM-035 contention preset (`balance-race`, `last-unit-race`). It supplies its own user, reward, user count and think time, so the matrix defaults are not passed |
| `users`, `think_time` | override the preset or the matrix default for this configuration |
| `settle_timeout` | how long to wait for this configuration's accepted transactions to settle, instead of the matrix default. `last-unit-race` offers thousands of requests and the Saga workers need about 70 s to drain them. A trial still unsettled at the limit is invalid |
| `expect_nonzero` | counters (`compensations`, `retries`) that must read above zero in the modes where they apply. A trial fails if one reads zero or could not be measured |

`last-unit-race` expects compensations in Saga: every redemption that loses the last unit ends `COMPENSATED`, so a zero there means the metric is not being collected, not that nothing happened. Keep at least three trials per configuration.

## What is measured

| Column | Definition |
|---|---|
| `attempted` | requests the load sent |
| `accepted` | requests whose creation succeeded (including ones recovered after an unclear response) |
| `acceptance_rate` | `accepted / attempted`: how often the system took a request. This is what the old `availability` column meant |
| `successful` | redemptions that ended `COMMITTED` (2PC) or `COMPLETED` (Saga) |
| `business_success_rate` | `successful / accepted`: of the requests taken, how many succeeded. Rejections for lack of points or stock lower it without being failures |
| `offered_per_second` | `attempted / load_seconds` |
| `throughput_success_per_second` | `successful / window_seconds` |
| `load_seconds`, `settle_seconds`, `window_seconds` | `started_at` to `finished_at` (load), `finished_at` to `settled_at` (waiting for every accepted transaction to settle and the invariants to run), and their sum. Successes can finish while settling, so throughput uses the whole window. `window_basis` is `load_only` for an older `run.json` without `settled_at` |
| `latency_seconds_avg` | mean of `ledgermesh_redemption_duration_seconds` (request to terminal state) over the trial |
| `blocking_seconds_avg` | 2PC only: mean of `ledgermesh_2pc_prepared_hold_seconds`, how long a prepared transaction held its locks |
| `retries`, `compensations` | Saga only: increase of `ledgermesh_retries_total` and `ledgermesh_compensations_total` |
| `outage_seconds_avg` | per restart-type fault: the inject command was issued until the service answered `/health` (or Docker reported Kafka healthy) again. It includes the injected outage, the cleanup command and the restart |
| `time_to_healthy_seconds_avg` | per restart-type fault: the cleanup command returned until the service was ready. It excludes the injected outage. The old `recovery_seconds_avg` meant this |
| `stock_limit`, `stock_limit_reached` | the seed data allows at most this many successful redemptions (100 for the default reward). Once reached, further requests are rejected and throughput measures the cap, not the protocol. `warning_count` counts the harness warnings (for example every possible success was submitted before the first fault) kept in `results.json` |
| `outcomes` | final outcome counts, for example `{"COMPLETED": 1, "COMPENSATED": 19}` |

### Measurement status

Every metric that can be missing has a status column next to it. A blank or 0 never stands for "could not measure".

| Status | Meaning |
|---|---|
| `ok` | every endpoint answered before and after, and no counter went down |
| `lower_bound` | a process restarted (a counter went down, or a series disappeared). The value counts only what happened since, so the true figure is at least this |
| `partial(missing=…)` | some endpoints did not answer. The value covers the rest |
| `unmeasured` | no endpoint answered, or the observations were lost |
| `no_observations` | the scrape worked and nothing was recorded (latency only) |
| `not_applicable` | the metric does not exist in this mode (retries in 2PC, blocking in Saga, outage when nothing restarts) |

`valid` means the harness checks passed: the run finished, nothing stayed unresolved, no invariant was violated. It says nothing about metric collection, so read the status columns too.

Metrics are read per endpoint from `/metrics` (the four APIs, and the three Saga workers in Saga mode) and compared sample by sample, using exact names (`…_total`, `…_sum`, `…_count`), never name prefixes. A counter that goes down is treated as a restart, the same rule as Prometheus `increase()`.

## Combining runs

A cell that needs another attempt (an invalid trial, or a changed setting) is re-run with `--only`. To publish one final result set instead of several summaries, combine the runs:

```bash
uv run python -m tests.experiments.consolidate \
  --base artifacts/experiments/<full run> \
  --replace artifacts/experiments/<re-run> [--replace ...] \
  --out docs/experiments/lm036 [--artifacts-url <link>]
```

Each `--replace` run takes over the cells (configuration and mode) it contains, and must have as many trials per cell as the base. The replaced trials are not in the results; `manifest.json` lists them under `superseded` with their run IDs and problems, and lists every source run with its commit and matrix file hash. No row is edited: each keeps its values and gets a `source_run` column.

## Outputs

Results go to `artifacts/experiments/<UTC-run>/`:

| File | Contents |
|---|---|
| `results.csv`, `results.json` | one row per trial, for the LM-037 analysis |
| `summary.json` | validity, invalid trials, and per cell (configuration and mode) the mean, min, max, sample standard deviation and `n` for each metric. `n` is how many of the trials measured it |
| `manifest.json` | for each trial: run ID, source commit, the exact harness command, exit code and run directory (relative to the output directory); the matrix file's SHA-256 and settings; whether the working tree had uncommitted changes; and `artifacts_url` |
| `<configuration>/<mode>/trial-NN/<run id>/` | the raw LM-035 run: `run.json`, Locust CSVs, submissions, `faults.jsonl` |

The raw directories are large and are not committed. Upload them (a release asset or a workflow artifact) and pass the link with `--artifacts-url`, so the committed `manifest.json` points at them. The summary of a published run goes under [`docs/experiments/`](../../docs/experiments/).

A trial is invalid if the LM-035 run fails, a transaction stays unresolved, an invariant is violated, a configuration's `expect_nonzero` counter is zero, or the harness produces no `run.json` (this is one invalid trial, not the end of the matrix). Do not edit a failed result into a passing one: fix the environment and rerun the trial.
