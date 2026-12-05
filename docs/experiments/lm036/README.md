# LM-036 results: 2PC versus Saga (preliminary)

**Preliminary.** 3 trials per cell, 5 virtual users (20 in the contention scenarios, which set their own), 30-second runs, one machine with every service on one Docker host. It compares how the two protocols behave under the same load and faults. It is not a capacity or latency benchmark. Definitions of every column and status are in [`tests/experiments/README.md`](../../../tests/experiments/README.md).

## What is here

| Directory | Run | Contents |
|---|---|---|
| [`full-run/`](full-run/) | the whole matrix (9 configurations, 45 trials), commit `2c7e128`, 60 s settle limit | `summary.json`, `manifest.json`, `results.csv` |
| [`last-unit-race-rerun/`](last-unit-race-rerun/) | `--only last-unit-race` (6 trials), commit `8eaa5b9`, 180 s settle limit for that configuration | same three files |

The table below uses `full-run` for every cell except `last-unit-race`, which comes from the re-run. In `full-run`, 2 of the 3 `last-unit-race` Saga trials did not settle within 60 s and are invalid; they are kept in that run's files and not edited. Rows are means over the valid trials of a cell.

`manifest.json` ties each trial to its run ID, source commit and exact command. The raw run directories (Locust CSVs, submissions, fault logs, both runs, 1.7 MB compressed) are not committed; `artifacts_url` in each manifest links to the archive: [lm036-raw.tgz](https://drive.google.com/file/d/1yhoojncF_gmmjHGyWO-zvUdeQwUQYLJd/view?usp=sharing).

## Results

| Configuration | Mode | Valid | Offered/s | Successes/s | Accepted | Business success | Latency s | Compensations | Outage s |
|---|---|---|---|---|---|---|---|---|---|
| baseline | 2PC | 3/3 | 2.99 | 2.92 | 1.00 | 1.00 | 0.14 | – | – |
| baseline | Saga | 3/3 | 3.29 | 3.16 | 1.00 | 0.99 | 0.79 | 0.00 | – |
| coordinator-kill | 2PC | 3/3 | 3.05 | 2.10 | 0.70 | 1.00 | 0.41 | – | 8.62 |
| coordinator-kill | Saga | 3/3 | 3.29 | 2.27 | 0.72 | 1.00 | 1.28 | 0.00 | 8.12 |
| wallet-pause | 2PC | 3/3 | 2.60 | 2.40 | 1.00 | 0.94 | 0.43 | – | 5.55 |
| wallet-pause | Saga | 3/3 | 3.15 | 3.00 | 1.00 | 0.99 | 1.00 | 0.00 | 5.59 |
| catalog-stop | 2PC | 3/3 | 3.08 | 2.15 | 1.00 | 0.72 | 2.14 | – | 8.53 |
| catalog-stop | Saga | 3/3 | 3.25 | 3.15 | 1.00 | 1.00 | 2.14 | 0.00 | 8.44 |
| kafka-kill | Saga | 3/3 | 3.15 | 2.89 | 1.00 | 1.00 | 8.60 | 0.00 | 20.67 |
| balance-race | 2PC | 3/3 | 16.83 | 0.03 | 1.00 | 0.00 | 1.16 | – | – |
| balance-race | Saga | 3/3 | 73.11 | 0.01 | 1.00 | 0.00 | 32.67 | 0.00 | – |
| last-unit-race | 2PC | 3/3 | 18.43 | 0.03 | 1.00 | 0.00 | 1.06 | – | – |
| last-unit-race | Saga | 3/3 | 88.11 | 0.01 | 1.00 | 0.00 | 42.85 | 72.00 | – |
| duplicate-results | Saga | 3/3 | 3.29 | 3.14 | 1.00 | 0.99 | 0.83 | 0.00 | – |
| reorder-commands | Saga | 3/3 | 3.24 | 3.11 | 1.00 | 0.99 | 0.87 | 0.00 | – |

`Accepted` is `accepted / attempted`; `Business success` is `successful / accepted`. The CSVs also carry the retry and 2PC lock-holding (`blocking_seconds_avg`) columns, the per-metric status columns and the stock-cap flags.

## How to read it

- **The Saga rows for `coordinator-kill`, `wallet-pause` and `catalog-stop` are API outages, not participant failures.** The harness injects faults into Docker Compose services, which are the HTTP APIs. In Saga mode the participants are separate worker processes (`wallet-saga`, `catalog-saga`, `coordinator-saga`) that run on the host and are never faulted. So in 2PC these faults take away a participant in the middle of a transaction, while in Saga they only make the API unreachable, and the Saga rows stay close to the baseline (for example 3.00 successes/s for `wallet-pause` against 3.16 for the baseline). Do not read those rows as "Saga tolerates a participant outage better". Only `kafka-kill` hits infrastructure that both modes share. A comparison of participant failures needs faults on the Saga workers, which the harness does not do yet.
- **`retries` is 0 in every Saga cell, including `kafka-kill`.** The counter (`ledgermesh_retries_total`) counts only handler failures that are routed to the retry topics. A Kafka outage makes the publishers and consumers wait, and the API-only faults above never make a handler fail, so none of them increments it. Zero here means "no handler failed", not "retries were not measured" (the status column is `ok`).
- **Saga hits the stock cap in several cells** (`stock_limit_reached` in the CSV): the seed data allows 100 successful redemptions, so once it is reached further requests are rejected and throughput measures the cap, not the protocol. This is also why Saga's business success reads 0.99 against 2PC's 1.00 in some baseline rows (`{"COMPLETED": 100, "FAILED": 2}`). Compare the 2PC and Saga rows of a cell, not the absolute numbers.
- **The offered load differs between modes in the contention scenarios.** The users are closed-loop, and Saga answers each request with a fast `202`, so the same 20 users offer about 2,300 to 2,700 requests in `last-unit-race` against 500 to 600 for 2PC, roughly 5 times as many. The Saga latency there is mostly queueing from that load, so these rows are not a like-for-like latency comparison.
- **The contention scenarios have almost no successes by design** (one redemption can win the balance or the last unit). Their numbers describe how each protocol handles the losers, not throughput.
- **Saga is slower to finish the losers.** In `last-unit-race`, 2PC aborts the losers in about 1 s, while Saga takes 36 to 56 s on average and 68 to 106 s to drain after the load stops (hence the 180 s limit). Saga accepts and compensates every loser (62 to 87 compensations per trial, all measured `ok`), and 2PC rejects them at prepare time. The Saga workers could not keep up with about 2,700 offered requests, so the latency there reflects queueing. With the 60 s settle limit of the full run, only 1 of the 3 Saga trials settled in time (the other 2 are kept as invalid in `full-run/`), so how long Saga takes to drain is itself a result.
- **`coordinator-kill` accepted rates** (0.70, 0.72) fall because requests during the 5 s outage failed to connect; the redemptions that were accepted all reached a terminal state, and no invariant was violated in any valid trial.
- **`duplicate-results` and `reorder-commands`** produced the same outcomes as the baseline: the duplicated and reordered messages were absorbed. The harness does not count how many were dropped, so these rows show the absence of an effect only.
- `lower_bound` statuses appear only where a process restarted (`coordinator-kill` latency, and 2PC blocking in `catalog-stop`).

## Known issues in how these were produced

- **An earlier full run was discarded.** The first run of the matrix left 11 invalid trials: the wallet Saga worker wedged when a schema reset queued `DROP TABLE` behind its open transactions, because its fencing check blocked the event loop. The Saga workers for the published runs include the fix (the fencing check runs off the event loop). The manifests record the runner commit, not the workers', so the worker revision is recorded here: the Saga workers ran commit `1fbbe6a` (PR #123), which is on `main` as merge commit `e6f7c92`. The runs were made before the merge, from that commit in a separate worktree, so they are reproducible from `main`.
- Both runs used the local databases, reset between trials, with the audit consumer restarted and its Kafka group moved to the latest offset beforehand, because it had been down during the failed run.
