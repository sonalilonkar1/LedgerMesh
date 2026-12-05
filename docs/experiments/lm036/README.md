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

- **Saga hits the stock cap in several cells** (`stock_limit_reached` in the CSV): the seed data allows 100 successful redemptions, so once it is reached further requests are rejected and throughput measures the cap, not the protocol. Compare the 2PC and Saga rows of a cell, not the absolute numbers.
- **The contention scenarios have almost no successes by design** (one redemption can win the balance or the last unit). Their numbers describe how each protocol handles the losers, not throughput.
- **Saga is slower to finish the losers.** In `last-unit-race`, 2PC aborts the losers in about 1 s, while Saga takes 36 to 56 s on average and 68 to 106 s to drain after the load stops (hence the 180 s limit). Saga accepts and compensates every loser (62 to 87 compensations per trial, all measured `ok`), and 2PC rejects them at prepare time. The Saga workers could not keep up with about 2,700 offered requests, so the latency there reflects queueing.
- **`coordinator-kill` accepted rates** (0.70, 0.72) fall because requests during the 5 s outage failed to connect; the redemptions that were accepted all reached a terminal state, and no invariant was violated in any valid trial.
- **`duplicate-results` and `reorder-commands`** produced the same outcomes as the baseline: the duplicated and reordered messages were absorbed. The harness does not count how many were dropped, so these rows show the absence of an effect only.
- `lower_bound` statuses appear only where a process restarted (`coordinator-kill` latency, and 2PC blocking in `catalog-stop`).

## Known issues in how these were produced

- **An earlier full run was discarded.** The first run of the matrix left 11 invalid trials: the wallet Saga worker wedged when a schema reset queued `DROP TABLE` behind its open transactions, because its fencing check blocked the event loop. The Saga workers for the published runs include the fix (the fencing check runs off the event loop). The manifests record the runner commit, not the workers', so the worker revision is recorded here: the fix from the `claude/nervous-joliot-a028be` investigation branch, not yet merged when these runs were made. Update this line with the merged commit.
- Both runs used the local databases, reset between trials, with the audit consumer restarted and its Kafka group moved to the latest offset beforehand, because it had been down during the failed run.
