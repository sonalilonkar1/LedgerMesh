# LM-036 results: 2PC versus Saga (preliminary)

**Preliminary.** 3 trials per cell, 5 virtual users (20 in the contention scenarios, which set their own), 30-second runs, one machine with every service on one Docker host. It compares how the two protocols behave under the same load and faults. It is not a capacity or latency benchmark. Definitions of every column and status are in [`tests/experiments/README.md`](../../../tests/experiments/README.md).

## What is here

One consolidated result set: 48 trials (16 cells of 3), all valid.

| File | Contents |
|---|---|
| `results.csv`, `results.json` | one row per trial, with `source_run` (which run produced it) and a `run_dir` that starts with that run's directory |
| `summary.json` | validity and, per cell, the mean, min, max, standard deviation and `n` of each metric |
| `manifest.json` | every source run (commit, matrix file hash, cells), every trial's run ID and command, and `superseded`: the trials that were replaced and why |

The set was assembled with `tests/experiments/consolidate.py` from three runs, each made on a clean checkout (`uncommitted_changes: false`), with the runner, the three Saga workers and the audit consumer started from that same checkout:

| Run | Commit | Cells it supplies |
|---|---|---|
| `20261206T041027Z` | `d5484ba` | the full matrix; 12 cells are used as run |
| `20261206T045049Z` | `018b446` | `balance-race` (both modes), re-run because 1 of 3 Saga trials had not settled within 60 s |
| `20261206T053322Z` | `003b803` | `coordinator-kill` (both modes), re-run after the Saga refund fix, see below |

The 12 trials these re-runs replaced stay in `manifest.json` under `superseded`, with their run IDs and problems: 3 were invalid (2 `coordinator-kill` Saga trials stuck in `COMPENSATING`, 1 `balance-race` Saga trial still draining at 60 s) and 9 were valid trials of the same cells that are replaced together with them. Nothing was edited.

The raw run directories (Locust CSVs, submissions, fault logs) are not committed. They are in one archive, [`lm036-raw.tgz`](https://drive.google.com/file/d/1L1EZ7spfOB_ysR5w8it3k7xa4UvPhTAl/view?usp=sharing), which holds the three run directories above; it is also recorded as `artifacts_url` in `manifest.json`. Each row's `run_dir` starts with the directory it lives in.

## Results

| Configuration | Mode | Valid | Offered/s | Successes/s | Accepted | Business success | Latency s | Compensations | Outage s |
|---|---|---|---|---|---|---|---|---|---|
| baseline | 2PC | 3/3 | 3.10 | 3.05 | 1.00 | 1.00 | 0.10 | – | – |
| baseline | Saga | 3/3 | 3.25 | 3.14 | 1.00 | 1.00 | 0.76 | 0.00 | – |
| coordinator-kill | 2PC | 3/3 | 3.02 | 2.11 | 0.71 | 1.00 | 0.33 | – | 8.52 |
| coordinator-kill | Saga | 3/3 | 3.19 | 2.24 | 0.72 | 1.00 | 1.06 | 0.00 | 9.00 |
| wallet-pause | 2PC | 3/3 | 2.74 | 2.54 | 1.00 | 0.94 | 0.37 | – | 5.54 |
| wallet-pause | Saga | 3/3 | 3.41 | 3.20 | 0.99 | 0.97 | 0.83 | 0.00 | 5.59 |
| catalog-stop | 2PC | 3/3 | 3.12 | 2.25 | 1.00 | 0.73 | 2.04 | – | 8.35 |
| catalog-stop | Saga | 3/3 | 3.29 | 3.17 | 1.00 | 1.00 | 2.16 | 0.00 | 8.14 |
| kafka-kill | 2PC | 3/3 | 3.06 | 3.01 | 1.00 | 1.00 | 0.12 | – | 19.81 |
| kafka-kill | Saga | 3/3 | 3.23 | 2.97 | 1.00 | 1.00 | 7.92 | 0.00 | 20.60 |
| balance-race | 2PC | 3/3 | 21.40 | 0.03 | 1.00 | 0.00 | 0.89 | – | – |
| balance-race | Saga | 3/3 | 84.97 | 0.01 | 1.00 | 0.00 | 33.76 | 0.00 | – |
| last-unit-race | 2PC | 3/3 | 19.41 | 0.03 | 1.00 | 0.00 | 2.81 | – | – |
| last-unit-race | Saga | 3/3 | 64.34 | 0.01 | 1.00 | 0.00 | 37.88 | 73.33 | – |
| duplicate-results | Saga | 3/3 | 3.35 | 3.22 | 1.00 | 0.98 | 0.82 | 0.00 | – |
| reorder-commands | Saga | 3/3 | 3.38 | 3.23 | 1.00 | 0.98 | 0.85 | 0.00 | – |

`Accepted` is `accepted / attempted`; `Business success` is `successful / accepted`. Rows are means over the 3 trials. The CSVs also carry the retry and 2PC lock-holding (`blocking_seconds_avg`) columns, the per-metric status columns and the stock-cap flags.

## What each fault hits

The harness injects faults into Docker Compose services. In 2PC those are the participants, so the fault takes a participant away in the middle of a transaction. In Saga the participants are separate worker processes that run on the host and are never faulted, so the same fault only makes the HTTP API unreachable.

| Configuration | 2PC | Saga |
|---|---|---|
| `coordinator-kill`, `wallet-pause`, `catalog-stop` | the participant (Coordinator, Wallet, Catalog) | **the HTTP API only**; the Saga worker keeps running |
| `kafka-kill` | Kafka | Kafka |
| `duplicate-results`, `reorder-commands` | not applicable | duplicated result events, reordered command events |
| `balance-race`, `last-unit-race` | contention, no fault | contention, no fault |

**The Saga rows for `coordinator-kill`, `wallet-pause` and `catalog-stop` are API-availability tests, not participant-failure tests.** Do not read them as "Saga tolerates a participant outage better". A comparison of participant failures needs faults on the Saga workers, which the harness does not do yet, so it is not covered here. Only `kafka-kill` hits infrastructure that both modes share.

## How to read it

- **`kafka-kill`:** 2PC does not use Kafka on its critical path, so its latency (0.12 s) matches the baseline (0.10 s) through a 20 s outage. Saga waits for Kafka, so its mean latency rises to 7.92 s while still completing every accepted redemption.
- **`retries` is 0 in every Saga cell.** The counter (`ledgermesh_retries_total`) counts only handler failures routed to the retry topics. A Kafka outage makes the publishers and consumers wait, and the API-only faults never make a handler fail, so none of them increments it. Zero means "no handler failed" (the status column is `ok`), not "not measured".
- **Saga hits the stock cap in several cells** (`stock_limit_reached` in the CSV): the seed data allows 100 successful redemptions, so once it is reached further requests are rejected and throughput measures the cap, not the protocol. This is also why Saga's business success can read just under 1.00 (for example `{"COMPLETED": 100, "FAILED": 2}`). Compare the 2PC and Saga rows of a cell, not the absolute numbers.
- **The contention scenarios have almost no successes by design** (one redemption can win the balance or the last unit). Their numbers describe how each protocol handles the losers, not throughput.
- **The offered load differs between modes in the contention scenarios.** The users are closed-loop, and Saga answers each request with a fast `202`, so the same 20 users offer about 1,800 to 2,900 requests per trial in Saga against about 540 to 690 in 2PC, roughly 3 to 4 times as many. The Saga latency there (34 to 38 s) is mostly queueing from that load, so these rows are not a like-for-like latency comparison.
- **Saga is slower to finish the losers.** After the load stops, the Saga workers need 64 to 73 s to drain in `last-unit-race` and 55 to 71 s in `balance-race`, against 3 to 9 s for 2PC. That is why both scenarios have a 180 s settle limit: with the default 60 s, only 1 of 3 `last-unit-race` Saga trials settled in an earlier full run. How long Saga takes to drain is itself a result. Saga compensates every loser of the last unit (68 to 77 compensations per trial, all measured `ok`); 2PC rejects them at prepare time.
- **`coordinator-kill` accepted rates** (0.71, 0.72) fall because requests during the 5 s outage failed to connect; every accepted redemption reached a terminal state and no invariant was violated.
- **`duplicate-results` and `reorder-commands`** produced the same outcomes as the baseline: the duplicated and reordered messages were absorbed. The harness does not count how many were dropped, so these rows show the absence of an effect only.
- `lower_bound` statuses appear only where a process restarted (`coordinator-kill` latency, and 2PC blocking in `catalog-stop`).

## How these were produced

- **Wallet worker fix (#123, `1fbbe6a`, on `main` as `e6f7c92`).** An early full run was discarded: the Wallet Saga worker wedged when a schema reset queued `DROP TABLE` behind its open transactions, because its fencing check blocked the event loop. Every run published here includes the fix.
- **Coordinator refund fix (#126, `bcabe18`, on `main` as `e917dd2`).** In `coordinator-kill`, the Saga worker could retry a refund hundreds of times with a stale leader term after the Coordinator API restarted, leaving a redemption in `COMPENSATING` (1 of 3 trials in the early, discarded run and 2 of 3 in the main run). The `coordinator-kill` cell comes from a re-run that includes this fix (`003b803`).
- The runs used the local databases, reset between trials. Before the main run, the audit consumer's Kafka group was moved to the latest offset because it held a backlog from the earlier, discarded runs.
