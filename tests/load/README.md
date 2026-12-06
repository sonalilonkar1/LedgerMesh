# Load and fault-injection harness (LM-035)

Runs the same redemption workload against the Coordinator in either mode, can
break services on a schedule while it runs, and saves everything under a run ID.

## Run an experiment

Start the local stack, then run from the repository root:

```bash
make infra-up
LEDGERMESH_ENV=local uv run python -m tests.load.run --mode two_phase_commit --users 20 --run-time 30s
```

Saga mode also needs the Kafka topics (once per fresh Kafka) and the three Saga
workers, each in its own terminal. Without the topics the workers exit at startup:

```bash
uv run ledgermesh-topics
make run-coordinator-saga
make run-wallet-saga
make run-catalog-saga
LEDGERMESH_ENV=local uv run python -m tests.load.run --mode saga --users 20 --run-time 30s
```

Before anything else the run checks that every service answers `/health`, that
Kafka is healthy, and in Saga mode that each Saga worker answers on its metrics
port (Wallet 9101, Catalog 9102, Coordinator 9103, or `<SERVICE>_METRICS_PORT` if you
set it for the worker). If one is missing it stops and says which.

| Option | Meaning |
|---|---|
| `--mode` | `two_phase_commit` or `saga` |
| `--users` | Concurrent virtual users (the concurrency) |
| `--run-time` | How long to apply load, for example `30s` or `2m` |
| `--settle-timeout` | How long to wait afterwards for transactions to reach a final state (default `30s`) |
| `--think-time` | Seconds each user waits between redemptions, `min-max` (default `0.2-0.6`) |
| `--fault` | A scheduled fault, `kind:target@start+length`; repeat the option for several (see below) |
| `--lm-user`, `--lm-reward` | Who redeems what (default `user-alice`, `reward-coffee`) |
| `--no-reset` | Skip the database reset |

### The reset is destructive

Every run first resets all four databases to the seed data. The wrapper refuses
unless you set `LEDGERMESH_ENV=local` (or `test`) yourself, and it refuses if any
database URL, including a `<SERVICE>_DATABASE_URL` override, points at another
machine. Use `--no-reset` to run against whatever data is there.

It also refuses while a 2PC participant still holds a PREPARED transaction,
which a fault run can leave behind: the reset would block on its locks, and wiping
the Coordinator would erase what recovery needs. It waits up to 30 seconds for
recovery to finish them first; otherwise use `make db-prepared-list` and
`make db-prepared-clean`. The reset itself is stopped after 120 seconds and its
error output is shown.

### Workloads

- **2PC** (`full_2pc_execution`): each user creates a redemption and then calls
  the local-only `execute-2pc` endpoint.
- **Saga** (`saga_via_workers`): each user creates a redemption; the Saga workers
  take it to `COMPLETED`, `FAILED` or `COMPENSATED` through Kafka.

Both modes are settled and checked the same way, so their results are comparable.

### Exit status

`0` is a valid run and `2` means the run cannot be trusted. That happens when:

- the experiment itself went wrong: a fault could not be injected, was cut short,
  could not be cleaned up, or a service never became healthy again;
- the starting balance and stock could not be read;
- a transaction never reached a final state within `--settle-timeout`;
- the invariant checker found a violation, or could not run.

`run.json` then has `"valid": false` and lists the reasons. Request failures
caused by a fault that did run are expected and do not change the status.

### Invariant check

After settlement the run executes the LM-031 checker
(`tests/integration/invariants.py`, INV-01 to INV-07) over all four databases, as
ADR-001 §11 requires for every controlled experiment. `invariant_violations` in
`run.json` lists what it found (`null` if it could not run). Any violation makes
the run invalid even if every request looked successful.

## Faults

A fault is written `kind:target@start+length`:

```bash
LEDGERMESH_ENV=local uv run python -m tests.load.run --mode two_phase_commit \
    --users 5 --think-time 1-2 --run-time 60s \
    --fault pause:wallet@10s+5s \
    --fault kill:coordinator@25s+4s
```

Pace the load so redemptions can still succeed when a fault fires. The default
wallet and reward allow 100 successes; 20 users with the default think time use
them up in a few seconds, and every later fault only meets requests that would be
rejected anyway. Five users waiting 1 to 2 seconds keep committing for about a
minute. If every possible success was submitted before the first fault, the run
adds a warning to `warnings` in `run.json`.

`start` is measured from the moment the load begins. Cleanup always runs, even
if the run fails, is interrupted, or the injection command itself fails or times
out (the service may already have been affected). A killed or stopped service is
restarted with `docker compose up -d --no-deps`, so it comes back even while a
fault on Kafka or another dependency is still active; a cleanup that fails anyway
is retried until the 60-second recovery timeout, and then makes the run invalid.
Two faults on the same service may not overlap in the schedule. Because a command such as `stop` can run longer
than planned, the runner also allows only one fault at a time per service, from
injection until the service is healthy again; a later fault that would start
earlier than that is skipped and the run is marked invalid.

A service counts as recovered when `/health` answers again, or, for Kafka, when
Docker reports it healthy. Starting a container is not enough: Kafka took about
six seconds to become ready after `docker compose start`.

| Kind | Trigger | Cleanup | Simulates |
|---|---|---|---|
| `kill` | `docker compose kill` | `docker compose up -d --no-deps` | Crash |
| `pause` | `docker compose pause` | `docker compose unpause` | Hang, callers time out |
| `stop` | `docker compose stop` | `docker compose up -d --no-deps` | Clean shutdown |

Targets: `coordinator`, `wallet`, `catalog`, `audit-ledger`, `kafka`. The Saga
workers run on the host, not in Compose, so they are not fault targets yet.

### Duplicate and out-of-order events

Two more faults act on Kafka messages the Saga already sent instead of on a service.
They need `--mode saga`, and the worker that reads the topic must be running (for
`redemption.events` that is `make run-audit-consumer`, which the Saga preflight does
not require).

| Fault | What happens | Topics |
|---|---|---|
| `duplicate:<topic>@start+length` | the next message on the topic is published a second time | `wallet.commands`, `catalog.commands`, `wallet.results`, `catalog.results`, `redemption.events` |
| `reorder:<topic>@start+length` | the first two messages with one key are published again, the newer one first | the same topics |

```bash
uv run python -m tests.load.run --mode saga --users 4 --run-time 40s \
    --fault duplicate:wallet.commands@10s+15s \
    --fault reorder:catalog.commands@30s+15s
```

A temporary consumer with no consumer group watches the topic from the fault's start,
so it cannot disturb the workers. `length` is how long it waits for the messages. The
copies keep the original bytes, so the `event_id`, transaction ID, topic, key and
headers are unchanged: exactly what a producer retry or a replay could deliver. A
reordered pair is copies of two messages that were already delivered, so they arrive
after the originals with the newer one first. Holding a message back before its first
delivery would need a proxy and is not implemented.

Each fault writes an `inject` line to `faults.jsonl` with the same stable `fault_id`
as every other fault, the topic, the captured and replayed `event_id`s and transaction
IDs, the partitions and offsets of the copies, and the result. Then it waits until
the topic's consumer group has committed past every copy, which means the worker
read the copy and discarded it, because the original is earlier on the same partition.
It does not read worker metrics: several workers can share one group (Compose also runs
a Coordinator Saga worker), so one worker's counters would miss copies. The consumer can
lag, so the wait is up to 90 seconds.

The run is invalid if no message could be copied, Kafka cannot be reached, a copy is not
consumed in time, or a Kafka client cannot be closed. The clients are always closed in a
`cleanup` line, also after a failure. Duplicate business effects and a second terminal
outcome are caught by the invariant check after the run, like any other run.

The commands find the stack the way `docker compose` does. If you started it
with `-p <name>`, set `COMPOSE_PROJECT_NAME=<name>` for the run as well.

To cause or undo one by hand:

```bash
uv run python -m tests.load.faults inject pause wallet
uv run python -m tests.load.faults cleanup pause wallet
```

## What a run saves

Results go to `artifacts/load/<run-id>/` (not committed). The run ID is a UTC
timestamp, the mode, the user count and a random suffix.

| File | Contents |
|---|---|
| `run.json` | Settings, validity, problems and warnings, starting balances, git commit, times (`started_at`, `finished_at` when the load stopped, `settled_at` when every transaction had settled), final outcomes, invariant violations |
| `submissions.jsonl` | One line per redemption request sent, with how creation ended and the final state |
| `faults.jsonl` | One line per fault step, with offsets from the load start |
| `locust_stats.csv`, `locust_stats_history.csv` | Request counts and latency |
| `locust_failures.csv` | Requests that failed, such as connection refused |

Every request is written down before it is sent, so a lost response cannot hide
a transaction. `submissions` in `run.json` counts requests by how creation ended:

| Value | Meaning |
|---|---|
| `accepted` | The Coordinator answered 202 |
| `rejected_http_<code>` | The Coordinator answered and refused; nothing was created |
| `not_sent` | The connection could not be made, so the request was never delivered |
| `recovered_existing` | No answer arrived, but a read-only lookup by Idempotency-Key found the redemption in the Coordinator database |
| `never_created` | No answer arrived and the lookup found nothing, so the request never took effect |
| `unknown` | The lookup was not possible (database unreachable or not local); the run is marked invalid |

Resolving a lost answer only reads the Coordinator database, and only a local
one. It never sends a request to the Coordinator, so settling a run cannot create
a redemption that recovery might then execute.

After the load, every transaction that exists is polled until it reaches a final
state (`COMMITTED`, `ABORTED`, `COMPLETED`, `FAILED` or `COMPENSATED`).
`final_outcomes` counts those; `unresolved` counts the ones still not final when
`--settle-timeout` ended, kept separate from business failures. The timeout is a
single deadline for all of this work, including each individual request.

Latency: the Locust CSV files give request latency, including the `execute 2PC`
call, which is the work of one 2PC redemption. The run does not store a
per-transaction completion time, because polling happens after the load and would
only measure how long the run lasted. End-to-end Saga latency needs the terminal
state to be observed during the workload; that is left for LM-036.

In `faults.jsonl`, `issued_offset_seconds` is when the command was sent and
`offset_seconds` is when it finished. On cleanup, `attempts` is how many tries the
cleanup command needed and `healthy_after_seconds` is how long the service took to
answer `/health` again. Every line has a `fault_id`
(`<run-id>-<index>-<kind>-<target>`) that names the fault across runs; tagging the
affected services' own logs with it (`LEDGERMESH_FAULT_ID`, LM-032) is left for
LM-036.

## Reading the results

- `starting_state` in `run.json` shows what the seed allowed: the default wallet
  affords 100 coffees and the reward has 100 in stock. A long run eventually
  measures insufficient-points or sold-out rejections, not successful redemptions.
  Compare `final_outcomes` with `max_successful_redemptions`.
- Several users redeeming from the same wallet and reward collide, so some 2PC
  transactions abort even with no fault. Compare against a one-user run.
- A crash shows up as failed requests (`HTTP 0`). A transaction that is not final
  yet is waiting for recovery.

## Contention scenarios

`--scenario` aims every virtual user at one scarce resource from the seed data, with
almost no think time, so the redemptions really overlap:

| Scenario | Shared resource | Meaning |
|---|---|---|
| `balance-race` | `user-carol`, 150 points | one balance that pays for a single coffee |
| `last-unit-race` | `reward-last-unit`, 1 unit | one remaining unit of a reward |

```bash
uv run python -m tests.load.run --mode two_phase_commit --scenario balance-race --run-time 15s
```

Any other option still wins over the preset (`--users 50`). `run.json` records the
scenario, how many requests were sent and how creation ended, the final outcomes, the
transactions that never settled (stuck, deadlocked or timed out), and the LM-031
invariant violations, which include two conflicting terminal outcomes for one
redemption. A run with stuck transactions or a violation is invalid.

These runs are expected to find problems, not to pass on every build:

- [#109](https://github.com/sonalilonkar1/LedgerMesh/issues/109) (LM-057): under 2PC
  contention, prepares waiting on a PREPARED row lock exhaust the participant's
  connection pool. Before the fix, `--mode two_phase_commit --scenario balance-race`
  reports unsettled `ABORT_DECIDED` transactions and a leaked prepared transaction.
- [#108](https://github.com/sonalilonkar1/LedgerMesh/issues/108) (LM-056): the 2PC
  Catalog votes NO on a stale quoted version, so racing redemptions of one reward
  abort even with stock left.

Neither is a dependency of this PR; their fixes are separate PRs. The deterministic,
assertion-based race tests are LM-045 (`tests/integration/test_*_competing.py`, #88).

## What is covered

| Scenario | Status | Where |
|---|---|---|
| Crash of the Coordinator, Wallet, Catalog or Audit Ledger (`kill`) | Implemented | `faults.py` |
| Unresponsive or timing-out service (`pause`) | Implemented | `faults.py` |
| Graceful stop (`stop`) | Implemented | `faults.py` |
| Kafka interruption (`kill`, `pause`, `stop` on `kafka`) | Implemented | `faults.py` |
| Concurrent redemptions of one balance or one reward | Implemented | `--scenario` above |
| Cleanup and recovery check after every fault, also after a failed or timed-out injection | Implemented | `faults.py` |
| Duplicate and out-of-order Kafka events (every Saga topic) | Implemented | `events.py` |

Every row of the LM-035 objective is implemented: Coordinator and participant crashes,
timeouts, Kafka interruption, duplicate events and races. Out-of-order delivery is
implemented as described under "Duplicate and out-of-order events".

Not part of LM-035, and not implemented: network latency and cut connections
(Toxiproxy), holding a message back before its first delivery, faults on the Saga
workers (they run on the host, not in Compose), and tagging service logs with the
`fault_id` (LM-032/LM-036).

Every implemented fault has a repeatable trigger and cleanup, a stable `fault_id` in
`faults.jsonl`, a check that it was undone (service healthy again, or the Kafka clients
closed), and the invariant check after the run.
`test_each_supported_fault_is_triggered_cleaned_up_recorded_and_checked` covers every
service fault kind on every target, and `test_events.py` the event faults.

This PR delivers the load and fault harness for 2PC and Saga with the faults above and
the contention scenarios.
