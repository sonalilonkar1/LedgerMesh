# LM-037: 2PC versus Saga trade-off analysis

> Preliminary: 5 users, 30s runs, 3 trials per cell, one machine. Not a capacity or latency benchmark.

## Evidence, terminology, and comparability

- Trials analyzed: **48**; valid trials used: **48**; excluded: **0**.
- Acceptance rate = API requests accepted. Business-success rate = successful terminal outcomes among accepted requests.
- Correctness = invariant checks plus no conflicting terminal outcomes. Availability = acceptance/reachability and recovery behavior.
- Correctness uses every attempted trial as its denominator, including invalid trials; performance metrics use valid trials only.
- Each cell records users, duration, think time, settle timeout, fault, reset setting, and application commit in analysis.json.
- A cell is comparable only with at least three valid trials and a consistent workload signature.
- Saga API-fault cells do not establish resilience to Saga-worker failure; workers were not the fault target.
- Raw artifacts: https://drive.google.com/file/d/1L1EZ7spfOB_ysR5w8it3k7xa4UvPhTAl/view?usp=sharing

## Charts

### Baseline Throughput Latency

![baseline-throughput-latency.svg](baseline-throughput-latency.svg)

### Baseline Latency

![baseline-latency.svg](baseline-latency.svg)

### Availability By Fault

![availability-by-fault.svg](availability-by-fault.svg)

### Recovery

![recovery.svg](recovery.svg)

### Recovery Time To Healthy

![recovery-time-to-healthy.svg](recovery-time-to-healthy.svg)

### Contention

![contention.svg](contention.svg)

### Blocking Seconds

![blocking-seconds.svg](blocking-seconds.svg)

### Compensation Actions

![compensation-actions.svg](compensation-actions.svg)

### Correctness

![correctness.svg](correctness.svg)

## Comparison table

| Configuration | Mode | Attempted | Valid performance n | Protocol comparison | Correctness n | Invalid correctness | Correctness | Invariants | Conflicts | Non-terminal | Acceptance | Business success | Throughput/s | Latency s | Outage s | Healthy s | Blocking s | Retries | Compensations |
|---|---|---:|---:|:---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| balance-race | saga | 3 | 3 | not_comparable_offered_load | 3 | 0 | 1.000 | 0 | 0 | 0 | 0.999 | 0.000 | 0.011 | 33.760 | — | — | — | 0.000 | 0.000 |
| balance-race | two_phase_commit | 3 | 3 | not_comparable_offered_load | 3 | 0 | 1.000 | 0 | 0 | 0 | 0.998 | 0.002 | 0.028 | 0.887 | — | — | 0.044 | — | — |
| baseline | saga | 3 | 3 | comparable | 3 | 0 | 1.000 | 0 | 0 | 0 | 1.000 | 1.000 | 3.140 | 0.760 | — | — | — | 0.000 | 0.000 |
| baseline | two_phase_commit | 3 | 3 | comparable | 3 | 0 | 1.000 | 0 | 0 | 0 | 1.000 | 1.000 | 3.046 | 0.102 | — | — | 0.027 | — | — |
| catalog-stop | saga | 3 | 3 | comparable | 3 | 0 | 1.000 | 0 | 0 | 0 | 0.997 | 0.997 | 3.171 | 2.163 | 8.145 | 1.896 | — | 0.000 | 0.000 |
| catalog-stop | two_phase_commit | 3 | 3 | comparable | 3 | 0 | 1.000 | 0 | 0 | 0 | 1.000 | 0.732 | 2.252 | 2.035 | 8.346 | 2.066 | 0.034 | — | — |
| coordinator-kill | saga | 3 | 3 | comparable | 3 | 0 | 1.000 | 0 | 0 | 0 | 0.725 | 1.000 | 2.240 | 1.062 | 9.000 | 2.223 | — | 0.000 | 0.000 |
| coordinator-kill | two_phase_commit | 3 | 3 | comparable | 3 | 0 | 1.000 | 0 | 0 | 0 | 0.712 | 1.000 | 2.113 | 0.326 | 8.522 | 2.301 | 0.037 | — | — |
| duplicate-results | saga | 3 | 3 | not_available | 3 | 0 | 1.000 | 0 | 0 | 0 | 1.000 | 0.984 | 3.223 | 0.820 | — | — | — | 0.000 | 0.000 |
| kafka-kill | saga | 3 | 3 | comparable | 3 | 0 | 1.000 | 0 | 0 | 0 | 0.997 | 0.997 | 2.971 | 7.915 | 20.603 | 14.455 | — | 0.000 | 0.000 |
| kafka-kill | two_phase_commit | 3 | 3 | comparable | 3 | 0 | 1.000 | 0 | 0 | 0 | 1.000 | 1.000 | 3.014 | 0.125 | 19.811 | 13.764 | 0.036 | — | — |
| last-unit-race | saga | 3 | 3 | not_comparable_offered_load | 3 | 0 | 1.000 | 0 | 0 | 0 | 0.998 | 0.001 | 0.010 | 37.885 | — | — | — | 0.000 | 73.333 |
| last-unit-race | two_phase_commit | 3 | 3 | not_comparable_offered_load | 3 | 0 | 1.000 | 0 | 0 | 0 | 0.999 | 0.002 | 0.028 | 2.815 | — | — | 0.050 | — | — |
| reorder-commands | saga | 3 | 3 | not_available | 3 | 0 | 1.000 | 0 | 0 | 0 | 1.000 | 0.977 | 3.229 | 0.847 | — | — | — | 0.000 | 0.000 |
| wallet-pause | saga | 3 | 3 | comparable | 3 | 0 | 1.000 | 0 | 0 | 0 | 0.994 | 0.974 | 3.201 | 0.828 | 5.588 | 0.003 | — | 0.000 | 0.000 |
| wallet-pause | two_phase_commit | 3 | 3 | comparable | 3 | 0 | 1.000 | 0 | 0 | 0 | 1.000 | 0.940 | 2.538 | 0.367 | 5.538 | 0.010 | 0.028 | — | — |

## Measured conclusions

- baseline latency_seconds_avg: 2PC=0.102, Saga=0.760. 2PC has explicit blocking; Saga latency includes asynchronous workers.
- kafka-kill latency_seconds_avg: 2PC=0.125, Saga=7.915. The Kafka interruption increased Saga latency relative to baseline; recovery columns must also be considered.
- catalog-stop business_success_rate: 2PC=0.732, Saga=0.997. Saga was exposed to an API fault, not a worker fault, so this does not prove worker resilience.
- last-unit-race compensations: 2PC=—, Saga=73.333. Compensation is rollback work; low contention success is expected because balance/stock is intentionally exhausted.
- Balance-race and last-unit-race are not apples-to-apples latency comparisons because Saga's asynchronous 202 path generated a different offered load.

## Recommendations

- Prefer 2PC when durable all-or-nothing decisions and explicit participant blocking matter more than asynchronous completion latency.
- Prefer Saga for eventual completion/compensation only in the API-outage conditions measured here; this evidence does not prove Saga-worker failure resilience.
- For contention, choose based on correctness and rejection/compensation semantics, not direct throughput or latency.

## Exclusions and limitations

- Invalid trials are excluded from all means, spreads, charts, and recommendations. Their IDs and reasons are preserved in analysis.json.
- Cells with fewer than 3 valid trials are marked comparable=false.
- A dash means unavailable/not applicable/no observation, not zero.
- Five users, 30-second windows, one Docker host, seeded data, and three trials per cell do not establish production capacity.
- Retry observations are zero or unavailable for several fault cells even when faults were injected; this is a telemetry limitation, not evidence that no retries occurred.

## Reproduction

```bash
LEDGERMESH_ENV=local uv run python -m tests.experiments.analyze_results \
  --results docs/experiments/lm036/results.json \
  --summary docs/experiments/lm036/summary.json \
  --manifest docs/experiments/lm036/manifest.json \
  --out docs/experiments/lm037
```
