# LM-037: 2PC versus Saga trade-off analysis

> Preliminary: 5 users, 30s runs, 3 trials per cell, one machine. Not a capacity or latency benchmark.

## Evidence and scope

- Trials analyzed: **48**; valid trials: **48**.
- Correctness and availability are reported separately: acceptance rate is request acceptance; business success rate is terminal business success among accepted requests.
- Results are grouped only by identical configuration and protocol, with mean/min/max and sample spread across trials.
- These are controlled, preliminary single-host experiments, not capacity or production latency benchmarks.
- Raw artifacts: https://drive.google.com/file/d/1L1EZ7spfOB_ysR5w8it3k7xa4UvPhTAl/view?usp=sharing

## Comparison table

| Configuration | Mode | Acceptance | Business success | Throughput/s | Latency s | Outage s | Healthy s | Blocking s | Retries | Compensations |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| baseline | two_phase_commit | 1.000 | 1.000 | 3.046 | 0.102 | — | — | 0.027 | — | — |
| baseline | saga | 1.000 | 1.000 | 3.140 | 0.760 | — | — | — | 0.000 | 0.000 |
| coordinator-kill | two_phase_commit | 0.712 | 1.000 | 2.113 | 0.326 | 8.522 | 2.301 | 0.037 | — | — |
| coordinator-kill | saga | 0.725 | 1.000 | 2.240 | 1.062 | 9.000 | 2.223 | — | 0.000 | 0.000 |
| wallet-pause | two_phase_commit | 1.000 | 0.940 | 2.538 | 0.367 | 5.538 | 0.010 | 0.028 | — | — |
| wallet-pause | saga | 0.994 | 0.974 | 3.201 | 0.828 | 5.588 | 0.003 | — | 0.000 | 0.000 |
| catalog-stop | two_phase_commit | 1.000 | 0.732 | 2.252 | 2.035 | 8.346 | 2.066 | 0.034 | — | — |
| catalog-stop | saga | 0.997 | 0.997 | 3.171 | 2.163 | 8.145 | 1.896 | — | 0.000 | 0.000 |
| kafka-kill | two_phase_commit | 1.000 | 1.000 | 3.014 | 0.125 | 19.811 | 13.764 | 0.036 | — | — |
| kafka-kill | saga | 0.997 | 0.997 | 2.971 | 7.915 | 20.603 | 14.455 | — | 0.000 | 0.000 |
| balance-race | two_phase_commit | 0.998 | 0.002 | 0.028 | 0.887 | — | — | 0.044 | — | — |
| balance-race | saga | 0.999 | 0.000 | 0.011 | 33.760 | — | — | — | 0.000 | 0.000 |
| last-unit-race | two_phase_commit | 0.999 | 0.002 | 0.028 | 2.815 | — | — | 0.050 | — | — |
| last-unit-race | saga | 0.998 | 0.001 | 0.010 | 37.885 | — | — | — | 0.000 | 73.333 |
| duplicate-results | saga | 1.000 | 0.984 | 3.223 | 0.820 | — | — | — | 0.000 | 0.000 |
| reorder-commands | saga | 1.000 | 0.977 | 3.229 | 0.847 | — | — | — | 0.000 | 0.000 |

## Findings

1. **Baseline:** both protocols accepted and completed the baseline workload. The measured baseline throughput and latency should be read together; Saga includes asynchronous worker completion, while 2PC exposes prepared-lock blocking.
2. **Participant outages:** compare acceptance and business success separately. A high acceptance rate does not imply that every accepted redemption completed successfully during a dependency outage.
3. **Coordinator/Kafka faults:** use outage and time-to-healthy columns for recovery discussion. The latter excludes the injected outage and restart command, so it is not a complete recovery duration.
4. **Contention:** balance-race and last-unit-race deliberately exhaust shared resources. Very low business-success rates are expected and should not be interpreted as protocol failure when invariants remain zero and all accepted work reaches a terminal state.
5. **Saga compensation:** last-unit-race is the clearest compensation case. Compensation counts are evidence of rollback work, not successful business outcomes.

## Recommendations

- Prefer **2PC** when a durable all-or-nothing decision and explicit participant blocking are more important than asynchronous completion latency.
- Prefer **Saga** when participants may be unavailable and eventual completion/compensation is acceptable; budget for worker lag and compensation backlog.
- For either protocol, use the measured acceptance rate, business success rate, invariant result, and recovery columns together. No single throughput number is sufficient to choose a protocol.

## Limitations and unexpected results

- Five virtual users, 30-second load windows, one Docker host, seeded data, and three trials per cell do not establish production capacity.
- A dash means the metric was not applicable or had no observations; it is not a zero. See the LM-036 README for status semantics.
- Counter resets, missing endpoints, and fault-induced collection gaps limit direct comparisons for some retry/recovery metrics.
- The seeded reward stock caps successful redemptions; contention results therefore measure resource exhaustion and correctness under competition, not unlimited throughput.

## Reproduction

```bash
LEDGERMESH_ENV=local uv run python -m tests.experiments.analyze_results \
  --results docs/experiments/lm036/results.json \
  --summary docs/experiments/lm036/summary.json \
  --manifest docs/experiments/lm036/manifest.json \
  --out docs/experiments/lm037
```
